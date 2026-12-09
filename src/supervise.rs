//! Supervise a command's process group and report its lifecycle.
use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, exit};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::thread;

use crate::tty::PendingTtyForeground;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WaitNoWait {
    Exited,
    Signaled(i32),
    Stopped,
}

fn is_cancellation_signal(sig: i32) -> bool {
    matches!(
        sig,
        libc::SIGKILL | libc::SIGTERM | libc::SIGINT | libc::SIGHUP | libc::SIGQUIT
    )
}

fn wait_exited_nowait_with(
    pid: i32,
    mut wait_fn: impl FnMut(i32) -> Result<WaitNoWait, i32>,
    mut on_stop: impl FnMut(),
) -> Result<WaitNoWait, i32> {
    loop {
        match wait_fn(pid) {
            Err(e) if e == libc::EINTR => continue,
            Ok(WaitNoWait::Stopped) => {
                on_stop();
                continue;
            }
            other => return other,
        }
    }
}

fn os_waitid_nowait(pid: i32, watch_stops: bool) -> Result<WaitNoWait, i32> {
    let mut si: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let options = if watch_stops {
        libc::WEXITED | libc::WSTOPPED | libc::WNOWAIT
    } else {
        libc::WEXITED | libc::WNOWAIT
    };
    let rc = unsafe { libc::waitid(libc::P_PID, pid as libc::id_t, &mut si, options) };
    if rc != 0 {
        return Err(io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EINVAL));
    }
    let code = si.si_code;
    // Always handle CLD_STOPPED (even when WSTOPPED was omitted: macOS waitid(WEXITED | WNOWAIT)
    // can still report CLD_STOPPED on SIGSTOP). Consume the stop status without WEXITED so an
    // exited/killed leader is never reaped here, and so the next waitid blocks until a new event.
    if code == libc::CLD_STOPPED {
        let mut consume: libc::siginfo_t = unsafe { std::mem::zeroed() };
        loop {
            let crc = unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid as libc::id_t,
                    &mut consume,
                    libc::WSTOPPED | libc::WNOHANG,
                )
            };
            if crc == 0 || io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                break;
            }
        }
        return Ok(WaitNoWait::Stopped);
    }
    if code == libc::CLD_KILLED || code == libc::CLD_DUMPED {
        #[cfg(target_os = "macos")]
        let sig = si.si_status;
        #[cfg(target_os = "linux")]
        let sig = unsafe { si.si_status() };
        Ok(WaitNoWait::Signaled(sig))
    } else {
        Ok(WaitNoWait::Exited)
    }
}

/// Runs `c` in its own process group and reports `PGID` and `DONE` around its lifecycle.
///
/// When this wrapper leads the controlling terminal's foreground process group
/// (`getpgrp() == getpid()`) and all three standard descriptors (0, 1, and 2) refer to that
/// terminal, foreground ownership is transferred to the command's process group before `exec` and
/// restored on exit. When foreground ownership was transferred and [`has_job_control_parent`]
/// holds, job-control stops on the command are forwarded to the parent by restoring foreground
/// ownership and raising `SIGSTOP`.
///
/// Forwards `SIGINT`, `SIGTERM`, `SIGHUP`, and `SIGQUIT` to the command's process group. Uses
/// `waitid(WNOWAIT)` so surviving group members can be signalled with `SIGTERM` on external
/// cancellation and `DONE` is reported before reaping the group leader.
pub(crate) fn supervise(
    c: Command,
    on_spawn: impl FnOnce(i32),
    report: impl FnMut(&str),
) -> (i32, bool) {
    supervise_inner(c, on_spawn, report, os_waitid_nowait)
}

#[cfg(test)]
pub(super) fn supervise_with_waiter(
    c: Command,
    on_spawn: impl FnOnce(i32),
    report: impl FnMut(&str),
    mut wait_fn: impl FnMut(i32) -> Result<WaitNoWait, i32>,
) -> (i32, bool) {
    supervise_inner(c, on_spawn, report, |pid, _watch_stops| wait_fn(pid))
}

/// Returns `true` when this process has a job-control parent in the same session that can
/// resume it with `SIGCONT` after `raise(SIGSTOP)`: we are not a session leader, our parent
/// shares our session, and our parent is in a different process group.
fn has_job_control_parent() -> bool {
    unsafe {
        let pid = libc::getpid();
        let ppid = libc::getppid();
        let sid = libc::getsid(0);
        let psid = libc::getsid(ppid);
        let pgrp = libc::getpgrp();
        let ppgrp = libc::getpgid(ppid);
        sid >= 0 && psid >= 0 && ppgrp >= 0 && sid != pid && psid == sid && ppgrp != pgrp
    }
}

fn supervise_inner(
    mut c: Command,
    on_spawn: impl FnOnce(i32),
    mut report: impl FnMut(&str),
    mut wait_fn: impl FnMut(i32, bool) -> Result<WaitNoWait, i32>,
) -> (i32, bool) {
    let job_control_parent = has_job_control_parent();
    // Caught from before it starts, so a signal while it does is passed on, not lost.
    let mut signals = signal_hook::iterator::Signals::new([
        libc::SIGINT,
        libc::SIGTERM,
        libc::SIGHUP,
        libc::SIGQUIT,
    ])
    .unwrap();
    let pending_tty = PendingTtyForeground::prepare(&mut c);
    let mut child = match c.process_group(0).spawn() {
        Ok(child) => child,
        Err(e) => {
            drop(pending_tty);
            eprintln!("nicely: {:?}: {e}", c.get_program());
            exit(127)
        }
    };
    let pgid = child.id() as i32;
    let tty = pending_tty.attach(pgid);
    // Emit protocol-1 `PGID <pgid>` so both v0.5.0 and newer servers register crash cleanup;
    // newer servers resolve `leader_start_time` at their runtime boundary on receipt.
    report(&format!("PGID {pgid}"));
    on_spawn(pgid);

    // Track whether the wrapper itself forwarded a signal, and which signal it forwarded.
    let stopped = Arc::new(AtomicBool::new(false));
    let forwarded_sig = Arc::new(AtomicI32::new(0));
    let told = stopped.clone();
    let fwd = forwarded_sig.clone();
    thread::spawn(move || {
        for sig in signals.forever() {
            told.store(true, Ordering::Relaxed);
            fwd.store(sig, Ordering::Relaxed);
            unsafe { libc::killpg(pgid, sig) };
        }
    });

    // Only wait with WSTOPPED and stop this wrapper via SIGSTOP when foreground was transferred AND
    // a job-control parent in the same session can resume us. Otherwise keep the WEXITED-only wait
    // so an external SIGSTOP/SIGCONT on the command (for example under a session-leader PTY, cron,
    // or systemd) cannot leave the wrapper stopped forever while holding its CPU/memory lease.
    let watch_stops = tty.is_transferred() && job_control_parent;
    let mut was_stopped = false;
    let status = match wait_exited_nowait_with(
        pgid,
        |p| wait_fn(p, watch_stops),
        || {
            if !watch_stops {
                return;
            }
            tty.restore();
            // Mirror stop to the parent shell; wait until shell resumes us with SIGCONT.
            unsafe { libc::raise(libc::SIGSTOP) };
            // On resume: recheck foreground ownership before transferring back to child.
            tty.reacquire();
            unsafe { libc::killpg(pgid, libc::SIGCONT) };
        },
    ) {
        Ok(res) => {
            if let WaitNoWait::Signaled(sig) = res
                && is_cancellation_signal(sig)
                && forwarded_sig.load(Ordering::Relaxed) != sig
            {
                // Leader died from an external cancellation signal: stop the rest of the group
                // while the leader is still an unreaped zombie (no PID reuse race!).
                unsafe { libc::killpg(pgid, libc::SIGTERM) };
                was_stopped = true;
            }
            tty.restore();
            was_stopped |= stopped.load(Ordering::Relaxed);
            report("DONE");
            child.wait().unwrap()
        }
        Err(_) => {
            // Fallback: reap first so DONE never precedes command exit.
            let st = child.wait().unwrap();
            tty.restore();
            was_stopped = stopped.load(Ordering::Relaxed);
            report("DONE");
            st
        }
    };
    drop(tty);
    let rc = match (status.code(), status.signal()) {
        (Some(c), _) => c,
        (None, Some(sig)) => 128 + sig,
        _ => 1,
    };
    (rc, was_stopped)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wait_exited_nowait_handles_eintr_and_stopped_before_exit() {
        let mut events = [
            Err(libc::EINTR),
            Ok(WaitNoWait::Stopped),
            Err(libc::EINTR),
            Ok(WaitNoWait::Stopped),
            Ok(WaitNoWait::Exited),
        ]
        .into_iter();
        let mut stops = 0;
        let res = wait_exited_nowait_with(123, |_| events.next().unwrap(), || stops += 1);
        assert_eq!(res, Ok(WaitNoWait::Exited));
        assert_eq!(stops, 2);
    }
}
