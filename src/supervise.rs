//! Supervise a command's process group and report its lifecycle.
use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, exit};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::thread;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WaitNoWait {
    Exited,
    Signaled(i32),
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
) -> Result<WaitNoWait, i32> {
    loop {
        match wait_fn(pid) {
            Err(e) if e == libc::EINTR => continue,
            other => return other,
        }
    }
}

fn os_waitid_nowait(pid: i32) -> Result<WaitNoWait, i32> {
    let mut si: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut si,
            libc::WEXITED | libc::WNOWAIT,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EINVAL));
    }
    let code = si.si_code;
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

/// Runs the command in its own process group, reports `PGID`, forwards signals, stops any
/// surviving group members on external cancellation before reaping (`waitid(WNOWAIT)`), and
/// sends `DONE` before reaping the leader.
pub(crate) fn supervise(
    c: Command,
    on_spawn: impl FnOnce(i32),
    report: impl FnMut(&str),
) -> (i32, bool) {
    supervise_with_waiter(c, on_spawn, report, os_waitid_nowait)
}

pub(super) fn supervise_with_waiter(
    mut c: Command,
    on_spawn: impl FnOnce(i32),
    mut report: impl FnMut(&str),
    wait_fn: impl FnMut(i32) -> Result<WaitNoWait, i32>,
) -> (i32, bool) {
    // Caught from before it starts, so a signal while it does is passed on, not lost.
    let mut signals =
        signal_hook::iterator::Signals::new([libc::SIGINT, libc::SIGTERM, libc::SIGHUP]).unwrap();
    let mut child = c.process_group(0).spawn().unwrap_or_else(|e| {
        eprintln!("nicely: {:?}: {e}", c.get_program());
        exit(127)
    });
    let pgid = child.id() as i32;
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

    let mut was_stopped = false;
    let status = match wait_exited_nowait_with(pgid, wait_fn) {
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
            was_stopped |= stopped.load(Ordering::Relaxed);
            report("DONE");
            child.wait().unwrap()
        }
        Err(_) => {
            // Fallback: reap first so DONE never precedes command exit.
            let st = child.wait().unwrap();
            was_stopped = stopped.load(Ordering::Relaxed);
            report("DONE");
            st
        }
    };
    let rc = match (status.code(), status.signal()) {
        (Some(c), _) => c,
        (None, Some(sig)) => 128 + sig,
        _ => 1,
    };
    (rc, was_stopped)
}
