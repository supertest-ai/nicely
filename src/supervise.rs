//! Supervise a command's process group (or descendant tree in Case 4) and report its lifecycle.
use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::tty::PendingTtyForeground;

/// How long to wait after `SIGTERM + SIGCONT` before escalating to `SIGKILL` when tearing down
/// a stopped child.
const STOP_KILL_ESCALATE: Duration = Duration::from_millis(500);

/// Fixed grace period for external `SIGSTOP`/`SIGTSTP` without job control (30 s in release;
/// tests may shorten via `NICELY_TEST_STOP_GRACE_MS` in debug builds only).
fn stop_grace() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var("NICELY_TEST_STOP_GRACE_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        return Duration::from_millis(ms);
    }
    Duration::from_secs(30)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WaitNoWait {
    Exited,
    Signaled(i32),
    Stopped(i32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SuperviseOutcome {
    pub rc: i32,
    /// True if a cancellation signal was forwarded or externally killed the command leader.
    pub cancelled: bool,
    /// Signal name (`SIGTTIN`/`SIGTTOU`/`SIGSTOP`/`SIGTSTP`) when nicely terminated a stopped
    /// child to avoid holding a grant indefinitely.
    pub stopped_sig: Option<&'static str>,
    /// CMD's own memory high-water mark (KB) as it exited, unreaped (macOS; 0 elsewhere).
    pub leader_peak_kb: u64,
}

enum StopDecision {
    Continue,
    Terminate(i32),
}

fn is_cancellation_signal(sig: i32) -> bool {
    matches!(
        sig,
        libc::SIGKILL | libc::SIGTERM | libc::SIGINT | libc::SIGHUP | libc::SIGQUIT
    )
}

pub(crate) fn stop_sig_name(sig: i32) -> &'static str {
    match sig {
        libc::SIGTTIN => "SIGTTIN",
        libc::SIGTTOU => "SIGTTOU",
        libc::SIGSTOP => "SIGSTOP",
        libc::SIGTSTP => "SIGTSTP",
        _ => "SIGSTOP",
    }
}

fn siginfo_pid(si: &libc::siginfo_t) -> libc::pid_t {
    #[cfg(target_os = "macos")]
    {
        si.si_pid
    }
    #[cfg(target_os = "linux")]
    {
        unsafe { si.si_pid() }
    }
}

fn siginfo_status(si: &libc::siginfo_t) -> i32 {
    #[cfg(target_os = "macos")]
    {
        si.si_status
    }
    #[cfg(target_os = "linux")]
    {
        unsafe { si.si_status() }
    }
}

/// Sends `sig` to the supervised task: `killpg(child_pid, sig)` when `own_pgrp` is true, else
/// per-PID to `child_pid` and its live `ppid` descendants (never `killpg` of the caller's group).
/// When `send_cont` is true, sends `SIGCONT` immediately after so stopped processes wake and
/// handle `SIGTERM`/`SIGHUP`.
pub(crate) fn signal_task(child_pid: i32, own_pgrp: bool, sig: i32, send_cont: bool) {
    if own_pgrp {
        unsafe { libc::killpg(child_pid, sig) };
        if send_cont {
            unsafe { libc::killpg(child_pid, libc::SIGCONT) };
        }
    } else {
        signal_pids(&crate::task_usage(child_pid, false).2, sig, send_cont);
    }
}

fn signal_pids(pids: &[i32], sig: i32, send_cont: bool) {
    for &p in pids {
        unsafe { libc::kill(p, sig) };
    }
    if send_cont {
        for &p in pids {
            unsafe { libc::kill(p, libc::SIGCONT) };
        }
    }
}

/// Self-pipe write fd used by the `SA_SIGINFO` signal handler when `own_pgrp == false` (Case 4).
static SIGINFO_PIPE_WFD: AtomicI32 = AtomicI32::new(-1);

const FORWARDED_SIGNALS: [libc::c_int; 4] =
    [libc::SIGINT, libc::SIGTERM, libc::SIGHUP, libc::SIGQUIT];

extern "C" fn siginfo_pipe_handler(
    sig: libc::c_int,
    info: *mut libc::siginfo_t,
    _ucontext: *mut libc::c_void,
) {
    let saved_errno = io::Error::last_os_error().raw_os_error().unwrap_or(0);
    let wfd = SIGINFO_PIPE_WFD.load(Ordering::Acquire);
    if wfd >= 0 {
        // Linux: whether the kernel raised it. macOS: the sender's pid, which the forwarder
        // classifies (`raised_by_terminal`).
        #[cfg(target_os = "linux")]
        let from = i32::from(!info.is_null() && unsafe { (*info).si_code } == libc::SI_KERNEL);
        #[cfg(target_os = "macos")]
        let from = if info.is_null() {
            -1
        } else {
            unsafe { (*info).si_pid }
        };
        let f = from.to_ne_bytes();
        let buf = [sig as u8, f[0], f[1], f[2], f[3]];
        let _ = unsafe { libc::write(wfd, buf.as_ptr().cast(), buf.len()) };
    }
    set_errno(saved_errno);
}

fn set_errno(val: i32) {
    #[cfg(target_os = "linux")]
    unsafe {
        *libc::__errno_location() = val;
    }
    #[cfg(target_os = "macos")]
    unsafe {
        *libc::__error() = val;
    }
}

/// macOS: whether a signal from `sender` (its `si_pid`) was raised by the terminal, so in Case 4
/// it already reached CMD in the shared foreground process group. macOS sets neither `SI_KERNEL`
/// nor `SI_USER`, and its `si_pid` for a terminal's Ctrl-C is the process whose write to the
/// terminal raised it (an emulator, sshd, tmux): the terminal's side, never in its session. So a
/// sender outside this session while this group holds the foreground is taken as the terminal.
/// (A `kill` from another session at that moment is taken so too, and not passed on.)
#[cfg(target_os = "macos")]
fn raised_by_terminal(sender: libc::pid_t, foreground: bool) -> bool {
    if sender == 0 {
        return true;
    }
    let sid = unsafe { libc::getsid(sender) };
    foreground && sender > 0 && sid >= 0 && sid != unsafe { libc::getsid(0) }
}

/// Whether this process's group is its controlling terminal's foreground group.
#[cfg(target_os = "macos")]
fn in_terminal_foreground() -> bool {
    use std::os::fd::AsRawFd;
    std::fs::File::open("/dev/tty")
        .is_ok_and(|t| unsafe { libc::tcgetpgrp(t.as_raw_fd()) == libc::getpgrp() })
}

/// Installs signal interception before `spawn()` and starts forwarding once `child_pid` is known.
pub(crate) struct PendingSignals {
    inner: Option<PendingSignalsInner>,
}

enum PendingSignalsInner {
    OwnPgrp(signal_hook::iterator::Signals),
    SharedPgrp {
        rfd: i32,
        wfd: i32,
        prev: Box<[(libc::c_int, libc::sigaction); 4]>,
    },
}

pub(crate) struct ActiveSignals {
    inner: ActiveSignalsInner,
}

enum ActiveSignalsInner {
    OwnPgrp(signal_hook::iterator::Handle),
    SharedPgrp {
        wfd: i32,
        prev: Box<[(libc::c_int, libc::sigaction); 4]>,
    },
}

impl Drop for ActiveSignals {
    fn drop(&mut self) {
        match &mut self.inner {
            ActiveSignalsInner::OwnPgrp(handle) => {
                handle.close();
            }
            ActiveSignalsInner::SharedPgrp { wfd, prev } => {
                for (sig, old) in prev.iter() {
                    unsafe { libc::sigaction(*sig, old, std::ptr::null_mut()) };
                }
                SIGINFO_PIPE_WFD.store(-1, Ordering::Release);
                if *wfd >= 0 {
                    unsafe { libc::close(*wfd) };
                    *wfd = -1;
                }
            }
        }
    }
}

impl PendingSignals {
    pub(crate) fn install(own_pgrp: bool) -> io::Result<Self> {
        if own_pgrp {
            // Multiplexed, safe across concurrent unit tests.
            let signals = signal_hook::iterator::Signals::new(FORWARDED_SIGNALS)?;
            return Ok(Self {
                inner: Some(PendingSignalsInner::OwnPgrp(signals)),
            });
        }
        let mut fds = [-1i32; 2];
        if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let (rfd, wfd) = (fds[0], fds[1]);
        for fd in [rfd, wfd] {
            let fl = unsafe { libc::fcntl(fd, libc::F_GETFD) };
            if fl >= 0 {
                unsafe { libc::fcntl(fd, libc::F_SETFD, fl | libc::FD_CLOEXEC) };
            }
        }
        let wfl = unsafe { libc::fcntl(wfd, libc::F_GETFL) };
        if wfl >= 0 {
            unsafe { libc::fcntl(wfd, libc::F_SETFL, wfl | libc::O_NONBLOCK) };
        }
        SIGINFO_PIPE_WFD.store(wfd, Ordering::Release);

        let mut prev: [(libc::c_int, libc::sigaction); 4] = unsafe { std::mem::zeroed() };
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        action.sa_sigaction = siginfo_pipe_handler as *const () as libc::sighandler_t;
        action.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
        unsafe { libc::sigemptyset(&mut action.sa_mask) };

        for (i, &sig) in FORWARDED_SIGNALS.iter().enumerate() {
            let mut old: libc::sigaction = unsafe { std::mem::zeroed() };
            if unsafe { libc::sigaction(sig, &action, &mut old) } != 0 {
                let err = io::Error::last_os_error();
                for (prev_sig, prev_act) in &prev[..i] {
                    unsafe { libc::sigaction(*prev_sig, prev_act, std::ptr::null_mut()) };
                }
                SIGINFO_PIPE_WFD.store(-1, Ordering::Release);
                unsafe {
                    libc::close(rfd);
                    libc::close(wfd);
                }
                return Err(err);
            }
            prev[i] = (sig, old);
        }
        Ok(Self {
            inner: Some(PendingSignalsInner::SharedPgrp {
                rfd,
                wfd,
                prev: Box::new(prev),
            }),
        })
    }

    pub(crate) fn spawn_forwarder(
        mut self,
        child_pid: i32,
        told: Arc<AtomicBool>,
        fwd: Arc<AtomicI32>,
    ) -> ActiveSignals {
        match self.inner.take().expect("PendingSignals already consumed") {
            PendingSignalsInner::OwnPgrp(mut signals) => {
                let handle = signals.handle();
                thread::spawn(move || {
                    for sig in signals.forever() {
                        told.store(true, Ordering::Relaxed);
                        fwd.store(sig, Ordering::Relaxed);
                        let send_cont = matches!(sig, libc::SIGTERM | libc::SIGHUP);
                        signal_task(child_pid, true, sig, send_cont);
                    }
                });
                ActiveSignals {
                    inner: ActiveSignalsInner::OwnPgrp(handle),
                }
            }
            PendingSignalsInner::SharedPgrp { rfd, wfd, prev } => {
                thread::spawn(move || {
                    let mut buf = [0u8; 5];
                    loop {
                        let mut got = 0usize;
                        while got < buf.len() {
                            let n = unsafe {
                                libc::read(rfd, buf[got..].as_mut_ptr().cast(), buf.len() - got)
                            };
                            if n > 0 {
                                got += n as usize;
                            } else if n == 0 {
                                unsafe { libc::close(rfd) };
                                return;
                            } else if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR)
                            {
                                continue;
                            } else {
                                unsafe { libc::close(rfd) };
                                return;
                            }
                        }
                        let sig = buf[0] as i32;
                        let from = i32::from_ne_bytes([buf[1], buf[2], buf[3], buf[4]]);
                        #[cfg(target_os = "linux")]
                        let kernel_gen = from != 0;
                        #[cfg(target_os = "macos")]
                        let kernel_gen = raised_by_terminal(from, in_terminal_foreground());
                        told.store(true, Ordering::Relaxed);
                        fwd.store(sig, Ordering::Relaxed);
                        // In Case 4, CMD is in caller_pgrp (foreground), so kernel-generated
                        // SIGINT/SIGQUIT (Ctrl-C / Ctrl-\) already reached CMD directly.
                        if kernel_gen && matches!(sig, libc::SIGINT | libc::SIGQUIT) {
                            continue;
                        }
                        let send_cont = matches!(sig, libc::SIGTERM | libc::SIGHUP);
                        signal_task(child_pid, false, sig, send_cont);
                    }
                });
                ActiveSignals {
                    inner: ActiveSignalsInner::SharedPgrp { wfd, prev },
                }
            }
        }
    }
}

impl Drop for PendingSignals {
    fn drop(&mut self) {
        if let Some(PendingSignalsInner::SharedPgrp { rfd, wfd, prev }) = self.inner.take() {
            for (sig, old) in prev.iter() {
                unsafe { libc::sigaction(*sig, old, std::ptr::null_mut()) };
            }
            SIGINFO_PIPE_WFD.store(-1, Ordering::Release);
            unsafe {
                if wfd >= 0 {
                    libc::close(wfd);
                }
                if rfd >= 0 {
                    libc::close(rfd);
                }
            }
        }
    }
}

fn wait_exited_nowait_with(
    pid: i32,
    mut wait_fn: impl FnMut(i32) -> Result<WaitNoWait, i32>,
    mut on_stop: impl FnMut(i32) -> StopDecision,
) -> Result<WaitNoWait, i32> {
    loop {
        match wait_fn(pid) {
            Err(e) if e == libc::EINTR => continue,
            Ok(WaitNoWait::Stopped(sig)) => match on_stop(sig) {
                StopDecision::Continue => continue,
                StopDecision::Terminate(stop_sig) => return Ok(WaitNoWait::Stopped(stop_sig)),
            },
            other => return other,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RawWaitEvent {
    None,
    Event(libc::c_int),
    Err(i32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WaitStep {
    Exited,
    Continued(bool),
    Pending(bool),
    Err(i32),
}

/// macOS `waitid(WEXITED | WNOWAIT)` can still report `CLD_STOPPED` even without `WSTOPPED`,
/// so every call site checks `si_code` explicitly and consumes non-exit events without `WEXITED`.
fn is_exit_si_code(code: libc::c_int) -> bool {
    matches!(code, libc::CLD_EXITED | libc::CLD_KILLED | libc::CLD_DUMPED)
}

fn raw_waitid(pid: i32, flags: libc::c_int) -> RawWaitEvent {
    let mut si: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::waitid(libc::P_PID, pid as libc::id_t, &mut si, flags) };
    if rc != 0 {
        return RawWaitEvent::Err(
            io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EINVAL),
        );
    }
    if siginfo_pid(&si) == 0 {
        RawWaitEvent::None
    } else {
        RawWaitEvent::Event(si.si_code)
    }
}

/// Consumes a non-exit `waitid` state change without `WEXITED`, so an exited/killed leader is
/// never reaped here. Returns `true` if an event was consumed.
fn consume_waitid_event(pid: i32, flags: libc::c_int) -> bool {
    let mut consume: libc::siginfo_t = unsafe { std::mem::zeroed() };
    loop {
        let crc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut consume,
                flags | libc::WNOHANG,
            )
        };
        if crc == 0 {
            return siginfo_pid(&consume) != 0;
        }
        if io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            return false;
        }
    }
}

fn os_waitid_nowait(pid: i32) -> Result<WaitNoWait, i32> {
    loop {
        let mut si: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let options = libc::WEXITED | libc::WSTOPPED | libc::WNOWAIT;
        let rc = unsafe { libc::waitid(libc::P_PID, pid as libc::id_t, &mut si, options) };
        if rc != 0 {
            return Err(io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EINVAL));
        }
        let code = si.si_code;
        if code == libc::CLD_STOPPED {
            let stop_sig = siginfo_status(&si);
            if !consume_waitid_event(pid, libc::WSTOPPED) {
                // Stop was already cleared by SIGCONT or exit before we consumed it.
                continue;
            }
            return Ok(WaitNoWait::Stopped(stop_sig));
        }
        if code == libc::CLD_KILLED || code == libc::CLD_DUMPED {
            return Ok(WaitNoWait::Signaled(siginfo_status(&si)));
        }
        if code == libc::CLD_EXITED {
            return Ok(WaitNoWait::Exited);
        }
        if code == libc::CLD_CONTINUED {
            consume_waitid_event(pid, libc::WCONTINUED);
        }
    }
}

fn poll_wait_step_with(
    mut poll: impl FnMut() -> RawWaitEvent,
    mut consume: impl FnMut(libc::c_int) -> bool,
) -> WaitStep {
    loop {
        match poll() {
            RawWaitEvent::Err(libc::EINTR) => continue,
            RawWaitEvent::Err(e) => return WaitStep::Err(e),
            RawWaitEvent::None => return WaitStep::Pending(false),
            RawWaitEvent::Event(code) if is_exit_si_code(code) => return WaitStep::Exited,
            RawWaitEvent::Event(libc::CLD_CONTINUED) => {
                return WaitStep::Continued(consume(libc::WCONTINUED));
            }
            RawWaitEvent::Event(libc::CLD_STOPPED) => {
                return WaitStep::Pending(consume(libc::WSTOPPED));
            }
            RawWaitEvent::Event(_) => return WaitStep::Pending(false),
        }
    }
}

fn poll_wait_step(pid: i32, flags: libc::c_int) -> WaitStep {
    poll_wait_step_with(
        || raw_waitid(pid, flags),
        |consume_flags| consume_waitid_event(pid, consume_flags),
    )
}

fn teardown_stopped_child(child_pid: i32, own_pgrp: bool) {
    // Case 4: snapshot the tree while the stopped leader is alive. Its children reparent the
    // moment it exits, so a later `ppid` walk from the zombie would miss them.
    let mut tree = if own_pgrp {
        Vec::new()
    } else {
        crate::task_usage(child_pid, false).2
    };
    let signal = |tree: &[i32], sig, send_cont| {
        if own_pgrp {
            signal_task(child_pid, true, sig, send_cont);
        } else {
            signal_pids(tree, sig, send_cont);
        }
    };
    signal(&tree, libc::SIGTERM, true);
    let deadline = Instant::now() + STOP_KILL_ESCALATE;
    loop {
        let leader_exited = matches!(
            poll_wait_step(child_pid, libc::WEXITED | libc::WNOWAIT | libc::WNOHANG),
            WaitStep::Exited | WaitStep::Err(libc::ECHILD)
        );
        // Case 4 descendants can outlive the leader, so wait for them too before escalating.
        let others_alive = tree
            .iter()
            .any(|&p| p != child_pid && unsafe { libc::kill(p, 0) } == 0);
        if leader_exited && !others_alive {
            break;
        }
        if Instant::now() >= deadline {
            if !own_pgrp && !leader_exited {
                tree.extend(crate::task_usage(child_pid, false).2);
            }
            signal(&tree, libc::SIGKILL, false);
            if leader_exited {
                break;
            }
            loop {
                match poll_wait_step(child_pid, libc::WEXITED | libc::WNOWAIT) {
                    WaitStep::Exited | WaitStep::Err(_) => break,
                    WaitStep::Continued(true) | WaitStep::Pending(true) => {}
                    WaitStep::Continued(false) | WaitStep::Pending(false) => {
                        thread::sleep(Duration::from_millis(1));
                    }
                }
            }
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn format_grace(d: Duration) -> String {
    if d >= Duration::from_secs(1) && d.subsec_millis() == 0 {
        format!("{}s", d.as_secs())
    } else {
        format!("{}ms", d.as_millis())
    }
}

/// Waits up to `stop_grace()` (fixed 30 s in release) for a stopped child to receive `SIGCONT`
/// or exit. Returns `true` if the child resumed or exited, or `false` if the grace period
/// expired while still stopped.
fn wait_for_resume_or_grace(child_pid: i32, stop_sig: i32) -> bool {
    let grace = stop_grace();
    let sig_name = stop_sig_name(stop_sig);
    let grace_label = format_grace(grace);
    let warn_after = grace.min(Duration::from_millis(50));
    let mut warned = false;
    let mut active_elapsed = Duration::ZERO;
    let mut last_tick = Instant::now();
    let poll_step = Duration::from_millis(25);

    loop {
        if matches!(
            poll_wait_step(
                child_pid,
                libc::WEXITED | libc::WCONTINUED | libc::WNOWAIT | libc::WNOHANG,
            ),
            WaitStep::Exited | WaitStep::Continued(_) | WaitStep::Err(_)
        ) {
            return true;
        }

        if active_elapsed >= grace {
            eprintln!(
                "nicely: child (pid {child_pid}) still stopped by {sig_name} after {grace_label}; terminating and releasing grant"
            );
            return false;
        }
        if !warned && active_elapsed >= warn_after {
            warned = true;
            eprintln!(
                "nicely: child (pid {child_pid}) stopped by {sig_name}; will terminate and release grant in {grace_label} if not resumed"
            );
        }

        let step = poll_step.min(
            grace
                .saturating_sub(active_elapsed)
                .max(Duration::from_millis(1)),
        );
        thread::sleep(step);
        let now = Instant::now();
        let dt = now.saturating_duration_since(last_tick);
        last_tick = now;
        // Cap each sleep increment so time while nicely itself was suspended (e.g. Ctrl-Z in a
        // shared foreground process group) does not eat into the child's grace period.
        active_elapsed += dt.min(Duration::from_millis(250));
    }
}

/// Supervises `c` using [`PendingTtyForeground`] placement and reports `PGID` (when `c` owns its
/// process group), `DONE`, and optional `STOPPED`. `None` when `c` could not start (said on
/// stderr; exit 127), so the caller can clean up before it exits.
pub(crate) fn supervise(
    c: Command,
    on_spawn: impl FnOnce(i32, bool),
    report: impl FnMut(&str),
) -> Option<SuperviseOutcome> {
    supervise_inner(c, on_spawn, report, os_waitid_nowait)
}

#[cfg(test)]
pub(super) fn supervise_with_waiter(
    c: Command,
    on_spawn: impl FnOnce(i32, bool),
    report: impl FnMut(&str),
    wait_fn: impl FnMut(i32) -> Result<WaitNoWait, i32>,
) -> Option<SuperviseOutcome> {
    supervise_inner(c, on_spawn, report, wait_fn)
}

/// Internal handoff marker set by macOS `verified_handoff` when the outer wrapper has no
/// job-control parent (e.g. a session-leader PTY), so the handed-off `nicely` does not mistake
/// the outer handoff wrapper for a job-control shell and deadlock on `raise(SIGSTOP)`.
pub(crate) const NO_JOB_CONTROL_ENV: &str = "NICELY_NO_JOB_CONTROL";

static HANDOFF_NO_JOB_CONTROL: AtomicBool = AtomicBool::new(false);

/// Consumes `NICELY_NO_JOB_CONTROL` from the process environment before threads start so `CMD`
/// (whether supervised or ungoverned) never inherits it.
///
/// # Safety
/// Must be called while the process is single-threaded.
pub(crate) unsafe fn take_handoff_no_job_control() {
    if std::env::var_os(NO_JOB_CONTROL_ENV).is_some() {
        HANDOFF_NO_JOB_CONTROL.store(true, Ordering::Relaxed);
        unsafe { std::env::remove_var(NO_JOB_CONTROL_ENV) };
    }
}

/// Returns `true` when this process has a job-control parent in the same session that can
/// resume it with `SIGCONT` after `raise(SIGSTOP)`: we are not a session leader, our parent
/// shares our session, our parent is in a different process group, and an outer macOS handoff
/// wrapper did not propagate absence of job control via `NICELY_NO_JOB_CONTROL`.
pub(crate) fn has_job_control_parent() -> bool {
    if HANDOFF_NO_JOB_CONTROL.load(Ordering::Relaxed)
        || std::env::var_os(NO_JOB_CONTROL_ENV).is_some()
    {
        return false;
    }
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
    on_spawn: impl FnOnce(i32, bool),
    mut report: impl FnMut(&str),
    wait_fn: impl FnMut(i32) -> Result<WaitNoWait, i32>,
) -> Option<SuperviseOutcome> {
    let job_control_parent = has_job_control_parent();
    c.env_remove(NO_JOB_CONTROL_ENV);
    let pending_tty = PendingTtyForeground::prepare(&mut c);
    let own_pgrp = pending_tty.own_pgrp();
    // Caught from before spawn, so a signal while it starts is passed on once CMD exists. The
    // exception: when CMD shares the wrapper's foreground group, a terminal's Ctrl-C or Ctrl-\ in
    // that window is lost, on Linux and macOS alike. The forwarder never passes on the terminal's
    // signals there, since once CMD runs they reach it directly.
    let pending_signals = PendingSignals::install(own_pgrp).unwrap();
    if own_pgrp {
        c.process_group(0);
    }
    let mut child = match c.spawn() {
        Ok(child) => child,
        Err(e) => {
            drop(pending_tty);
            drop(pending_signals);
            eprintln!("nicely: {:?}: {e}", c.get_program());
            return None;
        }
    };
    let child_pid = child.id() as i32;
    let tty = pending_tty.attach(child_pid);
    // Only report PGID when CMD owns its process group; never report the caller's group.
    if own_pgrp {
        // With its start time, so a server that reads this after the wrapper died can still tell
        // CMD from a process that took its pid since.
        match crate::runtime::sampler::proc_key_of(child_pid) {
            Some(k) => report(&format!("PGID {child_pid} {}", k.start_time)),
            None => report(&format!("PGID {child_pid}")),
        }
    }
    on_spawn(child_pid, own_pgrp);

    // Track whether the wrapper itself forwarded a signal, and which signal it forwarded.
    let cancelled_flag = Arc::new(AtomicBool::new(false));
    let forwarded_sig = Arc::new(AtomicI32::new(0));
    let _active_signals =
        pending_signals.spawn_forwarder(child_pid, cancelled_flag.clone(), forwarded_sig.clone());

    let watch_stops = tty.is_transferred() && job_control_parent;
    let mut cancelled = false;
    let mut stopped_sig: Option<i32> = None;

    let waited = wait_exited_nowait_with(child_pid, wait_fn, |stop_sig| {
        if watch_stops {
            tty.restore();
            // Mirror stop to the parent shell; wait until shell resumes us with SIGCONT.
            unsafe { libc::raise(libc::SIGSTOP) };
            // On resume: recheck foreground ownership before transferring back to child.
            tty.reacquire();
            unsafe { libc::killpg(child_pid, libc::SIGCONT) };
            return StopDecision::Continue;
        }
        if matches!(stop_sig, libc::SIGTTIN | libc::SIGTTOU) {
            let sig_name = stop_sig_name(stop_sig);
            eprintln!(
                "nicely: child (pid {child_pid}) stopped by {sig_name} (background process group on controlling terminal); terminating and releasing grant"
            );
            teardown_stopped_child(child_pid, own_pgrp);
            return StopDecision::Terminate(stop_sig);
        }
        if wait_for_resume_or_grace(child_pid, stop_sig) {
            StopDecision::Continue
        } else {
            teardown_stopped_child(child_pid, own_pgrp);
            StopDecision::Terminate(stop_sig)
        }
    });
    // Before it's reaped, so its pid is still its own: the sampler may have missed its peak.
    let leader_peak_kb = crate::runtime::sampler::largest_peak_kb(&[child_pid]);
    let status = match waited {
        Ok(WaitNoWait::Stopped(stop_sig)) => {
            stopped_sig = Some(stop_sig);
            tty.restore();
            cancelled |= cancelled_flag.load(Ordering::Relaxed);
            report("DONE");
            report(&format!("STOPPED {}", stop_sig_name(stop_sig)));
            child.wait().unwrap()
        }
        Ok(res) => {
            if let WaitNoWait::Signaled(sig) = res
                && is_cancellation_signal(sig)
                && forwarded_sig.load(Ordering::Relaxed) != sig
            {
                // Leader died from an external cancellation signal: stop the rest of the group
                // while the leader is still an unreaped zombie (no PID reuse race!). In Case 4 its
                // children were already reparented on exit, so only the zombie is reached.
                signal_task(child_pid, own_pgrp, libc::SIGTERM, true);
                cancelled = true;
            }
            tty.restore();
            cancelled |= cancelled_flag.load(Ordering::Relaxed);
            report("DONE");
            child.wait().unwrap()
        }
        Err(_) => {
            // Fallback: reap first so DONE never precedes command exit.
            let st = child.wait().unwrap();
            tty.restore();
            cancelled = cancelled_flag.load(Ordering::Relaxed);
            report("DONE");
            st
        }
    };
    drop(tty);
    let rc = if let Some(sig) = stopped_sig {
        128 + sig
    } else {
        match (status.code(), status.signal()) {
            (Some(c), _) => c,
            (None, Some(sig)) => 128 + sig,
            _ => 1,
        }
    };
    Some(SuperviseOutcome {
        rc,
        cancelled,
        leader_peak_kb,
        stopped_sig: stopped_sig.map(stop_sig_name),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wait_exited_nowait_handles_eintr_and_stopped_before_exit() {
        let mut events = [
            Err(libc::EINTR),
            Ok(WaitNoWait::Stopped(libc::SIGTSTP)),
            Err(libc::EINTR),
            Ok(WaitNoWait::Stopped(libc::SIGSTOP)),
            Ok(WaitNoWait::Exited),
        ]
        .into_iter();
        let mut stops = Vec::new();
        let res = wait_exited_nowait_with(
            123,
            |_| events.next().unwrap(),
            |sig| {
                stops.push(sig);
                StopDecision::Continue
            },
        );
        assert_eq!(res, Ok(WaitNoWait::Exited));
        assert_eq!(stops, vec![libc::SIGTSTP, libc::SIGSTOP]);
    }

    #[test]
    fn wait_exited_nowait_terminates_immediately_on_stop_decision() {
        let mut events = [
            Ok(WaitNoWait::Stopped(libc::SIGTTOU)),
            Ok(WaitNoWait::Exited),
        ]
        .into_iter();
        let res = wait_exited_nowait_with(123, |_| events.next().unwrap(), StopDecision::Terminate);
        assert_eq!(res, Ok(WaitNoWait::Stopped(libc::SIGTTOU)));
    }

    #[test]
    fn poll_wait_step_classifies_and_consumes_events() {
        let mut consumed = Vec::new();
        assert_eq!(
            poll_wait_step_with(
                || RawWaitEvent::Event(libc::CLD_STOPPED),
                |f| {
                    consumed.push(f);
                    true
                },
            ),
            WaitStep::Pending(true)
        );
        assert_eq!(
            poll_wait_step_with(
                || RawWaitEvent::Event(libc::CLD_STOPPED),
                |f| {
                    consumed.push(f);
                    false
                },
            ),
            WaitStep::Pending(false)
        );
        assert_eq!(consumed, vec![libc::WSTOPPED, libc::WSTOPPED]);

        consumed.clear();
        assert_eq!(
            poll_wait_step_with(
                || RawWaitEvent::Event(libc::CLD_CONTINUED),
                |f| {
                    consumed.push(f);
                    true
                },
            ),
            WaitStep::Continued(true)
        );
        assert_eq!(
            poll_wait_step_with(
                || RawWaitEvent::Event(libc::CLD_CONTINUED),
                |f| {
                    consumed.push(f);
                    false
                },
            ),
            WaitStep::Continued(false)
        );
        assert_eq!(consumed, vec![libc::WCONTINUED, libc::WCONTINUED]);

        consumed.clear();
        for code in [libc::CLD_EXITED, libc::CLD_KILLED, libc::CLD_DUMPED] {
            let mut events =
                [RawWaitEvent::Err(libc::EINTR), RawWaitEvent::Event(code)].into_iter();
            assert_eq!(
                poll_wait_step_with(
                    || events.next().unwrap(),
                    |f| {
                        consumed.push(f);
                        true
                    },
                ),
                WaitStep::Exited
            );
        }
        assert_eq!(
            poll_wait_step_with(|| RawWaitEvent::None, |_| unreachable!()),
            WaitStep::Pending(false)
        );
        assert_eq!(
            poll_wait_step_with(|| RawWaitEvent::Err(libc::ECHILD), |_| unreachable!()),
            WaitStep::Err(libc::ECHILD)
        );
        assert!(consumed.is_empty());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_foreground_signal_from_outside_the_session_counts_as_the_terminals() {
        use std::process::Stdio;
        let sleeper = |new_session: bool| {
            let mut c = Command::new("sleep");
            c.arg("30").stdin(Stdio::null());
            if new_session {
                unsafe {
                    c.pre_exec(|| {
                        if libc::setsid() < 0 {
                            return Err(io::Error::last_os_error());
                        }
                        Ok(())
                    });
                }
            }
            c.spawn().unwrap()
        };
        // macOS names the process whose write to the terminal raised the signal: the terminal's
        // side (an emulator, sshd, tmux), which is never in the terminal's own session.
        let mut outside = sleeper(true);
        let mut inside = sleeper(false);
        let mut gone = sleeper(false);
        let gone_pid = gone.id() as i32;
        gone.kill().unwrap();
        gone.wait().unwrap();

        assert!(raised_by_terminal(outside.id() as i32, true));
        assert!(!raised_by_terminal(inside.id() as i32, true));
        assert!(!raised_by_terminal(gone_pid, true));
        assert!(raised_by_terminal(0, true));
        // Out of the foreground, the terminal can't signal the wrapper: someone targeted it.
        assert!(!raised_by_terminal(outside.id() as i32, false));
        assert!(raised_by_terminal(0, false));

        for c in [&mut outside, &mut inside] {
            c.kill().unwrap();
            c.wait().unwrap();
        }
    }
}
