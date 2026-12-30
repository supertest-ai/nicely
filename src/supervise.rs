use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::tty::PendingTtyForeground;

const STOP_KILL_ESCALATE: Duration = Duration::from_millis(500);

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
    pub cancelled: bool,
    pub stopped_sig: Option<&'static str>,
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

// Constraint: a stopped process acts on SIGTERM or SIGHUP only after SIGCONT wakes it.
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
        #[cfg(target_os = "linux")]
        let raised_by_kernel = !info.is_null() && unsafe { (*info).si_code } == libc::SI_KERNEL;
        #[cfg(target_os = "linux")]
        let f = i32::from(raised_by_kernel).to_ne_bytes();
        #[cfg(target_os = "macos")]
        let sender_pid = if info.is_null() {
            -1
        } else {
            unsafe { (*info).si_pid }
        };
        #[cfg(target_os = "macos")]
        let f = sender_pid.to_ne_bytes();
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

// Constraint: macOS sets neither SI_KERNEL nor SI_USER, and for a terminal's Ctrl-C its si_pid is
// the process whose write raised it (an emulator, sshd, tmux), never in the terminal's session. So
// a sender from another session while this group holds the foreground counts as the terminal.
#[cfg(target_os = "macos")]
fn raised_by_terminal(sender: libc::pid_t, foreground: bool) -> bool {
    if sender == 0 {
        return true;
    }
    let sid = unsafe { libc::getsid(sender) };
    foreground && sender > 0 && sid >= 0 && sid != unsafe { libc::getsid(0) }
}

#[cfg(target_os = "macos")]
fn in_terminal_foreground() -> bool {
    use std::os::fd::AsRawFd;
    std::fs::File::open("/dev/tty")
        .is_ok_and(|t| unsafe { libc::tcgetpgrp(t.as_raw_fd()) == libc::getpgrp() })
}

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
                        #[cfg(target_os = "linux")]
                        let raised_by_kernel =
                            i32::from_ne_bytes([buf[1], buf[2], buf[3], buf[4]]) != 0;
                        // Constraint: Linux itself raises SIGINT and SIGQUIT only for a terminal's
                        // Ctrl-C and Ctrl-\, the two signals this decides.
                        #[cfg(target_os = "linux")]
                        let from_terminal = raised_by_kernel;
                        #[cfg(target_os = "macos")]
                        let sender_pid = i32::from_ne_bytes([buf[1], buf[2], buf[3], buf[4]]);
                        #[cfg(target_os = "macos")]
                        let from_terminal =
                            raised_by_terminal(sender_pid, in_terminal_foreground());
                        told.store(true, Ordering::Relaxed);
                        fwd.store(sig, Ordering::Relaxed);
                        // Constraint: the terminal sends Ctrl-C and Ctrl-\ to its whole foreground
                        // group, so a CMD sharing that group already has them.
                        if from_terminal && matches!(sig, libc::SIGINT | libc::SIGQUIT) {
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

// Constraint: macOS waitid(WEXITED | WNOWAIT) can report CLD_STOPPED without WSTOPPED, so callers
// check si_code and consume non-exit events without WEXITED.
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

fn try_consume_without_reaping(pid: i32, flags: libc::c_int) -> bool {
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
            if !try_consume_without_reaping(pid, libc::WSTOPPED) {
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
            try_consume_without_reaping(pid, libc::WCONTINUED);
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
        |consume_flags| try_consume_without_reaping(pid, consume_flags),
    )
}

fn teardown_stopped_child(child_pid: i32, own_pgrp: bool) {
    // Constraint: the leader's children reparent the moment it exits, so a ppid walk from its
    // zombie would miss them; walk the tree while it is alive.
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
        // Constraint: the monotonic clock keeps running while this process is stopped (Ctrl-Z in a
        // shared foreground group), so each sleep step counts for at most 250 ms.
        active_elapsed += dt.min(Duration::from_millis(250));
    }
}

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

// Constraint: a session-leader PTY gives the outer handoff wrapper no job-control parent, so
// without this marker the handed-off nicely would wait forever after raise(SIGSTOP).
pub(crate) const NO_JOB_CONTROL_ENV: &str = "NICELY_NO_JOB_CONTROL";

static HANDOFF_NO_JOB_CONTROL: AtomicBool = AtomicBool::new(false);

// Constraint: std::env::remove_var is sound only while the process is single-threaded.
pub(crate) unsafe fn take_handoff_no_job_control() {
    if std::env::var_os(NO_JOB_CONTROL_ENV).is_some() {
        HANDOFF_NO_JOB_CONTROL.store(true, Ordering::Relaxed);
        unsafe { std::env::remove_var(NO_JOB_CONTROL_ENV) };
    }
}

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
    if own_pgrp {
        // Constraint: pids are reused, so the start time lets a server that outlives this wrapper
        // tell CMD from a later process with its pid.
        match crate::runtime::sampler::proc_key_of(child_pid) {
            Some(k) => report(&format!("PGID {child_pid} {}", k.start_time)),
            None => report(&format!("PGID {child_pid}")),
        }
    }
    on_spawn(child_pid, own_pgrp);

    let cancelled_flag = Arc::new(AtomicBool::new(false));
    let forwarded_sig = Arc::new(AtomicI32::new(0));
    let _forwards_signals_until_dropped =
        pending_signals.spawn_forwarder(child_pid, cancelled_flag.clone(), forwarded_sig.clone());

    let watch_stops = tty.handed_to_child() && job_control_parent;
    let mut cancelled = false;
    let mut stopped_sig: Option<i32> = None;

    let waited = wait_exited_nowait_with(child_pid, wait_fn, |stop_sig| {
        if watch_stops {
            tty.give_terminal_to_caller();
            unsafe { libc::raise(libc::SIGSTOP) };
            tty.give_terminal_to_child();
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
    // Constraint: once reaped, the pid may be reused, so read the leader's peak before reaping.
    let leader_peak_kb = crate::runtime::sampler::largest_peak_kb(&[child_pid]);
    let status = match waited {
        Ok(WaitNoWait::Stopped(stop_sig)) => {
            stopped_sig = Some(stop_sig);
            tty.give_terminal_to_caller();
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
                // Constraint: an unreaped zombie leader holds its pid and group id, so killpg now
                // cannot hit a reused group; its children are already reparented.
                signal_task(child_pid, own_pgrp, libc::SIGTERM, true);
                cancelled = true;
            }
            tty.give_terminal_to_caller();
            cancelled |= cancelled_flag.load(Ordering::Relaxed);
            report("DONE");
            child.wait().unwrap()
        }
        Err(_) => {
            let st = child.wait().unwrap();
            tty.give_terminal_to_caller();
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
        assert!(!raised_by_terminal(outside.id() as i32, false));
        assert!(raised_by_terminal(0, false));

        for c in [&mut outside, &mut inside] {
            c.kill().unwrap();
            c.wait().unwrap();
        }
    }
}
