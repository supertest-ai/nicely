//! Controlling-terminal foreground ownership transfer and restoration.
//!
//! Shared between command supervision (`supervise`) and macOS verified binary handoff
//! (`wrapper::handoff`). Classifies the caller's terminal state into four disjoint cases:
//!
//! 1. No controlling terminal on stdio (no controlling terminal, or none of fds 0, 1, 2 refers
//!    to the controlling terminal in the foreground—e.g. CI, `moon`, cron, systemd, or
//!    `</dev/null >log 2>&1`): give `CMD` its own process group (`own_pgrp = true`), no foreground
//!    transfer.
//! 2. Caller is already in a background process group on the controlling terminal
//!    (`tcgetpgrp != caller_pgrp`, e.g. `nicely … &`): keep `own_pgrp = true`, no foreground
//!    transfer.
//! 3. Caller leads the controlling terminal's foreground process group (`getpgrp() == getpid()`
//!    and `tcgetpgrp(/dev/tty) == getpgrp()`) and all three standard descriptors (0, 1, and 2)
//!    refer to that controlling terminal: keep `own_pgrp = true` and transfer foreground ownership
//!    to `CMD`'s process group before `exec`, restoring it on exit or job-control stop.
//! 4. Caller is in the controlling terminal's foreground process group with at least one standard
//!    descriptor on that controlling terminal, but cannot transfer foreground ownership (non-leader
//!    wrapper such as `bash -c`, `timeout`, nested `nicely`, or partially redirected/piped stdio):
//!    keep `CMD` in the caller's foreground process group (`own_pgrp = false`) so `CMD` is never
//!    demoted into a background process group on its own controlling terminal.
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::io::AsRawFd;
use std::os::unix::process::CommandExt;
use std::process::Command;

/// Calls `tcsetpgrp(tty_fd, pgrp)` while temporarily blocking `SIGTTOU` on the calling thread,
/// so a process that has handed away the foreground can safely reclaim it without stopping itself.
///
/// # Safety
/// `tty_fd` must be a valid open file descriptor referring to a controlling terminal.
pub(crate) unsafe fn tcsetpgrp_masked(tty_fd: i32, pgrp: libc::pid_t) -> bool {
    let mut set: libc::sigset_t = unsafe { std::mem::zeroed() };
    let mut old: libc::sigset_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTTOU);
        libc::sigprocmask(libc::SIG_BLOCK, &set, &mut old);
        let ok = libc::tcsetpgrp(tty_fd, pgrp) == 0;
        libc::sigprocmask(libc::SIG_SETMASK, &old, std::ptr::null_mut());
        ok
    }
}

/// Returns `true` iff stdin, stdout, and stderr are all ttys referring to this process's
/// controlling terminal with `caller_pgrp` in the foreground.
///
/// POSIX `tcgetpgrp(fd)` returns the foreground process group only when `fd` is the calling
/// process's controlling terminal, and returns `ENOTTY` for pipes, files, closed descriptors,
/// and other ttys. Using `tcgetpgrp` avoids comparing `st_rdev` against `/dev/tty`, whose
/// synthetic device number does not match the underlying PTY slave. Any pipe or file redirect
/// returns `false`, so sibling pipeline stages in `caller_pgrp` keep the terminal.
fn std_fds_are_controlling_tty(caller_pgrp: libc::pid_t) -> bool {
    [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO]
        .into_iter()
        .all(|fd| unsafe { libc::isatty(fd) == 1 && libc::tcgetpgrp(fd) == caller_pgrp })
}

/// Returns `true` iff at least one standard descriptor refers to this process's controlling
/// terminal with `caller_pgrp` in the foreground (fallback when `/dev/tty` cannot be opened).
fn any_std_fd_is_ctty_foreground(caller_pgrp: libc::pid_t) -> bool {
    [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO]
        .into_iter()
        .any(|fd| unsafe { libc::isatty(fd) == 1 && libc::tcgetpgrp(fd) == caller_pgrp })
}

struct TtyDisposition {
    /// Open `/dev/tty` iff Case 3 holds (we should transfer foreground to the child's new pgrp).
    tty: Option<File>,
    caller_pgrp: libc::pid_t,
    /// `true` for Cases 1, 2, and 3 (spawn child in its own pgrp); `false` for Case 4 (caller is
    /// in the controlling terminal's foreground but cannot transfer foreground, so keep child in
    /// `caller_pgrp`).
    own_pgrp: bool,
}

fn classify_tty() -> TtyDisposition {
    let pid = unsafe { libc::getpid() };
    let caller_pgrp = unsafe { libc::getpgrp() };
    // Only enter foreground-TTY modes (Cases 3 and 4) when at least one standard descriptor
    // (0, 1, or 2) refers to this process's controlling terminal in `caller_pgrp`. Headless
    // runners launched from an interactive shell (such as `moon`, `Command::output()`, or
    // `</dev/null >log 2>&1`) redirect all three standard descriptors away from the TTY even
    // though `/dev/tty` still exists in the session; keeping them in Case 1 preserves full
    // process-group isolation (`PGID`, crash-reclaim `killpg`, and reparented-orphan watchdog
    // tracking).
    if !any_std_fd_is_ctty_foreground(caller_pgrp) {
        // Case 1 (no foreground ctty on stdio) or Case 2 (already in a background process group).
        return TtyDisposition {
            tty: None,
            caller_pgrp,
            own_pgrp: true,
        };
    }
    let tty = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/tty")
        .ok();
    // Only transfer foreground when this process is its own process-group leader (the job the
    // shell or session handed the terminal to) and all three standard descriptors refer to the
    // controlling terminal. Wrappers sharing a parent's process group (for example `bash -c`,
    // `timeout`, nested `nicely`, or parallel `make -j` recipes) or with partially redirected/piped
    // stdio stay in `caller_pgrp` (`own_pgrp = false`, Case 4) so `CMD` keeps foreground access
    // without stealing the terminal from siblings or breaking `Ctrl-Z`.
    if caller_pgrp == pid
        && std_fds_are_controlling_tty(caller_pgrp)
        && tty
            .as_ref()
            .is_some_and(|f| unsafe { libc::tcgetpgrp(f.as_raw_fd()) == caller_pgrp })
    {
        // Case 3: caller owns foreground exclusively and can transfer it to `CMD`'s new pgrp.
        TtyDisposition {
            tty,
            caller_pgrp,
            own_pgrp: true,
        }
    } else {
        // Case 4: caller is in foreground with at least one TTY stdio fd, cannot transfer
        // foreground -> do not demote `CMD`.
        TtyDisposition {
            tty: None,
            caller_pgrp,
            own_pgrp: false,
        }
    }
}

/// Returns whether a supervised child (or macOS verified-handoff child) should be placed in its
/// own process group (`true` in Cases 1–3, `false` in Case 4).
#[cfg(target_os = "macos")]
pub(crate) fn should_create_own_pgrp() -> bool {
    classify_tty().own_pgrp
}

/// Prepared foreground transfer registered on a `Command` before `spawn()`.
///
/// If `spawn()` fails after `pre_exec` transferred foreground ownership to the failed child,
/// dropping this guard restores the foreground to `caller_pgrp` once the child's process group
/// is dead.
pub(crate) struct PendingTtyForeground {
    tty: Option<File>,
    caller_pgrp: libc::pid_t,
    own_pgrp: bool,
}

impl PendingTtyForeground {
    /// Registers a `pre_exec` hook on `c` to move the child into the controlling terminal's
    /// foreground before `exec`, eliminating the startup window where `CMD` could stop on
    /// `SIGTTIN`/`SIGTTOU`. Leaves `c` untouched unless Case 3 holds (`getpgrp() == getpid()` in
    /// the foreground with fds 0, 1, and 2 all referring to `/dev/tty`).
    pub(crate) fn prepare(c: &mut Command) -> Self {
        let disp = classify_tty();
        if let Some(ref f) = disp.tty {
            let tty_fd = f.as_raw_fd();
            let caller_pgrp = disp.caller_pgrp;
            unsafe {
                c.pre_exec(move || {
                    let pid = libc::getpid();
                    if libc::tcgetpgrp(tty_fd) == caller_pgrp {
                        tcsetpgrp_masked(tty_fd, pid);
                    }
                    Ok(())
                });
            }
        }
        Self {
            tty: disp.tty,
            caller_pgrp: disp.caller_pgrp,
            own_pgrp: disp.own_pgrp,
        }
    }

    /// Returns `true` when the child should be spawned in its own process group (`setpgid(0, 0)`),
    /// or `false` in Case 4 where it must remain in `caller_pgrp` to keep foreground access.
    pub(crate) fn own_pgrp(&self) -> bool {
        self.own_pgrp
    }

    /// Completes ownership tracking once `c.spawn()` has succeeded with `child_pgrp`.
    pub(crate) fn attach(mut self, child_pgrp: libc::pid_t) -> TtyForeground {
        let tty = self.tty.take();
        let transferred = match tty.as_ref() {
            Some(f) => {
                let fd = f.as_raw_fd();
                let fg = unsafe { libc::tcgetpgrp(fd) };
                if fg == self.caller_pgrp {
                    unsafe { tcsetpgrp_masked(fd, child_pgrp) }
                } else {
                    true
                }
            }
            None => false,
        };
        TtyForeground {
            tty,
            caller_pgrp: self.caller_pgrp,
            child_pgrp,
            transferred,
        }
    }
}

impl Drop for PendingTtyForeground {
    fn drop(&mut self) {
        if let Some(ref f) = self.tty {
            let fd = f.as_raw_fd();
            let fg = unsafe { libc::tcgetpgrp(fd) };
            if fg > 0 && fg != self.caller_pgrp {
                let dead = unsafe { libc::kill(-fg, 0) } < 0
                    && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
                if dead {
                    let _ = unsafe { tcsetpgrp_masked(fd, self.caller_pgrp) };
                }
            }
        }
    }
}

/// Owns a transferred controlling-terminal foreground grant and restores it on drop.
pub(crate) struct TtyForeground {
    tty: Option<File>,
    caller_pgrp: libc::pid_t,
    child_pgrp: libc::pid_t,
    transferred: bool,
}

impl TtyForeground {
    /// Transfers foreground ownership to an already-spawned, suspended child process group
    /// (used by macOS verified handoff).
    #[cfg(target_os = "macos")]
    pub(crate) fn acquire(child_pgrp: libc::pid_t) -> Self {
        let disp = classify_tty();
        let transferred = disp
            .tty
            .as_ref()
            .is_some_and(|f| unsafe { tcsetpgrp_masked(f.as_raw_fd(), child_pgrp) });
        Self {
            tty: disp.tty,
            caller_pgrp: disp.caller_pgrp,
            child_pgrp,
            transferred,
        }
    }

    /// No-op handle used when no foreground transfer is attempted (macOS Case 4 handoff).
    #[cfg(target_os = "macos")]
    pub(crate) fn none() -> Self {
        Self {
            tty: None,
            caller_pgrp: 0,
            child_pgrp: 0,
            transferred: false,
        }
    }

    /// Returns `true` when foreground ownership of `/dev/tty` was transferred to `child_pgrp`.
    pub(crate) fn is_transferred(&self) -> bool {
        self.transferred
    }

    /// Restores foreground ownership to `caller_pgrp` if we transferred it and `child_pgrp`
    /// still owns the foreground.
    pub(crate) fn restore(&self) {
        if self.transferred
            && let Some(ref f) = self.tty
            && unsafe { libc::tcgetpgrp(f.as_raw_fd()) } == self.child_pgrp
        {
            let _ = unsafe { tcsetpgrp_masked(f.as_raw_fd(), self.caller_pgrp) };
        }
    }

    /// Re-transfers foreground ownership to `child_pgrp` after resuming from a stop, if we
    /// originally transferred it and `caller_pgrp` owns the foreground again.
    pub(crate) fn reacquire(&self) {
        if self.transferred
            && let Some(ref f) = self.tty
            && unsafe { libc::tcgetpgrp(f.as_raw_fd()) } == self.caller_pgrp
        {
            let _ = unsafe { tcsetpgrp_masked(f.as_raw_fd(), self.child_pgrp) };
        }
    }
}

impl Drop for TtyForeground {
    fn drop(&mut self) {
        self.restore();
    }
}
