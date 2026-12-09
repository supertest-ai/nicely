//! Controlling-terminal foreground ownership transfer and restoration.
//!
//! Shared between `supervise()` (for wrapped `CMD`s) and macOS verified handoff
//! (`wrapper::handoff`). Only touches `/dev/tty` when this process already owns
//! the terminal's foreground process group and all three standard descriptors
//! (0, 1, 2) refer to that controlling terminal.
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
/// controlling terminal (whose foreground process group is `caller_pgrp`).
///
/// Checking `tcgetpgrp(fd) == caller_pgrp` for fds 0, 1, and 2 verifies both that each fd is
/// the controlling terminal (POSIX `tcgetpgrp` returns `ENOTTY` for pipes, files, closed fds,
/// and unrelated ttys, without tripping over `/dev/tty` having a distinct synthetic `st_rdev`)
/// and that `caller_pgrp` owns the foreground. Any pipe or file redirect returns `false`, so
/// sibling pipeline stages in `caller_pgrp` keep the terminal.
fn std_fds_are_controlling_tty(caller_pgrp: libc::pid_t) -> bool {
    [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO]
        .into_iter()
        .all(|fd| unsafe { libc::isatty(fd) == 1 && libc::tcgetpgrp(fd) == caller_pgrp })
}

fn open_owned_tty() -> (Option<File>, libc::pid_t) {
    let caller_pgrp = unsafe { libc::getpgrp() };
    if !std_fds_are_controlling_tty(caller_pgrp) {
        return (None, caller_pgrp);
    }
    let tty = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/tty")
        .ok();
    let owns_fg = tty
        .as_ref()
        .is_some_and(|f| unsafe { libc::tcgetpgrp(f.as_raw_fd()) } == caller_pgrp);
    if owns_fg {
        (tty, caller_pgrp)
    } else {
        (None, caller_pgrp)
    }
}

/// Prepared foreground transfer registered on a `Command` before `spawn()`.
///
/// If `spawn()` fails after `pre_exec` transferred foreground ownership to the failed child,
/// dropping this guard restores the foreground to `caller_pgrp` once the child's process group
/// is dead.
pub(crate) struct PendingTtyForeground {
    tty: Option<File>,
    caller_pgrp: libc::pid_t,
}

impl PendingTtyForeground {
    /// If this process currently owns `/dev/tty`'s foreground and fds 0, 1, and 2 are all that
    /// controlling terminal, registers a `pre_exec` hook on `c` so the child puts itself in the
    /// foreground before `exec`, eliminating the startup window where `CMD` could stop on
    /// `SIGTTIN`/`SIGTTOU`. Otherwise leaves `c` untouched.
    pub(crate) fn prepare(c: &mut Command) -> Self {
        let (tty, caller_pgrp) = open_owned_tty();
        if let Some(ref f) = tty {
            let tty_fd = f.as_raw_fd();
            unsafe {
                c.pre_exec(move || {
                    // `process_group(0)` runs before `pre_exec`, so `setpgid(0, 0)` is idempotent;
                    // calling it here guarantees our pgrp is `pid` before taking the foreground.
                    let pid = libc::getpid();
                    let _ = libc::setpgid(0, 0);
                    if libc::tcgetpgrp(tty_fd) == caller_pgrp {
                        tcsetpgrp_masked(tty_fd, pid);
                    }
                    Ok(())
                });
            }
        }
        Self { tty, caller_pgrp }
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
        let (tty, caller_pgrp) = open_owned_tty();
        let transferred = tty
            .as_ref()
            .is_some_and(|f| unsafe { tcsetpgrp_masked(f.as_raw_fd(), child_pgrp) });
        Self {
            tty,
            caller_pgrp,
            child_pgrp,
            transferred,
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
