//! Controlling-terminal foreground ownership transfer and restoration.
//!
//! Shared between command supervision (`supervise`) and macOS verified binary handoff
//! (`wrapper::handoff`). Implements the four-case terminal classification documented in
//! `docs/how-it-works.md#1-enforcement-and-crash-recovery`.
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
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
    if caller_pgrp == pid
        && std_fds_are_controlling_tty(caller_pgrp)
        && tty
            .as_ref()
            .is_some_and(|f| unsafe { libc::tcgetpgrp(f.as_raw_fd()) == caller_pgrp })
    {
        TtyDisposition {
            tty,
            caller_pgrp,
            own_pgrp: true,
        }
    } else {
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
/// dropping this guard restores the foreground to `caller_pgrp` while it is still the child's.
pub(crate) struct PendingTtyForeground {
    tty: Option<File>,
    caller_pgrp: libc::pid_t,
    own_pgrp: bool,
    /// The child writes its pid here once it has taken the foreground, so a failed spawn can tell
    /// the child's group from anyone else's. Asking whether the group has died instead races the
    /// kernel: macOS can still find a child in its group just after `spawn` has reaped it.
    took_fg: Option<(io::PipeReader, io::PipeWriter)>,
}

impl PendingTtyForeground {
    /// Registers a `pre_exec` hook on `c` to move the child into the controlling terminal's
    /// foreground before `exec`, eliminating the startup window where `CMD` could stop on
    /// `SIGTTIN`/`SIGTTOU`. Leaves `c` untouched unless Case 3 holds (`getpgrp() == getpid()` in
    /// the foreground with fds 0, 1, and 2 all referring to `/dev/tty`).
    pub(crate) fn prepare(c: &mut Command) -> Self {
        let disp = classify_tty();
        let mut took_fg = None;
        if let Some(ref f) = disp.tty {
            let tty_fd = f.as_raw_fd();
            let caller_pgrp = disp.caller_pgrp;
            took_fg = io::pipe().ok();
            let took_fg_fd = took_fg.as_ref().map_or(-1, |(_, w)| w.as_raw_fd());
            unsafe {
                c.pre_exec(move || {
                    let pid = libc::getpid();
                    if libc::tcgetpgrp(tty_fd) == caller_pgrp
                        && tcsetpgrp_masked(tty_fd, pid)
                        && took_fg_fd >= 0
                    {
                        libc::write(
                            took_fg_fd,
                            (&raw const pid).cast(),
                            std::mem::size_of::<libc::pid_t>(),
                        );
                    }
                    Ok(())
                });
            }
        }
        Self {
            tty: disp.tty,
            caller_pgrp: disp.caller_pgrp,
            own_pgrp: disp.own_pgrp,
            took_fg,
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
        if let Some(ref f) = self.tty
            && let Some((mut took_fg, writer)) = self.took_fg.take()
        {
            // Unattached, so no child is running: the read ends once this last writer closes.
            drop(writer);
            let mut pid = [0u8; std::mem::size_of::<libc::pid_t>()];
            if took_fg.read_exact(&mut pid).is_ok() {
                let fd = f.as_raw_fd();
                // The failed child led its own group; restore only if nobody has moved on since.
                if unsafe { libc::tcgetpgrp(fd) } == libc::pid_t::from_ne_bytes(pid) {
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
