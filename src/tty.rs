use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::io::AsRawFd;
use std::os::unix::process::CommandExt;
use std::process::Command;

// Constraint: tcsetpgrp from outside the foreground process group raises SIGTTOU, which stops the
// caller unless SIGTTOU is blocked.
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

// Constraint: tcgetpgrp answers only for the caller's controlling terminal (ENOTTY for pipes, files
// and other ttys), and /dev/tty's st_rdev does not match the PTY slave, so compare process groups,
// never device numbers.
// Constraint: the other stages of a pipeline share caller_pgrp and need the terminal too, so one
// piped or redirected descriptor must be enough to make this false.
fn all_std_fds_are_ctty_foreground(caller_pgrp: libc::pid_t) -> bool {
    [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO]
        .into_iter()
        .all(|fd| unsafe { libc::isatty(fd) == 1 && libc::tcgetpgrp(fd) == caller_pgrp })
}

fn any_std_fd_is_ctty_foreground(caller_pgrp: libc::pid_t) -> bool {
    [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO]
        .into_iter()
        .any(|fd| unsafe { libc::isatty(fd) == 1 && libc::tcgetpgrp(fd) == caller_pgrp })
}

struct TtyDisposition {
    tty: Option<File>,
    caller_pgrp: libc::pid_t,
    own_pgrp: bool,
}

fn classify_tty() -> TtyDisposition {
    let pid = unsafe { libc::getpid() };
    let caller_pgrp = unsafe { libc::getpgrp() };
    // Constraint: headless runners (moon, Command::output(), `</dev/null >log 2>&1`) redirect all
    // three standard descriptors while /dev/tty still opens in the session, so an openable /dev/tty
    // alone does not mean a foreground terminal.
    if !any_std_fd_is_ctty_foreground(caller_pgrp) {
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
        && all_std_fds_are_ctty_foreground(caller_pgrp)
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

#[cfg(target_os = "macos")]
pub(crate) fn should_create_own_pgrp() -> bool {
    classify_tty().own_pgrp
}

fn still_foreground(tty_fd: libc::c_int, pgrp: libc::pid_t) -> bool {
    unsafe { libc::tcgetpgrp(tty_fd) == pgrp }
}

pub(crate) struct PendingTtyForeground {
    tty: Option<File>,
    caller_pgrp: libc::pid_t,
    own_pgrp: bool,
    // Constraint: macOS can still find a child in its process group just after spawn has reaped it,
    // so a failed spawn learns the child's group from this pipe, never by probing the group.
    took_fg: Option<(io::PipeReader, io::PipeWriter)>,
}

impl PendingTtyForeground {
    // Constraint: a child that touches the terminal before it holds the foreground stops on
    // SIGTTIN/SIGTTOU, so it takes the foreground in pre_exec, before exec.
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

    pub(crate) fn own_pgrp(&self) -> bool {
        self.own_pgrp
    }

    pub(crate) fn attach(mut self, child_pgrp: libc::pid_t) -> TtyForeground {
        let tty = self.tty.take();
        let handed_to_child = match tty.as_ref() {
            Some(f) => {
                let fd = f.as_raw_fd();
                let fg = unsafe { libc::tcgetpgrp(fd) };
                let pre_exec_took_it = fg != self.caller_pgrp;
                pre_exec_took_it || unsafe { tcsetpgrp_masked(fd, child_pgrp) }
            }
            None => false,
        };
        TtyForeground {
            tty,
            caller_pgrp: self.caller_pgrp,
            child_pgrp,
            handed_to_child,
        }
    }
}

impl Drop for PendingTtyForeground {
    fn drop(&mut self) {
        if let Some(ref f) = self.tty
            && let Some((mut took_fg, writer)) = self.took_fg.take()
        {
            // Constraint: a pipe read reaches EOF only once every writer has closed, so drop ours
            // first.
            drop(writer);
            let mut pid = [0u8; std::mem::size_of::<libc::pid_t>()];
            if took_fg.read_exact(&mut pid).is_ok() {
                let fd = f.as_raw_fd();
                if still_foreground(fd, libc::pid_t::from_ne_bytes(pid)) {
                    let _ = unsafe { tcsetpgrp_masked(fd, self.caller_pgrp) };
                }
            }
        }
    }
}

pub(crate) struct TtyForeground {
    tty: Option<File>,
    caller_pgrp: libc::pid_t,
    child_pgrp: libc::pid_t,
    handed_to_child: bool,
}

impl TtyForeground {
    #[cfg(target_os = "macos")]
    pub(crate) fn acquire(child_pgrp: libc::pid_t) -> Self {
        let disp = classify_tty();
        let handed_to_child = disp
            .tty
            .as_ref()
            .is_some_and(|f| unsafe { tcsetpgrp_masked(f.as_raw_fd(), child_pgrp) });
        Self {
            tty: disp.tty,
            caller_pgrp: disp.caller_pgrp,
            child_pgrp,
            handed_to_child,
        }
    }

    #[cfg(target_os = "macos")]
    pub(crate) fn none() -> Self {
        Self {
            tty: None,
            caller_pgrp: 0,
            child_pgrp: 0,
            handed_to_child: false,
        }
    }

    pub(crate) fn handed_to_child(&self) -> bool {
        self.handed_to_child
    }

    pub(crate) fn give_terminal_to_caller(&self) {
        if self.handed_to_child
            && let Some(ref f) = self.tty
            && still_foreground(f.as_raw_fd(), self.child_pgrp)
        {
            let _ = unsafe { tcsetpgrp_masked(f.as_raw_fd(), self.caller_pgrp) };
        }
    }

    pub(crate) fn give_terminal_to_child(&self) {
        if self.handed_to_child
            && let Some(ref f) = self.tty
            && still_foreground(f.as_raw_fd(), self.caller_pgrp)
        {
            let _ = unsafe { tcsetpgrp_masked(f.as_raw_fd(), self.child_pgrp) };
        }
    }
}

impl Drop for TtyForeground {
    fn drop(&mut self) {
        self.give_terminal_to_caller();
    }
}
