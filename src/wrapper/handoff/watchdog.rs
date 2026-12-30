use std::fs::File;
use std::io::{self, Read};
use std::os::fd::FromRawFd;
use std::ptr;

use crate::engine::types::ProcKey;
use crate::runtime::sampler::proc_key_of;

pub(super) struct Watchdog(libc::pid_t);

impl Watchdog {
    pub(super) fn start(child_pid: libc::pid_t) -> io::Result<Self> {
        let supervisor = unsafe { libc::getpid() };
        let child = proc_key_of(child_pid)
            .ok_or_else(|| io::Error::other("can't identify the suspended handoff child"))?;
        let mut ready = [-1; 2];
        if unsafe { libc::pipe(ready.as_mut_ptr()) } < 0 {
            return Err(io::Error::last_os_error());
        }
        // Constraint: fork only before the signal-forwarding thread starts; the forked child may use
        // only OS calls and stack storage and must leave by _exit.
        let pid = unsafe { libc::fork() };
        if pid == 0 {
            unsafe { libc::close(ready[0]) };
            watch(supervisor, child, ready[1]);
        }
        if pid < 0 {
            let error = io::Error::last_os_error();
            unsafe {
                libc::close(ready[0]);
                libc::close(ready[1]);
            }
            return Err(error);
        }
        unsafe { libc::close(ready[1]) };
        let mut ready = unsafe { File::from_raw_fd(ready[0]) };
        let watchdog = Self(pid);
        ready.read_exact(&mut [0])?;
        Ok(watchdog)
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        // Constraint: an unreaped child's pid cannot be reused, so this signal reaches the watchdog.
        unsafe { libc::kill(self.0, libc::SIGKILL) };
        reap(self.0);
    }
}

pub(super) fn reap(pid: libc::pid_t) {
    while unsafe { libc::waitpid(pid, ptr::null_mut(), 0) } < 0
        && io::Error::last_os_error().raw_os_error() == Some(libc::EINTR)
    {}
}

fn watch(supervisor: libc::pid_t, child: ProcKey, ready: libc::c_int) -> ! {
    for fd in 0..=2 {
        if fd != ready {
            unsafe { libc::close(fd) };
        }
    }
    let event = |pid| libc::kevent {
        ident: pid as libc::uintptr_t,
        filter: libc::EVFILT_PROC,
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags: libc::NOTE_EXIT,
        data: 0,
        udata: ptr::null_mut(),
    };
    unsafe {
        let own_session = libc::setsid() >= 0;
        // Constraint: `supervisor` can die before the write to `ready`, whose SIGPIPE would otherwise
        // kill this watchdog before it can cancel the child.
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        let queue = libc::kqueue();
        let notes = [event(child.pid), event(supervisor)];
        let registered = own_session
            && queue >= 0
            && libc::kevent(queue, notes.as_ptr(), 2, ptr::null_mut(), 0, ptr::null()) == 0;
        let mut cancel_child = libc::getppid() != supervisor;
        if registered && !cancel_child {
            libc::write(ready, b"1".as_ptr().cast(), 1);
        }
        libc::close(ready);
        if registered && !cancel_child {
            let mut notification: libc::kevent = std::mem::zeroed();
            loop {
                let result = libc::kevent(queue, ptr::null(), 0, &mut notification, 1, ptr::null());
                if result == 1 {
                    cancel_child = notification.ident == supervisor as libc::uintptr_t;
                    break;
                }
                if result < 0 && io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                    cancel_child = true;
                    break;
                }
            }
        }
        // Constraint: the handoff child is not this process's child, so its pid may be recycled once
        // it exits.
        if cancel_child && proc_key_of(child.pid) == Some(child) {
            libc::kill(child.pid, libc::SIGKILL);
        }
        libc::_exit(0);
    }
}
