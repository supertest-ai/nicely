#[cfg(target_os = "linux")]
use std::io;

use crate::engine::types::ProcKey;
use crate::runtime::sampler;

#[cfg(target_os = "linux")]
enum GroupSignal {
    Sent,
    Failed,
    UseKillpg,
}

#[cfg(target_os = "linux")]
fn send_group_signal(pidfd: libc::c_long, sig: i32) -> libc::c_long {
    unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd as libc::c_int,
            sig,
            std::ptr::null::<libc::siginfo_t>(),
            libc::PIDFD_SIGNAL_PROCESS_GROUP,
        )
    }
}

#[cfg(target_os = "linux")]
fn signal_group_via_pidfd(pgid: i32, expected: ProcKey) -> GroupSignal {
    let pidfd = unsafe { libc::syscall(libc::SYS_pidfd_open, pgid as libc::c_int, 0u32) };
    if pidfd < 0 {
        return GroupSignal::UseKillpg;
    }
    let outcome =
        if sampler::proc_key_of(expected.pid).map(|k| k.start_time) != Some(expected.start_time) {
            GroupSignal::Failed
        } else if send_group_signal(pidfd, libc::SIGTERM) == 0 {
            // Constraint: stopped group members act on the queued SIGTERM only after SIGCONT.
            send_group_signal(pidfd, libc::SIGCONT);
            GroupSignal::Sent
        } else if matches!(
            io::Error::last_os_error().raw_os_error(),
            Some(libc::EINVAL) | Some(libc::ENOSYS)
        ) {
            // Constraint: PIDFD_SIGNAL_PROCESS_GROUP needs Linux 6.9; older kernels fail with EINVAL or
            // ENOSYS.
            GroupSignal::UseKillpg
        } else {
            GroupSignal::Failed
        };
    unsafe { libc::close(pidfd as libc::c_int) };
    outcome
}

pub(crate) fn safe_kill_pgid(pgid: i32, leader: Option<ProcKey>) -> bool {
    // Constraint: a bare pgid may name a recycled group, so only one whose leader's start time
    // matches is signalled.
    let Some(expected) = leader.filter(|l| pgid > 0 && l.pid == pgid) else {
        return false;
    };
    if sampler::proc_key_of(expected.pid).map(|k| k.start_time) != Some(expected.start_time) {
        return false;
    }
    #[cfg(target_os = "linux")]
    match signal_group_via_pidfd(pgid, expected) {
        GroupSignal::Sent => return true,
        GroupSignal::Failed => return false,
        GroupSignal::UseKillpg => {}
    }
    let ok = unsafe { libc::killpg(pgid, libc::SIGTERM) == 0 };
    if ok {
        unsafe { libc::killpg(pgid, libc::SIGCONT) };
    }
    ok
}
