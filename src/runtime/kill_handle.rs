use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::engine::types::{ProcKey, UserId};
use crate::runtime::sampler;

pub(crate) struct KillHandle {
    kill: OwnedFd,
    pub(crate) dir: PathBuf,
}

fn is_task_slice_name(slice: &str) -> bool {
    slice
        .strip_prefix("nicely_")
        .and_then(|s| s.strip_suffix(".slice"))
        .is_some_and(|pid| !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()))
}

fn expected_kill_path(root: &Path, user: UserId, slice: &str) -> PathBuf {
    let uid = user.0;
    root.join("user.slice")
        .join(format!("user-{uid}.slice"))
        .join(format!("user@{uid}.service"))
        .join(slice)
        .join("cgroup.kill")
}

#[derive(Debug)]
struct FdFacts {
    cgroup2: bool,
    owner: u32,
    writable: bool,
    resolved: PathBuf,
}

fn check(
    facts: &FdFacts,
    root: &Path,
    user: UserId,
    peer_pid: i32,
    slice: &str,
) -> Result<PathBuf, String> {
    if !is_task_slice_name(slice) || slice != format!("nicely_{peer_pid}.slice") {
        return Err(format!("not this wrapper's slice name (pid {peer_pid})"));
    }
    if !facts.cgroup2 {
        return Err("not on a cgroup v2 file system".into());
    }
    if facts.owner != user.0 {
        return Err(format!(
            "owned by uid {}, not the peer's {}",
            facts.owner, user.0
        ));
    }
    if !facts.writable {
        return Err("not open for writing".into());
    }
    let expected = expected_kill_path(root, user, slice);
    if facts.resolved != expected {
        return Err(format!("resolves to {}", facts.resolved.display()));
    }
    Ok(expected.parent().map(Path::to_path_buf).unwrap_or_default())
}

#[cfg(target_os = "linux")]
fn fd_facts(fd: &OwnedFd) -> io::Result<FdFacts> {
    const CGROUP2_SUPER_MAGIC: i64 = 0x6367_7270;
    let raw = fd.as_raw_fd();
    let mut fs: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatfs(raw, &mut fs) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(raw, &mut st) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let mode = unsafe { libc::fcntl(raw, libc::F_GETFL) };
    if mode < 0 {
        return Err(io::Error::last_os_error());
    }
    let acc = mode & libc::O_ACCMODE;
    Ok(FdFacts {
        cgroup2: fs.f_type as i64 == CGROUP2_SUPER_MAGIC,
        owner: st.st_uid,
        writable: acc == libc::O_WRONLY || acc == libc::O_RDWR,
        resolved: std::fs::read_link(format!("/proc/self/fd/{raw}"))?,
    })
}

#[cfg(not(target_os = "linux"))]
fn fd_facts(_fd: &OwnedFd) -> io::Result<FdFacts> {
    Err(io::Error::other("kill handles need Linux cgroup v2"))
}

pub(crate) fn validate(
    fd: OwnedFd,
    user: Option<UserId>,
    peer_pid: Option<i32>,
    slice: &str,
) -> Result<KillHandle, String> {
    let (Some(user), Some(peer_pid)) = (user, peer_pid) else {
        return Err("the peer's credentials are unknown".into());
    };
    let facts = fd_facts(&fd).map_err(|e| e.to_string())?;
    let dir = check(&facts, Path::new("/sys/fs/cgroup"), user, peer_pid, slice)?;
    Ok(KillHandle { kill: fd, dir })
}

const RETRY: Duration = Duration::from_secs(1);

// Constraint: a removed cgroup fails with ENOENT on open and ENODEV through a descriptor opened
// before.
fn gone(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::NotFound || e.raw_os_error() == Some(libc::ENODEV)
}

// Constraint: reading cgroup.events through the polled descriptor also acknowledges its
// notification.
fn populated(events: &std::fs::File) -> io::Result<bool> {
    use std::os::unix::fs::FileExt;
    let mut buf = [0u8; 512];
    match events.read_at(&mut buf, 0) {
        Ok(n) => Ok(String::from_utf8_lossy(&buf[..n])
            .lines()
            .any(|l| l == "populated 1")),
        Err(e) if gone(&e) => Ok(false),
        Err(e) => Err(e),
    }
}

pub(crate) fn kill_and_wait(handle: KillHandle, mut warn: impl FnMut(&io::Error)) {
    let mut warned = false;
    while let Err(e) = kill_until_empty(&handle) {
        if !warned {
            warn(&e);
            warned = true;
        }
        std::thread::sleep(RETRY);
    }
}

fn kill_until_empty(handle: &KillHandle) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let events = match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_CLOEXEC)
        .open(handle.dir.join("cgroup.events"))
    {
        Err(e) if gone(&e) => return Ok(()),
        r => r?,
    };
    if !populated(&events)? {
        return Ok(());
    }
    if unsafe { libc::write(handle.kill.as_raw_fd(), b"1".as_ptr().cast(), 1) } < 0 {
        let e = io::Error::last_os_error();
        if gone(&e) {
            return Ok(());
        }
        return Err(e);
    }
    // Constraint: the kernel raises POLLPRI on cgroup.events when it changes; the timeout bounds a
    // missed notification.
    while populated(&events)? {
        let mut pfd = libc::pollfd {
            fd: events.as_raw_fd(),
            events: libc::POLLPRI,
            revents: 0,
        };
        unsafe { libc::poll(&mut pfd, 1, 1000) };
    }
    Ok(())
}

#[cfg(target_os = "linux")]
enum GroupSignal {
    Sent,
    Failed,
    Unsupported,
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
        return GroupSignal::Unsupported;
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
            GroupSignal::Unsupported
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
        GroupSignal::Unsupported => {}
    }
    let ok = unsafe { libc::killpg(pgid, libc::SIGTERM) == 0 };
    if ok {
        unsafe { libc::killpg(pgid, libc::SIGCONT) };
    }
    ok
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(resolved: &Path, owner: u32) -> FdFacts {
        FdFacts {
            cgroup2: true,
            owner,
            writable: true,
            resolved: resolved.to_path_buf(),
        }
    }

    #[test]
    fn a_handle_is_kept_only_for_the_peers_own_slice_under_its_own_manager() {
        let root = Path::new("/sys/fs/cgroup");
        let alice = UserId(1001);
        let path = |uid: u32, slice: &str| {
            root.join(format!(
                "user.slice/user-{uid}.slice/user@{uid}.service/{slice}/cgroup.kill"
            ))
        };
        let good = path(1001, "nicely_42.slice");
        let dir = check(&facts(&good, 1001), root, alice, 42, "nicely_42.slice").unwrap();
        assert_eq!(dir.join("cgroup.kill"), good);

        let refused =
            |f: FdFacts, pid: i32, slice: &str| check(&f, root, alice, pid, slice).is_err();
        assert!(refused(
            facts(&path(1002, "nicely_42.slice"), 1001),
            42,
            "nicely_42.slice"
        ));
        assert!(refused(facts(&good, 1002), 42, "nicely_42.slice"));
        assert!(refused(
            facts(&path(1001, "nicely_43.slice"), 1001),
            42,
            "nicely_42.slice"
        ));
        let nested = root.join(
            "user.slice/user-1001.slice/user@1001.service/nicely_42.slice/x.scope/cgroup.kill",
        );
        assert!(refused(facts(&nested, 1001), 42, "nicely_42.slice"));
        assert!(refused(
            facts(&path(1001, "nicely_43.slice"), 1001),
            42,
            "nicely_43.slice"
        ));
        let up = path(
            1001,
            "../../user-1002.slice/user@1002.service/nicely_42.slice",
        );
        assert!(refused(
            facts(&up, 1001),
            42,
            "../../user-1002.slice/user@1002.service/nicely_42.slice"
        ));
        let mut f = facts(&good, 1001);
        f.cgroup2 = false;
        assert!(refused(f, 42, "nicely_42.slice"));
        let mut f = facts(&good, 1001);
        f.writable = false;
        assert!(refused(f, 42, "nicely_42.slice"));
    }

    #[test]
    fn an_ordinary_file_is_refused_as_a_kill_handle() {
        let me = UserId(unsafe { libc::getuid() });
        let file = OwnedFd::from(tempfile::tempfile().unwrap());
        let pid = std::process::id() as i32;
        assert!(validate(file, Some(me), Some(pid), &format!("nicely_{pid}.slice")).is_err());
    }

    fn handle_on(dir: &Path) -> KillHandle {
        std::fs::create_dir_all(dir).unwrap();
        let kill = std::fs::File::create(dir.join("cgroup.kill")).unwrap();
        KillHandle {
            kill: OwnedFd::from(kill),
            dir: dir.to_path_buf(),
        }
    }

    fn killed(dir: &Path) -> bool {
        std::fs::read_to_string(dir.join("cgroup.kill")).unwrap_or_default() == "1"
    }

    #[test]
    fn an_empty_or_vanished_cgroup_needs_no_kill() {
        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("empty");
        let gone = dir.path().join("gone");
        let empty_handle = handle_on(&empty);
        std::fs::write(empty.join("cgroup.events"), "populated 0\nfrozen 0\n").unwrap();
        let gone_handle = handle_on(&gone);
        kill_and_wait(empty_handle, |e| panic!("{e}"));
        kill_and_wait(gone_handle, |e| panic!("{e}"));
        assert!(!killed(&empty) && !killed(&gone));
    }

    #[test]
    fn a_populated_slice_is_killed_and_waited_on_until_it_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let slice = dir.path().to_path_buf();
        let handle = handle_on(&slice);
        std::fs::write(slice.join("cgroup.events"), "populated 1\nfrozen 0\n").unwrap();
        let t = std::thread::spawn(move || kill_and_wait(handle, |e| panic!("{e}")));
        while !killed(dir.path()) {
            std::thread::yield_now();
        }
        assert!(
            !t.is_finished(),
            "returned while the slice was still populated"
        );
        std::fs::write(dir.path().join("cgroup.events"), "populated 0\nfrozen 0\n").unwrap();
        t.join().unwrap();
    }

    #[test]
    fn an_unreadable_cgroup_is_reported_and_retried_rather_than_taken_as_gone() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let slice = dir.path().to_path_buf();
        let handle = handle_on(&slice);
        let unreadable = slice.join("unreadable");
        let populated = slice.join("populated");
        std::fs::create_dir(&unreadable).unwrap();
        std::fs::write(&populated, "populated 1\n").unwrap();
        symlink(&unreadable, slice.join("cgroup.events")).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let t = std::thread::spawn(move || {
            kill_and_wait(handle, |e| {
                let _ = tx.send(e.to_string());
            })
        });
        rx.recv_timeout(Duration::from_secs(30))
            .expect("a read error was taken as an empty slice");
        symlink(&populated, slice.join("events.next")).unwrap();
        std::fs::rename(slice.join("events.next"), slice.join("cgroup.events")).unwrap();
        let kill = slice.join("cgroup.kill");
        while !t.is_finished() && std::fs::read(&kill).unwrap().is_empty() {
            std::thread::yield_now();
        }
        assert!(!t.is_finished(), "gave up on a slice it could not read");
        std::fs::write(&populated, "populated 0\n").unwrap();
        t.join().unwrap();
    }
}
