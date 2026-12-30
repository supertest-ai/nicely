use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, RawFd};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, exit};
use std::sync::{Condvar, Mutex};

pub(super) fn lock_path(slice: &str) -> PathBuf {
    lock_dir().join(format!("{slice}.lock"))
}

pub(super) fn lock_and_sweep(slice: &str) -> Option<SliceLock> {
    std::thread::spawn(sweep_stale_slices);
    SliceLock::take(&lock_path(slice)).ok()
}

// Constraint: not $XDG_RUNTIME_DIR, which callers may set differently: a sweep from any pid
// namespace must find the same lock.
fn lock_dir() -> PathBuf {
    PathBuf::from(format!("/run/user/{}/nicely", unsafe { libc::getuid() }))
}

pub(super) struct SliceLock {
    file: File,
    path: PathBuf,
}

impl SliceLock {
    fn open_or_create(path: &Path) -> io::Result<File> {
        if let Some(dir) = path.parent() {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir)?;
        }
        File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)
    }

    pub(super) fn take(path: &Path) -> io::Result<SliceLock> {
        loop {
            let file = Self::open_or_create(path)?;
            if let Some(lock) = Self::lock_if_current(file, path)? {
                return Ok(lock);
            }
        }
    }

    pub(super) fn create_and_try_take(path: &Path) -> io::Result<Option<SliceLock>> {
        Self::open_or_create(path)?;
        Self::try_take(path)
    }

    pub(super) fn try_take(path: &Path) -> io::Result<Option<SliceLock>> {
        let file = File::options().read(true).write(true).open(path)?;
        match file.try_lock() {
            Ok(()) => Self::lock_if_current(file, path),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(e)) => Err(e),
        }
    }

    // Constraint: flock locks the open file, not the path, and a holder removes the file before
    // it unlocks, so a lock counts only on the file still at `path`.
    fn lock_if_current(file: File, path: &Path) -> io::Result<Option<SliceLock>> {
        file.lock()?;
        let held = file.metadata()?;
        let current =
            std::fs::metadata(path).is_ok_and(|m| (m.dev(), m.ino()) == (held.dev(), held.ino()));
        Ok(current.then(|| SliceLock {
            file,
            path: path.to_path_buf(),
        }))
    }
}

impl Drop for SliceLock {
    // Constraint: remove the file before unlocking: a waiter woken by the unlock keeps its flock
    // on whatever file it opened, even one removed a moment later.
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        let _ = self.file.unlock();
    }
}

pub(crate) const GATE_ARG: &str = "__gate";

pub(super) struct Gate {
    wrapper_end: UnixStream,
    launcher_end: UnixStream,
}

impl Gate {
    pub(super) fn new() -> io::Result<Gate> {
        #[cfg(debug_assertions)]
        if std::env::var_os("NICELY_TEST_GATE_FAIL").is_some() {
            return Err(io::Error::other("NICELY_TEST_GATE_FAIL"));
        }
        let (wrapper_end, launcher_end) = UnixStream::pair()?;
        Ok(Gate {
            wrapper_end,
            launcher_end,
        })
    }

    // Constraint: /proc/<pid>/exe opens this process's loaded image even after an upgrade
    // replaces the file on disk.
    pub(super) fn launcher(&self) -> Vec<String> {
        vec![
            format!("/proc/{}/exe", std::process::id()),
            GATE_ARG.to_string(),
            self.launcher_end.as_raw_fd().to_string(),
        ]
    }

    // Constraint: only the launcher inherits this end because Rust opens every descriptor
    // close-on-exec.
    pub(super) fn pass_to(&self, c: &mut Command) {
        let fd = self.launcher_end.as_raw_fd();
        unsafe {
            c.pre_exec(move || {
                if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }

    // Constraint: one byte into an empty socket buffer never blocks.
    pub(super) fn open(self) {
        drop(self.launcher_end);
        let _ = (&self.wrapper_end).write_all(b"g");
    }
}

#[derive(Debug, PartialEq)]
pub(super) enum Registration {
    Kept,
    Refused,
    Lost,
}

pub(super) fn open_kill_file(cgroup: &Path) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_CLOEXEC)
        .open(cgroup.join("cgroup.kill"))
}

pub(super) fn register(server: &UnixStream, slice: &str, kill: BorrowedFd) -> Registration {
    let line = format!("KILL_HANDLE {slice}\n");
    if crate::fdpass::send_with_fd(server, line.as_bytes(), kill).is_err() {
        return Registration::Lost;
    }
    let _ = server.set_read_timeout(None);
    let mut unbuffered_reply = Vec::new();
    let mut b = [0u8];
    while (&*server).read(&mut b).ok() == Some(1) {
        if b[0] != b'\n' {
            unbuffered_reply.push(b[0]);
            continue;
        }
        match unbuffered_reply.as_slice() {
            b"KILL_HANDLE ok" => return Registration::Kept,
            b"KILL_HANDLE refused" => return Registration::Refused,
            _ => unbuffered_reply.clear(),
        }
    }
    Registration::Lost
}

pub(crate) fn launch(args: &[String]) -> ! {
    let (Some(fd), Some(cmd)) = (
        args.first().and_then(|f| f.parse::<RawFd>().ok()),
        args.get(1),
    ) else {
        eprintln!("nicely: usage: nicely {GATE_ARG} <fd> CMD...");
        exit(64)
    };
    let gate = unsafe { UnixStream::from_raw_fd(fd) };
    let mut b = [0u8];
    let go = (&gate).read(&mut b).ok() == Some(1) && b[0] == b'g';
    drop(gate);
    if !go {
        eprintln!("nicely: the task's wrapper is gone; not starting {cmd}");
        exit(1)
    }
    let err = Command::new(cmd).args(&args[2..]).exec();
    eprintln!("nicely: {cmd}: {err}");
    exit(127)
}

struct SliceReapGuard(i32);

fn slice_reap_locks() -> &'static (Mutex<std::collections::HashSet<i32>>, Condvar) {
    static LOCKS: std::sync::OnceLock<(Mutex<std::collections::HashSet<i32>>, Condvar)> =
        std::sync::OnceLock::new();
    LOCKS.get_or_init(|| (Mutex::new(std::collections::HashSet::new()), Condvar::new()))
}

fn lock_slice_reap(pid: i32) -> SliceReapGuard {
    let (lock, cv) = slice_reap_locks();
    let mut active = lock.lock().unwrap_or_else(|e| e.into_inner());
    while !active.insert(pid) {
        active = cv.wait(active).unwrap_or_else(|e| e.into_inner());
    }
    SliceReapGuard(pid)
}

impl Drop for SliceReapGuard {
    fn drop(&mut self) {
        let (lock, cv) = slice_reap_locks();
        let mut active = lock.lock().unwrap_or_else(|e| e.into_inner());
        active.remove(&self.0);
        cv.notify_all();
    }
}

fn dir_identity(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::metadata(path).ok()?;
    Some((m.dev(), m.ino()))
}

pub(super) fn pid_reused(
    expected: crate::engine::types::ProcKey,
    lookup: impl FnOnce(i32) -> Option<crate::engine::types::ProcKey>,
) -> bool {
    lookup(expected.pid).is_some_and(|cur| cur.start_time != expected.start_time)
}

// Constraint: an open cgroup.kill acts on the cgroup it was opened in, even after a new slice
// takes its name, so it is opened before the staleness checks.
pub(super) fn reap_slice_if(
    slice_dir: &Path,
    name: &str,
    still_stale: impl Fn() -> bool,
    stop: impl FnOnce(&str),
) -> bool {
    let Some(id_before) = dir_identity(slice_dir) else {
        return false;
    };
    let kill_file = OpenOptions::new()
        .write(true)
        .open(slice_dir.join("cgroup.kill"))
        .ok();
    if !still_stale() || dir_identity(slice_dir) != Some(id_before) {
        return false;
    }
    if let Some(mut f) = kill_file {
        let _ = f.write_all(b"1");
    }
    if !still_stale() || dir_identity(slice_dir) != Some(id_before) {
        return false;
    }
    stop(name);
    true
}

pub(crate) fn reap_task_slice(peer: crate::engine::types::ProcKey) {
    if peer.pid <= 0 {
        return;
    }
    let _guard = lock_slice_reap(peer.pid);
    let uid = unsafe { libc::getuid() };
    let slice_dir =
        crate::runtime::sampler::task_slice_dir(Path::new("/sys/fs/cgroup"), uid, peer.pid);
    let name = format!("nicely_{}.slice", peer.pid);
    let still_stale = || !pid_reused(peer, crate::runtime::sampler::proc_key_of);
    reap_slice_if(&slice_dir, &name, still_stale, |n| {
        super::stop_slice(n);
    });
}

fn parse_slice_pid(name: &str) -> Option<i32> {
    name.strip_prefix("nicely_")?
        .strip_suffix(".slice")?
        .parse::<i32>()
        .ok()
        .filter(|&pid| pid > 0)
}

pub(super) fn inside_a_task() -> bool {
    std::fs::read_to_string("/proc/self/cgroup")
        .is_ok_and(|membership| membership.trim_end().split('/').any(is_task_scope))
}

fn is_task_scope(unit: &str) -> bool {
    unit.strip_prefix("nicely-")
        .and_then(|rest| rest.strip_suffix(".scope"))
        .is_some_and(|pid| pid.parse::<u32>().is_ok())
}

pub(super) fn kill_and_stop(name: &str, cgroup: &Path) {
    // Constraint: `systemctl stop` alone waits out each unit's 90 s stop timeout for a container
    // whose PID 1 ignores SIGTERM. cgroup.kill needs Linux 5.14+.
    let _ = std::fs::write(cgroup.join("cgroup.kill"), "1");
    super::stop_slice(name);
}

pub(crate) fn sweep_stale_slices() {
    sweep_slices(Path::new("/sys/fs/cgroup"), &lock_dir(), |n| {
        super::stop_slice(n);
    });
}

pub(super) fn sweep_slices(cgroup_root: &Path, locks: &Path, stop: impl Fn(&str)) {
    let uid = unsafe { libc::getuid() };
    let slice = crate::runtime::sampler::task_slice_dir(cgroup_root, uid, 0);
    let Some(dir) = slice.parent() else {
        return;
    };
    let names: Vec<String> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .collect();
    let wrapper = |pid| crate::parent_and_name(pid).is_some_and(|(_, n)| n.starts_with("nicely"));
    for name in &names {
        let Some(pid) = parse_slice_pid(name) else {
            continue;
        };
        let _guard = lock_slice_reap(pid);
        let lock = match SliceLock::try_take(&locks.join(format!("{name}.lock"))) {
            Ok(Some(lock)) => Some(lock),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            _ => continue,
        };
        let slice_dir = dir.join(name);
        // Constraint: without a lock file, a process from another pid namespace that joins the
        // slice between this check and the cgroup.kill write is killed with the rest.
        let still_stale = || lock.is_some() || (!wrapper(pid) && slice_tree_visible(&slice_dir));
        reap_slice_if(&slice_dir, name, still_stale, &stop);
    }
}

// Constraint: cgroup.procs lists a process outside the reader's pid namespace as 0.
fn slice_tree_visible(dir: &Path) -> bool {
    std::fs::read_to_string(dir.join("cgroup.procs")).is_ok_and(|p| !p.lines().any(|l| l == "0"))
        && std::fs::read_dir(dir).is_ok_and(|es| {
            es.flatten()
                .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
                .all(|e| slice_tree_visible(&e.path()))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sweep_stops_a_dead_wrappers_slice_by_its_free_lock_else_only_when_it_sees_everything() {
        let root = tempfile::tempdir().unwrap();
        let locks = tempfile::tempdir().unwrap();
        let uid = unsafe { libc::getuid() };
        let parent = crate::runtime::sampler::task_slice_dir(root.path(), uid, 0);
        let parent = parent.parent().unwrap();
        let slice = |pid: i32, procs: Option<&str>| {
            let d = parent.join(format!("nicely_{pid}.slice"));
            std::fs::create_dir_all(&d).unwrap();
            if let Some(p) = procs {
                std::fs::write(d.join("cgroup.procs"), p).unwrap();
            }
            d
        };
        let lock = |pid: i32| locks.path().join(format!("nicely_{pid}.slice.lock"));
        slice(2_000_000_001, Some(""));
        slice(2_000_000_002, Some("2000000100\n2000000101\n"));
        let outer = slice(2_000_000_003, Some(""));
        std::fs::create_dir(outer.join("task.scope")).unwrap();
        std::fs::write(outer.join("task.scope/cgroup.procs"), "0\n").unwrap();
        let unreadable = slice(2_000_000_004, None);
        std::fs::create_dir(unreadable.join("cgroup.procs")).unwrap();
        slice(2_000_000_005, None);
        slice(std::process::id() as i32, Some(""));
        slice(2_000_000_006, Some("0\n"));
        std::fs::write(lock(2_000_000_006), "").unwrap();
        slice(2_000_000_007, Some(""));
        let held = File::create(lock(2_000_000_007)).unwrap();
        held.lock().unwrap();
        slice(2_000_000_008, Some(""));
        std::fs::create_dir(lock(2_000_000_008)).unwrap();

        for other in [
            "app.slice",
            "nicely-40.scope",
            "nicely_x.slice",
            "nicely_0.slice",
        ] {
            std::fs::create_dir(parent.join(other)).unwrap();
            std::fs::write(parent.join(other).join("cgroup.procs"), "").unwrap();
        }

        let stopped = Mutex::new(Vec::new());
        sweep_slices(root.path(), locks.path(), |n| {
            stopped.lock().unwrap().push(n.to_string())
        });
        let mut stopped = stopped.into_inner().unwrap();
        stopped.sort();
        assert_eq!(
            stopped,
            [
                "nicely_2000000001.slice",
                "nicely_2000000002.slice",
                "nicely_2000000006.slice"
            ]
        );
    }

    #[test]
    fn a_held_slice_lock_excludes_others_and_its_file_goes_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nicely/nicely_1.slice.lock");
        let lock = SliceLock::take(&path).unwrap();
        let other = File::open(&path).unwrap();
        assert!(matches!(
            other.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(lock);
        assert!(!path.exists());
    }

    #[test]
    fn a_lock_on_a_file_since_replaced_at_its_path_is_not_kept() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nicely_1.slice.lock");
        let stale = File::create(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(SliceLock::lock_if_current(stale, &path).unwrap().is_none());
        let stale = File::create(dir.path().join("old")).unwrap();
        std::fs::rename(dir.path().join("old"), dir.path().join("moved")).unwrap();
        let _fresh = SliceLock::take(&path).unwrap();
        assert!(SliceLock::lock_if_current(stale, &path).unwrap().is_none());
    }

    #[test]
    fn a_lock_on_the_file_at_its_path_is_kept_and_excludes_others() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nicely_1.slice.lock");
        let file = File::create(&path).unwrap();
        let lock = SliceLock::lock_if_current(file, &path).unwrap().unwrap();
        assert!(matches!(
            File::open(&path).unwrap().try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(lock);
        assert!(!path.exists());
    }

    #[test]
    fn opening_the_gate_never_waits_on_the_launcher() {
        let gate = Gate::new().unwrap();
        let mut launcher = gate.launcher_end.try_clone().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            gate.open();
            let _ = tx.send(());
        });
        rx.recv_timeout(std::time::Duration::from_secs(30))
            .expect("opening the gate waited on the launcher");
        let mut b = [0u8];
        launcher.read_exact(&mut b).unwrap();
        assert_eq!(launcher.read(&mut b).unwrap(), 0);
    }

    #[test]
    fn a_kill_handle_is_kept_refused_or_lost_as_the_server_answers() {
        let kill = tempfile::tempfile().unwrap();
        let ask = |answer: Option<&[u8]>| {
            let (wrapper, server) = UnixStream::pair().unwrap();
            if let Some(a) = answer {
                (&server).write_all(a).unwrap();
            }
            server.shutdown(std::net::Shutdown::Write).unwrap();
            let got = register(&wrapper, "nicely_1.slice", std::os::fd::AsFd::as_fd(&kill));
            let mut rest = Vec::new();
            (&wrapper).read_to_end(&mut rest).unwrap();
            let mut lines = crate::fdpass::FdLines::new(server);
            let line = lines.next_line();
            (got, line, lines.take_fds().len(), rest)
        };
        let (got, line, fds, rest) = ask(Some(b"KILL_HANDLE ok\nGRANT 2\n"));
        assert_eq!(got, Registration::Kept);
        assert_eq!(line.as_deref(), Some("KILL_HANDLE nicely_1.slice\n"));
        assert_eq!(fds, 1);
        assert_eq!(rest, b"GRANT 2\n");
        assert_eq!(ask(Some(b"KILL_HANDLE refused\n")).0, Registration::Refused);
        assert_eq!(ask(None).0, Registration::Lost);
    }
}
