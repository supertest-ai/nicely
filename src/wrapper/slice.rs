//! A task slice's lifetime lock and launch gate (ADR 0002 §4, §5).
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, RawFd};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, exit};
use std::sync::{Condvar, Mutex};

/// Where `slice`'s lifetime lock lives: the user's own runtime directory, beside the bus, so the
/// user's sweep finds it from any pid namespace and whatever a caller's `XDG_RUNTIME_DIR` says.
fn lock_path(slice: &str) -> PathBuf {
    lock_dir().join(format!("{slice}.lock"))
}

/// Takes `slice`'s lock, and meanwhile sweeps this user's stale slices: a server run by another
/// user (ADR 0003) can't stop them.
pub(super) fn lock_and_sweep(slice: &str) -> Option<SliceLock> {
    std::thread::spawn(sweep_stale_slices);
    SliceLock::take(&lock_path(slice)).ok()
}

fn lock_dir() -> PathBuf {
    PathBuf::from(format!("/run/user/{}/nicely", unsafe { libc::getuid() }))
}

/// An exclusive `flock` on a slice's lock file, held from before the slice is made until it is
/// torn down. The user's sweep stops only slices whose lock it can take.
pub(super) struct SliceLock {
    file: File,
    path: PathBuf,
}

impl SliceLock {
    /// Takes the lock at `path`, waiting for any holder.
    pub(super) fn take(path: &Path) -> io::Result<SliceLock> {
        if let Some(dir) = path.parent() {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir)?;
        }
        loop {
            let file = File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(path)?;
            if let Some(lock) = Self::lock_if_current(file, path)? {
                return Ok(lock);
            }
        }
    }

    /// Takes the lock at `path` only if no one holds it: `Ok(None)` when someone does, or the file
    /// was replaced meanwhile.
    pub(super) fn try_take(path: &Path) -> io::Result<Option<SliceLock>> {
        let file = File::options().read(true).write(true).open(path)?;
        match file.try_lock() {
            Ok(()) => Self::lock_if_current(file, path),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(e)) => Err(e),
        }
    }

    /// Locks `file`, waiting for any holder, and keeps the lock only if `file` is still the one at
    /// `path`. A holder removes the file before it unlocks: a lock on a removed file guards nothing.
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
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        let _ = self.file.unlock();
    }
}

/// The argument that makes `nicely` a launch gate: `nicely __gate <fd> CMD...`.
pub(crate) const GATE_ARG: &str = "__gate";

/// The launch gate between the wrapper and CMD (ADR 0002 §4). CMD starts through a launcher that
/// waits for the wrapper's go. A wrapper that dies before saying go closes the gate's socket, and
/// the launcher exits without running CMD, so no command starts late in a slice the server has
/// already killed.
pub(super) struct Gate {
    ours: UnixStream,
    theirs: UnixStream,
}

impl Gate {
    pub(super) fn new() -> io::Result<Gate> {
        // Debug builds only: lets an e2e test see what the wrapper does without a gate.
        #[cfg(debug_assertions)]
        if std::env::var_os("NICELY_TEST_GATE_FAIL").is_some() {
            return Err(io::Error::other("NICELY_TEST_GATE_FAIL"));
        }
        let (ours, theirs) = UnixStream::pair()?;
        Ok(Gate { ours, theirs })
    }

    /// The launcher's argv, to put before CMD's: this wrapper's own loaded image, by
    /// `/proc/<pid>/exe`, so an upgrade that replaces nicely while the task waits doesn't matter.
    pub(super) fn launcher(&self) -> Vec<String> {
        vec![
            format!("/proc/{}/exe", std::process::id()),
            GATE_ARG.to_string(),
            self.theirs.as_raw_fd().to_string(),
        ]
    }

    /// Sets `c` to pass the launcher its end; only that child gets it, since every descriptor of
    /// ours is close-on-exec.
    pub(super) fn pass_to(&self, c: &mut Command) {
        let fd = self.theirs.as_raw_fd();
        unsafe {
            c.pre_exec(move || {
                if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }

    /// Once CMD's launcher is spawned: says go and closes the gate. One byte into an empty socket
    /// buffer never waits, so the wrapper's signal and stop handling starts at once.
    pub(super) fn open(self) {
        drop(self.theirs);
        let _ = (&self.ours).write_all(b"g");
    }
}

/// What became of a kill handle sent to the server.
#[derive(Debug, PartialEq)]
pub(super) enum Registration {
    /// The server holds it: CMD may start.
    Kept,
    /// The server refused it (or it couldn't be opened): the task runs without one, as a task
    /// without a slice does (ADR 0002 §4).
    Refused,
    /// The server went away before it answered: nothing holds this task, so CMD mustn't start.
    Lost,
}

/// Sends `slice`'s kill handle `kill` up `server` and reads the server's answer (ADR 0002 §4).
pub(super) fn register(server: &UnixStream, slice: &str, kill: BorrowedFd) -> Registration {
    let line = format!("KILL_HANDLE {slice}\n");
    if crate::fdpass::send_with_fd(server, line.as_bytes(), kill).is_err() {
        return Registration::Lost;
    }
    let _ = server.set_read_timeout(None);
    // Byte by byte: what follows the answer is read elsewhere.
    let mut reply = Vec::new();
    let mut b = [0u8];
    while (&*server).read(&mut b).ok() == Some(1) {
        if b[0] != b'\n' {
            reply.push(b[0]);
            continue;
        }
        match reply.as_slice() {
            b"KILL_HANDLE ok" => return Registration::Kept,
            b"KILL_HANDLE refused" => return Registration::Refused,
            _ => reply.clear(),
        }
    }
    Registration::Lost
}

/// `nicely __gate <fd> CMD...`: runs CMD once the wrapper at the other end of `<fd>` says go;
/// exits without running it if the wrapper is gone.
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

/// Serializes in-process slice reaps (`sweep_stale_slices` and `reap_task_slice`) per wrapper PID
/// without blocking unrelated slices.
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

/// True when `expected.pid` is currently held by a process with a different `start_time` (the PID
/// was recycled). `None` (exited and reaped) and a matching `start_time` (still an unreaped zombie
/// or closing) are not reused.
pub(super) fn pid_reused(
    expected: crate::engine::types::ProcKey,
    lookup: impl FnOnce(i32) -> Option<crate::engine::types::ProcKey>,
) -> bool {
    lookup(expected.pid).is_some_and(|cur| cur.start_time != expected.start_time)
}

/// Kills and stops a task slice if it still exists, still has the same cgroup directory inode,
/// and `still_stale()` still holds. Opens `cgroup.kill` before validating staleness so the write
/// only targets the cgroup observed as stale, never a fresh slice recreated under a reused PID.
/// Returns `true` if `stop` was invoked.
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

/// Reaps the Linux task slice (`nicely_<pid>.slice`) left behind when a wrapper disconnects
/// uncleanly. Validates the wrapper's `ProcKey` start time and cgroup directory inode so a
/// recycled PID's live slice is never touched.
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

/// At server start: stops this user's task slices whose wrapper is gone (a SIGKILLed wrapper can't
/// stop its own), and everything still running in them, as the wrapper would have. A wrapper is
/// gone when the sweep takes its slice's lock, held through the kill and the stop; the lock works
/// from any pid namespace. With no lock file (a wrapper before 0.11), it is gone when its pid is
/// no nicely process and every process in the slice is visible (`slice_tree_visible`): a server in
/// another pid namespace sees no wrapper at all. Known limit of that fallback: a process from
/// another namespace that joins between the last check and the `cgroup.kill` write (a few
/// milliseconds) is killed with the rest.
pub(crate) fn sweep_stale_slices() {
    sweep_slices(Path::new("/sys/fs/cgroup"), &lock_dir(), |n| {
        super::stop_slice(n);
    });
}

/// `sweep_stale_slices` over the cgroup tree at `cgroup_root`, with slice locks in `locks`.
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
    // Any nicely process will do: a slice is created and stopped by its own wrapper.
    let wrapper = |pid| crate::parent_and_name(pid).is_some_and(|(_, n)| n.starts_with("nicely"));
    for name in &names {
        let Some(pid) = parse_slice_pid(name) else {
            continue;
        };
        let _guard = lock_slice_reap(pid);
        // Held, or not takeable for any reason but a missing file: a wrapper may still own it.
        let lock = match SliceLock::try_take(&locks.join(format!("{name}.lock"))) {
            Ok(Some(lock)) => Some(lock),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            _ => continue,
        };
        let slice_dir = dir.join(name);
        let gone = || lock.is_some() || !wrapper(pid) && slice_tree_visible(&slice_dir);
        reap_slice_if(&slice_dir, name, gone, &stop);
    }
}

/// Every `cgroup.procs` in the cgroup tree at `dir` reads and lists no `0`, the pid the kernel
/// shows for a process outside the reader's pid namespace.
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
        // Pids above any kernel's pid_max: no process has them, so every wrapper reads as gone.
        let slice = |pid: i32, procs: Option<&str>| {
            let d = parent.join(format!("nicely_{pid}.slice"));
            std::fs::create_dir_all(&d).unwrap();
            if let Some(p) = procs {
                std::fs::write(d.join("cgroup.procs"), p).unwrap();
            }
            d
        };
        let lock = |pid: i32| locks.path().join(format!("nicely_{pid}.slice.lock"));
        // No lock file: judged by what the sweep can see.
        slice(2_000_000_001, Some(""));
        slice(2_000_000_002, Some("2000000100\n2000000101\n"));
        // A process outside our pid namespace shows as 0, here one level down.
        let outer = slice(2_000_000_003, Some(""));
        std::fs::create_dir(outer.join("task.scope")).unwrap();
        std::fs::write(outer.join("task.scope/cgroup.procs"), "0\n").unwrap();
        // A cgroup.procs that can't be read, even as root, and one that is missing.
        let unreadable = slice(2_000_000_004, None);
        std::fs::create_dir(unreadable.join("cgroup.procs")).unwrap();
        slice(2_000_000_005, None);
        // No lock file, but its pid is a live nicely process (this test binary): kept.
        slice(std::process::id() as i32, Some(""));
        // A lock no one holds: its wrapper is gone, whatever namespace its processes are in.
        slice(2_000_000_006, Some("0\n"));
        std::fs::write(lock(2_000_000_006), "").unwrap();
        // A held lock: a live wrapper, though its pid is nothing here.
        slice(2_000_000_007, Some(""));
        let held = File::create(lock(2_000_000_007)).unwrap();
        held.lock().unwrap();
        // A lock that can't be taken for another reason (here it can't be opened, even as root).
        slice(2_000_000_008, Some(""));
        std::fs::create_dir(lock(2_000_000_008)).unwrap();

        // Not a task slice, whatever it holds.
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
        // A waiter opened this file, then its holder released: removed it and unlocked.
        let stale = File::create(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(SliceLock::lock_if_current(stale, &path).unwrap().is_none());
        // Another holder since made a fresh file there: still not the file this waiter has.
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
        // A launcher that holds its end but never runs on (stopped, say).
        let mut launcher = gate.theirs.try_clone().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            gate.open();
            let _ = tx.send(());
        });
        rx.recv_timeout(std::time::Duration::from_secs(30))
            .expect("opening the gate waited on the launcher");
        let mut b = [0u8];
        launcher.read_exact(&mut b).unwrap();
        // EOF follows the go: the wrapper keeps no end of its own open.
        assert_eq!(launcher.read(&mut b).unwrap(), 0);
    }

    #[test]
    fn a_kill_handle_is_kept_refused_or_lost_as_the_server_answers() {
        let kill = tempfile::tempfile().unwrap();
        let ask = |answer: Option<&[u8]>| {
            let (wrapper, server) = UnixStream::pair().unwrap();
            match answer {
                Some(a) => (&server).write_all(a).unwrap(),
                None => server.shutdown(std::net::Shutdown::Write).unwrap(),
            }
            let got = register(&wrapper, "nicely_1.slice", std::os::fd::AsFd::as_fd(&kill));
            let mut lines = crate::fdpass::FdLines::new(server);
            let line = lines.next_line();
            (got, line, lines.take_fds().len())
        };
        let (got, line, fds) = ask(Some(b"KILL_HANDLE ok\n"));
        assert_eq!(got, Registration::Kept);
        assert_eq!(line.as_deref(), Some("KILL_HANDLE nicely_1.slice\n"));
        assert_eq!(fds, 1);
        assert_eq!(ask(Some(b"KILL_HANDLE refused\n")).0, Registration::Refused);
        // The server went away before it answered: not a refusal, since nothing holds the task.
        assert_eq!(ask(None).0, Registration::Lost);
    }
}
