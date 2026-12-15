//! Lifetime locks for task slices and `nicely run` FIFOs, and a slice's launch gate (ADR 0002 §4,
//! §5).
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, RawFd};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, exit};

/// Where `slice`'s lifetime lock lives: the user's own runtime directory, beside the bus, so the
/// user's sweep finds it from any pid namespace and whatever a caller's `XDG_RUNTIME_DIR` says.
pub(super) fn lock_path(slice: &str) -> PathBuf {
    lock_for(&lock_dir().join(slice))
}

/// The directory of every slice's lifetime lock.
pub(super) fn lock_dir() -> PathBuf {
    PathBuf::from(format!("/run/user/{}/nicely", unsafe { libc::getuid() }))
}

/// The lifetime lock of the thing at `path`, beside it.
pub(crate) fn lock_for(path: &Path) -> PathBuf {
    let mut lock = path.as_os_str().to_owned();
    lock.push(".lock");
    lock.into()
}

/// An exclusive `flock` held for a thing's whole life: a task slice, from before it is made until
/// it is torn down, or a `nicely run` FIFO. A sweep removes only what no one holds the lock of.
pub(crate) struct LifetimeLock {
    file: File,
    path: PathBuf,
}

impl LifetimeLock {
    /// Takes the lock at `path`, waiting for any holder.
    pub(crate) fn take(path: &Path) -> io::Result<LifetimeLock> {
        Self::acquire(path, true)
    }

    /// Takes the lock at `path` only if no one holds it: `None` while someone does.
    pub(crate) fn try_take(path: &Path) -> io::Result<Option<LifetimeLock>> {
        match Self::acquire(path, false) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(None),
            taken => taken.map(Some),
        }
    }

    fn acquire(path: &Path, wait: bool) -> io::Result<LifetimeLock> {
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
            if let Some(lock) = Self::lock_if_current(file, path, wait)? {
                return Ok(lock);
            }
        }
    }

    /// Locks `file`, waiting for any holder if `wait` (else failing with `WouldBlock`), and keeps
    /// the lock only if `file` is still the one at `path`. A holder removes the file before it
    /// unlocks: a lock on a removed file guards nothing.
    fn lock_if_current(file: File, path: &Path, wait: bool) -> io::Result<Option<LifetimeLock>> {
        if wait {
            file.lock()?;
        } else {
            file.try_lock()?;
        }
        let held = file.metadata()?;
        let current =
            std::fs::metadata(path).is_ok_and(|m| (m.dev(), m.ino()) == (held.dev(), held.ino()));
        Ok(current.then(|| LifetimeLock {
            file,
            path: path.to_path_buf(),
        }))
    }
}

impl Drop for LifetimeLock {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_held_slice_lock_excludes_others_and_its_file_goes_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nicely/nicely_1.slice.lock");
        let lock = LifetimeLock::take(&path).unwrap();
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
        assert!(
            LifetimeLock::lock_if_current(stale, &path, true)
                .unwrap()
                .is_none()
        );
        // Another holder since made a fresh file there: still not the file this waiter has.
        let stale = File::create(dir.path().join("old")).unwrap();
        std::fs::rename(dir.path().join("old"), dir.path().join("moved")).unwrap();
        let _fresh = LifetimeLock::take(&path).unwrap();
        assert!(
            LifetimeLock::lock_if_current(stale, &path, true)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_lock_on_the_file_at_its_path_is_kept_and_excludes_others() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nicely_1.slice.lock");
        let file = File::create(&path).unwrap();
        let lock = LifetimeLock::lock_if_current(file, &path, true)
            .unwrap()
            .unwrap();
        assert!(matches!(
            File::open(&path).unwrap().try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(lock);
        assert!(!path.exists());
    }

    #[test]
    fn a_free_lock_is_taken_at_once_and_a_held_one_is_left_to_its_holder() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nicely/nicely_1.slice.lock");
        let held = LifetimeLock::take(&path).unwrap();
        assert!(LifetimeLock::try_take(&path).unwrap().is_none());
        assert!(path.exists(), "the holder's lock file stays");
        drop(held);
        // Free, whether its file is left behind (a holder that died) or never made.
        std::fs::write(&path, "").unwrap();
        for _ in 0..2 {
            let got = LifetimeLock::try_take(&path).unwrap().expect("a free lock");
            assert!(matches!(
                File::open(&path).unwrap().try_lock(),
                Err(std::fs::TryLockError::WouldBlock)
            ));
            drop(got);
            assert!(!path.exists());
        }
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
