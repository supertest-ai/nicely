//! A task slice's lifetime lock and launch gate (ADR 0002 §4, §5).
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, exit};

/// Where `slice`'s lifetime lock lives: the user's own runtime directory, beside the bus, so the
/// user's sweep finds it from any pid namespace and whatever a caller's `XDG_RUNTIME_DIR` says.
pub(super) fn lock_path(slice: &str) -> PathBuf {
    PathBuf::from(format!("/run/user/{}/nicely", unsafe { libc::getuid() }))
        .join(format!("{slice}.lock"))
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
            file.lock()?;
            // A holder removes the file before it unlocks: a lock on a removed file guards nothing.
            let held = file.metadata()?;
            if std::fs::metadata(path).is_ok_and(|m| (m.dev(), m.ino()) == (held.dev(), held.ino()))
            {
                return Ok(SliceLock {
                    file,
                    path: path.to_path_buf(),
                });
            }
        }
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
/// says it is running (so inside its scope, in the slice) and waits for the wrapper's go. A
/// wrapper that dies before saying go closes the gate's socket, and the launcher exits without
/// running CMD, so no command starts late in a slice the server has already killed.
pub(super) struct Gate {
    ours: UnixStream,
    theirs: UnixStream,
}

impl Gate {
    pub(super) fn new() -> io::Result<Gate> {
        let (ours, theirs) = UnixStream::pair()?;
        Ok(Gate { ours, theirs })
    }

    /// The launcher's argv, to put before CMD's.
    pub(super) fn launcher(&self, exe: &Path) -> Vec<String> {
        vec![
            exe.display().to_string(),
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

    /// Once CMD's launcher is spawned: waits for it to say it runs, then says go. Returns at once
    /// if it never runs (its end closes).
    pub(super) fn open(self) {
        drop(self.theirs);
        let mut b = [0u8];
        if (&self.ours).read(&mut b).ok() == Some(1) && b[0] == b'r' {
            let _ = (&self.ours).write_all(b"g");
        }
    }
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
    let go =
        (&gate).write_all(b"r").is_ok() && (&gate).read(&mut b).ok() == Some(1) && b[0] == b'g';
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
