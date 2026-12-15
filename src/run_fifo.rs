//! The jobserver FIFO a top-level `nicely run` makes in its own runtime directory (ADR 0002 §4),
//! the lock it holds on it until it has unlinked it, and the sweep of FIFOs runs killed while they
//! waited left behind.
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use crate::wrapper::slice::SliceLock;

/// Sweeps `dir`, then makes this run's FIFO there under its lock. The caller unlinks the FIFO
/// before it drops the lock, so the next run's sweep never sees one in use without its lock.
pub(crate) fn make(dir: &Path) -> io::Result<(PathBuf, File, SliceLock)> {
    sweep(dir);
    let path = dir.join(format!("r{}.fifo", std::process::id()));
    let lock = SliceLock::take(&lock_of(&path))?;
    crate::token_fifo(&path, 0).map(|f| (path, f, lock))
}

/// The lock a run holds on its FIFO at `fifo`.
fn lock_of(fifo: &Path) -> PathBuf {
    let mut lock = fifo.as_os_str().to_owned();
    lock.push(".lock");
    lock.into()
}

/// Removes the FIFOs (`r<pid>.fifo`) in `dir` of runs that are gone, and every lock file no one
/// holds. A FIFO goes only while the sweep holds its lock, and only if nothing has it open to read:
/// a make the run left running could still use it, so it stays with its lock file. One with no
/// lock file is an older run's, which may be between its `mkfifo` and its `open`: it stays.
fn sweep(dir: &Path) {
    let fifos: std::collections::BTreeSet<String> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .map(|n| n.strip_suffix(".lock").map_or(n.clone(), str::to_string))
        .filter(|n| {
            n.strip_prefix('r')
                .and_then(|n| n.strip_suffix(".fifo"))
                .is_some_and(|pid| !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()))
        })
        .collect();
    for name in fifos {
        let fifo = dir.join(name);
        let lock = lock_of(&fifo);
        let Ok(Some(held)) = SliceLock::try_take(&lock) else {
            continue;
        };
        match OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo)
        {
            Err(e) if e.raw_os_error() == Some(libc::ENXIO) => {
                let _ = std::fs::remove_file(&fifo);
            }
            // Still in use: letting go removes the lock file, so put it back for a later sweep.
            Ok(_) => {
                drop(held);
                let _ = OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .mode(0o600)
                    .open(&lock);
            }
            Err(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::token_fifo;

    #[test]
    fn the_run_sweep_removes_only_fifos_no_run_holds_or_has_open() {
        let d = tempfile::tempdir().unwrap();
        let p = |n: &str| d.path().join(n);
        // Made but never opened here: another test's fork would hold a copy of our descriptor.
        let mkfifo = |n: &str| {
            let c = std::ffi::CString::new(p(n).into_os_string().into_encoded_bytes()).unwrap();
            assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        };
        // A run killed while it waited: its FIFO and lock file left behind.
        mkfifo("r1.fifo");
        std::fs::write(lock_of(&p("r1.fifo")), "").unwrap();
        // A live run, which holds its lock.
        let _live = SliceLock::take(&lock_of(&p("r2.fifo"))).unwrap();
        mkfifo("r2.fifo");
        // A dead run's FIFO still open, by the make it left running.
        let _open = token_fifo(&p("r3.fifo"), 0).unwrap();
        std::fs::write(lock_of(&p("r3.fifo")), "").unwrap();
        // A run killed before it made its FIFO.
        std::fs::write(lock_of(&p("r4.fifo")), "").unwrap();
        // An older run's FIFO, which has no lock file: unopened between its `mkfifo` and `open`.
        mkfifo("r6.fifo");
        // A nested task's FIFO and socket: not a run's.
        mkfifo("n5.sock-r1.fifo");
        std::fs::write(p("n5.sock"), "").unwrap();

        sweep(d.path());
        assert!(!p("r1.fifo").exists() && !lock_of(&p("r1.fifo")).exists());
        assert!(p("r2.fifo").exists() && lock_of(&p("r2.fifo")).exists());
        assert!(p("r3.fifo").exists() && lock_of(&p("r3.fifo")).exists());
        assert!(!lock_of(&p("r4.fifo")).exists());
        assert!(p("r6.fifo").exists() && !lock_of(&p("r6.fifo")).exists());
        assert!(p("n5.sock-r1.fifo").exists() && p("n5.sock").exists());
        // Once the make it left running is done with it, the next sweep removes it.
        drop(_open);
        // A fork in another test may hold it until that child's exec: wait until nothing does.
        let t = std::time::Instant::now();
        while OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(p("r3.fifo"))
            .is_ok()
        {
            assert!(
                t.elapsed() < std::time::Duration::from_secs(30),
                "hang guard"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        sweep(d.path());
        assert!(!p("r3.fifo").exists() && !lock_of(&p("r3.fifo")).exists());
    }
}
