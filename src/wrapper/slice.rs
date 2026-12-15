//! A task slice's lifetime lock and launch gate (ADR 0002 §4, §5).
use std::fs::File;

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
    fn a_waiter_woken_by_a_release_takes_the_lock_on_a_fresh_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nicely_1.slice.lock");
        let first = SliceLock::take(&path).unwrap();
        let waiter = {
            let path = path.clone();
            std::thread::spawn(move || SliceLock::take(&path).unwrap())
        };
        drop(first);
        let second = waiter.join().unwrap();
        // The second holder's file is the one at the path, so a third party is excluded by it.
        let other = File::open(&path).unwrap();
        assert!(matches!(
            other.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(second);
        assert!(!path.exists());
    }
}
