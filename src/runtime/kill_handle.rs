//! Kill handles (ADR 0002 §4): a wrapper passes its slice's `cgroup.kill` descriptor over
//! `SCM_RIGHTS`; the server checks it using only the descriptor, keeps it, and writes `1` through
//! it when the task's connection closes while the slice is populated.
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Seek, Write};

    #[test]
    fn a_descriptor_sent_with_a_line_arrives_with_that_line() {
        let (client, server) = UnixStream::pair().unwrap();
        let mut file = tempfile::tempfile().unwrap();
        (&client).write_all(b"WANT 1\n").unwrap();
        send_with_fd(&client, "KILL_HANDLE nicely_7.slice\n", file.as_raw_fd()).unwrap();
        drop(client);

        let mut r = FdLineReader::new(server);
        assert_eq!(r.next_line().as_deref(), Some("WANT 1\n"));
        assert_eq!(
            r.next_line().as_deref(),
            Some("KILL_HANDLE nicely_7.slice\n")
        );
        let fd = r.take_fd().expect("the descriptor");
        // The received descriptor is the same open file: what's written through it is there.
        std::fs::File::from(fd)
            .write_all(b"through the handle")
            .unwrap();
        let mut got = String::new();
        file.rewind().unwrap();
        file.read_to_string(&mut got).unwrap();
        assert_eq!(got, "through the handle");
        assert!(r.take_fd().is_none());
        assert!(r.next_line().is_none());
    }

    #[test]
    fn lines_without_descriptors_read_as_lines_and_a_last_partial_line_is_kept() {
        let (client, server) = UnixStream::pair().unwrap();
        (&client).write_all(b"A\nB\nC").unwrap();
        drop(client);
        let mut r = FdLineReader::new(server);
        let lines: Vec<String> = std::iter::from_fn(|| r.next_line()).collect();
        assert_eq!(lines, ["A\n", "B\n", "C"]);
        assert!(r.take_fd().is_none());
    }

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
        // Another user's slice, even one alice could name.
        assert!(refused(
            facts(&path(1002, "nicely_42.slice"), 1001),
            42,
            "nicely_42.slice"
        ));
        // A file another user owns.
        assert!(refused(facts(&good, 1002), 42, "nicely_42.slice"));
        // Another slice than the one named, or a cgroup nested in it.
        assert!(refused(
            facts(&path(1001, "nicely_43.slice"), 1001),
            42,
            "nicely_42.slice"
        ));
        let nested = root.join(
            "user.slice/user-1001.slice/user@1001.service/nicely_42.slice/x.scope/cgroup.kill",
        );
        assert!(refused(facts(&nested, 1001), 42, "nicely_42.slice"));
        // Not the wrapper's own slice, or not a task slice's name at all.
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
        // Not a cgroup v2 file, or read-only.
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

    #[test]
    fn an_empty_or_vanished_cgroup_needs_no_kill() {
        let dir = tempfile::tempdir().unwrap();
        let handle = |d: &Path| KillHandle {
            kill: OwnedFd::from(tempfile::tempfile().unwrap()),
            dir: d.to_path_buf(),
        };
        std::fs::write(dir.path().join("cgroup.events"), "populated 0\nfrozen 0\n").unwrap();
        // Returns at once: neither waits on a slice that has nothing to kill.
        kill_and_wait(handle(dir.path()));
        kill_and_wait(handle(&dir.path().join("gone")));
    }
}
