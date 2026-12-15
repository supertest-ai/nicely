//! Descriptors passed over the task socket with `SCM_RIGHTS` (ADR 0002 §4): a `nicely run` sends
//! the jobserver FIFO it made with its `REQ`, and the server checks it at the boundary.
use std::io;
use std::os::fd::{BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;

use crate::engine::types::UserId;

/// Sends `bytes` with one descriptor attached.
pub fn send_with_fd(_sock: &UnixStream, _bytes: &[u8], _fd: BorrowedFd) -> io::Result<()> {
    unimplemented!()
}

/// Newline-terminated lines read with `recvmsg`, keeping the descriptors that came with them.
pub struct FdLines {
    _stream: UnixStream,
}

impl FdLines {
    pub fn new(stream: UnixStream) -> Self {
        Self { _stream: stream }
    }

    /// The next line, with its newline; `None` at EOF, on an error or on invalid UTF-8.
    pub fn next_line(&mut self) -> Option<String> {
        unimplemented!()
    }

    /// Every descriptor received since the last call.
    pub fn take_fds(&mut self) -> Vec<OwnedFd> {
        unimplemented!()
    }
}

/// A jobserver FIFO is kept only if it is one, and its owner is the peer (ADR 0001 boundary).
pub fn check_fifo(_fd: BorrowedFd, _peer: Option<UserId>) -> Result<(), String> {
    unimplemented!()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::{Read, Write};
    use std::os::fd::AsFd;
    use std::os::unix::fs::MetadataExt;

    fn me() -> UserId {
        UserId(unsafe { libc::getuid() })
    }

    fn fifo(dir: &tempfile::TempDir) -> File {
        let path = dir.path().join("j.fifo");
        crate::token_fifo(&path, 0).unwrap()
    }

    #[test]
    fn a_descriptor_sent_with_a_line_arrives_with_that_line_and_no_other() {
        let dir = tempfile::tempdir().unwrap();
        let f = fifo(&dir);
        let (client, server) = UnixStream::pair().unwrap();
        send_with_fd(&client, b"REQ 2 gate proto=9\n", f.as_fd()).unwrap();
        (&client).write_all(b"DONE\n").unwrap();
        drop(client);

        let mut lines = FdLines::new(server);
        assert_eq!(lines.next_line().as_deref(), Some("REQ 2 gate proto=9\n"));
        let fds = lines.take_fds();
        assert_eq!(fds.len(), 1);
        let got = File::from(fds.into_iter().next().unwrap())
            .metadata()
            .unwrap();
        let sent = f.metadata().unwrap();
        assert_eq!((got.dev(), got.ino()), (sent.dev(), sent.ino()));
        assert_eq!(lines.next_line().as_deref(), Some("DONE\n"));
        assert!(lines.take_fds().is_empty());
        assert_eq!(lines.next_line(), None);
    }

    #[test]
    fn the_server_writes_through_a_passed_fifo_its_maker_has_unlinked() {
        let dir = tempfile::tempdir().unwrap();
        let mut f = fifo(&dir);
        let (client, server) = UnixStream::pair().unwrap();
        send_with_fd(&client, b"REQ 1 gate\n", f.as_fd()).unwrap();
        std::fs::remove_file(dir.path().join("j.fifo")).unwrap();
        let mut lines = FdLines::new(server);
        lines.next_line().unwrap();
        let mut theirs = File::from(lines.take_fds().pop().unwrap());
        theirs.write_all(b"++").unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(f.read(&mut buf).unwrap(), 2);
    }

    #[test]
    fn lines_split_across_reads_and_sharing_one_are_each_whole() {
        let (client, server) = UnixStream::pair().unwrap();
        (&client).write_all(b"PE").unwrap();
        (&client).write_all(b"AK_MC 5\nCPU 7\nDO").unwrap();
        (&client).write_all(b"NE").unwrap();
        drop(client);
        let mut lines = FdLines::new(server);
        assert_eq!(lines.next_line().as_deref(), Some("PEAK_MC 5\n"));
        assert_eq!(lines.next_line().as_deref(), Some("CPU 7\n"));
        // The last line ends at EOF without a newline, as BufRead::read_line gives it.
        assert_eq!(lines.next_line().as_deref(), Some("DONE"));
        assert_eq!(lines.next_line(), None);
    }

    #[test]
    fn only_a_fifo_owned_by_the_peer_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let f = fifo(&dir);
        assert_eq!(check_fifo(f.as_fd(), Some(me())), Ok(()));

        let other = UserId(me().0.wrapping_add(1));
        let err = check_fifo(f.as_fd(), Some(other)).unwrap_err();
        assert!(err.contains(&other.0.to_string()), "{err}");
        assert!(check_fifo(f.as_fd(), None).is_err(), "no peer uid, no FIFO");

        let plain = File::create(dir.path().join("plain")).unwrap();
        assert!(check_fifo(plain.as_fd(), Some(me())).is_err());
    }
}
