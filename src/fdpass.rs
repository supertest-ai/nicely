//! Descriptors passed over the task socket with `SCM_RIGHTS` (ADR 0002 §4): a `nicely run` sends
//! the jobserver FIFO it made with its `REQ`, and the server checks it at the boundary.
use std::io::{self, Write};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;

use crate::engine::types::UserId;

/// The most descriptors kept from one read; the kernel closes any beyond them.
const MAX_FDS: usize = 4;

/// Sends `bytes` with one descriptor attached to the first of them.
pub fn send_with_fd(sock: &UnixStream, bytes: &[u8], fd: BorrowedFd) -> io::Result<()> {
    let mut iov = libc::iovec {
        iov_base: bytes.as_ptr() as *mut libc::c_void,
        iov_len: bytes.len(),
    };
    let space = unsafe { libc::CMSG_SPACE(size_of::<RawFd>() as u32) } as usize;
    let mut control = vec![0u8; space];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = space as _;
    unsafe {
        let h = libc::CMSG_FIRSTHDR(&raw const msg);
        (*h).cmsg_level = libc::SOL_SOCKET;
        (*h).cmsg_type = libc::SCM_RIGHTS;
        (*h).cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as u32) as _;
        std::ptr::write_unaligned(libc::CMSG_DATA(h).cast::<RawFd>(), fd.as_raw_fd());
    }
    let sent = loop {
        let n = unsafe { libc::sendmsg(sock.as_raw_fd(), &raw const msg, 0) };
        if n >= 0 {
            break n as usize;
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    };
    // The descriptor went with the first byte; the rest of a short send is plain bytes.
    (&*sock).write_all(&bytes[sent..])
}

/// Newline-terminated lines read with `recvmsg`, keeping the descriptors that came with them.
/// A plain `read` would discard them.
pub struct FdLines {
    stream: UnixStream,
    buf: Vec<u8>,
    fds: Vec<OwnedFd>,
}

impl FdLines {
    pub fn new(stream: UnixStream) -> Self {
        Self {
            stream,
            buf: Vec::new(),
            fds: Vec::new(),
        }
    }

    /// The next line, with its newline; `None` at EOF, on an error or on invalid UTF-8. A last
    /// line without a newline is returned at EOF, as `BufRead::read_line` returns it.
    pub fn next_line(&mut self) -> Option<String> {
        loop {
            if let Some(i) = self.buf.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.buf.drain(..=i).collect();
                return String::from_utf8(line).ok();
            }
            match self.recv() {
                Ok(0) if self.buf.is_empty() => return None,
                Ok(0) => return String::from_utf8(std::mem::take(&mut self.buf)).ok(),
                Ok(_) => {}
                Err(_) => return None,
            }
        }
    }

    /// Every descriptor received since the last call.
    pub fn take_fds(&mut self) -> Vec<OwnedFd> {
        std::mem::take(&mut self.fds)
    }

    fn recv(&mut self) -> io::Result<usize> {
        let mut data = [0u8; 4096];
        let mut iov = libc::iovec {
            iov_base: data.as_mut_ptr().cast(),
            iov_len: data.len(),
        };
        let space = unsafe { libc::CMSG_SPACE((MAX_FDS * size_of::<RawFd>()) as u32) } as usize;
        // u64 keeps the control buffer aligned for `cmsghdr`.
        let mut control = vec![0u64; space.div_ceil(8)];
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &raw mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = control.as_mut_ptr().cast();
        msg.msg_controllen = space as _;
        #[cfg(target_os = "linux")]
        let flags = libc::MSG_CMSG_CLOEXEC;
        #[cfg(not(target_os = "linux"))]
        let flags = 0;
        let n = loop {
            let n = unsafe { libc::recvmsg(self.stream.as_raw_fd(), &raw mut msg, flags) };
            if n >= 0 {
                break n as usize;
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        };
        unsafe {
            let mut h = libc::CMSG_FIRSTHDR(&raw const msg);
            while !h.is_null() {
                if (*h).cmsg_level == libc::SOL_SOCKET && (*h).cmsg_type == libc::SCM_RIGHTS {
                    let len = (*h).cmsg_len as usize - libc::CMSG_LEN(0) as usize;
                    let p = libc::CMSG_DATA(h).cast::<RawFd>();
                    for i in 0..len / size_of::<RawFd>() {
                        let fd = std::ptr::read_unaligned(p.add(i));
                        // Owned at once, so every received descriptor is closed when dropped.
                        let owned = OwnedFd::from_raw_fd(fd);
                        libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
                        self.fds.push(owned);
                    }
                }
                h = libc::CMSG_NXTHDR(&raw const msg, h);
            }
        }
        self.buf.extend_from_slice(&data[..n]);
        Ok(n)
    }
}

/// A jobserver FIFO is kept only if it is one, and its owner is the peer (ADR 0001 boundary).
pub fn check_fifo(fd: BorrowedFd, peer: Option<UserId>) -> Result<(), String> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd.as_raw_fd(), &raw mut st) } != 0 {
        return Err(format!("fstat: {}", io::Error::last_os_error()));
    }
    if st.st_mode & libc::S_IFMT != libc::S_IFIFO {
        return Err("the descriptor is not a FIFO".into());
    }
    match peer {
        None => Err("the peer's uid is unknown".into()),
        Some(UserId(uid)) if uid != st.st_uid => Err(format!(
            "the FIFO is owned by uid {}, not by the peer's uid {uid}",
            st.st_uid
        )),
        Some(_) => Ok(()),
    }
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
