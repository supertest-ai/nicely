//! A jobserver lease asked for as `nicely run` asks: the client makes its own FIFO and sends its
//! descriptor with `REQ` over `SCM_RIGHTS` (ADR 0002 §4).
use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

/// A FIFO of the test's own at `path`, open read-write and non-blocking.
pub fn own_fifo(path: &Path) -> File {
    let _ = std::fs::remove_file(path);
    let c = CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0, "mkfifo");
    OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .unwrap()
}

/// Sends `line` (with a newline added) and `fd`, if any, in one message.
pub fn send(s: &UnixStream, line: &str, fd: Option<RawFd>) {
    let bytes = format!("{line}\n");
    let mut iov = libc::iovec {
        iov_base: bytes.as_ptr() as *mut _,
        iov_len: bytes.len(),
    };
    let space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) } as usize;
    let mut cmsg = vec![0u8; space];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    if let Some(fd) = fd {
        msg.msg_control = cmsg.as_mut_ptr().cast();
        msg.msg_controllen = space as _;
        unsafe {
            let h = libc::CMSG_FIRSTHDR(&msg);
            (*h).cmsg_level = libc::SOL_SOCKET;
            (*h).cmsg_type = libc::SCM_RIGHTS;
            (*h).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<RawFd>() as u32) as _;
            std::ptr::write_unaligned(libc::CMSG_DATA(h).cast::<RawFd>(), fd);
        }
    }
    let n = unsafe { libc::sendmsg(s.as_raw_fd(), &msg, 0) };
    assert_eq!(n, bytes.len() as isize, "{}", io::Error::last_os_error());
}

/// Connects to `sock`, sends `REQ want gate proto=P` with `fd` and returns the first reply line.
pub fn ask(sock: &Path, want: usize, proto: u64, fd: Option<RawFd>) -> (UnixStream, String) {
    let s = UnixStream::connect(sock).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    send(&s, &format!("REQ {want} gate proto={proto}"), fd);
    let mut line = String::new();
    BufReader::new(&s).read_line(&mut line).unwrap();
    (s, line.trim_end().to_string())
}

/// Tokens waiting in `fifo` now.
#[allow(dead_code)]
pub fn tokens_in(fifo: &mut File) -> usize {
    let mut buf = [0u8; 256];
    match fifo.read(&mut buf) {
        Ok(n) => n,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => 0,
        Err(e) => panic!("{e}"),
    }
}
