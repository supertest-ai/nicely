//! Serialized per-lease FIFO handler (ADR 0001 §2, §3, §6).
//!
//! Each lease gets a dedicated serialized command queue so `MakeFifo -> PutTokens / TakeTokens ->
//! RemoveFifo` execute in exact committed order.
//! - `MakeFifo` rolls back (unlinks) any created path if opening fails before posting `OpFailed`.
//! - `PutTokens` and `TakeTokens` report actual byte counts on partial I/O.
//! - Armed blocking takers poll `[fifo_fd, wakeup_rd]` so `CancelTaker` unblocks immediately and
//!   reconciles any byte read during cancellation by `OpId`.
use std::collections::HashMap;
use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd};
use std::path::PathBuf;
use std::sync::mpsc;
use std::thread;

use crate::engine::types::{LeaseId, OpId};
use crate::engine::wire::WireKind;

enum FifoCmd {
    Make { op: OpId, path: PathBuf },
    Put { op: OpId, n: usize },
    Take { op: OpId, max: usize },
    Remove { op: OpId, path: PathBuf },
}

struct LeaseHandle {
    tx: mpsc::Sender<FifoCmd>,
    wakeup_wr: OwnedFd,
    fifo_fd_for_hint: Option<std::sync::Arc<std::sync::Mutex<Option<i32>>>>,
}

/// Manages serialized per-lease FIFO workers and posts result `WireKind`s back onto the main FIFO.
pub struct FifoManager {
    dir: PathBuf,
    out_tx: mpsc::Sender<WireKind>,
    leases: HashMap<LeaseId, LeaseHandle>,
    pending_makes: HashMap<OpId, LeaseId>,
}

impl FifoManager {
    pub fn new(dir: PathBuf, out_tx: mpsc::Sender<WireKind>) -> Self {
        Self {
            dir,
            out_tx,
            leases: HashMap::new(),
            pending_makes: HashMap::new(),
        }
    }

    fn ensure_worker(&mut self, lease: LeaseId) -> io::Result<&LeaseHandle> {
        if !self.leases.contains_key(&lease) {
            let (tx, rx) = mpsc::channel::<FifoCmd>();
            let (wake_rd, wake_wr) = make_pipe()?;
            let hint_fd = std::sync::Arc::new(std::sync::Mutex::new(None));
            let hint_fd_worker = hint_fd.clone();
            let out_tx = self.out_tx.clone();
            thread::Builder::new()
                .name(format!("nicely-fifo-{}", lease.0))
                .spawn(move || {
                    run_lease_worker(lease, rx, wake_rd, out_tx, hint_fd_worker);
                })?;
            self.leases.insert(
                lease,
                LeaseHandle {
                    tx,
                    wakeup_wr: wake_wr,
                    fifo_fd_for_hint: Some(hint_fd),
                },
            );
        }
        Ok(self.leases.get(&lease).expect("just inserted"))
    }

    /// Reclaims worker handles whose `MakeFifo` failed (since no `RemoveFifo` will be issued).
    pub fn on_wire_result(&mut self, kind: &WireKind) {
        match kind {
            WireKind::FifoMade { op, .. } => {
                self.pending_makes.remove(op);
            }
            WireKind::OpFailed { op, .. } => {
                if let Some(lid) = self.pending_makes.remove(op) {
                    self.leases.remove(&lid);
                }
            }
            _ => {}
        }
    }

    pub fn make_fifo(&mut self, op: OpId, lease: LeaseId) {
        let path = self.dir.join(format!("l{}.fifo", lease.0));
        let result = self.ensure_worker(lease).and_then(|h| {
            h.tx.send(FifoCmd::Make { op, path })
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "FIFO worker exited"))
        });
        match result {
            Ok(()) => {
                self.pending_makes.insert(op, lease);
            }
            Err(e) => {
                self.leases.remove(&lease);
                let _ = self.out_tx.send(WireKind::OpFailed {
                    op,
                    error: format!("prepare FIFO worker: {e}"),
                });
            }
        }
    }

    pub fn put_tokens(&mut self, op: OpId, lease: LeaseId, n: usize) {
        match self.ensure_worker(lease) {
            Ok(h) => {
                // Wake any armed taker so Put is never delayed behind a poll.
                let b = [1u8; 1];
                let _ = unsafe { libc::write(h.wakeup_wr.as_raw_fd(), b.as_ptr().cast(), 1) };
                let _ = h.tx.send(FifoCmd::Put { op, n });
            }
            Err(e) => {
                let _ = self.out_tx.send(WireKind::OpFailed {
                    op,
                    error: format!("spawn fifo worker: {e}"),
                });
            }
        }
    }

    pub fn take_tokens(&mut self, op: OpId, lease: LeaseId, max: usize) {
        match self.ensure_worker(lease) {
            Ok(h) => {
                let _ = h.tx.send(FifoCmd::Take { op, max });
            }
            Err(e) => {
                let _ = self.out_tx.send(WireKind::OpFailed {
                    op,
                    error: format!("spawn fifo worker: {e}"),
                });
            }
        }
    }

    pub fn cancel_taker(&self, lease: LeaseId) {
        if let Some(h) = self.leases.get(&lease) {
            let b = [1u8; 1];
            let _ = unsafe { libc::write(h.wakeup_wr.as_raw_fd(), b.as_ptr().cast(), 1) };
        }
    }

    pub fn remove_fifo(&mut self, op: OpId, lease: LeaseId, path: String) {
        if let Some(h) = self.leases.get(&lease) {
            // Wake any armed taker so Remove executes promptly behind it.
            let b = [1u8; 1];
            let _ = unsafe { libc::write(h.wakeup_wr.as_raw_fd(), b.as_ptr().cast(), 1) };
            let _ = h.tx.send(FifoCmd::Remove {
                op,
                path: PathBuf::from(path),
            });
            self.leases.remove(&lease);
        } else {
            let _ = std::fs::remove_file(&path);
            let _ = self.out_tx.send(WireKind::FifoRemoved { op, lease });
        }
    }

    /// Reads current FIFO occupancy hints via `FIONREAD` (hint only, never ledger truth).
    pub fn free_hints(&self) -> Vec<(LeaseId, usize)> {
        let mut out = Vec::new();
        for (&lid, h) in &self.leases {
            if let Some(slot) = &h.fifo_fd_for_hint
                && let Ok(guard) = slot.lock()
                && let Some(fd) = *guard
            {
                let mut n: libc::c_int = 0;
                if unsafe { libc::ioctl(fd, libc::FIONREAD, &raw mut n) } == 0 && n >= 0 {
                    out.push((lid, n as usize));
                }
            }
        }
        out
    }
}

fn make_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0i32; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    for fd in fds {
        unsafe {
            let fl = libc::fcntl(fd, libc::F_GETFL);
            libc::fcntl(fd, libc::F_SETFL, fl | libc::O_NONBLOCK);
            let cd = libc::fcntl(fd, libc::F_GETFD);
            libc::fcntl(fd, libc::F_SETFD, cd | libc::FD_CLOEXEC);
        }
    }
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

fn drain_pipe(fd: i32) {
    let mut buf = [0u8; 64];
    while unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) } > 0 {}
}

fn run_lease_worker(
    lease: LeaseId,
    rx: mpsc::Receiver<FifoCmd>,
    wake_rd: OwnedFd,
    out_tx: mpsc::Sender<WireKind>,
    hint_fd: std::sync::Arc<std::sync::Mutex<Option<i32>>>,
) {
    let mut fifo: Option<File> = None;
    let mut _probe: Option<File> = None;

    for cmd in rx {
        match cmd {
            FifoCmd::Make { op, path } => {
                let _ = std::fs::remove_file(&path);
                let cpath = match CString::new(path.to_string_lossy().as_bytes()) {
                    Ok(c) => c,
                    Err(e) => {
                        let _ = out_tx.send(WireKind::OpFailed {
                            op,
                            error: format!("invalid fifo path: {e}"),
                        });
                        return;
                    }
                };
                if unsafe { libc::mkfifo(cpath.as_ptr(), 0o600) } != 0 {
                    let _ = out_tx.send(WireKind::OpFailed {
                        op,
                        error: format!("mkfifo: {}", io::Error::last_os_error()),
                    });
                    return;
                }
                let open_res = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&path)
                    .and_then(|f| {
                        // Read-only O_NONBLOCK fd for FIONREAD: on macOS FIONREAD on O_RDWR
                        // reports the write side.
                        let p = OpenOptions::new()
                            .read(true)
                            .custom_flags(libc::O_NONBLOCK)
                            .open(&path)?;
                        Ok((f, p))
                    });
                match open_res {
                    Ok((f, p)) => {
                        if let Ok(mut g) = hint_fd.lock() {
                            *g = Some(p.as_raw_fd());
                        }
                        fifo = Some(f);
                        _probe = Some(p);
                        let _ = out_tx.send(WireKind::FifoMade {
                            op,
                            lease,
                            path: path.display().to_string(),
                        });
                    }
                    Err(e) => {
                        // ADR §2 P1 #1: atomic rollback — unlink created path before OpFailed,
                        // and exit worker so descriptors/thread are never leaked.
                        let _ = std::fs::remove_file(&path);
                        let _ = out_tx.send(WireKind::OpFailed {
                            op,
                            error: format!("open fifo: {e}"),
                        });
                        return;
                    }
                }
            }
            FifoCmd::Put { op, n } => {
                let Some(f) = fifo.as_mut() else {
                    let _ = out_tx.send(WireKind::OpFailed {
                        op,
                        error: "fifo not open".into(),
                    });
                    continue;
                };
                let buf = vec![b'+'; n];
                match f.write(&buf) {
                    Ok(written) => {
                        let _ = out_tx.send(WireKind::TokensPut {
                            op,
                            lease,
                            n: written,
                        });
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        let _ = out_tx.send(WireKind::TokensPut { op, lease, n: 0 });
                    }
                    Err(e) => {
                        let _ = out_tx.send(WireKind::OpFailed {
                            op,
                            error: format!("put tokens: {e}"),
                        });
                    }
                }
            }
            FifoCmd::Take { op, max } => {
                let Some(f) = fifo.as_mut() else {
                    let _ = out_tx.send(WireKind::OpFailed {
                        op,
                        error: "fifo not open".into(),
                    });
                    continue;
                };
                drain_pipe(wake_rd.as_raw_fd());
                let mut buf = vec![0u8; max];
                // First try non-blocking read immediately.
                match f.read(&mut buf) {
                    Ok(n) if n > 0 => {
                        let _ = out_tx.send(WireKind::TokensTaken { op, lease, n });
                        continue;
                    }
                    Err(e) if e.kind() != io::ErrorKind::WouldBlock => {
                        let _ = out_tx.send(WireKind::OpFailed {
                            op,
                            error: format!("take tokens: {e}"),
                        });
                        continue;
                    }
                    _ => {}
                }
                // Arm cancellable poll on [fifo_fd, wake_rd] (up to 1s so we stay responsive).
                let mut pfds = [
                    libc::pollfd {
                        fd: f.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    },
                    libc::pollfd {
                        fd: wake_rd.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    },
                ];
                let prc = unsafe { libc::poll(pfds.as_mut_ptr(), 2, 1000) };
                if prc > 0 && (pfds[0].revents & libc::POLLIN) != 0 {
                    let n = f.read(&mut buf).unwrap_or(0);
                    let _ = out_tx.send(WireKind::TokensTaken { op, lease, n });
                } else {
                    if prc > 0 && (pfds[1].revents & libc::POLLIN) != 0 {
                        drain_pipe(wake_rd.as_raw_fd());
                    }
                    let _ = out_tx.send(WireKind::TokensTaken { op, lease, n: 0 });
                }
            }
            FifoCmd::Remove { op, path } => {
                if let Ok(mut g) = hint_fd.lock() {
                    *g = None;
                }
                drop(_probe.take());
                drop(fifo.take());
                let _ = std::fs::remove_file(&path);
                let _ = out_tx.send(WireKind::FifoRemoved { op, lease });
                break;
            }
        }
    }
}
