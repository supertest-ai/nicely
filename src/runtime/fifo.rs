use std::collections::HashMap;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;

use crate::engine::types::{ConnId, LeaseId, OpId};
use crate::engine::wire::WireKind;

enum FifoCmd {
    Adopt { op: OpId, fd: OwnedFd },
    Put { op: OpId, n: usize },
    Take { op: OpId, max: usize },
    Remove { op: OpId },
}

pub type ReceivedFifos = Arc<Mutex<HashMap<ConnId, OwnedFd>>>;

struct LeaseHandle {
    tx: mpsc::Sender<FifoCmd>,
    wakeup_wr: OwnedFd,
}

pub struct FifoManager {
    received: ReceivedFifos,
    out_tx: mpsc::Sender<WireKind>,
    leases: HashMap<LeaseId, LeaseHandle>,
    pending_makes: HashMap<OpId, LeaseId>,
}

impl FifoManager {
    pub fn new(received: ReceivedFifos, out_tx: mpsc::Sender<WireKind>) -> Self {
        Self {
            received,
            out_tx,
            leases: HashMap::new(),
            pending_makes: HashMap::new(),
        }
    }

    fn ensure_worker(&mut self, lease: LeaseId) -> io::Result<&LeaseHandle> {
        if !self.leases.contains_key(&lease) {
            let (tx, rx) = mpsc::channel::<FifoCmd>();
            let (wake_rd, wake_wr) = make_pipe()?;
            let out_tx = self.out_tx.clone();
            thread::Builder::new()
                .name(format!("nicely-fifo-{}", lease.0))
                .spawn(move || {
                    run_lease_worker(lease, rx, wake_rd, out_tx);
                })?;
            self.leases.insert(
                lease,
                LeaseHandle {
                    tx,
                    wakeup_wr: wake_wr,
                },
            );
        }
        Ok(self.leases.get(&lease).expect("just inserted"))
    }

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

    pub fn close_unadopted_fifo(&mut self, conn: ConnId) {
        self.received.lock().unwrap().remove(&conn);
    }

    pub fn make_fifo(&mut self, op: OpId, lease: LeaseId, conn: ConnId) {
        let Some(fd) = self.received.lock().unwrap().remove(&conn) else {
            let _ = self.out_tx.send(WireKind::OpFailed {
                op,
                error: "no jobserver FIFO from the lease's client".into(),
            });
            return;
        };
        let result = self.ensure_worker(lease).and_then(|h| {
            h.tx.send(FifoCmd::Adopt { op, fd })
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

    pub fn remove_fifo(&mut self, op: OpId, lease: LeaseId) {
        if let Some(h) = self.leases.get(&lease) {
            let b = [1u8; 1];
            let _ = unsafe { libc::write(h.wakeup_wr.as_raw_fd(), b.as_ptr().cast(), 1) };
            let _ = h.tx.send(FifoCmd::Remove { op });
            self.leases.remove(&lease);
        } else {
            let _ = self.out_tx.send(WireKind::FifoRemoved { op, lease });
        }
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
) {
    let mut fifo: Option<File> = None;

    for cmd in rx {
        match cmd {
            FifoCmd::Adopt { op, fd } => {
                // Constraint: O_NONBLOCK belongs to the open file description, which this passed
                // descriptor shares only with the client's sent copy; the client's working
                // descriptors are separate opens.
                let fl = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
                if fl < 0
                    || unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, fl | libc::O_NONBLOCK) }
                        < 0
                {
                    let _ = out_tx.send(WireKind::OpFailed {
                        op,
                        error: format!("adopt fifo: {}", io::Error::last_os_error()),
                    });
                    return;
                }
                fifo = Some(File::from(fd));
                let _ = out_tx.send(WireKind::FifoMade { op, lease });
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
            FifoCmd::Remove { op } => {
                drop(fifo.take());
                let _ = out_tx.send(WireKind::FifoRemoved { op, lease });
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::time::{Duration, Instant};

    const LEASE: LeaseId = LeaseId(1);

    fn adopted(dir: &Path) -> (FifoManager, mpsc::Receiver<WireKind>) {
        let fifo = crate::token_fifo(&dir.join("j.fifo"), 0).unwrap();
        let received: ReceivedFifos = Arc::default();
        received
            .lock()
            .unwrap()
            .insert(ConnId(1), OwnedFd::from(fifo));
        let (tx, rx) = mpsc::channel();
        let mut mgr = FifoManager::new(received, tx);
        mgr.make_fifo(OpId(1), LEASE, ConnId(1));
        assert!(matches!(
            rx.recv_timeout(Duration::from_secs(5)),
            Ok(WireKind::FifoMade { .. })
        ));
        (mgr, rx)
    }

    fn time_until(rx: &mpsc::Receiver<WireKind>, done: impl Fn(&WireKind) -> bool) -> Duration {
        let start = Instant::now();
        while !done(&rx.recv_timeout(Duration::from_secs(5)).unwrap()) {}
        start.elapsed()
    }

    #[test]
    fn a_put_behind_a_waiting_taker_runs_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let (mut mgr, rx) = adopted(dir.path());
        mgr.take_tokens(OpId(2), LEASE, 1);
        thread::sleep(Duration::from_millis(100));
        mgr.put_tokens(OpId(3), LEASE, 1);
        let put = time_until(&rx, |k| matches!(k, WireKind::TokensPut { n: 1, .. }));
        assert!(
            put < Duration::from_millis(500),
            "put waited {put:?} behind the taker"
        );
    }

    #[test]
    fn a_lease_whose_fifo_failed_is_not_served_by_its_old_worker() {
        let dir = tempfile::tempdir().unwrap();
        let (mut mgr, rx) = adopted(dir.path());
        mgr.on_wire_result(&WireKind::OpFailed {
            op: OpId(1),
            error: String::new(),
        });
        mgr.put_tokens(OpId(2), LEASE, 1);
        assert!(matches!(
            rx.recv_timeout(Duration::from_secs(5)),
            Ok(WireKind::OpFailed { op: OpId(2), .. })
        ));
    }
}
