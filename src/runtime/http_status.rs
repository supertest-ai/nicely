//! Read-only loopback HTTP status endpoint (`GET /v1/status`).
//!
//! Serves a pre-serialized JSON summary of in-memory daemon state with zero third-party HTTP
//! dependencies, bounded concurrency, and deterministic socket release on `stop()`.
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant};

const MAX_CONCURRENT_CONNS: usize = 16;
const MAX_REQUEST_BYTES: usize = 4096;
const IO_TIMEOUT: Duration = Duration::from_secs(2);
const BIND_RETRY_WINDOW: Duration = Duration::from_millis(200);
const STOP_DRAIN_WINDOW: Duration = Duration::from_millis(50);

pub struct StatusHttpServer {
    bound_addr: SocketAddr,
    payload: Arc<RwLock<Arc<Vec<u8>>>>,
    active: Arc<AtomicUsize>,
    stop_tx: Option<UnixStream>,
    accept_thread: Option<thread::JoinHandle<()>>,
}

impl StatusHttpServer {
    /// Binds a read-only HTTP listener on `addr` (must be loopback) serving `GET /v1/status`.
    pub fn start(addr: SocketAddr, initial_json: Vec<u8>) -> io::Result<Self> {
        if !addr.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("--status-http must bind to a loopback address, got {addr}"),
            ));
        }

        let ctx = |e: io::Error| io::Error::new(e.kind(), format!("--status-http {addr}: {e}"));

        // Briefly retry EADDRINUSE so immediate server restarts/upgrades on BSD/macOS don't race
        // with loopback FIN_WAIT_2 -> TIME_WAIT kernel teardown of a just-closed request socket.
        let bind_deadline = Instant::now() + BIND_RETRY_WINDOW;
        let listener = loop {
            match TcpListener::bind(addr) {
                Ok(l) => break l,
                Err(e)
                    if e.kind() == io::ErrorKind::AddrInUse
                        && addr.port() != 0
                        && Instant::now() < bind_deadline =>
                {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(e) => return Err(ctx(e)),
            }
        };
        let bound_addr = listener.local_addr().map_err(ctx)?;
        listener.set_nonblocking(true).map_err(ctx)?;

        let (stop_tx, stop_rx) = UnixStream::pair().map_err(ctx)?;
        stop_rx.set_nonblocking(true).map_err(ctx)?;

        let payload = Arc::new(RwLock::new(Arc::new(initial_json)));
        let active = Arc::new(AtomicUsize::new(0));

        let thread_payload = Arc::clone(&payload);
        let thread_active = Arc::clone(&active);
        let accept_thread = thread::Builder::new()
            .name("nicely-status-http".into())
            .spawn(move || accept_loop(listener, stop_rx, thread_payload, thread_active))
            .map_err(ctx)?;

        Ok(Self {
            bound_addr,
            payload,
            active,
            stop_tx: Some(stop_tx),
            accept_thread: Some(accept_thread),
        })
    }

    pub fn bound_addr(&self) -> SocketAddr {
        self.bound_addr
    }

    pub fn update(&self, json: Vec<u8>) {
        if let Ok(mut guard) = self.payload.write() {
            *guard = Arc::new(json);
        }
    }

    /// Stops accepting connections, joins the accept thread so the listening socket is closed,
    /// and briefly waits for in-flight request handlers to finish.
    pub fn stop(&mut self) {
        self.stop_tx.take();
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
        let drain_deadline = Instant::now() + STOP_DRAIN_WINDOW;
        while self.active.load(Ordering::Acquire) > 0 && Instant::now() < drain_deadline {
            thread::sleep(Duration::from_millis(2));
        }
    }
}

impl Drop for StatusHttpServer {
    fn drop(&mut self) {
        self.stop();
    }
}

struct ActiveGuard(Arc<AtomicUsize>);

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn try_acquire_slot(active: &Arc<AtomicUsize>) -> Option<ActiveGuard> {
    let mut cur = active.load(Ordering::Acquire);
    loop {
        if cur >= MAX_CONCURRENT_CONNS {
            return None;
        }
        match active.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Some(ActiveGuard(Arc::clone(active))),
            Err(next) => cur = next,
        }
    }
}

fn accept_loop(
    listener: TcpListener,
    stop_rx: UnixStream,
    payload: Arc<RwLock<Arc<Vec<u8>>>>,
    active: Arc<AtomicUsize>,
) {
    let listener_fd = listener.as_raw_fd();
    let stop_fd = stop_rx.as_raw_fd();

    loop {
        let mut fds = [
            libc::pollfd {
                fd: listener_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_fd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];

        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }

        if fds[1].revents != 0 {
            break;
        }

        if (fds[0].revents & libc::POLLIN) != 0 {
            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let Some(guard) = try_acquire_slot(&active) else {
                            let mut s = stream;
                            let _ = s.set_nonblocking(false);
                            let _ = s.set_write_timeout(Some(Duration::from_millis(200)));
                            let _ = write_response(
                                &mut s,
                                "503 Service Unavailable",
                                &[],
                                br#"{"error":"too many concurrent requests"}"#,
                                true,
                            );
                            continue;
                        };
                        let payload = Arc::clone(&payload);
                        let _ = thread::Builder::new().name("nicely-http-req".into()).spawn(
                            move || {
                                let _guard = guard;
                                handle_connection(stream, &payload);
                            },
                        );
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => {
                        thread::sleep(Duration::from_millis(50));
                        break;
                    }
                }
            }
        }

        if (fds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
            break;
        }
    }
}

enum ParseOutcome<'a> {
    Request { method: &'a str, path: &'a str },
    BadRequest,
}

fn parse_request_line(buf: &[u8]) -> ParseOutcome<'_> {
    let Ok(text) = std::str::from_utf8(buf) else {
        return ParseOutcome::BadRequest;
    };
    let Some(first_line) = text.lines().next() else {
        return ParseOutcome::BadRequest;
    };
    let line = first_line.trim_end_matches('\r');
    let mut parts = line.split(' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return ParseOutcome::BadRequest;
    };
    if !matches!(version, "HTTP/1.0" | "HTTP/1.1") || method.is_empty() || !target.starts_with('/')
    {
        return ParseOutcome::BadRequest;
    }
    let path = target.split('?').next().unwrap_or(target);
    ParseOutcome::Request { method, path }
}

fn headers_complete(buf: &[u8]) -> bool {
    buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.windows(2).any(|w| w == b"\n\n")
}

fn handle_connection(mut stream: TcpStream, payload: &RwLock<Arc<Vec<u8>>>) {
    // On BSD/macOS, accepted sockets inherit O_NONBLOCK from a nonblocking listener.
    if stream.set_nonblocking(false).is_err() {
        return;
    }
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
    let read_deadline = Instant::now() + IO_TIMEOUT;

    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    loop {
        let remaining_time = read_deadline.saturating_duration_since(Instant::now());
        if remaining_time.is_zero() || stream.set_read_timeout(Some(remaining_time)).is_err() {
            return;
        }
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                let remaining = MAX_REQUEST_BYTES.saturating_sub(buf.len());
                if n > remaining {
                    let _ = write_response(
                        &mut stream,
                        "431 Request Header Fields Too Large",
                        &[],
                        br#"{"error":"request headers too large"}"#,
                        true,
                    );
                    return;
                }
                buf.extend_from_slice(&chunk[..n]);
                if headers_complete(&buf) {
                    break;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return,
        }
    }

    if buf.is_empty() {
        return;
    }

    match parse_request_line(&buf) {
        ParseOutcome::BadRequest => {
            let _ = write_response(
                &mut stream,
                "400 Bad Request",
                &[],
                br#"{"error":"bad request"}"#,
                true,
            );
        }
        ParseOutcome::Request {
            method,
            path: "/v1/status",
        } => match method {
            "GET" => {
                let body = payload
                    .read()
                    .map(|g| Arc::clone(&g))
                    .unwrap_or_else(|_| Arc::new(b"{}".to_vec()));
                let _ = write_response(&mut stream, "200 OK", &[], &body, true);
            }
            "HEAD" => {
                let body = payload
                    .read()
                    .map(|g| Arc::clone(&g))
                    .unwrap_or_else(|_| Arc::new(b"{}".to_vec()));
                let _ = write_response(&mut stream, "200 OK", &[], &body, false);
            }
            _ => {
                let _ = write_response(
                    &mut stream,
                    "405 Method Not Allowed",
                    &[("Allow", "GET, HEAD")],
                    br#"{"error":"method not allowed"}"#,
                    true,
                );
            }
        },
        ParseOutcome::Request { method, .. } => {
            let _ = write_response(
                &mut stream,
                "404 Not Found",
                &[],
                br#"{"error":"not found"}"#,
                method != "HEAD",
            );
        }
    }
}

fn write_response(
    stream: &mut TcpStream,
    status: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
    send_body: bool,
) -> io::Result<()> {
    let mut header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nCache-Control: no-store\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        header.push_str(k);
        header.push_str(": ");
        header.push_str(v);
        header.push_str("\r\n");
    }
    header.push_str("\r\n");
    stream.write_all(header.as_bytes())?;
    if send_body && !body.is_empty() {
        stream.write_all(body)?;
    }
    stream.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    fn roundtrip(addr: SocketAddr, req: &str) -> String {
        let mut s = TcpStream::connect(addr).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s.write_all(req.as_bytes()).unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).unwrap();
        resp
    }

    #[test]
    fn rejects_non_loopback_bind_addresses() {
        let err = StatusHttpServer::start(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
            b"{}".to_vec(),
        )
        .err()
        .expect("0.0.0.0 must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn serves_status_updates_and_enforces_read_only_routes() {
        let mut srv = StatusHttpServer::start(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            br#"{"schema_version":1,"running":0}"#.to_vec(),
        )
        .expect("bind loopback");
        let addr = srv.bound_addr();

        let resp = roundtrip(addr, "GET /v1/status HTTP/1.1\r\nHost: localhost\r\n\r\n");
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp}");
        assert!(
            resp.contains("Content-Type: application/json\r\n"),
            "{resp}"
        );
        assert!(resp.contains("Cache-Control: no-store\r\n"), "{resp}");
        assert!(
            resp.ends_with("\r\n\r\n{\"schema_version\":1,\"running\":0}"),
            "{resp}"
        );

        // Query string is ignored on /v1/status.
        srv.update(br#"{"schema_version":1,"running":3}"#.to_vec());
        let updated = roundtrip(
            addr,
            "GET /v1/status?ts=1 HTTP/1.1\r\nHost: localhost\r\n\r\n",
        );
        assert!(
            updated.ends_with("\r\n\r\n{\"schema_version\":1,\"running\":3}"),
            "{updated}"
        );

        // HEAD sends headers and Content-Length with empty body.
        let head = roundtrip(addr, "HEAD /v1/status HTTP/1.1\r\nHost: localhost\r\n\r\n");
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert!(head.contains("Content-Length: 32\r\n"), "{head}");
        assert!(head.ends_with("\r\n\r\n"), "{head}");

        // Non-GET/HEAD rejected as read-only.
        let post = roundtrip(
            addr,
            "POST /v1/status HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n",
        );
        assert!(
            post.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"),
            "{post}"
        );
        assert!(post.contains("Allow: GET, HEAD\r\n"), "{post}");

        // Unknown path -> 404.
        let missing = roundtrip(addr, "GET /v1/other HTTP/1.1\r\nHost: localhost\r\n\r\n");
        assert!(
            missing.starts_with("HTTP/1.1 404 Not Found\r\n"),
            "{missing}"
        );

        // Malformed request -> 400.
        let bad = roundtrip(addr, "GARBAGE\r\n\r\n");
        assert!(bad.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{bad}");

        // stop() frees the port for an immediate replacement server on the same address.
        srv.stop();
        let mut replacement = StatusHttpServer::start(addr, br#"{"schema_version":1}"#.to_vec())
            .expect("replacement server should bind immediately after stop()");
        let ok = roundtrip(addr, "GET /v1/status HTTP/1.1\r\nHost: localhost\r\n\r\n");
        assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
        replacement.stop();
    }
}
