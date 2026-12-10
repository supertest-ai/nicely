//! Read-only loopback HTTP status endpoint (`GET /v1/status`) and opt-in live status page
//! (`--status-page`: `GET /`, `/v1/top`, `/v1/peers`, web app manifest, apple-touch-icon).
//!
//! Serves pre-serialized in-memory daemon state with zero third-party HTTP dependencies,
//! bounded concurrency, strict loopback binding, and deterministic socket release on `stop()`.
use std::io::{self, Read, Write};
use std::net::{Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use serde::Serialize;

const MAX_CONCURRENT_CONNS: usize = 16;
const MAX_REQUEST_BYTES: usize = 4096;
const IO_TIMEOUT: Duration = Duration::from_secs(2);
const BIND_RETRY_WINDOW: Duration = Duration::from_millis(200);
const STOP_DRAIN_WINDOW: Duration = Duration::from_millis(50);

const STATUS_PAGE_HTML: &str = include_str!("status_page.html");
const APPLE_TOUCH_ICON_PNG: &[u8] = include_bytes!("apple-touch-icon.png");
const MANIFEST_JSON: &[u8] = br##"{"name":"nicely","short_name":"nicely","start_url":"/","display":"standalone","background_color":"#0b0d10","theme_color":"#0b0d10","icons":[{"src":"/apple-touch-icon.png","sizes":"180x180","type":"image/png"}]}"##;

const CT_JSON: &str = "application/json";
const CT_HTML: &str = "text/html; charset=utf-8";
const CT_MANIFEST: &str = "application/manifest+json; charset=utf-8";
const CT_PNG: &str = "image/png";

/// Configuration for `StatusHttpServer`.
#[derive(Clone, Debug, Default)]
pub struct StatusHttpConfig {
    pub host: String,
    pub version: String,
    pub status_page: bool,
    pub peers: Vec<String>,
}

#[derive(Serialize)]
struct PeersResponse<'a> {
    host: &'a str,
    version: &'a str,
    peers: &'a [String],
}

struct Payloads {
    status_json: Arc<Vec<u8>>,
    top_json: Arc<Vec<u8>>,
}

struct HttpStatic {
    status_page: bool,
    peers: Vec<String>,
    csp: String,
    peers_json: Vec<u8>,
}

/// Validates and normalizes a `--status-http-peer` URL into its canonical origin
/// (`https://<host>[:<port>]`). Only `https://` URLs with no path beyond `/`, no query,
/// no fragment, and no userinfo are accepted.
pub fn parse_peer_origin(raw: &str) -> Result<String, String> {
    if raw.is_empty()
        || raw
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return Err("peer URL must not be empty or contain whitespace".into());
    }
    let Some(rest) = raw.strip_prefix("https://") else {
        return Err("peer URL must use https://".into());
    };
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    if authority.is_empty() {
        return Err("peer URL is missing a host".into());
    }
    if authority.contains('/') {
        return Err("peer URL must not include a path beyond '/'".into());
    }
    if authority.contains('?') || authority.contains('#') {
        return Err("peer URL must not include a query or fragment".into());
    }
    if authority.contains('@') {
        return Err("peer URL must not include userinfo".into());
    }
    if authority.contains('\\') {
        return Err("peer URL contains an invalid character".into());
    }

    let (host, port) = if let Some(after_open) = authority.strip_prefix('[') {
        let Some((addr_str, tail)) = after_open.split_once(']') else {
            return Err("peer URL has an unclosed IPv6 bracket".into());
        };
        let ip: Ipv6Addr = addr_str
            .parse()
            .map_err(|_| "peer URL has an invalid IPv6 host".to_string())?;
        let port = if tail.is_empty() {
            None
        } else if let Some(p_str) = tail.strip_prefix(':') {
            Some(parse_port(p_str)?)
        } else {
            return Err("peer URL has invalid text after IPv6 host".into());
        };
        (format!("[{ip}]"), port)
    } else {
        let (host_raw, port) = match authority.split_once(':') {
            Some((h, p_str)) => (h, Some(parse_port(p_str)?)),
            None => (authority, None),
        };
        validate_hostname(host_raw)?;
        (host_raw.to_ascii_lowercase(), port)
    };

    Ok(match port {
        None | Some(443) => format!("https://{host}"),
        Some(p) => format!("https://{host}:{p}"),
    })
}

fn parse_port(s: &str) -> Result<u16, String> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err("peer URL has an invalid port".into());
    }
    let port: u16 = s
        .parse()
        .map_err(|_| "peer URL port is out of range".to_string())?;
    if port == 0 {
        return Err("peer URL port must be non-zero".into());
    }
    Ok(port)
}

fn validate_hostname(host: &str) -> Result<(), String> {
    if host.is_empty() || host.len() > 253 {
        return Err("peer URL has an invalid host".into());
    }
    if host.starts_with('.') || host.ends_with('.') || host.contains("..") {
        return Err("peer URL has an invalid host".into());
    }
    for label in host.split('.') {
        if label.is_empty()
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err("peer URL has an invalid host".into());
        }
    }
    Ok(())
}

fn build_csp(peers: &[String]) -> String {
    let mut csp = String::from(
        "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src 'self' data:; manifest-src 'self'; connect-src 'self'",
    );
    for peer in peers {
        csp.push(' ');
        csp.push_str(peer);
    }
    csp
}

pub struct StatusHttpServer {
    bound_addr: SocketAddr,
    status_page: bool,
    payloads: Arc<RwLock<Payloads>>,
    active: Arc<AtomicUsize>,
    stop_tx: Option<UnixStream>,
    accept_thread: Option<thread::JoinHandle<()>>,
}

impl StatusHttpServer {
    /// Binds a read-only HTTP listener on `addr` (must be loopback) serving `GET /v1/status`,
    /// plus `GET /`, `/v1/top`, `/v1/peers`, `/manifest.webmanifest`, and `/apple-touch-icon.png`
    /// when `config.status_page` is enabled.
    pub fn start(
        addr: SocketAddr,
        config: StatusHttpConfig,
        initial_status_json: Vec<u8>,
        initial_top_json: Option<Vec<u8>>,
    ) -> io::Result<Self> {
        if !addr.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("--status-http must bind to a loopback address, got {addr}"),
            ));
        }
        if !config.status_page && !config.peers.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "--status-http-peer requires --status-page",
            ));
        }

        let mut peers = Vec::with_capacity(config.peers.len());
        for raw in &config.peers {
            let origin = parse_peer_origin(raw).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid --status-http-peer {raw:?}: {e}"),
                )
            })?;
            if !peers.contains(&origin) {
                peers.push(origin);
            }
        }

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
                Err(e) => return Err(e),
            }
        };
        let bound_addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;

        let (stop_tx, stop_rx) = UnixStream::pair()?;
        stop_rx.set_nonblocking(true)?;

        let csp = build_csp(&peers);
        let peers_json = serde_json::to_vec(&PeersResponse {
            host: &config.host,
            version: &config.version,
            peers: &peers,
        })
        .unwrap_or_else(|_| b"{}".to_vec());

        let static_cfg = Arc::new(HttpStatic {
            status_page: config.status_page,
            peers,
            csp,
            peers_json,
        });

        let payloads = Arc::new(RwLock::new(Payloads {
            status_json: Arc::new(initial_status_json),
            top_json: Arc::new(initial_top_json.unwrap_or_else(|| b"{}".to_vec())),
        }));
        let active = Arc::new(AtomicUsize::new(0));

        let thread_payloads = Arc::clone(&payloads);
        let thread_static = Arc::clone(&static_cfg);
        let thread_active = Arc::clone(&active);
        let accept_thread = thread::Builder::new()
            .name("nicely-status-http".into())
            .spawn(move || {
                accept_loop(
                    listener,
                    stop_rx,
                    thread_payloads,
                    thread_static,
                    thread_active,
                )
            })?;

        Ok(Self {
            bound_addr,
            status_page: config.status_page,
            payloads,
            active,
            stop_tx: Some(stop_tx),
            accept_thread: Some(accept_thread),
        })
    }

    pub fn bound_addr(&self) -> SocketAddr {
        self.bound_addr
    }

    pub fn status_page_enabled(&self) -> bool {
        self.status_page
    }

    pub fn update(&self, status_json: Vec<u8>, top_json: Option<Vec<u8>>) {
        if let Ok(mut guard) = self.payloads.write() {
            guard.status_json = Arc::new(status_json);
            if let Some(top) = top_json {
                guard.top_json = Arc::new(top);
            }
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
    payloads: Arc<RwLock<Payloads>>,
    static_cfg: Arc<HttpStatic>,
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
                                CT_JSON,
                                &[],
                                br#"{"error":"too many concurrent requests"}"#,
                                true,
                            );
                            continue;
                        };
                        let payloads = Arc::clone(&payloads);
                        let static_cfg = Arc::clone(&static_cfg);
                        let _ = thread::Builder::new().name("nicely-http-req".into()).spawn(
                            move || {
                                let _guard = guard;
                                handle_connection(stream, &payloads, &static_cfg);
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
    Request {
        method: &'a str,
        path: &'a str,
        origin: Option<&'a str>,
    },
    BadRequest,
}

fn parse_request(buf: &[u8]) -> ParseOutcome<'_> {
    let Ok(text) = std::str::from_utf8(buf) else {
        return ParseOutcome::BadRequest;
    };
    let mut lines = text.lines();
    let Some(first_line) = lines.next() else {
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

    let mut origin: Option<&str> = None;
    let mut duplicate_origin = false;
    for raw_hdr in lines {
        let hdr = raw_hdr.trim_end_matches('\r');
        if hdr.is_empty() {
            break;
        }
        if let Some((name, val)) = hdr.split_once(':')
            && name.eq_ignore_ascii_case("origin")
        {
            if origin.is_some() {
                duplicate_origin = true;
            } else {
                origin = Some(val.trim_matches([' ', '\t']));
            }
        }
    }
    if duplicate_origin {
        origin = None;
    }

    ParseOutcome::Request {
        method,
        path,
        origin,
    }
}

fn headers_complete(buf: &[u8]) -> bool {
    buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.windows(2).any(|w| w == b"\n\n")
}

fn send_read_only(
    stream: &mut TcpStream,
    method: &str,
    content_type: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) {
    match method {
        "GET" => {
            let _ = write_response(stream, "200 OK", content_type, extra_headers, body, true);
        }
        "HEAD" => {
            let _ = write_response(stream, "200 OK", content_type, extra_headers, body, false);
        }
        _ => {
            let _ = write_response(
                stream,
                "405 Method Not Allowed",
                CT_JSON,
                &[("Allow", "GET, HEAD")],
                br#"{"error":"method not allowed"}"#,
                true,
            );
        }
    }
}

fn handle_connection(mut stream: TcpStream, payloads: &RwLock<Payloads>, static_cfg: &HttpStatic) {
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
                        CT_JSON,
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

    let (method, path, origin) = match parse_request(&buf) {
        ParseOutcome::BadRequest => {
            let _ = write_response(
                &mut stream,
                "400 Bad Request",
                CT_JSON,
                &[],
                br#"{"error":"bad request"}"#,
                true,
            );
            return;
        }
        ParseOutcome::Request {
            method,
            path,
            origin,
        } => (method, path, origin),
    };

    // Match Origin strictly against configured peer origins (only populated when --status-page is on).
    let cors_origin = origin.and_then(|o| {
        static_cfg
            .peers
            .iter()
            .find(|p| p.as_str() == o)
            .map(String::as_str)
    });
    let mut cors_headers: Vec<(&str, &str)> = Vec::with_capacity(2);
    if let Some(allowed) = cors_origin {
        cors_headers.push(("Access-Control-Allow-Origin", allowed));
        cors_headers.push(("Vary", "Origin"));
    }

    match path {
        "/v1/status" => {
            let body = payloads
                .read()
                .map(|g| Arc::clone(&g.status_json))
                .unwrap_or_else(|_| Arc::new(b"{}".to_vec()));
            send_read_only(&mut stream, method, CT_JSON, &[], &body);
        }
        "/" if static_cfg.status_page => {
            let headers = [
                ("Content-Security-Policy", static_cfg.csp.as_str()),
                ("X-Content-Type-Options", "nosniff"),
                ("Referrer-Policy", "no-referrer"),
            ];
            send_read_only(
                &mut stream,
                method,
                CT_HTML,
                &headers,
                STATUS_PAGE_HTML.as_bytes(),
            );
        }
        "/v1/top" if static_cfg.status_page => {
            let body = payloads
                .read()
                .map(|g| Arc::clone(&g.top_json))
                .unwrap_or_else(|_| Arc::new(b"{}".to_vec()));
            send_read_only(&mut stream, method, CT_JSON, &cors_headers, &body);
        }
        "/v1/peers" if static_cfg.status_page => {
            send_read_only(&mut stream, method, CT_JSON, &[], &static_cfg.peers_json);
        }
        "/manifest.webmanifest" if static_cfg.status_page => {
            send_read_only(
                &mut stream,
                method,
                CT_MANIFEST,
                &[("X-Content-Type-Options", "nosniff")],
                MANIFEST_JSON,
            );
        }
        "/apple-touch-icon.png" if static_cfg.status_page => {
            send_read_only(
                &mut stream,
                method,
                CT_PNG,
                &[("X-Content-Type-Options", "nosniff")],
                APPLE_TOUCH_ICON_PNG,
            );
        }
        _ => {
            let _ = write_response(
                &mut stream,
                "404 Not Found",
                CT_JSON,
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
    content_type: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
    send_body: bool,
) -> io::Result<()> {
    let mut header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nCache-Control: no-store\r\nConnection: close\r\nContent-Length: {}\r\n",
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
    use crate::snapshot::{Head, PublicTop, RunView, Snapshot, TaskView};
    use std::net::{IpAddr, Ipv4Addr};

    fn roundtrip(addr: SocketAddr, req: &str) -> String {
        let mut s = TcpStream::connect(addr).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s.write_all(req.as_bytes()).unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).unwrap();
        resp
    }

    fn roundtrip_bytes(addr: SocketAddr, req: &str) -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s.write_all(req.as_bytes()).unwrap();
        let mut raw = Vec::new();
        s.read_to_end(&mut raw).unwrap();
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("http header/body split");
        let head = String::from_utf8(raw[..split].to_vec()).expect("utf-8 headers");
        let body = raw[split + 4..].to_vec();
        (head, body)
    }

    #[test]
    fn rejects_non_loopback_bind_addresses() {
        let err = StatusHttpServer::start(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
            StatusHttpConfig::default(),
            b"{}".to_vec(),
            None,
        )
        .err()
        .expect("0.0.0.0 must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn peer_url_validation_accepts_https_origins_and_rejects_bad_urls() {
        assert_eq!(
            parse_peer_origin("https://orchestra.bicorn-sirius.ts.net:9448").unwrap(),
            "https://orchestra.bicorn-sirius.ts.net:9448"
        );
        assert_eq!(
            parse_peer_origin("https://ORCHESTRA.ts.net:9448/").unwrap(),
            "https://orchestra.ts.net:9448"
        );
        assert_eq!(
            parse_peer_origin("https://tkol.ts.net:443/").unwrap(),
            "https://tkol.ts.net"
        );
        assert_eq!(
            parse_peer_origin("https://[::1]:9448").unwrap(),
            "https://[::1]:9448"
        );

        for bad in [
            "",
            "http://orchestra.ts.net:9448",
            "orchestra.ts.net:9448",
            "ftp://orchestra.ts.net:9448",
            "https://",
            "https://orchestra.ts.net:9448/v1/top",
            "https://orchestra.ts.net:9448/foo",
            "https://orchestra.ts.net:9448//",
            "https://orchestra.ts.net:9448/?a=1",
            "https://orchestra.ts.net:9448#top",
            "https://user@orchestra.ts.net:9448",
            "https://orchestra.ts.net:0",
            "https://orchestra.ts.net:99999",
            "https://orchestra.ts.net:abc",
            "https://orchestra.ts.net:9448\r\nX-Inject: 1",
            "https://bad host.ts.net:9448",
        ] {
            assert!(
                parse_peer_origin(bad).is_err(),
                "expected peer URL {bad:?} to be rejected"
            );
        }

        // Start also rejects invalid peers and peers without --status-page.
        let err_no_page = StatusHttpServer::start(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            StatusHttpConfig {
                host: "tkol".into(),
                version: "0.9.4".into(),
                status_page: false,
                peers: vec!["https://orchestra.ts.net:9448".into()],
            },
            b"{}".to_vec(),
            None,
        )
        .err()
        .expect("peers without status_page must be rejected");
        assert_eq!(err_no_page.kind(), io::ErrorKind::InvalidInput);

        let err_bad_peer = StatusHttpServer::start(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            StatusHttpConfig {
                host: "tkol".into(),
                version: "0.9.4".into(),
                status_page: true,
                peers: vec!["http://orchestra.ts.net:9448".into()],
            },
            b"{}".to_vec(),
            Some(b"{}".to_vec()),
        )
        .err()
        .expect("non-https peer must be rejected");
        assert_eq!(err_bad_peer.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn default_mode_hides_status_page_routes_and_sends_no_cors() {
        let mut srv = StatusHttpServer::start(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            StatusHttpConfig {
                host: "tkol".into(),
                version: "0.9.4".into(),
                status_page: false,
                peers: vec![],
            },
            br#"{"schema_version":1,"running":0}"#.to_vec(),
            None,
        )
        .expect("bind loopback");
        let addr = srv.bound_addr();

        // /v1/status answers 200 with no CORS headers even when Origin is sent.
        let resp = roundtrip(
            addr,
            "GET /v1/status HTTP/1.1\r\nHost: localhost\r\nOrigin: https://orchestra.ts.net:9448\r\n\r\n",
        );
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp}");
        assert!(
            !resp
                .to_ascii_lowercase()
                .contains("access-control-allow-origin"),
            "default mode must never send CORS headers: {resp}"
        );

        // Status-page routes return 404 when --status-page is off.
        for path in [
            "/",
            "/v1/top",
            "/v1/peers",
            "/manifest.webmanifest",
            "/apple-touch-icon.png",
        ] {
            let r = roundtrip(
                addr,
                &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n"),
            );
            assert!(
                r.starts_with("HTTP/1.1 404 Not Found\r\n"),
                "expected 404 for {path} when status_page=false, got: {r}"
            );
        }

        srv.stop();
    }

    #[test]
    fn serves_status_updates_and_enforces_read_only_routes() {
        let mut srv = StatusHttpServer::start(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            StatusHttpConfig::default(),
            br#"{"schema_version":1,"running":0}"#.to_vec(),
            None,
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
        srv.update(br#"{"schema_version":1,"running":3}"#.to_vec(), None);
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
        let mut replacement = StatusHttpServer::start(
            addr,
            StatusHttpConfig::default(),
            br#"{"schema_version":1}"#.to_vec(),
            None,
        )
        .expect("replacement server should bind immediately after stop()");
        let ok = roundtrip(addr, "GET /v1/status HTTP/1.1\r\nHost: localhost\r\n\r\n");
        assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
        replacement.stop();
    }

    #[test]
    fn status_page_serves_html_csp_manifest_icon_top_snapshot_and_peer_cors() {
        let peer = "https://orchestra.bicorn-sirius.ts.net:9448";
        let sample_snap = Snapshot {
            schema: 1,
            t: 1_760_000_000_000,
            sched: "group".into(),
            nominal: 16,
            pool: 14,
            outside: 2.2,
            competing: Some(1.9),
            used: 6,
            mem_budget: 24_000,
            mem_reserved: 4_800,
            mem_avail: 18_500,
            mem_ceiling_cgroup: Some("/user.slice/user-1000.slice".into()),
            mem_ceiling_mb: Some(32_000),
            load1: 3.4,
            pressure: "normal".into(),
            mem_backstop: false,
            supervised: true,
            head: Some(Head {
                id: 2,
                reservation_in_s: Some(18.5),
            }),
            runs: vec![RunView {
                group: "secret-group-99991".into(),
                label: "ci".into(),
                class: "gate".into(),
                thread: Some("secret-thread-xyz".into()),
                done: 1,
                running: 1,
                queued: 1,
                eta_s: Some(45.0),
            }],
            running: vec![TaskView {
                id: 1,
                group: "secret-group-99991".into(),
                run: "ci".into(),
                task: "cargo test".into(),
                class: "gate".into(),
                want_cpus: "1..8".into(),
                want_mem: 1200,
                need_cpus: 6,
                need_mem: 3000,
                cpus: 6,
                mem: 3000,
                peak_mb: 1850,
                current_mb: Some(1420),
                cores: Some(4.8),
                cores_now: Some(5.2),
                cores_peak: Some(5.9),
                elapsed_s: 12.0,
                est_s: Some(30.5),
                pid: Some(424242),
                pgid: Some(424240),
                thread: Some("secret-thread-xyz".into()),
                task_id: Some("secret-task-id-abc".into()),
                ..Default::default()
            }],
            queue: vec![TaskView {
                id: 2,
                group: "secret-group-99991".into(),
                run: "ci".into(),
                task: "web:e2e".into(),
                class: "gate".into(),
                want_cpus: "4..4".into(),
                want_mem: 2400,
                need_cpus: 4,
                need_mem: 2400,
                elapsed_s: 4.0,
                blocked: Some("cpu".into()),
                why: Some("needs 4 cpu, only 2 free".into()),
                start_in_s: Some(18.5),
                start_at_least: false,
                pid: Some(535353),
                pgid: Some(535350),
                thread: Some("secret-thread-xyz".into()),
                task_id: Some("secret-task-id-def".into()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let expected_top = PublicTop::from_snapshot(&sample_snap, "tkol", "0.9.4");

        let mut srv = StatusHttpServer::start(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            StatusHttpConfig {
                host: "tkol".into(),
                version: "0.9.4".into(),
                status_page: true,
                peers: vec![format!("{peer}/"), peer.into()],
            },
            br#"{"schema_version":1,"host":"tkol","version":"0.9.4"}"#.to_vec(),
            Some(serde_json::to_vec(&expected_top).unwrap()),
        )
        .expect("bind loopback");
        let addr = srv.bound_addr();

        // GET / serves HTML with CSP containing peer origin in connect-src.
        let root = roundtrip(addr, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
        let (root_head, root_body) = root.split_once("\r\n\r\n").expect("split");
        assert!(root_head.starts_with("HTTP/1.1 200 OK\r\n"), "{root_head}");
        assert!(
            root_head.contains("Content-Type: text/html; charset=utf-8\r\n"),
            "{root_head}"
        );
        assert!(
            root_head.contains("Cache-Control: no-store\r\n"),
            "{root_head}"
        );
        let csp_line = root_head
            .lines()
            .find(|l| l.starts_with("Content-Security-Policy: "))
            .expect("CSP header must be present");
        assert!(csp_line.contains("default-src 'none'"), "{csp_line}");
        assert!(
            csp_line.contains(&format!("connect-src 'self' {peer}")),
            "{csp_line}"
        );
        assert!(root_body.contains("<!doctype html>"), "expected HTML body");
        assert!(root_body.contains("viewport-fit=cover"));

        // GET /v1/top round-trips into PublicTop and omits private fields.
        let top = roundtrip(addr, "GET /v1/top HTTP/1.1\r\nHost: localhost\r\n\r\n");
        let (top_head, top_body) = top.split_once("\r\n\r\n").expect("split");
        assert!(top_head.starts_with("HTTP/1.1 200 OK\r\n"), "{top_head}");
        assert!(
            top_head.contains("Content-Type: application/json\r\n"),
            "{top_head}"
        );
        assert!(
            !top_head
                .to_ascii_lowercase()
                .contains("access-control-allow-origin"),
            "no Origin header must produce no CORS header: {top_head}"
        );
        let parsed: PublicTop = serde_json::from_str(top_body).expect("round-trip PublicTop");
        assert_eq!(parsed, expected_top);
        assert_eq!(parsed.host, "tkol");
        assert_eq!(parsed.version, "0.9.4");
        assert_eq!(parsed.head.as_ref().map(|h| h.index), Some(0));
        for leaked in [
            "secret-group-99991",
            "secret-thread-xyz",
            "secret-task-id-abc",
            "secret-task-id-def",
            "424242",
            "424240",
            "535353",
            "535350",
            "/user.slice/user-1000.slice",
        ] {
            assert!(
                !top_body.contains(leaked),
                "/v1/top must not leak {leaked:?}: {top_body}"
            );
        }

        // Configured peer origin gets exact ACAO + Vary: Origin on /v1/top only;
        // /v1/status stays unchanged without CORS.
        let cors_ok = roundtrip(
            addr,
            &format!("GET /v1/top HTTP/1.1\r\nHost: localhost\r\nOrigin: {peer}\r\n\r\n"),
        );
        let (h, _) = cors_ok.split_once("\r\n\r\n").unwrap();
        assert!(h.starts_with("HTTP/1.1 200 OK\r\n"), "{h}");
        assert!(
            h.lines()
                .any(|l| l == format!("Access-Control-Allow-Origin: {peer}")),
            "{h}"
        );
        assert!(h.lines().any(|l| l == "Vary: Origin"), "{h}");
        assert!(!h.contains("Access-Control-Allow-Origin: *"), "{h}");

        let status_no_cors = roundtrip(
            addr,
            &format!("GET /v1/status HTTP/1.1\r\nHost: localhost\r\nOrigin: {peer}\r\n\r\n"),
        );
        let (sh, _) = status_no_cors.split_once("\r\n\r\n").unwrap();
        assert!(sh.starts_with("HTTP/1.1 200 OK\r\n"), "{sh}");
        assert!(
            !sh.to_ascii_lowercase()
                .contains("access-control-allow-origin"),
            "/v1/status must remain unchanged without CORS: {sh}"
        );

        // Unconfigured origin and duplicate Origin get NO CORS headers on /v1/top.
        for req in [
            "GET /v1/top HTTP/1.1\r\nHost: localhost\r\nOrigin: https://evil.example:9448\r\n\r\n",
            &format!(
                "GET /v1/top HTTP/1.1\r\nHost: localhost\r\nOrigin: {peer}\r\nOrigin: https://evil.example\r\n\r\n"
            ),
        ] {
            let r = roundtrip(addr, req);
            let (h, _) = r.split_once("\r\n\r\n").unwrap();
            assert!(h.starts_with("HTTP/1.1 200 OK\r\n"), "{h}");
            assert!(
                !h.to_ascii_lowercase()
                    .contains("access-control-allow-origin"),
                "unexpected CORS header: {h}"
            );
            assert!(!h.to_ascii_lowercase().contains("vary:"), "{h}");
        }

        // /v1/peers deduplicates normalized peers.
        let peers_resp = roundtrip(addr, "GET /v1/peers HTTP/1.1\r\nHost: localhost\r\n\r\n");
        let (_, peers_body) = peers_resp.split_once("\r\n\r\n").unwrap();
        let peers_val: serde_json::Value = serde_json::from_str(peers_body).unwrap();
        assert_eq!(peers_val["host"], "tkol");
        assert_eq!(peers_val["version"], "0.9.4");
        assert_eq!(peers_val["peers"], serde_json::json!([peer]));

        // /manifest.webmanifest returns valid JSON manifest.
        let manifest = roundtrip(
            addr,
            "GET /manifest.webmanifest HTTP/1.1\r\nHost: localhost\r\n\r\n",
        );
        let (mh, mb) = manifest.split_once("\r\n\r\n").unwrap();
        assert!(mh.starts_with("HTTP/1.1 200 OK\r\n"), "{mh}");
        assert!(
            mh.contains("Content-Type: application/manifest+json; charset=utf-8\r\n"),
            "{mh}"
        );
        let mval: serde_json::Value = serde_json::from_str(mb).unwrap();
        assert_eq!(mval["display"], "standalone");

        // /apple-touch-icon.png returns a valid 180x180 PNG.
        let (ih, ib) = roundtrip_bytes(
            addr,
            "GET /apple-touch-icon.png HTTP/1.1\r\nHost: localhost\r\n\r\n",
        );
        assert!(ih.starts_with("HTTP/1.1 200 OK\r\n"), "{ih}");
        assert!(ih.contains("Content-Type: image/png\r\n"), "{ih}");
        assert!(ib.starts_with(b"\x89PNG\r\n\x1a\n"));
        let w = u32::from_be_bytes(ib[16..20].try_into().unwrap());
        let h = u32::from_be_bytes(ib[20..24].try_into().unwrap());
        assert_eq!((w, h), (180, 180));

        srv.stop();
    }
}
