//! End-to-end tests of `nicely serve --status-http <loopback-addr>` (`GET /v1/status`).
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
const MACHINE: &str = "cpus=8,mem_avail=16000";
const GUARD: Duration = Duration::from_secs(30);

fn free_loopback_addr() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    l.local_addr().unwrap()
}

fn until(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + GUARD;
    while !ok() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        sleep(Duration::from_millis(20));
    }
}

fn http_raw(addr: SocketAddr, req: &str) -> String {
    let mut s = TcpStream::connect(addr).expect("connect to status http");
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(2))).unwrap();
    s.write_all(req.as_bytes()).unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    out
}

fn get_status(addr: SocketAddr) -> serde_json::Value {
    let resp = http_raw(addr, "GET /v1/status HTTP/1.1\r\nHost: localhost\r\n\r\n");
    let (head, body) = resp.split_once("\r\n\r\n").expect("http header/body split");
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    assert!(
        head.contains("Content-Type: application/json\r\n"),
        "{head}"
    );
    assert!(head.contains("Cache-Control: no-store\r\n"), "{head}");
    serde_json::from_str(body).expect("valid status json")
}

struct Env {
    dir: PathBuf,
    addr: SocketAddr,
    server: Child,
    tasks: Vec<Child>,
}

impl Env {
    fn new(tag: &str, extra_args: &[&str]) -> Self {
        let dir = PathBuf::from("/tmp").join(format!("nh-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let addr = free_loopback_addr();
        let addr_s = addr.to_string();
        let mut args = vec![
            "serve",
            "--pool",
            "8",
            "--sched",
            "group",
            "--status-http",
            &addr_s,
        ];
        args.extend_from_slice(extra_args);
        let server = Command::new(NICELY)
            .args(&args)
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .env("NICELY_LOG", dir.join("server.jsonl"))
            .env("NICELY_TEST_MACHINE", MACHINE)
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let env = Self {
            dir,
            addr,
            server,
            tasks: vec![],
        };
        until("server unix socket", || env.dir.join("s").exists());
        until("status http ready", || TcpStream::connect(env.addr).is_ok());
        fs::write(
            env.dir.join("hold"),
            "#!/bin/sh\nd=$(dirname \"$0\")\nwhile [ -e \"$d/hold\" ]; do sleep 0.02; done\n",
        )
        .unwrap();
        Command::new("chmod")
            .args(["755", "hold"])
            .current_dir(&env.dir)
            .status()
            .unwrap();
        env
    }

    fn spawn_held(&mut self, group: &str, task: &str, cpus: &str, thread_id: &str) {
        let hold = self.dir.join("hold").display().to_string();
        let child = Command::new(NICELY)
            .args(["--cpus", cpus, "--mem", "300M", "--key", task, "--", &hold])
            .env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env("XDG_STATE_HOME", &self.dir)
            .env("NICELY_GROUP", group)
            .env("T3CODE_THREAD_ID", thread_id)
            .env("NICELY_TEST_MACHINE", MACHINE)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_CLASS")
            .current_dir(&self.dir)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.tasks.push(child);
    }

    fn release_all(&mut self) {
        let _ = fs::remove_file(self.dir.join("hold"));
        for mut child in self.tasks.drain(..) {
            let _ = child.wait();
        }
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.dir.join("hold"));
        for mut child in self.tasks.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = self.server.kill();
        let _ = self.server.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn rejects_non_loopback_status_http_address() {
    let dir = PathBuf::from("/tmp").join(format!("nh-nonloop-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    for bad in ["0.0.0.0:9448", "192.0.2.1:9448"] {
        let out = Command::new(NICELY)
            .args(["serve", "--status-http", bad])
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .env("NICELY_TEST_MACHINE", MACHINE)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(64), "expected exit 64 for {bad}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("loopback"),
            "expected loopback error for {bad}, got: {stderr}"
        );
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn status_http_serves_live_running_queued_threads_and_read_only_methods() {
    let mut env = Env::new("live", &["--charge-rule", "whole"]);

    // Idle baseline.
    let idle = get_status(env.addr);
    assert_eq!(idle["schema_version"], 1);
    assert_eq!(idle["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(idle["sched"], "group");
    assert_eq!(idle["cpus_nominal"], 8);
    assert_eq!(idle["cpus_pool"], 8);
    assert_eq!(idle["cpus_used"], 0);
    assert_eq!(idle["running"], 0);
    assert_eq!(idle["queued"], 0);
    assert_eq!(idle["queue_oldest_age_s"], 0.0);
    assert_eq!(idle["active_threads"], serde_json::json!([]));
    assert!(idle["ts_ms"].as_u64().unwrap() > 0);
    assert!(!idle["host"].as_str().unwrap().is_empty());

    // Read-only method / route checks.
    let post = http_raw(
        env.addr,
        "POST /v1/status HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n",
    );
    assert!(
        post.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"),
        "{post}"
    );
    assert!(post.contains("Allow: GET, HEAD\r\n"), "{post}");

    let other = http_raw(env.addr, "GET /other HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(other.starts_with("HTTP/1.1 404 Not Found\r\n"), "{other}");

    // Fill all 8 CPUs with 2 running tasks (same thread duplicated) + 1 queued task (second thread).
    env.spawn_held("g1", "t1", "4", "thread:beta");
    env.spawn_held("g2", "t2", "4", "thread:beta");
    until("2 running tasks on status http", || {
        let s = get_status(env.addr);
        s["running"] == 2 && s["cpus_used"] == 8
    });

    env.spawn_held("g3", "t3", "4", "thread:alpha");
    until(
        "1 queued task with deduplicated sorted active_threads",
        || {
            let s = get_status(env.addr);
            s["running"] == 2
                && s["queued"] == 1
                && s["mem_reserved_mb"].as_u64().unwrap() >= 600
                && s["active_threads"] == serde_json::json!(["thread:alpha", "thread:beta"])
        },
    );

    // Advance past a tick so queue_oldest_age_s becomes > 0.
    until("queue_oldest_age_s advances", || {
        get_status(env.addr)["queue_oldest_age_s"].as_f64().unwrap() > 0.0
    });

    // Release tasks -> returns to idle with empty active_threads.
    env.release_all();
    until("returns to idle", || {
        let s = get_status(env.addr);
        s["running"] == 0
            && s["queued"] == 0
            && s["cpus_used"] == 0
            && s["active_threads"] == serde_json::json!([])
    });
}

#[test]
fn shutdown_if_idle_releases_status_http_port_before_bye() {
    let mut env = Env::new("leave", &[]);
    let addr = env.addr;

    // Confirm port is actively served.
    let first = get_status(addr);
    assert_eq!(first["schema_version"], 1);
    let first_pid = first["pid"].as_u64().unwrap();

    // Send SHUTDOWN_IF_IDLE over the Unix socket and read BYE.
    let mut sock = UnixStream::connect(env.dir.join("s")).expect("connect unix sock");
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    writeln!(sock, "SHUTDOWN_IF_IDLE").unwrap();
    let mut line = String::new();
    BufReader::new(sock).read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "BYE");
    let _ = env.server.wait();

    // A replacement server started immediately on the exact same address must bind cleanly.
    let addr_s = addr.to_string();
    let mut replacement = Command::new(NICELY)
        .args(["serve", "--pool", "8", "--status-http", &addr_s])
        .env("NICELY_SOCK", env.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &env.dir)
        .env("XDG_STATE_HOME", &env.dir)
        .env("NICELY_TEST_MACHINE", MACHINE)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    until("replacement server socket", || env.dir.join("s").exists());
    until("replacement status http ready", || {
        TcpStream::connect(addr).is_ok()
    });
    let second = get_status(addr);
    assert_eq!(second["schema_version"], 1);
    assert_ne!(second["pid"].as_u64().unwrap(), first_pid);
    let _ = replacement.kill();
    let _ = replacement.wait();
}

#[test]
fn http_status_reports_container_budget_only_after_first_container_mem_task() {
    use std::os::unix::fs::PermissionsExt;

    // Off: container_* fields omitted.
    let plain = Env::new("cbudget-off", &[]);
    let off = get_status(plain.addr);
    assert!(off.get("container_budget_mb").is_none(), "{off}");
    assert!(off.get("container_reserved_mb").is_none(), "{off}");
    assert!(off.get("container_vm_mem_mb").is_none(), "{off}");
    drop(plain);

    // Fake docker present: before any --container-mem task, probe does not run and fields stay omitted.
    let script_dir = tempfile::tempdir().unwrap();
    let probe_marker = script_dir.path().join("probe-ran");
    let fake_docker = script_dir.path().join("fake-docker");
    fs::write(
        &fake_docker,
        format!(
            "#!/bin/sh\ntouch \"{}\"\necho \"8589934592 linux\"\n",
            probe_marker.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_docker, fs::Permissions::from_mode(0o755)).unwrap();

    let dir = PathBuf::from("/tmp").join(format!("nh-cbudget-on-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let addr = free_loopback_addr();
    let addr_s = addr.to_string();
    let mut server = Command::new(NICELY)
        .args(["serve", "--pool", "8", "--status-http", &addr_s])
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env("NICELY_TEST_DOCKER", &fake_docker)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    until("server unix socket", || dir.join("s").exists());
    until("status http ready", || TcpStream::connect(addr).is_ok());

    let before = get_status(addr);
    assert_eq!(before["mem_budget_mb"], 12_000, "{before}");
    assert!(before.get("container_vm_mem_mb").is_none(), "{before}");
    assert!(before.get("container_budget_mb").is_none(), "{before}");
    assert!(before.get("container_reserved_mb").is_none(), "{before}");
    assert!(
        !probe_marker.exists(),
        "docker probe must not run before any --container-mem task"
    );

    // First --container-mem task triggers the probe; while running, default host budget switches
    // to floor(0.75 * (16000 - 8192)) = 5856 MB, then returns to 12000 MB after completion.
    let mut task = Command::new(NICELY)
        .args([
            "--cpus",
            "1",
            "--container-mem",
            "1G",
            "--",
            "sh",
            "-c",
            &format!(
                "while [ ! -e \"{}\" ]; do sleep 0.02; done",
                dir.join("go").display()
            ),
        ])
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", &dir)
        .env("NICELY_CGROUP", "0")
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_CLASS")
        .spawn()
        .unwrap();
    until("first cmem task running on server", || {
        let s = get_status(addr);
        s["running"] == 1 && s["container_reserved_mb"] == 1024
    });
    assert!(probe_marker.exists(), "first cmem task must run the probe");
    let active = get_status(addr);
    assert_eq!(active["mem_budget_mb"], 5_856, "{active}");
    assert_eq!(active["mem_reserved_mb"], 0, "{active}");
    assert_eq!(active["container_vm_mem_mb"], 8192, "{active}");
    assert_eq!(active["container_budget_mb"], 6144, "{active}");
    assert_eq!(active["container_reserved_mb"], 1024, "{active}");

    fs::write(dir.join("go"), "").unwrap();
    assert!(task.wait().unwrap().success());

    // Wait for the server to process the finished task's disconnect and refresh the HTTP snapshot.
    until("first cmem task completes on server", || {
        let s = get_status(addr);
        s["running"] == 0 && s["queued"] == 0
    });
    let on = get_status(addr);
    assert_eq!(on["mem_budget_mb"], 12_000, "{on}");
    assert_eq!(on["mem_reserved_mb"], 0, "{on}");
    assert_eq!(on["container_vm_mem_mb"], 8192, "{on}");
    assert_eq!(on["container_budget_mb"], 6144, "{on}");
    assert_eq!(on["container_reserved_mb"], 0, "{on}");

    let _ = server.kill();
    let _ = server.wait();
    let _ = fs::remove_dir_all(&dir);
}

fn http_raw_bytes(addr: SocketAddr, req: &str) -> (String, Vec<u8>) {
    let mut s = TcpStream::connect(addr).expect("connect to status http");
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(2))).unwrap();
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

fn spawn_ephemeral_server(dir: &std::path::Path, extra_args: &[&str]) -> (Child, SocketAddr) {
    let mut args = vec![
        "serve",
        "--pool",
        "8",
        "--sched",
        "group",
        "--status-http",
        "127.0.0.1:0",
    ];
    args.extend_from_slice(extra_args);
    let mut server = Command::new(NICELY)
        .args(&args)
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", dir)
        .env("XDG_STATE_HOME", dir)
        .env("NICELY_LOG", dir.join("server.jsonl"))
        .env("NICELY_TEST_MACHINE", MACHINE)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = server.stderr.take().expect("piped stderr");
    let mut reader = BufReader::new(stderr);
    let mut line = String::new();
    let mut bound: Option<SocketAddr> = None;
    let deadline = Instant::now() + GUARD;
    while Instant::now() < deadline {
        line.clear();
        let n = reader.read_line(&mut line).unwrap();
        if n == 0 {
            break;
        }
        if let Some(after) = line.split("status http http://").nth(1)
            && let Some(host_port) = after.split('/').next()
            && let Ok(addr) = host_port.parse::<SocketAddr>()
        {
            bound = Some(addr);
            break;
        }
    }
    let addr = bound.expect("server must log bound ephemeral status-http address");
    // Drain stderr in background so the server never blocks on a full pipe.
    std::thread::spawn(move || {
        let mut sink = Vec::new();
        let _ = reader.read_to_end(&mut sink);
    });
    until("server unix socket", || dir.join("s").exists());
    until("status http ready", || TcpStream::connect(addr).is_ok());
    (server, addr)
}

#[test]
fn rejects_invalid_status_page_and_peer_cli_flags() {
    let dir = PathBuf::from("/tmp").join(format!("nh-badflags-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let run = |args: &[&str]| {
        Command::new(NICELY)
            .args(args)
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .env("NICELY_TEST_MACHINE", MACHINE)
            .output()
            .unwrap()
    };

    // --status-page without --status-http exits 64 with a clear message.
    let page_alone = run(&["serve", "--status-page"]);
    assert_eq!(page_alone.status.code(), Some(64));
    let stderr = String::from_utf8_lossy(&page_alone.stderr);
    assert!(
        stderr.contains("--status-http"),
        "expected message naming --status-http, got: {stderr}"
    );

    // --status-http-peer without --status-page exits 64.
    for args in [
        &[
            "serve",
            "--status-http-peer",
            "https://peer.example.test:9448",
        ][..],
        &[
            "serve",
            "--status-http",
            "127.0.0.1:0",
            "--status-http-peer",
            "https://peer.example.test:9448",
        ][..],
    ] {
        let out = run(args);
        assert_eq!(out.status.code(), Some(64), "args={args:?}");
        let s = String::from_utf8_lossy(&out.stderr);
        assert!(s.contains("--status-page"), "args={args:?}, stderr={s}");
    }

    // Invalid peer URLs (non-https, path beyond `/`) exit 64.
    for bad_peer in [
        "http://peer.example.test:9448",
        "https://peer.example.test:9448/v1/top",
        "https://peer.example.test:9448/?q=1",
    ] {
        let out = run(&[
            "serve",
            "--status-http",
            "127.0.0.1:0",
            "--status-page",
            "--status-http-peer",
            bad_peer,
        ]);
        assert_eq!(out.status.code(), Some(64), "bad_peer={bad_peer}");
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn default_status_http_returns_404_for_page_and_top_with_no_cors() {
    let dir = PathBuf::from("/tmp").join(format!("nh-default-off-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let (mut server, addr) = spawn_ephemeral_server(&dir, &[]);

    // /v1/status works and sends no CORS header.
    let status = http_raw(
        addr,
        "GET /v1/status HTTP/1.1\r\nHost: localhost\r\nOrigin: https://peer.example.test:9448\r\n\r\n",
    );
    let (head, _) = status.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    assert!(
        !head
            .to_ascii_lowercase()
            .contains("access-control-allow-origin"),
        "default serve must not send CORS: {head}"
    );

    // Status page endpoints all return 404 by default.
    for path in [
        "/",
        "/v1/top",
        "/v1/peers",
        "/manifest.webmanifest",
        "/apple-touch-icon.png",
    ] {
        let r = http_raw(
            addr,
            &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n"),
        );
        assert!(
            r.starts_with("HTTP/1.1 404 Not Found\r\n"),
            "expected 404 for {path} without --status-page, got: {r}"
        );
    }

    let _ = server.kill();
    let _ = server.wait();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn status_page_e2e_serves_page_public_top_cors_and_redacts_secrets() {
    let dir = PathBuf::from("/tmp").join(format!("nh-page-e2e-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let task_cwd = dir.join("SECRET_CWD_PARENT_44112").join("workspace");
    fs::create_dir_all(&task_cwd).unwrap();

    let peer = "https://peer.example.test:9448";
    let (mut server, addr) = spawn_ephemeral_server(
        &dir,
        &[
            "--charge-rule",
            "whole",
            "--status-page",
            "--status-http-peer",
            peer,
        ],
    );

    // Hold script that accepts arbitrary argv so we can pass a secret marker in argv.
    let hold_script = dir.join("hold");
    fs::write(
        &hold_script,
        "#!/bin/sh\nd=$(dirname \"$0\")\nwhile [ -e \"$d/hold\" ]; do sleep 0.02; done\n",
    )
    .unwrap();
    Command::new("chmod")
        .args(["755", "hold"])
        .current_dir(&dir)
        .status()
        .unwrap();

    // GET / returns HTML with CSP listing the configured peer.
    let root = http_raw(addr, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
    let (root_head, root_body) = root.split_once("\r\n\r\n").unwrap();
    assert!(root_head.starts_with("HTTP/1.1 200 OK\r\n"), "{root_head}");
    assert!(
        root_head.contains("Content-Type: text/html; charset=utf-8\r\n"),
        "{root_head}"
    );
    assert!(
        root_head.contains("Cache-Control: no-store\r\n"),
        "{root_head}"
    );
    let csp = root_head
        .lines()
        .find(|l| l.starts_with("Content-Security-Policy: "))
        .expect("CSP header");
    assert!(
        csp.contains(&format!("connect-src 'self' {peer}")),
        "CSP must include peer origin: {csp}"
    );

    // Manifest and 180x180 PNG icon.
    let manifest = http_raw(
        addr,
        "GET /manifest.webmanifest HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(manifest.starts_with("HTTP/1.1 200 OK\r\n"), "{manifest}");
    let (icon_head, icon_bytes) = http_raw_bytes(
        addr,
        "GET /apple-touch-icon.png HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(icon_head.starts_with("HTTP/1.1 200 OK\r\n"), "{icon_head}");
    assert!(icon_bytes.starts_with(b"\x89PNG\r\n\x1a\n"));

    // /v1/peers exposes the configured peer.
    let peers_resp = http_raw(addr, "GET /v1/peers HTTP/1.1\r\nHost: localhost\r\n\r\n");
    let (_, peers_body) = peers_resp.split_once("\r\n\r\n").unwrap();
    let peers_json: serde_json::Value = serde_json::from_str(peers_body).unwrap();
    assert_eq!(peers_json["peers"], serde_json::json!([peer]));

    // Spawn tasks carrying unique secret markers in argv, env, thread id, group, and parent cwd.
    let argv_marker = "SECRET_ARGV_MARKER_98765";
    let env_marker = "SECRET_ENV_MARKER_54321";
    let thread_marker = "SECRET_THREAD_MARKER_11111";
    let group_marker = "SECRET_GROUP_MARKER_22222";
    let cwd_marker = "SECRET_CWD_PARENT_44112";

    let spawn_task = |cpus: &str, key: Option<&str>, extra_arg: &str| {
        let mut args = vec!["--cpus", cpus, "--mem", "300M"];
        if let Some(k) = key {
            args.extend_from_slice(&["--key", k]);
        }
        let hold_s = hold_script.display().to_string();
        args.extend_from_slice(&["--", &hold_s, extra_arg]);
        Command::new(NICELY)
            .args(&args)
            .env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("NICELY_CGROUP", "0")
            .env("XDG_STATE_HOME", &dir)
            .env("NICELY_GROUP", group_marker)
            .env("T3CODE_THREAD_ID", thread_marker)
            .env("SECRET_TOKEN_VAR", env_marker)
            .env("NICELY_TEST_MACHINE", MACHINE)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_CLASS")
            .current_dir(&task_cwd)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    };

    let mut t1 = spawn_task("4", None, argv_marker);
    let mut t2 = spawn_task("4", Some("cargo:test"), argv_marker);
    until("2 running tasks on /v1/top", || {
        let r = http_raw(addr, "GET /v1/top HTTP/1.1\r\nHost: localhost\r\n\r\n");
        let Some((_, b)) = r.split_once("\r\n\r\n") else {
            return false;
        };
        let Ok(v) = serde_json::from_str::<serde_json::Value>(b) else {
            return false;
        };
        v["running"].as_array().is_some_and(|a| a.len() == 2) && v["cpus_used"] == 8
    });

    let mut t3 = spawn_task("4", Some("web:e2e"), argv_marker);
    let mut top_body = String::new();
    until("1 queued task on /v1/top", || {
        let r = http_raw(addr, "GET /v1/top HTTP/1.1\r\nHost: localhost\r\n\r\n");
        let Some((_, b)) = r.split_once("\r\n\r\n") else {
            return false;
        };
        let Ok(v) = serde_json::from_str::<serde_json::Value>(b) else {
            return false;
        };
        if v["running"].as_array().is_some_and(|a| a.len() == 2)
            && v["queue"].as_array().is_some_and(|a| a.len() == 1)
        {
            top_body = b.to_string();
            true
        } else {
            false
        }
    });

    let top: serde_json::Value = serde_json::from_str(&top_body).expect("valid /v1/top json");
    assert_eq!(top["cpus_nominal"], 8);
    assert_eq!(top["cpus_pool"], 8);
    assert_eq!(top["cpus_used"], 8);
    assert_eq!(top["sched"], "group");
    assert_eq!(top["version"], env!("CARGO_PKG_VERSION"));
    assert!(!top["host"].as_str().unwrap().is_empty());
    assert_eq!(top["head"]["index"], 0);
    assert_eq!(top["queue"][0]["task"], "web:e2e");
    assert!(top["queue"][0]["blocked"].is_string());
    assert!(top["queue"][0]["why"].is_string());

    // None of the argv, env, thread, group, or parent-cwd markers may appear in /v1/top or /.
    for marker in [
        argv_marker,
        env_marker,
        thread_marker,
        group_marker,
        cwd_marker,
    ] {
        assert!(
            !top_body.contains(marker),
            "/v1/top leaked marker {marker:?}: {top_body}"
        );
        assert!(!root_body.contains(marker), "/ leaked marker {marker:?}");
    }

    // CORS on /v1/top: allowed for configured peer only, absent for others and for /v1/status.
    let cors_peer = http_raw(
        addr,
        &format!("GET /v1/top HTTP/1.1\r\nHost: localhost\r\nOrigin: {peer}\r\n\r\n"),
    );
    let (ch, _) = cors_peer.split_once("\r\n\r\n").unwrap();
    assert!(
        ch.lines()
            .any(|l| l == format!("Access-Control-Allow-Origin: {peer}")),
        "{ch}"
    );
    assert!(ch.lines().any(|l| l == "Vary: Origin"), "{ch}");

    let cors_other = http_raw(
        addr,
        "GET /v1/top HTTP/1.1\r\nHost: localhost\r\nOrigin: https://untrusted.example:9448\r\n\r\n",
    );
    let (oh, _) = cors_other.split_once("\r\n\r\n").unwrap();
    assert!(
        !oh.to_ascii_lowercase()
            .contains("access-control-allow-origin"),
        "{oh}"
    );

    let status_with_origin = http_raw(
        addr,
        &format!("GET /v1/status HTTP/1.1\r\nHost: localhost\r\nOrigin: {peer}\r\n\r\n"),
    );
    let (sh, _) = status_with_origin.split_once("\r\n\r\n").unwrap();
    assert!(
        !sh.to_ascii_lowercase()
            .contains("access-control-allow-origin"),
        "/v1/status must stay unchanged without CORS: {sh}"
    );

    // Clean up tasks and server.
    let _ = fs::remove_file(&hold_script);
    let _ = t1.wait();
    let _ = t2.wait();
    let _ = t3.wait();
    let _ = server.kill();
    let _ = server.wait();
    let _ = fs::remove_dir_all(&dir);
}
