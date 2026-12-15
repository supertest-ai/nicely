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

/// The status address the server on `stderr` bound, from its `nicely: serving` line, printed once
/// its listeners accept connections. Servers here bind `127.0.0.1:0` themselves: a port picked
/// by the test and released could be taken before the server binds it. Stderr is unbuffered, so
/// only a line with its newline is complete.
fn served_status_addr(stderr: &std::path::Path) -> SocketAddr {
    let mut line = None;
    until("the server serves", || {
        line = fs::read_to_string(stderr)
            .unwrap_or_default()
            .split_inclusive('\n')
            .find(|l| l.starts_with("nicely: serving ") && l.ends_with('\n'))
            .map(str::to_string);
        line.is_some()
    });
    let line = line.unwrap();
    let url = line
        .split_once("status http http://")
        .unwrap_or_else(|| panic!("the server serves without HTTP status: {line}"))
        .1;
    url.split_once('/').unwrap().0.parse().unwrap()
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
        let mut args = vec![
            "serve",
            "--no-feedback",
            "--pool",
            "8",
            "--sched",
            "group",
            "--status-http",
            "127.0.0.1:0",
        ];
        args.extend_from_slice(extra_args);
        let server = Command::new(NICELY)
            .args(&args)
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .env("NICELY_LOG", dir.join("server.jsonl"))
            .env("NICELY_TEST_MACHINE", MACHINE)
            .stderr(fs::File::create(dir.join("server.stderr")).unwrap())
            .spawn()
            .unwrap();
        let addr = served_status_addr(&dir.join("server.stderr"));
        let env = Self {
            dir,
            addr,
            server,
            tasks: vec![],
        };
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
        let args = ["--cpus", cpus, "--mem", "300M", "--key", task, "--", &hold];
        self.spawn(&args, group, thread_id);
    }

    /// `nicely ARGS` against this server, from `group` and `thread_id`.
    fn spawn(&mut self, args: &[&str], group: &str, thread_id: &str) {
        let child = Command::new(NICELY)
            .args(args)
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
    assert_eq!(idle["schema_version"], 2);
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

    // A `nicely run` lease waiting for CPUs is queued demand, and its wait ages the queue.
    env.spawn(&["run", "-n", "2", "--", "true"], "g4", "thread:alpha");
    until("the waiting lease counts as queued and ages", || {
        let s = get_status(env.addr);
        s["running"] == 2 && s["queued"] == 1 && s["queue_oldest_age_s"].as_f64().unwrap() > 0.0
    });

    env.spawn_held("g3", "t3", "4", "thread:alpha");
    until(
        "a queued task and lease with deduplicated sorted active_threads",
        || {
            let s = get_status(env.addr);
            s["running"] == 2
                && s["queued"] == 2
                && s["mem_reserved_mb"].as_u64().unwrap() >= 600
                && s["active_threads"] == serde_json::json!(["thread:alpha", "thread:beta"])
        },
    );

    // Release tasks -> returns to idle with empty active_threads.
    env.release_all();
    until("returns to idle", || {
        let s = get_status(env.addr);
        s["running"] == 0
            && s["queued"] == 0
            && s["cpus_used"] == 0
            && s["active_threads"] == serde_json::json!([])
    });

    // Normal --status-http start omits status_http_error from server_start.
    let starts = server_start_records(&env.dir);
    assert_eq!(starts.len(), 1, "expected one server_start: {starts:?}");
    assert!(
        starts[0].get("status_http_error").is_none(),
        "normal start must omit status_http_error: {:?}",
        starts[0]
    );
}

/// Every key in `v`, at any depth.
fn keys(v: &serde_json::Value, out: &mut Vec<String>) {
    match v {
        serde_json::Value::Object(m) => {
            for (k, v) in m {
                out.push(k.clone());
                keys(v, out);
            }
        }
        serde_json::Value::Array(a) => a.iter().for_each(|v| keys(v, out)),
        _ => {}
    }
}

#[test]
fn a_tasks_uid_is_in_local_status_and_its_events_but_never_in_v1_status() {
    let mut env = Env::new("uid", &[]);
    let uid = unsafe { libc::getuid() };
    env.spawn_held("g1", "t1", "2", "thread:uid");
    until("a running task", || get_status(env.addr)["running"] == 1);

    let out = Command::new(NICELY)
        .args(["status", "--json"])
        .env("NICELY_SOCK", env.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &env.dir)
        .env("XDG_STATE_HOME", &env.dir)
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .output()
        .unwrap();
    let local: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(local["running"][0]["uid"], uid, "{local}");

    let mut public = Vec::new();
    keys(&get_status(env.addr), &mut public);
    assert!(!public.contains(&"uid".to_string()), "{public:?}");

    env.release_all();
    let events = || -> Vec<serde_json::Value> {
        fs::read_dir(env.dir.join("nicely"))
            .unwrap()
            .filter_map(|f| {
                let p = f.ok()?.path();
                let name = p.file_name()?.to_str()?.to_string();
                name.starts_with("events-")
                    .then(|| fs::read_to_string(&p).ok())?
            })
            .flat_map(|text| {
                text.lines()
                    .filter_map(|l| serde_json::from_str(l).ok())
                    .collect::<Vec<serde_json::Value>>()
            })
            .collect()
    };
    until("the task's event", || {
        events().iter().any(|e| e["kind"] == "task")
    });
    for e in events() {
        if e["kind"] == "task" || e["kind"] == "run_start" {
            assert_eq!(e["uid"], uid, "{e}");
        }
    }
}

#[test]
fn shutdown_if_idle_releases_status_http_port_before_bye() {
    // No request goes to the port first: on macOS a just-closed request socket's teardown can make
    // a bind fail for a moment after the listener has gone. The server's serving line says it
    // bound the port.
    let mut env = Env::new("leave", &[]);
    let addr = env.addr;

    // Send SHUTDOWN_IF_IDLE over the Unix socket and read BYE.
    let mut sock = UnixStream::connect(env.dir.join("s")).expect("connect unix sock");
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    writeln!(sock, "SHUTDOWN_IF_IDLE").unwrap();
    let mut line = String::new();
    BufReader::new(sock).read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "BYE");
    // The address is free once BYE is read, while the server may still be exiting, so a
    // replacement server can bind it.
    let freed = TcpListener::bind(addr);
    let _ = env.server.wait();
    assert!(freed.is_ok(), "{addr} still held after BYE: {freed:?}");
}

#[test]
fn http_status_reports_container_budget_only_after_first_container_mem_task() {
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
    let source = script_dir.path().join("fake-docker.sh");
    fs::write(
        &source,
        format!(
            "#!/bin/sh\n[ -n \"$FAKE_DOCKER_WARM\" ] && exit 0\ntouch \"{}\"\necho \"8589934592 linux\"\n",
            probe_marker.display()
        ),
    )
    .unwrap();
    // Installed by another process: an exec of a file this process wrote could find a write
    // descriptor that another test's forked child inherited still open (ETXTBSY, Linux).
    assert!(
        Command::new("install")
            .args(["-m", "755"])
            .arg(&source)
            .arg(&fake_docker)
            .status()
            .unwrap()
            .success()
    );
    // macOS assesses a new executable on its first exec, one at a time across the host, which
    // under load takes tens of seconds. Pay it now, untimed; the warm run touches nothing.
    assert!(
        Command::new(&fake_docker)
            .env("FAKE_DOCKER_WARM", "1")
            .status()
            .unwrap()
            .success()
    );

    let dir = PathBuf::from("/tmp").join(format!("nh-cbudget-on-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let mut server = Command::new(NICELY)
        .args(["serve", "--pool", "8", "--status-http", "127.0.0.1:0"])
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env("NICELY_TEST_DOCKER", &fake_docker)
        // The fake answers; a slow start under load mustn't read as docker timing out.
        .env("NICELY_TEST_DOCKER_TIMEOUT_MS", "3600000")
        .stderr(fs::File::create(dir.join("server.stderr")).unwrap())
        .spawn()
        .unwrap();
    let addr = served_status_addr(&dir.join("server.stderr"));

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

/// Read all `server_start` records from `$XDG_STATE_HOME/nicely/events-*.jsonl`.
fn server_start_records(state_home: &std::path::Path) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    let Ok(entries) = fs::read_dir(state_home.join("nicely")) else {
        return out;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !(name.starts_with("events-") && name.ends_with(".jsonl")) {
            continue;
        }
        let content = fs::read_to_string(entry.path()).unwrap();
        for line in content.lines().filter(|l| !l.trim().is_empty()) {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            if v["kind"] == "server_start" {
                out.push(v);
            }
        }
    }
    out
}

/// `nicely serve --status-http <addr>` on an isolated socket, with stderr kept in `dir`.
fn serve_on_taken_port(dir: &std::path::Path, addr: &str, extra: &[&str]) -> Command {
    let mut c = Command::new(NICELY);
    c.args(["serve", "--pool", "8", "--status-http", addr])
        .args(extra)
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", dir)
        .env("XDG_STATE_HOME", dir)
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_LOG", dir.join("server.jsonl"))
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env_remove("NICELY_SERVE_ARGS");
    c
}

#[test]
fn an_unsupervised_server_on_a_taken_status_port_warns_and_still_governs() {
    let dir = PathBuf::from("/tmp").join(format!("nh-taken-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let mut server = serve_on_taken_port(&dir, &addr, &[])
        .stderr(fs::File::create(dir.join("server.stderr")).unwrap())
        .spawn()
        .unwrap();
    until("server unix socket", || dir.join("s").exists());

    let ran = Command::new(NICELY)
        .args(["--cpus", "1", "--key", "taken-port-task", "--", "true"])
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_CGROUP", "0")
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env_remove("NICELY_SERVE_ARGS")
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_CLASS")
        .env_remove("NICELY_GROUP")
        .output()
        .unwrap();
    let alive = server.try_wait().unwrap().is_none();
    let _ = server.kill();
    let _ = server.wait();
    let stderr = fs::read_to_string(dir.join("server.stderr")).unwrap();
    let log = fs::read_to_string(dir.join("server.jsonl")).unwrap_or_default();
    let starts = server_start_records(&dir);
    let _ = fs::remove_dir_all(&dir);
    drop(taken);

    assert!(alive, "the server gave up on a taken status port: {stderr}");
    assert!(ran.status.success(), "{ran:?}");
    assert!(
        log.contains("taken-port-task"),
        "the task wasn't governed by the server: {log}"
    );
    assert_eq!(
        stderr
            .lines()
            .filter(|l| l.starts_with("nicely: warning:") && l.contains(&addr))
            .count(),
        1,
        "expected one warning naming {addr}: {stderr}"
    );
    assert_eq!(starts.len(), 1, "expected one server_start: {starts:?}");
    let recorded_err = starts[0]["status_http_error"]
        .as_str()
        .expect("server_start should record status_http_error");
    let prefix = format!("--status-http {addr}: ");
    assert!(
        recorded_err.starts_with(&prefix) && recorded_err.len() > prefix.len(),
        "status_http_error should name {addr} and OS error: {recorded_err}"
    );
}

#[test]
fn a_supervised_server_on_a_taken_status_port_fails_naming_it() {
    let dir = PathBuf::from("/tmp").join(format!("nh-takensup-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let out = serve_on_taken_port(&dir, &addr, &["--supervised"])
        .output()
        .unwrap();
    let left_socket = dir.join("s").exists();
    let _ = fs::remove_dir_all(&dir);
    drop(taken);

    assert!(!out.status.success(), "{out:?}");
    assert!(!left_socket, "a failed supervised server left a socket");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(&addr),
        "the bind error doesn't name {addr}: {stderr}"
    );
}
