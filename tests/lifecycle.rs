//! The server's lifecycle: its identity file, a clean exit on SIGTERM, exiting when idle, and
//! SHUTDOWN_IF_IDLE, which it honours only with nothing granted or waiting.
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");

/// The fixed machine every server here runs on, so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";

struct Env {
    dir: PathBuf,
    server: Child,
}

impl Env {
    fn new(tag: &str, serve_args: &[&str]) -> Env {
        Env::on_machine(tag, serve_args, MACHINE)
    }

    /// A server on the fixed machine `machine` (NICELY_TEST_MACHINE).
    fn on_machine(tag: &str, serve_args: &[&str], machine: &str) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("nl-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let server = Command::new(NICELY)
            .arg("serve")
            .args(serve_args)
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .env("NICELY_LOG", dir.join("server.jsonl"))
            .env("NICELY_TEST_MACHINE", machine)
            .stderr(fs::File::create(dir.join("server.stderr")).unwrap())
            .spawn()
            .unwrap();
        let e = Env { dir, server };
        until(30, "the server's identity", || e.identity().is_some());
        e
    }

    fn identity(&self) -> Option<serde_json::Value> {
        serde_json::from_str(&fs::read_to_string(self.dir.join("nicely/server.json")).ok()?).ok()
    }

    fn nicely(&self, args: &[&str]) -> Command {
        let mut c = Command::new(NICELY);
        c.args(args)
            .env("NICELY", "1")
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("XDG_STATE_HOME", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_GROUP")
            .env("NICELY_TEST_MACHINE", MACHINE) // a server it starts, if any
            .current_dir(&self.dir);
        c
    }

    /// Sends one line and returns the server's one-line reply.
    fn ask(&self, line: &str) -> String {
        let mut s = UnixStream::connect(self.dir.join("s")).unwrap();
        writeln!(s, "{line}").unwrap();
        let mut reply = String::new();
        BufReader::new(s).read_line(&mut reply).unwrap();
        reply.trim().to_string()
    }

    /// The server's clock (ms) in the last complete line of its log.
    fn log_t(&self) -> Option<u128> {
        let log = fs::read_to_string(self.dir.join("server.jsonl")).ok()?;
        let last = log
            .lines()
            .rev()
            .find_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())?;
        last["t"].as_u64().map(u128::from)
    }

    fn exited(&mut self, secs: u64) -> std::process::ExitStatus {
        let t = Instant::now();
        loop {
            if let Some(st) = self.server.try_wait().unwrap() {
                return st;
            }
            assert!(
                t.elapsed() < Duration::from_secs(secs),
                "the server didn't exit"
            );
            sleep(Duration::from_millis(20));
        }
    }

    fn cleaned_up(&self) {
        assert!(
            !self.dir.join("nicely/server.json").exists(),
            "identity left behind"
        );
        assert!(!self.dir.join("s").exists(), "socket left behind");
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
        if std::thread::panicking() {
            let stderr = fs::read_to_string(self.dir.join("server.stderr")).unwrap_or_default();
            eprintln!("test artifacts kept at {}\n{stderr}", self.dir.display());
        } else {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

fn until(secs: u64, what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(secs), "timed out: {what}");
        sleep(Duration::from_millis(20));
    }
}

fn canonical(p: &str) -> String {
    Path::new(p).canonicalize().unwrap().display().to_string()
}

#[test]
fn the_server_records_its_identity() {
    let e = Env::new("id", &[]);
    let id = e.identity().unwrap();
    assert_eq!(id["pid"], e.server.id());
    assert_eq!(id["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(id["protocol"], 1);
    assert_eq!(id["exe"], canonical(NICELY));
    assert_eq!(id["sock"], e.dir.join("s").display().to_string());
}

#[test]
fn sample_over_zero_seconds_is_a_usage_error() {
    let o = Command::new(NICELY).args(["sample", "0"]).output().unwrap();
    assert_eq!(o.status.code(), Some(64), "{o:?}");
    assert!(
        String::from_utf8_lossy(&o.stderr).contains("usage"),
        "{o:?}"
    );
}

/// A fake server at a fresh socket, `serve` run on each connection it accepts.
fn fake_server(tag: &str, serve: fn(UnixStream)) -> PathBuf {
    let dir = PathBuf::from("/tmp").join(format!("nl-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("s");
    let l = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    std::thread::spawn(move || {
        for c in l.incoming().flatten() {
            std::thread::spawn(move || serve(c));
        }
    });
    sock
}

#[test]
fn a_server_that_wont_answer_never_delays_sample() {
    let mute: fn(UnixStream) = |c| {
        sleep(Duration::from_secs(30));
        drop(c);
    };
    let drip: fn(UnixStream) = |mut c| {
        while c.write_all(b"{").is_ok() {
            sleep(Duration::from_millis(250));
        }
    };
    for (tag, serve) in [("mute", mute), ("drip", drip)] {
        let sock = fake_server(tag, serve);
        let t = Instant::now();
        let o = Command::new(NICELY)
            .args(["sample", "1"])
            .env("NICELY_SOCK", &sock)
            .output()
            .unwrap();
        let _ = fs::remove_dir_all(sock.parent().unwrap());
        assert!(o.status.success(), "{tag}: {o:?}");
        // One second of sampling, and a short probe at each end: unknown, so no warning.
        assert!(
            t.elapsed() < Duration::from_secs(3),
            "{tag}: {:?}",
            t.elapsed()
        );
        assert!(
            String::from_utf8_lossy(&o.stdout).contains("competing_cores"),
            "{tag}: {o:?}"
        );
        assert!(o.stderr.is_empty(), "{tag}: {o:?}");
    }
}

#[test]
fn sample_warns_about_a_jobserver_lease_granted_during_its_reading() {
    let e = Env::new("smpl", &["--pool", "2"]);
    let sample = e
        .nicely(&["sample", "2"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    sleep(Duration::from_millis(500)); // past its first probe
    let hold = e
        .nicely(&[
            "run",
            "-n",
            "1",
            "--",
            "sh",
            "-c",
            "touch running; while [ ! -e go ]; do sleep 0.02; done",
        ])
        .spawn()
        .unwrap();
    until(30, "the lease runs", || e.dir.join("running").exists());
    // A lease, not a task: the snapshot lists no running tasks, but its CPUs are granted.
    let snap: serde_json::Value = serde_json::from_str(&e.ask("WATCH")).unwrap();
    let snap = &snap["snapshot"];
    assert!(
        snap["running"].as_array().unwrap().is_empty() && snap["cpus_used"].as_u64() >= Some(1),
        "{snap}"
    );
    let o = sample.wait_with_output().unwrap();
    fs::write(e.dir.join("go"), "").unwrap();
    assert!(hold.wait_with_output().unwrap().status.success());
    assert!(o.status.success(), "{o:?}");
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(
        err.contains("granted at the end") && err.contains("includes governed work"),
        "{err}"
    );
}

#[test]
fn sample_warns_when_its_reading_includes_governed_work() {
    let warned = |o: &std::process::Output| {
        assert!(o.status.success(), "{o:?}");
        String::from_utf8_lossy(&o.stderr).contains("includes governed work")
    };
    // No server: nothing governed, no warning.
    let none = Command::new(NICELY)
        .args(["sample", "1"])
        .env("NICELY_SOCK", "/nonexistent/nicely.sock")
        .output()
        .unwrap();
    assert!(!warned(&none), "{none:?}");
    let e = Env::new("smp", &["--pool", "2"]);
    let idle = e.nicely(&["sample", "1"]).output().unwrap();
    assert!(!warned(&idle), "{idle:?}");
    let hold = e
        .nicely(&[
            "--cpus",
            "1",
            "--",
            "sh",
            "-c",
            "touch running; while [ ! -e go ]; do sleep 0.02; done",
        ])
        .spawn()
        .unwrap();
    until(30, "the task runs", || e.dir.join("running").exists());
    let busy = e.nicely(&["sample", "1"]).output().unwrap();
    fs::write(e.dir.join("go"), "").unwrap();
    assert!(hold.wait_with_output().unwrap().status.success());
    // Still exit 0, so scripts keep working: the warning is on stderr.
    assert!(warned(&busy), "{busy:?}");
}

#[test]
fn a_server_started_with_the_retired_floor_flag_still_starts() {
    // `--floor` was a tuned pool floor; the governed share's floor is now half the machine. A
    // machine's NICELY_SERVE_ARGS may still carry it, so it's accepted and ignored.
    let e = Env::new("floor", &["--pool", "4", "--floor", "2"]);
    assert!(e.identity().is_some());
}

#[test]
fn sigterm_is_a_clean_exit() {
    let mut e = Env::new("term", &[]);
    unsafe { libc::kill(e.server.id() as i32, libc::SIGTERM) };
    assert!(e.exited(30).success());
    e.cleaned_up();
}

#[test]
fn an_idle_server_exits_by_itself() {
    let mut e = Env::new("idle", &["--idle-exit", "1"]);
    assert!(e.exited(60).success());
    e.cleaned_up();
}

#[test]
fn a_watcher_doesnt_keep_an_idle_server_up() {
    // `nicely top` reconnects when its server goes, so watching mustn't block idle exit (or the
    // upgrade that waits for it).
    let mut e = Env::new("watch", &["--pool", "2", "--idle-exit", "1"]);
    let w = UnixStream::connect(e.dir.join("s")).unwrap();
    writeln!(&w, "WATCH").unwrap();
    let mut snapshot = String::new();
    BufReader::new(&w).read_line(&mut snapshot).unwrap();
    assert!(snapshot.contains("\"schema\""), "{snapshot}");
    assert!(e.exited(30).success());
    drop(w);
}

#[test]
fn an_idle_server_whose_socket_was_removed_still_leaves() {
    // A tmp cleaner, or logout removing the runtime dir: nobody new can connect, so once idle it
    // goes, and the next wrapper can start a server of its own.
    let mut e = Env::new("gone", &["--pool", "2", "--idle-exit", "1"]);
    fs::remove_file(e.dir.join("s")).unwrap();
    assert!(e.exited(30).success());
}

#[test]
fn a_connected_client_keeps_an_idle_server_up() {
    // A wrapper between its connect and its request: the server must not idle-exit under it. Idle
    // time counts only with no such client connected.
    let mut e = Env::new("conn", &["--pool", "2", "--idle-exit", "1"]);
    // A task keeps the server busy while the client connects, so it can't idle out first.
    let hold = e
        .nicely(&[
            "--cpus",
            "1",
            "--",
            "sh",
            "-c",
            "touch running; while [ ! -e go ]; do sleep 0.02; done",
        ])
        .spawn()
        .unwrap();
    until(30, "the task runs", || e.dir.join("running").exists());
    let c = UnixStream::connect(e.dir.join("s")).unwrap();
    fs::write(e.dir.join("go"), "").unwrap();
    assert!(hold.wait_with_output().unwrap().status.success());
    let idle_from = now_ms();
    // The server's own log shows its clock running past twice its idle time, the client connected.
    let t = Instant::now();
    while e.log_t().is_none_or(|t| t < idle_from + 2000) {
        assert!(
            e.server.try_wait().unwrap().is_none(),
            "the server idle-exited with a client connected"
        );
        assert!(t.elapsed() < Duration::from_secs(30), "hang guard: no log");
        sleep(Duration::from_millis(20));
    }
    // The client is still served.
    writeln!(&c, "STATUS").unwrap();
    let mut reply = String::new();
    BufReader::new(&c).read_line(&mut reply).unwrap();
    assert!(!reply.trim().is_empty(), "no status reply");
    drop(c);
    // With the client gone, the server idles out as usual.
    assert!(e.exited(60).success());
    e.cleaned_up();
}

fn now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

#[test]
fn shutdown_if_idle_is_honoured_only_when_nothing_is_granted_or_waiting() {
    let mut e = Env::new("sii", &["--pool", "2"]);
    let hold = e
        .nicely(&[
            "--cpus",
            "1",
            "--",
            "sh",
            "-c",
            "touch running; while [ ! -e go ]; do sleep 0.02; done",
        ])
        .spawn()
        .unwrap();
    until(30, "the task runs", || e.dir.join("running").exists());
    assert_eq!(e.ask("SHUTDOWN_IF_IDLE"), "BUSY");
    assert!(
        e.server.try_wait().unwrap().is_none(),
        "a busy server stays"
    );

    fs::write(e.dir.join("go"), "").unwrap();
    assert!(hold.wait_with_output().unwrap().status.success());
    // The grant is returned when the wrapper's socket closes; ask until the server sees it.
    until(30, "the server is idle", || {
        e.ask("SHUTDOWN_IF_IDLE") != "BUSY"
    });
    assert!(e.exited(30).success());
    e.cleaned_up();
}

#[test]
fn a_request_in_another_protocol_is_refused_loudly() {
    let e = Env::new("proto", &["--pool", "2"]);
    let reply = e.ask("WANT 1 1 0 0 background 0 g task=t proto=99");
    assert!(reply.starts_with("ERR protocol"), "{reply}");
    assert!(
        reply.contains("99") && reply.contains(env!("CARGO_PKG_VERSION")),
        "{reply}"
    );
    // Our own protocol, and an old client that doesn't say (protocol 1), are served.
    assert_eq!(
        e.ask("WANT 1 1 0 0 background 0 g task=t proto=1"),
        "GRANT 1 0"
    );
    assert_eq!(e.ask("WANT 1 1 0 0 background 0 g task=t"), "GRANT 1 0");
}

#[test]
fn the_wrapper_says_which_protocol_it_speaks() {
    let e = Env::new("proto-w", &["--pool", "2"]);
    // A stand-in server on a socket of its own, to see the request as sent.
    let fake = e.dir.join("f");
    let l = std::os::unix::net::UnixListener::bind(&fake).unwrap();
    let seen = std::thread::spawn(move || {
        let (mut c, _) = l.accept().unwrap();
        let mut line = String::new();
        BufReader::new(c.try_clone().unwrap())
            .read_line(&mut line)
            .unwrap();
        writeln!(c, "GRANT 1 0").unwrap();
        // Hold the connection until the wrapper is done with it.
        let _ = std::io::Read::read_to_end(&mut c, &mut Vec::new());
        line
    });
    let out = e
        .nicely(&["--cpus", "1", "--", "true"])
        .env("NICELY_SOCK", &fake)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let line = seen.join().unwrap();
    assert!(
        line.starts_with("WANT ") && line.contains(" proto=1"),
        "{line}"
    );
}

#[test]
fn nested_records_keep_the_servers_kind_and_timestamp() {
    // The wire stays additive (see CONTRIBUTING): a line this server doesn't know, as a newer
    // wrapper may send, is ignored and the connection keeps working; `NESTED <json>` appends a
    // nested task's fields under the server's own timestamp and kind.
    let e = Env::new("lines", &["--pool", "1"]);
    let mut s = UnixStream::connect(e.dir.join("s")).unwrap();
    writeln!(s, "FROM_A_NEWER_VERSION x=1").unwrap();
    writeln!(s, "NESTED not json").unwrap();
    writeln!(
        s,
        r#"NESTED {{"task":"inner","parent":"outer","width":1,"wait_by":{{"parent":5}},"t":0,"kind":"sample"}}"#
    )
    .unwrap();
    writeln!(s, "WANT 1 1 0 0 background 0 g task=t proto=1").unwrap();
    let mut reply = String::new();
    BufReader::new(s.try_clone().unwrap())
        .read_line(&mut reply)
        .unwrap();
    assert!(reply.starts_with("GRANT 1 "), "{reply}");
    until(10, "the nested record", || {
        fs::read_dir(e.dir.join("nicely"))
            .into_iter()
            .flatten()
            .flatten()
            .filter(|f| f.file_name().to_string_lossy().starts_with("events-"))
            .flat_map(|f| {
                fs::read_to_string(f.path())
                    .unwrap_or_default()
                    .lines()
                    .map(String::from)
                    .collect::<Vec<_>>()
            })
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(&l).ok())
            .find(|v| v["task"] == "inner")
            .is_some_and(|v| {
                let mut keys = v.as_object().unwrap().keys().map(String::as_str);
                assert_eq!((keys.next(), keys.next()), (Some("t"), Some("kind")), "{v}");
                assert_eq!(v["kind"], "task", "{v}");
                assert!(v["t"].as_u64().is_some_and(|t| t > 0), "{v}");
                assert_eq!(v["parent"], "outer", "{v}");
                assert_eq!(v["wait_by"]["parent"], 5, "{v}");
                true
            })
    });
}

#[cfg(target_os = "linux")]
#[test]
fn a_lazily_started_server_outlives_its_callers_cgroup() {
    let dir = PathBuf::from("/tmp").join(format!("nl-scope-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    // The caller runs in a unit of its own, as a gate's service or a terminal's session would; its
    // wrapper starts the server.
    let caller = format!("nicely-test-caller-{}", std::process::id());
    let bus = format!("unix:path=/run/user/{}/bus", unsafe { libc::getuid() });
    let out = Command::new("systemd-run")
        .args(["--user", "--scope", "-q", "--unit", &caller, "--"])
        .args([NICELY, "--cpus", "1", "--", "true"])
        .env("DBUS_SESSION_BUS_ADDRESS", &bus)
        .env("NICELY", "1")
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_SERVE_ARGS", "--pool 2")
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env_remove("NICELY_CGROUP")
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_GROUP")
        .current_dir(&dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let id: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.join("nicely/server.json")).unwrap()).unwrap();
    let pid = id["pid"].as_i64().unwrap() as i32;
    let cgroup = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap();
    // Stopping the caller's unit (if it's still there) kills what's in its cgroup.
    let stopped = Command::new("systemctl")
        .args(["--user", "stop", &format!("{caller}.scope")])
        .env("DBUS_SESSION_BUS_ADDRESS", &bus)
        .env("LC_ALL", "C")
        .output()
        .unwrap();
    let alive = unsafe { libc::kill(pid, 0) } == 0;
    unsafe { libc::kill(pid, libc::SIGTERM) };
    let _ = fs::remove_dir_all(&dir);
    assert!(
        !cgroup.contains(&caller),
        "in the caller's cgroup: {cgroup}"
    );
    assert!(alive, "the server died with its caller's unit");
    let stderr = String::from_utf8_lossy(&stopped.stderr);
    assert!(
        stopped.status.success() || stderr.contains(&format!("Unit {caller}.scope not loaded.")),
        "{stderr}"
    );
}

#[test]
fn admission_follows_the_test_machine_not_the_host() {
    // A fixed machine of 3 CPUs and 400 MB available, under a generous budget: the pool is 3, and
    // beside a running task one needing 500 MB waits on memory, however much the host has free.
    // (Alone, an oversized task would be clamped to run by itself.)
    let e = Env::on_machine("machine", &["--mem-budget", "2000"], "cpus=3,mem_avail=400");
    let status = || {
        let out = Command::new(NICELY)
            .args(["status", "--json"])
            .env("NICELY_SOCK", e.dir.join("s"))
            .output()
            .unwrap();
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap_or_default()
    };
    let snap = status();
    let machine = |k: &str| snap[k].as_u64();
    assert_eq!(
        (
            machine("cpus_nominal"),
            machine("cpus_pool"),
            machine("mem_avail_mb")
        ),
        (Some(3), Some(3), Some(400)),
        "{snap}"
    );
    assert_eq!(
        snap["mem_pressure"], "normal",
        "the host's pressure is not the machine's: {snap}"
    );
    // Runs until `go`, or until the test's directory is gone.
    let hold = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "50M",
            "--",
            "sh",
            "-c",
            "touch running; until [ -e go ] || [ ! -e running ]; do sleep 0.02; done",
        ])
        .spawn()
        .unwrap();
    until(30, "the holder runs", || e.dir.join("running").exists());
    let mut big = e
        .nicely(&["--cpus", "1", "--mem", "500M", "--key", "big", "--", "true"])
        .spawn()
        .unwrap();
    let mut queued = serde_json::Value::Null;
    until(30, "big is queued", || {
        queued = status()["queue"]
            .as_array()
            .and_then(|q| q.iter().find(|t| t["task"] == "big").cloned())
            .unwrap_or_default();
        !queued.is_null()
    });
    let _ = big.kill();
    let _ = big.wait();
    fs::write(e.dir.join("go"), "").unwrap();
    assert!(hold.wait_with_output().unwrap().status.success());
    assert_eq!(
        (queued["blocked"].as_str(), queued["why"].as_str()),
        (Some("mem"), Some("needs 500 MB, 400 free")),
        "{queued}"
    );
}

#[test]
fn a_malformed_test_machine_stops_the_server_with_why() {
    let dir = PathBuf::from("/tmp").join(format!("nl-badmachine-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let mut server = Command::new(NICELY)
        .args(["serve", "--pool", "2"])
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_TEST_MACHINE", "cpus=8,mem_avail=6G")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A hang guard only: a server that ignores the value serves until it's killed.
    let t = Instant::now();
    while server.try_wait().unwrap().is_none() && t.elapsed() < Duration::from_secs(30) {
        sleep(Duration::from_millis(20));
    }
    let _ = server.kill();
    let out = server.wait_with_output().unwrap();
    let _ = fs::remove_dir_all(&dir);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "it served: {err}");
    assert!(
        err.contains("NICELY_TEST_MACHINE") && err.contains("mem_avail=6G"),
        "{err}"
    );
}
