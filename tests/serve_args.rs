//! End-to-end contract for host-owned server arguments, built-in `--sched group --feedback`
//! defaults, `--no-feedback`, `server_start` / `status` / `top` `args_source`, and once-per-start
//! ignored-env warning across all four start paths (`first_start`, `idle_exit`, `crash_restart`,
//! `handoff_older_idle_server`) and `nicely ensure`.
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
const MACHINE: &str = "cpus=8,mem_avail=16000";
const GUARD: Duration = Duration::from_secs(30);

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn free_loopback_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn until(what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(
            t.elapsed() < GUARD,
            "hang guard: timed out waiting for {what}"
        );
        sleep(Duration::from_millis(20));
    }
}

fn alive(pid: i32) -> bool {
    unsafe { libc::kill(pid, 0) == 0 }
}

fn ok(out: &Output) {
    assert!(
        out.status.success(),
        "command failed ({:?}):\nstdout: {}\nstderr: {}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
}

fn get_http_status(addr: SocketAddr) -> serde_json::Value {
    let mut s = TcpStream::connect(addr).expect("connect to status http");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"GET /v1/status HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let (head, body) = resp.split_once("\r\n\r\n").expect("http header/body split");
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    serde_json::from_str(body).expect("status http json")
}

struct Harness {
    dir: PathBuf,
    children: Vec<Child>,
}

impl Harness {
    fn new(tag: &str) -> Self {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = PathBuf::from("/tmp").join(format!("nsa-{tag}-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("cfg/nicely")).unwrap();
        fs::create_dir_all(dir.join("state")).unwrap();
        fs::create_dir_all(dir.join("home")).unwrap();
        Self {
            dir,
            children: Vec::new(),
        }
    }

    fn config_path(&self) -> PathBuf {
        self.dir.join("cfg/nicely/config.toml")
    }

    fn sock_path(&self) -> PathBuf {
        self.dir.join("s")
    }

    fn write_config(&self, body: &str) {
        fs::write(self.config_path(), body).unwrap();
    }

    fn cmd_exe(&self, exe: &Path, args: &[&str]) -> Command {
        let mut c = Command::new(exe);
        c.args(args)
            .env_remove("NICELY")
            .env_remove("NICELY_SERVE_ARGS")
            .env_remove("NICELY_SERVE_ARGS_SOURCE")
            .env_remove("NICELY_SUPERVISED")
            .env_remove("NICELY_ALONE_GRACE_S")
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_GROUP")
            .env_remove("NICELY_CLASS")
            .env_remove("NICELY_HANDOFF")
            .env_remove("NICELY_TEST_VERSION")
            .env_remove("NICELY_TEST_TOP")
            .env("XDG_CONFIG_HOME", self.dir.join("cfg"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("XDG_STATE_HOME", self.dir.join("state"))
            .env("HOME", self.dir.join("home"))
            .env("NICELY_SOCK", self.sock_path())
            .env("NICELY_TEST_MISE", self.dir.join("no-mise"))
            .env("NICELY_CGROUP", "0")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .current_dir(&self.dir);
        c
    }

    fn cmd(&self, args: &[&str]) -> Command {
        self.cmd_exe(Path::new(NICELY), args)
    }

    fn server_pid(&self) -> Option<i32> {
        fs::read_to_string(self.dir.join("s.lock"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    fn status_json(&self) -> serde_json::Value {
        let out = self.cmd(&["status", "--json"]).output().unwrap();
        ok(&out);
        serde_json::from_slice(&out.stdout).unwrap()
    }

    fn server_start_events(&self) -> Vec<serde_json::Value> {
        let mut out = Vec::new();
        let Ok(entries) = fs::read_dir(self.dir.join("state/nicely")) else {
            return out;
        };
        let mut files: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("events-") && n.ends_with(".jsonl"))
            })
            .collect();
        files.sort();
        for f in files {
            let text = fs::read_to_string(f).unwrap_or_default();
            for line in text.lines() {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(line)
                    && v["kind"] == "server_start"
                {
                    out.push(v);
                }
            }
        }
        out
    }

    fn copy_binary(&self, name: &str) -> PathBuf {
        let dst = self.dir.join(name);
        assert!(
            Command::new("cp")
                .arg(NICELY)
                .arg(&dst)
                .status()
                .unwrap()
                .success()
        );
        dst
    }

    fn spawn_direct_serve(&mut self, exe: &Path, args: &[&str], version: Option<&str>) -> i32 {
        let mut c = self.cmd_exe(exe, &["serve"]);
        c.args(args).stderr(Stdio::piped());
        if let Some(v) = version {
            c.env("NICELY_TEST_VERSION", v);
        }
        let mut child = c.spawn().unwrap();
        let pid = child.id() as i32;
        let t = Instant::now();
        while !(self.sock_path().exists() && self.dir.join("s.identity.json").exists()) {
            if child.try_wait().unwrap().is_some() {
                let out = child.wait_with_output().unwrap();
                panic!(
                    "direct server exited before listening ({:?}): {}",
                    out.status.code(),
                    String::from_utf8_lossy(&out.stderr)
                );
            }
            assert!(
                t.elapsed() < GUARD,
                "hang guard: direct server socket and identity"
            );
            sleep(Duration::from_millis(20));
        }
        self.children.push(child);
        pid
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        for c in &mut self.children {
            let _ = c.kill();
            let _ = c.wait();
        }
        if let Some(pid) = self.server_pid() {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[derive(Clone, Copy, Debug)]
enum StartPath {
    FirstStart,
    IdleExit,
    CrashRestart,
    HandoffOlderIdle,
}

#[derive(Clone, Copy, Debug)]
enum SourceCase {
    ConfigOnly,
    EnvOnly,
    BothEqual,
    BothDifferent,
    Neither,
}

fn count_ignored_env_warnings(stderr: &str) -> usize {
    stderr
        .lines()
        .filter(|l| l.contains("NICELY_SERVE_ARGS") && l.contains("ignored"))
        .count()
}

fn run_matrix_cell(path: StartPath, case: SourceCase) {
    let tag = format!("{path:?}-{case:?}").to_lowercase();
    let mut h = Harness::new(&tag);

    let cfg_http = free_loopback_addr();
    let env_http = free_loopback_addr();

    let cfg_args = format!("--sched easy --no-feedback --idle-exit 0 --status-http {cfg_http}");
    let env_same_ws =
        format!("  --sched   easy\t--no-feedback  --idle-exit 0 --status-http {cfg_http}  ");
    let env_diff = format!("--sched fifo --no-feedback --idle-exit 120 --status-http {env_http}");

    struct CaseSpec<'a> {
        config_toml: String,
        env_var: Option<&'a str>,
        exp_sched: &'static str,
        exp_feedback: bool,
        exp_idle: u64,
        exp_http: Option<SocketAddr>,
        exp_not_http: Option<SocketAddr>,
        exp_src: &'static str,
        exp_warn: usize,
    }

    let spec = match case {
        SourceCase::ConfigOnly => CaseSpec {
            config_toml: format!("govern = true\nserve = \"{cfg_args}\"\n"),
            env_var: None,
            exp_sched: "easy",
            exp_feedback: false,
            exp_idle: 0,
            exp_http: Some(cfg_http),
            exp_not_http: None,
            exp_src: "config",
            exp_warn: 0,
        },
        SourceCase::EnvOnly => CaseSpec {
            config_toml: "govern = true\n".into(),
            env_var: Some(env_diff.as_str()),
            exp_sched: "fifo",
            exp_feedback: false,
            exp_idle: 120,
            exp_http: Some(env_http),
            exp_not_http: None,
            exp_src: "env_fallback",
            exp_warn: 0,
        },
        SourceCase::BothEqual => CaseSpec {
            config_toml: format!("govern = true\nserve = \"{cfg_args}\"\n"),
            env_var: Some(env_same_ws.as_str()),
            exp_sched: "easy",
            exp_feedback: false,
            exp_idle: 0,
            exp_http: Some(cfg_http),
            exp_not_http: None,
            exp_src: "config",
            exp_warn: 0,
        },
        SourceCase::BothDifferent => CaseSpec {
            config_toml: format!("govern = true\nserve = \"{cfg_args}\"\n"),
            env_var: Some(env_diff.as_str()),
            exp_sched: "easy",
            exp_feedback: false,
            exp_idle: 0,
            exp_http: Some(cfg_http),
            exp_not_http: Some(env_http),
            exp_src: "config",
            exp_warn: 1,
        },
        SourceCase::Neither => CaseSpec {
            config_toml: "govern = true\n".into(),
            env_var: None,
            exp_sched: "group",
            exp_feedback: true,
            exp_idle: 600,
            exp_http: None,
            exp_not_http: None,
            exp_src: "built_in",
            exp_warn: 0,
        },
    };
    let CaseSpec {
        config_toml,
        env_var,
        exp_sched,
        exp_feedback,
        exp_idle,
        exp_http,
        exp_not_http,
        exp_src,
        exp_warn,
    } = spec;

    let mut predecessor_pid: Option<i32> = None;
    let mut prev_starts = 0usize;

    match path {
        StartPath::FirstStart => {}
        StartPath::IdleExit => {
            let pid = h.spawn_direct_serve(
                Path::new(NICELY),
                &["--idle-exit", "1", "--sched", "fifo", "--no-feedback"],
                None,
            );
            until("idle-exit predecessor writes server_start", || {
                !h.server_start_events().is_empty()
            });
            prev_starts = h.server_start_events().len();
            let mut child = h.children.pop().unwrap();
            let status = child.wait().unwrap();
            assert!(status.success(), "idle-exit server failed: {status}");
            until("idle-exit socket removed", || !h.sock_path().exists());
            predecessor_pid = Some(pid);
        }
        StartPath::CrashRestart => {
            let pid = h.spawn_direct_serve(
                Path::new(NICELY),
                &["--idle-exit", "0", "--sched", "fifo", "--no-feedback"],
                None,
            );
            until("crash predecessor writes server_start", || {
                !h.server_start_events().is_empty()
            });
            prev_starts = h.server_start_events().len();
            let mut child = h.children.pop().unwrap();
            let _ = child.kill();
            let _ = child.wait();
            until("crashed server dead", || !alive(pid));
            predecessor_pid = Some(pid);
        }
        StartPath::HandoffOlderIdle => {
            let other = h.copy_binary("old-nicely");
            let old_pid = h.spawn_direct_serve(
                &other,
                &[
                    "--pool",
                    "2",
                    "--sched",
                    "fifo",
                    "--no-feedback",
                    "--idle-exit",
                    "0",
                ],
                Some("0.2.0"),
            );
            until("older predecessor writes server_start", || {
                !h.server_start_events().is_empty()
            });
            prev_starts = h.server_start_events().len();
            // Reap the older server in the background once it retires so `kill(old_pid, 0)` sees it gone.
            let old_child = h.children.pop().unwrap();
            std::thread::spawn(move || {
                let mut old_child = old_child;
                let _ = old_child.wait();
            });
            predecessor_pid = Some(old_pid);
        }
    }

    h.write_config(&config_toml);

    // Wrapper call #1: triggers server start (or retires older idle server and starts replacement).
    let mut c1 = h.cmd(&["--cpus", "1..4", "--", "sh", "-c", "echo ok"]);
    if let Some(v) = env_var {
        c1.env("NICELY_SERVE_ARGS", v);
    }
    let out1 = c1.output().unwrap();
    ok(&out1);
    assert_eq!(String::from_utf8_lossy(&out1.stdout).trim(), "ok");
    let err1 = String::from_utf8_lossy(&out1.stderr);
    assert!(
        !err1.contains("ungoverned"),
        "{path:?}/{case:?} ran ungoverned: {err1}"
    );
    assert_eq!(
        count_ignored_env_warnings(&err1),
        exp_warn,
        "{path:?}/{case:?} first wrapper stderr: {err1:?}"
    );
    if exp_warn == 1 {
        assert!(
            err1.contains(&h.config_path().display().to_string()),
            "{path:?}/{case:?} warning should name config path: {err1:?}"
        );
    }

    if let Some(old_pid) = predecessor_pid {
        until("predecessor server gone", || !alive(old_pid));
        assert_ne!(h.server_pid(), Some(old_pid), "{path:?}/{case:?}");
    }

    // Assert recorded server_start event matches effective config and source.
    until("new server_start event recorded", || {
        h.server_start_events().len() > prev_starts
    });
    let starts = h.server_start_events();
    let s = starts.last().unwrap();
    assert_eq!(s["sched"], exp_sched, "{path:?}/{case:?}: {s}");
    assert_eq!(s["feedback"], exp_feedback, "{path:?}/{case:?}: {s}");
    assert_eq!(s["idle_exit_s"], exp_idle, "{path:?}/{case:?}: {s}");
    assert_eq!(s["args_source"], exp_src, "{path:?}/{case:?}: {s}");

    // Assert live status --json agrees on sched and args_source.
    let snap = h.status_json();
    assert_eq!(snap["sched"], exp_sched, "{path:?}/{case:?}: {snap}");
    assert_eq!(snap["args_source"], exp_src, "{path:?}/{case:?}: {snap}");

    // Assert status-http binding matches effective config.
    if let Some(addr) = exp_http {
        until("status-http listening", || TcpStream::connect(addr).is_ok());
        let http = get_http_status(addr);
        assert_eq!(http["sched"], exp_sched, "{path:?}/{case:?}: {http}");
        assert_eq!(http["args_source"], exp_src, "{path:?}/{case:?}: {http}");
    }
    if let Some(ignored_addr) = exp_not_http {
        assert!(
            TcpStream::connect(ignored_addr).is_err(),
            "{path:?}/{case:?}: ignored NICELY_SERVE_ARGS status-http port {ignored_addr} must not listen"
        );
    }
    if exp_http.is_none() {
        let log = fs::read_to_string(h.dir.join("state/nicely/serve.log")).unwrap_or_default();
        assert!(
            !log.contains("status http"),
            "{path:?}/{case:?}: status-http should be off: {log}"
        );
    }

    // Wrapper call #2: server is already up; MUST NOT print any ignored-env warning.
    let mut c2 = h.cmd(&["--cpus", "1..4", "--", "sh", "-c", "echo ok2"]);
    if let Some(v) = env_var {
        c2.env("NICELY_SERVE_ARGS", v);
    }
    let out2 = c2.output().unwrap();
    ok(&out2);
    let err2 = String::from_utf8_lossy(&out2.stderr);
    assert_eq!(
        count_ignored_env_warnings(&err2),
        0,
        "{path:?}/{case:?} second wrapper call must never warn: {err2:?}"
    );
}

#[test]
fn first_start_matrix() {
    for case in [
        SourceCase::ConfigOnly,
        SourceCase::EnvOnly,
        SourceCase::BothEqual,
        SourceCase::BothDifferent,
        SourceCase::Neither,
    ] {
        run_matrix_cell(StartPath::FirstStart, case);
    }
}

#[test]
fn idle_exit_restart_matrix() {
    for case in [
        SourceCase::ConfigOnly,
        SourceCase::EnvOnly,
        SourceCase::BothEqual,
        SourceCase::BothDifferent,
        SourceCase::Neither,
    ] {
        run_matrix_cell(StartPath::IdleExit, case);
    }
}

#[test]
fn crash_restart_matrix() {
    for case in [
        SourceCase::ConfigOnly,
        SourceCase::EnvOnly,
        SourceCase::BothEqual,
        SourceCase::BothDifferent,
        SourceCase::Neither,
    ] {
        run_matrix_cell(StartPath::CrashRestart, case);
    }
}

#[test]
fn handoff_older_idle_server_matrix() {
    for case in [
        SourceCase::ConfigOnly,
        SourceCase::EnvOnly,
        SourceCase::BothEqual,
        SourceCase::BothDifferent,
        SourceCase::Neither,
    ] {
        run_matrix_cell(StartPath::HandoffOlderIdle, case);
    }
}

#[test]
fn ensure_precedence_and_once_per_start_warning() {
    for case in [
        SourceCase::ConfigOnly,
        SourceCase::EnvOnly,
        SourceCase::BothEqual,
        SourceCase::BothDifferent,
        SourceCase::Neither,
    ] {
        let h = Harness::new(&format!("ensure-{case:?}").to_lowercase());
        let cfg_http = free_loopback_addr();
        let env_http = free_loopback_addr();
        let cfg_args = format!("--sched easy --no-feedback --idle-exit 0 --status-http {cfg_http}");
        let env_same =
            format!("  --sched easy  --no-feedback  --idle-exit 0 --status-http {cfg_http} ");
        let env_diff =
            format!("--sched fifo --no-feedback --idle-exit 120 --status-http {env_http}");

        let (config_toml, env_var, exp_sched, exp_feedback, exp_idle, exp_http, exp_src, exp_warn) =
            match case {
                SourceCase::ConfigOnly => (
                    format!("serve = \"{cfg_args}\"\n"),
                    None,
                    "easy",
                    false,
                    0u64,
                    Some(cfg_http),
                    "config",
                    0usize,
                ),
                SourceCase::EnvOnly => (
                    "".into(),
                    Some(env_diff.as_str()),
                    "fifo",
                    false,
                    120,
                    Some(env_http),
                    "env_fallback",
                    0,
                ),
                SourceCase::BothEqual => (
                    format!("serve = \"{cfg_args}\"\n"),
                    Some(env_same.as_str()),
                    "easy",
                    false,
                    0,
                    Some(cfg_http),
                    "config",
                    0,
                ),
                SourceCase::BothDifferent => (
                    format!("serve = \"{cfg_args}\"\n"),
                    Some(env_diff.as_str()),
                    "easy",
                    false,
                    0,
                    Some(cfg_http),
                    "config",
                    1,
                ),
                SourceCase::Neither => ("".into(), None, "group", true, 600, None, "built_in", 0),
            };
        h.write_config(&config_toml);

        let mut c1 = h.cmd(&["ensure"]);
        if let Some(v) = env_var {
            c1.env("NICELY_SERVE_ARGS", v);
        }
        let out1 = c1.output().unwrap();
        ok(&out1);
        let err1 = String::from_utf8_lossy(&out1.stderr);
        assert_eq!(
            count_ignored_env_warnings(&err1),
            exp_warn,
            "{case:?}: {err1:?}"
        );

        until("ensure server_start", || {
            !h.server_start_events().is_empty()
        });
        let s = &h.server_start_events()[0];
        assert_eq!(s["sched"], exp_sched, "{case:?}: {s}");
        assert_eq!(s["feedback"], exp_feedback, "{case:?}: {s}");
        assert_eq!(s["idle_exit_s"], exp_idle, "{case:?}: {s}");
        assert_eq!(s["args_source"], exp_src, "{case:?}: {s}");
        if let Some(addr) = exp_http {
            until("ensure status-http", || TcpStream::connect(addr).is_ok());
            assert_eq!(get_http_status(addr)["args_source"], exp_src);
        }

        // Second `nicely ensure`: server already answers, zero warnings.
        let mut c2 = h.cmd(&["ensure"]);
        if let Some(v) = env_var {
            c2.env("NICELY_SERVE_ARGS", v);
        }
        let out2 = c2.output().unwrap();
        ok(&out2);
        let err2 = String::from_utf8_lossy(&out2.stderr);
        assert_eq!(count_ignored_env_warnings(&err2), 0, "{case:?}: {err2:?}");
    }
}

#[test]
fn concurrent_wrappers_warn_exactly_once_when_config_and_env_differ() {
    let h = Harness::new("race-warn");
    h.write_config("govern = true\nserve = \"--pool 3 --no-feedback\"\n");
    let kids: Vec<_> = (0..6)
        .map(|_| {
            h.cmd(&["--cpus", "1", "--", "true"])
                .env("NICELY_SERVE_ARGS", "--pool 2 --sched fifo")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let mut warnings = 0usize;
    for k in kids {
        let out = k.wait_with_output().unwrap();
        ok(&out);
        warnings += count_ignored_env_warnings(&String::from_utf8_lossy(&out.stderr));
    }
    assert_eq!(
        warnings, 1,
        "exactly one racing wrapper warns per server start"
    );
}

#[test]
fn direct_serve_defaults_to_group_feedback_and_records_explicit_argv() {
    let mut h = Harness::new("direct");
    h.spawn_direct_serve(Path::new(NICELY), &[], None);
    until("direct server_start", || {
        !h.server_start_events().is_empty()
    });
    let s = &h.server_start_events()[0];
    assert_eq!(s["sched"], "group", "{s}");
    assert_eq!(s["feedback"], true, "{s}");
    assert_eq!(s["idle_exit_s"], 600, "{s}");
    assert_eq!(s["args_source"], "explicit_argv", "{s}");
    assert_eq!(h.status_json()["args_source"], "explicit_argv");
}

#[test]
fn feedback_toggle_and_dependent_flags_contract() {
    let h = Harness::new("fb-flags");

    // Dependent flags fail when --no-feedback is active (including overriding an earlier --feedback).
    for bad in [
        &["serve", "--no-feedback", "--queue-aware-growth"][..],
        &["serve", "--no-feedback", "--baseline", "0.5"][..],
        &[
            "serve",
            "--feedback",
            "--no-feedback",
            "--queue-aware-growth",
        ][..],
        &["serve", "--feedback", "--no-feedback", "--baseline", "0.5"][..],
    ] {
        let out = h.cmd(bad).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(64),
            "{bad:?} must exit 64, got {:?}; stderr: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Dependent flags succeed by default (without --feedback) and when --feedback overrides --no-feedback.
    for (tag, args, exp_fb, exp_qag, exp_base) in [
        (
            "qag-default",
            &["--queue-aware-growth", "--baseline", "0.5"][..],
            true,
            Some(true),
            0.5,
        ),
        (
            "nofb-then-fb",
            &["--no-feedback", "--feedback", "--queue-aware-growth"][..],
            true,
            Some(true),
            0.0,
        ),
        (
            "fb-then-nofb",
            &["--feedback", "--no-feedback"][..],
            false,
            None,
            0.0,
        ),
    ] {
        let mut sub = Harness::new(tag);
        sub.spawn_direct_serve(Path::new(NICELY), args, None);
        until("server_start", || !sub.server_start_events().is_empty());
        let s = &sub.server_start_events()[0];
        assert_eq!(s["feedback"], exp_fb, "{tag}: {s}");
        assert_eq!(
            s.get("queue_aware_growth").and_then(|v| v.as_bool()),
            exp_qag,
            "{tag}: {s}"
        );
        assert_eq!(s["baseline"], exp_base, "{tag}: {s}");
        assert_eq!(s["args_source"], "explicit_argv", "{tag}: {s}");
    }
}

#[test]
fn top_shows_args_source_for_all_four_sources() {
    for (tag, setup, expected_label) in [
        ("top-cfg", "config", "args config"),
        ("top-env", "env", "args env fallback"),
        ("top-bi", "builtin", "args built-in"),
        ("top-argv", "argv", "args explicit argv"),
    ] {
        let mut h = Harness::new(tag);
        match setup {
            "config" => {
                h.write_config("govern = true\nserve = \"--pool 4 --no-feedback\"\n");
                ok(&h.cmd(&["ensure"]).output().unwrap());
            }
            "env" => {
                h.write_config("govern = true\n");
                ok(&h
                    .cmd(&["ensure"])
                    .env("NICELY_SERVE_ARGS", "--pool 4 --no-feedback")
                    .output()
                    .unwrap());
            }
            "builtin" => {
                h.write_config("govern = true\n");
                ok(&h.cmd(&["ensure"]).output().unwrap());
            }
            "argv" => {
                h.spawn_direct_serve(Path::new(NICELY), &["--pool", "4", "--no-feedback"], None);
            }
            _ => unreachable!(),
        }
        let out = h
            .cmd(&["top", "--once", "160x40"])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        ok(&out);
        let frame = String::from_utf8(out.stdout).unwrap();
        let first_line = frame.lines().next().unwrap_or("");
        assert!(
            first_line.contains(expected_label),
            "{tag}: expected {expected_label:?} in top title line:\n{first_line}\nfull:\n{frame}"
        );
    }
}
