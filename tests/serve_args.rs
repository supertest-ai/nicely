//! End-to-end contract for host-owned server arguments, built-in `--sched group --feedback`
//! defaults, `--no-feedback`, `server_start` / `status` / `top` `args_source`, and once-per-start
//! ignored-env warning across all four start paths (`first_start`, `idle_exit`, `crash_restart`,
//! `handoff_older_idle_server`) and `nicely ensure`.
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
const MACHINE: &str = "cpus=8,mem_avail=16000";
const GUARD: Duration = Duration::from_secs(30);

static COUNTER: AtomicUsize = AtomicUsize::new(0);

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

    /// The last `nicely: serving` line in serve.log, once there is one. A server prints it once
    /// its listeners accept connections. Stderr is unbuffered, so only a line with its newline is
    /// complete.
    fn serving_line(&self) -> String {
        let mut line = None;
        until("a server's serving line in serve.log", || {
            line = fs::read_to_string(self.dir.join("state/nicely/serve.log"))
                .unwrap_or_default()
                .split_inclusive('\n')
                .rfind(|l| l.starts_with("nicely: serving ") && l.ends_with('\n'))
                .map(|l| l.trim_end().to_string());
            line.is_some()
        });
        line.unwrap()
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

const ALL_CASES: [SourceCase; 5] = [
    SourceCase::ConfigOnly,
    SourceCase::EnvOnly,
    SourceCase::BothEqual,
    SourceCase::BothDifferent,
    SourceCase::Neither,
];

/// What a server started under `case` must run with, and what `nicely` must print.
struct CaseSpec {
    /// The `serve = ...` line for `config.toml`, empty when config has none.
    serve_toml: String,
    env_var: Option<String>,
    exp_sched: &'static str,
    exp_feedback: bool,
    exp_idle: u64,
    /// The arguments the server must run with, whitespace normalised; `None` for the built-ins.
    exp_args: Option<&'static str>,
    exp_http: bool,
    exp_src: &'static str,
    exp_warn: usize,
}

/// The servers bind status port `127.0.0.1:0` themselves: a port picked here and released could
/// be taken before a server binds it. A test reads the bound address from the serving line.
fn spec(case: SourceCase) -> CaseSpec {
    const CFG_ARGS: &str = "--sched easy --no-feedback --idle-exit 0 --status-http 127.0.0.1:0";
    let serve_cfg = format!("serve = \"{CFG_ARGS}\"\n");
    let env_same_ws =
        "  --sched   easy\t--no-feedback  --idle-exit 0 --status-http 127.0.0.1:0  ".to_string();
    const ENV_DIFF: &str = "--sched fifo --no-feedback --idle-exit 120 --status-http 127.0.0.1:0";
    let from_cfg = |serve_toml: String, env_var: Option<String>, exp_warn| CaseSpec {
        serve_toml,
        env_var,
        exp_sched: "easy",
        exp_feedback: false,
        exp_idle: 0,
        exp_args: Some(CFG_ARGS),
        exp_http: true,
        exp_src: "config",
        exp_warn,
    };
    match case {
        SourceCase::ConfigOnly => from_cfg(serve_cfg, None, 0),
        SourceCase::BothEqual => from_cfg(serve_cfg, Some(env_same_ws), 0),
        SourceCase::BothDifferent => from_cfg(serve_cfg, Some(ENV_DIFF.to_string()), 1),
        SourceCase::EnvOnly => CaseSpec {
            serve_toml: String::new(),
            env_var: Some(ENV_DIFF.to_string()),
            exp_sched: "fifo",
            exp_feedback: false,
            exp_idle: 120,
            exp_args: Some(ENV_DIFF),
            exp_http: true,
            exp_src: "env_fallback",
            exp_warn: 0,
        },
        SourceCase::Neither => CaseSpec {
            serve_toml: String::new(),
            env_var: None,
            exp_sched: "group",
            exp_feedback: true,
            exp_idle: 600,
            exp_args: None,
            exp_http: false,
            exp_src: "built_in",
            exp_warn: 0,
        },
    }
}

/// The status address in a serving line.
fn served_status_addr(serving: &str) -> SocketAddr {
    let url = serving
        .split_once("status http http://")
        .unwrap_or_else(|| panic!("the server serves without HTTP status: {serving}"))
        .1;
    url.split_once('/').unwrap().0.parse().unwrap()
}

/// A process's environment as text: `/proc` on Linux, `ps -E` (own processes) on macOS.
fn server_env(pid: i32) -> String {
    if cfg!(target_os = "linux") {
        return String::from_utf8_lossy(&fs::read(format!("/proc/{pid}/environ")).unwrap()).into();
    }
    let ps = ["-E", "-ww", "-o", "command=", "-p", &pid.to_string()];
    String::from_utf8_lossy(&Command::new("ps").args(ps).output().unwrap().stdout).into()
}

fn run_matrix_cell(path: StartPath, case: SourceCase) {
    let tag = format!("{path:?}-{case:?}").to_lowercase();
    let mut h = Harness::new(&tag);

    let CaseSpec {
        serve_toml,
        env_var,
        exp_sched,
        exp_feedback,
        exp_idle,
        exp_args,
        exp_http,
        exp_src,
        exp_warn,
    } = spec(case);
    let config_toml = format!("govern = true\n{serve_toml}");
    let env_var = env_var.as_deref();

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
    c1.env("SESSION_TOKEN", "starter-secret");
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
    // The autostarted server outlives its starter, the client process that started it. So the
    // server must not inherit the starter's secrets, but it must still inherit the starter's HOME.
    let env = server_env(h.server_pid().unwrap());
    let names: Vec<_> = env
        .split([' ', '\0'])
        .filter_map(|w| w.split_once('='))
        .map(|(k, _)| k)
        .collect();
    assert!(
        !names.contains(&"SESSION_TOKEN") && names.contains(&"HOME"),
        "{path:?}/{case:?}: server environment names {names:?}"
    );

    // The new server names its args and their source in one stderr line (serve.log). The
    // predecessors here log elsewhere, so the line is the new server's.
    let serving = h.serving_line();
    assert!(
        serving.contains(&format!("sched {exp_sched},"))
            && serving.ends_with(&format!(" from {exp_src})")),
        "{path:?}/{case:?}: {serving}"
    );
    if let Some(args) = exp_args {
        assert!(
            serving.contains(&format!("args \"{args}\"")),
            "{path:?}/{case:?}: {serving}"
        );
    }

    // Assert live status --json agrees on sched and args_source.
    let snap = h.status_json();
    assert_eq!(snap["sched"], exp_sched, "{path:?}/{case:?}: {snap}");
    assert_eq!(snap["args_source"], exp_src, "{path:?}/{case:?}: {snap}");

    // Assert status-http binding matches effective config.
    if exp_http {
        let http = get_http_status(served_status_addr(&serving));
        assert_eq!(http["sched"], exp_sched, "{path:?}/{case:?}: {http}");
        assert_eq!(http["args_source"], exp_src, "{path:?}/{case:?}: {http}");
    } else {
        assert!(
            !serving.contains("status http"),
            "{path:?}/{case:?}: status-http should be off: {serving}"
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
    for case in ALL_CASES {
        run_matrix_cell(StartPath::FirstStart, case);
    }
}

/// Precedence itself is pinned in `config.rs`; each restart path need only show it resolves the
/// args afresh, so it runs the case where config and env differ (config wins, one warning).
#[test]
fn every_restart_path_resolves_serve_args_afresh() {
    for path in [
        StartPath::IdleExit,
        StartPath::CrashRestart,
        StartPath::HandoffOlderIdle,
    ] {
        run_matrix_cell(path, SourceCase::BothDifferent);
    }
}

#[test]
fn ensure_precedence_and_once_per_start_warning() {
    for case in ALL_CASES {
        let h = Harness::new(&format!("ensure-{case:?}").to_lowercase());
        let CaseSpec {
            serve_toml,
            env_var,
            exp_sched,
            exp_feedback,
            exp_idle,
            exp_http,
            exp_src,
            exp_warn,
            ..
        } = spec(case);
        let env_var = env_var.as_deref();
        h.write_config(&serve_toml);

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
        if exp_http {
            let addr = served_status_addr(&h.serving_line());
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
        &[
            "serve",
            "--feedback",
            "--no-feedback",
            "--queue-aware-growth",
        ][..],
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
            &["--queue-aware-growth"][..],
            true,
            Some(true),
            0.0,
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
