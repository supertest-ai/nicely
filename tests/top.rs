//! End-to-end tests of `nicely top` against a real `nicely serve`: `NICELY_TEST_TOP=WxH` (test-only)
//! draws one frame as text at that size, without a terminal. The frame is the second snapshot, so
//! the recent events sent after the first are in it (about a second per frame).
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

#[path = "support/reap.rs"]
mod reap;

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine the server runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";
/// Only a hang guard: nothing here depends on how long anything takes.
const GUARD: Duration = Duration::from_secs(30);

struct Env {
    dir: PathBuf,
    server: Child,
    tasks: Vec<Child>,
    reaper: reap::Reaper,
}

impl Env {
    /// A server with its own socket and runtime dir. Short paths: macOS sockets max out at 104 bytes.
    fn new(tag: &str, serve_args: &[&str]) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("lt-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let reaper = reap::Reaper::new();
        let server = reaper
            .adopt(&mut Command::new(NICELY))
            .args(["serve", "--no-feedback"])
            .args(serve_args)
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .env("NICELY_LOG", dir.join("server.jsonl"))
            .env("NICELY_TEST_MACHINE", MACHINE)
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let e = Env {
            dir,
            server,
            tasks: vec![],
            reaper,
        };
        until("the server's socket", || e.dir.join("s").exists());
        // Runs until the test's dir is gone (the test ended).
        fs::write(
            e.dir.join("hold"),
            "#!/bin/sh\nd=$(dirname \"$0\")\nwhile [ -e \"$d/hold\" ]; do sleep 0.02; done\n",
        )
        .unwrap();
        Command::new("chmod")
            .args(["755", "hold"])
            .current_dir(&e.dir)
            .status()
            .unwrap();
        e
    }

    fn nicely(&self, args: &[&str]) -> Command {
        let mut c = Command::new(NICELY);
        c.args(args)
            .env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env("XDG_STATE_HOME", &self.dir)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_CLASS")
            .env_remove("NICELY_GROUP")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .current_dir(&self.dir);
        self.reaper.adopt(&mut c);
        c
    }

    /// A held task labelled `task` in run `run`, asking for `cpus` CPUs.
    fn task(&mut self, run: &str, task: &str, cpus: &str) {
        let hold = self.dir.join("hold").display().to_string();
        let c = self
            .nicely(&["--cpus", cpus, "--mem", "300M", "--", &hold])
            .env("MOON_TARGET", task)
            .env("NICELY_LABEL", run)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.tasks.push(c);
    }

    fn status(&self) -> serde_json::Value {
        let out = self.nicely(&["status", "--json"]).output().unwrap();
        serde_json::from_slice(&out.stdout).unwrap_or_default()
    }

    /// `nicely top` drawn once at `w`x`h`.
    fn top(&self, w: u16, h: u16) -> String {
        let out = self
            .nicely(&["top"])
            .env("NICELY_TEST_TOP", format!("{w}x{h}"))
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.dir.join("hold"));
        for t in &mut self.tasks {
            let _ = t.kill();
            let _ = t.wait();
        }
        let _ = self.server.kill();
        let _ = self.server.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn until(what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < GUARD, "hang guard: never {what}");
        sleep(Duration::from_millis(20));
    }
}

fn len(v: &serde_json::Value) -> usize {
    v.as_array().map_or(0, Vec::len)
}

#[test]
fn top_shows_the_live_server() {
    let mut e = Env::new(
        "sizes",
        &[
            "--pool",
            "4",
            "--mem-budget",
            "4000",
            "--reserve",
            "0",
            "--sched",
            "group",
        ],
    );
    e.task("feat/login", "web:e2e", "3");
    until("web:e2e running", || len(&e.status()["running"]) == 1);
    e.task("feat/login", "api:test", "2");
    until("api:test queued", || len(&e.status()["queue"]) == 1);

    // Layout at every size is pinned in src/top.rs; here one size against a live server.
    let s = e.top(80, 24);
    assert!(s.lines().count() <= 24, "{s}");
    for want in ["CPU", "3/4", "0.3/4.0G", "web:e2e", "api:test", "cpu"] {
        assert!(s.contains(want), "{want:?} missing from\n{s}");
    }
    assert!(!s.contains('?'), "an unknown shows as ?\n{s}");
    let s = e.top(120, 40);
    for want in [
        "Runs",
        "feat/login",
        "Running 1",
        "Queue 1",
        "Events",
        "queued",
        "grant",
    ] {
        assert!(s.contains(want), "{want:?} missing from\n{s}");
    }

    // Initial layout overrides via NICELY_TEST_TOP work end-to-end against a real server.
    let hidden = e
        .nicely(&["top"])
        .env("NICELY_TEST_TOP", "160x40,events=hidden")
        .output()
        .unwrap();
    assert!(hidden.status.success());
    let hidden = String::from_utf8(hidden.stdout).unwrap();
    assert!(
        !hidden.lines().skip(3).any(|l| l.contains("Events")),
        "events=hidden should omit Events pane:\n{hidden}"
    );
    assert!(hidden.contains("web:e2e"), "{hidden}");

    let zoomed = e
        .nicely(&["top"])
        .env("NICELY_TEST_TOP", "80x24,zoom=queue")
        .output()
        .unwrap();
    assert!(zoomed.status.success());
    let zoomed = String::from_utf8(zoomed.stdout).unwrap();
    assert!(zoomed.contains("api:test"), "{zoomed}");
    assert!(
        !zoomed.lines().skip(3).any(|l| l.contains("Running")),
        "zoom=queue should omit Running pane:\n{zoomed}"
    );
}

#[test]
fn top_without_a_server_says_so() {
    let dir = PathBuf::from("/tmp").join(format!("lt-none-{}", std::process::id()));
    let out = Command::new(NICELY)
        .arg("top")
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", &dir)
        .env("NICELY_TEST_TOP", "80x24")
        .output()
        .unwrap();
    let s = String::from_utf8_lossy(&out.stdout);
    assert!(!out.status.success(), "{s}");
    assert!(
        s.contains(&format!(
            "no nicely server at {}",
            Path::new(&dir).join("s").display()
        )),
        "{s}"
    );
}

#[test]
fn top_without_tty_exits_2_without_panicking() {
    let dir = PathBuf::from("/tmp").join(format!("lt-notty-{}", std::process::id()));
    let out = Command::new(NICELY)
        .arg("top")
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env_remove("NICELY_TEST_TOP")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        out.status.code(),
        Some(2),
        "stderr: {err}\nstdout: {stdout}"
    );
    assert!(
        err.contains("--once") && err.contains("terminal"),
        "expected helpful terminal message on stderr, got: {err}"
    );
    assert!(
        !err.contains("panicked"),
        "must not panic without a tty: {err}"
    );
    assert_eq!(err.lines().count(), 1, "expected one-line error: {err}");
    assert!(stdout.is_empty(), "expected empty stdout, got: {stdout}");
}

#[test]
fn top_once_renders_live_server_and_respects_size() {
    let mut e = Env::new(
        "once",
        &[
            "--pool",
            "4",
            "--mem-budget",
            "4000",
            "--reserve",
            "0",
            "--sched",
            "group",
        ],
    );
    e.task("feat/once", "web:e2e", "2");
    until("web:e2e running", || len(&e.status()["running"]) == 1);

    // Default size (no tty -> 160x40).
    let out = e
        .nicely(&["top", "--once"])
        .env_remove("NICELY_TEST_TOP")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "stderr: {stderr}\n{stdout}");
    assert!(stdout.contains("web:e2e"), "task missing:\n{stdout}");
    assert!(stdout.contains("CPU"), "header missing:\n{stdout}");
    assert!(
        stdout.lines().count() <= 40,
        "default --once should fit within 40 rows:\n{stdout}"
    );
    assert!(
        stdout.lines().any(|l| l.chars().count() > 80),
        "default --once without a tty should use wide 160-col layout:\n{stdout}"
    );

    // Explicit `--once 80x24` and `--once=80x24` respect the requested size.
    for args in [
        &["top", "--once", "80x24"][..],
        &["top", "--once=80x24"][..],
    ] {
        let out = e
            .nicely(args)
            .env_remove("NICELY_TEST_TOP")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        let stdout = String::from_utf8(out.stdout).unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(
            out.status.code(),
            Some(0),
            "{args:?} stderr: {stderr}\n{stdout}"
        );
        assert!(
            stdout.contains("web:e2e"),
            "{args:?} task missing:\n{stdout}"
        );
        assert!(
            stdout.lines().count() <= 24,
            "{args:?} exceeded 24 rows ({}):\n{stdout}",
            stdout.lines().count()
        );
        assert!(
            stdout.lines().all(|l| l.chars().count() <= 80),
            "{args:?} exceeded 80 columns:\n{stdout}"
        );
    }
}

#[test]
fn top_once_without_server_exits_1() {
    let dir = PathBuf::from("/tmp").join(format!("lt-once-none-{}", std::process::id()));
    let out = Command::new(NICELY)
        .args(["top", "--once"])
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env_remove("NICELY_TEST_TOP")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}\n{stdout}");
    assert!(
        stdout.contains(&format!("no nicely server at {}", dir.join("s").display())),
        "{stdout}"
    );
}

#[test]
fn top_bad_size_and_unknown_args_exit_2() {
    let dir = PathBuf::from("/tmp").join(format!("lt-bad-{}", std::process::id()));
    for args in [
        &["top", "--once", "bogus"][..],
        &["top", "--once", "0x24"][..],
        &["top", "--once", "80x0"][..],
        &["top", "--once="][..],
        &["top", "--once=80x24x1"][..],
        &["top", "--unknown"][..],
        &["top", "extra"][..],
        &["top", "--"][..],
    ] {
        let out = Command::new(NICELY)
            .args(args)
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env_remove("NICELY_TEST_TOP")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?} should exit 2, got {:?}; stderr: {err}",
            out.status.code()
        );
        assert!(!err.trim().is_empty(), "{args:?} printed no stderr");
        assert!(!err.contains("panicked"), "{args:?} panicked: {err}");
    }
}
