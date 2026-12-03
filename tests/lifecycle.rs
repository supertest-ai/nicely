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

struct Env {
    dir: PathBuf,
    server: Child,
}

impl Env {
    fn new(tag: &str, serve_args: &[&str]) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("nl-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let server = Command::new(NICELY)
            .arg("serve")
            .args(serve_args)
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .stderr(Stdio::null())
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
        let _ = fs::remove_dir_all(&self.dir);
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
