//! `nicely ensure`, run by a supervisor every minute: a server answers on the socket afterwards,
//! started exactly as a wrapper starts one, and a running server is left alone.
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";

/// A runtime, state and config dir with no server in it. Kills every server a test started there.
struct Env {
    dir: PathBuf,
    /// A server this test started itself, not through `ensure`.
    server: Option<Child>,
}

impl Env {
    /// `serve` is the config file's `serve` line.
    fn new(tag: &str, serve: &str) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("nen-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("config/nicely")).unwrap();
        fs::write(
            dir.join("config/nicely/config.toml"),
            format!("serve = \"{serve}\"\n"),
        )
        .unwrap();
        Env { dir, server: None }
    }

    /// Governing is off (no NICELY, no `govern` in the config file): ensure starts a server anyway.
    fn nicely(&self, exe: &Path, args: &[&str]) -> Command {
        let mut c = Command::new(exe);
        c.args(args)
            .env_remove("NICELY")
            .env("XDG_CONFIG_HOME", self.dir.join("config"))
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("XDG_STATE_HOME", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env("NICELY_TEST_MACHINE", MACHINE)
            // No `mise which nicely` lookup of the user's own default nicely.
            .env("NICELY_TEST_MISE", self.dir.join("no-mise"))
            .env_remove("NICELY_SERVE_ARGS")
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_GROUP")
            .env_remove("NICELY_HANDOFF")
            .env_remove("NICELY_TEST_VERSION")
            .current_dir(&self.dir);
        c
    }

    fn ensure(&self) -> Output {
        self.nicely(Path::new(NICELY), &["ensure"])
            .output()
            .unwrap()
    }

    /// The pid of the server holding this socket's lock, if one started.
    fn server_pid(&self) -> Option<i32> {
        fs::read_to_string(self.dir.join("s.lock"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    fn status(&self) -> serde_json::Value {
        let out = self
            .nicely(Path::new(NICELY), &["status", "--json"])
            .output()
            .unwrap();
        serde_json::from_slice(&ok(&out)).unwrap()
    }

    fn identity(&self) -> Option<serde_json::Value> {
        serde_json::from_str(&fs::read_to_string(self.dir.join("s.identity.json")).ok()?).ok()
    }

    /// Rewrites one field of the running server's identity, as another version's would read,
    /// without the loaded image's id, so the binary it names is run unverified.
    fn pretend(&self, field: &str, value: &str) {
        let mut id = self.identity().unwrap();
        id[field] = value.into();
        let id = id.as_object_mut().unwrap();
        id.remove("exe_dev");
        id.remove("exe_ino");
        fs::write(
            self.dir.join("s.identity.json"),
            serde_json::to_string(id).unwrap(),
        )
        .unwrap();
    }

    /// Another copy of nicely: a different executable, as another version would be.
    fn other(&self) -> PathBuf {
        let other = self.dir.join("other-nicely");
        // Copied by `cp`, not fs::copy: our write descriptor would be inherited by other tests'
        // children forked meanwhile, and exec of the copy fails with ETXTBSY (Linux).
        assert!(
            Command::new("cp")
                .arg(NICELY)
                .arg(&other)
                .status()
                .unwrap()
                .success()
        );
        warm(Command::new(&other).arg("--version"));
        other
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        if let Some(mut s) = self.server.take() {
            let _ = s.kill();
            let _ = s.wait();
        }
        // A server ensure started is detached: stop it by its lock.
        if let Some(pid) = self.server_pid() {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn ok(out: &Output) -> Vec<u8> {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout.clone()
}

fn alive(pid: i32) -> bool {
    unsafe { libc::kill(pid, 0) == 0 }
}

fn until(what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(60), "timed out: {what}");
        sleep(Duration::from_millis(20));
    }
}

/// Writes an executable script at `path`, from a child process (see `Env::other`).
/// Runs a fixture executable once, untimed. macOS assesses every new executable on its first exec
/// (XProtect), one at a time across the host: with fresh copies and scripts under load, that
/// one-off wait reaches tens of seconds. Paying it here keeps it out of the deadlines a test gives
/// nicely.
fn warm(c: &mut Command) {
    assert!(c.stdout(Stdio::null()).status().unwrap().success());
}

/// Writes an executable script through `sh`, so this process never holds a write descriptor that
/// another test's fork could inherit (an exec of the script would fail with ETXTBSY, Linux), and
/// [`warm`]s it: a guard after the shebang makes that run exit at once.
fn script(path: &Path, body: &str) {
    let (shebang, rest) = body.split_once('\n').unwrap();
    let body = format!("{shebang}\n[ -n \"$ENSURE_TEST_WARM\" ] && exit 0\n{rest}");
    let mut c = Command::new("sh")
        .args(["-c", "cat > \"$1\" && chmod +x \"$1\"", "sh"])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    c.stdin.take().unwrap().write_all(body.as_bytes()).unwrap();
    assert!(c.wait().unwrap().success());
    warm(Command::new(path).env("ENSURE_TEST_WARM", "1"));
}

#[test]
fn ensure_starts_the_configured_server_once_and_then_leaves_it_alone() {
    let e = Env::new("start", "--pool 3");
    let out = e.ensure();
    let said = String::from_utf8_lossy(&ok(&out)).into_owned();
    assert!(
        said.contains(&*e.dir.join("s").display().to_string()),
        "names the socket: {said}"
    );
    let pid = e.server_pid().expect("a server holds the socket");
    assert!(alive(pid), "the server exited with ensure");
    // Started with the config file's `serve` arguments.
    assert_eq!(e.status()["cpus_pool"], 3);

    let again = e.ensure();
    let said = String::from_utf8_lossy(&ok(&again)).into_owned();
    assert!(
        said.contains(&*e.dir.join("s").display().to_string()),
        "names the socket: {said}"
    );
    assert_eq!(e.server_pid(), Some(pid), "the same server");
    assert!(alive(pid));
}

#[test]
fn ensure_neither_retires_nor_runs_another_binarys_older_server() {
    let mut e = Env::new("older", "--pool 3");
    let other = e.other();
    let mut serve = e.nicely(&other, &["serve", "--pool", "2", "--idle-exit", "0"]);
    e.server = Some(serve.stderr(Stdio::null()).spawn().unwrap());
    until("the other server listens with an identity", || {
        e.identity().is_some() && e.dir.join("s").exists()
    });
    // An older version, and its binary says so if anything runs it.
    let ran = e.dir.join("server-binary-ran");
    let fake = e.dir.join("fake-server-binary");
    script(&fake, &format!("#!/bin/sh\ntouch \"{}\"\n", ran.display()));
    e.pretend("exe", &fake.display().to_string());
    e.pretend("version", "0.2.0");

    ok(&e.ensure());
    assert!(!ran.exists(), "ensure ran the server's binary");
    let server = e.server.as_mut().unwrap();
    assert!(
        server.try_wait().unwrap().is_none(),
        "ensure retired the older server"
    );
    let pid = server.id() as i32;
    assert_eq!(e.server_pid(), Some(pid));
}

#[test]
fn ensure_prefers_a_newer_default_nicely() {
    let e = Env::new("default", "--pool 3");
    let other = e.other();
    let home = e.dir.join("home");
    fs::create_dir_all(&home).unwrap();
    // The newer default: the other copy, without this test's version override.
    let cand = e.dir.join("cand-default");
    script(
        &cand,
        &format!(
            "#!/bin/sh\nunset NICELY_TEST_VERSION\nexec \"{}\" \"$@\"\n",
            other.display()
        ),
    );
    let mise = e.dir.join("fake-mise");
    script(&mise, &format!("#!/bin/sh\necho \"{}\"\n", cand.display()));
    let out = e
        .nicely(Path::new(NICELY), &["ensure"])
        .env("HOME", &home)
        .env("NICELY_TEST_VERSION", "0.0.1")
        .env("NICELY_TEST_MISE", &mise)
        .env("NICELY_TEST_DEADLINE_MS", "15000")
        .output()
        .unwrap();
    ok(&out);
    let id = e.identity().expect("server identity");
    assert_eq!(
        id["exe"],
        other.canonicalize().unwrap().display().to_string(),
        "the default binary serves"
    );
}

#[test]
fn ensure_fails_loudly_when_no_server_can_start() {
    let e = Env::new("fail", "--pool 3");
    // The socket's directory doesn't exist, so neither a lock nor a server can be made there.
    let sock = e.dir.join("missing/s");
    let out = e
        .nicely(Path::new(NICELY), &["ensure"])
        .env("NICELY_SOCK", &sock)
        .output()
        .unwrap();
    assert!(!out.status.success(), "{out:?}");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains(&*sock.display().to_string()),
        "names the socket: {err}"
    );

    // A server that exits at once (bad arguments in the config file) is a failure too.
    let bad = Env::new("bad", "--no-such-flag");
    let out = bad.ensure();
    assert!(!out.status.success(), "{out:?}");
    assert_eq!(bad.server_pid(), None, "no server holds the socket");
}

/// The status address of the server that printed the `nth` (from 1) `nicely: serving` line in its
/// log. The server binds `127.0.0.1:0` itself: a port picked by the test and released could be
/// taken before the server binds it. Stderr is unbuffered, so only a line with its newline is
/// complete.
fn served_status_addr(e: &Env, nth: usize) -> SocketAddr {
    let mut lines = vec![];
    until("the server serves", || {
        lines = fs::read_to_string(e.dir.join("nicely/serve.log"))
            .unwrap_or_default()
            .split_inclusive('\n')
            .filter(|l| l.starts_with("nicely: serving ") && l.ends_with('\n'))
            .map(str::to_string)
            .collect();
        lines.len() >= nth
    });
    let line = &lines[nth - 1];
    let url = line
        .split_once("status http http://")
        .unwrap_or_else(|| panic!("the server serves without HTTP status: {line}"))
        .1;
    url.split_once('/').unwrap().0.parse().unwrap()
}

/// `GET /v1/status`: its status line and body.
fn get_status(addr: SocketAddr) -> (String, String) {
    let mut s = TcpStream::connect(addr).expect("connect to status http");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"GET /v1/status HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let (head, body) = resp.split_once("\r\n\r\n").expect("http header/body split");
    (head.lines().next().unwrap_or_default().into(), body.into())
}

#[test]
fn a_supervisor_running_ensure_keeps_the_status_endpoint_up_across_a_crash() {
    let e = Env::new("e2e", "--pool 2 --idle-exit 0 --status-http 127.0.0.1:0");

    ok(&e.ensure());
    let first = e.server_pid().unwrap();
    let addr = served_status_addr(&e, 1);
    let (line, body) = get_status(addr);
    assert!(line.contains(" 200 "), "{line}");
    let snap: serde_json::Value = serde_json::from_str(&body).expect("status json");
    assert_eq!(snap["cpus_pool"], 2);

    // The server crashes; the supervisor's next run starts another.
    unsafe { libc::kill(first, libc::SIGKILL) };
    until("the server is gone", || !alive(first));
    ok(&e.ensure());
    let second = e.server_pid().unwrap();
    assert_ne!(second, first);
    let addr = served_status_addr(&e, 2);
    let (line, body) = get_status(addr);
    assert!(line.contains(" 200 "), "{line}");
    serde_json::from_str::<serde_json::Value>(&body).expect("status json");
}
