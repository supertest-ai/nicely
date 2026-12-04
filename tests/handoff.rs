//! Several versions on one machine: a wrapper hands its request to the running server's own binary,
//! a newer wrapper replaces an idle older server, and a busy one is never restarted.
use std::fs;
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";

struct Env {
    dir: PathBuf,
    /// Another copy of nicely: a different executable, as another version would be.
    other: PathBuf,
    server: Option<Child>,
}

impl Env {
    fn new(tag: &str) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("nh-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("other")).unwrap();
        let other = dir.join("other/nicely");
        // Copied by `cp`, not fs::copy: our write descriptor would be inherited by other tests' children
        // forked meanwhile, and exec of the copy fails with ETXTBSY (Linux) until they exec.
        assert!(
            Command::new("cp")
                .arg(NICELY)
                .arg(&other)
                .status()
                .unwrap()
                .success()
        );
        Env {
            dir,
            other,
            server: None,
        }
    }

    /// Starts the server from `exe`, and waits for its identity.
    fn serve(&mut self, exe: &Path) {
        let mut c = Command::new(exe);
        c.args(["serve", "--pool", "2"]).stderr(Stdio::null());
        self.env(&mut c);
        self.server = Some(c.spawn().unwrap());
        until("the server", || self.up());
    }

    /// A server has written its identity and listens (in that order).
    fn up(&self) -> bool {
        self.identity().is_some() && UnixStream::connect(self.dir.join("s")).is_ok()
    }

    fn env(&self, c: &mut Command) {
        // Nothing inherited from the shell running the tests (NICELY_VERBOSE, NICELY_TEST_*, ...).
        for (k, _) in std::env::vars_os() {
            if k.to_str()
                .is_some_and(|k| k.starts_with("NICELY") || k.starts_with("MISE_"))
            {
                c.env_remove(k);
            }
        }
        c.env("NICELY", "1")
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("XDG_STATE_HOME", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_GROUP")
            .env_remove("NICELY_HANDOFF")
            .env_remove("NICELY_SERVE_ARGS")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .current_dir(&self.dir);
    }

    fn nicely(&self, exe: &Path, args: &[&str]) -> Command {
        let mut c = Command::new(exe);
        c.args(args);
        self.env(&mut c);
        c
    }

    fn identity(&self) -> Option<serde_json::Value> {
        serde_json::from_str(&fs::read_to_string(self.dir.join("nicely/server.json")).ok()?).ok()
    }

    /// Rewrites one field of the running server's identity, as another version's would read.
    fn pretend(&self, field: &str, value: &str) {
        let mut id = self.identity().unwrap();
        id[field] = value.into();
        fs::write(self.dir.join("nicely/server.json"), id.to_string()).unwrap();
    }

    fn server_pid(&self) -> i32 {
        self.server.as_ref().unwrap().id() as i32
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        if let Some(mut s) = self.server.take() {
            let _ = s.kill();
            let _ = s.wait();
        }
        // A server a wrapper started is detached: stop it by its identity.
        if let Some(pid) = self.identity().and_then(|id| id["pid"].as_i64()) {
            unsafe { libc::kill(pid as i32, libc::SIGTERM) };
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn until(what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(60), "timed out: {what}");
        sleep(Duration::from_millis(20));
    }
}

fn canonical(p: &Path) -> String {
    p.canonicalize().unwrap().display().to_string()
}

fn alive(pid: i32) -> bool {
    unsafe { libc::kill(pid, 0) == 0 }
}

fn ok(out: &Output) -> String {
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// A command that prints its arguments and its parent's (the wrapper's) command line.
const SHOW: &[&str] = &[
    "sh",
    "-c",
    "printf '%s|' \"$@\" \"${NICELY_HANDOFF-unset}\"; echo; ps -o args= -p $PPID",
    "x",
    "a b",
    "",
    "{cpus}",
];

fn show(e: &Env, exe: &Path) -> Command {
    let mut args = vec!["--cpus", "1..2", "--"];
    args.extend(SHOW);
    e.nicely(exe, &args)
}

#[test]
fn a_wrapper_hands_its_request_to_the_servers_own_binary() {
    let mut e = Env::new("to");
    let other = e.other.clone();
    e.serve(&other);
    let out = ok(&show(&e, Path::new(NICELY)).output().unwrap());
    let (args, parent) = out.split_once('\n').unwrap();
    // The same arguments, spaces and empty ones included; the marker isn't left for the command.
    assert_eq!(args, "a b||2|unset|", "{out}");
    assert!(
        parent.contains(&*other.display().to_string()) && parent.contains("a b"),
        "the server's binary ran the wrapper with our arguments: {out}"
    );
}

#[test]
fn a_wrapper_already_handed_off_never_hands_off_again() {
    let mut e = Env::new("loop");
    let other = e.other.clone();
    e.serve(&other);
    e.pretend("exe", "/nonexistent/nicely");
    let out = show(&e, Path::new(NICELY))
        .env("NICELY_HANDOFF", "1")
        .output()
        .unwrap();
    assert!(ok(&out).starts_with("a b||2|unset|"));
}

#[test]
fn a_missing_server_binary_is_a_loud_error_not_an_ungoverned_run() {
    let mut e = Env::new("missing");
    let other = e.other.clone();
    e.serve(&other);
    e.pretend("exe", "/nonexistent/nicely");
    let out = e
        .nicely(Path::new(NICELY), &["--", "touch", "ran"])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(!e.dir.join("ran").exists(), "the command must not run");
    assert!(
        err.contains("/nonexistent/nicely") && err.contains(&e.server_pid().to_string()),
        "names the binary and the server: {err}"
    );
}

#[test]
fn a_newer_wrapper_replaces_an_idle_older_server() {
    let mut e = Env::new("idle");
    let other = e.other.clone();
    e.serve(&other);
    e.pretend("version", "0.0.1");
    let old = e.server.take().unwrap();
    let old_pid = old.id() as i32;
    // Reap it when it exits, as init would for a detached server.
    std::thread::spawn(move || {
        let mut old = old;
        old.wait()
    });
    let out = show(&e, Path::new(NICELY)).output().unwrap();
    assert!(ok(&out).starts_with("a b||2|unset|"), "it ran governed");
    until("the old server is gone", || !alive(old_pid));
    let id = e.identity().expect("a new server");
    assert_ne!(id["pid"], old_pid);
    assert_eq!(id["exe"], canonical(Path::new(NICELY)));
    assert_eq!(id["version"], env!("CARGO_PKG_VERSION"));
}

#[test]
fn a_busy_older_server_is_handed_off_to_not_restarted() {
    let mut e = Env::new("busy");
    let other = e.other.clone();
    e.serve(&other);
    let hold = e
        .nicely(
            &other,
            &[
                "--cpus",
                "1",
                "--",
                "sh",
                "-c",
                // It ends when `running` goes, so also when a failed test removes its directory.
                "touch running; while [ -e running ]; do sleep 0.02; done",
            ],
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    until("the holder runs", || e.dir.join("running").exists());
    e.pretend("version", "0.0.1");
    let pid = e.server_pid();

    let out = ok(&show(&e, Path::new(NICELY)).output().unwrap());
    assert!(out.starts_with("a b||1|unset|"), "{out}");
    assert!(out.contains(&*other.display().to_string()), "{out}");
    assert!(
        e.server.as_mut().unwrap().try_wait().unwrap().is_none(),
        "a busy server stays"
    );
    assert_eq!(e.identity().unwrap()["pid"], pid);

    fs::remove_file(e.dir.join("running")).unwrap();
    assert!(hold.wait_with_output().unwrap().status.success());
}

#[test]
fn a_stale_identity_is_ignored() {
    let e = Env::new("stale");
    let mut gone = Command::new("true").spawn().unwrap();
    gone.wait().unwrap();
    fs::create_dir_all(e.dir.join("nicely")).unwrap();
    let stale = serde_json::json!({
        "pid": gone.id(), "version": "0.0.1", "protocol": 1,
        "exe": "/nonexistent/nicely", "sock": e.dir.join("s").display().to_string(),
    });
    fs::write(e.dir.join("nicely/server.json"), stale.to_string()).unwrap();
    let out = show(&e, Path::new(NICELY)).output().unwrap();
    assert!(ok(&out).starts_with("a b||2|unset|"), "it ran governed");
    let id = e.identity().expect("a server it started");
    assert_ne!(id["pid"], gone.id());
    assert_eq!(id["exe"], canonical(Path::new(NICELY)));
}

/// Writes an executable script at `path`, from a child process: a write descriptor held here would
/// be inherited by other tests' forks, and exec of the script would fail with ETXTBSY (Linux).
fn script(path: &Path, body: &str) {
    let mut c = Command::new("sh")
        .args(["-c", "cat > \"$1\" && chmod +x \"$1\"", "sh"])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    std::io::Write::write_all(&mut c.stdin.take().unwrap(), body.as_bytes()).unwrap();
    assert!(c.wait().unwrap().success());
}

#[test]
fn status_and_top_are_answered_by_the_servers_own_binary() {
    let mut e = Env::new("status");
    let other = e.other.clone();
    e.serve(&other);
    // The server's binary, as another version would be: it says it ran, with what.
    let fake = e.dir.join("other/fake");
    script(
        &fake,
        "#!/bin/sh\nprintf 'server binary:'; printf ' %s' \"$@\" \"${NICELY_HANDOFF-unset}\"; echo\n",
    );
    e.pretend("exe", &fake.display().to_string());
    for args in [
        &["status"][..],
        &["status", "--json"],
        &["status", "--brief"],
        &["top"],
    ] {
        let out = ok(&e.nicely(Path::new(NICELY), args).output().unwrap());
        assert_eq!(out, format!("server binary: {} 1", args.join(" ")));
    }
}

#[test]
fn status_handed_off_answers_itself_and_a_missing_server_binary_is_named() {
    let mut e = Env::new("status-missing");
    let other = e.other.clone();
    e.serve(&other);
    e.pretend("exe", "/nonexistent/nicely");
    let out = ok(&e
        .nicely(Path::new(NICELY), &["status", "--json"])
        .env("NICELY_HANDOFF", "1")
        .output()
        .unwrap());
    assert!(out.contains("\"schema\""), "{out}");
    let out = e.nicely(Path::new(NICELY), &["status"]).output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(
        err.contains("/nonexistent/nicely") && err.contains(&e.server_pid().to_string()),
        "names the binary and the server: {err}"
    );
}

/// The copy as a version of its own (test-only, debug builds): it reports and serves as `v`.
fn as_version(e: &Env, c: &mut Command, v: &str) {
    c.env(
        "NICELY_TEST_VERSION",
        format!("{}={v}", canonical(&e.other)),
    );
}

#[test]
fn an_older_client_runs_against_a_running_newer_server_of_its_protocol() {
    let mut e = Env::new("older-client");
    let other = e.other.clone();
    let mut c = Command::new(&other);
    c.args(["serve", "--pool", "2"]).stderr(Stdio::null());
    e.env(&mut c);
    as_version(&e, &mut c, "99.0.0");
    e.server = Some(c.spawn().unwrap());
    until("the server", || e.up());
    let out = show(&e, Path::new(NICELY)).output().unwrap();
    let (args, parent) = ok(&out)
        .split_once('\n')
        .map(|(a, p)| (a.to_string(), p.to_string()))
        .unwrap();
    assert_eq!(args, "a b||2|unset|");
    assert!(
        parent.contains(&*other.display().to_string()),
        "through its binary: {parent}"
    );
    assert_eq!(String::from_utf8_lossy(&out.stderr), "", "no warnings");
}

/// Variables the fake mise logs, after its directory and arguments.
const LOGGED: &[&str] = &[
    "MISE_AUTO_INSTALL",
    "MISE_EXEC_AUTO_INSTALL",
    "MISE_NO_CONFIG",
    "MISE_NICELY_VERSION",
    "MISE_CONFIG_FILE",
    "MISE_ENV",
    "MISE_DATA_DIR",
];

impl Env {
    /// A fake mise (test-only, NICELY_TEST_MISE in debug builds): logs where it ran, its arguments
    /// and the LOGGED variables to mise.log, then runs `then` (shell).
    fn mise(&self, then: &str) -> PathBuf {
        fs::create_dir_all(self.dir.join("home")).unwrap();
        let mise = self.dir.join("other/mise");
        let vars: String = LOGGED
            .iter()
            .map(|v| format!("echo \"{v}=${{{v}-unset}}\"; "))
            .collect();
        script(
            &mise,
            &format!(
                "#!/bin/sh\n{{ pwd; echo \"$*\"; {vars}}} > {}\n{then}\n",
                self.dir.join("mise.log").display()
            ),
        );
        mise
    }

    /// The client of this build, running SHOW, with `mise` as the user's mise and a home of its own.
    fn with_mise(&self, mise: &Path) -> Command {
        let mut c = show(self, Path::new(NICELY));
        // A copied binary's first run can take seconds on macOS (it is scanned): not what's tested.
        c.env("NICELY_TEST_MISE", mise)
            .env("HOME", self.dir.join("home"))
            .env("NICELY_TEST_DEADLINE_MS", "30000");
        c
    }

    /// Runs `c`, which must start a server and run governed with nothing on stderr; returns the
    /// started server's identity.
    fn started(&self, c: &mut Command) -> serde_json::Value {
        let out = c.output().unwrap();
        assert!(ok(&out).starts_with("a b||2|unset|"), "it ran governed");
        assert_eq!(String::from_utf8_lossy(&out.stderr), "");
        self.identity().expect("a server")
    }
}

#[test]
fn a_default_nicely_newer_than_the_client_starts_the_server_unredirected() {
    let e = Env::new("default");
    let mise = e.mise(&format!("echo {}", canonical(&e.other)));
    let mut c = e.with_mise(&mise);
    as_version(&e, &mut c, "99.0.0");
    // A project's mise settings in the task's environment, and one mise needs to find its installs.
    c.env("MISE_NICELY_VERSION", "0.0.1")
        .env("MISE_CONFIG_FILE", "/project/mise.toml")
        .env("MISE_ENV", "ci")
        .env("MISE_NO_CONFIG", "1")
        .env("MISE_DATA_DIR", "/data");
    let id = e.started(&mut c);
    assert_eq!(id["exe"], canonical(&e.other));
    assert_eq!(id["version"], "99.0.0");
    let log = fs::read_to_string(e.dir.join("mise.log")).unwrap();
    assert_eq!(
        log,
        format!(
            "{}\nwhich nicely\nMISE_AUTO_INSTALL=false\nMISE_EXEC_AUTO_INSTALL=false\n\
             MISE_NO_CONFIG=unset\nMISE_NICELY_VERSION=unset\nMISE_CONFIG_FILE=unset\nMISE_ENV=unset\n\
             MISE_DATA_DIR=/data\n",
            canonical(&e.dir.join("home"))
        )
    );
}

#[test]
fn a_default_no_newer_than_the_client_isnt_used() {
    let e = Env::new("same");
    let mise = e.mise(&format!("echo {}", canonical(&e.other)));
    let id = e.started(&mut e.with_mise(&mise));
    assert_eq!(id["exe"], canonical(Path::new(NICELY)));
}

#[test]
fn without_a_default_the_client_starts_its_own_server() {
    let e = Env::new("no-default");
    let missing = e.with_mise(Path::new("/nonexistent/mise"));
    for (what, mut c) in [
        ("no mise", missing),
        ("not installed", e.with_mise(&e.mise("exit 1"))),
        (
            "two lines",
            e.with_mise(&e.mise(&format!("echo {0}; echo {0}", canonical(&e.other)))),
        ),
        ("not executable", e.with_mise(&e.mise("echo /etc/hosts"))),
    ] {
        as_version(&e, &mut c, "99.0.0");
        let id = e.started(&mut c);
        assert_eq!(id["exe"], canonical(Path::new(NICELY)), "{what}");
        // Stop it, for the next case.
        unsafe { libc::kill(id["pid"].as_i64().unwrap() as i32, libc::SIGTERM) };
        until("the server leaves", || e.identity().is_none());
    }
}

#[test]
fn a_mise_that_hangs_is_given_up_on() {
    let e = Env::new("hang");
    let mut c = e.with_mise(&e.mise("sleep 30"));
    as_version(&e, &mut c, "99.0.0");
    c.env("NICELY_TEST_DEADLINE_MS", "300");
    let id = e.started(&mut c);
    assert_eq!(id["exe"], canonical(Path::new(NICELY)));
}

#[test]
fn a_helper_mise_leaves_holding_its_output_doesnt_hold_up_the_client() {
    let e = Env::new("helper");
    // It answers and exits, leaving a process with its stdout open until the test's dir goes.
    let mise = e.mise(&format!(
        "echo {}\n(while [ -d {} ]; do sleep 0.05; done) &",
        canonical(&e.other),
        e.dir.display()
    ));
    let mut c = e.with_mise(&mise);
    as_version(&e, &mut c, "99.0.0");
    c.env("NICELY_TEST_DEADLINE_MS", "30000");
    // Bounded on its own: a client blocked on the helper would otherwise wait for the fixture.
    let mut child = c
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let t = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if t.elapsed() > Duration::from_secs(20) {
            let _ = child.kill();
            panic!("held up by the helper");
        }
        sleep(Duration::from_millis(10));
    }
    let out = child.wait_with_output().unwrap();
    assert!(ok(&out).starts_with("a b||2|unset|"), "it ran governed");
    assert_eq!(String::from_utf8_lossy(&out.stderr), "");
    assert_eq!(e.identity().expect("a server")["exe"], canonical(&e.other));
}

/// A client asked to run `touch ran` on `sock` must refuse: nothing runs, exit 70, and stderr names
/// the path and the limit.
fn refuses_socket_path(e: &Env, sock: &str) {
    let out = e
        .nicely(Path::new(NICELY), &["--", "touch", "ran"])
        .env("NICELY_SOCK", sock)
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(70), "{err}");
    assert!(!e.dir.join("ran").exists(), "the task must not run: {err}");
    let sun = std::mem::size_of_val(&unsafe { std::mem::zeroed::<libc::sockaddr_un>() }.sun_path);
    assert_eq!(
        err,
        format!(
            "nicely: the socket path {sock} is {} bytes, but a socket path must be under {sun}: \
             shorten NICELY_SOCK or XDG_RUNTIME_DIR\n",
            sock.len()
        )
    );
}

#[test]
fn a_socket_path_too_long_fails_closed() {
    let e = Env::new("long");
    let sun = std::mem::size_of_val(&unsafe { std::mem::zeroed::<libc::sockaddr_un>() }.sun_path);
    let base = format!("{}/", e.dir.display());
    refuses_socket_path(&e, &format!("{base}{}", "x".repeat(sun - base.len())));
    // A name longer than a file name may be: creating anything beside it would fail.
    refuses_socket_path(&e, &format!("{base}{}", "x".repeat(300)));
}

#[test]
fn version_prints_this_binary_and_takes_no_arguments() {
    let e = Env::new("version");
    let out = ok(&e
        .nicely(Path::new(NICELY), &["--version"])
        .output()
        .unwrap());
    assert_eq!(out, format!("nicely {}", env!("CARGO_PKG_VERSION")));
    let out = e
        .nicely(Path::new(NICELY), &["--version", "--", "touch", "ran"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(64));
    assert!(out.stdout.is_empty() && !e.dir.join("ran").exists());
}

/// A fake default nicely in the copy's directory: `--version` prints `version`, anything else exits 64.
fn fake_default(e: &Env, version: &str) -> PathBuf {
    let p = e.dir.join("other/fake");
    script(
        &p,
        &format!("#!/bin/sh\n[ \"$1\" = --version ] && {{ echo '{version}'; exit 0; }}\nexit 64\n"),
    );
    p
}

#[test]
fn a_newer_default_that_cant_serve_falls_back_to_the_clients_own_binary() {
    let e = Env::new("cant-serve");
    let fake = fake_default(&e, "nicely 99.0.0");
    let id = e.started(&mut e.with_mise(&e.mise(&format!("echo {}", canonical(&fake)))));
    assert_eq!(id["exe"], canonical(Path::new(NICELY)));
}

#[test]
fn a_default_with_a_malformed_version_isnt_used() {
    let e = Env::new("malformed");
    let fake = fake_default(&e, "nicely 99.0.0.1");
    let id = e.started(&mut e.with_mise(&e.mise(&format!("echo {}", canonical(&fake)))));
    assert_eq!(id["exe"], canonical(Path::new(NICELY)));
}

#[test]
fn without_a_home_the_default_isnt_looked_for() {
    let e = Env::new("no-home");
    let mise = e.mise(&format!("echo {}", canonical(&e.other)));
    for home in [None, Some(""), Some("/nonexistent")] {
        let mut c = e.with_mise(&mise);
        as_version(&e, &mut c, "99.0.0");
        match home {
            None => c.env_remove("HOME"),
            Some(h) => c.env("HOME", h),
        };
        let id = e.started(&mut c);
        assert_eq!(id["exe"], canonical(Path::new(NICELY)), "HOME {home:?}");
        assert!(
            !e.dir.join("mise.log").exists(),
            "mise not asked with HOME {home:?}"
        );
        unsafe { libc::kill(id["pid"].as_i64().unwrap() as i32, libc::SIGTERM) };
        until("the server leaves", || e.identity().is_none());
    }
}

/// A client of this build (`handed`: handed off to already) finds no server and waits on the start
/// lock while another binary, newer, starts one. Gives the client's SHOW output.
fn waits_while_another_starts(e: &mut Env, handed: bool) -> String {
    // Another client is starting a server: it holds the start lock.
    let lock = fs::File::create(e.dir.join("s.start")).unwrap();
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) }, 0);
    let mut client = show(e, Path::new(NICELY));
    if handed {
        client.env("NICELY_HANDOFF", "1");
    }
    let client = client
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // It found no server and waits for the lock (it makes the runtime dir just before).
    until("the client waits", || {
        fs::read_dir(&e.dir).unwrap().any(|f| {
            f.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("nicely-")
        })
    });
    // What the other client started: another binary, newer.
    let other = e.other.clone();
    let mut c = Command::new(&other);
    c.args(["serve", "--pool", "2"]).stderr(Stdio::null());
    e.env(&mut c);
    as_version(e, &mut c, "99.0.0");
    e.server = Some(c.spawn().unwrap());
    until("the server", || e.up());
    drop(lock);
    let out = client.wait_with_output().unwrap();
    assert_eq!(String::from_utf8_lossy(&out.stderr), "");
    ok(&out).to_string()
}

#[test]
fn a_client_waiting_to_start_a_server_hands_off_to_one_started_meanwhile() {
    let mut e = Env::new("waiter");
    let out = waits_while_another_starts(&mut e, false);
    let (args, parent) = out.split_once('\n').unwrap();
    assert_eq!(args, "a b||2|unset|");
    assert!(
        parent.contains(&*e.other.display().to_string()),
        "through its binary: {parent}"
    );
}

#[test]
fn a_client_handed_off_already_never_hops_again_after_waiting() {
    let mut e = Env::new("handed-waiter");
    let out = waits_while_another_starts(&mut e, true);
    let (args, parent) = out.split_once('\n').unwrap();
    assert_eq!(args, "a b||2|unset|");
    assert!(parent.contains(NICELY), "its own binary: {parent}");
}

#[test]
fn a_nested_socket_path_too_long_fails_closed() {
    let e = Env::new("nested-long");
    // A short server socket, but a runtime dir too long for the socket a wrapper makes for nesting.
    let sun = std::mem::size_of_val(&unsafe { std::mem::zeroed::<libc::sockaddr_un>() }.sun_path);
    let mut long = e.dir.clone();
    while long.as_os_str().len() < sun {
        long.push("x".repeat(40));
    }
    let out = e
        .nicely(
            Path::new(NICELY),
            &["--", "sh", "-c", &format!("{NICELY} -- touch ran")],
        )
        .env("XDG_RUNTIME_DIR", &long)
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(70), "{err}");
    assert!(
        !e.dir.join("ran").exists(),
        "the nested task must not run: {err}"
    );
    assert!(
        err.contains("bytes, but a socket path must be under"),
        "{err}"
    );
    assert!(err.contains(&*long.display().to_string()), "{err}");
}

#[test]
fn a_default_that_forks_its_server_is_used_without_waiting() {
    let e = Env::new("forks");
    // A wrapper script around the copy that runs `serve` as a child of its own, not by exec.
    let fake = e.dir.join("other/forks");
    let other = canonical(&e.other);
    script(
        &fake,
        &format!(
            "#!/bin/sh\ncase \"$1\" in\n--version) echo 'nicely 99.0.0' ;;\nserve) {other} \"$@\" ;;\n\
             *) exec {other} \"$@\" ;;\nesac\n"
        ),
    );
    let t = Instant::now();
    let id = e.started(&mut e.with_mise(&e.mise(&format!("echo {}", canonical(&fake)))));
    assert_eq!(id["exe"], other);
    assert!(t.elapsed() < Duration::from_secs(20), "not held up");
}

#[test]
fn servers_on_two_sockets_can_share_a_state_dir() {
    let mut e = Env::new("two-socks");
    e.serve(Path::new(NICELY));
    // A second socket; its server's identity takes the shared file over.
    for _ in 0..2 {
        let out = show(&e, Path::new(NICELY))
            .env("NICELY_SOCK", e.dir.join("t"))
            .output()
            .unwrap();
        assert!(ok(&out).starts_with("a b||2|unset|"), "it ran governed");
        assert_eq!(String::from_utf8_lossy(&out.stderr), "");
    }
    let id = e.identity().expect("the second's identity");
    assert_eq!(id["sock"], e.dir.join("t").display().to_string());
    unsafe { libc::kill(id["pid"].as_i64().unwrap() as i32, libc::SIGTERM) };
    // And the first still serves.
    let out = show(&e, Path::new(NICELY)).output().unwrap();
    assert!(ok(&out).starts_with("a b||2|unset|"), "it ran governed");
    assert_eq!(String::from_utf8_lossy(&out.stderr), "");
}

#[test]
fn a_default_that_never_listens_is_stopped_and_the_clients_own_binary_serves() {
    let e = Env::new("never-listens");
    let fake = e.dir.join("other/hangs");
    let pid = e.dir.join("hung.pid");
    script(
        &fake,
        &format!(
            "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo 'nicely 99.0.0'; exit 0; }}\n\
             echo $$ > {}\nexec sleep 60\n",
            pid.display()
        ),
    );
    let mut c = e.with_mise(&e.mise(&format!("echo {}", canonical(&fake))));
    c.env("NICELY_TEST_START_MS", "500");
    let id = e.started(&mut c);
    assert_eq!(id["exe"], canonical(Path::new(NICELY)));
    let pid: i32 = fs::read_to_string(&pid).unwrap().trim().parse().unwrap();
    assert!(!alive(pid), "the hung server is stopped");
}

#[test]
fn a_runtime_dir_too_long_for_nesting_fails_closed() {
    let e = Env::new("sub-long");
    // A short server socket, but no room for the socket a wrapper makes for nested wrappers, so an
    // old nested wrapper (it doesn't check) would run ungoverned.
    let sun = std::mem::size_of_val(&unsafe { std::mem::zeroed::<libc::sockaddr_un>() }.sun_path);
    let mut long = e.dir.clone();
    while long.as_os_str().len() < sun {
        long.push("x".repeat(40));
    }
    let out = e
        .nicely(Path::new(NICELY), &["--", "touch", "ran"])
        .env("XDG_RUNTIME_DIR", &long)
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(70), "{err}");
    assert!(!e.dir.join("ran").exists(), "the task must not run: {err}");
    assert!(
        err.starts_with(&format!(
            "nicely: the socket path {}/nicely-",
            long.display()
        )),
        "{err}"
    );
    assert!(
        err.contains("bytes, but a socket path must be under"),
        "{err}"
    );
}

#[test]
fn a_client_whose_server_finds_another_starting_waits_for_that_one() {
    let mut e = Env::new("starting");
    // A server started by hand is starting: it holds the socket's lock and has written its
    // identity, but doesn't listen yet.
    let lock = fs::File::create(e.dir.join("s.lock")).unwrap();
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) }, 0);
    fs::create_dir_all(e.dir.join("nicely")).unwrap();
    // Its pid: a live process the fixture may stop (never the test's own).
    let mut stand_in = Command::new("sleep").arg("60").spawn().unwrap();
    let id = serde_json::json!({
        "pid": stand_in.id(),
        "version": env!("CARGO_PKG_VERSION"),
        "protocol": 1,
        "exe": canonical(Path::new(NICELY)),
        "sock": e.dir.join("s").display().to_string(),
    });
    fs::write(e.dir.join("nicely/server.json"), id.to_string()).unwrap();
    let client = show(&e, Path::new(NICELY))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // The server the client started found the lock held.
    until("the client's server gives way", || {
        fs::read_to_string(e.dir.join("nicely/serve.log"))
            .is_ok_and(|l| l.contains("already running"))
    });
    // And the client has seen it exit (reaped it): from here a client that gave up is ungoverned.
    let pid = client.id().to_string();
    until("the client reaps it", || {
        let ps = Command::new("ps")
            .args(["-A", "-o", "ppid="])
            .output()
            .unwrap();
        !String::from_utf8_lossy(&ps.stdout)
            .lines()
            .any(|l| l.trim() == pid)
    });
    // Then the starting server comes up.
    drop(lock);
    let _ = stand_in.kill();
    let _ = stand_in.wait();
    e.serve(Path::new(NICELY));
    let out = client.wait_with_output().unwrap();
    assert!(ok(&out).starts_with("a b||2|unset|"), "it ran governed");
    assert_eq!(String::from_utf8_lossy(&out.stderr), "");
}
