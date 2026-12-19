//! Several versions on one machine: a wrapper hands its request to the running server's own binary,
//! a newer wrapper replaces an idle older server, and a busy one is never restarted.
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

#[path = "support/reap.rs"]
mod reap;

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";

struct Env {
    dir: PathBuf,
    /// Another copy of nicely: a different executable, as another version would be.
    other: PathBuf,
    server: Option<Child>,
    reaper: reap::Reaper,
}

impl Env {
    fn new(tag: &str) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("nh-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("other")).unwrap();
        Env {
            dir,
            other: other_copy().to_path_buf(),
            server: None,
            reaper: reap::Reaper::new(),
        }
    }

    /// Starts the server from `exe`, and waits for its identity.
    fn serve(&mut self, exe: &Path) {
        let mut c = Command::new(exe);
        c.args(["serve", "--no-feedback", "--pool", "2"])
            .stderr(Stdio::null());
        self.env(&mut c);
        self.server = Some(c.spawn().unwrap());
        until("the server listens with an identity", || {
            self.identity().is_some() && self.dir.join("s").exists()
        });
    }

    fn env(&self, c: &mut Command) {
        c.env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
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
        self.reaper.adopt(c);
    }

    fn nicely(&self, exe: &Path, args: &[&str]) -> Command {
        let mut c = Command::new(exe);
        c.args(args);
        self.env(&mut c);
        c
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

    /// Rewrites one field of the running server's identity, keeping the loaded image's id.
    fn pretend_verified(&self, field: &str, value: serde_json::Value) {
        let mut id = self.identity().unwrap();
        id[field] = value;
        fs::write(self.dir.join("s.identity.json"), id.to_string()).unwrap();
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

/// Runs a fixture executable once, untimed. macOS assesses every new executable on its first exec
/// (XProtect), one at a time across the host: with this suite's fresh copies and scripts under
/// load, that one-off wait reaches tens of seconds. Paying it here keeps it out of the deadlines
/// a test gives nicely.
/// One copy of nicely shared by every test: only read, never replaced. A copy per test made macOS
/// verify each new executable on first exec, one at a time, which dominated this suite's time.
/// Removed when the test binary exits, after every test that runs it, even if it is killed.
fn other_copy() -> &'static Path {
    static OTHER: std::sync::OnceLock<(PathBuf, reap::Reaper)> = std::sync::OnceLock::new();
    &OTHER
        .get_or_init(|| {
            let dir = PathBuf::from("/tmp").join(format!("nh-other-{}", std::process::id()));
            fs::create_dir_all(&dir).unwrap();
            // Kept in the static and never dropped, so the reaper removes the copy only once
            // the test process is gone.
            let reaper = reap::Reaper::new();
            reaper.remove(&dir);
            let other = dir.join("nicely");
            // Copied by `cp`, not fs::copy: our write descriptor would be inherited by other
            // tests' children forked meanwhile, and exec of the copy fails with ETXTBSY (Linux)
            // until they exec.
            assert!(
                Command::new("cp")
                    .arg(NICELY)
                    .arg(&other)
                    .status()
                    .unwrap()
                    .success()
            );
            warm(Command::new(&other).arg("--version"));
            (other, reaper)
        })
        .0
}

fn warm(c: &mut Command) {
    assert!(c.stdout(Stdio::null()).status().unwrap().success());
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

#[cfg(target_os = "macos")]
#[test]
fn killing_the_handoff_supervisor_stops_the_granted_command() {
    let mut e = Env::new("handoff-crash");
    e.serve(&e.other.clone());
    let mut wrapper = e
        .nicely(
            Path::new(NICELY),
            &[
                "--cpus",
                "1",
                "--",
                "sh",
                "-c",
                "echo $$ > active; while [ ! -e release ]; do sleep 0.02; done",
            ],
        )
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let active = e.dir.join("active");
    // The shell creates `active` before it writes the pid into it.
    let mut pid = 0;
    until("the handed-off command writes its pid", || {
        fs::read_to_string(&active)
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .map(|p| pid = p)
            .is_some()
    });
    wrapper.kill().unwrap();
    wrapper.wait().unwrap();
    let start = Instant::now();
    while alive(pid) && start.elapsed() < Duration::from_secs(5) {
        sleep(Duration::from_millis(20));
    }
    let running = alive(pid);
    fs::write(e.dir.join("release"), "").unwrap();
    assert!(
        !running,
        "the handed-off command survived its original wrapper"
    );
}

#[test]
fn a_wrapper_governing_by_its_config_file_hands_off_with_nicely_1() {
    // An older server binary doesn't read the config file: NICELY=1 is what it understands.
    let mut e = Env::new("cfg");
    let other = e.other.clone();
    e.serve(&other);
    fs::create_dir_all(e.dir.join("cfg/nicely")).unwrap();
    fs::write(e.dir.join("cfg/nicely/config.toml"), "govern = true\n").unwrap();
    let out = e
        .nicely(
            Path::new(NICELY),
            &[
                "--cpus",
                "1..2",
                "--",
                "sh",
                "-c",
                "echo \"${NICELY-unset}\" {cpus}; ps -o args= -p $PPID",
            ],
        )
        .env_remove("NICELY")
        .env("XDG_CONFIG_HOME", e.dir.join("cfg"))
        .output()
        .unwrap();
    let out = ok(&out);
    let (first, parent) = out.split_once('\n').unwrap();
    assert_eq!(first, "1 2", "governed, and told so: {out}");
    assert!(
        parent.contains(&canonical(&other)),
        "the server's binary ran the wrapper: {out}"
    );
}

/// `nicely run` with a command that prints the hand-off marker it was left and its parent's (the
/// `nicely run` process's) command line.
fn run_show(e: &Env, exe: &Path) -> Command {
    e.nicely(
        exe,
        &[
            "run",
            "-n",
            "1",
            "--",
            "sh",
            "-c",
            "printf '%s|' \"${NICELY_HANDOFF-unset}\"; echo; ps -o args= -p $PPID",
        ],
    )
}

#[test]
fn a_wrapper_and_nicely_run_hand_their_request_to_the_servers_own_binary() {
    let mut e = Env::new("to");
    let other = e.other.clone();
    e.serve(&other);
    // The command's arguments, spaces and empty ones included, and the marker, which isn't left for
    // the command; then what the parent (the server's binary) was run with.
    for (row, mut cmd, args, argv) in [
        (
            "wrapper",
            show(&e, Path::new(NICELY)),
            "a b||2|unset|",
            "a b",
        ),
        (
            "nicely run",
            run_show(&e, Path::new(NICELY)),
            "unset|",
            " run -n 1 -- sh",
        ),
    ] {
        let out = ok(&cmd.output().unwrap());
        let (first, parent) = out.split_once('\n').unwrap();
        assert_eq!(first, args, "{row}: {out}");
        assert!(
            parent.contains(&*other.display().to_string()) && parent.contains(argv),
            "{row}: the server's binary ran it with our arguments: {out}"
        );
    }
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
fn a_handed_off_request_hands_on_only_when_the_server_changed_version_since() {
    let mut e = Env::new("rehand");
    let other = e.other.clone();
    e.serve(&other);
    let version = e.identity().unwrap()["version"]
        .as_str()
        .unwrap()
        .to_string();
    let parent = |out: &str| out.split_once('\n').unwrap().1.to_string();
    let ran_other = |out: &str| parent(out).contains(&*other.display().to_string());
    // Our arguments, a grant of either width (an earlier request's lease may not be back yet), and
    // no marker left for the command.
    let governed = |out: &str| {
        let args = out.split_once('\n').unwrap().0;
        args.starts_with("a b||") && args.ends_with("|unset|")
    };
    // Handed off to a server of another version, which this one has since replaced: rediscover it.
    let replaced = format!("{version}-replaced");
    let wrapper = ok(&show(&e, Path::new(NICELY))
        .env("NICELY_HANDOFF", &replaced)
        .output()
        .unwrap());
    assert!(governed(&wrapper), "{wrapper}");
    assert!(ran_other(&wrapper), "the wrapper hands on: {wrapper}");
    let run = ok(&run_show(&e, Path::new(NICELY))
        .env("NICELY_HANDOFF", &replaced)
        .output()
        .unwrap());
    assert!(run.starts_with("unset|"), "{run}");
    assert!(ran_other(&run), "`nicely run` hands on: {run}");
    // Handed off to this very server, or by a binary that doesn't say to which: never again.
    for marker in [version.as_str(), "1"] {
        let wrapper = ok(&show(&e, Path::new(NICELY))
            .env("NICELY_HANDOFF", marker)
            .output()
            .unwrap());
        assert!(governed(&wrapper), "{wrapper}");
        assert!(
            !ran_other(&wrapper),
            "{marker}: the wrapper stays: {wrapper}"
        );
        let run = ok(&run_show(&e, Path::new(NICELY))
            .env("NICELY_HANDOFF", marker)
            .output()
            .unwrap());
        assert!(run.starts_with("unset|"), "{run}");
        assert!(!ran_other(&run), "{marker}: `nicely run` stays: {run}");
    }
}

#[test]
fn a_handed_off_wrapper_that_finds_no_server_hands_on_to_another_version_that_wins_the_start() {
    use std::os::fd::AsRawFd;
    let mut e = Env::new("rehand-start");
    let other = e.other.clone();
    // Hold the start lock, so the wrapper's start waits for us. A byte in it shows when the wrapper,
    // having found no server, opens (and truncates) it to start one.
    let lock = e.dir.join("s.start");
    fs::write(&lock, "x").unwrap();
    let held = fs::File::open(&lock).unwrap();
    assert_eq!(unsafe { libc::flock(held.as_raw_fd(), libc::LOCK_EX) }, 0);
    let wrapper = show(&e, Path::new(NICELY))
        .env("NICELY_HANDOFF", "0.0.1-replaced")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    until("the wrapper finds no server and goes to start one", || {
        fs::metadata(&lock).is_ok_and(|m| m.len() == 0)
    });
    // Another version wins the start.
    e.serve(&other);
    drop(held);
    let out = ok(&wrapper.wait_with_output().unwrap());
    let (args, parent) = out.split_once('\n').unwrap();
    assert!(
        args.starts_with("a b||") && args.ends_with("|unset|"),
        "{out}"
    );
    assert!(
        parent.contains(&*other.display().to_string()),
        "the wrapper hands on to the server that won: {out}"
    );
}

#[test]
fn nicely_run_leaves_no_marker_for_a_server_binary_whose_run_predates_handing_off() {
    let mut e = Env::new("run-marker");
    let other = e.other.clone();
    e.serve(&other);
    // The server's binary, as another version would be: it says which marker it was left.
    let fake = e.dir.join("other/fake");
    script(&fake, "#!/bin/sh\necho \"${NICELY_HANDOFF-unset}\"\n");
    e.pretend("exe", &fake.display().to_string());
    let run = || {
        ok(&e
            .nicely(Path::new(NICELY), &["run", "--", "true"])
            .output()
            .unwrap())
    };
    // A `run` that hands off itself takes the marker, and keeps it from its command.
    e.pretend("version", "99.0.0");
    assert_eq!(run(), "99.0.0");
    // An older `run` would leave it for its command, whose wrappers would take it for their own.
    e.pretend("version", "0.1.0");
    assert_eq!(run(), "unset");
    // 0.10.1 was released from a branch without the hand-off, so its `run` doesn't hand off either.
    e.pretend("version", "0.10.1");
    assert_eq!(run(), "unset");
}

#[test]
fn an_unusable_server_binary_fails_closed_naming_it_for_a_wrapper_run_and_status() {
    let mut e = Env::new("unusable");
    let other = e.other.clone();
    e.serve(&other);
    // Another file where the server's binary was: not the image the server runs.
    let fake = e.dir.join("other/fake");
    script(&fake, "#!/bin/sh\ntouch \"$PWD/fake-ran\"\n");
    let missing = "/nonexistent/nicely";
    let pid = e.server_pid().to_string();
    for (binary, exe) in [
        ("unverified", fake.display().to_string()),
        ("missing", missing.to_string()),
    ] {
        if binary == "missing" {
            // Without the loaded image's id, the binary is run unverified, and isn't there.
            e.pretend("exe", missing);
            // A status already handed off answers itself, and never needs the server's binary.
            let out = ok(&e
                .nicely(Path::new(NICELY), &["status", "--json"])
                .env("NICELY_HANDOFF", "1")
                .output()
                .unwrap());
            assert!(out.contains("\"schema\""), "{binary}: {out}");
        } else {
            e.pretend_verified("exe", exe.clone().into());
        }
        for (cmd, args) in [
            ("wrapper", &["--", "touch", "ran"][..]),
            ("run", &["run", "-n", "1", "--", "touch", "ran"]),
            ("status", &["status"]),
        ] {
            let row = format!("{binary} {cmd}");
            let out = e.nicely(Path::new(NICELY), args).output().unwrap();
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(70), "{row}: {err}");
            assert!(
                !e.dir.join("ran").exists(),
                "{row}: the command must not run"
            );
            assert!(
                !e.dir.join("fake-ran").exists(),
                "{row}: the unverified binary must not run"
            );
            assert!(
                err.contains(&exe) && err.contains(&pid),
                "{row}: names the binary and the server: {err}"
            );
        }
    }
}

#[test]
fn a_newer_wrapper_replaces_an_idle_older_server() {
    let mut e = Env::new("idle");
    let other = e.other.clone();
    e.serve(&other);
    e.pretend("version", "0.2.0");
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
    e.pretend("version", "0.2.0");
    let pid = e.server_pid();

    let raw = show(&e, Path::new(NICELY)).output().unwrap();
    let stderr = String::from_utf8_lossy(&raw.stderr);
    assert!(stderr.is_empty(), "unexpected stderr: {stderr:?}");
    let out = ok(&raw);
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

/// Writes an executable script at `path`, from a child process: a write descriptor held here would
/// be inherited by other tests' forks, and exec of the script would fail with ETXTBSY (Linux). Then
/// [`warm`]s it: a guard after the shebang makes that run exit at once.
fn script(path: &Path, body: &str) {
    let (shebang, rest) = body.split_once('\n').unwrap();
    let body = format!("{shebang}\n[ -n \"$HANDOFF_TEST_WARM\" ] && exit 0\n{rest}");
    let mut c = Command::new("sh")
        .args(["-c", "cat > \"$1\" && chmod +x \"$1\"", "sh"])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    std::io::Write::write_all(&mut c.stdin.take().unwrap(), body.as_bytes()).unwrap();
    assert!(c.wait().unwrap().success());
    warm(Command::new(path).env("HANDOFF_TEST_WARM", "1"));
}

#[test]
fn a_stale_identity_is_ignored() {
    let e = Env::new("stale");
    let mut gone = Command::new("true").spawn().unwrap();
    gone.wait().unwrap();
    let stale = serde_json::json!({
        "pid": gone.id(), "version": "0.0.1", "protocol": 1,
        "exe": "/nonexistent/nicely", "sock": e.dir.join("s").display().to_string(),
    });
    fs::write(e.dir.join("s.identity.json"), stale.to_string()).unwrap();
    let out = show(&e, Path::new(NICELY)).output().unwrap();
    assert!(ok(&out).starts_with("a b||2|unset|"), "it ran governed");
    let id = e.identity().expect("a server it started");
    assert_ne!(id["pid"], gone.id());
    assert_eq!(id["exe"], canonical(Path::new(NICELY)));
}

#[test]
fn status_and_top_handoff_respect_version_and_protocol() {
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
    // The marker a hand-off leaves names the version of the server it handed off to.
    let version = e.identity().unwrap()["version"]
        .as_str()
        .unwrap()
        .to_string();
    for args in [
        &["status"][..],
        &["status", "--json"],
        &["status", "--brief"],
    ] {
        let out = ok(&e.nicely(Path::new(NICELY), args).output().unwrap());
        assert_eq!(out, format!("server binary: {} {version}", args.join(" ")));
    }

    // A newer `top` stays in its own binary against a busy older server on the same protocol
    // and surfaces the pending server upgrade in the title bar.
    e.pretend("version", "0.7.0");
    let out = ok(&e
        .nicely(Path::new(NICELY), &["top"])
        .env("NICELY_TEST_TOP", "120x24")
        .output()
        .unwrap());
    assert!(
        !out.contains("server binary:"),
        "newer top must not downgrade to older same-protocol server:\n{out}"
    );
    assert!(
        out.contains("server v0.7.0 (upgrade pending)"),
        "title bar should surface older server version:\n{out}"
    );

    // When the running server is newer than `top`, interactive `top` still hands off to the
    // server's binary, whereas `top --once` stays in this binary on the same protocol.
    e.pretend("version", "99.0.0");
    let out = ok(&e.nicely(Path::new(NICELY), &["top"]).output().unwrap());
    assert_eq!(out, "server binary: top 99.0.0");

    let once_newer = ok(&e
        .nicely(Path::new(NICELY), &["top", "--once", "120x24"])
        .output()
        .unwrap());
    assert!(
        !once_newer.contains("server binary:"),
        "top --once must stay in this binary on the same protocol:\n{once_newer}"
    );
    assert!(
        once_newer.contains("server v99.0.0"),
        "title bar should show server version:\n{once_newer}"
    );

    // When the server speaks another protocol, `top --once` does not hand off and prints a
    // clear one-line error.
    e.pretend_verified("protocol", serde_json::json!(99));
    let mismatch = e
        .nicely(Path::new(NICELY), &["top", "--once"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&mismatch.stdout);
    let stderr = String::from_utf8_lossy(&mismatch.stderr);
    assert!(
        !mismatch.status.success(),
        "protocol mismatch must fail; stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(
        !stdout.contains("server binary:"),
        "top --once must not hand off on protocol mismatch:\n{stdout}"
    );
    assert!(
        stderr.contains("protocol 99") && stderr.contains("--once"),
        "expected clear protocol mismatch error on stderr, got: {stderr}"
    );
    assert_eq!(
        stderr.lines().count(),
        1,
        "expected one-line error on stderr: {stderr}"
    );
}

#[test]
fn version_prints_this_binary_and_takes_no_arguments() {
    let out = Command::new(NICELY).arg("--version").output().unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        format!("nicely {}", env!("CARGO_PKG_VERSION"))
    );
    let extra = Command::new(NICELY)
        .args(["--version", "extra"])
        .output()
        .unwrap();
    assert_eq!(extra.status.code(), Some(64), "{extra:?}");
}

#[test]
fn a_socket_path_too_long_fails_closed() {
    let e = Env::new("longsock");
    let too_long = e.dir.join("x".repeat(120));
    let out = e
        .nicely(Path::new(NICELY), &["--", "touch", "ran"])
        .env("NICELY_SOCK", &too_long)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(70), "{out:?}");
    assert!(!e.dir.join("ran").exists(), "task must not run");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("limit"), "{err}");

    let long_rt = e.dir.join("r".repeat(100));
    let out2 = e
        .nicely(Path::new(NICELY), &["--", "touch", "ran2"])
        .env("XDG_RUNTIME_DIR", &long_rt)
        .output()
        .unwrap();
    assert_eq!(out2.status.code(), Some(70), "{out2:?}");
    assert!(!e.dir.join("ran2").exists(), "task must not run");
}

#[test]
fn a_default_nicely_newer_than_the_client_serves_for_a_wrapper_and_ensure() {
    for (row, args, said) in [
        (
            "wrapper",
            &["--cpus", "1", "--", "echo", "hello"][..],
            Some("hello"),
        ),
        ("ensure", &["ensure"], None),
    ] {
        let e = Env::new(&format!("default-new-{row}"));
        let home = e.dir.join("home");
        fs::create_dir_all(&home).unwrap();
        // The newer default: the other copy, without this test's version override.
        let cand = e.dir.join("cand-default");
        script(
            &cand,
            &format!(
                "#!/bin/sh\nunset NICELY_TEST_VERSION\nexec \"{}\" \"$@\"\n",
                e.other.display()
            ),
        );
        let mise_log = e.dir.join("mise.log");
        let fake_mise = e.dir.join("fake-mise");
        script(
            &fake_mise,
            &format!(
                "#!/bin/sh\nprintf '%s|%s|%s|%s\n' \"$PWD\" \"$*\" \"${{MISE_AUTO_INSTALL-unset}}\" \"${{MISE_EXTRA-unset}}\" > \"{}\"\nprintf '%s\n' \"{}\"\n",
                mise_log.display(),
                cand.display()
            ),
        );

        let out = e
            .nicely(Path::new(NICELY), args)
            .env("HOME", &home)
            .env("NICELY_TEST_VERSION", "0.0.1")
            .env("NICELY_TEST_MISE", &fake_mise)
            .env("NICELY_TEST_DEADLINE_MS", "15000")
            .env("MISE_EXTRA", "should-be-cleared")
            .output()
            .unwrap();
        let out = ok(&out);
        if let Some(said) = said {
            assert_eq!(out, said, "{row}");
        }

        let mlog = fs::read_to_string(&mise_log).unwrap();
        assert_eq!(
            mlog.trim(),
            format!(
                "{}|which nicely|0|unset",
                home.canonicalize().unwrap().display()
            ),
            "{row}: mise cwd, args, and sanitized env: {mlog}"
        );
        let id = e.identity().expect("server identity");
        assert_eq!(
            id["exe"],
            canonical(&e.other),
            "{row}: the default binary serves"
        );
    }
}

/// Starts `exe` serving with `NICELY_TEST_VERSION=ver` and extra `serve` args, waiting until its
/// identity and socket are ready.
fn serve_version(e: &mut Env, exe: &Path, ver: &str, extra: &[&str]) -> i32 {
    let mut c = Command::new(exe);
    c.args(["serve", "--pool", "2"])
        .args(extra)
        .stderr(Stdio::null());
    e.env(&mut c);
    c.env("NICELY_TEST_VERSION", ver);
    let child = c.spawn().unwrap();
    let pid = child.id() as i32;
    e.server = Some(child);
    until("the versioned server listens with an identity", || {
        e.identity()
            .is_some_and(|id| id["pid"] == pid && id["version"] == ver)
            && e.dir.join("s").exists()
    });
    pid
}

/// Installs a spy script as the running server's `exe` in its identity that logs its arguments
/// and exits 64, returning the log path.
fn spy_exe(e: &Env) -> PathBuf {
    let handoff_log = e.dir.join("handoff.log");
    let spy = e.dir.join("other/spy");
    script(
        &spy,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" > \"{}\"\nexit 64\n",
            handoff_log.display()
        ),
    );
    e.pretend("exe", &spy.display().to_string());
    handoff_log
}

/// Spawns a task under `exe` that holds one CPU until `e.dir.join("running")` is removed, waiting
/// until the task is running.
fn hold(e: &Env, exe: &Path) -> Child {
    let child = e
        .nicely(
            exe,
            &[
                "--cpus",
                "1",
                "--",
                "sh",
                "-c",
                "touch running; while [ -e running ]; do sleep 0.02; done",
            ],
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    until("the holder runs", || e.dir.join("running").exists());
    child
}

// Version-skew tests below check requests that use a CLI flag added after the running server's
// version (such as `--container-mem`, added in 0.8.14, or `--unmeasured`, added in 0.8.9).

#[test]
fn servers_on_two_sockets_can_share_a_state_dir() {
    let e = Env::new("two-socks");
    let s1 = e.dir.join("s1");
    let s2 = e.dir.join("s2");
    let mut c1 = e.nicely(Path::new(NICELY), &["serve", "--pool", "2"]);
    c1.env("NICELY_SOCK", &s1).stderr(Stdio::null());
    let mut p1 = c1.spawn().unwrap();
    let mut c2 = e.nicely(&e.other, &["serve", "--pool", "2"]);
    c2.env("NICELY_SOCK", &s2).stderr(Stdio::null());
    let mut p2 = c2.spawn().unwrap();

    until("both per-socket identities", || {
        e.dir.join("s1.identity.json").exists() && e.dir.join("s2.identity.json").exists()
    });
    // Each client finds its own socket's server.
    let out1 = e
        .nicely(Path::new(NICELY), &["--cpus", "1", "--", "echo", "ok1"])
        .env("NICELY_SOCK", &s1)
        .output()
        .unwrap();
    assert_eq!(ok(&out1), "ok1");
    let out2 = e
        .nicely(Path::new(NICELY), &["--cpus", "1", "--", "echo", "ok2"])
        .env("NICELY_SOCK", &s2)
        .output()
        .unwrap();
    assert_eq!(ok(&out2), "ok2");

    let _ = p1.kill();
    let _ = p1.wait();
    let _ = p2.kill();
    let _ = p2.wait();
}

#[test]
fn a_busy_older_server_waits_for_idle_instead_of_handing_off_a_flag_it_predates() {
    use std::io::{BufRead, BufReader, Read};

    for row in ["holder released, server retired", "server exits on its own"] {
        let mut e = Env::new(if row.starts_with("holder") {
            "skew-wait"
        } else {
            "skew-exit"
        });
        let other = e.other.clone();
        let old_pid = serve_version(&mut e, &other, "0.8.13", &[]);

        let holder = hold(&e, &other);
        let handoff_log = spy_exe(&e);

        // Reap the old server when it exits, as init would for a detached server.
        let old = e.server.take().unwrap();
        std::thread::spawn(move || {
            let mut old = old;
            old.wait()
        });

        let mut waiter = e
            .nicely(
                Path::new(NICELY),
                &[
                    "--cpus",
                    "1",
                    "--container-mem",
                    "2G",
                    "--",
                    "echo",
                    "ran-new-flag",
                ],
            )
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        // Wait deterministically for the wrapper's single waiting line on stderr.
        let mut err_reader = BufReader::new(waiter.stderr.take().unwrap());
        let mut first_line = String::new();
        err_reader.read_line(&mut first_line).unwrap();
        assert_eq!(
            first_line.trim(),
            format!(
                "nicely: server {old_pid} is 0.8.13, older than this request needs (--container-mem ≥ 0.8.14); waiting for it to go idle to replace it"
            ),
            "{row}: unexpected waiting line: {first_line:?}"
        );
        assert!(
            !handoff_log.exists(),
            "{row}: old server binary must never receive argv"
        );
        assert!(
            alive(old_pid),
            "{row}: busy old server must still be running"
        );

        if row.starts_with("holder") {
            // The old server goes idle and can be replaced.
            fs::remove_file(e.dir.join("running")).unwrap();
            assert!(holder.wait_with_output().unwrap().status.success(), "{row}");
        } else {
            // Stop the old server externally while the wrapper is waiting.
            unsafe { libc::kill(old_pid, libc::SIGTERM) };
            until("the old server is gone", || !alive(old_pid));
            let _ = fs::remove_file(e.dir.join("running"));
            let _ = holder.wait_with_output();
        }

        let mut rest_err = String::new();
        err_reader.read_to_string(&mut rest_err).unwrap();
        let out = waiter.wait_with_output().unwrap();
        assert!(out.status.success(), "{row}: rest stderr: {rest_err}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            "ran-new-flag",
            "{row}"
        );
        assert!(
            rest_err.trim().is_empty(),
            "{row}: waiting line must be printed once and no extra stderr emitted: {rest_err:?}"
        );
        assert!(
            !handoff_log.exists(),
            "{row}: old server binary must never have received argv"
        );
        until("the old server is gone", || !alive(old_pid));
        let id = e.identity().expect("a replacement server");
        assert_ne!(id["pid"], old_pid, "{row}");
        assert_eq!(id["exe"], canonical(Path::new(NICELY)), "{row}");
        assert_eq!(id["version"], env!("CARGO_PKG_VERSION"), "{row}");
    }
}

#[test]
fn an_older_supervised_server_refuses_a_flag_it_predates() {
    let mut e = Env::new("skew-sup");
    let other = e.other.clone();
    let old_pid = serve_version(&mut e, &other, "0.8.13", &["--supervised"]);

    let handoff_log = spy_exe(&e);

    // `nicely run` never retires a server. A `nicely run` with a memory flag therefore refuses
    // any server older than that flag.
    for (args, needs) in [
        (
            &["--cpus", "1", "--container-mem=1G", "--", "touch", "ran"][..],
            "--container-mem ≥ 0.8.14",
        ),
        (
            &["run", "--mem-per-worker", "900M", "--", "touch", "ran"][..],
            "--mem-per-worker ≥ 0.11.1",
        ),
        (
            &["run", "--mem", "1G", "--", "touch", "ran"][..],
            "--mem ≥ 0.11.1",
        ),
    ] {
        let out = e.nicely(Path::new(NICELY), args).output().unwrap();
        assert_eq!(out.status.code(), Some(76), "{args:?}: {out:?}");
        assert!(
            !e.dir.join("ran").exists(),
            "{args:?}: command must not run"
        );
        assert!(
            !handoff_log.exists(),
            "{args:?}: old binary must never receive argv"
        );
        assert!(alive(old_pid), "supervised server must stay running");
        assert_eq!(
            String::from_utf8_lossy(&out.stderr).trim(),
            format!(
                "nicely: server {old_pid} is 0.8.13, older than this request needs ({needs}); refusing"
            )
        );
    }
}

#[test]
fn nicely_run_with_memory_refuses_an_older_server_at_its_own_path() {
    // An upgrade in place leaves the older server running this binary's path. The client claims
    // version 0.11.1. An upgraded binary would claim that version.
    let mut e = Env::new("skew-same-path");
    serve_version(&mut e, Path::new(NICELY), "0.11.0", &[]);
    let args = ["run", "--mem", "1G", "--", "touch", "ran"];
    let mut upgraded = e.nicely(Path::new(NICELY), &args);
    let out = upgraded
        .env("NICELY_TEST_VERSION", "0.11.1")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(76), "{out:?}");
    assert!(!e.dir.join("ran").exists(), "the command must not run");
}

#[test]
fn a_wrapper_inside_a_busy_old_servers_task_or_lease_refuses_a_flag_it_predates() {
    let mut e = Env::new("skew-deadlock");
    let other = e.other.clone();
    let old_pid = serve_version(&mut e, &other, "0.8.13", &[]);
    let handoff_log = spy_exe(&e);

    for (row, outer, unset, marker) in [
        // A nested wrapper normally talks to its parent wrapper through NICELY_PARENT. A subprocess
        // that scrubs its environment talks to the shared server instead, while its parent task
        // still holds its allotment. The outer wrapper, already handed off, stays.
        (
            "inside task",
            &["--cpus", "1"][..],
            "unset NICELY_PARENT; ",
            "1",
        ),
        // `nicely run` holds a lease on the server (`granted_leases=` in STATUS) and exports
        // NICELY_GRANTED, not NICELY_PARENT. The outer run is the server's own binary, already
        // handed off to this server: it stays, and only the inner wrapper meets the spy.
        ("inside lease", &["run", "-n", "1"], "", "0.8.13"),
    ] {
        let inner_err = e.dir.join(format!("{row}.err"));
        let inner_rc = e.dir.join(format!("{row}.rc"));
        let cmd = format!(
            "{unset}\"{}\" --cpus 1 --container-mem 1G -- touch ran 2>\"{}\"; echo $? >\"{}\"",
            NICELY,
            inner_err.display(),
            inner_rc.display()
        );
        let mut args = outer.to_vec();
        args.extend(["--", "sh", "-c", &cmd]);
        let out = e
            .nicely(&other, &args)
            .env("NICELY_HANDOFF", marker)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{row}: outer stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(fs::read_to_string(&inner_rc).unwrap().trim(), "76", "{row}");
        assert!(
            !e.dir.join("ran").exists(),
            "{row}: inner command must not run"
        );
        assert!(
            !handoff_log.exists(),
            "{row}: old binary must never receive argv"
        );
        assert_eq!(
            fs::read_to_string(&inner_err).unwrap().trim(),
            format!(
                "nicely: server {old_pid} is 0.8.13, older than this request needs (--container-mem ≥ 0.8.14); refusing"
            ),
            "{row}"
        );
    }
}

/// Reads `CONTAINER_MEM_PER_WORKER_MIN_VERSION` from `src/wrapper.rs` and returns `(min, prev)`
/// where `prev` is the immediately preceding version so tests never duplicate the release literal.
fn container_mem_per_worker_versions() -> (&'static str, String) {
    let min = include_str!("../src/wrapper.rs")
        .lines()
        .find_map(|l| {
            l.trim()
                .strip_prefix("pub(crate) const CONTAINER_MEM_PER_WORKER_MIN_VERSION: &str = \"")?
                .strip_suffix("\";")
        })
        .expect("CONTAINER_MEM_PER_WORKER_MIN_VERSION in src/wrapper.rs");
    let parts: Vec<u64> = min.split('.').map(|p| p.parse().unwrap()).collect();
    let prev = if parts[2] > 0 {
        format!("{}.{}.{}", parts[0], parts[1], parts[2] - 1)
    } else if parts[1] > 0 {
        format!("{}.{}.99", parts[0], parts[1] - 1)
    } else {
        format!("{}.99.99", parts[0] - 1)
    };
    (min, prev)
}

#[test]
fn supervised_older_server_exits_76_for_container_mem_per_worker() {
    let (min_ver, older_ver) = container_mem_per_worker_versions();
    let mut e = Env::new("skew-sup-cmempw");
    let other = e.other.clone();
    let old_pid = serve_version(&mut e, &other, &older_ver, &["--supervised"]);

    let handoff_log = spy_exe(&e);

    let out = e
        .nicely(
            Path::new(NICELY),
            &[
                "--cpus",
                "1..4",
                "--container-mem-per-worker",
                "600M",
                "--",
                "touch",
                "ran",
            ],
        )
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(76), "{out:?}");
    assert!(!e.dir.join("ran").exists(), "command must not run");
    assert!(!handoff_log.exists(), "old binary must never receive argv");
    assert!(alive(old_pid), "supervised server must stay running");
    assert_eq!(
        String::from_utf8_lossy(&out.stderr).trim(),
        format!(
            "nicely: server {old_pid} is {older_ver}, older than this request needs (--container-mem-per-worker ≥ {min_ver}); refusing"
        )
    );
}

#[test]
fn busy_older_server_waits_for_idle_for_container_mem_per_worker() {
    use std::io::{BufRead, BufReader, Read};

    let (min_ver, older_ver) = container_mem_per_worker_versions();
    let mut e = Env::new("skew-wait-cmempw");
    let other = e.other.clone();
    let old_pid = serve_version(&mut e, &other, &older_ver, &[]);

    let holder = hold(&e, &other);
    let handoff_log = spy_exe(&e);

    let old = e.server.take().unwrap();
    std::thread::spawn(move || {
        let mut old = old;
        old.wait()
    });

    let mut waiter = e
        .nicely(
            Path::new(NICELY),
            &[
                "--cpus",
                "1..2",
                "--container-mem-per-worker",
                "500M",
                "--",
                "echo",
                "ran-cmempw",
            ],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut err_reader = BufReader::new(waiter.stderr.take().unwrap());
    let mut first_line = String::new();
    err_reader.read_line(&mut first_line).unwrap();
    assert_eq!(
        first_line.trim(),
        format!(
            "nicely: server {old_pid} is {older_ver}, older than this request needs (--container-mem-per-worker ≥ {min_ver}); waiting for it to go idle to replace it"
        ),
        "unexpected waiting line: {first_line:?}"
    );
    assert!(!handoff_log.exists(), "old binary must never receive argv");
    assert!(alive(old_pid), "busy old server must still be running");

    fs::remove_file(e.dir.join("running")).unwrap();
    assert!(holder.wait_with_output().unwrap().status.success());

    let mut rest_err = String::new();
    err_reader.read_to_string(&mut rest_err).unwrap();
    let out = waiter.wait_with_output().unwrap();
    assert!(out.status.success(), "rest stderr: {rest_err}");
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "ran-cmempw");
    assert!(rest_err.trim().is_empty(), "extra stderr: {rest_err:?}");
    assert!(!handoff_log.exists());
    until("the old server is gone", || !alive(old_pid));
    let id = e.identity().expect("replacement server");
    assert_ne!(id["pid"], old_pid);
    assert_eq!(id["exe"], canonical(Path::new(NICELY)));
}

#[test]
fn retiring_an_older_replacement_server_on_reconnect_autostarts_without_stalling() {
    let mut e = Env::new("skew-requeue");
    let other = e.other.clone();
    e.serve(Path::new(NICELY));

    // Hold the full 2-CPU pool so the next task queues on the initial server.
    let holder = e
        .nicely(
            Path::new(NICELY),
            &[
                "--cpus",
                "2",
                "--",
                "sh",
                "-c",
                "touch running; while [ -e running ]; do sleep 0.02; done",
            ],
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    until("the holder runs", || e.dir.join("running").exists());

    let waiter = e
        .nicely(
            Path::new(NICELY),
            &[
                "--cpus",
                "1",
                "--container-mem",
                "1G",
                "--",
                "echo",
                "requeued",
            ],
        )
        .env("NICELY_TEST_START_MS", "15000")
        .env("NICELY_TEST_MISE", e.dir.join("no-mise"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    until("the task queues on the initial server", || {
        let out = e
            .nicely(Path::new(NICELY), &["status", "--json"])
            .output()
            .unwrap();
        out.status.success()
            && serde_json::from_slice::<serde_json::Value>(&out.stdout)
                .ok()
                .and_then(|v| v["queue"].as_array().map(|q| !q.is_empty()))
                .unwrap_or(false)
    });

    // Stop the initial server while the task is queued, then bring up an idle older replacement
    // server. Reconnect must retire that older server and autostart immediately instead of waiting
    // out the 15 s start_timeout.
    let mut initial = e.server.take().unwrap();
    unsafe { libc::kill(initial.id() as i32, libc::SIGTERM) };
    let _ = initial.wait();

    let t_replaced = Instant::now();
    let mut older_cmd = Command::new(&other);
    older_cmd
        .args(["serve", "--pool", "2"])
        .stderr(Stdio::null());
    e.env(&mut older_cmd);
    older_cmd.env("NICELY_TEST_VERSION", "0.8.13");
    let mut older_server = older_cmd.spawn().unwrap();
    let old_pid = older_server.id() as i32;
    let old_reaper = std::thread::spawn(move || older_server.wait().unwrap());

    let out = waiter.wait_with_output().unwrap();
    let elapsed = t_replaced.elapsed();
    assert!(
        out.status.success(),
        "waiter failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "requeued");
    assert!(
        elapsed < Duration::from_secs(10),
        "reconnect stalled for start_timeout (15 s) after retiring older server: {elapsed:?}"
    );
    let old_status = old_reaper.join().unwrap();
    assert!(
        old_status.success(),
        "older replacement server should have retired cleanly: {old_status}"
    );
    let id = e.identity().expect("replacement server identity");
    assert_ne!(id["pid"], old_pid);
    assert_eq!(id["exe"], canonical(Path::new(NICELY)));

    let _ = fs::remove_file(e.dir.join("running"));
    let _ = holder.wait_with_output();
}

#[test]
fn a_server_predating_shutdown_if_idle_is_never_probed() {
    use std::io;
    use std::os::unix::net::UnixListener;

    let mut e = Env::new("skew-pre-retire");
    let sock = e.dir.join("s");
    let listener = UnixListener::bind(&sock).unwrap();
    // A connection the wrapper made would be waiting to be accepted.
    listener.set_nonblocking(true).unwrap();

    // Dummy live process whose PID appears in the identity; Env::drop kills and reaps it.
    let dummy = Command::new("sleep")
        .arg("60")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let old_pid = dummy.id() as i32;
    e.server = Some(dummy);

    let handoff_log = e.dir.join("handoff.log");
    let fake_old = e.dir.join("other/fake-old");
    script(
        &fake_old,
        &format!(
            "#!/bin/sh\nprintf '%s|%s\\n' \"${{NICELY_HANDOFF-unset}}\" \"$*\" > \"{}\"\necho handed-off\n",
            handoff_log.display()
        ),
    );
    let id = serde_json::json!({
        "pid": old_pid,
        "version": "0.1.0",
        "protocol": 1,
        "exe": fake_old.display().to_string(),
        "sock": sock.display().to_string(),
    });
    fs::write(e.dir.join("s.identity.json"), id.to_string()).unwrap();

    // An incompatible request is refused from the server's version alone.
    let row = "incompatible";
    let out = e
        .nicely(
            Path::new(NICELY),
            &["--cpus", "1", "--container-mem", "1G", "--", "touch", "ran"],
        )
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(76), "{row}: {out:?}");
    assert!(!e.dir.join("ran").exists(), "{row}: command must not run");
    assert!(
        !handoff_log.exists(),
        "{row}: old binary must never receive argv"
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stderr).trim(),
        format!(
            "nicely: server {old_pid} is 0.1.0, older than this request needs (--container-mem ≥ 0.8.14); refusing"
        ),
        "{row}"
    );
    let accept_err = listener
        .accept()
        .expect_err("incompatible: wrapper must not connect to a pre-0.2.0 server");
    assert_eq!(accept_err.kind(), io::ErrorKind::WouldBlock, "{row}");

    // A compatible request hands off, with the marker and our arguments.
    let row = "compatible";
    let out = e
        .nicely(Path::new(NICELY), &["--cpus", "1", "--", "echo", "hi"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{row}: {out:?}");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "handed-off",
        "{row}"
    );
    assert_eq!(
        fs::read_to_string(&handoff_log).unwrap().trim(),
        "0.1.0|--cpus 1 -- echo hi",
        "{row}"
    );
    let accept_err = listener.accept().expect_err(
        "compatible: wrapper must not connect to a pre-0.2.0 server for a retire probe",
    );
    assert_eq!(accept_err.kind(), io::ErrorKind::WouldBlock, "{row}");
}

#[test]
fn a_slow_shutdown_if_idle_reply_keeps_waiting_instead_of_refusing() {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::os::unix::net::UnixListener;
    use std::sync::mpsc;

    let mut e = Env::new("skew-slow");
    let sock = e.dir.join("s");
    let id_path = e.dir.join("s.identity.json");
    let listener = UnixListener::bind(&sock).unwrap();

    let dummy = Command::new("sleep")
        .arg("60")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let old_pid = dummy.id() as i32;
    e.server = Some(dummy);

    let id = serde_json::json!({
        "pid": old_pid,
        "version": "0.8.13",
        "protocol": 1,
        "exe": e.other.display().to_string(),
        "sock": sock.display().to_string(),
    });
    fs::write(&id_path, id.to_string()).unwrap();
    let handoff_log = spy_exe(&e);

    // Model a loaded 0.8.13 server: the first SHUTDOWN_IF_IDLE probe times out without a reply,
    // subsequent probes reply BUSY while busy, and once unblocked it removes its socket and
    // replies BYE so the wrapper can replace it.
    let (unblock_tx, unblock_rx) = mpsc::channel::<()>();
    let srv_sock = sock.clone();
    let srv_id_path = id_path.clone();
    let srv = std::thread::spawn(move || {
        let mut held = Vec::new();
        let mut timed_out_once = false;
        let mut unblocked = false;
        loop {
            let (mut stream, _) = listener.accept().unwrap();
            let mut line = String::new();
            BufReader::new(stream.try_clone().unwrap())
                .read_line(&mut line)
                .unwrap();
            match line.trim() {
                "SHUTDOWN_IF_IDLE" => {
                    if !timed_out_once {
                        timed_out_once = true;
                        held.push(stream);
                        continue;
                    }
                    if !unblocked && unblock_rx.try_recv().is_ok() {
                        unblocked = true;
                    }
                    if unblocked {
                        let _ = fs::remove_file(&srv_sock);
                        let _ = fs::remove_file(&srv_id_path);
                        let _ = stream.write_all(b"BYE\n");
                        break;
                    }
                    let _ = stream.write_all(b"BUSY\n");
                }
                "WATCH" => {
                    let _ =
                        stream.write_all(b"{\"snapshot\":{\"supervised\":false,\"running\":[]}}\n");
                }
                other => panic!("unexpected probe frame: {other:?}"),
            }
        }
    });

    let mut waiter = e
        .nicely(
            Path::new(NICELY),
            &[
                "--cpus",
                "1",
                "--container-mem",
                "1G",
                "--",
                "echo",
                "ran-after-slow-reply",
            ],
        )
        .env("NICELY_TEST_RETIRE_MS", "50")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut err_reader = BufReader::new(waiter.stderr.take().unwrap());
    let mut first_line = String::new();
    err_reader.read_line(&mut first_line).unwrap();
    assert_eq!(
        first_line.trim(),
        format!(
            "nicely: server {old_pid} is 0.8.13, older than this request needs (--container-mem ≥ 0.8.14); waiting for it to go idle to replace it"
        ),
        "slow reply must keep waiting rather than refuse: {first_line:?}"
    );

    unblock_tx.send(()).unwrap();
    srv.join().unwrap();

    let mut rest_err = String::new();
    err_reader.read_to_string(&mut rest_err).unwrap();
    let out = waiter.wait_with_output().unwrap();
    assert!(out.status.success(), "rest stderr: {rest_err}");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "ran-after-slow-reply"
    );
    assert!(rest_err.trim().is_empty(), "extra stderr: {rest_err:?}");
    assert!(!handoff_log.exists(), "old binary must never receive argv");
    let new_id = e.identity().expect("replacement server identity");
    assert_ne!(new_id["pid"], old_pid);
    assert_eq!(new_id["exe"], canonical(Path::new(NICELY)));
}
