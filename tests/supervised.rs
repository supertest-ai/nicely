//! `nicely serve --supervised` and `supervised = true`: a supervisor (systemd, pitchfork, launchd)
//! owns the server. It stays up, nothing starts or retires a server, and it takes over from a
//! server a wrapper or `nicely ensure` started.
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

/// The wire protocol the server on `sock` says it speaks, from its identity beside the socket.
fn proto(sock: &Path) -> u64 {
    let id = fs::read_to_string(format!("{}.identity.json", sock.display())).unwrap();
    serde_json::from_str::<serde_json::Value>(&id).unwrap()["protocol"]
        .as_u64()
        .unwrap()
}

#[path = "support/reap.rs"]
mod reap;

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";
/// A task asking for 1..8 CPUs: the pool (3) when governed, the machine (8) when not.
const TASK: &[&str] = &["--cpus", "1..8", "--", "sh", "-c", "echo {cpus}"];

/// A runtime, state and config dir. Kills every server a test started there.
struct Env {
    dir: PathBuf,
    servers: Vec<Child>,
    reaper: reap::Reaper,
}

impl Env {
    /// `config` is the config file's contents.
    fn new(tag: &str, config: &str) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("nsv-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("config/nicely")).unwrap();
        fs::write(dir.join("config/nicely/config.toml"), config).unwrap();
        Env {
            dir,
            servers: Vec::new(),
            reaper: reap::Reaper::new(),
        }
    }

    fn sock(&self) -> PathBuf {
        self.dir.join("s")
    }

    fn nicely(&self, exe: &Path, args: &[&str]) -> Command {
        let mut c = Command::new(exe);
        c.args(args)
            .env_remove("NICELY")
            .env_remove("NICELY_SUPERVISED")
            .env("XDG_CONFIG_HOME", self.dir.join("config"))
            .env("NICELY_SOCK", self.sock())
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("XDG_STATE_HOME", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .env("NICELY_TEST_MISE", self.dir.join("no-mise"))
            .env("NICELY_SERVE_ARGS", "--pool 3")
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_GROUP")
            .env_remove("NICELY_HANDOFF")
            .env_remove("NICELY_TEST_VERSION")
            .current_dir(&self.dir);
        self.reaper.adopt(&mut c);
        c
    }

    /// Starts `nicely serve ARGS` as a supervisor would, and waits until it answers.
    fn serve(&mut self, exe: &Path, args: &[&str]) -> i32 {
        let mut c = self.nicely(exe, &[&["serve"], args].concat());
        let child = c.stderr(Stdio::null()).spawn().unwrap();
        let pid = child.id() as i32;
        self.servers.push(child);
        until("the server answers", || {
            self.server_pid() == Some(pid) && UnixStream::connect(self.sock()).is_ok()
        });
        pid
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

    fn identity(&self) -> serde_json::Value {
        serde_json::from_str(&fs::read_to_string(self.dir.join("s.identity.json")).unwrap())
            .unwrap()
    }

    /// Sends one request line and reads the one-line reply.
    fn ask(&self, line: &str) -> String {
        let mut s = UnixStream::connect(self.sock()).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        writeln!(s, "{line}").unwrap();
        let mut reply = String::new();
        BufReader::new(s).read_line(&mut reply).unwrap();
        reply.trim().to_string()
    }

    /// A governed task: what width it ran at, and what it said on stderr.
    fn task(&self, exe: &Path) -> (String, String) {
        let out = self
            .nicely(exe, TASK)
            .env("NICELY", "1")
            .env("NICELY_TEST_START_MS", "300")
            .output()
            .unwrap();
        let cpus = String::from_utf8_lossy(&ok(&out)).trim().to_string();
        (cpus, String::from_utf8_lossy(&out.stderr).into_owned())
    }

    /// Another copy of nicely: a different executable, as another version would be.
    fn other(&self) -> PathBuf {
        let other = self.dir.join("other-nicely");
        // `cp`, not fs::copy: see tests/ensure.rs (ETXTBSY on Linux).
        assert!(
            Command::new("cp")
                .arg(NICELY)
                .arg(&other)
                .status()
                .unwrap()
                .success()
        );
        other
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        for s in &mut self.servers {
            let _ = s.kill();
            let _ = s.wait();
        }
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

const SUPERVISED: &str = "govern = true\nsupervised = true\n";

#[test]
fn a_supervised_server_refuses_to_shut_down_and_says_it_is_supervised() {
    let mut e = Env::new("refuse", "");
    let pid = e.serve(Path::new(NICELY), &["--supervised", "--pool", "3"]);
    assert_ne!(e.ask("SHUTDOWN_IF_IDLE"), "BYE");
    assert!(alive(pid));
    assert_eq!(e.server_pid(), Some(pid));
    assert_eq!(e.status()["supervised"], true);
    assert_eq!(e.identity()["supervised"], true);
    let text = ok(&e.nicely(Path::new(NICELY), &["status"]).output().unwrap());
    assert!(
        String::from_utf8_lossy(&text).contains("supervised"),
        "{}",
        String::from_utf8_lossy(&text)
    );
    // And it still governs.
    assert_eq!(e.task(Path::new(NICELY)).0, "3");
}

#[test]
fn a_supervised_server_asked_to_retire_finishes_its_task_then_exits() {
    let mut e = Env::new("retire", SUPERVISED);
    let pid = e.serve(Path::new(NICELY), &["--supervised", "--pool", "3"]);
    let go = e.dir.join("go");
    let wait_for_go = format!("while [ ! -f {} ]; do sleep 0.02; done", go.display());
    let task = e
        .nicely(
            Path::new(NICELY),
            &["--cpus", "1", "--", "sh", "-c", &wait_for_go],
        )
        .env("NICELY", "1")
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    until("the task is granted", || {
        e.status()["running"]
            .as_array()
            .is_some_and(|r| r.len() == 1)
    });

    let out = e
        .nicely(Path::new(NICELY), &["retire", "--when-idle"])
        .output()
        .unwrap();
    ok(&out);
    assert!(alive(pid), "left with a task granted");
    assert!(e.status()["retire_requested_ms"].is_u64(), "status says so");

    fs::write(&go, "").unwrap();
    assert!(task.wait_with_output().unwrap().status.success());
    let server = e.servers.last_mut().unwrap();
    until("the server exits", || server.try_wait().unwrap().is_some());
    assert!(server.wait().unwrap().success(), "a clean exit");
}

#[test]
fn an_unsupervised_server_says_it_is_not_supervised() {
    let mut e = Env::new("plain", "");
    e.serve(Path::new(NICELY), &["--pool", "3"]);
    assert_eq!(e.status()["supervised"], false);
    assert!(e.identity().get("supervised").is_none_or(|v| v == false));
}

#[test]
fn a_supervised_wrapper_with_no_server_waits_then_runs_ungoverned_and_starts_nothing() {
    let e = Env::new("wait", SUPERVISED);
    let t = Instant::now();
    let (cpus, err) = e.task(Path::new(NICELY));
    assert!(t.elapsed() >= Duration::from_millis(300), "it didn't wait");
    assert_eq!(cpus, "8", "ungoverned at the off width");
    assert!(err.contains("ungoverned"), "{err}");
    assert!(err.contains("supervised"), "says why it waited: {err}");
    assert_eq!(e.server_pid(), None, "a wrapper started a server");
    assert!(UnixStream::connect(e.sock()).is_err());
}

#[test]
fn a_supervised_wrapper_is_governed_by_a_server_the_supervisor_brings_back_while_it_waits() {
    let mut e = Env::new("back", SUPERVISED);
    let wrapper = e
        .nicely(Path::new(NICELY), TASK)
        .env("NICELY", "1")
        .env("NICELY_TEST_START_MS", "60000")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    e.serve(Path::new(NICELY), &["--supervised", "--pool", "3"]);
    let out = wrapper.wait_with_output().unwrap();
    assert_eq!(String::from_utf8_lossy(&ok(&out)).trim(), "3", "governed");
}

#[test]
fn nicely_ensure_never_starts_a_server_when_supervised() {
    let mut e = Env::new("ensure", SUPERVISED);
    let out = e.nicely(Path::new(NICELY), &["ensure"]).output().unwrap();
    assert!(!out.status.success(), "{out:?}");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("supervised"), "{err}");
    assert_eq!(e.server_pid(), None, "ensure started a server");

    // NICELY_SUPERVISED=0 wins over the file.
    let out = e
        .nicely(Path::new(NICELY), &["ensure"])
        .env("NICELY_SUPERVISED", "0")
        .output()
        .unwrap();
    ok(&out);
    let started = e.server_pid().expect("ensure started a server");
    unsafe { libc::kill(started, libc::SIGKILL) };
    until("the started server is gone", || !alive(started));

    let pid = e.serve(Path::new(NICELY), &["--supervised", "--pool", "3"]);
    ok(&e.nicely(Path::new(NICELY), &["ensure"]).output().unwrap());
    assert_eq!(e.server_pid(), Some(pid));
}

#[test]
fn supervised_serve_takes_over_from_an_idle_unsupervised_server() {
    let mut e = Env::new("takeover", "");
    let old = e.serve(Path::new(NICELY), &["--pool", "2", "--idle-exit", "0"]);
    let new = e.serve(Path::new(NICELY), &["--supervised", "--pool", "3"]);
    assert_ne!(new, old);
    until("the old server exits", || {
        e.servers[0].try_wait().unwrap().is_some()
    });
    let snap = e.status();
    assert_eq!(snap["supervised"], true);
    assert_eq!(snap["cpus_pool"], 3);
}

/// `nicely serve ARGS` as a supervisor would start it, run to its exit.
fn serve_exit(e: &Env, args: &[&str]) -> Option<i32> {
    e.nicely(Path::new(NICELY), &[&["serve"], args].concat())
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .code()
}

#[test]
fn supervised_serve_leaves_a_busy_or_supervised_server_alone_and_exits_75() {
    let mut e = Env::new("busy", "");
    let old = e.serve(Path::new(NICELY), &["--pool", "2", "--idle-exit", "0"]);
    // A task holds a grant.
    let ready = e.dir.join("ready");
    let mut task = e
        .nicely(
            Path::new(NICELY),
            &[
                "--cpus",
                "1",
                "--",
                "sh",
                "-c",
                &format!("touch {}; sleep 60", ready.display()),
            ],
        )
        .env("NICELY", "1")
        .spawn()
        .unwrap();
    until("the task runs", || ready.exists());
    assert_eq!(serve_exit(&e, &["--supervised"]), Some(75));
    assert!(alive(old));
    assert_eq!(e.server_pid(), Some(old));
    let _ = task.kill();
    let _ = task.wait();

    let mut e = Env::new("both", "");
    let first = e.serve(Path::new(NICELY), &["--supervised", "--pool", "2"]);
    assert_eq!(serve_exit(&e, &["--supervised"]), Some(75));
    assert!(alive(first));
    assert_eq!(e.server_pid(), Some(first));
}

#[test]
fn a_newer_wrapper_is_governed_through_an_older_supervised_servers_binary() {
    // With and without the supervised setting: without it, the wrapper asks the older server to
    // retire, as any newer wrapper does, and is refused.
    for config in ["govern = true\n", SUPERVISED] {
        let mut e = Env::new("newer", config);
        let other = e.other();
        let older = "0.2.0";
        let mut serve = e.nicely(&other, &["serve", "--supervised", "--pool", "3"]);
        serve.env("NICELY_TEST_VERSION", older);
        e.servers.push(serve.stderr(Stdio::null()).spawn().unwrap());
        let pid = e.servers[0].id() as i32;
        until("the older server answers", || {
            e.server_pid() == Some(pid) && UnixStream::connect(e.sock()).is_ok()
        });
        let (cpus, err) = e.task(Path::new(NICELY));
        assert_eq!(cpus, "3", "governed: {err}");
        assert!(!err.contains("ungoverned"), "{err}");
        assert!(alive(pid), "the older supervised server was retired");
        assert_eq!(e.identity()["version"], older);
    }
}

#[test]
fn a_queued_wrapper_requeues_on_the_server_that_replaces_a_stopped_one() {
    // A supervisor restarts the server (an upgrade) while a task waits in its queue: the task is
    // governed by the new server, not failed.
    let mut e = Env::new("requeue", SUPERVISED);
    let old = e.serve(Path::new(NICELY), &["--supervised", "--pool", "3"]);
    let spawn = |args: &[&str]| {
        e.nicely(Path::new(NICELY), args)
            .env("NICELY", "1")
            .env("NICELY_TEST_START_MS", "60000")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    // Holds the whole pool, so the next task queues.
    let holder = spawn(&["--cpus", "3", "--", "sleep", "2"]);
    until("the holder is granted", || {
        e.status()["running"]
            .as_array()
            .is_some_and(|r| !r.is_empty())
    });
    let queued = spawn(TASK);
    until("the task queues", || {
        e.status()["queue"]
            .as_array()
            .is_some_and(|q| !q.is_empty())
    });
    unsafe { libc::kill(old, libc::SIGTERM) };
    e.servers.pop().unwrap().wait().unwrap(); // reaped: the old server is gone
    e.serve(Path::new(NICELY), &["--supervised", "--pool", "3"]);
    let out = queued.wait_with_output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&ok(&out)).trim(),
        "3",
        "governed by the new server"
    );
    ok(&holder.wait_with_output().unwrap());
}

/// Every `task` record in this env's event log.
fn task_records(e: &Env) -> Vec<serde_json::Value> {
    let state = e.dir.join("nicely");
    let mut out = Vec::new();
    for entry in fs::read_dir(state).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("events-") && name.ends_with(".jsonl") {
            for line in fs::read_to_string(entry.path()).unwrap_or_default().lines() {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(line)
                    && v["kind"] == "task"
                {
                    out.push(v);
                }
            }
        }
    }
    out
}

fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Holds the whole pool from a raw connection until dropped.
fn hold_pool(e: &Env) -> UnixStream {
    let mut s = UnixStream::connect(e.sock()).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    writeln!(
        s,
        "WANT 3 3 0 0 gate 0 hold task=hold run=hold pid=1 enforce=watchdog wait=1 proto={}",
        proto(&e.sock())
    )
    .unwrap();
    let mut reply = String::new();
    BufReader::new(s.try_clone().unwrap())
        .read_line(&mut reply)
        .unwrap();
    assert!(reply.starts_with("GRANT 3 "), "{reply:?}");
    s
}

fn release(mut s: UnixStream) {
    let _ = writeln!(s, "DONE");
    let _ = writeln!(s, "EXIT 0 1");
}

fn queued(e: &Env) -> usize {
    e.status()["queue"].as_array().map_or(0, |q| q.len())
}

#[test]
fn queued_tasks_keep_their_arrival_order_across_a_server_restart() {
    // The second case also hands the queued wrappers off to the replacement's binary, so their
    // original arrival crosses the exec.
    for (sched, hand_off) in [("fifo", false), ("group", true)] {
        let mut e = Env::new(&format!("order-{sched}"), SUPERVISED);
        let old = e.serve(
            Path::new(NICELY),
            &["--supervised", "--pool", "3", "--sched", sched],
        );
        let order = e.dir.join("order");
        let holder = hold_pool(&e);
        let spawn = |name: &str| {
            let cmd = format!("echo {name} >> {}", order.display());
            e.nicely(
                Path::new(NICELY),
                &["--cpus", "3", "--key", name, "--", "sh", "-c", &cmd],
            )
            .env("NICELY", "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
        };
        let before_first = wall_ms();
        let first = spawn("first");
        until("the first task queues", || queued(&e) == 1);
        let second = spawn("second");
        until("the second task queues", || queued(&e) == 2);

        // Both wrappers sleep through the restart, so the replacement hears them in reverse.
        for w in [&first, &second] {
            unsafe { libc::kill(w.id() as i32, libc::SIGSTOP) };
        }
        unsafe { libc::kill(old, libc::SIGTERM) };
        e.servers.pop().unwrap().wait().unwrap();
        drop(holder);
        let exe = if hand_off {
            e.other()
        } else {
            PathBuf::from(NICELY)
        };
        let restarted = wall_ms();
        e.serve(&exe, &["--supervised", "--pool", "3", "--sched", sched]);
        let holder = hold_pool(&e);
        unsafe { libc::kill(second.id() as i32, libc::SIGCONT) };
        until("the second task asks again", || queued(&e) == 1);
        unsafe { libc::kill(first.id() as i32, libc::SIGCONT) };
        until("the first task asks again", || queued(&e) == 2);
        release(holder);

        let out_first = first.wait_with_output().unwrap();
        let out_second = second.wait_with_output().unwrap();
        ok(&out_first);
        ok(&out_second);
        assert_eq!(
            fs::read_to_string(&order)
                .unwrap()
                .lines()
                .collect::<Vec<_>>(),
            ["first", "second"],
            "{sched}: the replacement server kept the original order"
        );

        let mut records = Vec::new();
        until("both tasks are recorded", || {
            records = task_records(&e)
                .into_iter()
                .filter(|r| r["task"] == "first" || r["task"] == "second")
                .collect();
            records.len() == 2
        });
        for r in &records {
            let arrival = r["arrival_ms"].as_u64().unwrap();
            let wait = r["wait_ms"].as_u64().unwrap();
            assert_eq!(r["reattached"], true, "{sched}: {r}");
            assert!(
                (before_first..restarted).contains(&arrival),
                "{sched}: arrival is the original one: {r}"
            );
            // `restarted`, not the release instant: start_ms adds a ms-truncated monotonic delta to wall
            // time, so it can land 1-2 ms before the release instant.
            assert!(
                arrival + wait >= restarted,
                "{sched}: the wait spans the restart: {r}"
            );
        }
    }
}
