//! The server's lifecycle: its identity file, a clean exit on SIGTERM, exiting when idle, and
//! SHUTDOWN_IF_IDLE, which it honours only with nothing granted or waiting.
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileTypeExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

#[path = "support/lease.rs"]
mod lease;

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
        Self::start(tag, serve_args, machine, false)
    }

    fn start(tag: &str, serve_args: &[&str], machine: &str, trace: bool) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("nl-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let server = spawn_server(&dir, serve_args, machine, trace);
        let e = Env { dir, server };
        e.listening(0);
        e
    }

    /// Starts a replacement server on the same socket, as a waiting wrapper would.
    fn respawn(&mut self, serve_args: &[&str]) {
        let before = self.serving_lines().len();
        self.server = spawn_server(&self.dir, serve_args, MACHINE, false);
        self.listening(before);
    }

    /// The server's `nicely: serving` lines so far. It prints one once its socket listens, after
    /// it has written its identity. The socket file exists before then, and a connection to it
    /// is refused, so its existence is no sign of a listening server. A probe connection would
    /// count as a client and delay an idle exit, so the line is the sign. Stderr is unbuffered,
    /// so only a line with its newline is complete.
    fn serving_lines(&self) -> Vec<String> {
        fs::read_to_string(self.dir.join("server.stderr"))
            .unwrap_or_default()
            .split_inclusive('\n')
            .filter(|l| l.starts_with("nicely: serving ") && l.ends_with('\n'))
            .map(str::to_string)
            .collect()
    }

    /// Waits for the server started after `before` serving lines to listen.
    fn listening(&self, before: usize) {
        until(30, "the server listens", || {
            self.serving_lines().len() > before
        });
    }

    /// Asks the server to shut down once it's idle. The server counts a client until it has read
    /// the end of its connection, which may come after the client has exited, so it answers BUSY
    /// until then.
    fn retire(&self) {
        let mut reply = String::new();
        until(30, "the server sees its last client go", || {
            reply = self.ask("SHUTDOWN_IF_IDLE");
            reply != "BUSY"
        });
        assert_eq!(reply, "BYE");
    }

    fn identity(&self) -> Option<serde_json::Value> {
        serde_json::from_str(&fs::read_to_string(self.dir.join("nicely/server.json")).ok()?).ok()
    }

    /// The wire protocol the server says it speaks.
    fn proto(&self) -> u64 {
        self.identity().unwrap()["protocol"].as_u64().unwrap()
    }

    fn nicely(&self, args: &[&str]) -> Command {
        let mut c = Command::new(NICELY);
        c.args(args)
            .env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
            .env_remove("NICELY_SERVE_ARGS")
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

fn spawn_server(dir: &Path, serve_args: &[&str], machine: &str, trace: bool) -> Child {
    let mut command = Command::new(NICELY);
    if trace {
        command.env("NICELY_OTEL_TRACES_FILE", dir.join("spans.jsonl"));
    } else {
        command.env_remove("NICELY_OTEL_TRACES_FILE");
    }
    let stderr = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("server.stderr"))
        .unwrap();
    command
        .args(["serve", "--no-feedback"])
        .args(serve_args)
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", dir)
        .env("XDG_STATE_HOME", dir)
        .env("NICELY_LOG", dir.join("server.jsonl"))
        .env("NICELY_TEST_MACHINE", machine)
        .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
        .env_remove("NICELY_SERVE_ARGS")
        .stderr(stderr)
        .spawn()
        .unwrap()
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
fn a_socket_that_cannot_be_bound_is_named_in_the_error() {
    let dir = PathBuf::from("/tmp").join(format!("nl-sockbind-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    // A non-empty directory where the socket belongs can't be removed or bound over.
    fs::create_dir_all(dir.join("s/occupied")).unwrap();
    let sock = dir.join("s");
    let out = Command::new(NICELY)
        .arg("serve")
        .env("NICELY_SOCK", &sock)
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env_remove("NICELY_SERVE_ARGS")
        .env_remove("NICELY_LOG")
        .output()
        .unwrap();
    fs::remove_dir_all(&dir).unwrap();
    assert!(!out.status.success(), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(&sock.display().to_string()),
        "the bind error doesn't name the socket: {stderr}"
    );
}

/// The wrapper's side of `start_server`: wait on `<sock>.start`, then the server lock must be
/// free, or a replacement it spawns now would find a server "already running" (exit 75).
fn start_lock_implies_server_lock_free(sock: &Path) {
    let start = fs::File::create(sock.with_extension("start")).unwrap();
    assert_eq!(
        unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(&start), libc::LOCK_EX) },
        0
    );
    let lock = fs::OpenOptions::new()
        .write(true)
        .open(sock.with_extension("lock"))
        .unwrap();
    let free = unsafe {
        libc::flock(
            std::os::fd::AsRawFd::as_raw_fd(&lock),
            libc::LOCK_EX | libc::LOCK_NB,
        )
    } == 0;
    assert!(free, "<sock>.start was released while <sock>.lock was held");
}

fn retire_and_replace(tag: &str, status_http: bool) {
    for round in 0..5 {
        // The server binds its own status port: one picked here and released could be taken
        // before the server binds it.
        let mut args = vec!["--pool", "2"];
        if status_http {
            args.extend(["--status-http", "127.0.0.1:0"]);
        }
        let mut e = Env::new(&format!("{tag}{round}"), &args);
        e.retire();
        start_lock_implies_server_lock_free(&e.dir.join("s"));
        assert!(e.exited(30).success());

        // The replacement a waiting wrapper spawns comes up governing. (That a retiring server
        // frees its status address for it is `shutdown_if_idle_releases_status_http_port_before_bye`
        // in tests/http_status.rs.)
        e.respawn(&args);
        if status_http {
            // It serves status over HTTP, at the address its serving line gives.
            let serving = e.serving_lines().pop().unwrap();
            let addr = serving
                .split_once("status http http://")
                .and_then(|(_, url)| url.split_once('/'))
                .unwrap_or_else(|| panic!("serving without HTTP status: {serving}"))
                .0;
            let mut http = std::net::TcpStream::connect(addr).unwrap();
            write!(http, "GET /v1/status HTTP/1.0\r\n\r\n").unwrap();
            let mut reply = String::new();
            http.read_to_string(&mut reply).unwrap();
            assert!(reply.starts_with("HTTP/1.1 200 "), "{reply}");
        }
        let ran = e.nicely(&["--cpus", "1", "--", "true"]).output().unwrap();
        assert!(ran.status.success(), "{ran:?}");
        e.retire();
        assert!(e.exited(30).success());
    }
}

#[test]
fn a_retiring_server_frees_its_lock_before_its_start_lock() {
    retire_and_replace("retire", false);
}

#[test]
fn a_retiring_server_with_status_http_frees_its_lock_before_its_start_lock() {
    retire_and_replace("retireh", true);
}

#[test]
fn a_server_that_cannot_publish_its_identity_never_leaves_a_socket() {
    let dir = PathBuf::from("/tmp").join(format!("nl-ident-{}", std::process::id()));
    fs::create_dir_all(dir.join("s.identity.json")).unwrap();
    let sock = dir.join("s");
    let out = Command::new(NICELY)
        .arg("serve")
        .env("NICELY_SOCK", &sock)
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env_remove("NICELY_LOG")
        .output()
        .unwrap();
    let left_socket = sock.exists();
    fs::remove_dir_all(&dir).unwrap();
    assert!(!out.status.success(), "{out:?}");
    assert!(
        !left_socket,
        "the server published a socket with no identity"
    );
}

#[test]
fn stopping_the_server_leaves_a_granted_command_running() {
    let mut e = Env::new("term-work", &["--pool", "2"]);
    let task = e
        .nicely(&[
            "--cpus",
            "1",
            "--",
            "sh",
            "-c",
            "touch running; while [ ! -e go ]; do sleep 0.02; done; touch finished",
        ])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    until(5, "the granted command starts", || {
        e.dir.join("running").exists()
    });
    assert_eq!(
        unsafe { libc::kill(e.server.id() as i32, libc::SIGTERM) },
        0
    );
    assert!(e.exited(5).success());
    fs::write(e.dir.join("go"), "").unwrap();
    let result = task.wait_with_output().unwrap();
    assert!(result.status.success(), "{result:?}");
    assert!(e.dir.join("finished").exists());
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
fn a_server_with_idle_exit_disabled_leaves_after_its_socket_is_removed() {
    let mut e = Env::new("gone", &["--pool", "2", "--idle-exit", "0"]);
    // A wrapper can hold the start lock while it waits for this server to relinquish its socket.
    let starting = fs::File::create(e.dir.join("s.start")).unwrap();
    use std::os::fd::AsRawFd as _;
    assert_eq!(
        unsafe { libc::flock(starting.as_raw_fd(), libc::LOCK_EX) },
        0
    );
    fs::remove_file(e.dir.join("s")).unwrap();
    assert!(e.exited(5).success());
    e.cleaned_up();
}

#[test]
fn deleting_the_socket_does_not_interrupt_a_granted_command() {
    let mut e = Env::new("gone-active", &["--pool", "2", "--idle-exit", "0"]);
    let task = e
        .nicely(&[
            "--cpus",
            "1",
            "--",
            "sh",
            "-c",
            "touch running; while [ ! -e go ]; do sleep 0.02; done; touch finished",
        ])
        .spawn()
        .unwrap();
    until(5, "the granted command starts", || {
        e.dir.join("running").exists()
    });

    fs::remove_file(e.dir.join("s")).unwrap();
    let removed_at = e.log_t().unwrap_or(0);
    until(5, "the server ticks after deletion", || {
        e.log_t().is_some_and(|tick| tick > removed_at)
    });
    assert!(
        e.server.try_wait().unwrap().is_none(),
        "active grant keeps the server up"
    );
    fs::write(e.dir.join("go"), "").unwrap();
    assert!(task.wait_with_output().unwrap().status.success());
    assert!(e.dir.join("finished").exists());
    assert!(e.exited(5).success());
    e.cleaned_up();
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
    // The grant is returned when the wrapper's socket closes.
    e.retire();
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
    // Our own protocol is served, told its pid as the server sees it.
    let granted = format!("GRANT 1 0 host_pid={}", std::process::id());
    let own = format!("WANT 1 1 0 0 background 0 g task=t proto={}", e.proto());
    assert_eq!(e.ask(&own), granted);
}

#[test]
fn a_nicely_run_that_does_not_say_its_protocol_is_refused_loudly() {
    let e = Env::new("req-proto", &["--pool", "2"]);
    // A `nicely run` from before it handed off to the server's binary and said its protocol.
    let reply = e.ask("REQ 1 gate");
    assert!(reply.starts_with("ERR protocol"), "{reply}");
    assert!(reply.contains(env!("CARGO_PKG_VERSION")), "{reply}");
    let reply = e.ask("REQ 1 gate proto=99");
    assert!(reply.starts_with("ERR protocol"), "{reply}");
    assert!(reply.contains("99"), "{reply}");
    let fifo = lease::own_fifo(&e.dir.join("own.fifo"));
    let (_s, reply) = lease::ask(&e.dir.join("s"), 1, e.proto(), Some(fifo.as_raw_fd()));
    assert_eq!(reply, "GRANT 1");
}

#[test]
fn status_json_leaves_out_cpus_competing_when_an_older_server_does() {
    let e = Env::new("old-snap", &["--pool", "2"]);
    // This server's snapshot as one from before cpus_competing, served from a socket of its own.
    let mut old: serde_json::Value = serde_json::from_str(&e.ask("WATCH")).unwrap();
    let snap = old["snapshot"].as_object_mut().unwrap();
    assert!(snap.remove("cpus_competing").is_some(), "{snap:?}");
    let fake = e.dir.join("f");
    let l = std::os::unix::net::UnixListener::bind(&fake).unwrap();
    std::thread::spawn(move || {
        let (mut c, _) = l.accept().unwrap();
        // Read the request first, as a server does: a reply sent and closed before the client
        // has written `WATCH` makes that write fail with EPIPE.
        let mut line = String::new();
        BufReader::new(c.try_clone().unwrap())
            .read_line(&mut line)
            .unwrap();
        writeln!(c, "{old}").unwrap();
    });
    let out = e
        .nicely(&["status", "--json"])
        .env("NICELY_SOCK", &fake)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(json.get("cpus_outside").is_some(), "{json}");
    assert!(json.get("cpus_competing").is_none(), "{json}");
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
        line.starts_with("WANT ") && line.contains(&format!(" proto={} ", e.proto())),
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
    writeln!(s, "WANT 1 1 0 0 background 0 g task=t proto={}", e.proto()).unwrap();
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
        .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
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
            .env("XDG_CONFIG_HOME", "/nonexistent")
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
        (
            Some("mem"),
            Some("needs 500 MB, 400 MB free; 1550 MB of 2000 MB budget used outside nicely")
        ),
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

#[test]
fn a_req_without_a_fifo_of_its_own_is_refused_loudly_and_the_next_lease_gets_the_pool() {
    let e = Env::new("fifo-refused", &["--pool", "2", "--reserve", "0"]);
    let sock = e.dir.join("s");
    let plain = fs::File::create(e.dir.join("plain")).unwrap();
    for fd in [None, Some(plain.as_raw_fd())] {
        let (_s, reply) = lease::ask(&sock, 2, e.proto(), fd);
        assert!(
            reply.starts_with("ERR ") && reply.contains("FIFO"),
            "{reply:?}"
        );
    }
    let mut fifo = lease::own_fifo(&e.dir.join("own.fifo"));
    let (_s, reply) = lease::ask(&sock, 2, e.proto(), Some(fifo.as_raw_fd()));
    assert_eq!(reply, "GRANT 2", "the refused leases held nothing");
    assert_eq!(
        lease::tokens_in(&mut fifo),
        1,
        "one token beside the implicit slot"
    );
}

#[test]
fn a_lease_gets_its_tokens_through_the_fifo_its_client_made_and_unlinked() {
    let e = Env::new("fifo-own", &["--pool", "4", "--reserve", "0"]);
    let path = e.dir.join("own.fifo");
    let mut fifo = lease::own_fifo(&path);
    let s = UnixStream::connect(e.dir.join("s")).unwrap();
    lease::send(
        &s,
        &format!("REQ 3 gate proto={}", e.proto()),
        Some(fifo.as_raw_fd()),
    );
    // The client unlinks its FIFO as soon as it likes: the server holds the descriptor.
    fs::remove_file(&path).unwrap();
    let mut reply = String::new();
    BufReader::new(&s).read_line(&mut reply).unwrap();
    assert_eq!(reply.trim_end(), "GRANT 3");
    assert_eq!(lease::tokens_in(&mut fifo), 2);
    // While the lease is live: nothing under the runtime directory, the server's own included.
    let rt = e.dir.join(format!("nicely-{}", unsafe { libc::getuid() }));
    let fifos: Vec<_> = [&e.dir, &rt]
        .iter()
        .flat_map(|d| fs::read_dir(d).into_iter().flatten().flatten())
        .filter(|f| f.file_type().is_ok_and(|t| t.is_fifo()))
        .map(|f| f.path())
        .collect();
    assert!(fifos.is_empty(), "the server makes no FIFO: {fifos:?}");
}

#[test]
fn exact_replay_rejects_a_gap_marker_a_missing_first_packet_and_malformed_input() {
    let e = Env::new("replay-gap", &[]);
    assert!(!e.ask("STATUS").is_empty());
    let state = e.dir.join("nicely");
    let source = fs::read_dir(&state)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("inputs-")
        })
        .unwrap();
    let contents = fs::read_to_string(source).unwrap();
    let (header, packets) = contents.split_once('\n').unwrap();
    let checkpoint: serde_json::Value = serde_json::from_str(header).unwrap();
    let (_, tail) = packets.split_once('\n').unwrap();
    let tail = tail.lines().collect::<Vec<_>>().join("\n");
    assert!(!tail.is_empty(), "trace should include the status request");

    let fixture = e.dir.join("fixture.jsonl");
    let replay = || {
        e.nicely(&["replay", fixture.to_str().unwrap()])
            .output()
            .unwrap()
    };
    fs::write(&fixture, &contents).unwrap();
    let control = replay();
    assert!(control.status.success(), "{control:?}");

    let mut unsupported = checkpoint;
    unsupported["checkpoint_schema_version"] = u32::MAX.into();
    fs::write(&fixture, format!("{unsupported}\n{packets}")).unwrap();
    let output = replay();
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unsupported input checkpoint schema"),
        "{output:?}"
    );

    for damage in [
        "{\"input_log_gap\":\"oversized_packet\",\"seq\":1}\n",
        "",
        "{broken\n",
    ] {
        fs::write(&fixture, format!("{header}\n{damage}{tail}\n")).unwrap();
        let output = replay();
        assert!(
            !output.status.success(),
            "replay accepted {damage:?}: {output:?}"
        );
    }
}

#[test]
fn a_client_that_stops_reading_wait_updates_cannot_stop_other_requests() {
    let e = Env::new("slow-client", &["--pool", "1", "--reserve", "0"]);
    let connect = || {
        let stream = UnixStream::connect(e.dir.join("s")).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
    };

    let mut holder = BufReader::new(connect());
    writeln!(
        holder.get_mut(),
        "WANT 1 1 0 0 gate 0 g proto={}",
        e.proto()
    )
    .unwrap();
    let mut reply = String::new();
    holder.read_line(&mut reply).unwrap();
    assert!(reply.starts_with("GRANT "));

    let mut slow = connect();
    // The server sends a queued task's wait update on its next 1 s tick, however late load makes
    // that, so wait for it without a deadline.
    slow.set_read_timeout(None).unwrap();
    // The wait update includes the head's task label. Make it larger than a socket buffer.
    let label = "x".repeat(1024 * 1024);
    writeln!(
        slow,
        "WANT 1 1 0 0 gate 0 g task={label} wait=1 proto={}",
        e.proto()
    )
    .unwrap();
    slow.read_exact(&mut [0])
        .expect("server started sending the wait update");

    let mut other = BufReader::new(connect());
    writeln!(other.get_mut(), "STATUS").unwrap();
    reply.clear();
    other
        .read_line(&mut reply)
        .expect("healthy client gets its status reply");
    assert!(reply.starts_with("pool="), "{reply:?}");
}

#[test]
fn server_writes_step_and_effect_spans_to_the_configured_trace_file() {
    let e = Env::start("trace-file", &[], MACHINE, true);
    assert!(e.ask("STATUS").starts_with("pool="));
    let path = e.dir.join("spans.jsonl");
    let mut lines = Vec::new();
    until(5, "step and effect spans in the local file", || {
        let Ok(trace) = fs::read_to_string(&path) else {
            return false;
        };
        let Some((complete, _)) = trace.rsplit_once('\n') else {
            return false;
        };
        lines = complete
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        ["engine.step", "runtime.effect"].into_iter().all(|name| {
            lines.iter().any(|line: &serde_json::Value| {
                line["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["name"] == name
            })
        })
    });
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    for entry in lines {
        let resource = &entry["resourceSpans"][0];
        assert!(
            resource["resource"]["attributes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|attr| {
                    attr["key"] == "service.name" && attr["value"]["stringValue"] == "nicely"
                })
        );
        let scope = &resource["scopeSpans"][0];
        assert_eq!(scope["scope"]["name"], "nicely.engine");
        for span in scope["spans"].as_array().unwrap() {
            let start = span["startTimeUnixNano"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            let end = span["endTimeUnixNano"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            assert!(start > 0 && end >= start, "{span}");
            let attrs = span["attributes"].as_array().unwrap();
            let names: &[&str] = if span["name"] == "engine.step" {
                &["batch_id", "packets", "effects"]
            } else {
                &["batch_id"]
            };
            for key in names {
                let value = attrs.iter().find(|attr| attr["key"] == *key).unwrap();
                let count = value["value"]["stringValue"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                assert!(count > 0 || *key == "effects", "{span}");
            }
            for (key, len) in [("traceId", 32), ("spanId", 16)] {
                let id = span[key].as_str().unwrap();
                assert_eq!(id.len(), len, "{span}");
                assert!(id.bytes().all(|b| b.is_ascii_hexdigit()), "{span}");
                assert!(id.bytes().any(|b| b != b'0'), "{span}");
            }
        }
    }
}

#[test]
fn queue_aware_growth_is_reported_by_an_opted_in_server_and_its_trace_replays() {
    let mut e = Env::new("queue-growth", &["--feedback", "--queue-aware-growth"]);
    assert!(!e.ask("STATUS").is_empty());
    e.retire();
    assert!(e.exited(10).success());
    let files: Vec<_> = fs::read_dir(e.dir.join("nicely"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    let find = |prefix| {
        files
            .iter()
            .find(|p| p.file_name().unwrap().to_string_lossy().starts_with(prefix))
            .unwrap()
    };
    let events = fs::read_to_string(find("events-")).unwrap();
    assert!(
        events
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .any(|event| event["kind"] == "server_start" && event["queue_aware_growth"] == true)
    );
    let trace = find("inputs-");
    let output = e
        .nicely(&["replay", trace.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(report["batches"].as_u64().is_some_and(|n| n > 0));
}

/// A process that leads a group of its own and blocks SIGTERM, so a SIGTERM sent to it stays
/// pending. It writes its pid to `argv[2]` once ready, and on SIGUSR1 writes to `argv[1]` whether
/// a SIGTERM is pending (`pending` or `none`).
// SIGUSR1 is blocked and taken with sigwait: a handler with `pause()` loses one that lands
// between the handler's check and the `pause()` call, as a probe preempted under load can.
const SIGTERM_PROBE_PY: &str = r#"
import os, signal, sys
os.setpgrp()
signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM, signal.SIGUSR1})
with open(sys.argv[2] + ".tmp", "w") as f:
    f.write(str(os.getpid()))
os.rename(sys.argv[2] + ".tmp", sys.argv[2])
while True:
    signal.sigwait({signal.SIGUSR1})
    with open(sys.argv[1] + ".tmp", "w") as f:
        f.write("pending" if signal.SIGTERM in signal.sigpending() else "none")
    os.rename(sys.argv[1] + ".tmp", sys.argv[1])
"#;

/// Whether the probe whose pid is `pid` had a SIGTERM pending; kills it.
fn sigterm_pending(e: &Env, pid: i32) -> bool {
    let report = e.dir.join("sigterm");
    unsafe { libc::kill(pid, libc::SIGUSR1) };
    until(10, "the probe reports", || report.exists());
    unsafe { libc::kill(pid, libc::SIGKILL) };
    fs::read_to_string(&report).unwrap() == "pending"
}

#[test]
fn a_pgid_that_is_not_the_clients_own_child_is_never_signalled() {
    // A client names a process group in PGID, and when it closes without DONE the server stops
    // that group. A group that isn't led by the client's own child (here a bystander, and across
    // pid namespaces any number the client's namespace uses) must never be signalled.
    let e = Env::new("pgid-foreign", &["--pool", "2"]);
    // The bystander is not the test's child.
    let ready = e.dir.join("bystander");
    Command::new("sh")
        .args([
            "-c",
            r#"python3 -c "$0" "$1" "$2" </dev/null >/dev/null 2>&1 &"#,
        ])
        .args([
            SIGTERM_PROBE_PY,
            e.dir.join("sigterm").to_str().unwrap(),
            ready.to_str().unwrap(),
        ])
        .status()
        .unwrap();
    until(10, "the bystander is ready", || ready.exists());
    let bystander: i32 = fs::read_to_string(&ready).unwrap().parse().unwrap();

    let mut s = UnixStream::connect(e.dir.join("s")).unwrap();
    writeln!(s, "WANT 1 1 0 0 background 0 g task=t proto={}", e.proto()).unwrap();
    let mut reply = String::new();
    BufReader::new(s.try_clone().unwrap())
        .read_line(&mut reply)
        .unwrap();
    assert!(reply.starts_with("GRANT 1 "), "{reply}");
    writeln!(s, "PGID {bystander}").unwrap();
    drop(s); // no DONE: the server reclaims the grant and stops the task's process group
    // The grant is held until the stop settles, so an idle server has already acted.
    until(30, "the server reclaims the grant", || {
        e.ask("SHUTDOWN_IF_IDLE") != "BUSY"
    });
    assert!(
        !sigterm_pending(&e, bystander),
        "the server signalled a process group the client doesn't lead"
    );
}

#[test]
fn a_pgid_read_after_its_client_died_still_stops_the_clients_command() {
    let e = Env::new("pgid-late", &["--pool", "2"]);
    assert!(late_pgid_signals_group(&e, true));
}

#[test]
fn a_pgid_without_a_start_time_read_after_its_client_died_is_not_signalled() {
    let e = Env::new("pgid-late-no-start", &["--pool", "2"]);
    assert!(
        !late_pgid_signals_group(&e, false),
        "the server signalled a late PGID without a reported start time"
    );
}

fn late_pgid_signals_group(e: &Env, with_start: bool) -> bool {
    // A wrapper killed just after it reports PGID has exited, and its command is reparented, by the
    // time the server reads the line. A helper holding the connection writes it once the client
    // has exited, and the client stays an unreaped zombie meanwhile.
    let client_py = r#"
import os, socket, subprocess, sys, time
sock, probe, report, ready, with_start = sys.argv[1:]
def start_time(pid):
    if sys.platform == "darwin":
        import ctypes
        buf = ctypes.create_string_buffer(1024)
        assert ctypes.CDLL(None).proc_pid_rusage(pid, 4, buf) == 0  # RUSAGE_INFO_V4
        return int.from_bytes(buf.raw[80:88], "little")  # ri_proc_start_abstime
    stat = open(f"/proc/{pid}/stat").read()
    return int(stat[stat.rindex(")") + 2:].split()[19])
s = socket.socket(socket.AF_UNIX)
s.connect(sock)
s.sendall(f"WANT 1 1 0 0 background 0 g task=t proto={os.environ['WIRE_PROTO']}\n".encode())
assert s.makefile("rb").readline().startswith(b"GRANT ")
pgid = subprocess.Popen([sys.executable, "-c", probe, report, ready]).pid
while not os.path.exists(ready):
    time.sleep(0.01)
start = f" {start_time(pgid)}" if with_start == "1" else ""
client = os.getpid()
if os.fork() == 0:
    while os.getppid() == client:
        time.sleep(0.01)
    s.sendall(f"PGID {pgid}{start}\n".encode())
    open(ready + "-sent", "w").close()
    os._exit(0)
os._exit(0)
"#;
    let ready = e.dir.join("command");
    let mut client = Command::new("python3")
        .args(["-c", client_py])
        .env("WIRE_PROTO", e.proto().to_string())
        .arg(e.dir.join("s"))
        .args([
            SIGTERM_PROBE_PY,
            e.dir.join("sigterm").to_str().unwrap(),
            ready.to_str().unwrap(),
        ])
        .arg(if with_start { "1" } else { "0" })
        .spawn()
        .unwrap();
    until(30, "the helper sends the PGID", || {
        e.dir.join("command-sent").exists()
    });
    until(30, "the server reclaims the grant", || {
        e.ask("SHUTDOWN_IF_IDLE") != "BUSY"
    });
    let command: i32 = fs::read_to_string(&ready).unwrap().parse().unwrap();
    let signalled = sigterm_pending(e, command);
    assert!(client.wait().unwrap().success()); // reaped only now
    signalled
}
