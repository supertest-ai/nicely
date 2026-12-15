//! System mode (ADR 0002 §1): `/etc/nicely/config.toml` names a host-wide server's socket. Its
//! settings win over the user's config and environment, no wrapper or `nicely ensure` starts or
//! retires a server, and a server counts as alive only if its socket answers. Test builds read the
//! file from `NICELY_TEST_SYSTEM_CONFIG`.
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

#[path = "support/lease.rs"]
mod lease;

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
const MACHINE: &str = "cpus=8,mem_avail=16000";
/// A task asking for 1..8 CPUs: the pool (3) when governed, the machine (8) when not.
const TASK: &[&str] = &["--cpus", "1..8", "--", "sh", "-c", "echo {cpus}"];

/// A runtime, state and config dir, with a system config naming `run/nicely.sock` when `system`.
struct Env {
    dir: PathBuf,
    system: bool,
    machine: &'static str,
    servers: Vec<Child>,
}

impl Env {
    fn new(tag: &str, system: bool) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("nsm-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("config/nicely")).unwrap();
        fs::create_dir_all(dir.join("run")).unwrap();
        fs::write(dir.join("config/nicely/config.toml"), "govern = true\n").unwrap();
        let sock = dir.join("run/nicely.sock");
        fs::write(
            dir.join("system.toml"),
            format!("socket = \"{}\"\nsupervised = true\n", sock.display()),
        )
        .unwrap();
        Env {
            dir,
            system,
            machine: MACHINE,
            servers: Vec::new(),
        }
    }

    /// The socket the system config names.
    fn sock(&self) -> PathBuf {
        self.dir.join("run/nicely.sock")
    }

    /// The socket `NICELY_SOCK` names.
    fn env_sock(&self) -> PathBuf {
        self.dir.join("s")
    }

    /// The unit's state directory, as systemd names it in `$STATE_DIRECTORY`.
    fn state_directory(&self) -> PathBuf {
        self.dir.join("lib/nicely")
    }

    /// systemd.exec(5): one entry per `StateDirectory=`, colon-separated.
    fn state_directory_env(&self) -> String {
        format!(
            "{}:{}",
            self.dir.join("lib/other").display(),
            self.state_directory().display()
        )
    }

    /// Where a per-user server keeps its state: `$XDG_STATE_HOME/nicely`.
    fn xdg_state(&self) -> PathBuf {
        self.dir.join("nicely")
    }

    fn system_file(&self) -> PathBuf {
        self.dir.join(if self.system {
            "system.toml"
        } else {
            "no-system.toml"
        })
    }

    fn nicely(&self, exe: &Path, args: &[&str]) -> Command {
        let mut c = Command::new(exe);
        c.args(args)
            .env_remove("NICELY")
            .env_remove("NICELY_SUPERVISED")
            .env("NICELY_TEST_SYSTEM_CONFIG", self.system_file())
            .env("XDG_CONFIG_HOME", self.dir.join("config"))
            .env("NICELY_SOCK", self.env_sock())
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("XDG_STATE_HOME", &self.dir)
            .env("STATE_DIRECTORY", self.state_directory_env())
            .env_remove("RUNTIME_DIRECTORY")
            .env("NICELY_CGROUP", "0")
            .env("NICELY_TEST_MACHINE", self.machine)
            .env("NICELY_TEST_MISE", self.dir.join("no-mise"))
            .env("NICELY_SERVE_ARGS", "--pool 3")
            .env("NICELY_TEST_START_MS", "300")
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_GROUP")
            .env_remove("NICELY_HANDOFF")
            .env_remove("NICELY_TEST_VERSION")
            .current_dir(&self.dir);
        c
    }

    /// Starts `nicely serve --supervised --pool 3` as the system unit would, under a umask that
    /// keeps everything from the group, and waits until it answers on `sock`.
    fn serve(&mut self, sock: &Path) {
        let mut c = self.nicely(Path::new("sh"), &[]);
        c.args(["-c", "umask 077; exec \"$0\" \"$@\"", NICELY])
            .args(["serve", "--supervised", "--pool", "3"]);
        let child = c.stderr(Stdio::null()).spawn().unwrap();
        self.servers.push(child);
        until("the server answers", || UnixStream::connect(sock).is_ok());
    }

    /// A governed task: what width it ran at, and what it said on stderr.
    fn task(&self) -> (String, String) {
        let out = self.nicely(Path::new(NICELY), TASK).output().unwrap();
        (
            String::from_utf8_lossy(&ok(&out)).trim().to_string(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        for s in &mut self.servers {
            let _ = s.kill();
            let _ = s.wait();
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

fn until(what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(60), "timed out: {what}");
        sleep(Duration::from_millis(20));
    }
}

fn mode(p: &Path) -> u32 {
    fs::metadata(p).unwrap().permissions().mode() & 0o777
}

/// Writes an executable script from a child process, so no write descriptor of ours is inherited
/// by another test's fork (ETXTBSY on Linux); see tests/handoff.rs.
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
fn the_system_socket_wins_and_nicely_sock_and_nicely_supervised_are_ignored_with_one_warning() {
    let mut e = Env::new("env", true);
    e.serve(&e.sock());
    assert!(!e.env_sock().exists(), "the server listened on NICELY_SOCK");

    let out = e
        .nicely(Path::new(NICELY), TASK)
        .env("NICELY_SUPERVISED", "0")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(
        String::from_utf8_lossy(&ok(&out)).trim(),
        "3",
        "governed: {err}"
    );
    let warned: Vec<&str> = err
        .lines()
        .filter(|l| l.contains("NICELY_SOCK") || l.contains("NICELY_SUPERVISED"))
        .collect();
    assert_eq!(warned.len(), 1, "one warning line: {err}");
    let line = warned[0];
    assert!(
        line.contains("NICELY_SOCK")
            && line.contains("NICELY_SUPERVISED")
            && line.contains(&*e.system_file().display().to_string()),
        "{line}"
    );

    // A client command reads the same socket.
    let status = ok(&e
        .nicely(Path::new(NICELY), &["status", "--json"])
        .output()
        .unwrap());
    let snap: serde_json::Value = serde_json::from_slice(&status).unwrap();
    assert_eq!(snap["cpus_pool"], 3);
}

#[test]
fn without_the_system_file_nicely_sock_still_decides() {
    let mut e = Env::new("nosys", false);
    e.serve(&e.env_sock());
    assert!(!e.sock().exists());
    let (cpus, err) = e.task();
    assert_eq!(cpus, "3", "governed: {err}");
    assert!(!err.contains("NICELY_SOCK"), "{err}");
}

#[test]
fn in_system_mode_no_wrapper_or_ensure_starts_a_server_and_the_warning_names_the_files() {
    let e = Env::new("noauto", true);
    let out = e
        .nicely(Path::new(NICELY), TASK)
        .env("NICELY_SUPERVISED", "0")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(
        String::from_utf8_lossy(&ok(&out)).trim(),
        "8",
        "ungoverned: {err}"
    );
    let line = err
        .lines()
        .find(|l| l.contains("ungoverned"))
        .unwrap_or_else(|| panic!("no ungoverned warning: {err}"));
    assert!(
        line.contains(&*e.sock().display().to_string())
            && line.contains(&*e.system_file().display().to_string()),
        "names the socket and the system config: {line}"
    );
    assert!(
        UnixStream::connect(e.sock()).is_err(),
        "a wrapper started a server"
    );
    assert!(
        UnixStream::connect(e.env_sock()).is_err(),
        "a wrapper started a server"
    );

    let out = e
        .nicely(Path::new(NICELY), &["ensure"])
        .env("NICELY_SUPERVISED", "0")
        .output()
        .unwrap();
    assert!(!out.status.success(), "{out:?}");
    assert!(
        UnixStream::connect(e.sock()).is_err(),
        "ensure started a server"
    );
    assert!(
        UnixStream::connect(e.env_sock()).is_err(),
        "ensure started a server"
    );
}

#[test]
fn the_system_server_shares_its_runtime_directory_and_socket_with_its_group() {
    let mut e = Env::new("perm", true);
    fs::set_permissions(e.dir.join("run"), fs::Permissions::from_mode(0o700)).unwrap();
    // A wrapper's own runtime directory, which no server of its user makes private here.
    let own = e.dir.join(format!("nicely-{}", unsafe { libc::getuid() }));
    fs::create_dir_all(&own).unwrap();
    fs::set_permissions(&own, fs::Permissions::from_mode(0o775)).unwrap();
    e.serve(&e.sock());
    assert_eq!(mode(&e.dir.join("run")), 0o750);
    until("the socket is the group's", || mode(&e.sock()) == 0o660);
    let identity = e.dir.join("run/nicely.sock.identity.json");
    assert_eq!(mode(&identity), 0o640, "group-readable, whatever the umask");
    let id: serde_json::Value =
        serde_json::from_slice(&fs::read(&identity).expect("identity beside the socket")).unwrap();
    assert_eq!(id["sock"], e.sock().display().to_string());

    assert_eq!(e.task().0, "3");
    assert_eq!(mode(&own), 0o700, "the wrapper's own directory is private");
}

#[test]
fn a_per_user_server_keeps_its_runtime_directory_private() {
    let mut e = Env::new("permu", false);
    let rt = e.dir.join(format!("nicely-{}", unsafe { libc::getuid() }));
    fs::create_dir_all(&rt).unwrap();
    fs::set_permissions(&rt, fs::Permissions::from_mode(0o755)).unwrap();
    e.serve(&e.env_sock());
    assert_eq!(mode(&rt), 0o700);
}

/// Rewrites the identity beside `sock` to name a dead pid and `exe`, a script that says so.
fn pretend_dead_pid_and_other_binary(e: &Env, sock: &Path) -> PathBuf {
    let mut gone = Command::new("true").spawn().unwrap();
    gone.wait().unwrap();
    let exe = e.dir.join("other-nicely");
    script(&exe, "#!/bin/sh\necho handed-off\n");
    let path = PathBuf::from(format!("{}.identity.json", sock.display()));
    let mut id: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    id["pid"] = gone.id().into();
    id["exe"] = exe.display().to_string().into();
    let id = id.as_object_mut().unwrap();
    id.remove("exe_dev");
    id.remove("exe_ino");
    fs::write(&path, serde_json::to_vec(&id).unwrap()).unwrap();
    exe
}

#[test]
fn in_system_mode_a_server_is_alive_when_its_socket_answers_whatever_its_recorded_pid() {
    let mut e = Env::new("live", true);
    e.serve(&e.sock());
    pretend_dead_pid_and_other_binary(&e, &e.sock());
    let (out, err) = e.task();
    assert_eq!(
        out, "handed-off",
        "handed to the live server's binary: {err}"
    );
}

#[test]
fn in_system_mode_nicely_run_hands_off_to_the_live_servers_binary() {
    let mut e = Env::new("liverun", true);
    e.serve(&e.sock());
    pretend_dead_pid_and_other_binary(&e, &e.sock());
    let out = e
        .nicely(Path::new(NICELY), &["run", "-n", "1", "--", "echo", "own"])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&ok(&out)).trim(),
        "handed-off",
        "handed to the live server's binary"
    );
}

#[test]
fn a_per_user_server_with_a_dead_recorded_pid_is_not_handed_off_to() {
    let mut e = Env::new("liveu", false);
    e.serve(&e.env_sock());
    pretend_dead_pid_and_other_binary(&e, &e.env_sock());
    let (out, err) = e.task();
    assert_eq!(out, "3", "governed by the server directly: {err}");
}

#[test]
fn a_system_server_drops_event_files_older_than_90_days_and_a_per_user_one_keeps_them() {
    for system in [true, false] {
        let mut e = Env::new(if system { "ret" } else { "retu" }, system);
        let state = if system {
            e.state_directory()
        } else {
            e.xdg_state()
        };
        fs::create_dir_all(&state).unwrap();
        let old = state.join("events-2020-01.jsonl");
        fs::write(&old, "{}\n").unwrap();
        let sock = if system { e.sock() } else { e.env_sock() };
        e.serve(&sock);
        until("the server records this month's events", || {
            fs::read_dir(&state)
                .unwrap()
                .filter_map(|f| f.ok()?.file_name().into_string().ok())
                .any(|n| n.starts_with("events-") && n != "events-2020-01.jsonl")
        });
        assert_eq!(old.exists(), !system, "system mode: {system}");
    }
}

/// Names of the files in `dir` (none if it doesn't exist).
fn names(dir: &Path) -> Vec<String> {
    fs::read_dir(dir).map_or_else(
        |_| Vec::new(),
        |d| {
            d.filter_map(|f| f.ok()?.file_name().into_string().ok())
                .collect()
        },
    )
}

/// Asks the server on `sock` for one CPU and returns its grant's jobserver FIFO, keeping the
/// connection (and so the grant) open.
/// A one-token lease on `sock`, held while the returned connection is open.
fn req(sock: &Path) -> UnixStream {
    use std::os::fd::AsRawFd;
    let id = fs::read_to_string(format!("{}.identity.json", sock.display())).unwrap();
    let proto = serde_json::from_str::<serde_json::Value>(&id).unwrap()["protocol"]
        .as_u64()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let fifo = lease::own_fifo(&dir.path().join("own.fifo"));
    let (s, line) = lease::ask(sock, 1, proto, Some(fifo.as_raw_fd()));
    assert_eq!(line, "GRANT 1");
    s
}

#[test]
fn a_system_server_keeps_its_state_in_the_units_state_directory_and_nothing_under_xdg() {
    let mut e = Env::new("statedir", true);
    e.serve(&e.sock());
    let _conn = req(&e.sock());
    let state = e.state_directory();
    until("the event record and the replay input log", || {
        let n = names(&state);
        n.iter().any(|n| n.starts_with("events-")) && n.iter().any(|n| n.starts_with("inputs-"))
    });
    assert_eq!(
        names(&e.dir.join("lib/other")),
        Vec::<String>::new(),
        "only the entry for nicely"
    );
    assert_eq!(
        names(&e.xdg_state()),
        Vec::<String>::new(),
        "nothing under XDG"
    );
}

#[test]
fn a_per_user_server_ignores_the_units_state_directory() {
    let mut e = Env::new("statedu", false);
    e.serve(&e.env_sock());
    let _conn = req(&e.env_sock());
    until("the event record under XDG", || {
        names(&e.xdg_state())
            .iter()
            .any(|n| n.starts_with("events-"))
    });
    assert_eq!(names(&e.state_directory()), Vec::<String>::new());
}

#[test]
fn in_system_mode_nicely_run_leases_through_a_private_fifo_in_its_users_own_runtime_directory() {
    let mut e = Env::new("runfifo", true);
    e.serve(&e.sock());
    let own = e.dir.join(format!("nicely-{}", unsafe { libc::getuid() }));
    // The command reports its jobserver FIFO's path and mode, as `stat` gives them.
    let script = r#"p=${MAKEFLAGS##*fifo:}; p=${p%% *}; [ -p "$p" ] && ls -ld "$p" | cut -c1-10 && echo "$p""#;
    let out = e
        .nicely(
            Path::new(NICELY),
            &["run", "-n", "2", "--", "sh", "-c", script],
        )
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&ok(&out)).into_owned();
    let mut lines = said.lines();
    assert_eq!(lines.next(), Some("prw-------"), "{said}");
    let fifo = PathBuf::from(lines.next().expect(&said));
    assert_eq!(fifo.parent(), Some(own.as_path()), "{said}");
    assert!(!fifo.exists(), "the client unlinks its own FIFO");
    assert_eq!(
        names(&e.dir.join("run"))
            .iter()
            .filter(|n| n.ends_with(".fifo"))
            .count(),
        0,
        "the server makes no FIFO"
    );
}

#[test]
fn a_system_servers_state_is_readable_by_its_group_alone_whatever_the_umask() {
    let mut e = Env::new("stategrp", true);
    e.serve(&e.sock());
    let _conn = req(&e.sock());
    let state = e.state_directory();
    let record = |prefix: &str| {
        names(&state)
            .into_iter()
            .find(|n| n.starts_with(prefix) && n.ends_with(".jsonl"))
            .map(|n| state.join(n))
    };
    until("the event record and the replay input log", || {
        record("events-").is_some() && record("inputs-").is_some()
    });
    let dir = mode(&state);
    assert_eq!(
        dir & 0o050,
        0o050,
        "the group can list the state directory: {dir:o}"
    );
    assert_eq!(dir & 0o027, 0, "only its owner may change it: {dir:o}");
    for path in [record("events-").unwrap(), record("inputs-").unwrap()] {
        let m = mode(&path);
        assert_eq!(
            m & 0o040,
            0o040,
            "the group can read {}: {m:o}",
            path.display()
        );
        assert_eq!(
            m & 0o027,
            0,
            "{} is the group's to read alone: {m:o}",
            path.display()
        );
    }
}

/// A host of 16000 MB whose server sits under a cgroup `memory.max` of 4000 MB, as a per-user
/// server under a developer's slice `MemoryMax` did.
const CAPPED: &str = "cpus=8,mem_avail=16000,mem_ceiling=4000";
const CEILING_MB: u64 = 4000;

/// `nicely status --json`, once the server has taken a sample.
fn status(e: &Env) -> serde_json::Value {
    let mut st = serde_json::Value::Null;
    until("the server has sampled", || {
        let out = e
            .nicely(Path::new(NICELY), &["status", "--json"])
            .output()
            .unwrap();
        st = serde_json::from_slice(&ok(&out)).unwrap();
        st["mem_avail_mb"].as_u64().is_some_and(|m| m > 0)
    });
    st
}

/// A governed task asking for more memory than the ceiling: its exit status.
fn above_ceiling(e: &Env) -> Output {
    let mem = format!("{}M", CEILING_MB + 2000);
    e.nicely(Path::new(NICELY), &["--mem", &mem, "--", "true"])
        .output()
        .unwrap()
}

#[test]
fn a_system_server_budgets_the_hosts_memory_whatever_its_own_cgroup_ceiling() {
    let mut e = Env::new("mem", true);
    e.machine = CAPPED;
    e.serve(&e.sock());
    let st = status(&e);
    assert!(st.get("mem_ceiling_mb").is_none(), "{st}");
    assert!(st["mem_budget_mb"].as_u64().unwrap() > CEILING_MB, "{st}");
    assert!(st["mem_avail_mb"].as_u64().unwrap() > CEILING_MB, "{st}");
    ok(&above_ceiling(&e));
}

#[test]
fn a_per_user_server_still_budgets_within_its_cgroup_ceiling() {
    let mut e = Env::new("memu", false);
    e.machine = CAPPED;
    e.serve(&e.env_sock());
    let st = status(&e);
    assert_eq!(st["mem_ceiling_mb"].as_u64(), Some(CEILING_MB), "{st}");
    assert!(st["mem_budget_mb"].as_u64().unwrap() <= CEILING_MB, "{st}");
    assert!(st["mem_avail_mb"].as_u64().unwrap() <= CEILING_MB, "{st}");
    let out = above_ceiling(&e);
    assert!(
        !out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}
