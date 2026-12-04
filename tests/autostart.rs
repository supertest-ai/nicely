//! With NICELY=1 and no server running, the wrapper starts one itself: detached, one per socket,
//! even when several wrappers race to start it.
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";

/// A runtime and state dir with no server in it. Kills whatever server a test started there.
struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Dir {
        let d = PathBuf::from("/tmp").join(format!("na-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        Dir(d)
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut c = Command::new(NICELY);
        c.args(args)
            .env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
            .env("NICELY_SOCK", self.0.join("s"))
            .env("XDG_RUNTIME_DIR", &self.0)
            .env("XDG_STATE_HOME", &self.0)
            .env("XDG_CONFIG_HOME", self.0.join("cfg"))
            .env("HOME", &self.0)
            .env("NICELY_CGROUP", "0")
            .env("NICELY_SERVE_ARGS", "--pool 3")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_GROUP")
            .env_remove("NICELY_CLASS")
            .current_dir(&self.0);
        c
    }

    fn configure(&self, text: &str) -> PathBuf {
        let dir = self.0.join("cfg/nicely");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        fs::write(&path, text).unwrap();
        path
    }

    fn task_without_env_overrides(&self) -> Command {
        let mut cmd = self.cmd(&["--cpus", "1..8", "--", "echo", "{cpus}"]);
        cmd.env_remove("NICELY").env_remove("NICELY_SERVE_ARGS");
        cmd
    }

    /// The pid of the server holding this socket's lock, if one started.
    fn server_pid(&self) -> Option<i32> {
        fs::read_to_string(self.0.join("s.lock"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    fn serving_lines(&self) -> usize {
        fs::read_to_string(self.0.join("nicely/serve.log"))
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains("serving"))
            .count()
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        if let Some(pid) = self.server_pid() {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn ok(out: &Output) {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn alive(pid: i32) -> bool {
    unsafe { libc::kill(pid, 0) == 0 }
}

#[test]
fn a_wrapper_starts_the_server_when_none_is_running_and_it_outlives_the_wrapper() {
    let d = Dir::new("one");
    let out = d
        .cmd(&["--cpus", "1..8", "--", "sh", "-c", "echo {cpus}"])
        .output()
        .unwrap();
    ok(&out);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!err.contains("ungoverned"), "{err}");
    // Governed by the started server, whose pool came from NICELY_SERVE_ARGS.
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "3");
    let pid = d
        .server_pid()
        .expect("the server records its pid in its lock");
    assert!(alive(pid), "the server exited with the wrapper");
    let st = d.cmd(&["status", "--json"]).output().unwrap();
    ok(&st);
    let snap: serde_json::Value = serde_json::from_slice(&st.stdout).unwrap();
    assert_eq!(snap["cpus_pool"], 3);
}

#[test]
fn wrappers_racing_to_start_the_server_start_exactly_one() {
    let d = Dir::new("race");
    let kids: Vec<_> = (0..6)
        .map(|i| {
            d.cmd(&["--cpus", "1", "--", "sh", "-c", &format!("touch done{i}")])
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for k in kids {
        let out = k.wait_with_output().unwrap();
        ok(&out);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!err.contains("ungoverned"), "{err}");
    }
    assert_eq!(d.serving_lines(), 1, "servers started");
    assert!(d.server_pid().is_some_and(alive));
}

/// A process's working directory.
fn cwd_of(pid: i32) -> String {
    if cfg!(target_os = "linux") {
        return fs::read_link(format!("/proc/{pid}/cwd"))
            .unwrap()
            .display()
            .to_string();
    }
    let out = Command::new("lsof")
        .args(["-a", "-p", &pid.to_string(), "-d", "cwd", "-Fn"])
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&out.stdout).into_owned();
    out.lines()
        .find_map(|l| l.strip_prefix('n'))
        .unwrap_or_default()
        .to_string()
}

#[test]
fn the_started_server_does_not_hold_the_wrappers_working_directory() {
    // Otherwise it pins the first task's worktree for as long as it runs.
    let d = Dir::new("cwd");
    ok(&d.cmd(&["--cpus", "1", "--", "true"]).output().unwrap());
    assert_eq!(cwd_of(d.server_pid().unwrap()), "/");
}

#[test]
fn a_second_server_on_the_same_socket_refuses_to_start() {
    let d = Dir::new("two");
    ok(&d.cmd(&["--cpus", "1", "--", "true"]).output().unwrap());
    let first = d.server_pid().unwrap();
    let out = d.cmd(&["serve"]).output().unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("already running"));
    // The first one still owns the socket.
    assert_eq!(d.server_pid(), Some(first));
    ok(&d.cmd(&["status", "--json"]).output().unwrap());
}

#[test]
fn a_server_that_cannot_start_leaves_the_task_ungoverned_at_its_maximum() {
    let d = Dir::new("fail");
    // The socket's directory doesn't exist, so neither a lock nor a server can be made there.
    let out = d
        .cmd(&["--cpus", "2..6", "--", "sh", "-c", "echo {cpus}"])
        .env("NICELY_SOCK", d.0.join("missing/s"))
        .output()
        .unwrap();
    ok(&out);
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "6");
    // It gave up because nothing could be started, not after waiting for a server (no wall clock:
    // the suite runs on loaded machines).
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("ungoverned"), "{err}");
    assert!(err.contains("No such file or directory"), "{err}");
}

#[test]
fn a_server_that_exits_at_once_is_not_waited_for() {
    let d = Dir::new("bad");
    // Bad server arguments: the started server exits with usage at once.
    let out = d
        .cmd(&["--cpus", "1..4", "--", "sh", "-c", "echo {cpus}"])
        .env("NICELY_SERVE_ARGS", "--no-such-flag")
        .output()
        .unwrap();
    ok(&out);
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "4");
    // It gave up because the server exited, not after the 30 s start timeout.
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("ungoverned"), "{err}");
    assert!(err.contains("the server it started exited"), "{err}");
    assert_eq!(d.server_pid(), None, "no server holds the socket");
    let log = fs::read_to_string(d.0.join("nicely/serve.log")).unwrap_or_default();
    assert!(
        log.contains("usage"),
        "the server's own error is kept: {log}"
    );
}

#[test]
fn config_alone_governs_and_supplies_the_autostart_args() {
    let d = Dir::new("config-on");
    d.configure(
        r#"
govern = true
serve = "--pool 2 --idle-exit 0"
unknown = "ignored"
"#,
    );
    let out = d.task_without_env_overrides().output().unwrap();
    ok(&out);
    assert_eq!(
        out.stdout, b"2\n",
        "the command received the server's grant"
    );
    assert!(out.stderr.is_empty(), "{out:?}");
    assert!(d.server_pid().is_some_and(alive));
}

#[test]
fn config_is_used_only_when_the_respective_environment_setting_is_unset() {
    let d = Dir::new("config-override");
    let config = d.configure("govern = true\nserve = \"--pool 2\"\n");
    for value in ["0", "", "yes"] {
        let out = d
            .task_without_env_overrides()
            .env("NICELY", value)
            .output()
            .unwrap();
        ok(&out);
        assert_eq!(out.stdout, b"8\n", "explicit off with NICELY={value:?}");
        assert_eq!(d.server_pid(), None);
    }
    fs::write(config, "govern = false\nserve = \"--pool 2\"\n").unwrap();
    let out = d.task_without_env_overrides().output().unwrap();
    ok(&out);
    assert_eq!(out.stdout, b"8\n");
    assert_eq!(d.server_pid(), None);

    let out = d
        .task_without_env_overrides()
        .env("NICELY", "1")
        .env("NICELY_SERVE_ARGS", "--pool 3")
        .output()
        .unwrap();
    ok(&out);
    assert_eq!(out.stdout, b"3\n");
    assert!(d.server_pid().is_some_and(alive));
}

#[test]
fn config_serve_is_ignored_when_the_environment_value_is_empty() {
    let d = Dir::new("config-empty");
    d.configure("govern = true\nserve = \"--pool 2\"\n");
    let out = d
        .task_without_env_overrides()
        .env("NICELY_SERVE_ARGS", "")
        .output()
        .unwrap();
    ok(&out);
    assert_eq!(out.stdout, b"8\n");
    assert!(
        d.server_pid().is_some_and(alive),
        "the wrapper was governed"
    );
}

#[test]
fn malformed_config_warns_once_and_the_command_runs_ungoverned() {
    let d = Dir::new("config-bad");
    let path = d.configure("govern = true\nserve = [\"--pool\", \"2\"]\n");
    let out = d.task_without_env_overrides().output().unwrap();
    ok(&out);
    assert_eq!(out.stdout, b"8\n");
    assert_eq!(d.server_pid(), None);
    let warning = String::from_utf8_lossy(&out.stderr);
    assert_eq!(warning.lines().count(), 1, "{warning}");
    assert!(warning.contains(path.to_str().unwrap()), "{warning}");
    assert!(warning.contains("line 2"), "{warning}");

    let out = d
        .task_without_env_overrides()
        .env("NICELY", "1")
        .env("NICELY_SERVE_ARGS", "--pool 2")
        .output()
        .unwrap();
    ok(&out);
    assert_eq!(out.stdout, b"2\n");
    assert!(out.stderr.is_empty(), "{out:?}");
}

#[test]
fn status_reports_this_invocations_governing_setting() {
    let d = Dir::new("config-status");
    let path = d.configure("govern = true\n");
    ok(&d.cmd(&["--", "true"]).output().unwrap());
    let status = |args: &[&str], nicely| {
        let mut cmd = d.cmd(args);
        match nicely {
            Some(value) => cmd.env("NICELY", value),
            None => cmd.env_remove("NICELY"),
        };
        let out = cmd.output().unwrap();
        ok(&out);
        assert!(out.stderr.is_empty(), "{out:?}");
        String::from_utf8(out.stdout).unwrap()
    };
    let governing = |nicely| {
        let out = status(&["status", "--json"], nicely);
        let snap: serde_json::Value = serde_json::from_str(&out).unwrap();
        snap["governing"].clone()
    };
    assert_eq!(
        governing(None),
        serde_json::json!({"on": true, "from": "config"})
    );
    assert_eq!(
        status(&["status"], None).lines().last(),
        Some(format!("governing: on (govern in {})", path.display()).as_str())
    );
    assert_eq!(
        governing(Some("0")),
        serde_json::json!({"on": false, "from": "env"})
    );
    assert_eq!(
        governing(Some("1")),
        serde_json::json!({"on": true, "from": "env"})
    );
    fs::write(&path, "govern = false\n").unwrap();
    assert_eq!(
        governing(None),
        serde_json::json!({"on": false, "from": "config"})
    );
    fs::remove_file(path).unwrap();
    assert_eq!(
        governing(None),
        serde_json::json!({"on": false, "from": "default"})
    );
}
