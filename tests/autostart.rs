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
            .env("NICELY_CGROUP", "0")
            .env("NICELY_SERVE_ARGS", "--pool 3")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_GROUP")
            .current_dir(&self.0);
        c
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
fn a_wrapper_or_nicely_run_starts_the_server_when_none_is_running_and_it_outlives_them() {
    // The server this test starts governs each row. That server's pool comes from
    // NICELY_SERVE_ARGS. Only a server's grant sets a `nicely run` lease's NICELY_GRANTED.
    let rows: [(&str, &[&str], &str); 2] = [
        (
            "one",
            &["--cpus", "1..8", "--", "sh", "-c", "echo {cpus}"],
            "3",
        ),
        (
            "run",
            &["run", "-n", "1", "--", "sh", "-c", "echo $NICELY_GRANTED"],
            "1",
        ),
    ];
    for (tag, args, want) in rows {
        let d = Dir::new(tag);
        let out = d.cmd(args).output().unwrap();
        ok(&out);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!err.contains("ungoverned"), "{tag}: {err}");
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), want, "{tag}");
        let pid = d
            .server_pid()
            .expect("the server records its pid in its lock");
        assert!(alive(pid), "{tag}: the server exited with its client");
        let st = d.cmd(&["status", "--json"]).output().unwrap();
        ok(&st);
        let snap: serde_json::Value = serde_json::from_slice(&st.stdout).unwrap();
        assert_eq!(snap["cpus_pool"], 3, "{tag}");
    }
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
fn a_server_that_cannot_start_leaves_the_task_ungoverned_at_its_off_width() {
    let d = Dir::new("failoff");
    let out = d
        .cmd(&[
            "--cpus",
            "2..6",
            "--off-cpus",
            "1",
            "--",
            "sh",
            "-c",
            "echo {cpus}",
        ])
        .env("NICELY_SOCK", d.0.join("missing/s"))
        .output()
        .unwrap();
    ok(&out);
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "1");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("running ungoverned with 1 CPUs"), "{err}");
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
