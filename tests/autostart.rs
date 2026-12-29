#[path = "support/scrubbed.rs"]
mod scrubbed;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
const MACHINE: &str = "cpus=8,mem_avail=16000";

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Dir {
        let d = PathBuf::from("/tmp").join(format!("na-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        Dir(d)
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut c = scrubbed::command(NICELY);
        c.args(args)
            .env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_SOCK", self.0.join("s"))
            .env("XDG_RUNTIME_DIR", &self.0)
            .env("XDG_STATE_HOME", &self.0)
            .env("NICELY_CGROUP", "0")
            .env("NICELY_SERVE_ARGS", "--pool 3")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .current_dir(&self.0);
        c
    }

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

fn cwd_of(pid: i32) -> String {
    if cfg!(target_os = "linux") {
        return fs::read_link(format!("/proc/{pid}/cwd"))
            .unwrap()
            .display()
            .to_string();
    }
    let out = scrubbed::command("lsof")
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
    assert_eq!(d.server_pid(), Some(first));
    ok(&d.cmd(&["status", "--json"]).output().unwrap());
}

#[test]
fn a_server_that_cannot_start_leaves_the_task_ungoverned_at_its_maximum() {
    let d = Dir::new("fail");
    let out = d
        .cmd(&["--cpus", "2..6", "--", "sh", "-c", "echo {cpus}"])
        .env("NICELY_SOCK", d.0.join("missing/s"))
        .output()
        .unwrap();
    ok(&out);
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "6");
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
    let out = d
        .cmd(&["--cpus", "1..4", "--", "sh", "-c", "echo {cpus}"])
        .env("NICELY_SERVE_ARGS", "--no-such-flag")
        .output()
        .unwrap();
    ok(&out);
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "4");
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
