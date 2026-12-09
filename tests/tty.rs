//! End-to-end tests of controlling-terminal foreground ownership in `supervise()`.
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::io::FromRawFd;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
const MACHINE: &str = "cpus=8,mem_avail=16000";
/// Strict timeout so a SIGTTIN/SIGTTOU hang fails fast rather than stalling the suite.
const HANG_TIMEOUT: Duration = Duration::from_secs(10);

static PTY_OPEN_LOCK: Mutex<()> = Mutex::new(());

struct Env {
    dir: PathBuf,
    server: Child,
}

impl Env {
    fn new(tag: &str) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("ntty-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let server = Command::new(NICELY)
            .args(["serve", "--pool", "4"])
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .env("NICELY_LOG", dir.join("server.jsonl"))
            .env("NICELY_TEST_MACHINE", MACHINE)
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let e = Env { dir, server };
        wait_for(&e.dir.join("s"));
        fs::write(
            e.dir.join("hold"),
            "#!/bin/sh\nd=$(dirname \"$0\")\nwhile [ ! -e \"$d/${1:-go}\" ]; do [ -e \"$d/hold\" ] || exit 1; sleep 0.02; done\n",
        )
        .unwrap();
        assert!(
            Command::new("chmod")
                .args(["755", "hold"])
                .current_dir(&e.dir)
                .status()
                .unwrap()
                .success()
        );
        e
    }

    fn nicely(&self, args: &[&str]) -> Command {
        let mut c = Command::new(NICELY);
        c.args(args)
            .env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env("XDG_STATE_HOME", &self.dir)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_CLASS")
            .env_remove("NICELY_GROUP")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .current_dir(&self.dir);
        c
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn wait_for(p: &Path) {
    let t = Instant::now();
    while !p.exists() {
        assert!(
            t.elapsed() < HANG_TIMEOUT,
            "never appeared: {}",
            p.display()
        );
        sleep(Duration::from_millis(20));
    }
}

/// Allocates a POSIX pseudo-terminal `(master, slave)` using libc only.
fn open_pty() -> (File, File) {
    let _guard = PTY_OPEN_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    unsafe {
        let master = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY);
        assert!(master >= 0, "posix_openpt: {}", io::Error::last_os_error());
        let flags = libc::fcntl(master, libc::F_GETFD);
        if flags >= 0 {
            libc::fcntl(master, libc::F_SETFD, flags | libc::FD_CLOEXEC);
        }
        assert_eq!(
            libc::grantpt(master),
            0,
            "grantpt: {}",
            io::Error::last_os_error()
        );
        assert_eq!(
            libc::unlockpt(master),
            0,
            "unlockpt: {}",
            io::Error::last_os_error()
        );
        let name = libc::ptsname(master);
        assert!(!name.is_null(), "ptsname: {}", io::Error::last_os_error());
        let slave = libc::open(name, libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC);
        assert!(slave >= 0, "open slave: {}", io::Error::last_os_error());
        (File::from_raw_fd(master), File::from_raw_fd(slave))
    }
}

/// Configures `c` so the child starts a new session with `slave` as stdin/stdout/stderr and as
/// its controlling terminal (making the child the foreground process group of the pty).
fn attach_as_pty_session_leader(c: &mut Command, slave: &File) {
    c.stdin(Stdio::from(slave.try_clone().unwrap()))
        .stdout(Stdio::from(slave.try_clone().unwrap()))
        .stderr(Stdio::from(slave.try_clone().unwrap()));
    unsafe {
        c.pre_exec(|| {
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

/// Spawns a background thread draining `master` until EOF/EIO (Linux returns EIO when the last
/// slave descriptor closes).
fn drain_pty(mut master: File) -> thread::JoinHandle<String> {
    thread::spawn(move || {
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match master.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => out.extend_from_slice(&buf[..n]),
                Err(e) if e.raw_os_error() == Some(libc::EIO) => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        String::from_utf8_lossy(&out).into_owned()
    })
}

/// Waits for `child` up to `timeout`; kills its process group and panics if it hangs.
fn wait_bounded(child: &mut Child, timeout: Duration, what: &str) -> std::process::ExitStatus {
    let t = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if t.elapsed() >= timeout {
            let pid = child.id() as i32;
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
                libc::kill(pid, libc::SIGKILL);
            }
            let _ = child.wait();
            panic!(
                "timed out after {timeout:?} waiting for {what} (likely stopped on SIGTTIN/SIGTTOU)"
            );
        }
        sleep(Duration::from_millis(20));
    }
}

#[test]
fn foreground_pty_cmd_touching_tty_completes_without_hanging() {
    let e = Env::new("fg-read");
    let (mut master, slave) = open_pty();
    let reader = drain_pty(master.try_clone().unwrap());

    let mut c = e.nicely(&[
        "--cpus",
        "1",
        "--",
        "sh",
        "-c",
        "read x; stty -echo; stty echo; echo got:$x",
    ]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    master.write_all(b"hello\n").unwrap();
    master.flush().unwrap();

    let status = wait_bounded(&mut child, HANG_TIMEOUT, "foreground cmd reading pty");
    drop(master);
    let output = reader.join().unwrap();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert!(
        output.contains("got:hello"),
        "expected cmd to read input from pty, got:\n{output}"
    );
}

#[test]
fn foreground_is_restored_on_normal_exit_and_when_wrapper_is_signalled() {
    let e = Env::new("fg-restore");
    let (mut master, slave) = open_pty();
    let reader = drain_pty(master.try_clone().unwrap());

    let result_path = e.dir.join("result.txt");
    let script = r#"
import os, signal, subprocess, sys, time

nicely = sys.argv[1]
work = sys.argv[2]
result_path = sys.argv[3]
caller_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == caller_pgrp, f"initial fg {os.tcgetpgrp(0)} != {caller_pgrp}"

# 1. Normal exit restores foreground to caller_pgrp.
r = subprocess.run([nicely, "--cpus", "1", "--", "sh", "-c", "read x; echo got:$x"])
assert r.returncode == 0, f"normal run rc={r.returncode}"
fg_after_normal = os.tcgetpgrp(0)
assert fg_after_normal == caller_pgrp, f"after normal exit fg={fg_after_normal} != {caller_pgrp}"

# 2. Failed exec (exit 127) restores foreground to caller_pgrp.
missing = subprocess.run([nicely, "--cpus", "1", "--", "/nonexistent-nicely-cmd-test"])
assert missing.returncode == 127, f"expected 127, got {missing.returncode}"
fg_after_missing = os.tcgetpgrp(0)
assert fg_after_missing == caller_pgrp, f"after missing cmd fg={fg_after_missing} != {caller_pgrp}"

# 3. Signalling the wrapper itself restores foreground to caller_pgrp.
ready = os.path.join(work, "sig-ready")
proc = subprocess.Popen([
    nicely, "--cpus", "1", "--", "sh", "-c",
    f"touch '{ready}'; exec '{os.path.join(work, 'hold')}' sig-go"
])
deadline = time.monotonic() + 8.0
while not os.path.exists(ready):
    assert time.monotonic() < deadline, "cmd never started"
    time.sleep(0.02)

fg_during = os.tcgetpgrp(0)
assert fg_during != caller_pgrp, f"expected cmd pgrp to own foreground, still {fg_during}"

os.kill(proc.pid, signal.SIGTERM)
rc = proc.wait(timeout=8.0)
assert rc == 128 + signal.SIGTERM, f"expected 128+SIGTERM, got {rc}"
fg_after_sig = os.tcgetpgrp(0)
assert fg_after_sig == caller_pgrp, f"after SIGTERM fg={fg_after_sig} != {caller_pgrp}"

with open(result_path, "w") as f:
    f.write("ok\n")
"#;

    let mut c = Command::new("python3");
    c.args(["-c", script, NICELY])
        .arg(&e.dir)
        .arg(&result_path)
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env("NICELY_CGROUP", "0")
        .env("XDG_STATE_HOME", &e.dir)
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_CLASS")
        .env_remove("NICELY_GROUP")
        .env("NICELY_TEST_MACHINE", MACHINE)
        .current_dir(&e.dir);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    master.write_all(b"first\n").unwrap();
    master.flush().unwrap();

    let status = wait_bounded(&mut child, HANG_TIMEOUT, "foreground restore controller");
    drop(master);
    let output = reader.join().unwrap();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
    assert!(
        output.contains("got:first"),
        "expected normal run output, got:\n{output}"
    );
}

#[test]
fn job_control_stop_and_resume_mirrors_child_stop_and_restores_foreground() {
    let e = Env::new("jobctl");
    let (mut master, slave) = open_pty();
    let reader = drain_pty(master.try_clone().unwrap());

    let ready_resume = e.dir.join("resume-ready");
    let result_path = e.dir.join("jobctl.txt");
    let script = r#"
import os, signal, subprocess, sys, time

nicely = sys.argv[1]
work = sys.argv[2]
resume_ready = sys.argv[3]
result_path = sys.argv[4]

# Mimic an interactive shell: ignore SIGTTOU while managing job process groups.
signal.signal(signal.SIGTTOU, signal.SIG_IGN)
shell_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == shell_pgrp

def child_setup():
    os.setpgid(0, 0)
    os.tcsetpgrp(0, os.getpid())
    signal.signal(signal.SIGTTOU, signal.SIG_DFL)

ready = os.path.join(work, "job-ready")
proc = subprocess.Popen(
    [
        nicely, "--cpus", "1", "--", "sh", "-c",
        f"touch '{ready}'; while [ ! -e '{resume_ready}' ]; do sleep 0.02; done; read x; echo resumed:$x"
    ],
    preexec_fn=child_setup,
)
wrapper_pgrp = proc.pid
os.tcsetpgrp(0, wrapper_pgrp)

deadline = time.monotonic() + 8.0
while not os.path.exists(ready):
    assert time.monotonic() < deadline, "cmd never started"
    time.sleep(0.02)

# CMD's process group must now own the foreground (distinct from shell and wrapper).
cmd_pgrp = os.tcgetpgrp(0)
assert cmd_pgrp not in (shell_pgrp, wrapper_pgrp), (
    f"expected cmd pgrp in foreground, got {cmd_pgrp} (shell={shell_pgrp}, wrapper={wrapper_pgrp})"
)

# Stop CMD's process group (as Ctrl-Z / SIGTSTP does).
os.killpg(cmd_pgrp, signal.SIGTSTP)

# Wrapper must restore foreground to wrapper_pgrp and stop itself so the shell sees WIFSTOPPED.
wpid, st = os.waitpid(proc.pid, os.WUNTRACED)
assert wpid == proc.pid and os.WIFSTOPPED(st), f"expected wrapper stopped, got wpid={wpid} st={st}"
assert os.tcgetpgrp(0) == wrapper_pgrp, f"expected fg restored to wrapper {wrapper_pgrp}, got {os.tcgetpgrp(0)}"

# Shell reclaims foreground, then mimics `fg`: gives foreground to wrapper and SIGCONTs it.
os.tcsetpgrp(0, shell_pgrp)
os.tcsetpgrp(0, wrapper_pgrp)
os.killpg(wrapper_pgrp, signal.SIGCONT)

# Let CMD proceed to `read x`, proving foreground was re-transferred to CMD on resume.
open(resume_ready, "w").close()
wpid, st = os.waitpid(proc.pid, 0)
assert wpid == proc.pid and os.WIFEXITED(st) and os.WEXITSTATUS(st) == 0, f"bad exit st={st}"
assert os.tcgetpgrp(0) == wrapper_pgrp, f"expected fg restored on exit to {wrapper_pgrp}, got {os.tcgetpgrp(0)}"

os.tcsetpgrp(0, shell_pgrp)
with open(result_path, "w") as f:
    f.write("ok\n")
"#;

    let mut c = Command::new("python3");
    c.args(["-c", script, NICELY])
        .arg(&e.dir)
        .arg(&ready_resume)
        .arg(&result_path)
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env("NICELY_CGROUP", "0")
        .env("XDG_STATE_HOME", &e.dir)
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_CLASS")
        .env_remove("NICELY_GROUP")
        .env("NICELY_TEST_MACHINE", MACHINE)
        .current_dir(&e.dir);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    // Wait until the controller has resumed the job and released CMD to read stdin,
    // or stop waiting early if the controller already exited (e.g. assertion failure).
    let t = Instant::now();
    let mut early_status = None;
    while !ready_resume.exists() {
        if let Some(st) = child.try_wait().unwrap() {
            early_status = Some(st);
            break;
        }
        if t.elapsed() >= HANG_TIMEOUT {
            break;
        }
        sleep(Duration::from_millis(20));
    }
    if ready_resume.exists() {
        master.write_all(b"after-stop\n").unwrap();
        master.flush().unwrap();
    }

    let status = early_status
        .unwrap_or_else(|| wait_bounded(&mut child, HANG_TIMEOUT, "job control stop/resume test"));
    drop(master);
    let output = reader.join().unwrap();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
    assert!(
        output.contains("resumed:after-stop"),
        "expected resumed cmd to read pty input, got:\n{output}"
    );
}

#[test]
fn background_wrapper_never_takes_controlling_terminal() {
    let e = Env::new("bg-no-steal");
    let (_master, slave) = open_pty();
    let reader = drain_pty(_master.try_clone().unwrap());

    let result_path = e.dir.join("bg.txt");
    let script = r#"
import os, subprocess, sys, time

nicely = sys.argv[1]
work = sys.argv[2]
result_path = sys.argv[3]
fg_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == fg_pgrp

ready = os.path.join(work, "bg-ready")
go = os.path.join(work, "bg-go")
# Run nicely in a background process group inside the same session (same controlling tty).
proc = subprocess.Popen(
    [
        nicely, "--cpus", "1", "--", "sh", "-c",
        f"touch '{ready}'; exec '{os.path.join(work, 'hold')}' bg-go"
    ],
    preexec_fn=lambda: os.setpgid(0, 0),
)
assert proc.pid != fg_pgrp

deadline = time.monotonic() + 8.0
while not os.path.exists(ready):
    assert time.monotonic() < deadline, "background cmd never started"
    time.sleep(0.02)

# The terminal's foreground group must remain untouched while the background task runs.
assert os.tcgetpgrp(0) == fg_pgrp, f"background wrapper stole foreground: {os.tcgetpgrp(0)} != {fg_pgrp}"

open(go, "w").close()
rc = proc.wait(timeout=8.0)
assert rc == 0, f"background run failed: rc={rc}"
assert os.tcgetpgrp(0) == fg_pgrp, f"foreground changed on exit: {os.tcgetpgrp(0)} != {fg_pgrp}"

with open(result_path, "w") as f:
    f.write("ok\n")
"#;

    let mut c = Command::new("python3");
    c.args(["-c", script, NICELY])
        .arg(&e.dir)
        .arg(&result_path)
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env("NICELY_CGROUP", "0")
        .env("XDG_STATE_HOME", &e.dir)
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_CLASS")
        .env_remove("NICELY_GROUP")
        .env("NICELY_TEST_MACHINE", MACHINE)
        .current_dir(&e.dir);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    let status = wait_bounded(&mut child, HANG_TIMEOUT, "background wrapper test");
    drop(_master);
    let output = reader.join().unwrap();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
}

#[test]
fn detached_wrapper_without_controlling_tty_runs_unchanged() {
    let e = Env::new("no-ctty");
    let mut c = e.nicely(&["--cpus", "1", "--", "sh", "-c", "read x; echo got:$x"]);
    c.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    unsafe {
        c.pre_exec(|| {
            // Detach from any controlling terminal so opening /dev/tty fails with ENXIO.
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = c.spawn().unwrap();
    child.stdin.take().unwrap().write_all(b"piped\n").unwrap();
    let status = wait_bounded(&mut child, HANG_TIMEOUT, "detached wrapper without ctty");
    let mut out = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut out)
        .unwrap();
    assert!(status.success(), "status={status:?}");
    assert_eq!(out.trim(), "got:piped");
}
