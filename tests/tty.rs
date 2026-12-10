//! End-to-end PTY tests of controlling-terminal foreground ownership for wrapped commands.
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::io::{AsRawFd, FromRawFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
const TEST_MACHINE_CAPACITY: &str = "cpus=8,mem_avail=16000";
/// Strict timeout so a SIGTTIN/SIGTTOU or SIGSTOP hang fails fast rather than stalling CI.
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
            .env("NICELY_TEST_MACHINE", TEST_MACHINE_CAPACITY)
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let e = Env { dir, server };
        wait_for(&e.dir.join("s"));
        // Helper script used by tests to keep a wrapped command (CMD) alive until the test creates
        // a release file (`$1`, default `go`), exiting automatically if the test's temp dir is
        // removed so a failed test never leaves a stray sleeper behind.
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
            .env("NICELY_TEST_MACHINE", TEST_MACHINE_CAPACITY)
            .current_dir(&self.dir);
        c
    }

    fn python_controller(&self, script: &str, extra_args: &[&Path]) -> Command {
        let mut c = Command::new("python3");
        c.args(["-c", script, NICELY]).arg(&self.dir);
        for arg in extra_args {
            c.arg(arg);
        }
        c.env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env("XDG_STATE_HOME", &self.dir)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_CLASS")
            .env_remove("NICELY_GROUP")
            .env("NICELY_TEST_MACHINE", TEST_MACHINE_CAPACITY)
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

/// Drains a PTY master fd on a background thread using short `poll` timeouts.
///
/// Using `poll` ensures `finish()` and `Drop` return promptly and close the cloned master fd even
/// when a failed child leaves an orphaned descendant holding the slave side open.
struct PtyDrain {
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<String>>,
}

impl PtyDrain {
    fn start(master: File) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = stop.clone();
        let handle = thread::spawn(move || {
            let mut master = master;
            let fd = master.as_raw_fd();
            let mut out = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let stopping = stop_flag.load(Ordering::Relaxed);
                let mut pfd = libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                let timeout_ms = if stopping { 0 } else { 50 };
                let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
                if rc < 0 {
                    if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                        continue;
                    }
                    break;
                }
                if rc == 0 {
                    if stopping {
                        break;
                    }
                    continue;
                }
                if (pfd.revents & libc::POLLIN) != 0 {
                    match master.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => out.extend_from_slice(&buf[..n]),
                        Err(e) if e.raw_os_error() == Some(libc::EIO) => break,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                } else if (pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
                    break;
                }
            }
            String::from_utf8_lossy(&out).into_owned()
        });
        Self {
            stop,
            handle: Some(handle),
        }
    }

    fn finish(mut self) -> String {
        self.stop.store(true, Ordering::Relaxed);
        self.handle
            .take()
            .map(|h| h.join().unwrap_or_default())
            .unwrap_or_default()
    }
}

impl Drop for PtyDrain {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Kills a spawned PTY child, its process group, and (if available) the PTY's current foreground
/// process group so no orphaned wrapper or CMD keeps the slave fd open.
fn kill_pty_tree(child_pid: i32, master: Option<&File>) {
    let my_pgrp = unsafe { libc::getpgrp() };
    if let Some(m) = master {
        let fg = unsafe { libc::tcgetpgrp(m.as_raw_fd()) };
        if fg > 0 && fg != my_pgrp {
            unsafe { libc::killpg(fg, libc::SIGKILL) };
        }
    }
    if child_pid > 0 && child_pid != my_pgrp {
        unsafe {
            libc::killpg(child_pid, libc::SIGKILL);
            libc::kill(child_pid, libc::SIGKILL);
        }
    }
}

/// Waits for `child` up to `timeout`; kills its process group(s) and panics if it hangs.
fn wait_bounded(
    child: &mut Child,
    master: Option<&File>,
    timeout: Duration,
    what: &str,
) -> std::process::ExitStatus {
    let t = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            if !status.success() {
                kill_pty_tree(child.id() as i32, master);
            }
            return status;
        }
        if t.elapsed() >= timeout {
            kill_pty_tree(child.id() as i32, master);
            let _ = child.wait();
            panic!(
                "timed out after {timeout:?} waiting for {what} (likely stopped on SIGTTIN/SIGTTOU/SIGSTOP)"
            );
        }
        sleep(Duration::from_millis(20));
    }
}

#[test]
fn foreground_pty_cmd_touching_tty_completes_without_hanging() {
    let e = Env::new("fg-read");
    let (mut master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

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

    let status = wait_bounded(
        &mut child,
        Some(&master),
        HANG_TIMEOUT,
        "foreground cmd reading pty",
    );
    drop(master);
    let output = drain.finish();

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
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let result_path = e.dir.join("result.txt");
    let script = r#"
import os, signal, subprocess, sys, time

nicely, work, result_path = sys.argv[1:4]
signal.signal(signal.SIGTTOU, signal.SIG_IGN)
shell_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == shell_pgrp, f"initial fg {os.tcgetpgrp(0)} != {shell_pgrp}"

def child_setup():
    os.setpgid(0, 0)
    os.tcsetpgrp(0, os.getpid())
    signal.signal(signal.SIGTTOU, signal.SIG_DFL)

proc = None
wrapper_pgrp = None
try:
    # 1. Normal exit restores foreground to the wrapper's job process group.
    proc = subprocess.Popen(
        [nicely, "--cpus", "1", "--", "sh", "-c", "read x; echo got:$x"],
        preexec_fn=child_setup,
    )
    wrapper_pgrp = proc.pid
    rc = proc.wait(timeout=8.0)
    proc = None
    assert rc == 0, f"normal run rc={rc}"
    fg_after_normal = os.tcgetpgrp(0)
    assert fg_after_normal == wrapper_pgrp, f"after normal exit fg={fg_after_normal} != {wrapper_pgrp}"
    os.tcsetpgrp(0, shell_pgrp)

    # 2. `exec nicely ...` preserves process-group leadership, transfers, and restores foreground.
    proc = subprocess.Popen(
        ["sh", "-c", f"exec '{nicely}' --cpus 1 -- sh -c 'read x; echo exec:$x'"],
        preexec_fn=child_setup,
    )
    wrapper_pgrp = proc.pid
    rc = proc.wait(timeout=8.0)
    proc = None
    assert rc == 0, f"exec nicely rc={rc}"
    fg_after_exec = os.tcgetpgrp(0)
    assert fg_after_exec == wrapper_pgrp, f"after exec nicely fg={fg_after_exec} != {wrapper_pgrp}"
    os.tcsetpgrp(0, shell_pgrp)

    # 3. Failed exec (exit 127) restores foreground to the wrapper's job process group.
    proc = subprocess.Popen(
        [nicely, "--cpus", "1", "--", "/nonexistent-nicely-cmd-test"],
        preexec_fn=child_setup,
    )
    wrapper_pgrp = proc.pid
    rc = proc.wait(timeout=8.0)
    proc = None
    assert rc == 127, f"expected 127, got {rc}"
    fg_after_missing = os.tcgetpgrp(0)
    assert fg_after_missing == wrapper_pgrp, f"after missing cmd fg={fg_after_missing} != {wrapper_pgrp}"
    os.tcsetpgrp(0, shell_pgrp)

    # 4. Signalling the wrapper itself restores foreground to the wrapper's job process group.
    ready = os.path.join(work, "sig-ready")
    proc = subprocess.Popen(
        [
            nicely, "--cpus", "1", "--", "sh", "-c",
            f"touch '{ready}'; exec '{os.path.join(work, 'hold')}' sig-go"
        ],
        preexec_fn=child_setup,
    )
    wrapper_pgrp = proc.pid
    deadline = time.monotonic() + 8.0
    while not os.path.exists(ready):
        assert proc.poll() is None, f"wrapper exited early: {proc.returncode}"
        assert time.monotonic() < deadline, "cmd never started"
        time.sleep(0.02)

    fg_during = os.tcgetpgrp(0)
    assert fg_during not in (shell_pgrp, wrapper_pgrp), (
        f"expected cmd pgrp to own foreground, got {fg_during} (shell={shell_pgrp}, wrapper={wrapper_pgrp})"
    )

    os.kill(proc.pid, signal.SIGTERM)
    rc = proc.wait(timeout=8.0)
    proc = None
    assert rc == 128 + signal.SIGTERM, f"expected 128+SIGTERM, got {rc}"
    fg_after_sig = os.tcgetpgrp(0)
    assert fg_after_sig == wrapper_pgrp, f"after SIGTERM fg={fg_after_sig} != {wrapper_pgrp}"
    os.tcsetpgrp(0, shell_pgrp)

    with open(result_path, "w") as f:
        f.write("ok\n")
finally:
    for pg in (wrapper_pgrp, os.tcgetpgrp(0)):
        if pg and pg > 0 and pg != shell_pgrp:
            try:
                os.killpg(pg, signal.SIGKILL)
            except OSError:
                pass
    if proc is not None:
        try:
            proc.kill()
            proc.wait(timeout=2.0)
        except Exception:
            pass
    try:
        os.tcsetpgrp(0, shell_pgrp)
    except OSError:
        pass
"#;

    let mut c = e.python_controller(script, &[&result_path]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    master.write_all(b"first\nsecond\n").unwrap();
    master.flush().unwrap();

    let status = wait_bounded(
        &mut child,
        Some(&master),
        HANG_TIMEOUT,
        "foreground restore controller",
    );
    drop(master);
    let output = drain.finish();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
    assert!(
        output.contains("got:first"),
        "expected normal run output, got:\n{output}"
    );
    assert!(
        output.contains("exec:second"),
        "expected exec nicely run output, got:\n{output}"
    );
}

#[test]
fn job_control_stop_and_resume_mirrors_child_stop_and_restores_foreground() {
    let e = Env::new("jobctl");
    let (mut master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let ready_resume = e.dir.join("resume-ready");
    let result_path = e.dir.join("jobctl.txt");
    let script = r#"
import os, signal, subprocess, sys, time

nicely, work, resume_ready, result_path = sys.argv[1:5]

# Mimic an interactive shell: ignore SIGTTOU while managing job process groups.
signal.signal(signal.SIGTTOU, signal.SIG_IGN)
shell_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == shell_pgrp

def child_setup():
    os.setpgid(0, 0)
    os.tcsetpgrp(0, os.getpid())
    signal.signal(signal.SIGTTOU, signal.SIG_DFL)

def waitpid_bounded(pid, flags, timeout, what):
    deadline = time.monotonic() + timeout
    while True:
        wpid, st = os.waitpid(pid, flags | os.WNOHANG)
        if wpid != 0:
            return wpid, st
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.02)

ready = os.path.join(work, "job-ready")
proc = None
wrapper_pgrp = None
cmd_pgrp = None
try:
    proc = subprocess.Popen(
        [
            nicely, "--cpus", "1", "--", "sh", "-c",
            f"touch '{ready}'; while [ ! -e '{resume_ready}' ]; do sleep 0.02; done; read x; echo resumed:$x"
        ],
        preexec_fn=child_setup,
    )
    wrapper_pgrp = proc.pid

    deadline = time.monotonic() + 8.0
    while not os.path.exists(ready):
        assert proc.poll() is None, f"wrapper exited early: {proc.returncode}"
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
    wpid, st = waitpid_bounded(proc.pid, os.WUNTRACED, 5.0, "wrapper to stop")
    assert wpid == proc.pid and os.WIFSTOPPED(st), f"expected wrapper stopped, got wpid={wpid} st={st}"
    assert os.tcgetpgrp(0) == wrapper_pgrp, f"expected fg restored to wrapper {wrapper_pgrp}, got {os.tcgetpgrp(0)}"

    # Shell reclaims foreground, then mimics `fg`: gives foreground to wrapper and SIGCONTs it.
    os.tcsetpgrp(0, shell_pgrp)
    os.tcsetpgrp(0, wrapper_pgrp)
    os.killpg(wrapper_pgrp, signal.SIGCONT)

    # Let CMD proceed to `read x`, proving foreground was re-transferred to CMD on resume.
    open(resume_ready, "w").close()
    wpid, st = waitpid_bounded(proc.pid, 0, 5.0, "wrapper to exit after resume")
    proc = None
    assert wpid == wrapper_pgrp and os.WIFEXITED(st) and os.WEXITSTATUS(st) == 0, f"bad exit st={st}"
    assert os.tcgetpgrp(0) == wrapper_pgrp, f"expected fg restored on exit to {wrapper_pgrp}, got {os.tcgetpgrp(0)}"

    os.tcsetpgrp(0, shell_pgrp)
    with open(result_path, "w") as f:
        f.write("ok\n")
finally:
    for pg in (cmd_pgrp, wrapper_pgrp, os.tcgetpgrp(0)):
        if pg and pg > 0 and pg != shell_pgrp:
            try:
                os.killpg(pg, signal.SIGKILL)
            except OSError:
                pass
    if proc is not None:
        try:
            proc.kill()
            proc.wait(timeout=2.0)
        except Exception:
            pass
    try:
        os.tcsetpgrp(0, shell_pgrp)
    except OSError:
        pass
"#;

    let mut c = e.python_controller(script, &[&ready_resume, &result_path]);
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
        let _ = master.write_all(b"after-stop\n");
        let _ = master.flush();
    }

    let status = match early_status {
        Some(st) => {
            if !st.success() {
                kill_pty_tree(child.id() as i32, Some(&master));
            }
            st
        }
        None => wait_bounded(
            &mut child,
            Some(&master),
            HANG_TIMEOUT,
            "job control stop/resume test",
        ),
    };
    drop(master);
    let output = drain.finish();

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
    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let result_path = e.dir.join("bg.txt");
    let script = r#"
import os, signal, subprocess, sys, time

nicely, work, result_path = sys.argv[1:4]
fg_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == fg_pgrp

ready = os.path.join(work, "bg-ready")
go = os.path.join(work, "bg-go")
proc = None
try:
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
        assert proc.poll() is None, f"background wrapper exited early: {proc.returncode}"
        assert time.monotonic() < deadline, "background cmd never started"
        time.sleep(0.02)

    # The terminal's foreground group must remain untouched while the background task runs.
    assert os.tcgetpgrp(0) == fg_pgrp, f"background wrapper stole foreground: {os.tcgetpgrp(0)} != {fg_pgrp}"

    open(go, "w").close()
    rc = proc.wait(timeout=8.0)
    proc = None
    assert rc == 0, f"background run failed: rc={rc}"
    assert os.tcgetpgrp(0) == fg_pgrp, f"foreground changed on exit: {os.tcgetpgrp(0)} != {fg_pgrp}"

    with open(result_path, "w") as f:
        f.write("ok\n")
finally:
    if proc is not None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            pass
        try:
            proc.kill()
            proc.wait(timeout=2.0)
        except Exception:
            pass
"#;

    let mut c = e.python_controller(script, &[&result_path]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    let status = wait_bounded(
        &mut child,
        Some(&master),
        HANG_TIMEOUT,
        "background wrapper test",
    );
    drop(master);
    let output = drain.finish();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
}

fn proc_state(pid: i32) -> String {
    let out = Command::new("ps")
        .args(["-o", "state=", "-p", &pid.to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn wait_for_stopped(pid: i32) {
    let t = Instant::now();
    loop {
        let st = proc_state(pid);
        if st.starts_with('T') {
            return;
        }
        assert!(
            t.elapsed() < HANG_TIMEOUT,
            "pid {pid} never entered stopped state: {st:?}"
        );
        sleep(Duration::from_millis(20));
    }
}

#[test]
fn non_tty_wrapper_does_not_mirror_child_sigstop_and_returns_cmd_exit_code() {
    let e = Env::new("nostop-mirror");
    let cmd_pid_path = e.dir.join("cmd.pid");
    let ready = e.dir.join("stop-ready");
    let go = e.dir.join("stop-go");
    let script = format!(
        "echo $$ > '{}'; touch '{}'; '{}' stop-go; exit 42",
        cmd_pid_path.display(),
        ready.display(),
        e.dir.join("hold").display()
    );
    let mut c = e.nicely(&["--cpus", "1", "--", "sh", "-c", &script]);
    c.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    unsafe {
        c.pre_exec(|| {
            // Detach from any controlling terminal so no foreground transfer occurs.
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut wrapper = c.spawn().unwrap();
    wait_for(&ready);
    let cmd_pgid: i32 = fs::read_to_string(&cmd_pid_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    // Externally stop CMD's process group, wait until the OS reports it stopped, then resume it.
    assert_eq!(unsafe { libc::killpg(cmd_pgid, libc::SIGSTOP) }, 0);
    wait_for_stopped(cmd_pgid);

    assert_eq!(unsafe { libc::killpg(cmd_pgid, libc::SIGCONT) }, 0);
    fs::write(&go, "").unwrap();

    // Wrapper must NOT have stopped itself when CMD stopped; it must exit with CMD's code (42).
    let status = wait_bounded(
        &mut wrapper,
        None,
        Duration::from_secs(5),
        "non-tty wrapper after SIGSTOP/SIGCONT on CMD",
    );
    assert_eq!(status.code(), Some(42), "status={status:?}");
}

#[test]
fn pty_session_leader_wrapper_does_not_mirror_child_sigstop_and_returns_cmd_exit_code() {
    let e = Env::new("sid-nostop");
    let (mut master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let cmd_pid_path = e.dir.join("cmd.pid");
    let ready = e.dir.join("sid-ready");
    let go = e.dir.join("sid-go");
    let script = format!(
        "echo $$ > '{}'; touch '{}'; '{}' sid-go; read x; echo got:$x; exit 42",
        cmd_pid_path.display(),
        ready.display(),
        e.dir.join("hold").display()
    );
    let mut c = e.nicely(&["--cpus", "1", "--", "sh", "-c", &script]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut wrapper = c.spawn().unwrap();
    let wrapper_pid = wrapper.id() as i32;
    drop(slave);

    wait_for(&ready);
    let cmd_pgid: i32 = fs::read_to_string(&cmd_pid_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_ne!(cmd_pgid, wrapper_pid);

    // Stop CMD's process group directly (as when an external `kill -STOP` or `^Z` hits a command
    // running under a session-leader PTY with no job-control parent).
    assert_eq!(unsafe { libc::killpg(cmd_pgid, libc::SIGSTOP) }, 0);
    wait_for_stopped(cmd_pgid);

    // A wrapper that wrongly mirrored the stop would stay stopped and time out below.
    assert_eq!(unsafe { libc::killpg(cmd_pgid, libc::SIGCONT) }, 0);
    fs::write(&go, "").unwrap();
    master.write_all(b"resumed\n").unwrap();
    master.flush().unwrap();

    let status = wait_bounded(
        &mut wrapper,
        Some(&master),
        Duration::from_secs(5),
        "pty session-leader wrapper after SIGSTOP/SIGCONT on CMD",
    );
    drop(master);
    let output = drain.finish();

    assert_eq!(
        status.code(),
        Some(42),
        "status={status:?}\noutput:\n{output}"
    );
    assert!(
        output.contains("got:resumed"),
        "expected session-leader foreground transfer to let CMD read pty, got:\n{output}"
    );
}

#[test]
fn pipeline_sibling_in_same_pgrp_keeps_foreground() {
    let e = Env::new("pipe-sibling");
    let (mut master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let result_path = e.dir.join("pipe.txt");
    let script = r#"
import os, signal, subprocess, sys, time

nicely, work, result_path = sys.argv[1:4]
job_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == job_pgrp

procs = []
try:
    # Case A: `nicely ... | sibling` (stdout is a pipe; sibling in job_pgrp reads /dev/tty).
    ready_a = os.path.join(work, "pipe-a-ready")
    go_a = os.path.join(work, "pipe-a-go")
    r_fd, w_fd = os.pipe()
    p_left = subprocess.Popen(
        [
            nicely, "--cpus", "1", "--", "sh", "-c",
            f"touch '{ready_a}'; '{os.path.join(work, 'hold')}' pipe-a-go; echo from-left"
        ],
        stdout=w_fd,
    )
    os.close(w_fd)
    procs.append(p_left)

    deadline = time.monotonic() + 8.0
    while not os.path.exists(ready_a):
        assert p_left.poll() is None, f"left stage exited early: {p_left.returncode}"
        assert time.monotonic() < deadline, "left cmd never started"
        time.sleep(0.02)

    # Sibling in job_pgrp must still own foreground and be able to read from the tty without SIGTTIN.
    assert os.tcgetpgrp(0) == job_pgrp, f"pipeline left stole fg: {os.tcgetpgrp(0)} != {job_pgrp}"
    sib = subprocess.run(["sh", "-c", "read line; echo sib:$line"], timeout=5.0)
    assert sib.returncode == 0, f"sibling failed reading tty: rc={sib.returncode}"

    open(go_a, "w").close()
    data = os.read(r_fd, 4096)
    os.close(r_fd)
    assert p_left.wait(timeout=8.0) == 0
    procs.remove(p_left)
    assert b"from-left" in data, f"unexpected pipe data: {data!r}"
    assert os.tcgetpgrp(0) == job_pgrp

    # Case B: `producer | nicely ...` (stdin is a pipe; stdout/stderr are the tty).
    ready_b = os.path.join(work, "pipe-b-ready")
    go_b = os.path.join(work, "pipe-b-go")
    r_fd2, w_fd2 = os.pipe()
    p_right = subprocess.Popen(
        [
            nicely, "--cpus", "1", "--", "sh", "-c",
            f"touch '{ready_b}'; exec '{os.path.join(work, 'hold')}' pipe-b-go"
        ],
        stdin=r_fd2,
    )
    os.close(r_fd2)
    procs.append(p_right)

    deadline = time.monotonic() + 8.0
    while not os.path.exists(ready_b):
        assert p_right.poll() is None, f"right stage exited early: {p_right.returncode}"
        assert time.monotonic() < deadline, "right cmd never started"
        time.sleep(0.02)

    assert os.tcgetpgrp(0) == job_pgrp, f"pipeline right stole fg: {os.tcgetpgrp(0)} != {job_pgrp}"
    os.close(w_fd2)
    open(go_b, "w").close()
    assert p_right.wait(timeout=8.0) == 0
    procs.remove(p_right)
    assert os.tcgetpgrp(0) == job_pgrp

    with open(result_path, "w") as f:
        f.write("ok\n")
finally:
    fg = os.tcgetpgrp(0)
    if fg > 0 and fg != job_pgrp:
        try:
            os.killpg(fg, signal.SIGKILL)
        except OSError:
            pass
    for p in procs:
        try:
            p.kill()
            p.wait(timeout=2.0)
        except Exception:
            pass
"#;

    let mut c = e.python_controller(script, &[&result_path]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    master.write_all(b"sibling-input\n").unwrap();
    master.flush().unwrap();

    let status = wait_bounded(
        &mut child,
        Some(&master),
        HANG_TIMEOUT,
        "pipeline sibling foreground test",
    );
    drop(master);
    let output = drain.finish();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
    assert!(
        output.contains("sib:sibling-input"),
        "expected sibling to read from tty, got:\n{output}"
    );
}

#[test]
fn redirected_stdout_to_file_does_not_take_foreground() {
    let e = Env::new("redir-stdout");
    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let result_path = e.dir.join("redir.txt");
    let script = r#"
import os, signal, subprocess, sys, time

nicely, work, result_path = sys.argv[1:4]
caller_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == caller_pgrp

ready = os.path.join(work, "redir-ready")
go = os.path.join(work, "redir-go")
out_file = os.path.join(work, "cmd.out")
proc = None
try:
    with open(out_file, "wb") as f_out:
        proc = subprocess.Popen(
            [
                nicely, "--cpus", "1", "--", "sh", "-c",
                f"touch '{ready}'; '{os.path.join(work, 'hold')}' redir-go; echo redirected"
            ],
            stdout=f_out,
        )

    deadline = time.monotonic() + 8.0
    while not os.path.exists(ready):
        assert proc.poll() is None, f"wrapper exited early: {proc.returncode}"
        assert time.monotonic() < deadline, "redirected cmd never started"
        time.sleep(0.02)

    assert os.tcgetpgrp(0) == caller_pgrp, (
        f"redirected stdout wrapper took foreground: {os.tcgetpgrp(0)} != {caller_pgrp}"
    )

    open(go, "w").close()
    rc = proc.wait(timeout=8.0)
    proc = None
    assert rc == 0, f"redirected run failed: rc={rc}"
    assert os.tcgetpgrp(0) == caller_pgrp

    with open(out_file) as f_in:
        assert f_in.read().strip() == "redirected"

    with open(result_path, "w") as f:
        f.write("ok\n")
finally:
    fg = os.tcgetpgrp(0)
    if fg > 0 and fg != caller_pgrp:
        try:
            os.killpg(fg, signal.SIGKILL)
        except OSError:
            pass
    if proc is not None:
        try:
            proc.kill()
            proc.wait(timeout=2.0)
        except Exception:
            pass
"#;

    let mut c = e.python_controller(script, &[&result_path]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    let status = wait_bounded(
        &mut child,
        Some(&master),
        HANG_TIMEOUT,
        "redirected stdout test",
    );
    drop(master);
    let output = drain.finish();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
}

#[test]
fn nested_wrapper_does_not_steal_foreground_and_ctrl_z_stops_outer_job() {
    let e = Env::new("nested-ctrlz");
    let (mut master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let send_ctrl_z = e.dir.join("send-ctrl-z");
    let result_path = e.dir.join("nested.txt");
    let script = r#"
import os, signal, subprocess, sys, termios, time

nicely, work, send_ctrl_z, result_path = sys.argv[1:5]

signal.signal(signal.SIGTTOU, signal.SIG_IGN)
attrs = termios.tcgetattr(0)
attrs[3] |= termios.ISIG
attrs[6][termios.VSUSP] = b"\x1a"
termios.tcsetattr(0, termios.TCSANOW, attrs)

shell_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == shell_pgrp

def child_setup():
    os.setpgid(0, 0)
    os.tcsetpgrp(0, os.getpid())
    signal.signal(signal.SIGTTOU, signal.SIG_DFL)

def waitpid_bounded(pid, flags, timeout, what):
    deadline = time.monotonic() + timeout
    while True:
        wpid, st = os.waitpid(pid, flags | os.WNOHANG)
        if wpid != 0:
            return wpid, st
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.02)

def read_pid(path):
    try:
        with open(path) as f:
            return int(f.read().strip())
    except Exception:
        return None

outer_sh_pid_file = os.path.join(work, "outer-sh.pid")
inner_cmd_pid_file = os.path.join(work, "inner-cmd.pid")
inner_ready = os.path.join(work, "inner-ready")
inner_go = os.path.join(work, "inner-go")
hold = os.path.join(work, "hold")

proc = None
outer_pgrp = None
outer_sh_pgrp = None
inner_cmd_pgrp = None
try:
    outer_cmd = (
        f"echo $$ > '{outer_sh_pid_file}'; "
        f"'{nicely}' --cpus 1 -- sh -c "
        f"\"echo \\$\\$ > '{inner_cmd_pid_file}'; touch '{inner_ready}'; exec '{hold}' inner-go\"; "
        f"echo after"
    )
    proc = subprocess.Popen(
        [nicely, "--cpus", "2", "--", "sh", "-c", outer_cmd],
        preexec_fn=child_setup,
    )
    outer_pgrp = proc.pid

    deadline = time.monotonic() + 8.0
    while not os.path.exists(inner_ready):
        assert proc.poll() is None, f"outer wrapper exited early: {proc.returncode}"
        assert time.monotonic() < deadline, "nested inner cmd never started"
        time.sleep(0.02)

    outer_sh_pgrp = read_pid(outer_sh_pid_file)
    inner_cmd_pgrp = read_pid(inner_cmd_pid_file)
    assert outer_sh_pgrp is not None and inner_cmd_pgrp is not None
    assert inner_cmd_pgrp != outer_sh_pgrp

    fg_before = os.tcgetpgrp(0)

    # Trigger a real Ctrl-Z (\x1a) on the PTY master.
    open(send_ctrl_z, "w").close()

    # The outer job must stop cleanly instead of freezing the terminal on the inner CMD's pgrp.
    wpid, st = waitpid_bounded(proc.pid, os.WUNTRACED, 3.0, "outer wrapper to stop on Ctrl-Z")
    assert wpid == proc.pid and os.WIFSTOPPED(st), (
        f"expected outer wrapper stopped on Ctrl-Z, got wpid={wpid} st={st}"
    )
    assert fg_before == outer_sh_pgrp, (
        f"inner nested wrapper stole foreground before Ctrl-Z: "
        f"fg={fg_before}, outer_sh={outer_sh_pgrp}, inner_cmd={inner_cmd_pgrp}"
    )
    assert os.tcgetpgrp(0) == outer_pgrp, (
        f"expected fg restored to outer wrapper {outer_pgrp}, got {os.tcgetpgrp(0)}"
    )

    # Parent shell regains foreground control, then resumes the job (`fg`).
    os.tcsetpgrp(0, shell_pgrp)
    assert os.tcgetpgrp(0) == shell_pgrp
    os.tcsetpgrp(0, outer_pgrp)
    os.killpg(outer_pgrp, signal.SIGCONT)

    open(inner_go, "w").close()
    wpid, st = waitpid_bounded(proc.pid, 0, 5.0, "outer wrapper to exit after resume")
    proc = None
    assert wpid == outer_pgrp and os.WIFEXITED(st) and os.WEXITSTATUS(st) == 0, f"bad exit st={st}"
    assert os.tcgetpgrp(0) == outer_pgrp, (
        f"expected fg restored on exit to {outer_pgrp}, got {os.tcgetpgrp(0)}"
    )

    os.tcsetpgrp(0, shell_pgrp)
    with open(result_path, "w") as f:
        f.write("ok\n")
finally:
    for pg in (
        inner_cmd_pgrp,
        read_pid(inner_cmd_pid_file),
        outer_sh_pgrp,
        read_pid(outer_sh_pid_file),
        outer_pgrp,
        os.tcgetpgrp(0),
    ):
        if pg and pg > 0 and pg != shell_pgrp:
            try:
                os.killpg(pg, signal.SIGKILL)
            except OSError:
                pass
    if proc is not None:
        try:
            proc.kill()
            proc.wait(timeout=2.0)
        except Exception:
            pass
    try:
        os.tcsetpgrp(0, shell_pgrp)
    except OSError:
        pass
"#;

    let mut c = e.python_controller(script, &[&send_ctrl_z, &result_path]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    let t = Instant::now();
    let mut early_status = None;
    while !send_ctrl_z.exists() {
        if let Some(st) = child.try_wait().unwrap() {
            early_status = Some(st);
            break;
        }
        if t.elapsed() >= HANG_TIMEOUT {
            break;
        }
        sleep(Duration::from_millis(20));
    }
    if send_ctrl_z.exists() {
        let _ = master.write_all(b"\x1a");
        let _ = master.flush();
    }

    let status = match early_status {
        Some(st) => {
            if !st.success() {
                kill_pty_tree(child.id() as i32, Some(&master));
            }
            st
        }
        None => wait_bounded(
            &mut child,
            Some(&master),
            HANG_TIMEOUT,
            "nested Ctrl-Z job-control test",
        ),
    };
    drop(master);
    let output = drain.finish();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
    assert!(
        output.contains("after"),
        "expected outer shell to finish after resume, got:\n{output}"
    );
}

#[test]
fn same_group_sibling_wrappers_do_not_steal_foreground() {
    let e = Env::new("same-pgrp-sib");
    let (mut master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let ready_read = e.dir.join("ready-read");
    let result_path = e.dir.join("sib.txt");
    let script = r#"
import os, signal, subprocess, sys, time

nicely, work, ready_read, result_path = sys.argv[1:5]
parent_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == parent_pgrp

def read_pid(path):
    try:
        with open(path) as f:
            return int(f.read().strip())
    except Exception:
        return None

hold = os.path.join(work, "hold")
pid1_file = os.path.join(work, "p1.pid")
pid2_file = os.path.join(work, "p2.pid")
ready1 = os.path.join(work, "p1.ready")
ready2 = os.path.join(work, "p2.ready")
go1 = os.path.join(work, "go1")
go2 = os.path.join(work, "go2")

procs = []
try:
    # Two wrappers started by one non-shell parent in its own process group (like `make -j` recipes).
    p1 = subprocess.Popen([
        nicely, "--cpus", "1", "--", "sh", "-c",
        f"echo $$ > '{pid1_file}'; touch '{ready1}'; exec '{hold}' go1"
    ])
    procs.append(p1)
    p2 = subprocess.Popen([
        nicely, "--cpus", "1", "--", "sh", "-c",
        f"echo $$ > '{pid2_file}'; touch '{ready2}'; exec '{hold}' go2"
    ])
    procs.append(p2)

    deadline = time.monotonic() + 8.0
    while not (os.path.exists(ready1) and os.path.exists(ready2)):
        for idx, p in enumerate((p1, p2), 1):
            assert p.poll() is None, f"sibling wrapper {idx} exited early: {p.returncode}"
        assert time.monotonic() < deadline, "sibling wrapped commands never started"
        time.sleep(0.02)

    assert os.tcgetpgrp(0) == parent_pgrp, (
        f"same-group sibling wrapper stole foreground: fg={os.tcgetpgrp(0)} != parent={parent_pgrp}"
    )

    # Another sibling in parent_pgrp must still be able to read the controlling tty without SIGTTIN.
    open(ready_read, "w").close()
    sib = subprocess.run(["sh", "-c", "read line; echo sib:$line"], timeout=5.0)
    assert sib.returncode == 0, f"sibling in parent_pgrp failed reading tty: rc={sib.returncode}"

    open(go1, "w").close()
    open(go2, "w").close()
    assert p1.wait(timeout=8.0) == 0
    procs.remove(p1)
    assert p2.wait(timeout=8.0) == 0
    procs.remove(p2)
    assert os.tcgetpgrp(0) == parent_pgrp

    with open(result_path, "w") as f:
        f.write("ok\n")
finally:
    for pg in (read_pid(pid1_file), read_pid(pid2_file), os.tcgetpgrp(0)):
        if pg and pg > 0 and pg != parent_pgrp:
            try:
                os.killpg(pg, signal.SIGKILL)
            except OSError:
                pass
    for p in procs:
        try:
            p.kill()
            p.wait(timeout=2.0)
        except Exception:
            pass
"#;

    let mut c = e.python_controller(script, &[&ready_read, &result_path]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    let t = Instant::now();
    let mut early_status = None;
    while !ready_read.exists() {
        if let Some(st) = child.try_wait().unwrap() {
            early_status = Some(st);
            break;
        }
        if t.elapsed() >= HANG_TIMEOUT {
            break;
        }
        sleep(Duration::from_millis(20));
    }
    if ready_read.exists() {
        let _ = master.write_all(b"parent-group-ok\n");
        let _ = master.flush();
    }

    let status = match early_status {
        Some(st) => {
            if !st.success() {
                kill_pty_tree(child.id() as i32, Some(&master));
            }
            st
        }
        None => wait_bounded(
            &mut child,
            Some(&master),
            HANG_TIMEOUT,
            "same-group sibling wrappers test",
        ),
    };
    drop(master);
    let output = drain.finish();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
    assert!(
        output.contains("sib:parent-group-ok"),
        "expected sibling in parent group to read tty, got:\n{output}"
    );
}

#[test]
fn redirected_stderr_cmd_calling_tcsetattr_does_not_stop_on_sigttou() {
    // Minimal PTY repro of `nicely -- python -c 'import readline' 2>/dev/null` (and pytest's
    // `_readline_workaround` under libedit / python-build-standalone): stderr is redirected away
    // from the controlling terminal, so `open_owned_tty()` declines foreground transfer, while
    // `supervise()` still places CMD in a new background process group on the PTY. `stty` calls
    // `tcsetattr(0, ...)` portably across Linux and macOS, raising SIGTTOU when backgrounded.
    let e = Env::new("ttou-redir");
    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let mut c = e.nicely(&[
        "--cpus",
        "1",
        "--",
        "sh",
        "-c",
        "stty -echo; stty echo; echo tty-ok",
    ]);
    attach_as_pty_session_leader(&mut c, &slave);
    c.stderr(Stdio::null());
    let mut child = c.spawn().unwrap();
    drop(slave);

    let status = wait_bounded(
        &mut child,
        Some(&master),
        Duration::from_secs(5),
        "redirected-stderr cmd calling tcsetattr on pty",
    );
    drop(master);
    let output = drain.finish();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert!(
        output.contains("tty-ok"),
        "expected cmd to complete tcsetattr without SIGTTOU stop, got:\n{output}"
    );
}

#[test]
fn shared_pgrp_cmd_calling_tcsetattr_does_not_stop_on_sigttou() {
    // Minimal PTY repro of `bash -c 'a && nicely ... && b'` and `timeout N nicely ...`:
    // the wrapper is in the PTY's foreground process group but is not its process-group leader
    // (`getpgrp() != getpid()`), so `open_owned_tty()` declines foreground transfer while
    // `supervise()` still moves CMD into a background process group on the PTY.
    let e = Env::new("ttou-shared-pgrp");
    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let cmd = format!(
        "true && '{NICELY}' --cpus 1 -- sh -c 'stty -echo; stty echo; echo tty-ok' && true"
    );
    let mut c = Command::new("sh");
    c.args(["-c", &cmd])
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env("NICELY_CGROUP", "0")
        .env("XDG_STATE_HOME", &e.dir)
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_CLASS")
        .env_remove("NICELY_GROUP")
        .env("NICELY_TEST_MACHINE", TEST_MACHINE_CAPACITY)
        .current_dir(&e.dir);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    let status = wait_bounded(
        &mut child,
        Some(&master),
        Duration::from_secs(5),
        "non-leader wrapper cmd calling tcsetattr on pty",
    );
    drop(master);
    let output = drain.finish();

    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert!(
        output.contains("tty-ok"),
        "expected cmd under shared-pgrp wrapper to complete tcsetattr without SIGTTOU stop, got:\n{output}"
    );
}
