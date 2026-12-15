//! End-to-end PTY tests of controlling-terminal foreground ownership for wrapped commands.
use std::fs::{self, File};
use std::io::{self, BufRead, Read, Write};
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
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
            .args(["serve", "--no-feedback", "--pool", "4"])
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
        // Helper script, run as `sh hold [GATE]`, that keeps a wrapped command (CMD) alive until
        // the test releases gate `GATE` (default `go`) by opening it for writing (`open(gate, "w")`
        // or [`release`]). It blocks reading a FIFO rather than polling, and runs through `sh`
        // because macOS scans a just-written executable before its first exec: both take seconds
        // on a loaded machine. A gate released before `hold` made it is a regular file, so `hold`
        // returns at once; a gate in a removed temp dir exits 1. [`Env`]'s drop releases leftovers.
        fs::write(
            e.dir.join("hold"),
            "f=\"$(dirname \"$0\")/${1:-go}\"\nmkfifo \"$f\" 2>/dev/null\n[ -e \"$f\" ] || exit 1\n[ -p \"$f\" ] || exit 0\nread _ < \"$f\"\nexit 0\n",
        )
        .unwrap();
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

    fn status_json(&self) -> serde_json::Value {
        let out = self.nicely(&["status", "--json"]).output().unwrap();
        assert!(
            out.status.success(),
            "status --json failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    }

    fn events(&self) -> Vec<serde_json::Value> {
        let state = self.dir.join("nicely");
        let mut out = Vec::new();
        for entry in fs::read_dir(&state).into_iter().flatten().flatten() {
            let name = entry.file_name();
            let s = name.to_string_lossy();
            if s.starts_with("events-") && s.ends_with(".jsonl") {
                for line in fs::read_to_string(entry.path()).unwrap_or_default().lines() {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
                        out.push(v);
                    }
                }
            }
        }
        out
    }

    fn wait_for_tasks(&self, task_name: &str, min_count: usize) -> Vec<serde_json::Value> {
        let t = Instant::now();
        loop {
            let found: Vec<serde_json::Value> = self
                .events()
                .into_iter()
                .filter(|v| v["kind"] == "task" && v["task"] == task_name)
                .collect();
            if found.len() >= min_count {
                return found;
            }
            assert!(
                t.elapsed() < HANG_TIMEOUT,
                "timed out waiting for {min_count} task events for {task_name:?}; saw {found:?}"
            );
            sleep(Duration::from_millis(20));
        }
    }

    fn server_log_events(&self) -> Vec<serde_json::Value> {
        fs::read_to_string(self.dir.join("server.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .collect()
    }

    fn wait_for_idle_status(&self) {
        let t = Instant::now();
        loop {
            let st = self.status_json();
            if st["cpus_used"].as_u64() == Some(0)
                && st["running"].as_array().is_some_and(|a| a.is_empty())
            {
                return;
            }
            assert!(
                t.elapsed() < HANG_TIMEOUT,
                "server never released grant: {st}"
            );
            sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        // Wake any `hold` still blocked on a gate, so a failed test leaves no process behind.
        for entry in fs::read_dir(&self.dir).into_iter().flatten().flatten() {
            if entry.file_type().is_ok_and(|t| t.is_fifo()) {
                let _ = fs::OpenOptions::new()
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(entry.path());
            }
        }
        let _ = self.server.kill();
        let _ = self.server.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// Releases a `hold` gate: opening it waits for `hold` to open it, so it runs off the calling
/// thread and a CMD that never gets there fails the test's own wait instead of hanging it.
fn release(gate: PathBuf) -> thread::JoinHandle<io::Result<()>> {
    thread::spawn(move || fs::write(gate, ""))
}

/// Streams the lines of a wrapper's stderr off-thread, so a test can wait for one (an event the
/// wrapper prints, such as seeing CMD stopped) without polling or hanging on a silent wrapper.
struct Lines(std::sync::mpsc::Receiver<String>);

impl Lines {
    fn start(r: impl Read + Send + 'static) -> Self {
        let (tx, rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            for line in io::BufReader::new(r).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Lines(rx)
    }

    /// Waits for a line containing `needle`, failing if the stream ends or stays silent for
    /// [`HANG_TIMEOUT`].
    fn wait_for(&self, needle: &str) -> String {
        let mut seen = Vec::new();
        loop {
            match self.0.recv_timeout(HANG_TIMEOUT) {
                Ok(line) if line.contains(needle) => return line,
                Ok(line) => seen.push(line),
                Err(e) => panic!("no line containing {needle:?} ({e}); saw {seen:?}"),
            }
        }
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
    out: Arc<(Mutex<Vec<u8>>, Condvar)>,
    handle: Option<thread::JoinHandle<()>>,
}

impl PtyDrain {
    fn start(master: File) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = stop.clone();
        let out = Arc::new((Mutex::new(Vec::new()), Condvar::new()));
        let shared = out.clone();
        let handle = thread::spawn(move || {
            let mut master = master;
            let fd = master.as_raw_fd();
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
                        Ok(n) => {
                            shared.0.lock().unwrap().extend_from_slice(&buf[..n]);
                            shared.1.notify_all();
                        }
                        Err(e) if e.raw_os_error() == Some(libc::EIO) => break,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                } else if (pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
                    break;
                }
            }
        });
        Self {
            stop,
            out,
            handle: Some(handle),
        }
    }

    /// Waits until the terminal has shown `needle`, failing after [`HANG_TIMEOUT`] without it.
    fn wait_for(&self, needle: &str) {
        let (out, cv) = &*self.out;
        let (out, res) = cv
            .wait_timeout_while(out.lock().unwrap(), HANG_TIMEOUT, |o| {
                !String::from_utf8_lossy(o).contains(needle)
            })
            .unwrap();
        assert!(
            !res.timed_out(),
            "terminal never showed {needle:?}; got:\n{}",
            String::from_utf8_lossy(&out)
        );
    }

    fn finish(mut self) -> String {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        String::from_utf8_lossy(&self.out.0.lock().unwrap()).into_owned()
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
    rc = proc.wait()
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
    rc = proc.wait()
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
    rc = proc.wait()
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
            f"touch '{ready}'; exec sh '{os.path.join(work, 'hold')}' sig-go"
        ],
        preexec_fn=child_setup,
    )
    wrapper_pgrp = proc.pid
    while not os.path.exists(ready):
        assert proc.poll() is None, f"wrapper exited early: {proc.returncode}"
        time.sleep(0.02)

    fg_during = os.tcgetpgrp(0)
    assert fg_during not in (shell_pgrp, wrapper_pgrp), (
        f"expected cmd pgrp to own foreground, got {fg_during} (shell={shell_pgrp}, wrapper={wrapper_pgrp})"
    )

    os.kill(proc.pid, signal.SIGTERM)
    rc = proc.wait()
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

    while not os.path.exists(ready):
        assert proc.poll() is None, f"wrapper exited early: {proc.returncode}"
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
            f"touch '{ready}'; exec sh '{os.path.join(work, 'hold')}' bg-go"
        ],
        preexec_fn=lambda: os.setpgid(0, 0),
    )
    assert proc.pid != fg_pgrp

    while not os.path.exists(ready):
        assert proc.poll() is None, f"background wrapper exited early: {proc.returncode}"
        time.sleep(0.02)

    # The terminal's foreground group must remain untouched while the background task runs.
    assert os.tcgetpgrp(0) == fg_pgrp, f"background wrapper stole foreground: {os.tcgetpgrp(0)} != {fg_pgrp}"

    open(go, "w").close()
    rc = proc.wait()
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

#[test]
fn non_tty_wrapper_does_not_mirror_child_sigstop_and_returns_cmd_exit_code() {
    let e = Env::new("nostop-mirror");
    let cmd_pid_path = e.dir.join("cmd.pid");
    let ready = e.dir.join("stop-ready");
    let go = e.dir.join("stop-go");
    let script = format!(
        "echo $$ > '{}'; touch '{}'; sh '{}' stop-go; exit 42",
        cmd_pid_path.display(),
        ready.display(),
        e.dir.join("hold").display()
    );
    let mut c = e.nicely(&["--cpus", "1", "--", "sh", "-c", &script]);
    c.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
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
    let stderr = Lines::start(wrapper.stderr.take().unwrap());
    wait_for(&ready);
    let cmd_pgid: i32 = fs::read_to_string(&cmd_pid_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    // Externally stop CMD's process group, wait until the wrapper reports it stopped, then resume it.
    assert_eq!(unsafe { libc::killpg(cmd_pgid, libc::SIGSTOP) }, 0);
    stderr.wait_for("stopped by SIGSTOP");

    assert_eq!(unsafe { libc::killpg(cmd_pgid, libc::SIGCONT) }, 0);
    let writer = release(go);

    // Wrapper must NOT have stopped itself when CMD stopped; it must exit with CMD's code (42).
    let status = wait_bounded(
        &mut wrapper,
        None,
        HANG_TIMEOUT,
        "non-tty wrapper after SIGSTOP/SIGCONT on CMD",
    );
    assert_eq!(status.code(), Some(42), "status={status:?}");
    writer.join().unwrap().unwrap();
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
        "echo $$ > '{}'; touch '{}'; sh '{}' sid-go; read x; echo got:$x; exit 42",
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
    drain.wait_for("stopped by SIGSTOP");

    // A wrapper that wrongly mirrored the stop would stay stopped and time out below.
    assert_eq!(unsafe { libc::killpg(cmd_pgid, libc::SIGCONT) }, 0);
    let writer = release(go);
    master.write_all(b"resumed\n").unwrap();
    master.flush().unwrap();

    let status = wait_bounded(
        &mut wrapper,
        Some(&master),
        HANG_TIMEOUT,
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
    writer.join().unwrap().unwrap();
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
            f"touch '{ready_a}'; sh '{os.path.join(work, 'hold')}' pipe-a-go; echo from-left"
        ],
        stdout=w_fd,
    )
    os.close(w_fd)
    procs.append(p_left)

    while not os.path.exists(ready_a):
        assert p_left.poll() is None, f"left stage exited early: {p_left.returncode}"
        time.sleep(0.02)

    # Sibling in job_pgrp must still own foreground and be able to read from the tty without SIGTTIN.
    assert os.tcgetpgrp(0) == job_pgrp, f"pipeline left stole fg: {os.tcgetpgrp(0)} != {job_pgrp}"
    # WUNTRACED: a sibling stopped by SIGTTIN fails here at once rather than hanging.
    sib = subprocess.Popen(["sh", "-c", "read line; echo sib:$line"])
    _, st = os.waitpid(sib.pid, os.WUNTRACED)
    assert os.WIFEXITED(st) and os.WEXITSTATUS(st) == 0, f"sibling failed reading tty: st={st}"

    open(go_a, "w").close()
    data = os.read(r_fd, 4096)
    os.close(r_fd)
    assert p_left.wait() == 0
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
            f"touch '{ready_b}'; exec sh '{os.path.join(work, 'hold')}' pipe-b-go"
        ],
        stdin=r_fd2,
    )
    os.close(r_fd2)
    procs.append(p_right)

    while not os.path.exists(ready_b):
        assert p_right.poll() is None, f"right stage exited early: {p_right.returncode}"
        time.sleep(0.02)

    assert os.tcgetpgrp(0) == job_pgrp, f"pipeline right stole fg: {os.tcgetpgrp(0)} != {job_pgrp}"
    os.close(w_fd2)
    open(go_b, "w").close()
    assert p_right.wait() == 0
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
                f"touch '{ready}'; sh '{os.path.join(work, 'hold')}' redir-go; echo redirected"
            ],
            stdout=f_out,
        )

    while not os.path.exists(ready):
        assert proc.poll() is None, f"wrapper exited early: {proc.returncode}"
        time.sleep(0.02)

    assert os.tcgetpgrp(0) == caller_pgrp, (
        f"redirected stdout wrapper took foreground: {os.tcgetpgrp(0)} != {caller_pgrp}"
    )

    open(go, "w").close()
    rc = proc.wait()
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
        f"\"echo \\$\\$ > '{inner_cmd_pid_file}'; touch '{inner_ready}'; exec sh '{hold}' inner-go\"; "
        f"echo after"
    )
    proc = subprocess.Popen(
        [nicely, "--cpus", "2", "--", "sh", "-c", outer_cmd],
        preexec_fn=child_setup,
    )
    outer_pgrp = proc.pid

    while not os.path.exists(inner_ready):
        assert proc.poll() is None, f"outer wrapper exited early: {proc.returncode}"
        time.sleep(0.02)

    outer_sh_pgrp = read_pid(outer_sh_pid_file)
    inner_cmd_pgrp = read_pid(inner_cmd_pid_file)
    assert outer_sh_pgrp is not None and inner_cmd_pgrp is not None
    assert inner_cmd_pgrp != outer_sh_pgrp

    fg_before = os.tcgetpgrp(0)

    # Trigger a real Ctrl-Z (\x1a) on the PTY master.
    open(send_ctrl_z, "w").close()

    # The outer job must stop cleanly instead of freezing the terminal on the inner CMD's pgrp.
    wpid, st = os.waitpid(proc.pid, os.WUNTRACED)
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
    wpid, st = os.waitpid(proc.pid, 0)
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
        f"echo $$ > '{pid1_file}'; touch '{ready1}'; exec sh '{hold}' go1"
    ])
    procs.append(p1)
    p2 = subprocess.Popen([
        nicely, "--cpus", "1", "--", "sh", "-c",
        f"echo $$ > '{pid2_file}'; touch '{ready2}'; exec sh '{hold}' go2"
    ])
    procs.append(p2)

    while not (os.path.exists(ready1) and os.path.exists(ready2)):
        for idx, p in enumerate((p1, p2), 1):
            assert p.poll() is None, f"sibling wrapper {idx} exited early: {p.returncode}"
        time.sleep(0.02)

    assert os.tcgetpgrp(0) == parent_pgrp, (
        f"same-group sibling wrapper stole foreground: fg={os.tcgetpgrp(0)} != parent={parent_pgrp}"
    )

    # Another sibling in parent_pgrp must still be able to read the controlling tty without SIGTTIN.
    open(ready_read, "w").close()
    # WUNTRACED: a sibling stopped by SIGTTIN fails here at once rather than hanging.
    sib = subprocess.Popen(["sh", "-c", "read line; echo sib:$line"])
    _, st = os.waitpid(sib.pid, os.WUNTRACED)
    assert os.WIFEXITED(st) and os.WEXITSTATUS(st) == 0, f"sibling in parent_pgrp failed reading tty: st={st}"

    open(go1, "w").close()
    open(go2, "w").close()
    assert p1.wait() == 0
    procs.remove(p1)
    assert p2.wait() == 0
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
    // `_readline_workaround` under libedit / python-build-standalone) with stderr redirected away
    // from the controlling terminal. `stty` calls `tcsetattr(0, ...)` portably across Linux and
    // macOS, raising SIGTTOU if CMD is ever backgrounded.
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
        HANG_TIMEOUT,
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
    // (`getpgrp() != getpid()`).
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
        HANG_TIMEOUT,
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

#[test]
fn timeout_wrapper_trigger_completes_tcsetattr_and_sigterm_wakes_stopped_child() {
    let e = Env::new("timeout-trigger");
    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    // Part 1 (portable across Linux and macOS): mimic GNU `timeout`'s exact process-group model
    // (timeout leads its own foreground pgrp and spawns nicely inside that pgrp without setpgid).
    let result_path = e.dir.join("timeout.txt");
    let script = r#"
import os, signal, subprocess, sys

nicely, work, result_path = sys.argv[1:4]
signal.signal(signal.SIGTTOU, signal.SIG_IGN)
shell_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == shell_pgrp

# Mimic GNU timeout: run in a dedicated foreground pgrp and spawn nicely inside the same pgrp.
def timeout_pgrp():
    os.setpgid(0, 0)
    os.tcsetpgrp(0, os.getpid())
    signal.signal(signal.SIGTTOU, signal.SIG_DFL)

inner = subprocess.Popen(
    [
        sys.executable,
        "-c",
        (
            "import subprocess, sys; "
            "rc = subprocess.call([sys.argv[1], '--cpus', '1', '--', 'sh', '-c', "
            "'stty -echo; stty echo; echo timeout-mimic-ok']); "
            "sys.exit(rc)"
        ),
        nicely,
    ],
    preexec_fn=timeout_pgrp,
)
rc = inner.wait()
os.tcsetpgrp(0, shell_pgrp)
assert rc == 0, f"timeout-mimic failed: rc={rc}"
with open(result_path, "w") as f:
    f.write("ok\n")
"#;
    let mut c = e.python_controller(script, &[&result_path]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    let status = wait_bounded(
        &mut child,
        Some(&master),
        HANG_TIMEOUT,
        "timeout-mimic foreground pgrp test",
    );
    drop(master);
    let output = drain.finish();
    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
    assert!(
        output.contains("timeout-mimic-ok"),
        "expected timeout-mimic output, got:\n{output}"
    );

    // Part 2: if real GNU `timeout` is available on PATH (Linux CI & Linux hosts), test it too.
    let has_timeout = Command::new("sh")
        .args(["-c", "command -v timeout >/dev/null 2>&1"])
        .status()
        .is_ok_and(|s| s.success());
    if has_timeout {
        let (master2, slave2) = open_pty();
        let drain2 = PtyDrain::start(master2.try_clone().unwrap());
        let mut tc = Command::new("timeout");
        // Longer than the wait below, so that wait (not `timeout`) is what bounds a hang.
        let limit = (HANG_TIMEOUT * 2).as_secs().to_string();
        tc.args([
            &limit,
            NICELY,
            "--cpus",
            "1",
            "--",
            "sh",
            "-c",
            "stty -echo; stty echo; echo real-timeout-ok",
        ])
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
        attach_as_pty_session_leader(&mut tc, &slave2);
        let mut tchild = tc.spawn().unwrap();
        drop(slave2);
        let tstatus = wait_bounded(
            &mut tchild,
            Some(&master2),
            HANG_TIMEOUT,
            "real timeout N nicely on pty",
        );
        drop(master2);
        let toutput = drain2.finish();
        assert!(tstatus.success(), "status={tstatus:?}\noutput:\n{toutput}");
        assert!(
            toutput.contains("real-timeout-ok"),
            "expected real-timeout-ok, got:\n{toutput}"
        );
    }

    // Part 3 (secondary compounding bug): SIGTERM sent to nicely must wake a stopped child via
    // SIGTERM + SIGCONT and exit promptly instead of hanging.
    let cmd_pid_path = e.dir.join("term-stopped.pid");
    let ready = e.dir.join("term-stopped.ready");
    let stop_script = format!(
        // No `exec` once ready: macOS can drop a SIGSTOP that lands while CMD is in execve.
        "echo $$ > '{}'; touch '{}'; sh '{}' term-stopped-go",
        cmd_pid_path.display(),
        ready.display(),
        e.dir.join("hold").display()
    );
    let mut sc = e.nicely(&["--cpus", "1", "--", "sh", "-c", &stop_script]);
    sc.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    unsafe {
        sc.pre_exec(|| {
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut sw = sc.spawn().unwrap();
    let stderr = Lines::start(sw.stderr.take().unwrap());
    wait_for(&ready);
    let cmd_pid: i32 = fs::read_to_string(&cmd_pid_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(unsafe { libc::kill(cmd_pid, libc::SIGSTOP) }, 0);
    // The wrapper reports CMD stopped once it is waiting on it, so SIGTERM finds it stopped.
    stderr.wait_for("stopped by SIGSTOP");

    assert_eq!(unsafe { libc::kill(sw.id() as i32, libc::SIGTERM) }, 0);
    let st = wait_bounded(
        &mut sw,
        None,
        HANG_TIMEOUT,
        "wrapper receiving SIGTERM while child is stopped",
    );
    assert_eq!(st.code(), Some(128 + libc::SIGTERM), "status={st:?}");
    e.wait_for_idle_status();
}

#[test]
fn backgrounded_nicely_touching_tty_fails_fast_with_sigttou_and_releases_grant() {
    let e = Env::new("bg-ttou");
    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let err_path = e.dir.join("bg-ttou.err");
    let rc_path = e.dir.join("bg-ttou.rc");
    let script = r#"
import os, signal, subprocess, sys

nicely, work, err_path, rc_path = sys.argv[1:5]
fg_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == fg_pgrp

with open(err_path, "wb") as err_f:
    proc = subprocess.Popen(
        [nicely, "--cpus", "1", "--key", "bg-ttou", "--", "sh", "-c", "stty -echo"],
        preexec_fn=lambda: os.setpgid(0, 0),
        stderr=err_f,
    )
    rc = proc.wait()
assert os.tcgetpgrp(0) == fg_pgrp
with open(rc_path, "w") as f:
    f.write(f"{rc}\n")
"#;
    let mut c = e.python_controller(script, &[&err_path, &rc_path]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    let status = wait_bounded(
        &mut child,
        Some(&master),
        HANG_TIMEOUT,
        "backgrounded nicely touching tty",
    );
    drop(master);
    let output = drain.finish();
    assert!(status.success(), "status={status:?}\noutput:\n{output}");

    let rc: i32 = fs::read_to_string(&rc_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(
        rc,
        128 + libc::SIGTTOU,
        "expected exit 128+SIGTTOU ({}), got {rc}",
        128 + libc::SIGTTOU
    );

    let stderr = fs::read_to_string(&err_path).unwrap();
    assert!(
        stderr.contains("stopped by SIGTTOU") && stderr.contains("terminating and releasing grant"),
        "expected diagnostic on stderr, got:\n{stderr}"
    );

    // Grant must be released immediately (check `nicely status`).
    e.wait_for_idle_status();

    // Verify task event in events-*.jsonl and grant_end in NICELY_LOG.
    let tasks = e.wait_for_tasks("bg-ttou", 1);
    let ev = &tasks[0];
    assert_eq!(ev["ran"], true, "{ev}");
    assert_eq!(ev["exit"], 128 + libc::SIGTTOU, "{ev}");
    assert_eq!(ev["oom"], false, "{ev}");
    assert_eq!(ev["clean"], true, "{ev}");
    assert_eq!(ev["reclaimed"], false, "{ev}");
    assert_eq!(ev["stopped_sig"], "SIGTTOU", "{ev}");

    let grant_ends: Vec<_> = e
        .server_log_events()
        .into_iter()
        .filter(|v| v["ev"] == "grant_end" && v["task"] == "bg-ttou")
        .collect();
    assert!(
        grant_ends.iter().any(|g| g["stopped_sig"] == "SIGTTOU"
            && g["clean"] == true
            && g["reclaimed"] == false),
        "expected grant_end with stopped_sig=SIGTTOU, got {grant_ends:?}"
    );
}

#[test]
fn case4_ctrl_c_reaches_cmd_exactly_once() {
    let e = Env::new("case4-ctrlc");
    let (mut master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let ready = e.dir.join("int-ready");
    let int_log = e.dir.join("int.log");
    let got_int = e.dir.join("got-int");
    let result_path = e.dir.join("ctrlc.txt");
    let script = r#"
import os, signal, subprocess, sys, termios, time

nicely, work, ready, int_log, got_int, result_path = sys.argv[1:7]

signal.signal(signal.SIGTTOU, signal.SIG_IGN)
attrs = termios.tcgetattr(0)
attrs[3] |= termios.ISIG
attrs[6][termios.VINTR] = b"\x03"
termios.tcsetattr(0, termios.TCSANOW, attrs)

shell_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == shell_pgrp

def job_setup():
    os.setpgid(0, 0)
    os.tcsetpgrp(0, os.getpid())
    signal.signal(signal.SIGTTOU, signal.SIG_DFL)

cmd_body = (
    f"trap 'echo hit >> \"{int_log}\"; touch \"{got_int}\"' INT; "
    f"touch '{ready}'; "
    f"while [ ! -e '{got_int}' ]; do sleep 0.02; done; "
    # Stay alive briefly so any spurious second SIGINT from double-forwarding would be recorded.
    f"sleep 0.35; exit 0"
)
# Redirect stderr to /dev/null -> Case 4 (foreground pgrp, cannot transfer fg -> own_pgrp=false).
proc = subprocess.Popen(
    [nicely, "--cpus", "1", "--", "sh", "-c", cmd_body],
    preexec_fn=job_setup,
    stderr=subprocess.DEVNULL,
)
rc = proc.wait()
os.tcsetpgrp(0, shell_pgrp)
assert rc == 0, f"expected clean trap exit 0, got {rc}"

# Also verify targeted non-kernel SIGINT to nicely IS forwarded to CMD once under Case 4.
ready2 = os.path.join(work, "int2-ready")
int_log2 = os.path.join(work, "int2.log")
got_int2 = os.path.join(work, "got-int2")
cmd_body2 = (
    f"trap 'echo hit >> \"{int_log2}\"; touch \"{got_int2}\"' INT; "
    f"touch '{ready2}'; "
    f"while [ ! -e '{got_int2}' ]; do sleep 0.02; done; "
    f"sleep 0.2; exit 0"
)
proc2 = subprocess.Popen(
    [nicely, "--cpus", "1", "--", "sh", "-c", cmd_body2],
    preexec_fn=job_setup,
    stderr=subprocess.DEVNULL,
)
while not os.path.exists(ready2):
    assert proc2.poll() is None, f"proc2 exited early: {proc2.returncode}"
    time.sleep(0.02)
os.kill(proc2.pid, signal.SIGINT)
rc2 = proc2.wait()
os.tcsetpgrp(0, shell_pgrp)
assert rc2 == 0, f"targeted SIGINT exit {rc2}"
with open(int_log2) as f:
    hits2 = [l for l in f.read().splitlines() if l.strip()]
assert len(hits2) == 1, f"expected 1 targeted SIGINT hit, got {hits2!r}"

with open(result_path, "w") as f:
    f.write("ok\n")
"#;

    let mut c = e.python_controller(script, &[&ready, &int_log, &got_int, &result_path]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    let t = Instant::now();
    let mut early_status = None;
    while !ready.exists() {
        if let Some(st) = child.try_wait().unwrap() {
            early_status = Some(st);
            break;
        }
        if t.elapsed() >= HANG_TIMEOUT {
            break;
        }
        sleep(Duration::from_millis(20));
    }
    if ready.exists() {
        let _ = master.write_all(b"\x03");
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
            "case 4 Ctrl-C test",
        ),
    };
    drop(master);
    let output = drain.finish();
    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
    let hits: Vec<String> = fs::read_to_string(&int_log)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(String::from)
        .collect();
    assert_eq!(
        hits.len(),
        1,
        "Ctrl-C under Case 4 must reach CMD exactly once, got {hits:?}"
    );
}

#[test]
fn case4_ctrl_z_and_fg_stops_and_resumes_whole_job() {
    let e = Env::new("case4-ctrlz");
    let (mut master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let send_ctrl_z = e.dir.join("send-ctrl-z");
    let result_path = e.dir.join("case4-ctrlz.txt");
    let err_path = e.dir.join("case4-ctrlz.err");
    let script = r#"
import os, signal, subprocess, sys, termios, time

nicely, work, send_ctrl_z, result_path, err_path = sys.argv[1:6]

signal.signal(signal.SIGTTOU, signal.SIG_IGN)
attrs = termios.tcgetattr(0)
attrs[3] |= termios.ISIG
attrs[6][termios.VSUSP] = b"\x1a"
termios.tcsetattr(0, termios.TCSANOW, attrs)

shell_pgrp = os.getpgrp()
assert os.tcgetpgrp(0) == shell_pgrp

def job_setup():
    os.setpgid(0, 0)
    os.tcsetpgrp(0, os.getpid())
    signal.signal(signal.SIGTTOU, signal.SIG_DFL)


def proc_state(pid):
    out = subprocess.check_output(["ps", "-o", "state=", "-p", str(pid)], text=True)
    return out.strip()

cmd_pid_file = os.path.join(work, "cmd.pid")
ready = os.path.join(work, "ready")
go = os.path.join(work, "go")
hold = os.path.join(work, "hold")
proc = None
job_pgrp = None
try:
    # Redirect stderr to a file -> Case 4 (foreground pgrp, own_pgrp=false).
    with open(err_path, "wb") as err_f:
        proc = subprocess.Popen(
            [
                nicely, "--cpus", "1", "--", "sh", "-c",
                f"echo $$ > '{cmd_pid_file}'; touch '{ready}'; sh '{hold}' go; echo case4-resumed"
            ],
            preexec_fn=job_setup,
            stderr=err_f,
        )
    job_pgrp = proc.pid

    while not os.path.exists(ready):
        assert proc.poll() is None, f"wrapper exited early: {proc.returncode}"
        time.sleep(0.02)
    with open(cmd_pid_file) as f:
        cmd_pid = int(f.read().strip())

    # Foreground must stay job_pgrp (Case 4 never stole/moved pgrp).
    assert os.tcgetpgrp(0) == job_pgrp

    # Send real Ctrl-Z (\x1a) on the PTY master.
    open(send_ctrl_z, "w").close()

    # Wrapper stops on SIGTSTP from the kernel.
    wpid, st = os.waitpid(proc.pid, os.WUNTRACED)
    assert wpid == proc.pid and os.WIFSTOPPED(st), f"expected wrapper stopped, got wpid={wpid} st={st}"

    # CMD in the same foreground job_pgrp must ALSO be stopped!
    while not proc_state(cmd_pid).startswith("T"):
        time.sleep(0.02)

    # Shell reclaims foreground, then mimics `fg`: gives fg back to job_pgrp and SIGCONTs the whole job.
    os.tcsetpgrp(0, shell_pgrp)
    os.tcsetpgrp(0, job_pgrp)
    os.killpg(job_pgrp, signal.SIGCONT)

    open(go, "w").close()
    wpid, st = os.waitpid(proc.pid, 0)
    proc = None
    assert wpid == job_pgrp and os.WIFEXITED(st) and os.WEXITSTATUS(st) == 0, f"bad exit st={st}"

    os.tcsetpgrp(0, shell_pgrp)
    with open(result_path, "w") as f:
        f.write("ok\n")
finally:
    if job_pgrp and job_pgrp != shell_pgrp:
        try:
            os.killpg(job_pgrp, signal.SIGKILL)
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

    let mut c = e.python_controller(script, &[&send_ctrl_z, &result_path, &err_path]);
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
            "case 4 Ctrl-Z/fg test",
        ),
    };
    drop(master);
    let output = drain.finish();
    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "ok");
    assert!(
        output.contains("case4-resumed"),
        "expected cmd output after fg, got:\n{output}"
    );
    let stderr = fs::read_to_string(&err_path).unwrap_or_default();
    assert!(
        !stderr.contains("stopped by SIGTSTP"),
        "Ctrl-Z/fg in Case 4 should not emit spurious stop warning, got:\n{stderr}"
    );
}

#[test]
fn external_sigstop_resumes_within_grace_and_tears_down_past_grace() {
    let e = Env::new("sigstop-grace");

    // 1. Resumed within the grace period: continues normally and exits with CMD's code.
    {
        let cmd_pid_path = e.dir.join("grace-ok.pid");
        let ready = e.dir.join("grace-ok.ready");
        let go = e.dir.join("grace-ok-go");
        let script = format!(
            "echo $$ > '{}'; touch '{}'; sh '{}' grace-ok-go; exit 0",
            cmd_pid_path.display(),
            ready.display(),
            e.dir.join("hold").display()
        );
        let mut c = e.nicely(&[
            "--cpus", "1", "--key", "grace-ok", "--", "sh", "-c", &script,
        ]);
        // Longer than this test's own bound on its stop-to-resume step (`Lines::wait_for`), so the
        // resume always lands within grace, however slow the machine.
        let grace = HANG_TIMEOUT * 3;
        c.env("NICELY_TEST_STOP_GRACE_MS", grace.as_millis().to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        unsafe {
            c.pre_exec(|| {
                if libc::setsid() < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut wrapper = c.spawn().unwrap();
        let stderr = Lines::start(wrapper.stderr.take().unwrap());
        wait_for(&ready);
        let cmd_pid: i32 = fs::read_to_string(&cmd_pid_path)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(unsafe { libc::kill(cmd_pid, libc::SIGSTOP) }, 0);
        stderr.wait_for("stopped by SIGSTOP");
        assert_eq!(unsafe { libc::kill(cmd_pid, libc::SIGCONT) }, 0);
        let writer = release(go);
        let st = wait_bounded(
            &mut wrapper,
            None,
            HANG_TIMEOUT,
            "sigstop resumed within grace",
        );
        assert!(st.success(), "expected exit 0 after resume, got {st:?}");
        writer.join().unwrap().unwrap();
        let tasks = e.wait_for_tasks("grace-ok", 1);
        assert!(
            tasks[0].get("stopped_sig").is_none(),
            "resumed task must not carry stopped_sig: {}",
            tasks[0]
        );
    }

    // 2. Held longer than the grace period: warns, tears down, releases grant, exits 128+SIGSTOP.
    {
        let cmd_pid_path = e.dir.join("grace-exp.pid");
        let ready = e.dir.join("grace-exp.ready");
        let err_path = e.dir.join("grace-exp.err");
        let script = format!(
            // No `exec` once ready: macOS can drop a SIGSTOP that lands while CMD is in execve.
            "echo $$ > '{}'; touch '{}'; sh '{}' grace-exp-go",
            cmd_pid_path.display(),
            ready.display(),
            e.dir.join("hold").display()
        );
        let err_file = File::create(&err_path).unwrap();
        let mut c = e.nicely(&[
            "--cpus",
            "1",
            "--key",
            "grace-exp",
            "--",
            "sh",
            "-c",
            &script,
        ]);
        let grace = Duration::from_millis(300);
        c.env("NICELY_TEST_STOP_GRACE_MS", grace.as_millis().to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(err_file));
        unsafe {
            c.pre_exec(|| {
                if libc::setsid() < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut wrapper = c.spawn().unwrap();
        wait_for(&ready);
        let cmd_pid: i32 = fs::read_to_string(&cmd_pid_path)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // No wait for the stopped state here: the wrapper may tear CMD down before a poll sees it.
        let stopped_at = Instant::now();
        assert_eq!(unsafe { libc::kill(cmd_pid, libc::SIGSTOP) }, 0);

        let st = wait_bounded(&mut wrapper, None, HANG_TIMEOUT, "sigstop held past grace");
        assert!(
            stopped_at.elapsed() >= grace,
            "torn down {:?} after the stop, before the {grace:?} grace",
            stopped_at.elapsed()
        );
        assert_eq!(
            st.code(),
            Some(128 + libc::SIGSTOP),
            "expected 128+SIGSTOP ({}), got {st:?}",
            128 + libc::SIGSTOP
        );

        let stderr = fs::read_to_string(&err_path).unwrap();
        assert!(
            stderr.contains("stopped by SIGSTOP")
                && stderr.contains("terminating and releasing grant"),
            "expected grace warning and teardown on stderr, got:\n{stderr}"
        );

        // Stopped child must actually be gone (reaped), not left alive or stopped.
        let alive = unsafe { libc::kill(cmd_pid, 0) } == 0;
        assert!(
            !alive,
            "stopped child pid {cmd_pid} still alive after teardown"
        );

        e.wait_for_idle_status();

        let tasks = e.wait_for_tasks("grace-exp", 1);
        let ev = &tasks[0];
        assert_eq!(ev["ran"], true, "{ev}");
        assert_eq!(ev["exit"], 128 + libc::SIGSTOP, "{ev}");
        assert_eq!(ev["oom"], false, "{ev}");
        assert_eq!(ev["clean"], true, "{ev}");
        assert_eq!(ev["reclaimed"], false, "{ev}");
        assert_eq!(ev["stopped_sig"], "SIGSTOP", "{ev}");
    }
}

#[test]
fn case4_stopped_teardown_kills_descendants_that_outlive_the_leader() {
    // Shared-pgrp (non-leader wrapper on a PTY): the leader dies on SIGTERM, but its child
    // ignores SIGTERM (and the PTY hangup) and is reparented the moment the leader exits.
    let e = Env::new("case4-teardown");
    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());
    let kid_pid_path = e.dir.join("kid.pid");
    let script = e.dir.join("cmd.sh");
    fs::write(
        &script,
        format!(
            "(trap '' TERM HUP; exec sleep 30) & echo $! > '{}'; kill -STOP $$; wait\n",
            kid_pid_path.display()
        ),
    )
    .unwrap();
    // Exit 0 so `wait_bounded` does not kill the PTY's process groups before the check below.
    let cmd = format!(
        "true && '{NICELY}' --cpus 1 -- sh '{}'; echo nicely-rc=$?",
        script.display()
    );
    let mut c = Command::new("sh");
    c.args(["-c", &cmd])
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env("NICELY_CGROUP", "0")
        .env("XDG_STATE_HOME", &e.dir)
        .env("NICELY_TEST_STOP_GRACE_MS", "100")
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
        HANG_TIMEOUT,
        "case 4 stopped teardown",
    );
    drop(master);
    let output = drain.finish();
    assert!(
        status.success() && output.contains(&format!("nicely-rc={}", 128 + libc::SIGSTOP)),
        "status={status:?}\noutput:\n{output}"
    );

    let kid: i32 = fs::read_to_string(&kid_pid_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    // Teardown has signalled it by the time nicely exits; its death is asynchronous.
    let deadline = Instant::now() + HANG_TIMEOUT;
    while unsafe { libc::kill(kid, 0) } == 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    let alive = unsafe { libc::kill(kid, 0) } == 0;
    if alive {
        unsafe { libc::kill(kid, libc::SIGKILL) };
    }
    assert!(
        !alive,
        "SIGTERM-ignoring descendant {kid} survived teardown"
    );
}

#[test]
fn stopped_teardown_does_not_feed_memory_fit_or_duration_history() {
    let e = Env::new("sizing-guard");
    let key = "sigttou:sizing-guard";

    // Step 1: Establish multi-width undeclared history (width 1 and width 2, >= 400 ms each) so
    // the ranged task has a real auto-fit booking and duration estimate.
    let alloc_py = "import mmap, sys, time; mb = int(sys.argv[1]); dur = float(sys.argv[2]); m = mmap.mmap(-1, mb << 20); m[::4096] = b'x' * len(m[::4096]); time.sleep(dur); m.close()";
    let r1 = e
        .nicely(&[
            "--cpus", "1", "--key", key, "--", "python3", "-c", alloc_py, "24", "0.55",
        ])
        .output()
        .unwrap();
    assert!(r1.status.success(), "r1 failed: {r1:?}");

    let r2 = e
        .nicely(&[
            "--cpus", "2", "--key", key, "--", "python3", "-c", alloc_py, "56", "0.60",
        ])
        .output()
        .unwrap();
    assert!(r2.status.success(), "r2 failed: {r2:?}");

    // Snapshot the exact history file bytes before the stopped run.
    let mem_dir = e.dir.join("nicely").join("mem");
    let hist_files: Vec<PathBuf> = fs::read_dir(&mem_dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .collect();
    assert_eq!(
        hist_files.len(),
        1,
        "expected 1 history file: {hist_files:?}"
    );
    let hist_path = hist_files[0].clone();
    let hist_before = fs::read_to_string(&hist_path).unwrap();
    assert_eq!(
        // Run lines only: the w1..w2 span also keeps a `fit` line.
        hist_before
            .lines()
            .filter(|l| !l.starts_with("fit "))
            .count(),
        2,
        "expected 2 recorded runs before stopped run:\n{hist_before}"
    );

    // Step 2: Run the same ranged key in a background pgrp on a PTY where CMD allocates a much
    // larger 140 MB buffer for > 500 ms and then, still holding it, touches the tty (`tcsetattr`)
    // -> SIGTTOU teardown. CMD itself holds the peak when it stops, so the wrapper reads it from
    // CMD as it tears it down rather than racing a sampler to a short-lived child.
    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());
    let rc_path = e.dir.join("stopped-sizing.rc");
    let script = r#"
import os, subprocess, sys

nicely, work, key, rc_path = sys.argv[1:5]
cmd = (
    f"exec '{sys.executable}' -c \"import mmap, termios, time; m = mmap.mmap(-1, 140 << 20); "
    "m[::4096] = b'y' * len(m[::4096]); time.sleep(0.55); "
    "termios.tcsetattr(0, termios.TCSANOW, termios.tcgetattr(0))\""
)
proc = subprocess.Popen(
    [nicely, "--cpus", "1..4", "--key", key, "--", "sh", "-c", cmd],
    preexec_fn=lambda: os.setpgid(0, 0),
    stderr=subprocess.DEVNULL,
)
rc = proc.wait()
with open(rc_path, "w") as f:
    f.write(f"{rc}\n")
"#;
    let mut c = e.python_controller(script, &[Path::new(key), &rc_path]);
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);
    let status = wait_bounded(
        &mut child,
        Some(&master),
        HANG_TIMEOUT,
        "stopped teardown sizing isolation",
    );
    drop(master);
    let output = drain.finish();
    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    let stopped_rc: i32 = fs::read_to_string(&rc_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(stopped_rc, 128 + libc::SIGTTOU);

    // History file on disk must be byte-for-byte unchanged after the stopped run.
    let hist_after = fs::read_to_string(&hist_path).unwrap();
    assert_eq!(
        hist_after, hist_before,
        "stopped teardown must not modify memory history ring"
    );

    // Step 3: Run the same ranged task normally and verify its booking and duration estimate are
    // identical to what was requested right before the stopped run.
    let r4 = e
        .nicely(&["--cpus", "1..4", "--key", key, "--", "true"])
        .output()
        .unwrap();
    assert!(r4.status.success(), "r4 failed: {r4:?}");

    let tasks = e.wait_for_tasks(key, 4);
    let stopped_ev = &tasks[2];
    let next_ev = &tasks[3];
    assert_eq!(stopped_ev["stopped_sig"], "SIGTTOU", "{stopped_ev}");
    assert!(
        stopped_ev["peak_mb"].as_u64().unwrap_or(0) >= 100,
        "stopped run should have observed the 140 MB spike to prove exclusion: {stopped_ev}"
    );
    assert!(
        next_ev["est_ms"].as_u64().unwrap_or(0) > 0,
        "expected established duration estimate: {next_ev}"
    );
    assert!(
        next_ev["est_mem_mb"].as_u64().unwrap_or(0) > 0,
        "expected established memory estimate: {next_ev}"
    );
    assert_eq!(
        next_ev["est_ms"], stopped_ev["est_ms"],
        "est_ms changed: before={stopped_ev} after={next_ev}"
    );
    assert_eq!(
        next_ev["est_mem_mb"], stopped_ev["est_mem_mb"],
        "est_mem_mb changed: before={stopped_ev} after={next_ev}"
    );
    assert_eq!(
        next_ev["mem_fixed_mb"], stopped_ev["mem_fixed_mb"],
        "mem_fixed_mb changed: before={stopped_ev} after={next_ev}"
    );
    assert_eq!(
        next_ev["mem_per_worker_mb"], stopped_ev["mem_per_worker_mb"],
        "mem_per_worker_mb changed: before={stopped_ev} after={next_ev}"
    );
    assert_eq!(
        next_ev["mem_mb"], stopped_ev["mem_mb"],
        "mem_mb changed: before={stopped_ev} after={next_ev}"
    );
    assert_eq!(
        next_ev["model"], stopped_ev["model"],
        "model changed: before={stopped_ev} after={next_ev}"
    );
}

#[test]
fn case4_crash_reclaim_omits_pgid_and_spares_caller_pgrp() {
    // Non-leader wrapper on a foreground PTY (Case 4) must omit PGID so crash-reclaim after
    // SIGKILL never signals the caller's foreground process group (parent or siblings).
    let e = Env::new("case4-reclaim");
    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());

    let ready_path = e.dir.join("ready");
    let kill_now_path = e.dir.join("kill_now");
    let reclaimed_ok_path = e.dir.join("reclaimed_ok");
    let result_path = e.dir.join("result");
    let script = r#"
import os, signal, subprocess, sys, time

nicely, work, ready_path, kill_now_path, reclaimed_ok_path, result_path = sys.argv[1:7]
got_sigterm = []
signal.signal(signal.SIGTERM, lambda s, f: got_sigterm.append(s))

sib_ready = os.path.join(work, "sib.ready")
sib_term = os.path.join(work, "sib.term")
sib_done = os.path.join(work, "sib.done")
sib = subprocess.Popen(
    [
        sys.executable,
        "-c",
        (
            "import os, signal, sys, time\n"
            "sib_ready, sib_term, sib_done = sys.argv[1:4]\n"
            "signal.signal(signal.SIGTERM, lambda s, f: open(sib_term, 'w').write('term'))\n"
            "open(sib_ready, 'w').write(str(os.getpid()))\n"
            "while not os.path.exists(sib_done): time.sleep(0.02)\n"
        ),
        sib_ready,
        sib_term,
        sib_done,
    ]
)

cmd_ready = os.path.join(work, "cmd.ready")
hold = os.path.join(work, "hold")
# Spawn nicely in the SAME foreground process group (no setpgid -> Case 4).
proc = subprocess.Popen(
    [
        nicely,
        "--cpus",
        "1",
        "--key",
        "case4-reclaim",
        "--",
        "sh",
        "-c",
        f"echo $$ > '{cmd_ready}'; exec sh '{hold}' release_cmd",
    ]
)

while not (os.path.exists(sib_ready) and os.path.exists(cmd_ready)):
    time.sleep(0.02)

open(ready_path, "w").write("ok\n")
while not os.path.exists(kill_now_path):
    time.sleep(0.02)

proc.kill()
proc.wait()

while not os.path.exists(reclaimed_ok_path):
    time.sleep(0.02)

assert not got_sigterm, f"caller foreground parent received SIGTERM: {got_sigterm}"
assert not os.path.exists(sib_term), "caller foreground sibling received SIGTERM"

open(sib_done, "w").write("done\n")
sib.wait()
open(result_path, "w").write("OK\n")
"#;
    let mut c = e.python_controller(
        script,
        &[
            &ready_path,
            &kill_now_path,
            &reclaimed_ok_path,
            &result_path,
        ],
    );
    attach_as_pty_session_leader(&mut c, &slave);
    let mut child = c.spawn().unwrap();
    drop(slave);

    wait_for(&ready_path);
    let st = e.status_json();
    let running = st["running"].as_array().unwrap();
    assert_eq!(running.len(), 1, "expected 1 running task: {st}");
    assert!(
        running[0]["pgid"].is_null(),
        "Case 4 task must omit PGID in running snapshot: {st}"
    );

    fs::write(&kill_now_path, "1\n").unwrap();
    let tasks = e.wait_for_tasks("case4-reclaim", 1);
    let ev = &tasks[0];
    assert_eq!(ev["reclaimed"], true, "{ev}");
    assert_eq!(ev["clean"], false, "{ev}");
    e.wait_for_idle_status();
    // Brief pause so any stray SIGTERM from crash-reclaim would be delivered before checking.
    sleep(Duration::from_millis(100));

    fs::write(&reclaimed_ok_path, "1\n").unwrap();
    // Not joined: whether CMD outlived the reclaim is not what this test checks.
    drop(release(e.dir.join("release_cmd")));

    let status = wait_bounded(
        &mut child,
        Some(&master),
        HANG_TIMEOUT,
        "case4 crash reclaim omits pgid",
    );
    drop(master);
    let output = drain.finish();
    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert_eq!(fs::read_to_string(&result_path).unwrap().trim(), "OK");
}

fn copy_nicely_other(dir: &Path) -> PathBuf {
    let other_dir = dir.join("other");
    fs::create_dir_all(&other_dir).unwrap();
    let other = other_dir.join("nicely");
    // Copied by `cp`, not fs::copy, to avoid ETXTBSY when concurrent child processes fork.
    assert!(
        Command::new("cp")
            .arg(NICELY)
            .arg(&other)
            .status()
            .unwrap()
            .success()
    );
    // Run it once before the test's bounded waits: macOS scans a just-written executable on its
    // first exec, which on a loaded machine takes longer than those waits allow.
    assert!(
        Command::new(&other)
            .arg("--version")
            .env("NICELY", "0")
            .output()
            .unwrap()
            .status
            .success()
    );
    other
}

#[test]
fn handoff_case4_redirected_stderr_stty_does_not_sigttou() {
    // Exercises verified_handoff (including macOS POSIX_SPAWN_START_SUSPENDED without
    // POSIX_SPAWN_SETPGROUP) when the client binary differs from the server binary under
    // redirected stderr on a controlling PTY (Case 4).
    let e = Env::new("handoff-case4");
    wait_for(&e.dir.join("s.identity.json"));
    let other = copy_nicely_other(&e.dir);

    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());
    let parent_path = e.dir.join("parent.txt");
    let cmd_str = format!(
        "stty -echo && stty echo && ps -ww -o args= -p $PPID > '{}' && printf 'handoff-case4-ok:%s:%s\\n' \"${{NICELY_HANDOFF-unset}}\" \"${{NICELY_NO_JOB_CONTROL-unset}}\"",
        parent_path.display()
    );
    let mut c = Command::new(&other);
    c.args([
        "--cpus",
        "1",
        "--key",
        "handoff-case4",
        "--",
        "sh",
        "-c",
        &cmd_str,
    ])
    .env("NICELY", "1")
    .env("XDG_CONFIG_HOME", "/nonexistent")
    .env("NICELY_SOCK", e.dir.join("s"))
    .env("XDG_RUNTIME_DIR", &e.dir)
    .env("NICELY_CGROUP", "0")
    .env("XDG_STATE_HOME", &e.dir)
    .env_remove("NICELY_HANDOFF")
    .env_remove("NICELY_PARENT")
    .env_remove("NICELY_CLASS")
    .env_remove("NICELY_GROUP")
    .env("NICELY_TEST_MACHINE", TEST_MACHINE_CAPACITY)
    .current_dir(&e.dir);
    attach_as_pty_session_leader(&mut c, &slave);
    c.stderr(Stdio::null());
    let mut child = c.spawn().unwrap();
    drop(slave);

    let status = wait_bounded(
        &mut child,
        Some(&master),
        HANG_TIMEOUT,
        "handoff case4 redirected stderr stty",
    );
    drop(master);
    let output = drain.finish();
    assert!(status.success(), "status={status:?}\noutput:\n{output}");
    assert!(
        output.contains("handoff-case4-ok:unset:unset"),
        "expected clean stty + stripped markers, got:\n{output}"
    );
    let parent = fs::read_to_string(&parent_path).unwrap();
    let canonical_server = Path::new(NICELY).canonicalize().unwrap();
    assert!(
        parent.contains(&*canonical_server.display().to_string()),
        "expected handoff to server binary {}, got parent: {parent:?}",
        canonical_server.display()
    );
    e.wait_for_idle_status();
}

#[test]
fn handoff_session_leader_pty_stopped_child_tears_down_without_deadlock() {
    // Part A: verified_handoff from a session-leader PTY (Case 3, no job-control parent) when CMD
    // stops on SIGSTOP. On macOS, outer verified_handoff omits WUNTRACED and must propagate
    // NICELY_NO_JOB_CONTROL so the handed-off wrapper tears down after grace instead of calling
    // raise(SIGSTOP) and deadlocking.
    let e = Env::new("handoff-stop");
    wait_for(&e.dir.join("s.identity.json"));
    let other = copy_nicely_other(&e.dir);

    let (master, slave) = open_pty();
    let drain = PtyDrain::start(master.try_clone().unwrap());
    let marker_path = e.dir.join("marker-a.txt");
    let cmd_str = format!(
        "printf '%s\\n' \"${{NICELY_NO_JOB_CONTROL-unset}}\" > '{}'; kill -STOP $$",
        marker_path.display()
    );
    let mut c = Command::new(&other);
    c.args([
        "--cpus",
        "1",
        "--key",
        "handoff-stop-a",
        "--",
        "sh",
        "-c",
        &cmd_str,
    ])
    .env("NICELY", "1")
    .env("XDG_CONFIG_HOME", "/nonexistent")
    .env("NICELY_SOCK", e.dir.join("s"))
    .env("XDG_RUNTIME_DIR", &e.dir)
    .env("NICELY_CGROUP", "0")
    .env("XDG_STATE_HOME", &e.dir)
    .env("NICELY_TEST_STOP_GRACE_MS", "100")
    .env_remove("NICELY_HANDOFF")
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
        HANG_TIMEOUT,
        "handoff session-leader PTY stopped child",
    );
    drop(master);
    let output = drain.finish();
    assert_eq!(
        status.code(),
        Some(128 + libc::SIGSTOP),
        "status={status:?}\noutput:\n{output}"
    );
    assert_eq!(fs::read_to_string(&marker_path).unwrap().trim(), "unset");
    let tasks = e.wait_for_tasks("handoff-stop-a", 1);
    assert_eq!(tasks[0]["stopped_sig"], "SIGSTOP", "{}", tasks[0]);
    e.wait_for_idle_status();

    // Part B: Simulate the macOS verified_handoff process topology directly on both Linux and
    // macOS — a non-session-leader Case 3 wrapper with a parent in a different pgrp in the same
    // session, given NICELY_NO_JOB_CONTROL=1. It must tear down the stopped child rather than
    // mirroring with raise(SIGSTOP), and must strip NICELY_NO_JOB_CONTROL before spawning CMD.
    let (master2, slave2) = open_pty();
    let drain2 = PtyDrain::start(master2.try_clone().unwrap());
    let marker_b = e.dir.join("marker-b.txt");
    let rc_b = e.dir.join("rc-b.txt");
    let script = r#"
import os, signal, subprocess, sys

nicely, work, marker_b, rc_b = sys.argv[1:5]
shell_pgrp = os.getpgrp()
signal.signal(signal.SIGTTOU, signal.SIG_IGN)

def child_pgrp():
    os.setpgid(0, 0)
    os.tcsetpgrp(0, os.getpid())

env = os.environ.copy()
env["NICELY_NO_JOB_CONTROL"] = "1"
env["NICELY_TEST_STOP_GRACE_MS"] = "100"
proc = subprocess.Popen(
    [
        nicely,
        "--cpus",
        "1",
        "--key",
        "handoff-stop-b",
        "--",
        "sh",
        "-c",
        f"printf '%s\\n' \"${{NICELY_NO_JOB_CONTROL-unset}}\" > '{marker_b}'; kill -STOP $$",
    ],
    preexec_fn=child_pgrp,
    env=env,
)
# Wait without WUNTRACED, matching outer verified_handoff when !job_control_parent.
rc = proc.wait()
os.tcsetpgrp(0, shell_pgrp)
open(rc_b, "w").write(f"{rc}\n")
"#;
    let mut c2 = e.python_controller(script, &[&marker_b, &rc_b]);
    attach_as_pty_session_leader(&mut c2, &slave2);
    let mut child2 = c2.spawn().unwrap();
    drop(slave2);

    let status2 = wait_bounded(
        &mut child2,
        Some(&master2),
        HANG_TIMEOUT,
        "NICELY_NO_JOB_CONTROL suppresses stop mirroring",
    );
    drop(master2);
    let output2 = drain2.finish();
    assert!(status2.success(), "status={status2:?}\noutput:\n{output2}");
    let rc: i32 = fs::read_to_string(&rc_b).unwrap().trim().parse().unwrap();
    assert_eq!(rc, 128 + libc::SIGSTOP, "output:\n{output2}");
    assert_eq!(fs::read_to_string(&marker_b).unwrap().trim(), "unset");
    let tasks_b = e.wait_for_tasks("handoff-stop-b", 1);
    assert_eq!(tasks_b[0]["stopped_sig"], "SIGSTOP", "{}", tasks_b[0]);
    e.wait_for_idle_status();
}
