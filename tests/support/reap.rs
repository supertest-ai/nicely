//! Kills every process a test started once the test is gone, however it ends: pass, panic,
//! Ctrl-C or SIGKILL of the test binary. `Drop` alone misses the last two, and a fixture that
//! waits for a sentinel file the test never writes then runs forever.
//!
//! Each adopted command leads a session of its own. nicely runs the command it wraps in a process
//! group of its own, but in the same session, so the whole tree stays findable by session id after
//! the test dies and the tree is reparented. Adopted commands write their session ids to a pipe
//! that only this reaper reads. The pipe closes when the last [`Reaper`] handle and adopted
//! `Command` are dropped, or when the test process dies. The reaper then SIGKILLs every process
//! still in one of those sessions, and removes the paths given to [`Reaper::remove`].
//!
//! Not covered: a server that a client starts on its own (autostart) leads a session of its own.
//! It exits once idle, by default 10 minutes after its last client is gone.
use std::io::Write;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{ChildStdin, Command, Stdio};
use std::sync::Arc;

/// Reads session ids and paths until EOF, then sweeps. While it waits, it forgets each session that
/// has emptied: no process can join a session, so an empty one stays empty. A process that later
/// gets the dead leader's pid and starts a session of its own is then never mistaken for it.
const SWEEP: &str = r#"
import os, select, shutil, signal, subprocess, sys

def members(sids):
    found = []
    for p in subprocess.run(["ps", "-A", "-o", "pid="], capture_output=True, text=True).stdout.split():
        try:
            sid = os.getsid(int(p))
        except OSError:
            continue
        if sid in sids:
            found.append((sid, int(p)))
    return found

sids, paths, buf, fd = set(), [], b"", sys.stdin.fileno()
while True:
    if select.select([fd], [], [], 1.0)[0]:
        chunk = os.read(fd, 65536)
        if not chunk:
            break
        *lines, buf = (buf + chunk).split(b"\n")
        for line in lines:
            if line.isdigit():
                sids.add(int(line))
            elif line:
                paths.append(line.decode())
    elif sids:
        sids = {s for s, _ in members(sids)}
# Repeats until it finds nothing, so a fork that races a kill is caught by the next pass.
for _ in range(20 if sids else 0):
    found = members(sids)
    if not found:
        break
    for _, p in found:
        try:
            os.kill(p, signal.SIGKILL)
        except OSError:
            pass
for path in paths:
    shutil.rmtree(path, ignore_errors=True)
"#;

pub struct Reaper(Arc<ChildStdin>);

impl Reaper {
    pub fn new() -> Reaper {
        let mut c = Command::new("python3");
        c.args(["-I", "-c", SWEEP])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        // Its own session, so a terminal's Ctrl-C or hangup that kills the test cannot kill it.
        unsafe {
            c.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
        let mut child = c.spawn().expect("python3 for the test reaper");
        let stdin = child.stdin.take().unwrap();
        // Reaps it once it has swept, so finished tests leave no zombies behind.
        std::thread::spawn(move || child.wait());
        Reaper(Arc::new(stdin))
    }

    /// Makes `c` lead a new session (if nothing before this made it one) and hands its id to the
    /// reaper. Detaching from the test runner's terminal also makes local runs behave as CI does.
    pub fn adopt<'a>(&self, c: &'a mut Command) -> &'a mut Command {
        let w = self.0.clone();
        unsafe {
            c.pre_exec(move || {
                let pid = libc::getpid();
                if libc::getsid(0) != pid && libc::setsid() < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                // Digits by hand: no allocation between fork and exec.
                let mut buf = [b'\n'; 12];
                let mut i = buf.len() - 1;
                let mut n = pid as u32;
                loop {
                    i -= 1;
                    buf[i] = b'0' + (n % 10) as u8;
                    n /= 10;
                    if n == 0 {
                        break;
                    }
                }
                // Under PIPE_BUF, so atomic against other children writing at once.
                (&*w).write_all(&buf[i..])?;
                Ok(())
            });
        }
        c
    }

    /// Removes the directory `path` once the reaper fires, after its processes are gone.
    #[allow(dead_code)]
    pub fn remove(&self, path: &Path) {
        assert!(path.is_absolute(), "{}", path.display());
        writeln!(&*self.0, "{}", path.display()).unwrap();
    }
}
