//! Kills every process a test started once the test is gone, however it ends: pass, panic,
//! Ctrl-C or SIGKILL of the test binary. `Drop` alone misses the last two, and fixtures blocked on
//! a sentinel file then run forever.
//!
//! Each adopted command leads a session of its own, so its descendants (the wrapped CMD, which
//! nicely puts in a process group of its own) stay findable after reparenting. The reaper reads
//! those session ids on a pipe only this test's commands write to and, at EOF, when the last
//! [`Reaper`] handle and adopted `Command` are dropped or the test process dies, SIGKILLs every
//! process still in one. Per test, not per binary, so a session id stays unambiguous: a pid would
//! have to wrap around within one test to name someone else's session.
//!
//! It also removes the paths given to [`Reaper::remove`], after the sweep.
use std::io::Write;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{ChildStdin, Command, Stdio};
use std::sync::Arc;

/// The sweep, run once every writer is gone. Repeats until it finds nothing, so a fork that races
/// a kill is caught by the next pass.
const SWEEP: &str = r#"
import os, shutil, signal, subprocess, sys
lines = sys.stdin.read().splitlines()
sids = {int(l) for l in lines if l.isdigit()}
for _ in range(20 if sids else 0):
    hit = False
    for p in subprocess.run(["ps", "-A", "-o", "pid="], capture_output=True, text=True).stdout.split():
        try:
            if os.getsid(int(p)) in sids:
                os.kill(int(p), signal.SIGKILL)
                hit = True
        except OSError:
            pass
    if not hit:
        break
for path in lines:
    if path.startswith("/"):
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
