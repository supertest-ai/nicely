use std::io::Write;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{ChildStdin, Command, Stdio};
use std::sync::Arc;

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
        // Constraint: a terminal's Ctrl-C or hangup reaches the whole session, so the reaper leads its own.
        unsafe {
            c.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
        let mut child = c.spawn().expect("python3 for the test reaper");
        let stdin = child.stdin.take().unwrap();
        std::thread::spawn(move || child.wait());
        Reaper(Arc::new(stdin))
    }

    pub fn adopt<'a>(&self, c: &'a mut Command) -> &'a mut Command {
        let w = self.0.clone();
        unsafe {
            c.pre_exec(move || {
                let pid = libc::getpid();
                if libc::getsid(0) != pid && libc::setsid() < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                // Constraint: no allocation between fork and exec.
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
                // Constraint: a pipe write under PIPE_BUF is atomic against other children writing.
                (&*w).write_all(&buf[i..])?;
                Ok(())
            });
        }
        c
    }

    #[allow(dead_code)]
    pub fn remove(&self, path: &Path) {
        assert!(path.is_absolute(), "{}", path.display());
        writeln!(&*self.0, "{}", path.display()).unwrap();
    }
}
