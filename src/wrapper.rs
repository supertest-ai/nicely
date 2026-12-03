//! `lease [--cpus N|A..B] [--mem-per-worker SIZE] [--mem SIZE] [--class C] -- CMD... {cpus}`
//!
//! Asks the lease server for CPUs and memory and blocks until at least the minimum fits. It runs CMD
//! with the grant substituted (`{cpus}`, `{workers}`, `{mem}` in MB; also LEASE_CPUS, LEASE_WORKERS,
//! LEASE_MEM_MB) and returns the grant when CMD exits. If the wrapper dies, the server reclaims the
//! grant when its socket closes.
//!
//! Nesting: the wrapper serves the same request on a socket of its own (LEASE_PARENT), carved out of
//! its grant. A nested wrapper (a gate run that calls `moon run`) subdivides the parent's grant
//! instead of asking the machine. So it never waits on the pool while its parent holds a grant (no
//! hold-and-wait).
//!
//! Linux: CMD runs in a systemd user scope sized to the grant: CPUQuota = cpus, MemoryMax = 1.5 x mem,
//! MemorySwapMax = 0. Past the cap the kernel OOM-kills inside the task, and the wrapper says so and
//! exits non-zero. There is no MemoryHigh: past it the kernel throttles the task in D state
//! indefinitely when there is nothing to reclaim. Measured on a 24-core Linux host: 11 minutes stuck at
//! 110 MB with memory.high=100M, memory.max=150M and swap off, never reaching max. LEASE_CGROUP=0
//! turns the scope off. macOS: the grant is advisory.
use crate::pool::{self, Grant, Want};
use crate::{class, runtime_dir, sock_path, supervise};
use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

/// "1.5G", "300M", "512K", or plain MB.
fn size_mb(v: &str) -> Option<usize> {
    let (num, mul) = match v.chars().last()? {
        'G' | 'g' => (&v[..v.len() - 1], 1024.0),
        'M' | 'm' => (&v[..v.len() - 1], 1.0),
        'K' | 'k' => (&v[..v.len() - 1], 1.0 / 1024.0),
        _ => (v, 1.0),
    };
    num.parse::<f64>().ok().map(|n| (n * mul).round() as usize)
}

/// "4" or "2..8".
fn cpu_range(v: &str) -> Option<(usize, usize)> {
    let (a, b) = match v.split_once("..") {
        Some((a, b)) => (a.parse().ok()?, b.parse().ok()?),
        None => (v.parse().ok()?, v.parse().ok()?),
    };
    (a >= 1 && b >= a).then_some((a, b))
}

fn usage() -> i32 {
    eprintln!(
        "usage: lease [--cpus N|A..B] [--mem-per-worker SIZE] [--mem SIZE] [--class interactive|gate|background] -- CMD... ({{cpus}} {{workers}} {{mem}})"
    );
    64
}

fn on_path(exe: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|p| std::env::split_paths(&p).any(|d| d.join(exe).is_file()))
}

pub fn main(args: &[String]) -> i32 {
    let mut want = Want {
        cpu_min: 1,
        cpu_max: 1,
        mem_per_worker: 0,
        mem_fixed: 0,
    };
    let mut cls = std::env::var("LEASE_CLASS").unwrap_or_else(|_| "background".into());
    let mut i = 0;
    while i < args.len() && args[i] != "--" {
        let v = args.get(i + 1).map(String::as_str).unwrap_or("");
        match args[i].as_str() {
            "--cpus" => match cpu_range(v) {
                Some((a, b)) => (want.cpu_min, want.cpu_max) = (a, b),
                None => return usage(),
            },
            "--mem-per-worker" => match size_mb(v) {
                Some(m) => want.mem_per_worker = m,
                None => return usage(),
            },
            "--mem" => match size_mb(v) {
                Some(m) => want.mem_fixed = m,
                None => return usage(),
            },
            "--class" => cls = v.to_string(),
            _ => return usage(),
        }
        i += 2;
    }
    if class(&cls).is_none() || i + 1 >= args.len() {
        return usage();
    }
    let cmd = &args[i + 1..];

    // Nested: ask the wrapper we run under; otherwise the server.
    let target = std::env::var_os("LEASE_PARENT").map_or_else(sock_path, PathBuf::from);
    let (stream, grant) = match UnixStream::connect(&target) {
        Ok(mut s) => {
            let w = &want;
            let _ = writeln!(
                s,
                "WANT {} {} {} {} {cls}",
                w.cpu_min, w.cpu_max, w.mem_per_worker, w.mem_fixed
            );
            let mut line = String::new();
            let _ = BufReader::new(s.try_clone().unwrap()).read_line(&mut line);
            match line.split_whitespace().collect::<Vec<_>>().as_slice() {
                ["GRANT", c, m] => match (c.parse(), m.parse()) {
                    (Ok(cpus), Ok(mem)) => (Some(s), Grant { cpus, mem }),
                    _ => return refused(&line),
                },
                _ => return refused(&line),
            }
        }
        Err(e) => {
            eprintln!(
                "lease: no lease server at {} ({e}): running ungoverned with {} CPUs",
                target.display(),
                want.cpu_max
            );
            (
                None,
                Grant {
                    cpus: want.cpu_max,
                    mem: want.mem_fixed + want.cpu_max * want.mem_per_worker,
                },
            )
        }
    };
    if std::env::var_os("LEASE_VERBOSE").is_some() {
        eprintln!(
            "lease: granted {} CPUs, {} MB for {:?}",
            grant.cpus,
            grant.mem,
            cmd.join(" ")
        );
    }

    // Nested wrappers subdivide this grant.
    let dir = runtime_dir();
    let _ = std::fs::create_dir_all(&dir);
    let sub = dir.join(format!("n{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&sub);
    if let Ok(l) = UnixListener::bind(&sub) {
        thread::spawn(move || serve_nested(l, grant));
    }

    let n = grant.cpus.to_string();
    let mem = grant.mem.to_string();
    let mut argv: Vec<String> = cmd
        .iter()
        .map(|a| {
            a.replace("{cpus}", &n)
                .replace("{workers}", &n)
                .replace("{mem}", &mem)
        })
        .collect();
    let unit = format!("lease-{}", std::process::id());
    let scoped = cfg!(target_os = "linux")
        && std::env::var("LEASE_CGROUP").as_deref() != Ok("0")
        && on_path("systemd-run");
    if scoped {
        let mut pre: Vec<String> = [
            "systemd-run",
            "--user",
            "--scope",
            "-q",
            "--unit",
            &unit,
            "-p",
        ]
        .map(String::from)
        .into();
        pre.push(format!("CPUQuota={}%", grant.cpus * 100));
        if grant.mem > 0 {
            for p in [
                format!("MemoryMax={}M", grant.mem * 3 / 2),
                "MemorySwapMax=0".into(),
            ] {
                pre.extend(["-p".to_string(), p]);
            }
        }
        // Chromium moves itself into a scope of its own over the session bus, escaping the limits;
        // without a bus it stays. (systemd-run itself needs the bus, so this goes on CMD only.)
        pre.extend(
            [
                "--",
                "env",
                "DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent",
            ]
            .map(String::from),
        );
        argv.splice(0..0, pre);
    }
    let mut c = Command::new(&argv[0]);
    c.args(&argv[1..])
        .env("LEASE_CPUS", &n)
        .env("LEASE_WORKERS", &n)
        .env("LEASE_MEM_MB", &mem)
        .env("LEASE_PARENT", &sub);
    if scoped {
        c.env("DBUS_SESSION_BUS_ADDRESS", user_bus()); // for systemd-run; CMD goes without (`env`)
    }
    // The scope's memory.peak is gone with the scope: sample it while the task runs.
    let peak = Arc::new(std::sync::atomic::AtomicU64::new(0));
    if scoped {
        let (peak, uid) = (peak.clone(), unsafe { libc::getuid() });
        let f = format!(
            "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/{unit}.scope/memory.peak"
        );
        thread::spawn(move || {
            loop {
                if let Some(b) = std::fs::read_to_string(&f)
                    .ok()
                    .and_then(|v| v.trim().parse::<u64>().ok())
                {
                    peak.fetch_max(b >> 20, std::sync::atomic::Ordering::Relaxed);
                }
                thread::sleep(std::time::Duration::from_millis(200));
            }
        });
    }
    let mut rc = supervise(stream, c);
    let _ = std::fs::remove_file(&sub);
    if scoped && oom_killed(&unit) {
        // Otherwise it looks like a flaky test: say why it died.
        let cap = grant.mem * 3 / 2;
        let seen = peak.load(std::sync::atomic::Ordering::Relaxed);
        let peak = if seen > 0 {
            format!("{seen} MB")
        } else {
            format!(">= {cap} MB")
        };
        eprintln!(
            "lease: killed, exceeded memory grant {} MB (cap {cap} MB, peak {peak})",
            grant.mem
        );
        rc = if rc == 0 { 137 } else { rc };
    }
    rc
}

/// After the task: did the kernel OOM-kill in its scope? (systemd keeps a failed scope with
/// Result=oom-kill until reset; reset it.)
fn oom_killed(unit: &str) -> bool {
    let scope = format!("{unit}.scope");
    let out = systemctl().args(["show", "-p", "Result", &scope]).output();
    let _ = systemctl()
        .args(["reset-failed", &scope])
        .stderr(std::process::Stdio::null())
        .status();
    out.is_ok_and(|o| {
        String::from_utf8_lossy(&o.stdout)
            .lines()
            .any(|l| l == "Result=oom-kill")
    })
}

/// systemd-run / systemctl need the user bus at its standard place, whatever the caller's
/// environment says (a caller may hide the bus from its tools, or point XDG_RUNTIME_DIR elsewhere).
fn user_bus() -> String {
    format!("unix:path=/run/user/{}/bus", unsafe { libc::getuid() })
}

fn systemctl() -> Command {
    let mut c = Command::new("systemctl");
    c.arg("--user").env("DBUS_SESSION_BUS_ADDRESS", user_bus());
    c
}

fn refused(line: &str) -> i32 {
    eprintln!("lease: refused: {}", line.trim());
    70
}

struct Nested {
    free_cpu: usize,
    free_mem: usize,
    queue: VecDeque<u64>,
    next: u64,
}

/// Grants nested wrappers parts of `total`, in arrival order, by the same rules as the server.
fn serve_nested(listener: UnixListener, total: Grant) {
    let st = Arc::new((
        Mutex::new(Nested {
            free_cpu: total.cpus,
            free_mem: total.mem,
            queue: VecDeque::new(),
            next: 0,
        }),
        Condvar::new(),
    ));
    for conn in listener.incoming().flatten() {
        let st = st.clone();
        thread::spawn(move || nested(conn, &st, total));
    }
}

fn nested(mut conn: UnixStream, st: &(Mutex<Nested>, Condvar), total: Grant) {
    let mut r = BufReader::new(conn.try_clone().unwrap());
    let mut line = String::new();
    let _ = r.read_line(&mut line);
    let f: Vec<usize> = line
        .split_whitespace()
        .skip(1)
        .take(4)
        .filter_map(|x| x.parse().ok())
        .collect();
    if !line.starts_with("WANT ") || f.len() != 4 {
        let _ = writeln!(conn, "ERR bad request");
        return;
    }
    let mut w = Want {
        cpu_min: f[0],
        cpu_max: f[1],
        mem_per_worker: f[2],
        mem_fixed: f[3],
    };
    // Never more than the parent holds: a request that can't ever fit is cut down, not left waiting.
    w.cpu_max = w.cpu_max.min(total.cpus);
    w.cpu_min = w.cpu_min.min(w.cpu_max);
    let unmetered = total.mem == 0; // the parent declared no memory: don't count it here either
    if !unmetered && pool::fit(&w, total.cpus, total.mem, 0).is_none() {
        eprintln!(
            "lease: nested request needs more memory than its parent's {} MB; not metered",
            total.mem
        );
        w.mem_per_worker = 0;
        w.mem_fixed = 0;
    }
    let (lock, cv) = st;
    let mut g = lock.lock().unwrap();
    let id = g.next;
    g.next += 1;
    g.queue.push_back(id);
    let grant = loop {
        if g.queue.front() == Some(&id) {
            let free_mem = if unmetered {
                usize::MAX / 2
            } else {
                g.free_mem
            };
            if let Some(x) = pool::fit(&w, g.free_cpu, free_mem, g.queue.len() - 1) {
                g.free_cpu -= x.cpus;
                if !unmetered {
                    g.free_mem -= x.mem;
                }
                g.queue.pop_front();
                cv.notify_all();
                break x;
            }
        }
        g = cv.wait(g).unwrap();
    };
    drop(g);
    let _ = writeln!(conn, "GRANT {} {}", grant.cpus, grant.mem);
    line.clear();
    while r.read_line(&mut line).map(|n| n > 0).unwrap_or(false) {
        line.clear(); // PGID / DONE: the nested task is in our process tree anyway
    }
    let mut g = lock.lock().unwrap();
    g.free_cpu += grant.cpus;
    if !unmetered {
        g.free_mem += grant.mem;
    }
    cv.notify_all();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sizes_and_ranges() {
        assert_eq!(size_mb("1.5G"), Some(1536));
        assert_eq!(size_mb("300M"), Some(300));
        assert_eq!(size_mb("512"), Some(512));
        assert_eq!(size_mb("x"), None);
        assert_eq!(cpu_range("2..8"), Some((2, 8)));
        assert_eq!(cpu_range("3"), Some((3, 3)));
        assert_eq!(cpu_range("8..2"), None);
        assert_eq!(cpu_range("0"), None);
    }
}
