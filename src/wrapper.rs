//! `nicely [--cpus N|A..B] [--mem-per-worker SIZE] [--mem SIZE] [--class C] -- CMD... {cpus}`
//!
//! Asks the lease server for CPUs and memory and blocks until at least the minimum fits. It runs CMD
//! with the grant substituted (`{cpus}`, `{workers}`, `{mem}` in MB; also NICELY_CPUS, NICELY_WORKERS,
//! NICELY_MEM_MB) and returns the grant when CMD exits. If the wrapper dies, the server reclaims the
//! grant when its socket closes.
//!
//! Off (NICELY set and not `1`, or unset with no `govern = true` in the config file, see config.rs):
//! it becomes CMD at the top of `--cpus`, touching nothing.
//!
//! Nesting: the wrapper serves the same request on a socket of its own (NICELY_PARENT), carved out of
//! its grant. A nested wrapper (a gate run that calls `moon run`) subdivides the parent's grant
//! instead of asking the machine. So it never waits on the pool while its parent holds a grant (no
//! hold-and-wait).
//!
//! Memory: each run records the task's measured peak (Linux: its cgroup's memory.peak; macOS: its
//! process tree's phys_footprint) under the task's key (--key, else MOON_TARGET, else the command).
//! The next grant asks for the highest of the last 10 runs plus 25%; a declared
//! --mem-per-worker / --mem is only the cold-start default.
//!
//! Linux: CMD runs in a systemd user scope sized to the grant: CPUQuota = cpus, MemoryMax = 1.5 x mem,
//! MemorySwapMax = 0. Past the cap the kernel OOM-kills inside the task, and the wrapper says so and
//! exits non-zero. There is no MemoryHigh: past it the kernel throttles the task in D state
//! indefinitely when there is nothing to reclaim. Measured on a 24-core Linux host: 11 minutes stuck at
//! 110 MB with memory.high=100M, memory.max=150M and swap off, never reaching max. NICELY_CGROUP=0
//! turns the scope off.
//!
//! macOS: no unprivileged kernel memory limit exists. memorystatus_control and coalition_create
//! return EPERM, and RLIMIT_AS/DATA/RSS can't be set. So a watchdog polls the task's tree plus
//! process group every 200 ms and kills it all past 1.5 x mem, with the same message.
//!
//! The class acts only in the server's queue (admission order and the interactive reserve). It never
//! changes the task's OS priority: a clamp ranks governed work below ungoverned work, and on a
//! saturated Mac a background-QoS task starves outright. `nice` stays as the caller set it.
//!
//! Group: the run a task belongs to, for `nicely serve --sched group` (oldest run first). It is
//! NICELY_GROUP, else the pid of the nearest `moon` ancestor, else the wrapper's own pid; the wrapper
//! exports it to CMD, so everything under one run shares it.
use crate::pool::{self, Grant, Want};
use crate::{
    class, dec, enc, now_ms, parent_and_name, runtime_dir, snapshot, sock_path, supervise,
    task_usage,
};
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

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
        "usage: nicely [--cpus N|A..B] [--mem-per-worker SIZE] [--mem SIZE] [--class interactive|gate|background] [--key K] -- CMD... ({{cpus}} {{workers}} {{mem}})"
    );
    64
}

/// Human-readable labels for `nicely top` and the server's log.
pub mod labels {
    use std::path::Path;

    /// The task: MOON_TARGET (`web:e2e`), else --key, else the command's basename.
    pub fn task_label(moon_target: Option<&str>, key: Option<&str>, cmd: &[String]) -> String {
        match moon_target.filter(|t| !t.is_empty()).or(key) {
            Some(l) => l.to_string(),
            None => cmd.first().map_or_else(String::new, |c| name(Path::new(c))),
        }
    }

    /// The run: NICELY_LABEL, else the git branch at `cwd`, else the worktree's (or cwd's) name.
    /// Reads .git directly: no git process per task.
    pub fn run_label(over: Option<&str>, cwd: &Path) -> String {
        if let Some(l) = over.filter(|l| !l.is_empty()) {
            return l.to_string();
        }
        for dir in cwd.ancestors() {
            let dot = dir.join(".git");
            let git_dir = if dot.is_dir() {
                dot
            } else if let Some(p) = std::fs::read_to_string(&dot)
                .ok()
                .and_then(|f| Some(f.trim().strip_prefix("gitdir:")?.trim().to_string()))
            {
                dir.join(p) // a worktree; an absolute path replaces `dir`
            } else {
                continue;
            };
            let head = std::fs::read_to_string(git_dir.join("HEAD")).unwrap_or_default();
            return match head.trim().strip_prefix("ref: refs/heads/") {
                Some(branch) => branch.to_string(),
                None => name(dir), // detached
            };
        }
        name(cwd)
    }

    fn name(p: &Path) -> String {
        p.file_name().map_or_else(
            || p.display().to_string(),
            |n| n.to_string_lossy().into_owned(),
        )
    }
}

/// `nicely: waiting for 6 cpu / 2.7G: position 2, blocked by reservation for fix-login… ›
/// web:e2e, expected start ~1m40s`, from a WAIT line's fields.
fn wait_line(kv: &[&str]) -> String {
    let m: std::collections::HashMap<&str, String> = kv
        .iter()
        .filter_map(|f| f.split_once('='))
        .map(|(k, v)| (k, dec(v)))
        .collect();
    let g = |k: &str| m.get(k).cloned().unwrap_or_default();
    let reason = g("reason");
    let blocked = match reason.as_str() {
        "reservation" | "priority" => {
            let head = g("head");
            let (run, task) = head.split_once(" › ").unwrap_or(("", &head));
            let run = if run.chars().count() > 14 {
                format!("{}…", run.chars().take(13).collect::<String>())
            } else {
                run.to_string()
            };
            format!("{reason} for {run} › {task}")
        }
        _ => format!("{reason} ({})", g("why")),
    };
    let start = snapshot::start_text(g("start").parse().ok(), g("at_least") == "1");
    format!(
        "nicely: waiting for {} cpu{}: position {}, blocked by {blocked}, expected start {start}",
        g("cpus"),
        snapshot::mem(g("mem").parse().unwrap_or(0)),
        g("pos")
    )
}

/// The pid of the nearest ancestor process named `moon`: the run this task is part of.
fn moon_ancestor() -> Option<String> {
    let mut pid = std::os::unix::process::parent_id() as i32;
    while pid > 1 {
        let (ppid, name) = parent_and_name(pid)?;
        if name == "moon" {
            return Some(pid.to_string());
        }
        pid = ppid;
    }
    None
}

fn on_path(exe: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|p| std::env::split_paths(&p).any(|d| d.join(exe).is_file()))
}

pub fn main(args: &[String], nproc: usize) -> i32 {
    let mut want = Want {
        cpu_min: 1,
        cpu_max: 1,
        mem_per_worker: 0,
        mem_fixed: 0,
    };
    let mut cls = std::env::var("NICELY_CLASS").unwrap_or_else(|_| "background".into());
    let mut key = None;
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
            "--key" => key = Some(v.to_string()),
            _ => return usage(),
        }
        i += 2;
    }
    if class(&cls).is_none() || i + 1 >= args.len() {
        return usage();
    }
    let cmd = &args[i + 1..];
    if !crate::config::current().0 {
        // A stale test fixture must not stop an ungoverned command.
        let nproc = crate::machine::from_env()
            .ok()
            .flatten()
            .map_or(nproc, |machine| machine.cpus);
        return run_off(&want, nproc, cmd);
    }
    // Governed, maybe by the config file: tell a server binary we hand off to and the wrappers in
    // CMD, which may be older versions that read only NICELY. (No threads yet.)
    unsafe { std::env::set_var("NICELY", "1") };
    let moon_target = std::env::var("MOON_TARGET").ok();
    let task_label = labels::task_label(moon_target.as_deref(), key.as_deref(), cmd);
    let run_label = labels::run_label(
        std::env::var("NICELY_LABEL").ok().as_deref(),
        &std::env::current_dir().unwrap_or_default(),
    );

    // Memory: what this task measured on its recent runs beats what it declared.
    let key = key.or(moon_target).unwrap_or_else(|| cmd.join(" "));
    let hist = history::load(&key);
    let per_worker = want.mem_per_worker > 0;
    let hist_mb = history::estimate(&hist, want.mem_fixed, want.mem_per_worker, want.cpu_max);
    if let Some(mb) = hist_mb {
        if per_worker {
            want.mem_per_worker = mb;
        } else {
            want.mem_fixed = mb;
        }
    }

    let group = std::env::var("NICELY_GROUP")
        .ok()
        .filter(|g| !g.is_empty() && !g.contains(char::is_whitespace))
        .or_else(moon_ancestor)
        .unwrap_or_else(|| std::process::id().to_string());

    // A nested task stays in its parent's scope: a scope of its own would be a sibling, and its
    // memory would escape the parent's measurement and MemoryMax. Its own cap is then the watchdog's.
    let nested = std::env::var_os("NICELY_PARENT").is_some();
    let scoped = cfg!(target_os = "linux")
        && !nested
        && std::env::var("NICELY_CGROUP").as_deref() != Ok("0")
        && on_path("systemd-run");

    // Nested: ask the wrapper we run under; otherwise the server.
    let target = std::env::var_os("NICELY_PARENT").map_or_else(sock_path, PathBuf::from);
    // Fail closed if the target socket or our nested socket exceeds `sun_path` or `NAME_MAX` (43-16).
    let dir = runtime_dir();
    let sub = dir.join(format!("n{}.sock", std::process::id()));
    for sock_check in [&target, &sub] {
        if let Err(msg) = check_socket_path(sock_check) {
            eprintln!("nicely: {msg}");
            return 70;
        }
    }
    // The hand-off marker is for this wrapper alone, not for the command. (No threads yet.)
    let handed = std::env::var_os("NICELY_HANDOFF").is_some();
    unsafe { std::env::remove_var("NICELY_HANDOFF") };
    if !nested
        && !handed
        && let Some(rc) = hand_off(&target)
    {
        return rc;
    }
    let conn = match UnixStream::connect(&target) {
        Ok(s) => Ok(s),
        Err(e) if nested => Err(e),
        Err(_) => match autostart(&target, handed) {
            AutostartOutcome::Connected(s) => Ok(s),
            AutostartOutcome::HandOff(rc) => return rc,
            AutostartOutcome::Failed(e) => Err(e),
        },
    };
    let (stream, grant) = match conn {
        Ok(mut s) => {
            let w = &want;
            let _ = writeln!(
                s,
                "WANT {} {} {} {} {cls} {} {group} task={} run={} pid={} enforce={} wait=1 proto={}{}{}{}{}{}{}",
                w.cpu_min,
                w.cpu_max,
                w.mem_per_worker,
                w.mem_fixed,
                history::duration(&hist),
                enc(&task_label),
                enc(&run_label),
                std::process::id(),
                if scoped { "cgroup" } else { "watchdog" },
                crate::identity::PROTOCOL,
                hist_mb.map_or_else(String::new, |m| format!(" hist={m}")),
                history::cores(&hist).map_or_else(String::new, |c| format!(" cores={c}")),
                history::cap(&hist).map_or_else(String::new, |c| format!(" cap={c}")),
                history::peak_mc(&hist).map_or_else(String::new, |mc| format!(" peak_mc={mc}")),
                model_key(&history::model(&hist)),
                std::env::var("T3CODE_THREAD_ID")
                    .map_or_else(|_| String::new(), |t| format!(" thread={}", enc(&t)))
            );
            // While it waits, the server says where it stands once a second; say so on stderr every
            // NICELY_WAIT_EVERY seconds (15), so whoever reads the output knows it's queued, not hung.
            let every = std::env::var("NICELY_WAIT_EVERY")
                .ok()
                .and_then(|v| v.parse().ok())
                .map_or(Duration::from_secs(15), Duration::from_secs_f64);
            let asked = std::time::Instant::now();
            let mut said: Option<std::time::Instant> = None;
            let mut r = BufReader::new(s.try_clone().unwrap());
            loop {
                let mut line = String::new();
                let _ = r.read_line(&mut line);
                match line.split_whitespace().collect::<Vec<_>>().as_slice() {
                    ["WAIT", kv @ ..] => {
                        if said.unwrap_or(asked).elapsed() >= every {
                            eprintln!("{}", wait_line(kv));
                            said = Some(std::time::Instant::now());
                        }
                    }
                    ["GRANT", c, m] => match (c.parse(), m.parse()) {
                        (Ok(cpus), Ok(mem)) => {
                            if said.is_some() {
                                eprintln!(
                                    "nicely: granted {cpus} cpu{} after {}",
                                    snapshot::mem(mem),
                                    snapshot::dur(asked.elapsed().as_secs_f64())
                                );
                            }
                            break (Some(s), Grant { cpus, mem });
                        }
                        _ => return refused(&line),
                    },
                    _ => return refused(&line),
                }
            }
        }
        Err(e) => {
            eprintln!(
                "nicely: no server at {} ({e}): running ungoverned with {} CPUs",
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
    if std::env::var_os("NICELY_VERBOSE").is_some() {
        eprintln!(
            "nicely: granted {} CPUs, {} MB for {key:?}",
            grant.cpus, grant.mem
        );
    }

    // Nested wrappers subdivide this grant; their records go up the way this grant came down.
    let _ = std::fs::create_dir_all(&dir);
    let _ = std::fs::remove_file(&sub);
    sweep_private_fifos(&sub);
    let nest = Arc::new((
        Mutex::new(Nested {
            free_cpu: grant.cpus,
            free_mem: grant.mem,
            queue: VecDeque::new(),
            next: 0,
            open: 0,
        }),
        Condvar::new(),
    ));
    let up = Up {
        stream: Arc::new(Mutex::new(stream)),
        parent: task_label,
    };
    if let Ok(l) = UnixListener::bind(&sub) {
        let (nest, up) = (nest.clone(), up.clone());
        thread::spawn(move || serve_nested(l, grant, nest, up));
    }

    let n = grant.cpus.to_string();
    let mem = grant.mem.to_string();
    let mut argv = substitute(cmd, &n, &mem);
    let unit = format!("nicely-{}", std::process::id());
    if scoped {
        let mut pre: Vec<String> = ["systemd-run", "--user", "--scope", "-q", "--unit", &unit]
            .map(String::from)
            .into();
        // A hard CPU ceiling at the grant (cpu.max). NICELY_CPU_LIMIT=none leaves CPU to the worker
        // count alone, so a task may use cores that sit idle (measured: see the report).
        if std::env::var("NICELY_CPU_LIMIT").as_deref() != Ok("none") {
            pre.extend(["-p".to_string(), format!("CPUQuota={}%", grant.cpus * 100)]);
        }
        if grant.mem > 0 {
            for p in [
                format!("MemoryMax={}M", cap_mb(grant.mem)),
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
        .env("NICELY_CPUS", &n)
        .env("NICELY_WORKERS", &n)
        .env("NICELY_MEM_MB", &mem)
        .env("NICELY_PARENT", &sub)
        .env("NICELY_GROUP", &group);
    if let Some(pk) = crate::runtime::sampler::proc_key_of(std::process::id() as i32) {
        c.env("NICELY_PARENT_START", pk.start_time.to_string());
    } else {
        c.env_remove("NICELY_PARENT_START");
    }
    if scoped {
        c.env("DBUS_SESSION_BUS_ADDRESS", user_bus()); // for systemd-run; CMD goes without (`env`)
    }

    // Every 200 ms: the task's memory (Linux: its scope's memory.peak, which is gone with the scope;
    // otherwise its process tree plus process group, phys_footprint on macOS). Without a cgroup this
    // is also the enforcement: past the cap the whole task is killed.
    // Its CPU time likewise: the scope's cpu.stat, else the tree's own plus reaped children's time.
    let cap = if grant.mem > 0 { cap_mb(grant.mem) } else { 0 };
    let peak = Arc::new(AtomicU64::new(0));
    let cpu_ms = Arc::new(AtomicU64::new(0));
    let peak_mc = Arc::new(AtomicU64::new(0));
    let over = Arc::new(AtomicBool::new(false));
    let watch = {
        let (peak, cpu_ms, peak_mc, over) =
            (peak.clone(), cpu_ms.clone(), peak_mc.clone(), over.clone());
        let uid = unsafe { libc::getuid() };
        let cg = format!(
            "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/{unit}.scope"
        );
        move |pgid: i32| {
            // From launch, not from when the sampler first gets a CPU: a startup burst counts.
            let mut window = PeakWindow::new(std::time::Instant::now());
            thread::spawn(move || {
                loop {
                    let mb = if scoped {
                        let ms = std::fs::read_to_string(format!("{cg}/cpu.stat"))
                            .ok()
                            .and_then(|v| cpu_stat_ms(&v));
                        cpu_ms.fetch_max(ms.unwrap_or(0), Relaxed);
                        std::fs::read_to_string(format!("{cg}/memory.peak"))
                            .ok()
                            .and_then(|v| v.trim().parse::<u64>().ok())
                            .map_or(0, |b| b >> 20)
                    } else {
                        let (kb, cpu, pids) = task_usage(pgid);
                        cpu_ms.fetch_max((cpu * 1000.0) as u64, Relaxed);
                        let own_peak = largest_peak_kb(&pids);
                        if cap > 0 && (kb >> 10) as usize > cap && !over.swap(true, Relaxed) {
                            unsafe { libc::killpg(pgid, libc::SIGKILL) };
                            for p in pids {
                                unsafe { libc::kill(p, libc::SIGKILL) };
                            }
                        }
                        kb.max(own_peak) >> 10
                    };
                    peak.fetch_max(mb, Relaxed);
                    if let Some(mc) =
                        window.observe(std::time::Instant::now(), cpu_ms.load(Relaxed))
                    {
                        peak_mc.fetch_max(mc, Relaxed);
                    }
                    thread::sleep(Duration::from_millis(200));
                }
            });
        }
    };
    let reaped_before = reaped_peak_mb();
    let reaped_cpu_before = reaped_cpu_ms();
    let started = std::time::Instant::now();
    // This wrapper and its descendants write complete lines to the same connection.
    let (mut rc, stopped) = supervise(c, watch, |line| up.send(line));
    let dur_ms = started.elapsed().as_millis() as u64;
    // Before this wrapper reaps any child of its own (systemctl, below).
    let reaped_cpu = reaped_cpu_ms().saturating_sub(reaped_cpu_before);
    // Nested wrappers have exited with the task: let their records go up before this one closes.
    // (Bounded: a daemon the task left behind may keep a nested grant.)
    let _ = nest
        .1
        .wait_timeout_while(nest.0.lock().unwrap(), Duration::from_secs(5), |n| {
            n.open > 0
        });
    let _ = std::fs::remove_file(&sub);
    sweep_private_fifos(&sub);
    // Linux without a scope: the sampler can miss a short peak on a busy machine; the kernel's
    // high-water mark for the reaped tree can't. It's the largest single process, a floor under the
    // tree's peak, and it survives exec, so it counts only if it rose during the task. In a scope,
    // memory.peak is already the kernel's high-water mark, of what was charged to the task; resident
    // size would add file pages charged elsewhere. macOS: resident size counts clean file pages,
    // which phys_footprint leaves out; there the sampler reads each process's own high-water mark
    // instead (largest_peak_kb).
    let reaped = if cfg!(target_os = "macos") || scoped {
        0
    } else {
        Some(reaped_peak_mb())
            .filter(|&r| r > reaped_before)
            .unwrap_or(0)
    };
    let peak = peak.load(Relaxed).max(reaped);
    let killed = over.load(Relaxed) || (scoped && oom_killed(&unit));
    if killed {
        // Otherwise it looks like a flaky test: say why it died.
        let shown = if peak > 0 {
            format!("{peak} MB")
        } else {
            format!(">= {cap} MB")
        };
        eprintln!(
            "nicely: killed, exceeded memory grant {} MB (cap {cap} MB, peak {shown})",
            grant.mem
        );
        rc = if rc == 0 { 137 } else { rc };
        up.send(&format!("OOM {} {cap} {}", grant.mem, peak.max(cap as u64)));
    }
    let reported_peak = if killed { peak.max(cap as u64) } else { peak };
    // The kernel's count for the reaped command and the descendants it waited for is exact, and
    // has the last moments the sampler missed; the sampler has descendants nobody waited for.
    let cpu_ms = cpu_ms.load(Relaxed).max(reaped_cpu);
    // A run shorter than a window is its own: its average.
    let peak_mc = peak_mc.load(Relaxed).max(cpu_ms * 1000 / dur_ms.max(1));
    // Additive lines older hops ignore (CONTRIBUTING: versions on one machine).
    up.send(&format!("CPU {cpu_ms}"));
    up.send(&format!("PEAK_MC {peak_mc}"));
    up.send(&format!("EXIT {rc} {reported_peak}"));
    // Killed at the cap, the real peak is unknown but higher: double what was seen (at least the
    // cap) so the next run fits, instead of creeping up 25% per kill.
    let mb = if killed {
        peak.max(cap as u64) * 2
    } else {
        peak
    };
    let workers = grant.cpus;
    history::record(
        &key,
        history::Run {
            failed: !killed && (rc != 0 || stopped),
            workers,
            mb,
            killed,
            dur_ms,
            cpu_ms: Some(cpu_ms),
            peak_mc: Some(peak_mc),
        },
    );
    rc
}

/// The WANT line's model key: " model=serial:work:spread,..." per run, or nothing.
pub(crate) fn model_key(m: &[(u64, u64, f64)]) -> String {
    let runs: Vec<String> = m.iter().map(|(s, p, w)| format!("{s}:{p}:{w}")).collect();
    if runs.is_empty() {
        String::new()
    } else {
        format!(" model={}", runs.join(","))
    }
}

/// The most cores a task keeps busy at once over a `PEAK_WINDOW`, from its cumulative CPU time.
struct PeakWindow(VecDeque<(std::time::Instant, u64)>);

impl PeakWindow {
    /// Counting from `start`, with no CPU time yet, so a burst at startup is measured too.
    fn new(start: std::time::Instant) -> Self {
        PeakWindow(VecDeque::from([(start, 0)]))
    }
    /// The milli-cores over the latest window ending `now`, at `total` ms of CPU time: from the
    /// latest sample at least `PEAK_WINDOW` old; None until one is.
    fn observe(&mut self, now: std::time::Instant, total: u64) -> Option<u64> {
        let w = &mut self.0;
        w.push_back((now, total));
        while w.len() > 1 && now - w[1].0 >= PEAK_WINDOW {
            w.pop_front();
        }
        let (t0, c0) = w[0];
        let ms = (now - t0).as_millis() as u64;
        (now - t0 >= PEAK_WINDOW).then(|| total.saturating_sub(c0) * 1000 / ms)
    }
}

/// What a run's peak cores are averaged over: the server's window for the load on the machine, so
/// a learned limit and the load it is compared with mean the same thing.
const PEAK_WINDOW: Duration = Duration::from_secs(1);

/// Validates a Unix domain socket path against `sizeof(sockaddr_un.sun_path)` and `NAME_MAX`
/// before connecting or creating anything (43-16).
pub(crate) fn check_socket_path(path: &Path) -> Result<(), String> {
    use std::os::unix::ffi::OsStrExt;
    let sun_limit = {
        let dummy: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        std::mem::size_of_val(&dummy.sun_path)
    };
    let bytes = path.as_os_str().as_bytes();
    if bytes.len() >= sun_limit {
        return Err(format!(
            "socket path {} is {} bytes (limit is {} bytes)",
            path.display(),
            bytes.len(),
            sun_limit - 1
        ));
    }
    for comp in path.components() {
        let clen = comp.as_os_str().as_bytes().len();
        if clen > 255 {
            return Err(format!(
                "socket path {} has a component of {clen} bytes (limit is 255 bytes)",
                path.display()
            ));
        }
    }
    Ok(())
}

/// Another binary serves this machine (another version, or another copy of it): that binary's
/// client speaks the server's protocol, so run this request through it, with the same arguments.
/// A newer wrapper replaces an idle older server instead; a busy one is never restarted. Returns
/// the exit code when the hand-off failed: never run ungoverned behind a server's back.
fn hand_off(sock: &Path) -> Option<i32> {
    let id = other_server(sock)?;
    let my_ver = crate::identity::current_version();
    if crate::identity::newer(&my_ver, &id.version) && retired(sock) {
        return None;
    }
    Some(exec_server_binary(&id))
}

/// The live server on `sock`, if it runs another executable than this one.
pub fn other_server(sock: &Path) -> Option<crate::identity::Identity> {
    let id = crate::identity::live(sock)?;
    let me = std::env::current_exe()
        .and_then(|e| e.canonicalize())
        .ok()?;
    (Path::new(&id.exe) != me).then_some(id)
}

/// Replaces or supervises this request with the server's binary, marked as handed off.
/// When the server's authoritative identity includes loaded main-image `(exe_dev, exe_ino)`,
/// validates the executable without relying on it to cooperate (Linux `fexecve`; macOS suspended
/// `posix_spawn` in its own process group + `PROC_PIDREGIONPATHINFO` + `SIGTTOU`-masked
/// `tcsetpgrp` foreground handoff/restore per ADR 0001 §8).
pub fn exec_server_binary(id: &crate::identity::Identity) -> i32 {
    if let (Some(exp_dev), Some(exp_ino)) = (id.exe_dev, id.exe_ino) {
        match verified_handoff(id, exp_dev, exp_ino) {
            Ok(rc) => return rc,
            Err(msg) => {
                eprintln!(
                    "nicely: this machine's server (pid {}, nicely {}) runs {}, which failed verification: {msg}; \
                     stop that server (kill {}) or restore its binary",
                    id.pid, id.version, id.exe, id.pid
                );
                return 70;
            }
        }
    }
    let e = Command::new(&id.exe)
        .args(std::env::args_os().skip(1))
        .env("NICELY_HANDOFF", "1")
        .exec();
    eprintln!(
        "nicely: this machine's server (pid {}, nicely {}) runs {}, which can't be run: {e}; \
         stop that server (kill {}) or restore its binary",
        id.pid, id.version, id.exe, id.pid
    );
    70
}

#[cfg(target_os = "linux")]
fn verified_handoff(
    id: &crate::identity::Identity,
    exp_dev: u64,
    exp_ino: u64,
) -> Result<i32, String> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;

    let f = File::open(&id.exe).map_err(|e| format!("open: {e}"))?;
    let meta = f.metadata().map_err(|e| format!("fstat: {e}"))?;
    if (meta.dev(), meta.ino()) != (exp_dev, exp_ino) {
        return Err(format!(
            "loaded image mismatch: expected ({exp_dev},{exp_ino}), got ({},{})",
            meta.dev(),
            meta.ino()
        ));
    }
    let mut argv_c: Vec<CString> = Vec::new();
    argv_c.push(CString::new(id.exe.as_bytes()).map_err(|e| e.to_string())?);
    for a in std::env::args_os().skip(1) {
        argv_c.push(CString::new(a.as_bytes()).map_err(|e| e.to_string())?);
    }
    let mut argv_ptrs: Vec<*const libc::c_char> = argv_c.iter().map(|s| s.as_ptr()).collect();
    argv_ptrs.push(std::ptr::null());

    let mut env_c: Vec<CString> = Vec::new();
    for (k, v) in std::env::vars_os() {
        if k == "NICELY_HANDOFF" {
            continue;
        }
        let mut kv = k.as_bytes().to_vec();
        kv.push(b'=');
        kv.extend_from_slice(v.as_bytes());
        if let Ok(cs) = CString::new(kv) {
            env_c.push(cs);
        }
    }
    env_c.push(CString::new("NICELY_HANDOFF=1").unwrap());
    let mut env_ptrs: Vec<*const libc::c_char> = env_c.iter().map(|s| s.as_ptr()).collect();
    env_ptrs.push(std::ptr::null());

    unsafe {
        libc::fexecve(f.as_raw_fd(), argv_ptrs.as_ptr(), env_ptrs.as_ptr());
    }
    Err(format!("fexecve: {}", io::Error::last_os_error()))
}

#[cfg(target_os = "macos")]
unsafe fn tcsetpgrp_masked(tty_fd: i32, pgrp: libc::pid_t) -> bool {
    let mut set: libc::sigset_t = unsafe { std::mem::zeroed() };
    let mut old: libc::sigset_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTTOU);
        libc::sigprocmask(libc::SIG_BLOCK, &set, &mut old);
        let ok = libc::tcsetpgrp(tty_fd, pgrp) == 0;
        libc::sigprocmask(libc::SIG_SETMASK, &old, std::ptr::null_mut());
        ok
    }
}

#[cfg(target_os = "macos")]
fn verified_handoff(
    id: &crate::identity::Identity,
    exp_dev: u64,
    exp_ino: u64,
) -> Result<i32, String> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    const POSIX_SPAWN_SETPGROUP: libc::c_short = 0x0002;
    const POSIX_SPAWN_START_SUSPENDED: libc::c_short = 0x0080;

    let c_exe = CString::new(id.exe.as_bytes()).map_err(|e| e.to_string())?;
    let mut argv_c: Vec<CString> = Vec::new();
    argv_c.push(c_exe.clone());
    for a in std::env::args_os().skip(1) {
        argv_c.push(CString::new(a.as_bytes()).map_err(|e| e.to_string())?);
    }
    let mut argv_ptrs: Vec<*mut libc::c_char> = argv_c
        .iter()
        .map(|s| s.as_ptr() as *mut libc::c_char)
        .collect();
    argv_ptrs.push(std::ptr::null_mut());

    let mut env_c: Vec<CString> = Vec::new();
    for (k, v) in std::env::vars_os() {
        if k == "NICELY_HANDOFF" {
            continue;
        }
        let mut kv = k.as_bytes().to_vec();
        kv.push(b'=');
        kv.extend_from_slice(v.as_bytes());
        if let Ok(cs) = CString::new(kv) {
            env_c.push(cs);
        }
    }
    env_c.push(CString::new("NICELY_HANDOFF=1").unwrap());
    let mut env_ptrs: Vec<*mut libc::c_char> = env_c
        .iter()
        .map(|s| s.as_ptr() as *mut libc::c_char)
        .collect();
    env_ptrs.push(std::ptr::null_mut());

    let mut attr: libc::posix_spawnattr_t = std::ptr::null_mut();
    if unsafe { libc::posix_spawnattr_init(&mut attr) } != 0 {
        return Err(format!(
            "posix_spawnattr_init: {}",
            io::Error::last_os_error()
        ));
    }
    let rc_flags = unsafe {
        libc::posix_spawnattr_setflags(
            &mut attr,
            POSIX_SPAWN_START_SUSPENDED | POSIX_SPAWN_SETPGROUP,
        )
    };
    let rc_pgrp = unsafe { libc::posix_spawnattr_setpgroup(&mut attr, 0) };
    if rc_flags != 0 || rc_pgrp != 0 {
        unsafe { libc::posix_spawnattr_destroy(&mut attr) };
        return Err("failed to configure posix_spawnattr".into());
    }

    let mut child_pid: libc::pid_t = 0;
    let spawn_rc = unsafe {
        libc::posix_spawn(
            &mut child_pid,
            c_exe.as_ptr(),
            std::ptr::null(),
            &attr,
            argv_ptrs.as_ptr(),
            env_ptrs.as_ptr(),
        )
    };
    unsafe { libc::posix_spawnattr_destroy(&mut attr) };
    if spawn_rc != 0 {
        return Err(format!(
            "posix_spawn: {}",
            io::Error::from_raw_os_error(spawn_rc)
        ));
    }

    // Verify loaded main executable image BEFORE executing any instruction!
    let loaded = crate::identity::loaded_image_id(child_pid);
    if loaded != Some((exp_dev, exp_ino)) {
        unsafe {
            libc::kill(child_pid, libc::SIGKILL);
            let mut st: libc::c_int = 0;
            libc::waitpid(child_pid, &mut st, 0);
        }
        return Err(format!(
            "loaded image mismatch: expected ({exp_dev},{exp_ino}), got {loaded:?}"
        ));
    }

    // Transfer foreground controlling terminal (if owned by caller) before resuming child.
    let tty_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/tty")
        .ok();
    let tty_fd = tty_file.as_ref().map_or(-1, |f| f.as_raw_fd());
    let caller_pgrp = unsafe { libc::getpgrp() };
    let mut transferred_tty = false;
    if tty_fd >= 0 && unsafe { libc::tcgetpgrp(tty_fd) } == caller_pgrp {
        transferred_tty = unsafe { tcsetpgrp_masked(tty_fd, child_pid) };
    }

    // Forward termination signals to the child's process group.
    if let Ok(mut sigs) = signal_hook::iterator::Signals::new([
        libc::SIGINT,
        libc::SIGTERM,
        libc::SIGHUP,
        libc::SIGQUIT,
    ]) {
        thread::spawn(move || {
            for sig in sigs.forever() {
                unsafe { libc::kill(-child_pid, sig) };
            }
        });
    }

    // Resume the verified child.
    unsafe { libc::kill(-child_pid, libc::SIGCONT) };

    let restore_tty = |transferred: bool, fd: i32, cpid: libc::pid_t, caller: libc::pid_t| {
        if transferred && fd >= 0 && unsafe { libc::tcgetpgrp(fd) } == cpid {
            let _ = unsafe { tcsetpgrp_masked(fd, caller) };
        }
    };

    loop {
        let mut st: libc::c_int = 0;
        let w = unsafe { libc::waitpid(child_pid, &mut st, libc::WUNTRACED) };
        if w < 0 {
            if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            restore_tty(transferred_tty, tty_fd, child_pid, caller_pgrp);
            return Ok(1);
        }
        if libc::WIFSTOPPED(st) {
            restore_tty(transferred_tty, tty_fd, child_pid, caller_pgrp);
            // Mirror stop to the parent shell; wait until shell resumes us with SIGCONT.
            unsafe { libc::raise(libc::SIGSTOP) };
            // On resume: recheck foreground ownership before transferring back to child.
            if transferred_tty && tty_fd >= 0 && unsafe { libc::tcgetpgrp(tty_fd) } == caller_pgrp {
                let _ = unsafe { tcsetpgrp_masked(tty_fd, child_pid) };
            }
            unsafe { libc::kill(-child_pid, libc::SIGCONT) };
            continue;
        }
        restore_tty(transferred_tty, tty_fd, child_pid, caller_pgrp);
        if libc::WIFEXITED(st) {
            return Ok(libc::WEXITSTATUS(st));
        }
        if libc::WIFSIGNALED(st) {
            return Ok(128 + libc::WTERMSIG(st));
        }
        return Ok(1);
    }
}

/// Asks the server to exit if it's idle, and waits until it has (its lock is free). False if it
/// stays: busy, or a version that doesn't know the request.
fn retired(sock: &Path) -> bool {
    let Ok(mut s) = UnixStream::connect(sock) else {
        return false;
    };
    let _ = s.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = writeln!(s, "SHUTDOWN_IF_IDLE");
    let mut reply = String::new();
    let _ = BufReader::new(s).read_line(&mut reply);
    if reply.trim() != "BYE" {
        return false;
    }
    // Its lock is released when its process ends; then a new server can take it.
    if let Ok(lock) = File::open(sock.with_extension("lock")) {
        let t = Instant::now();
        while unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) } != 0
            && t.elapsed() < Duration::from_secs(30)
        {
            thread::sleep(Duration::from_millis(20));
        }
    }
    true
}

const PROBE_MAX_BYTES: usize = 64 * 1024;
const FAIL_MARKER_TTL_SECS: u64 = 15;

fn probe_deadline() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var("NICELY_TEST_DEADLINE_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        return Duration::from_millis(ms);
    }
    Duration::from_secs(5)
}

fn start_timeout() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var("NICELY_TEST_START_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        return Duration::from_millis(ms);
    }
    Duration::from_secs(30)
}

/// Runs a probe command in its own process group with a strict wall deadline and 64 KiB output
/// cap; does not wait on lingering child helpers that keep stdout open after the probe exits (43-4, 43-5).
pub(crate) fn run_bounded_probe(
    mut cmd: Command,
    deadline: Instant,
    max_bytes: usize,
) -> Option<String> {
    if Instant::now() >= deadline {
        return None;
    }
    let mut child = cmd
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let pgid = child.id() as i32;
    let stdout = child.stdout.take()?;
    let fd = stdout.as_raw_fd();
    unsafe {
        let fl = libc::fcntl(fd, libc::F_GETFL);
        libc::fcntl(fd, libc::F_SETFL, fl | libc::O_NONBLOCK);
    }

    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    let mut overflow = false;

    let drain_nonblock = |fd: i32, out: &mut Vec<u8>, buf: &mut [u8], overflow: &mut bool| {
        loop {
            let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n > 0 {
                let n = n as usize;
                if out.len().saturating_add(n) > max_bytes {
                    *overflow = true;
                    break;
                }
                out.extend_from_slice(&buf[..n]);
            } else {
                break;
            }
        }
    };

    let status = loop {
        drain_nonblock(fd, &mut out, &mut buf, &mut overflow);
        if overflow || Instant::now() >= deadline {
            unsafe { libc::killpg(pgid, libc::SIGKILL) };
            let _ = child.wait();
            return None;
        }
        match child.try_wait() {
            Ok(Some(st)) => {
                // One final non-blocking drain of bytes written before exit (ignoring lingering helpers).
                drain_nonblock(fd, &mut out, &mut buf, &mut overflow);
                unsafe { libc::killpg(pgid, libc::SIGKILL) };
                break st;
            }
            Ok(None) => {
                let rem = deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(20));
                let mut pfd = libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                unsafe { libc::poll(&mut pfd, 1, rem.as_millis() as i32) };
            }
            Err(_) => {
                unsafe { libc::killpg(pgid, libc::SIGKILL) };
                let _ = child.wait();
                return None;
            }
        }
    };

    if overflow || !status.success() || Instant::now() > deadline {
        return None;
    }
    String::from_utf8(out).ok()
}

fn fnv1a_hash(s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn mise_env_fingerprint(home: &Path) -> String {
    let mut parts = vec![format!("HOME={}", home.display())];
    for key in [
        "MISE_DATA_DIR",
        "MISE_CONFIG_DIR",
        "MISE_CACHE_DIR",
        "MISE_STATE_DIR",
        "MISE_GLOBAL_CONFIG_FILE",
    ] {
        if let Ok(v) = std::env::var(key) {
            parts.push(format!("{key}={v}"));
        }
    }
    #[cfg(debug_assertions)]
    if let Ok(v) = std::env::var("NICELY_TEST_MISE") {
        parts.push(format!("TEST_MISE={v}"));
    }
    // Include mtimes of common global mise config paths so config edits recover immediately.
    let cfg_dir = std::env::var_os("MISE_CONFIG_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".config/mise"));
    for candidate in [
        cfg_dir.join("config.toml"),
        home.join(".tool-versions"),
        std::env::var_os("MISE_GLOBAL_CONFIG_FILE")
            .map(PathBuf::from)
            .unwrap_or_default(),
    ] {
        if !candidate.as_os_str().is_empty()
            && let Ok(m) = std::fs::metadata(&candidate)
            && let Ok(mt) = m.modified()
            && let Ok(dur) = mt.duration_since(std::time::UNIX_EPOCH)
        {
            parts.push(format!("mt:{}={}", candidate.display(), dur.as_nanos()));
        }
    }
    format!("{:016x}", fnv1a_hash(&parts.join("|")))
}

fn fail_marker_path(sock: &Path, key: &str) -> PathBuf {
    let h = fnv1a_hash(&format!("{}|{key}", sock.display()));
    crate::state_dir().join(format!("autostart-fail-{h:016x}.marker"))
}

fn fail_marker_active(sock: &Path, key: &str) -> bool {
    let p = fail_marker_path(sock, key);
    let Ok(m) = std::fs::metadata(&p) else {
        return false;
    };
    let Ok(mt) = m.modified() else {
        return false;
    };
    mt.elapsed()
        .is_ok_and(|age| age < Duration::from_secs(FAIL_MARKER_TTL_SECS))
}

fn write_fail_marker(sock: &Path, key: &str) {
    let p = fail_marker_path(sock, key);
    if let Some(parent) = p.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::write(&p, key.as_bytes());
}

/// Probes `mise which nicely` from `$HOME` with sanitized `MISE_*` env and verifies the returned
/// single absolute executable path reports a newer `nicely X.Y.Z` version (43-1..43-7).
fn find_default_binary(sock: &Path) -> Option<PathBuf> {
    use std::os::unix::fs::PermissionsExt;

    let home = std::env::var_os("HOME").map(PathBuf::from)?;
    if home.as_os_str().is_empty() || !home.is_dir() {
        return None;
    }

    let lookup_key = format!("lookup_failed:{}", mise_env_fingerprint(&home));
    if fail_marker_active(sock, &lookup_key) {
        return None;
    }

    let deadline = Instant::now() + probe_deadline();
    let mise_bin = {
        #[cfg(debug_assertions)]
        let test_mise = std::env::var("NICELY_TEST_MISE")
            .ok()
            .filter(|v| !v.is_empty());
        #[cfg(not(debug_assertions))]
        let test_mise: Option<String> = None;
        test_mise.unwrap_or_else(|| "mise".to_string())
    };

    let mut c = Command::new(&mise_bin);
    c.args(["which", "nicely"]).current_dir(&home);
    // Clear every MISE_* except the five data/config/cache/state vars, and disable auto-install.
    for (k, _) in std::env::vars_os() {
        let ks = k.to_string_lossy();
        if ks.starts_with("MISE_")
            && !matches!(
                ks.as_ref(),
                "MISE_DATA_DIR"
                    | "MISE_CONFIG_DIR"
                    | "MISE_CACHE_DIR"
                    | "MISE_STATE_DIR"
                    | "MISE_GLOBAL_CONFIG_FILE"
            )
        {
            c.env_remove(&k);
        }
    }
    c.env("MISE_AUTO_INSTALL", "0");

    let Some(which_out) = run_bounded_probe(c, deadline, PROBE_MAX_BYTES) else {
        write_fail_marker(sock, &lookup_key);
        return None;
    };
    let trimmed = which_out.trim_end_matches(['\r', '\n']);
    if trimmed.is_empty() || trimmed.contains('\n') || trimmed.contains('\r') {
        write_fail_marker(sock, &lookup_key);
        return None;
    }
    let cand = PathBuf::from(trimmed);
    if !cand.is_absolute() {
        write_fail_marker(sock, &lookup_key);
        return None;
    }
    let Ok(meta) = std::fs::metadata(&cand) else {
        write_fail_marker(sock, &lookup_key);
        return None;
    };
    if !meta.is_file() || (meta.permissions().mode() & 0o111) == 0 {
        write_fail_marker(sock, &lookup_key);
        return None;
    }
    let cand_canon = cand.canonicalize().ok()?;
    let me_canon = std::env::current_exe().ok()?.canonicalize().ok()?;
    if cand_canon == me_canon {
        return None;
    }

    // Probe `<candidate> --version` within the same 5 s deadline.
    let mut vc = Command::new(&cand_canon);
    vc.arg("--version");
    let Some(ver_out) = run_bounded_probe(vc, deadline, PROBE_MAX_BYTES) else {
        write_fail_marker(sock, &lookup_key);
        return None;
    };
    let ver_line = ver_out.trim_end_matches(['\r', '\n']);
    if ver_line.contains('\n') || ver_line.contains('\r') {
        write_fail_marker(sock, &lookup_key);
        return None;
    }
    let Some(cand_ver) = ver_line.strip_prefix("nicely ") else {
        write_fail_marker(sock, &lookup_key);
        return None;
    };
    let my_ver = crate::identity::current_version();
    if !crate::identity::newer(cand_ver, &my_ver) {
        return None;
    }
    Some(cand_canon)
}

enum AutostartOutcome {
    Connected(UnixStream),
    HandOff(i32),
    Failed(io::Error),
}

enum StartResult {
    Connected(UnixStream),
    /// Server exited 75 (`AlreadyRunning`); caller should keep waiting for the incumbent.
    IncumbentWon(UnixStream),
    Failed(io::Error),
}

fn spawn_and_wait(exe: &Path, sock: &Path, log: &Path, args: &str) -> StartResult {
    let mut c = if server_scope() {
        let mut c = Command::new("systemd-run");
        c.args(["--user", "--scope", "-q", "--collect", "--unit"])
            .arg(format!("nicely-serve-{}", std::process::id()))
            .arg("--")
            .arg(exe)
            .env("DBUS_SESSION_BUS_ADDRESS", user_bus());
        c
    } else {
        Command::new(exe)
    };
    let stderr_file = match OpenOptions::new().create(true).append(true).open(log) {
        Ok(f) => f,
        Err(e) => return StartResult::Failed(e),
    };
    c.arg("serve")
        .args(args.split_whitespace())
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr_file);
    unsafe {
        c.pre_exec(|| {
            libc::setsid();
            Ok(())
        })
    };
    let mut server = match c.spawn() {
        Ok(s) => s,
        Err(e) => return StartResult::Failed(e),
    };
    let timeout = start_timeout();
    let t = Instant::now();
    let mut exited_code: Option<i32> = None;
    loop {
        if let Ok(s) = UnixStream::connect(sock) {
            return if exited_code == Some(75) {
                StartResult::IncumbentWon(s)
            } else {
                StartResult::Connected(s)
            };
        }
        if exited_code.is_none() {
            match server.try_wait() {
                Ok(Some(st)) => {
                    let code = st.code();
                    if code == Some(75) || code == Some(0) {
                        // Exit 75: another server holds the lock — keep polling for incumbent (43-15).
                        // Exit 0: daemonized / forked server (43-11) — keep polling for socket.
                        exited_code = code;
                    } else {
                        return StartResult::Failed(io::Error::other(format!(
                            "the server it started exited ({st}); see {}",
                            log.display()
                        )));
                    }
                }
                Ok(None) => {}
                Err(e) => return StartResult::Failed(e),
            }
        }
        if t.elapsed() > timeout {
            if exited_code.is_none() {
                let _ = server.kill();
                let _ = server.wait();
            }
            return StartResult::Failed(io::Error::other(
                "the server it started isn't listening before timeout",
            ));
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// No server: start the user's newer default `nicely` (if any) or our own binary detached, and
/// connect once it listens. Serializes racing wrappers under `<sock>.start` and hands off to the
/// actual winning incumbent when another binary serves the socket (43-1..43-15).
fn autostart(sock: &Path, handed: bool) -> AutostartOutcome {
    use std::os::unix::fs::MetadataExt;

    let _ = std::fs::create_dir_all(runtime_dir());
    let lock = match File::create(sock.with_extension("start")) {
        Ok(f) => f,
        Err(e) => return AutostartOutcome::Failed(e),
    };
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return AutostartOutcome::Failed(io::Error::last_os_error());
    }
    // Always check for a live socket first (43-13, 43-14): if another wrapper started a server
    // while we waited on the lock, hand off to it unless we were already handed off.
    if let Ok(s) = UnixStream::connect(sock) {
        drop(lock);
        if !handed && let Some(id) = other_server(sock) {
            drop(s);
            return AutostartOutcome::HandOff(exec_server_binary(&id));
        }
        return AutostartOutcome::Connected(s);
    }

    let state = crate::state_dir();
    if let Err(e) = std::fs::create_dir_all(&state) {
        return AutostartOutcome::Failed(e);
    }
    let log = state.join("serve.log");
    let args = std::env::var("NICELY_SERVE_ARGS")
        .ok()
        .or_else(|| crate::config::load().serve.clone())
        .unwrap_or_default();

    // Try a newer default nicely first (unless already handed off or recently failed).
    if !handed && let Some(cand) = find_default_binary(sock) {
        let cand_key = std::fs::metadata(&cand)
            .ok()
            .map(|m| {
                let mt = m
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map_or(0, |d| d.as_nanos());
                format!(
                    "cand:{}:{}:{}:{mt}:{:016x}",
                    cand.display(),
                    m.dev(),
                    m.ino(),
                    fnv1a_hash(&args)
                )
            })
            .unwrap_or_else(|| format!("cand:{}", cand.display()));

        if !fail_marker_active(sock, &cand_key) {
            match spawn_and_wait(&cand, sock, &log, &args) {
                StartResult::Connected(s) | StartResult::IncumbentWon(s) => {
                    drop(lock);
                    // Hand off to the ACTUAL winning server's identity (ADR §8 #2).
                    if let Some(id) = other_server(sock) {
                        drop(s);
                        return AutostartOutcome::HandOff(exec_server_binary(&id));
                    }
                    return AutostartOutcome::Connected(s);
                }
                StartResult::Failed(_) => {
                    write_fail_marker(sock, &cand_key);
                }
            }
        }
    }

    let exe = match std::env::current_exe() {
        Ok(e) => e,
        Err(e) => return AutostartOutcome::Failed(e),
    };
    match spawn_and_wait(&exe, sock, &log, &args) {
        StartResult::Connected(s) | StartResult::IncumbentWon(s) => {
            drop(lock);
            if !handed && let Some(id) = other_server(sock) {
                drop(s);
                return AutostartOutcome::HandOff(exec_server_binary(&id));
            }
            AutostartOutcome::Connected(s)
        }
        StartResult::Failed(e) => AutostartOutcome::Failed(e),
    }
}

/// CMD with `{cpus}` and `{workers}` replaced by the CPUs, `{mem}` by the MB.
fn substitute(cmd: &[String], cpus: &str, mem: &str) -> Vec<String> {
    cmd.iter()
        .map(|a| {
            a.replace("{cpus}", cpus)
                .replace("{workers}", cpus)
                .replace("{mem}", mem)
        })
        .collect()
}

/// Off: exec CMD at the declared ceiling, capped by available CPUs.
fn run_off(want: &Want, nproc: usize, cmd: &[String]) -> i32 {
    let cpus = want.cpu_max.min(nproc);
    let n = cpus.to_string();
    let mem = (want.mem_fixed + cpus * want.mem_per_worker).to_string();
    let argv = substitute(cmd, &n, &mem);
    let e = Command::new(&argv[0])
        .args(&argv[1..])
        .env("NICELY_CPUS", &n)
        .env("NICELY_WORKERS", &n)
        .env("NICELY_MEM_MB", &mem)
        .exec();
    eprintln!("nicely: {}: {e}", argv[0]);
    127
}

/// macOS: the largest phys_footprint high-water mark (KB) of any of `pids`, so a peak between two
/// samples still counts. One process's peak is a floor under the tree's, so it never over-reports.
/// (A process that lives less than a sample interval is still missed.)
#[cfg(target_os = "macos")]
fn largest_peak_kb(pids: &[i32]) -> u64 {
    pids.iter()
        .filter_map(|&p| {
            let mut ru: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
            (unsafe { libc::proc_pid_rusage(p, libc::RUSAGE_INFO_V4, (&raw mut ru).cast()) } == 0)
                .then_some(ru.ri_lifetime_max_phys_footprint >> 10)
        })
        .max()
        .unwrap_or(0)
}

#[cfg(not(target_os = "macos"))]
fn largest_peak_kb(_: &[i32]) -> u64 {
    0
}

/// The largest resident size, MB, of any descendant this process has reaped (directly, or through
/// children that reaped theirs): getrusage(RUSAGE_CHILDREN).ru_maxrss.
fn reaped_peak_mb() -> u64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, &mut ru) };
    let maxrss = ru.ru_maxrss.max(0) as u64;
    if cfg!(target_os = "macos") {
        maxrss >> 20 // bytes
    } else {
        maxrss >> 10 // KB
    }
}

/// A cgroup's CPU time (ms) from its `cpu.stat` (`usage_usec`: user + system, every process ever in
/// it, so a descendant that left the process tree still counts).
fn cpu_stat_ms(stat: &str) -> Option<u64> {
    stat.lines()
        .find_map(|l| l.strip_prefix("usage_usec ")?.parse::<u64>().ok())
        .map(|us| us / 1000)
}

/// User + system CPU time (ms) of this process's reaped children and the descendants they reaped.
fn reaped_cpu_ms() -> u64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, &mut ru) };
    let ms = |t: libc::timeval| t.tv_sec as u64 * 1000 + t.tv_usec as u64 / 1000;
    ms(ru.ru_utime) + ms(ru.ru_stime)
}

/// The hard cap for a grant of `mem` MB: 1.5x, but at least 256 MB over the grant, so a small task's
/// noise (an interpreter's start-up spike over a 25 MB grant) doesn't get it killed.
fn cap_mb(mem: usize) -> usize {
    (mem * 3 / 2).max(mem + 256)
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

/// Start the server in a systemd user scope: Linux with a user manager (its bus is there), unless
/// NICELY_CGROUP=0 turns systemd off.
fn server_scope() -> bool {
    cfg!(target_os = "linux")
        && std::env::var("NICELY_CGROUP").as_deref() != Ok("0")
        && on_path("systemd-run")
        && Path::new(user_bus().trim_start_matches("unix:path=")).exists()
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
    eprintln!("nicely: refused: {}", line.trim());
    70
}

struct Nested {
    free_cpu: usize,
    free_mem: usize,
    queue: VecDeque<u64>,
    next: u64,
    /// Nested connections not yet done (their records not yet sent up).
    open: usize,
}

/// Where nested tasks' records go: the connection this wrapper's own grant came from (the server's,
/// or its parent wrapper's), and this wrapper's task label, their parent.
#[derive(Clone)]
struct Up {
    stream: Arc<Mutex<Option<UnixStream>>>,
    parent: String,
}

/// Removes every private jobserver FIFO (`<sock>-r*.fifo`) created under this task's nested
/// socket without consulting any PID (safe against PID reuse; keeps the socket and other tasks'
/// FIFOs untouched).
pub(crate) fn sweep_private_fifos(sock: &Path) {
    let Some(parent) = sock.parent() else {
        return;
    };
    let Some(base) = sock.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    let prefix = format!("{base}-r");
    for entry in std::fs::read_dir(parent).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let s = name.to_string_lossy();
        if s.starts_with(&prefix) && s.ends_with(".fifo") {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

impl Up {
    fn send(&self, line: &str) {
        let mut guard = self.stream.lock().unwrap();
        let Some(s) = guard.as_mut() else {
            return;
        };
        let _ = s.set_write_timeout(Some(Duration::from_secs(2)));
        if s.write_all(format!("{}\n", line.trim_end()).as_bytes())
            .is_err()
        {
            // Drop stalled/broken upward connection so a paused peer can never hold up reaping.
            *guard = None;
        }
    }
}

/// Grants nested wrappers parts of `total`, in arrival order, by the same rules as the server.
fn serve_nested(listener: UnixListener, total: Grant, st: Arc<(Mutex<Nested>, Condvar)>, up: Up) {
    for conn in listener.incoming().flatten() {
        st.0.lock().unwrap().open += 1;
        let (st, up) = (st.clone(), up.clone());
        thread::spawn(move || {
            nested(conn, &st, total, &up);
            st.0.lock().unwrap().open -= 1;
            st.1.notify_all();
        });
    }
}

fn nested(mut conn: UnixStream, st: &(Mutex<Nested>, Condvar), total: Grant, up: &Up) {
    let asked = Instant::now();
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
            "nicely: nested request needs more memory than its parent's {} MB; not metered",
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
    let (grant, free_at_grant, mem_room_mb, behind) = loop {
        if g.queue.front() == Some(&id) {
            let free_mem = if unmetered {
                usize::MAX / 2
            } else {
                g.free_mem
            };
            let behind = g.queue.len().saturating_sub(1);
            if let Some(x) = pool::fit(&w, g.free_cpu, free_mem, behind) {
                let free_before = g.free_cpu;
                let mem_before = if unmetered { None } else { Some(g.free_mem) };
                g.free_cpu -= x.cpus;
                if !unmetered {
                    g.free_mem -= x.mem;
                }
                g.queue.pop_front();
                cv.notify_all();
                break (x, free_before, mem_before, behind);
            }
        }
        g = cv.wait(g).unwrap();
    };
    drop(g);
    let started = Instant::now();
    let start_ms = now_ms() as u64;
    let wait_ms = started.duration_since(asked).as_millis() as u64;
    let arrival_ms = start_ms.saturating_sub(wait_ms);
    let _ = writeln!(conn, "GRANT {} {}", grant.cpus, grant.mem);
    let want_line = std::mem::take(&mut line);
    let (mut exit, mut oom, mut peak, mut clean, mut cpu, mut peak_mc) =
        (None, false, None, false, None, None);
    while r.read_line(&mut line).map(|n| n > 0).unwrap_or(false) {
        // PGID / DONE: the nested task is in our process tree anyway.
        if line.starts_with("NESTED ") {
            up.send(&line);
        }
        match line.split_whitespace().collect::<Vec<_>>().as_slice() {
            ["EXIT", rc, p] => (exit, peak) = (rc.parse::<i32>().ok(), p.parse::<u64>().ok()),
            ["OOM", _, _, p] => (oom, peak) = (true, p.parse::<u64>().ok()),
            ["DONE"] => clean = true,
            ["CPU", ms] => cpu = ms.parse::<u64>().ok(),
            ["PEAK_MC", mc] => peak_mc = mc.parse::<u64>().ok(),
            _ => {}
        }
        line.clear();
    }
    let share = (free_at_grant / (behind + 1)).max(w.cpu_min);
    let cap = w.cpu_max;
    let cap_reason = if cap < total.cpus { "declared" } else { "none" };
    let rec = Done {
        grant,
        arrival_ms,
        wait_ms,
        start_ms,
        duration_ms: started.elapsed().as_millis() as u64,
        exit,
        oom,
        peak,
        clean,
        cpu,
        peak_mc,
        pool_at_grant: total.cpus,
        free_at_grant,
        behind,
        mem_room_mb,
        share,
        cap,
        cap_reason,
    };
    up.send(&format!(
        "NESTED {}",
        nested_record(&want_line, &up.parent, &rec)
    ));
    let mut g = lock.lock().unwrap();
    g.free_cpu += grant.cpus;
    if !unmetered {
        g.free_mem += grant.mem;
    }
    cv.notify_all();
}

/// How a nested task went, as the wrapper that scheduled it saw.
struct Done {
    grant: Grant,
    arrival_ms: u64,
    wait_ms: u64,
    start_ms: u64,
    duration_ms: u64,
    exit: Option<i32>,
    oom: bool,
    peak: Option<u64>,
    clean: bool,
    cpu: Option<u64>,
    peak_mc: Option<u64>,
    pool_at_grant: usize,
    free_at_grant: usize,
    behind: usize,
    mem_room_mb: Option<usize>,
    share: usize,
    cap: usize,
    cap_reason: &'static str,
}

/// A nested task's line in the event record, the same fields as the server writes for its own
/// tasks, plus its parent's task label; its wait is all for the parent's grant.
fn nested_record(want: &str, parent: &str, d: &Done) -> serde_json::Value {
    let f: Vec<&str> = want.split_whitespace().collect();
    let num = |i: usize| f.get(i).and_then(|v| v.parse::<u64>().ok());
    let kv = |k: &str| {
        f.iter()
            .skip(8)
            .find_map(|x| x.strip_prefix(k)?.strip_prefix('='))
            .map(dec)
    };
    serde_json::json!({
        "run": kv("run").unwrap_or_default(), "task": kv("task").unwrap_or_default(),
        "thread": kv("thread"), "group": f.get(7), "class": f.get(5), "parent": parent,
        "cpus_min": num(1), "cpus_max": num(2),
        "mem_per_worker_mb": num(3), "mem_fixed_mb": num(4),
        "est_ms": num(6), "est_mem_mb": kv("hist").and_then(|v| v.parse::<u64>().ok()),
        "enforce": kv("enforce"),
        "ran": true, "width": d.grant.cpus, "mem_mb": d.grant.mem, "backfill": false,
        "arrival_ms": d.arrival_ms,
        "wait_ms": d.wait_ms, "wait_by": {"parent": d.wait_ms},
        "start_ms": d.start_ms, "duration_ms": d.duration_ms,
        "peak_mb": d.peak.filter(|&mb| mb > 0), "cpu_ms": d.cpu, "peak_mc": d.peak_mc,
        "exit": d.exit, "oom": d.oom, "clean": d.clean, "reclaimed": false,
        "pool_at_grant": d.pool_at_grant, "free_at_grant": d.free_at_grant,
        "behind": d.behind, "room_cpus": d.free_at_grant, "mem_room_mb": d.mem_room_mb,
        "share": d.share, "cap": d.cap, "cap_reason": d.cap_reason,
    })
}

/// Measured memory per task: a flat file per task key, one "workers peak_mb" line per run, the last
/// 10 kept, under $XDG_STATE_HOME/nicely/mem (default ~/.local/state).
pub(crate) mod history {
    use std::path::PathBuf;

    const KEEP: usize = 10;

    fn path(key: &str) -> PathBuf {
        let name: String = key
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .take(80)
            .collect();
        let hash = key.bytes().fold(0xcbf29ce484222325u64, |h, b| {
            (h ^ b as u64).wrapping_mul(0x100000001b3)
        });
        crate::state_dir()
            .join("mem")
            .join(format!("{name}-{hash:016x}"))
    }

    /// One recorded run: its workers, its peak MB (0: not measured), how long it ran, its tree's
    /// CPU time (None: recorded before it was), the most cores it kept busy at once, in thousandths
    /// (over `PEAK_WINDOW`; None: recorded before it was), and whether it was killed at its cap (then
    /// the peak is a guess: twice what was seen).
    #[derive(Clone, Copy)]
    pub struct Run {
        pub workers: usize,
        pub mb: u64,
        pub killed: bool,
        /// It ended some other way than finishing (a nonzero exit, a signal): what it measured is
        /// a floor for memory, but says nothing about how long it takes, or that it fits.
        pub failed: bool,
        pub dur_ms: u64,
        pub cpu_ms: Option<u64>,
        pub peak_mc: Option<u64>,
    }

    /// A line: "[failed] workers peak_mb [dur_ms [cpu_ms [peak_mc]]] [killed]" (older lines have
    /// fewer). An older binary reads the fields it knows and `killed`, so it ignores the rest, and
    /// skips a failed run's line (its first field isn't a number) rather than read it as finished.
    pub fn parse(l: &str) -> Option<Run> {
        let mut f: Vec<&str> = l.split_whitespace().collect();
        let failed = f.first() == Some(&"failed");
        if failed {
            f.remove(0);
        }
        Some(Run {
            workers: f.first()?.parse().ok()?,
            mb: f.get(1)?.parse().ok()?,
            killed: f.contains(&"killed"),
            failed,
            dur_ms: f.get(2).and_then(|v| v.parse().ok()).unwrap_or(0),
            cpu_ms: f.get(3).and_then(|v| v.parse().ok()),
            peak_mc: f.get(4).and_then(|v| v.parse().ok()),
        })
    }

    /// Recorded runs, oldest first.
    pub fn load(key: &str) -> Vec<Run> {
        std::fs::read_to_string(path(key))
            .unwrap_or_default()
            .lines()
            .filter_map(parse)
            .collect()
    }

    /// Expected run time (ms) for a scheduler's reservations when it can't model one: the longest
    /// recent run that finished (a killed run says little about how long it would have taken); 0 =
    /// unknown.
    pub fn duration(h: &[Run]) -> u64 {
        finished(h).map(|r| r.dur_ms).max().unwrap_or(0)
    }

    /// The share of a measured value added before acting on it (memory, cores, the cap): a quarter,
    /// so a run a little heavier than the heaviest seen still fits.
    pub const HEADROOM: f64 = 1.25;

    /// MB to ask for: the highest recorded peak (per worker, or for the whole task) plus 25%, over the
    /// runs that finished and the kills no finished run has settled since (a measured peak beats a
    /// killed run's guess, but only one that ran after it, at no more workers), with failed runs'
    /// peaks as a floor; with only failed runs, only above what it declared. Per worker when it
    /// declared memory per worker (`per`), beside its fixed memory (`fixed`, which stays): one run
    /// can't tell its fixed part from its workers', so taking its real fixed part to be anywhere up
    /// to the declared one, what each worker may need at any width up to its widest (`hi`):
    /// peak/workers less fixed/max(hi, workers). None without history. The max, not a p90: over 10
    /// runs a p90 is the 9th value, so one spike in ten would be ignored and then OOM-killed the
    /// next time it happens.
    pub fn estimate(h: &[Run], fixed: usize, per: usize, hi: usize) -> Option<usize> {
        let (per_worker, declared) = if per > 0 { (true, per) } else { (false, fixed) };
        let h: Vec<&Run> = h.iter().filter(|r| r.mb > 0).collect(); // measured runs only
        // Without a finished run or a kill, what failed runs used (they may have stopped early)
        // only ever raises its declaration.
        let floor_only = h.iter().all(|r| r.failed);
        // Settled by a run that finished after it at no more workers (any number, when memory
        // isn't per worker): a finished run at 8 says nothing about each worker's share at 2.
        let settled = |i: usize| {
            h[i + 1..]
                .iter()
                .any(|n| !n.killed && !n.failed && (!per_worker || n.workers <= h[i].workers))
        };
        h.iter()
            .enumerate()
            .filter(|&(i, r)| !r.killed || !settled(i))
            .map(|(_, r)| {
                if per_worker {
                    // Its real fixed part is somewhere up to the declared one: the most each
                    // worker may then need at any width up to `hi`.
                    let w = r.workers.max(1);
                    // (Below the width it ran at, its fixed part may be all that's declared.)
                    (r.mb as f64 / w as f64 - fixed as f64 / hi.max(w) as f64).max(0.0)
                } else {
                    r.mb as f64
                }
            })
            .max_by(f64::total_cmp)
            .map(|m| (m * HEADROOM).ceil() as usize)
            .filter(|&m| !floor_only || m > declared)
    }

    /// Raw highest 1 s peak (millicores) across recent clean runs (no extra headroom margin;
    /// ADR 0001 §4). Killed runs only without a finished one.
    pub fn peak_mc(h: &[Run]) -> Option<u64> {
        clean(h).filter_map(|r| r.peak_mc).max()
    }

    /// Cores to expect it to use: the highest average (CPU time over wall time) of its recent runs,
    /// plus a quarter, as for memory; killed runs only without a finished one. None without a
    /// measured run. One decimal.
    pub fn cores(h: &[Run]) -> Option<f64> {
        let h: Vec<&Run> = h
            .iter()
            .filter(|r| r.cpu_ms.is_some() && r.dur_ms > 0 && !r.failed)
            .collect();
        let clean = h.iter().any(|r| !r.killed);
        h.iter()
            .filter(|r| !clean || !r.killed)
            .map(|r| r.cpu_ms.unwrap() as f64 / r.dur_ms as f64)
            .max_by(f64::total_cmp)
            .map(|c| (c * HEADROOM * 10.0).round() / 10.0)
    }

    /// How long each finished run says it takes, as (serial ms, parallel CPU-ms, the cores that
    /// work was spread over), so the server can expect the longest of `serial + work / width` at the
    /// width it grants (Amdahl), never spread wider than that run was. From a run's wall time T and
    /// CPU time C at the cores it kept busy at once (w, its workers or its peak if lower): its CPU
    /// time is at most all parallel work, p = min(C, T·w) (no more than w cores do in T), and the
    /// rest of the wall time serial, s = T - p/w. A serial phase may wait rather than compute, so no other split is safe: at fewer workers
    /// than it had this is the longest it can take, and at its own width it gives back T. A run on
    /// one core, without CPU time, or busier on average than its workers past the quarter (its own
    /// threads, whatever its width), is all serial. Each run on its own: one run's serial time
    /// with another's spread would say faster than either. Empty without a finished run with a
    /// duration.
    pub fn model(h: &[Run]) -> Vec<(u64, u64, f64)> {
        finished(h)
            .filter(|r| r.dur_ms > 0) // a line from before durations were recorded
            .map(|r| {
                let (t, workers) = (r.dur_ms as f64, r.workers as f64);
                let Some(c) = r.cpu_ms.map(|c| c as f64) else {
                    return (r.dur_ms, 0, 1.0);
                };
                let w = r
                    .peak_mc
                    .map_or(workers, |m| m as f64 / 1000.0)
                    .min(workers);
                if w <= 1.0 || c > t * workers * HEADROOM {
                    return (r.dur_ms, 0, 1.0);
                }
                // Its work spread over w cores fits in its time (more CPU is its own threads, or a
                // peak read a hair low from its average), so at its own width it takes T, no more.
                let p = c.min(t * w);
                ((t - p / w).max(0.0).round() as u64, p.round() as u64, w)
            })
            .collect()
    }

    /// The most cores worth granting it: the most it kept busy at once in a run that had more
    /// workers than that (plus a quarter, as for memory; one decimal). A run that kept (nearly)
    /// every worker busy at once, within that quarter, says nothing about how many more it could
    /// use, unless a wider run kept at least as many busy and still stopped short of its own width
    /// (so a run capped at its limit, peaking there again, keeps the cap): otherwise None, no limit
    /// known, until such a run shows one. So a suite with serial phases started narrow isn't
    /// held there, and a no-op build that never got past one core doesn't cap a full one. Killed
    /// runs only without a finished one.
    pub fn cap(h: &[Run]) -> Option<f64> {
        let h: Vec<(usize, f64)> = clean(h)
            .filter_map(|r| Some((r.workers, r.peak_mc? as f64 / 1000.0)))
            .collect();
        let (busy, short): (Vec<_>, Vec<_>) =
            h.iter().partition(|(w, p)| p * HEADROOM >= *w as f64);
        // Busy, but no busier than a wider run that stopped short: still that run's limit.
        let explained = |&(w, bp): &(usize, f64)| short.iter().any(|&(sw, sp)| sw > w && sp >= bp);
        if !busy.iter().all(explained) {
            return None;
        }
        short
            .iter()
            .map(|(_, p)| p * HEADROOM)
            .max_by(f64::total_cmp)
            .map(|c| (c * 10.0).round() / 10.0)
    }

    /// Runs that finished.
    fn finished(h: &[Run]) -> impl Iterator<Item = &Run> {
        h.iter().filter(|r| !r.killed && !r.failed)
    }

    /// Runs that finished, or every run if none did.
    fn clean(h: &[Run]) -> impl Iterator<Item = &Run> {
        let any = h.iter().any(|r| !r.killed && !r.failed);
        h.iter().filter(move |r| !r.failed && (!any || !r.killed))
    }

    pub fn record(key: &str, run: Run) {
        let mut h = load(key);
        h.push(run);
        let body: String = h[h.len().saturating_sub(KEEP)..]
            .iter()
            .map(|r| {
                format!(
                    "{}{} {} {}{}{}{}\n",
                    if r.failed && !r.killed { "failed " } else { "" },
                    r.workers,
                    r.mb,
                    r.dur_ms,
                    r.cpu_ms.map_or_else(String::new, |c| format!(" {c}")),
                    r.cpu_ms
                        .and(r.peak_mc)
                        .map_or_else(String::new, |p| format!(" {p}")),
                    if r.killed { " killed" } else { "" }
                )
            })
            .collect();
        let f = path(key);
        let _ = std::fs::create_dir_all(f.parent().unwrap()).and_then(|_| std::fs::write(&f, body));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reaped_peak_covers_a_child_too_quick_for_the_sampler() {
        // A child that touches 600 MB and exits at once: a 200 ms sampler may or may not see it,
        // the kernel's high-water mark for reaped children always does. (The mark is this whole
        // test process's: 600 MB is more than any other test here has a child use.)
        let before = reaped_peak_mb();
        assert!(before < 600, "a child already peaked at {before} MB");
        let ok = Command::new("python3")
            .args([
                "-c",
                "b = bytearray(600 << 20); b[::4096] = b'x' * len(b[::4096])",
            ])
            .status()
            .unwrap()
            .success();
        assert!(ok);
        let after = reaped_peak_mb();
        assert!(after >= 600, "{after} MB");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_processs_own_peak_outlasts_the_memory_it_freed() {
        // A child touches 300 MB, frees it, says so and waits: its footprint now is small, but its
        // own high-water mark, which the sampler reads, still has the 300 MB.
        let d = std::env::temp_dir().join(format!("nicely-own-peak-{}", std::process::id()));
        let _ = std::fs::remove_file(&d);
        let mut child = Command::new("python3")
            .args([
                "-c",
                "import mmap, os, sys, time\nm = mmap.mmap(-1, 300 << 20); m[::4096] = b'x' * len(m[::4096]); m.close()\nopen(sys.argv[1], 'w').close()\nwhile os.path.exists(sys.argv[1]): time.sleep(0.02)",
                &d.display().to_string(),
            ])
            .spawn()
            .unwrap();
        let t = std::time::Instant::now();
        while !d.exists() {
            assert!(
                t.elapsed() < Duration::from_secs(30),
                "hang guard: never freed"
            );
            thread::sleep(Duration::from_millis(20));
        }
        let pid = child.id() as i32;
        let (now_kb, _, _) = task_usage(pid);
        let own = largest_peak_kb(&[pid]);
        let _ = std::fs::remove_file(&d);
        child.wait().unwrap();
        assert!(now_kb >> 10 < 100, "footprint now {} MB", now_kb >> 10);
        assert!(own >> 10 >= 300, "own peak {} MB", own >> 10);
    }

    #[test]
    fn history_estimate_is_the_highest_clean_peak_plus_a_quarter() {
        let run = |workers, mb, killed| history::Run {
            failed: false,
            cpu_ms: None,
            peak_mc: None,
            workers,
            mb,
            killed,
            dur_ms: 0,
        };
        assert_eq!(history::estimate(&[], 0, 1, 1), None);
        assert_eq!(history::estimate(&[run(4, 800, false)], 0, 1, 1), Some(250));
        assert_eq!(
            history::estimate(&[run(1, 800, false)], 0, 0, 1),
            Some(1000)
        );
        // One spike among ten runs still counts.
        let h: Vec<_> = (0..9)
            .map(|_| run(1, 100, false))
            .chain([run(1, 400, false)])
            .collect();
        assert_eq!(history::estimate(&h, 0, 0, 1), Some(500));
        // A killed run's guess counts only until a run finishes.
        assert_eq!(history::estimate(&[run(1, 300, true)], 0, 0, 1), Some(375));
        assert_eq!(
            history::estimate(&[run(1, 300, true), run(1, 200, false)], 0, 0, 1),
            Some(250)
        );
    }

    #[test]
    fn a_tasks_fixed_memory_is_not_counted_again_per_worker() {
        let run = |workers, mb, failed| history::Run {
            failed,
            cpu_ms: None,
            peak_mc: None,
            workers,
            mb,
            killed: false,
            dur_ms: 0,
        };
        // `--mem 3000M --mem-per-worker 100M`: a 3500 MB peak at 2 workers is 250 MB each beyond
        // the 3000 fixed, so 313 with the quarter, not 1750 each on top of the 3000 again.
        assert_eq!(
            history::estimate(&[run(2, 3500, false)], 3000, 100, 2),
            Some(313)
        );
        // A failed run within its declaration at its width (3200 MB at 2) raises nothing.
        assert_eq!(history::estimate(&[run(2, 2500, true)], 3000, 100, 2), None);
        // Its fixed part may be less than declared: 1500 MB at 2 may all be its workers', so at
        // its widest (16) it may need 750 each, not 0. What's safe at every width it may get:
        // 1500/2 less the declared 3000 spread over 16 (562.5), plus the quarter.
        assert_eq!(
            history::estimate(&[run(2, 1500, false)], 3000, 250, 16),
            Some(704)
        );
        // Measured wider than it may now run (its range cut to 2..4): at 4, its fixed part may be
        // all 3000 declared, so each worker may need 12000/16 less 3000/16, not less 3000/4.
        assert_eq!(
            history::estimate(&[run(16, 12000, false)], 3000, 250, 4),
            Some(704)
        );
    }

    #[test]
    fn a_kill_counts_until_a_run_finishes_after_it_at_no_more_workers() {
        let run = |workers, mb, killed| history::Run {
            failed: false,
            cpu_ms: None,
            peak_mc: None,
            workers,
            mb,
            killed,
            dur_ms: 0,
        };
        // 3000 MB at 8 workers, then killed at 2 (its guess: twice the 1407 MB cap). Per worker,
        // the run at 8 says nothing about 2: its footprint needn't shrink with its workers.
        let h = [run(8, 3000, false), run(2, 2814, true)];
        assert_eq!(history::estimate(&h, 0, 1, 1), Some(1759));
        // A run that finished at 2 afterwards settles it.
        let h = [run(8, 3000, false), run(2, 2814, true), run(2, 1000, false)];
        assert_eq!(history::estimate(&h, 0, 1, 1), Some(625)); // 500 per worker at 2
        // A run that finished at 8 afterwards doesn't: 8 says nothing per worker about 2.
        let h = [run(2, 2814, true), run(8, 3000, false)];
        assert_eq!(history::estimate(&h, 0, 1, 1), Some(1759));
        // Failed runs alone never lower its declaration (they may have stopped early)...
        let mut early = run(1, 46, false);
        early.failed = true;
        assert_eq!(history::estimate(&[early], 500, 0, 1), None);
        // ...but what they used is a floor: ten red runs at 2000 MB still need 2000 MB.
        let mut red = run(1, 2000, false);
        red.failed = true;
        assert_eq!(history::estimate(&[red, early], 500, 0, 1), Some(2500));
        // Nor does one that failed or was stopped at 2: it never showed the task fits.
        let mut stopped = run(2, 98, false);
        stopped.failed = true;
        assert_eq!(
            history::estimate(&[run(2, 2814, true), stopped], 0, 1, 1),
            Some(1759)
        );
        // A kill after a finished run: it grew. Not ignored until the finished run ages out.
        let h = [run(1, 200, false), run(1, 600, true)];
        assert_eq!(history::estimate(&h, 0, 0, 1), Some(750));
    }

    #[test]
    fn expected_duration_is_the_longest_recent_clean_run() {
        let run = |dur_ms, killed| history::Run {
            failed: false,
            cpu_ms: None,
            peak_mc: None,
            workers: 1,
            mb: 1,
            killed,
            dur_ms,
        };
        assert_eq!(history::duration(&[]), 0); // unknown
        assert_eq!(history::duration(&[run(0, false)]), 0); // recorded before durations were
        assert_eq!(
            history::duration(&[run(5000, false), run(9000, false), run(7000, false)]),
            9000
        );
        assert_eq!(
            history::duration(&[run(2000, true), run(4000, false)]),
            4000
        ); // a killed run's time says little
        // Older lines ("workers mb [killed]") still load.
        assert_eq!(
            history::parse("2 300 killed").map(|r| (r.workers, r.mb, r.killed, r.dur_ms)),
            Some((2, 300, true, 0))
        );
        assert_eq!(
            history::parse("2 300 4500").map(|r| (r.dur_ms, r.killed)),
            Some((4500, false))
        );
    }

    #[test]
    fn history_learns_average_cores_as_cpu_time_over_wall_time_plus_a_quarter() {
        let run = |dur_ms, cpu_ms, killed| history::Run {
            failed: false,
            workers: 7,
            mb: 100,
            killed,
            dur_ms,
            cpu_ms,
            peak_mc: None,
        };
        assert_eq!(history::cores(&[]), None);
        // Recorded before CPU time was, or too short to say.
        assert_eq!(history::cores(&[run(10_000, None, false)]), None);
        assert_eq!(history::cores(&[run(0, Some(5), false)]), None);
        // 2 and 1.6 cores on average: the highest, plus a quarter.
        let h = [
            run(10_000, Some(20_000), false),
            run(10_000, Some(16_000), false),
        ];
        assert_eq!(history::cores(&h), Some(2.5));
        // A killed run's CPU time counts only without a clean one.
        let h = [
            run(10_000, Some(70_000), true),
            run(10_000, Some(8_000), false),
        ];
        assert_eq!(history::cores(&h), Some(1.0));
        assert_eq!(history::cores(&[run(10_000, Some(8_000), true)]), Some(1.0));
        // A failed run's never counts: it may have stopped before using what it could.
        let mut failed = run(10_000, Some(70_000), false);
        failed.failed = true;
        assert_eq!(
            history::cores(&[failed, run(10_000, Some(8_000), false)]),
            Some(1.0)
        );
        assert_eq!(history::cores(&[failed]), None);
    }

    /// A 10 s run on `workers` that kept at most `peak_mc` milli-cores busy at once.
    fn peaked(workers: usize, peak_mc: u64) -> history::Run {
        history::Run {
            failed: false,
            workers,
            mb: 100,
            killed: false,
            dur_ms: 10_000,
            cpu_ms: Some(peak_mc * 5),
            peak_mc: Some(peak_mc),
        }
    }

    #[test]
    fn a_run_that_kept_every_worker_busy_at_once_sets_no_cap() {
        assert_eq!(history::cap(&[]), None);
        // Started narrow, a suite with serial phases still peaks at its width: no limit known.
        assert_eq!(history::cap(&[peaked(2, 2000)]), None);
        assert_eq!(history::cap(&[peaked(2, 1600)]), None); // 1.6 + a quarter reaches 2
        // Recorded before peaks were.
        let mut old = peaked(8, 1000);
        old.peak_mc = None;
        assert_eq!(history::cap(&[old]), None);
    }

    #[test]
    fn a_wider_run_that_stopped_short_of_its_width_sets_the_cap() {
        assert_eq!(history::cap(&[peaked(8, 4000)]), Some(5.0));
        assert_eq!(history::cap(&[peaked(2, 2000), peaked(8, 4000)]), Some(5.0));
        assert_eq!(history::cap(&[peaked(8, 4000), peaked(8, 2000)]), Some(5.0)); // the highest
    }

    #[test]
    fn a_run_capped_at_its_limit_keeps_the_cap() {
        // Peaked at 4 of 8, so capped at 5; at 5 it peaks at 4 again (busy within the quarter) and
        // the cap stays. Run after run: not just once in every ten.
        assert_eq!(history::cap(&[peaked(8, 4000), peaked(5, 4000)]), Some(5.0));
        let h = [
            peaked(8, 4000),
            peaked(5, 4000),
            peaked(5, 3900),
            peaked(5, 4000),
        ];
        assert_eq!(history::cap(&h), Some(5.0));
        // Past the most the wider run kept busy: it may use more, so no limit is known.
        assert_eq!(history::cap(&[peaked(8, 4000), peaked(5, 4800)]), None);
    }

    #[test]
    fn an_idle_or_no_op_run_never_caps_a_busy_one() {
        // A no-op build at 8 never got past one core: it says nothing about a full build at 2.
        assert_eq!(history::cap(&[peaked(2, 2000), peaked(8, 800)]), None);
    }

    #[test]
    fn history_lines_carry_the_peak_after_the_cpu_time() {
        let r = history::parse("7 900 10000 20000 3500").unwrap();
        assert_eq!(
            (r.cpu_ms, r.peak_mc, r.killed),
            (Some(20_000), Some(3500), false)
        );
        let r = history::parse("7 900 10000 20000 3500 killed").unwrap();
        assert_eq!((r.peak_mc, r.killed), (Some(3500), true));
        assert_eq!(history::parse("7 900 10000 20000").unwrap().peak_mc, None);
        assert_eq!(
            history::parse("7 900 10000 20000 killed").unwrap().peak_mc,
            None
        );
    }

    #[test]
    fn history_splits_each_run_into_serial_time_parallel_work_and_spread() {
        let run = |workers, dur_ms, cpu_ms, peak_mc| history::Run {
            failed: false,
            workers,
            mb: 100,
            killed: false,
            dur_ms,
            cpu_ms: Some(cpu_ms),
            peak_mc: Some(peak_mc),
        };
        let m = |h: &[history::Run]| history::model(h);
        assert_eq!(m(&[]), vec![]);
        // 18 CPU-s in 11 s at 8: at most 18 CPU-s of it spreads over workers, and the rest of the
        // wall time doesn't. At fewer workers that takes longer than any other split would say.
        assert_eq!(
            m(&[run(8, 11_000, 18_000, 8000)]),
            vec![(8750, 18_000, 8.0)]
        );
        // At 8 workers it kept 4 busy: its work spread over 4, and never wider.
        assert_eq!(m(&[run(8, 4000, 10_000, 4000)]), vec![(1500, 10_000, 4.0)]);
        // 8 s waiting, then 8 CPU-s on 4 cores: at 2 it takes 8 + 4 = 12 s, not the 10 it took.
        assert_eq!(m(&[run(8, 10_000, 8000, 4000)]), vec![(8000, 8000, 4.0)]);
        // Its peak only as high as its average (a short run, or workers the sampler missed), or its
        // wall time rounded down: its work spread over its 8 the whole time, none of it serial.
        // Its work is at most what spread over them in its time: at its own width, its own time.
        assert_eq!(m(&[run(8, 10_007, 80_000, 7994)]), vec![(0, 79_996, 7.994)]);
        assert_eq!(m(&[run(8, 1000, 8001, 8000)]), vec![(0, 8000, 8.0)]);
        // Busier than its 2 workers, within the quarter: still 10 s at 2, not 12.
        assert_eq!(m(&[run(2, 10_000, 24_000, 2400)]), vec![(0, 20_000, 2.0)]);
        // Busier than its workers, past the quarter (its own threads, whatever its width), on
        // one core, or mostly waiting: all of it serial.
        assert_eq!(m(&[run(2, 10_000, 60_000, 8000)]), vec![(10_000, 0, 1.0)]);
        assert_eq!(m(&[run(2, 5000, 100, 50)]), vec![(5000, 0, 1.0)]);
        assert_eq!(m(&[run(1, 5000, 4000, 1000)]), vec![(5000, 0, 1.0)]);
        // Each run on its own: the server takes the longest of them at the width it grants.
        let h = [run(4, 10_000, 20_000, 2000), run(4, 5000, 20_000, 4000)];
        assert_eq!(m(&h), vec![(0, 20_000, 2.0), (0, 20_000, 4.0)]);
        // A killed or failed run says nothing about how long it takes, nor does one with no
        // duration (a line from before durations were recorded); one without CPU time is serial.
        let mut killed = run(8, 60_000, 90_000, 8000);
        killed.killed = true;
        let mut failed = run(8, 1000, 8000, 8000);
        failed.failed = true;
        assert_eq!(
            m(&[killed, failed, history::parse("1 500").unwrap()]),
            vec![]
        );
        assert_eq!(history::duration(&[failed]), 0);
        let mut legacy = run(8, 30_000, 0, 0);
        (legacy.cpu_ms, legacy.peak_mc) = (None, None);
        assert_eq!(m(&[legacy]), vec![(30_000, 0, 1.0)]);
    }

    #[test]
    fn a_run_that_failed_is_recorded_as_such() {
        // It leads the line, so an older binary, which reads its fields by position, skips it
        // rather than read it as a run that finished.
        let r = history::parse("failed 8 100 5000 4000 3000").unwrap();
        assert!(r.failed && !r.killed);
        assert_eq!(
            (r.workers, r.mb, r.dur_ms, r.peak_mc),
            (8, 100, 5000, Some(3000))
        );
        assert!(!history::parse("8 100 5000 4000 3000").unwrap().failed);
        // Nor does it cap: it may have stopped before using what it could.
        let mut f = peaked(8, 1000);
        f.failed = true;
        assert_eq!(history::cap(&[f]), None);
    }

    #[test]
    fn a_peak_window_counts_from_the_start() {
        let t0 = std::time::Instant::now();
        let ms = |m| t0 + Duration::from_millis(m);
        let mut w = PeakWindow::new(t0);
        // Two cores busy from the start; first seen at 300 ms.
        assert_eq!(w.observe(ms(300), 600), None);
        assert_eq!(w.observe(ms(1000), 2000), Some(2000));
        assert_eq!(w.observe(ms(1200), 2000), Some(1666)); // idle since 1 s
    }

    #[test]
    fn duration_is_the_longest_run_that_finished() {
        let run = |dur_ms, killed| history::Run {
            failed: false,
            workers: 2,
            mb: 100,
            killed,
            dur_ms,
            cpu_ms: Some(dur_ms),
            peak_mc: None,
        };
        assert_eq!(history::duration(&[]), 0);
        assert_eq!(
            history::duration(&[run(24_600, false), run(13_900, false)]),
            24_600
        );
        assert_eq!(
            history::duration(&[run(30_000, true), run(13_900, false)]),
            13_900
        );
        assert_eq!(history::duration(&[run(30_000, true)]), 0); // unknown, as before
    }

    #[test]
    fn a_scopes_cpu_time_is_its_usage() {
        let stat = "usage_usec 2534000\nuser_usec 2000000\nsystem_usec 534000\nnr_periods 0\n";
        assert_eq!(cpu_stat_ms(stat), Some(2534));
        assert_eq!(cpu_stat_ms("nr_periods 0\n"), None);
    }

    #[test]
    fn history_lines_carry_cpu_time_and_older_lines_still_parse() {
        let r = history::parse("7 900 10000 20000").unwrap();
        assert_eq!(
            (r.dur_ms, r.cpu_ms, r.killed),
            (10_000, Some(20_000), false)
        );
        let r = history::parse("7 900 10000 20000 killed").unwrap();
        assert_eq!((r.cpu_ms, r.killed), (Some(20_000), true));
        let r = history::parse("2 300 4500 killed").unwrap();
        assert_eq!((r.dur_ms, r.cpu_ms, r.killed), (4_500, None, true));
        assert_eq!(history::parse("2 300 4500").unwrap().cpu_ms, None);
    }

    #[test]
    fn task_label_is_moon_target_else_key_else_the_commands_basename() {
        use labels::task_label;
        let cmd = ["/usr/local/bin/vitest".to_string(), "run".into()];
        assert_eq!(task_label(Some("web:e2e"), Some("k"), &cmd), "web:e2e");
        assert_eq!(task_label(None, Some("k"), &cmd), "k");
        assert_eq!(task_label(Some(""), None, &cmd), "vitest");
    }

    #[test]
    fn run_label_is_nicely_label_else_branch_else_the_worktrees_name() {
        use labels::run_label;
        let d = std::env::temp_dir().join(format!("nicely-labels-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        // A checkout on a branch, asked from a subdirectory.
        let repo = d.join("myrepo");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        std::fs::create_dir_all(repo.join("apps/web")).unwrap();
        std::fs::write(
            repo.join(".git/HEAD"),
            "ref: refs/heads/me/fix-login-redirect\n",
        )
        .unwrap();
        assert_eq!(
            run_label(None, &repo.join("apps/web")),
            "me/fix-login-redirect"
        );
        // A worktree: .git is a file pointing at its git dir.
        let gd = repo.join(".git/worktrees/w2");
        std::fs::create_dir_all(&gd).unwrap();
        std::fs::write(gd.join("HEAD"), "ref: refs/heads/feat-x\n").unwrap();
        let wt = d.join("wt/w2");
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::write(wt.join(".git"), format!("gitdir: {}\n", gd.display())).unwrap();
        assert_eq!(run_label(None, &wt), "feat-x");
        // Detached HEAD: the worktree's name.
        std::fs::write(
            gd.join("HEAD"),
            "0123456789abcdef0123456789abcdef01234567\n",
        )
        .unwrap();
        assert_eq!(run_label(None, &wt), "w2");
        // Not in git: the directory's name. NICELY_LABEL beats everything.
        let plain = d.join("scratch-dir");
        std::fs::create_dir_all(&plain).unwrap();
        assert_eq!(run_label(None, &plain), "scratch-dir");
        assert_eq!(
            run_label(Some("adhoc perf check"), &repo),
            "adhoc perf check"
        );
        assert_eq!(run_label(Some(""), &plain), "scratch-dir");
        let _ = std::fs::remove_dir_all(&d);
    }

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

    #[test]
    fn the_sweep_removes_every_fifo_named_after_this_tasks_socket_and_nothing_else() {
        let d = std::env::temp_dir().join(format!("nicely-sweep-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let sock = d.join("n100.sock");
        let own1 = d.join("n100.sock-r1.fifo");
        let own2 = d.join("n100.sock-r999999.fifo");
        let other = d.join("n200.sock-r1.fifo");
        let other_ext = d.join("n100.sock-r1.tmp");
        for p in [&sock, &own1, &own2, &other, &other_ext] {
            std::fs::write(p, b"").unwrap();
        }
        sweep_private_fifos(&sock);
        assert!(!own1.exists());
        assert!(!own2.exists());
        assert!(sock.exists(), "socket itself must stay");
        assert!(other.exists(), "other task's fifo must stay");
        assert!(other_ext.exists(), "non-fifo file must stay");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_paused_peer_cant_hold_up_the_reap() {
        // Fill the socket buffer so write_all hits the 2 s timeout and drops the connection.
        let (a, _b) = UnixStream::pair().unwrap();
        let up = Up {
            stream: Arc::new(Mutex::new(Some(a))),
            parent: "p".into(),
        };
        let chunk = "x".repeat(65_536);
        let t0 = Instant::now();
        for _ in 0..64 {
            up.send(&chunk);
            if up.stream.lock().unwrap().is_none() {
                break;
            }
        }
        assert!(
            up.stream.lock().unwrap().is_none(),
            "stalled upward stream should be closed after timeout"
        );
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "timeout took too long: {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn a_probe_past_its_deadline_counts_for_nothing() {
        let mut c = Command::new("sh");
        c.args(["-c", "sleep 0.2; echo /bin/true"]);
        let deadline = Instant::now() + Duration::from_millis(50);
        assert_eq!(run_bounded_probe(c, deadline, PROBE_MAX_BYTES), None);
    }

    #[test]
    fn a_probe_that_floods_its_output_is_cut_off() {
        let mut c = Command::new("python3");
        c.args(["-c", "import sys; sys.stdout.write('x' * 200000)"]);
        let deadline = Instant::now() + Duration::from_secs(5);
        assert_eq!(run_bounded_probe(c, deadline, PROBE_MAX_BYTES), None);
    }
}
