mod agent;
mod bench;
mod bench_cli;
mod cli;
mod config;
mod engine;
mod events;
mod fdpass;
mod fold;
mod identity;
mod lease;
mod machine;
mod pool;
mod report;
mod retire;
mod runtime;
#[cfg(test)]
mod sim;
mod snapshot;
mod supervise;
use supervise::supervise;
mod top;
mod tty;
mod wrapper;

use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::exit;
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use clap::Parser;

use crate::engine::types::{EngineConfig, SchedMode};
use crate::pool::ChargeRule;
use crate::runtime::ServeError;

#[allow(deprecated)]
pub(crate) fn mem_mb() -> (usize, usize) {
    if let Some(m) = machine::fixed() {
        return (m.mem_avail, m.mem_avail);
    }
    #[cfg(target_os = "macos")]
    {
        let mut phys: u64 = 0;
        let mut len = std::mem::size_of::<u64>();
        unsafe {
            libc::sysctlbyname(
                c"hw.memsize".as_ptr(),
                (&raw mut phys).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        let mut vm: libc::vm_statistics64 = unsafe { std::mem::zeroed() };
        let mut count = libc::HOST_VM_INFO64_COUNT;
        unsafe {
            libc::host_statistics64(
                libc::mach_host_self(),
                libc::HOST_VM_INFO64,
                (&raw mut vm).cast(),
                &mut count,
            )
        };
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
        let avail = (vm.free_count + vm.inactive_count + vm.purgeable_count + vm.speculative_count)
            as u64
            * page;
        ((phys >> 20) as usize, (avail >> 20) as usize)
    }
    #[cfg(target_os = "linux")]
    {
        let s = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let kb = |k: &str| {
            s.lines()
                .find_map(|l| {
                    l.strip_prefix(k)?
                        .split_whitespace()
                        .next()?
                        .parse::<usize>()
                        .ok()
                })
                .unwrap_or(0)
        };
        (kb("MemTotal:") >> 10, kb("MemAvailable:") >> 10)
    }
}

pub(crate) type Yields = HashMap<(i32, u64), f64>;

#[allow(deprecated)]
#[cfg_attr(not(target_os = "macos"), allow(unused_variables))]
fn yield_counters(table: &HashMap<i32, (i32, f64, u64, i32)>, skip: &HashSet<i32>) -> Yields {
    #[cfg(target_os = "macos")]
    {
        let mut reads = vec![];
        let mut tb = libc::mach_timebase_info { numer: 0, denom: 0 };
        unsafe { libc::mach_timebase_info(&mut tb) };
        let tick = tb.numer as f64 / tb.denom as f64 / 1e9;
        for &pid in table.keys().filter(|p| !skip.contains(p)) {
            let mut ru: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
            if unsafe { libc::proc_pid_rusage(pid, libc::RUSAGE_INFO_V4, (&raw mut ru).cast()) }
                == 0
            {
                reads.push((
                    (pid, ru.ri_proc_start_abstime),
                    ru.ri_cpu_time_qos_background + ru.ri_cpu_time_qos_maintenance,
                ));
            }
        }
        yields_of(reads, tick)
    }
    #[cfg(target_os = "linux")]
    {
        Yields::new()
    }
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn yields_of(reads: impl IntoIterator<Item = ((i32, u64), u64)>, tick: f64) -> Yields {
    reads
        .into_iter()
        .map(|(k, ticks)| (k, ticks as f64 * tick))
        .collect()
}

fn yielding_rate(prev: &Yields, cur: &Yields, dt: f64) -> f64 {
    cur.iter()
        .filter_map(|(k, c)| Some((c - prev.get(k)?).max(0.0)))
        .sum::<f64>()
        / dt
}

pub(crate) fn proc_table() -> HashMap<i32, (i32, f64, u64, i32)> {
    let table = runtime::sampler::full_proc_table();
    runtime::sampler::process_usage(&table)
}

pub(crate) fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'%' | 0..=b' ' | 0x7f.. => format!("%{b:02X}"),
            _ => (b as char).to_string(),
        })
        .collect()
}

pub(crate) use engine::wire::dec_wire as dec;

pub(crate) fn parent_and_name(pid: i32) -> Option<(i32, String)> {
    #[cfg(target_os = "macos")]
    {
        let mut bi: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let bsz = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
        if unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, (&raw mut bi).cast(), bsz) }
            != bsz
        {
            return None;
        }
        let name = unsafe { std::ffi::CStr::from_ptr(bi.pbi_comm.as_ptr()) };
        Some((bi.pbi_ppid as i32, name.to_string_lossy().into_owned()))
    }
    #[cfg(target_os = "linux")]
    {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let (open, close) = (stat.find('(')?, stat.rfind(')')?);
        let ppid = stat[close + 2..].split(' ').nth(1)?.parse().ok()?;
        Some((ppid, stat[open + 1..close].to_string()))
    }
}

#[allow(deprecated)]
fn machine_busy() -> f64 {
    #[cfg(target_os = "macos")]
    {
        let mut info: libc::host_cpu_load_info = unsafe { std::mem::zeroed() };
        let mut count =
            (std::mem::size_of::<libc::host_cpu_load_info>() / 4) as libc::mach_msg_type_number_t;
        unsafe {
            libc::host_statistics(
                libc::mach_host_self(),
                libc::HOST_CPU_LOAD_INFO,
                (&raw mut info).cast(),
                &mut count,
            )
        };
        // Constraint: Mach orders cpu_ticks user, system, idle, nice.
        let t = info.cpu_ticks;
        (t[0] + t[1] + t[3]) as f64 / 100.0
    }
    #[cfg(target_os = "linux")]
    {
        let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
        let s = std::fs::read_to_string("/proc/stat").unwrap_or_default();
        let f: Vec<f64> = s
            .lines()
            .next()
            .unwrap_or("")
            .split_whitespace()
            .skip(1)
            .map(|v| v.parse().unwrap_or(0.0))
            .collect();
        [0, 1, 2, 5, 6, 7]
            .iter()
            .map(|&i| f.get(i).copied().unwrap_or(0.0))
            .sum::<f64>()
            / hz
    }
}

pub(crate) fn task_usage(root: i32, cmd_owns_its_pgrp: bool) -> (u64, f64, Vec<i32>) {
    let table = proc_table();
    let mut kids: HashMap<i32, Vec<i32>> = HashMap::new();
    for (&pid, &(ppid, ..)) in &table {
        kids.entry(ppid).or_default().push(pid);
    }
    let mut seen = HashSet::new();
    let mut stack: Vec<i32> = if cmd_owns_its_pgrp {
        table
            .iter()
            .filter(|(_, e)| e.3 == root)
            .map(|(&p, _)| p)
            .collect()
    } else {
        Vec::new()
    };
    stack.push(root);
    while let Some(p) = stack.pop() {
        if seen.insert(p) {
            stack.extend(kids.get(&p).into_iter().flatten());
        }
    }
    let kb = seen.iter().filter_map(|p| table.get(p)).map(|e| e.2).sum();
    let cpu = seen.iter().filter_map(|p| table.get(p)).map(|e| e.1).sum();
    (kb, cpu, seen.into_iter().collect())
}

fn psi_some10() -> Option<f64> {
    let s = std::fs::read_to_string("/proc/pressure/cpu").ok()?;
    s.lines()
        .next()?
        .split_whitespace()
        .find_map(|kv| kv.strip_prefix("avg10=")?.parse().ok())
}

fn uid() -> u32 {
    unsafe { libc::getuid() }
}

fn runtime_dir() -> PathBuf {
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .or_else(|| std::env::var_os("TMPDIR"))
        .unwrap_or_else(|| "/tmp".into());
    PathBuf::from(base).join(format!("nicely-{}", uid()))
}

pub(crate) fn state_dir() -> PathBuf {
    std::env::var_os("XDG_STATE_HOME")
        .map_or_else(
            || PathBuf::from(std::env::var_os("HOME").unwrap_or_default()).join(".local/state"),
            PathBuf::from,
        )
        .join("nicely")
}

pub(crate) fn sock_path() -> PathBuf {
    std::env::var_os("NICELY_SOCK").map_or_else(|| runtime_dir().join("nicely.sock"), PathBuf::from)
}

fn class(c: &str) -> Option<(u8, u32)> {
    match c {
        "interactive" => Some((0, 4)),
        "gate" => Some((1, 2)),
        "background" => Some((2, 1)),
        _ => None,
    }
}

pub(crate) fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

fn connect() -> UnixStream {
    UnixStream::connect(sock_path()).unwrap_or_else(|e| {
        eprintln!(
            "nicely: cannot reach server at {}: {e}",
            sock_path().display()
        );
        exit(70)
    })
}

fn watch_snapshot() -> snapshot::Snapshot {
    let mut s = connect();
    writeln!(s, "WATCH").unwrap();
    let mut line = String::new();
    BufReader::new(s).read_line(&mut line).unwrap();
    match serde_json::from_str(&line) {
        Ok(snapshot::Line::Snapshot(snap)) => *snap,
        _ => {
            eprintln!("nicely: unexpected reply: {}", line.trim());
            exit(70)
        }
    }
}

pub(crate) fn parse_grant_line(line: &str) -> Option<usize> {
    let g = line
        .trim_end_matches(['\r', '\n'])
        .strip_prefix("GRANT ")?
        .parse::<usize>()
        .ok()?;
    (g > 0).then_some(g)
}

pub(crate) fn private_runtime_dir() -> io::Result<PathBuf> {
    let dir = runtime_dir();
    std::fs::create_dir_all(&dir)?;
    std::fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
    Ok(dir)
}

pub(crate) fn token_fifo(path: &Path, tokens: usize) -> io::Result<File> {
    let _ = std::fs::remove_file(path);
    let cpath = CString::new(path.to_string_lossy().as_bytes())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    if unsafe { libc::mkfifo(cpath.as_ptr(), 0o600) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let open_and_fill = || -> io::Result<File> {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)?;
        if tokens > 0 {
            let buf = vec![b'+'; tokens];
            let mut written = 0;
            while written < tokens {
                match f.write(&buf[written..]) {
                    Ok(0) => {
                        return Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "short write filling jobserver fifo",
                        ));
                    }
                    Ok(n) => written += n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(f)
    };
    match open_and_fill() {
        Ok(f) => Ok(f),
        Err(e) => {
            let _ = std::fs::remove_file(path);
            Err(e)
        }
    }
}

pub(crate) fn open_jobserver_fds(path: &Path) -> io::Result<(File, File)> {
    let r = OpenOptions::new().read(true).write(true).open(path)?;
    let w = OpenOptions::new().read(true).write(true).open(path)?;
    Ok((r, w))
}

// Constraint: GNU Make can't parse a `fifo:` path containing whitespace.
pub(crate) fn jobserver_flags(r_fd: i32, w_fd: i32, path: &Path) -> String {
    let p = path.to_string_lossy();
    if p.chars().any(char::is_whitespace) {
        format!("-j --jobserver-fds={r_fd},{w_fd} --jobserver-auth={r_fd},{w_fd}")
    } else {
        format!("-j --jobserver-fds={r_fd},{w_fd} --jobserver-auth=fifo:{p}")
    }
}

pub(crate) fn parent_socket_pid(path: &Path) -> Option<i32> {
    let name = path.file_name()?.to_str()?;
    let pid_str = name.strip_prefix('n')?.strip_suffix(".sock")?;
    pid_str.parse::<i32>().ok().filter(|&p| p > 0)
}

pub(crate) fn is_served_by_parent(
    my_pid: i32,
    parent_pid: i32,
    table: &HashMap<i32, (i32, i32)>,
) -> bool {
    if my_pid <= 0 || parent_pid <= 0 || my_pid == parent_pid {
        return false;
    }
    let mut cur = my_pid;
    let mut seen = HashSet::new();
    seen.insert(cur);
    while let Some(&(ppid, _)) = table.get(&cur) {
        if ppid == parent_pid {
            return true;
        }
        if ppid <= 0 || !seen.insert(ppid) {
            break;
        }
        cur = ppid;
    }
    if let Some(&(_, pgid)) = table.get(&my_pid)
        && pgid > 0
        && let Some(&(leader_ppid, _)) = table.get(&pgid)
        && leader_ppid == parent_pid
    {
        return true;
    }
    false
}

fn usage() -> ! {
    eprintln!(
        "usage: nicely serve [--pool N] [--reserve R] [--feedback|--no-feedback] [--queue-aware-growth] [--mem-budget MB] [--sched fifo|easy|group] [--charge-rule whole|peak] [--idle-exit SECS] [--alone-grace SECS] [--refuse-oversize-vm] [--status-http ADDR] [--supervised] [--share NAME:MEM:MAX]\n       nicely [--cpus N|A..B|A..|A..all] [--off-cpus N] [--mem-per-worker SIZE] [--mem SIZE] [--container-mem SIZE] [--container-mem-per-worker SIZE] [--class C] [--key K] [--docker] [--unmeasured] [--share NAME] -- CMD... ({{cpus}} {{workers}} {{mem}})\n       nicely ensure\n       nicely retire --when-idle\n       nicely top [--once [WxH]]\n       nicely status [--json|--brief]\n       nicely run [-n N] [--mem SIZE] [--mem-per-worker SIZE] [--class interactive|gate|background] -- CMD...\n       nicely replay PATH [--events] [--charge-rule whole|peak]\n       nicely replay-export --out DIR [PATH...]\n       nicely report [PATH...] [--since ISO] [--until ISO] [--host LABEL] [--json|--csv]\n       nicely bench --key K [--widths 1,2,4,8|auto] [--repeat N] [--knee-eff 0.5] [--target-cpus N] [--mem SIZE] [--mem-per-worker SIZE] [--class interactive|gate|background] -- CMD... ({{cpus}})\n       nicely agent print"
    );
    exit(64)
}

fn mem_ceiling(
    host_avail_mb: usize,
) -> (Option<runtime::sampler::MemCeiling>, Option<usize>, usize) {
    if let Some(limit_mb) = runtime::sampler::fixed_mem_ceiling() {
        return (None, Some(limit_mb), host_avail_mb.min(limit_mb));
    }
    match runtime::sampler::discover_mem_ceiling() {
        Some((ceiling, discovered_limit_mb)) => {
            let sample = runtime::sampler::sample_mem_ceiling(&ceiling.dir);
            let (avail_mb, sampled_limit_mb) =
                runtime::sampler::effective_mem_mb(host_avail_mb, sample);
            let limit_mb = sampled_limit_mb.unwrap_or(discovered_limit_mb);
            (Some(ceiling), Some(limit_mb), avail_mb)
        }
        None => (None, None, host_avail_mb),
    }
}

fn serve_or_exit<T>(r: Result<T, String>) -> T {
    r.unwrap_or_else(|e| {
        eprintln!("nicely serve: {e}");
        exit(64)
    })
}

fn top_usage() -> ! {
    eprintln!("usage: nicely top [--once [WxH]]");
    exit(2)
}

pub(crate) fn short_hostname() -> Option<String> {
    let mut buf = [0u8; 256];
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    if rc != 0 {
        return None;
    }
    let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    let raw = std::str::from_utf8(&buf[..len]).ok()?.trim();
    let short = raw.split('.').next()?.trim();
    (!short.is_empty()).then(|| short.to_string())
}

fn should_handoff_top(my_ver: &str, server: &identity::Identity) -> bool {
    server.protocol != identity::PROTOCOL || identity::newer(&server.version, my_ver)
}

#[derive(Debug, PartialEq, Eq)]
enum TopHandoff {
    Stay,
    Handoff,
    ProtocolMismatch,
}

fn other_server_not_yet_handed_to() -> Option<identity::Identity> {
    if std::env::var_os("NICELY_HANDOFF").is_some() {
        return None;
    }
    wrapper::other_server(&sock_path())
}

fn top_handoff(my_ver: &str, server: &identity::Identity, once: bool) -> TopHandoff {
    if !should_handoff_top(my_ver, server) {
        return TopHandoff::Stay;
    }
    if once {
        if server.protocol == identity::PROTOCOL {
            TopHandoff::Stay
        } else {
            TopHandoff::ProtocolMismatch
        }
    } else {
        TopHandoff::Handoff
    }
}

fn status(flag: Option<&str>) {
    // Constraint: Rust ignores SIGPIPE, so without this `nicely status | head -1` panics on EPIPE.
    unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    match flag {
        Some("--json") => {
            let mut snap = serde_json::to_value(watch_snapshot()).unwrap();
            snap["governing"] = config::report().0;
            println!("{}", serde_json::to_string_pretty(&snap).unwrap());
        }
        Some("--brief") => print!("{}", snapshot::brief(&watch_snapshot())),
        _ => {
            let mut s = connect();
            writeln!(s, "STATUS").unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).unwrap();
            print!("{out}");
            println!("{}", config::report().1);
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let nproc = thread::available_parallelism().map_or(1, |n| n.get());
    match args.first().map(String::as_str) {
        Some(wrapper::GATE_ARG) => wrapper::launch_gate(&args[1..]),
        Some("agent") => {
            let result = match args[1..]
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .as_slice()
            {
                ["print"] => io::stdout().write_all(agent::GUIDANCE.as_bytes()),
                _ => usage(),
            };
            if let Err(err) = result {
                eprintln!("nicely agent: {err}");
                exit(1);
            }
        }
        Some("serve") => {
            let nproc = match machine::from_env() {
                Ok(m) => m.map_or(nproc, |m| m.cpus),
                Err(e) => {
                    eprintln!("nicely serve: {e}");
                    exit(64)
                }
            };
            if args[1..].iter().any(|arg| arg == "--") {
                usage();
            }
            let options = cli::ServeOptions::try_parse_from(&args[1..]).unwrap_or_else(|_| usage());
            for _ in &options.floor {
                eprintln!(
                    "nicely serve: --floor is ignored; the governed share is at least half the machine"
                );
            }
            let pool = options.pool.map_or(nproc, |n| n as usize);
            if pool == 0 {
                usage()
            }
            let (phys_mb, host_avail_mb) = mem_mb();
            let (ceiling, ceiling_limit_mb, avail_mb) = mem_ceiling(host_avail_mb);
            let container_vm = runtime::sampler::ContainerVmProbe::configured();
            let mem_budget = engine::types::default_mem_budget_mb(
                phys_mb,
                ceiling_limit_mb,
                options.mem_budget.map(|n| n as usize),
            );
            let mut cfg = EngineConfig::new(pool, mem_budget);
            serve_or_exit(cfg.book_shares(options.share));
            cfg.mem_phys_mb = Some(phys_mb);
            cfg.mem_budget_explicit = options.mem_budget.is_some();
            cfg.pid = std::process::id();
            cfg.sched = options.sched.unwrap_or(SchedMode::Group);
            cfg.charge_rule = options.charge_rule.unwrap_or(ChargeRule::V1Peak);
            cfg.reserve = options.reserve.map_or((pool / 8).max(1), |n| n as usize);
            cfg.feedback = !options.no_feedback;
            if !cfg.feedback && options.queue_aware_growth {
                eprintln!(
                    "nicely serve: --queue-aware-growth requires feedback (remove --no-feedback)"
                );
                exit(64);
            }
            cfg.queue_aware_growth = options.queue_aware_growth;
            cfg.refuse_oversize_vm = options.refuse_oversize_vm;
            cfg.args_source = Some(
                std::env::var(config::SERVE_ARGS_SOURCE_ENV)
                    .ok()
                    .and_then(|s| engine::types::ServeArgsSource::parse(&s))
                    .unwrap_or(engine::types::ServeArgsSource::ExplicitArgv),
            );
            cfg.initial_mem_avail_mb = avail_mb;
            cfg.mem_ceiling_cgroup = ceiling.as_ref().map(|c| c.cgroup.clone());
            cfg.mem_ceiling_mb = ceiling_limit_mb;
            cfg.container_vm_probe_enabled = container_vm.is_enabled();
            let idle_exit = options.idle_exit.unwrap_or(600.0);
            cfg.idle_exit_s = if idle_exit > 0.0 {
                idle_exit.round().max(1.0) as u64
            } else {
                0
            };
            cfg.alone_grace_s =
                serve_or_exit(options.alone_grace.map_or_else(config::alone_grace_s, Ok));
            cfg.supervised = options.supervised;

            if let Some(addr) = options.status_http
                && !addr.ip().is_loopback()
            {
                eprintln!(
                    "nicely serve: --status-http must bind to a loopback address (for example 127.0.0.1:9448 or [::1]:9448)"
                );
                exit(64);
            }

            let daemon_cgroups = config::daemon_cgroups();
            let log_path = std::env::var_os("NICELY_LOG").map(PathBuf::from);
            let sock = sock_path();
            let serve = |cfg| {
                runtime::serve(
                    cfg,
                    sock.clone(),
                    runtime_dir(),
                    state_dir(),
                    log_path.clone(),
                    options.status_http,
                    ceiling.clone(),
                    container_vm.clone(),
                    daemon_cgroups.clone(),
                )
            };
            let mut served = serve(cfg.clone());
            if options.supervised
                && matches!(served, Err(ServeError::AlreadyRunning(_)))
                && wrapper::took_over(&sock_path())
            {
                served = serve(cfg);
            }
            match served {
                Ok(()) => {}
                Err(ServeError::AlreadyRunning(e)) => {
                    eprintln!("nicely: {e}");
                    exit(75)
                }
                Err(e) => {
                    eprintln!("nicely: {e}");
                    exit(1)
                }
            }
        }
        Some("replay") => replay(&args[1..]),
        Some("replay-export") => replay_export(&args[1..]),
        Some("run") => {
            let machine_cpus = machine::from_env().ok().flatten().map_or(nproc, |m| m.cpus);
            if let Err((flag, first, second)) =
                cli::check_duplicate_flags::<cli::RunOptions>(&args[1..], cli::RunOptions::ONCE)
            {
                eprintln!("nicely run: {flag} given more than once ({first:?} and {second:?})");
                exit(64);
            }
            let options = cli::RunOptions::try_parse_from(&args[1..]).unwrap_or_else(|_| usage());
            let n = options.n.unwrap_or(machine_cpus);
            if class(&options.class).is_none() || n == 0 {
                usage();
            }
            exit(lease::run(n, &options, machine_cpus))
        }
        Some("status") if let Some(id) = other_server_not_yet_handed_to() => {
            exit(wrapper::exec_server_binary(&id))
        }
        Some("top") => {
            if args[1..].iter().any(|arg| arg == "--") {
                top_usage();
            }
            let options =
                cli::TopOptions::try_parse_from(&args[1..]).unwrap_or_else(|_| top_usage());
            let once = match options.once {
                None => None,
                Some(None) => Some(None),
                Some(Some(raw)) => match top::parse_size(&raw) {
                    Some(dims) => Some(Some(dims)),
                    None => {
                        eprintln!("nicely top: invalid size {raw:?}; expected WxH (e.g. 80x24)");
                        exit(2);
                    }
                },
            };
            if let Some(id) = other_server_not_yet_handed_to() {
                // Constraint: older nicely binaries don't know `top --once`, so it is never handed off.
                match top_handoff(&identity::current_version(), &id, once.is_some()) {
                    TopHandoff::Stay => {}
                    TopHandoff::Handoff => exit(wrapper::exec_server_binary(&id)),
                    TopHandoff::ProtocolMismatch => {
                        eprintln!(
                            "nicely top: server (pid {}, nicely {}) speaks protocol {} (this binary speaks {}); cannot run --once against it",
                            id.pid,
                            id.version,
                            id.protocol,
                            identity::PROTOCOL
                        );
                        exit(76);
                    }
                }
            }
            exit(top::main(once));
        }
        Some("ensure") if args.len() == 1 => exit(wrapper::ensure(&sock_path())),
        Some("retire") => exit(retire::main(&args[1..], &sock_path())),
        Some("status") => status(args.get(1).map(String::as_str)),
        Some("--version") => {
            if args.len() != 1 {
                usage();
            }
            println!("nicely {}", identity::current_version());
        }
        Some(a) if a.starts_with("--") => exit(wrapper::main(&args, nproc)),
        Some("bench") => exit(bench::main(&args[1..], nproc)),
        Some("report") => exit(report::main(&args[1..])),
        _ => usage(),
    }
}

fn replay(args: &[String]) -> ! {
    let Some(path) = args.first() else {
        usage();
    };
    if args[1..].iter().any(|arg| arg == "--") {
        usage();
    }
    let options = cli::ReplayOptions::try_parse_from(&args[1..]).unwrap_or_else(|_| usage());
    let path = Path::new(path);
    let res = if options.events {
        runtime::replay::replay_events_file(path, options.charge_rule)
    } else {
        runtime::replay::replay_inputs_file(path)
    };
    match res {
        Ok(report) => {
            println!("{}", serde_json::to_string_pretty(&report).unwrap());
            if !report.deterministic
                || !report.invariant_violations.is_empty()
                || (!options.events && report.approximate)
            {
                exit(1);
            }
        }
        Err(e) => {
            eprintln!("nicely replay: {e}");
            exit(1)
        }
    }
    exit(0)
}

fn replay_export(args: &[String]) -> ! {
    let options = cli::ReplayExportOptions::try_parse_from(args).unwrap_or_else(|_| usage());
    match runtime::replay::export::export_segments(&state_dir(), &options.out, &options.paths) {
        Ok(segments) => {
            for segment in &segments {
                println!("{}", serde_json::to_string(segment).unwrap());
            }
            let refused = runtime::replay::export::ExportStatus::Refused;
            exit(i32::from(segments.iter().any(|s| s.status == refused)));
        }
        Err(e) => {
            eprintln!("nicely replay-export: {e}");
            exit(1)
        }
    }
}

#[cfg(test)]
#[path = "main_tests.rs"]
pub(crate) mod tests;
