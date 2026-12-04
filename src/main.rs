//! nicely: a per-user CPU and memory governor for parallel tasks.
//!
//! `nicely serve` runs a pure-step, event-sourced server engine (`src/engine/`) inside a thin
//! imperative runtime (`src/runtime/`). Leaf tasks (`nicely --cpus A..B ... -- CMD`) and
//! jobserver leases (`nicely run -n N ... -- CMD`) share one unified scheduling queue and one
//! conserved millicore pool. See `docs/adr/0001-pure-step-engine.md`.
//!
//! The per-user config file supplies governing and autostart defaults.
mod config;
mod engine;
mod events;
mod identity;
mod machine;
mod pool;
mod runtime;
#[cfg(test)]
mod sim;
mod snapshot;
mod top;
mod wrapper;

use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, exit};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::engine::types::{EngineConfig, SchedMode};
use crate::pool::ChargeRule;
use crate::runtime::ServeError;

/// (physical, available now) memory in MB.
#[allow(deprecated)]
fn mem_mb() -> (usize, usize) {
    // A test's fixed machine: its RAM is what's available.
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
        // Free plus what the kernel can drop without writing anything out.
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

/// CPU seconds since boot: the whole machine's busy time, and per root its live process tree's CPU
/// time (each process's own plus that of the children it has reaped) and resident memory (KB).
struct CpuSample {
    busy: f64,
    trees: HashMap<i32, (f64, u64)>,
    yielding: Yields,
}

/// (pid, start time in mach ticks) -> cumulative CPU seconds the process ran at background or maintenance QoS.
/// Keyed by start time too, so a reused pid can't look like a jump.
pub(crate) type Yields = HashMap<(i32, u64), f64>;

/// Background-QoS CPU of the processes in `table` outside `skip` (our own trees). macOS only.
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

fn rates(prev: &CpuSample, cur: &CpuSample, dt: f64) -> (f64, f64, f64) {
    let ours: f64 = cur
        .trees
        .iter()
        .filter_map(|(r, c)| Some((c.0 - prev.trees.get(r)?.0).max(0.0)))
        .sum();
    (
        (cur.busy - prev.busy) / dt,
        ours / dt,
        yielding_rate(&prev.yielding, &cur.yielding, dt),
    )
}

fn competing(busy: f64, ours: f64, yielding: f64) -> f64 {
    (busy - ours - yielding).max(0.0)
}

fn yielding_rate(prev: &Yields, cur: &Yields, dt: f64) -> f64 {
    cur.iter()
        .filter_map(|(k, c)| Some((c - prev.get(k)?).max(0.0)))
        .sum::<f64>()
        / dt
}

/// pid -> (ppid, own + reaped children CPU seconds, memory KB, process group), for this user's
/// processes.
#[allow(deprecated)]
pub(crate) fn proc_table() -> HashMap<i32, (i32, f64, u64, i32)> {
    let mut t = HashMap::new();
    #[cfg(target_os = "macos")]
    {
        let mut tb = libc::mach_timebase_info { numer: 0, denom: 0 };
        unsafe { libc::mach_timebase_info(&mut tb) };
        let tick = tb.numer as f64 / tb.denom as f64 / 1e9;
        let mut pids = vec![0i32; 8192];
        let n =
            unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), (pids.len() * 4) as i32) };
        let bsz = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
        for &pid in pids[..n.max(0) as usize].iter().rev() {
            let mut bi: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
            let mut ru: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
            if unsafe {
                libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, (&raw mut bi).cast(), bsz)
            } == bsz
                && unsafe { libc::proc_pid_rusage(pid, libc::RUSAGE_INFO_V4, (&raw mut ru).cast()) }
                    == 0
            {
                let ticks = ru.ri_user_time
                    + ru.ri_system_time
                    + ru.ri_child_user_time
                    + ru.ri_child_system_time;
                t.insert(
                    pid,
                    (
                        bi.pbi_ppid as i32,
                        ticks as f64 * tick,
                        ru.ri_phys_footprint >> 10,
                        bi.pbi_pgid as i32,
                    ),
                );
            }
        }
    }
    #[cfg(target_os = "linux")]
    {
        let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
        let page_kb = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64 / 1024;
        for e in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
            let Ok(pid) = e.file_name().to_string_lossy().parse::<i32>() else {
                continue;
            };
            let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
                continue;
            };
            let f: Vec<&str> = stat[stat.rfind(')').map_or(0, |i| i + 2)..]
                .split(' ')
                .collect();
            if f.len() > 14 {
                let n = |i: usize| f[i].parse::<f64>().unwrap_or(0.0);
                t.insert(
                    pid,
                    (
                        n(1) as i32,
                        (n(11) + n(12) + n(13) + n(14)) / hz,
                        n(21) as u64 * page_kb,
                        n(2) as i32,
                    ),
                );
            }
        }
    }
    t
}

/// Request fields are space-separated: whitespace, `%` and control bytes in a label are %XX.
pub(crate) fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'%' | 0..=b' ' | 0x7f.. => format!("%{b:02X}"),
            _ => (b as char).to_string(),
        })
        .collect()
}

pub(crate) fn dec(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match (
            b[i],
            s.get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok()),
        ) {
            (b'%', Some(v)) => {
                out.push(v);
                i += 3;
            }
            (c, _) => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A process's parent and short name (the executable's name as it was run).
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
        let t = info.cpu_ticks; // user, system, idle, nice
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

/// Memory (KB) and CPU time (s) of a task: the tree under `root` plus anything still in its
/// process group (`root` leads one), so a descendant reparented away from the tree is still counted.
pub(crate) fn task_usage(root: i32) -> (u64, f64, Vec<i32>) {
    let table = proc_table();
    let mut kids: HashMap<i32, Vec<i32>> = HashMap::new();
    for (&pid, &(ppid, ..)) in &table {
        kids.entry(ppid).or_default().push(pid);
    }
    let mut seen = HashSet::new();
    let mut stack: Vec<i32> = table
        .iter()
        .filter(|(_, e)| e.3 == root)
        .map(|(&p, _)| p)
        .collect();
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

fn cpu_sample(roots: &[i32]) -> CpuSample {
    let table = proc_table();
    let mut kids: HashMap<i32, Vec<i32>> = HashMap::new();
    for (&pid, &(ppid, ..)) in &table {
        kids.entry(ppid).or_default().push(pid);
    }
    let mut ours = HashSet::new();
    let trees = roots
        .iter()
        .map(|&root| {
            let (mut cpu, mut kb, mut stack) = (0.0, 0, vec![root]);
            while let Some(p) = stack.pop() {
                ours.insert(p);
                if let Some(e) = table.get(&p) {
                    cpu += e.1;
                    kb += e.2;
                }
                stack.extend(kids.get(&p).into_iter().flatten());
            }
            (root, (cpu, kb))
        })
        .collect();
    CpuSample {
        busy: machine_busy(),
        yielding: yield_counters(&table, &ours),
        trees,
    }
}

/// Linux PSI `cpu some avg10` (percent), logged next to the count. None elsewhere.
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

/// $XDG_STATE_HOME/nicely (default ~/.local/state/nicely): history, the event record, serve.log.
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

/// (admission rank, weight) of a priority class.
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

// ---------------------------------------------------------------- client

fn connect() -> UnixStream {
    UnixStream::connect(sock_path()).unwrap_or_else(|e| {
        eprintln!(
            "nicely: cannot reach server at {}: {e}",
            sock_path().display()
        );
        exit(70)
    })
}

/// Parses `GRANT <tokens> <fifo path>` taking the path as the rest of the line (spaces included).
pub(crate) fn parse_grant_line(line: &str) -> Option<(usize, String)> {
    let trimmed = line.trim_end_matches(['\r', '\n']);
    let rest = trimmed.strip_prefix("GRANT ")?;
    let (g_str, path) = rest.split_once(' ')?;
    let g = g_str.parse::<usize>().ok()?;
    if g == 0 || path.is_empty() {
        return None;
    }
    Some((g, path.to_string()))
}

/// Sends REQ and blocks until GRANT. Returns (stream, granted, fifo path).
fn request(n: usize, class: &str) -> (UnixStream, usize, String) {
    let mut s = connect();
    writeln!(s, "REQ {n} {class}").unwrap();
    let mut line = String::new();
    BufReader::new(s.try_clone().unwrap())
        .read_line(&mut line)
        .unwrap();
    if let Some((g, path)) = parse_grant_line(&line) {
        return (s, g, path);
    }
    eprintln!("nicely: server refused: {}", line.trim());
    exit(70)
}

/// Creates a private jobserver FIFO at `path`, pre-filled with `tokens` bytes.
/// Unlinks `path` on any failure (including partial write when `tokens` exceeds pipe capacity).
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

/// Opens two blocking O_RDWR descriptors on a jobserver FIFO for `--jobserver-fds=R,W`.
pub(crate) fn open_jobserver_fds(path: &Path) -> io::Result<(File, File)> {
    let r = OpenOptions::new().read(true).write(true).open(path)?;
    let w = OpenOptions::new().read(true).write(true).open(path)?;
    Ok((r, w))
}

/// Builds dual jobserver flags (`--jobserver-fds=R,W` + `--jobserver-auth=...`).
/// Under a path containing whitespace, uses descriptor-only auth so GNU Make can parse it.
pub(crate) fn jobserver_flags(r_fd: i32, w_fd: i32, path: &Path) -> String {
    let p = path.to_string_lossy();
    if p.chars().any(char::is_whitespace) {
        format!("-j --jobserver-fds={r_fd},{w_fd} --jobserver-auth={r_fd},{w_fd}")
    } else {
        format!("-j --jobserver-fds={r_fd},{w_fd} --jobserver-auth=fifo:{p}")
    }
}

/// Extracts `<pid>` from a `NICELY_PARENT` socket path named `n<pid>.sock`.
pub(crate) fn parent_socket_pid(path: &Path) -> Option<i32> {
    let name = path.file_name()?.to_str()?;
    let pid_str = name.strip_prefix('n')?.strip_suffix(".sock")?;
    pid_str.parse::<i32>().ok().filter(|&p| p > 0)
}

/// Pure ancestry check over a `pid -> (ppid, pgid)` table: true iff `parent_pid` is a strict
/// ancestor of `my_pid` (including PID 1) OR `my_pid`'s process-group leader is a child of
/// `parent_pid` (recognising double-forked reparented children still in the task's process group).
pub(crate) fn is_served_by_parent(
    my_pid: i32,
    parent_pid: i32,
    table: &HashMap<i32, (i32, i32)>,
) -> bool {
    if my_pid <= 0 || parent_pid <= 0 || my_pid == parent_pid {
        return false;
    }
    // Check strict ancestor chain (cycle-guarded, through PID 1).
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
    // Check whether our process-group leader is a direct child of `parent_pid`.
    if let Some(&(_, pgid)) = table.get(&my_pid)
        && pgid > 0
        && let Some(&(leader_ppid, _)) = table.get(&pgid)
        && leader_ppid == parent_pid
    {
        return true;
    }
    false
}

/// Validates whether `NICELY_PARENT` names a live enclosing task wrapper (non-blocking, safe
/// against PID reuse via `NICELY_PARENT_START` or socket lstat/uid/age checks for older wrappers).
fn parent_is_live(path: &Path, expected_start: Option<u64>) -> bool {
    let Some(parent_pid) = parent_socket_pid(path) else {
        return false;
    };
    let my_pid = std::process::id() as i32;
    let full = runtime::sampler::full_proc_table();
    let table: HashMap<i32, (i32, i32)> = full
        .values()
        .map(|e| (e.key.pid, (e.ppid, e.pgid)))
        .collect();
    if !is_served_by_parent(my_pid, parent_pid, &table) {
        return false;
    }
    let Some(actual_key) = runtime::sampler::proc_key_of(parent_pid) else {
        return false;
    };
    if let Some(exp) = expected_start {
        return actual_key.start_time == exp;
    }
    // Legacy wrapper without `NICELY_PARENT_START`: non-blocking socket file check (lstat + uid).
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return false;
    };
    use std::os::unix::fs::FileTypeExt;
    if !meta.file_type().is_socket() || meta.uid() != uid() {
        return false;
    }
    // Verify parent predates the socket file where possible (ADR §3).
    #[cfg(target_os = "macos")]
    {
        let mut bi: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let bsz = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
        if unsafe {
            libc::proc_pidinfo(
                parent_pid,
                libc::PROC_PIDTBSDINFO,
                0,
                (&raw mut bi).cast(),
                bsz,
            )
        } == bsz
        {
            let proc_start_sec = bi.pbi_start_tvsec as i64;
            let ctime_sec = meta.ctime();
            if proc_start_sec > ctime_sec + 1 {
                return false;
            }
        }
    }
    true
}

struct UnlinkOnDrop(PathBuf);
impl Drop for UnlinkOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn attach_jobserver(c: &mut Command, path: &Path) -> io::Result<(File, File)> {
    let (r_file, w_file) = open_jobserver_fds(path)?;
    let (r_fd, w_fd) = (r_file.as_raw_fd(), w_file.as_raw_fd());
    let flags = jobserver_flags(r_fd, w_fd, path);
    c.env("MAKEFLAGS", &flags)
        .env("CARGO_MAKEFLAGS", &flags)
        .env_remove("MFLAGS");
    // Clear FD_CLOEXEC only in the forked child before exec (race-free in multi-threaded callers).
    unsafe {
        c.pre_exec(move || {
            libc::fcntl(r_fd, libc::F_SETFD, 0);
            libc::fcntl(w_fd, libc::F_SETFD, 0);
            Ok(())
        });
    }
    Ok((r_file, w_file))
}

fn run(n: usize, class: &str, machine_cpus: usize, cmd: &[String]) -> i32 {
    let mut clear_stale_parent = false;
    if let Some(parent_os) = std::env::var_os("NICELY_PARENT") {
        let parent_path = PathBuf::from(&parent_os);
        let expected_start = std::env::var("NICELY_PARENT_START")
            .ok()
            .and_then(|v| v.parse::<u64>().ok());
        if parent_is_live(&parent_path, expected_start) {
            let bound = std::env::var("NICELY_CPUS")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|&c| c >= 1)
                .unwrap_or(machine_cpus);
            let granted = n.min(bound).max(1);
            let fifo_path = PathBuf::from(format!(
                "{}-r{}.fifo",
                parent_path.display(),
                std::process::id()
            ));
            let _keeper = match token_fifo(&fifo_path, granted.saturating_sub(1)) {
                Ok(f) => f,
                Err(e) => {
                    eprintln!("nicely: cannot create private jobserver fifo: {e}");
                    return 70;
                }
            };
            let _unlink = UnlinkOnDrop(fifo_path.clone());
            let mut c = Command::new(&cmd[0]);
            c.args(&cmd[1..]).env("NICELY_GRANTED", granted.to_string());
            let _fds = match attach_jobserver(&mut c, &fifo_path) {
                Ok(fds) => fds,
                Err(e) => {
                    eprintln!("nicely: cannot open private jobserver fifo: {e}");
                    return 70;
                }
            };
            // Inside a live task: stay in the task's process group and leave signals to the kernel.
            let mut child = match c.spawn() {
                Ok(ch) => ch,
                Err(e) => {
                    eprintln!("nicely: {:?}: {e}", c.get_program());
                    return 127;
                }
            };
            drop(_fds);
            let status = child.wait().unwrap();
            return match (status.code(), status.signal()) {
                (Some(code), _) => code,
                (None, Some(sig)) => 128 + sig,
                _ => 1,
            };
        }
        eprintln!(
            "nicely: no task serves NICELY_PARENT={}: asking the server instead",
            parent_path.display()
        );
        clear_stale_parent = true;
    }

    let t0 = Instant::now();
    let (s, granted, path) = request(n, class);
    if std::env::var_os("NICELY_VERBOSE").is_some() {
        eprintln!(
            "nicely: granted {granted}/{n} ({class}) after {:?}: {path}",
            t0.elapsed()
        );
    }
    let fifo_path = PathBuf::from(&path);
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]).env("NICELY_GRANTED", granted.to_string());
    if clear_stale_parent {
        c.env_remove("NICELY_PARENT")
            .env_remove("NICELY_PARENT_START");
    }
    let _fds = match attach_jobserver(&mut c, &fifo_path) {
        Ok(fds) => Some(fds),
        Err(_) => {
            // Fallback if path cannot be opened directly.
            let flags = format!("-j --jobserver-auth=fifo:{path}");
            c.env("MAKEFLAGS", &flags)
                .env("CARGO_MAKEFLAGS", &flags)
                .env_remove("MFLAGS");
            None
        }
    };
    let rc = supervise(
        c,
        |_| {},
        |line| {
            let _ = writeln!(&s, "{line}");
        },
    )
    .0;
    drop(_fds);
    rc
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WaitNoWait {
    Exited,
    Signaled(i32),
}

fn is_cancellation_signal(sig: i32) -> bool {
    matches!(
        sig,
        libc::SIGKILL | libc::SIGTERM | libc::SIGINT | libc::SIGHUP | libc::SIGQUIT
    )
}

fn wait_exited_nowait_with(
    pid: i32,
    mut wait_fn: impl FnMut(i32) -> Result<WaitNoWait, i32>,
) -> Result<WaitNoWait, i32> {
    loop {
        match wait_fn(pid) {
            Err(e) if e == libc::EINTR => continue,
            other => return other,
        }
    }
}

fn os_waitid_nowait(pid: i32) -> Result<WaitNoWait, i32> {
    let mut si: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut si,
            libc::WEXITED | libc::WNOWAIT,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EINVAL));
    }
    let code = si.si_code;
    if code == libc::CLD_KILLED || code == libc::CLD_DUMPED {
        #[cfg(target_os = "macos")]
        let sig = si.si_status;
        #[cfg(target_os = "linux")]
        let sig = unsafe { si.si_status() };
        Ok(WaitNoWait::Signaled(sig))
    } else {
        Ok(WaitNoWait::Exited)
    }
}

/// Runs the command in its own process group, reports `PGID`, forwards signals, stops any
/// surviving group members on external cancellation before reaping (`waitid(WNOWAIT)`), and
/// sends `DONE` before reaping the leader.
pub(crate) fn supervise(
    c: Command,
    on_spawn: impl FnOnce(i32),
    report: impl FnMut(&str),
) -> (i32, bool) {
    supervise_with_waiter(c, on_spawn, report, os_waitid_nowait)
}

fn supervise_with_waiter(
    mut c: Command,
    on_spawn: impl FnOnce(i32),
    mut report: impl FnMut(&str),
    wait_fn: impl FnMut(i32) -> Result<WaitNoWait, i32>,
) -> (i32, bool) {
    // Caught from before it starts, so a signal while it does is passed on, not lost.
    let mut signals =
        signal_hook::iterator::Signals::new([libc::SIGINT, libc::SIGTERM, libc::SIGHUP]).unwrap();
    let mut child = c.process_group(0).spawn().unwrap_or_else(|e| {
        eprintln!("nicely: {:?}: {e}", c.get_program());
        exit(127)
    });
    let pgid = child.id() as i32;
    // Emit protocol-1 `PGID <pgid>` so both v0.5.0 and newer servers register crash cleanup;
    // newer servers resolve `leader_start_time` at their runtime boundary on receipt.
    report(&format!("PGID {pgid}"));
    on_spawn(pgid);

    // Track whether the wrapper itself forwarded a signal, and which signal it forwarded.
    let stopped = Arc::new(AtomicBool::new(false));
    let forwarded_sig = Arc::new(AtomicI32::new(0));
    let told = stopped.clone();
    let fwd = forwarded_sig.clone();
    thread::spawn(move || {
        for sig in signals.forever() {
            told.store(true, Ordering::Relaxed);
            fwd.store(sig, Ordering::Relaxed);
            unsafe { libc::killpg(pgid, sig) };
        }
    });

    let mut was_stopped = false;
    let status = match wait_exited_nowait_with(pgid, wait_fn) {
        Ok(res) => {
            if let WaitNoWait::Signaled(sig) = res
                && is_cancellation_signal(sig)
                && forwarded_sig.load(Ordering::Relaxed) != sig
            {
                // Leader died from an external cancellation signal: stop the rest of the group
                // while the leader is still an unreaped zombie (no PID reuse race!).
                unsafe { libc::killpg(pgid, libc::SIGTERM) };
                was_stopped = true;
            }
            was_stopped |= stopped.load(Ordering::Relaxed);
            report("DONE");
            child.wait().unwrap()
        }
        Err(_) => {
            // Fallback: reap first so DONE never precedes command exit.
            let st = child.wait().unwrap();
            was_stopped = stopped.load(Ordering::Relaxed);
            report("DONE");
            st
        }
    };
    let rc = match (status.code(), status.signal()) {
        (Some(c), _) => c,
        (None, Some(sig)) => 128 + sig,
        _ => 1,
    };
    (rc, was_stopped)
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() as f64 - 1.0) * p).round() as usize]
}

/// Lease round-trip (connect, REQ, GRANT, close) and, inside a lease, token acquire+release latency.
fn bench(iters: usize) {
    let mut rt = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t = Instant::now();
        let (s, _, _) = request(2, "background");
        drop(s);
        rt.push(t.elapsed().as_secs_f64() * 1e6);
    }
    println!(
        "lease round-trip us: p50 {:.0} p99 {:.0} max {:.0}",
        pct(&mut rt, 0.5),
        pct(&mut rt, 0.99),
        pct(&mut rt, 1.0)
    );
    let (_s, _, path) = request(2, "background");
    unsafe { std::env::set_var("MAKEFLAGS", format!("-j --jobserver-auth=fifo:{path}")) };
    let client = unsafe { jobserver::Client::from_env() }.expect("jobserver from env");
    let mut acq = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t = Instant::now();
        let tok = client.acquire().unwrap();
        drop(tok);
        acq.push(t.elapsed().as_secs_f64() * 1e6);
    }
    println!(
        "token acquire+release us: p50 {:.1} p99 {:.1} max {:.1}",
        pct(&mut acq, 0.5),
        pct(&mut acq, 0.99),
        pct(&mut acq, 1.0)
    );
}

fn usage() -> ! {
    eprintln!(
        "usage: nicely serve [--pool N] [--reserve R] [--feedback] [--baseline B] [--mem-budget MB] [--sched fifo|easy|group] [--charge-rule whole|peak] [--idle-exit SECS]\n       nicely [--cpus N|A..B] [--mem-per-worker SIZE] [--mem SIZE] [--class C] [--key K] -- CMD... ({{cpus}} {{workers}} {{mem}})\n       nicely top\n       nicely status [--json|--brief]\n       nicely sample [SECS]\n       nicely cpu ROOT_PID...\n       nicely run [-n N] [--class interactive|gate|background] -- CMD...\n       nicely replay PATH [--events] [--charge-rule whole|peak]\n       nicely bench [ITERS]"
    );
    exit(64)
}

fn parse_charge_rule(v: Option<&str>) -> ChargeRule {
    match v {
        Some("whole") => ChargeRule::V0Whole,
        Some("peak") => ChargeRule::V1Peak,
        _ => usage(),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let nproc = thread::available_parallelism().map_or(1, |n| n.get());
    match args.first().map(String::as_str) {
        Some("serve") => {
            let nproc = match machine::from_env() {
                Ok(m) => m.map_or(nproc, |m| m.cpus),
                Err(e) => {
                    eprintln!("nicely serve: {e}");
                    exit(64)
                }
            };
            let num = |i: usize| -> f64 {
                args.get(i)
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_else(|| usage())
            };
            let (mut pool, mut reserve, mut baseline, mut feedback) = (nproc, None, 0.0, false);
            let mut budget = None;
            let mut idle_exit = 600.0;
            let mut sched = SchedMode::Fifo;
            let mut charge_rule = ChargeRule::V1Peak;
            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--pool" => pool = num(i + 1) as usize,
                    "--reserve" => reserve = Some(num(i + 1) as usize),
                    "--baseline" => baseline = num(i + 1),
                    "--mem-budget" => budget = Some(num(i + 1) as usize),
                    "--idle-exit" => idle_exit = num(i + 1),
                    // Retired: the governed share's floor is half the machine. Accepted so a
                    // machine's NICELY_SERVE_ARGS from an older version still starts a server.
                    "--floor" => {
                        let _ = num(i + 1);
                        eprintln!(
                            "nicely serve: --floor is ignored; the governed share is at least half the machine"
                        );
                    }
                    // #45-16: last `--sched` flag wins cleanly.
                    "--sched" => match args.get(i + 1).map(String::as_str) {
                        Some("easy") => sched = SchedMode::Easy,
                        Some("group") => sched = SchedMode::Group,
                        Some("fifo") => sched = SchedMode::Fifo,
                        _ => usage(),
                    },
                    "--charge-rule" => {
                        charge_rule = parse_charge_rule(args.get(i + 1).map(String::as_str));
                    }
                    "--feedback" => {
                        feedback = true;
                        i += 1;
                        continue;
                    }
                    _ => usage(),
                }
                i += 2;
            }
            if pool == 0 {
                usage()
            }
            let (phys_mb, avail_mb) = mem_mb();
            let mem_budget = budget.unwrap_or(phys_mb * 3 / 4);
            let mut cfg = EngineConfig::new(pool, mem_budget);
            cfg.pid = std::process::id();
            cfg.sched = sched;
            cfg.charge_rule = charge_rule;
            cfg.reserve = reserve.unwrap_or((pool / 8).max(1));
            cfg.feedback = feedback;
            cfg.baseline = baseline;
            cfg.initial_mem_avail_mb = avail_mb;
            cfg.idle_exit_s = if idle_exit > 0.0 {
                idle_exit.round().max(1.0) as u64
            } else {
                0
            };

            let log_path = std::env::var_os("NICELY_LOG").map(PathBuf::from);
            match runtime::serve(cfg, sock_path(), runtime_dir(), state_dir(), log_path) {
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
        Some("replay") => {
            let Some(path) = args.get(1) else {
                usage();
            };
            let mut events_mode = false;
            let mut rule_override = None;
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--events" => {
                        events_mode = true;
                        i += 1;
                    }
                    "--charge-rule" => {
                        rule_override =
                            Some(parse_charge_rule(args.get(i + 1).map(String::as_str)));
                        i += 2;
                    }
                    _ => usage(),
                }
            }
            let res = if events_mode {
                runtime::replay::replay_events_file(std::path::Path::new(path), rule_override)
            } else {
                runtime::replay::replay_inputs_file(std::path::Path::new(path))
            };
            match res {
                Ok(report) => {
                    println!("{}", serde_json::to_string_pretty(&report).unwrap());
                    if !report.deterministic
                        || !report.invariant_violations.is_empty()
                        || (!events_mode && report.approximate)
                    {
                        exit(1);
                    }
                }
                Err(e) => {
                    eprintln!("nicely replay: {e}");
                    exit(1)
                }
            }
        }
        Some("run") => {
            let machine_cpus = machine::from_env().ok().flatten().map_or(nproc, |m| m.cpus);
            let (mut n, mut cls) = (machine_cpus, "gate".to_string());
            let mut i = 1;
            while i < args.len() && args[i] != "--" {
                match args[i].as_str() {
                    "-n" => {
                        n = args
                            .get(i + 1)
                            .and_then(|v| v.parse().ok())
                            .unwrap_or_else(|| usage())
                    }
                    "--class" => cls = args.get(i + 1).cloned().unwrap_or_else(|| usage()),
                    _ => usage(),
                }
                i += 2;
            }
            if class(&cls).is_none() || n == 0 || i + 1 >= args.len() {
                usage()
            }
            exit(run(n, &cls, machine_cpus, &args[i + 1..]))
        }
        // The server's own binary reads its state: it speaks that server's protocol.
        Some("status" | "top")
            if std::env::var_os("NICELY_HANDOFF").is_none()
                && let Some(id) = wrapper::other_server(&sock_path()) =>
        {
            exit(wrapper::exec_server_binary(&id))
        }
        Some("status") if args.get(1).map(String::as_str) == Some("--json") => {
            let mut s = connect();
            writeln!(s, "WATCH").unwrap();
            let mut line = String::new();
            BufReader::new(s).read_line(&mut line).unwrap();
            match serde_json::from_str(&line) {
                Ok(snapshot::Line::Snapshot(snap)) => {
                    let mut snap = serde_json::to_value(&snap).unwrap();
                    snap["governing"] = config::report().0;
                    println!("{}", serde_json::to_string_pretty(&snap).unwrap())
                }
                _ => {
                    eprintln!("nicely: unexpected reply: {}", line.trim());
                    exit(70)
                }
            }
        }
        Some("status") if args.get(1).map(String::as_str) == Some("--brief") => {
            let mut s = connect();
            writeln!(s, "WATCH").unwrap();
            let mut line = String::new();
            BufReader::new(s).read_line(&mut line).unwrap();
            match serde_json::from_str(&line) {
                Ok(snapshot::Line::Snapshot(snap)) => print!("{}", snapshot::brief(&snap)),
                _ => {
                    eprintln!("nicely: unexpected reply: {}", line.trim());
                    exit(70)
                }
            }
        }
        Some("top") => exit(top::main()),
        Some("status") => {
            let mut s = connect();
            writeln!(s, "STATUS").unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).unwrap();
            print!("{out}");
            println!("{}", config::report().1);
        }
        Some("--version") => {
            if args.len() != 1 {
                usage();
            }
            println!("nicely {}", identity::current_version());
        }
        Some(a) if a.starts_with("--") => exit(wrapper::main(&args, nproc)),
        Some("cpu") => {
            let roots: Vec<i32> = args[1..].iter().filter_map(|a| a.parse().ok()).collect();
            let mut prev = (Instant::now(), cpu_sample(&roots));
            loop {
                thread::sleep(Duration::from_secs(5));
                let cur = (Instant::now(), cpu_sample(&roots));
                if cur.1.trees.values().all(|t| t.0 == 0.0) {
                    break;
                }
                let dt = cur.0.duration_since(prev.0).as_secs_f64();
                let busy = (cur.1.busy - prev.1.busy) / dt;
                let ours: f64 = cur
                    .1
                    .trees
                    .iter()
                    .map(|(r, c)| (c.0 - prev.1.trees.get(r).map_or(0.0, |p| p.0)).max(0.0))
                    .sum::<f64>()
                    / dt;
                println!("{busy:.2} {ours:.2} {:.2}", (busy - ours).max(0.0));
                prev = cur;
            }
        }
        Some("sample") => {
            let secs: usize = args.get(1).and_then(|v| v.parse().ok()).unwrap_or(30);
            if secs == 0 {
                usage();
            }
            let mut v = Vec::with_capacity(secs);
            let mut prev = (Instant::now(), cpu_sample(&[]));
            for _ in 0..secs {
                thread::sleep(Duration::from_secs(1));
                let cur = (Instant::now(), cpu_sample(&[]));
                let dt = cur.0.duration_since(prev.0).as_secs_f64();
                let (busy, ours, yielding) = rates(&prev.1, &cur.1, dt);
                let r = competing(busy, ours, yielding);
                println!(
                    "competing_cores {r:.2} busy_cores {busy:.2} yielding_cores {yielding:.2} psi_some10 {:?}",
                    psi_some10()
                );
                v.push(r);
                prev = cur;
            }
            println!(
                "median {} p90 {} max {}",
                pct(&mut v, 0.5),
                pct(&mut v, 0.9),
                pct(&mut v, 1.0)
            );
        }
        Some("bench") => bench(args.get(1).and_then(|v| v.parse().ok()).unwrap_or(1000)),
        _ => usage(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::fs::File;
    use std::os::unix::io::AsRawFd;

    use crate::engine::EngineState;
    use crate::engine::effect::{Effect, EventRecord, build_snapshot};
    use crate::engine::schedule::{expected_ms, project_schedule};
    use crate::engine::types::{ConnId, LeaseId, PriorityClass, RunId, TaskId};
    use crate::engine::wire::{
        ClientFrame, MachineSample, ReqObservation, WantFrame, WireKind, WirePacket, parse_model,
    };
    use crate::engine::world::{Ctl, PendingOp, WorldDelta};
    use crate::pool::Want;
    use crate::runtime::{Door, LeaveAttempt, try_leave_atomic};

    pub(crate) static ENV: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Pure in-memory engine harness (zero sockets, zero host clocks).
    struct Harness {
        state: EngineState,
        seq: u64,
        batch_id: u64,
        mono_ms: u64,
        wall_ms: u64,
        effects: Vec<Effect>,
        fifo_tokens: HashMap<LeaseId, usize>,
    }

    impl Harness {
        fn new(sched: SchedMode, pool: usize, reserve: usize, mem_budget_mb: usize) -> Self {
            let mut cfg = EngineConfig::new(pool, mem_budget_mb);
            cfg.sched = sched;
            cfg.reserve = reserve;
            cfg.feedback = false;
            cfg.initial_mem_avail_mb = 64_000;
            cfg.idle_exit_s = 0;
            let mut state = EngineState::new(cfg, 1_000_000);
            state.world.machine.mem_avail_mb = 64_000;
            Self {
                state,
                seq: 0,
                batch_id: 0,
                mono_ms: 0,
                wall_ms: 1_000_000,
                effects: Vec::new(),
                fifo_tokens: HashMap::new(),
            }
        }

        fn advance_ms(&mut self, dt_ms: u64) {
            self.mono_ms += dt_ms;
            self.wall_ms += dt_ms;
        }

        fn step(&mut self, kind: WireKind) -> Vec<Effect> {
            self.seq += 1;
            self.batch_id += 1;
            let pkt = WirePacket {
                seq: self.seq,
                batch_id: self.batch_id,
                mono_ms: self.mono_ms,
                wall_ms: self.wall_ms,
                kind,
            };
            let effs = engine::step(&mut self.state, &pkt);
            self.effects.extend(effs.clone());
            effs
        }

        fn step_and_settle_fifos(&mut self, kind: WireKind) -> Vec<Effect> {
            let mut collected = self.step(kind);
            let mut pending = collected.clone();
            let mut guard = 0;
            while !pending.is_empty() && guard < 32 {
                guard += 1;
                let mut next = Vec::new();
                for eff in pending {
                    match eff {
                        Effect::MakeFifo { op, lease, .. } => {
                            self.fifo_tokens.insert(lease, 0);
                            next.extend(self.step(WireKind::FifoMade {
                                op,
                                lease,
                                path: format!("/tmp/l{}.fifo", lease.0),
                            }));
                        }
                        Effect::PutTokens { op, lease, n } => {
                            *self.fifo_tokens.entry(lease).or_default() += n;
                            next.extend(self.step(WireKind::TokensPut { op, lease, n }));
                        }
                        Effect::TakeTokens { op, lease, max } => {
                            let avail = self.fifo_tokens.get(&lease).copied().unwrap_or(0);
                            if avail > 0 {
                                let take = avail.min(max);
                                *self.fifo_tokens.entry(lease).or_default() -= take;
                                next.extend(self.step(WireKind::TokensTaken {
                                    op,
                                    lease,
                                    n: take,
                                }));
                            }
                        }
                        Effect::RemoveFifo { op, lease, .. } => {
                            self.fifo_tokens.remove(&lease);
                            next.extend(self.step(WireKind::FifoRemoved { op, lease }));
                        }
                        _ => {}
                    }
                }
                collected.extend(next.clone());
                pending = next;
            }
            collected
        }

        fn add_task(
            &mut self,
            id: u64,
            class: PriorityClass,
            want: Want,
            est_s: u64,
            group: &str,
        ) -> Vec<Effect> {
            let conn = ConnId(id);
            self.step(WireKind::ConnOpened { conn, peer: None });
            self.step(WireKind::Frame {
                conn,
                frame: ClientFrame::Want(Box::new(WantFrame {
                    want,
                    class,
                    est_ms: est_s * 1000,
                    group: group.into(),
                    task: format!("t{id}"),
                    run: group.into(),
                    thread: None,
                    pid: None,
                    enforce: None,
                    hist_mb: None,
                    hist_cores: None,
                    hist_cap: None,
                    hist_peak_mc: None,
                    model: Vec::new(),
                    wait_updates: false,
                })),
            })
        }

        fn end_task(&mut self, id: u64, clean: bool) -> Vec<Effect> {
            let conn = ConnId(id);
            let mut out = Vec::new();
            if clean {
                out.extend(self.step_and_settle_fifos(WireKind::Frame {
                    conn,
                    frame: ClientFrame::Done,
                }));
            }
            out.extend(self.step_and_settle_fifos(WireKind::ConnClosed { conn }));
            out
        }

        fn add_lease(&mut self, id: u64, class: PriorityClass, want: usize) -> Vec<Effect> {
            let conn = ConnId(id);
            self.step(WireKind::ConnOpened { conn, peer: None });
            self.step_and_settle_fifos(WireKind::Frame {
                conn,
                frame: ClientFrame::Req(ReqObservation {
                    want,
                    class,
                    peer: None,
                    peer_pgid: None,
                    ancestors: Vec::new(),
                    pgrp_leader_parent: None,
                }),
            })
        }

        fn feed_sample(&mut self, busy: f64, ours: f64, yielding: f64) {
            self.advance_ms(1000);
            let effs = self.step(WireKind::Tick);
            let op = effs.into_iter().find_map(|e| match e {
                Effect::SampleMachine { op, .. } => Some(op),
                _ => None,
            });
            let op = op.unwrap_or_else(|| {
                let o = self.state.world.alloc_op();
                self.state
                    .world
                    .pending_ops
                    .insert(o, PendingOp::SampleMachine { roots: Vec::new() });
                self.state.world.last_sample_op = Some(o);
                o
            });
            self.step(WireKind::Sampled {
                op,
                sample: MachineSample {
                    dt_ms: 1000,
                    busy_mc: (busy * 1000.0).round() as u64,
                    ours_mc: (ours * 1000.0).round() as u64,
                    yielding_mc: (yielding * 1000.0).round() as u64,
                    per_root: Vec::new(),
                    fifo_free_hint: Vec::new(),
                    mem_avail_mb: self.state.world.machine.mem_avail_mb,
                    mem_pressure: self.state.world.machine.mem_pressure,
                    pressure_label: "normal".into(),
                    load1: 0.0,
                    psi_cpu_pct: None,
                    run_liveness: Vec::new(),
                },
            });
        }

        fn snapshot(&self) -> snapshot::Snapshot {
            let plan = project_schedule(&self.state.world, &WorldDelta::default());
            build_snapshot(&self.state.world, &plan)
        }

        fn running(&self, id: u64) -> bool {
            self.state
                .world
                .tasks
                .get(&TaskId(id))
                .is_some_and(|t| t.grant.is_some())
        }

        fn task_grant(&self, id: u64) -> Option<pool::Grant> {
            self.state
                .world
                .tasks
                .get(&TaskId(id))
                .and_then(|t| t.grant)
        }

        fn resize(&mut self, pool: usize) {
            self.state.world.pool_cpus = pool;
            self.state.world.sync_debt_after_involuntary();
            self.step(WireKind::Tick);
        }
    }

    fn rigid(cpus: usize, mem: usize) -> Want {
        Want {
            cpu_min: cpus,
            cpu_max: cpus,
            mem_per_worker: 0,
            mem_fixed: mem,
        }
    }

    fn why(snap: &snapshot::Snapshot, id: u64) -> (String, String) {
        let t = snap.queue.iter().find(|t| t.id == id).expect("queued");
        (
            t.blocked.clone().unwrap_or_default(),
            t.why.clone().unwrap_or_default(),
        )
    }

    // ---------------- Controller & Feedback tests ----------------

    fn drive(c: &mut Ctl, pool: &mut usize, ambient: f64, n: usize) -> Vec<(usize, usize)> {
        let mut changes = vec![];
        for i in 0..n {
            if let Some(p) = c.step(ambient, *pool) {
                changes.push((i, p));
                *pool = p;
            }
        }
        changes
    }

    #[test]
    fn outside_load_shrinks_the_pool_to_an_equal_share_and_no_further_then_it_grows_back() {
        let cfg = EngineConfig::new(14, 16_000);
        let mut c = Ctl::from_config(&cfg);
        let mut pool = 14;
        let ch = drive(&mut c, &mut pool, 5.0, 120);
        assert!(ch[0].0 + 1 >= cfg.shrink_dwell as usize, "{ch:?}");
        assert_eq!(pool, 9);
        drive(&mut c, &mut pool, 10.0, 120);
        assert_eq!(pool, 7);
        assert!(drive(&mut c, &mut pool, 20.0, 60).is_empty());
        assert_eq!(pool, 7);
        let ch = drive(&mut c, &mut pool, 0.0, 300);
        assert_eq!(pool, 14);
        assert!(ch[0].0 + 1 >= cfg.grow_dwell as usize, "{ch:?}");
    }

    #[test]
    fn without_outside_load_the_pool_is_the_whole_machine() {
        let cfg = EngineConfig::new(24, 16_000);
        let mut c = Ctl::from_config(&cfg);
        let mut pool = 24;
        assert!(drive(&mut c, &mut pool, 0.0, 300).is_empty());
        assert_eq!((pool, c.target()), (24, 24));
    }

    #[test]
    fn feedback_settles_under_noise() {
        let cfg = EngineConfig::new(14, 16_000);
        let mut c = Ctl::from_config(&cfg);
        let (mut pool, mut x) = (14, 1u32);
        let mut changes = vec![];
        for i in 0..2000 {
            x = x.wrapping_mul(1103515245).wrapping_add(12345);
            let noise = ((x >> 16) % 31) as f64 / 10.0 - 1.5;
            if let Some(p) = c.step(3.0 + noise, pool) {
                changes.push((i, p));
                pool = p;
            }
        }
        assert!(
            changes.len() <= 3 && changes.windows(2).all(|w| w[1].1 < w[0].1),
            "{changes:?}"
        );
        assert!((10..=12).contains(&pool), "{pool}");
    }

    #[test]
    fn short_bursts_are_not_pressure() {
        let cfg = EngineConfig::new(14, 16_000);
        let mut c = Ctl::from_config(&cfg);
        let pool = 14;
        for i in 0..600 {
            let a = if i % 6 == 0 || i % 12 == 1 {
                100.0
            } else {
                1.0
            };
            assert_eq!(c.step(a, pool), None, "sample {i}");
        }
        assert_eq!(pool, 14);
    }

    #[test]
    fn baseline_is_not_pressure() {
        let mut cfg = EngineConfig::new(14, 16_000);
        cfg.baseline = 2.5;
        let mut c = Ctl::from_config(&cfg);
        let mut pool = 14;
        assert!(drive(&mut c, &mut pool, 2.5, 120).is_empty());
    }

    #[test]
    fn outside_work_that_yields_never_shrinks_the_pool() {
        for (yielding, want) in [(6.0, 14), (2.0, 10), (0.0, 8)] {
            let mut h = Harness::new(SchedMode::Group, 14, 0, 16_000);
            h.state.world.config.feedback = true;
            for _ in 0..120 {
                h.feed_sample(6.0, 0.0, yielding);
            }
            let band = h.state.world.config.band;
            assert!(
                (want..want + band).contains(&h.state.world.pool_cpus),
                "{yielding} yielding: {}",
                h.state.world.pool_cpus
            );
        }
    }

    #[test]
    fn yielding_is_each_processs_background_cpu_over_the_interval() {
        let y =
            |v: &[(i32, u64, f64)]| -> Yields { v.iter().map(|&(p, s, c)| ((p, s), c)).collect() };
        let prev = y(&[(7, 100, 50.0), (8, 100, 10.0)]);
        let cur = y(&[(7, 100, 51.5), (8, 100, 10.0)]);
        assert_eq!(yielding_rate(&prev, &cur, 2.0), 0.75);
        let cur = y(&[(7, 100, 50.0), (8, 200, 100.0)]);
        assert_eq!(yielding_rate(&prev, &cur, 1.0), 0.0);
        let cur = y(&[(7, 100, 49.0)]);
        assert_eq!(yielding_rate(&prev, &cur, 1.0), 0.0);
    }

    #[test]
    fn sample_and_feedback_measure_the_same_competing_load() {
        let at = |busy, tree, y| CpuSample {
            busy,
            trees: [(9, (tree, 0))].into(),
            yielding: [((7, 100), y)].into(),
        };
        let (busy, ours, yielding) = rates(&at(100.0, 20.0, 5.0), &at(120.0, 28.0, 11.0), 2.0);
        assert_eq!((busy, ours, yielding), (10.0, 4.0, 3.0));
        assert_eq!(competing(busy, ours, yielding), 3.0);
        assert_eq!(competing(3.0, 0.0, 3.0), 0.0);
        assert_eq!(competing(2.0, 1.5, 1.0), 0.0);
    }

    #[test]
    fn a_process_s_first_background_cpu_counts_from_a_zero_read() {
        let prev = yields_of([((7, 100), 0)], 0.25);
        let cur = yields_of([((7, 100), 4)], 0.25);
        assert_eq!(yielding_rate(&prev, &cur, 1.0), 1.0);
    }

    #[cfg(target_os = "macos")]
    #[test]
    #[ignore = "checks the host's scheduler; run with --ignored (CI does, on macOS)"]
    fn a_background_qos_process_counts_as_yielding() {
        struct Reap(std::process::Child);
        impl Drop for Reap {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let burn = r#"1 while (times)[0] < 0.2; kill "STOP", $$"#;
        let child = Reap(
            Command::new("/usr/sbin/taskpolicy")
                .args(["-b", "/usr/bin/perl", "-e", burn])
                .spawn()
                .unwrap(),
        );
        let pid = child.0.id() as i32;
        let start = Instant::now();
        let mut st = 0;
        loop {
            let r = unsafe { libc::waitpid(pid, &mut st, libc::WUNTRACED | libc::WNOHANG) };
            if r == pid {
                assert!(libc::WIFSTOPPED(st), "it ended instead of stopping");
                break;
            }
            assert_eq!(r, 0, "waitpid");
            if start.elapsed() > Duration::from_secs(10) {
                println!(
                    "::warning::background QoS probe inconclusive: the process didn't get 0.2 s of CPU in 10 s"
                );
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let table = proc_table();
        let yields: f64 = yield_counters(&table, &Default::default())
            .iter()
            .filter(|(k, _)| k.0 == pid)
            .map(|(_, c)| c)
            .sum();
        let cpu = table[&pid].1;
        assert!(
            cpu >= 0.2 && yields >= 0.9 * cpu,
            "cpu {cpu} yielding {yields}"
        );
    }

    #[test]
    fn cpu_counts_a_lease_tree_including_reaped_children() {
        let out = std::env::temp_dir().join(format!("nicely-times-{}", std::process::id()));
        let script = format!(
            "yes > /dev/null & Y=$!; sleep 1; kill $Y; wait $Y 2>/dev/null; times > {o}.tmp; mv {o}.tmp {o}; \
             while [ ! -e {o}.go ] && kill -0 {me} 2>/dev/null; do sleep 0.02; done",
            o = out.display(),
            me = std::process::id()
        );
        let mut child = Command::new("sh")
            .args(["-c", &script])
            .process_group(0)
            .spawn()
            .unwrap();
        let root = child.id() as i32;
        let a = cpu_sample(&[root]);
        let t = Instant::now();
        while !out.exists() {
            assert!(
                t.elapsed() < Duration::from_secs(30),
                "hang guard: no times"
            );
            thread::sleep(Duration::from_millis(20));
        }
        let b = cpu_sample(&[root]);
        let ours = b.trees[&root].0 - a.trees.get(&root).map_or(0.0, |t| t.0);
        let secs: f64 = std::fs::read_to_string(&out)
            .unwrap()
            .lines()
            .last()
            .unwrap()
            .split_whitespace()
            .map(|t| {
                let (m, s) = t.trim_end_matches('s').split_once('m').unwrap();
                m.parse::<f64>().unwrap() * 60.0 + s.parse::<f64>().unwrap()
            })
            .sum();
        assert!(
            secs > 0.05 && (ours - secs).abs() < 0.05 + secs * 0.15,
            "tree {ours} vs times {secs}"
        );
        assert!(
            b.busy - a.busy >= ours * 0.9,
            "busy {} < tree {ours}",
            b.busy - a.busy
        );
        std::fs::write(out.with_extension("go"), "").unwrap();
        child.wait().unwrap();
        let _ = std::fs::remove_file(&out);
        let _ = std::fs::remove_file(out.with_extension("go"));
    }

    // ---------------- Lease & Unified Queue tests ----------------

    #[test]
    fn issue_34_younger_lease_never_overtakes_queued_four_cpu_head_in_easy_and_group() {
        // Exact reproduction of issue #34 in BOTH --sched easy AND --sched group:
        // fixed 4-CPU pool, reserve 0, 4-CPU task running, 4-CPU task queued as head,
        // later background lease (want 1) arrives -> must NOT start before release,
        // and after holder exits, the 4-CPU head MUST start ahead of the lease!
        for sched in [SchedMode::Easy, SchedMode::Group] {
            let mut h = Harness::new(sched, 4, 0, 16_000);
            h.add_task(1, PriorityClass::Gate, rigid(4, 0), 30, "run-a");
            assert!(h.running(1), "{sched:?}: holder must run");
            h.add_task(2, PriorityClass::Gate, rigid(4, 0), 30, "run-b");
            assert!(!h.running(2), "{sched:?}: 4-CPU head waits");
            h.add_lease(3, PriorityClass::Background, 1);
            let lid = *h.state.world.leases.keys().next().unwrap();
            assert!(
                !h.state.world.leases[&lid].is_active(),
                "{sched:?}: younger background lease must NOT start while 4-CPU head waits"
            );
            h.end_task(1, true);
            assert!(
                h.running(2),
                "{sched:?}: 4-CPU head must start ahead of younger lease when holder exits"
            );
            assert!(
                !h.state.world.leases[&lid].is_active(),
                "{sched:?}: lease must wait until 4-CPU head frees capacity"
            );
            h.end_task(2, true);
            // Settle FIFO creation for the now-admitted lease.
            let _ = h.step_and_settle_fifos(WireKind::Tick);
            assert!(
                h.state.world.leases[&lid].is_active(),
                "{sched:?}: lease starts once 4-CPU head finishes"
            );
        }
    }

    #[test]
    fn interactive_borrows_within_reserve_and_releases_repay_first() {
        for reserve in [0, 1, 2] {
            let mut h = Harness::new(SchedMode::Fifo, 4, reserve, 16_000);
            h.add_lease(1, PriorityClass::Background, 4);
            assert_eq!(h.state.world.leases[&LeaseId(1)].root_charge_mc, 4000);
            assert_eq!(h.state.world.free_mc(), 0);
            // Client workers acquire all 3 explicit tokens from lease 1's FIFO.
            *h.fifo_tokens.get_mut(&LeaseId(1)).unwrap() = 0;

            h.add_lease(2, PriorityClass::Interactive, 2);
            h.add_lease(3, PriorityClass::Interactive, 2);
            if reserve == 0 {
                assert!(!h.state.world.leases[&LeaseId(2)].is_active());
                assert!(!h.state.world.leases[&LeaseId(3)].is_active());
                continue;
            }
            assert!(h.state.world.leases[&LeaseId(2)].is_active());
            assert!(!h.state.world.leases[&LeaseId(3)].is_active());
            assert_eq!(
                h.state.world.leases[&LeaseId(2)].root_charge_mc,
                (reserve as u64) * 1000
            );
            assert_eq!(h.state.world.free_mc(), -((reserve as i64) * 1000));

            // Lease 1 returns 1 token to its FIFO; armed taker collects it -> repays debt, then
            // lease 3 can borrow within reserve!
            let armed_op = h.state.world.leases[&LeaseId(1)].taker_armed.unwrap();
            h.step_and_settle_fifos(WireKind::TokensTaken {
                op: armed_op,
                lease: LeaseId(1),
                n: 1,
            });
            assert_eq!(h.state.world.leases[&LeaseId(1)].root_charge_mc, 3000);
            assert!(h.state.world.leases[&LeaseId(3)].is_active());
            assert_eq!(h.state.world.free_mc(), -((reserve as i64) * 1000));
        }
    }

    #[test]
    fn shrinking_takes_back_only_free_tokens_and_counts_the_rest_as_debt() {
        let mut h = Harness::new(SchedMode::Fifo, 8, 0, 16_000);
        h.add_lease(1, PriorityClass::Gate, 8);
        assert_eq!(h.fifo_tokens[&LeaseId(1)], 7);
        // 5 explicit tokens busy with workers, 2 free in FIFO.
        *h.fifo_tokens.get_mut(&LeaseId(1)).unwrap() = 2;
        h.state.world.pool_cpus = 4;
        h.state.world.sync_debt_after_involuntary();
        h.step_and_settle_fifos(WireKind::Tick);
        assert_eq!(h.state.world.leases[&LeaseId(1)].root_charge_mc, 6000);
        assert_eq!(h.state.world.free_mc(), -2000);
        // 2 more tokens released back into FIFO -> armed taker reclaims them -> debt 0.
        let op = h.state.world.leases[&LeaseId(1)].taker_armed.unwrap();
        h.step_and_settle_fifos(WireKind::TokensTaken {
            op,
            lease: LeaseId(1),
            n: 2,
        });
        assert_eq!(h.state.world.leases[&LeaseId(1)].root_charge_mc, 4000);
        assert_eq!(h.state.world.free_mc(), 0);
    }

    // ---------------- Memory pressure & Policy tests ----------------

    #[test]
    fn under_memory_pressure_new_grants_get_no_memory() {
        let mut h = Harness::new(SchedMode::Fifo, 8, 0, 4000);
        h.add_task(1, PriorityClass::Gate, rigid(1, 500), 10, "");
        assert!(h.running(1));
        h.state.world.machine.mem_pressure = true;
        h.add_task(2, PriorityClass::Gate, rigid(1, 500), 10, "");
        h.add_task(3, PriorityClass::Gate, rigid(1, 0), 10, "");
        assert!(!h.running(2));
        h.end_task(2, true);
        assert!(h.running(3));
    }

    #[test]
    fn easy_backfills_only_tasks_that_end_before_the_head_reservation() {
        let mut h = Harness::new(SchedMode::Easy, 5, 0, 10_000);
        h.add_task(1, PriorityClass::Gate, rigid(3, 0), 10, "");
        h.add_task(2, PriorityClass::Gate, rigid(5, 0), 30, "");
        h.add_task(3, PriorityClass::Gate, rigid(1, 0), 5, "");
        h.add_task(4, PriorityClass::Gate, rigid(1, 0), 20, "");
        h.add_task(5, PriorityClass::Gate, rigid(1, 0), 0, "");
        assert!(!h.running(2) && h.running(3) && !h.running(4) && !h.running(5));
    }

    #[test]
    fn easy_lets_any_task_use_what_the_head_will_not_need() {
        let mut h = Harness::new(SchedMode::Easy, 6, 0, 10_000);
        h.add_task(1, PriorityClass::Gate, rigid(4, 0), 10, "");
        h.add_task(2, PriorityClass::Gate, rigid(3, 0), 30, "");
        h.add_task(3, PriorityClass::Gate, rigid(2, 0), 0, "");
        assert!(!h.running(2) && h.running(3));
    }

    #[test]
    fn easy_counts_memory_in_the_reservation() {
        let mut h = Harness::new(SchedMode::Easy, 8, 0, 1000);
        h.add_task(1, PriorityClass::Gate, rigid(1, 800), 10, "");
        h.add_task(2, PriorityClass::Gate, rigid(1, 500), 30, "");
        h.add_task(3, PriorityClass::Gate, rigid(1, 100), 0, "");
        h.add_task(4, PriorityClass::Gate, rigid(1, 200), 60, "");
        assert!(!h.running(2) && h.running(3) && !h.running(4));
    }

    #[test]
    fn easy_does_not_starve_a_whole_machine_task_under_a_stream_of_small_ones() {
        let mut h = Harness::new(SchedMode::Easy, 4, 0, 10_000);
        h.add_task(1, PriorityClass::Gate, rigid(1, 0), 3, "");
        h.add_task(2, PriorityClass::Gate, rigid(4, 0), 30, "");
        for id in 3..13 {
            h.add_task(id, PriorityClass::Gate, rigid(1, 0), 10, "");
        }
        assert!((2..13).all(|id| !h.running(id)));
        h.end_task(1, true);
        assert!(h.running(2) && (3..13).all(|id| !h.running(id)));
    }

    #[test]
    fn easy_respects_priority_classes() {
        let mut h = Harness::new(SchedMode::Easy, 4, 0, 10_000);
        // Submit in same batch so interactive wins over background!
        h.step(WireKind::ConnOpened {
            conn: ConnId(1),
            peer: None,
        });
        h.step(WireKind::ConnOpened {
            conn: ConnId(2),
            peer: None,
        });
        h.batch_id += 1;
        let b = vec![
            WirePacket {
                seq: 3,
                batch_id: h.batch_id,
                mono_ms: 0,
                wall_ms: h.wall_ms,
                kind: WireKind::Frame {
                    conn: ConnId(1),
                    frame: ClientFrame::Want(Box::new(WantFrame {
                        want: rigid(4, 0),
                        class: PriorityClass::Background,
                        est_ms: 30_000,
                        group: String::new(),
                        task: "bg".into(),
                        run: String::new(),
                        thread: None,
                        pid: None,
                        enforce: None,
                        hist_mb: None,
                        hist_cores: None,
                        hist_cap: None,
                        hist_peak_mc: None,
                        model: Vec::new(),
                        wait_updates: false,
                    })),
                },
            },
            WirePacket {
                seq: 4,
                batch_id: h.batch_id,
                mono_ms: 0,
                wall_ms: h.wall_ms,
                kind: WireKind::Frame {
                    conn: ConnId(2),
                    frame: ClientFrame::Want(Box::new(WantFrame {
                        want: rigid(2, 0),
                        class: PriorityClass::Interactive,
                        est_ms: 30_000,
                        group: String::new(),
                        task: "int".into(),
                        run: String::new(),
                        thread: None,
                        pid: None,
                        enforce: None,
                        hist_mb: None,
                        hist_cores: None,
                        hist_cap: None,
                        hist_peak_mc: None,
                        model: Vec::new(),
                        wait_updates: false,
                    })),
                },
            },
        ];
        engine::step_batch(&mut h.state, &b);
        assert!(h.running(2) && !h.running(1));
    }

    #[test]
    fn easy_clamps_an_oversized_request_so_it_can_run_alone() {
        let mut h = Harness::new(SchedMode::Easy, 8, 0, 1000);
        h.add_task(1, PriorityClass::Gate, rigid(64, 5000), 30, "");
        assert_eq!(h.task_grant(1), Some(pool::Grant { cpus: 8, mem: 1000 }));
    }

    #[test]
    fn fifo_clamps_minimums_and_interactive_reserve() {
        // Wider than pool waits until machine empty, then clamps to pool.
        let mut h = Harness::new(SchedMode::Fifo, 4, 0, 16_000);
        h.add_task(1, PriorityClass::Gate, rigid(1, 0), 30, "");
        h.add_task(
            2,
            PriorityClass::Gate,
            Want {
                cpu_min: 6,
                cpu_max: 8,
                mem_per_worker: 0,
                mem_fixed: 0,
            },
            30,
            "",
        );
        assert!(!h.running(2));
        h.end_task(1, true);
        assert_eq!(h.task_grant(2), Some(pool::Grant { cpus: 4, mem: 0 }));

        // Memory clamp to budget.
        let mut h = Harness::new(SchedMode::Fifo, 8, 0, 1000);
        h.add_task(
            1,
            PriorityClass::Gate,
            Want {
                cpu_min: 2,
                cpu_max: 4,
                mem_per_worker: 600,
                mem_fixed: 0,
            },
            30,
            "",
        );
        assert_eq!(h.task_grant(1), Some(pool::Grant { cpus: 2, mem: 1000 }));

        // Interactive reserve used before clamping.
        let mut h = Harness::new(SchedMode::Fifo, 8, 2, 16_000);
        h.add_task(
            1,
            PriorityClass::Interactive,
            Want {
                cpu_min: 9,
                cpu_max: 9,
                mem_per_worker: 100,
                mem_fixed: 0,
            },
            30,
            "",
        );
        assert_eq!(h.task_grant(1), Some(pool::Grant { cpus: 9, mem: 900 }));
        h.end_task(1, true);
        h.add_task(
            2,
            PriorityClass::Interactive,
            Want {
                cpu_min: 12,
                cpu_max: 12,
                mem_per_worker: 100,
                mem_fixed: 0,
            },
            30,
            "",
        );
        assert_eq!(
            h.task_grant(2),
            Some(pool::Grant {
                cpus: 10,
                mem: 1000
            })
        );
    }

    #[test]
    fn group_ordering_and_backfill_protect_oldest_run() {
        let mut h = Harness::new(SchedMode::Group, 8, 0, 10_000);
        h.add_task(1, PriorityClass::Gate, rigid(4, 0), 10, "A"); // TaskId(1)
        h.add_task(2, PriorityClass::Gate, rigid(8, 0), 60, "A"); // TaskId(2): A's big task
        for id in 3..7 {
            h.add_task(id, PriorityClass::Gate, rigid(1, 0), 30, "B"); // TaskId(3..7)
        }
        assert!((2..7).all(|id| !h.running(id)));
        h.end_task(1, true);
        assert!(h.running(2) && (3..7).all(|id| !h.running(id)));
    }

    #[test]
    fn under_sustained_outside_load_the_oldest_runs_big_task_starts_at_half_the_cores() {
        let mut h = Harness::new(SchedMode::Group, 14, 0, 16_000);
        h.state.world.config.feedback = true;
        for _ in 0..120 {
            h.feed_sample(20.0, 0.0, 0.0);
        }
        assert_eq!(h.state.world.pool_cpus, 7);
        h.add_task(1, PriorityClass::Gate, rigid(12, 0), 60, "A");
        for id in 2..5 {
            h.add_task(id, PriorityClass::Gate, rigid(2, 0), 30, "B");
        }
        assert_eq!(h.task_grant(1).map(|g| g.cpus), Some(7));
        assert!((2..5).all(|id| !h.running(id)));
        for _ in 0..300 {
            h.feed_sample(0.0, 0.0, 0.0);
        }
        assert_eq!(h.state.world.pool_cpus, 14);
        assert!((2..5).all(|id| h.running(id)));
    }

    #[test]
    fn the_snapshot_reports_outside_load_and_the_governed_share() {
        let mut h = Harness::new(SchedMode::Group, 14, 0, 16_000);
        h.state.world.config.feedback = true;
        for _ in 0..120 {
            h.feed_sample(14.0, 0.0, 3.0);
        }
        let snap = h.snapshot();
        assert_eq!(snap.pool, 7);
        assert!((snap.outside - 14.0).abs() < 0.5, "{}", snap.outside);
        assert!(
            (snap.competing() - 11.0).abs() < 0.5,
            "{}",
            snap.competing()
        );
        let b = snapshot::brief(&snap);
        assert!(
            b.contains("competing load 11 cores, governed share 7"),
            "{b}"
        );
    }

    #[test]
    fn the_snapshot_says_why_each_task_waits_and_when_the_head_is_reserved() {
        let mut h = Harness::new(SchedMode::Easy, 5, 0, 10_000);
        h.add_task(1, PriorityClass::Gate, rigid(3, 0), 10, "");
        h.add_task(2, PriorityClass::Gate, rigid(5, 0), 30, "");
        h.add_task(3, PriorityClass::Gate, rigid(1, 0), 5, "");
        h.add_task(4, PriorityClass::Gate, rigid(1, 0), 20, "");
        h.add_task(5, PriorityClass::Gate, rigid(1, 0), 0, "");
        let snap = h.snapshot();
        assert_eq!(snap.sched, "easy");
        assert_eq!((snap.nominal, snap.pool, snap.used), (5, 5, 4));
        let head = snap.head.clone().expect("a head");
        assert_eq!(head.id, 2);
        let r = head.reservation_in_s.expect("a reservation time");
        assert!((9.0..=10.5).contains(&r), "reservation in {r}");
        assert_eq!(why(&snap, 2).0, "cpu");
        assert_eq!(why(&snap, 4).0, "reservation");
        assert_eq!(why(&snap, 5).0, "reservation");
    }

    #[test]
    fn waits_caused_by_the_backstops_say_so() {
        let mut h = Harness::new(SchedMode::Easy, 4, 0, 10_000);
        h.add_task(1, PriorityClass::Gate, rigid(1, 0), 10, "");
        h.resize(2);
        h.add_task(2, PriorityClass::Gate, rigid(2, 0), 10, "");
        let snap = h.snapshot();
        assert_eq!((snap.nominal, snap.pool), (4, 2));
        assert_eq!(why(&snap, 2).0, "backstop");

        let mut h = Harness::new(SchedMode::Easy, 8, 0, 10_000);
        h.add_task(1, PriorityClass::Gate, rigid(1, 500), 10, "");
        h.state.world.machine.mem_pressure = true;
        h.add_task(2, PriorityClass::Gate, rigid(1, 500), 10, "");
        let snap = h.snapshot();
        assert!(snap.mem_backstop);
        let (b, w) = why(&snap, 2);
        assert_eq!(b, "backstop");
        assert!(w.contains("memory pressure"), "{w}");
    }

    #[test]
    fn a_task_is_expected_to_take_its_serial_time_plus_its_work_over_its_width() {
        let mut h = Harness::new(SchedMode::Group, 8, 0, 10_000);
        h.add_task(
            1,
            PriorityClass::Gate,
            Want {
                cpu_min: 2,
                cpu_max: 8,
                mem_per_worker: 100,
                mem_fixed: 0,
            },
            11,
            "A",
        );
        let t = h.state.world.tasks.get_mut(&TaskId(1)).unwrap();
        t.want.model = vec![(10_000, 8_000, f64::INFINITY)];
        assert_eq!(expected_ms(t, 8), Some(11_000));
        assert_eq!(expected_ms(t, 2), Some(14_000));
        t.want.hist_cap = Some(5.0);
        assert_eq!(expected_ms(t, 8), Some(12_000));
        t.want.model = vec![(10_000, 8_000, 2.0)];
        t.want.hist_cap = None;
        assert_eq!(expected_ms(t, 8), Some(14_000));
    }

    #[test]
    fn the_machine_is_sampled_into_the_record_every_ten_seconds() {
        let mut h = Harness::new(SchedMode::Easy, 4, 0, 1000);
        let mut sample_ts = Vec::new();
        for t in [0u64, 5_000, 9_999, 10_000, 19_000, 20_500] {
            h.mono_ms = t;
            h.wall_ms = t;
            let op = h.state.world.alloc_op();
            h.state
                .world
                .pending_ops
                .insert(op, PendingOp::SampleMachine { roots: Vec::new() });
            h.state.world.last_sample_op = Some(op);
            let effs = h.step(WireKind::Sampled {
                op,
                sample: MachineSample {
                    dt_ms: 1000,
                    busy_mc: 0,
                    ours_mc: 0,
                    yielding_mc: 0,
                    per_root: Vec::new(),
                    fifo_free_hint: Vec::new(),
                    mem_avail_mb: 1000,
                    mem_pressure: false,
                    pressure_label: "normal".into(),
                    load1: 0.0,
                    psi_cpu_pct: None,
                    run_liveness: Vec::new(),
                },
            });
            for e in effs {
                if let Effect::Record { record } = e
                    && let EventRecord::Sample(sr) = record.as_ref()
                {
                    sample_ts.push(sr.t);
                }
            }
        }
        assert_eq!(sample_ts, [0, 10_000, 20_500]);
    }

    #[test]
    fn runs_are_recorded_when_they_start_and_when_they_finish() {
        let mut h = Harness::new(SchedMode::Easy, 8, 0, 4000);
        let effs1 = h.add_task(1, PriorityClass::Gate, rigid(1, 10), 1, "4242");
        assert!(effs1.iter().any(|e| matches!(
            e,
            Effect::Record { record } if matches!(record.as_ref(), EventRecord::RunStart(r) if r.group == "4242")
        )));
        h.end_task(1, true);
        // Report PID 4242 dead in sample liveness -> run finishes!
        h.advance_ms(1000);
        let op = h.state.world.alloc_op();
        h.state
            .world
            .pending_ops
            .insert(op, PendingOp::SampleMachine { roots: Vec::new() });
        h.state.world.last_sample_op = Some(op);
        let effs2 = h.step(WireKind::Sampled {
            op,
            sample: MachineSample {
                dt_ms: 1000,
                busy_mc: 0,
                ours_mc: 0,
                yielding_mc: 0,
                per_root: Vec::new(),
                fifo_free_hint: Vec::new(),
                mem_avail_mb: 4000,
                mem_pressure: false,
                pressure_label: "normal".into(),
                load1: 0.0,
                psi_cpu_pct: None,
                run_liveness: vec![(RunId("4242".into()), false)],
            },
        });
        assert!(effs2.iter().any(|e| matches!(
            e,
            Effect::Record { record } if matches!(record.as_ref(), EventRecord::RunFinish(r) if r.group == "4242" && r.tasks == 1)
        )));
    }

    #[test]
    fn an_idle_server_expires_after_its_idle_time_and_any_task_resets_it() {
        let mut h = Harness::new(SchedMode::Easy, 4, 0, 1000);
        h.state.world.config.idle_exit_s = 600;
        let eff0 = h.step(WireKind::Tick);
        assert!(!eff0.iter().any(|e| matches!(e, Effect::Leave { .. })));
        h.advance_ms(599_000);
        let eff1 = h.step(WireKind::Tick);
        assert!(!eff1.iter().any(|e| matches!(e, Effect::Leave { .. })));
        h.advance_ms(1_000);
        let eff2 = h.step(WireKind::Tick);
        assert!(eff2.iter().any(|e| matches!(e, Effect::Leave { .. })));
    }

    // ---------------- Signal & Wire Model tests ----------------

    static SIGNALS: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn a_signal_as_the_command_starts_is_passed_on() {
        let _one = SIGNALS.lock().unwrap_or_else(|e| e.into_inner());
        let t = Instant::now();
        let (rc, stopped) = supervise(
            {
                let mut c = Command::new("sleep");
                c.arg("30");
                c
            },
            |_| {},
            |line| {
                if line.starts_with("PGID ") {
                    unsafe { libc::raise(libc::SIGTERM) };
                }
            },
        );
        assert_eq!((rc, stopped), (128 + libc::SIGTERM, true));
        assert!(t.elapsed() < Duration::from_secs(20));
    }

    #[test]
    fn a_signal_after_the_command_exits_does_not_mark_it_stopped() {
        let _one = SIGNALS.lock().unwrap_or_else(|e| e.into_inner());
        let (rc, stopped) = supervise(
            Command::new("true"),
            |_| {},
            |line| {
                if line == "DONE" {
                    unsafe { libc::raise(libc::SIGTERM) };
                    thread::sleep(Duration::from_millis(200));
                }
            },
        );
        assert_eq!((rc, stopped), (0, false));
    }

    #[test]
    fn the_server_reads_the_model_the_wrapper_sends() {
        let run = |workers, dur_ms, cpu_ms, peak_mc| wrapper::history::Run {
            workers,
            mb: 100,
            killed: false,
            failed: false,
            dur_ms,
            cpu_ms,
            peak_mc,
        };
        let m = wrapper::history::model(&[
            run(8, 10_000, Some(40_000), Some(4000)),
            run(1, 3000, Some(2900), None),
            run(4, 7000, None, None),
        ]);
        assert_eq!(m.len(), 3);
        let line = format!("WANT 1 4 100 0{}", wrapper::model_key(&m));
        let v = line
            .split_whitespace()
            .find_map(|f| f.strip_prefix("model="));
        assert_eq!(parse_model(v.unwrap()), m);
    }

    #[test]
    fn a_model_line_is_read_strictly() {
        assert_eq!(
            parse_model("10:20:2.5,0:5:1"),
            vec![(10, 20, 2.5), (0, 5, 1.0)]
        );
        assert_eq!(parse_model("0:0:0:extra"), vec![]);
        assert_eq!(parse_model("1:2:3:extra"), vec![]);
        assert_eq!(parse_model("0:0:4"), vec![]);
        assert_eq!(parse_model("1:2:NaN,1:2:inf,x:1:1,"), vec![]);
        let max = u64::MAX;
        assert_eq!(
            parse_model(&format!("{max}:{max}:2")),
            vec![(max, max, 2.0)]
        );
    }

    // ---------------- Runtime Door / Leave tests ----------------

    fn door_dir(tag: &str) -> PathBuf {
        let d = PathBuf::from("/tmp").join(format!("nd-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn the_door_sees_a_client_whether_accepted_or_still_in_the_backlog() {
        let d = door_dir("sees");
        let door = Door::bind(&d.join("s")).unwrap();
        assert!(door.quiet());
        let c = UnixStream::connect(d.join("s")).unwrap();
        assert!(!door.quiet(), "a client in the backlog");
        let (stream, live) = door.accept().unwrap();
        assert!(!door.quiet(), "an accepted client");
        drop(live);
        assert!(door.quiet(), "its connection handled and closed");
        drop((c, stream));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn leaving_keeps_the_socket_for_a_late_client_and_otherwise_holds_off_new_servers() {
        let d = door_dir("leave");
        let sock = d.join("s");
        let door = Door::bind(&sock).unwrap();
        let starting = File::create(sock.with_extension("start")).unwrap();
        assert_eq!(
            unsafe { libc::flock(starting.as_raw_fd(), libc::LOCK_EX) },
            0
        );
        assert!(matches!(try_leave_atomic(&sock, &door), LeaveAttempt::Busy));
        let lock_free = || {
            let t = Instant::now();
            while unsafe {
                libc::flock(
                    File::create(sock.with_extension("start"))
                        .unwrap()
                        .as_raw_fd(),
                    libc::LOCK_EX | libc::LOCK_NB,
                )
            } != 0
            {
                assert!(t.elapsed() < Duration::from_secs(30));
                thread::sleep(Duration::from_millis(10));
            }
        };
        drop(starting);
        lock_free();
        let c = UnixStream::connect(&sock).unwrap();
        assert!(matches!(try_leave_atomic(&sock, &door), LeaveAttempt::Busy));
        assert!(UnixStream::connect(&sock).is_ok(), "the socket is back");
        let (a, la) = door.accept().unwrap();
        let (b, lb) = door.accept().unwrap();
        drop((c, a, b, la, lb));
        let t = Instant::now();
        let held = loop {
            if let LeaveAttempt::Left(held) = try_leave_atomic(&sock, &door) {
                break held;
            }
            assert!(t.elapsed() < Duration::from_secs(30));
            thread::sleep(Duration::from_millis(10));
        };
        assert!(!sock.exists(), "socket left behind");
        let other = File::create(sock.with_extension("start")).unwrap();
        assert_ne!(
            unsafe { libc::flock(other.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
            0,
            "the start lock is free while the server is still leaving"
        );
        drop(held);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn water_fill_matches_fair_shares() {
        let check = |pool: usize, leases: &[(PriorityClass, usize)]| -> Vec<usize> {
            let mut h = Harness::new(SchedMode::Fifo, pool, 0, 16_000);
            for (i, &(cls, want)) in leases.iter().enumerate() {
                h.add_lease((i + 1) as u64, cls, want);
            }
            let targets = crate::engine::schedule::compute_lease_targets(&h.state.world, &[]);
            (1..=leases.len())
                .map(|i| targets.get(&LeaseId(i as u64)).copied().unwrap_or(0))
                .collect()
        };
        assert_eq!(
            check(14, &[(PriorityClass::Gate, 14), (PriorityClass::Gate, 14)]),
            vec![7, 7]
        );
        assert_eq!(
            check(14, &[(PriorityClass::Gate, 2), (PriorityClass::Gate, 14)]),
            vec![2, 12]
        );
        assert_eq!(
            check(
                10,
                &[
                    (PriorityClass::Background, 10),
                    (PriorityClass::Interactive, 10),
                ]
            ),
            vec![2, 8]
        );
        let t = check(
            14,
            &[
                (PriorityClass::Gate, 14),
                (PriorityClass::Gate, 14),
                (PriorityClass::Gate, 14),
            ],
        );
        assert_eq!(t.iter().sum::<usize>(), 14);
    }

    // ---------------- #41 client unit tests ----------------

    #[test]
    fn a_grant_names_its_fifo_with_the_rest_of_the_line() {
        assert_eq!(
            parse_grant_line("GRANT 4 /tmp/my runtime dir/l1.fifo\n"),
            Some((4, "/tmp/my runtime dir/l1.fifo".into()))
        );
        assert_eq!(parse_grant_line("GRANT x /run/l1.fifo\n"), None);
        assert_eq!(parse_grant_line("GRANT 0 /run/l1.fifo\n"), None);
        assert_eq!(parse_grant_line("ERR bad request\n"), None);
    }

    #[test]
    fn a_jobserver_is_published_as_inherited_descriptors_and_as_its_fifo_when_it_can_be() {
        let normal = Path::new("/tmp/nicely-1/l1.fifo");
        assert_eq!(
            jobserver_flags(3, 4, normal),
            "-j --jobserver-fds=3,4 --jobserver-auth=fifo:/tmp/nicely-1/l1.fifo"
        );
        let spaced = Path::new("/tmp/my dir/l1.fifo");
        assert_eq!(
            jobserver_flags(3, 4, spaced),
            "-j --jobserver-fds=3,4 --jobserver-auth=3,4"
        );
    }

    #[test]
    fn a_token_fifo_that_cannot_be_filled_is_removed() {
        let p = std::env::temp_dir().join(format!("nicely-huge-fifo-{}.fifo", std::process::id()));
        let res = token_fifo(&p, 1 << 20);
        assert!(
            res.is_err(),
            "1 MiB of tokens must overflow nonblocking pipe"
        );
        assert!(!p.exists(), "unfillable fifo must be unlinked");
    }

    #[test]
    fn a_task_is_served_only_while_its_wrapper_is_an_ancestor() {
        // pid -> (ppid, pgid)
        let table: HashMap<i32, (i32, i32)> = [
            (1, (0, 1)),
            (10, (1, 10)),  // grandparent wrapper
            (20, (10, 20)), // parent / pgrp leader
            (30, (20, 20)), // caller inside tree
            (40, (1, 20)),  // double-forked orphan reparented to 1, still in pgrp 20
            (50, (1, 50)),  // unrelated process
            (99, (99, 99)), // cycle
        ]
        .into();
        assert!(is_served_by_parent(30, 20, &table));
        assert!(is_served_by_parent(30, 10, &table));
        assert!(is_served_by_parent(30, 1, &table));
        assert!(is_served_by_parent(40, 10, &table)); // via pgrp leader 20 whose ppid is 10
        assert!(!is_served_by_parent(30, 30, &table)); // self
        assert!(!is_served_by_parent(30, 50, &table)); // unrelated
        assert!(!is_served_by_parent(99, 10, &table)); // cycle terminates
        assert_eq!(parent_socket_pid(Path::new("/tmp/n42.sock")), Some(42));
        assert_eq!(parent_socket_pid(Path::new("/tmp/not-a-pid.sock")), None);
    }

    #[test]
    fn done_is_said_only_once_the_command_has_really_exited() {
        let _one = SIGNALS.lock().unwrap_or_else(|e| e.into_inner());
        let mut calls = 0;
        let mut saw_done = false;
        let (rc, stopped) = supervise_with_waiter(
            {
                let mut c = Command::new("sh");
                c.args(["-c", "sleep 0.05; exit 7"]);
                c
            },
            |_| {},
            |line| {
                if line == "DONE" {
                    saw_done = true;
                }
            },
            |_pid| {
                calls += 1;
                if calls == 1 {
                    Err(libc::EINTR) // retried
                } else {
                    Err(libc::EINVAL) // falls back to child.wait() before DONE
                }
            },
        );
        assert_eq!(calls, 2);
        assert!(saw_done);
        assert_eq!((rc, stopped), (7, false));
    }

    #[test]
    fn a_cancelled_commands_group_is_signalled_before_its_leader_is_reaped() {
        let _one = SIGNALS.lock().unwrap_or_else(|e| e.into_inner());
        let flag = std::env::temp_dir().join(format!("nicely-cancel-{}", std::process::id()));
        let _ = std::fs::remove_file(&flag);
        // Leader spawns a background sleeper in the same pgrp, touches flag, then sleeps until SIGKILL.
        let script = format!("sleep 30 & touch {}; sleep 30", flag.display());
        let flag_for_thread = flag.clone();
        let leader_pid = Arc::new(AtomicI32::new(0));
        let leader_pid_spawn = leader_pid.clone();
        let mut alive_at_done = false;
        let (rc, stopped) = supervise(
            {
                let mut c = Command::new("sh");
                c.args(["-c", &script]);
                c
            },
            |pgid| {
                leader_pid_spawn.store(pgid, Ordering::Relaxed);
                let f = flag_for_thread.clone();
                thread::spawn(move || {
                    let t = Instant::now();
                    while !f.exists() && t.elapsed() < Duration::from_secs(10) {
                        thread::sleep(Duration::from_millis(10));
                    }
                    unsafe { libc::kill(pgid, libc::SIGKILL) };
                });
            },
            |line| {
                let lp = leader_pid.load(Ordering::Relaxed);
                if line == "DONE" && lp > 0 {
                    // Leader must still exist as an unreaped zombie when DONE is sent!
                    alive_at_done = unsafe { libc::kill(lp, 0) } == 0;
                }
            },
        );
        let _ = std::fs::remove_file(&flag);
        assert_eq!(rc, 128 + libc::SIGKILL);
        assert!(stopped);
        assert!(
            alive_at_done,
            "leader must still be unreaped zombie at DONE"
        );
    }
}
