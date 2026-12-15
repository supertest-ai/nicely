//! nicely: a per-user CPU and memory governor for parallel tasks.
//!
//! `nicely serve` runs a pure-step, event-sourced server engine (`src/engine/`) inside a thin
//! imperative runtime (`src/runtime/`). Leaf tasks (`nicely --cpus A..B ... -- CMD`) and
//! jobserver leases (`nicely run -n N ... -- CMD`) share one unified scheduling queue and one
//! conserved millicore pool. See `docs/adr/0001-pure-step-engine.md`.
//!
//! The per-user config file supplies governing and autostart defaults.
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
mod machine;
mod pool;
mod probe;
mod report;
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
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, exit};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;

use crate::engine::types::{EngineConfig, SchedMode};
use crate::pool::ChargeRule;
use crate::runtime::ServeError;

/// (physical, available now) memory in MB.
#[allow(deprecated)]
pub(crate) fn mem_mb() -> (usize, usize) {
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
pub(crate) fn proc_table() -> HashMap<i32, (i32, f64, u64, i32)> {
    let table = runtime::sampler::full_proc_table();
    runtime::sampler::process_usage(&table)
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

pub(crate) use engine::wire::dec_wire as dec;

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

/// Memory (KB) and CPU time (s) of a task: the `ppid` tree under `root`, plus anything still in
/// its process group when `own_pgrp` is true (so a descendant reparented away from the tree is
/// still counted). When `own_pgrp` is false (Case 4: CMD shares the caller's foreground process
/// group), walks only the `ppid` tree rooted at `root` so siblings in the caller's group are
/// never sampled or killed.
pub(crate) fn task_usage(root: i32, own_pgrp: bool) -> (u64, f64, Vec<i32>) {
    let table = proc_table();
    let mut kids: HashMap<i32, Vec<i32>> = HashMap::new();
    for (&pid, &(ppid, ..)) in &table {
        kids.entry(ppid).or_default().push(pid);
    }
    let mut seen = HashSet::new();
    let mut stack: Vec<i32> = if own_pgrp {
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

/// Where a client finds the server's record: per-user `state_dir()`; in system mode the FHS
/// `/var/lib/nicely` (`StateDirectory=nicely`), never XDG. `$STATE_DIRECTORY` is the service's own,
/// so a client never reads it: in another unit it names that unit's directory.
pub(crate) fn record_dir() -> PathBuf {
    if config::system().is_none() {
        return state_dir();
    }
    PathBuf::from("/var/lib/nicely")
}

/// Where `nicely serve` keeps its persistent state (event record, replay input log): in system
/// mode its unit's `$STATE_DIRECTORY`, else `record_dir()`.
fn server_state_dir() -> PathBuf {
    config::system()
        .and_then(|_| systemd_dir("STATE_DIRECTORY"))
        .unwrap_or_else(record_dir)
}

/// A directory systemd.exec(5) passes in `$var`: a colon-separated list, one entry per directory
/// the unit names. Ours is the one named `nicely`, else the first.
fn systemd_dir(var: &str) -> Option<PathBuf> {
    let list = std::env::var_os(var)?;
    let dirs: Vec<PathBuf> = std::env::split_paths(&list)
        .filter(|p| p.is_absolute())
        .collect();
    let ours = dirs
        .iter()
        .position(|p| p.file_name() == Some("nicely".as_ref()));
    dirs.into_iter().nth(ours.unwrap_or(0))
}

/// The server's socket: the system config's, else NICELY_SOCK, else the per-user default.
pub(crate) fn sock_path() -> PathBuf {
    config::system().map_or_else(
        || {
            std::env::var_os("NICELY_SOCK")
                .map_or_else(|| runtime_dir().join("nicely.sock"), PathBuf::from)
        },
        |sys| sys.socket.clone(),
    )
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

/// Parses a lease's `GRANT <tokens>`.
pub(crate) fn parse_grant_line(line: &str) -> Option<usize> {
    let g = line
        .trim_end_matches(['\r', '\n'])
        .strip_prefix("GRANT ")?
        .parse::<usize>()
        .ok()?;
    (g > 0).then_some(g)
}

/// Sends `REQ` with the descriptor of `fifo`, which this client made, and blocks until `GRANT`
/// (ADR 0002 §4). Returns the tokens granted, or the server's refusal.
fn request(s: &UnixStream, n: usize, class: &str, fifo: &File) -> Result<usize, String> {
    let req = format!("REQ {n} {class} proto={}\n", identity::PROTOCOL);
    fdpass::send_with_fd(s, req.as_bytes(), std::os::fd::AsFd::as_fd(fifo))
        .map_err(|e| e.to_string())?;
    let mut line = String::new();
    BufReader::new(s)
        .read_line(&mut line)
        .map_err(|e| e.to_string())?;
    parse_grant_line(&line).ok_or_else(|| line.trim().to_string())
}

/// This user's private runtime directory (`0700`), made if missing: no other user's process may
/// reach what is in it (in system mode no server of ours makes it so).
pub(crate) fn private_runtime_dir() -> io::Result<PathBuf> {
    let dir = runtime_dir();
    std::fs::create_dir_all(&dir)?;
    std::fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
    Ok(dir)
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

/// Removes the FIFOs (`r<pid>.fifo`) of `nicely run`s in `dir` that are gone: no run holds the
/// FIFO's lock, and nothing has it open to read (an older run, which takes no lock, or a make the
/// run left running, could still use it), with every lock file no one holds.
fn sweep_run_fifos(dir: &Path) {
    let fifos: std::collections::BTreeSet<String> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .filter_map(|n| n.strip_suffix(".lock").map(str::to_string).or(Some(n)))
        .filter(|n| {
            n.strip_prefix('r')
                .and_then(|n| n.strip_suffix(".fifo"))
                .is_some_and(|pid| !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()))
        })
        .collect();
    for name in fifos {
        let fifo = dir.join(name);
        let Ok(Some(_lock)) =
            wrapper::slice::LifetimeLock::try_take(&wrapper::slice::lock_for(&fifo))
        else {
            continue;
        };
        let unread = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo)
            .is_err_and(|e| e.raw_os_error() == Some(libc::ENXIO));
        if unread {
            let _ = std::fs::remove_file(&fifo);
        }
    }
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
    // The hand-off markers are for this process alone, not for the command. (No threads yet.)
    let handed = std::env::var_os("NICELY_HANDOFF").map(|v| v.to_string_lossy().into_owned());
    unsafe {
        std::env::remove_var("NICELY_HANDOFF");
        crate::supervise::take_handoff_no_job_control();
    }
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
        // Neither the command nor a binary this request is handed to sees it. (No threads yet.)
        unsafe {
            std::env::remove_var("NICELY_PARENT");
            std::env::remove_var("NICELY_PARENT_START");
        }
    }

    // The running server's own binary takes every request it serves (ADR 0002 §12).
    if let Some(id) = wrapper::server_to_hand_to(&sock_path(), handed.as_deref()) {
        return wrapper::exec_server_binary_for_run(&id);
    }

    let t0 = Instant::now();
    let s = connect();
    // The lease's FIFO is ours, in our own runtime directory: the server gets only its
    // descriptor, and we unlink it (ADR 0002 §4). Its lock, held until then, tells the next run's
    // sweep that it is in use; a run killed while it waits leaves both, for that sweep.
    let made = private_runtime_dir().and_then(|dir| {
        sweep_run_fifos(&dir);
        let path = dir.join(format!("r{}.fifo", std::process::id()));
        let lock = wrapper::slice::LifetimeLock::take(&wrapper::slice::lock_for(&path))?;
        token_fifo(&path, 0).map(|f| (path, f, lock))
    });
    let (fifo_path, fifo, _lock) = match made {
        Ok(made) => made,
        Err(e) => {
            eprintln!("nicely: cannot create jobserver fifo: {e}");
            return 70;
        }
    };
    let _unlink = UnlinkOnDrop(fifo_path.clone());
    let granted = match request(&s, n, class, &fifo) {
        Ok(granted) => granted,
        Err(refusal) => {
            eprintln!("nicely: server refused: {refusal}");
            return 70;
        }
    };
    // The server holds its own copy of the descriptor.
    drop(fifo);
    if std::env::var_os("NICELY_VERBOSE").is_some() {
        eprintln!(
            "nicely: granted {granted}/{n} ({class}) after {:?}: {}",
            t0.elapsed(),
            fifo_path.display()
        );
    }
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]).env("NICELY_GRANTED", granted.to_string());
    let _fds = match attach_jobserver(&mut c, &fifo_path) {
        Ok(fds) => fds,
        Err(e) => {
            eprintln!("nicely: cannot open jobserver fifo: {e}");
            return 70;
        }
    };
    let rc = supervise(
        c,
        |_, _| {},
        |line| {
            let _ = writeln!(&s, "{line}");
        },
    )
    // CMD that can't start still unlinks the FIFO, on return.
    .map_or(127, |outcome| outcome.rc);
    drop(_fds);
    rc
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() as f64 - 1.0) * p).round() as usize]
}

fn usage() -> ! {
    eprintln!(
        "usage: nicely serve [--pool N] [--reserve R] [--feedback|--no-feedback] [--queue-aware-growth] [--baseline B] [--mem-budget MB] [--sched fifo|easy|group] [--charge-rule whole|peak] [--idle-exit SECS] [--alone-grace SECS] [--status-http ADDR] [--supervised]\n       nicely [--cpus N|A..B|A..|A..all] [--off-cpus N] [--mem-per-worker SIZE] [--mem SIZE] [--container-mem SIZE] [--container-mem-per-worker SIZE] [--class C] [--key K] [--unmeasured] -- CMD... ({{cpus}} {{workers}} {{mem}})\n       nicely ensure\n       nicely top [--once [WxH]]\n       nicely status [--json|--brief]\n       nicely sample [SECS]\n       nicely cpu ROOT_PID...\n       nicely run [-n N] [--class interactive|gate|background] -- CMD...\n       nicely replay PATH [--events] [--charge-rule whole|peak]\n       nicely report [PATH...] [--since ISO] [--until ISO] [--host LABEL] [--json|--csv]\n       nicely bench --key K [--widths 1,2,4,8|auto] [--repeat N] [--knee-eff 0.5] [--target-cpus N] [--mem SIZE] [--mem-per-worker SIZE] [--class interactive|gate|background] -- CMD... ({{cpus}})\n       nicely agent install codex|claude\n       nicely agent print"
    );
    exit(64)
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
                ["install", "codex"] => agent::install(agent::Harness::Codex),
                ["install", "claude"] => agent::install(agent::Harness::Claude),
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
            let (ceiling, ceiling_limit_mb, avail_mb) =
                if let Some(limit_mb) = runtime::sampler::fixed_mem_ceiling() {
                    (None, Some(limit_mb), host_avail_mb.min(limit_mb))
                } else {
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
                };
            let container_vm = runtime::sampler::ContainerVmProbe::configured();
            let mem_budget = engine::types::default_mem_budget_mb(
                phys_mb,
                ceiling_limit_mb,
                options.mem_budget.map(|n| n as usize),
            );
            let mut cfg = EngineConfig::new(pool, mem_budget);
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
            if !cfg.feedback && options.baseline.is_some() {
                eprintln!("nicely serve: --baseline requires feedback (remove --no-feedback)");
                exit(64);
            }
            cfg.queue_aware_growth = options.queue_aware_growth;
            cfg.baseline = options.baseline.unwrap_or(0.0);
            if !cfg.baseline.is_finite() {
                eprintln!("nicely serve: --baseline must be finite");
                exit(64);
            }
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
            cfg.alone_grace_s = match options.alone_grace {
                Some(s) => s,
                None => match config::alone_grace_s() {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("nicely serve: {e}");
                        exit(64);
                    }
                },
            };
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
            // System mode: the socket's directory, shared with the group. The server makes no
            // FIFO there: each `nicely run` makes its own (ADR 0002 §4).
            let system = config::system().is_some();
            let sock = sock_path();
            let run_dir = system
                .then(|| sock.parent().map(Path::to_path_buf))
                .flatten()
                .unwrap_or_else(runtime_dir);
            let serve = |cfg| {
                runtime::serve(
                    cfg,
                    sock.clone(),
                    run_dir.clone(),
                    system,
                    server_state_dir(),
                    log_path.clone(),
                    options.status_http,
                    ceiling.clone(),
                    container_vm.clone(),
                    daemon_cgroups.clone(),
                )
            };
            let mut served = serve(cfg.clone());
            // A supervised server replaces one a wrapper or `nicely ensure` started, once it's idle.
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
        Some("replay") => {
            let Some(path) = args.get(1) else {
                usage();
            };
            if args[2..].iter().any(|arg| arg == "--") {
                usage();
            }
            let options =
                cli::ReplayOptions::try_parse_from(&args[2..]).unwrap_or_else(|_| usage());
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
        }
        Some("run") => {
            let machine_cpus = machine::from_env().ok().flatten().map_or(nproc, |m| m.cpus);
            if let Err((flag, first, second)) =
                cli::check_duplicate_flags::<cli::RunOptions>(&args[1..], &["--class"])
            {
                eprintln!("nicely run: {flag} given more than once ({first:?} and {second:?})");
                exit(64);
            }
            let options = cli::RunOptions::try_parse_from(&args[1..]).unwrap_or_else(|_| usage());
            let n = options.n.unwrap_or(machine_cpus);
            if class(&options.class).is_none() || n == 0 {
                usage();
            }
            exit(run(n, &options.class, machine_cpus, &options.command))
        }
        // The server's own binary reads its state: it speaks that server's protocol.
        // For `top`, stay in the newer binary when the server speaks the same protocol so UI
        // improvements work even while an older server is still busy. With `--once`, never hand
        // off to another binary (older binaries don't know `--once`): stay when the protocol
        // matches and fail clearly on a protocol mismatch.
        Some("status")
            if std::env::var_os("NICELY_HANDOFF").is_none()
                && let Some(id) = wrapper::other_server(&sock_path()) =>
        {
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
            if std::env::var_os("NICELY_HANDOFF").is_none()
                && let Some(id) = wrapper::other_server(&sock_path())
            {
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
        // For a supervisor: never hands off, whatever serves the socket, and whether or not
        // this user governs; a server must be there for the status endpoint either way.
        Some("ensure") if args.len() == 1 => exit(wrapper::ensure(&sock_path())),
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
        Some("bench") => exit(bench::main(&args[1..], nproc)),
        Some("report") => exit(report::main(&args[1..])),
        _ => usage(),
    }
}

#[cfg(test)]
#[path = "main_tests.rs"]
pub(crate) mod tests;
