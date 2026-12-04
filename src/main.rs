//! nicely: a per-user CPU and memory governor for parallel tasks. `nicely run` is the older
//! jobserver mode:
//!
//! `nicely serve` owns a pool of tokens (default: core count). `nicely run -n N --class C -- cmd`
//! asks for up to N tokens and runs `cmd` with
//! `MAKEFLAGS=-j --jobserver-fds=R,W --jobserver-auth=fifo:PATH` (see `jobserver_flags`), where PATH
//! is a private fifo holding the lease's tokens minus the implicit one. The server rebalances
//! leases every tick by weight (interactive 4, gate 2, background 1): it tops up leases below their
//! share from free pool tokens and takes back only *free* tokens (never kills) from leases above it.
//! Waiting leases and tasks share one queue, admitted in turn: class, then arrival (under
//! `--sched group` a lease is a run of its own, arriving when it asked). A lease ahead of the task
//! head takes what is free. Behind a head reserved under `--sched easy|group`, a lease (no known
//! end), credit included, takes only what the head leaves at its reservation to a run of its age
//! (`Room`), less what earlier leases took, so it never delays or narrows the head. Each pass takes
//! back tokens from leases over their share before the queue, and running leases grow toward
//! their share after it, into the same room. A request from inside running work (a running task
//! or lease, found by process ancestry) is one that work waits on: it never waits behind the
//! queue, and is admitted first, as v0.4.1 admitted every lease (`Lease::nested`).
//! When the client's socket closes the server reclaims every token the lease had, deletes the fifo,
//! and, if the client did not say DONE (crash, kill -9), SIGTERMs the command's process group.
//! Inside a governed task (NICELY_PARENT) `nicely run` sends no request: it runs `cmd` with a
//! private fifo of up to N tokens, never more than the task's grant (NICELY_CPUS, else the available
//! CPUs), because the task's grant and history already cover its process tree. The command stays
//! in the task's process group, so the task's teardown reaches it, and the task removes the fifo
//! when it ends.
//!
//! Priority reserve (`--reserve R`): an implicit token can't be taken back, so an interactive lease
//! arriving at a full pool would wait for a whole lease to end. Instead it is admitted at once with
//! its implicit token on credit, as long as the pool is overcommitted by fewer than R tokens; the
//! debt is repaid from the next tokens other leases release (they are over their share by then).
//!
//! Feedback (`--feedback`): every second the server measures busy cores machine-wide and subtracts the
//! cores its leases' process trees used; what is left (minus `--baseline`) is ungoverned demand. Median of
//! the last 5 s, then smoothed over ~10 s, it sets the pool's effective size, nominal - ambient, changed only
//! when at least BAND away for a dwell (5 s to shrink; BAND + 1 and 15 s to grow). Shrinking takes back only free
//! tokens; tokens over the new size are debt until released. Outside load is one more tenant: the pool never
//! shrinks below an equal share of the machine (nominal / TENANTS), so governed work keeps progressing however
//! much the outside wants, and gets everything it can use when the outside is quiet. Only CPU is shared this
//! way: the memory budget never bends (memory is what fails; CPU contention only slows).
//!
//! Task grants (`nicely --cpus A..B [--mem-per-worker M] [--mem F] -- cmd {cpus}`, see wrapper.rs): a
//! leaf task asks for CPUs and memory and blocks until at least its minimum fits; the grant comes out
//! of the same pool as the jobserver leases (`free`), memory out of `--mem-budget`. Waiting tasks are
//! admitted in priority order (interactive > gate > background), then arrival; an interactive task
//! may start on credit within the reserve. Closing the socket returns the grant (and, unless the
//! client said DONE, SIGTERMs the task's process group).
mod events;
mod identity;
mod machine;
mod pool;
#[cfg(test)]
mod sim;
mod snapshot;
mod top;
mod wrapper;

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::PathBuf;
use std::process::{Command, exit};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TICK: Duration = Duration::from_millis(20);
const SHRINK_DWELL: u32 = 5;
/// Tenants sharing the CPUs under outside load: the governed work (ordered among itself by the
/// queue) and everything else on the machine.
const TENANTS: usize = 2;
const GROW_DWELL: u32 = 15;
const BAND: usize = 2;
/// 1 - exp(-1/10): a 10 s time constant at one sample a second, like PSI's avg10.
const EMA_ALPHA: f64 = 0.095;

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

/// Pool-size controller fed one ambient-demand sample (busy cores not used by our leases) a second.
struct Ctl {
    nominal: usize,
    floor: usize,
    baseline: f64,
    /// The last 5 raw samples: their median feeds the average, so 1-2 s bursts don't count.
    recent: std::collections::VecDeque<f64>,
    ambient: f64,
    dir: i8,
    dwell: u32,
}

impl Ctl {
    fn new(nominal: usize, baseline: f64) -> Self {
        Ctl {
            nominal,
            floor: (nominal / TENANTS).max(1),
            baseline,
            recent: [0.0; 5].into(), // start from idle
            ambient: 0.0,
            dir: 0,
            dwell: 0,
        }
    }

    fn target(&self) -> usize {
        (self.nominal as f64 - self.ambient)
            .round()
            .clamp(self.floor as f64, self.nominal as f64) as usize
    }

    /// Returns a new pool size once the smoothed target has stayed far enough from `pool` long enough.
    fn step(&mut self, ambient: f64, pool: usize) -> Option<usize> {
        self.recent.push_back((ambient - self.baseline).max(0.0));
        if self.recent.len() > 5 {
            self.recent.pop_front();
        }
        let mut w: Vec<f64> = self.recent.iter().copied().collect();
        w.sort_by(f64::total_cmp);
        self.ambient += EMA_ALPHA * (w[w.len() / 2] - self.ambient);
        let t = self.target();
        let dir: i8 = if t < pool && (pool - t >= BAND || t == self.floor) {
            -1
        } else if t > pool && (t - pool > BAND || t == self.nominal) {
            // One more token of margin to grow than to shrink: noise can't walk the pool back and forth.
            1
        } else {
            0
        };
        if dir != self.dir {
            self.dir = dir;
            self.dwell = 0;
        }
        if dir == 0 {
            return None;
        }
        self.dwell += 1;
        if self.dwell < if dir < 0 { SHRINK_DWELL } else { GROW_DWELL } {
            return None;
        }
        self.dwell = 0;
        Some(t)
    }
}

/// CPU seconds since boot: the whole machine's busy time, and per root its live process tree's CPU
/// time (each process's own plus that of the children it has reaped) and resident memory (KB).
struct CpuSample {
    busy: f64,
    trees: HashMap<i32, (f64, u64)>,
}

/// pid -> (ppid, own + reaped children CPU seconds, memory KB, process group), for this user's
/// processes.
#[allow(deprecated)] // libc's mach bindings point at the mach2 crate; not worth a dependency for 3 calls
pub(crate) fn proc_table() -> HashMap<i32, (i32, f64, u64, i32)> {
    let mut t = HashMap::new();
    #[cfg(target_os = "macos")]
    {
        let mut tb = libc::mach_timebase_info { numer: 0, denom: 0 };
        unsafe { libc::mach_timebase_info(&mut tb) };
        let tick = tb.numer as f64 / tb.denom as f64 / 1e9; // rusage times are mach ticks on arm64
        let mut pids = vec![0i32; 8192];
        let n =
            unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), (pids.len() * 4) as i32) };
        let bsz = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
        // Oldest first, so a parent is read before its children: one it reaps in between is then
        // missed (the wrapper's reaped count covers it) rather than counted twice.
        for &pid in pids[..n.max(0) as usize].iter().rev() {
            let mut bi: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
            let mut ru: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
            // Both fail for other users' processes, which can't be in our trees anyway.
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
                // phys_footprint: what the process costs in RAM, without shared clean pages.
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
            // Fields after the parenthesised command: state ppid ... utime(12) stime cutime cstime.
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

/// The first of `pid` and its ancestors (by `procs`, a `proc_table`) that `is` picks.
fn ancestor(
    procs: &HashMap<i32, (i32, f64, u64, i32)>,
    pid: i32,
    is: impl Fn(i32) -> bool,
) -> Option<i32> {
    let mut p = pid;
    // However deep: a chain without a loop is no longer than the table, so this ends on a loop.
    for _ in 0..=procs.len() {
        if is(p) {
            return Some(p);
        }
        p = procs.get(&p)?.0;
        if p <= 1 {
            return None;
        }
    }
    None
}

/// The pid of the process at the other end of a Unix socket: the one that connected.
fn peer_pid(s: &UnixStream) -> Option<i32> {
    let fd = s.as_raw_fd();
    #[cfg(target_os = "macos")]
    let pid = {
        let mut pid: libc::pid_t = 0;
        let mut len = std::mem::size_of::<libc::pid_t>() as libc::socklen_t;
        let (level, name) = (libc::SOL_LOCAL, libc::LOCAL_PEERPID);
        (unsafe { libc::getsockopt(fd, level, name, (&raw mut pid).cast(), &mut len) } == 0)
            .then_some(pid)
    };
    #[cfg(target_os = "linux")]
    let pid = {
        let mut c: libc::ucred = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        let (level, name) = (libc::SOL_SOCKET, libc::SO_PEERCRED);
        (unsafe { libc::getsockopt(fd, level, name, (&raw mut c).cast(), &mut len) } == 0)
            .then_some(c.pid)
    };
    pid.filter(|&p| p > 0)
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

/// load1, and the machine's memory pressure in words (macOS: the kernel's level; Linux: PSI).
fn load_and_pressure() -> (f64, String) {
    let mut l = [0f64; 3];
    unsafe { libc::getloadavg(l.as_mut_ptr(), 3) };
    if machine::fixed().is_some() {
        return (l[0], "normal".into());
    }
    #[cfg(target_os = "macos")]
    let p = {
        let (mut v, mut n) = (0i32, std::mem::size_of::<i32>());
        let name = c"kern.memorystatus_vm_pressure_level";
        unsafe {
            libc::sysctlbyname(
                name.as_ptr(),
                (&raw mut v).cast(),
                &mut n,
                std::ptr::null_mut(),
                0,
            )
        };
        match v {
            1 => "normal",
            2 => "warn",
            4 => "critical",
            _ => "unknown",
        }
        .to_string()
    };
    #[cfg(target_os = "linux")]
    let p = std::fs::read_to_string("/proc/pressure/memory")
        .ok()
        .and_then(|s| {
            let v = s
                .split_whitespace()
                .find_map(|f| f.strip_prefix("avg10="))?;
            Some(format!("psi {v}%"))
        })
        .unwrap_or_else(|| "unknown".into());
    (l[0], p)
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
        // user nice system idle iowait irq softirq steal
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
    let mut seen = std::collections::HashSet::new();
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

/// Is the machine short of memory? macOS: the kernel's pressure level is critical (4). Warn (2) is
/// routine on a laptop that compresses memory: a busy laptop sat in warn through a whole toy run with 5 GB
/// available, and throttling on it queued tasks for up to 4 minutes. Linux: PSI memory `some avg10`
/// at 20% or more (time actually stalled on memory).
#[allow(deprecated)]
fn mem_pressure() -> bool {
    // A test's fixed machine is never short of memory: the host's pressure isn't the machine's.
    if machine::fixed().is_some() {
        return false;
    }
    #[cfg(target_os = "macos")]
    {
        let mut level: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>();
        let rc = unsafe {
            libc::sysctlbyname(
                c"kern.memorystatus_vm_pressure_level".as_ptr(),
                (&raw mut level).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        rc == 0 && level >= 4
    }
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string("/proc/pressure/memory")
            .ok()
            .and_then(|s| {
                s.lines()
                    .next()?
                    .split_whitespace()
                    .find_map(|kv| kv.strip_prefix("avg10=")?.parse::<f64>().ok())
            })
            .is_some_and(|v| v >= 20.0)
    }
}

fn cpu_sample(roots: &[i32]) -> CpuSample {
    let table = proc_table();
    let mut kids: HashMap<i32, Vec<i32>> = HashMap::new();
    for (&pid, &(ppid, ..)) in &table {
        kids.entry(ppid).or_default().push(pid);
    }
    let trees = roots
        .iter()
        .map(|&root| {
            let (mut cpu, mut kb, mut stack) = (0.0, 0, vec![root]);
            while let Some(p) = stack.pop() {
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

/// A run named by a pid whose process is gone (its `moon` exited).
fn pid_gone(group: &str) -> bool {
    group.parse::<i32>().is_ok_and(|p| {
        p > 0
            && unsafe { libc::kill(p, 0) } != 0
            && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    })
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

// ---------------------------------------------------------------- server

enum Ev {
    Req {
        id: u64,
        want: usize,
        class: String,
        stream: UnixStream,
    },
    Pgid {
        id: u64,
        pgid: i32,
    },
    Done {
        id: u64,
    },
    /// A nested task's record, from the wrapper that scheduled it (or relayed from deeper down).
    Nested {
        record: serde_json::Value,
    },
    Gone {
        id: u64,
    },
    Status {
        stream: UnixStream,
    },
    /// A taker thread read a token released in a lease's fifo.
    Taken {
        id: u64,
    },
    /// Once a second: measure CPU and feed the pool-size controller.
    Tick,
    Want {
        id: u64,
        want: pool::Want,
        class: String,
        est_ms: u64,
        group: String,
        info: Box<TaskInfo>,
        stream: UnixStream,
    },
    /// The wrapper killed its task past the memory cap.
    Oom {
        id: u64,
        grant_mb: usize,
        cap_mb: usize,
        peak_mb: u64,
    },
    Watch {
        stream: UnixStream,
    },
    /// Exit now if nothing is granted or waiting (a newer client replacing this server).
    ShutdownIfIdle {
        stream: UnixStream,
    },
    /// The wrapper's measure of its task tree's user + system CPU time (ms).
    Cpu {
        id: u64,
        ms: u64,
    },
    /// The wrapper's command exited: its exit code and measured peak (MB).
    Exit {
        id: u64,
        rc: i32,
        peak_mb: u64,
    },
}

/// A leaf task's CPU + memory grant, held until its connection closes.
struct Task {
    /// The wrapper's pid, from its socket: an older `nicely run` inside the task descends from it.
    client: Option<i32>,
    want: pool::Want,
    rank: u8,
    class: String,
    grant: Option<pool::Grant>,
    stream: UnixStream,
    pgid: Option<i32>,
    done: bool,
    peak_kb: u64,
    /// Its process tree's CPU time so far (ms), sampled each tick while it runs.
    cpu_ms: Option<u64>,
    seq: u64,
    asked: Instant,
    /// Expected run time from the task's history (0 = unknown), and when it started.
    est_ms: u64,
    started: Option<Instant>,
    /// The run this task belongs to (NICELY_GROUP; "" = a group of its own).
    group: String,
    info: TaskInfo,
    /// Waiting: why (cpu | mem | reservation | backstop | priority) and in words.
    blocked: Option<(&'static str, String)>,
    /// For the event record: wait by reason, start, the wrapper's exit and peak.
    rec: events::TaskRecord,
}

/// A run: its arrival order, when it last had a task, what its first request called it, and how
/// many of its tasks have finished.
struct Group {
    arrival: u64,
    last_seen: Instant,
    label: String,
    class: String,
    thread: Option<String>,
    done: usize,
    /// Epoch ms of its first request and of its last task's end, and whether its finish is recorded.
    start_ms: u64,
    last_ms: u64,
    finished: bool,
}

/// What a request says about itself, for people: labels, pid, enforcement, history.
#[derive(Default, Clone, Debug)]
struct TaskInfo {
    task: String,
    run: String,
    thread: Option<String>,
    pid: Option<i32>,
    enforce: Option<String>,
    hist_mb: Option<usize>,
    /// The history's average cores (the most a recent run used, plus a quarter).
    hist_cores: Option<f64>,
    /// The most cores it may use at once, from its history (None: no limit known).
    hist_cap: Option<f64>,
    /// Its history's model, per run: serial ms, parallel work in CPU-ms, and the cores that work
    /// was spread over (`history::model`).
    model: Vec<(u64, u64, f64)>,
    /// The wrapper wants WAIT lines while it waits (position, reason, expected start).
    wait: bool,
}

struct Lease {
    rank: u8,
    weight: u32,
    class: String,
    want: usize,
    /// Tokens this lease has, counting its implicit one: 1 + bytes written - bytes taken back.
    granted: usize,
    target: usize,
    /// Read+write, nonblocking: keeps the fifo's bytes alive and lets us take free tokens back.
    fifo: Option<File>,
    /// Read-only, nonblocking: FIONREAD on macOS answers for the write side on an O_RDWR fd.
    probe: Option<File>,
    path: PathBuf,
    stream: UnixStream,
    pgid: Option<i32>,
    done: bool,
    seq: u64,
    asked: Instant,
    /// A thread is blocked reading this fifo, queued for the next released token.
    taker: bool,
    /// Its requester descends from running work, a running task or lease (see `request`), which
    /// waits on it. So it never waits behind the queue: it is admitted before the queue, with at
    /// least one token, as v0.4.1 admitted every lease (beside the tasks, from the pool less what
    /// other leases hold), and charged like any other.
    nested: bool,
    /// The requester's pid, from its socket: a request from below it, while it runs, is nested.
    client: Option<i32>,
}

impl Lease {
    fn active(&self) -> bool {
        self.fifo.is_some()
    }
    fn free_in_fifo(&self) -> usize {
        let Some(p) = &self.probe else { return 0 };
        let mut n: libc::c_int = 0;
        unsafe { libc::ioctl(p.as_raw_fd(), libc::FIONREAD, &mut n) };
        n.max(0) as usize
    }
}

struct Server {
    /// Effective size: the nominal size, or less while the feedback loop sees ungoverned demand.
    pool: usize,
    /// pool - tokens granted. Negative: overcommitted (interactive credit, or a shrink), repaid first.
    free: isize,
    reserve: usize,
    ctl: Ctl,
    feedback: bool,
    last_cpu: Option<(Instant, CpuSample)>,
    tasks: HashMap<u64, Task>,
    /// Memory pressure seen at the last tick: new grants get no memory meanwhile.
    mem_pressured: bool,
    /// EASY: a reservation for the queue's head and backfill, instead of FIFO admission.
    easy: bool,
    /// EASY, ordered by group (oldest run first), then longest expected task first.
    grouped: bool,
    /// Each group (run) seen recently.
    groups: HashMap<String, Group>,
    /// The task at the head of the queue and its reservation, from the last scheduling pass.
    /// The head waits for that grant (easy/group; None: its minimum, or it can't fit).
    head: Option<(u64, Option<Instant>, Option<pool::Grant>)>,
    /// What a reserved head leaves for leases, from this scheduling pass (None: no reserved head).
    lease_room: Option<Room>,
    mem_budget: usize,
    /// The memory the OS reports available, MB: the machine, read when scheduling. Tests fix it, so
    /// their verdicts never depend on the host they run on.
    os_avail_mb: fn() -> usize,
    /// Last tick: machine busy cores, our leases' cores, tokens in use, PSI.
    sample: (f64, f64, usize, Option<f64>),
    leases: HashMap<u64, Lease>,
    log: Option<File>,
    seq: u64,
    tx: Option<mpsc::Sender<Ev>>,
    /// WATCH clients: each has a writer thread behind a bounded queue.
    watchers: Vec<mpsc::SyncSender<String>>,
    /// The last 20 events, replayed to a new watcher.
    recent: std::collections::VecDeque<String>,
    /// Where the event record goes (None: not recorded), and when the machine was last sampled.
    events: Option<PathBuf>,
    last_sample_ms: Option<u64>,
    /// Exit after this long with nothing granted or waiting (None: never), idle since when.
    idle_exit: Option<Duration>,
    idle_since: Option<Instant>,
    /// The scheduler's clock: None reads the real one; a simulation sets virtual time.
    clock: Option<Instant>,
}

/// One placement of the head's start, for judging a task behind it: when the head starts there,
/// and the CPUs and MB left then by its minimum (`spare`) and by its widest (`unused`).
/// What a reserved head leaves at its reservation for a backfill that runs past it, less what
/// leases have taken since: a lease has no known end, so it may take no more, and never delays the
/// head. As for a task, a lease of the head's run or an older one (`run`: the head's class and run)
/// may take what the head's minimum leaves (`spare`), a younger one only what the head can't use
/// even at its widest (`unused`). A lease is a run of its own, arriving when it asked.
#[derive(Clone, Copy)]
struct Room {
    spare: usize,
    unused: usize,
    run: (u8, u64),
}

impl Room {
    fn new(guards: &[Guard], run: (u8, u64)) -> Room {
        let min = |f: fn(&Guard) -> usize| guards.iter().map(f).min().unwrap_or(0);
        Room {
            spare: min(|gd| gd.spare.0),
            unused: min(|gd| gd.unused.0),
            run,
        }
    }
}

/// A request waiting in the queue: a task, or a `nicely run` lease.
#[derive(Clone, Copy)]
enum Waiter {
    Task(u64),
    Lease(u64),
}

/// The tasks among these waiters, in order.
fn tasks_of(queue: &[Waiter]) -> impl Iterator<Item = u64> + '_ {
    queue.iter().filter_map(|w| match *w {
        Waiter::Task(id) => Some(id),
        Waiter::Lease(_) => None,
    })
}

struct Guard {
    shadow: Option<Instant>,
    spare: (usize, usize),
    unused: (usize, usize),
}

impl Server {
    fn new(pool: usize, reserve: usize) -> Self {
        Server {
            pool,
            free: pool as isize,
            reserve,
            ctl: Ctl::new(pool, 0.0),
            feedback: false,
            last_cpu: None,
            tasks: HashMap::new(),
            mem_pressured: false,
            easy: false,
            grouped: false,
            groups: HashMap::new(),
            head: None,
            lease_room: None,
            mem_budget: mem_mb().0 * 3 / 4,
            os_avail_mb: || mem_mb().1,
            sample: (0.0, 0.0, 0, None),
            leases: HashMap::new(),
            log: None,
            seq: 0,
            tx: None,
            watchers: Vec::new(),
            recent: std::collections::VecDeque::new(),
            events: None,
            last_sample_ms: None,
            idle_exit: None,
            idle_since: None,
            clock: None,
        }
    }

    fn now(&self) -> Instant {
        self.clock.unwrap_or_else(Instant::now)
    }

    /// Nothing granted or waiting: no tasks and no jobserver leases.
    fn idle(&self) -> bool {
        self.tasks.is_empty() && self.leases.is_empty()
    }

    /// Whether the server has been idle for its idle time by `now`.
    fn idle_expired(&mut self, now: Instant) -> bool {
        if !self.idle() {
            self.idle_since = None;
            return false;
        }
        let since = *self.idle_since.get_or_insert(now);
        self.idle_exit
            .is_some_and(|d| now.saturating_duration_since(since) >= d)
    }

    /// What a reserved head leaves this lease (None: no limit).
    fn room_for(&self, id: u64) -> Option<usize> {
        let l = &self.leases[&id];
        let r = self.lease_room.filter(|_| !l.nested)?;
        Some(if (l.rank, l.seq) <= r.run {
            r.spare
        } else {
            r.unused
        })
    }

    /// Tokens a waiting lease may be admitted with: free ones, and for an interactive lease credit
    /// up to `reserve` beyond the pool; behind a reserved head, credit included, no more than the
    /// head leaves it.
    fn available(&self, id: u64) -> usize {
        let credit = if self.leases[&id].rank == 0 {
            self.reserve as isize
        } else {
            0
        };
        if self.leases[&id].nested {
            let held: usize = self.leases.values().map(|l| l.granted).sum();
            return (self.pool + credit as usize).saturating_sub(held);
        }
        let cap = (self.free + credit).max(0) as usize;
        self.room_for(id).map_or(cap, |room| cap.min(room))
    }

    /// Free tokens a running lease may grow by, whatever its class: behind a reserved head, no more
    /// than the head leaves it.
    fn free_for_lease(&self, id: u64) -> usize {
        let free = self.free.max(0) as usize;
        self.room_for(id).map_or(free, |room| free.min(room))
    }

    /// A lease takes `n` tokens. They come off what the head leaves.
    fn take(&mut self, n: usize) {
        self.free -= n as isize;
        if let Some(r) = self.lease_room.as_mut() {
            r.spare = r.spare.saturating_sub(n);
            r.unused = r.unused.saturating_sub(n);
        }
    }

    fn in_use(&self) -> usize {
        self.leases
            .values()
            .filter(|l| l.active())
            .map(|l| l.granted.saturating_sub(l.free_in_fifo()))
            .sum()
    }

    fn resize(&mut self, pool: usize) {
        self.free += pool as isize - self.pool as isize;
        let (from, free) = (self.pool, self.free);
        self.pool = pool;
        // The CPU backstop: other load on the machine shrank (or regrew) the pool.
        self.event(serde_json::json!({"ev": "resize", "from": from, "to": pool, "free": free}));
    }

    fn reserved_mb(&self) -> usize {
        self.tasks
            .values()
            .filter_map(|t| t.grant)
            .map(|g| g.mem)
            .sum()
    }

    /// Admits waiting tasks and leases in queue order while each one's minimum fits; free CPUs
    /// are shared with the tasks still waiting behind. Interactive tasks may use the reserve. A
    /// lease takes what it may (`admit_lease`); one that gets nothing doesn't hold up the queue,
    /// whose next requests can't get a CPU either.
    fn schedule_tasks(&mut self) {
        self.charge_waits(self.now());
        self.head = None;
        self.lease_room = None;
        self.compute_targets();
        if self.easy {
            return self.schedule_easy();
        }
        let queue = self.queue();
        let ids: Vec<u64> = tasks_of(&queue).collect();
        let avail = (self.os_avail_mb)();
        // Tasks still waiting behind this one.
        let mut behind = ids.len();
        for w in queue {
            let id = &match w {
                Waiter::Lease(l) => {
                    self.admit_lease(l);
                    continue;
                }
                Waiter::Task(id) => id,
            };
            behind -= 1;
            let free_cpu = self.free_cpu_for(*id);
            let free_mem = self.free_mem(avail);
            let w = self.tasks[id].want;
            let (g, need) = match self.clamped(*id) {
                Some(need) => (
                    self.shortfall(*id, need, avail).is_none().then_some(need),
                    need,
                ),
                None => (
                    pool::fit(&w, free_cpu, free_mem, behind),
                    pool::Grant {
                        cpus: w.cpu_min,
                        mem: w.mem_fixed + w.cpu_min * w.mem_per_worker,
                    },
                ),
            };
            let Some(g) = g else {
                let b = self
                    .shortfall(*id, need, avail)
                    .unwrap_or(("cpu", "its minimum doesn't fit".into()));
                self.set_blocked(*id, b);
                self.head = Some((*id, None, None));
                for &later in &ids[ids.len() - behind..] {
                    let b = self.held(*id, later, "waits behind the head (FIFO)".into());
                    self.set_blocked(later, b);
                }
                break;
            };
            self.admit(*id, g, None);
        }
    }

    /// The grant a FIFO request gets if its minimum can't fit the pool as it is now, or that
    /// minimum's memory the budget: otherwise it would block the queue forever. As `grant_at` clamps
    /// a single width, its CPUs are clamped to the pool and its memory stays that of its declared
    /// minimum, up to the budget: a command that ignores {cpus} still runs that many workers. It
    /// then starts with nothing else holding what it needs. None: `fit` admits it as asked. An
    /// interactive task's pool includes the reserve it may use on credit.
    fn clamped(&self, id: u64) -> Option<pool::Grant> {
        let t = &self.tasks[&id];
        let credit = if t.rank == 0 { self.reserve } else { 0 };
        let w = &t.want;
        let declared = w.cpu_min.min(self.ctl.nominal + credit).max(1);
        let mem = w.mem_fixed + declared * w.mem_per_worker;
        (w.cpu_min > self.pool + credit || mem > self.mem_budget).then(|| pool::Grant {
            cpus: declared.min(self.pool + credit),
            mem: mem.min(self.mem_budget),
        })
    }

    /// Waiting tasks in admission order.
    fn waiting_tasks(&self) -> Vec<u64> {
        tasks_of(&self.queue()).collect()
    }

    /// Waiting tasks and leases in admission order: priority class, then arrival (one counter for
    /// both). In group order, oldest run first and, within a run, longest expected task first
    /// (unknown counts as long); a lease is a run of its own, arriving when it asked.
    fn queue(&self) -> Vec<Waiter> {
        let tasks = self.tasks.iter().filter(|(_, t)| t.grant.is_none());
        let leases = self.leases.iter().filter(|(_, l)| !l.active() && !l.nested);
        let mut q: Vec<_> = tasks
            .map(|(&id, t)| {
                let est = if t.est_ms == 0 { u64::MAX } else { t.est_ms };
                let run = if self.grouped {
                    self.class_and_run(t)
                } else {
                    (t.rank, t.seq)
                };
                ((run, std::cmp::Reverse(est), t.seq), Waiter::Task(id))
            })
            .chain(leases.map(|(&id, l)| {
                let key = ((l.rank, l.seq), std::cmp::Reverse(u64::MAX), l.seq);
                (key, Waiter::Lease(id))
            }))
            .collect();
        q.sort_by_key(|(key, _)| *key);
        q.into_iter().map(|(_, w)| w).collect()
    }

    /// Where a task's class and run put it in group order: a lower value goes first.
    fn class_and_run(&self, t: &Task) -> (u8, u64) {
        (t.rank, self.group_arrival(t))
    }

    /// When a task's group first asked; a task without a group is a group of its own.
    fn group_arrival(&self, t: &Task) -> u64 {
        self.groups.get(&t.group).map_or(t.seq, |g| g.arrival)
    }

    /// Free CPUs for this task: interactive ones may use the reserve on credit.
    fn free_cpu_for(&self, id: u64) -> usize {
        let credit = if self.tasks[&id].rank == 0 {
            self.reserve as isize
        } else {
            0
        };
        (self.free + credit).max(0) as usize
    }

    /// Free memory for a new grant: the budget left, never more than the OS has; none under memory
    /// pressure unless nothing else holds any.
    fn free_mem(&self, avail: usize) -> usize {
        if self.mem_pressured && self.reserved_mb() > 0 {
            0
        } else {
            self.mem_budget
                .saturating_sub(self.reserved_mb())
                .min(avail)
        }
    }

    /// The width a task's expected time is shown at, as the scheduler counts it: its grant's while
    /// it runs, its reservation's for the head, else `waiting` (what it would start at).
    fn shown_width(&self, id: u64, waiting: usize) -> usize {
        match (self.tasks[&id].grant, self.head) {
            (Some(g), _) => g.cpus,
            (None, Some((h, _, Some(g)))) if h == id => g.cpus,
            _ => waiting,
        }
    }

    /// Starts a task; `ahead_of`: the head whose reservation it backfilled ahead of.
    fn admit(&mut self, id: u64, g: pool::Grant, ahead_of: Option<u64>) {
        let ahead_task = ahead_of.map(|h| self.tasks[&h].info.task.clone());
        let now = self.now();
        let t = self.tasks.get_mut(&id).unwrap();
        t.grant = Some(g);
        t.started = Some(now);
        t.rec.started_ms = now_ms() as u64;
        t.rec.backfill = ahead_of.is_some();
        t.blocked = None;
        let _ = writeln!(t.stream, "GRANT {} {}", g.cpus, g.mem);
        self.free -= g.cpus as isize;
        let mut e = serde_json::json!({
            "ev": "grant", "id": id, "run": t.info.run, "task": t.info.task, "class": t.class,
            "cpus": g.cpus, "mem": g.mem, "waited_ms": t.asked.elapsed().as_millis() as u64,
            "est_ms": t.est_ms, "backfill": ahead_of.is_some(), "free": self.free,
        });
        if let Some(h) = ahead_of {
            e["ahead_of"] = h.into();
            e["ahead_of_task"] = ahead_task.into();
        }
        self.event(e);
    }

    /// Why `id` can't start now with `need`: the short resource, or the backstop behind it.
    fn shortfall(
        &self,
        id: u64,
        need: pool::Grant,
        avail: usize,
    ) -> Option<(&'static str, String)> {
        let free_cpu = self.free_cpu_for(id);
        if need.cpus > free_cpu {
            let shrunk = self.ctl.nominal.saturating_sub(self.pool);
            return Some(if shrunk > 0 && need.cpus <= free_cpu + shrunk {
                (
                    "backstop",
                    format!(
                        "needs {} CPUs, {free_cpu} free: CPU feedback shrank the pool {} -> {}",
                        need.cpus, self.ctl.nominal, self.pool
                    ),
                )
            } else {
                ("cpu", format!("needs {} CPUs, {free_cpu} free", need.cpus))
            });
        }
        let free_mem = self.free_mem(avail);
        if need.mem > free_mem {
            return Some(if self.mem_pressured && self.reserved_mb() > 0 {
                (
                    "backstop",
                    format!(
                        "needs {} MB: memory pressure, no new memory grants",
                        need.mem
                    ),
                )
            } else {
                ("mem", format!("needs {} MB, {free_mem} free", need.mem))
            });
        }
        None
    }

    /// A task that could start but is held for the head: by priority if the head is a higher class.
    fn held(&self, head: u64, id: u64, why: String) -> (&'static str, String) {
        if self.tasks[&head].rank < self.tasks[&id].rank {
            ("priority", format!("a higher class holds the head; {why}"))
        } else {
            ("reservation", why)
        }
    }

    /// A task behind the head that doesn't fit now either waits for the head (only the head waits
    /// for resources as such), unless a backstop is what keeps it out.
    fn behind(&self, head: u64, id: u64, avail: usize, then: &str) -> (&'static str, String) {
        match self.shortfall(id, self.grant_at(id, self.widths(id).0), avail) {
            Some(b) if b.0 == "backstop" => b,
            Some((_, why)) => self.held(head, id, format!("{why}; {then}")),
            None => self.held(head, id, then.into()),
        }
    }

    fn set_blocked(&mut self, id: u64, b: (&'static str, String)) {
        self.tasks.get_mut(&id).unwrap().blocked = Some(b);
    }

    /// The widths an easy/group request may run at, lo..=hi: its range, no wider than the machine,
    /// the pool as it is now (a task wider than the governed share starts at the share's width
    /// rather than wait for outside load to go), or the limit its history found (the most cores it
    /// kept busy at once, with a quarter's headroom, rounded up; never below its declared minimum).
    /// A rigid request (min == max) keeps its one width, clamped like the rest.
    fn widths(&self, id: u64) -> (usize, usize) {
        let t = &self.tasks[&id];
        let w = &t.want;
        let used = t
            .info
            .hist_cap
            .map_or(w.cpu_max, |c| (c.ceil() as usize).max(w.cpu_min));
        let hi = w
            .cpu_max
            .min(used)
            .min(self.ctl.nominal)
            .min(self.pool)
            .max(1);
        (w.cpu_min.min(hi), hi)
    }

    /// The grant at width `w`: memory for `w` workers, but never less than for its declared minimum
    /// (up to the machine), clamped to the budget. A command that ignores {cpus} still runs its
    /// minimum's workers, so a request narrowed below it (by a shrunk pool) mustn't be killed.
    fn grant_at(&self, id: u64, w: usize) -> pool::Grant {
        let want = &self.tasks[&id].want;
        let floor = want.cpu_min.min(self.ctl.nominal);
        pool::Grant {
            cpus: w,
            mem: (want.mem_fixed + w.max(floor) * want.mem_per_worker).min(self.mem_budget),
        }
    }

    /// The widest grant within its widths that fits `cpus` and `mem`. Only its minimum may have
    /// its memory clamped to the budget (a request bigger than the machine runs alone): a wider
    /// width whose workers' memory the budget can't fund is no grant.
    fn widest(&self, id: u64, cpus: usize, mem: usize) -> Option<pool::Grant> {
        let (lo, hi) = self.widths(id);
        let want = &self.tasks[&id].want;
        (lo..=hi.min(cpus))
            .rev()
            .map(|w| self.grant_at(id, w))
            .find(|g| {
                g.mem <= mem
                    && (g.cpus == lo || want.mem_fixed + g.cpus * want.mem_per_worker <= g.mem)
            })
    }

    /// Expected run time at width `w`, from history (None: no duration yet). With its history's
    /// model (Amdahl's): its serial time, plus its parallel work spread over `w` workers, or over the
    /// most cores it was seen to use at once if fewer. Without one (no CPU time recorded, or an
    /// older wrapper) its longest recent run, whatever the width.
    fn expected(&self, id: u64, w: usize) -> Option<Duration> {
        let i = &self.tasks[&id].info;
        if i.model.is_empty() {
            let est = self.tasks[&id].est_ms;
            return (est > 0).then(|| Duration::from_millis(est));
        }
        let limit = i
            .hist_cap
            .map_or(f64::INFINITY, |c| (c / wrapper::history::HEADROOM).max(1.0));
        // The longest any run says, each never spread wider than it was seen to be.
        let ms = i
            .model
            .iter()
            .map(|&(serial, work, spread)| {
                let over = (w.max(1) as f64).min(limit).min(spread.max(1.0));
                serial as f64 + work as f64 / over
            })
            .fold(0.0, f64::max);
        Duration::try_from_secs_f64(ms / 1000.0).ok()
    }

    /// EASY backfilling (Lifka 1995) of elastic requests, in the queue's order. Work-conserving: a
    /// task never waits while CPUs it could use sit idle, unless starting it would delay the head,
    /// or, for a task of a younger run or lower class, narrow it.
    ///
    /// The head starts now, at the widest width that fits, whenever its minimum fits. Otherwise it
    /// gets a reservation: from a timeline of what comes back as running tasks end (Slurm-style, over
    /// CPUs and memory), the first point at which its minimum fits, at the widest width that fits
    /// then. A later task may start now at the widest width that fits if it is then expected to end
    /// by the head's reservation, or else at the widest width that fits in what the head's minimum
    /// leaves at that time (only a task of the head's run or an older one; a younger run's takes only
    /// what the head can't use at all): if it runs on, the head still starts then, narrower by what
    /// it holds, so a task with no duration yet (a first run, or beside one whose end is unknown)
    /// waits only for a rigid head that needs every CPU coming back. Tasks whose end is unknown (no
    /// history, or overdue) come back one at a time: overdue ones first, in the order they were due,
    /// and those with no history after every known end, in arrival order. As in
    /// EASY, that guarantee is against the timeline: if they end in another order, the head may wait
    /// for the one the timeline expected, never longer. A task started in what the head's minimum
    /// leaves was let in on the grounds that it runs on past the head's start: while that head
    /// waits, it counts as coming back after everything, so later passes never spend it again.
    ///
    /// Starting narrow can't be undone (a worker count is fixed for the run), but waiting for more
    /// CPUs leaves the ones that are free unused. In the benchmark's simulation (src/sim.rs), heads
    /// that waited when waiting would finish them sooner (Cirne & Berman's moldable choice) did no
    /// better overall than this, and left CPUs idle.
    fn schedule_easy(&mut self) {
        let avail = (self.os_avail_mb)();
        let queue = self.queue();
        let mut rest = queue.as_slice();
        while let Some((&first, tail)) = rest.split_first() {
            // A lease ahead of the head isn't a backfill: it takes what it may now.
            let head = match first {
                Waiter::Lease(l) => {
                    self.admit_lease(l);
                    rest = tail;
                    continue;
                }
                Waiter::Task(id) => id,
            };
            let now = self.now();
            // Each running task's end, and when it's expected back: overdue ones any moment, but
            // when exactly is unknown; then those within their time; then those with no duration.
            let ends: Vec<(u8, bool, Option<Instant>, u64, pool::Grant)> = self
                .tasks
                .iter()
                .filter_map(|(&id, t)| {
                    let g = t.grant?;
                    let end = t
                        .started
                        .zip(self.expected(id, g.cpus))
                        .and_then(|(st, d)| st.checked_add(d));
                    let order = match end {
                        Some(e) if e <= now => 0,
                        Some(_) => 1,
                        None => 2,
                    };
                    Some((order, t.rec.past_head == Some(head), end, id, g))
                })
                .collect();
            // CPUs free at each point, signed: what a shrink left owed is repaid first.
            let credit = if self.tasks[&head].rank == 0 {
                self.reserve as isize
            } else {
                0
            };
            // `honour`: a task started in what this head's minimum leaves was let in on the
            // grounds that it runs on past the head's start, so it comes back after everything.
            let timeline = |honour: bool| {
                let mut ends: Vec<_> = ends
                    .iter()
                    .map(|&(order, marked, end, id, g)| {
                        (if honour && marked { 3 } else { order }, end, id, g)
                    })
                    .collect();
                // Overdue ones in the order they were due (the one a reservation waits for stays
                // first), the rest by end; ties in arrival order, not the map's.
                ends.sort_by_key(|&(order, end, id, _)| (order, end, id));
                let mut points = vec![(Some(now), self.free + credit, self.free_mem(avail))];
                for (_, end, _, g) in ends {
                    let end = end.filter(|&e| e > now); // overdue: when exactly is unknown
                    let n = points.len();
                    let (at, cpus, mem) = points.last_mut().unwrap();
                    // What comes back at one known moment counts together (never into now: that's
                    // free). Unknown ends stay apart: they come back one by one, and counting them
                    // as one would let tasks behind take, one at a time, what the head waits for.
                    if n > 1 && end.is_some() && *at == end {
                        (*cpus, *mem) = (*cpus + g.cpus as isize, *mem + g.mem);
                    } else {
                        let p = (end, *cpus + g.cpus as isize, *mem + g.mem);
                        points.push(p);
                    }
                }
                // The first point where it fits: now, or its reservation.
                let pick = points.iter().enumerate().find_map(|(k, &(_, cpus, mem))| {
                    Some((k, self.widest(head, cpus.max(0) as usize, mem)?))
                });
                let at = pick.map(|(k, _)| points[k].0);
                (points, pick, at)
            };
            // That ground was judged against the pool, memory and ends of then (the pool may have
            // shrunk, memory fallen since), and a release that's due may come back any moment
            // or late: the head's start is shown by whichever placement starts it sooner at a
            // known moment, and a task behind it may start only if it delays neither.
            let (honoured, real) = (timeline(true), timeline(false));
            let sooner = match (honoured.2, real.2) {
                (None, Some(_)) => true,
                (Some(None), Some(Some(_))) => true,
                (Some(Some(h)), Some(Some(r))) => r < h,
                _ => false,
            };
            let (shown, other) = if sooner {
                (real, honoured)
            } else {
                (honoured, real)
            };
            // (Both hold the same releases, so where one fits the other does: now in both, or
            // never in either.)
            let (Some((k, need)), Some(_)) = (shown.1, other.1) else {
                // Not even when everything running ends (the pool shrank, memory pressure): wait.
                let need = self.grant_at(head, self.widths(head).0);
                let short = self.shortfall(head, need, avail);
                self.set_blocked(
                    head,
                    short.unwrap_or(("cpu", "its minimum doesn't fit".into())),
                );
                self.head = Some((head, None, None));
                for id in tasks_of(tail) {
                    let then = "the head can't fit even when everything running ends";
                    let b = self.behind(head, id, avail, then);
                    self.set_blocked(id, b);
                }
                // It may be waiting on a lease, whose end is unknown: it keeps its place, and
                // leases behind it take nothing meanwhile, as the tasks behind it don't.
                let run = self.class_and_run(&self.tasks[&head]);
                self.lease_room = Some(Room {
                    spare: 0,
                    unused: 0,
                    run,
                });
                return;
            };
            if k == 0 {
                self.admit(head, need, None);
                rest = tail;
                continue;
            }
            let min = self.grant_at(head, self.widths(head).0);
            let short = self.shortfall(head, min, avail);
            self.set_blocked(
                head,
                short.unwrap_or(("cpu", "its minimum doesn't fit".into())),
            );
            self.head = Some((head, shown.0[k].0, Some(need)));
            // For each placement, what its minimum leaves then: a task that runs on past it (no
            // duration yet, or a long one) narrows the head, but never delays it. Only a task of
            // the head's class and run, or ahead of them, may take it: a narrowed head runs
            // longer, and holds back what waits behind it. Any other takes only what the head
            // can't use even at its widest. As in EASY, only the head holds a reservation: a task
            // behind it may still wait for what a backfill holds.
            // (It fits there, so the point covers its minimum, and its widest.)
            let mut guards: Vec<Guard> = [shown, other]
                .into_iter()
                .map(|(points, pick, _)| {
                    let (k, need) = pick.unwrap();
                    let (shadow, cpus, mem) = points[k];
                    let cpus = cpus as usize;
                    Guard {
                        shadow,
                        spare: (cpus - min.cpus, mem - min.mem),
                        unused: (cpus - need.cpus, mem - need.mem),
                    }
                })
                .collect();
            let run = self.class_and_run(&self.tasks[&head]);
            for &w in tail {
                let id = match w {
                    // A backfill with no known end: see `Room`.
                    Waiter::Lease(l) => {
                        self.lease_room = Some(Room::new(&guards, run));
                        let before = self.free;
                        self.admit_lease(l);
                        let g = (before - self.free) as usize;
                        for gd in &mut guards {
                            gd.spare.0 = gd.spare.0.saturating_sub(g);
                            gd.unused.0 = gd.unused.0.saturating_sub(g);
                        }
                        continue;
                    }
                    Waiter::Task(id) => id,
                };
                let (free_cpu, free_mem) = (self.free_cpu_for(id), self.free_mem(avail));
                let Some(widest) = self.widest(id, free_cpu, free_mem) else {
                    let b = self.behind(head, id, avail, "the head goes first");
                    self.set_blocked(id, b);
                    continue;
                };
                let older = self.class_and_run(&self.tasks[&id]) <= run;
                let end = |g: pool::Grant| self.expected(id, g.cpus).map(|t| now + t);
                // Ends by that placement's start, or fits in what it leaves.
                let on_time = |gd: &Guard, g: pool::Grant| matches!((end(g), gd.shadow), (Some(e), Some(sh)) if e <= sh);
                let cap = |gd: &Guard| if older { gd.spare } else { gd.unused };
                let fits = |gd: &Guard, g: pool::Grant| {
                    on_time(gd, g) || (g.cpus <= cap(gd).0 && g.mem <= cap(gd).1)
                };
                // Its widest, or else the widest within what each placement it runs past leaves.
                let (c, m) = guards
                    .iter()
                    .filter(|gd| !on_time(gd, widest))
                    .fold((free_cpu, free_mem), |(c, m), gd| {
                        (c.min(cap(gd).0), m.min(cap(gd).1))
                    });
                let pick = [Some(widest), self.widest(id, c, m)]
                    .into_iter()
                    .flatten()
                    .find(|&g| guards.iter().all(|gd| fits(gd, g)));
                if let Some(g) = pick {
                    let mut past = false;
                    for gd in guards.iter_mut().filter(|gd| !on_time(gd, g)) {
                        gd.spare = (gd.spare.0 - g.cpus, gd.spare.1 - g.mem);
                        gd.unused = (
                            gd.unused.0.saturating_sub(g.cpus),
                            gd.unused.1.saturating_sub(g.mem),
                        );
                        past = true;
                    }
                    self.admit(id, g, Some(head));
                    if past {
                        self.tasks.get_mut(&id).unwrap().rec.past_head = Some(head);
                    }
                    continue;
                }
                // Held by the first placement it would delay.
                let gd = guards
                    .iter()
                    .find(|gd| !fits(gd, widest))
                    .unwrap_or(&guards[0]);
                let (cpu, mem) = cap(gd);
                let spare = if older {
                    format!("and needs more than the {cpu} CPUs / {mem} MB the head leaves")
                } else {
                    format!(
                        "and needs more than the {cpu} CPUs / {mem} MB the head can't use (it goes first by class or run)"
                    )
                };
                let why = match (end(widest), gd.shadow) {
                    (None, _) => format!("unknown duration, so it can't backfill on time, {spare}"),
                    (Some(end), Some(sh)) => format!(
                        "would end {:.0} s after the head's reservation, {spare}",
                        end.duration_since(sh).as_secs_f64()
                    ),
                    (Some(_), None) => format!("the head's reservation time is unknown, {spare}"),
                };
                let b = self.held(head, id, why);
                self.set_blocked(id, b);
            }
            self.lease_room = Some(Room::new(&guards, run));
            return;
        }
    }

    /// Logs an event and sends it to every watcher.
    fn event(&mut self, e: serde_json::Value) {
        let mut m = serde_json::Map::new();
        m.insert("t".into(), (now_ms() as u64).into());
        if let serde_json::Value::Object(o) = e {
            m.extend(o);
        }
        let e = serde_json::Value::Object(m);
        if let Some(f) = &mut self.log {
            // One write per line, so a reader never sees half of one.
            let _ = f.write_all(format!("{e}\n").as_bytes());
        }
        let line = serde_json::to_string(&snapshot::Line::Event(e)).unwrap();
        if self.recent.len() == 20 {
            self.recent.pop_front();
        }
        self.recent.push_back(line.clone());
        if !self.watchers.is_empty() {
            self.send(line);
        }
    }

    /// To every watcher; one that can't keep up (64 lines behind) or has gone is dropped.
    fn send(&mut self, line: String) {
        self.watchers.retain(|w| w.try_send(line.clone()).is_ok());
    }

    /// Once a second: the snapshot to every watcher, and to each waiting wrapper that asked, where it
    /// stands: `WAIT pos= cpus= mem= reason= why= head= start= at_least=` (values %XX-encoded).
    fn publish(&mut self) {
        let waiters = self
            .tasks
            .values()
            .any(|t| t.grant.is_none() && t.info.wait);
        if self.watchers.is_empty() && !waiters {
            return;
        }
        let snap = self.snapshot();
        let head = snap
            .head
            .as_ref()
            .and_then(|h| snap.queue.iter().find(|t| t.id == h.id))
            .map_or(String::new(), |h| format!("{} › {}", h.run, h.task));
        for (pos, v) in snap.queue.iter().enumerate() {
            let Some(t) = self.tasks.get_mut(&v.id).filter(|t| t.info.wait) else {
                continue;
            };
            let _ = writeln!(
                t.stream,
                "WAIT pos={} cpus={} mem={} reason={} why={} head={} start={} at_least={}",
                pos + 1,
                v.need_cpus,
                v.need_mem,
                enc(v.blocked.as_deref().unwrap_or("?")),
                enc(v.why.as_deref().unwrap_or("")),
                enc(&head),
                v.start_in_s.map_or("-".into(), |s| format!("{s:.1}")),
                v.start_at_least as u8
            );
        }
        if !self.watchers.is_empty() {
            let line = snapshot::Line::Snapshot(Box::new(snap));
            self.send(serde_json::to_string(&line).unwrap());
        }
    }

    /// Adds a WATCH client: a snapshot and the last 20 events now, then a snapshot a second and
    /// every event. Each watcher has a writer thread, so a slow one never blocks scheduling.
    fn watch(&mut self, mut stream: UnixStream) {
        let (tx, rx) = mpsc::sync_channel::<String>(64);
        thread::spawn(move || {
            for line in rx {
                if writeln!(stream, "{line}").is_err() {
                    return;
                }
            }
        });
        let snap = snapshot::Line::Snapshot(Box::new(self.snapshot()));
        let sent = std::iter::once(serde_json::to_string(&snap).unwrap())
            .chain(self.recent.iter().cloned())
            .all(|l| tx.try_send(l).is_ok());
        if sent {
            self.watchers.push(tx);
        }
    }

    /// The state a viewer shows, all computed here.
    fn snapshot(&self) -> snapshot::Snapshot {
        let now = self.now();
        let queue = self.waiting_tasks();
        let head = self
            .head
            .filter(|(id, ..)| queue.contains(id))
            .map(|(id, at, _)| snapshot::Head {
                id,
                reservation_in_s: at.map(|a| a.saturating_duration_since(now).as_secs_f64()),
            });
        let view = |id: u64| {
            let t = &self.tasks[&id];
            let (cpus, mem) = t.grant.map_or((0, 0), |g| (g.cpus, g.mem));
            let cpu_ms = t.rec.cpu_ms.or(t.cpu_ms).filter(|_| t.grant.is_some());
            let need = match t.grant {
                Some(g) => g,
                // Any waiting task, the head too, starts as soon as its minimum fits.
                None if self.easy => self.grant_at(id, self.widths(id).0),
                None => self.clamped(id).unwrap_or(pool::Grant {
                    cpus: t.want.cpu_min,
                    mem: t.want.mem_fixed + t.want.cpu_min * t.want.mem_per_worker,
                }),
            };
            // The head starts at its reservation; nothing behind it starts sooner than that unless
            // it backfills, which it would already have done.
            let (start_in_s, start_at_least) = match &head {
                Some(h) if t.grant.is_none() => (h.reservation_in_s, h.id != id),
                _ => (None, false),
            };
            snapshot::TaskView {
                id,
                group: t.group.clone(),
                need_cpus: need.cpus,
                need_mem: need.mem,
                start_in_s,
                start_at_least,
                run: t.info.run.clone(),
                task: t.info.task.clone(),
                class: t.class.clone(),
                want_cpus: format!("{}..{}", t.want.cpu_min, t.want.cpu_max),
                want_mem: t.want.mem_fixed + t.want.cpu_min * t.want.mem_per_worker,
                mem_per_worker: t.want.mem_per_worker,
                cpus,
                mem,
                peak_mb: t.peak_kb >> 10,
                cpu_ms,
                cores: cpu_ms
                    .zip(t.started)
                    .map(|(ms, st)| ms as f64 / st.elapsed().as_millis().max(1) as f64),
                hist_cores: t.info.hist_cores,
                elapsed_s: t.started.unwrap_or(t.asked).elapsed().as_secs_f64(),
                est_s: self
                    .expected(id, self.shown_width(id, need.cpus))
                    .map(|d| d.as_secs_f64()),
                blocked: t.blocked.as_ref().map(|b| b.0.to_string()),
                why: t.blocked.as_ref().map(|b| b.1.clone()),
                pid: t.info.pid,
                pgid: t.pgid,
                enforce: t.info.enforce.clone(),
                hist_mb: t.info.hist_mb,
                thread: t.info.thread.clone(),
            }
        };
        let mut running: Vec<u64> = self
            .tasks
            .iter()
            .filter(|(_, t)| t.grant.is_some())
            .map(|(id, _)| *id)
            .collect();
        running.sort_by_key(|id| (self.tasks[id].started, *id));
        // A run's earliest finish: its running tasks' remaining time, and its queued tasks' time
        // from now (the head's from its reservation). Unknown durations don't count.
        let eta = |g: &str| {
            self.tasks
                .iter()
                .filter(|(_, t)| t.group == g)
                .filter_map(|(id, t)| {
                    let min = self.widths(*id).0;
                    let est = self
                        .expected(*id, self.shown_width(*id, min))?
                        .as_secs_f64();
                    Some(match t.started {
                        Some(st) => (est - st.elapsed().as_secs_f64()).max(0.0),
                        None => {
                            head.as_ref()
                                .filter(|h| h.id == *id)
                                .and_then(|h| h.reservation_in_s)
                                .unwrap_or(0.0)
                                + est
                        }
                    })
                })
                .reduce(f64::max)
        };
        let mut runs: Vec<(&String, &Group)> = self
            .groups
            .iter()
            .filter(|(k, g)| {
                g.last_seen.elapsed() < Duration::from_secs(120)
                    || self.tasks.values().any(|t| &t.group == *k)
            })
            .collect();
        runs.sort_by_key(|(_, g)| g.arrival);
        let runs = runs
            .into_iter()
            .map(|(k, g)| {
                let mine = || self.tasks.values().filter(|t| &t.group == k);
                snapshot::RunView {
                    group: k.clone(),
                    label: g.label.clone(),
                    class: g.class.clone(),
                    thread: g.thread.clone(),
                    done: g.done,
                    running: mine().filter(|t| t.grant.is_some()).count(),
                    queued: mine().filter(|t| t.grant.is_none()).count(),
                    eta_s: eta(k),
                }
            })
            .collect();
        let running: Vec<_> = running.into_iter().map(view).collect();
        let queue: Vec<_> = queue.iter().copied().map(view).collect();
        let (load1, pressure) = load_and_pressure();
        let sched = match (self.grouped, self.easy) {
            (true, _) => "group",
            (_, true) => "easy",
            _ => "fifo",
        };
        snapshot::Snapshot {
            schema: 1,
            t: now_ms() as u64,
            sched: sched.into(),
            nominal: self.ctl.nominal,
            pool: self.pool,
            outside: self.ctl.ambient,
            used: (self.pool as isize - self.free).max(0) as usize,
            mem_budget: self.mem_budget,
            mem_reserved: self.reserved_mb(),
            mem_avail: (self.os_avail_mb)(),
            load1,
            psi_cpu: self.sample.3,
            pressure,
            mem_backstop: self.mem_pressured,
            head,
            runs,
            running,
            queue,
        }
    }

    /// Records the arrival of a new task's group. A group keeps its place across gaps between its
    /// tasks (a run's dependency waits); one idle for 10 minutes with nothing queued is forgotten.
    fn join_group(&mut self, id: u64) {
        let t = &self.tasks[&id];
        if t.group.is_empty() {
            return;
        }
        let new = Group {
            arrival: t.seq,
            last_seen: self.now(),
            label: t.info.run.clone(),
            class: t.class.clone(),
            thread: t.info.thread.clone(),
            done: 0,
            start_ms: now_ms() as u64,
            last_ms: now_ms() as u64,
            finished: false,
        };
        let g = t.group.clone();
        self.finish_runs(self.now());
        let live: std::collections::HashSet<&String> =
            self.tasks.values().map(|t| &t.group).collect();
        self.groups
            .retain(|k, v| live.contains(k) || v.last_seen.elapsed() < Duration::from_secs(600));
        if !self.groups.contains_key(&g) {
            self.record(
                "run_start",
                serde_json::json!({
                    "group": g, "run": new.label, "class": new.class, "thread": new.thread,
                }),
            );
        }
        let now = self.now();
        let e = self.groups.entry(g).or_insert(new);
        e.last_seen = now;
        e.finished = false;
    }

    /// Records each run that is over: nothing of it is queued or running, and either its `moon` has
    /// exited (the group is the pid of a process that is gone) or it has been idle 10 minutes.
    fn finish_runs(&mut self, now: Instant) {
        let live: std::collections::HashSet<&String> =
            self.tasks.values().map(|t| &t.group).collect();
        let over: Vec<String> = self
            .groups
            .iter()
            .filter(|(k, g)| !g.finished && !live.contains(k))
            .filter(|(k, g)| {
                pid_gone(k)
                    || now.saturating_duration_since(g.last_seen) >= Duration::from_secs(600)
            })
            .map(|(k, _)| k.clone())
            .collect();
        for k in over {
            let g = self.groups.get_mut(&k).unwrap();
            g.finished = true;
            let v = serde_json::json!({
                "group": k, "run": g.label, "class": g.class, "thread": g.thread, "tasks": g.done,
                "start_ms": g.start_ms, "finish_ms": g.last_ms,
                "duration_ms": g.last_ms.saturating_sub(g.start_ms),
            });
            self.record("run_finish", v);
        }
    }

    /// Appends to the event record, if there is one.
    fn record(&self, kind: &str, v: serde_json::Value) {
        if let Some(d) = &self.events {
            events::append(d, now_ms() as u64, kind, v);
        }
    }

    /// The machine, into the event record every 10 s (at `now_ms`, epoch).
    fn maybe_sample(&mut self, now_ms: u64) {
        if self.events.is_none() || self.last_sample_ms.is_some_and(|l| now_ms < l + 10_000) {
            return;
        }
        self.last_sample_ms = Some(now_ms);
        let (busy, ours, _, psi) = self.sample;
        let (load1, pressure) = load_and_pressure();
        let running = self.tasks.values().filter(|t| t.grant.is_some()).count();
        let v = serde_json::json!({
            "cpus_nominal": self.ctl.nominal, "cpus_pool": self.pool,
            "cpus_granted": (self.pool as isize - self.free).max(0),
            "cores_busy": busy, "cores_ours": ours, "cores_outside": (busy - ours).max(0.0),
            "mem_budget_mb": self.mem_budget, "mem_reserved_mb": self.reserved_mb(),
            "mem_avail_mb": (self.os_avail_mb)(), "load1": load1, "psi_cpu_pct": psi,
            "pressure": pressure, "mem_backstop": self.mem_pressured,
            "running": running, "queued": self.tasks.len() - running,
        });
        events::append(self.events.as_ref().unwrap(), now_ms, "sample", v);
    }

    /// Charges each waiting task's time since the last pass to what blocked it then.
    fn charge_waits(&mut self, now: Instant) {
        for t in self.tasks.values_mut().filter(|t| t.grant.is_none()) {
            t.rec.wait.charge(t.blocked.as_ref().map(|b| b.0), now);
        }
    }

    /// The task's line in the event record: who it was, what it asked for, the width and memory it
    /// ran with, how long it waited and why, and how it ended.
    fn record_task(&self, t: &Task) {
        let mut wait = t.rec.wait.clone();
        if t.grant.is_none() {
            wait.charge(t.blocked.as_ref().map(|b| b.0), self.now());
        }
        let w = &t.want;
        let v = serde_json::json!({
            "run": t.info.run, "task": t.info.task, "thread": t.info.thread, "group": t.group,
            "class": t.class,
            "cpus_min": w.cpu_min, "cpus_max": w.cpu_max,
            "mem_per_worker_mb": w.mem_per_worker, "mem_fixed_mb": w.mem_fixed,
            "est_ms": t.est_ms, "est_mem_mb": t.info.hist_mb, "enforce": t.info.enforce,
            "ran": t.grant.is_some(),
            "width": t.grant.map(|g| g.cpus), "mem_mb": t.grant.map(|g| g.mem),
            "backfill": t.rec.backfill,
            "wait_ms": wait.total(), "wait_by": wait.by,
            "start_ms": t.grant.map(|_| t.rec.started_ms),
            "duration_ms": t.started.map(|s| s.elapsed().as_millis() as u64),
            "peak_mb": t.rec.peak_mb.unwrap_or(t.peak_kb >> 10),
            "cpu_ms": t.rec.cpu_ms.or(t.cpu_ms),
            "exit": t.rec.exit, "oom": t.rec.oom, "clean": t.done,
            "reclaimed": t.grant.is_some() && !t.done,
        });
        self.record("task", v);
    }

    /// Returns a task's grant; stops its process group if the client died without saying DONE.
    fn end_task(&mut self, id: u64) {
        let Some(t) = self.tasks.remove(&id) else {
            return;
        };
        let ran = t.grant.is_some();
        let now = self.now();
        if let Some(g) = self.groups.get_mut(&t.group) {
            g.last_seen = now;
            g.last_ms = now_ms() as u64;
            g.done += ran as usize;
        }
        self.record_task(&t);
        let Some(g) = t.grant else { return };
        self.free += g.cpus as isize;
        if !t.done
            && let Some(pg) = t.pgid
        {
            unsafe { libc::killpg(pg, libc::SIGTERM) };
        }
        self.event(serde_json::json!({
            "ev": "grant_end", "id": id, "run": t.info.run, "task": t.info.task,
            "cpus": g.cpus, "mem": g.mem, "peak_mb": t.peak_kb >> 10, "clean": t.done,
            // The wrapper vanished without DONE: the grant was taken back and its group stopped.
            "reclaimed": !t.done,
        }));
    }

    /// Ambient = busy cores machine-wide minus the cores our leases' process trees used, over the
    /// last second. Under contention the kernel shares CPUs fairly, so this converges on what
    /// ungoverned work wants; momentary queueing of other processes doesn't count.
    fn on_tick(&mut self) {
        let roots: Vec<i32> = self
            .leases
            .values()
            .filter_map(|l| l.pgid)
            .chain(self.tasks.values().filter_map(|t| t.pgid))
            .collect();
        let now = (Instant::now(), cpu_sample(&roots));
        let Some((t0, prev)) = self.last_cpu.replace(now) else {
            return;
        };
        let (t1, cur) = self.last_cpu.as_ref().unwrap();
        let dt = t1.duration_since(t0).as_secs_f64();
        let busy = (cur.busy - prev.busy) / dt;
        // Only trees seen at both ends: a lease that just started or ended has no interval.
        let ours: f64 = cur
            .trees
            .iter()
            .filter_map(|(r, c)| Some((c.0 - prev.trees.get(r)?.0).max(0.0)))
            .sum::<f64>()
            / dt;
        for t in self.tasks.values_mut() {
            if let Some(&(cpu, kb)) = t.pgid.and_then(|p| cur.trees.get(&p)) {
                t.peak_kb = t.peak_kb.max(kb);
                t.cpu_ms = t.cpu_ms.max(Some((cpu * 1000.0) as u64));
            }
        }
        let ambient = (busy - ours).max(0.0);
        self.sample = (busy, ours, self.in_use(), psi_some10());
        let pressured = mem_pressure();
        if pressured != self.mem_pressured {
            self.mem_pressured = pressured;
            self.event(serde_json::json!({"ev": "mem_pressure", "on": pressured}));
        }
        if let Some(p) = self.ctl.step(ambient, self.pool)
            && self.feedback
        {
            self.resize(p);
        }
    }

    fn log(&mut self, line: String) {
        if let Some(f) = &mut self.log {
            let _ = f.write_all(format!("{{\"t\":{},{}}}\n", now_ms(), line).as_bytes());
        }
    }

    /// Weighted water-filling of the pool over active and waiting leases, capped at `want`.
    fn compute_targets(&mut self) {
        let ids = self.lease_ids();
        let mut remaining = self.pool;
        let mut open: Vec<u64> = ids.clone();
        for id in &ids {
            self.leases.get_mut(id).unwrap().target = 0;
        }
        loop {
            let wsum: u32 = open.iter().map(|id| self.leases[id].weight).sum();
            if open.is_empty() || wsum == 0 {
                break;
            }
            let capped: Vec<u64> = open
                .iter()
                .copied()
                .filter(|id| {
                    let l = &self.leases[id];
                    (l.want as u64) * (wsum as u64) <= (remaining as u64) * (l.weight as u64)
                })
                .collect();
            if capped.is_empty() {
                // Floor shares, then hand out the remainder in admission order.
                let mut left = remaining;
                for id in &open {
                    let l = self.leases.get_mut(id).unwrap();
                    l.target = remaining * l.weight as usize / wsum as usize;
                    left -= l.target;
                }
                for id in open.iter().cycle().take(open.len() * 2) {
                    if left == 0 {
                        break;
                    }
                    let l = self.leases.get_mut(id).unwrap();
                    if l.target < l.want {
                        l.target += 1;
                        left -= 1;
                    }
                }
                break;
            }
            for id in capped {
                let l = self.leases.get_mut(&id).unwrap();
                l.target = l.want;
                remaining -= l.want;
                open.retain(|x| *x != id);
            }
        }
    }

    /// One scheduling pass: tokens taken back from leases over their share, then the queue of
    /// waiting tasks and leases, then running leases' growth, against what the head leaves now,
    /// not before the pool resized or a task ended. So what comes back goes to the queue in order.
    fn pass(&mut self) {
        self.reclaim();
        self.compute_targets();
        for id in self.lease_ids() {
            if self.leases[&id].nested && !self.leases[&id].active() {
                self.admit_lease(id);
            }
        }
        self.schedule_tasks();
        self.grow();
    }

    /// A `nicely run` lease request (REQ). One from inside running work, a running task (an older
    /// `nicely run`: a newer one there runs on a private jobserver and asks nothing) or a running
    /// lease, is one that work waits on: queued behind work that waits for it, it would wait
    /// forever. So it is admitted first (`Lease::nested`).
    fn request(&mut self, id: u64, want: usize, c: String, stream: UnixStream) {
        let (rank, weight) = class(&c).unwrap();
        let client = peer_pid(&stream);
        let nested = client.is_some_and(|p| self.inside_running_work(p));
        self.seq += 1;
        self.leases.insert(
            id,
            Lease {
                rank,
                weight,
                class: c.clone(),
                want,
                granted: 0,
                target: 0,
                fifo: None,
                probe: None,
                path: PathBuf::new(),
                stream,
                pgid: None,
                done: false,
                seq: self.seq,
                asked: Instant::now(),
                taker: false,
                nested,
                client,
            },
        );
        self.log(format!(
            "\"ev\":\"request\",\"id\":{id},\"class\":\"{c}\",\"want\":{want},\"nested\":{nested}"
        ));
    }

    /// Whether `pid` descends from running work: a running task's wrapper or a running lease's
    /// requester.
    fn inside_running_work(&self, pid: i32) -> bool {
        let holder = |p: i32| {
            let task = |t: &Task| t.grant.is_some() && t.client == Some(p);
            let lease = |l: &Lease| l.active() && l.client == Some(p);
            self.tasks.values().any(task) || self.leases.values().any(lease)
        };
        ancestor(&proc_table(), pid, holder).is_some()
    }

    /// Leases in (priority, arrival) order.
    fn lease_ids(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.leases.keys().copied().collect();
        ids.sort_by_key(|id| (self.leases[id].rank, self.leases[id].seq));
        ids
    }

    /// Admits a waiting lease with its share, or as much of it as it may take now.
    fn admit_lease(&mut self, id: u64) {
        let l = &self.leases[&id];
        // Nested: its share may be 0 beside older waiters, but running work waits on it.
        let share = if l.nested { l.target.max(1) } else { l.target };
        let g = share.min(self.available(id));
        if g == 0 {
            return;
        }
        match self.open_fifo(id, g) {
            Ok(()) => {
                self.take(g);
                let l = &self.leases[&id];
                let (cls, want, waited) = (l.class.clone(), l.want, l.asked.elapsed().as_millis());
                self.log(format!(
                    "\"ev\":\"admit\",\"id\":{id},\"class\":\"{cls}\",\"want\":{want},\"granted\":{g},\"waited_ms\":{waited}"
                ));
            }
            Err(e) => {
                let l = self.leases.get_mut(&id).unwrap();
                let _ = writeln!(l.stream, "ERR {e}");
                let _ = l.stream.shutdown(std::net::Shutdown::Both);
            }
        }
    }

    /// Takes back free tokens from leases above their share.
    fn reclaim(&mut self) {
        self.compute_targets();
        let ids = self.lease_ids();
        // A lease is needy while it holds less than its share, whether it waits or runs.
        let needy = self.free < 0
            || ids
                .iter()
                .any(|id| self.leases[id].granted < self.leases[id].target);

        // Take back free tokens from leases above their share (never the implicit one), only for
        // a needy nicely: otherwise a lease topped up beyond its share would churn every tick.
        for id in &ids {
            if !needy {
                break;
            }
            let l = self.leases.get_mut(id).unwrap();
            let Some(f) = &mut l.fifo else { continue };
            let over = l.granted.saturating_sub(l.target.max(1));
            if over == 0 {
                continue;
            }
            let mut buf = vec![0u8; over];
            let n = f.read(&mut buf).unwrap_or(0);
            if n > 0 {
                l.granted -= n;
                self.free += n as isize;
                let g = l.granted;
                self.log(format!(
                    "\"ev\":\"reclaim\",\"id\":{id},\"n\":{n},\"granted\":{g}"
                ));
            }
            // A busy lease re-reads each released token at once, so a nonblocking read at a tick
            // almost never sees one. Queue a blocking reader alongside the lease's own processes.
            let l = self.leases.get_mut(id).unwrap();
            if !l.taker
                && l.granted > l.target.max(1)
                && let (Some(tx), Ok(mut f)) = (self.tx.clone(), File::open(&l.path))
            {
                l.taker = true;
                let id = *id;
                thread::spawn(move || {
                    let mut b = [0u8; 1];
                    if f.read(&mut b).unwrap_or(0) == 1 {
                        let _ = tx.send(Ev::Taken { id });
                    }
                });
            }
        }
    }

    /// After the queue: admits the waiting leases it left (behind a FIFO head, or an older
    /// `nicely run`'s), then tops up running ones, in (priority, arrival) order: to their share,
    /// then, once every lease has its share, up to what they want.
    fn grow(&mut self) {
        let ids = self.lease_ids();
        // Waiting leases first: a running one grows only after every waiting request's turn.
        for &id in &ids {
            if !self.leases[&id].active() {
                self.admit_lease(id);
            }
        }
        for beyond_share in [false, true] {
            if beyond_share && self.leases.values().any(|l| l.granted < l.target) {
                break;
            }
            for id in &ids {
                let avail = self.free_for_lease(*id);
                let l = self.leases.get_mut(id).unwrap();
                let Some(f) = &mut l.fifo else { continue };
                let cap = if beyond_share { l.want } else { l.target };
                let add = cap.saturating_sub(l.granted).min(avail);
                if add == 0 {
                    continue;
                }
                if f.write_all(&vec![b'+'; add]).is_ok() {
                    l.granted += add;
                    let g = l.granted;
                    self.take(add);
                    self.log(format!(
                        "\"ev\":\"grow\",\"id\":{id},\"n\":{add},\"granted\":{g}"
                    ));
                }
            }
        }
    }

    fn open_fifo(&mut self, id: u64, granted: usize) -> io::Result<()> {
        let path = runtime_dir().join(format!("l{id}.fifo"));
        let fifo = token_fifo(&path, granted)?;
        let probe = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&path)?;
        let l = self.leases.get_mut(&id).unwrap();
        writeln!(l.stream, "GRANT {granted} {}", path.display())?;
        l.granted = granted;
        l.fifo = Some(fifo);
        l.probe = Some(probe);
        l.path = path;
        Ok(())
    }

    /// A taker got a token: keep it for the pool if the lease is still over its share.
    fn taken(&mut self, id: u64) {
        let Some(l) = self.leases.get_mut(&id) else {
            return;
        };
        l.taker = false;
        if l.granted > l.target.max(1) {
            l.granted -= 1;
            self.free += 1;
            let g = l.granted;
            self.log(format!(
                "\"ev\":\"reclaim\",\"id\":{id},\"n\":1,\"granted\":{g},\"by\":\"taker\""
            ));
        } else if let Some(f) = &mut l.fifo {
            let _ = f.write_all(b"+");
        }
    }

    fn end(&mut self, id: u64) {
        let Some(mut l) = self.leases.remove(&id) else {
            return;
        };
        if l.taker {
            // Wake the taker; the lease's tokens are all credited below.
            if let Some(f) = &mut l.fifo {
                let _ = f.write_all(b"+");
            }
        }
        if l.active() {
            // Whatever was in flight comes back: the fifo dies with the lease.
            self.free += l.granted as isize;
            let _ = std::fs::remove_file(&l.path);
        }
        if !l.done
            && let Some(pg) = l.pgid
        {
            unsafe { libc::killpg(pg, libc::SIGTERM) };
        }
        let (g, done, pg) = (l.granted, l.done, l.pgid.unwrap_or(0));
        self.log(format!(
            "\"ev\":\"end\",\"id\":{id},\"reclaimed\":{g},\"clean\":{done},\"pgid\":{pg},\"free\":{}",
            self.free
        ));
    }

    fn status(&self) -> String {
        let mut s = format!(
            "pool {} (nominal {}) free {} reserve {} ambient {:.1}\n",
            self.pool, self.ctl.nominal, self.free, self.reserve, self.ctl.ambient
        );
        let mut tids: Vec<&u64> = self.tasks.keys().collect();
        tids.sort();
        for id in tids {
            let t = &self.tasks[id];
            let (cpus, mem) = t.grant.map_or((0, 0), |g| (g.cpus, g.mem));
            let state = if t.grant.is_some() {
                "running"
            } else {
                "waiting"
            };
            s += &format!(
                "task {id} {state} class {} cpus {}..{} mem/worker {} fixed {} -> cpus {cpus} mem {mem}\n",
                t.class, t.want.cpu_min, t.want.cpu_max, t.want.mem_per_worker, t.want.mem_fixed
            );
        }
        let mut ids: Vec<&u64> = self.leases.keys().collect();
        ids.sort();
        for id in ids {
            let l = &self.leases[id];
            let state = if l.active() { "active" } else { "waiting" };
            let infifo = l.free_in_fifo();
            s += &format!(
                "lease {id} {state} class {} want {} granted {} target {} in_use {}\n",
                l.class,
                l.want,
                l.granted,
                l.target,
                if l.active() { l.granted - infifo } else { 0 }
            );
        }
        s
    }

    fn state_line(&self) -> String {
        let leases: Vec<String> = self
            .leases
            .iter()
            .filter(|(_, l)| l.active())
            .map(|(id, l)| {
                format!(
                    "{{\"id\":{id},\"class\":\"{}\",\"granted\":{},\"in_use\":{}}}",
                    l.class,
                    l.granted,
                    l.granted - l.free_in_fifo()
                )
            })
            .collect();
        let waiting = self.leases.values().filter(|l| !l.active()).count()
            + self.tasks.values().filter(|t| t.grant.is_none()).count();
        let (busy, ours, in_use, psi) = self.sample;
        let psi = psi.map_or("null".to_string(), |p| p.to_string());
        format!(
            "\"ev\":\"state\",\"pool\":{},\"free\":{},\"waiting\":{waiting},\"busy\":{busy:.2},\"ours\":{ours:.2},\"in_use\":{in_use},\"ambient_ema\":{:.2},\"psi_some10\":{psi},\"mem_reserved\":{},\"mem_avail\":{},\"tasks\":[{}],\"leases\":[{}]",
            self.pool,
            self.free,
            self.ctl.ambient,
            self.reserved_mb(),
            (self.os_avail_mb)(),
            self.tasks
                .iter()
                .filter_map(|(id, t)| t.grant.map(|g| format!(
                    "{{\"id\":{id},\"class\":\"{}\",\"cpus\":{},\"mem\":{},\"rss_peak_mb\":{}}}",
                    t.class,
                    g.cpus,
                    g.mem,
                    t.peak_kb >> 10
                )))
                .collect::<Vec<_>>()
                .join(","),
            leases.join(",")
        )
    }
}

/// A WANT line's model: "serial:work:spread" per run, comma-separated; a malformed run is dropped.
fn parse_model(v: &str) -> Vec<(u64, u64, f64)> {
    v.split(',')
        .filter_map(|run| {
            let mut f = run.split(':');
            let (s, p, w) = (f.next()?, f.next()?, f.next()?);
            let w: f64 = w.parse().ok().filter(|w: &f64| w.is_finite())?;
            let (s, p): (u64, u64) = (s.parse().ok()?, p.parse().ok()?);
            // Exactly three fields, and a run that took some time: anything else is not ours.
            (f.next().is_none() && (s, p) != (0, 0)).then_some((s, p, w))
        })
        .collect()
}

fn client_thread(id: u64, stream: UnixStream, tx: mpsc::Sender<Ev>, live: Live) {
    let mut live = Some(live);
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut line = String::new();
    while reader.read_line(&mut line).map(|n| n > 0).unwrap_or(false) {
        if let Some(json) = line.strip_prefix("NESTED ") {
            if let Ok(record @ serde_json::Value::Object(_)) = serde_json::from_str(json) {
                let _ = tx.send(Ev::Nested { record });
            }
            line.clear();
            continue;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        let ev = match parts.as_slice() {
            ["REQ", n, c] => match (n.parse::<usize>(), class(c)) {
                (Ok(want), Some(_)) if want >= 1 => Some(Ev::Req {
                    id,
                    want,
                    class: c.to_string(),
                    stream: stream.try_clone().unwrap(),
                }),
                _ => {
                    let _ = writeln!(&stream, "ERR bad request");
                    None
                }
            },
            ["PGID", p] => p.parse().ok().map(|pgid| Ev::Pgid { id, pgid }),
            ["WANT", lo, hi, per, fixed, c, rest @ ..] => {
                let est_ms = rest.first().and_then(|v| v.parse().ok()).unwrap_or(0);
                let group = rest.get(1).map_or_else(String::new, |g| g.to_string());
                // Then optional key=value fields, %XX-encoded.
                let mut info = TaskInfo::default();
                for (k, v) in rest.iter().skip(2).filter_map(|f| f.split_once('=')) {
                    match k {
                        "task" => info.task = dec(v),
                        "run" => info.run = dec(v),
                        "thread" => info.thread = Some(dec(v)),
                        "pid" => info.pid = v.parse().ok(),
                        "enforce" => info.enforce = Some(dec(v)),
                        "hist" => info.hist_mb = v.parse().ok(),
                        "cores" => info.hist_cores = v.parse().ok().filter(|c: &f64| c.is_finite()),
                        "cap" => info.hist_cap = v.parse().ok().filter(|c: &f64| c.is_finite()),
                        "model" => info.model = parse_model(v),
                        "wait" => info.wait = v == "1",
                        _ => {}
                    }
                }
                // A client of another protocol (an old server meeting a new client, or the
                // reverse) must not be half-understood. Without proto= it is protocol 1.
                let proto = rest
                    .iter()
                    .find_map(|f| f.strip_prefix("proto="))
                    .map_or(Some(1), |v| v.parse::<u32>().ok());
                if proto != Some(identity::PROTOCOL) {
                    let _ = writeln!(
                        &stream,
                        "ERR protocol {} not supported: this server is nicely {} (protocol {}); stop it (kill {}) or use its binary",
                        rest.iter()
                            .find_map(|f| f.strip_prefix("proto="))
                            .unwrap_or("?"),
                        env!("CARGO_PKG_VERSION"),
                        identity::PROTOCOL,
                        std::process::id()
                    );
                    line.clear();
                    continue;
                }
                match (lo.parse(), hi.parse(), per.parse(), fixed.parse(), class(c)) {
                    (Ok(cpu_min), Ok(cpu_max), Ok(mem_per_worker), Ok(mem_fixed), Some(_))
                        if cpu_min >= 1 && cpu_max >= cpu_min =>
                    {
                        Some(Ev::Want {
                            id,
                            want: pool::Want {
                                cpu_min,
                                cpu_max,
                                mem_per_worker,
                                mem_fixed,
                            },
                            class: c.to_string(),
                            est_ms,
                            group,
                            info: Box::new(info),
                            stream: stream.try_clone().unwrap(),
                        })
                    }
                    _ => {
                        let _ = writeln!(&stream, "ERR bad request");
                        None
                    }
                }
            }
            ["DONE"] => Some(Ev::Done { id }),
            ["CPU", ms] => ms.parse().ok().map(|ms| Ev::Cpu { id, ms }),
            ["EXIT", rc, peak] => match (rc.parse(), peak.parse()) {
                (Ok(rc), Ok(peak_mb)) => Some(Ev::Exit { id, rc, peak_mb }),
                _ => None,
            },
            ["OOM", g, cap, peak] => match (g.parse(), cap.parse(), peak.parse()) {
                (Ok(grant_mb), Ok(cap_mb), Ok(peak_mb)) => Some(Ev::Oom {
                    id,
                    grant_mb,
                    cap_mb,
                    peak_mb,
                }),
                _ => None,
            },
            ["WATCH"] => {
                // A watcher (`nicely top`) reconnects when the server goes: it doesn't keep it up.
                live.take();
                Some(Ev::Watch {
                    stream: stream.try_clone().unwrap(),
                })
            }
            ["SHUTDOWN_IF_IDLE"] => {
                // The one asking doesn't keep the server up.
                live.take();
                Some(Ev::ShutdownIfIdle {
                    stream: stream.try_clone().unwrap(),
                })
            }
            ["STATUS"] => Some(Ev::Status {
                stream: stream.try_clone().unwrap(),
            }),
            _ => None,
        };
        if let Some(ev) = ev {
            let _ = tx.send(ev);
        }
        line.clear();
    }
    let _ = tx.send(Ev::Gone { id });
}

fn serve(mut s: Server) -> io::Result<()> {
    let dir = runtime_dir();
    std::fs::create_dir_all(&dir)?;
    std::fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
    let sock = sock_path();
    // One server per socket: a lock beside it, held for life, holding the server's pid.
    let mut lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(sock.with_extension("lock"))?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let e = format!("a server is already running on {}", sock.display());
        return Err(io::Error::other(e));
    }
    lock.set_len(0)?;
    write!(lock, "{}", std::process::id())?;
    let _ = std::fs::remove_file(&sock);
    let door = Door::bind(&sock)?;
    let log = std::env::var_os("NICELY_LOG")
        .map(|p| OpenOptions::new().create(true).append(true).open(p))
        .transpose()?;
    eprintln!(
        "nicely: serving {} tokens on {} (reserve {}, feedback {}, governed share >= {}, baseline {})",
        s.pool,
        sock.display(),
        s.reserve,
        s.feedback,
        s.ctl.floor,
        s.ctl.baseline
    );

    let (tx, rx) = mpsc::channel();
    {
        let tx = tx.clone();
        let door = door.clone();
        thread::spawn(move || {
            let mut id = 0u64;
            loop {
                match door.accept() {
                    Ok((stream, live)) => {
                        id += 1;
                        let tx = tx.clone();
                        thread::spawn(move || client_thread(id, stream, tx, live));
                    }
                    Err(e) => {
                        eprintln!("nicely: accept: {e}");
                        thread::sleep(Duration::from_millis(100));
                    }
                }
            }
        });
    }

    {
        let tx = tx.clone();
        thread::spawn(move || {
            loop {
                thread::sleep(Duration::from_secs(1));
                if tx.send(Ev::Tick).is_err() {
                    return;
                }
            }
        });
    }
    s.log = log;
    s.events = Some(state_dir());
    s.tx = Some(tx.clone());
    identity::write(&identity::mine(&sock)?)?;
    // SIGTERM / SIGINT / SIGHUP: a clean exit, like going idle.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        signal_hook::flag::register(sig, stop.clone())?;
    }
    let mut last_state = Instant::now();
    loop {
        if stop.load(std::sync::atomic::Ordering::Relaxed) {
            leave(&sock);
            return Ok(());
        }
        // A connected client (a wrapper about to ask, `nicely top`) is activity too.
        if !door.quiet() {
            s.idle_since = None;
        } else if s.idle_expired(Instant::now())
            && let Some(_held) = try_leave(&sock, &door)
        {
            left();
            return Ok(());
        }
        match rx.recv_timeout(TICK) {
            Ok(Ev::Req {
                id,
                want,
                class: c,
                stream,
            }) => s.request(id, want, c, stream),
            Ok(Ev::Pgid { id, pgid }) => {
                if let Some(l) = s.leases.get_mut(&id) {
                    l.pgid = Some(pgid);
                }
                if let Some(t) = s.tasks.get_mut(&id) {
                    t.pgid = Some(pgid);
                }
            }
            Ok(Ev::Want {
                id,
                want,
                class: c,
                est_ms,
                group,
                info,
                stream,
            }) => {
                s.seq += 1;
                let rank = class(&c).unwrap().0;
                // A request without a group is a run of its own.
                let group = if group.is_empty() {
                    format!("#{id}")
                } else {
                    group
                };
                s.event(serde_json::json!({
                    "ev": "want", "id": id, "class": c,
                    "cpus": format!("{}..{}", want.cpu_min, want.cpu_max),
                    "mem_per_worker": want.mem_per_worker, "mem": want.mem_fixed, "group": group,
                    "run": info.run, "task": info.task, "est_ms": est_ms,
                }));
                let t = Task {
                    client: peer_pid(&stream),
                    want,
                    rank,
                    class: c,
                    grant: None,
                    stream,
                    pgid: None,
                    done: false,
                    peak_kb: 0,
                    cpu_ms: None,
                    seq: s.seq,
                    asked: Instant::now(),
                    est_ms,
                    started: None,
                    group,
                    info: *info,
                    blocked: None,
                    rec: Default::default(),
                };
                s.tasks.insert(id, t);
                s.join_group(id);
            }
            Ok(Ev::Done { id }) => {
                if let Some(l) = s.leases.get_mut(&id) {
                    l.done = true;
                }
                if let Some(t) = s.tasks.get_mut(&id) {
                    t.done = true;
                }
            }
            Ok(Ev::Gone { id }) => {
                s.end(id);
                s.end_task(id);
            }
            Ok(Ev::Taken { id }) => s.taken(id),
            Ok(Ev::Oom {
                id,
                grant_mb,
                cap_mb,
                peak_mb,
            }) => {
                if let Some(t) = s.tasks.get_mut(&id) {
                    t.rec.oom = true;
                }
                let (run, task) = s
                    .tasks
                    .get(&id)
                    .map(|t| (t.info.run.clone(), t.info.task.clone()))
                    .unwrap_or_default();
                s.event(serde_json::json!({
                    "ev": "oom", "id": id, "run": run, "task": task,
                    "grant_mb": grant_mb, "cap_mb": cap_mb, "peak_mb": peak_mb,
                }));
            }
            Ok(Ev::Watch { stream }) => s.watch(stream),
            Ok(Ev::Tick) => {
                s.on_tick();
                s.finish_runs(Instant::now());
                s.maybe_sample(now_ms() as u64);
            }
            Ok(Ev::Nested { record }) => s.record("task", record),
            Ok(Ev::Cpu { id, ms }) => {
                if let Some(t) = s.tasks.get_mut(&id) {
                    t.rec.cpu_ms = Some(ms);
                }
            }
            Ok(Ev::Exit { id, rc, peak_mb }) => {
                if let Some(t) = s.tasks.get_mut(&id) {
                    t.rec.exit = Some(rc);
                    t.rec.peak_mb = Some(peak_mb);
                }
            }
            Ok(Ev::Status { mut stream }) => {
                let _ = stream.write_all(s.status().as_bytes());
                let _ = stream.shutdown(std::net::Shutdown::Both);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Ok(Ev::ShutdownIfIdle { mut stream }) => {
                // Only with nothing granted or waiting: never pull the rug from under a task.
                if s.idle()
                    && let Some(_held) = try_leave(&sock, &door)
                {
                    let _ = writeln!(stream, "BYE");
                    left();
                    return Ok(());
                }
                let _ = writeln!(stream, "BUSY");
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
        }
        s.pass();
        if last_state.elapsed() >= Duration::from_secs(1) {
            last_state = Instant::now();
            if s.log.is_some() {
                let line = s.state_line();
                s.log(line);
            }
            s.publish();
        }
    }
}

/// A clean exit: the socket and the identity file go, so the next client starts a new server.
fn leave(sock: &std::path::Path) {
    let _ = std::fs::remove_file(sock);
    left();
}

fn left() {
    identity::remove_if_mine();
    eprintln!("nicely: server exiting");
}

/// The server's socket and who is on it. Connections are accepted only under `gate`, so a check
/// under it sees every client: accepted and not yet closed (`live`), or still in the backlog.
struct Door {
    listener: UnixListener,
    gate: std::sync::Mutex<()>,
    live: std::sync::atomic::AtomicUsize,
}

/// An accepted connection, counted until it's dropped.
struct Live(std::sync::Arc<Door>);

impl Drop for Live {
    fn drop(&mut self) {
        self.0
            .live
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Door {
    fn bind(sock: &std::path::Path) -> io::Result<std::sync::Arc<Door>> {
        let listener = UnixListener::bind(sock)?;
        // Accepting polls first, so it never blocks while holding the gate.
        listener.set_nonblocking(true)?;
        Ok(std::sync::Arc::new(Door {
            listener,
            gate: std::sync::Mutex::new(()),
            live: std::sync::atomic::AtomicUsize::new(0),
        }))
    }

    /// Whether a connection is waiting in the backlog, within `ms` (-1: until one is).
    fn waiting(&self, ms: i32) -> bool {
        let mut p = libc::pollfd {
            fd: self.listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        unsafe { libc::poll(&mut p, 1, ms) > 0 && p.revents & libc::POLLIN != 0 }
    }

    /// Waits for a client and accepts it.
    fn accept(self: &std::sync::Arc<Self>) -> io::Result<(UnixStream, Live)> {
        loop {
            self.waiting(-1);
            let _g = self.gate.lock().unwrap();
            match self.listener.accept() {
                Ok((stream, _)) => {
                    // macOS hands the listener's O_NONBLOCK on to the connection.
                    stream.set_nonblocking(false)?;
                    self.live.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    return Ok((stream, Live(self.clone())));
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e),
            }
        }
    }

    /// No client connected, and none waiting to be.
    fn quiet(&self) -> bool {
        let _g = self.gate.lock().unwrap();
        self.live.load(std::sync::atomic::Ordering::SeqCst) == 0 && !self.waiting(0)
    }
}

/// Leaves the socket only if nobody is on it or about to be, and returns the wrappers' start lock
/// (if its directory is still there), to hold until this server is gone: a wrapper that finds no
/// socket then waits for that, instead of starting a server that can't take the socket yet. The
/// socket is moved aside rather than removed first, so it can be put back if a client got in
/// meanwhile.
fn try_leave(sock: &std::path::Path, door: &Door) -> Option<Option<File>> {
    // Without its directory (removed at logout, say) there's no start lock to hold: nobody can
    // start a server there either.
    let start = File::create(sock.with_extension("start")).ok();
    if let Some(f) = &start
        && unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0
    {
        return None; // a wrapper is starting or connecting
    }
    let aside = sock.with_extension("leaving");
    match std::fs::rename(sock, &aside) {
        Ok(()) if !door.quiet() => {
            let _ = std::fs::rename(&aside, sock);
            return None;
        }
        Ok(()) => {
            let _ = std::fs::remove_file(&aside);
        }
        // The socket is gone (a tmp cleaner, say): nobody new can connect, so leave once quiet.
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if !door.quiet() {
                return None;
            }
        }
        Err(_) => return None,
    }
    Some(start)
}

/// A jobserver fifo at `path` holding `tokens` minus the implicit one. The returned read+write,
/// nonblocking handle keeps its bytes alive while it's open.
fn token_fifo(path: &std::path::Path, tokens: usize) -> io::Result<File> {
    let _ = std::fs::remove_file(path);
    let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
    if unsafe { libc::mkfifo(c.as_ptr(), 0o600) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let filled = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .and_then(|mut f| f.write_all(&vec![b'+'; tokens - 1]).map(|()| f));
    if filled.is_err() {
        let _ = std::fs::remove_file(path);
    }
    filled
}

/// MAKEFLAGS for the jobserver fifo at `path`, and the descriptor it names, opened on the fifo and
/// inherited by the command (keep it open until the command has started). GNU Make 3.81 (macOS's)
/// reads only `--jobserver-fds=R,W`. GNU Make 4.4 and the `jobserver` crate take the last
/// `--jobserver-auth`, and Ninja reads only its `fifo:` form, so that comes last. MAKEFLAGS is
/// split on whitespace, though (GNU Make cuts `fifo:PATH` at a space, and Cargo then runs a
/// jobserver of its own), so a path with any is named by descriptor there too. GNU Make 4.2 and
/// 4.3 refuse the fifo form; the README's Limits has the readers this suits.
fn jobserver_flags(path: &std::path::Path) -> io::Result<(String, File)> {
    let f = OpenOptions::new().read(true).write(true).open(path)?;
    let n = f.as_raw_fd();
    if unsafe { libc::fcntl(n, libc::F_SETFD, 0) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let spaced = path
        .as_os_str()
        .as_encoded_bytes()
        .iter()
        .any(u8::is_ascii_whitespace);
    let auth = if spaced {
        format!("{n},{n}")
    } else {
        format!("fifo:{}", path.display())
    };
    Ok((
        format!("-j --jobserver-fds={n},{n} --jobserver-auth={auth}"),
        f,
    ))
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

/// Sends REQ and blocks until GRANT. Returns (granted, fifo path, reader).
fn request(n: usize, class: &str) -> (UnixStream, usize, String) {
    let mut s = connect();
    writeln!(s, "REQ {n} {class}").unwrap();
    let mut line = String::new();
    BufReader::new(s.try_clone().unwrap())
        .read_line(&mut line)
        .unwrap();
    match parse_grant(&line) {
        Some((g, path)) => (s, g, path),
        None => {
            eprintln!("nicely: server refused: {}", line.trim());
            exit(70)
        }
    }
}

/// `GRANT <tokens> <fifo path>`: the path is the rest of the line, spaces and all.
fn parse_grant(line: &str) -> Option<(usize, String)> {
    let (g, path) = line
        .strip_prefix("GRANT ")?
        .trim_end_matches(['\n', '\r'])
        .split_once(' ')?;
    Some((g.parse().ok()?, path.to_string()))
}

/// Where a `nicely run`'s tokens come from.
enum Tokens {
    /// A lease from the server: its connection (PGID and DONE go up it), tokens and fifo.
    Lease(UnixStream, usize, String),
    /// Inside a governed task: a fifo of its own (the handle keeping it alive), tokens and path.
    Private(File, usize, PathBuf),
}

/// Gets `nicely run`'s tokens. Inside a governed task (`private`: the fifo to make) they're its
/// own: up to `n`, never more than `bound` (the enclosing task's grant, else the available CPUs),
/// with no lease. The task's grant and history already cover its process tree, and queueing at
/// the server while that task holds CPUs is hold-and-wait. Otherwise `ask` requests a lease.
fn tokens(
    n: usize,
    class: &str,
    private: Option<&std::path::Path>,
    bound: usize,
    ask: impl FnOnce(usize, &str) -> (UnixStream, usize, String),
) -> Tokens {
    let Some(path) = private else {
        let (s, granted, path) = ask(n, class);
        return Tokens::Lease(s, granted, path);
    };
    let n = n.min(bound.max(1));
    match token_fifo(path, n) {
        Ok(f) => Tokens::Private(f, n, path.to_path_buf()),
        Err(e) => {
            eprintln!("nicely: cannot make a jobserver at {}: {e}", path.display());
            exit(70)
        }
    }
}

/// `cpus`: the CPUs available (the test machine's, when fixed).
fn run(n: usize, class: &str, cmd: &[String], cpus: usize) -> i32 {
    let t0 = Instant::now();
    let bound = std::env::var("NICELY_CPUS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(cpus);
    // A process that outlived its task still has NICELY_PARENT: lease from the server instead, and
    // say so. (The task's nested server takes a connection that sends nothing as a bad request.)
    let parent = std::env::var_os("NICELY_PARENT");
    let stale = parent
        .as_ref()
        .is_some_and(|p| UnixStream::connect(p).is_err());
    if stale {
        eprintln!(
            "nicely: no task serves NICELY_PARENT={}: asking the server instead",
            std::path::Path::new(parent.as_ref().unwrap()).display()
        );
    }
    // Named after the enclosing task's socket: that task removes it when it ends, whatever
    // becomes of us.
    let private = parent.filter(|_| !stale).map(|mut p| {
        p.push(format!("-r{}.fifo", std::process::id()));
        PathBuf::from(p)
    });
    let (lease, _private, granted, path) =
        match tokens(n, class, private.as_deref(), bound, request) {
            Tokens::Lease(s, granted, path) => (Some(s), None, granted, PathBuf::from(path)),
            Tokens::Private(f, granted, path) => (None, Some(f), granted, path),
        };
    if std::env::var_os("NICELY_VERBOSE").is_some() {
        eprintln!(
            "nicely: granted {granted}/{n} ({class}) after {:?}: {}",
            t0.elapsed(),
            path.display()
        );
    }
    let (flags, _fd) = jobserver_flags(&path).unwrap_or_else(|e| {
        eprintln!(
            "nicely: cannot open the jobserver at {}: {e}",
            path.display()
        );
        exit(70) // a private fifo goes when the enclosing task ends
    });
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..])
        .env("MAKEFLAGS", &flags)
        .env("CARGO_MAKEFLAGS", &flags)
        .env_remove("MFLAGS")
        .env("NICELY_GRANTED", granted.to_string());
    if stale {
        c.env_remove("NICELY_PARENT"); // so wrappers under it ask the server too
    }
    // Inside a task the command stays in our process group, the task's: the task's own teardown
    // (the server's stop of its group, the watchdog, its scope) reaches it whatever becomes of us.
    let rc = supervise(
        c,
        private.is_none(),
        |_| {},
        |line| {
            if let Some(s) = &lease {
                let _ = writeln!(&*s, "{line}");
            }
        },
    )
    .0;
    if let Some(p) = &private {
        let _ = std::fs::remove_file(p);
    }
    rc
}

/// Runs the command, reports it, passes signals on, says DONE at exit.
///
/// With `own_group`, the command leads a process group of its own, and the signals we get go to
/// that group. If the command dies by a signal we didn't pass on, it was cancelled: the rest of
/// its group is sent SIGTERM before DONE, so nothing it started outlives its grant.
///
/// Without, the command joins our group (an enclosing task's), where the task's own signals reach
/// it, so we mustn't pass those on again. If we lead the group we can't leave it: we catch nothing,
/// and a signal at us alone ends us, so the wrapper above, seeing its task's process killed by a
/// signal it didn't send, stops the group. Otherwise we leave the group once the command is in it,
/// and pass on to the command what still reaches us, which is then only what's sent to us.
pub(crate) fn supervise(
    mut c: Command,
    own_group: bool,
    on_spawn: impl FnOnce(i32),
    mut report: impl FnMut(&str),
) -> (i32, bool) {
    let lead = unsafe { libc::getpgrp() == libc::getpid() };
    // Caught from before it starts, so a signal while it does is passed on, not lost.
    let mut signals = (own_group || !lead).then(|| {
        signal_hook::iterator::Signals::new([libc::SIGINT, libc::SIGTERM, libc::SIGHUP]).unwrap()
    });
    if own_group {
        c.process_group(0);
    }
    let mut child = c.spawn().unwrap_or_else(|e| {
        eprintln!("nicely: {:?}: {e}", c.get_program());
        exit(127)
    });
    if !own_group && !lead {
        unsafe { libc::setpgid(0, 0) };
    }
    let pgid = child.id() as i32;
    report(&format!("PGID {pgid}"));
    on_spawn(pgid);

    // Whether it was told to stop: then it never finished its work, whatever it exits with.
    let stopped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let told = stopped.clone();
    thread::spawn(move || {
        for sig in signals.iter_mut().flat_map(|s| s.forever()) {
            told.store(true, std::sync::atomic::Ordering::Relaxed);
            if own_group {
                unsafe { libc::killpg(pgid, sig) };
            } else {
                unsafe { libc::kill(pgid, sig) };
            }
        }
    });
    let status = child.wait().unwrap();
    // Told before it exited: a signal after that (while it says DONE) came too late to matter.
    let stopped = stopped.load(std::sync::atomic::Ordering::Relaxed);
    if own_group && status.signal().is_some() && !stopped {
        unsafe { libc::killpg(pgid, libc::SIGTERM) };
    }
    report("DONE");
    let rc = match (status.code(), status.signal()) {
        (Some(c), _) => c,
        (None, Some(sig)) => 128 + sig,
        _ => 1,
    };
    (rc, stopped)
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
        "usage: nicely serve [--pool N] [--reserve R] [--feedback] [--baseline B] [--mem-budget MB] [--sched fifo|easy|group] [--idle-exit SECS]\n       nicely [--cpus N|A..B] [--mem-per-worker SIZE] [--mem SIZE] [--class C] [--key K] -- CMD... ({{cpus}} {{workers}} {{mem}})\n       nicely top\n       nicely status [--json|--brief]\n       nicely sample [SECS]\n       nicely cpu ROOT_PID...\n       nicely run [-n N] [--class interactive|gate|background] -- CMD...\n       nicely bench [ITERS]"
    );
    exit(64)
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
            let (mut easy, mut grouped) = (false, false);
            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--pool" => pool = num(i + 1) as usize,
                    "--reserve" => reserve = Some(num(i + 1) as usize),
                    "--baseline" => baseline = num(i + 1),
                    "--mem-budget" => budget = Some(num(i + 1) as usize),
                    "--idle-exit" => idle_exit = num(i + 1),
                    // Retired: the governed share's floor is half the machine (see Ctl). Accepted so
                    // a machine's NICELY_SERVE_ARGS from an older version still starts a server.
                    "--floor" => {
                        let _ = num(i + 1);
                        eprintln!(
                            "nicely serve: --floor is ignored; the governed share is at least half the machine"
                        );
                    }
                    "--sched" => match args.get(i + 1).map(String::as_str) {
                        Some("easy") => easy = true,
                        Some("group") => (easy, grouped) = (true, true),
                        Some("fifo") => easy = false,
                        _ => usage(),
                    },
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
            let mut s = Server::new(pool, reserve.unwrap_or((pool / 8).max(1)));
            s.ctl = Ctl::new(pool, baseline);
            s.feedback = feedback;
            s.easy = easy;
            s.grouped = grouped;
            s.idle_exit = (idle_exit > 0.0).then(|| Duration::from_secs_f64(idle_exit));
            if let Some(b) = budget {
                s.mem_budget = b;
            }
            if let Err(e) = serve(s) {
                eprintln!("nicely: {e}");
                exit(1)
            }
        }
        Some("run") => {
            // As the off path does: a test's fixed machine, not the host.
            let cpus = machine::from_env().ok().flatten().map_or(nproc, |m| m.cpus);
            let (mut n, mut cls) = (cpus, "gate".to_string());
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
            exit(run(n, &cls, &args[i + 1..], cpus))
        }
        // The server's own binary reads its state: it speaks that server's protocol.
        Some("status" | "top")
            if std::env::var_os("NICELY_HANDOFF").is_none()
                && let Some(id) = wrapper::other_server(&sock_path()) =>
        {
            exit(wrapper::exec_server_binary(&id))
        }
        Some("status") if args.get(1).map(String::as_str) == Some("--json") => {
            // The first line of a WATCH stream is a snapshot.
            let mut s = connect();
            writeln!(s, "WATCH").unwrap();
            let mut line = String::new();
            BufReader::new(s).read_line(&mut line).unwrap();
            match serde_json::from_str(&line) {
                Ok(snapshot::Line::Snapshot(snap)) => {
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
        }
        Some(a) if a.starts_with("--") => exit(wrapper::main(&args, nproc)),
        Some("cpu") => {
            // Every 5 s until the roots are gone: busy cores machine-wide, cores of the roots' trees.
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
            // Busy cores machine-wide once a second: run it on an idle machine for --baseline.
            let secs: usize = args.get(1).and_then(|v| v.parse().ok()).unwrap_or(30);
            let mut v = Vec::with_capacity(secs);
            for _ in 0..secs {
                let b0 = machine_busy();
                thread::sleep(Duration::from_secs(1));
                let r = machine_busy() - b0;
                println!("busy_cores {r:.2} psi_some10 {:?}", psi_some10());
                v.push(r);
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

    /// A server on a fixed machine: 64 GB available, a 16 GB budget. A test that needs other
    /// numbers sets them; none depends on the host's memory.
    fn server(pool: usize, reserve: usize) -> Server {
        let mut s = Server::new(pool, reserve);
        s.os_avail_mb = || 64_000;
        s.mem_budget = 16_000;
        s
    }

    fn lease(rank: u8, weight: u32, want: usize, seq: u64) -> Lease {
        Lease {
            rank,
            weight,
            class: String::new(),
            want,
            granted: 0,
            target: 0,
            fifo: None,
            probe: None,
            path: PathBuf::new(),
            stream: UnixStream::pair().unwrap().0,
            pgid: None,
            done: false,
            seq,
            asked: Instant::now(),
            taker: false,
            nested: false,
            client: None,
        }
    }

    fn targets(pool: usize, ls: Vec<Lease>) -> Vec<usize> {
        let mut s = server(pool, 0);
        for (i, l) in ls.into_iter().enumerate() {
            s.leases.insert(i as u64, l);
        }
        s.compute_targets();
        (0..s.leases.len() as u64)
            .map(|i| s.leases[&i].target)
            .collect()
    }

    #[test]
    fn nicely_run_sends_no_lease_request_under_a_governed_task() {
        let (_g, dir) = rt_dir("run");
        let asked = |_: usize, _: &str| -> (UnixStream, usize, String) {
            panic!("asked the server for a lease")
        };
        // Its own -n, bounded by the enclosing task's grant (NICELY_CPUS, else the cores), in the
        // fifo it was given.
        let at = runtime_dir().join("n1.sock-r2.fifo");
        for (n, bound, want) in [(2, 4, 2), (8, 4, 4)] {
            let Tokens::Private(mut fifo, got, path) = tokens(n, "gate", Some(&at), bound, asked)
            else {
                panic!("not a private jobserver")
            };
            assert_eq!((got, &path), (want, &at));
            // The command has the implicit token; the fifo holds the rest.
            let mut buf = [0u8; 16];
            assert_eq!(fifo.read(&mut buf).unwrap(), want - 1);
        }
        // Outside a governed task it asks the server, for its whole -n.
        let mut conn = Some(UnixStream::pair().unwrap().0);
        let t = tokens(8, "gate", None, 4, |n, class| {
            assert_eq!((n, class), (8, "gate"));
            (conn.take().unwrap(), 8, "l1.fifo".into())
        });
        assert!(matches!(t, Tokens::Lease(_, 8, _)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_token_fifo_that_cannot_be_filled_is_removed() {
        let (_g, dir) = rt_dir("fill");
        let path = runtime_dir().join("big.fifo");
        // More bytes than any fifo buffers: the nonblocking write can't finish.
        assert!(token_fifo(&path, 1 << 20).is_err());
        assert!(!path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_jobserver_is_published_as_inherited_descriptors_and_as_its_fifo_when_it_can_be() {
        // A dir of its own, without whitespace whatever TMPDIR has.
        let dir = PathBuf::from("/tmp").join(format!("nicely-flags-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // Descriptors always: GNU Make 3.81 (macOS's) reads only --jobserver-fds. The fifo last,
        // where a path can be published (MAKEFLAGS is split on spaces): GNU Make 4.4 and the
        // jobserver crate take the last --jobserver-auth, and Ninja reads only the fifo form.
        let plain = dir.join("plain.fifo");
        let spaced = dir.join("a b.fifo");
        for path in [&plain, &spaced] {
            let _keep = token_fifo(path, 2).unwrap();
            let (flags, mut fd) = jobserver_flags(path).unwrap();
            let n = fd.as_raw_fd();
            let auth = if path == &plain {
                format!("fifo:{}", plain.display())
            } else {
                format!("{n},{n}")
            };
            assert_eq!(
                flags,
                format!("-j --jobserver-fds={n},{n} --jobserver-auth={auth}")
            );
            // The child inherits it, and it reads the fifo's token.
            let fl = unsafe { libc::fcntl(n, libc::F_GETFD) };
            assert_eq!(fl & libc::FD_CLOEXEC, 0);
            let mut b = [0u8; 1];
            assert_eq!(fd.read(&mut b).unwrap(), 1);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_grant_names_its_fifo_with_the_rest_of_the_line() {
        // The server's runtime dir may have spaces in it.
        assert_eq!(
            parse_grant("GRANT 2 /tmp/server space/nicely-501/l1.fifo\n"),
            Some((2, "/tmp/server space/nicely-501/l1.fifo".to_string()))
        );
        assert_eq!(
            parse_grant("GRANT 2 /run/l1.fifo"),
            Some((2, "/run/l1.fifo".into()))
        );
        assert_eq!(parse_grant("ERR busy"), None);
        assert_eq!(parse_grant("GRANT x /run/l1.fifo"), None);
    }

    pub(crate) static ENV: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// A private runtime dir for fifos; holds the env lock while the test runs.
    fn rt_dir(tag: &str) -> (std::sync::MutexGuard<'static, ()>, PathBuf) {
        let g = ENV.lock().unwrap_or_else(|e| e.into_inner());
        let dir = std::env::temp_dir().join(format!("nicely-{tag}-{}", std::process::id()));
        unsafe { std::env::set_var("XDG_RUNTIME_DIR", &dir) };
        std::fs::create_dir_all(runtime_dir()).unwrap();
        (g, dir)
    }

    /// Drives the controller with a constant raw ambient for `n` one-second samples.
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
        let mut c = Ctl::new(14, 0.0);
        let mut pool = 14;
        // 5 ungoverned busy threads: nothing happens before the shrink dwell, then 14 - 5 = 9.
        let ch = drive(&mut c, &mut pool, 5.0, 120);
        assert!(ch[0].0 + 1 >= SHRINK_DWELL as usize, "{ch:?}");
        assert_eq!(pool, 9);
        // Outside load is one more tenant: two tenants, so governed work keeps half the cores
        // however much the outside wants (10 or 20 busy threads).
        drive(&mut c, &mut pool, 10.0, 120);
        assert_eq!(pool, 7);
        assert!(drive(&mut c, &mut pool, 20.0, 60).is_empty());
        assert_eq!(pool, 7);
        // Ambient gone: back to the nominal size, growth slower than shrinking.
        let ch = drive(&mut c, &mut pool, 0.0, 300);
        assert_eq!(pool, 14);
        assert!(ch[0].0 + 1 >= GROW_DWELL as usize, "{ch:?}");
    }

    #[test]
    fn without_outside_load_the_pool_is_the_whole_machine() {
        let mut c = Ctl::new(24, 0.0);
        let mut pool = 24;
        assert!(drive(&mut c, &mut pool, 0.0, 300).is_empty());
        assert_eq!((pool, c.target()), (24, 24));
    }

    #[test]
    fn feedback_settles_under_noise() {
        // Ambient 3 +- 1.5 per sample for ~33 min: the pool steps down and then never reverses.
        let mut c = Ctl::new(14, 0.0);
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
        // Bursts of 100 busy cores lasting 1-2 samples, every 6 s, over an idle background
        // (seen on a busy laptop): the pool never moves.
        let mut c = Ctl::new(14, 0.0);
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
        let mut c = Ctl::new(14, 2.5);
        let mut pool = 14;
        assert!(drive(&mut c, &mut pool, 2.5, 120).is_empty());
    }

    #[test]
    fn interactive_borrows_within_reserve_and_releases_repay_first() {
        let (_g, dir) = rt_dir("t1");
        let mut peers = vec![];
        let mut add = |s: &mut Server, id: u64, rank: u8, weight: u32, want: usize| {
            let (a, b) = UnixStream::pair().unwrap();
            peers.push(b);
            let mut l = lease(rank, weight, want, id);
            l.stream = a;
            s.leases.insert(id, l);
        };
        let total = |s: &Server| s.leases.values().map(|l| l.granted).sum::<usize>();
        for reserve in [0, 1, 2] {
            let mut s = server(4, reserve);
            add(&mut s, 1, 2, 1, 4);
            s.pass();
            assert_eq!((s.leases[&1].granted, s.free), (4, 0));
            // Its workers hold every token: nothing sits free in the fifo.
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&s.leases[&1].path)
                .unwrap();
            f.read_exact(&mut [0u8; 3]).unwrap();
            add(&mut s, 2, 0, 4, 2);
            add(&mut s, 3, 0, 4, 2);
            s.pass();
            if reserve == 0 {
                assert!(!s.leases[&2].active() && !s.leases[&3].active());
                continue;
            }
            // The first interactive lease starts at once with up to `reserve` tokens on credit; the
            // pool is never overcommitted by more than the reserve.
            assert!(s.leases[&2].active() && !s.leases[&3].active());
            assert_eq!(s.leases[&2].granted, reserve);
            assert_eq!((s.free, total(&s)), (-(reserve as isize), 4 + reserve));
            // A token the background lease releases repays the debt; then the next one can borrow.
            f.write_all(b"+").unwrap();
            s.pass();
            assert_eq!(s.leases[&1].granted, 3);
            assert!(s.leases[&3].active());
            assert_eq!((s.free, total(&s)), (-(reserve as isize), 4 + reserve));
        }
        drop(peers);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shrinking_takes_back_only_free_tokens_and_counts_the_rest_as_debt() {
        let (_g, dir) = rt_dir("t2");
        let (a, _b) = UnixStream::pair().unwrap();
        let mut s = server(8, 0);
        let mut l = lease(1, 2, 8, 1);
        l.stream = a;
        s.leases.insert(1, l);
        s.pass();
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&s.leases[&1].path)
            .unwrap();
        f.read_exact(&mut [0u8; 5]).unwrap(); // 6 busy (5 + implicit), 2 free in the fifo
        s.resize(4);
        s.pass();
        // The 2 free come back at once; the other 2 over the new size are debt until released.
        assert_eq!((s.leases[&1].granted, s.free), (6, -2));
        f.write_all(b"++").unwrap();
        s.pass();
        assert_eq!((s.leases[&1].granted, s.free), (4, 0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cpu_counts_a_lease_tree_including_reaped_children() {
        // A shell (the lease's root) runs `yes` for ~1 s, reaps it, writes its children's CPU time as
        // the shell itself counts it (`times`), and stays alive until told to go, or until this test
        // process is gone (an assertion failed first). Whatever the machine's load, the tree
        // measured from outside must match that.
        let out = std::env::temp_dir().join(format!("nicely-times-{}", std::process::id()));
        let script = format!(
            "yes > /dev/null & Y=$!; sleep 1; kill $Y; wait $Y 2>/dev/null; times > \"{o}.tmp\"; mv \"{o}.tmp\" \"{o}\"; \
             while [ ! -e \"{o}.go\" ] && kill -0 {me} 2>/dev/null; do sleep 0.02; done",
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
        // The shell has reaped `yes` and written its count: sample while it waits.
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
        // "0m0.512s 0m0.004s": children's user and system time.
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

    #[test]
    fn under_memory_pressure_new_grants_get_no_memory() {
        let mut s = server(8, 0);
        s.mem_budget = 4000;
        let mut peers = vec![];
        let mut task = |s: &mut Server, id: u64, mem_fixed: usize| {
            let (a, b) = UnixStream::pair().unwrap();
            peers.push(b);
            let want = pool::Want {
                cpu_min: 1,
                cpu_max: 1,
                mem_per_worker: 0,
                mem_fixed,
            };
            s.seq += 1;
            s.tasks.insert(
                id,
                Task {
                    client: None,
                    want,
                    rank: 1,
                    class: "gate".into(),
                    grant: None,
                    stream: a,
                    pgid: None,
                    done: false,
                    peak_kb: 0,
                    cpu_ms: None,
                    seq: s.seq,
                    asked: Instant::now(),
                    est_ms: 0,
                    started: None,
                    group: String::new(),
                    info: TaskInfo::default(),
                    blocked: None,
                    rec: Default::default(),
                },
            );
        };
        task(&mut s, 1, 500);
        s.schedule_tasks();
        assert!(s.tasks[&1].grant.is_some());
        s.mem_pressured = true;
        task(&mut s, 2, 500); // wants memory: waits while the machine is under pressure
        task(&mut s, 3, 0); // wants none: still runs
        s.schedule_tasks();
        assert!(s.tasks[&2].grant.is_none());
        s.tasks.remove(&2);
        s.schedule_tasks();
        assert!(s.tasks[&3].grant.is_some());
        drop(peers);
    }

    /// An EASY-mode server: head reservation, backfill.
    fn easy(pool: usize, budget: usize) -> Server {
        let mut s = server(pool, 0);
        s.mem_budget = budget;
        s.easy = true;
        s
    }

    /// A rigid task `cpus` wide with `mem` MB, expected to take `est` s (0 = unknown). `ran`: already
    /// running for that many seconds (else waiting).
    #[allow(clippy::too_many_arguments)]
    fn easy_task(
        s: &mut Server,
        peers: &mut Vec<UnixStream>,
        id: u64,
        rank: u8,
        cpus: usize,
        mem: usize,
        est: u64,
        ran: Option<u64>,
    ) {
        let want = pool::Want {
            cpu_min: cpus,
            cpu_max: cpus,
            mem_per_worker: 0,
            mem_fixed: mem,
        };
        add_task(s, peers, id, rank, want, est, ran);
    }

    /// A task asking for `want`, expected to take `est` s; `ran` as `easy_task` (granted its
    /// minimum).
    fn add_task(
        s: &mut Server,
        peers: &mut Vec<UnixStream>,
        id: u64,
        rank: u8,
        want: pool::Want,
        est: u64,
        ran: Option<u64>,
    ) {
        let (a, b) = UnixStream::pair().unwrap();
        peers.push(b);
        s.seq += 1;
        let now = Instant::now();
        let (cpus, mem) = (
            want.cpu_min,
            want.mem_fixed + want.cpu_min * want.mem_per_worker,
        );
        let grant = ran.map(|_| pool::Grant { cpus, mem });
        if grant.is_some() {
            s.free -= cpus as isize;
        }
        s.tasks.insert(
            id,
            Task {
                client: None,
                want,
                rank,
                class: "gate".into(),
                grant,
                stream: a,
                pgid: None,
                done: false,
                peak_kb: 0,
                cpu_ms: None,
                seq: s.seq,
                asked: now,
                est_ms: est * 1000,
                started: ran.map(|r| now - Duration::from_secs(r)),
                group: String::new(),
                info: TaskInfo::default(),
                blocked: None,
                rec: Default::default(),
            },
        );
    }

    fn running(s: &Server, id: u64) -> bool {
        s.tasks[&id].grant.is_some()
    }

    #[test]
    fn easy_backfills_only_tasks_that_end_before_the_head_reservation() {
        let (mut s, mut p) = (easy(5, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 3, 0, 10, Some(0)); // running, ends in ~10 s
        easy_task(&mut s, &mut p, 2, 1, 5, 0, 30, None); // head: needs all 5, reserved at ~10 s
        easy_task(&mut s, &mut p, 3, 1, 1, 0, 5, None); // ends at ~5 s: backfills
        easy_task(&mut s, &mut p, 4, 1, 1, 0, 20, None); // would end at ~20 s: would delay the head
        easy_task(&mut s, &mut p, 5, 1, 1, 0, 0, None); // unknown duration: may not jump the head
        s.schedule_tasks();
        assert!(!running(&s, 2) && running(&s, 3) && !running(&s, 4) && !running(&s, 5));
    }

    /// A `nicely run` lease of this class rank wanting `want` tokens, arriving now (it shares the
    /// tasks' arrival order).
    fn add_lease(s: &mut Server, peers: &mut Vec<UnixStream>, id: u64, rank: u8, want: usize) {
        let (a, b) = UnixStream::pair().unwrap();
        peers.push(b);
        let weight = [4, 2, 1][rank as usize];
        s.seq += 1;
        let mut l = lease(rank, weight, want, s.seq);
        l.stream = a;
        s.leases.insert(id, l);
    }

    #[test]
    fn a_lease_behind_a_reserved_head_waits_for_it() {
        let (_g, dir) = rt_dir("t3");
        let (mut s, mut p) = (easy(4, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 4, 0, 10, Some(0)); // holds all 4
        easy_task(&mut s, &mut p, 2, 1, 4, 0, 30, None); // head: reserved for when 1 ends
        s.pass();
        add_lease(&mut s, &mut p, 3, 1, 1); // `nicely run -n 1`
        s.pass();
        assert!(
            !s.leases[&3].active(),
            "a lease took a CPU the running task holds"
        );
        s.end_task(1);
        s.pass();
        assert!(
            running(&s, 2),
            "the head didn't start when its CPUs came back"
        );
        assert!(!s.leases[&3].active());
        assert_eq!(s.free, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_lease_takes_what_a_reserved_head_leaves() {
        let (_g, dir) = rt_dir("t4");
        let (mut s, mut p) = (easy(4, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 2, 0, 10, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 2, 0, 0, Some(0)); // no known end
        easy_task(&mut s, &mut p, 3, 1, 3, 0, 30, None); // head: 3 of the 4 when both end
        s.pass();
        add_lease(&mut s, &mut p, 4, 2, 2);
        s.pass();
        assert!(!s.leases[&4].active(), "nothing is free yet");
        s.end_task(1); // 2 free now, but the head leaves only 1 at its reservation
        s.pass();
        assert_eq!(s.leases[&4].granted, 1);
        assert!(!running(&s, 3));
        s.end_task(2);
        s.pass();
        assert!(running(&s, 3), "the lease delayed the head");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_running_lease_grows_only_into_what_a_reserved_head_leaves() {
        let (_g, dir) = rt_dir("t5");
        let (mut s, mut p) = (easy(4, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 3, 0, 10, Some(0));
        add_lease(&mut s, &mut p, 2, 2, 4); // its share is 4; 1 is free
        s.pass();
        assert_eq!(s.leases[&2].granted, 1);
        easy_task(&mut s, &mut p, 3, 1, 3, 0, 30, None); // head: the 3 task 1 holds
        s.pass();
        assert!(!running(&s, 3));
        s.end_task(1);
        s.pass();
        assert!(running(&s, 3), "the lease grew into the head's CPUs");
        assert_eq!((s.leases[&2].granted, s.free), (1, 0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_interactive_lease_starts_on_credit_behind_a_reserved_head() {
        let (_g, dir) = rt_dir("t6");
        let (mut s, mut p) = (easy(4, 10_000), vec![]);
        s.reserve = 1;
        easy_task(&mut s, &mut p, 1, 1, 4, 0, 10, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 4, 0, 30, None);
        s.pass();
        add_lease(&mut s, &mut p, 3, 0, 1);
        s.pass();
        assert_eq!((s.leases[&3].granted, s.free), (1, -1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn what_an_interactive_lease_takes_comes_off_what_the_head_leaves() {
        let (_g, dir) = rt_dir("t7");
        let (mut s, mut p) = (easy(8, 10_000), vec![]);
        s.reserve = 1;
        easy_task(&mut s, &mut p, 1, 1, 4, 0, 10, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 4, 0, 20, Some(0));
        add_lease(&mut s, &mut p, 3, 0, 2); // interactive: 1 on credit
        s.pass();
        assert_eq!((s.leases[&3].granted, s.free), (1, -1));
        easy_task(&mut s, &mut p, 4, 1, 6, 0, 30, None); // head: 7 back when 2 ends, 1 spare
        s.pass();
        assert!(!running(&s, 4));
        s.end_task(1); // 3 free: the interactive lease grows by 1, which leaves the head no spare
        s.pass();
        assert_eq!(s.leases[&3].granted, 2);
        // A running lease grows after every waiting request has had its turn, so this one asks
        // after the growth.
        add_lease(&mut s, &mut p, 5, 2, 1);
        s.pass();
        assert!(
            !s.leases[&5].active(),
            "a lease took the spare the interactive one used"
        );
        s.end_task(2);
        s.pass();
        assert!(
            running(&s, 4),
            "the head didn't start when its CPUs came back"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_lease_ahead_of_the_task_queue_is_not_starved_by_younger_tasks() {
        let (_g, dir) = rt_dir("t9");
        for mode in ["fifo", "easy", "group"] {
            let mut s = if mode == "fifo" {
                server(2, 0)
            } else {
                easy(2, 10_000)
            };
            s.grouped = mode == "group";
            let mut p = vec![];
            easy_task(&mut s, &mut p, 1, 2, 2, 0, 10, Some(0)); // background, holds the pool
            add_lease(&mut s, &mut p, 100, 1, 2); // a gate `nicely run`: queued
            s.pass();
            assert!(!s.leases[&100].active());
            // At each release, a younger background task is waiting for the pool.
            for id in 2..14 {
                easy_task(&mut s, &mut p, id, 2, 2, 0, 10, None);
                s.pass();
                s.end_task(id - 1);
                s.pass();
                if s.leases[&100].active() {
                    break;
                }
            }
            assert!(
                s.leases[&100].active() && !running(&s, 2),
                "{mode}: the lease waited behind younger tasks"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_lease_older_than_a_reserved_head_goes_first() {
        let (_g, dir) = rt_dir("t10");
        let (mut s, mut p) = (easy(4, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 4, 0, 10, Some(0));
        add_lease(&mut s, &mut p, 2, 1, 1); // queued before the head arrives, in its class
        easy_task(&mut s, &mut p, 3, 1, 4, 0, 30, None); // head: reserved for when 1 ends
        s.pass();
        assert!(!s.leases[&2].active() && !running(&s, 3));
        s.end_task(1);
        s.pass();
        // Ahead of the head in the queue's order (class, then arrival), it isn't a backfill.
        assert_eq!(s.leases[&2].granted, 1);
        assert!(!running(&s, 3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_interactive_lease_grows_only_into_what_a_reserved_head_leaves() {
        let (_g, dir) = rt_dir("t11");
        let (mut s, mut p) = (easy(4, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 2, 0, 10, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 1, 0, 20, Some(0));
        add_lease(&mut s, &mut p, 3, 0, 2); // interactive, no reserve: 1 of the 2 it wants
        s.pass();
        assert_eq!(s.leases[&3].granted, 1);
        easy_task(&mut s, &mut p, 4, 1, 3, 0, 30, None); // head: 3 back when 2 ends, none spare
        s.pass();
        s.end_task(1); // early: 2 free, still short of the head's 3
        s.pass();
        assert_eq!(
            s.leases[&3].granted, 1,
            "the interactive lease grew into the head's CPUs"
        );
        s.end_task(2);
        s.pass();
        assert!(
            running(&s, 4),
            "the head didn't start when its CPUs came back"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A server of `pool` CPUs scheduling in `mode`: fifo, easy or group.
    fn in_mode(mode: &str, pool: usize) -> Server {
        let mut s = if mode == "fifo" {
            server(pool, 0)
        } else {
            easy(pool, 10_000)
        };
        s.grouped = mode == "group";
        s
    }

    #[test]
    fn a_younger_interactive_lease_borrows_only_credit_behind_a_reserved_head() {
        let (_g, dir) = rt_dir("t12");
        // (reserve, the lease's width, whether it asks before the first task ends)
        for (reserve, want, early) in [(0, 1, true), (1, 2, false)] {
            let (mut s, mut p) = (easy(4, 10_000), vec![]);
            s.reserve = reserve;
            easy_task(&mut s, &mut p, 1, 0, 2, 0, 10, Some(0));
            easy_task(&mut s, &mut p, 2, 0, 2, 0, 20, Some(0));
            easy_task(&mut s, &mut p, 3, 0, 4, 0, 30, None); // interactive head: reserved
            if early {
                add_lease(&mut s, &mut p, 4, 0, want);
            }
            s.pass();
            s.end_task(1); // early: 2 free
            if !early {
                add_lease(&mut s, &mut p, 4, 0, want);
            }
            s.pass();
            // Behind the head it takes only what the head leaves from free CPUs: 0, then 1 (the
            // head's own credit).
            assert_eq!(s.leases[&4].granted, reserve, "reserve {reserve}");
            s.end_task(2);
            s.pass();
            assert!(
                running(&s, 3),
                "reserve {reserve}: the lease delayed the head"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_lease_goes_before_younger_tasks_behind_the_queue_head() {
        let (_g, dir) = rt_dir("t13");
        for mode in ["fifo", "easy", "group"] {
            let (mut s, mut p) = (in_mode(mode, 3), vec![]);
            easy_task(&mut s, &mut p, 1, 1, 3, 0, 10, Some(0));
            easy_task(&mut s, &mut p, 2, 1, 1, 0, 10, None);
            add_lease(&mut s, &mut p, 3, 1, 1);
            easy_task(&mut s, &mut p, 4, 1, 2, 0, 10, None);
            s.pass();
            s.end_task(1);
            s.pass();
            assert!(
                running(&s, 2) && s.leases[&3].active() && !running(&s, 4),
                "{mode}: a younger task went before the lease"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_lease_behind_a_reserved_head_goes_before_younger_backfills() {
        let (_g, dir) = rt_dir("t14");
        for mode in ["fifo", "easy", "group"] {
            let (mut s, mut p) = (in_mode(mode, 4), vec![]);
            easy_task(&mut s, &mut p, 1, 1, 3, 0, 100, Some(0));
            easy_task(&mut s, &mut p, 2, 1, 2, 0, 30, None); // head: when 1 ends, 2 spare
            add_lease(&mut s, &mut p, 3, 1, 1);
            // Younger 1-CPU tasks that end before the head's reservation, one after another.
            for id in 10..22 {
                easy_task(&mut s, &mut p, id, 1, 1, 0, 1, None);
                s.pass();
                if s.leases[&3].active() {
                    break;
                }
                s.end_task(id);
            }
            assert!(
                s.leases[&3].active() && !running(&s, 10),
                "{mode}: younger backfills took the CPU the lease could use"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A lease's fifo, opened as its workers would: to take tokens from it, or put them back.
    fn fifo(s: &Server, id: u64) -> File {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(&s.leases[&id].path)
            .unwrap()
    }

    #[test]
    fn a_reclaimed_token_goes_to_the_queue_in_order() {
        let (_g, dir) = rt_dir("t15");
        for mode in ["fifo", "easy", "group"] {
            let (mut s, mut p) = (in_mode(mode, 4), vec![]);
            add_lease(&mut s, &mut p, 1, 1, 4);
            s.pass();
            assert_eq!(s.leases[&1].granted, 4); // its 3 fifo tokens sit free
            easy_task(&mut s, &mut p, 2, 1, 1, 0, 10, None);
            add_lease(&mut s, &mut p, 3, 1, 1); // younger than the task, same class
            s.pass();
            // The token taken back from lease 1 (now over its share) goes to the older task.
            assert!(
                running(&s, 2) && !s.leases[&3].active(),
                "{mode}: the reclaimed token skipped the queue"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_running_lease_grows_only_after_the_queue_has_had_its_turn() {
        let (_g, dir) = rt_dir("t16");
        for mode in ["fifo", "easy", "group"] {
            let (mut s, mut p) = (in_mode(mode, 6), vec![]);
            s.reserve = 1;
            add_lease(&mut s, &mut p, 1, 2, 6);
            s.pass();
            let mut f = fifo(&s, 1);
            f.read_exact(&mut [0u8; 5]).unwrap(); // its workers hold all 6
            add_lease(&mut s, &mut p, 2, 0, 3); // interactive: 1 on credit
            s.pass();
            assert_eq!((s.leases[&2].granted, s.free), (1, -1));
            add_lease(&mut s, &mut p, 3, 2, 1); // background, waiting
            f.write_all(b"+++").unwrap(); // lease 1 releases 3, over its share now
            s.pass();
            assert!(
                s.leases[&3].active(),
                "{mode}: a running lease grew before a waiting one had its turn"
            );
            assert_eq!(s.leases[&2].granted, 2);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_younger_lease_does_not_narrow_an_older_reserved_head() {
        let (_g, dir) = rt_dir("t17");
        for mode in ["easy", "group"] {
            let (mut s, mut p) = (in_mode(mode, 4), vec![]);
            easy_task(&mut s, &mut p, 1, 1, 3, 0, 10, Some(0));
            let want = pool::Want {
                cpu_min: 2,
                cpu_max: 4,
                mem_per_worker: 0,
                mem_fixed: 0,
            };
            add_task(&mut s, &mut p, 2, 1, want, 30, None); // head: 4 wide when 1 ends
            add_lease(&mut s, &mut p, 3, 1, 1); // a run of its own, younger
            s.pass();
            assert!(
                !s.leases[&3].active(),
                "{mode}: the lease narrowed the head"
            );
            s.end_task(1);
            s.pass();
            assert_eq!(s.tasks[&2].grant.map(|g| g.cpus), Some(4), "{mode}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn in_group_order_a_task_of_an_older_run_goes_before_an_earlier_lease() {
        let (_g, dir) = rt_dir("t18");
        let (mut s, mut p) = (in_mode("group", 2), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 2, 10, Some(0)); // run A, holding the pool
        add_lease(&mut s, &mut p, 2, 1, 1);
        group_task(&mut s, &mut p, 3, 1, "A", 2, 10, None); // joins A after the lease asked
        s.pass();
        s.tasks.get_mut(&1).unwrap().done = true;
        s.end_task(1);
        s.pass();
        assert!(running(&s, 3) && !s.leases[&2].active());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn interactive_leases_borrow_only_what_a_reserved_interactive_head_leaves() {
        let (_g, dir) = rt_dir("t19");
        for mode in ["easy", "group"] {
            let (mut s, mut p) = (in_mode(mode, 4), vec![]);
            s.reserve = 2;
            easy_task(&mut s, &mut p, 1, 0, 3, 0, 10, Some(0));
            easy_task(&mut s, &mut p, 2, 0, 4, 0, 30, None); // interactive head: 2 spare
            s.pass();
            // One-token interactive leases, one after another, each still running.
            for id in 10..19 {
                add_lease(&mut s, &mut p, id, 0, 1);
                s.pass();
            }
            s.end_task(1);
            s.pass();
            assert!(running(&s, 2), "{mode}: leases on credit delayed the head");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_head_waiting_on_a_lease_keeps_its_place() {
        let (_g, dir) = rt_dir("t20");
        for mode in ["easy", "group"] {
            let (mut s, mut p) = (in_mode(mode, 4), vec![]);
            easy_task(&mut s, &mut p, 1, 1, 3, 0, 10, Some(0));
            easy_task(&mut s, &mut p, 2, 1, 4, 0, 30, None); // gate head: reserved
            s.pass();
            add_lease(&mut s, &mut p, 3, 0, 1); // interactive: goes first, and has no known end
            s.pass();
            assert!(s.leases[&3].active());
            s.end_task(1); // 3 free; the head needs the lease's token too
            s.pass();
            // Younger gate leases, one after another, while the head waits on the lease.
            for id in 10..16 {
                add_lease(&mut s, &mut p, id, 1, 1);
                s.pass();
                assert!(
                    !s.leases[&id].active(),
                    "{mode}: a younger lease took the head's CPU"
                );
            }
            s.end(3);
            s.pass();
            assert!(running(&s, 2), "{mode}: the head lost its place");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_requester_is_found_however_deep_below_its_holder() {
        // A chain 1 <- 2 <- ... <- 200, and a loop 300 <-> 301.
        let mut procs: HashMap<i32, (i32, f64, u64, i32)> =
            (2..=200).map(|p| (p, (p - 1, 0.0, 0, 0))).collect();
        procs.insert(300, (301, 0.0, 0, 0));
        procs.insert(301, (300, 0.0, 0, 0));
        assert_eq!(ancestor(&procs, 200, |p| p == 2), Some(2));
        assert_eq!(ancestor(&procs, 200, |p| p == 7), Some(7));
        assert_eq!(ancestor(&procs, 200, |_| false), None);
        assert_eq!(ancestor(&procs, 300, |_| false), None, "a loop ends");
    }

    #[test]
    fn a_waiting_lease_goes_before_a_running_lease_grows() {
        let (_g, dir) = rt_dir("t21");
        for mode in ["fifo", "easy", "group"] {
            let (mut s, mut p) = (in_mode(mode, 4), vec![]);
            easy_task(&mut s, &mut p, 1, 1, 1, 0, 10, Some(0));
            easy_task(&mut s, &mut p, 2, 1, 2, 0, 20, Some(0));
            add_lease(&mut s, &mut p, 3, 0, 2); // interactive: the 1 free of the 2 it wants
            s.pass();
            assert_eq!(s.leases[&3].granted, 1);
            easy_task(&mut s, &mut p, 4, 1, 4, 0, 30, None); // blocked head
            add_lease(&mut s, &mut p, 5, 1, 1); // waiting behind it
            s.pass();
            s.end_task(1);
            s.pass();
            assert_eq!(
                s.leases[&3].granted, 1,
                "{mode}: it grew before the waiting lease"
            );
            // FIFO lets a lease behind a head that can't fit take a free token; EASY keeps it for
            // the head.
            assert_eq!(s.leases[&5].active(), mode == "fifo", "{mode}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn after_the_pool_shrinks_a_lease_takes_only_what_the_head_leaves_now() {
        let (_g, dir) = rt_dir("t8");
        let (mut s, mut p) = (easy(10, 10_000), vec![]);
        for (id, cpus, est) in [(1, 3, 10), (2, 1, 20), (3, 3, 30), (4, 3, 40)] {
            easy_task(&mut s, &mut p, id, 1, cpus, 0, est, Some(0));
        }
        easy_task(&mut s, &mut p, 5, 1, 4, 0, 30, None); // head: reserved for when 2 ends
        s.pass();
        s.end_task(3); // early: the head fits when 1 ends, with 2 spare
        s.pass();
        add_lease(&mut s, &mut p, 6, 2, 1);
        s.resize(8); // 1 free, and the head now fits with none spare when 1 ends
        s.pass();
        assert!(
            !s.leases[&6].active(),
            "a lease took spare from the old pool"
        );
        s.end_task(1);
        s.pass();
        assert!(
            running(&s, 5),
            "the head didn't start when its CPUs came back"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn easy_lets_any_task_use_what_the_head_will_not_need() {
        let (mut s, mut p) = (easy(6, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 4, 0, 10, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 3, 0, 30, None); // head: 3 of the 6 free at ~10 s; 3 spare
        easy_task(&mut s, &mut p, 3, 1, 2, 0, 0, None); // unknown duration, but within the spare 3
        s.schedule_tasks();
        assert!(!running(&s, 2) && running(&s, 3));
    }

    #[test]
    fn easy_counts_memory_in_the_reservation() {
        let (mut s, mut p) = (easy(8, 1000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 1, 800, 10, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 1, 500, 30, None); // head: blocked on memory until ~10 s
        easy_task(&mut s, &mut p, 3, 1, 1, 100, 0, None); // fits now and within the spare memory
        easy_task(&mut s, &mut p, 4, 1, 1, 200, 60, None); // doesn't fit now (100 left)
        s.schedule_tasks();
        assert!(!running(&s, 2) && running(&s, 3) && !running(&s, 4));
    }

    #[test]
    fn easy_does_not_starve_a_whole_machine_task_under_a_stream_of_small_ones() {
        let (mut s, mut p) = (easy(4, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 1, 0, 3, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 4, 0, 30, None); // head: the whole machine
        for id in 3..13 {
            easy_task(&mut s, &mut p, id, 1, 1, 0, 10, None); // each would outlast the reservation
        }
        s.schedule_tasks();
        assert!(
            (2..13).all(|id| !running(&s, id)),
            "small tasks jumped the whole-machine head"
        );
        s.end_task(1);
        s.schedule_tasks();
        assert!(running(&s, 2) && (3..13).all(|id| !running(&s, id)));
    }

    #[test]
    fn easy_respects_priority_classes() {
        let (mut s, mut p) = (easy(4, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 2, 4, 0, 30, None); // background, first in
        easy_task(&mut s, &mut p, 2, 0, 2, 0, 30, None); // interactive, later: goes first
        s.schedule_tasks();
        assert!(running(&s, 2) && !running(&s, 1));
    }

    #[test]
    fn easy_clamps_an_oversized_request_so_it_can_run_alone() {
        let (mut s, mut p) = (easy(8, 1000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 64, 5000, 30, None);
        s.schedule_tasks();
        assert_eq!(s.tasks[&1].grant, Some(pool::Grant { cpus: 8, mem: 1000 }));
    }

    #[test]
    fn fifo_clamps_a_minimum_wider_than_the_pool_so_it_can_run_alone() {
        let (mut s, mut p) = (server(4, 0), vec![]);
        let want = |cpu_min, cpu_max| pool::Want {
            cpu_min,
            cpu_max,
            mem_per_worker: 0,
            mem_fixed: 0,
        };
        add_task(&mut s, &mut p, 1, 1, want(1, 1), 30, Some(0));
        add_task(&mut s, &mut p, 2, 1, want(6, 8), 30, None); // wider than the whole pool
        s.schedule_tasks();
        assert!(!running(&s, 2), "started while another task holds a CPU");
        s.end_task(1);
        s.schedule_tasks();
        assert_eq!(s.tasks[&2].grant, Some(pool::Grant { cpus: 4, mem: 0 }));
    }

    #[test]
    fn fifo_clamps_a_minimums_memory_to_the_budget_so_it_can_run_alone() {
        let (mut s, mut p) = (server(8, 0), vec![]);
        s.mem_budget = 1000;
        let want = pool::Want {
            cpu_min: 2,
            cpu_max: 4,
            mem_per_worker: 600,
            mem_fixed: 0,
        };
        add_task(&mut s, &mut p, 1, 1, want, 30, None); // 2 workers need 1200 MB of a 1000 budget
        s.schedule_tasks();
        assert_eq!(s.tasks[&1].grant, Some(pool::Grant { cpus: 2, mem: 1000 }));
    }

    #[test]
    fn fifo_keeps_a_clamped_minimums_memory_at_its_declared_width() {
        // Outside load shrank the pool to 4: a task that must run 8 workers starts at 4 CPUs, but a
        // command that ignores {cpus} still runs 8, so its memory is that of 8, as a single width's is.
        let (mut s, mut p) = (server(8, 0), vec![]);
        s.resize(4);
        let want = pool::Want {
            cpu_min: 8,
            cpu_max: 8,
            mem_per_worker: 1000,
            mem_fixed: 0,
        };
        add_task(&mut s, &mut p, 1, 1, want, 30, None);
        s.schedule_tasks();
        assert_eq!(s.tasks[&1].grant, Some(pool::Grant { cpus: 4, mem: 8000 }));
    }

    #[test]
    fn fifo_lets_an_interactive_minimum_use_the_reserve_before_clamping_it() {
        let (mut s, mut p) = (server(8, 2), vec![]);
        let want = |cpu_min| pool::Want {
            cpu_min,
            cpu_max: cpu_min,
            mem_per_worker: 100,
            mem_fixed: 0,
        };
        add_task(&mut s, &mut p, 1, 0, want(9), 30, None); // within pool + reserve: on credit
        s.schedule_tasks();
        assert_eq!(s.tasks[&1].grant, Some(pool::Grant { cpus: 9, mem: 900 }));
        s.end_task(1);
        add_task(&mut s, &mut p, 2, 0, want(12), 30, None); // beyond it: clamped to pool + reserve
        s.schedule_tasks();
        assert_eq!(
            s.tasks[&2].grant,
            Some(pool::Grant {
                cpus: 10,
                mem: 1000
            })
        );
    }

    #[test]
    fn fifo_clamps_to_a_pool_shrunk_by_outside_load() {
        let (mut s, mut p) = (server(8, 0), vec![]);
        s.resize(5);
        let want = pool::Want {
            cpu_min: 6,
            cpu_max: 8,
            mem_per_worker: 0,
            mem_fixed: 0,
        };
        add_task(&mut s, &mut p, 1, 1, want, 30, None);
        s.schedule_tasks();
        assert_eq!(s.tasks[&1].grant, Some(pool::Grant { cpus: 5, mem: 0 }));
    }

    /// A group-ordered EASY server.
    fn grouped(pool: usize) -> Server {
        let mut s = easy(pool, 10_000);
        s.grouped = true;
        s
    }

    /// A task of `group`, `cpus` wide, expected to take `est` s (0 = unknown); `ran` as `easy_task`.
    #[allow(clippy::too_many_arguments)]
    fn group_task(
        s: &mut Server,
        peers: &mut Vec<UnixStream>,
        id: u64,
        rank: u8,
        group: &str,
        cpus: usize,
        est: u64,
        ran: Option<u64>,
    ) {
        easy_task(s, peers, id, rank, cpus, 0, est, ran);
        s.tasks.get_mut(&id).unwrap().group = group.into();
        s.join_group(id);
    }

    /// Backdates when `group` was last seen: the clock the forgetting rules read, without sleeping.
    fn seen_ago(s: &mut Server, group: &str, secs: u64) {
        s.groups.get_mut(group).unwrap().last_seen = Instant::now() - Duration::from_secs(secs);
    }

    #[test]
    fn an_idle_run_keeps_its_place_for_ten_minutes_then_is_forgotten() {
        let (mut s, mut p) = (grouped(4), vec![]);
        for (id, g) in [(1, "A"), (2, "B"), (3, "C")] {
            group_task(&mut s, &mut p, id, 1, g, 1, 5, Some(0));
            s.tasks.get_mut(&id).unwrap().done = true;
            s.end_task(id);
        }
        seen_ago(&mut s, "A", 601); // idle past ten minutes, nothing queued: forgotten
        seen_ago(&mut s, "B", 599); // idle, but within ten minutes: keeps its place
        group_task(&mut s, &mut p, 4, 1, "D", 1, 5, None);
        assert!(!s.groups.contains_key("A"));
        assert!(s.groups.contains_key("B") && s.groups.contains_key("C"));
        // A comes back: it's new now, behind D; B kept its place ahead of D.
        group_task(&mut s, &mut p, 5, 1, "A", 1, 5, None);
        assert!(s.groups["A"].arrival > s.groups["D"].arrival);
        assert!(s.groups["B"].arrival < s.groups["D"].arrival);
    }

    #[test]
    fn the_runs_view_drops_a_run_idle_for_two_minutes_with_nothing_queued() {
        let (mut s, mut p) = (grouped(4), vec![]);
        for (id, g) in [(1, "A"), (2, "B")] {
            group_task(&mut s, &mut p, id, 1, g, 1, 5, Some(0));
            s.tasks.get_mut(&id).unwrap().done = true;
            s.end_task(id);
        }
        group_task(&mut s, &mut p, 3, 1, "C", 1, 5, Some(0)); // running
        seen_ago(&mut s, "A", 121);
        seen_ago(&mut s, "B", 119);
        seen_ago(&mut s, "C", 121); // long since it asked, but its task is still running
        let runs: Vec<String> = s.snapshot().runs.into_iter().map(|r| r.group).collect();
        assert_eq!(runs, vec!["B", "C"]);
    }

    /// One second of the feedback loop seeing `outside` busy cores that aren't ours.
    fn outside_load(s: &mut Server, outside: f64, secs: usize) {
        for _ in 0..secs {
            if let Some(p) = s.ctl.step(outside, s.pool) {
                s.resize(p);
            }
        }
    }

    #[test]
    fn under_sustained_outside_load_the_oldest_runs_big_task_starts_at_half_the_cores() {
        let (mut s, mut p) = (grouped(14), vec![]);
        outside_load(&mut s, 20.0, 120); // more than the whole machine, for two minutes
        assert_eq!(s.pool, 7, "the governed share of two tenants");
        group_task(&mut s, &mut p, 1, 1, "A", 12, 60, None); // the oldest run's big task
        for id in 2..5 {
            group_task(&mut s, &mut p, id, 1, "B", 2, 30, None); // a younger run's small ones
        }
        s.schedule_tasks();
        // A task wider than the pool starts at the pool's width (moldable), not never.
        assert_eq!(s.tasks[&1].grant.map(|g| g.cpus), Some(7));
        assert!((2..5).all(|id| !running(&s, id)));
        // The outside load goes: the pool is the whole machine again, and B's tasks start.
        outside_load(&mut s, 0.0, 300);
        assert_eq!(s.pool, 14);
        s.schedule_tasks();
        assert!((2..5).all(|id| running(&s, id)));
    }

    #[test]
    fn a_task_started_narrow_keeps_the_memory_of_its_declared_minimum() {
        // A command may ignore {cpus} and run its declared 12 workers on the 7 CPUs it got: slower,
        // but its memory is that of 12 workers, and a narrowed memory grant would get it killed.
        let (mut s, mut p) = (grouped(14), vec![]);
        (s.mem_budget, s.os_avail_mb) = (8_000, || 6_000);
        outside_load(&mut s, 20.0, 120);
        group_task(&mut s, &mut p, 1, 1, "A", 12, 60, None);
        let w = &mut s.tasks.get_mut(&1).unwrap().want;
        (w.mem_per_worker, w.mem_fixed) = (450, 100);
        s.schedule_tasks();
        let declared = 100 + 12 * 450;
        assert_eq!(
            s.tasks[&1].grant,
            Some(pool::Grant {
                cpus: 7,
                mem: declared
            })
        );
        // A range says the command runs {cpus} workers: memory for the width it got, never less
        // than for its minimum.
        let (mut s, mut p) = (grouped(14), vec![]);
        (s.mem_budget, s.os_avail_mb) = (8_000, || 6_000);
        outside_load(&mut s, 20.0, 120);
        group_task(&mut s, &mut p, 1, 1, "A", 12, 60, None);
        let w = &mut s.tasks.get_mut(&1).unwrap().want;
        (w.cpu_min, w.mem_per_worker, w.mem_fixed) = (8, 450, 100);
        s.schedule_tasks();
        assert_eq!(
            s.tasks[&1].grant,
            Some(pool::Grant {
                cpus: 7,
                mem: 100 + 8 * 450
            })
        );
    }

    #[test]
    fn the_memory_budget_is_strict_whatever_the_cpu_share() {
        let (mut s, mut p) = (grouped(14), vec![]);
        outside_load(&mut s, 20.0, 120);
        group_task(&mut s, &mut p, 1, 1, "A", 1, 60, Some(0));
        s.tasks.get_mut(&1).unwrap().grant = Some(pool::Grant { cpus: 1, mem: 3000 });
        s.mem_budget = 4000;
        // 6 of the share's 7 CPUs are free, 1000 MB of memory: it waits for memory, not CPUs.
        easy_task(&mut s, &mut p, 2, 1, 6, 2000, 60, None);
        s.tasks.get_mut(&2).unwrap().group = "A".into();
        s.join_group(2);
        s.schedule_tasks();
        assert!(!running(&s, 2));
        assert_eq!(why(&s.snapshot(), 2).0, "mem");
        s.end_task(1);
        s.schedule_tasks();
        assert_eq!(s.tasks[&2].grant, Some(pool::Grant { cpus: 6, mem: 2000 }));
    }

    #[test]
    fn the_snapshot_reports_outside_load_and_the_governed_share() {
        let mut s = grouped(14);
        outside_load(&mut s, 11.0, 120);
        let snap = s.snapshot();
        assert_eq!(snap.pool, 7);
        assert!((snap.outside - 11.0).abs() < 0.5, "{}", snap.outside);
        let b = snapshot::brief(&snap);
        assert!(b.contains("outside load 11 cores, governed share 7"), "{b}");
    }

    #[test]
    fn the_oldest_groups_big_task_goes_before_younger_groups_small_ones_that_would_delay_it() {
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 4, 10, Some(0)); // run A, ends in ~10 s
        for id in 2..6 {
            group_task(&mut s, &mut p, id, 1, "B", 1, 30, None); // run B: small, but outlast 10 s
        }
        group_task(&mut s, &mut p, 6, 1, "A", 8, 60, None); // A's next: the whole machine
        s.schedule_tasks();
        assert!(
            (2..7).all(|id| !running(&s, id)),
            "a younger run's tasks delayed the oldest run's next one"
        );
        s.end_task(1);
        s.schedule_tasks();
        assert!(running(&s, 6) && (2..6).all(|id| !running(&s, id)));
    }

    #[test]
    fn within_a_group_the_longest_expected_task_goes_first_and_unknown_counts_as_long() {
        let (mut s, mut p) = (grouped(4), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 4, 10, None);
        group_task(&mut s, &mut p, 2, 1, "A", 4, 0, None); // unknown
        group_task(&mut s, &mut p, 3, 1, "A", 4, 60, None);
        let mut order = vec![];
        for _ in 0..3 {
            s.schedule_tasks();
            let id = *s.tasks.keys().find(|id| running(&s, **id)).unwrap();
            order.push(id);
            s.end_task(id);
        }
        assert_eq!(order, vec![2, 3, 1]);
    }

    #[test]
    fn younger_groups_backfill_the_holes_under_the_easy_rules() {
        let (mut s, mut p) = (grouped(5), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 3, 10, Some(0)); // A, ends in ~10 s
        group_task(&mut s, &mut p, 3, 1, "B", 1, 5, None); // ends by ~10 s: fills the hole
        group_task(&mut s, &mut p, 4, 1, "B", 1, 20, None); // would delay A's next
        group_task(&mut s, &mut p, 5, 1, "C", 1, 0, None); // unknown: may not jump it
        group_task(&mut s, &mut p, 2, 1, "A", 5, 30, None); // A's next: holds the reservation
        s.schedule_tasks();
        assert!(!running(&s, 2) && running(&s, 3) && !running(&s, 4) && !running(&s, 5));
    }

    #[test]
    fn priority_class_dominates_group_order() {
        let (mut s, mut p) = (grouped(4), vec![]);
        group_task(&mut s, &mut p, 1, 2, "A", 4, 30, None); // background, the older run
        group_task(&mut s, &mut p, 2, 0, "B", 2, 30, None); // interactive, a younger run
        s.schedule_tasks();
        assert!(running(&s, 2) && !running(&s, 1));
    }

    #[test]
    fn an_older_group_is_never_overtaken_by_a_stream_of_younger_ones() {
        let (mut s, mut p) = (grouped(4), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 1, 3, Some(0)); // A, ends in ~3 s
        group_task(&mut s, &mut p, 2, 1, "B", 1, 1, Some(0));
        s.end_task(2); // run B is between tasks: it keeps its place
        for id in 3..8 {
            group_task(&mut s, &mut p, id, 1, &format!("C{id}"), 1, 10, None); // short, younger
        }
        group_task(&mut s, &mut p, 8, 1, "B", 4, 60, None); // B's next: the whole machine
        s.schedule_tasks();
        assert!((3..9).all(|id| !running(&s, id)), "younger runs overtook B");
        for id in 9..14 {
            group_task(&mut s, &mut p, id, 1, &format!("C{id}"), 1, 10, None);
        }
        s.schedule_tasks();
        assert!((3..14).all(|id| !running(&s, id)));
        s.end_task(1);
        s.schedule_tasks();
        let younger = || (3..14).filter(|id| *id != 8);
        assert!(running(&s, 8) && younger().all(|id| !running(&s, id)));
        s.end_task(8);
        s.schedule_tasks();
        let ran: Vec<u64> = younger().filter(|id| running(&s, *id)).collect();
        assert_eq!(ran, vec![3, 4, 5, 6], "younger runs start in arrival order");
    }

    /// A waiting elastic task of run `group`: `lo..hi` CPUs at 100 MB a worker, expected to take
    /// `est` s, with `cores` learned from its history.
    #[allow(clippy::too_many_arguments)]
    fn elastic(
        s: &mut Server,
        peers: &mut Vec<UnixStream>,
        id: u64,
        group: &str,
        (lo, hi): (usize, usize),
        est: u64,
        cores: Option<f64>,
    ) {
        let want = pool::Want {
            cpu_min: lo,
            cpu_max: hi,
            mem_per_worker: 100,
            mem_fixed: 0,
        };
        add_task(s, peers, id, 1, want, est, None);
        let t = s.tasks.get_mut(&id).unwrap();
        t.group = group.into();
        // Its history's average cores, and as its limit the same (its peak, stopped short of a
        // width). A test of the difference sets them apart.
        (t.info.hist_cores, t.info.hist_cap) = (cores, cores);
        s.join_group(id);
    }

    #[test]
    fn an_elastic_head_starts_now_at_what_is_free() {
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 6, 60, Some(0)); // 6 CPUs for another minute
        elastic(&mut s, &mut p, 2, "B", (2, 8), 10, Some(8.0)); // its minimum fits the 2 free
        s.schedule_tasks();
        assert_eq!(s.tasks[&2].grant, Some(pool::Grant { cpus: 2, mem: 200 }));
    }

    #[test]
    fn an_elastic_head_is_reserved_for_when_its_minimum_fits() {
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 7, 5, Some(0)); // 1 CPU free; 7 back in 5 s
        elastic(&mut s, &mut p, 2, "B", (2, 8), 20, Some(8.0));
        elastic(&mut s, &mut p, 3, "B", (1, 8), 10, None); // runs past 5 s: the 1 B can spare
        s.schedule_tasks();
        assert!(!running(&s, 2));
        assert_eq!(s.tasks[&3].grant.map(|g| g.cpus), Some(1));
        let (head, at, need) = s.head.unwrap();
        assert_eq!((head, need.map(|g| g.cpus)), (2, Some(8)));
        assert!(at.is_some(), "B is reserved for when A ends");
        assert_eq!(s.tasks[&2].blocked.as_ref().unwrap().0, "cpu");
        // Its row agrees with its reason: it starts once its minimum fits.
        let snap = s.snapshot();
        let b = snap.queue.iter().find(|t| t.id == 2).unwrap();
        assert_eq!(b.need_cpus, 2);
        assert!(b.why.as_deref().unwrap().contains("needs 2 CPUs"));
    }

    #[test]
    fn a_backfill_shrinks_into_the_cpus_the_head_leaves() {
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 4, 10, Some(0));
        group_task(&mut s, &mut p, 2, 1, "A", 6, 30, None); // head: 6 of the 8 at ~10 s, 2 spare
        elastic(&mut s, &mut p, 3, "B", (2, 8), 0, None); // no history: only within the spare 2
        s.schedule_tasks();
        assert!(!running(&s, 2));
        assert_eq!(s.tasks[&3].grant, Some(pool::Grant { cpus: 2, mem: 200 }));
    }

    #[test]
    fn a_task_without_history_backfills_into_what_the_heads_minimum_leaves() {
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 6, 10, Some(0)); // 2 free; 6 back in 10 s
        elastic(&mut s, &mut p, 2, "A", (4, 8), 20, Some(8.0)); // head: its 4 fit at 10 s
        group_task(&mut s, &mut p, 3, 1, "A", 1, 0, None); // a first run: no duration
        s.schedule_tasks();
        assert!(
            running(&s, 3),
            "if it runs on, the head still starts at 10 s, at 7"
        );
        assert!(matches!(s.head, Some((2, Some(_), _))));
    }

    #[test]
    fn nor_does_a_task_without_history_wait_on_one_whose_end_is_unknown() {
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 6, 0, Some(0)); // a first run too: no end known
        elastic(&mut s, &mut p, 2, "A", (4, 8), 20, Some(8.0));
        group_task(&mut s, &mut p, 3, 1, "A", 1, 0, None);
        s.schedule_tasks();
        assert!(running(&s, 3));
    }

    #[test]
    fn a_younger_runs_task_never_takes_what_the_heads_minimum_leaves() {
        // Run A's head (2..8) is reserved for 10 s, and its rigid 8 waits behind it. Run B's first
        // run, if it ran on, would hold the rigid 8 back for as long as it runs: an older run's
        // task delayed by a younger run's, without bound.
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 7, 10, Some(0));
        elastic(&mut s, &mut p, 2, "A", (2, 8), 20, None);
        group_task(&mut s, &mut p, 3, 1, "A", 8, 5, None);
        group_task(&mut s, &mut p, 4, 1, "B", 1, 0, None);
        s.schedule_tasks();
        assert!(!running(&s, 4));
        let why = &s.tasks[&4].blocked.as_ref().unwrap().1;
        assert!(why.contains("goes first by class or run"), "{why}");
    }

    #[test]
    fn a_lower_class_never_narrows_a_higher_ones_head() {
        // An interactive head from run B is reserved for 10 s; a background first run from the
        // older run A is behind it only because of its class, and goes after it as a younger run's.
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 7, 10, Some(0));
        elastic(&mut s, &mut p, 2, "B", (2, 8), 20, None);
        s.tasks.get_mut(&2).unwrap().rank = 0;
        group_task(&mut s, &mut p, 3, 2, "A", 1, 0, None);
        s.schedule_tasks();
        assert!(!running(&s, 2));
        assert!(!running(&s, 3));
    }

    #[test]
    fn a_younger_runs_task_takes_what_the_head_cant_use() {
        // Run A's head is capped at 4 by its history: of the 8 back at 10 s, 4 are spare.
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 7, 10, Some(0));
        elastic(&mut s, &mut p, 2, "A", (2, 8), 20, Some(4.0));
        group_task(&mut s, &mut p, 3, 1, "B", 1, 0, None);
        s.schedule_tasks();
        assert!(!running(&s, 2));
        assert!(running(&s, 3));
    }

    /// Seen on a 14-CPU machine: feedback shrank the pool to 7. 4..32 checks waited for all 7
    /// ("needs 7 CPUs, 6 free"), and 1-CPU first runs behind them for a reservation they couldn't
    /// backfill into ("needs more than the 0 CPUs the head leaves"), CPUs idle.
    fn shrunk_to_7_of_14(running: usize) -> (Server, Vec<UnixStream>) {
        let (mut s, mut p) = (grouped(14), vec![]);
        s.resize(7);
        group_task(&mut s, &mut p, 1, 1, "A", running, 0, Some(0)); // no end known
        elastic(&mut s, &mut p, 2, "A", (4, 32), 0, None);
        for id in [3, 4, 5, 6] {
            group_task(&mut s, &mut p, id, 1, "A", 1, 0, None); // its run's setup tasks
        }
        s.schedule_tasks();
        (s, p)
    }

    #[test]
    fn under_outside_load_a_range_starts_at_what_is_free() {
        let (s, _p) = shrunk_to_7_of_14(1);
        assert_eq!(s.tasks[&2].grant.map(|g| g.cpus), Some(6));
    }

    #[test]
    fn under_outside_load_first_runs_fill_what_the_heads_minimum_leaves() {
        let (s, _p) = shrunk_to_7_of_14(4); // 3 free: not the head's 4
        assert!(!running(&s, 2));
        assert_eq!(
            [3, 4, 5, 6].iter().filter(|&&id| running(&s, id)).count(),
            3
        );
        assert_eq!(s.free, 0);
    }

    #[test]
    fn under_outside_load_its_runs_short_setup_tasks_fill_what_the_heads_minimum_leaves() {
        // As seen live: a first run holds 4 of the 7 (its end unknown), the run's 4..32 check is
        // the head, and the same run's 1-CPU setup tasks, each 9 ms by its history, waited behind
        // it on "reservation" with 3 CPUs idle. They're its own run's: they take the 3.
        let (mut s, mut p) = (grouped(14), vec![]);
        s.resize(7);
        group_task(&mut s, &mut p, 1, 1, "A", 4, 0, Some(0));
        elastic(&mut s, &mut p, 2, "A", (4, 32), 0, None);
        for id in [3, 4, 5, 6] {
            group_task(&mut s, &mut p, id, 1, "A", 1, 0, None);
            s.tasks.get_mut(&id).unwrap().est_ms = 9;
        }
        s.schedule_tasks();
        assert!(!running(&s, 2));
        let ran = [3, 4, 5, 6].iter().filter(|&&id| running(&s, id)).count();
        assert_eq!((ran, s.free), (3, 0), "the 3 the head's 4 leave, not idle");
    }

    #[test]
    fn a_rigid_head_is_still_never_delayed_by_a_task_without_history() {
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 6, 10, Some(0));
        group_task(&mut s, &mut p, 2, 1, "A", 8, 20, None); // 8..8: needs every CPU at 10 s
        group_task(&mut s, &mut p, 3, 1, "B", 1, 0, None);
        s.schedule_tasks();
        assert!(!running(&s, 3));
    }

    #[test]
    fn a_rigid_request_still_waits_for_its_whole_width() {
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 6, 60, Some(0));
        group_task(&mut s, &mut p, 2, 1, "B", 4, 5, None); // 4..4: never narrower
        s.schedule_tasks();
        assert!(!running(&s, 2));
    }

    #[test]
    fn an_elastic_head_starts_now_without_history_too() {
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 6, 10, Some(0));
        elastic(&mut s, &mut p, 2, "B", (2, 8), 0, None);
        s.schedule_tasks();
        assert_eq!(s.tasks[&2].grant.map(|g| g.cpus), Some(2));
    }

    #[test]
    fn history_caps_a_grant_at_the_cores_the_task_used() {
        let (mut s, mut p) = (grouped(8), vec![]);
        elastic(&mut s, &mut p, 1, "A", (2, 8), 10, Some(2.5)); // used 2 cores (+25%) at most
        elastic(&mut s, &mut p, 2, "B", (4, 8), 10, Some(1.0)); // never below its minimum
        s.schedule_tasks();
        assert_eq!(s.tasks[&1].grant, Some(pool::Grant { cpus: 3, mem: 300 }));
        assert_eq!(s.tasks[&2].grant, Some(pool::Grant { cpus: 4, mem: 400 }));
    }

    #[test]
    fn a_task_with_no_known_limit_is_not_capped_by_its_average() {
        let (mut s, mut p) = (grouped(8), vec![]);
        elastic(&mut s, &mut p, 1, "A", (2, 8), 10, Some(2.5));
        s.tasks.get_mut(&1).unwrap().info.hist_cap = None; // it kept every worker busy at once
        s.schedule_tasks();
        assert_eq!(s.tasks[&1].grant.map(|g| g.cpus), Some(8));
    }

    /// Starts `id` now at `cpus`, as the scheduler would have.
    fn started(s: &mut Server, id: u64, cpus: usize, at: Instant) {
        let t = s.tasks.get_mut(&id).unwrap();
        let mem = t.want.mem_fixed + cpus * t.want.mem_per_worker;
        (t.grant, t.started) = (Some(pool::Grant { cpus, mem }), Some(at));
        s.free -= cpus as isize;
    }

    #[test]
    fn a_running_task_is_expected_to_end_as_its_width_says() {
        let (mut s, mut p) = (grouped(8), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0);
        // 80 CPU-s of parallel work: 10 s at 8; started at 2, it takes 40 s.
        elastic(&mut s, &mut p, 1, "A", (2, 8), 10, None);
        modelled(&mut s, 1, 0, 80);
        started(&mut s, 1, 2, t0);
        group_task(&mut s, &mut p, 2, 1, "A", 8, 10, None); // head: when A ends, at 40 s
        group_task(&mut s, &mut p, 3, 1, "B", 6, 20, None); // ends at 20 s: before then
        s.schedule_tasks();
        assert!(!running(&s, 2));
        assert!(running(&s, 3), "C ends before the head's reservation");
    }

    #[test]
    fn a_running_task_is_shown_expected_to_take_what_its_width_says() {
        let (mut s, mut p) = (grouped(8), vec![]);
        // 10 s at 8 by its history; started at 2, it takes 40 s, as its reservation says.
        elastic(&mut s, &mut p, 1, "A", (2, 8), 10, None);
        modelled(&mut s, 1, 0, 80);
        started(&mut s, 1, 2, Instant::now());
        assert_eq!(s.snapshot().running[0].est_s, Some(40.0));
        // Its run finishes when it does, as its width says.
        let eta = s.snapshot().runs[0].eta_s.unwrap();
        assert!((39.0..=40.0).contains(&eta), "{eta}");
    }

    #[test]
    fn a_reserved_head_is_shown_expected_to_take_what_its_reserved_width_says() {
        let (mut s, mut p) = (grouped(8), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0);
        group_task(&mut s, &mut p, 1, 1, "A", 8, 10, Some(0)); // all 8, back at 10 s
        // 10 s at 8 by its history, 40 s at 2: reserved at 10 s for all 8.
        elastic(&mut s, &mut p, 2, "A", (2, 8), 10, None);
        modelled(&mut s, 2, 0, 80);
        s.schedule_tasks();
        assert!(matches!(s.head, Some((2, Some(_), Some(g))) if g.cpus == 8));
        let snap = s.snapshot();
        assert_eq!(snap.queue[0].est_s, Some(10.0));
    }

    /// Its history's model: `serial` s alone, then `work` CPU-s spread over its width.
    fn modelled(s: &mut Server, id: u64, serial: u64, work: u64) {
        let i = &mut s.tasks.get_mut(&id).unwrap().info;
        i.model = vec![(serial * 1000, work * 1000, f64::INFINITY)];
    }

    #[test]
    fn a_task_is_expected_to_take_its_serial_time_plus_its_work_over_its_width() {
        let (mut s, mut p) = (grouped(8), vec![]);
        elastic(&mut s, &mut p, 1, "A", (2, 8), 11, None);
        modelled(&mut s, 1, 10, 8);
        assert_eq!(s.expected(1, 8), Some(Duration::from_secs(11)));
        assert_eq!(s.expected(1, 2), Some(Duration::from_secs(14)));
        // A limit its history found (4 cores, 5 with the quarter): no faster past it.
        s.tasks.get_mut(&1).unwrap().info.hist_cap = Some(5.0);
        assert_eq!(s.expected(1, 8), Some(Duration::from_secs(12)));
    }

    #[test]
    fn a_task_is_never_expected_to_spread_its_work_wider_than_it_was_seen_to() {
        let (mut s, mut p) = (grouped(8), vec![]);
        elastic(&mut s, &mut p, 1, "A", (2, 8), 11, None);
        modelled(&mut s, 1, 10, 8);
        s.tasks.get_mut(&1).unwrap().info.model = vec![(10_000, 8000, 2.0)]; // seen only at 2
        assert_eq!(s.expected(1, 8), Some(Duration::from_secs(14)));
    }

    #[test]
    fn a_task_is_expected_to_take_as_long_as_its_slowest_run_says() {
        // Both at 4 workers: one spread its 20 CPU-s over 2 cores, the other over 4.
        let (mut s, mut p) = (grouped(8), vec![]);
        elastic(&mut s, &mut p, 1, "A", (2, 8), 10, None);
        s.tasks.get_mut(&1).unwrap().info.model = vec![(0, 20_000, 2.0), (0, 20_000, 4.0)];
        assert_eq!(s.expected(1, 4), Some(Duration::from_secs(10)));
    }

    /// Signals raised in tests reach every supervisor in the process: one test at a time.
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
            true,
            |_| {},
            |line| {
                if line.starts_with("PGID ") {
                    // Told to stop the moment it has started: it stops, and is marked stopped.
                    unsafe { libc::raise(libc::SIGTERM) };
                }
            },
        );
        assert_eq!((rc, stopped), (128 + libc::SIGTERM, true));
        assert!(
            t.elapsed() < Duration::from_secs(20),
            "it was stopped, not left to finish"
        );
    }

    #[test]
    fn a_signal_after_the_command_exits_does_not_mark_it_stopped() {
        let _one = SIGNALS.lock().unwrap_or_else(|e| e.into_inner());
        let (rc, stopped) = supervise(
            Command::new("true"),
            true,
            |_| {},
            |line| {
                if line == "DONE" {
                    // The wrapper is told to stop only after its command has finished on its own.
                    // `raise` delivers it before returning; its forwarder thread then needs a
                    // moment to act (the flag is read by then, so a slow one can only hide a
                    // regression, never fail correct code).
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
        // A run with a field too many, or that says it takes no time at all, says nothing.
        assert_eq!(parse_model("0:0:0:extra"), vec![]);
        assert_eq!(parse_model("1:2:3:extra"), vec![]);
        assert_eq!(parse_model("0:0:4"), vec![]);
        assert_eq!(parse_model("1:2:NaN,1:2:inf,x:1:1,"), vec![]);
        // As large as a history line can say, without overflowing.
        let max = u64::MAX;
        assert_eq!(
            parse_model(&format!("{max}:{max}:2")),
            vec![(max, max, 2.0)]
        );
    }

    #[test]
    fn overdue_tasks_are_expected_back_in_the_order_they_were_due() {
        // A (arrived first, 4 CPUs) was due at 20 s, B (3 CPUs) at 10 s: at 21 s both are late.
        // The head's 4 come back when B ends, as they did at 11 s; nothing takes them meanwhile.
        let (mut s, mut p) = (grouped(8), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0 + Duration::from_secs(21));
        group_task(&mut s, &mut p, 1, 1, "A", 4, 20, None);
        started(&mut s, 1, 4, t0);
        group_task(&mut s, &mut p, 2, 1, "A", 3, 10, None);
        started(&mut s, 2, 3, t0);
        group_task(&mut s, &mut p, 3, 1, "A", 4, 30, None);
        group_task(&mut s, &mut p, 4, 1, "A", 1, 5, None);
        s.schedule_tasks();
        assert!(!running(&s, 3));
        assert!(!running(&s, 4));
    }

    #[test]
    fn an_overdue_task_is_expected_back_before_those_still_running_their_time() {
        // A's 3 were due at 10 s, B's 4 are due at 30 s; the head needs 4 of the 1 free. At 11 s A
        // is late, so due any moment: the head's reservation stays with it, and a backfill that
        // would take what A gives back waits.
        let (mut s, mut p) = (grouped(8), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0 + Duration::from_secs(11));
        group_task(&mut s, &mut p, 1, 1, "A", 3, 10, None);
        started(&mut s, 1, 3, t0);
        group_task(&mut s, &mut p, 2, 1, "A", 4, 30, None);
        started(&mut s, 2, 4, t0);
        group_task(&mut s, &mut p, 3, 1, "A", 4, 20, None);
        group_task(&mut s, &mut p, 4, 1, "A", 1, 5, None);
        s.schedule_tasks();
        assert!(!running(&s, 3));
        assert!(!running(&s, 4));
    }

    #[test]
    fn a_narrow_backfill_judged_by_its_serial_time_doesnt_delay_the_head() {
        let (mut s, mut p) = (grouped(8), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0);
        group_task(&mut s, &mut p, 1, 1, "A", 6, 11, None);
        started(&mut s, 1, 6, t0); // 2 free; 6 back at 11 s
        group_task(&mut s, &mut p, 2, 1, "A", 8, 20, None); // head: all 8 at 11 s
        // 11 s at 8, but 10 s of it serial: at 2 it takes 14 s.
        elastic(&mut s, &mut p, 3, "B", (2, 8), 11, Some(2.0));
        modelled(&mut s, 3, 10, 8);
        s.schedule_tasks();
        assert!(!running(&s, 3));
    }

    #[test]
    fn first_runs_never_starve_a_single_width_head_behind_tasks_whose_end_is_unknown() {
        let (mut s, mut p) = (grouped(4), vec![]);
        for id in [1, 2, 3] {
            group_task(&mut s, &mut p, id, 1, "A", 1, 0, Some(0)); // first runs: no end known
        }
        group_task(&mut s, &mut p, 4, 1, "A", 3, 10, None); // head: 3 once two of them end
        group_task(&mut s, &mut p, 5, 1, "B", 1, 0, None);
        s.schedule_tasks();
        assert!(
            !running(&s, 5),
            "it would take a CPU the head needs, and so on forever"
        );
    }

    #[test]
    fn a_range_never_gets_more_workers_than_its_memory_funds() {
        let (mut s, mut p) = (grouped(8), vec![]);
        s.mem_budget = 4000;
        let want = pool::Want {
            cpu_min: 2,
            cpu_max: 8,
            mem_per_worker: 1000,
            mem_fixed: 0,
        };
        add_task(&mut s, &mut p, 1, 1, want, 10, None);
        s.join_group(1);
        s.schedule_tasks();
        assert_eq!(s.tasks[&1].grant, Some(pool::Grant { cpus: 4, mem: 4000 }));
    }

    #[test]
    fn a_history_too_long_to_add_up_never_panics_the_scheduler() {
        let (mut s, mut p) = (grouped(8), vec![]);
        elastic(&mut s, &mut p, 1, "A", (2, 2), 10, None);
        modelled(&mut s, 1, u64::MAX / 1000, u64::MAX / 1000);
        started(&mut s, 1, 2, Instant::now());
        group_task(&mut s, &mut p, 2, 1, "A", 8, 10, None);
        elastic(&mut s, &mut p, 3, "B", (2, 2), 10, None);
        modelled(&mut s, 3, u64::MAX / 1000, u64::MAX / 1000);
        s.schedule_tasks();
        assert!(!running(&s, 2));
    }

    #[test]
    fn a_reservation_counts_cpus_owed_after_the_pool_shrank() {
        let (mut s, mut p) = (grouped(8), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0);
        group_task(&mut s, &mut p, 1, 1, "A", 6, 10, None);
        started(&mut s, 1, 6, t0);
        group_task(&mut s, &mut p, 2, 1, "A", 2, 5, None);
        started(&mut s, 2, 2, t0);
        s.resize(4); // 4 owed: the 2 back at 5 s still leave it 2 short
        group_task(&mut s, &mut p, 3, 1, "A", 2, 10, None);
        s.schedule_tasks();
        assert_eq!(
            s.head.map(|h| h.1),
            Some(Some(t0 + Duration::from_secs(10)))
        );
    }

    #[test]
    fn overdue_tasks_come_back_one_by_one_like_unknown_ones() {
        // Both should have ended 10 s ago: when either will is unknown, so they never count as one
        // release that the tasks behind could take, one at a time, before the head gets its 5.
        let (mut s, mut p) = (grouped(8), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0 + Duration::from_secs(20));
        group_task(&mut s, &mut p, 1, 1, "A", 3, 10, None);
        started(&mut s, 1, 3, t0);
        group_task(&mut s, &mut p, 2, 1, "A", 2, 10, None);
        started(&mut s, 2, 2, t0);
        group_task(&mut s, &mut p, 3, 1, "A", 5, 20, None); // 3 free: not its 5
        for id in [4, 5, 6] {
            group_task(&mut s, &mut p, id, 1, "A", 1, 5, None); // shorter: behind it
        }
        s.schedule_tasks();
        assert!(!running(&s, 3));
        let backfilled = [4, 5, 6].iter().filter(|&&id| running(&s, id)).count();
        assert_eq!(
            backfilled, 1,
            "only what the head's 5 leaves when the first ends"
        );
    }

    #[test]
    fn backfills_in_later_passes_never_take_what_the_head_waits_for() {
        // Two tasks with no duration hold 3 and 2 of 8; the head needs 5, so it waits for the
        // first to end. Tasks that arrive one pass at a time may share what its 5 leaves then
        // (1), never take it again each pass, as if a known end came back before the unknown one.
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 3, 0, Some(0));
        group_task(&mut s, &mut p, 2, 1, "A", 2, 0, Some(0));
        group_task(&mut s, &mut p, 3, 1, "A", 5, 20, None);
        for id in [4, 5] {
            group_task(&mut s, &mut p, id, 1, "A", 1, 10, None); // behind it: shorter
            s.schedule_tasks();
        }
        assert!(!running(&s, 3));
        assert!(
            s.free + 3 >= 5,
            "the head fits when the first ends: {} free",
            s.free
        );
    }

    #[test]
    fn backfills_with_no_duration_in_later_passes_never_take_what_the_head_waits_for() {
        // One task holds 4 of 8 for 10 s; the head needs 5, so it waits for it. First runs that
        // arrive one pass at a time may share the 3 its 5 leaves then, never take more.
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 4, 10, Some(0));
        group_task(&mut s, &mut p, 2, 1, "A", 5, 0, None); // no duration either: first by arrival
        for id in [3, 4, 5, 6] {
            group_task(&mut s, &mut p, id, 1, "A", 1, 0, None);
            s.schedule_tasks();
        }
        assert!(!running(&s, 2));
        assert!(
            s.free + 4 >= 5,
            "the head fits when the first ends: {} free",
            s.free
        );
    }

    #[test]
    fn after_the_pool_shrinks_a_backfills_release_counts_when_the_head_needs_it() {
        // 10 CPUs: holders of 2 (back at 10 s) and 2 (at 30 s), the head needs 7: reserved at
        // 10 s, and a 1-CPU task due at 20 s backfills into its spare. Then the pool shrinks to 9:
        // the head now needs that task's CPU too, so it fits at 20 s, not 30.
        let (mut s, mut p) = (grouped(10), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0);
        group_task(&mut s, &mut p, 1, 1, "A", 2, 10, Some(0));
        group_task(&mut s, &mut p, 2, 1, "A", 2, 30, Some(0));
        group_task(&mut s, &mut p, 3, 1, "A", 7, 40, None);
        group_task(&mut s, &mut p, 4, 1, "A", 1, 20, None);
        s.schedule_tasks();
        assert!(running(&s, 4) && !running(&s, 3));
        s.resize(9);
        s.schedule_tasks();
        assert_eq!(
            s.head.and_then(|h| h.1),
            Some(t0 + Duration::from_secs(20)),
            "the head fits when the backfill ends"
        );
    }

    #[test]
    fn when_memory_falls_a_backfills_release_counts_when_the_head_needs_it() {
        // 10 CPUs, 1100 MB free: holders of 100 MB (back at 10 s) and 300 MB (at 30 s); the head
        // needs 1000 MB: reserved at 10 s, and a 200 MB task due at 20 s backfills into its spare.
        // Then outside load takes 150 MB: the head now needs that task's memory too, so it fits at
        // 20 s, not 30, and a task due at 25 s waits rather than delay it.
        let (mut s, mut p) = (easy(10, 10_000), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0);
        s.os_avail_mb = || 1100;
        easy_task(&mut s, &mut p, 1, 1, 2, 100, 10, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 2, 300, 30, Some(0));
        easy_task(&mut s, &mut p, 3, 1, 7, 1000, 40, None);
        easy_task(&mut s, &mut p, 4, 1, 1, 200, 20, None);
        s.schedule_tasks();
        assert!(running(&s, 4) && !running(&s, 3));
        s.os_avail_mb = || 750; // its 200 MB in use, and 150 MB more outside
        easy_task(&mut s, &mut p, 5, 1, 1, 100, 25, None);
        s.schedule_tasks();
        assert_eq!(
            s.head.and_then(|h| h.1),
            Some(t0 + Duration::from_secs(20)),
            "the head fits when the backfill ends"
        );
        assert!(!running(&s, 5), "it would end after the head's start");
    }

    #[test]
    fn a_pool_that_shrinks_and_regrows_lets_no_more_backfills_take_what_the_head_waits_for() {
        // A task with no duration holds 6 of 10; the head needs 8, so it waits for it, and two
        // 30 s tasks share what its 8 leave. The pool dipping to 9 and back changes none of that.
        let (mut s, mut p) = (grouped(10), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 6, 0, Some(0));
        group_task(&mut s, &mut p, 2, 1, "A", 8, 40, None);
        for id in 3..=6 {
            group_task(&mut s, &mut p, id, 1, "A", 1, 30, None);
        }
        s.schedule_tasks();
        let backfilled = |s: &Server| (3..=6).filter(|&id| running(s, id)).count();
        assert_eq!(backfilled(&s), 2);
        for pool in [9, 10] {
            s.resize(pool);
            s.schedule_tasks();
        }
        assert_eq!(backfilled(&s), 2, "the head fits when the first ends");
    }

    #[test]
    fn a_backfill_the_head_needs_stays_needed_when_it_runs_over() {
        // As after the pool shrinks above: the head waits for the 1-CPU backfill due at 20 s. At
        // 21 s it's overdue, so it may end any moment: a task due at 25 s would delay the head.
        let (mut s, mut p) = (easy(10, 10_000), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0);
        easy_task(&mut s, &mut p, 1, 1, 2, 0, 10, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 2, 0, 30, Some(0));
        easy_task(&mut s, &mut p, 3, 1, 7, 0, 40, None);
        easy_task(&mut s, &mut p, 4, 1, 1, 0, 20, None);
        s.schedule_tasks();
        assert!(running(&s, 4) && !running(&s, 3));
        s.resize(9);
        s.clock = Some(t0 + Duration::from_secs(10));
        s.end_task(1);
        s.schedule_tasks();
        s.clock = Some(t0 + Duration::from_secs(21));
        easy_task(&mut s, &mut p, 5, 1, 2, 0, 4, None);
        s.schedule_tasks();
        assert!(!running(&s, 5), "the head may start any moment");
    }

    #[test]
    fn a_backfills_known_end_never_spends_what_an_unknown_end_brings_the_head() {
        // Tasks with no duration hold 3 and 2 of 8; the head needs 5, and a 1-CPU task due at 30 s
        // shares what its 5 leave. When the 2 come back, the head still starts when the 3 do,
        // which may be any moment: a task due at 18 s can't take them.
        let (mut s, mut p) = (easy(8, 10_000), vec![]);
        let t0 = Instant::now();
        s.clock = Some(t0);
        easy_task(&mut s, &mut p, 1, 1, 3, 0, 0, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 2, 0, 0, Some(0));
        easy_task(&mut s, &mut p, 3, 1, 5, 0, 40, None);
        easy_task(&mut s, &mut p, 4, 1, 1, 0, 30, None);
        s.schedule_tasks();
        assert!(running(&s, 4) && !running(&s, 3));
        s.clock = Some(t0 + Duration::from_secs(2));
        s.end_task(2);
        s.schedule_tasks();
        s.clock = Some(t0 + Duration::from_secs(3));
        easy_task(&mut s, &mut p, 5, 1, 3, 0, 15, None);
        s.schedule_tasks();
        assert!(!running(&s, 5), "the head may start any moment");
    }

    #[test]
    fn cpus_released_at_one_moment_count_together() {
        let (mut s, mut p) = (grouped(8), vec![]);
        let at = Instant::now();
        for id in [1, 2] {
            elastic(&mut s, &mut p, id, "A", (3, 3), 10, None);
            started(&mut s, id, 3, at); // both end at 10 s: 6 back at once
        }
        elastic(&mut s, &mut p, 3, "A", (4, 6), 30, None); // head: 6 of the 8 then, 2 spare
        group_task(&mut s, &mut p, 4, 1, "B", 2, 0, None); // unknown duration: only the spare
        s.schedule_tasks();
        assert!(!running(&s, 3));
        assert!(running(&s, 4), "the head leaves 2 of the 8 back at 10 s");
    }

    #[test]
    fn an_older_runs_elastic_task_still_goes_before_a_younger_runs() {
        let (mut s, mut p) = (grouped(8), vec![]);
        group_task(&mut s, &mut p, 1, 1, "A", 4, 15, Some(0));
        elastic(&mut s, &mut p, 2, "B", (2, 8), 10, Some(8.0)); // younger run, asked first
        elastic(&mut s, &mut p, 3, "A", (2, 8), 10, Some(8.0)); // A's, older: the 4 free
        s.schedule_tasks();
        assert_eq!(s.tasks[&3].grant.map(|g| g.cpus), Some(4));
        assert!(!running(&s, 2));
    }

    fn labelled(s: &mut Server, id: u64, run: &str, task: &str) {
        let t = s.tasks.get_mut(&id).unwrap();
        t.info.run = run.into();
        t.info.task = task.into();
    }

    fn why(snap: &snapshot::Snapshot, id: u64) -> (String, String) {
        let t = snap.queue.iter().find(|t| t.id == id).expect("queued");
        (
            t.blocked.clone().unwrap_or_default(),
            t.why.clone().unwrap_or_default(),
        )
    }

    #[test]
    fn the_snapshot_says_why_each_task_waits_and_when_the_head_is_reserved() {
        let (mut s, mut p) = (easy(5, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 3, 0, 10, Some(0)); // running, ends in ~10 s
        easy_task(&mut s, &mut p, 2, 1, 5, 0, 30, None); // head: all 5
        easy_task(&mut s, &mut p, 3, 1, 1, 0, 5, None); // backfills
        easy_task(&mut s, &mut p, 4, 1, 1, 0, 20, None); // would end after the reservation
        easy_task(&mut s, &mut p, 5, 1, 1, 0, 0, None); // unknown duration
        for id in 1..6 {
            labelled(&mut s, id, "feat-x", &format!("app:t{id}"));
        }
        s.schedule_tasks();
        let snap = s.snapshot();
        assert_eq!(snap.sched, "easy");
        assert_eq!((snap.nominal, snap.pool, snap.used), (5, 5, 4));
        let head = snap.head.clone().expect("a head");
        assert_eq!(head.id, 2);
        let r = head.reservation_in_s.expect("a reservation time");
        assert!((9.0..=10.5).contains(&r), "reservation in {r}");
        assert_eq!(
            snap.queue.iter().map(|t| t.id).collect::<Vec<_>>(),
            vec![2, 4, 5]
        );
        assert_eq!(
            snap.running.iter().map(|t| t.id).collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert_eq!(snap.running[0].task, "app:t1");
        assert_eq!(snap.running[0].run, "feat-x");
        let (b, w) = why(&snap, 2);
        assert_eq!(b, "cpu", "{w}");
        let (b, w) = why(&snap, 4);
        assert_eq!(b, "reservation");
        assert!(w.contains("after"), "{w}");
        let (b, w) = why(&snap, 5);
        assert_eq!(b, "reservation");
        assert!(w.contains("unknown"), "{w}");
    }

    #[test]
    fn a_task_held_back_for_a_higher_class_head_waits_on_priority() {
        let (mut s, mut p) = (easy(4, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 2, 1, 0, 10, Some(0));
        easy_task(&mut s, &mut p, 2, 0, 4, 0, 30, None); // interactive head
        easy_task(&mut s, &mut p, 3, 2, 1, 0, 60, None); // background: fits now, ends too late
        s.schedule_tasks();
        assert_eq!(why(&s.snapshot(), 3).0, "priority");
    }

    #[test]
    fn waits_caused_by_the_backstops_say_so() {
        let (mut s, mut p) = (easy(4, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 1, 0, 10, Some(0));
        s.resize(2); // the CPU feedback loop shrank the pool
        easy_task(&mut s, &mut p, 2, 1, 2, 0, 10, None); // fits the nominal 4's 3 free, not the 1
        s.schedule_tasks();
        let snap = s.snapshot();
        assert_eq!((snap.nominal, snap.pool), (4, 2));
        assert_eq!(why(&snap, 2).0, "backstop");

        let (mut s, mut p) = (easy(8, 10_000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 1, 500, 10, Some(0));
        s.mem_pressured = true;
        easy_task(&mut s, &mut p, 2, 1, 1, 500, 10, None);
        s.schedule_tasks();
        let snap = s.snapshot();
        assert!(snap.mem_backstop);
        let (b, w) = why(&snap, 2);
        assert_eq!(b, "backstop");
        assert!(w.contains("memory pressure"), "{w}");
    }

    #[test]
    fn runs_are_listed_oldest_first_with_their_progress() {
        let (mut s, mut p) = (grouped(4), vec![]);
        // Labels arrive with the request, before the task joins its group.
        easy_task(&mut s, &mut p, 1, 1, 1, 0, 5, Some(0));
        s.tasks.get_mut(&1).unwrap().group = "A".into();
        labelled(&mut s, 1, "first-branch", "a:one");
        s.join_group(1);
        s.tasks.get_mut(&1).unwrap().done = true;
        s.end_task(1);
        group_task(&mut s, &mut p, 2, 1, "A", 2, 20, Some(0));
        easy_task(&mut s, &mut p, 3, 1, 1, 0, 5, Some(0));
        s.tasks.get_mut(&3).unwrap().group = "B".into();
        labelled(&mut s, 3, "second-branch", "b:one");
        s.join_group(3);
        group_task(&mut s, &mut p, 4, 1, "A", 4, 30, None);
        s.schedule_tasks();
        let snap = s.snapshot();
        let runs: Vec<_> = snap
            .runs
            .iter()
            .map(|r| (r.label.as_str(), r.done, r.running, r.queued))
            .collect();
        // A run's label is its first request's.
        assert_eq!(
            runs,
            vec![("first-branch", 1, 1, 1), ("second-branch", 0, 1, 0)]
        );
        let eta = snap.runs[0].eta_s.expect("an estimate");
        assert!(eta >= 29.0, "run A has a 30 s task still queued: {eta}");
    }

    #[test]
    fn watchers_get_a_snapshot_then_events_including_backfills_and_reclaims() {
        let (mut s, mut p) = (easy(5, 10_000), vec![]);
        let (a, b) = UnixStream::pair().unwrap();
        b.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut r = BufReader::new(b);
        s.watch(a);
        let mut line = String::new();
        r.read_line(&mut line).unwrap();
        assert!(matches!(
            serde_json::from_str::<snapshot::Line>(&line).unwrap(),
            snapshot::Line::Snapshot(_)
        ));
        easy_task(&mut s, &mut p, 1, 1, 3, 0, 10, Some(0));
        easy_task(&mut s, &mut p, 2, 1, 5, 0, 30, None);
        easy_task(&mut s, &mut p, 3, 1, 1, 0, 5, None);
        labelled(&mut s, 2, "feat-x", "app:e2e");
        labelled(&mut s, 3, "feat-y", "lib:lint");
        s.schedule_tasks();
        s.end_task(3); // its wrapper vanished without DONE
        let mut events = vec![];
        for _ in 0..2 {
            line.clear();
            r.read_line(&mut line).unwrap();
            match serde_json::from_str::<snapshot::Line>(&line).unwrap() {
                snapshot::Line::Event(e) => events.push(e),
                snapshot::Line::Snapshot(_) => {}
            }
        }
        let grant = &events[0];
        assert_eq!(grant["ev"], "grant");
        assert_eq!(grant["id"], 3);
        assert_eq!(grant["task"], "lib:lint");
        assert_eq!(grant["backfill"], true);
        assert_eq!(grant["ahead_of"], 2);
        assert_eq!(grant["ahead_of_task"], "app:e2e");
        let end = &events[1];
        assert_eq!(end["ev"], "grant_end");
        assert_eq!(end["reclaimed"], true);
    }

    #[test]
    fn a_late_watcher_gets_the_recent_events_after_its_first_snapshot() {
        let (mut s, mut p) = (easy(5, 10_000), vec![]);
        for id in 1..=25 {
            easy_task(&mut s, &mut p, id, 1, 1, 0, 1, None);
            s.schedule_tasks();
            s.end_task(id);
        }
        let (a, b) = UnixStream::pair().unwrap();
        b.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s.watch(a);
        let lines: Vec<String> = BufReader::new(b)
            .lines()
            .take(21)
            .map(|l| l.unwrap())
            .collect();
        assert!(lines[0].starts_with("{\"snapshot\""));
        let events: Vec<serde_json::Value> = lines[1..]
            .iter()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()["event"].clone())
            .collect();
        // The last 20 of 50 events (a grant and a release per task), oldest first.
        assert_eq!(events.len(), 20);
        assert_eq!(
            (events[0]["ev"].as_str(), events[0]["id"].as_u64()),
            (Some("grant"), Some(16))
        );
        assert_eq!(
            (events[19]["ev"].as_str(), events[19]["id"].as_u64()),
            (Some("grant_end"), Some(25))
        );
    }

    #[test]
    fn water_fill() {
        // Two equal gate leases split 14 evenly.
        assert_eq!(
            targets(14, vec![lease(1, 2, 14, 1), lease(1, 2, 14, 2)]),
            vec![7, 7]
        );
        // A small lease is capped at its want; the rest goes to the big one.
        assert_eq!(
            targets(14, vec![lease(1, 2, 2, 1), lease(1, 2, 14, 2)]),
            vec![2, 12]
        );
        // Interactive (4) vs background (1): 4:1.
        assert_eq!(
            targets(10, vec![lease(2, 1, 10, 1), lease(0, 4, 10, 2)]),
            vec![2, 8]
        );
        // Never more than the pool in total.
        let t = targets(
            14,
            vec![lease(1, 2, 14, 1), lease(1, 2, 14, 2), lease(1, 2, 14, 3)],
        );
        assert_eq!(t.iter().sum::<usize>(), 14);
    }

    /// A fresh directory for a test's event record, and its records of one kind.
    fn record_dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("nicely-rec-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    fn records(dir: &std::path::Path, kind: &str) -> Vec<serde_json::Value> {
        let mut out = Vec::new();
        for f in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            for l in std::fs::read_to_string(f.path()).unwrap().lines() {
                let v: serde_json::Value = serde_json::from_str(l).unwrap();
                if v["kind"] == kind {
                    out.push(v);
                }
            }
        }
        out.sort_by_key(|v| v["t"].as_u64());
        out
    }

    #[test]
    fn the_machine_is_sampled_into_the_record_every_ten_seconds() {
        let dir = record_dir("samples");
        let mut s = easy(4, 1000);
        s.events = Some(dir.clone());
        for t in [0, 5_000, 9_999, 10_000, 19_000, 20_500] {
            s.maybe_sample(t);
        }
        let got = records(&dir, "sample");
        let ts: Vec<u64> = got.iter().map(|v| v["t"].as_u64().unwrap()).collect();
        assert_eq!(ts, [0, 10_000, 20_500]);
        let v = &got[0];
        assert_eq!(v["cpus_pool"], 4);
        assert_eq!(v["mem_budget_mb"], 1000);
        for k in [
            "cpus_nominal",
            "cpus_granted",
            "cores_busy",
            "cores_ours",
            "cores_outside",
            "mem_reserved_mb",
            "mem_avail_mb",
            "load1",
            "psi_cpu_pct",
            "pressure",
            "mem_backstop",
            "running",
            "queued",
        ] {
            assert!(v.get(k).is_some(), "sample lacks {k}: {v}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_waiting_tasks_time_is_charged_to_what_blocked_it() {
        let mut s = easy(4, 1000);
        let mut peers = Vec::new();
        easy_task(&mut s, &mut peers, 1, 2, 4, 100, 10, Some(1));
        easy_task(&mut s, &mut peers, 2, 2, 4, 100, 10, None);
        s.schedule_tasks();
        assert_eq!(s.tasks[&2].blocked.as_ref().unwrap().0, "cpu");
        s.charge_waits(Instant::now() + Duration::from_secs(5));
        assert!(s.tasks[&2].rec.wait.by["cpu"] >= 5_000);
        assert!(
            s.tasks[&1].rec.wait.by.is_empty(),
            "a running task doesn't wait"
        );
    }

    #[test]
    fn a_finished_task_is_recorded_with_its_labels_request_grant_width_wait_and_outcome() {
        let dir = record_dir("task");
        let mut s = easy(8, 4000);
        s.events = Some(dir.clone());
        let mut peers = Vec::new();
        easy_task(&mut s, &mut peers, 7, 1, 3, 600, 20, Some(4));
        labelled(&mut s, 7, "fix-login", "web:e2e");
        {
            let t = s.tasks.get_mut(&7).unwrap();
            t.group = "4242".into();
            t.done = true;
            t.info.thread = Some("th-1".into());
            t.info.enforce = Some("watchdog".into());
            t.info.hist_mb = Some(500);
            t.rec.wait.by.insert("reservation", 1_500);
            t.rec.started_ms = 1_000;
            t.rec.exit = Some(3);
            t.rec.peak_mb = Some(420);
            t.rec.cpu_ms = Some(9_000);
        }
        s.end_task(7);
        let got = records(&dir, "task");
        assert_eq!(got.len(), 1);
        let v = &got[0];
        assert_eq!(v["run"], "fix-login");
        assert_eq!(v["task"], "web:e2e");
        assert_eq!(v["thread"], "th-1");
        assert_eq!(v["group"], "4242");
        assert_eq!(v["class"], "gate");
        assert_eq!(v["cpus_min"], 3);
        assert_eq!(v["cpus_max"], 3);
        assert_eq!(v["mem_fixed_mb"], 600);
        assert_eq!(v["width"], 3, "the width it actually ran at");
        assert_eq!(v["mem_mb"], 600);
        assert_eq!(v["enforce"], "watchdog");
        assert_eq!(v["wait_ms"], 1_500);
        assert_eq!(v["wait_by"], serde_json::json!({"reservation": 1_500}));
        assert_eq!(v["start_ms"], 1_000);
        assert!(v["duration_ms"].as_u64().unwrap() >= 4_000);
        assert_eq!(v["est_ms"], 20_000);
        assert_eq!(v["est_mem_mb"], 500);
        assert_eq!(v["peak_mb"], 420);
        assert_eq!(v["cpu_ms"], 9_000, "the task tree's user + system CPU time");
        assert_eq!(v["exit"], 3);
        assert_eq!(v["oom"], false);
        assert_eq!(v["clean"], true);
        assert_eq!(v["ran"], true);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_snapshot_shows_a_tasks_cpu_time_average_cores_and_learned_cores() {
        let (mut s, mut p) = (easy(8, 4000), vec![]);
        easy_task(&mut s, &mut p, 1, 1, 4, 0, 0, Some(10)); // running for 10 s
        easy_task(&mut s, &mut p, 2, 1, 4, 0, 0, None);
        s.tasks.get_mut(&1).unwrap().cpu_ms = Some(25_000);
        s.tasks.get_mut(&1).unwrap().group = "A".into();
        s.join_group(1);
        s.tasks.get_mut(&2).unwrap().info.hist_cores = Some(2.5);
        let snap = s.snapshot();
        let r = &snap.running[0];
        assert_eq!(r.cpu_ms, Some(25_000));
        let cores = r.cores.unwrap();
        assert!((2.0..=2.5).contains(&cores), "25 CPU s over ~10 s: {cores}");
        let q = &snap.queue[0];
        assert_eq!((q.cpu_ms, q.cores, q.hist_cores), (None, None, Some(2.5)));
        let b = snapshot::brief(&snap);
        assert!(b.contains(&format!("4 cpu using {cores:.1}")), "{b}");
        let v = serde_json::to_value(r).unwrap();
        assert!(v["cpu_ms"].is_u64() && v["cores"].is_f64() && v.get("history_cores").is_some());
    }

    #[test]
    fn runs_are_recorded_when_they_start_and_when_they_finish() {
        let dir = record_dir("runs");
        let mut s = easy(8, 4000);
        s.events = Some(dir.clone());
        let mut peers = Vec::new();
        // A run whose `moon` has exited, and one named by NICELY_GROUP that just goes idle.
        let mut gone = Command::new("true").spawn().unwrap();
        gone.wait().unwrap();
        let dead = gone.id().to_string();
        for (id, g) in [(1, dead.as_str()), (2, "named")] {
            easy_task(&mut s, &mut peers, id, 1, 1, 10, 1, Some(0));
            s.tasks.get_mut(&id).unwrap().group = g.into();
            labelled(&mut s, id, &format!("run-{g}"), "t");
            s.join_group(id);
        }
        let starts = records(&dir, "run_start");
        assert_eq!(starts.len(), 2);
        assert_eq!(starts[0]["group"], dead.as_str());
        assert_eq!(starts[0]["run"], format!("run-{dead}"));
        // Still running: nothing finishes.
        s.finish_runs(Instant::now());
        assert!(records(&dir, "run_finish").is_empty());
        s.end_task(1);
        s.end_task(2);
        // The exited moon's run is over; the named one is only idle.
        s.finish_runs(Instant::now());
        let fin = records(&dir, "run_finish");
        assert_eq!(fin.len(), 1);
        assert_eq!(fin[0]["group"], dead.as_str());
        assert_eq!(fin[0]["tasks"], 1);
        assert!(fin[0]["duration_ms"].as_u64().is_some());
        // Ten idle minutes end the other; each run finishes once.
        s.finish_runs(Instant::now() + Duration::from_secs(601));
        s.finish_runs(Instant::now() + Duration::from_secs(700));
        let fin = records(&dir, "run_finish");
        assert_eq!(fin.len(), 2);
        assert_eq!(fin[1]["group"], "named");
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn door_dir(tag: &str) -> std::path::PathBuf {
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
        // Connected, not yet accepted: the kernel holds it in the listener's backlog.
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
        // A wrapper is starting a server (it holds the start lock): not now.
        let starting = File::create(sock.with_extension("start")).unwrap();
        assert_eq!(
            unsafe { libc::flock(starting.as_raw_fd(), libc::LOCK_EX) },
            0
        );
        assert!(try_leave(&sock, &door).is_none());
        // A child another test forks while a start lock is open here shares that lock until it
        // execs: before the next step, wait until it's free.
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
                assert!(
                    t.elapsed() < Duration::from_secs(30),
                    "the start lock stays held"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        drop(starting);
        lock_free();
        // A client got in: the socket stays where it was, and it still connects.
        let c = UnixStream::connect(&sock).unwrap();
        assert!(try_leave(&sock, &door).is_none());
        assert!(UnixStream::connect(&sock).is_ok(), "the socket is back");
        let (a, la) = door.accept().unwrap();
        let (b, lb) = door.accept().unwrap();
        drop((c, a, b, la, lb));
        // Nobody: the socket goes, and the start lock stays held until this server is gone, so a
        // wrapper that finds no socket waits for it rather than failing to start its own.
        // Quiet now, so only the start lock can keep it: retry while a sibling's fork shares it
        // (testing it free first would open a lock of our own for a fork to share).
        let t = Instant::now();
        let held = loop {
            if let Some(held) = try_leave(&sock, &door) {
                break held;
            }
            assert!(
                t.elapsed() < Duration::from_secs(30),
                "a quiet server never leaves"
            );
            std::thread::sleep(Duration::from_millis(10));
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
    fn an_idle_server_expires_after_its_idle_time_and_any_task_resets_it() {
        let mut s = easy(4, 1000);
        s.idle_exit = Some(Duration::from_secs(600));
        let t0 = Instant::now();
        let at = |secs| t0 + Duration::from_secs(secs);
        assert!(!s.idle_expired(at(0)));
        assert!(!s.idle_expired(at(599)));
        assert!(s.idle_expired(at(600)));
        // A task (waiting or running) is activity: the clock starts again once it's gone.
        let mut peers = Vec::new();
        easy_task(&mut s, &mut peers, 1, 2, 1, 10, 0, None);
        assert!(!s.idle_expired(at(700)));
        s.end_task(1);
        assert!(!s.idle_expired(at(800)));
        assert!(!s.idle_expired(at(1399)));
        assert!(s.idle_expired(at(1400)));
        // Never, when idle exit is off.
        s.idle_exit = None;
        assert!(!s.idle_expired(at(100_000)));
    }
}
