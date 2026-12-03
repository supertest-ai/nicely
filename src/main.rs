//! lease: a per-user CPU lease server speaking the GNU make jobserver protocol.
//!
//! `lease serve` owns a pool of tokens (default: core count). `lease run -n N --class C -- cmd`
//! asks for up to N tokens and runs `cmd` with `MAKEFLAGS=-j --jobserver-auth=fifo:PATH`, where PATH
//! is a private fifo holding the lease's tokens minus the implicit one. The server rebalances
//! leases every tick by weight (interactive 4, gate 2, background 1): it tops up leases below their
//! share from free pool tokens and takes back only *free* tokens (never kills) from leases above it.
//! When the client's socket closes the server reclaims every token the lease had, deletes the fifo,
//! and, if the client did not say DONE (crash, kill -9), SIGTERMs the command's process group.
//!
//! Priority reserve (`--reserve R`): an implicit token can't be taken back, so an interactive lease
//! arriving at a full pool would wait for a whole lease to end. Instead it is admitted at once with
//! its implicit token on credit, as long as the pool is overcommitted by fewer than R tokens; the
//! debt is repaid from the next tokens other leases release (they are over their share by then).
//!
//! Feedback (`--feedback`): every second the server measures busy cores machine-wide and subtracts the
//! cores its leases' process trees used; what is left (minus `--baseline`) is ungoverned demand. Median of
//! the last 5 s, then smoothed over ~10 s, it sets the pool's effective size, nominal - ambient, never below `--floor`, changed only
//! when at least BAND away for a dwell (5 s to shrink; BAND + 1 and 15 s to grow). Shrinking takes back only free
//! tokens; tokens over the new size are debt until released.
//!
//! Memory (`lease workers --mb M --max N -- tool ... {n}`): memory is held by resident workers, not by
//! running tests, so it is granted per tool at start, as a worker count. The server grants
//! n = min(N, budget left / M, OS-available / M) and holds n*M MB until the connection closes; it
//! waits until at least one worker fits, and always grants one when nothing else holds memory. M is
//! declared, or learned: each run's peak tree memory per worker is recorded per command and used,
//! with 25% headroom, next time. The grant is the plan; `--enforce` is the guarantee: a tool whose
//! tree outgrows 1.5x its grant is stopped (Linux: a systemd user scope with MemoryMax = 1.5x grant
//! and MemorySwapMax = 0, so the kernel OOM-kills inside the tool alone; macOS: the server SIGTERMs
//! the tool's process group), instead of the machine swapping for everyone. (MemoryHigh is not used:
//! past it the kernel throttles and swaps the tool for as long as it keeps allocating, which is the
//! slow death the cap is there to prevent, just contained.)
mod pool;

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
const GROW_DWELL: u32 = 15;
const BAND: usize = 2;
/// 1 - exp(-1/10): a 10 s time constant at one sample a second, like PSI's avg10.
const EMA_ALPHA: f64 = 0.095;

const DEFAULT_WORKER_MB: usize = 1024;

/// Workers of `mb` each that fit now (0: wait). One always fits when nothing else holds memory.
fn mem_grant(
    budget: usize,
    reserved: usize,
    os_avail: usize,
    mb: usize,
    max: usize,
    others: bool,
) -> usize {
    let n = (budget.saturating_sub(reserved).min(os_avail) / mb.max(1)).min(max);
    if n == 0 && !others { 1 } else { n }
}

/// MB per worker: the last observed peak with 25% headroom, or the declared size if larger.
fn mem_estimate(history: &HashMap<String, usize>, key: &str, declared: usize) -> usize {
    match history.get(key) {
        Some(&peak) => (peak * 5 / 4).max(declared),
        None if declared > 0 => declared,
        None => DEFAULT_WORKER_MB,
    }
}

/// (physical, available now) memory in MB.
#[allow(deprecated)]
fn mem_mb() -> (usize, usize) {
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

fn history_path() -> PathBuf {
    let base = std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").unwrap_or_default()).join(".local/state")
        });
    base.join("lease/workers.tsv")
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
    fn new(nominal: usize, floor: usize, baseline: f64) -> Self {
        Ctl {
            nominal,
            floor: floor.clamp(1, nominal),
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

/// pid -> (ppid, own + reaped children CPU seconds, memory KB), for this user's processes.
#[allow(deprecated)] // libc's mach bindings point at the mach2 crate; not worth a dependency for 3 calls
fn proc_table() -> HashMap<i32, (i32, f64, u64)> {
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
        for &pid in &pids[..n.max(0) as usize] {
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
                    ),
                );
            }
        }
    }
    t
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

fn cpu_sample(roots: &[i32]) -> CpuSample {
    let table = proc_table();
    let mut kids: HashMap<i32, Vec<i32>> = HashMap::new();
    for (&pid, &(ppid, _, _)) in &table {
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
    PathBuf::from(base).join(format!("lease-{}", uid()))
}

fn sock_path() -> PathBuf {
    std::env::var_os("LEASE_SOCK").map_or_else(|| runtime_dir().join("lease.sock"), PathBuf::from)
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

fn now_ms() -> u128 {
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
    Workers {
        id: u64,
        mb: usize,
        max: usize,
        key: String,
        enforce: bool,
        stream: UnixStream,
    },
}

/// A tool's memory: `n` workers of `mb` MB, held until its connection closes.
struct Mem {
    declared: usize,
    max: usize,
    key: String,
    enforce: bool,
    mb: usize,
    n: usize,
    stream: UnixStream,
    pgid: Option<i32>,
    peak_kb: u64,
    stopped: bool,
    seq: u64,
    asked: Instant,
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
    mems: HashMap<u64, Mem>,
    mem_budget: usize,
    /// Command key -> last observed peak MB per worker.
    history: HashMap<String, usize>,
    /// Last tick: machine busy cores, our leases' cores, tokens in use, PSI.
    sample: (f64, f64, usize, Option<f64>),
    leases: HashMap<u64, Lease>,
    log: Option<File>,
    seq: u64,
    tx: Option<mpsc::Sender<Ev>>,
}

impl Server {
    fn new(pool: usize, reserve: usize) -> Self {
        Server {
            pool,
            free: pool as isize,
            reserve,
            ctl: Ctl::new(pool, (pool / 4).max(1), 0.0),
            feedback: false,
            last_cpu: None,
            mems: HashMap::new(),
            mem_budget: mem_mb().0 * 3 / 4,
            history: HashMap::new(),
            sample: (0.0, 0.0, 0, None),
            leases: HashMap::new(),
            log: None,
            seq: 0,
            tx: None,
        }
    }

    fn granted(&self) -> usize {
        self.leases.values().map(|l| l.granted).sum()
    }

    /// Tokens a waiting lease of this rank may be admitted with: free ones, and for an interactive
    /// lease credit up to `reserve` beyond the pool. (Running leases grow from free tokens only.)
    fn available(&self, rank: u8) -> usize {
        let limit = if rank == 0 {
            self.pool + self.reserve
        } else {
            self.pool
        };
        limit.saturating_sub(self.granted())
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
        self.log(format!(
            "\"ev\":\"resize\",\"from\":{from},\"to\":{pool},\"free\":{free}"
        ));
    }

    /// Ambient = busy cores machine-wide minus the cores our leases' process trees used, over the
    /// last second. Under contention the kernel shares CPUs fairly, so this converges on what
    /// ungoverned work wants; momentary queueing of other processes doesn't count.
    fn reserved_mb(&self) -> usize {
        self.mems.values().map(|m| m.n * m.mb).sum()
    }

    /// Grants waiting tools their workers, in arrival order.
    fn schedule_mem(&mut self) {
        let mut ids: Vec<u64> = self
            .mems
            .iter()
            .filter(|(_, m)| m.n == 0)
            .map(|(id, _)| *id)
            .collect();
        if ids.is_empty() {
            return;
        }
        ids.sort_by_key(|id| self.mems[id].seq);
        let avail = mem_mb().1;
        for id in ids {
            let reserved = self.reserved_mb();
            let m = &self.mems[&id];
            let mb = mem_estimate(&self.history, &m.key, m.declared);
            let n = mem_grant(self.mem_budget, reserved, avail, mb, m.max, reserved > 0);
            if n == 0 {
                break;
            }
            let m = self.mems.get_mut(&id).unwrap();
            (m.n, m.mb) = (n, mb);
            let _ = writeln!(m.stream, "WORKERS {n} {mb}");
            let (key, waited) = (m.key.clone(), m.asked.elapsed().as_millis());
            self.log(format!(
                "\"ev\":\"workers\",\"id\":{id},\"key\":{key:?},\"n\":{n},\"mb\":{mb},\"reserved\":{},\"budget\":{},\"avail\":{avail},\"waited_ms\":{waited}",
                reserved + n * mb,
                self.mem_budget
            ));
        }
    }

    /// Frees a tool's memory and learns its peak per worker for next time.
    fn end_mem(&mut self, id: u64) {
        let Some(m) = self.mems.remove(&id) else {
            return;
        };
        if m.n == 0 || m.peak_kb == 0 {
            return;
        }
        let per = (m.peak_kb >> 10) as usize / m.n;
        self.history.insert(m.key.clone(), per);
        let path = history_path();
        let body: String = self
            .history
            .iter()
            .map(|(k, v)| format!("{k}\t{v}\n"))
            .collect();
        let _ = std::fs::create_dir_all(path.parent().unwrap())
            .and_then(|_| std::fs::write(&path, body));
        self.log(format!(
            "\"ev\":\"workers_end\",\"id\":{id},\"key\":{:?},\"n\":{},\"mb\":{},\"peak_mb\":{},\"peak_per_worker_mb\":{per},\"stopped\":{}",
            m.key,
            m.n,
            m.mb,
            m.peak_kb >> 10,
            m.stopped
        ));
    }

    fn on_tick(&mut self) {
        let roots: Vec<i32> = self
            .leases
            .values()
            .filter_map(|l| l.pgid)
            .chain(self.mems.values().filter_map(|m| m.pgid))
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
        let mut over = vec![];
        for (id, m) in self.mems.iter_mut() {
            let Some(kb) = m.pgid.and_then(|p| cur.trees.get(&p)).map(|t| t.1) else {
                continue;
            };
            m.peak_kb = m.peak_kb.max(kb);
            if m.enforce && !m.stopped && m.n > 0 && (kb >> 10) as usize > m.n * m.mb * 3 / 2 {
                m.stopped = true;
                unsafe { libc::killpg(m.pgid.unwrap(), libc::SIGTERM) };
                over.push((*id, kb >> 10, m.n * m.mb));
            }
        }
        for (id, mb, grant) in over {
            self.log(format!("\"ev\":\"workers_over\",\"id\":{id},\"mb\":{mb},\"grant_mb\":{grant},\"action\":\"SIGTERM\""));
        }
        let ambient = (busy - ours).max(0.0);
        self.sample = (busy, ours, self.in_use(), psi_some10());
        if let Some(p) = self.ctl.step(ambient, self.pool)
            && self.feedback
        {
            self.resize(p);
        }
    }

    fn log(&mut self, line: String) {
        if let Some(f) = &mut self.log {
            let _ = writeln!(f, "{{\"t\":{},{}}}", now_ms(), line);
        }
    }

    /// Weighted water-filling of the pool over active and waiting leases, capped at `want`.
    fn compute_targets(&mut self) {
        let mut ids: Vec<u64> = self.leases.keys().copied().collect();
        ids.sort_by_key(|id| (self.leases[id].rank, self.leases[id].seq));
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

    fn schedule(&mut self) {
        self.compute_targets();
        let mut ids: Vec<u64> = self.leases.keys().copied().collect();
        ids.sort_by_key(|id| (self.leases[id].rank, self.leases[id].seq));
        // A lease is needy while it holds less than its share, whether it waits or runs.
        let needy = self.free < 0
            || ids
                .iter()
                .any(|id| self.leases[id].granted < self.leases[id].target);

        // Take back free tokens from leases above their share (never the implicit one), only for
        // a needy lease: otherwise a lease topped up beyond its share would churn every tick.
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

        // Pass 1, in (priority, arrival) order: admit waiting leases whose share is >= 1 and top up
        // active ones to their share. Pass 2, once every lease has its share: up to what they want.
        for beyond_share in [false, true] {
            if beyond_share && self.leases.values().any(|l| l.granted < l.target) {
                break;
            }
            for id in &ids {
                if !self.leases[id].active() {
                    let (target, rank) = (self.leases[id].target, self.leases[id].rank);
                    if beyond_share || target == 0 {
                        continue;
                    }
                    let g = target.min(self.available(rank));
                    if g == 0 {
                        continue;
                    }
                    match self.open_fifo(*id, g) {
                        Ok(()) => {
                            self.free -= g as isize;
                            let l = &self.leases[id];
                            let (cls, want, waited) =
                                (l.class.clone(), l.want, l.asked.elapsed().as_millis());
                            self.log(format!(
                                "\"ev\":\"admit\",\"id\":{id},\"class\":\"{cls}\",\"want\":{want},\"granted\":{g},\"waited_ms\":{waited}"
                            ));
                        }
                        Err(e) => {
                            let l = self.leases.get_mut(id).unwrap();
                            let _ = writeln!(l.stream, "ERR {e}");
                            let _ = l.stream.shutdown(std::net::Shutdown::Both);
                        }
                    }
                    continue;
                }
                let avail = self.free.max(0) as usize;
                let l = self.leases.get_mut(id).unwrap();
                let Some(f) = &mut l.fifo else { continue };
                let cap = if beyond_share { l.want } else { l.target };
                let add = cap.saturating_sub(l.granted).min(avail);
                if add == 0 {
                    continue;
                }
                if f.write_all(&vec![b'+'; add]).is_ok() {
                    l.granted += add;
                    self.free -= add as isize;
                    let g = l.granted;
                    self.log(format!(
                        "\"ev\":\"grow\",\"id\":{id},\"n\":{add},\"granted\":{g}"
                    ));
                }
            }
        }
    }

    fn open_fifo(&mut self, id: u64, granted: usize) -> io::Result<()> {
        let dir = runtime_dir();
        let path = dir.join(format!("l{id}.fifo"));
        let _ = std::fs::remove_file(&path);
        let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
        if unsafe { libc::mkfifo(c.as_ptr(), 0o600) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let mut fifo = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&path)?;
        let probe = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&path)?;
        fifo.write_all(&vec![b'+'; granted - 1])?;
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
        let waiting = self.leases.values().filter(|l| !l.active()).count();
        let (busy, ours, in_use, psi) = self.sample;
        let psi = psi.map_or("null".to_string(), |p| p.to_string());
        format!(
            "\"ev\":\"state\",\"pool\":{},\"free\":{},\"waiting\":{waiting},\"busy\":{busy:.2},\"ours\":{ours:.2},\"in_use\":{in_use},\"ambient_ema\":{:.2},\"psi_some10\":{psi},\"mem_reserved\":{},\"mem_avail\":{},\"mems\":[{}],\"leases\":[{}]",
            self.pool,
            self.free,
            self.ctl.ambient,
            self.reserved_mb(),
            mem_mb().1,
            self.mems
                .iter()
                .map(|(id, m)| format!(
                    "{{\"id\":{id},\"n\":{},\"mb\":{},\"rss_peak_mb\":{}}}",
                    m.n,
                    m.mb,
                    m.peak_kb >> 10
                ))
                .collect::<Vec<_>>()
                .join(","),
            leases.join(",")
        )
    }
}

fn client_thread(id: u64, stream: UnixStream, tx: mpsc::Sender<Ev>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut line = String::new();
    while reader.read_line(&mut line).map(|n| n > 0).unwrap_or(false) {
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
            ["WORKERS", mb, max, key, enforce] => match (mb.parse(), max.parse()) {
                (Ok(mb), Ok(max)) if max >= 1 => Some(Ev::Workers {
                    id,
                    mb,
                    max,
                    key: key.to_string(),
                    enforce: *enforce == "1",
                    stream: stream.try_clone().unwrap(),
                }),
                _ => {
                    let _ = writeln!(&stream, "ERR bad request");
                    None
                }
            },
            ["DONE"] => Some(Ev::Done { id }),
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
    let _ = std::fs::remove_file(&sock);
    let listener = UnixListener::bind(&sock)?;
    let log = std::env::var_os("LEASE_LOG")
        .map(|p| OpenOptions::new().create(true).append(true).open(p))
        .transpose()?;
    eprintln!(
        "lease: serving {} tokens on {} (reserve {}, feedback {}, floor {}, baseline {})",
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
        thread::spawn(move || {
            for (id, stream) in listener.incoming().flatten().enumerate() {
                let tx = tx.clone();
                thread::spawn(move || client_thread(id as u64 + 1, stream, tx));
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
    s.tx = Some(tx.clone());
    s.history = std::fs::read_to_string(history_path())
        .unwrap_or_default()
        .lines()
        .filter_map(|l| {
            let (k, v) = l.split_once('\t')?;
            Some((k.to_string(), v.parse().ok()?))
        })
        .collect();
    let mut last_state = Instant::now();
    loop {
        match rx.recv_timeout(TICK) {
            Ok(Ev::Req {
                id,
                want,
                class: c,
                stream,
            }) => {
                let (rank, weight) = class(&c).unwrap();
                s.seq += 1;
                s.leases.insert(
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
                        seq: s.seq,
                        asked: Instant::now(),
                        taker: false,
                    },
                );
                s.log(format!(
                    "\"ev\":\"request\",\"id\":{id},\"class\":\"{c}\",\"want\":{want}"
                ));
            }
            Ok(Ev::Pgid { id, pgid }) => {
                if let Some(l) = s.leases.get_mut(&id) {
                    l.pgid = Some(pgid);
                }
                if let Some(m) = s.mems.get_mut(&id) {
                    m.pgid = Some(pgid);
                }
            }
            Ok(Ev::Workers {
                id,
                mb,
                max,
                key,
                enforce,
                stream,
            }) => {
                s.seq += 1;
                let m = Mem {
                    declared: mb,
                    max,
                    key,
                    enforce,
                    mb: 0,
                    n: 0,
                    stream,
                    pgid: None,
                    peak_kb: 0,
                    stopped: false,
                    seq: s.seq,
                    asked: Instant::now(),
                };
                s.mems.insert(id, m);
            }
            Ok(Ev::Done { id }) => {
                if let Some(l) = s.leases.get_mut(&id) {
                    l.done = true;
                }
            }
            Ok(Ev::Gone { id }) => {
                s.end(id);
                s.end_mem(id);
            }
            Ok(Ev::Taken { id }) => s.taken(id),
            Ok(Ev::Tick) => s.on_tick(),
            Ok(Ev::Status { mut stream }) => {
                let _ = stream.write_all(s.status().as_bytes());
                let _ = stream.shutdown(std::net::Shutdown::Both);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
        }
        s.schedule();
        s.schedule_mem();
        if s.log.is_some() && last_state.elapsed() >= Duration::from_secs(1) {
            last_state = Instant::now();
            let line = s.state_line();
            s.log(line);
        }
    }
}

// ---------------------------------------------------------------- client

fn connect() -> UnixStream {
    UnixStream::connect(sock_path()).unwrap_or_else(|e| {
        eprintln!(
            "lease: cannot reach server at {}: {e}",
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
    let parts: Vec<&str> = line.split_whitespace().collect();
    match parts.as_slice() {
        ["GRANT", g, path] => (s, g.parse().unwrap(), path.to_string()),
        _ => {
            eprintln!("lease: server refused: {}", line.trim());
            exit(70)
        }
    }
}

fn run(n: usize, class: &str, cmd: &[String]) -> i32 {
    let t0 = Instant::now();
    let (s, granted, path) = request(n, class);
    if std::env::var_os("LEASE_VERBOSE").is_some() {
        eprintln!(
            "lease: granted {granted}/{n} ({class}) after {:?}: {path}",
            t0.elapsed()
        );
    }
    let flags = format!("-j --jobserver-auth=fifo:{path}");
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..])
        .env("MAKEFLAGS", &flags)
        .env("CARGO_MAKEFLAGS", &flags)
        .env_remove("MFLAGS")
        .env("LEASE_GRANTED", granted.to_string());
    supervise(s, c)
}

/// `lease workers`: asks for up to `max` workers of `mb` MB, runs `cmd` with `{n}` replaced by the
/// grant (and LEASE_WORKERS=n), and holds the memory until it exits.
fn workers(mb: usize, max: usize, key: Option<String>, enforce: bool, cmd: &[String]) -> i32 {
    let key = key.unwrap_or_else(|| {
        let cwd = std::env::current_dir().unwrap_or_default();
        format!("{}:{}", cwd.display(), cmd.join(" "))
    });
    let key: String = key
        .chars()
        .map(|c| if c.is_whitespace() { '_' } else { c })
        .collect();
    let mut s = connect();
    writeln!(s, "WORKERS {mb} {max} {key} {}", enforce as u8).unwrap();
    let mut line = String::new();
    BufReader::new(s.try_clone().unwrap())
        .read_line(&mut line)
        .unwrap();
    let (n, mb) = match line.split_whitespace().collect::<Vec<_>>().as_slice() {
        ["WORKERS", n, mb] => (n.parse::<usize>().unwrap(), mb.parse::<usize>().unwrap()),
        _ => {
            eprintln!("lease: server refused: {}", line.trim());
            exit(70)
        }
    };
    if std::env::var_os("LEASE_VERBOSE").is_some() {
        eprintln!("lease: {n} workers of {mb} MB for {key}");
    }
    let mut argv: Vec<String> = cmd
        .iter()
        .map(|a| a.replace("{n}", &n.to_string()))
        .collect();
    if enforce && cfg!(target_os = "linux") {
        // Past 1.5x its grant the kernel OOM-kills inside this tool alone; no swapping first.
        let mut pre: Vec<String> = ["systemd-run", "--user", "--scope", "-q", "-p"]
            .map(String::from)
            .into();
        pre.push(format!("MemoryMax={}M", n * mb * 3 / 2));
        pre.extend(["-p", "MemorySwapMax=0", "--"].map(String::from));
        // Chromium moves itself into a scope of its own over the session bus, escaping the cap; without
        // a bus it stays. (systemd-run itself needs the bus, so this goes on the command inside.)
        pre.extend(["env", "DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent"].map(String::from));
        argv.splice(0..0, pre);
    }
    let mut c = Command::new(&argv[0]);
    c.args(&argv[1..])
        .env("LEASE_WORKERS", n.to_string())
        .env("LEASE_WORKER_MB", mb.to_string());
    supervise(s, c)
}

/// Runs the command in its own process group, reports it, forwards signals, says DONE at exit.
fn supervise(mut s: UnixStream, mut c: Command) -> i32 {
    let mut child = c.process_group(0).spawn().unwrap_or_else(|e| {
        eprintln!("lease: {:?}: {e}", c.get_program());
        exit(127)
    });
    let pgid = child.id() as i32;
    writeln!(s, "PGID {pgid}").unwrap();

    let mut signals =
        signal_hook::iterator::Signals::new([libc::SIGINT, libc::SIGTERM, libc::SIGHUP]).unwrap();
    thread::spawn(move || {
        for sig in signals.forever() {
            unsafe { libc::killpg(pgid, sig) };
        }
    });
    let status = child.wait().unwrap();
    let _ = writeln!(s, "DONE");
    match (status.code(), status.signal()) {
        (Some(c), _) => c,
        (None, Some(sig)) => 128 + sig,
        _ => 1,
    }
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
        "usage: lease serve [--pool N] [--reserve R] [--feedback] [--floor F] [--baseline B] [--mem-budget MB]\n       lease workers [--mb M] [--max N] [--key K] [--enforce] -- CMD... ({{n}} = workers granted)\n       lease sample [SECS]\n       lease cpu ROOT_PID...\n       lease run [-n N] [--class interactive|gate|background] -- CMD...\n       lease status\n       lease bench [ITERS]"
    );
    exit(64)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let nproc = thread::available_parallelism().map_or(1, |n| n.get());
    match args.first().map(String::as_str) {
        Some("serve") => {
            let num = |i: usize| -> f64 {
                args.get(i)
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_else(|| usage())
            };
            let (mut pool, mut reserve, mut floor, mut baseline, mut feedback) =
                (nproc, None, None, 0.0, false);
            let mut budget = None;
            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--pool" => pool = num(i + 1) as usize,
                    "--reserve" => reserve = Some(num(i + 1) as usize),
                    "--floor" => floor = Some(num(i + 1) as usize),
                    "--baseline" => baseline = num(i + 1),
                    "--mem-budget" => budget = Some(num(i + 1) as usize),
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
            s.ctl = Ctl::new(pool, floor.unwrap_or((pool / 4).max(1)), baseline);
            s.feedback = feedback;
            if let Some(b) = budget {
                s.mem_budget = b;
            }
            if let Err(e) = serve(s) {
                eprintln!("lease: {e}");
                exit(1)
            }
        }
        Some("run") => {
            let (mut n, mut cls) = (nproc, "gate".to_string());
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
            exit(run(n, &cls, &args[i + 1..]))
        }
        Some("status") => {
            let mut s = connect();
            writeln!(s, "STATUS").unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).unwrap();
            print!("{out}");
        }
        Some("workers") => {
            let (mut mb, mut max, mut key, mut enforce) = (0, nproc, None, false);
            let mut i = 1;
            while i < args.len() && args[i] != "--" {
                let v = args.get(i + 1);
                match args[i].as_str() {
                    "--mb" => mb = v.and_then(|v| v.parse().ok()).unwrap_or_else(|| usage()),
                    "--max" => max = v.and_then(|v| v.parse().ok()).unwrap_or_else(|| usage()),
                    "--key" => key = v.cloned(),
                    "--enforce" => {
                        enforce = true;
                        i += 1;
                        continue;
                    }
                    _ => usage(),
                }
                i += 2;
            }
            if max == 0 || i + 1 >= args.len() {
                usage()
            }
            exit(workers(mb, max, key, enforce, &args[i + 1..]))
        }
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
mod tests {
    use super::*;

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
        }
    }

    fn targets(pool: usize, ls: Vec<Lease>) -> Vec<usize> {
        let mut s = Server::new(pool, 0);
        for (i, l) in ls.into_iter().enumerate() {
            s.leases.insert(i as u64, l);
        }
        s.compute_targets();
        (0..s.leases.len() as u64)
            .map(|i| s.leases[&i].target)
            .collect()
    }

    static ENV: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// A private runtime dir for fifos; holds the env lock while the test runs.
    fn rt_dir(tag: &str) -> (std::sync::MutexGuard<'static, ()>, PathBuf) {
        let g = ENV.lock().unwrap_or_else(|e| e.into_inner());
        let dir = std::env::temp_dir().join(format!("lease-{tag}-{}", std::process::id()));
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
    fn feedback_shrinks_after_dwell_stops_at_floor_and_grows_back() {
        let mut c = Ctl::new(14, 4, 0.0);
        let mut pool = 14;
        // 10 ungoverned busy threads: nothing happens before the shrink dwell, then the pool shrinks
        // to 14 - 10 = 4, and no further under 20 (the floor).
        let ch = drive(&mut c, &mut pool, 10.0, 120);
        assert!(ch[0].0 + 1 >= SHRINK_DWELL as usize, "{ch:?}");
        assert_eq!(pool, 4);
        assert!(drive(&mut c, &mut pool, 20.0, 60).is_empty());
        // Ambient gone: back to the nominal size, growth slower than shrinking.
        let ch = drive(&mut c, &mut pool, 0.0, 300);
        assert_eq!(pool, 14);
        assert!(ch[0].0 + 1 >= GROW_DWELL as usize, "{ch:?}");
    }

    #[test]
    fn feedback_settles_under_noise() {
        // Ambient 3 +- 1.5 per sample for ~33 min: the pool steps down and then never reverses.
        let mut c = Ctl::new(14, 4, 0.0);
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
        let mut c = Ctl::new(14, 4, 0.0);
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
        let mut c = Ctl::new(14, 4, 2.5);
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
            let mut s = Server::new(4, reserve);
            add(&mut s, 1, 2, 1, 4);
            s.schedule();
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
            s.schedule();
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
            s.schedule();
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
        let mut s = Server::new(8, 0);
        let mut l = lease(1, 2, 8, 1);
        l.stream = a;
        s.leases.insert(1, l);
        s.schedule();
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&s.leases[&1].path)
            .unwrap();
        f.read_exact(&mut [0u8; 5]).unwrap(); // 6 busy (5 + implicit), 2 free in the fifo
        s.resize(4);
        s.schedule();
        // The 2 free come back at once; the other 2 over the new size are debt until released.
        assert_eq!((s.leases[&1].granted, s.free), (6, -2));
        f.write_all(b"++").unwrap();
        s.schedule();
        assert_eq!((s.leases[&1].granted, s.free), (4, 0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cpu_counts_a_lease_tree_including_reaped_children() {
        // A shell (the lease's root) runs `yes` for ~1 s, reaps it, writes its children's CPU time as
        // the shell itself counts it (`times`), and stays alive. Whatever the machine's load, the tree
        // measured from outside must match that.
        let out = std::env::temp_dir().join(format!("lease-times-{}", std::process::id()));
        let script = format!(
            "yes > /dev/null & Y=$!; sleep 1; kill $Y; wait $Y; times > {}; sleep 2",
            out.display()
        );
        let mut child = Command::new("sh")
            .args(["-c", &script])
            .process_group(0)
            .spawn()
            .unwrap();
        let root = child.id() as i32;
        let a = cpu_sample(&[root]);
        thread::sleep(Duration::from_millis(1600));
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
        child.kill().unwrap();
        child.wait().unwrap();
        let _ = std::fs::remove_file(&out);
    }

    #[test]
    fn memory_grants_fit_the_budget_and_never_starve() {
        // budget, reserved, OS-available, MB per worker, max workers, others reserved -> workers
        assert_eq!(mem_grant(4000, 0, 10_000, 500, 6, false), 6);
        assert_eq!(mem_grant(4000, 3000, 10_000, 500, 6, true), 2);
        assert_eq!(mem_grant(4000, 4000, 10_000, 500, 6, true), 0); // waits for a release
        assert_eq!(mem_grant(4000, 0, 1200, 500, 6, false), 2); // what the OS has left counts too
        // An estimate bigger than everything still runs one worker once nothing else holds memory.
        assert_eq!(mem_grant(4000, 0, 10_000, 9000, 6, false), 1);
        assert_eq!(mem_grant(4000, 100, 10_000, 9000, 6, true), 0);
    }

    #[test]
    fn learned_estimate_is_the_last_peak_per_worker_with_headroom() {
        let mut h = HashMap::new();
        assert_eq!(mem_estimate(&h, "k", 0), DEFAULT_WORKER_MB);
        assert_eq!(mem_estimate(&h, "k", 700), 700); // declared wins while nothing is learned
        h.insert("k".to_string(), 3500);
        assert_eq!(mem_estimate(&h, "k", 0), 4375);
        assert_eq!(mem_estimate(&h, "k", 700), 4375); // learned beats a smaller declaration
        assert_eq!(mem_estimate(&h, "k", 5000), 5000);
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
}
