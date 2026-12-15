//! Thin OS sampler handler (ADR 0001 §5).
//! Computes self-contained `[t_start, t_end]` machine intervals using `ProcKey { pid, start_time }`
//! counters, multi-generation `(own + reaped)` subtree reconciliation, disjoint `ours_mc` and
//! `yielding_mc`, and `run_liveness`. Also resolves `ProcKey` peer/ancestry observations for `REQ`.
use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::config::DaemonCgroups;
#[cfg(any(target_os = "linux", test))]
use crate::config::{CgroupSegment, DaemonCgroupEntry};
use crate::engine::types::{ProcKey, RunId, UserId};
use crate::engine::wire::{MachineSample, RootUsage, SampleRoot, ScopeObs};
use crate::machine;

/// Linux PSI `memory` `some avg10` threshold (%) for tripping the memory-pressure backstop.
#[cfg(any(target_os = "linux", test))]
const LINUX_PSI_MEM_THRESHOLD_PCT: f64 = 20.0;

/// Host `MemAvailable` scarcity threshold (%) gating both host and task-scope PSI on Linux: below 20% of
/// `MemTotal` (aligning with the default 75% `--mem-budget`, which leaves 25% headroom).
#[cfg(any(target_os = "linux", test))]
const LINUX_HOST_MEM_RESERVE_PCT: u128 = 20;

/// One process entry from a coherent OS process-table snapshot.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ProcEntry {
    pub key: ProcKey,
    pub ppid: i32,
    pub pgid: i32,
    /// Process's own cumulative user + system CPU seconds.
    pub own_cpu: f64,
    /// Cumulative user + system CPU seconds of already-reaped children.
    pub reaped_cpu: f64,
    /// Resident memory (KB).
    pub rss_kb: u64,
}

/// Pure multi-generation `(own + reaped)` subtree CPU reconciliation (ADR 0001 §5).
///
/// Given `prev_table` at `t_start`, `cur_table` at `t_end`, and the set of governed `ProcKey`s
/// at both endpoints (`prev_set`, `cur_set`), computes exact CPU seconds consumed by the closed
/// set `cur_set` without double-counting multi-generation reaped children (`C` reaps `G`, then
/// `P` reaps `C`) and without subtracting surviving descendants that left the tree!
pub fn reconcile_set_cpu(
    prev_table: &HashMap<ProcKey, ProcEntry>,
    cur_table: &HashMap<ProcKey, ProcEntry>,
    prev_set: &HashSet<ProcKey>,
    cur_set: &HashSet<ProcKey>,
) -> f64 {
    let mut delta_own: HashMap<ProcKey, f64> = HashMap::new();
    let mut delta_reaped: HashMap<ProcKey, f64> = HashMap::new();

    for &k in cur_set {
        let Some(cur) = cur_table.get(&k) else {
            continue;
        };
        if let Some(prev) = prev_table.get(&k)
            && prev_set.contains(&k)
        {
            delta_own.insert(k, (cur.own_cpu - prev.own_cpu).max(0.0));
            delta_reaped.insert(k, (cur.reaped_cpu - prev.reaped_cpu).max(0.0));
        } else {
            delta_own.insert(k, cur.own_cpu.max(0.0));
            delta_reaped.insert(k, cur.reaped_cpu.max(0.0));
        }
    }

    // Index `prev_table` by pid for parent-chain walks at `t_start`.
    let prev_by_pid: HashMap<i32, ProcKey> = prev_table.keys().map(|&k| (k.pid, k)).collect();

    // Only subtract starting baselines for processes in `prev_set` that are ABSENT from the
    // FULL `cur_table` (i.e. truly exited, never surviving reparented descendants!).
    for &d_key in prev_set {
        if cur_table.contains_key(&d_key) {
            continue;
        }
        let Some(d_entry) = prev_table.get(&d_key) else {
            continue;
        };
        // Walk `t_start` parent pointers (cycle-guarded) to nearest surviving ancestor in `cur_set`.
        let mut cursor_ppid = d_entry.ppid;
        let mut visited: HashSet<i32> = HashSet::new();
        visited.insert(d_key.pid);
        while cursor_ppid > 0 && visited.insert(cursor_ppid) {
            let Some(&anc_key) = prev_by_pid.get(&cursor_ppid) else {
                break;
            };
            if cur_set.contains(&anc_key) {
                let baseline = d_entry.own_cpu + d_entry.reaped_cpu;
                if let Some(dr) = delta_reaped.get_mut(&anc_key) {
                    *dr = (*dr - baseline).max(0.0);
                }
                break;
            }
            cursor_ppid = prev_table.get(&anc_key).map_or(0, |e| e.ppid);
        }
    }

    let own_sum: f64 = delta_own.values().sum();
    let reaped_sum: f64 = delta_reaped.values().sum();
    (own_sum + reaped_sum).max(0.0)
}

/// Collects all `ProcKey`s in `table` belonging to a single `SampleRoot` (matching its `pgid`
/// or descending from its `root_proc` or `pgid` leader).
pub fn root_members(table: &HashMap<ProcKey, ProcEntry>, root: &SampleRoot) -> HashSet<ProcKey> {
    let mut members: HashSet<ProcKey> = HashSet::new();
    let mut seed_pids: HashSet<i32> = HashSet::new();
    if let Some(rk) = root.root_proc
        && table.contains_key(&rk)
    {
        members.insert(rk);
        seed_pids.insert(rk.pid);
    }
    if let Some(pg) = root.pgid {
        for (&k, e) in table {
            if e.pgid == pg || k.pid == pg {
                members.insert(k);
                seed_pids.insert(k.pid);
            }
        }
    }
    if seed_pids.is_empty() {
        return members;
    }
    // Descendant closure in `table`.
    let mut children_by_ppid: HashMap<i32, Vec<ProcKey>> = HashMap::new();
    for (&k, e) in table {
        children_by_ppid.entry(e.ppid).or_default().push(k);
    }
    let mut stack: Vec<i32> = seed_pids.into_iter().collect();
    let mut seen_pids: HashSet<i32> = stack.iter().copied().collect();
    while let Some(pid) = stack.pop() {
        if let Some(kids) = children_by_ppid.get(&pid) {
            for &ck in kids {
                members.insert(ck);
                if seen_pids.insert(ck.pid) {
                    stack.push(ck.pid);
                }
            }
        }
    }
    members
}

/// Full OS process table with separate `(own_cpu, reaped_cpu)` and `start_time`.
#[allow(deprecated)]
pub fn full_proc_table() -> HashMap<ProcKey, ProcEntry> {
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
            if pid <= 0 {
                continue;
            }
            let mut bi: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
            let mut ru: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
            if unsafe {
                libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, (&raw mut bi).cast(), bsz)
            } == bsz
                && unsafe { libc::proc_pid_rusage(pid, libc::RUSAGE_INFO_V4, (&raw mut ru).cast()) }
                    == 0
            {
                let key = ProcKey {
                    pid,
                    start_time: ru.ri_proc_start_abstime,
                };
                let own = (ru.ri_user_time + ru.ri_system_time) as f64 * tick;
                let reaped = (ru.ri_child_user_time + ru.ri_child_system_time) as f64 * tick;
                t.insert(
                    key,
                    ProcEntry {
                        key,
                        ppid: bi.pbi_ppid as i32,
                        pgid: bi.pbi_pgid as i32,
                        own_cpu: own,
                        reaped_cpu: reaped,
                        rss_kb: ru.ri_phys_footprint >> 10,
                    },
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
            // After ')', field 0=state, 1=ppid, 2=pgrp, 11=utime, 12=stime, 13=cutime, 14=cstime, 19=starttime, 21=rss.
            if f.len() > 21 {
                let n = |i: usize| f[i].parse::<f64>().unwrap_or(0.0);
                let start_time = f[19].parse::<u64>().unwrap_or(0);
                let key = ProcKey { pid, start_time };
                t.insert(
                    key,
                    ProcEntry {
                        key,
                        ppid: n(1) as i32,
                        pgid: n(2) as i32,
                        own_cpu: (n(11) + n(12)) / hz,
                        reaped_cpu: (n(13) + n(14)) / hz,
                        rss_kb: n(21) as u64 * page_kb,
                    },
                );
            }
        }
    }
    t
}

pub(crate) fn process_usage(
    table: &HashMap<ProcKey, ProcEntry>,
) -> HashMap<i32, (i32, f64, u64, i32)> {
    table
        .values()
        .map(|entry| {
            (
                entry.key.pid,
                (
                    entry.ppid,
                    entry.own_cpu + entry.reaped_cpu,
                    entry.rss_kb,
                    entry.pgid,
                ),
            )
        })
        .collect()
}

/// macOS: the largest phys_footprint high-water mark (KB) of any of `pids`, so a peak between two
/// samples still counts. One process's peak is a floor under the tree's, so it never over-reports.
/// (A process that lives less than a sample interval is still missed, unless it is CMD itself:
/// `supervise` reads that one as it exits.)
#[cfg(target_os = "macos")]
pub(crate) fn largest_peak_kb(pids: &[i32]) -> u64 {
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
pub(crate) fn largest_peak_kb(_: &[i32]) -> u64 {
    0
}

/// Reads the `ProcKey { pid, start_time }` for a single PID (if alive and readable).
#[allow(deprecated)]
pub fn proc_key_of(pid: i32) -> Option<ProcKey> {
    if pid <= 0 {
        return None;
    }
    #[cfg(target_os = "macos")]
    {
        let mut ru: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
        if unsafe { libc::proc_pid_rusage(pid, libc::RUSAGE_INFO_V4, (&raw mut ru).cast()) } == 0 {
            return Some(ProcKey {
                pid,
                start_time: ru.ri_proc_start_abstime,
            });
        }
        // Fallback for processes where rusage returns EPERM (e.g., PID 1 on macOS): bsdinfo start.
        let mut bi: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let bsz = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
        if unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, (&raw mut bi).cast(), bsz) }
            == bsz
        {
            let st = (bi.pbi_start_tvsec).saturating_mul(1_000_000) + bi.pbi_start_tvusec;
            return Some(ProcKey {
                pid,
                start_time: st,
            });
        }
        None
    }
    #[cfg(target_os = "linux")]
    {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let f: Vec<&str> = stat[stat.rfind(')').map_or(0, |i| i + 2)..]
            .split(' ')
            .collect();
        let start_time = f.get(19)?.parse::<u64>().ok()?;
        Some(ProcKey { pid, start_time })
    }
}

/// The host `ProcKey` of the process group a client named in `PGID <reported> [<start>]`, which
/// must be led by the client's own child. The client may run in another pid namespace than the
/// server (a sandbox), where `reported` is the child's pid as the client sees it and names some
/// other process here, so it is matched against the pid each of the client's children has in the
/// client's namespace (`NSpid` at `peer_depth`, the client's depth below this server's), never used
/// as is. A reported start time must match the live child's identity. Once the client's children
/// have been reparented, the report must include the leader's start time and come from this server's
/// own pid namespace. A late report from another namespace is dropped, and a sliced task's slice
/// is still reaped. `None` when no such group is found. Reads only the client's children while it
/// lives: it runs on a connection's reader.
pub fn own_child_group_leader(
    peer: ProcKey,
    peer_depth: Option<usize>,
    reported: i32,
    reported_start: Option<u64>,
) -> Option<ProcKey> {
    if reported <= 0 {
        return None;
    }
    if let Some(depth) = peer_depth
        && proc_key_of(peer.pid) == Some(peer)
        && let Some(child) = child_candidates(peer.pid, reported)
            .into_iter()
            .find_map(|pid| {
                let child = proc_key_of(pid)?;
                (reported_start.is_none_or(|start| child.start_time == start)
                    && parent_and_group(pid) == Some((peer.pid, pid))
                    && ns_pids(pid).get(depth - 1) == Some(&reported)
                    // Reject a PID recycled while reading ownership or namespace membership.
                    && proc_key_of(pid) == Some(child))
                .then_some(child)
            })
    {
        return Some(child);
    }
    // Checked after the children: it may have died while they were read.
    if !exited(peer) || peer_depth != Some(1) {
        return None;
    }
    let reported_start = reported_start?;
    proc_key_of(reported).filter(|k| {
        k.start_time == reported_start
            && k.start_time >= peer.start_time
            && parent_and_group(reported).is_some_and(|(_, pgid)| pgid == reported)
            && proc_key_of(reported) == Some(*k)
    })
}

/// Whether the process `key` has exited: gone, or a zombie its parent hasn't reaped.
fn exited(key: ProcKey) -> bool {
    if proc_key_of(key.pid) != Some(key) {
        return true;
    }
    #[cfg(target_os = "macos")]
    {
        let mut bi: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let bsz = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
        let n = unsafe {
            libc::proc_pidinfo(
                key.pid,
                libc::PROC_PIDTBSDINFO,
                0,
                (&raw mut bi).cast(),
                bsz,
            )
        };
        n != bsz || bi.pbi_status == libc::SZOMB
    }
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string(format!("/proc/{}/stat", key.pid)).map_or(true, |stat| {
            stat.rfind(')')
                .and_then(|i| stat[i + 2..].chars().next())
                .is_none_or(|state| matches!(state, 'Z' | 'X'))
        })
    }
}

/// How deep `pid` sits below the pid namespace of this server's `/proc` (1: the same namespace).
pub fn pid_ns_depth(pid: i32) -> Option<usize> {
    Some(ns_pids(pid).len()).filter(|&d| d > 0)
}

/// Host pids that may be `parent`'s child known in its namespace as `reported`.
fn child_candidates(parent: i32, reported: i32) -> Vec<i32> {
    #[cfg(target_os = "linux")]
    {
        let _ = reported;
        // Each thread's children (CONFIG_PROC_CHILDREN), else a scan of the process table.
        let mut found = None;
        for t in std::fs::read_dir(format!("/proc/{parent}/task"))
            .into_iter()
            .flatten()
            .flatten()
        {
            if let Ok(list) = std::fs::read_to_string(t.path().join("children")) {
                found.get_or_insert_with(Vec::new).extend(
                    list.split_whitespace()
                        .filter_map(|c| c.parse::<i32>().ok()),
                );
            }
        }
        found.unwrap_or_else(|| {
            full_proc_table()
                .values()
                .filter(|e| e.ppid == parent)
                .map(|e| e.key.pid)
                .collect()
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = parent;
        vec![reported] // no pid namespaces
    }
}

/// `(ppid, pgid)` of a live process.
fn parent_and_group(pid: i32) -> Option<(i32, i32)> {
    #[cfg(target_os = "macos")]
    {
        let mut bi: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let bsz = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
        (unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, (&raw mut bi).cast(), bsz) }
            == bsz)
            .then_some((bi.pbi_ppid as i32, bi.pbi_pgid as i32))
    }
    #[cfg(target_os = "linux")]
    {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // After ')': 0=state, 1=ppid, 2=pgrp.
        let mut f = stat[stat.rfind(')')? + 2..].split(' ').skip(1);
        Some((f.next()?.parse().ok()?, f.next()?.parse().ok()?))
    }
}

/// `pid`'s number in each pid namespace it is in, from this server's (its `/proc`'s) inward.
fn ns_pids(pid: i32) -> Vec<i32> {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string(format!("/proc/{pid}/status"))
            .ok()
            .and_then(|status| {
                let line = status.lines().find_map(|l| l.strip_prefix("NSpid:"))?;
                Some(
                    line.split_whitespace()
                        .filter_map(|n| n.parse().ok())
                        .collect(),
                )
            })
            .unwrap_or_default()
    }
    #[cfg(not(target_os = "linux"))]
    {
        // No pid namespaces: a live process's pid is the only one.
        if proc_key_of(pid).is_some() {
            vec![pid]
        } else {
            Vec::new()
        }
    }
}

/// Reads the peer `ProcKey` from a connected `UnixStream`.
pub fn peer_proc_key(stream: &UnixStream) -> Option<ProcKey> {
    peer_pid(stream).and_then(proc_key_of)
}

/// Reads the peer PID from a connected `UnixStream` (`LOCAL_PEERPID` / `SO_PEERCRED`).
pub fn peer_pid(stream: &UnixStream) -> Option<i32> {
    use std::os::unix::io::AsRawFd;
    let fd = stream.as_raw_fd();
    #[cfg(target_os = "macos")]
    {
        let mut pid: libc::pid_t = 0;
        let mut len = std::mem::size_of::<libc::pid_t>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_LOCAL,
                libc::LOCAL_PEERPID,
                (&raw mut pid).cast(),
                &raw mut len,
            )
        };
        (rc == 0 && pid > 0).then_some(pid)
    }
    #[cfg(target_os = "linux")]
    {
        let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&raw mut cred).cast(),
                &raw mut len,
            )
        };
        (rc == 0 && cred.pid > 0).then_some(cred.pid)
    }
}

/// Reads the peer's uid from a connected `UnixStream` (`getpeereid` / `SO_PEERCRED`).
pub fn peer_user(stream: &UnixStream) -> Option<UserId> {
    use std::os::unix::io::AsRawFd;
    let fd = stream.as_raw_fd();
    #[cfg(target_os = "macos")]
    {
        let (mut uid, mut gid): (libc::uid_t, libc::gid_t) = (0, 0);
        let rc = unsafe { libc::getpeereid(fd, &raw mut uid, &raw mut gid) };
        (rc == 0).then_some(UserId(uid))
    }
    #[cfg(target_os = "linux")]
    {
        let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&raw mut cred).cast(),
                &raw mut len,
            )
        };
        (rc == 0).then_some(UserId(cred.uid))
    }
}

/// Fresh request-time ancestry observation (walks parent PIDs all the way through **PID 1**,
/// cycle-guarded, plus `pgrp_leader_parent` for reparented children in a governed process group).
pub fn observe_req_ancestry(peer: Option<ProcKey>) -> (Option<i32>, Vec<ProcKey>, Option<ProcKey>) {
    let Some(peer_key) = peer else {
        return (None, Vec::new(), None);
    };
    let table = full_proc_table();
    let by_pid: HashMap<i32, &ProcEntry> = table.values().map(|e| (e.key.pid, e)).collect();
    let peer_pgid = by_pid.get(&peer_key.pid).map(|e| e.pgid);

    let mut ancestors = Vec::new();
    let mut visited = HashSet::new();
    visited.insert(peer_key.pid);
    let mut cur_ppid = by_pid.get(&peer_key.pid).map_or(0, |e| e.ppid);
    while cur_ppid > 0 && visited.insert(cur_ppid) {
        if let Some(entry) = by_pid.get(&cur_ppid) {
            ancestors.push(entry.key);
            if entry.key.pid == 1 {
                break; // Included PID 1 (39-U2!), now stop.
            }
            cur_ppid = entry.ppid;
        } else {
            if let Some(k) = proc_key_of(cur_ppid) {
                ancestors.push(k);
            }
            break;
        }
    }

    let pgrp_leader_parent = peer_pgid.and_then(|pg| {
        let leader = by_pid.get(&pg)?;
        if leader.ppid > 0 {
            by_pid
                .get(&leader.ppid)
                .map(|p| p.key)
                .or_else(|| proc_key_of(leader.ppid))
        } else {
            None
        }
    });

    (peer_pgid, ancestors, pgrp_leader_parent)
}

/// Stateful thin sampler handler keeping previous cumulative counters (outside `src/engine/`).
pub struct Sampler {
    prev: Option<PrevSnapshot>,
    ceiling: Option<MemCeiling>,
    container_vm: ContainerVmProbe,
    daemon_sampler: DaemonCgroupSampler,
    #[cfg(target_os = "linux")]
    twin_trackers: HashMap<ProcKey, RootfulTwinTracker>,
}

struct PrevSnapshot {
    at: Instant,
    busy: f64,
    table: HashMap<ProcKey, ProcEntry>,
    yielding: crate::Yields,
    slices: HashMap<ProcKey, SliceCpu>,
}

impl Sampler {
    pub(crate) fn new(
        ceiling: Option<MemCeiling>,
        container_vm: ContainerVmProbe,
        daemon_cgroups: DaemonCgroups,
    ) -> Self {
        Self {
            prev: None,
            ceiling,
            container_vm,
            daemon_sampler: DaemonCgroupSampler::new(daemon_cgroups),
            #[cfg(target_os = "linux")]
            twin_trackers: HashMap::new(),
        }
    }

    /// Registers a task's grant-time rootful-slice baseline before `GRANT` is sent to the wrapper.
    #[cfg(target_os = "linux")]
    pub fn register_task_twin(&mut self, key: ProcKey, tracker: RootfulTwinTracker) {
        self.twin_trackers.insert(key, tracker);
    }

    pub fn probe_container_vm(&mut self) -> Option<usize> {
        self.container_vm.probe_initial(Instant::now())
    }

    pub fn sample(
        &mut self,
        roots: &[SampleRoot],
        run_pids: &[RunId],
        sample_daemon_mem: bool,
    ) -> MachineSample {
        let now = Instant::now();
        let run_liveness: Vec<(RunId, bool)> = run_pids
            .iter()
            .map(|rid| (rid.clone(), !pid_gone(&rid.group)))
            .collect();

        let cur_busy = crate::machine_busy();
        let cur_table = full_proc_table();
        #[cfg(target_os = "linux")]
        let cur_slices = task_slice_stats(
            roots,
            Path::new("/sys/fs/cgroup"),
            unsafe { libc::getuid() },
            &mut self.twin_trackers,
        );
        #[cfg(not(target_os = "linux"))]
        let cur_slices: HashMap<ProcKey, SliceStats> = HashMap::new();
        let cur_slice_cpu = slice_cpu(&cur_slices);
        let mut union_cur: HashSet<ProcKey> = HashSet::new();
        let mut per_root_cur: Vec<(SampleRoot, HashSet<ProcKey>)> = Vec::new();
        for r in roots {
            let m = root_members(&cur_table, r);
            union_cur.extend(m.iter().copied());
            per_root_cur.push((*r, m));
        }

        // Convert `union_cur` pids to skip-set for macOS yielding QoS counters (strictly outside U).
        let skip_pids: HashSet<i32> = union_cur.iter().map(|k| k.pid).collect();
        let legacy_table = process_usage(&cur_table);
        let cur_yielding = crate::yield_counters(&legacy_table, &skip_pids);

        // For each task the engine asked to check (`check_scope`): where its wrapper runs its
        // command.
        let own = (std::process::id() as i32, unsafe { libc::getpgrp() });
        let scope_for = |r: &SampleRoot| -> Option<ScopeObs> {
            (r.check_scope && cfg!(target_os = "linux")).then(|| match r.root_proc {
                Some(root) => scope_obs(&cur_table, root, own, |pid| {
                    std::fs::read_to_string(format!("/proc/{pid}/cgroup"))
                }),
                None => ScopeObs::Unreadable,
            })
        };
        let slice_nonreclaimable_kb_for = |r: &SampleRoot| -> Option<u64> {
            matches!(r.id, crate::engine::types::OwnerId::Task(_))
                .then_some(r.root_proc)
                .flatten()
                .and_then(|k| cur_slices.get(&k))
                .and_then(|s| s.nonreclaimable_bytes)
                .map(|b| b >> 10)
        };

        let (dt_ms, busy_mc, ours_mc, yielding_mc, per_root) = match &self.prev {
            None => {
                let per_root = per_root_cur
                    .iter()
                    .map(|(r, m)| RootUsage {
                        id: r.id,
                        cpu_ms: 0,
                        rss_kb: m
                            .iter()
                            .filter_map(|k| cur_table.get(k).map(|e| e.rss_kb))
                            .sum(),
                        slice_nonreclaimable_kb: slice_nonreclaimable_kb_for(r),
                        overlaps_surviving_root: false,
                        scope: scope_for(r),
                    })
                    .collect();
                (1_000, 0, 0, 0, per_root)
            }
            Some(prev) => {
                let dt_s = now.duration_since(prev.at).as_secs_f64().max(0.001);
                let dt_ms = (dt_s * 1000.0).round().max(1.0) as u64;
                let busy_cores = ((cur_busy - prev.busy) / dt_s).max(0.0);

                // Reconstruct `union_prev` for the exact same frozen `roots` at `t_start`.
                let mut union_prev: HashSet<ProcKey> = HashSet::new();
                let mut per_root_prev: Vec<HashSet<ProcKey>> = Vec::new();
                for r in roots {
                    let m = root_members(&prev.table, r);
                    union_prev.extend(m.iter().copied());
                    per_root_prev.push(m);
                }
                let ours_cpu_s =
                    reconcile_set_cpu(&prev.table, &cur_table, &union_prev, &union_cur);
                let yielding_cores = crate::yielding_rate(&prev.yielding, &cur_yielding, dt_s);

                // Per-root usage + overlap detection (ADR §5 P2 #5).
                let mut per_root = Vec::with_capacity(roots.len());
                for (idx, (r, cur_m)) in per_root_cur.iter().enumerate() {
                    let prev_m = &per_root_prev[idx];
                    let cpu_s = reconcile_set_cpu(&prev.table, &cur_table, prev_m, cur_m);
                    let rss_kb: u64 = cur_m
                        .iter()
                        .filter_map(|k| cur_table.get(k).map(|e| e.rss_kb))
                        .sum();
                    // True if this root's leader is inside another surviving root's member set.
                    let overlaps = r.root_proc.is_some_and(|rk| {
                        per_root_cur
                            .iter()
                            .enumerate()
                            .any(|(j, (_, other_m))| j != idx && other_m.contains(&rk))
                    });
                    per_root.push(RootUsage {
                        id: r.id,
                        cpu_ms: (cpu_s * 1000.0).round() as u64,
                        rss_kb,
                        slice_nonreclaimable_kb: slice_nonreclaimable_kb_for(r),
                        overlaps_surviving_root: overlaps,
                        scope: scope_for(r),
                    });
                }
                let slice_ms = add_slice_cpu(roots, &mut per_root, &prev.slices, &cur_slice_cpu);
                let ours_cores = ((ours_cpu_s + slice_ms as f64 / 1000.0) / dt_s).max(0.0);

                (
                    dt_ms,
                    (busy_cores * 1000.0).round() as u64,
                    (ours_cores * 1000.0).round() as u64,
                    (yielding_cores * 1000.0).round() as u64,
                    per_root,
                )
            }
        };

        self.prev = Some(PrevSnapshot {
            at: now,
            busy: cur_busy,
            table: cur_table,
            yielding: cur_yielding,
            slices: cur_slice_cpu,
        });

        let (host_total_mb, host_avail_mb) = crate::mem_mb();
        let (mem_avail_mb, mem_ceiling_mb, ceiling_sample) = self.sample_mem(host_avail_mb);
        let container_vm_mem_mb = self.container_vm.refresh_if_due(now);
        let daemon = self.daemon_sampler.discover(sample_daemon_mem, now);
        let daemon_mem_mb = daemon.mem_mb;
        let daemon_anon_mb = daemon.anon_mb;
        let (mem_pressure, pressure_label) =
            os_mem_pressure_and_label(roots, host_total_mb, host_avail_mb, ceiling_sample);
        let load1 = os_load1();
        let psi_cpu_pct = crate::psi_some10();
        #[cfg(target_os = "linux")]
        let slice_mem_supported =
            user_slice_memory_delegated(Path::new("/sys/fs/cgroup"), unsafe { libc::getuid() });
        #[cfg(not(target_os = "linux"))]
        let slice_mem_supported = false;

        MachineSample {
            dt_ms,
            busy_mc,
            ours_mc,
            yielding_mc,
            per_root,
            mem_avail_mb,
            mem_ceiling_mb,
            container_vm_mem_mb,
            daemon_mem_mb,
            daemon_anon_mb,
            mem_pressure,
            pressure_label,
            load1,
            psi_cpu_pct,
            run_liveness,
            slice_mem_supported,
        }
    }

    fn sample_mem(&self, host_avail_mb: usize) -> (usize, Option<usize>, Option<CeilingSample>) {
        if let Some(m) = machine::fixed() {
            if let Some(c) = m.mem_ceiling {
                return (host_avail_mb.min(c), Some(c), None);
            }
            return (host_avail_mb, None, None);
        }
        let ceiling_sample = self
            .ceiling
            .as_ref()
            .and_then(|c| sample_mem_ceiling(&c.dir));
        let (mem_avail_mb, mem_ceiling_mb) = effective_mem_mb(host_avail_mb, ceiling_sample);
        (mem_avail_mb, mem_ceiling_mb, ceiling_sample)
    }
}

fn pid_gone(group: &str) -> bool {
    group.parse::<i32>().is_ok_and(|p| {
        p > 0
            && unsafe { libc::kill(p, 0) } != 0
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    })
}

fn os_load1() -> f64 {
    let mut l = [0f64; 3];
    unsafe { libc::getloadavg(l.as_mut_ptr(), 3) };
    l[0]
}

/// Parses `some avg10=<pct>` from a Linux PSI file (`/proc/pressure/memory` or
/// `<cgroup>/memory.pressure`).
#[cfg(any(target_os = "linux", test))]
fn parse_psi_some_avg10(text: &str) -> Option<f64> {
    let some_line = text
        .lines()
        .find(|line| line.split_whitespace().next() == Some("some"))?;
    let val = some_line
        .split_whitespace()
        .skip(1)
        .find_map(|kv| kv.strip_prefix("avg10=")?.parse::<f64>().ok())?;
    (val.is_finite() && val >= 0.0).then_some(val + 0.0)
}

/// Returns true when host `MemAvailable` is below the scarcity reserve (`< 20%` of `MemTotal`),
/// or when `MemTotal` is unavailable (`0`, failing safe so PSI protection stays active).
#[cfg(any(target_os = "linux", test))]
fn linux_host_mem_scarce(mem_total_mb: usize, mem_avail_mb: usize) -> bool {
    if mem_total_mb == 0 {
        return true;
    }
    (mem_avail_mb as u128) * 100 < (mem_total_mb as u128) * LINUX_HOST_MEM_RESERVE_PCT
}

/// True for a `nicely` task's cgroup directory name: its slice (`nicely_<wrapper_pid>.slice`),
/// else its scope (`nicely-<wrapper_pid>.scope`). Excludes server scopes
/// (`nicely-serve-<pid>.scope`) and sibling cgroups (`app-t3code.slice`).
#[cfg(any(target_os = "linux", test))]
fn is_nicely_task_scope(name: &str) -> bool {
    name.strip_prefix("nicely-")
        .and_then(|rest| rest.strip_suffix(".scope"))
        .or_else(|| name.strip_prefix("nicely_")?.strip_suffix(".slice"))
        .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
}

/// Cumulative CPU time (µs) observed for a task's user-systemd slice and, when containers run
/// under rootful Docker with the systemd cgroup driver, its root-level slice of the same name
/// (`/sys/fs/cgroup/nicely_<wrapper_pid>.slice`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct SliceCpu {
    own_usec: Option<u64>,
    twin_usec: Option<u64>,
}

/// Combined 1 s cgroup reading for one task: cumulative slice CPU plus instantaneous non-reclaimable
/// memory (`memory.stat`) summed across the user slice and any rootful-twin container slice.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct SliceStats {
    cpu: SliceCpu,
    nonreclaimable_bytes: Option<u64>,
}

/// Filesystem identity `(st_dev, st_ino)` used to detect directory recreation.
pub(crate) type DirIdentity = (u64, u64);

/// Reads `(st_dev, st_ino)` from `meta`.
pub(crate) fn meta_dev_ino(meta: &std::fs::Metadata) -> DirIdentity {
    use std::os::unix::fs::MetadataExt;
    (meta.dev(), meta.ino())
}

/// Parses `usage_usec` from a cgroup v2 `cpu.stat` payload.
pub(crate) fn parse_cpu_stat_usec(stat: &str) -> Option<u64> {
    stat.lines()
        .find_map(|l| l.strip_prefix("usage_usec ")?.parse::<u64>().ok())
}

/// Reads `usage_usec` from `<dir>/cpu.stat`.
pub(crate) fn read_cpu_stat_usec(dir: &Path) -> Option<u64> {
    let stat = std::fs::read_to_string(dir.join("cpu.stat")).ok()?;
    parse_cpu_stat_usec(&stat)
}

/// Reads a single unsigned integer from `<dir>/<file>` (e.g. `memory.current`).
pub(crate) fn read_cgroup_u64(dir: &Path, file: &str) -> Option<u64> {
    std::fs::read_to_string(dir.join(file))
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
}

/// True when a cgroup v2 directory's `cgroup.events` reports `populated 1`.
fn cgroup_dir_populated(dir: &Path) -> bool {
    std::fs::read_to_string(dir.join("cgroup.events")).is_ok_and(|events| {
        events.lines().any(|l| {
            l.strip_prefix("populated ")
                .is_some_and(|v| v.trim() != "0")
        })
    })
}

/// Extracts the 12-character container ID prefix from a `docker-<id>.scope` directory name.
fn parse_docker_scope_id(name: &str) -> Option<String> {
    let raw = name.strip_prefix("docker-")?.strip_suffix(".scope")?;
    if raw.is_empty() {
        return None;
    }
    Some(raw.chars().take(12).collect())
}

/// Lists direct `docker-<id>.scope` child directories under `dir` with their `(dev, ino)`.
fn list_docker_scopes(dir: &Path) -> Vec<(String, PathBuf, DirIdentity)> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if parse_docker_scope_id(&name).is_none() {
            continue;
        }
        let path = entry.path();
        if let Ok(meta) = std::fs::metadata(&path)
            && meta.is_dir()
        {
            out.push((name, path, meta_dev_ino(&meta)));
        }
    }
    out
}

/// Root-level cgroup directory where rootful Docker with the systemd cgroup driver places
/// containers started with `--cgroup-parent=nicely_<wrapper_pid>.slice`.
pub(crate) fn rootful_twin_slice_dir(cgroup_root: &Path, wrapper_pid: i32) -> PathBuf {
    cgroup_root.join(format!("nicely_{wrapper_pid}.slice"))
}

/// One live reading from [`RootfulTwinTracker::sample`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TwinSample {
    /// Current live memory usage (`memory.current`, bytes) across the task's containers in the
    /// root-level slice.
    pub mem_bytes: u64,
    /// Cumulative CPU time (`usage_usec`, monotonically non-decreasing across slice recreations
    /// and sequential container scopes) for this task's containers in the root-level slice.
    pub cpu_usec: u64,
    /// Current non-reclaimable memory (bytes, from `memory.stat`) across the task's containers in
    /// the root-level slice (`None` when unreadable).
    #[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
    pub nonreclaimable_bytes: Option<u64>,
}

#[derive(Clone, Debug)]
enum TwinMode {
    /// The root-level slice was absent at task start (or a pre-existing slice was later removed
    /// and recreated). Read the parent slice's totals and accumulate CPU across slice generations.
    WholeSlice {
        /// `(dev, ino)` of the slice generation currently being read (`None` until first seen).
        cur_id: Option<DirIdentity>,
        /// Last `usage_usec` observed in the current slice generation.
        cur_gen_cpu_usec: u64,
        /// Cumulative `usage_usec` banked from earlier slice generations before recreation.
        cpu_offset_usec: u64,
    },
    /// The root-level slice already existed at task start (recycled PID). Snapshot its existing
    /// `docker-*.scope` children by `(name, (dev, ino))` and measure only scopes not in that set,
    /// retaining each new scope's last seen `usage_usec` after it exits.
    NewScopesOnly {
        /// `(dev, ino)` of the pre-existing parent slice directory.
        parent_id: DirIdentity,
        /// `docker-*.scope` children present at task start, excluded from measurement.
        stale_scopes: HashSet<(String, DirIdentity)>,
        /// Last observed `usage_usec` for each non-stale scope `(name, (dev, ino))`.
        scope_cpu_usec: HashMap<(String, DirIdentity), u64>,
    },
}

/// Tracks a task's root-level slice (`/sys/fs/cgroup/nicely_<wrapper_pid>.slice`) shared by both
/// the wrapper sampler and the server sampler.
#[derive(Clone, Debug)]
pub(crate) struct RootfulTwinTracker {
    twin_dir: PathBuf,
    mode: TwinMode,
    detected: bool,
}

impl RootfulTwinTracker {
    pub(crate) fn new(cgroup_root: &Path, wrapper_pid: i32) -> Self {
        let twin_dir = rootful_twin_slice_dir(cgroup_root, wrapper_pid);
        let mode = match std::fs::metadata(&twin_dir) {
            Ok(meta) => {
                let parent_id = meta_dev_ino(&meta);
                let stale_scopes = list_docker_scopes(&twin_dir)
                    .into_iter()
                    .map(|(name, _, id)| (name, id))
                    .collect();
                TwinMode::NewScopesOnly {
                    parent_id,
                    stale_scopes,
                    scope_cpu_usec: HashMap::new(),
                }
            }
            Err(_) => TwinMode::WholeSlice {
                cur_id: None,
                cur_gen_cpu_usec: 0,
                cpu_offset_usec: 0,
            },
        };
        Self {
            twin_dir,
            mode,
            detected: false,
        }
    }

    pub(crate) fn detected(&self) -> bool {
        self.detected
    }

    /// Samples this task's containers in the root-level slice (`memory.current`, `cpu.stat` and
    /// `memory.stat`). Returns `None` until the task actually creates a root-level slice (or a
    /// non-stale `docker-*.scope` inside a pre-existing slice).
    pub(crate) fn sample(&mut self) -> Option<TwinSample> {
        match &mut self.mode {
            TwinMode::WholeSlice {
                cur_id,
                cur_gen_cpu_usec,
                cpu_offset_usec,
            } => match std::fs::metadata(&self.twin_dir) {
                Err(_) => self.detected.then_some(TwinSample {
                    mem_bytes: 0,
                    cpu_usec: cpu_offset_usec.saturating_add(*cur_gen_cpu_usec),
                    nonreclaimable_bytes: None,
                }),
                Ok(meta) => {
                    let id = meta_dev_ino(&meta);
                    self.detected = true;
                    if let Some(prev_id) = *cur_id {
                        if prev_id != id {
                            *cpu_offset_usec = cpu_offset_usec.saturating_add(*cur_gen_cpu_usec);
                            *cur_gen_cpu_usec = 0;
                            *cur_id = Some(id);
                        }
                    } else {
                        *cur_id = Some(id);
                    }
                    let mem_bytes = read_cgroup_u64(&self.twin_dir, "memory.current").unwrap_or(0);
                    let nonreclaimable_bytes = read_cgroup_nonreclaimable_bytes(&self.twin_dir);
                    if let Some(raw_cpu) = read_cpu_stat_usec(&self.twin_dir) {
                        if raw_cpu < *cur_gen_cpu_usec {
                            *cpu_offset_usec = cpu_offset_usec.saturating_add(*cur_gen_cpu_usec);
                        }
                        *cur_gen_cpu_usec = raw_cpu;
                    }
                    Some(TwinSample {
                        mem_bytes,
                        cpu_usec: cpu_offset_usec.saturating_add(*cur_gen_cpu_usec),
                        nonreclaimable_bytes,
                    })
                }
            },
            TwinMode::NewScopesOnly {
                parent_id,
                stale_scopes,
                scope_cpu_usec,
            } => match std::fs::metadata(&self.twin_dir) {
                Err(_) => {
                    let banked: u64 = scope_cpu_usec.values().copied().sum();
                    self.mode = TwinMode::WholeSlice {
                        cur_id: None,
                        cur_gen_cpu_usec: 0,
                        cpu_offset_usec: banked,
                    };
                    self.detected.then_some(TwinSample {
                        mem_bytes: 0,
                        cpu_usec: banked,
                        nonreclaimable_bytes: None,
                    })
                }
                Ok(meta) => {
                    let id = meta_dev_ino(&meta);
                    if id != *parent_id {
                        let banked: u64 = scope_cpu_usec.values().copied().sum();
                        let mem_bytes =
                            read_cgroup_u64(&self.twin_dir, "memory.current").unwrap_or(0);
                        let nonreclaimable_bytes = read_cgroup_nonreclaimable_bytes(&self.twin_dir);
                        let cur_gen_cpu_usec = read_cpu_stat_usec(&self.twin_dir).unwrap_or(0);
                        self.detected = true;
                        self.mode = TwinMode::WholeSlice {
                            cur_id: Some(id),
                            cur_gen_cpu_usec,
                            cpu_offset_usec: banked,
                        };
                        return Some(TwinSample {
                            mem_bytes,
                            cpu_usec: banked.saturating_add(cur_gen_cpu_usec),
                            nonreclaimable_bytes,
                        });
                    }
                    let mut mem_bytes = 0u64;
                    let mut nr_bytes = 0u64;
                    let mut nr_found = false;
                    for (name, scope_path, scope_id) in list_docker_scopes(&self.twin_dir) {
                        let key = (name, scope_id);
                        if stale_scopes.contains(&key) {
                            continue;
                        }
                        self.detected = true;
                        mem_bytes = mem_bytes.saturating_add(
                            read_cgroup_u64(&scope_path, "memory.current").unwrap_or(0),
                        );
                        if let Some(b) = read_cgroup_nonreclaimable_bytes(&scope_path) {
                            nr_bytes = nr_bytes.saturating_add(b);
                            nr_found = true;
                        }
                        let entry = scope_cpu_usec.entry(key).or_insert(0);
                        if let Some(raw_cpu) = read_cpu_stat_usec(&scope_path) {
                            *entry = (*entry).max(raw_cpu);
                        }
                    }
                    self.detected.then(|| TwinSample {
                        mem_bytes,
                        cpu_usec: scope_cpu_usec.values().copied().sum(),
                        nonreclaimable_bytes: nr_found.then_some(nr_bytes),
                    })
                }
            },
        }
    }

    /// Checks whether this task's containers in the root-level slice still have running processes
    /// at exit, returning `(has_processes, sorted_short_container_ids)` from populated
    /// `docker-<id>.scope` directories. Ignores pre-existing stale scopes on recycled PIDs and
    /// never writes to or stops the system slice.
    pub(crate) fn leftover_containers(&self) -> (bool, Vec<String>) {
        if !self.detected || !self.twin_dir.is_dir() {
            return (false, Vec::new());
        }
        match &self.mode {
            TwinMode::WholeSlice { .. } => {
                let mut ids: Vec<String> = list_docker_scopes(&self.twin_dir)
                    .into_iter()
                    .filter(|(_, path, _)| cgroup_dir_populated(path))
                    .filter_map(|(name, _, _)| parse_docker_scope_id(&name))
                    .collect();
                ids.sort();
                ids.dedup();
                let has_procs = cgroup_dir_populated(&self.twin_dir) || !ids.is_empty();
                (has_procs, ids)
            }
            TwinMode::NewScopesOnly {
                parent_id,
                stale_scopes,
                ..
            } => {
                let same_parent = std::fs::metadata(&self.twin_dir)
                    .ok()
                    .is_some_and(|m| meta_dev_ino(&m) == *parent_id);
                let mut ids: Vec<String> = list_docker_scopes(&self.twin_dir)
                    .into_iter()
                    .filter(|(name, _, id)| {
                        !same_parent || !stale_scopes.contains(&(name.clone(), *id))
                    })
                    .filter(|(_, path, _)| cgroup_dir_populated(path))
                    .filter_map(|(name, _, _)| parse_docker_scope_id(&name))
                    .collect();
                ids.sort();
                ids.dedup();
                let has_procs =
                    !ids.is_empty() || (!same_parent && cgroup_dir_populated(&self.twin_dir));
                (has_procs, ids)
            }
        }
    }
}

/// CPU time (µs) and instantaneous non-reclaimable memory (bytes, from `memory.stat`) of each
/// task's user-systemd slice (`nicely_<wrapper_pid>.slice`, falling back to
/// `app.slice/nicely-<wrapper_pid>.scope` only when the slice directory itself does not exist)
/// and, via `twin_trackers`, any containers placed by rootful Docker in the root-level slice of
/// the same name.
#[cfg(any(target_os = "linux", test))]
fn task_slice_stats(
    roots: &[SampleRoot],
    cgroup_root: &Path,
    uid: u32,
    twin_trackers: &mut HashMap<ProcKey, RootfulTwinTracker>,
) -> HashMap<ProcKey, SliceStats> {
    let active_keys: HashSet<ProcKey> = roots
        .iter()
        .filter(|r| matches!(r.id, crate::engine::types::OwnerId::Task(_)))
        .filter_map(|r| r.root_proc)
        .collect();
    twin_trackers.retain(|k, _| active_keys.contains(k));

    roots
        .iter()
        .filter(|r| matches!(r.id, crate::engine::types::OwnerId::Task(_)))
        .filter_map(|r| {
            let k = r.root_proc?;
            let own_dir = task_slice_dir(cgroup_root, uid, k.pid);
            let own_usec = read_cpu_stat_usec(&own_dir);
            let own_mem = read_task_own_nonreclaimable_bytes(&own_dir, k.pid);
            let tracker = twin_trackers
                .entry(k)
                .or_insert_with(|| RootfulTwinTracker::new(cgroup_root, k.pid));
            let twin = tracker.sample();
            let twin_usec = twin.map(|s| s.cpu_usec);
            let twin_mem = twin.and_then(|s| s.nonreclaimable_bytes);
            let nonreclaimable_bytes = own_mem
                .into_iter()
                .chain(twin_mem)
                .reduce(u64::saturating_add);

            (own_usec.is_some() || twin_usec.is_some() || nonreclaimable_bytes.is_some()).then_some(
                (
                    k,
                    SliceStats {
                        cpu: SliceCpu {
                            own_usec,
                            twin_usec,
                        },
                        nonreclaimable_bytes,
                    },
                ),
            )
        })
        .collect()
}

/// Non-reclaimable bytes from a cgroup v2 `memory.stat`: `anon + shmem` (both pinned under
/// `MemorySwapMax=0`) plus unreclaimable kernel memory and `sock`; page cache and reclaimable slab
/// are left out. `None` when no valid `anon` line exists.
pub(crate) fn parse_cgroup_nonreclaimable_bytes(stat_text: &str) -> Option<u64> {
    let mut anon: Option<u64> = None;
    let mut shmem: u64 = 0;
    let mut kernel: Option<u64> = None;
    let mut slab_reclaimable: u64 = 0;
    let mut kernel_explicit: u64 = 0;
    let mut sock: u64 = 0;

    for line in stat_text.lines() {
        let mut parts = line.split_whitespace();
        let (Some(key), Some(val), None) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        let Ok(b) = val.parse::<u64>() else {
            continue;
        };
        match key {
            "anon" => anon = Some(b),
            "shmem" => shmem = b,
            "kernel" => kernel = Some(b),
            "slab_reclaimable" => slab_reclaimable = b,
            "slab_unreclaimable" | "kernel_stack" | "pagetables" | "sec_pagetables" | "percpu"
            | "vmalloc" => kernel_explicit = kernel_explicit.saturating_add(b),
            "sock" => sock = b,
            _ => {}
        }
    }

    let anon = anon?;
    // `kernel` is MEMCG_KMEM, which obj_cgroup_charge_zswap charges and mem_cgroup_charge_skmem
    // does not (Linux mm/memcontrol.c; Documentation/admin-guide/cgroup-v2.rst, memory.stat).
    let kernel_nonreclaimable = match kernel {
        Some(k) => k.saturating_sub(slab_reclaimable),
        None => kernel_explicit,
    };
    Some(
        anon.saturating_add(shmem)
            .saturating_add(kernel_nonreclaimable)
            .saturating_add(sock),
    )
}

fn read_cgroup_nonreclaimable_bytes(dir: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(dir.join("memory.stat")).ok()?;
    parse_cgroup_nonreclaimable_bytes(&text)
}

/// Reads non-reclaimable bytes from the task's slice (`nicely_<pid>.slice/memory.stat`), falling
/// back to `app.slice/nicely-<pid>.scope/memory.stat` only when the slice directory itself does
/// not exist (no `busctl` / older wrapper). When the slice exists without `memory.stat` (e.g.
/// memory controller not delegated), returns `None` cleanly.
#[cfg(any(target_os = "linux", test))]
fn read_task_own_nonreclaimable_bytes(slice_dir: &Path, wrapper_pid: i32) -> Option<u64> {
    if let Some(bytes) = read_cgroup_nonreclaimable_bytes(slice_dir) {
        return Some(bytes);
    }
    if slice_dir.exists() {
        return None;
    }
    let scope_dir = slice_dir
        .with_file_name("app.slice")
        .join(format!("nicely-{wrapper_pid}.scope"));
    read_cgroup_nonreclaimable_bytes(&scope_dir)
}

/// The CPU half of [`task_slice_stats`], as [`add_slice_cpu`] takes it.
fn slice_cpu(stats: &HashMap<ProcKey, SliceStats>) -> HashMap<ProcKey, SliceCpu> {
    stats.iter().map(|(&k, s)| (k, s.cpu)).collect()
}

/// What a server holding every task to a systemd scope (config `require_scope`) can see of a
/// task's scope: whether a child of its wrapper (`root`) runs in or under the unit the wrapper
/// names for it, `nicely-<root pid>.scope` (under `nicely_<root pid>.slice` or not). A wrapper
/// with no child, before its command starts or after it ends, is [`ScopeObs::NoChildren`],
/// never a violation by itself. `server` is this server's pid and process group: a wrapper that
/// started the server keeps it as a child, and it is never the task's. `cgroup_of` reads
/// `/proc/<pid>/cgroup`.
pub(crate) fn scope_obs(
    table: &HashMap<ProcKey, ProcEntry>,
    root: ProcKey,
    server: (i32, i32),
    cgroup_of: impl Fn(i32) -> std::io::Result<String>,
) -> ScopeObs {
    let Some(wrapper) = table.get(&root) else {
        // The connection is open, so the wrapper lives: the server just can't see it.
        return ScopeObs::Unreadable;
    };
    let unit = format!("nicely-{}.scope", root.pid);
    let mut outside: Option<&ProcEntry> = None;
    // Started after the wrapper, so a reused pid isn't taken for its child.
    for e in table
        .values()
        .filter(|e| e.ppid == root.pid && e.key.start_time >= root.start_time)
        .filter(|e| e.key.pid != server.0 && e.pgid != server.1)
    {
        match cgroup_of(e.key.pid) {
            Ok(text) => {
                // cgroup v1 only: no unified path says which scope it is in.
                let Some(rel) = cgroup_v2_path(&text) else {
                    return ScopeObs::Unreadable;
                };
                // A command may make cgroups of its own under its scope.
                if rel.split('/').any(|seg| seg == unit) {
                    return ScopeObs::Confirmed;
                }
                outside.get_or_insert(e);
            }
            // Gone since the table was read.
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return ScopeObs::Unreadable,
        }
    }
    let Some(child) = outside else {
        return ScopeObs::NoChildren;
    };
    // Its own group, or the wrapper's when the wrapper leads it; never a group led by something
    // outside the task (a CI shell), which a kill would take down with it.
    let leader = if child.pgid == child.key.pid {
        Some(child.key)
    } else if child.pgid == root.pid && wrapper.pgid == root.pid {
        Some(root)
    } else {
        None
    };
    ScopeObs::Outside { leader }
}

/// Adds two cgroup CPU contributions to each task root and returns the total added (ms):
/// - User-systemd slice delta beyond the already-counted process tree: `max(0, own_delta - tree_cpu)`,
///   because the task's process tree runs inside the user slice.
/// - Rootful Docker root-level slice delta (`twin_delta`), added directly because those containers
///   are owned by `containerd-shim` outside the task's process tree and user slice.
fn add_slice_cpu(
    roots: &[SampleRoot],
    per_root: &mut [RootUsage],
    prev: &HashMap<ProcKey, SliceCpu>,
    cur: &HashMap<ProcKey, SliceCpu>,
) -> u64 {
    let mut added = 0;
    for (r, u) in roots.iter().zip(per_root) {
        let Some(&now) = r.root_proc.and_then(|k| cur.get(&k)) else {
            continue;
        };
        let before = r
            .root_proc
            .and_then(|k| prev.get(&k))
            .copied()
            .unwrap_or_default();
        let own_extra = match now.own_usec {
            Some(now_own) => {
                let prev_own = before.own_usec.unwrap_or(0);
                (now_own.saturating_sub(prev_own) / 1000).saturating_sub(u.cpu_ms)
            }
            None => 0,
        };
        let twin_extra = match now.twin_usec {
            Some(now_twin) => {
                let prev_twin = before.twin_usec.unwrap_or(0);
                now_twin.saturating_sub(prev_twin) / 1000
            }
            None => 0,
        };
        let extra = own_extra.saturating_add(twin_extra);
        u.cpu_ms += extra;
        added += extra;
    }
    added
}

/// The unified (cgroup v2) path in a `/proc/<pid>/cgroup`, from its `0::` line; `None` on a
/// cgroup v1-only host.
fn cgroup_v2_path(cgroup_text: &str) -> Option<&str> {
    cgroup_text
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .map(str::trim_end)
}

/// Extracts a task's cgroup directory from `/proc/<pid>/cgroup` (cgroup v2 `0::` line), anchored at
/// `cgroup_root`: its `nicely_<pid>.slice`, else its `nicely-<pid>.scope`. Returns `None` if the
/// process is not inside a `nicely` task cgroup so sibling cgroups (e.g. `app-t3code.slice`) are
/// never read.
#[cfg(any(target_os = "linux", test))]
fn parse_proc_cgroup_v2_nicely_scope(cgroup_text: &str, cgroup_root: &Path) -> Option<PathBuf> {
    let rel = cgroup_v2_path(cgroup_text)?;
    let mut path = cgroup_root.to_path_buf();
    for comp in rel.split('/') {
        if comp.is_empty() {
            continue;
        }
        if comp == "." || comp == ".." {
            return None;
        }
        path.push(comp);
        if is_nicely_task_scope(comp) {
            return Some(path);
        }
    }
    None
}

/// Whether the user's systemd manager delegates the memory controller, so task slices have a
/// readable `memory.stat`.
#[cfg(target_os = "linux")]
fn user_slice_memory_delegated(cgroup_root: &Path, uid: u32) -> bool {
    let manager = task_slice_dir(cgroup_root, uid, 0).with_file_name("cgroup.subtree_control");
    std::fs::read_to_string(manager).is_ok_and(|s| s.split_whitespace().any(|c| c == "memory"))
}

/// The cgroup directory of the task slice the wrapper with pid `wrapper_pid` makes, under the user's
/// systemd manager. The wrapper and the server both find it here: no message carries it.
pub(crate) fn task_slice_dir(
    cgroup_root: &std::path::Path,
    uid: u32,
    wrapper_pid: i32,
) -> std::path::PathBuf {
    cgroup_root
        .join("user.slice")
        .join(format!("user-{uid}.slice"))
        .join(format!("user@{uid}.service"))
        .join(format!("nicely_{wrapper_pid}.slice"))
}

/// The task's slice, else (no slice: busctl missing, or an older wrapper) its scope.
#[cfg(any(target_os = "linux", test))]
fn user_task_scope_path(cgroup_root: &Path, uid: u32, wrapper_pid: i32) -> Option<PathBuf> {
    (wrapper_pid > 0).then(|| {
        let slice = task_slice_dir(cgroup_root, uid, wrapper_pid);
        if slice.exists() {
            return slice;
        }
        slice
            .with_file_name("app.slice")
            .join(format!("nicely-{wrapper_pid}.scope"))
    })
}

/// Reads `memory.pressure` (`some avg10`) across active `nicely` task cgroup scopes for `roots`,
/// returning the highest value seen or `None` if no active scope pressure is readable.
/// Vanishing scopes (`ENOENT`, etc.) are safely ignored.
#[cfg(any(target_os = "linux", test))]
fn max_active_nicely_scope_psi(
    roots: &[SampleRoot],
    proc_root: &Path,
    cgroup_root: &Path,
    uid: u32,
) -> Option<f64> {
    let mut scope_dirs: HashSet<PathBuf> = HashSet::new();
    for root in roots {
        if !matches!(root.id, crate::engine::types::OwnerId::Task(_)) {
            continue;
        }
        let from_pgid = root.pgid.filter(|&p| p > 0).and_then(|pgid| {
            let cgroup_text =
                std::fs::read_to_string(proc_root.join(pgid.to_string()).join("cgroup")).ok()?;
            parse_proc_cgroup_v2_nicely_scope(&cgroup_text, cgroup_root)
        });
        if let Some(dir) = from_pgid {
            scope_dirs.insert(dir);
        } else if let Some(wp) = root.root_proc
            && let Some(dir) = user_task_scope_path(cgroup_root, uid, wp.pid)
        {
            scope_dirs.insert(dir);
        }
    }

    let mut max_psi: Option<f64> = None;
    for dir in scope_dirs {
        let Ok(text) = std::fs::read_to_string(dir.join("memory.pressure")) else {
            continue;
        };
        if let Some(avg10) = parse_psi_some_avg10(&text) {
            max_psi = Some(max_psi.map_or(avg10, |cur| cur.max(avg10)));
        }
    }
    max_psi
}

/// The tightest ancestor cgroup v2 directory whose `memory.max` caps the server's memory.
/// Discovered once at server start; its `memory.max`, `memory.current`, and `memory.stat`
/// are re-read on every sample so runtime limit changes take effect immediately.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemCeiling {
    /// Canonical cgroup v2 path relative to the cgroup root (leading `/`).
    pub cgroup: String,
    /// Filesystem directory of the ceiling cgroup.
    pub dir: PathBuf,
}

/// One live reading of a ceiling cgroup's `memory.max`, `memory.current`, and `memory.stat`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CeilingSample {
    pub limit_mb: usize,
    pub avail_mb: usize,
}

fn bytes_to_mb(bytes: u64) -> usize {
    usize::try_from(bytes >> 20).unwrap_or(usize::MAX)
}

fn parse_cgroup_memory_max(text: &str) -> Option<u64> {
    let s = text.trim();
    if s.is_empty() || s == "max" {
        return None;
    }
    let bytes = s.parse::<u64>().ok()?;
    (bytes_to_mb(bytes) > 0).then_some(bytes)
}

fn parse_cgroup_reclaimable_bytes(stat_text: &str) -> u64 {
    // Match Linux si_mem_available(): inactive_file + active_file + slab_reclaimable (excludes shmem/unevictable; cgroups lack wmark_low, covered by the 25% budget margin).
    let mut reclaimable = 0u64;
    for line in stat_text.lines() {
        let mut parts = line.split_whitespace();
        let (Some(key), Some(val), None) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        if matches!(key, "inactive_file" | "active_file" | "slab_reclaimable")
            && let Ok(bytes) = val.parse::<u64>()
        {
            reclaimable = reclaimable.saturating_add(bytes);
        }
    }
    reclaimable
}

/// One live reading of the Linux daemon cgroup(s): total `memory.current` (only when requested
/// for `--unmeasured` tasks) and non-reclaimable `memory.stat` `anon` (always when readable).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DaemonMemSample {
    pub mem_mb: Option<u64>,
    pub anon_mb: Option<u64>,
}

/// Parses the `anon <bytes>` entry from a Linux cgroup v2 `memory.stat` file.
/// Uses `anon` only (matching `util.py`, and avoiding Linux 5.18+'s `kernel` counter which
/// includes `slab_reclaimable`). Returns `None` when no valid `anon` line exists.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn parse_cgroup_anon_bytes(stat_text: &str) -> Option<u64> {
    for line in stat_text.lines() {
        let mut parts = line.split_whitespace();
        let (Some(key), Some(val), None) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        if key == "anon" {
            return val.parse::<u64>().ok();
        }
    }
    None
}

#[cfg(any(target_os = "linux", test))]
fn read_cgroup_anon_bytes(dir: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(dir.join("memory.stat")).ok()?;
    parse_cgroup_anon_bytes(&text)
}

#[cfg(any(target_os = "linux", test))]
fn default_docker_daemon_dirs(cgroup_root: &Path, uid: u32) -> [PathBuf; 3] {
    let user_service = cgroup_root
        .join("user.slice")
        .join(format!("user-{uid}.slice"))
        .join(format!("user@{uid}.service"));
    [
        user_service.join("app.slice").join("docker.service"),
        user_service.join("docker.service"),
        cgroup_root.join("system.slice").join("docker.service"),
    ]
}

/// How often [`DaemonCgroupSampler`] refreshes cached glob expansions (`read_dir` listings).
/// Stays below heavy BuildKit RUN-step lifetimes (p10 2 s, median 4-5 s on rootless build hosts)
/// while avoiding per-second directory scans on every tick.
#[cfg(any(target_os = "linux", test))]
pub const DAEMON_CGROUP_GLOB_REFRESH: Duration = Duration::from_secs(2);

/// Keeps only top-most unique cgroup paths relative to `cgroup_root`.
///
/// Linux cgroup v2 `memory.current` and `memory.stat` are hierarchical (a parent already accounts
/// for all descendant cgroups), so dropping exact duplicates and any path descending from another
/// matched path guarantees a cgroup is never double-counted. Uses `Path::starts_with` (component-
/// wise), so sibling prefixes like `foo` and `foobar` stay distinct.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn dedupe_topmost_cgroups(mut paths: Vec<PathBuf>) -> Vec<PathBuf> {
    paths.sort_by(|a, b| {
        a.components()
            .count()
            .cmp(&b.components().count())
            .then_with(|| a.cmp(b))
    });
    let mut kept: Vec<PathBuf> = Vec::with_capacity(paths.len());
    for p in paths {
        if !kept.iter().any(|anc| p.starts_with(anc)) {
            kept.push(p);
        }
    }
    kept
}

#[cfg(any(target_os = "linux", test))]
fn expand_glob_entry(
    cgroup_root: &Path,
    segments: &[CgroupSegment],
    dir_cache: &mut HashMap<PathBuf, Vec<String>>,
    out: &mut Vec<PathBuf>,
) {
    let mut frontier: Vec<PathBuf> = vec![PathBuf::new()];
    for (idx, seg) in segments.iter().enumerate() {
        let is_last = idx + 1 == segments.len();
        let mut next = Vec::new();
        match seg {
            CgroupSegment::Literal(lit) => {
                for rel in frontier {
                    let cand = rel.join(lit);
                    if is_last {
                        if cgroup_root.join(&cand).is_dir() {
                            out.push(cand);
                        }
                    } else {
                        next.push(cand);
                    }
                }
            }
            CgroupSegment::Glob(pat) => {
                for rel in frontier {
                    let abs = if rel.as_os_str().is_empty() {
                        cgroup_root.to_path_buf()
                    } else {
                        cgroup_root.join(&rel)
                    };
                    if !dir_cache.contains_key(&abs) {
                        let mut kids = Vec::new();
                        if let Ok(rd) = std::fs::read_dir(&abs) {
                            for entry in rd.flatten() {
                                let is_dir = entry
                                    .file_type()
                                    .map(|ft| ft.is_dir())
                                    .unwrap_or_else(|_| entry.path().is_dir());
                                if is_dir && let Ok(name) = entry.file_name().into_string() {
                                    kids.push(name);
                                }
                            }
                        }
                        dir_cache.insert(abs.clone(), kids);
                    }
                    if let Some(kids) = dir_cache.get(&abs) {
                        for name in kids {
                            if pat.matches(name) {
                                let cand = rel.join(name);
                                if is_last {
                                    out.push(cand);
                                } else {
                                    next.push(cand);
                                }
                            }
                        }
                    }
                }
            }
        }
        if is_last {
            return;
        }
        frontier = next;
        if frontier.is_empty() {
            return;
        }
    }
}

#[cfg(any(target_os = "linux", test))]
fn expand_configured_cgroups(cgroup_root: &Path, entries: &[DaemonCgroupEntry]) -> Vec<PathBuf> {
    let mut dir_cache: HashMap<PathBuf, Vec<String>> = HashMap::new();
    let mut raw = Vec::with_capacity(entries.len());
    for entry in entries {
        match entry {
            DaemonCgroupEntry::Exact(rel) => raw.push(rel.clone()),
            DaemonCgroupEntry::Glob { segments, .. } => {
                expand_glob_entry(cgroup_root, segments, &mut dir_cache, &mut raw);
            }
        }
    }
    dedupe_topmost_cgroups(raw)
}

#[cfg(any(target_os = "linux", test))]
fn sum_daemon_cgroup_dirs(
    cgroup_root: &Path,
    dirs: &[PathBuf],
    include_current: bool,
) -> DaemonMemSample {
    if dirs.is_empty() {
        return DaemonMemSample::default();
    }
    let mut mem_bytes = 0u64;
    let mut mem_found = false;
    let mut anon_bytes = 0u64;
    let mut anon_found = false;
    for rel in dirs {
        let dir = cgroup_root.join(rel);
        if include_current && let Some(bytes) = read_cgroup_u64(&dir, "memory.current") {
            mem_bytes = mem_bytes.saturating_add(bytes);
            mem_found = true;
        }
        if let Some(bytes) = read_cgroup_anon_bytes(&dir) {
            anon_bytes = anon_bytes.saturating_add(bytes);
            anon_found = true;
        }
    }
    DaemonMemSample {
        mem_mb: mem_found.then_some(mem_bytes >> 20),
        anon_mb: anon_found.then_some(anon_bytes >> 20),
    }
}

/// Stateful Linux daemon cgroup sampler that caches glob directory listings across ticks and
/// deduplicates nested cgroup matches so children are never double-counted.
#[derive(Clone, Debug)]
pub struct DaemonCgroupSampler {
    #[cfg(any(target_os = "linux", test))]
    cgroups: DaemonCgroups,
    #[cfg(any(target_os = "linux", test))]
    has_globs: bool,
    #[cfg(any(target_os = "linux", test))]
    last_refresh: Option<Instant>,
    #[cfg(any(target_os = "linux", test))]
    cached_dirs: Vec<PathBuf>,
}

impl DaemonCgroupSampler {
    #[cfg_attr(not(any(target_os = "linux", test)), allow(unused_variables))]
    pub(crate) fn new(cgroups: DaemonCgroups) -> Self {
        #[cfg(any(target_os = "linux", test))]
        {
            let (has_globs, cached_dirs) = match &cgroups {
                DaemonCgroups::Default => (false, Vec::new()),
                DaemonCgroups::Configured(entries) => {
                    let has_globs = entries
                        .iter()
                        .any(|e| matches!(e, DaemonCgroupEntry::Glob { .. }));
                    if has_globs {
                        (true, Vec::new())
                    } else {
                        let exact: Vec<PathBuf> = entries
                            .iter()
                            .filter_map(|e| match e {
                                DaemonCgroupEntry::Exact(p) => Some(p.clone()),
                                DaemonCgroupEntry::Glob { .. } => None,
                            })
                            .collect();
                        (false, dedupe_topmost_cgroups(exact))
                    }
                }
            };
            Self {
                cgroups,
                has_globs,
                last_refresh: None,
                cached_dirs,
            }
        }
        #[cfg(not(any(target_os = "linux", test)))]
        {
            Self {}
        }
    }

    /// Reads Linux daemon cgroup memory from `cgroup_root` at timestamp `now`:
    /// - `DaemonCgroups::Default` checks rootless user `app.slice/docker.service`, then rootless
    ///   user `docker.service`, then `system.slice/docker.service` (first readable wins).
    /// - `DaemonCgroups::Configured` expands any globs (refreshing at most every
    ///   `DAEMON_CGROUP_GLOB_REFRESH`), keeps only top-most unique cgroup paths, sums bytes across
    ///   readable cgroups, and shifts to MB (`>> 20`). Vanished cgroups between refreshes are
    ///   silently skipped; returns `None` (never `0`) when nothing is readable or the list is empty.
    #[cfg(any(target_os = "linux", test))]
    pub fn sample_at(
        &mut self,
        cgroup_root: &Path,
        uid: u32,
        include_current: bool,
        now: Instant,
    ) -> DaemonMemSample {
        match &self.cgroups {
            DaemonCgroups::Default => {
                let candidates = default_docker_daemon_dirs(cgroup_root, uid);
                let mem_mb = if include_current {
                    candidates
                        .iter()
                        .find_map(|dir| read_cgroup_u64(dir, "memory.current").map(|b| b >> 20))
                } else {
                    None
                };
                let anon_mb = candidates
                    .iter()
                    .find_map(|dir| read_cgroup_anon_bytes(dir).map(|b| b >> 20));
                DaemonMemSample { mem_mb, anon_mb }
            }
            DaemonCgroups::Configured(entries) => {
                if entries.is_empty() {
                    return DaemonMemSample::default();
                }
                if self.has_globs
                    && self.last_refresh.is_none_or(|t| {
                        now.saturating_duration_since(t) >= DAEMON_CGROUP_GLOB_REFRESH
                    })
                {
                    self.cached_dirs = expand_configured_cgroups(cgroup_root, entries);
                    self.last_refresh = Some(now);
                }
                sum_daemon_cgroup_dirs(cgroup_root, &self.cached_dirs, include_current)
            }
        }
    }

    /// Samples Linux daemon cgroup memory outside `NICELY_TEST_MACHINE`. Returns absent (`None`)
    /// fields on macOS or when no daemon cgroup is readable.
    #[cfg_attr(not(target_os = "linux"), allow(unused_variables))]
    pub fn discover(&mut self, include_current: bool, now: Instant) -> DaemonMemSample {
        if machine::fixed().is_some() {
            return DaemonMemSample::default();
        }
        #[cfg(target_os = "linux")]
        {
            let uid = unsafe { libc::getuid() };
            self.sample_at(Path::new("/sys/fs/cgroup"), uid, include_current, now)
        }
        #[cfg(not(target_os = "linux"))]
        {
            DaemonMemSample::default()
        }
    }
}

/// Stateless one-shot read of Linux daemon cgroup memory from `cgroup_root`.
#[cfg(test)]
pub(crate) fn sample_daemon_mem(
    cgroup_root: &Path,
    uid: u32,
    cgroups: &DaemonCgroups,
    include_current: bool,
) -> DaemonMemSample {
    DaemonCgroupSampler::new(cgroups.clone()).sample_at(
        cgroup_root,
        uid,
        include_current,
        Instant::now(),
    )
}

/// Discovers the tightest Linux cgroup v2 ancestor `memory.max` once at server start.
/// Returns `None` on non-Linux, under `NICELY_TEST_MACHINE`, or when uncapped/unreadable.
pub fn discover_mem_ceiling() -> Option<(MemCeiling, usize)> {
    if machine::fixed().is_some() {
        return None;
    }
    #[cfg(target_os = "linux")]
    {
        let cgroup_text = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        discover_mem_ceiling_from_str(&cgroup_text, Path::new("/sys/fs/cgroup"))
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Finds the tightest numeric `memory.max` along the server's cgroup v2 ancestor chain
/// (outermost wins ties, because it accounts for sibling usage under the same limit).
#[cfg(any(target_os = "linux", test))]
pub fn discover_mem_ceiling_from_str(
    proc_self_cgroup: &str,
    cgroup_root: &Path,
) -> Option<(MemCeiling, usize)> {
    let rel = proc_self_cgroup
        .lines()
        .find_map(|line| line.strip_prefix("0::"))?;
    let mut comps = Vec::new();
    for comp in rel.split('/') {
        if comp.is_empty() {
            continue;
        }
        if comp == "." || comp == ".." {
            return None;
        }
        comps.push(comp);
    }

    let mut best: Option<(MemCeiling, u64)> = None;
    let mut consider = |cgroup: String, dir: PathBuf| {
        let Ok(text) = std::fs::read_to_string(dir.join("memory.max")) else {
            return;
        };
        let Some(limit_bytes) = parse_cgroup_memory_max(&text) else {
            return;
        };
        if best.as_ref().is_none_or(|&(_, b)| limit_bytes < b) {
            best = Some((MemCeiling { cgroup, dir }, limit_bytes));
        }
    };

    consider("/".into(), cgroup_root.to_path_buf());
    let mut dir = cgroup_root.to_path_buf();
    let mut cgroup = String::new();
    for comp in comps {
        dir.push(comp);
        cgroup.push('/');
        cgroup.push_str(comp);
        consider(cgroup.clone(), dir.clone());
    }

    best.map(|(ceiling, bytes)| (ceiling, bytes_to_mb(bytes)))
}

/// Reads the ceiling cgroup's current `memory.max`, `memory.current`, and `memory.stat`.
/// Returns `None` if `memory.max` is `max` or unreadable (falls back to host `MemAvailable`).
pub fn sample_mem_ceiling(dir: &Path) -> Option<CeilingSample> {
    let limit_bytes =
        parse_cgroup_memory_max(&std::fs::read_to_string(dir.join("memory.max")).ok()?)?;
    let current_bytes = std::fs::read_to_string(dir.join("memory.current"))
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    let reclaimable = std::fs::read_to_string(dir.join("memory.stat"))
        .ok()
        .map_or(0, |s| parse_cgroup_reclaimable_bytes(&s));
    let non_reclaimable = current_bytes.saturating_sub(reclaimable);
    let avail_bytes = limit_bytes.saturating_sub(non_reclaimable);
    Some(CeilingSample {
        limit_mb: bytes_to_mb(limit_bytes),
        avail_mb: bytes_to_mb(avail_bytes),
    })
}

/// Combines host memory with an optional ceiling sample into `(avail_mb, ceiling_limit_mb)`.
pub fn effective_mem_mb(
    host_avail_mb: usize,
    ceiling: Option<CeilingSample>,
) -> (usize, Option<usize>) {
    match ceiling {
        Some(c) if c.limit_mb > 0 => (host_avail_mb.min(c.avail_mb), Some(c.limit_mb)),
        _ => (host_avail_mb, None),
    }
}

/// Timeout for `docker info` when probing the macOS container VM memory.
pub const DOCKER_INFO_TIMEOUT: Duration = Duration::from_secs(5);

/// How often the sampler thread refreshes the container VM memory budget.
pub const CONTAINER_VM_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

/// Parses `docker info --format '{{.MemTotal}} {{.OSType}}'` output into VM RAM (MB).
/// Returns `None` unless the output is `<positive_bytes> linux` (>= 1 MB).
pub fn parse_docker_info_vm_mem_mb(output: &str) -> Option<usize> {
    let mut parts = output.split_whitespace();
    let bytes_str = parts.next()?;
    let os_type = parts.next()?;
    if parts.next().is_some() || os_type != "linux" {
        return None;
    }
    let bytes = bytes_str.parse::<u64>().ok()?;
    let mb = bytes_to_mb(bytes);
    (mb > 0).then_some(mb)
}

/// Consecutive fast failures (non-zero exit, missing binary, unparseable output) required before
/// a live container VM budget switches off. Timeouts never switch the gate off.
const CONTAINER_VM_OFF_AFTER_FAILURES: u32 = 3;

/// Result of one `docker info` probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DockerProbeResult {
    Ok(usize),
    TimedOut,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ContainerVmTransition {
    SwitchedOff,
    SwitchedOn(usize),
}

/// Runs `<docker_cmd> info --format '{{.MemTotal}} {{.OSType}}'` with a bounded timeout (killing
/// the probe's process group on timeout) and parses its VM RAM in MB.
pub fn probe_docker_vm_mem_mb(docker_cmd: &OsStr, timeout: Duration) -> DockerProbeResult {
    let mut cmd = std::process::Command::new(docker_cmd);
    cmd.args(["info", "--format", "{{.MemTotal}} {{.OSType}}"]);
    match crate::wrapper::run_bounded_probe_outcome(cmd, Instant::now() + timeout, 4096) {
        crate::wrapper::ProbeOutcome::Ok(out) => match parse_docker_info_vm_mem_mb(&out) {
            Some(mb) => DockerProbeResult::Ok(mb),
            None => DockerProbeResult::Failed,
        },
        crate::wrapper::ProbeOutcome::TimedOut => DockerProbeResult::TimedOut,
        crate::wrapper::ProbeOutcome::Failed => DockerProbeResult::Failed,
    }
}

/// Cached container VM memory probe activated lazily on the first `--container-mem` task and
/// refreshed periodically on the sampler thread thereafter.
#[derive(Clone, Debug)]
pub struct ContainerVmProbe {
    docker_cmd: Option<OsString>,
    timeout: Duration,
    refresh_interval: Duration,
    active: bool,
    last_checked: Option<Instant>,
    cached_vm_mem_mb: Option<usize>,
    consecutive_failures: u32,
    logged_off: bool,
}

impl ContainerVmProbe {
    /// Configures lazy container VM probing without executing `docker info` at server start.
    ///
    /// On macOS (outside `NICELY_TEST_MACHINE`), arms `docker info` probing for the first
    /// `--container-mem` task. On Linux, stays disabled because containers share the host kernel
    /// and cgroups. In debug/test builds, `NICELY_TEST_DOCKER` overrides the docker command path
    /// so tests can inject a fake script deterministically.
    pub fn configured() -> Self {
        #[cfg(debug_assertions)]
        let test_docker = std::env::var_os("NICELY_TEST_DOCKER");
        #[cfg(not(debug_assertions))]
        let test_docker: Option<OsString> = None;

        let docker_cmd = if let Some(cmd) = test_docker {
            (!cmd.is_empty()).then_some(cmd)
        } else if machine::fixed().is_some() || !cfg!(target_os = "macos") {
            None
        } else {
            Some(OsString::from("docker"))
        };
        Self::new_lazy(
            docker_cmd,
            DOCKER_INFO_TIMEOUT,
            CONTAINER_VM_REFRESH_INTERVAL,
        )
    }

    /// True if this server has a docker command configured for lazy probing.
    pub fn is_enabled(&self) -> bool {
        self.docker_cmd.is_some()
    }

    #[cfg(test)]
    pub fn disabled() -> Self {
        Self::new_lazy(None, DOCKER_INFO_TIMEOUT, CONTAINER_VM_REFRESH_INTERVAL)
    }

    pub fn new_lazy(
        docker_cmd: Option<OsString>,
        timeout: Duration,
        refresh_interval: Duration,
    ) -> Self {
        Self {
            docker_cmd,
            timeout,
            refresh_interval,
            active: false,
            last_checked: None,
            cached_vm_mem_mb: None,
            consecutive_failures: 0,
            logged_off: false,
        }
    }

    /// Runs the initial `docker info` probe on the first `--container-mem` task and arms
    /// subsequent 60 s refreshes.
    pub fn probe_initial(&mut self, now: Instant) -> Option<usize> {
        self.active = true;
        self.last_checked = Some(now);
        self.consecutive_failures = 0;
        let Some(ref cmd) = self.docker_cmd else {
            self.cached_vm_mem_mb = None;
            return None;
        };
        match probe_docker_vm_mem_mb(cmd, self.timeout) {
            DockerProbeResult::Ok(mb) => {
                self.cached_vm_mem_mb = Some(mb);
                self.logged_off = false;
                let budget = crate::engine::types::container_budget_from_vm_mb(mb);
                eprintln!("nicely: container budget on (docker VM {mb} MB, budget {budget} MB)");
            }
            DockerProbeResult::TimedOut | DockerProbeResult::Failed => {
                self.cached_vm_mem_mb = None;
                if !self.logged_off {
                    self.logged_off = true;
                    eprintln!(
                        "nicely: container budget off (docker info unavailable or unparseable); only client memory will count against the host memory budget"
                    );
                }
            }
        }
        self.cached_vm_mem_mb
    }

    #[cfg(test)]
    pub fn vm_mem_mb(&self) -> Option<usize> {
        self.cached_vm_mem_mb
    }

    fn apply_refresh(&mut self, res: DockerProbeResult) -> Option<ContainerVmTransition> {
        match res {
            DockerProbeResult::Ok(mb) => {
                self.consecutive_failures = 0;
                self.cached_vm_mem_mb = Some(mb);
                if self.logged_off {
                    self.logged_off = false;
                    Some(ContainerVmTransition::SwitchedOn(mb))
                } else {
                    None
                }
            }
            DockerProbeResult::TimedOut => {
                // Daemon is alive but slow: keep the last good value and never switch off.
                self.consecutive_failures = 0;
                None
            }
            DockerProbeResult::Failed => {
                if self.cached_vm_mem_mb.is_some() {
                    self.consecutive_failures = self.consecutive_failures.saturating_add(1);
                    if self.consecutive_failures >= CONTAINER_VM_OFF_AFTER_FAILURES {
                        self.cached_vm_mem_mb = None;
                        if !self.logged_off {
                            self.logged_off = true;
                            return Some(ContainerVmTransition::SwitchedOff);
                        }
                    }
                }
                None
            }
        }
    }

    fn refresh_if_due_inner(
        &mut self,
        now: Instant,
    ) -> (Option<usize>, Option<ContainerVmTransition>) {
        if !self.active {
            return (None, None);
        }
        let Some(ref cmd) = self.docker_cmd else {
            return (None, None);
        };
        if self
            .last_checked
            .is_some_and(|t| now.saturating_duration_since(t) < self.refresh_interval)
        {
            return (self.cached_vm_mem_mb, None);
        }
        self.last_checked = Some(now);
        let res = probe_docker_vm_mem_mb(cmd, self.timeout);
        let transition = self.apply_refresh(res);
        match transition {
            Some(ContainerVmTransition::SwitchedOff) => {
                eprintln!(
                    "nicely: container budget off (docker info failed {} consecutive refreshes); only client memory will count against the host memory budget",
                    CONTAINER_VM_OFF_AFTER_FAILURES
                );
            }
            Some(ContainerVmTransition::SwitchedOn(mb)) => {
                let budget = crate::engine::types::container_budget_from_vm_mb(mb);
                eprintln!("nicely: container budget on (docker VM {mb} MB, budget {budget} MB)");
            }
            None => {}
        }
        (self.cached_vm_mem_mb, transition)
    }

    /// Refreshes the cached VM memory if active and `refresh_interval` has elapsed since `last_checked`.
    pub fn refresh_if_due(&mut self, now: Instant) -> Option<usize> {
        self.refresh_if_due_inner(now).0
    }
}

/// Returns true when available memory is below the 20% scarcity reserve on either the host
/// (`MemAvailable < 20%` of `MemTotal`) or the ceiling cgroup (`ceiling_avail < 20%` of
/// `ceiling memory.max`). Fails safe (`true`) when a total is `0`.
#[cfg(any(target_os = "linux", test))]
fn linux_mem_scarce(
    host_total_mb: usize,
    host_avail_mb: usize,
    ceiling: Option<CeilingSample>,
) -> bool {
    linux_host_mem_scarce(host_total_mb, host_avail_mb)
        || ceiling.is_some_and(|c| linux_host_mem_scarce(c.limit_mb, c.avail_mb))
}

/// Evaluates the Linux scarcity-gated memory-pressure backstop and formats the `"psi N%"` label.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn linux_mem_pressure_decision(
    host_psi_some10: Option<f64>,
    max_scope_psi_some10: Option<f64>,
    host_total_mb: usize,
    host_avail_mb: usize,
    ceiling: Option<CeilingSample>,
) -> (bool, String) {
    let scarce = linux_mem_scarce(host_total_mb, host_avail_mb, ceiling);
    let host_pressured = host_psi_some10.is_some_and(|v| v >= LINUX_PSI_MEM_THRESHOLD_PCT);
    let scope_pressured = max_scope_psi_some10.is_some_and(|v| v >= LINUX_PSI_MEM_THRESHOLD_PCT);
    let backstop = scarce && (host_pressured || scope_pressured);

    let label = match (host_psi_some10, max_scope_psi_some10) {
        (Some(h), Some(s)) => format!("psi {:.2}%", h.max(s)),
        (Some(h), None) => format!("psi {h:.2}%"),
        (None, Some(s)) => format!("psi {s:.2}%"),
        (None, None) => "unknown".into(),
    };
    (backstop, label)
}

#[cfg_attr(not(target_os = "linux"), allow(unused_variables))]
fn os_mem_pressure_and_label(
    roots: &[SampleRoot],
    host_total_mb: usize,
    host_avail_mb: usize,
    ceiling: Option<CeilingSample>,
) -> (bool, String) {
    if machine::fixed().is_some() {
        return (false, "normal".into());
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
        if rc != 0 {
            return (false, "unknown".into());
        }
        let label = match level {
            1 => "normal",
            2 => "warn",
            4 => "critical",
            _ => "unknown",
        };
        (level >= 4, label.into())
    }
    #[cfg(target_os = "linux")]
    {
        let host_psi = std::fs::read_to_string("/proc/pressure/memory")
            .ok()
            .and_then(|s| parse_psi_some_avg10(&s));
        let uid = unsafe { libc::getuid() };
        let scope_psi = max_active_nicely_scope_psi(
            roots,
            Path::new("/proc"),
            Path::new("/sys/fs/cgroup"),
            uid,
        );
        linux_mem_pressure_decision(host_psi, scope_psi, host_total_mb, host_avail_mb, ceiling)
    }
}

#[cfg(test)]
mod scope_obs_tests {
    use super::*;

    fn entry(pid: i32, start_time: u64, ppid: i32, pgid: i32) -> (ProcKey, ProcEntry) {
        let key = ProcKey { pid, start_time };
        (
            key,
            ProcEntry {
                key,
                ppid,
                pgid,
                own_cpu: 0.0,
                reaped_cpu: 0.0,
                rss_kb: 0,
            },
        )
    }

    const ROOT: ProcKey = ProcKey {
        pid: 100,
        start_time: 50,
    };
    /// The server's own pid and process group.
    const SERVER: (i32, i32) = (900, 900);
    const IN_SCOPE: &str =
        "0::/user.slice/user-1000.slice/user@1000.service/nicely_100.slice/nicely-100.scope\n";
    const ELSEWHERE: &str = "0::/user.slice/user-1000.slice/session-3.scope\n";

    fn obs(rows: &[(i32, u64, i32, i32)], cgroups: &[(i32, std::io::Result<&str>)]) -> ScopeObs {
        let table: HashMap<ProcKey, ProcEntry> = rows
            .iter()
            .map(|&(p, st, pp, pg)| entry(p, st, pp, pg))
            .collect();
        scope_obs(&table, ROOT, SERVER, |pid| {
            match cgroups.iter().find(|(p, _)| *p == pid).map(|(_, r)| r) {
                Some(Ok(t)) => Ok(t.to_string()),
                Some(Err(e)) => Err(std::io::Error::from(e.kind())),
                None => Err(std::io::ErrorKind::NotFound.into()),
            }
        })
    }

    #[test]
    fn a_child_in_the_wrappers_unit_confirms_and_any_other_child_does_not() {
        let wrapper = (100, 50, 1, 7);
        assert_eq!(
            obs(&[wrapper, (101, 60, 100, 101)], &[(101, Ok(IN_SCOPE))]),
            ScopeObs::Confirmed
        );
        // The same scope name for another wrapper's pid is not this task's.
        assert_eq!(
            obs(
                &[wrapper, (101, 60, 100, 101)],
                &[(101, Ok("0::/app.slice/nicely-1000.scope\n"))]
            ),
            ScopeObs::Outside {
                leader: Some(ProcKey {
                    pid: 101,
                    start_time: 60
                })
            }
        );
    }

    #[test]
    fn a_child_anywhere_under_the_wrappers_unit_is_in_its_scope() {
        let wrapper = (100, 50, 1, 7);
        let child = (101, 60, 100, 101);
        let outside = ScopeObs::Outside {
            leader: Some(ProcKey {
                pid: 101,
                start_time: 60,
            }),
        };
        let judge = |text: &'static str| obs(&[wrapper, child], &[(101, Ok(text))]);
        // Directly in the scope, with or without the wrapper's slice above it.
        assert_eq!(judge(IN_SCOPE), ScopeObs::Confirmed);
        assert_eq!(
            judge("0::/app.slice/nicely-100.scope\n"),
            ScopeObs::Confirmed
        );
        // In a cgroup the command made under its scope.
        assert_eq!(
            judge(
                "0::/user.slice/user-1000.slice/user@1000.service/nicely_100.slice/nicely-100.scope/sub/deeper\n"
            ),
            ScopeObs::Confirmed
        );
        // On a hybrid host the unified line is the one that counts.
        assert_eq!(
            judge(
                "12:pids:/elsewhere\n1:name=systemd:/elsewhere\n0::/nicely_100.slice/nicely-100.scope\n"
            ),
            ScopeObs::Confirmed
        );
        // The wrapper's slice but a sibling unit, or another wrapper's scope.
        for text in [
            "0::/user.slice/user-1000.slice/user@1000.service/nicely_100.slice/other.scope\n",
            "0::/user.slice/user-1000.slice/user@1000.service/nicely_100.slice\n",
            "0::/app.slice/nicely-1001.scope/sub\n",
            "0::/app.slice/nicely-10.scope\n",
            // The unit's name inside a different segment.
            "0::/app.slice/x-nicely-100.scope\n",
            "0::/app.slice/nicely-100.scope.d/sub\n",
            "0::/app.slice/nicely-100.scopex\n",
        ] {
            assert_eq!(judge(text), outside, "{text}");
        }
    }

    #[test]
    fn a_cgroup_without_a_unified_line_is_unreadable() {
        // cgroup v1 only: the server can't tell which scope the child is in.
        assert_eq!(
            obs(
                &[(100, 50, 1, 7), (101, 60, 100, 101)],
                &[(
                    101,
                    Ok(
                        "12:pids:/user.slice/nicely-100.scope\n1:name=systemd:/user.slice/nicely-100.scope\n"
                    )
                )]
            ),
            ScopeObs::Unreadable
        );
    }

    #[test]
    fn a_wrapper_with_no_child_or_only_vanished_or_older_ones_has_no_children() {
        let wrapper = (100, 50, 1, 7);
        assert_eq!(obs(&[wrapper], &[]), ScopeObs::NoChildren);
        // Gone since the table was read.
        assert_eq!(
            obs(&[wrapper, (101, 60, 100, 101)], &[]),
            ScopeObs::NoChildren
        );
        // A pid the wrapper's pid once had, started before it.
        assert_eq!(
            obs(&[wrapper, (101, 10, 100, 101)], &[(101, Ok(ELSEWHERE))]),
            ScopeObs::NoChildren
        );
    }

    #[test]
    fn only_a_group_of_the_tasks_own_is_offered_to_kill() {
        // The child leads its own group.
        let own = obs(
            &[(100, 50, 1, 7), (101, 60, 100, 101)],
            &[(101, Ok(ELSEWHERE))],
        );
        assert_eq!(
            own,
            ScopeObs::Outside {
                leader: Some(ProcKey {
                    pid: 101,
                    start_time: 60
                })
            }
        );
        // In the wrapper's group, which the wrapper leads.
        let wrappers = obs(
            &[(100, 50, 1, 100), (101, 60, 100, 100)],
            &[(101, Ok(ELSEWHERE))],
        );
        assert_eq!(wrappers, ScopeObs::Outside { leader: Some(ROOT) });
        // In a group led by something else (the shell that ran the wrapper): nothing to kill.
        let shells = obs(
            &[(100, 50, 1, 7), (101, 60, 100, 7)],
            &[(101, Ok(ELSEWHERE))],
        );
        assert_eq!(shells, ScopeObs::Outside { leader: None });
    }

    #[test]
    fn the_server_a_wrapper_started_is_never_its_child_for_the_check() {
        let wrapper = (100, 50, 1, 7);
        // A wrapper that auto-started the server keeps it as its own (setsid) child.
        let server = (900, 60, 100, 900);
        assert_eq!(
            obs(&[wrapper, server], &[(900, Ok(ELSEWHERE))]),
            ScopeObs::NoChildren
        );
        // Nor anything in the server's group.
        assert_eq!(
            obs(
                &[wrapper, server, (901, 61, 100, 900)],
                &[(900, Ok(ELSEWHERE)), (901, Ok(ELSEWHERE))]
            ),
            ScopeObs::NoChildren
        );
        // The task's own child is still judged.
        assert_eq!(
            obs(
                &[wrapper, server, (101, 70, 100, 101)],
                &[(900, Ok(ELSEWHERE)), (101, Ok(IN_SCOPE))]
            ),
            ScopeObs::Confirmed
        );
    }

    #[test]
    fn what_the_server_cannot_read_is_unreadable() {
        // The wrapper itself isn't visible (hidepid, another pid namespace).
        assert_eq!(obs(&[], &[]), ScopeObs::Unreadable);
        assert_eq!(
            obs(
                &[(100, 50, 1, 7), (101, 60, 100, 101)],
                &[(101, Err(std::io::ErrorKind::PermissionDenied.into()))]
            ),
            ScopeObs::Unreadable
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::types::default_mem_budget_mb;

    #[test]
    fn live_child_group_requires_the_reported_start_time_to_match() {
        use std::os::unix::process::CommandExt;
        use std::process::{Command, Stdio};

        let peer = proc_key_of(std::process::id() as i32).unwrap();
        let mut child = Command::new("cat")
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id() as i32;
        let depth = pid_ns_depth(peer.pid);
        let leader = proc_key_of(pid).unwrap();
        let matched = own_child_group_leader(peer, depth, pid, Some(leader.start_time));
        let mismatched = own_child_group_leader(peer, depth, pid, Some(leader.start_time ^ 1));
        assert!(child.wait().unwrap().success());

        assert_eq!(matched, Some(leader));
        assert_eq!(mismatched, None);
    }

    fn proc_entry(pid: i32, ppid: i32, own_cpu: f64, reaped_cpu: f64) -> (ProcKey, ProcEntry) {
        let key = ProcKey {
            pid,
            start_time: pid as u64 * 100,
        };
        (
            key,
            ProcEntry {
                key,
                ppid,
                pgid: 10,
                own_cpu,
                reaped_cpu,
                rss_kb: 0,
            },
        )
    }

    #[test]
    fn two_generations_reaped_in_one_interval_do_not_double_count_historical_cpu() {
        // ADR §5 P1 #5: C(own=20ms) and G(own=80ms) at t_start; C reaps G, P reaps C with 0 new CPU.
        let (kp, ep) = proc_entry(10, 1, 0.0, 0.0);
        let (kc, ec) = proc_entry(20, 10, 0.020, 0.0);
        let (kg, eg) = proc_entry(30, 20, 0.080, 0.0);
        let prev = HashMap::from([(kp, ep), (kc, ec), (kg, eg)]);
        let prev_set = HashSet::from([kp, kc, kg]);

        let (_, ep_end) = proc_entry(10, 1, 0.0, 0.100);
        let cur = HashMap::from([(kp, ep_end)]);
        let cur_set = HashSet::from([kp]);

        let delta = reconcile_set_cpu(&prev, &cur, &prev_set, &cur_set);
        assert!(delta.abs() < 1e-9, "expected 0.0 s, got {delta}");
    }

    #[test]
    fn surviving_reparented_descendant_is_not_subtracted_from_parent_reaped_delta() {
        // ADR §5 P1 #5 (round 4): C(10ms) exits and is reaped by P (P.reaped delta = 60ms),
        // while G(100ms) survives OUTSIDE P's tree in cur_table -> must report 50ms, NOT 0ms!
        let (kp, ep) = proc_entry(10, 1, 0.0, 0.0);
        let (kc, ec) = proc_entry(20, 10, 0.010, 0.0);
        let (kg, eg) = proc_entry(30, 20, 0.100, 0.0);
        let prev = HashMap::from([(kp, ep), (kc, ec), (kg, eg)]);
        let prev_set = HashSet::from([kp, kc, kg]);

        let (_, ep_end) = proc_entry(10, 1, 0.0, 0.060);
        // G survived in cur_table (reparented to PID 1, outside cur_set!).
        let (_, eg_end) = proc_entry(30, 1, 0.100, 0.0);
        let cur = HashMap::from([(kp, ep_end), (kg, eg_end)]);
        let cur_set = HashSet::from([kp]);

        let delta = reconcile_set_cpu(&prev, &cur, &prev_set, &cur_set);
        assert!(
            (delta - 0.050).abs() < 1e-6,
            "expected 0.050 s, got {delta}"
        );
    }

    #[test]
    fn linux_backstop_suppresses_sibling_memory_high_noise_when_host_ram_is_ample() {
        // Orchestra live incident: host PSI 92.34% from sibling app-t3code.slice MemoryHigh,
        // MemAvailable 10.4 GB / 32.6 GB (32% free >= 20% reserve), active nicely scope PSI 0%.
        let (backstop, label) =
            linux_mem_pressure_decision(Some(92.34), Some(0.0), 32_600, 10_400, None);
        assert!(!backstop);
        assert_eq!(label, "psi 92.34%");

        // Same when no active scopes exist yet.
        let (backstop, label) =
            linux_mem_pressure_decision(Some(92.34), None, 32_600, 10_400, None);
        assert!(!backstop);
        assert_eq!(label, "psi 92.34%");
    }

    #[test]
    fn linux_backstop_trips_on_host_psi_with_real_host_scarcity() {
        // Host PSI >= 20% AND MemAvailable < 20% of MemTotal -> trips even with 0% scope PSI.
        let (backstop, label) =
            linux_mem_pressure_decision(Some(25.0), Some(0.0), 32_600, 5_000, None);
        assert!(backstop);
        assert_eq!(label, "psi 25.00%");

        // Exact boundaries: 20.0% PSI and 19.99% free trips; exact 20.0% free does not.
        assert!(linux_mem_pressure_decision(Some(20.0), Some(0.0), 10_000, 1_999, None).0);
        assert!(!linux_mem_pressure_decision(Some(20.0), Some(0.0), 10_000, 2_000, None).0);
        assert!(!linux_mem_pressure_decision(Some(19.99), Some(0.0), 10_000, 1_000, None).0);
    }

    #[test]
    fn linux_backstop_does_not_trip_on_low_free_ram_without_stall_pressure() {
        // Low MemAvailable without PSI stalls: free_mem_mb() already caps grants by mem_avail_mb.
        let (backstop, label) =
            linux_mem_pressure_decision(Some(5.0), Some(0.0), 32_600, 2_000, None);
        assert!(!backstop);
        assert_eq!(label, "psi 5.00%");
    }

    #[test]
    fn linux_backstop_ignores_nicely_scope_pressure_when_host_and_ceiling_ram_are_ample() {
        // One task stalling against its own MemoryMax while host RAM is ample must not trip
        // the global backstop, while still surfacing the scope PSI in the label.
        let (backstop, label) =
            linux_mem_pressure_decision(Some(4.5), Some(32.5), 32_600, 16_000, None);
        assert!(!backstop);
        assert_eq!(label, "psi 32.50%");

        // Same when host PSI is missing and an enclosing cgroup ceiling also has ample headroom.
        let ample_ceiling = Some(CeilingSample {
            limit_mb: 24 * 1024,
            avail_mb: 10 * 1024,
        });
        let (backstop, label) =
            linux_mem_pressure_decision(None, Some(85.0), 32_600, 16_000, ample_ceiling);
        assert!(!backstop);
        assert_eq!(label, "psi 85.00%");

        // Exact 20.0% free boundary with scope PSI at 20.0% is not scarce -> does not trip.
        assert!(!linux_mem_pressure_decision(Some(0.0), Some(20.0), 10_000, 2_000, None).0);
        let boundary_ceiling = Some(CeilingSample {
            limit_mb: 10_000,
            avail_mb: 2_000,
        });
        assert!(!linux_mem_pressure_decision(None, Some(20.0), 32_600, 16_000, boundary_ceiling).0);
    }

    #[test]
    fn linux_backstop_trips_on_nicely_scope_pressure_when_memory_is_scarce() {
        // Host scarce (< 20% free) with low or missing host PSI and scope PSI >= 20% -> trips.
        let (backstop, label) =
            linux_mem_pressure_decision(Some(5.0), Some(20.0), 10_000, 1_999, None);
        assert!(backstop);
        assert_eq!(label, "psi 20.00%");

        let (backstop, label) = linux_mem_pressure_decision(None, Some(22.0), 32_600, 5_000, None);
        assert!(backstop);
        assert_eq!(label, "psi 22.00%");

        // Scope PSI below the 20% threshold stays false even under scarcity.
        assert!(!linux_mem_pressure_decision(Some(5.0), Some(19.99), 10_000, 1_999, None).0);
        assert!(!linux_mem_pressure_decision(None, Some(19.99), 32_600, 5_000, None).0);

        // Host ample, but enclosing cgroup ceiling is scarce (4 GiB / 24 GiB = 16.7% < 20%).
        let tight_ceiling = Some(CeilingSample {
            limit_mb: 24 * 1024,
            avail_mb: 4 * 1024,
        });
        let (backstop, label) =
            linux_mem_pressure_decision(Some(0.0), Some(25.0), 32_600, 16_000, tight_ceiling);
        assert!(backstop);
        assert_eq!(label, "psi 25.00%");
        assert!(
            !linux_mem_pressure_decision(Some(0.0), Some(19.99), 32_600, 16_000, tight_ceiling).0
        );

        // MemTotal == 0 fail-safe: scope PSI >= 20% trips, 19.99% stays false.
        assert!(linux_mem_pressure_decision(None, Some(25.0), 0, 0, None).0);
        assert!(linux_mem_pressure_decision(Some(5.0), Some(25.0), 0, 10_000, None).0);
        assert!(!linux_mem_pressure_decision(None, Some(19.99), 0, 0, None).0);
    }

    #[test]
    fn linux_backstop_handles_mem_total_zero_and_missing_psi_safely() {
        // mem_total == 0 fails safe: cannot prove ample free RAM, so host PSI >= 20% still trips.
        assert!(linux_mem_pressure_decision(Some(25.0), None, 0, 0, None).0);
        assert!(linux_mem_pressure_decision(Some(25.0), Some(0.0), 0, 10_000, None).0);
        // Host PSI below threshold stays false even when mem_total == 0.
        assert!(!linux_mem_pressure_decision(Some(10.0), None, 0, 0, None).0);

        // Both PSI sources missing -> false + "unknown".
        let (backstop, label) = linux_mem_pressure_decision(None, None, 32_600, 1_000, None);
        assert!(!backstop);
        assert_eq!(label, "unknown");
    }

    #[test]
    fn parse_psi_some_avg10_handles_valid_and_malformed_inputs() {
        let standard = "\
some avg10=12.34 avg60=5.67 avg300=1.23 total=98765
full avg10=88.00 avg60=40.00 avg300=10.00 total=12345
";
        assert_eq!(parse_psi_some_avg10(standard), Some(12.34));

        // Reordered lines still read `some`, not `full`.
        let reordered = "\
full avg10=88.00 avg60=40.00 avg300=10.00 total=12345
some avg10=0.00 avg60=0.00 avg300=0.00 total=0
";
        assert_eq!(parse_psi_some_avg10(reordered), Some(0.0));

        // Negative zero normalizes to positive zero so label formatting never emits `-0.00%`.
        assert_eq!(
            parse_psi_some_avg10("some avg10=-0.00 avg60=0.00").map(|v| format!("psi {v:.2}%")),
            Some("psi 0.00%".into())
        );

        // Missing `some`, malformed, negative, NaN, or infinite values return None.
        for bad in [
            "",
            "full avg10=50.00 avg60=0.00 total=1",
            "some avg60=10.00 avg300=1.00",
            "some avg10=notanumber",
            "some avg10=-5.00",
            "some avg10=NaN",
            "some avg10=inf",
        ] {
            assert_eq!(parse_psi_some_avg10(bad), None, "accepted {bad:?}");
        }
    }

    #[test]
    fn parse_proc_cgroup_v2_nicely_scope_filters_to_task_scopes_only() {
        let root = Path::new("/sys/fs/cgroup");

        // Standard user systemd task scope.
        assert_eq!(
            parse_proc_cgroup_v2_nicely_scope(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nicely-4242.scope\n",
                root,
            ),
            Some(
                root.join(
                    "user.slice/user-1000.slice/user@1000.service/app.slice/nicely-4242.scope"
                )
            )
        );

        // Hybrid cgroup v1 + v2 and sub-cgroup inside a task scope.
        assert_eq!(
            parse_proc_cgroup_v2_nicely_scope(
                "12:pids:/user.slice/ignored\n0::/custom.slice/nicely-99.scope/sub\n",
                root,
            ),
            Some(root.join("custom.slice/nicely-99.scope"))
        );

        // A task in a slice of its own: the slice, where its containers' pressure shows too.
        assert_eq!(
            parse_proc_cgroup_v2_nicely_scope(
                "0::/user.slice/user-1000.slice/user@1000.service/nicely_4242.slice/nicely-4242.scope\n",
                root,
            ),
            Some(root.join("user.slice/user-1000.slice/user@1000.service/nicely_4242.slice"))
        );

        // Sibling slices, server scopes, invalid names, and path traversal are rejected.
        for rejected in [
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-t3code.slice/t3.scope\n",
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nicely-serve-123.scope\n",
            "0::/user.slice/nicely-.scope\n",
            "0::/user.slice/nicely-abc.scope\n",
            "0::/user.slice/../nicely-4242.scope\n",
            "0::/\n",
            "",
        ] {
            assert_eq!(
                parse_proc_cgroup_v2_nicely_scope(rejected, root),
                None,
                "should reject {rejected:?}"
            );
        }
    }

    #[test]
    fn cpu_in_a_tasks_slice_beyond_its_tree_counts_for_the_task() {
        use crate::engine::types::{LeaseId, OwnerId, TaskId};

        let tmp = tempfile::tempdir().unwrap();
        let user = tmp
            .path()
            .join("user.slice/user-1000.slice/user@1000.service");
        let key = |pid| ProcKey {
            pid,
            start_time: pid as u64,
        };
        let root = |id, pid| SampleRoot {
            id,
            pgid: None,
            root_proc: Some(key(pid)),
            check_scope: false,
        };
        // Task 1 hands work to a container in its slice; task 2's slice holds only its tree; task 3
        // has no slice (cgroups turned off); a lease's wrapper pid has a stray slice, never counted.
        let roots = [
            root(OwnerId::Task(TaskId(1)), 101),
            root(OwnerId::Task(TaskId(2)), 102),
            root(OwnerId::Task(TaskId(3)), 103),
            root(OwnerId::Lease(LeaseId(1)), 104),
        ];
        let stat = |pid: i32, usec: u64| {
            let d = user.join(format!("nicely_{pid}.slice"));
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(
                d.join("cpu.stat"),
                format!("usage_usec {usec}\nuser_usec 0\nsystem_usec 0\n"),
            )
            .unwrap();
        };
        stat(101, 1_000_000);
        stat(102, 1_000_000);
        stat(104, 1_000_000);
        let mut trackers = HashMap::new();
        let prev = slice_cpu(&task_slice_stats(&roots, tmp.path(), 1000, &mut trackers));
        stat(101, 3_500_000);
        stat(102, 1_200_000);
        stat(104, 9_000_000);
        let cur = slice_cpu(&task_slice_stats(&roots, tmp.path(), 1000, &mut trackers));

        let usage = |id, cpu_ms| RootUsage {
            id,
            cpu_ms,
            rss_kb: 0,
            slice_nonreclaimable_kb: None,
            overlaps_surviving_root: false,
            scope: None,
        };
        let mut per_root: Vec<RootUsage> = roots.iter().map(|r| usage(r.id, 300)).collect();
        let added = add_slice_cpu(&roots, &mut per_root, &prev, &cur);

        assert_eq!(
            per_root[0].cpu_ms, 2_500,
            "the slice's 2.5 s, tree included"
        );
        assert_eq!(
            per_root[1].cpu_ms, 300,
            "the tree measured more than its slice"
        );
        assert_eq!(per_root[2].cpu_ms, 300);
        assert_eq!(per_root[3].cpu_ms, 300);
        assert_eq!(added, 2_200);

        // A slice that appeared since the last sample counts from zero.
        stat(103, 700_000);
        let cur = slice_cpu(&task_slice_stats(&roots, tmp.path(), 1000, &mut trackers));
        let mut per_root: Vec<RootUsage> = roots.iter().map(|r| usage(r.id, 0)).collect();
        add_slice_cpu(&roots, &mut per_root, &prev, &cur);
        assert_eq!(per_root[2].cpu_ms, 700);
    }

    #[test]
    fn max_active_nicely_scope_psi_reads_task_scopes_and_ignores_siblings_and_vanished_scopes() {
        use crate::engine::types::{LeaseId, OwnerId, TaskId};

        let tmp = tempfile::tempdir().unwrap();
        let proc_root = tmp.path().join("proc");
        let cg_root = tmp.path().join("cgroup");
        let uid = 1000;

        // Helper to write a file with parent directories.
        let write_file = |p: PathBuf, content: &str| {
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, content).unwrap();
        };

        // 1. Sibling cgroup under heavy MemoryHigh pressure (must NEVER be picked up).
        write_file(
            cg_root.join("user.slice/user-1000.slice/user@1000.service/app.slice/app-t3code.slice/memory.pressure"),
            "some avg10=95.00 avg60=90.00 avg300=80.00 total=999\n",
        );

        // Unscoped task (NICELY_CGROUP=0) running in app-t3code.slice -> must NOT read sibling PSI.
        write_file(
            proc_root.join("2001/cgroup"),
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-t3code.slice\n",
        );
        // Lease (`nicely run`) running in app-t3code.slice -> must NOT read sibling PSI.
        write_file(
            proc_root.join("2002/cgroup"),
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-t3code.slice\n",
        );

        let unscoped_and_lease = vec![
            SampleRoot {
                id: OwnerId::Task(TaskId(1)),
                pgid: Some(2001),
                root_proc: Some(ProcKey {
                    pid: 1001,
                    start_time: 1,
                }),
                check_scope: false,
            },
            SampleRoot {
                id: OwnerId::Lease(LeaseId(1)),
                pgid: Some(2002),
                root_proc: Some(ProcKey {
                    pid: 1002,
                    start_time: 2,
                }),
                check_scope: false,
            },
        ];
        assert_eq!(
            max_active_nicely_scope_psi(&unscoped_and_lease, &proc_root, &cg_root, uid),
            None
        );

        // 2. Scoped task A in custom slice (via /proc/<pgid>/cgroup) with 4.5% PSI.
        write_file(
            proc_root.join("2010/cgroup"),
            "0::/custom.slice/nicely-1010.scope\n",
        );
        write_file(
            cg_root.join("custom.slice/nicely-1010.scope/memory.pressure"),
            "some avg10=4.50 avg60=1.00 avg300=0.50 total=10\n",
        );

        // 3. Scoped task B whose pgid is not yet reported (None) -> discovered via wrapper pid fallback.
        write_file(
            cg_root.join("user.slice/user-1000.slice/user@1000.service/app.slice/nicely-1011.scope/memory.pressure"),
            "some avg10=28.75 avg60=10.00 avg300=2.00 total=500\n",
        );

        // 4. Vanished scope C (cgroup entry points to scope whose directory is already gone).
        write_file(
            proc_root.join("2012/cgroup"),
            "0::/custom.slice/nicely-1012.scope\n",
        );

        let active = vec![
            SampleRoot {
                id: OwnerId::Task(TaskId(10)),
                pgid: Some(2010),
                root_proc: Some(ProcKey {
                    pid: 1010,
                    start_time: 10,
                }),
                check_scope: false,
            },
            SampleRoot {
                id: OwnerId::Task(TaskId(11)),
                pgid: None,
                root_proc: Some(ProcKey {
                    pid: 1011,
                    start_time: 11,
                }),
                check_scope: false,
            },
            SampleRoot {
                id: OwnerId::Task(TaskId(12)),
                pgid: Some(2012),
                root_proc: Some(ProcKey {
                    pid: 1012,
                    start_time: 12,
                }),
                check_scope: false,
            },
        ];
        assert_eq!(
            max_active_nicely_scope_psi(&active, &proc_root, &cg_root, uid),
            Some(28.75)
        );

        // 5. A task in a slice of its own, pgid not yet reported: found by its wrapper pid, with
        // the pressure of everything in the slice.
        write_file(
            cg_root.join(
                "user.slice/user-1000.slice/user@1000.service/nicely_1013.slice/memory.pressure",
            ),
            "some avg10=33.25 avg60=10.00 avg300=2.00 total=600\n",
        );
        let sliced = [SampleRoot {
            id: OwnerId::Task(TaskId(13)),
            pgid: None,
            root_proc: Some(ProcKey {
                pid: 1013,
                start_time: 13,
            }),
            check_scope: false,
        }];
        assert_eq!(
            max_active_nicely_scope_psi(&sliced, &proc_root, &cg_root, uid),
            Some(33.25)
        );
    }

    fn write_cg(root: &Path, rel: &str, file: &str, content: &str) {
        let dir = if rel == "/" {
            root.to_path_buf()
        } else {
            root.join(rel.trim_start_matches('/'))
        };
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(file), content).unwrap();
    }

    #[test]
    fn ceiling_is_found_at_an_ancestor_cgroup() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let gib = 1024u64 * 1024 * 1024;
        let proc_cgroup = "12:pids:/user.slice/ignored\n\
            0::/user.slice/user-900.slice/user@900.service/app.slice/nicely.service\n";

        write_cg(cg, "/user.slice", "memory.max", "max\n");
        write_cg(
            cg,
            "/user.slice/user-900.slice",
            "memory.max",
            &format!("{}\n", 24 * gib),
        );
        write_cg(
            cg,
            "/user.slice/user-900.slice/user@900.service",
            "memory.max",
            "max\n",
        );
        write_cg(
            cg,
            "/user.slice/user-900.slice/user@900.service/app.slice",
            "memory.max",
            "max\n",
        );
        write_cg(
            cg,
            "/user.slice/user-900.slice/user@900.service/app.slice/nicely.service",
            "memory.max",
            "max\n",
        );

        let (ceiling, limit_mb) =
            discover_mem_ceiling_from_str(proc_cgroup, cg).expect("ancestor ceiling found");
        assert_eq!(ceiling.cgroup, "/user.slice/user-900.slice");
        assert_eq!(ceiling.dir, cg.join("user.slice/user-900.slice"));
        assert_eq!(limit_mb, 24 * 1024);

        // A container with its own cgroup namespace sees `0::/` and memory.max at the root.
        let ns_tmp = tempfile::tempdir().unwrap();
        write_cg(ns_tmp.path(), "/", "memory.max", &format!("{}\n", 8 * gib));
        let (ns_ceiling, ns_mb) =
            discover_mem_ceiling_from_str("0::/\n", ns_tmp.path()).expect("root ceiling found");
        assert_eq!(ns_ceiling.cgroup, "/");
        assert_eq!(ns_ceiling.dir, ns_tmp.path());
        assert_eq!(ns_mb, 8 * 1024);
    }

    #[test]
    fn tightest_ancestor_memory_max_wins_and_ties_prefer_outer_ancestor() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let gib = 1024u64 * 1024 * 1024;
        let proc_cgroup =
            "0::/user.slice/user-900.slice/user@900.service/app.slice/nicely.service\n";

        write_cg(cg, "/user.slice", "memory.max", &format!("{}\n", 28 * gib));
        write_cg(
            cg,
            "/user.slice/user-900.slice",
            "memory.max",
            &format!("{}\n", 24 * gib),
        );
        write_cg(
            cg,
            "/user.slice/user-900.slice/user@900.service",
            "memory.max",
            &format!("{}\n", 18 * gib),
        );
        write_cg(
            cg,
            "/user.slice/user-900.slice/user@900.service/app.slice",
            "memory.max",
            &format!("{}\n", 20 * gib),
        );
        write_cg(
            cg,
            "/user.slice/user-900.slice/user@900.service/app.slice/nicely.service",
            "memory.max",
            "max\n",
        );

        let (ceiling, limit_mb) =
            discover_mem_ceiling_from_str(proc_cgroup, cg).expect("tightest ceiling found");
        assert_eq!(
            ceiling.cgroup,
            "/user.slice/user-900.slice/user@900.service"
        );
        assert_eq!(limit_mb, 18 * 1024);

        // Tie: same memory.max on parent and child keeps the outer ancestor (it accounts for siblings).
        write_cg(
            cg,
            "/user.slice/user-900.slice",
            "memory.max",
            &format!("{}\n", 18 * gib),
        );
        let (tied, tied_mb) =
            discover_mem_ceiling_from_str(proc_cgroup, cg).expect("tied ceiling found");
        assert_eq!(tied.cgroup, "/user.slice/user-900.slice");
        assert_eq!(tied_mb, 18 * 1024);

        // Server's own cgroup wins if strictly tighter than every ancestor.
        write_cg(
            cg,
            "/user.slice/user-900.slice/user@900.service/app.slice/nicely.service",
            "memory.max",
            &format!("{}\n", 12 * gib),
        );
        let (own, own_mb) =
            discover_mem_ceiling_from_str(proc_cgroup, cg).expect("own ceiling found");
        assert_eq!(
            own.cgroup,
            "/user.slice/user-900.slice/user@900.service/app.slice/nicely.service"
        );
        assert_eq!(own_mb, 12 * 1024);
    }

    #[test]
    fn all_max_or_unreadable_cgroup_preserves_host_behaviour() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let proc_cgroup =
            "0::/user.slice/user-900.slice/user@900.service/app.slice/nicely.service\n";

        for rel in [
            "/user.slice",
            "/user.slice/user-900.slice",
            "/user.slice/user-900.slice/user@900.service",
            "/user.slice/user-900.slice/user@900.service/app.slice",
            "/user.slice/user-900.slice/user@900.service/app.slice/nicely.service",
        ] {
            write_cg(cg, rel, "memory.max", "max\n");
        }

        assert_eq!(discover_mem_ceiling_from_str(proc_cgroup, cg), None);
        assert_eq!(
            discover_mem_ceiling_from_str(proc_cgroup, &cg.join("missing")),
            None
        );
        assert_eq!(
            discover_mem_ceiling_from_str("12:memory:/user.slice\n", cg),
            None
        );
        assert_eq!(
            discover_mem_ceiling_from_str("0::/user.slice/../etc\n", cg),
            None
        );

        assert_eq!(effective_mem_mb(18_000, None), (18_000, None));
        assert_eq!(default_mem_budget_mb(29_696, None, None), 29_696 * 3 / 4);
    }

    #[test]
    fn ceiling_discounts_reclaimable_cache_while_charging_anon_and_non_reclaimable_usage() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let gib = 1024u64 * 1024 * 1024;
        let slice = "/user.slice/user-900.slice";

        // 24 GiB limit, 18 GiB memory.current dominated by 12 GiB inactive_file + 2 GiB active_file
        // + 1 GiB slab_reclaimable, with 2 GiB anon + 1 GiB slab_unreclaimable = 3 GiB non-reclaimable.
        write_cg(cg, slice, "memory.max", &format!("{}\n", 24 * gib));
        write_cg(cg, slice, "memory.current", &format!("{}\n", 18 * gib));
        write_cg(
            cg,
            slice,
            "memory.stat",
            &format!(
                "anon {}\nfile {}\ninactive_file {}\nactive_file {}\nslab_reclaimable {}\nslab_unreclaimable {}\nshmem 0\n",
                2 * gib,
                14 * gib,
                12 * gib,
                2 * gib,
                gib,
                gib
            ),
        );

        let dir = cg.join("user.slice/user-900.slice");
        let sample = sample_mem_ceiling(&dir).expect("ceiling sample");
        assert_eq!(sample.limit_mb, 24 * 1024);
        assert_eq!(sample.avail_mb, 21 * 1024);

        // min(host MemAvailable, ceiling available) applies in both directions.
        assert_eq!(
            effective_mem_mb(25 * 1024, Some(sample)),
            (21 * 1024, Some(24 * 1024))
        );
        assert_eq!(
            effective_mem_mb(10 * 1024, Some(sample)),
            (10 * 1024, Some(24 * 1024))
        );

        // Heavy anon + shmem usage reduces availability (shmem is inside `file`, never discounted).
        write_cg(cg, slice, "memory.current", &format!("{}\n", 20 * gib));
        write_cg(
            cg,
            slice,
            "memory.stat",
            &format!(
                "anon {}\nshmem {}\nfile {}\ninactive_file {}\nactive_file 0\nslab_reclaimable 0\n",
                16 * gib,
                2 * gib,
                4 * gib,
                2 * gib,
            ),
        );
        let anon_sample = sample_mem_ceiling(&dir).expect("anon sample");
        assert_eq!(anon_sample.avail_mb, 6 * 1024);

        // Runtime limit changes are picked up on the next sample without rediscovery.
        write_cg(cg, slice, "memory.max", &format!("{}\n", 16 * gib));
        let shrunk = sample_mem_ceiling(&dir).expect("shrunk sample");
        assert_eq!(shrunk.limit_mb, 16 * 1024);
        assert_eq!(shrunk.avail_mb, 0);

        // Lifting memory.max back to `max` disables the ceiling on the next sample.
        write_cg(cg, slice, "memory.max", "max\n");
        assert_eq!(sample_mem_ceiling(&dir), None);
    }

    #[test]
    fn zero_or_sub_mib_cgroup_memory_max_is_treated_as_no_ceiling() {
        assert_eq!(parse_cgroup_memory_max("0\n"), None);
        assert_eq!(parse_cgroup_memory_max("524288\n"), None);
        assert_eq!(
            parse_cgroup_memory_max(&format!("{}\n", (1u64 << 20) - 1)),
            None
        );
        assert_eq!(
            parse_cgroup_memory_max(&format!("{}\n", 1u64 << 20)),
            Some(1u64 << 20)
        );

        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let proc_cgroup = "0::/user.slice/user-900.slice\n";
        write_cg(cg, "/user.slice", "memory.max", "0\n");
        write_cg(cg, "/user.slice/user-900.slice", "memory.max", "524288\n");
        write_cg(cg, "/user.slice/user-900.slice", "memory.current", "0\n");
        assert_eq!(discover_mem_ceiling_from_str(proc_cgroup, cg), None);
        assert_eq!(
            sample_mem_ceiling(&cg.join("user.slice/user-900.slice")),
            None
        );

        // A 0 or <1 MiB inner memory.max must not shadow a valid outer ceiling.
        let gib = 1024u64 * 1024 * 1024;
        write_cg(cg, "/user.slice", "memory.max", &format!("{}\n", 24 * gib));
        let (_, limit_mb) =
            discover_mem_ceiling_from_str(proc_cgroup, cg).expect("outer 24 GiB ceiling found");
        assert_eq!(limit_mb, 24 * 1024);
    }

    #[test]
    fn default_mem_budget_derives_from_ceiling_and_explicit_flag_wins() {
        let host_phys = 29 * 1024;
        let ceiling = 24 * 1024;
        // 3/4 of min(29 GiB, 24 GiB) = 18 GiB.
        assert_eq!(
            default_mem_budget_mb(host_phys, Some(ceiling), None),
            18 * 1024
        );
        // Without a ceiling: 3/4 of physical RAM.
        assert_eq!(default_mem_budget_mb(64 * 1024, None, None), 48 * 1024);
        // When physical RAM is tighter than the ceiling, physical RAM wins.
        assert_eq!(
            default_mem_budget_mb(16 * 1024, Some(ceiling), None),
            12 * 1024
        );
        // Explicit --mem-budget always wins, whether above or below the ceiling-derived default.
        assert_eq!(
            default_mem_budget_mb(host_phys, Some(ceiling), Some(20_000)),
            20_000
        );
        assert_eq!(
            default_mem_budget_mb(host_phys, Some(ceiling), Some(10_000)),
            10_000
        );
    }

    #[test]
    fn docker_info_output_parsing_validates_bytes_and_linux_ostype() {
        assert_eq!(
            parse_docker_info_vm_mem_mb("8589934592 linux\n"),
            Some(8192)
        );
        assert_eq!(
            parse_docker_info_vm_mem_mb("  17179869184   linux  \n"),
            Some(16384)
        );
        // Non-linux OSType, zero/tiny bytes, missing or extra tokens, garbage -> None.
        for bad in [
            "",
            "8589934592",
            "8589934592 windows",
            "8589934592 darwin",
            "0 linux",
            "524288 linux",
            "not-a-number linux",
            "8589934592 linux extra",
            "Cannot connect to the Docker daemon",
        ] {
            assert_eq!(parse_docker_info_vm_mem_mb(bad), None, "accepted {bad:?}");
        }
    }

    /// Writes an executable script from a child process: a write descriptor held here would be
    /// inherited by other tests' forks, and exec of the script would fail with ETXTBSY (Linux).
    fn script(path: &std::path::Path, body: &str) {
        let mut c = std::process::Command::new("sh")
            .args(["-c", "cat > \"$1\" && chmod +x \"$1\"", "sh"])
            .arg(path)
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        std::io::Write::write_all(&mut c.stdin.take().unwrap(), body.as_bytes()).unwrap();
        assert!(c.wait().unwrap().success());
    }

    #[test]
    fn docker_probe_handles_success_failure_and_timeout() {
        let tmp = tempfile::tempdir().unwrap();
        let make_script = |name: &str, body: &str| {
            let p = tmp.path().join(name);
            script(&p, body);
            p
        };

        let good = make_script("docker-ok", "#!/bin/sh\necho \"8589934592 linux\"\n");
        let fail = make_script("docker-fail", "#!/bin/sh\nexit 1\n");
        let hang_pid = tmp.path().join("hang.pid");
        let hang = make_script(
            "docker-hang",
            &format!(
                "#!/bin/sh\necho $$ > \"{}\"\nexec sleep 30\n",
                hang_pid.display()
            ),
        );

        // Working docker -> Ok(VM MB).
        assert_eq!(
            probe_docker_vm_mem_mb(good.as_os_str(), Duration::from_secs(10)),
            DockerProbeResult::Ok(8192)
        );
        // Non-zero exit or missing binary -> Failed.
        assert_eq!(
            probe_docker_vm_mem_mb(fail.as_os_str(), Duration::from_secs(10)),
            DockerProbeResult::Failed
        );
        assert_eq!(
            probe_docker_vm_mem_mb(
                tmp.path().join("no-such-docker").as_os_str(),
                Duration::from_secs(10)
            ),
            DockerProbeResult::Failed
        );
        // Hanging docker -> TimedOut and process group killed.
        assert_eq!(
            probe_docker_vm_mem_mb(hang.as_os_str(), Duration::from_millis(200)),
            DockerProbeResult::TimedOut
        );
        if let Ok(pid_str) = std::fs::read_to_string(&hang_pid)
            && let Ok(pid) = pid_str.trim().parse::<libc::pid_t>()
        {
            assert_eq!(
                unsafe { libc::kill(pid, 0) },
                -1,
                "hanging docker probe pid {pid} was not killed on timeout"
            );
        }
    }

    #[test]
    fn container_vm_probe_stays_dormant_until_initial_probe_then_refreshes_on_interval() {
        let tmp = tempfile::tempdir().unwrap();
        let state_file = tmp.path().join("vm-bytes");
        let marker = tmp.path().join("ran");
        std::fs::write(&state_file, "4294967296 linux\n").unwrap();
        let docker = tmp.path().join("docker-dyn");
        script(
            &docker,
            &format!(
                "#!/bin/sh\ntouch \"{}\"\ncat \"{}\"\n",
                marker.display(),
                state_file.display()
            ),
        );

        let t0 = Instant::now();
        let mut probe = ContainerVmProbe::new_lazy(
            Some(docker.into_os_string()),
            Duration::from_secs(2),
            Duration::from_secs(60),
        );
        assert_eq!(probe.vm_mem_mb(), None);
        // Before probe_initial, refresh_if_due never executes docker even after the interval.
        assert_eq!(probe.refresh_if_due(t0 + Duration::from_secs(120)), None);
        assert!(!marker.exists(), "dormant probe must not invoke docker");

        // First --container-mem task triggers probe_initial.
        assert_eq!(probe.probe_initial(t0), Some(4096));
        assert!(marker.exists());
        assert_eq!(probe.vm_mem_mb(), Some(4096));

        // Update underlying value; before 60 s elapses, cached value stays.
        std::fs::write(&state_file, "8589934592 linux\n").unwrap();
        assert_eq!(
            probe.refresh_if_due(t0 + Duration::from_secs(30)),
            Some(4096)
        );

        // Once 60 s has elapsed, probe refreshes and picks up 8192 MB.
        assert_eq!(
            probe.refresh_if_due(t0 + Duration::from_secs(60)),
            Some(8192)
        );
    }

    #[test]
    fn container_vm_probe_keeps_budget_through_timeouts_and_requires_three_fast_failures() {
        let tmp = tempfile::tempdir().unwrap();
        let mode_file = tmp.path().join("mode");
        let docker = tmp.path().join("docker-resilient");
        script(
            &docker,
            &format!(
                "#!/bin/sh\nIFS= read -r mode < \"{}\"\ncase \"$mode\" in\n  timeout) exec sleep 30 ;;\n  fail) exit 1 ;;\n  bad) echo \"not-valid-output\" ;;\n  *) echo \"$mode\" ;;\nesac\n",
                mode_file.display()
            ),
        );

        let t0 = Instant::now();
        let interval = Duration::from_secs(60);
        let timeout = Duration::from_millis(300);

        // Initial probe with no prior value stays off on fast failure or timeout.
        std::fs::write(&mode_file, "fail\n").unwrap();
        let mut startup_fail =
            ContainerVmProbe::new_lazy(Some(docker.clone().into_os_string()), timeout, interval);
        assert_eq!(startup_fail.probe_initial(t0), None);
        assert_eq!(startup_fail.vm_mem_mb(), None);

        std::fs::write(&mode_file, "timeout\n").unwrap();
        let mut startup_timeout =
            ContainerVmProbe::new_lazy(Some(docker.clone().into_os_string()), timeout, interval);
        assert_eq!(startup_timeout.probe_initial(t0), None);
        assert_eq!(startup_timeout.vm_mem_mb(), None);

        // Initial probe healthy at 8192 MB.
        std::fs::write(&mode_file, "8589934592 linux\n").unwrap();
        let mut probe =
            ContainerVmProbe::new_lazy(Some(docker.into_os_string()), timeout, interval);
        assert_eq!(probe.probe_initial(t0), Some(8192));
        assert_eq!(probe.vm_mem_mb(), Some(8192));

        let mut step = 0u64;
        let mut next_due = || {
            step += 1;
            t0 + Duration::from_secs(60 * step)
        };

        // Repeated timeouts keep the last good value and never switch off or log off.
        std::fs::write(&mode_file, "timeout\n").unwrap();
        for _ in 0..4 {
            assert_eq!(probe.refresh_if_due_inner(next_due()), (Some(8192), None));
        }

        // One or two fast failures (non-zero exit or unparseable output) keep the last good value.
        std::fs::write(&mode_file, "fail\n").unwrap();
        assert_eq!(probe.refresh_if_due_inner(next_due()), (Some(8192), None));
        std::fs::write(&mode_file, "bad\n").unwrap();
        assert_eq!(probe.refresh_if_due_inner(next_due()), (Some(8192), None));

        // A timeout breaks the fast-failure streak and keeps the last good value.
        std::fs::write(&mode_file, "timeout\n").unwrap();
        assert_eq!(probe.refresh_if_due_inner(next_due()), (Some(8192), None));

        // Three consecutive fast failures finally switch off the gate and log once.
        std::fs::write(&mode_file, "fail\n").unwrap();
        assert_eq!(probe.refresh_if_due_inner(next_due()), (Some(8192), None));
        std::fs::write(&mode_file, "bad\n").unwrap();
        assert_eq!(probe.refresh_if_due_inner(next_due()), (Some(8192), None));
        std::fs::write(&mode_file, "fail\n").unwrap();
        assert_eq!(
            probe.refresh_if_due_inner(next_due()),
            (None, Some(ContainerVmTransition::SwitchedOff))
        );

        // Further failures stay off and do not log again.
        assert_eq!(probe.refresh_if_due_inner(next_due()), (None, None));

        // Recovery restores the gate with the new VM size and logs once.
        std::fs::write(&mode_file, "4294967296 linux\n").unwrap();
        assert_eq!(
            probe.refresh_if_due_inner(next_due()),
            (Some(4096), Some(ContainerVmTransition::SwitchedOn(4096)))
        );
        // Steady healthy refresh does not log again.
        assert_eq!(probe.refresh_if_due_inner(next_due()), (Some(4096), None));

        // Two fast failures followed by success reset the failure counter.
        std::fs::write(&mode_file, "fail\n").unwrap();
        assert_eq!(probe.refresh_if_due(next_due()), Some(4096));
        assert_eq!(probe.refresh_if_due(next_due()), Some(4096));
        std::fs::write(&mode_file, "8589934592 linux\n").unwrap();
        assert_eq!(probe.refresh_if_due_inner(next_due()), (Some(8192), None));
        std::fs::write(&mode_file, "fail\n").unwrap();
        assert_eq!(probe.refresh_if_due(next_due()), Some(8192));
        assert_eq!(probe.refresh_if_due(next_due()), Some(8192));
    }

    #[test]
    fn linux_backstop_uses_ceiling_relative_scarcity_when_ceiling_exists() {
        // Host RAM is ample (9 GiB / 29 GiB = 31%), but ceiling is scarce (4 GiB / 24 GiB = 16.7%):
        // host PSI >= 20% must trip the backstop.
        let tight = Some(CeilingSample {
            limit_mb: 24 * 1024,
            avail_mb: 4 * 1024,
        });
        assert!(linux_mem_pressure_decision(Some(25.0), Some(0.0), 29 * 1024, 9 * 1024, tight).0);

        // Both host (31%) and ceiling (42%) have ample headroom: sibling MemoryHigh PSI stays ignored.
        let ample = Some(CeilingSample {
            limit_mb: 24 * 1024,
            avail_mb: 10 * 1024,
        });
        assert!(!linux_mem_pressure_decision(Some(92.34), Some(0.0), 29 * 1024, 9 * 1024, ample).0);

        // Host itself is scarce (5 GiB / 29 GiB = 17.2%) even though ceiling is ample (20 / 24 GiB):
        // host PSI >= 20% still trips.
        let loose = Some(CeilingSample {
            limit_mb: 24 * 1024,
            avail_mb: 20 * 1024,
        });
        assert!(linux_mem_pressure_decision(Some(25.0), Some(0.0), 29 * 1024, 5 * 1024, loose).0);
    }

    #[test]
    fn sampler_rereads_ceiling_limits_and_usage_on_every_sample() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let gib = 1024u64 * 1024 * 1024;
        let slice = "/user.slice/user-900.slice";
        let proc_cgroup =
            "0::/user.slice/user-900.slice/user@900.service/app.slice/nicely.service\n";

        write_cg(cg, slice, "memory.max", &format!("{}\n", 24 * gib));
        write_cg(cg, slice, "memory.current", &format!("{}\n", 14 * gib));
        write_cg(
            cg,
            slice,
            "memory.stat",
            &format!("inactive_file {}\nanon {}\n", 10 * gib, 4 * gib),
        );

        let (ceiling, _) = discover_mem_ceiling_from_str(proc_cgroup, cg).expect("ceiling found");
        let sampler = Sampler::new(
            Some(ceiling),
            ContainerVmProbe::disabled(),
            DaemonCgroups::Default,
        );

        // First sample: 24 GiB limit, 4 GiB non-reclaimable -> 20 GiB ceiling avail < 25 GiB host.
        let (avail, limit, _) = sampler.sample_mem(25 * 1024);
        assert_eq!((avail, limit), (20 * 1024, Some(24 * 1024)));

        // Runtime limit change to 16 GiB with 6 GiB anon -> 10 GiB avail.
        write_cg(cg, slice, "memory.max", &format!("{}\n", 16 * gib));
        write_cg(cg, slice, "memory.current", &format!("{}\n", 16 * gib));
        write_cg(
            cg,
            slice,
            "memory.stat",
            &format!("inactive_file {}\nanon {}\n", 10 * gib, 6 * gib),
        );
        let (avail, limit, _) = sampler.sample_mem(25 * 1024);
        assert_eq!((avail, limit), (10 * 1024, Some(16 * 1024)));

        // Runtime removal (`max`) falls back to host MemAvailable.
        write_cg(cg, slice, "memory.max", "max\n");
        let (avail, limit, _) = sampler.sample_mem(25 * 1024);
        assert_eq!((avail, limit), (25 * 1024, None));
    }

    #[test]
    fn docker_daemon_cgroup_prefers_rootless_then_falls_back_to_system_and_none_when_absent() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let mib = 1024u64 * 1024;

        // No daemon cgroup present -> None.
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Default, true).mem_mb,
            None
        );

        // System rootful docker.service only -> reads system memory.current.
        write_cg(
            cg,
            "system.slice/docker.service",
            "memory.current",
            &format!("{}\n", 512 * mib),
        );
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Default, true).mem_mb,
            Some(512)
        );

        // Direct user rootless docker.service takes precedence over system docker.service.
        write_cg(
            cg,
            "user.slice/user-1000.slice/user@1000.service/docker.service",
            "memory.current",
            &format!("{}\n", 320 * mib),
        );
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Default, true).mem_mb,
            Some(320)
        );

        // Rootless docker.service under app.slice takes highest precedence.
        write_cg(
            cg,
            "user.slice/user-1000.slice/user@1000.service/app.slice/docker.service",
            "memory.current",
            &format!("{}\n", 768 * mib),
        );
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Default, true).mem_mb,
            Some(768)
        );

        // Another user without rootless docker still falls back to system docker.service.
        assert_eq!(
            sample_daemon_mem(cg, 2000, &DaemonCgroups::Default, true).mem_mb,
            Some(512)
        );
    }

    #[test]
    fn rootful_twin_cpu_attribution_handles_grant_baseline_and_slice_recreation() {
        use crate::engine::types::{LeaseId, OwnerId, TaskId};

        let tmp = tempfile::tempdir().unwrap();
        let cg_root = tmp.path();
        let uid = 1000u32;
        let user = cg_root.join("user.slice/user-1000.slice/user@1000.service");

        let key = |pid| ProcKey {
            pid,
            start_time: pid as u64,
        };
        let write_stat = |dir: &Path, usec: u64| {
            std::fs::create_dir_all(dir).unwrap();
            std::fs::write(
                dir.join("cpu.stat"),
                format!("usage_usec {usec}\nuser_usec 0\nsystem_usec 0\n"),
            )
            .unwrap();
        };

        // Pre-existing root-level slice for recycled PID 202 with two stale containers before grant.
        let recycled_slice = rootful_twin_slice_dir(cg_root, 202);
        let stale_a = recycled_slice.join("docker-aaaa11111111.scope");
        let stale_b = recycled_slice.join("docker-bbbb22222222.scope");
        write_stat(&recycled_slice, 99_000_000);
        write_stat(&stale_a, 50_000_000);
        write_stat(&stale_b, 49_000_000);

        // Lease PID 204 has a root-level slice; leases must never be counted.
        let lease_slice = rootful_twin_slice_dir(cg_root, 204);
        write_stat(&lease_slice, 1_000_000);

        // User slices for tasks 201 and 202.
        write_stat(&user.join("nicely_201.slice"), 500_000);
        write_stat(&user.join("nicely_202.slice"), 500_000);

        let roots = [
            // Task 1 (PID 201): no root-level slice at grant (normal case).
            SampleRoot {
                id: OwnerId::Task(TaskId(1)),
                pgid: None,
                root_proc: Some(key(201)),
                check_scope: false,
            },
            // Task 2 (PID 202): root-level slice already exists at grant (recycled PID).
            SampleRoot {
                id: OwnerId::Task(TaskId(2)),
                pgid: None,
                root_proc: Some(key(202)),
                check_scope: false,
            },
            // Lease (PID 204): never counted.
            SampleRoot {
                id: OwnerId::Lease(LeaseId(1)),
                pgid: None,
                root_proc: Some(key(204)),
                check_scope: false,
            },
        ];

        // Server snapshots grant-time baselines before sending GRANT to the wrappers.
        let mut trackers = HashMap::new();
        trackers.insert(key(201), RootfulTwinTracker::new(cg_root, 201));
        trackers.insert(key(202), RootfulTwinTracker::new(cg_root, 202));

        // Tick 1:
        // - Task 1 starts container 1 in a fresh root-level slice (2000 ms CPU).
        // - In Task 2's pre-existing slice, stale sibling B exits (rmdir) while stale A keeps
        //   burning CPU (+10 s); neither must be credited to Task 2.
        let task1_slice = rootful_twin_slice_dir(cg_root, 201);
        write_stat(&task1_slice, 2_000_000);
        std::fs::remove_dir_all(&stale_b).unwrap();
        write_stat(&stale_a, 60_000_000);
        write_stat(&recycled_slice, 109_000_000);
        write_stat(&lease_slice, 9_000_000);

        let usage = |id, cpu_ms| RootUsage {
            id,
            cpu_ms,
            rss_kb: 0,
            slice_nonreclaimable_kb: None,
            overlaps_surviving_root: false,
            scope: None,
        };
        let empty = HashMap::new();
        let t1 = slice_cpu(&task_slice_stats(&roots, cg_root, uid, &mut trackers));
        assert_eq!(t1[&key(201)].twin_usec, Some(2_000_000));
        assert_eq!(t1[&key(202)].twin_usec, None);

        let mut per_root: Vec<RootUsage> = roots.iter().map(|r| usage(r.id, 200)).collect();
        let added1 = add_slice_cpu(&roots, &mut per_root, &empty, &t1);
        assert_eq!(per_root[0].cpu_ms, 500 + 2_000);
        assert_eq!(per_root[1].cpu_ms, 500, "stale scopes must not be credited");
        assert_eq!(per_root[2].cpu_ms, 200, "leases never get twin CPU");
        assert_eq!(added1, 300 + 2_000 + 300);

        // Tick 2:
        // - Task 1's root-level slice is removed and recreated with a new inode between two
        //   containers (counter resets to 0 and reaches 900 ms). Keep a placeholder file to
        //   guarantee the recreated directory gets a distinct inode.
        // - Task 2 starts its own container scope `docker-cccc33333333.scope` (1400 ms CPU)
        //   while stale A keeps burning CPU (+5 s). Only the new scope's 1400 ms counts.
        let inode_pin = cg_root.join("pin_old_inode");
        std::fs::rename(&task1_slice, &inode_pin).unwrap();
        write_stat(&task1_slice, 900_000);
        std::fs::remove_dir_all(&inode_pin).unwrap();

        let task2_new = recycled_slice.join("docker-cccc33333333.scope");
        write_stat(&stale_a, 65_000_000);
        write_stat(&task2_new, 1_400_000);

        let t2 = slice_cpu(&task_slice_stats(&roots, cg_root, uid, &mut trackers));
        assert_eq!(t2[&key(201)].twin_usec, Some(2_900_000));
        assert_eq!(t2[&key(202)].twin_usec, Some(1_400_000));

        let mut per_root: Vec<RootUsage> = roots.iter().map(|r| usage(r.id, 200)).collect();
        let added2 = add_slice_cpu(&roots, &mut per_root, &t1, &t2);
        assert_eq!(
            per_root[0].cpu_ms,
            200 + 900,
            "recreated slice must accumulate container 2 CPU"
        );
        assert_eq!(
            per_root[1].cpu_ms,
            200 + 1_400,
            "only the new scope in the recycled-PID slice counts"
        );
        assert_eq!(per_root[2].cpu_ms, 200);
        assert_eq!(added2, 900 + 1_400);
    }

    #[test]
    fn parse_cgroup_anon_bytes_reads_exact_anon_key_and_ignores_reclaimable_or_missing() {
        let stat = "\
anon 120315904
file 38854656
kernel 441401344
slab_reclaimable 437639560
slab_unreclaimable 1080520
inactive_anon 58310656
active_anon 62009344
anon_thp 2097152
";
        assert_eq!(parse_cgroup_anon_bytes(stat), Some(120_315_904));
        // Missing `anon` key (even when `active_anon`/`inactive_anon`/`kernel` exist) -> None, never 0.
        let no_anon =
            "file 38854656\nkernel 23183360\nactive_anon 62009344\ninactive_anon 58310656\n";
        assert_eq!(parse_cgroup_anon_bytes(no_anon), None);
        assert_eq!(parse_cgroup_anon_bytes(""), None);
        assert_eq!(parse_cgroup_anon_bytes("anon notanumber\n"), None);
        assert_eq!(parse_cgroup_anon_bytes("anon 100 extra\n"), None);
        // Genuine `anon 0` returns Some(0).
        assert_eq!(parse_cgroup_anon_bytes("anon 0\nfile 4096\n"), Some(0));
    }

    #[test]
    fn daemon_cgroup_sampling_handles_absent_files_multiple_cgroups_and_default_behaviour() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let mib = 1024u64 * 1024;

        // Absent cgroup tree -> both fields None (never 0).
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Default, true),
            DaemonMemSample {
                mem_mb: None,
                anon_mb: None,
            }
        );

        // System docker.service with memory.current only (missing memory.stat): anon stays None.
        write_cg(
            cg,
            "system.slice/docker.service",
            "memory.current",
            &format!("{}\n", 512 * mib),
        );
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Default, true),
            DaemonMemSample {
                mem_mb: Some(512),
                anon_mb: None,
            }
        );

        // Add memory.stat with reclaimable file/kernel cache; anon_mb reflects anon only,
        // and include_current=false skips memory.current while still reading anon_mb.
        write_cg(
            cg,
            "system.slice/docker.service",
            "memory.stat",
            &format!(
                "anon {}\nfile {}\nkernel {}\nslab_reclaimable {}\n",
                120 * mib,
                300 * mib,
                92 * mib,
                80 * mib
            ),
        );
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Default, false),
            DaemonMemSample {
                mem_mb: None,
                anon_mb: Some(120),
            }
        );
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Default, true),
            DaemonMemSample {
                mem_mb: Some(512),
                anon_mb: Some(120),
            }
        );

        // Default discovery checks rootless app.slice, direct rootless, then system docker.service.
        write_cg(
            cg,
            "user.slice/user-1000.slice/user@1000.service/docker.service",
            "memory.current",
            &format!("{}\n", 320 * mib),
        );
        write_cg(
            cg,
            "user.slice/user-1000.slice/user@1000.service/docker.service",
            "memory.stat",
            &format!("anon {}\nfile {}\n", 90 * mib, 230 * mib),
        );
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Default, true),
            DaemonMemSample {
                mem_mb: Some(320),
                anon_mb: Some(90),
            }
        );
        write_cg(
            cg,
            "user.slice/user-1000.slice/user@1000.service/app.slice/docker.service",
            "memory.current",
            &format!("{}\n", 768 * mib),
        );
        write_cg(
            cg,
            "user.slice/user-1000.slice/user@1000.service/app.slice/docker.service",
            "memory.stat",
            &format!("anon {}\n", 210 * mib),
        );
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Default, true),
            DaemonMemSample {
                mem_mb: Some(768),
                anon_mb: Some(210),
            }
        );
        // Different uid falls back to system docker.service.
        assert_eq!(
            sample_daemon_mem(cg, 2000, &DaemonCgroups::Default, true),
            DaemonMemSample {
                mem_mb: Some(512),
                anon_mb: Some(120),
            }
        );

        // Multiple configured cgroups: summed in bytes before >> 20, missing units skipped.
        write_cg(
            cg,
            "system.slice/containerd.service",
            "memory.current",
            &format!("{}\n", 547 * mib + 512 * 1024),
        );
        write_cg(
            cg,
            "system.slice/containerd.service",
            "memory.stat",
            &format!(
                "anon {}\nkernel {}\nslab_reclaimable {}\n",
                40 * mib + 600 * 1024,
                420 * mib,
                417 * mib
            ),
        );
        write_cg(
            cg,
            "system.slice/buildkitd.service",
            "memory.current",
            &format!("{}\n", 100 * mib + 512 * 1024),
        );
        write_cg(
            cg,
            "system.slice/buildkitd.service",
            "memory.stat",
            &format!("anon {}\n", 30 * mib + 600 * 1024),
        );
        let configured = DaemonCgroups::Configured(vec![
            DaemonCgroupEntry::exact("system.slice/docker.service"),
            DaemonCgroupEntry::exact("system.slice/containerd.service"),
            DaemonCgroupEntry::exact("system.slice/buildkitd.service"),
            DaemonCgroupEntry::exact("system.slice/missing.service"),
        ]);
        // mem: 512 MiB + 547.5 MiB + 100.5 MiB = 1160 MiB (summed in bytes before >> 20).
        // anon: 120 MiB + (40 MiB + 600 KiB) + (30 MiB + 600 KiB) = 191 MiB + 176 KiB -> 191 MiB.
        assert_eq!(
            sample_daemon_mem(cg, 1000, &configured, true),
            DaemonMemSample {
                mem_mb: Some(1160),
                anon_mb: Some(191),
            }
        );
        assert_eq!(
            sample_daemon_mem(cg, 1000, &configured, false),
            DaemonMemSample {
                mem_mb: None,
                anon_mb: Some(191),
            }
        );

        // Configured list where no cgroups exist -> None (never 0).
        let all_missing = DaemonCgroups::Configured(vec![
            DaemonCgroupEntry::exact("system.slice/absent-a.service"),
            DaemonCgroupEntry::exact("system.slice/absent-b.service"),
        ]);
        assert_eq!(
            sample_daemon_mem(cg, 1000, &all_missing, true),
            DaemonMemSample {
                mem_mb: None,
                anon_mb: None,
            }
        );

        // Explicitly empty list disables sampling even when docker.service exists.
        assert_eq!(
            sample_daemon_mem(cg, 1000, &DaemonCgroups::Configured(Vec::new()), true),
            DaemonMemSample {
                mem_mb: None,
                anon_mb: None,
            }
        );
    }

    #[test]
    fn dedupe_topmost_cgroups_drops_duplicates_and_descendants_but_keeps_sibling_prefixes() {
        let deduped = dedupe_topmost_cgroups(vec![
            PathBuf::from("user.slice/docker-abc.scope/step1"),
            PathBuf::from("user.slice/docker-abc.scope"),
            PathBuf::from("user.slice/docker-abc.scope"),
            PathBuf::from("user.slice/docker-abc.scope/step1/sub"),
            PathBuf::from("app.slice/foo"),
            PathBuf::from("app.slice/foobar"),
            PathBuf::from("app.slice/foo/child"),
        ]);
        assert_eq!(
            deduped,
            vec![
                PathBuf::from("app.slice/foo"),
                PathBuf::from("app.slice/foobar"),
                PathBuf::from("user.slice/docker-abc.scope"),
            ]
        );
    }

    #[test]
    fn daemon_cgroup_globs_dedupe_nesting_and_track_dynamic_ids_with_cache_refresh() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let mib = 1024u64 * 1024;

        let write_mem = |rel: &str, cur_mb: u64, anon_mb: u64, file_mb: u64| {
            write_cg(cg, rel, "memory.current", &format!("{}\n", cur_mb * mib));
            write_cg(
                cg,
                rel,
                "memory.stat",
                &format!("anon {}\nfile {}\n", anon_mb * mib, file_mb * mib),
            );
        };

        // Parent scope already includes its nested step child (cgroup v2 hierarchical accounting).
        let scope = "user.slice/docker-38f2acf812ee9dc1ee4aaef7ce2739327e9f6e8115c4d6d21503b11de2ffe86b.scope";
        let nested_step = format!("{scope}/vbe9jbbdcjgba454irinv5q99");
        write_mem(scope, 900, 350, 550);
        write_mem(&nested_step, 400, 250, 150);

        // Overlapping patterns: exact scope + wildcard scope + child wildcard.
        // Top-most dedupe must keep ONLY `scope` (never double-count scope or its nested step).
        let raw = vec![
            scope.to_string(),
            "user.slice/docker-*.scope".to_string(),
            "user.slice/docker-*.scope/*".to_string(),
        ];
        let (cgroups, warnings) = crate::config::validate_daemon_cgroups(Some(&raw));
        assert!(warnings.is_empty(), "{warnings:?}");

        let mut sampler = DaemonCgroupSampler::new(cgroups);
        let t0 = Instant::now();
        assert_eq!(
            sampler.sample_at(cg, 900, true, t0),
            DaemonMemSample {
                mem_mb: Some(900),
                anon_mb: Some(350),
            }
        );

        // New dynamic container scope appears before refresh interval elapses:
        // cached listing stays active (0 readdir), so new scope is not picked up until refresh.
        let scope2 = "user.slice/docker-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.scope";
        write_mem(scope2, 300, 120, 180);
        assert_eq!(
            sampler.sample_at(cg, 900, true, t0 + Duration::from_secs(1)),
            DaemonMemSample {
                mem_mb: Some(900),
                anon_mb: Some(350),
            }
        );

        // Once refresh_interval elapses, the new scope is discovered and summed.
        assert_eq!(
            sampler.sample_at(cg, 900, true, t0 + Duration::from_secs(2)),
            DaemonMemSample {
                mem_mb: Some(1200),
                anon_mb: Some(470),
            }
        );

        // First scope disappears between refreshes: vanished cgroup is skipped immediately
        // without erroring or waiting for the next directory scan.
        std::fs::remove_dir_all(cg.join(scope)).unwrap();
        assert_eq!(
            sampler.sample_at(cg, 900, true, t0 + Duration::from_secs(3)),
            DaemonMemSample {
                mem_mb: Some(300),
                anon_mb: Some(120),
            }
        );

        // Second scope also disappears: returns None (never 0) both before and after refresh.
        std::fs::remove_dir_all(cg.join(scope2)).unwrap();
        assert_eq!(
            sampler.sample_at(cg, 900, true, t0 + Duration::from_secs(3)),
            DaemonMemSample {
                mem_mb: None,
                anon_mb: None,
            }
        );
        assert_eq!(
            sampler.sample_at(cg, 900, true, t0 + Duration::from_secs(5)),
            DaemonMemSample {
                mem_mb: None,
                anon_mb: None,
            }
        );
    }

    #[test]
    fn rootless_build_host_tree_counts_daemon_steps_and_builder_while_excluding_decoys_and_task_slices()
     {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let mib = 1024u64 * 1024;
        let u900 = "user.slice/user-900.slice/user@900.service";

        let write_mem = |rel: &str, cur_mb: u64, anon_mb: u64, file_mb: u64| {
            write_cg(cg, rel, "memory.current", &format!("{}\n", cur_mb * mib));
            write_cg(
                cg,
                rel,
                "memory.stat",
                &format!("anon {}\nfile {}\n", anon_mb * mib, file_mb * mib),
            );
        };

        // Control files directly inside app.slice must never be mistaken for child cgroups.
        write_mem(&format!("{u900}/app.slice"), 20_000, 5_000, 15_000);

        // 1. Rootless docker.service filled mostly with reclaimable page cache (14.5 GiB cap).
        write_mem(
            &format!("{u900}/app.slice/docker.service"),
            14_500,
            840,
            13_660,
        );

        // 2. Embedded BuildKit RUN steps: sibling <25-char base36> directories under app.slice.
        let step1 = format!("{u900}/app.slice/ktmfuuasp4dec6c2pnywx5eip");
        let step2 = format!("{u900}/app.slice/48l6bmu18x324vcn9zqxcnso9");
        write_mem(&step1, 1_800, 1_500, 300);
        write_mem(&step2, 900, 620, 280);

        // 3. Shared buildx docker-container builder under user@900.service/user.slice/docker-*.scope
        //    with a nested RUN step (already included in the parent scope's memory.stat).
        let user_builder = format!(
            "{u900}/user.slice/docker-38f2acf812ee9dc1ee4aaef7ce2739327e9f6e8115c4d6d21503b11de2ffe86b.scope"
        );
        write_mem(&user_builder, 4_500, 909, 3_591);
        write_mem(
            &format!("{user_builder}/vbe9jbbdcjgba454irinv5q99"),
            1_000,
            800,
            200,
        );

        // Decoys that MUST NEVER be counted as daemon memory:
        // - GitHub Actions runner slice in app.slice
        write_mem(
            &format!("{u900}/app.slice/app-github\\x2drunner.slice"),
            8_000,
            2_740,
            5_260,
        );
        // - nicely.service itself in app.slice
        write_mem(&format!("{u900}/app.slice/nicely.service"), 16, 1, 15);
        // - runner cache cleanup service in app.slice
        write_mem(
            &format!("{u900}/app.slice/runner-cache-cleanup.service"),
            128,
            32,
            96,
        );
        // - legacy fallback nicely task scope in app.slice
        write_mem(
            &format!("{u900}/app.slice/nicely-4242.scope"),
            2_000,
            1_200,
            800,
        );
        // - World (b) cooperating task slice (`--cgroup-parent=nicely_4242.slice`) with build steps inside it
        write_mem(&format!("{u900}/nicely_4242.slice"), 3_000, 2_100, 900);
        write_mem(
            &format!("{u900}/nicely_4242.slice/cooperatingstep1234567890"),
            2_500,
            1_800,
            700,
        );

        // Default discovery picks ONLY rootless app.slice/docker.service (misses steps & builder).
        assert_eq!(
            sample_daemon_mem(cg, 900, &DaemonCgroups::Default, true),
            DaemonMemSample {
                mem_mb: Some(14_500),
                anon_mb: Some(840),
            }
        );

        // Recommended build-host daemon_cgroups captures docker.service + embedded steps + builder
        // scope while excluding every decoy and World (b) task slice.
        let raw = vec![
            format!("{u900}/app.slice/docker.service"),
            format!("{u900}/app.slice/+([a-z0-9])"),
            format!("{u900}/user.slice/docker-*.scope"),
            "user.slice/docker-*.scope".to_string(),
        ];
        let (cgroups, warnings) = crate::config::validate_daemon_cgroups(Some(&raw));
        assert!(warnings.is_empty(), "{warnings:?}");

        let mut sampler = DaemonCgroupSampler::new(cgroups);
        let t0 = Instant::now();
        // World (a): 840 (docker.service) + 1500 + 620 (app.slice steps) + 909 (builder scope) = 3869 MB.
        // mem_mb: 14500 + 1800 + 900 + 4500 = 21700 MB.
        // None of runner (2740), nicely.service (1), cleanup (32), nicely-4242.scope (1200),
        // or nicely_4242.slice (2100) are included!
        assert_eq!(
            sampler.sample_at(cg, 900, true, t0),
            DaemonMemSample {
                mem_mb: Some(21_700),
                anon_mb: Some(3_869),
            }
        );
        assert_eq!(
            sampler.sample_at(cg, 900, false, t0),
            DaemonMemSample {
                mem_mb: None,
                anon_mb: Some(3_869),
            }
        );

        // Also verify a builder placed outside user@900.service at top-level user.slice/docker-*.scope
        // is captured cleanly without affecting user-900.slice decoys.
        let top_builder = "user.slice/docker-ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff.scope";
        write_mem(top_builder, 600, 250, 350);
        write_mem(
            &format!("{top_builder}/zzzzzzzzzzzzzzzzzzzzzzzzz"),
            200,
            180,
            20,
        );
        assert_eq!(
            sampler.sample_at(cg, 900, false, t0 + Duration::from_secs(2)),
            DaemonMemSample {
                mem_mb: None,
                anon_mb: Some(3_869 + 250),
            }
        );

        // World (b): cooperating builds finish in app.slice (leaving only non-cooperating builder +
        // docker.service) while nicely_4242.slice grows; daemon_anon_mb drops cleanly and never
        // double-counts nicely_4242.slice.
        std::fs::remove_dir_all(cg.join(&step1)).unwrap();
        std::fs::remove_dir_all(cg.join(&step2)).unwrap();
        write_mem(&format!("{u900}/nicely_4242.slice"), 6_000, 4_500, 1_500);
        assert_eq!(
            sampler.sample_at(cg, 900, false, t0 + Duration::from_secs(4)),
            DaemonMemSample {
                mem_mb: None,
                anon_mb: Some(840 + 909 + 250),
            }
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_real_docker_service_cgroup_read_only_integration_check() {
        let docker_dir = Path::new("/sys/fs/cgroup/system.slice/docker.service");
        let Ok(stat_raw) = std::fs::read_to_string(docker_dir.join("memory.stat")) else {
            return; // Host does not expose system docker.service cgroup v2.
        };
        let Ok(cur_raw) = std::fs::read_to_string(docker_dir.join("memory.current")) else {
            return;
        };
        let direct_anon_mb =
            parse_cgroup_anon_bytes(&stat_raw).expect("docker memory.stat anon") >> 20;
        let direct_cur_mb = cur_raw
            .trim()
            .parse::<u64>()
            .expect("docker memory.current")
            >> 20;

        let configured = DaemonCgroups::Configured(vec![DaemonCgroupEntry::exact(
            "system.slice/docker.service",
        )]);
        let sampled = sample_daemon_mem(Path::new("/sys/fs/cgroup"), 0, &configured, true);
        let anon_mb = sampled
            .anon_mb
            .expect("anon_mb must be Some for live docker.service");
        let mem_mb = sampled
            .mem_mb
            .expect("mem_mb must be Some for live docker.service");
        // Live daemon memory can shift slightly between two sequential reads; bound drift tightly.
        assert!(
            anon_mb.abs_diff(direct_anon_mb) <= 32,
            "sampled anon_mb={anon_mb} diverged from direct read {direct_anon_mb}"
        );
        assert!(
            mem_mb.abs_diff(direct_cur_mb) <= 64,
            "sampled mem_mb={mem_mb} diverged from direct read {direct_cur_mb}"
        );
        // Non-reclaimable anon must not exceed total memory.current (allowing minor live drift).
        assert!(
            anon_mb <= mem_mb + 16,
            "anon_mb={anon_mb} unexpectedly exceeded mem_mb={mem_mb}"
        );

        // include_current=false must still read anon_mb while leaving mem_mb absent.
        let anon_only = sample_daemon_mem(Path::new("/sys/fs/cgroup"), 0, &configured, false);
        assert_eq!(anon_only.mem_mb, None);
        assert!(anon_only.anon_mb.is_some());
    }

    #[test]
    fn parse_cgroup_nonreclaimable_bytes_includes_anon_shmem_unreclaimable_kernel_and_excludes_cache()
     {
        let mib = 1024u64 * 1024;
        let make_stat = |anon_mb: u64,
                         file_mb: u64,
                         shmem_mb: u64,
                         slab_recl_mb: u64,
                         slab_unrecl_mb: u64,
                         pagetables_mb: u64,
                         sock_mb: u64| {
            // `kernel` holds the 16 MiB zswap pool; `sock` sits outside it.
            let kernel_mb = slab_recl_mb + slab_unrecl_mb + pagetables_mb + 2 + 16;
            format!(
                "anon {}\nfile {}\nkernel {}\nkernel_stack {}\npagetables {}\n\
                 percpu 0\nsock {}\nvmalloc 0\nshmem {}\nzswap {}\n\
                 file_mapped {}\nfile_dirty {}\ninactive_anon {}\nactive_anon {}\n\
                 inactive_file {}\nactive_file {}\nunevictable {}\n\
                 slab_reclaimable {}\nslab_unreclaimable {}\nslab {}\nanon_thp {}\n",
                anon_mb * mib,
                (file_mb + shmem_mb) * mib,
                kernel_mb * mib,
                2 * mib,
                pagetables_mb * mib,
                sock_mb * mib,
                shmem_mb * mib,
                16 * mib,
                (file_mb / 2) * mib,
                (file_mb / 4) * mib,
                (anon_mb / 2) * mib,
                (anon_mb / 2) * mib,
                (file_mb / 2) * mib,
                (file_mb / 2) * mib,
                anon_mb * mib, // overlapping mlocked anon must not double-count
                slab_recl_mb * mib,
                slab_unrecl_mb * mib,
                (slab_recl_mb + slab_unrecl_mb) * mib,
                (anon_mb / 2) * mib,
            )
        };

        let base = parse_cgroup_nonreclaimable_bytes(&make_stat(100, 50, 10, 40, 8, 4, 0)).unwrap();
        // anon + shmem + (kernel - slab_reclaimable), with zswap counted once, inside `kernel`.
        assert_eq!(base, (100 + 10 + 8 + 4 + 2 + 16) * mib);
        // Adding 400 MiB of reclaimable page cache or 200 MiB of slab_reclaimable does not move it.
        let with_file_cache =
            parse_cgroup_nonreclaimable_bytes(&make_stat(100, 450, 10, 40, 8, 4, 0)).unwrap();
        let with_recl_slab =
            parse_cgroup_nonreclaimable_bytes(&make_stat(100, 50, 10, 240, 8, 4, 0)).unwrap();
        assert_eq!(with_file_cache, base);
        assert_eq!(with_recl_slab, base);

        // Increasing anon, shmem, unreclaimable kernel, or sock increases it by that exact delta.
        let more_anon =
            parse_cgroup_nonreclaimable_bytes(&make_stat(164, 50, 10, 40, 8, 4, 0)).unwrap();
        let more_shmem =
            parse_cgroup_nonreclaimable_bytes(&make_stat(100, 50, 42, 40, 8, 4, 0)).unwrap();
        let more_unrecl_slab =
            parse_cgroup_nonreclaimable_bytes(&make_stat(100, 50, 10, 40, 20, 4, 0)).unwrap();
        let more_sock =
            parse_cgroup_nonreclaimable_bytes(&make_stat(100, 50, 10, 40, 8, 4, 16)).unwrap();
        assert_eq!(more_anon - base, 64 * mib);
        assert_eq!(more_shmem - base, 32 * mib);
        assert_eq!(more_unrecl_slab - base, 12 * mib);
        assert_eq!(more_sock - base, 16 * mib);

        // Pre-5.18 fallback (no `kernel` aggregate line) sums explicit unreclaimable kernel fields
        // and still ignores `file` and `slab_reclaimable`.
        let legacy_a = format!(
            "anon {}\nfile {}\nshmem {}\nslab_reclaimable {}\nslab_unreclaimable {}\n\
             kernel_stack {}\npagetables {}\nsec_pagetables {}\npercpu {}\nsock {}\nvmalloc {}\n",
            80 * mib,
            200 * mib,
            12 * mib,
            300 * mib,
            6 * mib,
            2 * mib,
            3 * mib,
            mib,
            mib,
            mib,
            2 * mib
        );
        let legacy_b = legacy_a
            .replace(
                &format!("file {}", 200 * mib),
                &format!("file {}", 900 * mib),
            )
            .replace(
                &format!("slab_reclaimable {}", 300 * mib),
                &format!("slab_reclaimable {}", 800 * mib),
            );
        let legacy_val = parse_cgroup_nonreclaimable_bytes(&legacy_a).unwrap();
        assert_eq!(
            parse_cgroup_nonreclaimable_bytes(&legacy_b),
            Some(legacy_val)
        );
        assert!(legacy_val > (80 + 12) * mib);
        assert!(legacy_val < 200 * mib);

        // Missing or invalid `anon` returns None (never Some(0)); genuine `anon 0` returns Some(0).
        assert_eq!(parse_cgroup_nonreclaimable_bytes(""), None);
        assert_eq!(parse_cgroup_nonreclaimable_bytes("file 4096000\n"), None);
        assert_eq!(parse_cgroup_nonreclaimable_bytes("anon bad\n"), None);
        assert_eq!(parse_cgroup_nonreclaimable_bytes("anon 100 extra\n"), None);
        assert_eq!(
            parse_cgroup_nonreclaimable_bytes("anon 0\nfile 999999999\n"),
            Some(0)
        );
    }

    #[test]
    fn task_slice_stats_reads_user_slice_rootful_twin_scope_fallback_and_skips_unavailable() {
        use crate::engine::types::{LeaseId, OwnerId, TaskId};

        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path();
        let uid = 1000;
        let mib = 1024u64 * 1024;
        let key = |pid| ProcKey { pid, start_time: 1 };

        // Task 1: user slice + rootful-twin container slice.
        let t1_own = task_slice_dir(cg, uid, 301);
        std::fs::create_dir_all(&t1_own).unwrap();
        std::fs::write(
            t1_own.join("memory.stat"),
            format!("anon {}\nfile {}\n", 60 * mib, 500 * mib),
        )
        .unwrap();

        // Task 2: slice directory exists WITHOUT memory.stat (no memory controller delegation).
        let t2_own = task_slice_dir(cg, uid, 302);
        std::fs::create_dir_all(&t2_own).unwrap();
        std::fs::write(t2_own.join("cpu.stat"), "usage_usec 1000\n").unwrap();

        // Task 3: no slice dir, only app.slice/nicely-<pid>.scope fallback (missing busctl).
        let t3_scope = task_slice_dir(cg, uid, 303)
            .with_file_name("app.slice")
            .join("nicely-303.scope");
        std::fs::create_dir_all(&t3_scope).unwrap();
        std::fs::write(
            t3_scope.join("memory.stat"),
            format!("anon {}\nshmem {}\nfile {}\n", 25 * mib, 5 * mib, 400 * mib),
        )
        .unwrap();

        // Task 4: unsliced (NICELY_CGROUP=0) -> no cgroup directory at all.

        // Task 5: recycled PID with a pre-existing rootful twin containing a stale scope.
        let t5_own = task_slice_dir(cg, uid, 305);
        std::fs::create_dir_all(&t5_own).unwrap();
        std::fs::write(t5_own.join("memory.stat"), format!("anon {}\n", 20 * mib)).unwrap();
        let t5_twin = rootful_twin_slice_dir(cg, 305);
        let stale_scope = t5_twin.join("docker-aaaa11111111.scope");
        std::fs::create_dir_all(&stale_scope).unwrap();
        std::fs::write(
            stale_scope.join("memory.stat"),
            format!("anon {}\n", 900 * mib),
        )
        .unwrap();

        // Register trackers before task 1's rootful twin appears and while task 5's stale scope exists.
        let mut trackers = HashMap::new();
        trackers.insert(key(301), RootfulTwinTracker::new(cg, 301));
        trackers.insert(key(305), RootfulTwinTracker::new(cg, 305));

        // Now task 1 starts a rootful container in its twin slice, and task 5 starts a new scope.
        let t1_twin = rootful_twin_slice_dir(cg, 301);
        std::fs::create_dir_all(&t1_twin).unwrap();
        std::fs::write(
            t1_twin.join("memory.stat"),
            format!("anon {}\nfile {}\n", 90 * mib, 600 * mib),
        )
        .unwrap();
        let t5_new_scope = t5_twin.join("docker-bbbb22222222.scope");
        std::fs::create_dir_all(&t5_new_scope).unwrap();
        std::fs::write(
            t5_new_scope.join("memory.stat"),
            format!("anon {}\n", 35 * mib),
        )
        .unwrap();

        let roots = vec![
            SampleRoot {
                id: OwnerId::Task(TaskId(1)),
                pgid: None,
                root_proc: Some(key(301)),
                check_scope: false,
            },
            SampleRoot {
                id: OwnerId::Task(TaskId(2)),
                pgid: None,
                root_proc: Some(key(302)),
                check_scope: false,
            },
            SampleRoot {
                id: OwnerId::Task(TaskId(3)),
                pgid: None,
                root_proc: Some(key(303)),
                check_scope: false,
            },
            SampleRoot {
                id: OwnerId::Task(TaskId(4)),
                pgid: None,
                root_proc: Some(key(304)),
                check_scope: false,
            },
            SampleRoot {
                id: OwnerId::Task(TaskId(5)),
                pgid: None,
                root_proc: Some(key(305)),
                check_scope: false,
            },
            SampleRoot {
                id: OwnerId::Lease(LeaseId(1)),
                pgid: None,
                root_proc: Some(key(301)),
                check_scope: false,
            },
        ];

        let stats = task_slice_stats(&roots, cg, uid, &mut trackers);
        assert_eq!(stats[&key(301)].nonreclaimable_bytes, Some(150 * mib));
        assert_eq!(
            stats[&key(302)].nonreclaimable_bytes,
            None,
            "slice without memory.stat must report None, never Some(0)"
        );
        assert_eq!(stats[&key(303)].nonreclaimable_bytes, Some(30 * mib));
        assert!(
            !stats.contains_key(&key(304)),
            "unsliced task must be absent"
        );
        assert_eq!(
            stats[&key(305)].nonreclaimable_bytes,
            Some(55 * mib),
            "stale container scope on recycled PID must be excluded"
        );
    }
}
