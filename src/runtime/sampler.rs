//! Thin OS sampler handler (ADR 0001 §5).
//! Computes self-contained `[t_start, t_end]` machine intervals using `ProcKey { pid, start_time }`
//! counters, multi-generation `(own + reaped)` subtree reconciliation, disjoint `ours_mc` and
//! `yielding_mc`, and `run_liveness`. Also resolves `ProcKey` peer/ancestry observations for `REQ`.
use std::collections::{HashMap, HashSet};
use std::os::unix::net::UnixStream;
use std::time::Instant;

use crate::engine::types::{ProcKey, RunId};
use crate::engine::wire::{MachineSample, RootUsage, SampleRoot};
use crate::machine;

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
}

struct PrevSnapshot {
    at: Instant,
    busy: f64,
    table: HashMap<ProcKey, ProcEntry>,
    yielding: crate::Yields,
}

impl Sampler {
    pub fn new() -> Self {
        Self { prev: None }
    }

    pub fn sample(&mut self, roots: &[SampleRoot], run_pids: &[RunId]) -> MachineSample {
        let now = Instant::now();
        let run_liveness: Vec<(RunId, bool)> = run_pids
            .iter()
            .map(|rid| (rid.clone(), !pid_gone(&rid.0)))
            .collect();

        let cur_busy = crate::machine_busy();
        let cur_table = full_proc_table();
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
                        overlaps_surviving_root: false,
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
                let ours_cores = (ours_cpu_s / dt_s).max(0.0);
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
                        overlaps_surviving_root: overlaps,
                    });
                }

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
        });

        let (_, mem_avail_mb) = crate::mem_mb();
        let mem_pressure = os_mem_pressure();
        let (load1, pressure_label) = os_load_and_pressure();
        let psi_cpu_pct = crate::psi_some10();

        MachineSample {
            dt_ms,
            busy_mc,
            ours_mc,
            yielding_mc,
            per_root,
            mem_avail_mb,
            mem_pressure,
            pressure_label,
            load1,
            psi_cpu_pct,
            run_liveness,
        }
    }
}

fn pid_gone(group: &str) -> bool {
    group.parse::<i32>().is_ok_and(|p| {
        p > 0
            && unsafe { libc::kill(p, 0) } != 0
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    })
}

fn os_mem_pressure() -> bool {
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

fn os_load_and_pressure() -> (f64, String) {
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
