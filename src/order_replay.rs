//! Within-run order replay study (docs/research/order-replay-2026-12.md).
//!
//! Closed-loop replay of build-host `events-*.jsonl`: recorded arrivals and durations, but grant
//! times come from the engine, so a different queue order moves every later start and finish.
//! Ported from the stand-in what-if harness (`standin_whatif.rs`, Replayed-CF model) onto main's
//! engine. Run with:
//!
//! ```sh
//! ORDER_REPLAY_DATA=/path/to/data cargo test --release order_replay -- --ignored --nocapture
//! ```
//!
//! `ORDER_REPLAY_DATA` holds `events-b0{1,2}.jsonl`, `steps-b0{1,2}.tsv` and
//! `variant-d-declarations.txt`.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufRead, BufReader};
use std::path::Path;

use serde_json::Value;

use crate::engine::EngineState;
use crate::engine::effect::{Effect, EventRecord};
use crate::engine::schedule::{NO_RESERVATION_HOLDS, WITHIN_RUN_ORDER, WithinRunOrder};
use crate::engine::types::{ConnId, EngineConfig, OpId, OwnerId, PriorityClass, SchedMode};
use crate::engine::wire::{
    ClientFrame, MachineSample, RootUsage, ServerFrame, WantFrame, WireKind, WirePacket,
};
use crate::pool::{ChargeRule, Want};

/// b01 burst: 2026-12-10T19:40:00Z .. 19:55:00Z (the window every earlier burst replay used).
const BURST: (u64, u64) = (1_796_931_600_000, 1_796_932_500_000);
/// Config the hosts ran when the raise was proposed; only instances on it get the raise.
const TODAY_BUDGET_MB: usize = 18_432;
const TODAY_CEILING_MB: usize = 24_576;
/// network-config #199 raise (latest value in the build-server-analysis memraise notes).
const RAISE_BUDGET_MB: usize = 23_338;
const RAISE_CEILING_MB: usize = 26_154;

struct Task {
    arrival_mono_ms: u64,
    arrival_wall_ms: u64,
    want: WantFrame,
    ran: bool,
    dur_ms: u64,
    wait_ms: u64,
    exit_rc: i32,
    peak_mb: u64,
    cpu_ms: u64,
}

struct Sample {
    mono_ms: u64,
    wall_ms: u64,
    outside_mc: u64,
    yielding_mc: u64,
    mem_avail_mb: usize,
    mem_ceiling_mb: Option<usize>,
    mem_pressure: bool,
    pressure_label: String,
    load1: f64,
    psi_cpu_pct: Option<f64>,
    recorded_rss_mb: u64,
}

struct Instance {
    start_wall_ms: u64,
    config: EngineConfig,
    tasks: Vec<Task>,
    samples: Vec<Sample>,
}

/// `key  --cpus N --mem SIZE` lines; returns key -> (cpus, mem MB).
fn load_declarations(path: &Path) -> HashMap<String, (usize, usize)> {
    let text = std::fs::read_to_string(path).unwrap();
    let mut out = HashMap::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let f: Vec<&str> = line.split_whitespace().collect();
        assert!(
            f.len() == 5 && f[1] == "--cpus" && f[3] == "--mem",
            "bad line {line}"
        );
        let mem = f[4];
        let mb = if let Some(g) = mem.strip_suffix('G') {
            (g.parse::<f64>().unwrap() * 1024.0).round() as usize
        } else {
            mem.strip_suffix('M').unwrap().parse().unwrap()
        };
        out.insert(f[0].to_string(), (f[2].parse().unwrap(), mb));
    }
    // Coordinator ruling 2026-12-14: these two are 768M, not the file's 512M.
    for k in ["prototype-runner:build-prod", "screen-mirror:build-prod"] {
        assert_eq!(
            out.get(k).map(|r| r.1),
            Some(512),
            "{k} correction no longer applies"
        );
        out.get_mut(k).unwrap().1 = 768;
    }
    out
}

fn u(v: &Value, k: &str) -> Option<u64> {
    v.get(k).and_then(Value::as_u64)
}

fn load_events(path: &Path, decl: &HashMap<String, (usize, usize)>) -> Vec<Instance> {
    let reader = BufReader::new(std::fs::File::open(path).unwrap());
    let mut insts: Vec<Instance> = Vec::new();
    let mut raw: Vec<Vec<(u64, Sample)>> = Vec::new();
    for line in reader.lines() {
        let Ok(v) = serde_json::from_str::<Value>(&line.unwrap()) else {
            continue;
        };
        match v.get("kind").and_then(Value::as_str) {
            Some("server_start") => {
                let mut cfg = EngineConfig::new(
                    u(&v, "cpus_nominal").unwrap_or(32) as usize,
                    u(&v, "mem_budget_mb").unwrap_or(TODAY_BUDGET_MB as u64) as usize,
                );
                cfg.sched = match v.get("sched").and_then(Value::as_str) {
                    Some("fifo") => SchedMode::Fifo,
                    Some("easy") => SchedMode::Easy,
                    _ => SchedMode::Group,
                };
                cfg.charge_rule = match v.get("charge_rule").and_then(Value::as_str) {
                    Some("v0_whole") => ChargeRule::V0Whole,
                    _ => ChargeRule::V1Peak,
                };
                // #146 default; every recorded instance already ran group + feedback.
                cfg.feedback = v.get("feedback").and_then(Value::as_bool).unwrap_or(true);
                if let Some(x) = u(&v, "reserve") {
                    cfg.reserve = x as usize;
                }
                cfg.mem_phys_mb = u(&v, "mem_phys_mb").map(|x| x as usize);
                cfg.mem_ceiling_cgroup = v
                    .get("mem_ceiling_cgroup")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                cfg.mem_ceiling_mb = u(&v, "mem_ceiling_mb").map(|x| x as usize);
                if let Some(x) = u(&v, "governed_share_floor") {
                    cfg.governed_share_floor = x as usize;
                }
                insts.push(Instance {
                    start_wall_ms: u(&v, "t").unwrap(),
                    config: cfg,
                    tasks: Vec::new(),
                    samples: Vec::new(),
                });
                raw.push(Vec::new());
            }
            Some("sample") => {
                let Some(inst) = insts.last() else { continue };
                let f = |k: &str| v.get(k).and_then(Value::as_f64).unwrap_or(0.0);
                let mc = |x: f64| (x * 1000.0).round().max(0.0) as u64;
                let wall = u(&v, "t").unwrap();
                let outside = v
                    .get("cores_outside")
                    .and_then(Value::as_f64)
                    .unwrap_or_else(|| (f("cores_busy") - f("cores_ours")).max(0.0));
                raw.last_mut().unwrap().push((
                    wall,
                    Sample {
                        mono_ms: 0,
                        wall_ms: wall,
                        outside_mc: mc(outside),
                        yielding_mc: mc(f("cores_yielding")),
                        mem_avail_mb: u(&v, "mem_avail_mb").unwrap_or(0) as usize,
                        mem_ceiling_mb: inst.config.mem_ceiling_mb,
                        mem_pressure: v
                            .get("mem_backstop")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        pressure_label: v
                            .get("pressure")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        load1: f("load1"),
                        psi_cpu_pct: v.get("psi_cpu_pct").and_then(Value::as_f64),
                        recorded_rss_mb: 0,
                    },
                ));
            }
            Some("task") => {
                let Some(inst) = insts.last_mut() else {
                    continue;
                };
                if v.get("parent").and_then(Value::as_str).is_some() {
                    continue;
                }
                let Some(arrival_wall_ms) = u(&v, "arrival_ms") else {
                    continue;
                };
                let s = |k: &str| v.get(k).and_then(Value::as_str).unwrap_or("").to_string();
                let dw = v.get("decision").and_then(|d| d.get("want"));
                let dwu = |k: &str, alt: &str, d: u64| {
                    dw.and_then(|w| w.get(k))
                        .or_else(|| v.get(alt))
                        .and_then(Value::as_u64)
                        .unwrap_or(d) as usize
                };
                let cpu_min = dwu("cpu_min", "cpus_min", 1).max(1);
                let model = v
                    .get("model")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|t| {
                                let t = t.as_array()?;
                                Some((t[0].as_u64()?, t[1].as_u64()?, t[2].as_f64()?))
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let task = s("task");
                let mut want = WantFrame {
                    want: Want {
                        cpu_min,
                        cpu_max: dwu("cpu_max", "cpus_max", cpu_min as u64).max(cpu_min),
                        mem_per_worker: dwu("mem_per_worker", "mem_per_worker_mb", 0),
                        mem_fixed: dwu("mem_fixed", "mem_fixed_mb", 0),
                        mem_cap: dw
                            .and_then(|w| w.get("mem_cap"))
                            .and_then(Value::as_u64)
                            .map(|x| x as usize),
                    },
                    class: PriorityClass::parse(&s("class")).unwrap_or(PriorityClass::Background),
                    est_ms: u(&v, "est_ms").unwrap_or(0),
                    group: s("group"),
                    task: task.clone(),
                    run: s("run"),
                    thread: v.get("thread").and_then(Value::as_str).map(str::to_string),
                    task_id: None,
                    pid: None,
                    enforce: v.get("enforce").and_then(Value::as_str).map(str::to_string),
                    hist_mb: u(&v, "est_mem_mb").map(|x| x as usize),
                    hist_cores: None,
                    hist_cap: v
                        .get("decision")
                        .and_then(|d| d.get("hist_cap"))
                        .and_then(Value::as_f64),
                    hist_peak_mc: u(&v, "hist_peak_mc"),
                    model,
                    wait_updates: false,
                    container_mem_mb: 0,
                    container_mem_per_worker_mb: 0,
                    unmeasured: false,
                    arrived_ms: None,
                };
                // Variant d stand-ins: bk_sust width, step-ladder memory, BuildKit CPU unmeasured.
                if let Some(&(cpus, mem)) = decl.get(&task) {
                    want.want.cpu_min = cpus;
                    want.want.cpu_max = cpus;
                    want.want.mem_fixed = mem;
                    want.want.mem_per_worker = 0;
                    want.hist_mb = Some(mem);
                    want.unmeasured = true;
                }
                inst.tasks.push(Task {
                    arrival_mono_ms: arrival_wall_ms.saturating_sub(inst.start_wall_ms),
                    arrival_wall_ms,
                    want,
                    ran: v.get("ran").and_then(Value::as_bool).unwrap_or(false),
                    dur_ms: u(&v, "duration_ms").unwrap_or(0).max(1),
                    wait_ms: u(&v, "wait_ms").unwrap_or(0),
                    exit_rc: v.get("exit").and_then(Value::as_i64).unwrap_or(0) as i32,
                    peak_mb: u(&v, "peak_mb").unwrap_or(0),
                    cpu_ms: u(&v, "cpu_ms").unwrap_or(0),
                });
            }
            _ => {}
        }
    }
    for (inst, mut rs) in insts.iter_mut().zip(raw) {
        inst.tasks.sort_by_key(|t| t.arrival_mono_ms);
        rs.sort_by_key(|r| r.0);
        if let Some((_, s)) = rs.first() {
            inst.config.initial_mem_avail_mb = s.mem_avail_mb;
        }
        // Upsample ~10 s samples to 1 s ticks so Ctl's dwell/EMA run at their real time constants.
        for i in 0..rs.len() {
            let next = rs.get(i + 1).map_or(rs[i].0 + 10_000, |n| n.0);
            let steps = (next.saturating_sub(rs[i].0).clamp(1_000, 15_000) / 1_000).max(1);
            for k in 0..steps {
                let s = &rs[i].1;
                let wall = s.wall_ms + k * 1_000;
                inst.samples.push(Sample {
                    mono_ms: wall.saturating_sub(inst.start_wall_ms),
                    wall_ms: wall,
                    pressure_label: s.pressure_label.clone(),
                    ..*s
                });
            }
        }
        // Recorded RSS of what really ran at each tick, so replay moves avail by the difference.
        let mut evs: Vec<(u64, i64)> = Vec::new();
        for t in inst.tasks.iter().filter(|t| t.ran) {
            let st = t.arrival_mono_ms + t.wait_ms;
            evs.push((st, t.peak_mb as i64));
            evs.push((st + t.dur_ms, -(t.peak_mb as i64)));
        }
        evs.sort_unstable();
        let (mut ei, mut cur) = (0, 0i64);
        for s in &mut inst.samples {
            while ei < evs.len() && evs[ei].0 <= s.mono_ms {
                cur += evs[ei].1;
                ei += 1;
            }
            s.recorded_rss_mb = cur.max(0) as u64;
        }
    }
    insts.retain(|i| !i.tasks.is_empty() || !i.samples.is_empty());
    insts
}

/// Host MemAvailable (MB) by wall ms from the 5 s stepwatch `host` rows.
fn load_host_avail(path: &Path) -> Vec<(u64, usize)> {
    let mut out: Vec<(u64, usize)> = std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            (f.len() >= 3 && f[1] == "host").then(|| {
                (
                    parse_iso_z_ms(f[0]),
                    (f[2].parse::<u64>().unwrap() >> 20) as usize,
                )
            })
        })
        .collect();
    out.sort_unstable();
    out
}

/// "YYYY-MM-DDTHH:MM:SSZ" -> unix ms.
fn parse_iso_z_ms(s: &str) -> u64 {
    let n = |a: usize, b: usize| s[a..b].parse::<i64>().unwrap();
    let (y, mo, d) = (n(0, 4), n(5, 7), n(8, 10));
    let (y2, m2) = if mo <= 2 {
        (y - 1, mo + 9)
    } else {
        (y, mo - 3)
    };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + (153 * m2 + 2) / 5 + d - 1;
    let days = era * 146_097 + doe - 719_468;
    ((days * 86_400 + n(11, 13) * 3600 + n(14, 16) * 60 + n(17, 19)) * 1000) as u64
}

/// The #199 raise on instances recorded at today's budget/ceiling. Recorded `mem_avail_mb` is
/// `min(host MemAvailable, ceiling - non-reclaimable)`, so the raise lifts it by
/// `min(raise, host_avail - recorded)`; with no stepwatch row within 6 s it lifts by the full raise.
fn apply_raise(insts: &mut [Instance], host_avail: &[(u64, usize)]) -> usize {
    let raise = RAISE_CEILING_MB - TODAY_CEILING_MB;
    let mut moved = 0;
    for inst in insts.iter_mut().filter(|i| {
        i.config.mem_budget_mb == TODAY_BUDGET_MB
            && i.config.mem_ceiling_mb == Some(TODAY_CEILING_MB)
    }) {
        inst.config.mem_budget_mb = RAISE_BUDGET_MB;
        inst.config.mem_ceiling_mb = Some(RAISE_CEILING_MB);
        let mut first = None;
        for s in &mut inst.samples {
            let i = host_avail.partition_point(|&(t, _)| t < s.wall_ms);
            let near = [i.wrapping_sub(1), i]
                .into_iter()
                .filter_map(|j| host_avail.get(j))
                .min_by_key(|&&(t, _)| t.abs_diff(s.wall_ms))
                .filter(|&&(t, _)| t.abs_diff(s.wall_ms) <= 6_000);
            let lift = near.map_or(raise, |&(_, h)| h.saturating_sub(s.mem_avail_mb).min(raise));
            first.get_or_insert(lift);
            s.mem_avail_mb += lift;
            s.mem_ceiling_mb = Some(RAISE_CEILING_MB);
            moved += 1;
        }
        inst.config.initial_mem_avail_mb += first.unwrap_or(0);
    }
    moved
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Ev {
    Done(usize),
    Arrive(usize),
    Cancel(usize),
    Tick(usize),
}

#[derive(Default)]
struct Cell {
    wait_ms: u64,
    wait_by: BTreeMap<String, u64>,
    backfills: BTreeMap<String, usize>,
    tasks: usize,
    /// run -> (first arrival wall ms, last completion wall ms)
    runs: BTreeMap<String, (u64, u64)>,
    pool_shrinks: usize,
    max_booked_cpus: usize,
    /// Peak sum of live `charge_mc` (what the pool conserves), in millicores.
    max_charge_mc: u64,
    invariant_violations: usize,
    first_violation: Option<String>,
    effects_hash: u64,
    /// Whole-log count of walks that held every task behind a head with no reservation, the only
    /// place (c) differs from today.
    no_reservation_holds: u64,
}

fn in_burst(wall: u64) -> bool {
    (BURST.0..BURST.1).contains(&wall)
}

/// Replays every instance closed-loop; returns `[burst, whole]`.
fn simulate(insts: &[Instance], host_total_mb: usize, order: WithinRunOrder) -> [Cell; 2] {
    WITHIN_RUN_ORDER.with(|c| c.set(order));
    NO_RESERVATION_HOLDS.with(|n| n.set(0));
    let mut cells = [Cell::default(), Cell::default()];
    let mut hasher = DefaultHasher::new();
    for (ii, inst) in insts.iter().enumerate() {
        let mut state = EngineState::new(inst.config.clone(), inst.start_wall_ms);
        let mut heap: BinaryHeap<Reverse<(u64, u8, Ev)>> = BinaryHeap::new();
        for (i, t) in inst.tasks.iter().enumerate() {
            heap.push(Reverse((t.arrival_mono_ms, 1, Ev::Arrive(i))));
        }
        for (i, s) in inst.samples.iter().enumerate() {
            heap.push(Reverse((s.mono_ms, 3, Ev::Tick(i))));
        }
        let (mut seq, mut batch_id) = (1u64, 1u64);
        let mut granted: HashMap<usize, (u64, usize)> = HashMap::new();
        let mut finished: HashMap<usize, ()> = HashMap::new();
        let mut sample_op: Option<OpId> = None;
        let mut booked = 0usize;
        // Run ids are instance-scoped: a group id reused after a restart is another run.
        let run_of = |ti: usize| format!("{ii}/{}", inst.tasks[ti].want.group);

        while let Some(Reverse((mono, _, ev))) = heap.pop() {
            let wall = inst.start_wall_ms + mono;
            let conn = |ti: usize| ConnId(ti as u64 + 1);
            let pkt = |seq: &mut u64, b: u64, wall_ms: u64, kind: WireKind| {
                *seq += 1;
                WirePacket {
                    seq: *seq - 1,
                    batch_id: b,
                    mono_ms: mono,
                    wall_ms,
                    kind,
                }
            };
            let b = batch_id;
            batch_id += 1;
            let mut finished_now = None;
            let batch: Vec<WirePacket> = match ev {
                Ev::Arrive(ti) => {
                    let t = &inst.tasks[ti];
                    let w = t.arrival_wall_ms;
                    for (ci, c) in cells.iter_mut().enumerate() {
                        if ci == 1 || in_burst(w) {
                            let r = c.runs.entry(run_of(ti)).or_insert((w, w));
                            r.0 = r.0.min(w);
                        }
                    }
                    if !t.ran {
                        heap.push(Reverse((mono + t.wait_ms, 2, Ev::Cancel(ti))));
                    }
                    vec![
                        pkt(
                            &mut seq,
                            b,
                            w,
                            WireKind::ConnOpened {
                                conn: conn(ti),
                                peer: None,
                            },
                        ),
                        pkt(
                            &mut seq,
                            b,
                            w,
                            WireKind::Frame {
                                conn: conn(ti),
                                frame: ClientFrame::Want(Box::new(t.want.clone())),
                            },
                        ),
                    ]
                }
                Ev::Done(ti) => {
                    if finished.insert(ti, ()).is_some() {
                        continue;
                    }
                    let t = &inst.tasks[ti];
                    booked -= granted[&ti].1;
                    finished_now = Some(ti);
                    let mut v = Vec::new();
                    if t.cpu_ms > 0 {
                        v.push(pkt(
                            &mut seq,
                            b,
                            wall,
                            WireKind::Frame {
                                conn: conn(ti),
                                frame: ClientFrame::Cpu { ms: t.cpu_ms },
                            },
                        ));
                    }
                    v.push(pkt(
                        &mut seq,
                        b,
                        wall,
                        WireKind::Frame {
                            conn: conn(ti),
                            frame: ClientFrame::Exit {
                                rc: t.exit_rc,
                                peak_mb: t.peak_mb,
                            },
                        },
                    ));
                    v.push(pkt(
                        &mut seq,
                        b,
                        wall,
                        WireKind::ConnClosed { conn: conn(ti) },
                    ));
                    v
                }
                Ev::Cancel(ti) => {
                    if granted.contains_key(&ti) || finished.insert(ti, ()).is_some() {
                        continue;
                    }
                    finished_now = Some(ti);
                    vec![pkt(
                        &mut seq,
                        b,
                        wall,
                        WireKind::ConnClosed { conn: conn(ti) },
                    )]
                }
                Ev::Tick(si) => {
                    let s = &inst.samples[si];
                    if sample_op.is_none() {
                        let tick = pkt(&mut seq, b, s.wall_ms, WireKind::Tick);
                        let effs = crate::engine::step_batch(&mut state, &[tick]);
                        absorb(
                            &effs,
                            mono,
                            inst,
                            &mut granted,
                            &mut booked,
                            &mut sample_op,
                            &mut heap,
                            &mut cells,
                            &mut hasher,
                            &mut state,
                        );
                    }
                    let Some(op) = sample_op.take() else { continue };
                    let (mut ours_ms, mut rss_kb) = (0u64, 0u64);
                    let mut per_root = Vec::new();
                    for (&tid, ts) in &state.world.tasks {
                        if ts.grant.is_none() || ts.done {
                            continue;
                        }
                        let ti = ts.conn.0 as usize - 1;
                        let et = &inst.tasks[ti];
                        let c_ms = et.cpu_ms * 1_000 / et.dur_ms;
                        ours_ms += c_ms;
                        rss_kb += et.peak_mb * 1024;
                        per_root.push(RootUsage {
                            id: OwnerId::Task(tid),
                            cpu_ms: c_ms,
                            rss_kb: et.peak_mb * 1024,
                            slice_nonreclaimable_kb: None,
                            overlaps_surviving_root: false,
                        });
                    }
                    let ours_mc = ours_ms.min(32_000);
                    let delta = (rss_kb / 1024) as i64 - s.recorded_rss_mb as i64;
                    let avail =
                        (s.mem_avail_mb as i64 - delta).clamp(0, host_total_mb as i64) as usize;
                    let scarce = avail * 100 < host_total_mb * 20
                        || s.mem_ceiling_mb.is_some_and(|c| avail * 100 < c * 20);
                    let sample = MachineSample {
                        dt_ms: 1_000,
                        busy_mc: (s.outside_mc + ours_mc).min(32_000),
                        ours_mc,
                        yielding_mc: s.yielding_mc,
                        per_root,
                        mem_avail_mb: avail,
                        mem_ceiling_mb: s.mem_ceiling_mb,
                        container_vm_mem_mb: None,
                        daemon_mem_mb: None,
                        daemon_anon_mb: None,
                        slice_mem_supported: false,
                        mem_pressure: s.mem_pressure && scarce,
                        pressure_label: s.pressure_label.clone(),
                        load1: s.load1,
                        psi_cpu_pct: s.psi_cpu_pct,
                        run_liveness: Vec::new(),
                    };
                    vec![pkt(
                        &mut seq,
                        b,
                        s.wall_ms,
                        WireKind::Sampled { op, sample },
                    )]
                }
            };
            let effs = crate::engine::step_batch(&mut state, &batch);
            if let Some(ti) = finished_now {
                for (ci, c) in cells.iter_mut().enumerate() {
                    if let Some(r) = c.runs.get_mut(&run_of(ti))
                        && (ci == 1 || in_burst(inst.tasks[ti].arrival_wall_ms))
                    {
                        r.1 = r.1.max(wall);
                    }
                }
            }
            absorb(
                &effs,
                mono,
                inst,
                &mut granted,
                &mut booked,
                &mut sample_op,
                &mut heap,
                &mut cells,
                &mut hasher,
                &mut state,
            );
        }
    }
    let h = hasher.finish();
    let holds = NO_RESERVATION_HOLDS.with(std::cell::Cell::get);
    for c in &mut cells {
        c.effects_hash = h;
        c.no_reservation_holds = holds;
    }
    WITHIN_RUN_ORDER.with(|c| c.set(WithinRunOrder::Longest));
    cells
}

#[allow(clippy::too_many_arguments)]
fn absorb(
    effs: &[Effect],
    mono: u64,
    inst: &Instance,
    granted: &mut HashMap<usize, (u64, usize)>,
    booked: &mut usize,
    sample_op: &mut Option<OpId>,
    heap: &mut BinaryHeap<Reverse<(u64, u8, Ev)>>,
    cells: &mut [Cell; 2],
    hasher: &mut DefaultHasher,
    state: &mut EngineState,
) {
    serde_json::to_vec(effs).unwrap().hash(hasher);
    let violation = state.world.check_invariants().err();
    for (ci, c) in cells.iter_mut().enumerate() {
        if let Some(v) = &violation
            && (ci == 1 || in_burst(inst.start_wall_ms + mono))
        {
            c.invariant_violations += 1;
            c.first_violation.get_or_insert_with(|| v.clone());
        }
    }
    for e in effs {
        match e {
            Effect::Send {
                conn,
                frame: ServerFrame::GrantTask { cpus, .. },
            } => {
                let ti = conn.0 as usize - 1;
                if granted.insert(ti, (mono, *cpus)).is_none() {
                    *booked += cpus;
                    heap.push(Reverse((mono + inst.tasks[ti].dur_ms, 0, Ev::Done(ti))));
                }
            }
            Effect::SampleMachine { op, .. } => *sample_op = Some(*op),
            Effect::DebugLog { line } if line.contains("\"ev\":\"resize\"") => {
                let v: Value = serde_json::from_str(line).unwrap();
                if u(&v, "to") < u(&v, "from") {
                    for (ci, c) in cells.iter_mut().enumerate() {
                        if ci == 1 || in_burst(inst.start_wall_ms + mono) {
                            c.pool_shrinks += 1;
                        }
                    }
                }
            }
            Effect::Record { record } => {
                if let EventRecord::Task(r) = &**record {
                    for (ci, c) in cells.iter_mut().enumerate() {
                        if ci == 1 || in_burst(r.arrival_ms) {
                            c.tasks += 1;
                            c.wait_ms += r.wait_ms;
                            for (k, v) in &r.wait_by {
                                *c.wait_by.entry(k.clone()).or_default() += v;
                            }
                            if let Some(k) = &r.backfill_kind {
                                *c.backfills.entry(k.clone()).or_default() += 1;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    let charge: u64 = state
        .world
        .tasks
        .values()
        .filter(|t| t.grant.is_some())
        .map(|t| t.charge_mc)
        .sum();
    for (ci, c) in cells.iter_mut().enumerate() {
        if ci == 1 || in_burst(inst.start_wall_ms + mono) {
            c.max_booked_cpus = c.max_booked_cpus.max(*booked);
            c.max_charge_mc = c.max_charge_mc.max(charge);
        }
    }
}

fn pct(v: &[u64], p: f64) -> u64 {
    if v.is_empty() {
        return 0;
    }
    v[((v.len() - 1) as f64 * p).round() as usize]
}

fn run_secs(c: &Cell) -> BTreeMap<&str, u64> {
    c.runs
        .iter()
        .map(|(k, &(a, f))| (k.as_str(), f.saturating_sub(a)))
        .collect()
}

#[test]
fn run_completion_is_measured_from_first_arrival_to_last_finish() {
    let mut c = Cell::default();
    c.runs.insert("0/g".into(), (1_000, 61_000));
    assert_eq!(run_secs(&c)["0/g"], 60_000);
    assert_eq!(pct(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 0.9), 9);
    assert_eq!(pct(&[], 0.5), 0);
}

#[test]
fn iso_timestamps_parse_to_the_burst_window() {
    assert_eq!(parse_iso_z_ms("2026-12-10T19:40:00Z"), BURST.0);
    assert_eq!(parse_iso_z_ms("2026-12-10T19:55:00Z"), BURST.1);
}

#[test]
#[ignore = "needs ORDER_REPLAY_DATA; see module docs"]
fn order_replay() {
    let dir = std::path::PathBuf::from(std::env::var("ORDER_REPLAY_DATA").unwrap());
    let decl = load_declarations(&dir.join("variant-d-declarations.txt"));
    let orders = [
        ("a today", WithinRunOrder::Longest),
        ("b no Reverse(est)", WithinRunOrder::Arrival),
        ("c backfill bound", WithinRunOrder::LongestBackfill),
    ];
    println!(
        "| host | window | order | task-min waiting | runs | run p50 s | run p90 s | run max s | later than (a) | earlier than (a) | worst slip s | pool shrinks | max booked CPUs (widths / charge) | invariant violations | deterministic |"
    );
    println!("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|");
    let mut detail = Vec::new();
    for (host, n, total_mb) in [("build-01", 1, 29_736usize), ("build-02", 2, 29_745)] {
        let mut insts = load_events(&dir.join(format!("events-b0{n}.jsonl")), &decl);
        let ha = load_host_avail(&dir.join(format!("steps-b0{n}.tsv")));
        let moved = apply_raise(&mut insts, &ha);
        detail.push(format!(
            "{host}: {} instances, {} tasks, raise applied to {moved} ticks",
            insts.len(),
            insts.iter().map(|i| i.tasks.len()).sum::<usize>()
        ));
        let mut base: Option<[BTreeMap<String, u64>; 2]> = None;
        for (name, order) in orders {
            let cells = simulate(&insts, total_mb, order);
            let again = simulate(&insts, total_mb, order);
            let det = cells[0].effects_hash == again[0].effects_hash;
            let secs: [BTreeMap<String, u64>; 2] = [0, 1].map(|i| {
                run_secs(&cells[i])
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v))
                    .collect()
            });
            for (wi, wname) in [(0, "burst"), (1, "whole")] {
                let c = &cells[wi];
                let mut v: Vec<u64> = secs[wi].values().copied().collect();
                v.sort_unstable();
                // Run-time deltas against (a); ±1 s is noise from tick alignment.
                let deltas: Vec<i64> = base.as_ref().map_or_else(Vec::new, |b| {
                    secs[wi]
                        .iter()
                        .filter_map(|(k, s)| b[wi].get(k).map(|bs| *s as i64 - *bs as i64))
                        .collect()
                });
                let later = deltas.iter().filter(|&&d| d > 1_000).count();
                let earlier = deltas.iter().filter(|&&d| d < -1_000).count();
                let slip = deltas.iter().copied().max().unwrap_or(0).max(0);
                println!(
                    "| {host} | {wname} | {name} | {:.1} | {} | {:.0} | {:.0} | {:.0} | {later} | {earlier} | {:.0} | {} | {} / {:.1} | {} | {} |",
                    c.wait_ms as f64 / 60_000.0,
                    v.len(),
                    pct(&v, 0.5) as f64 / 1000.0,
                    pct(&v, 0.9) as f64 / 1000.0,
                    v.last().copied().unwrap_or(0) as f64 / 1000.0,
                    slip as f64 / 1000.0,
                    c.pool_shrinks,
                    c.max_booked_cpus,
                    c.max_charge_mc as f64 / 1000.0,
                    c.invariant_violations,
                    if det { "yes" } else { "NO" },
                );
                detail.push(format!(
                    "{host} {wname} {name}: tasks={} no_reservation_holds(whole)={} wait_by(min)={:?} backfills={:?} first_violation={:?}",
                    c.tasks,
                    c.no_reservation_holds,
                    c.wait_by.iter().map(|(k, v)| (k.as_str(), (*v as f64 / 60_000.0 * 10.0).round() / 10.0)).collect::<Vec<_>>(),
                    c.backfills,
                    c.first_violation,
                ));
            }
            base.get_or_insert(secs);
        }
    }
    for d in detail {
        println!("{d}");
    }
}
