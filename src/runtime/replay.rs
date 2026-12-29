//! Offline replay of input logs and event records (ADR 0001 §6).
use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::engine::effect::Effect;
use crate::engine::types::{
    ConnId, EngineConfig, OpId, PriorityClass, SchedMode, ServerStartHeader, TRACE_SCHEMA_VERSION,
    UserId,
};
use crate::engine::wire::{ClientFrame, MachineSample, WantFrame, WireKind, WirePacket};
use crate::engine::{self, EngineState};
use crate::pool::{ChargeRule, Want};

pub mod export;
pub mod input_log;
mod scrub;

pub(super) const MAX_LINE_BYTES: usize = 64 * 1024;
pub(super) const CHECKPOINT_SCHEMA_VERSION: u32 = 3;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum HeaderKind {
    Checkpoint,
}

// The state payload is private to the engine. Bump checkpoint_schema_version if its
// encoding changes incompatibly, independent of the WirePacket schema.
#[derive(Serialize, Deserialize)]
pub(super) struct Checkpoint<S> {
    pub(super) kind: HeaderKind,
    pub(super) checkpoint_schema_version: u32,
    pub(super) trace_schema_version: u32,
    pub(super) scheduler_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) source_revision: Option<String>,
    pub(super) instance_id: String,
    pub(super) captured_wall_ms: u64,
    pub(super) next_seq: u64,
    pub(super) state: S,
}

// ---------------------------------------------------------------- Offline Replay & Converter

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplayReport {
    pub approximate: bool,
    pub input_log_gaps: usize,
    pub malformed_lines: usize,
    pub seq_gaps: usize,
    pub charge_rule: ChargeRule,
    pub packets: usize,
    pub batches: usize,
    pub effects: usize,
    pub tasks_granted: usize,
    pub leases_granted: usize,
    pub deterministic: bool,
    pub invariant_violations: Vec<String>,
    pub width_matches: usize,
    pub width_total: usize,
}

/// Replays an `inputs-*.jsonl` file through the pure engine, checking determinism and invariants.
pub fn replay_inputs_file(path: &Path) -> io::Result<ReplayReport> {
    let reader: BufReader<Box<dyn io::Read>> = if path.extension().is_some_and(|e| e == "gz") {
        let out = std::process::Command::new("gzip")
            .arg("-dc")
            .arg(path)
            .output()?;
        if !out.status.success() {
            return Err(io::Error::other(
                String::from_utf8_lossy(&out.stderr).into_owned(),
            ));
        }
        BufReader::new(Box::new(io::Cursor::new(out.stdout)))
    } else {
        BufReader::new(Box::new(File::open(path)?))
    };
    let mut lines = reader.lines();
    let first = lines
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "empty input log"))??;
    let (state, mut expected_seq) = read_input_start(&first)?;

    let mut packets = Vec::new();
    let mut input_log_gaps = 0usize;
    let mut malformed_lines = 0usize;
    let mut seq_gaps = 0usize;

    for line in lines {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        if let Ok(pkt) = serde_json::from_str::<WirePacket>(&line) {
            if pkt.seq != expected_seq {
                seq_gaps += 1;
            }
            expected_seq = pkt.seq.saturating_add(1);
            packets.push(pkt);
        } else if let Ok(v) = serde_json::from_str::<serde_json::Value>(&line)
            && v.get("input_log_gap").is_some()
        {
            input_log_gaps += 1;
            if let Some(s) = v.get("seq").and_then(|x| x.as_u64()) {
                expected_seq = s.saturating_add(1);
            }
        } else {
            malformed_lines += 1;
        }
    }

    let incomplete = input_log_gaps > 0 || malformed_lines > 0 || seq_gaps > 0;
    let (eff1, report) = run_checked_replay(state.clone(), &packets, false, &HashMap::new());
    let (_, eff2_batches) = engine::replay_from_state(state, &packets);
    let eff2: Vec<Effect> = eff2_batches.into_iter().flatten().collect();
    let deterministic = serde_json::to_vec(&eff1).ok() == serde_json::to_vec(&eff2).ok();

    Ok(ReplayReport {
        approximate: incomplete,
        input_log_gaps,
        malformed_lines,
        seq_gaps,
        deterministic,
        ..report
    })
}

pub(super) fn read_input_start(first: &str) -> io::Result<(EngineState, u64)> {
    let bad_header = |err| io::Error::new(io::ErrorKind::InvalidData, format!("bad header: {err}"));
    let value: serde_json::Value = serde_json::from_str(first).map_err(bad_header)?;
    if value.get("kind").is_none() {
        let header: ServerStartHeader = serde_json::from_value(value).map_err(bad_header)?;
        return Ok((EngineState::from_header(&header), 1));
    }
    let checkpoint = parse_checkpoint(value)?;
    Ok((checkpoint.state, checkpoint.next_seq))
}

/// A checkpoint header of this build's schemas.
pub(super) fn parse_checkpoint(value: serde_json::Value) -> io::Result<Checkpoint<EngineState>> {
    if value["checkpoint_schema_version"].as_u64() != Some(CHECKPOINT_SCHEMA_VERSION.into())
        || value["trace_schema_version"].as_u64() != Some(TRACE_SCHEMA_VERSION.into())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported input checkpoint schema",
        ));
    }
    let checkpoint: Checkpoint<EngineState> = serde_json::from_value(value)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, format!("bad header: {err}")))?;
    if checkpoint.next_seq == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid checkpoint sequence",
        ));
    }
    Ok(checkpoint)
}

/// Converts a historical `events-*.jsonl` file into an approximate `(ServerStartHeader, Vec<WirePacket>)`
/// trace. Because `events-*.jsonl` only records completed tasks and 10 s samples (not exact `Want`
/// wire arrivals or FIFO lease ops), the resulting trace is explicitly flagged `approximate: true`.
#[allow(clippy::type_complexity)]
pub fn convert_events_jsonl_to_trace(
    path: &Path,
    charge_rule_override: Option<ChargeRule>,
) -> io::Result<(ServerStartHeader, Vec<WirePacket>, HashMap<ConnId, usize>)> {
    let f = File::open(path)?;
    let reader = BufReader::new(f);

    let mut cpus_nominal: Option<usize> = None;
    let mut mem_budget_mb: Option<usize> = None;
    let mut mem_phys_mb: Option<usize> = None;
    let mut mem_budget_explicit = false;
    let mut mem_ceiling_cgroup: Option<String> = None;
    let mut mem_ceiling_mb: Option<usize> = None;
    let mut container_vm_mem_mb: Option<usize> = None;
    let mut reserve: Option<usize> = None;
    let mut feedback = false;
    let mut queue_aware_growth = false;
    let mut sched = SchedMode::Group;
    let mut args_source: Option<crate::engine::types::ServeArgsSource> = None;
    let mut start_wall_ms: Option<u64> = None;

    struct RawEvent {
        t: u64,
        v: serde_json::Value,
    }
    let mut raw_events = Vec::new();
    for line in reader.lines() {
        let line = line?;
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        let Some(t) = v.get("t").and_then(|x| x.as_u64()) else {
            continue;
        };
        start_wall_ms = Some(start_wall_ms.map_or(t, |cur| cur.min(t)));
        match v.get("kind").and_then(|k| k.as_str()) {
            Some("server_start") if cpus_nominal.is_none() => {
                cpus_nominal = v
                    .get("cpus_nominal")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                mem_budget_mb = v
                    .get("mem_budget_mb")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                mem_phys_mb = v
                    .get("mem_phys_mb")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                mem_budget_explicit = v
                    .get("mem_budget_explicit")
                    .and_then(|x| x.as_bool())
                    .unwrap_or(false);
                mem_ceiling_cgroup = v
                    .get("mem_ceiling_cgroup")
                    .and_then(|x| x.as_str())
                    .map(str::to_string);
                mem_ceiling_mb = v
                    .get("mem_ceiling_mb")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                container_vm_mem_mb = v
                    .get("container_vm_mem_mb")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                reserve = v
                    .get("reserve")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                feedback = v.get("feedback").and_then(|x| x.as_bool()).unwrap_or(false);
                queue_aware_growth = v
                    .get("queue_aware_growth")
                    .and_then(|x| x.as_bool())
                    .unwrap_or(false);
                sched = match v.get("sched").and_then(|x| x.as_str()) {
                    Some("fifo") => SchedMode::Fifo,
                    Some("easy") => SchedMode::Easy,
                    _ => SchedMode::Group,
                };
                args_source = v
                    .get("args_source")
                    .and_then(|x| x.as_str())
                    .and_then(crate::engine::types::ServeArgsSource::parse);
            }
            Some("sample") if cpus_nominal.is_none() => {
                cpus_nominal = v
                    .get("cpus_nominal")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                let sample_vm = v
                    .get("container_vm_mem_mb")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                container_vm_mem_mb = sample_vm;
                mem_phys_mb = v
                    .get("mem_phys_mb")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                let explicit = v
                    .get("mem_budget_explicit")
                    .and_then(|x| x.as_bool())
                    .unwrap_or(false);
                if let Some(base_mb) = v
                    .get("mem_budget_base_mb")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize)
                {
                    mem_budget_mb = Some(base_mb);
                    mem_budget_explicit = explicit;
                } else {
                    mem_budget_mb = v
                        .get("mem_budget_mb")
                        .and_then(|x| x.as_u64())
                        .map(|x| x as usize);
                    // Legacy sample-first logs lack `mem_budget_base_mb`; when a VM is already
                    // active on that first sample, treat `mem_budget_mb` as fixed so replay never
                    // deducts the VM a second time.
                    mem_budget_explicit = explicit || sample_vm.is_some();
                }
            }
            _ => {}
        }
        raw_events.push(RawEvent { t, v });
    }

    let base_wall = start_wall_ms.unwrap_or(0);
    let cpus = cpus_nominal.unwrap_or(8).max(1);
    let mem_budget = mem_budget_mb.unwrap_or(16_000).max(1);
    let mut cfg = EngineConfig::new(cpus, mem_budget);
    cfg.mem_phys_mb = mem_phys_mb;
    cfg.mem_budget_explicit = mem_budget_explicit;
    cfg.sched = sched;
    cfg.feedback = feedback;
    cfg.queue_aware_growth = queue_aware_growth;
    cfg.args_source = args_source;
    cfg.mem_ceiling_cgroup = mem_ceiling_cgroup;
    cfg.mem_ceiling_mb = mem_ceiling_mb;
    cfg.container_vm_mem_mb = container_vm_mem_mb;
    if let Some(r) = reserve {
        cfg.reserve = r;
    }
    if let Some(rule) = charge_rule_override {
        cfg.charge_rule = rule;
    }

    let header = ServerStartHeader {
        trace_schema_version: TRACE_SCHEMA_VERSION,
        scheduler_version: env!("CARGO_PKG_VERSION").to_string(),
        charge_rule: cfg.charge_rule,
        start_wall_ms: base_wall,
        config: cfg,
    };

    // Build chronological synthetic wire events.
    // Tuple: (wall_ms, tie_order, WireKind)
    let mut timeline: Vec<(u64, u8, WireKind)> = Vec::new();
    let mut next_conn = 1u64;
    let mut recorded_task_truth: HashMap<ConnId, usize> = HashMap::new();

    for ev in &raw_events {
        let kind = ev.v.get("kind").and_then(|k| k.as_str()).unwrap_or("");
        if kind == "task" {
            // Skip nested tasks (they aren't scheduled directly by the root server).
            if ev.v.get("parent").is_some_and(|p| !p.is_null()) {
                continue;
            }
            let cid = ConnId(next_conn);
            next_conn += 1;

            let dur_ms =
                ev.v.get("duration_ms")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(0);
            let wait_ms = ev.v.get("wait_ms").and_then(|x| x.as_u64()).unwrap_or(0);
            let arrival_wall =
                ev.v.get("start_ms")
                    .and_then(|x| x.as_u64())
                    .filter(|&s| s > 0)
                    .map(|s| s.saturating_sub(wait_ms))
                    .unwrap_or_else(|| ev.t.saturating_sub(dur_ms.saturating_add(wait_ms)));
            let end_wall = ev.t.max(arrival_wall.saturating_add(1));

            let cpu_min =
                ev.v.get("cpus_min")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(1)
                    .max(1) as usize;
            let cpu_max =
                ev.v.get("cpus_max")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(cpu_min as u64)
                    .max(cpu_min as u64) as usize;
            let mem_per_worker =
                ev.v.get("mem_per_worker_mb")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(0) as usize;
            let mem_fixed =
                ev.v.get("mem_fixed_mb")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(0) as usize;
            let mem_cap =
                ev.v.get("mem_cap_mb")
                    .and_then(|x| x.as_u64())
                    .filter(|&c| c > 0)
                    .map(|x| x as usize);
            // A `--docker` task booked the container memory it learned, not its declared floors.
            let mb = |k: &str| ev.v.get(k).and_then(|x| x.as_u64()).map(|x| x as usize);
            let container_mem_mb = mb("container_mem_learned_mb")
                .or_else(|| mb("container_mem_mb"))
                .unwrap_or(0);
            let container_mem_per_worker_mb = mb("container_mem_learned_per_worker_mb")
                .or_else(|| mb("container_mem_per_worker_mb"))
                .unwrap_or(0);
            let class =
                ev.v.get("class")
                    .and_then(|x| x.as_str())
                    .and_then(PriorityClass::parse)
                    .unwrap_or(PriorityClass::Gate);
            let est_ms = ev.v.get("est_ms").and_then(|x| x.as_u64()).unwrap_or(0);
            let group =
                ev.v.get("group")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
            let task_name =
                ev.v.get("task")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
            let run_name =
                ev.v.get("run")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
            let hist_cap = ev.v.get("hist_cap").and_then(|x| x.as_f64());
            let hist_peak_mc =
                ev.v.get("hist_peak_mc")
                    .and_then(|x| x.as_u64())
                    .or_else(|| {
                        ev.v.get("peak_mc").and_then(|x| x.as_u64()).or_else(|| {
                            // Approximate peak from cpu_ms / duration_ms if neither peak_mc is present.
                            let cpu = ev.v.get("cpu_ms").and_then(|x| x.as_u64())?;
                            (dur_ms > 0).then(|| cpu.saturating_mul(1000) / dur_ms)
                        })
                    });
            let recorded_width = ev.v.get("width").and_then(|x| x.as_u64()).unwrap_or(0) as usize;
            if recorded_width > 0 {
                recorded_task_truth.insert(cid, recorded_width);
            }

            timeline.push((
                arrival_wall,
                0,
                WireKind::ConnOpened {
                    conn: cid,
                    peer: None,
                    user: ev
                        .v
                        .get("uid")
                        .and_then(|u| u32::try_from(u.as_u64()?).ok())
                        .map(UserId),
                },
            ));
            let str_field = |k| ev.v.get(k).and_then(|x| x.as_str()).map(str::to_string);
            timeline.push((
                arrival_wall,
                1,
                WireKind::Frame {
                    conn: cid,
                    frame: ClientFrame::Want(Box::new(WantFrame {
                        want: Want {
                            cpu_min,
                            cpu_max,
                            mem_per_worker,
                            mem_fixed,
                            mem_cap,
                        },
                        class,
                        est_ms,
                        group,
                        task: task_name,
                        run: run_name,
                        thread: str_field("thread"),
                        task_id: ev
                            .v
                            .get("task_id")
                            .and_then(|x| x.as_str())
                            .filter(|s| crate::engine::wire::is_valid_task_id(s))
                            .map(str::to_string),
                        tags: crate::engine::wire::tags_from_json(ev.v.get("tags")),
                        repo: ev
                            .v
                            .get("repo")
                            .and_then(|r| r.as_str())
                            .filter(|r| crate::engine::wire::is_valid_repo(r))
                            .map(String::from),
                        pid: None,
                        enforce: str_field("enforce"),
                        hist_mb: ev
                            .v
                            .get("est_mem_mb")
                            .and_then(|x| x.as_u64())
                            .map(|x| x as usize),
                        hist_cores: None,
                        hist_cap,
                        hist_peak_mc,
                        model: Vec::new(),
                        wait_updates: false,
                        container_mem_mb,
                        container_mem_per_worker_mb,
                        unmeasured: false,
                        share: None,
                        docker_declared: None,
                        unscoped: false,
                        arrived_ms: None,
                    })),
                },
            ));
            if let Some(cpu_ms) = ev.v.get("cpu_ms").and_then(|x| x.as_u64()) {
                timeline.push((
                    end_wall,
                    2,
                    WireKind::Frame {
                        conn: cid,
                        frame: ClientFrame::Cpu { ms: cpu_ms },
                    },
                ));
            }
            if let Some(rc) = ev.v.get("exit").and_then(|x| x.as_i64()) {
                let peak_mb = ev.v.get("peak_mb").and_then(|x| x.as_u64()).unwrap_or(0);
                timeline.push((
                    end_wall,
                    3,
                    WireKind::Frame {
                        conn: cid,
                        frame: ClientFrame::Exit {
                            rc: rc as i32,
                            peak_mb,
                        },
                    },
                ));
            }
            timeline.push((
                end_wall,
                4,
                WireKind::Frame {
                    conn: cid,
                    frame: ClientFrame::Done,
                },
            ));
            timeline.push((end_wall, 5, WireKind::ConnClosed { conn: cid }));
        } else if kind == "sample" {
            timeline.push((
                ev.t,
                6,
                WireKind::Sampled {
                    op: OpId(0),
                    sample: Box::new(sample_from_event_json(&ev.v, mem_budget, mem_ceiling_mb)),
                },
            ));
        }
    }

    let (header, packets) = number_packets(header, timeline, base_wall);
    Ok((header, packets, recorded_task_truth))
}

/// Reconstructs a `MachineSample` from a logged `"sample"` event JSON object.
fn sample_from_event_json(
    sample_json: &serde_json::Value,
    mem_budget: usize,
    mem_ceiling_mb: Option<usize>,
) -> MachineSample {
    let cores_to_mc = |key: &str| {
        (sample_json.get(key).and_then(|x| x.as_f64()).unwrap_or(0.0) * 1000.0)
            .round()
            .max(0.0) as u64
    };
    MachineSample {
        dt_ms: 1000,
        busy_mc: cores_to_mc("cores_busy"),
        ours_mc: cores_to_mc("cores_ours"),
        yielding_mc: cores_to_mc("cores_yielding"),
        per_root: Vec::new(),
        mem_avail_mb: sample_json
            .get("mem_avail_mb")
            .and_then(|x| x.as_u64())
            .unwrap_or(mem_budget as u64) as usize,
        mem_ceiling_mb,
        container_vm_mem_mb: sample_json
            .get("container_vm_mem_mb")
            .and_then(|x| x.as_u64())
            .map(|x| x as usize),
        daemon_mem_mb: None,
        daemon_anon_mb: sample_json.get("daemon_anon_mb").and_then(|x| x.as_u64()),
        swap_used_bytes: sample_json.get("swap_used_bytes").and_then(|x| x.as_u64()),
        swap_in_bytes_per_sec: sample_json
            .get("swap_in_bytes_per_sec")
            .and_then(|x| x.as_f64()),
        swap_out_bytes_per_sec: sample_json
            .get("swap_out_bytes_per_sec")
            .and_then(|x| x.as_f64()),
        mem_pressure: sample_json
            .get("mem_backstop")
            .and_then(|x| x.as_bool())
            .unwrap_or(false),
        pressure_label: sample_json
            .get("pressure")
            .and_then(|x| x.as_str())
            .unwrap_or("normal")
            .to_string(),
        load1: sample_json
            .get("load1")
            .and_then(|x| x.as_f64())
            .unwrap_or(0.0),
        psi_cpu_pct: sample_json.get("psi_cpu_pct").and_then(|x| x.as_f64()),
        run_liveness: Vec::new(),
        slice_mem_supported: false,
    }
}

/// Sorts the reconstructed timeline and numbers it, normalizing so `mono_ms` starts at 0.
fn number_packets(
    mut header: ServerStartHeader,
    mut timeline: Vec<(u64, u8, WireKind)>,
    base_wall: u64,
) -> (ServerStartHeader, Vec<WirePacket>) {
    let min_wall = timeline
        .iter()
        .map(|(w, _, _)| *w)
        .min()
        .unwrap_or(base_wall);
    timeline.sort_by_key(|(w, order, _)| (*w, *order));
    header.start_wall_ms = min_wall;

    let mut packets = Vec::with_capacity(timeline.len());
    for (idx, (wall_ms, _, kind)) in timeline.into_iter().enumerate() {
        let seq = (idx + 1) as u64;
        packets.push(WirePacket {
            seq,
            batch_id: seq,
            mono_ms: wall_ms.saturating_sub(min_wall),
            wall_ms,
            kind,
        });
    }
    (header, packets)
}

/// Replays a historical `events-*.jsonl` file through the pure engine (approximate converter).
pub fn replay_events_file(
    path: &Path,
    charge_rule_override: Option<ChargeRule>,
) -> io::Result<ReplayReport> {
    let (header, packets, truth) = convert_events_jsonl_to_trace(path, charge_rule_override)?;
    let state = EngineState::from_header(&header);
    let (eff1, report) = run_checked_replay(state.clone(), &packets, true, &truth);
    let (eff2, _) = run_checked_replay(state, &packets, true, &truth);
    let deterministic = serde_json::to_vec(&eff1).ok() == serde_json::to_vec(&eff2).ok();
    Ok(ReplayReport {
        deterministic,
        ..report
    })
}

fn run_checked_replay(
    mut state: EngineState,
    packets: &[WirePacket],
    approximate: bool,
    recorded_truth: &HashMap<ConnId, usize>,
) -> (Vec<Effect>, ReplayReport) {
    let charge_rule = state.world.config.charge_rule;
    let mut all_effects = Vec::new();
    let mut batches = 0usize;
    let mut tasks_granted = 0usize;
    let mut leases_granted = 0usize;
    let mut invariant_violations = Vec::new();
    let mut width_matches = 0usize;
    let mut width_total = 0usize;

    // For approximate events-*.jsonl replay, we track the last SampleMachine op issued so
    // synthetic SampleReady packets (op == 0) can substitute the current live sample op or skip.
    let mut idx = 0;
    while idx < packets.len() {
        let bid = packets[idx].batch_id;
        let start = idx;
        while idx < packets.len() && packets[idx].batch_id == bid {
            idx += 1;
        }
        let mut batch: Vec<WirePacket> = packets[start..idx].to_vec();
        if approximate {
            // Re-wire synthetic SampleReady packets to a fresh sample op if none is pending.
            for pkt in &mut batch {
                if let WireKind::Sampled { op, .. } = &mut pkt.kind
                    && op.0 == 0
                {
                    let live_op = state.world.last_sample_op.unwrap_or_else(|| {
                        let o = state.world.alloc_op();
                        state.world.pending_ops.insert(
                            o,
                            crate::engine::world::PendingOp::SampleMachine { roots: Vec::new() },
                        );
                        state.world.last_sample_op = Some(o);
                        o
                    });
                    *op = live_op;
                }
            }
        }
        let effs = engine::step_batch(&mut state, &batch);
        batches += 1;

        for e in &effs {
            if let Effect::Send { conn, frame } = e {
                match frame {
                    crate::engine::wire::ServerFrame::GrantTask { cpus, .. } => {
                        tasks_granted += 1;
                        if let Some(&rec_width) = recorded_truth.get(conn) {
                            width_total += 1;
                            if *cpus == rec_width {
                                width_matches += 1;
                            }
                        }
                    }
                    crate::engine::wire::ServerFrame::GrantLease { .. } => {
                        leases_granted += 1;
                    }
                    _ => {}
                }
            }
        }
        all_effects.extend(effs);

        if let Err(msg) = state.world.check_invariants()
            && invariant_violations.len() < 10
        {
            invariant_violations.push(format!("batch {bid}: {msg}"));
        }
    }

    let report = ReplayReport {
        approximate,
        input_log_gaps: 0,
        malformed_lines: 0,
        seq_gaps: 0,
        charge_rule,
        packets: packets.len(),
        batches,
        effects: all_effects.len(),
        tasks_granted,
        leases_granted,
        deterministic: true,
        invariant_violations,
        width_matches,
        width_total,
    };
    (all_effects, report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_jsonl_converter_replays_cleanly_under_both_charge_rules() {
        let dir = std::env::temp_dir().join(format!("nicely-evconv-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let ev_path = dir.join("events-2026-12.jsonl");
        let lines = [
            serde_json::json!({
                "t": 1_700_000_000_000u64, "kind": "sample",
                "cpus_nominal": 8, "cpus_pool": 8, "mem_budget_mb": 8000,
                "cores_busy": 2.0, "cores_ours": 1.0, "cores_yielding": 0.0,
                "mem_avail_mb": 6000, "mem_backstop": false, "load1": 1.0, "pressure": "normal"
            }),
            serde_json::json!({
                "t": 1_700_000_005_000u64, "kind": "task",
                "run": "r", "task": "a", "group": "g1", "class": "gate",
                "cpus_min": 1, "cpus_max": 4, "mem_per_worker_mb": 100, "mem_fixed_mb": 0,
                "width": 4, "wait_ms": 0, "duration_ms": 4000, "start_ms": 1_700_000_001_000u64,
                "est_ms": 4000, "cpu_ms": 2000, "exit": 0, "peak_mb": 120
            }),
        ];
        let body: String = lines.iter().map(|v| format!("{v}\n")).collect();
        std::fs::write(&ev_path, body).unwrap();

        for rule in [ChargeRule::V0Whole, ChargeRule::V1Peak] {
            let report = replay_events_file(&ev_path, Some(rule)).unwrap();
            assert!(report.approximate);
            assert!(report.deterministic);
            assert_eq!(report.tasks_granted, 1);
            assert!(report.invariant_violations.is_empty());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn events_jsonl_replay_adjusts_host_budget_and_books_vm_only_when_container_vm_appears() {
        let dir = tempfile::tempdir().unwrap();
        let ev_path = dir.path().join("events-2026-12.jsonl");
        let lines = [
            serde_json::json!({
                "t": 1_700_000_000_000u64, "kind": "server_start",
                "version": "0.8.22", "protocol": 1, "pid": 42, "sched": "group",
                "charge_rule": "v1_peak", "feedback": false, "reserve": 1, "baseline": 0.0,
                "mem_budget_mb": 16000,
                "cpus_nominal": 8, "cpus_pool": 8, "pool_reason": "nominal",
                "governed_share_floor": 4, "idle_exit_s": 600,
                "shrink_dwell": 5, "grow_dwell": 15, "band": 2, "ema_alpha": 0.095
            }),
            serde_json::json!({
                "t": 1_700_000_001_000u64, "kind": "sample",
                "cpus_nominal": 8, "cpus_pool": 8, "mem_budget_mb": 7808,
                "container_vm_mem_mb": 8192, "container_budget_mb": 6144, "container_reserved_mb": 0,
                "cores_busy": 0.0, "cores_ours": 0.0, "cores_yielding": 0.0,
                "mem_avail_mb": 16000, "mem_backstop": false, "load1": 0.5, "pressure": "normal"
            }),
            serde_json::json!({
                "t": 1_700_000_005_000u64, "kind": "task",
                "run": "r", "task": "a", "group": "g1", "class": "gate",
                "cpus_min": 1, "cpus_max": 1, "mem_per_worker_mb": 0, "mem_fixed_mb": 7000,
                "container_mem_mb": 0, "container_mem_learned_mb": 2000, "docker": true,
                "width": 1, "wait_ms": 0, "duration_ms": 3000, "start_ms": 1_700_000_002_000u64,
                "est_ms": 3000, "cpu_ms": 1000, "exit": 0, "peak_mb": 500
            }),
            serde_json::json!({
                "t": 1_700_000_009_000u64, "kind": "task",
                "run": "r", "task": "b", "group": "g2", "class": "gate",
                "cpus_min": 1, "cpus_max": 8, "mem_per_worker_mb": 100, "mem_fixed_mb": 200,
                "container_mem_mb": 300, "container_mem_per_worker_mb": 600,
                "width": 8, "wait_ms": 0, "duration_ms": 3000, "start_ms": 1_700_000_006_000u64,
                "est_ms": 3000, "cpu_ms": 2000, "exit": 0, "peak_mb": 500
            }),
        ];
        let body: String = lines.iter().map(|v| format!("{v}\n")).collect();
        std::fs::write(&ev_path, body).unwrap();

        let (header, packets, truth) = convert_events_jsonl_to_trace(&ev_path, None).unwrap();
        let (effects, report) =
            run_checked_replay(EngineState::from_header(&header), &packets, true, &truth);
        assert!(report.deterministic);
        assert!(report.invariant_violations.is_empty(), "{report:?}");
        // With mem_budget_mb=16000 (inferred phys=21334) and V=8192, active host budget is
        // floor(0.75 * (21334 - 8192)) = 9856 MB while a container task runs; `--docker` task `a`
        // books client 7000 on host (cmem_host=0) and its learned 2000 on VM (cmem_vm=2000), fitting
        // without oversize clamping.
        assert!(
            effects.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    frame: crate::engine::wire::ServerFrame::GrantTask {
                        mem_mb: 7_000,
                        cmem_host_mb: 0,
                        cmem_vm_mb: 2_000,
                        ..
                    },
                    ..
                }
            )),
            "expected client 7000 MB on host and 2000 MB on VM under 9856 MB active host budget: {effects:?}"
        );
        // Task `b` carries container_mem_per_worker_mb=600 through events conversion and books
        // client(8)=1000 MB on host and C(8)=300+600*8=5100 MB on VM (fits 6144 MB VM and 9856 MB host).
        assert!(
            packets.iter().any(|p| matches!(
                &p.kind,
                WireKind::Frame {
                    frame: ClientFrame::Want(w),
                    ..
                } if w.task == "b"
                    && w.container_mem_mb == 300
                    && w.container_mem_per_worker_mb == 600
            )),
            "expected converted WantFrame for task b to carry container_mem_per_worker_mb=600"
        );
        assert!(
            effects.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    frame: crate::engine::wire::ServerFrame::GrantTask {
                        cpus: 8,
                        mem_mb: 1_000,
                        cmem_host_mb: 0,
                        cmem_vm_mb: 5_100,
                        ..
                    },
                    ..
                }
            )),
            "expected task b replay grant with client 1000 MB on host and C(8) 5100 MB on VM: {effects:?}"
        );
    }

    #[test]
    fn events_jsonl_replay_starting_from_sample_does_not_double_subtract_vm() {
        // 1. Log starting with a `sample` record (no `server_start`, as in a new monthly events
        //    file rotated while a container task is active) carrying `mem_budget_base_mb`: replay
        //    restores the base budget instead of reducing it for the VM a second time.
        let dir = tempfile::tempdir().unwrap();
        let ev_with_base = dir.path().join("events-with-base.jsonl");
        let lines = [
            serde_json::json!({
                "t": 1_700_000_001_000u64, "kind": "sample",
                "cpus_nominal": 8, "cpus_pool": 8,
                "mem_budget_mb": 21_504, "mem_budget_base_mb": 27_648, "mem_phys_mb": 36_864,
                "container_vm_mem_mb": 8_192, "container_budget_mb": 6_144, "container_reserved_mb": 2_048,
                "cores_busy": 0.0, "cores_ours": 0.0, "cores_yielding": 0.0,
                "mem_avail_mb": 28_000, "mem_backstop": false, "load1": 0.5, "pressure": "normal"
            }),
            serde_json::json!({
                "t": 1_700_000_005_000u64, "kind": "task",
                "run": "r", "task": "c1", "group": "g1", "class": "gate",
                "cpus_min": 1, "cpus_max": 1, "mem_per_worker_mb": 0, "mem_fixed_mb": 512,
                "container_mem_mb": 2_048,
                "width": 1, "wait_ms": 0, "duration_ms": 3_000, "start_ms": 1_700_000_002_000u64,
                "est_ms": 3_000, "cpu_ms": 1_000, "exit": 0, "peak_mb": 500
            }),
            serde_json::json!({
                "t": 1_700_000_005_000u64, "kind": "task",
                "run": "r", "task": "h1", "group": "g2", "class": "gate",
                "cpus_min": 1, "cpus_max": 1, "mem_per_worker_mb": 0, "mem_fixed_mb": 18_000,
                "width": 1, "wait_ms": 0, "duration_ms": 2_000, "start_ms": 1_700_000_002_500u64,
                "est_ms": 2_000, "cpu_ms": 1_000, "exit": 0, "peak_mb": 500
            }),
        ];
        std::fs::write(
            &ev_with_base,
            lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
        )
        .unwrap();

        let (header, packets, truth) = convert_events_jsonl_to_trace(&ev_with_base, None).unwrap();
        let (effects, report) =
            run_checked_replay(EngineState::from_header(&header), &packets, true, &truth);
        assert!(report.deterministic);
        assert!(report.invariant_violations.is_empty(), "{report:?}");
        // h1 (18000 MB) fits concurrently alongside c1 (512 MB) under the 21504 MB active budget
        // without becoming oversize run-alone (double-deduction would leave only ~15360 MB or less).
        assert!(
            effects.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    frame: crate::engine::wire::ServerFrame::GrantTask {
                        mem_mb: 18_000,
                        alone: None,
                        ..
                    },
                    ..
                }
            )),
            "expected h1 to be granted normally under 21504 MB budget without double-subtraction: {effects:?}"
        );

        // 2. Legacy log starting with a `sample` record without `mem_budget_base_mb`: must not
        //    subtract the container VM memory a second time.
        let ev_legacy = dir.path().join("events-legacy-sample.jsonl");
        let legacy_lines = [
            serde_json::json!({
                "t": 1_700_000_001_000u64, "kind": "sample",
                "cpus_nominal": 8, "cpus_pool": 8, "mem_budget_mb": 7_808,
                "container_vm_mem_mb": 8_192, "container_budget_mb": 6_144, "container_reserved_mb": 0,
                "cores_busy": 0.0, "cores_ours": 0.0, "cores_yielding": 0.0,
                "mem_avail_mb": 16_000, "mem_backstop": false, "load1": 0.5, "pressure": "normal"
            }),
            serde_json::json!({
                "t": 1_700_000_005_000u64, "kind": "task",
                "run": "r", "task": "a", "group": "g1", "class": "gate",
                "cpus_min": 1, "cpus_max": 1, "mem_per_worker_mb": 0, "mem_fixed_mb": 7_000,
                "container_mem_mb": 2_000,
                "width": 1, "wait_ms": 0, "duration_ms": 3_000, "start_ms": 1_700_000_002_000u64,
                "est_ms": 3_000, "cpu_ms": 1_000, "exit": 0, "peak_mb": 500
            }),
        ];
        std::fs::write(
            &ev_legacy,
            legacy_lines
                .iter()
                .map(|v| format!("{v}\n"))
                .collect::<String>(),
        )
        .unwrap();

        let (header2, packets2, truth2) = convert_events_jsonl_to_trace(&ev_legacy, None).unwrap();
        let (effects2, report2) =
            run_checked_replay(EngineState::from_header(&header2), &packets2, true, &truth2);
        assert!(report2.deterministic);
        assert!(report2.invariant_violations.is_empty(), "{report2:?}");
        assert!(
            effects2.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    frame: crate::engine::wire::ServerFrame::GrantTask {
                        mem_mb: 7_000,
                        alone: None,
                        ..
                    },
                    ..
                }
            )),
            "expected legacy sample-first log to grant 7000 MB without double-subtracting 8192 MB to 0: {effects2:?}"
        );
    }

    #[test]
    fn events_replay_keeps_each_tasks_user_so_same_group_runs_stay_apart() {
        let dir = tempfile::tempdir().unwrap();
        let ev_path = dir.path().join("events-uid.jsonl");
        let task = |t: u64, uid: Option<u32>| {
            let mut v = serde_json::json!({
                "t": t, "kind": "task", "run": "r", "task": "k", "group": "g", "class": "gate",
                "cpus_min": 1, "cpus_max": 1, "mem_per_worker_mb": 0, "mem_fixed_mb": 0,
                "width": 1, "wait_ms": 0, "duration_ms": 1_000, "start_ms": t - 1_000,
                "est_ms": 1_000, "cpu_ms": 500, "exit": 0, "peak_mb": 100
            });
            if let Some(u) = uid {
                v["uid"] = u.into();
            }
            format!("{v}\n")
        };
        std::fs::write(
            &ev_path,
            [
                task(1_700_000_005_000, Some(1001)),
                task(1_700_000_005_500, Some(1002)),
                task(1_700_000_006_000, None),
            ]
            .concat(),
        )
        .unwrap();
        let (header, packets, _) = convert_events_jsonl_to_trace(&ev_path, None).unwrap();
        let mut state = crate::engine::EngineState::from_header(&header);
        for p in &packets {
            crate::engine::step(&mut state, p);
            if state.world.runs.len() == 3 {
                break;
            }
        }
        let mut users: Vec<Option<UserId>> = state.world.runs.keys().map(|r| r.user).collect();
        users.sort();
        assert_eq!(users, [None, Some(UserId(1001)), Some(UserId(1002))]);
    }

    #[test]
    fn events_replay_keeps_valid_task_id_and_drops_invalid_ones() {
        let dir = tempfile::tempdir().unwrap();
        let ev_path = dir.path().join("events-task-id.jsonl");
        let lines = [
            serde_json::json!({
                "t": 1_700_000_005_000u64, "kind": "task",
                "run": "r", "task": "good", "group": "g1", "class": "gate",
                "task_id": "0123456789abcdef",
                "cpus_min": 1, "cpus_max": 1, "mem_per_worker_mb": 0, "mem_fixed_mb": 0,
                "width": 1, "wait_ms": 0, "duration_ms": 1_000, "start_ms": 1_700_000_004_000u64,
                "est_ms": 1_000, "cpu_ms": 500, "exit": 0, "peak_mb": 100
            }),
            serde_json::json!({
                "t": 1_700_000_007_000u64, "kind": "task",
                "run": "r", "task": "bad", "group": "g2", "class": "gate",
                "task_id": "bad\n\x1b[31m=id",
                "cpus_min": 1, "cpus_max": 1, "mem_per_worker_mb": 0, "mem_fixed_mb": 0,
                "width": 1, "wait_ms": 0, "duration_ms": 1_000, "start_ms": 1_700_000_006_000u64,
                "est_ms": 1_000, "cpu_ms": 500, "exit": 0, "peak_mb": 100
            }),
        ];
        std::fs::write(
            &ev_path,
            lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
        )
        .unwrap();

        let (_, packets, _) = convert_events_jsonl_to_trace(&ev_path, None).unwrap();
        let task_ids: Vec<(&str, Option<&str>)> = packets
            .iter()
            .filter_map(|p| match &p.kind {
                WireKind::Frame {
                    frame: ClientFrame::Want(w),
                    ..
                } => Some((w.task.as_str(), w.task_id.as_deref())),
                _ => None,
            })
            .collect();
        assert_eq!(
            task_ids,
            vec![("good", Some("0123456789abcdef")), ("bad", None)]
        );
    }

    #[test]
    fn replay_preserves_mem_cap_mb_and_replays_legacy_logs_identically() {
        let dir = tempfile::tempdir().unwrap();
        let ev_path = dir.path().join("events-mem-cap.jsonl");
        let lines = [
            serde_json::json!({
                "t": 1_700_000_000_000u64, "kind": "server_start",
                "cpus_nominal": 32, "mem_budget_mb": 4_000,
                "sched": "group", "charge_rule": "v0_whole", "reserve": 0
            }),
            serde_json::json!({
                "t": 1_700_000_001_000u64, "kind": "sample",
                "cpus_nominal": 32, "cpus_pool": 32, "mem_budget_mb": 4_000,
                "mem_avail_mb": 4_000, "mem_backstop": false, "load1": 0.1, "pressure": "normal"
            }),
            // Legacy task event recorded by an older binary without mem_cap_mb: stays uncapped
            // (2413 + 19*83 = 3990 <= 4000 => granted w=19).
            serde_json::json!({
                "t": 1_700_000_004_000u64, "kind": "task",
                "run": "r", "task": "legacy_uncapped", "group": "g1", "class": "gate",
                "cpus_min": 1, "cpus_max": 32, "mem_per_worker_mb": 83, "mem_fixed_mb": 2413,
                "width": 19, "wait_ms": 0, "duration_ms": 2_000, "start_ms": 1_700_000_002_000u64,
                "est_ms": 2_000, "cpu_ms": 10_000, "exit": 0, "peak_mb": 2195
            }),
            // New task event with mem_cap_mb=3243: fits at full width w=32 with mem_mb=3243.
            serde_json::json!({
                "t": 1_700_000_009_000u64, "kind": "task",
                "run": "r", "task": "capped_wide", "group": "g2", "class": "gate",
                "cpus_min": 1, "cpus_max": 32, "mem_per_worker_mb": 83, "mem_fixed_mb": 2413,
                "mem_cap_mb": 3243, "mem_cap_bound": true,
                "width": 32, "wait_ms": 0, "duration_ms": 2_000, "start_ms": 1_700_000_007_000u64,
                "est_ms": 2_000, "cpu_ms": 10_000, "exit": 0, "peak_mb": 2195
            }),
        ];
        std::fs::write(
            &ev_path,
            lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
        )
        .unwrap();

        let (header, packets, truth) = convert_events_jsonl_to_trace(&ev_path, None).unwrap();
        let caps: Vec<(&str, Option<usize>)> = packets
            .iter()
            .filter_map(|p| match &p.kind {
                WireKind::Frame {
                    frame: ClientFrame::Want(w),
                    ..
                } => Some((w.task.as_str(), w.want.mem_cap)),
                _ => None,
            })
            .collect();
        assert_eq!(
            caps,
            vec![("legacy_uncapped", None), ("capped_wide", Some(3243))]
        );

        let (effects, report) =
            run_checked_replay(EngineState::from_header(&header), &packets, true, &truth);
        assert!(report.deterministic);
        assert!(report.invariant_violations.is_empty(), "{report:?}");
        let grants: Vec<(usize, usize)> = effects
            .iter()
            .filter_map(|eff| match eff {
                Effect::Send {
                    frame: crate::engine::wire::ServerFrame::GrantTask { cpus, mem_mb, .. },
                    ..
                } => Some((*cpus, *mem_mb)),
                _ => None,
            })
            .collect();
        assert_eq!(grants, vec![(19, 2413 + 19 * 83), (32, 3243)]);

        // Old input-log JSON without `mem_cap` in Want deserializes identically with `None`.
        let old_want: Want = serde_json::from_str(
            r#"{"cpu_min":1,"cpu_max":32,"mem_per_worker":83,"mem_fixed":2413}"#,
        )
        .unwrap();
        assert_eq!(old_want.mem_cap, None);
        let reserialized = serde_json::to_string(&old_want).unwrap();
        assert!(
            !reserialized.contains("mem_cap"),
            "uncapped Want serialization must omit mem_cap: {reserialized}"
        );
    }

    #[test]
    fn replay_reads_old_fifo_no_feedback_logs_without_args_source_unaffected() {
        let dir = tempfile::tempdir().unwrap();
        let ev_path = dir.path().join("events-old-defaults.jsonl");
        let lines = [
            serde_json::json!({
                "t": 1_700_000_000_000u64, "kind": "server_start",
                "version": "0.9.5", "protocol": 1, "pid": 42,
                "sched": "fifo", "charge_rule": "v1_peak", "feedback": false,
                "reserve": 1, "baseline": 0.0, "mem_budget_mb": 16_000,
                "cpus_nominal": 8, "cpus_pool": 8, "pool_reason": "nominal",
                "governed_share_floor": 4, "idle_exit_s": 600,
                "shrink_dwell": 5, "grow_dwell": 15, "band": 2, "ema_alpha": 0.095
            }),
            serde_json::json!({
                "t": 1_700_000_001_000u64, "kind": "sample",
                "cpus_nominal": 8, "cpus_pool": 8, "mem_budget_mb": 16_000,
                "mem_avail_mb": 16_000, "mem_backstop": false, "load1": 0.1, "pressure": "normal"
            }),
            serde_json::json!({
                "t": 1_700_000_004_000u64, "kind": "task",
                "run": "r", "task": "old_fifo_task", "group": "g1", "class": "gate",
                "cpus_min": 1, "cpus_max": 4, "mem_per_worker_mb": 0, "mem_fixed_mb": 500,
                "width": 4, "wait_ms": 0, "duration_ms": 2_000, "start_ms": 1_700_000_002_000u64,
                "est_ms": 2_000, "cpu_ms": 4_000, "exit": 0, "peak_mb": 200
            }),
        ];
        std::fs::write(
            &ev_path,
            lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
        )
        .unwrap();

        let (header, packets, truth) = convert_events_jsonl_to_trace(&ev_path, None).unwrap();
        assert_eq!(header.config.sched, SchedMode::Fifo);
        assert!(!header.config.feedback);

        let (_effects, report) =
            run_checked_replay(EngineState::from_header(&header), &packets, true, &truth);
        assert!(report.deterministic);
        assert!(report.invariant_violations.is_empty(), "{report:?}");
    }

    #[test]
    fn events_replay_keeps_tags_and_an_old_log_without_tags_still_replays() {
        let dir = tempfile::tempdir().unwrap();
        let ev_path = dir.path().join("events-tags.jsonl");
        let base = |task: &str, t: u64| {
            serde_json::json!({
                "t": t, "kind": "task",
                "run": "r", "task": task, "group": task, "class": "gate",
                "cpus_min": 1, "cpus_max": 1, "mem_per_worker_mb": 0, "mem_fixed_mb": 0,
                "width": 1, "wait_ms": 0, "duration_ms": 1_000, "start_ms": t - 1_000,
                "est_ms": 1_000, "cpu_ms": 500, "exit": 0, "peak_mb": 100
            })
        };
        let old = base("old", 1_700_000_005_000);
        let mut tagged = base("tagged", 1_700_000_007_000);
        tagged["tags"] = serde_json::json!({"job": "7", "pr": "12"});
        tagged["repo"] = "acme/app".into();
        let mut bad = base("bad", 1_700_000_009_000);
        bad["tags"] = serde_json::json!({"BAD KEY": "x"});
        bad["repo"] = "https://github.com/acme/app".into();
        std::fs::write(
            &ev_path,
            [old, tagged, bad]
                .iter()
                .map(|v| format!("{v}\n"))
                .collect::<String>(),
        )
        .unwrap();

        let (_, packets, _) = convert_events_jsonl_to_trace(&ev_path, None).unwrap();
        let tags: Vec<(String, Vec<(String, String)>)> = packets
            .iter()
            .filter_map(|p| match &p.kind {
                WireKind::Frame {
                    frame: ClientFrame::Want(w),
                    ..
                } => Some((
                    w.task.clone(),
                    w.tags.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                )),
                _ => None,
            })
            .collect();
        let repos: Vec<Option<String>> = packets
            .iter()
            .filter_map(|p| match &p.kind {
                WireKind::Frame {
                    frame: ClientFrame::Want(w),
                    ..
                } => Some(w.repo.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(repos, vec![None, Some("acme/app".into()), None]);
        let kv = |k: &str, v: &str| (k.to_string(), v.to_string());
        assert_eq!(
            tags,
            vec![
                ("old".into(), vec![]),
                ("tagged".into(), vec![kv("job", "7"), kv("pr", "12")]),
                ("bad".into(), vec![]),
            ]
        );
    }

    #[test]
    fn replay_preserves_optional_swap_telemetry_and_accepts_legacy_sample_and_input_logs() {
        let dir = tempfile::tempdir().unwrap();
        let ev_path = dir.path().join("events-2026-12.jsonl");
        let lines = [
            serde_json::json!({
                "t": 1_700_000_000_000u64, "kind": "sample",
                "cpus_nominal": 4, "cpus_pool": 4, "mem_budget_mb": 8000,
                "cores_busy": 0.5, "cores_ours": 0.0, "cores_yielding": 0.0,
                "mem_avail_mb": 6000, "mem_backstop": false, "load1": 0.5, "pressure": "normal"
            }),
            serde_json::json!({
                "t": 1_700_000_010_000u64, "kind": "sample",
                "cpus_nominal": 4, "cpus_pool": 4, "mem_budget_mb": 8000,
                "cores_busy": 0.5, "cores_ours": 0.0, "cores_yielding": 0.0,
                "mem_avail_mb": 6000, "mem_backstop": false, "load1": 0.5, "pressure": "normal",
                "swap_used_bytes": 1_048_576u64
            }),
            serde_json::json!({
                "t": 1_700_000_020_000u64, "kind": "sample",
                "cpus_nominal": 4, "cpus_pool": 4, "mem_budget_mb": 8000,
                "cores_busy": 0.5, "cores_ours": 0.0, "cores_yielding": 0.0,
                "mem_avail_mb": 6000, "mem_backstop": false, "load1": 0.5, "pressure": "normal",
                "swap_used_bytes": 2_097_152u64,
                "swap_in_bytes_per_sec": 4096.0,
                "swap_out_bytes_per_sec": -10.0
            }),
        ];
        std::fs::write(
            &ev_path,
            lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
        )
        .unwrap();

        let (header, packets, _) = convert_events_jsonl_to_trace(&ev_path, None).unwrap();
        let swaps: Vec<(Option<u64>, Option<f64>, Option<f64>)> = packets
            .iter()
            .filter_map(|p| match &p.kind {
                WireKind::Sampled { sample, .. } => Some((
                    sample.swap_used_bytes,
                    sample.swap_in_bytes_per_sec,
                    sample.swap_out_bytes_per_sec,
                )),
                _ => None,
            })
            .collect();
        assert_eq!(
            swaps,
            vec![
                (None, None, None),
                (Some(1_048_576), None, None),
                (Some(2_097_152), Some(4096.0), Some(-10.0)),
            ]
        );
        // `convert_events_jsonl_to_trace` keeps the raw `-10.0` rate in the converted packet;
        // stepping through the engine drops negative swap rates to `None` in emitted samples.
        let (effs, _) = run_checked_replay(
            EngineState::from_header(&header),
            &packets,
            true,
            &HashMap::new(),
        );
        let replayed_swaps: Vec<(Option<u64>, Option<f64>, Option<f64>)> = effs
            .iter()
            .filter_map(|e| match e {
                Effect::Record { record } => match record.as_ref() {
                    crate::engine::effect::EventRecord::Sample(sr) => Some((
                        sr.swap_used_bytes,
                        sr.swap_in_bytes_per_sec,
                        sr.swap_out_bytes_per_sec,
                    )),
                    _ => None,
                },
                _ => None,
            })
            .collect();
        assert_eq!(
            replayed_swaps,
            vec![
                (None, None, None),
                (Some(1_048_576), None, None),
                (Some(2_097_152), Some(4096.0), None),
            ]
        );
        let ev_report = replay_events_file(&ev_path, None).unwrap();
        assert!(ev_report.deterministic && ev_report.invariant_violations.is_empty());

        // Legacy inputs-*.jsonl whose `sampled` packet omits swap_* fields still replays cleanly.
        let cfg = EngineConfig::new(4, 8000);
        let header = ServerStartHeader {
            trace_schema_version: TRACE_SCHEMA_VERSION,
            scheduler_version: "0.11.2".into(),
            charge_rule: cfg.charge_rule,
            start_wall_ms: 1_700_000_000_000,
            config: cfg,
        };
        let legacy_pkt = serde_json::json!({
            "seq": 1, "batch_id": 1, "mono_ms": 1000, "wall_ms": 1_700_000_001_000u64,
            "kind": {
                "type": "sampled",
                "op": 1,
                "sample": {
                    "dt_ms": 1000, "busy_mc": 0, "ours_mc": 0, "yielding_mc": 0,
                    "per_root": [], "mem_avail_mb": 6000, "mem_pressure": false,
                    "pressure_label": "normal", "load1": 0.2, "psi_cpu_pct": null,
                    "run_liveness": []
                }
            }
        });
        let in_path = dir.path().join("inputs-legacy.jsonl");
        std::fs::write(
            &in_path,
            format!(
                "{}\n{}\n",
                serde_json::to_string(&header).unwrap(),
                legacy_pkt
            ),
        )
        .unwrap();
        let in_report = replay_inputs_file(&in_path).unwrap();
        assert!(
            in_report.deterministic
                && in_report.malformed_lines == 0
                && in_report.invariant_violations.is_empty(),
            "{in_report:?}"
        );
    }
}
