//! Per-instance input logging and offline replay (ADR 0001 §6).
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::engine::effect::Effect;
use crate::engine::types::{
    ConnId, EngineConfig, OpId, PriorityClass, SchedMode, ServerStartHeader, TRACE_SCHEMA_VERSION,
    UserId,
};
use crate::engine::wire::{ClientFrame, MachineSample, WantFrame, WireKind, WirePacket};
use crate::engine::{self, EngineState};
use crate::pool::{ChargeRule, Want};

const INPUT_RETENTION_DAYS: u64 = 14;
const MAX_LINE_BYTES: usize = 64 * 1024;
const SEGMENT_MS: u64 = 3_600_000;
const SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const ROTATION_RETRY_MS: u64 = 60_000;
const CHECKPOINT_SCHEMA_VERSION: u32 = 2;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum HeaderKind {
    Checkpoint,
}

// The state payload is private to the engine. Bump checkpoint_schema_version if its
// encoding changes incompatibly, independent of the WirePacket schema.
#[derive(Serialize, Deserialize)]
struct Checkpoint<S> {
    kind: HeaderKind,
    checkpoint_schema_version: u32,
    trace_schema_version: u32,
    scheduler_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_revision: Option<String>,
    instance_id: String,
    captured_wall_ms: u64,
    next_seq: u64,
    state: S,
}

/// Format UTC `YYYY-MM-DD` from epoch milliseconds.
pub fn utc_date_str(wall_ms: u64) -> String {
    let (y, m, d) = crate::events::civil_from_days((wall_ms / 86_400_000) as i64);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Append-only input segments cut between scheduler batches.
pub struct InputLogWriter {
    dir: PathBuf,
    /// Mode of new segments: `0640` for a system server's group (ADR 0002 §7), else `0600`.
    file_mode: u32,
    instance_id: String,
    active: Option<(File, PathBuf)>,
    segment_start_ms: u64,
    segment_bytes: u64,
    last_prune_ms: u64,
    retry_after_ms: u64,
    gap_count: u64,
}

impl InputLogWriter {
    pub fn new(dir: &Path, file_mode: u32, instance_id: String) -> Self {
        prune_old_inputs(dir, None);
        Self {
            dir: dir.to_path_buf(),
            file_mode,
            instance_id,
            active: None,
            segment_start_ms: 0,
            segment_bytes: 0,
            last_prune_ms: 0,
            retry_after_ms: 0,
            gap_count: 0,
        }
    }

    pub fn record_batch(&mut self, state: &EngineState, batch: &[WirePacket]) {
        let Some(first) = batch.first() else {
            return;
        };
        let now = first.mono_ms;
        let due = self.active.is_none()
            || now.saturating_sub(self.segment_start_ms) >= SEGMENT_MS
            || self.segment_bytes >= SEGMENT_BYTES;
        if due && now >= self.retry_after_ms {
            if let Err(err) = self.start_segment(state, first) {
                eprintln!("nicely: could not start input trace segment: {err}");
                self.retry_after_ms = now.saturating_add(ROTATION_RETRY_MS);
            } else {
                self.segment_start_ms = now;
                self.segment_bytes = 0;
            }
        }
        if now.saturating_sub(self.last_prune_ms) >= SEGMENT_MS {
            self.last_prune_ms = now;
            prune_old_inputs(
                &self.dir,
                self.active.as_ref().map(|(_, path)| path.as_path()),
            );
        }
        for pkt in batch {
            self.record_packet(pkt);
        }
    }

    fn start_segment(&mut self, state: &EngineState, first: &WirePacket) -> io::Result<()> {
        let checkpoint = Checkpoint {
            kind: HeaderKind::Checkpoint,
            checkpoint_schema_version: CHECKPOINT_SCHEMA_VERSION,
            trace_schema_version: TRACE_SCHEMA_VERSION,
            scheduler_version: env!("CARGO_PKG_VERSION").into(),
            source_revision: option_env!("GITHUB_SHA").map(str::to_owned),
            instance_id: self.instance_id.clone(),
            captured_wall_ms: first.wall_ms,
            next_seq: first.seq,
            state,
        };
        let date = utc_date_str(first.wall_ms);
        let path = self.dir.join(format!(
            "inputs-{date}-{}-{}.jsonl",
            self.instance_id, first.seq
        ));
        let mut header = serde_json::to_vec(&checkpoint)?;
        header.push(b'\n');
        let pending = path.with_extension("tmp");
        std::fs::create_dir_all(&self.dir)?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(self.file_mode)
            .open(&pending)?;
        let publish = file
            .write_all(&header)
            .and_then(|()| std::fs::rename(&pending, &path));
        if let Err(err) = publish {
            let _ = std::fs::remove_file(&pending);
            return Err(err);
        }
        self.active = Some((file, path));
        Ok(())
    }

    fn record_packet(&mut self, pkt: &WirePacket) {
        if self.active.is_none() {
            return;
        }
        match serde_json::to_string(pkt) {
            Ok(line) if line.len() <= MAX_LINE_BYTES => self.write_raw(&line),
            Ok(_) => {
                // Bounded line payload: emit an explicit truncation gap marker rather than an unbounded line.
                let marker = serde_json::json!({
                    "input_log_gap": "oversized_packet",
                    "seq": pkt.seq,
                    "batch_id": pkt.batch_id,
                    "mono_ms": pkt.mono_ms,
                    "wall_ms": pkt.wall_ms,
                });
                self.gap_count += 1;
                self.write_raw(&marker.to_string());
            }
            Err(_) => {
                self.gap_count += 1;
            }
        }
    }

    fn write_raw(&mut self, line: &str) {
        if let Some((f, _)) = self.active.as_mut() {
            let mut buf = Vec::with_capacity(line.len() + 1);
            buf.extend_from_slice(line.as_bytes());
            buf.push(b'\n');
            if f.write_all(&buf).is_err() {
                self.gap_count += 1;
            } else {
                self.segment_bytes = self.segment_bytes.saturating_add(buf.len() as u64);
            }
        }
    }
}

fn prune_old_inputs(dir: &Path, active_path: Option<&Path>) {
    let cutoff = SystemTime::now()
        .checked_sub(Duration::from_secs(INPUT_RETENTION_DAYS * 86_400))
        .unwrap_or(UNIX_EPOCH);
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let s = name.to_string_lossy();
        if s.starts_with("inputs-")
            && s.ends_with(".jsonl")
            && active_path != Some(entry.path().as_path())
            && let Ok(meta) = entry.metadata()
            && let Ok(modified) = meta.modified()
            && modified < cutoff
        {
            let _ = std::fs::remove_file(entry.path());
        }
    }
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
    let f = File::open(path)?;
    let reader = BufReader::new(f);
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

fn read_input_start(first: &str) -> io::Result<(EngineState, u64)> {
    let bad_header = |err| io::Error::new(io::ErrorKind::InvalidData, format!("bad header: {err}"));
    let value: serde_json::Value = serde_json::from_str(first).map_err(bad_header)?;
    if value.get("kind").is_none() {
        let header: ServerStartHeader = serde_json::from_value(value).map_err(bad_header)?;
        return Ok((EngineState::from_header(&header), 1));
    }
    if value["checkpoint_schema_version"].as_u64() != Some(CHECKPOINT_SCHEMA_VERSION.into())
        || value["trace_schema_version"].as_u64() != Some(TRACE_SCHEMA_VERSION.into())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported input checkpoint schema",
        ));
    }
    let checkpoint: Checkpoint<EngineState> = serde_json::from_value(value).map_err(bad_header)?;
    if checkpoint.next_seq == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid checkpoint sequence",
        ));
    }
    Ok((checkpoint.state, checkpoint.next_seq))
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
            let container_mem_mb =
                ev.v.get("container_mem_mb")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(0) as usize;
            let container_mem_per_worker_mb =
                ev.v.get("container_mem_per_worker_mb")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(0) as usize;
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
                        thread: ev
                            .v
                            .get("thread")
                            .and_then(|x| x.as_str())
                            .map(str::to_string),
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
                        enforce: ev
                            .v
                            .get("enforce")
                            .and_then(|x| x.as_str())
                            .map(str::to_string),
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
            let busy_mc = (ev
                .v
                .get("cores_busy")
                .and_then(|x| x.as_f64())
                .unwrap_or(0.0)
                * 1000.0)
                .round()
                .max(0.0) as u64;
            let ours_mc = (ev
                .v
                .get("cores_ours")
                .and_then(|x| x.as_f64())
                .unwrap_or(0.0)
                * 1000.0)
                .round()
                .max(0.0) as u64;
            let yielding_mc = (ev
                .v
                .get("cores_yielding")
                .and_then(|x| x.as_f64())
                .unwrap_or(0.0)
                * 1000.0)
                .round()
                .max(0.0) as u64;
            let mem_avail_mb =
                ev.v.get("mem_avail_mb")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(mem_budget as u64) as usize;
            let mem_pressure =
                ev.v.get("mem_backstop")
                    .and_then(|x| x.as_bool())
                    .unwrap_or(false);
            let load1 = ev.v.get("load1").and_then(|x| x.as_f64()).unwrap_or(0.0);
            let psi_cpu_pct = ev.v.get("psi_cpu_pct").and_then(|x| x.as_f64());
            let pressure_label =
                ev.v.get("pressure")
                    .and_then(|x| x.as_str())
                    .unwrap_or("normal")
                    .to_string();

            timeline.push((
                ev.t,
                6,
                WireKind::Sampled {
                    op: OpId(0),
                    sample: MachineSample {
                        dt_ms: 1000,
                        busy_mc,
                        ours_mc,
                        yielding_mc,
                        per_root: Vec::new(),
                        mem_avail_mb,
                        mem_ceiling_mb,
                        container_vm_mem_mb: ev
                            .v
                            .get("container_vm_mem_mb")
                            .and_then(|x| x.as_u64())
                            .map(|x| x as usize),
                        daemon_mem_mb: None,
                        daemon_anon_mb: ev.v.get("daemon_anon_mb").and_then(|x| x.as_u64()),
                        mem_pressure,
                        pressure_label,
                        load1,
                        psi_cpu_pct,
                        run_liveness: Vec::new(),
                        slice_mem_supported: false,
                    },
                },
            ));
        }
    }

    // Normalize earliest timestamp after arrival reconstruction so mono_ms starts at 0.
    let min_wall = timeline
        .iter()
        .map(|(w, _, _)| *w)
        .min()
        .unwrap_or(base_wall);
    timeline.sort_by_key(|(w, order, _)| (*w, *order));

    let mut header = header;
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

    Ok((header, packets, recorded_task_truth))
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
    fn rotated_input_log_resumes_an_active_grant_and_preserves_batches() {
        let dir = std::env::temp_dir().join(format!("nicely-inlog-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = EngineConfig::new(4, 4000);
        let header = ServerStartHeader {
            trace_schema_version: 1,
            scheduler_version: "0.5.0".into(),
            charge_rule: cfg.charge_rule,
            start_wall_ms: 1_700_000_000_000,
            config: cfg,
        };
        let mut writer = InputLogWriter::new(&dir, 0o600, "test-1".into());
        let mut packets = vec![
            WirePacket {
                seq: 1,
                batch_id: 1,
                mono_ms: 0,
                wall_ms: 1_700_000_000_000,
                kind: WireKind::ConnOpened {
                    conn: ConnId(1),
                    peer: None,
                    user: None,
                },
            },
            WirePacket {
                seq: 2,
                batch_id: 2,
                mono_ms: 10,
                wall_ms: 1_700_000_000_010,
                kind: WireKind::Frame {
                    conn: ConnId(1),
                    frame: ClientFrame::Want(Box::new(WantFrame {
                        want: Want {
                            cpu_min: 1,
                            cpu_max: 2,
                            mem_per_worker: 100,
                            mem_fixed: 0,
                            mem_cap: None,
                        },
                        class: PriorityClass::Gate,
                        est_ms: 5_000,
                        group: "g1".into(),
                        task: "t1".into(),
                        run: "r1".into(),
                        thread: None,
                        task_id: None,
                        tags: Default::default(),
                        repo: None,
                        pid: None,
                        enforce: None,
                        hist_mb: None,
                        hist_cores: None,
                        hist_cap: None,
                        hist_peak_mc: None,
                        model: Vec::new(),
                        wait_updates: false,
                        container_mem_mb: 0,
                        container_mem_per_worker_mb: 0,
                        unmeasured: false,
                        unscoped: false,
                        arrived_ms: None,
                    })),
                },
            },
            WirePacket {
                seq: 3,
                batch_id: 3,
                mono_ms: 500,
                wall_ms: 1_700_000_000_500,
                kind: WireKind::Frame {
                    conn: ConnId(1),
                    frame: ClientFrame::Done,
                },
            },
            WirePacket {
                seq: 4,
                batch_id: 4,
                mono_ms: 510,
                wall_ms: 1_700_000_000_510,
                kind: WireKind::ConnClosed { conn: ConnId(1) },
            },
        ];
        // A second client disconnects in the same batch as its request.
        // Splitting this batch would produce an extra grant.
        let mut request = packets[1].clone();
        let WireKind::Frame { conn, .. } = &mut request.kind else {
            unreachable!();
        };
        *conn = ConnId(2);
        let mut disconnect = packets[3].clone();
        disconnect.kind = WireKind::ConnClosed { conn: ConnId(2) };
        let mut opened = packets[0].clone();
        opened.kind = WireKind::ConnOpened {
            conn: ConnId(2),
            peer: None,
            user: None,
        };
        for (offset, mut packet) in [opened, request, disconnect].into_iter().enumerate() {
            packet.seq = 5 + offset as u64;
            packet.batch_id = 5;
            packet.mono_ms = 600;
            packet.wall_ms = header.start_wall_ms + 600;
            packets.push(packet);
        }
        // Let the clock cross the segment boundary with the first task still granted.
        for packet in &mut packets[2..] {
            packet.mono_ms += SEGMENT_MS;
            packet.wall_ms += SEGMENT_MS;
        }
        let mut state = EngineState::from_header(&header);
        writer.record_batch(&state, &packets[..1]);
        engine::step_batch(&mut state, &packets[..1]);
        writer.record_batch(&state, &packets[1..2]);
        engine::step_batch(&mut state, &packets[1..2]);
        let original = writer.active.as_ref().unwrap().1.clone();
        let at_cut = state.clone();
        for batch in [&packets[2..3], &packets[3..4], &packets[4..]] {
            writer.record_batch(&state, batch);
            engine::step_batch(&mut state, batch);
        }
        let rotated = writer.active.as_ref().unwrap().1.clone();
        drop(writer);

        let report = replay_inputs_file(&original).unwrap();
        assert!(report.deterministic);
        assert!(!report.approximate);
        assert_eq!(report.tasks_granted, 1);
        assert_eq!(report.batches, 2);

        let report = replay_inputs_file(&rotated).unwrap();
        assert!(report.deterministic);
        assert!(!report.approximate);
        assert_eq!(report.tasks_granted, 0);
        assert_eq!(report.batches, 3);
        assert!(report.invariant_violations.is_empty());

        let body = std::fs::read_to_string(rotated).unwrap();
        let (first, _) = body.split_once('\n').unwrap();
        let (restored, next_seq) = read_input_start(first).unwrap();
        assert_eq!(next_seq, packets[2].seq);
        assert_eq!(restored, at_cut);
        let (expected, effects) = engine::replay(&header, &packets);
        let (actual, suffix) = engine::replay_from_state(restored, &packets[2..]);
        assert_eq!(actual, expected);
        assert_eq!(
            serde_json::to_vec(&suffix).unwrap(),
            serde_json::to_vec(&effects[2..]).unwrap()
        );

        let legacy = dir.join("legacy.jsonl");
        let mut file = File::create(&legacy).unwrap();
        writeln!(file, "{}", serde_json::to_string(&header).unwrap()).unwrap();
        for packet in &packets {
            writeln!(file, "{}", serde_json::to_string(packet).unwrap()).unwrap();
        }
        let report = replay_inputs_file(&legacy).unwrap();
        assert!(report.deterministic && !report.approximate);
        assert_eq!(report.tasks_granted, 1);
        assert_eq!(report.batches, 5);
        let _ = std::fs::remove_dir_all(&dir);
    }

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
                "container_mem_mb": 2000,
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
        // floor(0.75 * (21334 - 8192)) = 9856 MB while a container task runs; task `a` books client
        // 7000 on host (cmem_host=0) and 2000 on VM (cmem_vm=2000), fitting without oversize clamping.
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
}
