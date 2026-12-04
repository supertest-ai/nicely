//! Per-instance input logging, opt-in OTLP-JSON trace export, and offline replay (ADR 0001 §6).
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

use crate::engine::effect::Effect;
use crate::engine::types::{
    ConnId, EngineConfig, OpId, PriorityClass, SchedMode, ServerStartHeader, TRACE_SCHEMA_VERSION,
};
use crate::engine::wire::{ClientFrame, MachineSample, WantFrame, WireKind, WirePacket};
use crate::engine::{self, EngineState};
use crate::pool::{ChargeRule, Want};

const INPUT_RETENTION_DAYS: u64 = 14;
const MAX_LINE_BYTES: usize = 64 * 1024;

/// Format UTC `YYYY-MM-DD` from epoch milliseconds (Hinnant's civil date algorithm).
pub fn utc_date_str(wall_ms: u64) -> String {
    let z = (wall_ms / 86_400_000) as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + (m <= 2) as i64;
    let d = doy - (153 * mp + 2) / 5 + 1;
    format!("{y:04}-{m:02}-{d:02}")
}

/// Per-instance append-only `inputs-YYYY-MM-DD-<pid>-<instance_id>.jsonl` writer.
pub struct InputLogWriter {
    dir: PathBuf,
    last_prune_wall_ms: u64,
    file: Option<File>,
    #[cfg(test)]
    pub path: Option<PathBuf>,
    pub gap_count: u64,
}

impl InputLogWriter {
    pub fn open(dir: &Path, instance_id: &str, header: &ServerStartHeader) -> Self {
        prune_old_inputs(dir);
        let date = utc_date_str(header.start_wall_ms);
        let pid = std::process::id();
        let path = dir.join(format!("inputs-{date}-{pid}-{instance_id}.jsonl"));
        let opened = std::fs::create_dir_all(dir).and_then(|_| {
            OpenOptions::new()
                .create(true)
                .append(true)
                .mode(0o600)
                .open(&path)
        });
        let mut writer = match opened {
            Ok(f) => Self {
                dir: dir.to_path_buf(),
                last_prune_wall_ms: header.start_wall_ms,
                file: Some(f),
                #[cfg(test)]
                path: Some(path),
                gap_count: 0,
            },
            Err(_) => Self {
                dir: dir.to_path_buf(),
                last_prune_wall_ms: header.start_wall_ms,
                file: None,
                #[cfg(test)]
                path: None,
                gap_count: 1,
            },
        };
        if let Ok(line) = serde_json::to_string(header) {
            writer.write_raw(&line);
        }
        writer
    }

    pub fn record_packet(&mut self, pkt: &WirePacket) {
        // Periodically enforce 14-day retention while a long-lived daemon stays running.
        if pkt.wall_ms.saturating_sub(self.last_prune_wall_ms) >= 3_600_000 {
            self.last_prune_wall_ms = pkt.wall_ms;
            prune_old_inputs(&self.dir);
        }
        if self.file.is_none() {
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
        if let Some(f) = self.file.as_mut() {
            let mut buf = Vec::with_capacity(line.len() + 1);
            buf.extend_from_slice(line.as_bytes());
            buf.push(b'\n');
            if f.write_all(&buf).is_err() {
                self.gap_count += 1;
            }
        }
    }
}

fn prune_old_inputs(dir: &Path) {
    let cutoff = SystemTime::now()
        .checked_sub(Duration::from_secs(INPUT_RETENTION_DAYS * 86_400))
        .unwrap_or(UNIX_EPOCH);
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let s = name.to_string_lossy();
        if s.starts_with("inputs-")
            && s.ends_with(".jsonl")
            && let Ok(meta) = entry.metadata()
            && let Ok(modified) = meta.modified()
            && modified < cutoff
        {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

// ---------------------------------------------------------------- Opt-in OTLP-JSON tracing subscriber

struct ActiveSpan {
    name: &'static str,
    trace_id: String,
    span_id: String,
    parent_span_id: String,
    start_unix_ns: u128,
    attrs: Vec<(String, String)>,
}

struct AttrVisitor<'a>(&'a mut Vec<(String, String)>);

impl tracing::field::Visit for AttrVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let mut s = format!("{value:?}");
        if s.len() > 256 {
            s.truncate(256);
        }
        self.0.push((field.name().to_string(), s));
    }

    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.push((field.name().to_string(), value.to_string()));
    }

    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.0.push((field.name().to_string(), value.to_string()));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        let s = if value.len() > 256 {
            &value[..256]
        } else {
            value
        };
        self.0.push((field.name().to_string(), s.to_string()));
    }
}

/// Minimal OTLP-JSON file subscriber activated only when `NICELY_OTEL_TRACES_FILE` is set.
pub struct OtlpFileSubscriber {
    file: Mutex<File>,
    next_id: AtomicU64,
    trace_prefix: u64,
    spans: Mutex<HashMap<u64, ActiveSpan>>,
    current: Mutex<Vec<u64>>,
}

impl OtlpFileSubscriber {
    pub fn try_install_from_env() -> bool {
        let Some(path) = std::env::var_os("NICELY_OTEL_TRACES_FILE") else {
            return false;
        };
        let path = PathBuf::from(path);
        if path.as_os_str().is_empty() {
            return false;
        }
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }
        let Ok(file) = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&path)
        else {
            return false;
        };
        let trace_prefix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64);
        let sub = Self {
            file: Mutex::new(file),
            next_id: AtomicU64::new(1),
            trace_prefix,
            spans: Mutex::new(HashMap::new()),
            current: Mutex::new(Vec::new()),
        };
        tracing::subscriber::set_global_default(sub).is_ok()
    }
}

fn unix_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

impl Subscriber for OtlpFileSubscriber {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_span() && matches!(metadata.name(), "engine.step" | "runtime.effect")
    }

    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        let raw_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut fields = Vec::new();
        attrs.record(&mut AttrVisitor(&mut fields));

        let parent_raw = self.current.lock().ok().and_then(|st| st.last().copied());
        let (trace_id, parent_span_id) = parent_raw
            .and_then(|pid| {
                self.spans
                    .lock()
                    .ok()
                    .and_then(|m| m.get(&pid).map(|p| (p.trace_id.clone(), p.span_id.clone())))
            })
            .unwrap_or_else(|| {
                (
                    format!("{:016x}{:016x}", self.trace_prefix, raw_id),
                    String::new(),
                )
            });

        let span = ActiveSpan {
            name: attrs.metadata().name(),
            trace_id,
            span_id: format!("{raw_id:016x}"),
            parent_span_id,
            start_unix_ns: unix_ns(),
            attrs: fields,
        };
        if let Ok(mut map) = self.spans.lock() {
            map.insert(raw_id, span);
        }
        Id::from_u64(raw_id)
    }

    fn record(&self, span: &Id, values: &Record<'_>) {
        if let Ok(mut map) = self.spans.lock()
            && let Some(s) = map.get_mut(&span.into_u64())
        {
            values.record(&mut AttrVisitor(&mut s.attrs));
        }
    }

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, _event: &Event<'_>) {}

    fn enter(&self, span: &Id) {
        if let Ok(mut st) = self.current.lock() {
            st.push(span.into_u64());
        }
    }

    fn exit(&self, span: &Id) {
        if let Ok(mut st) = self.current.lock()
            && let Some(pos) = st.iter().rposition(|&x| x == span.into_u64())
        {
            st.remove(pos);
        }
    }

    fn try_close(&self, id: Id) -> bool {
        let Some(span) = self
            .spans
            .lock()
            .ok()
            .and_then(|mut m| m.remove(&id.into_u64()))
        else {
            return true;
        };
        let end_ns = unix_ns();
        let attrs: Vec<serde_json::Value> = span
            .attrs
            .into_iter()
            .map(|(k, v)| {
                serde_json::json!({
                    "key": k,
                    "value": { "stringValue": v }
                })
            })
            .collect();
        let payload = serde_json::json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [{
                        "key": "service.name",
                        "value": { "stringValue": "nicely" }
                    }]
                },
                "scopeSpans": [{
                    "scope": { "name": "nicely.engine" },
                    "spans": [{
                        "traceId": span.trace_id,
                        "spanId": span.span_id,
                        "parentSpanId": span.parent_span_id,
                        "name": span.name,
                        "startTimeUnixNano": span.start_unix_ns.to_string(),
                        "endTimeUnixNano": end_ns.to_string(),
                        "attributes": attrs,
                    }]
                }]
            }]
        });
        if let Ok(line) = serde_json::to_string(&payload)
            && line.len() <= MAX_LINE_BYTES
            && let Ok(mut f) = self.file.lock()
        {
            let _ = writeln!(f, "{line}");
        }
        true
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
    let header: ServerStartHeader = serde_json::from_str(&first)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("bad header: {e}")))?;

    let mut packets = Vec::new();
    let mut input_log_gaps = 0usize;
    let mut malformed_lines = 0usize;
    let mut seq_gaps = 0usize;
    let mut expected_seq = 1;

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
    let (eff1, report) = run_checked_replay(header.clone(), &packets, false, &HashMap::new());
    let (_, eff2_batches) = engine::replay(&header, &packets);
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
    let mut reserve: Option<usize> = None;
    let mut feedback = false;
    let mut sched = SchedMode::Group;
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
                reserve = v
                    .get("reserve")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                feedback = v.get("feedback").and_then(|x| x.as_bool()).unwrap_or(false);
                sched = match v.get("sched").and_then(|x| x.as_str()) {
                    Some("fifo") => SchedMode::Fifo,
                    Some("easy") => SchedMode::Easy,
                    _ => SchedMode::Group,
                };
            }
            Some("sample") if cpus_nominal.is_none() => {
                cpus_nominal = v
                    .get("cpus_nominal")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
                mem_budget_mb = v
                    .get("mem_budget_mb")
                    .and_then(|x| x.as_u64())
                    .map(|x| x as usize);
            }
            _ => {}
        }
        raw_events.push(RawEvent { t, v });
    }

    let base_wall = start_wall_ms.unwrap_or(0);
    let cpus = cpus_nominal.unwrap_or(8).max(1);
    let mem_budget = mem_budget_mb.unwrap_or(16_000).max(1);
    let mut cfg = EngineConfig::new(cpus, mem_budget);
    cfg.sched = sched;
    cfg.feedback = feedback;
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
                        fifo_free_hint: Vec::new(),
                        mem_avail_mb,
                        mem_pressure,
                        pressure_label,
                        load1,
                        psi_cpu_pct,
                        run_liveness: Vec::new(),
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
    let (eff1, report) = run_checked_replay(header.clone(), &packets, true, &truth);
    let (eff2, _) = run_checked_replay(header, &packets, true, &truth);
    let deterministic = serde_json::to_vec(&eff1).ok() == serde_json::to_vec(&eff2).ok();
    Ok(ReplayReport {
        deterministic,
        ..report
    })
}

fn run_checked_replay(
    header: ServerStartHeader,
    packets: &[WirePacket],
    approximate: bool,
    recorded_truth: &HashMap<ConnId, usize>,
) -> (Vec<Effect>, ReplayReport) {
    let charge_rule = header.config.charge_rule;
    let mut state = EngineState::new(header.config, header.start_wall_ms);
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
    fn input_log_roundtrips_through_replay_deterministically() {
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
        let mut writer = InputLogWriter::open(&dir, "test-1", &header);
        let log_path = writer.path.clone().expect("opened");
        let mut packets = vec![
            WirePacket {
                seq: 1,
                batch_id: 1,
                mono_ms: 0,
                wall_ms: 1_700_000_000_000,
                kind: WireKind::ConnOpened {
                    conn: ConnId(1),
                    peer: None,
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
                        },
                        class: PriorityClass::Gate,
                        est_ms: 5_000,
                        group: "g1".into(),
                        task: "t1".into(),
                        run: "r1".into(),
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
        };
        for (offset, mut packet) in [opened, request, disconnect].into_iter().enumerate() {
            packet.seq = 5 + offset as u64;
            packet.batch_id = 5;
            packet.mono_ms = 600;
            packet.wall_ms = header.start_wall_ms + 600;
            packets.push(packet);
        }
        for p in &packets {
            writer.record_packet(p);
        }
        drop(writer);

        let report = replay_inputs_file(&log_path).unwrap();
        assert!(report.deterministic);
        assert!(!report.approximate);
        assert_eq!(report.tasks_granted, 1);
        assert_eq!(report.batches, 5);
        assert!(report.invariant_violations.is_empty());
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
}
