//! Offline export of closed input segments through the privacy boundary in [`super::scrub`]
//! (docs/replay-export.md). Writes only locally; uploading is a separate exporter's job.
use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime};

use serde::Serialize;
use serde_json::{Value, json};

use super::input_log::{SEGMENT_BYTES, SEGMENT_MS, utc_date_str, writer_exited};
use super::scrub::{Scrubber, blank_text, is_instance_id};
use super::{Checkpoint, MAX_LINE_BYTES, parse_checkpoint};
use crate::engine::effect::Effect;
use crate::engine::wire::{ServerFrame, WirePacket};
use crate::engine::{self, EngineState};

/// A segment rotates at [`SEGMENT_BYTES`] plus one batch; a file far past that is not one.
const MAX_SEGMENT_BYTES: u64 = 4 * SEGMENT_BYTES;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportStatus {
    /// Every record exported, and replaying the export makes the original's decisions.
    Exact,
    /// Replay makes the same decisions, but the export has gaps: ones the source had, or records
    /// the boundary refused, each written as a gap marker.
    Approximate,
    /// Nothing written: see `reason`.
    Refused,
}

/// One line of `nicely replay-export`'s output. Names files, never their directories, and
/// gives fixed reasons, never record content.
#[derive(Debug, Serialize)]
pub struct SegmentExport {
    pub source: String,
    pub output: Option<String>,
    pub status: ExportStatus,
    pub reason: Option<&'static str>,
    pub packets: usize,
    pub batches: usize,
    /// Records the boundary refused, each replaced by a gap marker.
    pub dropped_records: usize,
    pub input_log_gaps: usize,
    pub malformed_lines: usize,
    pub seq_gaps: usize,
    pub decisions_equivalent: bool,
    pub state_equivalent: bool,
}

/// Exports `paths` (default: every closed segment in `state_dir`) into `out_dir`.
pub fn export_segments(
    state_dir: &Path,
    out_dir: &Path,
    paths: &[PathBuf],
) -> io::Result<Vec<SegmentExport>> {
    let mut scrubber = Scrubber::for_host(state_dir)?;
    let paths = if paths.is_empty() {
        closed_segments(state_dir)
    } else {
        paths.to_vec()
    };
    Ok(paths
        .iter()
        .map(|p| export_segment(p, out_dir, &mut scrubber))
        .collect())
}

fn closed_segments(dir: &Path) -> Vec<PathBuf> {
    let mut found: Vec<PathBuf> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| is_closed(p))
        .collect();
    found.sort();
    found
}

/// A segment no server writes to any more. A plain one must be untouched for longer than a
/// segment lasts, since the server writing it records every second, and its writer's pid must be
/// gone: a host that slept leaves a live server's segment untouched too. A gzipped one must have
/// no plain twin, since `gzip` removes the plain file only once the `.gz` is complete.
fn is_closed(path: &Path) -> bool {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let stale = || {
        std::fs::metadata(path)
            .and_then(|m| m.modified())
            .is_ok_and(|t| t < SystemTime::now() - Duration::from_millis(SEGMENT_MS))
    };
    let no_plain_twin = || !path.with_extension("").exists();
    name.starts_with("inputs-")
        && ((name.ends_with(".jsonl.gz") && no_plain_twin())
            || (name.ends_with(".jsonl") && stale() && writer_exited(&name)))
}

/// Exports one segment, or refuses it whole.
pub fn export_segment(path: &Path, out_dir: &Path, scrubber: &mut Scrubber) -> SegmentExport {
    let source = path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let mut report = SegmentExport {
        source,
        output: None,
        status: ExportStatus::Refused,
        reason: None,
        packets: 0,
        batches: 0,
        dropped_records: 0,
        input_log_gaps: 0,
        malformed_lines: 0,
        seq_gaps: 0,
        decisions_equivalent: false,
        state_equivalent: false,
    };
    // Status and output stay refused and empty unless the export is written.
    if let Err(reason) = export_into(path, out_dir, scrubber, &mut report) {
        report.reason = Some(reason);
    }
    report
}

fn export_into(
    path: &Path,
    out_dir: &Path,
    scrubber: &mut Scrubber,
    report: &mut SegmentExport,
) -> Result<(), &'static str> {
    if !is_closed(path) {
        return Err("segment_open");
    }
    // Canonical first: a bare file name's parent is "", which names no directory.
    let source = path.canonicalize().map_err(|_| "unreadable")?;
    if out_dir.canonicalize().ok().as_deref() == source.parent() {
        return Err("output_beside_source");
    }
    let bytes = read_bounded(path)?;
    let mut lines = bytes.split(|&b| b == b'\n');
    let start = checkpoint(lines.next().unwrap_or_default(), scrubber)?;
    let mut seg = Segment::new(start.next_seq, start.header);
    for line in lines {
        seg.line(line, scrubber, report);
    }
    report.packets = seg.original.len();

    let (mut orig_end, orig_fx) = engine::replay_from_state(start.original, &seg.original);
    let (mut clean_end, clean_fx) = engine::replay_from_state(start.clean, &seg.clean);
    report.batches = orig_fx.len();
    report.decisions_equivalent = orig_fx.len() == clean_fx.len()
        && orig_fx
            .iter()
            .zip(&clean_fx)
            .all(|(a, b)| decisions(a) == decisions(b));
    scrubber.state(&mut orig_end);
    blank_text(&mut clean_end);
    report.state_equivalent = orig_end == clean_end;
    if !report.decisions_equivalent || !report.state_equivalent {
        return Err("not_equivalent");
    }
    write_gz(out_dir, &start.name, &seg.out).map_err(|_| "write_failed")?;
    report.output = Some(start.name);
    let gaps = report.dropped_records + report.input_log_gaps + report.malformed_lines;
    report.status = if gaps + report.seq_gaps == 0 {
        ExportStatus::Exact
    } else {
        ExportStatus::Approximate
    };
    Ok(())
}

fn read_bounded(path: &Path) -> Result<Vec<u8>, &'static str> {
    let mut bytes = Vec::new();
    let read = if path.extension().is_some_and(|e| e == "gz") {
        let mut child = Command::new("gzip")
            .arg("-dc")
            .arg(path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| "unreadable")?;
        let stdout = child.stdout.take().ok_or("unreadable")?;
        let read = stdout.take(MAX_SEGMENT_BYTES + 1).read_to_end(&mut bytes);
        let too_large = bytes.len() as u64 > MAX_SEGMENT_BYTES;
        if too_large {
            let _ = child.kill();
        }
        let ok = child.wait().is_ok_and(|s| s.success()) || too_large;
        read.ok().filter(|_| ok)
    } else {
        File::open(path)
            .and_then(|f| f.take(MAX_SEGMENT_BYTES + 1).read_to_end(&mut bytes))
            .ok()
    };
    match read {
        None => Err("unreadable"),
        Some(_) if bytes.len() as u64 > MAX_SEGMENT_BYTES => Err("segment_too_large"),
        Some(_) => Ok(bytes),
    }
}

/// Where a segment starts, read from its checkpoint line.
struct Start {
    /// The engine state the original replay starts from.
    original: EngineState,
    /// The same state, scrubbed: the export's replay starts from it.
    clean: EngineState,
    next_seq: u64,
    /// The scrubbed checkpoint line the export opens with.
    header: String,
    /// The export's file name, built from validated checkpoint fields only.
    name: String,
}

fn checkpoint(line: &[u8], scrubber: &mut Scrubber) -> Result<Start, &'static str> {
    let raw: Value = serde_json::from_slice(line).map_err(|_| "bad_checkpoint")?;
    if raw.get("kind").is_none() {
        // A server_start header comes from before checkpoints; its traces aren't exported.
        return Err("legacy_header");
    }
    let cp = parse_checkpoint(raw.clone()).map_err(|_| "unsupported_checkpoint")?;
    if !serde_json::to_value(&cp).is_ok_and(|typed| subsumed(&raw, &typed)) {
        return Err("unknown_checkpoint_fields");
    }
    let Checkpoint {
        kind,
        checkpoint_schema_version,
        trace_schema_version,
        scheduler_version,
        source_revision,
        instance_id,
        captured_wall_ms,
        next_seq,
        state,
    } = cp;
    if !is_instance_id(&instance_id) {
        return Err("bad_instance_id");
    }
    let mut clean = state.clone();
    scrubber.state(&mut clean);
    let header = Checkpoint {
        kind,
        checkpoint_schema_version,
        trace_schema_version,
        scheduler_version,
        source_revision: source_revision
            .filter(|r| r.len() == 40 && r.bytes().all(|b| b.is_ascii_hexdigit())),
        instance_id,
        captured_wall_ms,
        next_seq,
        state: &clean,
    };
    let value = serde_json::to_value(&header).map_err(|_| "bad_checkpoint")?;
    scrubber
        .guard::<Checkpoint<EngineState>>(&value)
        .map_err(|_path| "unclassified_text_in_checkpoint")?;
    let name = format!(
        "inputs-{}-{}-{next_seq}.jsonl.gz",
        utc_date_str(captured_wall_ms),
        header.instance_id
    );
    Ok(Start {
        original: state,
        clean,
        next_seq,
        header: value.to_string(),
        name,
    })
}

/// True when every field `raw` holds is one the typed value holds the same: no field a newer
/// writer added, or that this build doesn't know, passes the boundary unread.
fn subsumed(raw: &Value, typed: &Value) -> bool {
    match (raw, typed) {
        (Value::Object(r), Value::Object(t)) => r
            .iter()
            .all(|(k, v)| t.get(k).is_some_and(|tv| subsumed(v, tv))),
        (Value::Array(r), Value::Array(t)) => {
            r.len() == t.len() && r.iter().zip(t).all(|(a, b)| subsumed(a, b))
        }
        (r, t) => r == t,
    }
}

/// The packets to replay on each side, and the lines to write.
struct Segment {
    original: Vec<WirePacket>,
    clean: Vec<WirePacket>,
    out: Vec<String>,
    expected_seq: u64,
}

impl Segment {
    fn new(next_seq: u64, header: String) -> Self {
        Self {
            original: Vec::new(),
            clean: Vec::new(),
            out: vec![header],
            expected_seq: next_seq,
        }
    }

    fn line(&mut self, raw: &[u8], scrubber: &mut Scrubber, report: &mut SegmentExport) {
        if raw.iter().all(u8::is_ascii_whitespace) {
            return;
        }
        let value = (raw.len() <= MAX_LINE_BYTES)
            .then(|| serde_json::from_slice::<Value>(raw).ok())
            .flatten();
        let Some(value) = value else {
            report.malformed_lines += 1;
            self.out.push(gap("unexportable_record", None));
            return;
        };
        if let Some(reason) = value.get("input_log_gap") {
            report.input_log_gaps += 1;
            let reason = match reason.as_str() {
                Some("oversized_packet") => "oversized_packet",
                _ => "unexportable_record",
            };
            let seq = value.get("seq").and_then(Value::as_u64);
            if let Some(seq) = seq {
                self.expected_seq = seq.saturating_add(1);
            }
            self.out.push(gap(reason, seq));
            return;
        }
        let pkt = serde_json::from_value::<WirePacket>(value.clone())
            .ok()
            .filter(|p| serde_json::to_value(p).is_ok_and(|t| subsumed(&value, &t)));
        // Neither side replays a record this build can't model: it is a gap, so never exact.
        let Some(pkt) = pkt else {
            report.malformed_lines += 1;
            self.out.push(gap("unexportable_record", None));
            return;
        };
        if pkt.seq != self.expected_seq {
            report.seq_gaps += 1;
        }
        self.expected_seq = pkt.seq.saturating_add(1);
        let clean = scrubber.packet(pkt.clone());
        let line = serde_json::to_value(&clean)
            .ok()
            .filter(|v| scrubber.guard::<WirePacket>(v).is_ok());
        match line {
            Some(line) => {
                self.out.push(line.to_string());
                self.clean.push(clean);
            }
            None => {
                report.dropped_records += 1;
                self.out.push(gap("unexportable_record", Some(pkt.seq)));
            }
        }
        self.original.push(pkt);
    }
}

fn gap(reason: &str, seq: Option<u64>) -> String {
    match seq {
        Some(seq) => json!({ "input_log_gap": reason, "seq": seq }),
        None => json!({ "input_log_gap": reason }),
    }
    .to_string()
}

/// What the scheduler did in a batch: its grants, its waits with their queue positions, its kills,
/// the jobserver tokens it handed out or took back, and its sample requests. Event records, logs
/// and the text of messages are left out, because they word decisions rather than make them.
fn decisions(effects: &[Effect]) -> Vec<Value> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Record { .. }
            | Effect::DebugLog { .. }
            | Effect::Warn { .. }
            | Effect::Publish { .. } => None,
            Effect::StartWatch { watcher, conn, .. } => Some(json!({ "watch": [watcher, conn] })),
            Effect::Send { conn, frame } => {
                Some(json!({ "send": conn, "frame": frame_decision(frame) }))
            }
            Effect::SampleMachine {
                op,
                snapshot_roots,
                run_pids,
                sample_daemon_mem,
                task_cgroups,
            } => Some(json!({
                "sample": op,
                "roots": snapshot_roots,
                "runs": run_pids.len(),
                "daemon": sample_daemon_mem,
                "cgroups": task_cgroups.iter().map(|(owner, _)| owner).collect::<Vec<_>>(),
            })),
            other => serde_json::to_value(other).ok(),
        })
        .collect()
}

fn frame_decision(frame: &ServerFrame) -> Value {
    match frame {
        ServerFrame::Wait { line } => json!({
            "wait": line
                .split(' ')
                .filter(|f| !f.starts_with("why=") && !f.starts_with("head="))
                .collect::<Vec<_>>()
        }),
        ServerFrame::StatusText { .. } => json!("status_text"),
        ServerFrame::Err { .. } => json!("err"),
        ServerFrame::RefuseUnavailable { .. } => json!("refuse_unavailable"),
        other => serde_json::to_value(other).unwrap_or(Value::Null),
    }
}

/// Writes `lines` gzipped (`-n`: no source name or time in the header) as `out_dir/name`, `0600`.
/// The temp file is created exclusively under a random name, and is removed unless renamed.
fn write_gz(out_dir: &Path, name: &str, lines: &[String]) -> io::Result<()> {
    std::fs::create_dir_all(out_dir)?;
    let tmp = tempfile::Builder::new()
        .prefix(".replay-export-")
        .tempfile_in(out_dir)?;
    let mut child = Command::new("gzip")
        .arg("-nc")
        .stdin(Stdio::piped())
        .stdout(tmp.as_file().try_clone()?)
        .spawn()?;
    let mut stdin = BufWriter::new(child.stdin.take().ok_or(io::ErrorKind::BrokenPipe)?);
    let written = lines.iter().try_for_each(|line| {
        stdin.write_all(line.as_bytes())?;
        stdin.write_all(b"\n")
    });
    drop(stdin.into_inner().map_err(|e| e.into_error()));
    let status = child.wait()?;
    written?;
    if !status.success() {
        return Err(io::Error::other("gzip failed"));
    }
    tmp.persist(out_dir.join(name)).map_err(|e| e.error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::engine::types::OwnerId;
    use crate::engine::types::{ConnId, EngineConfig, OpId, PriorityClass, ProcKey, RunId, UserId};
    use crate::engine::wire::{
        ClientFrame, MachineSample, RawNested, ReqObservation, RootUsage, WantFrame, WireKind,
    };
    use crate::pool::Want;
    use crate::runtime::replay::input_log::InputLogWriter;
    use crate::runtime::replay::replay_inputs_file;

    const START_WALL: u64 = 1_700_000_000_000;
    const UID: u32 = 1001;
    /// Fragments of the made-up private data below; none may reach an export.
    const PRIVATE: &[&str] = &[
        "globex", "initech", "hunter", "/home", "cgroup/", "ACME-", "deadbeef", "thread-", "cargo",
        "make ", "nightly", "secret",
    ];
    const GROUP_A: &str = "globex/checkout#feature/hunter-login";
    const GROUP_B: &str = "initech/payroll#fix/secret-rates";

    fn want(group: &str, project: &str) -> ClientFrame {
        ClientFrame::Want(Box::new(WantFrame {
            want: Want {
                cpu_min: 2,
                cpu_max: 2,
                mem_per_worker: 100,
                mem_fixed: 0,
                mem_cap: None,
            },
            class: PriorityClass::Gate,
            est_ms: 60_000,
            group: group.into(),
            task: format!("cargo test -p {project}-secret"),
            run: format!("nightly /home/hunter/{project}"),
            thread: Some(format!("thread-{project}-launch")),
            task_id: Some("deadbeefcafef00d".into()),
            tags: BTreeMap::from([("ticket".into(), format!("ACME-{project}"))]),
            repo: Some(format!("{project}/secret")),
            pid: Some(100),
            enforce: Some("cgroup".into()),
            hist_mb: Some(300),
            hist_cores: Some(1.5),
            hist_cap: None,
            hist_peak_mc: Some(1800),
            model: vec![(1000, 4000, 0.5)],
            wait_updates: true,
            container_mem_mb: 0,
            container_mem_per_worker_mb: 0,
            unmeasured: false,
            share: Some(format!("{project}-builds")),
            docker_declared: None,
            unscoped: false,
            arrived_ms: None,
        }))
    }

    fn sample(groups: &[&str]) -> MachineSample {
        MachineSample {
            dt_ms: 1000,
            busy_mc: 2500,
            ours_mc: 1900,
            yielding_mc: 0,
            per_root: vec![RootUsage {
                id: OwnerId::Task(crate::engine::types::TaskId(1)),
                cpu_ms: 1900,
                rss_kb: 200_000,
                slice_nonreclaimable_kb: None,
                overlaps_surviving_root: false,
            }],
            mem_avail_mb: 6000,
            mem_ceiling_mb: None,
            container_vm_mem_mb: None,
            daemon_mem_mb: None,
            daemon_anon_mb: None,
            swap_used_bytes: Some(1_048_576),
            swap_in_bytes_per_sec: Some(4096.0),
            swap_out_bytes_per_sec: Some(0.0),
            slice_mem_supported: true,
            mem_pressure: false,
            pressure_label: "psi 3.25%".into(),
            load1: 2.5,
            psi_cpu_pct: Some(1.0),
            run_liveness: groups
                .iter()
                .map(|g| {
                    let run = RunId {
                        user: Some(UserId(UID)),
                        group: (*g).into(),
                    };
                    (run, true)
                })
                .collect(),
        }
    }

    /// Steps the engine batch by batch, logging batches once `writer` is set.
    struct Host {
        state: EngineState,
        writer: Option<InputLogWriter>,
        seq: u64,
        batch: u64,
        mono: u64,
        effects: Vec<Vec<Effect>>,
    }

    impl Host {
        fn step(&mut self, kinds: Vec<WireKind>) -> Vec<Effect> {
            self.batch += 1;
            self.mono += 250;
            let pkts: Vec<WirePacket> = kinds
                .into_iter()
                .map(|kind| {
                    self.seq += 1;
                    WirePacket {
                        seq: self.seq,
                        batch_id: self.batch,
                        mono_ms: self.mono,
                        wall_ms: START_WALL + self.mono,
                        kind,
                    }
                })
                .collect();
            if let Some(w) = self.writer.as_mut() {
                w.record_batch(&self.state, &pkts);
            }
            let fx = engine::step_batch(&mut self.state, &pkts);
            self.effects.push(fx.clone());
            fx
        }

        fn frame(&mut self, conn: u64, frame: ClientFrame) -> Vec<Effect> {
            self.step(vec![WireKind::Frame {
                conn: ConnId(conn),
                frame,
            }])
        }

        fn open(&mut self, conn: u64) -> WireKind {
            WireKind::ConnOpened {
                conn: ConnId(conn),
                peer: Some(ProcKey {
                    pid: 100 + conn as i32,
                    start_time: 7,
                }),
                user: Some(UserId(UID)),
            }
        }
    }

    /// Two projects' private data in every free field, some of it already in the checkpoint's
    /// state, including a share named after a project that group A's tasks join: task A1 of group A runs while B1 waits, then A2 joins group A. Groups schedule by
    /// their first arrival, so A2 must still go before B1 after the export renames the groups.
    fn record_segment(dir: &Path) -> PathBuf {
        let mut config = EngineConfig::new(2, 8000);
        let builds = crate::engine::types::ShareConfig {
            name: "globex-builds".into(),
            mem_mb: 1000,
            max_running: 1,
        };
        config.book_shares(vec![builds]).unwrap();
        let mut host = Host {
            state: EngineState::new(config, START_WALL),
            writer: None,
            seq: 0,
            batch: 0,
            mono: 0,
            effects: Vec::new(),
        };
        let open = host.open(1);
        host.step(vec![open]);
        host.frame(1, want(GROUP_A, "globex"));
        let cgroup = "/sys/fs/cgroup/user.slice/globex-secret.slice";
        host.frame(
            1,
            ClientFrame::KillHandle {
                slice: cgroup.into(),
                cgroup: Some(cgroup.into()),
                refused: None,
            },
        );
        let open = host.open(2);
        host.step(vec![open]);
        host.frame(2, want(GROUP_B, "initech"));
        // A task with no group runs in a run of its own, `task-N`.
        let open = host.open(5);
        host.step(vec![open]);
        host.frame(5, want("", "initech"));

        let instance = format!("{}-1700000000000", dead_pid());
        host.writer = Some(InputLogWriter::new(dir, instance));
        let open = host.open(3);
        host.step(vec![open]);
        host.frame(3, want(GROUP_A, "globex"));
        let op = host
            .step(vec![WireKind::Tick])
            .iter()
            .find_map(|e| match e {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("a tick asks for a sample");
        host.step(vec![WireKind::Sampled {
            op,
            sample: Box::new(sample(&[GROUP_A, GROUP_B])),
        }]);
        let open = host.open(4);
        host.step(vec![open]);
        let req = ReqObservation {
            task: "make secret-target".into(),
            ..ReqObservation::new(1, PriorityClass::Gate, None, (None, Vec::new(), None))
        };
        host.frame(4, ClientFrame::Req(req));
        for frame in [
            ClientFrame::ProtocolMismatch {
                client_proto: "9 /home/hunter".into(),
            },
            ClientFrame::FifoRefused {
                reason: "fd from /home/hunter/secret".into(),
            },
            ClientFrame::Nested {
                record: RawNested {
                    fields: serde_json::Map::from_iter([(
                        "cmd".into(),
                        Value::from("cargo build --secret"),
                    )]),
                },
            },
            ClientFrame::Stopped {
                sig: "SIGTTIN /home/hunter".into(),
            },
        ] {
            let open = host.open(9);
            host.step(vec![open]);
            host.frame(9, frame);
            host.step(vec![WireKind::ConnClosed { conn: ConnId(9) }]);
        }
        host.step(vec![WireKind::OpFailed {
            op: OpId(999),
            error: "/home/hunter/secret: denied".into(),
        }]);
        host.frame(1, ClientFrame::Done);
        let kill = host
            .step(vec![WireKind::ConnClosed { conn: ConnId(1) }])
            .iter()
            .find_map(|e| match e {
                Effect::KillSlice { op, target, .. } => Some((*op, *target)),
                _ => None,
            })
            .expect("closing a task with a kill handle kills its slice");
        host.step(vec![WireKind::KillDone {
            op: kill.0,
            target: kill.1,
            killed: true,
        }]);
        host.step(vec![WireKind::Tick]);

        let grants: Vec<ConnId> = host
            .effects
            .iter()
            .flatten()
            .filter_map(|e| match e {
                Effect::Send {
                    conn,
                    frame: ServerFrame::GrantTask { .. },
                } => Some(*conn),
                _ => None,
            })
            .collect();
        assert_eq!(
            grants,
            [ConnId(1), ConnId(3)],
            "the fixture runs A1, then A2 ahead of B1 and the groupless task"
        );
        let writer = host.writer.take();
        drop(writer);
        let segment = std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .find(|p| p.extension().is_some_and(|e| e == "jsonl"))
            .unwrap();
        make_stale(&segment);
        segment
    }

    /// The pid of a process that has exited, so a segment it names counts as closed.
    fn dead_pid() -> u32 {
        let mut child = Command::new("true").spawn().unwrap();
        child.wait().unwrap();
        child.id()
    }

    fn make_stale(path: &Path) {
        File::options()
            .append(true)
            .open(path)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(2 * 3600))
            .unwrap();
    }

    /// Every value of a `user` field in `v`, at any depth.
    fn collect_users(v: &Value, out: &mut Vec<u64>) {
        match v {
            Value::Object(map) => {
                for (k, x) in map {
                    match x.as_u64() {
                        Some(uid) if k == "user" => out.push(uid),
                        _ => collect_users(x, out),
                    }
                }
            }
            Value::Array(items) => items.iter().for_each(|x| collect_users(x, out)),
            _ => {}
        }
    }

    fn gunzip(path: &Path) -> String {
        let out = Command::new("gzip").arg("-dc").arg(path).output().unwrap();
        assert!(out.status.success());
        String::from_utf8(out.stdout).unwrap()
    }

    #[test]
    fn an_export_keeps_every_scheduling_decision_and_no_private_text() {
        let src = tempfile::tempdir().unwrap();
        let out = tempfile::tempdir().unwrap();
        let segment = record_segment(src.path());
        let source = std::fs::read_to_string(&segment).unwrap();
        for fragment in PRIVATE {
            assert!(source.contains(fragment), "fixture lacks {fragment:?}");
        }

        let mut scrubber = Scrubber::with_key([1; 32]);
        let report = export_segment(&segment, out.path(), &mut scrubber);
        assert_eq!(report.status, ExportStatus::Exact, "{report:?}");
        assert!(report.decisions_equivalent && report.state_equivalent);

        let exported = out.path().join(report.output.unwrap());
        let text = gunzip(&exported);
        for fragment in PRIVATE {
            assert!(!text.contains(fragment), "export leaks {fragment:?}");
        }
        let mut uids = Vec::new();
        for line in text.lines() {
            collect_users(&serde_json::from_str(line).unwrap(), &mut uids);
        }
        assert!(!uids.is_empty(), "the fixture's connections carry a uid");
        assert!(!uids.contains(&u64::from(UID)), "export leaks the uid");
        let original = replay_inputs_file(&segment).unwrap();
        let replayed = replay_inputs_file(&exported).unwrap();
        assert!(replayed.deterministic && !replayed.approximate);
        assert!(replayed.invariant_violations.is_empty());
        assert_eq!(replayed.tasks_granted, original.tasks_granted);
        assert_eq!(replayed.batches, original.batches);
    }

    #[test]
    fn records_the_boundary_cannot_read_are_never_exported_and_never_called_exact() {
        let src = tempfile::tempdir().unwrap();
        let out = tempfile::tempdir().unwrap();
        let segment = record_segment(src.path());
        let source = std::fs::read_to_string(&segment).unwrap();
        let mut scrubber = Scrubber::with_key([1; 32]);
        let dead = dead_pid();
        let mut export = |name: &str, body: String| {
            let path = src
                .path()
                .join(format!("inputs-2023-11-14-{dead}-1-{name}.jsonl"));
            std::fs::write(&path, body).unwrap();
            make_stale(&path);
            export_segment(&path, out.path(), &mut scrubber)
        };

        // A field this build doesn't know, from a newer writer.
        let (header, rest) = source.split_once('\n').unwrap();
        let (first, rest) = rest.split_once('\n').unwrap();
        let mut unknown: Value = serde_json::from_str(first).unwrap();
        unknown["kind"]["newer_field"] = "initech secret".into();
        let report = export("7", format!("{header}\n{unknown}\n{rest}"));
        assert_eq!(report.status, ExportStatus::Approximate, "{report:?}");
        assert_eq!(report.malformed_lines, 1);
        let text = gunzip(&out.path().join(report.output.unwrap()));
        assert!(!text.contains("initech") && text.contains("unexportable_record"));

        let mut odd_header: Value = serde_json::from_str(header).unwrap();
        odd_header["state"]["world"]["newer_field"] = "initech secret".into();
        let report = export("8", format!("{odd_header}\n{rest}"));
        assert_eq!(report.reason, Some("unknown_checkpoint_fields"));
        assert!(report.output.is_none());

        let open = src.path().join("inputs-open.jsonl");
        std::fs::write(&open, &source).unwrap();
        let report = export_segment(&open, out.path(), &mut Scrubber::with_key([1; 32]));
        assert_eq!(report.reason, Some("segment_open"));
        // A host that slept leaves a live server's segment untouched for hours.
        let live = src.path().join(format!(
            "inputs-2023-11-14-{}-1-9.jsonl",
            std::process::id()
        ));
        std::fs::copy(&segment, &live).unwrap();
        make_stale(&live);
        let report = export_segment(&live, out.path(), &mut Scrubber::with_key([1; 32]));
        assert_eq!(report.reason, Some("segment_open"));
        std::fs::remove_file(&live).unwrap();
        // gzip writes the .gz before it removes the plain file.
        let compressing = segment.with_extension("jsonl.gz");
        std::fs::copy(&segment, &compressing).unwrap();
        let report = export_segment(&compressing, out.path(), &mut Scrubber::with_key([1; 32]));
        assert_eq!(report.reason, Some("segment_open"));
        std::fs::remove_file(&compressing).unwrap();

        let report = export_segment(&segment, src.path(), &mut Scrubber::with_key([1; 32]));
        assert_eq!(report.reason, Some("output_beside_source"));
        assert_eq!(std::fs::read_dir(src.path()).unwrap().count(), 4);
    }
}
