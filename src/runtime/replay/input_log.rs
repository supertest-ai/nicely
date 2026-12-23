//! Per-instance input log: checkpointed segments cut between scheduler batches (ADR 0001 §6).
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::{CHECKPOINT_SCHEMA_VERSION, Checkpoint, HeaderKind, MAX_LINE_BYTES};
use crate::engine::EngineState;
use crate::engine::types::TRACE_SCHEMA_VERSION;
use crate::engine::wire::WirePacket;

const INPUT_RETENTION_DAYS: u64 = 14;
pub(super) const SEGMENT_MS: u64 = 3_600_000;
pub(super) const SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const ROTATION_RETRY_MS: u64 = 60_000;

/// Format UTC `YYYY-MM-DD` from epoch milliseconds.
pub fn utc_date_str(wall_ms: u64) -> String {
    let (y, m, d) = crate::events::civil_from_days((wall_ms / 86_400_000) as i64);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Append-only input segments cut between scheduler batches.
pub struct InputLogWriter {
    dir: PathBuf,
    instance_id: String,
    active: Option<(File, PathBuf)>,
    segment_start_ms: u64,
    segment_bytes: u64,
    last_prune_ms: u64,
    retry_after_ms: u64,
    gap_count: u64,
}

impl InputLogWriter {
    pub fn new(dir: &Path, instance_id: String) -> Self {
        let closed = prune_old_inputs(dir, None, &instance_id);
        let _ = std::thread::Builder::new().spawn(move || gzip_segments(&closed));
        Self {
            dir: dir.to_path_buf(),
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
            let closed = prune_old_inputs(
                &self.dir,
                self.active.as_ref().map(|(_, path)| path.as_path()),
                &self.instance_id,
            );
            let _ = std::thread::Builder::new().spawn(move || gzip_segments(&closed));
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
            .mode(0o600)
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

/// Deletes segments past retention and returns plain ones closed over an hour ago that are this
/// instance's or an exited server's: another live server sharing `dir` may still be writing its own.
fn prune_old_inputs(dir: &Path, active_path: Option<&Path>, instance: &str) -> Vec<PathBuf> {
    let cutoff = SystemTime::now()
        .checked_sub(Duration::from_secs(INPUT_RETENTION_DAYS * 86_400))
        .unwrap_or(UNIX_EPOCH);
    let hour_ago = SystemTime::now() - Duration::from_millis(SEGMENT_MS);
    let mut closed = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let s = name.to_string_lossy();
        if s.starts_with("inputs-")
            && (s.ends_with(".jsonl") || s.ends_with(".jsonl.gz"))
            && active_path != Some(entry.path().as_path())
            && let Ok(meta) = entry.metadata()
            && let Ok(modified) = meta.modified()
        {
            if modified < cutoff {
                let _ = std::fs::remove_file(entry.path());
            } else if modified < hour_ago
                && s.ends_with(".jsonl")
                && (s.contains(&format!("-{instance}-")) || writer_exited(&s))
            {
                closed.push(entry.path());
            }
        }
    }
    closed
}

/// True when the pid that starts the instance id in `inputs-YYYY-MM-DD-<pid>-…` no longer exists.
/// A reused pid reads as alive, which only leaves the segment plain.
pub(super) fn writer_exited(name: &str) -> bool {
    let pid = name
        .get(18..)
        .and_then(|r| r.split('-').next()?.parse::<i32>().ok());
    pid.is_some_and(|p| {
        (unsafe { libc::kill(p, 0) }) != 0
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    })
}

/// Gzips closed segments with the system `gzip`, under `nice`; if that fails they stay plain.
fn gzip_segments(paths: &[PathBuf]) {
    if !paths.is_empty() {
        let _ = std::process::Command::new("nice")
            .args(["-n", "19", "gzip", "-q"])
            .args(paths)
            .stdin(std::process::Stdio::null())
            .status();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine;
    use crate::engine::types::{ConnId, EngineConfig, PriorityClass, ServerStartHeader};
    use crate::engine::wire::{ClientFrame, WantFrame, WireKind};
    use crate::pool::Want;
    use crate::runtime::replay::{read_input_start, replay_inputs_file};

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
        let mut writer = InputLogWriter::new(&dir, "test-1".into());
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
                        share: None,
                        docker_declared: None,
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
    fn closed_input_segments_are_gzipped_replayed_and_pruned() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = EngineConfig::new(4, 4000);
        let header = ServerStartHeader {
            trace_schema_version: 1,
            scheduler_version: "0.5.0".into(),
            charge_rule: cfg.charge_rule,
            start_wall_ms: 1_700_000_000_000,
            config: cfg,
        };
        let opened = WirePacket {
            seq: 1,
            batch_id: 1,
            mono_ms: 0,
            wall_ms: header.start_wall_ms,
            kind: WireKind::ConnOpened {
                conn: ConnId(1),
                peer: None,
                user: None,
            },
        };
        let mut writer = InputLogWriter::new(dir.path(), "test-gz".into());
        writer.record_batch(&EngineState::from_header(&header), &[opened]);
        let closed = writer.active.take().unwrap().1;
        drop(writer);
        let age = |p: &Path, secs: u64| {
            let f = File::options().append(true).open(p).unwrap();
            f.set_modified(SystemTime::now() - Duration::from_secs(secs))
                .unwrap();
        };
        age(&closed, 2 * 3600);
        let fresh = dir.path().join("inputs-2026-01-01-test-gz-9.jsonl");
        std::fs::write(&fresh, "{}\n").unwrap();
        // Another live server sharing the directory (this process) may still be writing its segment.
        let other = dir.path().join(format!(
            "inputs-2026-01-01-{}-1700-1.jsonl",
            std::process::id()
        ));
        std::fs::write(&other, "{}\n").unwrap();
        age(&other, 2 * 3600);
        let ancient = dir.path().join("inputs-ancient.jsonl.gz");
        std::fs::write(&ancient, "").unwrap();
        age(&ancient, (INPUT_RETENTION_DAYS + 1) * 86_400);

        gzip_segments(&prune_old_inputs(dir.path(), None, "test-gz"));
        assert!(
            !ancient.exists(),
            "gzipped segments past retention are pruned"
        );
        let gz = PathBuf::from(format!("{}.gz", closed.display()));
        assert!(
            gz.exists() && !closed.exists(),
            "a segment closed over an hour ago is gzipped"
        );
        assert!(other.exists(), "another instance's segment stays plain");
        assert!(
            fresh.exists(),
            "a segment closed within the hour stays plain"
        );
        let report = replay_inputs_file(&gz).unwrap();
        assert!(report.deterministic && report.invariant_violations.is_empty());
    }

    #[test]
    fn a_starting_server_gzips_a_dead_instances_old_segment() {
        let dir = tempfile::tempdir().unwrap();
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let dead_pid = child.id();
        child.wait().unwrap();
        let segment = |pid: u32| {
            let p = dir
                .path()
                .join(format!("inputs-2026-01-01-{pid}-1700-1.jsonl"));
            File::create(&p)
                .unwrap()
                .set_modified(SystemTime::now() - Duration::from_secs(2 * 3600))
                .unwrap();
            p
        };
        let dead = segment(dead_pid);

        let _writer = InputLogWriter::new(dir.path(), "mine-1".into());
        let gz = PathBuf::from(format!("{}.gz", dead.display()));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        // gzip removes the plain file only once the .gz is written.
        while dead.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            gz.exists() && !dead.exists(),
            "a starting server gzips an exited server's old segment"
        );
    }
}
