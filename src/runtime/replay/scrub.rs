//! The privacy boundary for exporting input logs (docs/replay-export.md).
//!
//! Every exported record is rebuilt field by field from the typed wire and engine values. The
//! strings the scheduler compares, a run's group and a share's name, become pseudonyms keyed by
//! this host's export key, and so does every uid; every other free string is emptied or checked against its known format. [`guard`]
//! then probes the rebuilt record through its own type and refuses any string that could still
//! carry arbitrary text, so a field added later fails closed until it is classified here.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::engine::EngineState;
use crate::engine::types::{RunId, UserId};
use crate::engine::wire::{
    ClientFrame, LeaveOutcome, MachineSample, RawNested, ReqObservation, WantFrame, WireKind,
    WirePacket,
};

const KEY_FILE: &str = "export-key";
const CANARY: &str = "nicely-export-canary";

/// Host-keyed pseudonyms, and the set issued so far (the only non-empty free text an export holds).
pub struct Scrubber {
    key: [u8; 32],
    issued: HashSet<String>,
    memo: HashMap<String, bool>,
}

impl Scrubber {
    pub fn with_key(key: [u8; 32]) -> Self {
        Self {
            key,
            issued: HashSet::new(),
            memo: HashMap::new(),
        }
    }

    /// The host's export key from `dir`, made once from `/dev/urandom` (mode `0600`). It never
    /// leaves the host, so a pseudonym can't be reversed by hashing guessed names elsewhere.
    pub fn for_host(dir: &Path) -> io::Result<Self> {
        let path = dir.join(KEY_FILE);
        let mut key = [0u8; 32];
        match File::open(&path) {
            Ok(mut f) => f.read_exact(&mut key)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                File::open("/dev/urandom")?.read_exact(&mut key)?;
                std::fs::create_dir_all(dir)?;
                let tmp = dir.join(format!("{KEY_FILE}.{}", std::process::id()));
                let mut f = OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .mode(0o600)
                    .open(&tmp)?;
                f.write_all(&key)?;
                f.sync_all()?;
                // A hard link publishes the whole key or fails if another export made one first.
                let linked = std::fs::hard_link(&tmp, &path);
                let _ = std::fs::remove_file(&tmp);
                match linked {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                        return Self::for_host(dir);
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        }
        Ok(Self::with_key(key))
    }

    /// The pseudonym of a name the scheduler compares, a run group or a share name: equal names
    /// stay equal, `""` (no group) stays empty, and a `task-N` group stays as is, because the
    /// engine names a task's own run that way.
    fn pseudonym(&mut self, name: &str) -> String {
        if name.is_empty() || is_own_run(name) {
            return name.to_owned();
        }
        let mac = hmac_sha256(&self.key, name.as_bytes());
        let name: String = std::iter::once('p')
            .chain(mac[..8].iter().flat_map(|b| {
                let hex = |n: u8| char::from_digit(n.into(), 16).unwrap_or('0');
                [hex(b >> 4), hex(b & 0xf)]
            }))
            .collect();
        self.issued.insert(name.clone());
        name
    }

    fn run(&mut self, run: RunId) -> RunId {
        let RunId { user, group } = run;
        RunId {
            user: self.user(user),
            group: self.pseudonym(&group),
        }
    }

    /// The pseudonym of a uid. ADR 0002 keeps uids on the host; the engine only compares them.
    fn user(&self, user: Option<UserId>) -> Option<UserId> {
        user.map(|UserId(uid)| {
            // A NUL prefix keeps a uid's input apart from any group's text.
            let msg = [&[0u8][..], b"uid", &uid.to_be_bytes()].concat();
            let mac = hmac_sha256(&self.key, &msg);
            UserId(u32::from_be_bytes([mac[0], mac[1], mac[2], mac[3]]))
        })
    }

    pub fn packet(&mut self, pkt: WirePacket) -> WirePacket {
        let WirePacket {
            seq,
            batch_id,
            mono_ms,
            wall_ms,
            kind,
        } = pkt;
        WirePacket {
            seq,
            batch_id,
            mono_ms,
            wall_ms,
            kind: self.kind(kind),
        }
    }

    fn kind(&mut self, kind: WireKind) -> WireKind {
        use WireKind as K;
        match kind {
            K::ConnOpened { conn, peer, user } => K::ConnOpened {
                conn,
                peer,
                user: self.user(user),
            },
            K::Frame { conn, frame } => K::Frame {
                conn,
                frame: self.frame(frame),
            },
            K::ConnClosed { conn } => K::ConnClosed { conn },
            K::Tick => K::Tick,
            K::TickWithoutSocket => K::TickWithoutSocket,
            K::Signal { signal } => K::Signal { signal },
            K::Sampled { op, sample } => K::Sampled {
                op,
                sample: Box::new(self.sample(*sample)),
            },
            K::ContainerVmProbed { op, vm_mem_mb } => K::ContainerVmProbed { op, vm_mem_mb },
            K::FifoMade { op, lease } => K::FifoMade { op, lease },
            K::TokensTaken { op, lease, n } => K::TokensTaken { op, lease, n },
            K::TokensPut { op, lease, n } => K::TokensPut { op, lease, n },
            K::FifoRemoved { op, lease } => K::FifoRemoved { op, lease },
            K::KillDone { op, target, killed } => K::KillDone { op, target, killed },
            K::LeaveResult { op, outcome } => K::LeaveResult {
                op,
                outcome: match outcome {
                    LeaveOutcome::Left => LeaveOutcome::Left,
                    LeaveOutcome::Busy => LeaveOutcome::Busy,
                    LeaveOutcome::RestoreFailed { error: _ } => LeaveOutcome::RestoreFailed {
                        error: String::new(),
                    },
                },
            },
            K::OpFailed { op, error: _ } => K::OpFailed {
                op,
                error: String::new(),
            },
        }
    }

    fn frame(&mut self, frame: ClientFrame) -> ClientFrame {
        use ClientFrame as F;
        match frame {
            F::Want(want) => F::Want(Box::new(self.want(*want))),
            F::Req(req) => F::Req(req_without_label(req)),
            F::Pgid {
                pgid,
                leader_start_time,
            } => F::Pgid {
                pgid,
                leader_start_time,
            },
            // The engine keeps whether a handle came, never its slice's path.
            F::KillHandle {
                slice: _,
                cgroup,
                refused,
            } => F::KillHandle {
                slice: String::new(),
                cgroup: cgroup.map(|_| String::new()),
                refused: refused.map(|_| String::new()),
            },
            F::Done => F::Done,
            F::Cpu { ms } => F::Cpu { ms },
            F::PeakMc { mc } => F::PeakMc { mc },
            F::ThrottledUsec { us } => F::ThrottledUsec { us },
            F::ContainerPeakMb { mb } => F::ContainerPeakMb { mb },
            F::RootfulTwin => F::RootfulTwin,
            F::ContainerLeftRunning => F::ContainerLeftRunning,
            F::Stopped { sig } => F::Stopped {
                sig: known_signal(sig),
            },
            F::Exit { rc, peak_mb } => F::Exit { rc, peak_mb },
            F::Oom {
                grant_mb,
                cap_mb,
                peak_mb,
            } => F::Oom {
                grant_mb,
                cap_mb,
                peak_mb,
            },
            // A nested record is only ever written out as telemetry, never scheduled on.
            F::Nested { record: _ } => F::Nested {
                record: RawNested {
                    fields: serde_json::Map::new(),
                },
            },
            F::Watch => F::Watch,
            F::Status => F::Status,
            F::ShutdownIfIdle => F::ShutdownIfIdle,
            F::RetireWhenIdle => F::RetireWhenIdle,
            F::ProtocolMismatch { client_proto: _ } => F::ProtocolMismatch {
                client_proto: String::new(),
            },
            F::RunClientTooOld => F::RunClientTooOld,
            F::FifoRefused { reason: _ } => F::FifoRefused {
                reason: String::new(),
            },
            F::BadRequest => F::BadRequest,
            F::Unknown => F::Unknown,
        }
    }

    /// Keeps what the scheduler reads from a `WANT`; drops its labels, thread, task id, repo and tags,
    /// and pseudonymises its group and share.
    fn want(&mut self, want: WantFrame) -> WantFrame {
        let WantFrame {
            want,
            class,
            est_ms,
            group,
            task: _,
            run: _,
            thread: _,
            task_id: _,
            tags: _,
            repo: _,
            pid,
            enforce,
            hist_mb,
            hist_cores,
            hist_cap,
            hist_peak_mc,
            model,
            wait_updates,
            container_mem_mb,
            container_mem_per_worker_mb,
            unmeasured,
            share,
            docker_declared,
            unscoped,
            arrived_ms,
        } = want;
        WantFrame {
            want,
            class,
            est_ms,
            group: self.pseudonym(&group),
            task: String::new(),
            run: String::new(),
            thread: None,
            task_id: None,
            tags: BTreeMap::new(),
            repo: None,
            pid,
            // The engine only asks whether this is `watchdog`; anything else it treats alike.
            enforce: enforce.map(|e| {
                if matches!(e.as_str(), "watchdog" | "cgroup") {
                    e
                } else {
                    String::new()
                }
            }),
            hist_mb,
            hist_cores,
            hist_cap,
            hist_peak_mc,
            model,
            wait_updates,
            container_mem_mb,
            container_mem_per_worker_mb,
            unmeasured,
            // Pseudonymised as the server's share names are, so a member still matches its share.
            share: share.map(|s| self.pseudonym(&s)),
            docker_declared,
            unscoped,
            arrived_ms,
        }
    }

    fn sample(&mut self, sample: MachineSample) -> MachineSample {
        let MachineSample {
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
            swap_used_bytes,
            swap_in_bytes_per_sec,
            swap_out_bytes_per_sec,
            slice_mem_supported,
            mem_pressure,
            pressure_label,
            load1,
            psi_cpu_pct,
            run_liveness,
        } = sample;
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
            swap_used_bytes,
            swap_in_bytes_per_sec,
            swap_out_bytes_per_sec,
            slice_mem_supported,
            mem_pressure,
            pressure_label: known_pressure(pressure_label),
            load1,
            psi_cpu_pct,
            run_liveness: run_liveness
                .into_iter()
                .map(|(run, alive)| (self.run(run), alive))
                .collect(),
        }
    }

    /// Rebuilds a checkpoint's engine state the same way its packets are rebuilt.
    pub fn state(&mut self, state: &mut EngineState) {
        for conn in state.sessions.conns.values_mut() {
            conn.user = self.user(conn.user);
        }
        let w = &mut state.world;
        for share in &mut w.config.shares {
            share.name = self.pseudonym(&share.name);
        }
        for t in w.tasks.values_mut() {
            t.user = self.user(t.user);
            t.want = self.want(t.want.clone());
            t.stopped_sig = t.stopped_sig.take().map(known_signal);
        }
        for lease in w.leases.values_mut() {
            lease.user = self.user(lease.user);
        }
        w.runs = std::mem::take(&mut w.runs)
            .into_iter()
            .map(|(id, mut run)| {
                run.id = self.run(run.id);
                (self.run(id), run)
            })
            .collect();
        w.machine.pressure_label = known_pressure(std::mem::take(&mut w.machine.pressure_label));
        blank_text(state);
    }

    /// Fails with the masked path of the first string in `value` that `T` would let hold any
    /// text and that is neither empty, an issued pseudonym, nor in its field's format.
    pub fn guard<T: Serialize + DeserializeOwned>(&mut self, value: &Value) -> Result<(), String> {
        let mut path = Vec::new();
        self.walk::<T>(value, value, &mut path, std::any::type_name::<T>())
    }

    fn walk<T: Serialize + DeserializeOwned>(
        &mut self,
        root: &Value,
        v: &Value,
        path: &mut Vec<Step>,
        shape: &str,
    ) -> Result<(), String> {
        match v {
            Value::String(s) if !self.plain(s) && !known_format(path.last(), s) => {
                if self.free::<T>(root, path, None, shape) {
                    return Err(masked(path));
                }
            }
            Value::Object(map) => {
                // A variant's tags join its shape: one variant's field never vouches for another's.
                let tags: String = ["type", "cmd", "state", "kind", "frame"]
                    .iter()
                    .filter_map(|t| Some(format!("({t}={})", map.get(*t)?.as_str()?)))
                    .collect();
                for (k, x) in map {
                    let at = format!("{shape}{tags}.{k}");
                    path.push(Step::Key(k.clone()));
                    if !self.plain(k) && self.free::<T>(root, &path[..path.len() - 1], Some(k), &at)
                    {
                        return Err(masked(path));
                    }
                    self.walk::<T>(root, x, path, &at)?;
                    path.pop();
                }
            }
            Value::Array(items) => {
                for (i, x) in items.iter().enumerate() {
                    path.push(Step::Index(i));
                    self.walk::<T>(root, x, path, &format!("{shape}[]"))?;
                    path.pop();
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// [`accepts_any_text`], remembered per shape. A shape is a value's path with array indexes
    /// dropped and each enclosing variant's tag added, so every record of a kind shares its shapes.
    fn free<T: Serialize + DeserializeOwned>(
        &mut self,
        root: &Value,
        path: &[Step],
        key: Option<&str>,
        shape: &str,
    ) -> bool {
        let shape = format!("{shape}{}", if key.is_some() { "#key" } else { "" });
        if let Some(&free) = self.memo.get(&shape) {
            return free;
        }
        let free = accepts_any_text::<T>(root, path, key);
        self.memo.insert(shape, free);
        free
    }

    /// True for the strings an export may hold in any free-text field: empty, a pseudonym this
    /// scrubber issued, or a task's own run name.
    fn plain(&self, s: &str) -> bool {
        s.is_empty() || is_own_run(s) || self.issued.contains(s)
    }
}

/// Empties a state's labels, cgroup paths, error text, and the text saying why each task waits.
pub fn blank_text(state: &mut EngineState) {
    let w = &mut state.world;
    w.config.mem_ceiling_cgroup = w.config.mem_ceiling_cgroup.take().map(|_| String::new());
    w.config.status_http_error = w.config.status_http_error.take().map(|_| String::new());
    if !is_version(&w.config.version) {
        w.config.version.clear();
    }
    for t in w.tasks.values_mut() {
        if let Some((_, why)) = &mut t.last_blocked {
            why.clear();
        }
        t.kill_cgroup = t.kill_cgroup.take().map(|_| String::new());
    }
    for lease in w.leases.values_mut() {
        lease.task.clear();
    }
    for run in w.runs.values_mut() {
        run.label.clear();
        run.thread = None;
    }
}

/// `task-N`: the engine's name for the run of a task that gave no group. It holds only a number.
fn is_own_run(s: &str) -> bool {
    s.strip_prefix("task-")
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

fn req_without_label(req: ReqObservation) -> ReqObservation {
    let ReqObservation {
        want,
        class,
        peer,
        peer_pgid,
        ancestors,
        pgrp_leader_parent,
        mem_fixed_mb,
        mem_per_worker_mb,
        task: _,
    } = req;
    ReqObservation {
        want,
        class,
        peer,
        peer_pgid,
        ancestors,
        pgrp_leader_parent,
        mem_fixed_mb,
        mem_per_worker_mb,
        task: String::new(),
    }
}

fn known_signal(sig: String) -> String {
    if matches!(sig.as_str(), "SIGTTIN" | "SIGTTOU" | "SIGSTOP" | "SIGTSTP") {
        sig
    } else {
        String::new()
    }
}

/// `normal`, `warn`, `critical`, or Linux's `psi N.NN%`; anything else is emptied.
fn known_pressure(label: String) -> String {
    let psi = label
        .strip_prefix("psi ")
        .and_then(|r| r.strip_suffix('%'))
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit() || b == b'.'));
    if psi || matches!(label.as_str(), "normal" | "warn" | "critical") {
        label
    } else {
        String::new()
    }
}

/// True for `<pid>-<ms>`, the form a server gives its instance id.
pub(super) fn is_instance_id(s: &str) -> bool {
    s.split('-').count() == 2
        && s.split('-')
            .all(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

fn is_version(s: &str) -> bool {
    let (core, pre) = s.split_once(['-', '+']).unwrap_or((s, ""));
    core.split('.').count() == 3
        && core
            .split('.')
            .all(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        && pre.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.')
}

/// Free strings whose fields hold a fixed format rather than anyone's text.
fn known_format(field: Option<&Step>, s: &str) -> bool {
    let Some(Step::Key(field)) = field else {
        return false;
    };
    let hex = |n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_hexdigit());
    match field.as_str() {
        "version" | "scheduler_version" => is_version(s),
        "source_revision" => hex(40),
        "instance_id" => is_instance_id(s),
        "pressure_label" => !known_pressure(s.to_owned()).is_empty(),
        "enforce" => matches!(s, "watchdog" | "cgroup"),
        "sig" | "stopped_sig" => !known_signal(s.to_owned()).is_empty(),
        _ => false,
    }
}

#[derive(Clone)]
enum Step {
    Key(String),
    Index(usize),
}

/// The path with every key that isn't an identifier masked, so a refusal never echoes data.
fn masked(path: &[Step]) -> String {
    let ident = |k: &str| {
        k.len() <= 32
            && k.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    };
    path.iter()
        .map(|s| match s {
            Step::Key(k) if ident(k) => k.clone(),
            Step::Key(_) => "?".into(),
            Step::Index(i) => i.to_string(),
        })
        .collect::<Vec<_>>()
        .join(".")
}

/// True when `T` still holds a canary put in place of the string at `path` (or of its key `key`):
/// the field takes any text. A field `T` refuses the canary for, or drops it from, is fixed by code.
fn accepts_any_text<T: Serialize + DeserializeOwned>(
    root: &Value,
    path: &[Step],
    key: Option<&str>,
) -> bool {
    let mut probe = root.clone();
    let mut at = &mut probe;
    for step in path {
        at = match step {
            Step::Key(k) => &mut at[k.as_str()],
            Step::Index(i) => &mut at[*i],
        };
    }
    match key {
        None => *at = Value::String(CANARY.into()),
        Some(k) => {
            let Some(map) = at.as_object_mut() else {
                return true;
            };
            let v = map.remove(k).unwrap_or(Value::Null);
            map.insert(CANARY.into(), v);
        }
    }
    serde_json::from_value::<T>(probe)
        .ok()
        .and_then(|t| serde_json::to_string(&t).ok())
        .is_some_and(|s| s.contains(CANARY))
}

/// HMAC-SHA256 (RFC 2104) for a key of at most one block.
fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut inner = [0x36u8; 64];
    let mut outer = [0x5cu8; 64];
    for (i, k) in key.iter().take(64).enumerate() {
        inner[i] ^= k;
        outer[i] ^= k;
    }
    let digest = Sha256::new()
        .chain_update(inner)
        .chain_update(msg)
        .finalize();
    Sha256::new()
        .chain_update(outer)
        .chain_update(digest)
        .finalize()
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_matches_rfc_4231_case_1() {
        let mac = hmac_sha256(&[0x0b; 20], b"Hi There");
        let hex: String = mac.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
    }

    #[test]
    fn guard_refuses_free_text_a_rebuild_missed_and_masks_private_keys() {
        let mut scrubber = Scrubber::with_key([7; 32]);
        let pkt = |error: &str| WirePacket {
            seq: 1,
            batch_id: 1,
            mono_ms: 0,
            wall_ms: 0,
            kind: WireKind::OpFailed {
                op: crate::engine::types::OpId(1),
                error: error.into(),
            },
        };
        let leaked = serde_json::to_value(pkt("/home/someone/secret")).unwrap();
        assert_eq!(
            scrubber.guard::<WirePacket>(&leaked),
            Err("kind.error".into())
        );
        let clean = serde_json::to_value(pkt("")).unwrap();
        assert_eq!(scrubber.guard::<WirePacket>(&clean), Ok(()));

        let mut nested = serde_json::Map::new();
        nested.insert("Private Key".into(), Value::Null);
        let frame = WirePacket {
            kind: WireKind::Frame {
                conn: crate::engine::types::ConnId(1),
                frame: ClientFrame::Nested {
                    record: RawNested { fields: nested },
                },
            },
            ..pkt("")
        };
        let leaked = serde_json::to_value(frame).unwrap();
        assert_eq!(
            scrubber.guard::<WirePacket>(&leaked),
            Err("kind.frame.record.fields.?".into())
        );
    }
}
