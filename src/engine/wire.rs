//! Layer 0 — Edge / Wire packets.
//! Every external byte or OS observation is parsed once into strongly typed `WirePacket`s.
//! Only `WirePacket` crosses the dispatcher FIFO and gets logged to `inputs-*.jsonl`.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::engine::types::{
    ConnId, LeaseId, OpId, OversizeKind, OwnerId, PriorityClass, ProcKey, RunId, UserId,
};
use crate::pool::Want;

/// Maximum runs retained from a `WANT` line's `model=` field (#45-9).
pub const MAX_MODEL_RUNS: usize = 10;

/// One serialized input delivered to `engine::step_batch`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WirePacket {
    pub seq: u64,
    pub batch_id: u64,
    pub mono_ms: u64,
    pub wall_ms: u64,
    pub kind: WireKind,
}

/// Exhaustive set of external inputs and handler completions.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WireKind {
    ConnOpened {
        conn: ConnId,
        peer: Option<ProcKey>,
        /// The peer's uid from `SO_PEERCRED` (absent from a trace recorded before it was read).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        user: Option<UserId>,
    },
    Frame {
        conn: ConnId,
        frame: ClientFrame,
    },
    ConnClosed {
        conn: ConnId,
    },
    Tick,
    TickWithoutSocket,
    Signal {
        signal: TermSignal,
    },
    Sampled {
        op: OpId,
        sample: Box<MachineSample>,
    },
    ContainerVmProbed {
        op: OpId,
        vm_mem_mb: Option<usize>,
    },
    /// The lease's FIFO, from the descriptor its client sent with `REQ`, is held open.
    FifoMade {
        op: OpId,
        lease: LeaseId,
    },
    TokensTaken {
        op: OpId,
        lease: LeaseId,
        n: usize,
    },
    TokensPut {
        op: OpId,
        lease: LeaseId,
        n: usize,
    },
    FifoRemoved {
        op: OpId,
        lease: LeaseId,
    },
    KillDone {
        op: OpId,
        target: OwnerId,
        killed: bool,
    },
    LeaveResult {
        op: OpId,
        outcome: LeaveOutcome,
    },
    OpFailed {
        op: OpId,
        error: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TermSignal {
    SigTerm,
    SigInt,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum LeaveOutcome {
    Left,
    Busy,
    RestoreFailed { error: String },
}

/// Strongly typed client protocol frame parsed once at the socket reader edge.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum ClientFrame {
    Want(Box<WantFrame>),
    Req(ReqObservation),
    Pgid {
        pgid: i32,
        leader_start_time: Option<u64>,
    },
    /// `KILL_HANDLE <slice>`, with the slice's `cgroup.kill` descriptor passed over `SCM_RIGHTS`
    /// (ADR 0002 §4). The socket edge checks the descriptor and keeps it; this carries only the
    /// outcome: the validated slice directory, else why the descriptor was refused.
    KillHandle {
        slice: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cgroup: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refused: Option<String>,
    },
    Done,
    Cpu {
        ms: u64,
    },
    PeakMc {
        mc: u64,
    },
    ThrottledUsec {
        us: u64,
    },
    ContainerPeakMb {
        mb: u64,
    },
    /// Wrapper measured containers through rootful Docker's root-level slice
    /// (`/sys/fs/cgroup/nicely_<pid>.slice`).
    RootfulTwin,
    /// Task's containers in rootful Docker's root-level slice were still running at command exit.
    ContainerLeftRunning,
    /// Wrapper terminated a stopped child to avoid holding a grant (`SIGTTIN`/`SIGTTOU`/`SIGSTOP`/`SIGTSTP`).
    Stopped {
        sig: String,
    },
    Exit {
        rc: i32,
        peak_mb: u64,
    },
    Oom {
        grant_mb: usize,
        cap_mb: usize,
        peak_mb: usize,
    },
    Nested {
        record: RawNested,
    },
    Watch,
    Status,
    ShutdownIfIdle,
    /// `RETIRE_WHEN_IDLE`: leave at the first moment `SHUTDOWN_IF_IDLE` would be honoured, for a
    /// supervisor to start the new binary. Older servers ignore the line.
    RetireWhenIdle,
    /// Protocol mismatch detected on `WANT proto=...` or `REQ ... proto=...`.
    ProtocolMismatch {
        client_proto: String,
    },
    /// `REQ` without `proto=`: a `nicely run` older than [`crate::identity::RUN_MIN_CLIENT_VERSION`],
    /// which connects to any server directly instead of handing off to its binary.
    RunClientTooOld,
    /// `REQ` without exactly one descriptor, or with one that isn't a FIFO owned by the peer
    /// (ADR 0002 §4): refused at the socket boundary, before any lease exists.
    FifoRefused {
        reason: String,
    },
    /// Syntactically invalid `WANT` or `REQ` that warrants an `ERR bad request` reply.
    BadRequest,
    /// Unknown line from a newer or older client: ignored per CONTRIBUTING.md.
    Unknown,
}

/// Parsed `WANT` request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WantFrame {
    pub want: Want,
    pub class: PriorityClass,
    pub est_ms: u64,
    pub group: String,
    pub task: String,
    pub run: String,
    pub thread: Option<String>,
    /// Unique per-task identifier from the additive `task_id=` wire key (matches `NICELY_TASK_ID`
    /// and `--label=nicely.task=<id>`), `None` when omitted by an older wrapper.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Opaque `NICELY_TAGS` pairs from the additive `tags=` wire key (empty when absent or
    /// invalid). Recorded on the task event only: nothing schedules, sizes or learns from them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, String>,
    /// The checkout's lowercase `owner/name` from the additive `repo=` wire key (`None` when
    /// absent or invalid). Recorded on the task event only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    pub pid: Option<i32>,
    pub enforce: Option<String>,
    pub hist_mb: Option<usize>,
    pub hist_cores: Option<f64>,
    pub hist_cap: Option<f64>,
    /// Measured 1 s peak in millicores from recent clean runs (`peak_mc=` additive wire key).
    pub hist_peak_mc: Option<u64>,
    /// Up to 10 `(serial_ms, work_ms, spread)` runs from `model=`.
    pub model: Vec<(u64, u64, f64)>,
    pub wait_updates: bool,
    /// Declared container memory (MB) from the additive `cmem=` wire key (`0` when absent).
    #[serde(default)]
    pub container_mem_mb: usize,
    /// Declared container memory per worker (MB) from the additive `cmem_pw=` wire key (`0` when absent).
    #[serde(default)]
    pub container_mem_per_worker_mb: usize,
    /// True when the task ran with `--unmeasured` (`unmeasured=1` additive wire key).
    #[serde(default)]
    pub unmeasured: bool,
    /// The standing booking it joins, from the additive `share=` wire key (`None` when absent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share: Option<String>,
    /// The container floors `(Cfix, Cpw)` a `--docker` task declared (`docker=F,P` additive wire
    /// key). Its `container_mem_*` then carry the learned booking.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docker_declared: Option<(usize, usize)>,
    /// True when a top-level Linux task runs without a systemd scope, so no cgroup holds it to its
    /// grant (`unscoped=1` additive wire key).
    #[serde(default)]
    pub unscoped: bool,
    /// Original arrival (epoch ms) of a queued task re-asking after its server went away
    /// (`arrived_ms=` additive wire key). The engine honours it only from before its own start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arrived_ms: Option<u64>,
}

impl WantFrame {
    /// True when either fixed or per-worker container memory was declared.
    pub fn has_container_mem(&self) -> bool {
        self.container_mem_mb > 0 || self.container_mem_per_worker_mb > 0
    }

    /// Declared container memory (MB) at `width`: `C(w) = container_mem_mb + container_mem_per_worker_mb * w`.
    pub fn container_mem_at(&self, width: usize) -> usize {
        self.container_mem_mb
            .saturating_add(width.saturating_mul(self.container_mem_per_worker_mb))
    }
}

/// Fresh request-time ancestry observation attached to `REQ` at the socket edge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReqObservation {
    pub want: usize,
    pub class: PriorityClass,
    pub peer: Option<ProcKey>,
    pub peer_pgid: Option<i32>,
    /// Full ancestor chain walked at `REQ` time, including PID 1.
    pub ancestors: Vec<ProcKey>,
    /// Parent of the caller's process-group leader (recognises reparented children in a task's pgrp).
    pub pgrp_leader_parent: Option<ProcKey>,
    /// Fixed memory (MB) the lease books, from the additive `mem=` key (`0` when absent).
    #[serde(default)]
    pub mem_fixed_mb: usize,
    /// Memory (MB) the server counts against its memory budget for each token the lease holds,
    /// from the additive `mem_pw=` key. `mem_per_worker_mb` also applies to the implicit slot.
    #[serde(default)]
    pub mem_per_worker_mb: usize,
    /// The lease's label for `top` and the event record, from the additive `task=` key.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub task: String,
}

impl ReqObservation {
    /// A request as the socket edge saw the request. `ancestry` holds the requesting peer's pgid,
    /// the peer's ancestors and the parent of the peer's process-group leader. The request's memory
    /// and label come from the `REQ` line's keys.
    pub fn new(
        want: usize,
        class: PriorityClass,
        peer: Option<ProcKey>,
        ancestry: (Option<i32>, Vec<ProcKey>, Option<ProcKey>),
    ) -> Self {
        let (peer_pgid, ancestors, pgrp_leader_parent) = ancestry;
        Self {
            want,
            class,
            peer,
            peer_pgid,
            ancestors,
            pgrp_leader_parent,
            mem_fixed_mb: 0,
            mem_per_worker_mb: 0,
            task: String::new(),
        }
    }

    /// Adds the request's memory and label from the `REQ` line's additive keys. Those keys are
    /// `mem=`, `mem_pw=` and `task=`.
    fn with_keys(mut self, fields: &[&str]) -> Self {
        for (k, v) in fields.iter().filter_map(|f| f.split_once('=')) {
            match k {
                "mem" => self.mem_fixed_mb = v.parse().unwrap_or(0),
                "mem_pw" => self.mem_per_worker_mb = v.parse().unwrap_or(0),
                "task" => self.task = dec_wire(v),
                _ => {}
            }
        }
        self
    }
}

/// Raw JSON object sent on a `NESTED <json>` line, parsed at the edge.
/// Keeps arbitrary legacy fields while Layer 4 enforces server-owned `t`, `kind: "task"`,
/// and explicit `null` for any missing `#45` fields.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RawNested {
    pub fields: serde_json::Map<String, serde_json::Value>,
}

/// Root frozen in `Effect::SampleMachine` so sampling is self-contained for its interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SampleRoot {
    pub id: OwnerId,
    pub pgid: Option<i32>,
    pub root_proc: Option<ProcKey>,
}

/// Per-root CPU/RSS measured over a coherent `[t_start, t_end]` interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootUsage {
    pub id: OwnerId,
    /// CPU time consumed during this interval (ms), reconciled for multi-generation reaping.
    pub cpu_ms: u64,
    /// Current resident memory of the root's tree (KB).
    pub rss_kb: u64,
    /// Current non-reclaimable memory (KB) of the task's Linux cgroup slice; see
    /// `parse_cgroup_nonreclaimable_bytes` for what counts. Absent on macOS, unsliced runs, leases, or when `memory.stat` is unavailable.
    /// Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_kb: Option<u64>,
    /// Whether this root's wrapper/leader is inside another surviving governed root's sampled union.
    pub overlaps_surviving_root: bool,
}

/// Self-contained machine sample delivered by the thin sampler handler.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachineSample {
    /// Monotonic interval duration in ms (`t_end - t_start`, >= 1).
    pub dt_ms: u64,
    /// Total machine busy CPU over the interval, in millicores (`busy_cores * 1000`).
    pub busy_mc: u64,
    /// Disjoint union of all governed trees over the interval, in millicores.
    pub ours_mc: u64,
    /// macOS background/maintenance QoS CPU strictly outside the governed union, in millicores.
    pub yielding_mc: u64,
    /// Per-root CPU/RSS deltas for the frozen `snapshot_roots`.
    pub per_root: Vec<RootUsage>,
    /// OS available memory (MB), capped by the ceiling cgroup on Linux when present.
    pub mem_avail_mb: usize,
    /// Current `memory.max` (MB) of the ceiling cgroup on Linux, if capped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    /// Container VM total RAM (MB) on macOS when Docker is reachable (`None` when off).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    /// Current total memory usage (MB, from `memory.current`) summed across the configured or
    /// default Linux daemon cgroups, when readable (`None` on macOS or when absent). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_mem_mb: Option<u64>,
    /// Current non-reclaimable anonymous memory (MB, from `memory.stat` `anon`) summed across the
    /// configured or default Linux daemon cgroups (`None` on macOS or when absent). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_mb: Option<u64>,
    /// As [`crate::engine::effect::SampleRecord::swap_used_bytes`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_used_bytes: Option<u64>,
    /// As [`crate::engine::effect::SampleRecord::swap_in_bytes_per_sec`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_in_bytes_per_sec: Option<f64>,
    /// As [`crate::engine::effect::SampleRecord::swap_out_bytes_per_sec`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_out_bytes_per_sec: Option<f64>,
    /// True when per-task slice memory can be read on this host (Linux with the memory controller
    /// delegated to the user's systemd manager), so no running slice means 0 governed slice memory.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub slice_mem_supported: bool,
    /// True if OS memory pressure backstop is active.
    pub mem_pressure: bool,
    /// Human-readable pressure string (`normal` | `warn` | `critical` | `psi N%`).
    pub pressure_label: String,
    /// 1-minute load average.
    pub load1: f64,
    /// Linux PSI cpu some avg10 (%).
    pub psi_cpu_pct: Option<f64>,
    /// Liveness of tracked run-owner PIDs for deterministic `run_finish`.
    pub run_liveness: Vec<(RunId, bool)>,
}

use crate::pool::is_zero_usize;

/// Strongly typed frame emitted by Layer 4 to a client socket.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
pub enum ServerFrame {
    GrantTask {
        cpus: usize,
        mem_mb: usize,
        #[serde(default, skip_serializing_if = "is_zero_usize")]
        cmem_host_mb: usize,
        #[serde(default, skip_serializing_if = "is_zero_usize")]
        cmem_vm_mb: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        alone: Option<OversizeKind>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        asked_client_mb: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mem_ceiling_mb: Option<usize>,
        /// The wrapper's pid as the kernel gives it to the server (`SO_PEERCRED`). A wrapper in
        /// another pid namespace (a sandbox) has another pid there; this one names its slice and
        /// scope, so they can't collide with another namespace's and the server finds them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        host_pid: Option<i32>,
    },
    /// The client's children reach the lease through the FIFO it made and passed (ADR 0002 §4).
    GrantLease {
        tokens: usize,
    },
    Wait {
        line: String,
    },
    /// Telemetry-only Docker daemon memory delta observed over an `--unmeasured` task's window
    /// on Linux. Sent back to the wrapper on `DONE` so it can record `dmb=`, `dsh=`, and optional
    /// `danon=` in history.
    DaemonStats {
        peak_mb: u64,
        shared: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anon_peak_mb: Option<u64>,
    },
    StatusText {
        body: String,
    },
    Bye,
    Busy,
    /// `SHUTDOWN_IF_IDLE` refused: a supervisor owns this server. Older wrappers read any reply
    /// but `BYE` as "the server stays".
    Supervised,
    /// `RETIRE_WHEN_IDLE` accepted: the server leaves at its first idle moment.
    Retiring,
    /// Refusal for an unavailable host resource (for example, lowest-width booking exceeds the
    /// Linux cgroup hard memory ceiling). Serializes as `ERR unavailable <message>\n`: new
    /// wrappers exit 69 (EX_UNAVAILABLE); older wrappers treat any non-WAIT/non-GRANT line as
    /// refusal and exit 70 without hanging.
    RefuseUnavailable {
        message: String,
    },
    Err {
        message: String,
    },
    /// The reply to `KILL_HANDLE`: whether the server keeps the slice's kill handle. The wrapper
    /// spawns its command only after it (ADR 0002 §4). Frozen with the frame (ADR 0002 §8).
    KillHandle {
        accepted: bool,
    },
}

impl ServerFrame {
    /// Wire representation sent to the client socket (always newline-terminated except multi-line
    /// `StatusText` which carries its own newlines).
    pub fn to_wire(&self) -> String {
        match self {
            Self::GrantTask {
                cpus,
                mem_mb,
                cmem_host_mb,
                cmem_vm_mb,
                alone,
                asked_client_mb,
                mem_ceiling_mb,
                host_pid,
            } => {
                let mut s = format!("GRANT {cpus} {mem_mb}");
                if *cmem_host_mb > 0 {
                    s.push_str(&format!(" cmem_host={cmem_host_mb}"));
                }
                if *cmem_vm_mb > 0 {
                    s.push_str(&format!(" cmem_vm={cmem_vm_mb}"));
                }
                if let Some(kind) = alone {
                    match *kind {
                        OversizeKind::HostMem {
                            asked_mb,
                            budget_mb,
                        } => {
                            s.push_str(&format!(" alone=host asked={asked_mb} budget={budget_mb}"));
                        }
                        OversizeKind::ContainerVm {
                            asked_mb,
                            budget_mb,
                        } => {
                            s.push_str(&format!(
                                " alone=vm vm_asked={asked_mb} vm_budget={budget_mb}"
                            ));
                        }
                        OversizeKind::Both {
                            asked_host_mb,
                            host_budget_mb,
                            asked_vm_mb,
                            vm_budget_mb,
                        } => {
                            s.push_str(&format!(
                                " alone=both asked={asked_host_mb} budget={host_budget_mb} vm_asked={asked_vm_mb} vm_budget={vm_budget_mb}"
                            ));
                        }
                    }
                }
                if let Some(ac) = asked_client_mb
                    && *ac > *mem_mb
                {
                    s.push_str(&format!(" asked_client={ac}"));
                }
                if let Some(ceil) = mem_ceiling_mb.filter(|&c| c > 0) {
                    s.push_str(&format!(" ceiling={ceil}"));
                }
                if let Some(pid) = host_pid {
                    s.push_str(&format!(" host_pid={pid}"));
                }
                s.push('\n');
                s
            }
            Self::GrantLease { tokens } => format!("GRANT {tokens}\n"),
            Self::Wait { line } => format!("WAIT {line}\n"),
            Self::DaemonStats {
                peak_mb,
                shared,
                anon_peak_mb,
            } => match anon_peak_mb {
                Some(anon) => format!("DAEMON dmb={peak_mb} dsh={shared} danon={anon}\n"),
                None => format!("DAEMON dmb={peak_mb} dsh={shared}\n"),
            },
            Self::StatusText { body } => body.clone(),
            Self::Bye => "BYE\n".into(),
            Self::Busy => "BUSY\n".into(),
            Self::Supervised => "SUPERVISED\n".into(),
            Self::Retiring => "RETIRING\n".into(),
            Self::RefuseUnavailable { message } => format!("ERR unavailable {message}\n"),
            Self::Err { message } => format!("ERR {message}\n"),
            Self::KillHandle { accepted: true } => "KILL_HANDLE ok\n".into(),
            Self::KillHandle { accepted: false } => "KILL_HANDLE refused\n".into(),
        }
    }
}

fn leave_request(word: &str) -> ClientFrame {
    if word == "RETIRE_WHEN_IDLE" {
        ClientFrame::RetireWhenIdle
    } else {
        ClientFrame::ShutdownIfIdle
    }
}

impl ClientFrame {
    /// Watchers and leave requesters don't keep an idle server alive (v0.5.0 contract).
    pub fn spares_idle(&self) -> bool {
        matches!(
            self,
            Self::Watch | Self::ShutdownIfIdle | Self::RetireWhenIdle
        )
    }
}

/// Parses a `WANT` line's `model=` field (`serial:work:spread,...`), keeping only the latest
/// [`MAX_MODEL_RUNS`] valid runs (#45-9).
pub fn parse_model(v: &str) -> Vec<(u64, u64, f64)> {
    let mut runs: Vec<(u64, u64, f64)> = v
        .split(',')
        .filter_map(|run| {
            let mut f = run.split(':');
            let (s, p, w) = (f.next()?, f.next()?, f.next()?);
            let w: f64 = w.parse().ok().filter(|w: &f64| w.is_finite())?;
            let (s, p): (u64, u64) = (s.parse().ok()?, p.parse().ok()?);
            (f.next().is_none() && (s, p) != (0, 0)).then_some((s, p, w))
        })
        .collect();
    if runs.len() > MAX_MODEL_RUNS {
        let keep_from = runs.len() - MAX_MODEL_RUNS;
        runs.drain(0..keep_from);
    }
    runs
}

/// Validates a `nicely.task` / `NICELY_TASK_ID` token: exactly 16 lowercase ASCII hex digits.
pub fn is_valid_task_id(s: &str) -> bool {
    s.len() == 16
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// A `repo` value a wrapper can have derived: lowercase `owner/name`, two plain segments.
pub fn is_valid_repo(s: &str) -> bool {
    let plain = |p: &str| {
        !matches!(p, "" | "." | "..")
            && p.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "._-".contains(c))
    };
    s.len() <= 200 && s.split_once('/').is_some_and(|(o, n)| plain(o) && plain(n))
}

/// Parses `NICELY_TAGS` (`k1=v1,k2=v2`): unique keys of 1-32 `[a-z0-9_.-]`, values of 0-128
/// printable ASCII without a comma, at most 16 pairs and 1 KiB in all. Empty means no tags.
pub fn parse_tags(s: &str) -> Result<BTreeMap<String, String>, String> {
    let mut tags = BTreeMap::new();
    if s.is_empty() {
        return Ok(tags);
    }
    if s.len() > 1024 {
        return Err(format!("{} bytes is over 1024", s.len()));
    }
    for pair in s.split(',') {
        let (k, v) = pair
            .split_once('=')
            .ok_or_else(|| format!("{pair:?} is not k=v"))?;
        if k.is_empty()
            || k.len() > 32
            || !k
                .bytes()
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-'))
        {
            return Err(format!("key {k:?} is not 1-32 of [a-z0-9_.-]"));
        }
        if v.len() > 128 || !v.bytes().all(|b| (b' '..=b'~').contains(&b)) {
            return Err(format!("value of {k:?} is not 0-128 printable ASCII"));
        }
        if tags.insert(k.to_string(), v.to_string()).is_some() {
            return Err(format!("key {k:?} repeats"));
        }
    }
    if tags.len() > 16 {
        return Err(format!("{} pairs is over 16", tags.len()));
    }
    Ok(tags)
}

/// Tags read back from a record (a nested line or the event log), kept only if `parse_tags`
/// would have accepted them.
pub fn tags_from_json(v: Option<&serde_json::Value>) -> BTreeMap<String, String> {
    let Some(map) =
        v.and_then(|v| serde_json::from_value::<BTreeMap<String, String>>(v.clone()).ok())
    else {
        return BTreeMap::new();
    };
    let joined: Vec<String> = map.iter().map(|(k, v)| format!("{k}={v}")).collect();
    parse_tags(&joined.join(","))
        .ok()
        .filter(|t| *t == map)
        .unwrap_or_default()
}

/// Decodes `%XX`-encoded values used on `WANT` lines.
pub fn dec_wire(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && let Some(hex) = s.get(i + 1..i + 3)
            && let Ok(v) = u8::from_str_radix(hex, 16)
        {
            out.push(v);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parses a single client protocol line at Layer 0.
/// For `REQ`, the caller supplies the request-time OS ancestry observation.
fn parse_nested(json: &str) -> ClientFrame {
    match serde_json::from_str::<serde_json::Value>(json) {
        Ok(serde_json::Value::Object(fields)) => ClientFrame::Nested {
            record: RawNested { fields },
        },
        _ => ClientFrame::Unknown,
    }
}

/// A `WANT LO HI PER FIXED CLASS [EST GROUP] [key=value...]` line's fields after `WANT`.
fn parse_want(
    [lo, hi, per, fixed, c]: [&str; 5],
    rest: &[&str],
    expected_proto: u32,
) -> ClientFrame {
    let est_ms = rest.first().and_then(|v| v.parse().ok()).unwrap_or(0);
    let group = rest.get(1).map_or_else(String::new, |g| (*g).to_string());
    let mut task = String::new();
    let mut run = String::new();
    let mut thread = None;
    let mut task_id = None;
    let mut tags = BTreeMap::new();
    let mut repo = None;
    let mut pid = None;
    let mut enforce = None;
    let mut hist_mb = None;
    let mut hist_cores = None;
    let mut hist_cap = None;
    let mut hist_peak_mc = None;
    let mut model = Vec::new();
    let mut wait_updates = false;
    let mut mem_cap = None;
    let mut container_mem_mb = 0usize;
    let mut container_mem_per_worker_mb = 0usize;
    let mut unmeasured = false;
    let mut share = None;
    let mut unscoped = false;
    let mut arrived_ms = None;

    for (k, v) in rest.iter().skip(2).filter_map(|f| f.split_once('=')) {
        match k {
            "task" => task = dec_wire(v),
            "run" => run = dec_wire(v),
            "thread" => thread = Some(dec_wire(v)),
            "task_id" => task_id = is_valid_task_id(v).then(|| v.to_string()),
            "tags" => tags = parse_tags(&dec_wire(v)).unwrap_or_default(),
            "repo" => repo = is_valid_repo(v).then(|| v.to_string()),
            "pid" => pid = v.parse().ok(),
            "enforce" => enforce = Some(dec_wire(v)),
            "hist" => hist_mb = v.parse().ok(),
            "cores" => hist_cores = v.parse().ok().filter(|c: &f64| c.is_finite()),
            "cap" => hist_cap = v.parse().ok().filter(|c: &f64| c.is_finite()),
            "peak_mc" => hist_peak_mc = v.parse().ok(),
            "model" => model = parse_model(v),
            "wait" => wait_updates = v == "1",
            "mem_cap_mb" => mem_cap = v.parse::<usize>().ok().filter(|&c| c > 0),
            "cmem" => container_mem_mb = v.parse().unwrap_or(0),
            "cmem_pw" => container_mem_per_worker_mb = v.parse().unwrap_or(0),
            "unmeasured" => unmeasured = v == "1",
            "share" => share = Some(dec_wire(v)),
            "unscoped" => unscoped = v == "1",
            "arrived_ms" => arrived_ms = v.parse().ok(),
            _ => {}
        }
    }

    let docker_declared = rest.iter().copied().find_map(parse_docker_key);
    if let Some(mismatch) = want_proto_mismatch(rest, expected_proto) {
        return mismatch;
    }

    match (
        lo.parse::<usize>(),
        hi.parse::<usize>(),
        per.parse::<usize>(),
        fixed.parse::<usize>(),
        PriorityClass::parse(c),
    ) {
        (Ok(cpu_min), Ok(cpu_max), Ok(mem_per_worker), Ok(mem_fixed), Some(class))
            if cpu_min >= 1 && cpu_max >= cpu_min =>
        {
            ClientFrame::Want(Box::new(WantFrame {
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
                task,
                run,
                thread,
                task_id,
                tags,
                repo,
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
                docker_declared,
                share,
                unscoped,
                arrived_ms,
            }))
        }
        _ => ClientFrame::BadRequest,
    }
}

/// The mismatch a `WANT` reports when its `proto=` (`1` when absent) isn't the server's.
fn want_proto_mismatch(rest: &[&str], expected_proto: u32) -> Option<ClientFrame> {
    let raw_proto = rest.iter().find_map(|f| f.strip_prefix("proto="));
    let proto = raw_proto.map_or(Some(1), |v| v.parse::<u32>().ok());
    (proto != Some(expected_proto)).then(|| ClientFrame::ProtocolMismatch {
        client_proto: raw_proto.unwrap_or("?").to_string(),
    })
}

/// `docker=F,P`: the container memory floors a `--docker` task declared.
fn parse_docker_key(field: &str) -> Option<(usize, usize)> {
    let (fixed, per) = field.strip_prefix("docker=")?.split_once(',')?;
    Some((fixed.parse().ok()?, per.parse().ok()?))
}

/// A `REQ N CLASS proto=P [key=value...]` line's fields after `REQ`.
fn parse_req(
    n: &str,
    c: &str,
    rest: &[&str],
    expected_proto: u32,
    req_obs: impl FnOnce(usize, PriorityClass) -> ReqObservation,
) -> ClientFrame {
    match rest.iter().find_map(|f| f.strip_prefix("proto=")) {
        // Every `nicely run` that says its protocol hands off to the server's binary first.
        None => ClientFrame::RunClientTooOld,
        Some(p) if p.parse::<u32>().ok() != Some(expected_proto) => ClientFrame::ProtocolMismatch {
            client_proto: p.to_string(),
        },
        Some(_) => match (n.parse::<usize>(), PriorityClass::parse(c)) {
            (Ok(want), Some(class)) if want >= 1 => {
                ClientFrame::Req(req_obs(want, class).with_keys(rest))
            }
            _ => ClientFrame::BadRequest,
        },
    }
}

/// A `PGID P [START]` line's fields after `PGID`.
fn parse_pgid(p: &str, start: Option<&str>) -> ClientFrame {
    match (p.parse::<i32>(), start.map(str::parse::<u64>).transpose()) {
        (Ok(pgid), Ok(leader_start_time)) => ClientFrame::Pgid {
            pgid,
            leader_start_time,
        },
        _ => ClientFrame::Unknown,
    }
}

pub fn parse_client_line(
    line: &str,
    expected_proto: u32,
    req_obs: impl FnOnce(usize, PriorityClass) -> ReqObservation,
) -> ClientFrame {
    let trimmed = line.trim_end_matches(['\r', '\n']);
    if let Some(json) = trimmed.strip_prefix("NESTED ") {
        return parse_nested(json);
    }

    let parts: Vec<&str> = trimmed.split_whitespace().collect();
    match parts.as_slice() {
        ["REQ", n, c, rest @ ..] => parse_req(n, c, rest, expected_proto, req_obs),
        ["REQ", ..] => ClientFrame::BadRequest,
        ["PGID", p] => parse_pgid(p, None),
        ["PGID", p, st] => parse_pgid(p, Some(st)),
        ["KILL_HANDLE", slice] => ClientFrame::KillHandle {
            slice: (*slice).to_string(),
            cgroup: None,
            refused: Some("no descriptor".into()),
        },
        ["WANT", lo, hi, per, fixed, c, rest @ ..] => {
            parse_want([lo, hi, per, fixed, c], rest, expected_proto)
        }
        ["WANT", ..] => ClientFrame::BadRequest,
        ["DONE"] => ClientFrame::Done,
        ["CPU", ms] => ms
            .parse()
            .map_or(ClientFrame::Unknown, |ms| ClientFrame::Cpu { ms }),
        ["PEAK_MC", mc] => mc
            .parse()
            .map_or(ClientFrame::Unknown, |mc| ClientFrame::PeakMc { mc }),
        ["THROTTLED_USEC", us] => us
            .parse()
            .map_or(ClientFrame::Unknown, |us| ClientFrame::ThrottledUsec { us }),
        ["CONTAINER_PEAK_MB", mb] => {
            mb.parse()
                .map_or(ClientFrame::Unknown, |mb| ClientFrame::ContainerPeakMb {
                    mb,
                })
        }
        ["CONTAINER_CGROUP", "rootful-twin"] => ClientFrame::RootfulTwin,
        ["CONTAINER_LEFT_RUNNING", "1"] => ClientFrame::ContainerLeftRunning,
        ["STOPPED", sig] if matches!(*sig, "SIGTTIN" | "SIGTTOU" | "SIGSTOP" | "SIGTSTP") => {
            ClientFrame::Stopped {
                sig: (*sig).to_string(),
            }
        }
        ["EXIT", rc, peak] => match (rc.parse(), peak.parse()) {
            (Ok(rc), Ok(peak_mb)) => ClientFrame::Exit { rc, peak_mb },
            _ => ClientFrame::Unknown,
        },
        ["OOM", g, cap, peak] => match (g.parse(), cap.parse(), peak.parse()) {
            (Ok(grant_mb), Ok(cap_mb), Ok(peak_mb)) => ClientFrame::Oom {
                grant_mb,
                cap_mb,
                peak_mb,
            },
            _ => ClientFrame::Unknown,
        },
        ["WATCH"] => ClientFrame::Watch,
        ["STATUS"] => ClientFrame::Status,
        [w @ ("SHUTDOWN_IF_IDLE" | "RETIRE_WHEN_IDLE")] => leave_request(w),
        _ => ClientFrame::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dummy_obs(want: usize, class: PriorityClass) -> ReqObservation {
        ReqObservation {
            want,
            class,
            peer: None,
            peer_pgid: None,
            ancestors: Vec::new(),
            pgrp_leader_parent: None,
            mem_fixed_mb: 0,
            mem_per_worker_mb: 0,
            task: String::new(),
        }
    }

    #[test]
    fn labels_decode_utf8_and_leave_invalid_percent_escapes_intact() {
        assert_eq!(dec_wire("caf%C3%A9"), "café");
        assert_eq!(dec_wire("job%xé"), "job%xé");
    }

    #[test]
    fn model_keeps_only_the_latest_ten_valid_runs() {
        let raw: Vec<String> = (1..=4000).map(|i| format!("{i}:100:2.0")).collect();
        let parsed = parse_model(&raw.join(","));
        assert_eq!(parsed.len(), 10);
        assert_eq!(parsed[0].0, 3991);
        assert_eq!(parsed[9].0, 4000);
    }

    #[test]
    fn want_parses_additive_peak_mc_and_rejects_protocol_mismatch() {
        let f = parse_client_line(
            "WANT 1 4 100 50 gate 2500 g1 task=check run=ci peak_mc=350 proto=1",
            1,
            dummy_obs,
        );
        match f {
            ClientFrame::Want(w) => {
                assert_eq!(w.want.cpu_min, 1);
                assert_eq!(w.want.cpu_max, 4);
                assert_eq!(w.hist_peak_mc, Some(350));
                assert_eq!(w.class, PriorityClass::Gate);
            }
            other => panic!("unexpected frame: {other:?}"),
        }

        let bad = parse_client_line("WANT 1 1 0 0 background 0 g task=t proto=99", 1, dummy_obs);
        assert_eq!(
            bad,
            ClientFrame::ProtocolMismatch {
                client_proto: "99".into()
            }
        );
    }

    #[test]
    fn a_kill_handle_line_alone_carries_no_descriptor_and_is_refused() {
        let f = parse_client_line("KILL_HANDLE nicely_5.slice\n", 3, |_, _| unreachable!());
        let ClientFrame::KillHandle {
            slice,
            cgroup,
            refused,
        } = f
        else {
            panic!("{f:?}");
        };
        assert_eq!(slice, "nicely_5.slice");
        assert_eq!(cgroup, None);
        assert!(refused.is_some());
        // Anything else is a line this server doesn't know, ignored.
        for line in ["KILL_HANDLE\n", "KILL_HANDLE a b\n"] {
            assert_eq!(
                parse_client_line(line, 3, |_, _| unreachable!()),
                ClientFrame::Unknown
            );
        }
    }

    #[test]
    fn req_says_its_protocol_and_one_that_does_not_is_an_old_nicely_run() {
        let granted = ClientFrame::Req(dummy_obs(3, PriorityClass::Gate));
        assert_eq!(
            parse_client_line("REQ 3 gate proto=7", 7, dummy_obs),
            granted
        );
        assert_eq!(
            parse_client_line("REQ 3 gate proto=7 from_a_newer_version=1", 7, dummy_obs),
            granted,
            "later fields are additive"
        );
        // A new `nicely run` sends the lease's memory and label. An older `nicely run` sends
        // neither. A lease from an older `nicely run` books no memory.
        let mut booked = dummy_obs(3, PriorityClass::Gate);
        (booked.mem_fixed_mb, booked.mem_per_worker_mb) = (1550, 900);
        booked.task = "web:e2e run".into();
        assert_eq!(
            parse_client_line(
                "REQ 3 gate proto=7 mem=1550 mem_pw=900 task=web:e2e%20run",
                7,
                dummy_obs
            ),
            ClientFrame::Req(booked)
        );
        assert_eq!(
            parse_client_line("REQ 3 gate", 7, dummy_obs),
            ClientFrame::RunClientTooOld
        );
        assert_eq!(
            parse_client_line("REQ 0 gate", 7, dummy_obs),
            ClientFrame::RunClientTooOld,
            "an old client is told so before anything else"
        );
        assert_eq!(
            parse_client_line("REQ 3 gate proto=6", 7, dummy_obs),
            ClientFrame::ProtocolMismatch {
                client_proto: "6".into()
            }
        );
        for bad in [
            "REQ 0 gate proto=7",
            "REQ 3 nope proto=7",
            "REQ x gate proto=7",
            "REQ",
        ] {
            assert_eq!(
                parse_client_line(bad, 7, dummy_obs),
                ClientFrame::BadRequest,
                "{bad}"
            );
        }
    }

    #[test]
    fn single_line_frames_parse_to_their_client_frame_or_unknown() {
        let stopped = |sig: &str| ClientFrame::Stopped {
            sig: sig.to_string(),
        };
        for (line, expected) in [
            ("FROM_A_NEWER_VERSION x=1", ClientFrame::Unknown),
            ("NESTED not json", ClientFrame::Unknown),
            (
                "THROTTLED_USEC 250000",
                ClientFrame::ThrottledUsec { us: 250_000 },
            ),
            ("THROTTLED_USEC nope", ClientFrame::Unknown),
            ("CONTAINER_CGROUP rootful-twin", ClientFrame::RootfulTwin),
            ("CONTAINER_CGROUP unknown-kind", ClientFrame::Unknown),
            (
                "CONTAINER_LEFT_RUNNING 1",
                ClientFrame::ContainerLeftRunning,
            ),
            ("CONTAINER_LEFT_RUNNING 0", ClientFrame::Unknown),
            ("STOPPED SIGTTIN", stopped("SIGTTIN")),
            ("STOPPED SIGTTOU", stopped("SIGTTOU")),
            ("STOPPED SIGSTOP", stopped("SIGSTOP")),
            ("STOPPED SIGTSTP", stopped("SIGTSTP")),
            ("STOPPED", ClientFrame::Unknown),
            ("STOPPED SIGTERM", ClientFrame::Unknown),
            ("STOPPED BOGUS", ClientFrame::Unknown),
            ("STOPPED SIGTTOU extra", ClientFrame::Unknown),
        ] {
            assert_eq!(parse_client_line(line, 1, dummy_obs), expected, "{line}");
        }
        let nested = r#"NESTED {"task":"inner","width":1}"#;
        assert!(
            matches!(
                parse_client_line(nested, 1, dummy_obs),
                ClientFrame::Nested { .. }
            ),
            "{nested}"
        );
    }

    #[test]
    fn want_additive_keys_parse_and_bad_values_fall_back() {
        type Check = fn(&str, &WantFrame);
        fn capped_want() -> Want {
            Want {
                cpu_min: 1,
                cpu_max: 32,
                mem_per_worker: 83,
                mem_fixed: 2413,
                mem_cap: Some(3243),
            }
        }
        let capped = capped_want();
        let capped_line = format!(
            "WANT {} {} {} {} gate 5000 g1 task=check run=ci proto=1{}",
            capped.cpu_min,
            capped.cpu_max,
            capped.mem_per_worker,
            capped.mem_fixed,
            crate::wrapper::mem_cap_key(&capped)
        );
        let repo_line =
            |repo: &str| format!("WANT 1 4 0 512 gate 0 g1 task=t run=ci repo={repo} proto=1");

        let mut rows: Vec<(&str, String, Check)> = vec![
            (
                "cmem=2048",
                "WANT 1 4 100 50 gate 2500 g1 task=check run=ci cmem=2048 proto=1".into(),
                |row, w| assert_eq!(w.container_mem_mb, 2048, "{row}"),
            ),
            (
                "cmem absent",
                "WANT 1 4 100 50 gate 2500 g1 task=check run=ci proto=1".into(),
                |row, w| assert_eq!(w.container_mem_mb, 0, "{row}"),
            ),
            (
                "cmem=bogus",
                "WANT 1 4 100 50 gate 2500 g1 task=check run=ci cmem=bogus proto=1".into(),
                |row, w| assert_eq!(w.container_mem_mb, 0, "{row}"),
            ),
            (
                "cmem=400 cmem_pw=600",
                "WANT 1 6 100 50 gate 2500 g1 task=check run=ci cmem=400 cmem_pw=600 proto=1"
                    .into(),
                |row, w| {
                    assert_eq!(w.container_mem_mb, 400, "{row}");
                    assert_eq!(w.container_mem_per_worker_mb, 600, "{row}");
                    assert!(w.has_container_mem(), "{row}");
                    assert_eq!(w.container_mem_at(6), 4000, "{row}");
                },
            ),
            (
                "cmem_pw=500 only",
                "WANT 1 6 100 50 gate 2500 g1 task=check run=ci cmem_pw=500 proto=1".into(),
                |row, w| {
                    assert_eq!(w.container_mem_mb, 0, "{row}");
                    assert_eq!(w.container_mem_per_worker_mb, 500, "{row}");
                    assert!(w.has_container_mem(), "{row}");
                    assert_eq!(w.container_mem_at(3), 1500, "{row}");
                },
            ),
            (
                "cmem_pw=bogus",
                "WANT 1 6 100 50 gate 2500 g1 task=check run=ci cmem_pw=bogus proto=1".into(),
                |row, w| {
                    assert_eq!(w.container_mem_per_worker_mb, 0, "{row}");
                    assert!(!w.has_container_mem(), "{row}");
                },
            ),
            // Newer wrapper -> newer server: task_id is parsed and preserved.
            (
                "task_id=deadbeef01234567",
                "WANT 1 4 0 512 gate 0 g1 task=test run=ci task_id=deadbeef01234567 proto=1".into(),
                |row, w| assert_eq!(w.task_id.as_deref(), Some("deadbeef01234567"), "{row}"),
            ),
            // Older wrapper -> newer server: absent task_id defaults to None.
            (
                "task_id absent",
                "WANT 1 4 0 512 gate 0 g1 task=test run=ci proto=1".into(),
                |row, w| assert_eq!(w.task_id, None, "{row}"),
            ),
            (
                "empty task_id is treated as absent",
                "WANT 1 4 0 512 gate 0 g1 task=test run=ci task_id= proto=1".into(),
                |row, w| assert_eq!(w.task_id, None, "{row}"),
            ),
            // Newer wrapper -> older server behavior: unknown k=v tokens on WANT are ignored.
            (
                "unknown_future_key is ignored",
                "WANT 1 4 0 512 gate 0 g1 task=test run=ci unknown_future_key=abc123 proto=1"
                    .into(),
                |row, w| {
                    assert_eq!(w.task, "test", "{row}");
                    assert_eq!(w.run, "ci", "{row}");
                    assert_eq!(w.task_id, None, "{row}");
                },
            ),
            ("mem_cap_mb from mem_cap_key", capped_line, |row, w| {
                assert_eq!(w.want, capped_want(), "{row}")
            }),
            // Old WANT line without mem_cap_mb parses as uncapped (None).
            (
                "mem_cap_mb absent",
                "WANT 1 32 83 2413 gate 5000 g1 task=check run=ci proto=1".into(),
                |row, w| {
                    assert_eq!(w.want.mem_cap, None, "{row}");
                    assert_eq!(w.want.mem_fixed, 2413, "{row}");
                    assert_eq!(w.want.mem_per_worker, 83, "{row}");
                },
            ),
            (
                "repo=supertest-ai/supertest",
                repo_line("supertest-ai/supertest"),
                |row, w| assert_eq!(w.repo.as_deref(), Some("supertest-ai/supertest"), "{row}"),
            ),
            ("repo=a.b_c-1/x.y", repo_line("a.b_c-1/x.y"), |row, w| {
                assert_eq!(w.repo.as_deref(), Some("a.b_c-1/x.y"), "{row}")
            }),
            (
                "repo absent",
                "WANT 1 4 0 512 gate 0 g1 task=t run=ci proto=1".into(),
                |row, w| assert_eq!(w.repo, None, "{row}"),
            ),
            (
                "tags=job=1,wf=CI%20build",
                "WANT 1 4 0 512 gate 0 g1 task=t run=ci tags=job=1,wf=CI%20build proto=1".into(),
                |row, w| {
                    assert_eq!(
                        w.tags.get("wf").map(String::as_str),
                        Some("CI build"),
                        "{row}"
                    );
                    assert_eq!(w.tags.get("job").map(String::as_str), Some("1"), "{row}");
                },
            ),
            (
                "tags absent",
                "WANT 1 4 0 512 gate 0 g1 task=t run=ci proto=1".into(),
                |row, w| assert!(w.tags.is_empty(), "{row}"),
            ),
            (
                "tags=BAD=1",
                "WANT 1 4 0 512 gate 0 g1 task=t run=ci tags=BAD=1 proto=1".into(),
                |row, w| assert!(w.tags.is_empty(), "{row}"),
            ),
        ];
        // Zero or malformed mem_cap_mb values are treated as uncapped.
        for bad in ["mem_cap_mb=0", "mem_cap_mb=bogus", "mem_cap_mb="] {
            rows.push((
                bad,
                format!("WANT 1 32 83 2413 gate 5000 g1 task=check run=ci {bad} proto=1"),
                |row, w| assert_eq!(w.want.mem_cap, None, "{row} must parse as uncapped"),
            ));
        }
        // The server drops a repo no wrapper would derive, such as a URL, a host or capitals.
        for bad in [
            "Supertest-AI/supertest",
            "https%3A%2F%2Fgithub.com%2Fa%2Fb",
            "github.com/a/b",
            "a",
            "a/",
            "/b",
            "../b",
            "a/..",
            "a%20b/c",
        ] {
            rows.push((bad, repo_line(bad), |row, w| {
                assert_eq!(w.repo, None, "must drop {row:?}")
            }));
        }

        for (row, line, check) in rows {
            match parse_client_line(&line, 1, dummy_obs) {
                ClientFrame::Want(w) => check(row, &w),
                other => panic!("{row}: unexpected frame: {other:?}"),
            }
        }
    }

    #[test]
    fn grant_task_to_wire_emits_additive_cmem_host_only_when_nonzero() {
        assert_eq!(
            ServerFrame::GrantTask {
                cpus: 2,
                mem_mb: 100,
                cmem_host_mb: 0,
                cmem_vm_mb: 0,
                alone: None,
                asked_client_mb: None,
                mem_ceiling_mb: None,
                host_pid: None,
            }
            .to_wire(),
            "GRANT 2 100\n"
        );
        assert_eq!(
            ServerFrame::GrantTask {
                cpus: 2,
                mem_mb: 100,
                cmem_host_mb: 300,
                cmem_vm_mb: 0,
                alone: None,
                asked_client_mb: None,
                mem_ceiling_mb: None,
                host_pid: None,
            }
            .to_wire(),
            "GRANT 2 100 cmem_host=300\n"
        );
        assert_eq!(
            ServerFrame::GrantTask {
                cpus: 2,
                mem_mb: 100,
                cmem_host_mb: 0,
                cmem_vm_mb: 2048,
                alone: None,
                asked_client_mb: None,
                mem_ceiling_mb: None,
                host_pid: None,
            }
            .to_wire(),
            "GRANT 2 100 cmem_vm=2048\n"
        );
    }

    #[test]
    fn telemetry_wire_frames_parse_unmeasured_container_peak_and_format_daemon_stats() {
        let f_unm = parse_client_line(
            "WANT 4 4 0 512 gate 0 g1 task=build run=ci unmeasured=1 share=docker-build cmem=900 docker=0,300 proto=1",
            1,
            dummy_obs,
        );
        match f_unm {
            ClientFrame::Want(w) => {
                assert!(w.unmeasured);
                assert_eq!(w.share.as_deref(), Some("docker-build"));
                assert_eq!(
                    (w.container_mem_mb, w.docker_declared),
                    (900, Some((0, 300)))
                );
            }
            other => panic!("unexpected frame: {other:?}"),
        }
        let f_meas = parse_client_line(
            "WANT 4 4 0 512 gate 0 g1 task=test run=ci proto=1",
            1,
            dummy_obs,
        );
        match f_meas {
            ClientFrame::Want(w) => {
                assert!(!w.unmeasured && w.share.is_none() && w.docker_declared.is_none())
            }
            other => panic!("unexpected frame: {other:?}"),
        }

        assert_eq!(
            parse_client_line("CONTAINER_PEAK_MB 1450", 1, dummy_obs),
            ClientFrame::ContainerPeakMb { mb: 1450 }
        );
        assert_eq!(
            parse_client_line("CONTAINER_PEAK_MB nope", 1, dummy_obs),
            ClientFrame::Unknown
        );
        assert_eq!(
            ServerFrame::DaemonStats {
                peak_mb: 980,
                shared: 2,
                anon_peak_mb: None,
            }
            .to_wire(),
            "DAEMON dmb=980 dsh=2\n"
        );
        assert_eq!(
            ServerFrame::DaemonStats {
                peak_mb: 980,
                shared: 2,
                anon_peak_mb: Some(410),
            }
            .to_wire(),
            "DAEMON dmb=980 dsh=2 danon=410\n"
        );
    }

    #[test]
    fn task_id_validator_and_wire_parser_reject_malformed_values() {
        assert!(is_valid_task_id("0123456789abcdef"));
        assert!(is_valid_task_id("fedcba9876543210"));

        let oversized = "a".repeat(4096);
        let invalid_ids = [
            "",
            "12345",
            "0123456789abcde",    // 15 chars
            "0123456789abcdef0",  // 17 chars
            "0123456789ABCDEF",   // uppercase hex
            "0123456789abcdeg",   // non-hex
            "01234567 89abcde",   // space
            "01234567%2089abc",   // percent-encoded space
            "01234567=89abcde",   // equals
            "01234567\n89abcde",  // newline
            "01234567%0A89abc",   // percent-encoded newline
            "01234567%0a89abc",   // lowercase percent-encoded newline
            "\x1b[31m0123456789", // raw ANSI ESC
            "%1B[31m012345678",   // percent-encoded ANSI ESC
            oversized.as_str(),   // oversized
        ];

        for bad in invalid_ids {
            assert!(!is_valid_task_id(bad), "validator must reject {bad:?}");
            // Note: raw spaces/newlines split WANT tokens, so test both raw and percent-encoded wire values.
            let line = format!("WANT 1 4 0 512 gate 0 g1 task=test run=ci task_id={bad} proto=1");
            match parse_client_line(&line, 1, dummy_obs) {
                ClientFrame::Want(w) => {
                    assert_eq!(w.task_id, None, "WANT must drop invalid task_id {bad:?}");
                }
                other => panic!("unexpected frame for {bad:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn tags_parse_within_their_limits_and_reject_everything_else() {
        let ok = parse_tags("job=123,pr=45,wf.name=CI build 100%=ok,empty=").unwrap();
        assert_eq!(
            ok.iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("empty", ""),
                ("job", "123"),
                ("pr", "45"),
                ("wf.name", "CI build 100%=ok")
            ]
        );
        assert!(parse_tags("").unwrap().is_empty());

        let k32 = "k".repeat(32);
        let v128 = "v".repeat(128);
        assert!(parse_tags(&format!("{k32}={v128}")).is_ok());
        let sixteen: Vec<String> = (0..16).map(|i| format!("k{i}=v")).collect();
        assert!(parse_tags(&sixteen.join(",")).is_ok());

        let seventeen: Vec<String> = (0..17).map(|i| format!("k{i}=v")).collect();
        let too_long: Vec<String> = (0..9).map(|i| format!("k{i}={v128}")).collect();
        for bad in [
            "Job=1".to_string(),
            "a=1,a=2".into(),
            "novalue".into(),
            "=v".into(),
            "a=1,".into(),
            "a b=1".into(),
            "k=x\u{1}y".into(),
            "k=caf\u{e9}".into(),
            format!("{k32}k=v"),
            format!("k={v128}v"),
            seventeen.join(","),
            too_long.join(","),
        ] {
            assert!(parse_tags(&bad).is_err(), "must reject {bad:?}");
        }
    }
}
