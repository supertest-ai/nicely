//! Layer 4 — Pure Effect, Typed EventRecord, and Snapshot Projections (ADR 0001 §1, §6, §7).
//!
//! Consumes `&WorldState`, `&WorldDelta`, `&CommitDelta`, and `&SchedulePlan`, and produces a
//! canonical `Vec<Effect>`. Replay compares serialized `Vec<Effect>` intents byte for byte.
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::engine::schedule::{CommitDelta, SchedulePlan, expected_ms, lowest_booking};
use crate::engine::session::SessionState;
use crate::engine::types::{
    ConnId, LeaseId, OpId, OwnerId, ProcKey, QueueId, RunId, SchedMode, TaskId, UserId, WatcherId,
};
use crate::engine::wire::{RawNested, SampleRoot, ServerFrame};
use crate::engine::world::{PendingOp, ServerLifecycle, TaskState, WorldDelta, WorldState};
use crate::pool::{ChargeRule, DecideInput, Grant, PolicyBounds, is_zero_usize};
use crate::snapshot::{self, Head, HttpStatus, RunView, Snapshot, TaskView};

/// Exhaustive set of IO intents executed by the thin runtime handlers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "effect", rename_all = "snake_case")]
pub enum Effect {
    Send {
        conn: ConnId,
        frame: ServerFrame,
    },
    Close {
        conn: ConnId,
    },
    Kill {
        op: OpId,
        target: OwnerId,
        pgid: i32,
        leader: Option<ProcKey>,
    },
    StopSlice {
        peer: ProcKey,
    },
    /// Kill a closed task's slice through the `cgroup.kill` handle kept under `conn`, then answer
    /// `KillDone` once the slice is empty or gone (ADR 0002 §4).
    KillSlice {
        op: OpId,
        target: OwnerId,
        conn: ConnId,
    },
    /// Close any kill handle kept under `conn`: the engine refused it.
    DropKillHandle {
        conn: ConnId,
    },
    MakeFifo {
        op: OpId,
        lease: LeaseId,
        /// The lease's connection, which sent the FIFO's descriptor with its `REQ`.
        conn: ConnId,
        tokens: usize,
    },
    PutTokens {
        op: OpId,
        lease: LeaseId,
        n: usize,
    },
    TakeTokens {
        op: OpId,
        lease: LeaseId,
        max: usize,
    },
    CancelTaker {
        lease: LeaseId,
    },
    RemoveFifo {
        op: OpId,
        lease: LeaseId,
    },
    SampleMachine {
        op: OpId,
        snapshot_roots: Vec<SampleRoot>,
        run_pids: Vec<RunId>,
        #[serde(default)]
        sample_daemon_mem: bool,
        /// Each task's validated slice directory, read instead of one built from a uid (ADR 0002
        /// §6).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        task_cgroups: Vec<(OwnerId, String)>,
    },
    ProbeContainerVm {
        op: OpId,
    },
    Record {
        record: Box<EventRecord>,
    },
    DebugLog {
        line: String,
    },
    Warn {
        line: String,
    },
    Publish {
        line: String,
    },
    StartWatch {
        watcher: WatcherId,
        conn: ConnId,
        initial_snapshot: Box<Snapshot>,
    },
    Leave {
        op: OpId,
        requester: Option<ConnId>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        missing_socket_only: bool,
    },
}

/// Strongly typed records written to monthly `events-YYYY-MM.jsonl`.
/// Every `#45` field is always present (explicitly `null` when unknown), enforced by the compiler.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EventRecord {
    ServerStart(ServerStartRecord),
    RunStart(RunStartRecord),
    RunFinish(RunFinishRecord),
    Sample(SampleRecord),
    Task(Box<TaskRecord>),
    /// Normalized nested task record: always serializes with `"kind": "task"` and `"parent"`!
    #[serde(untagged)]
    NestedTask(NestedTaskLine),
}

impl<'de> Deserialize<'de> for EventRecord {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let val = serde_json::Value::deserialize(deserializer)?;
        let kind = val
            .get("kind")
            .and_then(|v| v.as_str())
            .ok_or_else(|| serde::de::Error::missing_field("kind"))?;
        match kind {
            "server_start" => serde_json::from_value(val)
                .map(Self::ServerStart)
                .map_err(serde::de::Error::custom),
            "run_start" => serde_json::from_value(val)
                .map(Self::RunStart)
                .map_err(serde::de::Error::custom),
            "run_finish" => serde_json::from_value(val)
                .map(Self::RunFinish)
                .map_err(serde::de::Error::custom),
            "sample" => serde_json::from_value(val)
                .map(Self::Sample)
                .map_err(serde::de::Error::custom),
            "task" => {
                let is_nested = match val.get("parent") {
                    Some(serde_json::Value::String(s)) => !s.is_empty(),
                    Some(serde_json::Value::Null) | None => false,
                    Some(_) => true,
                };
                if is_nested {
                    serde_json::from_value(val)
                        .map(Self::NestedTask)
                        .map_err(serde::de::Error::custom)
                } else {
                    let ran_absent = val.get("ran").is_none();
                    let mut task: TaskRecord =
                        serde_json::from_value(val).map_err(serde::de::Error::custom)?;
                    if ran_absent
                        && task.duration_ms.is_some_and(|d| d > 0)
                        && (task.start_ms.is_some_and(|s| s > 0) || task.t > 0)
                    {
                        task.ran = true;
                    }
                    Ok(Self::Task(Box::new(task)))
                }
            }
            other => Err(serde::de::Error::unknown_variant(
                other,
                &["server_start", "run_start", "run_finish", "sample", "task"],
            )),
        }
    }
}

impl EventRecord {
    pub fn t_ms(&self) -> u64 {
        match self {
            Self::ServerStart(r) => r.t,
            Self::RunStart(r) => r.t,
            Self::RunFinish(r) => r.t,
            Self::Sample(r) => r.t,
            Self::Task(r) => r.t,
            Self::NestedTask(r) => r.t,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ServerStartRecord {
    pub t: u64,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub protocol: u32,
    #[serde(default)]
    pub pid: u32,
    #[serde(default)]
    pub sched: String,
    #[serde(default)]
    pub charge_rule: ChargeRule,
    #[serde(default)]
    pub feedback: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_aware_growth: Option<bool>,
    /// `Some(true)` for `nicely serve --supervised`, which never idle-exits whatever `idle_exit_s`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervised: Option<bool>,
    /// Error from binding `--status-http` when an unsupervised server kept governing without HTTP
    /// status (absent when `--status-http` wasn't requested or bound cleanly).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_http_error: Option<String>,
    /// Where `nicely serve` got its arguments (`config`, `env_fallback`, `built_in`, `explicit_argv`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_source: Option<String>,
    #[serde(default)]
    pub reserve: usize,
    #[serde(default)]
    pub baseline: f64,
    #[serde(default)]
    pub mem_budget_mb: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_phys_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_budget_explicit: Option<bool>,
    /// Linux cgroup v2 ancestor whose `memory.max` caps available memory (absent when uncapped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_cgroup: Option<String>,
    /// `memory.max` (MB) of `mem_ceiling_cgroup` at server start (absent when uncapped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    /// Configured Linux `daemon_cgroups` patterns (normalized relative to `/sys/fs/cgroup`), or
    /// `None` when using default `docker.service`-only discovery. Stays local (not shipped by OTel).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_cgroups: Option<Vec<String>>,
    /// Container VM memory budget (MB), reserved (MB), and VM RAM (MB) at start (omitted when off).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_budget_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_reserved_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    #[serde(default)]
    pub cpus_nominal: usize,
    #[serde(default)]
    pub cpus_pool: usize,
    #[serde(default)]
    pub pool_reason: String,
    #[serde(default)]
    pub governed_share_floor: usize,
    #[serde(default)]
    pub idle_exit_s: u64,
    #[serde(default)]
    pub shrink_dwell: u32,
    #[serde(default)]
    pub grow_dwell: u32,
    #[serde(default)]
    pub band: usize,
    #[serde(default)]
    pub ema_alpha: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunStartRecord {
    pub t: u64,
    #[serde(default)]
    pub group: String,
    /// The kernel-verified uid of the run's user. Stays on this host: never in `/v1/status`
    /// and not shipped by OTel (ADR 0002 §7, §10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<UserId>,
    #[serde(default)]
    pub run: String,
    #[serde(default)]
    pub class: String,
    #[serde(default)]
    pub thread: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunFinishRecord {
    pub t: u64,
    #[serde(default)]
    pub group: String,
    /// The kernel-verified uid of the run's user. Stays on this host: never in `/v1/status`
    /// and not shipped by OTel (ADR 0002 §7, §10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<UserId>,
    #[serde(default)]
    pub run: String,
    #[serde(default)]
    pub class: String,
    #[serde(default)]
    pub thread: Option<String>,
    #[serde(default)]
    pub tasks: usize,
    #[serde(default)]
    pub start_ms: u64,
    #[serde(default)]
    pub finish_ms: u64,
    #[serde(default)]
    pub duration_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SampleRecord {
    pub t: u64,
    #[serde(default)]
    pub cpus_nominal: usize,
    #[serde(default)]
    pub cpus_pool: usize,
    #[serde(default)]
    pub cpus_granted: usize,
    #[serde(default)]
    pub pool_target: usize,
    #[serde(default)]
    pub pool_reason: String,
    #[serde(default)]
    pub pool_dwell: u32,
    #[serde(default)]
    pub cores_busy: f64,
    #[serde(default)]
    pub cores_ours: f64,
    #[serde(default)]
    pub cores_outside: f64,
    #[serde(default)]
    pub cores_yielding: f64,
    #[serde(default)]
    pub cores_competing_ema: f64,
    /// Cores that active `--unmeasured` bookings subtracted from `cores_outside` before it fed
    /// the feedback controller (#164). Telemetry only; absent from older servers' logs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unmeasured_credit: Option<f64>,
    #[serde(default)]
    pub mem_budget_mb: usize,
    /// Unadjusted base host memory budget (`config.mem_budget_mb`), emitted only when a container
    /// VM is present so logs that begin with a `sample` record can reconstruct the base budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_budget_base_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_budget_explicit: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_phys_mb: Option<usize>,
    #[serde(default)]
    pub mem_reserved_mb: usize,
    #[serde(default)]
    pub mem_avail_mb: usize,
    /// Measured governed in-slice memory in use (MB); recognised on deserialization by `nicely report`
    /// and not yet emitted by `nicely serve`. Local only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ours_mb: Option<u64>,
    /// Measured container daemon (e.g. `docker.service`) memory in use (MB); recognised on
    /// deserialization by `nicely report` and not yet emitted by `nicely serve`. Local only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_mem_mb: Option<u64>,
    /// Sum of running tasks' non-reclaimable Linux cgroup slice memory (MB, from `memory.stat`): 0
    /// when idle on a host that delegates the memory controller; omitted on macOS, without
    /// delegation, or while any running task has no slice reading (e.g. `NICELY_CGROUP=0`).
    /// Telemetry only; stays local.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ours_nonreclaimable_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_budget_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_reserved_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    /// Non-reclaimable anonymous memory (MB, from `memory.stat` `anon`) summed across the
    /// configured or default Linux daemon cgroups (absent on macOS or when unreadable). Local only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_mb: Option<u64>,
    #[serde(default)]
    pub load1: f64,
    #[serde(default)]
    pub psi_cpu_pct: Option<f64>,
    #[serde(default)]
    pub pressure: String,
    #[serde(default)]
    pub mem_backstop: bool,
    #[serde(default)]
    pub running: usize,
    #[serde(default)]
    pub queued: usize,
}

/// Complete typed task record carrying all v0.5.0 fields plus every `#45` decision-context field
/// (always serialized, `null` when unknown).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskRecord {
    pub t: u64,
    #[serde(default)]
    pub run: String,
    #[serde(default)]
    pub task: String,
    /// Unique per-task identifier matching `NICELY_TASK_ID` and `--label=nicely.task=<id>`
    /// (omitted for older wrappers; stays local).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Opaque `NICELY_TAGS` pairs (omitted when none). Stays local (not shipped by OTel); nothing
    /// schedules, sizes or learns from them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, String>,
    #[serde(default)]
    pub thread: Option<String>,
    #[serde(default)]
    pub group: String,
    /// The kernel-verified uid of the user who asked. Stays on this host: never in `/v1/status`
    /// and not shipped by OTel (ADR 0002 §7, §10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<UserId>,
    #[serde(default)]
    pub class: String,
    #[serde(default)]
    pub cpus_min: usize,
    #[serde(default)]
    pub cpus_max: usize,
    #[serde(default)]
    pub mem_per_worker_mb: usize,
    #[serde(default)]
    pub mem_fixed_mb: usize,
    /// Optional booking ceiling (MB) from the additive `mem_cap_mb=` WANT key for undeclared
    /// ranged auto-fits; omitted when uncapped. Stays local (not shipped by OTel).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_cap_mb: Option<usize>,
    #[serde(default)]
    pub container_mem_mb: usize,
    #[serde(default)]
    pub container_mem_per_worker_mb: usize,
    #[serde(default)]
    pub container_mem_host_mb: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub container_mem_vm_mb: usize,
    #[serde(default)]
    pub est_ms: u64,
    #[serde(default)]
    pub est_mem_mb: Option<usize>,
    #[serde(default)]
    pub enforce: Option<String>,
    /// True when a top-level Linux task ran without a systemd scope (no `systemd-run`, no user
    /// bus, or `NICELY_CGROUP=0`), so no cgroup held it to its grant. Omitted otherwise. Stays
    /// local (not shipped by OTel).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unscoped: bool,
    #[serde(default)]
    pub ran: bool,
    #[serde(default)]
    pub width: Option<usize>,
    #[serde(default)]
    pub mem_mb: Option<usize>,
    /// True when `mem_cap_mb` strictly lowered `mem_mb` at the granted width (omitted when false
    /// or ungranted). Stays local (not shipped by OTel).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub mem_cap_bound: bool,
    #[serde(default)]
    pub backfill: bool,
    #[serde(default)]
    pub backfill_kind: Option<String>,
    #[serde(default)]
    pub head_reserved_ms: Option<i64>,
    #[serde(default)]
    pub arrival_ms: u64,
    /// True when the task re-asked after a server restart and kept its original arrival
    /// (`arrival_ms`, with `wait_ms` counted from it). Omitted when false. Stays local.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reattached: bool,
    #[serde(default)]
    pub wait_ms: u64,
    #[serde(default)]
    pub wait_by: BTreeMap<String, u64>,
    #[serde(default)]
    pub start_ms: Option<u64>,
    #[serde(default)]
    pub duration_ms: Option<u64>,
    #[serde(default)]
    pub peak_mb: u64,
    /// High-water mark of 1 s sampled non-reclaimable memory (MB) from the task's Linux cgroup
    /// slice; see `parse_cgroup_nonreclaimable_bytes` for what counts. Absent on macOS, unsliced
    /// runs, short runs that finish before a sample, or when `memory.stat` is unavailable.
    /// Telemetry only; stays local.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_peak_mb: Option<u64>,
    #[serde(default)]
    pub cpu_ms: Option<u64>,
    #[serde(default)]
    pub peak_mc: Option<u64>,
    /// Linux cgroup `cpu.stat` `throttled_usec` when the task ran in a slice/scope (stays local).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throttled_usec: Option<u64>,
    /// Observed container peak memory (MB) when measurable (Linux sliced: slice peak minus client
    /// scope peak; absent on macOS and unsliced runs). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_peak_mb: Option<u64>,
    /// Set to `"rootful-twin"` when Linux rootful Docker with the systemd cgroup driver placed
    /// containers in the root-level cgroup slice `/sys/fs/cgroup/nicely_<pid>.slice` and `nicely`
    /// measured them there. Omitted otherwise. Stays local (not shipped by OTel).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_cgroup: Option<String>,
    /// True when containers placed in rootful Docker's root-level cgroup slice were still running
    /// after the wrapped command exited (omitted when false). Stays local (not shipped by OTel).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub container_left_running: bool,
    /// True when the task ran with `--unmeasured` (stand-in whose real work runs outside the
    /// wrapper). Omitted when false; stays local (not shipped by OTel).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unmeasured: Option<bool>,
    /// Max positive delta (MB) of the Linux Docker daemon cgroup over this `--unmeasured` task's
    /// window (`None` for measured tasks, on macOS, or when no daemon cgroup is readable).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_peak_mb: Option<u64>,
    /// Max positive delta (MB) of Linux daemon cgroup `memory.stat` `anon` over this `--unmeasured`
    /// task's window (`None` for measured tasks, on macOS, or when no daemon cgroup is readable).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_peak_mb: Option<u64>,
    /// Max concurrent `--unmeasured` tasks sharing the Docker daemon during this task's window
    /// (`1` = usable figure; `>1` = upper bound).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_shared: Option<usize>,
    /// Baseline Linux Docker daemon cgroup memory (MB) at the start of this `--unmeasured` task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_base_mb: Option<u64>,
    /// Baseline Linux daemon cgroup `memory.stat` `anon` (MB) at the start of this `--unmeasured` task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_base_mb: Option<u64>,
    #[serde(default)]
    pub exit: Option<i32>,
    #[serde(default)]
    pub oom: bool,
    #[serde(default)]
    pub clean: bool,
    #[serde(default)]
    pub reclaimed: bool,
    /// Signal name (`SIGTTIN`/`SIGTTOU`/`SIGSTOP`/`SIGTSTP`) when the wrapper terminated a stopped
    /// child to avoid holding a grant indefinitely. Omitted on normal runs. Stays local (not
    /// shipped by OTel).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_sig: Option<String>,
    // #45 decision context fields (all explicitly null when unknown / ungranted).
    #[serde(default)]
    pub pool_at_grant: Option<usize>,
    #[serde(default)]
    pub free_at_grant: Option<i64>,
    #[serde(default)]
    pub free_mc_at_grant: Option<i64>,
    #[serde(default)]
    pub behind: Option<usize>,
    #[serde(default)]
    pub room_cpus: Option<usize>,
    #[serde(default)]
    pub room_mc: Option<u64>,
    #[serde(default)]
    pub mem_room_mb: Option<usize>,
    #[serde(default)]
    pub mem_budget_mb: Option<usize>,
    #[serde(default)]
    pub mem_floor_cpus: Option<usize>,
    #[serde(default)]
    pub share: Option<usize>,
    #[serde(default)]
    pub cap: Option<usize>,
    #[serde(default)]
    pub cap_reason: Option<String>,
    #[serde(default)]
    pub hist_peak_mc: Option<u64>,
    #[serde(default)]
    pub charge_mc: Option<u64>,
    #[serde(default)]
    pub charge_rule: Option<ChargeRule>,
    #[serde(default)]
    pub decision: Option<DecideInput>,
    #[serde(default)]
    pub pred_ms: Option<u64>,
    #[serde(default)]
    pub pred_knee: Option<usize>,
    #[serde(default)]
    pub model: Option<Vec<(u64, u64, f64)>>,
}

/// Nested task record normalized at Layer 4: server-owned `t` and `kind: "task"`, preserving
/// legacy fields while filling every missing `#45` key with explicit `null` (#45-11).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NestedTaskLine {
    pub t: u64,
    pub kind: String,
    #[serde(flatten)]
    pub fields: serde_json::Map<String, serde_json::Value>,
}

/// Canonical `#45` keys ensured present (with `null` if omitted by an older wrapper).
const NESTED_NULL_FILL_KEYS: &[&str] = &[
    "arrival_ms",
    "start_ms",
    "pool_at_grant",
    "free_at_grant",
    "free_mc_at_grant",
    "behind",
    "room_cpus",
    "room_mc",
    "mem_room_mb",
    "mem_budget_mb",
    "mem_floor_cpus",
    "share",
    "cap",
    "cap_reason",
    "backfill_kind",
    "head_reserved_ms",
    "hist_peak_mc",
    "charge_mc",
    "charge_rule",
    "decision",
    "peak_mc",
    "pred_ms",
    "pred_knee",
    "model",
];

pub fn normalize_nested_record(t_ms: u64, user: Option<UserId>, raw: RawNested) -> NestedTaskLine {
    let mut fields = raw.fields;
    // Server always owns `t` and `kind: "task"` (tests/lifecycle.rs:360), and `uid`: the
    // reporting connection's, from the kernel.
    fields.remove("t");
    fields.remove("kind");
    fields.remove("uid");
    if let Some(u) = user {
        fields.insert("uid".into(), u.0.into());
    }
    if !fields
        .get("task_id")
        .and_then(|v| v.as_str())
        .is_some_and(crate::engine::wire::is_valid_task_id)
    {
        fields.remove("task_id");
    }
    let tags = crate::engine::wire::tags_from_json(fields.get("tags"));
    if tags.is_empty() {
        fields.remove("tags");
    } else {
        fields.insert("tags".into(), serde_json::json!(tags));
    }
    for &k in NESTED_NULL_FILL_KEYS {
        fields
            .entry(k.to_string())
            .or_insert(serde_json::Value::Null);
    }
    NestedTaskLine {
        t: t_ms,
        kind: "task".into(),
        fields,
    }
}

fn container_status_fields(w: &WorldState) -> (Option<usize>, Option<usize>, Option<usize>) {
    match (w.container_budget_mb(), w.machine.container_vm_mem_mb) {
        (Some(budget), Some(vm)) => (Some(budget), Some(w.reserved_container_mem_mb()), Some(vm)),
        _ => (None, None, None),
    }
}

pub fn build_task_record(w: &WorldState, t: &TaskState) -> TaskRecord {
    let wait_by: BTreeMap<String, u64> = t
        .wait
        .by
        .iter()
        .map(|(k, &v)| (k.as_str().to_string(), v))
        .collect();
    let start_ms = t.start_wall_ms();
    let duration_ms = t.start_mono_ms.map(|st| w.now_mono_ms.saturating_sub(st));
    let ctx = t.grant_ctx.as_ref();
    TaskRecord {
        t: w.now_wall_ms,
        uid: t.user,
        run: t.want.run.clone(),
        task: t.want.task.clone(),
        task_id: t.want.task_id.clone(),
        tags: t.want.tags.clone(),
        thread: t.want.thread.clone(),
        group: t.want.group.clone(),
        class: t.want.class.as_str().to_string(),
        cpus_min: t.want.want.cpu_min,
        cpus_max: t.want.want.cpu_max,
        mem_per_worker_mb: t.want.want.mem_per_worker,
        mem_fixed_mb: t.want.want.mem_fixed,
        mem_cap_mb: t.want.want.mem_cap,
        container_mem_mb: t.want.container_mem_mb,
        container_mem_per_worker_mb: t.want.container_mem_per_worker_mb,
        container_mem_host_mb: t.cmem_host_mb,
        container_mem_vm_mb: t.cmem_vm_mb,
        est_ms: t.want.est_ms,
        est_mem_mb: t.want.hist_mb,
        enforce: t.want.enforce.clone(),
        unscoped: t.want.unscoped,
        ran: t.grant.is_some(),
        width: t.grant.map(|g| g.cpus),
        mem_mb: t.grant.map(|g| g.mem),
        mem_cap_bound: t.grant.is_some_and(|g| {
            let mem_w = ctx.map_or(g.cpus, |c| crate::pool::mem_width_for(&c.decision, g.cpus));
            crate::pool::mem_cap_bound(&t.want.want, mem_w)
        }),
        backfill: ctx.is_some_and(|c| c.backfill),
        backfill_kind: ctx.and_then(|c| c.backfill_kind.map(|k| k.as_str().to_string())),
        head_reserved_ms: ctx.and_then(|c| c.head_reserved_ms),
        arrival_ms: t.orig_arrival_ms.unwrap_or(t.arrival_wall_ms),
        reattached: t.orig_arrival_ms.is_some(),
        // The whole wait, including the part queued on the server this one replaced.
        wait_ms: t.wait.total().saturating_add(
            t.orig_arrival_ms
                .map_or(0, |o| t.arrival_wall_ms.saturating_sub(o)),
        ),
        wait_by,
        start_ms,
        duration_ms,
        peak_mb: t.peak_mb.unwrap_or(t.sampled_rss_mb),
        slice_nonreclaimable_peak_mb: t
            .grant
            .is_some()
            .then_some(t.slice_nonreclaimable_peak_mb)
            .flatten(),
        cpu_ms: t
            .final_cpu_ms
            .or_else(|| (t.last_sampled_cpu_ms > 0).then_some(t.last_sampled_cpu_ms)),
        peak_mc: t.reported_peak_mc.or(t.peak_mc_observed),
        throttled_usec: t.reported_throttled_usec,
        container_peak_mb: t.reported_container_peak_mb,
        container_cgroup: t.rootful_twin.then(|| "rootful-twin".to_string()),
        container_left_running: t.container_left_running,
        unmeasured: t.want.unmeasured.then_some(true),
        daemon_peak_mb: t.want.unmeasured.then_some(t.daemon_peak_mb).flatten(),
        daemon_anon_peak_mb: t.want.unmeasured.then_some(t.daemon_anon_peak_mb).flatten(),
        daemon_shared: (t.want.unmeasured
            && (t.daemon_peak_mb.is_some() || t.daemon_anon_peak_mb.is_some()))
        .then_some(t.daemon_shared_max.max(1)),
        daemon_base_mb: (t.want.unmeasured && t.daemon_peak_mb.is_some())
            .then_some(t.daemon_base_mb)
            .flatten(),
        daemon_anon_base_mb: (t.want.unmeasured && t.daemon_anon_peak_mb.is_some())
            .then_some(t.daemon_anon_base_mb)
            .flatten(),
        exit: t.exit_rc,
        oom: t.oom,
        clean: t.done,
        reclaimed: t.grant.is_some() && !t.done,
        stopped_sig: t.stopped_sig.clone(),
        pool_at_grant: ctx.map(|c| c.decision.pool),
        free_at_grant: ctx.map(|c| c.decision.free_mc / 1000),
        free_mc_at_grant: ctx.map(|c| c.decision.free_mc),
        behind: ctx.map(|c| c.decision.behind),
        room_cpus: ctx.map(|c| c.room_cpus),
        room_mc: ctx.map(|c| c.room_mc),
        mem_room_mb: ctx.map(|c| c.decision.free_mem_mb),
        mem_budget_mb: ctx.map(|c| c.decision.mem_budget_mb),
        mem_floor_cpus: ctx.map(|c| c.mem_floor_cpus),
        share: ctx.and_then(|c| c.share),
        cap: ctx.map(|c| c.cap),
        cap_reason: ctx.map(|c| c.cap_reason.as_str().to_string()),
        hist_peak_mc: ctx.and_then(|c| c.decision.hist_peak_mc),
        charge_mc: t.grant.map(|_| t.charge_mc),
        charge_rule: ctx.map(|c| c.decision.rule),
        decision: ctx.map(|c| c.decision),
        pred_ms: ctx.and_then(|c| c.pred_ms),
        pred_knee: ctx.and_then(|c| c.pred_knee),
        model: (!t.want.model.is_empty()).then(|| t.want.model.clone()),
    }
}

pub fn build_sample_record(w: &WorldState) -> SampleRecord {
    let running = w.tasks.values().filter(|t| t.grant.is_some()).count();
    let queued = w.tasks.len().saturating_sub(running);
    let granted_cpus = ((w.total_root_charge_mc() + 500) / 1000) as usize;
    let (container_budget_mb, container_reserved_mb, container_vm_mem_mb) =
        container_status_fields(w);
    SampleRecord {
        t: w.now_wall_ms,
        cpus_nominal: w.config.cpus_nominal,
        cpus_pool: w.pool_cpus,
        cpus_granted: granted_cpus,
        pool_target: w.ctl.target(),
        pool_reason: w.ctl.classify_reason(w.pool_cpus).as_str().to_string(),
        pool_dwell: w.ctl.dwell,
        cores_busy: w.machine.busy_cores,
        cores_ours: w.machine.ours_cores,
        cores_outside: (w.machine.busy_cores - w.machine.ours_cores).max(0.0),
        cores_yielding: w.machine.yielding_cores,
        cores_competing_ema: w.machine.competing_ema,
        unmeasured_credit: Some(w.machine.unmeasured_credit_cores),
        mem_budget_mb: w.host_mem_budget_mb(),
        mem_budget_base_mb: w
            .machine
            .container_vm_mem_mb
            .is_some()
            .then_some(w.config.mem_budget_mb),
        mem_budget_explicit: w.config.mem_budget_explicit.then_some(true),
        mem_phys_mb: w
            .machine
            .container_vm_mem_mb
            .is_some()
            .then_some(w.config.mem_phys_mb)
            .flatten(),
        mem_reserved_mb: w.reserved_mem_mb(),
        mem_avail_mb: w.machine.mem_avail_mb,
        mem_ours_mb: None,
        daemon_mem_mb: None,
        mem_ours_nonreclaimable_mb: w.machine.mem_ours_nonreclaimable_mb,
        container_budget_mb,
        container_reserved_mb,
        container_vm_mem_mb,
        daemon_anon_mb: w.machine.daemon_anon_mb,
        load1: w.machine.load1,
        psi_cpu_pct: w.machine.psi_cpu_pct,
        pressure: w.machine.pressure_label.clone(),
        mem_backstop: w.machine.mem_pressure,
        running,
        queued,
    }
}

fn enc_wait(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_graphic() && b != b'%' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Projects the current `WorldState` and ephemeral `SchedulePlan` into `snapshot::Snapshot`.
pub fn build_snapshot(w: &WorldState, plan: &SchedulePlan) -> Snapshot {
    let now = w.now_mono_ms;
    let queue_tasks: Vec<TaskId> = plan
        .queue_order
        .iter()
        .filter_map(|&q| match q {
            QueueId::Task(tid) if w.tasks.contains_key(&tid) && w.tasks[&tid].grant.is_none() => {
                Some(tid)
            }
            _ => None,
        })
        .collect();

    let head = plan.head.as_ref().and_then(|h| match h.id {
        QueueId::Task(tid) if queue_tasks.contains(&tid) => Some(Head {
            id: tid.0,
            reservation_in_s: h
                .reservation_mono_ms
                .map(|r| r.saturating_sub(now) as f64 / 1000.0),
        }),
        _ => None,
    });

    let head_pos = head
        .as_ref()
        .and_then(|h| queue_tasks.iter().position(|t| t.0 == h.id));

    let view = |tid: TaskId| -> TaskView {
        let t = &w.tasks[&tid];
        let (cpus, mem) = t
            .grant
            .map_or((0, 0), |g| (g.cpus, g.mem.saturating_add(t.cmem_host_mb)));
        let cpu_ms = t
            .final_cpu_ms
            .or_else(|| (t.last_sampled_cpu_ms > 0).then_some(t.last_sampled_cpu_ms))
            .filter(|_| t.grant.is_some());
        let need = match t.grant {
            Some(g) => Grant {
                cpus: g.cpus,
                mem: g.mem.saturating_add(t.cmem_host_mb),
            },
            None => {
                let policy = match w.config.sched {
                    SchedMode::Fifo => PolicyBounds::Fifo,
                    SchedMode::Easy | SchedMode::Group => PolicyBounds::EasyOrGroup,
                };
                let lb = lowest_booking(w, t, policy);
                Grant {
                    cpus: lb.cpus,
                    mem: lb.asked_host_mb,
                }
            }
        };
        let (start_in_s, start_at_least) = match (&head, head_pos) {
            (Some(h), Some(hp)) if t.grant.is_none() => {
                let pos = queue_tasks.iter().position(|&q| q == tid);
                if pos.is_some_and(|p| p >= hp) {
                    (h.reservation_in_s, h.id != tid.0)
                } else {
                    (None, false)
                }
            }
            _ => (None, false),
        };
        let elapsed_ms = now.saturating_sub(t.start_mono_ms.unwrap_or(t.arrival_mono_ms));
        let shown_w = match (t.grant, &plan.head) {
            (Some(g), _) => g.cpus,
            (None, Some(h)) if h.id == QueueId::Task(tid) => h.need_cpus,
            _ => need.cpus,
        };
        let cores_now = t.grant.and(t.last_cpu_mc).map(|mc| mc as f64 / 1000.0);
        let cores_peak = t
            .grant
            .and(t.last_cpu_mc)
            .and(t.peak_mc_observed)
            .map(|mc| mc as f64 / 1000.0);
        let current_mb = t.grant.and(t.current_rss_mb);
        let slice_nonreclaimable_current_mb = t.grant.and(t.slice_nonreclaimable_mb);
        let slice_nonreclaimable_peak_mb = t.grant.and(t.slice_nonreclaimable_peak_mb);
        let unmeasured = t.want.unmeasured.then_some(true);
        let daemon_peak_mb = (t.grant.is_some() && t.want.unmeasured)
            .then_some(t.daemon_peak_mb)
            .flatten();
        let daemon_current_mb = (t.grant.is_some() && t.want.unmeasured)
            .then(|| Some(w.machine.daemon_mem_mb?.saturating_sub(t.daemon_base_mb?)))
            .flatten();
        let daemon_anon_peak_mb = (t.grant.is_some() && t.want.unmeasured)
            .then_some(t.daemon_anon_peak_mb)
            .flatten();
        let daemon_anon_current_mb = (t.grant.is_some() && t.want.unmeasured)
            .then(|| {
                Some(
                    w.machine
                        .daemon_anon_mb?
                        .saturating_sub(t.daemon_anon_base_mb?),
                )
            })
            .flatten();
        let daemon_shared = daemon_peak_mb
            .or(daemon_anon_peak_mb)
            .map(|_| t.daemon_shared_max.max(1));
        TaskView {
            id: tid.0,
            uid: t.user.map(|u| u.0),
            group: t.want.group.clone(),
            run: t.want.run.clone(),
            task: t.want.task.clone(),
            class: t.want.class.as_str().to_string(),
            want_cpus: format!("{}..{}", t.want.want.cpu_min, t.want.want.cpu_max),
            want_mem: crate::pool::mem_for(&t.want.want, t.want.want.cpu_min),
            mem_per_worker: t.want.want.mem_per_worker,
            need_cpus: need.cpus,
            need_mem: need.mem,
            cpus,
            mem,
            container_mem_mb: (t.want.container_mem_mb > 0).then_some(t.want.container_mem_mb),
            container_mem_per_worker_mb: (t.want.container_mem_per_worker_mb > 0)
                .then_some(t.want.container_mem_per_worker_mb),
            peak_mb: t.peak_mb.unwrap_or(t.sampled_rss_mb),
            current_mb,
            slice_nonreclaimable_current_mb,
            slice_nonreclaimable_peak_mb,
            cpu_ms,
            cores: cpu_ms
                .zip(t.start_mono_ms)
                .map(|(ms, st)| ms as f64 / now.saturating_sub(st).max(1) as f64),
            cores_now,
            cores_peak,
            unmeasured,
            unscoped: t.want.unscoped.then_some(true),
            daemon_current_mb,
            daemon_peak_mb,
            daemon_anon_current_mb,
            daemon_anon_peak_mb,
            daemon_shared,
            elapsed_s: elapsed_ms as f64 / 1000.0,
            est_s: expected_ms(t, shown_w).map(|ms| ms as f64 / 1000.0),
            blocked: t.last_blocked.as_ref().map(|b| b.0.as_str().to_string()),
            why: t.last_blocked.as_ref().map(|b| b.1.clone()),
            start_in_s,
            start_at_least,
            pid: t.peer.map(|p| p.pid),
            pgid: t.pgid,
            enforce: t.want.enforce.clone(),
            hist_mb: t.want.hist_mb,
            hist_cores: t.want.hist_cores,
            thread: t.want.thread.clone(),
            task_id: t.want.task_id.clone(),
        }
    };

    let mut running_ids: Vec<TaskId> = w
        .tasks
        .iter()
        .filter(|(_, t)| t.grant.is_some())
        .map(|(&id, _)| id)
        .collect();
    running_ids.sort_by_key(|id| (w.tasks[id].start_mono_ms, id.0));

    let mut runs_list: Vec<_> = w
        .runs
        .values()
        .filter(|r| {
            now.saturating_sub(r.last_seen_mono_ms) < 120_000
                || w.tasks.values().any(|t| t.run_id() == r.id)
        })
        .collect();
    runs_list.sort_by_key(|r| r.first_seq);

    let runs = runs_list
        .into_iter()
        .map(|r| {
            let mine: Vec<&TaskState> = w.tasks.values().filter(|t| t.run_id() == r.id).collect();
            let running = mine.iter().filter(|t| t.grant.is_some()).count();
            let queued = mine.len().saturating_sub(running);
            let eta_s = mine
                .iter()
                .filter_map(|t| {
                    let est = expected_ms(t, t.grant.map_or(t.want.want.cpu_min, |g| g.cpus))?
                        as f64
                        / 1000.0;
                    Some(match t.start_mono_ms {
                        Some(st) => (est - now.saturating_sub(st) as f64 / 1000.0).max(0.0),
                        None => {
                            head.as_ref()
                                .filter(|h| h.id == t.id.0)
                                .and_then(|h| h.reservation_in_s)
                                .unwrap_or(0.0)
                                + est
                        }
                    })
                })
                .reduce(f64::max);
            RunView {
                group: r.id.group.clone(),
                uid: r.id.user.map(|u| u.0),
                label: r.label.clone(),
                class: r.class.as_str().to_string(),
                thread: r.thread.clone(),
                done: r.done_count,
                running,
                queued,
                eta_s,
            }
        })
        .collect();

    let running = running_ids.into_iter().map(&view).collect();
    let queue = queue_tasks.iter().copied().map(&view).collect();
    let used_cpus = ((w.total_root_charge_mc() + 500) / 1000) as usize;
    let (container_budget_mb, container_reserved_mb, container_vm_mem_mb) =
        container_status_fields(w);
    Snapshot {
        schema: 3,
        t: w.now_wall_ms,
        sched: w.config.sched.as_str().to_string(),
        nominal: w.config.cpus_nominal,
        pool: w.pool_cpus,
        outside: w.machine.outside_ema,
        competing: Some(w.machine.competing_ema),
        used: used_cpus,
        mem_budget: w.host_mem_budget_mb(),
        mem_reserved: w.reserved_mem_mb(),
        mem_avail: w.machine.mem_avail_mb,
        mem_ours_nonreclaimable_mb: w.machine.mem_ours_nonreclaimable_mb,
        mem_ceiling_cgroup: w
            .machine
            .mem_ceiling_mb
            .and_then(|_| w.config.mem_ceiling_cgroup.clone()),
        mem_ceiling_mb: w.machine.mem_ceiling_mb,
        container_budget_mb,
        container_reserved_mb,
        container_vm_mem_mb,
        daemon_anon_mb: w.machine.daemon_anon_mb,
        load1: w.machine.load1,
        cores_busy_peak: w.machine.peak_busy_cores,
        psi_cpu: w.machine.psi_cpu_pct,
        pressure: w.machine.pressure_label.clone(),
        mem_backstop: w.machine.mem_pressure,
        supervised: w.config.supervised,
        args_source: w.config.args_source.map(|s| s.as_str().to_string()),
        head,
        runs,
        running,
        queue,
    }
}

/// Projects the current `WorldState` into the compact read-only HTTP `/v1/status` payload.
pub fn build_http_status(w: &WorldState, host: &str) -> HttpStatus {
    let finite = |v: f64| if v.is_finite() { v } else { 0.0 };
    let mut running = 0usize;
    let mut queued = 0usize;
    let mut oldest_wait_ms = 0u64;
    let mut threads = BTreeSet::new();

    for t in w.tasks.values() {
        if t.grant.is_some() {
            running += 1;
        } else {
            queued += 1;
            oldest_wait_ms = oldest_wait_ms.max(w.now_mono_ms.saturating_sub(t.arrival_mono_ms));
        }

        let thread = t
            .want
            .thread
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                w.runs
                    .get(&t.run_id())
                    .and_then(|r| r.thread.as_deref())
                    .filter(|s| !s.is_empty())
            });
        if let Some(th) = thread {
            threads.insert(th.to_string());
        }
    }

    let used_cpus = ((w.total_root_charge_mc() + 500) / 1000) as usize;
    let (container_budget_mb, container_reserved_mb, container_vm_mem_mb) =
        container_status_fields(w);
    HttpStatus {
        schema_version: 2,
        version: env!("CARGO_PKG_VERSION").to_string(),
        host: host.to_string(),
        pid: w.config.pid,
        sched: w.config.sched.as_str().to_string(),
        ts_ms: w.now_wall_ms,
        cpus_nominal: w.config.cpus_nominal,
        cpus_pool: w.pool_cpus,
        cpus_used: used_cpus,
        cpus_outside: finite(w.machine.outside_ema),
        cpus_competing: finite(w.machine.competing_ema),
        cores_busy: finite(w.machine.busy_cores),
        mem_budget_mb: w.host_mem_budget_mb(),
        mem_reserved_mb: w.reserved_mem_mb(),
        mem_avail_mb: w.machine.mem_avail_mb,
        mem_ours_nonreclaimable_mb: w.machine.mem_ours_nonreclaimable_mb,
        mem_ceiling_cgroup: w
            .machine
            .mem_ceiling_mb
            .and_then(|_| w.config.mem_ceiling_cgroup.clone()),
        mem_ceiling_mb: w.machine.mem_ceiling_mb,
        container_budget_mb,
        container_reserved_mb,
        container_vm_mem_mb,
        daemon_anon_mb: w.machine.daemon_anon_mb,
        mem_pressure: w.machine.pressure_label.clone(),
        mem_backstop: w.machine.mem_pressure,
        running,
        running_unscoped: w
            .tasks
            .values()
            .filter(|t| t.grant.is_some() && t.want.unscoped)
            .count(),
        queued,
        queue_oldest_age_s: oldest_wait_ms as f64 / 1000.0,
        load1: finite(w.machine.load1),
        psi_cpu_pct: w.machine.psi_cpu_pct.filter(|v| v.is_finite()),
        active_threads: threads.into_iter().collect(),
        supervised: w.config.supervised,
        args_source: w.config.args_source.map(|s| s.as_str().to_string()),
    }
}

/// Formats the plain-text `STATUS` response matching v0.5.0.
pub fn format_status_text(w: &WorldState) -> String {
    let free_cpus = w.free_mc() / 1000;
    let granted_leases: usize = w
        .leases
        .values()
        .filter(|l| l.owner.is_none())
        .map(|l| (l.root_charge_mc / 1000) as usize)
        .sum();
    let active_tasks = w.tasks.values().filter(|t| t.grant.is_some()).count();
    let waiting_tasks = w.tasks.len().saturating_sub(active_tasks);
    let container = match container_status_fields(w) {
        (Some(budget), Some(reserved), Some(vm)) => format!(
            " container_reserved_mb={reserved} container_budget_mb={budget} container_vm_mem_mb={vm}"
        ),
        _ => String::new(),
    };
    let args_src = w
        .config
        .args_source
        .map(|s| format!(" args_source={}", s.as_str()))
        .unwrap_or_default();
    format!(
        "pool={} nominal={} free={} granted_leases={} tasks_running={} tasks_waiting={} mem_reserved={} mem_budget={}{}{}{}\n",
        w.pool_cpus,
        w.config.cpus_nominal,
        free_cpus,
        granted_leases,
        active_tasks,
        waiting_tasks,
        w.reserved_mem_mb(),
        w.host_mem_budget_mb(),
        container,
        if w.config.supervised {
            " supervised=1"
        } else {
            ""
        },
        args_src,
    )
}

/// Layer 4 projection: converts committed transitions and deltas into canonical `Vec<Effect>`.
pub fn project_effects(
    w: &mut WorldState,
    sessions: &SessionState,
    delta: &WorldDelta,
    plan: &SchedulePlan,
    commit: &CommitDelta,
) -> Vec<Effect> {
    let mut effects = Vec::new();

    // 0. Emit `server_start` record once (#45-15).
    if !w.emitted_server_start {
        w.emitted_server_start = true;
        let (container_budget_mb, container_reserved_mb, container_vm_mem_mb) =
            container_status_fields(w);
        effects.push(Effect::Record {
            record: Box::new(EventRecord::ServerStart(ServerStartRecord {
                t: w.now_wall_ms,
                version: w.config.version.clone(),
                protocol: w.config.protocol,
                pid: w.config.pid,
                sched: w.config.sched.as_str().to_string(),
                charge_rule: w.config.charge_rule,
                feedback: w.config.feedback,
                queue_aware_growth: w.config.queue_aware_growth.then_some(true),
                supervised: w.config.supervised.then_some(true),
                status_http_error: w.config.status_http_error.clone(),
                args_source: w.config.args_source.map(|s| s.as_str().to_string()),
                reserve: w.config.reserve,
                baseline: w.config.baseline,
                mem_budget_mb: w.config.mem_budget_mb,
                mem_phys_mb: w.config.mem_phys_mb,
                mem_budget_explicit: w.config.mem_budget_explicit.then_some(true),
                mem_ceiling_cgroup: w.config.mem_ceiling_cgroup.clone(),
                mem_ceiling_mb: w.config.mem_ceiling_mb,
                daemon_cgroups: w.config.daemon_cgroups.clone(),
                container_budget_mb,
                container_reserved_mb,
                container_vm_mem_mb,
                cpus_nominal: w.config.cpus_nominal,
                cpus_pool: w.pool_cpus,
                pool_reason: w.ctl.classify_reason(w.pool_cpus).as_str().to_string(),
                governed_share_floor: w.config.governed_share_floor,
                idle_exit_s: w.config.idle_exit_s,
                shrink_dwell: w.config.shrink_dwell,
                grow_dwell: w.config.grow_dwell,
                band: w.config.band,
                ema_alpha: w.config.ema_alpha,
            })),
        });
    }

    if w.config.mem_budget_explicit
        && !w.explicit_budget_vm_warned
        && let Some(vm_mb) = w.machine.container_vm_mem_mb
        && vm_mb >= w.config.mem_budget_mb
    {
        w.explicit_budget_vm_warned = true;
        effects.push(Effect::Warn {
            line: format!(
                "nicely: warning: Docker VM RAM ({vm_mb} MB) >= explicit --mem-budget ({} MB); keeping explicit budget as declared",
                w.config.mem_budget_mb
            ),
        });
    }

    // 1. Protocol errors.
    for (conn, message) in &delta.protocol_errors {
        effects.push(Effect::Send {
            conn: *conn,
            frame: ServerFrame::Err {
                message: message.clone(),
            },
        });
    }

    for &conn in &delta.close_connections {
        effects.push(Effect::Close { conn });
    }

    // 2. Immediate teardown/cancellation effects from Layer 2.
    if let Some(op) = delta.probe_container_vm {
        effects.push(Effect::ProbeContainerVm { op });
    }
    for &(conn, peak_mb, shared, anon_peak_mb) in &delta.daemon_stats {
        effects.push(Effect::Send {
            conn,
            frame: ServerFrame::DaemonStats {
                peak_mb,
                shared,
                anon_peak_mb,
            },
        });
    }
    for &lease in &delta.immediate_cancel_takers {
        effects.push(Effect::CancelTaker { lease });
    }
    for (op, target, pgid, leader) in &delta.immediate_kills {
        effects.push(Effect::Kill {
            op: *op,
            target: *target,
            pgid: *pgid,
            leader: *leader,
        });
    }
    for &(op, target, conn) in &delta.immediate_slice_kills {
        effects.push(Effect::KillSlice { op, target, conn });
    }
    for &peer in &delta.immediate_slice_stops {
        effects.push(Effect::StopSlice { peer });
    }
    for &conn in &delta.dropped_kill_handles {
        effects.push(Effect::DropKillHandle { conn });
    }
    for (conn, reply) in &delta.kill_handle_replies {
        if let Err(why) = reply {
            effects.push(Effect::Warn {
                line: format!("nicely: refused a kill handle for {why}"),
            });
        }
        effects.push(Effect::Send {
            conn: *conn,
            frame: ServerFrame::KillHandle {
                accepted: reply.is_ok(),
            },
        });
    }
    for &(op, lease) in &delta.immediate_remove_fifos {
        effects.push(Effect::RemoveFifo { op, lease });
    }
    for &(op, lease, n) in &delta.immediate_puts {
        effects.push(Effect::PutTokens { op, lease, n });
    }
    for &(conn, _lease, tokens) in &delta.immediate_grants {
        effects.push(Effect::Send {
            conn,
            frame: ServerFrame::GrantLease { tokens },
        });
    }

    // 2b. Task arrival ("want") and OOM ("oom") debug + watch events.
    for &tid in &delta.arrived_tasks {
        if let Some(t) = w.tasks.get(&tid) {
            let group = if t.want.group.is_empty() {
                format!("#{}", tid.0)
            } else {
                t.want.group.clone()
            };
            let mut ev = serde_json::json!({
                "t": w.now_wall_ms,
                "ev": "want",
                "id": tid.0,
                "class": t.want.class.as_str(),
                "cpus": format!("{}..{}", t.want.want.cpu_min, t.want.want.cpu_max),
                "mem_per_worker": t.want.want.mem_per_worker,
                "mem": t.want.want.mem_fixed,
                "group": group,
                "run": t.want.run,
                "task": t.want.task,
                "est_ms": t.want.est_ms,
            });
            if let Some(cap) = t.want.want.mem_cap {
                ev["mem_cap_mb"] = cap.into();
            }
            effects.push(Effect::DebugLog {
                line: ev.to_string(),
            });
            let watch_line = serde_json::to_string(&snapshot::Line::Event(ev)).unwrap();
            effects.push(Effect::Publish { line: watch_line });
        }
    }
    for &(tid, grant_mb, cap_mb, peak_mb) in &delta.oom_events {
        let (run, task) = w
            .tasks
            .get(&tid)
            // The wrapper can report OOM and disconnect in the same batch.
            .or_else(|| delta.sealed_tasks.iter().find(|t| t.id == tid))
            .map(|t| (t.want.run.clone(), t.want.task.clone()))
            .unwrap_or_default();
        let ev = serde_json::json!({
            "t": w.now_wall_ms,
            "ev": "oom",
            "id": tid.0,
            "run": run,
            "task": task,
            "grant_mb": grant_mb,
            "cap_mb": cap_mb,
            "peak_mb": peak_mb,
        });
        effects.push(Effect::DebugLog {
            line: ev.to_string(),
        });
        let watch_line = serde_json::to_string(&snapshot::Line::Event(ev)).unwrap();
        effects.push(Effect::Publish { line: watch_line });
    }

    // 2c. Hard-ceiling task refusals committed by Layer 3b.
    for (conn, message, t) in &commit.refused_tasks {
        effects.push(Effect::Send {
            conn: *conn,
            frame: ServerFrame::RefuseUnavailable {
                message: message.clone(),
            },
        });
        effects.push(Effect::Close { conn: *conn });
        effects.push(Effect::Record {
            record: Box::new(EventRecord::Task(Box::new(build_task_record(w, t)))),
        });
    }

    // 3. Committed Layer 3 effects (canonical order: task grants -> make fifos -> takes -> puts).
    for gt in &commit.granted_tasks {
        effects.push(Effect::Send {
            conn: gt.conn,
            frame: ServerFrame::GrantTask {
                cpus: gt.grant.cpus,
                mem_mb: gt.grant.mem,
                cmem_host_mb: gt.cmem_host_mb,
                cmem_vm_mb: gt.cmem_vm_mb,
                alone: gt.alone,
                asked_client_mb: gt.asked_client_mb,
                mem_ceiling_mb: w.machine.mem_ceiling_mb.filter(|&c| c > 0),
                host_pid: w.tasks[&gt.task].peer.map(|p| p.pid),
            },
        });
        let t = &w.tasks[&gt.task];
        let mut ev = serde_json::json!({
            "t": w.now_wall_ms,
            "ev": "grant",
            "id": gt.task.0,
            "run": t.want.run,
            "task": t.want.task,
            "class": t.want.class.as_str(),
            "cpus": gt.grant.cpus,
            "mem": gt.grant.mem,
            "waited_ms": w.now_mono_ms.saturating_sub(t.arrival_mono_ms),
            "est_ms": t.want.est_ms,
            "backfill": gt.ahead_of.is_some(),
            "free": w.free_mc() / 1000,
        });
        if gt.cmem_host_mb > 0 {
            ev["cmem_host"] = gt.cmem_host_mb.into();
        }
        if gt.cmem_vm_mb > 0 {
            ev["cmem_vm"] = gt.cmem_vm_mb.into();
        }
        if gt.alone.is_some() {
            ev["alone"] = true.into();
        }
        if let Some(QueueId::Task(htid)) = gt.ahead_of {
            ev["ahead_of"] = htid.0.into();
            if let Some(ht) = w.tasks.get(&htid) {
                ev["ahead_of_task"] = ht.want.task.clone().into();
            }
        }
        effects.push(Effect::DebugLog {
            line: ev.to_string(),
        });
        let watch_line = serde_json::to_string(&snapshot::Line::Event(ev)).unwrap();
        effects.push(Effect::Publish { line: watch_line });
    }
    for &(op, lease, tokens) in &commit.make_fifos {
        // A lease just admitted is always known. Were it not, `ConnId(0)` names no connection
        // (ids start at 1): the handler finds no descriptor and fails the op into its rollback.
        let conn = w.leases.get(&lease).map_or(ConnId(0), |l| l.conn);
        effects.push(Effect::MakeFifo {
            op,
            lease,
            conn,
            tokens,
        });
    }
    for &(op, lease, max) in &commit.take_tokens {
        effects.push(Effect::TakeTokens { op, lease, max });
    }
    for &(op, lease, n) in &commit.put_tokens {
        effects.push(Effect::PutTokens { op, lease, n });
    }

    // 4. Records (runs started/finished, nested records, sealed tasks, pool resize debug log).
    for r in &delta.started_runs {
        effects.push(Effect::Record {
            record: Box::new(EventRecord::RunStart(RunStartRecord {
                t: w.now_wall_ms,
                group: r.id.group.clone(),
                uid: r.id.user,
                run: r.label.clone(),
                class: r.class.as_str().to_string(),
                thread: r.thread.clone(),
            })),
        });
    }
    for (t_ms, user, raw) in &delta.nested_records {
        effects.push(Effect::Record {
            record: Box::new(EventRecord::NestedTask(normalize_nested_record(
                *t_ms,
                *user,
                raw.clone(),
            ))),
        });
    }
    for t in &delta.sealed_tasks {
        effects.push(Effect::Record {
            record: Box::new(EventRecord::Task(Box::new(build_task_record(w, t)))),
        });
        if let Some(g) = t.grant {
            let mut ev = serde_json::json!({
                "t": w.now_wall_ms,
                "ev": "grant_end",
                "id": t.id.0,
                "run": t.want.run,
                "task": t.want.task,
                "cpus": g.cpus,
                "mem": g.mem,
                "peak_mb": t.peak_mb.unwrap_or(t.sampled_rss_mb),
                "clean": t.done,
                "reclaimed": !t.done,
            });
            if let Some(ref sig) = t.stopped_sig {
                ev["stopped_sig"] = sig.clone().into();
            }
            effects.push(Effect::DebugLog {
                line: ev.to_string(),
            });
            let watch_line = serde_json::to_string(&snapshot::Line::Event(ev)).unwrap();
            effects.push(Effect::Publish { line: watch_line });
        }
    }
    for r in &delta.finished_runs {
        effects.push(Effect::Record {
            record: Box::new(EventRecord::RunFinish(RunFinishRecord {
                t: w.now_wall_ms,
                group: r.id.group.clone(),
                uid: r.id.user,
                run: r.label.clone(),
                class: r.class.as_str().to_string(),
                thread: r.thread.clone(),
                tasks: r.done_count,
                start_ms: r.start_wall_ms,
                finish_ms: r.last_wall_ms,
                duration_ms: r.last_wall_ms.saturating_sub(r.start_wall_ms),
            })),
        });
    }
    if let Some((from, to)) = delta.pool_resized {
        let mut ev = serde_json::json!({
            "t": w.now_wall_ms,
            "ev": "resize",
            "from": from,
            "to": to,
            "free": w.free_mc() / 1000,
        });
        if delta.queue_growth {
            ev["reason"] = "queue_aware_growth".into();
        }
        effects.push(Effect::DebugLog {
            line: ev.to_string(),
        });
        let watch_line = serde_json::to_string(&snapshot::Line::Event(ev)).unwrap();
        effects.push(Effect::Publish { line: watch_line });
    }

    // 5. Status & new watchers (snapshot-first ordering preserved!).
    for &conn in &delta.status_requests {
        effects.push(Effect::Send {
            conn,
            frame: ServerFrame::StatusText {
                body: format_status_text(w),
            },
        });
        effects.push(Effect::Close { conn });
    }
    if !delta.new_watchers.is_empty() {
        let snap = build_snapshot(w, plan);
        for &(watcher, conn) in &delta.new_watchers {
            effects.push(Effect::StartWatch {
                watcher,
                conn,
                initial_snapshot: Box::new(snap.clone()),
            });
        }
    }

    // 6. Periodic 10 s sample record (on accepted sample).
    if delta.accepted_sample {
        let due = w
            .last_sample_record_wall_ms
            .is_none_or(|last| w.now_wall_ms.saturating_sub(last) >= 10_000);
        if due {
            w.last_sample_record_wall_ms = Some(w.now_wall_ms);
            effects.push(Effect::Record {
                record: Box::new(EventRecord::Sample(build_sample_record(w))),
            });
        }
    }

    // 7. 1 s Tick duties: request machine sample, publish snapshot & WAIT lines, debug state line,
    //    and check idle-exit timeout.
    if delta.tick_received {
        if w.last_sample_op.is_none() {
            let roots = w.sample_roots();
            let root_ids: Vec<OwnerId> = roots.iter().map(|r| r.id).collect();
            let run_pids: Vec<RunId> = w.runs.values().map(|r| r.id.clone()).collect();
            let sample_daemon_mem = w.has_running_unmeasured_task();
            let task_cgroups = w
                .tasks
                .values()
                .filter(|t| t.grant.is_some())
                .filter_map(|t| Some((OwnerId::Task(t.id), t.kill_cgroup.clone()?)))
                .collect();
            let op = w.alloc_op();
            w.last_sample_op = Some(op);
            w.pending_ops
                .insert(op, PendingOp::SampleMachine { roots: root_ids });
            effects.push(Effect::SampleMachine {
                op,
                snapshot_roots: roots,
                run_pids,
                sample_daemon_mem,
                task_cgroups,
            });
        }

        let has_waiters = w
            .tasks
            .values()
            .any(|t| t.grant.is_none() && t.want.wait_updates);
        if !w.watchers.is_empty() || has_waiters {
            let snap = build_snapshot(w, plan);
            let head_label = snap
                .head
                .as_ref()
                .and_then(|h| snap.queue.iter().find(|t| t.id == h.id))
                .map_or(String::new(), |h| format!("{} › {}", h.run, h.task));
            for (pos, v) in snap.queue.iter().enumerate() {
                if let Some(t) = w.tasks.get(&TaskId(v.id)).filter(|t| t.want.wait_updates) {
                    let line = format!(
                        "pos={} cpus={} mem={} reason={} why={} head={} start={} at_least={}",
                        pos + 1,
                        v.need_cpus,
                        v.need_mem,
                        enc_wait(v.blocked.as_deref().unwrap_or("?")),
                        enc_wait(v.why.as_deref().unwrap_or("")),
                        enc_wait(&head_label),
                        v.start_in_s.map_or("-".into(), |s| format!("{s:.1}")),
                        v.start_at_least as u8
                    );
                    effects.push(Effect::Send {
                        conn: t.conn,
                        frame: ServerFrame::Wait { line },
                    });
                }
            }
            if !w.watchers.is_empty() {
                let line =
                    serde_json::to_string(&snapshot::Line::Snapshot(Box::new(snap))).unwrap();
                effects.push(Effect::Publish { line });
            }
        }

        // Preserve `NICELY_LOG` periodic state line with `t` (tests/lifecycle.rs:201).
        let state_ev = serde_json::json!({
            "t": w.now_wall_ms,
            "ev": "state",
            "pool": w.pool_cpus,
            "free": w.free_mc() / 1000,
            "tasks": w.tasks.len(),
            "leases": w.leases.len(),
        });
        effects.push(Effect::DebugLog {
            line: state_ev.to_string(),
        });

        // Idle exit check (exempts WATCHers and SHUTDOWN_IF_IDLE requesters!).
        if w.lifecycle == ServerLifecycle::Running
            && w.is_idle()
            && sessions.non_exempt_count() == 0
        {
            let since = *w.idle_since_mono_ms.get_or_insert(w.now_mono_ms);
            let idle_ms = w.config.idle_exit_s.saturating_mul(1000);
            let idle_expired = !w.config.supervised
                && idle_ms > 0
                && w.now_mono_ms.saturating_sub(since) >= idle_ms;
            if (delta.socket_missing || idle_expired) && w.leave_in_flight.is_none() {
                let op = w.alloc_op();
                w.leave_in_flight = Some(op);
                w.pending_ops
                    .insert(op, PendingOp::Leave { requester: None });
                effects.push(Effect::Leave {
                    op,
                    requester: None,
                    missing_socket_only: delta.socket_missing,
                });
            }
        } else {
            w.idle_since_mono_ms = None;
        }
    }

    // 8. Explicit `SHUTDOWN_IF_IDLE` requests (atomic Leave tied to OpId + requester).
    for &req_conn in &delta.leave_requests {
        if w.config.supervised {
            if let Some(conn) = req_conn {
                effects.push(Effect::Send {
                    conn,
                    frame: ServerFrame::Supervised,
                });
            }
        } else if w.is_idle() && sessions.non_exempt_count() == 0 && w.leave_in_flight.is_none() {
            let op = w.alloc_op();
            w.leave_in_flight = Some(op);
            w.pending_ops.insert(
                op,
                PendingOp::Leave {
                    requester: req_conn,
                },
            );
            effects.push(Effect::Leave {
                op,
                requester: req_conn,
                missing_socket_only: false,
            });
        } else if let Some(conn) = req_conn {
            effects.push(Effect::Send {
                conn,
                frame: ServerFrame::Busy,
            });
        }
    }

    // 9. Draining completion after a failed socket restore: exit once all work drains.
    if w.lifecycle == ServerLifecycle::Draining
        && w.is_idle()
        && sessions.non_exempt_count() == 0
        && w.pending_ops.is_empty()
    {
        w.lifecycle = ServerLifecycle::Exited;
    }

    effects
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::types::{EngineConfig, PriorityClass};
    use crate::engine::wire::WantFrame;
    use crate::engine::world::{RunState, WaitSplitMs};
    use crate::pool::Want;
    use std::collections::VecDeque;

    #[test]
    fn sample_line_from_an_older_server_parses_without_unmeasured_credit() {
        let line = r#"{"t":1700000000000,"kind":"sample","cpus_nominal":8,"cpus_pool":8,"cores_busy":2.0,"cores_ours":1.0,"cores_outside":1.0,"cores_competing_ema":0.5,"mem_budget_mb":8000,"mem_avail_mb":6000,"mem_backstop":false,"load1":1.0,"pressure":"normal"}"#;
        let EventRecord::Sample(sr) = serde_json::from_str::<EventRecord>(line).unwrap() else {
            panic!("expected a sample record");
        };
        assert_eq!(sr.unmeasured_credit, None);
        assert_eq!(sr.cores_competing_ema, 0.5);
        let back = serde_json::to_value(EventRecord::Sample(sr)).unwrap();
        assert!(back.get("unmeasured_credit").is_none(), "{back}");
    }

    #[test]
    fn build_http_status_summarizes_running_queued_wait_and_deduped_threads() {
        let mut cfg = EngineConfig::new(16, 24_000);
        cfg.pid = 4242;
        cfg.sched = SchedMode::Group;
        let mut w = WorldState::new(cfg, 1_700_000_000_000);
        w.now_mono_ms = 10_000;
        w.now_wall_ms = 1_700_000_010_000;
        w.pool_cpus = 12;
        w.machine.busy_cores = 9.5;
        w.machine.outside_ema = 4.0;
        w.machine.competing_ema = 3.5;
        w.machine.mem_avail_mb = 11_000;
        w.machine.mem_pressure = true;
        w.machine.pressure_label = "psi 1.25%".into();
        w.machine.load1 = 14.2;
        w.machine.psi_cpu_pct = Some(42.5);

        let g_run = RunId::for_task(None, "g-run", TaskId(0));
        w.runs.insert(
            g_run.clone(),
            RunState {
                id: g_run,
                label: "run-fallback".into(),
                class: PriorityClass::Background,
                thread: Some("thread:from-run".into()),
                first_seq: 1,
                start_wall_ms: 0,
                last_wall_ms: 0,
                last_seen_mono_ms: 10_000,
                done_count: 0,
                first_arrival_ms: 0,
            },
        );

        let make_task = |id: u64,
                         group: &str,
                         thread: Option<&str>,
                         arrival_mono_ms: u64,
                         grant: Option<Grant>,
                         charge_mc: u64| TaskState {
            id: TaskId(id),
            conn: ConnId(id),
            seq: id,
            peer: None,
            user: None,
            want: WantFrame {
                want: Want {
                    cpu_min: 1,
                    cpu_max: 4,
                    mem_fixed: 0,
                    mem_per_worker: 500,
                    mem_cap: None,
                },
                class: PriorityClass::Background,
                est_ms: 0,
                run: "r".into(),
                group: group.into(),
                task: format!("t{id}"),
                pid: None,
                enforce: None,
                hist_mb: None,
                hist_cores: None,
                hist_cap: None,
                hist_peak_mc: None,
                model: vec![],
                wait_updates: false,
                thread: thread.map(str::to_string),
                task_id: None,
                tags: Default::default(),
                container_mem_mb: 0,
                container_mem_per_worker_mb: 0,
                unmeasured: false,
                unscoped: false,
                arrived_ms: None,
            },
            arrival_mono_ms,
            arrival_wall_ms: 1_700_000_000_000,
            grant,
            cmem_host_mb: 0,
            cmem_vm_mb: 0,
            alone_kind: None,
            charge_mc,
            start_mono_ms: grant.map(|_| arrival_mono_ms),
            grant_ctx: None,
            pgid: None,
            leader_start_time: None,
            done: false,
            cancelled: false,
            stopped_sig: None,
            exit_rc: None,
            peak_mb: None,
            oom: false,
            final_cpu_ms: None,
            final_cpu_credited: false,
            last_sampled_cpu_ms: 0,
            last_cpu_mc: None,
            recent_cpu_mc: VecDeque::new(),
            sampled_rss_mb: 0,
            current_rss_mb: None,
            slice_nonreclaimable_mb: None,
            slice_nonreclaimable_peak_mb: None,
            peak_mc_observed: None,
            reported_peak_mc: None,
            reported_throttled_usec: None,
            reported_container_peak_mb: None,
            rootful_twin: false,
            container_left_running: false,
            daemon_base_mb: None,
            daemon_peak_mb: None,
            daemon_anon_base_mb: None,
            daemon_anon_peak_mb: None,
            daemon_shared_max: 0,
            wait: WaitSplitMs::default(),
            last_blocked: None,
            past_head: None,
            legacy_children: BTreeMap::new(),
            local_queue: VecDeque::new(),
            kill_cgroup: None,
            orig_arrival_ms: None,
        };

        // Two running tasks (one with explicit thread, one inheriting from RunState).
        w.tasks.insert(
            TaskId(1),
            make_task(
                1,
                "g1",
                Some("thread:zeta"),
                2_000,
                Some(Grant { cpus: 4, mem: 2000 }),
                4_000,
            ),
        );
        w.tasks.insert(
            TaskId(2),
            make_task(
                2,
                "g-run",
                None,
                3_000,
                Some(Grant { cpus: 2, mem: 1000 }),
                2_000,
            ),
        );
        // Two queued tasks (oldest waited 4.5s, second waited 1.5s, duplicate thread:zeta).
        w.tasks.insert(
            TaskId(3),
            make_task(3, "g3", Some("thread:alpha"), 5_500, None, 0),
        );
        w.tasks.insert(
            TaskId(4),
            make_task(4, "g4", Some("thread:zeta"), 8_500, None, 0),
        );

        let st = build_http_status(&w, "orchestra");
        assert_eq!(st.schema_version, 2);
        assert_eq!(st.host, "orchestra");
        assert_eq!(st.pid, 4242);
        assert_eq!(st.sched, "group");
        assert_eq!(st.ts_ms, 1_700_000_010_000);
        assert_eq!(st.cpus_nominal, 16);
        assert_eq!(st.cpus_pool, 12);
        assert_eq!(st.cpus_used, 6);
        assert_eq!(st.cores_busy, 9.5);
        assert_eq!(st.mem_budget_mb, 24_000);
        assert_eq!(st.mem_reserved_mb, 3_000);
        assert_eq!(st.mem_avail_mb, 11_000);
        assert_eq!(st.mem_pressure, "psi 1.25%");
        assert!(st.mem_backstop);
        assert_eq!(st.running, 2);
        assert_eq!(st.queued, 2);
        assert!((st.queue_oldest_age_s - 4.5).abs() < 1e-9);
        assert_eq!(st.load1, 14.2);
        assert_eq!(st.psi_cpu_pct, Some(42.5));
        assert_eq!(
            st.active_threads,
            vec!["thread:alpha", "thread:from-run", "thread:zeta"]
        );
    }

    #[test]
    fn ceiling_is_reported_in_snapshot_http_status_and_server_start_and_caps_free_mem() {
        use crate::engine::wire::{MachineSample, WireKind, WirePacket};
        use crate::engine::{self, EngineState};

        // Without a ceiling, all three JSON surfaces omit ceiling fields.
        let mut plain = EngineState::new(EngineConfig::new(8, 16_000), 1_700_000_000_000);
        let effs = engine::step(
            &mut plain,
            &WirePacket {
                seq: 1,
                batch_id: 1,
                mono_ms: 0,
                wall_ms: 1_700_000_000_000,
                kind: WireKind::Tick,
            },
        );
        let start = effs
            .iter()
            .find_map(|e| match e {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::ServerStart(s) => Some(s),
                    _ => None,
                },
                _ => None,
            })
            .expect("server_start emitted");
        let start_json = serde_json::to_value(start).unwrap();
        assert!(
            start_json.get("mem_ceiling_cgroup").is_none(),
            "{start_json}"
        );
        assert!(start_json.get("mem_ceiling_mb").is_none(), "{start_json}");
        let snap_json =
            serde_json::to_value(build_snapshot(&plain.world, &SchedulePlan::default())).unwrap();
        assert!(snap_json.get("mem_ceiling_cgroup").is_none(), "{snap_json}");
        assert!(snap_json.get("mem_ceiling_mb").is_none(), "{snap_json}");
        let http_json = serde_json::to_value(build_http_status(&plain.world, "ci")).unwrap();
        assert!(http_json.get("mem_ceiling_cgroup").is_none(), "{http_json}");
        assert!(http_json.get("mem_ceiling_mb").is_none(), "{http_json}");

        // With a ceiling at start: reported in server_start, snapshot, and HTTP status.
        let mut cfg = EngineConfig::new(8, 18_432);
        cfg.initial_mem_avail_mb = 12_000;
        cfg.mem_ceiling_cgroup = Some("/user.slice/user-900.slice".into());
        cfg.mem_ceiling_mb = Some(24_576);
        let mut state = EngineState::new(cfg, 1_700_000_000_000);
        assert_eq!(state.world.free_mem_mb(), 12_000);

        let effs = engine::step(
            &mut state,
            &WirePacket {
                seq: 1,
                batch_id: 1,
                mono_ms: 0,
                wall_ms: 1_700_000_000_000,
                kind: WireKind::Tick,
            },
        );
        let start = effs
            .iter()
            .find_map(|e| match e {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::ServerStart(s) => Some(s),
                    _ => None,
                },
                _ => None,
            })
            .expect("server_start emitted");
        assert_eq!(
            start.mem_ceiling_cgroup.as_deref(),
            Some("/user.slice/user-900.slice")
        );
        assert_eq!(start.mem_ceiling_mb, Some(24_576));

        let snap = build_snapshot(&state.world, &SchedulePlan::default());
        assert_eq!(
            snap.mem_ceiling_cgroup.as_deref(),
            Some("/user.slice/user-900.slice")
        );
        assert_eq!(snap.mem_ceiling_mb, Some(24_576));
        assert_eq!(snap.mem_avail, 12_000);

        let http = build_http_status(&state.world, "ci");
        assert_eq!(
            http.mem_ceiling_cgroup.as_deref(),
            Some("/user.slice/user-900.slice")
        );
        assert_eq!(http.mem_ceiling_mb, Some(24_576));
        assert_eq!(http.mem_avail_mb, 12_000);

        // Runtime change in ceiling memory.max updates live status and free_mem_mb.
        let sample_op = effs
            .iter()
            .find_map(|e| match e {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("sample op");
        engine::step(
            &mut state,
            &WirePacket {
                seq: 2,
                batch_id: 2,
                mono_ms: 1_000,
                wall_ms: 1_700_000_001_000,
                kind: WireKind::Sampled {
                    op: sample_op,
                    sample: MachineSample {
                        dt_ms: 1_000,
                        busy_mc: 0,
                        ours_mc: 0,
                        yielding_mc: 0,
                        per_root: Vec::new(),
                        mem_avail_mb: 6_000,
                        mem_ceiling_mb: Some(16_384),
                        container_vm_mem_mb: None,
                        daemon_mem_mb: None,
                        daemon_anon_mb: None,
                        mem_pressure: false,
                        pressure_label: "psi 0.00%".into(),
                        load1: 0.0,
                        psi_cpu_pct: None,
                        run_liveness: Vec::new(),
                        slice_mem_supported: false,
                    },
                },
            },
        );
        assert_eq!(state.world.free_mem_mb(), 6_000);
        let snap = build_snapshot(&state.world, &SchedulePlan::default());
        assert_eq!(
            snap.mem_ceiling_cgroup.as_deref(),
            Some("/user.slice/user-900.slice")
        );
        assert_eq!(snap.mem_ceiling_mb, Some(16_384));
        let http = build_http_status(&state.world, "ci");
        assert_eq!(
            http.mem_ceiling_cgroup.as_deref(),
            Some("/user.slice/user-900.slice")
        );
        assert_eq!(http.mem_ceiling_mb, Some(16_384));

        // If memory.max is lifted to `max` at runtime, ceiling fields are omitted in status JSON.
        let effs = engine::step(
            &mut state,
            &WirePacket {
                seq: 3,
                batch_id: 3,
                mono_ms: 2_000,
                wall_ms: 1_700_000_002_000,
                kind: WireKind::Tick,
            },
        );
        let sample_op = effs
            .iter()
            .find_map(|e| match e {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("second sample op");
        engine::step(
            &mut state,
            &WirePacket {
                seq: 4,
                batch_id: 4,
                mono_ms: 2_000,
                wall_ms: 1_700_000_002_000,
                kind: WireKind::Sampled {
                    op: sample_op,
                    sample: MachineSample {
                        dt_ms: 1_000,
                        busy_mc: 0,
                        ours_mc: 0,
                        yielding_mc: 0,
                        per_root: Vec::new(),
                        mem_avail_mb: 25_000,
                        mem_ceiling_mb: None,
                        container_vm_mem_mb: None,
                        daemon_mem_mb: None,
                        daemon_anon_mb: None,
                        mem_pressure: false,
                        pressure_label: "psi 0.00%".into(),
                        load1: 0.0,
                        psi_cpu_pct: None,
                        run_liveness: Vec::new(),
                        slice_mem_supported: false,
                    },
                },
            },
        );
        let snap_json =
            serde_json::to_value(build_snapshot(&state.world, &SchedulePlan::default())).unwrap();
        assert!(snap_json.get("mem_ceiling_cgroup").is_none(), "{snap_json}");
        assert!(snap_json.get("mem_ceiling_mb").is_none(), "{snap_json}");
        let http_json = serde_json::to_value(build_http_status(&state.world, "ci")).unwrap();
        assert!(http_json.get("mem_ceiling_cgroup").is_none(), "{http_json}");
        assert!(http_json.get("mem_ceiling_mb").is_none(), "{http_json}");
    }

    #[test]
    fn container_budget_is_reported_in_status_events_and_omitted_when_off() {
        use crate::engine::wire::{MachineSample, WireKind, WirePacket};
        use crate::engine::{self, EngineState};

        // Off: container_* fields omitted everywhere.
        let mut plain = EngineState::new(EngineConfig::new(8, 16_000), 1_700_000_000_000);
        let effs = engine::step(
            &mut plain,
            &WirePacket {
                seq: 1,
                batch_id: 1,
                mono_ms: 0,
                wall_ms: 1_700_000_000_000,
                kind: WireKind::Tick,
            },
        );
        let start = effs
            .iter()
            .find_map(|e| match e {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::ServerStart(s) => Some(serde_json::to_value(s).unwrap()),
                    _ => None,
                },
                _ => None,
            })
            .expect("server_start");
        for k in [
            "container_budget_mb",
            "container_reserved_mb",
            "container_vm_mem_mb",
        ] {
            assert!(start.get(k).is_none(), "server_start off had {k}: {start}");
        }
        let sample_off = serde_json::to_value(build_sample_record(&plain.world)).unwrap();
        let snap_off =
            serde_json::to_value(build_snapshot(&plain.world, &SchedulePlan::default())).unwrap();
        let http_off = serde_json::to_value(build_http_status(&plain.world, "mac")).unwrap();
        for (label, v) in [
            ("sample", sample_off),
            ("snapshot", snap_off),
            ("http", http_off),
        ] {
            for k in [
                "container_budget_mb",
                "container_reserved_mb",
                "container_vm_mem_mb",
            ] {
                assert!(v.get(k).is_none(), "{label} off had {k}: {v}");
            }
        }
        assert!(!format_status_text(&plain.world).contains("container_"));

        // On: 8192 MB VM -> 6144 MB container budget.
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.container_vm_mem_mb = Some(8_192);
        let mut state = EngineState::new(cfg, 1_700_000_000_000);
        let effs = engine::step(
            &mut state,
            &WirePacket {
                seq: 1,
                batch_id: 1,
                mono_ms: 0,
                wall_ms: 1_700_000_000_000,
                kind: WireKind::Tick,
            },
        );
        let start = effs
            .iter()
            .find_map(|e| match e {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::ServerStart(s) => Some(s),
                    _ => None,
                },
                _ => None,
            })
            .expect("server_start");
        assert_eq!(start.container_vm_mem_mb, Some(8_192));
        assert_eq!(start.container_budget_mb, Some(6_144));
        assert_eq!(start.container_reserved_mb, Some(0));

        let snap = build_snapshot(&state.world, &SchedulePlan::default());
        assert_eq!(snap.container_vm_mem_mb, Some(8_192));
        assert_eq!(snap.container_budget_mb, Some(6_144));
        assert_eq!(snap.container_reserved_mb, Some(0));

        let http = build_http_status(&state.world, "mac");
        assert_eq!(http.container_vm_mem_mb, Some(8_192));
        assert_eq!(http.container_budget_mb, Some(6_144));
        assert_eq!(http.container_reserved_mb, Some(0));

        let sample_rec = build_sample_record(&state.world);
        assert_eq!(sample_rec.container_vm_mem_mb, Some(8_192));
        assert_eq!(sample_rec.container_budget_mb, Some(6_144));
        assert_eq!(sample_rec.container_reserved_mb, Some(0));

        let text = format_status_text(&state.world);
        assert!(text.contains("container_budget_mb=6144"), "{text}");
        assert!(text.contains("container_reserved_mb=0"), "{text}");
        assert!(text.contains("container_vm_mem_mb=8192"), "{text}");

        // Sample disables container VM (Docker stopped) -> fields omitted again.
        let op = effs
            .iter()
            .find_map(|e| match e {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("sample op");
        engine::step(
            &mut state,
            &WirePacket {
                seq: 2,
                batch_id: 2,
                mono_ms: 1_000,
                wall_ms: 1_700_000_001_000,
                kind: WireKind::Sampled {
                    op,
                    sample: MachineSample {
                        dt_ms: 1_000,
                        busy_mc: 0,
                        ours_mc: 0,
                        yielding_mc: 0,
                        per_root: Vec::new(),
                        mem_avail_mb: 16_000,
                        mem_ceiling_mb: None,
                        container_vm_mem_mb: None,
                        daemon_mem_mb: None,
                        daemon_anon_mb: None,
                        mem_pressure: false,
                        pressure_label: "normal".into(),
                        load1: 0.0,
                        psi_cpu_pct: None,
                        run_liveness: Vec::new(),
                        slice_mem_supported: false,
                    },
                },
            },
        );
        let snap_gone =
            serde_json::to_value(build_snapshot(&state.world, &SchedulePlan::default())).unwrap();
        assert!(
            snap_gone.get("container_budget_mb").is_none(),
            "{snap_gone}"
        );
        assert!(
            snap_gone.get("container_reserved_mb").is_none(),
            "{snap_gone}"
        );
        assert!(
            snap_gone.get("container_vm_mem_mb").is_none(),
            "{snap_gone}"
        );
    }

    #[test]
    fn normalize_nested_record_keeps_valid_task_id_and_strips_invalid_ones() {
        let valid = normalize_nested_record(
            1_700_000_000_000,
            None,
            crate::engine::wire::RawNested {
                fields: serde_json::json!({
                    "task": "child",
                    "parent": "parent",
                    "task_id": "0123456789abcdef"
                })
                .as_object()
                .unwrap()
                .clone(),
            },
        );
        assert_eq!(
            valid.fields.get("task_id").and_then(|v| v.as_str()),
            Some("0123456789abcdef")
        );

        // The full malformed-string matrix is in engine::wire; here one bad string and a non-string.
        for bad in [serde_json::json!("bad id"), serde_json::json!(12345)] {
            let norm = normalize_nested_record(
                1_700_000_000_000,
                None,
                crate::engine::wire::RawNested {
                    fields: serde_json::json!({
                        "task": "child",
                        "parent": "parent",
                        "task_id": bad
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                },
            );
            assert!(
                !norm.fields.contains_key("task_id"),
                "normalize_nested_record must strip invalid task_id {bad:?}: {:?}",
                norm.fields
            );
        }
    }

    #[test]
    fn snapshot_tracks_bursty_cpu_shape_current_mem_and_host_busy_peak() {
        use crate::engine::wire::{ClientFrame, MachineSample, RootUsage, WireKind, WirePacket};
        use crate::engine::{self, EngineState};

        let mut cfg = EngineConfig::new(16, 16_000);
        cfg.reserve = 0;
        let mut state = EngineState::new(cfg, 1_700_000_000_000);

        let mut seq = 0u64;
        let mut step = |s: &mut EngineState, mono_ms: u64, kind: WireKind| -> Vec<Effect> {
            seq += 1;
            engine::step(
                s,
                &WirePacket {
                    seq,
                    batch_id: seq,
                    mono_ms,
                    wall_ms: 1_700_000_000_000 + mono_ms,
                    kind,
                },
            )
        };

        // Admit an 8-CPU task at t=0.
        step(
            &mut state,
            0,
            WireKind::ConnOpened {
                conn: ConnId(1),
                peer: None,
                user: None,
            },
        );
        step(
            &mut state,
            0,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Want(Box::new(WantFrame {
                    want: Want {
                        cpu_min: 8,
                        cpu_max: 8,
                        mem_fixed: 3_000,
                        mem_per_worker: 0,
                        mem_cap: None,
                    },
                    class: PriorityClass::Gate,
                    est_ms: 60_000,
                    run: "demo".into(),
                    group: "g1".into(),
                    task: "burst:test".into(),
                    pid: Some(1234),
                    enforce: Some("cgroup".into()),
                    hist_mb: None,
                    hist_cores: None,
                    hist_cap: None,
                    hist_peak_mc: None,
                    model: vec![],
                    wait_updates: false,
                    thread: None,
                    task_id: None,
                    tags: Default::default(),
                    container_mem_mb: 0,
                    container_mem_per_worker_mb: 0,
                    unmeasured: false,
                    unscoped: false,
                    arrived_ms: None,
                })),
            },
        );

        // Before any sample, all new optional fields are absent and omitted from JSON.
        let before = build_snapshot(&state.world, &SchedulePlan::default());
        assert_eq!(before.cores_busy_peak, None);
        assert_eq!(before.running.len(), 1);
        assert_eq!(before.running[0].cores_now, None);
        assert_eq!(before.running[0].cores_peak, None);
        assert_eq!(before.running[0].current_mb, None);
        let before_json = serde_json::to_value(&before).unwrap();
        assert!(before_json.get("cores_busy_peak").is_none());
        let r0 = &before_json["running"][0];
        for k in ["cores_now", "cores_peak", "current_mb", "unmeasured"] {
            assert!(
                r0.get(k).is_none(),
                "expected {k} omitted before sample: {r0}"
            );
        }

        // Sample 1 at t=1s: burst of 8.4 cores, 1500 MB RSS, host busy 9.2 cores.
        let tick1 = step(&mut state, 1_000, WireKind::Tick);
        let op1 = tick1
            .iter()
            .find_map(|e| match e {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("tick1 requests sample");
        step(
            &mut state,
            1_000,
            WireKind::Sampled {
                op: op1,
                sample: MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 9_200,
                    ours_mc: 8_400,
                    yielding_mc: 0,
                    per_root: vec![RootUsage {
                        id: OwnerId::Task(TaskId(1)),
                        cpu_ms: 8_400,
                        rss_kb: 1_500 * 1024,
                        slice_nonreclaimable_kb: None,
                        overlaps_surviving_root: false,
                    }],
                    mem_avail_mb: 12_000,
                    mem_ceiling_mb: None,
                    container_vm_mem_mb: None,
                    daemon_mem_mb: None,
                    daemon_anon_mb: None,
                    mem_pressure: false,
                    pressure_label: "normal".into(),
                    load1: 4.5,
                    psi_cpu_pct: None,
                    run_liveness: vec![],
                    slice_mem_supported: false,
                },
            },
        );
        let s1 = build_snapshot(&state.world, &SchedulePlan::default());
        assert_eq!(s1.cores_busy_peak, Some(9.2));
        assert_eq!(s1.running[0].cores_now, Some(8.4));
        assert_eq!(s1.running[0].cores_peak, Some(8.4));
        assert_eq!(s1.running[0].current_mb, Some(1_500));
        assert_eq!(s1.running[0].peak_mb, 1_500);

        // Sample 2 at t=2s: idle waiting on network (0.3 cores), RSS dropped to 420 MB, host busy 1.1.
        let tick2 = step(&mut state, 2_000, WireKind::Tick);
        let op2 = tick2
            .iter()
            .find_map(|e| match e {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("tick2 requests sample");
        step(
            &mut state,
            2_000,
            WireKind::Sampled {
                op: op2,
                sample: MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 1_100,
                    ours_mc: 300,
                    yielding_mc: 0,
                    per_root: vec![RootUsage {
                        id: OwnerId::Task(TaskId(1)),
                        cpu_ms: 300,
                        rss_kb: 420 * 1024,
                        slice_nonreclaimable_kb: None,
                        overlaps_surviving_root: false,
                    }],
                    mem_avail_mb: 14_000,
                    mem_ceiling_mb: None,
                    container_vm_mem_mb: None,
                    daemon_mem_mb: None,
                    daemon_anon_mb: None,
                    mem_pressure: false,
                    pressure_label: "normal".into(),
                    load1: 2.0,
                    psi_cpu_pct: None,
                    run_liveness: vec![],
                    slice_mem_supported: false,
                },
            },
        );
        let s2 = build_snapshot(&state.world, &SchedulePlan::default());
        assert_eq!(s2.cores_busy_peak, Some(9.2));
        let tv = &s2.running[0];
        assert_eq!(tv.cores_now, Some(0.3));
        assert_eq!(tv.cores_peak, Some(8.4));
        assert_eq!(tv.current_mb, Some(420));
        assert_eq!(tv.peak_mb, 1_500);
        // Mean is (8400 + 300) / 2000 = 4.35, strictly between now and peak.
        let mean = tv.cores.expect("mean cores present");
        assert!(
            mean > tv.cores_now.unwrap() && mean < tv.cores_peak.unwrap(),
            "mean={mean}, now={:?}, peak={:?}",
            tv.cores_now,
            tv.cores_peak
        );
    }

    #[test]
    fn snapshot_exposes_unmeasured_marker_and_live_daemon_memory_figures() {
        use crate::engine::wire::{ClientFrame, MachineSample, RootUsage, WireKind, WirePacket};
        use crate::engine::{self, EngineState};

        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.reserve = 0;
        let mut state = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;
        let mut step = |s: &mut EngineState, mono_ms: u64, kind: WireKind| -> Vec<Effect> {
            seq += 1;
            engine::step(
                s,
                &WirePacket {
                    seq,
                    batch_id: seq,
                    mono_ms,
                    wall_ms: 1_700_000_000_000 + mono_ms,
                    kind,
                },
            )
        };

        let open_task = |s: &mut EngineState,
                         step: &mut dyn FnMut(&mut EngineState, u64, WireKind) -> Vec<Effect>,
                         conn_id: u64,
                         mono_ms: u64,
                         name: &str,
                         unmeasured: bool| {
            step(
                s,
                mono_ms,
                WireKind::ConnOpened {
                    conn: ConnId(conn_id),
                    peer: None,
                    user: None,
                },
            );
            step(
                s,
                mono_ms,
                WireKind::Frame {
                    conn: ConnId(conn_id),
                    frame: ClientFrame::Want(Box::new(WantFrame {
                        want: Want {
                            cpu_min: 2,
                            cpu_max: 2,
                            mem_fixed: 1_000,
                            mem_per_worker: 0,
                            mem_cap: None,
                        },
                        class: PriorityClass::Gate,
                        est_ms: 30_000,
                        run: "deploy".into(),
                        group: "g1".into(),
                        task: name.into(),
                        pid: Some(1000 + conn_id as i32),
                        enforce: None,
                        hist_mb: None,
                        hist_cores: None,
                        hist_cap: None,
                        hist_peak_mc: None,
                        model: vec![],
                        wait_updates: false,
                        thread: None,
                        task_id: None,
                        tags: Default::default(),
                        container_mem_mb: 0,
                        container_mem_per_worker_mb: 0,
                        unmeasured,
                        unscoped: false,
                        arrived_ms: None,
                    })),
                },
            );
        };

        open_task(&mut state, &mut step, 1, 0, "docker:build", true);
        open_task(&mut state, &mut step, 2, 0, "api:test", false);

        // Before daemon memory is observed, unmeasured task still carries unmeasured=true
        // and omits daemon fields; measured task omits unmeasured too.
        let s0 = build_snapshot(&state.world, &SchedulePlan::default());
        let unm0 = s0
            .running
            .iter()
            .find(|t| t.task == "docker:build")
            .unwrap();
        let reg0 = s0.running.iter().find(|t| t.task == "api:test").unwrap();
        assert_eq!(unm0.unmeasured, Some(true));
        assert_eq!(unm0.daemon_peak_mb, None);
        assert_eq!(unm0.daemon_current_mb, None);
        assert_eq!(unm0.daemon_shared, None);
        assert_eq!(reg0.unmeasured, None);

        // Sample 1: daemon baseline 200 MB.
        let do_sample = |s: &mut EngineState,
                         step: &mut dyn FnMut(&mut EngineState, u64, WireKind) -> Vec<Effect>,
                         mono_ms: u64,
                         daemon_mb: Option<u64>| {
            let tick = step(s, mono_ms, WireKind::Tick);
            let op = tick
                .iter()
                .find_map(|e| match e {
                    Effect::SampleMachine { op, .. } => Some(*op),
                    _ => None,
                })
                .expect("sample op");
            step(
                s,
                mono_ms,
                WireKind::Sampled {
                    op,
                    sample: MachineSample {
                        dt_ms: 1_000,
                        busy_mc: 1_000,
                        ours_mc: 500,
                        yielding_mc: 0,
                        per_root: vec![
                            RootUsage {
                                id: OwnerId::Task(TaskId(1)),
                                cpu_ms: 50,
                                rss_kb: 12 * 1024,
                                slice_nonreclaimable_kb: None,
                                overlaps_surviving_root: false,
                            },
                            RootUsage {
                                id: OwnerId::Task(TaskId(2)),
                                cpu_ms: 450,
                                rss_kb: 200 * 1024,
                                slice_nonreclaimable_kb: None,
                                overlaps_surviving_root: false,
                            },
                        ],
                        mem_avail_mb: 14_000,
                        mem_ceiling_mb: None,
                        container_vm_mem_mb: None,
                        daemon_mem_mb: daemon_mb,
                        daemon_anon_mb: None,
                        mem_pressure: false,
                        pressure_label: "normal".into(),
                        load1: 1.0,
                        psi_cpu_pct: None,
                        run_liveness: vec![],
                        slice_mem_supported: false,
                    },
                },
            );
        };

        do_sample(&mut state, &mut step, 1_000, Some(200));
        do_sample(&mut state, &mut step, 2_000, Some(550)); // +350 MB delta, lone unmeasured task
        let s2 = build_snapshot(&state.world, &SchedulePlan::default());
        let unm2 = s2
            .running
            .iter()
            .find(|t| t.task == "docker:build")
            .unwrap();
        let reg2 = s2.running.iter().find(|t| t.task == "api:test").unwrap();
        assert_eq!(unm2.daemon_peak_mb, Some(350));
        assert_eq!(unm2.daemon_current_mb, Some(350));
        assert_eq!(unm2.daemon_shared, Some(1));
        assert_eq!(reg2.daemon_peak_mb, None);
        assert_eq!(reg2.daemon_current_mb, None);
        assert_eq!(reg2.daemon_shared, None);

        // Second --unmeasured task joins; daemon drops to 380 MB (+180 MB for task 1), shared=2.
        open_task(&mut state, &mut step, 3, 2_500, "docker:push", true);
        do_sample(&mut state, &mut step, 3_000, Some(380));
        let s3 = build_snapshot(&state.world, &SchedulePlan::default());
        let unm3 = s3
            .running
            .iter()
            .find(|t| t.task == "docker:build")
            .unwrap();
        assert_eq!(unm3.daemon_peak_mb, Some(350));
        assert_eq!(unm3.daemon_current_mb, Some(180));
        assert_eq!(unm3.daemon_shared, Some(2));
    }

    #[test]
    fn event_record_deserialization_tolerates_legacy_shapes_and_never_swallows_known_kinds() {
        // Legacy sample missing mem_backstop, pool_target, pool_reason, pool_dwell,
        // cores_yielding, cores_competing_ema, cpus_granted, running, queued.
        let legacy_sample = r#"{"t":1700000001000,"kind":"sample","cpus_nominal":8,"cpus_pool":8,"mem_budget_mb":7808,"cores_busy":1.5,"cores_ours":1.0,"mem_avail_mb":16000,"load1":0.5,"pressure":"normal"}"#;
        match serde_json::from_str::<EventRecord>(legacy_sample).unwrap() {
            EventRecord::Sample(s) => {
                assert_eq!(s.t, 1_700_000_001_000);
                assert_eq!(s.cpus_nominal, 8);
                assert_eq!(s.mem_budget_mb, 7_808);
                assert!(!s.mem_backstop);
            }
            other => panic!("expected Sample, got {other:?}"),
        }

        // Legacy task shape (as in replay.rs) missing ran, backfill, arrival_ms, wait_by, oom, clean, reclaimed.
        let legacy_task = r#"{"t":1700000005000,"kind":"task","run":"r","task":"a","group":"g1","class":"gate","cpus_min":1,"cpus_max":1,"mem_per_worker_mb":0,"mem_fixed_mb":7000,"width":1,"wait_ms":0,"duration_ms":3000,"start_ms":1700000002000,"est_ms":3000,"cpu_ms":1000,"exit":0,"peak_mb":500}"#;
        match serde_json::from_str::<EventRecord>(legacy_task).unwrap() {
            EventRecord::Task(t) => {
                assert_eq!(t.t, 1_700_000_005_000);
                assert!(t.ran);
                assert_eq!(t.peak_mb, 500);
                assert!(!t.backfill);
                assert!(t.wait_by.is_empty());
            }
            other => panic!("expected Task, got {other:?}"),
        }

        // Pre-#45 legacy task missing both `ran` and `start_ms` (with t > 0 and duration_ms > 0)
        // must infer `ran = true`; explicit `ran: false` or absent duration_ms stays `false`.
        let pre45_task = r#"{"t":1700000005000,"kind":"task","run":"r","task":"a","group":"g1","class":"gate","cpus_min":1,"cpus_max":1,"mem_per_worker_mb":0,"mem_fixed_mb":7000,"width":1,"wait_ms":1000,"duration_ms":3000,"est_ms":3000,"cpu_ms":1000,"exit":0,"peak_mb":500}"#;
        match serde_json::from_str::<EventRecord>(pre45_task).unwrap() {
            EventRecord::Task(t) => {
                assert!(t.ran);
                assert_eq!(t.start_ms, None);
                assert_eq!(t.duration_ms, Some(3000));
            }
            other => panic!("expected Task, got {other:?}"),
        }
        let explicit_unrun = r#"{"t":1700000005000,"kind":"task","ran":false,"duration_ms":3000}"#;
        match serde_json::from_str::<EventRecord>(explicit_unrun).unwrap() {
            EventRecord::Task(t) => assert!(!t.ran),
            other => panic!("expected Task, got {other:?}"),
        }
        let no_duration_unrun = r#"{"t":1700000005000,"kind":"task","wait_ms":1000}"#;
        match serde_json::from_str::<EventRecord>(no_duration_unrun).unwrap() {
            EventRecord::Task(t) => assert!(!t.ran),
            other => panic!("expected Task, got {other:?}"),
        }

        // Malformed known kinds and unknown kinds must error, never fall back to NestedTask.
        for bad in [
            r#"{"t":1700000001000,"kind":"sample","mem_backstop":"not-a-bool"}"#,
            r#"{"kind":"sample","cpus_nominal":8}"#,
            r#"{"t":1700000005000,"kind":"task","wait_by":"not-a-map"}"#,
            r#"{"t":1700000005000,"kind":"future_kind","x":1}"#,
            r#"{"t":1700000005000}"#,
        ] {
            assert!(
                serde_json::from_str::<EventRecord>(bad).is_err(),
                "expected error for {bad}"
            );
        }

        // Nested task (kind:"task" + non-empty parent) still routes to NestedTask and roundtrips kind:"task".
        let nested =
            r#"{"t":1700000005000,"kind":"task","parent":"outer","task":"inner","peak_mb":null}"#;
        let parsed: EventRecord = serde_json::from_str(nested).unwrap();
        assert!(matches!(parsed, EventRecord::NestedTask(_)));
        let ser: serde_json::Value = serde_json::to_value(&parsed).unwrap();
        assert_eq!(ser["kind"], "task");
        assert_eq!(ser["parent"], "outer");
    }

    #[test]
    fn server_start_records_status_http_error_only_when_set() {
        use crate::engine::wire::WireKind;
        use crate::engine::{self, EngineState, WirePacket};

        let mut plain = EngineState::new(EngineConfig::new(8, 16_000), 1_700_000_000_000);
        let effs = engine::step(
            &mut plain,
            &WirePacket {
                seq: 1,
                batch_id: 1,
                mono_ms: 0,
                wall_ms: 1_700_000_000_000,
                kind: WireKind::Tick,
            },
        );
        let plain_val = effs
            .iter()
            .find_map(|e| match e {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::ServerStart(s) => Some(serde_json::to_value(s).unwrap()),
                    _ => None,
                },
                _ => None,
            })
            .expect("server_start emitted");
        assert!(
            plain_val.get("status_http_error").is_none(),
            "normal server_start should omit status_http_error: {plain_val}"
        );

        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.status_http_error = Some("--status-http 127.0.0.1:9448: Address already in use".into());
        let mut failed = EngineState::new(cfg, 1_700_000_000_000);
        let effs = engine::step(
            &mut failed,
            &WirePacket {
                seq: 1,
                batch_id: 1,
                mono_ms: 0,
                wall_ms: 1_700_000_000_000,
                kind: WireKind::Tick,
            },
        );
        let failed_val = effs
            .iter()
            .find_map(|e| match e {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::ServerStart(_) => Some(serde_json::to_value(record).unwrap()),
                    _ => None,
                },
                _ => None,
            })
            .expect("server_start emitted");
        assert_eq!(
            failed_val["status_http_error"],
            "--status-http 127.0.0.1:9448: Address already in use"
        );
        let roundtrip: EventRecord = serde_json::from_value(failed_val).unwrap();
        match roundtrip {
            EventRecord::ServerStart(s) => assert_eq!(
                s.status_http_error.as_deref(),
                Some("--status-http 127.0.0.1:9448: Address already in use")
            ),
            other => panic!("expected ServerStart, got {other:?}"),
        }
    }
}
