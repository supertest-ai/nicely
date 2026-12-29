//! Strongly typed identifiers, configuration, and value objects for the pure engine.
//! No IO, OS calls, or wall/monotonic clock sources may appear anywhere in `src/engine/`.
use serde::{Deserialize, Serialize};

use crate::pool::ChargeRule;

macro_rules! id_type {
    ($name:ident, $doc:expr) => {
        #[doc = $doc]
        #[derive(
            Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(pub u64);
    };
}

id_type!(
    ConnId,
    "Monotonic connection identifier issued by the acceptor."
);
id_type!(
    TaskId,
    "Monotonic task identifier bound to a WANT connection."
);
id_type!(
    LeaseId,
    "Monotonic lease identifier bound to a REQ connection."
);
id_type!(
    WatcherId,
    "Monotonic watcher identifier bound to a WATCH connection."
);
id_type!(
    OpId,
    "Monotonic identifier for an asynchronous stateful effect."
);

/// The kernel-verified uid of a connection's peer (`SO_PEERCRED`), read once at the socket edge
/// (ADR 0002 §3). Never a value a client reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct UserId(pub u32);

/// Logical run identifier: the `WANT`'s group, else a run of the task's own, scoped by the user
/// who asked, so two users who pick the same group don't share a run (ADR 0002 §3).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "RunIdRepr")]
pub struct RunId {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<UserId>,
    pub group: String,
}

impl RunId {
    /// The run of a task with this `WANT` group (empty: none) from `user`.
    pub fn for_task(user: Option<UserId>, group: &str, task: TaskId) -> Self {
        let group = if group.is_empty() {
            format!("task-{}", task.0)
        } else {
            group.to_string()
        };
        RunId { user, group }
    }
}

/// A trace from before runs were scoped by user names a run by its group alone.
// shortcut: only an input log's first segment (a server_start header, which has no version gate)
// needs this; remove it once no retained inputs predate scoped runs (inputs are kept 14 days).
#[derive(Deserialize)]
#[serde(untagged)]
enum RunIdRepr {
    Group(String),
    Scoped {
        #[serde(default)]
        user: Option<UserId>,
        group: String,
    },
}

impl From<RunIdRepr> for RunId {
    fn from(r: RunIdRepr) -> Self {
        match r {
            RunIdRepr::Group(group) => RunId { user: None, group },
            RunIdRepr::Scoped { user, group } => RunId { user, group },
        }
    }
}

/// Process identity resistant to PID reuse: `(pid, start_time_ticks)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ProcKey {
    pub pid: i32,
    pub start_time: u64,
}

/// An active owner of pool capacity in the token-ownership tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerId {
    Task(TaskId),
    Lease(LeaseId),
}

/// An entry in the unified priority queue (either a waiting task or a waiting top-level lease).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueId {
    Task(TaskId),
    Lease(LeaseId),
}

impl From<QueueId> for OwnerId {
    fn from(q: QueueId) -> Self {
        match q {
            QueueId::Task(t) => OwnerId::Task(t),
            QueueId::Lease(l) => OwnerId::Lease(l),
        }
    }
}

/// Scheduling policy chosen by `--sched`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchedMode {
    Fifo,
    Easy,
    Group,
}

impl SchedMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fifo => "fifo",
            Self::Easy => "easy",
            Self::Group => "group",
        }
    }
}

/// Where `nicely serve` got its command-line arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServeArgsSource {
    Config,
    EnvFallback,
    BuiltIn,
    ExplicitArgv,
}

impl ServeArgsSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Config => "config",
            Self::EnvFallback => "env_fallback",
            Self::BuiltIn => "built_in",
            Self::ExplicitArgv => "explicit_argv",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "config" => Some(Self::Config),
            "env_fallback" => Some(Self::EnvFallback),
            "built_in" => Some(Self::BuiltIn),
            "explicit_argv" => Some(Self::ExplicitArgv),
            _ => None,
        }
    }
}

/// Priority class name and weight.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriorityClass {
    Interactive,
    Gate,
    Background,
}

impl PriorityClass {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "interactive" => Some(Self::Interactive),
            "gate" => Some(Self::Gate),
            "background" => Some(Self::Background),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Gate => "gate",
            Self::Background => "background",
        }
    }

    /// Lower rank goes first (0 = interactive, 1 = gate, 2 = background).
    pub fn rank(self) -> u8 {
        match self {
            Self::Interactive => 0,
            Self::Gate => 1,
            Self::Background => 2,
        }
    }

    /// Water-filling weight for leases (matching v0.5.0: interactive 4, gate 2, background 1).
    pub fn weight(self) -> u32 {
        match self {
            Self::Interactive => 4,
            Self::Gate => 2,
            Self::Background => 1,
        }
    }
}

/// Why the feedback pool controller chose its current target (#45-14).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolReason {
    Nominal,
    CompetingShare,
    Floor,
    BandHold,
}

impl PoolReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Nominal => "nominal",
            Self::CompetingShare => "competing_share",
            Self::Floor => "floor",
            Self::BandHold => "band_hold",
        }
    }
}

/// How an EASY / group backfill was admitted behind a reserved head (#45).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackfillKind {
    OnTime,
    Spare,
    Unused,
}

impl BackfillKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OnTime => "on_time",
            Self::Spare => "spare",
            Self::Unused => "unused",
        }
    }
}

/// Default memory budget fraction (`3/4`, rounded down) applied to host RAM (minus any active
/// Docker VM while a container task is booked) and to Docker VM total RAM.
pub const DEFAULT_MEM_BUDGET_NUM: usize = 3;
pub const DEFAULT_MEM_BUDGET_DEN: usize = 4;

/// Applies the default memory budget fraction (`3/4`, rounded down) to `mem_mb`.
pub const fn default_mem_fraction_mb(mem_mb: usize) -> usize {
    mem_mb.saturating_mul(DEFAULT_MEM_BUDGET_NUM) / DEFAULT_MEM_BUDGET_DEN
}

/// Container memory budget (MB) derived from the VM's total RAM (`3/4`); dockerd, the VM kernel
/// and page cache need the rest.
pub fn container_budget_from_vm_mb(vm_mem_mb: usize) -> usize {
    default_mem_fraction_mb(vm_mem_mb)
}

/// Default `--mem-budget` (MB): 3/4 of `min(physical RAM, ceiling memory.max)` on every OS.
/// An explicit `--mem-budget` always wins.
pub fn default_mem_budget_mb(
    phys_mb: usize,
    ceiling_limit_mb: Option<usize>,
    explicit_budget_mb: Option<usize>,
) -> usize {
    explicit_budget_mb.unwrap_or_else(|| {
        let cap = ceiling_limit_mb.map_or(phys_mb, |limit| phys_mb.min(limit));
        default_mem_fraction_mb(cap)
    })
}

/// Default seconds an oversize task lets other work run before draining the machine to run alone.
pub const DEFAULT_ALONE_GRACE_S: u64 = 600;

pub const fn default_alone_grace_s() -> u64 {
    DEFAULT_ALONE_GRACE_S
}

/// Which budget(s) an oversize task exceeds at its lowest width.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OversizeKind {
    HostMem {
        asked_mb: usize,
        budget_mb: usize,
    },
    ContainerVm {
        asked_mb: usize,
        budget_mb: usize,
    },
    Both {
        asked_host_mb: usize,
        host_budget_mb: usize,
        asked_vm_mb: usize,
        vm_budget_mb: usize,
    },
}

impl OversizeKind {
    /// Shared text naming what the job asked for at its lowest width, the machine's budget, and
    /// that it runs alone. Used identically by the wrapper's grant-time warning and the server's
    /// status/wait reason.
    pub fn summary(self) -> String {
        match self {
            Self::HostMem {
                asked_mb,
                budget_mb,
            } => format!(
                "needs {asked_mb} MB at lowest width, exceeds {budget_mb} MB budget; running alone"
            ),
            Self::ContainerVm {
                asked_mb,
                budget_mb,
            } => format!(
                "needs {asked_mb} MB container mem at lowest width, exceeds {budget_mb} MB container budget; running alone"
            ),
            Self::Both {
                asked_host_mb,
                host_budget_mb,
                asked_vm_mb,
                vm_budget_mb,
            } => format!(
                "needs {asked_host_mb} MB at lowest width (exceeds {host_budget_mb} MB budget) and {asked_vm_mb} MB container mem (exceeds {vm_budget_mb} MB container budget); running alone"
            ),
        }
    }

    pub fn block_reason(self) -> BlockReason {
        match self {
            Self::ContainerVm { .. } => BlockReason::ContainerMem,
            Self::HostMem { .. } | Self::Both { .. } => BlockReason::Mem,
        }
    }
}

/// Why a waiting task is blocked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockReason {
    Cpu,
    CpuFeedback,
    Mem,
    ContainerMem,
    Reservation,
    Backstop,
    Priority,
    /// Its `--share` already runs as many members as it allows.
    Share,
    Unknown,
}

impl BlockReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cpu => "cpu",
            Self::CpuFeedback => "cpu_feedback",
            Self::Mem => "mem",
            Self::ContainerMem => "container_mem",
            Self::Reservation => "reservation",
            Self::Backstop => "backstop",
            Self::Priority => "priority",
            Self::Share => "share",
            Self::Unknown => "unknown",
        }
    }
}

/// Engine configuration frozen at server start (recorded in `ServerStartHeader` and `server_start`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EngineConfig {
    pub version: String,
    pub protocol: u32,
    pub pid: u32,
    pub sched: SchedMode,
    pub charge_rule: ChargeRule,
    pub cpus_nominal: usize,
    pub reserve: usize,
    pub feedback: bool,
    #[serde(default)]
    pub queue_aware_growth: bool,
    pub baseline: f64,
    pub mem_budget_mb: usize,
    /// Physical host RAM (MB) when known at server start; used with the default budget fraction to
    /// compute `floor(3/4 * (physical - vm_mem_mb))` while a macOS container-memory task is booked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_phys_mb: Option<usize>,
    /// True when `--mem-budget` was passed explicitly (stays fixed even when a macOS container
    /// task is booked against a Docker VM).
    #[serde(default)]
    pub mem_budget_explicit: bool,
    #[serde(default)]
    pub initial_mem_avail_mb: usize,
    /// Linux cgroup v2 ancestor whose `memory.max` caps available memory (absent when uncapped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_cgroup: Option<String>,
    /// Initial `memory.max` (MB) of `mem_ceiling_cgroup` at server start (absent when uncapped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    /// True when the runtime can lazily probe a container VM (`docker info`) on the first
    /// `--container-mem` task (macOS, or debug builds with `NICELY_TEST_DOCKER`).
    #[serde(default)]
    pub container_vm_probe_enabled: bool,
    /// Initial macOS container VM RAM (MB) when already known at start (`None` in normal lazy mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    pub idle_exit_s: u64,
    /// Seconds an oversize task lets other work run before draining the machine to run alone.
    #[serde(default = "default_alone_grace_s")]
    pub alone_grace_s: u64,
    /// `--refuse-oversize-vm`: refuse a task whose container memory at its minimum width exceeds
    /// the Docker VM budget, instead of letting it wait to run alone.
    #[serde(default)]
    pub refuse_oversize_vm: bool,
    /// A supervisor owns this server: it never idle-exits and refuses `SHUTDOWN_IF_IDLE`.
    #[serde(default)]
    pub supervised: bool,
    /// Error from binding `--status-http` when an unsupervised server kept governing without HTTP
    /// status (absent when `--status-http` wasn't requested or bound cleanly).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_http_error: Option<String>,
    /// Where `nicely serve` got its command-line arguments (absent in older traces).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_source: Option<ServeArgsSource>,
    pub governed_share_floor: usize,
    pub shrink_dwell: u32,
    pub grow_dwell: u32,
    pub band: usize,
    pub ema_alpha: f64,
    /// Standing bookings from `nicely serve --share`, already taken off `mem_budget_mb`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shares: Vec<ShareConfig>,
}

/// One standing booking for work nicely can't measure per task, such as the builds Docker's
/// embedded BuildKit runs in its own cgroup (`--share NAME:MEM:MAX`, ADR 0005). Its memory comes
/// off the host budget once, whether or not a member runs, and at most `max_running` tasks that
/// join it with `--share NAME` run at once.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareConfig {
    pub name: String,
    pub mem_mb: usize,
    /// How many of its members may hold a grant at once.
    pub max_running: usize,
}

impl EngineConfig {
    pub fn new(cpus_nominal: usize, mem_budget_mb: usize) -> Self {
        Self {
            version: env!("CARGO_PKG_VERSION").to_string(),
            protocol: crate::identity::PROTOCOL,
            pid: 0,
            sched: SchedMode::Group,
            charge_rule: ChargeRule::V1Peak,
            cpus_nominal: cpus_nominal.max(1),
            reserve: 1,
            feedback: true,
            queue_aware_growth: false,
            baseline: 0.0,
            mem_budget_mb,
            mem_phys_mb: None,
            mem_budget_explicit: false,
            initial_mem_avail_mb: mem_budget_mb,
            mem_ceiling_cgroup: None,
            mem_ceiling_mb: None,
            container_vm_probe_enabled: false,
            container_vm_mem_mb: None,
            idle_exit_s: 300,
            alone_grace_s: DEFAULT_ALONE_GRACE_S,
            refuse_oversize_vm: false,
            supervised: false,
            status_http_error: None,
            args_source: None,
            governed_share_floor: (cpus_nominal / 2).max(1),
            shrink_dwell: 5,
            // 15, not 5: 5 cost Orchestra 6% more wait in replay (four-host table in the PR #148 body).
            grow_dwell: 15,
            band: 2,
            ema_alpha: 0.095,
            shares: Vec::new(),
        }
    }

    /// Takes `shares` off the memory budget once. Refuses a name given twice, and shares that would
    /// leave no budget for anything else.
    pub fn book_shares(&mut self, shares: Vec<ShareConfig>) -> Result<(), String> {
        for (i, s) in shares.iter().enumerate() {
            if shares[..i].iter().any(|o| o.name == s.name) {
                return Err(format!("--share {} given more than once", s.name));
            }
        }
        let booked = shares
            .iter()
            .fold(0usize, |n, s| n.saturating_add(s.mem_mb));
        if booked >= self.mem_budget_mb {
            return Err(format!(
                "--share books {booked} MB, leaving nothing of the {} MB memory budget",
                self.mem_budget_mb
            ));
        }
        self.mem_budget_mb -= booked;
        self.shares = shares;
        Ok(())
    }

    /// The share a task asking to join `name` is a member of: none when it names a share this
    /// server wasn't started with, which makes it an ordinary task.
    pub fn joined_share<'a>(&self, name: Option<&'a str>) -> Option<&'a str> {
        name.filter(|n| self.shares.iter().any(|s| s.name == *n))
    }
}

/// Startup header used by legacy traces and the historical events converter.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ServerStartHeader {
    pub trace_schema_version: u32,
    pub scheduler_version: String,
    pub charge_rule: ChargeRule,
    pub start_wall_ms: u64,
    pub config: EngineConfig,
}

pub const TRACE_SCHEMA_VERSION: u32 = 1;
