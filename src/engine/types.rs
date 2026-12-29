use serde::{Deserialize, Serialize};

use crate::pool::ChargeRule;

macro_rules! id_type {
    ($name:ident) => {
        #[derive(
            Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(pub u64);
    };
}

id_type!(ConnId);
id_type!(TaskId);
id_type!(LeaseId);
id_type!(WatcherId);
id_type!(OpId);

impl ConnId {
    pub const UNISSUED: ConnId = ConnId(0);
}

// Constraint: only the kernel's `SO_PEERCRED` uid is trustworthy; a client can report any uid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct UserId(pub u32);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "RunIdRepr")]
pub struct RunId {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<UserId>,
    pub group: String,
}

impl RunId {
    pub fn for_task(user: Option<UserId>, group: &str, task: TaskId) -> Self {
        let group = if group.is_empty() {
            format!("task-{}", task.0)
        } else {
            group.to_string()
        };
        RunId { user, group }
    }
}

// Constraint: input logs on disk from before runs were scoped by user name a run by its group
// alone, and the first segment's `server_start` header has no version gate; inputs are kept 14 days.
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ProcKey {
    pub pid: i32,
    pub start_time: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerId {
    Task(TaskId),
    Lease(LeaseId),
}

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

    pub fn rank(self) -> u8 {
        match self {
            Self::Interactive => 0,
            Self::Gate => 1,
            Self::Background => 2,
        }
    }

    pub fn weight(self) -> u32 {
        match self {
            Self::Interactive => 4,
            Self::Gate => 2,
            Self::Background => 1,
        }
    }
}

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

pub const DEFAULT_MEM_BUDGET_NUM: usize = 3;
pub const DEFAULT_MEM_BUDGET_DEN: usize = 4;

pub const fn default_mem_fraction_mb(mem_mb: usize) -> usize {
    mem_mb.saturating_mul(DEFAULT_MEM_BUDGET_NUM) / DEFAULT_MEM_BUDGET_DEN
}

pub fn container_budget_from_vm_mb(vm_mem_mb: usize) -> usize {
    default_mem_fraction_mb(vm_mem_mb)
}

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

pub const DEFAULT_ALONE_GRACE_S: u64 = 600;

pub const fn default_alone_grace_s() -> u64 {
    DEFAULT_ALONE_GRACE_S
}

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_phys_mb: Option<usize>,
    #[serde(default)]
    pub mem_budget_explicit: bool,
    #[serde(default)]
    pub initial_mem_avail_mb: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_cgroup: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    #[serde(default)]
    pub container_vm_probe_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    pub idle_exit_s: u64,
    #[serde(default = "default_alone_grace_s")]
    pub alone_grace_s: u64,
    #[serde(default)]
    pub refuse_oversize_vm: bool,
    #[serde(default)]
    pub supervised: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_http_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_source: Option<ServeArgsSource>,
    pub governed_share_floor: usize,
    pub shrink_dwell: u32,
    pub grow_dwell: u32,
    pub band: usize,
    pub ema_alpha: f64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shares: Vec<ShareConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareConfig {
    pub name: String,
    pub mem_mb: usize,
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
            grow_dwell: 15,
            band: 2,
            ema_alpha: 0.095,
            shares: Vec::new(),
        }
    }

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

    pub fn joined_share<'a>(&self, name: Option<&'a str>) -> Option<&'a str> {
        name.filter(|n| self.shares.iter().any(|s| s.name == *n))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ServerStartHeader {
    pub trace_schema_version: u32,
    pub scheduler_version: String,
    pub charge_rule: ChargeRule,
    pub start_wall_ms: u64,
    pub config: EngineConfig,
}

pub const TRACE_SCHEMA_VERSION: u32 = 1;
