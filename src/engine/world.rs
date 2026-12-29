mod fifo;
mod leases;
mod leave;
mod machine;
pub use leases::{ImplicitSlot, LeasePhase, LeaseState, TakePurpose, TokenSource};
pub use machine::MachineFacts;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::engine::session::DomainFact;
use crate::engine::types::{
    BackfillKind, BlockReason, ConnId, EngineConfig, LeaseId, OpId, OversizeKind, OwnerId,
    PoolReason, PriorityClass, ProcKey, QueueId, RunId, TaskId, UserId, WatcherId,
};
use crate::engine::wire::{LeaveOutcome, MachineSample, RawNested, WantFrame};
use crate::pool::{CapReason, ChargeRule, DecideInput, Grant, ceil50};

pub const REQUEUE_MAX_AGE_MS: u64 = 24 * 3_600_000;

// Constraint: macOS has no CPU PSI, so only this fraction, which must stay below 1.0, triggers CPU
// feedback there.
pub(crate) const FEEDBACK_BUSY_FRACTION: f64 = 0.75;
pub(crate) const FEEDBACK_PSI_CPU_PCT: f64 = 10.0;
pub(crate) const CHARGE_DECAY_WARMUP_MS: u64 = 30_000;
pub(crate) const CHARGE_DECAY_WINDOW_MS: u64 = 30_000;
pub(crate) const CHARGE_DECAY_HEADROOM_NUM: u64 = 5;
pub(crate) const CHARGE_DECAY_HEADROOM_DEN: u64 = 4;
pub(crate) const CHARGE_DECAY_FLOOR_MC: u64 = 250;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Ctl {
    pub nominal: usize,
    pub floor: usize,
    pub baseline: f64,
    pub shrink_dwell: u32,
    pub grow_dwell: u32,
    pub band: usize,
    pub ema_alpha: f64,
    pub recent: VecDeque<f64>,
    pub ambient: f64,
    pub dir: i8,
    pub dwell: u32,
    pub last_reason: PoolReason,
    #[serde(default)]
    queue_growth_streak: u8,
}

impl Ctl {
    pub fn from_config(cfg: &EngineConfig) -> Self {
        Self {
            nominal: cfg.cpus_nominal,
            floor: cfg.governed_share_floor.clamp(1, cfg.cpus_nominal),
            baseline: cfg.baseline,
            shrink_dwell: cfg.shrink_dwell,
            grow_dwell: cfg.grow_dwell,
            band: cfg.band,
            ema_alpha: cfg.ema_alpha,
            recent: VecDeque::from([0.0; 5]),
            ambient: 0.0,
            dir: 0,
            dwell: 0,
            last_reason: PoolReason::Nominal,
            queue_growth_streak: 0,
        }
    }

    pub fn target(&self) -> usize {
        (self.nominal as f64 - self.ambient)
            .round()
            .clamp(self.floor as f64, self.nominal as f64) as usize
    }

    pub fn classify_reason(&self, pool: usize) -> PoolReason {
        let raw = (self.nominal as f64 - self.ambient).round();
        let t = self.target();
        if raw <= self.floor as f64 && self.ambient > 0.0 {
            if t != pool && self.dir == 0 {
                return PoolReason::BandHold;
            }
            return PoolReason::Floor;
        }
        if t == self.nominal {
            if pool < self.nominal && self.dir == 0 {
                return PoolReason::BandHold;
            }
            return PoolReason::Nominal;
        }
        if t != pool && self.dir == 0 {
            return PoolReason::BandHold;
        }
        PoolReason::CompetingShare
    }

    pub fn step(&mut self, competing: f64, pool: usize) -> Option<usize> {
        self.recent.push_back((competing - self.baseline).max(0.0));
        if self.recent.len() > 5 {
            self.recent.pop_front();
        }
        let mut w: Vec<f64> = self.recent.iter().copied().collect();
        w.sort_by(f64::total_cmp);
        self.ambient += self.ema_alpha * (w[w.len() / 2] - self.ambient);
        let t = self.target();
        let dir: i8 = if t < pool && (pool - t >= self.band || t == self.floor) {
            -1
        } else if t > pool && (t - pool > self.band || t == self.nominal) {
            1
        } else {
            0
        };
        if dir != self.dir {
            self.dir = dir;
            self.dwell = 0;
        }
        self.last_reason = self.classify_reason(pool);
        if dir == 0 {
            return None;
        }
        self.dwell += 1;
        let needed = if dir < 0 {
            self.shrink_dwell
        } else {
            self.grow_dwell
        };
        if self.dwell < needed {
            return None;
        }
        self.dwell = 0;
        Some(t)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitSplitMs {
    pub by: BTreeMap<BlockReason, u64>,
    pub since_mono_ms: Option<u64>,
}

impl WaitSplitMs {
    pub fn charge(&mut self, reason: Option<BlockReason>, now_mono_ms: u64) {
        let Some(since) = self.since_mono_ms else {
            self.since_mono_ms = Some(now_mono_ms);
            return;
        };
        let dt = now_mono_ms.saturating_sub(since);
        if dt > 0 {
            *self
                .by
                .entry(reason.unwrap_or(BlockReason::Unknown))
                .or_default() += dt;
            self.since_mono_ms = Some(now_mono_ms);
        }
    }

    pub fn total(&self) -> u64 {
        self.by.values().sum()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GrantContext {
    pub decision: DecideInput,
    pub room_cpus: usize,
    pub room_mc: u64,
    pub mem_floor_cpus: usize,
    pub share: Option<usize>,
    pub cap: usize,
    pub cap_reason: CapReason,
    pub backfill: bool,
    pub backfill_kind: Option<BackfillKind>,
    pub head_reserved_ms: Option<i64>,
    pub pred_ms: Option<u64>,
    pub pred_knee: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskState {
    pub id: TaskId,
    pub conn: ConnId,
    pub seq: u64,
    pub peer: Option<ProcKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<UserId>,
    pub want: WantFrame,
    pub arrival_mono_ms: u64,
    pub arrival_wall_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orig_arrival_ms: Option<u64>,
    pub grant: Option<Grant>,
    #[serde(default)]
    pub cmem_host_mb: usize,
    #[serde(default)]
    pub cmem_vm_mb: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alone_kind: Option<OversizeKind>,
    pub charge_mc: u64,
    pub start_mono_ms: Option<u64>,
    pub grant_ctx: Option<GrantContext>,
    pub pgid: Option<i32>,
    pub leader_start_time: Option<u64>,
    pub done: bool,
    pub cancelled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_sig: Option<String>,
    pub exit_rc: Option<i32>,
    pub peak_mb: Option<u64>,
    pub oom: bool,
    pub final_cpu_ms: Option<u64>,
    pub final_cpu_credited: bool,
    pub last_sampled_cpu_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cpu_mc: Option<u64>,
    #[serde(default, skip_serializing_if = "VecDeque::is_empty")]
    pub recent_cpu_mc: VecDeque<(u64, u64)>,
    pub sampled_rss_mb: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_rss_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_peak_mb: Option<u64>,
    pub peak_mc_observed: Option<u64>,
    pub reported_peak_mc: Option<u64>,
    #[serde(default)]
    pub reported_throttled_usec: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_container_peak_mb: Option<u64>,
    #[serde(default)]
    pub rootful_twin: bool,
    #[serde(default)]
    pub container_left_running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_base_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_peak_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_base_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_peak_mb: Option<u64>,
    #[serde(default)]
    pub daemon_shared_max: usize,
    pub wait: WaitSplitMs,
    pub last_blocked: Option<(BlockReason, String)>,
    pub past_head: Option<QueueId>,
    #[serde(rename = "legacy_children")]
    pub lent_slots_by_lease: BTreeMap<LeaseId, usize>,
    pub local_queue: VecDeque<LeaseId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kill_cgroup: Option<String>,
}

impl TaskState {
    pub fn run_id(&self) -> RunId {
        RunId::for_task(self.user, &self.want.group, self.id)
    }

    pub fn run_alone(&self) -> bool {
        self.alone_kind.is_some()
    }

    pub fn start_wall_ms(&self) -> Option<u64> {
        let st = self.start_mono_ms?;
        Some(
            self.arrival_wall_ms
                .saturating_add(st.saturating_sub(self.arrival_mono_ms)),
        )
    }

    pub fn is_eligible_owner(&self) -> bool {
        self.grant.is_some() && !self.done && !self.cancelled
    }

    pub fn host_reserved_mem_mb(&self) -> usize {
        self.grant
            .map_or(0, |g| g.mem.saturating_add(self.cmem_host_mb))
    }

    pub fn releasable_host_mem_mb(&self) -> usize {
        self.grant.map_or(0, |g| {
            let observed = self.sampled_rss_mb.max(self.peak_mb.unwrap_or(0));
            let client = g.mem.max(usize::try_from(observed).unwrap_or(usize::MAX));
            client.saturating_add(self.cmem_host_mb)
        })
    }

    pub fn lent_slots_total(&self) -> usize {
        self.lent_slots_by_lease.values().sum()
    }

    fn decay_charge_target_mc(
        &mut self,
        now_mono_ms: u64,
        cpu_mc: u64,
        max_mc: u64,
    ) -> Option<u64> {
        if let Some(back) = self.recent_cpu_mc.back_mut()
            && back.0 == now_mono_ms
        {
            back.1 = back.1.max(cpu_mc);
        } else {
            self.recent_cpu_mc.push_back((now_mono_ms, cpu_mc));
        }
        while let Some(&(ts, _)) = self.recent_cpu_mc.front() {
            if now_mono_ms.saturating_sub(ts) >= CHARGE_DECAY_WINDOW_MS {
                self.recent_cpu_mc.pop_front();
            } else {
                break;
            }
        }
        let elapsed = self
            .start_mono_ms
            .map(|start| now_mono_ms.saturating_sub(start))?;
        if elapsed < CHARGE_DECAY_WARMUP_MS {
            return None;
        }
        let rolling_peak = self
            .recent_cpu_mc
            .iter()
            .map(|&(_, mc)| mc)
            .max()
            .unwrap_or(0);
        let with_headroom = rolling_peak
            .saturating_mul(CHARGE_DECAY_HEADROOM_NUM)
            .div_ceil(CHARGE_DECAY_HEADROOM_DEN);
        let lent_floor_mc = (self.lent_slots_total() as u64).saturating_mul(1000);
        let floor_mc = CHARGE_DECAY_FLOOR_MC.max(lent_floor_mc);
        let target = ceil50(with_headroom).max(floor_mc).min(max_mc);
        (target < self.charge_mc).then_some(target)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PendingOp {
    MakeFifo {
        lease: LeaseId,
        tokens: usize,
    },
    PutTokens {
        target: LeaseId,
        source: TokenSource,
        requested: usize,
        is_initial_setup: bool,
    },
    TakeTokens {
        fifo_lease: LeaseId,
        accounting_owner: LeaseId,
        purpose: TakePurpose,
        max: usize,
    },
    RemoveFifo {
        lease: LeaseId,
    },
    Kill {
        target: OwnerId,
        pgid: i32,
        charge_mc: u64,
        mem_mb: usize,
        #[serde(default)]
        releasable_mem_mb: usize,
        #[serde(default)]
        container_mem_mb: usize,
        #[serde(default)]
        run_alone: bool,
    },
    SampleMachine {
        roots: Vec<OwnerId>,
    },
    ProbeContainerVm,
    Leave {
        requester: Option<ConnId>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunState {
    pub id: RunId,
    pub label: String,
    pub class: PriorityClass,
    pub thread: Option<String>,
    pub first_seq: u64,
    #[serde(default)]
    pub first_arrival_ms: u64,
    pub start_wall_ms: u64,
    pub last_wall_ms: u64,
    pub last_seen_mono_ms: u64,
    pub done_count: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ServerLifecycle {
    Running,
    Draining,
    Exited,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorldDelta {
    pub protocol_errors: Vec<(ConnId, String)>,
    pub close_connections: Vec<ConnId>,
    pub status_requests: Vec<ConnId>,
    pub new_watchers: Vec<(WatcherId, ConnId)>,
    pub nested_records: Vec<(u64, Option<UserId>, RawNested)>,
    pub sealed_tasks: Vec<TaskState>,
    pub started_runs: Vec<RunState>,
    pub finished_runs: Vec<RunState>,
    pub pool_resized: Option<(usize, usize)>,
    pub queue_growth: bool,
    pub accepted_sample: bool,
    pub tick_received: bool,
    pub socket_missing: bool,
    pub leave_requests: Vec<(ConnId, bool)>,
    pub leave_busy: bool,
    pub immediate_kills: Vec<(OpId, OwnerId, i32, Option<ProcKey>)>,
    pub immediate_slice_stops: Vec<ProcKey>,
    pub immediate_slice_kills: Vec<(OpId, OwnerId, ConnId)>,
    pub kill_handle_replies: Vec<(ConnId, Result<(), String>)>,
    pub dropped_kill_handles: Vec<ConnId>,
    pub immediate_remove_fifos: Vec<(OpId, LeaseId)>,
    pub immediate_cancel_takers: Vec<LeaseId>,
    pub immediate_puts: Vec<(OpId, LeaseId, usize)>,
    pub immediate_grants: Vec<(ConnId, LeaseId, usize)>,
    pub taken_for_routing: Vec<(LeaseId, TakePurpose, usize)>,
    pub arrived_tasks: Vec<TaskId>,
    pub probe_container_vm: Option<OpId>,
    pub daemon_stats: Vec<(ConnId, u64, usize, Option<u64>)>,
    pub oom_events: Vec<(TaskId, usize, usize, usize)>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorldState {
    pub config: EngineConfig,
    pub lifecycle: ServerLifecycle,
    pub now_mono_ms: u64,
    pub now_wall_ms: u64,
    #[serde(default)]
    pub start_wall_ms: u64,
    pub next_arrival_seq: u64,
    pub next_op_id: u64,
    pub pool_cpus: usize,
    pub debt_mc: u64,
    #[serde(default)]
    pub container_mem_debt_mb: usize,
    #[serde(default)]
    pub host_mem_debt_mb: usize,
    #[serde(default)]
    pub container_vm_probed: bool,
    #[serde(default)]
    pub container_vm_probe_op: Option<OpId>,
    pub ctl: Ctl,
    pub machine: MachineFacts,
    pub tasks: BTreeMap<TaskId, TaskState>,
    pub leases: BTreeMap<LeaseId, LeaseState>,
    // Constraint: serde_json map keys must be strings, and `RunId` is a struct.
    #[serde(with = "runs_as_list")]
    pub runs: BTreeMap<RunId, RunState>,
    pub watchers: BTreeMap<WatcherId, ConnId>,
    pub pending_ops: BTreeMap<OpId, PendingOp>,
    pub last_sample_record_wall_ms: Option<u64>,
    pub last_sample_op: Option<OpId>,
    #[serde(default)]
    pub released_before_sample_mb: usize,
    #[serde(default)]
    pub released_during_sample_mb: usize,
    pub idle_since_mono_ms: Option<u64>,
    pub leave_in_flight: Option<OpId>,
    #[serde(default)]
    pub retire_requested_ms: Option<u64>,
    pub dropped_results: u64,
    pub emitted_server_start: bool,
    #[serde(default)]
    pub explicit_budget_vm_warned: bool,
}

impl WorldState {
    pub fn new(config: EngineConfig, start_wall_ms: u64) -> Self {
        let ctl = Ctl::from_config(&config);
        let pool_cpus = config.cpus_nominal;
        let init_avail = if config.initial_mem_avail_mb > 0 {
            config.initial_mem_avail_mb
        } else {
            config.mem_budget_mb
        };
        let container_vm_probed =
            !config.container_vm_probe_enabled || config.container_vm_mem_mb.is_some();
        let mut machine = MachineFacts::initial(init_avail);
        machine.mem_ceiling_mb = config.mem_ceiling_mb;
        machine.container_vm_mem_mb = config.container_vm_mem_mb;
        Self {
            config,
            lifecycle: ServerLifecycle::Running,
            now_mono_ms: 0,
            now_wall_ms: start_wall_ms,
            start_wall_ms,
            next_arrival_seq: 1,
            next_op_id: 1,
            pool_cpus,
            debt_mc: 0,
            container_mem_debt_mb: 0,
            host_mem_debt_mb: 0,
            container_vm_probed,
            container_vm_probe_op: None,
            ctl,
            machine,
            tasks: BTreeMap::new(),
            leases: BTreeMap::new(),
            runs: BTreeMap::new(),
            watchers: BTreeMap::new(),
            pending_ops: BTreeMap::new(),
            last_sample_record_wall_ms: None,
            last_sample_op: None,
            released_before_sample_mb: 0,
            released_during_sample_mb: 0,
            idle_since_mono_ms: None,
            leave_in_flight: None,
            retire_requested_ms: None,
            dropped_results: 0,
            emitted_server_start: false,
            explicit_budget_vm_warned: false,
        }
    }

    pub fn arrival_ms(&self, arrival_mono_ms: u64, orig_arrival_ms: Option<u64>) -> u64 {
        orig_arrival_ms.unwrap_or(self.start_wall_ms.saturating_add(arrival_mono_ms))
    }

    pub fn alloc_op(&mut self) -> OpId {
        let id = OpId(self.next_op_id);
        self.next_op_id += 1;
        id
    }

    pub fn pool_mc(&self) -> i64 {
        (self.pool_cpus as i64) * 1000
    }

    pub fn reserve_mc(&self) -> i64 {
        (self.config.reserve as i64) * 1000
    }

    fn pending_task_cancellations(&self) -> impl Iterator<Item = (u64, usize, usize, usize)> + '_ {
        self.pending_ops.values().filter_map(|op| match op {
            PendingOp::Kill {
                target: OwnerId::Task(_),
                charge_mc,
                mem_mb,
                releasable_mem_mb,
                container_mem_mb,
                ..
            } => Some((
                *charge_mc,
                *mem_mb,
                (*releasable_mem_mb).max(*mem_mb),
                *container_mem_mb,
            )),
            _ => None,
        })
    }

    pub fn total_root_charge_mc(&self) -> u64 {
        let task_mc: u64 = self
            .tasks
            .values()
            .filter(|t| t.grant.is_some())
            .map(|t| t.charge_mc)
            .sum();
        let lease_mc: u64 = self.leases.values().map(|l| l.root_charge_mc).sum();
        let cancelling_mc: u64 = self
            .pending_task_cancellations()
            .map(|(cpu, _, _, _)| cpu)
            .sum();
        task_mc
            .saturating_add(lease_mc)
            .saturating_add(cancelling_mc)
    }

    pub fn free_mc(&self) -> i64 {
        self.pool_mc() - self.total_root_charge_mc() as i64
    }

    pub fn host_mem_budget_for(&self, container_task_booked: bool) -> usize {
        if self.config.mem_budget_explicit || !container_task_booked {
            return self.config.mem_budget_mb;
        }
        match self.machine.container_vm_mem_mb {
            Some(vm_mb) => {
                let phys_mb = self.config.mem_phys_mb.unwrap_or_else(|| {
                    self.config
                        .mem_budget_mb
                        .saturating_mul(crate::engine::types::DEFAULT_MEM_BUDGET_DEN)
                        .div_ceil(crate::engine::types::DEFAULT_MEM_BUDGET_NUM)
                });
                let cap = self
                    .config
                    .mem_ceiling_mb
                    .map_or(phys_mb, |limit| phys_mb.min(limit));
                crate::engine::types::default_mem_fraction_mb(cap.saturating_sub(vm_mb))
            }
            None => self.config.mem_budget_mb,
        }
    }

    pub fn host_mem_budget_mb(&self) -> usize {
        self.host_mem_budget_for(self.granted_container_mem_count() > 0)
    }

    pub fn books_cmem_on_host(&self) -> bool {
        !self.config.container_vm_probe_enabled && self.machine.container_vm_mem_mb.is_none()
    }

    pub fn cmem_host_at(&self, t: &TaskState, width: usize) -> usize {
        if self.books_cmem_on_host() {
            t.want.container_mem_at(width)
        } else {
            0
        }
    }

    pub fn reserved_mem_mb(&self) -> usize {
        if self.has_run_alone_active() {
            return self.host_mem_budget_mb();
        }
        self.tasks
            .values()
            .map(TaskState::host_reserved_mem_mb)
            .chain(self.pending_task_cancellations().map(|(_, mem, _, _)| mem))
            .chain(self.leases.values().map(LeaseState::reserved_mem_mb))
            .sum()
    }

    pub fn nothing_running(&self) -> bool {
        !self.tasks.values().any(|t| t.grant.is_some())
            && !self.leases.values().any(|l| !l.is_waiting())
            && !self
                .pending_ops
                .values()
                .any(|op| matches!(op, PendingOp::Kill { .. }))
    }

    pub fn has_run_alone_active(&self) -> bool {
        self.tasks
            .values()
            .any(|t| t.grant.is_some() && t.run_alone())
            || self.pending_ops.values().any(|op| {
                matches!(
                    op,
                    PendingOp::Kill {
                        target: OwnerId::Task(_),
                        run_alone: true,
                        ..
                    }
                )
            })
    }

    pub fn active_run_alone_kind(&self) -> Option<OversizeKind> {
        self.tasks.values().find_map(|t| t.grant.and(t.alone_kind))
    }

    pub fn free_mem_mb(&self) -> usize {
        let reserved = self.reserved_mem_mb();
        if self.machine.mem_pressure && reserved > 0 {
            return 0;
        }
        let budget_free = self.host_mem_budget_mb().saturating_sub(reserved);
        budget_free.min(self.machine.mem_avail_mb)
    }

    pub fn releasable_host_mem_mb(&self) -> usize {
        let active: usize = self
            .tasks
            .values()
            .map(TaskState::releasable_host_mem_mb)
            .chain(
                self.pending_task_cancellations()
                    .map(|(_, _, releasable, _)| releasable),
            )
            .sum();
        active
            .saturating_add(self.released_before_sample_mb)
            .saturating_add(self.released_during_sample_mb)
    }

    fn record_released_mem(&mut self, mem_mb: usize) {
        if mem_mb == 0 {
            return;
        }
        if self.last_sample_op.is_some() {
            self.released_during_sample_mb = self.released_during_sample_mb.saturating_add(mem_mb);
        } else {
            self.released_before_sample_mb = self.released_before_sample_mb.saturating_add(mem_mb);
        }
    }

    pub fn max_free_mem_if_drained_mb(&self) -> usize {
        let leases = self.lease_mem_mb();
        self.config.mem_budget_mb.saturating_sub(leases).min(
            self.machine
                .mem_avail_mb
                .saturating_add(self.releasable_host_mem_mb()),
        )
    }

    pub fn container_budget_mb(&self) -> Option<usize> {
        self.machine
            .container_vm_mem_mb
            .map(crate::engine::types::container_budget_from_vm_mb)
    }

    pub fn cmem_vm_at(&self, t: &TaskState, width: usize) -> usize {
        if self.container_budget_mb().is_some() {
            t.want.container_mem_at(width)
        } else {
            0
        }
    }

    pub fn reserved_container_mem_mb(&self) -> usize {
        self.tasks
            .values()
            .map(|t| t.cmem_vm_mb)
            .chain(
                self.pending_task_cancellations()
                    .map(|(_, _, _, cmem)| cmem),
            )
            .sum()
    }

    pub fn granted_container_mem_count(&self) -> usize {
        self.tasks.values().filter(|t| t.cmem_vm_mb > 0).count()
            + self
                .pending_task_cancellations()
                .filter(|&(_, _, _, cmem)| cmem > 0)
                .count()
    }

    fn sync_container_mem_debt(&mut self) {
        self.container_mem_debt_mb = match self.container_budget_mb() {
            Some(budget) if self.granted_container_mem_count() > 1 => {
                self.reserved_container_mem_mb().saturating_sub(budget)
            }
            _ => 0,
        };
    }

    pub(crate) fn sync_host_mem_debt(&mut self) {
        let budget = self.host_mem_budget_mb();
        self.host_mem_debt_mb = self.reserved_mem_mb().saturating_sub(budget);
    }

    pub fn is_idle(&self) -> bool {
        self.tasks.is_empty()
            && self.leases.is_empty()
            && self.pending_task_cancellations().next().is_none()
    }

    pub fn sync_debt_after_involuntary(&mut self) {
        let over_pool = self
            .total_root_charge_mc()
            .saturating_sub(self.pool_mc().max(0) as u64);
        if over_pool > self.debt_mc {
            self.debt_mc = over_pool;
        }
    }

    pub fn repay_debt(&mut self) {
        let over_pool = self
            .total_root_charge_mc()
            .saturating_sub(self.pool_mc().max(0) as u64);
        if self.debt_mc > over_pool {
            self.debt_mc = over_pool;
        }
        match self.container_budget_mb() {
            Some(budget) if self.granted_container_mem_count() > 1 => {
                let over = self.reserved_container_mem_mb().saturating_sub(budget);
                if self.container_mem_debt_mb > over {
                    self.container_mem_debt_mb = over;
                }
            }
            _ => {
                self.container_mem_debt_mb = 0;
            }
        }
        let over_host_mem = self
            .reserved_mem_mb()
            .saturating_sub(self.host_mem_budget_mb());
        if self.host_mem_debt_mb > over_host_mem {
            self.host_mem_debt_mb = over_host_mem;
        }
    }

    pub fn resolve_owner(
        &self,
        user: Option<UserId>,
        ancestors: &[ProcKey],
        pgrp_leader_parent: Option<ProcKey>,
    ) -> Option<OwnerId> {
        let mut candidates: Vec<ProcKey> = ancestors.to_vec();
        if let Some(p) = pgrp_leader_parent
            && !candidates.contains(&p)
        {
            candidates.push(p);
        }
        for key in candidates {
            for t in self.tasks.values() {
                if t.is_eligible_owner() && t.peer == Some(key) && t.user == user {
                    return Some(OwnerId::Task(t.id));
                }
            }
            for l in self.leases.values() {
                if l.is_eligible_owner() && l.peer == Some(key) && l.user == user {
                    return Some(OwnerId::Lease(l.id));
                }
            }
        }
        None
    }

    pub fn committed_tokens_for(&self, lid: LeaseId) -> usize {
        let Some(l) = self.leases.get(&lid) else {
            return 0;
        };
        let mut total = l.held_tokens();
        for op in self.pending_ops.values() {
            match op {
                PendingOp::PutTokens {
                    target, requested, ..
                } if *target == lid => {
                    total += *requested;
                }
                PendingOp::TakeTokens {
                    purpose: TakePurpose::TransferToChild { child },
                    max,
                    ..
                } if *child == lid => {
                    total += *max;
                }
                _ => {}
            }
        }
        total
    }

    pub fn subtree_tokens(&self, root: LeaseId) -> usize {
        let Some(l) = self.leases.get(&root) else {
            return 0;
        };
        (l.root_charge_mc / 1000) as usize
    }

    pub fn root_owner_of(&self, mut id: OwnerId) -> OwnerId {
        let mut depth = 0;
        while depth < 64 {
            match id {
                OwnerId::Task(_) => return id,
                OwnerId::Lease(lid) => match self.leases.get(&lid).and_then(|l| l.owner) {
                    Some(parent) => {
                        id = parent;
                        depth += 1;
                    }
                    None => return id,
                },
            }
        }
        id
    }

    pub fn has_running_unmeasured_task(&self) -> bool {
        self.tasks
            .values()
            .any(|t| t.grant.is_some() && !t.done && t.want.unmeasured)
    }

    pub fn sample_roots(&self) -> Vec<crate::engine::wire::SampleRoot> {
        let mut out = Vec::new();
        for t in self.tasks.values() {
            if t.grant.is_some() {
                out.push(crate::engine::wire::SampleRoot {
                    id: OwnerId::Task(t.id),
                    pgid: t.pgid,
                    root_proc: t.peer,
                });
            }
        }
        for l in self.leases.values() {
            if l.is_active() || l.is_closing() {
                out.push(crate::engine::wire::SampleRoot {
                    id: OwnerId::Lease(l.id),
                    pgid: l.pgid,
                    root_proc: l.peer,
                });
            }
        }
        out
    }

    pub fn apply_fact(&mut self, fact: DomainFact, delta: &mut WorldDelta) {
        match fact {
            DomainFact::ProtocolError { conn, message } => {
                delta.protocol_errors.push((conn, message));
            }
            DomainFact::StatusRequested { conn } => {
                delta.status_requests.push(conn);
            }
            DomainFact::WatcherJoined { watcher, conn } => {
                self.watchers.insert(watcher, conn);
                delta.new_watchers.push((watcher, conn));
            }
            DomainFact::WatcherClosed { watcher, .. } => {
                self.watchers.remove(&watcher);
            }
            DomainFact::NestedReported { user, record } => {
                delta.nested_records.push((self.now_wall_ms, user, record));
            }
            DomainFact::LeaveRequested { conn, retire } => {
                delta.leave_requests.push((conn, retire));
            }
            DomainFact::Signal => {
                self.lifecycle = ServerLifecycle::Exited;
            }
            DomainFact::Tick { socket_missing } => {
                delta.tick_received = true;
                delta.socket_missing = socket_missing;
            }
            DomainFact::TaskArrived {
                task,
                conn,
                peer,
                user,
                want,
            } => {
                let seq = self.next_arrival_seq;
                self.next_arrival_seq += 1;
                let orig_arrival_ms = want
                    .arrived_ms
                    .filter(|&a| {
                        a < self.start_wall_ms
                            && a >= self.start_wall_ms.saturating_sub(REQUEUE_MAX_AGE_MS)
                    })
                    .map(|a| a.min(self.now_wall_ms));
                let arrival_ms = self.arrival_ms(self.now_mono_ms, orig_arrival_ms);
                let run_id = RunId::for_task(user, &want.group, task);
                let mut is_new_run = false;
                let run_entry = self.runs.entry(run_id.clone()).or_insert_with(|| {
                    is_new_run = true;
                    RunState {
                        id: run_id.clone(),
                        label: want.run.clone(),
                        class: want.class,
                        thread: want.thread.clone(),
                        first_seq: seq,
                        first_arrival_ms: arrival_ms,
                        start_wall_ms: self.now_wall_ms,
                        last_wall_ms: self.now_wall_ms,
                        last_seen_mono_ms: self.now_mono_ms,
                        done_count: 0,
                    }
                });
                run_entry.last_seen_mono_ms = self.now_mono_ms;
                run_entry.first_arrival_ms = run_entry.first_arrival_ms.min(arrival_ms);
                if is_new_run {
                    delta.started_runs.push(run_entry.clone());
                }

                let mut wait = WaitSplitMs::default();
                wait.charge(None, self.now_mono_ms);
                let has_cmem = want.has_container_mem();
                self.tasks.insert(
                    task,
                    TaskState {
                        id: task,
                        conn,
                        seq,
                        peer,
                        user,
                        want: *want,
                        arrival_mono_ms: self.now_mono_ms,
                        arrival_wall_ms: self.now_wall_ms,
                        orig_arrival_ms,
                        grant: None,
                        cmem_host_mb: 0,
                        cmem_vm_mb: 0,
                        alone_kind: None,
                        charge_mc: 0,
                        start_mono_ms: None,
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
                        wait,
                        last_blocked: None,
                        past_head: None,
                        lent_slots_by_lease: BTreeMap::new(),
                        local_queue: VecDeque::new(),
                        kill_cgroup: None,
                    },
                );
                if has_cmem && !self.container_vm_probed && self.container_vm_probe_op.is_none() {
                    let op = self.alloc_op();
                    self.container_vm_probe_op = Some(op);
                    self.pending_ops.insert(op, PendingOp::ProbeContainerVm);
                    delta.probe_container_vm = Some(op);
                }
                delta.arrived_tasks.push(task);
            }
            DomainFact::TaskPgid {
                task,
                pgid,
                leader_start_time,
            } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.pgid = Some(pgid);
                    t.leader_start_time = leader_start_time;
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::KillHandle {
                conn,
                task,
                slice,
                cgroup,
                refused,
            } => {
                let t = task.and_then(|task| self.tasks.get_mut(&task)).filter(|t| {
                    t.conn == conn && t.grant.is_some() && !t.done && t.kill_cgroup.is_none()
                });
                let reply = match (t, cgroup, refused) {
                    (Some(t), Some(dir), _) => {
                        t.kill_cgroup = Some(dir);
                        Ok(())
                    }
                    (_, Some(_), _) => {
                        delta.dropped_kill_handles.push(conn);
                        Err(format!("{slice}: not a running task's first"))
                    }
                    (_, None, why) => Err(format!(
                        "{slice}: {}",
                        why.unwrap_or_else(|| "no descriptor".into())
                    )),
                };
                delta.kill_handle_replies.push((conn, reply));
            }
            DomainFact::TaskDone { task } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.done = true;
                    if t.want.unmeasured
                        && let Some(peak_mb) = t.daemon_peak_mb
                    {
                        delta.daemon_stats.push((
                            t.conn,
                            peak_mb,
                            t.daemon_shared_max.max(1),
                            t.daemon_anon_peak_mb,
                        ));
                    }
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::TaskCpu { task, ms } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.final_cpu_ms = Some(ms);
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::TaskPeakMc { task, mc } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.reported_peak_mc = Some(mc);
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::TaskThrottledUsec { task, us } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.reported_throttled_usec = Some(us);
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::TaskContainerPeakMb { task, mb } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.reported_container_peak_mb = Some(mb);
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::TaskRootfulTwin { task } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.rootful_twin = true;
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::TaskContainerLeftRunning { task } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.container_left_running = true;
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::TaskStopped { task, sig } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.stopped_sig = Some(sig);
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::TaskExit { task, rc, peak_mb } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.exit_rc = Some(rc);
                    t.peak_mb = Some(peak_mb);
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::TaskOom {
                task,
                grant_mb,
                cap_mb,
                peak_mb,
            } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.oom = true;
                    t.peak_mb = Some(t.peak_mb.unwrap_or(0).max(peak_mb as u64));
                    delta.oom_events.push((task, grant_mb, cap_mb, peak_mb));
                } else {
                    self.dropped_results += 1;
                }
            }
            DomainFact::TaskClosed { task, .. } => {
                self.close_task(task, delta);
            }
            DomainFact::LeaseArrived {
                lease,
                conn,
                user,
                obs,
            } => {
                let seq = self.next_arrival_seq;
                self.next_arrival_seq += 1;
                let owner = self.resolve_owner(user, &obs.ancestors, obs.pgrp_leader_parent);
                let (now_mono_ms, now_wall_ms) = (self.now_mono_ms, self.now_wall_ms);
                let l = LeaseState::arrived(
                    lease,
                    conn,
                    seq,
                    user,
                    owner,
                    &obs,
                    now_mono_ms,
                    now_wall_ms,
                );
                self.leases.insert(lease, l);
                if let Some(owner_id) = owner {
                    match owner_id {
                        OwnerId::Lease(plid) => {
                            if let Some(pl) = self.leases.get_mut(&plid) {
                                pl.local_queue.push_back(lease);
                            }
                        }
                        OwnerId::Task(ptid) => {
                            if let Some(pt) = self.tasks.get_mut(&ptid) {
                                pt.local_queue.push_back(lease);
                            }
                        }
                    }
                }
            }
            DomainFact::LeasePgid {
                lease,
                pgid,
                leader_start_time,
            } => {
                let mut should_kill = None;
                if let Some(l) = self.leases.get_mut(&lease) {
                    l.pgid = Some(pgid);
                    l.leader_start_time = leader_start_time;
                    if l.cancelled {
                        let leader = leader_start_time.map(|st| ProcKey {
                            pid: pgid,
                            start_time: st,
                        });
                        should_kill = Some((pgid, leader));
                    }
                } else {
                    self.dropped_results += 1;
                }
                if let Some((pgid, leader)) = should_kill {
                    let op = self.alloc_op();
                    self.pending_ops.insert(
                        op,
                        PendingOp::Kill {
                            target: OwnerId::Lease(lease),
                            pgid,
                            charge_mc: 0,
                            mem_mb: 0,
                            releasable_mem_mb: 0,
                            container_mem_mb: 0,
                            run_alone: false,
                        },
                    );
                    if let Some(l) = self.leases.get_mut(&lease)
                        && let LeasePhase::Closing(ref mut cs) = l.phase
                    {
                        cs.awaiting_kill = Some(op);
                    }
                    delta
                        .immediate_kills
                        .push((op, OwnerId::Lease(lease), pgid, leader));
                }
            }
            DomainFact::LeaseDone { lease } => {
                if let Some(l) = self.leases.get_mut(&lease) {
                    l.done = true;
                } else {
                    self.dropped_results += 1;
                    return;
                }
                self.begin_close_lease(lease, false, delta);
            }
            DomainFact::LeaseClosed { lease, .. } => {
                let Some(l) = self.leases.get_mut(&lease) else {
                    self.dropped_results += 1;
                    return;
                };
                l.eof = true;
                let was_clean = l.done;
                if let LeasePhase::Closing(ref mut cs) = l.phase {
                    cs.awaiting_eof = false;
                    self.try_finalize_closing_lease(lease, delta);
                } else {
                    self.begin_close_lease(lease, !was_clean, delta);
                }
            }
            DomainFact::MachineSampled { op, sample } => {
                self.apply_sample(op, *sample, delta);
            }
            DomainFact::ContainerVmProbed { op, vm_mem_mb } => {
                if !matches!(self.pending_ops.get(&op), Some(PendingOp::ProbeContainerVm)) {
                    self.dropped_results += 1;
                    return;
                }
                self.pending_ops.remove(&op);
                if self.container_vm_probe_op == Some(op) {
                    self.container_vm_probe_op = None;
                }
                self.container_vm_probed = true;
                let prev_host_budget = self.host_mem_budget_mb();
                let prev_container_budget = self.container_budget_mb();
                self.machine.container_vm_mem_mb = vm_mem_mb;
                if self.container_budget_mb() != prev_container_budget {
                    self.sync_container_mem_debt();
                }
                if self.host_mem_budget_mb() != prev_host_budget {
                    self.sync_host_mem_debt();
                }
            }
            DomainFact::FifoMade { op, lease } => {
                self.apply_fifo_made(op, lease, delta);
            }
            DomainFact::TokensPut { op, lease, n } => {
                self.apply_tokens_put(op, lease, n, delta);
            }
            DomainFact::TokensTaken { op, lease, n } => {
                self.apply_tokens_taken(op, lease, n, delta);
            }
            DomainFact::FifoRemoved { op, lease } => {
                self.apply_fifo_removed(op, lease, delta);
            }
            DomainFact::KillDone { op, target, .. } => {
                let released_mem_mb = match self.pending_ops.get(&op) {
                    Some(PendingOp::Kill {
                        target: expected,
                        mem_mb,
                        releasable_mem_mb,
                        ..
                    }) if *expected == target => (*releasable_mem_mb).max(*mem_mb),
                    _ => {
                        self.dropped_results += 1;
                        return;
                    }
                };
                self.pending_ops.remove(&op);
                if matches!(target, OwnerId::Task(_)) {
                    self.record_released_mem(released_mem_mb);
                }
                if let OwnerId::Lease(lid) = target {
                    if let Some(l) = self.leases.get_mut(&lid)
                        && let LeasePhase::Closing(ref mut cs) = l.phase
                        && cs.awaiting_kill == Some(op)
                    {
                        cs.awaiting_kill = None;
                    }
                    self.try_finalize_closing_lease(lid, delta);
                }
                self.repay_debt();
            }
            DomainFact::LeaveResult { op, outcome } => self.apply_leave_result(op, outcome, delta),
            DomainFact::OpFailed { op, error } => {
                self.apply_op_failed(op, &error, delta);
            }
        }
    }

    fn apply_sample(&mut self, op: OpId, sample: MachineSample, delta: &mut WorldDelta) {
        if self.pending_ops.remove(&op).is_none() {
            self.dropped_results += 1;
            return;
        }
        if self.last_sample_op == Some(op) {
            self.last_sample_op = None;
        }
        let dt_ms = sample.dt_ms.max(1);
        let mut ours_mc = sample.ours_mc;

        let mut usage_by_task: BTreeMap<TaskId, (u64, u64, Option<u64>, bool)> = BTreeMap::new();
        for u in &sample.per_root {
            if let OwnerId::Task(tid) = u.id {
                usage_by_task.insert(
                    tid,
                    (
                        u.cpu_ms,
                        u.rss_kb,
                        u.slice_nonreclaimable_kb,
                        u.overlaps_surviving_root,
                    ),
                );
            }
        }
        let mut unmeasured_credit_mc: u64 = 0;
        let mut slice_nonreclaimable_kb_sum = sample.slice_mem_supported.then_some(0u64);
        for (tid, t) in &self.tasks {
            if t.grant.is_some() {
                let kb = usage_by_task.get(tid).and_then(|&(_, _, nr_kb, _)| nr_kb);
                slice_nonreclaimable_kb_sum = slice_nonreclaimable_kb_sum
                    .zip(kb)
                    .map(|(sum, kb)| sum.saturating_add(kb));
            }
        }
        self.machine.mem_ours_nonreclaimable_mb = slice_nonreclaimable_kb_sum.map(|kb| kb >> 10);
        let now = self.now_mono_ms;
        let mut charge_decayed = false;
        for (&tid, t) in self.tasks.iter_mut() {
            let sampled = usage_by_task.get(&tid).copied();
            let (interval_ms, rss_kb, slice_nonreclaimable_kb, overlaps) =
                sampled.unwrap_or((0, 0, None, false));
            let mut task_ours_mc = 0u64;
            if t.grant.is_some() {
                if rss_kb > 0 {
                    t.sampled_rss_mb = t.sampled_rss_mb.max(rss_kb / 1024);
                }
                let cpu_mc = interval_ms.saturating_mul(1000) / dt_ms;
                task_ours_mc = cpu_mc;
                t.peak_mc_observed = Some(t.peak_mc_observed.unwrap_or(0).max(cpu_mc));
                if sampled.is_some() {
                    t.last_cpu_mc = Some(cpu_mc);
                    t.current_rss_mb = Some(rss_kb / 1024);
                    if let Some(kb) = slice_nonreclaimable_kb {
                        let mb = kb >> 10;
                        t.slice_nonreclaimable_mb = Some(mb);
                        t.slice_nonreclaimable_peak_mb =
                            Some(t.slice_nonreclaimable_peak_mb.map_or(mb, |p| p.max(mb)));
                    } else {
                        t.slice_nonreclaimable_mb = None;
                    }
                }
                if self.config.charge_rule == ChargeRule::V1Peak
                    && let Some(g) = t.grant
                {
                    let max_mc = (g.cpus as u64).saturating_mul(1000);
                    let needed = max_mc.min(ceil50(cpu_mc));
                    if needed > t.charge_mc {
                        t.charge_mc = needed;
                    }
                    if sampled.is_some()
                        && !t.done
                        && !t.want.unmeasured
                        && let Some(decayed) = t.decay_charge_target_mc(now, cpu_mc, max_mc)
                    {
                        t.charge_mc = decayed;
                        charge_decayed = true;
                    }
                }
            }
            if let Some(final_ms) = t.final_cpu_ms
                && !t.final_cpu_credited
            {
                t.final_cpu_credited = true;
                if !overlaps {
                    let accounted = t.last_sampled_cpu_ms.saturating_add(interval_ms);
                    let uncounted_ms = final_ms.saturating_sub(accounted);
                    let tail_mc = uncounted_ms.saturating_mul(1000) / dt_ms;
                    ours_mc = ours_mc.saturating_add(tail_mc).min(sample.busy_mc);
                    task_ours_mc = task_ours_mc.saturating_add(tail_mc);
                }
            }
            if t.grant.is_some() && !t.done && t.want.unmeasured {
                unmeasured_credit_mc =
                    unmeasured_credit_mc.saturating_add(t.charge_mc.saturating_sub(task_ours_mc));
            }
            t.last_sampled_cpu_ms = t.last_sampled_cpu_ms.saturating_add(interval_ms);
        }

        let busy = sample.busy_mc as f64 / 1000.0;
        let ours = ours_mc as f64 / 1000.0;
        let yielding = sample.yielding_mc as f64 / 1000.0;
        let unmeasured_credit = unmeasured_credit_mc as f64 / 1000.0;
        let outside = (busy - ours).max(0.0);
        let competing = (busy - ours - yielding - unmeasured_credit).max(0.0);
        let non_yielding_busy = (busy - yielding).max(0.0);
        let busy_saturated =
            non_yielding_busy >= (self.config.cpus_nominal as f64) * FEEDBACK_BUSY_FRACTION;
        let psi_saturated = sample
            .psi_cpu_pct
            .is_some_and(|p| p >= FEEDBACK_PSI_CPU_PCT);
        let effective_competing = if busy_saturated || psi_saturated {
            competing
        } else {
            0.0
        };

        self.machine.busy_cores = busy;
        self.machine.peak_busy_cores = Some(
            self.machine
                .peak_busy_cores
                .map_or(busy, |peak| peak.max(busy)),
        );
        self.machine.ours_cores = ours;
        self.machine.yielding_cores = yielding;
        self.machine.unmeasured_credit_cores = unmeasured_credit;
        self.machine.outside_ema += self.ctl.ema_alpha
            * ((outside - self.ctl.baseline).max(0.0) - self.machine.outside_ema);
        let prev_host_budget = self.host_mem_budget_mb();
        let prev_container_budget = self.container_budget_mb();
        self.machine.mem_avail_mb = sample.mem_avail_mb;
        self.released_before_sample_mb = self.released_during_sample_mb;
        self.released_during_sample_mb = 0;
        self.machine.mem_ceiling_mb = sample.mem_ceiling_mb;
        if self.container_vm_probed {
            self.machine.container_vm_mem_mb = sample.container_vm_mem_mb;
            if self.container_budget_mb() != prev_container_budget {
                self.sync_container_mem_debt();
            }
            if self.host_mem_budget_mb() != prev_host_budget {
                self.sync_host_mem_debt();
            }
        }
        self.machine.mem_pressure = sample.mem_pressure;
        self.machine.daemon_mem_mb = sample.daemon_mem_mb;
        self.machine.daemon_anon_mb = sample.daemon_anon_mb;
        if sample.daemon_mem_mb.is_some() || sample.daemon_anon_mb.is_some() {
            let active_unmeasured = self
                .tasks
                .values()
                .filter(|t| t.grant.is_some() && !t.done && t.want.unmeasured)
                .count();
            if active_unmeasured > 0 {
                for t in self.tasks.values_mut() {
                    if t.grant.is_some() && !t.done && t.want.unmeasured {
                        if let Some(cur_mb) = sample.daemon_mem_mb {
                            let base = *t.daemon_base_mb.get_or_insert(cur_mb);
                            let delta_mb = cur_mb.saturating_sub(base);
                            t.daemon_peak_mb =
                                Some(t.daemon_peak_mb.map_or(delta_mb, |p| p.max(delta_mb)));
                        }
                        if let Some(cur_anon_mb) = sample.daemon_anon_mb {
                            let base = *t.daemon_anon_base_mb.get_or_insert(cur_anon_mb);
                            let delta_mb = cur_anon_mb.saturating_sub(base);
                            t.daemon_anon_peak_mb =
                                Some(t.daemon_anon_peak_mb.map_or(delta_mb, |p| p.max(delta_mb)));
                        }
                        t.daemon_shared_max = t.daemon_shared_max.max(active_unmeasured);
                    }
                }
            }
        }
        self.machine.apply_passive_telemetry(&sample);
        self.machine.pressure_label = sample.pressure_label;

        let mut maybe_resize = self.ctl.step(effective_competing, self.pool_cpus);
        if self.config.feedback && self.config.queue_aware_growth {
            let pool = self.pool_cpus;
            let target = self.ctl.target();
            let eligible = maybe_resize.is_none()
                && (1..=self.ctl.band).contains(&target.saturating_sub(pool))
                && effective_competing + (pool + 1) as f64 <= self.config.cpus_nominal as f64
                && !self.machine.mem_pressure
                && super::schedule::a_task_fits_with_another_pool_core(self);
            if eligible {
                self.ctl.queue_growth_streak += 1;
                if self.ctl.queue_growth_streak == 10 {
                    maybe_resize = Some(pool + 1);
                    delta.queue_growth = true;
                    self.ctl.dwell = 0;
                    self.ctl.queue_growth_streak = 0;
                }
            } else {
                self.ctl.queue_growth_streak = 0;
            }
        }
        self.machine.competing_ema = self.ctl.ambient;
        if self.config.feedback
            && let Some(new_pool) = maybe_resize
            && new_pool != self.pool_cpus
        {
            let old = self.pool_cpus;
            self.pool_cpus = new_pool;
            delta.pool_resized = Some((old, new_pool));
        }
        self.sync_debt_after_involuntary();
        if charge_decayed {
            self.repay_debt();
        }
        delta.accepted_sample = true;

        let live_runs: BTreeSet<RunId> = self.tasks.values().map(TaskState::run_id).collect();
        let alive_by_run: BTreeMap<RunId, bool> = sample.run_liveness.into_iter().collect();
        self.runs.retain(|rid, r| {
            if live_runs.contains(rid) {
                return true;
            }
            let owner_gone = alive_by_run.get(rid).copied().is_some_and(|alive| !alive);
            let idle_10m = self.now_mono_ms.saturating_sub(r.last_seen_mono_ms) >= 600_000;
            if owner_gone || idle_10m {
                delta.finished_runs.push(r.clone());
                return false;
            }
            true
        });
    }

    fn close_task(&mut self, task: TaskId, delta: &mut WorldDelta) {
        let Some(mut t) = self.tasks.remove(&task) else {
            self.dropped_results += 1;
            return;
        };
        for other in self.tasks.values_mut() {
            if other.past_head == Some(QueueId::Task(task)) {
                other.past_head = None;
            }
        }
        let mut pending_cancel = t.kill_cgroup.is_some().then(|| {
            let op = self.alloc_op();
            delta
                .immediate_slice_kills
                .push((op, OwnerId::Task(task), t.conn));
            (op, t.pgid.unwrap_or(0))
        });
        let unclean = t.grant.is_some() && !t.done && !t.cancelled;
        if unclean {
            t.cancelled = true;
            if pending_cancel.is_none()
                && let Some(pgid) = t.pgid
            {
                let leader = t.leader_start_time.map(|st| ProcKey {
                    pid: pgid,
                    start_time: st,
                });
                let op = self.alloc_op();
                pending_cancel = Some((op, pgid));
                delta
                    .immediate_kills
                    .push((op, OwnerId::Task(task), pgid, leader));
            }
            if t.want.enforce.as_deref() != Some("watchdog")
                && let Some(peer) = t.peer
                && peer.pid > 0
                && !self
                    .tasks
                    .values()
                    .any(|other| other.peer.is_some_and(|p| p.pid == peer.pid))
            {
                delta.immediate_slice_stops.push(peer);
            }
        }
        let sliced = t.kill_cgroup.is_some();
        let mut remaining_task_charge = t.charge_mc;
        for (&clid, &borrowed) in &t.lent_slots_by_lease {
            let transfer_mc = if sliced {
                0
            } else {
                ((borrowed as u64) * 1000).min(remaining_task_charge)
            };
            remaining_task_charge = remaining_task_charge.saturating_sub(transfer_mc);
            if let Some(cl) = self.leases.get_mut(&clid) {
                cl.owner = None;
                cl.root_charge_mc = cl.root_charge_mc.saturating_add(transfer_mc);
                if let LeasePhase::Closing(ref mut cs) = cl.phase {
                    for (src, _) in &mut cs.teardown_tokens {
                        if *src == TokenSource::BorrowedFrom(OwnerId::Task(task)) {
                            *src = TokenSource::PoolRoot(clid);
                        }
                    }
                }
            }
            for op in self.pending_ops.values_mut() {
                if let PendingOp::PutTokens { target, source, .. } = op
                    && *target == clid
                    && *source == TokenSource::BorrowedFrom(OwnerId::Task(task))
                {
                    *source = TokenSource::PoolRoot(clid);
                }
            }
            if t.cancelled {
                self.begin_close_lease(clid, true, delta);
            }
        }
        if let Some((op, pgid)) = pending_cancel {
            self.pending_ops.insert(
                op,
                PendingOp::Kill {
                    target: OwnerId::Task(task),
                    pgid,
                    charge_mc: remaining_task_charge,
                    mem_mb: t.host_reserved_mem_mb(),
                    releasable_mem_mb: t.releasable_host_mem_mb(),
                    container_mem_mb: t.cmem_vm_mb,
                    run_alone: t.run_alone(),
                },
            );
        } else {
            self.record_released_mem(t.releasable_host_mem_mb());
        }
        for clid in t.local_queue.drain(..) {
            if let Some(cl) = self.leases.get_mut(&clid) {
                cl.owner = None;
            }
        }
        let remaining_closing: Vec<LeaseId> = self
            .leases
            .iter()
            .filter_map(|(&clid, cl)| {
                (cl.owner == Some(OwnerId::Task(task)) && cl.is_closing()).then_some(clid)
            })
            .collect();
        for clid in remaining_closing {
            if let Some(cl) = self.leases.get_mut(&clid) {
                cl.owner = None;
                if let LeasePhase::Closing(ref mut cs) = cl.phase {
                    for (src, _) in &mut cs.teardown_tokens {
                        if *src == TokenSource::BorrowedFrom(OwnerId::Task(task)) {
                            *src = TokenSource::PoolRoot(clid);
                        }
                    }
                }
            }
            for op in self.pending_ops.values_mut() {
                if let PendingOp::PutTokens { target, source, .. } = op
                    && *target == clid
                    && *source == TokenSource::BorrowedFrom(OwnerId::Task(task))
                {
                    *source = TokenSource::PoolRoot(clid);
                }
            }
            if t.cancelled {
                self.begin_close_lease(clid, true, delta);
            }
        }

        let run_id = t.run_id();
        if let Some(r) = self.runs.get_mut(&run_id) {
            r.done_count += usize::from(t.grant.is_some());
            r.last_wall_ms = self.now_wall_ms;
            r.last_seen_mono_ms = self.now_mono_ms;
        }
        if t.grant.is_none() {
            let reason = t.last_blocked.as_ref().map(|b| b.0);
            t.wait.charge(reason, self.now_mono_ms);
        }
        self.repay_debt();
        delta.sealed_tasks.push(t);
    }

    fn apply_op_failed(&mut self, op: OpId, error: &str, delta: &mut WorldDelta) {
        let Some(pending) = self.pending_ops.remove(&op) else {
            self.dropped_results += 1;
            return;
        };
        match pending {
            PendingOp::MakeFifo { lease, .. } => {
                let already_closing = matches!(
                    self.leases.get(&lease).map(|l| &l.phase),
                    Some(LeasePhase::Closing(_))
                );
                if !already_closing && let Some(l) = self.leases.get(&lease) {
                    delta
                        .protocol_errors
                        .push((l.conn, format!("jobserver unavailable: {error}")));
                    delta.close_connections.push(l.conn);
                    self.begin_close_lease(lease, false, delta);
                }
                if let Some(l) = self.leases.get_mut(&lease)
                    && let LeasePhase::Closing(ref mut cs) = l.phase
                    && cs.awaiting_make_fifo == Some(op)
                {
                    cs.awaiting_make_fifo = None;
                }
                self.try_finalize_closing_lease(lease, delta);
            }
            PendingOp::PutTokens {
                target,
                source,
                requested,
                is_initial_setup,
            } => {
                self.pending_ops.insert(
                    op,
                    PendingOp::PutTokens {
                        target,
                        source,
                        requested,
                        is_initial_setup,
                    },
                );
                self.apply_tokens_put(op, target, 0, delta);
            }
            PendingOp::TakeTokens { fifo_lease, .. } => {
                if let Some(l) = self.leases.get_mut(&fifo_lease)
                    && l.taker_armed == Some(op)
                {
                    l.taker_armed = None;
                }
            }
            PendingOp::RemoveFifo { lease, .. } => {
                if let Some(l) = self.leases.get_mut(&lease)
                    && let LeasePhase::Closing(ref mut cs) = l.phase
                    && cs.awaiting_remove_fifo == Some(op)
                {
                    cs.awaiting_remove_fifo = None;
                }
                self.try_finalize_closing_lease(lease, delta);
            }
            PendingOp::Kill {
                target,
                mem_mb,
                releasable_mem_mb,
                ..
            } => {
                if matches!(target, OwnerId::Task(_)) {
                    self.record_released_mem(releasable_mem_mb.max(mem_mb));
                }
                if let OwnerId::Lease(lid) = target {
                    if let Some(l) = self.leases.get_mut(&lid)
                        && let LeasePhase::Closing(ref mut cs) = l.phase
                        && cs.awaiting_kill == Some(op)
                    {
                        cs.awaiting_kill = None;
                    }
                    self.try_finalize_closing_lease(lid, delta);
                }
                self.repay_debt();
            }
            PendingOp::SampleMachine { .. } => {
                if self.last_sample_op == Some(op) {
                    self.last_sample_op = None;
                }
                self.released_before_sample_mb = self
                    .released_before_sample_mb
                    .saturating_add(self.released_during_sample_mb);
                self.released_during_sample_mb = 0;
            }
            PendingOp::ProbeContainerVm => {
                if self.container_vm_probe_op == Some(op) {
                    self.container_vm_probe_op = None;
                }
                self.container_vm_probed = true;
            }
            PendingOp::Leave { .. } => {
                if self.leave_in_flight == Some(op) {
                    self.leave_in_flight = None;
                }
                self.idle_since_mono_ms = None;
            }
        }
    }

    pub fn check_invariants(&self) -> Result<(), String> {
        let charged = self.total_root_charge_mc();
        let funded = (self.pool_mc() + self.reserve_mc()).max(0) as u64;
        if charged > funded.saturating_add(self.debt_mc) {
            return Err(format!(
                "charge {charged} exceeds funded capacity {funded} plus debt {}",
                self.debt_mc
            ));
        }
        let host_budget = self.host_mem_budget_mb();
        if self.reserved_mem_mb() > host_budget.saturating_add(self.host_mem_debt_mb) {
            return Err("granted memory exceeds the configured budget".into());
        }
        let running_tasks = self.tasks.values().filter(|t| t.grant.is_some()).count();
        let running_alone_tasks = self
            .tasks
            .values()
            .filter(|t| t.grant.is_some() && t.run_alone())
            .count();
        let killing_alone_tasks = self
            .pending_ops
            .values()
            .filter(|op| {
                matches!(
                    op,
                    PendingOp::Kill {
                        target: OwnerId::Task(_),
                        run_alone: true,
                        ..
                    }
                )
            })
            .count();
        if running_alone_tasks > 0 {
            let live_root_leases = self
                .leases
                .values()
                .filter(|l| l.owner.is_none() && !l.is_waiting())
                .count();
            let pending_task_kills = self.pending_task_cancellations().count();
            if running_tasks != 1 || live_root_leases > 0 || pending_task_kills > 0 {
                return Err(format!(
                    "run-alone invariant violated: running_tasks={running_tasks}, live_root_leases={live_root_leases}, pending_task_kills={pending_task_kills}"
                ));
            }
        }
        if killing_alone_tasks > 0 {
            let non_closing_root_leases = self
                .leases
                .values()
                .filter(|l| l.owner.is_none() && !l.is_waiting() && !l.is_closing())
                .count();
            if running_tasks > 0 || non_closing_root_leases > 0 {
                return Err(format!(
                    "run-alone kill invariant violated: running_tasks={running_tasks}, non_closing_root_leases={non_closing_root_leases}"
                ));
            }
        }
        if !self.container_vm_probed && self.machine.container_vm_mem_mb.is_some() {
            return Err("container VM memory set before initial probe completed".into());
        }
        if let Some(container_budget) = self.container_budget_mb() {
            let container_reserved = self.reserved_container_mem_mb();
            let allowed = container_budget.saturating_add(self.container_mem_debt_mb);
            if container_reserved > allowed && self.granted_container_mem_count() > 1 {
                return Err("granted container memory exceeds the configured budget".into());
            }
        }
        for (&tid, t) in &self.tasks {
            if let Some(g) = t.grant {
                let lent_mc = ((t.lent_slots_total() as u64).saturating_mul(1000))
                    .min((g.cpus as u64).saturating_mul(1000));
                if t.charge_mc < lent_mc {
                    return Err(format!(
                        "task {tid:?} charge {} is below lent legacy commitment {lent_mc}",
                        t.charge_mc
                    ));
                }
                let policy = match self.config.sched {
                    crate::engine::types::SchedMode::Fifo => crate::pool::PolicyBounds::Fifo,
                    crate::engine::types::SchedMode::Easy
                    | crate::engine::types::SchedMode::Group => {
                        crate::pool::PolicyBounds::EasyOrGroup
                    }
                };
                let credit = if t.want.class == PriorityClass::Interactive {
                    self.config.reserve
                } else {
                    0
                };
                let mem_cpus = crate::pool::mem_sizing_cpus(
                    &t.want.want,
                    policy,
                    self.config.cpus_nominal,
                    credit,
                    g.cpus,
                );
                let expected_cmem = t.want.container_mem_at(mem_cpus);
                if t.cmem_host_mb > 0 && t.cmem_vm_mb > 0 {
                    return Err(format!(
                        "task {tid:?} double-booked container memory on both host ({}) and VM ({})",
                        t.cmem_host_mb, t.cmem_vm_mb
                    ));
                }
                if t.cmem_host_mb > expected_cmem {
                    return Err(format!(
                        "task {tid:?} host container booking {} exceeds declared {}",
                        t.cmem_host_mb, expected_cmem
                    ));
                }
                if t.cmem_vm_mb != 0 && t.cmem_vm_mb != expected_cmem {
                    return Err(format!(
                        "task {tid:?} VM container booking {} disagrees with declared {}",
                        t.cmem_vm_mb, expected_cmem
                    ));
                }
            } else if t.cmem_host_mb > 0 || t.cmem_vm_mb > 0 {
                return Err(format!("ungranted task {tid:?} holds container memory"));
            }
        }
        for (&lid, l) in &self.leases {
            if let Some(owner) = l.owner {
                match owner {
                    OwnerId::Task(tid) => {
                        if !self.tasks.contains_key(&tid) {
                            return Err(format!(
                                "lease {lid:?} stranded under missing task {tid:?}"
                            ));
                        }
                    }
                    OwnerId::Lease(plid) => {
                        let Some(pl) = self.leases.get(&plid) else {
                            return Err(format!(
                                "lease {lid:?} stranded under missing lease {plid:?}"
                            ));
                        };
                        if pl.is_closing() {
                            return Err(format!("lease {lid:?} owned by closing lease {plid:?}"));
                        }
                    }
                }
            }
            let mut cur = l.owner;
            let mut hops = 0usize;
            while let Some(OwnerId::Lease(p)) = cur {
                if p == lid || hops > self.leases.len() {
                    return Err(format!("ownership cycle involving lease {lid:?}"));
                }
                hops += 1;
                cur = self.leases.get(&p).and_then(|pl| pl.owner);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

mod runs_as_list {
    use super::{BTreeMap, RunId, RunState};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        runs: &BTreeMap<RunId, RunState>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        s.collect_seq(runs.values())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<BTreeMap<RunId, RunState>, D::Error> {
        Ok(Vec::<RunState>::deserialize(d)?
            .into_iter()
            .map(|r| (r.id.clone(), r))
            .collect())
    }
}
