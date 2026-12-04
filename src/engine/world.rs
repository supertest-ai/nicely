//! Layer 2 — World Model (carried facts).
//! The ONLY mutable domain state carried across steps. Holds tasks, leases, the token-ownership
//! tree, pending async operations (`OpId`), `Ctl`, latest machine facts, `wait_by`, `past_head`,
//! and grant contexts. Never stores derived scheduling decisions (`head`, `reservation`, `spares`).
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::engine::session::DomainFact;
use crate::engine::types::{
    BackfillKind, BlockReason, ConnId, EngineConfig, LeaseId, OpId, OwnerId, PoolReason,
    PriorityClass, ProcKey, QueueId, RunId, TaskId, WatcherId,
};
use crate::engine::wire::{LeaveOutcome, MachineSample, RawNested, WantFrame};
use crate::pool::{CapReason, ChargeRule, Grant, ceil50};

/// Pool-size feedback controller fed one competing-load sample per accepted interval.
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
        }
    }

    pub fn target(&self) -> usize {
        (self.nominal as f64 - self.ambient)
            .round()
            .clamp(self.floor as f64, self.nominal as f64) as usize
    }

    /// Classifies why the controller wants its target relative to `pool` (#45-14).
    pub fn classify_reason(&self, pool: usize) -> PoolReason {
        let raw = (self.nominal as f64 - self.ambient).round();
        let t = self.target();
        // A binding floor says `floor` even when the floor equals nominal (e.g. 1 CPU, 1 competing).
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

    /// Feeds one competing-load measurement and returns a new pool size once dwell completes.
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

/// Pure monotonic-ms wait-time accounting per blocking reason.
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

/// Immutable admission decision snapshot persisted at grant commit time for `#45` records.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GrantContext {
    pub pool_at_grant: usize,
    pub free_at_grant: i64,
    pub free_mc_at_grant: i64,
    pub behind: usize,
    pub room_cpus: usize,
    pub room_mc: u64,
    pub mem_room_mb: usize,
    pub mem_budget_mb: usize,
    pub mem_floor_cpus: usize,
    pub share: Option<usize>,
    pub cap: usize,
    pub cap_reason: CapReason,
    pub backfill: bool,
    pub backfill_kind: Option<BackfillKind>,
    pub head_reserved_ms: Option<i64>,
    pub hist_peak_mc: Option<u64>,
    pub initial_charge_mc: u64,
    pub charge_rule: ChargeRule,
    pub pred_ms: Option<u64>,
    pub pred_knee: Option<usize>,
    pub clamped: bool,
}

/// Carried state for a task connection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskState {
    pub id: TaskId,
    pub conn: ConnId,
    pub seq: u64,
    pub peer: Option<ProcKey>,
    pub want: WantFrame,
    pub arrival_mono_ms: u64,
    pub arrival_wall_ms: u64,
    pub grant: Option<Grant>,
    pub charge_mc: u64,
    pub start_mono_ms: Option<u64>,
    pub grant_ctx: Option<GrantContext>,
    pub pgid: Option<i32>,
    pub leader_start_time: Option<u64>,
    pub done: bool,
    pub cancelled: bool,
    pub exit_rc: Option<i32>,
    pub peak_mb: Option<u64>,
    pub oom: bool,
    pub final_cpu_ms: Option<u64>,
    pub final_cpu_credited: bool,
    pub last_sampled_cpu_ms: u64,
    pub sampled_rss_mb: u64,
    pub peak_mc_observed: Option<u64>,
    pub reported_peak_mc: Option<u64>,
    pub wait: WaitSplitMs,
    pub last_blocked: Option<(BlockReason, String)>,
    pub last_wait_sent_mono_ms: Option<u64>,
    /// Historical fact: admitted as a spare-using backfill while this queue entry was head.
    pub past_head: Option<QueueId>,
    /// Legacy v0.4.1 nested leases currently borrowing slots from this task's width.
    pub legacy_children: BTreeMap<LeaseId, usize>,
    /// Owner-local FIFO queue for legacy nested leases waiting when task width is fully lent.
    pub local_queue: VecDeque<LeaseId>,
}

impl TaskState {
    /// Anchored wall timestamp for start (`arrival_ms <= start_ms` even across NTP steps).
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

    pub fn legacy_lent_total(&self) -> usize {
        self.legacy_children.values().sum()
    }
}

/// Implicit (non-FIFO) token slot of an active lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImplicitSlot {
    SelfHeld,
    LentTo(LeaseId),
}

/// Lifecycle phase of a lease connection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LeasePhase {
    Waiting,
    /// `MakeFifo` is in flight; capacity is already committed.
    Opening {
        op: OpId,
        target_tokens: usize,
    },
    /// `MakeFifo` succeeded; initial `PutTokens` is in flight before `Send(GRANT)`.
    SetupPut {
        op: OpId,
        path: String,
        target_tokens: usize,
    },
    /// `GRANT` has been sent; lease is live.
    Active {
        path: String,
    },
    /// Closing: waiting on any required terminal ops before releasing charge.
    Closing(ClosingState),
}

/// Exact settlement tracker for the 6 terminal charge-release rules in ADR 0001 §3.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosingState {
    pub fifo_path: Option<String>,
    pub awaiting_make_fifo: Option<OpId>,
    pub awaiting_puts: BTreeSet<OpId>,
    pub awaiting_remove_fifo: Option<OpId>,
    pub awaiting_kill: Option<OpId>,
    pub awaiting_eof: bool,
    /// Tokens from late/closing puts settled into this FIFO's teardown ledger, returned once on
    /// `FifoRemoved`.
    pub teardown_tokens: Vec<(TokenSource, usize)>,
    /// True while this closing child still holds its owner's implicit slot (or explicit-funded
    /// implicit slot / task slot) until teardown settles (`FifoRemoved` + `KillDone`).
    pub holds_own_implicit: bool,
}

impl ClosingState {
    pub fn is_settled(&self) -> bool {
        self.awaiting_make_fifo.is_none()
            && self.awaiting_puts.is_empty()
            && self.awaiting_remove_fifo.is_none()
            && self.awaiting_kill.is_none()
            && !self.awaiting_eof
    }
}

/// Backing source for an in-flight `PutTokens` operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TokenSource {
    /// Backed by a live owner's grant (reparented if intermediate owner closes; rebased to
    /// `PoolRoot` if root promotes target).
    BorrowedFrom(OwnerId),
    /// Backed by a root lease's own pool charge (or pool capacity directly).
    PoolRoot(LeaseId),
}

/// Purpose of an in-flight `TakeTokens` operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TakePurpose {
    ReclaimToPool,
    TransferToChild { child: LeaseId },
    FundChildImplicit { child: LeaseId },
}

/// Carried state for a lease connection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LeaseState {
    pub id: LeaseId,
    pub conn: ConnId,
    pub seq: u64,
    pub want: usize,
    pub class: PriorityClass,
    pub arrival_mono_ms: u64,
    pub arrival_wall_ms: u64,
    pub peer: Option<ProcKey>,
    pub pgid: Option<i32>,
    pub leader_start_time: Option<u64>,
    pub phase: LeasePhase,
    /// `None` = root lease charged directly to the pool; `Some(owner)` = nested child lease.
    pub owner: Option<OwnerId>,
    pub implicit: ImplicitSlot,
    /// Explicit tokens confirmed delivered into this lease's FIFO via `TokensPut` and not yet
    /// removed via `TokensTaken`.
    pub issued_explicit: usize,
    /// Delivered explicit tokens currently held in child leases' FIFOs.
    pub lent_bytes: BTreeMap<LeaseId, usize>,
    /// Children whose implicit slot was funded by a real byte taken from this lease's FIFO.
    pub lent_implicit_from_explicit: BTreeSet<LeaseId>,
    /// Stable owner-local FIFO queue for nested requests waiting on this lease.
    pub local_queue: VecDeque<LeaseId>,
    /// Pool charge (millicores) committed to this lease as a root (0 while borrowed from an owner).
    pub root_charge_mc: u64,
    /// Tokens currently held in transit (`PendingPut` / `TakeTokens` routing) attributed to this
    /// lease's subtree.
    pub in_transit_tokens: usize,
    /// Number of tokens borrowed from a task owner (legacy v0.4.1 client inside a task).
    pub borrowed_from_task: usize,
    pub done: bool,
    pub cancelled: bool,
    pub eof: bool,
    pub grant_sent: bool,
    pub taker_armed: Option<OpId>,
    /// Last sampled occupancy hint (never ledger truth).
    pub fifo_free_hint: usize,
}

impl LeaseState {
    pub fn is_active(&self) -> bool {
        matches!(self.phase, LeasePhase::Active { .. })
    }

    pub fn is_closing(&self) -> bool {
        matches!(self.phase, LeasePhase::Closing(_))
    }

    pub fn is_waiting(&self) -> bool {
        matches!(self.phase, LeasePhase::Waiting)
    }

    pub fn is_eligible_owner(&self) -> bool {
        self.is_active() && !self.done && !self.cancelled
    }

    /// Total tokens physically held by this lease itself (1 implicit + delivered explicit bytes).
    pub fn held_tokens(&self) -> usize {
        if self.is_waiting() || self.is_closing() {
            0
        } else {
            1 + self.issued_explicit
        }
    }
}

/// Asynchronous stateful operation tracked by `OpId`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PendingOp {
    MakeFifo {
        lease: LeaseId,
        tokens: usize,
    },
    PutTokens {
        /// Physical FIFO endpoint being written to.
        fifo_lease: LeaseId,
        /// Logical target lease (equal to `fifo_lease`).
        target: LeaseId,
        /// Live accounting destination / source (reparented on splice, rebased on root promotion).
        source: TokenSource,
        requested: usize,
        is_initial_setup: bool,
    },
    TakeTokens {
        /// Physical FIFO endpoint being read from.
        fifo_lease: LeaseId,
        /// Live accounting destination for returned/routed bytes.
        accounting_owner: LeaseId,
        purpose: TakePurpose,
        max: usize,
    },
    RemoveFifo {
        lease: LeaseId,
        path: String,
    },
    Kill {
        target: OwnerId,
        pgid: i32,
    },
    SampleMachine {
        roots: Vec<OwnerId>,
    },
    Leave {
        requester: Option<ConnId>,
    },
}

/// Carried state for a run (group of tasks sharing a `group` key).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunState {
    pub id: RunId,
    pub label: String,
    pub class: PriorityClass,
    pub thread: Option<String>,
    pub first_seq: u64,
    pub start_wall_ms: u64,
    pub last_wall_ms: u64,
    pub last_seen_mono_ms: u64,
    pub done_count: usize,
    pub finished: bool,
}

/// Latest smoothed/observed machine telemetry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachineFacts {
    pub busy_cores: f64,
    pub ours_cores: f64,
    pub yielding_cores: f64,
    pub outside_ema: f64,
    pub competing_ema: f64,
    pub mem_avail_mb: usize,
    pub mem_pressure: bool,
    pub pressure_label: String,
    pub load1: f64,
    pub psi_cpu_pct: Option<f64>,
    pub has_sample: bool,
}

impl MachineFacts {
    pub fn initial(mem_budget_mb: usize) -> Self {
        Self {
            busy_cores: 0.0,
            ours_cores: 0.0,
            yielding_cores: 0.0,
            outside_ema: 0.0,
            competing_ema: 0.0,
            mem_avail_mb: mem_budget_mb,
            mem_pressure: false,
            pressure_label: "normal".into(),
            load1: 0.0,
            psi_cpu_pct: None,
            has_sample: false,
        }
    }
}

/// Server lifecycle state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ServerLifecycle {
    Running,
    /// Socket restore failed after `Leave` or signal received: finish connected work and exit.
    Draining,
    Exited,
}

/// Immediate actions/observations generated while folding Layer 1 facts into Layer 2.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorldDelta {
    pub protocol_errors: Vec<(ConnId, String)>,
    pub close_connections: Vec<ConnId>,
    pub status_requests: Vec<ConnId>,
    pub new_watchers: Vec<(WatcherId, ConnId)>,
    pub nested_records: Vec<(u64, RawNested)>,
    pub sealed_tasks: Vec<TaskState>,
    pub started_runs: Vec<RunState>,
    pub finished_runs: Vec<RunState>,
    pub pool_resized: Option<(usize, usize)>,
    pub accepted_sample: bool,
    pub tick_received: bool,
    pub leave_requests: Vec<Option<ConnId>>,
    pub immediate_kills: Vec<(OpId, OwnerId, i32, Option<ProcKey>)>,
    pub immediate_remove_fifos: Vec<(OpId, LeaseId, String)>,
    pub immediate_cancel_takers: Vec<LeaseId>,
    pub immediate_puts: Vec<(OpId, LeaseId, usize)>,
    pub immediate_grants: Vec<(ConnId, LeaseId, usize, String)>,
    pub taken_for_routing: Vec<(LeaseId, TakePurpose, usize)>,
    pub arrived_tasks: Vec<TaskId>,
    pub oom_events: Vec<(TaskId, usize, usize, usize)>,
    pub debug_events: Vec<String>,
}

/// Layer 2 — the complete carried world model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorldState {
    pub config: EngineConfig,
    pub lifecycle: ServerLifecycle,
    pub now_mono_ms: u64,
    pub now_wall_ms: u64,
    pub next_arrival_seq: u64,
    pub next_op_id: u64,
    /// Current governed pool in CPUs (`pool_mc() == pool_cpus * 1000`).
    pub pool_cpus: usize,
    /// Involuntary millicore debt (from pool shrinks, burst ratchets, or legacy task-borrow
    /// upgrades). Excluded from spendable capacity and repaid first.
    pub debt_mc: u64,
    pub ctl: Ctl,
    pub machine: MachineFacts,
    pub tasks: BTreeMap<TaskId, TaskState>,
    pub leases: BTreeMap<LeaseId, LeaseState>,
    pub runs: BTreeMap<RunId, RunState>,
    pub watchers: BTreeMap<WatcherId, ConnId>,
    pub pending_ops: BTreeMap<OpId, PendingOp>,
    pub last_sample_record_wall_ms: Option<u64>,
    pub last_sample_op: Option<OpId>,
    pub idle_since_mono_ms: Option<u64>,
    pub leave_in_flight: Option<OpId>,
    pub dropped_results: u64,
    pub emitted_server_start: bool,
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
        let machine = MachineFacts::initial(init_avail);
        Self {
            config,
            lifecycle: ServerLifecycle::Running,
            now_mono_ms: 0,
            now_wall_ms: start_wall_ms,
            next_arrival_seq: 1,
            next_op_id: 1,
            pool_cpus,
            debt_mc: 0,
            ctl,
            machine,
            tasks: BTreeMap::new(),
            leases: BTreeMap::new(),
            runs: BTreeMap::new(),
            watchers: BTreeMap::new(),
            pending_ops: BTreeMap::new(),
            last_sample_record_wall_ms: None,
            last_sample_op: None,
            idle_since_mono_ms: None,
            leave_in_flight: None,
            dropped_results: 0,
            emitted_server_start: false,
        }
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

    /// Total committed root charge across all running tasks and root/closing leases (millicores).
    pub fn total_root_charge_mc(&self) -> u64 {
        let task_mc: u64 = self
            .tasks
            .values()
            .filter(|t| t.grant.is_some())
            .map(|t| t.charge_mc)
            .sum();
        let lease_mc: u64 = self.leases.values().map(|l| l.root_charge_mc).sum();
        task_mc.saturating_add(lease_mc)
    }

    /// Signed free millicores in the pool (`pool_mc - total_root_charge_mc`).
    /// Negative when reserve credit or involuntary debt is outstanding.
    pub fn free_mc(&self) -> i64 {
        self.pool_mc() - self.total_root_charge_mc() as i64
    }

    /// Total memory currently reserved by running tasks (MB).
    pub fn reserved_mem_mb(&self) -> usize {
        self.tasks
            .values()
            .filter_map(|t| t.grant.map(|g| g.mem))
            .sum()
    }

    /// Free memory available for new grants (MB), respecting memory backstop and OS available RAM.
    /// Under memory pressure, no new memory is granted while another task holds memory; a lone
    /// task can still make progress.
    pub fn free_mem_mb(&self) -> usize {
        let reserved = self.reserved_mem_mb();
        if self.machine.mem_pressure && reserved > 0 {
            return 0;
        }
        let budget_free = self.config.mem_budget_mb.saturating_sub(reserved);
        budget_free.min(self.machine.mem_avail_mb)
    }

    /// True if nothing is granted, waiting, opening, or closing.
    pub fn is_idle(&self) -> bool {
        self.tasks.is_empty() && self.leases.is_empty()
    }

    /// Recomputes `debt_mc` after involuntary events (pool shrink, burst ratchet, legacy upgrade):
    /// debt is any excess of total root charge over `pool_mc + reserve_mc` (or explicit shrink
    /// shortfall above `pool_mc` when no interactive credit covers it).
    pub fn sync_debt_after_involuntary(&mut self) {
        let over_pool = self
            .total_root_charge_mc()
            .saturating_sub(self.pool_mc().max(0) as u64);
        if over_pool > self.debt_mc {
            self.debt_mc = over_pool;
        }
    }

    /// Repays debt as capacity returns, keeping `debt_mc <= max(0, total_root_charge - pool_mc)`.
    pub fn repay_debt(&mut self) {
        let over_pool = self
            .total_root_charge_mc()
            .saturating_sub(self.pool_mc().max(0) as u64);
        if self.debt_mc > over_pool {
            self.debt_mc = over_pool;
        }
    }

    /// Resolves the nearest eligible active owner (`!done` & active grant) for a `REQ` observation
    /// by matching `ProcKey` against `ancestors` (nearest first, including PID 1) or
    /// `pgrp_leader_parent`.
    pub fn resolve_owner(
        &self,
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
            // Check active tasks whose peer ProcKey matches.
            for t in self.tasks.values() {
                if t.is_eligible_owner() && t.peer == Some(key) {
                    return Some(OwnerId::Task(t.id));
                }
            }
            // Check active leases whose peer ProcKey matches.
            for l in self.leases.values() {
                if l.is_eligible_owner() && l.peer == Some(key) {
                    return Some(OwnerId::Lease(l.id));
                }
            }
        }
        None
    }

    /// Total tokens already delivered to `lid` plus any in-flight `PutTokens` or
    /// `TakeTokens { purpose: TransferToChild }` already committed to `lid`.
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

    /// Total tokens held by a root lease's entire ownership subtree (root + all descendants +
    /// in-transit).
    pub fn subtree_tokens(&self, root: LeaseId) -> usize {
        let Some(l) = self.leases.get(&root) else {
            return 0;
        };
        (l.root_charge_mc / 1000) as usize
    }

    /// Finds the root `OwnerId` at the top of `id`'s ownership chain.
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

    /// Returns all currently active roots for `Effect::SampleMachine`.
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

    /// Folds one Layer 1 `DomainFact` into `WorldState` (passive observation).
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
            DomainFact::NestedReported { record } => {
                delta.nested_records.push((self.now_wall_ms, record));
            }
            DomainFact::ShutdownIfIdleRequested { conn } => {
                delta.leave_requests.push(Some(conn));
            }
            DomainFact::Signal(_sig) => {
                self.lifecycle = ServerLifecycle::Draining;
                // Cancel all running tasks and leases on shutdown signal.
                let task_ids: Vec<TaskId> = self.tasks.keys().copied().collect();
                for tid in task_ids {
                    self.cancel_task(tid, delta);
                }
                let root_leases: Vec<LeaseId> = self
                    .leases
                    .values()
                    .filter(|l| l.owner.is_none() && !l.is_closing())
                    .map(|l| l.id)
                    .collect();
                for lid in root_leases {
                    self.begin_close_lease(lid, true, delta);
                }
            }
            DomainFact::Tick => {
                delta.tick_received = true;
            }
            DomainFact::TaskArrived {
                task,
                conn,
                peer,
                want,
            } => {
                let seq = self.next_arrival_seq;
                self.next_arrival_seq += 1;
                let run_id = RunId(if want.group.is_empty() {
                    format!("task-{}", task.0)
                } else {
                    want.group.clone()
                });
                let mut is_new_run = false;
                let run_entry = self.runs.entry(run_id.clone()).or_insert_with(|| {
                    is_new_run = true;
                    RunState {
                        id: run_id.clone(),
                        label: want.run.clone(),
                        class: want.class,
                        thread: want.thread.clone(),
                        first_seq: seq,
                        start_wall_ms: self.now_wall_ms,
                        last_wall_ms: self.now_wall_ms,
                        last_seen_mono_ms: self.now_mono_ms,
                        done_count: 0,
                        finished: false,
                    }
                });
                run_entry.last_seen_mono_ms = self.now_mono_ms;
                run_entry.finished = false;
                if is_new_run {
                    delta.started_runs.push(run_entry.clone());
                }

                let mut wait = WaitSplitMs::default();
                wait.charge(None, self.now_mono_ms);
                self.tasks.insert(
                    task,
                    TaskState {
                        id: task,
                        conn,
                        seq,
                        peer,
                        want: *want,
                        arrival_mono_ms: self.now_mono_ms,
                        arrival_wall_ms: self.now_wall_ms,
                        grant: None,
                        charge_mc: 0,
                        start_mono_ms: None,
                        grant_ctx: None,
                        pgid: None,
                        leader_start_time: None,
                        done: false,
                        cancelled: false,
                        exit_rc: None,
                        peak_mb: None,
                        oom: false,
                        final_cpu_ms: None,
                        final_cpu_credited: false,
                        last_sampled_cpu_ms: 0,
                        sampled_rss_mb: 0,
                        peak_mc_observed: None,
                        reported_peak_mc: None,
                        wait,
                        last_blocked: None,
                        last_wait_sent_mono_ms: None,
                        past_head: None,
                        legacy_children: BTreeMap::new(),
                        local_queue: VecDeque::new(),
                    },
                );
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
            DomainFact::TaskDone { task } => {
                // DONE immediately revokes owner eligibility while keeping capacity until EOF
                // so late CPU / PEAK_MC / EXIT / OOM frames arrive before sealing.
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.done = true;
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
            DomainFact::LeaseArrived { lease, conn, obs } => {
                let seq = self.next_arrival_seq;
                self.next_arrival_seq += 1;
                let owner = self.resolve_owner(&obs.ancestors, obs.pgrp_leader_parent);
                self.leases.insert(
                    lease,
                    LeaseState {
                        id: lease,
                        conn,
                        seq,
                        want: obs.want,
                        class: obs.class,
                        arrival_mono_ms: self.now_mono_ms,
                        arrival_wall_ms: self.now_wall_ms,
                        peer: obs.peer,
                        pgid: None,
                        leader_start_time: None,
                        phase: LeasePhase::Waiting,
                        owner,
                        implicit: ImplicitSlot::SelfHeld,
                        issued_explicit: 0,
                        lent_bytes: BTreeMap::new(),
                        lent_implicit_from_explicit: BTreeSet::new(),
                        local_queue: VecDeque::new(),
                        root_charge_mc: 0,
                        in_transit_tokens: 0,
                        borrowed_from_task: 0,
                        done: false,
                        cancelled: false,
                        eof: false,
                        grant_sent: false,
                        taker_armed: None,
                        fifo_free_hint: 0,
                    },
                );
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
                    // Rule 6: if PGID arrives late after parent/server cancellation, emit Kill
                    // immediately and await KillDone.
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
                    // Disconnect without prior DONE = cancelled (stop its pgid if registered).
                    self.begin_close_lease(lease, !was_clean, delta);
                }
            }
            DomainFact::MachineSampled { op, sample } => {
                self.apply_sample(op, *sample, delta);
            }
            DomainFact::FifoMade { op, lease, path } => {
                self.apply_fifo_made(op, lease, path, delta);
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
                if self.pending_ops.remove(&op).is_none() {
                    self.dropped_results += 1;
                    return;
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
            }
            DomainFact::LeaveResult { op, outcome } => {
                if self.pending_ops.remove(&op).is_none() {
                    self.dropped_results += 1;
                    return;
                }
                if self.leave_in_flight == Some(op) {
                    self.leave_in_flight = None;
                }
                match outcome {
                    LeaveOutcome::Left => {
                        self.lifecycle = ServerLifecycle::Exited;
                    }
                    LeaveOutcome::Busy => {
                        self.idle_since_mono_ms = None;
                    }
                    LeaveOutcome::RestoreFailed { .. } => {
                        self.lifecycle = ServerLifecycle::Draining;
                    }
                }
            }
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

        // Fold per-root usage into live tasks and compute burst ratchet + unambiguous final CPU
        // tail credit (ADR §5: never double-count if task overlaps another surviving governed root).
        let mut usage_by_task: BTreeMap<TaskId, (u64, u64, bool)> = BTreeMap::new();
        for u in &sample.per_root {
            if let OwnerId::Task(tid) = u.id {
                usage_by_task.insert(tid, (u.cpu_ms, u.rss_kb, u.overlaps_surviving_root));
            }
        }
        for (&tid, t) in self.tasks.iter_mut() {
            let (interval_ms, rss_kb, overlaps) =
                usage_by_task.get(&tid).copied().unwrap_or((0, 0, false));
            if t.grant.is_some() {
                if rss_kb > 0 {
                    t.sampled_rss_mb = t.sampled_rss_mb.max(rss_kb / 1024);
                }
                let cpu_mc = interval_ms.saturating_mul(1000) / dt_ms;
                t.peak_mc_observed = Some(t.peak_mc_observed.unwrap_or(0).max(cpu_mc));
                // Live burst ratchet under V1Peak: raise charge_mc up to width * 1000.
                if self.config.charge_rule == ChargeRule::V1Peak
                    && let Some(g) = t.grant
                {
                    let max_mc = (g.cpus as u64).saturating_mul(1000);
                    let needed = max_mc.min(ceil50(cpu_mc));
                    if needed > t.charge_mc {
                        t.charge_mc = needed;
                    }
                }
            }
            // Final CPU tail credit if final_cpu_ms arrived before this Sampled and is unambiguous.
            if let Some(final_ms) = t.final_cpu_ms
                && !t.final_cpu_credited
            {
                t.final_cpu_credited = true;
                if !overlaps {
                    let accounted = t.last_sampled_cpu_ms.saturating_add(interval_ms);
                    let uncounted_ms = final_ms.saturating_sub(accounted);
                    let tail_mc = uncounted_ms.saturating_mul(1000) / dt_ms;
                    ours_mc = ours_mc.saturating_add(tail_mc).min(sample.busy_mc);
                }
            }
            t.last_sampled_cpu_ms = t.last_sampled_cpu_ms.saturating_add(interval_ms);
        }

        // Update FIFO occupancy hints (hint only, never ledger truth).
        for &(lid, free_hint) in &sample.fifo_free_hint {
            if let Some(l) = self.leases.get_mut(&lid) {
                l.fifo_free_hint = free_hint;
            }
        }

        // Update machine facts and competing load.
        let busy = sample.busy_mc as f64 / 1000.0;
        let ours = ours_mc as f64 / 1000.0;
        let yielding = sample.yielding_mc as f64 / 1000.0;
        let outside = (busy - ours).max(0.0);
        let competing = (busy - ours - yielding).max(0.0);

        self.machine.busy_cores = busy;
        self.machine.ours_cores = ours;
        self.machine.yielding_cores = yielding;
        self.machine.outside_ema += self.ctl.ema_alpha
            * ((outside - self.ctl.baseline).max(0.0) - self.machine.outside_ema);
        self.machine.mem_avail_mb = sample.mem_avail_mb;
        self.machine.mem_pressure = sample.mem_pressure;
        self.machine.pressure_label = sample.pressure_label;
        self.machine.load1 = sample.load1;
        self.machine.psi_cpu_pct = sample.psi_cpu_pct;
        self.machine.has_sample = true;

        // Always update controller telemetry even when feedback resizing is disabled (#45-14).
        let maybe_resize = self.ctl.step(competing, self.pool_cpus);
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
        delta.accepted_sample = true;

        // Check run liveness for deterministic `run_finish`.
        let live_runs: BTreeSet<RunId> = self
            .tasks
            .values()
            .map(|t| {
                RunId(if t.want.group.is_empty() {
                    format!("task-{}", t.id.0)
                } else {
                    t.want.group.clone()
                })
            })
            .collect();
        let gone_map: BTreeMap<RunId, bool> = sample.run_liveness.into_iter().collect();
        for (rid, r) in self.runs.iter_mut() {
            if r.finished || live_runs.contains(rid) {
                continue;
            }
            let owner_gone = gone_map.get(rid).copied().is_some_and(|alive| !alive);
            let idle_10m = self.now_mono_ms.saturating_sub(r.last_seen_mono_ms) >= 600_000;
            if owner_gone || idle_10m {
                r.finished = true;
                delta.finished_runs.push(r.clone());
            }
        }
    }

    fn cancel_task(&mut self, task: TaskId, delta: &mut WorldDelta) {
        let (kill_info, children) = {
            let Some(t) = self.tasks.get_mut(&task) else {
                return;
            };
            t.cancelled = true;
            let kill_info = t.pgid.map(|pgid| {
                let leader = t.leader_start_time.map(|st| ProcKey {
                    pid: pgid,
                    start_time: st,
                });
                (pgid, leader)
            });
            let children: Vec<LeaseId> = t.legacy_children.keys().copied().collect();
            (kill_info, children)
        };
        if let Some((pgid, leader)) = kill_info {
            let op = self.alloc_op();
            self.pending_ops.insert(
                op,
                PendingOp::Kill {
                    target: OwnerId::Task(task),
                    pgid,
                },
            );
            delta
                .immediate_kills
                .push((op, OwnerId::Task(task), pgid, leader));
        }
        for clid in children {
            self.begin_close_lease(clid, true, delta);
        }
    }

    fn close_task(&mut self, task: TaskId, delta: &mut WorldDelta) {
        let Some(mut t) = self.tasks.remove(&task) else {
            self.dropped_results += 1;
            return;
        };
        // Clear `past_head` on any running task that referenced this departed queue entry.
        for other in self.tasks.values_mut() {
            if other.past_head == Some(QueueId::Task(task)) {
                other.past_head = None;
            }
        }
        // If task was running and disconnected without DONE, cancel its pgid.
        let unclean = t.grant.is_some() && !t.done && !t.cancelled;
        if unclean {
            t.cancelled = true;
            if let Some(pgid) = t.pgid {
                let leader = t.leader_start_time.map(|st| ProcKey {
                    pid: pgid,
                    start_time: st,
                });
                let op = self.alloc_op();
                self.pending_ops.insert(
                    op,
                    PendingOp::Kill {
                        target: OwnerId::Task(task),
                        pgid,
                    },
                );
                delta
                    .immediate_kills
                    .push((op, OwnerId::Task(task), pgid, leader));
            }
        }
        // Promote any surviving legacy child leases to root leases, transferring the task's
        // already-backed integer charge (exact conservation: sum_after <= sum_before!).
        let mut remaining_task_charge = t.charge_mc;
        for (&clid, &borrowed) in &t.legacy_children {
            let transfer_mc = ((borrowed as u64) * 1000).min(remaining_task_charge);
            remaining_task_charge = remaining_task_charge.saturating_sub(transfer_mc);
            if let Some(cl) = self.leases.get_mut(&clid) {
                cl.owner = None;
                cl.borrowed_from_task = 0;
                cl.root_charge_mc = cl.root_charge_mc.saturating_add(transfer_mc);
                if let LeasePhase::Closing(ref mut cs) = cl.phase {
                    for (src, _) in &mut cs.teardown_tokens {
                        if *src == TokenSource::BorrowedFrom(OwnerId::Task(task)) {
                            *src = TokenSource::PoolRoot(clid);
                        }
                    }
                }
            }
            // Rebase any PendingPut sourced from this task to PoolRoot(clid).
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
        // Release any local-queued waiters to become top-level waiting leases.
        for clid in t.local_queue.drain(..) {
            if let Some(cl) = self.leases.get_mut(&clid) {
                cl.owner = None;
            }
        }

        // Update run stats and seal task record.
        let run_id = RunId(if t.want.group.is_empty() {
            format!("task-{}", t.id.0)
        } else {
            t.want.group.clone()
        });
        if let Some(r) = self.runs.get_mut(&run_id) {
            r.done_count += 1;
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

    /// Initiates closing a lease following ADR §3's mutually exclusive splicing, root promotion,
    /// recursive cancellation, and 6 terminal charge-release rules.
    pub fn begin_close_lease(&mut self, lease: LeaseId, cancelled: bool, delta: &mut WorldDelta) {
        let Some(l) = self.leases.get(&lease) else {
            return;
        };
        if l.is_closing() {
            if cancelled && !l.cancelled {
                self.propagate_cancel_to_closing(lease, delta);
            }
            return;
        }

        // Clear any `past_head` pointing at this lease.
        for other in self.tasks.values_mut() {
            if other.past_head == Some(QueueId::Lease(lease)) {
                other.past_head = None;
            }
        }

        // Snapshot fields we need before mutating.
        let old_phase = l.phase.clone();
        let owner = l.owner;
        let implicit = l.implicit;
        let issued_explicit = l.issued_explicit;
        let lent_bytes = l.lent_bytes.clone();
        let lent_implicit_from_explicit = l.lent_implicit_from_explicit.clone();
        let local_queue: Vec<LeaseId> = l.local_queue.iter().copied().collect();
        let pgid = l.pgid;
        let leader_start = l.leader_start_time;
        let eof = l.eof;
        let taker_armed = l.taker_armed;
        let root_charge_mc = l.root_charge_mc;
        let borrowed_from_task = l.borrowed_from_task;

        // Cancel any armed taker on this lease.
        if taker_armed.is_some() {
            delta.immediate_cancel_takers.push(lease);
        }

        // Case 1: Never granted with no in-flight MakeFifo -> remove immediately.
        if matches!(old_phase, LeasePhase::Waiting) {
            if let Some(owner_id) = owner {
                match owner_id {
                    OwnerId::Lease(plid) => {
                        if let Some(pl) = self.leases.get_mut(&plid) {
                            pl.local_queue.retain(|&id| id != lease);
                        }
                    }
                    OwnerId::Task(ptid) => {
                        if let Some(pt) = self.tasks.get_mut(&ptid) {
                            pt.local_queue.retain(|&id| id != lease);
                        }
                    }
                }
            }
            self.leases.remove(&lease);
            self.repay_debt();
            return;
        }

        // Determine surviving direct children of `lease`.
        let mut all_children: BTreeSet<LeaseId> = BTreeSet::new();
        if let ImplicitSlot::LentTo(g) = implicit {
            all_children.insert(g);
        }
        all_children.extend(lent_implicit_from_explicit.iter().copied());
        all_children.extend(lent_bytes.keys().copied());

        // Handle ownership tree transition (splicing vs. root promotion vs. deferring implicit
        // slot release until teardown settles).
        let mut holds_own_implicit = false;
        match owner {
            Some(OwnerId::Lease(parent_id)) => {
                let parent_held_implicit = self
                    .leases
                    .get(&parent_id)
                    .is_some_and(|p| p.implicit == ImplicitSlot::LentTo(lease));
                let parent_funded_explicit = self
                    .leases
                    .get(&parent_id)
                    .is_some_and(|p| p.lent_implicit_from_explicit.contains(&lease));

                // Mutually exclusive implicit-slot transition preserving `lease`'s exact backing.
                match implicit {
                    ImplicitSlot::SelfHeld => {
                        // Keep `parent_id`'s implicit (or explicit-funded implicit) slot held until
                        // this closing lease's teardown (`KillDone` + `FifoRemoved`) settles so no
                        // waiting sibling can start before cancellation/teardown completes!
                        holds_own_implicit = parent_held_implicit || parent_funded_explicit;
                    }
                    ImplicitSlot::LentTo(g) => {
                        // Splice G into P using C's exact backing (never freeing P.implicit!).
                        if let Some(p) = self.leases.get_mut(&parent_id) {
                            if parent_held_implicit {
                                p.implicit = ImplicitSlot::LentTo(g);
                            } else if parent_funded_explicit {
                                p.lent_implicit_from_explicit.remove(&lease);
                                p.lent_implicit_from_explicit.insert(g);
                            }
                        }
                        if let Some(gl) = self.leases.get_mut(&g) {
                            gl.owner = Some(OwnerId::Lease(parent_id));
                        }
                    }
                }

                // Reparent ALL surviving direct children (including G if G also held explicit bytes,
                // and any closing child still holding an implicit slot or teardown tokens).
                for &ch in &all_children {
                    if let Some(cl) = self.leases.get_mut(&ch) {
                        cl.owner = Some(OwnerId::Lease(parent_id));
                        if let LeasePhase::Closing(ref mut ch_cs) = cl.phase {
                            for (src, _) in &mut ch_cs.teardown_tokens {
                                if *src == TokenSource::BorrowedFrom(OwnerId::Lease(lease)) {
                                    *src = TokenSource::BorrowedFrom(OwnerId::Lease(parent_id));
                                }
                            }
                        }
                    }
                }
                if let Some(p) = self.leases.get_mut(&parent_id) {
                    // Merge explicit backing of ALL surviving direct children into P.
                    for (&ch, &bytes) in &lent_bytes {
                        *p.lent_bytes.entry(ch).or_default() += bytes;
                    }
                    for &ch in &lent_implicit_from_explicit {
                        p.lent_implicit_from_explicit.insert(ch);
                    }
                    // Retire P's old explicit-byte backing for C (C's teardown ledger owns returning
                    // them on FifoRemoved). Preserve P's implicit/explicit-implicit entry if C still
                    // holds its own implicit slot through teardown.
                    p.lent_bytes.remove(&lease);
                    if !holds_own_implicit {
                        p.lent_implicit_from_explicit.remove(&lease);
                    }
                    // Move local queue waiters up to P.
                    for w in local_queue {
                        p.local_queue.push_back(w);
                    }
                }
                for w in &self
                    .leases
                    .get(&parent_id)
                    .map(|p| p.local_queue.clone())
                    .unwrap_or_default()
                {
                    if let Some(wl) = self.leases.get_mut(w)
                        && wl.owner == Some(OwnerId::Lease(lease))
                    {
                        wl.owner = Some(OwnerId::Lease(parent_id));
                    }
                }
                // Reparent accounting destination of unsettled PendingOps to P while preserving
                // original OpId and physical FIFO endpoint.
                for op in self.pending_ops.values_mut() {
                    match op {
                        PendingOp::PutTokens { source, .. }
                            if *source == TokenSource::BorrowedFrom(OwnerId::Lease(lease)) =>
                        {
                            *source = TokenSource::BorrowedFrom(OwnerId::Lease(parent_id));
                        }
                        PendingOp::TakeTokens {
                            accounting_owner, ..
                        } if *accounting_owner == lease => {
                            *accounting_owner = parent_id;
                        }
                        _ => {}
                    }
                }
            }
            Some(OwnerId::Task(task_id)) => {
                // Legacy child of a task closing: hold 1 slot until teardown settles if SelfHeld,
                // or splice surviving children into the task immediately.
                if let Some(t) = self.tasks.get_mut(&task_id) {
                    if matches!(implicit, ImplicitSlot::SelfHeld) {
                        holds_own_implicit = true;
                        t.legacy_children.insert(lease, 1 + issued_explicit);
                    } else {
                        t.legacy_children.remove(&lease);
                    }
                    for &ch in &all_children {
                        if let Some(cl) = self.leases.get_mut(&ch) {
                            cl.owner = Some(OwnerId::Task(task_id));
                            let ch_tokens = 1 + lent_bytes.get(&ch).copied().unwrap_or(0);
                            *t.legacy_children.entry(ch).or_default() += ch_tokens;
                            cl.borrowed_from_task = ch_tokens;
                            if let LeasePhase::Closing(ref mut ch_cs) = cl.phase {
                                for (src, _) in &mut ch_cs.teardown_tokens {
                                    if *src == TokenSource::BorrowedFrom(OwnerId::Lease(lease)) {
                                        *src = TokenSource::BorrowedFrom(OwnerId::Task(task_id));
                                    }
                                }
                            }
                        }
                    }
                    for w in local_queue {
                        t.local_queue.push_back(w);
                        if let Some(wl) = self.leases.get_mut(&w) {
                            wl.owner = Some(OwnerId::Task(task_id));
                        }
                    }
                }
                let _ = borrowed_from_task;
            }
            None => {
                // Root lease closing: promote ALL surviving direct children to roots, transferring
                // P's already-backed committed charge exactly once (sum_after <= sum_before), and
                // rebase any PendingPut { target: child, source: BorrowedFrom(P) } to PoolRoot(child).
                let mut remaining_charge = root_charge_mc;
                for &ch in &all_children {
                    let ch_explicit = lent_bytes.get(&ch).copied().unwrap_or(0);
                    let ch_teardown_tokens: usize = self
                        .leases
                        .get(&ch)
                        .and_then(|cl| match &cl.phase {
                            LeasePhase::Closing(cs) => Some(
                                cs.teardown_tokens
                                    .iter()
                                    .filter(|(s, _)| {
                                        *s == TokenSource::BorrowedFrom(OwnerId::Lease(lease))
                                    })
                                    .map(|(_, n)| *n)
                                    .sum::<usize>(),
                            ),
                            _ => None,
                        })
                        .unwrap_or(0);
                    let ch_pending_puts: usize = self
                        .pending_ops
                        .values()
                        .filter_map(|op| match op {
                            PendingOp::PutTokens {
                                target,
                                source,
                                requested,
                                ..
                            } if *target == ch
                                && *source == TokenSource::BorrowedFrom(OwnerId::Lease(lease)) =>
                            {
                                Some(*requested)
                            }
                            _ => None,
                        })
                        .sum();
                    let ch_tokens = 1 + ch_explicit + ch_teardown_tokens + ch_pending_puts;
                    let transfer = ((ch_tokens as u64) * 1000).min(remaining_charge);
                    remaining_charge = remaining_charge.saturating_sub(transfer);
                    if let Some(cl) = self.leases.get_mut(&ch) {
                        cl.owner = None;
                        cl.root_charge_mc = cl.root_charge_mc.saturating_add(transfer);
                        if let LeasePhase::Closing(ref mut ch_cs) = cl.phase {
                            for (src, _) in &mut ch_cs.teardown_tokens {
                                if *src == TokenSource::BorrowedFrom(OwnerId::Lease(lease)) {
                                    *src = TokenSource::PoolRoot(ch);
                                }
                            }
                        }
                    }
                    for op in self.pending_ops.values_mut() {
                        if let PendingOp::PutTokens { target, source, .. } = op
                            && *target == ch
                            && *source == TokenSource::BorrowedFrom(OwnerId::Lease(lease))
                        {
                            *source = TokenSource::PoolRoot(ch);
                        }
                    }
                }
                // Keep only remaining_charge on this closing root until its own teardown settles.
                if let Some(l) = self.leases.get_mut(&lease) {
                    l.root_charge_mc = remaining_charge;
                }
                // Release local queue waiters to become top-level waiting leases.
                for w in local_queue {
                    if let Some(wl) = self.leases.get_mut(&w) {
                        wl.owner = None;
                    }
                }
            }
        }

        // Collect all in-flight PutTokens targeting this closing lease.
        let awaiting_puts: BTreeSet<OpId> = self
            .pending_ops
            .iter()
            .filter_map(|(&op_id, op)| match op {
                PendingOp::PutTokens { target, .. } if *target == lease => Some(op_id),
                _ => None,
            })
            .collect();

        // Build exact ClosingState per the 6 terminal rules.
        let mut cs = ClosingState {
            fifo_path: None,
            awaiting_make_fifo: None,
            awaiting_puts,
            awaiting_remove_fifo: None,
            awaiting_kill: None,
            awaiting_eof: false,
            teardown_tokens: Vec::new(),
            holds_own_implicit,
        };

        // Explicit bytes already delivered into this lease's FIFO return on FifoRemoved.
        if issued_explicit > 0 {
            let src = match owner {
                Some(o) => TokenSource::BorrowedFrom(o),
                None => TokenSource::PoolRoot(lease),
            };
            cs.teardown_tokens.push((src, issued_explicit));
        }

        match old_phase {
            LeasePhase::Opening { op, .. } => {
                // Rule 2: unresolved MakeFifo -> wait for OpFailed rollback or FifoMade -> RemoveFifo.
                cs.awaiting_make_fifo = Some(op);
            }
            LeasePhase::SetupPut { path, .. } | LeasePhase::Active { path } => {
                // Rule 3/4/5/6: FIFO exists -> enqueue RemoveFifo (serialized behind any in-flight Put).
                cs.fifo_path = Some(path.clone());
                let rm_op = self.alloc_op();
                self.pending_ops.insert(
                    rm_op,
                    PendingOp::RemoveFifo {
                        lease,
                        path: path.clone(),
                    },
                );
                cs.awaiting_remove_fifo = Some(rm_op);
                delta.immediate_remove_fifos.push((rm_op, lease, path));
            }
            LeasePhase::Waiting | LeasePhase::Closing(_) => unreachable!(),
        }

        if cancelled {
            if let Some(pg) = pgid {
                // Rule 5: cancelled with registered pgid -> emit Kill and await KillDone.
                let leader = leader_start.map(|st| ProcKey {
                    pid: pg,
                    start_time: st,
                });
                let kill_op = self.alloc_op();
                self.pending_ops.insert(
                    kill_op,
                    PendingOp::Kill {
                        target: OwnerId::Lease(lease),
                        pgid: pg,
                    },
                );
                cs.awaiting_kill = Some(kill_op);
                delta
                    .immediate_kills
                    .push((kill_op, OwnerId::Lease(lease), pg, leader));
            } else if self.leases[&lease].grant_sent && !eof {
                // Rule 6: cancelled after GRANT before PGID arrived -> hold through EOF (and kill if PGID arrives).
                cs.awaiting_eof = true;
            }
        }

        if let Some(l) = self.leases.get_mut(&lease) {
            l.cancelled = l.cancelled || cancelled;
            l.issued_explicit = 0;
            l.lent_bytes.clear();
            l.lent_implicit_from_explicit.clear();
            l.local_queue.clear();
            l.implicit = ImplicitSlot::SelfHeld;
            l.taker_armed = None;
            l.phase = LeasePhase::Closing(cs);
        }

        // Propagate cancellation recursively to all promoted/spliced surviving children.
        if cancelled {
            for ch in all_children {
                self.begin_close_lease(ch, true, delta);
            }
        }

        self.try_finalize_closing_lease(lease, delta);
    }

    fn propagate_cancel_to_closing(&mut self, lease: LeaseId, delta: &mut WorldDelta) {
        let (pgid, leader_start, grant_sent, eof) = {
            let Some(l) = self.leases.get_mut(&lease) else {
                return;
            };
            l.cancelled = true;
            (l.pgid, l.leader_start_time, l.grant_sent, l.eof)
        };
        if let Some(pg) = pgid {
            let already = matches!(
                self.leases.get(&lease).map(|l| &l.phase),
                Some(LeasePhase::Closing(cs)) if cs.awaiting_kill.is_some()
            );
            if !already {
                let leader = leader_start.map(|st| ProcKey {
                    pid: pg,
                    start_time: st,
                });
                let kill_op = self.alloc_op();
                self.pending_ops.insert(
                    kill_op,
                    PendingOp::Kill {
                        target: OwnerId::Lease(lease),
                        pgid: pg,
                    },
                );
                if let Some(l) = self.leases.get_mut(&lease)
                    && let LeasePhase::Closing(ref mut cs) = l.phase
                {
                    cs.awaiting_kill = Some(kill_op);
                }
                delta
                    .immediate_kills
                    .push((kill_op, OwnerId::Lease(lease), pg, leader));
            }
        } else if grant_sent
            && !eof
            && let Some(l) = self.leases.get_mut(&lease)
            && let LeasePhase::Closing(ref mut cs) = l.phase
        {
            cs.awaiting_eof = true;
        }
    }

    fn apply_fifo_made(&mut self, op: OpId, lease: LeaseId, path: String, delta: &mut WorldDelta) {
        let Some(PendingOp::MakeFifo { tokens, .. }) = self.pending_ops.remove(&op) else {
            // Late FifoMade for an unknown/stale op: still clean up the created FIFO!
            let rm_op = self.alloc_op();
            self.pending_ops.insert(
                rm_op,
                PendingOp::RemoveFifo {
                    lease,
                    path: path.clone(),
                },
            );
            delta.immediate_remove_fifos.push((rm_op, lease, path));
            self.dropped_results += 1;
            return;
        };
        let phase_snap = self
            .leases
            .get(&lease)
            .map(|l| (l.phase.clone(), l.conn, l.owner));
        let Some((phase, conn, owner)) = phase_snap else {
            let rm_op = self.alloc_op();
            self.pending_ops.insert(
                rm_op,
                PendingOp::RemoveFifo {
                    lease,
                    path: path.clone(),
                },
            );
            delta.immediate_remove_fifos.push((rm_op, lease, path));
            return;
        };

        match phase {
            LeasePhase::Closing(_) => {
                // Rule 2: lease disconnected while MakeFifo was unresolved -> suppress GRANT,
                // immediately emit RemoveFifo, and hold charge until FifoRemoved settles.
                let rm_op = self.alloc_op();
                self.pending_ops.insert(
                    rm_op,
                    PendingOp::RemoveFifo {
                        lease,
                        path: path.clone(),
                    },
                );
                if let Some(l) = self.leases.get_mut(&lease)
                    && let LeasePhase::Closing(ref mut cs) = l.phase
                {
                    cs.awaiting_make_fifo = None;
                    cs.fifo_path = Some(path.clone());
                    cs.awaiting_remove_fifo = Some(rm_op);
                }
                delta.immediate_remove_fifos.push((rm_op, lease, path));
            }
            LeasePhase::Opening {
                op: expected_op, ..
            } if expected_op == op => {
                let extra = tokens.saturating_sub(1);
                if extra == 0 {
                    // 1-token lease: no initial PutTokens needed; send GRANT immediately.
                    if let Some(l) = self.leases.get_mut(&lease) {
                        l.phase = LeasePhase::Active { path: path.clone() };
                        l.grant_sent = true;
                    }
                    delta.immediate_grants.push((conn, lease, 1, path));
                } else {
                    // Multi-token lease: enqueue initial PutTokens tracked in pending_ops.
                    let source = match owner {
                        Some(o) => TokenSource::BorrowedFrom(o),
                        None => TokenSource::PoolRoot(lease),
                    };
                    let put_op = self.alloc_op();
                    self.pending_ops.insert(
                        put_op,
                        PendingOp::PutTokens {
                            fifo_lease: lease,
                            target: lease,
                            source,
                            requested: extra,
                            is_initial_setup: true,
                        },
                    );
                    if let Some(l) = self.leases.get_mut(&lease) {
                        l.phase = LeasePhase::SetupPut {
                            op: put_op,
                            path,
                            target_tokens: tokens,
                        };
                    }
                    delta.immediate_puts.push((put_op, lease, extra));
                }
            }
            _ => {
                self.dropped_results += 1;
            }
        }
    }

    fn apply_tokens_put(&mut self, op: OpId, _lease: LeaseId, n: usize, delta: &mut WorldDelta) {
        let Some(PendingOp::PutTokens {
            target,
            source,
            requested,
            is_initial_setup,
            ..
        }) = self.pending_ops.remove(&op)
        else {
            self.dropped_results += 1;
            return;
        };
        let delivered = n.min(requested);
        let unwritten = requested.saturating_sub(delivered);

        let target_state = self.leases.get(&target).map(|l| l.phase.clone());
        match target_state {
            Some(LeasePhase::SetupPut {
                op: expected_op,
                path,
                ..
            }) if expected_op == op => {
                // Active initial setup completing: credit delivered bytes and send GRANT!
                let granted_tokens = 1 + delivered;
                if let Some(l) = self.leases.get_mut(&target) {
                    l.issued_explicit += delivered;
                    l.phase = LeasePhase::Active { path: path.clone() };
                    l.grant_sent = true;
                    let conn = l.conn;
                    delta
                        .immediate_grants
                        .push((conn, target, granted_tokens, path));
                }
                self.credit_borrow_and_return_unwritten(
                    target, source, delivered, unwritten, delta,
                );
            }
            Some(LeasePhase::Active { .. }) => {
                // Disjoint active branch (includes live spliced/reparented children and promoted roots).
                if let Some(l) = self.leases.get_mut(&target) {
                    l.issued_explicit += delivered;
                }
                if !is_initial_setup || delivered > 0 || unwritten > 0 {
                    self.credit_borrow_and_return_unwritten(
                        target, source, delivered, unwritten, delta,
                    );
                }
            }
            Some(LeasePhase::Closing(_)) => {
                // Disjoint closing branch: do NOT recreate parent.lent_bytes[target]; settle all
                // `requested` bytes into `target`'s closing FIFO teardown ledger.
                if let Some(l) = self.leases.get_mut(&target)
                    && let LeasePhase::Closing(ref mut cs) = l.phase
                {
                    cs.awaiting_puts.remove(&op);
                    cs.teardown_tokens.push((source, requested));
                }
                self.try_finalize_closing_lease(target, delta);
            }
            _ => {
                // Target already retired: return all `requested` bytes to live source/pool.
                self.return_tokens_to_source(source, requested, delta);
            }
        }
    }

    fn credit_borrow_and_return_unwritten(
        &mut self,
        target: LeaseId,
        source: TokenSource,
        delivered: usize,
        unwritten: usize,
        delta: &mut WorldDelta,
    ) {
        match source {
            TokenSource::BorrowedFrom(OwnerId::Lease(owner_lid)) => {
                if delivered > 0
                    && let Some(owner) = self.leases.get_mut(&owner_lid)
                    && owner.is_active()
                {
                    *owner.lent_bytes.entry(target).or_default() += delivered;
                }
                if unwritten > 0 {
                    self.return_tokens_to_source(source, unwritten, delta);
                }
            }
            TokenSource::BorrowedFrom(OwnerId::Task(_)) => {
                // Task width slots stay accounted under task.legacy_children.
            }
            TokenSource::PoolRoot(root_lid) => {
                if unwritten > 0 {
                    if let Some(l) = self.leases.get_mut(&root_lid) {
                        l.root_charge_mc =
                            l.root_charge_mc.saturating_sub((unwritten as u64) * 1000);
                    }
                    self.repay_debt();
                }
            }
        }
    }

    fn return_tokens_to_source(&mut self, source: TokenSource, n: usize, delta: &mut WorldDelta) {
        if n == 0 {
            return;
        }
        match source {
            TokenSource::BorrowedFrom(OwnerId::Lease(owner_lid)) => {
                if let Some(owner) = self.leases.get_mut(&owner_lid) {
                    if owner.is_active() && !owner.done && !owner.cancelled {
                        let put_op = self.alloc_op();
                        self.pending_ops.insert(
                            put_op,
                            PendingOp::PutTokens {
                                fifo_lease: owner_lid,
                                target: owner_lid,
                                source: TokenSource::PoolRoot(owner_lid),
                                requested: n,
                                is_initial_setup: false,
                            },
                        );
                        delta.immediate_puts.push((put_op, owner_lid, n));
                    } else {
                        owner.root_charge_mc =
                            owner.root_charge_mc.saturating_sub((n as u64) * 1000);
                        self.repay_debt();
                    }
                }
            }
            TokenSource::BorrowedFrom(OwnerId::Task(_)) => {}
            TokenSource::PoolRoot(root_lid) => {
                if let Some(l) = self.leases.get_mut(&root_lid) {
                    l.root_charge_mc = l.root_charge_mc.saturating_sub((n as u64) * 1000);
                }
                self.repay_debt();
            }
        }
    }

    fn apply_tokens_taken(&mut self, op: OpId, lease: LeaseId, n: usize, delta: &mut WorldDelta) {
        let Some(PendingOp::TakeTokens {
            accounting_owner,
            purpose,
            ..
        }) = self.pending_ops.remove(&op)
        else {
            self.dropped_results += 1;
            return;
        };
        let active_fifo = match self.leases.get_mut(&lease) {
            Some(l) if !l.is_closing() => {
                l.issued_explicit = l.issued_explicit.saturating_sub(n);
                if l.taker_armed == Some(op) {
                    l.taker_armed = None;
                }
                true
            }
            Some(l) => {
                // Lease is already closing: teardown (`FifoRemoved`) owns its remaining charge.
                if l.taker_armed == Some(op) {
                    l.taker_armed = None;
                }
                false
            }
            None => false,
        };
        if n == 0 || !active_fifo {
            return;
        }
        match purpose {
            TakePurpose::ReclaimToPool => {
                // Deduct reclaimed bytes from the root owner's pool charge immediately.
                let root = self.root_owner_of(OwnerId::Lease(accounting_owner));
                if let OwnerId::Lease(root_lid) = root
                    && let Some(rl) = self.leases.get_mut(&root_lid)
                {
                    rl.root_charge_mc = rl.root_charge_mc.saturating_sub((n as u64) * 1000);
                }
                // Also decrement parent's lent_bytes if bytes were reclaimed directly from a child.
                if let Some(OwnerId::Lease(plid)) = self.leases.get(&lease).and_then(|l| l.owner)
                    && let Some(pl) = self.leases.get_mut(&plid)
                    && let Some(b) = pl.lent_bytes.get_mut(&lease)
                {
                    *b = b.saturating_sub(n);
                    if *b == 0 {
                        pl.lent_bytes.remove(&lease);
                    }
                }
                self.repay_debt();
            }
            TakePurpose::TransferToChild { .. } | TakePurpose::FundChildImplicit { .. } => {
                // Keep `n` bytes charged as unassigned in-transit tokens so Layer 3 evaluates
                // projected subtree holdings (`current_held + in_transit`) against queue demand
                // before routing (ADR §3 queue-first settlement!).
                if let Some(owner_l) = self.leases.get_mut(&accounting_owner) {
                    owner_l.in_transit_tokens += n;
                }
                delta.taken_for_routing.push((accounting_owner, purpose, n));
            }
        }
    }

    fn apply_fifo_removed(&mut self, op: OpId, lease: LeaseId, delta: &mut WorldDelta) {
        if self.pending_ops.remove(&op).is_none() {
            self.dropped_results += 1;
            return;
        }
        let teardown = if let Some(l) = self.leases.get_mut(&lease)
            && let LeasePhase::Closing(ref mut cs) = l.phase
            && cs.awaiting_remove_fifo == Some(op)
        {
            cs.awaiting_remove_fifo = None;
            std::mem::take(&mut cs.teardown_tokens)
        } else {
            return;
        };
        for (src, n) in teardown {
            // Only return borrowed tokens back to a live parent (root charge releases on finalization).
            if matches!(src, TokenSource::BorrowedFrom(_)) {
                self.return_tokens_to_source(src, n, delta);
            }
        }
        self.try_finalize_closing_lease(lease, delta);
    }

    fn apply_op_failed(&mut self, op: OpId, error: &str, delta: &mut WorldDelta) {
        let Some(pending) = self.pending_ops.remove(&op) else {
            self.dropped_results += 1;
            return;
        };
        match pending {
            PendingOp::MakeFifo { lease, .. } => {
                // MakeFifo rolled back its path before posting OpFailed -> cleanly return any
                // borrowed implicit slot / task slot / explicit funding back to owner, then release!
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
                fifo_lease,
                target,
                source,
                requested,
                is_initial_setup,
            } => {
                // Re-insert briefly and route through apply_tokens_put with n = 0 (exact Rule 3!).
                self.pending_ops.insert(
                    op,
                    PendingOp::PutTokens {
                        fifo_lease,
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
                // Treat failed RemoveFifo (e.g. ENOENT) as settled so charge isn't stranded.
                if let Some(l) = self.leases.get_mut(&lease)
                    && let LeasePhase::Closing(ref mut cs) = l.phase
                    && cs.awaiting_remove_fifo == Some(op)
                {
                    cs.awaiting_remove_fifo = None;
                }
                self.try_finalize_closing_lease(lease, delta);
            }
            PendingOp::Kill { target, .. } => {
                if let OwnerId::Lease(lid) = target {
                    if let Some(l) = self.leases.get_mut(&lid)
                        && let LeasePhase::Closing(ref mut cs) = l.phase
                        && cs.awaiting_kill == Some(op)
                    {
                        cs.awaiting_kill = None;
                    }
                    self.try_finalize_closing_lease(lid, delta);
                }
            }
            PendingOp::SampleMachine { .. } => {
                if self.last_sample_op == Some(op) {
                    self.last_sample_op = None;
                }
            }
            PendingOp::Leave { .. } => {
                if self.leave_in_flight == Some(op) {
                    self.leave_in_flight = None;
                }
                self.idle_since_mono_ms = None;
            }
        }
    }

    fn try_finalize_closing_lease(&mut self, lease: LeaseId, delta: &mut WorldDelta) {
        let ready = matches!(
            self.leases.get(&lease).map(|l| &l.phase),
            Some(LeasePhase::Closing(cs)) if cs.is_settled()
        );
        if ready {
            if let Some(closed) = self.leases.remove(&lease)
                && let LeasePhase::Closing(cs) = closed.phase
                && cs.holds_own_implicit
            {
                match closed.owner {
                    Some(OwnerId::Lease(parent_id)) => {
                        let parent_held_implicit = self
                            .leases
                            .get(&parent_id)
                            .is_some_and(|p| p.implicit == ImplicitSlot::LentTo(lease));
                        let parent_funded_explicit = self
                            .leases
                            .get(&parent_id)
                            .is_some_and(|p| p.lent_implicit_from_explicit.contains(&lease));
                        if parent_held_implicit {
                            if let Some(p) = self.leases.get_mut(&parent_id) {
                                p.implicit = ImplicitSlot::SelfHeld;
                            }
                        } else if parent_funded_explicit {
                            let return_to_active =
                                self.leases.get_mut(&parent_id).is_some_and(|p| {
                                    p.lent_implicit_from_explicit.remove(&lease);
                                    p.is_active() && !p.done && !p.cancelled
                                });
                            if return_to_active {
                                let op = self.alloc_op();
                                self.pending_ops.insert(
                                    op,
                                    PendingOp::PutTokens {
                                        fifo_lease: parent_id,
                                        target: parent_id,
                                        source: TokenSource::PoolRoot(parent_id),
                                        requested: 1,
                                        is_initial_setup: false,
                                    },
                                );
                                delta.immediate_puts.push((op, parent_id, 1));
                            } else if let Some(p) = self.leases.get_mut(&parent_id) {
                                p.root_charge_mc = p.root_charge_mc.saturating_sub(1000);
                            }
                        }
                    }
                    Some(OwnerId::Task(task_id)) => {
                        if let Some(t) = self.tasks.get_mut(&task_id) {
                            t.legacy_children.remove(&lease);
                        }
                    }
                    None => {
                        // Already promoted to root; removing `closed` released its root_charge_mc.
                    }
                }
            }
            self.repay_debt();
        }
    }

    /// Checks core engine invariants (conservation, ownership tree integrity, no stranded children).
    pub fn check_invariants(&self) -> Result<(), String> {
        let charged = self.total_root_charge_mc();
        let funded = (self.pool_mc() + self.reserve_mc()).max(0) as u64;
        if charged > funded.saturating_add(self.debt_mc) {
            return Err(format!(
                "charge {charged} exceeds funded capacity {funded} plus debt {}",
                self.debt_mc
            ));
        }
        if self.reserved_mem_mb() > self.config.mem_budget_mb {
            return Err("granted memory exceeds the configured budget".into());
        }
        // Every non-root lease must have a live owner, and ownership cannot cycle.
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
                        if !l.is_closing() && pl.is_closing() {
                            return Err(format!(
                                "live lease {lid:?} owned by closing lease {plid:?}"
                            ));
                        }
                    }
                }
            }
            // Cycle check.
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
mod tests {
    use super::*;
    use crate::engine::wire::RootUsage;

    #[test]
    fn ctl_reports_pool_reason_for_nominal_competing_floor_and_band_hold() {
        let cfg = EngineConfig::new(8, 16_000);
        let mut ctl = Ctl::from_config(&cfg);
        assert_eq!(ctl.classify_reason(8), PoolReason::Nominal);

        // Feed competing load of 3 cores -> target drops to 5 (competing_share).
        for _ in 0..10 {
            let _ = ctl.step(3.0, 8);
        }
        assert!(ctl.target() < 8 && ctl.target() > ctl.floor);
        assert_eq!(ctl.last_reason, PoolReason::CompetingShare);

        // Feed competing load of 10 cores -> hits floor (4).
        for _ in 0..20 {
            let _ = ctl.step(10.0, 8);
        }
        assert_eq!(ctl.target(), ctl.floor);
        assert_eq!(ctl.last_reason, PoolReason::Floor);

        // Single-CPU machine with 1 competing core: binding floor still reports Floor (#45-14).
        let cfg1 = EngineConfig::new(1, 16_000);
        let mut ctl1 = Ctl::from_config(&cfg1);
        for _ in 0..10 {
            let _ = ctl1.step(1.0, 1);
        }
        assert_eq!(ctl1.target(), 1);
        assert_eq!(ctl1.last_reason, PoolReason::Floor);
    }

    #[test]
    fn final_cpu_tail_credit_does_not_double_count_pending_sample_or_overlapping_root() {
        let cfg = EngineConfig::new(4, 16_000);
        let mut w = WorldState::new(cfg, 1_000);
        let tid = TaskId(1);
        let mut d = WorldDelta::default();
        w.tasks.insert(
            tid,
            TaskState {
                id: tid,
                conn: ConnId(1),
                seq: 1,
                peer: None,
                want: WantFrame {
                    want: crate::pool::Want {
                        cpu_min: 1,
                        cpu_max: 1,
                        mem_per_worker: 0,
                        mem_fixed: 0,
                    },
                    class: PriorityClass::Gate,
                    est_ms: 0,
                    group: "g".into(),
                    task: "t".into(),
                    run: String::new(),
                    thread: None,
                    pid: None,
                    enforce: None,
                    hist_mb: None,
                    hist_cores: None,
                    hist_cap: None,
                    hist_peak_mc: None,
                    model: vec![],
                    wait_updates: false,
                },
                arrival_mono_ms: 0,
                arrival_wall_ms: 1_000,
                grant: Some(Grant { cpus: 1, mem: 0 }),
                charge_mc: 1_000,
                start_mono_ms: Some(0),
                grant_ctx: None,
                pgid: None,
                leader_start_time: None,
                done: true,
                cancelled: false,
                exit_rc: None,
                peak_mb: None,
                oom: false,
                final_cpu_ms: Some(750),
                final_cpu_credited: false,
                last_sampled_cpu_ms: 400,
                sampled_rss_mb: 0,
                peak_mc_observed: None,
                reported_peak_mc: None,
                wait: WaitSplitMs::default(),
                last_blocked: None,
                last_wait_sent_mono_ms: None,
                past_head: None,
                legacy_children: BTreeMap::new(),
                local_queue: VecDeque::new(),
            },
        );
        let op = w.alloc_op();
        w.pending_ops
            .insert(op, PendingOp::SampleMachine { roots: vec![] });
        // Sample captures 300 ms in 1 s (total accounted = 400 + 300 = 700 ms).
        // Uncounted tail = 750 - 700 = 50 ms -> total ours = 350 mc, NOT 300 + 350 = 650 mc!
        let sample = MachineSample {
            dt_ms: 1_000,
            busy_mc: 1_000,
            ours_mc: 300,
            yielding_mc: 0,
            per_root: vec![RootUsage {
                id: OwnerId::Task(tid),
                cpu_ms: 300,
                rss_kb: 0,
                overlaps_surviving_root: false,
            }],
            fifo_free_hint: vec![],
            mem_avail_mb: 16_000,
            mem_pressure: false,
            pressure_label: "normal".into(),
            load1: 0.0,
            psi_cpu_pct: None,
            run_liveness: vec![],
        };
        w.apply_fact(
            DomainFact::MachineSampled {
                op,
                sample: Box::new(sample),
            },
            &mut d,
        );
        assert!((w.machine.ours_cores - 0.35).abs() < 1e-6);
    }

    #[test]
    fn done_immediately_revokes_owner_eligibility_and_pid1_is_matched_by_prockey() {
        let cfg = EngineConfig::new(2, 16_000);
        let mut w = WorldState::new(cfg, 1_000);
        let pid1 = ProcKey {
            pid: 1,
            start_time: 10,
        };
        let lid = LeaseId(1);
        w.leases.insert(
            lid,
            LeaseState {
                id: lid,
                conn: ConnId(1),
                seq: 1,
                want: 1,
                class: PriorityClass::Gate,
                arrival_mono_ms: 0,
                arrival_wall_ms: 1_000,
                peer: Some(pid1),
                pgid: Some(1),
                leader_start_time: Some(10),
                phase: LeasePhase::Active {
                    path: "/tmp/f1".into(),
                },
                owner: None,
                implicit: ImplicitSlot::SelfHeld,
                issued_explicit: 0,
                lent_bytes: BTreeMap::new(),
                lent_implicit_from_explicit: BTreeSet::new(),
                local_queue: VecDeque::new(),
                root_charge_mc: 1_000,
                in_transit_tokens: 0,
                borrowed_from_task: 0,
                done: false,
                cancelled: false,
                eof: false,
                grant_sent: true,
                taker_armed: None,
                fifo_free_hint: 0,
            },
        );
        // PID 1 with matching start_time is found!
        assert_eq!(w.resolve_owner(&[pid1], None), Some(OwnerId::Lease(lid)));
        // Recycled PID 1 with different start_time is NOT matched!
        assert_eq!(
            w.resolve_owner(
                &[ProcKey {
                    pid: 1,
                    start_time: 999
                }],
                None
            ),
            None
        );
        // After DONE (even while socket stays open), PID 1 no longer confers nesting!
        let mut d = WorldDelta::default();
        w.apply_fact(DomainFact::LeaseDone { lease: lid }, &mut d);
        assert_eq!(w.resolve_owner(&[pid1], None), None);
    }
}
