//! Layer 3 — Pure Scheduling & Policy Projection + Commit (ADR 0001 §1, §3, §4).
//!
//! `project_schedule` takes `&WorldState` (immutable!) and computes a fresh `SchedulePlan`
//! on every step. Nothing derived (`head`, `reservation`, `guards`, `spares`, `waits_for`)
//! is ever carried in `WorldState`. Immediately after projection, `commit_plan` applies the
//! plan's commitments (grants, pending `OpId`s, `past_head`, `GrantContext`, `wait_by`)
//! synchronously inside `step_batch` before Layer 4 emits effects.
mod policies;

#[cfg(test)]
pub(crate) use self::policies::OVERRUN_SHADOW_HORIZON_MS;
use self::policies::{plan_easy_walk, plan_fifo_walk};
use std::collections::{BTreeMap, BTreeSet};

use crate::engine::types::{
    BackfillKind, BlockReason, ConnId, LeaseId, OpId, OversizeKind, OwnerId, PriorityClass,
    QueueId, SchedMode, TaskId,
};
use crate::engine::world::{
    GrantContext, ImplicitSlot, LeasePhase, LeaseState, PendingOp, TakePurpose, TaskState,
    TokenSource, WorldDelta, WorldState,
};
use crate::pool::{self, DecideInput, DecideOutput, Grant, PolicyBounds};

const HISTORY_HEADROOM: f64 = 1.25;

/// Predicted task duration in ms at `width` workers (ported verbatim from v0.5.0 `Server::expected`).
pub fn expected_ms(t: &TaskState, width: usize) -> Option<u64> {
    if t.want.model.is_empty() {
        return (t.want.est_ms > 0).then_some(t.want.est_ms);
    }
    let limit = t
        .want
        .hist_cap
        .map_or(f64::INFINITY, |c| (c / HISTORY_HEADROOM).max(1.0));
    let ms = t
        .want
        .model
        .iter()
        .map(|&(serial, work, spread)| {
            let over = (width.max(1) as f64).min(limit).min(spread.max(1.0));
            serial as f64 + work as f64 / over
        })
        .fold(0.0, f64::max);
    if ms.is_finite() && ms > 0.0 {
        Some(ms.round() as u64)
    } else {
        None
    }
}

/// Predicted knee width from the task's history model (first width within 10% of max speedup), for `#45`.
pub fn predicted_knee(t: &TaskState, max_w: usize) -> Option<usize> {
    if t.want.model.is_empty() || max_w <= 1 {
        return None;
    }
    let best = expected_ms(t, max_w)?;
    (1..=max_w).find(|&w| expected_ms(t, w).is_some_and(|d| d * 10 <= best * 11))
}

/// Ephemeral head reservation summary projected by Layer 3 (never stored in `WorldState`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeadView {
    pub id: QueueId,
    pub reservation_mono_ms: Option<u64>,
    pub need_cpus: usize,
    pub need_mem: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PlannedTaskAdmit {
    pub task: TaskId,
    pub grant: Grant,
    pub cmem_host_mb: usize,
    pub cmem_vm_mb: usize,
    pub charge_mc: u64,
    pub ctx: GrantContext,
    pub ahead_of: Option<QueueId>,
    pub past_head: Option<QueueId>,
    pub alone: Option<OversizeKind>,
    pub asked_client_mb: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeaseAdmitKind {
    /// Root lease charged to the global pool (`tokens * 1000 mc`).
    Root { tokens: usize },
    /// Child lease borrowing its lease owner's implicit slot (1 token, 0 extra pool charge).
    BorrowLeaseImplicit { parent: LeaseId },
    /// Legacy child lease borrowing `tokens` slots from a task owner (backed at lending time).
    BorrowTaskSlots { parent: TaskId, tokens: usize },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedLeaseAdmit {
    pub lease: LeaseId,
    pub kind: LeaseAdmitKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedTake {
    pub fifo_lease: LeaseId,
    pub accounting_owner: LeaseId,
    pub purpose: TakePurpose,
    pub max: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedPut {
    pub target: LeaseId,
    pub source: TokenSource,
    pub n: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RoutedTakeAction {
    /// Route `n` bytes directly back to the pool / unified queue (reducing root charge).
    ReturnToPool { from: LeaseId, n: usize },
    /// Forward `n` bytes into an active child lease's FIFO.
    PutToChild {
        owner: LeaseId,
        child: LeaseId,
        n: usize,
    },
    /// Fund a waiting 2nd+ child's implicit slot from a real explicit byte taken from `owner`.
    FundChildImplicit { owner: LeaseId, child: LeaseId },
    /// Return `n` bytes back into `owner`'s own FIFO (child closed while take was in flight).
    ReturnToOwner { owner: LeaseId, n: usize },
}

/// Complete ephemeral scheduling decision projected purely from `&WorldState`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SchedulePlan {
    pub queue_order: Vec<QueueId>,
    pub head: Option<HeadView>,
    pub routed_takes: Vec<RoutedTakeAction>,
    pub task_refusals: Vec<(TaskId, String)>,
    pub lease_refusals: Vec<(LeaseId, String)>,
    pub task_admits: Vec<PlannedTaskAdmit>,
    pub lease_admits: Vec<PlannedLeaseAdmit>,
    pub takes: Vec<PlannedTake>,
    pub puts: Vec<PlannedPut>,
    pub blocked: BTreeMap<TaskId, (BlockReason, String)>,
}

/// Committed task admission passed from Layer 3b to Layer 4.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantedTask {
    pub conn: ConnId,
    pub task: TaskId,
    pub grant: Grant,
    pub cmem_host_mb: usize,
    pub cmem_vm_mb: usize,
    pub alone: Option<OversizeKind>,
    pub asked_client_mb: Option<usize>,
    pub ahead_of: Option<QueueId>,
}

/// Committed transitions produced by `commit_plan`, consumed by Layer 4 to emit effects.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CommitDelta {
    pub granted_tasks: Vec<GrantedTask>,
    pub refused_tasks: Vec<(ConnId, String, TaskState)>,
    pub refused_leases: Vec<(ConnId, String)>,
    pub make_fifos: Vec<(OpId, LeaseId, usize)>,
    pub take_tokens: Vec<(OpId, LeaseId, usize)>,
    pub put_tokens: Vec<(OpId, LeaseId, usize)>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SimRoom {
    pub free_mc: i64,
    pub free_mem: usize,
    pub reserved_mem: usize,
    pub reserved_cmem: usize,
    pub avail_mem: usize,
}

impl SimRoom {
    pub(super) fn from_world(w: &WorldState) -> Self {
        Self {
            free_mc: w.free_mc(),
            free_mem: w.free_mem_mb(),
            reserved_mem: w.reserved_mem_mb(),
            reserved_cmem: w.reserved_container_mem_mb(),
            avail_mem: w.machine.mem_avail_mb,
        }
    }

    pub(super) fn host_budget_mb(self, w: &WorldState) -> usize {
        w.host_mem_budget_for(self.reserved_cmem > 0)
    }

    /// Updates simulated capacity after planning a task admission in the current step.
    /// When the first VM container-memory task is admitted (`reserved_cmem` transitions from `0`
    /// to `> 0`), [`WorldState::host_mem_budget_for`] switches the default host budget to the
    /// active-VM budget (`floor(3/4 * (physical_ram - vm_mem))`), clamping `free_mem` so
    /// subsequent tasks planned in the same pass respect the lower host budget.
    pub(super) fn admit_task(
        &mut self,
        w: &WorldState,
        charge_mc: u64,
        host_mem_mb: usize,
        cmem_vm_mb: usize,
    ) {
        self.free_mc -= charge_mc as i64;
        self.reserved_mem = self.reserved_mem.saturating_add(host_mem_mb);
        self.reserved_cmem = self.reserved_cmem.saturating_add(cmem_vm_mb);
        self.avail_mem = self.avail_mem.saturating_sub(host_mem_mb);
        self.free_mem = self.free_mem.saturating_sub(host_mem_mb);
        let new_budget = self.host_budget_mb(w);
        self.free_mem = self
            .free_mem
            .min(new_budget.saturating_sub(self.reserved_mem));
        if w.machine.mem_pressure && self.reserved_mem > 0 {
            self.free_mem = 0;
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Guard {
    shadow_mono_ms: Option<u64>,
    overrun_shadow: bool,
    spare_mc: u64,
    spare_mem: usize,
    unused_mc: u64,
    unused_mem: usize,
    spare_cmem: usize,
    unused_cmem: usize,
    /// Host memory budget reduction (MB) triggered at `shadow_mono_ms` if a container-memory task
    /// backfills past a guard point where no container task is projected to be running (`cmem == 0`).
    /// Consumed once (`set to 0`) when the first such container task is backfilled past this guard.
    vm_drop_if_cmem: usize,
}

/// True when `t` does not need to wait on the initial lazy `docker info` probe.
pub(super) fn container_vm_ready(w: &WorldState, t: &TaskState) -> bool {
    !t.want.has_container_mem() || w.container_vm_probed
}

/// True if `cmem` MB of container memory fits alongside `reserved_cmem` MB under `budget_mb`.
/// Oversize container VM requests (`cmem > budget`) return `false` here and are handled by the
/// unified run-alone path alongside oversize host-memory requests.
pub(crate) fn container_mem_fits(
    budget_mb: Option<usize>,
    reserved_cmem: usize,
    cmem: usize,
) -> bool {
    let Some(budget) = budget_mb else {
        return true;
    };
    if cmem == 0 {
        return true;
    }
    reserved_cmem.saturating_add(cmem) <= budget
}

/// Lowest-width booking and oversize classification for a task under `policy`.
/// Keeps host-memory and container-VM oversize rules in one place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LowestBooking {
    pub cpus: usize,
    pub asked_client_mb: usize,
    pub asked_host_mb: usize,
    pub asked_cmem_vm_mb: usize,
    pub oversize: Option<OversizeKind>,
}

impl LowestBooking {
    /// True when the lowest-width host booking exceeds `mem_budget_mb` (`HostMem` or `Both`).
    /// Host-oversize tasks ignore OS `mem_avail` and memory pressure once the machine is clear;
    /// VM-only oversize tasks (`ContainerVm`) still fit inside the host budget, so they continue
    /// to respect host `mem_avail` and outside-usage checks before starting or draining.
    pub(crate) fn is_host_oversize(&self) -> bool {
        matches!(
            self.oversize,
            Some(OversizeKind::HostMem { .. } | OversizeKind::Both { .. })
        )
    }
}

/// True when host memory permits admitting an oversize task right now (once the machine is clear).
fn alone_host_ready_now(w: &WorldState, lb: LowestBooking) -> bool {
    lb.is_host_oversize() || w.free_mem_mb() >= lb.asked_host_mb
}

/// True when draining running nicely work can make host memory fit this oversize task.
/// Host-oversize tasks ignore `mem_avail`, so draining always helps them; VM-only oversize tasks
/// fit inside the host budget and therefore only drain when outside usage does not block host RAM.
fn alone_host_helpable(w: &WorldState, lb: LowestBooking) -> bool {
    lb.is_host_oversize() || w.max_free_mem_if_drained_mb() >= lb.asked_host_mb
}

pub(crate) fn lowest_booking(w: &WorldState, t: &TaskState, policy: PolicyBounds) -> LowestBooking {
    let credit = if t.want.class == PriorityClass::Interactive {
        w.config.reserve
    } else {
        0
    };
    let lo_cpus = match policy {
        PolicyBounds::Fifo => {
            let pool_plus_credit = w.pool_cpus.saturating_add(credit);
            let declared = pool::mem_width(&t.want.want, policy, w.config.cpus_nominal, credit, 1);
            declared.min(pool_plus_credit).max(1)
        }
        PolicyBounds::EasyOrGroup => {
            let inp = task_decide_input(
                w,
                t,
                policy,
                SimRoom {
                    free_mc: w.pool_mc(),
                    free_mem: w.config.mem_budget_mb,
                    reserved_mem: 0,
                    reserved_cmem: 0,
                    avail_mem: w.config.mem_budget_mb,
                },
                0,
                None,
            );
            let (lo, _, _) = pool::easy_widths(&inp);
            lo
        }
    };
    let mem_cpus = pool::mem_width(&t.want.want, policy, w.config.cpus_nominal, credit, lo_cpus);
    let asked_client_mb = pool::mem_for(&t.want.want, mem_cpus);
    let asked_host_mb = asked_client_mb.saturating_add(w.cmem_host_at(t, mem_cpus));
    let asked_cmem_vm_mb = w.cmem_vm_at(t, mem_cpus);

    let host_budget = w.config.mem_budget_mb;
    let over_host = asked_host_mb > host_budget;
    let vm_budget = w.container_budget_mb();
    let over_vm = vm_budget.is_some_and(|b| asked_cmem_vm_mb > b);
    let oversize = match (over_host, over_vm) {
        (true, true) => Some(OversizeKind::Both {
            asked_host_mb,
            host_budget_mb: host_budget,
            asked_vm_mb: asked_cmem_vm_mb,
            vm_budget_mb: vm_budget.unwrap(),
        }),
        (true, false) => Some(OversizeKind::HostMem {
            asked_mb: asked_host_mb,
            budget_mb: host_budget,
        }),
        (false, true) => Some(OversizeKind::ContainerVm {
            asked_mb: asked_cmem_vm_mb,
            budget_mb: vm_budget.unwrap(),
        }),
        (false, false) => None,
    };

    LowestBooking {
        cpus: lo_cpus,
        asked_client_mb,
        asked_host_mb,
        asked_cmem_vm_mb,
        oversize,
    }
}

/// Returns `(draining, remaining_grace_ms)` for a waiting oversize task.
pub(super) fn oversize_grace_state(w: &WorldState, t: &TaskState) -> (bool, u64) {
    let waited_ms = w.now_mono_ms.saturating_sub(t.arrival_mono_ms);
    let grace_ms = w.config.alone_grace_s.saturating_mul(1000);
    (waited_ms >= grace_ms, grace_ms.saturating_sub(waited_ms))
}

/// Wait/status reason for a waiting oversize task, sharing the exact same `OversizeKind::summary()`
/// text that the wrapper prints at grant time, plus remaining grace countdown or draining notice.
pub(super) fn oversize_wait_reason(
    w: &WorldState,
    t: &TaskState,
    kind: OversizeKind,
) -> (BlockReason, String) {
    let (draining, remaining_ms) = oversize_grace_state(w, t);
    let base = kind.summary();
    let why = if draining {
        format!("{base}; draining for an oversize job")
    } else {
        let rem_s = remaining_ms.div_ceil(1000) as f64;
        format!(
            "{base} once machine is idle (draining in {})",
            crate::snapshot::dur(rem_s)
        )
    };
    (kind.block_reason(), why)
}

/// Wait/status reason for a waiting oversize task: if it is VM-only oversize and outside host
/// usage currently prevents its host booking from fitting even after draining, report the host
/// outside-usage shortfall; otherwise share `OversizeKind::summary()` plus grace/draining status.
pub(super) fn oversize_blocked_reason(
    w: &WorldState,
    t: &TaskState,
    lb: LowestBooking,
    kind: OversizeKind,
    room: SimRoom,
) -> (BlockReason, String) {
    if !alone_host_helpable(w, lb) {
        return unhelpable_shortfall_for_task(
            w,
            t,
            lb.cpus,
            lb.asked_host_mb,
            lb.asked_cmem_vm_mb,
            room,
        );
    }
    oversize_wait_reason(w, t, kind)
}

/// If `tid` is ready for container-VM checks and oversize under `policy`, records its oversize
/// block reason in `plan` and returns `true`.
pub(super) fn oversize_block(
    w: &WorldState,
    tid: TaskId,
    policy: PolicyBounds,
    room: SimRoom,
    plan: &mut SchedulePlan,
) -> bool {
    let t = &w.tasks[&tid];
    if !container_vm_ready(w, t) {
        return false;
    }
    let lb = lowest_booking(w, t, policy);
    let Some(kind) = lb.oversize else {
        return false;
    };
    plan.blocked
        .insert(tid, oversize_blocked_reason(w, t, lb, kind, room));
    true
}

/// If the machine is clear and host memory permits, admits oversize task `t` to run alone,
/// blocks every entry in `remaining` behind it, and returns `true`.
pub(super) fn try_run_alone(
    w: &WorldState,
    t: &TaskState,
    policy: PolicyBounds,
    lb: LowestBooking,
    remaining: &[QueueId],
    room: &mut SimRoom,
    plan: &mut SchedulePlan,
) -> bool {
    let Some(kind) = lb.oversize else {
        return false;
    };
    let machine_clear =
        w.nothing_running() && plan.task_admits.is_empty() && plan.lease_admits.is_empty();
    if !machine_clear || !alone_host_ready_now(w, lb) {
        return false;
    }
    let mut inp = task_decide_input(w, t, policy, *room, 0, None);
    inp.run_alone = true;
    let Some(out) = pool::decide_mc(&inp) else {
        return false;
    };
    let ctx = build_grant_ctx(
        w,
        t,
        &out,
        GrantMeta {
            decision: inp,
            backfill_kind: None,
            head_reserved_mono_ms: None,
        },
    );
    room.free_mc -= out.charge_mc as i64;
    room.free_mem = 0;
    room.reserved_cmem = room.reserved_cmem.saturating_add(lb.asked_cmem_vm_mb);
    plan.task_admits.push(PlannedTaskAdmit {
        task: t.id,
        grant: out.grant,
        cmem_host_mb: out.cmem_host_mb,
        cmem_vm_mb: lb.asked_cmem_vm_mb,
        charge_mc: out.charge_mc,
        ctx,
        ahead_of: None,
        past_head: None,
        alone: Some(kind),
        asked_client_mb: Some(lb.asked_client_mb),
    });
    let alone_end = expected_ms(t, lb.cpus).map(|d| w.now_mono_ms.saturating_add(d));
    block_remaining_behind_alone(w, remaining, policy, Some(kind), alone_end, *room, plan);
    true
}

fn block_remaining_behind_alone(
    w: &WorldState,
    remaining: &[QueueId],
    policy: PolicyBounds,
    alone_kind: Option<OversizeKind>,
    alone_end_mono_ms: Option<u64>,
    room: SimRoom,
    plan: &mut SchedulePlan,
) {
    let block_reason = alone_kind.map_or(BlockReason::Mem, OversizeKind::block_reason);
    for &q in remaining {
        if let QueueId::Task(tid) = q {
            let t = &w.tasks[&tid];
            if !container_vm_ready(w, t) {
                plan.blocked.insert(
                    tid,
                    (BlockReason::ContainerMem, "probing Docker VM memory".into()),
                );
                continue;
            }
            let lb = lowest_booking(w, t, policy);
            if let Some(k) = lb.oversize {
                plan.blocked
                    .insert(tid, oversize_blocked_reason(w, t, lb, k, room));
            } else {
                plan.blocked.insert(
                    tid,
                    (
                        block_reason,
                        "waiting for an oversize job running alone".into(),
                    ),
                );
                if plan.head.is_none() {
                    plan.head = Some(HeadView {
                        id: q,
                        reservation_mono_ms: alone_end_mono_ms,
                        need_cpus: lb.cpus,
                        need_mem: lb.asked_host_mb,
                    });
                }
            }
        }
    }
}

/// Queue order within a class: arrival time, then arrival sequence.
fn task_arrival(w: &WorldState, t: &TaskState) -> (u64, u64) {
    (w.arrival_ms(t.arrival_mono_ms, t.orig_arrival_ms), t.seq)
}

fn lease_arrival(w: &WorldState, l: &LeaseState) -> (u64, u64) {
    (w.arrival_ms(l.arrival_mono_ms, None), l.seq)
}

fn task_run_arrival(w: &WorldState, t: &TaskState) -> (u64, u64) {
    w.runs
        .get(&t.run_id())
        .map_or_else(|| task_arrival(w, t), |r| (r.first_arrival_ms, r.first_seq))
}

fn queue_class_and_run(w: &WorldState, q: QueueId) -> (u8, (u64, u64)) {
    match q {
        QueueId::Task(tid) => {
            let t = &w.tasks[&tid];
            (t.want.class.rank(), task_run_arrival(w, t))
        }
        QueueId::Lease(lid) => {
            let l = &w.leases[&lid];
            (l.class.rank(), lease_arrival(w, l))
        }
    }
}

/// Builds the unified priority queue of waiting tasks and top-level waiting leases.
pub fn unified_queue(w: &WorldState) -> Vec<QueueId> {
    let mut items: Vec<QueueId> = Vec::new();
    for (&tid, t) in &w.tasks {
        if t.grant.is_none() {
            items.push(QueueId::Task(tid));
        }
    }
    for (&lid, l) in &w.leases {
        if l.is_waiting() && l.owner.is_none() {
            items.push(QueueId::Lease(lid));
        }
    }
    match w.config.sched {
        SchedMode::Group => {
            items.sort_by_key(|&q| match q {
                // Oldest run first, then arrival order within a run.
                QueueId::Task(tid) => {
                    let t = &w.tasks[&tid];
                    (
                        t.want.class.rank(),
                        task_run_arrival(w, t),
                        task_arrival(w, t),
                    )
                }
                QueueId::Lease(lid) => {
                    let l = &w.leases[&lid];
                    let arrival = lease_arrival(w, l);
                    (l.class.rank(), arrival, arrival)
                }
            });
        }
        SchedMode::Fifo | SchedMode::Easy => {
            items.sort_by_key(|&q| match q {
                QueueId::Task(tid) => {
                    let t = &w.tasks[&tid];
                    (t.want.class.rank(), task_arrival(w, t))
                }
                QueueId::Lease(lid) => {
                    let l = &w.leases[&lid];
                    (l.class.rank(), lease_arrival(w, l))
                }
            });
        }
    }
    items
}

/// Weighted water-filling over active root leases + eligible waiting top-level leases,
/// respecting unified queue demand (debt + blocked task head + guaranteed 1-token floor for
/// eligible waiting leases in queue order).
pub(crate) fn compute_lease_targets(w: &WorldState, queue: &[QueueId]) -> BTreeMap<LeaseId, usize> {
    let mut targets: BTreeMap<LeaseId, usize> = BTreeMap::new();
    // Active/opening root leases + waiting top-level leases participate.
    let mut participants: Vec<(u8, u64, LeaseId, usize, u32, bool)> = Vec::new();
    for (&lid, l) in &w.leases {
        if l.owner.is_some() || l.is_closing() {
            continue;
        }
        participants.push((
            l.class.rank(),
            l.seq,
            lid,
            l.want,
            l.class.weight(),
            l.is_waiting(),
        ));
        targets.insert(lid, 0);
    }
    if participants.is_empty() {
        return targets;
    }
    participants.sort_by_key(|&(rank, seq, _, _, _, _)| (rank, seq));

    // Capacity currently held by running tasks + involuntary debt + blocked task head demand.
    let task_mc: u64 = w
        .tasks
        .values()
        .filter(|t| t.grant.is_some())
        .map(|t| t.charge_mc)
        .sum();
    let task_tokens = (task_mc.div_ceil(1000)) as usize;
    let debt_tokens = (w.debt_mc.div_ceil(1000)) as usize;

    // If the first helpable queue entry is a waiting task, reserve its minimum from the lease
    // budget so idle explicit FIFO bytes get reclaimed for it. Skip unhelpable tasks: reclaiming
    // CPU tokens from active leases cannot help a task that still won't fit once drained.
    let policy = match w.config.sched {
        SchedMode::Fifo => PolicyBounds::Fifo,
        SchedMode::Easy | SchedMode::Group => PolicyBounds::EasyOrGroup,
    };
    let mut task_head_demand = 0usize;
    if let Some(&QueueId::Task(head_tid)) =
        queue.iter().find(|&&q| can_head_be_helped(w, q, policy))
    {
        let t = &w.tasks[&head_tid];
        let min_w = t.want.want.cpu_min.min(w.pool_cpus).max(1);
        task_head_demand = min_w;
    }

    let active_count = participants.iter().filter(|p| !p.5).count();
    let lease_budget = w
        .pool_cpus
        .saturating_sub(task_tokens)
        .saturating_sub(debt_tokens)
        .saturating_sub(task_head_demand)
        .max(active_count);

    let mut remaining = lease_budget;

    // Step 1: Every already-active root lease keeps its 1 implicit token (never reclaimed below 1).
    for &(_, _, lid, _, _, is_waiting) in &participants {
        if !is_waiting && remaining > 0 {
            *targets.get_mut(&lid).unwrap() = 1;
            remaining -= 1;
        }
    }

    // Step 2: Guaranteed 1-token admission floor for eligible waiting leases in queue order
    // (prevents 39-U4 weighted-target starvation!).
    for &(_, _, lid, _, _, is_waiting) in &participants {
        if is_waiting && remaining > 0 {
            *targets.get_mut(&lid).unwrap() = 1;
            remaining -= 1;
        }
    }

    // Step 3: Weighted water-filling of remaining tokens up to each lease's `want`.
    let mut open: Vec<(LeaseId, usize, u32)> = participants
        .iter()
        .filter_map(|&(_, _, lid, want, weight, _)| {
            let cur = targets[&lid];
            (cur < want).then_some((lid, want - cur, weight))
        })
        .collect();

    while remaining > 0 && !open.is_empty() {
        let wsum: u64 = open.iter().map(|&(_, _, wt)| wt as u64).sum();
        if wsum == 0 {
            break;
        }
        let capped: Vec<LeaseId> = open
            .iter()
            .filter(|&&(_, need, wt)| (need as u64) * wsum <= (remaining as u64) * (wt as u64))
            .map(|&(lid, _, _)| lid)
            .collect();
        if capped.is_empty() {
            let mut left = remaining;
            for &(lid, need, wt) in &open {
                let add = ((remaining as u64 * wt as u64 / wsum) as usize).min(need);
                *targets.get_mut(&lid).unwrap() += add;
                left -= add;
            }
            for &(lid, _, _) in &open {
                if left == 0 {
                    break;
                }
                let want = w.leases[&lid].want;
                let cur = targets.get_mut(&lid).unwrap();
                if *cur < want {
                    *cur += 1;
                    left -= 1;
                }
            }
            break;
        }
        for lid in capped {
            if let Some(pos) = open.iter().position(|x| x.0 == lid) {
                let (_, need, _) = open.remove(pos);
                *targets.get_mut(&lid).unwrap() += need;
                remaining = remaining.saturating_sub(need);
            }
        }
    }
    targets
}

/// Counts how many explicit FIFO bytes are currently in-flight in `PendingOp::TakeTokens` for `lid`.
fn in_flight_takes_for(w: &WorldState, lid: LeaseId) -> usize {
    w.pending_ops
        .values()
        .filter_map(|op| match op {
            PendingOp::TakeTokens {
                fifo_lease, max, ..
            } if *fifo_lease == lid => Some(*max),
            _ => None,
        })
        .sum()
}

/// Physically recoverable explicit bytes on a single lease (never implicit, never in-flight takes).
fn recoverable_explicit(w: &WorldState, l: &LeaseState) -> usize {
    if !l.is_active() {
        return 0;
    }
    l.issued_explicit
        .saturating_sub(in_flight_takes_for(w, l.id))
}

/// Collects all active leases belonging to `root`'s ownership subtree (children first, then root).
fn subtree_holders(w: &WorldState, root: LeaseId) -> Vec<LeaseId> {
    let mut holders = Vec::new();
    for (&lid, l) in &w.leases {
        if lid != root
            && l.is_active()
            && w.root_owner_of(OwnerId::Lease(lid)) == OwnerId::Lease(root)
        {
            holders.push(lid);
        }
    }
    holders.push(root);
    holders
}

fn task_decide_input(
    w: &WorldState,
    t: &TaskState,
    policy: PolicyBounds,
    room: SimRoom,
    behind: usize,
    guard: Option<(u64, usize, Option<usize>)>,
) -> DecideInput {
    let credit = if t.want.class == PriorityClass::Interactive {
        w.config.reserve
    } else {
        0
    };
    let (cmem_host_mb, cmem_host_per_worker_mb) = if w.books_cmem_on_host() {
        (t.want.container_mem_mb, t.want.container_mem_per_worker_mb)
    } else {
        (0, 0)
    };
    let container_budget_mb = w.container_budget_mb();
    let (cmem_vm_mb, cmem_vm_per_worker_mb) = if container_budget_mb.is_some() {
        (t.want.container_mem_mb, t.want.container_mem_per_worker_mb)
    } else {
        (0, 0)
    };
    DecideInput {
        want: t.want.want,
        policy,
        rule: w.config.charge_rule,
        nominal: w.config.cpus_nominal,
        pool: w.pool_cpus,
        credit,
        free_mc: room.free_mc,
        free_mem_mb: room.free_mem,
        mem_budget_mb: room.host_budget_mb(w),
        behind,
        hist_cap: t.want.hist_cap,
        hist_peak_mc: t.want.hist_peak_mc,
        guard_cpu_mc: guard.map(|g| g.0),
        guard_mem_mb: guard.map(|g| g.1),
        cmem_host_mb,
        cmem_host_per_worker_mb,
        cmem_vm_mb,
        cmem_vm_per_worker_mb,
        container_budget_mb,
        reserved_cmem_mb: room.reserved_cmem,
        guard_cmem_mb: guard.and_then(|g| g.2),
        run_alone: false,
    }
}

/// Use the same width, reserve and memory rules as the task admission path.
pub(super) fn a_task_fits_with_another_pool_core(w: &WorldState) -> bool {
    if w.has_run_alone_active() {
        return false;
    }
    let policy = match w.config.sched {
        SchedMode::Fifo => PolicyBounds::Fifo,
        SchedMode::Easy | SchedMode::Group => PolicyBounds::EasyOrGroup,
    };
    if w.tasks.values().any(|t| {
        if t.grant.is_some() || t.done || !container_vm_ready(w, t) {
            return false;
        }
        let lb = lowest_booking(w, t, policy);
        lb.oversize.is_some() && alone_host_helpable(w, lb) && oversize_grace_state(w, t).0
    }) {
        return false;
    }
    let room = SimRoom::from_world(w);
    w.tasks
        .values()
        .filter(|t| t.grant.is_none() && !t.done && container_vm_ready(w, t))
        .any(|t| {
            let mut input = task_decide_input(w, t, policy, room, 0, None);
            if pool::decide_mc(&input).is_some() {
                return false;
            }
            input.pool += 1;
            input.free_mc += 1000;
            pool::decide_mc(&input).is_some()
        })
}

#[derive(Clone, Copy, Debug)]
struct GrantMeta {
    decision: DecideInput,
    backfill_kind: Option<BackfillKind>,
    head_reserved_mono_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
struct RunningEnd {
    order: u8,
    done: bool,
    backfill_start_mono_ms: Option<u64>,
    past_head: Option<QueueId>,
    end_mono_ms: Option<u64>,
    id: u64,
    charge_mc: u64,
    mem_mb: usize,
    cmem_mb: usize,
}

fn build_grant_ctx(
    w: &WorldState,
    t: &TaskState,
    out: &DecideOutput,
    meta: GrantMeta,
) -> GrantContext {
    let start_wall = t
        .arrival_wall_ms
        .saturating_add(w.now_mono_ms.saturating_sub(t.arrival_mono_ms));
    let head_reserved_ms = meta.head_reserved_mono_ms.map(|res_mono| {
        let offset = (res_mono as i128) - (w.now_mono_ms as i128);
        (start_wall as i128 + offset) as i64
    });
    GrantContext {
        decision: meta.decision,
        room_cpus: out.room_cpus,
        room_mc: out.room_mc,
        mem_floor_cpus: out.mem_floor_cpus,
        share: out.share,
        cap: out.cap,
        cap_reason: out.cap_reason,
        backfill: meta.backfill_kind.is_some(),
        backfill_kind: meta.backfill_kind,
        head_reserved_ms,
        pred_ms: expected_ms(t, out.grant.cpus),
        pred_knee: predicted_knee(t, out.cap),
    }
}

/// True if `head` could fit once every running nicely task, root lease, and pending task
/// cancellation released what it holds.
///
/// Checks CPU (`w.pool_mc()`), host memory (`w.max_free_mem_if_drained_mb()`), and container VM
/// memory (`reserved_cmem == 0`). While the one-time lazy `ProbeContainerVm` op is in flight,
/// waiting helps the task so this returns `true`.
pub(super) fn can_head_be_helped(w: &WorldState, head: QueueId, policy: PolicyBounds) -> bool {
    match head {
        QueueId::Task(tid) => {
            let t = &w.tasks[&tid];
            if !container_vm_ready(w, t) {
                return true;
            }
            let inp = task_decide_input(
                w,
                t,
                policy,
                SimRoom {
                    free_mc: w.pool_mc(),
                    free_mem: w.max_free_mem_if_drained_mb(),
                    reserved_mem: 0,
                    reserved_cmem: 0,
                    avail_mem: w.max_free_mem_if_drained_mb(),
                },
                0,
                None,
            );
            pool::decide_mc(&inp).is_some()
        }
        QueueId::Lease(lid) => {
            let l = &w.leases[&lid];
            let credit_mc = if l.class == PriorityClass::Interactive {
                w.reserve_mc()
            } else {
                0
            };
            let avail_tokens = ((w.pool_mc() + credit_mc).max(0) / 1000) as usize;
            avail_tokens >= 1
        }
    }
}

fn unhelpable_mem_why(w: &WorldState, need_host_mem: usize, free_mem_mb: usize) -> String {
    let budget = w.config.mem_budget_mb;
    let outside_mb = budget.saturating_sub(w.max_free_mem_if_drained_mb());
    if w.machine.mem_pressure && w.reserved_mem_mb() > 0 {
        format!(
            "needs {need_host_mem} MB, {free_mem_mb} MB free; {outside_mb} MB of {budget} MB budget used outside nicely; memory pressure"
        )
    } else {
        format!(
            "needs {need_host_mem} MB, {free_mem_mb} MB free; {outside_mb} MB of {budget} MB budget used outside nicely"
        )
    }
}

/// Shortfall explanation for a task that cannot be helped even if every running nicely task ends.
/// Checks host-memory outside usage before transient CPU saturation so tasks admitted past the
/// unhelpable head never mask why it is waiting.
pub(super) fn unhelpable_shortfall_for_task(
    w: &WorldState,
    t: &TaskState,
    need_cpus: usize,
    need_host_mem: usize,
    need_cmem: usize,
    room: SimRoom,
) -> (BlockReason, String) {
    if need_host_mem > w.max_free_mem_if_drained_mb() {
        return (
            BlockReason::Mem,
            unhelpable_mem_why(w, need_host_mem, room.free_mem),
        );
    }
    shortfall_for_task(w, t, need_cpus, need_host_mem, need_cmem, room)
        .unwrap_or((BlockReason::Cpu, "its minimum doesn't fit".into()))
}

fn shortfall_for_task(
    w: &WorldState,
    t: &TaskState,
    need_cpus: usize,
    need_host_mem: usize,
    need_cmem: usize,
    room: SimRoom,
) -> Option<(BlockReason, String)> {
    let credit_mc = if t.want.class == PriorityClass::Interactive {
        w.reserve_mc()
    } else {
        0
    };
    let avail_mc = (room.free_mc + credit_mc).max(0) as u64;
    let need_mc = pool::charge_mc(need_cpus, t.want.hist_peak_mc, w.config.charge_rule);
    if need_mc > avail_mc {
        let free_cpus = (avail_mc / 1000) as usize;
        let shrunk = w.config.cpus_nominal.saturating_sub(w.pool_cpus);
        let shrunk_mc = (shrunk as i64) * 1000;
        let avail_at_nominal_mc = (room.free_mc + credit_mc + shrunk_mc).max(0) as u64;
        return Some(if shrunk > 0 && need_mc <= avail_at_nominal_mc {
            (
                BlockReason::CpuFeedback,
                format!(
                    "needs {need_cpus} CPUs, {free_cpus} free: CPU feedback shrank the pool {} -> {}",
                    w.config.cpus_nominal, w.pool_cpus
                ),
            )
        } else {
            (
                BlockReason::Cpu,
                format!("needs {need_cpus} CPUs, {free_cpus} free"),
            )
        });
    }
    if need_host_mem > room.free_mem {
        return Some(if need_host_mem > w.max_free_mem_if_drained_mb() {
            (
                BlockReason::Mem,
                unhelpable_mem_why(w, need_host_mem, room.free_mem),
            )
        } else if w.machine.mem_pressure && room.reserved_mem > 0 {
            (
                BlockReason::Backstop,
                format!("needs {need_host_mem} MB: memory pressure, no new memory grants"),
            )
        } else {
            (
                BlockReason::Mem,
                format!("needs {need_host_mem} MB, {} free", room.free_mem),
            )
        });
    }
    if t.want.has_container_mem() && !w.container_vm_probed {
        return Some((BlockReason::ContainerMem, "probing Docker VM memory".into()));
    }
    if let Some(container_budget) = w.container_budget_mb()
        && !container_mem_fits(Some(container_budget), room.reserved_cmem, need_cmem)
    {
        let cfree = container_budget.saturating_sub(room.reserved_cmem);
        return Some(if need_cmem > container_budget {
            let kind = OversizeKind::ContainerVm {
                asked_mb: need_cmem,
                budget_mb: container_budget,
            };
            (kind.block_reason(), kind.summary())
        } else {
            (
                BlockReason::ContainerMem,
                format!(
                    "needs {need_cmem} MB container mem, {cfree} free of {container_budget} MB"
                ),
            )
        });
    }
    None
}

fn held_reason(w: &WorldState, head: QueueId, task: TaskId, why: String) -> (BlockReason, String) {
    let head_rank = queue_class_and_run(w, head).0;
    let task_rank = w.tasks[&task].want.class.rank();
    if head_rank < task_rank {
        (
            BlockReason::Priority,
            format!("a higher class holds the head; {why}"),
        )
    } else {
        (BlockReason::Reservation, why)
    }
}

/// Why a server with `require_scope` (hold every task to a systemd scope) refuses `t` before
/// granting it, if it does.
fn scope_refusal(t: &TaskState) -> Option<&'static str> {
    if t.want.unscoped {
        Some("this task has none")
    } else if t.want.enforce.as_deref() != Some("cgroup") {
        Some(
            "this task will not run in one (macOS, NICELY_CGROUP=0, or a wrapper that believes \
             it is nested); on a host that cannot make systemd scopes every task is refused",
        )
    } else if t.peer.is_none() {
        Some("the server cannot see this task's process to check its scope")
    } else {
        None
    }
}

/// Pure Layer 3 projection: computes a fresh `SchedulePlan` from immutable `&WorldState`.
pub fn project_schedule(w: &WorldState, delta: &WorldDelta) -> SchedulePlan {
    let mut plan = SchedulePlan::default();
    if w.lifecycle != crate::engine::world::ServerLifecycle::Running {
        return plan;
    }

    let raw_queue = unified_queue(w);
    let sched_policy = match w.config.sched {
        SchedMode::Fifo => PolicyBounds::Fifo,
        SchedMode::Easy | SchedMode::Group => PolicyBounds::EasyOrGroup,
    };

    // Hard-ceiling refusal: if a waiting task's lowest-width host booking exceeds the host's hard
    // memory ceiling, running alone would be OOM-killed for certain. Refuse immediately.
    let mut queue = Vec::with_capacity(raw_queue.len());
    for q in raw_queue {
        if let QueueId::Task(tid) = q
            && w.config.require_scope
            && let Some(why) = scope_refusal(&w.tasks[&tid])
        {
            plan.task_refusals.push((
                tid,
                format!("{}: {why}", crate::engine::wire::SCOPE_REQUIRED),
            ));
            continue;
        }
        // Only top-level leases queue here; one inside a task lives in that task's scope.
        if let QueueId::Lease(lid) = q
            && w.config.require_scope
        {
            plan.lease_refusals.push((
                lid,
                format!(
                    "{}: this jobserver lease is not inside a scoped task",
                    crate::engine::wire::SCOPE_REQUIRED
                ),
            ));
            continue;
        }
        if let QueueId::Task(tid) = q
            && let Some(ceiling) = w.machine.mem_ceiling_mb.filter(|&c| c > 0)
        {
            let t = &w.tasks[&tid];
            let lb = lowest_booking(w, t, sched_policy);
            if lb.asked_host_mb > ceiling {
                plan.task_refusals.push((
                    tid,
                    format!(
                        "needs {} MB at lowest width, exceeds this host's {ceiling} MB memory ceiling",
                        lb.asked_host_mb
                    ),
                ));
                continue;
            }
        }
        queue.push(q);
    }

    plan.queue_order = queue.clone();
    let targets = compute_lease_targets(w, &queue);

    // Track simulated free capacity as we plan admissions within this step.
    let mut room = SimRoom::from_world(w);

    // ------------------------------------------------------------------
    // Sub-pass 0a: Queue-first settlement of taken bytes (ADR §3 P1 #3).
    // ------------------------------------------------------------------
    // Remember the tokens in transit are still charged to the root (`root_charge_mc`), so
    // `subtree_tokens(root)` already reflects `current_held + in_transit_n`!
    let mut planned_child_puts: BTreeMap<LeaseId, usize> = BTreeMap::new();
    let mut funded_children = BTreeSet::new();
    for &(owner_lid, purpose, n) in &delta.taken_for_routing {
        let root_id = w.root_owner_of(OwnerId::Lease(owner_lid));
        let owner_live = w
            .leases
            .get(&owner_lid)
            .is_some_and(|ol| ol.is_active() && !ol.done && !ol.cancelled);
        if !owner_live {
            if let OwnerId::Lease(root_lid) = root_id
                && let Some(rl) = w.leases.get(&root_lid)
            {
                let refund_mc = rl.root_charge_mc.min((n as u64) * 1000);
                let refund_toks = (refund_mc / 1000) as usize;
                if refund_toks > 0 {
                    plan.routed_takes.push(RoutedTakeAction::ReturnToPool {
                        from: owner_lid,
                        n: refund_toks,
                    });
                    room.free_mc += (refund_toks as i64) * 1000;
                }
            }
            continue;
        }
        let mut to_child = n;
        if let OwnerId::Lease(root_lid) = root_id {
            let projected_total = w.subtree_tokens(root_lid);
            let target = targets.get(&root_lid).copied().unwrap_or(1).max(1);
            if projected_total > target {
                let excess = (projected_total - target).min(n);
                if excess > 0 {
                    plan.routed_takes.push(RoutedTakeAction::ReturnToPool {
                        from: owner_lid,
                        n: excess,
                    });
                    room.free_mc += (excess as i64) * 1000;
                    to_child -= excess;
                }
            }
        }
        if to_child > 0 {
            match purpose {
                TakePurpose::TransferToChild { child } => {
                    if let Some(cl) = w.leases.get(&child)
                        && cl.is_active()
                    {
                        let cur = w.committed_tokens_for(child)
                            + planned_child_puts.get(&child).copied().unwrap_or(0);
                        let send = to_child.min(cl.want.saturating_sub(cur));
                        if send > 0 {
                            plan.routed_takes.push(RoutedTakeAction::PutToChild {
                                owner: owner_lid,
                                child,
                                n: send,
                            });
                            *planned_child_puts.entry(child).or_default() += send;
                        }
                        let rem = to_child.saturating_sub(send);
                        if rem > 0 {
                            if w.leases.get(&owner_lid).is_some_and(|ol| ol.is_active()) {
                                plan.routed_takes.push(RoutedTakeAction::ReturnToOwner {
                                    owner: owner_lid,
                                    n: rem,
                                });
                            } else if matches!(root_id, OwnerId::Lease(_)) {
                                plan.routed_takes.push(RoutedTakeAction::ReturnToPool {
                                    from: owner_lid,
                                    n: rem,
                                });
                                room.free_mc += (rem as i64) * 1000;
                            }
                        }
                    } else if w.leases.get(&owner_lid).is_some_and(|ol| ol.is_active()) {
                        plan.routed_takes.push(RoutedTakeAction::ReturnToOwner {
                            owner: owner_lid,
                            n: to_child,
                        });
                    } else if matches!(root_id, OwnerId::Lease(_)) {
                        plan.routed_takes.push(RoutedTakeAction::ReturnToPool {
                            from: owner_lid,
                            n: to_child,
                        });
                        room.free_mc += (to_child as i64) * 1000;
                    }
                }
                TakePurpose::FundChildImplicit { child } => {
                    if w.leases.get(&child).is_some_and(|cl| cl.is_waiting())
                        && funded_children.insert(child)
                    {
                        plan.routed_takes.push(RoutedTakeAction::FundChildImplicit {
                            owner: owner_lid,
                            child,
                        });
                        let rem = to_child.saturating_sub(1);
                        if rem > 0 {
                            if w.leases.get(&owner_lid).is_some_and(|ol| ol.is_active()) {
                                plan.routed_takes.push(RoutedTakeAction::ReturnToOwner {
                                    owner: owner_lid,
                                    n: rem,
                                });
                            } else if matches!(root_id, OwnerId::Lease(_)) {
                                plan.routed_takes.push(RoutedTakeAction::ReturnToPool {
                                    from: owner_lid,
                                    n: rem,
                                });
                                room.free_mc += (rem as i64) * 1000;
                            }
                        }
                    } else if w.leases.get(&owner_lid).is_some_and(|ol| ol.is_active()) {
                        plan.routed_takes.push(RoutedTakeAction::ReturnToOwner {
                            owner: owner_lid,
                            n: to_child,
                        });
                    } else if matches!(root_id, OwnerId::Lease(_)) {
                        plan.routed_takes.push(RoutedTakeAction::ReturnToPool {
                            from: owner_lid,
                            n: to_child,
                        });
                        room.free_mc += (to_child as i64) * 1000;
                    }
                }
                TakePurpose::RestoreToOwner => {
                    plan.routed_takes.push(RoutedTakeAction::ReturnToOwner {
                        owner: owner_lid,
                        n: to_child,
                    });
                }
                TakePurpose::ReclaimToPool => {}
            }
        }
    }

    // ------------------------------------------------------------------
    // Sub-pass 0b: Nested owner-local admissions (implicit lending + legacy task borrow).
    // ------------------------------------------------------------------
    for (&plid, pl) in &w.leases {
        if !pl.is_eligible_owner() {
            continue;
        }
        let mut implicit_free = pl.implicit == ImplicitSlot::SelfHeld;
        let mut avail_explicit = recoverable_explicit(w, pl);
        let mut armed = pl.taker_armed.is_some();

        for &clid in &pl.local_queue {
            let Some(cl) = w.leases.get(&clid) else {
                continue;
            };
            if !cl.is_waiting() || funded_children.contains(&clid) {
                continue;
            }
            if implicit_free {
                plan.lease_admits.push(PlannedLeaseAdmit {
                    lease: clid,
                    kind: LeaseAdmitKind::BorrowLeaseImplicit { parent: plid },
                });
                implicit_free = false;
                if cl.want > 1 && avail_explicit > 0 && !armed {
                    let want_extra = (cl.want - 1).min(avail_explicit);
                    plan.takes.push(PlannedTake {
                        fifo_lease: plid,
                        accounting_owner: plid,
                        purpose: TakePurpose::TransferToChild { child: clid },
                        max: want_extra,
                    });
                    avail_explicit -= want_extra;
                    armed = true;
                }
            } else if avail_explicit > 0 && !armed {
                // Multi-token owner funds a 2nd child's implicit slot from an explicit FIFO byte.
                plan.takes.push(PlannedTake {
                    fifo_lease: plid,
                    accounting_owner: plid,
                    purpose: TakePurpose::FundChildImplicit { child: clid },
                    max: 1,
                });
                avail_explicit -= 1;
                armed = true;
            }
        }

        // Also arm TransferToChild for an already-active child that still wants more tokens from pl.
        if !armed && avail_explicit > 0 {
            for (&clid, cl) in &w.leases {
                if cl.owner == Some(OwnerId::Lease(plid)) && cl.is_active() {
                    let cur = w.committed_tokens_for(clid)
                        + planned_child_puts.get(&clid).copied().unwrap_or(0);
                    if cur < cl.want {
                        let need = (cl.want - cur).min(avail_explicit);
                        plan.takes.push(PlannedTake {
                            fifo_lease: plid,
                            accounting_owner: plid,
                            purpose: TakePurpose::TransferToChild { child: clid },
                            max: need,
                        });
                        break;
                    }
                }
            }
        }
    }

    // Legacy v0.4.1 `nicely run` inside a governed task owner: back integer commitment at lend time.
    for (&ptid, pt) in &w.tasks {
        let Some(grant) = pt.grant else { continue };
        if !pt.is_eligible_owner() {
            continue;
        }
        let mut remaining_slots = grant.cpus.saturating_sub(pt.legacy_lent_total());
        let mut simulated_task_charge = pt.charge_mc;
        for &clid in &pt.local_queue {
            if remaining_slots == 0 {
                break;
            }
            let Some(cl) = w.leases.get(&clid) else {
                continue;
            };
            if !cl.is_waiting() {
                continue;
            }
            let give = cl.want.min(remaining_slots).max(1);
            if give > remaining_slots {
                break;
            }
            let new_lent_total = (grant.cpus - remaining_slots) + give;
            let needed_charge = ((new_lent_total as u64) * 1000).min((grant.cpus as u64) * 1000);
            if needed_charge > simulated_task_charge {
                room.free_mc -= (needed_charge - simulated_task_charge) as i64;
                simulated_task_charge = needed_charge;
            }
            remaining_slots -= give;
            plan.lease_admits.push(PlannedLeaseAdmit {
                lease: clid,
                kind: LeaseAdmitKind::BorrowTaskSlots {
                    parent: ptid,
                    tokens: give,
                },
            });
        }
    }

    // ------------------------------------------------------------------
    // Sub-pass 1: Unified Reclaim (across parents AND nested children).
    // ------------------------------------------------------------------
    let queue_needy = w.debt_mc > 0
        || queue
            .iter()
            .any(|&q| can_head_be_helped(w, q, sched_policy))
        || w.leases.values().any(|l| {
            l.owner.is_none()
                && !l.is_closing()
                && w.subtree_tokens(l.id) < targets.get(&l.id).copied().unwrap_or(0)
        });
    if queue_needy {
        for (&root_lid, &target) in &targets {
            let Some(root_l) = w.leases.get(&root_lid) else {
                continue;
            };
            if root_l.owner.is_some() || !root_l.is_active() {
                continue;
            }
            let held = w.subtree_tokens(root_lid);
            let floor_target = target.max(1);
            if held <= floor_target {
                continue;
            }
            let mut need_reclaim = held - floor_target;
            for holder_id in subtree_holders(w, root_lid) {
                if need_reclaim == 0 {
                    break;
                }
                let h = &w.leases[&holder_id];
                // Do not double-arm a holder that already got a take planned above.
                let already_planned = plan.takes.iter().any(|tk| tk.fifo_lease == holder_id);
                if already_planned || h.taker_armed.is_some() {
                    continue;
                }
                let rec = recoverable_explicit(w, h);
                if rec > 0 {
                    let take_n = rec.min(need_reclaim);
                    plan.takes.push(PlannedTake {
                        fifo_lease: holder_id,
                        accounting_owner: holder_id,
                        purpose: TakePurpose::ReclaimToPool,
                        max: take_n,
                    });
                    need_reclaim -= take_n;
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // Sub-pass 2: Unified Queue Walk (run-alone exclusivity, draining oversize head,
    //             then FIFO vs. EASY / group).
    // ------------------------------------------------------------------
    let mut grow_cap_mc: Option<u64> = None; // None = unlimited (no blocked head); Some(c) = cap.
    if w.has_run_alone_active() {
        let alone_end_mono_ms = w.tasks.values().find_map(|t| {
            let g = t.grant.filter(|_| t.run_alone())?;
            t.start_mono_ms
                .zip(expected_ms(t, g.cpus))
                .map(|(st, d)| st.saturating_add(d))
        });
        block_remaining_behind_alone(
            w,
            &queue,
            sched_policy,
            w.active_run_alone_kind(),
            alone_end_mono_ms,
            room,
            &mut plan,
        );
        grow_cap_mc = Some(0);
    } else if let Some((drain_idx, drain_tid, drain_lb, drain_kind)) =
        queue.iter().enumerate().find_map(|(idx, &q)| {
            let QueueId::Task(tid) = q else {
                return None;
            };
            let t = &w.tasks[&tid];
            if !container_vm_ready(w, t) {
                return None;
            }
            let lb = lowest_booking(w, t, sched_policy);
            let kind = lb.oversize?;
            (alone_host_helpable(w, lb) && oversize_grace_state(w, t).0)
                .then_some((idx, tid, lb, kind))
        })
    {
        // Promote the draining oversize task to the front of queue_order so status/WAIT show it
        // as position #1.
        let mut ordered = queue.clone();
        let entry = ordered.remove(drain_idx);
        ordered.insert(0, entry);
        plan.queue_order = ordered.clone();

        let dt = &w.tasks[&drain_tid];
        if !try_run_alone(
            w,
            dt,
            sched_policy,
            drain_lb,
            &ordered[1..],
            &mut room,
            &mut plan,
        ) {
            // Draining head (L7 blocking): admit nothing and allow no Grow until everything
            // running ends, then this oversize job runs alone.
            plan.blocked
                .insert(drain_tid, oversize_wait_reason(w, dt, drain_kind));
            plan.head = Some(HeadView {
                id: QueueId::Task(drain_tid),
                reservation_mono_ms: None,
                need_cpus: drain_lb.cpus,
                need_mem: drain_lb.asked_host_mb,
            });
            for &later in &ordered[1..] {
                if let QueueId::Task(ltid) = later {
                    if oversize_block(w, ltid, sched_policy, room, &mut plan) {
                        continue;
                    }
                    let lt = &w.tasks[&ltid];
                    let lb = lowest_booking(w, lt, sched_policy);
                    let b = match shortfall_for_task(
                        w,
                        lt,
                        lb.cpus,
                        lb.asked_host_mb,
                        lb.asked_cmem_vm_mb,
                        room,
                    ) {
                        Some(r) => r,
                        None => held_reason(
                            w,
                            QueueId::Task(drain_tid),
                            ltid,
                            "draining for an oversize job".into(),
                        ),
                    };
                    plan.blocked.insert(ltid, b);
                }
            }
        }
        grow_cap_mc = Some(0);
    } else {
        match w.config.sched {
            SchedMode::Fifo => {
                plan_fifo_walk(w, &queue, &targets, &mut room, &mut plan, &mut grow_cap_mc);
            }
            SchedMode::Easy | SchedMode::Group => {
                plan_easy_walk(w, &queue, &targets, &mut room, &mut plan, &mut grow_cap_mc);
            }
        }
    }

    // ------------------------------------------------------------------
    // Sub-pass 3: Grow (already-running root leases only, after queue walk, respecting head cap).
    // ------------------------------------------------------------------
    let mut grow_room_mc = room.free_mc.max(0) as u64;
    if let Some(cap) = grow_cap_mc {
        grow_room_mc = grow_room_mc.min(cap);
    }
    let mut grow_tokens = (grow_room_mc / 1000) as usize;
    if grow_tokens > 0 {
        let mut active_roots: Vec<(u8, u64, LeaseId)> = w
            .leases
            .values()
            .filter(|l| l.owner.is_none() && l.is_active())
            .map(|l| (l.class.rank(), l.seq, l.id))
            .collect();
        active_roots.sort_unstable();

        // Pass 1: bring active roots up to their fair target; Pass 2: beyond share up to `want`.
        for beyond_share in [false, true] {
            if grow_tokens == 0 {
                break;
            }
            if beyond_share
                && active_roots.iter().any(|&(_, _, lid)| {
                    w.subtree_tokens(lid) < targets.get(&lid).copied().unwrap_or(0)
                })
            {
                break;
            }
            for &(_, _, lid) in &active_roots {
                if grow_tokens == 0 {
                    break;
                }
                let l = &w.leases[&lid];
                let cur = w.subtree_tokens(lid);
                let goal = if beyond_share {
                    l.want
                } else {
                    targets.get(&lid).copied().unwrap_or(l.want).min(l.want)
                };
                if cur < goal {
                    let add = (goal - cur).min(grow_tokens);
                    plan.puts.push(PlannedPut {
                        target: lid,
                        source: TokenSource::PoolRoot(lid),
                        n: add,
                    });
                    grow_tokens -= add;
                }
            }
        }
    }

    plan
}

/// Layer 3b — Explicit Commit: synchronously applies `SchedulePlan` commitments into `WorldState`
/// before Layer 4 dispatches effects (ADR §1 P1 #1).
pub fn commit_plan(w: &mut WorldState, plan: &SchedulePlan) -> CommitDelta {
    let mut cdelta = CommitDelta::default();
    let now = w.now_mono_ms;

    // 1. Charge wait_by for all currently waiting tasks before updating grants/blocks.
    for t in w.tasks.values_mut() {
        if t.grant.is_none() {
            let prev_reason = t.last_blocked.as_ref().map(|b| b.0);
            t.wait.charge(prev_reason, now);
        }
    }

    // 2. Commit routed takes.
    for action in &plan.routed_takes {
        match *action {
            RoutedTakeAction::ReturnToPool { from, n } => {
                w.reclaim_lease_tokens(from, n);
            }
            RoutedTakeAction::PutToChild { owner, child, n } => {
                let put_op = w.alloc_op();
                w.pending_ops.insert(
                    put_op,
                    PendingOp::PutTokens {
                        target: child,
                        source: TokenSource::BorrowedFrom(OwnerId::Lease(owner)),
                        requested: n,
                        is_initial_setup: false,
                    },
                );
                cdelta.put_tokens.push((put_op, child, n));
            }
            RoutedTakeAction::FundChildImplicit { owner, child } => {
                if let Some(ol) = w.leases.get_mut(&owner) {
                    ol.lent_implicit_from_explicit.insert(child);
                    ol.local_queue.retain(|&id| id != child);
                }
                let mk_op = w.alloc_op();
                w.pending_ops.insert(
                    mk_op,
                    PendingOp::MakeFifo {
                        lease: child,
                        tokens: 1,
                    },
                );
                if let Some(cl) = w.leases.get_mut(&child) {
                    cl.phase = LeasePhase::Opening {
                        op: mk_op,
                        target_tokens: 1,
                    };
                }
                cdelta.make_fifos.push((mk_op, child, 1));
            }
            RoutedTakeAction::ReturnToOwner { owner, n } => {
                let put_op = w.restore_fifo_tokens(owner, n);
                cdelta.put_tokens.push((put_op, owner, n));
            }
        }
    }

    // 2b. Commit hard-ceiling task refusals (remove immediately so refused tasks don't stay idle/queued).
    for (tid, message) in &plan.task_refusals {
        if let Some(mut t) = w.tasks.remove(tid) {
            for other in w.tasks.values_mut() {
                if other.past_head == Some(QueueId::Task(*tid)) {
                    other.past_head = None;
                }
            }
            let reason = t.last_blocked.as_ref().map(|b| b.0);
            t.wait.charge(reason, now);
            let conn = t.conn;
            cdelta.refused_tasks.push((conn, message.clone(), t));
        }
    }
    // A refused lease is still waiting: it holds no tokens, FIFO or charge.
    for (lid, message) in &plan.lease_refusals {
        if let Some(l) = w.leases.remove(lid) {
            for other in w.tasks.values_mut() {
                if other.past_head == Some(QueueId::Lease(*lid)) {
                    other.past_head = None;
                }
            }
            cdelta.refused_leases.push((l.conn, message.clone()));
        }
    }

    // 3. Commit task admissions.
    let prev_host_budget = w.host_mem_budget_mb();
    let mut admitted_unmeasured = false;
    for adm in &plan.task_admits {
        if let Some(t) = w.tasks.get_mut(&adm.task) {
            t.grant = Some(adm.grant);
            t.cmem_host_mb = adm.cmem_host_mb;
            t.cmem_vm_mb = adm.cmem_vm_mb;
            t.alone_kind = adm.alone;
            t.charge_mc = adm.charge_mc;
            t.start_mono_ms = Some(now);
            t.grant_ctx = Some(adm.ctx.clone());
            t.last_blocked = None;
            t.past_head = adm.past_head;
            if t.want.unscoped {
                w.unscoped_total += 1;
            }
            if t.want.unmeasured {
                t.daemon_base_mb = w.machine.daemon_mem_mb;
                t.daemon_anon_base_mb = w.machine.daemon_anon_mb;
                admitted_unmeasured = true;
            }
            let conn = t.conn;
            cdelta.granted_tasks.push(GrantedTask {
                conn,
                task: adm.task,
                grant: adm.grant,
                cmem_host_mb: adm.cmem_host_mb,
                cmem_vm_mb: adm.cmem_vm_mb,
                alone: adm.alone,
                asked_client_mb: adm.asked_client_mb,
                ahead_of: adm.ahead_of,
            });
        }
        // Clear any `past_head` on other running tasks that referenced this newly started task.
        for other in w.tasks.values_mut() {
            if other.past_head == Some(QueueId::Task(adm.task)) {
                other.past_head = None;
            }
        }
    }
    if w.host_mem_budget_mb() < prev_host_budget {
        w.sync_host_mem_debt();
    }
    if admitted_unmeasured {
        let active_unmeasured = w
            .tasks
            .values()
            .filter(|t| t.grant.is_some() && !t.done && t.want.unmeasured)
            .count();
        for t in w.tasks.values_mut() {
            if t.grant.is_some() && !t.done && t.want.unmeasured {
                t.daemon_shared_max = t.daemon_shared_max.max(active_unmeasured);
            }
        }
    }

    // 4. Commit lease admissions (with pending capacity claims & OpIds before dispatch!).
    for ladm in &plan.lease_admits {
        let tokens = match ladm.kind {
            LeaseAdmitKind::Root { tokens } => tokens,
            LeaseAdmitKind::BorrowLeaseImplicit { .. } => 1,
            LeaseAdmitKind::BorrowTaskSlots { tokens, .. } => tokens,
        };
        let mk_op = w.alloc_op();
        w.pending_ops.insert(
            mk_op,
            PendingOp::MakeFifo {
                lease: ladm.lease,
                tokens,
            },
        );
        match ladm.kind {
            LeaseAdmitKind::Root { tokens } => {
                if let Some(l) = w.leases.get_mut(&ladm.lease) {
                    l.root_charge_mc = (tokens as u64) * 1000;
                    l.phase = LeasePhase::Opening {
                        op: mk_op,
                        target_tokens: tokens,
                    };
                }
            }
            LeaseAdmitKind::BorrowLeaseImplicit { parent } => {
                if let Some(pl) = w.leases.get_mut(&parent) {
                    pl.implicit = ImplicitSlot::LentTo(ladm.lease);
                    pl.local_queue.retain(|&id| id != ladm.lease);
                }
                if let Some(l) = w.leases.get_mut(&ladm.lease) {
                    l.root_charge_mc = 0;
                    l.phase = LeasePhase::Opening {
                        op: mk_op,
                        target_tokens: 1,
                    };
                }
            }
            LeaseAdmitKind::BorrowTaskSlots { parent, tokens } => {
                if let Some(pt) = w.tasks.get_mut(&parent) {
                    *pt.legacy_children.entry(ladm.lease).or_default() += tokens;
                    pt.local_queue.retain(|&id| id != ladm.lease);
                    // Conservation: back integer commitment at lending time!
                    if let Some(g) = pt.grant {
                        let lent = pt.legacy_lent_total();
                        let needed = ((lent as u64) * 1000).min((g.cpus as u64) * 1000);
                        if needed > pt.charge_mc {
                            pt.charge_mc = needed;
                        }
                    }
                }
                if let Some(l) = w.leases.get_mut(&ladm.lease) {
                    l.root_charge_mc = 0;
                    l.phase = LeasePhase::Opening {
                        op: mk_op,
                        target_tokens: tokens,
                    };
                }
                w.sync_debt_after_involuntary();
            }
        }
        // Clear any `past_head` on running tasks that referenced this newly started lease.
        for other in w.tasks.values_mut() {
            if other.past_head == Some(QueueId::Lease(ladm.lease)) {
                other.past_head = None;
            }
        }
        cdelta.make_fifos.push((mk_op, ladm.lease, tokens));
    }

    // 5. Commit TakeTokens (reclaim & transfer) with OpIds.
    for tk in &plan.takes {
        let op = w.alloc_op();
        w.pending_ops.insert(
            op,
            PendingOp::TakeTokens {
                fifo_lease: tk.fifo_lease,
                accounting_owner: tk.accounting_owner,
                purpose: tk.purpose,
                max: tk.max,
            },
        );
        if let Some(l) = w.leases.get_mut(&tk.fifo_lease) {
            l.taker_armed = Some(op);
        }
        cdelta.take_tokens.push((op, tk.fifo_lease, tk.max));
    }

    // 6. Commit Grow PutTokens with OpIds and immediate root charge commitment!
    for put in &plan.puts {
        let op = w.alloc_op();
        w.pending_ops.insert(
            op,
            PendingOp::PutTokens {
                target: put.target,
                source: put.source,
                requested: put.n,
                is_initial_setup: false,
            },
        );
        if let TokenSource::PoolRoot(root_lid) = put.source
            && let Some(rl) = w.leases.get_mut(&root_lid)
        {
            rl.root_charge_mc = rl.root_charge_mc.saturating_add((put.n as u64) * 1000);
        }
        cdelta.put_tokens.push((op, put.target, put.n));
    }

    // 7. Update blocked reasons for waiting tasks.
    for (&tid, reason) in &plan.blocked {
        if let Some(t) = w.tasks.get_mut(&tid)
            && t.grant.is_none()
        {
            t.last_blocked = Some(reason.clone());
        }
    }

    cdelta
}
