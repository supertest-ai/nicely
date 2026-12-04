//! Layer 3 — Pure Scheduling & Policy Projection + Commit (ADR 0001 §1, §3, §4).
//!
//! `project_schedule` takes `&WorldState` (immutable!) and computes a fresh `SchedulePlan`
//! on every step. Nothing derived (`head`, `reservation`, `guards`, `spares`, `waits_for`)
//! is ever carried in `WorldState`. Immediately after projection, `commit_plan` applies the
//! plan's commitments (grants, pending `OpId`s, `past_head`, `GrantContext`, `wait_by`)
//! synchronously inside `step_batch` before Layer 4 emits effects.
use std::cmp::Reverse;
use std::collections::BTreeMap;

use crate::engine::types::{
    BackfillKind, BlockReason, ConnId, LeaseId, OpId, OwnerId, PriorityClass, QueueId, RunId,
    SchedMode, TaskId,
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
    pub charge_mc: u64,
    pub ctx: GrantContext,
    pub ahead_of: Option<QueueId>,
    pub past_head: Option<QueueId>,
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
    ReturnToPool { root: LeaseId, n: usize },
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
    pub task_admits: Vec<PlannedTaskAdmit>,
    pub lease_admits: Vec<PlannedLeaseAdmit>,
    pub takes: Vec<PlannedTake>,
    pub puts: Vec<PlannedPut>,
    pub blocked: BTreeMap<TaskId, (BlockReason, String)>,
}

/// Committed transitions produced by `commit_plan`, consumed by Layer 4 to emit effects.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CommitDelta {
    pub granted_tasks: Vec<(ConnId, TaskId, Grant, Option<QueueId>)>,
    pub make_fifos: Vec<(OpId, LeaseId, usize)>,
    pub take_tokens: Vec<(OpId, LeaseId, usize)>,
    pub put_tokens: Vec<(OpId, LeaseId, usize)>,
}

#[derive(Clone, Copy, Debug)]
struct Guard {
    shadow_mono_ms: Option<u64>,
    spare_mc: u64,
    spare_mem: usize,
    unused_mc: u64,
    unused_mem: usize,
}

fn task_run_id(t: &TaskState) -> RunId {
    RunId(if t.want.group.is_empty() {
        format!("task-{}", t.id.0)
    } else {
        t.want.group.clone()
    })
}

fn task_run_arrival(w: &WorldState, t: &TaskState) -> u64 {
    w.runs.get(&task_run_id(t)).map_or(t.seq, |r| r.first_seq)
}

fn queue_class_and_run(w: &WorldState, q: QueueId) -> (u8, u64) {
    match q {
        QueueId::Task(tid) => {
            let t = &w.tasks[&tid];
            (t.want.class.rank(), task_run_arrival(w, t))
        }
        QueueId::Lease(lid) => {
            let l = &w.leases[&lid];
            (l.class.rank(), l.seq)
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
                QueueId::Task(tid) => {
                    let t = &w.tasks[&tid];
                    let est = if t.want.est_ms == 0 {
                        u64::MAX
                    } else {
                        t.want.est_ms
                    };
                    (
                        t.want.class.rank(),
                        task_run_arrival(w, t),
                        Reverse(est),
                        t.seq,
                    )
                }
                QueueId::Lease(lid) => {
                    let l = &w.leases[&lid];
                    (l.class.rank(), l.seq, Reverse(u64::MAX), l.seq)
                }
            });
        }
        SchedMode::Fifo | SchedMode::Easy => {
            items.sort_by_key(|&q| match q {
                QueueId::Task(tid) => {
                    let t = &w.tasks[&tid];
                    (t.want.class.rank(), t.seq)
                }
                QueueId::Lease(lid) => {
                    let l = &w.leases[&lid];
                    (l.class.rank(), l.seq)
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

    // If the queue head is a waiting task (or tasks ahead of leases need tokens), reserve their
    // minimum from the lease budget so idle explicit FIFO bytes get reclaimed for the task queue!
    let mut task_head_demand = 0usize;
    if let Some(&QueueId::Task(head_tid)) = queue.first() {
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
    free_mc: i64,
    free_mem_mb: usize,
    behind: usize,
    guard: Option<(u64, usize)>,
) -> DecideInput {
    let credit = if t.want.class == PriorityClass::Interactive {
        w.config.reserve
    } else {
        0
    };
    DecideInput {
        want: t.want.want,
        policy,
        rule: w.config.charge_rule,
        nominal: w.config.cpus_nominal,
        pool: w.pool_cpus,
        credit,
        free_mc,
        free_mem_mb,
        mem_budget_mb: w.config.mem_budget_mb,
        behind,
        hist_cap: t.want.hist_cap,
        hist_peak_mc: t.want.hist_peak_mc,
        guard_cpu_mc: guard.map(|g| g.0),
        guard_mem_mb: guard.map(|g| g.1),
    }
}

#[derive(Clone, Copy, Debug)]
struct GrantMeta {
    free_mc_at_grant: i64,
    behind: usize,
    mem_room_mb: usize,
    backfill_kind: Option<BackfillKind>,
    head_reserved_mono_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
struct RunningEnd {
    order: u8,
    past_head: Option<QueueId>,
    end_mono_ms: Option<u64>,
    id: u64,
    charge_mc: u64,
    mem_mb: usize,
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
        pool_at_grant: w.pool_cpus,
        free_at_grant: meta.free_mc_at_grant / 1000,
        free_mc_at_grant: meta.free_mc_at_grant,
        behind: meta.behind,
        room_cpus: out.room_cpus,
        room_mc: out.room_mc,
        mem_room_mb: meta.mem_room_mb,
        mem_budget_mb: w.config.mem_budget_mb,
        mem_floor_cpus: out.mem_floor_cpus,
        share: out.share,
        cap: out.cap,
        cap_reason: out.cap_reason,
        backfill: meta.backfill_kind.is_some(),
        backfill_kind: meta.backfill_kind,
        head_reserved_ms,
        hist_peak_mc: t.want.hist_peak_mc,
        initial_charge_mc: out.charge_mc,
        charge_rule: w.config.charge_rule,
        pred_ms: expected_ms(t, out.grant.cpus),
        pred_knee: predicted_knee(t, out.cap),
        clamped: out.clamped,
    }
}

fn shortfall_for_task(
    w: &WorldState,
    t: &TaskState,
    need: Grant,
    free_mc: i64,
    free_mem_mb: usize,
) -> Option<(BlockReason, String)> {
    let credit_mc = if t.want.class == PriorityClass::Interactive {
        w.reserve_mc()
    } else {
        0
    };
    let avail_mc = (free_mc + credit_mc).max(0) as u64;
    let need_mc = pool::charge_mc(need.cpus, t.want.hist_peak_mc, w.config.charge_rule);
    if need_mc > avail_mc {
        let free_cpus = (avail_mc / 1000) as usize;
        let shrunk = w.config.cpus_nominal.saturating_sub(w.pool_cpus);
        let shrunk_mc = (shrunk as u64) * 1000;
        return Some(if shrunk > 0 && need_mc <= avail_mc + shrunk_mc {
            (
                BlockReason::Backstop,
                format!(
                    "needs {} CPUs, {free_cpus} free: CPU feedback shrank the pool {} -> {}",
                    need.cpus, w.config.cpus_nominal, w.pool_cpus
                ),
            )
        } else {
            (
                BlockReason::Cpu,
                format!("needs {} CPUs, {free_cpus} free", need.cpus),
            )
        });
    }
    if need.mem > free_mem_mb {
        return Some(if w.machine.mem_pressure && w.reserved_mem_mb() > 0 {
            (
                BlockReason::Backstop,
                format!(
                    "needs {} MB: memory pressure, no new memory grants",
                    need.mem
                ),
            )
        } else {
            (
                BlockReason::Mem,
                format!("needs {} MB, {free_mem_mb} free", need.mem),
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

/// Pure Layer 3 projection: computes a fresh `SchedulePlan` from immutable `&WorldState`.
pub fn project_schedule(w: &WorldState, delta: &WorldDelta) -> SchedulePlan {
    let mut plan = SchedulePlan::default();
    if w.lifecycle != crate::engine::world::ServerLifecycle::Running {
        return plan;
    }

    let queue = unified_queue(w);
    plan.queue_order = queue.clone();
    let targets = compute_lease_targets(w, &queue);

    // Track simulated free capacity as we plan admissions within this step.
    let mut sim_free_mc = w.free_mc();
    let mut sim_free_mem = w.free_mem_mb();

    // ------------------------------------------------------------------
    // Sub-pass 0a: Queue-first settlement of taken bytes (ADR §3 P1 #3).
    // ------------------------------------------------------------------
    // Remember `owner.in_transit_tokens` is STILL charged to the root (`root_charge_mc`), so
    // `subtree_tokens(root)` already reflects `current_held + in_transit_n`!
    let mut planned_child_puts: BTreeMap<LeaseId, usize> = BTreeMap::new();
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
                        root: root_lid,
                        n: refund_toks,
                    });
                    sim_free_mc += (refund_toks as i64) * 1000;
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
                        root: root_lid,
                        n: excess,
                    });
                    sim_free_mc += (excess as i64) * 1000;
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
                            } else if let OwnerId::Lease(root_lid) = root_id {
                                plan.routed_takes.push(RoutedTakeAction::ReturnToPool {
                                    root: root_lid,
                                    n: rem,
                                });
                                sim_free_mc += (rem as i64) * 1000;
                            }
                        }
                    } else if w.leases.get(&owner_lid).is_some_and(|ol| ol.is_active()) {
                        plan.routed_takes.push(RoutedTakeAction::ReturnToOwner {
                            owner: owner_lid,
                            n: to_child,
                        });
                    } else if let OwnerId::Lease(root_lid) = root_id {
                        plan.routed_takes.push(RoutedTakeAction::ReturnToPool {
                            root: root_lid,
                            n: to_child,
                        });
                        sim_free_mc += (to_child as i64) * 1000;
                    }
                }
                TakePurpose::FundChildImplicit { child } => {
                    if w.leases.get(&child).is_some_and(|cl| cl.is_waiting()) {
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
                            } else if let OwnerId::Lease(root_lid) = root_id {
                                plan.routed_takes.push(RoutedTakeAction::ReturnToPool {
                                    root: root_lid,
                                    n: rem,
                                });
                                sim_free_mc += (rem as i64) * 1000;
                            }
                        }
                    } else if w.leases.get(&owner_lid).is_some_and(|ol| ol.is_active()) {
                        plan.routed_takes.push(RoutedTakeAction::ReturnToOwner {
                            owner: owner_lid,
                            n: to_child,
                        });
                    } else if let OwnerId::Lease(root_lid) = root_id {
                        plan.routed_takes.push(RoutedTakeAction::ReturnToPool {
                            root: root_lid,
                            n: to_child,
                        });
                        sim_free_mc += (to_child as i64) * 1000;
                    }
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
            if !cl.is_waiting() {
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
                sim_free_mc -= (needed_charge - simulated_task_charge) as i64;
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
        || !queue.is_empty()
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
    // Sub-pass 2: Unified Queue Walk (FIFO vs. EASY / group).
    // ------------------------------------------------------------------
    let mut grow_cap_mc: Option<u64> = None; // None = unlimited (no blocked head); Some(c) = cap.
    match w.config.sched {
        SchedMode::Fifo => {
            plan_fifo_walk(
                w,
                &queue,
                &targets,
                &mut sim_free_mc,
                &mut sim_free_mem,
                &mut plan,
                &mut grow_cap_mc,
            );
        }
        SchedMode::Easy | SchedMode::Group => {
            plan_easy_walk(
                w,
                &queue,
                &targets,
                &mut sim_free_mc,
                &mut sim_free_mem,
                &mut plan,
                &mut grow_cap_mc,
            );
        }
    }

    // ------------------------------------------------------------------
    // Sub-pass 3: Grow (already-running root leases only, after queue walk, respecting head cap).
    // ------------------------------------------------------------------
    let mut grow_room_mc = sim_free_mc.max(0) as u64;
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

fn plan_fifo_walk(
    w: &WorldState,
    queue: &[QueueId],
    targets: &BTreeMap<LeaseId, usize>,
    sim_free_mc: &mut i64,
    sim_free_mem: &mut usize,
    plan: &mut SchedulePlan,
    grow_cap_mc: &mut Option<u64>,
) {
    for (idx, &q) in queue.iter().enumerate() {
        let behind = queue.len().saturating_sub(idx + 1);
        match q {
            QueueId::Task(tid) => {
                let t = &w.tasks[&tid];
                let inp = task_decide_input(
                    w,
                    t,
                    PolicyBounds::Fifo,
                    *sim_free_mc,
                    *sim_free_mem,
                    behind,
                    None,
                );
                if let Some(out) = pool::decide_mc(&inp) {
                    let ctx = build_grant_ctx(
                        w,
                        t,
                        &out,
                        GrantMeta {
                            free_mc_at_grant: *sim_free_mc,
                            behind,
                            mem_room_mb: *sim_free_mem,
                            backfill_kind: None,
                            head_reserved_mono_ms: None,
                        },
                    );
                    *sim_free_mc -= out.charge_mc as i64;
                    *sim_free_mem = sim_free_mem.saturating_sub(out.grant.mem);
                    plan.task_admits.push(PlannedTaskAdmit {
                        task: tid,
                        grant: out.grant,
                        charge_mc: out.charge_mc,
                        ctx,
                        ahead_of: None,
                        past_head: None,
                    });
                } else {
                    let need = pool::fifo_clamped(&inp).map_or(
                        Grant {
                            cpus: t.want.want.cpu_min,
                            mem: t.want.want.mem_fixed
                                + t.want.want.cpu_min * t.want.want.mem_per_worker,
                        },
                        |(g, _, _)| g,
                    );
                    let reason = shortfall_for_task(w, t, need, *sim_free_mc, *sim_free_mem)
                        .unwrap_or((BlockReason::Cpu, "its minimum doesn't fit".into()));
                    plan.blocked.insert(tid, reason);
                    plan.head = Some(HeadView {
                        id: q,
                        reservation_mono_ms: None,
                        need_cpus: need.cpus,
                        need_mem: need.mem,
                    });
                    for &later in &queue[idx + 1..] {
                        if let QueueId::Task(ltid) = later {
                            let b = held_reason(w, q, ltid, "waits behind the head (FIFO)".into());
                            plan.blocked.insert(ltid, b);
                        }
                    }
                    // Strict FIFO stop (reverses parked #39 L1): Grow takes 0 when head is blocked.
                    *grow_cap_mc = Some(0);
                    return;
                }
            }
            QueueId::Lease(lid) => {
                let l = &w.leases[&lid];
                let credit_mc = if l.class == PriorityClass::Interactive {
                    w.reserve_mc()
                } else {
                    0
                };
                let avail_tokens = ((*sim_free_mc + credit_mc).max(0) / 1000) as usize;
                let target = targets.get(&lid).copied().unwrap_or(1).max(1);
                if avail_tokens >= 1 {
                    let give = l.want.min(target).min(avail_tokens).max(1);
                    *sim_free_mc -= (give as i64) * 1000;
                    plan.lease_admits.push(PlannedLeaseAdmit {
                        lease: lid,
                        kind: LeaseAdmitKind::Root { tokens: give },
                    });
                } else {
                    plan.head = Some(HeadView {
                        id: q,
                        reservation_mono_ms: None,
                        need_cpus: 1,
                        need_mem: 0,
                    });
                    for &later in &queue[idx + 1..] {
                        if let QueueId::Task(ltid) = later {
                            let b = held_reason(w, q, ltid, "waits behind the head (FIFO)".into());
                            plan.blocked.insert(ltid, b);
                        }
                    }
                    *grow_cap_mc = Some(0);
                    return;
                }
            }
        }
    }
}

fn plan_easy_walk(
    w: &WorldState,
    queue: &[QueueId],
    targets: &BTreeMap<LeaseId, usize>,
    sim_free_mc: &mut i64,
    sim_free_mem: &mut usize,
    plan: &mut SchedulePlan,
    grow_cap_mc: &mut Option<u64>,
) {
    let now = w.now_mono_ms;
    let mut rest = queue;

    // Also include tasks/leases already planned in earlier iterations of this loop!
    let mut running_ends_base: Vec<RunningEnd> = Vec::new();
    for (&tid, t) in &w.tasks {
        let Some(g) = t.grant else { continue };
        let end = t
            .start_mono_ms
            .zip(expected_ms(t, g.cpus))
            .map(|(st, d)| st.saturating_add(d));
        let order = match end {
            Some(e) if e <= now => 0,
            Some(_) => 1,
            None => 2,
        };
        running_ends_base.push(RunningEnd {
            order,
            past_head: t.past_head,
            end_mono_ms: end,
            id: tid.0,
            charge_mc: t.charge_mc,
            mem_mb: g.mem,
        });
    }
    // Running/opening/closing root leases have unknown end (order = 2, 39-12 / L7!).
    // Note: live leases do NOT promise to release tokens before the head, so they are NOT counted
    // as releasing before a reservation unless they already exited (ADR §3: if a lease holds tokens
    // so the head cannot fit even after all running tasks end, no backfill or Grow is allowed!).
    while let Some((&head, tail)) = rest.split_first() {
        let head_credit_mc = match head {
            QueueId::Task(tid) if w.tasks[&tid].want.class == PriorityClass::Interactive => {
                w.reserve_mc()
            }
            QueueId::Lease(lid) if w.leases[&lid].class == PriorityClass::Interactive => {
                w.reserve_mc()
            }
            _ => 0,
        };

        // Build dual timelines (`honoured` vs `real`), ported verbatim from v0.5.0 in millicores!
        let build_timeline = |honour: bool| {
            let mut ends: Vec<(u8, Option<u64>, u64, u64, usize)> = running_ends_base
                .iter()
                .map(|r| {
                    let eff_order = if honour && r.past_head == Some(head) {
                        3
                    } else {
                        r.order
                    };
                    (eff_order, r.end_mono_ms, r.id, r.charge_mc, r.mem_mb)
                })
                .collect();
            ends.sort_by_key(|&(order, end, id, _, _)| (order, end, id));
            let mut points: Vec<(Option<u64>, i64, usize)> =
                vec![(Some(now), *sim_free_mc + head_credit_mc, *sim_free_mem)];
            for (_, end, _, mc, mem) in ends {
                let end = end.filter(|&e| e > now);
                let n = points.len();
                let (at, cur_mc, cur_mem) = points.last_mut().unwrap();
                if n > 1 && end.is_some() && *at == end {
                    *cur_mc += mc as i64;
                    *cur_mem += mem;
                } else {
                    let next_mc = *cur_mc + mc as i64;
                    let next_mem = *cur_mem + mem;
                    points.push((end, next_mc, next_mem));
                }
            }

            let pick = points
                .iter()
                .enumerate()
                .find_map(|(k, &(_, pt_mc, pt_mem))| {
                    let free_without_credit = pt_mc - head_credit_mc;
                    match head {
                        QueueId::Task(tid) => {
                            let t = &w.tasks[&tid];
                            let inp = task_decide_input(
                                w,
                                t,
                                PolicyBounds::EasyOrGroup,
                                free_without_credit,
                                pt_mem,
                                0,
                                None,
                            );
                            pool::decide_mc(&inp)
                                .map(|out| (k, out.grant, out.charge_mc, Some(out)))
                        }
                        QueueId::Lease(lid) => {
                            let l = &w.leases[&lid];
                            let avail_tokens = (pt_mc.max(0) / 1000) as usize;
                            if avail_tokens >= 1 {
                                let target = targets.get(&lid).copied().unwrap_or(1).max(1);
                                let give = l.want.min(target).min(avail_tokens).max(1);
                                Some((k, Grant { cpus: give, mem: 0 }, (give as u64) * 1000, None))
                            } else {
                                None
                            }
                        }
                    }
                });
            let at = pick.as_ref().map(|&(k, ..)| points[k].0);
            (points, pick, at)
        };

        let (honoured, real) = (build_timeline(true), build_timeline(false));
        let sooner = match (honoured.2, real.2) {
            (None, Some(_)) => true,
            (Some(None), Some(Some(_))) => true,
            (Some(Some(h)), Some(Some(r))) => r < h,
            _ => false,
        };
        let (shown, other) = if sooner {
            (real, honoured)
        } else {
            (honoured, real)
        };

        let (Some((k, need_grant, need_mc, need_out)), Some(_)) = (&shown.1, &other.1) else {
            // Head can't fit even once every running task ends (waiting on lease, pool shrink,
            // or memory pressure): block everyone behind and allow NO backfill or Grow (39-12/L7).
            match head {
                QueueId::Task(tid) => {
                    let t = &w.tasks[&tid];
                    let inp = task_decide_input(
                        w,
                        t,
                        PolicyBounds::EasyOrGroup,
                        *sim_free_mc,
                        *sim_free_mem,
                        0,
                        None,
                    );
                    let (lo, _, _) = pool::easy_widths(&inp);
                    let min_g = pool::easy_grant_at(&t.want.want, lo, w.config.mem_budget_mb);
                    let reason = shortfall_for_task(w, t, min_g, *sim_free_mc, *sim_free_mem)
                        .unwrap_or((BlockReason::Cpu, "its minimum doesn't fit".into()));
                    plan.blocked.insert(tid, reason);
                    plan.head = Some(HeadView {
                        id: head,
                        reservation_mono_ms: None,
                        need_cpus: min_g.cpus,
                        need_mem: min_g.mem,
                    });
                }
                QueueId::Lease(_) => {
                    plan.head = Some(HeadView {
                        id: head,
                        reservation_mono_ms: None,
                        need_cpus: 1,
                        need_mem: 0,
                    });
                }
            }
            for &later in tail {
                if let QueueId::Task(ltid) = later {
                    let lt = &w.tasks[&ltid];
                    let inp = task_decide_input(
                        w,
                        lt,
                        PolicyBounds::EasyOrGroup,
                        *sim_free_mc,
                        *sim_free_mem,
                        0,
                        None,
                    );
                    let (lo, _, _) = pool::easy_widths(&inp);
                    let min_g = pool::easy_grant_at(&lt.want.want, lo, w.config.mem_budget_mb);
                    let b = match shortfall_for_task(w, lt, min_g, *sim_free_mc, *sim_free_mem) {
                        Some(r) if r.0 == BlockReason::Backstop => r,
                        Some((_, why)) => held_reason(
                            w,
                            head,
                            ltid,
                            format!("{why}; the head can't fit even when everything running ends"),
                        ),
                        None => held_reason(
                            w,
                            head,
                            ltid,
                            "the head can't fit even when everything running ends".into(),
                        ),
                    };
                    plan.blocked.insert(ltid, b);
                }
            }
            *grow_cap_mc = Some(0);
            return;
        };

        if *k == 0 {
            // Head starts NOW!
            match head {
                QueueId::Task(tid) => {
                    let t = &w.tasks[&tid];
                    let out = need_out.unwrap();
                    let ctx = build_grant_ctx(
                        w,
                        t,
                        &out,
                        GrantMeta {
                            free_mc_at_grant: *sim_free_mc,
                            behind: 0,
                            mem_room_mb: *sim_free_mem,
                            backfill_kind: None,
                            head_reserved_mono_ms: None,
                        },
                    );
                    *sim_free_mc -= out.charge_mc as i64;
                    *sim_free_mem = sim_free_mem.saturating_sub(out.grant.mem);
                    let end = expected_ms(t, out.grant.cpus).map(|d| now.saturating_add(d));
                    let order = if end.is_some() { 1 } else { 2 };
                    running_ends_base.push(RunningEnd {
                        order,
                        past_head: None,
                        end_mono_ms: end,
                        id: tid.0,
                        charge_mc: out.charge_mc,
                        mem_mb: out.grant.mem,
                    });
                    plan.task_admits.push(PlannedTaskAdmit {
                        task: tid,
                        grant: out.grant,
                        charge_mc: out.charge_mc,
                        ctx,
                        ahead_of: None,
                        past_head: None,
                    });
                }
                QueueId::Lease(lid) => {
                    let give = need_grant.cpus;
                    *sim_free_mc -= *need_mc as i64;
                    plan.lease_admits.push(PlannedLeaseAdmit {
                        lease: lid,
                        kind: LeaseAdmitKind::Root { tokens: give },
                    });
                }
            }
            rest = tail;
            continue;
        }

        // Head waits with a reservation at `shown.0[*k].0`.
        let (head_min_mc, head_min_mem, head_min_cpus) = match head {
            QueueId::Task(tid) => {
                let t = &w.tasks[&tid];
                let inp = task_decide_input(
                    w,
                    t,
                    PolicyBounds::EasyOrGroup,
                    *sim_free_mc,
                    *sim_free_mem,
                    0,
                    None,
                );
                let (lo, _, _) = pool::easy_widths(&inp);
                let min_g = pool::easy_grant_at(&t.want.want, lo, w.config.mem_budget_mb);
                let min_mc = pool::charge_mc(lo, t.want.hist_peak_mc, w.config.charge_rule);
                let reason = shortfall_for_task(w, t, min_g, *sim_free_mc, *sim_free_mem)
                    .unwrap_or((BlockReason::Cpu, "its minimum doesn't fit".into()));
                plan.blocked.insert(tid, reason);
                (min_mc, min_g.mem, min_g.cpus)
            }
            QueueId::Lease(_) => (1000, 0, 1),
        };
        let res_mono = shown.0[*k].0;
        plan.head = Some(HeadView {
            id: head,
            reservation_mono_ms: res_mono,
            need_cpus: need_grant.cpus.max(head_min_cpus),
            need_mem: need_grant.mem.max(head_min_mem),
        });

        let mut guards: Vec<Guard> = [shown, other]
            .into_iter()
            .map(|(points, pick, _)| {
                let (pk, pg, pmc, _) = pick.unwrap();
                let (shadow, pt_mc, pt_mem) = points[pk];
                let pt_mc = pt_mc.max(0) as u64;
                Guard {
                    shadow_mono_ms: shadow,
                    spare_mc: pt_mc.saturating_sub(head_min_mc),
                    spare_mem: pt_mem.saturating_sub(head_min_mem),
                    unused_mc: pt_mc.saturating_sub(pmc),
                    unused_mem: pt_mem.saturating_sub(pg.mem),
                }
            })
            .collect();

        let head_run = queue_class_and_run(w, head);

        for &cand in tail {
            let older = queue_class_and_run(w, cand) <= head_run;
            let cap_of = |gd: &Guard| {
                if older {
                    (gd.spare_mc, gd.spare_mem)
                } else {
                    (gd.unused_mc, gd.unused_mem)
                }
            };
            match cand {
                QueueId::Task(tid) => {
                    let t = &w.tasks[&tid];
                    let inp_wide = task_decide_input(
                        w,
                        t,
                        PolicyBounds::EasyOrGroup,
                        *sim_free_mc,
                        *sim_free_mem,
                        0,
                        None,
                    );
                    let Some(widest) = pool::decide_mc(&inp_wide) else {
                        let (lo, _, _) = pool::easy_widths(&inp_wide);
                        let min_g = pool::easy_grant_at(&t.want.want, lo, w.config.mem_budget_mb);
                        let b = match shortfall_for_task(w, t, min_g, *sim_free_mc, *sim_free_mem) {
                            Some(r) if r.0 == BlockReason::Backstop => r,
                            Some((_, why)) => {
                                held_reason(w, head, tid, format!("{why}; the head goes first"))
                            }
                            None => held_reason(w, head, tid, "the head goes first".into()),
                        };
                        plan.blocked.insert(tid, b);
                        continue;
                    };

                    let end_for = |cpus: usize| expected_ms(t, cpus).map(|d| now.saturating_add(d));
                    let on_time = |gd: &Guard, cpus: usize| matches!((end_for(cpus), gd.shadow_mono_ms), (Some(e), Some(sh)) if e <= sh);
                    let fits_guard = |gd: &Guard, out: &DecideOutput| {
                        let (cap_mc, cap_mem) = cap_of(gd);
                        on_time(gd, out.grant.cpus)
                            || (out.charge_mc <= cap_mc && out.grant.mem <= cap_mem)
                    };

                    // Widest overall, OR widest within what every guard it runs past leaves.
                    let (lim_mc, lim_mem) = guards
                        .iter()
                        .filter(|gd| !on_time(gd, widest.grant.cpus))
                        .fold((u64::MAX, usize::MAX), |(mc, m), gd| {
                            let (c_mc, c_m) = cap_of(gd);
                            (mc.min(c_mc), m.min(c_m))
                        });
                    let narrowed = if lim_mc < u64::MAX || lim_mem < usize::MAX {
                        let inp_narrow = task_decide_input(
                            w,
                            t,
                            PolicyBounds::EasyOrGroup,
                            *sim_free_mc,
                            *sim_free_mem,
                            0,
                            Some((lim_mc, lim_mem)),
                        );
                        pool::decide_mc(&inp_narrow)
                    } else {
                        None
                    };

                    let picked = [Some(widest), narrowed]
                        .into_iter()
                        .flatten()
                        .find(|out| guards.iter().all(|gd| fits_guard(gd, out)));

                    if let Some(out) = picked {
                        let mut past = false;
                        let mut deciding_shadow = res_mono;
                        for gd in guards.iter_mut() {
                            if !on_time(gd, out.grant.cpus) {
                                gd.spare_mc = gd.spare_mc.saturating_sub(out.charge_mc);
                                gd.spare_mem = gd.spare_mem.saturating_sub(out.grant.mem);
                                gd.unused_mc = gd.unused_mc.saturating_sub(out.charge_mc);
                                gd.unused_mem = gd.unused_mem.saturating_sub(out.grant.mem);
                                past = true;
                                deciding_shadow = gd.shadow_mono_ms;
                            }
                        }
                        let kind = if !past {
                            BackfillKind::OnTime
                        } else if older {
                            BackfillKind::Spare
                        } else {
                            BackfillKind::Unused
                        };
                        let ctx = build_grant_ctx(
                            w,
                            t,
                            &out,
                            GrantMeta {
                                free_mc_at_grant: *sim_free_mc,
                                behind: 0,
                                mem_room_mb: *sim_free_mem,
                                backfill_kind: Some(kind),
                                head_reserved_mono_ms: deciding_shadow,
                            },
                        );
                        *sim_free_mc -= out.charge_mc as i64;
                        *sim_free_mem = sim_free_mem.saturating_sub(out.grant.mem);
                        plan.task_admits.push(PlannedTaskAdmit {
                            task: tid,
                            grant: out.grant,
                            charge_mc: out.charge_mc,
                            ctx,
                            ahead_of: Some(head),
                            past_head: past.then_some(head),
                        });
                    } else {
                        let gd = guards
                            .iter()
                            .find(|gd| !fits_guard(gd, &widest))
                            .unwrap_or(&guards[0]);
                        let (cap_mc, cap_mem) = cap_of(gd);
                        let cap_cpus = cap_mc / 1000;
                        let spare_msg = if older {
                            format!(
                                "and needs more than the {cap_cpus} CPUs / {cap_mem} MB the head leaves"
                            )
                        } else {
                            format!(
                                "and needs more than the {cap_cpus} CPUs / {cap_mem} MB the head can't use (it goes first by class or run)"
                            )
                        };
                        let why = match (end_for(widest.grant.cpus), gd.shadow_mono_ms) {
                            (None, _) => format!(
                                "unknown duration, so it can't backfill on time, {spare_msg}"
                            ),
                            (Some(end), Some(sh)) => format!(
                                "would end {:.0} s after the head's reservation, {spare_msg}",
                                end.saturating_sub(sh) as f64 / 1000.0
                            ),
                            (Some(_), None) => {
                                format!("the head's reservation time is unknown, {spare_msg}")
                            }
                        };
                        let b = held_reason(w, head, tid, why);
                        plan.blocked.insert(tid, b);
                    }
                }
                QueueId::Lease(lid) => {
                    // Leases have unknown end -> can only backfill into what BOTH guards leave
                    // (spare if same/older run, unused if younger), debiting BOTH guards! (39-2/5/10/14)
                    let l = &w.leases[&lid];
                    let credit_mc = if l.class == PriorityClass::Interactive {
                        w.reserve_mc()
                    } else {
                        0
                    };
                    let guard_mc = guards.iter().map(|gd| cap_of(gd).0).min().unwrap_or(0);
                    let avail_mc = ((*sim_free_mc + credit_mc).max(0) as u64).min(guard_mc);
                    let avail_tokens = (avail_mc / 1000) as usize;
                    let target = targets.get(&lid).copied().unwrap_or(1).max(1);
                    if avail_tokens >= 1 {
                        let give = l.want.min(target).min(avail_tokens).max(1);
                        let cost_mc = (give as u64) * 1000;
                        for gd in &mut guards {
                            gd.spare_mc = gd.spare_mc.saturating_sub(cost_mc);
                            gd.unused_mc = gd.unused_mc.saturating_sub(cost_mc);
                        }
                        *sim_free_mc -= cost_mc as i64;
                        plan.lease_admits.push(PlannedLeaseAdmit {
                            lease: lid,
                            kind: LeaseAdmitKind::Root { tokens: give },
                        });
                    }
                }
            }
        }

        // Grow after queue walk is capped by the minimum remaining `unused_mc` across both guards
        // (so a running lease never grows into CPUs reserved for the head — 39-3 / 39-17 / 39-18!).
        let rem_unused_mc = guards.iter().map(|gd| gd.unused_mc).min().unwrap_or(0);
        *grow_cap_mc = Some(rem_unused_mc);
        return;
    }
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

    // 2. Commit routed takes (clearing `in_transit_tokens` as each byte is assigned once!).
    for action in &plan.routed_takes {
        match *action {
            RoutedTakeAction::ReturnToPool { root, n } => {
                if let Some(rl) = w.leases.get_mut(&root) {
                    rl.in_transit_tokens = rl.in_transit_tokens.saturating_sub(n);
                    rl.root_charge_mc = rl.root_charge_mc.saturating_sub((n as u64) * 1000);
                }
                w.repay_debt();
            }
            RoutedTakeAction::PutToChild { owner, child, n } => {
                if let Some(ol) = w.leases.get_mut(&owner) {
                    ol.in_transit_tokens = ol.in_transit_tokens.saturating_sub(n);
                }
                let put_op = w.alloc_op();
                w.pending_ops.insert(
                    put_op,
                    PendingOp::PutTokens {
                        fifo_lease: child,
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
                    ol.in_transit_tokens = ol.in_transit_tokens.saturating_sub(1);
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
                if let Some(ol) = w.leases.get_mut(&owner) {
                    ol.in_transit_tokens = ol.in_transit_tokens.saturating_sub(n);
                }
                let put_op = w.alloc_op();
                w.pending_ops.insert(
                    put_op,
                    PendingOp::PutTokens {
                        fifo_lease: owner,
                        target: owner,
                        source: TokenSource::PoolRoot(owner),
                        requested: n,
                        is_initial_setup: false,
                    },
                );
                cdelta.put_tokens.push((put_op, owner, n));
            }
        }
    }

    // 3. Commit task admissions.
    for adm in &plan.task_admits {
        if let Some(t) = w.tasks.get_mut(&adm.task) {
            t.grant = Some(adm.grant);
            t.charge_mc = adm.charge_mc;
            t.start_mono_ms = Some(now);
            t.grant_ctx = Some(adm.ctx.clone());
            t.last_blocked = None;
            t.past_head = adm.past_head;
            let conn = t.conn;
            cdelta
                .granted_tasks
                .push((conn, adm.task, adm.grant, adm.ahead_of));
        }
        // Clear any `past_head` on other running tasks that referenced this newly started task.
        for other in w.tasks.values_mut() {
            if other.past_head == Some(QueueId::Task(adm.task)) {
                other.past_head = None;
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
                    l.borrowed_from_task = tokens;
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
                fifo_lease: put.target,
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
