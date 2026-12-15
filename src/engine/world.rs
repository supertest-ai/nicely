//! Layer 2 — World Model (carried facts).
//! The ONLY mutable domain state carried across steps. Holds tasks, leases, the token-ownership
//! tree, pending async operations (`OpId`), `Ctl`, latest machine facts, `wait_by`, `past_head`,
//! and grant contexts. Never stores derived scheduling decisions (`head`, `reservation`, `spares`).
mod fifo;
mod leases;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::engine::session::DomainFact;
use crate::engine::types::{
    BackfillKind, BlockReason, ConnId, EngineConfig, LeaseId, OpId, OversizeKind, OwnerId,
    PoolReason, PriorityClass, ProcKey, QueueId, RunId, TaskId, UserId, WatcherId,
};
use crate::engine::wire::{LeaveOutcome, MachineSample, RawNested, WantFrame};
use crate::pool::{CapReason, ChargeRule, DecideInput, Grant, ceil50};

/// Oldest original arrival a re-asked WANT's `arrived_ms=` may claim, before this server's start.
pub const REQUEUE_MAX_AGE_MS: u64 = 24 * 3_600_000;

/// Non-yielding busy fraction of `cpus_nominal` at or above which competing load feeds `Ctl`.
/// Must stay below `1.0` so macOS (which lacks CPU PSI) still triggers CPU feedback.
pub(crate) const FEEDBACK_BUSY_FRACTION: f64 = 0.75;
/// Linux CPU PSI `some avg10` percentage at or above which competing load feeds `Ctl` even below
/// `FEEDBACK_BUSY_FRACTION`.
pub(crate) const FEEDBACK_PSI_CPU_PCT: f64 = 10.0;
/// Minimum task runtime (ms) before live `V1Peak` `charge_mc` is allowed to decay below grant/peak.
pub(crate) const CHARGE_DECAY_WARMUP_MS: u64 = 30_000;
/// Trailing window (ms) over which `V1Peak` live CPU samples are retained for charge decay.
pub(crate) const CHARGE_DECAY_WINDOW_MS: u64 = 30_000;
/// Headroom multiplier numerator applied to the rolling peak (`5/4 = 1.25×`).
pub(crate) const CHARGE_DECAY_HEADROOM_NUM: u64 = 5;
/// Headroom multiplier denominator applied to the rolling peak (`5/4 = 1.25×`).
pub(crate) const CHARGE_DECAY_HEADROOM_DEN: u64 = 4;
/// Minimum millicores a decayed `V1Peak` task retains (capped at its grant width).
pub(crate) const CHARGE_DECAY_FLOOR_MC: u64 = 250;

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

/// Carried state for a task connection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskState {
    pub id: TaskId,
    pub conn: ConnId,
    pub seq: u64,
    pub peer: Option<ProcKey>,
    /// The connection's kernel-verified uid. The scheduler ignores it for now (ADR 0002 §11).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<UserId>,
    pub want: WantFrame,
    pub arrival_mono_ms: u64,
    pub arrival_wall_ms: u64,
    /// Original arrival (epoch ms) honoured from a re-asked WANT's `arrived_ms=`: the task first
    /// queued on a server this one replaced. Orders the queue and anchors the `task` record's
    /// `arrival_ms` and `wait_ms`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orig_arrival_ms: Option<u64>,
    pub grant: Option<Grant>,
    /// Container memory (MB) booked on the host alongside `grant.mem` at grant time (`0` when
    /// ungranted, undeclared, or clamped to 0 because `grant.mem` filled `mem_budget_mb`).
    #[serde(default)]
    pub cmem_host_mb: usize,
    /// Container memory (MB) booked against the container VM budget at grant time (`0` when
    /// ungranted, undeclared, or no container VM budget is active).
    #[serde(default)]
    pub cmem_vm_mb: usize,
    /// Which budget(s) this task exceeded when admitted via the oversize run-alone rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alone_kind: Option<OversizeKind>,
    pub charge_mc: u64,
    pub start_mono_ms: Option<u64>,
    pub grant_ctx: Option<GrantContext>,
    pub pgid: Option<i32>,
    pub leader_start_time: Option<u64>,
    pub done: bool,
    pub cancelled: bool,
    /// Stop signal name when the wrapper terminated a stopped child (`SIGTTIN`/`SIGTTOU`/`SIGSTOP`/`SIGTSTP`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_sig: Option<String>,
    pub exit_rc: Option<i32>,
    pub peak_mb: Option<u64>,
    pub oom: bool,
    pub final_cpu_ms: Option<u64>,
    pub final_cpu_credited: bool,
    pub last_sampled_cpu_ms: u64,
    /// Most recent sample-to-sample CPU rate (millicores) observed for this task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cpu_mc: Option<u64>,
    /// Trailing window of `(mono_ms, cpu_mc)` samples for `V1Peak` live CPU charge decay.
    #[serde(default, skip_serializing_if = "VecDeque::is_empty")]
    pub recent_cpu_mc: VecDeque<(u64, u64)>,
    pub sampled_rss_mb: u64,
    /// Most recent sampled RSS / physical footprint (MB) observed for this task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_rss_mb: Option<u64>,
    /// Most recent 1 s sampled non-reclaimable memory (MB) from the task's Linux cgroup slice
    /// `memory.stat`, when available. Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_mb: Option<u64>,
    /// High-water mark of 1 s sampled non-reclaimable memory (MB) from the task's Linux cgroup
    /// slice `memory.stat` over this run, when available. Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_peak_mb: Option<u64>,
    pub peak_mc_observed: Option<u64>,
    pub reported_peak_mc: Option<u64>,
    #[serde(default)]
    pub reported_throttled_usec: Option<u64>,
    /// Observed container peak memory (MB) reported by the wrapper (Linux sliced only). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_container_peak_mb: Option<u64>,
    /// True when the task's containers were measured through rootful Docker's root-level cgroup
    /// slice (`/sys/fs/cgroup/nicely_<pid>.slice`).
    #[serde(default)]
    pub rootful_twin: bool,
    /// True when containers placed in rootful Docker's root-level cgroup slice were still running
    /// after the wrapped command exited (the unprivileged client cannot stop a system slice).
    #[serde(default)]
    pub container_left_running: bool,
    /// Baseline Linux Docker daemon cgroup memory (MB) when this `--unmeasured` task started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_base_mb: Option<u64>,
    /// Maximum positive delta (MB) of the Linux Docker daemon cgroup over this `--unmeasured` task's window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_peak_mb: Option<u64>,
    /// Baseline Linux daemon cgroup `memory.stat` `anon` (MB) when this `--unmeasured` task started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_base_mb: Option<u64>,
    /// Maximum positive delta (MB) of Linux daemon cgroup `memory.stat` `anon` over this `--unmeasured` task's window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_peak_mb: Option<u64>,
    /// Maximum number of concurrent running `--unmeasured` tasks seen during this task's window.
    #[serde(default)]
    pub daemon_shared_max: usize,
    /// `require_scope`: a sample saw its command in its scope. Never checked again once set.
    #[serde(default)]
    pub scope_confirmed: bool,
    /// `require_scope`: the server killed it for running outside its scope.
    #[serde(default)]
    pub scope_violation: bool,
    /// `require_scope`: the last sample saw it outside its scope past the grace; a second in a
    /// row is a violation.
    #[serde(default)]
    pub scope_outside_once: bool,
    /// The wrapper said its command ended (`CMD_ENDED`): what runs after is the wrapper's own
    /// teardown, never checked.
    #[serde(default)]
    pub cmd_ended: bool,
    pub wait: WaitSplitMs,
    pub last_blocked: Option<(BlockReason, String)>,
    /// Historical fact: admitted as a spare-using backfill while this queue entry was head.
    pub past_head: Option<QueueId>,
    /// Legacy v0.4.1 nested leases currently borrowing slots from this task's width.
    pub legacy_children: BTreeMap<LeaseId, usize>,
    /// Owner-local FIFO queue for legacy nested leases waiting when task width is fully lent.
    pub local_queue: VecDeque<LeaseId>,
}

impl TaskState {
    /// The run this task belongs to.
    pub fn run_id(&self) -> RunId {
        RunId::for_task(self.user, &self.want.group, self.id)
    }

    /// No cgroup held it to its grant: its wrapper said it had no systemd scope, or a server
    /// requiring one (`require_scope`) caught it running outside its scope.
    pub fn unscoped(&self) -> bool {
        self.want.unscoped || self.scope_violation
    }

    /// True when admitted via the oversize run-alone rule (exclusive machine occupancy).
    pub fn run_alone(&self) -> bool {
        self.alone_kind.is_some()
    }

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

    /// Total host memory currently booked by this task (`grant.mem + cmem_host_mb`, `0` if ungranted).
    pub fn host_reserved_mem_mb(&self) -> usize {
        self.grant
            .map_or(0, |g| g.mem.saturating_add(self.cmem_host_mb))
    }

    /// Conservative upper bound on host memory (MB) this task could release back to OS
    /// `mem_avail_mb` when it exits (`max(grant.mem, sampled_rss_mb, peak_mb) + cmem_host_mb`,
    /// `0` if ungranted).
    pub fn releasable_host_mem_mb(&self) -> usize {
        self.grant.map_or(0, |g| {
            let observed = self.sampled_rss_mb.max(self.peak_mb.unwrap_or(0));
            let client = g.mem.max(usize::try_from(observed).unwrap_or(usize::MAX));
            client.saturating_add(self.cmem_host_mb)
        })
    }

    pub fn legacy_lent_total(&self) -> usize {
        self.legacy_children.values().sum()
    }

    /// Records a live CPU sample and computes the decayed `V1Peak` target millicores once the
    /// task has run past `CHARGE_DECAY_WARMUP_MS`. Never raises `charge_mc`, never decays below
    /// `CHARGE_DECAY_FLOOR_MC` or the integer millicores backing lent legacy child slots (capped
    /// at `max_mc`), and never exceeds `max_mc`.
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
        let lent_floor_mc = (self.legacy_lent_total() as u64).saturating_mul(1000);
        let floor_mc = CHARGE_DECAY_FLOOR_MC.max(lent_floor_mc);
        let target = ceil50(with_headroom).max(floor_mc).min(max_mc);
        (target < self.charge_mc).then_some(target)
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
    RestoreToOwner,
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
    pub done: bool,
    pub cancelled: bool,
    pub eof: bool,
    pub grant_sent: bool,
    pub taker_armed: Option<OpId>,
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
        /// Lease whose FIFO is being written to.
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
        // Lease kills retain accounting in the closing lease instead.
        charge_mc: u64,
        mem_mb: usize,
        /// Conservative releasable host memory (MB) preserved across unclean disconnect so
        /// `reserved_mem_mb() <= mem_budget_mb` keeps using `mem_mb` while
        /// `releasable_host_mem_mb()` retains observed RSS / peak above the grant.
        #[serde(default)]
        releasable_mem_mb: usize,
        #[serde(default)]
        container_mem_mb: usize,
        #[serde(default)]
        run_alone: bool,
    },
    /// `require_scope`'s kill of a group outside the task's scope. Holds no accounting: the task
    /// keeps its grant until its wrapper goes.
    ScopeKill {
        target: OwnerId,
    },
    SampleMachine {
        roots: Vec<OwnerId>,
    },
    ProbeContainerVm,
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
    /// Earliest queue arrival key (epoch ms) of the run's tasks; see `WorldState::arrival_ms`.
    #[serde(default)]
    pub first_arrival_ms: u64,
    pub start_wall_ms: u64,
    pub last_wall_ms: u64,
    pub last_seen_mono_ms: u64,
    pub done_count: usize,
}

/// Latest smoothed/observed machine telemetry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachineFacts {
    pub busy_cores: f64,
    /// Highest `busy_cores` observed by the sampler since the server started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_busy_cores: Option<f64>,
    pub ours_cores: f64,
    pub yielding_cores: f64,
    pub outside_ema: f64,
    pub competing_ema: f64,
    /// Cores that active `--unmeasured` bookings subtracted from outside load on the last
    /// accepted sample (#164). Telemetry only: feedback uses its own local value.
    #[serde(default)]
    pub unmeasured_credit_cores: f64,
    pub mem_avail_mb: usize,
    /// Sum of running tasks' non-reclaimable Linux cgroup slice memory (MB, from `memory.stat`),
    /// when at least one running task reported a readable slice. Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ours_nonreclaimable_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_mem_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_mb: Option<u64>,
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
            peak_busy_cores: None,
            ours_cores: 0.0,
            yielding_cores: 0.0,
            outside_ema: 0.0,
            competing_ema: 0.0,
            unmeasured_credit_cores: 0.0,
            mem_avail_mb: mem_budget_mb,
            mem_ours_nonreclaimable_mb: None,
            mem_ceiling_mb: None,
            container_vm_mem_mb: None,
            daemon_mem_mb: None,
            daemon_anon_mb: None,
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
    pub nested_records: Vec<(u64, Option<UserId>, RawNested)>,
    pub sealed_tasks: Vec<TaskState>,
    pub started_runs: Vec<RunState>,
    pub finished_runs: Vec<RunState>,
    pub pool_resized: Option<(usize, usize)>,
    pub queue_growth: bool,
    pub accepted_sample: bool,
    pub tick_received: bool,
    pub socket_missing: bool,
    pub leave_requests: Vec<Option<ConnId>>,
    pub immediate_kills: Vec<(OpId, OwnerId, i32, Option<ProcKey>)>,
    pub immediate_slice_stops: Vec<ProcKey>,
    pub immediate_remove_fifos: Vec<(OpId, LeaseId, String)>,
    pub immediate_cancel_takers: Vec<LeaseId>,
    pub immediate_puts: Vec<(OpId, LeaseId, usize)>,
    pub immediate_grants: Vec<(ConnId, LeaseId, usize, String)>,
    pub taken_for_routing: Vec<(LeaseId, TakePurpose, usize)>,
    pub arrived_tasks: Vec<TaskId>,
    pub probe_container_vm: Option<OpId>,
    pub daemon_stats: Vec<(ConnId, u64, usize, Option<u64>)>,
    pub oom_events: Vec<(TaskId, usize, usize, usize)>,
}

/// Layer 2 — the complete carried world model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorldState {
    pub config: EngineConfig,
    pub lifecycle: ServerLifecycle,
    pub now_mono_ms: u64,
    pub now_wall_ms: u64,
    /// Wall clock (epoch ms) when this server started.
    #[serde(default)]
    pub start_wall_ms: u64,
    pub next_arrival_seq: u64,
    pub next_op_id: u64,
    /// Current governed pool in CPUs (`pool_mc() == pool_cpus * 1000`).
    pub pool_cpus: usize,
    /// Involuntary millicore debt (from pool shrinks, burst ratchets, or legacy task-borrow
    /// upgrades). Excluded from spendable capacity and repaid first.
    pub debt_mc: u64,
    /// Involuntary container-memory overshoot booked only when a VM budget refresh shrinks below
    /// already-running tasks; repaid as tasks finish.
    #[serde(default)]
    pub container_mem_debt_mb: usize,
    /// Involuntary host-memory overshoot booked only when a Docker VM starts or grows and reduces
    /// the default host memory budget below already-running host tasks; repaid as tasks finish.
    #[serde(default)]
    pub host_mem_debt_mb: usize,
    /// True once no initial `docker info` probe is pending (always true when container VM probing
    /// is disabled or a VM size was already configured; becomes true once the lazy probe completes).
    #[serde(default)]
    pub container_vm_probed: bool,
    /// In-flight initial `ProbeContainerVm` operation triggered by the first `--container-mem` task.
    #[serde(default)]
    pub container_vm_probe_op: Option<OpId>,
    pub ctl: Ctl,
    pub machine: MachineFacts,
    pub tasks: BTreeMap<TaskId, TaskState>,
    pub leases: BTreeMap<LeaseId, LeaseState>,
    /// Serialized as a list: a JSON map's keys must be strings.
    #[serde(with = "runs_as_list")]
    pub runs: BTreeMap<RunId, RunState>,
    pub watchers: BTreeMap<WatcherId, ConnId>,
    pub pending_ops: BTreeMap<OpId, PendingOp>,
    pub last_sample_record_wall_ms: Option<u64>,
    pub last_sample_op: Option<OpId>,
    /// Host memory (MB) released by exited/killed tasks before the current in-flight
    /// `SampleMachine` started (or while no sample is in flight). Cleared once the next fresh
    /// `Sampled` arrives so stale pre-exit `mem_avail_mb` cannot falsely mark a helpable head
    /// unhelpable between `ConnClosed`/`KillDone` and the next 1 s sample.
    #[serde(default)]
    pub released_before_sample_mb: usize,
    /// Host memory (MB) released by tasks that exited while a `SampleMachine` was already in
    /// flight; promoted to `released_before_sample_mb` when that in-flight sample settles so it
    /// stays accounted for until one sample starts and completes after the exit.
    #[serde(default)]
    pub released_during_sample_mb: usize,
    pub idle_since_mono_ms: Option<u64>,
    pub leave_in_flight: Option<OpId>,
    pub dropped_results: u64,
    pub emitted_server_start: bool,
    /// True once the one-time warning has been logged when an explicit `--mem-budget` is no larger
    /// than the discovered Docker VM `MemTotal`.
    #[serde(default)]
    pub explicit_budget_vm_warned: bool,
    /// Tasks granted without a systemd scope since the server started.
    #[serde(default)]
    pub unscoped_total: u64,
    /// `require_scope` tasks that ran and ended without a sample seeing them in their scope.
    #[serde(default)]
    pub scope_unconfirmed_total: u64,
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
            dropped_results: 0,
            emitted_server_start: false,
            explicit_budget_vm_warned: false,
            unscoped_total: 0,
            scope_unconfirmed_total: 0,
        }
    }

    /// Arrival time (epoch ms) that orders the queue, with `seq` breaking ties. A task queued
    /// on a server this one replaced keeps its original arrival, which precedes this server's
    /// start. Others count from this server's start on the monotonic clock, so a wall-clock step
    /// never reorders them.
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

    /// Total committed root charge across all running tasks and root/closing leases (millicores).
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

    /// Signed free millicores in the pool (`pool_mc - total_root_charge_mc`).
    /// Negative when reserve credit or involuntary debt is outstanding.
    pub fn free_mc(&self) -> i64 {
        self.pool_mc() - self.total_root_charge_mc() as i64
    }

    /// Host memory budget (MB) for a given container-booking state.
    ///
    /// An explicit `--mem-budget` stays as declared. Otherwise, when no container-memory task is
    /// booked on the VM (`container_task_booked == false`), the full default budget applies
    /// (any live VM RSS lowers `mem_avail`). While at least one container-memory task is booked
    /// (`cmem_vm > 0`) and a VM of size `V` is active, the default budget fraction (`3/4`) is
    /// applied to host RAM not given to the VM: `floor(3/4 * (physical - V))`.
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

    /// Effective host memory budget (MB) given currently booked VM container tasks.
    pub fn host_mem_budget_mb(&self) -> usize {
        self.host_mem_budget_for(self.granted_container_mem_count() > 0)
    }

    /// True when declared container memory is booked against the host memory budget (Linux, where
    /// containers share host RAM). False on VM-hosted container platforms (macOS, or any host with
    /// container VM probing enabled or an active VM size), where containers run inside a separate
    /// VM and never book host memory.
    pub fn books_cmem_on_host(&self) -> bool {
        !self.config.container_vm_probe_enabled && self.machine.container_vm_mem_mb.is_none()
    }

    /// Container memory (MB) booked against the host budget for `t` at `width` (`0` on VM hosts).
    pub fn cmem_host_at(&self, t: &TaskState, width: usize) -> usize {
        if self.books_cmem_on_host() {
            t.want.container_mem_at(width)
        } else {
            0
        }
    }

    /// Total host memory currently reserved by running (and cancelling) tasks (MB), including
    /// declared container memory booked on the host. An oversize run-alone task books the full
    /// effective host budget so nothing else is admitted alongside it while `reserved <= budget`
    /// holds.
    pub fn reserved_mem_mb(&self) -> usize {
        if self.has_run_alone_active() {
            return self.host_mem_budget_mb();
        }
        self.tasks
            .values()
            .map(TaskState::host_reserved_mem_mb)
            .chain(self.pending_task_cancellations().map(|(_, mem, _, _)| mem))
            .sum()
    }

    /// True if no task is running, no lease holds or is settling resources, and no kill is pending.
    pub fn nothing_running(&self) -> bool {
        !self.tasks.values().any(|t| t.grant.is_some())
            && !self.leases.values().any(|l| !l.is_waiting())
            && !self
                .pending_ops
                .values()
                .any(|op| matches!(op, PendingOp::Kill { .. }))
    }

    /// True if an oversize run-alone task is currently running or still settling its unclean kill.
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

    /// The oversize kind of the currently running run-alone task, if any.
    pub fn active_run_alone_kind(&self) -> Option<OversizeKind> {
        self.tasks.values().find_map(|t| t.grant.and(t.alone_kind))
    }

    /// Free memory available for new grants (MB), respecting memory backstop and OS available RAM.
    /// Under memory pressure, no new memory is granted while another task holds memory; a lone
    /// task can still make progress.
    pub fn free_mem_mb(&self) -> usize {
        let reserved = self.reserved_mem_mb();
        if self.machine.mem_pressure && reserved > 0 {
            return 0;
        }
        let budget_free = self.host_mem_budget_mb().saturating_sub(reserved);
        budget_free.min(self.machine.mem_avail_mb)
    }

    /// Conservative upper bound on host memory (MB) that running, cancelling, and
    /// recently-exited (not yet reflected in a fresh `Sampled`) nicely tasks could release back to
    /// OS `mem_avail_mb`.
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

    /// The most free host memory (MB) available for admission if every running and cancelling
    /// nicely task ended and released what it holds.
    ///
    /// When all tasks finish, `reserved_mem_mb()` drops to `0` (lifting the
    /// `mem_pressure && reserved > 0` backstop) and OS `mem_avail_mb` rises by at most
    /// `releasable_host_mem_mb()`.
    pub fn max_free_mem_if_drained_mb(&self) -> usize {
        self.config.mem_budget_mb.min(
            self.machine
                .mem_avail_mb
                .saturating_add(self.releasable_host_mem_mb()),
        )
    }

    /// Container memory budget (MB) derived from the discovered VM memory (`None` when off).
    pub fn container_budget_mb(&self) -> Option<usize> {
        self.machine
            .container_vm_mem_mb
            .map(crate::engine::types::container_budget_from_vm_mb)
    }

    /// Container memory (MB) booked against the container VM budget for `t` at `width` (`0` when off).
    pub fn cmem_vm_at(&self, t: &TaskState, width: usize) -> usize {
        if self.container_budget_mb().is_some() {
            t.want.container_mem_at(width)
        } else {
            0
        }
    }

    /// Total container memory (MB) currently reserved against the container VM budget by running
    /// (and cancelling) tasks.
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

    /// Number of running (and cancelling) tasks currently holding container VM memory (`cmem_vm > 0`).
    pub fn granted_container_mem_count(&self) -> usize {
        self.tasks.values().filter(|t| t.cmem_vm_mb > 0).count()
            + self
                .pending_task_cancellations()
                .filter(|&(_, _, _, cmem)| cmem > 0)
                .count()
    }

    /// Books involuntary container-memory overshoot when a live budget refresh drops below
    /// already-running multi-task reservations (never called during admission).
    fn sync_container_mem_debt(&mut self) {
        self.container_mem_debt_mb = match self.container_budget_mb() {
            Some(budget) if self.granted_container_mem_count() > 1 => {
                self.reserved_container_mem_mb().saturating_sub(budget)
            }
            _ => 0,
        };
    }

    /// Books involuntary host-memory overshoot when the host budget steps down below
    /// already-running host reservations (for example, when the first container-memory task is
    /// admitted or a Docker VM grows while container tasks are booked).
    pub(crate) fn sync_host_mem_debt(&mut self) {
        let budget = self.host_mem_budget_mb();
        self.host_mem_debt_mb = self.reserved_mem_mb().saturating_sub(budget);
    }

    /// True if nothing is granted, waiting, opening, or closing.
    pub fn is_idle(&self) -> bool {
        self.tasks.is_empty()
            && self.leases.is_empty()
            && self.pending_task_cancellations().next().is_none()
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

    /// True while at least one granted, unfinished `--unmeasured` task is running.
    pub fn has_running_unmeasured_task(&self) -> bool {
        self.tasks
            .values()
            .any(|t| t.grant.is_some() && !t.done && t.want.unmeasured)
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
                    check_scope: self.config.require_scope
                        && !t.scope_confirmed
                        && !t.scope_violation
                        && !t.cmd_ended,
                });
            }
        }
        for l in self.leases.values() {
            if l.is_active() || l.is_closing() {
                out.push(crate::engine::wire::SampleRoot {
                    id: OwnerId::Lease(l.id),
                    pgid: l.pgid,
                    root_proc: l.peer,
                    check_scope: false,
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
            DomainFact::NestedReported { user, record } => {
                delta.nested_records.push((self.now_wall_ms, user, record));
            }
            DomainFact::ShutdownIfIdleRequested { conn } => {
                delta.leave_requests.push(Some(conn));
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
                // A re-asked task keeps its original arrival only if it predates this server and
                // is under a day old, so a forged value cannot jump ahead of tasks that queued
                // here first, nor sit at the head forever.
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
                        legacy_children: BTreeMap::new(),
                        local_queue: VecDeque::new(),
                        scope_confirmed: false,
                        scope_violation: false,
                        scope_outside_once: false,
                        cmd_ended: false,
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
            DomainFact::TaskDone { task } => {
                // DONE immediately revokes owner eligibility while keeping capacity until EOF
                // so late CPU / PEAK_MC / EXIT / OOM frames arrive before sealing.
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
            DomainFact::TaskCmdEnded { task } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.cmd_ended = true;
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
                        done: false,
                        cancelled: false,
                        eof: false,
                        grant_sent: false,
                        taker_armed: None,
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
                    // Disconnect without prior DONE = cancelled (stop its pgid if registered).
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
                if matches!(self.pending_ops.get(&op), Some(PendingOp::ScopeKill { target: t }) if *t == target)
                {
                    self.pending_ops.remove(&op);
                    return;
                }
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

    /// `require_scope`: what a sample saw of each unconfirmed task's scope. A child in the scope
    /// confirms the task for good. A wrapper (the `nicely` client process) with no child is never
    /// a violation: it hasn't started CMD, the command after `--`, or CMD is done. Past the
    /// grace, a child outside the scope, or processes the server can't read, get the child's
    /// group (else the task's own) killed, once.
    fn apply_scope_obs(&mut self, sample: &MachineSample, delta: &mut WorldDelta) {
        use crate::engine::wire::ScopeObs;
        let mut kills = Vec::new();
        for u in &sample.per_root {
            let (OwnerId::Task(tid), Some(obs)) = (u.id, u.scope) else {
                continue;
            };
            let Some(t) = self.tasks.get_mut(&tid) else {
                continue;
            };
            if t.scope_confirmed || t.scope_violation || t.cmd_ended {
                continue;
            }
            let past_grace = t.start_mono_ms.is_some_and(|st| {
                self.now_mono_ms.saturating_sub(st) >= self.config.scope_grace_ms
            });
            let leader = match obs {
                ScopeObs::Confirmed => {
                    t.scope_confirmed = true;
                    t.scope_outside_once = false;
                    continue;
                }
                ScopeObs::NoChildren => {
                    t.scope_outside_once = false;
                    continue;
                }
                _ if !past_grace => continue,
                // Twice running: a CMD_ENDED written before the wrapper's helpers started can
                // still reach the engine after a sample that saw them. Two samples narrow that
                // race; they don't close it.
                _ if !t.scope_outside_once => {
                    t.scope_outside_once = true;
                    continue;
                }
                ScopeObs::Outside { leader } => leader,
                ScopeObs::Unreadable => None,
            };
            let leader = leader.or_else(|| {
                t.pgid
                    .zip(t.leader_start_time)
                    .map(|(pid, start_time)| ProcKey { pid, start_time })
            });
            t.scope_violation = true;
            self.unscoped_total += 1;
            if let Some(l) = leader {
                kills.push((tid, l));
            }
        }
        for (tid, l) in kills {
            let op = self.alloc_op();
            // Not a cancellation: the task keeps its grant until its wrapper goes.
            self.pending_ops.insert(
                op,
                PendingOp::ScopeKill {
                    target: OwnerId::Task(tid),
                },
            );
            delta
                .immediate_kills
                .push((op, OwnerId::Task(tid), l.pid, Some(l)));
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
        // A total only when it covers every running task: 0 when none runs on a supported host,
        // and absent when any running task has no slice reading (unsliced, or not yet sampled).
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
        self.apply_scope_obs(&sample, delta);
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
                // Live burst ratchet and post-warmup windowed decay under V1Peak.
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
                    task_ours_mc = task_ours_mc.saturating_add(tail_mc);
                }
            }
            // Active `--unmeasured` tasks already book their daemon's CPU share in `charge_mc`,
            // while their real work runs outside our cgroup/tree and shows up in `outside`.
            // Credit the unmeasured remainder (`charge_mc - task_ours_mc`) against `competing`
            // so daemon work within booked cores is not double-counted; bursts above booked
            // cores still flow into `competing` and shrink `pool_cpus`.
            if t.grant.is_some() && !t.done && t.want.unmeasured {
                unmeasured_credit_mc =
                    unmeasured_credit_mc.saturating_add(t.charge_mc.saturating_sub(task_ours_mc));
            }
            t.last_sampled_cpu_ms = t.last_sampled_cpu_ms.saturating_add(interval_ms);
        }

        // Update machine facts and competing load.
        let busy = sample.busy_mc as f64 / 1000.0;
        let ours = ours_mc as f64 / 1000.0;
        let yielding = sample.yielding_mc as f64 / 1000.0;
        let unmeasured_credit = unmeasured_credit_mc as f64 / 1000.0;
        let outside = (busy - ours).max(0.0);
        let competing = (busy - ours - yielding - unmeasured_credit).max(0.0);
        // The gate reads physical utilization, so booked `--unmeasured` daemon work still counts
        // as busy here; the credit above only shrinks how much `competing` is fed once it opens.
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
        self.machine.pressure_label = sample.pressure_label;
        self.machine.load1 = sample.load1;
        self.machine.psi_cpu_pct = sample.psi_cpu_pct;
        self.machine.has_sample = true;

        // Always update controller telemetry even when feedback resizing is disabled (#45-14).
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

        // Check run liveness for deterministic `run_finish`.
        let live_runs: BTreeSet<RunId> = self.tasks.values().map(TaskState::run_id).collect();
        let gone_map: BTreeMap<RunId, bool> = sample.run_liveness.into_iter().collect();
        self.runs.retain(|rid, r| {
            if live_runs.contains(rid) {
                return true;
            }
            let owner_gone = gone_map.get(rid).copied().is_some_and(|alive| !alive);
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
        // Clear `past_head` on any running task that referenced this departed queue entry.
        for other in self.tasks.values_mut() {
            if other.past_head == Some(QueueId::Task(task)) {
                other.past_head = None;
            }
        }
        // If task was running and disconnected without DONE, cancel its pgid and stop its slice.
        let mut pending_cancel = None;
        let unclean = t.grant.is_some() && !t.done && !t.cancelled;
        if unclean {
            t.cancelled = true;
            if let Some(pgid) = t.pgid {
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
        // Promote any surviving legacy child leases to root leases, transferring the task's
        // already-backed integer charge (exact conservation: sum_after <= sum_before!).
        let mut remaining_task_charge = t.charge_mc;
        for (&clid, &borrowed) in &t.legacy_children {
            let transfer_mc = ((borrowed as u64) * 1000).min(remaining_task_charge);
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
        // Release any local-queued waiters to become top-level waiting leases.
        for clid in t.local_queue.drain(..) {
            if let Some(cl) = self.leases.get_mut(&clid) {
                cl.owner = None;
            }
        }
        // Promote any closing child leases still owned by `task` after leaving `t.legacy_children`
        // so they are not stranded when `task` is removed.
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

        // Update run stats and seal task record.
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
                target,
                source,
                requested,
                is_initial_setup,
            } => {
                // Re-insert briefly and route through apply_tokens_put with n = 0 (exact Rule 3!).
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
                // Treat failed RemoveFifo (e.g. ENOENT) as settled so charge isn't stranded.
                if let Some(l) = self.leases.get_mut(&lease)
                    && let LeasePhase::Closing(ref mut cs) = l.phase
                    && cs.awaiting_remove_fifo == Some(op)
                {
                    cs.awaiting_remove_fifo = None;
                }
                self.try_finalize_closing_lease(lease, delta);
            }
            PendingOp::ScopeKill { .. } => {}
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
                let lent_mc = ((t.legacy_lent_total() as u64).saturating_mul(1000))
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
                let mem_w = crate::pool::mem_width(
                    &t.want.want,
                    policy,
                    self.config.cpus_nominal,
                    credit,
                    g.cpus,
                );
                let expected_cmem = t.want.container_mem_at(mem_w);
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
                        if pl.is_closing() {
                            return Err(format!("lease {lid:?} owned by closing lease {plid:?}"));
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
mod tests;

/// `WorldState::runs` as a list of its runs, each of which carries its own id.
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
