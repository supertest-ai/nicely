//! The `task` event record: one line per finished, refused or reclaimed task.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::engine::types::UserId;
use crate::engine::world::{TaskState, WorldState};
use crate::pool::{ChargeRule, DecideInput, is_zero_usize};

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
    /// Opaque `NICELY_TAGS` pairs (omitted when none). Nothing
    /// schedules, sizes or learns from them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, String>,
    /// The checkout's lowercase `owner/name` (omitted outside git). Nothing schedules, sizes or
    /// learns from it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(default)]
    pub thread: Option<String>,
    #[serde(default)]
    pub group: String,
    /// The kernel-verified uid of the user who asked. Stays on this host: never in `/v1/status`
    /// (ADR 0002 §7, §10).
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
    /// ranged auto-fits; omitted when uncapped.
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
    /// True when the task ran with `--docker` (omitted otherwise).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub docker: bool,
    /// With `--docker`, the container booking (`Cfix`, `Cpw`) learned from labelled container
    /// history. `container_mem_mb` and `container_mem_per_worker_mb` stay the declared floors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_mem_learned_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_mem_learned_per_worker_mb: Option<usize>,
    #[serde(default)]
    pub est_ms: u64,
    #[serde(default)]
    pub est_mem_mb: Option<usize>,
    #[serde(default)]
    pub enforce: Option<String>,
    /// True when a top-level Linux task ran without a systemd scope (no `systemd-run`, no user
    /// bus, or `NICELY_CGROUP=0`), so no cgroup held it to its grant. Omitted otherwise.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unscoped: bool,
    #[serde(default)]
    pub ran: bool,
    #[serde(default)]
    pub width: Option<usize>,
    #[serde(default)]
    pub mem_mb: Option<usize>,
    /// True when `mem_cap_mb` strictly lowered `mem_mb` at the granted width (omitted when false
    /// or ungranted).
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
    /// With `--docker`, the peak memory (MB) of the task's labelled containers, as the wrapper
    /// sampled it (omitted otherwise or when never sampled). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docker_peak_mb: Option<u64>,
    /// Set to `"rootful-twin"` when Linux rootful Docker with the systemd cgroup driver placed
    /// containers in the root-level cgroup slice `/sys/fs/cgroup/nicely_<pid>.slice` and `nicely`
    /// measured them there. Omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_cgroup: Option<String>,
    /// True when containers placed in rootful Docker's root-level cgroup slice were still running
    /// after the wrapped command exited (omitted when false).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub container_left_running: bool,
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
    /// child to avoid holding a grant indefinitely. Omitted on normal runs.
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
    /// The CPU share the grant was sized by (unrelated to `share_name`).
    #[serde(default)]
    pub share: Option<usize>,
    /// The `nicely serve --share` booking it joined (omitted when it joined none).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share_name: Option<String>,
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

fn wait_by(t: &TaskState) -> BTreeMap<String, u64> {
    t.wait
        .by
        .iter()
        .map(|(k, &v)| (k.as_str().to_string(), v))
        .collect()
}

pub fn build_task_record(w: &WorldState, t: &TaskState) -> TaskRecord {
    let start_ms = t.start_wall_ms();
    let duration_ms = t.start_mono_ms.map(|st| w.now_mono_ms.saturating_sub(st));
    let ctx = t.grant_ctx.as_ref();
    // A `--docker` task books its learned container memory; the record keeps these declared floors.
    let floors = t.want.docker_declared;
    TaskRecord {
        t: w.now_wall_ms,
        uid: t.user,
        run: t.want.run.clone(),
        task: t.want.task.clone(),
        task_id: t.want.task_id.clone(),
        tags: t.want.tags.clone(),
        repo: t.want.repo.clone(),
        thread: t.want.thread.clone(),
        group: t.want.group.clone(),
        class: t.want.class.as_str().to_string(),
        cpus_min: t.want.want.cpu_min,
        cpus_max: t.want.want.cpu_max,
        mem_per_worker_mb: t.want.want.mem_per_worker,
        mem_fixed_mb: t.want.want.mem_fixed,
        mem_cap_mb: t.want.want.mem_cap,
        container_mem_mb: floors.map_or(t.want.container_mem_mb, |d| d.0),
        container_mem_per_worker_mb: floors.map_or(t.want.container_mem_per_worker_mb, |d| d.1),
        container_mem_host_mb: t.cmem_host_mb,
        container_mem_vm_mb: t.cmem_vm_mb,
        docker: floors.is_some(),
        container_mem_learned_mb: floors.map(|_| t.want.container_mem_mb),
        container_mem_learned_per_worker_mb: floors.map(|_| t.want.container_mem_per_worker_mb),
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
        wait_by: wait_by(t),
        start_ms,
        duration_ms,
        peak_mb: t.peak_mb.unwrap_or(t.sampled_rss_mb),
        slice_nonreclaimable_peak_mb: t.slice_nonreclaimable_peak_mb.filter(|_| t.grant.is_some()),
        cpu_ms: t
            .final_cpu_ms
            .or_else(|| (t.last_sampled_cpu_ms > 0).then_some(t.last_sampled_cpu_ms)),
        peak_mc: t.reported_peak_mc.or(t.peak_mc_observed),
        throttled_usec: t.reported_throttled_usec,
        // A `--docker` wrapper reports its labelled containers' peak on the same line.
        container_peak_mb: t.reported_container_peak_mb.filter(|_| floors.is_none()),
        docker_peak_mb: t.reported_container_peak_mb.filter(|_| floors.is_some()),
        container_cgroup: t.rootful_twin.then(|| "rootful-twin".to_string()),
        container_left_running: t.container_left_running,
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
        share_name: (w.config.joined_share(t.want.share.as_deref())).map(str::to_string),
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
