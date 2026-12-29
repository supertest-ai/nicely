use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::engine::types::UserId;
use crate::engine::world::{TaskState, WorldState};
use crate::pool::{ChargeRule, DecideInput, is_zero_usize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskRecord {
    pub t: u64,
    #[serde(default)]
    pub run: String,
    #[serde(default)]
    pub task: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(default)]
    pub thread: Option<String>,
    #[serde(default)]
    pub group: String,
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
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub docker: bool,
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
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unscoped: bool,
    #[serde(default)]
    pub ran: bool,
    #[serde(default)]
    pub width: Option<usize>,
    #[serde(default)]
    pub mem_mb: Option<usize>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_peak_mb: Option<u64>,
    #[serde(default)]
    pub cpu_ms: Option<u64>,
    #[serde(default)]
    pub peak_mc: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throttled_usec: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_peak_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docker_peak_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_cgroup: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub container_left_running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_peak_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_peak_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_shared: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_base_mb: Option<u64>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_sig: Option<String>,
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
            let mem_cpus = ctx.map_or(g.cpus, |c| {
                crate::pool::mem_sizing_cpus_for(&c.decision, g.cpus)
            });
            crate::pool::mem_cap_bound(&t.want.want, mem_cpus)
        }),
        backfill: ctx.is_some_and(|c| c.backfill),
        backfill_kind: ctx.and_then(|c| c.backfill_kind.map(|k| k.as_str().to_string())),
        head_reserved_ms: ctx.and_then(|c| c.head_reserved_ms),
        arrival_ms: t.orig_arrival_ms.unwrap_or(t.arrival_wall_ms),
        reattached: t.orig_arrival_ms.is_some(),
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
