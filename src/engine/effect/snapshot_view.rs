//! The status snapshot `top`, `status` and WATCH read, projected from the world and the plan.
use super::*;

/// Granted tasks, first started first.
fn running_in_start_order(w: &WorldState) -> Vec<TaskId> {
    let mut ids: Vec<TaskId> = w
        .tasks
        .iter()
        .filter(|(_, t)| t.grant.is_some())
        .map(|(&id, _)| id)
        .collect();
    ids.sort_by_key(|id| (w.tasks[id].start_mono_ms, id.0));
    ids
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

    let runs = build_run_views(w, now, head.as_ref());
    let running = running_in_start_order(w).into_iter().map(&view).collect();
    let queue = queue_tasks.iter().copied().map(&view).collect();
    let (container_budget_mb, container_reserved_mb, container_vm_mem_mb) =
        container_status_fields(w);
    Snapshot {
        schema: 4,
        t: w.now_wall_ms,
        sched: w.config.sched.as_str().to_string(),
        nominal: w.config.cpus_nominal,
        pool: w.pool_cpus,
        outside: w.machine.outside_ema,
        competing: Some(w.machine.competing_ema),
        used: ((w.total_root_charge_mc() + 500) / 1000) as usize,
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
        swap_used_bytes: w.machine.swap_used_bytes,
        swap_in_bytes_per_sec: w.machine.swap_in_bytes_per_sec,
        swap_out_bytes_per_sec: w.machine.swap_out_bytes_per_sec,
        load1: w.machine.load1,
        cores_busy_peak: w.machine.peak_busy_cores,
        psi_cpu: w.machine.psi_cpu_pct,
        pressure: w.machine.pressure_label.clone(),
        mem_backstop: w.machine.mem_pressure,
        supervised: w.config.supervised,
        retire_requested_ms: w.retire_requested_ms,
        args_source: w.config.args_source.map(|s| s.as_str().to_string()),
        head,
        runs,
        running,
        queue,
        leases: lease_views(w),
    }
}

fn build_run_views(w: &WorldState, now: u64, head: Option<&Head>) -> Vec<RunView> {
    let mut runs_list: Vec<_> = w
        .runs
        .values()
        .filter(|r| {
            now.saturating_sub(r.last_seen_mono_ms) < 120_000
                || w.tasks.values().any(|t| t.run_id() == r.id)
        })
        .collect();
    runs_list.sort_by_key(|r| r.first_seq);

    runs_list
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
                            head.filter(|h| h.id == t.id.0)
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
        .collect()
}

/// Projects the current `WorldState` into the compact read-only HTTP `/v1/status` payload.
pub fn build_http_status(w: &WorldState, host: &str) -> HttpStatus {
    let finite = |v: f64| if v.is_finite() { v } else { 0.0 };
    let mut running = 0usize;
    let (queued, oldest_wait_ms) = w.queued_demand();
    let mut threads = BTreeSet::new();

    for t in w.tasks.values() {
        running += usize::from(t.grant.is_some());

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
        swap_used_bytes: w.machine.swap_used_bytes,
        swap_in_bytes_per_sec: crate::engine::wire::sanitize_non_neg_rate(
            w.machine.swap_in_bytes_per_sec,
        ),
        swap_out_bytes_per_sec: crate::engine::wire::sanitize_non_neg_rate(
            w.machine.swap_out_bytes_per_sec,
        ),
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
        retire_requested_ms: w.retire_requested_ms,
        args_source: w.config.args_source.map(|s| s.as_str().to_string()),
    }
}

/// Returns the root leases that hold tokens, oldest first. `top` and the `sample` event record show
/// these leases.
pub(crate) fn lease_views(w: &WorldState) -> Vec<crate::snapshot::LeaseView> {
    let mut ls: Vec<_> = w
        .leases
        .values()
        .filter(|l| l.owner.is_none() && l.root_charge_mc > 0)
        .collect();
    ls.sort_by_key(|l| l.seq);
    ls.into_iter()
        .map(|l| crate::snapshot::LeaseView {
            id: l.id.0,
            uid: l.user.map(|u| u.0),
            task: l.task.clone(),
            class: l.class.as_str().to_string(),
            tokens: w.subtree_tokens(l.id),
            want: l.want,
            mem_mb: l.reserved_mem_mb(),
            mem_per_worker_mb: l.mem_per_worker_mb,
            elapsed_s: w.now_mono_ms.saturating_sub(l.arrival_mono_ms) as f64 / 1000.0,
            pid: l.peer.map(|p| p.pid),
        })
        .collect()
}

/// Returns the container VM's budget, reservation and size while a probed VM is up.
pub(super) fn container_status_fields(
    w: &WorldState,
) -> (Option<usize>, Option<usize>, Option<usize>) {
    match (w.container_budget_mb(), w.machine.container_vm_mem_mb) {
        (Some(budget), Some(vm)) => (Some(budget), Some(w.reserved_container_mem_mb()), Some(vm)),
        _ => (None, None, None),
    }
}
