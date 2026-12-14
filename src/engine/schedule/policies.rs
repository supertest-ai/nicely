//! Queue admission rules for FIFO and EASY/group scheduling.
use super::*;

/// Bounded completion horizon projected for a running task that has overrun its
/// duration estimate (`expected_end <= now`). Prevents an overrunning task from
/// clearing `shadow_mono_ms` to `None` and starving short backfill candidates
/// while bounding how long backfill admitted under this rule can delay the head.
pub(crate) const OVERRUN_SHADOW_HORIZON_MS: u64 = 10_000;

fn fifo_min_needs(inp: &DecideInput, t: &TaskState) -> (usize, usize, usize) {
    pool::fifo_clamped(inp).map_or_else(
        || {
            let cmem_host = pool::cmem_for(inp, t.want.want.cpu_min);
            let cmem_vm = pool::cmem_vm_for(inp, t.want.want.cpu_min);
            (
                t.want.want.cpu_min,
                pool::mem_for(&t.want.want, t.want.want.cpu_min).saturating_add(cmem_host),
                cmem_vm,
            )
        },
        |(g, cmem_host, _, _)| {
            (
                g.cpus,
                g.mem.saturating_add(cmem_host),
                pool::cmem_vm_at_mem_width(inp, g.cpus),
            )
        },
    )
}

fn block_fifo_tail(
    w: &WorldState,
    head: QueueId,
    tail: &[QueueId],
    room: SimRoom,
    plan: &mut SchedulePlan,
) {
    for &later in tail {
        if let QueueId::Task(ltid) = later {
            if oversize_block(w, ltid, PolicyBounds::Fifo, room, plan) {
                continue;
            }
            let lt = &w.tasks[&ltid];
            let inp = task_decide_input(w, lt, PolicyBounds::Fifo, room, 0, None);
            let (need_cpus, need_host_mem, need_cmem) = fifo_min_needs(&inp, lt);
            let b = match shortfall_for_task(w, lt, need_cpus, need_host_mem, need_cmem, room) {
                Some(r) => r,
                None => held_reason(w, head, ltid, "waits behind the head (FIFO)".into()),
            };
            plan.blocked.insert(ltid, b);
        }
    }
}

pub(super) fn plan_fifo_walk(
    w: &WorldState,
    queue: &[QueueId],
    targets: &BTreeMap<LeaseId, usize>,
    room: &mut SimRoom,
    plan: &mut SchedulePlan,
    grow_cap_mc: &mut Option<u64>,
) {
    let helpable: Vec<bool> = queue
        .iter()
        .map(|&q| can_head_be_helped(w, q, PolicyBounds::Fifo))
        .collect();
    let mut helpable_behind = vec![0usize; queue.len()];
    let mut seen_helpable = 0usize;
    for i in (0..queue.len()).rev() {
        helpable_behind[i] = seen_helpable;
        if helpable[i] {
            seen_helpable += 1;
        }
    }
    for (idx, &q) in queue.iter().enumerate() {
        let behind = helpable_behind[idx];
        match q {
            QueueId::Task(tid) => {
                let t = &w.tasks[&tid];
                if container_vm_ready(w, t) {
                    let lb = lowest_booking(w, t, PolicyBounds::Fifo);
                    if let Some(kind) = lb.oversize {
                        if try_run_alone(
                            w,
                            t,
                            PolicyBounds::Fifo,
                            lb,
                            &queue[idx + 1..],
                            room,
                            plan,
                        ) {
                            *grow_cap_mc = Some(0);
                            return;
                        }
                        plan.blocked
                            .insert(tid, oversize_blocked_reason(w, t, lb, kind, *room));
                        continue;
                    }
                }
                let inp = task_decide_input(w, t, PolicyBounds::Fifo, *room, behind, None);
                if container_vm_ready(w, t)
                    && let Some(out) = pool::decide_mc(&inp)
                {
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
                    room.admit_task(w, out.charge_mc, out.host_mem_mb(), out.cmem_vm_mb);
                    plan.task_admits.push(PlannedTaskAdmit {
                        task: tid,
                        grant: out.grant,
                        cmem_host_mb: out.cmem_host_mb,
                        cmem_vm_mb: out.cmem_vm_mb,
                        charge_mc: out.charge_mc,
                        ctx,
                        ahead_of: None,
                        past_head: None,
                        alone: None,
                        asked_client_mb: None,
                    });
                } else {
                    let (need_cpus, need_host_mem, need_cmem) = fifo_min_needs(&inp, t);
                    if !helpable[idx] {
                        let reason = unhelpable_shortfall_for_task(
                            w,
                            t,
                            need_cpus,
                            need_host_mem,
                            need_cmem,
                            *room,
                        );
                        plan.blocked.insert(tid, reason);
                        continue;
                    }
                    let reason =
                        shortfall_for_task(w, t, need_cpus, need_host_mem, need_cmem, *room)
                            .unwrap_or((BlockReason::Cpu, "its minimum doesn't fit".into()));
                    plan.blocked.insert(tid, reason);
                    plan.head = Some(HeadView {
                        id: q,
                        reservation_mono_ms: None,
                        need_cpus,
                        need_mem: need_host_mem,
                    });
                    block_fifo_tail(w, q, &queue[idx + 1..], *room, plan);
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
                let avail_tokens = ((room.free_mc + credit_mc).max(0) / 1000) as usize;
                let target = targets.get(&lid).copied().unwrap_or(1).max(1);
                if avail_tokens >= 1 {
                    let give = l.want.min(target).min(avail_tokens).max(1);
                    room.free_mc -= (give as i64) * 1000;
                    plan.lease_admits.push(PlannedLeaseAdmit {
                        lease: lid,
                        kind: LeaseAdmitKind::Root { tokens: give },
                    });
                } else {
                    if !helpable[idx] {
                        continue;
                    }
                    plan.head = Some(HeadView {
                        id: q,
                        reservation_mono_ms: None,
                        need_cpus: 1,
                        need_mem: 0,
                    });
                    block_fifo_tail(w, q, &queue[idx + 1..], *room, plan);
                    *grow_cap_mc = Some(0);
                    return;
                }
            }
        }
    }
}

pub(super) fn plan_easy_walk(
    w: &WorldState,
    queue: &[QueueId],
    targets: &BTreeMap<LeaseId, usize>,
    room: &mut SimRoom,
    plan: &mut SchedulePlan,
    grow_cap_mc: &mut Option<u64>,
) {
    let now = w.now_mono_ms;
    let container_budget = w.container_budget_mb();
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
            done: t.done,
            backfill_start_mono_ms: t
                .grant_ctx
                .as_ref()
                .is_some_and(|c| c.backfill)
                .then_some(t.start_mono_ms)
                .flatten(),
            past_head: t.past_head,
            end_mono_ms: end,
            id: tid.0,
            charge_mc: t.charge_mc,
            mem_mb: t.host_reserved_mem_mb(),
            cmem_mb: t.cmem_vm_mb,
        });
    }
    // Running/opening/closing root leases have unknown end (order = 2, 39-12 / L7!).
    // Note: live leases do NOT promise to release tokens before the head, so they are NOT counted
    // as releasing before a reservation unless they already exited (ADR §3: if a lease holds tokens
    // so the head cannot fit even after all running tasks end, no backfill or Grow is allowed!).
    while let Some((&head, tail)) = rest.split_first() {
        if let QueueId::Task(tid) = head {
            let t = &w.tasks[&tid];
            if container_vm_ready(w, t) {
                let lb = lowest_booking(w, t, PolicyBounds::EasyOrGroup);
                if let Some(kind) = lb.oversize {
                    if try_run_alone(w, t, PolicyBounds::EasyOrGroup, lb, tail, room, plan) {
                        *grow_cap_mc = Some(0);
                        return;
                    }
                    plan.blocked
                        .insert(tid, oversize_blocked_reason(w, t, lb, kind, *room));
                    rest = tail;
                    continue;
                }
            }
        }
        let head_credit_mc = match head {
            QueueId::Task(tid) if w.tasks[&tid].want.class == PriorityClass::Interactive => {
                w.reserve_mc()
            }
            QueueId::Lease(lid) if w.leases[&lid].class == PriorityClass::Interactive => {
                w.reserve_mc()
            }
            _ => 0,
        };

        // Host-memory budget reduction (MB) while any container-memory task is booked against the
        // macOS Docker VM (`base_budget - active_vm_budget`; 0 when no VM budget drop applies).
        let vm_host_budget_drop = w
            .config
            .mem_budget_mb
            .saturating_sub(w.host_mem_budget_for(true));
        let drained_mem_cap = w.max_free_mem_if_drained_mb();

        #[derive(Clone, Copy)]
        struct TimelinePoint {
            at: Option<u64>,
            /// True when `at` is a synthetic bounded horizon for an overrun running task rather
            /// than an observed future estimate; never coalesced with other timeline points.
            overrun: bool,
            mc: i64,
            /// Signed budget headroom (`budget - reserved_mem`); negative while in host_mem_debt_mb
            /// so released memory repays debt before raising projected free memory.
            budget_free_mb: i64,
            avail_free_mb: usize,
            reserved_mem_mb: usize,
            cmem_mb: usize,
        }
        impl TimelinePoint {
            fn free_mem_mb(self, mem_pressure: bool, drained_mem_cap: usize) -> usize {
                if mem_pressure && self.reserved_mem_mb > 0 {
                    return 0;
                }
                (self.budget_free_mb.max(0) as usize)
                    .min(self.avail_free_mb)
                    .min(drained_mem_cap)
            }
        }

        // Build dual timelines (`honoured` vs `real`), ported verbatim from v0.5.0 in millicores!
        let head_arrival_mono_ms = match head {
            QueueId::Task(tid) => w.tasks[&tid].arrival_mono_ms,
            QueueId::Lease(lid) => w.leases[&lid].arrival_mono_ms,
        };
        struct TimelineEnd {
            eff_order: u8,
            projected_at: Option<u64>,
            is_overrun: bool,
            orig_end: Option<u64>,
            id: u64,
            charge_mc: u64,
            mem_mb: usize,
            cmem_mb: usize,
        }
        // Disable synthetic overrun projection for this head whenever any overrunning task has
        // already sent DONE (awaiting EOF) or was itself backfilled while this head was queued.
        // Reverting all `r.order == 0` tasks uniformly to baseline `(eff_order = 0, at = None)`
        // prevents relative-order inversions against older overruns, long future completions, or
        // unknown-duration tasks, and prevents chained backfill overruns behind a long overrun.
        let suppress_overrun_horizon = running_ends_base.iter().any(|r| {
            r.order == 0
                && (r.done
                    || r.backfill_start_mono_ms
                        .is_some_and(|st| st >= head_arrival_mono_ms))
        });
        let build_timeline = |honour: bool| {
            let overrun_at = now.saturating_add(OVERRUN_SHADOW_HORIZON_MS);
            let mut ends: Vec<TimelineEnd> = running_ends_base
                .iter()
                .map(|r| {
                    let is_overrun = !suppress_overrun_horizon && r.order == 0;
                    let (eff_order, projected_at) = if honour && r.past_head == Some(head) {
                        (
                            3u8,
                            if is_overrun {
                                Some(overrun_at)
                            } else {
                                r.end_mono_ms.filter(|&e| e > now)
                            },
                        )
                    } else if is_overrun {
                        (1u8, Some(overrun_at))
                    } else {
                        (r.order, r.end_mono_ms.filter(|&e| e > now))
                    };
                    TimelineEnd {
                        eff_order,
                        projected_at,
                        is_overrun,
                        orig_end: r.end_mono_ms,
                        id: r.id,
                        charge_mc: r.charge_mc,
                        mem_mb: r.mem_mb,
                        cmem_mb: r.cmem_mb,
                    }
                })
                .collect();
            ends.sort_by_key(|e| (e.eff_order, e.projected_at, e.is_overrun, e.orig_end, e.id));
            let init_budget_free = (room.host_budget_mb(w) as i64) - (room.reserved_mem as i64);
            let mut points: Vec<TimelinePoint> = vec![TimelinePoint {
                at: Some(now),
                overrun: false,
                mc: room.free_mc + head_credit_mc,
                budget_free_mb: init_budget_free,
                avail_free_mb: room.avail_mem,
                reserved_mem_mb: room.reserved_mem,
                cmem_mb: room.reserved_cmem,
            }];
            for e in ends {
                let n = points.len();
                let last = points.last_mut().unwrap();
                if n > 1
                    && !e.is_overrun
                    && !last.overrun
                    && e.projected_at.is_some()
                    && last.at == e.projected_at
                {
                    let prev_cmem = last.cmem_mb;
                    last.mc += e.charge_mc as i64;
                    last.budget_free_mb += e.mem_mb as i64;
                    last.avail_free_mb = last.avail_free_mb.saturating_add(e.mem_mb);
                    last.reserved_mem_mb = last.reserved_mem_mb.saturating_sub(e.mem_mb);
                    last.cmem_mb = last.cmem_mb.saturating_sub(e.cmem_mb);
                    if prev_cmem > 0 && last.cmem_mb == 0 && vm_host_budget_drop > 0 {
                        last.budget_free_mb += vm_host_budget_drop as i64;
                    }
                } else {
                    let prev_cmem = last.cmem_mb;
                    let mut next = TimelinePoint {
                        at: e.projected_at,
                        overrun: e.is_overrun,
                        mc: last.mc + e.charge_mc as i64,
                        budget_free_mb: last.budget_free_mb + e.mem_mb as i64,
                        avail_free_mb: last.avail_free_mb.saturating_add(e.mem_mb),
                        reserved_mem_mb: last.reserved_mem_mb.saturating_sub(e.mem_mb),
                        cmem_mb: last.cmem_mb.saturating_sub(e.cmem_mb),
                    };
                    if prev_cmem > 0 && next.cmem_mb == 0 && vm_host_budget_drop > 0 {
                        next.budget_free_mb += vm_host_budget_drop as i64;
                    }
                    points.push(next);
                }
            }

            let pick = points.iter().enumerate().find_map(|(k, &pt)| {
                let free_without_credit = pt.mc - head_credit_mc;
                let pt_mem = pt.free_mem_mb(w.machine.mem_pressure, drained_mem_cap);
                match head {
                    QueueId::Task(tid) => {
                        let t = &w.tasks[&tid];
                        if !container_vm_ready(w, t) {
                            return None;
                        }
                        let inp = task_decide_input(
                            w,
                            t,
                            PolicyBounds::EasyOrGroup,
                            SimRoom {
                                free_mc: free_without_credit,
                                free_mem: pt_mem,
                                reserved_mem: pt.reserved_mem_mb,
                                reserved_cmem: pt.cmem_mb,
                                avail_mem: pt.avail_free_mb,
                            },
                            0,
                            None,
                        );
                        pool::decide_mc(&inp).map(|out| {
                            (
                                k,
                                out.grant.cpus,
                                out.host_mem_mb(),
                                out.charge_mc,
                                out.cmem_vm_mb,
                                Some((inp, out)),
                            )
                        })
                    }
                    QueueId::Lease(lid) => {
                        let l = &w.leases[&lid];
                        let avail_tokens = (pt.mc.max(0) / 1000) as usize;
                        if avail_tokens >= 1 {
                            let target = targets.get(&lid).copied().unwrap_or(1).max(1);
                            let give = l.want.min(target).min(avail_tokens).max(1);
                            Some((k, give, 0, (give as u64) * 1000, 0, None))
                        } else {
                            None
                        }
                    }
                }
            });
            let at = pick.as_ref().map(|&(k, ..)| points[k].at);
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

        let (Some((k, need_cpus, need_host_mem, need_mc, _need_cmem_vm, need_out)), Some(_)) =
            (&shown.1, &other.1)
        else {
            if !can_head_be_helped(w, head, PolicyBounds::EasyOrGroup) {
                // Waiting for running nicely work to end cannot make the head fit (e.g. outside
                // memory usage keeps `mem_avail + releasable < need`). Leave the head queued at
                // the front without blocking tasks behind it or Grow.
                if let QueueId::Task(tid) = head {
                    let t = &w.tasks[&tid];
                    let inp = task_decide_input(w, t, PolicyBounds::EasyOrGroup, *room, 0, None);
                    let (lo, _, _) = pool::easy_widths(&inp);
                    let (min_g, min_cmem_host) = pool::easy_grant_at(&inp, lo);
                    let min_host_mem = min_g.mem.saturating_add(min_cmem_host);
                    let need_cmem = pool::cmem_vm_at_mem_width(&inp, lo);
                    let reason = unhelpable_shortfall_for_task(
                        w,
                        t,
                        min_g.cpus,
                        min_host_mem,
                        need_cmem,
                        *room,
                    );
                    plan.blocked.insert(tid, reason);
                }
                rest = tail;
                continue;
            }
            // Head CAN be helped by waiting (waiting on lease, pending kill, sampled RSS,
            // memory-pressure backstop, or initial container probe): block everyone behind and
            // allow NO backfill or Grow (39-12/L7).
            match head {
                QueueId::Task(tid) => {
                    let t = &w.tasks[&tid];
                    let inp = task_decide_input(w, t, PolicyBounds::EasyOrGroup, *room, 0, None);
                    let (lo, _, _) = pool::easy_widths(&inp);
                    let (min_g, min_cmem_host) = pool::easy_grant_at(&inp, lo);
                    let min_host_mem = min_g.mem.saturating_add(min_cmem_host);
                    let need_cmem = pool::cmem_vm_at_mem_width(&inp, lo);
                    let reason =
                        shortfall_for_task(w, t, min_g.cpus, min_host_mem, need_cmem, *room)
                            .unwrap_or((BlockReason::Cpu, "its minimum doesn't fit".into()));
                    plan.blocked.insert(tid, reason);
                    plan.head = Some(HeadView {
                        id: head,
                        reservation_mono_ms: None,
                        need_cpus: min_g.cpus,
                        need_mem: min_host_mem,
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
            #[cfg(test)]
            NO_RESERVATION_HOLDS.with(|n| n.set(n.get() + 1));
            #[cfg(test)]
            let mut same_run_spare = same_run_spare_now(w, head, *room);
            for &later in tail {
                if let QueueId::Task(ltid) = later {
                    if oversize_block(w, ltid, PolicyBounds::EasyOrGroup, *room, plan) {
                        continue;
                    }
                    #[cfg(test)]
                    if let Some(spare) = same_run_spare.as_mut()
                        && queue_class_and_run(w, later) == queue_class_and_run(w, head)
                        && backfill_now_within(w, ltid, head, spare, room, plan)
                    {
                        continue;
                    }
                    let lt = &w.tasks[&ltid];
                    let inp = task_decide_input(w, lt, PolicyBounds::EasyOrGroup, *room, 0, None);
                    let (lo, _, _) = pool::easy_widths(&inp);
                    let (min_g, min_cmem_host) = pool::easy_grant_at(&inp, lo);
                    let min_host_mem = min_g.mem.saturating_add(min_cmem_host);
                    let need_cmem = pool::cmem_vm_at_mem_width(&inp, lo);
                    let b =
                        match shortfall_for_task(w, lt, min_g.cpus, min_host_mem, need_cmem, *room)
                        {
                            Some(r) => r,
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
                    let (inp, out) = need_out.unwrap();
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
                    room.admit_task(w, out.charge_mc, out.host_mem_mb(), out.cmem_vm_mb);
                    let end = expected_ms(t, out.grant.cpus).map(|d| now.saturating_add(d));
                    let order = if end.is_some() { 1 } else { 2 };
                    running_ends_base.push(RunningEnd {
                        order,
                        done: false,
                        backfill_start_mono_ms: None,
                        past_head: None,
                        end_mono_ms: end,
                        id: tid.0,
                        charge_mc: out.charge_mc,
                        mem_mb: out.host_mem_mb(),
                        cmem_mb: out.cmem_vm_mb,
                    });
                    plan.task_admits.push(PlannedTaskAdmit {
                        task: tid,
                        grant: out.grant,
                        cmem_host_mb: out.cmem_host_mb,
                        cmem_vm_mb: out.cmem_vm_mb,
                        charge_mc: out.charge_mc,
                        ctx,
                        ahead_of: None,
                        past_head: None,
                        alone: None,
                        asked_client_mb: None,
                    });
                }
                QueueId::Lease(lid) => {
                    let give = *need_cpus;
                    room.free_mc -= *need_mc as i64;
                    plan.lease_admits.push(PlannedLeaseAdmit {
                        lease: lid,
                        kind: LeaseAdmitKind::Root { tokens: give },
                    });
                }
            }
            rest = tail;
            continue;
        }

        // Head waits with a reservation at `shown.0[*k].at`.
        let (head_min_mc, head_min_mem, head_min_cpus, head_min_cmem_vm) = match head {
            QueueId::Task(tid) => {
                let t = &w.tasks[&tid];
                let inp = task_decide_input(w, t, PolicyBounds::EasyOrGroup, *room, 0, None);
                let (lo, _, _) = pool::easy_widths(&inp);
                let (min_g, min_cmem_host) = pool::easy_grant_at(&inp, lo);
                let min_host_mem = min_g.mem.saturating_add(min_cmem_host);
                let min_mc = pool::charge_mc(lo, t.want.hist_peak_mc, w.config.charge_rule);
                let mem_w = pool::mem_width_for(&inp, lo);
                let need_cmem = pool::cmem_vm_for(&inp, mem_w);
                let reason = shortfall_for_task(w, t, min_g.cpus, min_host_mem, need_cmem, *room)
                    .unwrap_or((BlockReason::Cpu, "its minimum doesn't fit".into()));
                plan.blocked.insert(tid, reason);
                (min_mc, min_host_mem, min_g.cpus, need_cmem)
            }
            QueueId::Lease(_) => (1000, 0, 1, 0),
        };
        let shown_pt = shown.0[*k];
        let res_mono = (!shown_pt.overrun).then_some(shown_pt.at).flatten();
        plan.head = Some(HeadView {
            id: head,
            reservation_mono_ms: res_mono,
            need_cpus: (*need_cpus).max(head_min_cpus),
            need_mem: (*need_host_mem).max(head_min_mem),
        });

        let mut guards: Vec<Guard> = [shown, other]
            .into_iter()
            .map(|(points, pick, _)| {
                let (pk, _pcpus, pg_host_mem, pmc, p_cmem_vm, _) = pick.unwrap();
                let pt = points[pk];
                let pt_mc = pt.mc.max(0) as u64;
                let pt_mem = pt.free_mem_mb(w.machine.mem_pressure, drained_mem_cap);
                let pt_cmem = pt.cmem_mb;
                let cmem_left = |head_need: usize| match container_budget {
                    None => usize::MAX,
                    Some(_) if head_need == 0 => usize::MAX,
                    Some(b) if head_need > b => 0,
                    Some(b) => b.saturating_sub(pt_cmem).saturating_sub(head_need),
                };
                Guard {
                    shadow_mono_ms: pt.at,
                    overrun_shadow: pt.overrun,
                    spare_mc: pt_mc.saturating_sub(head_min_mc),
                    spare_mem: pt_mem.saturating_sub(head_min_mem),
                    unused_mc: pt_mc.saturating_sub(pmc),
                    unused_mem: pt_mem.saturating_sub(pg_host_mem),
                    spare_cmem: cmem_left(head_min_cmem_vm),
                    unused_cmem: cmem_left(p_cmem_vm),
                    vm_drop_if_cmem: if pt_cmem == 0 { vm_host_budget_drop } else { 0 },
                }
            })
            .collect();

        let head_run = queue_class_and_run(w, head);

        for &cand in tail {
            let older = queue_class_and_run(w, cand) <= head_run;
            let cap_of = |gd: &Guard| {
                if older {
                    (gd.spare_mc, gd.spare_mem, gd.spare_cmem)
                } else {
                    (gd.unused_mc, gd.unused_mem, gd.unused_cmem)
                }
            };
            match cand {
                QueueId::Task(tid) => {
                    if oversize_block(w, tid, PolicyBounds::EasyOrGroup, *room, plan) {
                        continue;
                    }
                    let t = &w.tasks[&tid];
                    let inp_wide =
                        task_decide_input(w, t, PolicyBounds::EasyOrGroup, *room, 0, None);
                    let widest = if container_vm_ready(w, t) {
                        pool::decide_mc(&inp_wide)
                    } else {
                        None
                    };
                    let Some(widest) = widest else {
                        let (lo, _, _) = pool::easy_widths(&inp_wide);
                        let (min_g, min_cmem_host) = pool::easy_grant_at(&inp_wide, lo);
                        let min_host_mem = min_g.mem.saturating_add(min_cmem_host);
                        let need_cmem = pool::cmem_vm_at_mem_width(&inp_wide, lo);
                        let b = match shortfall_for_task(
                            w,
                            t,
                            min_g.cpus,
                            min_host_mem,
                            need_cmem,
                            *room,
                        ) {
                            Some(r) => r,
                            None => held_reason(w, head, tid, "the head goes first".into()),
                        };
                        plan.blocked.insert(tid, b);
                        continue;
                    };

                    let end_for = |cpus: usize| expected_ms(t, cpus).map(|d| now.saturating_add(d));
                    let on_time = |gd: &Guard, cpus: usize| matches!((end_for(cpus), gd.shadow_mono_ms), (Some(e), Some(sh)) if e <= sh);
                    let guard_mem_cost = |gd: &Guard, out: &DecideOutput| {
                        let vm_drop = if out.cmem_vm_mb > 0 {
                            gd.vm_drop_if_cmem
                        } else {
                            0
                        };
                        out.host_mem_mb().saturating_add(vm_drop)
                    };
                    let fits_guard = |gd: &Guard, out: &DecideOutput| {
                        let (cap_mc, cap_mem, cap_cmem) = cap_of(gd);
                        let cmem_ok = out.cmem_vm_mb == 0 || out.cmem_vm_mb <= cap_cmem;
                        on_time(gd, out.grant.cpus)
                            || (out.charge_mc <= cap_mc
                                && guard_mem_cost(gd, out) <= cap_mem
                                && cmem_ok)
                    };

                    // Widest overall, OR widest within what every guard it runs past leaves.
                    let cand_uses_cmem_vm = widest.cmem_vm_mb > 0;
                    let (lim_mc, lim_mem, lim_cmem) = guards
                        .iter()
                        .filter(|gd| !on_time(gd, widest.grant.cpus))
                        .fold((u64::MAX, usize::MAX, usize::MAX), |(mc, m, cm), gd| {
                            let (c_mc, c_m, c_cm) = cap_of(gd);
                            let eff_m = if cand_uses_cmem_vm {
                                c_m.saturating_sub(gd.vm_drop_if_cmem)
                            } else {
                                c_m
                            };
                            (mc.min(c_mc), m.min(eff_m), cm.min(c_cm))
                        });
                    let narrowed = if lim_mc < u64::MAX
                        || lim_mem < usize::MAX
                        || lim_cmem < usize::MAX
                    {
                        let inp_narrow = task_decide_input(
                            w,
                            t,
                            PolicyBounds::EasyOrGroup,
                            *room,
                            0,
                            Some((lim_mc, lim_mem, (lim_cmem < usize::MAX).then_some(lim_cmem))),
                        );
                        pool::decide_mc(&inp_narrow).map(|out| (inp_narrow, out))
                    } else {
                        None
                    };

                    let picked = [Some((inp_wide, widest)), narrowed]
                        .into_iter()
                        .flatten()
                        .find(|(_, out)| guards.iter().all(|gd| fits_guard(gd, out)));

                    if let Some((inp, out)) = picked {
                        let mut past = false;
                        let mut deciding_shadow = guards[0].shadow_mono_ms;
                        for gd in guards.iter_mut() {
                            if !on_time(gd, out.grant.cpus) {
                                let vm_drop = if out.cmem_vm_mb > 0 {
                                    std::mem::take(&mut gd.vm_drop_if_cmem)
                                } else {
                                    0
                                };
                                let mem_cost = out.host_mem_mb().saturating_add(vm_drop);
                                gd.spare_mc = gd.spare_mc.saturating_sub(out.charge_mc);
                                gd.spare_mem = gd.spare_mem.saturating_sub(mem_cost);
                                gd.unused_mc = gd.unused_mc.saturating_sub(out.charge_mc);
                                gd.unused_mem = gd.unused_mem.saturating_sub(mem_cost);
                                gd.spare_cmem = gd.spare_cmem.saturating_sub(out.cmem_vm_mb);
                                gd.unused_cmem = gd.unused_cmem.saturating_sub(out.cmem_vm_mb);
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
                                decision: inp,
                                backfill_kind: Some(kind),
                                head_reserved_mono_ms: deciding_shadow,
                            },
                        );
                        room.admit_task(w, out.charge_mc, out.host_mem_mb(), out.cmem_vm_mb);
                        plan.task_admits.push(PlannedTaskAdmit {
                            task: tid,
                            grant: out.grant,
                            cmem_host_mb: out.cmem_host_mb,
                            cmem_vm_mb: out.cmem_vm_mb,
                            charge_mc: out.charge_mc,
                            ctx,
                            ahead_of: Some(head),
                            past_head: past.then_some(head),
                            alone: None,
                            asked_client_mb: None,
                        });
                    } else {
                        let gd = guards
                            .iter()
                            .find(|gd| !fits_guard(gd, &widest))
                            .unwrap_or(&guards[0]);
                        let (cap_mc, cap_mem, cap_cmem) = cap_of(gd);
                        let cap_cpus = cap_mc / 1000;
                        let cmem_blocked = widest.cmem_vm_mb > 0 && widest.cmem_vm_mb > cap_cmem;
                        let vm_drop_blocked = widest.cmem_vm_mb > 0
                            && gd.vm_drop_if_cmem > 0
                            && guard_mem_cost(gd, &widest) > cap_mem;
                        let spare_msg = if cmem_blocked {
                            format!(
                                "and needs {} MB container mem, more than the {cap_cmem} MB the head leaves",
                                widest.cmem_vm_mb
                            )
                        } else if vm_drop_blocked {
                            format!(
                                "and booking container mem would lower the host budget by {} MB, leaving less than the head needs",
                                gd.vm_drop_if_cmem
                            )
                        } else if older {
                            format!(
                                "and needs more than the {cap_cpus} CPUs / {cap_mem} MB the head leaves"
                            )
                        } else {
                            format!(
                                "and needs more than the {cap_cpus} CPUs / {cap_mem} MB the head can't use (it goes first by class or run)"
                            )
                        };
                        let why = match (
                            end_for(widest.grant.cpus),
                            gd.shadow_mono_ms,
                            gd.overrun_shadow,
                        ) {
                            (None, _, _) => format!(
                                "unknown duration, so it can't backfill on time, {spare_msg}"
                            ),
                            (Some(end), Some(sh), true) => format!(
                                "would end {:.0} s past the head's overrun backfill horizon, {spare_msg}",
                                end.saturating_sub(sh) as f64 / 1000.0
                            ),
                            (Some(end), Some(sh), false) => format!(
                                "would end {:.0} s after the head's reservation, {spare_msg}",
                                end.saturating_sub(sh) as f64 / 1000.0
                            ),
                            (Some(_), None, _) => {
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
                    let avail_mc = ((room.free_mc + credit_mc).max(0) as u64).min(guard_mc);
                    let avail_tokens = (avail_mc / 1000) as usize;
                    let target = targets.get(&lid).copied().unwrap_or(1).max(1);
                    if avail_tokens >= 1 {
                        let give = l.want.min(target).min(avail_tokens).max(1);
                        let cost_mc = (give as u64) * 1000;
                        for gd in &mut guards {
                            gd.spare_mc = gd.spare_mc.saturating_sub(cost_mc);
                            gd.unused_mc = gd.unused_mc.saturating_sub(cost_mc);
                        }
                        room.free_mc -= cost_mc as i64;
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

/// Order-replay variant (c): while a task head waits with no reservation, the free capacity left
/// after setting aside the head's minimum, or `None` when the variant is off or memory is scarce.
#[cfg(test)]
fn same_run_spare_now(w: &WorldState, head: QueueId, room: SimRoom) -> Option<(u64, usize)> {
    use super::{WithinRunOrder, within_run_order};
    let QueueId::Task(tid) = head else {
        return None;
    };
    if within_run_order() != WithinRunOrder::LongestBackfill || w.machine.mem_pressure {
        return None;
    }
    let t = &w.tasks[&tid];
    let inp = task_decide_input(w, t, PolicyBounds::EasyOrGroup, room, 0, None);
    let (lo, _, _) = pool::easy_widths(&inp);
    let (min_g, min_cmem_host) = pool::easy_grant_at(&inp, lo);
    let min_mc = pool::charge_mc(lo, t.want.hist_peak_mc, w.config.charge_rule);
    let free_mc = u64::try_from(room.free_mc).unwrap_or(0);
    Some((
        free_mc.saturating_sub(min_mc),
        room.free_mem
            .saturating_sub(min_g.mem.saturating_add(min_cmem_host)),
    ))
}

/// Admits same-run `tid` now if it fits inside `spare`, so the head still finds its minimum free
/// when whatever it waits on clears. Returns whether it was admitted.
#[cfg(test)]
fn backfill_now_within(
    w: &WorldState,
    tid: TaskId,
    head: QueueId,
    spare: &mut (u64, usize),
    room: &mut SimRoom,
    plan: &mut SchedulePlan,
) -> bool {
    let t = &w.tasks[&tid];
    if !container_vm_ready(w, t) || spare.0 == 0 {
        return false;
    }
    let inp = task_decide_input(
        w,
        t,
        PolicyBounds::EasyOrGroup,
        *room,
        0,
        Some((spare.0, spare.1, None)),
    );
    let Some(out) = pool::decide_mc(&inp) else {
        return false;
    };
    if out.charge_mc > spare.0 || out.host_mem_mb() > spare.1 || out.cmem_vm_mb > 0 {
        return false;
    }
    spare.0 -= out.charge_mc;
    spare.1 -= out.host_mem_mb();
    let ctx = build_grant_ctx(
        w,
        t,
        &out,
        GrantMeta {
            decision: inp,
            backfill_kind: Some(BackfillKind::Spare),
            head_reserved_mono_ms: None,
        },
    );
    room.admit_task(w, out.charge_mc, out.host_mem_mb(), out.cmem_vm_mb);
    plan.task_admits.push(PlannedTaskAdmit {
        task: tid,
        grant: out.grant,
        cmem_host_mb: out.cmem_host_mb,
        cmem_vm_mb: out.cmem_vm_mb,
        charge_mc: out.charge_mc,
        ctx,
        ahead_of: Some(head),
        past_head: Some(head),
        alone: None,
        asked_client_mb: None,
    });
    true
}

// Order-replay study: walks that held the whole tail behind a head with no reservation.
#[cfg(test)]
thread_local! {
    pub(crate) static NO_RESERVATION_HOLDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}
