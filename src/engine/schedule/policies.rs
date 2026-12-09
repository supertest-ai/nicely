//! Queue admission rules for FIFO and EASY/group scheduling.
use super::*;

pub(super) fn plan_fifo_walk(
    w: &WorldState,
    queue: &[QueueId],
    targets: &BTreeMap<LeaseId, usize>,
    room: &mut SimRoom,
    plan: &mut SchedulePlan,
    grow_cap_mc: &mut Option<u64>,
) {
    let container_budget = w.container_budget_mb();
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
                        let machine_clear = w.nothing_running()
                            && plan.task_admits.is_empty()
                            && plan.lease_admits.is_empty();
                        if machine_clear
                            && alone_host_ready_now(w, lb)
                            && plan_admit_alone(w, t, PolicyBounds::Fifo, lb, kind, room, plan)
                        {
                            let alone_end =
                                expected_ms(t, lb.cpus).map(|d| w.now_mono_ms.saturating_add(d));
                            block_remaining_behind_alone(
                                w,
                                &queue[idx + 1..],
                                PolicyBounds::Fifo,
                                Some(kind),
                                alone_end,
                                *room,
                                plan,
                            );
                            *grow_cap_mc = Some(0);
                            return;
                        }
                        plan.blocked
                            .insert(tid, oversize_blocked_reason(w, t, lb, kind, *room));
                        continue;
                    }
                }
                let inp = task_decide_input(
                    w,
                    t,
                    PolicyBounds::Fifo,
                    room.free_mc,
                    room.free_mem,
                    behind,
                    None,
                );
                let cmem_vm = w.cmem_vm_for(t);
                let cmem_ok = container_vm_ready(w, t)
                    && container_mem_fits(container_budget, room.reserved_cmem, cmem_vm);
                if cmem_ok && let Some(out) = pool::decide_mc(&inp) {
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
                    room.free_mem = room.free_mem.saturating_sub(out.host_mem_mb());
                    room.reserved_cmem = room.reserved_cmem.saturating_add(cmem_vm);
                    plan.task_admits.push(PlannedTaskAdmit {
                        task: tid,
                        grant: out.grant,
                        cmem_host_mb: out.cmem_host_mb,
                        cmem_vm_mb: cmem_vm,
                        charge_mc: out.charge_mc,
                        ctx,
                        ahead_of: None,
                        past_head: None,
                        alone: None,
                        asked_client_mb: None,
                    });
                } else {
                    let (need_cpus, need_host_mem) = pool::fifo_clamped(&inp).map_or(
                        (
                            t.want.want.cpu_min,
                            t.want
                                .want
                                .mem_fixed
                                .saturating_add(
                                    t.want
                                        .want
                                        .cpu_min
                                        .saturating_mul(t.want.want.mem_per_worker),
                                )
                                .saturating_add(inp.cmem_host_mb),
                        ),
                        |(g, cmem_host, _, _)| (g.cpus, g.mem.saturating_add(cmem_host)),
                    );
                    if !helpable[idx] {
                        let reason = unhelpable_shortfall_for_task(
                            w,
                            t,
                            need_cpus,
                            need_host_mem,
                            room.free_mc,
                            room.free_mem,
                            room.reserved_cmem,
                        );
                        plan.blocked.insert(tid, reason);
                        continue;
                    }
                    let reason = shortfall_for_task(
                        w,
                        t,
                        need_cpus,
                        need_host_mem,
                        room.free_mc,
                        room.free_mem,
                        room.reserved_cmem,
                    )
                    .unwrap_or((BlockReason::Cpu, "its minimum doesn't fit".into()));
                    plan.blocked.insert(tid, reason);
                    plan.head = Some(HeadView {
                        id: q,
                        reservation_mono_ms: None,
                        need_cpus,
                        need_mem: need_host_mem,
                    });
                    for &later in &queue[idx + 1..] {
                        if let QueueId::Task(ltid) = later {
                            let lt = &w.tasks[&ltid];
                            if container_vm_ready(w, lt) {
                                let llb = lowest_booking(w, lt, PolicyBounds::Fifo);
                                if let Some(kind) = llb.oversize {
                                    plan.blocked.insert(
                                        ltid,
                                        oversize_blocked_reason(w, lt, llb, kind, *room),
                                    );
                                    continue;
                                }
                            }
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
                    for &later in &queue[idx + 1..] {
                        if let QueueId::Task(ltid) = later {
                            let lt = &w.tasks[&ltid];
                            if container_vm_ready(w, lt) {
                                let llb = lowest_booking(w, lt, PolicyBounds::Fifo);
                                if let Some(kind) = llb.oversize {
                                    plan.blocked.insert(
                                        ltid,
                                        oversize_blocked_reason(w, lt, llb, kind, *room),
                                    );
                                    continue;
                                }
                            }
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
                    let machine_clear = w.nothing_running()
                        && plan.task_admits.is_empty()
                        && plan.lease_admits.is_empty();
                    if machine_clear
                        && alone_host_ready_now(w, lb)
                        && plan_admit_alone(w, t, PolicyBounds::EasyOrGroup, lb, kind, room, plan)
                    {
                        let alone_end = expected_ms(t, lb.cpus).map(|d| now.saturating_add(d));
                        block_remaining_behind_alone(
                            w,
                            tail,
                            PolicyBounds::EasyOrGroup,
                            Some(kind),
                            alone_end,
                            *room,
                            plan,
                        );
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

        // Build dual timelines (`honoured` vs `real`), ported verbatim from v0.5.0 in millicores!
        let build_timeline = |honour: bool| {
            let mut ends: Vec<(u8, Option<u64>, u64, u64, usize, usize)> = running_ends_base
                .iter()
                .map(|r| {
                    let eff_order = if honour && r.past_head == Some(head) {
                        3
                    } else {
                        r.order
                    };
                    (
                        eff_order,
                        r.end_mono_ms,
                        r.id,
                        r.charge_mc,
                        r.mem_mb,
                        r.cmem_mb,
                    )
                })
                .collect();
            ends.sort_by_key(|&(order, end, id, _, _, _)| (order, end, id));
            let mut points: Vec<(Option<u64>, i64, usize, usize)> = vec![(
                Some(now),
                room.free_mc + head_credit_mc,
                room.free_mem,
                room.reserved_cmem,
            )];
            for (_, end, _, mc, mem, cmem) in ends {
                let end = end.filter(|&e| e > now);
                let n = points.len();
                let (at, cur_mc, cur_mem, cur_cmem) = points.last_mut().unwrap();
                if n > 1 && end.is_some() && *at == end {
                    *cur_mc += mc as i64;
                    *cur_mem += mem;
                    *cur_cmem = cur_cmem.saturating_sub(cmem);
                } else {
                    let next_mc = *cur_mc + mc as i64;
                    let next_mem = *cur_mem + mem;
                    let next_cmem = cur_cmem.saturating_sub(cmem);
                    points.push((end, next_mc, next_mem, next_cmem));
                }
            }

            let pick = points
                .iter()
                .enumerate()
                .find_map(|(k, &(_, pt_mc, pt_mem, pt_cmem))| {
                    let free_without_credit = pt_mc - head_credit_mc;
                    match head {
                        QueueId::Task(tid) => {
                            let t = &w.tasks[&tid];
                            if !container_vm_ready(w, t) {
                                return None;
                            }
                            let head_cmem_vm = w.cmem_vm_for(t);
                            if !container_mem_fits(container_budget, pt_cmem, head_cmem_vm) {
                                return None;
                            }
                            let inp = task_decide_input(
                                w,
                                t,
                                PolicyBounds::EasyOrGroup,
                                free_without_credit,
                                pt_mem,
                                0,
                                None,
                            );
                            pool::decide_mc(&inp).map(|out| {
                                (
                                    k,
                                    out.grant.cpus,
                                    out.host_mem_mb(),
                                    out.charge_mc,
                                    Some((inp, out, head_cmem_vm)),
                                )
                            })
                        }
                        QueueId::Lease(lid) => {
                            let l = &w.leases[&lid];
                            let avail_tokens = (pt_mc.max(0) / 1000) as usize;
                            if avail_tokens >= 1 {
                                let target = targets.get(&lid).copied().unwrap_or(1).max(1);
                                let give = l.want.min(target).min(avail_tokens).max(1);
                                Some((k, give, 0, (give as u64) * 1000, None))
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

        let (Some((k, need_cpus, need_host_mem, need_mc, need_out)), Some(_)) =
            (&shown.1, &other.1)
        else {
            if !can_head_be_helped(w, head, PolicyBounds::EasyOrGroup) {
                // Waiting for running nicely work to end cannot make the head fit (e.g. outside
                // memory usage keeps `mem_avail + releasable < need`). Leave the head queued at
                // the front without blocking tasks behind it or Grow.
                if let QueueId::Task(tid) = head {
                    let t = &w.tasks[&tid];
                    let inp = task_decide_input(
                        w,
                        t,
                        PolicyBounds::EasyOrGroup,
                        room.free_mc,
                        room.free_mem,
                        0,
                        None,
                    );
                    let (lo, _, _) = pool::easy_widths(&inp);
                    let (min_g, min_cmem_host) = pool::easy_grant_at(&inp, lo);
                    let min_host_mem = min_g.mem.saturating_add(min_cmem_host);
                    let reason = unhelpable_shortfall_for_task(
                        w,
                        t,
                        min_g.cpus,
                        min_host_mem,
                        room.free_mc,
                        room.free_mem,
                        room.reserved_cmem,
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
                    let inp = task_decide_input(
                        w,
                        t,
                        PolicyBounds::EasyOrGroup,
                        room.free_mc,
                        room.free_mem,
                        0,
                        None,
                    );
                    let (lo, _, _) = pool::easy_widths(&inp);
                    let (min_g, min_cmem_host) = pool::easy_grant_at(&inp, lo);
                    let min_host_mem = min_g.mem.saturating_add(min_cmem_host);
                    let reason = shortfall_for_task(
                        w,
                        t,
                        min_g.cpus,
                        min_host_mem,
                        room.free_mc,
                        room.free_mem,
                        room.reserved_cmem,
                    )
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
            for &later in tail {
                if let QueueId::Task(ltid) = later {
                    let lt = &w.tasks[&ltid];
                    if container_vm_ready(w, lt) {
                        let llb = lowest_booking(w, lt, PolicyBounds::EasyOrGroup);
                        if let Some(kind) = llb.oversize {
                            plan.blocked
                                .insert(ltid, oversize_blocked_reason(w, lt, llb, kind, *room));
                            continue;
                        }
                    }
                    let inp = task_decide_input(
                        w,
                        lt,
                        PolicyBounds::EasyOrGroup,
                        room.free_mc,
                        room.free_mem,
                        0,
                        None,
                    );
                    let (lo, _, _) = pool::easy_widths(&inp);
                    let (min_g, min_cmem_host) = pool::easy_grant_at(&inp, lo);
                    let min_host_mem = min_g.mem.saturating_add(min_cmem_host);
                    let b = match shortfall_for_task(
                        w,
                        lt,
                        min_g.cpus,
                        min_host_mem,
                        room.free_mc,
                        room.free_mem,
                        room.reserved_cmem,
                    ) {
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
                    let (inp, out, cmem_vm) = need_out.unwrap();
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
                    room.free_mem = room.free_mem.saturating_sub(out.host_mem_mb());
                    room.reserved_cmem = room.reserved_cmem.saturating_add(cmem_vm);
                    let end = expected_ms(t, out.grant.cpus).map(|d| now.saturating_add(d));
                    let order = if end.is_some() { 1 } else { 2 };
                    running_ends_base.push(RunningEnd {
                        order,
                        past_head: None,
                        end_mono_ms: end,
                        id: tid.0,
                        charge_mc: out.charge_mc,
                        mem_mb: out.host_mem_mb(),
                        cmem_mb: cmem_vm,
                    });
                    plan.task_admits.push(PlannedTaskAdmit {
                        task: tid,
                        grant: out.grant,
                        cmem_host_mb: out.cmem_host_mb,
                        cmem_vm_mb: cmem_vm,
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

        // Head waits with a reservation at `shown.0[*k].0`.
        let (head_min_mc, head_min_mem, head_min_cpus, head_cmem_vm) = match head {
            QueueId::Task(tid) => {
                let t = &w.tasks[&tid];
                let inp = task_decide_input(
                    w,
                    t,
                    PolicyBounds::EasyOrGroup,
                    room.free_mc,
                    room.free_mem,
                    0,
                    None,
                );
                let (lo, _, _) = pool::easy_widths(&inp);
                let (min_g, min_cmem_host) = pool::easy_grant_at(&inp, lo);
                let min_host_mem = min_g.mem.saturating_add(min_cmem_host);
                let min_mc = pool::charge_mc(lo, t.want.hist_peak_mc, w.config.charge_rule);
                let reason = shortfall_for_task(
                    w,
                    t,
                    min_g.cpus,
                    min_host_mem,
                    room.free_mc,
                    room.free_mem,
                    room.reserved_cmem,
                )
                .unwrap_or((BlockReason::Cpu, "its minimum doesn't fit".into()));
                plan.blocked.insert(tid, reason);
                (min_mc, min_host_mem, min_g.cpus, w.cmem_vm_for(t))
            }
            QueueId::Lease(_) => (1000, 0, 1, 0),
        };
        let res_mono = shown.0[*k].0;
        plan.head = Some(HeadView {
            id: head,
            reservation_mono_ms: res_mono,
            need_cpus: (*need_cpus).max(head_min_cpus),
            need_mem: (*need_host_mem).max(head_min_mem),
        });

        let mut guards: Vec<Guard> = [shown, other]
            .into_iter()
            .map(|(points, pick, _)| {
                let (pk, _pcpus, pg_host_mem, pmc, _) = pick.unwrap();
                let (shadow, pt_mc, pt_mem, pt_cmem) = points[pk];
                let pt_mc = pt_mc.max(0) as u64;
                let spare_cmem = match container_budget {
                    None => usize::MAX,
                    Some(_) if head_cmem_vm == 0 => usize::MAX,
                    Some(b) if head_cmem_vm > b => 0,
                    Some(b) => b.saturating_sub(pt_cmem).saturating_sub(head_cmem_vm),
                };
                Guard {
                    shadow_mono_ms: shadow,
                    spare_mc: pt_mc.saturating_sub(head_min_mc),
                    spare_mem: pt_mem.saturating_sub(head_min_mem),
                    unused_mc: pt_mc.saturating_sub(pmc),
                    unused_mem: pt_mem.saturating_sub(pg_host_mem),
                    spare_cmem,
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
                    if container_vm_ready(w, t) {
                        let llb = lowest_booking(w, t, PolicyBounds::EasyOrGroup);
                        if let Some(kind) = llb.oversize {
                            plan.blocked
                                .insert(tid, oversize_blocked_reason(w, t, llb, kind, *room));
                            continue;
                        }
                    }
                    let cand_cmem_vm = w.cmem_vm_for(t);
                    let inp_wide = task_decide_input(
                        w,
                        t,
                        PolicyBounds::EasyOrGroup,
                        room.free_mc,
                        room.free_mem,
                        0,
                        None,
                    );
                    let cmem_now_ok = container_vm_ready(w, t)
                        && container_mem_fits(container_budget, room.reserved_cmem, cand_cmem_vm);
                    let widest = if cmem_now_ok {
                        pool::decide_mc(&inp_wide)
                    } else {
                        None
                    };
                    let Some(widest) = widest else {
                        let (lo, _, _) = pool::easy_widths(&inp_wide);
                        let (min_g, min_cmem_host) = pool::easy_grant_at(&inp_wide, lo);
                        let min_host_mem = min_g.mem.saturating_add(min_cmem_host);
                        let b = match shortfall_for_task(
                            w,
                            t,
                            min_g.cpus,
                            min_host_mem,
                            room.free_mc,
                            room.free_mem,
                            room.reserved_cmem,
                        ) {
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
                        let cmem_ok = cand_cmem_vm == 0 || cand_cmem_vm <= gd.spare_cmem;
                        on_time(gd, out.grant.cpus)
                            || (out.charge_mc <= cap_mc && out.host_mem_mb() <= cap_mem && cmem_ok)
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
                            room.free_mc,
                            room.free_mem,
                            0,
                            Some((lim_mc, lim_mem)),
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
                        let mut deciding_shadow = res_mono;
                        for gd in guards.iter_mut() {
                            if !on_time(gd, out.grant.cpus) {
                                gd.spare_mc = gd.spare_mc.saturating_sub(out.charge_mc);
                                gd.spare_mem = gd.spare_mem.saturating_sub(out.host_mem_mb());
                                gd.unused_mc = gd.unused_mc.saturating_sub(out.charge_mc);
                                gd.unused_mem = gd.unused_mem.saturating_sub(out.host_mem_mb());
                                gd.spare_cmem = gd.spare_cmem.saturating_sub(cand_cmem_vm);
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
                        room.free_mc -= out.charge_mc as i64;
                        room.free_mem = room.free_mem.saturating_sub(out.host_mem_mb());
                        room.reserved_cmem = room.reserved_cmem.saturating_add(cand_cmem_vm);
                        plan.task_admits.push(PlannedTaskAdmit {
                            task: tid,
                            grant: out.grant,
                            cmem_host_mb: out.cmem_host_mb,
                            cmem_vm_mb: cand_cmem_vm,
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
                        let (cap_mc, cap_mem) = cap_of(gd);
                        let cap_cpus = cap_mc / 1000;
                        let cmem_blocked = cand_cmem_vm > 0 && cand_cmem_vm > gd.spare_cmem;
                        let spare_msg = if cmem_blocked {
                            format!(
                                "and needs {cand_cmem_vm} MB container mem, more than the {} MB the head leaves",
                                gd.spare_cmem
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
