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
            user: None,
            want: WantFrame {
                want: crate::pool::Want {
                    cpu_min: 1,
                    cpu_max: 1,
                    mem_per_worker: 0,
                    mem_fixed: 0,
                    mem_cap: None,
                },
                class: PriorityClass::Gate,
                est_ms: 0,
                group: "g".into(),
                task: "t".into(),
                run: String::new(),
                thread: None,
                task_id: None,
                tags: Default::default(),
                repo: None,
                pid: None,
                enforce: None,
                hist_mb: None,
                hist_cores: None,
                hist_cap: None,
                hist_peak_mc: None,
                model: vec![],
                wait_updates: false,
                container_mem_mb: 0,
                container_mem_per_worker_mb: 0,
                unmeasured: false,
                share: None,
                docker_declared: None,
                unscoped: false,
                arrived_ms: None,
            },
            arrival_mono_ms: 0,
            arrival_wall_ms: 1_000,
            grant: Some(Grant { cpus: 1, mem: 0 }),
            cmem_host_mb: 0,
            cmem_vm_mb: 0,
            alone_kind: None,
            charge_mc: 1_000,
            start_mono_ms: Some(0),
            grant_ctx: None,
            pgid: None,
            leader_start_time: None,
            done: true,
            cancelled: false,
            stopped_sig: None,
            exit_rc: None,
            peak_mb: None,
            oom: false,
            final_cpu_ms: Some(750),
            final_cpu_credited: false,
            last_sampled_cpu_ms: 400,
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
            wait: WaitSplitMs::default(),
            last_blocked: None,
            past_head: None,
            legacy_children: BTreeMap::new(),
            local_queue: VecDeque::new(),
            kill_cgroup: None,
            orig_arrival_ms: None,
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
            slice_nonreclaimable_kb: None,
            overlaps_surviving_root: false,
        }],
        mem_avail_mb: 16_000,
        mem_ceiling_mb: None,
        container_vm_mem_mb: None,
        daemon_mem_mb: None,
        daemon_anon_mb: None,
        swap_used_bytes: None,
        swap_in_bytes_per_sec: None,
        swap_out_bytes_per_sec: None,
        mem_pressure: false,
        pressure_label: "normal".into(),
        load1: 0.0,
        psi_cpu_pct: None,
        run_liveness: vec![],
        slice_mem_supported: false,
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
            user: None,
            pgid: Some(1),
            leader_start_time: Some(10),
            phase: LeasePhase::Active,
            owner: None,
            implicit: ImplicitSlot::SelfHeld,
            issued_explicit: 0,
            lent_bytes: BTreeMap::new(),
            lent_implicit_from_explicit: BTreeSet::new(),
            local_queue: VecDeque::new(),
            root_charge_mc: 1_000,
            done: false,
            cancelled: false,
            eof: false,
            grant_sent: true,
            taker_armed: None,
            mem_fixed_mb: 0,
            mem_per_worker_mb: 0,
            task: String::new(),
        },
    );
    // PID 1 with matching start_time is found!
    assert_eq!(
        w.resolve_owner(None, &[pid1], None),
        Some(OwnerId::Lease(lid))
    );
    // Recycled PID 1 with different start_time is NOT matched!
    assert_eq!(
        w.resolve_owner(
            None,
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
    assert_eq!(w.resolve_owner(None, &[pid1], None), None);
}
