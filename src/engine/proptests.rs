//! Property-based safety invariants (`proptest`) and bounded deterministic progress scenarios
//! (ADR 0001 §9).
use std::collections::BTreeMap;

use proptest::prelude::*;

use crate::engine::effect::{Effect, EventRecord};
use crate::engine::types::{
    ConnId, EngineConfig, LeaseId, OpId, OwnerId, PriorityClass, ProcKey, QueueId, SchedMode,
    ServerStartHeader, TRACE_SCHEMA_VERSION, TaskId,
};
use crate::engine::wire::{
    ClientFrame, MachineSample, ReqObservation, ServerFrame, WantFrame, WireKind, WirePacket,
};
use crate::engine::world::{ImplicitSlot, LeasePhase, PendingOp, TokenSource};
use crate::engine::{EngineState, replay, step};
use crate::pool::{self, ChargeRule, DecideInput, Want};

/// Asserts every step-level safety invariant from ADR 0001 §9 on `state`.
pub fn assert_safety_invariants(
    state: &EngineState,
    grants_seen: &mut BTreeMap<ConnId, usize>,
    effects: &[Effect],
) {
    let w = &state.world;

    // 1. Conservation: total root charge <= pool_mc + reserve_mc + debt_mc, and memory <= budget.
    let total_mc = w.total_root_charge_mc();
    let max_allowed_mc = (w.pool_mc().max(0) as u64)
        .saturating_add(w.reserve_mc().max(0) as u64)
        .saturating_add(w.debt_mc);
    assert!(
        total_mc <= max_allowed_mc,
        "conservation violated: total_root_charge_mc={total_mc} > pool+reserve+debt={max_allowed_mc} (pool={}, reserve={}, debt={})",
        w.pool_cpus,
        w.config.reserve,
        w.debt_mc
    );
    let mem_budget = w.host_mem_budget_mb();
    let allowed_mem = mem_budget.saturating_add(w.host_mem_debt_mb);
    assert!(
        w.reserved_mem_mb() <= allowed_mem,
        "memory conservation violated: reserved={} > budget={} (+ debt={})",
        w.reserved_mem_mb(),
        mem_budget,
        w.host_mem_debt_mb
    );
    if let Err(err) = w.check_invariants() {
        panic!("world invariant violated: {err}");
    }
    assert!(
        w.container_vm_probed || w.machine.container_vm_mem_mb.is_none(),
        "container VM memory set before initial probe completed: {:?}",
        w.machine.container_vm_mem_mb
    );
    if let Some(container_budget) = w.container_budget_mb() {
        let container_reserved = w.reserved_container_mem_mb();
        let ccount = w.granted_container_mem_count();
        let allowed = container_budget.saturating_add(w.container_mem_debt_mb);
        assert!(
            container_reserved <= allowed || ccount <= 1,
            "container memory conservation violated: reserved={container_reserved} > budget={container_budget} (+ debt={}) with {ccount} cmem tasks",
            w.container_mem_debt_mb
        );
    }
    for (&tid, t) in &w.tasks {
        if t.grant.is_none() {
            assert!(
                t.cmem_host_mb == 0 && t.cmem_vm_mb == 0,
                "ungranted task {tid:?} holds container memory (host={}, vm={})",
                t.cmem_host_mb,
                t.cmem_vm_mb
            );
        } else {
            assert!(
                t.cmem_host_mb == 0 || t.cmem_vm_mb == 0,
                "task {tid:?} double-booked container memory on host ({}) and VM ({})",
                t.cmem_host_mb,
                t.cmem_vm_mb
            );
            assert!(
                t.cmem_host_mb <= t.want.container_mem_mb,
                "task {tid:?} host container booking {} exceeds declared {}",
                t.cmem_host_mb,
                t.want.container_mem_mb
            );
            assert!(
                t.cmem_vm_mb == 0 || t.cmem_vm_mb == t.want.container_mem_mb,
                "task {tid:?} VM container booking {} disagrees with declared {}",
                t.cmem_vm_mb,
                t.want.container_mem_mb
            );
        }
    }

    // 2. Ownership tree integrity: no stranded children, no double-lent implicit slots, no retired
    //    backing entries.
    for (&lid, l) in &w.leases {
        if let Some(OwnerId::Lease(plid)) = l.owner
            && !l.is_closing()
        {
            let parent = w.leases.get(&plid).unwrap_or_else(|| {
                panic!(
                    "stranded active/waiting child lease {lid:?} points at missing parent {plid:?}"
                )
            });
            assert!(
                !parent.is_closing(),
                "stranded child lease {lid:?} points at closing parent {plid:?}"
            );
        }
        if let Some(OwnerId::Task(ptid)) = l.owner
            && !l.is_closing()
        {
            assert!(
                w.tasks.contains_key(&ptid),
                "stranded child lease {lid:?} points at missing task {ptid:?}"
            );
        }
        if let ImplicitSlot::LentTo(child) = l.implicit {
            assert!(
                !l.is_closing(),
                "closing lease {lid:?} still holds ImplicitSlot::LentTo({child:?})"
            );
            let cl = w.leases.get(&child).unwrap_or_else(|| {
                panic!("lease {lid:?} lends implicit slot to missing child {child:?}")
            });
            assert!(
                cl.owner == Some(OwnerId::Lease(lid))
                    && (!cl.is_closing()
                        || matches!(&cl.phase, LeasePhase::Closing(c) if c.holds_own_implicit)),
                "lease {lid:?} lends its implicit slot without a live or settling child {child:?}"
            );
            assert!(
                !l.lent_implicit_from_explicit.contains(&child),
                "child {child:?} holds both implicit slot AND lent_implicit_from_explicit on {lid:?}"
            );
        }
        for &ch in &l.lent_implicit_from_explicit {
            let cl = w.leases.get(&ch).unwrap_or_else(|| {
                panic!("lease {lid:?} has missing child {ch:?} in lent_implicit_from_explicit")
            });
            assert!(
                cl.owner == Some(OwnerId::Lease(lid))
                    && (!cl.is_closing()
                        || matches!(&cl.phase, LeasePhase::Closing(c) if c.holds_own_implicit)),
                "lease {lid:?} lends an explicit token without a live or settling child {ch:?}"
            );
        }
        for (&ch, &bytes) in &l.lent_bytes {
            assert!(
                bytes > 0,
                "zero-byte lent_bytes entry for {ch:?} on {lid:?}"
            );
            let cl = w
                .leases
                .get(&ch)
                .unwrap_or_else(|| panic!("lease {lid:?} has missing child {ch:?} in lent_bytes"));
            assert!(
                !cl.is_closing(),
                "lease {lid:?} has closing child {ch:?} in lent_bytes"
            );
        }
        if let LeasePhase::Closing(cs) = &l.phase {
            assert!(
                !cs.is_settled(),
                "closing lease {lid:?} is fully settled yet was not finalized/removed"
            );
        }
    }

    // 3. PendingOp accounting targets must never point at retired/missing lease owners.
    for (&op, pending) in &w.pending_ops {
        if let PendingOp::PutTokens {
            source: TokenSource::BorrowedFrom(OwnerId::Lease(plid)),
            target,
            ..
        } = pending
            && w.leases.get(target).is_some_and(|t| !t.is_closing())
        {
            assert!(
                w.leases.get(plid).is_some_and(|p| !p.is_closing()),
                "active PendingPut {op:?} for {target:?} references missing/closing parent {plid:?}"
            );
        }
    }

    // 4. At-most-once terminal admission/refusal reply per connection across the whole trace.
    for ef in effects {
        if let Effect::Send {
            conn,
            frame:
                ServerFrame::GrantTask { .. }
                | ServerFrame::GrantLease { .. }
                | ServerFrame::RefuseUnavailable { .. },
        } = ef
        {
            let count = grants_seen.entry(*conn).or_default();
            *count += 1;
            assert!(
                *count <= 1,
                "connection {conn:?} received more than one GRANT/REFUSE ({count})"
            );
        }
    }
}

#[derive(Clone, Debug)]
enum Action {
    OpenTask {
        min: usize,
        max: usize,
        mem_per: usize,
        mem_fixed: usize,
        cmem: usize,
        class: PriorityClass,
        peak_mc: Option<u64>,
    },
    OpenLease {
        want: usize,
        class: PriorityClass,
        nest_under_idx: Option<usize>,
        /// The `nicely run --mem-per-worker` value in MB. The generated lease's `--mem` is half
        /// this value.
        mem_pw: usize,
    },
    SendDone {
        conn_idx: usize,
    },
    CloseConn {
        conn_idx: usize,
    },
    SettlePendingOp {
        op_idx: usize,
        partial: bool,
        fail: bool,
        mem_avail_mb: usize,
        sample_vm_mb: Option<usize>,
    },
    Tick {
        busy_mc: u64,
        mem_pressure: bool,
        mem_avail_mb: usize,
        sample_vm_mb: Option<usize>,
    },
    BogusOpResult,
}

fn mem_avail_strategy() -> impl Strategy<Value = usize> {
    prop_oneof![Just(500usize), Just(2_500), Just(4_500), Just(6_000)]
}

fn vm_mb_strategy() -> impl Strategy<Value = Option<usize>> {
    prop_oneof![Just(None), Just(Some(2_000usize)), Just(Some(4_000usize))]
}

fn class_strategy() -> impl Strategy<Value = PriorityClass> {
    prop_oneof![
        Just(PriorityClass::Interactive),
        Just(PriorityClass::Gate),
        Just(PriorityClass::Background),
    ]
}

fn action_strategy() -> impl Strategy<Value = Action> {
    prop_oneof![
        4 => (
            1usize..=4,
            1usize..=4,
            0usize..=2,
            prop_oneof![
                Just(0usize),
                Just(1_000),
                Just(3_500),
                Just(5_500),
                Just(7_500),
                Just(9_500),
            ],
            prop_oneof![Just(0usize), Just(500), Just(1_500), Just(3_500), Just(4_500)],
            class_strategy(),
            prop::option::of(50u64..=1500),
        )
            .prop_map(|(a, b, m, mem_fixed, cmem, class, peak_mc)| Action::OpenTask {
                min: a.min(b),
                max: a.max(b),
                mem_per: m * 500,
                mem_fixed,
                cmem,
                class,
                peak_mc,
            }),
        4 => (1usize..=4, class_strategy(), prop::option::of(0usize..8), prop::sample::select(vec![0usize, 0, 700, 2500]))
            .prop_map(|(want, class, nest_under_idx, mem_pw)| Action::OpenLease { want, class, nest_under_idx, mem_pw }),
        2 => (0usize..12).prop_map(|conn_idx| Action::SendDone { conn_idx }),
        3 => (0usize..12).prop_map(|conn_idx| Action::CloseConn { conn_idx }),
        6 => (0usize..8, any::<bool>(), prop::bool::weighted(0.15), mem_avail_strategy(), vm_mb_strategy())
            .prop_map(|(op_idx, partial, fail, mem_avail_mb, sample_vm_mb)| Action::SettlePendingOp {
                op_idx,
                partial,
                fail,
                mem_avail_mb,
                sample_vm_mb,
            }),
        2 => (0u64..=8_000, prop::bool::weighted(0.1), mem_avail_strategy(), vm_mb_strategy())
            .prop_map(|(busy_mc, mem_pressure, mem_avail_mb, sample_vm_mb)| Action::Tick {
                busy_mc,
                mem_pressure,
                mem_avail_mb,
                sample_vm_mb,
            }),
        1 => Just(Action::BogusOpResult),
    ]
}

/// 64 cases a run, or `PROPTEST_CASES` (CI sets 200).
fn cases() -> ProptestConfig {
    let n = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok());
    ProptestConfig::with_cases(n.unwrap_or(64))
}

proptest! {
    #![proptest_config(cases())]

    #[test]
    fn random_traces_preserve_all_safety_invariants_and_exact_replay(
        sched_idx in 0usize..3,
        pool in 1usize..=6,
        reserve in 0usize..=2,
        fractional in any::<bool>(),
        lazy_probe in any::<bool>(),
        container_vm_mb in vm_mb_strategy(),
        alone_grace_s in prop_oneof![Just(0u64), Just(2u64), Just(600u64)],
        mem_ceiling_mb in prop_oneof![Just(None), Just(Some(8_000usize))],
        actions in prop::collection::vec(action_strategy(), 10..60),
    ) {
        let sched = [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group][sched_idx];
        let phys_mb = 8_000usize;
        let init_budget = crate::engine::types::default_mem_budget_mb(phys_mb, mem_ceiling_mb, None);
        let mut cfg = EngineConfig::new(pool, init_budget);
        cfg.sched = sched;
        cfg.reserve = reserve;
        cfg.charge_rule = if fractional { ChargeRule::V1Peak } else { ChargeRule::V0Whole };
        cfg.mem_ceiling_mb = mem_ceiling_mb;
        cfg.alone_grace_s = alone_grace_s;
        cfg.container_vm_probe_enabled = lazy_probe;
        cfg.container_vm_mem_mb = if lazy_probe { None } else { container_vm_mb };
        cfg.idle_exit_s = 0; // disable idle exit during fuzzing
        let start_wall = 1_700_000_000_000u64;
        let header = ServerStartHeader {
            trace_schema_version: TRACE_SCHEMA_VERSION,
            scheduler_version: cfg.version.clone(),
            charge_rule: cfg.charge_rule,
            start_wall_ms: start_wall,
            config: cfg,
        };

        let mut state = EngineState::from_header(&header);
        let mut grants_seen: BTreeMap<ConnId, usize> = BTreeMap::new();
        let mut live_conns: Vec<ConnId> = Vec::new();
        let mut peer_keys: BTreeMap<ConnId, ProcKey> = BTreeMap::new();
        let mut next_conn = 1u64;
        let mut seq = 0u64;
        let mut mono_ms = 0u64;
        let mut recorded_packets: Vec<WirePacket> = Vec::new();
        let mut live_outputs: Vec<Vec<Effect>> = Vec::new();

        let mut push_step = |state: &mut EngineState, kind: WireKind, dt: u64| {
            seq += 1;
            mono_ms += dt;
            let pkt = WirePacket {
                seq,
                batch_id: seq,
                mono_ms,
                wall_ms: start_wall + mono_ms,
                kind,
            };
            let eff = step(state, &pkt);
            assert_safety_invariants(state, &mut grants_seen, &eff);
            recorded_packets.push(pkt);
            live_outputs.push(eff);
        };

        for act in actions {
            match act {
                Action::OpenTask { min, max, mem_per, mem_fixed, cmem, class, peak_mc } => {
                    let conn = ConnId(next_conn);
                    next_conn += 1;
                    let pk = ProcKey { pid: conn.0 as i32 + 100, start_time: conn.0 * 17 };
                    live_conns.push(conn);
                    peer_keys.insert(conn, pk);
                    push_step(&mut state, WireKind::ConnOpened { conn, peer: Some(pk), user: None }, 5);
                    push_step(&mut state, WireKind::Frame {
                        conn,
                        frame: ClientFrame::Want(Box::new(WantFrame {
                            want: Want { cpu_min: min, cpu_max: max, mem_per_worker: mem_per, mem_fixed, mem_cap: None },
                            class,
                            est_ms: 5_000,
                            group: format!("g{}", conn.0 % 3),
                            task: format!("t{}", conn.0),
                            run: "r".into(),
                            thread: None,
                            task_id: None,
                            tags: Default::default(),
                            repo: None,
                            pid: Some(pk.pid),
                            enforce: None,
                            hist_mb: None,
                            hist_cores: None,
                            hist_cap: None,
                            hist_peak_mc: peak_mc,
                            model: vec![],
                            wait_updates: false,
                            container_mem_mb: cmem,
                            container_mem_per_worker_mb: 0,
                            unmeasured: false,
                            share: None,
                            docker_declared: None,
                            unscoped: false,
                            arrived_ms: None,
                        })),
                    }, 5);
                }
                Action::OpenLease { want, class, nest_under_idx, mem_pw } => {
                    let conn = ConnId(next_conn);
                    next_conn += 1;
                    let pk = ProcKey { pid: conn.0 as i32 + 100, start_time: conn.0 * 17 };
                    let mut ancestors = Vec::new();
                    if let Some(idx) = nest_under_idx
                        && !live_conns.is_empty()
                    {
                        let parent_conn = live_conns[idx % live_conns.len()];
                        if let Some(&ppk) = peer_keys.get(&parent_conn) {
                            ancestors.push(ppk);
                        }
                    }
                    live_conns.push(conn);
                    peer_keys.insert(conn, pk);
                    push_step(&mut state, WireKind::ConnOpened { conn, peer: Some(pk), user: None }, 5);
                    push_step(&mut state, WireKind::Frame {
                        conn,
                        frame: ClientFrame::Req(ReqObservation {
                            want,
                            class,
                            peer: Some(pk),
                            peer_pgid: Some(pk.pid),
                            ancestors,
                            pgrp_leader_parent: None,
                            mem_fixed_mb: mem_pw / 2,
                            mem_per_worker_mb: mem_pw,
                            task: String::new(),
                        }),
                    }, 5);
                }
                Action::SendDone { conn_idx } => {
                    if !live_conns.is_empty() {
                        let conn = live_conns[conn_idx % live_conns.len()];
                        push_step(&mut state, WireKind::Frame { conn, frame: ClientFrame::Done }, 5);
                    }
                }
                Action::CloseConn { conn_idx } => {
                    if !live_conns.is_empty() {
                        let idx = conn_idx % live_conns.len();
                        let conn = live_conns.remove(idx);
                        push_step(&mut state, WireKind::ConnClosed { conn }, 5);
                    }
                }
                Action::SettlePendingOp { op_idx, partial, fail, mem_avail_mb, sample_vm_mb } => {
                    let ops: Vec<(OpId, PendingOp)> = state
                        .world
                        .pending_ops
                        .iter()
                        .map(|(&k, v)| (k, v.clone()))
                        .collect();
                    if !ops.is_empty() {
                        let (op, pending) = &ops[op_idx % ops.len()];
                        let kind = if fail {
                            WireKind::OpFailed { op: *op, error: "injected".into() }
                        } else {
                            match pending {
                                PendingOp::MakeFifo { lease, .. } => WireKind::FifoMade {
                                    op: *op,
                                    lease: *lease,
                                },
                                PendingOp::PutTokens { target, requested, .. } => {
                                    let n = if partial && *requested > 1 { requested - 1 } else { *requested };
                                    WireKind::TokensPut { op: *op, lease: *target, n }
                                }
                                PendingOp::TakeTokens { fifo_lease, max, .. } => {
                                    let n = if partial && *max > 1 { 1 } else { *max };
                                    WireKind::TokensTaken { op: *op, lease: *fifo_lease, n }
                                }
                                PendingOp::RemoveFifo { lease, .. } => WireKind::FifoRemoved {
                                    op: *op,
                                    lease: *lease,
                                },
                                PendingOp::Kill { target, .. } => WireKind::KillDone {
                                    op: *op,
                                    target: *target,
                                    killed: true,
                                },
                                PendingOp::SampleMachine { .. } => WireKind::Sampled {
                                    op: *op,
                                    sample: Box::new(MachineSample {
                                        dt_ms: 1_000,
                                        busy_mc: 1_000,
                                        ours_mc: 500,
                                        yielding_mc: 0,
                                        per_root: vec![],
                                        mem_avail_mb,
                                        mem_ceiling_mb,
                                        container_vm_mem_mb: sample_vm_mb,
                                        daemon_mem_mb: None,
                                        daemon_anon_mb: None,
                                        swap_used_bytes: None,
                                        swap_in_bytes_per_sec: None,
                                        swap_out_bytes_per_sec: None,
                                        mem_pressure: false,
                                        pressure_label: "normal".into(),
                                        load1: 0.5,
                                        psi_cpu_pct: None,
                                        run_liveness: vec![],
                                        slice_mem_supported: false,
                                    }),
                                },
                                PendingOp::ProbeContainerVm => WireKind::ContainerVmProbed {
                                    op: *op,
                                    vm_mem_mb: sample_vm_mb,
                                },
                                PendingOp::Leave { .. } => WireKind::LeaveResult {
                                    op: *op,
                                    outcome: crate::engine::wire::LeaveOutcome::Busy,
                                },
                            }
                        };
                        push_step(&mut state, kind, 10);
                    }
                }
                Action::Tick { busy_mc, mem_pressure, mem_avail_mb, sample_vm_mb } => {
                    push_step(&mut state, WireKind::Tick, 1_000);
                    if let Some(op) = state.world.last_sample_op {
                        let ours_mc = state.world.total_root_charge_mc().min(busy_mc);
                        push_step(
                            &mut state,
                            WireKind::Sampled {
                                op,
                                sample: Box::new(MachineSample {
                                    dt_ms: 1_000,
                                    busy_mc,
                                    ours_mc,
                                    yielding_mc: 0,
                                    per_root: vec![],
                                    mem_avail_mb: if mem_pressure { 0 } else { mem_avail_mb },
                                    mem_ceiling_mb,
                                    container_vm_mem_mb: sample_vm_mb,
                                    daemon_mem_mb: None,
                                        daemon_anon_mb: None,
                                        swap_used_bytes: None,
                                        swap_in_bytes_per_sec: None,
                                        swap_out_bytes_per_sec: None,
                                    mem_pressure,
                                    pressure_label: if mem_pressure {
                                        "warn".into()
                                    } else {
                                        "normal".into()
                                    },
                                    load1: busy_mc as f64 / 1000.0,
                                    psi_cpu_pct: None,
                                    run_liveness: vec![],
                                    slice_mem_supported: false,
                                }),
                            },
                            10,
                        );
                    }
                }
                Action::BogusOpResult => {
                    let before_tasks = state.world.tasks.clone();
                    let before_leases = state.world.leases.clone();
                    let before_dropped = state.world.dropped_results;
                    push_step(&mut state, WireKind::TokensTaken {
                        op: OpId(999_999),
                        lease: LeaseId(999_999),
                        n: 2,
                    }, 0);
                    assert_eq!(state.world.dropped_results, before_dropped + 1);
                    assert_eq!(state.world.tasks, before_tasks);
                    assert_eq!(state.world.leases, before_leases);
                }
            }
        }

        // Exact byte-for-byte replay equivalence!
        let (replayed_state, replayed_outputs) = replay(&header, &recorded_packets);
        assert_eq!(replayed_state, state);
        assert_eq!(
            serde_json::to_string(&replayed_outputs).unwrap(),
            serde_json::to_string(&live_outputs).unwrap()
        );

        let cut = recorded_packets.len() / 2;
        let (at_cut, _) = replay(&header, &recorded_packets[..cut]);
        let checkpoint = serde_json::to_string(&at_cut).unwrap();
        let restored: EngineState = serde_json::from_str(&checkpoint).unwrap();
        assert_eq!(restored, at_cut);
        let (resumed_state, resumed_outputs) =
            super::replay_from_state(restored, &recorded_packets[cut..]);
        assert_eq!(resumed_state, state);
        assert_eq!(
            serde_json::to_vec(&resumed_outputs).unwrap(),
            serde_json::to_vec(&live_outputs[cut..]).unwrap()
        );
    }
}

#[test]
fn bounded_progress_queue_first_settlement_routes_taken_bytes_to_blocked_gate_head() {
    // ADR §3 P1 #3: 3-token parent P lends implicit to C and arms TakeTokens(2, TransferToChild).
    // Before take settles, a 2-CPU gate queues. On TokensTaken(2), projected subtree total is 3
    // against target 1, so both taken bytes route to the pool and admit the 2-CPU gate!
    let mut cfg = EngineConfig::new(3, 8_000);
    cfg.sched = SchedMode::Easy;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let mut grants = BTreeMap::new();
    let p_key = ProcKey {
        pid: 10,
        start_time: 1,
    };
    let c_key = ProcKey {
        pid: 11,
        start_time: 2,
    };

    let mut run = |s: &mut EngineState, kind: WireKind| -> Vec<Effect> {
        seq += 1;
        let pkt = WirePacket {
            seq,
            batch_id: seq,
            mono_ms: seq * 10,
            wall_ms: 1_700_000_000_000 + seq * 10,
            kind,
        };
        let eff = step(s, &pkt);
        assert_safety_invariants(s, &mut grants, &eff);
        eff
    };

    // P gets 3 tokens (1 implicit + 2 explicit).
    run(
        &mut s,
        WireKind::ConnOpened {
            conn: ConnId(1),
            peer: Some(p_key),
            user: None,
        },
    );
    let e = run(
        &mut s,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Req(ReqObservation {
                want: 3,
                class: PriorityClass::Background,
                peer: Some(p_key),
                peer_pgid: Some(10),
                ancestors: vec![],
                pgrp_leader_parent: None,
                mem_fixed_mb: 0,
                mem_per_worker_mb: 0,
                task: String::new(),
            }),
        },
    );
    let mk_op = e
        .iter()
        .find_map(|ef| match ef {
            Effect::MakeFifo { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    let e = run(
        &mut s,
        WireKind::FifoMade {
            op: mk_op,
            lease: LeaseId(1),
        },
    );
    let put_op = e
        .iter()
        .find_map(|ef| match ef {
            Effect::PutTokens { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    run(
        &mut s,
        WireKind::TokensPut {
            op: put_op,
            lease: LeaseId(1),
            n: 2,
        },
    );

    // C arrives inside P wanting 3 -> borrows P.implicit and arms TakeTokens(2, TransferToChild).
    run(
        &mut s,
        WireKind::ConnOpened {
            conn: ConnId(2),
            peer: Some(c_key),
            user: None,
        },
    );
    let e = run(
        &mut s,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Req(ReqObservation {
                want: 3,
                class: PriorityClass::Background,
                peer: Some(c_key),
                peer_pgid: Some(11),
                ancestors: vec![p_key],
                pgrp_leader_parent: None,
                mem_fixed_mb: 0,
                mem_per_worker_mb: 0,
                task: String::new(),
            }),
        },
    );
    let c_mk = e
        .iter()
        .find_map(|ef| match ef {
            Effect::MakeFifo {
                op,
                lease: LeaseId(2),
                ..
            } => Some(*op),
            _ => None,
        })
        .unwrap();
    let take_op = e
        .iter()
        .find_map(|ef| match ef {
            Effect::TakeTokens {
                op,
                lease: LeaseId(1),
                ..
            } => Some(*op),
            _ => None,
        })
        .unwrap();
    run(
        &mut s,
        WireKind::FifoMade {
            op: c_mk,
            lease: LeaseId(2),
        },
    );

    // 2-CPU gate task queues while TakeTokens(2) is in flight!
    run(
        &mut s,
        WireKind::ConnOpened {
            conn: ConnId(3),
            peer: None,
            user: None,
        },
    );
    let e = run(
        &mut s,
        WireKind::Frame {
            conn: ConnId(3),
            frame: ClientFrame::Want(Box::new(WantFrame {
                want: Want {
                    cpu_min: 2,
                    cpu_max: 2,
                    mem_per_worker: 0,
                    mem_fixed: 0,
                    mem_cap: None,
                },
                class: PriorityClass::Gate,
                est_ms: 5_000,
                group: "gate".into(),
                task: "g".into(),
                run: "r".into(),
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
            })),
        },
    );
    assert!(!e.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(3),
            frame: ServerFrame::GrantTask { .. }
        }
    )));

    // TakeTokens(2) settles -> queue-first routing sees projected subtree total 3 > target 1,
    // routes BOTH bytes to the pool, and immediately grants the 2-CPU gate task!
    let e = run(
        &mut s,
        WireKind::TokensTaken {
            op: take_op,
            lease: LeaseId(1),
            n: 2,
        },
    );
    assert!(
        e.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                conn: ConnId(3),
                frame: ServerFrame::GrantTask { cpus: 2, .. }
            }
        )),
        "expected 2-CPU gate head to be granted from reclaimed bytes, got {e:?}"
    );
    assert!(!e.iter().any(|ef| matches!(
        ef,
        Effect::PutTokens {
            lease: LeaseId(2),
            ..
        }
    )));
}

#[test]
fn bounded_progress_intermediate_splice_reparents_both_implicit_and_explicit_siblings() {
    // ADR §3 P1 #2 (rounds 3-5): P(3) lends implicit to C(2) + 1 explicit byte to C.
    // C lends its implicit to G and funds sibling H from C's explicit byte.
    // Closing C splices G into P.implicit AND reparents H onto P in one commit!
    let mut cfg = EngineConfig::new(3, 8_000);
    cfg.sched = SchedMode::Easy;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let mut grants = BTreeMap::new();
    let p_key = ProcKey {
        pid: 10,
        start_time: 1,
    };
    let c_key = ProcKey {
        pid: 11,
        start_time: 2,
    };
    let g_key = ProcKey {
        pid: 12,
        start_time: 3,
    };
    let h_key = ProcKey {
        pid: 13,
        start_time: 4,
    };

    let mut run = |s: &mut EngineState, kind: WireKind| -> Vec<Effect> {
        seq += 1;
        let pkt = WirePacket {
            seq,
            batch_id: seq,
            mono_ms: seq * 10,
            wall_ms: 1_700_000_000_000 + seq * 10,
            kind,
        };
        let eff = step(s, &pkt);
        assert_safety_invariants(s, &mut grants, &eff);
        eff
    };

    // P gets 3 tokens.
    run(
        &mut s,
        WireKind::ConnOpened {
            conn: ConnId(1),
            peer: Some(p_key),
            user: None,
        },
    );
    let e = run(
        &mut s,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Req(ReqObservation {
                want: 3,
                class: PriorityClass::Gate,
                peer: Some(p_key),
                peer_pgid: Some(10),
                ancestors: vec![],
                pgrp_leader_parent: None,
                mem_fixed_mb: 0,
                mem_per_worker_mb: 0,
                task: String::new(),
            }),
        },
    );
    let op = e
        .iter()
        .find_map(|ef| match ef {
            Effect::MakeFifo { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    let e = run(
        &mut s,
        WireKind::FifoMade {
            op,
            lease: LeaseId(1),
        },
    );
    let op = e
        .iter()
        .find_map(|ef| match ef {
            Effect::PutTokens { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    run(
        &mut s,
        WireKind::TokensPut {
            op,
            lease: LeaseId(1),
            n: 2,
        },
    );

    // C wants 2 under P -> borrows P.implicit + transfers 1 explicit byte from P's FIFO.
    run(
        &mut s,
        WireKind::ConnOpened {
            conn: ConnId(2),
            peer: Some(c_key),
            user: None,
        },
    );
    let e = run(
        &mut s,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Req(ReqObservation {
                want: 2,
                class: PriorityClass::Gate,
                peer: Some(c_key),
                peer_pgid: Some(11),
                ancestors: vec![p_key],
                pgrp_leader_parent: None,
                mem_fixed_mb: 0,
                mem_per_worker_mb: 0,
                task: String::new(),
            }),
        },
    );
    let c_mk = e
        .iter()
        .find_map(|ef| match ef {
            Effect::MakeFifo {
                op,
                lease: LeaseId(2),
                ..
            } => Some(*op),
            _ => None,
        })
        .unwrap();
    let p_tk = e
        .iter()
        .find_map(|ef| match ef {
            Effect::TakeTokens {
                op,
                lease: LeaseId(1),
                ..
            } => Some(*op),
            _ => None,
        })
        .unwrap();
    run(
        &mut s,
        WireKind::FifoMade {
            op: c_mk,
            lease: LeaseId(2),
        },
    );
    let e = run(
        &mut s,
        WireKind::TokensTaken {
            op: p_tk,
            lease: LeaseId(1),
            n: 1,
        },
    );
    let c_put = e
        .iter()
        .find_map(|ef| match ef {
            Effect::PutTokens {
                op,
                lease: LeaseId(2),
                ..
            } => Some(*op),
            _ => None,
        })
        .unwrap();
    run(
        &mut s,
        WireKind::TokensPut {
            op: c_put,
            lease: LeaseId(2),
            n: 1,
        },
    );

    // G arrives under C -> takes C.implicit.
    run(
        &mut s,
        WireKind::ConnOpened {
            conn: ConnId(3),
            peer: Some(g_key),
            user: None,
        },
    );
    let e = run(
        &mut s,
        WireKind::Frame {
            conn: ConnId(3),
            frame: ClientFrame::Req(ReqObservation {
                want: 1,
                class: PriorityClass::Gate,
                peer: Some(g_key),
                peer_pgid: Some(12),
                ancestors: vec![c_key, p_key],
                pgrp_leader_parent: None,
                mem_fixed_mb: 0,
                mem_per_worker_mb: 0,
                task: String::new(),
            }),
        },
    );
    let g_mk = e
        .iter()
        .find_map(|ef| match ef {
            Effect::MakeFifo {
                op,
                lease: LeaseId(3),
                ..
            } => Some(*op),
            _ => None,
        })
        .unwrap();
    run(
        &mut s,
        WireKind::FifoMade {
            op: g_mk,
            lease: LeaseId(3),
        },
    );

    // Sibling H arrives under C -> funded via FundChildImplicit from C's explicit FIFO byte!
    run(
        &mut s,
        WireKind::ConnOpened {
            conn: ConnId(4),
            peer: Some(h_key),
            user: None,
        },
    );
    let e = run(
        &mut s,
        WireKind::Frame {
            conn: ConnId(4),
            frame: ClientFrame::Req(ReqObservation {
                want: 1,
                class: PriorityClass::Gate,
                peer: Some(h_key),
                peer_pgid: Some(13),
                ancestors: vec![c_key, p_key],
                pgrp_leader_parent: None,
                mem_fixed_mb: 0,
                mem_per_worker_mb: 0,
                task: String::new(),
            }),
        },
    );
    let c_tk = e
        .iter()
        .find_map(|ef| match ef {
            Effect::TakeTokens {
                op,
                lease: LeaseId(2),
                ..
            } => Some(*op),
            _ => None,
        })
        .unwrap();
    let e = run(
        &mut s,
        WireKind::TokensTaken {
            op: c_tk,
            lease: LeaseId(2),
            n: 1,
        },
    );
    let h_mk = e
        .iter()
        .find_map(|ef| match ef {
            Effect::MakeFifo {
                op,
                lease: LeaseId(4),
                ..
            } => Some(*op),
            _ => None,
        })
        .unwrap();
    run(
        &mut s,
        WireKind::FifoMade {
            op: h_mk,
            lease: LeaseId(4),
        },
    );

    // Close intermediate C -> BOTH G and H reparent onto P in the same commit!
    run(
        &mut s,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Done,
        },
    );
    assert_eq!(
        s.world.leases[&LeaseId(1)].implicit,
        ImplicitSlot::LentTo(LeaseId(3))
    );
    assert!(
        s.world.leases[&LeaseId(1)]
            .lent_implicit_from_explicit
            .contains(&LeaseId(4))
    );
    assert_eq!(
        s.world.leases[&LeaseId(3)].owner,
        Some(OwnerId::Lease(LeaseId(1)))
    );
    assert_eq!(
        s.world.leases[&LeaseId(4)].owner,
        Some(OwnerId::Lease(LeaseId(1)))
    );
    assert!(
        !s.world.leases[&LeaseId(1)]
            .lent_bytes
            .contains_key(&LeaseId(2))
    );
}

#[test]
fn the_granted_width_follows_from_the_record_alone_in_v0_and_v1() {
    for rule in [ChargeRule::V0Whole, ChargeRule::V1Peak] {
        for (sched, guarded, width) in [
            (SchedMode::Fifo, false, 6),
            (SchedMode::Easy, false, 3),
            (SchedMode::Group, false, 3),
            (SchedMode::Easy, true, 2),
        ] {
            let mut cfg = EngineConfig::new(8, 8_000);
            cfg.sched = sched;
            cfg.charge_rule = rule;
            let mut state = EngineState::new(cfg, 1_700_000_000_000);
            let mut seq = 0;
            let mut send = |state: &mut EngineState, kind| {
                seq += 1;
                step(
                    state,
                    &WirePacket {
                        seq,
                        batch_id: seq,
                        mono_ms: seq * 10,
                        wall_ms: 1_700_000_000_000 + seq * 10,
                        kind,
                    },
                )
            };
            let mut request = |state: &mut EngineState, conn, min, max, est_ms, history: bool| {
                send(
                    state,
                    WireKind::ConnOpened {
                        conn,
                        peer: None,
                        user: None,
                    },
                );
                send(
                    state,
                    WireKind::Frame {
                        conn,
                        frame: ClientFrame::Want(Box::new(WantFrame {
                            want: Want {
                                cpu_min: min,
                                cpu_max: max,
                                mem_per_worker: 100,
                                mem_fixed: 200,
                                mem_cap: None,
                            },
                            class: PriorityClass::Gate,
                            est_ms,
                            group: "group".into(),
                            task: format!("task-{}", conn.0),
                            run: "run".into(),
                            thread: None,
                            task_id: None,
                            tags: Default::default(),
                            repo: None,
                            pid: None,
                            enforce: None,
                            hist_mb: None,
                            hist_cores: None,
                            hist_cap: history.then_some(2.2),
                            hist_peak_mc: history.then_some(350),
                            model: vec![],
                            wait_updates: false,
                            container_mem_mb: 0,
                            container_mem_per_worker_mb: 0,
                            unmeasured: false,
                            share: None,
                            docker_declared: None,
                            unscoped: false,
                            arrived_ms: None,
                        })),
                    },
                )
            };
            if guarded {
                request(&mut state, ConnId(1), 3, 3, 100, false);
                request(&mut state, ConnId(2), 6, 6, 100, false);
            }
            let conn = ConnId(3);
            let granted = request(&mut state, conn, 1, 6, 5_000, !guarded);
            let grant = granted
                .iter()
                .find_map(|effect| match effect {
                    Effect::Send {
                        conn: target,
                        frame: ServerFrame::GrantTask { cpus, mem_mb, .. },
                    } if *target == conn => Some((*cpus, *mem_mb)),
                    _ => None,
                })
                .expect("the task was granted");
            assert_eq!(grant.0, width, "{sched:?}, {rule:?}, guarded={guarded}");

            let finished = send(&mut state, WireKind::ConnClosed { conn });
            let record = finished
                .iter()
                .find_map(|effect| match effect {
                    Effect::Record { record }
                        if matches!(record.as_ref(), EventRecord::Task(_)) =>
                    {
                        Some(serde_json::to_value(record).unwrap())
                    }
                    _ => None,
                })
                .expect("the task was recorded");
            let inp: DecideInput = serde_json::from_value(record["decision"].clone())
                .expect("the task record contains the inputs used at admission");
            let replayed = pool::decide_mc(&inp).unwrap();
            assert_eq!((replayed.grant.cpus, replayed.grant.mem), grant);
        }
    }
}

#[test]
fn displaced_and_restored_head_preserves_past_head_until_head_leaves_queue() {
    // ADR §2: past_head is retained on a running backfill across temporary displacement by a
    // higher-class interactive task, and cleared only once the original head leaves the queue.
    let mut cfg = EngineConfig::new(4, 8_000);
    cfg.sched = SchedMode::Easy;
    cfg.reserve = 1;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let mut mk = |kind: WireKind| {
        seq += 1;
        WirePacket {
            seq,
            batch_id: seq,
            mono_ms: seq * 100,
            wall_ms: 1_700_000_000_000 + seq * 100,
            kind,
        }
    };
    let w = |min, max, class, est_ms| {
        ClientFrame::Want(Box::new(WantFrame {
            want: Want {
                cpu_min: min,
                cpu_max: max,
                mem_per_worker: 0,
                mem_fixed: 0,
                mem_cap: None,
            },
            class,
            est_ms,
            group: "g".into(),
            task: "t".into(),
            run: "r".into(),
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
        }))
    };

    // T1 (2 CPUs) runs.
    step(
        &mut s,
        &mk(WireKind::ConnOpened {
            conn: ConnId(1),
            peer: None,
            user: None,
        }),
    );
    step(
        &mut s,
        &mk(WireKind::Frame {
            conn: ConnId(1),
            frame: w(2, 2, PriorityClass::Gate, 5_000),
        }),
    );
    // T2 (3 CPUs, Gate) becomes head with 1 spare CPU when T1 ends.
    step(
        &mut s,
        &mk(WireKind::ConnOpened {
            conn: ConnId(2),
            peer: None,
            user: None,
        }),
    );
    step(
        &mut s,
        &mk(WireKind::Frame {
            conn: ConnId(2),
            frame: w(3, 3, PriorityClass::Gate, 5_000),
        }),
    );
    // T3 (1 CPU, unknown duration, Gate) backfills into T2's 1 spare -> past_head = Some(Task(2)).
    step(
        &mut s,
        &mk(WireKind::ConnOpened {
            conn: ConnId(3),
            peer: None,
            user: None,
        }),
    );
    step(
        &mut s,
        &mk(WireKind::Frame {
            conn: ConnId(3),
            frame: w(1, 1, PriorityClass::Gate, 0),
        }),
    );
    assert_eq!(
        s.world.tasks[&TaskId(3)].past_head,
        Some(QueueId::Task(TaskId(2)))
    );

    // T4 (2 CPUs, Interactive) arrives, temporarily displacing T2 as head (only 1+1=2 CPUs? Wait:
    // 1 free + 1 reserve = 2 -> T4 fits immediately, or 3 CPUs -> T4 queues ahead of T2!).
    step(
        &mut s,
        &mk(WireKind::ConnOpened {
            conn: ConnId(4),
            peer: None,
            user: None,
        }),
    );
    step(
        &mut s,
        &mk(WireKind::Frame {
            conn: ConnId(4),
            frame: w(3, 3, PriorityClass::Interactive, 5_000),
        }),
    );
    // T2 is still queued behind T4 -> T3's past_head MUST remain Some(Task(2))!
    assert_eq!(
        s.world.tasks[&TaskId(3)].past_head,
        Some(QueueId::Task(TaskId(2)))
    );

    // T4 leaves without starting -> T2 is restored as head, and T3's past_head is still intact!
    step(&mut s, &mk(WireKind::ConnClosed { conn: ConnId(4) }));
    assert_eq!(
        s.world.tasks[&TaskId(3)].past_head,
        Some(QueueId::Task(TaskId(2)))
    );

    // T1 ends -> T2 starts -> T3's past_head is cleared!
    step(&mut s, &mk(WireKind::ConnClosed { conn: ConnId(1) }));
    assert!(s.world.tasks[&TaskId(2)].grant.is_some());
    assert_eq!(s.world.tasks[&TaskId(3)].past_head, None);
}

struct LeaseHarness {
    state: EngineState,
    seq: u64,
    next_conn: u64,
    grants: BTreeMap<ConnId, usize>,
}

impl LeaseHarness {
    fn new(cpus: usize) -> Self {
        let mut cfg = EngineConfig::new(cpus, 8_000);
        cfg.sched = SchedMode::Fifo;
        cfg.reserve = 0;
        Self {
            state: EngineState::new(cfg, 1_700_000_000_000),
            seq: 0,
            next_conn: 0,
            grants: BTreeMap::new(),
        }
    }

    fn alloc_conn(&mut self) -> ConnId {
        self.next_conn += 1;
        ConnId(self.next_conn)
    }

    fn run(&mut self, kind: WireKind) -> Vec<Effect> {
        self.seq += 1;
        let pkt = WirePacket {
            seq: self.seq,
            batch_id: self.seq,
            mono_ms: self.seq * 10,
            wall_ms: 1_700_000_000_000 + self.seq * 10,
            kind,
        };
        let eff = step(&mut self.state, &pkt);
        assert_safety_invariants(&self.state, &mut self.grants, &eff);
        eff
    }

    fn open_task(&mut self, peer: ProcKey, cpu_min: usize, cpu_max: usize) -> (ConnId, TaskId) {
        let conn = self.alloc_conn();
        self.run(WireKind::ConnOpened {
            conn,
            peer: Some(peer),
            user: None,
        });
        self.run(WireKind::Frame {
            conn,
            frame: ClientFrame::Want(Box::new(WantFrame {
                want: Want {
                    cpu_min,
                    cpu_max,
                    mem_per_worker: 0,
                    mem_fixed: 0,
                    mem_cap: None,
                },
                class: PriorityClass::Interactive,
                est_ms: 5_000,
                group: "g".into(),
                task: "t1".into(),
                run: "r".into(),
                thread: None,
                task_id: None,
                tags: Default::default(),
                repo: None,
                pid: Some(peer.pid),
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
            })),
        });
        let task = self
            .state
            .world
            .tasks
            .iter()
            .find_map(|(&tid, t)| (t.conn == conn).then_some(tid))
            .expect("task created");
        (conn, task)
    }

    fn open_lease(
        &mut self,
        peer: ProcKey,
        want: usize,
        ancestors: &[ProcKey],
    ) -> (ConnId, LeaseId) {
        let conn = self.alloc_conn();
        self.run(WireKind::ConnOpened {
            conn,
            peer: Some(peer),
            user: None,
        });
        let mut effects = self.run(WireKind::Frame {
            conn,
            frame: ClientFrame::Req(ReqObservation {
                want,
                class: PriorityClass::Interactive,
                peer: Some(peer),
                peer_pgid: Some(peer.pid),
                ancestors: ancestors.to_vec(),
                pgrp_leader_parent: None,
                mem_fixed_mb: 0,
                mem_per_worker_mb: 0,
                task: String::new(),
            }),
        });
        let mut created_lease = None;
        while !effects.is_empty() {
            let mut makes = Vec::new();
            let mut takes = Vec::new();
            let mut puts = Vec::new();
            for ef in effects {
                match ef {
                    Effect::MakeFifo { op, lease, .. } => makes.push((op, lease)),
                    Effect::TakeTokens { op, lease, max } => takes.push((op, lease, max)),
                    Effect::PutTokens { op, lease, n } => puts.push((op, lease, n)),
                    _ => {}
                }
            }
            let mut next = Vec::new();
            for (op, lease) in makes {
                created_lease = Some(lease);
                next.extend(self.run(WireKind::FifoMade { op, lease }));
            }
            for (op, lease, max) in takes {
                next.extend(self.run(WireKind::TokensTaken { op, lease, n: max }));
            }
            for (op, lease, n) in puts {
                next.extend(self.run(WireKind::TokensPut { op, lease, n }));
            }
            effects = next;
        }
        (conn, created_lease.expect("MakeFifo effect for new lease"))
    }

    fn close_lease_clean(&mut self, conn: ConnId, lease: LeaseId) -> OpId {
        let eff = self.run(WireKind::Frame {
            conn,
            frame: ClientFrame::Done,
        });
        let rm_op = remove_fifo_op(&eff, lease);
        self.run(WireKind::ConnClosed { conn });
        rm_op
    }

    fn close_task_clean(&mut self, conn: ConnId) {
        self.run(WireKind::Frame {
            conn,
            frame: ClientFrame::Done,
        });
        self.run(WireKind::ConnClosed { conn });
    }

    fn remove_fifo(&mut self, op: OpId, lease: LeaseId) -> Vec<Effect> {
        self.run(WireKind::FifoRemoved { op, lease })
    }
}

fn proc_key(pid: i32, start_time: u64) -> ProcKey {
    ProcKey { pid, start_time }
}

fn remove_fifo_op(effects: &[Effect], target: LeaseId) -> OpId {
    effects
        .iter()
        .find_map(|ef| match ef {
            Effect::RemoveFifo { op, lease, .. } if *lease == target => Some(*op),
            _ => None,
        })
        .expect("RemoveFifo effect for target lease")
}

#[test]
fn closing_spliced_child_lease_is_promoted_when_owning_task_closes() {
    // Task T1 (4 CPUs) -> Lease L1 (1 token) -> Lease L2 (1 token).
    // Closing L1 moves L2 directly under T1 with L1's only slot, removing L1 from
    // T1.legacy_children while L1 still awaits RemoveFifo under T1.
    // Closing T1 before L1's RemoveFifo settles must promote L1 to a root lease instead of
    // stranding it under the removed task.
    let mut h = LeaseHarness::new(4);
    let (t1_pk, l1_pk, l2_pk) = (proc_key(101, 1), proc_key(102, 2), proc_key(103, 3));

    let (t1_conn, t1) = h.open_task(t1_pk, 1, 4);
    let (l1_conn, l1) = h.open_lease(l1_pk, 1, &[t1_pk]);
    let (l2_conn, l2) = h.open_lease(l2_pk, 1, &[l1_pk]);

    // Close L1 cleanly: L2 moves under T1 and L1 leaves T1.legacy_children while awaiting RemoveFifo.
    let rm1 = h.close_lease_clean(l1_conn, l1);
    assert!(!h.state.world.tasks[&t1].legacy_children.contains_key(&l1));
    assert_eq!(h.state.world.leases[&l2].owner, Some(OwnerId::Task(t1)));

    // T1 disconnects uncleanly before L1's RemoveFifo settles.
    let eff = h.run(WireKind::ConnClosed { conn: t1_conn });
    assert_eq!(h.state.world.leases[&l1].owner, None);
    assert_eq!(h.state.world.leases[&l1].root_charge_mc, 0);
    assert_eq!(h.state.world.leases[&l2].owner, None);
    assert_eq!(h.state.world.leases[&l2].root_charge_mc, 1_000);
    assert!(h.state.world.leases[&l1].cancelled);
    assert!(h.state.world.leases[&l2].cancelled);

    let rm2 = remove_fifo_op(&eff, l2);
    h.remove_fifo(rm1, l1);
    h.remove_fifo(rm2, l2);
    h.run(WireKind::ConnClosed { conn: l2_conn });
    assert!(h.state.world.leases.is_empty());
    assert_eq!(h.state.world.total_root_charge_mc(), 0);
}

#[test]
fn closing_spliced_child_lease_with_teardown_tokens_is_promoted_when_root_lease_closes_first() {
    // Root lease P (2 tokens) -> C (2 tokens: 1 implicit slot + 1 FIFO token) -> G (1 token).
    // Closing C moves G directly under P while C still awaits RemoveFifo with 1 FIFO token
    // remaining in its FIFO.
    // When P closes and finalizes before C's RemoveFifo settles, C must be promoted to a root
    // lease and keep its 1000 mc charge until C's RemoveFifo settles.
    let mut h = LeaseHarness::new(4);
    let (p_pk, c_pk, g_pk) = (proc_key(201, 1), proc_key(202, 2), proc_key(203, 3));

    let (p_conn, p) = h.open_lease(p_pk, 2, &[]);
    let (c_conn, c) = h.open_lease(c_pk, 2, &[p_pk]);
    let (_g_conn, g) = h.open_lease(g_pk, 1, &[c_pk]);

    let rm_c = h.close_lease_clean(c_conn, c);
    let rm_p = h.close_lease_clean(p_conn, p);
    assert_eq!(h.state.world.leases[&c].owner, None);
    assert_eq!(h.state.world.leases[&c].root_charge_mc, 1_000);
    assert_eq!(h.state.world.leases[&g].owner, None);
    assert_eq!(h.state.world.leases[&g].root_charge_mc, 1_000);

    h.remove_fifo(rm_p, p);
    assert!(!h.state.world.leases.contains_key(&p));
    // C's 1000 mc must stay charged until C's FIFO is actually removed.
    assert_eq!(h.state.world.total_root_charge_mc(), 2_000);

    h.remove_fifo(rm_c, c);
    assert!(!h.state.world.leases.contains_key(&c));
    assert_eq!(h.state.world.total_root_charge_mc(), 1_000);
}

#[test]
fn closing_spliced_child_lease_is_reparented_when_intermediate_lease_closes_first() {
    // GP (2 tokens) -> P (2 tokens) -> C (2 tokens) -> G (1 token).
    // Closing C moves G directly under P while C awaits RemoveFifo with 1 FIFO token remaining.
    // When P then closes and finalizes before C's RemoveFifo settles, C must be reparented onto
    // GP so settling C's RemoveFifo returns that FIFO token to GP via PutTokens.
    let mut h = LeaseHarness::new(4);
    let (gp_pk, p_pk, c_pk, g_pk) = (
        proc_key(301, 1),
        proc_key(302, 2),
        proc_key(303, 3),
        proc_key(304, 4),
    );

    let (_gp_conn, gp) = h.open_lease(gp_pk, 2, &[]);
    let (p_conn, p) = h.open_lease(p_pk, 2, &[gp_pk]);
    let (c_conn, c) = h.open_lease(c_pk, 2, &[p_pk]);
    let (_g_conn, g) = h.open_lease(g_pk, 1, &[c_pk]);

    let rm_c = h.close_lease_clean(c_conn, c);
    let rm_p = h.close_lease_clean(p_conn, p);
    assert_eq!(h.state.world.leases[&c].owner, Some(OwnerId::Lease(gp)));
    assert_eq!(h.state.world.leases[&g].owner, Some(OwnerId::Lease(gp)));

    h.remove_fifo(rm_p, p);
    assert!(!h.state.world.leases.contains_key(&p));

    // Settling C's RemoveFifo must return C's remaining FIFO token to GP (not drop it on missing P).
    let eff = h.remove_fifo(rm_c, c);
    assert!(
        eff.iter().any(|ef| matches!(
            ef,
            Effect::PutTokens { lease, n: 1, .. } if *lease == gp
        )),
        "expected C's FIFO token to be restored to GP, got {eff:?}"
    );
}

#[test]
fn closing_spliced_child_lease_with_teardown_tokens_reparents_onto_owning_task() {
    // Task T1 (3 CPUs) -> P (2 tokens) -> C (2 tokens) -> G (1 token).
    // Closing C moves G directly under P while C awaits RemoveFifo with 1 FIFO token remaining.
    // When P closes and finalizes before C's RemoveFifo settles, C must be reparented onto T1
    // with 1 slot in T1.legacy_children, and closing T1 next must promote C to a root lease
    // with 1000 mc until C's RemoveFifo settles.
    let mut h = LeaseHarness::new(4);
    let (t1_pk, p_pk, c_pk, g_pk) = (
        proc_key(401, 1),
        proc_key(402, 2),
        proc_key(403, 3),
        proc_key(404, 4),
    );

    let (t1_conn, t1) = h.open_task(t1_pk, 3, 3);
    let (p_conn, p) = h.open_lease(p_pk, 2, &[t1_pk]);
    let (c_conn, c) = h.open_lease(c_pk, 2, &[p_pk]);
    let (_g_conn, g) = h.open_lease(g_pk, 1, &[c_pk]);

    let rm_c = h.close_lease_clean(c_conn, c);
    let rm_p = h.close_lease_clean(p_conn, p);
    assert_eq!(h.state.world.leases[&c].owner, Some(OwnerId::Task(t1)));
    assert_eq!(h.state.world.tasks[&t1].legacy_children.get(&c), Some(&1));
    assert_eq!(h.state.world.leases[&g].owner, Some(OwnerId::Task(t1)));
    assert_eq!(h.state.world.tasks[&t1].legacy_children.get(&g), Some(&1));

    h.remove_fifo(rm_p, p);
    assert!(!h.state.world.leases.contains_key(&p));
    assert_eq!(h.state.world.tasks[&t1].legacy_children.get(&c), Some(&1));

    // Close T1 cleanly before C's RemoveFifo settles -> C promotes to root with 1000 mc.
    h.close_task_clean(t1_conn);
    assert_eq!(h.state.world.leases[&c].owner, None);
    assert_eq!(h.state.world.leases[&c].root_charge_mc, 1_000);
    assert_eq!(h.state.world.leases[&g].owner, None);
    assert_eq!(h.state.world.leases[&g].root_charge_mc, 1_000);

    h.remove_fifo(rm_c, c);
    assert!(!h.state.world.leases.contains_key(&c));
    assert_eq!(h.state.world.total_root_charge_mc(), 1_000);
}

fn simple_want(cpus: usize, mem_fixed: usize, est_ms: u64, group: &str, task: &str) -> ClientFrame {
    ClientFrame::Want(Box::new(WantFrame {
        want: Want {
            cpu_min: cpus,
            cpu_max: cpus,
            mem_per_worker: 0,
            mem_fixed,
            mem_cap: None,
        },
        class: PriorityClass::Gate,
        est_ms,
        group: group.into(),
        task: task.into(),
        run: "r".into(),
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
    }))
}

#[derive(Clone, Debug)]
struct OverrunCandidateSpec {
    offset_ms: u64,
    cpus: usize,
    mem_mb: usize,
    est_ms: u64,
}

fn overrun_candidate_strategy() -> impl Strategy<Value = OverrunCandidateSpec> {
    use crate::engine::schedule::OVERRUN_SHADOW_HORIZON_MS;

    let horizon = OVERRUN_SHADOW_HORIZON_MS;
    (
        0u64..=120_000,
        1usize..=4,
        prop_oneof![Just(0usize), Just(500), Just(1_500)],
        prop_oneof![
            3 => 1u64..=horizon,
            2 => (horizon + 1)..=(horizon * 4),
            1 => Just(0u64),
        ],
    )
        .prop_map(|(offset_ms, cpus, mem_mb, est_ms)| OverrunCandidateSpec {
            offset_ms,
            cpus,
            mem_mb,
            est_ms,
        })
}

proptest! {
    #![proptest_config(cases())]

    #[test]
    fn overrun_backfill_bounds_head_delay_and_prevents_short_task_starvation(
        sched_idx in 0usize..2,
        overrun_cpus in 2usize..=5,
        free_cpus in 1usize..=4,
        opt_future_cpus in prop::option::of(1usize..=3),
        head_needs_both in any::<bool>(),
        mem_blocked in any::<bool>(),
        overrun_est_ms in 5_000u64..=30_000,
        overrun_extra_ms in 1u64..=120_000,
        future_rem_ms in prop_oneof![
            1u64..=crate::engine::schedule::OVERRUN_SHADOW_HORIZON_MS,
            (crate::engine::schedule::OVERRUN_SHADOW_HORIZON_MS + 1)
                ..=(crate::engine::schedule::OVERRUN_SHADOW_HORIZON_MS * 4),
        ],
        cands in prop::collection::vec(overrun_candidate_strategy(), 1..=10),
    ) {
        use crate::engine::schedule::OVERRUN_SHADOW_HORIZON_MS;
        use std::cmp::Reverse;
        use std::collections::BinaryHeap;

        let sched = [SchedMode::Easy, SchedMode::Group][sched_idx];
        let horizon = OVERRUN_SHADOW_HORIZON_MS;
        // When `head_needs_both` is false, give F the same width as O so neither O nor F
        // leaves spare/unused CPUs: every backfill admitted must come strictly from on-time
        // backfill.
        let future_cpus = opt_future_cpus.map_or(0, |fc| {
            if head_needs_both {
                fc
            } else {
                overrun_cpus
            }
        });
        let pool = overrun_cpus + future_cpus + free_cpus;
        let mem_budget = 8_000usize;
        let overrun_mem = if mem_blocked { 4_000 } else { 0 };
        let head_mem = if mem_blocked { 6_000 } else { 0 };
        let head_cpus = if opt_future_cpus.is_some() && !head_needs_both {
            overrun_cpus + free_cpus
        } else {
            pool
        };

        let start_wall = 1_700_000_000_000u64;
        let t_overrun_end = overrun_est_ms + overrun_extra_ms;
        let t_future_end = overrun_est_ms + future_rem_ms;
        let probe_est = (horizon / 10).max(1);

        // Event order at equal timestamps: 0 = Complete, 1 = ArriveHead, 2 = ArriveProbe, 3 = ArriveCand.
        #[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
        enum Ev {
            Complete(u64),
            ArriveHead,
            ArriveProbe,
            ArriveCand(usize),
        }

        let run_sim = |include_cands: bool| -> (u64, Option<u64>) {
            let mut cfg = EngineConfig::new(pool, mem_budget);
            cfg.sched = sched;
            cfg.reserve = 0;
            cfg.idle_exit_s = 0;
            let mut state = EngineState::new(cfg, start_wall);
            let mut grants_seen = BTreeMap::new();
            let mut seq = 0u64;

            let mut push = |state: &mut EngineState, mono_ms: u64, kind: WireKind| -> Vec<Effect> {
                seq += 1;
                let pkt = WirePacket {
                    seq,
                    batch_id: seq,
                    mono_ms,
                    wall_ms: start_wall + mono_ms,
                    kind,
                };
                let eff = step(state, &pkt);
                assert_safety_invariants(state, &mut grants_seen, &eff);
                eff
            };

            let mut pq: BinaryHeap<Reverse<(u64, u8, Ev)>> = BinaryHeap::new();
            let mut conn_actual_dur: BTreeMap<u64, u64> = BTreeMap::new();
            let mut head_start: Option<u64> = None;
            let mut probe_start: Option<u64> = None;

            let head_conn = 3u64;
            let probe_conn = 4u64;

            // Start overrunning task O at t = 0.
            push(&mut state, 0, WireKind::ConnOpened { conn: ConnId(1), peer: None, user: None });
            let e_o = push(
                &mut state,
                0,
                WireKind::Frame {
                    conn: ConnId(1),
                    frame: simple_want(overrun_cpus, overrun_mem, overrun_est_ms, "g-o", "o"),
                },
            );
            assert!(e_o.iter().any(|ef| matches!(
                ef,
                Effect::Send { conn: ConnId(1), frame: ServerFrame::GrantTask { .. } }
            )));
            pq.push(Reverse((t_overrun_end, 0, Ev::Complete(1))));

            // Optional concurrent non-overrun task F starting at t = 0.
            if future_cpus > 0 {
                push(&mut state, 0, WireKind::ConnOpened { conn: ConnId(2), peer: None, user: None });
                let e_f = push(
                    &mut state,
                    0,
                    WireKind::Frame {
                        conn: ConnId(2),
                        frame: simple_want(future_cpus, 0, t_future_end, "g-f", "f"),
                    },
                );
                assert!(e_f.iter().any(|ef| matches!(
                    ef,
                    Effect::Send { conn: ConnId(2), frame: ServerFrame::GrantTask { .. } }
                )));
                pq.push(Reverse((t_future_end, 0, Ev::Complete(2))));
            }

            // Head arrives right when O hits overrun.
            pq.push(Reverse((overrun_est_ms, 1, Ev::ArriveHead)));

            if include_cands {
                pq.push(Reverse((overrun_est_ms, 2, Ev::ArriveProbe)));
                for (i, c) in cands.iter().enumerate() {
                    let at = overrun_est_ms + (c.offset_ms % overrun_extra_ms.max(1));
                    pq.push(Reverse((at, 3, Ev::ArriveCand(i))));
                }
            }

            let handle_grants = |now: u64,
                                 eff: &[Effect],
                                 conn_actual_dur: &BTreeMap<u64, u64>,
                                 pq: &mut BinaryHeap<Reverse<(u64, u8, Ev)>>,
                                 head_start: &mut Option<u64>,
                                 probe_start: &mut Option<u64>| {
                for ef in eff {
                    if let Effect::Send {
                        conn,
                        frame: ServerFrame::GrantTask { .. },
                    } = ef
                    {
                        if conn.0 == head_conn {
                            *head_start = Some(now);
                        }
                        if conn.0 == probe_conn {
                            *probe_start = Some(now);
                        }
                        if let Some(&dur) = conn_actual_dur.get(&conn.0) {
                            pq.push(Reverse((now.saturating_add(dur), 0, Ev::Complete(conn.0))));
                        }
                    }
                }
            };

            while let Some(Reverse((now, _, ev))) = pq.pop() {
                match ev {
                    Ev::Complete(cid) => {
                        let e1 = push(
                            &mut state,
                            now,
                            WireKind::Frame { conn: ConnId(cid), frame: ClientFrame::Done },
                        );
                        handle_grants(now, &e1, &conn_actual_dur, &mut pq, &mut head_start, &mut probe_start);
                        let e2 = push(&mut state, now, WireKind::ConnClosed { conn: ConnId(cid) });
                        handle_grants(now, &e2, &conn_actual_dur, &mut pq, &mut head_start, &mut probe_start);
                    }
                    Ev::ArriveHead => {
                        push(&mut state, now, WireKind::ConnOpened { conn: ConnId(head_conn), peer: None, user: None });
                        let e = push(
                            &mut state,
                            now,
                            WireKind::Frame {
                                conn: ConnId(head_conn),
                                frame: simple_want(head_cpus, head_mem, 30_000, "g-head", "head"),
                            },
                        );
                        conn_actual_dur.insert(head_conn, 30_000);
                        handle_grants(now, &e, &conn_actual_dur, &mut pq, &mut head_start, &mut probe_start);
                    }
                    Ev::ArriveProbe => {
                        push(&mut state, now, WireKind::ConnOpened { conn: ConnId(probe_conn), peer: None, user: None });
                        conn_actual_dur.insert(probe_conn, probe_est);
                        let e = push(
                            &mut state,
                            now,
                            WireKind::Frame {
                                conn: ConnId(probe_conn),
                                frame: simple_want(1, 0, probe_est, "g-probe", "probe"),
                            },
                        );
                        handle_grants(now, &e, &conn_actual_dur, &mut pq, &mut head_start, &mut probe_start);
                    }
                    Ev::ArriveCand(i) => {
                        let cid = 5 + i as u64;
                        let c = &cands[i];
                        let cpus = c.cpus.min(free_cpus);
                        let mem = if mem_blocked { c.mem_mb.min(mem_budget - overrun_mem) } else { 0 };
                        let actual_dur = if c.est_ms > 0 { c.est_ms } else { horizon * 4 };
                        conn_actual_dur.insert(cid, actual_dur);
                        push(&mut state, now, WireKind::ConnOpened { conn: ConnId(cid), peer: None, user: None });
                        let e = push(
                            &mut state,
                            now,
                            WireKind::Frame {
                                conn: ConnId(cid),
                                frame: simple_want(
                                    cpus,
                                    mem,
                                    c.est_ms,
                                    &format!("g-cand-{i}"),
                                    &format!("cand-{i}"),
                                ),
                            },
                        );
                        handle_grants(now, &e, &conn_actual_dur, &mut pq, &mut head_start, &mut probe_start);
                    }
                }
            }

            (head_start.expect("head must eventually start"), probe_start)
        };

        let (head_no_bf, _) = run_sim(false);
        let (head_with_bf, probe_start) = run_sim(true);

        // Invariant 1: backfill admitted under the overrun rule never delays the head by more
        // than the horizon bound.
        prop_assert!(
            head_with_bf <= head_no_bf.saturating_add(horizon),
            "{:?}: head delayed by {} ms > bound {} ms (no_bf={}, with_bf={})",
            sched,
            head_with_bf.saturating_sub(head_no_bf),
            horizon,
            head_no_bf,
            head_with_bf
        );

        // Invariant 1b: when a known soon-finishing task F alone frees enough room for H before
        // the overrun horizon, backfill must not delay H past F's known completion.
        if opt_future_cpus.is_some()
            && !head_needs_both
            && !mem_blocked
            && future_rem_ms <= horizon
            && overrun_extra_ms >= future_rem_ms
        {
            prop_assert!(
                head_with_bf <= t_future_end,
                "{:?}: head started at {} past F's known completion {}",
                sched,
                head_with_bf,
                t_future_end
            );
        }

        // Invariant 2: when capacity exists behind an overrunning task (no shorter known blocker),
        // a short task within the bound starts immediately rather than waiting unboundedly for O.
        if opt_future_cpus.is_none() {
            prop_assert_eq!(
                probe_start,
                Some(overrun_est_ms),
                "{:?}: short probe starved behind overrunning task (extra={} ms)",
                sched,
                overrun_extra_ms
            );
        }
    }

    #[test]
    fn two_overrunning_tasks_never_coalesce_to_admit_long_backfill(
        sched_idx in 0usize..2,
        o1_cpus in 1usize..=4,
        o2_cpus in 1usize..=4,
        free_cpus in 1usize..=3,
        o1_est in 1_000u64..=20_000,
        o2_est in 1_000u64..=20_000,
        cand_cpus_raw in 1usize..=3,
        cand_unknown in any::<bool>(),
        cand_extra_ms in 1u64..=60_000,
        short_est_ms in 1u64..=crate::engine::schedule::OVERRUN_SHADOW_HORIZON_MS,
        same_group in any::<bool>(),
    ) {
        use crate::engine::schedule::OVERRUN_SHADOW_HORIZON_MS;

        let sched = [SchedMode::Easy, SchedMode::Group][sched_idx];
        let horizon = OVERRUN_SHADOW_HORIZON_MS;
        let pool = o1_cpus + o2_cpus + free_cpus;
        // O1 sorts first when o1_est <= o2_est (tie-broken by id 1 < 2), else O2 sorts first.
        let first_cpus = if o1_est <= o2_est { o1_cpus } else { o2_cpus };
        // Head needs free_cpus + first_cpus so the first overrun task alone fits it with 0 spare.
        let head_cpus = first_cpus + free_cpus;
        let cand_cpus = cand_cpus_raw.min(free_cpus);

        let mut cfg = EngineConfig::new(pool, 8_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let start_wall = 1_700_000_000_000u64;
        let mut s = EngineState::new(cfg, start_wall);
        let mut grants = BTreeMap::new();
        let mut seq = 0u64;

        let mut send = |s: &mut EngineState, mono_ms: u64, kind: WireKind| -> Vec<Effect> {
            seq += 1;
            let pkt = WirePacket {
                seq,
                batch_id: seq,
                mono_ms,
                wall_ms: start_wall + mono_ms,
                kind,
            };
            let eff = step(s, &pkt);
            assert_safety_invariants(s, &mut grants, &eff);
            eff
        };

        let granted = |eff: &[Effect], cid: u64| {
            eff.iter().any(|ef| matches!(
                ef,
                Effect::Send { conn, frame: ServerFrame::GrantTask { .. } } if conn.0 == cid
            ))
        };

        send(&mut s, 0, WireKind::ConnOpened { conn: ConnId(1), peer: None, user: None });
        send(
            &mut s,
            0,
            WireKind::Frame { conn: ConnId(1), frame: simple_want(o1_cpus, 0, o1_est, "g-o1", "o1") },
        );
        send(&mut s, 0, WireKind::ConnOpened { conn: ConnId(2), peer: None, user: None });
        send(
            &mut s,
            0,
            WireKind::Frame { conn: ConnId(2), frame: simple_want(o2_cpus, 0, o2_est, "g-o2", "o2") },
        );

        let now = o1_est.max(o2_est) + 1_000;
        let head_est = horizon + 120_000;
        send(&mut s, now, WireKind::ConnOpened { conn: ConnId(3), peer: None, user: None });
        let e_head = send(
            &mut s,
            now,
            WireKind::Frame {
                conn: ConnId(3),
                frame: simple_want(head_cpus, 0, head_est, "g-head", "head"),
            },
        );
        prop_assert!(!granted(&e_head, 3), "head must queue");

        let cand_group = if same_group { "g-head" } else { "g-cand" };
        let cand_est = if cand_unknown { 0 } else { horizon + cand_extra_ms };
        send(&mut s, now, WireKind::ConnOpened { conn: ConnId(4), peer: None, user: None });
        let e_long = send(
            &mut s,
            now,
            WireKind::Frame {
                conn: ConnId(4),
                frame: simple_want(cand_cpus, 0, cand_est, cand_group, "long"),
            },
        );
        prop_assert!(
            !granted(&e_long, 4),
            "{:?}: two overrunning tasks must not coalesce to admit long/unknown backfill",
            sched
        );

        send(&mut s, now, WireKind::ConnOpened { conn: ConnId(5), peer: None, user: None });
        let e_short = send(
            &mut s,
            now,
            WireKind::Frame {
                conn: ConnId(5),
                frame: simple_want(cand_cpus, 0, short_est_ms, "g-short", "short"),
            },
        );
        prop_assert!(
            granted(&e_short, 5),
            "{:?}: short task within overrun horizon must backfill",
            sched
        );
    }
}

#[test]
fn a_sliced_tasks_slots_lent_to_its_leases_stay_held_until_its_slice_is_empty() {
    // T1 (3 CPUs) lends 2 to lease L, run inside T1's slice. T1's wrapper dies: L dies in the
    // slice kill and settles first, but the slice may still hold processes until it reports
    // empty, so none of T1's 3 CPUs may go before then (ADR 0002 §4).
    let mut h = LeaseHarness::new(4);
    let (t1_pk, l_pk) = (proc_key(501, 1), proc_key(502, 2));
    let (t1_conn, t1) = h.open_task(t1_pk, 3, 3);
    h.run(WireKind::Frame {
        conn: t1_conn,
        frame: ClientFrame::KillHandle {
            slice: "nicely_501.slice".into(),
            cgroup: Some("/sys/fs/cgroup/nicely_501.slice".into()),
            refused: None,
        },
    });
    let (l_conn, _l) = h.open_lease(l_pk, 2, &[t1_pk]);
    assert_eq!(h.state.world.total_root_charge_mc(), 3_000);

    let closed = h.run(WireKind::ConnClosed { conn: t1_conn });
    let slice_op = closed
        .iter()
        .find_map(|e| match e {
            Effect::KillSlice { op, .. } => Some(*op),
            _ => None,
        })
        .expect("a slice kill");
    // Everything but the slice kill settles: the lease's kill, its FIFO, its tokens.
    let mut effects = closed;
    effects.extend(h.run(WireKind::ConnClosed { conn: l_conn }));
    while !effects.is_empty() {
        let mut next = Vec::new();
        for ef in effects {
            next.extend(match ef {
                Effect::Kill { op, target, .. } => h.run(WireKind::KillDone {
                    op,
                    target,
                    killed: true,
                }),
                Effect::RemoveFifo { op, lease } => h.run(WireKind::FifoRemoved { op, lease }),
                Effect::TakeTokens { op, lease, max } => {
                    h.run(WireKind::TokensTaken { op, lease, n: max })
                }
                Effect::PutTokens { op, lease, n } => h.run(WireKind::TokensPut { op, lease, n }),
                _ => Vec::new(),
            });
        }
        effects = next;
    }
    assert_eq!(
        h.state.world.total_root_charge_mc(),
        3_000,
        "the lease's slots went before its slice was empty"
    );

    h.run(WireKind::KillDone {
        op: slice_op,
        target: OwnerId::Task(t1),
        killed: true,
    });
    assert_eq!(h.state.world.total_root_charge_mc(), 0);
}
