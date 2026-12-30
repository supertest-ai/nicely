use super::*;
use crate::engine::effect::EventRecord;
use crate::engine::types::{
    BlockReason, ConnId, LeaseId, OwnerId, PriorityClass, ProcKey, RunId, SchedMode,
    TRACE_SCHEMA_VERSION, TaskId, UserId,
};
use crate::engine::wire::{
    ClientFrame, RawNested, ReqObservation, ServerFrame, WantFrame, WireKind,
};
use crate::engine::world::{ImplicitSlot, LeasePhase, PendingOp, TokenSource};
use crate::pool::{ChargeRule, Want};

fn make_pkt(seq: u64, mono_ms: u64, kind: WireKind) -> WirePacket {
    WirePacket {
        seq,
        batch_id: seq,
        mono_ms,
        wall_ms: 1_700_000_000_000 + mono_ms,
        kind,
    }
}

fn want_frame(min: usize, max: usize, class: PriorityClass, peak_mc: Option<u64>) -> ClientFrame {
    ClientFrame::Want(Box::new(WantFrame {
        want: Want {
            cpu_min: min,
            cpu_max: max,
            mem_per_worker: 0,
            mem_fixed: 0,
            mem_cap: None,
        },
        class,
        est_ms: 10_000,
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
        hist_peak_mc: peak_mc,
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

fn req_frame(
    want: usize,
    class: PriorityClass,
    peer: ProcKey,
    ancestors: Vec<ProcKey>,
) -> ClientFrame {
    ClientFrame::Req(ReqObservation {
        want,
        class,
        peer: Some(peer),
        peer_pgid: Some(peer.pid),
        ancestors,
        pgrp_leader_parent: None,
        mem_fixed_mb: 0,
        mem_per_worker_mb: 0,
        task: String::new(),
    })
}

fn send(state: &mut EngineState, seq: &mut u64, kind: WireKind) -> Vec<Effect> {
    *seq += 1;
    step(state, &make_pkt(*seq, *seq * 10, kind))
}

fn request(
    state: &mut EngineState,
    seq: &mut u64,
    conn: ConnId,
    peer: Option<ProcKey>,
    frame: ClientFrame,
) -> Vec<Effect> {
    request_as(state, seq, conn, peer, None, frame)
}

fn request_as(
    state: &mut EngineState,
    seq: &mut u64,
    conn: ConnId,
    peer: Option<ProcKey>,
    user: Option<UserId>,
    frame: ClientFrame,
) -> Vec<Effect> {
    send(state, seq, WireKind::ConnOpened { conn, peer, user });
    send(state, seq, WireKind::Frame { conn, frame })
}

fn lease_granted(effects: &[Effect], to: ConnId) -> bool {
    effects.iter().any(|e| {
        matches!(e, Effect::Send { conn, frame: ServerFrame::GrantLease { .. } } if *conn == to)
    })
}

#[test]
fn a_lease_borrows_only_from_a_running_task_of_its_own_user() {
    let mut cfg = EngineConfig::new(2, 8_000);
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    let (alice, bob) = (Some(UserId(1001)), Some(UserId(1002)));
    let task = ProcKey {
        pid: 10,
        start_time: 1,
    };
    let want = want_frame(2, 2, PriorityClass::Gate, None);
    request_as(&mut s, &mut seq, ConnId(1), Some(task), alice, want);

    let bobs = ProcKey {
        pid: 11,
        start_time: 2,
    };
    let req = req_frame(2, PriorityClass::Gate, bobs, vec![task]);
    let effects = request_as(&mut s, &mut seq, ConnId(2), Some(bobs), bob, req);
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(!lease_granted(&effects, ConnId(2)), "{effects:?}");

    let alices = ProcKey {
        pid: 12,
        start_time: 3,
    };
    let req = req_frame(1, PriorityClass::Gate, alices, vec![task]);
    let effects = request_as(&mut s, &mut seq, ConnId(3), Some(alices), alice, req);
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(lease_granted(&effects, ConnId(3)), "{effects:?}");

    let done = WireKind::Frame {
        conn: ConnId(1),
        frame: ClientFrame::Done,
    };
    send(&mut s, &mut seq, done);
    let after_done = ProcKey {
        pid: 13,
        start_time: 4,
    };
    let req = req_frame(1, PriorityClass::Gate, after_done, vec![task]);
    let effects = request_as(&mut s, &mut seq, ConnId(4), Some(after_done), alice, req);
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(!lease_granted(&effects, ConnId(4)), "{effects:?}");
}

#[test]
fn a_lease_never_borrows_from_another_users_lease() {
    let mut cfg = EngineConfig::new(2, 8_000);
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    let (alice, bob) = (Some(UserId(1001)), Some(UserId(1002)));
    let outer = ProcKey {
        pid: 10,
        start_time: 1,
    };
    let req = req_frame(2, PriorityClass::Gate, outer, vec![]);
    let effects = request_as(&mut s, &mut seq, ConnId(1), Some(outer), alice, req);
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(lease_granted(&effects, ConnId(1)), "{effects:?}");

    let bobs = ProcKey {
        pid: 11,
        start_time: 2,
    };
    let req = req_frame(1, PriorityClass::Gate, bobs, vec![outer]);
    let effects = request_as(&mut s, &mut seq, ConnId(2), Some(bobs), bob, req);
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(!lease_granted(&effects, ConnId(2)), "{effects:?}");

    let alices = ProcKey {
        pid: 12,
        start_time: 3,
    };
    let req = req_frame(1, PriorityClass::Gate, alices, vec![outer]);
    let effects = request_as(&mut s, &mut seq, ConnId(3), Some(alices), alice, req);
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(lease_granted(&effects, ConnId(3)), "{effects:?}");
}

#[test]
fn a_crashed_task_never_cancels_another_users_lease_that_runs_under_it() {
    let mut cfg = EngineConfig::new(4, 8_000);
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    let (alice, bob) = (Some(UserId(1001)), Some(UserId(1002)));
    let task = ProcKey {
        pid: 10,
        start_time: 1,
    };
    let want = want_frame(2, 2, PriorityClass::Gate, None);
    request_as(&mut s, &mut seq, ConnId(1), Some(task), alice, want);
    let bobs = ProcKey {
        pid: 11,
        start_time: 2,
    };
    let req = req_frame(2, PriorityClass::Gate, bobs, vec![task]);
    let effects = request_as(&mut s, &mut seq, ConnId(2), Some(bobs), bob, req);
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(lease_granted(&effects, ConnId(2)), "{effects:?}");
    let pgid = ClientFrame::Pgid {
        pgid: bobs.pid,
        leader_start_time: Some(bobs.start_time),
    };
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(2),
            frame: pgid,
        },
    );

    let effects = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    let bob_touched = effects.iter().any(|e| match e {
        Effect::Kill { pgid, .. } => *pgid == bobs.pid,
        Effect::Send { conn, .. } => *conn == ConnId(2),
        _ => false,
    });
    assert!(!bob_touched, "{effects:?}");
}

#[test]
fn a_lease_cancelled_before_its_pgid_arrives_is_killed_when_it_does() {
    let mut cfg = EngineConfig::new(4, 8_000);
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    let task = ProcKey {
        pid: 10,
        start_time: 1,
    };
    let want = want_frame(2, 2, PriorityClass::Gate, None);
    request(&mut s, &mut seq, ConnId(1), Some(task), want);
    let child = ProcKey {
        pid: 11,
        start_time: 2,
    };
    let req = req_frame(2, PriorityClass::Gate, child, vec![task]);
    let effects = request(&mut s, &mut seq, ConnId(2), Some(child), req);
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(lease_granted(&effects, ConnId(2)), "{effects:?}");

    let effects = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(
        s.world
            .leases
            .values()
            .any(|l| l.conn == ConnId(2) && l.cancelled)
    );

    let pgid = ClientFrame::Pgid {
        pgid: child.pid,
        leader_start_time: Some(child.start_time),
    };
    let effects = send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(2),
            frame: pgid,
        },
    );
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::Kill { pgid, .. } if *pgid == child.pid)),
        "{effects:?}"
    );
}

type RunStarted = (String, Option<UserId>);

fn run_starts_and_task_uids(effects: &[Effect]) -> (Vec<RunStarted>, Vec<Option<UserId>>) {
    let (mut runs, mut tasks) = (Vec::new(), Vec::new());
    for e in effects {
        if let Effect::Record { record } = e {
            match record.as_ref() {
                EventRecord::RunStart(r) => runs.push((r.group.clone(), r.uid)),
                EventRecord::Task(t) => tasks.push(t.uid),
                _ => {}
            }
        }
    }
    (runs, tasks)
}

#[test]
fn users_who_pick_the_same_group_get_runs_of_their_own_and_tasks_record_their_uid() {
    let mut s = EngineState::new(EngineConfig::new(8, 16_000), 1_700_000_000_000);
    let mut seq = 0;
    let (alice, bob) = (Some(UserId(1001)), Some(UserId(1002)));
    let mut ask = |s: &mut EngineState, conn: u64, user: Option<UserId>| {
        let conn = ConnId(conn);
        send(
            s,
            &mut seq,
            WireKind::ConnOpened {
                conn,
                peer: None,
                user,
            },
        );
        let frame = want_frame(1, 1, PriorityClass::Gate, None);
        run_starts_and_task_uids(&send(s, &mut seq, WireKind::Frame { conn, frame })).0
    };
    assert_eq!(ask(&mut s, 1, alice), [("g".to_string(), alice)]);
    assert_eq!(
        ask(&mut s, 2, bob),
        [("g".to_string(), bob)],
        "bob's own run"
    );
    assert!(
        ask(&mut s, 3, alice).is_empty(),
        "alice's second task joins her run"
    );
    assert_eq!(s.world.runs.len(), 2);

    let back: crate::engine::world::WorldState =
        serde_json::from_value(serde_json::to_value(&s.world).unwrap()).unwrap();
    assert_eq!(back.runs, s.world.runs);

    seq += 1;
    let closed = step(
        &mut s,
        &make_pkt(seq, seq * 10, WireKind::ConnClosed { conn: ConnId(2) }),
    );
    assert_eq!(run_starts_and_task_uids(&closed).1, [bob]);
}

#[test]
fn a_run_id_from_a_trace_before_users_is_its_group_alone() {
    let old: RunId = serde_json::from_str("\"4242\"").unwrap();
    assert_eq!(old, RunId::for_task(None, "4242", TaskId(1)));
    let scoped = RunId::for_task(Some(UserId(7)), "4242", TaskId(1));
    let back: RunId = serde_json::from_value(serde_json::to_value(&scoped).unwrap()).unwrap();
    assert_eq!(back, scoped);
}

#[test]
fn an_oom_watch_event_keeps_its_labels_when_the_wrapper_closes_in_the_same_batch() {
    let mut state = EngineState::new(EngineConfig::new(2, 4000), 1_700_000_000_000);
    let mut seq = 0;
    let conn = ConnId(1);
    let mut frame = want_frame(1, 1, PriorityClass::Gate, None);
    if let ClientFrame::Want(want) = &mut frame {
        want.task = "app:worker".into();
        want.run = "memory-check".into();
    }
    request(&mut state, &mut seq, conn, None, frame);
    let oom = make_pkt(
        seq + 1,
        30,
        WireKind::Frame {
            conn,
            frame: ClientFrame::Oom {
                grant_mb: 100,
                cap_mb: 356,
                peak_mb: 512,
            },
        },
    );
    let mut close = make_pkt(seq + 2, 30, WireKind::ConnClosed { conn });
    close.batch_id = oom.batch_id;

    let effects = step_batch(&mut state, &[oom, close]);
    let event = effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Publish { line } => serde_json::from_str::<serde_json::Value>(line).ok(),
            _ => None,
        })
        .find(|line| line["event"]["ev"] == "oom")
        .expect("the watcher receives the OOM event");
    assert_eq!(event["event"]["task"], "app:worker");
    assert_eq!(event["event"]["run"], "memory-check");
}

#[test]
fn a_run_counts_only_tasks_that_started() {
    let mut cfg = EngineConfig::new(1, 8_000);
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    for conn in [ConnId(1), ConnId(2)] {
        request(
            &mut s,
            &mut seq,
            conn,
            None,
            want_frame(1, 1, PriorityClass::Gate, None),
        );
    }
    send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    let effects = request(&mut s, &mut seq, ConnId(3), None, ClientFrame::Watch);
    let snapshot = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::StartWatch {
                initial_snapshot, ..
            } => Some(initial_snapshot),
            _ => None,
        })
        .expect("watch returns the completed count");
    assert_eq!(snapshot.runs[0].done, 1);
}

#[test]
fn a_crashed_wrapper_holds_cpu_and_memory_until_cancellation_settles() {
    for (cpus, memory) in [(1, 0), (2, 512)] {
        let mut cfg = EngineConfig::new(cpus, 512);
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0;
        let mut want = want_frame(1, 1, PriorityClass::Gate, None);
        if let ClientFrame::Want(want) = &mut want {
            want.want.mem_fixed = memory;
        }
        request(&mut s, &mut seq, ConnId(1), None, want.clone());
        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Pgid {
                    pgid: 100,
                    leader_start_time: None,
                },
            },
        );
        let waiting = request(&mut s, &mut seq, ConnId(2), None, want);
        let granted = |effects: &[Effect]| {
            effects.iter().any(|effect| {
                matches!(
                    effect,
                    Effect::Send {
                        conn: ConnId(2),
                        frame: ServerFrame::GrantTask { .. }
                    }
                )
            })
        };
        assert!(!granted(&waiting));
        let effects = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        let (op, target) = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::Kill { op, target, .. } => Some((*op, *target)),
                _ => None,
            })
            .expect("disconnect starts process group cancellation");
        assert!(
            !granted(&effects),
            "capacity is reserved while cancellation is pending"
        );
        let effects = send(
            &mut s,
            &mut seq,
            WireKind::KillDone {
                op,
                target,
                killed: true,
            },
        );
        assert!(granted(&effects), "settled cancellation releases capacity");
    }
}

#[test]
fn an_expired_group_starts_a_new_run_when_it_is_reused() {
    let mut s = EngineState::new(EngineConfig::new(1, 8_000), 1_700_000_000_000);
    let mut seq = 0;
    let want = want_frame(1, 1, PriorityClass::Gate, None);
    request(&mut s, &mut seq, ConnId(1), None, want.clone());
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    let tick = step(&mut s, &make_pkt(5, 601_000, WireKind::Tick));
    let op = tick
        .iter()
        .find_map(|effect| match effect {
            Effect::SampleMachine { op, .. } => Some(*op),
            _ => None,
        })
        .expect("idle runs are checked with a machine sample");
    step(
        &mut s,
        &make_pkt(
            6,
            601_000,
            WireKind::Sampled {
                op,
                sample: Box::new(crate::engine::wire::MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 0,
                    ours_mc: 0,
                    yielding_mc: 0,
                    per_root: vec![],
                    mem_avail_mb: 8_000,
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
                }),
            },
        ),
    );
    seq = 6;
    let effects = request(&mut s, &mut seq, ConnId(2), None, want);
    assert!(effects.iter().any(|effect| matches!(
        effect, Effect::Record { record } if matches!(record.as_ref(), EventRecord::RunStart(_))
    )));
}

#[test]
fn a_closing_task_owned_lease_keeps_its_slots_until_fifo_setup_settles() {
    let mut cfg = EngineConfig::new(3, 8_000);
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    let task = ProcKey {
        pid: 10,
        start_time: 1,
    };
    let first = ProcKey {
        pid: 11,
        start_time: 2,
    };
    let waiting = ProcKey {
        pid: 12,
        start_time: 3,
    };
    request(
        &mut s,
        &mut seq,
        ConnId(1),
        Some(task),
        want_frame(3, 3, PriorityClass::Gate, None),
    );
    let setup = request(
        &mut s,
        &mut seq,
        ConnId(2),
        Some(first),
        req_frame(3, PriorityClass::Gate, first, vec![task]),
    );
    let op = setup
        .iter()
        .find_map(|effect| match effect {
            Effect::MakeFifo { op, .. } => Some(*op),
            _ => None,
        })
        .expect("the first lease has its FIFO setup in flight");
    send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
    let effects = request(
        &mut s,
        &mut seq,
        ConnId(3),
        Some(waiting),
        req_frame(3, PriorityClass::Gate, waiting, vec![task]),
    );
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::MakeFifo { .. }))
    );
    let effects = send(
        &mut s,
        &mut seq,
        WireKind::OpFailed {
            op,
            error: "FIFO setup rolled back".into(),
        },
    );
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Send {
            conn: ConnId(3),
            frame: ServerFrame::GrantLease { tokens: 3, .. }
        }
    )));
}

#[test]
fn a_leases_fifo_is_the_one_its_own_connection_sent_even_when_admitted_later() {
    let mut s = EngineState::new(EngineConfig::new(3, 8_000), 1_700_000_000_000);
    let mut seq = 0;
    let made_for = |effects: &[Effect]| -> Vec<ConnId> {
        effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::MakeFifo { conn, .. } => Some(*conn),
                _ => None,
            })
            .collect()
    };
    let (a, b) = (
        ProcKey {
            pid: 21,
            start_time: 1,
        },
        ProcKey {
            pid: 22,
            start_time: 2,
        },
    );
    let first = request(
        &mut s,
        &mut seq,
        ConnId(5),
        Some(a),
        req_frame(3, PriorityClass::Gate, a, vec![]),
    );
    assert_eq!(made_for(&first), vec![ConnId(5)]);
    drive_fifo_effects(&mut s, &mut seq, first);
    let queued = request(
        &mut s,
        &mut seq,
        ConnId(9),
        Some(b),
        req_frame(3, PriorityClass::Gate, b, vec![]),
    );
    assert_eq!(made_for(&queued), vec![], "the pool is full");
    let closed = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(5) });
    let effects = drive_fifo_effects(&mut s, &mut seq, closed);
    assert_eq!(made_for(&effects), vec![ConnId(9)]);
}

fn drive_fifo_effects(state: &mut EngineState, seq: &mut u64, effects: Vec<Effect>) -> Vec<Effect> {
    let mut all = effects.clone();
    let mut queue = effects;
    while !queue.is_empty() {
        let mut next = Vec::new();
        for eff in queue {
            match eff {
                Effect::MakeFifo { op, lease, .. } => {
                    *seq += 1;
                    let p = make_pkt(*seq, *seq * 10, WireKind::FifoMade { op, lease });
                    next.extend(step(state, &p));
                }
                Effect::PutTokens { op, lease, n } => {
                    *seq += 1;
                    let p = make_pkt(*seq, *seq * 10, WireKind::TokensPut { op, lease, n });
                    next.extend(step(state, &p));
                }
                Effect::RemoveFifo { op, lease, .. } => {
                    *seq += 1;
                    let p = make_pkt(*seq, *seq * 10, WireKind::FifoRemoved { op, lease });
                    next.extend(step(state, &p));
                }
                _ => {}
            }
        }
        all.extend(next.clone());
        queue = next;
    }
    all
}

fn granted_nested_fifo_chain() -> (EngineState, u64) {
    let mut cfg = EngineConfig::new(4, 8_000);
    cfg.reserve = 0;
    let mut state = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    let mut ancestors = Vec::new();
    for (id, width) in [(1, 4), (2, 3), (3, 3)] {
        let peer = ProcKey {
            pid: 10 + id as i32,
            start_time: id,
        };
        let effects = request(
            &mut state,
            &mut seq,
            ConnId(id),
            Some(peer),
            req_frame(width, PriorityClass::Gate, peer, ancestors.clone()),
        );
        ancestors.insert(0, peer);
        let effects = drive_fifo_effects(&mut state, &mut seq, effects);
        if id > 1 {
            let (op, lease, max) = effects
                .iter()
                .find_map(|effect| match effect {
                    Effect::TakeTokens { op, lease, max } if *lease == LeaseId(id - 1) => {
                        Some((*op, *lease, *max))
                    }
                    _ => None,
                })
                .expect("the parent lends its FIFO tokens");
            let effects = send(
                &mut state,
                &mut seq,
                WireKind::TokensTaken { op, lease, n: max },
            );
            drive_fifo_effects(&mut state, &mut seq, effects);
        }
    }
    (state, seq)
}

fn remove_lease_fifo(state: &mut EngineState, seq: &mut u64, owner: ConnId) -> Vec<Effect> {
    let effects = send(
        state,
        seq,
        WireKind::Frame {
            conn: owner,
            frame: ClientFrame::Done,
        },
    );
    let (op, lease) = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::RemoveFifo { op, lease, .. } => Some((*op, *lease)),
            _ => None,
        })
        .expect("the lease closes its FIFO");
    send(state, seq, WireKind::FifoRemoved { op, lease })
}

#[test]
fn returned_nested_tokens_reach_the_live_ancestor_when_the_intermediate_closes() {
    let (mut state, mut seq) = granted_nested_fifo_chain();
    let effects = remove_lease_fifo(&mut state, &mut seq, ConnId(3));
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::PutTokens {
                op,
                lease: LeaseId(2),
                n: 2,
            } => Some(*op),
            _ => None,
        })
        .expect("the grandchild returns both explicit tokens");
    let closing = send(
        &mut state,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Done,
        },
    );
    send(
        &mut state,
        &mut seq,
        WireKind::TokensPut {
            op,
            lease: LeaseId(2),
            n: 0,
        },
    );
    let effects = drive_fifo_effects(&mut state, &mut seq, closing);
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::PutTokens {
            lease: LeaseId(1),
            n: 2,
            ..
        }
    )));
}

#[test]
fn returned_nested_tokens_fund_the_waiting_task_before_refilling_a_fifo() {
    let (mut state, mut seq) = granted_nested_fifo_chain();
    let task = ConnId(4);
    let waiting = request(
        &mut state,
        &mut seq,
        task,
        None,
        want_frame(1, 1, PriorityClass::Gate, None),
    );
    let granted =
        |effects: &[Effect]| {
            effects.iter().any(|effect| matches!(
        effect, Effect::Send { conn, frame: ServerFrame::GrantTask { .. } } if *conn == task
    ))
        };
    assert!(!granted(&waiting));
    let effects = remove_lease_fifo(&mut state, &mut seq, ConnId(3));
    assert!(granted(&effects), "{effects:?}");
}

#[test]
fn a_cancelled_lease_cannot_return_fifo_tokens_before_its_kill_settles() {
    let (mut state, mut seq) = granted_nested_fifo_chain();
    let conn = ConnId(3);
    send(
        &mut state,
        &mut seq,
        WireKind::Frame {
            conn,
            frame: ClientFrame::Pgid {
                pgid: 103,
                leader_start_time: None,
            },
        },
    );
    let effects = send(&mut state, &mut seq, WireKind::ConnClosed { conn });
    let kill = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::Kill {
                op,
                target: OwnerId::Lease(LeaseId(3)),
                ..
            } => Some(*op),
            _ => None,
        })
        .expect("the crashed lease has a pending process cancellation");
    let remove = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::RemoveFifo {
                op,
                lease: LeaseId(3),
                ..
            } => Some(*op),
            _ => None,
        })
        .expect("the crashed lease closes its FIFO");
    let returned = |effects: &[Effect]| {
        effects.iter().any(|effect| {
            matches!(
                effect,
                Effect::PutTokens {
                    lease: LeaseId(2),
                    n: 2,
                    ..
                }
            )
        })
    };
    let effects = send(
        &mut state,
        &mut seq,
        WireKind::FifoRemoved {
            op: remove,
            lease: LeaseId(3),
        },
    );
    assert!(!returned(&effects));
    let effects = send(
        &mut state,
        &mut seq,
        WireKind::KillDone {
            op: kill,
            target: OwnerId::Lease(LeaseId(3)),
            killed: true,
        },
    );
    assert!(returned(&effects));
}

#[test]
fn reclaiming_a_descendant_token_does_not_charge_the_survivor_for_it() {
    let (mut state, mut seq) = granted_nested_fifo_chain();
    let effects = request(
        &mut state,
        &mut seq,
        ConnId(4),
        None,
        want_frame(2, 2, PriorityClass::Gate, None),
    );
    let (op, lease) = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::TakeTokens {
                op,
                lease: LeaseId(3),
                ..
            } => Some((*op, LeaseId(3))),
            _ => None,
        })
        .expect("the waiting task causes a reclaim from the grandchild");
    send(
        &mut state,
        &mut seq,
        WireKind::TokensTaken { op, lease, n: 1 },
    );
    let effects = remove_lease_fifo(&mut state, &mut seq, ConnId(1));
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Send {
            conn: ConnId(4),
            frame: ServerFrame::GrantTask { cpus: 2, .. }
        }
    )));
}

#[test]
fn a_batch_with_two_available_slots_opens_a_waiting_child_once() {
    let mut cfg = EngineConfig::new(2, 8_000);
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    let parent = ProcKey {
        pid: 10,
        start_time: 1,
    };
    for (id, peer, width, ancestors) in [
        (1, parent, 2, vec![]),
        (
            2,
            ProcKey {
                pid: 11,
                start_time: 2,
            },
            1,
            vec![parent],
        ),
    ] {
        let effects = request(
            &mut s,
            &mut seq,
            ConnId(id),
            Some(peer),
            req_frame(width, PriorityClass::Gate, peer, ancestors),
        );
        drive_fifo_effects(&mut s, &mut seq, effects);
    }
    let child = ProcKey {
        pid: 12,
        start_time: 3,
    };
    let waiting = request(
        &mut s,
        &mut seq,
        ConnId(3),
        Some(child),
        req_frame(1, PriorityClass::Gate, child, vec![parent]),
    );
    let take = waiting
        .iter()
        .find_map(|effect| match effect {
            Effect::TakeTokens {
                op,
                lease: LeaseId(1),
                max: 1,
            } => Some(*op),
            _ => None,
        })
        .expect("a byte is in flight to fund the waiting child");
    let closing = send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Done,
        },
    );
    let remove = closing
        .iter()
        .find_map(|effect| match effect {
            Effect::RemoveFifo {
                op,
                lease: LeaseId(2),
                ..
            } => Some(*op),
            _ => None,
        })
        .expect("the first child's FIFO is being removed");
    let first = make_pkt(
        seq + 1,
        seq * 10 + 10,
        WireKind::FifoRemoved {
            op: remove,
            lease: LeaseId(2),
        },
    );
    let mut second = make_pkt(
        seq + 2,
        first.mono_ms,
        WireKind::TokensTaken {
            op: take,
            lease: LeaseId(1),
            n: 1,
        },
    );
    second.batch_id = first.batch_id;
    let effects = step_batch(&mut s, &[first, second]);
    assert_eq!(
        effects
            .iter()
            .filter(|effect| matches!(effect, Effect::MakeFifo { .. }))
            .count(),
        1
    );
}

#[test]
fn nested_one_token_chain_never_deadlocks_and_conserves_charge() {
    let mut cfg = EngineConfig::new(1, 8_000);
    cfg.sched = SchedMode::Easy;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    let p_key = ProcKey {
        pid: 1,
        start_time: 10,
    };
    let c_key = ProcKey {
        pid: 2,
        start_time: 20,
    };
    let g_key = ProcKey {
        pid: 3,
        start_time: 30,
    };

    seq += 1;
    let _ = step(
        &mut s,
        &make_pkt(
            seq,
            10,
            WireKind::ConnOpened {
                conn: ConnId(1),
                peer: Some(p_key),
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            20,
            WireKind::Frame {
                conn: ConnId(1),
                frame: req_frame(1, PriorityClass::Gate, p_key, vec![]),
            },
        ),
    );
    let all = drive_fifo_effects(&mut s, &mut seq, e);
    assert!(all.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(1),
            frame: ServerFrame::GrantLease { tokens: 1, .. }
        }
    )));
    assert_eq!(s.world.total_root_charge_mc(), 1_000);

    seq += 1;
    let _ = step(
        &mut s,
        &make_pkt(
            seq,
            30,
            WireKind::ConnOpened {
                conn: ConnId(2),
                peer: Some(c_key),
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            40,
            WireKind::Frame {
                conn: ConnId(2),
                frame: req_frame(1, PriorityClass::Gate, c_key, vec![p_key]),
            },
        ),
    );
    let all = drive_fifo_effects(&mut s, &mut seq, e);
    assert!(all.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(2),
            frame: ServerFrame::GrantLease { tokens: 1, .. }
        }
    )));
    assert_eq!(s.world.total_root_charge_mc(), 1_000);
    assert_eq!(
        s.world.leases[&LeaseId(1)].implicit,
        ImplicitSlot::LentTo(LeaseId(2))
    );

    seq += 1;
    let _ = step(
        &mut s,
        &make_pkt(
            seq,
            50,
            WireKind::ConnOpened {
                conn: ConnId(3),
                peer: Some(g_key),
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            60,
            WireKind::Frame {
                conn: ConnId(3),
                frame: req_frame(1, PriorityClass::Gate, g_key, vec![c_key, p_key]),
            },
        ),
    );
    let all = drive_fifo_effects(&mut s, &mut seq, e);
    assert!(all.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(3),
            frame: ServerFrame::GrantLease { tokens: 1, .. }
        }
    )));
    assert_eq!(s.world.total_root_charge_mc(), 1_000);

    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            70,
            WireKind::Frame {
                conn: ConnId(2),
                frame: ClientFrame::Done,
            },
        ),
    );
    let _ = drive_fifo_effects(&mut s, &mut seq, e);
    assert_eq!(
        s.world.leases[&LeaseId(1)].implicit,
        ImplicitSlot::LentTo(LeaseId(3))
    );
    assert_eq!(
        s.world.leases[&LeaseId(3)].owner,
        Some(OwnerId::Lease(LeaseId(1)))
    );
    assert_eq!(s.world.total_root_charge_mc(), 1_000);

    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            80,
            WireKind::Frame {
                conn: ConnId(3),
                frame: ClientFrame::Done,
            },
        ),
    );
    assert!(!e.iter().any(|ef| matches!(
        ef,
        Effect::PutTokens {
            lease: LeaseId(1),
            ..
        }
    )));
    let _ = drive_fifo_effects(&mut s, &mut seq, e);
    assert_eq!(s.world.leases[&LeaseId(1)].implicit, ImplicitSlot::SelfHeld);
}

#[test]
fn rolling_nested_children_never_starve_a_queued_two_cpu_gate() {
    let mut cfg = EngineConfig::new(3, 8_000);
    cfg.sched = SchedMode::Easy;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let p_key = ProcKey {
        pid: 10,
        start_time: 1,
    };
    let c1_key = ProcKey {
        pid: 11,
        start_time: 2,
    };
    let c2_key = ProcKey {
        pid: 12,
        start_time: 3,
    };

    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            10,
            WireKind::ConnOpened {
                conn: ConnId(1),
                peer: Some(p_key),
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            20,
            WireKind::Frame {
                conn: ConnId(1),
                frame: req_frame(1, PriorityClass::Gate, p_key, vec![]),
            },
        ),
    );
    drive_fifo_effects(&mut s, &mut seq, e);

    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            30,
            WireKind::ConnOpened {
                conn: ConnId(2),
                peer: Some(c1_key),
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            40,
            WireKind::Frame {
                conn: ConnId(2),
                frame: req_frame(1, PriorityClass::Gate, c1_key, vec![p_key]),
            },
        ),
    );
    drive_fifo_effects(&mut s, &mut seq, e);

    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            50,
            WireKind::ConnOpened {
                conn: ConnId(3),
                peer: Some(c2_key),
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            60,
            WireKind::Frame {
                conn: ConnId(3),
                frame: req_frame(1, PriorityClass::Gate, c2_key, vec![p_key]),
            },
        ),
    );
    drive_fifo_effects(&mut s, &mut seq, e);
    assert_eq!(s.world.free_mc(), 2_000);

    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            70,
            WireKind::ConnOpened {
                conn: ConnId(4),
                peer: None,
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            80,
            WireKind::Frame {
                conn: ConnId(4),
                frame: want_frame(2, 2, PriorityClass::Gate, None),
            },
        ),
    );
    assert!(e.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(4),
            frame: ServerFrame::GrantTask { cpus: 2, .. }
        }
    )));
}

#[test]
fn orphan_promotion_from_fractional_task_backs_charge_at_lend_time_and_never_inflates_on_exit() {
    let mut cfg = EngineConfig::new(2, 8_000);
    cfg.sched = SchedMode::Easy;
    cfg.charge_rule = ChargeRule::V1Peak;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let t_key = ProcKey {
        pid: 100,
        start_time: 5,
    };
    let l_key = ProcKey {
        pid: 101,
        start_time: 6,
    };

    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            10,
            WireKind::ConnOpened {
                conn: ConnId(1),
                peer: Some(t_key),
                user: None,
            },
        ),
    );
    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            20,
            WireKind::Frame {
                conn: ConnId(1),
                frame: want_frame(2, 2, PriorityClass::Gate, Some(50)),
            },
        ),
    );
    assert_eq!(s.world.tasks[&TaskId(1)].charge_mc, 50);

    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            30,
            WireKind::ConnOpened {
                conn: ConnId(2),
                peer: Some(l_key),
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            40,
            WireKind::Frame {
                conn: ConnId(2),
                frame: req_frame(2, PriorityClass::Gate, l_key, vec![t_key]),
            },
        ),
    );
    drive_fifo_effects(&mut s, &mut seq, e);
    let charge_before_exit = s.world.total_root_charge_mc();
    assert_eq!(charge_before_exit, 2_000);

    seq += 1;
    step(
        &mut s,
        &make_pkt(seq, 50, WireKind::ConnClosed { conn: ConnId(1) }),
    );
    let charge_after_exit = s.world.total_root_charge_mc();
    assert!(charge_after_exit <= charge_before_exit);
    assert_eq!(charge_after_exit, 2_000);
    assert_eq!(s.world.leases[&LeaseId(1)].owner, None);
}

#[test]
fn root_promotion_rebases_pending_put_to_pool_root_and_releases_unwritten_byte() {
    let mut cfg = EngineConfig::new(4, 8_000);
    cfg.sched = SchedMode::Easy;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let p_key = ProcKey {
        pid: 10,
        start_time: 1,
    };
    let g_key = ProcKey {
        pid: 11,
        start_time: 2,
    };

    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            10,
            WireKind::ConnOpened {
                conn: ConnId(1),
                peer: Some(p_key),
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            20,
            WireKind::Frame {
                conn: ConnId(1),
                frame: req_frame(3, PriorityClass::Gate, p_key, vec![]),
            },
        ),
    );
    drive_fifo_effects(&mut s, &mut seq, e);

    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            30,
            WireKind::ConnOpened {
                conn: ConnId(2),
                peer: Some(g_key),
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            40,
            WireKind::Frame {
                conn: ConnId(2),
                frame: req_frame(3, PriorityClass::Gate, g_key, vec![p_key]),
            },
        ),
    );
    let _ = drive_fifo_effects(&mut s, &mut seq, e);
    let put_op = s.world.alloc_op();
    s.world.pending_ops.insert(
        put_op,
        PendingOp::PutTokens {
            target: LeaseId(2),
            source: TokenSource::BorrowedFrom(OwnerId::Lease(LeaseId(1))),
            requested: 2,
            is_initial_setup: false,
        },
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            50,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        ),
    );
    drive_fifo_effects(&mut s, &mut seq, e);
    assert_eq!(s.world.leases[&LeaseId(2)].owner, None);
    assert_eq!(s.world.leases[&LeaseId(2)].root_charge_mc, 3_000);
    assert!(matches!(
        s.world.pending_ops.get(&put_op),
        Some(PendingOp::PutTokens {
            source: TokenSource::PoolRoot(LeaseId(2)),
            ..
        })
    ));

    seq += 1;
    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            55,
            WireKind::ConnOpened {
                conn: ConnId(3),
                peer: None,
                user: None,
            },
        ),
    );
    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            56,
            WireKind::Frame {
                conn: ConnId(3),
                frame: want_frame(1, 1, PriorityClass::Gate, None),
            },
        ),
    );
    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            57,
            WireKind::ConnOpened {
                conn: ConnId(4),
                peer: None,
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            58,
            WireKind::Frame {
                conn: ConnId(4),
                frame: want_frame(1, 1, PriorityClass::Gate, None),
            },
        ),
    );
    assert!(!e.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(4),
            frame: ServerFrame::GrantTask { .. }
        }
    )));

    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            60,
            WireKind::TokensPut {
                op: put_op,
                lease: LeaseId(2),
                n: 1,
            },
        ),
    );
    assert_eq!(s.world.leases[&LeaseId(2)].issued_explicit, 1);
    assert_eq!(s.world.leases[&LeaseId(2)].root_charge_mc, 2_000);
    assert!(e.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(4),
            frame: ServerFrame::GrantTask { cpus: 1, .. }
        }
    )));
}

#[test]
fn nested_lease_keeps_pending_tokens_reserved_when_its_owners_finish() {
    let mut cfg = EngineConfig::new(3, 8_000);
    cfg.sched = SchedMode::Fifo;
    let mut state = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    let task = ProcKey {
        pid: 10,
        start_time: 1,
    };
    let parent = ProcKey {
        pid: 11,
        start_time: 2,
    };
    let child = ProcKey {
        pid: 12,
        start_time: 3,
    };
    let send = |state: &mut EngineState, seq: &mut u64, kind| {
        *seq += 1;
        step(state, &make_pkt(*seq, *seq * 10, kind))
    };
    let connect = |state: &mut EngineState, seq: &mut u64, conn, peer, frame| {
        send(
            state,
            seq,
            WireKind::ConnOpened {
                conn,
                peer,
                user: None,
            },
        );
        send(state, seq, WireKind::Frame { conn, frame })
    };
    connect(
        &mut state,
        &mut seq,
        ConnId(1),
        Some(task),
        want_frame(3, 3, PriorityClass::Gate, None),
    );
    let effects = connect(
        &mut state,
        &mut seq,
        ConnId(2),
        Some(parent),
        req_frame(3, PriorityClass::Gate, parent, vec![task]),
    );
    drive_fifo_effects(&mut state, &mut seq, effects);
    let effects = connect(
        &mut state,
        &mut seq,
        ConnId(3),
        Some(child),
        req_frame(3, PriorityClass::Gate, child, vec![parent, task]),
    );
    drive_fifo_effects(&mut state, &mut seq, effects.clone());
    let (op, lease, n) = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::TakeTokens { op, lease, max } => Some((*op, *lease, *max)),
            _ => None,
        })
        .expect("parent lends tokens to the child");
    let effects = send(&mut state, &mut seq, WireKind::TokensTaken { op, lease, n });
    let (op, lease) = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::PutTokens { op, lease, n: 2 } => Some((*op, *lease)),
            _ => None,
        })
        .expect("child has two FIFO tokens in flight");

    let effects = send(
        &mut state,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Done,
        },
    );
    drive_fifo_effects(&mut state, &mut seq, effects);
    send(
        &mut state,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    send(
        &mut state,
        &mut seq,
        WireKind::ConnClosed { conn: ConnId(1) },
    );
    let effects = connect(
        &mut state,
        &mut seq,
        ConnId(4),
        None,
        want_frame(1, 1, PriorityClass::Gate, None),
    );
    let grants_waiter = |effects: &[Effect]| {
        effects.iter().any(|effect| {
            matches!(
                effect,
                Effect::Send {
                    conn: ConnId(4),
                    frame: ServerFrame::GrantTask { .. }
                }
            )
        })
    };
    assert!(
        !grants_waiter(&effects),
        "in-flight tokens still reserve both slots"
    );

    let effects = send(
        &mut state,
        &mut seq,
        WireKind::TokensPut {
            op,
            lease: LeaseId(1),
            n: 1,
        },
    );
    assert!(
        !grants_waiter(&effects),
        "the retired parent's reply cannot free a slot"
    );

    let effects = send(
        &mut state,
        &mut seq,
        WireKind::TokensPut { op, lease, n: 1 },
    );
    assert!(
        grants_waiter(&effects),
        "the unwritten token frees one slot"
    );
}

#[test]
fn eof_after_fifo_made_before_grant_suppresses_grant_and_holds_through_put_failed_and_remove() {
    for remove_fails in [false, true] {
        let mut cfg = EngineConfig::new(2, 8_000);
        cfg.sched = SchedMode::Fifo;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        step(
            &mut s,
            &make_pkt(
                1,
                10,
                WireKind::ConnOpened {
                    conn: ConnId(1),
                    peer: None,
                    user: None,
                },
            ),
        );
        let e1 = step(
            &mut s,
            &make_pkt(
                2,
                20,
                WireKind::Frame {
                    conn: ConnId(1),
                    frame: req_frame(
                        2,
                        PriorityClass::Gate,
                        ProcKey {
                            pid: 5,
                            start_time: 1,
                        },
                        vec![],
                    ),
                },
            ),
        );
        let mk_op = e1
            .iter()
            .find_map(|ef| match ef {
                Effect::MakeFifo { op, .. } => Some(*op),
                _ => None,
            })
            .unwrap();
        let e2 = step(
            &mut s,
            &make_pkt(
                3,
                30,
                WireKind::FifoMade {
                    op: mk_op,
                    lease: LeaseId(1),
                },
            ),
        );
        let put_op = e2
            .iter()
            .find_map(|ef| match ef {
                Effect::PutTokens { op, .. } => Some(*op),
                _ => None,
            })
            .unwrap();
        assert!(matches!(
            s.world.leases[&LeaseId(1)].phase,
            LeasePhase::SetupPut { .. }
        ));

        let e3 = step(
            &mut s,
            &make_pkt(4, 40, WireKind::ConnClosed { conn: ConnId(1) }),
        );
        assert!(!e3.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                frame: ServerFrame::GrantLease { .. },
                ..
            }
        )));
        let rm_op = e3
            .iter()
            .find_map(|ef| match ef {
                Effect::RemoveFifo { op, .. } => Some(*op),
                _ => None,
            })
            .unwrap();
        assert_eq!(s.world.total_root_charge_mc(), 2_000);

        let e4 = step(
            &mut s,
            &make_pkt(
                5,
                50,
                WireKind::OpFailed {
                    op: put_op,
                    error: "EPIPE".into(),
                },
            ),
        );
        assert!(!e4.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                frame: ServerFrame::GrantLease { .. },
                ..
            }
        )));
        assert_eq!(s.world.total_root_charge_mc(), 2_000);

        let removed = if remove_fails {
            WireKind::OpFailed {
                op: rm_op,
                error: "ENOENT".into(),
            }
        } else {
            WireKind::FifoRemoved {
                op: rm_op,
                lease: LeaseId(1),
            }
        };
        step(&mut s, &make_pkt(6, 60, removed));
        assert!(s.world.leases.is_empty(), "remove_fails={remove_fails}");
        assert_eq!(s.world.total_root_charge_mc(), 0);
    }
}

#[test]
fn a_fifo_made_after_its_lease_closed_or_its_op_settled_is_removed() {
    let mut s = EngineState::new(EngineConfig::new(2, 8_000), 1_700_000_000_000);
    let mut seq = 0;
    let peer = ProcKey {
        pid: 5,
        start_time: 1,
    };
    let req = req_frame(2, PriorityClass::Gate, peer, vec![]);
    let effects = request(&mut s, &mut seq, ConnId(1), Some(peer), req);
    let mk_op = effects
        .iter()
        .find_map(|ef| match ef {
            Effect::MakeFifo { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });

    let removes = |effects: &[Effect]| {
        effects
            .iter()
            .filter_map(|ef| match ef {
                Effect::RemoveFifo { op, lease } => Some((*op, *lease)),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let made = WireKind::FifoMade {
        op: mk_op,
        lease: LeaseId(1),
    };
    let effects = send(&mut s, &mut seq, made.clone());
    assert!(!lease_granted(&effects, ConnId(1)), "{effects:?}");
    let [(rm_op, LeaseId(1))] = removes(&effects)[..] else {
        panic!("{effects:?}");
    };
    let removed = WireKind::FifoRemoved {
        op: rm_op,
        lease: LeaseId(1),
    };
    send(&mut s, &mut seq, removed);
    assert!(s.world.leases.is_empty());
    assert_eq!(s.world.total_root_charge_mc(), 0);

    let effects = send(&mut s, &mut seq, made);
    assert!(
        matches!(removes(&effects)[..], [(_, LeaseId(1))]),
        "{effects:?}"
    );
}

#[test]
fn a_pending_retire_leaves_once_at_a_time_and_retries_on_the_next_fact_after_busy() {
    let mut s = EngineState::new(EngineConfig::new(2, 8_000), 1_700_000_000_000);
    let mut seq = 0;
    let leaves = |effects: &[Effect]| {
        effects
            .iter()
            .filter_map(|ef| match ef {
                Effect::Leave { op, .. } => Some(*op),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let effects = request(
        &mut s,
        &mut seq,
        ConnId(1),
        None,
        ClientFrame::RetireWhenIdle,
    );
    let [op] = leaves(&effects)[..] else {
        panic!("{effects:?}");
    };
    assert!(leaves(&send(&mut s, &mut seq, WireKind::Tick)).is_empty());

    let busy = WireKind::LeaveResult {
        op,
        outcome: crate::engine::wire::LeaveOutcome::Busy,
    };
    assert!(leaves(&send(&mut s, &mut seq, busy)).is_empty());
    assert_eq!(leaves(&send(&mut s, &mut seq, WireKind::Tick)).len(), 1);
}

#[test]
fn under_fifo_a_running_lease_does_not_grow_while_the_head_waits() {
    let mut cfg = EngineConfig::new(4, 8_000);
    cfg.sched = SchedMode::Fifo;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    let first = want_frame(2, 2, PriorityClass::Gate, None);
    assert!(task_granted(
        &request(&mut s, &mut seq, ConnId(1), None, first),
        ConnId(1)
    ));
    let peer = ProcKey {
        pid: 20,
        start_time: 1,
    };
    let req = req_frame(4, PriorityClass::Gate, peer, vec![]);
    let effects = request(&mut s, &mut seq, ConnId(2), Some(peer), req);
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(lease_granted(&effects, ConnId(2)), "{effects:?}");
    let head = want_frame(3, 3, PriorityClass::Gate, None);
    assert!(!task_granted(
        &request(&mut s, &mut seq, ConnId(3), None, head),
        ConnId(3)
    ));

    let done = WireKind::Frame {
        conn: ConnId(1),
        frame: ClientFrame::Done,
    };
    send(&mut s, &mut seq, done);
    let effects = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    assert!(
        !effects.iter().any(|e| matches!(
            e,
            Effect::PutTokens {
                lease: LeaseId(1),
                ..
            }
        )),
        "{effects:?}"
    );
}

#[test]
fn a_waiting_low_weight_lease_reclaims_a_token_from_a_heavier_running_lease() {
    let mut cfg = EngineConfig::new(2, 8_000);
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;
    let (a, b) = (
        ProcKey {
            pid: 20,
            start_time: 1,
        },
        ProcKey {
            pid: 21,
            start_time: 1,
        },
    );
    let req = req_frame(2, PriorityClass::Interactive, a, vec![]);
    let effects = request(&mut s, &mut seq, ConnId(1), Some(a), req);
    let effects = drive_fifo_effects(&mut s, &mut seq, effects);
    assert!(lease_granted(&effects, ConnId(1)), "{effects:?}");

    let req = req_frame(1, PriorityClass::Background, b, vec![]);
    let effects = request(&mut s, &mut seq, ConnId(2), Some(b), req);
    assert!(
        effects.iter().any(|e| matches!(
            e,
            Effect::TakeTokens {
                lease: LeaseId(1),
                ..
            }
        )),
        "{effects:?}"
    );
}

#[test]
fn nested_record_serializes_as_kind_task_with_explicit_nulls_and_replay_matches_byte_for_byte() {
    let cfg = EngineConfig::new(4, 8_000);
    let header = ServerStartHeader {
        trace_schema_version: TRACE_SCHEMA_VERSION,
        scheduler_version: cfg.version.clone(),
        charge_rule: cfg.charge_rule,
        start_wall_ms: 1_700_000_000_000,
        config: cfg,
    };
    let mut fields = serde_json::Map::new();
    fields.insert("task".into(), "inner".into());
    fields.insert("parent".into(), "outer".into());
    fields.insert("t".into(), 0.into());
    fields.insert("kind".into(), "sample".into());
    fields.insert("uid".into(), 0.into());

    let packets = vec![
        make_pkt(
            1,
            10,
            WireKind::ConnOpened {
                conn: ConnId(1),
                peer: None,
                user: Some(UserId(1001)),
            },
        ),
        make_pkt(
            2,
            20,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Nested {
                    record: RawNested { fields },
                },
            },
        ),
        make_pkt(
            3,
            30,
            WireKind::Frame {
                conn: ConnId(1),
                frame: want_frame(1, 2, PriorityClass::Gate, None),
            },
        ),
        make_pkt(4, 40, WireKind::ConnClosed { conn: ConnId(1) }),
    ];

    let (_s1, out1) = replay(&header, &packets);
    let (_s2, out2) = replay(&header, &packets);
    assert_eq!(
        serde_json::to_string(&out1).unwrap(),
        serde_json::to_string(&out2).unwrap()
    );

    let nested_json = out1[1]
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } if matches!(record.as_ref(), EventRecord::NestedTask(_)) => {
                Some(serde_json::to_value(record).unwrap())
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(nested_json["kind"], "task");
    assert_eq!(nested_json["t"], 1_700_000_000_020u64);
    assert_eq!(nested_json["parent"], "outer");
    assert_eq!(
        nested_json["uid"], 1001,
        "the connection's uid, not the one reported"
    );
    assert!(nested_json.as_object().unwrap().contains_key("cap_reason"));
    assert!(nested_json["cap_reason"].is_null());
}

#[test]
fn queue_aware_growth_waits_for_consecutive_cpu_headroom_then_admits_a_task() {
    for (enabled, sched, capped) in [
        (false, SchedMode::Group, false),
        (true, SchedMode::Group, false),
        (true, SchedMode::Group, true),
        (true, SchedMode::Fifo, false),
    ] {
        let (nominal, floor, competing, reserve, holders, width, class) = match sched {
            SchedMode::Fifo => (16, 8, 7, 2, 1, 10, PriorityClass::Interactive),
            _ => (14, 7, 6, 0, 7, 1, PriorityClass::Gate),
        };
        let waiting = ConnId(holders + 1);
        let requested_width = if capped { 14 } else { width };
        let granted_width = if capped { 8 } else { width };
        let mut cfg = EngineConfig::new(nominal, 8_000);
        cfg.reserve = reserve;
        cfg.sched = sched;
        cfg.queue_aware_growth = enabled;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        s.world.pool_cpus = floor;
        s.world.ctl.ambient = competing as f64;
        let mut seq = 0;
        for id in 1..=holders {
            request(
                &mut s,
                &mut seq,
                ConnId(id),
                None,
                want_frame(1, 1, PriorityClass::Gate, None),
            );
        }

        request(
            &mut s,
            &mut seq,
            waiting,
            None,
            want_frame(
                requested_width,
                requested_width,
                class,
                capped.then_some(1_000),
            ),
        );

        let mut sample = |s: &mut EngineState, mem_pressure| {
            let op = s.world.alloc_op();
            s.world.pending_ops.insert(
                op,
                crate::engine::world::PendingOp::SampleMachine { roots: Vec::new() },
            );
            let ours = nominal - competing;
            send(
                s,
                &mut seq,
                WireKind::Sampled {
                    op,
                    sample: Box::new(crate::engine::wire::MachineSample {
                        dt_ms: 1_000,
                        busy_mc: nominal as u64 * 1000,
                        ours_mc: ours as u64 * 1000,
                        yielding_mc: 0,
                        per_root: Vec::new(),
                        mem_avail_mb: 8_000,
                        mem_ceiling_mb: None,
                        container_vm_mem_mb: None,
                        daemon_mem_mb: None,
                        daemon_anon_mb: None,
                        swap_used_bytes: None,
                        swap_in_bytes_per_sec: None,
                        swap_out_bytes_per_sec: None,
                        mem_pressure,
                        pressure_label: if mem_pressure { "warn" } else { "normal" }.into(),
                        load1: nominal as f64,
                        psi_cpu_pct: None,
                        run_liveness: Vec::new(),
                        slice_mem_supported: false,
                    }),
                },
            )
        };
        let admits = |effects: &[Effect]| {
            effects.iter().any(|e| {
                matches!(
                    e,
                    Effect::Send {
                        conn,
                        frame: ServerFrame::GrantTask { cpus, .. },
                    } if *conn == waiting && *cpus == granted_width
                )
            })
        };
        for pressure in [false; 9].into_iter().chain([true]).chain([false; 9]) {
            assert!(!admits(&sample(&mut s, pressure)));
        }
        assert_eq!(admits(&sample(&mut s, false)), enabled);
        assert_eq!(s.world.pool_cpus, floor + usize::from(enabled));
    }
}

fn want_frame_cmem(min: usize, max: usize, class: PriorityClass, cmem: usize) -> ClientFrame {
    let mut f = want_frame(min, max, class, None);
    if let ClientFrame::Want(ref mut w) = f {
        w.container_mem_mb = cmem;
    }
    f
}

#[test]
fn container_mem_tasks_exceeding_budget_run_serially_with_container_mem_wait() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.sched = sched;
        cfg.container_vm_mem_mb = Some(4_096);
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_cmem(1, 1, PriorityClass::Gate, 2_000),
        );
        assert!(
            e1.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(1),
                    frame: ServerFrame::GrantTask { .. }
                }
            )),
            "{sched:?}: first cmem task must be admitted"
        );
        assert_eq!(s.world.reserved_container_mem_mb(), 2_000);
        assert_eq!(s.world.reserved_mem_mb(), 0);

        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_cmem(1, 1, PriorityClass::Gate, 2_000),
        );
        assert!(
            !e2.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(2),
                    frame: ServerFrame::GrantTask { .. }
                }
            )),
            "{sched:?}: second cmem task must wait (2000 + 2000 > 3072)"
        );
        assert_eq!(
            s.world.tasks[&TaskId(2)].last_blocked.as_ref().map(|b| b.0),
            Some(crate::engine::types::BlockReason::ContainerMem),
            "{sched:?}: expected ContainerMem block reason"
        );

        seq += 1;
        let _ = step(
            &mut s,
            &make_pkt(
                seq,
                seq * 10 + 500,
                WireKind::Frame {
                    conn: ConnId(1),
                    frame: ClientFrame::Done,
                },
            ),
        );
        seq += 1;
        let e_close = step(
            &mut s,
            &make_pkt(
                seq,
                seq * 10 + 500,
                WireKind::ConnClosed { conn: ConnId(1) },
            ),
        );
        assert!(
            e_close.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(2),
                    frame: ServerFrame::GrantTask { .. }
                }
            )),
            "{sched:?}: second cmem task must start once first releases"
        );

        seq += 1;
        let _ = step(
            &mut s,
            &make_pkt(
                seq,
                seq * 10 + 600,
                WireKind::Frame {
                    conn: ConnId(2),
                    frame: ClientFrame::Done,
                },
            ),
        );
        seq += 1;
        let e_t2 = step(
            &mut s,
            &make_pkt(
                seq,
                seq * 10 + 600,
                WireKind::ConnClosed { conn: ConnId(2) },
            ),
        );
        let rec = e_t2
            .iter()
            .find_map(|ef| match ef {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::Task(t) => Some(t),
                    _ => None,
                },
                _ => None,
            })
            .expect("task 2 record emitted");
        assert_eq!(rec.container_mem_mb, 2_000, "{sched:?}");
        assert_eq!(rec.container_mem_host_mb, 0, "{sched:?}");
        assert_eq!(rec.container_mem_vm_mb, 2_000, "{sched:?}");
        assert!(
            rec.wait_by.get("container_mem").copied().unwrap_or(0) > 0,
            "{sched:?}: expected wait_by.container_mem > 0, got {:?}",
            rec.wait_by
        );
        assert_eq!(s.world.reserved_container_mem_mb(), 0);
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn refuse_oversize_vm_refuses_without_blocking_later_tasks() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        for running in [false, true] {
            let mut cfg = EngineConfig::new(8, 16_000);
            cfg.sched = sched;
            cfg.alone_grace_s = 0;
            cfg.container_vm_mem_mb = Some(4_096);
            cfg.refuse_oversize_vm = true;
            let mut s = EngineState::new(cfg, 1_700_000_000_000);
            let mut seq = 0;
            if running {
                let started = request(
                    &mut s,
                    &mut seq,
                    ConnId(1),
                    None,
                    want_frame_mem(1, 1, PriorityClass::Gate, 500),
                );
                assert_eq!(granted_conns(&started), vec![ConnId(1)]);
            }
            let refused = request(
                &mut s,
                &mut seq,
                ConnId(2),
                None,
                want_frame_cmem(1, 4, PriorityClass::Gate, 3_500),
            );
            assert!(
                refused.iter().any(|e| matches!(
                    e,
                    Effect::Send {
                        conn: ConnId(2),
                        frame: ServerFrame::RefuseUnavailable { .. }
                    }
                )),
                "{sched:?} running={running}: {refused:?}"
            );
            let next = request(
                &mut s,
                &mut seq,
                ConnId(3),
                None,
                want_frame_cmem(1, 1, PriorityClass::Gate, 500),
            );
            assert_eq!(granted_conns(&next), vec![ConnId(3)]);
            assert_eq!(s.world.reserved_container_mem_mb(), 500);
            s.world.check_invariants().unwrap();
        }
    }
}

#[test]
fn oversize_container_mem_task_runs_alone_without_deadlocking() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.sched = sched;
        cfg.alone_grace_s = 0;
        cfg.container_vm_mem_mb = Some(4_096);
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_cmem(1, 1, PriorityClass::Gate, 5_000),
        );
        assert!(
            e1.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(1),
                    frame: ServerFrame::GrantTask { .. }
                }
            )),
            "{sched:?}: lone oversize cmem task must run"
        );
        s.world.check_invariants().unwrap();

        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_cmem(1, 1, PriorityClass::Gate, 500),
        );
        assert!(!e2.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                conn: ConnId(2),
                frame: ServerFrame::GrantTask { .. }
            }
        )));

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        let e_rel = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        assert!(e_rel.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                conn: ConnId(2),
                frame: ServerFrame::GrantTask { .. }
            }
        )));

        let e3 = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_cmem(1, 1, PriorityClass::Gate, 5_000),
        );
        assert!(!e3.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                conn: ConnId(3),
                frame: ServerFrame::GrantTask { .. }
            }
        )));
        assert_eq!(
            s.world.tasks[&TaskId(3)].last_blocked.as_ref().map(|b| b.0),
            Some(crate::engine::types::BlockReason::ContainerMem),
            "{sched:?}: oversize task waiting behind active cmem task"
        );

        let e4 = request(
            &mut s,
            &mut seq,
            ConnId(4),
            None,
            want_frame_cmem(1, 1, PriorityClass::Gate, 500),
        );
        assert!(
            !e4.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(4),
                    frame: ServerFrame::GrantTask { .. }
                }
            )),
            "{sched:?}: small cmem task must not backfill past waiting oversize cmem head"
        );
        s.world.check_invariants().unwrap();

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(2),
                frame: ClientFrame::Done,
            },
        );
        let e_rel2 = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
        assert!(
            e_rel2.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(3),
                    frame: ServerFrame::GrantTask { .. }
                }
            )),
            "{sched:?}: oversize task 3 must be granted when task 2 finishes"
        );
        assert!(
            !e_rel2.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(4),
                    frame: ServerFrame::GrantTask { .. }
                }
            )),
            "{sched:?}: task 4 must still wait while oversize task 3 runs"
        );
        s.world.check_invariants().unwrap();

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(3),
                frame: ClientFrame::Done,
            },
        );
        let e_rel3 = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(3) });
        assert!(
            e_rel3.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(4),
                    frame: ServerFrame::GrantTask { .. }
                }
            )),
            "{sched:?}: task 4 must run once oversize task 3 finishes"
        );
        s.world.check_invariants().unwrap();
    }
}

fn want_frame_mem_and_cmem(
    min: usize,
    max: usize,
    mem_per_worker: usize,
    mem_fixed: usize,
    cmem: usize,
    class: PriorityClass,
) -> ClientFrame {
    let mut f = want_frame(min, max, class, None);
    if let ClientFrame::Want(ref mut w) = f {
        w.want.mem_per_worker = mem_per_worker;
        w.want.mem_fixed = mem_fixed;
        w.container_mem_mb = cmem;
    }
    f
}

#[test]
fn container_mem_books_both_host_and_vm_on_vm_host_and_host_only_without_vm() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg_off = EngineConfig::new(8, 1_000);
        cfg_off.sched = sched;
        cfg_off.container_vm_mem_mb = None;
        let mut s_off = EngineState::new(cfg_off, 1_700_000_000_000);
        let mut seq = 0;

        let e1 = request(
            &mut s_off,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 200, 400, PriorityClass::Gate),
        );
        assert!(
            e1.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(1),
                    frame: ServerFrame::GrantTask {
                        cpus: 1,
                        mem_mb: 200,
                        cmem_host_mb: 400,
                        ..
                    }
                }
            )),
            "{sched:?}: first folded task must receive client mem=200 and cmem_host=400: {e1:?}"
        );
        assert_eq!(s_off.world.reserved_mem_mb(), 600, "{sched:?}");
        assert_eq!(s_off.world.reserved_container_mem_mb(), 0, "{sched:?}");

        let e2 = request(
            &mut s_off,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 200, 400, PriorityClass::Gate),
        );
        assert!(
            !e2.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(2),
                    frame: ServerFrame::GrantTask { .. }
                }
            )),
            "{sched:?}: second folded task must wait when 600 + 600 > 1000"
        );
        assert_eq!(
            s_off.world.tasks[&TaskId(2)]
                .last_blocked
                .as_ref()
                .map(|b| b.0),
            Some(crate::engine::types::BlockReason::Mem),
            "{sched:?}: folded cmem overflow must block on host mem"
        );

        seq += 1;
        let _ = step(
            &mut s_off,
            &make_pkt(
                seq,
                seq * 10 + 500,
                WireKind::Frame {
                    conn: ConnId(1),
                    frame: ClientFrame::Done,
                },
            ),
        );
        seq += 1;
        let e_rel = step(
            &mut s_off,
            &make_pkt(
                seq,
                seq * 10 + 500,
                WireKind::ConnClosed { conn: ConnId(1) },
            ),
        );
        assert!(
            e_rel.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(2),
                    frame: ServerFrame::GrantTask {
                        cpus: 1,
                        mem_mb: 200,
                        cmem_host_mb: 400,
                        ..
                    }
                }
            )),
            "{sched:?}: second folded task must start once first finishes"
        );
        assert_eq!(s_off.world.reserved_mem_mb(), 600, "{sched:?}");

        seq += 1;
        let _ = step(
            &mut s_off,
            &make_pkt(
                seq,
                seq * 10 + 600,
                WireKind::Frame {
                    conn: ConnId(2),
                    frame: ClientFrame::Done,
                },
            ),
        );
        seq += 1;
        let e_t2 = step(
            &mut s_off,
            &make_pkt(
                seq,
                seq * 10 + 600,
                WireKind::ConnClosed { conn: ConnId(2) },
            ),
        );
        let rec = e_t2
            .iter()
            .find_map(|ef| match ef {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::Task(t) => Some(t),
                    _ => None,
                },
                _ => None,
            })
            .expect("task 2 record emitted");
        assert_eq!(rec.mem_mb, Some(200), "{sched:?}");
        assert_eq!(rec.container_mem_mb, 400, "{sched:?}");
        assert_eq!(rec.container_mem_host_mb, 400, "{sched:?}");
        assert!(
            rec.wait_by.get("mem").copied().unwrap_or(0) > 0,
            "{sched:?}: expected wait_by.mem > 0, got {:?}",
            rec.wait_by
        );
        assert!(
            !rec.wait_by.contains_key("container_mem"),
            "{sched:?}: unexpected wait_by.container_mem: {:?}",
            rec.wait_by
        );
        assert_eq!(s_off.world.reserved_mem_mb(), 0, "{sched:?}");
        s_off.world.check_invariants().unwrap();

        let mut cfg_on = EngineConfig::new(8, 1_000);
        cfg_on.mem_budget_explicit = true;
        cfg_on.sched = sched;
        cfg_on.container_vm_mem_mb = Some(4_096);
        let mut s_on = EngineState::new(cfg_on, 1_700_000_000_000);
        let mut seq_on = 0;

        let e_on1 = request(
            &mut s_on,
            &mut seq_on,
            ConnId(1),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 200, 400, PriorityClass::Gate),
        );
        assert!(
            e_on1.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(1),
                    frame: ServerFrame::GrantTask {
                        cpus: 1,
                        mem_mb: 200,
                        cmem_host_mb: 0,
                        cmem_vm_mb: 400,
                        ..
                    }
                }
            )),
            "{sched:?}: on VM host task 1 must receive client mem=200, cmem_host=0, cmem_vm=400: {e_on1:?}"
        );
        assert_eq!(s_on.world.reserved_mem_mb(), 200, "{sched:?}");
        assert_eq!(s_on.world.reserved_container_mem_mb(), 400, "{sched:?}");

        let e_on2 = request(
            &mut s_on,
            &mut seq_on,
            ConnId(2),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 200, 400, PriorityClass::Gate),
        );
        assert!(
            e_on2.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(2),
                    frame: ServerFrame::GrantTask {
                        cpus: 1,
                        mem_mb: 200,
                        cmem_host_mb: 0,
                        cmem_vm_mb: 400,
                        ..
                    }
                }
            )),
            "{sched:?}: task 2 must run concurrently when client 200+200 <= 1000 and VM 400+400 <= 3072"
        );
        assert_eq!(s_on.world.reserved_mem_mb(), 400, "{sched:?}");
        assert_eq!(s_on.world.reserved_container_mem_mb(), 800, "{sched:?}");

        let e_on3 = request(
            &mut s_on,
            &mut seq_on,
            ConnId(3),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 700, 400, PriorityClass::Gate),
        );
        assert!(
            !e_on3.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(3),
                    frame: ServerFrame::GrantTask { .. }
                }
            )),
            "{sched:?}: task 3 fits VM but must wait when client 400+700 > 1000"
        );
        assert_eq!(
            s_on.world.tasks[&TaskId(3)]
                .last_blocked
                .as_ref()
                .map(|b| b.0),
            Some(crate::engine::types::BlockReason::Mem),
            "{sched:?}: client-tight VM task must block on host mem"
        );
        s_on.world.check_invariants().unwrap();
    }
}

#[test]
fn folded_container_mem_oversize_runs_alone_and_toggling_vm_replays_deterministically() {
    let mut cfg = EngineConfig::new(8, 1_000);
    cfg.mem_budget_explicit = true;
    cfg.sched = SchedMode::Group;
    cfg.initial_mem_avail_mb = 1_000;
    cfg.container_vm_mem_mb = None;
    let start_wall = 1_700_000_000_000;
    let header = crate::engine::types::ServerStartHeader {
        trace_schema_version: TRACE_SCHEMA_VERSION,
        scheduler_version: cfg.version.clone(),
        charge_rule: cfg.charge_rule,
        start_wall_ms: start_wall,
        config: cfg,
    };
    let mut s = EngineState::from_header(&header);
    let mut packets = Vec::new();
    let mut live_outputs = Vec::new();
    let mut seq = 0u64;
    let mut push = |s: &mut EngineState, mono_ms: u64, kind: WireKind| -> Vec<Effect> {
        seq += 1;
        let pkt = WirePacket {
            seq,
            batch_id: seq,
            mono_ms,
            wall_ms: start_wall + mono_ms,
            kind,
        };
        let eff = step(s, &pkt);
        s.world.check_invariants().unwrap();
        packets.push(pkt);
        live_outputs.push(eff.clone());
        eff
    };

    push(
        &mut s,
        10,
        WireKind::ConnOpened {
            conn: ConnId(1),
            peer: None,
            user: None,
        },
    );
    let e1 = push(
        &mut s,
        20,
        WireKind::Frame {
            conn: ConnId(1),
            frame: want_frame_mem_and_cmem(1, 8, 200, 100, 300, PriorityClass::Gate),
        },
    );
    assert!(
        e1.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                conn: ConnId(1),
                frame: ServerFrame::GrantTask {
                    cpus: 3,
                    mem_mb: 700,
                    cmem_host_mb: 300,
                    ..
                }
            }
        )),
        "expected 3 workers, client 700M, cmem_host 300M: {e1:?}"
    );
    assert_eq!(s.world.reserved_mem_mb(), 1_000);
    push(
        &mut s,
        30,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    push(&mut s, 40, WireKind::ConnClosed { conn: ConnId(1) });
    assert_eq!(s.world.reserved_mem_mb(), 0);

    push(
        &mut s,
        50,
        WireKind::ConnOpened {
            conn: ConnId(2),
            peer: None,
            user: None,
        },
    );
    let e2 = push(
        &mut s,
        60,
        WireKind::Frame {
            conn: ConnId(2),
            frame: want_frame_mem_and_cmem(1, 1, 0, 0, 1_500, PriorityClass::Gate),
        },
    );
    assert!(
        e2.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                conn: ConnId(2),
                frame: ServerFrame::GrantTask {
                    cpus: 1,
                    mem_mb: 0,
                    cmem_host_mb: 1_000,
                    ..
                }
            }
        )),
        "oversize folded task must run alone clamped to host budget: {e2:?}"
    );
    assert_eq!(s.world.reserved_mem_mb(), 1_000);

    let tick_eff = push(&mut s, 1_000, WireKind::Tick);
    let op = tick_eff
        .iter()
        .find_map(|ef| match ef {
            Effect::SampleMachine { op, .. } => Some(*op),
            _ => None,
        })
        .expect("sample op");
    push(
        &mut s,
        1_050,
        WireKind::Sampled {
            op,
            sample: Box::new(crate::engine::wire::MachineSample {
                dt_ms: 1_000,
                busy_mc: 0,
                ours_mc: 0,
                yielding_mc: 0,
                per_root: Vec::new(),
                mem_avail_mb: 1_000,
                mem_ceiling_mb: None,
                container_vm_mem_mb: Some(4_096),
                daemon_mem_mb: None,
                daemon_anon_mb: None,
                swap_used_bytes: None,
                swap_in_bytes_per_sec: None,
                swap_out_bytes_per_sec: None,
                mem_pressure: false,
                pressure_label: "normal".into(),
                load1: 0.0,
                psi_cpu_pct: None,
                run_liveness: Vec::new(),
                slice_mem_supported: false,
            }),
        },
    );
    assert_eq!(s.world.reserved_mem_mb(), 1_000);
    assert_eq!(s.world.reserved_container_mem_mb(), 0);

    push(
        &mut s,
        1_100,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Done,
        },
    );
    let close2 = push(&mut s, 1_110, WireKind::ConnClosed { conn: ConnId(2) });
    let rec2 = close2
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Task(t) => Some(t),
                _ => None,
            },
            _ => None,
        })
        .expect("task 2 record");
    assert_eq!(rec2.container_mem_host_mb, 1_000);
    assert_eq!(s.world.reserved_mem_mb(), 0);

    let (replayed_state, replayed_outputs) = replay(&header, &packets);
    assert_eq!(replayed_state, s);
    assert_eq!(
        serde_json::to_string(&replayed_outputs).unwrap(),
        serde_json::to_string(&live_outputs).unwrap()
    );
}

#[test]
fn container_budget_refresh_changes_admission_and_replays_deterministically() {
    let mut cfg = EngineConfig::new(8, 16_000);
    cfg.sched = SchedMode::Group;
    cfg.container_vm_mem_mb = Some(4_096);
    let start_wall = 1_700_000_000_000;
    let header = crate::engine::types::ServerStartHeader {
        trace_schema_version: TRACE_SCHEMA_VERSION,
        scheduler_version: cfg.version.clone(),
        charge_rule: cfg.charge_rule,
        start_wall_ms: start_wall,
        config: cfg,
    };
    let mut s = EngineState::from_header(&header);
    let mut packets = Vec::new();
    let mut live_outputs = Vec::new();
    let mut seq = 0u64;
    let mut push = |s: &mut EngineState, mono_ms: u64, kind: WireKind| -> Vec<Effect> {
        seq += 1;
        let pkt = WirePacket {
            seq,
            batch_id: seq,
            mono_ms,
            wall_ms: start_wall + mono_ms,
            kind,
        };
        let eff = step(s, &pkt);
        s.world.check_invariants().unwrap();
        packets.push(pkt);
        live_outputs.push(eff.clone());
        eff
    };

    push(
        &mut s,
        10,
        WireKind::ConnOpened {
            conn: ConnId(1),
            peer: None,
            user: None,
        },
    );
    push(
        &mut s,
        20,
        WireKind::Frame {
            conn: ConnId(1),
            frame: want_frame_cmem(1, 1, PriorityClass::Gate, 2_000),
        },
    );
    push(
        &mut s,
        30,
        WireKind::ConnOpened {
            conn: ConnId(2),
            peer: None,
            user: None,
        },
    );
    let e2 = push(
        &mut s,
        40,
        WireKind::Frame {
            conn: ConnId(2),
            frame: want_frame_cmem(1, 1, PriorityClass::Gate, 2_000),
        },
    );
    assert!(!e2.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(2),
            frame: ServerFrame::GrantTask { .. }
        }
    )));

    let tick_eff = push(&mut s, 1_000, WireKind::Tick);
    let op = tick_eff
        .iter()
        .find_map(|ef| match ef {
            Effect::SampleMachine { op, .. } => Some(*op),
            _ => None,
        })
        .expect("sample requested");
    let sample_eff = push(
        &mut s,
        1_050,
        WireKind::Sampled {
            op,
            sample: Box::new(crate::engine::wire::MachineSample {
                dt_ms: 1_000,
                busy_mc: 0,
                ours_mc: 0,
                yielding_mc: 0,
                per_root: Vec::new(),
                mem_avail_mb: 16_000,
                mem_ceiling_mb: None,
                container_vm_mem_mb: Some(8_192),
                daemon_mem_mb: None,
                daemon_anon_mb: None,
                swap_used_bytes: None,
                swap_in_bytes_per_sec: None,
                swap_out_bytes_per_sec: None,
                mem_pressure: false,
                pressure_label: "normal".into(),
                load1: 0.0,
                psi_cpu_pct: None,
                run_liveness: Vec::new(),
                slice_mem_supported: false,
            }),
        },
    );
    assert!(
        sample_eff.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                conn: ConnId(2),
                frame: ServerFrame::GrantTask { .. }
            }
        )),
        "growing container VM budget on sample must admit queued cmem task"
    );
    assert_eq!(s.world.container_budget_mb(), Some(6_144));
    assert_eq!(s.world.reserved_container_mem_mb(), 4_000);

    let (replayed_state, replayed_outputs) = replay(&header, &packets);
    assert_eq!(replayed_state, s);
    assert_eq!(
        serde_json::to_string(&replayed_outputs).unwrap(),
        serde_json::to_string(&live_outputs).unwrap()
    );
}

fn want_frame_mem(min: usize, max: usize, class: PriorityClass, mem_fixed: usize) -> ClientFrame {
    let mut f = want_frame(min, max, class, None);
    if let ClientFrame::Want(ref mut w) = f {
        w.want.mem_fixed = mem_fixed;
    }
    f
}

#[test]
fn lazy_container_vm_probe_triggers_on_first_cmem_task_and_replays_deterministically() {
    let mut cfg = EngineConfig::new(8, 12_000);
    cfg.sched = SchedMode::Group;
    cfg.initial_mem_avail_mb = 16_000;
    cfg.container_vm_probe_enabled = true;
    cfg.container_vm_mem_mb = None;
    let start_wall = 1_700_000_000_000;
    let header = crate::engine::types::ServerStartHeader {
        trace_schema_version: TRACE_SCHEMA_VERSION,
        scheduler_version: cfg.version.clone(),
        charge_rule: cfg.charge_rule,
        start_wall_ms: start_wall,
        config: cfg,
    };
    let mut s = EngineState::from_header(&header);
    let mut packets = Vec::new();
    let mut live_outputs = Vec::new();
    let mut seq = 0u64;
    let mut push = |s: &mut EngineState, mono_ms: u64, kind: WireKind| -> Vec<Effect> {
        seq += 1;
        let pkt = WirePacket {
            seq,
            batch_id: seq,
            mono_ms,
            wall_ms: start_wall + mono_ms,
            kind,
        };
        let eff = step(s, &pkt);
        s.world.check_invariants().unwrap();
        packets.push(pkt);
        live_outputs.push(eff.clone());
        eff
    };

    let tick0 = push(&mut s, 0, WireKind::Tick);
    let start_rec = tick0
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::ServerStart(r) => Some(r),
                _ => None,
            },
            _ => None,
        })
        .expect("server_start emitted");
    assert_eq!(start_rec.mem_budget_mb, 12_000);
    assert_eq!(start_rec.container_vm_mem_mb, None);
    assert_eq!(start_rec.container_budget_mb, None);
    assert!(
        !tick0
            .iter()
            .any(|ef| matches!(ef, Effect::ProbeContainerVm { .. }))
    );

    push(
        &mut s,
        10,
        WireKind::ConnOpened {
            conn: ConnId(1),
            peer: None,
            user: None,
        },
    );
    let e1 = push(
        &mut s,
        20,
        WireKind::Frame {
            conn: ConnId(1),
            frame: want_frame_mem(1, 1, PriorityClass::Gate, 2_000),
        },
    );
    assert!(e1.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(1),
            frame: ServerFrame::GrantTask {
                mem_mb: 2_000,
                cmem_host_mb: 0,
                ..
            }
        }
    )));
    assert!(
        !e1.iter()
            .any(|ef| matches!(ef, Effect::ProbeContainerVm { .. }))
    );
    assert!(!s.world.container_vm_probed);

    push(
        &mut s,
        30,
        WireKind::ConnOpened {
            conn: ConnId(2),
            peer: None,
            user: None,
        },
    );
    let e2 = push(
        &mut s,
        40,
        WireKind::Frame {
            conn: ConnId(2),
            frame: want_frame_mem_and_cmem(1, 1, 0, 500, 2_000, PriorityClass::Gate),
        },
    );
    let probe_op = e2
        .iter()
        .find_map(|ef| match ef {
            Effect::ProbeContainerVm { op } => Some(*op),
            _ => None,
        })
        .expect("first cmem task must emit ProbeContainerVm");
    assert!(!e2.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(2),
            frame: ServerFrame::GrantTask { .. }
        }
    )));
    assert_eq!(
        s.world.tasks[&TaskId(2)].last_blocked.as_ref().map(|b| b.0),
        Some(crate::engine::types::BlockReason::ContainerMem)
    );

    push(
        &mut s,
        50,
        WireKind::ConnOpened {
            conn: ConnId(3),
            peer: None,
            user: None,
        },
    );
    let e3 = push(
        &mut s,
        60,
        WireKind::Frame {
            conn: ConnId(3),
            frame: want_frame_mem_and_cmem(1, 1, 0, 500, 2_000, PriorityClass::Gate),
        },
    );
    assert!(
        !e3.iter()
            .any(|ef| matches!(ef, Effect::ProbeContainerVm { .. }))
    );

    let e_probed = push(
        &mut s,
        100,
        WireKind::ContainerVmProbed {
            op: probe_op,
            vm_mem_mb: Some(4_096),
        },
    );
    assert!(s.world.container_vm_probed);
    assert_eq!(s.world.host_mem_budget_mb(), 8_928);
    assert_eq!(s.world.container_budget_mb(), Some(3_072));
    assert!(e_probed.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(2),
            frame: ServerFrame::GrantTask {
                mem_mb: 500,
                cmem_host_mb: 0,
                cmem_vm_mb: 2_000,
                ..
            }
        }
    )));
    assert!(!e_probed.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            conn: ConnId(3),
            frame: ServerFrame::GrantTask { .. }
        }
    )));
    assert_eq!(s.world.reserved_mem_mb(), 2_500);
    assert_eq!(s.world.reserved_container_mem_mb(), 2_000);

    let (replayed_state, replayed_outputs) = replay(&header, &packets);
    assert_eq!(replayed_state, s);
    assert_eq!(
        serde_json::to_string(&replayed_outputs).unwrap(),
        serde_json::to_string(&live_outputs).unwrap()
    );
}

#[test]
fn host_budget_follows_container_vm_changes_and_vm_shrink_tracks_container_debt() {
    let mut cfg = EngineConfig::new(8, 12_000);
    cfg.sched = SchedMode::Group;
    cfg.initial_mem_avail_mb = 16_000;
    cfg.container_vm_mem_mb = Some(8_192);
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    for id in 1..=2 {
        let eff = request(
            &mut s,
            &mut seq,
            ConnId(id),
            None,
            want_frame_cmem(1, 1, PriorityClass::Gate, 2_500),
        );
        assert!(eff.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                conn,
                frame: ServerFrame::GrantTask {
                    cmem_host_mb: 0,
                    cmem_vm_mb: 2_500,
                    ..
                }
            } if *conn == ConnId(id)
        )));
    }
    assert_eq!(s.world.host_mem_budget_mb(), 5_856);
    assert_eq!(s.world.reserved_mem_mb(), 0);
    assert_eq!(s.world.reserved_container_mem_mb(), 5_000);

    let tick0 = send(&mut s, &mut seq, WireKind::Tick);
    let op = tick0
        .iter()
        .find_map(|ef| match ef {
            Effect::SampleMachine { op, .. } => Some(*op),
            _ => None,
        })
        .expect("sample op");
    send(
        &mut s,
        &mut seq,
        WireKind::Sampled {
            op,
            sample: Box::new(crate::engine::wire::MachineSample {
                dt_ms: 1_000,
                busy_mc: 0,
                ours_mc: 0,
                yielding_mc: 0,
                per_root: Vec::new(),
                mem_avail_mb: 16_000,
                mem_ceiling_mb: None,
                container_vm_mem_mb: Some(4_096),
                daemon_mem_mb: None,
                daemon_anon_mb: None,
                swap_used_bytes: None,
                swap_in_bytes_per_sec: None,
                swap_out_bytes_per_sec: None,
                mem_pressure: false,
                pressure_label: "normal".into(),
                load1: 0.0,
                psi_cpu_pct: None,
                run_liveness: Vec::new(),
                slice_mem_supported: false,
            }),
        },
    );
    assert_eq!(s.world.host_mem_budget_mb(), 8_928);
    assert_eq!(s.world.container_budget_mb(), Some(3_072));
    assert_eq!(s.world.container_mem_debt_mb, 1_928);
    s.world.check_invariants().unwrap();

    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    assert_eq!(s.world.container_mem_debt_mb, 0);
    assert_eq!(s.world.reserved_mem_mb(), 0);
    assert_eq!(s.world.reserved_container_mem_mb(), 2_500);
    s.world.check_invariants().unwrap();
}

#[test]
fn unclean_task_close_emits_stop_slice_only_when_granted_without_done_and_not_watchdog() {
    let mut s = EngineState::new(EngineConfig::new(2, 8_000), 1_700_000_000_000);
    let mut seq = 0;

    let want_with = |enforce: Option<&str>| {
        let mut frame = want_frame(1, 1, PriorityClass::Gate, None);
        if let ClientFrame::Want(w) = &mut frame {
            w.enforce = enforce.map(str::to_string);
        }
        frame
    };
    let stop_slices = |effects: &[Effect]| -> Vec<ProcKey> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::StopSlice { peer } => Some(*peer),
                _ => None,
            })
            .collect()
    };

    let p_clean = ProcKey {
        pid: 1001,
        start_time: 10,
    };
    request(
        &mut s,
        &mut seq,
        ConnId(1),
        Some(p_clean),
        want_with(Some("cgroup")),
    );
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    let eff = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    assert!(
        stop_slices(&eff).is_empty(),
        "clean close must not stop slice: {eff:?}"
    );

    let p_wd = ProcKey {
        pid: 1002,
        start_time: 20,
    };
    request(
        &mut s,
        &mut seq,
        ConnId(2),
        Some(p_wd),
        want_with(Some("watchdog")),
    );
    let eff = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
    assert!(
        stop_slices(&eff).is_empty(),
        "watchdog task must not emit StopSlice: {eff:?}"
    );

    let p_a = ProcKey {
        pid: 2001,
        start_time: 30,
    };
    let p_b = ProcKey {
        pid: 2002,
        start_time: 31,
    };
    let p_q = ProcKey {
        pid: 2003,
        start_time: 32,
    };
    request(
        &mut s,
        &mut seq,
        ConnId(3),
        Some(p_a),
        want_with(Some("cgroup")),
    );
    request(
        &mut s,
        &mut seq,
        ConnId(4),
        Some(p_b),
        want_with(Some("cgroup")),
    );
    request(
        &mut s,
        &mut seq,
        ConnId(5),
        Some(p_q),
        want_with(Some("cgroup")),
    );
    let eff_q = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(5) });
    assert!(
        stop_slices(&eff_q).is_empty(),
        "queued task never started a slice: {eff_q:?}"
    );
    let eff_a = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(3) });
    assert_eq!(stop_slices(&eff_a), vec![p_a]);

    let p_b_reused = ProcKey {
        pid: p_b.pid,
        start_time: 99,
    };
    request(
        &mut s,
        &mut seq,
        ConnId(6),
        Some(p_b_reused),
        want_with(Some("cgroup")),
    );
    let eff_b = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(4) });
    assert!(
        stop_slices(&eff_b).is_empty(),
        "reused pid owned by another live task must not emit StopSlice: {eff_b:?}"
    );
    s.world.check_invariants().unwrap();
}

fn sample_mem(
    state: &mut EngineState,
    seq: &mut u64,
    mem_avail_mb: usize,
    mem_pressure: bool,
    per_root: Vec<crate::engine::wire::RootUsage>,
) -> Vec<Effect> {
    let tick = send(state, seq, WireKind::Tick);
    let op = tick
        .iter()
        .find_map(|ef| match ef {
            Effect::SampleMachine { op, .. } => Some(*op),
            _ => None,
        })
        .expect("tick requests a machine sample");
    send(
        state,
        seq,
        WireKind::Sampled {
            op,
            sample: Box::new(crate::engine::wire::MachineSample {
                dt_ms: 1_000,
                busy_mc: 0,
                ours_mc: 0,
                yielding_mc: 0,
                per_root,
                mem_avail_mb,
                mem_ceiling_mb: None,
                container_vm_mem_mb: state.world.machine.container_vm_mem_mb,
                daemon_mem_mb: None,
                daemon_anon_mb: None,
                swap_used_bytes: None,
                swap_in_bytes_per_sec: None,
                swap_out_bytes_per_sec: None,
                mem_pressure,
                pressure_label: if mem_pressure { "critical" } else { "normal" }.into(),
                load1: 0.0,
                psi_cpu_pct: None,
                run_liveness: vec![],
                slice_mem_supported: false,
            }),
        },
    )
}

fn granted_conns(effects: &[Effect]) -> Vec<ConnId> {
    effects
        .iter()
        .filter_map(|ef| match ef {
            Effect::Send {
                conn,
                frame: ServerFrame::GrantTask { .. },
            } => Some(*conn),
            _ => None,
        })
        .collect()
}

#[test]
fn unhelpable_head_on_low_mem_avail_does_not_block_queue_and_admits_on_recovery() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 12_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 8_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut head = want_frame_mem_and_cmem(3, 6, 0, 5_200, 6_600, PriorityClass::Gate);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "big:e2e".into();
            w.run = "feat".into();
            w.group = "g-head".into();
            w.wait_updates = true;
        }
        let e_head = request(&mut s, &mut seq, ConnId(1), None, head);
        assert!(
            granted_conns(&e_head).is_empty(),
            "{sched:?}: head must wait while mem_avail is 8000M < 11800M"
        );

        let tick_eff = send(&mut s, &mut seq, WireKind::Tick);
        let wait_raw = tick_eff
            .iter()
            .find_map(|ef| match ef {
                Effect::Send {
                    conn: ConnId(1),
                    frame: ServerFrame::Wait { line },
                } => Some(line.clone()),
                _ => None,
            })
            .expect("WAIT line emitted to head");
        let kv: Vec<&str> = wait_raw.split_whitespace().collect();
        let rendered = crate::wrapper::wait_line(&kv);
        assert!(
            rendered.contains("11800 MB")
                && rendered.contains("8000")
                && rendered.contains("4000 MB")
                && rendered.contains("outside"),
            "{sched:?}: reminder must name need, free memory, and outside usage: {rendered}"
        );
        assert!(
            rendered.contains("expected start unknown"),
            "{sched:?}: unhelpable head has no start estimate: {rendered}"
        );
        if let Some(op) = s.world.last_sample_op {
            send(
                &mut s,
                &mut seq,
                WireKind::Sampled {
                    op,
                    sample: Box::new(crate::engine::wire::MachineSample {
                        dt_ms: 1_000,
                        busy_mc: 0,
                        ours_mc: 0,
                        yielding_mc: 0,
                        per_root: vec![],
                        mem_avail_mb: 8_000,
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
                    }),
                },
            );
        }

        let mut small = want_frame_mem(1, 1, PriorityClass::Background, 500);
        if let ClientFrame::Want(w) = &mut small {
            w.task = "small:lint".into();
            w.group = "g-small".into();
        }
        let e_small = request(&mut s, &mut seq, ConnId(2), None, small);
        assert_eq!(
            granted_conns(&e_small),
            vec![ConnId(2)],
            "{sched:?}: small task behind unhelpable head must be admitted"
        );

        let watch = request(&mut s, &mut seq, ConnId(99), None, ClientFrame::Watch);
        let snap = watch
            .iter()
            .find_map(|ef| match ef {
                Effect::StartWatch {
                    initial_snapshot, ..
                } => Some(initial_snapshot),
                _ => None,
            })
            .expect("snapshot");
        assert_eq!(snap.queue.len(), 1, "{sched:?}: only head stays queued");
        assert_eq!(snap.queue[0].task, "big:e2e");
        assert_eq!(
            snap.head, None,
            "{sched:?}: unhelpable head holds no reservation"
        );
        assert_eq!(snap.queue[0].start_in_s, None);
        s.world.check_invariants().unwrap();

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(2),
                frame: ClientFrame::Done,
            },
        );
        let e_close = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
        assert!(
            granted_conns(&e_close).is_empty(),
            "{sched:?}: head still cannot fit at 8000M"
        );

        let e_rec = sample_mem(&mut s, &mut seq, 12_000, false, vec![]);
        assert_eq!(
            granted_conns(&e_rec),
            vec![ConnId(1)],
            "{sched:?}: head must be admitted once mem_avail recovers"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn helpable_head_still_blocks_backfill_and_fifo_as_today() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 12_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 12_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut runner = want_frame_mem(2, 2, PriorityClass::Gate, 5_000);
        if let ClientFrame::Want(w) = &mut runner {
            w.est_ms = 0;
            w.group = "g-run".into();
        }
        let e_run = request(&mut s, &mut seq, ConnId(1), None, runner);
        assert_eq!(granted_conns(&e_run), vec![ConnId(1)]);

        sample_mem(&mut s, &mut seq, 8_000, false, vec![]);

        let mut head = want_frame_mem(3, 3, PriorityClass::Gate, 11_500);
        if let ClientFrame::Want(w) = &mut head {
            w.est_ms = 30_000;
            w.group = "g-head".into();
        }
        let e_head = request(&mut s, &mut seq, ConnId(2), None, head);
        assert!(granted_conns(&e_head).is_empty());

        let mut behind = want_frame_mem(1, 1, PriorityClass::Gate, 2_000);
        if let ClientFrame::Want(w) = &mut behind {
            w.est_ms = 0;
            w.group = "g-behind".into();
        }
        let e_behind = request(&mut s, &mut seq, ConnId(3), None, behind);
        assert!(
            granted_conns(&e_behind).is_empty(),
            "{sched:?}: helpable head must still block task behind it"
        );

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        let e_rec = sample_mem(&mut s, &mut seq, 12_000, false, vec![]);
        assert_eq!(
            granted_conns(&e_rec),
            vec![ConnId(2)],
            "{sched:?}: head must win once runner ends and mem recovers"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn unhelpable_head_ahead_of_reserved_head_keeps_head_view_and_why_truthful() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(2, 12_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 8_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut unhelpable = want_frame_mem(2, 2, PriorityClass::Gate, 11_800);
        if let ClientFrame::Want(w) = &mut unhelpable {
            w.task = "unhelpable".into();
            w.group = "g1".into();
        }
        request(&mut s, &mut seq, ConnId(1), None, unhelpable);

        let mut s1 = want_frame_mem(2, 2, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut s1 {
            w.task = "runner".into();
            w.group = "g2".into();
            w.est_ms = 10_000;
        }
        let e1 = request(&mut s, &mut seq, ConnId(2), None, s1);
        assert_eq!(
            granted_conns(&e1),
            vec![ConnId(2)],
            "{sched:?}: runner admitted"
        );

        let mut s2 = want_frame_mem(2, 2, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut s2 {
            w.task = "reserved_head".into();
            w.group = "g3".into();
            w.est_ms = 10_000;
        }
        let e2 = request(&mut s, &mut seq, ConnId(3), None, s2);
        assert!(granted_conns(&e2).is_empty());

        let mut s3 = want_frame_mem(1, 1, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut s3 {
            w.task = "tail_waiter".into();
            w.group = "g4".into();
            w.est_ms = 20_000;
        }
        let e3 = request(&mut s, &mut seq, ConnId(4), None, s3);
        assert!(granted_conns(&e3).is_empty());

        let watch = request(&mut s, &mut seq, ConnId(99), None, ClientFrame::Watch);
        let snap = watch
            .iter()
            .find_map(|ef| match ef {
                Effect::StartWatch {
                    initial_snapshot, ..
                } => Some(initial_snapshot),
                _ => None,
            })
            .expect("snapshot");

        let names: Vec<&str> = snap.queue.iter().map(|t| t.task.as_str()).collect();
        assert_eq!(names, vec!["unhelpable", "reserved_head", "tail_waiter"]);

        let head = snap
            .head
            .as_ref()
            .expect("reserved_head is the blocking head");
        assert_eq!(
            head.id, 3,
            "{sched:?}: HeadView must point to reserved_head"
        );

        let u = &snap.queue[0];
        assert_eq!(u.blocked.as_deref(), Some("mem"), "{sched:?}: {u:?}");
        let u_why = u.why.as_deref().unwrap_or("");
        assert!(
            u_why.contains("11800 MB") && u_why.contains("outside"),
            "{sched:?}: unhelpable why must stay truthful even with 0 CPUs free: {u_why}"
        );
        assert_eq!(
            (u.start_in_s, u.start_at_least),
            (None, false),
            "{sched:?}: unhelpable must not inherit reserved_head's reservation"
        );

        let r = &snap.queue[1];
        let tw = &snap.queue[2];
        assert_eq!(tw.blocked.as_deref(), Some("cpu"), "{sched:?}: {tw:?}");
        if sched != SchedMode::Fifo {
            assert!(r.start_in_s.is_some() && !r.start_at_least);
            assert!(tw.start_in_s.is_some() && tw.start_at_least);
        }
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn unhelpable_head_does_not_reclaim_tokens_from_a_running_lease() {
    let mut cfg = EngineConfig::new(4, 12_000);
    cfg.sched = SchedMode::Group;
    cfg.reserve = 0;
    cfg.initial_mem_avail_mb = 8_000;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    let l_peer = ProcKey {
        pid: 500,
        start_time: 1,
    };
    let e_req = request(
        &mut s,
        &mut seq,
        ConnId(1),
        Some(l_peer),
        req_frame(4, PriorityClass::Background, l_peer, vec![]),
    );
    drive_fifo_effects(&mut s, &mut seq, e_req);
    assert_eq!(s.world.leases[&LeaseId(1)].root_charge_mc, 4_000);

    let e_head = request(
        &mut s,
        &mut seq,
        ConnId(2),
        None,
        want_frame_mem(3, 4, PriorityClass::Gate, 11_800),
    );
    assert!(
        !e_head
            .iter()
            .any(|ef| matches!(ef, Effect::TakeTokens { .. })),
        "unhelpable head must not reclaim tokens from active lease: {e_head:?}"
    );

    let e_next = request(
        &mut s,
        &mut seq,
        ConnId(3),
        None,
        want_frame(1, 1, PriorityClass::Gate, None),
    );
    let taken: usize = e_next
        .iter()
        .filter_map(|ef| match ef {
            Effect::TakeTokens { max, .. } => Some(*max),
            _ => None,
        })
        .sum();
    assert_eq!(taken, 1, "{e_next:?}");
    s.world.check_invariants().unwrap();
}

fn req_frame_mem(want: usize, peer: ProcKey, mem_fixed_mb: usize, mem_pw_mb: usize) -> ClientFrame {
    let mut f = req_frame(want, PriorityClass::Gate, peer, vec![]);
    if let ClientFrame::Req(ref mut obs) = f {
        obs.mem_fixed_mb = mem_fixed_mb;
        obs.mem_per_worker_mb = mem_pw_mb;
    }
    f
}

#[test]
fn a_lease_grows_only_by_tokens_whose_memory_fits_and_reclaimed_tokens_release_it() {
    let mut cfg = EngineConfig::new(8, 10_000);
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let lease = LeaseId(1);
    let tokens = |s: &EngineState| s.world.subtree_tokens(lease);
    let booked = |s: &EngineState| s.world.leases[&lease].reserved_mem_mb();

    let e = request(
        &mut s,
        &mut seq,
        ConnId(1),
        None,
        want_frame_mem(1, 1, PriorityClass::Gate, 5_000),
    );
    assert_eq!(granted_conns(&e), vec![ConnId(1)]);

    let peer = ProcKey {
        pid: 500,
        start_time: 1,
    };
    let e = request(
        &mut s,
        &mut seq,
        ConnId(2),
        Some(peer),
        req_frame_mem(4, peer, 1_000, 2_000),
    );
    drive_fifo_effects(&mut s, &mut seq, e);
    assert_eq!((tokens(&s), booked(&s)), (2, 5_000));

    let e = sample_mem(&mut s, &mut seq, 10_000, true, vec![]);
    let recorded = e.iter().find_map(|ef| match ef {
        Effect::Record { record } => match record.as_ref() {
            EventRecord::Sample(r) => Some(r.leases.clone()),
            _ => None,
        },
        _ => None,
    });
    let recorded = recorded.expect("a sample record");
    assert_eq!(
        recorded
            .iter()
            .map(|l| (l.tokens, l.mem_mb))
            .collect::<Vec<_>>(),
        vec![(2, 5_000)]
    );
    let (conn, frame) = (ConnId(1), ClientFrame::Done);
    send(&mut s, &mut seq, WireKind::Frame { conn, frame });
    let e = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    drive_fifo_effects(&mut s, &mut seq, e);
    assert_eq!(tokens(&s), 2, "no growth under memory pressure");

    let e = sample_mem(&mut s, &mut seq, 10_000, false, vec![]);
    drive_fifo_effects(&mut s, &mut seq, e);
    assert_eq!((tokens(&s), booked(&s)), (4, 9_000));
    assert_eq!(s.world.reserved_mem_mb(), 9_000);

    let e = request(
        &mut s,
        &mut seq,
        ConnId(3),
        None,
        want_frame(6, 6, PriorityClass::Gate, None),
    );
    let (op, max) = e
        .iter()
        .find_map(|ef| match ef {
            Effect::TakeTokens { op, lease: l, max } if *l == lease => Some((*op, *max)),
            _ => None,
        })
        .expect("the lease's idle tokens are reclaimed");
    let releasable = s.world.releasable_host_mem_mb();
    let e = send(
        &mut s,
        &mut seq,
        WireKind::TokensTaken { op, lease, n: max },
    );
    assert_eq!((tokens(&s), booked(&s)), (2, 5_000));
    assert_eq!(s.world.releasable_host_mem_mb() - releasable, 4_000);
    assert_eq!(granted_conns(&e), vec![ConnId(3)]);
    s.world.check_invariants().unwrap();
}

#[test]
fn a_head_waiting_only_on_lease_held_memory_lets_a_task_that_fits_now_run() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 10_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let peer = ProcKey {
            pid: 500,
            start_time: 1,
        };
        let e = request(
            &mut s,
            &mut seq,
            ConnId(1),
            Some(peer),
            req_frame_mem(1, peer, 6_000, 0),
        );
        drive_fifo_effects(&mut s, &mut seq, e);
        assert_eq!(s.world.leases[&LeaseId(1)].reserved_mem_mb(), 6_000);

        let e_head = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 6_000),
        );
        assert!(granted_conns(&e_head).is_empty());
        let e_small = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_mem(1, 1, PriorityClass::Background, 1_000),
        );
        assert_eq!(
            granted_conns(&e_small),
            vec![ConnId(3)],
            "{sched:?}: a task that fits now waits behind a head only the lease's end can help"
        );
        let head = |s: &EngineState| {
            let t = s.world.tasks.values().find(|t| t.conn == ConnId(2));
            t.map(|t| {
                (
                    t.grant.is_some(),
                    t.last_blocked.clone().map(|b| b.1).unwrap_or_default(),
                )
            })
        };
        let (granted, why) = head(&s).expect("the head is still queued");
        assert!(!granted, "{sched:?}");
        assert!(
            why.contains("6000 MB held by nicely run leases"),
            "{sched:?}: {why}"
        );
        let e = send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        drive_fifo_effects(&mut s, &mut seq, e);
        send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        assert_eq!(head(&s).map(|h| h.0), Some(true), "{sched:?}");
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn a_lease_backfills_only_the_memory_the_heads_reservation_leaves() {
    fn settle(s: &mut EngineState, seq: &mut u64, e: Vec<Effect>) -> Vec<Effect> {
        let mut all = drive_fifo_effects(s, seq, e);
        for _ in 0..20 {
            let takes: Vec<_> = all
                .iter()
                .filter_map(|ef| match ef {
                    Effect::TakeTokens { op, lease, max } => Some((*op, *lease, *max)),
                    _ => None,
                })
                .filter(|(op, _, _)| s.world.pending_ops.contains_key(op))
                .collect();
            if takes.is_empty() {
                return all;
            }
            for (op, lease, n) in takes {
                let e = send(s, seq, WireKind::TokensTaken { op, lease, n });
                all.extend(drive_fifo_effects(s, seq, e));
            }
        }
        panic!("takes never settled");
    }
    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 10_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let running = want_frame_mem(2, 2, PriorityClass::Gate, 3_000);
        let e = request(&mut s, &mut seq, ConnId(1), None, running);
        assert_eq!(granted_conns(&e), vec![ConnId(1)], "{sched:?}");
        let head = want_frame_mem(2, 2, PriorityClass::Gate, 8_000);
        let e = request(&mut s, &mut seq, ConnId(2), None, head);
        assert!(granted_conns(&e).is_empty(), "{sched:?}");

        let peer = ProcKey {
            pid: 500,
            start_time: 1,
        };
        let e = request(
            &mut s,
            &mut seq,
            ConnId(3),
            Some(peer),
            req_frame_mem(8, peer, 0, 2_000),
        );
        settle(&mut s, &mut seq, e);
        let e = sample_mem(&mut s, &mut seq, 10_000, false, vec![]);
        settle(&mut s, &mut seq, e);
        let booked = s.world.leases[&LeaseId(1)].reserved_mem_mb();
        assert!(booked > 0, "{sched:?}: the lease runs");
        assert!(
            booked + 8_000 <= 10_000,
            "{sched:?}: the lease booked {booked} MB"
        );

        let (conn, frame) = (ConnId(1), ClientFrame::Done);
        send(&mut s, &mut seq, WireKind::Frame { conn, frame });
        let e = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        let e = settle(&mut s, &mut seq, e);
        assert_eq!(granted_conns(&e), vec![ConnId(2)], "{sched:?}");
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn unhelpable_head_with_small_running_task_still_admits_tasks_behind_it() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 12_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 12_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 2_000),
        );
        assert_eq!(granted_conns(&e1), vec![ConnId(1)]);
        sample_mem(&mut s, &mut seq, 5_000, false, vec![]);

        let e_head = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(2, 2, PriorityClass::Gate, 11_800),
        );
        assert!(granted_conns(&e_head).is_empty());

        let e_small = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_mem(1, 1, PriorityClass::Background, 1_000),
        );
        assert_eq!(
            granted_conns(&e_small),
            vec![ConnId(3)],
            "{sched:?}: small task behind unhelpable head must run even when another small task runs"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn undeclared_running_task_with_high_sampled_rss_keeps_head_helpable_and_blocking() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 12_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 12_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 0),
        );
        assert_eq!(granted_conns(&e1), vec![ConnId(1)]);
        sample_mem(
            &mut s,
            &mut seq,
            8_000,
            false,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(TaskId(1)),
                cpu_ms: 500,
                rss_kb: 5_000 * 1024,
                slice_nonreclaimable_kb: None,
                overlaps_surviving_root: false,
            }],
        );

        let e_head = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(2, 2, PriorityClass::Gate, 11_500),
        );
        assert!(granted_conns(&e_head).is_empty());

        let e_behind = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_mem(1, 1, PriorityClass::Background, 500),
        );
        assert!(
            granted_conns(&e_behind).is_empty(),
            "{sched:?}: helpable head (blocker has 5000M RSS) must block task behind it"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn lease_holding_cpus_keeps_cpu_blocked_head_helpable_and_l7_blocking() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(4, 12_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 12_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let l_peer = ProcKey {
            pid: 600,
            start_time: 1,
        };
        let e_req = request(
            &mut s,
            &mut seq,
            ConnId(1),
            Some(l_peer),
            req_frame(3, PriorityClass::Background, l_peer, vec![]),
        );
        drive_fifo_effects(&mut s, &mut seq, e_req);
        assert_eq!(s.world.leases[&LeaseId(1)].root_charge_mc, 3_000);

        let e_head = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame(2, 2, PriorityClass::Gate, None),
        );
        assert!(granted_conns(&e_head).is_empty());

        let e_behind = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame(1, 1, PriorityClass::Background, None),
        );
        assert!(
            granted_conns(&e_behind).is_empty(),
            "{sched:?}: L7 must block backfill when head waits on active lease"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn in_flight_sample_race_protects_helpable_head_until_fresh_post_exit_sample_settles() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 12_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 12_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut runner = want_frame_mem(2, 2, PriorityClass::Gate, 5_000);
        if let ClientFrame::Want(w) = &mut runner {
            w.est_ms = 0;
            w.group = "g-run".into();
        }
        assert_eq!(
            granted_conns(&request(&mut s, &mut seq, ConnId(1), None, runner)),
            vec![ConnId(1)]
        );
        sample_mem(&mut s, &mut seq, 8_000, false, vec![]);

        let mut head = want_frame_mem(3, 3, PriorityClass::Gate, 11_500);
        if let ClientFrame::Want(w) = &mut head {
            w.est_ms = 30_000;
            w.group = "g-head".into();
        }
        assert!(granted_conns(&request(&mut s, &mut seq, ConnId(2), None, head)).is_empty());

        let mut behind = want_frame_mem(1, 1, PriorityClass::Gate, 2_000);
        if let ClientFrame::Want(w) = &mut behind {
            w.est_ms = 0;
            w.group = "g-behind".into();
        }
        assert!(granted_conns(&request(&mut s, &mut seq, ConnId(3), None, behind)).is_empty());

        let tick1 = send(&mut s, &mut seq, WireKind::Tick);
        let op1 = tick1
            .iter()
            .find_map(|ef| match ef {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("op1");

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        let e_close = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        assert!(
            granted_conns(&e_close).is_empty(),
            "{sched:?}: behind must not jump ahead before post-exit sample arrives"
        );

        let e_stale = send(
            &mut s,
            &mut seq,
            WireKind::Sampled {
                op: op1,
                sample: Box::new(crate::engine::wire::MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 0,
                    ours_mc: 0,
                    yielding_mc: 0,
                    per_root: vec![],
                    mem_avail_mb: 8_000,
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
                }),
            },
        );
        assert!(
            granted_conns(&e_stale).is_empty(),
            "{sched:?}: stale in-flight sample must not mark head unhelpable"
        );

        let e_fresh = sample_mem(&mut s, &mut seq, 8_000, false, vec![]);
        assert_eq!(
            granted_conns(&e_fresh),
            vec![ConnId(3)],
            "{sched:?}: fresh post-exit sample showing low mem_avail unblocks behind"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn unclean_disconnect_of_undeclared_high_rss_task_keeps_head_helpable_until_post_exit_sample() {
    enum Settle {
        KillDone,
        OpFailed,
    }
    for (row, settle) in [
        ("kill_done", Settle::KillDone),
        ("op_failed", Settle::OpFailed),
    ] {
        for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
            let invariants = |s: &EngineState| {
                if let Err(e) = s.world.check_invariants() {
                    panic!("{row} {sched:?}: invariants: {e}");
                }
            };
            let mut cfg = EngineConfig::new(8, 12_000);
            cfg.sched = sched;
            cfg.reserve = 0;
            cfg.initial_mem_avail_mb = 12_000;
            let mut s = EngineState::new(cfg, 1_700_000_000_000);
            let mut seq = 0u64;

            let mut runner = want_frame_mem(1, 1, PriorityClass::Gate, 0);
            if let ClientFrame::Want(w) = &mut runner {
                w.est_ms = 0;
                w.group = "g-run".into();
            }
            assert_eq!(
                granted_conns(&request(&mut s, &mut seq, ConnId(1), None, runner)),
                vec![ConnId(1)],
                "{row} {sched:?}: runner granted"
            );
            send(
                &mut s,
                &mut seq,
                WireKind::Frame {
                    conn: ConnId(1),
                    frame: ClientFrame::Pgid {
                        pgid: 4242,
                        leader_start_time: None,
                    },
                },
            );
            sample_mem(
                &mut s,
                &mut seq,
                7_000,
                false,
                vec![crate::engine::wire::RootUsage {
                    id: OwnerId::Task(TaskId(1)),
                    cpu_ms: 500,
                    rss_kb: 5_000 * 1024,
                    slice_nonreclaimable_kb: None,
                    overlaps_surviving_root: false,
                }],
            );

            let mut head = want_frame_mem(2, 2, PriorityClass::Gate, 11_500);
            if let ClientFrame::Want(w) = &mut head {
                w.est_ms = 30_000;
                w.group = "g-head".into();
            }
            assert!(
                granted_conns(&request(&mut s, &mut seq, ConnId(2), None, head)).is_empty(),
                "{row} {sched:?}: head blocked"
            );

            let mut small = want_frame_mem(1, 1, PriorityClass::Gate, 2_000);
            if let ClientFrame::Want(w) = &mut small {
                w.est_ms = 0;
                w.group = "g-small".into();
            }
            assert!(
                granted_conns(&request(&mut s, &mut seq, ConnId(3), None, small)).is_empty(),
                "{row} {sched:?}: small blocked behind head"
            );

            let e_close = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
            let (kill_op, kill_target) = e_close
                .iter()
                .find_map(|ef| match ef {
                    Effect::Kill { op, target, .. } => Some((*op, *target)),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("{row} {sched:?}: unclean disconnect emits Kill"));
            assert!(
                granted_conns(&e_close).is_empty(),
                "{row} {sched:?}: small task must not bypass helpable head while Kill is pending"
            );
            invariants(&s);

            let settled = match settle {
                Settle::KillDone => WireKind::KillDone {
                    op: kill_op,
                    target: kill_target,
                    killed: true,
                },
                Settle::OpFailed => WireKind::OpFailed {
                    op: kill_op,
                    error: "ESRCH".into(),
                },
            };
            let e_settled = send(&mut s, &mut seq, settled);
            assert!(
                granted_conns(&e_settled).is_empty(),
                "{row} {sched:?}: small task must not bypass helpable head when the Kill settles before the next sample"
            );
            invariants(&s);

            let e_rec = sample_mem(&mut s, &mut seq, 12_000, false, vec![]);
            assert_eq!(
                granted_conns(&e_rec),
                vec![ConnId(2)],
                "{row} {sched:?}: head must be admitted once post-exit sample sees freed memory"
            );
            invariants(&s);
        }
    }
}

#[test]
fn subsecond_undeclared_task_exit_peak_mb_keeps_head_helpable_until_post_exit_sample() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 12_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 12_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut runner = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut runner {
            w.est_ms = 0;
            w.group = "g-run".into();
        }
        assert_eq!(
            granted_conns(&request(&mut s, &mut seq, ConnId(1), None, runner)),
            vec![ConnId(1)]
        );
        sample_mem(&mut s, &mut seq, 7_000, false, vec![]);
        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Exit {
                    rc: 0,
                    peak_mb: 5_000,
                },
            },
        );

        let mut head = want_frame_mem(2, 2, PriorityClass::Gate, 11_500);
        if let ClientFrame::Want(w) = &mut head {
            w.est_ms = 30_000;
            w.group = "g-head".into();
        }
        assert!(granted_conns(&request(&mut s, &mut seq, ConnId(2), None, head)).is_empty());

        let mut small = want_frame_mem(1, 1, PriorityClass::Gate, 2_000);
        if let ClientFrame::Want(w) = &mut small {
            w.est_ms = 0;
            w.group = "g-small".into();
        }
        assert!(
            granted_conns(&request(&mut s, &mut seq, ConnId(3), None, small)).is_empty(),
            "{sched:?}: peak_mb must count toward releasable memory while task closes"
        );

        let e_close = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        assert!(
            granted_conns(&e_close).is_empty(),
            "{sched:?}: small task must not bypass helpable head on ConnClosed before next sample"
        );

        let e_rec = sample_mem(&mut s, &mut seq, 12_000, false, vec![]);
        assert_eq!(
            granted_conns(&e_rec),
            vec![ConnId(2)],
            "{sched:?}: head must be admitted once post-exit sample sees freed memory"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn oversize_head_with_outside_usage_and_empty_machine_runs_alone_at_lo() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 10_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        sample_mem(&mut s, &mut seq, 10_000, true, vec![]);

        let e = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem_and_cmem(2, 8, 10_000, 0, 0, PriorityClass::Gate),
        );
        let granted = e.iter().find_map(|ef| match ef {
            Effect::Send {
                conn: ConnId(1),
                frame: ServerFrame::GrantTask { cpus, mem_mb, .. },
            } => Some((*cpus, *mem_mb)),
            _ => None,
        });
        assert_eq!(
            granted,
            Some((2, 16_000)),
            "{sched:?}: oversize head on empty machine must run alone at lo=2 even with outside usage: {e:?}"
        );
        assert_eq!(s.world.reserved_mem_mb(), 16_000, "{sched:?}");
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn task_arriving_while_oversize_runs_alone_queues_even_with_zero_mem() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 16_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 20_000),
        );
        assert_eq!(granted_conns(&e1), vec![ConnId(1)], "{sched:?}");

        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame(1, 1, PriorityClass::Interactive, None),
        );
        assert!(
            granted_conns(&e2).is_empty(),
            "{sched:?}: 0-MB task must queue while oversize task runs alone: {e2:?}"
        );
        let e3 = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 100),
        );
        assert!(
            granted_conns(&e3).is_empty(),
            "{sched:?}: small memory task must queue while oversize task runs alone: {e3:?}"
        );
        s.world.check_invariants().unwrap();

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        let e_rel = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        assert_eq!(
            granted_conns(&e_rel),
            vec![ConnId(2), ConnId(3)],
            "{sched:?}: queued tasks must start once oversize finishes"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn oversize_waits_without_blocking_during_grace_then_drains_and_runs_alone() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 10_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut at = |s: &mut EngineState, mono_ms: u64, kind: WireKind| -> Vec<Effect> {
            seq += 1;
            let eff = step(s, &make_pkt(seq, mono_ms, kind));
            s.world.check_invariants().unwrap();
            eff
        };

        at(
            &mut s,
            100,
            WireKind::ConnOpened {
                conn: ConnId(1),
                peer: None,
                user: None,
            },
        );
        let e1 = at(
            &mut s,
            100,
            WireKind::Frame {
                conn: ConnId(1),
                frame: want_frame_mem(1, 1, PriorityClass::Gate, 1_000),
            },
        );
        assert_eq!(granted_conns(&e1), vec![ConnId(1)], "{sched:?}");

        at(
            &mut s,
            1_000,
            WireKind::ConnOpened {
                conn: ConnId(2),
                peer: None,
                user: None,
            },
        );
        let e2 = at(
            &mut s,
            1_000,
            WireKind::Frame {
                conn: ConnId(2),
                frame: want_frame_mem(2, 4, PriorityClass::Background, 20_000),
            },
        );
        assert!(granted_conns(&e2).is_empty(), "{sched:?}");

        let why_grace = s.world.tasks[&TaskId(2)]
            .last_blocked
            .as_ref()
            .map(|b| b.1.clone())
            .unwrap_or_default();
        assert!(
            why_grace.contains("20000")
                && why_grace.contains("16000")
                && why_grace.contains("alone")
                && why_grace.contains("draining in"),
            "{sched:?}: expected grace status with figures and countdown, got {why_grace:?}"
        );

        at(
            &mut s,
            10_000,
            WireKind::ConnOpened {
                conn: ConnId(3),
                peer: None,
                user: None,
            },
        );
        let e3 = at(
            &mut s,
            10_000,
            WireKind::Frame {
                conn: ConnId(3),
                frame: want_frame_mem(1, 1, PriorityClass::Background, 1_000),
            },
        );
        assert_eq!(
            granted_conns(&e3),
            vec![ConnId(3)],
            "{sched:?}: smaller task must be admitted while oversize waits within grace period"
        );

        at(&mut s, 602_000, WireKind::Tick);
        let why_drain = s.world.tasks[&TaskId(2)]
            .last_blocked
            .as_ref()
            .map(|b| b.1.clone())
            .unwrap_or_default();
        assert!(
            why_drain.contains("draining for an oversize job"),
            "{sched:?}: expected draining status after grace expiry, got {why_drain:?}"
        );

        at(
            &mut s,
            603_000,
            WireKind::ConnOpened {
                conn: ConnId(4),
                peer: None,
                user: None,
            },
        );
        let e4 = at(
            &mut s,
            603_000,
            WireKind::Frame {
                conn: ConnId(4),
                frame: want_frame_mem(1, 1, PriorityClass::Gate, 500),
            },
        );
        assert!(
            granted_conns(&e4).is_empty(),
            "{sched:?}: new task must be blocked while draining for oversize head: {e4:?}"
        );

        at(
            &mut s,
            604_000,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        let e_c1 = at(&mut s, 604_000, WireKind::ConnClosed { conn: ConnId(1) });
        assert!(
            granted_conns(&e_c1).is_empty(),
            "{sched:?}: oversize must wait until all running tasks finish"
        );

        at(
            &mut s,
            605_000,
            WireKind::Frame {
                conn: ConnId(3),
                frame: ClientFrame::Done,
            },
        );
        let e_c3 = at(&mut s, 605_000, WireKind::ConnClosed { conn: ConnId(3) });
        assert_eq!(
            granted_conns(&e_c3),
            vec![ConnId(2)],
            "{sched:?}: draining oversize head must run alone once machine drains"
        );
        assert_eq!(s.world.tasks[&TaskId(2)].grant.map(|g| g.cpus), Some(2));
        assert_eq!(s.world.reserved_mem_mb(), 16_000);

        at(
            &mut s,
            606_000,
            WireKind::Frame {
                conn: ConnId(2),
                frame: ClientFrame::Done,
            },
        );
        let e_c2 = at(&mut s, 606_000, WireKind::ConnClosed { conn: ConnId(2) });
        assert_eq!(
            granted_conns(&e_c2),
            vec![ConnId(4)],
            "{sched:?}: queued task must start after oversize finishes"
        );
    }
}

#[test]
fn oversize_container_vm_task_waits_for_non_container_tasks_and_runs_alone() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.container_vm_mem_mb = Some(4_096);
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 500),
        );
        assert_eq!(granted_conns(&e1), vec![ConnId(1)], "{sched:?}");

        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem_and_cmem(1, 4, 0, 100, 5_000, PriorityClass::Gate),
        );
        assert!(
            granted_conns(&e2).is_empty(),
            "{sched:?}: oversize VM task must wait for non-container tasks too: {e2:?}"
        );

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        let e_rel = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        assert_eq!(
            granted_conns(&e_rel),
            vec![ConnId(2)],
            "{sched:?}: oversize VM task must start once non-container task ends"
        );
        assert_eq!(s.world.tasks[&TaskId(2)].grant.map(|g| g.cpus), Some(1));
        assert_eq!(
            s.world.reserved_mem_mb(),
            s.world.host_mem_budget_mb(),
            "{sched:?}"
        );
        assert_eq!(s.world.host_mem_budget_mb(), 12_928, "{sched:?}");

        let e3 = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame(1, 1, PriorityClass::Gate, None),
        );
        assert!(
            granted_conns(&e3).is_empty(),
            "{sched:?}: non-container task must queue while oversize VM task runs alone"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn hard_ceiling_refuses_above_ceiling_and_runs_alone_between_budget_and_ceiling() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 18_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 12_000;
        cfg.mem_ceiling_mb = Some(24_000);
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e_refuse = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem(1, 2, PriorityClass::Gate, 26_000),
        );
        let err_wire = e_refuse.iter().find_map(|ef| match ef {
            Effect::Send {
                conn: ConnId(1),
                frame,
            } => Some(frame.to_wire()),
            _ => None,
        });
        assert!(
            err_wire.as_deref().is_some_and(|w| {
                w.starts_with("ERR unavailable ") && w.contains("26000") && w.contains("24000")
            }),
            "{sched:?}: expected ERR unavailable naming asked (26000) and ceiling (24000), got {e_refuse:?}"
        );
        assert!(
            e_refuse
                .iter()
                .any(|ef| matches!(ef, Effect::Close { conn: ConnId(1) })),
            "{sched:?}: refused connection must be closed: {e_refuse:?}"
        );
        assert!(
            s.world.is_idle(),
            "{sched:?}: refused task must not remain queued"
        );

        let e_alone = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(1, 2, PriorityClass::Gate, 20_000),
        );
        assert_eq!(
            granted_conns(&e_alone),
            vec![ConnId(2)],
            "{sched:?}: task between budget and ceiling must run alone: {e_alone:?}"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn zero_mem_ceiling_never_refuses_tasks() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 8_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 8_000;
        cfg.mem_ceiling_mb = Some(0);
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem(1, 2, PriorityClass::Gate, 1_000),
        );
        assert_eq!(
            granted_conns(&e),
            vec![ConnId(1)],
            "{sched:?}: a 0 MB ceiling must never refuse tasks: {e:?}"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn oversize_waits_for_pending_kill_and_active_lease_and_draining_stops_lease_grow() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(4, 8_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.alone_grace_s = 10;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 1_000),
        );
        assert_eq!(granted_conns(&e1), vec![ConnId(1)]);
        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Pgid {
                    pgid: 9001,
                    leader_start_time: None,
                },
            },
        );
        let e_kill = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        let (kill_op, kill_target) = e_kill
            .iter()
            .find_map(|ef| match ef {
                Effect::Kill { op, target, .. } => Some((*op, *target)),
                _ => None,
            })
            .expect("pending kill emitted");

        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(1, 2, PriorityClass::Gate, 10_000),
        );
        assert!(
            granted_conns(&e2).is_empty(),
            "{sched:?}: oversize must wait while PendingOp::Kill is pending"
        );
        s.world.check_invariants().unwrap();

        let e_done = send(
            &mut s,
            &mut seq,
            WireKind::KillDone {
                op: kill_op,
                target: kill_target,
                killed: true,
            },
        );
        assert_eq!(
            granted_conns(&e_done),
            vec![ConnId(2)],
            "{sched:?}: oversize must start once pending kill settles"
        );
        s.world.check_invariants().unwrap();

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(2),
                frame: ClientFrame::Done,
            },
        );
        send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });

        let e_hold = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame(2, 2, PriorityClass::Gate, None),
        );
        assert_eq!(granted_conns(&e_hold), vec![ConnId(3)]);

        let l_peer = ProcKey {
            pid: 700,
            start_time: 1,
        };
        let e_lease = request(
            &mut s,
            &mut seq,
            ConnId(4),
            Some(l_peer),
            req_frame(4, PriorityClass::Background, l_peer, vec![]),
        );
        drive_fifo_effects(&mut s, &mut seq, e_lease);
        assert_eq!(s.world.leases[&LeaseId(1)].root_charge_mc, 2_000);

        let e5 = request(
            &mut s,
            &mut seq,
            ConnId(5),
            None,
            want_frame_mem(1, 2, PriorityClass::Background, 10_000),
        );
        assert!(granted_conns(&e5).is_empty());

        seq += 1;
        let _ = step(&mut s, &make_pkt(seq, 20_000, WireKind::Tick));

        seq += 1;
        let _ = step(
            &mut s,
            &make_pkt(
                seq,
                20_100,
                WireKind::Frame {
                    conn: ConnId(3),
                    frame: ClientFrame::Done,
                },
            ),
        );
        seq += 1;
        let e_c3 = step(
            &mut s,
            &make_pkt(seq, 20_100, WireKind::ConnClosed { conn: ConnId(3) }),
        );
        assert!(
            !e_c3.iter().any(|ef| matches!(ef, Effect::PutTokens { .. })),
            "{sched:?}: draining oversize head must block lease Grow: {e_c3:?}"
        );
        assert!(
            granted_conns(&e_c3).is_empty(),
            "{sched:?}: oversize must still wait for active lease"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn cmem_pw_only_triggers_lazy_vm_probe_and_narrows_easy_backfill_by_vm_guard() {
    let mut cfg = EngineConfig::new(8, 24_000);
    cfg.sched = SchedMode::Easy;
    cfg.reserve = 0;
    cfg.container_vm_probe_enabled = true;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0;

    let want_cmem = |min, max, cfix, cpw, est_ms| {
        let mut f = want_frame(min, max, PriorityClass::Gate, None);
        if let ClientFrame::Want(w) = &mut f {
            w.container_mem_mb = cfix;
            w.container_mem_per_worker_mb = cpw;
            w.est_ms = est_ms;
        }
        f
    };

    let eff1 = request(
        &mut s,
        &mut seq,
        ConnId(1),
        None,
        want_cmem(1, 4, 0, 500, 10_000),
    );
    let probe_op = eff1
        .iter()
        .find_map(|e| match e {
            Effect::ProbeContainerVm { op } => Some(*op),
            _ => None,
        })
        .expect("cmem_pw-only task must trigger ProbeContainerVm");
    assert!(s.world.tasks.values().all(|t| t.grant.is_none()));

    let eff_probed = send(
        &mut s,
        &mut seq,
        WireKind::ContainerVmProbed {
            op: probe_op,
            vm_mem_mb: Some(8_192),
        },
    );
    let g1 = eff_probed
        .iter()
        .find_map(|e| match e {
            Effect::Send {
                conn: ConnId(1),
                frame:
                    ServerFrame::GrantTask {
                        cpus,
                        mem_mb,
                        cmem_host_mb,
                        cmem_vm_mb,
                        ..
                    },
            } => Some((*cpus, *mem_mb, *cmem_host_mb, *cmem_vm_mb)),
            _ => None,
        })
        .expect("task 1 granted after probe");
    assert_eq!(g1, (4, 0, 0, 2_000));
    assert_eq!(s.world.reserved_container_mem_mb(), 2_000);
    s.world.check_invariants().unwrap();

    let eff2 = request(
        &mut s,
        &mut seq,
        ConnId(2),
        None,
        want_cmem(5, 6, 500, 500, 20_000),
    );
    assert!(
        !eff2.iter().any(|e| matches!(
            e,
            Effect::Send {
                conn: ConnId(2),
                frame: ServerFrame::GrantTask { .. }
            }
        )),
        "head must wait for CPUs"
    );

    let mut f3 = want_cmem(1, 4, 500, 1_000, 0);
    if let ClientFrame::Want(w) = &mut f3 {
        w.group = "younger-run".into();
    }
    let eff3 = request(&mut s, &mut seq, ConnId(3), None, f3);
    let g3 = eff3
        .iter()
        .find_map(|e| match e {
            Effect::Send {
                conn: ConnId(3),
                frame:
                    ServerFrame::GrantTask {
                        cpus,
                        mem_mb,
                        cmem_host_mb,
                        cmem_vm_mb,
                        ..
                    },
            } => Some((*cpus, *mem_mb, *cmem_host_mb, *cmem_vm_mb)),
            _ => None,
        })
        .expect("backfill candidate narrowed by unused VM guard");
    assert_eq!(g3, (2, 0, 0, 2_500));
    assert_eq!(s.world.reserved_container_mem_mb(), 4_500);
    s.world.check_invariants().unwrap();
}

#[test]
fn container_mem_per_worker_lowest_booking_drives_oversize_run_alone_and_ceiling_refusal() {
    use crate::engine::types::OversizeKind;

    let want_cmem_pw =
        |cpu_min: usize, cpu_max: usize, mem_fixed: usize, cmem_fixed: usize, cmem_pw: usize| {
            let mut f = want_frame_mem_and_cmem(
                cpu_min,
                cpu_max,
                0,
                mem_fixed,
                cmem_fixed,
                PriorityClass::Gate,
            );
            if let ClientFrame::Want(w) = &mut f {
                w.container_mem_per_worker_mb = cmem_pw;
            }
            f
        };

    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 4_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.alone_grace_s = 10;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;
        let mut at = |s: &mut EngineState, mono_ms: u64, kind: WireKind| -> Vec<Effect> {
            seq += 1;
            let eff = step(s, &make_pkt(seq, mono_ms, kind));
            s.world.check_invariants().unwrap();
            eff
        };

        at(
            &mut s,
            100,
            WireKind::ConnOpened {
                conn: ConnId(1),
                peer: None,
                user: None,
            },
        );
        let e1 = at(
            &mut s,
            100,
            WireKind::Frame {
                conn: ConnId(1),
                frame: want_frame_mem(1, 1, PriorityClass::Gate, 500),
            },
        );
        assert_eq!(granted_conns(&e1), vec![ConnId(1)], "{sched:?}");

        at(
            &mut s,
            1_000,
            WireKind::ConnOpened {
                conn: ConnId(2),
                peer: None,
                user: None,
            },
        );
        let e2 = at(
            &mut s,
            1_000,
            WireKind::Frame {
                conn: ConnId(2),
                frame: want_cmem_pw(4, 8, 500, 1_000, 1_000),
            },
        );
        assert!(
            granted_conns(&e2).is_empty(),
            "{sched:?}: host-oversize cmem_pw task must wait while task 1 runs"
        );
        let why_grace = s.world.tasks[&TaskId(2)]
            .last_blocked
            .as_ref()
            .map(|b| b.1.clone())
            .unwrap_or_default();
        assert!(
            why_grace.contains("5500")
                && why_grace.contains("4000")
                && why_grace.contains("draining in"),
            "{sched:?}: expected grace reason naming lowest booking 5500/4000, got {why_grace:?}"
        );

        at(
            &mut s,
            5_000,
            WireKind::ConnOpened {
                conn: ConnId(3),
                peer: None,
                user: None,
            },
        );
        let e3 = at(
            &mut s,
            5_000,
            WireKind::Frame {
                conn: ConnId(3),
                frame: want_frame_mem(1, 1, PriorityClass::Gate, 500),
            },
        );
        assert_eq!(
            granted_conns(&e3),
            vec![ConnId(3)],
            "{sched:?}: small task must pass during grace"
        );

        at(
            &mut s,
            12_000,
            WireKind::ConnOpened {
                conn: ConnId(4),
                peer: None,
                user: None,
            },
        );
        let e4 = at(
            &mut s,
            12_000,
            WireKind::Frame {
                conn: ConnId(4),
                frame: want_frame_mem(1, 1, PriorityClass::Gate, 500),
            },
        );
        assert!(
            granted_conns(&e4).is_empty(),
            "{sched:?}: draining cmem_pw oversize task must block new admissions"
        );

        for conn in [ConnId(1), ConnId(3)] {
            at(
                &mut s,
                13_000,
                WireKind::Frame {
                    conn,
                    frame: ClientFrame::Done,
                },
            );
        }
        at(&mut s, 13_000, WireKind::ConnClosed { conn: ConnId(1) });
        let e_alone = at(&mut s, 13_000, WireKind::ConnClosed { conn: ConnId(3) });
        let grant = e_alone
            .iter()
            .find_map(|ef| match ef {
                Effect::Send {
                    conn: ConnId(2),
                    frame:
                        ServerFrame::GrantTask {
                            cpus,
                            mem_mb,
                            cmem_host_mb,
                            alone,
                            asked_client_mb,
                            ..
                        },
                } => Some((*cpus, *mem_mb, *cmem_host_mb, *alone, *asked_client_mb)),
                _ => None,
            })
            .expect("cmem_pw oversize task must be granted to run alone once machine clears");
        assert_eq!(
            grant,
            (
                4,
                500,
                3_500,
                Some(OversizeKind::HostMem {
                    asked_mb: 5_500,
                    budget_mb: 4_000,
                }),
                Some(500),
            ),
            "{sched:?}"
        );

        let mut vm_cfg = EngineConfig::new(8, 16_000);
        vm_cfg.sched = sched;
        vm_cfg.reserve = 0;
        vm_cfg.container_vm_mem_mb = Some(4_096);
        let mut s_vm = EngineState::new(vm_cfg, 1_700_000_000_000);
        let mut seq_vm = 0u64;

        let e_bg = request(
            &mut s_vm,
            &mut seq_vm,
            ConnId(1),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 500),
        );
        assert_eq!(granted_conns(&e_bg), vec![ConnId(1)], "{sched:?}");

        let e_vm_wait = request(
            &mut s_vm,
            &mut seq_vm,
            ConnId(2),
            None,
            want_cmem_pw(4, 8, 200, 500, 1_000),
        );
        assert!(
            granted_conns(&e_vm_wait).is_empty(),
            "{sched:?}: VM-oversize cmem_pw task must wait for non-container task too"
        );
        let why_vm = s_vm.world.tasks[&TaskId(2)]
            .last_blocked
            .as_ref()
            .map(|b| b.1.clone())
            .unwrap_or_default();
        assert!(
            why_vm.contains("4500") && why_vm.contains("3072"),
            "{sched:?}: expected VM oversize reason naming 4500/3072, got {why_vm:?}"
        );

        send(
            &mut s_vm,
            &mut seq_vm,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        let e_vm_alone = send(
            &mut s_vm,
            &mut seq_vm,
            WireKind::ConnClosed { conn: ConnId(1) },
        );
        let vm_grant = e_vm_alone
            .iter()
            .find_map(|ef| match ef {
                Effect::Send {
                    conn: ConnId(2),
                    frame:
                        ServerFrame::GrantTask {
                            cpus,
                            mem_mb,
                            cmem_host_mb,
                            alone,
                            asked_client_mb,
                            ..
                        },
                } => Some((*cpus, *mem_mb, *cmem_host_mb, *alone, *asked_client_mb)),
                _ => None,
            })
            .expect("VM-oversize cmem_pw task must run alone once machine clears");
        assert_eq!(
            vm_grant,
            (
                4,
                200,
                0,
                Some(OversizeKind::ContainerVm {
                    asked_mb: 4_500,
                    budget_mb: 3_072,
                }),
                Some(200),
            ),
            "{sched:?}"
        );
        assert_eq!(s_vm.world.reserved_container_mem_mb(), 4_500, "{sched:?}");
        s_vm.world.check_invariants().unwrap();

        let mut ceil_cfg = EngineConfig::new(8, 4_000);
        ceil_cfg.sched = sched;
        ceil_cfg.reserve = 0;
        ceil_cfg.mem_ceiling_mb = Some(5_000);
        let mut s_ceil = EngineState::new(ceil_cfg, 1_700_000_000_000);
        let mut seq_ceil = 0u64;

        let e_refuse = request(
            &mut s_ceil,
            &mut seq_ceil,
            ConnId(1),
            None,
            want_cmem_pw(4, 8, 500, 1_000, 1_000),
        );
        let err_wire = e_refuse.iter().find_map(|ef| match ef {
            Effect::Send {
                conn: ConnId(1),
                frame,
            } => Some(frame.to_wire()),
            _ => None,
        });
        assert!(
            err_wire.as_deref().is_some_and(|w| {
                w.starts_with("ERR unavailable ") && w.contains("5500") && w.contains("5000")
            }),
            "{sched:?}: expected ERR unavailable naming 5500 and ceiling 5000, got {e_refuse:?}"
        );
        assert!(s_ceil.world.is_idle(), "{sched:?}");
    }
}

#[test]
fn macos_vm_present_books_container_on_vm_only_and_leaves_host_capacity_for_clients() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 12_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 12_000;
        cfg.container_vm_probe_enabled = true;
        cfg.container_vm_mem_mb = Some(4_096);
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 512, 2_048, PriorityClass::Gate),
        );
        assert!(
            e1.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(1),
                    frame: ServerFrame::GrantTask {
                        cpus: 1,
                        mem_mb: 512,
                        cmem_host_mb: 0,
                        ..
                    }
                }
            )),
            "{sched:?}: VM host must book only client mem on host (cmem_host_mb=0): {e1:?}"
        );
        assert_eq!(s.world.reserved_mem_mb(), 512, "{sched:?}");
        assert_eq!(s.world.reserved_container_mem_mb(), 2_048, "{sched:?}");

        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 6_500),
        );
        assert_eq!(
            granted_conns(&e2),
            vec![ConnId(2)],
            "{sched:?}: 6500 MB client task must fit alongside 512 MB client + 2048 MB VM task: {e2:?}"
        );
        assert_eq!(s.world.reserved_mem_mb(), 7_012, "{sched:?}");

        let e3 = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 512, 2_048, PriorityClass::Gate),
        );
        assert!(
            granted_conns(&e3).is_empty(),
            "{sched:?}: second 2048 MB VM task must wait on 3072 MB VM budget"
        );
        assert_eq!(
            s.world.tasks[&TaskId(3)].last_blocked.as_ref().map(|b| b.0),
            Some(crate::engine::types::BlockReason::ContainerMem),
            "{sched:?}: second VM task must block on container_mem"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn macos_vm_absent_and_cold_do_not_book_phantom_host_memory_for_containers() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 12_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 12_000;
        cfg.container_vm_probe_enabled = true;
        cfg.container_vm_mem_mb = None;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 512, 2_048, PriorityClass::Gate),
        );
        let probe_op = e1
            .iter()
            .find_map(|ef| match ef {
                Effect::ProbeContainerVm { op } => Some(*op),
                _ => None,
            })
            .expect("lazy probe emitted");
        let e_down = send(
            &mut s,
            &mut seq,
            WireKind::ContainerVmProbed {
                op: probe_op,
                vm_mem_mb: None,
            },
        );
        assert!(
            e_down.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(1),
                    frame: ServerFrame::GrantTask {
                        cpus: 1,
                        mem_mb: 512,
                        cmem_host_mb: 0,
                        ..
                    }
                }
            )),
            "{sched:?}: macOS with VM down must not book phantom cmem on host: {e_down:?}"
        );
        assert_eq!(s.world.reserved_mem_mb(), 512, "{sched:?}");
        assert_eq!(s.world.reserved_container_mem_mb(), 0, "{sched:?}");

        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 11_000),
        );
        assert_eq!(
            granted_conns(&e2),
            vec![ConnId(2)],
            "{sched:?}: 11000 MB client must fit when VM is down and no phantom cmem was booked"
        );
        assert_eq!(s.world.reserved_mem_mb(), 11_512, "{sched:?}");

        let tick = send(&mut s, &mut seq, WireKind::Tick);
        let sample_op = tick
            .iter()
            .find_map(|ef| match ef {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("sample op");
        send(
            &mut s,
            &mut seq,
            WireKind::Sampled {
                op: sample_op,
                sample: Box::new(crate::engine::wire::MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 0,
                    ours_mc: 0,
                    yielding_mc: 0,
                    per_root: Vec::new(),
                    mem_avail_mb: 12_000,
                    mem_ceiling_mb: None,
                    container_vm_mem_mb: Some(4_096),
                    daemon_mem_mb: None,
                    daemon_anon_mb: None,
                    swap_used_bytes: None,
                    swap_in_bytes_per_sec: None,
                    swap_out_bytes_per_sec: None,
                    mem_pressure: false,
                    pressure_label: "normal".into(),
                    load1: 0.0,
                    psi_cpu_pct: None,
                    run_liveness: Vec::new(),
                    slice_mem_supported: false,
                }),
            },
        );
        s.world.check_invariants().unwrap();
        assert_eq!(s.world.container_budget_mb(), Some(3_072), "{sched:?}");
        assert_eq!(s.world.host_mem_budget_mb(), 12_000, "{sched:?}");

        let e3 = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 100, 1_024, PriorityClass::Gate),
        );
        assert_eq!(granted_conns(&e3), vec![ConnId(3)], "{sched:?}");
        assert_eq!(s.world.host_mem_budget_mb(), 8_928, "{sched:?}");
        assert_eq!(s.world.free_mem_mb(), 0, "{sched:?}");
        s.world.check_invariants().unwrap();

        for conn in [ConnId(1), ConnId(2)] {
            send(
                &mut s,
                &mut seq,
                WireKind::Frame {
                    conn,
                    frame: ClientFrame::Done,
                },
            );
            send(&mut s, &mut seq, WireKind::ConnClosed { conn });
        }
        assert_eq!(s.world.reserved_mem_mb(), 100, "{sched:?}");
        assert_eq!(s.world.free_mem_mb(), 8_828, "{sched:?}");

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(3),
                frame: ClientFrame::Done,
            },
        );
        send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(3) });
        assert_eq!(s.world.reserved_mem_mb(), 0, "{sched:?}");
        assert_eq!(s.world.host_mem_budget_mb(), 12_000, "{sched:?}");
        assert_eq!(s.world.free_mem_mb(), 12_000, "{sched:?}");
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn linux_container_mem_still_books_host_memory_regression() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 4_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 4_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 512, 2_048, PriorityClass::Gate),
        );
        assert!(
            e1.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(1),
                    frame: ServerFrame::GrantTask {
                        cpus: 1,
                        mem_mb: 512,
                        cmem_host_mb: 2_048,
                        ..
                    }
                }
            )),
            "{sched:?}: Linux must keep booking container memory on host: {e1:?}"
        );
        assert_eq!(s.world.reserved_mem_mb(), 2_560, "{sched:?}");
        assert_eq!(s.world.reserved_container_mem_mb(), 0, "{sched:?}");

        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 2_000),
        );
        assert!(granted_conns(&e2).is_empty(), "{sched:?}");
        assert_eq!(
            s.world.tasks[&TaskId(2)].last_blocked.as_ref().map(|b| b.0),
            Some(crate::engine::types::BlockReason::Mem),
            "{sched:?}"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn container_peak_mb_is_mirrored_in_task_event_and_omitted_when_absent() {
    let mut s = EngineState::new(EngineConfig::new(4, 8_000), 1_700_000_000_000);
    let mut seq = 0u64;

    for (conn, docker) in [(1, None), (3, Some((0, 300)))] {
        let mut want = want_frame_mem_and_cmem(1, 1, 0, 256, 1_024, PriorityClass::Gate);
        if let ClientFrame::Want(w) = &mut want {
            w.docker_declared = docker;
        }
        request(&mut s, &mut seq, ConnId(conn), None, want);
        for frame in [
            ClientFrame::Done,
            ClientFrame::ContainerPeakMb { mb: 840 },
            ClientFrame::Exit {
                rc: 0,
                peak_mb: 1_100,
            },
        ] {
            let conn = ConnId(conn);
            send(&mut s, &mut seq, WireKind::Frame { conn, frame });
        }
        let closed = send(
            &mut s,
            &mut seq,
            WireKind::ConnClosed { conn: ConnId(conn) },
        );
        let rec = closed
            .iter()
            .find_map(|ef| match ef {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::Task(t) => Some(t),
                    _ => None,
                },
                _ => None,
            })
            .expect("task record");
        let peak = (rec.container_peak_mb, rec.docker_peak_mb);
        let floors = (rec.container_mem_mb, rec.container_mem_per_worker_mb);
        let learned = (
            rec.container_mem_learned_mb,
            rec.container_mem_learned_per_worker_mb,
        );
        if docker.is_none() {
            assert_eq!(
                (peak, floors, learned),
                ((Some(840), None), (1_024, 0), (None, None))
            );
            let j = serde_json::to_value(rec).unwrap();
            assert_eq!(j["container_peak_mb"], 840);
            assert!(j.get("docker").is_none(), "{j}");
        } else {
            assert!(rec.docker);
            assert_eq!(
                (peak, floors, learned),
                ((None, Some(840)), (0, 300), (Some(1_024), Some(0)))
            );
        }
    }

    request(
        &mut s,
        &mut seq,
        ConnId(2),
        None,
        want_frame_mem(1, 1, PriorityClass::Gate, 256),
    );
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Done,
        },
    );
    let e_close2 = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
    let rec2 = e_close2
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Task(t) => Some(t),
                _ => None,
            },
            _ => None,
        })
        .expect("task 2 record");
    assert_eq!(rec2.container_peak_mb, None);
    let j2 = serde_json::to_value(rec2).unwrap();
    assert!(j2.get("container_peak_mb").is_none(), "{j2}");
}

#[test]
fn container_cgroup_and_left_running_are_recorded_when_reported_and_omitted_otherwise() {
    let mut s = EngineState::new(EngineConfig::new(4, 8_000), 1_700_000_000_000);
    let mut seq = 0u64;

    request(
        &mut s,
        &mut seq,
        ConnId(1),
        None,
        want_frame_mem(1, 2, PriorityClass::Gate, 512),
    );
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::RootfulTwin,
        },
    );
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::ContainerLeftRunning,
        },
    );
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Exit {
                rc: 0,
                peak_mb: 3_100,
            },
        },
    );
    let e_close1 = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    let rec1 = task_record_for(&e_close1, "t");
    assert_eq!(rec1.container_cgroup.as_deref(), Some("rootful-twin"));
    assert!(rec1.container_left_running);
    let j1 = serde_json::to_value(&rec1).unwrap();
    assert_eq!(j1["container_cgroup"], "rootful-twin");
    assert_eq!(j1["container_left_running"], true);

    request(
        &mut s,
        &mut seq,
        ConnId(2),
        None,
        want_frame_mem(1, 2, PriorityClass::Gate, 512),
    );
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Done,
        },
    );
    let e_close2 = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
    let rec2 = task_record_for(&e_close2, "t");
    assert_eq!(rec2.container_cgroup, None);
    assert!(!rec2.container_left_running);
    let j2 = serde_json::to_value(&rec2).unwrap();
    assert!(j2.get("container_cgroup").is_none(), "{j2}");
    assert!(j2.get("container_left_running").is_none(), "{j2}");
}

#[test]
fn daemon_telemetry_records_max_delta_and_concurrency_for_unmeasured_tasks_only() {
    let cfg = EngineConfig::new(8, 16_000);
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    let sample_daemon =
        |s: &mut EngineState, seq: &mut u64, expect_requested: bool, daemon_mem_mb: Option<u64>| {
            let tick = send(s, seq, WireKind::Tick);
            let (op, requested) = tick
                .iter()
                .find_map(|ef| match ef {
                    Effect::SampleMachine {
                        op,
                        sample_daemon_mem,
                        ..
                    } => Some((*op, *sample_daemon_mem)),
                    _ => None,
                })
                .expect("sample op");
            assert_eq!(
                requested, expect_requested,
                "unexpected sample_daemon_mem flag on tick"
            );
            send(
                s,
                seq,
                WireKind::Sampled {
                    op,
                    sample: Box::new(crate::engine::wire::MachineSample {
                        dt_ms: 1_000,
                        busy_mc: 0,
                        ours_mc: 0,
                        yielding_mc: 0,
                        per_root: Vec::new(),
                        mem_avail_mb: 16_000,
                        mem_ceiling_mb: None,
                        container_vm_mem_mb: None,
                        daemon_mem_mb: if requested { daemon_mem_mb } else { None },
                        daemon_anon_mb: None,
                        swap_used_bytes: None,
                        swap_in_bytes_per_sec: None,
                        swap_out_bytes_per_sec: None,
                        mem_pressure: false,
                        pressure_label: "normal".into(),
                        load1: 0.0,
                        psi_cpu_pct: None,
                        run_liveness: Vec::new(),
                        slice_mem_supported: false,
                    }),
                },
            );
        };

    let want_unmeasured = || {
        let mut f = want_frame_mem(1, 1, PriorityClass::Gate, 512);
        if let ClientFrame::Want(ref mut w) = f {
            w.unmeasured = true;
        }
        f
    };

    sample_daemon(&mut s, &mut seq, false, Some(200));
    request(
        &mut s,
        &mut seq,
        ConnId(2),
        None,
        want_frame_mem(1, 1, PriorityClass::Gate, 512),
    );
    sample_daemon(&mut s, &mut seq, false, Some(200));

    request(&mut s, &mut seq, ConnId(1), None, want_unmeasured());
    sample_daemon(&mut s, &mut seq, true, Some(200));
    sample_daemon(&mut s, &mut seq, true, Some(550));
    sample_daemon(&mut s, &mut seq, true, Some(400));

    let e_done1 = send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    assert!(
        e_done1.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                conn: ConnId(1),
                frame: ServerFrame::DaemonStats {
                    peak_mb: 350,
                    shared: 1,
                    anon_peak_mb: None,
                }
            }
        )),
        "expected DaemonStats dmb=350 dsh=1 on DONE for lone unmeasured task: {e_done1:?}"
    );
    let e_close1 = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    let rec1 = e_close1
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Task(t) => Some(t),
                _ => None,
            },
            _ => None,
        })
        .expect("task 1 record");
    assert_eq!(rec1.daemon_base_mb, Some(200));
    assert_eq!(rec1.daemon_peak_mb, Some(350));
    assert_eq!(rec1.daemon_shared, Some(1));

    let e_done_m = send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Done,
        },
    );
    assert!(
        !e_done_m.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                frame: ServerFrame::DaemonStats { .. },
                ..
            }
        )),
        "measured task must not receive DaemonStats"
    );
    let e_close_m = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
    let rec_m = e_close_m
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Task(t) => Some(t),
                _ => None,
            },
            _ => None,
        })
        .expect("measured task record");
    let jm = serde_json::to_value(rec_m).unwrap();
    assert!(jm.get("daemon_peak_mb").is_none(), "{jm}");
    assert!(jm.get("daemon_shared").is_none(), "{jm}");
    assert!(jm.get("daemon_base_mb").is_none(), "{jm}");

    request(&mut s, &mut seq, ConnId(3), None, want_unmeasured());
    request(&mut s, &mut seq, ConnId(4), None, want_unmeasured());
    sample_daemon(&mut s, &mut seq, true, Some(900));

    for cid in [ConnId(3), ConnId(4)] {
        let e_done = send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: cid,
                frame: ClientFrame::Done,
            },
        );
        assert!(
            e_done.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn,
                    frame: ServerFrame::DaemonStats {
                        peak_mb: 500,
                        shared: 2,
                        anon_peak_mb: None,
                    }
                } if *conn == cid
            )),
            "expected shared=2 upper bound for {cid:?}: {e_done:?}"
        );
        let e_close = send(&mut s, &mut seq, WireKind::ConnClosed { conn: cid });
        let rec = e_close
            .iter()
            .find_map(|ef| match ef {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::Task(t) => Some(t),
                    _ => None,
                },
                _ => None,
            })
            .expect("unmeasured task record");
        assert_eq!(rec.daemon_base_mb, Some(400));
        assert_eq!(rec.daemon_peak_mb, Some(500));
        assert_eq!(rec.daemon_shared, Some(2));
    }

    sample_daemon(&mut s, &mut seq, false, Some(900));

    request(&mut s, &mut seq, ConnId(5), None, want_unmeasured());
    sample_daemon(&mut s, &mut seq, true, None);
    let e_done5 = send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(5),
            frame: ClientFrame::Done,
        },
    );
    assert!(!e_done5.iter().any(|ef| matches!(
        ef,
        Effect::Send {
            frame: ServerFrame::DaemonStats { .. },
            ..
        }
    )));
    let e_close5 = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(5) });
    let rec5 = e_close5
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Task(t) => Some(t),
                _ => None,
            },
            _ => None,
        })
        .expect("task 5 record");
    let j5 = serde_json::to_value(rec5).unwrap();
    assert!(j5.get("daemon_peak_mb").is_none(), "{j5}");
    assert!(j5.get("daemon_shared").is_none(), "{j5}");
    assert!(j5.get("daemon_base_mb").is_none(), "{j5}");
}

#[test]
fn daemon_anon_mb_flows_unconditionally_to_samples_snapshots_http_status_and_unmeasured_tasks() {
    use crate::engine::effect::{build_http_status, build_snapshot};
    use crate::engine::schedule::SchedulePlan;

    let cfg = EngineConfig::new(8, 16_000);
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    let send_sample = |s: &mut EngineState,
                       seq: &mut u64,
                       expect_mem_req: bool,
                       daemon_mem_mb: Option<u64>,
                       daemon_anon_mb: Option<u64>| {
        let tick = send(s, seq, WireKind::Tick);
        let (op, requested) = tick
            .iter()
            .find_map(|ef| match ef {
                Effect::SampleMachine {
                    op,
                    sample_daemon_mem,
                    ..
                } => Some((*op, *sample_daemon_mem)),
                _ => None,
            })
            .expect("sample op");
        assert_eq!(requested, expect_mem_req);
        send(
            s,
            seq,
            WireKind::Sampled {
                op,
                sample: Box::new(crate::engine::wire::MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 0,
                    ours_mc: 0,
                    yielding_mc: 0,
                    per_root: Vec::new(),
                    mem_avail_mb: 16_000,
                    mem_ceiling_mb: None,
                    container_vm_mem_mb: None,
                    daemon_mem_mb: if requested { daemon_mem_mb } else { None },
                    daemon_anon_mb,
                    swap_used_bytes: None,
                    swap_in_bytes_per_sec: None,
                    swap_out_bytes_per_sec: None,
                    mem_pressure: false,
                    pressure_label: "normal".into(),
                    load1: 0.0,
                    psi_cpu_pct: None,
                    run_liveness: Vec::new(),
                    slice_mem_supported: false,
                }),
            },
        )
    };

    let effs = send_sample(&mut s, &mut seq, false, Some(500), Some(120));
    let sample_rec = effs
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Sample(sr) => Some(sr),
                _ => None,
            },
            _ => None,
        })
        .expect("initial 10s sample record");
    assert_eq!(sample_rec.daemon_anon_mb, Some(120));

    let snap_idle = build_snapshot(&s.world, &SchedulePlan::default());
    assert_eq!(snap_idle.daemon_anon_mb, Some(120));
    let http_idle = build_http_status(&s.world, "orchestra");
    assert_eq!(http_idle.daemon_anon_mb, Some(120));

    request(
        &mut s,
        &mut seq,
        ConnId(1),
        None,
        want_frame_mem(1, 1, PriorityClass::Gate, 512),
    );
    let mut unm = want_frame_mem(1, 1, PriorityClass::Gate, 512);
    if let ClientFrame::Want(ref mut w) = unm {
        w.unmeasured = true;
    }
    request(&mut s, &mut seq, ConnId(2), None, unm);

    send_sample(&mut s, &mut seq, true, Some(800), Some(470));
    send_sample(&mut s, &mut seq, true, Some(1050), Some(300));

    let snap_run = build_snapshot(&s.world, &SchedulePlan::default());
    assert_eq!(snap_run.daemon_anon_mb, Some(300));
    let tv_measured = snap_run
        .running
        .iter()
        .find(|t| t.unmeasured.is_none())
        .unwrap();
    assert_eq!(tv_measured.daemon_anon_current_mb, None);
    assert_eq!(tv_measured.daemon_anon_peak_mb, None);
    let tv_unm = snap_run
        .running
        .iter()
        .find(|t| t.unmeasured == Some(true))
        .unwrap();
    assert_eq!(tv_unm.daemon_current_mb, Some(250));
    assert_eq!(tv_unm.daemon_peak_mb, Some(250));
    assert_eq!(tv_unm.daemon_anon_current_mb, Some(180));
    assert_eq!(tv_unm.daemon_anon_peak_mb, Some(350));
    assert_eq!(tv_unm.daemon_shared, Some(1));

    let e_done = send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(2),
            frame: ClientFrame::Done,
        },
    );
    assert!(
        e_done.iter().any(|ef| matches!(
            ef,
            Effect::Send {
                conn: ConnId(2),
                frame: ServerFrame::DaemonStats {
                    peak_mb: 250,
                    shared: 1,
                    anon_peak_mb: Some(350),
                }
            }
        )),
        "expected DaemonStats with anon_peak_mb=Some(350): {e_done:?}"
    );
    let e_close = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
    let rec = e_close
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Task(t) => Some(t),
                _ => None,
            },
            _ => None,
        })
        .expect("unmeasured task record");
    assert_eq!(rec.daemon_base_mb, Some(800));
    assert_eq!(rec.daemon_peak_mb, Some(250));
    assert_eq!(rec.daemon_anon_base_mb, Some(120));
    assert_eq!(rec.daemon_anon_peak_mb, Some(350));
    assert_eq!(rec.daemon_shared, Some(1));

    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    let e_close_m = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    let rec_m = e_close_m
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Task(t) => Some(t),
                _ => None,
            },
            _ => None,
        })
        .expect("measured task record");
    let jm = serde_json::to_value(rec_m).unwrap();
    assert!(jm.get("daemon_anon_peak_mb").is_none(), "{jm}");
    assert!(jm.get("daemon_anon_base_mb").is_none(), "{jm}");

    send_sample(&mut s, &mut seq, false, None, None);
    let snap_none =
        serde_json::to_value(build_snapshot(&s.world, &SchedulePlan::default())).unwrap();
    assert!(snap_none.get("daemon_anon_mb").is_none(), "{snap_none}");
    let http_none = serde_json::to_value(build_http_status(&s.world, "macbook")).unwrap();
    assert!(http_none.get("daemon_anon_mb").is_none(), "{http_none}");
}

#[test]
fn macos_never_running_container_task_keeps_full_default_budget_with_and_without_vm() {
    let phys_mb = 36_864;
    let base_budget = crate::engine::types::default_mem_budget_mb(phys_mb, None, None);
    for vm_mb in [None, Some(8_192), Some(28_672)] {
        let mut cfg = EngineConfig::new(8, base_budget);
        cfg.sched = SchedMode::Group;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = phys_mb;
        cfg.container_vm_probe_enabled = true;
        cfg.container_vm_mem_mb = vm_mb;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 12_288),
        );
        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 12_288),
        );
        assert_eq!(
            granted_conns(&e1),
            vec![ConnId(1)],
            "vm={vm_mb:?}: first 12 GiB host task must start"
        );
        assert_eq!(
            granted_conns(&e2),
            vec![ConnId(2)],
            "vm={vm_mb:?}: second 12 GiB host task must run concurrently when no container task is booked"
        );
        assert_eq!(s.world.host_mem_budget_mb(), base_budget, "vm={vm_mb:?}");
        assert!(!s.world.has_run_alone_active(), "vm={vm_mb:?}");
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn macos_host_budget_switches_while_container_task_booked_and_returns_after() {
    let phys_mb = 36_864;
    let base_budget = crate::engine::types::default_mem_budget_mb(phys_mb, None, None);

    {
        let mut cfg = EngineConfig::new(8, base_budget);
        cfg.sched = SchedMode::Group;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = phys_mb;
        cfg.container_vm_probe_enabled = true;
        cfg.container_vm_mem_mb = Some(8_192);
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        assert_eq!(s.world.host_mem_budget_mb(), 27_648);

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 512, 2_048, PriorityClass::Gate),
        );
        assert_eq!(granted_conns(&e1), vec![ConnId(1)]);
        assert_eq!(s.world.host_mem_budget_mb(), 21_504);

        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 20_000),
        );
        assert_eq!(granted_conns(&e2), vec![ConnId(2)]);

        let e3 = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 2_000),
        );
        assert!(granted_conns(&e3).is_empty());

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        let e_rel = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        assert_eq!(s.world.host_mem_budget_mb(), 27_648);
        assert_eq!(granted_conns(&e_rel), vec![ConnId(3)]);
        s.world.check_invariants().unwrap();
    }

    {
        let mut cfg = EngineConfig::new(8, base_budget);
        cfg.sched = SchedMode::Group;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = phys_mb;
        cfg.container_vm_probe_enabled = true;
        cfg.container_vm_mem_mb = Some(28_672);
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e_host = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 10_000),
        );
        assert_eq!(granted_conns(&e_host), vec![ConnId(1)]);

        let e_cmem = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 512, 4_096, PriorityClass::Gate),
        );
        assert_eq!(granted_conns(&e_cmem), vec![ConnId(2)]);
        assert_eq!(s.world.host_mem_budget_mb(), 6_144);
        assert_eq!(s.world.host_mem_debt_mb, 10_512 - 6_144);
        s.world.check_invariants().unwrap();

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        assert_eq!(s.world.host_mem_debt_mb, 0);

        let e3 = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 2_560),
        );
        let e4 = request(
            &mut s,
            &mut seq,
            ConnId(4),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 2_560),
        );
        assert_eq!(granted_conns(&e3), vec![ConnId(3)]);
        assert_eq!(granted_conns(&e4), vec![ConnId(4)]);
        assert!(!s.world.has_run_alone_active());
        s.world.check_invariants().unwrap();

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(2),
                frame: ClientFrame::Done,
            },
        );
        send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
        assert_eq!(s.world.host_mem_budget_mb(), 27_648);
        s.world.check_invariants().unwrap();
    }

    {
        let mut cfg = EngineConfig::new(8, base_budget);
        cfg.sched = SchedMode::Group;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = phys_mb;
        cfg.container_vm_probe_enabled = true;
        cfg.container_vm_mem_mb = Some(36_864);
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem_and_cmem(1, 1, 0, 512, 4_096, PriorityClass::Gate),
        );
        assert_eq!(granted_conns(&e1), vec![ConnId(1)]);
        assert_eq!(s.world.host_mem_budget_mb(), 0);
        assert_eq!(s.world.host_mem_debt_mb, 512);
        s.world.check_invariants().unwrap();

        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Done,
            },
        );
        send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        assert_eq!(s.world.host_mem_budget_mb(), 27_648);
        assert_eq!(s.world.host_mem_debt_mb, 0);
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn explicit_mem_budget_stays_fixed_and_warns_once_when_vm_reaches_budget() {
    let mut cfg = EngineConfig::new(8, 16_000);
    cfg.mem_phys_mb = Some(36_864);
    cfg.mem_budget_explicit = true;
    cfg.sched = SchedMode::Group;
    cfg.reserve = 0;
    cfg.initial_mem_avail_mb = 36_864;
    cfg.container_vm_probe_enabled = true;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    let e_want = request(
        &mut s,
        &mut seq,
        ConnId(1),
        None,
        want_frame_mem_and_cmem(1, 1, 0, 512, 2_048, PriorityClass::Gate),
    );
    let probe_op = e_want
        .iter()
        .find_map(|ef| match ef {
            Effect::ProbeContainerVm { op } => Some(*op),
            _ => None,
        })
        .expect("probe op");
    let e_probed = send(
        &mut s,
        &mut seq,
        WireKind::ContainerVmProbed {
            op: probe_op,
            vm_mem_mb: Some(8_192),
        },
    );
    assert!(
        !e_probed.iter().any(|ef| matches!(ef, Effect::Warn { .. })),
        "no warning expected when VM (8192) < explicit budget (16000): {e_probed:?}"
    );
    assert_eq!(s.world.host_mem_budget_mb(), 16_000);

    let sample_vm = |s: &mut EngineState, seq: &mut u64, vm_mb: usize| {
        let tick = send(s, seq, WireKind::Tick);
        let op = tick
            .iter()
            .find_map(|ef| match ef {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("sample op");
        send(
            s,
            seq,
            WireKind::Sampled {
                op,
                sample: Box::new(crate::engine::wire::MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 0,
                    ours_mc: 0,
                    yielding_mc: 0,
                    per_root: Vec::new(),
                    mem_avail_mb: 36_864,
                    mem_ceiling_mb: None,
                    container_vm_mem_mb: Some(vm_mb),
                    daemon_mem_mb: None,
                    daemon_anon_mb: None,
                    swap_used_bytes: None,
                    swap_in_bytes_per_sec: None,
                    swap_out_bytes_per_sec: None,
                    mem_pressure: false,
                    pressure_label: "normal".into(),
                    load1: 0.0,
                    psi_cpu_pct: None,
                    run_liveness: Vec::new(),
                    slice_mem_supported: false,
                }),
            },
        )
    };

    let e_at = sample_vm(&mut s, &mut seq, 16_000);
    let warns_at = e_at
        .iter()
        .filter(|ef| matches!(ef, Effect::Warn { .. }))
        .count();
    assert_eq!(
        warns_at, 1,
        "expected exactly one warning when V >= budget: {e_at:?}"
    );
    assert_eq!(s.world.host_mem_budget_mb(), 16_000);

    let e_bigger = sample_vm(&mut s, &mut seq, 28_672);
    assert!(
        !e_bigger.iter().any(|ef| matches!(ef, Effect::Warn { .. })),
        "warning must be logged only once: {e_bigger:?}"
    );
    assert_eq!(s.world.host_mem_budget_mb(), 16_000);

    let e2 = request(
        &mut s,
        &mut seq,
        ConnId(2),
        None,
        want_frame_mem(1, 1, PriorityClass::Gate, 7_000),
    );
    let e3 = request(
        &mut s,
        &mut seq,
        ConnId(3),
        None,
        want_frame_mem(1, 1, PriorityClass::Gate, 7_000),
    );
    assert_eq!(granted_conns(&e2), vec![ConnId(2)]);
    assert_eq!(granted_conns(&e3), vec![ConnId(3)]);
    s.world.check_invariants().unwrap();
}

fn send_at(state: &mut EngineState, seq: &mut u64, mono_ms: u64, kind: WireKind) -> Vec<Effect> {
    *seq += 1;
    step(state, &make_pkt(*seq, mono_ms, kind))
}

fn request_at(
    state: &mut EngineState,
    seq: &mut u64,
    mono_ms: u64,
    conn: ConnId,
    frame: ClientFrame,
) -> Vec<Effect> {
    send_at(
        state,
        seq,
        mono_ms,
        WireKind::ConnOpened {
            conn,
            peer: None,
            user: None,
        },
    );
    send_at(state, seq, mono_ms, WireKind::Frame { conn, frame })
}

#[test]
fn host_head_is_not_starved_by_container_backfill_stream_with_and_without_running_cmem() {
    let phys_mb = 36_864;
    let base_budget = crate::engine::types::default_mem_budget_mb(phys_mb, None, None);

    for sched in [SchedMode::Easy, SchedMode::Group] {
        for initial_cmem_running in [true, false] {
            let mut cfg = EngineConfig::new(8, base_budget);
            cfg.sched = sched;
            cfg.reserve = 0;
            cfg.mem_phys_mb = Some(phys_mb);
            cfg.initial_mem_avail_mb = phys_mb;
            cfg.container_vm_probe_enabled = true;
            cfg.container_vm_mem_mb = Some(28_672);
            let mut s = EngineState::new(cfg, 1_700_000_000_000);
            let mut seq = 0u64;

            let mut running: Vec<(ConnId, u64)> = Vec::new();

            let init_conn = ConnId(1);
            let mut init_want = if initial_cmem_running {
                want_frame_mem_and_cmem(1, 1, 0, 512, 2_048, PriorityClass::Gate)
            } else {
                want_frame_mem(6, 6, PriorityClass::Gate, 2_000)
            };
            if let ClientFrame::Want(w) = &mut init_want {
                w.est_ms = 10_000;
                w.group = "g-init".into();
                w.task = "init".into();
            }
            let e_init = request_at(&mut s, &mut seq, 0, init_conn, init_want);
            assert_eq!(granted_conns(&e_init), vec![init_conn]);
            running.push((init_conn, 10_000));
            assert_eq!(
                s.world.reserved_container_mem_mb() > 0,
                initial_cmem_running,
                "{sched:?} initial_cmem_running={initial_cmem_running}"
            );

            let head_conn = ConnId(2);
            let mut head_want = want_frame_mem(4, 4, PriorityClass::Gate, 8_192);
            if let ClientFrame::Want(w) = &mut head_want {
                w.est_ms = 5_000;
                w.group = "g-head".into();
                w.task = "host:build".into();
            }
            let e_head = request_at(&mut s, &mut seq, 1_000, head_conn, head_want);
            assert!(
                granted_conns(&e_head).is_empty(),
                "{sched:?} initial_cmem_running={initial_cmem_running}: head must wait initially"
            );

            let mut head_admitted_at: Option<u64> = None;
            for step_s in 1..=12u64 {
                let now_ms = step_s * 5_000;

                let mut ended = Vec::new();
                running.retain(|&(c, end_ms)| {
                    if end_ms <= now_ms {
                        ended.push(c);
                        false
                    } else {
                        true
                    }
                });
                for c in ended {
                    let e_done = send_at(
                        &mut s,
                        &mut seq,
                        now_ms,
                        WireKind::Frame {
                            conn: c,
                            frame: ClientFrame::Done,
                        },
                    );
                    let e_close =
                        send_at(&mut s, &mut seq, now_ms, WireKind::ConnClosed { conn: c });
                    for g in granted_conns(&e_done)
                        .into_iter()
                        .chain(granted_conns(&e_close))
                    {
                        if g == head_conn {
                            head_admitted_at.get_or_insert(now_ms);
                        } else {
                            running.push((g, now_ms + 10_000));
                        }
                    }
                }

                let c_conn = ConnId(9 + step_s);
                let client_mb = if step_s % 2 == 1 { 512 } else { 0 };
                let mut c_want =
                    want_frame_mem_and_cmem(1, 1, 0, client_mb, 2_048, PriorityClass::Gate);
                if let ClientFrame::Want(w) = &mut c_want {
                    w.est_ms = 10_000;
                    w.group = format!("g-cmem-{step_s}");
                    w.task = format!("cmem:{step_s}");
                }
                let e_c = request_at(&mut s, &mut seq, now_ms, c_conn, c_want);
                for g in granted_conns(&e_c) {
                    if g == head_conn {
                        head_admitted_at.get_or_insert(now_ms);
                    } else {
                        running.push((g, now_ms + 10_000));
                    }
                }
                s.world.check_invariants().unwrap();
            }

            assert!(
                head_admitted_at.is_some_and(|t| t <= 10_000),
                "{sched:?} initial_cmem_running={initial_cmem_running}: host head must be admitted by t=10s (got {head_admitted_at:?}), not starved by short container tasks"
            );
        }
    }
}

#[test]
fn easy_timeline_repays_host_mem_debt_before_predicting_free_memory() {
    let phys_mb = 36_864;
    let base_budget = crate::engine::types::default_mem_budget_mb(phys_mb, None, None);

    for sched in [SchedMode::Easy, SchedMode::Group] {
        for (head_mem_mb, expected_res_ms) in [(12_648, 10_000), (12_649, 100_000)] {
            let mut cfg = EngineConfig::new(8, base_budget);
            cfg.sched = sched;
            cfg.reserve = 0;
            cfg.mem_phys_mb = Some(phys_mb);
            cfg.initial_mem_avail_mb = phys_mb;
            cfg.container_vm_probe_enabled = true;
            cfg.container_vm_mem_mb = Some(28_672);
            let mut s = EngineState::new(cfg, 1_700_000_000_000);
            let mut seq = 0u64;

            let mut h1 = want_frame_mem(1, 1, PriorityClass::Gate, 15_000);
            if let ClientFrame::Want(w) = &mut h1 {
                w.est_ms = 100_000;
                w.group = "g-h1".into();
            }
            let e1 = request_at(&mut s, &mut seq, 0, ConnId(1), h1);
            assert_eq!(granted_conns(&e1), vec![ConnId(1)]);

            let mut c1 = want_frame_mem_and_cmem(1, 1, 0, 500, 2_048, PriorityClass::Gate);
            if let ClientFrame::Want(w) = &mut c1 {
                w.est_ms = 10_000;
                w.group = "g-c1".into();
            }
            let e2 = request_at(&mut s, &mut seq, 0, ConnId(2), c1);
            assert_eq!(granted_conns(&e2), vec![ConnId(2)]);
            assert_eq!(s.world.host_mem_debt_mb, 9_356);

            let mut head = want_frame_mem(1, 1, PriorityClass::Gate, head_mem_mb);
            if let ClientFrame::Want(w) = &mut head {
                w.est_ms = 10_000;
                w.group = "g-head".into();
            }
            let e_head = request_at(&mut s, &mut seq, 0, ConnId(3), head);
            assert!(granted_conns(&e_head).is_empty());

            let plan = crate::engine::schedule::project_schedule(
                &s.world,
                &crate::engine::world::WorldDelta::default(),
            );
            let res = plan.head.as_ref().and_then(|h| h.reservation_mono_ms);
            assert_eq!(
                res,
                Some(expected_res_ms),
                "{sched:?} head_mem_mb={head_mem_mb}: reservation must reflect 12648 MB free at t=10s, not 22004 MB"
            );
        }
    }
}

#[test]
fn deserialize_checkpoint_from_0_8_22_shape_defaults_new_fields() {
    let mut cfg = EngineConfig::new(4, 8_000);
    cfg.sched = SchedMode::Easy;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    request(
        &mut s,
        &mut seq,
        ConnId(1),
        None,
        want_frame_mem(2, 2, PriorityClass::Gate, 2_000),
    );
    request(
        &mut s,
        &mut seq,
        ConnId(2),
        None,
        want_frame_mem(4, 4, PriorityClass::Gate, 2_000),
    );

    let mut val = serde_json::to_value(&s).unwrap();
    let world = val["world"].as_object_mut().unwrap();
    world.remove("explicit_budget_vm_warned");
    world.remove("host_mem_debt_mb");
    let config = world["config"].as_object_mut().unwrap();
    config.remove("mem_phys_mb");
    config.remove("mem_budget_explicit");
    let machine = world["machine"].as_object_mut().unwrap();
    machine.remove("daemon_mem_mb");
    machine.remove("daemon_anon_mb");
    machine.remove("mem_ours_nonreclaimable_mb");
    machine.remove("swap_used_bytes");
    machine.remove("swap_in_bytes_per_sec");
    machine.remove("swap_out_bytes_per_sec");
    for task in world["tasks"].as_object_mut().unwrap().values_mut() {
        let obj = task.as_object_mut().unwrap();
        obj.remove("reported_container_peak_mb");
        obj.remove("slice_nonreclaimable_mb");
        obj.remove("slice_nonreclaimable_peak_mb");
        obj.remove("daemon_base_mb");
        obj.remove("daemon_peak_mb");
        obj.remove("daemon_anon_base_mb");
        obj.remove("daemon_anon_peak_mb");
        obj.remove("daemon_shared_max");
    }

    let restored: EngineState =
        serde_json::from_value(val).expect("0.8.22-shaped checkpoint must deserialize");
    assert!(!restored.world.explicit_budget_vm_warned);
    assert_eq!(restored.world.host_mem_debt_mb, 0);
    restored.world.check_invariants().unwrap();
}

#[test]
fn scope_pressure_grants_memory_task_on_ample_host_and_holds_with_backstop_when_scarce() {
    use crate::engine::types::BlockReason;
    use crate::runtime::sampler::linux_mem_pressure_decision;

    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 24_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.initial_mem_avail_mb = 16_000;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let e1 = request(
            &mut s,
            &mut seq,
            ConnId(1),
            None,
            want_frame_mem(2, 2, PriorityClass::Gate, 2_000),
        );
        assert_eq!(granted_conns(&e1), vec![ConnId(1)], "{sched:?}");

        let (ample_backstop, ample_label) =
            linux_mem_pressure_decision(Some(4.5), Some(32.5), 32_600, 16_000, None);
        let tick = send(&mut s, &mut seq, WireKind::Tick);
        let op = tick
            .iter()
            .find_map(|ef| match ef {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("tick requests sample");
        send(
            &mut s,
            &mut seq,
            WireKind::Sampled {
                op,
                sample: Box::new(crate::engine::wire::MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 0,
                    ours_mc: 0,
                    yielding_mc: 0,
                    per_root: vec![],
                    mem_avail_mb: 16_000,
                    mem_ceiling_mb: None,
                    container_vm_mem_mb: None,
                    daemon_mem_mb: None,
                    daemon_anon_mb: None,
                    swap_used_bytes: None,
                    swap_in_bytes_per_sec: None,
                    swap_out_bytes_per_sec: None,
                    mem_pressure: ample_backstop,
                    pressure_label: ample_label,
                    load1: 0.0,
                    psi_cpu_pct: None,
                    run_liveness: vec![],
                    slice_mem_supported: false,
                }),
            },
        );

        let e2 = request(
            &mut s,
            &mut seq,
            ConnId(2),
            None,
            want_frame_mem(2, 2, PriorityClass::Gate, 2_000),
        );
        assert_eq!(
            granted_conns(&e2),
            vec![ConnId(2)],
            "{sched:?}: queued memory task must be granted when scope is pressured but host RAM is ample"
        );
        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(2),
                frame: ClientFrame::Done,
            },
        );
        let e2_close = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(2) });
        let rec2 = e2_close
            .iter()
            .find_map(|ef| match ef {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::Task(t) => Some(t),
                    _ => None,
                },
                _ => None,
            })
            .expect("task 2 record emitted");
        assert_eq!(
            rec2.wait_by.get("backstop").copied().unwrap_or(0),
            0,
            "{sched:?}: task 2 must not accrue backstop wait on ample host"
        );

        let (scarce_backstop, scarce_label) =
            linux_mem_pressure_decision(Some(4.5), Some(32.5), 32_600, 5_000, None);
        let tick = send(&mut s, &mut seq, WireKind::Tick);
        let op = tick
            .iter()
            .find_map(|ef| match ef {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("tick requests sample");
        send(
            &mut s,
            &mut seq,
            WireKind::Sampled {
                op,
                sample: Box::new(crate::engine::wire::MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 0,
                    ours_mc: 0,
                    yielding_mc: 0,
                    per_root: vec![],
                    mem_avail_mb: 5_000,
                    mem_ceiling_mb: None,
                    container_vm_mem_mb: None,
                    daemon_mem_mb: None,
                    daemon_anon_mb: None,
                    swap_used_bytes: None,
                    swap_in_bytes_per_sec: None,
                    swap_out_bytes_per_sec: None,
                    mem_pressure: scarce_backstop,
                    pressure_label: scarce_label,
                    load1: 0.0,
                    psi_cpu_pct: None,
                    run_liveness: vec![],
                    slice_mem_supported: false,
                }),
            },
        );

        let e3 = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_mem(2, 2, PriorityClass::Gate, 2_000),
        );
        assert!(
            granted_conns(&e3).is_empty(),
            "{sched:?}: queued memory task must be held when host is scarce and scope is pressured"
        );
        assert_eq!(
            s.world.tasks[&TaskId(3)].last_blocked.as_ref().map(|b| b.0),
            Some(BlockReason::Backstop),
            "{sched:?}: task 3 must be blocked by backstop"
        );

        seq += 1;
        let _ = step(
            &mut s,
            &make_pkt(
                seq,
                seq * 10 + 500,
                WireKind::Frame {
                    conn: ConnId(1),
                    frame: ClientFrame::Done,
                },
            ),
        );
        seq += 1;
        let e1_close = step(
            &mut s,
            &make_pkt(
                seq,
                seq * 10 + 500,
                WireKind::ConnClosed { conn: ConnId(1) },
            ),
        );
        assert_eq!(
            granted_conns(&e1_close),
            vec![ConnId(3)],
            "{sched:?}: task 3 must start once task 1 releases memory"
        );

        seq += 1;
        let _ = step(
            &mut s,
            &make_pkt(
                seq,
                seq * 10 + 600,
                WireKind::Frame {
                    conn: ConnId(3),
                    frame: ClientFrame::Done,
                },
            ),
        );
        seq += 1;
        let e3_close = step(
            &mut s,
            &make_pkt(
                seq,
                seq * 10 + 600,
                WireKind::ConnClosed { conn: ConnId(3) },
            ),
        );
        let rec3 = e3_close
            .iter()
            .find_map(|ef| match ef {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::Task(t) => Some(t),
                    _ => None,
                },
                _ => None,
            })
            .expect("task 3 record emitted");
        assert!(
            rec3.wait_by.get("backstop").copied().unwrap_or(0) > 0,
            "{sched:?}: expected wait_by.backstop > 0, got {:?}",
            rec3.wait_by
        );
        s.world.check_invariants().unwrap();
    }
}

fn task_record_for(effects: &[Effect], task_name: &str) -> crate::engine::effect::TaskRecord {
    effects
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Task(t) if t.task == task_name => Some((**t).clone()),
                _ => None,
            },
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected TaskRecord for {task_name}"))
}

fn finish_task_at(s: &mut EngineState, seq: &mut u64, mono_ms: u64, conn: ConnId) -> Vec<Effect> {
    *seq += 1;
    let mut out = step(
        s,
        &make_pkt(
            *seq,
            mono_ms,
            WireKind::Frame {
                conn,
                frame: ClientFrame::Done,
            },
        ),
    );
    *seq += 1;
    out.extend(step(
        s,
        &make_pkt(*seq, mono_ms, WireKind::ConnClosed { conn }),
    ));
    out
}

#[test]
fn tail_task_short_on_mem_behind_head_accrues_mem_not_reservation() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 10_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut holder = want_frame_mem(1, 1, PriorityClass::Gate, 9_990);
        if let ClientFrame::Want(w) = &mut holder {
            w.task = "holder".into();
            w.group = "g-holder".into();
            w.est_ms = 30_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), holder)),
            vec![ConnId(1)],
            "{sched:?}: holder must start"
        );

        let mut head = want_frame_mem(1, 1, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "head".into();
            w.group = "g-head".into();
            w.est_ms = 10_000;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(2), head)).is_empty());

        let mut tail = want_frame_mem(1, 1, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut tail {
            w.task = "tail".into();
            w.group = "g-tail".into();
            w.est_ms = 28_000;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(3), tail)).is_empty());

        assert_eq!(
            s.world.tasks[&TaskId(3)]
                .last_blocked
                .as_ref()
                .map(|b| b.0.as_str()),
            Some("mem"),
            "{sched:?}: tail that cannot fit memory now must be blocked by mem, got {:?}",
            s.world.tasks[&TaskId(3)].last_blocked
        );

        let e_rel = finish_task_at(&mut s, &mut seq, 5_100, ConnId(1));
        let granted = granted_conns(&e_rel);
        assert!(
            granted.contains(&ConnId(2)) && granted.contains(&ConnId(3)),
            "{sched:?}: head and tail should start once holder frees memory: {granted:?}"
        );

        let e_tail = finish_task_at(&mut s, &mut seq, 6_000, ConnId(3));
        let rec = task_record_for(&e_tail, "tail");
        assert!(
            rec.wait_by.get("mem").copied().unwrap_or(0) >= 5_000,
            "{sched:?}: expected wait_by.mem >= 5000, got {:?}",
            rec.wait_by
        );
        assert_eq!(
            rec.wait_by.get("reservation").copied().unwrap_or(0),
            0,
            "{sched:?}: tail that did not fit mem must not accrue reservation, got {:?}",
            rec.wait_by
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn tail_task_fitting_now_refused_by_easy_guard_still_accrues_reservation() {
    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(5, 10_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut holder = want_frame_mem(3, 3, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut holder {
            w.task = "holder".into();
            w.group = "g-holder".into();
            w.est_ms = 10_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), holder)),
            vec![ConnId(1)]
        );

        let mut head = want_frame_mem(5, 5, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "head".into();
            w.group = "g-head".into();
            w.est_ms = 30_000;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(2), head)).is_empty());

        let mut tail = want_frame_mem(1, 1, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut tail {
            w.task = "tail".into();
            w.group = "g-tail".into();
            w.est_ms = 20_000;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(3), tail)).is_empty());

        assert_eq!(
            s.world.tasks[&TaskId(3)]
                .last_blocked
                .as_ref()
                .map(|b| b.0.as_str()),
            Some("reservation"),
            "{sched:?}: tail fitting now but refused by EASY guard must be blocked by reservation"
        );

        let e_rel = finish_task_at(&mut s, &mut seq, 5_100, ConnId(1));
        assert_eq!(
            granted_conns(&e_rel),
            vec![ConnId(2)],
            "{sched:?}: head starts when holder finishes"
        );
        assert_eq!(
            s.world.tasks[&TaskId(3)]
                .last_blocked
                .as_ref()
                .map(|b| b.0.as_str()),
            Some("cpu"),
            "{sched:?}: once head occupies all CPUs, tail shortfall is cpu"
        );

        let e_head = finish_task_at(&mut s, &mut seq, 6_100, ConnId(2));
        assert_eq!(granted_conns(&e_head), vec![ConnId(3)]);

        let e_tail = finish_task_at(&mut s, &mut seq, 7_000, ConnId(3));
        let rec = task_record_for(&e_tail, "tail");
        assert!(
            rec.wait_by.get("reservation").copied().unwrap_or(0) >= 5_000,
            "{sched:?}: expected wait_by.reservation >= 5000, got {:?}",
            rec.wait_by
        );
        assert!(
            rec.wait_by.get("cpu").copied().unwrap_or(0) >= 1_000,
            "{sched:?}: expected wait_by.cpu >= 1000 while head held all CPUs, got {:?}",
            rec.wait_by
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn tail_behind_l7_no_backfill_head_charges_shortfall_when_unfit_and_reservation_when_fit() {
    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(4, 10_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let l_peer = ProcKey {
            pid: 500,
            start_time: 1,
        };
        let e_lease = request(
            &mut s,
            &mut seq,
            ConnId(1),
            Some(l_peer),
            req_frame(2, PriorityClass::Gate, l_peer, vec![]),
        );
        drive_fifo_effects(&mut s, &mut seq, e_lease);

        let mut holder = want_frame_mem(1, 1, PriorityClass::Gate, 9_900);
        if let ClientFrame::Want(w) = &mut holder {
            w.task = "holder".into();
            w.group = "g-holder".into();
            w.est_ms = 30_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 20, ConnId(2), holder)),
            vec![ConnId(2)]
        );

        let mut head = want_frame_mem(4, 4, PriorityClass::Gate, 100);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "head".into();
            w.group = "g-head".into();
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 30, ConnId(3), head)).is_empty());

        let mut tail_fit = want_frame_mem(1, 1, PriorityClass::Gate, 50);
        if let ClientFrame::Want(w) = &mut tail_fit {
            w.task = "tail_fit".into();
            w.group = "g-fit".into();
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 40, ConnId(4), tail_fit)).is_empty());

        let mut tail_unfit = want_frame_mem(1, 1, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut tail_unfit {
            w.task = "tail_unfit".into();
            w.group = "g-unfit".into();
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 50, ConnId(5), tail_unfit)).is_empty());

        let fit_task = s
            .world
            .tasks
            .values()
            .find(|t| t.want.task == "tail_fit")
            .unwrap();
        let unfit_task = s
            .world
            .tasks
            .values()
            .find(|t| t.want.task == "tail_unfit")
            .unwrap();
        assert_eq!(
            fit_task.last_blocked.as_ref().map(|b| b.0.as_str()),
            Some("reservation"),
            "{sched:?}: tail fitting now under L7 no-backfill must charge reservation, got {:?}",
            fit_task.last_blocked
        );
        assert_eq!(
            unfit_task.last_blocked.as_ref().map(|b| b.0.as_str()),
            Some("mem"),
            "{sched:?}: tail short on mem under L7 no-backfill must charge mem, got {:?}",
            unfit_task.last_blocked
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn cpu_pool_shrink_accrues_cpu_feedback_not_backstop() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.feedback = true;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut t1 = want_frame_mem(2, 2, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut t1 {
            w.task = "holder".into();
            w.group = "g-1".into();
            w.est_ms = 60_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), t1)),
            vec![ConnId(1)]
        );
        s.world.pool_cpus = 4;

        let mut t2 = want_frame_mem(3, 3, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut t2 {
            w.task = "shrunk_waiter".into();
            w.group = "g-2".into();
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(2), t2)).is_empty());
        assert_eq!(
            s.world.tasks[&TaskId(2)]
                .last_blocked
                .as_ref()
                .map(|b| b.0.as_str()),
            Some("cpu_feedback"),
            "{sched:?}: expected cpu_feedback, got {:?}",
            s.world.tasks[&TaskId(2)].last_blocked
        );

        s.world.pool_cpus = 8;
        seq += 1;
        let e_tick = step(&mut s, &make_pkt(seq, 5_100, WireKind::Tick));
        assert_eq!(granted_conns(&e_tick), vec![ConnId(2)]);

        let e_done = finish_task_at(&mut s, &mut seq, 6_000, ConnId(2));
        let rec = task_record_for(&e_done, "shrunk_waiter");
        assert!(
            rec.wait_by.get("cpu_feedback").copied().unwrap_or(0) >= 5_000,
            "{sched:?}: expected wait_by.cpu_feedback >= 5000, got {:?}",
            rec.wait_by
        );
        assert_eq!(
            rec.wait_by.get("backstop").copied().unwrap_or(0),
            0,
            "{sched:?}: CPU pool shrink must not accrue backstop, got {:?}",
            rec.wait_by
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn cpu_pool_shrink_with_overbooked_pool_distinguishes_cpu_feedback_from_cpu() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.feedback = true;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut t1 = want_frame_mem(6, 6, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut t1 {
            w.task = "holder".into();
            w.group = "g-1".into();
            w.est_ms = 60_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), t1)),
            vec![ConnId(1)]
        );
        s.world.pool_cpus = 4;
        s.world.sync_debt_after_involuntary();

        let mut ta = want_frame_mem(2, 2, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut ta {
            w.task = "fits_at_nominal".into();
            w.group = "g-a".into();
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(2), ta)).is_empty());

        let mut tb = want_frame_mem(4, 4, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut tb {
            w.task = "too_wide_for_nominal".into();
            w.group = "g-b".into();
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(3), tb)).is_empty());

        let mut tc = want_frame_mem(1, 1, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut tc {
            w.task = "tail_fits_at_nominal".into();
            w.group = "g-c".into();
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(4), tc)).is_empty());

        assert_eq!(
            s.world.tasks[&TaskId(2)]
                .last_blocked
                .as_ref()
                .map(|b| b.0.as_str()),
            Some("cpu_feedback"),
            "{sched:?}: 2-CPU task fits in 2 nominal free CPUs -> cpu_feedback"
        );
        assert_eq!(
            s.world.tasks[&TaskId(3)]
                .last_blocked
                .as_ref()
                .map(|b| b.0.as_str()),
            Some("cpu"),
            "{sched:?}: 4-CPU task exceeds 2 nominal free CPUs -> cpu, not cpu_feedback"
        );
        assert_eq!(
            s.world.tasks[&TaskId(4)]
                .last_blocked
                .as_ref()
                .map(|b| b.0.as_str()),
            Some("cpu_feedback"),
            "{sched:?}: 1-CPU tail task fits in 2 nominal free CPUs -> cpu_feedback, not reservation"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn memory_pressure_backstop_still_accrues_backstop_not_cpu_feedback() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut t1 = want_frame_mem(1, 1, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut t1 {
            w.task = "holder".into();
            w.group = "g-1".into();
            w.est_ms = 60_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), t1)),
            vec![ConnId(1)]
        );
        s.world.machine.mem_pressure = true;

        let mut t2 = want_frame_mem(1, 1, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut t2 {
            w.task = "mem_waiter".into();
            w.group = "g-2".into();
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(2), t2)).is_empty());
        assert_eq!(
            s.world.tasks[&TaskId(2)]
                .last_blocked
                .as_ref()
                .map(|b| b.0.as_str()),
            Some("backstop"),
            "{sched:?}: memory backstop must still report backstop"
        );

        s.world.machine.mem_pressure = false;
        seq += 1;
        let e_tick = step(&mut s, &make_pkt(seq, 5_100, WireKind::Tick));
        assert_eq!(granted_conns(&e_tick), vec![ConnId(2)]);

        let e_done = finish_task_at(&mut s, &mut seq, 6_000, ConnId(2));
        let rec = task_record_for(&e_done, "mem_waiter");
        assert!(
            rec.wait_by.get("backstop").copied().unwrap_or(0) >= 5_000,
            "{sched:?}: expected wait_by.backstop >= 5000, got {:?}",
            rec.wait_by
        );
        assert_eq!(
            rec.wait_by.get("cpu_feedback").copied().unwrap_or(0),
            0,
            "{sched:?}: memory backstop must not accrue cpu_feedback, got {:?}",
            rec.wait_by
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn mem_cap_drives_admission_snapshot_and_task_event_fields() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(32, 4_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let make_capped = |name: &str| {
            let mut f = want_frame_mem(1, 32, PriorityClass::Gate, 2413);
            if let ClientFrame::Want(w) = &mut f {
                w.want.mem_per_worker = 83;
                w.want.mem_cap = Some(3243);
                w.task = name.into();
                w.group = format!("g-{name}");
            }
            f
        };

        let e1 = request_at(&mut s, &mut seq, 0, ConnId(1), make_capped("wide"));
        assert!(
            e1.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(1),
                    frame: ServerFrame::GrantTask {
                        cpus: 32,
                        mem_mb: 3243,
                        ..
                    }
                }
            )),
            "{sched:?}: expected wide grant (32 CPUs, 3243 MB), got {e1:?}"
        );
        let snap = crate::engine::effect::build_snapshot(
            &s.world,
            &crate::engine::schedule::SchedulePlan::default(),
        );
        let view = snap
            .running
            .iter()
            .find(|t| t.task == "wide")
            .expect("wide task in snapshot");
        assert_eq!(view.cpus, 32, "{sched:?}");
        assert_eq!(view.mem, 3243, "{sched:?}");

        let e1_done = finish_task_at(&mut s, &mut seq, 1_000, ConnId(1));
        let rec1 = task_record_for(&e1_done, "wide");
        assert_eq!(rec1.width, Some(32), "{sched:?}");
        assert_eq!(rec1.mem_mb, Some(3243), "{sched:?}");
        assert_eq!(rec1.mem_cap_mb, Some(3243), "{sched:?}");
        assert!(rec1.mem_cap_bound, "{sched:?}: cap must bind at w=32");
        let rec1_json = serde_json::to_value(&rec1).unwrap();
        assert_eq!(rec1_json["mem_mb"], 3243);
        assert_eq!(rec1_json["mem_cap_mb"], 3243);
        assert_eq!(rec1_json["mem_cap_bound"], true);

        let mut holder = want_frame_mem(24, 24, PriorityClass::Gate, 500);
        if let ClientFrame::Want(w) = &mut holder {
            w.task = "holder".into();
            w.group = "g-holder".into();
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 2_000, ConnId(2), holder)),
            vec![ConnId(2)]
        );
        let e3 = request_at(&mut s, &mut seq, 2_100, ConnId(3), make_capped("narrow"));
        let expected_narrow_mem = 2413 + 8 * 83;
        assert!(
            e3.iter().any(|ef| matches!(
                ef,
                Effect::Send {
                    conn: ConnId(3),
                    frame: ServerFrame::GrantTask {
                        cpus: 8,
                        mem_mb,
                        ..
                    }
                } if *mem_mb == expected_narrow_mem
            )),
            "{sched:?}: expected narrow grant (8 CPUs, {expected_narrow_mem} MB), got {e3:?}"
        );
        let e3_done = finish_task_at(&mut s, &mut seq, 3_000, ConnId(3));
        let rec3 = task_record_for(&e3_done, "narrow");
        assert_eq!(rec3.width, Some(8), "{sched:?}");
        assert_eq!(rec3.mem_mb, Some(expected_narrow_mem), "{sched:?}");
        assert_eq!(rec3.mem_cap_mb, Some(3243), "{sched:?}");
        assert!(!rec3.mem_cap_bound, "{sched:?}: cap must not bind at w=8");
        let rec3_json = serde_json::to_value(&rec3).unwrap();
        assert_eq!(rec3_json["mem_cap_mb"], 3243);
        assert!(
            rec3_json.get("mem_cap_bound").is_none(),
            "mem_cap_bound must be omitted when false: {rec3_json}"
        );

        let e2_done = finish_task_at(&mut s, &mut seq, 4_000, ConnId(2));
        let rec2 = task_record_for(&e2_done, "holder");
        let rec2_json = serde_json::to_value(&rec2).unwrap();
        assert!(rec2_json.get("mem_cap_mb").is_none(), "{rec2_json}");
        assert!(rec2_json.get("mem_cap_bound").is_none(), "{rec2_json}");
        s.world.check_invariants().unwrap();
    }
}

const OPEN_GATE: Option<f64> = Some(50.0);

fn feed_machine_sample_at(
    s: &mut EngineState,
    seq: &mut u64,
    mono_ms: u64,
    busy_mc: u64,
    ours_mc: u64,
    yielding_mc: u64,
    per_root: Vec<crate::engine::wire::RootUsage>,
) -> Vec<Effect> {
    feed_machine_sample_psi_at(
        s,
        seq,
        mono_ms,
        busy_mc,
        ours_mc,
        yielding_mc,
        per_root,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn feed_machine_sample_psi_at(
    s: &mut EngineState,
    seq: &mut u64,
    mono_ms: u64,
    busy_mc: u64,
    ours_mc: u64,
    yielding_mc: u64,
    per_root: Vec<crate::engine::wire::RootUsage>,
    psi_cpu_pct: Option<f64>,
) -> Vec<Effect> {
    let tick = send_at(s, seq, mono_ms, WireKind::Tick);
    let op = tick
        .iter()
        .find_map(|ef| match ef {
            Effect::SampleMachine { op, .. } => Some(*op),
            _ => None,
        })
        .expect("tick must request SampleMachine");
    send_at(
        s,
        seq,
        mono_ms + 10,
        WireKind::Sampled {
            op,
            sample: Box::new(crate::engine::wire::MachineSample {
                dt_ms: 1_000,
                busy_mc,
                ours_mc,
                yielding_mc,
                per_root,
                mem_avail_mb: s.world.config.mem_budget_mb,
                mem_ceiling_mb: None,
                container_vm_mem_mb: None,
                daemon_mem_mb: None,
                daemon_anon_mb: None,
                swap_used_bytes: None,
                swap_in_bytes_per_sec: None,
                swap_out_bytes_per_sec: None,
                mem_pressure: false,
                pressure_label: "normal".into(),
                load1: busy_mc as f64 / 1000.0,
                psi_cpu_pct,
                run_liveness: Vec::new(),
                slice_mem_supported: false,
            }),
        },
    )
}

#[test]
fn unmeasured_credit_zero_preserves_measured_feedback_trace_bit_for_bit() {
    let mut cfg = EngineConfig::new(16, 16_000);
    cfg.feedback = true;
    let mut s = EngineState::new(cfg.clone(), 1_700_000_000_000);
    let mut ref_ctl = crate::engine::world::Ctl::from_config(&cfg);
    let mut ref_pool = cfg.cpus_nominal;
    let mut ref_outside_ema = 0.0f64;
    let mut seq = 0u64;

    let e_m1 = request_at(
        &mut s,
        &mut seq,
        100,
        ConnId(1),
        want_frame(4, 4, PriorityClass::Gate, None),
    );
    assert_eq!(granted_conns(&e_m1), vec![ConnId(1)]);
    let m1_tid = *s.world.tasks.keys().next().expect("measured task");

    let mut t_ms = 1_000u64;
    let mut step_both = |s: &mut EngineState,
                         seq: &mut u64,
                         t_ms: &mut u64,
                         busy_mc: u64,
                         ours_mc: u64,
                         yielding_mc: u64,
                         per_root: Vec<crate::engine::wire::RootUsage>| {
        let effects =
            feed_machine_sample_at(s, seq, *t_ms, busy_mc, ours_mc, yielding_mc, per_root);
        *t_ms += 1_000;

        let busy = busy_mc as f64 / 1000.0;
        let ours = ours_mc as f64 / 1000.0;
        let yielding = yielding_mc as f64 / 1000.0;
        let outside = (busy - ours).max(0.0);
        let gate_open = busy - yielding
            >= cfg.cpus_nominal as f64 * crate::engine::world::FEEDBACK_BUSY_FRACTION;
        let competing = if gate_open {
            (busy - ours - yielding).max(0.0)
        } else {
            0.0
        };
        ref_outside_ema +=
            ref_ctl.ema_alpha * ((outside - ref_ctl.baseline).max(0.0) - ref_outside_ema);
        if let Some(new_pool) = ref_ctl.step(competing, ref_pool) {
            ref_pool = new_pool;
        }
        assert_eq!(s.world.pool_cpus, ref_pool);
        assert_eq!(
            s.world.machine.competing_ema.to_bits(),
            ref_ctl.ambient.to_bits(),
            "competing_ema must be bit-for-bit identical without --unmeasured tasks"
        );
        assert_eq!(
            s.world.machine.outside_ema.to_bits(),
            ref_outside_ema.to_bits(),
            "outside_ema must be bit-for-bit identical"
        );
        effects
    };

    let m1_root = || {
        vec![crate::engine::wire::RootUsage {
            id: OwnerId::Task(m1_tid),
            cpu_ms: 3_500,
            rss_kb: 0,
            slice_nonreclaimable_kb: None,
            overlaps_surviving_root: false,
        }]
    };

    for _ in 0..45 {
        step_both(&mut s, &mut seq, &mut t_ms, 13_000, 3_500, 500, m1_root());
    }
    assert!(
        s.world.pool_cpus <= 11,
        "expected shrunk pool under 9c competing load, got {}",
        s.world.pool_cpus
    );

    let e_w1 = request_at(
        &mut s,
        &mut seq,
        t_ms,
        ConnId(2),
        want_frame(8, 8, PriorityClass::Gate, None),
    );
    assert!(
        granted_conns(&e_w1).is_empty(),
        "W1 must wait while pool is shrunk"
    );

    let mut w1_granted = false;
    for _ in 0..150 {
        let effects = step_both(&mut s, &mut seq, &mut t_ms, 3_500, 3_500, 0, m1_root());
        if granted_conns(&effects).contains(&ConnId(2)) {
            w1_granted = true;
        }
    }
    assert_eq!(s.world.pool_cpus, 16);
    assert!(
        w1_granted,
        "W1 must be granted once pool recovers to nominal"
    );
    s.world.check_invariants().unwrap();
}

#[test]
fn unmeasured_daemon_cpu_within_booked_cores_does_not_shrink_pool() {
    let mut cfg = EngineConfig::new(16, 16_000);
    cfg.feedback = true;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    let mut frame = want_frame(4, 4, PriorityClass::Gate, None);
    if let ClientFrame::Want(w) = &mut frame {
        w.unmeasured = true;
    }
    let e_grant = request_at(&mut s, &mut seq, 100, ConnId(1), frame);
    assert_eq!(granted_conns(&e_grant), vec![ConnId(1)]);
    let tid = *s.world.tasks.keys().next().expect("unmeasured task");
    assert_eq!(s.world.tasks[&tid].charge_mc, 4_000);

    let mut saw_sample_record = false;
    for i in 1..=12u64 {
        let effects = feed_machine_sample_at(
            &mut s,
            &mut seq,
            i * 1_000,
            4_000,
            100,
            0,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(tid),
                cpu_ms: 100,
                rss_kb: 0,
                slice_nonreclaimable_kb: None,
                overlaps_surviving_root: false,
            }],
        );
        assert_eq!(
            s.world.ctl.recent.back().copied(),
            Some(0.0),
            "tick {i}: competing must be 0.0 when daemon CPU is within booked 4 cores"
        );
        assert_eq!(s.world.machine.competing_ema, 0.0);
        assert_eq!(s.world.pool_cpus, 16);

        for ef in &effects {
            if let Effect::Record { record } = ef
                && let EventRecord::Sample(sr) = record.as_ref()
            {
                saw_sample_record = true;
                assert!(
                    (sr.cores_outside - 3.9).abs() < 1e-9,
                    "raw cores_outside telemetry must still report 3.9, got {}",
                    sr.cores_outside
                );
                assert_eq!(sr.cores_competing_ema, 0.0);
                assert_eq!(sr.cpus_pool, 16);
            }
        }
    }
    assert!(saw_sample_record, "expected at least one SampleRecord");
    assert!(
        s.world.machine.outside_ema > 2.5,
        "raw outside_ema must still track 3.9 outside cores, got {}",
        s.world.machine.outside_ema
    );
    s.world.check_invariants().unwrap();
}

#[test]
fn booked_unmeasured_daemon_cpu_counts_toward_the_feedback_gate() {
    let mut cfg = EngineConfig::new(16, 16_000);
    cfg.feedback = true;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let mut frame = want_frame(4, 4, PriorityClass::Gate, None);
    if let ClientFrame::Want(w) = &mut frame {
        w.unmeasured = true;
    }
    assert_eq!(
        granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(1), frame)),
        vec![ConnId(1)]
    );
    let tid = *s.world.tasks.keys().next().unwrap();
    for i in 1..=30u64 {
        feed_machine_sample_at(
            &mut s,
            &mut seq,
            i * 1_000,
            12_100,
            100,
            0,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(tid),
                cpu_ms: 100,
                rss_kb: 0,
                overlaps_surviving_root: false,
                slice_nonreclaimable_kb: None,
            }],
        );
        let fed = s.world.ctl.recent.back().copied().unwrap();
        assert!((fed - 8.1).abs() < 1e-9, "tick {i}: fed {fed}, want 8.1");
    }
    assert!(s.world.pool_cpus < 16, "pool {}", s.world.pool_cpus);
    s.world.check_invariants().unwrap();
}

#[test]
fn unmeasured_daemon_cpu_above_booked_cores_shrinks_pool_by_excess_only() {
    let mut cfg = EngineConfig::new(16, 16_000);
    cfg.feedback = true;
    let mut with_unmeasured = EngineState::new(cfg.clone(), 1_700_000_000_000);
    let mut ref_6c = EngineState::new(cfg.clone(), 1_700_000_000_000);
    let mut without_credit = EngineState::new(cfg, 1_700_000_000_000);
    let (mut seq_u, mut seq_r, mut seq_m) = (0u64, 0u64, 0u64);

    let mut f_unm = want_frame(4, 4, PriorityClass::Gate, None);
    if let ClientFrame::Want(w) = &mut f_unm {
        w.unmeasured = true;
    }
    assert_eq!(
        granted_conns(&request_at(
            &mut with_unmeasured,
            &mut seq_u,
            100,
            ConnId(1),
            f_unm
        )),
        vec![ConnId(1)]
    );
    let tid_u = *with_unmeasured.world.tasks.keys().next().unwrap();

    assert_eq!(
        granted_conns(&request_at(
            &mut without_credit,
            &mut seq_m,
            100,
            ConnId(1),
            want_frame(4, 4, PriorityClass::Gate, None)
        )),
        vec![ConnId(1)]
    );
    let tid_m = *without_credit.world.tasks.keys().next().unwrap();

    let mut saw_sample_record = false;
    for i in 1..=45u64 {
        let t_ms = i * 1_000;
        let ef_u = feed_machine_sample_psi_at(
            &mut with_unmeasured,
            &mut seq_u,
            t_ms,
            10_000,
            100,
            0,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(tid_u),
                cpu_ms: 100,
                rss_kb: 0,
                slice_nonreclaimable_kb: None,
                overlaps_surviving_root: false,
            }],
            OPEN_GATE,
        );
        feed_machine_sample_psi_at(
            &mut ref_6c,
            &mut seq_r,
            t_ms,
            6_000,
            0,
            0,
            Vec::new(),
            OPEN_GATE,
        );
        feed_machine_sample_psi_at(
            &mut without_credit,
            &mut seq_m,
            t_ms,
            10_000,
            100,
            0,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(tid_m),
                cpu_ms: 100,
                rss_kb: 0,
                slice_nonreclaimable_kb: None,
                overlaps_surviving_root: false,
            }],
            OPEN_GATE,
        );

        assert!(
            (with_unmeasured.world.ctl.recent.back().copied().unwrap() - 6.0).abs() < 1e-9,
            "tick {i}: competing must equal 6.0c excess above booked 4c"
        );
        assert!(
            (with_unmeasured.world.machine.competing_ema - ref_6c.world.machine.competing_ema)
                .abs()
                < 1e-12,
            "tick {i}: competing_ema must match a 6.0c competing load"
        );
        assert_eq!(
            with_unmeasured.world.pool_cpus, ref_6c.world.pool_cpus,
            "tick {i}: pool_cpus must match a 6.0c competing load"
        );

        for ef in &ef_u {
            if let Effect::Record { record } = ef
                && let EventRecord::Sample(sr) = record.as_ref()
            {
                saw_sample_record = true;
                assert!(
                    (sr.cores_outside - 9.9).abs() < 1e-9,
                    "raw cores_outside telemetry must still report 9.9, got {}",
                    sr.cores_outside
                );
            }
        }
    }
    assert!(saw_sample_record);
    assert_eq!(
        with_unmeasured.world.ctl.target(),
        10,
        "controller target should converge to 16 - 6 = 10 for 6.0c excess"
    );
    assert!(
        with_unmeasured.world.pool_cpus < 16,
        "pool must shrink for 6.0c excess above booked 4c"
    );
    assert_eq!(
        with_unmeasured.world.pool_cpus, ref_6c.world.pool_cpus,
        "pool size must match a pure 6.0c competing load"
    );
    assert!(
        with_unmeasured.world.pool_cpus > without_credit.world.pool_cpus,
        "offset must shrink strictly less than without credit ({} vs {})",
        with_unmeasured.world.pool_cpus,
        without_credit.world.pool_cpus
    );
    with_unmeasured.world.check_invariants().unwrap();
}

#[test]
fn unmeasured_credit_returns_to_zero_on_done_and_close_and_avoids_tail_double_credit() {
    let mut cfg = EngineConfig::new(16, 16_000);
    cfg.feedback = true;
    let mut s = EngineState::new(cfg.clone(), 1_700_000_000_000);
    let mut seq = 0u64;

    let mut frame = want_frame(4, 4, PriorityClass::Gate, None);
    if let ClientFrame::Want(w) = &mut frame {
        w.unmeasured = true;
    }
    assert_eq!(
        granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(1), frame)),
        vec![ConnId(1)]
    );
    let tid = *s.world.tasks.keys().next().unwrap();

    for i in 1..=8u64 {
        feed_machine_sample_psi_at(
            &mut s,
            &mut seq,
            i * 1_000,
            4_000,
            100,
            0,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(tid),
                cpu_ms: 100,
                rss_kb: 0,
                slice_nonreclaimable_kb: None,
                overlaps_surviving_root: false,
            }],
            OPEN_GATE,
        );
    }
    assert_eq!(s.world.pool_cpus, 16);
    assert_eq!(s.world.machine.competing_ema, 0.0);

    send_at(
        &mut s,
        &mut seq,
        8_500,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    feed_machine_sample_psi_at(&mut s, &mut seq, 9_000, 4_000, 0, 0, Vec::new(), OPEN_GATE);
    assert_eq!(
        s.world.ctl.recent.back().copied(),
        Some(4.0),
        "credit must return to 0 immediately once DONE is received"
    );

    send_at(
        &mut s,
        &mut seq,
        9_500,
        WireKind::ConnClosed { conn: ConnId(1) },
    );
    for i in 10..=22u64 {
        feed_machine_sample_psi_at(
            &mut s,
            &mut seq,
            i * 1_000,
            4_000,
            0,
            0,
            Vec::new(),
            OPEN_GATE,
        );
    }
    assert!(
        s.world.pool_cpus < 16,
        "outside load must shrink pool normally after --unmeasured task exits, got {}",
        s.world.pool_cpus
    );
    s.world.check_invariants().unwrap();

    let mut s2 = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq2 = 0u64;
    let mut f2 = want_frame(4, 4, PriorityClass::Gate, None);
    if let ClientFrame::Want(w) = &mut f2 {
        w.unmeasured = true;
    }
    assert_eq!(
        granted_conns(&request_at(&mut s2, &mut seq2, 100, ConnId(1), f2)),
        vec![ConnId(1)]
    );
    let tid2 = *s2.world.tasks.keys().next().unwrap();
    send_at(
        &mut s2,
        &mut seq2,
        500,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Cpu { ms: 600 },
        },
    );
    feed_machine_sample_psi_at(
        &mut s2,
        &mut seq2,
        1_000,
        10_000,
        100,
        0,
        vec![crate::engine::wire::RootUsage {
            id: OwnerId::Task(tid2),
            cpu_ms: 100,
            rss_kb: 0,
            slice_nonreclaimable_kb: None,
            overlaps_surviving_root: false,
        }],
        OPEN_GATE,
    );
    assert!(
        (s2.world.ctl.recent.back().copied().unwrap() - 6.0).abs() < 1e-9,
        "tail CPU credited into ours_mc must not be double-credited, got {:?}",
        s2.world.ctl.recent.back()
    );
    s2.world.check_invariants().unwrap();
}

#[test]
fn overrunning_task_allows_short_backfill_without_starving_behind_head() {
    use crate::engine::schedule::OVERRUN_SHADOW_HORIZON_MS;
    use crate::engine::types::{BackfillKind, BlockReason};

    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 16_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut overrun = want_frame_mem(6, 6, PriorityClass::Gate, 4_000);
        if let ClientFrame::Want(w) = &mut overrun {
            w.task = "ci-e2e".into();
            w.group = "g-overrun".into();
            w.est_ms = 1_200_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), overrun)),
            vec![ConnId(1)]
        );

        let now = 1_205_000;

        let mut head = want_frame_mem(8, 8, PriorityClass::Gate, 4_000);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "head".into();
            w.group = "g-head".into();
            w.est_ms = 60_000;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, now, ConnId(2), head)).is_empty());

        let mut short = want_frame_mem(1, 1, PriorityClass::Gate, 200);
        if let ClientFrame::Want(w) = &mut short {
            w.task = "setup".into();
            w.group = "g-short".into();
            w.est_ms = 400;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, now, ConnId(3), short)),
            vec![ConnId(3)],
            "{sched:?}: short task must backfill immediately behind overrunning job"
        );
        let ctx = s.world.tasks[&TaskId(3)]
            .grant_ctx
            .as_ref()
            .expect("grant context");
        assert_eq!(ctx.backfill_kind, Some(BackfillKind::OnTime), "{sched:?}");

        let mut long = want_frame_mem(1, 1, PriorityClass::Gate, 200);
        if let ClientFrame::Want(w) = &mut long {
            w.task = "long".into();
            w.group = "g-long".into();
            w.est_ms = OVERRUN_SHADOW_HORIZON_MS + 1;
        }
        assert!(
            granted_conns(&request_at(&mut s, &mut seq, now, ConnId(4), long)).is_empty(),
            "{sched:?}: task longer than the overrun horizon must wait behind head"
        );

        let plan = crate::engine::schedule::project_schedule(
            &s.world,
            &crate::engine::world::WorldDelta::default(),
        );
        assert_eq!(
            plan.head.as_ref().and_then(|h| h.reservation_mono_ms),
            None,
            "{sched:?}: overrun head must not report a synthetic countdown ETA"
        );
        let (reason, why) = &plan.blocked[&TaskId(4)];
        assert_eq!(*reason, BlockReason::Reservation, "{sched:?}");
        assert!(
            why.contains("overrun backfill horizon"),
            "{sched:?}: expected overrun horizon explanation, got: {why}"
        );
    }
}

#[test]
fn overrunning_tasks_do_not_coalesce_to_invent_phantom_spare_capacity() {
    use crate::engine::schedule::OVERRUN_SHADOW_HORIZON_MS;

    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(5, 8_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut o1 = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut o1 {
            w.task = "o1".into();
            w.group = "g-o1".into();
            w.est_ms = 10_000;
        }
        let mut o2 = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut o2 {
            w.task = "o2".into();
            w.group = "g-o2".into();
            w.est_ms = 12_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), o1)),
            vec![ConnId(1)]
        );
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(2), o2)),
            vec![ConnId(2)]
        );

        let now = 20_000;
        let mut head = want_frame_mem(3, 3, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "head".into();
            w.group = "g-head".into();
            w.est_ms = OVERRUN_SHADOW_HORIZON_MS * 10;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, now, ConnId(3), head)).is_empty());

        let mut long_same_run = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut long_same_run {
            w.task = "long".into();
            w.group = "g-head".into();
            w.est_ms = OVERRUN_SHADOW_HORIZON_MS * 4;
        }
        assert!(
            granted_conns(&request_at(&mut s, &mut seq, now, ConnId(4), long_same_run)).is_empty(),
            "{sched:?}: two overrunning tasks must not coalesce to create phantom spare for long task"
        );

        let mut unknown_younger_run = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut unknown_younger_run {
            w.task = "unknown".into();
            w.group = "g-unknown".into();
            w.est_ms = 0;
        }
        assert!(
            granted_conns(&request_at(
                &mut s,
                &mut seq,
                now,
                ConnId(5),
                unknown_younger_run
            ))
            .is_empty(),
            "{sched:?}: two overrunning tasks must not coalesce to create phantom unused for unknown-duration task"
        );

        let mut short = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut short {
            w.task = "short".into();
            w.group = "g-short".into();
            w.est_ms = OVERRUN_SHADOW_HORIZON_MS;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, now, ConnId(6), short)),
            vec![ConnId(6)],
            "{sched:?}: short task within overrun horizon must still backfill"
        );
    }
}

#[test]
fn known_soon_completion_bounds_backfill_ahead_of_overrun_horizon() {
    use crate::engine::schedule::OVERRUN_SHADOW_HORIZON_MS;

    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(5, 8_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut overrun = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut overrun {
            w.task = "overrun".into();
            w.group = "g-o".into();
            w.est_ms = 10_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), overrun)),
            vec![ConnId(1)]
        );

        let now = 20_000;
        let soon_ms = (OVERRUN_SHADOW_HORIZON_MS / 5).max(1_000);
        let mut soon = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut soon {
            w.task = "soon".into();
            w.group = "g-f".into();
            w.est_ms = soon_ms;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, now, ConnId(2), soon)),
            vec![ConnId(2)]
        );

        let mut head = want_frame_mem(3, 3, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "head".into();
            w.group = "g-head".into();
            w.est_ms = 30_000;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, now, ConnId(3), head)).is_empty());

        let mut past_f = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut past_f {
            w.task = "past-f".into();
            w.group = "g-past".into();
            w.est_ms = (soon_ms + 1_000).min(OVERRUN_SHADOW_HORIZON_MS);
        }
        assert!(
            granted_conns(&request_at(&mut s, &mut seq, now, ConnId(4), past_f)).is_empty(),
            "{sched:?}: backfill must respect F's known earlier completion ahead of overrun horizon"
        );

        let mut before_f = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut before_f {
            w.task = "before-f".into();
            w.group = "g-before".into();
            w.est_ms = soon_ms;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, now, ConnId(5), before_f)),
            vec![ConnId(5)],
            "{sched:?}: candidate fitting before F's known completion must backfill"
        );
    }
}

#[test]
fn overrun_plus_unknown_history_still_blocks_on_time_backfill_when_unknown_is_needed() {
    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(4, 8_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut overrun = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut overrun {
            w.task = "overrun".into();
            w.group = "g-o".into();
            w.est_ms = 5_000;
        }
        let mut unknown = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut unknown {
            w.task = "unknown".into();
            w.group = "g-u".into();
            w.est_ms = 0;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), overrun)),
            vec![ConnId(1)]
        );
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(2), unknown)),
            vec![ConnId(2)]
        );

        let now = 10_000;
        let mut head = want_frame_mem(4, 4, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "head".into();
            w.group = "g-head".into();
            w.est_ms = 30_000;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, now, ConnId(3), head)).is_empty());

        let mut short = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut short {
            w.task = "short".into();
            w.group = "g-short".into();
            w.est_ms = 400;
        }
        assert!(
            granted_conns(&request_at(&mut s, &mut seq, now, ConnId(4), short)).is_empty(),
            "{sched:?}: head still depends on a no-history task, so short task must not backfill on time"
        );
    }
}

#[test]
fn done_or_backfilled_task_overrunning_does_not_chain_new_overrun_backfills() {
    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(4, 8_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut o = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut o {
            w.task = "o".into();
            w.group = "g-o".into();
            w.est_ms = 10_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), o)),
            vec![ConnId(1)]
        );

        let now = 15_000;
        let mut head = want_frame_mem(4, 4, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "head".into();
            w.group = "g-head".into();
            w.est_ms = 60_000;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, now, ConnId(2), head)).is_empty());

        let mut b1 = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut b1 {
            w.task = "b1".into();
            w.group = "g-b1".into();
            w.est_ms = 5_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, now, ConnId(3), b1)),
            vec![ConnId(3)],
            "{sched:?}: B1 should backfill behind overrunning O"
        );

        let _ = finish_task_at(&mut s, &mut seq, 16_000, ConnId(1));

        let mut b2 = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut b2 {
            w.task = "b2".into();
            w.group = "g-b2".into();
            w.est_ms = 2_000;
        }
        assert!(
            granted_conns(&request_at(&mut s, &mut seq, 21_000, ConnId(4), b2)).is_empty(),
            "{sched:?}: overrunning backfill B1 must not chain another overrun backfill B2 ahead of H"
        );

        seq += 1;
        let e_done = step(
            &mut s,
            &make_pkt(
                seq,
                21_500,
                WireKind::Frame {
                    conn: ConnId(3),
                    frame: ClientFrame::Done,
                },
            ),
        );
        assert!(
            granted_conns(&e_done).is_empty(),
            "{sched:?}: DONE awaiting EOF must not trigger backfill before ConnClosed"
        );

        seq += 1;
        let e_close = step(
            &mut s,
            &make_pkt(seq, 21_500, WireKind::ConnClosed { conn: ConnId(3) }),
        );
        assert_eq!(
            granted_conns(&e_close),
            vec![ConnId(2)],
            "{sched:?}: head must start immediately once B1 closes"
        );
    }
}

#[test]
fn overrunning_ontime_backfill_does_not_sort_ahead_of_overrunning_task_or_invent_spare() {
    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(4, 8_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut o = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut o {
            w.task = "o".into();
            w.group = "g-o".into();
            w.est_ms = 10_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), o)),
            vec![ConnId(1)]
        );

        let mut head = want_frame_mem(3, 3, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "head".into();
            w.group = "g-head".into();
            w.est_ms = 60_000;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 15_000, ConnId(2), head)).is_empty());

        let mut b1 = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut b1 {
            w.task = "b1".into();
            w.group = "g-b1".into();
            w.est_ms = 5_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 15_000, ConnId(3), b1)),
            vec![ConnId(3)],
            "{sched:?}: B1 should backfill OnTime behind overrunning O"
        );

        let mut long_cand = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut long_cand {
            w.task = "long".into();
            w.group = "g-long".into();
            w.est_ms = 300_000;
        }
        assert!(
            granted_conns(&request_at(&mut s, &mut seq, 21_000, ConnId(4), long_cand)).is_empty(),
            "{sched:?}: overrunning OnTime backfill B1 must not invent phantom spare capacity for long task"
        );

        let mut unknown_cand = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut unknown_cand {
            w.task = "unknown".into();
            w.group = "g-unknown".into();
            w.est_ms = 0;
        }
        assert!(
            granted_conns(&request_at(
                &mut s,
                &mut seq,
                21_000,
                ConnId(5),
                unknown_cand
            ))
            .is_empty(),
            "{sched:?}: overrunning OnTime backfill B1 must not invent phantom spare capacity for unknown-duration task"
        );

        let e_finish = finish_task_at(&mut s, &mut seq, 21_100, ConnId(1));
        assert_eq!(
            granted_conns(&e_finish),
            vec![ConnId(2)],
            "{sched:?}: H must start immediately when O exits"
        );

        let mut cfg2 = EngineConfig::new(4, 8_000);
        cfg2.sched = sched;
        cfg2.reserve = 0;
        let mut s2 = EngineState::new(cfg2, 1_700_000_000_000);
        let mut seq2 = 0u64;

        let mut o2 = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut o2 {
            w.task = "o2".into();
            w.group = "g-o2".into();
            w.est_ms = 10_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s2, &mut seq2, 0, ConnId(1), o2)),
            vec![ConnId(1)]
        );

        let mut head2 = want_frame_mem(4, 4, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut head2 {
            w.task = "head2".into();
            w.group = "g-head2".into();
            w.est_ms = 60_000;
        }
        assert!(
            granted_conns(&request_at(&mut s2, &mut seq2, 15_000, ConnId(2), head2)).is_empty()
        );

        let mut b1_2 = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut b1_2 {
            w.task = "b1_2".into();
            w.group = "g-b1_2".into();
            w.est_ms = 5_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s2, &mut seq2, 15_000, ConnId(3), b1_2)),
            vec![ConnId(3)]
        );

        let mut b2 = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut b2 {
            w.task = "b2".into();
            w.group = "g-b2".into();
            w.est_ms = 2_000;
        }
        assert!(
            granted_conns(&request_at(&mut s2, &mut seq2, 21_000, ConnId(4), b2)).is_empty(),
            "{sched:?}: short B2 must not backfill OnTime when H depends on overrunning backfill B1"
        );

        let mut cfg3 = EngineConfig::new(7, 8_000);
        cfg3.sched = sched;
        cfg3.reserve = 0;
        let mut s3 = EngineState::new(cfg3, 1_700_000_000_000);
        let mut seq3 = 0u64;

        let mut f = want_frame_mem(3, 3, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut f {
            w.task = "f".into();
            w.group = "g-f".into();
            w.est_ms = 30_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s3, &mut seq3, 0, ConnId(1), f)),
            vec![ConnId(1)]
        );

        let mut u = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut u {
            w.task = "u".into();
            w.group = "g-u".into();
            w.est_ms = 0;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s3, &mut seq3, 0, ConnId(2), u)),
            vec![ConnId(2)]
        );

        let mut head3 = want_frame_mem(5, 5, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut head3 {
            w.task = "head3".into();
            w.group = "g-head3".into();
            w.est_ms = 60_000;
        }
        assert!(
            granted_conns(&request_at(&mut s3, &mut seq3, 10_000, ConnId(3), head3)).is_empty()
        );

        let mut b = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut b {
            w.task = "b".into();
            w.group = "g-b".into();
            w.est_ms = 5_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s3, &mut seq3, 10_000, ConnId(4), b)),
            vec![ConnId(4)],
            "{sched:?}: B should backfill OnTime behind F"
        );

        let mut long_cand3 = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut long_cand3 {
            w.task = "long3".into();
            w.group = "g-long3".into();
            w.est_ms = 300_000;
        }
        assert!(
            granted_conns(&request_at(
                &mut s3,
                &mut seq3,
                16_000,
                ConnId(5),
                long_cand3
            ))
            .is_empty(),
            "{sched:?}: overrunning backfill B must sort before unknown-duration U and not invent phantom spare"
        );

        assert!(granted_conns(&finish_task_at(&mut s3, &mut seq3, 17_000, ConnId(1))).is_empty());
        assert_eq!(
            granted_conns(&finish_task_at(&mut s3, &mut seq3, 17_000, ConnId(4))),
            vec![ConnId(3)],
            "{sched:?}: H must start immediately once F and B exit"
        );

        let mut cfg4 = EngineConfig::new(9, 8_000);
        cfg4.sched = sched;
        cfg4.reserve = 0;
        let mut s4 = EngineState::new(cfg4, 1_700_000_000_000);
        let mut seq4 = 0u64;

        let mut f1 = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut f1 {
            w.task = "f1".into();
            w.group = "g-f1".into();
            w.est_ms = 20_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s4, &mut seq4, 0, ConnId(1), f1)),
            vec![ConnId(1)]
        );

        let mut f2 = want_frame_mem(3, 3, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut f2 {
            w.task = "f2".into();
            w.group = "g-f2".into();
            w.est_ms = 1_000_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s4, &mut seq4, 0, ConnId(2), f2)),
            vec![ConnId(2)]
        );

        let mut head4 = want_frame_mem(6, 6, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut head4 {
            w.task = "head4".into();
            w.group = "g-head4".into();
            w.est_ms = 60_000;
        }
        assert!(
            granted_conns(&request_at(&mut s4, &mut seq4, 10_000, ConnId(3), head4)).is_empty()
        );

        let mut b4 = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut b4 {
            w.task = "b4".into();
            w.group = "g-b4".into();
            w.est_ms = 10_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s4, &mut seq4, 10_000, ConnId(4), b4)),
            vec![ConnId(4)]
        );

        let mut c4 = want_frame_mem(4, 4, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut c4 {
            w.task = "c4".into();
            w.group = "g-c4".into();
            w.est_ms = 980_000;
        }
        assert!(granted_conns(&request_at(&mut s4, &mut seq4, 10_000, ConnId(5), c4)).is_empty());

        let mut u4 = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut u4 {
            w.task = "u4".into();
            w.group = "g-u4".into();
            w.est_ms = 0;
        }
        assert!(granted_conns(&request_at(&mut s4, &mut seq4, 10_000, ConnId(6), u4)).is_empty());

        assert!(
            granted_conns(&finish_task_at(&mut s4, &mut seq4, 20_000, ConnId(1))).is_empty(),
            "{sched:?}: overdue backfill B must block C and U ahead of long future task F2"
        );
        assert_eq!(
            granted_conns(&finish_task_at(&mut s4, &mut seq4, 20_005, ConnId(4))),
            vec![ConnId(3)],
            "{sched:?}: H must start immediately when B closes 5ms later"
        );

        let mut cfg5 = EngineConfig::new(6, 8_000);
        cfg5.sched = sched;
        cfg5.reserve = 0;
        let mut s5 = EngineState::new(cfg5, 1_700_000_000_000);
        let mut seq5 = 0u64;

        let mut o5 = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut o5 {
            w.task = "o5".into();
            w.group = "g-o5".into();
            w.est_ms = 10_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s5, &mut seq5, 0, ConnId(1), o5)),
            vec![ConnId(1)]
        );

        let mut x5 = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut x5 {
            w.task = "x5".into();
            w.group = "g-x5".into();
            w.est_ms = 20_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s5, &mut seq5, 0, ConnId(2), x5)),
            vec![ConnId(2)]
        );

        let mut head5 = want_frame_mem(4, 4, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut head5 {
            w.task = "head5".into();
            w.group = "g-head5".into();
            w.est_ms = 60_000;
        }
        assert!(
            granted_conns(&request_at(&mut s5, &mut seq5, 15_000, ConnId(3), head5)).is_empty()
        );

        let mut b1_5 = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut b1_5 {
            w.task = "b1_5".into();
            w.group = "g-b1_5".into();
            w.est_ms = 5_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s5, &mut seq5, 15_000, ConnId(4), b1_5)),
            vec![ConnId(4)]
        );

        assert!(granted_conns(&finish_task_at(&mut s5, &mut seq5, 16_000, ConnId(2))).is_empty());

        let mut b2_5 = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut b2_5 {
            w.task = "b2_5".into();
            w.group = "g-b2_5".into();
            w.est_ms = 5_000;
        }
        assert!(
            granted_conns(&request_at(&mut s5, &mut seq5, 21_000, ConnId(5), b2_5)).is_empty(),
            "{sched:?}: overrunning backfill B1 must suppress O's overrun horizon so B2 cannot chain"
        );

        assert_eq!(
            granted_conns(&finish_task_at(&mut s5, &mut seq5, 22_000, ConnId(4))),
            vec![ConnId(3)],
            "{sched:?}: H must start immediately once B1 exits"
        );
    }
}

#[test]
fn non_backfilled_overrunning_task_sending_done_blocks_on_time_backfill() {
    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(4, 8_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let mut o = want_frame_mem(2, 2, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut o {
            w.task = "o".into();
            w.group = "g-o".into();
            w.est_ms = 10_000;
        }
        assert_eq!(
            granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), o)),
            vec![ConnId(1)]
        );

        let mut head = want_frame_mem(4, 4, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut head {
            w.task = "head".into();
            w.group = "g-head".into();
            w.est_ms = 60_000;
        }
        assert!(granted_conns(&request_at(&mut s, &mut seq, 15_000, ConnId(2), head)).is_empty());

        seq += 1;
        let e_done = step(
            &mut s,
            &make_pkt(
                seq,
                15_500,
                WireKind::Frame {
                    conn: ConnId(1),
                    frame: ClientFrame::Done,
                },
            ),
        );
        assert!(granted_conns(&e_done).is_empty());

        let mut short = want_frame_mem(1, 1, PriorityClass::Gate, 0);
        if let ClientFrame::Want(w) = &mut short {
            w.task = "short".into();
            w.group = "g-short".into();
            w.est_ms = 2_000;
        }
        assert!(
            granted_conns(&request_at(&mut s, &mut seq, 15_600, ConnId(3), short)).is_empty(),
            "{sched:?}: non-backfilled overrunning task in DONE-awaiting-EOF must not open overrun horizon"
        );

        seq += 1;
        let e_close = step(
            &mut s,
            &make_pkt(seq, 15_700, WireKind::ConnClosed { conn: ConnId(1) }),
        );
        assert_eq!(
            granted_conns(&e_close),
            vec![ConnId(2)],
            "{sched:?}: head must start immediately once O closes"
        );
    }
}

#[test]
fn a_requeued_task_keeps_its_place_only_for_a_recent_arrival_before_the_server_started() {
    const START: u64 = 1_700_000_000_000;
    let want = |group: &str, arrived_ms: Option<u64>| {
        let mut f = want_frame(1, 1, PriorityClass::Gate, None);
        if let ClientFrame::Want(w) = &mut f {
            w.group = group.into();
            w.arrived_ms = arrived_ms;
        }
        f
    };
    for (arrived, keeps_place) in [
        (Some(START - 60_000), true),
        (Some(START - 30 * 24 * 3_600_000), false),
        (Some(START), false),
        (Some(START + 5_000), false),
        (None, false),
    ] {
        for (sched, same_group) in [
            (SchedMode::Fifo, false),
            (SchedMode::Group, false),
            (SchedMode::Group, true),
        ] {
            let ctx = format!("{arrived:?} {sched:?} same_group={same_group}");
            let mut cfg = EngineConfig::new(1, 8_000);
            cfg.reserve = 0;
            cfg.sched = sched;
            let mut s = EngineState::new(cfg, START);
            let mut seq = 0;
            let (fresh, requeued) = (ConnId(2), ConnId(3));
            request(&mut s, &mut seq, ConnId(1), None, want("hold", None));
            let g = |name| if same_group { "g" } else { name };
            request(&mut s, &mut seq, fresh, None, want(g("a"), None));
            request(&mut s, &mut seq, requeued, None, want(g("b"), arrived));
            let done = |s: &mut EngineState, seq: &mut u64, conn| {
                let mut e = send(
                    s,
                    seq,
                    WireKind::Frame {
                        conn,
                        frame: ClientFrame::Done,
                    },
                );
                e.extend(send(s, seq, WireKind::ConnClosed { conn }));
                e
            };
            let first = granted_conns(&done(&mut s, &mut seq, ConnId(1)));
            let expected = if keeps_place { requeued } else { fresh };
            assert_eq!(first, [expected], "{ctx}");

            let effects = done(&mut s, &mut seq, expected);
            let rec = effects
                .iter()
                .find_map(|ef| match ef {
                    Effect::Record { record } => match record.as_ref() {
                        EventRecord::Task(t) => Some(t.clone()),
                        _ => None,
                    },
                    _ => None,
                })
                .expect("task record");
            assert_eq!(rec.reattached, keeps_place, "{ctx}");
            if keeps_place {
                assert_eq!(Some(rec.arrival_ms), arrived, "{ctx}");
                assert_eq!(
                    rec.arrival_ms + rec.wait_ms,
                    rec.start_ms.unwrap(),
                    "{ctx}: the wait counts from the original arrival"
                );
            }
        }
    }
}

#[test]
fn slice_nonreclaimable_flows_to_samples_snapshots_and_task_peaks_without_changing_bookings() {
    use crate::engine::effect::{build_http_status, build_snapshot};
    use crate::engine::schedule::SchedulePlan;
    use crate::engine::wire::RootUsage;

    let legacy_root: RootUsage = serde_json::from_str(
        r#"{"id":{"task":1},"cpu_ms":100,"rss_kb":4096,"overlaps_surviving_root":false}"#,
    )
    .unwrap();
    assert_eq!(legacy_root.slice_nonreclaimable_kb, None);

    let cfg = EngineConfig::new(8, 16_000);
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    let send_sample = |s: &mut EngineState,
                       seq: &mut u64,
                       mono_ms: u64,
                       supported: bool,
                       per_root: Vec<RootUsage>|
     -> Vec<Effect> {
        let tick = send_at(s, seq, mono_ms, WireKind::Tick);
        let op = tick
            .iter()
            .find_map(|ef| match ef {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("sample op");
        send_at(
            s,
            seq,
            mono_ms,
            WireKind::Sampled {
                op,
                sample: Box::new(crate::engine::wire::MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 1_000,
                    ours_mc: 1_000,
                    yielding_mc: 0,
                    per_root,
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
                    load1: 1.0,
                    psi_cpu_pct: None,
                    run_liveness: Vec::new(),
                    slice_mem_supported: supported,
                }),
            },
        )
    };

    let mut w1 = want_frame_mem(2, 2, PriorityClass::Gate, 2_000);
    if let ClientFrame::Want(ref mut w) = w1 {
        w.task = "t1".into();
        w.group = "g1".into();
    }
    let mut w2 = want_frame_mem(2, 2, PriorityClass::Gate, 1_000);
    if let ClientFrame::Want(ref mut w) = w2 {
        w.task = "t2".into();
        w.group = "g1".into();
    }
    request_at(&mut s, &mut seq, 100, ConnId(1), w1);
    request_at(&mut s, &mut seq, 100, ConnId(2), w2);
    let reserved_before = s.world.reserved_mem_mb();
    assert_eq!(reserved_before, 3_000);

    let effs1 = send_sample(
        &mut s,
        &mut seq,
        1_000,
        true,
        vec![
            RootUsage {
                id: OwnerId::Task(TaskId(1)),
                cpu_ms: 500,
                rss_kb: 50 * 1024,
                slice_nonreclaimable_kb: Some(300 * 1024 + 512),
                overlaps_surviving_root: false,
            },
            RootUsage {
                id: OwnerId::Task(TaskId(2)),
                cpu_ms: 500,
                rss_kb: 100 * 1024,
                slice_nonreclaimable_kb: Some(100 * 1024 + 512),
                overlaps_surviving_root: false,
            },
        ],
    );
    let sr1 = effs1
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Sample(sr) => Some(sr),
                _ => None,
            },
            _ => None,
        })
        .expect("initial SampleRecord");
    assert_eq!(sr1.mem_ours_nonreclaimable_mb, Some(401));
    assert_eq!(
        s.world.reserved_mem_mb(),
        reserved_before,
        "slice non-reclaimable telemetry must never alter memory bookings"
    );

    let snap1 = build_snapshot(&s.world, &SchedulePlan::default());
    assert_eq!(snap1.mem_ours_nonreclaimable_mb, Some(401));
    let http1 = build_http_status(&s.world, "orchestra");
    assert_eq!(http1.mem_ours_nonreclaimable_mb, Some(401));
    let tv1 = snap1.running.iter().find(|t| t.task == "t1").unwrap();
    assert_eq!(tv1.slice_nonreclaimable_current_mb, Some(300));
    assert_eq!(tv1.slice_nonreclaimable_peak_mb, Some(300));
    assert_eq!(s.world.tasks[&TaskId(1)].releasable_host_mem_mb(), 2_000);

    send_sample(
        &mut s,
        &mut seq,
        2_000,
        true,
        vec![
            RootUsage {
                id: OwnerId::Task(TaskId(1)),
                cpu_ms: 200,
                rss_kb: 40 * 1024,
                slice_nonreclaimable_kb: Some(120 * 1024),
                overlaps_surviving_root: false,
            },
            RootUsage {
                id: OwnerId::Task(TaskId(2)),
                cpu_ms: 0,
                rss_kb: 0,
                slice_nonreclaimable_kb: None,
                overlaps_surviving_root: false,
            },
        ],
    );
    let snap2 = build_snapshot(&s.world, &SchedulePlan::default());
    assert_eq!(snap2.mem_ours_nonreclaimable_mb, None);
    let tv1_2 = snap2.running.iter().find(|t| t.task == "t1").unwrap();
    let tv2_2 = snap2.running.iter().find(|t| t.task == "t2").unwrap();
    assert_eq!(tv1_2.slice_nonreclaimable_current_mb, Some(120));
    assert_eq!(tv1_2.slice_nonreclaimable_peak_mb, Some(300));
    assert_eq!(tv2_2.slice_nonreclaimable_current_mb, None);
    assert_eq!(tv2_2.slice_nonreclaimable_peak_mb, Some(100));

    send_at(
        &mut s,
        &mut seq,
        2_500,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Exit {
                rc: 0,
                peak_mb: 950,
            },
        },
    );
    let e1_done = finish_task_at(&mut s, &mut seq, 2_600, ConnId(1));
    let rec1 = task_record_for(&e1_done, "t1");
    assert_eq!(rec1.peak_mb, 950);
    assert_eq!(rec1.slice_nonreclaimable_peak_mb, Some(300));

    let e2_done = finish_task_at(&mut s, &mut seq, 2_700, ConnId(2));
    let rec2 = task_record_for(&e2_done, "t2");
    assert_eq!(rec2.slice_nonreclaimable_peak_mb, Some(100));

    send_sample(&mut s, &mut seq, 2_800, true, Vec::new());
    assert_eq!(s.world.machine.mem_ours_nonreclaimable_mb, Some(0));
    send_sample(&mut s, &mut seq, 2_900, false, Vec::new());
    assert_eq!(s.world.machine.mem_ours_nonreclaimable_mb, None);

    let mut w3 = want_frame_mem(1, 1, PriorityClass::Gate, 512);
    if let ClientFrame::Want(ref mut w) = w3 {
        w.task = "t3".into();
        w.group = "g2".into();
    }
    request_at(&mut s, &mut seq, 3_000, ConnId(3), w3);
    let effs3 = send_sample(
        &mut s,
        &mut seq,
        12_000,
        true,
        vec![RootUsage {
            id: OwnerId::Task(TaskId(3)),
            cpu_ms: 100,
            rss_kb: 80 * 1024,
            slice_nonreclaimable_kb: None,
            overlaps_surviving_root: false,
        }],
    );
    let sr3 = effs3
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Sample(sr) => Some(sr),
                _ => None,
            },
            _ => None,
        })
        .expect("second 10s SampleRecord");
    let sr3_json = serde_json::to_value(sr3).unwrap();
    assert!(
        sr3_json.get("mem_ours_nonreclaimable_mb").is_none(),
        "must omit mem_ours_nonreclaimable_mb when unavailable: {sr3_json}"
    );
    let snap3_json =
        serde_json::to_value(build_snapshot(&s.world, &SchedulePlan::default())).unwrap();
    assert!(snap3_json.get("mem_ours_nonreclaimable_mb").is_none());
    let tv3_json = &snap3_json["running"][0];
    assert!(tv3_json.get("slice_nonreclaimable_current_mb").is_none());
    assert!(tv3_json.get("slice_nonreclaimable_peak_mb").is_none());

    let e3_done = finish_task_at(&mut s, &mut seq, 12_500, ConnId(3));
    let rec3_json = serde_json::to_value(task_record_for(&e3_done, "t3")).unwrap();
    assert!(
        rec3_json.get("slice_nonreclaimable_peak_mb").is_none(),
        "must omit slice_nonreclaimable_peak_mb when unavailable: {rec3_json}"
    );
    s.world.check_invariants().unwrap();
}

#[test]
fn feedback_ignores_competing_load_while_underutilized_and_reacts_under_saturation() {
    let mut cfg = EngineConfig::new(32, 32_000);
    cfg.feedback = true;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let mut t = 0u64;

    for i in 0..40 {
        t += 1_000;
        let psi = if i < 20 { None } else { Some(2.0) };
        feed_machine_sample_psi_at(&mut s, &mut seq, t, 12_000, 0, 0, Vec::new(), psi);
        assert_eq!(
            s.world.pool_cpus, 32,
            "idle-ish host shrunk pool on sample {i}"
        );
    }

    t += 1_000;
    feed_machine_sample_psi_at(&mut s, &mut seq, t, 28_000, 16_000, 0, Vec::new(), None);
    assert_eq!(s.world.pool_cpus, 32, "must respect shrink dwell");
    let mut shrunk_at = None;
    for i in 2..=30 {
        t += 1_000;
        feed_machine_sample_psi_at(&mut s, &mut seq, t, 28_000, 16_000, 0, Vec::new(), None);
        if s.world.pool_cpus < 32 {
            shrunk_at = Some(i);
            break;
        }
    }
    assert!(
        shrunk_at.is_some(),
        "pool should shrink under sustained saturation"
    );
    let shrunk_pool = s.world.pool_cpus;
    assert!(shrunk_pool < 32);

    t += 1_000;
    feed_machine_sample_psi_at(&mut s, &mut seq, t, 4_000, 0, 0, Vec::new(), None);
    assert_eq!(s.world.pool_cpus, shrunk_pool, "must respect grow dwell");
    let mut recovered = false;
    for _ in 2..=60 {
        t += 1_000;
        feed_machine_sample_psi_at(&mut s, &mut seq, t, 4_000, 0, 0, Vec::new(), None);
        if s.world.pool_cpus == 32 {
            recovered = true;
            break;
        }
    }
    assert!(
        recovered,
        "pool should recover to nominal after saturation ends, got {}",
        s.world.pool_cpus
    );
    s.world.check_invariants().unwrap();
}

#[test]
fn feedback_reacts_to_high_cpu_psi_even_when_busy_cores_are_low() {
    let mut cfg = EngineConfig::new(32, 32_000);
    cfg.feedback = true;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let mut t = 0u64;

    for _ in 0..30 {
        t += 1_000;
        feed_machine_sample_psi_at(&mut s, &mut seq, t, 10_000, 0, 0, Vec::new(), Some(25.0));
    }
    assert!(
        s.world.pool_cpus < 32,
        "high CPU PSI should gate competing load into Ctl even below busy threshold"
    );
    s.world.check_invariants().unwrap();
}

#[test]
fn feedback_yielding_background_cpu_does_not_trip_saturation_gate() {
    let mut cfg = EngineConfig::new(16, 16_000);
    cfg.feedback = true;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let mut t = 0u64;

    for _ in 0..40 {
        t += 1_000;
        feed_machine_sample_psi_at(&mut s, &mut seq, t, 16_000, 2_000, 10_000, Vec::new(), None);
    }
    assert_eq!(
        s.world.pool_cpus, 16,
        "yielding background work must not trip the saturation gate"
    );
}

#[test]
fn v1_peak_charge_decays_after_warmup_frees_room_and_repays_debt() {
    let mut cfg = EngineConfig::new(4, 16_000);
    cfg.sched = SchedMode::Group;
    cfg.charge_rule = ChargeRule::V1Peak;
    cfg.feedback = false;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    assert_eq!(
        granted_conns(&request_at(
            &mut s,
            &mut seq,
            0,
            ConnId(1),
            want_frame(4, 4, PriorityClass::Gate, None)
        )),
        vec![ConnId(1)]
    );
    let tid1 = TaskId(1);
    let initial_charge = s.world.tasks[&tid1].charge_mc;
    assert_eq!(initial_charge, 4_000);

    assert!(
        granted_conns(&request_at(
            &mut s,
            &mut seq,
            1_000,
            ConnId(2),
            want_frame(1, 1, PriorityClass::Gate, None)
        ))
        .is_empty()
    );

    let quiet_sample = |s: &mut EngineState, seq: &mut u64, t_ms: u64, tid: TaskId| {
        feed_machine_sample_psi_at(
            s,
            seq,
            t_ms,
            50,
            50,
            0,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(tid),
                cpu_ms: 50,
                rss_kb: 0,
                overlaps_surviving_root: false,
                slice_nonreclaimable_kb: None,
            }],
            None,
        )
    };

    for sec in 2..=20 {
        let eff = quiet_sample(&mut s, &mut seq, sec * 1_000, tid1);
        assert!(
            granted_conns(&eff).is_empty(),
            "Task 2 admitted before warmup at {sec}s"
        );
        assert_eq!(s.world.tasks[&tid1].charge_mc, initial_charge);
    }

    let mut admitted_t2 = false;
    for sec in 21..=45 {
        let eff = quiet_sample(&mut s, &mut seq, sec * 1_000, tid1);
        if granted_conns(&eff).contains(&ConnId(2)) {
            admitted_t2 = true;
            break;
        }
    }
    assert!(admitted_t2, "Task 2 should be admitted once Task 1 decays");
    let decayed = s.world.tasks[&tid1].charge_mc;
    assert!(decayed > 0 && decayed < initial_charge, "charge={decayed}");

    finish_task_at(&mut s, &mut seq, 46_000, ConnId(2));
    finish_task_at(&mut s, &mut seq, 46_500, ConnId(1));
    assert_eq!(
        granted_conns(&request_at(
            &mut s,
            &mut seq,
            47_000,
            ConnId(3),
            want_frame(4, 4, PriorityClass::Gate, None)
        )),
        vec![ConnId(3)]
    );
    let tid3 = TaskId(3);
    s.world.pool_cpus = 2;
    s.world.sync_debt_after_involuntary();
    let debt_before = s.world.debt_mc;
    assert!(debt_before > 0);
    for sec in 1..=40 {
        quiet_sample(&mut s, &mut seq, 47_000 + sec * 1_000, tid3);
    }
    assert!(
        s.world.debt_mc < debt_before,
        "charge decay must repay debt: before={debt_before}, after={}",
        s.world.debt_mc
    );
    s.world.check_invariants().unwrap();
}

#[test]
fn v1_peak_charge_decay_respects_floor_grant_cap_and_whole_rule() {
    let mut cfg = EngineConfig::new(8, 16_000);
    cfg.charge_rule = ChargeRule::V1Peak;
    cfg.feedback = false;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    for id in 1..=3u64 {
        assert_eq!(
            granted_conns(&request_at(
                &mut s,
                &mut seq,
                0,
                ConnId(id),
                want_frame(2, 2, PriorityClass::Gate, None)
            )),
            vec![ConnId(id)]
        );
    }
    let (t_zero, t_tiny, t_steady) = (TaskId(1), TaskId(2), TaskId(3));

    for sec in 1..=40 {
        feed_machine_sample_psi_at(
            &mut s,
            &mut seq,
            sec * 1_000,
            850,
            850,
            0,
            vec![
                crate::engine::wire::RootUsage {
                    id: OwnerId::Task(t_zero),
                    cpu_ms: 0,
                    rss_kb: 0,
                    overlaps_surviving_root: false,
                    slice_nonreclaimable_kb: None,
                },
                crate::engine::wire::RootUsage {
                    id: OwnerId::Task(t_tiny),
                    cpu_ms: 50,
                    rss_kb: 0,
                    overlaps_surviving_root: false,
                    slice_nonreclaimable_kb: None,
                },
                crate::engine::wire::RootUsage {
                    id: OwnerId::Task(t_steady),
                    cpu_ms: 800,
                    rss_kb: 0,
                    overlaps_surviving_root: false,
                    slice_nonreclaimable_kb: None,
                },
            ],
            None,
        );
    }
    let zero_charge = s.world.tasks[&t_zero].charge_mc;
    let tiny_charge = s.world.tasks[&t_tiny].charge_mc;
    let steady_charge = s.world.tasks[&t_steady].charge_mc;
    assert!(zero_charge > 0 && zero_charge < 1_000, "zero={zero_charge}");
    assert_eq!(
        zero_charge, tiny_charge,
        "both idle tasks should settle to the same positive floor"
    );
    assert!(
        steady_charge > 800 && steady_charge < 2_000,
        "steady task should decay below grant with headroom above usage, got {steady_charge}"
    );

    feed_machine_sample_psi_at(
        &mut s,
        &mut seq,
        41_000,
        10_000,
        10_000,
        0,
        vec![crate::engine::wire::RootUsage {
            id: OwnerId::Task(t_zero),
            cpu_ms: 10_000,
            rss_kb: 0,
            overlaps_surviving_root: false,
            slice_nonreclaimable_kb: None,
        }],
        None,
    );
    assert_eq!(s.world.tasks[&t_zero].charge_mc, 2_000);
    s.world.check_invariants().unwrap();

    let mut cfg_w = EngineConfig::new(4, 16_000);
    cfg_w.charge_rule = ChargeRule::V0Whole;
    cfg_w.feedback = false;
    let mut sw = EngineState::new(cfg_w, 1_700_000_000_000);
    let mut seq_w = 0u64;
    assert_eq!(
        granted_conns(&request_at(
            &mut sw,
            &mut seq_w,
            0,
            ConnId(1),
            want_frame(2, 2, PriorityClass::Gate, None)
        )),
        vec![ConnId(1)]
    );
    for sec in 1..=45 {
        feed_machine_sample_psi_at(
            &mut sw,
            &mut seq_w,
            sec * 1_000,
            0,
            0,
            0,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(TaskId(1)),
                cpu_ms: 0,
                rss_kb: 0,
                overlaps_surviving_root: false,
                slice_nonreclaimable_kb: None,
            }],
            None,
        );
    }
    assert_eq!(sw.world.tasks[&TaskId(1)].charge_mc, 2_000);
}

#[test]
fn v1_peak_upward_burst_after_decay_ratchets_immediately_and_holds_across_window() {
    let mut cfg = EngineConfig::new(4, 16_000);
    cfg.charge_rule = ChargeRule::V1Peak;
    cfg.feedback = false;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    assert_eq!(
        granted_conns(&request_at(
            &mut s,
            &mut seq,
            0,
            ConnId(1),
            want_frame(4, 4, PriorityClass::Gate, None)
        )),
        vec![ConnId(1)]
    );
    let tid = TaskId(1);

    let sample_cpu = |s: &mut EngineState, seq: &mut u64, t_ms: u64, cpu_ms: u64| {
        feed_machine_sample_psi_at(
            s,
            seq,
            t_ms,
            cpu_ms,
            cpu_ms,
            0,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(tid),
                cpu_ms,
                rss_kb: 0,
                overlaps_surviving_root: false,
                slice_nonreclaimable_kb: None,
            }],
            None,
        )
    };

    for sec in 1..=40 {
        sample_cpu(&mut s, &mut seq, sec * 1_000, 0);
    }
    let decayed = s.world.tasks[&tid].charge_mc;
    assert!(decayed < 1_000, "should have decayed, got {decayed}");

    sample_cpu(&mut s, &mut seq, 41_000, 3_000);
    let bursted = s.world.tasks[&tid].charge_mc;
    assert!(
        (3_000..=4_000).contains(&bursted),
        "upward burst must ratchet immediately, got {bursted}"
    );

    for sec in 42..=55 {
        sample_cpu(&mut s, &mut seq, sec * 1_000, 0);
    }
    assert!(
        s.world.tasks[&tid].charge_mc >= 3_000,
        "burst should remain protected while inside the rolling window"
    );

    for sec in 56..=80 {
        sample_cpu(&mut s, &mut seq, sec * 1_000, 0);
    }
    assert_eq!(
        s.world.tasks[&tid].charge_mc, decayed,
        "charge should decay back once burst leaves the rolling window"
    );
    s.world.check_invariants().unwrap();
}

#[test]
fn v1_peak_charge_decay_skips_unmeasured_tasks() {
    let mut cfg = EngineConfig::new(4, 16_000);
    cfg.charge_rule = ChargeRule::V1Peak;
    cfg.feedback = false;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    let mut frame = want_frame(4, 4, PriorityClass::Gate, None);
    if let ClientFrame::Want(ref mut wf) = frame {
        wf.unmeasured = true;
    }
    assert_eq!(
        granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), frame)),
        vec![ConnId(1)]
    );
    let tid = TaskId(1);
    assert_eq!(s.world.tasks[&tid].charge_mc, 4_000);

    for sec in 1..=45 {
        feed_machine_sample_psi_at(
            &mut s,
            &mut seq,
            sec * 1_000,
            10,
            10,
            0,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(tid),
                cpu_ms: 10,
                rss_kb: 0,
                overlaps_surviving_root: false,
                slice_nonreclaimable_kb: None,
            }],
            None,
        );
    }
    assert_eq!(
        s.world.tasks[&tid].charge_mc, 4_000,
        "--unmeasured task must keep its stand-in CPU booking past warmup"
    );
    s.world.check_invariants().unwrap();
}

#[test]
fn v1_peak_charge_decay_floors_at_lent_legacy_child_slots_and_preserves_root_promotion() {
    let mut cfg = EngineConfig::new(4, 16_000);
    cfg.sched = SchedMode::Easy;
    cfg.charge_rule = ChargeRule::V1Peak;
    cfg.feedback = false;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let t_key = ProcKey {
        pid: 200,
        start_time: 5,
    };
    let l_key = ProcKey {
        pid: 201,
        start_time: 6,
    };

    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            10,
            WireKind::ConnOpened {
                conn: ConnId(1),
                peer: Some(t_key),
                user: None,
            },
        ),
    );
    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            20,
            WireKind::Frame {
                conn: ConnId(1),
                frame: want_frame(4, 4, PriorityClass::Gate, None),
            },
        ),
    );
    assert_eq!(s.world.tasks[&TaskId(1)].charge_mc, 4_000);

    seq += 1;
    step(
        &mut s,
        &make_pkt(
            seq,
            30,
            WireKind::ConnOpened {
                conn: ConnId(2),
                peer: Some(l_key),
                user: None,
            },
        ),
    );
    seq += 1;
    let e = step(
        &mut s,
        &make_pkt(
            seq,
            40,
            WireKind::Frame {
                conn: ConnId(2),
                frame: req_frame(2, PriorityClass::Gate, l_key, vec![t_key]),
            },
        ),
    );
    drive_fifo_effects(&mut s, &mut seq, e);
    assert_eq!(s.world.tasks[&TaskId(1)].lent_slots_total(), 2);

    for sec in 1..=45 {
        feed_machine_sample_psi_at(
            &mut s,
            &mut seq,
            sec * 1_000,
            0,
            0,
            0,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(TaskId(1)),
                cpu_ms: 0,
                rss_kb: 0,
                overlaps_surviving_root: false,
                slice_nonreclaimable_kb: None,
            }],
            None,
        );
    }
    assert_eq!(
        s.world.tasks[&TaskId(1)].charge_mc,
        2_000,
        "decayed V1Peak charge must stay floored at lent legacy slots * 1000 mc"
    );
    s.world.check_invariants().unwrap();

    seq += 1;
    step(
        &mut s,
        &make_pkt(seq, 46_000, WireKind::ConnClosed { conn: ConnId(1) }),
    );
    let cl = &s.world.leases[&LeaseId(1)];
    assert_eq!(cl.owner, None);
    assert_eq!(cl.root_charge_mc, 2_000);
    assert_eq!(s.world.subtree_tokens(LeaseId(1)), 2);
    assert_eq!(s.world.total_root_charge_mc(), 2_000);
    s.world.check_invariants().unwrap();
}

#[test]
fn sample_record_carries_the_unmeasured_credit_applied_and_the_status_competing_value() {
    use crate::engine::effect::build_http_status;
    let mut cfg = EngineConfig::new(16, 16_000);
    cfg.feedback = true;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;
    let mut frame = want_frame(4, 4, PriorityClass::Gate, None);
    if let ClientFrame::Want(w) = &mut frame {
        w.unmeasured = true;
    }
    assert_eq!(
        granted_conns(&request_at(&mut s, &mut seq, 100, ConnId(1), frame)),
        vec![ConnId(1)]
    );
    let tid = *s.world.tasks.keys().next().unwrap();

    let mut samples = 0;
    for i in 1..=25u64 {
        let effects = feed_machine_sample_psi_at(
            &mut s,
            &mut seq,
            i * 1_000,
            10_000,
            100,
            300,
            vec![crate::engine::wire::RootUsage {
                id: OwnerId::Task(tid),
                cpu_ms: 100,
                rss_kb: 0,
                slice_nonreclaimable_kb: None,
                overlaps_surviving_root: false,
            }],
            OPEN_GATE,
        );
        let fed = s.world.ctl.recent.back().copied().unwrap();
        let status = build_http_status(&s.world, "h");
        for ef in &effects {
            if let Effect::Record { record } = ef
                && let EventRecord::Sample(sr) = record.as_ref()
            {
                samples += 1;
                let credit = sr
                    .unmeasured_credit
                    .expect("unmeasured_credit on every sample");
                assert!(credit > 0.0, "an --unmeasured booking must earn credit");
                assert!(
                    (sr.cores_outside - sr.cores_yielding - credit - fed).abs() < 1e-9,
                    "credit {credit} must be what was subtracted from outside {} to feed {fed}",
                    sr.cores_outside
                );
                assert_eq!(
                    sr.cores_competing_ema.to_bits(),
                    status.cpus_competing.to_bits(),
                    "sample cores_competing_ema must be /v1/status cpus_competing on the same tick"
                );
            }
        }
    }
    assert!(
        samples >= 2,
        "expected periodic sample records, got {samples}"
    );

    finish_task_at(&mut s, &mut seq, 26_000, ConnId(1));
    let effects = feed_machine_sample_psi_at(
        &mut s,
        &mut seq,
        40_000,
        10_000,
        0,
        300,
        Vec::new(),
        OPEN_GATE,
    );
    let sr = effects
        .iter()
        .find_map(|ef| match ef {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::Sample(sr) => Some(sr.clone()),
                _ => None,
            },
            _ => None,
        })
        .expect("sample record after the booking ends");
    assert_eq!(sr.unmeasured_credit, Some(0.0));
    s.world.check_invariants().unwrap();
}

#[test]
fn group_mode_starts_tasks_of_one_run_in_arrival_order() {
    let mut cfg = EngineConfig::new(2, 8_000);
    cfg.sched = SchedMode::Group;
    cfg.reserve = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    let mut blocker = want_frame_mem(2, 2, PriorityClass::Gate, 0);
    if let ClientFrame::Want(w) = &mut blocker {
        w.task = "blocker".into();
        w.group = "g-blocker".into();
        w.est_ms = 10_000;
    }
    assert_eq!(
        granted_conns(&request_at(&mut s, &mut seq, 0, ConnId(1), blocker)),
        vec![ConnId(1)]
    );

    let mut short = want_frame_mem(1, 1, PriorityClass::Gate, 0);
    if let ClientFrame::Want(w) = &mut short {
        w.task = "short".into();
        w.group = "g-run".into();
        w.est_ms = 1_000;
    }
    assert!(granted_conns(&request_at(&mut s, &mut seq, 1_000, ConnId(2), short)).is_empty());

    let mut long = want_frame_mem(2, 2, PriorityClass::Gate, 0);
    if let ClientFrame::Want(w) = &mut long {
        w.task = "long".into();
        w.group = "g-run".into();
        w.est_ms = 60_000;
    }
    assert!(granted_conns(&request_at(&mut s, &mut seq, 2_000, ConnId(3), long)).is_empty());

    let freed = send_at(
        &mut s,
        &mut seq,
        10_000,
        WireKind::ConnClosed { conn: ConnId(1) },
    );
    assert_eq!(
        granted_conns(&freed),
        vec![ConnId(2)],
        "the short task arrived first in its run, so it starts first"
    );

    let freed = send_at(
        &mut s,
        &mut seq,
        11_000,
        WireKind::ConnClosed { conn: ConnId(2) },
    );
    assert_eq!(
        granted_conns(&freed),
        vec![ConnId(3)],
        "the long task starts once the short one ends"
    );
}

fn task_granted(effects: &[Effect], to: ConnId) -> bool {
    effects.iter().any(
        |e| matches!(e, Effect::Send { conn, frame: ServerFrame::GrantTask { .. } } if *conn == to),
    )
}

fn kill_handle_reply(effects: &[Effect], to: ConnId) -> Option<bool> {
    effects.iter().find_map(|e| match e {
        Effect::Send {
            conn,
            frame: ServerFrame::KillHandle { accepted },
        } if *conn == to => Some(*accepted),
        _ => None,
    })
}

fn kill_handle(
    s: &mut EngineState,
    seq: &mut u64,
    conn: ConnId,
    cgroup: Option<&str>,
) -> Vec<Effect> {
    send(
        s,
        seq,
        WireKind::Frame {
            conn,
            frame: ClientFrame::KillHandle {
                slice: "nicely_1001.slice".into(),
                cgroup: cgroup.map(str::to_string),
                refused: cgroup
                    .is_none()
                    .then(|| "not on a cgroup v2 file system".into()),
            },
        },
    )
}

fn slice_kills(effects: &[Effect]) -> Vec<(crate::engine::types::OpId, OwnerId, ConnId)> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::KillSlice { op, target, conn } => Some((*op, *target, *conn)),
            _ => None,
        })
        .collect()
}

const SLICE_DIR: &str =
    "/sys/fs/cgroup/user.slice/user-1001.slice/user@1001.service/nicely_1001.slice";

#[test]
fn a_running_tasks_kill_handle_is_acknowledged_and_any_other_is_refused_and_closed() {
    let mut s = EngineState::new(EngineConfig::new(2, 8_000), 1_700_000_000_000);
    let mut seq = 0;
    let peer = |pid| ProcKey { pid, start_time: 7 };
    let granted = request(
        &mut s,
        &mut seq,
        ConnId(1),
        Some(peer(1001)),
        want_frame(2, 2, PriorityClass::Gate, None),
    );
    assert!(task_granted(&granted, ConnId(1)));
    let queued = request(
        &mut s,
        &mut seq,
        ConnId(2),
        Some(peer(1002)),
        want_frame(2, 2, PriorityClass::Gate, None),
    );
    assert!(!task_granted(&queued, ConnId(2)));

    let eff = kill_handle(&mut s, &mut seq, ConnId(2), Some(SLICE_DIR));
    assert_eq!(kill_handle_reply(&eff, ConnId(2)), Some(false));
    assert!(eff.contains(&Effect::DropKillHandle { conn: ConnId(2) }));

    let eff = kill_handle(&mut s, &mut seq, ConnId(1), None);
    assert_eq!(kill_handle_reply(&eff, ConnId(1)), Some(false));
    assert!(
        !eff.iter()
            .any(|e| matches!(e, Effect::DropKillHandle { .. }))
    );

    let eff = kill_handle(&mut s, &mut seq, ConnId(1), Some(SLICE_DIR));
    assert_eq!(kill_handle_reply(&eff, ConnId(1)), Some(true));
    assert!(
        !eff.iter()
            .any(|e| matches!(e, Effect::DropKillHandle { .. }))
    );

    let eff = kill_handle(
        &mut s,
        &mut seq,
        ConnId(1),
        Some("/sys/fs/cgroup/other.slice"),
    );
    assert_eq!(kill_handle_reply(&eff, ConnId(1)), Some(false));
    assert!(eff.contains(&Effect::DropKillHandle { conn: ConnId(1) }));

    let tick = send(&mut s, &mut seq, WireKind::Tick);
    let cgroups = tick.iter().find_map(|e| match e {
        Effect::SampleMachine { task_cgroups, .. } => Some(task_cgroups.clone()),
        _ => None,
    });
    let task = s
        .world
        .tasks
        .values()
        .find(|t| t.conn == ConnId(1))
        .unwrap()
        .id;
    assert_eq!(
        cgroups,
        Some(vec![(OwnerId::Task(task), SLICE_DIR.to_string())])
    );
    s.world.check_invariants().unwrap();
}

#[test]
fn closing_a_task_with_a_kill_handle_kills_its_slice_and_holds_capacity_until_it_is_empty() {
    for done_first in [true, false] {
        let mut s = EngineState::new(EngineConfig::new(2, 8_000), 1_700_000_000_000);
        let mut seq = 0;
        let a = ProcKey {
            pid: 1001,
            start_time: 7,
        };
        request(
            &mut s,
            &mut seq,
            ConnId(1),
            Some(a),
            want_frame(2, 2, PriorityClass::Gate, None),
        );
        send(
            &mut s,
            &mut seq,
            WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Pgid {
                    pgid: 1005,
                    leader_start_time: Some(9),
                },
            },
        );
        kill_handle(&mut s, &mut seq, ConnId(1), Some(SLICE_DIR));
        let queued = request(
            &mut s,
            &mut seq,
            ConnId(2),
            Some(ProcKey {
                pid: 1002,
                start_time: 7,
            }),
            want_frame(2, 2, PriorityClass::Gate, None),
        );
        assert!(!task_granted(&queued, ConnId(2)));
        if done_first {
            send(
                &mut s,
                &mut seq,
                WireKind::Frame {
                    conn: ConnId(1),
                    frame: ClientFrame::Done,
                },
            );
        }

        let closed = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
        let kills = slice_kills(&closed);
        assert_eq!(kills.len(), 1, "done_first={done_first}: {closed:?}");
        let (op, target, conn) = kills[0];
        assert_eq!(conn, ConnId(1));
        assert!(
            !closed.iter().any(|e| matches!(e, Effect::Kill { .. })),
            "done_first={done_first}: {closed:?}"
        );
        assert!(
            !task_granted(&closed, ConnId(2)),
            "charge held while populated"
        );
        let tick = send(&mut s, &mut seq, WireKind::Tick);
        assert!(
            !task_granted(&tick, ConnId(2)),
            "charge held while populated"
        );

        let empty = send(
            &mut s,
            &mut seq,
            WireKind::KillDone {
                op,
                target,
                killed: true,
            },
        );
        assert!(
            task_granted(&empty, ConnId(2)),
            "done_first={done_first}: the charge goes once the slice is empty: {empty:?}"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn closing_a_lease_with_a_kill_handle_kills_its_slice_and_holds_capacity_until_it_is_empty() {
    for done_first in [true, false] {
        let mut cfg = EngineConfig::new(2, 8_000);
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0;
        let peer = |pid| ProcKey { pid, start_time: 7 };
        let frame = |conn, frame| WireKind::Frame { conn, frame };
        let holder = req_frame_mem(2, peer(1001), 6_000, 500);
        let effects = request(&mut s, &mut seq, ConnId(1), Some(peer(1001)), holder);
        assert!(lease_granted(
            &drive_fifo_effects(&mut s, &mut seq, effects),
            ConnId(1)
        ));
        let handle = kill_handle(&mut s, &mut seq, ConnId(1), Some(SLICE_DIR));
        assert_eq!(kill_handle_reply(&handle, ConnId(1)), Some(true));
        let pgid = ClientFrame::Pgid {
            pgid: 1005,
            leader_start_time: Some(9),
        };
        send(&mut s, &mut seq, frame(ConnId(1), pgid));
        let waiting = want_frame_mem(1, 1, PriorityClass::Gate, 4_000);
        let queued = request(&mut s, &mut seq, ConnId(2), Some(peer(1002)), waiting);
        assert!(!task_granted(&queued, ConnId(2)));

        let closing = if done_first {
            frame(ConnId(1), ClientFrame::Done)
        } else {
            WireKind::ConnClosed { conn: ConnId(1) }
        };
        let mut closed = send(&mut s, &mut seq, closing);
        let kills = slice_kills(&closed);
        assert_eq!(kills.len(), 1, "done_first={done_first}: {closed:?}");
        let (op, target, conn) = kills[0];
        assert_eq!(conn, ConnId(1));
        closed.retain(|e| !matches!(e, Effect::KillSlice { .. }));
        assert!(
            !closed.iter().any(|e| matches!(e, Effect::Kill { .. })),
            "done_first={done_first}: {closed:?}"
        );
        let mut held = drive_fifo_effects(&mut s, &mut seq, closed);
        held.extend(send(&mut s, &mut seq, WireKind::Tick));
        assert!(!task_granted(&held, ConnId(2)), "held while populated");

        let killed = WireKind::KillDone {
            op,
            target,
            killed: true,
        };
        let empty = send(&mut s, &mut seq, killed);
        assert!(
            task_granted(&empty, ConnId(2)),
            "done_first={done_first}: the charge goes once the slice is empty: {empty:?}"
        );
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn a_task_without_a_kill_handle_closes_as_before() {
    let mut s = EngineState::new(EngineConfig::new(2, 8_000), 1_700_000_000_000);
    let mut seq = 0;
    request(
        &mut s,
        &mut seq,
        ConnId(1),
        Some(ProcKey {
            pid: 1001,
            start_time: 7,
        }),
        want_frame(2, 2, PriorityClass::Gate, None),
    );
    send(
        &mut s,
        &mut seq,
        WireKind::Frame {
            conn: ConnId(1),
            frame: ClientFrame::Done,
        },
    );
    request(
        &mut s,
        &mut seq,
        ConnId(2),
        Some(ProcKey {
            pid: 1002,
            start_time: 7,
        }),
        want_frame(2, 2, PriorityClass::Gate, None),
    );
    let closed = send(&mut s, &mut seq, WireKind::ConnClosed { conn: ConnId(1) });
    assert!(slice_kills(&closed).is_empty());
    assert!(task_granted(&closed, ConnId(2)));
}

#[test]
fn a_req_without_its_protocol_is_refused_naming_the_minimum_nicely_run() {
    let mut s = EngineState::new(EngineConfig::new(2, 8_000), 1_700_000_000_000);
    let mut seq = 0;
    let frame =
        crate::engine::wire::parse_client_line("REQ 1 gate", crate::identity::PROTOCOL, |_, _| {
            unreachable!("an old client is refused before its request is observed")
        });
    let effects = request(&mut s, &mut seq, ConnId(1), None, frame);
    let min = crate::identity::RUN_MIN_CLIENT_VERSION;
    let refusal = effects.iter().find_map(|ef| match ef {
        Effect::Send {
            conn: ConnId(1),
            frame,
        } => Some(frame.to_wire()),
        _ => None,
    });
    assert!(
        refusal
            .as_deref()
            .is_some_and(|w| w.starts_with("ERR protocol")
                && w.contains(&format!("use nicely {min} or later"))),
        "expected a refusal naming nicely {min}, got {effects:?}"
    );
}
#[test]
fn swap_telemetry_flows_to_samples_and_status_without_affecting_pressure_or_scheduling() {
    use crate::engine::effect::{build_http_status, build_snapshot};
    use crate::engine::schedule::SchedulePlan;

    let mut cfg = EngineConfig::new(4, 8_000);
    cfg.feedback = true;
    let mut state = EngineState::new(cfg, 1_700_000_000_000);
    let mut seq = 0u64;

    let push_sample = |state: &mut EngineState,
                       seq: &mut u64,
                       t_offset_ms: u64,
                       used: Option<u64>,
                       in_bps: Option<f64>,
                       out_bps: Option<f64>| {
        let tick = send_at(state, seq, t_offset_ms, WireKind::Tick);
        let op = tick
            .iter()
            .find_map(|e| match e {
                Effect::SampleMachine { op, .. } => Some(*op),
                _ => None,
            })
            .expect("tick requests SampleMachine");
        send_at(
            state,
            seq,
            t_offset_ms + 10,
            WireKind::Sampled {
                op,
                sample: Box::new(crate::engine::wire::MachineSample {
                    dt_ms: 1_000,
                    busy_mc: 0,
                    ours_mc: 0,
                    yielding_mc: 0,
                    per_root: Vec::new(),
                    mem_avail_mb: 7_000,
                    mem_ceiling_mb: None,
                    container_vm_mem_mb: None,
                    daemon_mem_mb: None,
                    daemon_anon_mb: None,
                    swap_used_bytes: used,
                    swap_in_bytes_per_sec: in_bps,
                    swap_out_bytes_per_sec: out_bps,
                    mem_pressure: false,
                    pressure_label: "normal".into(),
                    load1: 0.2,
                    psi_cpu_pct: Some(0.0),
                    run_liveness: Vec::new(),
                    slice_mem_supported: false,
                }),
            },
        )
    };

    let sample_record_json = |effects: &[Effect]| {
        effects
            .iter()
            .find_map(|e| match e {
                Effect::Record { record } => match record.as_ref() {
                    EventRecord::Sample(record) => Some(serde_json::to_value(record).unwrap()),
                    _ => None,
                },
                _ => None,
            })
            .expect("expected emitted sample record")
    };

    let startup_effects = push_sample(&mut state, &mut seq, 1_000, Some(536_870_912), None, None);
    let sample_1 = sample_record_json(&startup_effects);
    let snap_1 =
        serde_json::to_value(build_snapshot(&state.world, &SchedulePlan::default())).unwrap();
    let http_1 = serde_json::to_value(build_http_status(&state.world, "host")).unwrap();
    assert_eq!(snap_1["schema"], 5, "{snap_1}");
    for view in [&sample_1, &snap_1, &http_1] {
        assert_eq!(view["swap_used_bytes"], 536_870_912, "{view}");
        assert!(view.get("swap_in_bytes_per_sec").is_none(), "{view}");
        assert!(view.get("swap_out_bytes_per_sec").is_none(), "{view}");
    }

    let active_effects = push_sample(
        &mut state,
        &mut seq,
        12_000,
        Some(8_589_934_592),
        Some(12_582_912.0),
        Some(25_165_824.0),
    );
    let sample_2 = sample_record_json(&active_effects);
    let snap_2 =
        serde_json::to_value(build_snapshot(&state.world, &SchedulePlan::default())).unwrap();
    let http_2 = serde_json::to_value(build_http_status(&state.world, "host")).unwrap();
    for view in [&sample_2, &snap_2, &http_2] {
        assert_eq!(view["swap_used_bytes"], 8_589_934_592u64, "{view}");
        assert_eq!(view["swap_in_bytes_per_sec"], 12_582_912.0, "{view}");
        assert_eq!(view["swap_out_bytes_per_sec"], 25_165_824.0, "{view}");
        assert_eq!(view["mem_backstop"], false, "{view}");
    }
    assert_eq!(state.world.pool_cpus, 4);
    let granted = request_at(
        &mut state,
        &mut seq,
        12_020,
        ConnId(1),
        want_frame_mem(2, 4, PriorityClass::Gate, 1_000),
    );
    assert!(
        task_granted(&granted, ConnId(1)),
        "swap telemetry must never block scheduling or alter pressure backstop"
    );

    let cleared_effects = push_sample(
        &mut state,
        &mut seq,
        24_000,
        None,
        Some(f64::INFINITY),
        Some(-1024.0),
    );
    assert_eq!(state.world.machine.swap_used_bytes, None);
    assert_eq!(state.world.machine.swap_in_bytes_per_sec, None);
    assert_eq!(state.world.machine.swap_out_bytes_per_sec, None);
    let sample_3 = sample_record_json(&cleared_effects);
    let snap_3 =
        serde_json::to_value(build_snapshot(&state.world, &SchedulePlan::default())).unwrap();
    let http_3 = serde_json::to_value(build_http_status(&state.world, "host")).unwrap();
    for view in [&sample_3, &snap_3, &http_3] {
        assert!(view.get("swap_used_bytes").is_none(), "{view}");
        assert!(view.get("swap_in_bytes_per_sec").is_none(), "{view}");
        assert!(view.get("swap_out_bytes_per_sec").is_none(), "{view}");
    }
}

fn docker_build(mem_mb: usize, max_running: usize) -> crate::engine::types::ShareConfig {
    crate::engine::types::ShareConfig {
        name: "docker-build".into(),
        mem_mb,
        max_running,
    }
}

fn member(share: &str, mem_fixed: usize) -> ClientFrame {
    let mut f = want_frame_mem(1, 1, PriorityClass::Gate, mem_fixed);
    if let ClientFrame::Want(w) = &mut f {
        w.share = Some(share.into());
    }
    f
}

fn finish(s: &mut EngineState, seq: &mut u64, conn: ConnId) -> Vec<Effect> {
    let frame = ClientFrame::Done;
    send(s, seq, WireKind::Frame { conn, frame });
    send(s, seq, WireKind::ConnClosed { conn })
}

#[test]
fn shares_that_repeat_a_name_or_leave_no_budget_are_refused() {
    let mut cfg = EngineConfig::new(8, 24_000);
    assert!(cfg.book_shares(vec![docker_build(1_000, 1); 2]).is_err());
    assert!(cfg.book_shares(vec![docker_build(24_000, 1)]).is_err());
    assert_eq!(cfg.mem_budget_mb, 24_000, "a refused share books nothing");
}

#[test]
fn a_share_books_its_memory_once_and_real_use_inside_it_is_not_counted_again() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 24_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.book_shares(vec![docker_build(16_000, 2)]).unwrap();
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        for conn in [ConnId(1), ConnId(2)] {
            let e = request(&mut s, &mut seq, conn, None, member("docker-build", 200));
            assert_eq!(granted_conns(&e), vec![conn], "{sched:?}");
        }
        let e = request(
            &mut s,
            &mut seq,
            ConnId(3),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 5_000),
        );
        assert_eq!(granted_conns(&e), vec![ConnId(3)], "{sched:?}");
        let e = request(
            &mut s,
            &mut seq,
            ConnId(4),
            None,
            want_frame_mem(1, 1, PriorityClass::Gate, 5_000),
        );
        assert!(granted_conns(&e).is_empty(), "{sched:?}: {e:?}");

        sample_mem(&mut s, &mut seq, 8_000, false, vec![]);
        let e = finish(&mut s, &mut seq, ConnId(3));
        assert_eq!(granted_conns(&e), vec![ConnId(4)], "{sched:?}: {e:?}");
        s.world.check_invariants().unwrap();
    }
}

#[test]
fn a_full_share_holds_its_next_member_until_one_ends_without_holding_other_work() {
    for sched in [SchedMode::Fifo, SchedMode::Easy, SchedMode::Group] {
        let mut cfg = EngineConfig::new(8, 24_000);
        cfg.sched = sched;
        cfg.reserve = 0;
        cfg.book_shares(vec![docker_build(4_000, 2)]).unwrap();
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        for conn in [ConnId(1), ConnId(2)] {
            let e = request(&mut s, &mut seq, conn, None, member("docker-build", 200));
            assert_eq!(granted_conns(&e), vec![conn], "{sched:?}");
        }
        for conn in [ConnId(3), ConnId(4)] {
            let e = request(&mut s, &mut seq, conn, None, member("docker-build", 200));
            assert!(granted_conns(&e).is_empty(), "{sched:?}: {e:?}");
        }
        let held = s
            .world
            .tasks
            .values()
            .find(|t| t.conn == ConnId(3))
            .unwrap();
        assert_eq!(
            held.last_blocked.as_ref().map(|b| b.0),
            Some(BlockReason::Share)
        );

        let e = request(
            &mut s,
            &mut seq,
            ConnId(5),
            None,
            want_frame(1, 1, PriorityClass::Gate, None),
        );
        assert_eq!(granted_conns(&e), vec![ConnId(5)], "{sched:?}");
        let e = request(&mut s, &mut seq, ConnId(6), None, member("unknown", 200));
        assert_eq!(granted_conns(&e), vec![ConnId(6)], "{sched:?}");

        let snap = crate::engine::effect::build_snapshot(
            &s.world,
            &crate::engine::schedule::SchedulePlan::default(),
        );
        let named: Vec<_> = (snap.running.iter())
            .filter_map(|v| v.share_name.as_deref())
            .collect();
        assert_eq!(named, ["docker-build"; 2], "{sched:?}");

        let share_name = |e: &[Effect]| {
            e.iter()
                .find_map(|ef| match ef {
                    Effect::Record { record } => match record.as_ref() {
                        EventRecord::Task(t) => Some(t.share_name.clone()),
                        _ => None,
                    },
                    _ => None,
                })
                .expect("a task event")
        };
        let e = finish(&mut s, &mut seq, ConnId(6));
        assert_eq!(share_name(&e), None, "{sched:?}");

        let e = finish(&mut s, &mut seq, ConnId(1));
        assert_eq!(granted_conns(&e), vec![ConnId(3)], "{sched:?}: {e:?}");
        assert_eq!(share_name(&e).as_deref(), Some("docker-build"), "{sched:?}");
        s.world.check_invariants().unwrap();
    }
}
