//! Layered pure-step server engine (ADR 0001).
//!
//! Layers:
//! - L0 (`wire`): strongly typed `WirePacket`s parsed once at the OS/socket boundary.
//! - L1 (`session`): connection role binding and typed `DomainFact` projection.
//! - L2 (`world`): passive carried world facts (`WorldState`), ownership tree, `PendingOps`, `Ctl`.
//! - L3 (`schedule`): pure ephemeral `SchedulePlan` projection + atomic commit.
//! - L4 (`effect`): typed `Effect`s, `EventRecord` structs, and `Snapshot` projection.
//!
//! No IO, OS calls, or clocks are permitted anywhere in `src/engine/` (enforced by unit test).
#![allow(dead_code)] // Removed once runtime::serve replaces the legacy server loop.

pub mod effect;
#[cfg(test)]
mod proptests;
pub mod schedule;
pub mod session;
pub mod types;
pub mod wire;
pub mod world;

use serde::{Deserialize, Serialize};

use crate::engine::effect::Effect;
use crate::engine::session::SessionState;
use crate::engine::types::{EngineConfig, ServerStartHeader};
use crate::engine::wire::WirePacket;
use crate::engine::world::{WorldDelta, WorldState};

/// Complete deterministic engine state (Layer 1 session table + Layer 2 world facts).
/// Derived scheduling state (Layer 3 `SchedulePlan`) is NEVER carried here.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EngineState {
    pub sessions: SessionState,
    pub world: WorldState,
}

impl EngineState {
    pub fn new(config: EngineConfig, start_wall_ms: u64) -> Self {
        Self {
            sessions: SessionState::new(),
            world: WorldState::new(config, start_wall_ms),
        }
    }

    pub fn from_header(header: &ServerStartHeader) -> Self {
        Self::new(header.config.clone(), header.start_wall_ms)
    }
}

/// Steps one single `WirePacket` through Layers 0 -> 1 -> 2 -> 3 -> 3b -> 4.
pub fn step(state: &mut EngineState, pkt: &WirePacket) -> Vec<Effect> {
    step_batch(state, std::slice::from_ref(pkt))
}

/// Steps a batch of `WirePacket`s sharing one `batch_id`:
/// all packets fold passively through Observation (Layers 0–2), then Action (Layer 3),
/// Commit (Layer 3b), and Outputs (Layer 4) run once.
pub fn step_batch(state: &mut EngineState, batch: &[WirePacket]) -> Vec<Effect> {
    if batch.is_empty() {
        return Vec::new();
    }
    let span = tracing::info_span!(
        "engine.step",
        batch_id = batch[0].batch_id,
        packets = batch.len(),
        effects = tracing::field::Empty,
    );
    let _enter = span.enter();

    let mut delta = WorldDelta::default();
    let version = state.world.config.version.clone();
    let protocol = state.world.config.protocol;
    let pid = state.world.config.pid;

    // Observation (Layers 0 -> 1 -> 2): passive fold, never emits control decisions.
    let mut had_live_fact = false;
    for pkt in batch {
        state.world.now_mono_ms = state.world.now_mono_ms.max(pkt.mono_ms);
        state.world.now_wall_ms = pkt.wall_ms;
        let dropped_before = state.world.dropped_results;
        let rejected_before = state.sessions.rejected_frames;
        let facts = session::project_wire(&mut state.sessions, pkt, &version, protocol, pid);
        if facts.is_empty() && state.sessions.rejected_frames > rejected_before {
            continue;
        }
        let mut applied_any = false;
        for fact in facts {
            let d0 = state.world.dropped_results;
            state.world.apply_fact(fact, &mut delta);
            if state.world.dropped_results == d0 {
                applied_any = true;
            }
        }
        if applied_any
            || (state.world.dropped_results == dropped_before
                && matches!(
                    pkt.kind,
                    wire::WireKind::ConnOpened { .. } | wire::WireKind::ConnClosed { .. }
                ))
        {
            had_live_fact = true;
        }
    }

    // If every packet in the batch targeted a dead/unknown entity or OpId, emit only mandatory
    // orphan FIFO cleanups (if any) and do not mutate scheduling state or emit unrelated effects.
    if !had_live_fact {
        let mut cleanup = Vec::new();
        for (op, lease, path) in &delta.immediate_remove_fifos {
            cleanup.push(Effect::RemoveFifo {
                op: *op,
                lease: *lease,
                path: path.clone(),
            });
        }
        span.record("effects", cleanup.len());
        return cleanup;
    }

    // Action (Layer 3): pure ephemeral projection from immutable `&WorldState`.
    let plan = schedule::project_schedule(&state.world, &delta);

    // Commit (Layer 3b): synchronously commit pending claims, OpIds, past_head, grant context.
    let commit = schedule::commit_plan(&mut state.world, &plan);

    // Outputs (Layer 4): project canonical `Vec<Effect>`.
    let effects =
        effect::project_effects(&mut state.world, &state.sessions, &delta, &plan, &commit);
    span.record("effects", effects.len());
    effects
}

/// Deterministic replay: rebuilds `EngineState` from `header`, groups consecutive packets by
/// `batch_id`, and returns the canonical `Vec<Effect>` emitted for each batch.
pub fn replay(
    header: &ServerStartHeader,
    packets: &[WirePacket],
) -> (EngineState, Vec<Vec<Effect>>) {
    let mut state = EngineState::from_header(header);
    let mut outputs = Vec::new();
    let mut i = 0;
    while i < packets.len() {
        let bid = packets[i].batch_id;
        let mut j = i + 1;
        while j < packets.len() && packets[j].batch_id == bid {
            j += 1;
        }
        outputs.push(step_batch(&mut state, &packets[i..j]));
        i = j;
    }
    (state, outputs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::effect::EventRecord;
    use crate::engine::types::{
        ConnId, LeaseId, OwnerId, PriorityClass, ProcKey, SchedMode, TRACE_SCHEMA_VERSION, TaskId,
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

    fn want_frame(
        min: usize,
        max: usize,
        class: PriorityClass,
        peak_mc: Option<u64>,
    ) -> ClientFrame {
        ClientFrame::Want(Box::new(WantFrame {
            want: Want {
                cpu_min: min,
                cpu_max: max,
                mem_per_worker: 0,
                mem_fixed: 0,
            },
            class,
            est_ms: 10_000,
            group: "g".into(),
            task: "t".into(),
            run: "r".into(),
            thread: None,
            pid: None,
            enforce: None,
            hist_mb: None,
            hist_cores: None,
            hist_cap: None,
            hist_peak_mc: peak_mc,
            model: vec![],
            wait_updates: false,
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
        })
    }

    /// Drives MakeFifo / PutTokens / RemoveFifo effects synchronously in unit tests.
    fn drive_fifo_effects(
        state: &mut EngineState,
        seq: &mut u64,
        effects: Vec<Effect>,
    ) -> Vec<Effect> {
        let mut all = effects.clone();
        let mut queue = effects;
        while !queue.is_empty() {
            let mut next = Vec::new();
            for eff in queue {
                match eff {
                    Effect::MakeFifo { op, lease, .. } => {
                        *seq += 1;
                        let p = make_pkt(
                            *seq,
                            *seq * 10,
                            WireKind::FifoMade {
                                op,
                                lease,
                                path: format!("/tmp/l{}.fifo", lease.0),
                            },
                        );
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

    #[test]
    fn engine_module_has_no_io_os_or_clock_imports() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/engine");
        let forbidden = [
            "std::io",
            "std::fs",
            "std::net",
            "std::process",
            "std::thread",
            "std::env",
            "libc::",
            "Instant::now",
            "SystemTime::now",
            "std::time::Instant",
            "std::time::SystemTime",
        ];
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            if path.file_name().and_then(|n| n.to_str()) == Some("proptests.rs") {
                continue;
            }
            let body = std::fs::read_to_string(&path).unwrap();
            let prod = body.split("#[cfg(test)]").next().unwrap_or(&body);
            for pat in forbidden {
                assert!(
                    !prod.contains(pat),
                    "forbidden impurity `{pat}` found in {}",
                    path.display()
                );
            }
        }
    }

    #[test]
    fn nested_one_token_chain_never_deadlocks_and_conserves_charge() {
        // 39-U1: 1-token pool, P(1) -> C(1) -> G(1), then intermediate C closes (splicing G into P).
        let mut cfg = EngineConfig::new(1, 8_000);
        cfg.sched = SchedMode::Easy;
        cfg.reserve = 0;
        let mut s = EngineState::new(cfg, 1_700_000_000_000);
        let mut seq = 0u64;

        let p_key = ProcKey {
            pid: 1,
            start_time: 10,
        }; // PID 1 container root (39-U2!)
        let c_key = ProcKey {
            pid: 2,
            start_time: 20,
        };
        let g_key = ProcKey {
            pid: 3,
            start_time: 30,
        };

        // P arrives & gets 1 token.
        seq += 1;
        let _ = step(
            &mut s,
            &make_pkt(
                seq,
                10,
                WireKind::ConnOpened {
                    conn: ConnId(1),
                    peer: Some(p_key),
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

        // C arrives inside P (on 1-token pool with 0 free!) -> borrows P's implicit slot immediately.
        seq += 1;
        let _ = step(
            &mut s,
            &make_pkt(
                seq,
                30,
                WireKind::ConnOpened {
                    conn: ConnId(2),
                    peer: Some(c_key),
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
        assert_eq!(s.world.total_root_charge_mc(), 1_000); // 0 extra charge!
        assert_eq!(
            s.world.leases[&LeaseId(1)].implicit,
            ImplicitSlot::LentTo(LeaseId(2))
        );

        // G arrives inside C -> borrows C's implicit slot immediately!
        seq += 1;
        let _ = step(
            &mut s,
            &make_pkt(
                seq,
                50,
                WireKind::ConnOpened {
                    conn: ConnId(3),
                    peer: Some(g_key),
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

        // Intermediate C closes cleanly -> G splices into P.implicit (P.implicit is NOT freed!).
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

        // G finishes -> P.implicit returns to SelfHeld (and NO PutTokens into P's 1-token FIFO!).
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
        // 39-U3: Pool 3, 1-token parent P, 2-CPU gate arrives, P spawns two -n1 children.
        // Child 1 borrows P's 1 token; free stays 2 so the 2-CPU gate starts immediately!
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

        // Child 1 & Child 2 arrive under 1-token P.
        seq += 1;
        step(
            &mut s,
            &make_pkt(
                seq,
                30,
                WireKind::ConnOpened {
                    conn: ConnId(2),
                    peer: Some(c1_key),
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
        // Child 2 waits in P's owner-local queue; global pool still has 2000 mc free!
        assert_eq!(s.world.free_mc(), 2_000);

        // 2-CPU gate task arrives and starts IMMEDIATELY!
        seq += 1;
        step(
            &mut s,
            &make_pkt(
                seq,
                70,
                WireKind::ConnOpened {
                    conn: ConnId(4),
                    peer: None,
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
    fn orphan_promotion_from_fractional_task_backs_charge_at_lend_time_and_never_inflates_on_exit()
    {
        // ADR §3 P1 #4: 50 mc learned-peak task of width 2 lends 2 slots to a legacy child.
        // Charge upgrades at lend time; when parent exits, promotion preserves or reduces charge!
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

        // Legacy child borrows 2 slots from task -> task charge upgrades to 2000 mc at lend time.
        seq += 1;
        step(
            &mut s,
            &make_pkt(
                seq,
                30,
                WireKind::ConnOpened {
                    conn: ConnId(2),
                    peer: Some(l_key),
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

        // Parent task exits while legacy child survives -> promoted child carries 2000 mc; delta <= 0!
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
        // ADR §3 P1 #2 (round 8): Root P has PendingPut(target: G, BorrowedFrom(P), 2), closes
        // and promotes G, then partial TokensPut(1) arrives -> G keeps 1, pool gets 1 back!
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

        // Admit child G under P (1 implicit + 2 pending transfer).
        seq += 1;
        step(
            &mut s,
            &make_pkt(
                seq,
                30,
                WireKind::ConnOpened {
                    conn: ConnId(2),
                    peer: Some(g_key),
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
        // Complete MakeFifo for G so G is Active, and simulate a 2-byte PendingPut(BorrowedFrom(P)).
        let _ = drive_fifo_effects(&mut s, &mut seq, e);
        let put_op = s.world.alloc_op();
        s.world.pending_ops.insert(
            put_op,
            PendingOp::PutTokens {
                fifo_lease: LeaseId(2),
                target: LeaseId(2),
                source: TokenSource::BorrowedFrom(OwnerId::Lease(LeaseId(1))),
                requested: 2,
                is_initial_setup: false,
            },
        );
        // Root P closes -> promotes G to root (3000 mc) and rebases put_op to PoolRoot(G).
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

        // Partial TokensPut(1) arrives -> G gets 1 issued_explicit (2000 mc root charge), 1 returns to pool!
        seq += 1;
        // Fill remaining 1 CPU of the 4-CPU pool and queue a 1-CPU task so the unwritten byte
        // released by TokensPut(1) goes straight to the queued task instead of re-growing G.
        seq += 1;
        step(
            &mut s,
            &make_pkt(
                seq,
                55,
                WireKind::ConnOpened {
                    conn: ConnId(3),
                    peer: None,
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

        // Partial TokensPut(1) arrives -> G gets 1 issued_explicit (2000 mc), 1 returns to pool
        // and immediately grants queued task 4!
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
    fn eof_after_fifo_made_before_grant_suppresses_grant_and_holds_through_put_failed_and_remove() {
        // ADR §3 Rule 3: multi-token lease gets FifoMade, initial PutTokens is in flight, client
        // hits EOF -> GRANT suppressed, OpFailed(n=0) + FifoRemoved releases commitment cleanly.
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
                    path: "/tmp/l1".into(),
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

        // Client closes before PutTokens finishes -> RemoveFifo emitted, charge held!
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

        // Initial PutTokens fails (n = 0) -> still held until FifoRemoved!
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

        // FifoRemoved settles -> commitment released cleanly!
        step(
            &mut s,
            &make_pkt(
                6,
                60,
                WireKind::FifoRemoved {
                    op: rm_op,
                    lease: LeaseId(1),
                },
            ),
        );
        assert!(s.world.leases.is_empty());
        assert_eq!(s.world.total_root_charge_mc(), 0);
    }

    #[test]
    fn nested_record_serializes_as_kind_task_with_explicit_nulls_and_replay_matches_byte_for_byte()
    {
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

        let packets = vec![
            make_pkt(
                1,
                10,
                WireKind::ConnOpened {
                    conn: ConnId(1),
                    peer: None,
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

        // Check nested record JSON has server-owned `kind: "task"`, `t`, and explicit `null` for missing #45 fields.
        let nested_json = out1[1]
            .iter()
            .find_map(|ef| match ef {
                Effect::Record { record }
                    if matches!(record.as_ref(), EventRecord::NestedTask(_)) =>
                {
                    Some(serde_json::to_value(record).unwrap())
                }
                _ => None,
            })
            .unwrap();
        assert_eq!(nested_json["kind"], "task");
        assert_eq!(nested_json["t"], 1_700_000_000_020u64);
        assert_eq!(nested_json["parent"], "outer");
        assert!(nested_json.as_object().unwrap().contains_key("cap_reason"));
        assert!(nested_json["cap_reason"].is_null());
    }
}
