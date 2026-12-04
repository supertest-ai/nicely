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
use crate::engine::session::{DomainFact, SessionState};
use crate::engine::types::{EngineConfig, ServerStartHeader};
use crate::engine::wire::WirePacket;
use crate::engine::world::{ServerLifecycle, WorldDelta, WorldState};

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
#[cfg(test)]
pub fn step(state: &mut EngineState, pkt: &WirePacket) -> Vec<Effect> {
    step_batch(state, std::slice::from_ref(pkt))
}

/// Steps a batch of `WirePacket`s sharing one `batch_id`:
/// all packets fold passively through Observation (Layers 0–2), then Action (Layer 3),
/// Commit (Layer 3b), and Outputs (Layer 4) run once.
pub fn step_batch(state: &mut EngineState, batch: &[WirePacket]) -> Vec<Effect> {
    if batch.is_empty() || state.world.lifecycle == ServerLifecycle::Exited {
        return Vec::new();
    }
    let span = tracing::info_span!(
        "engine.step",
        batch_id = %batch[0].batch_id,
        packets = %batch.len(),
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
            if matches!(fact, DomainFact::Signal) {
                state.world.apply_fact(fact, &mut delta);
                span.record("effects", tracing::field::display(0));
                return Vec::new();
            }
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
        span.record("effects", tracing::field::display(cleanup.len()));
        return cleanup;
    }

    // Action (Layer 3): pure ephemeral projection from immutable `&WorldState`.
    let plan = schedule::project_schedule(&state.world, &delta);

    // Commit (Layer 3b): synchronously commit pending claims, OpIds, past_head, grant context.
    let commit = schedule::commit_plan(&mut state.world, &plan);

    // Outputs (Layer 4): project canonical `Vec<Effect>`.
    let effects =
        effect::project_effects(&mut state.world, &state.sessions, &delta, &plan, &commit);
    span.record("effects", tracing::field::display(effects.len()));
    effects
}

/// Deterministic replay: rebuilds `EngineState` from `header`, groups consecutive packets by
/// `batch_id`, and returns the canonical `Vec<Effect>` emitted for each batch.
#[cfg(test)]
pub fn replay(
    header: &ServerStartHeader,
    packets: &[WirePacket],
) -> (EngineState, Vec<Vec<Effect>>) {
    replay_from_state(EngineState::from_header(header), packets)
}

pub fn replay_from_state(
    mut state: EngineState,
    packets: &[WirePacket],
) -> (EngineState, Vec<Vec<Effect>>) {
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
mod tests;
