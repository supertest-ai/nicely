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

#[cfg(test)]
pub fn step(state: &mut EngineState, pkt: &WirePacket) -> Vec<Effect> {
    step_batch(state, std::slice::from_ref(pkt))
}

pub fn step_batch(state: &mut EngineState, batch: &[WirePacket]) -> Vec<Effect> {
    if batch.is_empty() || state.world.lifecycle == ServerLifecycle::Exited {
        return Vec::new();
    }
    let mut delta = WorldDelta::default();
    let version = state.world.config.version.clone();
    let protocol = state.world.config.protocol;
    let pid = state.world.config.pid;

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

    if !had_live_fact {
        let mut cleanup = Vec::new();
        for &(op, lease) in &delta.immediate_remove_fifos {
            cleanup.push(Effect::RemoveFifo { op, lease });
        }
        return cleanup;
    }

    let plan = schedule::project_schedule(&state.world, &delta);

    let commit = schedule::commit_plan(&mut state.world, &plan);

    effect::project_effects(&mut state.world, &state.sessions, &delta, &plan, &commit)
}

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
