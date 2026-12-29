use super::*;

fn idle(w: &WorldState, sessions: &SessionState) -> bool {
    w.is_idle() && sessions.non_exempt_count() == 0
}

fn leave(w: &mut WorldState, requester: Option<ConnId>, effects: &mut Vec<Effect>) {
    let op = w.alloc_op();
    w.leave_in_flight = Some(op);
    w.pending_ops.insert(op, PendingOp::Leave { requester });
    effects.push(Effect::Leave {
        op,
        requester,
        missing_socket_only: false,
    });
}

pub(super) fn leave_effects(
    w: &mut WorldState,
    sessions: &SessionState,
    delta: &WorldDelta,
    effects: &mut Vec<Effect>,
) {
    for &(conn, retire_when_idle) in &delta.leave_requests {
        let frame = if retire_when_idle {
            w.retire_requested_ms.get_or_insert(w.now_wall_ms);
            ServerFrame::Retiring
        } else if w.config.supervised {
            ServerFrame::Supervised
        } else if idle(w, sessions) && w.leave_in_flight.is_none() {
            leave(w, Some(conn), effects);
            continue;
        } else {
            ServerFrame::Busy
        };
        effects.push(Effect::Send { conn, frame });
    }

    if w.retire_requested_ms.is_some()
        && w.lifecycle == ServerLifecycle::Running
        && idle(w, sessions)
        && w.leave_in_flight.is_none()
        && !delta.leave_busy
    {
        leave(w, None, effects);
    }

    if w.lifecycle == ServerLifecycle::Draining && idle(w, sessions) && w.pending_ops.is_empty() {
        w.lifecycle = ServerLifecycle::Exited;
    }
}
