//! Settle the result of an attempt to leave.
use super::*;

impl WorldState {
    pub(super) fn apply_leave_result(
        &mut self,
        op: OpId,
        outcome: LeaveOutcome,
        delta: &mut WorldDelta,
    ) {
        if self.pending_ops.remove(&op).is_none() {
            self.dropped_results += 1;
            return;
        }
        if self.leave_in_flight == Some(op) {
            self.leave_in_flight = None;
        }
        match outcome {
            LeaveOutcome::Left => {
                self.lifecycle = ServerLifecycle::Exited;
            }
            LeaveOutcome::Busy => {
                self.idle_since_mono_ms = None;
                delta.leave_busy = true;
            }
            LeaveOutcome::RestoreFailed { .. } => {
                self.lifecycle = ServerLifecycle::Draining;
            }
        }
    }
}
