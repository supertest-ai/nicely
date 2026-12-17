//! Refusing work that can never run on this host.
use super::{CommitDelta, lowest_booking};
use crate::engine::types::QueueId;
use crate::engine::world::WorldState;
use crate::pool::PolicyBounds;

/// The reason `q` can never run on this host, or `None`. A task can never run when its lowest
/// booking exceeds the host's hard memory ceiling, because the kernel would OOM-kill it even
/// running alone. A lease can never run when its first token's memory exceeds the memory budget,
/// because a lease never runs alone.
pub(super) fn refusal(w: &WorldState, q: QueueId, policy: PolicyBounds) -> Option<String> {
    match q {
        QueueId::Task(tid) => {
            let ceiling = w.machine.mem_ceiling_mb.filter(|&c| c > 0)?;
            let need = lowest_booking(w, &w.tasks[&tid], policy).asked_host_mb;
            (need > ceiling).then(|| {
                format!("needs {need} MB at lowest width, exceeds this host's {ceiling} MB memory ceiling")
            })
        }
        QueueId::Lease(lid) => {
            let (need, budget) = (w.leases[&lid].mem_at(1), w.config.mem_budget_mb);
            (need > budget).then(|| {
                format!("needs {need} MB for its first token, exceeds this server's {budget} MB memory budget")
            })
        }
    }
}

/// Removes each refused task or lease from the world and queues its refusal for Layer 4.
pub(super) fn commit_refusals(
    w: &mut WorldState,
    refusals: &[(QueueId, String)],
    now: u64,
    cdelta: &mut CommitDelta,
) {
    for (q, message) in refusals {
        let refused = match *q {
            QueueId::Task(tid) => w.tasks.remove(&tid).map(|mut t| {
                let reason = t.last_blocked.as_ref().map(|b| b.0);
                t.wait.charge(reason, now);
                (t.conn, Some(t))
            }),
            QueueId::Lease(lid) => w.leases.remove(&lid).map(|l| (l.conn, None)),
        };
        let Some((conn, t)) = refused else { continue };
        for other in w.tasks.values_mut() {
            if other.past_head == Some(*q) {
                other.past_head = None;
            }
        }
        cdelta.refused.push((conn, message.clone(), t));
    }
}
