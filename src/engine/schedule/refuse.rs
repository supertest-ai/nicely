//! Refusing work that can never run on this host.
use super::{CommitDelta, lowest_booking};
use crate::engine::types::QueueId;
use crate::engine::world::WorldState;
use crate::pool::PolicyBounds;

/// Returns the reason `q` can never run on this host, or `None`. A task can never run when its
/// lowest booking exceeds the host's hard memory ceiling. The kernel would OOM-kill that task even
/// running alone. With `--refuse-oversize-vm`, a task whose lowest container booking exceeds the
/// Docker VM budget is refused too, instead of waiting to run alone. A lease can never run when
/// its first token's memory exceeds the memory budget. A lease never runs alone.
pub(super) fn refusal(w: &WorldState, q: QueueId, policy: PolicyBounds) -> Option<String> {
    match q {
        QueueId::Task(tid) => {
            let ceiling = w.machine.mem_ceiling_mb.filter(|&c| c > 0);
            let vm = w
                .container_budget_mb()
                .filter(|_| w.config.refuse_oversize_vm);
            if ceiling.is_none() && vm.is_none() {
                return None;
            }
            let booking = lowest_booking(w, &w.tasks[&tid], policy);
            let container = booking.asked_cmem_vm_mb;
            if let Some(budget) = vm
                && container > budget
            {
                return Some(format!(
                    "needs {container} MB at lowest width, exceeds the Docker VM budget of {budget} MB"
                ));
            }
            let ceiling = ceiling?;
            let need = booking.asked_host_mb;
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

/// `queue` without the entries this host refuses. Each refused entry goes to `refusals` with the
/// reason.
pub(super) fn admissible(
    w: &WorldState,
    queue: Vec<QueueId>,
    policy: PolicyBounds,
    refusals: &mut Vec<(QueueId, String)>,
) -> Vec<QueueId> {
    let keep_or_refuse = |&q: &QueueId| match refusal(w, q, policy) {
        Some(why) => {
            refusals.push((q, why));
            false
        }
        None => true,
    };
    queue.into_iter().filter(keep_or_refuse).collect()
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
