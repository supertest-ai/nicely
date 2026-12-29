use std::collections::BTreeMap;

use crate::engine::types::{BlockReason, QueueId, TaskId};
use crate::engine::world::WorldState;

pub(super) fn hold(
    w: &WorldState,
    queue: Vec<QueueId>,
    held: &mut BTreeMap<TaskId, (BlockReason, String)>,
) -> Vec<QueueId> {
    let mut free: BTreeMap<&str, (usize, usize)> = (w.config.shares.iter())
        .map(|s| (s.name.as_str(), (s.max_running, s.max_running)))
        .collect();
    let share = |tid: &TaskId| w.tasks[tid].want.share.as_deref();
    for (tid, _) in w.tasks.iter().filter(|(_, t)| t.grant.is_some()) {
        if let Some((left, _)) = share(tid).and_then(|name| free.get_mut(name)) {
            *left = left.saturating_sub(1);
        }
    }
    queue
        .into_iter()
        .filter(|q| {
            let QueueId::Task(tid) = q else { return true };
            let Some((left, max)) = share(tid).and_then(|name| free.get_mut(name)) else {
                return true;
            };
            if *left > 0 {
                *left -= 1;
                return true;
            }
            let why = format!("all {max} {} slots in use", share(tid).unwrap_or_default());
            held.insert(*tid, (BlockReason::Share, why));
            false
        })
        .collect()
}
