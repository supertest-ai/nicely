//! Lease growth. This module sizes the tokens a root lease may start with or add, in CPUs and
//! memory.
use super::*;

/// Tokens lease `l` can start with in `mc` millicores and `mem` MB.
pub(super) fn lease_room(l: &LeaseState, mc: i64, mem: usize) -> usize {
    ((mc.max(0) / 1000) as usize).min(l.tokens_fitting_mem(0, mem))
}

impl Guard {
    /// Takes a backfilled lease's CPUs and memory from what this guard point leaves.
    /// This helper keeps `plan_easy_walk` under the size ratchet's cap. Inlining this helper puts
    /// `plan_easy_walk` 4 lines over that cap.
    pub(super) fn debit(&mut self, mc: u64, mem: usize) {
        self.spare_mc = self.spare_mc.saturating_sub(mc);
        self.unused_mc = self.unused_mc.saturating_sub(mc);
        self.spare_mem = self.spare_mem.saturating_sub(mem);
        self.unused_mem = self.unused_mem.saturating_sub(mem);
    }
}

/// Returns the CPUs and memory the head's reservation leaves unused at every guard point. Lease
/// growth may take that capacity. This helper keeps `plan_easy_walk` under the size ratchet's
/// cap. Inlining this helper puts `plan_easy_walk` 1 line over that cap.
pub(super) fn unused(guards: &[Guard]) -> (u64, usize) {
    let mc = guards.iter().map(|gd| gd.unused_mc).min().unwrap_or(0);
    (mc, guards.iter().map(|gd| gd.unused_mem).min().unwrap_or(0))
}

/// Grows already-running root leases after the queue walk. Growth stays within `cap`, the CPUs and
/// memory the head leaves. Growth also stays within the room left. Each lease grows first to its
/// fair target, and then beyond that target up to `want`. A lease grows only by tokens whose memory
/// fits too (`nicely run --mem-per-worker`).
pub(super) fn plan_grow(
    w: &WorldState,
    targets: &BTreeMap<LeaseId, usize>,
    room: SimRoom,
    cap: Option<(u64, usize)>,
    plan: &mut SchedulePlan,
) {
    let (cap_mc, cap_mem) = cap.unwrap_or((u64::MAX, usize::MAX));
    let mut grow_tokens = ((room.free_mc.max(0) as u64).min(cap_mc) / 1000) as usize;
    let mut grow_mem = room.free_mem.min(cap_mem);
    if grow_tokens == 0 {
        return;
    }
    let mut active_roots: Vec<(u8, u64, LeaseId)> = w
        .leases
        .values()
        .filter(|l| l.owner.is_none() && l.is_active())
        .map(|l| (l.class.rank(), l.seq, l.id))
        .collect();
    active_roots.sort_unstable();

    // Pass 1 brings active root leases up to their fair target. Pass 2 grows those leases beyond
    // their fair target, up to `want`.
    for beyond_share in [false, true] {
        if grow_tokens == 0 {
            break;
        }
        if beyond_share
            && active_roots
                .iter()
                .any(|&(_, _, lid)| w.subtree_tokens(lid) < targets.get(&lid).copied().unwrap_or(0))
        {
            break;
        }
        for &(_, _, lid) in &active_roots {
            let l = &w.leases[&lid];
            let cur = w.subtree_tokens(lid);
            let goal = if beyond_share {
                l.want
            } else {
                targets.get(&lid).copied().unwrap_or(l.want).min(l.want)
            };
            let add = goal
                .saturating_sub(cur)
                .min(grow_tokens)
                .min(l.tokens_fitting_mem(cur, grow_mem));
            if add > 0 {
                grow_mem -= l.mem_at(cur + add) - l.mem_at(cur);
                plan.puts.push(PlannedPut {
                    target: lid,
                    source: TokenSource::PoolRoot(lid),
                    n: add,
                });
                grow_tokens -= add;
            }
        }
    }
}
