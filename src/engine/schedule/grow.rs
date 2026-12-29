use super::*;

pub(super) fn lease_room(l: &LeaseState, mc: i64, mem: usize) -> usize {
    ((mc.max(0) / 1000) as usize).min(l.tokens_fitting_mem(0, mem))
}

impl Guard {
    pub(super) fn debit(&mut self, mc: u64, mem: usize) {
        self.spare_mc = self.spare_mc.saturating_sub(mc);
        self.unused_mc = self.unused_mc.saturating_sub(mc);
        self.spare_mem = self.spare_mem.saturating_sub(mem);
        self.unused_mem = self.unused_mem.saturating_sub(mem);
    }
}

pub(super) fn unused(guards: &[Guard]) -> (u64, usize) {
    let mc = guards.iter().map(|gd| gd.unused_mc).min().unwrap_or(0);
    (mc, guards.iter().map(|gd| gd.unused_mem).min().unwrap_or(0))
}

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
