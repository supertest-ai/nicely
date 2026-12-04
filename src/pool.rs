//! CPU + memory grants for `nicely --cpus A..B --mem-per-worker M [--mem F] -- cmd`.
//! Shared by the server (the machine's pool) and the wrapper (a parent grant subdivided for nested
//! wrappers), so nesting follows the same rules as the top level.

/// What a task asks for. Memory in MB.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Want {
    pub cpu_min: usize,
    pub cpu_max: usize,
    pub mem_per_worker: usize,
    pub mem_fixed: usize,
}

/// What it gets: `cpus` = workers (a worker per CPU); `mem` = fixed + workers * per-worker.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Grant {
    pub cpus: usize,
    pub mem: usize,
}

/// What a width choice depends on, all of it in the task's record (`decide`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Context {
    pub want: Want,
    /// The widest it may run at (its range, history, the machine and pool; see the record's `cap`).
    pub cap: usize,
    /// The CPUs and MB the width was chosen within (None: memory not metered).
    pub room_cpus: usize,
    pub room_mem: Option<usize>,
    /// The memory budget (None: no limit, as for a nested task).
    pub budget: Option<usize>,
    /// The most workers whose memory a width below its minimum keeps: the machine's CPUs, plus the
    /// reserve for an interactive minimum FIFO clamps (None: no limit). The record's `mem_floor_cpus`.
    pub nominal: Option<usize>,
}

/// Memory at width `w`: for `w` workers, but never less than for its declared minimum (up to the
/// machine), clamped to the budget. A command that ignores {cpus} still runs its minimum's workers.
pub fn mem_at(want: &Want, w: usize, nominal: Option<usize>, budget: Option<usize>) -> usize {
    let floor = want.cpu_min.min(nominal.unwrap_or(usize::MAX));
    (want.mem_fixed + w.max(floor) * want.mem_per_worker).min(budget.unwrap_or(usize::MAX))
}

/// The width granted from a context: the widest from its minimum (no wider than its cap) up to
/// its cap and the room's CPUs whose memory fits the room. Only the minimum may have its memory
/// clamped to the budget: a wider width whose workers' memory the budget can't fund is no grant.
pub fn decide(c: &Context) -> Option<usize> {
    let lo = c.want.cpu_min.min(c.cap);
    (lo..=c.cap.min(c.room_cpus)).rev().find(|&w| {
        let mem = mem_at(&c.want, w, c.nominal, c.budget);
        c.room_mem.is_none_or(|room| mem <= room)
            && (w == lo || c.want.mem_fixed + w * c.want.mem_per_worker <= mem)
    })
}

/// The grant `w` can have now from `free_cpu` / `free_mem`, sharing free CPUs evenly with the
/// `behind` requests still waiting after it; None while its minimum doesn't fit.
pub fn fit(w: &Want, free_cpu: usize, free_mem: usize, behind: usize) -> Option<Grant> {
    if free_cpu < w.cpu_min {
        return None;
    }
    let mut cpus = (free_cpu / (behind + 1)).max(w.cpu_min).min(w.cpu_max);
    if w.mem_per_worker > 0 || w.mem_fixed > 0 {
        let room = free_mem.checked_sub(w.mem_fixed)?;
        if let Some(workers) = room.checked_div(w.mem_per_worker) {
            cpus = cpus.min(workers); // a CPU without a worker's memory is idle
        }
        if cpus < w.cpu_min {
            return None;
        }
    }
    Some(Grant {
        cpus,
        mem: w.mem_fixed + cpus * w.mem_per_worker,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn want(cpu_min: usize, cpu_max: usize, mem_per_worker: usize, mem_fixed: usize) -> Want {
        Want {
            cpu_min,
            cpu_max,
            mem_per_worker,
            mem_fixed,
        }
    }

    #[test]
    fn range_takes_what_is_free_up_to_its_max() {
        assert_eq!(
            fit(&want(2, 8, 0, 0), 24, 0, 0),
            Some(Grant { cpus: 8, mem: 0 })
        );
        assert_eq!(
            fit(&want(2, 8, 0, 0), 5, 0, 0),
            Some(Grant { cpus: 5, mem: 0 })
        );
        assert_eq!(fit(&want(2, 8, 0, 0), 1, 0, 0), None); // below its minimum: wait
    }

    #[test]
    fn simultaneous_arrivals_share_the_free_cpus() {
        // 12 free, this one and 3 more waiting: a quarter each (3), not 8 for the first.
        assert_eq!(fit(&want(2, 8, 0, 0), 12, 0, 3).unwrap().cpus, 3);
        // The share never drops below the minimum.
        assert_eq!(fit(&want(2, 8, 0, 0), 12, 0, 11).unwrap().cpus, 2);
    }

    #[test]
    fn memory_bounds_the_workers() {
        // 8 CPUs free but memory for only 3 workers of 300 MB (after 100 fixed): 3 workers, 3 CPUs.
        assert_eq!(
            fit(&want(1, 8, 300, 100), 8, 1000, 0),
            Some(Grant { cpus: 3, mem: 1000 })
        );
        // Not even the minimum's memory: wait.
        assert_eq!(fit(&want(2, 8, 300, 100), 8, 600, 0), None);
    }

    #[test]
    fn fixed_task_needs_its_cpu_and_memory() {
        assert_eq!(
            fit(&want(1, 1, 0, 500), 4, 2000, 0),
            Some(Grant { cpus: 1, mem: 500 })
        );
        assert_eq!(fit(&want(1, 1, 0, 500), 4, 400, 0), None);
        assert_eq!(fit(&want(1, 1, 0, 500), 0, 2000, 0), None);
    }
}
