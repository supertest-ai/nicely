use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Want {
    pub cpu_min: usize,
    pub cpu_max: usize,
    pub mem_per_worker: usize,
    pub mem_fixed: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_cap: Option<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub cpus: usize,
    pub mem: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ChargeRule {
    V0Whole,
    #[default]
    V1Peak,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyBounds {
    Fifo,
    EasyOrGroup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapReason {
    None,
    Declared,
    Pool,
    HistoryPeak,
    MemoryFunded,
}

impl CapReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Declared => "declared",
            Self::Pool => "pool",
            Self::HistoryPeak => "history_peak",
            Self::MemoryFunded => "memory_funded",
        }
    }
}

pub fn ceil50(mc: u64) -> u64 {
    mc.div_ceil(50) * 50
}

pub fn charge_mc(width: usize, hist_peak_mc: Option<u64>, rule: ChargeRule) -> u64 {
    let full = (width as u64).saturating_mul(1000);
    match rule {
        ChargeRule::V0Whole => full,
        ChargeRule::V1Peak => match hist_peak_mc {
            Some(peak) => full.min(ceil50(peak).max(50)),
            None => full,
        },
    }
}

pub(crate) fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct DecideInput {
    pub want: Want,
    pub policy: PolicyBounds,
    pub rule: ChargeRule,
    pub nominal: usize,
    pub pool: usize,
    pub credit: usize,
    pub free_mc: i64,
    pub free_mem_mb: usize,
    pub mem_budget_mb: usize,
    pub behind: usize,
    pub hist_cap: Option<f64>,
    pub hist_peak_mc: Option<u64>,
    pub guard_cpu_mc: Option<u64>,
    pub guard_mem_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub cmem_host_mb: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub cmem_host_per_worker_mb: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub cmem_vm_mb: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub cmem_vm_per_worker_mb: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_budget_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub reserved_cmem_mb: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guard_cmem_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub run_alone: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecideOutput {
    pub grant: Grant,
    pub cmem_host_mb: usize,
    #[serde(default)]
    pub cmem_vm_mb: usize,
    pub charge_mc: u64,
    pub cap: usize,
    pub cap_reason: CapReason,
    pub share: Option<usize>,
    pub room_cpus: usize,
    pub room_mc: u64,
    pub mem_floor_cpus: usize,
    pub clamped: bool,
}

impl DecideOutput {
    pub fn host_mem_mb(&self) -> usize {
        self.grant.mem.saturating_add(self.cmem_host_mb)
    }
}

pub fn decide_mc(inp: &DecideInput) -> Option<DecideOutput> {
    let avail_mc_signed = inp.free_mc + (inp.credit as i64) * 1000;
    let avail_mc = avail_mc_signed.max(0) as u64;
    let effective_mc = inp.guard_cpu_mc.map_or(avail_mc, |g| avail_mc.min(g));
    let effective_mem = inp
        .guard_mem_mb
        .map_or(inp.free_mem_mb, |g| inp.free_mem_mb.min(g));
    let room_mc = effective_mc;
    let room_cpus = (effective_mc / 1000) as usize;

    match inp.policy {
        PolicyBounds::Fifo => decide_fifo(inp, effective_mc, effective_mem, room_cpus, room_mc),
        PolicyBounds::EasyOrGroup => {
            decide_easy_or_group(inp, effective_mc, effective_mem, room_cpus, room_mc)
        }
    }
}

fn mem_uncapped(w: &Want, cpus: usize) -> usize {
    w.mem_fixed
        .saturating_add(cpus.saturating_mul(w.mem_per_worker))
}

pub(crate) fn mem_for(w: &Want, cpus: usize) -> usize {
    let raw = mem_uncapped(w, cpus);
    w.mem_cap.map_or(raw, |cap| raw.min(cap))
}

pub(crate) fn mem_cap_bound(w: &Want, cpus: usize) -> bool {
    w.mem_cap.is_some_and(|cap| mem_uncapped(w, cpus) > cap)
}

pub fn mem_sizing_cpus(
    want: &Want,
    policy: PolicyBounds,
    nominal: usize,
    credit: usize,
    cpus: usize,
) -> usize {
    let cap = match policy {
        PolicyBounds::Fifo => nominal.saturating_add(credit),
        PolicyBounds::EasyOrGroup => nominal,
    };
    let floor = want.cpu_min.min(cap).max(1);
    cpus.max(floor)
}

pub fn mem_sizing_cpus_for(inp: &DecideInput, cpus: usize) -> usize {
    mem_sizing_cpus(&inp.want, inp.policy, inp.nominal, inp.credit, cpus)
}

pub fn cmem_for(inp: &DecideInput, cpus: usize) -> usize {
    inp.cmem_host_mb
        .saturating_add(cpus.saturating_mul(inp.cmem_host_per_worker_mb))
}

pub fn cmem_vm_for(inp: &DecideInput, cpus: usize) -> usize {
    if inp.container_budget_mb.is_some() {
        inp.cmem_vm_mb
            .saturating_add(cpus.saturating_mul(inp.cmem_vm_per_worker_mb))
    } else {
        0
    }
}

pub fn cmem_vm_at_mem_sizing_cpus(inp: &DecideInput, cpus: usize) -> usize {
    cmem_vm_for(inp, mem_sizing_cpus_for(inp, cpus))
}

fn host_mem_for(inp: &DecideInput, cpus: usize) -> usize {
    mem_for(&inp.want, cpus).saturating_add(cmem_for(inp, cpus))
}

fn split_host_mem(inp: &DecideInput, cpus: usize) -> (usize, usize) {
    let client = mem_for(&inp.want, cpus);
    let cmem = cmem_for(inp, cpus);
    let total = client.saturating_add(cmem).min(inp.mem_budget_mb);
    let grant_mem = client.min(total);
    let cmem_host = total.saturating_sub(grant_mem);
    (grant_mem, cmem_host)
}

fn max_workers_linear(fixed: usize, per_worker: usize, free_mem: usize) -> Option<usize> {
    if per_worker == 0 && fixed == 0 {
        return Some(usize::MAX);
    }
    let room = free_mem.checked_sub(fixed)?;
    match room.checked_div(per_worker) {
        Some(workers) => Some(workers),
        None => Some(usize::MAX),
    }
}

fn max_workers_for_mem(inp: &DecideInput, free_mem: usize) -> Option<usize> {
    let w = &inp.want;
    let uncapped = max_workers_linear(
        w.mem_fixed.saturating_add(inp.cmem_host_mb),
        w.mem_per_worker.saturating_add(inp.cmem_host_per_worker_mb),
        free_mem,
    );
    let capped = w.mem_cap.and_then(|cap| {
        max_workers_linear(
            cap.saturating_add(inp.cmem_host_mb),
            inp.cmem_host_per_worker_mb,
            free_mem,
        )
    });
    match (uncapped, capped) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    }
}

fn container_vm_fits(inp: &DecideInput, cmem_vm: usize) -> bool {
    let Some(budget) = inp.container_budget_mb else {
        return true;
    };
    if cmem_vm == 0 {
        return true;
    }
    if let Some(guard) = inp.guard_cmem_mb
        && cmem_vm > guard
    {
        return false;
    }
    inp.reserved_cmem_mb.saturating_add(cmem_vm) <= budget
}

fn max_workers_for_vm(inp: &DecideInput) -> Option<usize> {
    let Some(budget) = inp.container_budget_mb else {
        return Some(usize::MAX);
    };
    if inp.cmem_vm_mb == 0 && inp.cmem_vm_per_worker_mb == 0 {
        return Some(usize::MAX);
    }
    let free_vm = budget.saturating_sub(inp.reserved_cmem_mb);
    let eff_vm = inp.guard_cmem_mb.map_or(free_vm, |g| free_vm.min(g));
    let room = eff_vm.checked_sub(inp.cmem_vm_mb)?;
    match room.checked_div(inp.cmem_vm_per_worker_mb) {
        Some(workers) => Some(workers),
        None => Some(usize::MAX),
    }
}

pub fn fifo_clamped(inp: &DecideInput) -> Option<(Grant, usize, CapReason, usize)> {
    let w = &inp.want;
    let pool_plus_credit = inp.pool.saturating_add(inp.credit);
    let declared = mem_sizing_cpus(w, PolicyBounds::Fifo, inp.nominal, inp.credit, 1);
    let raw_host_mem = host_mem_for(inp, declared);
    let over_pool = w.cpu_min > pool_plus_credit;
    let over_mem = raw_host_mem > inp.mem_budget_mb;
    if !over_pool && !over_mem {
        return None;
    }
    let (grant_mem, cmem_host_mb) = split_host_mem(inp, declared);
    let grant = Grant {
        cpus: declared.min(pool_plus_credit).max(1),
        mem: grant_mem,
    };
    let reason = if over_pool {
        CapReason::Pool
    } else {
        CapReason::MemoryFunded
    };
    let mem_floor_cpus = inp.nominal.saturating_add(inp.credit);
    Some((grant, cmem_host_mb, reason, mem_floor_cpus))
}

fn decide_fifo(
    inp: &DecideInput,
    effective_mc: u64,
    effective_mem: usize,
    room_cpus: usize,
    room_mc: u64,
) -> Option<DecideOutput> {
    let w = &inp.want;
    let pool_plus_credit = inp.pool.saturating_add(inp.credit);
    let nominal_plus_credit = inp.nominal.saturating_add(inp.credit);
    let declared = w.cpu_min.min(nominal_plus_credit).max(1);

    if inp.run_alone {
        let cpus = declared.min(pool_plus_credit).max(1);
        let (grant_mem, cmem_host_mb) = split_host_mem(inp, declared);
        let cmem_vm_mb = cmem_vm_for(inp, declared);
        let need_mc = charge_mc(cpus, inp.hist_peak_mc, inp.rule);
        if effective_mc < need_mc {
            return None;
        }
        let reason = if w.cpu_min > pool_plus_credit {
            CapReason::Pool
        } else {
            CapReason::MemoryFunded
        };
        return Some(DecideOutput {
            grant: Grant {
                cpus,
                mem: grant_mem,
            },
            cmem_host_mb,
            cmem_vm_mb,
            charge_mc: need_mc,
            cap: cpus,
            cap_reason: reason,
            share: None,
            room_cpus,
            room_mc,
            mem_floor_cpus: nominal_plus_credit,
            clamped: true,
        });
    }

    if host_mem_for(inp, declared) > inp.mem_budget_mb {
        return None;
    }

    if let Some((clamped_grant, cmem_host_mb, reason, mem_floor_cpus)) = fifo_clamped(inp) {
        let mem_cpus = mem_sizing_cpus_for(inp, clamped_grant.cpus);
        let cmem_vm_mb = cmem_vm_for(inp, mem_cpus);
        let need_mc = charge_mc(clamped_grant.cpus, inp.hist_peak_mc, inp.rule);
        let host_mem = clamped_grant.mem.saturating_add(cmem_host_mb);
        if effective_mc < need_mc || effective_mem < host_mem || !container_vm_fits(inp, cmem_vm_mb)
        {
            return None;
        }
        return Some(DecideOutput {
            grant: clamped_grant,
            cmem_host_mb,
            cmem_vm_mb,
            charge_mc: need_mc,
            cap: clamped_grant.cpus,
            cap_reason: reason,
            share: None,
            room_cpus,
            room_mc,
            mem_floor_cpus,
            clamped: true,
        });
    }

    let cap = w.cpu_max.min(pool_plus_credit).max(w.cpu_min);
    let host_mem_workers = max_workers_for_mem(inp, effective_mem)?;
    let vm_workers = max_workers_for_vm(inp)?;
    let mem_workers = host_mem_workers.min(vm_workers);
    if mem_workers < w.cpu_min {
        return None;
    }

    let share_cpus = match inp.rule {
        ChargeRule::V0Whole => {
            if room_cpus < w.cpu_min {
                return None;
            }
            (room_cpus / (inp.behind + 1)).max(w.cpu_min)
        }
        ChargeRule::V1Peak => {
            let min_mc = charge_mc(w.cpu_min, inp.hist_peak_mc, inp.rule);
            if effective_mc < min_mc {
                return None;
            }
            let share_mc = (effective_mc / (inp.behind as u64 + 1)).max(min_mc);
            let max_by_share_mc = (w.cpu_min..=cap)
                .rev()
                .find(|&c| charge_mc(c, inp.hist_peak_mc, inp.rule) <= share_mc)?;
            if inp.hist_peak_mc.is_some() && inp.behind > 0 {
                let fair_workers = (pool_plus_credit / (inp.behind + 1)).max(w.cpu_min);
                max_by_share_mc.min(fair_workers)
            } else {
                max_by_share_mc
            }
        }
    };

    let mut cpus = share_cpus.min(cap).min(mem_workers);
    while cpus >= w.cpu_min && charge_mc(cpus, inp.hist_peak_mc, inp.rule) > effective_mc {
        if cpus == 0 {
            return None;
        }
        cpus -= 1;
    }
    if cpus < w.cpu_min {
        return None;
    }

    let grant = Grant {
        cpus,
        mem: mem_for(w, cpus),
    };
    let c_mc = charge_mc(cpus, inp.hist_peak_mc, inp.rule);
    let cap_reason = if mem_workers < cap && cpus == mem_workers {
        CapReason::MemoryFunded
    } else if pool_plus_credit < w.cpu_max && cap == pool_plus_credit && inp.pool < inp.nominal {
        CapReason::Pool
    } else if w.cpu_max < inp.nominal && cap == w.cpu_max {
        CapReason::Declared
    } else {
        CapReason::None
    };

    Some(DecideOutput {
        grant,
        cmem_host_mb: cmem_for(inp, cpus),
        cmem_vm_mb: cmem_vm_for(inp, cpus),
        charge_mc: c_mc,
        cap,
        cap_reason,
        share: Some(share_cpus),
        room_cpus,
        room_mc,
        mem_floor_cpus: nominal_plus_credit,
        clamped: false,
    })
}

pub fn easy_widths(inp: &DecideInput) -> (usize, usize, CapReason) {
    let w = &inp.want;
    let hist_w = inp
        .hist_cap
        .map_or(w.cpu_max, |c| (c.ceil() as usize).max(w.cpu_min));
    let hi = w.cpu_max.min(hist_w).min(inp.nominal).min(inp.pool).max(1);
    let lo = w.cpu_min.min(hi);

    let cap_reason = if hi < inp.nominal {
        if inp.hist_cap.is_some() && hist_w <= hi && hist_w < w.cpu_max && hist_w < inp.pool {
            CapReason::HistoryPeak
        } else if inp.pool <= hi && inp.pool < inp.nominal && inp.pool <= w.cpu_max {
            CapReason::Pool
        } else if w.cpu_max < inp.nominal && w.cpu_max <= hi {
            CapReason::Declared
        } else if inp.hist_cap.is_some() && hist_w <= hi && hist_w < inp.nominal {
            CapReason::HistoryPeak
        } else {
            CapReason::Pool
        }
    } else {
        CapReason::None
    };
    (lo, hi, cap_reason)
}

pub fn easy_grant_at(inp: &DecideInput, cpus: usize) -> (Grant, usize) {
    let mem_cpus = mem_sizing_cpus_for(inp, cpus);
    let (grant_mem, cmem_host_mb) = split_host_mem(inp, mem_cpus);
    (
        Grant {
            cpus,
            mem: grant_mem,
        },
        cmem_host_mb,
    )
}

fn decide_easy_or_group(
    inp: &DecideInput,
    effective_mc: u64,
    effective_mem: usize,
    room_cpus: usize,
    room_mc: u64,
) -> Option<DecideOutput> {
    let w = &inp.want;
    let (lo, hi, base_cap_reason) = easy_widths(inp);
    let lo_mem_cpus = mem_sizing_cpus_for(inp, lo);

    if inp.run_alone {
        let (grant, cmem_host_mb) = easy_grant_at(inp, lo);
        let cmem_vm_mb = cmem_vm_for(inp, lo_mem_cpus);
        let c_mc = charge_mc(lo, inp.hist_peak_mc, inp.rule);
        if c_mc > effective_mc {
            return None;
        }
        let cap_reason = if lo < w.cpu_min {
            base_cap_reason
        } else {
            CapReason::MemoryFunded
        };
        return Some(DecideOutput {
            grant,
            cmem_host_mb,
            cmem_vm_mb,
            charge_mc: c_mc,
            cap: lo,
            cap_reason,
            share: None,
            room_cpus,
            room_mc,
            mem_floor_cpus: inp.nominal,
            clamped: true,
        });
    }

    if host_mem_for(inp, lo_mem_cpus) > inp.mem_budget_mb {
        return None;
    }
    let mut picked = None;
    for cpus in (lo..=hi).rev() {
        let (g, cmem_host_mb) = easy_grant_at(inp, cpus);
        let mem_cpus = mem_sizing_cpus_for(inp, cpus);
        let cmem_vm_mb = cmem_vm_for(inp, mem_cpus);
        let granted_host_mem = g.mem.saturating_add(cmem_host_mb);
        let c_mc = charge_mc(cpus, inp.hist_peak_mc, inp.rule);
        if c_mc <= effective_mc
            && granted_host_mem <= effective_mem
            && (cpus == lo || host_mem_for(inp, cpus) <= granted_host_mem)
            && container_vm_fits(inp, cmem_vm_mb)
        {
            picked = Some((g, cmem_host_mb, cmem_vm_mb, c_mc));
            break;
        }
    }
    let (grant, cmem_host_mb, cmem_vm_mb, c_mc) = picked?;
    let mem_workers = max_workers_for_mem(inp, effective_mem)
        .unwrap_or(0)
        .min(max_workers_for_vm(inp).unwrap_or(0));
    let cap_reason = if grant.cpus < hi
        && mem_workers < hi
        && grant.cpus == mem_workers
        && charge_mc(hi, inp.hist_peak_mc, inp.rule) <= effective_mc
    {
        CapReason::MemoryFunded
    } else {
        base_cap_reason
    };

    Some(DecideOutput {
        grant,
        cmem_host_mb,
        cmem_vm_mb,
        charge_mc: c_mc,
        cap: hi,
        cap_reason,
        share: None,
        room_cpus,
        room_mc,
        mem_floor_cpus: inp.nominal,
        clamped: lo < w.cpu_min
            || host_mem_for(inp, mem_sizing_cpus_for(inp, grant.cpus)) > inp.mem_budget_mb,
    })
}

pub fn fit(w: &Want, free_cpu: usize, free_mem: usize, behind: usize) -> Option<Grant> {
    if free_cpu < w.cpu_min {
        return None;
    }
    let mut cpus = (free_cpu / (behind + 1)).max(w.cpu_min).min(w.cpu_max);
    if w.mem_per_worker > 0 || w.mem_fixed > 0 {
        let uncapped = max_workers_linear(w.mem_fixed, w.mem_per_worker, free_mem);
        let capped = w
            .mem_cap
            .and_then(|cap| max_workers_linear(cap, 0, free_mem));
        let workers = match (uncapped, capped) {
            (Some(a), Some(b)) => a.max(b),
            (Some(a), None) | (None, Some(a)) => a,
            (None, None) => return None,
        };
        cpus = cpus.min(workers);
        if cpus < w.cpu_min {
            return None;
        }
    }
    Some(Grant {
        cpus,
        mem: mem_for(w, cpus),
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
            mem_cap: None,
        }
    }

    fn base_input(w: Want, policy: PolicyBounds, rule: ChargeRule) -> DecideInput {
        DecideInput {
            want: w,
            policy,
            rule,
            nominal: 8,
            pool: 8,
            credit: 0,
            free_mc: 8_000,
            free_mem_mb: 16_000,
            mem_budget_mb: 16_000,
            behind: 0,
            hist_cap: None,
            hist_peak_mc: None,
            guard_cpu_mc: None,
            guard_mem_mb: None,
            cmem_host_mb: 0,
            cmem_host_per_worker_mb: 0,
            cmem_vm_mb: 0,
            cmem_vm_per_worker_mb: 0,
            container_budget_mb: None,
            reserved_cmem_mb: 0,
            guard_cmem_mb: None,
            run_alone: false,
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
        assert_eq!(fit(&want(2, 8, 0, 0), 1, 0, 0), None);
    }

    #[test]
    fn simultaneous_arrivals_share_the_free_cpus() {
        assert_eq!(fit(&want(2, 8, 0, 0), 12, 0, 3).unwrap().cpus, 3);
        assert_eq!(fit(&want(2, 8, 0, 0), 12, 0, 11).unwrap().cpus, 2);
    }

    #[test]
    fn memory_bounds_the_workers() {
        assert_eq!(
            fit(&want(1, 8, 300, 100), 8, 1000, 0),
            Some(Grant { cpus: 3, mem: 1000 })
        );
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

    #[test]
    fn fifo_clamp_matches_v0_5_0_nominal_reserve_and_memory_rules() {
        let mut inp = base_input(
            want(10, 12, 100, 0),
            PolicyBounds::Fifo,
            ChargeRule::V0Whole,
        );
        inp.nominal = 8;
        inp.pool = 4;
        inp.credit = 1;
        inp.free_mc = 4_000;
        let out = decide_mc(&inp).unwrap();
        assert_eq!(out.grant, Grant { cpus: 5, mem: 900 });
        assert_eq!(out.cap_reason, CapReason::Pool);
        assert!(out.clamped);
    }

    #[test]
    fn fifo_width_caps_at_pool_plus_credit_when_the_pool_shrinks() {
        let mut inp = base_input(want(1, 8, 0, 0), PolicyBounds::Fifo, ChargeRule::V1Peak);
        inp.pool = 4;
        let out = decide_mc(&inp).unwrap();
        assert_eq!(out.cap, 4);
        assert_eq!(out.grant.cpus, 4);
        assert_eq!(out.cap_reason, CapReason::Pool);
    }

    #[test]
    fn fifo_with_peak_history_leaves_workers_for_those_behind() {
        let mut inp = base_input(want(1, 8, 0, 0), PolicyBounds::Fifo, ChargeRule::V1Peak);
        inp.hist_peak_mc = Some(250);
        inp.behind = 3;
        assert_eq!(decide_mc(&inp).unwrap().grant.cpus, 2);
    }

    #[test]
    fn fifo_shares_free_capacity_with_behind_waiters_not_active_workers() {
        let mut inp = base_input(want(1, 8, 0, 0), PolicyBounds::Fifo, ChargeRule::V0Whole);
        inp.free_mc = 7_000;
        inp.behind = 0;
        let out = decide_mc(&inp).unwrap();
        assert_eq!(out.grant.cpus, 7);
        assert_eq!(out.charge_mc, 7_000);
        assert_eq!(out.share, Some(7));
    }

    #[test]
    fn easy_group_width_caps_at_pool_not_pool_plus_reserve() {
        let mut inp = base_input(
            want(8, 8, 0, 0),
            PolicyBounds::EasyOrGroup,
            ChargeRule::V0Whole,
        );
        inp.nominal = 8;
        inp.pool = 4;
        inp.credit = 2;
        inp.free_mc = 4_000;
        let out = decide_mc(&inp).unwrap();
        assert_eq!(out.grant.cpus, 4);
        assert_eq!(out.cap, 4);
        assert_eq!(out.cap_reason, CapReason::Pool);
    }

    #[test]
    fn cap_reason_is_none_when_declared_max_equals_nominal_even_with_interactive_reserve() {
        let mut inp = base_input(want(1, 8, 0, 0), PolicyBounds::Fifo, ChargeRule::V0Whole);
        inp.nominal = 8;
        inp.pool = 8;
        inp.credit = 1;
        inp.free_mc = 8_000;
        let out = decide_mc(&inp).unwrap();
        assert_eq!(out.grant.cpus, 8);
        assert_eq!(out.room_cpus, 9);
        assert_eq!(out.cap_reason, CapReason::None);
    }

    #[test]
    fn v1_peak_charges_raw_peak_rounded_up_to_50mc_with_50mc_floor_and_width_cap() {
        assert_eq!(charge_mc(1, Some(250), ChargeRule::V1Peak), 250);
        assert_eq!(charge_mc(1, Some(210), ChargeRule::V1Peak), 250);
        assert_eq!(charge_mc(1, Some(0), ChargeRule::V1Peak), 50);
        assert_eq!(charge_mc(1, Some(2_400), ChargeRule::V1Peak), 1_000);
        assert_eq!(charge_mc(4, None, ChargeRule::V1Peak), 4_000);
        assert_eq!(charge_mc(2, Some(250), ChargeRule::V0Whole), 2_000);
    }

    #[test]
    fn v1_peak_admits_wide_low_peak_task_into_fractional_millicore_room() {
        let mut inp = base_input(
            want(2, 4, 0, 0),
            PolicyBounds::EasyOrGroup,
            ChargeRule::V1Peak,
        );
        inp.free_mc = 450;
        inp.hist_peak_mc = Some(400);
        let out = decide_mc(&inp).unwrap();
        assert_eq!(out.grant.cpus, 4);
        assert_eq!(out.charge_mc, 400);

        inp.rule = ChargeRule::V0Whole;
        assert!(decide_mc(&inp).is_none());
    }

    #[test]
    fn fifo_ignores_history_cap_so_its_cap_reason_does_too() {
        let mut a = base_input(want(1, 8, 0, 0), PolicyBounds::Fifo, ChargeRule::V0Whole);
        a.hist_cap = None;
        let mut b = a;
        b.hist_cap = Some(2.0);
        assert_eq!(decide_mc(&a), decide_mc(&b));
    }

    #[test]
    fn easy_and_group_fund_each_extra_worker_and_keep_memory_when_narrowed() {
        let mut inp = base_input(
            want(2, 8, 1_000, 200),
            PolicyBounds::EasyOrGroup,
            ChargeRule::V0Whole,
        );
        inp.mem_budget_mb = 4_200;
        inp.free_mem_mb = 4_200;
        assert_eq!(
            decide_mc(&inp).unwrap().grant,
            Grant {
                cpus: 4,
                mem: 4_200
            }
        );

        inp.want.cpu_min = 6;
        inp.pool = 3;
        inp.free_mc = 3_000;
        inp.mem_budget_mb = 8_000;
        inp.free_mem_mb = 6_200;
        assert_eq!(
            decide_mc(&inp).unwrap().grant,
            Grant {
                cpus: 3,
                mem: 6_200
            }
        );
        inp.free_mem_mb -= 1;
        assert!(decide_mc(&inp).is_none());
    }

    #[test]
    fn container_mem_per_worker_scales_host_and_vm_booking_across_policies_and_floors() {
        for policy in [PolicyBounds::Fifo, PolicyBounds::EasyOrGroup] {
            let mut inp = base_input(want(1, 8, 100, 200), policy, ChargeRule::V0Whole);
            inp.cmem_host_mb = 300;
            inp.cmem_host_per_worker_mb = 500;
            inp.mem_budget_mb = 16_000;
            inp.free_mem_mb = 3_600;
            let out = decide_mc(&inp).unwrap();
            assert_eq!(out.grant, Grant { cpus: 5, mem: 700 }, "{policy:?}");
            assert_eq!(out.cmem_host_mb, 2_800, "{policy:?}");
            assert_eq!(out.cmem_vm_mb, 0, "{policy:?}");
            assert_eq!(out.cap_reason, CapReason::MemoryFunded, "{policy:?}");
        }

        for policy in [PolicyBounds::Fifo, PolicyBounds::EasyOrGroup] {
            let mut nom_low = base_input(want(6, 12, 100, 200), policy, ChargeRule::V0Whole);
            nom_low.nominal = 4;
            nom_low.pool = 4;
            nom_low.free_mc = 4_000;
            nom_low.cmem_host_mb = 300;
            nom_low.cmem_host_per_worker_mb = 500;
            let out = decide_mc(&nom_low).unwrap();
            assert_eq!(out.grant, Grant { cpus: 4, mem: 600 }, "{policy:?}");
            assert_eq!(out.cmem_host_mb, 2_300, "{policy:?}");

            let mut pool_low = base_input(want(6, 12, 100, 200), policy, ChargeRule::V0Whole);
            pool_low.nominal = 8;
            pool_low.pool = 3;
            pool_low.free_mc = 3_000;
            pool_low.cmem_host_mb = 300;
            pool_low.cmem_host_per_worker_mb = 500;
            let out = decide_mc(&pool_low).unwrap();
            assert_eq!(out.grant, Grant { cpus: 3, mem: 800 }, "{policy:?}");
            assert_eq!(out.cmem_host_mb, 3_300, "{policy:?}");
            assert!(out.cmem_host_mb >= cmem_for(&pool_low, out.grant.cpus));
        }

        for policy in [PolicyBounds::Fifo, PolicyBounds::EasyOrGroup] {
            let mut vm = base_input(want(2, 8, 0, 100), policy, ChargeRule::V0Whole);
            vm.cmem_vm_mb = 500;
            vm.cmem_vm_per_worker_mb = 1_000;
            vm.container_budget_mb = Some(6_000);
            vm.reserved_cmem_mb = 2_000;
            let out = decide_mc(&vm).unwrap();
            assert_eq!(out.grant.cpus, 3, "{policy:?}");
            assert_eq!(out.cmem_host_mb, 0, "{policy:?}");
            assert_eq!(out.cmem_vm_mb, 3_500, "{policy:?}");

            let mut guarded = vm;
            guarded.reserved_cmem_mb = 0;
            guarded.guard_cmem_mb = Some(2_600);
            let out_g = decide_mc(&guarded).unwrap();
            assert_eq!(out_g.grant.cpus, 2, "{policy:?}");
            assert_eq!(out_g.cmem_host_mb, 0, "{policy:?}");
            assert_eq!(out_g.cmem_vm_mb, 2_500, "{policy:?}");

            let mut over = base_input(want(8, 8, 0, 100), policy, ChargeRule::V0Whole);
            over.cmem_vm_mb = 500;
            over.cmem_vm_per_worker_mb = 1_000;
            over.container_budget_mb = Some(6_000);
            over.reserved_cmem_mb = 0;
            assert!(decide_mc(&over).is_none(), "{policy:?}");
            over.run_alone = true;
            let out_over = decide_mc(&over).unwrap();
            assert_eq!(out_over.grant.cpus, 8, "{policy:?}");
            assert_eq!(out_over.cmem_vm_mb, 8_500, "{policy:?}");
        }
    }

    #[test]
    fn a_host_oversize_task_is_granted_only_through_the_run_alone_path() {
        for policy in [PolicyBounds::Fifo, PolicyBounds::EasyOrGroup] {
            let mut over = base_input(want(2, 4, 1_000, 20_000), policy, ChargeRule::V0Whole);
            assert!(decide_mc(&over).is_none(), "{policy:?}");
            over.run_alone = true;
            assert!(decide_mc(&over).is_some(), "{policy:?}");
        }
    }

    #[test]
    fn mem_cap_enables_wide_grant_across_fifo_easy_and_nested_fit() {
        let uncapped = Want {
            cpu_min: 1,
            cpu_max: 32,
            mem_fixed: 2413,
            mem_per_worker: 83,
            mem_cap: None,
        };
        let capped = Want {
            mem_cap: Some(3243),
            ..uncapped
        };

        for policy in [PolicyBounds::Fifo, PolicyBounds::EasyOrGroup] {
            let mut inp_uncapped = base_input(uncapped, policy, ChargeRule::V0Whole);
            inp_uncapped.nominal = 32;
            inp_uncapped.pool = 32;
            inp_uncapped.free_mc = 32_000;
            inp_uncapped.free_mem_mb = 4_000;
            inp_uncapped.mem_budget_mb = 4_000;

            let out_uncapped = decide_mc(&inp_uncapped).unwrap();
            assert_eq!(out_uncapped.grant.cpus, 19, "{policy:?}");
            assert_eq!(out_uncapped.grant.mem, 2413 + 19 * 83, "{policy:?}");

            let mut inp_capped = inp_uncapped;
            inp_capped.want = capped;
            let out_capped = decide_mc(&inp_capped).unwrap();
            assert_eq!(
                out_capped.grant,
                Grant {
                    cpus: 32,
                    mem: 3243,
                },
                "{policy:?}: wide grant should fit because of mem_cap"
            );

            let mut inp_narrow = inp_capped;
            inp_narrow.free_mem_mb = 2_800;
            let out_narrow = decide_mc(&inp_narrow).unwrap();
            assert_eq!(
                out_narrow.grant,
                Grant {
                    cpus: 4,
                    mem: 2413 + 4 * 83,
                },
                "{policy:?}"
            );

            let mut inp_combo = base_input(
                Want {
                    cpu_min: 1,
                    cpu_max: 32,
                    mem_fixed: 2000,
                    mem_per_worker: 100,
                    mem_cap: Some(3000),
                },
                policy,
                ChargeRule::V0Whole,
            );
            inp_combo.nominal = 32;
            inp_combo.pool = 32;
            inp_combo.free_mc = 32_000;
            inp_combo.free_mem_mb = 5_500;
            inp_combo.mem_budget_mb = 8_000;
            inp_combo.cmem_host_mb = 500;
            inp_combo.cmem_host_per_worker_mb = 100;
            let out_combo = decide_mc(&inp_combo).unwrap();
            assert_eq!(
                out_combo.grant,
                Grant {
                    cpus: 20,
                    mem: 3000
                },
                "{policy:?}"
            );
            assert_eq!(out_combo.cmem_host_mb, 2_500, "{policy:?}");
        }

        assert_eq!(
            fit(&uncapped, 32, 4_000, 0),
            Some(Grant {
                cpus: 19,
                mem: 2413 + 19 * 83,
            })
        );
        assert_eq!(
            fit(&capped, 32, 4_000, 0),
            Some(Grant {
                cpus: 32,
                mem: 3243,
            })
        );
    }
}
