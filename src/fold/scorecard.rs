//! 10-second scheduler scorecard (`Packing`, `Safety`, `Wait`, `Waited on`, `Capacity`).
//!
//! Pure structured data only — all human-readable prose and unit formatting live in
//! `crate::report::scorecard`.
use std::collections::BTreeMap;

use serde::Serialize;

use crate::engine::effect::{SampleRecord, TaskRecord};

use super::{
    FALLBACK_CPUS_NOMINAL, FALLBACK_MEM_BUDGET_MB, MIB_PER_GIB, MINUTE_MS, SAMPLE_MAX_SPAN_MS,
    ServerStartEntry, ServerStartTimeline, has_unmeasured_container_mem, is_unmeasured_task,
    median_opt, quantile_opt, quantiles, sample_interval_bounds, sorted_quantile,
    task_total_booked_mb,
};

const SAMPLE_SECS: u64 = 10;
const SAMPLES_PER_MIN: f64 = 6.0;
const UNCONTESTED_MIN_SAMPLES: usize = 6;
const SAFETY_RESERVE_FRAC: f64 = 0.20;
const SAFE_USABLE_FRAC: f64 = 0.80;
const SCARCITY_FAIL_SAMPLES: usize = 6;
const CPU_PSI_SPIKE_PCT: f64 = 20.0;
const SMALL_MEM_THRESHOLD_MB: usize = 1024;
const CPU_SAT_HIGH: f64 = 0.85;
const CPU_SAT_PSI_FLOOR: f64 = 0.70;
const CAP_MIN_QUEUED_SAMPLES: usize = 60;
const CAP_WAIT_SHARE: f64 = 0.20;
const CAP_SCARCITY_SHARE: f64 = 0.15;
const CAP_BOOKING_WAIT_SHARE: f64 = 0.15;
const CAP_FREE_RAM_FRAC: f64 = 0.35;

#[derive(Clone, Debug)]
pub(crate) struct ScorecardSample {
    pub t: u64,
    pub in_window: bool,
    pub cpus_nominal: f64,
    pub cores_busy: f64,
    pub cores_ours: f64,
    pub cores_outside: f64,
    pub mem_budget_mb: f64,
    pub mem_reserved_mb: f64,
    pub mem_avail_mb: f64,
    pub mem_phys_mb: Option<usize>,
    pub psi_cpu_pct: Option<f64>,
    pub mem_backstop: bool,
    pub running: usize,
    pub queued: usize,
}

impl ScorecardSample {
    pub(crate) fn from_record(s: &SampleRecord, in_window: bool) -> Self {
        let fin = |v: f64| if v.is_finite() { v.max(0.0) } else { 0.0 };
        Self {
            t: s.t,
            in_window,
            cpus_nominal: if s.cpus_nominal > 0 {
                s.cpus_nominal as f64
            } else {
                FALLBACK_CPUS_NOMINAL
            },
            cores_busy: fin(s.cores_busy),
            cores_ours: fin(s.cores_ours),
            cores_outside: fin(s.cores_outside),
            mem_budget_mb: if s.mem_budget_mb > 0 {
                s.mem_budget_mb as f64
            } else {
                FALLBACK_MEM_BUDGET_MB
            },
            mem_reserved_mb: s.mem_reserved_mb as f64,
            mem_avail_mb: s.mem_avail_mb as f64,
            mem_phys_mb: s.mem_phys_mb.filter(|&m| m > 0),
            psi_cpu_pct: s.psi_cpu_pct.filter(|p| p.is_finite()),
            mem_backstop: s.mem_backstop,
            running: s.running,
            queued: s.queued,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ScorecardTask {
    pub t: u64,
    pub class: String,
    pub arrival_ms: u64,
    pub q_end_ms: u64,
    pub wait_ms: u64,
    pub duration_ms: u64,
    pub total_booked_mb: usize,
    pub peak_mb: u64,
    pub need_booked_legacy: bool,
    pub need_booked_strict: bool,
    pub oom: bool,
    pub wait_by: Vec<(String, u64)>,
}

impl ScorecardTask {
    pub(crate) fn from_record(t: &TaskRecord, arrival_ms: u64, q_end_ms: u64) -> Self {
        let total_booked_mb = task_total_booked_mb(t);
        let cmem = has_unmeasured_container_mem(t);
        let need_booked_strict = !t.ran || is_unmeasured_task(t, false) || cmem;
        let need_booked_legacy = need_booked_strict
            || is_unmeasured_task(t, true)
            || (t.unmeasured.is_none()
                && t.est_mem_mb.is_none()
                && t.peak_mb < 256
                && total_booked_mb >= 1024);
        let wait_by = t
            .wait_by
            .iter()
            .filter(|&(_, &ms)| ms > 0)
            .map(|(k, &v)| (k.clone(), v))
            .collect();
        Self {
            t: t.t,
            class: t.class.clone(),
            arrival_ms,
            q_end_ms,
            wait_ms: t.wait_ms,
            duration_ms: t.duration_ms.unwrap_or(0),
            total_booked_mb,
            peak_mb: t.peak_mb,
            need_booked_legacy,
            need_booked_strict,
            oom: t.oom,
            wait_by,
        }
    }

    fn need_real_mb(&self, legacy_ok: bool) -> f64 {
        let use_booked = if legacy_ok {
            self.need_booked_legacy
        } else {
            self.need_booked_strict
        };
        if use_booked {
            self.total_booked_mb as f64
        } else {
            self.peak_mb as f64
        }
    }
}

/// Source of the effective memory cap `C_eff = min(mem_phys_mb, mem_ceiling_mb)` used for Safe RAM.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectiveCapSource {
    Physical,
    Ceiling,
    BudgetFallback,
    Mixed,
    Unknown,
}

/// Status of the Line 1 Packing metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PackingStatus {
    Normal,
    Uncontested,
    InvalidUnsafe,
}

/// Line 1 — Packing (Busy while waiting) at 10 s resolution.
///
/// `DRU` (Dominant Resource Utilisation) is `max(U_cpu, U_mem)` where
/// `U_cpu = min(cores_busy / cpus_nominal, 1)` and
/// `U_mem = clamp((C_eff - mem_avail_mb) / (0.80 * C_eff), 0, 1)`.
/// `queued_booked_of_budget` is a separate diagnostic never blended into `DRU` or Safe RAM.
/// `cap_source`, `cap_fallback_samples`, `cap_sample_count`, and cap medians share one scope
/// (`queued` samples when non-empty, else all in-window samples).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PackingScore {
    pub status: PackingStatus,
    pub uncontested: bool,
    pub queued_samples: usize,
    pub queued_duration_s: u64,
    pub queued_minutes: f64,
    pub active_samples: usize,
    pub active_minutes: f64,
    pub queued_dru: Option<f64>,
    pub active_dru: Option<f64>,
    pub queued_cpu: Option<f64>,
    pub queued_cpu_ours: Option<f64>,
    pub queued_cpu_outside: Option<f64>,
    pub queued_safe_ram: Option<f64>,
    pub queued_booked_of_budget: Option<f64>,
    pub cpu_binding_share: Option<f64>,
    pub mem_binding_share: Option<f64>,
    pub effective_mem_cap_gib: Option<f64>,
    pub mem_phys_gib: Option<f64>,
    pub mem_ceiling_gib: Option<f64>,
    pub mem_budget_gib: Option<f64>,
    pub cap_source: EffectiveCapSource,
    pub cap_fallback_samples: usize,
    pub cap_sample_count: usize,
}

/// Line 2 — Hard pass/fail Safety gate (never averaged into Packing).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SafetyGate {
    pub passed: bool,
    pub fail_reasons: Vec<String>,
    pub ooms: usize,
    pub backstop_samples: usize,
    pub backstop_min: f64,
    pub scarcity_samples: usize,
    pub scarcity_min: f64,
    pub queued_scarcity_samples: usize,
    pub queued_scarcity_share: f64,
    pub min_mem_avail_mb: Option<f64>,
    pub queued_p10_mem_avail_mb: Option<f64>,
    pub cpu_psi_spike_samples: usize,
    pub cpu_psi_spike_min: f64,
}

/// Per-priority-class wait distribution across top-level tasks.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ClassWaitSummary {
    pub class: String,
    pub tasks: usize,
    pub waited_tasks: usize,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub max_ms: Option<f64>,
}

/// Line 3 — Queue Wait & Starvation across top-level tasks (`parent` absent).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct QueueWaitSummary {
    pub total_tasks: usize,
    pub waited_tasks: usize,
    pub total_waited_task_minutes: f64,
    pub wait_share: f64,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub max_ms: Option<f64>,
    pub small_mem_tasks: usize,
    pub small_mem_p95_ms: Option<f64>,
    pub large_mem_tasks: usize,
    pub large_mem_p95_ms: Option<f64>,
    pub by_class: Vec<ClassWaitSummary>,
}

/// Line 4a — 4-way classification of waited task-minutes across top-level tasks.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct WaitBreakdown {
    pub total_waited_task_minutes: f64,
    pub hardware_ram_min: f64,
    pub hardware_ram_share: f64,
    pub ram_bookings_budget_min: f64,
    pub ram_bookings_budget_share: f64,
    pub hardware_cpu_min: f64,
    pub hardware_cpu_share: f64,
    pub scheduler_feedback_min: f64,
    pub scheduler_feedback_share: f64,
    pub mem_wait_free_ram_gib_p10: Option<f64>,
    pub mem_wait_free_ram_gib_p90: Option<f64>,
}

/// Neutral capacity verdict symmetrically surfacing RAM, CPU, bookings/budget, or no limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CapacityVerdict {
    HardwareRamLimit,
    HardwareCpuLimit,
    FixBookingsOrBudget,
    NoHardwareLimit,
}

/// Line 4b — Structured neutral Capacity takeaway facts (formatted in `crate::report::scorecard`).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct CapacityTakeaway {
    pub verdict: CapacityVerdict,
    pub cap_source: EffectiveCapSource,
    pub mem_ceiling_gib: Option<f64>,
    pub mem_phys_gib: Option<f64>,
    pub waited_min: f64,
    pub waited_share: f64,
    pub ooms: usize,
    pub backstop_min: f64,
    pub scarcity_min: f64,
    pub queued_scarcity_share: f64,
    pub free_ram_gib_p10: Option<f64>,
    pub free_ram_gib_p90: Option<f64>,
}

/// Complete 4-line top-of-report scheduler scorecard (10 s sample resolution).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SchedulerScorecard {
    pub sample_resolution_s: u64,
    pub packing: PackingScore,
    pub safety: SafetyGate,
    pub wait: QueueWaitSummary,
    pub waited_on: WaitBreakdown,
    pub capacity: CapacityTakeaway,
}

struct ResolvedSample<'a> {
    raw: &'a ScorecardSample,
    lo: u64,
    hi: u64,
    mem_phys_mb: Option<f64>,
    mem_ceiling_mb: Option<f64>,
    c_eff_mb: f64,
    r_safe_mb: f64,
    cap_source: EffectiveCapSource,
    u_cpu: f64,
    u_cpu_ours: f64,
    u_cpu_outside: f64,
    u_mem: f64,
    dru: f64,
    booked_of_budget: f64,
    in_scarcity: bool,
    true_backstop: bool,
}

fn class_sort_rank(class: &str) -> u8 {
    match class {
        "interactive" => 0,
        "gate" => 1,
        "background" => 2,
        _ => 3,
    }
}

fn wait_percentiles(vals: &mut [f64]) -> (Option<f64>, Option<f64>, Option<f64>) {
    if vals.is_empty() {
        return (None, None, None);
    }
    vals.sort_by(f64::total_cmp);
    (
        Some(sorted_quantile(vals, 0.50)),
        Some(sorted_quantile(vals, 0.95)),
        vals.last().copied(),
    )
}

fn resolve_samples<'a>(
    timeline: &ServerStartTimeline,
    raw_samples: &'a [ScorecardSample],
    earliest_needed_t: u64,
) -> Vec<ResolvedSample<'a>> {
    // Filter ancient pre-window samples before sorting, keeping at most the single latest sample
    // strictly earlier than `earliest_needed_t` for interval-lo / nearest fallback.
    let mut latest_before: Option<&ScorecardSample> = None;
    let mut ordered: Vec<&ScorecardSample> = Vec::new();
    for s in raw_samples {
        if s.in_window || s.t >= earliest_needed_t {
            ordered.push(s);
        } else if latest_before.is_none_or(|cur| s.t > cur.t) {
            latest_before = Some(s);
        }
    }
    if let Some(prev) = latest_before {
        ordered.push(prev);
    }
    ordered.sort_by(|a, b| {
        a.t.cmp(&b.t)
            .then_with(|| a.in_window.cmp(&b.in_window))
            .then_with(|| a.queued.cmp(&b.queued))
            .then_with(|| a.running.cmp(&b.running))
            .then_with(|| a.mem_avail_mb.total_cmp(&b.mem_avail_mb))
            .then_with(|| a.cores_busy.total_cmp(&b.cores_busy))
    });

    let mut resolved = Vec::with_capacity(ordered.len());
    let mut prev_t: Option<u64> = None;
    for s in ordered {
        let (lo, hi) = sample_interval_bounds(s.t, prev_t);
        prev_t = Some(hi);

        let active_ss = timeline.active_at(s.t);
        let phys_opt = s
            .mem_phys_mb
            .or_else(|| active_ss.and_then(|ss| ss.mem_phys_mb));
        let ceil_opt = active_ss.and_then(|ss| ss.mem_ceiling_mb);
        let (c_eff_mb, cap_source) = match (phys_opt, ceil_opt) {
            (Some(p), Some(c)) if c < p => (c as f64, EffectiveCapSource::Ceiling),
            (Some(p), Some(_)) | (Some(p), None) => (p as f64, EffectiveCapSource::Physical),
            (None, Some(c)) => (c as f64, EffectiveCapSource::Ceiling),
            (None, None) => (s.mem_budget_mb, EffectiveCapSource::BudgetFallback),
        };
        let r_safe_mb = SAFETY_RESERVE_FRAC * c_eff_mb;
        let c_usable_mb = SAFE_USABLE_FRAC * c_eff_mb;
        let u_cpu = (s.cores_busy / s.cpus_nominal).clamp(0.0, 1.0);
        let u_mem = ((c_eff_mb - s.mem_avail_mb) / c_usable_mb).clamp(0.0, 1.0);
        let in_scarcity = s.mem_avail_mb < r_safe_mb;

        resolved.push(ResolvedSample {
            raw: s,
            lo,
            hi,
            mem_phys_mb: phys_opt.map(|m| m as f64),
            mem_ceiling_mb: ceil_opt.map(|m| m as f64),
            c_eff_mb,
            r_safe_mb,
            cap_source,
            u_cpu,
            u_cpu_ours: (s.cores_ours / s.cpus_nominal).max(0.0),
            u_cpu_outside: (s.cores_outside / s.cpus_nominal).max(0.0),
            u_mem,
            dru: u_cpu.max(u_mem),
            booked_of_budget: s.mem_reserved_mb / s.mem_budget_mb,
            in_scarcity,
            true_backstop: s.mem_backstop && in_scarcity,
        });
    }
    resolved
}

fn compute_safety_gate(
    in_window: &[&ResolvedSample<'_>],
    queued_vec: &[&ResolvedSample<'_>],
    tasks: &[&ScorecardTask],
) -> SafetyGate {
    let ooms = tasks.iter().filter(|t| t.oom).count();
    let backstop_samples = in_window.iter().filter(|s| s.true_backstop).count();
    let scarcity_samples = in_window.iter().filter(|s| s.in_scarcity).count();
    let queued_scarcity_samples = queued_vec.iter().filter(|s| s.in_scarcity).count();
    let queued_scarcity_share = if queued_vec.is_empty() {
        0.0
    } else {
        queued_scarcity_samples as f64 / queued_vec.len() as f64
    };
    let min_mem_avail_mb = in_window
        .iter()
        .map(|s| s.raw.mem_avail_mb)
        .reduce(f64::min);
    let mut queued_avail: Vec<f64> = queued_vec.iter().map(|s| s.raw.mem_avail_mb).collect();
    let queued_p10_mem_avail_mb = quantile_opt(&mut queued_avail, 0.10);
    let cpu_psi_spike_samples = queued_vec
        .iter()
        .filter(|s| s.raw.psi_cpu_pct.is_some_and(|p| p >= CPU_PSI_SPIKE_PCT))
        .count();

    let mut fail_reasons = Vec::new();
    if ooms > 0 {
        fail_reasons.push("ooms".to_string());
    }
    if backstop_samples > 0 {
        fail_reasons.push("backstop".to_string());
    }
    if scarcity_samples >= SCARCITY_FAIL_SAMPLES {
        fail_reasons.push("scarcity".to_string());
    }

    SafetyGate {
        passed: fail_reasons.is_empty(),
        fail_reasons,
        ooms,
        backstop_samples,
        backstop_min: backstop_samples as f64 / SAMPLES_PER_MIN,
        scarcity_samples,
        scarcity_min: scarcity_samples as f64 / SAMPLES_PER_MIN,
        queued_scarcity_samples,
        queued_scarcity_share,
        min_mem_avail_mb,
        queued_p10_mem_avail_mb,
        cpu_psi_spike_samples,
        cpu_psi_spike_min: cpu_psi_spike_samples as f64 / SAMPLES_PER_MIN,
    }
}

fn mean_of(xs: &[&ResolvedSample<'_>], f: impl Fn(&ResolvedSample<'_>) -> f64) -> Option<f64> {
    (!xs.is_empty()).then(|| xs.iter().map(|s| f(s)).sum::<f64>() / xs.len() as f64)
}

fn compute_packing_score(
    in_window: &[&ResolvedSample<'_>],
    queued_vec: &[&ResolvedSample<'_>],
    active_vec: &[&ResolvedSample<'_>],
    safety_passed: bool,
) -> (PackingScore, Option<f64>) {
    let queued_samples = queued_vec.len();
    let uncontested = queued_samples < UNCONTESTED_MIN_SAMPLES;
    let status = if uncontested {
        PackingStatus::Uncontested
    } else if !safety_passed {
        PackingStatus::InvalidUnsafe
    } else {
        PackingStatus::Normal
    };

    let cpu_binding_share = (!queued_vec.is_empty()).then(|| {
        queued_vec.iter().filter(|s| s.u_cpu >= s.u_mem).count() as f64 / queued_samples as f64
    });

    // Align `cap_source`, `cap_fallback_samples`, `cap_sample_count`, and effective cap medians
    // to the exact same sample scope (`queued_vec` when non-empty, else `in_window`).
    let cap_ref = if !queued_vec.is_empty() {
        queued_vec
    } else {
        in_window
    };
    let effective_c_eff_mb =
        median_opt(&mut cap_ref.iter().map(|s| s.c_eff_mb).collect::<Vec<_>>());
    let mem_phys_gib = median_opt(
        &mut cap_ref
            .iter()
            .filter_map(|s| s.mem_phys_mb)
            .collect::<Vec<_>>(),
    )
    .map(|mb| mb / MIB_PER_GIB);
    let mem_ceiling_gib = median_opt(
        &mut cap_ref
            .iter()
            .filter_map(|s| s.mem_ceiling_mb)
            .collect::<Vec<_>>(),
    )
    .map(|mb| mb / MIB_PER_GIB);
    let mem_budget_gib = median_opt(
        &mut cap_ref
            .iter()
            .map(|s| s.raw.mem_budget_mb)
            .collect::<Vec<_>>(),
    )
    .map(|mb| mb / MIB_PER_GIB);

    let (mut n_phys, mut n_ceil, mut n_fb) = (0usize, 0usize, 0usize);
    for s in cap_ref {
        match s.cap_source {
            EffectiveCapSource::Physical => n_phys += 1,
            EffectiveCapSource::Ceiling => n_ceil += 1,
            EffectiveCapSource::BudgetFallback => n_fb += 1,
            EffectiveCapSource::Mixed | EffectiveCapSource::Unknown => {}
        }
    }
    let cap_source = match (n_phys > 0, n_ceil > 0, n_fb > 0) {
        (true, false, false) => EffectiveCapSource::Physical,
        (false, true, false) => EffectiveCapSource::Ceiling,
        (false, false, true) => EffectiveCapSource::BudgetFallback,
        (false, false, false) => EffectiveCapSource::Unknown,
        _ => EffectiveCapSource::Mixed,
    };

    let packing = PackingScore {
        status,
        uncontested,
        queued_samples,
        queued_duration_s: queued_samples as u64 * SAMPLE_SECS,
        queued_minutes: queued_samples as f64 / SAMPLES_PER_MIN,
        active_samples: active_vec.len(),
        active_minutes: active_vec.len() as f64 / SAMPLES_PER_MIN,
        queued_dru: (!uncontested)
            .then(|| mean_of(queued_vec, |s| s.dru))
            .flatten(),
        active_dru: mean_of(active_vec, |s| s.dru),
        queued_cpu: mean_of(queued_vec, |s| s.u_cpu),
        queued_cpu_ours: mean_of(queued_vec, |s| s.u_cpu_ours),
        queued_cpu_outside: mean_of(queued_vec, |s| s.u_cpu_outside),
        queued_safe_ram: mean_of(queued_vec, |s| s.u_mem),
        queued_booked_of_budget: mean_of(queued_vec, |s| s.booked_of_budget),
        cpu_binding_share,
        mem_binding_share: cpu_binding_share.map(|c| 1.0 - c),
        effective_mem_cap_gib: effective_c_eff_mb.map(|mb| mb / MIB_PER_GIB),
        mem_phys_gib,
        mem_ceiling_gib,
        mem_budget_gib,
        cap_source,
        cap_fallback_samples: n_fb,
        cap_sample_count: cap_ref.len(),
    };
    (packing, effective_c_eff_mb)
}

fn compute_queue_wait_summary(tasks: &[&ScorecardTask]) -> QueueWaitSummary {
    let total_tasks = tasks.len();
    let mut waited_tasks = 0usize;
    let mut total_wait_ms = 0u128;
    let mut total_dur_ms = 0u128;
    let mut all_waits: Vec<f64> = Vec::with_capacity(total_tasks);
    let mut small_waits: Vec<f64> = Vec::new();
    let mut large_waits: Vec<f64> = Vec::new();
    let mut class_waits: BTreeMap<&str, Vec<f64>> = BTreeMap::new();

    for t in tasks {
        if t.wait_ms > 0 {
            waited_tasks += 1;
        }
        total_wait_ms += u128::from(t.wait_ms);
        total_dur_ms += u128::from(t.duration_ms);
        let w = t.wait_ms as f64;
        all_waits.push(w);
        if t.total_booked_mb <= SMALL_MEM_THRESHOLD_MB {
            small_waits.push(w);
        } else {
            large_waits.push(w);
        }
        let class_name = if t.class.is_empty() {
            "unknown"
        } else {
            t.class.as_str()
        };
        class_waits.entry(class_name).or_default().push(w);
    }

    let total_waited_task_minutes = total_wait_ms as f64 / MINUTE_MS as f64;
    let wait_share = if total_wait_ms + total_dur_ms > 0 {
        total_wait_ms as f64 / (total_wait_ms + total_dur_ms) as f64
    } else {
        0.0
    };
    let (p50_ms, p95_ms, max_ms) = wait_percentiles(&mut all_waits);
    let small_mem_tasks = small_waits.len();
    let large_mem_tasks = large_waits.len();
    let small_mem_p95_ms = quantile_opt(&mut small_waits, 0.95);
    let large_mem_p95_ms = quantile_opt(&mut large_waits, 0.95);

    let mut by_class: Vec<ClassWaitSummary> = class_waits
        .into_iter()
        .map(|(class, mut ws)| {
            let count = ws.len();
            let waited = ws.iter().filter(|&&v| v > 0.0).count();
            let (cp50, cp95, cmax) = wait_percentiles(&mut ws);
            ClassWaitSummary {
                class: class.to_string(),
                tasks: count,
                waited_tasks: waited,
                p50_ms: cp50,
                p95_ms: cp95,
                max_ms: cmax,
            }
        })
        .collect();
    by_class.sort_by(|a, b| {
        class_sort_rank(&a.class)
            .cmp(&class_sort_rank(&b.class))
            .then_with(|| a.class.cmp(&b.class))
    });

    QueueWaitSummary {
        total_tasks,
        waited_tasks,
        total_waited_task_minutes,
        wait_share,
        p50_ms,
        p95_ms,
        max_ms,
        small_mem_tasks,
        small_mem_p95_ms,
        large_mem_tasks,
        large_mem_p95_ms,
        by_class,
    }
}

fn nearest_sample<'a>(
    resolved: &'a [ResolvedSample<'a>],
    arr: u64,
    q_end: u64,
) -> &'a ResolvedSample<'a> {
    let mid = arr.saturating_add(q_end.saturating_sub(arr) / 2);
    let pos = resolved.partition_point(|s| s.raw.t < mid);
    if pos == 0 {
        &resolved[0]
    } else if pos >= resolved.len() {
        &resolved[resolved.len() - 1]
    } else if mid.saturating_sub(resolved[pos - 1].raw.t) <= resolved[pos].raw.t.saturating_sub(mid)
    {
        &resolved[pos - 1]
    } else {
        &resolved[pos]
    }
}

fn classify_wait_causes(
    timeline: &ServerStartTimeline,
    resolved: &[ResolvedSample<'_>],
    tasks: &[&ScorecardTask],
) -> WaitBreakdown {
    let (
        mut hardware_ram_min,
        mut ram_bookings_budget_min,
        mut hardware_cpu_min,
        mut scheduler_feedback_min,
    ) = (0.0, 0.0, 0.0, 0.0);
    let mut bookings_wait_free_ram_gib: Vec<f64> = Vec::new();
    let mut overlaps: Vec<(&ResolvedSample<'_>, u64)> = Vec::new();

    for t in tasks {
        if t.wait_ms == 0 {
            continue;
        }
        let task_wait_min = t.wait_ms as f64 / MINUTE_MS as f64;
        if resolved.is_empty() {
            scheduler_feedback_min += task_wait_min;
            continue;
        }
        let wait_by_sum: u128 = t.wait_by.iter().map(|(_, ms)| u128::from(*ms)).sum();
        overlaps.clear();
        let mut total_overlap_ms = 0u64;
        if t.q_end_ms > t.arrival_ms {
            let mut idx = resolved.partition_point(|s| s.hi <= t.arrival_ms);
            while idx < resolved.len() && resolved[idx].lo < t.q_end_ms {
                let s = &resolved[idx];
                let ov = s.hi.min(t.q_end_ms).saturating_sub(s.lo.max(t.arrival_ms));
                if ov > 0 {
                    overlaps.push((s, ov));
                    total_overlap_ms = total_overlap_ms.saturating_add(ov);
                }
                idx += 1;
            }
        }
        if overlaps.is_empty() {
            overlaps.push((nearest_sample(resolved, t.arrival_ms, t.q_end_ms), 1));
            total_overlap_ms = 1;
        }
        let need_real_mb = t.need_real_mb(timeline.legacy_unmeasured_at(t.t));
        for &(s, ov) in &overlaps {
            let sample_weight = ov as f64 / total_overlap_ms as f64;
            let headroom = (s.raw.mem_avail_mb - s.r_safe_mb).max(0.0);
            let mut classify_one = |cause: &str, cause_weight: f64| {
                let slice_min = task_wait_min * cause_weight * sample_weight;
                match cause {
                    "backstop" if s.in_scarcity => hardware_ram_min += slice_min,
                    "mem" | "container_mem" if s.in_scarcity || headroom < need_real_mb => {
                        hardware_ram_min += slice_min;
                    }
                    "mem" | "container_mem" => {
                        ram_bookings_budget_min += slice_min;
                        bookings_wait_free_ram_gib.push(s.raw.mem_avail_mb / MIB_PER_GIB);
                    }
                    "cpu" | "cpu_feedback"
                        if s.u_cpu >= CPU_SAT_HIGH
                            || (s.u_cpu >= CPU_SAT_PSI_FLOOR
                                && s.raw.psi_cpu_pct.is_some_and(|p| p >= CPU_PSI_SPIKE_PCT)) =>
                    {
                        hardware_cpu_min += slice_min;
                    }
                    _ => scheduler_feedback_min += slice_min,
                }
            };
            if wait_by_sum > 0 {
                let denom = wait_by_sum as f64;
                for (cause, ms) in &t.wait_by {
                    classify_one(cause.as_str(), *ms as f64 / denom);
                }
            } else {
                classify_one("unknown", 1.0);
            }
        }
    }

    let total =
        hardware_ram_min + ram_bookings_budget_min + hardware_cpu_min + scheduler_feedback_min;
    let share_of = |x: f64| if total > 0.0 { x / total } else { 0.0 };
    let free_q = quantiles(&mut bookings_wait_free_ram_gib);

    WaitBreakdown {
        total_waited_task_minutes: total,
        hardware_ram_min,
        hardware_ram_share: share_of(hardware_ram_min),
        ram_bookings_budget_min,
        ram_bookings_budget_share: share_of(ram_bookings_budget_min),
        hardware_cpu_min,
        hardware_cpu_share: share_of(hardware_cpu_min),
        scheduler_feedback_min,
        scheduler_feedback_share: share_of(scheduler_feedback_min),
        mem_wait_free_ram_gib_p10: free_q.p10,
        mem_wait_free_ram_gib_p90: free_q.p90,
    }
}

fn compute_capacity_takeaway(
    packing: &PackingScore,
    safety: &SafetyGate,
    waited_on: &WaitBreakdown,
    effective_c_eff_mb: Option<f64>,
) -> CapacityTakeaway {
    // Any failed memory safety gate (OOMs, true backstop, or >= 1.0 min scarcity) always surfaces
    // as a hardware RAM limit so Capacity never contradicts `Safety: UNSAFE` or advises raising
    // memory budgets on an unsafe window.
    let ram_limit_hit = !safety.passed
        || (waited_on.hardware_ram_share >= CAP_WAIT_SHARE
            && packing.queued_samples >= CAP_MIN_QUEUED_SAMPLES)
        || (packing.queued_samples > 0 && safety.queued_scarcity_share >= CAP_SCARCITY_SHARE);
    let cpu_limit_hit = waited_on.hardware_cpu_share >= CAP_WAIT_SHARE
        && packing.queued_samples >= CAP_MIN_QUEUED_SAMPLES;
    let bookings_hold = waited_on.ram_bookings_budget_share >= CAP_BOOKING_WAIT_SHARE
        && safety
            .queued_p10_mem_avail_mb
            .zip(effective_c_eff_mb)
            .is_some_and(|(p10, ceff)| p10 > CAP_FREE_RAM_FRAC * ceff);

    let (verdict, waited_min, waited_share, free_ram_gib_p10, free_ram_gib_p90) = if ram_limit_hit {
        (
            CapacityVerdict::HardwareRamLimit,
            waited_on.hardware_ram_min,
            waited_on.hardware_ram_share,
            None,
            None,
        )
    } else if cpu_limit_hit {
        (
            CapacityVerdict::HardwareCpuLimit,
            waited_on.hardware_cpu_min,
            waited_on.hardware_cpu_share,
            None,
            None,
        )
    } else if bookings_hold {
        let fallback_p10 = safety.queued_p10_mem_avail_mb.map(|m| m / MIB_PER_GIB);
        (
            CapacityVerdict::FixBookingsOrBudget,
            waited_on.ram_bookings_budget_min,
            waited_on.ram_bookings_budget_share,
            waited_on.mem_wait_free_ram_gib_p10.or(fallback_p10),
            waited_on.mem_wait_free_ram_gib_p90.or(fallback_p10),
        )
    } else {
        (CapacityVerdict::NoHardwareLimit, 0.0, 0.0, None, None)
    };

    CapacityTakeaway {
        verdict,
        cap_source: packing.cap_source,
        mem_ceiling_gib: packing.mem_ceiling_gib,
        mem_phys_gib: packing.mem_phys_gib,
        waited_min,
        waited_share,
        ooms: safety.ooms,
        backstop_min: safety.backstop_min,
        scarcity_min: safety.scarcity_min,
        queued_scarcity_share: safety.queued_scarcity_share,
        free_ram_gib_p10,
        free_ram_gib_p90,
    }
}

pub(crate) fn compute_scheduler_scorecard(
    since_ms: u64,
    server_starts: &[ServerStartEntry],
    raw_samples: &[ScorecardSample],
    raw_tasks: &[ScorecardTask],
) -> SchedulerScorecard {
    let timeline = ServerStartTimeline::new(server_starts.to_vec());
    let mut tasks: Vec<&ScorecardTask> = raw_tasks.iter().collect();
    tasks.sort_by(|a, b| {
        a.t.cmp(&b.t)
            .then_with(|| a.arrival_ms.cmp(&b.arrival_ms))
            .then_with(|| a.wait_ms.cmp(&b.wait_ms))
            .then_with(|| a.total_booked_mb.cmp(&b.total_booked_mb))
            .then_with(|| a.class.cmp(&b.class))
    });

    let earliest_wait_arr = tasks
        .iter()
        .filter(|t| t.wait_ms > 0)
        .map(|t| t.arrival_ms)
        .min()
        .unwrap_or(since_ms);
    let earliest_needed_t = since_ms
        .min(earliest_wait_arr)
        .saturating_sub(SAMPLE_MAX_SPAN_MS);
    let resolved = resolve_samples(&timeline, raw_samples, earliest_needed_t);

    let in_window: Vec<&ResolvedSample<'_>> = resolved.iter().filter(|s| s.raw.in_window).collect();
    let queued_vec: Vec<&ResolvedSample<'_>> = in_window
        .iter()
        .copied()
        .filter(|s| s.raw.queued > 0)
        .collect();
    let active_vec: Vec<&ResolvedSample<'_>> = in_window
        .iter()
        .copied()
        .filter(|s| s.raw.running > 0 || s.raw.queued > 0)
        .collect();

    let safety = compute_safety_gate(&in_window, &queued_vec, &tasks);
    let (packing, effective_c_eff_mb) =
        compute_packing_score(&in_window, &queued_vec, &active_vec, safety.passed);
    let wait = compute_queue_wait_summary(&tasks);
    let waited_on = classify_wait_causes(&timeline, &resolved, &tasks);
    let capacity = compute_capacity_takeaway(&packing, &safety, &waited_on, effective_c_eff_mb);

    SchedulerScorecard {
        sample_resolution_s: SAMPLE_SECS,
        packing,
        safety,
        wait,
        waited_on,
        capacity,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::effect::{EventRecord, SampleRecord, TaskRecord};
    use crate::fold::tests::{base_sample, base_server_start, base_task};
    use crate::fold::{FoldConfig, FoldState};

    fn fold_with_caps(t0: u64, phys: Option<usize>, ceil: Option<usize>) -> FoldState {
        let mut f = FoldState::unbounded();
        let mut ss = base_server_start(t0, None);
        ss.mem_phys_mb = phys;
        ss.mem_ceiling_mb = ceil;
        f.fold_record(&EventRecord::ServerStart(ss));
        f
    }

    fn push_sample(f: &mut FoldState, t: u64, q: usize, edit: impl FnOnce(&mut SampleRecord)) {
        let mut s = base_sample(t, q);
        edit(&mut s);
        f.fold_record(&EventRecord::Sample(s));
    }

    fn push_task(
        f: &mut FoldState,
        arr: u64,
        start: u64,
        dur: u64,
        peak: u64,
        wait_by: &[(&str, u64)],
        edit: impl FnOnce(&mut TaskRecord),
    ) {
        let mut t = base_task(start + dur, arr, start, dur, peak, 5_000, wait_by);
        edit(&mut t);
        f.fold_record(&EventRecord::Task(Box::new(t)));
    }

    #[test]
    fn dru_math_ceiling_zero_offset_clamp_uncontested_and_booked_separation() {
        let t0 = 7_000 * MINUTE_MS;
        let mut fold = fold_with_caps(t0, Some(30_720), Some(24_576));
        for i in 0..6u64 {
            push_sample(
                &mut fold,
                t0 + (i + 1) * 10_000,
                if i < 3 { 1 } else { 99 },
                |s| {
                    s.cores_busy = if i < 3 { 8.0 } else { 4.0 };
                    s.cores_ours = if i < 3 { 6.0 } else { 4.0 };
                    s.cores_outside = if i < 3 { 2.0 } else { 0.0 };
                    s.mem_reserved_mb = if i < 3 { 18_432 } else { 9_216 };
                    s.mem_avail_mb = if i < 3 { 24_576 } else { 14_746 };
                },
            );
        }
        push_sample(&mut fold, t0 + 70_000, 0, |s| {
            s.cores_busy = 0.0;
            s.cores_ours = 0.0;
            s.mem_avail_mb = 24_576;
        });
        let p = &fold.build_report("dru".into()).scorecard.packing;
        assert_eq!(
            (p.status, p.cap_source),
            (PackingStatus::Normal, EffectiveCapSource::Ceiling)
        );
        assert_eq!((p.cap_fallback_samples, p.cap_sample_count), (0, 6));
        let u_mem_hi = (24_576.0 - 14_746.0) / (0.80 * 24_576.0);
        assert!((p.queued_dru.unwrap() - (0.25 * 3.0 + u_mem_hi * 3.0) / 6.0).abs() < 1e-9);
        assert!((p.active_dru.unwrap() - (0.25 * 3.0 + u_mem_hi * 3.0) / 7.0).abs() < 1e-9);
        assert!((p.queued_safe_ram.unwrap() - (u_mem_hi * 3.0) / 6.0).abs() < 1e-9);
        assert!((p.queued_booked_of_budget.unwrap() - 0.75).abs() < 1e-9);

        // Eating the 20% reserve clamps Safe RAM at 1.0 (zero extra credit) and fails Safety.
        let mut fold_clamp = fold_with_caps(t0, Some(20_000), None);
        for i in 0..6u64 {
            push_sample(&mut fold_clamp, t0 + (i + 1) * 10_000, 2, |s| {
                s.cores_busy = 0.0;
                s.mem_avail_mb = 1_000;
            });
        }
        let rc = fold_clamp.build_report("clamp".into()).scorecard;
        assert!((rc.packing.queued_safe_ram.unwrap() - 1.0).abs() < 1e-9);
        assert!(!rc.safety.passed && rc.packing.status == PackingStatus::InvalidUnsafe);

        // Uncontested (< 60 s queued => 5 samples) omits queued_dru and records budget fallback.
        let mut fold_un = FoldState::unbounded();
        for i in 0..5u64 {
            push_sample(&mut fold_un, t0 + (i + 1) * 10_000, 3, |s| {
                s.cores_busy = 16.0
            });
        }
        let pu = &fold_un.build_report("un".into()).scorecard.packing;
        assert!(pu.uncontested && pu.queued_dru.is_none());
        assert_eq!(pu.cap_source, EffectiveCapSource::BudgetFallback);
        assert_eq!((pu.cap_fallback_samples, pu.cap_sample_count), (5, 5));
    }

    #[test]
    fn safety_gate_rules_and_unsafe_capacity_coherence() {
        let t0 = 8_000 * MINUTE_MS;
        // 5 scarcity samples (< 1.0 m) + legacy false-alarm backstop (>= R_safe) still passes.
        let mut f_pass = fold_with_caps(t0, Some(20_000), None);
        for i in 0..6u64 {
            push_sample(&mut f_pass, t0 + (i + 1) * 10_000, 1, |s| {
                s.psi_cpu_pct = Some(if i == 0 { 25.0 } else { 5.0 });
                s.mem_avail_mb = if i < 5 { 3_500 } else { 10_000 };
                s.mem_backstop = i == 5;
            });
        }
        let rp = f_pass.build_report("pass".into()).scorecard;
        assert!(
            rp.safety.passed && rp.safety.backstop_samples == 0 && rp.safety.scarcity_samples == 5
        );
        assert_eq!(rp.safety.cpu_psi_spike_samples, 1);

        // True backstop with <15% queued scarcity fails Safety AND forces HardwareRamLimit,
        // while pre-start idle samples stay outside cap_source scope.
        let mut f_bs = FoldState::unbounded();
        push_sample(&mut f_bs, t0 + 10_000, 0, |_| {});
        let mut ss = base_server_start(t0 + 20_000, None);
        ss.mem_phys_mb = Some(30_720);
        f_bs.fold_record(&EventRecord::ServerStart(ss));
        for i in 0..20u64 {
            push_sample(&mut f_bs, t0 + 30_000 + i * 10_000, 1, |s| {
                s.mem_avail_mb = if i == 0 { 3_000 } else { 20_480 };
                s.mem_backstop = i == 0;
            });
        }
        push_task(
            &mut f_bs,
            t0 + 40_000,
            t0 + 100_000,
            20_000,
            512,
            &[("mem", 60_000)],
            |t| t.est_mem_mb = Some(4096),
        );
        let rb = f_bs.build_report("bs".into()).scorecard;
        assert!(!rb.safety.passed && rb.safety.fail_reasons == vec!["backstop"]);
        assert_eq!(rb.packing.status, PackingStatus::InvalidUnsafe);
        assert_eq!(rb.capacity.verdict, CapacityVerdict::HardwareRamLimit);
        assert_eq!(rb.packing.cap_source, EffectiveCapSource::Physical);
        assert_eq!(
            (rb.packing.cap_fallback_samples, rb.packing.cap_sample_count),
            (0, 20)
        );
    }

    #[test]
    fn bottleneck_classification_includes_macos_vm_container_mem_and_bounded_window() {
        let t0 = 9_000 * MINUTE_MS;
        let mut fold = fold_with_caps(t0, Some(20_000), None);
        push_sample(&mut fold, t0 + 10_000, 1, |s| {
            s.cpus_nominal = 10;
            s.cores_busy = 9.0;
            s.mem_avail_mb = 10_000;
        });
        push_sample(&mut fold, t0 + 20_000, 1, |s| {
            s.cpus_nominal = 10;
            s.cores_busy = 7.2;
            s.mem_avail_mb = 3_000;
            s.psi_cpu_pct = Some(25.0);
            s.mem_backstop = true;
        });
        push_sample(&mut fold, t0 + 30_000, 1, |s| {
            s.cpus_nominal = 10;
            s.cores_busy = 7.5;
            s.mem_avail_mb = 10_000;
            s.psi_cpu_pct = Some(10.0);
            s.mem_backstop = true;
        });

        push_task(
            &mut fold,
            t0,
            t0 + 10_000,
            10_000,
            1000,
            &[("mem", 10_000)],
            |t| {
                t.mem_mb = Some(8000);
                t.est_mem_mb = Some(8000);
            },
        );
        push_task(
            &mut fold,
            t0,
            t0 + 10_000,
            10_000,
            40,
            &[("mem", 10_000)],
            |t| {
                t.mem_mb = Some(8000);
                t.unmeasured = Some(true);
            },
        );
        // macOS container_mem wait: container_mem_vm_mb=7000, container_mem_host_mb=0, mem_mb=0.
        push_task(
            &mut fold,
            t0,
            t0 + 10_000,
            10_000,
            50,
            &[("container_mem", 10_000)],
            |t| {
                t.mem_mb = Some(0);
                t.container_mem_mb = 7000;
                t.container_mem_vm_mb = 7000;
            },
        );
        push_task(
            &mut fold,
            t0,
            t0 + 10_000,
            10_000,
            500,
            &[("cpu", 10_000)],
            |_| {},
        );
        push_task(
            &mut fold,
            t0 + 10_000,
            t0 + 20_000,
            10_000,
            500,
            &[("backstop", 5_000), ("cpu_feedback", 5_000)],
            |_| {},
        );
        push_task(
            &mut fold,
            t0 + 20_000,
            t0 + 30_000,
            10_000,
            500,
            &[("backstop", 4_000), ("cpu", 3_000), ("reservation", 3_000)],
            |_| {},
        );
        let wo = &fold.build_report("c".into()).scorecard.waited_on;
        assert!((wo.hardware_ram_min - 25.0 / 60.0).abs() < 1e-9);
        assert!((wo.ram_bookings_budget_min - 10.0 / 60.0).abs() < 1e-9);
        assert!((wo.hardware_cpu_min - 15.0 / 60.0).abs() < 1e-9);
        assert!((wo.scheduler_feedback_min - 10.0 / 60.0).abs() < 1e-9);

        // On >= 0.11.0 servers emitting `unmeasured`, a cold measured first-run task uses `peak_mb`.
        let mut f_new = FoldState::unbounded();
        let mut ss_new = base_server_start(t0, None);
        ss_new.version = "0.11.0".into();
        ss_new.mem_phys_mb = Some(20_000);
        f_new.fold_record(&EventRecord::ServerStart(ss_new));
        push_sample(&mut f_new, t0 + 10_000, 1, |s| s.mem_avail_mb = 10_000);
        push_task(
            &mut f_new,
            t0,
            t0 + 10_000,
            10_000,
            100,
            &[("mem", 10_000)],
            |t| {
                t.mem_mb = Some(8000);
                t.est_mem_mb = None;
            },
        );
        assert!(
            f_new
                .build_report("new".into())
                .scorecard
                .waited_on
                .ram_bookings_budget_share
                > 0.99
        );

        // Bounded --since retains pre-since samples covering a cross-boundary wait.
        let since = t0 + 180_000;
        let mut bf = FoldState::new(FoldConfig::window(since, since + 180_000));
        let mut bss = base_server_start(t0, None);
        bss.mem_phys_mb = Some(30_720);
        bf.fold_record(&EventRecord::ServerStart(bss));
        for i in 1..=12u64 {
            push_sample(&mut bf, t0 + i * 10_000, 1, |s| {
                s.cpus_nominal = 10;
                s.cores_busy = 9.5;
            });
        }
        for i in 0..6u64 {
            push_sample(&mut bf, since + (i + 1) * 10_000, 1, |s| {
                s.cpus_nominal = 10;
                s.cores_busy = 1.0;
            });
        }
        push_task(
            &mut bf,
            t0 + 10_000,
            t0 + 110_000,
            100_000,
            500,
            &[("cpu", 100_000)],
            |t| t.t = since + 30_000,
        );
        let bsc = bf.build_report("b".into()).scorecard;
        assert_eq!(bsc.packing.queued_samples, 6);
        assert!(bsc.waited_on.hardware_cpu_share > 0.99);
    }

    #[test]
    fn capacity_takeaway_all_four_outcomes_and_starvation_buckets() {
        let t0 = 10_000 * MINUTE_MS;

        // 1. Hardware RAM limit with ceiling < phys.
        let mut f_ram = fold_with_caps(t0, Some(30_720), Some(24_576));
        for i in 0..60u64 {
            push_sample(&mut f_ram, t0 + (i + 1) * 10_000, 2, |s| {
                s.mem_avail_mb = 3_000
            });
        }
        push_task(
            &mut f_ram,
            t0,
            t0 + 60_000,
            60_000,
            2000,
            &[("mem", 60_000)],
            |_| {},
        );
        let cap_ram = f_ram.build_report("r".into()).scorecard.capacity;
        assert_eq!(cap_ram.verdict, CapacityVerdict::HardwareRamLimit);
        assert_eq!(cap_ram.cap_source, EffectiveCapSource::Ceiling);
        assert_eq!(
            (cap_ram.mem_ceiling_gib, cap_ram.mem_phys_gib),
            (Some(24.0), Some(30.0))
        );

        // 2. Hardware CPU limit.
        let mut f_cpu = fold_with_caps(t0, Some(30_720), None);
        for i in 0..60u64 {
            push_sample(&mut f_cpu, t0 + (i + 1) * 10_000, 2, |s| {
                s.cores_busy = 30.0
            });
        }
        push_task(
            &mut f_cpu,
            t0,
            t0 + 60_000,
            60_000,
            500,
            &[("cpu", 60_000)],
            |_| {},
        );
        let cap_cpu = f_cpu.build_report("c".into()).scorecard.capacity;
        assert_eq!(cap_cpu.verdict, CapacityVerdict::HardwareCpuLimit);
        assert!((cap_cpu.waited_min - 1.0).abs() < 1e-9);

        // 3. RAM bookings/budget hold.
        let mut f_bk = fold_with_caps(t0, Some(30_720), None);
        for i in 0..12u64 {
            push_sample(&mut f_bk, t0 + (i + 1) * 10_000, 1, |s| {
                s.mem_avail_mb = if i < 6 { 16_384 } else { 20_480 };
            });
        }
        for start in [t0, t0 + 60_000] {
            push_task(
                &mut f_bk,
                start,
                start + 30_000,
                30_000,
                512,
                &[("mem", 30_000)],
                |t| {
                    t.est_mem_mb = Some(4096);
                },
            );
        }
        let cap_bk = f_bk.build_report("b".into()).scorecard.capacity;
        assert_eq!(cap_bk.verdict, CapacityVerdict::FixBookingsOrBudget);
        assert_eq!(
            (cap_bk.free_ram_gib_p10, cap_bk.free_ram_gib_p90),
            (Some(16.0), Some(20.0))
        );

        // 4. No hardware limit + small-vs-large and multi-class p95 wait breakdown.
        let mut f_ok = fold_with_caps(t0, Some(30_720), None);
        for i in 0..6u64 {
            push_sample(&mut f_ok, t0 + (i + 1) * 10_000, 1, |_| {});
        }
        for (class, mem, wait) in [
            ("interactive", 512, 2_000),
            ("gate", 4096, 30_000),
            ("background", 2048, 120_000),
        ] {
            push_task(
                &mut f_ok,
                t0,
                t0 + wait,
                10_000,
                200,
                &[("reservation", wait)],
                |t| {
                    t.class = class.into();
                    t.mem_mb = Some(mem);
                },
            );
        }
        let sc_ok = f_ok.build_report("ok".into()).scorecard;
        assert_eq!(sc_ok.capacity.verdict, CapacityVerdict::NoHardwareLimit);
        assert_eq!(
            (sc_ok.wait.small_mem_tasks, sc_ok.wait.large_mem_tasks),
            (1, 2)
        );
        assert!((sc_ok.wait.small_mem_p95_ms.unwrap() - 2_000.0).abs() < 1e-9);
        assert!((sc_ok.wait.large_mem_p95_ms.unwrap() - 120_000.0).abs() < 1e-9);
        assert_eq!(sc_ok.wait.by_class.len(), 3);
    }
}
