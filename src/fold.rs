//! Pure offline fold over [`EventRecord`]s (Phase 1 of "one log, one fold").
//!
//! Kept strictly outside [`crate::engine::EngineState`] and [`crate::engine::world::WorldState`]
//! so analytics never bloat engine checkpoints or couple to `CHECKPOINT_SCHEMA_VERSION`.
//!
//! The fold accumulates:
//! - per-minute utilisation buckets (preferring measured `SampleRecord.mem_ours_mb` and
//!   `SampleRecord.daemon_mem_mb` when present, falling back to `util.py`'s `sum(peak_mb)` upper
//!   bound on historical logs), and
//! - per-`(task, width)` summary statistics for future `suggest`/drift views.
use std::collections::BTreeMap;

use serde::Serialize;

use crate::engine::effect::{Effect, EventRecord, SampleRecord, TaskRecord};

pub const MINUTE_MS: u64 = 60_000;
const FALLBACK_MEM_BUDGET_MB: f64 = 18_432.0;
const FALLBACK_CPUS_NOMINAL: f64 = 32.0;
const MIB_PER_GIB: f64 = 1024.0;
const IDLE_THRESHOLD: f64 = 0.75;

/// Time-window filter for [`FoldState`]: samples satisfy `since_ms <= t < until_ms`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FoldConfig {
    pub since_ms: u64,
    pub until_ms: u64,
}

impl Default for FoldConfig {
    fn default() -> Self {
        Self::unbounded()
    }
}

impl FoldConfig {
    pub const fn unbounded() -> Self {
        Self {
            since_ms: 0,
            until_ms: u64::MAX,
        }
    }

    pub const fn window(since_ms: u64, until_ms: u64) -> Self {
        Self { since_ms, until_ms }
    }

    fn minute_bounds(&self) -> Option<(u64, u64)> {
        if self.until_ms == 0 || self.since_ms >= self.until_ms {
            return None;
        }
        Some((self.since_ms / MINUTE_MS, (self.until_ms - 1) / MINUTE_MS))
    }
}

#[derive(Clone, Debug, Default)]
struct SampleMinuteAccum {
    count: u64,
    queued_sum: f64,
    queued_any: bool,
    running_sum: f64,
    cpus_granted_sum: f64,
    cores_ours_sum: f64,
    cores_busy_sum: f64,
    mem_reserved_mb_sum: f64,
    mem_avail_mb_sum: f64,
    mem_budget_mb_sum: f64,
    cpus_nominal_sum: f64,
    mem_ours_mb_sum: f64,
    mem_ours_mb_count: u64,
    mem_ceiling_used_mb_sum: f64,
    mem_ceiling_used_mb_count: u64,
    daemon_mem_mb_sum: f64,
    daemon_mem_mb_count: u64,
}

#[derive(Clone, Debug, Default)]
struct TaskMinuteAccum {
    peak_mb: f64,
    run_cores: f64,
    ntasks: u64,
    cause: BTreeMap<String, f64>,
}

/// Per-`(task, width)` summary accumulated alongside minute series for reuse by Phase 3
/// (`suggest` / drift) without a second store.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct KeyWidthStats {
    pub total: u64,
    pub ran: u64,
    pub clean: u64,
    pub oom: u64,
    pub reclaimed: u64,
    pub max_peak_mb: u64,
    pub max_container_peak_mb: Option<u64>,
    pub max_daemon_peak_mb: Option<u64>,
    pub max_peak_mc: Option<u64>,
    pub sum_duration_ms: u64,
    pub sum_cpu_ms: u64,
    pub sum_wait_ms: u64,
    pub sum_throttled_usec: u64,
    pub wait_by_ms: BTreeMap<String, u64>,
}

/// Pure observer folding [`EventRecord`]s into per-minute utilisation buckets and per-key stats.
#[derive(Clone, Debug)]
pub struct FoldState {
    config: FoldConfig,
    samples: BTreeMap<u64, SampleMinuteAccum>,
    tasks: BTreeMap<u64, TaskMinuteAccum>,
    key_width: BTreeMap<(String, usize), KeyWidthStats>,
}

impl FoldState {
    pub fn new(config: FoldConfig) -> Self {
        Self {
            config,
            samples: BTreeMap::new(),
            tasks: BTreeMap::new(),
            key_width: BTreeMap::new(),
        }
    }

    #[cfg(test)]
    pub fn unbounded() -> Self {
        Self::new(FoldConfig::unbounded())
    }

    /// Fold one [`EventRecord`] into the observer state.
    pub fn fold_record(&mut self, record: &EventRecord) {
        match record {
            EventRecord::Sample(sample) => self.fold_sample(sample),
            EventRecord::Task(task) => self.fold_task(task),
            // Nested tasks live inside their parent's grant; lifecycle records do not contribute
            // to utilisation buckets.
            EventRecord::NestedTask(_)
            | EventRecord::ServerStart(_)
            | EventRecord::RunStart(_)
            | EventRecord::RunFinish(_) => {}
        }
    }

    /// Fold all `Effect::Record` items emitted by an engine step (for Phase 2/3 replay & live).
    #[allow(dead_code)]
    pub fn fold_step(&mut self, effects: &[Effect]) {
        for effect in effects {
            if let Effect::Record { record } = effect {
                self.fold_record(record);
            }
        }
    }

    fn fold_sample(&mut self, s: &SampleRecord) {
        if s.t < self.config.since_ms || s.t >= self.config.until_ms {
            return;
        }
        let minute = s.t / MINUTE_MS;
        let acc = self.samples.entry(minute).or_default();
        acc.count += 1;
        acc.queued_sum += s.queued as f64;
        if s.queued > 0 {
            acc.queued_any = true;
        }
        acc.running_sum += s.running as f64;
        acc.cpus_granted_sum += s.cpus_granted as f64;
        acc.cores_ours_sum += s.cores_ours;
        acc.cores_busy_sum += s.cores_busy;
        acc.mem_reserved_mb_sum += s.mem_reserved_mb as f64;
        acc.mem_avail_mb_sum += s.mem_avail_mb as f64;
        acc.mem_budget_mb_sum += s.mem_budget_mb as f64;
        acc.cpus_nominal_sum += s.cpus_nominal as f64;
        if let Some(mb) = s.mem_ours_mb {
            acc.mem_ours_mb_sum += mb as f64;
            acc.mem_ours_mb_count += 1;
        }
        if let Some(mb) = s.mem_ceiling_used_mb {
            acc.mem_ceiling_used_mb_sum += mb as f64;
            acc.mem_ceiling_used_mb_count += 1;
        }
        if let Some(mb) = s.daemon_mem_mb {
            acc.daemon_mem_mb_sum += mb as f64;
            acc.daemon_mem_mb_count += 1;
        }
    }

    fn fold_task(&mut self, t: &TaskRecord) {
        let Some((win_lo, win_hi)) = self.config.minute_bounds() else {
            return;
        };

        if t.t >= self.config.since_ms && t.t < self.config.until_ms {
            let width = t.width.unwrap_or(0);
            let ks = self.key_width.entry((t.task.clone(), width)).or_default();
            ks.total += 1;
            if t.ran {
                ks.ran += 1;
            }
            if t.clean {
                ks.clean += 1;
            }
            if t.oom {
                ks.oom += 1;
            }
            if t.reclaimed {
                ks.reclaimed += 1;
            }
            ks.max_peak_mb = ks.max_peak_mb.max(t.peak_mb);
            if let Some(cm) = t.container_peak_mb {
                ks.max_container_peak_mb = Some(ks.max_container_peak_mb.map_or(cm, |p| p.max(cm)));
            }
            if let Some(dm) = t.daemon_peak_mb {
                ks.max_daemon_peak_mb = Some(ks.max_daemon_peak_mb.map_or(dm, |p| p.max(dm)));
            }
            if let Some(pmc) = t.peak_mc {
                ks.max_peak_mc = Some(ks.max_peak_mc.map_or(pmc, |p| p.max(pmc)));
            }
            if let Some(dur) = t.duration_ms {
                ks.sum_duration_ms = ks.sum_duration_ms.saturating_add(dur);
            }
            if let Some(cpu) = t.cpu_ms {
                ks.sum_cpu_ms = ks.sum_cpu_ms.saturating_add(cpu);
            }
            ks.sum_wait_ms = ks.sum_wait_ms.saturating_add(t.wait_ms);
            if let Some(th) = t.throttled_usec {
                ks.sum_throttled_usec = ks.sum_throttled_usec.saturating_add(th);
            }
            for (cause, &ms) in &t.wait_by {
                if ms > 0 {
                    *ks.wait_by_ms.entry(cause.clone()).or_insert(0) += ms;
                }
            }
        }

        if t.ran
            && let Some(start) = t.start_ms.filter(|&s| s > 0)
            && let Some(dur) = t.duration_ms.filter(|&d| d > 0)
        {
            let end = start.saturating_add(dur);
            let lo = (start / MINUTE_MS).max(win_lo);
            let hi = (end / MINUTE_MS).min(win_hi);
            for m in lo..=hi {
                let acc = self.tasks.entry(m).or_default();
                acc.peak_mb += t.peak_mb as f64;
                acc.ntasks += 1;
                if let Some(cpu_ms) = t.cpu_ms {
                    let m_start = m.saturating_mul(MINUTE_MS);
                    let m_end = m.saturating_add(1).saturating_mul(MINUTE_MS);
                    let overlap = end.min(m_end).saturating_sub(start.max(m_start));
                    acc.run_cores +=
                        (cpu_ms as f64 / dur as f64) * (overlap as f64) / (MINUTE_MS as f64);
                }
            }
        }

        let arr = t.arrival_ms;
        let q_end = if t.ran {
            t.start_ms.filter(|&s| s > 0).unwrap_or(t.t)
        } else {
            t.t
        };
        let wait_tot: u64 = t.wait_by.values().copied().filter(|&v| v > 0).sum();
        if arr > 0 && q_end > arr && wait_tot > 0 {
            let lo = (arr / MINUTE_MS).max(win_lo);
            let hi = (q_end / MINUTE_MS).min(win_hi);
            let tot_f = wait_tot as f64;
            for m in lo..=hi {
                let acc = self.tasks.entry(m).or_default();
                for (cause, &ms) in &t.wait_by {
                    if ms > 0 {
                        *acc.cause.entry(cause.clone()).or_insert(0.0) += ms as f64 / tot_f;
                    }
                }
            }
        }
    }

    #[allow(dead_code)]
    pub fn key_width_stats(&self) -> &BTreeMap<(String, usize), KeyWidthStats> {
        &self.key_width
    }

    /// Materialize the per-minute series for every minute that received at least one `sample`.
    pub fn minute_rows(&self) -> Vec<MinuteRow> {
        let mut rows = Vec::with_capacity(self.samples.len());
        for (&minute, s) in &self.samples {
            let n = s.count as f64;
            let queued = s.queued_sum / n;
            let running = s.running_sum / n;
            let cpus_granted = s.cpus_granted_sum / n;
            let cores_ours = s.cores_ours_sum / n;
            let cores_busy = s.cores_busy_sum / n;
            let mem_reserved_mb = s.mem_reserved_mb_sum / n;
            let mem_avail_mb = s.mem_avail_mb_sum / n;
            let raw_budget = s.mem_budget_mb_sum / n;
            let budget = if raw_budget > 0.0 {
                raw_budget
            } else {
                FALLBACK_MEM_BUDGET_MB
            };
            let raw_cpus = s.cpus_nominal_sum / n;
            let cpus = if raw_cpus > 0.0 {
                raw_cpus
            } else {
                FALLBACK_CPUS_NOMINAL
            };

            let mem_ours_mb =
                (s.mem_ours_mb_count > 0).then(|| s.mem_ours_mb_sum / s.mem_ours_mb_count as f64);
            let mem_ceiling_used_mb = (s.mem_ceiling_used_mb_count > 0)
                .then(|| s.mem_ceiling_used_mb_sum / s.mem_ceiling_used_mb_count as f64);
            let daemon_mem_mb = (s.daemon_mem_mb_count > 0)
                .then(|| s.daemon_mem_mb_sum / s.daemon_mem_mb_count as f64);

            let (peak_mb, run_cores, ntasks, cause) = match self.tasks.get(&minute) {
                Some(t) => (t.peak_mb, t.run_cores, t.ntasks, t.cause.clone()),
                None => (0.0, 0.0, 0, BTreeMap::new()),
            };

            let inslice_mb = mem_ours_mb.unwrap_or(peak_mb);
            let real_mb = inslice_mb + daemon_mem_mb.unwrap_or(0.0);

            rows.push(MinuteRow {
                minute_utc: format_minute_utc(minute),
                minute_epoch: minute,
                queued,
                queued_any: s.queued_any,
                running,
                ntasks,
                cpu_granted: cpus_granted / cpus,
                cpu_ours: cores_ours / cpus,
                cpu_busy: cores_busy / cpus,
                cpu_runmean: run_cores / cpus,
                mem_booked: mem_reserved_mb / budget,
                mem_inslice: inslice_mb / budget,
                mem_real: real_mb / budget,
                mem_avail_mb,
                mem_ours_mb,
                mem_ceiling_used_mb,
                daemon_mem_mb,
                mem_inslice_measured: mem_ours_mb.is_some(),
                cause,
            });
        }
        rows
    }

    /// Build the complete structured report from the folded state.
    pub fn build_report(&self, host: String) -> FoldReport {
        let minutes = self.minute_rows();
        let first_minute_utc = minutes.first().map(|r| r.minute_utc.clone());
        let last_minute_utc = minutes.last().map(|r| r.minute_utc.clone());
        let total_minutes = minutes.len();

        let measured_count = minutes.iter().filter(|r| r.mem_inslice_measured).count();
        let memory_source = if measured_count == 0 {
            MemorySource::PeakSumFallback
        } else if measured_count == total_minutes {
            MemorySource::Measured
        } else {
            MemorySource::Mixed
        };

        let queued_rows: Vec<&MinuteRow> = minutes.iter().filter(|r| r.queued_any).collect();
        let running_rows: Vec<&MinuteRow> = minutes
            .iter()
            .filter(|r| r.running > 0.0 || r.ntasks > 0)
            .collect();

        let queued = summarize_bucket(&queued_rows);
        let any_running = summarize_bucket(&running_rows);

        let mut cause_totals: BTreeMap<String, f64> = BTreeMap::new();
        for r in &queued_rows {
            for (k, &v) in &r.cause {
                *cause_totals.entry(k.clone()).or_insert(0.0) += v;
            }
        }
        let cause_sum: f64 = cause_totals.values().sum();
        let denom = if cause_sum > 0.0 { cause_sum } else { 1.0 };
        let mut wait_cause_share: Vec<WaitCauseShare> = cause_totals
            .into_iter()
            .map(|(cause, task_minutes)| WaitCauseShare {
                cause,
                task_minutes,
                share: task_minutes / denom,
            })
            .collect();
        wait_cause_share.sort_by(|a, b| {
            b.task_minutes
                .total_cmp(&a.task_minutes)
                .then_with(|| a.cause.cmp(&b.cause))
        });

        let idle_count = queued_rows
            .iter()
            .filter(|r| r.cpu_busy < IDLE_THRESHOLD && r.mem_real < IDLE_THRESHOLD)
            .count();
        let idle_while_queued = IdleWhileQueued {
            minutes: idle_count,
            queued_minutes: queued_rows.len(),
            share: idle_count as f64 / queued_rows.len().max(1) as f64,
        };

        let mut by_hour: BTreeMap<u64, Vec<&MinuteRow>> = BTreeMap::new();
        for r in &minutes {
            by_hour.entry(r.minute_epoch / 60).or_default().push(r);
        }
        let mut worst_hours: Vec<WorstHour> = by_hour
            .into_iter()
            .map(|(hour_epoch, rs)| {
                let waste: f64 = rs
                    .iter()
                    .filter(|r| r.queued_any)
                    .map(|r| r.queued * (1.0 - r.cpu_busy).min(1.0 - r.mem_real))
                    .fold(0.0, |acc, x| acc + x);
                let queued_minutes = rs.iter().filter(|r| r.queued_any).count();
                let n = rs.len() as f64;
                WorstHour {
                    hour_epoch,
                    hour_utc: format_hour_iso(hour_epoch),
                    waste,
                    queued_minutes,
                    total_minutes: rs.len(),
                    mean_queued: rs.iter().map(|r| r.queued).sum::<f64>() / n,
                    cpu_busy: rs.iter().map(|r| r.cpu_busy).sum::<f64>() / n,
                    mem_real: rs.iter().map(|r| r.mem_real).sum::<f64>() / n,
                    mem_booked: rs.iter().map(|r| r.mem_booked).sum::<f64>() / n,
                }
            })
            .collect();
        worst_hours.sort_by(|a, b| {
            b.waste
                .total_cmp(&a.waste)
                .then_with(|| b.hour_epoch.cmp(&a.hour_epoch))
        });
        worst_hours.truncate(10);

        let window = ReportWindow {
            since_ms: (self.config.since_ms > 0).then_some(self.config.since_ms),
            until_ms: (self.config.until_ms < u64::MAX).then_some(self.config.until_ms),
            first_minute_utc,
            last_minute_utc,
            total_minutes,
        };

        FoldReport {
            schema: 1,
            host,
            window,
            memory_source,
            queued,
            any_running,
            wait_cause_share,
            idle_while_queued,
            worst_hours,
            minutes,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemorySource {
    Measured,
    Mixed,
    PeakSumFallback,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct MinuteRow {
    pub minute_utc: String,
    pub minute_epoch: u64,
    pub queued: f64,
    pub queued_any: bool,
    pub running: f64,
    pub ntasks: u64,
    pub cpu_granted: f64,
    pub cpu_ours: f64,
    pub cpu_busy: f64,
    pub cpu_runmean: f64,
    pub mem_booked: f64,
    pub mem_inslice: f64,
    pub mem_real: f64,
    pub mem_avail_mb: f64,
    pub mem_ours_mb: Option<f64>,
    pub mem_ceiling_used_mb: Option<f64>,
    pub daemon_mem_mb: Option<f64>,
    pub mem_inslice_measured: bool,
    pub cause: BTreeMap<String, f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Quantiles {
    pub p10: Option<f64>,
    pub p50: Option<f64>,
    pub p90: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct RatioQuantiles {
    pub cpu_granted: Quantiles,
    pub cpu_ours: Quantiles,
    pub cpu_busy: Quantiles,
    pub cpu_runmean: Quantiles,
    pub mem_booked: Quantiles,
    pub mem_inslice: Quantiles,
    pub mem_real: Quantiles,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct DaemonMemSummary {
    pub sampled_minutes: usize,
    pub p50: Option<f64>,
    pub p90: Option<f64>,
    pub max: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct BucketSummary {
    pub minutes: usize,
    pub hours: f64,
    pub ratios: RatioQuantiles,
    pub mem_avail_gib: Quantiles,
    pub daemon_mem_gib: DaemonMemSummary,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct WaitCauseShare {
    pub cause: String,
    pub task_minutes: f64,
    pub share: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct IdleWhileQueued {
    pub minutes: usize,
    pub queued_minutes: usize,
    pub share: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct WorstHour {
    pub hour_epoch: u64,
    pub hour_utc: String,
    pub waste: f64,
    pub queued_minutes: usize,
    pub total_minutes: usize,
    pub mean_queued: f64,
    pub cpu_busy: f64,
    pub mem_real: f64,
    pub mem_booked: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ReportWindow {
    pub since_ms: Option<u64>,
    pub until_ms: Option<u64>,
    pub first_minute_utc: Option<String>,
    pub last_minute_utc: Option<String>,
    pub total_minutes: usize,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct FoldReport {
    pub schema: u32,
    pub host: String,
    pub window: ReportWindow,
    pub memory_source: MemorySource,
    pub queued: BucketSummary,
    pub any_running: BucketSummary,
    pub wait_cause_share: Vec<WaitCauseShare>,
    pub idle_while_queued: IdleWhileQueued,
    pub worst_hours: Vec<WorstHour>,
    pub minutes: Vec<MinuteRow>,
}

fn summarize_bucket(rows: &[&MinuteRow]) -> BucketSummary {
    let q_of = |f: fn(&MinuteRow) -> f64| -> Quantiles {
        let mut vals: Vec<f64> = rows.iter().map(|r| f(r)).collect();
        quantiles(&mut vals)
    };
    let ratios = RatioQuantiles {
        cpu_granted: q_of(|r| r.cpu_granted),
        cpu_ours: q_of(|r| r.cpu_ours),
        cpu_busy: q_of(|r| r.cpu_busy),
        cpu_runmean: q_of(|r| r.cpu_runmean),
        mem_booked: q_of(|r| r.mem_booked),
        mem_inslice: q_of(|r| r.mem_inslice),
        mem_real: q_of(|r| r.mem_real),
    };
    let mut avail: Vec<f64> = rows.iter().map(|r| r.mem_avail_mb / MIB_PER_GIB).collect();
    let mem_avail_gib = quantiles(&mut avail);

    let mut daemon: Vec<f64> = rows
        .iter()
        .filter_map(|r| r.daemon_mem_mb.map(|mb| mb / MIB_PER_GIB))
        .collect();
    let daemon_mem_gib = if daemon.is_empty() {
        DaemonMemSummary {
            sampled_minutes: 0,
            p50: None,
            p90: None,
            max: None,
        }
    } else {
        daemon.sort_by(f64::total_cmp);
        DaemonMemSummary {
            sampled_minutes: daemon.len(),
            p50: Some(sorted_quantile(&daemon, 0.5)),
            p90: Some(sorted_quantile(&daemon, 0.9)),
            max: daemon.last().copied(),
        }
    };

    BucketSummary {
        minutes: rows.len(),
        hours: rows.len() as f64 / 60.0,
        ratios,
        mem_avail_gib,
        daemon_mem_gib,
    }
}

fn sorted_quantile(sorted: &[f64], p: f64) -> f64 {
    let idx = ((p * (sorted.len() - 1) as f64) + 0.5).floor() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn quantiles(vals: &mut [f64]) -> Quantiles {
    if vals.is_empty() {
        return Quantiles {
            p10: None,
            p50: None,
            p90: None,
        };
    }
    vals.sort_by(f64::total_cmp);
    Quantiles {
        p10: Some(sorted_quantile(vals, 0.1)),
        p50: Some(sorted_quantile(vals, 0.5)),
        p90: Some(sorted_quantile(vals, 0.9)),
    }
}

/// Convert Unix epoch days (UTC) to civil `(year, month, day)` via Hinnant's algorithm.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y + i64::from(m <= 2);
    (y, m as u32, d as u32)
}

/// Convert civil `(year, month, day)` to Unix epoch days (UTC) via Hinnant's algorithm.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m_adj = if month > 2 { month - 3 } else { month + 9 } as u64;
    let doy = (153 * m_adj + 2) / 5 + (day as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

fn weekday_abbr(days: i64) -> &'static str {
    // 1970-01-01 (day 0) was Thursday.
    match (days + 4).rem_euclid(7) {
        0 => "Sun",
        1 => "Mon",
        2 => "Tue",
        3 => "Wed",
        4 => "Thu",
        5 => "Fri",
        _ => "Sat",
    }
}

/// Format an epoch minute (`t_ms / 60_000`) as `YYYY-MM-DDTHH:MMZ`.
pub fn format_minute_utc(minute_epoch: u64) -> String {
    let days = (minute_epoch / 1440) as i64;
    let rem = minute_epoch % 1440;
    let hour = rem / 60;
    let min = rem % 60;
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:{min:02}Z")
}

/// Format an epoch hour (`minute_epoch / 60`) as `YYYY-MM-DDTHH:00Z`.
pub fn format_hour_iso(hour_epoch: u64) -> String {
    let days = (hour_epoch / 24) as i64;
    let hour = hour_epoch % 24;
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:00Z")
}

/// Format an epoch hour (`minute_epoch / 60`) for human output as `Wed 12-09 14:00Z`.
pub fn format_hour_human(hour_epoch: u64) -> String {
    let days = (hour_epoch / 24) as i64;
    let hour = hour_epoch % 24;
    let (_, m, d) = civil_from_days(days);
    let wday = weekday_abbr(days);
    format!("{wday} {m:02}-{d:02} {hour:02}:00Z")
}

/// Parse an ISO-8601 / RFC 3339 timestamp into Unix epoch milliseconds (UTC).
///
/// Accepts `YYYY-MM-DD`, `YYYY-MM-DDTHH:MM[Z|±HH:MM]`, `YYYY-MM-DDTHH:MM:SS[.fff][Z|±HH:MM]`
/// (with `T`, `t`, or space separator; omitted timezone defaults to UTC).
pub fn parse_iso_utc_ms(raw: &str) -> Result<u64, String> {
    let s = raw.trim();
    let err = || {
        format!(
            "invalid ISO-8601 timestamp {raw:?} (expected e.g. 2026-12-08T16:37:00Z or 2026-12-08)"
        )
    };
    if s.len() < 10 {
        return Err(err());
    }
    let bytes = s.as_bytes();
    if bytes[4] != b'-' || bytes[7] != b'-' {
        return Err(err());
    }
    let year: i64 = s[0..4].parse().map_err(|_| err())?;
    let month: u32 = s[5..7].parse().map_err(|_| err())?;
    let day: u32 = s[8..10].parse().map_err(|_| err())?;
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return Err(err());
    }

    let mut hour: u64 = 0;
    let mut min: u64 = 0;
    let mut sec: u64 = 0;
    let mut ms: u64 = 0;
    let mut tz_offset_secs: i64 = 0;

    let rest = &s[10..];
    if !rest.is_empty() {
        let sep = rest.as_bytes()[0];
        if sep != b'T' && sep != b't' && sep != b' ' {
            return Err(err());
        }
        let time_and_tz = &rest[1..];
        let (time_part, tz_part) = split_timezone(time_and_tz);
        let parts: Vec<&str> = time_part.split(':').collect();
        if parts.len() != 2 && parts.len() != 3 {
            return Err(err());
        }
        if parts[0].len() != 2 || parts[1].len() != 2 {
            return Err(err());
        }
        hour = parts[0].parse().map_err(|_| err())?;
        min = parts[1].parse().map_err(|_| err())?;
        if hour > 23 || min > 59 {
            return Err(err());
        }
        if parts.len() == 3 {
            let (sec_str, frac_opt) = match parts[2].split_once('.') {
                Some((a, b)) => (a, Some(b)),
                None => (parts[2], None),
            };
            if sec_str.len() != 2 {
                return Err(err());
            }
            sec = sec_str.parse().map_err(|_| err())?;
            if sec > 59 {
                return Err(err());
            }
            if let Some(frac) = frac_opt {
                if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(err());
                }
                let mut frac_ms = 0u64;
                let mut scale = 100u64;
                for b in frac.bytes().take(3) {
                    frac_ms += u64::from(b - b'0') * scale;
                    scale /= 10;
                }
                ms = frac_ms;
            }
        }
        tz_offset_secs = parse_tz_offset(tz_part).ok_or_else(err)?;
    }

    let days = days_from_civil(year, month, day);
    let total_secs = days
        .checked_mul(86_400)
        .and_then(|d| d.checked_add((hour * 3600 + min * 60 + sec) as i64))
        .and_then(|t| t.checked_sub(tz_offset_secs))
        .ok_or_else(err)?;
    if total_secs < 0 {
        return Err(err());
    }
    let total_ms = (total_secs as u64)
        .checked_mul(1000)
        .and_then(|t| t.checked_add(ms))
        .ok_or_else(err)?;
    Ok(total_ms)
}

fn split_timezone(s: &str) -> (&str, &str) {
    if let Some(stripped) = s.strip_suffix('Z').or_else(|| s.strip_suffix('z')) {
        return (stripped, "Z");
    }
    if let Some(pos) = s.rfind(['+', '-']) {
        return (&s[..pos], &s[pos..]);
    }
    (s, "")
}

fn parse_tz_offset(tz: &str) -> Option<i64> {
    if tz.is_empty() || tz == "Z" || tz == "z" {
        return Some(0);
    }
    let sign = match tz.as_bytes().first()? {
        b'+' => 1i64,
        b'-' => -1i64,
        _ => return None,
    };
    let body = &tz[1..];
    let (h_str, m_str) = if let Some((h, m)) = body.split_once(':') {
        (h, m)
    } else if body.len() == 4 {
        (&body[0..2], &body[2..4])
    } else {
        return None;
    };
    if h_str.len() != 2 || m_str.len() != 2 {
        return None;
    }
    let h: i64 = h_str.parse().ok()?;
    let m: i64 = m_str.parse().ok()?;
    if !(0..=23).contains(&h) || !(0..=59).contains(&m) {
        return None;
    }
    Some(sign * (h * 3600 + m * 60))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::effect::{NestedTaskLine, SampleRecord, TaskRecord};

    fn base_sample(t: u64, queued: usize) -> SampleRecord {
        SampleRecord {
            t,
            cpus_nominal: 32,
            cpus_pool: 32,
            cpus_granted: 16,
            pool_target: 32,
            pool_reason: "nominal".into(),
            pool_dwell: 0,
            cores_busy: 8.0,
            cores_ours: 8.0,
            cores_outside: 0.0,
            cores_yielding: 0.0,
            cores_competing_ema: 0.0,
            mem_budget_mb: 18_432,
            mem_budget_base_mb: None,
            mem_budget_explicit: None,
            mem_phys_mb: None,
            mem_reserved_mb: 9_216,
            mem_avail_mb: 20_000,
            mem_ours_mb: None,
            mem_ceiling_used_mb: None,
            daemon_mem_mb: None,
            container_budget_mb: None,
            container_reserved_mb: None,
            container_vm_mem_mb: None,
            load1: 1.0,
            psi_cpu_pct: Some(0.0),
            pressure: "psi 0.00%".into(),
            mem_backstop: false,
            running: 1,
            queued,
        }
    }

    fn base_task(
        t: u64,
        arrival_ms: u64,
        start_ms: u64,
        duration_ms: u64,
        peak_mb: u64,
        cpu_ms: u64,
        wait_by: &[(&str, u64)],
    ) -> TaskRecord {
        TaskRecord {
            t,
            run: "r".into(),
            task: "k".into(),
            task_id: None,
            thread: None,
            group: "g".into(),
            class: "background".into(),
            cpus_min: 1,
            cpus_max: 4,
            mem_per_worker_mb: 0,
            mem_fixed_mb: 0,
            mem_cap_mb: None,
            container_mem_mb: 0,
            container_mem_per_worker_mb: 0,
            container_mem_host_mb: 0,
            container_mem_vm_mb: 0,
            est_ms: 0,
            est_mem_mb: None,
            enforce: None,
            ran: true,
            width: Some(4),
            mem_mb: Some(4096),
            mem_cap_bound: false,
            backfill: false,
            backfill_kind: None,
            head_reserved_ms: None,
            arrival_ms,
            wait_ms: start_ms.saturating_sub(arrival_ms),
            wait_by: wait_by
                .iter()
                .map(|(k, v)| ((*k).to_string(), *v))
                .collect(),
            start_ms: Some(start_ms),
            duration_ms: Some(duration_ms),
            peak_mb,
            cpu_ms: Some(cpu_ms),
            peak_mc: None,
            throttled_usec: None,
            container_peak_mb: None,
            container_cgroup: None,
            container_left_running: false,
            daemon_peak_mb: None,
            daemon_shared: None,
            daemon_base_mb: None,
            exit: Some(0),
            oom: false,
            clean: true,
            reclaimed: false,
            pool_at_grant: None,
            free_at_grant: None,
            free_mc_at_grant: None,
            behind: None,
            room_cpus: None,
            room_mc: None,
            mem_room_mb: None,
            mem_budget_mb: None,
            mem_floor_cpus: None,
            share: None,
            cap: None,
            cap_reason: None,
            hist_peak_mc: None,
            charge_mc: None,
            charge_rule: None,
            decision: None,
            pred_ms: None,
            pred_knee: None,
            model: None,
        }
    }

    #[test]
    fn matches_util_self_check_and_measured_fallback() {
        // Mirrors util.py --self-check, using SampleRecord.daemon_mem_mb on minute 1000.
        let t0 = 1_000 * MINUTE_MS;
        let mut fold = FoldState::unbounded();
        for i in 0..12u64 {
            let mut s = base_sample(t0 + i * 10_000, if i < 6 { 2 } else { 0 });
            if i < 6 {
                s.daemon_mem_mb = Some(4_608);
            }
            fold.fold_record(&EventRecord::Sample(s));
        }
        let t1 = base_task(
            t0 + 2 * MINUTE_MS,
            t0 - MINUTE_MS,
            t0,
            2 * MINUTE_MS,
            4_608,
            2 * MINUTE_MS * 4,
            &[],
        );
        let t2 = base_task(
            t0 + 100_000,
            t0,
            t0 + 90_000,
            10_000,
            100,
            0,
            &[("mem", 60_000), ("cpu", 30_000)],
        );
        fold.fold_step(&[
            Effect::Record {
                record: Box::new(EventRecord::Task(Box::new(t1))),
            },
            Effect::Record {
                record: Box::new(EventRecord::Task(Box::new(t2))),
            },
        ]);

        let rows = fold.minute_rows();
        assert_eq!(rows.len(), 2);
        let (r0, r1) = (&rows[0], &rows[1]);
        assert_eq!(r0.minute_epoch, 1000);
        assert_eq!(r1.minute_epoch, 1001);
        assert!(r0.queued_any && !r1.queued_any);
        assert!((r0.cpu_granted - 0.5).abs() < 1e-9);
        assert!((r0.cpu_runmean - 4.0 / 32.0).abs() < 1e-9);
        assert!((r0.mem_inslice - 0.25).abs() < 1e-9);
        assert!((r0.mem_real - 0.5).abs() < 1e-9);
        assert!((r0.cause["mem"] - 2.0 / 3.0).abs() < 1e-9);
        assert!((r0.cause["cpu"] - 1.0 / 3.0).abs() < 1e-9);
        assert!(r1.daemon_mem_mb.is_none());
        assert!((r1.mem_real - (4_608.0 + 100.0) / 18_432.0).abs() < 1e-9);
    }

    #[test]
    fn prefers_measured_mem_ours_over_peak_sum_when_present() {
        let t0 = 2_000 * MINUTE_MS;
        let mut fold = FoldState::unbounded();
        let mut s0 = base_sample(t0, 1);
        s0.mem_ours_mb = Some(2_304);
        s0.daemon_mem_mb = Some(1_152);
        fold.fold_record(&EventRecord::Sample(s0));
        // Minute 2001 lacks mem_ours_mb, so it falls back to peak_mb.
        fold.fold_record(&EventRecord::Sample(base_sample(t0 + MINUTE_MS, 0)));
        // Task overlaps both minutes with peak_mb = 9216 (higher than measured 2304).
        let t = base_task(
            t0 + 2 * MINUTE_MS,
            t0,
            t0,
            2 * MINUTE_MS,
            9_216,
            MINUTE_MS,
            &[],
        );
        fold.fold_record(&EventRecord::Task(Box::new(t)));

        let report = fold.build_report("test".into());
        assert_eq!(report.memory_source, MemorySource::Mixed);
        assert!(report.minutes[0].mem_inslice_measured);
        assert!((report.minutes[0].mem_inslice - 2_304.0 / 18_432.0).abs() < 1e-9);
        assert!((report.minutes[0].mem_real - (2_304.0 + 1_152.0) / 18_432.0).abs() < 1e-9);
        assert!(!report.minutes[1].mem_inslice_measured);
        assert!((report.minutes[1].mem_inslice - 9_216.0 / 18_432.0).abs() < 1e-9);
        assert!((report.minutes[1].mem_real - 9_216.0 / 18_432.0).abs() < 1e-9);
    }

    #[test]
    fn nested_tasks_are_excluded_both_from_enum_and_json_lines() {
        let t0 = 3_000 * MINUTE_MS;
        let mut fold = FoldState::unbounded();
        fold.fold_record(&EventRecord::Sample(base_sample(t0, 0)));
        // Direct NestedTask variant
        fold.fold_record(&EventRecord::NestedTask(NestedTaskLine {
            t: t0 + 10_000,
            kind: "task".into(),
            fields: serde_json::Map::new(),
        }));
        // JSON line with kind:"task" + non-empty "parent"
        let parent_task = base_task(t0 + 20_000, t0, t0, 20_000, 1_024, 10_000, &[]);
        let mut nested_val =
            serde_json::to_value(EventRecord::Task(Box::new(parent_task))).unwrap();
        nested_val.as_object_mut().unwrap().insert(
            "parent".into(),
            serde_json::Value::String("outer:task".into()),
        );
        let parsed = EventRecord::from_json_line(&nested_val.to_string()).unwrap();
        assert!(matches!(parsed, EventRecord::NestedTask(_)));
        fold.fold_record(&parsed);

        let rows = fold.minute_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ntasks, 0);
        assert_eq!(rows[0].mem_inslice, 0.0);
    }

    #[test]
    fn iso_parsing_and_formatting_roundtrip() {
        assert_eq!(parse_iso_utc_ms("1970-01-01T00:00:00Z").unwrap(), 0);
        assert_eq!(
            parse_iso_utc_ms("2026-12-08T16:37:00Z").unwrap(),
            1_796_747_820_000
        );
        assert_eq!(
            parse_iso_utc_ms("2026-12-10T11:00:00Z").unwrap(),
            1_796_900_400_000
        );
        assert_eq!(
            parse_iso_utc_ms("2026-12-08T18:37:00+02:00").unwrap(),
            1_796_747_820_000
        );
        assert_eq!(
            parse_iso_utc_ms("2026-12-08T16:37:00.25Z").unwrap(),
            1_796_747_820_250
        );
        assert_eq!(
            format_minute_utc(1_796_747_820_000 / MINUTE_MS),
            "2026-12-08T16:37Z"
        );
        assert_eq!(
            format_hour_human(1_796_747_820_000 / (60 * MINUTE_MS)),
            "Tue 12-08 16:00Z"
        );
        assert_eq!(
            format_hour_human(1_796_900_400_000 / (60 * MINUTE_MS)),
            "Thu 12-10 11:00Z"
        );
        assert!(parse_iso_utc_ms("2025-02-29T00:00:00Z").is_err());
        assert!(parse_iso_utc_ms("2024-02-29T00:00:00Z").is_ok());
        assert!(parse_iso_utc_ms("not-a-date").is_err());
    }
}
