//! Offline fold over [`EventRecord`]s into per-minute utilisation summaries and reports.
use std::collections::BTreeMap;

use serde::Serialize;

use crate::engine::effect::{EventRecord, SampleRecord, ServerStartRecord, TaskRecord};
use crate::events::civil_from_days;

pub const MINUTE_MS: u64 = 60_000;
pub const SEVEN_DAYS_MS: u64 = 7 * 24 * 60 * 60 * 1_000;
pub const DEFAULT_MIN_RUNS: usize = 3;
pub const DEFAULT_TOP: usize = 10;
const FALLBACK_MEM_BUDGET_MB: f64 = 18_432.0;
const FALLBACK_CPUS_NOMINAL: f64 = 32.0;
const MIB_PER_GIB: f64 = 1024.0;
const IDLE_THRESHOLD: f64 = 0.75;
const CLEAN_RUN_MIN_MS: u64 = 400;
const CPU_EVIDENCE_MIN_MS: u64 = 5_000;
const HEADROOM: f64 = 1.25;
const OVER_MEM_RATIO: f64 = 1.5;
const MEM_DELTA_FLOOR_MB: usize = 512;
const OVER_CPU_RATIO: usize = 2;
const OVER_CPU_DELTA_FLOOR: usize = 2;
const THROTTLE_MIN_UTIL: f64 = 0.9;
const THROTTLE_MIN_RATIO: f64 = 0.1;
const HOURS_PER_WEEK: f64 = 168.0;
const SAMPLE_DEFAULT_SPAN_MS: u64 = 10_000;
const SAMPLE_MAX_SPAN_MS: u64 = 15_000;
const HOLD_MATERIAL_GBH_PER_WEEK: f64 = 0.1;

/// Time-window filter for [`FoldState`]: samples satisfy `since_ms <= t < until_ms`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FoldConfig {
    pub since_ms: u64,
    pub until_ms: u64,
}

impl FoldConfig {
    #[cfg(test)]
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

#[derive(Clone, Debug)]
struct RunSpan {
    start_ms: u64,
    end_ms: u64,
    dur_ms: u64,
    lo_min: u64,
    hi_min: u64,
    peak_mb: f64,
    cpu_ms: Option<u64>,
}

#[derive(Clone, Debug)]
struct WaitSpan {
    lo_min: u64,
    hi_min: u64,
    shares: Vec<(String, f64)>,
}

/// Pure observer folding [`EventRecord`]s into per-minute utilisation buckets.
#[derive(Clone, Debug)]
pub struct FoldState {
    config: FoldConfig,
    samples: BTreeMap<u64, SampleMinuteAccum>,
    run_spans: Vec<RunSpan>,
    wait_spans: Vec<WaitSpan>,
    skipped_lines: u64,
}

impl FoldState {
    pub fn new(config: FoldConfig) -> Self {
        Self {
            config,
            samples: BTreeMap::new(),
            run_spans: Vec::new(),
            wait_spans: Vec::new(),
            skipped_lines: 0,
        }
    }

    #[cfg(test)]
    pub fn unbounded() -> Self {
        Self::new(FoldConfig::unbounded())
    }

    /// Record one malformed or unreadable JSONL line skipped during input reading.
    pub fn record_skipped_line(&mut self) {
        self.skipped_lines = self.skipped_lines.saturating_add(1);
    }

    /// Number of malformed or unreadable JSONL lines skipped during input reading.
    pub fn skipped_lines(&self) -> u64 {
        self.skipped_lines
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
        // Prefer non-reclaimable `daemon_anon_mb` (emitted by live Linux servers) and fall back
        // to legacy/synthetic `daemon_mem_mb` when absent.
        if let Some(mb) = s.daemon_anon_mb.or(s.daemon_mem_mb) {
            acc.daemon_mem_mb_sum += mb as f64;
            acc.daemon_mem_mb_count += 1;
        }
    }

    fn fold_task(&mut self, t: &TaskRecord) {
        let Some((win_lo, win_hi)) = self.config.minute_bounds() else {
            return;
        };

        let run_start = if t.ran {
            t.start_ms.filter(|&s| s > 0).or_else(|| {
                t.duration_ms
                    .filter(|&d| d > 0)
                    .and_then(|dur| Some(t.t.saturating_sub(dur)).filter(|&s| s > 0))
            })
        } else {
            None
        };

        if let Some(start_ms) = run_start
            && let Some(dur_ms) = t.duration_ms.filter(|&d| d > 0)
        {
            let end_ms = start_ms.saturating_add(dur_ms);
            if end_ms > start_ms {
                let lo_min = (start_ms / MINUTE_MS).max(win_lo);
                let hi_min = ((end_ms - 1) / MINUTE_MS).min(win_hi);
                if lo_min <= hi_min {
                    self.run_spans.push(RunSpan {
                        start_ms,
                        end_ms,
                        dur_ms,
                        lo_min,
                        hi_min,
                        peak_mb: t.peak_mb as f64,
                        cpu_ms: t.cpu_ms,
                    });
                }
            }
        }

        let q_end = run_start.unwrap_or_else(|| {
            if t.arrival_ms > 0 && t.wait_ms > 0 {
                t.arrival_ms.saturating_add(t.wait_ms)
            } else {
                t.t
            }
        });
        let arr = if t.arrival_ms > 0 {
            t.arrival_ms
        } else if t.wait_ms > 0 {
            q_end.saturating_sub(t.wait_ms)
        } else {
            0
        };
        let wait_tot: u128 = t
            .wait_by
            .values()
            .copied()
            .filter(|&v| v > 0)
            .map(u128::from)
            .sum();
        if arr > 0 && q_end > arr && wait_tot > 0 {
            let lo_min = (arr / MINUTE_MS).max(win_lo);
            let hi_min = ((q_end - 1) / MINUTE_MS).min(win_hi);
            if lo_min <= hi_min {
                let tot_f = wait_tot as f64;
                let shares: Vec<(String, f64)> = t
                    .wait_by
                    .iter()
                    .filter(|&(_, &ms)| ms > 0)
                    .map(|(cause, &ms)| (cause.clone(), ms as f64 / tot_f))
                    .collect();
                if !shares.is_empty() {
                    self.wait_spans.push(WaitSpan {
                        lo_min,
                        hi_min,
                        shares,
                    });
                }
            }
        }
    }

    /// Materialize the per-minute series for every minute that received at least one `sample`.
    pub fn minute_rows(&self) -> Vec<MinuteRow> {
        if self.samples.is_empty() {
            return Vec::new();
        }
        let sample_minutes: Vec<u64> = self.samples.keys().copied().collect();
        let mut task_acc = vec![TaskMinuteAccum::default(); sample_minutes.len()];

        for span in &self.run_spans {
            let start_idx = sample_minutes.partition_point(|&m| m < span.lo_min);
            let end_idx =
                start_idx + sample_minutes[start_idx..].partition_point(|&m| m <= span.hi_min);
            for idx in start_idx..end_idx {
                let m = sample_minutes[idx];
                let acc = &mut task_acc[idx];
                acc.peak_mb += span.peak_mb;
                acc.ntasks += 1;
                if let Some(cpu_ms) = span.cpu_ms {
                    let m_start = m.saturating_mul(MINUTE_MS);
                    let m_end = m.saturating_add(1).saturating_mul(MINUTE_MS);
                    let overlap = span
                        .end_ms
                        .min(m_end)
                        .saturating_sub(span.start_ms.max(m_start));
                    acc.run_cores += (cpu_ms as f64 / span.dur_ms as f64) * (overlap as f64)
                        / (MINUTE_MS as f64);
                }
            }
        }

        for span in &self.wait_spans {
            let start_idx = sample_minutes.partition_point(|&m| m < span.lo_min);
            let end_idx =
                start_idx + sample_minutes[start_idx..].partition_point(|&m| m <= span.hi_min);
            for acc in &mut task_acc[start_idx..end_idx] {
                for (cause, share) in &span.shares {
                    *acc.cause.entry(cause.clone()).or_insert(0.0) += *share;
                }
            }
        }

        let mut rows = Vec::with_capacity(self.samples.len());
        for ((&minute, s), t) in self.samples.iter().zip(task_acc) {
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
            let daemon_mem_mb = (s.daemon_mem_mb_count > 0)
                .then(|| s.daemon_mem_mb_sum / s.daemon_mem_mb_count as f64);

            let TaskMinuteAccum {
                peak_mb,
                run_cores,
                ntasks,
                cause,
            } = t;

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
                daemon_mem_mb,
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

        let measured_count = minutes.iter().filter(|r| r.mem_ours_mb.is_some()).count();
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
            skipped_lines: self.skipped_lines,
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
    pub daemon_mem_mb: Option<f64>,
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
    pub skipped_lines: u64,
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

fn parse_ascii_digits<T: std::str::FromStr>(s: &str, expected_len: usize) -> Option<T> {
    if s.len() != expected_len || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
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
    if !s.is_ascii() || s.len() < 10 {
        return Err(err());
    }
    let bytes = s.as_bytes();
    if bytes[4] != b'-' || bytes[7] != b'-' {
        return Err(err());
    }
    let year: i64 = parse_ascii_digits(&s[0..4], 4).ok_or_else(err)?;
    let month: u32 = parse_ascii_digits(&s[5..7], 2).ok_or_else(err)?;
    let day: u32 = parse_ascii_digits(&s[8..10], 2).ok_or_else(err)?;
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
        hour = parse_ascii_digits(parts[0], 2).ok_or_else(err)?;
        min = parse_ascii_digits(parts[1], 2).ok_or_else(err)?;
        if hour > 23 || min > 59 {
            return Err(err());
        }
        if parts.len() == 3 {
            let (sec_str, frac_opt) = match parts[2].split_once('.') {
                Some((a, b)) => (a, Some(b)),
                None => (parts[2], None),
            };
            sec = parse_ascii_digits(sec_str, 2).ok_or_else(err)?;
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
    if !tz.is_ascii() {
        return None;
    }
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
    let h: i64 = parse_ascii_digits(h_str, 2)?;
    let m: i64 = parse_ascii_digits(m_str, 2)?;
    if !(0..=23).contains(&h) || !(0..=59).contains(&m) {
        return None;
    }
    Some(sign * (h * 3600 + m * 60))
}

// ---------------------------------------------------------------------------
// Per-key task fold & sizing analysis (`nicely report --tasks`)
// ---------------------------------------------------------------------------

/// Format epoch ms as UTC date `YYYY-MM-DD`.
pub fn format_utc_date(t_ms: u64) -> String {
    let days = (t_ms / 86_400_000) as i64;
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Format epoch ms as UTC `YYYY-MM-DD HH:MM`.
pub fn format_utc_datetime(t_ms: u64) -> String {
    let minute_epoch = t_ms / MINUTE_MS;
    let days = (minute_epoch / 1440) as i64;
    let rem = minute_epoch % 1440;
    let hour = rem / 60;
    let min = rem % 60;
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02} {hour:02}:{min:02}")
}

/// Round `mb` up to the next multiple of 256 MB (minimum 256 MB).
pub fn ceil256(mb: f64) -> usize {
    ((mb.max(1.0) / 256.0).ceil() as usize).saturating_mul(256)
}

/// Match a task key against a glob pattern supporting `*` (0+ chars) and `?` (1 char).
pub fn key_matches_glob(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (None, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_p = Some(pi);
            pi += 1;
            star_t = ti;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_t += 1;
            ti = star_t;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Whether configured `daemon_cgroups` patterns cover BuildKit `app.slice` or non-default globs
/// (as opposed to default `docker.service`-only discovery or an empty/disabled list).
pub fn daemon_cgroups_covers_buildkit(patterns: Option<&[String]>) -> bool {
    let Some(list) = patterns else {
        return false;
    };
    list.iter().any(|p| {
        let has_glob = p.contains('*')
            || p.contains('?')
            || p.contains('[')
            || p.contains("+(")
            || p.contains("!(");
        let has_app_slice_child =
            p.contains("app.slice/") && !p.ends_with("app.slice/docker.service");
        let is_buildkit = p.contains("buildkit") || p.contains("buildx");
        has_glob || has_app_slice_child || is_buildkit
    })
}

/// Configuration for [`TaskFoldState`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskFoldConfig {
    /// Explicit `--since` bound (inclusive, epoch ms). When both `since_ms` and `until_ms` are
    /// `None`, the window defaults to the last 7 days relative to the latest event in the log.
    pub since_ms: Option<u64>,
    /// Explicit `--until` bound (exclusive, epoch ms).
    pub until_ms: Option<u64>,
    /// Minimum clean runs (or solo measured windows for stand-ins) required before judging a key.
    pub min_runs: usize,
    /// Optional `--key` glob filter.
    pub key_glob: Option<String>,
}

impl Default for TaskFoldConfig {
    fn default() -> Self {
        Self {
            since_ms: None,
            until_ms: None,
            min_runs: DEFAULT_MIN_RUNS,
            key_glob: None,
        }
    }
}

#[derive(Clone, Debug)]
struct CompactSample {
    t: u64,
    cpus_nominal: usize,
    mem_budget_mb: usize,
    cores_outside: f64,
    mem_backstop: bool,
    queued: usize,
}

#[derive(Clone, Debug)]
struct SampleInterval {
    lo: u64,
    hi: u64,
    cpus_nominal: usize,
    mem_budget_mb: usize,
    cores_outside: f64,
    mem_backstop: bool,
    queued: usize,
}

#[derive(Clone, Debug)]
struct ServerStartInfo {
    t: u64,
    daemon_cgroups: Option<Vec<String>>,
}

#[derive(Clone, Debug)]
struct CompactTask {
    t: u64,
    task: String,
    cpus_min: usize,
    cpus_max: usize,
    mem_fixed_mb: usize,
    mem_per_worker_mb: usize,
    container_mem_mb: usize,
    container_mem_per_worker_mb: usize,
    est_ms: u64,
    est_mem_mb: Option<usize>,
    hist_peak_mc: Option<u64>,
    mem_budget_mb: Option<usize>,
    width: usize,
    booked_mb: usize,
    start_ms: u64,
    duration_ms: u64,
    peak_mb: u64,
    container_peak_mb: Option<u64>,
    cpu_ms: Option<u64>,
    peak_mc: Option<u64>,
    throttled_usec: Option<u64>,
    unmeasured_explicit: Option<bool>,
    has_any_daemon_field: bool,
    daemon_anon_peak_mb: Option<u64>,
    daemon_shared: Option<usize>,
    exit: Option<i32>,
    oom: bool,
    reclaimed: bool,
}

impl CompactTask {
    fn from_record(t: &TaskRecord) -> Self {
        let width = t.width.unwrap_or(0);
        let client_mem = t.mem_mb.unwrap_or_else(|| {
            t.mem_fixed_mb
                .saturating_add(width.saturating_mul(t.mem_per_worker_mb))
        });
        let booked_mb = client_mem.saturating_add(t.container_mem_host_mb);
        let duration_ms = t.duration_ms.unwrap_or(0);
        let start_ms = t
            .start_ms
            .filter(|&s| s > 0)
            .unwrap_or_else(|| t.t.saturating_sub(duration_ms));
        let has_any_daemon_field = t.daemon_peak_mb.is_some()
            || t.daemon_anon_peak_mb.is_some()
            || t.daemon_shared.is_some()
            || t.daemon_base_mb.is_some()
            || t.daemon_anon_base_mb.is_some();
        Self {
            t: t.t,
            task: t.task.clone(),
            cpus_min: t.cpus_min,
            cpus_max: t.cpus_max,
            mem_fixed_mb: t.mem_fixed_mb,
            mem_per_worker_mb: t.mem_per_worker_mb,
            container_mem_mb: t.container_mem_mb,
            container_mem_per_worker_mb: t.container_mem_per_worker_mb,
            est_ms: t.est_ms,
            est_mem_mb: t.est_mem_mb,
            hist_peak_mc: t.hist_peak_mc,
            mem_budget_mb: t.mem_budget_mb,
            width,
            booked_mb,
            start_ms,
            duration_ms,
            peak_mb: t.peak_mb,
            container_peak_mb: t.container_peak_mb,
            cpu_ms: t.cpu_ms,
            peak_mc: t.peak_mc,
            throttled_usec: t.throttled_usec,
            unmeasured_explicit: t.unmeasured,
            has_any_daemon_field,
            daemon_anon_peak_mb: t.daemon_anon_peak_mb,
            daemon_shared: t.daemon_shared,
            exit: t.exit,
            oom: t.oom,
            reclaimed: t.reclaimed,
        }
    }

    fn is_clean(&self) -> bool {
        self.exit == Some(0) && !self.oom && !self.reclaimed && self.duration_ms >= CLEAN_RUN_MIN_MS
    }

    /// True when `--container-mem*` was declared but containers were not measured inside a Linux
    /// task slice (`container_peak_mb` absent, e.g. unsliced Linux or macOS), so `peak_mb` only
    /// reflects the client process tree and must not be compared against container bookings.
    fn has_unmeasured_container_mem(&self) -> bool {
        (self.container_mem_mb > 0 || self.container_mem_per_worker_mb > 0)
            && self.container_peak_mb.is_none()
    }

    fn is_unmeasured(&self) -> bool {
        match self.unmeasured_explicit {
            Some(b) => b,
            None => {
                self.has_any_daemon_field
                    || (self.cpus_min == self.cpus_max
                        && self.est_ms > 0
                        && self.est_mem_mb.is_none()
                        && self.hist_peak_mc.is_none()
                        && self.mem_fixed_mb >= 1024
                        && self.peak_mb <= 256)
            }
        }
    }

    fn is_history_sized(&self) -> bool {
        if self.is_unmeasured() {
            return false;
        }
        if self.container_mem_mb > 0 || self.container_mem_per_worker_mb > 0 {
            return false;
        }
        if self.mem_fixed_mb == 0 && self.mem_per_worker_mb == 0 {
            return true;
        }
        match self.est_mem_mb {
            Some(est) if self.mem_per_worker_mb > 0 => est >= self.mem_per_worker_mb,
            Some(est) => est >= self.mem_fixed_mb,
            None => false,
        }
    }

    fn booking_signature(&self) -> (usize, usize, usize, usize, usize, usize) {
        (
            self.mem_fixed_mb,
            self.mem_per_worker_mb,
            self.container_mem_mb,
            self.container_mem_per_worker_mb,
            self.cpus_min,
            self.cpus_max,
        )
    }

    fn mem_declaration_signature(&self) -> (usize, usize, usize, usize) {
        (
            self.mem_fixed_mb,
            self.mem_per_worker_mb,
            self.container_mem_mb,
            self.container_mem_per_worker_mb,
        )
    }
}

/// Pure offline observer folding [`EventRecord`]s into per-key sizing analysis (`report --tasks`).
#[derive(Clone, Debug)]
pub struct TaskFoldState {
    config: TaskFoldConfig,
    samples: Vec<CompactSample>,
    server_starts: Vec<ServerStartInfo>,
    tasks: Vec<CompactTask>,
    max_event_t: Option<u64>,
    skipped_lines: u64,
}

impl TaskFoldState {
    pub fn new(config: TaskFoldConfig) -> Self {
        Self {
            config,
            samples: Vec::new(),
            server_starts: Vec::new(),
            tasks: Vec::new(),
            max_event_t: None,
            skipped_lines: 0,
        }
    }

    pub fn record_skipped_line(&mut self) {
        self.skipped_lines = self.skipped_lines.saturating_add(1);
    }

    pub fn skipped_lines(&self) -> u64 {
        self.skipped_lines
    }

    pub fn fold_record(&mut self, record: &EventRecord) {
        let t = record.t_ms();
        self.max_event_t = Some(self.max_event_t.map_or(t, |cur| cur.max(t)));
        match record {
            EventRecord::Sample(s) => self.samples.push(CompactSample {
                t: s.t,
                cpus_nominal: s.cpus_nominal,
                mem_budget_mb: s.mem_budget_mb,
                cores_outside: s.cores_outside,
                mem_backstop: s.mem_backstop,
                queued: s.queued,
            }),
            EventRecord::ServerStart(ServerStartRecord {
                t, daemon_cgroups, ..
            }) => self.server_starts.push(ServerStartInfo {
                t: *t,
                daemon_cgroups: daemon_cgroups.clone(),
            }),
            EventRecord::Task(task) if task.ran => {
                self.tasks.push(CompactTask::from_record(task));
            }
            EventRecord::Task(_)
            | EventRecord::NestedTask(_)
            | EventRecord::RunStart(_)
            | EventRecord::RunFinish(_) => {}
        }
    }

    /// Build the structured per-key tuning report (pure data; no human prose).
    pub fn build_report(&self, host: String, top: usize, all: bool) -> TasksReport {
        let min_runs = self.config.min_runs.max(1);
        let (win_since_opt, win_until_opt) = match (self.config.since_ms, self.config.until_ms) {
            (None, None) => match self.max_event_t {
                Some(max_t) => (
                    Some(max_t.saturating_sub(SEVEN_DAYS_MS)),
                    Some(max_t.saturating_add(1)),
                ),
                None => (None, None),
            },
            (since, until) => (since, until),
        };
        let win_since = win_since_opt.unwrap_or(0);
        let win_until = win_until_opt.unwrap_or(u64::MAX);

        let mut server_starts = self.server_starts.clone();
        server_starts.sort_by_key(|s| s.t);

        let latest_daemon_cgroups = server_starts
            .iter()
            .rev()
            .find(|s| s.t < win_until)
            .and_then(|s| s.daemon_cgroups.clone());
        let latest_covers_buildkit =
            daemon_cgroups_covers_buildkit(latest_daemon_cgroups.as_deref());

        let mut sorted_samples: Vec<&CompactSample> = self
            .samples
            .iter()
            .filter(|s| {
                s.t >= win_since.saturating_sub(60_000) && s.t <= win_until.saturating_add(60_000)
            })
            .collect();
        sorted_samples.sort_by_key(|s| s.t);

        let mut intervals: Vec<SampleInterval> = Vec::with_capacity(sorted_samples.len());
        let mut prev_t: Option<u64> = None;
        let mut in_window_budgets: Vec<f64> = Vec::new();
        let mut in_window_cpus: Vec<f64> = Vec::new();
        let mut obs_start: Option<u64> = None;
        let mut obs_end: Option<u64> = None;

        for s in &sorted_samples {
            let lo = match prev_t {
                Some(p) => p.max(s.t.saturating_sub(SAMPLE_MAX_SPAN_MS)),
                None => s.t.saturating_sub(SAMPLE_DEFAULT_SPAN_MS),
            };
            prev_t = Some(s.t);
            intervals.push(SampleInterval {
                lo,
                hi: s.t,
                cpus_nominal: s.cpus_nominal,
                mem_budget_mb: s.mem_budget_mb,
                cores_outside: s.cores_outside,
                mem_backstop: s.mem_backstop,
                queued: s.queued,
            });
            if s.t >= win_since && s.t < win_until {
                obs_start = Some(obs_start.map_or(s.t, |cur| cur.min(s.t)));
                obs_end = Some(obs_end.map_or(s.t, |cur| cur.max(s.t)));
                if s.mem_budget_mb > 0 {
                    in_window_budgets.push(s.mem_budget_mb as f64);
                }
                if s.cpus_nominal > 0 {
                    in_window_cpus.push(s.cpus_nominal as f64);
                }
            }
        }

        let fallback_budget_mb = if in_window_budgets.is_empty() {
            FALLBACK_MEM_BUDGET_MB
        } else {
            in_window_budgets.sort_by(f64::total_cmp);
            sorted_quantile(&in_window_budgets, 0.5)
        };
        let fallback_cpus_nominal = if in_window_cpus.is_empty() {
            FALLBACK_CPUS_NOMINAL
        } else {
            in_window_cpus.sort_by(f64::total_cmp);
            sorted_quantile(&in_window_cpus, 0.5)
        };

        let mut by_key: BTreeMap<String, Vec<&CompactTask>> = BTreeMap::new();
        let mut total_runs: usize = 0;
        let mut max_task_dur_ms: u64 = 0;

        for task in &self.tasks {
            if task.t < win_since || task.t >= win_until {
                continue;
            }
            if let Some(ref pat) = self.config.key_glob
                && !key_matches_glob(pat, &task.task)
            {
                continue;
            }
            let t_lo = task.start_ms.max(win_since);
            obs_start = Some(obs_start.map_or(t_lo, |cur| cur.min(t_lo)));
            obs_end = Some(obs_end.map_or(task.t, |cur| cur.max(task.t)));
            max_task_dur_ms = max_task_dur_ms.max(task.duration_ms);
            total_runs += 1;
            by_key.entry(task.task.clone()).or_default().push(task);
        }

        let window_hours = match (obs_start, obs_end) {
            (Some(lo), Some(hi)) if hi > lo => (hi - lo) as f64 / 3_600_000.0,
            _ if max_task_dur_ms > 0 => max_task_dur_ms as f64 / 3_600_000.0,
            _ => 0.0,
        };
        let week_scale = if window_hours > 0.0 {
            HOURS_PER_WEEK / window_hours
        } else {
            0.0
        };

        let mut summaries: Vec<TaskSummary> = Vec::with_capacity(by_key.len());
        for (task_key, mut runs) in by_key {
            runs.sort_by_key(|r| (r.start_ms, r.t));
            summaries.push(analyze_key(
                task_key,
                &runs,
                &intervals,
                &server_starts,
                fallback_budget_mb,
                fallback_cpus_nominal,
                min_runs,
                week_scale,
            ));
        }

        // Canonical ranking: unresolved OOM kills first, then descending score, then descending
        // booked-while-queued, then alphabetical task key.
        summaries.sort_by(|a, b| {
            (b.unresolved_oom_count > 0 && b.gates.under_mem)
                .cmp(&(a.unresolved_oom_count > 0 && a.gates.under_mem))
                .then_with(|| b.score.total_cmp(&a.score))
                .then_with(|| {
                    b.booked_queued_gbh_per_week
                        .total_cmp(&a.booked_queued_gbh_per_week)
                })
                .then_with(|| a.task.cmp(&b.task))
        });

        let worth_tuning_count = summaries.iter().filter(|t| t.is_worth_tuning()).count();
        let throttled_count = summaries.iter().filter(|t| t.gates.throttled).count();
        let hold_count = summaries.iter().filter(|t| t.gates.hold).count();
        let unresolved_oom_count: usize = summaries
            .iter()
            .filter(|t| t.gates.under_mem)
            .map(|t| t.unresolved_oom_count)
            .sum();

        let total_booked_queued_gbh_per_week: f64 =
            summaries.iter().map(|t| t.booked_queued_gbh_per_week).sum();
        let unmeasured_booked_queued_gbh_per_week: f64 = summaries
            .iter()
            .filter(|t| t.unmeasured)
            .map(|t| t.booked_queued_gbh_per_week)
            .sum();
        let still_unmeasured_booked_queued_gbh_per_week: f64 = summaries
            .iter()
            .filter(|t| t.unmeasured && t.gates.hold)
            .map(|t| t.booked_queued_gbh_per_week)
            .sum();

        let any_under_mem = summaries.iter().any(|t| t.gates.under_mem);
        let top_worth_tuning = summaries.iter().find(|t| t.is_worth_tuning());
        let small_savings = top_worth_tuning
            .is_some_and(|t| t.frees_gbh_per_week < 1.0 && t.frees_coreh_per_week < 1.0)
            && !any_under_mem
            && unresolved_oom_count == 0;

        TasksReport {
            schema: 1,
            host,
            window: TasksWindow {
                since_ms: win_since_opt,
                until_ms: win_until_opt,
                first_event_ms: obs_start,
                last_event_ms: obs_end,
                first_event_utc: obs_start.map(|t| format_minute_utc(t / MINUTE_MS)),
                last_event_utc: obs_end.map(|t| format_minute_utc(t / MINUTE_MS)),
                hours: window_hours,
            },
            config: TasksReportConfig {
                min_runs,
                top,
                all,
                key_filter: self.config.key_glob.clone(),
            },
            daemon_cgroups: latest_daemon_cgroups,
            daemon_cgroups_covers_buildkit: latest_covers_buildkit,
            skipped_lines: self.skipped_lines,
            summary: TasksSummary {
                task_count: summaries.len(),
                run_count: total_runs,
                worth_tuning_count,
                throttled_count,
                hold_count,
                unresolved_oom_count,
                total_booked_queued_gbh_per_week,
                unmeasured_booked_queued_gbh_per_week,
                still_unmeasured_booked_queued_gbh_per_week,
                small_savings,
            },
            tasks: summaries,
        }
    }
}

struct RunOverlap {
    has_mem_backstop: bool,
    has_outside_load: bool,
    queued_overlap_ms: u64,
    budget_mb: f64,
    cpus_nominal: f64,
}

fn compute_run_overlap(
    start: u64,
    duration_ms: u64,
    task_budget_mb: Option<usize>,
    intervals: &[SampleInterval],
    fallback_budget_mb: f64,
    fallback_cpus_nominal: f64,
) -> RunOverlap {
    let end = start.saturating_add(duration_ms);
    let mut has_mem_backstop = false;
    let mut has_outside_load = false;
    let mut queued_overlap_ms: u64 = 0;
    let mut budget_sum = 0.0;
    let mut budget_count = 0usize;
    let mut cpus_sum = 0.0;
    let mut cpus_count = 0usize;

    let first_idx = intervals.partition_point(|s| s.hi <= start);
    for s in &intervals[first_idx..] {
        if s.lo >= end && (duration_ms > 0 || s.lo > start) {
            break;
        }
        let overlaps = if duration_ms == 0 {
            s.lo <= start && start <= s.hi
        } else {
            s.lo < end && s.hi > start
        };
        if !overlaps {
            continue;
        }
        if s.mem_backstop {
            has_mem_backstop = true;
        }
        let s_cpus = if s.cpus_nominal > 0 {
            s.cpus_nominal
        } else {
            fallback_cpus_nominal.round() as usize
        };
        let outside_limit = (s_cpus / 8).max(1) as f64;
        if s.cores_outside > outside_limit {
            has_outside_load = true;
        }
        if s.queued > 0 && duration_ms > 0 {
            let ov = end.min(s.hi).saturating_sub(start.max(s.lo));
            queued_overlap_ms = queued_overlap_ms.saturating_add(ov);
        }
        if s.mem_budget_mb > 0 {
            budget_sum += s.mem_budget_mb as f64;
            budget_count += 1;
        }
        if s.cpus_nominal > 0 {
            cpus_sum += s.cpus_nominal as f64;
            cpus_count += 1;
        }
    }

    let budget_mb = if budget_count > 0 {
        budget_sum / budget_count as f64
    } else if let Some(b) = task_budget_mb.filter(|&b| b > 0) {
        b as f64
    } else {
        fallback_budget_mb
    };
    let cpus_nominal = if cpus_count > 0 {
        cpus_sum / cpus_count as f64
    } else {
        fallback_cpus_nominal
    };

    RunOverlap {
        has_mem_backstop,
        has_outside_load,
        queued_overlap_ms: queued_overlap_ms.min(duration_ms),
        budget_mb,
        cpus_nominal,
    }
}

#[allow(clippy::too_many_arguments)]
fn analyze_key(
    task: String,
    runs: &[&CompactTask],
    intervals: &[SampleInterval],
    server_starts: &[ServerStartInfo],
    fallback_budget_mb: f64,
    fallback_cpus_nominal: f64,
    min_runs: usize,
    week_scale: f64,
) -> TaskSummary {
    let latest = *runs.last().expect("key has at least one run");
    let latest_mem_decl = latest.mem_declaration_signature();
    let key_unmeasured = latest.is_unmeasured();
    let key_history_sized = latest.is_history_sized();

    // Detect declared/fixed booking changes inside the window.
    let mut last_booking_change_t: Option<u64> = None;
    for pair in runs.windows(2) {
        let prev = pair[0];
        let cur = pair[1];
        if prev.booking_signature() != cur.booking_signature() {
            let both_history_same_cpus = prev.is_history_sized()
                && cur.is_history_sized()
                && prev.cpus_min == cur.cpus_min
                && prev.cpus_max == cur.cpus_max;
            if !both_history_same_cpus {
                last_booking_change_t = Some(cur.t);
            }
        }
    }
    let booking_changed_date = last_booking_change_t.map(format_utc_date);

    let oom_count = runs.iter().filter(|r| r.oom).count();
    let last_clean_t = runs.iter().filter(|r| r.is_clean()).map(|r| r.t).max();
    let unresolved_oom_count = runs
        .iter()
        .filter(|r| r.oom && last_clean_t.is_none_or(|ct| r.t > ct))
        .count();

    let mut clean_runs = 0usize;
    let mut mem_obs: Vec<u64> = Vec::new();
    let mut max_per_run_deficit: usize = 0;
    let mut solo_windows = 0usize;
    let mut solo_windows_uncovered = 0usize;
    let mut shared_windows = 0usize;
    let mut cpu_peaks: Vec<f64> = Vec::new();
    let mut cpu_widths: Vec<f64> = Vec::new();
    let mut throttle_utils: Vec<f64> = Vec::new();
    let mut throttle_ratios: Vec<f64> = Vec::new();
    let mut throttle_widths: Vec<f64> = Vec::new();
    let mut throttle_pinned_count = 0usize;
    let mut throttled_hours = 0.0_f64;

    let mut overlaps: Vec<RunOverlap> = Vec::with_capacity(runs.len());

    for &r in runs {
        let ov = compute_run_overlap(
            r.start_ms,
            r.duration_ms,
            r.mem_budget_mb,
            intervals,
            fallback_budget_mb,
            fallback_cpus_nominal,
        );
        let clean = r.is_clean();
        if clean {
            clean_runs += 1;
        }

        // Active server_start for this run.
        let ss_ref_t = if r.start_ms > 0 { r.start_ms } else { r.t };
        let ss_idx = server_starts.partition_point(|s| s.t <= ss_ref_t);
        let ss_covers_buildkit = if ss_idx > 0 {
            daemon_cgroups_covers_buildkit(server_starts[ss_idx - 1].daemon_cgroups.as_deref())
        } else {
            false
        };

        if clean {
            if key_unmeasured {
                if r.daemon_shared.is_some_and(|d| d > 1) {
                    shared_windows += 1;
                } else if r.daemon_shared == Some(1)
                    && let Some(anon_mb) = r.daemon_anon_peak_mb
                {
                    if ss_covers_buildkit && !ov.has_mem_backstop {
                        solo_windows += 1;
                        mem_obs.push(anon_mb);
                        if r.mem_declaration_signature() == latest_mem_decl {
                            max_per_run_deficit = max_per_run_deficit
                                .max((anon_mb as usize).saturating_sub(r.booked_mb));
                        }
                    } else if !ss_covers_buildkit {
                        solo_windows_uncovered += 1;
                    }
                }
            } else if !r.is_unmeasured() {
                if !ov.has_mem_backstop && !r.has_unmeasured_container_mem() {
                    mem_obs.push(r.peak_mb);
                    if r.mem_declaration_signature() == latest_mem_decl {
                        max_per_run_deficit = max_per_run_deficit
                            .max((r.peak_mb as usize).saturating_sub(r.booked_mb));
                    }
                }
                if r.duration_ms >= CPU_EVIDENCE_MIN_MS
                    && !ov.has_outside_load
                    && let Some(peak_mc) = r.peak_mc
                {
                    cpu_peaks.push(peak_mc as f64 / 1000.0);
                    cpu_widths.push(r.width as f64);
                }
                if r.width > 0
                    && let Some(cpu_ms) = r.cpu_ms
                    && let Some(t_usec) = r.throttled_usec
                {
                    let denom_ms = r.width as f64 * r.duration_ms as f64;
                    let util = cpu_ms as f64 / denom_ms;
                    let ratio = t_usec as f64 / (denom_ms * 1000.0);
                    throttle_utils.push(util);
                    throttle_ratios.push(ratio);
                    throttle_widths.push(r.width as f64);
                    if r.cpus_max > 0 && r.width >= r.cpus_max {
                        throttle_pinned_count += 1;
                    }
                    throttled_hours += t_usec as f64 / 3_600_000_000.0;
                }
            }
        }

        overlaps.push(ov);
    }

    // Representative current booking & width.
    let booked_mb = if latest.mem_per_worker_mb == 0 && latest.container_mem_per_worker_mb == 0 {
        latest.booked_mb
    } else {
        let mut latest_booked: Vec<f64> = runs
            .iter()
            .filter(|r| r.mem_declaration_signature() == latest_mem_decl)
            .map(|r| r.booked_mb as f64)
            .collect();
        if latest_booked.is_empty() {
            latest.booked_mb
        } else {
            latest_booked.sort_by(f64::total_cmp);
            sorted_quantile(&latest_booked, 0.5).round() as usize
        }
    };

    let median_width = if !cpu_widths.is_empty() {
        cpu_widths.sort_by(f64::total_cmp);
        sorted_quantile(&cpu_widths, 0.5).round() as usize
    } else {
        let mut all_widths: Vec<f64> = runs.iter().map(|r| r.width as f64).collect();
        all_widths.sort_by(f64::total_cmp);
        sorted_quantile(&all_widths, 0.5).round() as usize
    };
    let cpus_max = latest.cpus_max;

    let mem_evidence_runs = mem_obs.len();
    let cpu_evidence_runs = cpu_peaks.len();
    let throttle_evidence_runs = throttle_ratios.len();

    let max_obs_mb = mem_obs.iter().copied().max();
    let need_mem_mb = max_obs_mb.map(|m| ceil256(m as f64 * HEADROOM));

    let p90_peak_cores = if cpu_peaks.is_empty() {
        None
    } else {
        cpu_peaks.sort_by(f64::total_cmp);
        Some(sorted_quantile(&cpu_peaks, 0.9))
    };
    let need_cores = p90_peak_cores.map(|p90| ((p90 * HEADROOM).ceil() as usize).max(1));

    let median_cpu_util = if throttle_utils.is_empty() {
        None
    } else {
        throttle_utils.sort_by(f64::total_cmp);
        Some(sorted_quantile(&throttle_utils, 0.5))
    };
    let median_throttle_ratio = if throttle_ratios.is_empty() {
        None
    } else {
        throttle_ratios.sort_by(f64::total_cmp);
        Some(sorted_quantile(&throttle_ratios, 0.5))
    };
    let throttle_median_width = if throttle_widths.is_empty() {
        median_width
    } else {
        throttle_widths.sort_by(f64::total_cmp);
        sorted_quantile(&throttle_widths, 0.5).round() as usize
    };

    // Materiality gates.
    let is_per_worker_mem = latest.mem_per_worker_mb > 0 || latest.container_mem_per_worker_mb > 0;
    let exceeds_booked = if is_per_worker_mem {
        max_per_run_deficit >= MEM_DELTA_FLOOR_MB
    } else {
        max_obs_mb.is_some_and(|obs| obs as usize >= booked_mb.saturating_add(MEM_DELTA_FLOOR_MB))
    };
    let under_mem_oom = runs.len() >= min_runs && unresolved_oom_count > 0;
    let page_cache_caveat =
        !key_unmeasured && key_history_sized && mem_evidence_runs >= min_runs && exceeds_booked;
    let under_mem_obs = mem_evidence_runs >= min_runs && exceeds_booked && !page_cache_caveat;
    let under_mem = under_mem_oom || under_mem_obs;

    let over_mem = !under_mem
        && mem_evidence_runs >= min_runs
        && need_mem_mb.is_some_and(|need| {
            booked_mb as f64 >= OVER_MEM_RATIO * need as f64
                && booked_mb >= need.saturating_add(MEM_DELTA_FLOOR_MB)
        });

    let over_cpu = !key_unmeasured
        && cpu_evidence_runs >= min_runs
        && need_cores.is_some_and(|need| {
            median_width >= OVER_CPU_RATIO.saturating_mul(need)
                && median_width >= need.saturating_add(OVER_CPU_DELTA_FLOOR)
        });

    let throttled = !key_unmeasured
        && throttle_evidence_runs >= min_runs
        && median_cpu_util.is_some_and(|u| u >= THROTTLE_MIN_UTIL)
        && cpus_max > 0
        && throttle_median_width >= cpus_max
        && throttle_pinned_count * 2 >= throttle_evidence_runs
        && median_throttle_ratio.is_some_and(|r| r >= THROTTLE_MIN_RATIO);

    let hold = if key_unmeasured {
        solo_windows < min_runs
    } else {
        clean_runs < min_runs && !under_mem_oom
    };

    let gates = TaskGates {
        over_mem,
        over_cpu,
        under_mem,
        throttled,
        hold,
    };

    // Internal machine-hours ranking & per-week savings.
    let mem_excess_mb = if over_mem {
        booked_mb.saturating_sub(need_mem_mb.unwrap_or(0)) as f64
    } else {
        0.0
    };

    let mut q_mh = 0.0_f64;
    let mut all_mh = 0.0_f64;
    let mut kill_mh = 0.0_f64;
    let mut under_mh = 0.0_f64;
    let mut frees_gbh_total = 0.0_f64;
    let mut frees_coreh_total = 0.0_f64;
    let mut booked_queued_gbh_total = 0.0_f64;
    let mut total_run_hours = 0.0_f64;
    let mut total_q_hours = 0.0_f64;

    for (&r, ov) in runs.iter().zip(&overlaps) {
        let run_hours = r.duration_ms as f64 / 3_600_000.0;
        let q_hours = ov.queued_overlap_ms as f64 / 3_600_000.0;
        total_run_hours += run_hours;
        total_q_hours += q_hours;

        let mem_term = if over_mem {
            mem_excess_mb / ov.budget_mb
        } else {
            0.0
        };
        let cpu_excess_cores = if over_cpu {
            r.width.saturating_sub(need_cores.unwrap_or(0)) as f64
        } else {
            0.0
        };
        let cpu_term = if over_cpu {
            cpu_excess_cores / ov.cpus_nominal
        } else {
            0.0
        };
        let excess = mem_term + cpu_term;
        q_mh += excess * q_hours;
        all_mh += excess * run_hours;

        if under_mem_oom && r.oom && last_clean_t.is_none_or(|ct| r.t > ct) {
            kill_mh += (r.booked_mb as f64 / ov.budget_mb) * run_hours * 2.0;
        }
        if under_mem_obs && r.mem_declaration_signature() == latest_mem_decl {
            let obs_r = if key_unmeasured {
                r.daemon_anon_peak_mb.unwrap_or(0)
            } else {
                r.peak_mb
            };
            let deficit = (obs_r as f64 - r.booked_mb as f64).max(0.0);
            under_mh += (deficit / ov.budget_mb) * run_hours;
        }

        frees_gbh_total += (mem_excess_mb / MIB_PER_GIB) * q_hours;
        frees_coreh_total += cpu_excess_cores * q_hours;
        booked_queued_gbh_total += (r.booked_mb as f64 / MIB_PER_GIB) * q_hours;
    }

    let score = q_mh + 0.1 * all_mh + kill_mh + under_mh;
    let frees_gbh_per_week = frees_gbh_total * week_scale;
    let frees_coreh_per_week = frees_coreh_total * week_scale;
    let booked_queued_gbh_per_week = booked_queued_gbh_total * week_scale;

    let mem_flag_kind = if latest.mem_fixed_mb > 0
        && latest.mem_per_worker_mb == 0
        && latest.container_mem_mb == 0
        && latest.container_mem_per_worker_mb == 0
        && !key_history_sized
    {
        MemFlagKind::Mem
    } else if latest.container_mem_mb > 0
        && latest.container_peak_mb.is_some()
        && latest.mem_fixed_mb == 0
        && latest.mem_per_worker_mb == 0
        && latest.container_mem_per_worker_mb == 0
    {
        MemFlagKind::ContainerMem
    } else {
        MemFlagKind::Bench
    };

    let suggested_mem_mb = if under_mem_oom {
        let base =
            (booked_mb as f64 * OVER_MEM_RATIO).max(max_obs_mb.unwrap_or(0) as f64 * HEADROOM);
        (booked_mb > 0).then(|| ceil256(base))
    } else if over_mem || under_mem_obs {
        need_mem_mb
    } else {
        None
    };

    let hold_reason = if hold {
        if key_unmeasured {
            Some(HoldReason::StandIn {
                booked_mb,
                solo_windows,
                min_runs,
            })
        } else {
            Some(HoldReason::ThinHistory {
                clean_runs,
                min_runs,
            })
        }
    } else {
        None
    };

    TaskSummary {
        task,
        runs: runs.len(),
        clean_runs,
        mem_evidence_runs,
        cpu_evidence_runs,
        throttle_evidence_runs,
        unmeasured: key_unmeasured,
        history_sized: key_history_sized,
        solo_windows,
        solo_windows_uncovered,
        shared_windows,
        booked_mb,
        max_obs_mb,
        need_mem_mb,
        suggested_mem_mb,
        mem_flag_kind,
        median_width,
        throttle_width: throttle_median_width,
        cpus_max,
        p90_peak_cores,
        need_cores,
        median_cpu_util,
        median_throttle_ratio,
        throttled_hours,
        oom_count,
        unresolved_oom_count,
        booking_changed_date,
        page_cache_caveat,
        gates,
        hold_reason,
        q_mh,
        all_mh,
        kill_mh,
        under_mh,
        score,
        frees_gbh_per_week,
        frees_coreh_per_week,
        booked_queued_gbh_per_week,
        run_hours: total_run_hours,
        queued_overlap_hours: total_q_hours,
    }
}

/// Which memory flag adjustment applies when tuning memory on a task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemFlagKind {
    Mem,
    ContainerMem,
    Bench,
}

/// Why a key is held in `Cannot judge yet`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HoldReason {
    StandIn {
        booked_mb: usize,
        solo_windows: usize,
        min_runs: usize,
    },
    ThinHistory {
        clean_runs: usize,
        min_runs: usize,
    },
}

/// Materiality gate verdicts for one task key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct TaskGates {
    pub over_mem: bool,
    pub over_cpu: bool,
    pub under_mem: bool,
    pub throttled: bool,
    pub hold: bool,
}

/// Complete folded analysis for a single task key.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct TaskSummary {
    pub task: String,
    pub runs: usize,
    pub clean_runs: usize,
    pub mem_evidence_runs: usize,
    pub cpu_evidence_runs: usize,
    pub throttle_evidence_runs: usize,
    pub unmeasured: bool,
    pub history_sized: bool,
    pub solo_windows: usize,
    pub solo_windows_uncovered: usize,
    pub shared_windows: usize,
    pub booked_mb: usize,
    pub max_obs_mb: Option<u64>,
    pub need_mem_mb: Option<usize>,
    pub suggested_mem_mb: Option<usize>,
    pub mem_flag_kind: MemFlagKind,
    pub median_width: usize,
    pub throttle_width: usize,
    pub cpus_max: usize,
    pub p90_peak_cores: Option<f64>,
    pub need_cores: Option<usize>,
    pub median_cpu_util: Option<f64>,
    pub median_throttle_ratio: Option<f64>,
    pub throttled_hours: f64,
    pub oom_count: usize,
    pub unresolved_oom_count: usize,
    pub booking_changed_date: Option<String>,
    pub page_cache_caveat: bool,
    pub gates: TaskGates,
    pub hold_reason: Option<HoldReason>,
    pub q_mh: f64,
    pub all_mh: f64,
    pub kill_mh: f64,
    pub under_mh: f64,
    pub score: f64,
    pub frees_gbh_per_week: f64,
    pub frees_coreh_per_week: f64,
    pub booked_queued_gbh_per_week: f64,
    pub run_hours: f64,
    pub queued_overlap_hours: f64,
}

impl TaskSummary {
    /// Whether this key belongs in the `Worth tuning` section.
    pub fn is_worth_tuning(&self) -> bool {
        self.gates.over_mem || self.gates.over_cpu || self.gates.under_mem
    }

    /// Whether a held key has material queued impact for the default `Cannot judge yet` list.
    pub fn has_material_hold_impact(&self) -> bool {
        self.gates.hold && self.booked_queued_gbh_per_week >= HOLD_MATERIAL_GBH_PER_WEEK
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct TasksWindow {
    pub since_ms: Option<u64>,
    pub until_ms: Option<u64>,
    pub first_event_ms: Option<u64>,
    pub last_event_ms: Option<u64>,
    pub first_event_utc: Option<String>,
    pub last_event_utc: Option<String>,
    pub hours: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct TasksReportConfig {
    pub min_runs: usize,
    pub top: usize,
    pub all: bool,
    pub key_filter: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct TasksSummary {
    pub task_count: usize,
    pub run_count: usize,
    pub worth_tuning_count: usize,
    pub throttled_count: usize,
    pub hold_count: usize,
    pub unresolved_oom_count: usize,
    pub total_booked_queued_gbh_per_week: f64,
    pub unmeasured_booked_queued_gbh_per_week: f64,
    pub still_unmeasured_booked_queued_gbh_per_week: f64,
    pub small_savings: bool,
}

/// Complete structured per-task report emitted by `nicely report --tasks`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct TasksReport {
    pub schema: u32,
    pub host: String,
    pub window: TasksWindow,
    pub config: TasksReportConfig,
    pub daemon_cgroups: Option<Vec<String>>,
    pub daemon_cgroups_covers_buildkit: bool,
    pub skipped_lines: u64,
    pub summary: TasksSummary,
    pub tasks: Vec<TaskSummary>,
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
            daemon_mem_mb: None,
            container_budget_mb: None,
            container_reserved_mb: None,
            container_vm_mem_mb: None,
            daemon_anon_mb: None,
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
            unmeasured: None,
            daemon_peak_mb: None,
            daemon_anon_peak_mb: None,
            daemon_shared: None,
            daemon_base_mb: None,
            daemon_anon_base_mb: None,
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
        // Exercises per-minute utilisation folding, using SampleRecord.daemon_mem_mb on minute 1000.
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
        fold.fold_record(&EventRecord::Task(Box::new(t1)));
        fold.fold_record(&EventRecord::Task(Box::new(t2)));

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
        assert!(report.minutes[0].mem_ours_mb.is_some());
        assert!((report.minutes[0].mem_inslice - 2_304.0 / 18_432.0).abs() < 1e-9);
        assert!((report.minutes[0].mem_real - (2_304.0 + 1_152.0) / 18_432.0).abs() < 1e-9);
        assert!(report.minutes[1].mem_ours_mb.is_none());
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
        let parsed: EventRecord = serde_json::from_str(&nested_val.to_string()).unwrap();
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
        // Non-ASCII bytes at slice boundaries and signed digit fields must return Err, never panic.
        for bad in [
            "2026-12-0é",
            "2026-12-08T12:00+0é0",
            "2026-12-08T12:00:00+00é",
            "éééé-12-08",
            "+026-12-08",
            "2026-+2-08",
            "2026-12-+8",
            "2026-12-08T+1:00Z",
        ] {
            assert!(
                parse_iso_utc_ms(bad).is_err(),
                "expected Err for invalid timestamp {bad:?}"
            );
        }
    }

    #[test]
    fn legacy_task_without_arrival_ms_attributes_wait_cause_from_wait_ms() {
        let t0 = 4_000 * MINUTE_MS;
        let mut fold = FoldState::unbounded();
        fold.fold_record(&EventRecord::Sample(base_sample(t0, 1)));
        let mut legacy = base_task(
            t0 + 50_000,
            0, // arrival_ms absent on v0.4/v0.5 logs
            t0 + 40_000,
            10_000,
            2_048,
            5_000,
            &[("mem", 30_000), ("cpu", 10_000)],
        );
        legacy.wait_ms = 40_000;
        fold.fold_record(&EventRecord::Task(Box::new(legacy)));
        let rows = fold.minute_rows();
        assert_eq!(rows.len(), 1);
        assert!((rows[0].cause["mem"] - 0.75).abs() < 1e-9);
        assert!((rows[0].cause["cpu"] - 0.25).abs() < 1e-9);
    }

    #[test]
    fn prefers_daemon_anon_mb_over_daemon_mem_mb() {
        let t0 = 5_000 * MINUTE_MS;
        let mut fold = FoldState::unbounded();

        // Minute 5000: only daemon_anon_mb set (live Linux server output).
        let mut s0 = base_sample(t0, 1);
        s0.daemon_anon_mb = Some(2_304);
        fold.fold_record(&EventRecord::Sample(s0));

        // Minute 5001: both daemon_anon_mb and daemon_mem_mb set; prefers non-reclaimable anon.
        let mut s1 = base_sample(t0 + MINUTE_MS, 1);
        s1.daemon_anon_mb = Some(1_152);
        s1.daemon_mem_mb = Some(9_216);
        fold.fold_record(&EventRecord::Sample(s1));

        // Minute 5002: only legacy/synthetic daemon_mem_mb set; falls back to it.
        let mut s2 = base_sample(t0 + 2 * MINUTE_MS, 1);
        s2.daemon_mem_mb = Some(4_608);
        fold.fold_record(&EventRecord::Sample(s2));

        let rows = fold.minute_rows();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].daemon_mem_mb, Some(2_304.0));
        assert!((rows[0].mem_real - 2_304.0 / 18_432.0).abs() < 1e-9);
        assert_eq!(rows[1].daemon_mem_mb, Some(1_152.0));
        assert!((rows[1].mem_real - 1_152.0 / 18_432.0).abs() < 1e-9);
        assert_eq!(rows[2].daemon_mem_mb, Some(4_608.0));
        assert!((rows[2].mem_real - 4_608.0 / 18_432.0).abs() < 1e-9);
    }

    #[test]
    fn extreme_task_timestamps_and_ntp_forward_jump_stay_bounded_to_sample_minutes() {
        let t0 = 6_000 * MINUTE_MS;
        let mut fold = FoldState::unbounded();
        fold.fold_record(&EventRecord::Sample(base_sample(t0 + 10_000, 1)));
        fold.fold_record(&EventRecord::Sample(base_sample(
            t0 + MINUTE_MS + 10_000,
            1,
        )));

        // 1. Crafted running task with duration_ms = u64::MAX must not OOM or hang.
        let extreme_run = base_task(u64::MAX, t0, 1, u64::MAX, 1_024, 60_000, &[]);
        fold.fold_record(&EventRecord::Task(Box::new(extreme_run)));

        // 2. Unrun task with NTP forward jump in `t` must anchor `q_end` to `arrival_ms + wait_ms`
        //    so wait attribution stays in minute 6000 and does not leak into minute 6001.
        let mut ntp_unrun = base_task(u64::MAX, t0 + 5_000, 0, 0, 0, 0, &[("mem", 5_000)]);
        ntp_unrun.ran = false;
        ntp_unrun.start_ms = None;
        ntp_unrun.duration_ms = None;
        ntp_unrun.wait_ms = 5_000;
        fold.fold_record(&EventRecord::Task(Box::new(ntp_unrun)));

        // 3. Unrun task without arrival_ms/wait_ms anchor whose wait_by spans to u64::MAX must
        //    still stay bounded to sampled minutes and finish instantaneously.
        let mut fallback_unrun = base_task(u64::MAX, t0 + 5_000, 0, 0, 0, 0, &[("cpu", 5_000)]);
        fallback_unrun.ran = false;
        fallback_unrun.start_ms = None;
        fallback_unrun.duration_ms = None;
        fallback_unrun.wait_ms = 0;
        fold.fold_record(&EventRecord::Task(Box::new(fallback_unrun)));

        // Memory stays O(sampled minutes + tasks), never proportional to the timestamp span.
        assert_eq!(fold.samples.len(), 2);
        assert_eq!(fold.run_spans.len(), 1);
        assert_eq!(fold.wait_spans.len(), 2);

        let rows = fold.minute_rows();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].ntasks, 1);
        assert_eq!(rows[1].ntasks, 1);
        // NTP-anchored unrun task attributes "mem" only to minute 6000, not minute 6001.
        assert!((rows[0].cause["mem"] - 1.0).abs() < 1e-9);
        assert!(!rows[1].cause.contains_key("mem"));
        // Fallback unrun task (wait_ms == 0) spans to t.t = u64::MAX, hitting both sampled minutes.
        assert!((rows[0].cause["cpu"] - 1.0).abs() < 1e-9);
        assert!((rows[1].cause["cpu"] - 1.0).abs() < 1e-9);
    }

    #[test]
    fn exact_minute_boundary_end_and_wait_end_do_not_bleed_into_next_minute() {
        let t0 = 9_000 * MINUTE_MS;
        let mut fold = FoldState::unbounded();
        fold.fold_record(&EventRecord::Sample(base_sample(t0 + 10_000, 1)));
        fold.fold_record(&EventRecord::Sample(base_sample(
            t0 + MINUTE_MS + 10_000,
            1,
        )));
        fold.fold_record(&EventRecord::Sample(base_sample(
            t0 + 2 * MINUTE_MS + 10_000,
            1,
        )));

        // Queued during exact half-open minute [t0, t0 + MINUTE_MS), then ran during exact
        // half-open minute [t0 + MINUTE_MS, t0 + 2 * MINUTE_MS).
        let task = base_task(
            t0 + 2 * MINUTE_MS,
            t0,
            t0 + MINUTE_MS,
            MINUTE_MS,
            2_048,
            MINUTE_MS,
            &[("mem", MINUTE_MS)],
        );
        fold.fold_record(&EventRecord::Task(Box::new(task)));

        let rows = fold.minute_rows();
        assert_eq!(rows.len(), 3);
        // Minute 0: wait attribution only, not running.
        assert_eq!(rows[0].ntasks, 0);
        assert!((rows[0].cause["mem"] - 1.0).abs() < 1e-9);
        // Minute 1: running only, no wait attribution bleeding from q_end == t0 + MINUTE_MS.
        assert_eq!(rows[1].ntasks, 1);
        assert!((rows[1].mem_inslice - 2_048.0 / 18_432.0).abs() < 1e-9);
        assert!((rows[1].cpu_runmean - 1.0 / 32.0).abs() < 1e-9);
        assert!(rows[1].cause.is_empty());
        // Minute 2: neither waiting nor running bleeding from end == t0 + 2 * MINUTE_MS.
        assert_eq!(rows[2].ntasks, 0);
        assert_eq!(rows[2].mem_inslice, 0.0);
        assert!(rows[2].cause.is_empty());
    }

    #[test]
    fn pre45_legacy_task_without_start_ms_reconstructs_run_and_wait_spans() {
        let t0 = 7_000 * MINUTE_MS;
        let mut fold = FoldState::unbounded();
        fold.fold_record(&EventRecord::Sample(base_sample(t0 + 10_000, 1)));

        let mut legacy = base_task(
            t0 + 50_000,
            0, // pre-#45: arrival_ms absent
            0, // overwritten to None below
            20_000,
            2_048,
            40_000,
            &[("mem", 10_000)],
        );
        legacy.start_ms = None;
        legacy.wait_ms = 10_000;
        fold.fold_record(&EventRecord::Task(Box::new(legacy)));

        let rows = fold.minute_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ntasks, 1);
        assert!((rows[0].mem_inslice - 2_048.0 / 18_432.0).abs() < 1e-9);
        // cpu_ms=40_000 over dur=20_000 -> 2 cores for 20s / 60s = 2/3 core / 32 nominal.
        assert!((rows[0].cpu_runmean - (2.0 / 3.0) / 32.0).abs() < 1e-9);
        // Wait span reconstructed as [q_end - wait_ms, q_end] = [t0 + 20_000, t0 + 30_000].
        assert!((rows[0].cause["mem"] - 1.0).abs() < 1e-9);
    }

    #[test]
    fn wait_by_values_summing_past_u64_max_do_not_overflow() {
        let t0 = 8_000 * MINUTE_MS;
        let mut fold = FoldState::unbounded();
        fold.fold_record(&EventRecord::Sample(base_sample(t0 + 10_000, 1)));

        let task = base_task(
            t0 + 50_000,
            t0 + 10_000,
            t0 + 40_000,
            10_000,
            1_024,
            5_000,
            &[("cpu", u64::MAX), ("mem", u64::MAX)],
        );
        fold.fold_record(&EventRecord::Task(Box::new(task)));

        let rows = fold.minute_rows();
        assert_eq!(rows.len(), 1);
        assert!((rows[0].cause["cpu"] - 0.5).abs() < 1e-9);
        assert!((rows[0].cause["mem"] - 0.5).abs() < 1e-9);
    }

    fn base_server_start(t: u64, daemon_cgroups: Option<Vec<String>>) -> ServerStartRecord {
        ServerStartRecord {
            t,
            version: "0.9.6".into(),
            protocol: 1,
            pid: 100,
            sched: "group".into(),
            charge_rule: crate::pool::ChargeRule::V1Peak,
            feedback: true,
            queue_aware_growth: None,
            supervised: None,
            reserve: 1,
            baseline: 0.0,
            mem_budget_mb: 18_432,
            mem_phys_mb: None,
            mem_budget_explicit: None,
            mem_ceiling_cgroup: None,
            mem_ceiling_mb: None,
            daemon_cgroups,
            container_budget_mb: None,
            container_reserved_mb: None,
            container_vm_mem_mb: None,
            cpus_nominal: 32,
            cpus_pool: 32,
            pool_reason: "nominal".into(),
            governed_share_floor: 16,
            idle_exit_s: 300,
            shrink_dwell: 5,
            grow_dwell: 15,
            band: 2,
            ema_alpha: 0.095,
        }
    }

    #[test]
    fn task_fold_helpers_cover_ceil256_glob_and_daemon_cgroups() {
        assert_eq!(ceil256(0.0), 256);
        assert_eq!(ceil256(1.0), 256);
        assert_eq!(ceil256(256.0), 256);
        assert_eq!(ceil256(257.0), 512);
        assert_eq!(ceil256(1945.6 * 1.25), 2560);
        assert_eq!(ceil256(2048.0 * 1.25), 2560);

        assert!(key_matches_glob("web:*", "web:unit"));
        assert!(key_matches_glob("*:build-*", "app:build-img"));
        assert!(key_matches_glob("a?c", "abc"));
        assert!(!key_matches_glob("a?c", "abbc"));
        assert!(!key_matches_glob("web:*", "api:unit"));

        assert!(!daemon_cgroups_covers_buildkit(None));
        assert!(!daemon_cgroups_covers_buildkit(Some(&[])));
        assert!(!daemon_cgroups_covers_buildkit(Some(&[
            "system.slice/docker.service".into()
        ])));
        assert!(!daemon_cgroups_covers_buildkit(Some(&[
            "user.slice/user-900.slice/user@900.service/app.slice/docker.service".into()
        ])));
        assert!(daemon_cgroups_covers_buildkit(Some(&[
            "system.slice/docker.service".into(),
            "user.slice/user-900.slice/user@900.service/app.slice/+([a-z0-9])".into(),
        ])));
        assert!(daemon_cgroups_covers_buildkit(Some(&[
            "user.slice/user-900.slice/user@900.service/user.slice/docker-*.scope".into(),
        ])));
    }

    #[test]
    fn task_fold_default_seven_day_window_excludes_older_runs() {
        let day_ms: u64 = 86_400_000;
        let t_latest = 1_796_900_000_000_u64;
        let mut fold = TaskFoldState::new(TaskFoldConfig::default());

        let mut old_t = base_task(
            t_latest - 10 * day_ms,
            t_latest - 10 * day_ms - 10_000,
            t_latest - 10 * day_ms - 10_000,
            10_000,
            500,
            5_000,
            &[],
        );
        old_t.task = "old:key".into();
        fold.fold_record(&EventRecord::Task(Box::new(old_t)));

        let mut new_t = base_task(
            t_latest,
            t_latest - 10_000,
            t_latest - 10_000,
            10_000,
            500,
            5_000,
            &[],
        );
        new_t.task = "new:key".into();
        fold.fold_record(&EventRecord::Task(Box::new(new_t)));

        let report = fold.build_report("h".into(), DEFAULT_TOP, false);
        assert_eq!(report.tasks.len(), 1);
        assert_eq!(report.tasks[0].task, "new:key");

        // Explicit --since includes older runs too.
        let mut fold_all = TaskFoldState::new(TaskFoldConfig {
            since_ms: Some(t_latest - 12 * day_ms),
            ..TaskFoldConfig::default()
        });
        for record in [
            EventRecord::Task(Box::new({
                let mut t = base_task(
                    t_latest - 10 * day_ms,
                    t_latest - 10 * day_ms - 10_000,
                    t_latest - 10 * day_ms - 10_000,
                    10_000,
                    500,
                    5_000,
                    &[],
                );
                t.task = "old:key".into();
                t
            })),
            EventRecord::Task(Box::new({
                let mut t = base_task(
                    t_latest,
                    t_latest - 10_000,
                    t_latest - 10_000,
                    10_000,
                    500,
                    5_000,
                    &[],
                );
                t.task = "new:key".into();
                t
            })),
        ] {
            fold_all.fold_record(&record);
        }
        let report_all = fold_all.build_report("h".into(), DEFAULT_TOP, false);
        assert_eq!(report_all.tasks.len(), 2);
    }

    #[test]
    fn task_fold_evidence_filters_backstop_outside_load_history_caveat_and_probe_oom() {
        let t0 = 1_796_900_000_000_u64;
        let mut fold = TaskFoldState::new(TaskFoldConfig::default());

        // Sample 1: mem_backstop = true; Sample 2: outside load > 32/8 = 4.0; Sample 3+: quiet.
        let mut s_bs = base_sample(t0 + 10_000, 1);
        s_bs.mem_backstop = true;
        fold.fold_record(&EventRecord::Sample(s_bs));

        let mut s_out = base_sample(t0 + 30_000, 1);
        s_out.cores_outside = 6.0;
        fold.fold_record(&EventRecord::Sample(s_out));

        for i in 0..10u64 {
            fold.fold_record(&EventRecord::Sample(base_sample(
                t0 + 50_000 + i * 10_000,
                1,
            )));
        }

        // Run overlapping backstop is excluded from mem evidence; run overlapping outside load
        // is excluded from CPU evidence.
        let mut t_bs = base_task(t0 + 10_000, t0, t0, 10_000, 500, 10_000, &[]);
        t_bs.task = "noisy:key".into();
        t_bs.mem_fixed_mb = 4096;
        t_bs.peak_mc = Some(1000);
        fold.fold_record(&EventRecord::Task(Box::new(t_bs)));

        let mut t_out = base_task(
            t0 + 30_000,
            t0 + 20_000,
            t0 + 20_000,
            10_000,
            500,
            10_000,
            &[],
        );
        t_out.task = "noisy:key".into();
        t_out.mem_fixed_mb = 4096;
        t_out.peak_mc = Some(1000);
        fold.fold_record(&EventRecord::Task(Box::new(t_out)));

        // Nested task must be skipped completely.
        let mut nf = serde_json::Map::new();
        nf.insert(
            "parent".into(),
            serde_json::Value::String("noisy:key".into()),
        );
        nf.insert(
            "task".into(),
            serde_json::Value::String("nested:child".into()),
        );
        fold.fold_record(&EventRecord::NestedTask(NestedTaskLine {
            t: t0 + 50_000,
            kind: "task".into(),
            fields: nf,
        }));

        // History-sized key with peak_mb - booked >= 512: page_cache_caveat, NOT under_mem.
        for i in 0..3u64 {
            let start = t0 + 50_000 + i * 20_000;
            let mut t = base_task(start + 10_000, start, start, 10_000, 3000, 5_000, &[]);
            t.task = "hist:cache".into();
            t.mem_fixed_mb = 2000;
            t.est_mem_mb = Some(2000);
            t.mem_mb = Some(2000);
            fold.fold_record(&EventRecord::Task(Box::new(t)));
        }

        // Declared key with peak_mb - booked >= 512: IS under_mem.
        for i in 0..3u64 {
            let start = t0 + 50_000 + i * 20_000;
            let mut t = base_task(start + 10_000, start, start, 10_000, 3000, 5_000, &[]);
            t.task = "decl:under".into();
            t.mem_fixed_mb = 2000;
            t.est_mem_mb = None;
            t.mem_mb = Some(2000);
            fold.fold_record(&EventRecord::Task(Box::new(t)));
        }

        // One-off OOM probe key (n=1 < min_runs=3) -> hold, NOT under_mem.
        let mut oom_probe = base_task(
            t0 + 60_000,
            t0 + 50_000,
            t0 + 50_000,
            10_000,
            1024,
            5_000,
            &[],
        );
        oom_probe.task = "oneoff:probe".into();
        oom_probe.mem_fixed_mb = 1024;
        oom_probe.mem_mb = Some(1024);
        oom_probe.exit = Some(137);
        oom_probe.oom = true;
        fold.fold_record(&EventRecord::Task(Box::new(oom_probe)));

        let report = fold.build_report("h".into(), DEFAULT_TOP, false);
        assert!(report.tasks.iter().all(|t| t.task != "nested:child"));

        let noisy = report.tasks.iter().find(|t| t.task == "noisy:key").unwrap();
        assert_eq!(noisy.clean_runs, 2);
        assert_eq!(noisy.mem_evidence_runs, 1); // t_bs excluded by mem_backstop
        assert_eq!(noisy.cpu_evidence_runs, 1); // t_out excluded by outside load

        let hist = report
            .tasks
            .iter()
            .find(|t| t.task == "hist:cache")
            .unwrap();
        assert!(hist.page_cache_caveat);
        assert!(!hist.gates.under_mem);
        assert!(!hist.is_worth_tuning());

        let decl = report
            .tasks
            .iter()
            .find(|t| t.task == "decl:under")
            .unwrap();
        assert!(!decl.page_cache_caveat);
        assert!(decl.gates.under_mem);
        assert!(decl.is_worth_tuning());

        let probe = report
            .tasks
            .iter()
            .find(|t| t.task == "oneoff:probe")
            .unwrap();
        assert!(!probe.gates.under_mem);
        assert!(probe.gates.hold);
        assert_eq!(probe.oom_count, 1);
    }

    #[test]
    fn task_fold_stand_in_requires_buildkit_daemon_cgroups_and_supports_legacy_inference() {
        let t0 = 1_796_900_000_000_u64;
        let run_case = |daemon_cgroups: Option<Vec<String>>, explicit_unmeasured: Option<bool>| {
            let mut fold = TaskFoldState::new(TaskFoldConfig::default());
            fold.fold_record(&EventRecord::ServerStart(base_server_start(
                t0,
                daemon_cgroups,
            )));
            for i in 0..6u64 {
                fold.fold_record(&EventRecord::Sample(base_sample(t0 + (i + 1) * 10_000, 1)));
            }
            for i in 0..3u64 {
                let start = t0 + i * 20_000;
                let mut t = base_task(start + 15_000, start, start, 15_000, 48, 200, &[]);
                t.task = "docker:build".into();
                t.cpus_min = 4;
                t.cpus_max = 4;
                t.width = Some(4);
                t.mem_fixed_mb = 8192;
                t.mem_mb = Some(8192);
                t.unmeasured = explicit_unmeasured;
                t.daemon_shared = Some(1);
                t.daemon_anon_peak_mb = Some(1500);
                fold.fold_record(&EventRecord::Task(Box::new(t)));
            }
            fold.build_report("h".into(), DEFAULT_TOP, false)
        };

        // Default docker.service-only discovery: solo windows do NOT cut stand-in memory.
        let r_default = run_case(None, Some(true));
        let k_def = &r_default.tasks[0];
        assert!(k_def.unmeasured);
        assert!(!r_default.daemon_cgroups_covers_buildkit);
        assert_eq!(k_def.solo_windows, 0);
        assert_eq!(k_def.solo_windows_uncovered, 3);
        assert!(k_def.gates.hold);
        assert!(!k_def.gates.over_mem);

        // Configured BuildKit app.slice glob + legacy unmeasured=None (inferred via daemon_*):
        // solo windows DO unlock over_mem cut (ceil256(1500 * 1.25) = 2048 MB).
        let r_bk = run_case(
            Some(vec![
                "system.slice/docker.service".into(),
                "user.slice/user-900.slice/user@900.service/app.slice/+([a-z0-9])".into(),
            ]),
            None,
        );
        let k_bk = &r_bk.tasks[0];
        assert!(k_bk.unmeasured);
        assert!(r_bk.daemon_cgroups_covers_buildkit);
        assert_eq!(k_bk.solo_windows, 3);
        assert!(!k_bk.gates.hold);
        assert!(k_bk.gates.over_mem);
        assert_eq!(k_bk.need_mem_mb, Some(2048));
        assert!(!k_bk.gates.over_cpu); // stand-ins never use CLI peak_mc for over_cpu
    }

    #[test]
    fn task_fold_skips_unmeasured_container_mem_and_checks_per_worker_by_run_width() {
        let t0 = 1_796_900_000_000_u64;
        let mut fold = TaskFoldState::new(TaskFoldConfig::default());
        for i in 0..10u64 {
            fold.fold_record(&EventRecord::Sample(base_sample(t0 + (i + 1) * 10_000, 1)));
        }

        // 1. Unsliced Linux --container-mem (container_peak_mb=None, container_mem_host_mb=4096):
        //    client peak_mb=40 must NOT compare against 4096 MB container booking.
        for i in 0..3u64 {
            let start = t0 + i * 20_000;
            let mut t = base_task(start + 10_000, start, start, 10_000, 40, 200, &[]);
            t.task = "unsliced:cmem".into();
            t.mem_fixed_mb = 0;
            t.mem_mb = Some(0);
            t.container_mem_mb = 4096;
            t.container_mem_host_mb = 4096;
            t.container_peak_mb = None;
            fold.fold_record(&EventRecord::Task(Box::new(t)));
        }

        // 2. Sliced Linux --container-mem (container_peak_mb=Some(1200)): whole-group measured,
        //    so over_mem fires with MemFlagKind::ContainerMem.
        for i in 0..3u64 {
            let start = t0 + i * 20_000;
            let mut t = base_task(start + 10_000, start, start, 10_000, 1250, 5_000, &[]);
            t.task = "sliced:cmem".into();
            t.mem_fixed_mb = 0;
            t.mem_mb = Some(0);
            t.container_mem_mb = 4096;
            t.container_mem_host_mb = 4096;
            t.container_peak_mb = Some(1200);
            fold.fold_record(&EventRecord::Task(Box::new(t)));
        }

        // 3. Healthy variable-width --mem-per-worker 1024M: 2 runs at width 1 (peak 750 vs 1024)
        //    and 1 run at width 4 (peak 3000 vs 4096) must NOT fire false under_mem.
        for (i, (w, peak)) in [(0u64, (1usize, 750u64)), (1, (1, 760)), (2, (4, 3000))] {
            let start = t0 + i * 20_000;
            let mut t = base_task(start + 10_000, start, start, 10_000, peak, 5_000, &[]);
            t.task = "ranged:pw".into();
            t.cpus_min = 1;
            t.cpus_max = 8;
            t.width = Some(w);
            t.mem_fixed_mb = 0;
            t.mem_per_worker_mb = 1024;
            t.mem_mb = Some(w * 1024);
            fold.fold_record(&EventRecord::Task(Box::new(t)));
        }

        let report = fold.build_report("h".into(), DEFAULT_TOP, false);

        let unsliced = report
            .tasks
            .iter()
            .find(|t| t.task == "unsliced:cmem")
            .unwrap();
        assert_eq!(unsliced.mem_evidence_runs, 0);
        assert!(!unsliced.gates.over_mem);
        assert!(!unsliced.gates.under_mem);

        let sliced = report
            .tasks
            .iter()
            .find(|t| t.task == "sliced:cmem")
            .unwrap();
        assert_eq!(sliced.mem_evidence_runs, 3);
        assert!(sliced.gates.over_mem);
        assert_eq!(sliced.mem_flag_kind, MemFlagKind::ContainerMem);
        assert_eq!(sliced.need_mem_mb, Some(1792));

        let ranged = report.tasks.iter().find(|t| t.task == "ranged:pw").unwrap();
        assert!(!ranged.gates.under_mem);
        assert!(!ranged.gates.over_mem);

        // 4. Per-worker key that was under-booked (512M/w, peak 1800) and then raised (2048M/w,
        //    peak 1800) must clear under_mem_obs rather than retaining the superseded booking.
        let mut fold_up = TaskFoldState::new(TaskFoldConfig::default());
        for i in 1..=10u64 {
            fold_up.fold_record(&EventRecord::Sample(base_sample(t0 + i * 10_000, 1)));
        }
        let mut old_run = base_task(t0 + 10_000, t0, t0, 10_000, 1800, 5_000, &[]);
        old_run.task = "ranged:upgraded".into();
        old_run.cpus_min = 1;
        old_run.cpus_max = 4;
        old_run.width = Some(2);
        old_run.mem_per_worker_mb = 512;
        old_run.mem_mb = Some(1024);
        fold_up.fold_record(&EventRecord::Task(Box::new(old_run)));
        for i in 1..=3u64 {
            let start = t0 + i * 20_000;
            let mut cur_run = base_task(start + 10_000, start, start, 10_000, 1800, 5_000, &[]);
            cur_run.task = "ranged:upgraded".into();
            cur_run.cpus_min = 1;
            cur_run.cpus_max = 4;
            cur_run.width = Some(2);
            cur_run.mem_per_worker_mb = 2048;
            cur_run.mem_mb = Some(4096);
            fold_up.fold_record(&EventRecord::Task(Box::new(cur_run)));
        }
        let rep_up = fold_up.build_report("h".into(), DEFAULT_TOP, false);
        let up = &rep_up.tasks[0];
        assert!(!up.gates.under_mem);
        assert!(up.booking_changed_date.is_some());

        // Empty log emits None for window bounds (never until_ms: Some(0)).
        let empty = TaskFoldState::new(TaskFoldConfig::default()).build_report(
            "empty".into(),
            DEFAULT_TOP,
            false,
        );
        assert_eq!(empty.window.since_ms, None);
        assert_eq!(empty.window.until_ms, None);
        assert_eq!(empty.window.first_event_utc, None);
        assert_eq!(empty.window.last_event_utc, None);
    }

    #[test]
    fn task_fold_mid_window_server_start_transition_splits_stand_in_coverage() {
        let t0 = 1_796_900_000_000_u64;
        let mut fold = TaskFoldState::new(TaskFoldConfig::default());
        fold.fold_record(&EventRecord::ServerStart(base_server_start(t0, None)));
        fold.fold_record(&EventRecord::ServerStart(base_server_start(
            t0 + 100_000,
            Some(vec![
                "user.slice/user-900.slice/user@900.service/app.slice/+([a-z0-9])".into(),
            ]),
        )));
        for i in 1..=20u64 {
            fold.fold_record(&EventRecord::Sample(base_sample(t0 + i * 10_000, 1)));
        }

        // 2 solo runs BEFORE the BuildKit server_start, 2 solo runs AFTER -> only 2 valid (<3).
        for start in [t0 + 10_000, t0 + 40_000, t0 + 110_000, t0 + 140_000] {
            let mut t = base_task(start + 10_000, start, start, 10_000, 40, 200, &[]);
            t.task = "docker:transition".into();
            t.cpus_min = 4;
            t.cpus_max = 4;
            t.width = Some(4);
            t.mem_fixed_mb = 8192;
            t.mem_mb = Some(8192);
            t.unmeasured = Some(true);
            t.daemon_shared = Some(1);
            t.daemon_anon_peak_mb = Some(1200);
            fold.fold_record(&EventRecord::Task(Box::new(t)));
        }

        let report = fold.build_report("h".into(), DEFAULT_TOP, false);
        let k = &report.tasks[0];
        assert_eq!(k.solo_windows, 2);
        assert_eq!(k.solo_windows_uncovered, 2);
        assert!(k.gates.hold);
        assert!(!k.gates.over_mem);
    }
}
