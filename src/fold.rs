//! Offline fold over [`EventRecord`]s into per-minute utilisation summaries, the 10-second
//! scheduler scorecard, and per-key task sizing reports.
mod scorecard;
mod tasks;

use std::collections::BTreeMap;

use serde::Serialize;

use crate::engine::effect::{EventRecord, SampleRecord, ServerStartRecord, TaskRecord};
use crate::events::civil_from_days;

pub use scorecard::{CapacityTakeaway, CapacityVerdict, EffectiveCapSource, PackingScore};
pub use tasks::{HoldReason, MemFlagKind, TaskFoldConfig, TaskFoldState, TaskSummary, TasksReport};

pub const MINUTE_MS: u64 = 60_000;
pub const SEVEN_DAYS_MS: u64 = 7 * 24 * 60 * 60 * 1_000;
pub const DEFAULT_MIN_RUNS: usize = 3;
pub const DEFAULT_TOP: usize = 10;
pub(crate) const FALLBACK_MEM_BUDGET_MB: f64 = 18_432.0;
pub(crate) const FALLBACK_CPUS_NOMINAL: f64 = 32.0;
pub(crate) const MIB_PER_GIB: f64 = 1024.0;
pub(crate) const SAMPLE_DEFAULT_SPAN_MS: u64 = 10_000;
pub(crate) const SAMPLE_MAX_SPAN_MS: u64 = 15_000;
const IDLE_THRESHOLD: f64 = 0.75;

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

/// Pure observer folding [`EventRecord`]s into per-minute utilisation buckets and the 10-second
/// scheduler scorecard.
#[derive(Clone, Debug)]
pub struct FoldState {
    config: FoldConfig,
    samples: BTreeMap<u64, SampleMinuteAccum>,
    server_start_entries: Vec<ServerStartEntry>,
    scorecard_samples: Vec<scorecard::ScorecardSample>,
    scorecard_tasks: Vec<scorecard::ScorecardTask>,
    run_spans: Vec<RunSpan>,
    wait_spans: Vec<WaitSpan>,
    skipped_lines: u64,
    server_starts: BTreeMap<String, u64>,
}

impl FoldState {
    pub fn new(config: FoldConfig) -> Self {
        Self {
            config,
            samples: BTreeMap::new(),
            server_start_entries: Vec::new(),
            scorecard_samples: Vec::new(),
            scorecard_tasks: Vec::new(),
            run_spans: Vec::new(),
            wait_spans: Vec::new(),
            skipped_lines: 0,
            server_starts: BTreeMap::new(),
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

    pub(crate) fn has_server_start_at_or_before(&self, t_ms: u64) -> bool {
        self.server_start_entries.iter().any(|ss| ss.t <= t_ms)
    }

    /// Fold one [`EventRecord`] into the observer state.
    pub fn fold_record(&mut self, record: &EventRecord) {
        match record {
            EventRecord::Sample(sample) => self.fold_sample(sample),
            EventRecord::Task(task) => self.fold_task(task),
            EventRecord::ServerStart(ss) => {
                if ss.t < self.config.until_ms {
                    self.server_start_entries
                        .push(ServerStartEntry::from_record(ss));
                }
                if (self.config.since_ms..self.config.until_ms).contains(&ss.t) {
                    let src = ss.args_source.as_deref().unwrap_or("unknown");
                    *self.server_starts.entry(src.to_string()).or_default() += 1;
                }
            }
            // Nested tasks live inside their parent's grant; run lifecycle records do not
            // contribute to utilisation buckets.
            EventRecord::NestedTask(_) | EventRecord::RunStart(_) | EventRecord::RunFinish(_) => {}
        }
    }

    fn fold_sample(&mut self, s: &SampleRecord) {
        if self.config.since_ms >= self.config.until_ms || s.t >= self.config.until_ms {
            return;
        }
        let in_window = s.t >= self.config.since_ms;
        self.scorecard_samples
            .push(scorecard::ScorecardSample::from_record(s, in_window));
        if !in_window {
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
        // Prefer the non-reclaimable slice sum (emitted by live Linux servers) and fall back to
        // legacy/synthetic `mem_ours_mb` when absent.
        if let Some(mb) = s.mem_ours_nonreclaimable_mb.or(s.mem_ours_mb) {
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

        if t.t >= self.config.since_ms && t.t < self.config.until_ms {
            let sc_arr = if arr > 0 && q_end > arr {
                arr
            } else {
                q_end.saturating_sub(t.wait_ms)
            };
            self.scorecard_tasks
                .push(scorecard::ScorecardTask::from_record(t, sc_arr, q_end));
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

        let scorecard = scorecard::compute_scheduler_scorecard(
            self.config.since_ms,
            &self.server_start_entries,
            &self.scorecard_samples,
            &self.scorecard_tasks,
        );

        FoldReport {
            schema: 1,
            host,
            window,
            memory_source,
            skipped_lines: self.skipped_lines,
            server_starts: self.server_starts.clone(),
            scorecard,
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
    /// `server_start` events in the window by `args_source` (`unknown` for older servers).
    pub server_starts: BTreeMap<String, u64>,
    pub scorecard: scorecard::SchedulerScorecard,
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

pub(crate) fn sorted_quantile(sorted: &[f64], p: f64) -> f64 {
    let idx = ((p * (sorted.len() - 1) as f64) + 0.5).floor() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

pub(crate) fn quantile_opt(vals: &mut [f64], p: f64) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    vals.sort_by(f64::total_cmp);
    Some(sorted_quantile(vals, p))
}

pub(crate) fn median_opt(vals: &mut [f64]) -> Option<f64> {
    quantile_opt(vals, 0.5)
}

pub(crate) fn quantiles(vals: &mut [f64]) -> Quantiles {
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

    let days = crate::events::days_from_civil(year, month, day);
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

/// Format epoch ms as UTC date `YYYY-MM-DD`.
pub(crate) fn format_utc_date(t_ms: u64) -> String {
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

/// Shared `server_start` timeline entry used by both the scheduler scorecard and `--tasks` fold.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ServerStartEntry {
    pub t: u64,
    pub version: String,
    pub mem_phys_mb: Option<usize>,
    pub mem_ceiling_mb: Option<usize>,
    pub daemon_cgroups: Option<Vec<String>>,
}

impl ServerStartEntry {
    pub(crate) fn from_record(ss: &ServerStartRecord) -> Self {
        Self {
            t: ss.t,
            version: ss.version.clone(),
            mem_phys_mb: ss.mem_phys_mb.filter(|&m| m > 0),
            mem_ceiling_mb: ss.mem_ceiling_mb.filter(|&m| m > 0),
            daemon_cgroups: ss.daemon_cgroups.clone(),
        }
    }

    /// True when the server version predates explicit `TaskRecord.unmeasured` emission (`< 0.11.0`),
    /// so legacy stand-in heuristics should be consulted when `unmeasured` is absent.
    pub(crate) fn uses_legacy_unmeasured_fallback(&self) -> bool {
        match crate::identity::parse_version(&self.version) {
            Some(ver) => ver < (0, 11, 0),
            None => true,
        }
    }
}

/// Deterministic, order-independent timeline of `server_start` records.
pub(crate) struct ServerStartTimeline {
    entries: Vec<ServerStartEntry>,
}

impl ServerStartTimeline {
    pub(crate) fn new(mut entries: Vec<ServerStartEntry>) -> Self {
        entries.sort_by(|a, b| {
            a.t.cmp(&b.t)
                .then_with(|| a.version.cmp(&b.version))
                .then_with(|| a.mem_phys_mb.cmp(&b.mem_phys_mb))
                .then_with(|| a.mem_ceiling_mb.cmp(&b.mem_ceiling_mb))
                .then_with(|| a.daemon_cgroups.cmp(&b.daemon_cgroups))
        });
        Self { entries }
    }

    /// Latest `server_start` at or before `t_ms`.
    pub(crate) fn active_at(&self, t_ms: u64) -> Option<&ServerStartEntry> {
        let idx = self.entries.partition_point(|e| e.t <= t_ms);
        (idx > 0).then(|| &self.entries[idx - 1])
    }

    /// Latest `server_start` strictly before `until_ms`.
    pub(crate) fn latest_before(&self, until_ms: u64) -> Option<&ServerStartEntry> {
        let idx = self.entries.partition_point(|e| e.t < until_ms);
        (idx > 0).then(|| &self.entries[idx - 1])
    }

    /// True when no `server_start` at or before `t_ms` proves the server emits `TaskRecord.unmeasured`.
    pub(crate) fn legacy_unmeasured_at(&self, t_ms: u64) -> bool {
        self.active_at(t_ms)
            .is_none_or(ServerStartEntry::uses_legacy_unmeasured_fallback)
    }
}

/// Compute the coverage interval `[lo, hi]` for a 10 s sample at `hi` given previous sample `prev_t`.
pub(crate) fn sample_interval_bounds(hi: u64, prev_t: Option<u64>) -> (u64, u64) {
    let lo = match prev_t {
        Some(p) => p.max(hi.saturating_sub(SAMPLE_MAX_SPAN_MS)),
        None => hi.saturating_sub(SAMPLE_DEFAULT_SPAN_MS),
    };
    (lo, hi)
}

/// True when any Linux daemon cgroup telemetry field was recorded on a task.
pub(crate) fn has_any_daemon_field(t: &TaskRecord) -> bool {
    t.daemon_peak_mb.is_some()
        || t.daemon_anon_peak_mb.is_some()
        || t.daemon_shared.is_some()
        || t.daemon_base_mb.is_some()
        || t.daemon_anon_base_mb.is_some()
}

/// True when `--container-mem*` was booked or declared without Linux slice-level container peak
/// measurement (`container_peak_mb` absent, e.g. unsliced Linux or macOS).
pub(crate) fn has_unmeasured_container_mem(t: &TaskRecord) -> bool {
    (t.container_mem_mb > 0
        || t.container_mem_per_worker_mb > 0
        || t.container_mem_host_mb > 0
        || t.container_mem_vm_mb > 0)
        && t.container_peak_mb.is_none()
}

/// Shared predicate identifying `--unmeasured` stand-in tasks whose real work runs outside the
/// wrapper (for example `docker build` / BuildKit). When `legacy_fallback` is true (logs from
/// servers predating explicit `TaskRecord.unmeasured` emission), infers legacy stand-ins from
/// daemon telemetry or their fixed-width, history-free low-peak profile.
pub(crate) fn is_unmeasured_task(t: &TaskRecord, legacy_fallback: bool) -> bool {
    match t.unmeasured {
        Some(b) => b,
        None if legacy_fallback => {
            has_any_daemon_field(t)
                || (t.cpus_min == t.cpus_max
                    && t.est_ms > 0
                    && t.est_mem_mb.is_none()
                    && t.hist_peak_mc.is_none()
                    && t.mem_fixed_mb >= 1024
                    && t.peak_mb <= 256)
        }
        None => false,
    }
}

/// Host-pool memory booked by a task (`client_mem + container_mem_host_mb`).
pub(crate) fn task_host_booked_mb(t: &TaskRecord) -> usize {
    let w = t.width.unwrap_or_else(|| t.cpus_min.max(1));
    let client_mem = t.mem_mb.unwrap_or_else(|| {
        t.mem_fixed_mb
            .saturating_add(w.saturating_mul(t.mem_per_worker_mb))
    });
    let host_container = if t.container_mem_host_mb > 0 {
        t.container_mem_host_mb
    } else if !t.ran && t.container_mem_vm_mb == 0 {
        t.container_mem_mb
            .saturating_add(w.saturating_mul(t.container_mem_per_worker_mb))
    } else {
        0
    };
    client_mem.saturating_add(host_container)
}

/// Total memory booked across host RAM and any separate macOS container VM pool (`container_mem_vm_mb`).
pub(crate) fn task_total_booked_mb(t: &TaskRecord) -> usize {
    task_host_booked_mb(t).saturating_add(t.container_mem_vm_mb)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::engine::effect::{NestedTaskLine, SampleRecord, ServerStartRecord, TaskRecord};

    pub(crate) fn base_server_start(
        t: u64,
        daemon_cgroups: Option<Vec<String>>,
    ) -> ServerStartRecord {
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
            status_http_error: None,
            args_source: None,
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

    pub(crate) fn base_sample(t: u64, queued: usize) -> SampleRecord {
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
            unmeasured_credit: None,
            mem_budget_mb: 18_432,
            mem_budget_base_mb: None,
            mem_budget_explicit: None,
            mem_phys_mb: None,
            mem_reserved_mb: 9_216,
            mem_avail_mb: 20_000,
            mem_ours_mb: None,
            daemon_mem_mb: None,
            mem_ours_nonreclaimable_mb: None,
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

    pub(crate) fn base_task(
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
            uid: None,
            run: "r".into(),
            task: "k".into(),
            task_id: None,
            tags: Default::default(),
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
            unscoped: false,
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
            slice_nonreclaimable_peak_mb: None,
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
            stopped_sig: None,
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
            reattached: false,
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
    fn prefers_mem_ours_nonreclaimable_mb_over_mem_ours_mb() {
        let t0 = 5_100 * MINUTE_MS;
        let mut fold = FoldState::unbounded();

        // Minute 5100: only mem_ours_nonreclaimable_mb set (live Linux server output).
        let mut s0 = base_sample(t0, 1);
        s0.mem_ours_nonreclaimable_mb = Some(2_304);
        fold.fold_record(&EventRecord::Sample(s0));

        // Minute 5101: both set; prefers the non-reclaimable slice measure.
        let mut s1 = base_sample(t0 + MINUTE_MS, 1);
        s1.mem_ours_nonreclaimable_mb = Some(1_152);
        s1.mem_ours_mb = Some(9_216);
        fold.fold_record(&EventRecord::Sample(s1));

        // Minute 5102: only legacy/synthetic mem_ours_mb set; falls back to it.
        let mut s2 = base_sample(t0 + 2 * MINUTE_MS, 1);
        s2.mem_ours_mb = Some(4_608);
        fold.fold_record(&EventRecord::Sample(s2));

        let rows = fold.minute_rows();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].mem_ours_mb, Some(2_304.0));
        assert!((rows[0].mem_inslice - 2_304.0 / 18_432.0).abs() < 1e-9);
        assert_eq!(rows[1].mem_ours_mb, Some(1_152.0));
        assert!((rows[1].mem_inslice - 1_152.0 / 18_432.0).abs() < 1e-9);
        assert_eq!(rows[2].mem_ours_mb, Some(4_608.0));
        assert!((rows[2].mem_inslice - 4_608.0 / 18_432.0).abs() < 1e-9);
        assert_eq!(
            fold.build_report("h".into()).memory_source,
            MemorySource::Measured
        );
    }

    #[test]
    fn slice_memory_averages_over_idle_samples_and_idle_minutes_stay_measured() {
        // Live servers write a sample record every 10 s. A task holding 6_000 MB for the first
        // 10 s of a minute, idle for the other 50 s, averages to a sixth of it.
        let t0 = 5_200 * MINUTE_MS;
        let mut fold = FoldState::unbounded();
        for i in 0..6 {
            let mut s = base_sample(t0 + i * 10_000, 0);
            s.mem_ours_nonreclaimable_mb = Some(if i == 0 { 6_000 } else { 0 });
            fold.fold_record(&EventRecord::Sample(s));
        }
        for i in 0..6 {
            let mut s = base_sample(t0 + MINUTE_MS + i * 10_000, 0);
            s.mem_ours_nonreclaimable_mb = Some(0);
            fold.fold_record(&EventRecord::Sample(s));
        }

        let rows = fold.minute_rows();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].mem_ours_mb, Some(1_000.0));
        assert_eq!(rows[1].mem_ours_mb, Some(0.0));
        assert_eq!(rows[1].mem_inslice, 0.0);
        assert_eq!(
            fold.build_report("h".into()).memory_source,
            MemorySource::Measured
        );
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
}
