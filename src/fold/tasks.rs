//! Per-key task sizing and tuning fold (`nicely report --tasks`).
//!
//! Pure structured data only — all human-readable prose and table formatting live in
//! `crate::report::tasks`.
use std::collections::BTreeMap;

use serde::Serialize;

use crate::engine::effect::{EventRecord, TaskRecord};

use super::{
    DEFAULT_MIN_RUNS, FALLBACK_CPUS_NOMINAL, FALLBACK_MEM_BUDGET_MB, MIB_PER_GIB, MINUTE_MS,
    SEVEN_DAYS_MS, ServerStartEntry, ServerStartTimeline, format_minute_utc, format_utc_date,
    has_unmeasured_container_mem, is_unmeasured_task, median_opt, quantile_opt,
    sample_interval_bounds, task_host_booked_mb,
};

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
const HOLD_MATERIAL_GBH_PER_WEEK: f64 = 0.1;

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
    /// Minimum clean runs (or solo measured windows for `--unmeasured` stand-in tasks whose real
    /// work runs in an external daemon) required before judging a key.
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

struct SampleInterval<'a> {
    lo: u64,
    hi: u64,
    s: &'a CompactSample,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MemDeclSig {
    mem_fixed_mb: usize,
    mem_per_worker_mb: usize,
    container_mem_mb: usize,
    container_mem_per_worker_mb: usize,
}

#[derive(Clone, Debug)]
struct CompactTask {
    t: u64,
    task: String,
    cpus_min: usize,
    cpus_max: usize,
    mem_decl: MemDeclSig,
    mem_budget_mb: Option<usize>,
    width: usize,
    booked_mb: usize,
    start_ms: u64,
    duration_ms: u64,
    peak_mb: u64,
    slice_nonreclaimable_peak_mb: Option<u64>,
    has_container_peak: bool,
    cpu_ms: Option<u64>,
    peak_mc: Option<u64>,
    throttled_usec: Option<u64>,
    daemon_anon_peak_mb: Option<u64>,
    daemon_shared: Option<usize>,
    oom: bool,
    is_clean: bool,
    is_unmeasured_legacy: bool,
    is_unmeasured_strict: bool,
    has_unmeasured_container_mem: bool,
    is_history_sized_when_measured: bool,
}

impl CompactTask {
    fn from_record(t: &TaskRecord) -> Self {
        let width = t.width.unwrap_or(0);
        let booked_mb = task_host_booked_mb(t);
        let duration_ms = t.duration_ms.unwrap_or(0);
        let start_ms = t
            .start_ms
            .filter(|&s| s > 0)
            .unwrap_or_else(|| t.t.saturating_sub(duration_ms));
        let is_unmeasured_legacy = is_unmeasured_task(t, true);
        let is_unmeasured_strict = is_unmeasured_task(t, false);
        let unmeasured_cmem = has_unmeasured_container_mem(t);
        let history_sized_when_measured =
            if t.container_mem_mb > 0 || t.container_mem_per_worker_mb > 0 {
                false
            } else if t.mem_fixed_mb == 0 && t.mem_per_worker_mb == 0 {
                true
            } else {
                match t.est_mem_mb {
                    Some(est) if t.mem_per_worker_mb > 0 => est >= t.mem_per_worker_mb,
                    Some(est) => est >= t.mem_fixed_mb,
                    None => false,
                }
            };
        let is_clean =
            t.exit == Some(0) && !t.oom && !t.reclaimed && duration_ms >= CLEAN_RUN_MIN_MS;

        Self {
            t: t.t,
            task: t.task.clone(),
            cpus_min: t.cpus_min,
            cpus_max: t.cpus_max,
            mem_decl: MemDeclSig {
                mem_fixed_mb: t.mem_fixed_mb,
                mem_per_worker_mb: t.mem_per_worker_mb,
                container_mem_mb: t.container_mem_mb,
                container_mem_per_worker_mb: t.container_mem_per_worker_mb,
            },
            mem_budget_mb: t.mem_budget_mb,
            width,
            booked_mb,
            start_ms,
            duration_ms,
            peak_mb: t.peak_mb,
            slice_nonreclaimable_peak_mb: t.slice_nonreclaimable_peak_mb,
            has_container_peak: t.container_peak_mb.is_some(),
            cpu_ms: t.cpu_ms,
            peak_mc: t.peak_mc,
            throttled_usec: t.throttled_usec,
            daemon_anon_peak_mb: t.daemon_anon_peak_mb,
            daemon_shared: t.daemon_shared,
            oom: t.oom,
            is_clean,
            is_unmeasured_legacy,
            is_unmeasured_strict,
            has_unmeasured_container_mem: unmeasured_cmem,
            is_history_sized_when_measured: history_sized_when_measured,
        }
    }

    fn is_unmeasured(&self, timeline: &ServerStartTimeline) -> bool {
        let ref_t = if self.start_ms > 0 {
            self.start_ms
        } else {
            self.t
        };
        if timeline.legacy_unmeasured_at(ref_t) {
            self.is_unmeasured_legacy
        } else {
            self.is_unmeasured_strict
        }
    }

    fn is_history_sized(&self, timeline: &ServerStartTimeline) -> bool {
        !self.is_unmeasured(timeline) && self.is_history_sized_when_measured
    }

    fn booking_signature(&self) -> (MemDeclSig, usize, usize) {
        (self.mem_decl, self.cpus_min, self.cpus_max)
    }

    fn is_per_worker_mem(&self) -> bool {
        self.mem_decl.mem_per_worker_mb > 0 || self.mem_decl.container_mem_per_worker_mb > 0
    }
}

/// Pure offline observer folding [`EventRecord`]s into per-key sizing analysis (`report --tasks`).
#[derive(Clone, Debug)]
pub struct TaskFoldState {
    config: TaskFoldConfig,
    samples: Vec<CompactSample>,
    server_starts: Vec<ServerStartEntry>,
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

    pub(crate) fn has_server_start_at_or_before(&self, t_ms: u64) -> bool {
        self.server_starts.iter().any(|ss| ss.t <= t_ms)
    }

    pub fn fold_record(&mut self, record: &EventRecord) {
        let t = record.t_ms();
        self.max_event_t = Some(self.max_event_t.map_or(t, |cur| cur.max(t)));
        match record {
            EventRecord::Sample(s) => {
                // Drop samples strictly past an explicit `--until` (+ 1 min interval margin).
                if let Some(until) = self.config.until_ms
                    && s.t > until.saturating_add(MINUTE_MS)
                {
                    return;
                }
                self.samples.push(CompactSample {
                    t: s.t,
                    cpus_nominal: s.cpus_nominal,
                    mem_budget_mb: s.mem_budget_mb,
                    cores_outside: s.cores_outside,
                    mem_backstop: s.mem_backstop,
                    queued: s.queued,
                });
            }
            EventRecord::ServerStart(ss) => {
                if let Some(until) = self.config.until_ms
                    && ss.t >= until
                {
                    return;
                }
                self.server_starts.push(ServerStartEntry::from_record(ss));
            }
            EventRecord::Task(task) if task.ran => {
                if let Some(since) = self.config.since_ms
                    && task.t < since
                {
                    return;
                }
                if let Some(until) = self.config.until_ms
                    && task.t >= until
                {
                    return;
                }
                if let Some(ref pat) = self.config.key_glob
                    && !key_matches_glob(pat, &task.task)
                {
                    return;
                }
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

        let timeline = ServerStartTimeline::new(self.server_starts.clone());
        let latest_daemon_cgroups = timeline
            .latest_before(win_until)
            .and_then(|s| s.daemon_cgroups.clone());
        let latest_covers_buildkit =
            daemon_cgroups_covers_buildkit(latest_daemon_cgroups.as_deref());

        let mut by_key: BTreeMap<String, Vec<&CompactTask>> = BTreeMap::new();
        let mut total_runs: usize = 0;
        let mut max_task_dur_ms: u64 = 0;
        let mut obs_start: Option<u64> = None;
        let mut obs_end: Option<u64> = None;
        let mut earliest_task_start = win_since;

        for task in &self.tasks {
            if task.t < win_since || task.t >= win_until {
                continue;
            }
            earliest_task_start = earliest_task_start.min(task.start_ms);
            let t_lo = task.start_ms.max(win_since);
            obs_start = Some(obs_start.map_or(t_lo, |cur| cur.min(t_lo)));
            obs_end = Some(obs_end.map_or(task.t, |cur| cur.max(task.t)));
            max_task_dur_ms = max_task_dur_ms.max(task.duration_ms);
            total_runs += 1;
            by_key.entry(task.task.clone()).or_default().push(task);
        }

        // Retain samples back to the earliest in-window task start (plus 1 min margin) so runs
        // that started > 60s before `win_since` and finished inside the window still see true
        // backstop, outside-load, and queued-overlap telemetry across their entire duration.
        let sample_lo = earliest_task_start.min(win_since).saturating_sub(MINUTE_MS);
        let sample_hi = win_until.saturating_add(MINUTE_MS);
        let mut sorted_samples: Vec<&CompactSample> = self
            .samples
            .iter()
            .filter(|s| s.t >= sample_lo && s.t <= sample_hi)
            .collect();
        sorted_samples.sort_by(|a, b| {
            a.t.cmp(&b.t)
                .then_with(|| a.queued.cmp(&b.queued))
                .then_with(|| a.cpus_nominal.cmp(&b.cpus_nominal))
                .then_with(|| a.mem_budget_mb.cmp(&b.mem_budget_mb))
                .then_with(|| a.mem_backstop.cmp(&b.mem_backstop))
                .then_with(|| a.cores_outside.total_cmp(&b.cores_outside))
        });

        let mut intervals: Vec<SampleInterval<'_>> = Vec::with_capacity(sorted_samples.len());
        let mut prev_t: Option<u64> = None;
        let mut in_window_budgets: Vec<f64> = Vec::new();
        let mut in_window_cpus: Vec<f64> = Vec::new();

        for s in sorted_samples {
            let (lo, hi) = sample_interval_bounds(s.t, prev_t);
            prev_t = Some(hi);
            intervals.push(SampleInterval { lo, hi, s });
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

        let fallback_budget_mb =
            median_opt(&mut in_window_budgets).unwrap_or(FALLBACK_MEM_BUDGET_MB);
        let fallback_cpus_nominal =
            median_opt(&mut in_window_cpus).unwrap_or(FALLBACK_CPUS_NOMINAL);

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

        let ctx = KeyCtx {
            intervals: &intervals,
            timeline: &timeline,
            fallback_budget_mb,
            fallback_cpus_nominal,
            min_runs,
            week_scale,
        };
        let mut summaries: Vec<TaskSummary> = Vec::with_capacity(by_key.len());
        for (task_key, mut runs) in by_key {
            runs.sort_by(|a, b| {
                a.start_ms
                    .cmp(&b.start_ms)
                    .then_with(|| a.t.cmp(&b.t))
                    .then_with(|| a.booked_mb.cmp(&b.booked_mb))
                    .then_with(|| a.peak_mb.cmp(&b.peak_mb))
                    .then_with(|| a.duration_ms.cmp(&b.duration_ms))
                    .then_with(|| a.width.cmp(&b.width))
            });
            summaries.push(analyze_key(task_key, &runs, &ctx));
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
        let unresolved_oom_count: usize = summaries.iter().map(|t| t.unresolved_oom_count).sum();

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
        let small_savings = worth_tuning_count > 0
            && !any_under_mem
            && unresolved_oom_count == 0
            && summaries
                .iter()
                .filter(|t| t.is_worth_tuning())
                .all(|t| t.frees_gbh_per_week < 1.0 && t.frees_coreh_per_week < 1.0);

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

struct KeyCtx<'a> {
    intervals: &'a [SampleInterval<'a>],
    timeline: &'a ServerStartTimeline,
    fallback_budget_mb: f64,
    fallback_cpus_nominal: f64,
    min_runs: usize,
    week_scale: f64,
}

struct RunOverlap {
    has_mem_backstop: bool,
    has_outside_load: bool,
    queued_overlap_ms: u64,
    budget_mb: f64,
    cpus_nominal: f64,
}

fn compute_run_overlap(r: &CompactTask, ctx: &KeyCtx<'_>) -> RunOverlap {
    let (start, duration_ms) = (r.start_ms, r.duration_ms);
    let end = start.saturating_add(duration_ms);
    let (mut has_mem_backstop, mut has_outside_load) = (false, false);
    let (mut queued_overlap_ms, mut budget_count, mut cpus_count) = (0u64, 0usize, 0usize);
    let (mut budget_sum, mut cpus_sum) = (0.0, 0.0);

    let first_idx = ctx.intervals.partition_point(|iv| iv.hi <= start);
    for iv in &ctx.intervals[first_idx..] {
        if iv.lo >= end && (duration_ms > 0 || iv.lo > start) {
            break;
        }
        let overlaps = if duration_ms == 0 {
            iv.lo <= start && start <= iv.hi
        } else {
            iv.lo < end && iv.hi > start
        };
        if !overlaps {
            continue;
        }
        let s = iv.s;
        has_mem_backstop |= s.mem_backstop;
        let s_cpus = if s.cpus_nominal > 0 {
            s.cpus_nominal
        } else {
            ctx.fallback_cpus_nominal.round() as usize
        };
        if s.cores_outside > (s_cpus / 8).max(1) as f64 {
            has_outside_load = true;
        }
        if s.queued > 0 && duration_ms > 0 {
            queued_overlap_ms =
                queued_overlap_ms.saturating_add(end.min(iv.hi).saturating_sub(start.max(iv.lo)));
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
    } else if let Some(b) = r.mem_budget_mb.filter(|&b| b > 0) {
        b as f64
    } else {
        ctx.fallback_budget_mb
    };
    let cpus_nominal = if cpus_count > 0 {
        cpus_sum / cpus_count as f64
    } else {
        ctx.fallback_cpus_nominal
    };

    RunOverlap {
        has_mem_backstop,
        has_outside_load,
        queued_overlap_ms: queued_overlap_ms.min(duration_ms),
        budget_mb,
        cpus_nominal,
    }
}

#[derive(Default)]
struct KeyEvidence {
    clean_runs: usize,
    mem_obs: Vec<u64>,
    mem_obs_nonreclaimable_count: usize,
    mem_obs_latest_booked: Vec<f64>,
    valid_mem_obs_per_run: Vec<Option<u64>>,
    max_per_run_deficit: usize,
    solo_windows: usize,
    solo_windows_uncovered: usize,
    shared_windows: usize,
    cpu_peaks: Vec<f64>,
    cpu_widths: Vec<f64>,
    throttle_utils: Vec<f64>,
    throttle_ratios: Vec<f64>,
    throttle_widths: Vec<f64>,
    throttle_pinned_count: usize,
    throttled_hours: f64,
    overlaps: Vec<RunOverlap>,
}

fn collect_key_evidence(
    runs: &[&CompactTask],
    latest_mem_decl: MemDeclSig,
    key_unmeasured: bool,
    ctx: &KeyCtx<'_>,
) -> KeyEvidence {
    let mut ev = KeyEvidence {
        valid_mem_obs_per_run: Vec::with_capacity(runs.len()),
        overlaps: Vec::with_capacity(runs.len()),
        ..KeyEvidence::default()
    };

    for &r in runs {
        let ov = compute_run_overlap(r, ctx);
        if r.is_clean {
            ev.clean_runs += 1;
        }

        let mut valid_mem_obs: Option<u64> = None;
        if r.is_clean {
            if key_unmeasured {
                if r.daemon_shared.is_some_and(|d| d > 1) {
                    ev.shared_windows += 1;
                } else if r.daemon_shared == Some(1)
                    && let Some(anon_mb) = r.daemon_anon_peak_mb
                {
                    let ss_ref_t = if r.start_ms > 0 { r.start_ms } else { r.t };
                    let ss_covers_buildkit = ctx.timeline.active_at(ss_ref_t).is_some_and(|ss| {
                        daemon_cgroups_covers_buildkit(ss.daemon_cgroups.as_deref())
                    });
                    if ss_covers_buildkit && !ov.has_mem_backstop {
                        ev.solo_windows += 1;
                        valid_mem_obs = Some(anon_mb);
                    } else if !ss_covers_buildkit {
                        ev.solo_windows_uncovered += 1;
                    }
                }
            } else if !r.is_unmeasured(ctx.timeline) {
                if !ov.has_mem_backstop && !r.has_unmeasured_container_mem {
                    let obs_mb = if let Some(nr) = r.slice_nonreclaimable_peak_mb {
                        ev.mem_obs_nonreclaimable_count += 1;
                        nr
                    } else {
                        r.peak_mb
                    };
                    valid_mem_obs = Some(obs_mb);
                }
                if r.duration_ms >= CPU_EVIDENCE_MIN_MS
                    && !ov.has_outside_load
                    && let Some(peak_mc) = r.peak_mc
                {
                    ev.cpu_peaks.push(peak_mc as f64 / 1000.0);
                    ev.cpu_widths.push(r.width as f64);
                }
                if r.width > 0
                    && let Some(cpu_ms) = r.cpu_ms
                    && let Some(t_usec) = r.throttled_usec
                {
                    let util = cpu_ms as f64 / (r.width as f64 * r.duration_ms as f64);
                    // Match `bench` and `--probe-json`: throttled_usec / wall duration_usec.
                    let ratio = t_usec as f64 / (r.duration_ms as f64 * 1000.0);
                    ev.throttle_utils.push(util);
                    ev.throttle_ratios.push(ratio);
                    ev.throttle_widths.push(r.width as f64);
                    if r.cpus_max > 0 && r.width >= r.cpus_max {
                        ev.throttle_pinned_count += 1;
                    }
                    ev.throttled_hours += t_usec as f64 / 3_600_000_000.0;
                }
            }
        }

        if let Some(obs_mb) = valid_mem_obs {
            ev.mem_obs.push(obs_mb);
            if r.mem_decl == latest_mem_decl {
                ev.mem_obs_latest_booked.push(r.booked_mb as f64);
                ev.max_per_run_deficit = ev
                    .max_per_run_deficit
                    .max((obs_mb as usize).saturating_sub(r.booked_mb));
            }
        }
        ev.valid_mem_obs_per_run.push(valid_mem_obs);
        ev.overlaps.push(ov);
    }

    ev
}

#[derive(Default)]
struct ImpactMetrics {
    q_mh: f64,
    all_mh: f64,
    kill_mh: f64,
    under_mh: f64,
    score: f64,
    frees_gbh_per_week: f64,
    frees_coreh_per_week: f64,
    booked_queued_gbh_per_week: f64,
    run_hours: f64,
    queued_overlap_hours: f64,
}

struct ImpactInput {
    latest_mem_decl: MemDeclSig,
    over_mem: bool,
    over_cpu: bool,
    under_mem_oom: bool,
    under_mem_obs: bool,
    need_mem_mb: Option<usize>,
    need_cores: Option<usize>,
    last_clean_t: Option<u64>,
    week_scale: f64,
}

fn accumulate_impact(runs: &[&CompactTask], ev: &KeyEvidence, inp: &ImpactInput) -> ImpactMetrics {
    let mut m = ImpactMetrics::default();
    let (mut frees_gbh, mut frees_coreh, mut booked_q_gbh) = (0.0, 0.0, 0.0);

    for ((&r, ov), &valid_obs) in runs.iter().zip(&ev.overlaps).zip(&ev.valid_mem_obs_per_run) {
        let run_hours = r.duration_ms as f64 / 3_600_000.0;
        let q_hours = ov.queued_overlap_ms as f64 / 3_600_000.0;
        m.run_hours += run_hours;
        m.queued_overlap_hours += q_hours;

        let mem_excess = if inp.over_mem {
            r.booked_mb.saturating_sub(inp.need_mem_mb.unwrap_or(0)) as f64
        } else {
            0.0
        };
        let mem_term = if inp.over_mem {
            mem_excess / ov.budget_mb
        } else {
            0.0
        };
        let cpu_excess = if inp.over_cpu {
            r.width.saturating_sub(inp.need_cores.unwrap_or(0)) as f64
        } else {
            0.0
        };
        let cpu_term = if inp.over_cpu {
            cpu_excess / ov.cpus_nominal
        } else {
            0.0
        };
        let excess = mem_term + cpu_term;
        m.q_mh += excess * q_hours;
        m.all_mh += excess * run_hours;

        if inp.under_mem_oom && r.oom && inp.last_clean_t.is_none_or(|ct| r.t > ct) {
            m.kill_mh += (r.booked_mb as f64 / ov.budget_mb) * run_hours * 2.0;
        }
        if inp.under_mem_obs
            && r.mem_decl == inp.latest_mem_decl
            && let Some(obs_r) = valid_obs
        {
            let deficit = (obs_r as f64 - r.booked_mb as f64).max(0.0);
            m.under_mh += (deficit / ov.budget_mb) * run_hours;
        }

        frees_gbh += (mem_excess / MIB_PER_GIB) * q_hours;
        frees_coreh += cpu_excess * q_hours;
        booked_q_gbh += (r.booked_mb as f64 / MIB_PER_GIB) * q_hours;
    }

    m.score = m.q_mh + 0.1 * m.all_mh + m.kill_mh + m.under_mh;
    m.frees_gbh_per_week = frees_gbh * inp.week_scale;
    m.frees_coreh_per_week = frees_coreh * inp.week_scale;
    m.booked_queued_gbh_per_week = booked_q_gbh * inp.week_scale;
    m
}

fn analyze_key(task: String, runs: &[&CompactTask], ctx: &KeyCtx<'_>) -> TaskSummary {
    let latest = *runs.last().expect("key has at least one run");
    let latest_mem_decl = latest.mem_decl;
    let key_unmeasured = latest.is_unmeasured(ctx.timeline);
    let key_history_sized = latest.is_history_sized(ctx.timeline);

    // Detect declared/fixed booking changes inside the window.
    let mut last_booking_change_t: Option<u64> = None;
    for pair in runs.windows(2) {
        let (prev, cur) = (pair[0], pair[1]);
        if prev.booking_signature() != cur.booking_signature() {
            let both_history_same_cpus = prev.is_history_sized(ctx.timeline)
                && cur.is_history_sized(ctx.timeline)
                && prev.cpus_min == cur.cpus_min
                && prev.cpus_max == cur.cpus_max;
            if !both_history_same_cpus {
                last_booking_change_t = Some(cur.t);
            }
        }
    }
    let booking_changed_date = last_booking_change_t.map(format_utc_date);

    let oom_count = runs.iter().filter(|r| r.oom).count();
    let last_clean_t = runs.iter().filter(|r| r.is_clean).map(|r| r.t).max();
    let unresolved_oom_count = runs
        .iter()
        .filter(|r| r.oom && last_clean_t.is_none_or(|ct| r.t > ct))
        .count();

    let mut ev = collect_key_evidence(runs, latest_mem_decl, key_unmeasured, ctx);

    // Representative current booking & width (per-worker bookings paired with `mem_obs` runs so
    // excluded wide backstop/failed runs cannot inflate `booked_mb` against clean narrow peaks).
    let booked_mb = if !latest.is_per_worker_mem() {
        latest.booked_mb
    } else if let Some(med) = median_opt(&mut ev.mem_obs_latest_booked) {
        med.round() as usize
    } else {
        let mut latest_booked: Vec<f64> = runs
            .iter()
            .filter(|r| r.mem_decl == latest_mem_decl)
            .map(|r| r.booked_mb as f64)
            .collect();
        median_opt(&mut latest_booked)
            .map(|m| m.round() as usize)
            .unwrap_or(latest.booked_mb)
    };

    let median_width = median_opt(&mut ev.cpu_widths)
        .map(|m| m.round() as usize)
        .unwrap_or_else(|| {
            let mut all_widths: Vec<f64> = runs.iter().map(|r| r.width as f64).collect();
            median_opt(&mut all_widths)
                .map(|m| m.round() as usize)
                .unwrap_or(0)
        });
    let cpus_max = latest.cpus_max;

    let mem_evidence_runs = ev.mem_obs.len();
    let cpu_evidence_runs = ev.cpu_peaks.len();
    let throttle_evidence_runs = ev.throttle_ratios.len();

    let max_obs_mb = ev.mem_obs.iter().copied().max();
    let need_mem_mb = max_obs_mb.map(|m| ceil256(m as f64 * HEADROOM));
    let p90_peak_cores = quantile_opt(&mut ev.cpu_peaks, 0.9);
    let need_cores = p90_peak_cores.map(|p90| ((p90 * HEADROOM).ceil() as usize).max(1));
    let median_cpu_util = median_opt(&mut ev.throttle_utils);
    let median_throttle_ratio = median_opt(&mut ev.throttle_ratios);
    let throttle_median_width = median_opt(&mut ev.throttle_widths)
        .map(|m| m.round() as usize)
        .unwrap_or(median_width);

    let min_runs = ctx.min_runs;
    // Materiality gates.
    let exceeds_booked = if latest.is_per_worker_mem() {
        ev.max_per_run_deficit >= MEM_DELTA_FLOOR_MB
    } else {
        max_obs_mb.is_some_and(|obs| obs as usize >= booked_mb.saturating_add(MEM_DELTA_FLOOR_MB))
    };
    let under_mem_oom = runs.len() >= min_runs && unresolved_oom_count > 0;
    let all_nonreclaimable =
        mem_evidence_runs > 0 && ev.mem_obs_nonreclaimable_count == mem_evidence_runs;
    let page_cache_caveat = !key_unmeasured
        && key_history_sized
        && !all_nonreclaimable
        && mem_evidence_runs >= min_runs
        && exceeds_booked;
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
        && ev.throttle_pinned_count * 2 >= throttle_evidence_runs
        && median_throttle_ratio.is_some_and(|r| r >= THROTTLE_MIN_RATIO);

    let hold = if key_unmeasured {
        ev.solo_windows < min_runs && !under_mem_oom
    } else {
        ev.clean_runs < min_runs && !under_mem_oom
    };

    let gates = TaskGates {
        over_mem,
        over_cpu,
        under_mem,
        throttled,
        hold,
    };

    let impact = accumulate_impact(
        runs,
        &ev,
        &ImpactInput {
            latest_mem_decl,
            over_mem,
            over_cpu,
            under_mem_oom,
            under_mem_obs,
            need_mem_mb,
            need_cores,
            last_clean_t,
            week_scale: ctx.week_scale,
        },
    );

    let mem_flag_kind = if latest_mem_decl.mem_fixed_mb > 0
        && latest_mem_decl.mem_per_worker_mb == 0
        && latest_mem_decl.container_mem_mb == 0
        && latest_mem_decl.container_mem_per_worker_mb == 0
        && !key_history_sized
    {
        MemFlagKind::Mem
    } else if latest_mem_decl.container_mem_mb > 0
        && latest.has_container_peak
        && booked_mb == latest_mem_decl.container_mem_mb
        && latest_mem_decl.mem_fixed_mb == 0
        && latest_mem_decl.mem_per_worker_mb == 0
        && latest_mem_decl.container_mem_per_worker_mb == 0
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
                solo_windows: ev.solo_windows,
                min_runs,
            })
        } else {
            Some(HoldReason::ThinHistory {
                clean_runs: ev.clean_runs,
                min_runs,
            })
        }
    } else {
        None
    };

    TaskSummary {
        task,
        runs: runs.len(),
        clean_runs: ev.clean_runs,
        mem_evidence_runs,
        cpu_evidence_runs,
        throttle_evidence_runs,
        unmeasured: key_unmeasured,
        history_sized: key_history_sized,
        solo_windows: ev.solo_windows,
        solo_windows_uncovered: ev.solo_windows_uncovered,
        shared_windows: ev.shared_windows,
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
        throttled_hours: ev.throttled_hours,
        oom_count,
        unresolved_oom_count,
        booking_changed_date,
        page_cache_caveat,
        gates,
        hold_reason,
        q_mh: impact.q_mh,
        all_mh: impact.all_mh,
        kill_mh: impact.kill_mh,
        under_mh: impact.under_mh,
        score: impact.score,
        frees_gbh_per_week: impact.frees_gbh_per_week,
        frees_coreh_per_week: impact.frees_coreh_per_week,
        booked_queued_gbh_per_week: impact.booked_queued_gbh_per_week,
        run_hours: impact.run_hours,
        queued_overlap_hours: impact.queued_overlap_hours,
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
    /// An `--unmeasured` stand-in task whose real work runs in an external daemon (e.g. Docker /
    /// BuildKit) and does not yet have enough solo (`daemon_shared == 1`) measurements.
    StandIn {
        booked_mb: usize,
        solo_windows: usize,
        min_runs: usize,
    },
    /// A regular measured task that does not yet have `min_runs` clean runs.
    ThinHistory { clean_runs: usize, min_runs: usize },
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
    /// Queued-overlap machine-hours of excess booking (`sum(excess_fraction * queued_overlap_h)`).
    pub q_mh: f64,
    /// Total runtime machine-hours of excess booking (`sum(excess_fraction * run_h)`).
    pub all_mh: f64,
    /// Machine-hour penalty for unresolved OOM kills (`2 * sum((booked / budget) * run_h)`).
    pub kill_mh: f64,
    /// Machine-hour penalty for under-booked runs (`sum((deficit / budget) * run_h)`).
    pub under_mh: f64,
    /// Combined ranking score (`q_mh + 0.1 * all_mh + kill_mh + under_mh`).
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

    /// Whether a held key has material queued impact (or an unresolved memory kill) for default
    /// `Cannot judge yet`.
    pub fn has_material_hold_impact(&self) -> bool {
        self.gates.hold
            && (self.booked_queued_gbh_per_week >= HOLD_MATERIAL_GBH_PER_WEEK
                || self.unresolved_oom_count > 0)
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
    use crate::engine::effect::{EventRecord, TaskRecord};
    use crate::fold::DEFAULT_TOP;
    use crate::fold::tests::{base_sample, base_server_start, base_task};

    fn push_task(
        f: &mut TaskFoldState,
        name: &str,
        start: u64,
        dur: u64,
        peak: u64,
        edit: impl FnOnce(&mut TaskRecord),
    ) {
        let mut t = base_task(start + dur, start, start, dur, peak, 10_000, &[]);
        t.task = name.into();
        edit(&mut t);
        f.fold_record(&EventRecord::Task(Box::new(t)));
    }

    fn push_standin(
        f: &mut TaskFoldState,
        name: &str,
        start: u64,
        dur: u64,
        mem: usize,
        edit: impl FnOnce(&mut TaskRecord),
    ) {
        push_task(f, name, start, dur, 40, |t| {
            t.cpus_min = 4;
            t.cpus_max = 4;
            t.mem_fixed_mb = mem;
            t.mem_mb = Some(mem);
            t.unmeasured = Some(true);
            edit(t);
        });
    }

    #[test]
    fn helpers_cover_ceil256_glob_and_daemon_cgroups() {
        assert_eq!(
            (ceil256(0.0), ceil256(256.0), ceil256(256.1)),
            (256, 256, 512)
        );
        assert_eq!(ceil256(1945.0 * 1.25), 2560);
        assert!(key_matches_glob("docker:*", "docker:build-web"));
        assert!(key_matches_glob("?:b", "a:b") && !key_matches_glob("?:b", "ab:b"));
        assert!(
            !daemon_cgroups_covers_buildkit(None) && !daemon_cgroups_covers_buildkit(Some(&[]))
        );
        assert!(!daemon_cgroups_covers_buildkit(Some(&[
            "system.slice/docker.service".into()
        ])));
        assert!(daemon_cgroups_covers_buildkit(Some(&[
            "user.slice/app.slice/+([a-z0-9])".into()
        ])));
    }

    #[test]
    fn default_seven_day_window_and_evidence_filters() {
        let t0 = 1_796_900_000_000_u64;
        let mut fold = TaskFoldState::new(TaskFoldConfig::default());
        fold.fold_record(&EventRecord::Sample(base_sample(t0 - 9 * 86_400_000, 1)));
        fold.fold_record(&EventRecord::Sample(base_sample(t0, 1)));
        push_task(
            &mut fold,
            "old:key",
            t0 - 8 * 86_400_000 - 10_000,
            10_000,
            100,
            |_| {},
        );
        push_task(&mut fold, "cur:key", t0 - 10_000, 10_000, 100, |_| {});
        let rep = fold.build_report("h".into(), DEFAULT_TOP, false);
        assert_eq!(
            (rep.tasks.len(), rep.tasks[0].task.as_str()),
            (1, "cur:key")
        );

        // Backstop excludes mem_obs; outside load excludes cpu_peaks; history-sized peak > booked
        // with >= min_runs evidence triggers page_cache_caveat rather than under_mem (unless
        // non-reclaimable slice peak is present, in which case under_mem fires).
        let mut f2 = TaskFoldState::new(TaskFoldConfig::default());
        let mut bs = base_sample(t0 + 10_000, 1);
        bs.mem_backstop = true;
        let mut out = base_sample(t0 + 30_000, 1);
        out.cores_outside = 10.0;
        f2.fold_record(&EventRecord::Sample(bs));
        f2.fold_record(&EventRecord::Sample(out));
        for (idx, start) in [t0 + 5_000, t0 + 25_000, t0 + 45_000, t0 + 65_000]
            .into_iter()
            .enumerate()
        {
            if idx >= 2 {
                f2.fold_record(&EventRecord::Sample(base_sample(start + 5_000, 1)));
            }
            push_task(&mut f2, "hist:key", start, 10_000, 5000, |t| {
                t.mem_fixed_mb = 0;
                t.est_mem_mb = Some(2048);
                t.mem_mb = Some(2048);
                t.peak_mc = Some(1000);
            });
            push_task(&mut f2, "hist:nonrecl", start, 10_000, 5000, |t| {
                t.mem_fixed_mb = 0;
                t.est_mem_mb = Some(2048);
                t.mem_mb = Some(2048);
                t.slice_nonreclaimable_peak_mb = Some(3500);
            });
        }
        let r2 = f2.build_report("h2".into(), DEFAULT_TOP, false);
        let hk = r2.tasks.iter().find(|t| t.task == "hist:key").unwrap();
        assert_eq!((hk.mem_evidence_runs, hk.cpu_evidence_runs), (3, 3));
        assert!(hk.page_cache_caveat && !hk.gates.under_mem);
        let hnr = r2.tasks.iter().find(|t| t.task == "hist:nonrecl").unwrap();
        assert!(!hnr.page_cache_caveat && hnr.gates.under_mem);
    }

    #[test]
    fn standin_buildkit_cgroups_transition_and_oom_hold_exclusion() {
        let t0 = 1_796_900_000_000_u64;
        let mut f = TaskFoldState::new(TaskFoldConfig::default());
        f.fold_record(&EventRecord::ServerStart(base_server_start(t0, None)));
        f.fold_record(&EventRecord::ServerStart(base_server_start(
            t0 + 100_000,
            Some(vec!["user.slice/app.slice/+([a-z0-9])".into()]),
        )));
        for i in 1..=20u64 {
            f.fold_record(&EventRecord::Sample(base_sample(t0 + i * 10_000, 1)));
        }
        for start in [t0 + 10_000, t0 + 40_000, t0 + 110_000, t0 + 140_000] {
            push_standin(&mut f, "docker:transition", start, 10_000, 8192, |t| {
                t.daemon_shared = Some(1);
                t.daemon_anon_peak_mb = Some(1200);
            });
        }
        for i in 0..3u64 {
            push_standin(
                &mut f,
                "docker:oom",
                t0 + 110_000 + i * 20_000,
                10_000,
                4096,
                |t| {
                    t.oom = i == 2;
                    t.exit = Some(if i == 2 { 137 } else { 0 });
                },
            );
        }
        push_task(&mut f, "thin:oom", t0 + 120_000, 10_000, 2048, |t| {
            t.oom = true;
            t.exit = Some(137);
        });

        let rep = f.build_report("h".into(), DEFAULT_TOP, false);
        let tr = rep
            .tasks
            .iter()
            .find(|t| t.task == "docker:transition")
            .unwrap();
        assert_eq!((tr.solo_windows, tr.solo_windows_uncovered), (2, 2));
        assert!(tr.gates.hold && !tr.gates.over_mem);
        let doom = rep.tasks.iter().find(|t| t.task == "docker:oom").unwrap();
        assert!(doom.gates.under_mem && !doom.gates.hold);
        let thin = rep.tasks.iter().find(|t| t.task == "thin:oom").unwrap();
        assert!(thin.gates.hold && thin.has_material_hold_impact());
        assert_eq!(rep.summary.unresolved_oom_count, 2);
    }

    #[test]
    fn small_savings_multitask_per_worker_paired_under_mh_and_bounded_lookback() {
        let t0 = 13_000 * MINUTE_MS;

        // 1. Multi-task small_savings: off-peak high-all_mh task outranks peak high-savings task.
        let mut f_ss = TaskFoldState::new(TaskFoldConfig::default());
        for i in 1..=360u64 {
            f_ss.fold_record(&EventRecord::Sample(base_sample(t0 + i * 10_000, 1)));
        }
        f_ss.fold_record(&EventRecord::Sample(base_sample(t0 + 86_400_000, 0)));
        for i in 0..3u64 {
            push_task(
                &mut f_ss,
                "offpeak:big",
                t0 + 7_200_000 + i * 18_000_000,
                18_000_000,
                512,
                |t| {
                    t.mem_fixed_mb = 16_384;
                    t.mem_mb = Some(16_384);
                },
            );
            push_task(
                &mut f_ss,
                "peak:queued",
                t0 + 10_000 + i * 600_000,
                600_000,
                512,
                |t| {
                    t.mem_fixed_mb = 8_192;
                    t.mem_mb = Some(8_192);
                },
            );
        }
        let rss = f_ss.build_report("ss".into(), DEFAULT_TOP, false);
        assert_eq!(
            (rss.tasks[0].task.as_str(), rss.tasks[1].task.as_str()),
            ("offpeak:big", "peak:queued")
        );
        assert!(!rss.summary.small_savings);

        // 2. Per-worker booked_mb pairs with mem_obs (excluded wide failed runs do not fire over_mem).
        let mut f_pw = TaskFoldState::new(TaskFoldConfig::default());
        for i in 1..=20u64 {
            f_pw.fold_record(&EventRecord::Sample(base_sample(t0 + i * 10_000, 1)));
        }
        for i in 0..7u64 {
            let wf = i < 4;
            push_task(
                &mut f_pw,
                "pw:paired",
                t0 + i * 20_000,
                10_000,
                if wf { 6400 } else { 800 },
                |t| {
                    t.cpus_min = 1;
                    t.cpus_max = 8;
                    t.width = Some(if wf { 8 } else { 1 });
                    t.mem_per_worker_mb = 1024;
                    t.mem_mb = Some(if wf { 8192 } else { 1024 });
                    t.exit = Some(if wf { 1 } else { 0 });
                },
            );
        }
        let rpw = f_pw.build_report("pw".into(), DEFAULT_TOP, false);
        assert_eq!(rpw.tasks[0].booked_mb, 1024);
        assert!(!rpw.tasks[0].gates.over_mem);

        // 2b. Per-worker over_mem: narrow queued run frees <= its own booked GB·h.
        let mut f_pw2 = TaskFoldState::new(TaskFoldConfig::default());
        f_pw2.fold_record(&EventRecord::Sample(base_sample(t0 + 10_000, 1)));
        f_pw2.fold_record(&EventRecord::Sample(base_sample(t0 + 100_000, 0)));
        for (i, w) in [1usize, 8, 8].into_iter().enumerate() {
            push_task(
                &mut f_pw2,
                "pw:narrowq",
                t0 + i as u64 * 50_000,
                10_000,
                if w == 1 { 500 } else { 2000 },
                |t| {
                    t.cpus_min = 1;
                    t.cpus_max = 8;
                    t.width = Some(w);
                    t.mem_per_worker_mb = 1024;
                    t.mem_mb = Some(w * 1024);
                },
            );
        }
        let rpw2 = f_pw2.build_report("pw2".into(), DEFAULT_TOP, false);
        assert!(rpw2.tasks[0].gates.over_mem);
        assert!(
            rpw2.tasks[0].frees_gbh_per_week <= rpw2.tasks[0].booked_queued_gbh_per_week + 1e-9
        );

        // 2c. --container-mem: unsliced/macOS excluded; Linux sliced with client mem uses Bench;
        //     pure container booking uses ContainerMem.
        let mut f_cm = TaskFoldState::new(TaskFoldConfig::default());
        for i in 1..=10u64 {
            f_cm.fold_record(&EventRecord::Sample(base_sample(t0 + i * 10_000, 1)));
        }
        for i in 0..3u64 {
            let st = t0 + i * 20_000;
            push_task(&mut f_cm, "cm:unsliced", st, 10_000, 100, |t| {
                t.mem_fixed_mb = 0;
                t.mem_mb = Some(0);
                t.container_mem_mb = 4096;
                t.container_mem_vm_mb = 4096;
            });
            push_task(&mut f_cm, "cm:mixed", st, 10_000, 1200, |t| {
                t.mem_fixed_mb = 0;
                t.mem_mb = Some(512);
                t.container_mem_mb = 4096;
                t.container_mem_host_mb = 4096;
                t.container_peak_mb = Some(1000);
            });
            push_task(&mut f_cm, "cm:pure", st, 10_000, 1000, |t| {
                t.mem_fixed_mb = 0;
                t.mem_mb = Some(0);
                t.container_mem_mb = 4096;
                t.container_mem_host_mb = 4096;
                t.container_peak_mb = Some(1000);
            });
        }
        let rcm = f_cm.build_report("cm".into(), DEFAULT_TOP, false);
        let u = rcm.tasks.iter().find(|t| t.task == "cm:unsliced").unwrap();
        assert_eq!(u.mem_evidence_runs, 0);
        assert!(!u.gates.over_mem);
        let mx = rcm.tasks.iter().find(|t| t.task == "cm:mixed").unwrap();
        assert!(mx.gates.over_mem && mx.mem_flag_kind == MemFlagKind::Bench);
        let pr = rcm.tasks.iter().find(|t| t.task == "cm:pure").unwrap();
        assert!(pr.gates.over_mem && pr.mem_flag_kind == MemFlagKind::ContainerMem);

        // 3. under_mh ignores shared (dsh>1) runs on stand-in keys.
        let mut f_um = TaskFoldState::new(TaskFoldConfig::default());
        f_um.fold_record(&EventRecord::ServerStart(base_server_start(
            t0,
            Some(vec!["user.slice/app.slice/+([a-z0-9])".into()]),
        )));
        for i in 1..=20u64 {
            f_um.fold_record(&EventRecord::Sample(base_sample(t0 + i * 10_000, 1)));
        }
        for i in 0..3u64 {
            push_standin(
                &mut f_um,
                "docker:under",
                t0 + i * 20_000,
                10_000,
                2048,
                |t| {
                    t.daemon_shared = Some(1);
                    t.daemon_anon_peak_mb = Some(3072);
                },
            );
        }
        let solo_mh = f_um.build_report("um".into(), DEFAULT_TOP, false).tasks[0].under_mh;
        push_standin(
            &mut f_um,
            "docker:under",
            t0 + 400_000,
            3_600_000,
            2048,
            |t| {
                t.daemon_shared = Some(3);
                t.daemon_anon_peak_mb = Some(20_000);
            },
        );
        assert!(
            (f_um.build_report("um".into(), DEFAULT_TOP, false).tasks[0].under_mh - solo_mh).abs()
                < 1e-12
        );

        // 4. Bounded --since retains pre-since samples for a run that started >60s before `since`.
        let since = t0 + 180_000;
        let mut bf = TaskFoldState::new(TaskFoldConfig {
            since_ms: Some(since),
            until_ms: Some(since + 180_000),
            min_runs: 1,
            key_glob: None,
        });
        let mut bs = base_sample(t0 + 70_000, 1);
        bs.mem_backstop = true;
        bf.fold_record(&EventRecord::Sample(bs));
        bf.fold_record(&EventRecord::Sample(base_sample(since + 10_000, 1)));
        push_task(&mut bf, "cross:boundary", t0 + 60_000, 140_000, 500, |t| {
            t.mem_fixed_mb = 4096
        });
        assert_eq!(
            bf.build_report("b".into(), DEFAULT_TOP, false).tasks[0].mem_evidence_runs,
            0
        );

        // Empty log emits None for window bounds.
        let empty = TaskFoldState::new(TaskFoldConfig::default()).build_report(
            "e".into(),
            DEFAULT_TOP,
            false,
        );
        assert_eq!((empty.window.since_ms, empty.window.until_ms), (None, None));
    }
}
