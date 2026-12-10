//! `nicely bench`: sweep widths of one task and fit its CPU knee and memory envelope.
//!
//! Runs the command as a normal governed task at each rigid width (always including width 1, plus
//! one bisect midpoint between the last width that passed the knee threshold and the first that
//! failed), waits for the server's `events-YYYY-MM.jsonl` records, joins `sample` events in each
//! run's `[start, end]` window, and outputs one JSON report on stdout.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use serde::{Serialize, Serializer};

use crate::cli::BenchOptions;
use crate::wrapper::history::{HEADROOM, MIN_MEM_EVIDENCE_MS, fit_upper_envelope};

/// Below 60% mean core utilization past the knee, extra cores sit mostly idle (not enough parallel
/// work); above it, cores stay busy without speeding up (contention on locks, RAM, or I/O).
pub(crate) const UTIL_PARALLELISM_THRESHOLD: f64 = 0.6;

/// Above 20% of wall time spent throttled by cgroup `CPUQuota`, the command is spawning more active
/// threads than `{cpus}` (typically sizing itself from host cores).
pub(crate) const OVERTHREADED_THROTTLE_RATIO: f64 = 0.2;

/// Linux PSI `memory` `some avg10` (%) threshold matching `nicely top`'s warning level.
const LINUX_PSI_WARN_PCT: f64 = 10.0;

/// Bounded timeout waiting for the server to flush `task` events, and the `sample` after the last
/// run, to `events-YYYY-MM.jsonl`. The server samples about every 10 s.
const EVENT_WAIT_TIMEOUT: Duration = Duration::from_secs(30);
const EVENT_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Short bounded poll after each repeat exits to read its flushed `task` event for progress output.
const RUN_EVENT_POLL_TIMEOUT: Duration = Duration::from_millis(200);
const RUN_EVENT_POLL_INTERVAL: Duration = Duration::from_millis(10);

const NO_WIDTH_KNOB_WARNING: &str = "nicely bench: warning: command has no {cpus}; each width only changes NICELY_CPUS/NICELY_WORKERS (plus cgroup CPUQuota on Linux; no OS CPU cap on macOS), so a command that sizes itself from host cores may measure the same or throttle at every width";

const BENCH_HELP: &str = "\
usage: nicely bench --key K [--widths 1,2,4,8|auto] [--repeat N] [--knee-eff 0.5]
                    [--target-cpus N] [--mem SIZE] [--mem-per-worker SIZE]
                    [--class interactive|gate|background] -- CMD... ({cpus})

Sweep rigid CPU widths of one command as normal governed tasks, bisect the
midpoint where scaling flattens, fit an upper memory envelope (with 25%
headroom), and print one JSON report (schema: 1) on stdout. Progress lines and
a per-width timing summary are written to stderr.

Timing:
  runs[].duration_ms and widths[].median_ms measure run time after the server
  grants the task and exclude grant wait. Time spent queued for a grant is
  recorded separately in runs[].wait_ms and shown on stderr.

Options:
  --key <K>                   Task key (required; event task field and history key)
  --widths <1,2,4,8|auto>     Widths to sweep [default: auto] (doubles 1, 2, 4, ...
                              up to host cores; width 1 is always measured)
  --repeat <N>                Runs per width, >= 1 [default: 3]
  --knee-eff <F>              Min marginal efficiency to advance the knee [default: 0.5]
  --target-cpus <N>           Target host cores for CENSORED curves (caps proposed
                              top at 2 * censored_at when target > host)
  --mem <SIZE>                Fixed memory declaration forwarded to each run
  --mem-per-worker <SIZE>     Per-worker memory declaration forwarded to each run
  --class <CLASS>             Queue class forwarded to each run: interactive, gate,
                              or background (default: unset; NICELY_CLASS or background)
  -h, --help                  Print this help and exit

Width knob:
  Pass {cpus} (primary; alias {workers}) in CMD so each width changes the
  command's worker count, or read the NICELY_CPUS (alias NICELY_WORKERS) env
  var exported to every run. On Linux, each governed run also sets a cgroup
  CPUQuota cap (no CPU affinity); on macOS, there is no OS CPU cap, so a
  command that sizes itself from host cores will measure the same at every
  width unless it uses {cpus} or NICELY_CPUS.

JSON output (schema: 1):
  schema, key, label, cmd, host { name, cpus, mem_mb, version }
  widths[]  width, valid, invalid_reason, mem_valid, mem_invalid_reason, noisy,
            warning, median_ms (excludes grant wait), speedup, marginal_eff,
            util, throttled_ratio, runs[]
  runs[]    duration_ms (excludes grant wait), wait_ms (grant queue wait),
            cpu_ms, peak_mb, peak_mc, exit, cpus_outside_max,
            cpus_outside_mean, mem_pressure, samples, granted,
            nested_cpus_max, throttled_usec, throttled_ratio
  knee      width (N | \"all\" | null), verdict (FOUND | CENSORED | SERIAL |
            INSUFFICIENT), reason (PARALLELISM | CONTENTION | null),
            eff_threshold, censored_at, remeasure
  mem       fit (per_worker | fixed_only | unmeasured | failed), fixed_mb,
            per_worker_mb, max_peak_mb, checks[], advice
  proposed  cpus, mem, mem_per_worker (memory never lowers proposed.cpus)
  notes     Caveats (overthreading, nested nicely clamps, flat/short memory)

Exit codes:
  0   All runs succeeded and memory fit succeeded (or was unmeasured)
  1   A run failed, events were missing, or a ranged task's memory could not be fitted
  64  Invalid CLI usage or flag values

Example:
  nicely bench --key api:test --class gate -- cargo test -j '{cpus}' -- --test-threads='{cpus}'
";

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct BenchReport {
    pub schema: u32,
    pub key: String,
    pub label: String,
    pub cmd: Vec<String>,
    pub host: HostInfo,
    pub widths: Vec<WidthReport>,
    pub knee: KneeReport,
    pub mem: MemReport,
    pub proposed: Proposed,
    pub notes: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct HostInfo {
    pub name: String,
    pub cpus: usize,
    pub mem_mb: usize,
    pub version: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct RunRecord {
    /// Run duration from grant start to exit (excludes grant/queue wait).
    pub duration_ms: u64,
    /// Time spent waiting in the server queue for a grant.
    pub wait_ms: u64,
    pub cpu_ms: Option<u64>,
    pub peak_mb: u64,
    pub peak_mc: Option<u64>,
    pub exit: Option<i32>,
    pub cpus_outside_max: f64,
    pub cpus_outside_mean: f64,
    pub mem_pressure: bool,
    /// Server samples covering the run; 0 means its outside load and memory pressure are unknown.
    pub samples: usize,
    /// CPUs the server granted; below the width asked when the pool was short.
    pub granted: Option<usize>,
    /// Widest CPU top declared by a nicely task the command ran inside the run (clamped to the
    /// run's grant). Below the width, those declarations, not the width, set what the run used.
    pub nested_cpus_max: Option<usize>,
    pub throttled_usec: Option<u64>,
    pub throttled_ratio: Option<f64>,
    /// True when the task event shows container work ran outside nicely's cgroup measurement
    /// (for example on macOS, on Linux without a task slice, or for an `--unmeasured` Docker task).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub container_unmeasured: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum InvalidReason {
    OutsideLoad,
    MemPressure,
    Failed,
    Unsampled,
    ShortGrant,
    NestedClamp,
    ContainerUnmeasured,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct WidthReport {
    pub width: usize,
    pub valid: bool,
    pub invalid_reason: Option<InvalidReason>,
    pub mem_valid: bool,
    pub mem_invalid_reason: Option<InvalidReason>,
    pub noisy: bool,
    pub warning: Option<&'static str>,
    pub median_ms: Option<f64>,
    pub speedup: Option<f64>,
    pub marginal_eff: Option<f64>,
    pub util: Option<f64>,
    pub throttled_ratio: Option<f64>,
    pub runs: Vec<RunRecord>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KneeWidth {
    Fixed(usize),
    All,
}

impl Serialize for KneeWidth {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match *self {
            Self::Fixed(n) => serializer.serialize_u64(n as u64),
            Self::All => serializer.serialize_str("all"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum Verdict {
    Found,
    Censored,
    Serial,
    Insufficient,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum KneeReason {
    Parallelism,
    Contention,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct KneeReport {
    pub width: Option<KneeWidth>,
    pub verdict: Verdict,
    pub reason: Option<KneeReason>,
    pub eff_threshold: f64,
    pub censored_at: Option<usize>,
    pub remeasure: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MemFitKind {
    PerWorker,
    FixedOnly,
    /// No run (or fewer than 2 widths for a ranged task) lasted long enough for the wrapper's
    /// memory sampler to see its peak.
    Unmeasured,
    /// A ranged task had fewer than 2 memory-valid widths or failed its per-width envelope check.
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct MemWidthCheck {
    pub width: usize,
    pub peak_mb: u64,
    pub required_mb: u64,
    pub fitted_mb: u64,
    pub ok: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct MemReport {
    pub fit: MemFitKind,
    pub fixed_mb: u64,
    pub per_worker_mb: u64,
    pub max_peak_mb: u64,
    pub checks: Vec<MemWidthCheck>,
    pub advice: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct Proposed {
    pub cpus: Option<String>,
    pub mem: Option<String>,
    pub mem_per_worker: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Analysis {
    pub widths: Vec<WidthReport>,
    pub knee: KneeReport,
    pub mem: MemReport,
    pub proposed: Proposed,
    pub notes: Vec<String>,
}

/// Pure scaling and memory analysis over collected per-width run records.
pub(crate) fn analyze(
    inputs: &[(usize, Vec<RunRecord>)],
    machine_cpus: usize,
    eff_threshold: f64,
    target_cpus: Option<usize>,
) -> Analysis {
    let mut sorted: Vec<(usize, Vec<RunRecord>)> = inputs.to_vec();
    sorted.sort_by_key(|(w, _)| *w);

    let outside_limit = (machine_cpus / 8).max(1) as f64;
    let mut widths: Vec<WidthReport> = sorted
        .into_iter()
        .map(|(width, runs)| {
            let invalid_reason = if runs.is_empty() || runs.iter().any(|r| r.exit != Some(0)) {
                Some(InvalidReason::Failed)
            } else if runs.iter().any(|r| r.granted.is_some_and(|g| g < width)) {
                Some(InvalidReason::ShortGrant)
            } else if runs
                .iter()
                .any(|r| r.nested_cpus_max.is_some_and(|n| n < width))
            {
                Some(InvalidReason::NestedClamp)
            } else if runs.iter().any(|r| r.container_unmeasured) {
                Some(InvalidReason::ContainerUnmeasured)
            } else if runs.iter().any(|r| r.samples == 0) {
                Some(InvalidReason::Unsampled)
            } else if runs.iter().any(|r| r.mem_pressure) {
                Some(InvalidReason::MemPressure)
            } else if runs.iter().any(|r| r.cpus_outside_max > outside_limit) {
                Some(InvalidReason::OutsideLoad)
            } else {
                None
            };
            // Outside load and unsampled runs qualify timings only; memory peaks barely move with
            // host CPU load, so only run failures, short grants, nested clamps, unmeasured
            // container work, and memory pressure disqualify a width for memory fitting.
            let mem_invalid_reason = if runs.is_empty() || runs.iter().any(|r| r.exit != Some(0)) {
                Some(InvalidReason::Failed)
            } else if runs.iter().any(|r| r.granted.is_some_and(|g| g < width)) {
                Some(InvalidReason::ShortGrant)
            } else if runs
                .iter()
                .any(|r| r.nested_cpus_max.is_some_and(|n| n < width))
            {
                Some(InvalidReason::NestedClamp)
            } else if runs.iter().any(|r| r.container_unmeasured) {
                Some(InvalidReason::ContainerUnmeasured)
            } else if runs.iter().any(|r| r.mem_pressure) {
                Some(InvalidReason::MemPressure)
            } else {
                None
            };
            let median_ms = median_duration_ms(&runs);
            let util = mean_util(&runs, width);
            let throttled_ratio = mean_throttled_ratio(&runs);
            let warning = throttled_ratio
                .filter(|&r| r > OVERTHREADED_THROTTLE_RATIO)
                .map(|_| "overthreaded");
            WidthReport {
                width,
                valid: invalid_reason.is_none(),
                invalid_reason,
                mem_valid: mem_invalid_reason.is_none(),
                mem_invalid_reason,
                noisy: false,
                warning,
                median_ms,
                speedup: None,
                marginal_eff: None,
                util,
                throttled_ratio,
                runs,
            }
        })
        .collect();

    let valid_indices: Vec<usize> = widths
        .iter()
        .enumerate()
        .filter(|(_, w)| w.valid && w.median_ms.is_some_and(|m| m > 0.0))
        .map(|(i, _)| i)
        .collect();

    let mut last_clean_pass_idx = valid_indices.first().copied();
    let mut saw_clean_pass = false;
    let mut first_clean_fail_idx = None;

    if let Some(&base_idx) = valid_indices.first() {
        let base_ms = widths[base_idx].median_ms.unwrap();
        for &idx in &valid_indices {
            let cur_ms = widths[idx].median_ms.unwrap();
            widths[idx].speedup = Some(base_ms / cur_ms);
        }

        let mut anchor_idx = base_idx;
        let mut knee_decided = false;
        for &idx in valid_indices.iter().skip(1) {
            let prev_w = widths[anchor_idx].width;
            let prev_ms = widths[anchor_idx].median_ms.unwrap();
            let prev_sp = widths[anchor_idx].speedup.unwrap();

            let cur_w = widths[idx].width;
            let cur_ms = widths[idx].median_ms.unwrap();
            let cur_sp = widths[idx].speedup.unwrap();
            let dw = (cur_w.saturating_sub(prev_w)).max(1) as f64;

            let meff = (cur_sp - prev_sp) / dw;
            widths[idx].marginal_eff = Some(meff);

            // Spread > 0.5 * gain marks a step noisy. When a flat or slowed-down step fails the
            // knee threshold, compare against the gain needed to cross the threshold so ordinary
            // low jitter on a genuinely serial or flattened tail does not falsely look noisy.
            let spread = duration_spread_ms(&widths[idx].runs);
            let gain = prev_ms - cur_ms;
            let needed_sp = prev_sp + eff_threshold * dw;
            let needed_gain = if needed_sp > 0.0 {
                (prev_ms - base_ms / needed_sp).max(0.0)
            } else {
                0.0
            };
            let ref_gain = gain.max(needed_gain);
            let noisy = spread > 0 && (spread as f64) > 0.5 * ref_gain;
            widths[idx].noisy = noisy;

            if !noisy {
                anchor_idx = idx;
                if !knee_decided {
                    if meff >= eff_threshold {
                        last_clean_pass_idx = Some(idx);
                        saw_clean_pass = true;
                    } else {
                        first_clean_fail_idx = Some(idx);
                        knee_decided = true;
                    }
                }
            }
        }
    }

    let knee = if valid_indices.len() < 2 {
        KneeReport {
            width: None,
            verdict: Verdict::Insufficient,
            reason: None,
            eff_threshold,
            censored_at: None,
            remeasure: false,
        }
    } else if let Some(fail_idx) = first_clean_fail_idx {
        let pass_idx = last_clean_pass_idx.unwrap();
        let knee_w = widths[pass_idx].width;
        let verdict = if pass_idx == valid_indices[0] && knee_w == 1 {
            Verdict::Serial
        } else {
            Verdict::Found
        };
        let reason = widths[fail_idx].util.map(|u| {
            if u < UTIL_PARALLELISM_THRESHOLD {
                KneeReason::Parallelism
            } else {
                KneeReason::Contention
            }
        });
        KneeReport {
            width: Some(KneeWidth::Fixed(knee_w)),
            verdict,
            reason,
            eff_threshold,
            censored_at: None,
            remeasure: false,
        }
    } else if saw_clean_pass && last_clean_pass_idx == valid_indices.last().copied() {
        let widest = widths[last_clean_pass_idx.unwrap()].width;
        KneeReport {
            width: Some(KneeWidth::All),
            verdict: Verdict::Censored,
            reason: None,
            eff_threshold,
            censored_at: Some(widest),
            remeasure: true,
        }
    } else {
        KneeReport {
            width: None,
            verdict: Verdict::Insufficient,
            reason: None,
            eff_threshold,
            censored_at: None,
            remeasure: false,
        }
    };

    let (mem, mem_note) = fit_memory(&widths);

    // Memory never lowers the CPU top; the governor clamps by host memory at runtime.
    let proposed_cpus = match (knee.verdict, knee.width, knee.censored_at) {
        (Verdict::Serial, _, _) => Some("1".into()),
        (Verdict::Found, Some(KneeWidth::Fixed(k)), _) => Some(if k == 1 {
            "1".into()
        } else {
            format!("1..{k}")
        }),
        (Verdict::Censored, _, Some(w)) => {
            if w == machine_cpus && target_cpus.is_none_or(|t| t <= machine_cpus) {
                Some("1..all".into())
            } else {
                Some(format!("1..{}", w.saturating_mul(2)))
            }
        }
        _ => None,
    };

    let proposed = Proposed {
        cpus: proposed_cpus,
        mem: (mem.fit != MemFitKind::Failed && mem.fixed_mb > 0)
            .then(|| format_size_mb(mem.fixed_mb)),
        mem_per_worker: (mem.fit != MemFitKind::Failed && mem.per_worker_mb > 0)
            .then(|| format_size_mb(mem.per_worker_mb)),
    };

    let mut notes = Vec::new();
    if let Some(note) = mem_note {
        notes.push(note);
    } else if mem.fit == MemFitKind::Unmeasured {
        notes.push(format!(
            "no run lasted {MIN_MEM_EVIDENCE_MS} ms, too short for nicely to see its memory peak: no memory proposal; keep the current memory declaration"
        ));
    }
    if widths
        .iter()
        .any(|w| w.invalid_reason == Some(InvalidReason::NestedClamp))
    {
        notes.push(
            "the command runs nicely tasks of its own, whose --cpus tops are below some widths, so those widths measured the inner tasks' tops: bench the unwrapped inner command instead".into(),
        );
    }
    let overthreaded: Vec<String> = widths
        .iter()
        .filter(|w| w.warning == Some("overthreaded"))
        .map(|w| w.width.to_string())
        .collect();
    if !overthreaded.is_empty() {
        notes.push(format!(
            "overthreaded at width(s) {} (throttled_ratio > {OVERTHREADED_THROTTLE_RATIO}): command likely sizes threads from host cores rather than {{cpus}}",
            overthreaded.join(", ")
        ));
    }

    Analysis {
        widths,
        knee,
        mem,
        proposed,
        notes,
    }
}

fn width_mem_peak(w: &WidthReport) -> Option<u64> {
    w.runs
        .iter()
        .filter(|r| r.duration_ms >= MIN_MEM_EVIDENCE_MS)
        .map(|r| r.peak_mb)
        .max()
}

fn verify_mem_fit(peaks: &[(usize, u64)], fixed_mb: u64, per_worker_mb: u64) -> Vec<MemWidthCheck> {
    peaks
        .iter()
        .map(|&(width, peak_mb)| {
            let required_mb = (peak_mb as f64 * HEADROOM).ceil() as u64;
            let fitted_mb = fixed_mb.saturating_add(per_worker_mb.saturating_mul(width as u64));
            let ok = (fitted_mb as f64) >= (peak_mb as f64) * HEADROOM;
            MemWidthCheck {
                width,
                peak_mb,
                required_mb,
                fitted_mb,
                ok,
            }
        })
        .collect()
}

fn recommended_repeat(widths: &[WidthReport]) -> usize {
    widths
        .iter()
        .map(|w| w.runs.len())
        .max()
        .unwrap_or(0)
        .max(2)
}

fn describe_mem_invalid_width(w: &WidthReport) -> String {
    match w.mem_invalid_reason {
        Some(InvalidReason::Failed) => {
            if w.runs.is_empty() {
                format!("width {} produced no events", w.width)
            } else {
                let mut codes: Vec<i32> = w
                    .runs
                    .iter()
                    .filter_map(|r| r.exit.filter(|&c| c != 0))
                    .collect();
                codes.sort_unstable();
                codes.dedup();
                match codes.as_slice() {
                    [] => format!("width {} failed (no exit status)", w.width),
                    [code] => format!("width {} failed (exit {code})", w.width),
                    many => {
                        let joined = many
                            .iter()
                            .map(|c| c.to_string())
                            .collect::<Vec<_>>()
                            .join(", ");
                        format!("width {} failed (exits {joined})", w.width)
                    }
                }
            }
        }
        Some(InvalidReason::ShortGrant) => {
            if let Some(granted) = w.runs.iter().filter_map(|r| r.granted).min() {
                format!(
                    "width {} got short grant ({granted} < {} CPUs)",
                    w.width, w.width
                )
            } else {
                format!("width {} got short grant", w.width)
            }
        }
        Some(InvalidReason::NestedClamp) => {
            if let Some(nested) = w.runs.iter().filter_map(|r| r.nested_cpus_max).min() {
                format!(
                    "width {} was clamped by nested nicely ({nested} < {} CPUs)",
                    w.width, w.width
                )
            } else {
                format!("width {} was clamped by nested nicely", w.width)
            }
        }
        Some(InvalidReason::MemPressure) => format!("width {} hit memory pressure", w.width),
        Some(InvalidReason::ContainerUnmeasured) => {
            format!("width {} had unmeasured container work", w.width)
        }
        _ => format!("width {} was unusable for memory", w.width),
    }
}

fn format_width_list(widths: &[usize]) -> (&'static str, String) {
    let mut uniq: Vec<usize> = widths.to_vec();
    uniq.sort_unstable();
    uniq.dedup();
    let list = uniq
        .iter()
        .map(|w| w.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let noun = if uniq.len() == 1 { "width" } else { "widths" };
    (noun, list)
}

fn format_rerun_advice(rerun_widths: &[usize], repeat: usize, reasons: &[String]) -> String {
    let (noun, width_list) = format_width_list(rerun_widths);
    format!(
        "rerun {noun} {width_list} with --repeat {repeat}: {}",
        reasons.join("; ")
    )
}

fn format_unusable_advice(
    rerun_widths: &[usize],
    clamped_widths: &[usize],
    repeat: usize,
    reasons: &[String],
) -> String {
    match (rerun_widths.is_empty(), clamped_widths.is_empty()) {
        (false, true) => format_rerun_advice(rerun_widths, repeat, reasons),
        (true, false) => format!(
            "bench the unwrapped inner command instead: {}",
            reasons.join("; ")
        ),
        (false, false) => {
            let (rerun_noun, rerun_list) = format_width_list(rerun_widths);
            let (clamp_noun, clamp_list) = format_width_list(clamped_widths);
            format!(
                "rerun {rerun_noun} {rerun_list} with --repeat {repeat}, and bench the unwrapped inner command for clamped {clamp_noun} {clamp_list}: {}",
                reasons.join("; ")
            )
        }
        (true, true) => reasons.join("; "),
    }
}

/// Upper-envelope memory fit `peak_mb <= fixed + per_worker * w` with history's 25% headroom.
fn fit_memory(widths: &[WidthReport]) -> (MemReport, Option<String>) {
    let distinct_widths: BTreeSet<usize> = widths.iter().map(|w| w.width).collect();
    let is_ranged = distinct_widths.len() >= 2;

    let mut valid_peaks_map: BTreeMap<usize, u64> = BTreeMap::new();
    for w in widths.iter().filter(|w| w.mem_valid) {
        if let Some(p) = width_mem_peak(w) {
            valid_peaks_map
                .entry(w.width)
                .and_modify(|m| *m = (*m).max(p))
                .or_insert(p);
        }
    }
    let valid_peaks: Vec<(usize, u64)> = valid_peaks_map.into_iter().collect();

    let any_evidence_max = widths.iter().filter_map(width_mem_peak).max();
    let max_peak_mb = valid_peaks
        .iter()
        .map(|&(_, p)| p)
        .max()
        .or(any_evidence_max)
        .unwrap_or(0);

    if widths
        .iter()
        .any(|w| w.mem_invalid_reason == Some(InvalidReason::ContainerUnmeasured))
    {
        return (
            MemReport {
                fit: MemFitKind::Unmeasured,
                fixed_mb: 0,
                per_worker_mb: 0,
                max_peak_mb,
                checks: Vec::new(),
                advice: None,
            },
            Some("container not measured on this host".to_string()),
        );
    }

    if !is_ranged {
        if any_evidence_max.is_none() {
            return (
                MemReport {
                    fit: MemFitKind::Unmeasured,
                    fixed_mb: 0,
                    per_worker_mb: 0,
                    max_peak_mb: 0,
                    checks: Vec::new(),
                    advice: None,
                },
                None,
            );
        }
        let fixed_mb = (max_peak_mb as f64 * HEADROOM).ceil() as u64;
        let checks = verify_mem_fit(&valid_peaks, fixed_mb, 0);
        return (
            MemReport {
                fit: MemFitKind::FixedOnly,
                fixed_mb,
                per_worker_mb: 0,
                max_peak_mb,
                checks,
                advice: None,
            },
            None,
        );
    }

    if valid_peaks.len() < 2 {
        let unusable: Vec<&WidthReport> = widths.iter().filter(|w| !w.mem_valid).collect();
        if any_evidence_max.is_none() || unusable.is_empty() {
            let note = if valid_peaks.is_empty() {
                None
            } else {
                Some(format!(
                    "fewer than 2 widths lasted {MIN_MEM_EVIDENCE_MS} ms, too short for nicely to fit per-worker memory across widths: no memory proposal; keep the current memory declaration"
                ))
            };
            return (
                MemReport {
                    fit: MemFitKind::Unmeasured,
                    fixed_mb: 0,
                    per_worker_mb: 0,
                    max_peak_mb: if valid_peaks.is_empty() {
                        0
                    } else {
                        max_peak_mb
                    },
                    checks: Vec::new(),
                    advice: None,
                },
                note,
            );
        }

        let rerun_widths: Vec<usize> = unusable
            .iter()
            .filter(|w| w.mem_invalid_reason != Some(InvalidReason::NestedClamp))
            .map(|w| w.width)
            .collect();
        let clamped_widths: Vec<usize> = unusable
            .iter()
            .filter(|w| w.mem_invalid_reason == Some(InvalidReason::NestedClamp))
            .map(|w| w.width)
            .collect();
        let mut reasons: Vec<String> = unusable
            .iter()
            .map(|w| describe_mem_invalid_width(w))
            .collect();
        for w in widths
            .iter()
            .filter(|w| w.mem_valid && width_mem_peak(w).is_none())
        {
            reasons.push(format!(
                "width {} ran under {MIN_MEM_EVIDENCE_MS} ms (no memory evidence)",
                w.width
            ));
        }
        let advice = format_unusable_advice(
            &rerun_widths,
            &clamped_widths,
            recommended_repeat(widths),
            &reasons,
        );
        return (
            MemReport {
                fit: MemFitKind::Failed,
                fixed_mb: 0,
                per_worker_mb: 0,
                max_peak_mb,
                checks: Vec::new(),
                advice: Some(advice),
            },
            None,
        );
    }

    let (fixed_raw, per_worker_raw) =
        fit_upper_envelope(&valid_peaks).expect("valid_peaks has at least two distinct widths");

    let (fit, fixed_mb, per_worker_mb, flat_note) = if per_worker_raw > 0.0 {
        (
            MemFitKind::PerWorker,
            (fixed_raw * HEADROOM).ceil() as u64,
            (per_worker_raw * HEADROOM).ceil() as u64,
            None,
        )
    } else {
        (
            MemFitKind::FixedOnly,
            (max_peak_mb as f64 * HEADROOM).ceil() as u64,
            0,
            Some(
                "memory peaks were flat across widths (per-worker slope is 0); using fixed_only fit"
                    .to_string(),
            ),
        )
    };

    let checks = verify_mem_fit(&valid_peaks, fixed_mb, per_worker_mb);
    let failed_checks: Vec<&MemWidthCheck> = checks.iter().filter(|c| !c.ok).collect();
    if !failed_checks.is_empty() {
        let rerun_widths: Vec<usize> = failed_checks.iter().map(|c| c.width).collect();
        let reasons: Vec<String> = failed_checks
            .iter()
            .map(|c| {
                format!(
                    "width {} exceeded fit ({}M < {}M required for {}M peak)",
                    c.width, c.fitted_mb, c.required_mb, c.peak_mb
                )
            })
            .collect();
        let advice = format_rerun_advice(&rerun_widths, recommended_repeat(widths), &reasons);
        return (
            MemReport {
                fit: MemFitKind::Failed,
                fixed_mb,
                per_worker_mb,
                max_peak_mb,
                checks,
                advice: Some(advice),
            },
            None,
        );
    }

    (
        MemReport {
            fit,
            fixed_mb,
            per_worker_mb,
            max_peak_mb,
            checks,
            advice: None,
        },
        flat_note,
    )
}

fn median_u64(values: &[u64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut d = values.to_vec();
    d.sort_unstable();
    let mid = d.len() / 2;
    if d.len() % 2 == 1 {
        Some(d[mid] as f64)
    } else {
        Some((d[mid - 1] as f64 + d[mid] as f64) / 2.0)
    }
}

fn median_duration_ms(runs: &[RunRecord]) -> Option<f64> {
    let d: Vec<u64> = runs.iter().map(|r| r.duration_ms).collect();
    median_u64(&d)
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct WidthTimingSummary {
    pub width: usize,
    pub runs: usize,
    pub median_run_ms: Option<f64>,
    pub total_run_ms: u64,
    pub median_wait_ms: Option<f64>,
    pub total_wait_ms: u64,
    pub max_wait_ms: u64,
}

/// Computes per-width run-time vs grant-wait statistics once events are joined.
pub(crate) fn summarize_widths(widths: &[WidthReport]) -> Vec<WidthTimingSummary> {
    widths
        .iter()
        .map(|w| {
            let run_ms: Vec<u64> = w.runs.iter().map(|r| r.duration_ms).collect();
            let wait_ms: Vec<u64> = w.runs.iter().map(|r| r.wait_ms).collect();
            WidthTimingSummary {
                width: w.width,
                runs: w.runs.len(),
                median_run_ms: median_u64(&run_ms),
                total_run_ms: run_ms.iter().copied().sum(),
                median_wait_ms: median_u64(&wait_ms),
                total_wait_ms: wait_ms.iter().copied().sum(),
                max_wait_ms: wait_ms.iter().copied().max().unwrap_or(0),
            }
        })
        .collect()
}

pub(crate) fn format_width_summary(s: &WidthTimingSummary) -> String {
    match s.runs {
        0 => format!("nicely bench:   width {} (0 runs): no events", s.width),
        1 => format!(
            "nicely bench:   width {} (1 run): ran {:.1}s, queued {:.1}s",
            s.width,
            s.total_run_ms as f64 / 1000.0,
            s.total_wait_ms as f64 / 1000.0,
        ),
        n => format!(
            "nicely bench:   width {} ({n} runs): ran median {:.1}s (total {:.1}s), queued median {:.1}s (total {:.1}s, max {:.1}s)",
            s.width,
            s.median_run_ms.unwrap_or(0.0) / 1000.0,
            s.total_run_ms as f64 / 1000.0,
            s.median_wait_ms.unwrap_or(0.0) / 1000.0,
            s.total_wait_ms as f64 / 1000.0,
            s.max_wait_ms as f64 / 1000.0,
        ),
    }
}

/// Whether the command references `{cpus}` (or its `{workers}` / `NICELY_CPUS` / `NICELY_WORKERS`
/// alternatives) so varying width changes the command's own worker count.
pub(crate) fn command_has_width_knob(cmd: &[String]) -> bool {
    cmd.iter().any(|arg| {
        arg.contains("{cpus}")
            || arg.contains("{workers}")
            || arg.contains("NICELY_CPUS")
            || arg.contains("NICELY_WORKERS")
    })
}

fn format_run_progress(
    phase: &str,
    width: usize,
    run_idx: usize,
    repeat: usize,
    exit_code: i32,
    wall_s: f64,
    timing: Option<(u64, u64)>,
) -> String {
    match timing {
        Some((wait_ms, duration_ms)) => format!(
            "nicely bench: {phase}width {width} run {run_idx}/{repeat}: exit {exit_code} after {wall_s:.1}s wall (queued {:.1}s, ran {:.1}s)",
            wait_ms as f64 / 1000.0,
            duration_ms as f64 / 1000.0,
        ),
        None => format!(
            "nicely bench: {phase}width {width} run {run_idx}/{repeat}: exit {exit_code} after {wall_s:.1}s (wall, includes queue wait)"
        ),
    }
}

fn duration_spread_ms(runs: &[RunRecord]) -> u64 {
    let Some(min) = runs.iter().map(|r| r.duration_ms).min() else {
        return 0;
    };
    let max = runs.iter().map(|r| r.duration_ms).max().unwrap_or(min);
    max.saturating_sub(min)
}

fn mean_util(runs: &[RunRecord], width: usize) -> Option<f64> {
    if width == 0 {
        return None;
    }
    let (mut sum, mut count) = (0.0, 0usize);
    for r in runs {
        if let Some(cpu) = r.cpu_ms
            && r.duration_ms > 0
        {
            sum += cpu as f64 / (width as f64 * r.duration_ms as f64);
            count += 1;
        }
    }
    (count > 0).then(|| sum / count as f64)
}

fn mean_throttled_ratio(runs: &[RunRecord]) -> Option<f64> {
    let (mut sum, mut count) = (0.0, 0usize);
    for r in runs {
        if let Some(ratio) = r.throttled_ratio {
            sum += ratio;
            count += 1;
        }
    }
    (count > 0).then(|| sum / count as f64)
}

/// Returns the integer midpoint width between the last width that passed the knee threshold and
/// the first that failed, if any unmeasured integer lies strictly between them.
pub(crate) fn bisect_width(analysis: &Analysis) -> Option<usize> {
    let lo = match (analysis.knee.verdict, analysis.knee.width) {
        (Verdict::Found | Verdict::Serial, Some(KneeWidth::Fixed(w))) => w,
        _ => return None,
    };
    let hi = analysis
        .widths
        .iter()
        .find(|w| w.width > lo && w.valid && !w.noisy)?
        .width;
    if hi.saturating_sub(lo) <= 1 {
        return None;
    }
    let mid = lo + (hi - lo) / 2;
    if analysis.widths.iter().any(|w| w.width == mid) {
        return None;
    }
    Some(mid)
}

/// Doubling widths `1, 2, 4, ...` up to `machine_cpus`, always including `machine_cpus`.
pub(crate) fn auto_widths(machine_cpus: usize) -> Vec<usize> {
    let cap = machine_cpus.max(1);
    let mut out = Vec::new();
    let mut w = 1usize;
    while w < cap {
        out.push(w);
        match w.checked_mul(2) {
            Some(next) => w = next,
            None => break,
        }
    }
    if out.last().copied() != Some(cap) {
        out.push(cap);
    }
    out
}

/// Parses `--widths` (`"auto"` or comma-separated positive integers), always including width `1`.
pub(crate) fn parse_widths(spec: &str, machine_cpus: usize) -> Result<Vec<usize>, String> {
    if spec == "auto" {
        return Ok(auto_widths(machine_cpus));
    }
    if spec.is_empty() {
        return Err("empty --widths".into());
    }
    let mut out = Vec::new();
    for part in spec.split(',') {
        let w: usize = part
            .trim()
            .parse()
            .map_err(|_| format!("invalid width {part:?}"))?;
        if w == 0 {
            return Err("widths must be >= 1".into());
        }
        out.push(w);
    }
    out.push(1);
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

/// Formats a whole-MB memory size into a lossless CLI size string (`G` when exact, else `M`).
pub(crate) fn format_size_mb(mb: u64) -> String {
    if mb >= 1024 && mb.is_multiple_of(1024) {
        format!("{}G", mb / 1024)
    } else {
        format!("{mb}M")
    }
}

/// Replaces characters outside `[A-Za-z0-9-]` with `_` for a safe, single-token `NICELY_LABEL`.
pub(crate) fn sanitize_key(key: &str) -> String {
    let s: String = key
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '_'
            }
        })
        .take(64)
        .collect();
    if s.is_empty() { "task".into() } else { s }
}

/// Whether a machine `sample` event indicates memory pressure.
///
/// On macOS, `"normal"` and `"unknown"` are healthy while `"warn"` and `"critical"` indicate
/// pressure. On Linux, healthy machines emit `"psi 0.00%"`, so `psi N%` counts as pressure once
/// it reaches `LINUX_PSI_WARN_PCT` (matching `nicely top`), or whenever `mem_backstop` is true.
pub(crate) fn sample_has_mem_pressure(mem_backstop: bool, pressure: &str) -> bool {
    if mem_backstop {
        return true;
    }
    if matches!(pressure, "normal" | "unknown" | "") {
        return false;
    }
    if let Some(pct) = pressure
        .strip_prefix("psi ")
        .and_then(|p| p.trim_end_matches('%').parse::<f64>().ok())
    {
        return pct >= LINUX_PSI_WARN_PCT;
    }
    true
}

#[derive(Clone, Debug)]
struct RawTaskEvent {
    requested_width: usize,
    granted: Option<usize>,
    nested_cpus_max: Option<usize>,
    start_ms: u64,
    end_ms: u64,
    duration_ms: u64,
    wait_ms: u64,
    cpu_ms: Option<u64>,
    peak_mb: u64,
    peak_mc: Option<u64>,
    exit: Option<i32>,
    throttled_usec: Option<u64>,
    /// Measurement path reported on the `task` event (`"rootful-twin"` or `"unmeasured"`).
    container_cgroup: Option<String>,
    /// Observed container peak memory (MB), present on sliced Linux runs with declared container memory.
    container_peak_mb: Option<u64>,
    /// True when the task declared `--container-mem` or `--container-mem-per-worker`.
    container_mem_declared: bool,
    /// Docker daemon (`docker.service`) memory delta (MB) recorded for `--unmeasured` Linux tasks.
    docker_daemon_peak_mb: Option<u64>,
}

#[derive(Clone, Debug)]
struct RawSampleEvent {
    t: u64,
    cores_outside: f64,
    pressure: String,
    mem_backstop: bool,
}

/// Where this bench's events can be: its start month's file from the offset it had when the bench
/// started (a month's file can be tens of MB), and the next month's file whole.
fn event_paths(
    state_dir: &Path,
    start_ms: u64,
    start_offset: u64,
    end_ms: u64,
) -> Vec<(PathBuf, u64)> {
    let p1 = crate::events::month_path(state_dir, start_ms);
    let p2 = crate::events::month_path(state_dir, end_ms);
    if p1 == p2 {
        vec![(p1, start_offset)]
    } else {
        vec![(p1, start_offset), (p2, 0)]
    }
}

fn read_matching_events(
    paths: &[(PathBuf, u64)],
    label: &str,
    key: &str,
) -> (Vec<RawTaskEvent>, Vec<RawSampleEvent>) {
    let mut tasks = Vec::new();
    let mut samples = Vec::new();
    // (start_ms, declared CPU top) of nested nicely tasks in this bench's runs. Their grants
    // don't say whether a declaration capped the run: siblings split the parent's grant.
    let mut nested: Vec<(u64, usize)> = Vec::new();
    for (path, offset) in paths {
        let Ok(mut file) = File::open(path) else {
            continue;
        };
        // A file shorter than the offset was replaced: read it whole.
        if file.metadata().is_ok_and(|m| m.len() >= *offset) {
            let _ = file.seek(SeekFrom::Start(*offset));
        }
        let reader = BufReader::new(file);
        for line in reader.lines().map_while(Result::ok) {
            if !line.contains(label) && !line.contains("\"sample\"") {
                continue;
            }
            let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
                continue;
            };
            match v["kind"].as_str() {
                Some("task") => {
                    if v["run"].as_str() != Some(label) {
                        continue;
                    }
                    // A command that itself invokes `nicely` runs nested tasks, attached to the
                    // run they started in below.
                    if v.get("parent").is_some_and(|p| !p.is_null()) {
                        if let (Some(start), Some(w)) =
                            (v["start_ms"].as_u64(), v["cpus_max"].as_u64())
                        {
                            nested.push((start, w as usize));
                        }
                        continue;
                    }
                    if v["task"].as_str() != Some(key) {
                        continue;
                    }
                    let t = v["t"].as_u64().unwrap_or(0);
                    let duration_ms = v["duration_ms"].as_u64().unwrap_or(0);
                    let start_ms = v["start_ms"]
                        .as_u64()
                        .unwrap_or_else(|| t.saturating_sub(duration_ms));
                    let end_ms = t.max(start_ms);
                    let requested_width = v["cpus_min"]
                        .as_u64()
                        .or_else(|| v["width"].as_u64())
                        .unwrap_or(1) as usize;
                    let ran = v["ran"].as_bool().unwrap_or(false);
                    let exit = if ran {
                        v["exit"].as_i64().map(|x| x as i32)
                    } else {
                        None
                    };
                    tasks.push(RawTaskEvent {
                        requested_width,
                        granted: v["width"].as_u64().map(|w| w as usize),
                        nested_cpus_max: None,
                        start_ms,
                        end_ms,
                        duration_ms,
                        wait_ms: v["wait_ms"].as_u64().unwrap_or(0),
                        cpu_ms: v["cpu_ms"].as_u64(),
                        peak_mb: v["peak_mb"].as_u64().unwrap_or(0),
                        peak_mc: v["peak_mc"].as_u64(),
                        exit,
                        throttled_usec: v["throttled_usec"].as_u64(),
                        container_cgroup: v["container_cgroup"].as_str().map(String::from),
                        container_peak_mb: v["container_peak_mb"].as_u64(),
                        container_mem_declared: v["container_mem_mb"].as_u64().unwrap_or(0) > 0
                            || v["container_mem_per_worker_mb"].as_u64().unwrap_or(0) > 0,
                        docker_daemon_peak_mb: v["daemon_peak_mb"].as_u64(),
                    });
                }
                Some("sample") => {
                    let Some(t) = v["t"].as_u64() else {
                        continue;
                    };
                    samples.push(RawSampleEvent {
                        t,
                        cores_outside: v["cores_outside"].as_f64().unwrap_or(0.0).max(0.0),
                        pressure: v["pressure"].as_str().unwrap_or("unknown").to_string(),
                        mem_backstop: v["mem_backstop"].as_bool().unwrap_or(false),
                    });
                }
                _ => {}
            }
        }
    }
    for task in &mut tasks {
        task.nested_cpus_max = nested
            .iter()
            .filter(|(start, _)| (task.start_ms..=task.end_ms).contains(start))
            .map(|&(_, w)| w)
            .max();
    }
    (tasks, samples)
}

fn join_runs(
    tasks: &[RawTaskEvent],
    samples: &[RawSampleEvent],
    measured_widths: &[usize],
) -> Vec<(usize, Vec<RunRecord>)> {
    let mut by_width: HashMap<usize, Vec<RunRecord>> =
        measured_widths.iter().map(|&w| (w, Vec::new())).collect();
    for task in tasks {
        let mut outside_max = 0.0_f64;
        let mut outside_sum = 0.0_f64;
        let mut outside_count = 0usize;
        let mut mem_pressure = false;
        // A sample covers the interval before it, so the first one after the run covers its tail
        // (and, for a run shorter than the sampling interval, all of it).
        let first_after = samples
            .iter()
            .filter(|s| s.t > task.end_ms)
            .map(|s| s.t)
            .min();
        for s in samples {
            if (s.t >= task.start_ms && s.t <= task.end_ms) || Some(s.t) == first_after {
                outside_max = outside_max.max(s.cores_outside);
                outside_sum += s.cores_outside;
                outside_count += 1;
                if sample_has_mem_pressure(s.mem_backstop, &s.pressure) {
                    mem_pressure = true;
                }
            }
        }
        let outside_mean = if outside_count > 0 {
            outside_sum / outside_count as f64
        } else {
            0.0
        };
        let throttled_ratio = task.throttled_usec.and_then(|us| {
            (task.duration_ms > 0).then(|| us as f64 / (task.duration_ms as f64 * 1000.0))
        });
        // On sliced Linux (both rootless and rootful-twin), runs with declared container memory
        // emit `container_peak_mb`. Its absence on a long-enough run indicates an unsliced host
        // (macOS, Linux with `NICELY_CGROUP=0`, or Linux scope-only without `busctl`).
        let declared_container_mem_unmeasured = task.container_mem_declared
            && task.container_peak_mb.is_none()
            && task.duration_ms >= MIN_MEM_EVIDENCE_MS;
        let container_unmeasured = task.container_cgroup.as_deref() == Some("unmeasured")
            || declared_container_mem_unmeasured
            || task.docker_daemon_peak_mb.is_some();
        let rec = RunRecord {
            duration_ms: task.duration_ms,
            wait_ms: task.wait_ms,
            cpu_ms: task.cpu_ms,
            peak_mb: task.peak_mb,
            peak_mc: task.peak_mc,
            exit: task.exit,
            cpus_outside_max: outside_max,
            cpus_outside_mean: outside_mean,
            mem_pressure,
            samples: outside_count,
            granted: task.granted,
            nested_cpus_max: task.nested_cpus_max,
            throttled_usec: task.throttled_usec,
            throttled_ratio,
            container_unmeasured,
        };
        by_width.entry(task.requested_width).or_default().push(rec);
    }
    let mut out: Vec<(usize, Vec<RunRecord>)> = by_width.into_iter().collect();
    out.sort_by_key(|(w, _)| *w);
    out
}

fn wait_for_events(
    state_dir: &Path,
    start_ms: u64,
    start_offset: u64,
    label: &str,
    key: &str,
    expected: usize,
) -> (Vec<RawTaskEvent>, Vec<RawSampleEvent>, bool) {
    let deadline = Instant::now() + EVENT_WAIT_TIMEOUT;
    loop {
        let paths = event_paths(state_dir, start_ms, start_offset, crate::now_ms() as u64);
        let (tasks, samples) = read_matching_events(&paths, label, key);
        // The sample after the last run covers its tail; without it that run has no load data.
        let last_end = tasks.iter().map(|t| t.end_ms).max();
        let tail_sampled = last_end.is_none_or(|end| samples.iter().any(|s| s.t > end));
        if tasks.len() >= expected && tail_sampled {
            return (tasks, samples, false);
        }
        if Instant::now() >= deadline {
            return (tasks, samples, true);
        }
        thread::sleep(EVENT_POLL_INTERVAL);
    }
}

fn bench_usage() -> i32 {
    eprintln!(
        "usage: nicely bench --key K [--widths 1,2,4,8|auto] [--repeat N] [--knee-eff 0.5] [--target-cpus N] [--mem SIZE] [--mem-per-worker SIZE] [--class interactive|gate|background] -- CMD... ({{cpus}})"
    );
    64
}

struct BenchContext<'a> {
    exe: &'a Path,
    options: &'a BenchOptions,
    label: &'a str,
    state_dir: &'a Path,
    start_ms: u64,
    start_offset: u64,
}

fn poll_run_timing(
    ctx: &BenchContext<'_>,
    expected_count: usize,
    width: usize,
) -> Option<(u64, u64)> {
    let deadline = Instant::now() + RUN_EVENT_POLL_TIMEOUT;
    loop {
        let paths = event_paths(
            ctx.state_dir,
            ctx.start_ms,
            ctx.start_offset,
            crate::now_ms() as u64,
        );
        let (tasks, _) = read_matching_events(&paths, ctx.label, &ctx.options.key);
        if let Some(task) = tasks.get(expected_count.saturating_sub(1)) {
            return (task.requested_width == width).then_some((task.wait_ms, task.duration_ms));
        }
        if Instant::now() >= deadline {
            return None;
        }
        thread::sleep(RUN_EVENT_POLL_INTERVAL);
    }
}

fn run_width(
    ctx: &BenchContext<'_>,
    width: usize,
    prior_events: usize,
    phase: &str,
) -> (usize, bool) {
    let repeat = ctx.options.repeat;
    let mut launched = 0usize;
    let mut any_failed = false;
    for r in 1..=repeat {
        eprintln!("nicely bench: {phase}width {width} run {r}/{repeat}...");
        let t0 = Instant::now();
        let mut c = Command::new(ctx.exe);
        c.arg("--cpus")
            .arg(width.to_string())
            .arg("--key")
            .arg(&ctx.options.key);
        if let Some(ref mem) = ctx.options.mem_fixed {
            c.arg("--mem").arg(mem);
        }
        if let Some(ref mpw) = ctx.options.mem_per_worker {
            c.arg("--mem-per-worker").arg(mpw);
        }
        if let Some(ref cls) = ctx.options.class {
            c.arg("--class").arg(cls);
        }
        c.arg("--")
            .args(&ctx.options.command)
            .env("NICELY", "1")
            .env("NICELY_LABEL", ctx.label)
            .env_remove("MOON_TARGET")
            .stdin(Stdio::null())
            .stdout(Stdio::null());
        match c.status() {
            Ok(status) => {
                launched += 1;
                let wall_s = t0.elapsed().as_secs_f64();
                let code = status.code().unwrap_or(1);
                if !status.success() {
                    any_failed = true;
                }
                let timing = poll_run_timing(ctx, prior_events + launched, width);
                eprintln!(
                    "{}",
                    format_run_progress(phase, width, r, repeat, code, wall_s, timing)
                );
            }
            Err(e) => {
                any_failed = true;
                eprintln!("nicely bench: failed to spawn {}: {e}", ctx.exe.display());
            }
        }
    }
    (launched, any_failed)
}

pub(crate) fn main(args: &[String], nproc: usize) -> i32 {
    if args
        .iter()
        .take_while(|a| a.as_str() != "--")
        .any(|a| a == "-h" || a == "--help")
    {
        print!("{BENCH_HELP}");
        return 0;
    }
    const BENCH_CHECKED_FLAGS: &[&str] = &["--key", "--mem", "--mem-per-worker", "--class"];
    if let Err((flag, first, second)) =
        crate::cli::check_duplicate_flags::<BenchOptions>(args, BENCH_CHECKED_FLAGS)
    {
        eprintln!("nicely bench: {flag} given more than once ({first:?} and {second:?})");
        return 64;
    }
    let Ok(options) = BenchOptions::try_parse_from(args) else {
        return bench_usage();
    };
    if options.key.trim().is_empty()
        || options.repeat == 0
        || !options.knee_eff.is_finite()
        || options.knee_eff <= 0.0
        || options.target_cpus == Some(0)
    {
        return bench_usage();
    }
    if let Some(ref m) = options.mem_fixed
        && (m.starts_with('-') || crate::wrapper::size_mb(m).is_none())
    {
        return bench_usage();
    }
    if let Some(ref m) = options.mem_per_worker
        && (m.starts_with('-') || crate::wrapper::size_mb(m).is_none())
    {
        return bench_usage();
    }
    if let Some(ref cls) = options.class
        && crate::class(cls).is_none()
    {
        return bench_usage();
    }

    let machine_cpus = match crate::machine::from_env() {
        Ok(m) => m.map_or(nproc, |m| m.cpus),
        Err(e) => {
            eprintln!("nicely bench: {e}");
            return 64;
        }
    };
    let host_mem_mb = crate::mem_mb().0;

    let mut measured_widths = match parse_widths(&options.widths, machine_cpus) {
        Ok(w) => w,
        Err(e) => {
            eprintln!("nicely bench: {e}");
            return 64;
        }
    };

    let exe = match std::env::current_exe() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("nicely bench: cannot locate current executable: {e}");
            return 1;
        }
    };

    if !command_has_width_knob(&options.command) {
        eprintln!("{NO_WIDTH_KNOB_WARNING}");
    }

    let unix_ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let label = format!("bench-{}-{unix_ts}", sanitize_key(&options.key));
    let bench_start_ms = crate::now_ms() as u64;
    let state_dir = crate::state_dir();
    // Events are appended, so everything this bench produces lies past the file's current end.
    let start_offset = std::fs::metadata(crate::events::month_path(&state_dir, bench_start_ms))
        .map_or(0, |m| m.len());

    let ctx = BenchContext {
        exe: &exe,
        options: &options,
        label: &label,
        state_dir: &state_dir,
        start_ms: bench_start_ms,
        start_offset,
    };

    let mut expected_events = 0usize;
    let mut any_failed = false;

    for &width in &measured_widths {
        let (launched, failed) = run_width(&ctx, width, expected_events, "");
        expected_events += launched;
        any_failed |= failed;
    }

    let (mut tasks, mut samples, mut timed_out) = wait_for_events(
        &state_dir,
        bench_start_ms,
        start_offset,
        &label,
        &options.key,
        expected_events,
    );
    let mut inputs = join_runs(&tasks, &samples, &measured_widths);
    let mut analysis = analyze(&inputs, machine_cpus, options.knee_eff, options.target_cpus);

    if let Some(mid) = bisect_width(&analysis) {
        measured_widths.push(mid);
        measured_widths.sort_unstable();
        let (launched, failed) = run_width(&ctx, mid, expected_events, "bisect ");
        expected_events += launched;
        any_failed |= failed;
        let res = wait_for_events(
            &state_dir,
            bench_start_ms,
            start_offset,
            &label,
            &options.key,
            expected_events,
        );
        tasks = res.0;
        samples = res.1;
        timed_out |= res.2;
        inputs = join_runs(&tasks, &samples, &measured_widths);
        analysis = analyze(&inputs, machine_cpus, options.knee_eff, options.target_cpus);
    }

    if timed_out {
        eprintln!(
            "nicely bench: warning: timed out waiting for events (got {}/{expected_events})",
            tasks.len()
        );
    }

    eprintln!("nicely bench: summary (run times exclude grant wait):");
    for summary in summarize_widths(&analysis.widths) {
        eprintln!("{}", format_width_summary(&summary));
    }
    if analysis
        .widths
        .iter()
        .any(|w| w.mem_invalid_reason == Some(InvalidReason::ContainerUnmeasured))
    {
        eprintln!("nicely bench: container not measured on this host");
    } else if let Some(ref advice) = analysis.mem.advice {
        eprintln!("nicely bench: cannot fit memory: {advice}");
    }

    let report = BenchReport {
        schema: 1,
        key: options.key,
        label,
        cmd: options.command,
        host: HostInfo {
            name: crate::short_hostname().unwrap_or_else(|| "unknown".into()),
            cpus: machine_cpus,
            mem_mb: host_mem_mb,
            version: crate::identity::current_version(),
        },
        widths: analysis.widths,
        knee: analysis.knee,
        mem: analysis.mem,
        proposed: analysis.proposed,
        notes: analysis.notes,
    };
    println!("{}", serde_json::to_string_pretty(&report).unwrap());

    let missing = tasks.len() < expected_events;
    let event_failed = report
        .widths
        .iter()
        .any(|w| w.runs.iter().any(|r| r.exit != Some(0)));
    let mem_fit_failed = report.mem.fit == MemFitKind::Failed;
    if any_failed || missing || event_failed || mem_fit_failed {
        1
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok_run(duration_ms: u64, cpu_ms: Option<u64>, peak_mb: u64) -> RunRecord {
        RunRecord {
            duration_ms,
            wait_ms: 0,
            cpu_ms,
            peak_mb,
            peak_mc: None,
            exit: Some(0),
            cpus_outside_max: 0.0,
            cpus_outside_mean: 0.0,
            mem_pressure: false,
            samples: 1,
            granted: None,
            nested_cpus_max: None,
            throttled_usec: None,
            throttled_ratio: None,
            container_unmeasured: false,
        }
    }

    fn throttled_run(duration_ms: u64, cpu_ms: Option<u64>, peak_mb: u64, us: u64) -> RunRecord {
        let mut r = ok_run(duration_ms, cpu_ms, peak_mb);
        r.throttled_usec = Some(us);
        r.throttled_ratio = Some(us as f64 / (duration_ms as f64 * 1000.0));
        r
    }

    #[test]
    fn a_curve_that_flattens_reports_found_at_the_knee_and_proposed_range() {
        let inputs = vec![
            (1, vec![ok_run(1000, Some(950), 300); 3]),
            (2, vec![ok_run(520, Some(980), 400); 3]),
            (4, vec![ok_run(300, Some(1100), 600); 3]),
            (8, vec![ok_run(290, Some(1200), 1000); 3]),
        ];
        let a = analyze(&inputs, 8, 0.5, None);
        assert_eq!(a.knee.verdict, Verdict::Found);
        assert_eq!(a.knee.width, Some(KneeWidth::Fixed(4)));
        assert_eq!(a.knee.censored_at, None);
        assert!(!a.knee.remeasure);
        assert_eq!(a.proposed.cpus.as_deref(), Some("1..4"));
        assert!(a.widths.iter().all(|w| w.valid && !w.noisy));
        assert!(a.widths[0].marginal_eff.is_none());
        assert!(a.widths[1].marginal_eff.unwrap() >= 0.5);
        assert!(a.widths[2].marginal_eff.unwrap() >= 0.5);
        assert!(a.widths[3].marginal_eff.unwrap() < 0.5);
    }

    #[test]
    fn a_curve_still_scaling_at_the_widest_width_is_censored_with_blast_radius() {
        let full = vec![
            (1, vec![ok_run(8000, Some(7800), 200); 3]),
            (2, vec![ok_run(4100, Some(7900), 300); 3]),
            (4, vec![ok_run(2100, Some(8000), 500); 3]),
            (8, vec![ok_run(1100, Some(8200), 900); 3]),
        ];
        // Censored at machine cores (8) with no --target-cpus -> proposed top "all".
        let a = analyze(&full, 8, 0.5, None);
        assert_eq!(a.knee.verdict, Verdict::Censored);
        assert_eq!(a.knee.width, Some(KneeWidth::All));
        assert_eq!(a.knee.reason, None);
        assert_eq!(a.knee.censored_at, Some(8));
        assert!(a.knee.remeasure);
        assert_eq!(a.proposed.cpus.as_deref(), Some("1..all"));

        // Censored at machine cores (8) with --target-cpus <= 8 -> still "all".
        let a_small_target = analyze(&full, 8, 0.5, Some(8));
        assert_eq!(a_small_target.proposed.cpus.as_deref(), Some("1..all"));

        // Censored at machine cores (8) with --target-cpus 32 (> 8) -> capped at 2 * 8 = 16.
        let a_big_target = analyze(&full, 8, 0.5, Some(32));
        assert_eq!(a_big_target.knee.verdict, Verdict::Censored);
        assert_eq!(a_big_target.knee.censored_at, Some(8));
        assert!(a_big_target.knee.remeasure);
        assert_eq!(a_big_target.proposed.cpus.as_deref(), Some("1..16"));

        // Censored below machine cores (widest measured = 4 on 8-core machine) -> 2 * 4 = 8.
        let partial = full[..3].to_vec();
        let a_partial = analyze(&partial, 8, 0.5, None);
        assert_eq!(a_partial.knee.verdict, Verdict::Censored);
        assert_eq!(a_partial.knee.censored_at, Some(4));
        assert!(a_partial.knee.remeasure);
        assert_eq!(a_partial.proposed.cpus.as_deref(), Some("1..8"));
    }

    #[test]
    fn poor_scaling_from_one_to_two_is_serial() {
        let inputs = vec![
            (1, vec![ok_run(1000, Some(950), 300); 3]),
            (2, vec![ok_run(900, Some(950), 300); 3]),
            (4, vec![ok_run(880, Some(950), 300); 3]),
        ];
        let a = analyze(&inputs, 8, 0.5, None);
        assert_eq!(a.knee.verdict, Verdict::Serial);
        assert_eq!(a.knee.width, Some(KneeWidth::Fixed(1)));
        assert_eq!(a.proposed.cpus.as_deref(), Some("1"));
    }

    #[test]
    fn idle_cores_past_the_knee_report_parallelism_and_busy_cores_report_contention() {
        // Curve flattens at width 2; width 4 is the first width past the knee.
        let idle_inputs = vec![
            (1, vec![ok_run(2000, Some(1900), 200); 3]),
            (2, vec![ok_run(1050, Some(1950), 200); 3]),
            // util = 1200 / (4 * 1000) = 0.30 < UTIL_PARALLELISM_THRESHOLD
            (4, vec![ok_run(1000, Some(1200), 200); 3]),
        ];
        let idle = analyze(&idle_inputs, 8, 0.5, None);
        assert_eq!(idle.knee.verdict, Verdict::Found);
        assert_eq!(idle.knee.width, Some(KneeWidth::Fixed(2)));
        assert_eq!(idle.knee.reason, Some(KneeReason::Parallelism));

        let busy_inputs = vec![
            (1, vec![ok_run(2000, Some(1900), 200); 3]),
            (2, vec![ok_run(1050, Some(1950), 200); 3]),
            // util = 3600 / (4 * 1000) = 0.90 >= UTIL_PARALLELISM_THRESHOLD
            (4, vec![ok_run(1000, Some(3600), 200); 3]),
        ];
        let busy = analyze(&busy_inputs, 8, 0.5, None);
        assert_eq!(busy.knee.verdict, Verdict::Found);
        assert_eq!(busy.knee.width, Some(KneeWidth::Fixed(2)));
        assert_eq!(busy.knee.reason, Some(KneeReason::Contention));
    }

    #[test]
    fn outside_load_and_memory_pressure_exclude_widths_and_can_yield_insufficient() {
        let mut outside = ok_run(500, Some(900), 300);
        outside.cpus_outside_max = 1.5; // > max(1, 8/8) = 1.0
        outside.cpus_outside_mean = 1.2;

        let mut pressured = ok_run(300, Some(1100), 400);
        pressured.mem_pressure = true;

        let mut failed = ok_run(250, Some(500), 200);
        failed.exit = Some(1);

        let inputs = vec![
            (1, vec![ok_run(1000, Some(950), 250)]),
            (2, vec![outside]),
            (4, vec![pressured]),
            (8, vec![failed]),
        ];
        let a = analyze(&inputs, 8, 0.5, None);
        assert!(a.widths[0].valid);
        assert_eq!(a.widths[0].invalid_reason, None);
        assert!(!a.widths[1].valid);
        assert_eq!(a.widths[1].invalid_reason, Some(InvalidReason::OutsideLoad));
        assert!(!a.widths[2].valid);
        assert_eq!(a.widths[2].invalid_reason, Some(InvalidReason::MemPressure));
        assert!(!a.widths[3].valid);
        assert_eq!(a.widths[3].invalid_reason, Some(InvalidReason::Failed));
        assert_eq!(a.knee.verdict, Verdict::Insufficient);
        assert_eq!(a.knee.width, None);
        assert_eq!(a.knee.reason, None);
        assert_eq!(a.proposed.cpus, None);

        // On a 16-core machine, threshold is max(1, 16/8) = 2.0, so 1.5 outside cores is valid.
        let mut mild_outside = ok_run(520, Some(950), 350);
        mild_outside.cpus_outside_max = 1.5;
        let a16 = analyze(
            &[
                (1, vec![ok_run(1000, Some(950), 250)]),
                (2, vec![mild_outside]),
                (4, vec![ok_run(500, Some(1000), 450)]),
            ],
            16,
            0.5,
            None,
        );
        assert!(a16.widths[1].valid);
        assert_eq!(a16.knee.verdict, Verdict::Found);
        assert_eq!(a16.knee.width, Some(KneeWidth::Fixed(2)));
    }

    #[test]
    fn noisy_steps_do_not_set_or_end_the_knee_and_all_noisy_is_insufficient() {
        // Every step noisy: spread (500) > 0.5 * gain (400) -> INSUFFICIENT.
        let all_noisy = vec![
            (1, vec![ok_run(1000, Some(950), 200); 3]),
            (
                2,
                vec![
                    ok_run(400, Some(950), 200),
                    ok_run(600, Some(950), 200),
                    ok_run(900, Some(950), 200),
                ],
            ),
        ];
        let a = analyze(&all_noisy, 8, 0.5, None);
        assert!(a.widths[1].noisy);
        assert_eq!(a.knee.verdict, Verdict::Insufficient);
        assert_eq!(a.knee.width, None);

        // Clean pass at 2, noisy at 4 (spread 600 > 0.5 * gain 400), clean fail at 8:
        // noisy width 4 neither sets nor ends the knee; knee is 2, verdict FOUND.
        let noisy_middle = vec![
            (1, vec![ok_run(2000, Some(1900), 200); 3]),
            (2, vec![ok_run(1020, Some(1950), 200); 3]),
            (
                4,
                vec![
                    ok_run(400, Some(1950), 200),
                    ok_run(620, Some(1950), 200),
                    ok_run(1000, Some(1950), 200),
                ],
            ),
            (8, vec![ok_run(1000, Some(1950), 200); 3]),
        ];
        let m = analyze(&noisy_middle, 8, 0.5, None);
        assert!(!m.widths[1].noisy);
        assert!(m.widths[2].noisy);
        assert!(!m.widths[3].noisy);
        assert_eq!(m.knee.verdict, Verdict::Found);
        assert_eq!(m.knee.width, Some(KneeWidth::Fixed(2)));

        // Clean pass at 2, noisy tail at 4: cannot tell if 4 passed or failed -> INSUFFICIENT.
        let noisy_tail = vec![
            (1, vec![ok_run(2000, Some(1900), 200); 3]),
            (2, vec![ok_run(1020, Some(1950), 200); 3]),
            (
                4,
                vec![
                    ok_run(400, Some(1950), 200),
                    ok_run(620, Some(1950), 200),
                    ok_run(1000, Some(1950), 200),
                ],
            ),
        ];
        let t = analyze(&noisy_tail, 8, 0.5, None);
        assert!(t.widths[2].noisy);
        assert_eq!(t.knee.verdict, Verdict::Insufficient);
    }

    #[test]
    fn bisect_picks_midpoint_between_last_passing_and_first_failing_width() {
        let ladder = vec![
            (1, vec![ok_run(2000, Some(1900), 200); 3]),
            (2, vec![ok_run(1020, Some(1950), 200); 3]),
            (4, vec![ok_run(560, Some(2000), 200); 3]),
            (8, vec![ok_run(420, Some(2100), 200); 3]),
        ];
        let first = analyze(&ladder, 8, 0.5, None);
        assert_eq!(first.knee.verdict, Verdict::Found);
        assert_eq!(first.knee.width, Some(KneeWidth::Fixed(4)));
        assert_eq!(bisect_width(&first), Some(6));

        // Measuring width 6 reveals scaling continued to 6 before flattening at 8.
        let mut with_bisect = ladder;
        with_bisect.push((6, vec![ok_run(430, Some(2050), 200); 3]));
        let second = analyze(&with_bisect, 8, 0.5, None);
        assert_eq!(second.knee.verdict, Verdict::Found);
        assert_eq!(second.knee.width, Some(KneeWidth::Fixed(6)));
        assert_eq!(second.proposed.cpus.as_deref(), Some("1..6"));

        // Gap of 1 (1 -> 2) has no integer midpoint.
        let tight = analyze(
            &[
                (1, vec![ok_run(1000, Some(950), 200); 3]),
                (2, vec![ok_run(900, Some(950), 200); 3]),
            ],
            8,
            0.5,
            None,
        );
        assert_eq!(bisect_width(&tight), None);

        // Censored curve has no failing width to bisect.
        let censored = analyze(
            &[
                (1, vec![ok_run(4000, Some(3900), 200); 3]),
                (2, vec![ok_run(2050, Some(3900), 200); 3]),
                (4, vec![ok_run(1050, Some(3950), 200); 3]),
            ],
            4,
            0.5,
            None,
        );
        assert_eq!(bisect_width(&censored), None);
    }

    #[test]
    fn memory_fit_recovers_fixed_plus_per_worker_and_never_lowers_cpu_top() {
        // Exact linear peaks: 200 + 100 * w, plus 25% headroom -> fixed 250, per_worker 125.
        let linear = vec![
            (1, vec![ok_run(10000, Some(9000), 300)]),
            (2, vec![ok_run(5200, Some(9500), 400)]),
            (4, vec![ok_run(2800, Some(10000), 600)]),
            (8, vec![ok_run(2700, Some(11000), 1000)]),
        ];
        let a = analyze(&linear, 8, 0.5, None);
        assert_eq!(a.mem.fit, MemFitKind::PerWorker);
        assert_eq!(a.mem.max_peak_mb, 1000);
        assert_eq!(a.mem.fixed_mb, 250);
        assert_eq!(a.mem.per_worker_mb, 125);
        assert_eq!(a.proposed.mem.as_deref(), Some("250M"));
        assert_eq!(a.proposed.mem_per_worker.as_deref(), Some("125M"));

        // Large memory never lowers the proposed CPU top.
        let huge_mem = vec![
            (1, vec![ok_run(8000, Some(7800), 4000)]),
            (2, vec![ok_run(4100, Some(7900), 8000)]),
            (4, vec![ok_run(2100, Some(8000), 16000)]),
            (8, vec![ok_run(1100, Some(8200), 32000)]),
        ];
        let h = analyze(&huge_mem, 8, 0.5, None);
        assert_eq!(h.proposed.cpus.as_deref(), Some("1..all"));

        // Single valid width falls back to fixed_only with 25% headroom (400 * 1.25 = 500).
        let single = vec![(1, vec![ok_run(1000, Some(900), 400)])];
        let s = analyze(&single, 8, 0.5, None);
        assert_eq!(s.mem.fit, MemFitKind::FixedOnly);
        assert_eq!(s.mem.max_peak_mb, 400);
        assert_eq!(s.mem.fixed_mb, 500);
        assert_eq!(s.mem.per_worker_mb, 0);
        assert_eq!(s.proposed.mem.as_deref(), Some("500M"));
        assert_eq!(s.proposed.mem_per_worker, None);

        // Flat memory across widths (per_worker == 0) also falls back to fixed_only.
        let flat = vec![
            (1, vec![ok_run(1000, Some(900), 400)]),
            (2, vec![ok_run(550, Some(950), 400)]),
        ];
        let f = analyze(&flat, 8, 0.5, None);
        assert_eq!(f.mem.fit, MemFitKind::FixedOnly);
        assert_eq!(f.mem.fixed_mb, 500);
        assert_eq!(f.mem.per_worker_mb, 0);

        // A mid-width spike followed by a drop fits a flat upper envelope instead of taking the
        // steep adjacent slope and over-extrapolating to higher widths.
        let spiked = vec![
            (4, vec![ok_run(1000, Some(900), 197)]),
            (6, vec![ok_run(1000, Some(900), 4490)]),
            (8, vec![ok_run(1000, Some(900), 213)]),
        ];
        let sp = analyze(&spiked, 8, 0.5, None);
        assert_eq!(sp.mem.fit, MemFitKind::FixedOnly);
        assert_eq!(sp.mem.fixed_mb, (4490.0 * HEADROOM).ceil() as u64);
        assert_eq!(sp.mem.per_worker_mb, 0);
    }

    #[test]
    fn overthreaded_width_gets_warning_and_note_without_invalidating_it() {
        let inputs = vec![
            // throttled_usec = 450_000 over 1000ms -> ratio 0.45 > 0.2
            (1, vec![throttled_run(1000, Some(990), 200, 450_000); 3]),
            // throttled_usec = 50_000 over 520ms -> ratio ~0.096 <= 0.2
            (2, vec![throttled_run(520, Some(990), 300, 50_000); 3]),
            (4, vec![throttled_run(500, Some(1000), 500, 10_000); 3]),
        ];
        let a = analyze(&inputs, 8, 0.5, None);
        assert!(a.widths[0].valid);
        assert_eq!(a.widths[0].warning, Some("overthreaded"));
        assert!(a.widths[0].throttled_ratio.unwrap() > OVERTHREADED_THROTTLE_RATIO);
        assert!(a.widths[1].valid);
        assert_eq!(a.widths[1].warning, None);
        assert_eq!(a.knee.verdict, Verdict::Found);
        assert_eq!(a.knee.width, Some(KneeWidth::Fixed(2)));
        assert!(
            a.notes.iter().any(|n| n.contains("overthreaded")),
            "expected overthreaded note: {:?}",
            a.notes
        );
    }

    #[test]
    fn parse_widths_always_includes_width_one_and_auto_doubles_to_machine_cores() {
        assert_eq!(auto_widths(1), vec![1]);
        assert_eq!(auto_widths(2), vec![1, 2]);
        assert_eq!(auto_widths(3), vec![1, 2, 3]);
        assert_eq!(auto_widths(4), vec![1, 2, 4]);
        assert_eq!(auto_widths(6), vec![1, 2, 4, 6]);
        assert_eq!(auto_widths(8), vec![1, 2, 4, 8]);
        assert_eq!(auto_widths(12), vec![1, 2, 4, 8, 12]);

        assert_eq!(parse_widths("auto", 6).unwrap(), vec![1, 2, 4, 6]);
        assert_eq!(parse_widths("2,4,8", 8).unwrap(), vec![1, 2, 4, 8]);
        assert_eq!(parse_widths("4,2", 8).unwrap(), vec![1, 2, 4]);
        assert_eq!(parse_widths("4", 8).unwrap(), vec![1, 4]);
        assert!(parse_widths("", 8).is_err());
        assert!(parse_widths("0,2", 8).is_err());
        assert!(parse_widths("abc", 8).is_err());
    }

    #[test]
    fn sample_pressure_handles_macos_and_linux_labels() {
        assert!(!sample_has_mem_pressure(false, "normal"));
        assert!(!sample_has_mem_pressure(false, "unknown"));
        assert!(sample_has_mem_pressure(false, "warn"));
        assert!(sample_has_mem_pressure(false, "critical"));
        assert!(sample_has_mem_pressure(true, "normal"));
        assert!(!sample_has_mem_pressure(false, "psi 0.00%"));
        assert!(sample_has_mem_pressure(false, "psi 12.50%"));
        assert!(sample_has_mem_pressure(true, "psi 0.00%"));
    }

    #[test]
    fn report_serializes_with_expected_schema_keys_and_knee_width_variants() {
        let a = analyze(
            &[
                (1, vec![ok_run(8000, Some(7800), 200)]),
                (2, vec![ok_run(4100, Some(7900), 300)]),
            ],
            2,
            0.5,
            None,
        );
        let report = BenchReport {
            schema: 1,
            key: "app:test".into(),
            label: "bench-app_test-1700000000".into(),
            cmd: vec!["cargo".into(), "test".into()],
            host: HostInfo {
                name: "box".into(),
                cpus: 2,
                mem_mb: 16000,
                version: "0.8.10".into(),
            },
            widths: a.widths,
            knee: a.knee,
            mem: a.mem,
            proposed: a.proposed,
            notes: a.notes,
        };
        let v = serde_json::to_value(&report).unwrap();
        assert_eq!(v["schema"], 1);
        assert_eq!(v["key"], "app:test");
        assert_eq!(v["knee"]["verdict"], "CENSORED");
        assert_eq!(v["knee"]["width"], "all");
        assert_eq!(v["knee"]["censored_at"], 2);
        assert_eq!(v["knee"]["remeasure"], true);
        assert!(v["knee"]["reason"].is_null());
        assert_eq!(v["proposed"]["cpus"], "1..all");
        assert_eq!(v["mem"]["fit"], "per_worker");
        assert!(v["notes"].is_array());
    }

    #[test]
    fn event_joining_ignores_nested_tasks_and_attaches_samples_in_window() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events-2026-12.jsonl");
        let lines = [
            // Sample before run window (ignored).
            r#"{"t":900,"kind":"sample","cores_outside":5.0,"pressure":"critical","mem_backstop":true}"#,
            // Samples inside run window [1000, 2000].
            r#"{"t":1200,"kind":"sample","cores_outside":0.4,"pressure":"normal","mem_backstop":false}"#,
            r#"{"t":1800,"kind":"sample","cores_outside":0.8,"pressure":"normal","mem_backstop":false}"#,
            // Nested task with same run label (ignored).
            r#"{"t":1500,"kind":"task","parent":"k","run":"bench-k-1","task":"k","cpus_min":1,"ran":true,"start_ms":1100,"duration_ms":400,"peak_mb":50,"exit":0}"#,
            // Top-level matching task with throttled_usec.
            r#"{"t":2000,"kind":"task","run":"bench-k-1","task":"k","cpus_min":2,"width":2,"ran":true,"start_ms":1000,"duration_ms":1000,"cpu_ms":1800,"peak_mb":300,"peak_mc":2000,"exit":0,"throttled_usec":300000}"#,
        ];
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        let (tasks, samples) = read_matching_events(&[(path, 0)], "bench-k-1", "k");
        assert_eq!(tasks.len(), 1);
        let joined = join_runs(&tasks, &samples, &[2]);
        assert_eq!(joined.len(), 1);
        let r = &joined[0].1[0];
        assert!((r.cpus_outside_max - 0.8).abs() < 1e-9);
        assert!((r.cpus_outside_mean - 0.6).abs() < 1e-9);
        assert!(!r.mem_pressure);
        assert_eq!(r.throttled_usec, Some(300_000));
        assert!((r.throttled_ratio.unwrap() - 0.3).abs() < 1e-9);
    }

    #[test]
    fn a_run_shorter_than_the_sampling_interval_is_judged_by_the_sample_after_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events-2026-12.jsonl");
        let lines = [
            r#"{"t":900,"kind":"sample","cores_outside":0.1,"pressure":"normal","mem_backstop":false}"#,
            r#"{"t":1100,"kind":"task","run":"bench-k-1","task":"k","cpus_min":1,"width":1,"ran":true,"start_ms":1000,"duration_ms":100,"cpu_ms":90,"peak_mb":10,"peak_mc":900,"exit":0}"#,
            r#"{"t":10900,"kind":"sample","cores_outside":6.0,"pressure":"critical","mem_backstop":true}"#,
            r#"{"t":20900,"kind":"sample","cores_outside":9.0,"pressure":"normal","mem_backstop":false}"#,
        ];
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        let (tasks, samples) = read_matching_events(&[(path, 0)], "bench-k-1", "k");
        let joined = join_runs(&tasks, &samples, &[1]);
        let r = &joined[0].1[0];
        // The sample covering the run counts; the one before and the later one don't.
        assert!((r.cpus_outside_max - 6.0).abs() < 1e-9);
        assert!(r.mem_pressure);
    }

    #[test]
    fn a_width_with_an_unsampled_run_is_invalid() {
        let mut unsampled = ok_run(100, Some(100), 10);
        unsampled.samples = 0;
        let a = analyze(
            &[(1, vec![ok_run(100, Some(100), 10)]), (2, vec![unsampled])],
            8,
            0.5,
            None,
        );
        assert!(a.widths[0].valid);
        assert_eq!(a.widths[1].invalid_reason, Some(InvalidReason::Unsampled));
    }

    #[test]
    fn a_width_granted_short_or_capped_by_a_nested_task_is_invalid() {
        let mut short = ok_run(100, Some(100), 10);
        short.granted = Some(7);
        let mut nested = ok_run(100, Some(100), 10);
        nested.nested_cpus_max = Some(4);
        let mut wide_nested = ok_run(100, Some(100), 10);
        wide_nested.granted = Some(8);
        wide_nested.nested_cpus_max = Some(8);
        let a = analyze(
            &[(8, vec![short]), (8, vec![nested]), (8, vec![wide_nested])],
            16,
            0.5,
            None,
        );
        assert_eq!(a.widths[0].invalid_reason, Some(InvalidReason::ShortGrant));
        assert_eq!(a.widths[1].invalid_reason, Some(InvalidReason::NestedClamp));
        assert!(a.widths[2].valid);
        assert!(a.notes.iter().any(|n| n.contains("unwrapped")));
    }

    #[test]
    fn event_reading_attaches_the_widest_nested_declaration_to_the_run_it_started_in() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events-2026-12.jsonl");
        let lines = [
            r#"{"t":2000,"kind":"task","run":"bench-k-1","task":"k","cpus_min":8,"width":7,"ran":true,"start_ms":1000,"duration_ms":1000,"exit":0}"#,
            r#"{"t":1900,"kind":"task","parent":"k","run":"bench-k-1","task":"inner","cpus_min":1,"cpus_max":4,"width":2,"ran":true,"start_ms":1100,"duration_ms":800,"exit":0}"#,
            r#"{"t":1500,"kind":"task","parent":"k","run":"bench-k-1","task":"lint","cpus_min":1,"cpus_max":1,"width":1,"ran":true,"start_ms":1050,"duration_ms":400,"exit":0}"#,
            r#"{"t":4000,"kind":"task","run":"bench-k-1","task":"k","cpus_min":8,"width":8,"ran":true,"start_ms":3000,"duration_ms":1000,"exit":0}"#,
        ];
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        let (tasks, _) = read_matching_events(&[(path, 0)], "bench-k-1", "k");
        assert_eq!(tasks.len(), 2);
        assert_eq!(
            (tasks[0].granted, tasks[0].nested_cpus_max),
            (Some(7), Some(4))
        );
        assert_eq!(
            (tasks[1].granted, tasks[1].nested_cpus_max),
            (Some(8), None)
        );
    }

    #[test]
    fn runs_too_short_for_the_memory_sampler_give_no_memory_proposal() {
        let a = analyze(
            &[
                (1, vec![ok_run(150, Some(150), 1)]),
                (2, vec![ok_run(100, Some(180), 1)]),
            ],
            8,
            0.5,
            None,
        );
        assert_eq!(a.mem.fit, MemFitKind::Unmeasured);
        assert_eq!(a.proposed.mem, None);
        assert_eq!(a.proposed.mem_per_worker, None);
        assert!(a.notes.iter().any(|n| n.contains("memory peak")));

        // A long enough run is evidence; the short run's 1 MB doesn't drag the fit.
        let b = analyze(
            &[(
                1,
                vec![ok_run(150, Some(150), 1), ok_run(900, Some(900), 300)],
            )],
            8,
            0.5,
            None,
        );
        assert_eq!(b.mem.max_peak_mb, 300);
        assert!(b.proposed.mem.is_some());
    }

    #[test]
    fn event_reading_starts_at_the_offset_the_file_had_when_the_bench_started() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events-2026-12.jsonl");
        let old = r#"{"t":500,"kind":"task","run":"bench-k-1","task":"k","cpus_min":1,"width":1,"ran":true,"start_ms":400,"duration_ms":100,"exit":0}"#;
        let new = r#"{"t":2000,"kind":"task","run":"bench-k-1","task":"k","cpus_min":2,"width":2,"ran":true,"start_ms":1000,"duration_ms":1000,"exit":0}"#;
        std::fs::write(&path, format!("{old}\n{new}\n")).unwrap();
        let offset = old.len() as u64 + 1;
        let (tasks, _) = read_matching_events(&[(path.clone(), offset)], "bench-k-1", "k");
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].requested_width, 2);
        // A file shorter than the offset (replaced) is read whole.
        let (tasks, _) = read_matching_events(&[(path, 1 << 30)], "bench-k-1", "k");
        assert_eq!(tasks.len(), 2);
    }

    #[test]
    fn width_knob_detection_recognizes_placeholders_and_env_alternatives() {
        let cmd = |parts: &[&str]| parts.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        assert!(command_has_width_knob(&cmd(&[
            "cargo", "test", "-j", "{cpus}"
        ])));
        assert!(command_has_width_knob(&cmd(&[
            "cargo",
            "test",
            "--",
            "--test-threads={cpus}"
        ])));
        assert!(command_has_width_knob(&cmd(&["pytest", "-n", "{workers}"])));
        assert!(command_has_width_knob(&cmd(&[
            "sh",
            "-c",
            "pytest -n \"$NICELY_CPUS\""
        ])));
        assert!(command_has_width_knob(&cmd(&[
            "sh",
            "-c",
            "pytest -n \"$NICELY_WORKERS\""
        ])));
        assert!(!command_has_width_knob(&cmd(&["cargo", "test"])));
        assert!(!command_has_width_knob(&cmd(&["sh", "-c", "sleep 0.2"])));
        assert!(!command_has_width_knob(&[]));
    }

    #[test]
    fn width_timing_summary_computes_medians_totals_and_max_wait() {
        let mut r1 = ok_run(3_700, Some(3_500), 200);
        r1.wait_ms = 215_000;
        let mut r2 = ok_run(3_800, Some(3_500), 200);
        r2.wait_ms = 0;
        let mut r3 = ok_run(3_600, Some(3_500), 200);
        r3.wait_ms = 12_000;

        let mut e1 = ok_run(1_000, Some(900), 100);
        e1.wait_ms = 2_000;
        let mut e2 = ok_run(2_000, Some(1_800), 100);
        e2.wait_ms = 6_000;

        let a = analyze(
            &[(1, vec![]), (2, vec![e1, e2]), (4, vec![r1, r2, r3])],
            8,
            0.5,
            None,
        );
        let summaries = summarize_widths(&a.widths);
        assert_eq!(summaries.len(), 3);

        // 0 runs
        assert_eq!(summaries[0].width, 1);
        assert_eq!(summaries[0].runs, 0);
        assert_eq!(summaries[0].median_run_ms, None);
        assert_eq!(summaries[0].median_wait_ms, None);
        assert_eq!(summaries[0].total_run_ms, 0);
        assert_eq!(summaries[0].total_wait_ms, 0);
        assert_eq!(summaries[0].max_wait_ms, 0);
        assert_eq!(
            format_width_summary(&summaries[0]),
            "nicely bench:   width 1 (0 runs): no events"
        );

        // 2 runs (even median averages middle two)
        assert_eq!(summaries[1].width, 2);
        assert_eq!(summaries[1].runs, 2);
        assert_eq!(summaries[1].median_run_ms, Some(1_500.0));
        assert_eq!(summaries[1].total_run_ms, 3_000);
        assert_eq!(summaries[1].median_wait_ms, Some(4_000.0));
        assert_eq!(summaries[1].total_wait_ms, 8_000);
        assert_eq!(summaries[1].max_wait_ms, 6_000);
        assert_eq!(
            format_width_summary(&summaries[1]),
            "nicely bench:   width 2 (2 runs): ran median 1.5s (total 3.0s), queued median 4.0s (total 8.0s, max 6.0s)"
        );

        // 3 runs (odd median picks middle element)
        assert_eq!(summaries[2].width, 4);
        assert_eq!(summaries[2].runs, 3);
        assert_eq!(summaries[2].median_run_ms, Some(3_700.0));
        assert_eq!(summaries[2].total_run_ms, 11_100);
        assert_eq!(summaries[2].median_wait_ms, Some(12_000.0));
        assert_eq!(summaries[2].total_wait_ms, 227_000);
        assert_eq!(summaries[2].max_wait_ms, 215_000);
        assert_eq!(
            format_width_summary(&summaries[2]),
            "nicely bench:   width 4 (3 runs): ran median 3.7s (total 11.1s), queued median 12.0s (total 227.0s, max 215.0s)"
        );

        // 1 run uses singular format
        let mut single = ok_run(3_700, Some(3_500), 200);
        single.wait_ms = 215_000;
        let single_a = analyze(&[(4, vec![single])], 8, 0.5, None);
        let single_s = summarize_widths(&single_a.widths);
        assert_eq!(
            format_width_summary(&single_s[0]),
            "nicely bench:   width 4 (1 run): ran 3.7s, queued 215.0s"
        );
    }

    #[test]
    fn run_progress_line_distinguishes_wall_queued_and_run_time() {
        assert_eq!(
            format_run_progress("", 4, 1, 3, 0, 218.7, Some((215_000, 3_700))),
            "nicely bench: width 4 run 1/3: exit 0 after 218.7s wall (queued 215.0s, ran 3.7s)"
        );
        assert_eq!(
            format_run_progress("bisect ", 3, 2, 3, 1, 14.24, None),
            "nicely bench: bisect width 3 run 2/3: exit 1 after 14.2s (wall, includes queue wait)"
        );
    }

    #[test]
    fn event_joining_preserves_wait_ms_and_defaults_missing_to_zero() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events-2026-12.jsonl");
        let lines = [
            r#"{"t":220000,"kind":"task","run":"bench-k-1","task":"k","cpus_min":4,"width":4,"ran":true,"start_ms":216300,"wait_ms":215000,"duration_ms":3700,"exit":0}"#,
            r#"{"t":225000,"kind":"task","run":"bench-k-1","task":"k","cpus_min":1,"width":1,"ran":true,"start_ms":224000,"duration_ms":1000,"exit":0}"#,
        ];
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        let (tasks, samples) = read_matching_events(&[(path, 0)], "bench-k-1", "k");
        let joined = join_runs(&tasks, &samples, &[1, 4]);
        assert_eq!(joined[0].0, 1);
        assert_eq!(joined[0].1[0].wait_ms, 0);
        assert_eq!(joined[1].0, 4);
        assert_eq!(joined[1].1[0].wait_ms, 215_000);
        assert_eq!(joined[1].1[0].duration_ms, 3_700);
    }

    fn report_json(analysis: Analysis, machine_cpus: usize) -> serde_json::Value {
        let report = BenchReport {
            schema: 1,
            key: "suite:e2e".into(),
            label: "bench-suite_e2e-1700000000".into(),
            cmd: vec!["e2e-runner".into(), "--workers={cpus}".into()],
            host: HostInfo {
                name: "bench-host".into(),
                cpus: machine_cpus,
                mem_mb: 36864,
                version: "0.8.21".into(),
            },
            widths: analysis.widths,
            knee: analysis.knee,
            mem: analysis.mem,
            proposed: analysis.proposed,
            notes: analysis.notes,
        };
        serde_json::to_value(&report).unwrap()
    }

    fn parse_fixture_inputs(v: &serde_json::Value) -> (usize, f64, Vec<(usize, Vec<RunRecord>)>) {
        let machine_cpus = v["host"]["cpus"].as_u64().unwrap() as usize;
        let eff_threshold = v["knee"]["eff_threshold"].as_f64().unwrap();
        let inputs = v["widths"]
            .as_array()
            .unwrap()
            .iter()
            .map(|w| {
                let width = w["width"].as_u64().unwrap() as usize;
                let runs = w["runs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| RunRecord {
                        duration_ms: r["duration_ms"].as_u64().unwrap(),
                        wait_ms: r["wait_ms"].as_u64().unwrap(),
                        cpu_ms: r["cpu_ms"].as_u64(),
                        peak_mb: r["peak_mb"].as_u64().unwrap(),
                        peak_mc: r["peak_mc"].as_u64(),
                        exit: r["exit"].as_i64().map(|x| x as i32),
                        cpus_outside_max: r["cpus_outside_max"].as_f64().unwrap(),
                        cpus_outside_mean: r["cpus_outside_mean"].as_f64().unwrap(),
                        mem_pressure: r["mem_pressure"].as_bool().unwrap(),
                        samples: r["samples"].as_u64().unwrap() as usize,
                        granted: r["granted"].as_u64().map(|x| x as usize),
                        nested_cpus_max: r["nested_cpus_max"].as_u64().map(|x| x as usize),
                        throttled_usec: r["throttled_usec"].as_u64(),
                        throttled_ratio: r["throttled_ratio"].as_f64(),
                        container_unmeasured: r["container_unmeasured"].as_bool().unwrap_or(false),
                    })
                    .collect();
                (width, runs)
            })
            .collect();
        (machine_cpus, eff_threshold, inputs)
    }

    #[test]
    fn real_outside_load_fixtures_fit_per_worker_memory_while_keeping_timing_invalid() {
        let fixtures = [
            ("e2e_1", include_str!("../tests/fixtures/bench/e2e_1.json")),
            ("e2e_2", include_str!("../tests/fixtures/bench/e2e_2.json")),
            ("e2e_3", include_str!("../tests/fixtures/bench/e2e_3.json")),
            ("e2e_4", include_str!("../tests/fixtures/bench/e2e_4.json")),
            ("e2e_5", include_str!("../tests/fixtures/bench/e2e_5.json")),
        ];

        for (name, raw) in fixtures {
            let orig: serde_json::Value = serde_json::from_str(raw).unwrap();
            let (machine_cpus, eff_threshold, inputs) = parse_fixture_inputs(&orig);
            let old_fixed_mb = orig["mem"]["fixed_mb"].as_u64().unwrap();

            let analysis = analyze(&inputs, machine_cpus, eff_threshold, None);
            let v = report_json(analysis, machine_cpus);

            // Timing validity stays disqualified by outside_load.
            let widths = v["widths"].as_array().unwrap();
            assert_eq!(widths.len(), 3, "{name}: expected 3 widths");
            for w in widths {
                assert_eq!(w["valid"], false, "{name}: timing valid should stay false");
                assert_eq!(
                    w["invalid_reason"], "outside_load",
                    "{name}: timing invalid_reason should stay outside_load"
                );
                assert_eq!(
                    w["mem_valid"], true,
                    "{name}: outside_load must not disqualify memory: {w}"
                );
                assert!(
                    w["mem_invalid_reason"].is_null(),
                    "{name}: mem_invalid_reason should be null: {w}"
                );
            }
            assert_eq!(v["knee"]["verdict"], "INSUFFICIENT", "{name}");
            assert!(v["proposed"]["cpus"].is_null(), "{name}");

            // Memory now gets a base + per-worker fit.
            assert_eq!(v["mem"]["fit"], "per_worker", "{name}: {v}");
            let fixed_mb = v["mem"]["fixed_mb"].as_u64().unwrap();
            let per_worker_mb = v["mem"]["per_worker_mb"].as_u64().unwrap();
            assert!(
                per_worker_mb > 0,
                "{name}: expected positive per_worker_mb: {}",
                v["mem"]
            );
            assert!(
                v["proposed"]["mem_per_worker"].is_string(),
                "{name}: expected proposed.mem_per_worker: {}",
                v["proposed"]
            );
            assert!(
                fixed_mb + per_worker_mb < old_fixed_mb,
                "{name}: width-1 booking ({}) should be tighter than old fixed_only ({old_fixed_mb})",
                fixed_mb + per_worker_mb
            );
            assert!(v["mem"]["advice"].is_null(), "{name}: unexpected advice");

            // Per-width envelope checks hold at widths 1, 3, and 6.
            let checks = v["mem"]["checks"]
                .as_array()
                .unwrap_or_else(|| panic!("{name}: missing mem.checks: {}", v["mem"]));
            let checked_widths: Vec<u64> = checks
                .iter()
                .map(|c| c["width"].as_u64().unwrap())
                .collect();
            assert_eq!(checked_widths, vec![1, 3, 6], "{name}: {checks:?}");
            for (c, (w, runs)) in checks.iter().zip(&inputs) {
                let peak = runs.iter().map(|r| r.peak_mb).max().unwrap();
                let fitted = fixed_mb + per_worker_mb * (*w as u64);
                assert_eq!(c["ok"], true, "{name}: check failed at width {w}: {c}");
                assert_eq!(c["peak_mb"], peak, "{name}: {c}");
                assert_eq!(c["fitted_mb"], fitted, "{name}: {c}");
                assert!(
                    (fitted as f64) >= (peak as f64) * HEADROOM,
                    "{name}: fit {fitted} < peak {peak} * {HEADROOM} at width {w}"
                );
            }
        }
    }

    #[test]
    fn memory_validity_ignores_outside_load_and_unsampled_but_rejects_memory_disqualifiers() {
        let mut outside = ok_run(1000, Some(900), 300);
        outside.cpus_outside_max = 4.0;
        let mut unsampled = ok_run(1000, Some(900), 500);
        unsampled.samples = 0;

        // Outside load + unsampled still yield a per_worker memory fit while timing is invalid.
        let a = analyze(&[(1, vec![outside]), (3, vec![unsampled])], 8, 0.5, None);
        let v = report_json(a, 8);
        assert_eq!(v["widths"][0]["valid"], false);
        assert_eq!(v["widths"][0]["invalid_reason"], "outside_load");
        assert_eq!(v["widths"][0]["mem_valid"], true);
        assert!(v["widths"][0]["mem_invalid_reason"].is_null());
        assert_eq!(v["widths"][1]["valid"], false);
        assert_eq!(v["widths"][1]["invalid_reason"], "unsampled");
        assert_eq!(v["widths"][1]["mem_valid"], true);
        assert!(v["widths"][1]["mem_invalid_reason"].is_null());
        assert_eq!(v["mem"]["fit"], "per_worker");
        assert!(v["mem"]["per_worker_mb"].as_u64().unwrap() > 0);

        // Failed, short_grant, nested_clamp, and mem_pressure all disqualify memory too.
        let mut failed = ok_run(1000, Some(900), 300);
        failed.exit = Some(2);
        let mut short = ok_run(1000, Some(900), 400);
        short.granted = Some(1);
        let mut nested = ok_run(1000, Some(900), 500);
        nested.nested_cpus_max = Some(2);
        let mut pressure = ok_run(1000, Some(900), 600);
        pressure.mem_pressure = true;

        let b = analyze(
            &[
                (1, vec![failed]),
                (2, vec![short]),
                (4, vec![nested]),
                (6, vec![pressure]),
            ],
            8,
            0.5,
            None,
        );
        let bv = report_json(b, 8);
        let expected = [
            (0, "failed"),
            (1, "short_grant"),
            (2, "nested_clamp"),
            (3, "mem_pressure"),
        ];
        for (idx, reason) in expected {
            assert_eq!(bv["widths"][idx]["mem_valid"], false);
            assert_eq!(bv["widths"][idx]["mem_invalid_reason"], reason);
        }
    }

    #[derive(Debug)]
    struct ParsedAdvice<'a> {
        header: &'a str,
        rerun_widths: Option<Vec<usize>>,
        repeat: Option<usize>,
        reason_widths: Vec<usize>,
    }

    fn parse_advice(advice: &str) -> ParsedAdvice<'_> {
        let (header, details) = advice
            .split_once(": ")
            .unwrap_or_else(|| panic!("expected '<action>: <reasons>' advice: {advice}"));
        let rerun_widths = header
            .strip_prefix("rerun widths ")
            .or_else(|| header.strip_prefix("rerun width "))
            .map(|rest| {
                let token = rest.split_whitespace().next().unwrap();
                token
                    .split(',')
                    .map(|w| w.parse::<usize>().unwrap())
                    .collect::<Vec<_>>()
            });
        let repeat = header.split_once("--repeat ").map(|(_, rest)| {
            rest.split(|c: char| !c.is_ascii_digit())
                .next()
                .unwrap()
                .parse::<usize>()
                .unwrap()
        });
        let reason_widths = details
            .split("; ")
            .map(|clause| {
                let rest = clause
                    .strip_prefix("width ")
                    .unwrap_or_else(|| panic!("reason clause must name its width: {clause:?}"));
                let w = rest
                    .split_whitespace()
                    .next()
                    .unwrap()
                    .parse::<usize>()
                    .unwrap();
                assert!(
                    rest.split_whitespace().count() >= 2,
                    "reason clause must explain why width {w} was unusable: {clause:?}"
                );
                w
            })
            .collect();
        ParsedAdvice {
            header,
            rerun_widths,
            repeat,
            reason_widths,
        }
    }

    #[test]
    fn ranged_task_with_only_one_memory_valid_width_fails_with_rerun_advice() {
        let mut failed = ok_run(1000, Some(900), 500);
        failed.exit = Some(1);
        let mut pressure = ok_run(1000, Some(900), 900);
        pressure.mem_pressure = true;

        let a = analyze(
            &[
                (1, vec![ok_run(1000, Some(900), 300)]),
                (3, vec![failed]),
                (6, vec![pressure]),
            ],
            8,
            0.5,
            None,
        );
        let v = report_json(a, 8);
        assert_eq!(v["widths"][0]["mem_valid"], true);
        assert_eq!(v["widths"][1]["mem_valid"], false);
        assert_eq!(v["widths"][1]["mem_invalid_reason"], "failed");
        assert_eq!(v["widths"][2]["mem_valid"], false);
        assert_eq!(v["widths"][2]["mem_invalid_reason"], "mem_pressure");

        assert_eq!(v["mem"]["fit"], "failed");
        assert!(v["proposed"]["mem"].is_null());
        assert!(v["proposed"]["mem_per_worker"].is_null());

        let advice = v["mem"]["advice"]
            .as_str()
            .expect("expected rerun advice string in mem.advice");
        let parsed = parse_advice(advice);
        let unusable_widths: Vec<usize> = v["widths"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|w| w["mem_valid"] == false)
            .map(|w| w["width"].as_u64().unwrap() as usize)
            .collect();
        assert_eq!(parsed.rerun_widths, Some(unusable_widths.clone()));
        assert_eq!(parsed.repeat, Some(2));
        assert_eq!(parsed.reason_widths, unusable_widths);
    }

    #[test]
    fn flat_peaks_ranged_task_keeps_fixed_only_with_note_and_passing_checks() {
        let a = analyze(
            &[
                (1, vec![ok_run(1000, Some(900), 400)]),
                (3, vec![ok_run(500, Some(950), 400)]),
                (6, vec![ok_run(450, Some(1000), 400)]),
            ],
            8,
            0.5,
            None,
        );
        let v = report_json(a, 8);
        assert_eq!(v["mem"]["fit"], "fixed_only");
        assert_eq!(v["mem"]["per_worker_mb"], 0);
        assert!(v["mem"]["fixed_mb"].as_u64().unwrap() >= 500);
        assert!(v["mem"]["advice"].is_null());

        let checks = v["mem"]["checks"].as_array().expect("mem.checks array");
        assert_eq!(checks.len(), 3);
        assert!(checks.iter().all(|c| c["ok"] == true));

        let notes = v["notes"].as_array().unwrap();
        assert!(
            notes
                .iter()
                .filter_map(|n| n.as_str())
                .any(|n| n.to_lowercase().contains("flat")),
            "expected a note explaining flat peaks: {notes:?}"
        );
    }

    #[test]
    fn fixed_width_task_keeps_fixed_only_without_flat_peaks_note() {
        let a = analyze(&[(1, vec![ok_run(1000, Some(900), 400)])], 8, 0.5, None);
        let v = report_json(a, 8);
        assert_eq!(v["mem"]["fit"], "fixed_only");
        assert_eq!(v["mem"]["per_worker_mb"], 0);
        assert!(v["mem"]["fixed_mb"].as_u64().unwrap() >= 500);
        assert!(v["mem"]["advice"].is_null());

        let checks = v["mem"]["checks"].as_array().expect("mem.checks array");
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0]["width"], 1);
        assert_eq!(checks[0]["ok"], true);

        let notes = v["notes"].as_array().unwrap();
        assert!(
            !notes
                .iter()
                .filter_map(|n| n.as_str())
                .any(|n| n.to_lowercase().contains("flat")),
            "fixed-width task should not get a flat-peaks note: {notes:?}"
        );
    }

    #[test]
    fn bench_report_json_does_not_remove_existing_fields() {
        fn assert_keys_preserved(old: &serde_json::Value, new: &serde_json::Value, path: &str) {
            if let (Some(old_obj), Some(new_obj)) = (old.as_object(), new.as_object()) {
                for (k, old_val) in old_obj {
                    let child_path = format!("{path}.{k}");
                    let new_val = new_obj.get(k).unwrap_or_else(|| {
                        panic!("existing JSON field removed: {child_path}");
                    });
                    assert_keys_preserved(old_val, new_val, &child_path);
                }
            } else if let (Some(old_arr), Some(new_arr)) = (old.as_array(), new.as_array()) {
                assert_eq!(
                    new_arr.len(),
                    old_arr.len(),
                    "array length mismatch at {path}"
                );
                for (idx, (old_el, new_el)) in old_arr.iter().zip(new_arr).enumerate() {
                    assert_keys_preserved(old_el, new_el, &format!("{path}[{idx}]"));
                }
            }
        }

        for raw in [
            include_str!("../tests/fixtures/bench/e2e_1.json"),
            include_str!("../tests/fixtures/bench/e2e_2.json"),
            include_str!("../tests/fixtures/bench/e2e_3.json"),
            include_str!("../tests/fixtures/bench/e2e_4.json"),
            include_str!("../tests/fixtures/bench/e2e_5.json"),
        ] {
            let orig: serde_json::Value = serde_json::from_str(raw).unwrap();
            let (machine_cpus, eff_threshold, inputs) = parse_fixture_inputs(&orig);
            let analysis = analyze(&inputs, machine_cpus, eff_threshold, None);
            let new_v = report_json(analysis, machine_cpus);
            assert_keys_preserved(&orig, &new_v, "$");
        }
    }

    #[test]
    fn verify_mem_fit_flags_underfitting_widths_against_headroom() {
        let peaks = [(1, 1000), (3, 2000), (6, 4000)];
        // Deliberately under-sized fit: covers w=1 (1300 >= 1250) and w=3 (2500 >= 2500),
        // but violates w=6 (4300 < 5000 required for 4000M * 1.25).
        let checks = verify_mem_fit(&peaks, 700, 600);
        assert_eq!(checks.len(), 3);
        assert!(checks[0].ok);
        assert_eq!(checks[0].fitted_mb, 1300);
        assert_eq!(checks[0].required_mb, 1250);
        assert!(checks[1].ok);
        assert_eq!(checks[1].fitted_mb, 2500);
        assert_eq!(checks[1].required_mb, 2500);
        assert!(!checks[2].ok);
        assert_eq!(checks[2].fitted_mb, 4300);
        assert_eq!(checks[2].required_mb, 5000);
    }

    #[test]
    fn nested_clamp_advice_directs_unwrapping_instead_of_rerunning() {
        // Pure nested_clamp: should not suggest rerunning the clamped widths.
        let mut clamped = ok_run(1000, Some(900), 600);
        clamped.nested_cpus_max = Some(2);
        let pure = analyze(
            &[
                (1, vec![ok_run(1000, Some(900), 300)]),
                (4, vec![clamped.clone()]),
                (6, vec![clamped.clone()]),
            ],
            8,
            0.5,
            None,
        );
        assert_eq!(pure.mem.fit, MemFitKind::Failed);
        let pure_advice = pure.mem.advice.as_deref().expect("expected advice");
        let pure_parsed = parse_advice(pure_advice);
        assert_eq!(
            pure_parsed.rerun_widths, None,
            "nested_clamp widths must not be listed to rerun: {pure_advice}"
        );
        assert_eq!(pure_parsed.repeat, None);
        assert!(
            pure_parsed.header.contains("unwrapped"),
            "advice must tell caller to bench the unwrapped inner command: {pure_advice}"
        );
        assert_eq!(pure_parsed.reason_widths, vec![4, 6]);

        // Mixed short_grant + nested_clamp with 3 runs per width: only width 4 is listed to rerun
        // with --repeat 3, while width 6 directs unwrapping and both appear in per-width reasons.
        let mut short = ok_run(1000, Some(900), 500);
        short.granted = Some(2);
        let mut nested = ok_run(1000, Some(900), 600);
        nested.nested_cpus_max = Some(3);
        let mixed = analyze(
            &[
                (1, vec![ok_run(1000, Some(900), 300); 3]),
                (4, vec![short; 3]),
                (6, vec![nested; 3]),
            ],
            8,
            0.5,
            None,
        );
        assert_eq!(mixed.mem.fit, MemFitKind::Failed);
        let mixed_advice = mixed.mem.advice.as_deref().expect("expected advice");
        let mixed_parsed = parse_advice(mixed_advice);
        assert_eq!(
            mixed_parsed.rerun_widths,
            Some(vec![4]),
            "only rerunnable width 4 should be in rerun list: {mixed_advice}"
        );
        assert_eq!(mixed_parsed.repeat, Some(3));
        assert!(
            mixed_parsed.header.contains("unwrapped"),
            "mixed advice must still direct unwrapping for nested_clamp: {mixed_advice}"
        );
        assert_eq!(mixed_parsed.reason_widths, vec![4, 6]);
    }

    #[test]
    fn ranged_task_with_only_one_long_enough_width_is_unmeasured_not_fixed_only() {
        let a = analyze(
            &[
                (1, vec![ok_run(500, Some(450), 300)]),
                (2, vec![ok_run(150, Some(250), 1)]),
                (4, vec![ok_run(120, Some(250), 1)]),
            ],
            8,
            0.5,
            None,
        );
        assert_eq!(a.mem.fit, MemFitKind::Unmeasured);
        assert!(a.mem.advice.is_none());
        assert!(a.proposed.mem.is_none());
        assert!(a.proposed.mem_per_worker.is_none());
        assert!(a.notes.iter().any(|n| n.contains("fewer than 2 widths")));
    }

    #[test]
    fn sub_400ms_ranged_task_stays_unmeasured_even_with_short_grant_or_pressure() {
        let mut pressure = ok_run(150, Some(140), 1);
        pressure.mem_pressure = true;
        let mut short = ok_run(150, Some(140), 1);
        short.granted = Some(2);

        let a = analyze(
            &[
                (1, vec![ok_run(150, Some(140), 1)]),
                (2, vec![pressure]),
                (4, vec![short]),
            ],
            8,
            0.5,
            None,
        );
        assert_eq!(
            a.widths[1].mem_invalid_reason,
            Some(InvalidReason::MemPressure)
        );
        assert_eq!(
            a.widths[2].mem_invalid_reason,
            Some(InvalidReason::ShortGrant)
        );
        assert_eq!(a.mem.fit, MemFitKind::Unmeasured);
        assert!(a.mem.advice.is_none());
        assert!(a.proposed.mem.is_none());
        assert!(a.proposed.mem_per_worker.is_none());
    }

    #[test]
    fn unmeasured_container_runs_report_container_not_measured_with_no_rerun_advice() {
        let make_task = |width: usize,
                         container_cgroup: Option<&str>,
                         container_peak_mb: Option<u64>,
                         container_mem_declared: bool,
                         peak_mb: u64| RawTaskEvent {
            requested_width: width,
            granted: Some(width),
            nested_cpus_max: None,
            start_ms: 1_000,
            end_ms: 11_000,
            duration_ms: 10_000,
            wait_ms: 0,
            cpu_ms: Some(if container_cgroup.is_some() {
                width as u64 * 8_000
            } else {
                200
            }),
            peak_mb,
            peak_mc: Some(1_000),
            exit: Some(0),
            throttled_usec: Some(0),
            container_cgroup: container_cgroup.map(String::from),
            container_peak_mb,
            container_mem_declared,
            docker_daemon_peak_mb: None,
        };
        let noisy_samples = vec![RawSampleEvent {
            t: 6_000,
            cores_outside: 3.5,
            pressure: "psi 0.00%".into(),
            mem_backstop: false,
        }];

        // Case 1: unsliced host (macOS, Linux with NICELY_CGROUP=0, or Linux scope-only without
        // busctl) where container memory was declared but no container_peak_mb was recorded.
        let unsliced_tasks = vec![
            make_task(1, None, None, true, 32),
            make_task(2, None, None, true, 34),
        ];
        let inputs = join_runs(&unsliced_tasks, &noisy_samples, &[1, 2]);
        assert!(inputs[0].1[0].container_unmeasured);
        assert!(inputs[1].1[0].container_unmeasured);
        let a = analyze(&inputs, 8, 0.5, None);
        assert_eq!(
            a.widths[0].invalid_reason,
            Some(InvalidReason::ContainerUnmeasured)
        );
        assert_eq!(
            a.widths[0].mem_invalid_reason,
            Some(InvalidReason::ContainerUnmeasured)
        );
        assert_eq!(a.mem.fit, MemFitKind::Unmeasured);
        assert!(
            a.mem.advice.is_none(),
            "must give no rerun advice: {:?}",
            a.mem.advice
        );
        assert!(a.proposed.mem.is_none());
        assert!(a.proposed.mem_per_worker.is_none());
        assert!(
            a.notes
                .iter()
                .any(|n| n.contains("container not measured on this host")),
            "{:?}",
            a.notes
        );

        // Case 2: event explicitly reports container_cgroup == "unmeasured".
        let explicit_unmeasured = vec![
            make_task(1, Some("unmeasured"), None, false, 32),
            make_task(2, Some("unmeasured"), None, false, 34),
        ];
        let explicit_inputs = join_runs(&explicit_unmeasured, &noisy_samples, &[1, 2]);
        assert!(explicit_inputs[0].1[0].container_unmeasured);
        let explicit = analyze(&explicit_inputs, 8, 0.5, None);
        assert_eq!(explicit.mem.fit, MemFitKind::Unmeasured);
        assert!(explicit.mem.advice.is_none());

        // Case 3: measured rootful-twin container runs (container_cgroup == "rootful-twin", low
        // outside load, GB-range peaks) stay valid and produce a per-worker memory fit.
        let quiet_samples = vec![RawSampleEvent {
            t: 6_000,
            cores_outside: 0.1,
            pressure: "psi 0.00%".into(),
            mem_backstop: false,
        }];
        let measured_tasks = vec![
            make_task(1, Some("rootful-twin"), Some(2470), true, 2500),
            make_task(2, Some("rootful-twin"), Some(3465), true, 3500),
        ];
        let measured_inputs = join_runs(&measured_tasks, &quiet_samples, &[1, 2]);
        assert!(!measured_inputs[0].1[0].container_unmeasured);
        assert!(!measured_inputs[1].1[0].container_unmeasured);
        let measured = analyze(&measured_inputs, 8, 0.5, None);
        assert!(measured.widths.iter().all(|w| w.valid && w.mem_valid));
        assert_eq!(measured.mem.fit, MemFitKind::PerWorker);
        assert!(measured.mem.fixed_mb > 0 && measured.mem.per_worker_mb > 0);
        assert!(measured.mem.advice.is_none());
    }
}
