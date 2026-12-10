//! `nicely report`: offline utilisation report folded over `events-*.jsonl`.
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use clap::Parser;

use crate::cli;
use crate::engine::effect::EventRecord;
use crate::fold::{
    BucketSummary, DEFAULT_MIN_RUNS, DEFAULT_TOP, FoldConfig, FoldReport, FoldState, HoldReason,
    MemFlagKind, MemorySource, Quantiles, TaskFoldConfig, TaskFoldState, TaskSummary, TasksReport,
    format_hour_human, format_utc_datetime, parse_iso_utc_ms,
};

const HELP: &str = "\
usage: nicely report [PATH...] [--since ISO] [--until ISO] [--host LABEL] [--json|--csv]
       nicely report --tasks [PATH...] [--since ISO] [--until ISO] [--host LABEL]
                     [--top N] [--all] [--min-runs N] [--key GLOB] [--verbose] [--json]

Fold one or more events-*.jsonl logs offline into per-minute utilisation buckets,
p10/p50/p90 summary tables (queue>0 and any running), wait-cause share, idle-while-queued
share, and the ten worst hours.

With --tasks, fold per-key sizing evidence over the last 7 days (relative to the latest
event in the log, unless --since/--until is given) and rank tasks worth tuning, throttled
tasks, and keys that still need more measurements.

Arguments:
  PATH...         Event log files to fold (defaults to $XDG_STATE_HOME/nicely/events-*.jsonl).

Options:
  --tasks         Emit the per-key task sizing and tuning report (conflicts with --csv).
  --since ISO     Include records at or after this UTC ISO-8601 timestamp (inclusive).
  --until ISO     Include records before this UTC ISO-8601 timestamp (exclusive).
  --host LABEL    Label printed in the report header (defaults to the local hostname).
  --top N         Maximum rows per section in --tasks mode (default: 10).
  --all           Show all matching rows in --tasks mode (including low-impact holds).
  --min-runs N    Minimum clean runs / solo windows before judging a key (default: 3).
  --key GLOB      Filter --tasks output to task keys matching GLOB (* and ? wildcards).
  --verbose       Include internal scores, gate names, dsh counts, and daemon_cgroups details.
  --json          Emit the structured JSON report (schema 1) to stdout.
  --csv           Emit the per-minute CSV series to stdout (utilisation mode only).
  -h, --help      Print this help and exit 0.
";

fn report_usage() -> ! {
    eprint!("{HELP}");
    std::process::exit(64)
}

/// Fold one or more `events-*.jsonl` files into a [`FoldState`].
pub fn fold_files(paths: &[PathBuf], config: FoldConfig) -> Result<FoldState, String> {
    let mut state = FoldState::new(config);
    for path in paths {
        read_records(path, |rec| match rec {
            Some(r) => state.fold_record(r),
            None => state.record_skipped_line(),
        })?;
    }
    Ok(state)
}

/// Fold one or more `events-*.jsonl` files into a [`TaskFoldState`].
pub fn fold_task_files(paths: &[PathBuf], config: TaskFoldConfig) -> Result<TaskFoldState, String> {
    let mut state = TaskFoldState::new(config);
    for path in paths {
        read_records(path, |rec| match rec {
            Some(r) => state.fold_record(r),
            None => state.record_skipped_line(),
        })?;
    }
    Ok(state)
}

fn read_records(path: &Path, mut on_line: impl FnMut(Option<&EventRecord>)) -> Result<(), String> {
    let file = File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut buf = Vec::new();
    let mut line_no = 0usize;
    loop {
        buf.clear();
        let n = reader
            .read_until(b'\n', &mut buf)
            .map_err(|e| format!("{}:{}: {e}", path.display(), line_no + 1))?;
        if n == 0 {
            break;
        }
        line_no += 1;
        let Ok(line) = std::str::from_utf8(&buf) else {
            on_line(None);
            continue;
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match serde_json::from_str::<EventRecord>(trimmed) {
            Ok(record) => on_line(Some(&record)),
            Err(_) => on_line(None),
        }
    }
    Ok(())
}

fn discover_event_files(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let entries = std::fs::read_dir(dir)
        .map_err(|e| format!("cannot read event directory {}: {e}", dir.display()))?;
    let mut files: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("reading {}: {e}", dir.display()))?;
        let path = entry.path();
        if let Some(name) = path.file_name().and_then(|n| n.to_str())
            && name.starts_with("events-")
            && name.ends_with(".jsonl")
            && path.is_file()
        {
            files.push(path);
        }
    }
    files.sort();
    if files.is_empty() {
        return Err(format!(
            "no events-*.jsonl files found in {}",
            dir.display()
        ));
    }
    Ok(files)
}

fn fmt_opt(v: Option<f64>, prec: usize) -> String {
    match v {
        Some(x) => format!("{x:.prec$}"),
        None => "-".into(),
    }
}

fn write_bucket(out: &mut String, host: &str, name: &str, b: &BucketSummary) {
    let _ = writeln!(
        out,
        "[{host}] minutes with {name}: {} ({:.1} h)",
        b.minutes, b.hours
    );
    let rows: [(&str, Quantiles); 7] = [
        ("cpu_granted", b.ratios.cpu_granted),
        ("cpu_ours", b.ratios.cpu_ours),
        ("cpu_busy", b.ratios.cpu_busy),
        ("cpu_runmean", b.ratios.cpu_runmean),
        ("mem_booked", b.ratios.mem_booked),
        ("mem_inslice", b.ratios.mem_inslice),
        ("mem_real", b.ratios.mem_real),
    ];
    for (label, q) in rows {
        let _ = writeln!(
            out,
            "    {label:<12} p10 {:>5}  median {:>5}  p90 {:>5}",
            fmt_opt(q.p10, 2),
            fmt_opt(q.p50, 2),
            fmt_opt(q.p90, 2)
        );
    }
    let av = b.mem_avail_gib;
    let _ = writeln!(
        out,
        "    nicely mem_avail GiB p10 {} median {} p90 {}",
        fmt_opt(av.p10, 1),
        fmt_opt(av.p50, 1),
        fmt_opt(av.p90, 1)
    );
    let dm = b.daemon_mem_gib;
    let _ = writeln!(
        out,
        "    daemon mem GiB (sampled minutes {}): median {} p90 {} max {}",
        dm.sampled_minutes,
        fmt_opt(dm.p50, 2),
        fmt_opt(dm.p90, 2),
        fmt_opt(dm.max, 2)
    );
}

/// Render the human-readable utilisation summary table.
pub fn format_human(report: &FoldReport) -> String {
    let mut out = String::new();
    let host = &report.host;

    write_bucket(&mut out, host, "queue>0", &report.queued);
    write_bucket(&mut out, host, "any running", &report.any_running);

    let cause_str = if report.wait_cause_share.is_empty() {
        "(none)".to_string()
    } else {
        report
            .wait_cause_share
            .iter()
            .map(|c| format!("{} {:.0}%", c.cause, c.share * 100.0))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let _ = writeln!(
        out,
        "[{host}] queue wait cause share (queued task-minutes): {cause_str}"
    );

    let mem_desc = match report.memory_source {
        MemorySource::Measured => "measured in-slice + daemon mem where sampled",
        MemorySource::Mixed => "measured/peak-sum + daemon mem where sampled",
        MemorySource::PeakSumFallback => "peak-sum + daemon mem where sampled",
    };
    let idle = report.idle_while_queued;
    let _ = writeln!(
        out,
        "[{host}] {}/{} queued minutes ({:.0}%) had >25% of CPUs idle (machine-wide cores_busy) AND >25% of real memory idle ({mem_desc})",
        idle.minutes,
        idle.queued_minutes,
        idle.share * 100.0
    );

    let _ = writeln!(
        out,
        "[{host}] ten worst hours (queued task-minutes x min(idle CPU, idle real memory)):"
    );
    if report.worst_hours.is_empty() {
        let _ = writeln!(out, "    (none)");
    } else {
        for h in &report.worst_hours {
            let _ = writeln!(
                out,
                "    {} waste {:6.0}  queued-min {:2}  mean queued {:5.1}  cpu_busy {:.2}  mem_real {:.2}  mem_booked {:.2}",
                format_hour_human(h.hour_epoch),
                h.waste,
                h.queued_minutes,
                h.mean_queued,
                h.cpu_busy,
                h.mem_real,
                h.mem_booked
            );
        }
    }
    out
}

/// Escape a CSV field per RFC 4180 while stripping control characters (`\r`, `\n`, etc.) so
/// each minute stays a single physical line, and neutralizing spreadsheet formula prefixes
/// (`=`, `+`, `-`, `@`). Plain cause strings such as `cpu=0.50;mem=0.50` remain unquoted.
fn csv_escape_field(raw: &str) -> String {
    let mut sanitized: String = raw.chars().filter(|&c| !c.is_control()).collect();
    if sanitized.trim_start().starts_with(['=', '+', '-', '@']) {
        sanitized.insert(0, '\'');
    }
    if sanitized.contains([',', '"']) || sanitized.starts_with(' ') || sanitized.ends_with(' ') {
        let mut quoted = String::with_capacity(sanitized.len() + 2);
        quoted.push('"');
        for ch in sanitized.chars() {
            if ch == '"' {
                quoted.push('"');
            }
            quoted.push(ch);
        }
        quoted.push('"');
        quoted
    } else {
        sanitized
    }
}

/// Render the per-minute series as CSV.
pub fn format_csv(report: &FoldReport) -> String {
    let mut out = String::from(
        "minute_utc,queued,running,ntasks,cpu_granted,cpu_ours,cpu_busy,cpu_runmean,mem_booked,mem_inslice,mem_real,mem_avail_mb,daemon_mem_mb,cause\n",
    );
    for r in &report.minutes {
        let daemon = r
            .daemon_mem_mb
            .map(|mb| format!("{mb:.3}"))
            .unwrap_or_default();
        let raw_cause = r
            .cause
            .iter()
            .map(|(k, v)| format!("{k}={v:.2}"))
            .collect::<Vec<_>>()
            .join(";");
        let cause = csv_escape_field(&raw_cause);
        let _ = writeln!(
            out,
            "{},{:.3},{:.3},{},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3},{daemon},{cause}",
            r.minute_utc,
            r.queued,
            r.running,
            r.ntasks,
            r.cpu_granted,
            r.cpu_ours,
            r.cpu_busy,
            r.cpu_runmean,
            r.mem_booked,
            r.mem_inslice,
            r.mem_real,
            r.mem_avail_mb
        );
    }
    out
}

fn fmt_gb_usize(mb: usize) -> String {
    format!("{:.1} GB", mb as f64 / 1024.0)
}

fn fmt_gb_u64(mb: u64) -> String {
    format!("{:.1} GB", mb as f64 / 1024.0)
}

fn fmt_times(n: usize) -> String {
    if n == 1 {
        "1 time".to_string()
    } else {
        format!("{n} times")
    }
}

fn fmt_weekly_rate(val: f64, unit: &str, allow_zero: bool) -> String {
    if allow_zero && val <= 0.0 {
        format!("0.0 {unit}")
    } else if val < 0.1 {
        format!("<0.1 {unit}")
    } else {
        format!("~{val:.1} {unit}")
    }
}

fn fmt_throttle_mult(ratio: f64) -> String {
    if ratio >= 1.0 {
        format!("{ratio:.1}×")
    } else {
        format!("{ratio:.2}×")
    }
}

fn gate_labels(t: &TaskSummary) -> String {
    let mut labels = Vec::new();
    if t.gates.under_mem {
        labels.push("under-mem");
    }
    if t.gates.over_mem {
        labels.push("over-mem");
    }
    if t.gates.over_cpu {
        labels.push("over-cpu");
    }
    if t.gates.throttled {
        labels.push("throttled");
    }
    if t.gates.hold {
        labels.push("hold");
    }
    if labels.is_empty() {
        "-".to_string()
    } else {
        labels.join(",")
    }
}

fn format_worth_tuning_saw(t: &TaskSummary, verbose: bool) -> String {
    let mut parts: Vec<String> = Vec::new();
    let unresolved_oom_row = t.gates.under_mem && t.unresolved_oom_count > 0;
    if unresolved_oom_row {
        parts.push(format!(
            "books {}, killed for memory {} in this window",
            fmt_gb_usize(t.booked_mb),
            fmt_times(t.oom_count)
        ));
    } else if t.gates.under_mem || t.gates.over_mem {
        parts.push(format!(
            "books {}, uses {}",
            fmt_gb_usize(t.booked_mb),
            fmt_gb_u64(t.max_obs_mb.unwrap_or(0))
        ));
    }
    if t.gates.over_cpu {
        let core_noun = if t.median_width == 1 { "core" } else { "cores" };
        parts.push(format!(
            "granted {} {core_noun}, peaks at {:.1}",
            t.median_width,
            t.p90_peak_cores.unwrap_or(0.0)
        ));
    }
    let mut text = parts.join("; ");
    if t.oom_count > 0 && !unresolved_oom_row {
        let _ = write!(
            text,
            " (killed for memory {} in this window)",
            fmt_times(t.oom_count)
        );
    }
    if let Some(ref date) = t.booking_changed_date {
        let _ = write!(text, " (booking changed on {date})");
    }
    if verbose && t.unmeasured {
        let _ = write!(
            text,
            " [unmeasured dsh=1:{} dsh>1:{}]",
            t.solo_windows, t.shared_windows
        );
    }
    text
}

fn format_worth_tuning_frees(t: &TaskSummary) -> String {
    let mut parts: Vec<String> = Vec::new();
    if t.gates.over_mem {
        parts.push(fmt_weekly_rate(t.frees_gbh_per_week, "GB·h/wk", false));
    }
    if t.gates.over_cpu {
        parts.push(fmt_weekly_rate(t.frees_coreh_per_week, "core·h/wk", false));
    }
    if parts.is_empty() {
        "-".to_string()
    } else {
        parts.join(", ")
    }
}

fn format_worth_tuning_action(t: &TaskSummary) -> String {
    let mem_action = if t.gates.over_mem || t.gates.under_mem {
        match (t.mem_flag_kind, t.suggested_mem_mb) {
            (MemFlagKind::Mem, Some(to_mb)) => {
                Some(format!("--mem {}M -> {}M", t.booked_mb, to_mb))
            }
            (MemFlagKind::ContainerMem, Some(to_mb)) => {
                Some(format!("--container-mem {}M -> {}M", t.booked_mb, to_mb))
            }
            _ => Some(format!("nicely bench --key {}", t.task)),
        }
    } else {
        None
    };
    let cpu_action = t
        .gates
        .over_cpu
        .then(|| format!("nicely bench --key {}", t.task));

    match (mem_action, cpu_action) {
        (Some(m), Some(c)) if m == c => m,
        (Some(m), Some(c)) => format!("{m}; {c}"),
        (Some(m), None) => m,
        (None, Some(c)) => c,
        (None, None) => "-".to_string(),
    }
}

fn write_table(out: &mut String, headers: &[&str], rows: &[Vec<String>], right_align: &[bool]) {
    let ncols = headers.len();
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(cell.chars().count());
        }
    }

    let write_row = |out: &mut String, cells: &[String]| {
        let mut line = String::from("  ");
        for (i, cell) in cells.iter().enumerate() {
            if i > 0 {
                line.push_str("  ");
            }
            let w = widths[i];
            let len = cell.chars().count();
            let pad = w.saturating_sub(len);
            if right_align[i] {
                for _ in 0..pad {
                    line.push(' ');
                }
                line.push_str(cell);
            } else {
                line.push_str(cell);
                if i + 1 < ncols {
                    for _ in 0..pad {
                        line.push(' ');
                    }
                }
            }
        }
        let _ = writeln!(out, "{}", line.trim_end());
    };

    let header_cells: Vec<String> = headers.iter().map(|h| (*h).to_string()).collect();
    write_row(out, &header_cells);
    for row in rows {
        write_row(out, row);
    }
}

/// Render the per-key task sizing report (`nicely report --tasks`).
pub fn format_tasks_human(report: &TasksReport, verbose: bool) -> String {
    let mut out = String::new();
    let host = &report.host;
    let top = report.config.top;
    let all = report.config.all;

    match (report.window.first_event_ms, report.window.last_event_ms) {
        (Some(start), Some(end)) => {
            let _ = writeln!(
                out,
                "{host} · {} to {} UTC ({:.1} h, {} tasks)",
                format_utc_datetime(start),
                format_utc_datetime(end),
                report.window.hours,
                report.summary.task_count
            );
        }
        _ => {
            let _ = writeln!(
                out,
                "{host} · no events in window (0.0 h, {} tasks)",
                report.summary.task_count
            );
        }
    }

    if verbose {
        let cg_desc = match &report.daemon_cgroups {
            Some(list) if !list.is_empty() => format!("{list:?}"),
            Some(_) => "[] (disabled)".to_string(),
            None => "default docker.service only".to_string(),
        };
        let covers = if report.daemon_cgroups_covers_buildkit {
            "yes"
        } else {
            "no"
        };
        let _ = writeln!(out, "daemon_cgroups: {cg_desc} (covers BuildKit: {covers})");
    }

    // 1. Worth tuning
    let mut worth_rows_src: Vec<&TaskSummary> = report
        .tasks
        .iter()
        .filter(|t| t.is_worth_tuning())
        .collect();
    if !all {
        worth_rows_src.truncate(top);
    }
    if !worth_rows_src.is_empty() {
        let _ = writeln!(out, "\nWorth tuning");
        if verbose {
            let rows: Vec<Vec<String>> = worth_rows_src
                .iter()
                .map(|t| {
                    vec![
                        t.task.clone(),
                        t.runs.to_string(),
                        gate_labels(t),
                        format!("{:.3}", t.score),
                        format!("{:.3}", t.q_mh),
                        format!("{:.3}", t.all_mh),
                        format_worth_tuning_saw(t, true),
                        format_worth_tuning_frees(t),
                        format_worth_tuning_action(t),
                    ]
                })
                .collect();
            write_table(
                &mut out,
                &[
                    "task",
                    "runs",
                    "gates",
                    "score",
                    "q_mh",
                    "all_mh",
                    "what we saw",
                    "frees while queued",
                    "do this",
                ],
                &rows,
                &[false, true, false, true, true, true, false, false, false],
            );
        } else {
            let rows: Vec<Vec<String>> = worth_rows_src
                .iter()
                .map(|t| {
                    vec![
                        t.task.clone(),
                        t.runs.to_string(),
                        format_worth_tuning_saw(t, false),
                        format_worth_tuning_frees(t),
                        format_worth_tuning_action(t),
                    ]
                })
                .collect();
            write_table(
                &mut out,
                &[
                    "task",
                    "runs",
                    "what we saw",
                    "frees while queued",
                    "do this",
                ],
                &rows,
                &[false, true, false, false, false],
            );
        }
    }

    // 2. Slowed by too few CPUs
    let mut throttled_src: Vec<&TaskSummary> =
        report.tasks.iter().filter(|t| t.gates.throttled).collect();
    throttled_src.sort_by(|a, b| {
        b.throttled_hours
            .total_cmp(&a.throttled_hours)
            .then_with(|| {
                b.median_throttle_ratio
                    .unwrap_or(0.0)
                    .total_cmp(&a.median_throttle_ratio.unwrap_or(0.0))
            })
            .then_with(|| a.task.cmp(&b.task))
    });
    if !all {
        throttled_src.truncate(top);
    }
    if !throttled_src.is_empty() {
        let _ = writeln!(out, "\nSlowed by too few CPUs");
        let rows: Vec<Vec<String>> = throttled_src
            .iter()
            .map(|t| {
                let w = t.throttle_width.max(1);
                let core_noun = if w == 1 { "core" } else { "cores" };
                let busy_pct = (t.median_cpu_util.unwrap_or(0.0) * 100.0).round();
                let mult = fmt_throttle_mult(t.median_throttle_ratio.unwrap_or(0.0));
                let saw = format!(
                    "pinned at {w} {core_noun} ({busy_pct:.0}% busy, held back for {mult} its run time)"
                );
                let action = if w == 1 {
                    "wire worker knob, then --cpus 1..2".to_string()
                } else {
                    format!("widen --cpus above {w} and bench")
                };
                if verbose {
                    vec![
                        t.task.clone(),
                        t.runs.to_string(),
                        gate_labels(t),
                        saw,
                        action,
                    ]
                } else {
                    vec![t.task.clone(), t.runs.to_string(), saw, action]
                }
            })
            .collect();
        if verbose {
            write_table(
                &mut out,
                &["task", "runs", "gates", "what we saw", "do this"],
                &rows,
                &[false, true, false, false, false],
            );
        } else {
            write_table(
                &mut out,
                &["task", "runs", "what we saw", "do this"],
                &rows,
                &[false, true, false, false],
            );
        }
    }

    // 3. Cannot judge yet (measure these next)
    let mut hold_src: Vec<&TaskSummary> = report
        .tasks
        .iter()
        .filter(|t| {
            if all {
                t.gates.hold
            } else {
                t.has_material_hold_impact()
            }
        })
        .collect();
    hold_src.sort_by(|a, b| {
        b.booked_queued_gbh_per_week
            .total_cmp(&a.booked_queued_gbh_per_week)
            .then_with(|| b.booked_mb.cmp(&a.booked_mb))
            .then_with(|| a.task.cmp(&b.task))
    });
    if !all {
        hold_src.truncate(top);
    }
    if !hold_src.is_empty() {
        let _ = writeln!(out, "\nCannot judge yet (measure these next)");
        let rows: Vec<Vec<String>> = hold_src
            .iter()
            .map(|t| {
                let booked_q = fmt_weekly_rate(t.booked_queued_gbh_per_week, "GB·h/wk", all);
                let (why, action, details) = match t.hold_reason {
                    Some(HoldReason::StandIn {
                        booked_mb,
                        solo_windows,
                        min_runs,
                    }) => {
                        let rem = min_runs.saturating_sub(solo_windows).max(1);
                        let act = if rem == 1 {
                            "measure 1 build running alone".to_string()
                        } else {
                            format!("measure {rem} builds running alone")
                        };
                        let det = format!(
                            "dsh=1 valid:{}, uncovered:{}, dsh>1:{}, buildkit_cgroups:{}",
                            t.solo_windows,
                            t.solo_windows_uncovered,
                            t.shared_windows,
                            if report.daemon_cgroups_covers_buildkit {
                                "yes"
                            } else {
                                "no"
                            }
                        );
                        (
                            format!(
                                "books {} ({solo_windows} of {min_runs} measurements)",
                                fmt_gb_usize(booked_mb)
                            ),
                            act,
                            det,
                        )
                    }
                    Some(HoldReason::ThinHistory {
                        clean_runs,
                        min_runs,
                    }) => (
                        format!("only {clean_runs} of {min_runs} clean runs"),
                        "wait for more runs, or run nicely bench".to_string(),
                        format!("clean:{clean_runs}/{min_runs}, oom:{}", t.oom_count),
                    ),
                    None => (
                        "insufficient evidence".to_string(),
                        "wait for more runs, or run nicely bench".to_string(),
                        String::new(),
                    ),
                };
                if verbose {
                    vec![
                        t.task.clone(),
                        t.runs.to_string(),
                        booked_q,
                        why,
                        details,
                        action,
                    ]
                } else {
                    vec![t.task.clone(), t.runs.to_string(), booked_q, why, action]
                }
            })
            .collect();
        if verbose {
            write_table(
                &mut out,
                &[
                    "task",
                    "runs",
                    "booked while queued",
                    "why",
                    "details",
                    "do this",
                ],
                &rows,
                &[false, true, false, false, false, false],
            );
        } else {
            write_table(
                &mut out,
                &["task", "runs", "booked while queued", "why", "do this"],
                &rows,
                &[false, true, false, false, false],
            );
        }
    }

    if verbose {
        let caveats: Vec<&TaskSummary> = report
            .tasks
            .iter()
            .filter(|t| t.page_cache_caveat)
            .collect();
        if !caveats.is_empty() {
            let _ = writeln!(
                out,
                "\nPage-cache / history-lag caveats (not ranked as under-mem)"
            );
            for t in caveats {
                let _ = writeln!(
                    out,
                    "  {}: books {}, peak_mb {} (history-sized, no non-reclaimable slice metric yet)",
                    t.task,
                    fmt_gb_usize(t.booked_mb),
                    fmt_gb_u64(t.max_obs_mb.unwrap_or(0))
                );
            }
        }
    }

    // Closing line(s)
    let _ = writeln!(out);
    if report.summary.worth_tuning_count == 0
        && report.summary.throttled_count == 0
        && report.summary.unresolved_oom_count == 0
    {
        let _ = writeln!(
            out,
            "{host}: nothing needs tuning ({} tasks; none past materiality thresholds, no unresolved OOM kills).",
            report.summary.task_count
        );
    } else {
        let x = report.summary.total_booked_queued_gbh_per_week;
        let y = report.summary.unmeasured_booked_queued_gbh_per_week;
        let z = report.summary.still_unmeasured_booked_queued_gbh_per_week;
        if y >= 0.5 {
            let pct = if x > 0.0 {
                (y / x * 100.0).round() as u64
            } else {
                0
            };
            let _ = writeln!(
                out,
                "Total booked while queued: {x:.1} GB·h/wk ({y:.1} GB·h/wk [{pct}%] from unmeasured builds, {z:.1} GB·h/wk still unmeasured). Run --verbose or --json for details."
            );
        } else {
            let _ = writeln!(
                out,
                "Total booked while queued: {x:.1} GB·h/wk. Run --verbose or --json for details."
            );
        }
        if report.summary.small_savings {
            let _ = writeln!(out, "Savings here are small; tuning is optional.");
        }
    }

    out
}

pub fn main(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--") {
        report_usage();
    }
    if let Err((flag, first, second)) = cli::check_duplicate_flags::<cli::ReportOptions>(
        args,
        &[
            "--since",
            "--until",
            "--host",
            "--top",
            "--min-runs",
            "--key",
        ],
    ) {
        eprintln!("nicely report: {flag} given more than once ({first:?} and {second:?})");
        return 64;
    }
    let options = cli::ReportOptions::try_parse_from(args).unwrap_or_else(|_| report_usage());
    if options.help {
        print!("{HELP}");
        return 0;
    }

    let since_opt = match options.since.as_deref() {
        Some(raw) => match parse_iso_utc_ms(raw) {
            Ok(ms) => Some(ms),
            Err(e) => {
                eprintln!("nicely report: --since: {e}");
                return 64;
            }
        },
        None => None,
    };
    let until_opt = match options.until.as_deref() {
        Some(raw) => match parse_iso_utc_ms(raw) {
            Ok(ms) => Some(ms),
            Err(e) => {
                eprintln!("nicely report: --until: {e}");
                return 64;
            }
        },
        None => None,
    };

    let paths = if options.paths.is_empty() {
        match discover_event_files(&crate::state_dir()) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("nicely report: {e}");
                return 1;
            }
        }
    } else {
        options.paths
    };

    let host = options
        .host
        .or_else(crate::short_hostname)
        .unwrap_or_else(|| "host".to_string());

    let output = if options.tasks {
        let top = options.top.unwrap_or(DEFAULT_TOP);
        let min_runs = options.min_runs.unwrap_or(DEFAULT_MIN_RUNS);
        let state = match fold_task_files(
            &paths,
            TaskFoldConfig {
                since_ms: since_opt,
                until_ms: until_opt,
                min_runs,
                key_glob: options.key,
            },
        ) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("nicely report: {e}");
                return 1;
            }
        };
        let skipped = state.skipped_lines();
        if skipped > 0 {
            let noun = if skipped == 1 { "line" } else { "lines" };
            eprintln!("nicely report: warning: skipped {skipped} unreadable {noun}");
        }
        let report = state.build_report(host, top, options.all);
        if options.json {
            format!("{}\n", serde_json::to_string_pretty(&report).unwrap())
        } else {
            format_tasks_human(&report, options.verbose)
        }
    } else {
        let state = match fold_files(
            &paths,
            FoldConfig::window(since_opt.unwrap_or(0), until_opt.unwrap_or(u64::MAX)),
        ) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("nicely report: {e}");
                return 1;
            }
        };
        let skipped = state.skipped_lines();
        if skipped > 0 {
            let noun = if skipped == 1 { "line" } else { "lines" };
            eprintln!("nicely report: warning: skipped {skipped} unreadable {noun}");
        }
        let report = state.build_report(host);
        if options.json {
            format!("{}\n", serde_json::to_string_pretty(&report).unwrap())
        } else if options.csv {
            format_csv(&report)
        } else {
            format_human(&report)
        }
    };

    if let Err(e) = io::stdout().write_all(output.as_bytes())
        && e.kind() != io::ErrorKind::BrokenPipe
    {
        eprintln!("nicely report: {e}");
        return 1;
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csv_escape_preserves_standard_causes_and_neutralizes_special_inputs() {
        assert_eq!(csv_escape_field(""), "");
        assert_eq!(
            csv_escape_field("backstop=0.30;cpu=0.03;cpu_feedback=0.01;mem=0.06;reservation=0.60"),
            "backstop=0.30;cpu=0.03;cpu_feedback=0.01;mem=0.06;reservation=0.60"
        );
        assert_eq!(csv_escape_field("a,b=1.00"), r#""a,b=1.00""#);
        assert_eq!(csv_escape_field(r#"a"b=1.00"#), r#""a""b=1.00""#);
        assert_eq!(csv_escape_field("a\r\nb=1.00"), "ab=1.00");
        assert_eq!(csv_escape_field("=CMD=1.00"), "'=CMD=1.00");
        assert_eq!(csv_escape_field("+1+1=1.00"), "'+1+1=1.00");
        assert_eq!(csv_escape_field("-1+1=1.00"), "'-1+1=1.00");
        assert_eq!(csv_escape_field("@SUM(A1)=1.00"), "'@SUM(A1)=1.00");
        assert_eq!(csv_escape_field("\n=1+1,a\"b=1.00"), r#""'=1+1,a""b=1.00""#);
        assert_eq!(csv_escape_field("=1.00"), "'=1.00");
    }
}
