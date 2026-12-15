//! Human-readable rendering of `nicely report --tasks`.
use std::fmt::Write as _;

use crate::fold::{HoldReason, MemFlagKind, TaskSummary, TasksReport, format_utc_datetime};

fn fmt_gb(mb: f64) -> String {
    format!("{:.1} GB", mb / 1024.0)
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
    for (flag, name) in [
        (t.gates.under_mem, "under-mem"),
        (t.gates.over_mem, "over-mem"),
        (t.gates.over_cpu, "over-cpu"),
        (t.gates.throttled, "throttled"),
        (t.gates.hold, "hold"),
    ] {
        if flag {
            labels.push(name);
        }
    }
    if labels.is_empty() {
        "-".to_string()
    } else {
        labels.join(",")
    }
}

fn format_worth_tuning_saw(t: &TaskSummary, verbose: bool) -> String {
    let mut parts: Vec<String> = Vec::new();
    let unresolved_oom = t.gates.under_mem && t.unresolved_oom_count > 0;
    if unresolved_oom {
        parts.push(format!(
            "books {}, killed for memory {} in this window",
            fmt_gb(t.booked_mb as f64),
            fmt_times(t.oom_count)
        ));
    } else if t.gates.under_mem || t.gates.over_mem {
        parts.push(format!(
            "books {}, uses {}",
            fmt_gb(t.booked_mb as f64),
            fmt_gb(t.max_obs_mb.unwrap_or(0) as f64)
        ));
    }
    if t.gates.over_cpu {
        let noun = if t.median_width == 1 { "core" } else { "cores" };
        parts.push(format!(
            "granted {} {noun}, peaks at {:.1}",
            t.median_width,
            t.p90_peak_cores.unwrap_or(0.0)
        ));
    }
    let mut text = parts.join("; ");
    if t.oom_count > 0 && !unresolved_oom {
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
    let mut parts = Vec::new();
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
    let mem = (t.gates.over_mem || t.gates.under_mem).then(|| {
        match (t.mem_flag_kind, t.suggested_mem_mb) {
            (MemFlagKind::Mem, Some(to)) => format!("--mem {}M -> {to}M", t.booked_mb),
            (MemFlagKind::ContainerMem, Some(to)) => {
                format!("--container-mem {}M -> {to}M", t.booked_mb)
            }
            _ => format!("nicely bench --key {}", t.task),
        }
    });
    let cpu = t
        .gates
        .over_cpu
        .then(|| format!("nicely bench --key {}", t.task));
    match (mem, cpu) {
        (Some(m), Some(c)) if m == c => m,
        (Some(m), Some(c)) => format!("{m}; {c}"),
        (Some(m), None) | (None, Some(m)) => m,
        (None, None) => "-".to_string(),
    }
}

fn write_table(out: &mut String, headers: &[&str], rows: &[Vec<String>], right_align: &[bool]) {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (w, cell) in widths.iter_mut().zip(row) {
            *w = (*w).max(cell.chars().count());
        }
    }
    let write_row = |out: &mut String, cells: &[String]| {
        let mut line = String::from("  ");
        for (i, cell) in cells.iter().enumerate() {
            if i > 0 {
                line.push_str("  ");
            }
            let pad = widths[i].saturating_sub(cell.chars().count());
            if right_align[i] {
                for _ in 0..pad {
                    line.push(' ');
                }
                line.push_str(cell);
            } else {
                line.push_str(cell);
                if i + 1 < headers.len() {
                    for _ in 0..pad {
                        line.push(' ');
                    }
                }
            }
        }
        let _ = writeln!(out, "{}", line.trim_end());
    };
    let hdr: Vec<String> = headers.iter().map(|h| (*h).to_string()).collect();
    write_row(out, &hdr);
    for row in rows {
        write_row(out, row);
    }
}

fn write_worth_tuning_section(out: &mut String, rows_src: &[&TaskSummary], verbose: bool) {
    if rows_src.is_empty() {
        return;
    }
    let _ = writeln!(out, "\nWorth tuning");
    let (headers, align): (&[&str], &[bool]) = if verbose {
        (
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
            &[false, true, false, true, true, true, false, false, false],
        )
    } else {
        (
            &[
                "task",
                "runs",
                "what we saw",
                "frees while queued",
                "do this",
            ],
            &[false, true, false, false, false],
        )
    };
    let rows: Vec<Vec<String>> = rows_src
        .iter()
        .map(|t| {
            let mut r = vec![t.task.clone(), t.runs.to_string()];
            if verbose {
                r.push(gate_labels(t));
                r.push(format!("{:.3}", t.score));
                r.push(format!("{:.3}", t.q_mh));
                r.push(format!("{:.3}", t.all_mh));
            }
            r.push(format_worth_tuning_saw(t, verbose));
            r.push(format_worth_tuning_frees(t));
            r.push(format_worth_tuning_action(t));
            r
        })
        .collect();
    write_table(out, headers, &rows, align);
}

fn write_throttled_section(out: &mut String, rows_src: &[&TaskSummary], verbose: bool) {
    if rows_src.is_empty() {
        return;
    }
    let _ = writeln!(out, "\nSlowed by too few CPUs");
    let (headers, align): (&[&str], &[bool]) = if verbose {
        (
            &["task", "runs", "gates", "what we saw", "do this"],
            &[false, true, false, false, false],
        )
    } else {
        (
            &["task", "runs", "what we saw", "do this"],
            &[false, true, false, false],
        )
    };
    let rows: Vec<Vec<String>> = rows_src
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
            let mut r = vec![t.task.clone(), t.runs.to_string()];
            if verbose {
                r.push(gate_labels(t));
            }
            r.push(saw);
            r.push(action);
            r
        })
        .collect();
    write_table(out, headers, &rows, align);
}

fn write_hold_section(
    out: &mut String,
    report: &TasksReport,
    rows_src: &[&TaskSummary],
    all: bool,
    verbose: bool,
) {
    if rows_src.is_empty() {
        return;
    }
    let _ = writeln!(out, "\nCannot judge yet (measure these next)");
    let (headers, align): (&[&str], &[bool]) = if verbose {
        (
            &[
                "task",
                "runs",
                "booked while queued",
                "why",
                "details",
                "do this",
            ],
            &[false, true, false, false, false, false],
        )
    } else {
        (
            &["task", "runs", "booked while queued", "why", "do this"],
            &[false, true, false, false, false],
        )
    };
    let rows: Vec<Vec<String>> = rows_src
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
                            fmt_gb(booked_mb as f64)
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
            let mut why = why;
            if t.unresolved_oom_count > 0 {
                let _ = write!(
                    why,
                    " (killed for memory {} in this window)",
                    fmt_times(t.oom_count)
                );
            }
            let mut r = vec![t.task.clone(), t.runs.to_string(), booked_q, why];
            if verbose {
                r.push(details);
            }
            r.push(action);
            r
        })
        .collect();
    write_table(out, headers, &rows, align);
}

/// Render the per-key task sizing report (`nicely report --tasks`).
pub fn format_tasks_human(report: &TasksReport, verbose: bool) -> String {
    let mut out = String::new();
    let host = &report.host;
    let top = report.config.top;
    let all = report.config.all;

    let task_noun = if report.summary.task_count == 1 {
        "task"
    } else {
        "tasks"
    };
    match (report.window.first_event_ms, report.window.last_event_ms) {
        (Some(start), Some(end)) => {
            let _ = writeln!(
                out,
                "{host} · {} to {} UTC ({:.1} h, {} {task_noun})",
                format_utc_datetime(start),
                format_utc_datetime(end),
                report.window.hours,
                report.summary.task_count
            );
        }
        _ => {
            let _ = writeln!(
                out,
                "{host} · no events in window (0.0 h, {} {task_noun})",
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
    write_worth_tuning_section(&mut out, &worth_rows_src, verbose);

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
    write_throttled_section(&mut out, &throttled_src, verbose);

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
        (b.unresolved_oom_count > 0)
            .cmp(&(a.unresolved_oom_count > 0))
            .then_with(|| {
                b.booked_queued_gbh_per_week
                    .total_cmp(&a.booked_queued_gbh_per_week)
            })
            .then_with(|| b.booked_mb.cmp(&a.booked_mb))
            .then_with(|| a.task.cmp(&b.task))
    });
    if !all {
        hold_src.truncate(top);
    }
    write_hold_section(&mut out, report, &hold_src, all, verbose);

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
                    fmt_gb(t.booked_mb as f64),
                    fmt_gb(t.max_obs_mb.unwrap_or(0) as f64)
                );
            }
        }
    }

    // Closing line(s)
    let _ = writeln!(out);
    if report.summary.worth_tuning_count == 0
        && report.summary.throttled_count == 0
        && report.summary.unresolved_oom_count == 0
        && hold_src.is_empty()
    {
        let _ = writeln!(
            out,
            "{host}: nothing needs tuning ({} {task_noun}; no large booking mismatches, no unresolved memory kills).",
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
