//! `nicely report`: offline utilisation report, 4-line scheduler scorecard, and per-key task
//! sizing audit folded over `events-*.jsonl`.
mod scorecard;
mod tasks;

use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use clap::Parser;

use crate::cli;
use crate::engine::effect::EventRecord;
use crate::fold::{
    BucketSummary, DEFAULT_MIN_RUNS, DEFAULT_TOP, FoldConfig, FoldReport, FoldState, MemorySource,
    Quantiles, SEVEN_DAYS_MS, TaskFoldConfig, TaskFoldState, format_hour_human, parse_iso_utc_ms,
};

pub use tasks::format_tasks_human;

const HELP: &str = "\
usage: nicely report [PATH...] [--since ISO] [--until ISO] [--host LABEL] [--json|--csv]
       nicely report --tasks [PATH...] [--since ISO] [--until ISO] [--host LABEL]
                     [--top N] [--all] [--min-runs N] [--key GLOB] [--verbose] [--json]

Fold one or more events-*.jsonl logs offline into a 4-line scheduler scorecard
(Packing, Safety, Queue Wait & Starvation, Why Tasks Waited + Capacity takeaway),
per-minute utilisation buckets, p10/p50/p90 summary tables (queue>0 and any running),
wait-cause share, idle-while-queued share, and the ten worst hours.

With --tasks, fold per-key sizing evidence over the last 7 days (relative to the latest
event in the log, unless --since/--until is given) and rank tasks worth tuning, throttled
tasks, and keys that still need more measurements.

Arguments:
  PATH...         Event log files to fold (defaults to the server's, in
                  $XDG_STATE_HOME/nicely, or in system mode /var/lib/nicely).

Options:
  --tasks         Emit the per-key task sizing and tuning report (conflicts with --csv).
  --since ISO     Include records at or after this UTC ISO-8601 timestamp (inclusive).
  --until ISO     Include records before this UTC ISO-8601 timestamp (exclusive).
  --host LABEL    Label printed in the report header (defaults to the local hostname).
  --top N         Maximum rows per section in --tasks mode (default: 10).
  --all           Show all matching rows in --tasks mode (including low-impact holds).
  --min-runs N    Minimum clean runs / solo windows before judging a key (default: 3).
  --key GLOB      Filter --tasks output to task keys matching GLOB (* and ? wildcards).
  --verbose       Include internal scores, gate names, daemon_shared concurrency counts, and daemon_cgroups details.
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

/// Parse `events-YYYY-MM.jsonl` into `(month_start_ms, next_month_start_ms)` (UTC), reusing
/// `events::month_of` and `events::days_from_civil`.
fn month_bounds_ms(name: &str) -> Option<(u64, u64)> {
    let (year, month) = crate::events::month_of(name)?;
    let (ny, nm) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    let start_days = crate::events::days_from_civil(year, month, 1);
    let end_days = crate::events::days_from_civil(ny, nm, 1);
    let start_ms = u64::try_from(start_days).ok()?.checked_mul(86_400_000)?;
    let end_ms = u64::try_from(end_days).ok()?.checked_mul(86_400_000)?;
    Some((start_ms, end_ms))
}

/// Partition discovered event files into `(kept, earlier_pruned)` for `[since_opt, until_opt)`.
/// Keeps non-YYYY-MM files, monthly files intersecting `[since, until)`, and the single latest
/// monthly file ending `<= since` for cross-boundary run/wait spans; older pruned months are
/// returned ascending so callers can reverse-scan for an earlier `server_start` if needed.
fn filter_monthly_files(
    files: Vec<PathBuf>,
    since_opt: Option<u64>,
    until_opt: Option<u64>,
) -> (Vec<PathBuf>, Vec<PathBuf>) {
    if since_opt.is_none() && until_opt.is_none() {
        return (files, Vec::new());
    }
    let mut before_since: Vec<(u64, PathBuf)> = Vec::new();
    let mut kept = Vec::with_capacity(files.len());
    for path in files {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            kept.push(path);
            continue;
        };
        let Some((m_start, m_end)) = month_bounds_ms(name) else {
            kept.push(path);
            continue;
        };
        if let Some(until) = until_opt
            && m_start >= until
        {
            continue;
        }
        if let Some(since) = since_opt
            && m_end <= since
        {
            before_since.push((m_end, path));
            continue;
        }
        kept.push(path);
    }
    before_since.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    if let Some((_, prev_path)) = before_since.pop() {
        kept.push(prev_path);
        kept.sort();
    }
    let earlier_pruned = before_since.into_iter().map(|(_, p)| p).collect();
    (kept, earlier_pruned)
}

/// Reverse-scan earlier pruned monthly files for `server_start` records (e.g. a supervised server
/// started >= 2 months before `--since`), stopping after the first month containing a record at or
/// before `since_ms`.
fn scan_earlier_server_starts(
    earlier_pruned: &[PathBuf],
    since_ms: u64,
    mut on_record: impl FnMut(&EventRecord),
) -> Result<(), String> {
    for path in earlier_pruned.iter().rev() {
        let file = File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let mut reader = BufReader::new(file);
        let mut buf = Vec::new();
        let mut found_before_since = false;
        loop {
            buf.clear();
            let n = reader
                .read_until(b'\n', &mut buf)
                .map_err(|e| format!("{}: {e}", path.display()))?;
            if n == 0 {
                break;
            }
            let Ok(line) = std::str::from_utf8(&buf) else {
                continue;
            };
            if !line.contains("\"server_start\"") {
                continue;
            }
            if let Ok(ref rec @ EventRecord::ServerStart(ref ss)) =
                serde_json::from_str::<EventRecord>(line.trim())
            {
                on_record(rec);
                if ss.t <= since_ms {
                    found_before_since = true;
                }
            }
        }
        if found_before_since {
            break;
        }
    }
    Ok(())
}

/// Find the latest event timestamp across discovered files by scanning newest monthly files first
/// so default `report --tasks` (last 7 days) can prune older monthly files before buffering.
fn latest_event_t_in_files(files: &[PathBuf]) -> Result<Option<u64>, String> {
    let mut monthly: Vec<(u64, &PathBuf)> = Vec::new();
    let mut other: Vec<&PathBuf> = Vec::new();
    for p in files {
        if let Some(name) = p.file_name().and_then(|n| n.to_str())
            && let Some((m_start, _)) = month_bounds_ms(name)
        {
            monthly.push((m_start, p));
        } else {
            other.push(p);
        }
    }
    monthly.sort_by_key(|(s, _)| *s);

    let mut max_t: Option<u64> = None;
    let mut scan = |path: &Path| -> Result<bool, String> {
        let mut found = false;
        read_records(path, |rec| {
            if let Some(r) = rec {
                let t = r.t_ms();
                max_t = Some(max_t.map_or(t, |cur| cur.max(t)));
                found = true;
            }
        })?;
        Ok(found)
    };
    for p in other {
        scan(p)?;
    }
    for (_, p) in monthly.into_iter().rev() {
        if scan(p)? {
            break;
        }
    }
    Ok(max_t)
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

fn warn_skipped_lines(skipped: u64) {
    if skipped > 0 {
        let noun = if skipped == 1 { "line" } else { "lines" };
        eprintln!("nicely report: warning: skipped {skipped} unreadable {noun}");
    }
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

    scorecard::write_scorecard(&mut out, report);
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
    if !report.server_starts.is_empty() {
        let starts = report
            .server_starts
            .iter()
            .map(|(src, n)| format!("{src} {n}"))
            .collect::<Vec<_>>()
            .join(", ");
        let _ = writeln!(out, "[{host}] server starts by args source: {starts}");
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

    let (paths, earlier_pruned, effective_since_for_ss) = if options.paths.is_empty() {
        let all_files = match discover_event_files(&crate::record_dir()) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("nicely report: {e}");
                return 1;
            }
        };
        let (prune_since, prune_until) =
            if options.tasks && since_opt.is_none() && until_opt.is_none() {
                match latest_event_t_in_files(&all_files) {
                    Ok(Some(max_t)) => (
                        Some(max_t.saturating_sub(SEVEN_DAYS_MS)),
                        Some(max_t.saturating_add(1)),
                    ),
                    Ok(None) => (None, None),
                    Err(e) => {
                        eprintln!("nicely report: {e}");
                        return 1;
                    }
                }
            } else {
                (since_opt, until_opt)
            };
        let (kept, earlier) = filter_monthly_files(all_files, prune_since, prune_until);
        (kept, earlier, prune_since)
    } else {
        (options.paths, Vec::new(), since_opt)
    };

    let host = options
        .host
        .or_else(crate::short_hostname)
        .unwrap_or_else(|| "host".to_string());

    let output = if options.tasks {
        let top = options.top.unwrap_or(DEFAULT_TOP);
        let min_runs = options.min_runs.unwrap_or(DEFAULT_MIN_RUNS);
        let mut state = match fold_task_files(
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
        if let Some(since_ms) = effective_since_for_ss
            && !earlier_pruned.is_empty()
            && !state.has_server_start_at_or_before(since_ms)
            && let Err(e) =
                scan_earlier_server_starts(&earlier_pruned, since_ms, |rec| state.fold_record(rec))
        {
            eprintln!("nicely report: {e}");
            return 1;
        }
        warn_skipped_lines(state.skipped_lines());
        let report = state.build_report(host, top, options.all);
        if options.json {
            format!("{}\n", serde_json::to_string_pretty(&report).unwrap())
        } else {
            format_tasks_human(&report, options.verbose)
        }
    } else {
        let mut state = match fold_files(
            &paths,
            FoldConfig::window(since_opt.unwrap_or(0), until_opt.unwrap_or(u64::MAX)),
        ) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("nicely report: {e}");
                return 1;
            }
        };
        if let Some(since_ms) = effective_since_for_ss
            && !earlier_pruned.is_empty()
            && !state.has_server_start_at_or_before(since_ms)
            && let Err(e) =
                scan_earlier_server_starts(&earlier_pruned, since_ms, |rec| state.fold_record(rec))
        {
            eprintln!("nicely report: {e}");
            return 1;
        }
        warn_skipped_lines(state.skipped_lines());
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

    #[test]
    fn monthly_file_filter_prunes_out_of_window_months_and_recovers_earlier_server_start() {
        let files: Vec<PathBuf> = [
            "events-2026-08.jsonl",
            "events-2026-09.jsonl",
            "events-2026-10.jsonl",
            "events-2026-11.jsonl",
            "events-2026-12.jsonl",
        ]
        .into_iter()
        .map(PathBuf::from)
        .collect();
        let since = parse_iso_utc_ms("2026-11-15T00:00:00Z").unwrap();
        let until = parse_iso_utc_ms("2026-11-20T00:00:00Z").unwrap();
        let (kept, earlier) = filter_monthly_files(files, Some(since), Some(until));
        assert_eq!(
            kept,
            vec![
                PathBuf::from("events-2026-10.jsonl"),
                PathBuf::from("events-2026-11.jsonl"),
            ]
        );
        assert_eq!(
            earlier,
            vec![
                PathBuf::from("events-2026-08.jsonl"),
                PathBuf::from("events-2026-09.jsonl"),
            ]
        );

        // Reverse scan recovers a supervised server_start from 2+ months earlier.
        let tmp = tempfile::tempdir().unwrap();
        let f_aug = tmp.path().join("events-2026-08.jsonl");
        let f_sep = tmp.path().join("events-2026-09.jsonl");
        let t_aug = parse_iso_utc_ms("2026-08-05T00:00:00Z").unwrap();
        std::fs::write(
            &f_aug,
            format!(
                "{{\"kind\":\"server_start\",\"t\":{t_aug},\"version\":\"0.11.0\",\"mem_phys_mb\":30720,\"mem_ceiling_mb\":24576}}\n"
            ),
        )
        .unwrap();
        std::fs::write(&f_sep, "").unwrap();
        let mut found = Vec::new();
        scan_earlier_server_starts(&[f_aug, f_sep], since, |rec| found.push(rec.t_ms())).unwrap();
        assert_eq!(found, vec![t_aug]);
    }
}
