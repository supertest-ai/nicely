//! `nicely report`: offline utilisation report folded over `events-*.jsonl`.
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use clap::Parser;

use crate::cli;
use crate::engine::effect::EventRecord;
use crate::fold::{
    BucketSummary, FoldConfig, FoldReport, FoldState, MemorySource, Quantiles, format_hour_human,
    parse_iso_utc_ms,
};

const HELP: &str = "\
usage: nicely report [PATH...] [--since ISO] [--until ISO] [--host LABEL] [--json|--csv]

Fold one or more events-*.jsonl logs offline into per-minute utilisation buckets,
p10/p50/p90 summary tables (queue>0 and any running), wait-cause share, idle-while-queued
share, and the ten worst hours.

Arguments:
  PATH...         Event log files to fold (defaults to the server's, in
                  $XDG_STATE_HOME/nicely).

Options:
  --since ISO     Include samples at or after this UTC ISO-8601 timestamp (inclusive).
  --until ISO     Include samples before this UTC ISO-8601 timestamp (exclusive).
  --host LABEL    Label printed in the report header (defaults to the local hostname).
  --json          Emit the structured JSON report (schema 1) to stdout.
  --csv           Emit the per-minute CSV series to stdout.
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
        fold_file(&mut state, path)?;
    }
    Ok(state)
}

fn fold_file(state: &mut FoldState, path: &Path) -> Result<(), String> {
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
            state.record_skipped_line();
            continue;
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match serde_json::from_str::<EventRecord>(trimmed) {
            Ok(record) => state.fold_record(&record),
            Err(_) => state.record_skipped_line(),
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
    if let Err((flag, first, second)) =
        cli::check_duplicate_flags::<cli::ReportOptions>(args, &["--since", "--until", "--host"])
    {
        eprintln!("nicely report: {flag} given more than once ({first:?} and {second:?})");
        return 64;
    }
    let options = cli::ReportOptions::try_parse_from(args).unwrap_or_else(|_| report_usage());
    if options.help {
        print!("{HELP}");
        return 0;
    }

    let since_ms = match options.since.as_deref() {
        Some(raw) => match parse_iso_utc_ms(raw) {
            Ok(ms) => ms,
            Err(e) => {
                eprintln!("nicely report: --since: {e}");
                return 64;
            }
        },
        None => 0,
    };
    let until_ms = match options.until.as_deref() {
        Some(raw) => match parse_iso_utc_ms(raw) {
            Ok(ms) => ms,
            Err(e) => {
                eprintln!("nicely report: --until: {e}");
                return 64;
            }
        },
        None => u64::MAX,
    };

    let paths = if options.paths.is_empty() {
        // The running server's events, wherever it keeps them: a shared server's aren't ours.
        let server_state = crate::identity::live(&crate::sock_path()).and_then(|id| id.state);
        match discover_event_files(&server_state.map_or_else(crate::state_dir, PathBuf::from)) {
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

    let state = match fold_files(&paths, FoldConfig::window(since_ms, until_ms)) {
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

    let output = if options.json {
        format!("{}\n", serde_json::to_string_pretty(&report).unwrap())
    } else if options.csv {
        format_csv(&report)
    } else {
        format_human(&report)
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
