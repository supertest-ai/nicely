//! Operational event record path helpers (`events-YYYY-MM.jsonl`, UTC).
use std::path::{Path, PathBuf};

/// Convert Unix epoch days (UTC) to civil `(year, month, day)` via Hinnant's algorithm.
pub fn civil_from_days(days: i64) -> (i64, u32, u32) {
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
pub fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m_adj = if month > 2 { month - 3 } else { month + 9 } as u64;
    let doy = (153 * m_adj + 2) / 5 + (day as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

/// How long a system-mode server keeps its event record (ADR 0002 §7): it ties task keys and
/// timings to people, and they can't delete the service user's files themselves.
pub const SYSTEM_RETENTION_DAYS: i64 = 90;

/// Deletes the month files in `dir` whose every record is at least `days` older than `now_ms`.
pub fn prune(dir: &Path, now_ms: u64, days: i64) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let cutoff = (now_ms / 86_400_000) as i64 - days;
    for entry in entries.flatten() {
        let Some((y, m)) = entry.file_name().to_str().and_then(month_of) else {
            continue;
        };
        let (next_y, next_m) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
        if days_from_civil(next_y, next_m, 1) <= cutoff {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Deletes the `inputs-*.jsonl` replay logs servers before 0.11 wrote to `dir`: nothing reads
/// or prunes them any more. shortcut: drop this once no host has run a pre-0.11 server.
pub fn remove_input_logs(dir: &Path) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("inputs-") && name.ends_with(".jsonl") {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// `(year, month)` of a month file's name, `events-YYYY-MM.jsonl`.
fn month_of(name: &str) -> Option<(i64, u32)> {
    let (y, m) = name
        .strip_prefix("events-")?
        .strip_suffix(".jsonl")?
        .split_once('-')?;
    let m: u32 = m.parse().ok()?;
    ((1..=12).contains(&m) && y.len() == 4).then_some((y.parse().ok()?, m))
}

/// The month file for a time (epoch ms, UTC).
pub fn month_path(dir: &Path, t_ms: u64) -> PathBuf {
    let (y, m, _) = civil_from_days((t_ms / 86_400_000) as i64);
    dir.join(format!("events-{y:04}-{m:02}.jsonl"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prune_drops_only_months_wholly_older_than_the_window() {
        let d = tempfile::tempdir().unwrap();
        let names = [
            "events-2025-12.jsonl",
            "events-2026-01.jsonl",
            "events-2026-02.jsonl",
            "events-2026-04.jsonl",
            "events-13-99.jsonl",
            "inputs-2020-01.jsonl",
            "events-2020-01.jsonl.bak",
        ];
        for n in names {
            std::fs::write(d.path().join(n), "").unwrap();
        }
        // 2026-04-30T12:00Z: 90 days back is 2026-01-30, so January is still in the window.
        let now = days_from_civil(2026, 4, 30) as u64 * 86_400_000 + 43_200_000;
        prune(d.path(), now, 90);
        let mut left: Vec<String> = std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(
            left,
            [
                "events-13-99.jsonl",
                "events-2020-01.jsonl.bak",
                "events-2026-01.jsonl",
                "events-2026-02.jsonl",
                "events-2026-04.jsonl",
                "inputs-2020-01.jsonl",
            ]
        );
    }

    #[test]
    fn the_input_logs_older_servers_wrote_are_removed_and_nothing_else() {
        let d = tempfile::tempdir().unwrap();
        for n in [
            "inputs-2026-12-07-14495-1796663134086-1.jsonl",
            "inputs-2026-12-15-87786-1797295542697-93500.jsonl",
            "events-2026-12.jsonl",
            "inputs-notes.txt",
            "my-inputs-2026.jsonl",
        ] {
            std::fs::write(d.path().join(n), "x").unwrap();
        }
        remove_input_logs(d.path());
        let mut left: Vec<String> = std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(
            left,
            [
                "events-2026-12.jsonl",
                "inputs-notes.txt",
                "my-inputs-2026.jsonl"
            ]
        );
        remove_input_logs(&d.path().join("missing"));
    }

    #[test]
    fn days_from_civil_inverts_civil_from_days() {
        for days in [-1, 0, 59, 60, 11_016, 19_782, 20_454] {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days);
        }
    }

    #[test]
    fn one_file_per_utc_month() {
        let d = Path::new("/s");
        assert_eq!(month_path(d, 0), d.join("events-1970-01.jsonl"));
        // 2025-12-31T23:59:59.999Z, then the next millisecond.
        assert_eq!(
            month_path(d, 1_767_225_599_999),
            d.join("events-2025-12.jsonl")
        );
        assert_eq!(
            month_path(d, 1_767_225_600_000),
            d.join("events-2026-01.jsonl")
        );
        // 2024-02-29T12:00Z (a leap day), 2024-03-01T00:00Z.
        assert_eq!(
            month_path(d, 1_709_208_000_000),
            d.join("events-2024-02.jsonl")
        );
        assert_eq!(
            month_path(d, 1_709_251_200_000),
            d.join("events-2024-03.jsonl")
        );
    }
}
