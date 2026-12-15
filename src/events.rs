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

/// The month file for a time (epoch ms, UTC).
pub fn month_path(dir: &Path, t_ms: u64) -> PathBuf {
    let (y, m, _) = civil_from_days((t_ms / 86_400_000) as i64);
    dir.join(format!("events-{y:04}-{m:02}.jsonl"))
}

#[cfg(test)]
mod tests {
    use super::*;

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
