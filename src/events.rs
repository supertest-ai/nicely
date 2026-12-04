//! Operational event record path helpers (`events-YYYY-MM.jsonl`, UTC).
use std::path::{Path, PathBuf};

/// The month file for a time (epoch ms, UTC).
pub fn month_path(dir: &Path, t_ms: u64) -> PathBuf {
    // Days to a civil date (Hinnant's algorithm), to avoid a date crate for one file name.
    let z = (t_ms / 86_400_000) as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + (m <= 2) as i64;
    dir.join(format!("events-{y:04}-{m:02}.jsonl"))
}

#[cfg(test)]
mod tests {
    use super::*;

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
