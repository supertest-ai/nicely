//! `nicely bench`: sweep widths of one task and fit its CPU knee and memory envelope.
//!
//! Runs the command as a normal governed task at each rigid width (always including width 1, plus
//! one bisect midpoint between the last width that passed the knee threshold and the first that
//! failed), waits for the server's `events-YYYY-MM.jsonl` records, joins `sample` events in each
//! run's `[start, end]` window, and outputs one JSON report on stdout.
use serde::{Serialize, Serializer};

/// Below 60% mean core utilization past the knee, extra cores sit mostly idle (not enough parallel
/// work); above it, cores stay busy without speeding up (contention on locks, RAM, or I/O).
pub(crate) const UTIL_PARALLELISM_THRESHOLD: f64 = 0.6;

/// Above 20% of wall time spent throttled by cgroup `CPUQuota`, the command is spawning more active
/// threads than `{cpus}` (typically sizing itself from host cores).
pub(crate) const OVERTHREADED_THROTTLE_RATIO: f64 = 0.2;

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
    pub duration_ms: u64,
    pub cpu_ms: Option<u64>,
    pub peak_mb: u64,
    pub peak_mc: Option<u64>,
    pub exit: Option<i32>,
    pub cpus_outside_max: f64,
    pub cpus_outside_mean: f64,
    pub mem_pressure: bool,
    pub throttled_usec: Option<u64>,
    pub throttled_ratio: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum InvalidReason {
    OutsideLoad,
    MemPressure,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct WidthReport {
    pub width: usize,
    pub valid: bool,
    pub invalid_reason: Option<InvalidReason>,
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
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct MemReport {
    pub fit: MemFitKind,
    pub fixed_mb: u64,
    pub per_worker_mb: u64,
    pub max_peak_mb: u64,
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
    _inputs: &[(usize, Vec<RunRecord>)],
    _machine_cpus: usize,
    _eff_threshold: f64,
    _target_cpus: Option<usize>,
) -> Analysis {
    todo!("implement analyze")
}

/// Returns the integer midpoint width between the last width that passed the knee threshold and
/// the first that failed, if any unmeasured integer lies strictly between them.
pub(crate) fn bisect_width(_analysis: &Analysis) -> Option<usize> {
    todo!("implement bisect_width")
}

/// Doubling widths `1, 2, 4, ...` up to `machine_cpus`, always including `machine_cpus`.
pub(crate) fn auto_widths(_machine_cpus: usize) -> Vec<usize> {
    todo!("implement auto_widths")
}

/// Parses `--widths` (`"auto"` or comma-separated positive integers), always including width `1`.
pub(crate) fn parse_widths(_spec: &str, _machine_cpus: usize) -> Result<Vec<usize>, String> {
    todo!("implement parse_widths")
}

/// Whether a machine `sample` event indicates memory pressure.
pub(crate) fn sample_has_mem_pressure(_mem_backstop: bool, _pressure: &str) -> bool {
    todo!("implement sample_has_mem_pressure")
}

pub(crate) fn main(_args: &[String], _nproc: usize) -> i32 {
    eprintln!("nicely bench: not implemented");
    1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok_run(duration_ms: u64, cpu_ms: Option<u64>, peak_mb: u64) -> RunRecord {
        RunRecord {
            duration_ms,
            cpu_ms,
            peak_mb,
            peak_mc: None,
            exit: Some(0),
            cpus_outside_max: 0.0,
            cpus_outside_mean: 0.0,
            mem_pressure: false,
            throttled_usec: None,
            throttled_ratio: None,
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
        // Every step noisy: spread (500) > 0.5 * gain (200) -> INSUFFICIENT.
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

        // Clean pass at 2, noisy at 4 (spread 600 > 0.5 * gain 200), clean fail at 8:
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

        // Gap of 1 (2 -> 3) or 1 -> 2 has no integer midpoint.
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
            (1, vec![ok_run(1000, Some(900), 300)]),
            (2, vec![ok_run(520, Some(950), 400)]),
            (4, vec![ok_run(280, Some(1000), 600)]),
            (8, vec![ok_run(270, Some(1100), 1000)]),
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
}
