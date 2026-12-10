//! Integration tests for `nicely report` (Phase 1 offline EventRecord fold).
//!
//! Includes a real trimmed production fixture (`tests/fixtures/report/events-b01-slice.jsonl`,
//! 2026-12-10T04:30:00Z..06:30:00Z from a 32-CPU Linux build host with task/run names anonymized)
//! whose reference figures were computed directly by `python3 -I util.py`.
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/report/events-b01-slice.jsonl")
}

fn run_report(args: &[&str], xdg_state_home: &std::path::Path) -> Output {
    Command::new(NICELY)
        .arg("report")
        .args(args)
        .env("XDG_STATE_HOME", xdg_state_home)
        .env("HOME", xdg_state_home)
        .output()
        .expect("run nicely report")
}

#[test]
fn reproduces_util_py_on_real_b01_fixture() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = fixture_path();
    let fixture_str = fixture.to_str().unwrap();

    // Human output must reproduce every figure computed by `python3 -I util.py b01-slice <fixture>`.
    let human = run_report(&[fixture_str, "--host", "b01-slice"], tmp.path());
    assert!(
        human.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&human.stderr)
    );
    let out = String::from_utf8(human.stdout).unwrap();
    let expected_lines = [
        "[b01-slice] minutes with queue>0: 9 (0.1 h)",
        "    cpu_granted  p10  0.31  median  0.41  p90  0.62",
        "    cpu_ours     p10  0.07  median  0.15  p90  0.28",
        "    cpu_busy     p10  0.24  median  0.28  p90  0.40",
        "    cpu_runmean  p10  0.06  median  0.16  p90  0.30",
        "    mem_booked   p10  0.54  median  0.78  p90  0.93",
        "    mem_inslice  p10  0.42  median  0.82  p90  1.03",
        "    mem_real     p10  0.42  median  0.82  p90  1.03",
        "    nicely mem_avail GiB p10 16.3 median 18.1 p90 19.9",
        "    daemon mem GiB (sampled minutes 0): median - p90 - max -",
        "[b01-slice] minutes with any running: 29 (0.5 h)",
        "    cpu_granted  p10  0.02  median  0.22  p90  0.57",
        "    cpu_ours     p10  0.00  median  0.12  p90  0.26",
        "    cpu_busy     p10  0.01  median  0.19  p90  0.29",
        "    cpu_runmean  p10  0.00  median  0.11  p90  0.29",
        "    mem_booked   p10  0.02  median  0.47  p90  0.84",
        "    mem_inslice  p10  0.03  median  0.54  p90  0.98",
        "    mem_real     p10  0.03  median  0.54  p90  0.98",
        "    nicely mem_avail GiB p10 16.0 median 18.6 p90 21.6",
        "    daemon mem GiB (sampled minutes 0): median - p90 - max -",
        "[b01-slice] queue wait cause share (queued task-minutes): reservation 60%, backstop 30%, mem 6%, cpu 3%",
        "[b01-slice] 3/9 queued minutes (33%) had >25% of CPUs idle (machine-wide cores_busy) AND >25% of real memory idle (peak-sum + daemon mem where sampled)",
        "[b01-slice] ten worst hours (queued task-minutes x min(idle CPU, idle real memory)):",
        "    Thu 12-10 05:00Z waste     20  queued-min  5  mean queued   0.7  cpu_busy 0.04  mem_real 0.08  mem_booked 0.09",
        "    Thu 12-10 04:00Z waste      0  queued-min  4  mean queued   0.6  cpu_busy 0.09  mem_real 0.30  mem_booked 0.24",
        "    Thu 12-10 06:00Z waste      0  queued-min  0  mean queued   0.0  cpu_busy 0.00  mem_real 0.00  mem_booked 0.00",
    ];
    let actual_lines: Vec<&str> = out.lines().collect();
    assert_eq!(actual_lines, expected_lines);

    // JSON output carries structured schema 1 data matching the same figures.
    let json_out = run_report(&[fixture_str, "--host", "b01-slice", "--json"], tmp.path());
    assert!(json_out.status.success());
    let doc: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(doc["schema"], 1);
    assert_eq!(doc["host"], "b01-slice");
    assert_eq!(doc["memory_source"], "peak_sum_fallback");
    assert_eq!(doc["window"]["total_minutes"], 120);
    assert_eq!(doc["window"]["first_minute_utc"], "2026-12-10T04:30Z");
    assert_eq!(doc["window"]["last_minute_utc"], "2026-12-10T06:29Z");
    assert_eq!(doc["queued"]["minutes"], 9);
    assert_eq!(doc["any_running"]["minutes"], 29);
    assert_eq!(doc["idle_while_queued"]["minutes"], 3);
    assert_eq!(doc["idle_while_queued"]["queued_minutes"], 9);
    assert_eq!(doc["worst_hours"].as_array().unwrap().len(), 3);
    assert_eq!(doc["worst_hours"][0]["hour_utc"], "2026-12-10T05:00Z");
    assert_eq!(doc["minutes"].as_array().unwrap().len(), 120);

    // CSV output emits header + 120 minute rows in chronological order.
    let csv_out = run_report(&[fixture_str, "--csv"], tmp.path());
    assert!(csv_out.status.success());
    let csv = String::from_utf8(csv_out.stdout).unwrap();
    let csv_lines: Vec<&str> = csv.lines().collect();
    assert_eq!(
        csv_lines[0],
        "minute_utc,queued,running,ntasks,cpu_granted,cpu_ours,cpu_busy,cpu_runmean,mem_booked,mem_inslice,mem_real,mem_avail_mb,daemon_mem_mb,cause"
    );
    assert_eq!(csv_lines.len(), 121);
    assert!(csv_lines[1].starts_with("2026-12-10T04:30Z,"));
    assert!(csv_lines[120].starts_with("2026-12-10T06:29Z,"));
}

#[test]
fn window_filter_matches_util_py_and_multi_file_is_order_independent() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = fixture_path();
    let fixture_str = fixture.to_str().unwrap();

    // Window 05:00Z..06:00Z verified against `python3 -I util.py --since ... --until ...`.
    let win = run_report(
        &[
            fixture_str,
            "--host",
            "b01-slice",
            "--since",
            "2026-12-10T05:00:00Z",
            "--until",
            "2026-12-10T06:00:00Z",
        ],
        tmp.path(),
    );
    assert!(win.status.success());
    let out = String::from_utf8(win.stdout).unwrap();
    assert!(out.contains("[b01-slice] minutes with queue>0: 5 (0.1 h)"));
    assert!(out.contains("[b01-slice] minutes with any running: 14 (0.2 h)"));
    assert!(out.contains("reservation 75%, backstop 20%, mem 4%, cpu 0%"));
    assert!(out.contains("[b01-slice] 2/5 queued minutes (40%)"));
    assert!(out.contains("Thu 12-10 05:00Z waste     20  queued-min  5"));
    assert!(!out.contains("Thu 12-10 04:00Z"));
    assert!(!out.contains("Thu 12-10 06:00Z"));

    // Split fixture into two files and fold in reverse order: human and CSV outputs must match
    // byte-for-byte, and JSON summaries must agree.
    let raw = fs::read_to_string(&fixture).unwrap();
    let all_lines: Vec<&str> = raw.lines().collect();
    let mid = all_lines.len() / 2;
    let p1 = tmp.path().join("part1.jsonl");
    let p2 = tmp.path().join("part2.jsonl");
    fs::write(&p1, all_lines[..mid].join("\n") + "\n").unwrap();
    fs::write(&p2, all_lines[mid..].join("\n") + "\n").unwrap();

    let single_human = run_report(&[fixture_str, "--host", "h"], tmp.path());
    let rev_human = run_report(
        &[p2.to_str().unwrap(), p1.to_str().unwrap(), "--host", "h"],
        tmp.path(),
    );
    assert!(single_human.status.success() && rev_human.status.success());
    assert_eq!(single_human.stdout, rev_human.stdout);

    let single_csv = run_report(&[fixture_str, "--csv"], tmp.path());
    let rev_csv = run_report(
        &[p2.to_str().unwrap(), p1.to_str().unwrap(), "--csv"],
        tmp.path(),
    );
    assert!(single_csv.status.success() && rev_csv.status.success());
    assert_eq!(single_csv.stdout, rev_csv.stdout);
}

#[test]
fn measured_sample_memory_fields_are_preferred_over_peak_sum() {
    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join("events-measured.jsonl");
    let t0: u64 = 1_796_900_000_000 - (1_796_900_000_000 % 60_000);
    // One minute with measured mem_ours_mb=2048 and daemon_mem_mb=1024, while the running task
    // has peak_mb=8192 (4x higher). The report must use measured 2048 + 1024 = 3072 MB.
    let sample = serde_json::json!({
        "kind": "sample",
        "t": t0 + 10_000,
        "cpus_nominal": 16,
        "cpus_pool": 16,
        "cpus_granted": 8,
        "pool_target": 16,
        "pool_reason": "nominal",
        "pool_dwell": 0,
        "cores_busy": 4.0,
        "cores_ours": 4.0,
        "cores_outside": 0.0,
        "cores_yielding": 0.0,
        "cores_competing_ema": 0.0,
        "mem_budget_mb": 16384,
        "mem_reserved_mb": 8192,
        "mem_avail_mb": 12288,
        "mem_ours_mb": 2048,
        "daemon_mem_mb": 1024,
        "load1": 2.0,
        "psi_cpu_pct": 0.0,
        "pressure": "psi 0.00%",
        "mem_backstop": false,
        "running": 1,
        "queued": 2
    });
    let task = format!(
        concat!(
            r#"{{"kind":"task","t":{t_end},"run":"r","task":"k","thread":null,"group":"1","#,
            r#""class":"background","cpus_min":1,"cpus_max":4,"mem_per_worker_mb":0,"mem_fixed_mb":0,"#,
            r#""est_ms":0,"est_mem_mb":null,"enforce":null,"ran":true,"width":4,"mem_mb":8192,"#,
            r#""backfill":false,"backfill_kind":null,"head_reserved_ms":null,"arrival_ms":{t0},"#,
            r#""wait_ms":5000,"wait_by":{{"mem":5000}},"start_ms":{t_start},"duration_ms":45000,"#,
            r#""peak_mb":8192,"cpu_ms":90000,"peak_mc":2000,"exit":0,"oom":false,"clean":true,"#,
            r#""reclaimed":false,"pool_at_grant":null,"free_at_grant":null,"free_mc_at_grant":null,"#,
            r#""behind":null,"room_cpus":null,"room_mc":null,"mem_room_mb":null,"mem_budget_mb":null,"#,
            r#""mem_floor_cpus":null,"share":null,"cap":null,"cap_reason":null,"hist_peak_mc":null,"#,
            r#""charge_mc":null,"charge_rule":null,"decision":null,"pred_ms":null,"pred_knee":null,"model":null}}"#,
        ),
        t0 = t0,
        t_start = t0 + 5_000,
        t_end = t0 + 50_000,
    );
    fs::write(&log_path, format!("{sample}\n{task}\n")).unwrap();

    let out = run_report(
        &[log_path.to_str().unwrap(), "--host", "m1", "--json"],
        tmp.path(),
    );
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["memory_source"], "measured");
    let ins = doc["queued"]["ratios"]["mem_inslice"]["p50"]
        .as_f64()
        .unwrap();
    let real = doc["queued"]["ratios"]["mem_real"]["p50"].as_f64().unwrap();
    assert!((ins - 2048.0 / 16384.0).abs() < 1e-9);
    assert!((real - 3072.0 / 16384.0).abs() < 1e-9);
    assert_eq!(doc["queued"]["daemon_mem_gib"]["sampled_minutes"], 1);
    assert!((doc["queued"]["daemon_mem_gib"]["max"].as_f64().unwrap() - 1.0).abs() < 1e-9);
}

#[test]
fn discovers_default_state_dir_and_validates_cli_flags() {
    let tmp = tempfile::tempdir().unwrap();
    let state_nicely = tmp.path().join("nicely");
    fs::create_dir_all(&state_nicely).unwrap();
    fs::copy(fixture_path(), state_nicely.join("events-2026-12.jsonl")).unwrap();

    // No explicit paths: discovers events-*.jsonl under $XDG_STATE_HOME/nicely/.
    let auto = run_report(&["--host", "auto", "--json"], tmp.path());
    assert!(
        auto.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&auto.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&auto.stdout).unwrap();
    assert_eq!(doc["queued"]["minutes"], 9);

    // --help exits 0.
    let help = run_report(&["--help"], tmp.path());
    assert_eq!(help.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&help.stdout).contains("nicely report"));

    // Mutually exclusive --json --csv exits 64.
    let both = run_report(&["--json", "--csv"], tmp.path());
    assert_eq!(both.status.code(), Some(64));

    // Duplicate --since exits 64.
    let dup = run_report(
        &[
            "--since",
            "2026-12-10T04:00:00Z",
            "--since",
            "2026-12-10T05:00:00Z",
        ],
        tmp.path(),
    );
    assert_eq!(dup.status.code(), Some(64));

    // Invalid timestamp exits 64.
    let bad_ts = run_report(&["--since", "yesterday"], tmp.path());
    assert_eq!(bad_ts.status.code(), Some(64));

    // Non-existent file exits 1.
    let missing = run_report(&["/nonexistent/events.jsonl"], tmp.path());
    assert_eq!(missing.status.code(), Some(1));
}
