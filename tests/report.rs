//! Integration tests for `nicely report`.
//!
//! Includes a trimmed production fixture (`tests/fixtures/report/events-b01-slice.jsonl`,
//! 2026-12-10T04:30:00Z..06:30:00Z from a 32-CPU Linux build host with task/run names anonymized).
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

    // Human output must match the expected reference figures for the b01-slice fixture.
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
    assert_eq!(doc["skipped_lines"], 0);
    assert!(json_out.stderr.is_empty());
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

    // Window 05:00Z..06:00Z matches the expected filtered figures.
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

    // Invalid and non-ASCII timestamps exit 64 (never panic with exit 101).
    for bad in ["yesterday", "2026-12-0é", "2026-12-08T12:00+0é0"] {
        let bad_ts = run_report(&["--since", bad], tmp.path());
        assert_eq!(
            bad_ts.status.code(),
            Some(64),
            "expected 64 for --since {bad:?}"
        );
        let bad_until = run_report(&["--until", bad], tmp.path());
        assert_eq!(
            bad_until.status.code(),
            Some(64),
            "expected 64 for --until {bad:?}"
        );
    }

    // Non-existent file exits 1.
    let missing = run_report(&["/nonexistent/events.jsonl"], tmp.path());
    assert_eq!(missing.status.code(), Some(1));
}

#[test]
fn tolerates_older_event_record_shapes() {
    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join("events-legacy.jsonl");
    let t0: u64 = 1_700_000_040_000; // aligned to a minute boundary (1700000040000 % 60000 == 0)
    assert_eq!(t0 % 60_000, 0);

    // 1. Legacy v0.4/v0.5 sample missing mem_backstop, pool_target, pool_reason, pool_dwell,
    //    cores_yielding, cores_competing_ema.
    let legacy_sample_v04 = serde_json::json!({
        "t": t0 + 10_000,
        "kind": "sample",
        "cpus_nominal": 8,
        "cpus_pool": 8,
        "cpus_granted": 4,
        "cores_busy": 2.0,
        "cores_ours": 2.0,
        "cores_outside": 0.0,
        "mem_budget_mb": 8000,
        "mem_reserved_mb": 4000,
        "mem_avail_mb": 6000,
        "load1": 1.0,
        "pressure": "normal",
        "running": 1,
        "queued": 1
    });
    // 2. Minimal replay.rs-style legacy task missing ran, backfill, wait_by, arrival_ms, oom,
    //    clean, reclaimed.
    let legacy_task_minimal = serde_json::json!({
        "t": t0 + 30_000,
        "kind": "task",
        "run": "r",
        "task": "a",
        "group": "g1",
        "class": "gate",
        "cpus_min": 1,
        "cpus_max": 4,
        "mem_per_worker_mb": 0,
        "mem_fixed_mb": 4000,
        "width": 4,
        "wait_ms": 0,
        "duration_ms": 20_000,
        "start_ms": t0 + 10_000,
        "est_ms": 20_000,
        "cpu_ms": 40_000,
        "exit": 0,
        "peak_mb": 2000
    });
    // 3. Legacy task with wait_by, wait_ms, and start_ms, but missing arrival_ms and decision fields.
    let legacy_task_wait = serde_json::json!({
        "t": t0 + 50_000,
        "kind": "task",
        "run": "r",
        "task": "b",
        "group": "g1",
        "class": "background",
        "cpus_min": 1,
        "cpus_max": 2,
        "mem_per_worker_mb": 0,
        "mem_fixed_mb": 2000,
        "ran": true,
        "width": 2,
        "wait_ms": 15_000,
        "wait_by": {"mem": 15_000},
        "start_ms": t0 + 35_000,
        "duration_ms": 15_000,
        "est_ms": 15_000,
        "cpu_ms": 15_000,
        "exit": 0,
        "peak_mb": 1000
    });

    fs::write(
        &log_path,
        format!("{legacy_sample_v04}\n{legacy_task_minimal}\n{legacy_task_wait}\n"),
    )
    .unwrap();

    let out = run_report(
        &[log_path.to_str().unwrap(), "--host", "legacy", "--json"],
        tmp.path(),
    );
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stderr.is_empty(),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["skipped_lines"], 0);
    assert_eq!(doc["queued"]["minutes"], 1);
    assert_eq!(doc["any_running"]["minutes"], 1);
    let m0 = &doc["minutes"][0];
    assert_eq!(m0["ntasks"], 2);
    // peak_mb sum = 2000 + 1000 = 3000 over 8000 MB budget = 0.375.
    assert!((m0["mem_inslice"].as_f64().unwrap() - 3000.0 / 8000.0).abs() < 1e-9);
    // Wait cause from legacy_task_wait (missing arrival_ms) must be attributed to "mem".
    assert_eq!(doc["wait_cause_share"][0]["cause"], "mem");
    assert!((doc["wait_cause_share"][0]["share"].as_f64().unwrap() - 1.0).abs() < 1e-9);
}

#[test]
fn skips_malformed_and_torn_lines_with_warning_and_json_count() {
    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join("events-torn.jsonl");

    let valid_fixture = fs::read(fixture_path()).unwrap();
    let mut bytes = Vec::new();
    // 1. Torn JSON line (e.g. after SIGKILL/ENOSPC).
    bytes.extend_from_slice(b"{\"kind\":\"sample\",\"t\":17968770\n");
    // 2. Non-UTF-8 torn bytes.
    bytes.extend_from_slice(b"{\"kind\":\"sample\",\xff\xfe}\n");
    // 3. Known typed kind with wrong field type (must NOT be silently swallowed as NestedTask).
    bytes.extend_from_slice(
        b"{\"kind\":\"sample\",\"t\":1796877000000,\"mem_backstop\":\"not-a-bool\"}\n",
    );
    // 4. Unknown kind (must NOT be silently swallowed as NestedTask).
    bytes.extend_from_slice(b"{\"kind\":\"unknown_future_kind\",\"t\":1796877000000}\n");
    // Followed by the full valid fixture.
    bytes.extend_from_slice(&valid_fixture);
    fs::write(&log_path, bytes).unwrap();

    let json_out = run_report(
        &[log_path.to_str().unwrap(), "--host", "torn", "--json"],
        tmp.path(),
    );
    assert!(
        json_out.status.success(),
        "expected exit 0 despite torn lines, stderr: {}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let stderr = String::from_utf8_lossy(&json_out.stderr);
    assert_eq!(
        stderr.trim(),
        "nicely report: warning: skipped 4 unreadable lines"
    );
    let doc: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(doc["skipped_lines"], 4);
    assert_eq!(doc["window"]["total_minutes"], 120);
    assert_eq!(doc["queued"]["minutes"], 9);
    assert_eq!(doc["any_running"]["minutes"], 29);

    // Human mode also succeeds and warns on stderr.
    let human_out = run_report(&[log_path.to_str().unwrap(), "--host", "torn"], tmp.path());
    assert!(human_out.status.success());
    let human_stderr = String::from_utf8_lossy(&human_out.stderr);
    assert_eq!(
        human_stderr.trim(),
        "nicely report: warning: skipped 4 unreadable lines"
    );
    assert!(
        String::from_utf8_lossy(&human_out.stdout)
            .contains("[torn] minutes with queue>0: 9 (0.1 h)")
    );
}

#[test]
fn handles_pre45_task_without_start_ms_or_ran_and_escapes_crafted_csv_causes() {
    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join("events-hardening.jsonl");
    let t0: u64 = 1_700_000_040_000;
    assert_eq!(t0 % 60_000, 0);

    let sample0 = serde_json::json!({
        "t": t0 + 10_000,
        "kind": "sample",
        "cpus_nominal": 8,
        "cpus_pool": 8,
        "cpus_granted": 4,
        "cores_busy": 2.0,
        "cores_ours": 2.0,
        "cores_outside": 0.0,
        "mem_budget_mb": 8000,
        "mem_reserved_mb": 4000,
        "mem_avail_mb": 6000,
        "load1": 1.0,
        "pressure": "normal",
        "running": 1,
        "queued": 1
    });
    let sample1 = serde_json::json!({
        "t": t0 + 70_000,
        "kind": "sample",
        "cpus_nominal": 8,
        "cpus_pool": 8,
        "cpus_granted": 4,
        "cores_busy": 2.0,
        "cores_ours": 2.0,
        "cores_outside": 0.0,
        "mem_budget_mb": 8000,
        "mem_reserved_mb": 4000,
        "mem_avail_mb": 6000,
        "load1": 1.0,
        "pressure": "normal",
        "running": 1,
        "queued": 1
    });

    // Pre-#45 legacy task: no `ran`, no `start_ms`, no `arrival_ms`, with `t` and `duration_ms > 0`
    // and normal `wait_by` keys (`cpu`, `mem`, `reservation`).
    let pre45_task = serde_json::json!({
        "t": t0 + 50_000,
        "kind": "task",
        "run": "r",
        "task": "pre45",
        "group": "g1",
        "class": "background",
        "cpus_min": 1,
        "cpus_max": 2,
        "mem_per_worker_mb": 0,
        "mem_fixed_mb": 2000,
        "width": 2,
        "wait_ms": 10_000,
        "wait_by": {"cpu": 2_000, "mem": 3_000, "reservation": 5_000},
        "duration_ms": 20_000,
        "est_ms": 20_000,
        "cpu_ms": 20_000,
        "exit": 0,
        "peak_mb": 1600
    });

    // Minute 1 task with crafted `wait_by` key containing `,`, `"`, `\n`, and leading `=`.
    let crafted_task = serde_json::json!({
        "t": t0 + 110_000,
        "kind": "task",
        "run": "r",
        "task": "crafted",
        "group": "g1",
        "class": "background",
        "cpus_min": 1,
        "cpus_max": 2,
        "mem_per_worker_mb": 0,
        "mem_fixed_mb": 1000,
        "ran": true,
        "width": 1,
        "arrival_ms": t0 + 65_000,
        "wait_ms": 5_000,
        "wait_by": {"=CMD,a\"b\nc": 5_000},
        "start_ms": t0 + 70_000,
        "duration_ms": 40_000,
        "est_ms": 40_000,
        "cpu_ms": 10_000,
        "exit": 0,
        "peak_mb": 800
    });

    fs::write(
        &log_path,
        format!("{sample0}\n{sample1}\n{pre45_task}\n{crafted_task}\n"),
    )
    .unwrap();

    // JSON verifies pre-#45 legacy task is counted in running utilisation and wait attribution.
    let json_out = run_report(
        &[log_path.to_str().unwrap(), "--host", "h", "--json"],
        tmp.path(),
    );
    assert!(
        json_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(doc["skipped_lines"], 0);
    assert_eq!(doc["minutes"][0]["ntasks"], 1);
    assert!((doc["minutes"][0]["mem_inslice"].as_f64().unwrap() - 1600.0 / 8000.0).abs() < 1e-9);
    assert!((doc["minutes"][0]["cause"]["reservation"].as_f64().unwrap() - 0.5).abs() < 1e-9);

    // CSV verifies normal causes stay unquoted/parity-identical and crafted key is RFC 4180 escaped
    // on a single physical line with formula prefix neutralized.
    let csv_out = run_report(&[log_path.to_str().unwrap(), "--csv"], tmp.path());
    assert!(csv_out.status.success());
    let csv = String::from_utf8(csv_out.stdout).unwrap();
    let lines: Vec<&str> = csv.lines().collect();
    assert_eq!(
        lines.len(),
        3,
        "crafted newline must not split CSV row: {csv:?}"
    );
    assert!(
        lines[1].ends_with(",cpu=0.20;mem=0.30;reservation=0.50"),
        "normal causes must stay unquoted: {}",
        lines[1]
    );
    assert!(
        lines[2].ends_with(r#","'=CMD,a""bc=1.00""#),
        "crafted cause must be RFC 4180 escaped and formula-neutralized: {}",
        lines[2]
    );
}

fn synth_server_start(t: u64, daemon_cgroups: Option<&[&str]>) -> String {
    let mut obj = serde_json::json!({
        "kind": "server_start",
        "t": t,
        "version": "0.9.6",
        "protocol": 1,
        "pid": 100,
        "sched": "group",
        "charge_rule": "v1_peak",
        "feedback": true,
        "reserve": 1,
        "baseline": 0.0,
        "mem_budget_mb": 18432,
        "cpus_nominal": 32,
        "cpus_pool": 32,
        "pool_reason": "nominal",
        "governed_share_floor": 16,
        "idle_exit_s": 300,
        "shrink_dwell": 5,
        "grow_dwell": 15,
        "band": 2,
        "ema_alpha": 0.095
    });
    if let Some(cgs) = daemon_cgroups {
        obj["daemon_cgroups"] = serde_json::json!(cgs);
    }
    obj.to_string()
}

fn synth_sample(t: u64, queued: usize) -> String {
    serde_json::json!({
        "kind": "sample",
        "t": t,
        "cpus_nominal": 32,
        "cpus_pool": 32,
        "cpus_granted": 16,
        "pool_target": 32,
        "pool_reason": "nominal",
        "pool_dwell": 0,
        "cores_busy": 8.0,
        "cores_ours": 8.0,
        "cores_outside": 0.0,
        "cores_yielding": 0.0,
        "cores_competing_ema": 0.0,
        "mem_budget_mb": 18432,
        "mem_reserved_mb": 8192,
        "mem_avail_mb": 12000,
        "load1": 4.0,
        "psi_cpu_pct": 0.0,
        "pressure": "psi 0.00%",
        "mem_backstop": false,
        "running": 2,
        "queued": queued
    })
    .to_string()
}

#[allow(clippy::too_many_arguments)]
fn synth_task(
    task: &str,
    start_ms: u64,
    dur_ms: u64,
    cpus_min: usize,
    cpus_max: usize,
    width: usize,
    mem_fixed_mb: usize,
    peak_mb: u64,
    cpu_ms: u64,
    peak_mc: Option<u64>,
    throttled_usec: Option<u64>,
    exit: i32,
    oom: bool,
    unmeasured: Option<bool>,
    daemon_anon_peak_mb: Option<u64>,
    daemon_shared: Option<usize>,
) -> String {
    let mut obj = serde_json::json!({
        "kind": "task",
        "t": start_ms + dur_ms,
        "run": "main",
        "task": task,
        "thread": null,
        "group": "g1",
        "class": "gate",
        "cpus_min": cpus_min,
        "cpus_max": cpus_max,
        "mem_per_worker_mb": 0,
        "mem_fixed_mb": mem_fixed_mb,
        "est_ms": 0,
        "est_mem_mb": null,
        "enforce": "cgroup",
        "ran": true,
        "width": width,
        "mem_mb": mem_fixed_mb,
        "backfill": false,
        "backfill_kind": null,
        "head_reserved_ms": null,
        "arrival_ms": start_ms,
        "wait_ms": 0,
        "wait_by": {},
        "start_ms": start_ms,
        "duration_ms": dur_ms,
        "peak_mb": peak_mb,
        "cpu_ms": cpu_ms,
        "peak_mc": peak_mc,
        "exit": exit,
        "oom": oom,
        "clean": true,
        "reclaimed": false
    });
    if let Some(tu) = throttled_usec {
        obj["throttled_usec"] = serde_json::json!(tu);
    }
    if let Some(u) = unmeasured {
        obj["unmeasured"] = serde_json::json!(u);
    }
    if let Some(danon) = daemon_anon_peak_mb {
        obj["daemon_anon_peak_mb"] = serde_json::json!(danon);
    }
    if let Some(dsh) = daemon_shared {
        obj["daemon_shared"] = serde_json::json!(dsh);
    }
    obj.to_string()
}

#[test]
fn report_tasks_full_synthetic_regression() {
    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join("events-tasks.jsonl");

    // 2026-12-08T00:00:00Z = 1796688000000 ms; 2026-12-09T00:00:00Z = +86_400_000 ms.
    let day8: u64 = 1_796_688_000_000;
    let day9: u64 = day8 + 86_400_000;
    let mut lines: Vec<String> = Vec::new();

    lines.push(synth_server_start(
        day8,
        Some(&[
            "system.slice/docker.service",
            "user.slice/user-900.slice/user@900.service/app.slice/+([a-z0-9])",
        ]),
    ));

    // Samples across 12 minutes on day 8 and 12 minutes on day 9, all with queued=1 so
    // per-week queued-overlap savings are material (> 1 GB·h/wk).
    for base in [day8, day9] {
        for i in 1..=72u64 {
            lines.push(synth_sample(base + i * 10_000, 1));
        }
    }

    // 1. over-mem: books 4.0 GB (4096M), uses 1.9 GB (1945M) -> need 2560M.
    for i in 0..4u64 {
        lines.push(synth_task(
            "web:unit",
            day9 + 10_000 + i * 120_000,
            100_000,
            1,
            4,
            2,
            4096,
            1945,
            150_000,
            Some(1800),
            None,
            0,
            false,
            None,
            None,
            None,
        ));
    }

    // 2. over-cpu: granted 5 cores, peaks at 0.9 -> need 2 cores -> bench.
    for i in 0..4u64 {
        lines.push(synth_task(
            "api:lint",
            day9 + 10_000 + i * 120_000,
            100_000,
            1,
            8,
            5,
            1024,
            800,
            70_000,
            Some(900),
            None,
            0,
            false,
            None,
            None,
            None,
        ));
    }

    // 3. unresolved OOM kill: 3 runs, last one OOM -> sorts FIRST in Worth tuning.
    lines.push(synth_task(
        "db:migrate",
        day8 + 10_000,
        60_000,
        1,
        2,
        2,
        2048,
        1900,
        60_000,
        Some(1500),
        None,
        0,
        false,
        None,
        None,
        None,
    ));
    lines.push(synth_task(
        "db:migrate",
        day8 + 100_000,
        60_000,
        1,
        2,
        2,
        2048,
        1950,
        60_000,
        Some(1500),
        None,
        0,
        false,
        None,
        None,
        None,
    ));
    lines.push(synth_task(
        "db:migrate",
        day9 + 10_000,
        30_000,
        1,
        2,
        2,
        2048,
        2048,
        30_000,
        Some(1500),
        None,
        137,
        true,
        None,
        None,
        None,
    ));

    // 4. In-window resolved OOM + booking changed on 2026-12-09 (4096M -> 8192M), still over-mem
    //    at 8192M (peak 1900M -> need 2560M): must show BOTH cautions!
    lines.push(synth_task(
        "worker:compile",
        day8 + 10_000,
        60_000,
        1,
        2,
        2,
        4096,
        4096,
        60_000,
        Some(1500),
        None,
        137,
        true,
        None,
        None,
        None,
    ));
    for i in 0..3u64 {
        lines.push(synth_task(
            "worker:compile",
            day9 + 10_000 + i * 120_000,
            100_000,
            1,
            2,
            2,
            8192,
            1900,
            150_000,
            Some(1600),
            None,
            0,
            false,
            None,
            None,
            None,
        ));
    }

    // 5. Throttled keys: consistent `×` phrasing (3.3× and 0.95×, plus width=2).
    for i in 0..3u64 {
        lines.push(synth_task(
            "ui:bundle",
            day9 + 10_000 + i * 120_000,
            100_000,
            1,
            1,
            1,
            1024,
            800,
            91_000,
            Some(1000),
            Some(330_000_000), // 3.3x
            0,
            false,
            None,
            None,
            None,
        ));
        lines.push(synth_task(
            "ui:check",
            day9 + 10_000 + i * 120_000,
            100_000,
            1,
            1,
            1,
            1024,
            800,
            94_000,
            Some(1000),
            Some(95_000_000), // 0.95x
            0,
            false,
            None,
            None,
            None,
        ));
        lines.push(synth_task(
            "rust:clippy",
            day9 + 10_000 + i * 120_000,
            100_000,
            1,
            2,
            2,
            1024,
            800,
            190_000,
            Some(2000),
            Some(300_000_000), // 1.5x on 2 cores
            0,
            false,
            None,
            None,
            None,
        ));
    }

    // 6. Stand-in with dsh=1 + BuildKit daemon_cgroups: cut allowed (8192M -> 2304M).
    for i in 0..3u64 {
        lines.push(synth_task(
            "docker:solo-build",
            day9 + 10_000 + i * 120_000,
            100_000,
            4,
            4,
            4,
            8192,
            40,
            500,
            Some(100),
            None,
            0,
            false,
            Some(true),
            Some(1800),
            Some(1),
        ));
    }

    // 7. Stand-in with dsh>1: NEVER cut, lands in Cannot judge yet.
    for i in 0..3u64 {
        lines.push(synth_task(
            "docker:shared-build",
            day9 + 10_000 + i * 120_000,
            100_000,
            4,
            4,
            4,
            8192,
            40,
            500,
            Some(100),
            None,
            0,
            false,
            Some(true),
            Some(1200),
            Some(2),
        ));
    }

    // 8. Thin-history key (1 of 3 clean runs) -> Cannot judge yet.
    lines.push(synth_task(
        "etl:probe",
        day9 + 10_000,
        100_000,
        1,
        2,
        2,
        2048,
        500,
        100_000,
        Some(1500),
        None,
        0,
        false,
        None,
        None,
        None,
    ));

    fs::write(&log_path, lines.join("\n") + "\n").unwrap();
    let log_str = log_path.to_str().unwrap();

    // Default human output.
    let human = run_report(&["--tasks", log_str, "--host", "b01"], tmp.path());
    assert!(
        human.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&human.stderr)
    );
    let out = String::from_utf8(human.stdout).unwrap();

    assert!(
        out.starts_with("b01 · 2026-12-08 00:00 to 2026-12-09 00:12 UTC (24.2 h, 10 tasks)\n"),
        "{out}"
    );
    assert!(out.contains("Worth tuning\n"), "{out}");
    assert!(out.contains("Slowed by too few CPUs\n"), "{out}");
    assert!(
        out.contains("Cannot judge yet (measure these next)\n"),
        "{out}"
    );

    // Unresolved OOM sorts first in Worth tuning.
    let db_pos = out.find("db:migrate").unwrap();
    let web_pos = out.find("web:unit").unwrap();
    assert!(
        db_pos < web_pos,
        "unresolved OOM must sort before over-mem:\n{out}"
    );

    // Exact wording checks.
    assert!(out.contains("books 4.0 GB, uses 1.9 GB"), "{out}");
    assert!(out.contains("--mem 4096M -> 2560M"), "{out}");
    assert!(out.contains("granted 5 cores, peaks at 0.9"), "{out}");
    assert!(out.contains("nicely bench --key api:lint"), "{out}");
    assert!(
        out.contains("(killed for memory 1 time in this window)"),
        "{out}"
    );
    assert!(out.contains("(booking changed on 2026-12-09)"), "{out}");
    assert!(out.contains("--mem 8192M -> 2304M"), "{out}"); // docker:solo-build cut

    // Consistent throttle phrasing (never mix × and % for throttle ratio).
    assert!(
        out.contains("pinned at 1 core (91% busy, held back for 3.3× its run time)"),
        "{out}"
    );
    assert!(
        out.contains("pinned at 1 core (94% busy, held back for 0.95× its run time)"),
        "{out}"
    );
    assert!(out.contains("wire worker knob, then --cpus 1..2"), "{out}");
    assert!(
        out.contains("pinned at 2 cores (95% busy, held back for 1.5× its run time)"),
        "{out}"
    );
    assert!(out.contains("widen --cpus above 2 and bench"), "{out}");

    // Hold rows.
    assert!(out.contains("docker:shared-build"), "{out}");
    assert!(out.contains("books 8.0 GB (0 of 3 measurements)"), "{out}");
    assert!(out.contains("measure 3 builds running alone"), "{out}");
    assert!(out.contains("only 1 of 3 clean runs"), "{out}");
    assert!(
        out.contains("wait for more runs, or run nicely bench"),
        "{out}"
    );

    // Closing line with unmeasured parenthetical and NO "Savings here are small".
    assert!(out.contains("Total booked while queued:"), "{out}");
    assert!(out.contains("from unmeasured builds,"), "{out}");
    assert!(
        out.contains("still unmeasured). Run --verbose or --json for details."),
        "{out}"
    );
    assert!(
        !out.contains("Savings here are small; tuning is optional."),
        "{out}"
    );

    // Default output hygiene: no internal metrics/abbreviations.
    for forbidden in [
        "score",
        "q_mh",
        "all_mh",
        "over-mem",
        "over-cpu",
        "under-mem",
        "dsh",
    ] {
        assert!(
            !out.contains(forbidden),
            "default output must not contain {forbidden:?}:\n{out}"
        );
    }

    // --verbose includes score, q_mh, all_mh, gate names, dsh, and daemon_cgroups.
    let verbose = run_report(
        &["--tasks", log_str, "--host", "b01", "--verbose"],
        tmp.path(),
    );
    assert!(verbose.status.success());
    let vout = String::from_utf8(verbose.stdout).unwrap();
    for expected in [
        "daemon_cgroups:",
        "covers BuildKit: yes",
        "score",
        "q_mh",
        "all_mh",
        "over-mem",
        "over-cpu",
        "dsh=1",
    ] {
        assert!(
            vout.contains(expected),
            "verbose missing {expected:?}:\n{vout}"
        );
    }

    // --json carries structured schema 1 data with every field.
    let json_out = run_report(&["--tasks", log_str, "--host", "b01", "--json"], tmp.path());
    assert!(json_out.status.success());
    let doc: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(doc["schema"], 1);
    assert_eq!(doc["host"], "b01");
    assert_eq!(doc["daemon_cgroups_covers_buildkit"], true);
    assert_eq!(doc["summary"]["task_count"], 10);
    assert_eq!(doc["summary"]["unresolved_oom_count"], 1);
    assert_eq!(doc["summary"]["small_savings"], false);
    let tasks = doc["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 10);
    assert_eq!(tasks[0]["task"], "db:migrate");
    let wc = tasks
        .iter()
        .find(|t| t["task"] == "worker:compile")
        .unwrap();
    assert_eq!(wc["oom_count"], 1);
    assert_eq!(wc["unresolved_oom_count"], 0);
    assert_eq!(wc["booking_changed_date"], "2026-12-09");
    assert!(wc["score"].as_f64().unwrap() > 0.0);
    assert!(wc["frees_gbh_per_week"].as_f64().unwrap() > 0.0);

    // --key glob filter narrows analysis to matching keys.
    let filtered = run_report(
        &["--tasks", log_str, "--host", "b01", "--key", "docker:*"],
        tmp.path(),
    );
    assert!(filtered.status.success());
    let fout = String::from_utf8(filtered.stdout).unwrap();
    assert!(fout.contains("(24.2 h, 2 tasks)"), "{fout}");
    assert!(fout.contains("docker:solo-build"), "{fout}");
    assert!(fout.contains("docker:shared-build"), "{fout}");
    assert!(!fout.contains("web:unit"), "{fout}");

    // --top 1 caps Worth tuning to the single highest-priority row (unresolved OOM).
    let top1 = run_report(
        &["--tasks", log_str, "--host", "b01", "--top", "1"],
        tmp.path(),
    );
    assert!(top1.status.success());
    let t1out = String::from_utf8(top1.stdout).unwrap();
    assert!(t1out.contains("db:migrate"), "{t1out}");
    assert!(!t1out.contains("web:unit"), "{t1out}");

    // JSON window timestamps are ISO-8601 UTC.
    assert_eq!(doc["window"]["first_event_utc"], "2026-12-08T00:00Z");
    assert_eq!(doc["window"]["last_event_utc"], "2026-12-09T00:12Z");
}

#[test]
fn report_tasks_nothing_needs_tuning_small_savings_and_cli_validation() {
    let tmp = tempfile::tempdir().unwrap();
    let t0: u64 = 1_796_688_000_000;

    // 1. Healthy log: nothing past materiality thresholds, no unresolved OOM kills.
    let healthy_path = tmp.path().join("healthy.jsonl");
    let mut h_lines = vec![synth_sample(t0 + 10_000, 0), synth_sample(t0 + 600_000, 0)];
    for i in 0..3u64 {
        h_lines.push(synth_task(
            "healthy:test",
            t0 + i * 100_000,
            20_000,
            1,
            2,
            2,
            2048,
            1600,
            30_000,
            Some(1800),
            Some(100_000),
            0,
            false,
            None,
            None,
            None,
        ));
    }
    fs::write(&healthy_path, h_lines.join("\n") + "\n").unwrap();
    let h_out = run_report(
        &["--tasks", healthy_path.to_str().unwrap(), "--host", "h1"],
        tmp.path(),
    );
    assert!(h_out.status.success());
    let hs = String::from_utf8(h_out.stdout).unwrap();
    assert!(
        hs.contains("h1: nothing needs tuning (1 tasks; none past materiality thresholds, no unresolved OOM kills)."),
        "{hs}"
    );
    assert!(!hs.contains("Worth tuning"), "{hs}");
    assert!(!hs.contains("Slowed by too few CPUs"), "{hs}");
    assert!(!hs.contains("Cannot judge yet"), "{hs}");

    // 2. Small savings (< 1.0 GB·h/wk and < 1.0 core·h/wk, no unresolved OOM kills, no unmeasured).
    let small_path = tmp.path().join("small.jsonl");
    let mut s_lines = vec![
        synth_sample(t0, 0),
        synth_sample(t0 + 10_000, 1), // tiny 10s queued overlap over a 7-day span
        synth_sample(t0 + 7 * 86_400_000, 0),
    ];
    for i in 0..3u64 {
        s_lines.push(synth_task(
            "tiny:job",
            t0 + i * 20_000,
            5_000,
            1,
            2,
            2,
            4096,
            1000,
            5_000,
            Some(1500),
            None,
            0,
            false,
            None,
            None,
            None,
        ));
    }
    fs::write(&small_path, s_lines.join("\n") + "\n").unwrap();
    let s_out = run_report(
        &["--tasks", small_path.to_str().unwrap(), "--host", "h2"],
        tmp.path(),
    );
    assert!(s_out.status.success());
    let ss = String::from_utf8(s_out.stdout).unwrap();
    assert!(ss.contains("Worth tuning"), "{ss}");
    assert!(ss.contains("<0.1 GB·h/wk"), "{ss}");
    assert!(
        ss.contains("Savings here are small; tuning is optional."),
        "{ss}"
    );
    assert!(!ss.contains("from unmeasured builds"), "{ss}");

    // 3. CLI validation errors exit 64.
    for bad_args in [
        &["--tasks", "--csv"][..],
        &["--top", "5"][..],
        &["--tasks", "--top", "0"][..],
        &["--tasks", "--min-runs", "0"][..],
        &["--tasks", "--key", "a*", "--key", "b*"][..],
    ] {
        let res = run_report(bad_args, tmp.path());
        assert_eq!(
            res.status.code(),
            Some(64),
            "expected exit 64 for {bad_args:?}, got {:?}",
            res.status.code()
        );
    }
}
