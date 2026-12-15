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
        "[b01-slice] scheduler scorecard (10s samples: 6.0m queued, 21.8m active):",
        "    Packing:   38% busy while waiting (active 22%) · CPU 38% (20% ours + 18% outside) · Safe RAM 8% of 18.0 GiB budget* (*no server_start RAM cap) · booked 88% of 18.0 GiB budget",
        "    Safety:    PASS · 0 OOMs · backstop 0.0m · scarcity 0.0m · min avail 12.1 GiB (queued p10 15.4 GiB) · CPU PSI >=20% 2.7m",
        "    Wait:      63.6 task-min (41% of time) · 203/443 tasks waited · p50 0s / p95 58s / max 3.7m · <=1 GiB p95 21s vs >1 GiB p95 2.3m",
        "    Waited on: hardware RAM 0% (0.0m) · RAM bookings/budget 6% (3.7m) · hardware CPU 0% (0.1m) · scheduler/feedback 94% (59.9m)",
        "    Capacity:  No hardware limit hit in this window.",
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
    let sc = &doc["scorecard"];
    assert_eq!(sc["sample_resolution_s"], 10);
    assert_eq!(sc["packing"]["status"], "normal");
    assert_eq!(sc["packing"]["uncontested"], false);
    assert_eq!(sc["packing"]["queued_samples"], 36);
    assert_eq!(sc["packing"]["cap_source"], "budget_fallback");
    assert_eq!(sc["packing"]["cap_fallback_samples"], 36);
    assert_eq!(sc["packing"]["cap_sample_count"], 36);
    assert_eq!(sc["safety"]["passed"], true);
    assert_eq!(sc["safety"]["ooms"], 0);
    assert_eq!(sc["safety"]["backstop_samples"], 0);
    assert_eq!(sc["safety"]["scarcity_samples"], 0);
    assert_eq!(sc["wait"]["total_tasks"], 443);
    assert_eq!(sc["wait"]["waited_tasks"], 203);
    assert_eq!(sc["capacity"]["verdict"], "no_hardware_limit");
    assert!(doc.get("queued_efficiency").is_none());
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

    // 4. A pre-0.10 server_start without args_source, and a current one with it.
    let legacy_start = serde_json::json!({"t": t0, "kind": "server_start", "sched": "fifo"});
    let current_start = serde_json::json!({
        "t": t0 + 1_000, "kind": "server_start", "sched": "group", "args_source": "config"
    });

    fs::write(
        &log_path,
        format!(
            "{legacy_start}\n{current_start}\n{legacy_sample_v04}\n{legacy_task_minimal}\n{legacy_task_wait}\n"
        ),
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
    // Server starts fold by args_source; one without it counts as unknown.
    assert_eq!(
        doc["server_starts"],
        serde_json::json!({"config": 1, "unknown": 1})
    );
    let human = run_report(&[log_path.to_str().unwrap()], tmp.path());
    assert!(human.status.success());
    let human = String::from_utf8(human.stdout).unwrap();
    assert!(
        human
            .lines()
            .any(|l| l.contains("config 1") && l.contains("unknown 1")),
        "{human}"
    );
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

fn report_ok(args: &[&str], dir: &std::path::Path) -> String {
    let out = run_report(args, dir);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn report_json(args: &[&str], dir: &std::path::Path) -> serde_json::Value {
    serde_json::from_str(&report_ok(args, dir)).unwrap()
}

fn write_log(dir: &std::path::Path, name: &str, lines: &[String]) -> String {
    let path = dir.join(name);
    fs::write(&path, lines.join("\n") + "\n").unwrap();
    path.to_str().unwrap().to_string()
}

fn synth_server_start(
    t: u64,
    cgroups: Option<&[&str]>,
    phys: Option<usize>,
    ceil: Option<usize>,
) -> String {
    let mut obj = serde_json::json!({"kind": "server_start", "t": t, "version": "0.9.6", "mem_budget_mb": 18432, "cpus_nominal": 32});
    if let Some(cgs) = cgroups {
        obj["daemon_cgroups"] = serde_json::json!(cgs);
    }
    if let Some(p) = phys {
        obj["mem_phys_mb"] = p.into();
    }
    if let Some(c) = ceil {
        obj["mem_ceiling_mb"] = c.into();
    }
    obj.to_string()
}

struct SampleJson(serde_json::Value);
impl SampleJson {
    fn new(t: u64, queued: usize) -> Self {
        Self(serde_json::json!({
            "kind": "sample", "t": t, "cpus_nominal": 32, "cpus_pool": 32, "cpus_granted": 16,
            "cores_busy": 8.0, "cores_ours": 8.0, "cores_outside": 0.0,
            "mem_budget_mb": 18432, "mem_reserved_mb": 8192, "mem_avail_mb": 12000,
            "psi_cpu_pct": 0.0, "mem_backstop": false, "running": 2, "queued": queued
        }))
    }
    fn cpu(mut self, busy: f64, ours: f64, outside: f64) -> Self {
        self.0["cores_busy"] = busy.into();
        self.0["cores_ours"] = ours.into();
        self.0["cores_outside"] = outside.into();
        self
    }
    fn mem(mut self, reserved: usize, avail: usize) -> Self {
        self.0["mem_reserved_mb"] = reserved.into();
        self.0["mem_avail_mb"] = avail.into();
        self
    }
    fn psi(mut self, pct: f64) -> Self {
        self.0["psi_cpu_pct"] = pct.into();
        self
    }
    fn backstop(mut self, flag: bool) -> Self {
        self.0["mem_backstop"] = flag.into();
        self
    }
    fn json(self) -> String {
        self.0.to_string()
    }
}

struct TaskJson(serde_json::Value);
impl TaskJson {
    fn new(task: &str, start_ms: u64, dur_ms: u64, mem_mb: usize, peak_mb: u64) -> Self {
        Self(serde_json::json!({
            "kind": "task", "t": start_ms + dur_ms, "run": "main", "task": task, "group": "g1",
            "class": "gate", "cpus_min": 1, "cpus_max": 4, "mem_fixed_mb": mem_mb, "ran": true,
            "width": 2, "mem_mb": mem_mb, "arrival_ms": start_ms, "start_ms": start_ms,
            "duration_ms": dur_ms, "peak_mb": peak_mb, "cpu_ms": dur_ms, "peak_mc": 1500, "exit": 0
        }))
    }
    fn cpus(mut self, min: usize, max: usize, width: usize) -> Self {
        self.0["cpus_min"] = min.into();
        self.0["cpus_max"] = max.into();
        self.0["width"] = width.into();
        self
    }
    fn cpu(mut self, cpu_ms: u64, peak_mc: u64) -> Self {
        self.0["cpu_ms"] = cpu_ms.into();
        self.0["peak_mc"] = peak_mc.into();
        self
    }
    fn throttled(mut self, usec: u64) -> Self {
        self.0["throttled_usec"] = usec.into();
        self
    }
    fn oom(mut self) -> Self {
        self.0["exit"] = 137.into();
        self.0["oom"] = true.into();
        self
    }
    fn unmeasured(mut self, anon: Option<u64>, shared: Option<usize>) -> Self {
        self.0["unmeasured"] = true.into();
        if let Some(a) = anon {
            self.0["daemon_anon_peak_mb"] = a.into();
        }
        if let Some(s) = shared {
            self.0["daemon_shared"] = s.into();
        }
        self
    }
    fn waited(
        mut self,
        class: &str,
        arr: u64,
        est_mem: Option<usize>,
        wait_by: serde_json::Value,
    ) -> Self {
        let start = self.0["start_ms"].as_u64().unwrap();
        self.0["class"] = class.into();
        self.0["est_mem_mb"] = serde_json::json!(est_mem);
        self.0["arrival_ms"] = arr.into();
        self.0["wait_ms"] = start.saturating_sub(arr).into();
        self.0["wait_by"] = wait_by;
        self
    }
    fn json(self) -> String {
        self.0.to_string()
    }
}

#[test]
fn report_tasks_full_synthetic_regression() {
    let tmp = tempfile::tempdir().unwrap();
    let day8: u64 = 1_796_688_000_000;
    let day9: u64 = day8 + 86_400_000;
    let mut lines = vec![synth_server_start(
        day8,
        Some(&[
            "system.slice/docker.service",
            "user.slice/user-900.slice/user@900.service/app.slice/+([a-z0-9])",
        ]),
        None,
        None,
    )];
    for base in [day8, day9] {
        for i in 1..=72u64 {
            lines.push(SampleJson::new(base + i * 10_000, 1).json());
        }
    }
    for i in 0..4u64 {
        let st = day9 + 10_000 + i * 120_000;
        lines.push(
            TaskJson::new("web:unit", st, 100_000, 4096, 1945)
                .cpu(150_000, 1800)
                .json(),
        );
        lines.push(
            TaskJson::new("api:lint", st, 100_000, 1024, 800)
                .cpus(1, 8, 5)
                .cpu(70_000, 900)
                .json(),
        );
    }
    lines.push(
        TaskJson::new("db:migrate", day8 + 10_000, 60_000, 2048, 1900)
            .cpus(1, 2, 2)
            .json(),
    );
    lines.push(
        TaskJson::new("db:migrate", day8 + 100_000, 60_000, 2048, 1950)
            .cpus(1, 2, 2)
            .json(),
    );
    lines.push(
        TaskJson::new("db:migrate", day9 + 10_000, 30_000, 2048, 2048)
            .cpus(1, 2, 2)
            .oom()
            .json(),
    );
    lines.push(
        TaskJson::new("worker:compile", day8 + 10_000, 60_000, 4096, 4096)
            .cpus(1, 2, 2)
            .oom()
            .json(),
    );
    for i in 0..3u64 {
        let st = day9 + 10_000 + i * 120_000;
        lines.push(
            TaskJson::new("worker:compile", st, 100_000, 8192, 1900)
                .cpus(1, 2, 2)
                .cpu(150_000, 1600)
                .json(),
        );
        lines.push(
            TaskJson::new("ui:bundle", st, 100_000, 1024, 800)
                .cpus(1, 1, 1)
                .cpu(91_000, 1000)
                .throttled(330_000_000)
                .json(),
        );
        lines.push(
            TaskJson::new("ui:check", st, 100_000, 1024, 800)
                .cpus(1, 1, 1)
                .cpu(94_000, 1000)
                .throttled(95_000_000)
                .json(),
        );
        lines.push(
            TaskJson::new("rust:clippy", st, 100_000, 1024, 800)
                .cpus(1, 2, 2)
                .cpu(190_000, 2000)
                .throttled(300_000_000)
                .json(),
        );
        lines.push(
            TaskJson::new("docker:solo-build", st, 100_000, 8192, 40)
                .cpus(4, 4, 4)
                .cpu(500, 100)
                .unmeasured(Some(1800), Some(1))
                .json(),
        );
        lines.push(
            TaskJson::new("docker:shared-build", st, 100_000, 8192, 40)
                .cpus(4, 4, 4)
                .cpu(500, 100)
                .unmeasured(Some(1200), Some(2))
                .json(),
        );
    }
    lines.push(
        TaskJson::new("etl:probe", day9 + 10_000, 100_000, 2048, 500)
            .cpus(1, 2, 2)
            .json(),
    );
    let log = write_log(tmp.path(), "events-tasks.jsonl", &lines);

    let out = report_ok(&["--tasks", &log, "--host", "b01"], tmp.path());
    assert!(
        out.starts_with("b01 · 2026-12-08 00:00 to 2026-12-09 00:12 UTC (24.2 h, 10 tasks)\n"),
        "{out}"
    );
    assert!(
        out.find("db:migrate").unwrap() < out.find("web:unit").unwrap(),
        "{out}"
    );
    for expected in [
        "Worth tuning\n",
        "Slowed by too few CPUs\n",
        "Cannot judge yet (measure these next)\n",
        "books 4.0 GB, uses 1.9 GB",
        "--mem 4096M -> 2560M",
        "granted 5 cores, peaks at 0.9",
        "nicely bench --key api:lint",
        "(killed for memory 1 time in this window)",
        "(booking changed on 2026-12-09)",
        "--mem 8192M -> 2304M",
        "pinned at 1 core (91% busy, held back for 3.3× its run time)",
        "pinned at 1 core (94% busy, held back for 0.95× its run time)",
        "wire worker knob, then --cpus 1..2",
        "pinned at 2 cores (95% busy, held back for 3.0× its run time)",
        "widen --cpus above 2 and bench",
        "docker:shared-build",
        "books 8.0 GB (0 of 3 measurements)",
        "measure 3 builds running alone",
        "only 1 of 3 clean runs",
        "wait for more runs, or run nicely bench",
        "Total booked while queued:",
        "from unmeasured builds,",
        "still unmeasured). Run --verbose or --json for details.",
    ] {
        assert!(out.contains(expected), "missing {expected:?}:\n{out}");
    }
    for forbidden in [
        "Savings here are small; tuning is optional.",
        "score",
        "q_mh",
        "all_mh",
        "over-mem",
        "over-cpu",
        "under-mem",
        "dsh",
        "OOM",
        "materiality",
    ] {
        assert!(!out.contains(forbidden), "unexpected {forbidden:?}:\n{out}");
    }

    let vout = report_ok(&["--tasks", &log, "--host", "b01", "--verbose"], tmp.path());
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

    let doc = report_json(&["--tasks", &log, "--host", "b01", "--json"], tmp.path());
    assert_eq!(
        (
            &doc["schema"],
            &doc["host"],
            &doc["daemon_cgroups_covers_buildkit"]
        ),
        (
            &serde_json::json!(1),
            &serde_json::json!("b01"),
            &serde_json::json!(true)
        )
    );
    assert_eq!(
        (
            doc["summary"]["task_count"].as_u64(),
            doc["summary"]["unresolved_oom_count"].as_u64(),
            doc["summary"]["small_savings"].as_bool()
        ),
        (Some(10), Some(1), Some(false))
    );
    assert_eq!(
        (
            doc["window"]["first_event_utc"].as_str(),
            doc["window"]["last_event_utc"].as_str()
        ),
        (Some("2026-12-08T00:00Z"), Some("2026-12-09T00:12Z"))
    );
    let tasks = doc["tasks"].as_array().unwrap();
    assert_eq!(
        (tasks.len(), tasks[0]["task"].as_str()),
        (10, Some("db:migrate"))
    );
    let wc = tasks
        .iter()
        .find(|t| t["task"] == "worker:compile")
        .unwrap();
    assert_eq!(
        (
            wc["oom_count"].as_u64(),
            wc["unresolved_oom_count"].as_u64(),
            wc["booking_changed_date"].as_str()
        ),
        (Some(1), Some(0), Some("2026-12-09"))
    );
    assert!(
        wc["score"].as_f64().unwrap() > 0.0 && wc["frees_gbh_per_week"].as_f64().unwrap() > 0.0
    );

    let fout = report_ok(
        &["--tasks", &log, "--host", "b01", "--key", "docker:*"],
        tmp.path(),
    );
    assert!(
        fout.contains("(24.2 h, 2 tasks)")
            && fout.contains("docker:solo-build")
            && fout.contains("docker:shared-build")
            && !fout.contains("web:unit")
    );
    let t1out = report_ok(
        &["--tasks", &log, "--host", "b01", "--top", "1"],
        tmp.path(),
    );
    assert!(t1out.contains("db:migrate") && !t1out.contains("web:unit"));
}

#[test]
fn report_tasks_nothing_needs_tuning_small_savings_and_cli_validation() {
    let tmp = tempfile::tempdir().unwrap();
    let t0: u64 = 1_796_688_000_000;

    // 1. Healthy log.
    let mut h_lines = vec![
        SampleJson::new(t0 + 10_000, 0).json(),
        SampleJson::new(t0 + 600_000, 0).json(),
    ];
    for i in 0..3u64 {
        h_lines.push(
            TaskJson::new("healthy:test", t0 + i * 100_000, 20_000, 2048, 1600)
                .cpus(1, 2, 2)
                .cpu(30_000, 1800)
                .throttled(100_000)
                .json(),
        );
    }
    let hs = report_ok(
        &[
            "--tasks",
            &write_log(tmp.path(), "healthy.jsonl", &h_lines),
            "--host",
            "h1",
        ],
        tmp.path(),
    );
    assert!(hs.contains("h1: nothing needs tuning (1 task; no large booking mismatches, no unresolved memory kills)."), "{hs}");
    for absent in [
        "OOM",
        "materiality",
        "Worth tuning",
        "Slowed by too few CPUs",
        "Cannot judge yet",
    ] {
        assert!(!hs.contains(absent), "{hs}");
    }

    // 1b. Held-only log must NOT claim "nothing needs tuning".
    let mut ho_lines = vec![
        synth_server_start(t0, None, None, None),
        SampleJson::new(t0 + 10_000, 1).json(),
        SampleJson::new(t0 + 600_000, 1).json(),
    ];
    for i in 0..3u64 {
        ho_lines.push(
            TaskJson::new("docker:unmeasured-only", t0 + i * 60_000, 50_000, 8192, 40)
                .cpus(4, 4, 4)
                .cpu(500, 100)
                .unmeasured(Some(1200), Some(2))
                .json(),
        );
    }
    let hos = report_ok(
        &[
            "--tasks",
            &write_log(tmp.path(), "held-only.jsonl", &ho_lines),
            "--host",
            "h-hold",
        ],
        tmp.path(),
    );
    for expected in [
        "Cannot judge yet (measure these next)",
        "measure 3 builds running alone",
        "0 of 3 measurements",
        "Total booked while queued:",
    ] {
        assert!(hos.contains(expected), "{hos}");
    }
    assert!(!hos.contains("nothing needs tuning"), "{hos}");

    // 2. Small savings.
    let mut s_lines = vec![
        SampleJson::new(t0, 0).json(),
        SampleJson::new(t0 + 10_000, 1).json(),
        SampleJson::new(t0 + 7 * 86_400_000, 0).json(),
    ];
    for i in 0..3u64 {
        s_lines.push(
            TaskJson::new("tiny:job", t0 + i * 20_000, 5_000, 4096, 1000)
                .cpus(1, 2, 2)
                .json(),
        );
    }
    let ss = report_ok(
        &[
            "--tasks",
            &write_log(tmp.path(), "small.jsonl", &s_lines),
            "--host",
            "h2",
        ],
        tmp.path(),
    );
    assert!(
        ss.contains("Worth tuning")
            && ss.contains("<0.1 GB·h/wk")
            && ss.contains("Savings here are small; tuning is optional.")
            && !ss.contains("from unmeasured builds"),
        "{ss}"
    );

    // 3. CLI validation errors exit 64.
    for bad in [
        &["--tasks", "--csv"][..],
        &["--top", "5"][..],
        &["--tasks", "--top", "0"][..],
        &["--tasks", "--min-runs", "0"][..],
        &["--tasks", "--key", "a*", "--key", "b*"][..],
    ] {
        assert_eq!(run_report(bad, tmp.path()).status.code(), Some(64));
    }
}

#[test]
fn scorecard_human_and_json_cover_packing_safety_wait_classification_and_capacity_outcomes() {
    let tmp = tempfile::tempdir().unwrap();
    let t0: u64 = 1_796_900_040_000;
    assert_eq!(t0 % 60_000, 0);

    // Scenario 1: Contested bookings-hold (24 GiB ceiling < 30 GiB physical), multi-class, small vs large, reverse parity.
    let ss_line = synth_server_start(t0 - 10_000, None, Some(30_720), Some(24_576));
    let s_lines: Vec<String> = (0..6u64)
        .map(|i| {
            SampleJson::new(t0 + (i + 1) * 10_000, if i == 0 { 1 } else { 20 })
                .cpu(8.0, 6.0, 2.0)
                .mem(18_432, 16_384)
                .psi(5.0)
                .backstop(i == 5)
                .json()
        })
        .collect();
    let t_lines = vec![
        TaskJson::new("job:test", t0 + 55_000, 15_000, 512, 300)
            .waited(
                "interactive",
                t0 + 50_000,
                Some(512),
                serde_json::json!({"backstop": 5_000}),
            )
            .json(),
        TaskJson::new("job:test", t0 + 40_000, 40_000, 4096, 500)
            .waited("gate", t0, Some(4096), serde_json::json!({"mem": 40_000}))
            .json(),
        TaskJson::new("job:test", t0 + 90_000, 30_000, 8192, 600)
            .waited(
                "background",
                t0,
                Some(8192),
                serde_json::json!({"mem": 90_000}),
            )
            .json(),
    ];
    let mut all1 = vec![ss_line.clone()];
    all1.extend(s_lines.clone());
    all1.extend(t_lines.clone());
    let log1 = write_log(tmp.path(), "events-sc1.jsonl", &all1);
    let out1 = report_ok(&[&log1, "--host", "b01"], tmp.path());
    for expected in [
        "Packing:   42% busy while waiting (active 42%) · CPU 25% (19% ours + 6% outside) · Safe RAM 42% of 24.0 GiB ceiling · booked 100% of 18.0 GiB budget",
        "Safety:    PASS · 0 OOMs · backstop 0.0m · scarcity 0.0m",
        "<=1 GiB p95 5.0s vs >1 GiB p95 1.5m · class p95: interactive 5.0s, gate 40s, background 1.5m",
        "Capacity:  No hardware limit hit — fix bookings or raise budget first (16.0 GiB RAM sat free during memory waits; re-check after tuning).",
    ] {
        assert!(out1.contains(expected), "missing {expected:?}:\n{out1}");
    }
    assert!(out1.lines().take(6).all(|l| !l.contains("peak-sum")));

    let f_ss = write_log(tmp.path(), "sc1-ss.jsonl", &[ss_line]);
    let mut rest = s_lines;
    rest.extend(t_lines);
    let f_rest = write_log(tmp.path(), "sc1-rest.jsonl", &rest);
    assert_eq!(
        report_ok(&[&f_rest, &f_ss, "--host", "b01"], tmp.path()),
        out1
    );

    // Scenario 2: UNSAFE (OOM + scarcity) invalidates Packing and triggers HardwareRamLimit.
    let mut lines2 = vec![synth_server_start(
        t0 - 10_000,
        None,
        Some(30_720),
        Some(24_576),
    )];
    for i in 0..6u64 {
        lines2.push(
            SampleJson::new(t0 + (i + 1) * 10_000, 2)
                .cpu(16.0, 16.0, 0.0)
                .mem(18_432, 2_048)
                .psi(5.0)
                .json(),
        );
    }
    lines2.push(
        TaskJson::new("job:test", t0 + 30_000, 30_000, 8192, 40)
            .unmeasured(None, None)
            .oom()
            .waited("gate", t0, None, serde_json::json!({"mem": 30_000}))
            .json(),
    );
    let s2 = report_ok(
        &[
            &write_log(tmp.path(), "events-unsafe.jsonl", &lines2),
            "--host",
            "u1",
        ],
        tmp.path(),
    );
    for expected in [
        "Packing:   100% busy while waiting [INVALID — UNSAFE]",
        "Safety:    UNSAFE (ooms, scarcity)",
        "Capacity:  Hardware RAM limit hit (cgroup ceiling 24.0 GiB < 30.0 GiB physical)",
    ] {
        assert!(s2.contains(expected), "{s2}");
    }

    // Scenario 3: Hardware CPU limit hit.
    let mut lines3 = vec![synth_server_start(t0 - 10_000, None, Some(30_720), None)];
    for i in 0..60u64 {
        lines3.push(
            SampleJson::new(t0 + (i + 1) * 10_000, 2)
                .cpu(30.0, 30.0, 0.0)
                .mem(4_096, 24_000)
                .psi(25.0)
                .json(),
        );
    }
    lines3.push(
        TaskJson::new("job:test", t0 + 60_000, 60_000, 1024, 400)
            .waited("gate", t0, Some(1024), serde_json::json!({"cpu": 60_000}))
            .json(),
    );
    let log3 = write_log(tmp.path(), "events-cpu.jsonl", &lines3);
    let doc3 = report_json(&[&log3, "--host", "c1", "--json"], tmp.path());
    assert_eq!(
        (
            doc3["scorecard"]["safety"]["passed"].as_bool(),
            doc3["scorecard"]["capacity"]["verdict"].as_str()
        ),
        (Some(true), Some("hardware_cpu_limit"))
    );
    assert!(
        (doc3["scorecard"]["capacity"]["waited_min"]
            .as_f64()
            .unwrap()
            - 1.0)
            .abs()
            < 1e-9
    );
    assert!(
        report_ok(&[&log3, "--host", "c1"], tmp.path())
            .contains("Capacity:  Hardware CPU limit hit")
    );

    // Scenario 4: Uncontested (< 60s queued).
    let mut lines4 = vec![synth_server_start(t0 - 10_000, None, Some(30_720), None)];
    for i in 0..3u64 {
        lines4.push(
            SampleJson::new(t0 + (i + 1) * 10_000, 1)
                .cpu(8.0, 8.0, 0.0)
                .mem(4_096, 24_576)
                .json(),
        );
    }
    let s4 = report_ok(
        &[
            &write_log(tmp.path(), "events-uncontested.jsonl", &lines4),
            "--host",
            "q1",
        ],
        tmp.path(),
    );
    assert!(
        s4.contains("Packing:   uncontested (30s queued < 60s; active 25% busy)")
            && s4.contains("Capacity:  No hardware limit hit in this window."),
        "{s4}"
    );
}
