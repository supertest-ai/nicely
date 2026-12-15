//! End-to-end tests of `nicely bench` against a real `nicely serve`.
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use clap::CommandFactory;

#[path = "../src/bench_cli.rs"]
mod bench_cli;

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";

struct Env {
    dir: PathBuf,
    server: Child,
    machine: &'static str,
}

impl Env {
    fn new(tag: &str) -> Env {
        Self::with_machine(tag, MACHINE)
    }

    fn with_machine(tag: &str, machine: &'static str) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("nb-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let server = Command::new(NICELY)
            .args(["serve", "--no-feedback"])
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .env("NICELY_TEST_MACHINE", machine)
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let e = Env {
            dir,
            server,
            machine,
        };
        let t = Instant::now();
        while !e.dir.join("s").exists() {
            assert!(
                t.elapsed() < Duration::from_secs(15),
                "server never started"
            );
            sleep(Duration::from_millis(20));
        }
        e
    }

    fn bench(&self, args: &[&str]) -> Command {
        let mut c = Command::new(NICELY);
        c.arg("bench")
            .args(args)
            .env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("XDG_STATE_HOME", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env("NICELY_TEST_MACHINE", self.machine)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_CLASS")
            .env_remove("NICELY_GROUP")
            .env_remove("MOON_TARGET")
            .current_dir(&self.dir);
        c
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn bench_runs_both_widths_waits_for_events_and_outputs_json_verdict() {
    let e = Env::new("ok");
    let out = e
        .bench(&[
            "--widths",
            "1,2",
            "--repeat",
            "1",
            "--key",
            "k",
            "--",
            "sh",
            "-c",
            "sleep 0.2",
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "bench failed:\nstdout={stdout}\nstderr={stderr}"
    );

    let v: serde_json::Value =
        serde_json::from_str(&stdout).unwrap_or_else(|err| panic!("bad json ({err}): {stdout}"));
    assert_eq!(v["schema"], 1);
    assert_eq!(v["key"], "k");
    assert!(
        v["label"]
            .as_str()
            .is_some_and(|l| l.starts_with("bench-k-")),
        "unexpected label: {}",
        v["label"]
    );
    assert_eq!(v["cmd"], serde_json::json!(["sh", "-c", "sleep 0.2"]));
    assert_eq!(v["host"]["cpus"], 8);
    assert_eq!(v["host"]["mem_mb"], 16000);
    assert!(!v["host"]["version"].as_str().unwrap_or("").is_empty());

    let widths = v["widths"].as_array().expect("widths array");
    assert_eq!(widths.len(), 2, "expected 2 widths: {v}");
    assert_eq!(widths[0]["width"], 1);
    assert_eq!(widths[1]["width"], 2);
    for w in widths {
        let runs = w["runs"].as_array().expect("runs array");
        assert_eq!(runs.len(), 1, "bench missed event for width {w}");
        assert_eq!(runs[0]["exit"], 0);
        assert!(runs[0]["duration_ms"].as_u64().unwrap_or(0) > 0);
        assert!(runs[0].get("throttled_usec").is_some());
        assert!(runs[0].get("throttled_ratio").is_some());
        // Validity depends on this host's real load while the test ran, so check the rule itself.
        let quiet = runs.iter().all(|r| {
            r["samples"].as_u64().unwrap_or(0) > 0
                && r["mem_pressure"] == false
                && r["cpus_outside_max"].as_f64().unwrap_or(f64::MAX) <= 1.0
        });
        assert_eq!(w["valid"], quiet, "{w}");
        assert_eq!(w["noisy"], false);
        assert!(w.get("warning").is_some());
        assert!(w.get("throttled_ratio").is_some());
    }

    let verdict = v["knee"]["verdict"].as_str().expect("verdict string");
    let all_valid = widths.iter().all(|w| w["valid"] == true);
    assert!(
        matches!(verdict, "FOUND" | "CENSORED" | "SERIAL")
            || (!all_valid && verdict == "INSUFFICIENT"),
        "expected a verdict from two valid widths, got {verdict}: {v}"
    );
    assert_eq!(v["knee"]["eff_threshold"], 0.5);
    assert!(v["knee"].get("censored_at").is_some());
    assert!(v["knee"]["remeasure"].is_boolean());
    // `sleep 0.2` ends before the 200 ms memory sampler can be trusted, so its peaks aren't
    // evidence and nothing is proposed for memory (unless load stretched every run past 400 ms).
    let all_short = widths
        .iter()
        .flat_map(|w| w["runs"].as_array().unwrap())
        .all(|r| r["duration_ms"].as_u64().unwrap_or(0) < 400);
    if all_short {
        assert_eq!(v["mem"]["fit"], "unmeasured", "{v}");
        assert!(v["proposed"]["mem"].is_null(), "{v}");
    } else {
        assert!(v["mem"]["fit"].is_string(), "{v}");
    }
    assert!(v["notes"].is_array());
}

#[test]
fn bench_exits_nonzero_and_still_prints_json_when_a_run_fails() {
    let e = Env::new("fail");
    let out = e
        .bench(&[
            "--widths", "1", "--repeat", "1", "--key", "failing", "--", "sh", "-c", "exit 7",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "expected non-zero exit on failed run:\nstdout={stdout}\nstderr={stderr}"
    );
    let v: serde_json::Value =
        serde_json::from_str(&stdout).unwrap_or_else(|err| panic!("bad json ({err}): {stdout}"));
    assert_eq!(v["schema"], 1);
    assert_eq!(v["widths"][0]["valid"], false);
    assert_eq!(v["widths"][0]["invalid_reason"], "failed");
    assert_eq!(v["widths"][0]["runs"][0]["exit"], 7);
    assert_eq!(v["knee"]["verdict"], "INSUFFICIENT");
}

/// A stand-in for the `nicely` wrapper that `nicely bench` runs (`NICELY_TEST_BENCH_EXE`). It
/// records one run of the `--cpus` width it is given, taking 4 s at width 1 and 1.5 s wider, and a
/// quiet sample after it, as a server would. Real runs take what the machine's load makes them.
#[cfg(debug_assertions)]
const FAKE_WRAPPER: &str = r#"
import json, os, sys, time
args = sys.argv[1:]
width = int(args[args.index("--cpus") + 1])
key = args[args.index("--key") + 1]
duration = 4000 if width == 1 else 1500
start = int(time.time() * 1000)
end = start + duration
task = {"t": end, "kind": "task", "run": os.environ["NICELY_LABEL"], "task": key,
        "cpus_min": width, "cpus_max": width, "width": width, "start_ms": start,
        "duration_ms": duration, "wait_ms": 0, "ran": True, "exit": 0,
        "cpu_ms": duration * width, "peak_mb": 100}
sample = {"t": end + 1, "kind": "sample", "cores_outside": 0.0, "pressure": "normal",
          "mem_backstop": False}
d = os.path.join(os.environ["XDG_STATE_HOME"], "nicely")
os.makedirs(d, exist_ok=True)
with open(os.path.join(d, time.strftime("events-%Y-%m.jsonl", time.gmtime(start / 1000))), "a") as f:
    f.write(json.dumps(task) + "\n" + json.dumps(sample) + "\n")
"#;

// NICELY_TEST_BENCH_EXE is read only by debug builds.
#[cfg(debug_assertions)]
#[test]
fn bench_adds_width_one_and_bisects_midpoint_between_passing_and_failing_widths() {
    let dir = PathBuf::from("/tmp").join(format!("nb-bisect-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let source = dir.join("fake-wrapper.py");
    fs::write(&source, format!("#!/usr/bin/env python3\n{FAKE_WRAPPER}")).unwrap();
    // Installed by another process: an exec of a file this process wrote could find a write
    // descriptor that another test's forked child inherited still open (ETXTBSY, Linux).
    let fake = dir.join("fake-wrapper");
    assert!(
        Command::new("install")
            .args(["-m", "755"])
            .arg(&source)
            .arg(&fake)
            .status()
            .unwrap()
            .success()
    );
    let out = Command::new(NICELY)
        .args([
            "bench", "--widths", "2,4", "--repeat", "1", "--key", "bisect-k", "--", "true",
        ])
        .env("NICELY_TEST_BENCH_EXE", &fake)
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env_remove("NICELY_LABEL")
        .current_dir(&dir)
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&dir);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "bench bisect failed:\nstdout={stdout}\nstderr={stderr}"
    );
    let v: serde_json::Value =
        serde_json::from_str(&stdout).unwrap_or_else(|err| panic!("bad json ({err}): {stdout}"));
    let measured: Vec<(u64, usize)> = v["widths"]
        .as_array()
        .expect("widths array")
        .iter()
        .map(|w| {
            (
                w["width"].as_u64().unwrap(),
                w["runs"].as_array().unwrap().len(),
            )
        })
        .collect();
    // Width 2 scales from width 1 and width 4 doesn't, so bench measures the width between them.
    assert_eq!(
        measured,
        vec![(1, 1), (2, 1), (3, 1), (4, 1)],
        "expected width 1 added and midpoint 3 bisected: {v}"
    );
    assert_eq!(v["knee"]["verdict"], "FOUND", "{v}");
    assert_eq!(v["knee"]["width"], 2, "{v}");
    assert_eq!(v["proposed"]["cpus"], "1..2", "{v}");
}

fn find_task_events(state_dir: &Path, label: &str, key: &str) -> Vec<serde_json::Value> {
    let nicely_dir = state_dir.join("nicely");
    let mut out = Vec::new();
    for entry in fs::read_dir(&nicely_dir).unwrap().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with("events-") || !name.ends_with(".jsonl") {
            continue;
        }
        let text = fs::read_to_string(entry.path()).unwrap();
        for line in text.lines() {
            let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
                continue;
            };
            if v["kind"] == "task"
                && v["run"] == label
                && v["task"] == key
                && v.get("parent").is_none_or(serde_json::Value::is_null)
            {
                out.push(v);
            }
        }
    }
    out
}

#[test]
fn bench_help_exits_zero_and_documents_every_parser_flag() {
    let mut outputs = Vec::new();
    for flag in ["--help", "-h"] {
        let out = Command::new(NICELY)
            .args(["bench", flag])
            .env_remove("NICELY")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(
            out.status.success(),
            "bench {flag} should exit 0:\nstdout={stdout}\nstderr={stderr}"
        );
        assert!(stderr.is_empty(), "bench {flag} wrote stderr: {stderr}");
        assert!(!stdout.trim().is_empty(), "bench {flag} wrote empty stdout");
        outputs.push(stdout);
    }
    assert_eq!(
        outputs[0], outputs[1],
        "--help and -h should print identical help"
    );

    let help = &outputs[0];
    let cmd = bench_cli::BenchOptions::command();
    let mut flag_count = 0usize;
    for arg in cmd.get_arguments() {
        if let Some(long) = arg.get_long() {
            flag_count += 1;
            let token = format!("--{long}");
            assert!(
                help.contains(&token),
                "bench --help is missing parser flag {token}:\n{help}"
            );
        }
        if let Some(short) = arg.get_short() {
            flag_count += 1;
            let token = format!("-{short}");
            assert!(
                help.contains(&token),
                "bench --help is missing parser short flag {token}:\n{help}"
            );
        }
    }
    assert!(flag_count > 0, "parser reported no flags");

    for expected in [
        "grant wait",
        "{cpus}",
        "NICELY_CPUS",
        "duration_ms",
        "median_ms",
        "wait_ms",
        "proposed",
        "knee",
    ] {
        assert!(
            help.contains(expected),
            "bench --help is missing {expected:?}:\n{help}"
        );
    }

    let bad = Command::new(NICELY)
        .args(["bench", "--bogus"])
        .env_remove("NICELY")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(64));
    assert!(bad.stdout.is_empty());
    assert!(String::from_utf8_lossy(&bad.stderr).starts_with("usage: nicely bench"));
}

#[test]
fn bench_class_reaches_task_events_and_rejects_invalid_class() {
    let e = Env::new("class");

    let gate = e
        .bench(&[
            "--widths",
            "1",
            "--repeat",
            "1",
            "--key",
            "cls-gate",
            "--class",
            "gate",
            "--",
            "sh",
            "-c",
            "echo {cpus} >/dev/null",
        ])
        .output()
        .unwrap();
    let gate_stdout = String::from_utf8_lossy(&gate.stdout);
    let gate_stderr = String::from_utf8_lossy(&gate.stderr);
    assert!(
        gate.status.success(),
        "bench --class gate failed:\nstdout={gate_stdout}\nstderr={gate_stderr}"
    );
    let v: serde_json::Value = serde_json::from_str(&gate_stdout).unwrap();
    let label = v["label"].as_str().unwrap();
    let events = find_task_events(&e.dir, label, "cls-gate");
    assert_eq!(events.len(), 1, "expected 1 task event, got {events:?}");
    assert_eq!(events[0]["class"], "gate", "event={:?}", events[0]);
    assert!(
        !gate_stderr.contains("command has no {cpus}"),
        "unexpected no-{{cpus}} warning:\n{gate_stderr}"
    );
    assert!(
        gate_stderr.contains("wall (queued ") && gate_stderr.contains(", ran "),
        "expected per-run wall/queued/ran progress line:\n{gate_stderr}"
    );
    assert!(
        gate_stderr.contains("summary"),
        "expected per-width timing summary:\n{gate_stderr}"
    );

    // Omitting --class leaves the default unchanged ("background"), and omitting {cpus} warns once.
    let def = e
        .bench(&[
            "--widths",
            "1,2",
            "--repeat",
            "1",
            "--key",
            "cls-default",
            "--",
            "sh",
            "-c",
            "true",
        ])
        .output()
        .unwrap();
    let def_stdout = String::from_utf8_lossy(&def.stdout);
    let def_stderr = String::from_utf8_lossy(&def.stderr);
    assert!(
        def.status.success(),
        "bench default class failed:\nstdout={def_stdout}\nstderr={def_stderr}"
    );
    let dv: serde_json::Value = serde_json::from_str(&def_stdout).unwrap();
    let dlabel = dv["label"].as_str().unwrap();
    let devents = find_task_events(&e.dir, dlabel, "cls-default");
    assert_eq!(devents.len(), 2, "expected 2 task events, got {devents:?}");
    for ev in &devents {
        assert_eq!(ev["class"], "background", "event={ev:?}");
    }
    let warn_count = def_stderr.matches("command has no {cpus}").count();
    assert_eq!(
        warn_count, 1,
        "expected exactly one no-{{cpus}} warning:\n{def_stderr}"
    );

    // Invalid --class is rejected before running anything.
    let bad = e
        .bench(&[
            "--widths",
            "1",
            "--repeat",
            "1",
            "--key",
            "cls-bad",
            "--class",
            "bogus",
            "--",
            "sh",
            "-c",
            "echo {cpus}",
        ])
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(64));
    assert!(bad.stdout.is_empty());
}

#[test]
fn bench_repeated_flags_exit_64_and_name_both_values() {
    let cases: &[(&str, &str, &str, &[&str])] = &[
        ("--key", "alpha", "beta", &[]),
        ("--mem", "500M", "1G", &["--key", "k"]),
        ("--mem-per-worker", "200M", "400M", &["--key", "k"]),
        ("--class", "gate", "interactive", &["--key", "k"]),
    ];
    for &(flag, first, second, extra) in cases {
        let out = Command::new(NICELY)
            .arg("bench")
            .args(extra)
            .args([flag, first, flag, second, "--", "echo", "{cpus}"])
            .env("NICELY", "0")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("XDG_STATE_HOME", "/nonexistent")
            .env("NICELY_SOCK", "/nonexistent/nicely.sock")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(64), "bench {flag}: {out:?}");
        assert!(out.stdout.is_empty(), "bench {flag}: command must not run");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(flag) && stderr.contains(first) && stderr.contains(second),
            "bench {flag}: stderr must name flag and both values, got: {stderr:?}"
        );

        let eq = format!("{flag}={first}");
        let out_eq = Command::new(NICELY)
            .arg("bench")
            .args(extra)
            .args([&eq, flag, second, "--", "echo", "{cpus}"])
            .env("NICELY", "0")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("XDG_STATE_HOME", "/nonexistent")
            .env("NICELY_SOCK", "/nonexistent/nicely.sock")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .output()
            .unwrap();
        assert_eq!(out_eq.status.code(), Some(64), "bench {eq}: {out_eq:?}");
        assert!(out_eq.stdout.is_empty());
        let stderr_eq = String::from_utf8_lossy(&out_eq.stderr);
        assert!(
            stderr_eq.contains(flag) && stderr_eq.contains(first) && stderr_eq.contains(second),
            "bench {eq}: stderr must name flag and both values, got: {stderr_eq:?}"
        );
    }
}

#[test]
fn bench_exits_nonzero_with_rerun_advice_when_ranged_task_has_one_memory_valid_width() {
    // Use a 2-core test machine and request widths 1,4: width 1 succeeds and is granted 1 CPU,
    // while width 4 exits 0 but gets a short grant (2 < 4 CPUs), leaving only one memory-valid
    // width. Every child exits 0, so the non-zero exit comes strictly from the unfittable memory.
    let e = Env::with_machine("ranged-unfit", "cpus=2,mem_avail=16000");
    let out = e
        .bench(&[
            "--widths",
            "1,4",
            "--repeat",
            "1",
            "--key",
            "ranged-short",
            "--",
            "sh",
            "-c",
            "sleep 0.5 # {cpus}",
        ])
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(1),
        "expected exit 1 for unfittable ranged task:\nstdout={stdout}\nstderr={stderr}"
    );
    let v: serde_json::Value =
        serde_json::from_str(&stdout).unwrap_or_else(|err| panic!("bad json ({err}): {stdout}"));
    assert_eq!(v["widths"][0]["mem_valid"], true, "{v}");
    assert_eq!(v["widths"][1]["mem_valid"], false, "{v}");
    assert_eq!(v["widths"][1]["mem_invalid_reason"], "short_grant", "{v}");
    assert_eq!(v["mem"]["fit"], "failed", "{v}");
    assert!(v["proposed"]["mem"].is_null(), "{v}");
    assert!(v["proposed"]["mem_per_worker"].is_null(), "{v}");
    let advice = v["mem"]["advice"]
        .as_str()
        .unwrap_or_else(|| panic!("expected mem.advice in JSON: {v}"));
    let (header, details) = advice
        .split_once(": ")
        .unwrap_or_else(|| panic!("expected '<action>: <reasons>' advice: {advice}"));
    let rerun_widths: Vec<usize> = header
        .strip_prefix("rerun widths ")
        .or_else(|| header.strip_prefix("rerun width "))
        .unwrap_or_else(|| panic!("expected rerun width list in header: {header:?}"))
        .split_whitespace()
        .next()
        .unwrap()
        .split(',')
        .map(|w| w.parse::<usize>().unwrap())
        .collect();
    let repeat: usize = header
        .split_once("--repeat ")
        .unwrap_or_else(|| panic!("expected --repeat in header: {header:?}"))
        .1
        .split(|c: char| !c.is_ascii_digit())
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let reason_widths: Vec<usize> = details
        .split("; ")
        .map(|clause| {
            clause
                .strip_prefix("width ")
                .unwrap_or_else(|| panic!("expected per-width reason clause: {clause:?}"))
                .split_whitespace()
                .next()
                .unwrap()
                .parse::<usize>()
                .unwrap()
        })
        .collect();
    assert_eq!(rerun_widths, vec![4], "unexpected rerun widths: {advice}");
    assert_eq!(repeat, 2, "unexpected repeat count: {advice}");
    assert_eq!(reason_widths, vec![4], "unexpected reason widths: {advice}");
    assert!(
        stderr.contains(advice),
        "stderr must include the same advice as JSON:\nadvice={advice}\nstderr={stderr}"
    );
}
