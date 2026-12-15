//! End-to-end tests of `nicely bench` against a real `nicely serve`.
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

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

#[test]
fn bench_rejects_an_invalid_class_with_64_before_running_anything() {
    let out = Command::new(NICELY)
        .args([
            "bench", "--key", "k", "--class", "bogus", "--", "echo", "{cpus}",
        ])
        .env("NICELY", "0")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("XDG_STATE_HOME", "/nonexistent")
        .env("NICELY_SOCK", "/nonexistent/nicely.sock")
        .env("NICELY_TEST_MACHINE", MACHINE)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(64), "{out:?}");
    assert!(out.stdout.is_empty(), "the command must not run: {out:?}");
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
