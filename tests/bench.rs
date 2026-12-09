//! End-to-end tests of `nicely bench` against a real `nicely serve`.
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";

struct Env {
    dir: PathBuf,
    server: Child,
}

impl Env {
    fn new(tag: &str) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("nb-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let server = Command::new(NICELY)
            .arg("serve")
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir)
            .env("NICELY_TEST_MACHINE", MACHINE)
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let e = Env { dir, server };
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
            .env("NICELY_TEST_MACHINE", MACHINE)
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
fn bench_adds_width_one_and_bisects_midpoint_between_passing_and_failing_widths() {
    let e = Env::new("bisect");
    let out = e
        .bench(&[
            "--widths",
            "2,4",
            "--repeat",
            "1",
            "--key",
            "bisect-k",
            "--",
            "sh",
            "-c",
            "if [ \"{cpus}\" -eq 1 ]; then sleep 0.4; else sleep 0.15; fi",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "bench bisect failed:\nstdout={stdout}\nstderr={stderr}"
    );
    let v: serde_json::Value =
        serde_json::from_str(&stdout).unwrap_or_else(|err| panic!("bad json ({err}): {stdout}"));
    let widths = v["widths"].as_array().expect("widths array");
    // This host's real load can invalidate a width, and then nothing is bisected. Only load may.
    if let Some(w) = widths.iter().find(|w| w["valid"] == false) {
        assert!(
            matches!(
                w["invalid_reason"].as_str(),
                Some("outside_load" | "mem_pressure")
            ),
            "{v}"
        );
        return;
    }
    let measured: Vec<u64> = widths
        .iter()
        .map(|w| w["width"].as_u64().unwrap())
        .collect();
    assert_eq!(
        measured,
        vec![1, 2, 3, 4],
        "expected width 1 added and midpoint 3 bisected: {v}"
    );
    assert_eq!(v["knee"]["verdict"], "FOUND");
    assert_eq!(v["knee"]["width"], 2);
    assert_eq!(v["proposed"]["cpus"], "1..2");
}
