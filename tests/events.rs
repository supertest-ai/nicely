//! The server's event record, end to end: what a real task leaves in events-YYYY-MM.jsonl.
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";

struct Env {
    dir: PathBuf,
    server: Child,
}

/// `nicely serve ARGS` in `dir`, and the only way this file starts a server. Only what a test
/// sets reaches it: never the host's environment (NICELY_REQUIRE_SCOPE, NICELY_SOCK), its config
/// or /etc/nicely. A test overrides what it needs after.
fn serve_cmd(dir: &std::path::Path, args: &[&str]) -> Command {
    let mut c = Command::new(NICELY);
    c.arg("serve")
        .args(args)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", dir)
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .env("NICELY_TEST_SYSTEM_CONFIG", dir.join("no-system-config"))
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", dir)
        .env("XDG_STATE_HOME", dir)
        .env("NICELY_TEST_MACHINE", MACHINE);
    c
}

impl Env {
    fn new(tag: &str, serve_args: &[&str]) -> Env {
        Self::new_with_env(tag, serve_args, &[])
    }

    fn new_with_env(tag: &str, serve_args: &[&str], extra_env: &[(&str, &str)]) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("ne-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let mut cmd = serve_cmd(&dir, &["--no-feedback"]);
        cmd.args(serve_args)
            .stderr(fs::File::create(dir.join("server.stderr")).unwrap());
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        let server = cmd.spawn().unwrap();
        let e = Env { dir, server };
        until(10, "the server listens", || e.dir.join("s").exists());
        e
    }

    fn nicely(&self, args: &[&str]) -> Command {
        let mut c = Command::new(NICELY);
        c.args(args)
            .env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
            .env("NICELY_TEST_SYSTEM_CONFIG", "/nonexistent") // nor the host's
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("XDG_STATE_HOME", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env("NICELY_LABEL", "adhoc")
            .env("T3CODE_THREAD_ID", "thread-9")
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_GROUP")
            .env_remove("MOON_TARGET")
            .env("NICELY_TEST_MACHINE", MACHINE) // a server it starts, if any
            .current_dir(&self.dir);
        unsafe {
            // Detach from any controlling terminal the test runner inherits so non-TTY wire and
            // process-group tests behave the same interactively as in CI.
            c.pre_exec(|| {
                let _ = libc::setsid();
                Ok(())
            });
        }
        c
    }

    /// Every record of a kind, from all month files.
    fn records(&self, kind: &str) -> Vec<serde_json::Value> {
        let dir = self.dir.join("nicely");
        let mut out = Vec::new();
        for f in fs::read_dir(dir).into_iter().flatten().flatten() {
            let name = f.file_name().to_string_lossy().into_owned();
            if !(name.starts_with("events-") && name.ends_with(".jsonl")) {
                continue;
            }
            for l in fs::read_to_string(f.path()).unwrap().lines() {
                let v: serde_json::Value = serde_json::from_str(l).unwrap();
                if v["kind"] == kind {
                    out.push(v);
                }
            }
        }
        out
    }

    fn task(&self, key: &str) -> serde_json::Value {
        until(30, &format!("a task record for {key}"), || {
            self.records("task").iter().any(|v| v["task"] == key)
        });
        self.records("task")
            .into_iter()
            .find(|v| v["task"] == key)
            .unwrap()
    }

    /// The first line of a task's history.
    fn history_line(&self, key: &str) -> String {
        let f = fs::read_dir(self.dir.join("nicely/mem"))
            .unwrap()
            .map(|d| d.unwrap().path())
            .find(|p| {
                let name = p.file_name().unwrap().to_string_lossy().into_owned();
                name.starts_with(&format!("{key}-"))
            })
            .unwrap_or_else(|| panic!("history for {key}"));
        let text = fs::read_to_string(f).unwrap();
        text.lines().next().unwrap_or_default().to_string()
    }

    /// The numbers on the first line of a task's history.
    fn history(&self, key: &str) -> Vec<u64> {
        let f = fs::read_dir(self.dir.join("nicely/mem"))
            .unwrap()
            .map(|d| d.unwrap().path())
            .find(|p| {
                let name = p.file_name().unwrap().to_string_lossy().into_owned();
                name.starts_with(&format!("{key}-"))
            })
            .unwrap_or_else(|| panic!("history for {key}"));
        let text = fs::read_to_string(f).unwrap();
        let line = text.lines().next().unwrap_or_default();
        line.split_whitespace()
            .filter_map(|v| v.parse().ok())
            .collect()
    }

    fn status(&self) -> serde_json::Value {
        let out = Command::new(NICELY)
            .args(["status", "--json"])
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_TEST_SYSTEM_CONFIG", "/nonexistent")
            .env("NICELY_SOCK", self.dir.join("s"))
            .output()
            .unwrap();
        serde_json::from_slice(&out.stdout).unwrap_or_default()
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
        if std::thread::panicking() {
            let stderr = fs::read_to_string(self.dir.join("server.stderr")).unwrap_or_default();
            eprintln!("test artifacts kept at {}\n{stderr}", self.dir.display());
        } else {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

/// Waits for a condition (never for a fixed time), failing after `secs`.
fn until(secs: u64, what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(secs), "timed out: {what}");
        sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_task_is_recorded_with_its_width_wait_by_reason_and_exit() {
    let e = Env::new(
        "task",
        &["--pool", "2", "--mem-budget", "4000", "--sched", "easy"],
    );
    // `hold` keeps both CPUs until the file `go` exists.
    let hold = e
        .nicely(&[
            "--cpus",
            "2",
            "--key",
            "hold",
            "--",
            "sh",
            "-c",
            "while [ ! -e go ]; do sleep 0.02; done",
        ])
        .spawn()
        .unwrap();
    until(30, "hold runs", || {
        e.status()["running"]
            .as_array()
            .is_some_and(|r| r.len() == 1)
    });
    let waiter = e
        .nicely(&[
            "--cpus",
            "1..2",
            "--mem",
            "50M",
            "--key",
            "waiter",
            "--",
            "sh",
            "-c",
            "echo {cpus} > width; exit 3",
        ])
        .spawn()
        .unwrap();
    until(30, "waiter is queued behind hold", || {
        e.status()["queue"]
            .as_array()
            .is_some_and(|q| q.iter().any(|t| t["task"] == "waiter"))
    });
    // Let it wait on the CPUs for a while before releasing them.
    let queued = Instant::now();
    until(30, "a measurable wait", || {
        queued.elapsed() > Duration::from_millis(300)
    });
    let waited = queued.elapsed();
    fs::write(e.dir.join("go"), "").unwrap();
    assert!(hold.wait_with_output().unwrap().status.success());
    assert_eq!(waiter.wait_with_output().unwrap().status.code(), Some(3));

    let v = e.task("waiter");
    let width = fs::read_to_string(e.dir.join("width")).unwrap();
    assert_eq!(v["width"].to_string(), width.trim(), "{v}");
    assert_eq!(v["run"], "adhoc");
    assert_eq!(v["thread"], "thread-9");
    assert_eq!(v["class"], "background");
    assert_eq!(v["cpus_min"], 1);
    assert_eq!(v["cpus_max"], 2);
    assert_eq!(v["mem_fixed_mb"], 50);
    assert_eq!(v["enforce"], "watchdog");
    assert_eq!(v["exit"], 3);
    assert_eq!(v["oom"], false);
    assert_eq!(v["clean"], true);
    // The server's clock starts before the test sees the task queued, and stops after it releases.
    let why = format!("{v}\nthe test saw it queued {waited:?} before releasing the CPUs");
    assert!(v["wait_by"]["cpu"].as_u64() >= Some(300), "{why}");
    assert!(v["wait_ms"].as_u64() >= Some(300), "{why}");
    assert!(v["start_ms"].as_u64().unwrap() > 0);
    assert!(v["duration_ms"].as_u64().is_some());
    assert!(v["peak_mb"].as_u64().is_some());

    let h = e.task("hold");
    assert_eq!(h["width"], 2);
    assert_eq!(h["exit"], 0);
    // Each wrapper started a run of its own (no moon, no NICELY_GROUP); both were recorded.
    let runs: Vec<_> = e.records("run_start");
    assert!(runs.len() >= 2, "{runs:?}");
}

#[test]
fn nested_tasks_are_recorded_with_their_parent_at_every_depth() {
    let e = Env::new("nested", &["--pool", "4", "--mem-budget", "4000"]);
    // outer (2 CPUs) runs mid (1..2), which runs inner (1 CPU, exits 4).
    let inner = format!(
        "{NICELY} --cpus 1 --mem 10M --key inner -- sh -c 'echo \\$NICELY_CPUS > inner-width; exit 4'"
    );
    let mid = format!("{NICELY} --cpus 1..2 --key mid -- sh -c \"{inner}; true\"");
    let out = e
        .nicely(&["--cpus", "2", "--key", "outer", "--", "sh", "-c", &mid])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let o = e.task("outer");
    let m = e.task("mid");
    let i = e.task("inner");
    assert_eq!(o["parent"], serde_json::Value::Null, "{o}");
    assert_eq!(o["exit"], 0, "{o}");
    assert_eq!(o["clean"], true, "{o}");
    assert_eq!(m["parent"], "outer", "{m}");
    assert_eq!(i["parent"], "mid", "{i}");
    for v in [&m, &i] {
        assert_eq!(v["group"], o["group"], "{v}");
        assert_eq!(v["run"], "adhoc");
        assert_eq!(v["thread"], "thread-9");
        assert_eq!(v["ran"], true, "{v}");
        assert_eq!(v["clean"], true, "{v}");
        assert_eq!(v["enforce"], "watchdog", "{v}");
        assert!(v["wait_by"]["parent"].as_u64().is_some(), "{v}");
        assert!(v["start_ms"].as_u64().unwrap() > 0, "{v}");
        assert!(v["duration_ms"].as_u64().is_some(), "{v}");
        assert!(v["cpu_ms"].as_u64().is_some(), "{v}");
        let peak = v.get("peak_mb").unwrap();
        assert!(
            peak.is_null() || peak.as_u64().is_some_and(|mb| mb > 0),
            "{v}"
        );
    }
    assert_eq!(m["width"], 2, "{m}");
    assert_eq!(
        (m["cpus_min"].clone(), m["cpus_max"].clone()),
        (1.into(), 2.into())
    );
    assert_eq!(m["exit"], 0, "{m}");
    let width = fs::read_to_string(e.dir.join("inner-width")).unwrap();
    assert_eq!(i["width"].to_string(), width.trim(), "{i}");
    assert_eq!(i["mem_fixed_mb"], 10, "{i}");
    assert_eq!(i["exit"], 4, "{i}");
    assert_eq!(i["oom"], false, "{i}");
}

/// CPU seconds a shell's `times` printed (itself and its children, user and system), in ms.
fn times_ms(out: &str) -> u64 {
    let secs: f64 = out
        .split_whitespace()
        .filter_map(|t| {
            let (m, s) = t.strip_suffix('s')?.split_once('m')?;
            Some(m.parse::<f64>().ok()? * 60.0 + s.parse::<f64>().ok()?)
        })
        .sum();
    (secs * 1000.0).round() as u64
}

#[test]
fn a_tasks_cpu_time_is_recorded_shown_live_and_learned() {
    let e = Env::new("cpu", &["--pool", "4", "--mem-budget", "4000"]);
    // Two busy children, then the shell's own account of the CPU it and they used.
    let burn = "i=0; while [ $i -lt 100000 ]; do i=$((i+1)); done";
    let script = format!("({burn}) & ({burn}) & wait; times > times");
    let out = e
        .nicely(&["--cpus", "2", "--key", "burn", "--", "sh", "-c", &script])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let shell = times_ms(&fs::read_to_string(e.dir.join("times")).unwrap());
    let v = e.task("burn");
    let cpu = v["cpu_ms"]
        .as_u64()
        .unwrap_or_else(|| panic!("no cpu_ms: {v}"));
    // `times` counts in clock ticks (10 ms) and runs just before the shell exits.
    assert!(
        cpu + 30 >= shell && cpu <= shell + 200,
        "recorded {cpu} ms, the shell counted {shell} ms: {v}"
    );
    // Its history has the most cores it kept busy at once (milli-cores), never below its average.
    let [_, _, dur, cpu, peak] = e.history("burn")[..] else {
        panic!("history for burn")
    };
    assert!(
        peak >= cpu * 1000 / dur.max(1),
        "peak {peak} below the average: {cpu} ms over {dur} ms"
    );

    // The next run of the same task: its CPU time shows while it runs, with what history learned.
    // It spins until `go` exists, which the guard writes however the test ends.
    struct Go(PathBuf);
    impl Drop for Go {
        fn drop(&mut self) {
            let _ = fs::write(&self.0, "");
        }
    }
    let go = Go(e.dir.join("go"));
    let spin = e
        .nicely(&[
            "--cpus",
            "2",
            "--key",
            "burn",
            "--",
            "sh",
            "-c",
            "while [ ! -e go ]; do :; done",
        ])
        .spawn()
        .unwrap();
    let mut seen = serde_json::Value::Null;
    until(30, "the running task shows CPU time", || {
        seen = e.status()["running"]
            .as_array()
            .and_then(|r| r.first().cloned())
            .unwrap_or_default();
        seen["cpu_ms"].as_u64().is_some_and(|ms| ms > 0) && seen["cores"].as_f64().is_some()
    });
    drop(go);
    let hist = seen["history_cores"].as_f64();
    assert!(hist.is_some_and(|c| c > 0.0), "{seen}");
    let mut spin = spin;
    assert!(spin.wait().unwrap().success());
}

#[test]
fn a_run_that_fails_is_recorded_as_failed() {
    let e = Env::new("failed", &["--pool", "2", "--mem-budget", "4000"]);
    let out = e
        .nicely(&["--cpus", "1", "--key", "fails", "--", "sh", "-c", "exit 3"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3));
    e.task("fails");
    let line = e.history_line("fails");
    assert!(line.starts_with("failed "), "{line:?}");
}

#[test]
fn a_run_stopped_by_a_signal_is_recorded_as_failed_even_if_it_exits_zero() {
    let e = Env::new("stopped", &["--pool", "2", "--mem-budget", "4000"]);
    // It traps the TERM the wrapper forwards and exits 0: it still never finished its work.
    // (Its shell's own report of the sleep the TERM ends goes nowhere: test output stays clean.)
    let script = "exec 2>/dev/null; trap 'exit 0' TERM; touch started; while :; do sleep 0.1; done";
    let mut c = e
        .nicely(&["--cpus", "1", "--key", "stopped", "--", "sh", "-c", script])
        .spawn()
        .unwrap();
    until(30, "the task starts", || e.dir.join("started").exists());
    let kill = Command::new("kill")
        .args(["-TERM", &c.id().to_string()])
        .status()
        .unwrap();
    assert!(kill.success());
    assert!(c.wait().unwrap().success(), "it exits as its command did");
    e.task("stopped");
    let line = e.history_line("stopped");
    assert!(line.starts_with("failed "), "{line:?}");
}

#[test]
fn a_burst_is_recorded_as_its_peak_not_its_average() {
    let e = Env::new("burst", &["--pool", "4", "--mem-budget", "4000"]);
    // Two cores busy for 1.5 s, by the clock, then idle for 3 s: on average under one core, at
    // its peak two (fewer on a busy machine, but the ratio holds: both scale with its share).
    let burn = "perl -MTime::HiRes=time -e '$t = time + 1.5; 1 while time < $t'";
    let script = format!("{burn} & {burn} & wait; sleep 3");
    let out = e
        .nicely(&["--cpus", "2", "--key", "burst", "--", "sh", "-c", &script])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    e.task("burst");
    let [_, _, dur, cpu, peak] = e.history("burst")[..] else {
        panic!("history for burst")
    };
    let average = cpu * 1000 / dur.max(1);
    assert!(average > 0, "no CPU time recorded over {dur} ms");
    assert!(
        peak >= 2 * average,
        "peak {peak} mc against an average of {average} mc over {dur} ms"
    );
}

#[test]
fn nested_records_and_wrapper_exit_keep_their_wire_frames() {
    let e = Env::new("nested-frames", &["--pool", "3"]);
    let upstream = e.dir.join("upstream");
    let listener = UnixListener::bind(&upstream).unwrap();
    listener.set_nonblocking(true).unwrap();
    // Wait for the parent command to send large frames and exit before draining the socket,
    // so the wrapper's lifecycle reports compete with the nested relay.
    let nested = r#"
import concurrent.futures, json, os, socket, time
from pathlib import Path

def report(i):
    with socket.socket(socket.AF_UNIX) as conn:
        conn.settimeout(10)
        conn.connect(os.environ["NICELY_PARENT"])
        conn.sendall(f"WANT 1 1 0 0 background 0 group task=peer{i} proto=1\n".encode())
        with conn.makefile("rb") as replies:
            assert replies.readline().startswith(b"GRANT 1 ")
        record = json.dumps({"task": f"probe{i}", "payload": "x" * 524288})
        conn.sendall(f"NESTED {record}\nDONE\nEXIT 0 1\n".encode())

deadline = time.monotonic() + 10
while not Path("go").exists():
    if time.monotonic() > deadline:
        raise TimeoutError("waiting for the upstream grant")
    time.sleep(.01)
with concurrent.futures.ThreadPoolExecutor(max_workers=3) as workers:
    list(workers.map(report, range(3)))
Path("returning").touch()
raise SystemExit(7)
"#;
    let child = e
        .nicely(&["--cpus", "3", "--", "python3", "-c", nested])
        .env("NICELY_PARENT", &upstream)
        .spawn()
        .unwrap();
    let mut stream = None;
    until(10, "the wrapper connects to its upstream", || {
        stream = listener.accept().ok().map(|(socket, _)| socket);
        stream.is_some()
    });
    let stream = stream.unwrap();
    stream.set_nonblocking(false).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut reader = BufReader::new(&stream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert!(line.starts_with("WANT "), "{line}");
    writeln!(&stream, "GRANT 3 0").unwrap();
    line.clear();
    reader.read_line(&mut line).unwrap();
    assert!(line.starts_with("PGID "), "{line}");
    fs::write(e.dir.join("go"), "").unwrap();
    until(10, "the task sends the large nested frames", || {
        e.dir.join("returning").exists()
    });

    let mut frames = 0;
    let mut relayed = 0;
    let mut done = false;
    let mut exit = None;
    let mut cpu = None;
    let mut peak_mc = None;
    let mut order: Vec<&'static str> = Vec::new();
    for line in reader.lines() {
        let line = line.unwrap();
        if let Some(json) = line.strip_prefix("NESTED ") {
            let record: serde_json::Value = serde_json::from_str(json).unwrap();
            frames += 1;
            if record["task"].as_str().unwrap().starts_with("probe") {
                assert_eq!(record["payload"].as_str().unwrap().len(), 524288);
                relayed += 1;
            }
        } else if line == "DONE" {
            done = true;
            order.push("DONE");
        } else if line == "CMD_ENDED" {
            order.push("CMD_ENDED");
        } else if let Some(ms) = line.strip_prefix("CPU ") {
            cpu = ms.parse::<u64>().ok();
            order.push("CPU");
        } else if let Some(mc) = line.strip_prefix("PEAK_MC ") {
            peak_mc = mc.parse::<u64>().ok();
            order.push("PEAK_MC");
        } else if let Some(code) = line.strip_prefix("EXIT ") {
            exit = code
                .split_whitespace()
                .next()
                .and_then(|code| code.parse::<i32>().ok());
            order.push("EXIT");
        } else {
            panic!(
                "unexpected upstream frame: {}",
                line.chars().take(120).collect::<String>()
            );
        }
    }
    assert_eq!(child.wait_with_output().unwrap().status.code(), Some(7));
    assert_eq!((frames, relayed, done, exit), (6, 3, true, Some(7)));
    assert!(cpu.is_some(), "the wrapper reports its task's CPU time");
    assert!(peak_mc.is_some(), "the wrapper reports its task's peak_mc");
    // CMD_ENDED goes up as soon as the command ends, ahead of everything the wrapper does after.
    assert_eq!(order, vec!["DONE", "CMD_ENDED", "CPU", "PEAK_MC", "EXIT"]);
}

#[test]
fn nested_peak_is_null_when_the_wrapper_has_no_measurement() {
    let e = Env::new("nested-peak", &["--pool", "2"]);
    // Exercise the nested wire path with a peer that disconnects, one that reports no
    // whole-MB peak, and one that reports a measurement.
    let nested = r#"
import os, socket

for task, reported in (("missing", b""), ("zero", b"EXIT 0 0\n"), ("measured", b"EXIT 0 45\n")):
    with socket.socket(socket.AF_UNIX) as conn:
        conn.connect(os.environ["NICELY_PARENT"])
        conn.sendall(f"WANT 1 1 0 0 background 0 group task={task} proto=1\n".encode())
        with conn.makefile("rb") as replies:
            assert replies.readline().startswith(b"GRANT 1 ")
        conn.sendall(reported)
"#;
    let out = e
        .nicely(&[
            "--cpus", "1", "--key", "outer", "--", "python3", "-c", nested,
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    for task in ["missing", "zero"] {
        let record = e.task(task);
        assert_eq!(
            record.get("peak_mb"),
            Some(&serde_json::Value::Null),
            "{record}"
        );
    }
    let record = e.task("measured");
    assert_eq!(record["peak_mb"], 45, "{record}");
}

#[test]
fn provisional_books_declaration_or_conservative_default_when_history_is_empty() {
    let e = Env::new("prov-book", &["--pool", "4", "--sched", "fifo"]);

    // 1. --provisional with no declaration and no history: conservative default (1..2 CPUs, 512M).
    let out1 = e
        .nicely(&[
            "--provisional",
            "--key",
            "prov-default",
            "--",
            "echo",
            "{cpus}",
            "{mem}",
        ])
        .output()
        .unwrap();
    assert!(out1.status.success(), "{out1:?}");
    assert_eq!(String::from_utf8_lossy(&out1.stdout).trim(), "2 512");
    let rec1 = e.task("prov-default");
    assert_eq!(rec1["cpus_min"], 1, "{rec1}");
    assert_eq!(rec1["cpus_max"], 2, "{rec1}");
    assert_eq!(rec1["mem_fixed_mb"], 512, "{rec1}");
    assert_eq!(rec1["mem_per_worker_mb"], 0, "{rec1}");
    assert_eq!(rec1["width"], 2, "{rec1}");
    assert_eq!(rec1["mem_mb"], 512, "{rec1}");

    // 2. --provisional with a full declaration: uses the declaration.
    let out2 = e
        .nicely(&[
            "--provisional",
            "--cpus",
            "1..4",
            "--mem",
            "1G",
            "--key",
            "prov-decl",
            "--",
            "echo",
            "{cpus}",
            "{mem}",
        ])
        .output()
        .unwrap();
    assert!(out2.status.success(), "{out2:?}");
    assert_eq!(String::from_utf8_lossy(&out2.stdout).trim(), "4 1024");
    let rec2 = e.task("prov-decl");
    assert_eq!(rec2["cpus_min"], 1, "{rec2}");
    assert_eq!(rec2["cpus_max"], 4, "{rec2}");
    assert_eq!(rec2["mem_fixed_mb"], 1024, "{rec2}");
    assert_eq!(rec2["width"], 4, "{rec2}");
    assert_eq!(rec2["mem_mb"], 1024, "{rec2}");

    // 3. --provisional with only --cpus declared: declared CPUs + conservative default memory.
    let out3 = e
        .nicely(&[
            "--provisional",
            "--cpus",
            "1..3",
            "--key",
            "prov-cpu-only",
            "--",
            "echo",
            "{cpus}",
            "{mem}",
        ])
        .output()
        .unwrap();
    assert!(out3.status.success(), "{out3:?}");
    assert_eq!(String::from_utf8_lossy(&out3.stdout).trim(), "3 512");
    let rec3 = e.task("prov-cpu-only");
    assert_eq!(rec3["cpus_min"], 1, "{rec3}");
    assert_eq!(rec3["cpus_max"], 3, "{rec3}");
    assert_eq!(rec3["mem_fixed_mb"], 512, "{rec3}");

    // 4. --provisional with only --mem declared: conservative default CPUs + declared memory.
    let out4 = e
        .nicely(&[
            "--provisional",
            "--mem",
            "2G",
            "--key",
            "prov-mem-only",
            "--",
            "echo",
            "{cpus}",
            "{mem}",
        ])
        .output()
        .unwrap();
    assert!(out4.status.success(), "{out4:?}");
    assert_eq!(String::from_utf8_lossy(&out4.stdout).trim(), "2 2048");
    let rec4 = e.task("prov-mem-only");
    assert_eq!(rec4["cpus_min"], 1, "{rec4}");
    assert_eq!(rec4["cpus_max"], 2, "{rec4}");
    assert_eq!(rec4["mem_fixed_mb"], 2048, "{rec4}");

    // 5. Once measured history exists, an undeclared --provisional run books history instead of
    //    the 512M conservative default.
    let mem_dir = e.dir.join("nicely/mem");
    let hist_file = fs::read_dir(&mem_dir)
        .unwrap()
        .map(|d| d.unwrap().path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("prov-default-")
        })
        .expect("prov-default history file");
    fs::write(&hist_file, "2 100 1000 500 500\n").unwrap();

    let out5 = e
        .nicely(&[
            "--provisional",
            "--key",
            "prov-default",
            "--",
            "echo",
            "{cpus}",
            "{mem}",
        ])
        .output()
        .unwrap();
    assert!(out5.status.success(), "{out5:?}");
    assert_eq!(String::from_utf8_lossy(&out5.stdout).trim(), "2 125");

    // 6. --provisional --unmeasured: --unmeasured wins for both CPU and memory defaults (neither
    //    the 1..2 CPU default nor the 512M memory default applies, and no probe prints).
    let out6 = e
        .nicely(&[
            "--provisional",
            "--unmeasured",
            "--key",
            "prov-unm",
            "--",
            "echo",
            "{cpus}",
            "{mem}",
        ])
        .output()
        .unwrap();
    assert!(out6.status.success(), "{out6:?}");
    assert_eq!(String::from_utf8_lossy(&out6.stdout).trim(), "1 0");
    assert!(
        out6.stderr.is_empty(),
        "--provisional --unmeasured must not probe: {:?}",
        String::from_utf8_lossy(&out6.stderr)
    );
    let rec6 = e.task("prov-unm");
    assert_eq!(rec6["cpus_min"], 1, "{rec6}");
    assert_eq!(rec6["cpus_max"], 1, "{rec6}");
    assert_eq!(rec6["mem_fixed_mb"], 0, "{rec6}");
    assert_eq!(rec6["width"], 1, "{rec6}");
    assert_eq!(rec6["mem_mb"], 0, "{rec6}");
}

#[test]
fn sizing_probe_prints_text_and_json_on_stderr_and_respects_gates() {
    let e = Env::new("probe-e2e", &["--pool", "4"]);

    // 1. --provisional prints paste-ready text line on stderr without disturbing CMD stdout.
    let text = e
        .nicely(&[
            "--provisional",
            "--key",
            "probe-text",
            "--",
            "echo",
            "cmd-output",
        ])
        .output()
        .unwrap();
    assert!(text.status.success(), "{text:?}");
    assert_eq!(String::from_utf8_lossy(&text.stdout).trim(), "cmd-output");
    let text_err = String::from_utf8_lossy(&text.stderr);
    assert!(
        text_err.starts_with("nicely: provisional sizing (confidence ")
            && text_err.contains("): --cpus 1.."),
        "expected provisional sizing line on stderr, got: {text_err:?}"
    );

    // 2. --probe-json emits a single parseable JSON line on stderr.
    let json_flag = e
        .nicely(&[
            "--provisional",
            "--probe-json",
            "--key",
            "probe-json",
            "--",
            "echo",
            "json-stdout",
        ])
        .output()
        .unwrap();
    assert!(json_flag.status.success(), "{json_flag:?}");
    assert_eq!(
        String::from_utf8_lossy(&json_flag.stdout).trim(),
        "json-stdout"
    );
    let json_err = String::from_utf8_lossy(&json_flag.stderr);
    let parsed: serde_json::Value = serde_json::from_str(json_err.trim())
        .unwrap_or_else(|err| panic!("expected JSON on stderr ({err}): {json_err:?}"));
    assert_eq!(parsed["schema"], 1, "{parsed}");
    assert_eq!(parsed["kind"], "sizing_proposal", "{parsed}");
    assert_eq!(parsed["source"], "probe", "{parsed}");
    assert_eq!(parsed["key"], "probe-json", "{parsed}");
    assert_eq!(parsed["runs"], 1, "{parsed}");
    assert!(
        parsed["proposed"]["flags"]
            .as_str()
            .is_some_and(|f| f.starts_with("--cpus 1..")),
        "{parsed}"
    );

    // 3. NICELY_PROBE_JSON=1 also selects JSON output without changing task flags.
    let json_env = e
        .nicely(&[
            "--provisional",
            "--key",
            "probe-env",
            "--",
            "echo",
            "env-out",
        ])
        .env("NICELY_PROBE_JSON", "1")
        .output()
        .unwrap();
    assert!(json_env.status.success(), "{json_env:?}");
    assert_eq!(String::from_utf8_lossy(&json_env.stdout).trim(), "env-out");
    let env_parsed: serde_json::Value =
        serde_json::from_str(String::from_utf8_lossy(&json_env.stderr).trim()).unwrap();
    assert_eq!(env_parsed["kind"], "sizing_proposal", "{env_parsed}");
    assert_eq!(env_parsed["key"], "probe-env", "{env_parsed}");

    // 4. Undeclared, history-less key probes on run 1 and stays silent on run 2 once history exists.
    let first = e
        .nicely(&["--key", "probe-undecl", "--", "echo", "run1"])
        .output()
        .unwrap();
    assert!(first.status.success(), "{first:?}");
    assert_eq!(String::from_utf8_lossy(&first.stdout).trim(), "run1");
    let first_err = String::from_utf8_lossy(&first.stderr);
    assert!(
        first_err.contains("nicely: provisional sizing ("),
        "undeclared history-less key should probe on run 1: {first_err:?}"
    );

    let second = e
        .nicely(&["--key", "probe-undecl", "--", "echo", "run2"])
        .output()
        .unwrap();
    assert!(second.status.success(), "{second:?}");
    assert_eq!(String::from_utf8_lossy(&second.stdout).trim(), "run2");
    assert!(
        second.stderr.is_empty(),
        "second run with history must not probe: {:?}",
        String::from_utf8_lossy(&second.stderr)
    );

    // 5. --unmeasured never probes (alone, with --provisional, or with --probe-json).
    for args in [
        &["--unmeasured", "--key", "unm-1", "--", "echo", "u1"][..],
        &[
            "--provisional",
            "--unmeasured",
            "--key",
            "unm-2",
            "--",
            "echo",
            "u2",
        ][..],
        &[
            "--unmeasured",
            "--probe-json",
            "--key",
            "unm-3",
            "--",
            "echo",
            "u3",
        ][..],
    ] {
        let out = e.nicely(args).output().unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
        assert!(
            out.stderr.is_empty(),
            "--unmeasured must never probe ({args:?}): {:?}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // 6. NICELY_PROBE=0 silences the probe completely (both --provisional and undeclared keys,
    //    and overrides --probe-json / NICELY_PROBE_JSON=1).
    for (args, json_env) in [
        (
            &["--provisional", "--key", "sil-1", "--", "echo", "s1"][..],
            false,
        ),
        (
            &[
                "--provisional",
                "--probe-json",
                "--key",
                "sil-2",
                "--",
                "echo",
                "s2",
            ][..],
            false,
        ),
        (
            &["--provisional", "--key", "sil-3", "--", "echo", "s3"][..],
            true,
        ),
        (&["--key", "sil-4", "--", "echo", "s4"][..], false),
    ] {
        let mut cmd = e.nicely(args);
        cmd.env("NICELY_PROBE", "0");
        if json_env {
            cmd.env("NICELY_PROBE_JSON", "1");
        }
        let out = cmd.output().unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
        assert!(
            out.stderr.is_empty(),
            "NICELY_PROBE=0 must silence probe ({args:?}): {:?}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // 7. Keyless undeclared runs (no --key and no MOON_TARGET) stay silent even when arguments
    //    vary; MOON_TARGET counts as a named key (probes on run 1, silent on run 2); explicit
    //    --provisional still probes even without a key.
    for arg in ["varying-a", "varying-b"] {
        let keyless = e.nicely(&["--", "echo", arg]).output().unwrap();
        assert!(keyless.status.success(), "{keyless:?}");
        assert_eq!(String::from_utf8_lossy(&keyless.stdout).trim(), arg);
        assert!(
            keyless.stderr.is_empty(),
            "keyless undeclared run must stay silent ({arg}): {:?}",
            String::from_utf8_lossy(&keyless.stderr)
        );
    }
    let moon1 = e
        .nicely(&["--", "echo", "moon1"])
        .env("MOON_TARGET", "app:moon-probe")
        .output()
        .unwrap();
    assert!(moon1.status.success(), "{moon1:?}");
    assert!(
        String::from_utf8_lossy(&moon1.stderr).contains("nicely: provisional sizing ("),
        "undeclared MOON_TARGET should probe on run 1: {:?}",
        String::from_utf8_lossy(&moon1.stderr)
    );
    let moon2 = e
        .nicely(&["--", "echo", "moon2"])
        .env("MOON_TARGET", "app:moon-probe")
        .output()
        .unwrap();
    assert!(moon2.status.success(), "{moon2:?}");
    assert!(
        moon2.stderr.is_empty(),
        "second MOON_TARGET run must stay silent: {:?}",
        String::from_utf8_lossy(&moon2.stderr)
    );
    let prov_keyless = e
        .nicely(&["--provisional", "--", "echo", "pk"])
        .output()
        .unwrap();
    assert!(prov_keyless.status.success(), "{prov_keyless:?}");
    assert!(
        String::from_utf8_lossy(&prov_keyless.stderr).contains("nicely: provisional sizing ("),
        "explicit --provisional must still probe without --key: {:?}",
        String::from_utf8_lossy(&prov_keyless.stderr)
    );

    // 8. No-server fallback (stream.is_none()): neither probes nor mutates --provisional defaults.
    //    Point NICELY_PARENT at a missing socket so connect fails immediately without waiting on
    //    autostart or supervisor grace.
    let no_srv = Command::new(NICELY)
        .args([
            "--provisional",
            "--key",
            "no-server-prov",
            "--",
            "echo",
            "{cpus}",
            "{mem}",
        ])
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("XDG_STATE_HOME", &e.dir)
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env("NICELY_PARENT", e.dir.join("missing.sock"))
        .env("NICELY_CGROUP", "0")
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env_remove("NICELY_GROUP")
        .env_remove("MOON_TARGET")
        .output()
        .unwrap();
    assert!(no_srv.status.success(), "{no_srv:?}");
    assert_eq!(
        String::from_utf8_lossy(&no_srv.stdout).trim(),
        "1 0",
        "no-server fallback must not apply --provisional defaults"
    );
    let no_srv_err = String::from_utf8_lossy(&no_srv.stderr);
    assert!(
        no_srv_err.contains("no server") && !no_srv_err.contains("provisional sizing"),
        "no-server fallback must not probe: {no_srv_err:?}"
    );
}

#[test]
fn a_task_killed_over_its_memory_cap_is_recorded_as_an_oom() {
    let e = Env::new("oom", &["--pool", "2", "--mem-budget", "4000"]);
    let hog =
        "import time; b = bytearray(600 << 20); b[::4096] = b'x' * len(b[::4096]); time.sleep(5)";
    let out = e
        .nicely(&[
            "--cpus", "1", "--mem", "50M", "--key", "hog", "--", "python3", "-c", hog,
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let v = e.task("hog");
    assert_eq!(v["oom"], true, "{v}");
    assert!(v["peak_mb"].as_u64().unwrap() > 306, "{v}");
}

#[test]
fn the_machine_is_sampled_when_the_server_starts() {
    let e = Env::new("sample", &["--pool", "3"]);
    until(30, "a sample", || !e.records("sample").is_empty());
    let s = &e.records("sample")[0];
    assert_eq!(s["cpus_pool"], 3);
    assert!(s["load1"].as_f64().is_some());
    // #45-14 decision context fields on sample records:
    assert_eq!(s["pool_target"], 3, "{s}");
    assert_eq!(s["pool_reason"], "nominal", "{s}");
    assert!(s.get("cores_competing_ema").is_some(), "{s}");
    assert!(s.get("pool_dwell").is_some(), "{s}");
}

#[test]
fn a_server_records_its_version_and_settings_once_when_it_starts() {
    let e = Env::new(
        "sstart",
        &["--pool", "4", "--reserve", "2", "--sched", "group"],
    );
    until(30, "server_start", || !e.records("server_start").is_empty());
    let starts = e.records("server_start");
    assert_eq!(starts.len(), 1, "{starts:?}");
    let s = &starts[0];
    assert_eq!(s["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(s["protocol"], 1);
    assert_eq!(s["sched"], "group");
    assert_eq!(s["cpus_nominal"], 4);
    assert_eq!(s["cpus_pool"], 4);
    assert_eq!(s["reserve"], 2);
    assert_eq!(s["pool_reason"], "nominal");
    assert_eq!(s["governed_share_floor"], 2);
}

#[test]
fn the_last_sched_flag_sets_the_mode_the_server_runs_and_records() {
    let e = Env::new(
        "last-sched",
        &["--pool", "4", "--sched", "group", "--sched", "fifo"],
    );
    until(30, "server_start", || !e.records("server_start").is_empty());
    let s = &e.records("server_start")[0];
    assert_eq!(s["sched"], "fifo", "{s}");
}

fn write_fake_docker(dir: &std::path::Path, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join("fake-docker");
    fs::write(&path, body).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path
}

#[test]
fn container_mem_probe_is_lazy_and_vm_host_books_vm_only_and_deducts_vm_from_host_budget() {
    let script_dir = tempfile::tempdir().unwrap();
    let probe_marker = script_dir.path().join("probe-ran");
    // 4 GiB Linux VM -> container budget = 3/4 * 4096 = 3072 MB.
    // Default host budget on 16000 MB machine is 3/4 * 16000 = 12000 MB while no container task is
    // booked, and switches to floor(0.75 * (16000 - 4096)) = 8928 MB while a container task runs.
    let fake_docker = write_fake_docker(
        script_dir.path(),
        &format!(
            "#!/bin/sh\ntouch \"{}\"\nif [ \"$1\" = \"info\" ] && [ \"$2\" = \"--format\" ]; then\n  echo \"4294967296 linux\"\n  exit 0\nfi\nexit 1\n",
            probe_marker.display()
        ),
    );
    let docker_str = fake_docker.to_string_lossy().into_owned();
    let e = Env::new_with_env(
        "cbudget",
        &["--pool", "8", "--sched", "easy"],
        &[("NICELY_TEST_DOCKER", &docker_str)],
    );

    // Before any --container-mem task: probe has NOT run, host budget equals the no-docker
    // default (12000 MB), and status/events omit all container fields.
    let st = e.status();
    assert_eq!(st["mem_budget_mb"], 12_000, "{st}");
    assert!(st.get("container_vm_mem_mb").is_none(), "{st}");
    assert!(st.get("container_budget_mb").is_none(), "{st}");
    assert!(st.get("container_reserved_mb").is_none(), "{st}");
    assert!(
        !probe_marker.exists(),
        "docker info probe must not run at server start before any --container-mem task"
    );

    // Run an ordinary task (no --container-mem) and wait for server_start + sample.
    let plain = e
        .nicely(&[
            "--cpus", "1", "--mem", "500M", "--key", "plain", "--", "true",
        ])
        .output()
        .unwrap();
    assert!(plain.status.success());

    until(
        30,
        "server_start and initial sample without container fields",
        || !e.records("server_start").is_empty() && !e.records("sample").is_empty(),
    );
    assert!(
        !probe_marker.exists(),
        "docker info probe must not run for ordinary tasks without --container-mem"
    );
    let sstart = &e.records("server_start")[0];
    assert_eq!(sstart["mem_budget_mb"], 12_000, "{sstart}");
    assert!(sstart.get("container_vm_mem_mb").is_none(), "{sstart}");
    assert!(sstart.get("container_budget_mb").is_none(), "{sstart}");
    assert!(sstart.get("container_reserved_mb").is_none(), "{sstart}");
    let sample0 = &e.records("sample")[0];
    assert_eq!(sample0["mem_budget_mb"], 12_000, "{sample0}");
    assert!(sample0.get("container_vm_mem_mb").is_none(), "{sample0}");
    assert!(sample0.get("container_budget_mb").is_none(), "{sample0}");
    assert!(sample0.get("container_reserved_mb").is_none(), "{sample0}");

    // First --container-mem task triggers the probe, activates the VM budget, switches the default
    // host budget to floor(0.75 * (16000 - 4096)) = 8928 MB while running, and books ONLY client
    // (500 MB) on host and container (2048 MB) on VM.
    let first = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "500M",
            "--container-mem",
            "2G",
            "--key",
            "cmem-first",
            "--",
            "sh",
            "-c",
            "while [ ! -e go ]; do sleep 0.02; done",
        ])
        .spawn()
        .unwrap();
    until(
        30,
        "first cmem task runs and books client on host and cmem on VM",
        || {
            let s = e.status();
            s["running"].as_array().is_some_and(|r| r.len() == 1)
                && s["container_reserved_mb"] == 2048
                && s["mem_reserved_mb"] == 500
        },
    );
    assert!(
        probe_marker.exists(),
        "first --container-mem task must trigger the docker info probe"
    );
    let st_active = e.status();
    assert_eq!(st_active["mem_budget_mb"], 8_928, "{st_active}");
    assert_eq!(st_active["container_vm_mem_mb"], 4096, "{st_active}");
    assert_eq!(st_active["container_budget_mb"], 3072, "{st_active}");
    assert_eq!(st_active["container_reserved_mb"], 2048, "{st_active}");
    assert_eq!(st_active["mem_reserved_mb"], 500, "{st_active}");

    let status_text = Command::new(NICELY)
        .arg("status")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", e.dir.join("s"))
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&status_text.stdout);
    assert!(text.contains("container_budget_mb=3072"), "{text}");
    assert!(text.contains("container_reserved_mb=2048"), "{text}");
    assert!(text.contains("container_vm_mem_mb=4096"), "{text}");

    // Second task fits host (2548 + 2548 = 5096 <= 12000) but exceeds VM (2048 + 2048 > 3072),
    // so it serialises with blocked=container_mem.
    let second = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "500M",
            "--container-mem",
            "2G",
            "--key",
            "cmem-second",
            "--",
            "true",
        ])
        .spawn()
        .unwrap();
    until(30, "second cmem task queued on container_mem", || {
        e.status()["queue"].as_array().is_some_and(|q| {
            q.iter()
                .any(|t| t["task"] == "cmem-second" && t["blocked"] == "container_mem")
        })
    });

    let queued = Instant::now();
    until(30, "measurable container_mem wait", || {
        queued.elapsed() > Duration::from_millis(250)
    });
    fs::write(e.dir.join("go"), "").unwrap();

    assert!(first.wait_with_output().unwrap().status.success());
    assert!(second.wait_with_output().unwrap().status.success());

    // After both container tasks finish, default host budget returns to 12000 MB.
    until(30, "host budget returns to 12000 MB when idle", || {
        let s = e.status();
        s["running"].as_array().is_some_and(Vec::is_empty) && s["mem_budget_mb"] == 12_000
    });

    let t1 = e.task("cmem-first");
    assert_eq!(t1["container_mem_mb"], 2048, "{t1}");
    assert_eq!(t1["container_mem_host_mb"], 0, "{t1}");
    assert_eq!(t1["container_mem_vm_mb"], 2048, "{t1}");
    let t2 = e.task("cmem-second");
    assert_eq!(t2["container_mem_mb"], 2048, "{t2}");
    assert_eq!(t2["container_mem_host_mb"], 0, "{t2}");
    assert_eq!(t2["container_mem_vm_mb"], 2048, "{t2}");
    assert!(
        t2["wait_by"]["container_mem"].as_u64().unwrap_or(0) >= 200,
        "expected wait_by.container_mem > 0: {t2}"
    );
    assert!(
        t2["wait_by"].get("mem").is_none(),
        "VM-bound task must wait on container_mem, not host mem: {t2}"
    );
}

#[test]
fn vm_host_serialises_when_client_mem_fits_vm_but_exceeds_explicit_host_budget() {
    let script_dir = tempfile::tempdir().unwrap();
    // 8 GiB VM -> container budget = 6144 MB; explicit host budget = 4000 MB (stays fixed).
    let fake_docker =
        write_fake_docker(script_dir.path(), "#!/bin/sh\necho \"8589934592 linux\"\n");
    let docker_str = fake_docker.to_string_lossy().into_owned();
    let e = Env::new_with_env(
        "cbudget-host-tight",
        &["--pool", "8", "--sched", "easy", "--mem-budget", "4000"],
        &[("NICELY_TEST_DOCKER", &docker_str)],
    );

    let first = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "2500M",
            "--container-mem",
            "2G",
            "--key",
            "host-tight-1",
            "--",
            "sh",
            "-c",
            "while [ ! -e go ]; do sleep 0.02; done",
        ])
        .spawn()
        .unwrap();
    until(
        30,
        "first task runs booking client on host and cmem on VM",
        || {
            let s = e.status();
            s["running"].as_array().is_some_and(|r| r.len() == 1)
                && s["mem_budget_mb"] == 4000
                && s["mem_reserved_mb"] == 2500
                && s["container_reserved_mb"] == 2048
        },
    );

    // Second task fits VM (2048 + 2048 = 4096 <= 6144) but client exceeds explicit host budget
    // (2500 + 2500 = 5000 > 4000), so it serialises with blocked=mem.
    let second = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "2500M",
            "--container-mem",
            "2G",
            "--key",
            "host-tight-2",
            "--",
            "true",
        ])
        .spawn()
        .unwrap();
    until(30, "second task queued on host mem", || {
        e.status()["queue"].as_array().is_some_and(|q| {
            q.iter()
                .any(|t| t["task"] == "host-tight-2" && t["blocked"] == "mem")
        })
    });

    let queued = Instant::now();
    until(30, "measurable host mem wait", || {
        queued.elapsed() > Duration::from_millis(250)
    });
    fs::write(e.dir.join("go"), "").unwrap();

    assert!(first.wait_with_output().unwrap().status.success());
    assert!(second.wait_with_output().unwrap().status.success());

    let t2 = e.task("host-tight-2");
    assert_eq!(t2["container_mem_mb"], 2048, "{t2}");
    assert_eq!(t2["container_mem_host_mb"], 0, "{t2}");
    assert_eq!(t2["container_mem_vm_mb"], 2048, "{t2}");
    assert!(
        t2["wait_by"]["mem"].as_u64().unwrap_or(0) >= 200,
        "expected wait_by.mem > 0 when host budget is tighter than VM: {t2}"
    );
    assert!(
        t2["wait_by"].get("container_mem").is_none(),
        "host-bound task must wait on mem, not container_mem: {t2}"
    );
    // VM (8192 MB) >= explicit --mem-budget (4000 MB) must log one warning to server stderr.
    let stderr = fs::read_to_string(e.dir.join("server.stderr")).unwrap();
    let warn_count = stderr
        .lines()
        .filter(|l| l.contains("explicit --mem-budget"))
        .count();
    assert_eq!(
        warn_count, 1,
        "expected exactly one warning when VM >= explicit --mem-budget: {stderr}"
    );
}

#[test]
fn unavailable_docker_disables_container_budget_and_books_client_only_on_host() {
    let script_dir = tempfile::tempdir().unwrap();
    let probe_marker = script_dir.path().join("probe-ran");
    let fake_docker = write_fake_docker(
        script_dir.path(),
        &format!("#!/bin/sh\ntouch \"{}\"\nexit 1\n", probe_marker.display()),
    );
    let docker_str = fake_docker.to_string_lossy().into_owned();
    let e = Env::new_with_env(
        "cbudget-off",
        &["--pool", "4"],
        &[("NICELY_TEST_DOCKER", &docker_str)],
    );

    let st = e.status();
    assert_eq!(st["mem_budget_mb"], 12_000, "{st}");
    assert!(st.get("container_budget_mb").is_none(), "{st}");
    assert!(st.get("container_reserved_mb").is_none(), "{st}");
    assert!(st.get("container_vm_mem_mb").is_none(), "{st}");
    assert!(
        !probe_marker.exists(),
        "unavailable docker must not be probed before any --container-mem task"
    );

    // On a VM host with Docker unavailable, no phantom host memory is booked for containers that
    // cannot run; only client memory (512 MB) is booked on the host.
    let first = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "512M",
            "--container-mem",
            "8G",
            "--key",
            "cmem-off-1",
            "--",
            "sh",
            "-c",
            "while [ ! -e go ]; do sleep 0.02; done",
        ])
        .spawn()
        .unwrap();
    until(30, "first task runs booking client only on host", || {
        let st = e.status();
        st["running"].as_array().is_some_and(|r| r.len() == 1)
            && st["mem_budget_mb"] == 12_000
            && st["mem_reserved_mb"] == 512
    });
    assert!(probe_marker.exists(), "first cmem task must trigger probe");
    let stderr = fs::read_to_string(e.dir.join("server.stderr")).unwrap();
    assert!(
        stderr.contains("container budget off"),
        "expected server log to report container budget off once: {stderr}"
    );
    // Second task with 512M client + 8G container also fits concurrently because no phantom 8G was
    // booked on the host.
    let second = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "512M",
            "--container-mem",
            "8G",
            "--key",
            "cmem-off-2",
            "--",
            "true",
        ])
        .spawn()
        .unwrap();
    assert!(second.wait_with_output().unwrap().status.success());
    fs::write(e.dir.join("go"), "").unwrap();
    assert!(first.wait_with_output().unwrap().status.success());

    let t2 = e.task("cmem-off-2");
    assert_eq!(t2["container_mem_mb"], 8192, "{t2}");
    assert_eq!(t2["container_mem_host_mb"], 0, "{t2}");
    assert_eq!(t2.get("container_mem_vm_mb"), None, "{t2}");
}

#[test]
fn container_mem_per_worker_recorded_in_events_replayed_and_bounds_vm_width() {
    let script_dir = tempfile::tempdir().unwrap();
    // 4 GiB Docker VM -> container budget = 3/4 * 4096 = 3072 MB.
    // With C(w) = 300 + 500*w: w=5 needs 2800 <= 3072, w=6 needs 3300 > 3072 -> VM narrows width to 5.
    let fake_docker = write_fake_docker(script_dir.path(), "#!/bin/sh\necho '4294967296 linux'\n");
    let docker_str = fake_docker.to_string_lossy().into_owned();
    let e = Env::new_with_env(
        "cmempw-ev",
        &["--pool", "8", "--reserve", "0"],
        &[("NICELY_TEST_DOCKER", &docker_str)],
    );

    let out = e
        .nicely(&[
            "--cpus",
            "1..8",
            "--mem",
            "200M",
            "--container-mem",
            "300M",
            "--container-mem-per-worker",
            "500M",
            "--key",
            "cmempw-vm-narrow",
            "--",
            "echo",
            "{cpus}",
            "{mem}",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "5 200");

    let t = e.task("cmempw-vm-narrow");
    assert_eq!(t["width"], 5, "{t}");
    assert_eq!(t["mem_mb"], 200, "{t}");
    assert_eq!(t["container_mem_mb"], 300, "{t}");
    assert_eq!(t["container_mem_per_worker_mb"], 500, "{t}");
    assert_eq!(t["container_mem_host_mb"], 0, "{t}");
    assert_eq!(t["container_mem_vm_mb"], 2800, "{t}");

    // Replay the monthly events log (`--events`) and verify it carries the per-worker term cleanly.
    let events_file = fs::read_dir(e.dir.join("nicely"))
        .unwrap()
        .flatten()
        .map(|ent| ent.path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("events-") && n.ends_with(".jsonl"))
        })
        .expect("events file");
    let replay_ev = Command::new(NICELY)
        .args(["replay"])
        .arg(&events_file)
        .arg("--events")
        .output()
        .unwrap();
    assert!(
        replay_ev.status.success(),
        "events replay failed: {}",
        String::from_utf8_lossy(&replay_ev.stderr)
    );
    let rep_ev: serde_json::Value = serde_json::from_slice(&replay_ev.stdout).unwrap();
    assert_eq!(rep_ev["deterministic"], true, "{rep_ev}");
    assert_eq!(
        rep_ev["invariant_violations"].as_array().map(Vec::len),
        Some(0),
        "{rep_ev}"
    );

    // Replay the native input trace (`inputs-*.jsonl`) as well.
    let inputs_file = fs::read_dir(e.dir.join("nicely"))
        .unwrap()
        .flatten()
        .map(|ent| ent.path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("inputs-") && n.ends_with(".jsonl"))
        })
        .expect("inputs trace file");
    let replay_in = Command::new(NICELY)
        .args(["replay"])
        .arg(&inputs_file)
        .output()
        .unwrap();
    assert!(
        replay_in.status.success(),
        "inputs replay failed: {}",
        String::from_utf8_lossy(&replay_in.stderr)
    );
    let rep_in: serde_json::Value = serde_json::from_slice(&replay_in.stdout).unwrap();
    assert_eq!(rep_in["deterministic"], true, "{rep_in}");
    assert_eq!(
        rep_in["invariant_violations"].as_array().map(Vec::len),
        Some(0),
        "{rep_in}"
    );
}

#[cfg(target_os = "linux")]
fn linux_has_user_slice_memory_stat() -> bool {
    let uid = unsafe { libc::getuid() };
    let subtree = format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/cgroup.subtree_control"
    );
    let delegated =
        fs::read_to_string(&subtree).is_ok_and(|s| s.split_whitespace().any(|c| c == "memory"));
    if !delegated {
        return false;
    }
    let has_tool = |name: &str| {
        Command::new(name)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    };
    has_tool("systemd-run") && has_tool("busctl") && has_tool("python3")
}

#[cfg(target_os = "linux")]
fn find_non_tmpfs_dir(preferred: &std::path::Path) -> Option<PathBuf> {
    const TMPFS_MAGIC: i64 = 0x01021994;
    let is_disk = |dir: &std::path::Path| -> bool {
        let Ok(cpath) = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes()) else {
            return false;
        };
        let mut st: libc::statfs = unsafe { std::mem::zeroed() };
        unsafe {
            libc::statfs(cpath.as_ptr(), &raw mut st) == 0 && (st.f_type as i64) != TMPFS_MAGIC
        }
    };
    for cand in [preferred, std::path::Path::new("/var/tmp")] {
        if cand.is_dir() && is_disk(cand) {
            return Some(cand.to_path_buf());
        }
    }
    None
}

#[cfg(target_os = "linux")]
#[test]
fn linux_slice_nonreclaimable_tracks_anon_shmem_and_in_slice_work_while_excluding_page_cache() {
    if !linux_has_user_slice_memory_stat() {
        // Written past libtest's capture so the skip shows in a normal `cargo test` run.
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "SKIPPED linux_slice_nonreclaimable_tracks_anon_shmem_and_in_slice_work_while_excluding_page_cache: \
             systemd user slice memory controller delegation unavailable"
        );
        return;
    }

    let e = Env::new("slicenr", &["--pool", "4", "--mem-budget", "8000"]);
    // 0. Idle on a delegated host: governed slice memory reads 0, not absent.
    until(20, "idle mem_ours_nonreclaimable_mb == 0", || {
        e.status()["mem_ours_nonreclaimable_mb"] == 0
    });
    let wait_running = |e: &Env, key: &str, pred: &dyn Fn(&serde_json::Value) -> bool| {
        until(20, &format!("running task {key} sample"), || {
            let st = e.status();
            st["running"]
                .as_array()
                .and_then(|arr| arr.iter().find(|t| t["task"] == key))
                .is_some_and(pred)
        });
    };

    // 1. Anon allocation (80 MiB): shows up in live status, 1 s inputs trace, and task peak.
    let stop_anon = e.dir.join("stop-anon");
    let mut c_anon = e
        .nicely(&[
            "--cpus",
            "1",
            "--key",
            "anon-alloc",
            "--",
            "python3",
            "-c",
            "import os, sys, time\n\
             b = bytearray(80 * 1024 * 1024)\n\
             for i in range(0, len(b), 4096): b[i] = 1\n\
             while not os.path.exists(sys.argv[1]): time.sleep(0.05)\n",
            stop_anon.to_str().unwrap(),
        ])
        .env("NICELY_CGROUP", "1")
        .spawn()
        .unwrap();
    wait_running(&e, "anon-alloc", &|t| {
        t["slice_nonreclaimable_current_mb"]
            .as_u64()
            .is_some_and(|mb| mb >= 60)
    });
    let st_anon = e.status();
    assert!(
        st_anon["mem_ours_nonreclaimable_mb"]
            .as_u64()
            .is_some_and(|mb| mb >= 60),
        "expected mem_ours_nonreclaimable_mb >= 60 while anon task runs: {st_anon}"
    );
    fs::write(&stop_anon, b"go").unwrap();
    assert!(c_anon.wait().unwrap().success());
    let rec_anon = e.task("anon-alloc");
    let anon_nr_peak = rec_anon["slice_nonreclaimable_peak_mb"]
        .as_u64()
        .unwrap_or_else(|| {
            panic!("expected slice_nonreclaimable_peak_mb on anon task: {rec_anon}")
        });
    assert!(
        anon_nr_peak >= 60,
        "expected slice_nonreclaimable_peak_mb >= 60 for 80 MiB anon task, got {anon_nr_peak}: {rec_anon}"
    );
    let anon_total_peak = rec_anon["peak_mb"].as_u64().unwrap();
    assert!(
        anon_total_peak + 4 >= anon_nr_peak,
        "peak_mb ({anon_total_peak}) should be at least slice_nonreclaimable_peak_mb ({anon_nr_peak})"
    );

    // 2. Shared anonymous / shmem allocation (64 MiB): counted in cgroup `file` rather than `anon`,
    //    yet still non-reclaimable under MemorySwapMax=0 and therefore included.
    let stop_shmem = e.dir.join("stop-shmem");
    let mut c_shmem = e
        .nicely(&[
            "--cpus",
            "1",
            "--key",
            "shmem-alloc",
            "--",
            "python3",
            "-c",
            "import mmap, os, sys, time\n\
             n = 64 * 1024 * 1024\n\
             m = mmap.mmap(-1, n, flags=mmap.MAP_SHARED | mmap.MAP_ANONYMOUS)\n\
             chunk = b'\\x01' * (1024 * 1024)\n\
             for off in range(0, n, len(chunk)): m[off:off+len(chunk)] = chunk\n\
             while not os.path.exists(sys.argv[1]): time.sleep(0.05)\n",
            stop_shmem.to_str().unwrap(),
        ])
        .env("NICELY_CGROUP", "1")
        .spawn()
        .unwrap();
    wait_running(&e, "shmem-alloc", &|t| {
        t["slice_nonreclaimable_current_mb"]
            .as_u64()
            .is_some_and(|mb| mb >= 48)
    });
    fs::write(&stop_shmem, b"go").unwrap();
    assert!(c_shmem.wait().unwrap().success());
    let rec_shmem = e.task("shmem-alloc");
    let shmem_nr_peak = rec_shmem["slice_nonreclaimable_peak_mb"]
        .as_u64()
        .unwrap_or_else(|| {
            panic!("expected slice_nonreclaimable_peak_mb on shmem task: {rec_shmem}")
        });
    assert!(
        shmem_nr_peak >= 48,
        "expected slice_nonreclaimable_peak_mb >= 48 for 64 MiB shmem task, got {shmem_nr_peak}: {rec_shmem}"
    );

    // 3. In-slice sibling unit launched via $NICELY_CGROUP_PARENT (simulating an in-slice container
    //    outside CMD's /proc process tree): slice memory.stat catches it while /proc RSS misses it.
    let stop_sib = e.dir.join("stop-sib");
    let sib_script = e.dir.join("sib_alloc.py");
    fs::write(
        &sib_script,
        "import os, sys, time\n\
         b = bytearray(64 * 1024 * 1024)\n\
         for i in range(0, len(b), 4096): b[i] = 2\n\
         while not os.path.exists(sys.argv[1]): time.sleep(0.05)\n",
    )
    .unwrap();
    let mut c_sib = e
        .nicely(&[
            "--cpus",
            "1",
            "--key",
            "sibling-in-slice",
            "--",
            "sh",
            "-c",
            &format!(
                "DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/$(id -u)/bus \
                 exec systemd-run --user -q --wait --slice=\"$NICELY_CGROUP_PARENT\" -- \
                 python3 {} {}",
                sib_script.display(),
                stop_sib.display()
            ),
        ])
        .env("NICELY_CGROUP", "1")
        .spawn()
        .unwrap();
    wait_running(&e, "sibling-in-slice", &|t| {
        t["slice_nonreclaimable_current_mb"]
            .as_u64()
            .is_some_and(|mb| mb >= 48)
    });
    let st_sib = e.status();
    let sib_view = st_sib["running"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["task"] == "sibling-in-slice")
        .unwrap();
    let proc_rss_mb = sib_view["current_mb"].as_u64().unwrap_or(0);
    let slice_nr_mb = sib_view["slice_nonreclaimable_current_mb"]
        .as_u64()
        .unwrap();
    assert!(
        slice_nr_mb >= proc_rss_mb + 32,
        "expected slice_nonreclaimable_current_mb ({slice_nr_mb}) to capture in-slice sibling \
         beyond /proc RSS ({proc_rss_mb}): {sib_view}"
    );
    fs::write(&stop_sib, b"go").unwrap();
    assert!(c_sib.wait().unwrap().success());
    let rec_sib = e.task("sibling-in-slice");
    assert!(
        rec_sib["slice_nonreclaimable_peak_mb"]
            .as_u64()
            .is_some_and(|mb| mb >= 48),
        "expected slice_nonreclaimable_peak_mb >= 48 for sibling-in-slice: {rec_sib}"
    );

    // 4. Page cache read/write on a non-tmpfs filesystem (96 MiB): inflates memory.peak (peak_mb)
    //    but must NOT inflate slice_nonreclaimable_peak_mb.
    if let Some(disk_dir) = find_non_tmpfs_dir(&e.dir) {
        let cache_file = disk_dir.join(format!("nicely-pagecache-{}.bin", std::process::id()));
        let stop_cache = e.dir.join("stop-cache");
        let ready_cache = e.dir.join("ready-cache");
        let mut c_cache = e
            .nicely(&[
                "--cpus",
                "1",
                "--key",
                "pagecache-io",
                "--",
                "python3",
                "-c",
                concat!(
                    "import os, sys, time\n",
                    "path, ready, stop = sys.argv[1], sys.argv[2], sys.argv[3]\n",
                    "buf = bytes(range(256)) * 4096\n",
                    "with open(path, 'wb') as f:\n",
                    "    for _ in range(96): f.write(buf)\n",
                    "    f.flush()\n",
                    "with open(path, 'rb') as f:\n",
                    "    while f.read(1024 * 1024): pass\n",
                    "open(ready, 'w').write('ok')\n",
                    "while not os.path.exists(stop): time.sleep(0.05)\n",
                ),
                cache_file.to_str().unwrap(),
                ready_cache.to_str().unwrap(),
                stop_cache.to_str().unwrap(),
            ])
            .env("NICELY_CGROUP", "1")
            .spawn()
            .unwrap();
        until(20, "pagecache task populated file cache", || {
            ready_cache.exists()
        });
        wait_running(&e, "pagecache-io", &|t| {
            t["slice_nonreclaimable_current_mb"].is_u64()
        });
        fs::write(&stop_cache, b"go").unwrap();
        let cache_ok = c_cache.wait().unwrap().success();
        let _ = fs::remove_file(&cache_file);
        assert!(cache_ok);
        let rec_cache = e.task("pagecache-io");
        let cache_total_peak = rec_cache["peak_mb"].as_u64().unwrap();
        let cache_nr_peak = rec_cache["slice_nonreclaimable_peak_mb"]
            .as_u64()
            .unwrap_or_else(|| {
                panic!("expected slice_nonreclaimable_peak_mb on pagecache task: {rec_cache}")
            });
        assert!(
            cache_total_peak >= 70,
            "expected 96 MiB file I/O to charge page cache to memory.peak (got {cache_total_peak}): {rec_cache}"
        );
        assert!(
            cache_nr_peak + 40 <= cache_total_peak,
            "page cache must not count as non-reclaimable: slice_nonreclaimable_peak_mb={cache_nr_peak} vs peak_mb={cache_total_peak}: {rec_cache}"
        );
    }

    // 5. Unsliced task (NICELY_CGROUP=0): slice_nonreclaimable fields must be omitted, never 0.
    let stop_nocg = e.dir.join("stop-nocg");
    let mut c_nocg = e
        .nicely(&[
            "--cpus",
            "1",
            "--key",
            "unsliced-task",
            "--",
            "python3",
            "-c",
            "import os, sys, time\n\
             b = bytearray(32 * 1024 * 1024)\n\
             for i in range(0, len(b), 4096): b[i] = 3\n\
             while not os.path.exists(sys.argv[1]): time.sleep(0.05)\n",
            stop_nocg.to_str().unwrap(),
        ])
        .env("NICELY_CGROUP", "0")
        .spawn()
        .unwrap();
    wait_running(&e, "unsliced-task", &|t| t["current_mb"].is_u64());
    let st_nocg = e.status();
    let nocg_view = st_nocg["running"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["task"] == "unsliced-task")
        .unwrap();
    assert!(
        st_nocg.get("mem_ours_nonreclaimable_mb").is_none(),
        "a running unsliced task must leave the slice memory total absent, not undercounted: {st_nocg}"
    );
    assert!(
        nocg_view.get("slice_nonreclaimable_current_mb").is_none(),
        "unsliced task must omit slice_nonreclaimable_current_mb: {nocg_view}"
    );
    assert!(
        nocg_view.get("slice_nonreclaimable_peak_mb").is_none(),
        "unsliced task must omit slice_nonreclaimable_peak_mb: {nocg_view}"
    );
    fs::write(&stop_nocg, b"go").unwrap();
    assert!(c_nocg.wait().unwrap().success());
    let rec_nocg = e.task("unsliced-task");
    assert!(
        rec_nocg.get("slice_nonreclaimable_peak_mb").is_none(),
        "unsliced task record must omit slice_nonreclaimable_peak_mb: {rec_nocg}"
    );

    // 6. Verify 1 s inputs-*.jsonl contains slice_nonreclaimable_kb for the sliced tasks
    //    and replays deterministically with zero invariant violations.
    let inputs_file = fs::read_dir(e.dir.join("nicely"))
        .unwrap()
        .flatten()
        .map(|ent| ent.path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("inputs-") && n.ends_with(".jsonl"))
        })
        .expect("inputs trace file");
    let mut saw_high_kb = false;
    for line in fs::read_to_string(&inputs_file).unwrap().lines() {
        let v: serde_json::Value = serde_json::from_str(line).unwrap();
        if v["kind"]["type"] == "sampled"
            && let Some(roots) = v["kind"]["sample"]["per_root"].as_array()
        {
            for r in roots {
                if r["slice_nonreclaimable_kb"]
                    .as_u64()
                    .is_some_and(|kb| kb >= 60 * 1024)
                {
                    saw_high_kb = true;
                }
            }
        }
    }
    assert!(
        saw_high_kb,
        "expected 1 s inputs trace to record slice_nonreclaimable_kb >= 60 MiB"
    );

    let replay_in = Command::new(NICELY)
        .args(["replay"])
        .arg(&inputs_file)
        .output()
        .unwrap();
    assert!(
        replay_in.status.success(),
        "inputs replay failed: {}",
        String::from_utf8_lossy(&replay_in.stderr)
    );
    let rep_in: serde_json::Value = serde_json::from_slice(&replay_in.stdout).unwrap();
    assert_eq!(rep_in["deterministic"], true, "{rep_in}");
    assert_eq!(
        rep_in["invariant_violations"].as_array().map(Vec::len),
        Some(0),
        "{rep_in}"
    );
}

/// `nicely ARGS` run as this user in a mount namespace where this user's systemd bus is hidden,
/// as in a container or a headless session without a user manager. `None` when `sudo -n
/// unshare --mount` is unavailable (required in CI); once the namespace is up, whatever nicely
/// does is returned.
#[cfg(target_os = "linux")]
fn nicely_without_user_bus(e: &Env, args: &[&str]) -> Option<std::process::Output> {
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    let env = [
        ("PATH", std::env::var("PATH").unwrap_or_default()),
        ("NICELY", "1".into()),
        ("XDG_CONFIG_HOME", "/nonexistent".into()),
        ("NICELY_SOCK", e.dir.join("s").display().to_string()),
        ("XDG_RUNTIME_DIR", e.dir.display().to_string()),
        ("XDG_STATE_HOME", e.dir.display().to_string()),
        ("NICELY_TEST_MACHINE", MACHINE.into()),
    ];
    let ns_up = e.dir.join("ns-up");
    let _ = fs::remove_file(&ns_up);
    let out = Command::new("sudo")
        .args(["-n", "unshare", "--mount", "sh", "-c"])
        .arg(r#"mount -t tmpfs tmpfs "$0" && touch ns-up && exec "$@""#)
        .arg(format!("/run/user/{uid}"))
        .args([
            "setpriv",
            &format!("--reuid={uid}"),
            &format!("--regid={gid}"),
        ])
        .args(["--clear-groups", "--", "env", "-i"])
        .args(env.iter().map(|(k, v)| format!("{k}={v}")))
        .arg(NICELY)
        .args(args)
        .current_dir(&e.dir)
        .output();
    // No `sudo`, or `sudo` or `unshare` refused: the namespace never came up.
    if !ns_up.exists() {
        assert!(
            std::env::var_os("CI").is_none(),
            "CI must run it: `sudo -n unshare --mount` failed: {out:?}"
        );
        return None;
    }
    Some(out.unwrap())
}

/// A request's stderr lines.
#[cfg(target_os = "linux")]
fn stderr_lines(out: &std::process::Output) -> Vec<String> {
    String::from_utf8_lossy(&out.stderr)
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(String::from)
        .collect()
}

#[cfg(target_os = "linux")]
#[test]
fn a_task_without_a_systemd_scope_runs_says_why_once_and_is_marked_unscoped() {
    // Without a systemd user manager the kernel can't hold a task to its grant. The task still
    // asks the server and runs at its grant, warns once (unless NICELY_CGROUP=0 asked for this),
    // and shows as unscoped while it runs and in its record.
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let e = Env::new("unscoped", &["--pool", "4", "--status-http", &addr]);
    fn run(key: &str) -> [&str; 8] {
        ["--cpus", "1", "--key", key, "--", "sh", "-c", "touch ran"]
    }

    // 1. No systemd-run on PATH.
    let bin = e.dir.join("bin");
    fs::create_dir_all(&bin).unwrap();
    std::os::unix::fs::symlink("/bin/sh", bin.join("sh")).unwrap();
    std::os::unix::fs::symlink("/usr/bin/touch", bin.join("touch")).unwrap();
    let out = e
        .nicely(&run("no-systemd-run"))
        .env("NICELY_CGROUP", "1")
        .env("PATH", &bin)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(stderr_lines(&out).len(), 1, "one warning: {out:?}");
    assert_eq!(e.task("no-systemd-run")["unscoped"], true);
    let mut ran_unscoped = 1;

    // 2. systemd-run, but no user bus.
    let _ = fs::remove_file(e.dir.join("ran"));
    if let Some(out) = nicely_without_user_bus(&e, &run("no-user-bus")) {
        assert!(out.status.success(), "{out:?}");
        assert!(e.dir.join("ran").exists(), "the task ran: {out:?}");
        assert_eq!(stderr_lines(&out).len(), 1, "one warning: {out:?}");
        assert_eq!(e.task("no-user-bus")["unscoped"], true);
        ran_unscoped += 1;
    } else {
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "SKIPPED the no-user-bus case: `sudo -n unshare --mount` is unavailable"
        );
    }

    // 3. NICELY_CGROUP=0 asks for it: no warning, still marked, here while it runs too.
    let go = e.dir.join("go");
    let held = e
        .nicely(&[
            "--cpus",
            "1",
            "--key",
            "cgroup-off",
            "--",
            "sh",
            "-c",
            "while [ ! -e go ]; do sleep 0.02; done",
        ])
        .env("NICELY_CGROUP", "0")
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    until(20, "cgroup-off runs", || {
        e.status()["running"]
            .as_array()
            .is_some_and(|r| r.iter().any(|t| t["task"] == "cgroup-off"))
    });
    let running = e.status()["running"].as_array().unwrap().clone();
    let t = running.iter().find(|t| t["task"] == "cgroup-off").unwrap();
    assert_eq!(t["unscoped"], true, "{t}");
    let http = http_status(&addr);
    assert_eq!(http["running_unscoped"], 1, "{http}");
    ran_unscoped += 1;
    // Every unscoped task since the server started, not only the one running now.
    assert_eq!(http["unscoped_total"], ran_unscoped, "{http}");
    fs::write(&go, "").unwrap();
    let out = held.wait_with_output().unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(stderr_lines(&out).is_empty(), "no warning: {out:?}");
    assert_eq!(e.task("cgroup-off")["unscoped"], true);
    assert_eq!(http_status(&addr)["unscoped_total"], ran_unscoped);
    assert_eq!(e.status()["unscoped_total"], ran_unscoped);

    // 4. With a user manager the task has its scope and isn't marked.
    let uid = unsafe { libc::getuid() };
    if std::path::Path::new(&format!("/run/user/{uid}/bus")).exists() {
        let out = e
            .nicely(&run("scoped"))
            .env("NICELY_CGROUP", "1")
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        assert!(e.task("scoped").get("unscoped").is_none());
        assert_eq!(http_status(&addr)["unscoped_total"], ran_unscoped);
    }
}

#[test]
fn a_server_that_requires_a_scope_refuses_a_top_level_jobserver_lease() {
    let e = Env::new_with_env(
        "reqscope-lease",
        &["--pool", "4"],
        &[("NICELY_REQUIRE_SCOPE", "1")],
    );
    let out = e
        .nicely(&["run", "-n", "1", "--", "sh", "-c", "touch ran"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(69), "{out:?}");
    assert!(!e.dir.join("ran").exists(), "nothing ran: {out:?}");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("require_scope"), "names the setting: {err}");
}

#[cfg(target_os = "linux")]
#[test]
fn a_server_that_requires_a_scope_refuses_a_task_it_cannot_scope_and_nothing_runs() {
    // Only the server's config sets `require_scope`; the client's environment and config don't.
    // Every wrapper passes its request to the server, so the server's setting binds.
    let cfg = PathBuf::from("/tmp").join(format!("ne-reqscope-cfg-{}", std::process::id()));
    fs::create_dir_all(cfg.join("nicely")).unwrap();
    fs::write(cfg.join("nicely/config.toml"), "require_scope = true\n").unwrap();
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let cfg_home = cfg.to_string_lossy().into_owned();
    let e = Env::new_with_env(
        "reqscope",
        &["--pool", "4", "--status-http", &addr],
        &[("XDG_CONFIG_HOME", &cfg_home)],
    );
    fn run(key: &str) -> [&str; 8] {
        ["--cpus", "1", "--key", key, "--", "sh", "-c", "touch ran"]
    }
    let refused = |out: &std::process::Output, key: &str, why: &str| {
        assert!(!out.status.success(), "{key}: {out:?}");
        assert!(!e.dir.join("ran").exists(), "{key}: nothing ran: {out:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(why), "{key}: names why ({why}): {err}");
        let t = e.task(key);
        assert_eq!(
            (t["ran"].clone(), t["unscoped"].clone()),
            (false.into(), true.into()),
            "{t}"
        );
    };

    // 1. Scopes turned off in the task's environment.
    let out = e.nicely(&run("cgroup-off")).output().unwrap();
    refused(&out, "cgroup-off", "NICELY_CGROUP=0");

    // 2. No systemd-run on PATH.
    let bin = e.dir.join("bin");
    fs::create_dir_all(&bin).unwrap();
    std::os::unix::fs::symlink("/bin/sh", bin.join("sh")).unwrap();
    std::os::unix::fs::symlink("/usr/bin/touch", bin.join("touch")).unwrap();
    let out = e
        .nicely(&run("no-systemd-run"))
        .env("NICELY_CGROUP", "1")
        .env("PATH", &bin)
        .output()
        .unwrap();
    refused(&out, "no-systemd-run", "systemd-run is not on PATH");

    // 3. A wrapper from another executable, as another version would be, hands off and is refused.
    let other = e.dir.join("other-nicely");
    assert!(
        Command::new("cp")
            .arg(NICELY)
            .arg(&other)
            .status()
            .unwrap()
            .success()
    );
    // The same arguments and environment, from another binary.
    let c = e.nicely(&run("handed-off"));
    // Only what `Env::nicely` sets: nothing ambient (a NICELY_PARENT from a wrapper running the
    // tests would make this a nested task of that wrapper).
    let out = Command::new(&other)
        .args(c.get_args())
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .envs(c.get_envs().filter_map(|(k, v)| v.map(|v| (k, v))))
        .current_dir(&e.dir)
        .output()
        .unwrap();
    refused(&out, "handed-off", "NICELY_CGROUP=0");

    assert_eq!(http_status(&addr)["unscoped_total"], 0, "none ran");
    assert_eq!(e.status()["unscoped_total"], 0);
    let _ = fs::remove_dir_all(&cfg);
}

/// `GET /v1/status` from a server's `--status-http` listener.
fn http_status(addr: &str) -> serde_json::Value {
    use std::io::Read;
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.write_all(b"GET /v1/status HTTP/1.0\r\n\r\n").unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let body = resp.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    serde_json::from_str(body).unwrap_or_default()
}

/// A client that isn't nicely. It sends a hand-written `enforce=cgroup` WANT; once granted it
/// creates the file `granted` and runs `CHILD` outside any scope, then keeps the grant `HOLD`
/// seconds and exits. `CHILD` is one of:
/// - `sleep`: a long sleep in a process group of its own, its pid written to `child.pid`;
/// - `true`: a command that exits at once;
/// - `teardown`: `true`, then the line `CMD_ENDED`, then the long sleep for `HOLD` seconds, the
///   way a wrapper runs systemctl after its command. It leaves `helper.alive` if the sleep was
///   still running at the end.
#[cfg(target_os = "linux")]
const HAND_CLIENT: &str = r#"
import os, socket, subprocess, sys, time
sock, key, child, hold = sys.argv[1], sys.argv[2], sys.argv[3], float(sys.argv[4])
s = socket.socket(socket.AF_UNIX)
s.connect(sock)
s.sendall(f"WANT 1 1 0 0 gate 0 hand-{os.getpid()} task={key} run=hand pid={os.getpid()} enforce=cgroup wait=1 proto=1\n".encode())
f = s.makefile()
while True:
    line = f.readline()
    if not line or line.startswith("GRANT"):
        break
if not line:
    sys.exit(3)
open("granted", "w").close()
if child == "sleep":
    p = subprocess.Popen(["sleep", "60"], start_new_session=True)
    with open("child.pid.tmp", "w") as out:
        out.write(str(p.pid))
    os.rename("child.pid.tmp", "child.pid")
    p.wait()
elif child == "teardown":
    subprocess.run(["true"])
    s.sendall(b"CMD_ENDED\n")
    p = subprocess.Popen(["sleep", "60"], start_new_session=True)
    time.sleep(hold)
    if p.poll() is None:
        open("helper.alive", "w").close()
    p.kill()
    p.wait()
    sys.exit(0)
else:
    subprocess.run(["true"])
time.sleep(hold)
"#;

#[cfg(target_os = "linux")]
fn hand_client(e: &Env, key: &str, child: &str, hold: &str) -> std::process::Child {
    Command::new("python3")
        .args(["-c", HAND_CLIENT])
        .arg(e.dir.join("s"))
        .args([key, child, hold])
        .current_dir(&e.dir)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .spawn()
        .unwrap()
}

#[cfg(target_os = "linux")]
fn alive(pid: i32) -> bool {
    unsafe { libc::kill(pid, 0) == 0 }
}

#[cfg(target_os = "linux")]
#[test]
fn a_hand_written_cgroup_want_whose_child_runs_outside_its_scope_is_killed_after_the_grace() {
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let e = Env::new_with_env(
        "scope-kill",
        &["--pool", "4", "--status-http", &addr],
        &[
            ("NICELY_REQUIRE_SCOPE", "1"),
            ("NICELY_TEST_SCOPE_GRACE_MS", "1500"),
        ],
    );
    let mut client = hand_client(&e, "hand-outside", "sleep", "0");
    until(20, "the client's child runs", || {
        e.dir.join("child.pid").exists()
    });
    let child: i32 = fs::read_to_string(e.dir.join("child.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(alive(child));
    // Killed once the grace is past: well before its own 60 s.
    until(20, "the child outside the scope is killed", || {
        !alive(child)
    });
    assert!(client.wait().unwrap().success());
    let t = e.task("hand-outside");
    assert_eq!(
        (&t["unscoped"], &t["scope_violation"]),
        (&true.into(), &true.into()),
        "{t}"
    );
    assert!(t.get("scope_unconfirmed").is_none(), "{t}");
    assert_eq!(http_status(&addr)["unscoped_total"], 1);
    assert_eq!(e.status()["unscoped_total"], 1);
    assert_eq!(http_status(&addr)["scope_unconfirmed_total"], 0);
}

#[cfg(target_os = "linux")]
#[test]
fn what_runs_outside_the_scope_after_cmd_ended_is_never_killed() {
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let e = Env::new_with_env(
        "scope-teardown",
        &["--pool", "4", "--status-http", &addr],
        &[
            ("NICELY_REQUIRE_SCOPE", "1"),
            ("NICELY_TEST_SCOPE_GRACE_MS", "500"),
        ],
    );
    // Its helper runs outside the scope for 4 s, well past the grace and over several samples.
    let mut client = hand_client(&e, "hand-teardown", "teardown", "4");
    assert!(client.wait().unwrap().success());
    assert!(
        e.dir.join("helper.alive").exists(),
        "the helper was never killed"
    );
    let t = e.task("hand-teardown");
    assert_eq!(t["ran"], true, "{t}");
    assert_eq!(t["scope_unconfirmed"], true, "{t}");
    assert!(
        t.get("scope_violation").is_none() && t.get("unscoped").is_none(),
        "{t}"
    );
    assert_eq!(http_status(&addr)["unscoped_total"], 0);
    assert_eq!(http_status(&addr)["scope_unconfirmed_total"], 1);
}

#[cfg(target_os = "linux")]
#[test]
fn a_task_that_ends_before_its_scope_is_seen_is_recorded_unconfirmed_and_counted() {
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let e = Env::new_with_env(
        "scope-short",
        &["--pool", "4", "--status-http", &addr],
        &[
            ("NICELY_REQUIRE_SCOPE", "1"),
            ("NICELY_TEST_SCOPE_GRACE_MS", "500"),
        ],
    );
    assert_eq!(http_status(&addr)["scope_unconfirmed_total"], 0);
    // Its child exits at once; it then holds the grant past the grace, with no child, and is
    // never shot.
    let mut client = hand_client(&e, "hand-short", "true", "1.5");
    assert!(client.wait().unwrap().success());
    let t = e.task("hand-short");
    assert_eq!(t["ran"], true, "{t}");
    assert_eq!(t["scope_unconfirmed"], true, "{t}");
    assert!(t.get("scope_violation").is_none(), "{t}");
    assert_eq!(http_status(&addr)["scope_unconfirmed_total"], 1);
}

#[cfg(target_os = "linux")]
#[test]
fn a_leaked_nicely_parent_naming_the_server_is_refused_and_nothing_runs() {
    let e = Env::new_with_env(
        "scope-leak",
        &["--pool", "4"],
        &[("NICELY_REQUIRE_SCOPE", "1")],
    );
    // A wrapper that believes it is nested asks the server directly, without a scope of its own.
    let out = e
        .nicely(&[
            "--cpus",
            "1",
            "--key",
            "leaked",
            "--",
            "sh",
            "-c",
            "touch ran",
        ])
        .env("NICELY_PARENT", e.dir.join("s"))
        .output()
        .unwrap();
    assert!(!out.status.success(), "{out:?}");
    assert!(!e.dir.join("ran").exists(), "nothing ran: {out:?}");
    assert_eq!(e.task("leaked")["ran"], false);
}

#[cfg(target_os = "linux")]
#[test]
fn with_a_user_manager_a_scoped_task_and_its_nested_task_run_confirmed() {
    let uid = unsafe { libc::getuid() };
    if !std::path::Path::new(&format!("/run/user/{uid}/bus")).exists() {
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "SKIPPED: no systemd user bus at /run/user/{uid}/bus to make a scope with"
        );
        return;
    }
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let e = Env::new_with_env(
        "scope-real",
        &["--pool", "4", "--status-http", &addr],
        &[("NICELY_REQUIRE_SCOPE", "1")],
    );
    // Long enough to be seen in its scope by a 1 s sample.
    let out = e
        .nicely(&[
            "--cpus",
            "2",
            "--key",
            "scoped-outer",
            "--",
            "sh",
            "-c",
            &format!(
                "sleep 3; {NICELY} --cpus 1 --key scoped-inner -- touch ran; \
                 {NICELY} run -n 1 -- touch leased"
            ),
        ])
        .env("NICELY_CGROUP", "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(e.dir.join("ran").exists());
    // A lease inside the scoped task lives in its scope.
    assert!(e.dir.join("leased").exists());
    let outer = e.task("scoped-outer");
    assert!(outer.get("scope_unconfirmed").is_none(), "{outer}");
    assert!(outer.get("unscoped").is_none(), "{outer}");
    assert_eq!(e.task("scoped-inner")["ran"], true);
    assert_eq!(http_status(&addr)["scope_unconfirmed_total"], 0);
}

#[test]
fn require_scope_is_reported_in_the_event_log_status_json_and_http_status() {
    for (tag, value, on) in [("rs-on", "yes", true), ("rs-off", "false", false)] {
        let addr = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .to_string();
        let e = Env::new_with_env(
            tag,
            &["--pool", "4", "--status-http", &addr],
            &[("NICELY_REQUIRE_SCOPE", value)],
        );
        until(30, "server_start", || !e.records("server_start").is_empty());
        assert_eq!(e.records("server_start")[0]["require_scope"], on, "{value}");
        assert_eq!(e.status()["require_scope"], on, "{value}");
        assert_eq!(http_status(&addr)["require_scope"], on, "{value}");
    }
}

#[test]
fn require_scope_in_the_system_config_is_honoured_and_a_broken_one_stops_the_server() {
    let dir = PathBuf::from("/tmp").join(format!("ne-rs-sys-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let sys = dir.join("system.toml");
    let sock = dir.join("s");
    // System mode: the system config names the socket.
    let serve = || {
        let mut c = serve_cmd(&dir, &["--no-feedback", "--pool", "2", "--supervised"]);
        c.env("NICELY_TEST_SYSTEM_CONFIG", &sys)
            .env_remove("NICELY_SOCK")
            .stderr(std::process::Stdio::piped());
        c
    };
    fs::write(
        &sys,
        format!("socket = \"{}\"\nrequire_scope = true\n", sock.display()),
    )
    .unwrap();
    let mut server = serve().spawn().unwrap();
    until(10, "the server listens", || sock.exists());
    let out = Command::new(NICELY)
        .args(["status", "--json"])
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("NICELY_TEST_SYSTEM_CONFIG", &sys)
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .output()
        .unwrap();
    let _ = server.kill();
    let _ = server.wait();
    let status: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap_or_default();
    assert_eq!(status["require_scope"], true, "{out:?}");
    // A system config that doesn't parse stops a supervised server, naming it.
    let _ = fs::remove_file(&sock);
    fs::write(
        &sys,
        format!("socket = \"{}\"\nrequire_scope = tru\n", sock.display()),
    )
    .unwrap();
    let out = serve().output().unwrap();
    assert_eq!(out.status.code(), Some(64), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("system.toml"),
        "{out:?}"
    );
    assert!(!sock.exists(), "never listened");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn check_config_runs_the_servers_config_checks_and_starts_nothing() {
    let dir = PathBuf::from("/tmp").join(format!("ne-check-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("cfg/nicely")).unwrap();
    let check = |env: &[(&str, &str)]| {
        let mut c = serve_cmd(&dir, &["--supervised", "--check-config"]);
        c.env("XDG_CONFIG_HOME", dir.join("cfg"));
        for (k, v) in env {
            c.env(k, v);
        }
        c.output().unwrap()
    };
    let cfg = dir.join("cfg/nicely/config.toml");
    fs::write(&cfg, "supervised = true\nrequire_scope = true\n").unwrap();
    let ok = check(&[]);
    assert_eq!(ok.status.code(), Some(0), "{ok:?}");
    fs::write(&cfg, "require_scope = tru\n").unwrap();
    let bad = check(&[]);
    assert_eq!(bad.status.code(), Some(64), "{bad:?}");
    assert!(
        String::from_utf8_lossy(&bad.stderr).contains("config.toml"),
        "{bad:?}"
    );
    fs::write(&cfg, "").unwrap();
    let env = check(&[("NICELY_REQUIRE_SCOPE", "")]);
    assert_eq!(
        env.status.code(),
        Some(64),
        "an empty value is unclear too: {env:?}"
    );
    // It agrees with `serve` on every check made before binding, not only the config files.
    for args in [
        &["--status-http", "0.0.0.0:9448"][..],
        &["--no-feedback", "--baseline", "1"][..],
        &["--pool", "0"][..],
    ] {
        let flagged = serve_cmd(&dir, &["--supervised", "--check-config"])
            .args(args)
            .env("XDG_CONFIG_HOME", dir.join("cfg"))
            .output()
            .unwrap();
        let served = serve_cmd(&dir, &["--supervised"])
            .args(args)
            .env("XDG_CONFIG_HOME", dir.join("cfg"))
            .output()
            .unwrap();
        assert_eq!(
            flagged.status.code(),
            served.status.code(),
            "{args:?}: {flagged:?}"
        );
        assert_ne!(flagged.status.code(), Some(0), "{args:?}");
    }
    // Nothing listened, nothing was recorded.
    assert!(!dir.join("s").exists());
    assert!(!dir.join("nicely").exists());
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(not(target_os = "linux"))]
#[test]
fn require_scope_on_a_host_that_cannot_scope_refuses_every_task_and_says_why() {
    let e = Env::new_with_env(
        "rs-noscope",
        &["--pool", "4"],
        &[("NICELY_REQUIRE_SCOPE", "1")],
    );
    let out = e
        .nicely(&["--cpus", "1", "--key", "k", "--", "sh", "-c", "touch ran"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(69), "{out:?}");
    assert!(!e.dir.join("ran").exists());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("require_scope"), "{err}");
    assert_eq!(e.task("k")["ran"], false);
}

#[test]
fn an_unclear_nicely_require_scope_stops_the_server_from_starting() {
    let dir = PathBuf::from("/tmp").join(format!("ne-rs-bad-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let out = serve_cmd(&dir, &["--no-feedback", "--pool", "2"])
        .env("NICELY_REQUIRE_SCOPE", "enabled")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(64), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("NICELY_REQUIRE_SCOPE"));
    assert!(!dir.join("s").exists(), "never listened");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_supervised_server_with_a_malformed_config_does_not_start() {
    let dir = PathBuf::from("/tmp").join(format!("ne-cfg-bad-{}", std::process::id()));
    fs::create_dir_all(dir.join("cfg/nicely")).unwrap();
    fs::write(dir.join("cfg/nicely/config.toml"), "require_scope = tru\n").unwrap();
    let serve = |supervised: bool| {
        let mut c = serve_cmd(&dir, &["--no-feedback", "--pool", "2"]);
        if supervised {
            c.arg("--supervised");
        }
        c.env("XDG_CONFIG_HOME", dir.join("cfg"))
            .stderr(std::process::Stdio::piped());
        c
    };
    let out = serve(true).output().unwrap();
    assert_eq!(out.status.code(), Some(64), "{out:?}");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("config.toml"), "names the file: {err}");
    assert!(!dir.join("s").exists(), "never listened");
    // An unsupervised server warns and runs on defaults.
    let mut server = serve(false).spawn().unwrap();
    until(10, "the unsupervised server listens", || {
        dir.join("s").exists()
    });
    let _ = server.kill();
    let _ = server.wait();
    let _ = fs::remove_dir_all(&dir);
}
