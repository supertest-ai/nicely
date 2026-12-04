//! End-to-end tests of `nicely --cpus ... -- cmd` against a real `nicely serve`.
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";
/// How long a test waits for a condition or a process before calling it hung. Only a hang guard:
/// no test depends on anything happening within a given time, so a loaded machine is just slower.
const GUARD: Duration = Duration::from_secs(30);

struct Env {
    dir: PathBuf,
    server: Child,
}

impl Env {
    /// A server with its own socket and runtime dir. Short paths: macOS sockets max out at 104 bytes.
    fn new(tag: &str, serve_args: &[&str]) -> Env {
        Env::with_runtime(tag, serve_args, ".")
    }

    /// A server whose runtime dir (its leases' fifos) is `runtime` under the test's dir.
    fn with_runtime(tag: &str, serve_args: &[&str], runtime: &str) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("lw-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let server = Command::new(NICELY)
            .arg("serve")
            .args(serve_args)
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", dir.join(runtime))
            .env("XDG_STATE_HOME", &dir) // the event record per test, not the user's
            .env("NICELY_LOG", dir.join("server.jsonl"))
            .env("NICELY_TEST_MACHINE", MACHINE)
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let e = Env { dir, server };
        wait_for(&e.dir.join("s"));
        fs::write(
            e.dir.join("hold"),
            // Runs until FILE exists in the test's dir, or the dir is gone (the test ended).
            "#!/bin/sh\nd=$(dirname \"$0\")\nwhile [ ! -e \"$d/${1:-go}\" ]; do [ -e \"$d/hold\" ] || exit 1; sleep 0.02; done\n",
        )
        .unwrap();
        Command::new("chmod")
            .args(["755", "hold"])
            .current_dir(&e.dir)
            .status()
            .unwrap();
        e
    }

    /// `hold [FILE]`: a command that runs until `go(FILE)` (default "go"); its task label is "hold".
    fn hold(&self) -> String {
        self.dir.join("hold").display().to_string()
    }

    /// The pid a command wrote to `f` (`echo $$ > f`), once the write is complete.
    fn pid(&self, f: &str) -> i32 {
        until(&format!("a pid in {f}"), || self.read(f).parse().ok())
    }

    /// A new file `f` in the test's dir, to take a command's output.
    fn file(&self, f: &str) -> fs::File {
        fs::File::create(self.dir.join(f)).unwrap()
    }

    fn go(&self, f: &str) {
        fs::write(self.dir.join(f), "").unwrap();
    }

    fn nicely(&self, args: &[&str]) -> Command {
        let mut c = Command::new(NICELY);
        c.args(args)
            .env("NICELY", "1")
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env("XDG_STATE_HOME", &self.dir) // memory history per test, not the user's
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_CLASS")
            .env_remove("NICELY_GROUP")
            .env_remove("NICELY_VERBOSE") // nothing but what a test expects on stderr
            .env_remove("NICELY_WAIT_EVERY")
            .env_remove("NICELY_LOG")
            .env("NICELY_TEST_MACHINE", MACHINE) // a server it starts, if any
            .current_dir(&self.dir);
        c
    }

    /// A task of `cpus` running `sh -c script`, with this nicely binary as `$1`.
    fn task(&self, cpus: &str, script: &str) -> Command {
        self.nicely(&["--cpus", cpus, "--", "sh", "-c", script, "sh", NICELY])
    }

    fn read(&self, f: &str) -> String {
        fs::read_to_string(self.dir.join(f))
            .unwrap_or_default()
            .trim()
            .to_string()
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// Asserts `err` is at most one line, the shell's report of a job it ran ending by a signal
/// (`sig`: "Killed", "Terminated"), so anything else nicely says fails the test.
fn only_job_report(err: &str, sig: &str) {
    let lines: Vec<&str> = err.lines().collect();
    assert!(
        lines.len() <= 1 && lines.iter().all(|l| is_job_report(l, sig)),
        "stderr: {err}"
    );
}

/// The shell's report of a job ended by `sig`: dash's (`Killed`), or bash's as sh
/// (`sh: line 1: 4242 Killed: 9      CMD`). Never a line of nicely's.
fn is_job_report(line: &str, sig: &str) -> bool {
    if line.contains("nicely:") {
        return false;
    }
    if line == sig {
        return true;
    }
    let Some(rest) = line.strip_prefix("sh: line ") else {
        return false;
    };
    let Some((n, rest)) = rest.split_once(": ") else {
        return false;
    };
    let mut words = rest.split_whitespace();
    let num = format!("{}", if sig == "Killed" { 9 } else { 15 });
    n.parse::<u32>().is_ok()
        && words.next().is_some_and(|pid| pid.parse::<u32>().is_ok())
        && words.next() == Some(&format!("{sig}:")[..])
        && words.next() == Some(&num[..])
}

#[test]
fn only_the_shells_job_report_passes_for_one() {
    assert!(is_job_report("Killed", "Killed"));
    assert!(is_job_report(
        "sh: line 1: 4242 Killed: 9      ./x run",
        "Killed"
    ));
    assert!(is_job_report(
        "sh: line 3: 7 Terminated: 15  ./x",
        "Terminated"
    ));
    assert!(!is_job_report("nicely: Killed", "Killed"));
    assert!(!is_job_report(
        "sh: line 1: 4242 Killed: 9  nicely: x",
        "Killed"
    ));
    assert!(!is_job_report(
        "nicely: running ungoverned (Killed)",
        "Killed"
    ));
    assert!(!is_job_report("Killed by something", "Killed"));
    assert!(!is_job_report(
        "sh: line 1: 4242 Terminated: 15  ./x",
        "Killed"
    ));
}

/// Polls `f` until it returns something; panics (hang guard) after GUARD.
fn until<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let t = Instant::now();
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(t.elapsed() < GUARD, "hang guard: never {what}");
        sleep(Duration::from_millis(20));
    }
}

/// Whether `pid` is running. A zombie (exited, not yet reaped by whoever adopted it) isn't, so no
/// verdict depends on how promptly the host's init reaps.
fn running(pid: i32) -> bool {
    if cfg!(target_os = "linux") {
        fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| {
            s.rsplit_once(") ")
                .is_some_and(|(_, r)| !r.starts_with('Z'))
        })
    } else {
        let out = Command::new("ps")
            .args(["-o", "stat=", "-p", &pid.to_string()])
            .output()
            .unwrap();
        let st = String::from_utf8_lossy(&out.stdout);
        !st.trim().is_empty() && !st.trim().starts_with('Z')
    }
}

fn wait_for(p: &Path) {
    until(&format!("saw {}", p.display()), || p.exists().then_some(()));
}

/// Waits for `c` to exit (killing it if the hang guard fires).
fn finish(mut c: Child) -> std::process::ExitStatus {
    let t = Instant::now();
    loop {
        if let Some(s) = c.try_wait().unwrap() {
            return s;
        }
        if t.elapsed() > GUARD {
            let _ = c.kill();
            panic!("hang guard: did not finish");
        }
        sleep(Duration::from_millis(20));
    }
}

/// Waits until the server lists a task labelled `task` in `list` ("running" or "queue"), and
/// returns that task as the server shows it.
fn until_listed(e: &Env, list: &str, task: &str) -> serde_json::Value {
    until(&format!("{task} in {list}"), || {
        status_json(e)[list]
            .as_array()?
            .iter()
            .find(|t| t["task"] == task)
            .cloned()
    })
}

#[test]
fn blocks_until_its_minimum_fits_and_substitutes_the_grant() {
    let e = Env::new(
        "min",
        &["--pool", "4", "--mem-budget", "4000", "--reserve", "0"],
    );
    let a = e
        .nicely(&[
            "--cpus",
            "3",
            "--",
            "sh",
            "-c",
            "echo {cpus} > a; exec ./hold",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("a"));
    // Only 1 CPU is free: a task needing 2..4 waits for `a`, then gets all 4.
    let b = e
        .nicely(&[
            "--cpus",
            "2..4",
            "--key",
            "b",
            "--",
            "sh",
            "-c",
            "echo {cpus} {workers} > b",
        ])
        .spawn()
        .unwrap();
    let q = until_listed(&e, "queue", "b");
    assert_eq!(q["blocked"], "cpu", "{q}");
    assert!(!e.dir.join("b").exists(), "b ran before a released");
    e.go("go");
    assert!(finish(b).success());
    assert!(finish(a).success());
    assert_eq!(e.read("a"), "3");
    assert_eq!(e.read("b"), "4 4");
}

#[test]
fn a_minimum_wider_than_the_pool_runs_at_the_pools_width_instead_of_waiting_forever() {
    let e = Env::new("wide", &["--pool", "2", "--mem-budget", "4000"]);
    let c = e
        .nicely(&["--cpus", "4..6", "--", "sh", "-c", "echo {cpus} > w"])
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    assert_eq!(e.read("w"), "2");
}

#[test]
fn memory_bounds_workers() {
    let e = Env::new("mem", &["--pool", "8", "--mem-budget", "1000"]);
    let c = e
        .nicely(&[
            "--cpus",
            "1..8",
            "--mem-per-worker",
            "300M",
            "--",
            "sh",
            "-c",
            "echo {cpus} {workers} {mem} > m",
        ])
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    assert_eq!(e.read("m"), "3 3 900");
}

#[test]
fn a_killed_wrapper_gives_its_grant_back_and_its_command_is_stopped() {
    let e = Env::new(
        "crash",
        &["--pool", "4", "--mem-budget", "4000", "--reserve", "0"],
    );
    let mut a = e
        .nicely(&[
            "--cpus",
            "4",
            "--",
            "sh",
            "-c",
            "echo $$ > pid; exec sleep 300",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("pid"));
    let b = e
        .nicely(&["--cpus", "1", "--key", "b", "--", "true"])
        .spawn()
        .unwrap();
    until_listed(&e, "queue", "b");
    a.kill().unwrap(); // SIGKILL: no DONE, no cleanup in the wrapper
    a.wait().unwrap();
    // `a`'s command would hold its grant for 300 s: b runs only if the server reclaims it.
    assert!(finish(b).success());
    // The orphaned command was stopped too.
    let pid = e.pid("pid");
    until("orphaned command stopped", || (!running(pid)).then_some(()));
}

#[test]
fn nested_wrappers_subdivide_the_parent_grant_without_deadlock() {
    let e = Env::new("nest", &["--pool", "4", "--mem-budget", "4000"]);
    // Each nested task appends "S <cpus> <outer>" once granted and "E <cpus> <outer>" before it
    // ends: appends are ordered, so the log's order is the order of events (no clocks needed).
    fs::write(
        e.dir.join("t.sh"),
        "echo \"S $NICELY_CPUS $OUTER\" >> log; sleep 0.3; echo \"E $NICELY_CPUS $OUTER\" >> log\n",
    )
    .unwrap();
    // Outer 1 (2 CPUs) runs three nested tasks wanting 2 each at once; outer 2 (2 CPUs) runs one
    // wanting 1..2 and one wanting 3, more than its parent has (clamped, not a deadlock).
    let o1 = e
        .nicely(&[
            "--cpus",
            "2",
            "--",
            "sh",
            "-c",
            "export OUTER=1; for i in 1 2 3; do nicely --cpus 2 -- sh t.sh & done; wait",
        ])
        .env(
            "PATH",
            format!(
                "{}:{}",
                Path::new(NICELY).parent().unwrap().display(),
                std::env::var("PATH").unwrap()
            ),
        )
        .spawn()
        .unwrap();
    let o2 = e
        .nicely(&[
            "--cpus",
            "2",
            "--",
            "sh",
            "-c",
            "export OUTER=2; nicely --cpus 1..2 -- sh t.sh; nicely --cpus 3 -- sh t.sh",
        ])
        .env(
            "PATH",
            format!(
                "{}:{}",
                Path::new(NICELY).parent().unwrap().display(),
                std::env::var("PATH").unwrap()
            ),
        )
        .spawn()
        .unwrap();
    assert!(finish(o1).success());
    assert!(finish(o2).success());
    let log = e.read("log");
    assert_eq!(
        log.lines().filter(|l| l.starts_with('S')).count(),
        5,
        "{log}"
    );
    for outer in ["1", "2"] {
        // CPUs held at once by one outer's nested tasks never exceed its own grant of 2.
        let ev: Vec<i64> = log
            .lines()
            .map(|l| l.split_whitespace().collect::<Vec<_>>())
            .filter(|f| f[2] == outer)
            .map(|f| {
                let n: i64 = f[1].parse().unwrap();
                if f[0] == "S" { n } else { -n }
            })
            .collect();
        let (mut cur, mut max) = (0, 0);
        for d in ev {
            cur += d;
            max = max.max(cur);
        }
        assert!(max <= 2, "outer {outer} held {max} CPUs at once: {log}");
    }
}

#[test]
fn interactive_goes_ahead_of_earlier_background_waiters() {
    let e = Env::new(
        "prio",
        &["--pool", "2", "--mem-budget", "4000", "--reserve", "0"],
    );
    let a = e
        .nicely(&["--cpus", "2", "--", "sh", "-c", "touch a; exec ./hold"])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("a"));
    let waiter = |class: &str| {
        e.nicely(&[
            "--cpus",
            "2",
            "--class",
            class,
            "--key",
            class,
            "--",
            "sh",
            "-c",
            &format!("echo {class} >> order"),
        ])
        .spawn()
        .unwrap()
    };
    let bg = waiter("background");
    until_listed(&e, "queue", "background");
    let ia = waiter("interactive");
    until_listed(&e, "queue", "interactive");
    // Both wait, the background task first; then `a` ends.
    e.go("go");
    assert!(finish(a).success() && finish(ia).success() && finish(bg).success());
    assert_eq!(e.read("order"), "interactive\nbackground");
}

#[test]
fn interactive_starts_at_once_on_credit_within_the_reserve() {
    let e = Env::new(
        "credit",
        &["--pool", "2", "--mem-budget", "4000", "--reserve", "1"],
    );
    let a = e
        .nicely(&["--cpus", "2", "--", "sh", "-c", "touch a; exec ./hold"])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("a"));
    // `a` holds the whole pool until told to go: ia can only finish first on credit.
    let ia = e
        .nicely(&[
            "--cpus",
            "1..2",
            "--class",
            "interactive",
            "--",
            "sh",
            "-c",
            "echo {cpus} > ia",
        ])
        .spawn()
        .unwrap();
    assert!(finish(ia).success());
    assert_eq!(e.read("ia"), "1");
    e.go("go");
    assert!(finish(a).success());
}

/// Off (NICELY unset or not 1): the command runs at its declared width, silently, touching nothing.
#[test]
fn when_off_it_runs_the_command_at_its_ceiling_silently_without_a_server_or_history() {
    for setting in [None, Some("0"), Some("")] {
        let e = Env::new("off", &["--pool", "4", "--mem-budget", "4000"]);
        let mut c = e.nicely(&[
            "--cpus",
            "2..6",
            "--mem-per-worker",
            "100M",
            "--key",
            "k",
            "--",
            "sh",
            "-c",
            "echo {cpus} {workers} {mem} $NICELY_CPUS; exit 3",
        ]);
        match setting {
            Some(v) => c.env("NICELY", v),
            None => c.env_remove("NICELY"),
        };
        let out = c.output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(3),
            "{setting:?}: the command's exit code"
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            "6 6 600 6",
            "{setting:?}"
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stderr),
            "",
            "{setting:?}: no output"
        );
        // The server never heard of it, and no memory history was written.
        let log = e.read("server.jsonl");
        assert!(
            !log.contains("\"want\""),
            "{setting:?}: the server saw a request: {log}"
        );
        assert!(
            !e.dir.join("nicely/mem").exists(),
            "{setting:?}: history written"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn an_oom_kill_in_the_scope_is_reported_and_fails_the_task() {
    let e = Env::new("oom", &["--pool", "2", "--mem-budget", "1000"]);
    // Granted 100 MB (cap 150 MB, no swap); allocates 400 MB.
    let out = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "100M",
            "--",
            "python3",
            "-c",
            "b = bytearray(400 << 20); b[::4096] = b'x' * len(b[::4096])",
        ])
        .env("NICELY_CGROUP", "1")
        // A caller that hid the session bus (to keep Chromium in its cgroup) must still get a scope.
        .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/nonexistent")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{err}");
    assert!(
        err.contains("nicely: killed, exceeded memory grant 100 MB"),
        "{err}"
    );
}

/// A python one-liner that keeps MB megabytes resident (touched), then holds them for SECS.
fn hog(mb: u32, secs: f32) -> String {
    format!(
        "import time; b = bytearray({mb} << 20); b[::4096] = b'x' * len(b[::4096]); time.sleep({secs})"
    )
}

/// Runs `nicely --cpus 1 --mem-per-worker DECLARED --key KEY -- sh -c 'echo {mem} >> m-KEY; <hog MB>'`
/// RUNS times; returns each run's grant and whether it succeeded. The hog holds its memory until
/// the file go-KEY exists (or it's killed). With `release`, each run is let go once the server
/// shows its peak; without, it holds until the watchdog kills it.
fn history_runs(
    e: &Env,
    key: &str,
    declared: &str,
    mb: u32,
    runs: usize,
    release: bool,
) -> Vec<(u64, bool)> {
    let script = format!(
        "echo {{mem}} >> m-{key}; python3 -c \"import os, time; b = bytearray({mb} << 20); b[::4096] = b'x' * len(b[::4096])\nwhile not os.path.exists('go-{key}') and os.path.exists('hold'): time.sleep(0.02)\""
    );
    let mut ok = vec![];
    for _ in 0..runs {
        let c = e
            .nicely(&[
                "--cpus",
                "1",
                "--mem-per-worker",
                declared,
                "--key",
                key,
                "--",
                "sh",
                "-c",
                &script,
            ])
            .env("XDG_STATE_HOME", &e.dir)
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        if release {
            // A process that exits between two samples isn't measured on macOS (the footprint
            // peak is read from live processes), so wait until the server shows the peak.
            until(&format!("{key}'s peak in status"), || {
                let t = until_listed(e, "running", key);
                (t["peak_mb"].as_u64()? >= u64::from(mb) * 9 / 10).then_some(())
            });
            e.go(&format!("go-{key}"));
        }
        ok.push(finish(c).success());
        let _ = fs::remove_file(e.dir.join(format!("go-{key}")));
    }
    let m: Vec<u64> = e
        .read(&format!("m-{key}"))
        .lines()
        .map(|l| l.parse().unwrap())
        .collect();
    m[m.len() - runs..].iter().copied().zip(ok).collect()
}

#[test]
fn memory_history_replaces_the_declaration_within_a_few_runs() {
    let e = Env::new("hist", &["--pool", "4", "--mem-budget", "8000"]);
    // Over-declared (1 GB per worker, really ~200 MB): the grant comes down to the measured peak.
    let r = history_runs(&e, "over", "1G", 200, 3, true);
    assert!(r.iter().all(|x| x.1), "{r:?}");
    assert_eq!(r[0].0, 1024, "cold start uses the declaration: {r:?}");
    assert!(
        (200..=400).contains(&r[1].0),
        "then the measured peak plus headroom: {r:?}"
    );
    assert!(r[2].0.abs_diff(r[1].0) * 5 <= r[1].0, "converged: {r:?}");
    // Under-declared (50 MB, really ~600 MB, over the 306 MB cap): killed once (it holds its
    // memory until the watchdog sees it), then it fits and converges on the measured peak.
    let mut r = history_runs(&e, "under", "50M", 600, 1, false);
    r.extend(history_runs(&e, "under", "50M", 600, 3, true));
    assert_eq!((r[0].0, r[0].1), (50, false), "{r:?}");
    assert!(r[1..].iter().all(|x| x.1), "fits after one kill: {r:?}");
    assert!(
        r[3].0.abs_diff(r[2].0) * 5 <= r[2].0 && (600..=1000).contains(&r[3].0),
        "converged on the measured peak: {r:?}"
    );
}

#[test]
fn the_watchdog_kills_a_task_over_its_memory_cap_and_says_so() {
    // No cgroup (macOS, or NICELY_CGROUP=0): the wrapper polls the task's tree.
    let e = Env::new("wd", &["--pool", "2", "--mem-budget", "4000"]);
    let out = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "100M",
            "--key",
            "wd",
            "--",
            "python3",
            "-c",
            &hog(600, 10.0),
        ])
        .env("XDG_STATE_HOME", &e.dir)
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{err}");
    assert!(
        err.contains("nicely: killed, exceeded memory grant 100 MB"),
        "{err}"
    );
    // It told the server, with the peak it saw (over the 356 MB cap, or it wouldn't have been killed).
    // The server logs it once it has read the report, maybe after the wrapper exits.
    let oom = until("an oom event in the server's log", || {
        e.read("server.jsonl")
            .lines()
            .filter(|l| l.contains("\"ev\":\"oom\""))
            .find_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
    });
    assert_eq!(oom["grant_mb"], 100, "{oom}");
    assert!(oom["peak_mb"].as_u64().is_some_and(|p| p > 356), "{oom}");
    // And the history records a killed run, so the next run asks for more.
    let h = history(&e, "wd");
    assert!(h.len() == 1 && h[0].ends_with(" killed"), "history: {h:?}");
}

/// The lines of the memory/duration history the wrapper keeps for `key` under the test's state dir.
fn history(e: &Env, key: &str) -> Vec<String> {
    let dir = e.dir.join("nicely/mem");
    let f = fs::read_dir(&dir)
        .unwrap()
        .map(|d| d.unwrap().path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(&format!("{key}-"))
        })
        .unwrap_or_else(|| panic!("no history for {key} in {}", dir.display()));
    fs::read_to_string(f)
        .unwrap()
        .lines()
        .map(String::from)
        .collect()
}

#[test]
fn the_watchdog_also_catches_a_reparented_descendant() {
    let e = Env::new("orphan", &["--pool", "2", "--mem-budget", "4000"]);
    // The hog is double-forked: its parent exits, so it leaves the tree, but not the process group.
    let script = format!(
        "(python3 -c \"{}\" & echo $! > pid) ; sleep 10",
        hog(600, 10.0)
    );
    let out = e
        .nicely(&["--cpus", "1", "--mem", "100M", "--", "sh", "-c", &script])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("nicely: killed, exceeded memory grant"),
        "{err}"
    );
    let pid = e.pid("pid");
    // It holds its memory for 10 s, past the guard's reach only if nothing killed it.
    until("the reparented hog killed", || {
        (!running(pid)).then_some(())
    });
}

#[test]
fn a_class_orders_admission_but_never_changes_process_priority() {
    // Classes act in the server's queue only (interactive_goes_ahead_of_earlier_background_waiters),
    // never as OS priority or QoS: a clamp ranks governed work below ungoverned work, and macOS's
    // background clamp starves a task outright on a saturated machine. Each class's task is read
    // from outside (ps) and compared with a plain child of the test, so the caller's own priority
    // (31 in a login session, 20 under a CI runner) doesn't matter.
    let e = Env::new("qos", &["--pool", "4", "--mem-budget", "4000"]);
    // Holds until NAME.go exists; exits if the test's directory is gone.
    let hold = |name: &str| {
        format!(
            "echo $$ > {name}.pid; while [ ! -e {name}.go ]; do [ -e {name}.pid ] || exit 1; sleep 0.02; done"
        )
    };
    let pid = |name: &str| e.pid(&format!("{name}.pid"));
    let pri = |pid: i32| -> String {
        let out = Command::new("ps")
            .args(["-o", "pri=,ni=", "-p", &pid.to_string()])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout)
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    };
    let mut plain = Command::new("sh")
        .args(["-c", &hold("plain")])
        .current_dir(&e.dir)
        .spawn()
        .unwrap();
    let plain_pid = pid("plain");
    for cls in ["background", "gate", "interactive"] {
        let c = e
            .nicely(&["--cpus", "1", "--class", cls, "--", "sh", "-c", &hold(cls)])
            .spawn()
            .unwrap();
        let task = pid(cls);
        // macOS lowers a busy timeshare thread's priority for a moment under load, so wait for a
        // reading where both agree; a clamp (background 4, utility 20) never gets there.
        let t = Instant::now();
        let (mut got, mut want);
        loop {
            (got, want) = (pri(task), pri(plain_pid));
            if (got == want && !got.is_empty()) || t.elapsed() > GUARD {
                break;
            }
            sleep(Duration::from_millis(20));
        }
        assert_eq!(
            got, want,
            "{cls}: priority and nice of the task vs a plain child"
        );
        fs::write(e.dir.join(format!("{cls}.go")), "").unwrap();
        assert!(finish(c).success());
    }
    fs::write(e.dir.join("plain.go"), "").unwrap();
    let _ = plain.wait();
}

/// The peak MB history recorded for `key` (the last run).
fn recorded_peak(e: &Env, key: &str) -> u64 {
    let f = fs::read_dir(e.dir.join("nicely/mem"))
        .unwrap()
        .map(|d| d.unwrap().path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(&format!("{key}-"))
        })
        .unwrap_or_else(|| panic!("no history for {key}"));
    let line = fs::read_to_string(f).unwrap();
    line.lines()
        .last()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn history_records_a_peak_between_two_samples() {
    // The task touches 300 MB, frees it at once and lingers: the 200 ms sampler sees almost none of
    // it, but the recorded peak must, or the next request under-asks and gets killed at its cap.
    let e = Env::new("short", &["--pool", "2", "--mem-budget", "4000"]);
    let c = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "100M",
            "--key",
            "short",
            "--",
            "python3",
            "-c",
            "import mmap, time\nm = mmap.mmap(-1, 300 << 20); m[::4096] = b'x' * len(m[::4096]); m.close()\ntime.sleep(0.6)",
        ])
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    let mb = recorded_peak(&e, "short");
    assert!(mb >= 300, "recorded peak {mb} MB");
}

#[test]
fn history_never_counts_what_ran_before_the_wrapper() {
    // A caller that ran something big, then exec'd nicely (a shim, `sh -c '...; exec nicely ...'`):
    // the kernel's record of reaped children survives exec on Linux, but it isn't this task's.
    let e = Env::new("before", &["--pool", "2", "--mem-budget", "4000"]);
    let script = format!(
        "python3 -c \"b = bytearray(600 << 20); b[::4096] = b'x' * len(b[::4096])\"; \
         exec {NICELY} --cpus 1 --mem 100M --key before -- true"
    );
    // The same environment the suite's wrappers get, on a shell that then execs one.
    let env = e.nicely(&[]);
    let c = Command::new("sh")
        .args(["-c", &script])
        .envs(env.get_envs().filter_map(|(k, v)| Some((k, v?))))
        .current_dir(&e.dir)
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    let mb = recorded_peak(&e, "before");
    assert!(mb < 300, "recorded peak {mb} MB for `true`");
}

#[cfg(target_os = "macos")]
#[test]
fn history_never_counts_a_mapped_files_pages_on_macos() {
    // macOS measures phys_footprint, which leaves out clean file pages: a task that maps and reads a
    // 300 MB file costs little RAM, and its next request mustn't ask for 300 MB.
    let e = Env::new("mapped", &["--pool", "2", "--mem-budget", "4000"]);
    fs::write(e.dir.join("big"), vec![1u8; 300 << 20]).unwrap();
    let c = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "100M",
            "--key",
            "mapped",
            "--",
            "python3",
            "-c",
            "import mmap, time\nf = open('big', 'rb'); m = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)\ns = sum(m[i] for i in range(0, len(m), 4096))\ntime.sleep(0.6)",
        ])
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    let mb = recorded_peak(&e, "mapped");
    assert!(mb < 100, "recorded peak {mb} MB for reading a mapped file");
}

#[cfg(target_os = "linux")]
#[test]
fn history_in_a_scope_never_counts_file_pages_charged_elsewhere() {
    // In a scope the peak is the scope's memory.peak: what was charged to it. A file already in the
    // page cache (charged to this test's cgroup) costs the task nothing new when it maps and reads it,
    // so its next request mustn't ask for 300 MB, though its resident size does count those pages.
    let e = Env::new("mapped-scope", &["--pool", "2", "--mem-budget", "4000"]);
    fs::write(e.dir.join("big"), vec![1u8; 300 << 20]).unwrap();
    let _ = fs::read(e.dir.join("big")).unwrap();
    let c = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "100M",
            "--key",
            "mapped",
            "--",
            "python3",
            "-c",
            "import mmap\nf = open('big', 'rb'); m = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)\ns = sum(m[i] for i in range(0, len(m), 4096))",
        ])
        .env("NICELY_CGROUP", "1")
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    let mb = recorded_peak(&e, "mapped");
    assert!(
        mb < 100,
        "recorded peak {mb} MB for reading a cached mapped file"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn history_in_a_scope_records_the_scopes_cpu_time() {
    let e = Env::new("cpu-scope", &["--pool", "2", "--mem-budget", "4000"]);
    let burn = "i=0; while [ $i -lt 100000 ]; do i=$((i+1)); done";
    let script = format!("({burn}) & ({burn}) & wait; times > times");
    let c = e
        .nicely(&["--cpus", "2", "--key", "burn", "--", "sh", "-c", &script])
        .env("NICELY_CGROUP", "1")
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    // `times`: the shell's and its children's user and system time, "XmY.ZZs" each.
    let shell: f64 = e
        .read("times")
        .split_whitespace()
        .filter_map(|t| {
            let (m, s) = t.strip_suffix('s')?.split_once('m')?;
            Some(m.parse::<f64>().ok()? * 60.0 + s.parse::<f64>().ok()?)
        })
        .sum();
    let shell = (shell * 1000.0).round() as u64;
    let line = history(&e, "burn").pop().unwrap();
    let cpu: u64 = line
        .split_whitespace()
        .nth(3)
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("no CPU time in {line:?}"));
    assert!(
        cpu + 30 >= shell && cpu <= shell + 200,
        "recorded {cpu} ms, the shell counted {shell} ms"
    );
}

#[test]
fn requests_carry_the_expected_duration_from_history() {
    let e = Env::new("dur", &["--pool", "2", "--mem-budget", "4000"]);
    let mut walls = vec![];
    for _ in 0..2 {
        let t = Instant::now();
        let c = e
            .nicely(&["--cpus", "1", "--key", "d", "--", "sleep", "0.5"])
            .spawn()
            .unwrap();
        assert!(finish(c).success());
        walls.push(t.elapsed().as_millis() as u64);
    }
    let est: Vec<u64> = e
        .read("server.jsonl")
        .lines()
        .filter(|l| l.contains("\"ev\":\"want\""))
        .map(|l| {
            l.split("\"est_ms\":")
                .nth(1)
                .unwrap()
                .trim_end_matches('}')
                .parse()
                .unwrap()
        })
        .collect();
    assert_eq!(est[0], 0, "unknown on the first run: {est:?}");
    // The second request carries the first run's duration as its history recorded it: at least the
    // 0.5 s it slept, at most the whole first run as the test saw it.
    let recorded: u64 = history(&e, "d")[0]
        .split_whitespace()
        .nth(2)
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(est[1], recorded, "{est:?}");
    assert!(
        (500..=walls[0]).contains(&recorded),
        "recorded {recorded} ms, first run {} ms",
        walls[0]
    );
}

#[test]
fn easy_mode_waits_for_a_minimum_that_does_not_fit_and_still_reclaims_after_a_crash() {
    let e = Env::new(
        "easy",
        &[
            "--pool",
            "4",
            "--mem-budget",
            "4000",
            "--reserve",
            "0",
            "--sched",
            "easy",
        ],
    );
    let mut a = e
        .nicely(&[
            "--cpus",
            "3",
            "--",
            "sh",
            "-c",
            "echo $$ > pid; exec sleep 300",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("pid"));
    // 2..4 can't start on the 1 free CPU: it waits for its minimum, reserved for all 4 when `a`
    // gives its 3 back.
    let b = e
        .nicely(&[
            "--cpus",
            "2..4",
            "--key",
            "b",
            "--",
            "sh",
            "-c",
            "echo {cpus} > b",
        ])
        .spawn()
        .unwrap();
    let q = until_listed(&e, "queue", "b");
    assert_eq!(q["need_cpus"], 2, "{q}");
    assert!(!e.dir.join("b").exists(), "started below its minimum");
    a.kill().unwrap();
    a.wait().unwrap();
    assert!(finish(b).success());
    assert_eq!(e.read("b"), "4");
}

#[test]
fn group_mode_starts_a_range_at_what_is_free_and_a_single_width_waits_for_all_of_it() {
    let e = Env::new(
        "group",
        &[
            "--pool",
            "4",
            "--mem-budget",
            "4000",
            "--reserve",
            "0",
            "--sched",
            "group",
        ],
    );
    let a = e
        .nicely(&["--cpus", "2", "--key", "a", "--", &e.hold()])
        .spawn()
        .unwrap();
    until_listed(&e, "running", "a");
    // 2 of the 4 are free: a range from 2 starts on them rather than wait for its top.
    let b = e
        .nicely(&[
            "--cpus",
            "2..4",
            "--key",
            "b",
            "--",
            "sh",
            "-c",
            "echo {cpus} > b",
        ])
        .spawn()
        .unwrap();
    assert!(finish(b).success());
    assert_eq!(e.read("b"), "2");
    // A single width waits for all of it.
    let c = e
        .nicely(&[
            "--cpus",
            "3",
            "--key",
            "c",
            "--",
            "sh",
            "-c",
            "echo {cpus} > c",
        ])
        .spawn()
        .unwrap();
    let q = until_listed(&e, "queue", "c");
    assert_eq!(q["need_cpus"], 3, "{q}");
    e.go("go");
    assert!(finish(a).success());
    assert!(finish(c).success());
    assert_eq!(e.read("c"), "3");
}

#[test]
fn a_grant_is_capped_at_the_cores_the_task_has_used() {
    let e = Env::new(
        "cap",
        &["--pool", "8", "--mem-budget", "4000", "--sched", "group"],
    );
    let run = |f: &str| {
        let c = e
            .nicely(&[
                "--cpus",
                "2..8",
                "--key",
                "idle",
                "--",
                "sh",
                "-c",
                &format!("echo {{cpus}} > {f}; sleep 0.3"),
            ])
            .spawn()
            .unwrap();
        assert!(finish(c).success());
        e.read(f)
    };
    // The first run gets the whole range; it sleeps, using next to no CPU, so the next run is
    // capped at the bottom of its range.
    assert_eq!(run("first"), "8");
    assert_eq!(run("second"), "2");
}

#[cfg(target_os = "linux")]
#[test]
fn a_nested_task_stays_in_its_parents_cgroup() {
    // Otherwise its memory escapes the parent's measurement and its MemoryMax (seen: a nested
    // `moon run` learned 37 MB while its children used 1.9 GB in scopes of their own).
    let e = Env::new("cg", &["--pool", "4", "--mem-budget", "4000"]);
    let path = format!(
        "{}:{}",
        Path::new(NICELY).parent().unwrap().display(),
        std::env::var("PATH").unwrap()
    );
    let out = e
        .nicely(&["--cpus", "2", "--mem", "200M", "--", "sh", "-c",
            "cat /proc/self/cgroup > outer; nicely --cpus 1 --mem 50M -- sh -c 'cat /proc/self/cgroup > inner'"])
        .env("NICELY_CGROUP", "1")
        .env("PATH", path)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        e.read("outer").contains("/nicely-"),
        "outer not in a lease scope: {}",
        e.read("outer")
    );
    assert_eq!(e.read("inner"), e.read("outer"));
}

/// The group of each request the server saw, in order.
fn groups(e: &Env) -> Vec<String> {
    e.read("server.jsonl")
        .lines()
        .filter(|l| l.contains("\"ev\":\"want\""))
        .map(|l| {
            l.split("\"group\":\"")
                .nth(1)
                .and_then(|r| r.split('"').next())
                .unwrap_or("<none>")
                .to_string()
        })
        .collect()
}

#[test]
fn nicely_group_is_inherited_through_nested_wrappers() {
    let e = Env::new("grp", &["--pool", "4", "--mem-budget", "4000"]);
    let inner = format!("{NICELY} --cpus 1 -- sh -c 'echo $NICELY_GROUP > inner'");
    let c = e
        .nicely(&[
            "--cpus",
            "2",
            "--",
            "sh",
            "-c",
            &format!("echo $NICELY_GROUP > outer; {inner}"),
        ])
        .env("NICELY_GROUP", "run-7")
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    assert_eq!(
        (e.read("outer"), e.read("inner")),
        ("run-7".into(), "run-7".into())
    );
    assert_eq!(groups(&e), vec!["run-7"]);
}

#[test]
fn without_nicely_group_the_group_is_the_nearest_moon_ancestor() {
    let e = Env::new("moon", &["--pool", "4", "--mem-budget", "4000"]);
    // A process named `moon`: our own binary under that name (macOS reports a symlink by its
    // target's name and kills a copied system binary), running the task through `nicely run`.
    let moon = e.dir.join("moon");
    // Copied by `cp`, not fs::copy: our write descriptor would be inherited by other tests' children
    // forked meanwhile, and exec of the copy fails with ETXTBSY (Linux) until they exec.
    assert!(
        Command::new("cp")
            .arg(NICELY)
            .arg(&moon)
            .status()
            .unwrap()
            .success()
    );
    let inner = format!("{NICELY} --cpus 1 -- sh -c 'echo $NICELY_GROUP > got'");
    let c = Command::new(&moon)
        .args([
            "run",
            "-n",
            "1",
            "--",
            "sh",
            "-c",
            &format!("{inner}; true"),
        ])
        .env("NICELY", "1")
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env("NICELY_CGROUP", "0")
        .env("XDG_STATE_HOME", &e.dir)
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_GROUP")
        .current_dir(&e.dir)
        .spawn()
        .unwrap();
    let pid = c.id().to_string();
    assert!(finish(c).success());
    assert_eq!(e.read("got"), pid, "the task's NICELY_GROUP");
    assert_eq!(groups(&e), vec![pid]);
}

/// `nicely status --json`, parsed.
fn status_json(e: &Env) -> serde_json::Value {
    let out = Command::new(NICELY)
        .args(["status", "--json"])
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|err| panic!("{err}: {}", String::from_utf8_lossy(&out.stdout)))
}

#[test]
fn status_json_shows_each_task_with_its_run_and_task_labels() {
    let e = Env::new(
        "sj",
        &["--pool", "4", "--mem-budget", "4000", "--sched", "group"],
    );
    // A checkout on a branch.
    let repo = e.dir.join("repo");
    fs::create_dir_all(repo.join(".git")).unwrap();
    fs::write(repo.join(".git/HEAD"), "ref: refs/heads/feat/top-demo\n").unwrap();
    let hold = e.hold();
    let a = e
        .nicely(&["--cpus", "2", "--mem", "100M", "--", &hold])
        .env("MOON_TARGET", "app:e2e")
        .current_dir(&repo)
        .spawn()
        .unwrap();
    let b = e
        .nicely(&["--cpus", "1", "--", &hold])
        .env("NICELY_LABEL", "adhoc perf check")
        .spawn()
        .unwrap();
    let snap = until("both running", || {
        let s = status_json(&e);
        s["running"]
            .as_array()
            .is_some_and(|r| r.len() == 2)
            .then_some(s)
    });
    // The schema agents read: stable names, units in the name.
    for k in [
        "schema",
        "t_ms",
        "sched",
        "cpus_nominal",
        "cpus_pool",
        "cpus_used",
        "mem_budget_mb",
        "mem_reserved_mb",
        "mem_avail_mb",
        "load1",
        "psi_cpu_pct",
        "mem_pressure",
        "mem_backstop",
        "head",
        "runs",
        "running",
        "queue",
    ] {
        assert!(snap.get(k).is_some(), "no {k:?} in {snap}");
    }
    assert_eq!(snap["schema"], 1);
    assert_eq!(snap["sched"], "group");
    assert_eq!(
        (snap["cpus_nominal"].as_u64(), snap["cpus_used"].as_u64()),
        (Some(4), Some(3))
    );
    for k in [
        "group",
        "label",
        "class",
        "done",
        "running",
        "queued",
        "finish_in_s",
    ] {
        assert!(snap["runs"][0].get(k).is_some(), "no run {k:?} in {snap}");
    }
    let task = |label: &str| {
        snap["running"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["task"] == label)
            .unwrap_or_else(|| panic!("no task {label:?} in {snap}"))
            .clone()
    };
    let e2e = task("app:e2e");
    assert_eq!(e2e["run"], "feat/top-demo");
    assert_eq!(
        (e2e["cpus"].as_u64(), e2e["mem_mb"].as_u64()),
        (Some(2), Some(100))
    );
    assert_eq!(e2e["enforce"], "watchdog");
    assert!(e2e["pid"].as_i64().is_some_and(|p| p > 1));
    assert_eq!(task("hold")["run"], "adhoc perf check");
    let mut runs: Vec<String> = snap["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["label"].as_str().unwrap().to_string())
        .collect();
    runs.sort();
    assert_eq!(runs, vec!["adhoc perf check", "feat/top-demo"]);
    e.go("go");
    for c in [a, b] {
        assert!(finish(c).success());
    }
}

#[test]
fn the_watch_stream_reports_an_oom_kill_with_its_grant_and_peak() {
    use std::io::{BufRead, BufReader, Write};
    let e = Env::new("wo", &["--pool", "2", "--mem-budget", "4000"]);
    let mut w = std::os::unix::net::UnixStream::connect(e.dir.join("s")).unwrap();
    writeln!(w, "WATCH").unwrap();
    w.set_read_timeout(Some(GUARD)).unwrap();
    let mut r = BufReader::new(w);
    let out = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "100M",
            "--",
            "python3",
            "-c",
            &hog(600, 10.0),
        ])
        .env("MOON_TARGET", "app:hog")
        .output()
        .unwrap();
    assert!(!out.status.success());
    let mut line = String::new();
    let t = Instant::now();
    let oom = loop {
        line.clear();
        assert!(r.read_line(&mut line).unwrap() > 0, "stream closed");
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        if v["event"]["ev"] == "oom" {
            break v["event"].clone();
        }
        assert!(t.elapsed() < GUARD, "hang guard: no oom event");
    };
    assert_eq!(oom["task"], "app:hog");
    assert_eq!(oom["grant_mb"], 100);
    assert!(oom["peak_mb"].as_u64().is_some_and(|p| p >= 356), "{oom}");
}

#[test]
fn a_waiting_wrapper_says_where_it_is_in_line_and_when_it_expects_to_start() {
    let e = Env::new(
        "wait",
        &["--pool", "2", "--mem-budget", "4000", "--sched", "easy"],
    );
    // A history for the holder, so the head gets a reservation time.
    let c = e
        .nicely(&["--cpus", "2", "--key", "h", "--", "sleep", "1"])
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    // As if it took ten minutes: it won't overrun while the waiters report (an overrun task's end
    // is unknown, and so is the start of whatever waits on it).
    let mem = e.dir.join("nicely/mem");
    let f = fs::read_dir(&mem)
        .unwrap()
        .map(|d| d.unwrap().path())
        .find(|p| p.file_name().unwrap().to_string_lossy().starts_with("h-"))
        .expect("history for h");
    fs::write(&f, "2 1 600000\n").unwrap();
    let holder = e
        .nicely(&["--cpus", "2", "--key", "h", "--", &e.hold()])
        .spawn()
        .unwrap();
    until_listed(&e, "running", "h");
    let waiter = |target: &str| {
        let err = fs::File::create(e.dir.join(format!("{target}.err"))).unwrap();
        (
            Instant::now(),
            e.nicely(&["--cpus", "2", "--", "true"])
                .env("MOON_TARGET", target)
                .env("NICELY_WAIT_EVERY", "2") // seconds between lines; 15 by default
                .stderr(err)
                .spawn()
                .unwrap(),
        )
    };
    let lines = |target: &str, prefix: &str| -> Vec<String> {
        e.read(&format!("{target}.err"))
            .lines()
            .filter(|l| l.starts_with(prefix))
            .map(String::from)
            .collect()
    };
    let (ta, a) = waiter("app:a");
    until_listed(&e, "queue", "app:a");
    let (tb, b) = waiter("app:b");
    until_listed(&e, "queue", "app:b");
    // Both have said where they stand before the holder ends, and `a` has waited long enough
    // (8 s, 4 intervals) for throttling to show: the server tells it where it stands each second.
    until("a wait line from each", || {
        (ta.elapsed() >= Duration::from_secs(8)
            && !lines("app:a", "nicely: waiting").is_empty()
            && lines("app:b", "nicely: waiting")
                .iter()
                .any(|l| l.contains("position 2")))
        .then_some(())
    });
    e.go("go");
    let (sa, sb) = (finish(a), finish(b));
    let (wall_a, _wall_b) = (ta.elapsed(), tb.elapsed());
    assert!(finish(holder).success());
    assert!(sa.success() && sb.success());

    let wa = lines("app:a", "nicely: waiting");
    let first = &wa[0];
    assert!(first.starts_with("nicely: waiting for 2 cpu"), "{first}");
    assert!(first.contains("position 1, blocked by cpu"), "{first}");
    // ~Ns until the holder's expected end.
    assert!(first.contains("expected start ~"), "{first}");
    // Throttled: at most one line per NICELY_WAIT_EVERY of waiting (the server says once a second).
    assert!(
        wa.len() as u64 <= wall_a.as_secs() / 2 + 1,
        "{} lines in {wall_a:?}: {wa:?}",
        wa.len()
    );
    let ga = lines("app:a", "nicely: granted");
    assert!(
        ga.len() == 1 && ga[0].starts_with("nicely: granted 2 cpu") && ga[0].contains(" after "),
        "{ga:?}"
    );

    let wb = lines("app:b", "nicely: waiting");
    assert!(
        wb.iter()
            .any(|l| l.contains("position 2, blocked by reservation for ")
                && l.contains("› app:a")
                && l.contains("expected start ≥")),
        "{wb:?}"
    );
}

#[test]
fn a_task_granted_at_once_prints_nothing() {
    let e = Env::new("quiet", &["--pool", "2", "--mem-budget", "4000"]);
    let out = e
        .nicely(&["--cpus", "1", "--", "true"])
        .env("NICELY_WAIT_EVERY", "1")
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(String::from_utf8_lossy(&out.stderr), "");
}

#[test]
fn status_brief_is_one_line_per_run_and_task() {
    let e = Env::new(
        "brief",
        &["--pool", "2", "--mem-budget", "4000", "--sched", "easy"],
    );
    let x = e
        .nicely(&["--cpus", "2", "--", &e.hold()])
        .env("MOON_TARGET", "app:x")
        .env("NICELY_LABEL", "r1")
        .spawn()
        .unwrap();
    until_listed(&e, "running", "app:x");
    let y = e
        .nicely(&["--cpus", "2", "--mem", "300M", "--", "true"])
        .env("MOON_TARGET", "app:y")
        .env("NICELY_LABEL", "r2")
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let q = &until_listed(&e, "queue", "app:y");
    assert_eq!(
        (q["blocked"].as_str(), q["need_cpus"].as_u64()),
        (Some("cpu"), Some(2))
    );
    assert!(
        q.get("why").is_some() && q.get("start_in_s").is_some(),
        "{q}"
    );

    let out = Command::new(NICELY)
        .args(["status", "--brief"])
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout).to_string();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 5, "{text}");
    assert!(lines[0].starts_with("nicely: easy · CPU 2/2"), "{text}");
    assert!(
        lines[1].starts_with("run r1 (") && lines[1].contains("1 running"),
        "{text}"
    );
    assert!(lines[2].starts_with("  running app:x 2 cpu"), "{text}");
    assert!(
        lines[3].starts_with("run r2 (") && lines[3].contains("1 queued"),
        "{text}"
    );
    assert!(
        lines[4].starts_with("  queued #1 app:y 2 cpu / 300M")
            && lines[4].contains("blocked by cpu"),
        "{text}"
    );
    e.go("go");
    for c in [x, y] {
        assert!(finish(c).success());
    }
}

#[test]
fn nicely_run_in_a_task_holding_the_whole_pool_runs_on_a_private_jobserver() {
    // Queued at the server, the lease would wait forever for the CPUs its own task holds.
    let e = Env::new("run", &["--pool", "2", "--mem-budget", "4000"]);
    let script = "\"$1\" run -n 2 -- sh -c 'echo $NICELY_GRANTED $MAKEFLAGS > r2'; \
         \"$1\" run -n 8 -- sh -c 'echo $NICELY_GRANTED > r8'";
    let c = e.task("2", script).spawn().unwrap();
    assert!(finish(c).success());
    let r2 = e.read("r2");
    assert!(r2.starts_with("2 -j --jobserver-fds="), "{r2}");
    assert!(r2.contains(" --jobserver-auth=fifo:"), "{r2}");
    // More than the enclosing task's grant is bounded by it.
    assert_eq!(e.read("r8"), "2");
    let log = e.read("server.jsonl");
    assert!(
        !log.contains("\"ev\":\"request\""),
        "a lease reached the server: {log}"
    );
}

#[test]
fn a_one_cpu_task_inside_a_lease_never_waits_on_the_server() {
    let e = Env::new("runc", &["--pool", "2", "--mem-budget", "4000"]);
    // The outer task holds the whole pool, then waits for a lease outside it to have every token
    // in use (its implicit one, and the one in its fifo taken as a job would), so none can be
    // taken back.
    // Then the same from a process reparented away from the task (double-forked), still in its
    // process group.
    // `orphan PARENT CMD...` runs CMD once its parent is no longer PARENT, whoever adopted it.
    fs::write(
        e.dir.join("orphan"),
        "#!/usr/bin/env python3\nimport os, sys, time\nt = time.time()\n\
         while os.getppid() == int(sys.argv[1]):\n    \
         if time.time() - t > 30: sys.exit(1)\n    time.sleep(0.02)\n\
         os.execvp(sys.argv[2], sys.argv[2:])\n",
    )
    .unwrap();
    fs::set_permissions(e.dir.join("orphan"), fs::Permissions::from_mode(0o755)).unwrap();
    let script = "./hold leased; \"$1\" run -n 2 -- \"$1\" --cpus 1 -- sh -c 'echo $NICELY_CPUS > c'; \
         sh -c './orphan $$ \"$@\" &' sh \"$1\" run -n 2 -- sh -c 'echo $NICELY_GRANTED > orphaned'; \
         ./hold orphaned";
    let outer = e
        .task("2", script)
        .env("MOON_TARGET", "app:outer") // its label, whatever the caller's environment
        .spawn()
        .unwrap();
    until_listed(&e, "running", "app:outer");
    // Busy only once it really holds the token.
    let busy = "dd if=\"${MAKEFLAGS#*fifo:}\" of=/dev/null bs=1 count=1 2>/dev/null && touch leased; exec ./hold";
    let other = e
        .nicely(&["run", "-n", "2", "--", "sh", "-c", busy])
        .spawn()
        .unwrap();
    // Queued at the server, the inner lease would wait for the other one to end.
    assert!(finish(outer).success());
    assert_eq!(e.read("c"), "1");
    assert_eq!(e.read("orphaned"), "2");
    // The server saw only the outer task's request: the inner ones were served inside its grant.
    assert_eq!(groups(&e).len(), 1);
    e.go("go");
    assert!(finish(other).success());
}

/// Jobserver fifos left anywhere under the test's dir.
fn fifos(dir: &Path) -> Vec<PathBuf> {
    let mut found = vec![];
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = entry.path();
        if p.is_dir() {
            found.extend(fifos(&p));
        } else if p.extension().is_some_and(|x| x == "fifo") {
            found.push(p);
        }
    }
    found
}

#[test]
fn a_killed_nicely_runs_command_stays_in_its_task_and_goes_when_the_task_is_reclaimed() {
    // Killing `nicely run` stops nothing by itself: what it ran is the enclosing task's, and the
    // task's own teardown reaches it, run directly or through a nested wrapper. The task lives on
    // (`hold alive`) until its wrapper vanishes.
    for (tag, inner) in [
        ("runk", String::new()),
        ("runkn", "\"$1\" --cpus 1 -- ".to_string()),
    ] {
        let e = Env::new(tag, &["--pool", "2", "--mem-budget", "4000"]);
        let script = format!(
            "echo $$ > task; \"$1\" run -n 2 -- {inner}sh -c 'echo $$ > cmd; exec ./hold' & \
             echo $! > run; wait; exec ./hold alive"
        );
        let mut outer = e.task("2", &script).stderr(e.file("err")).spawn().unwrap();
        let cmd = e.pid("cmd");
        let task = e.pid("task");
        unsafe { libc::kill(e.pid("run"), libc::SIGKILL) };
        if inner.is_empty() {
            // In the task's process group, where the server's and the watchdog's kills reach.
            assert_eq!(unsafe { libc::getpgid(cmd) }, unsafe {
                libc::getpgid(task)
            });
        }
        assert!(running(cmd), "{tag}: stopped with nicely run");
        // The task's wrapper vanishes: the server stops the task's process group.
        outer.kill().unwrap();
        outer.wait().unwrap();
        until("the command stopped", || (!running(cmd)).then_some(()));
        only_job_report(&e.read("err"), "Killed");
    }
}

#[test]
fn nicely_run_leaves_no_fifo_when_its_command_cannot_start() {
    let e = Env::new("runf", &["--pool", "2", "--mem-budget", "4000"]);
    // A missing command, and more tokens than a fifo holds with no enclosing grant to bound them.
    let script = "\"$1\" run -n 2 -- ./missing 2> err; echo $? > missing; \
         env -u NICELY_CPUS \"$1\" run -n 1048576 -- sh -c 'echo $NICELY_GRANTED > tokens'; \
         echo $? > huge; \
         env -u NICELY_CPUS NICELY_TEST_MACHINE=cpus=3,mem_avail=16000 \
           \"$1\" run -n 1048576 -- sh -c 'echo $NICELY_GRANTED > tokens3'";
    let outer = e.task("2", script).spawn().unwrap();
    assert!(finish(outer).success());
    assert_eq!(
        e.read("err"),
        "nicely: \"./missing\": No such file or directory (os error 2)"
    );
    assert_eq!(
        (e.read("missing"), e.read("huge")),
        ("127".into(), "0".into())
    );
    // Without an enclosing grant, bounded by the machine's CPUs: the test's fixed 8, or 3.
    assert_eq!(
        (e.read("tokens"), e.read("tokens3")),
        ("8".into(), "3".into())
    );
    // A command that can't start ends `nicely run` at once; its task removes the fifo as it ends.
    assert_eq!(fifos(&e.dir), Vec::<PathBuf>::new());
}

#[test]
fn nicely_run_under_a_runtime_dir_with_a_space_publishes_a_jobserver_make_can_parse() {
    // MAKEFLAGS is split on spaces: GNU Make cuts `fifo:PATH` at the first one, and Cargo falls
    // back to a jobserver of its own, bypassing the width.
    let e = Env::new("runs", &["--pool", "2", "--mem-budget", "4000"]);
    let read = "echo \"$MAKEFLAGS\" > mf; fd=${MAKEFLAGS##*--jobserver-auth=}; fd=${fd%%,*}; \
                dd if=/dev/fd/$fd of=tok bs=1 count=1 2>/dev/null";
    let script = format!("\"$1\" run -n 2 -- sh -c '{read}'");
    let outer = e
        .task("2", &script)
        .env("XDG_RUNTIME_DIR", e.dir.join("run dir"))
        .spawn()
        .unwrap();
    assert!(finish(outer).success());
    let mf = e.read("mf");
    assert!(!mf.contains("fifo:"), "{mf}");
    // Its one token beyond the implicit one, read through the descriptor MAKEFLAGS names.
    assert_eq!(e.read("tok"), "+", "{mf}");
}

/// A command that saves MAKEFLAGS in `mf` and reads one token, into `tok`, through the descriptor
/// `--jobserver-fds` names (all GNU Make 3.81 reads).
const READ_FDS: &str = "echo \"$MAKEFLAGS\" > mf; fd=${MAKEFLAGS#*--jobserver-fds=}; fd=${fd%%,*}; \
                        dd if=/dev/fd/$fd of=tok bs=1 count=1 2>/dev/null";

#[test]
fn a_lease_is_published_as_descriptors_and_as_its_fifo() {
    let e = Env::new("runl", &["--pool", "2", "--mem-budget", "4000"]);
    let c = e
        .nicely(&["run", "-n", "2", "--", "sh", "-c", READ_FDS])
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    let mf = e.read("mf");
    assert!(mf.contains(" --jobserver-auth=fifo:"), "{mf}");
    assert_eq!(e.read("tok"), "+", "{mf}");
}

#[test]
fn a_lease_from_a_server_whose_runtime_dir_has_a_space_still_runs() {
    // The fifo's path ends the server's GRANT line: a space in it is part of the path.
    let e = Env::with_runtime(
        "runls",
        &["--pool", "2", "--mem-budget", "4000"],
        "server space",
    );
    let c = e
        .nicely(&["run", "-n", "2", "--", "sh", "-c", READ_FDS])
        .spawn()
        .unwrap();
    assert!(finish(c).success());
    let mf = e.read("mf");
    assert!(!mf.contains("fifo:"), "{mf}");
    assert_eq!(e.read("tok"), "+", "{mf}");
}

#[test]
fn a_private_fifo_is_removed_when_its_task_ends_even_if_nicely_run_was_killed() {
    let e = Env::new("runw", &["--pool", "2", "--mem-budget", "4000"]);
    let script = "\"$1\" run -n 2 -- sh -c 'kill -9 $PPID; touch killed'; ./hold killed";
    let outer = e.task("2", script).stderr(e.file("err")).spawn().unwrap();
    assert!(finish(outer).success());
    assert_eq!(fifos(&e.dir), Vec::<PathBuf>::new());
    only_job_report(&e.read("err"), "Killed");
}

/// The longest Unix socket path: `sun_path` less its terminating NUL.
const SUN_PATH_MAX: usize = if cfg!(target_os = "macos") { 103 } else { 107 };

#[test]
fn a_task_in_a_long_runtime_dir_still_serves_its_nested_requests() {
    // A runtime dir as long as fits a nested socket for any pid (up to 7 digits): a nested
    // request is still served from the grant, not run ungoverned at its own width.
    let e = Env::new("runp", &["--pool", "8", "--mem-budget", "4000"]);
    let tail = format!("/nicely-{}/n1234567.sock", unsafe { libc::getuid() });
    let base = e.dir.join("r");
    let pad = SUN_PATH_MAX - base.as_os_str().len() - tail.len();
    let runtime = base.join("x".repeat(pad - 1));
    let script = "\"$1\" --cpus 8 -- sh -c 'echo $NICELY_CPUS > c'";
    let outer = e
        .task("1", script)
        .env("XDG_RUNTIME_DIR", &runtime)
        .spawn()
        .unwrap();
    assert!(finish(outer).success());
    assert_eq!(e.read("c"), "1");
}

#[test]
fn a_task_whose_process_is_killed_by_a_signal_has_its_group_stopped() {
    // The task execs `nicely run`, which is killed: the task was cancelled, so what it ran goes
    // before its grant does.
    let e = Env::new("runsig", &["--pool", "2", "--mem-budget", "4000"]);
    let outer = e
        .nicely(&[
            "--cpus",
            "2",
            "--",
            NICELY,
            "run",
            "-n",
            "2",
            "--",
            "sh",
            "-c",
            "echo $PPID > run; echo $$ > cmd; exec ./hold",
        ])
        .spawn()
        .unwrap();
    let cmd = e.pid("cmd");
    unsafe { libc::kill(e.pid("run"), libc::SIGKILL) };
    assert!(!finish(outer).success());
    until("the command stopped", || (!running(cmd)).then_some(()));
}

/// A command that counts each SIGTERM it's delivered (`got`: one `t` each, through a wakeup fd, so
/// two deliveries are two) and runs until `go` exists, then writes `exited`. With KICK set, it
/// first sends that pid SIGTERM.
const COUNT_TERMS: &str = "
import os, select, signal
r, w = os.pipe()
os.set_blocking(w, False)
signal.set_wakeup_fd(w)
signal.signal(signal.SIGTERM, lambda *a: None)
open('cmd.tmp', 'w').write(str(os.getpid()))
os.rename('cmd.tmp', 'cmd')
if 'KICK' in os.environ:
    os.kill(int(os.environ['KICK']), signal.SIGTERM)
while not os.path.exists('go'):
    if select.select([r], [], [], 0.02)[0]:
        n = len(os.read(r, 64))
        with open('got', 'a') as f:
            f.write('t' * n)
open('exited', 'w').close()
";

#[test]
fn nicely_run_in_a_task_leaves_signals_to_the_kernel() {
    let e = Env::new("runterm", &["--pool", "2", "--mem-budget", "4000"]);
    let script =
        "\"$1\" run -n 2 -- python3 -c \"$COUNT\" & echo $! > run; wait; exec ./hold alive";
    let outer = e
        .task("2", script)
        .env("COUNT", COUNT_TERMS)
        .stderr(e.file("err"))
        .spawn()
        .unwrap();
    let cmd = e.pid("cmd");
    // At `nicely run` alone: it ends, passing nothing on, and its command carries on in the task.
    let run = e.pid("run");
    unsafe { libc::kill(run, libc::SIGTERM) };
    until("nicely run ended", || (!running(run)).then_some(()));
    assert!(running(cmd));
    assert_eq!(e.read("got"), "");
    // At the task's group (the wrapper passes its own on): the kernel delivers it to the command,
    // once.
    unsafe { libc::kill(outer.id() as i32, libc::SIGTERM) };
    until("a delivery", || (e.read("got") == "t").then_some(()));
    e.go("go");
    wait_for(&e.dir.join("exited"));
    assert!(!finish(outer).success());
    assert_eq!(e.read("got"), "t");
    only_job_report(&e.read("err"), "Terminated");
}

#[test]
fn a_group_sigterm_while_nicely_run_starts_its_command_reaches_the_command_once() {
    let e = Env::new("runkick", &["--pool", "2", "--mem-budget", "4000"]);
    // The command signals the task's group as soon as it can count: `nicely run` is just past
    // starting it.
    let script = "KICK=$PPID \"$1\" run -n 2 -- python3 -c \"$COUNT\"";
    let outer = e
        .task("2", script)
        .env("COUNT", COUNT_TERMS)
        .spawn()
        .unwrap();
    until("a delivery", || (e.read("got") == "t").then_some(()));
    e.go("go");
    wait_for(&e.dir.join("exited"));
    assert!(!finish(outer).success());
    assert_eq!(e.read("got"), "t");
}

#[test]
fn a_task_that_dies_of_sigpipe_was_not_cancelled_so_what_it_left_running_stays() {
    let e = Env::new("pipe", &["--pool", "2", "--mem-budget", "4000"]);
    let outer = e
        .nicely(&[
            "--cpus",
            "2",
            "--",
            "sh",
            "-c",
            "./hold release & echo $! > helper; kill -PIPE $$",
        ])
        .spawn()
        .unwrap();
    assert!(!finish(outer).success());
    let helper = e.pid("helper");
    assert!(running(helper), "the helper was stopped");
    e.go("release");
    until("the helper ended", || (!running(helper)).then_some(()));
}

#[test]
fn a_task_killed_by_sigkill_was_cancelled_so_what_it_left_running_is_stopped() {
    let e = Env::new("kill9", &["--pool", "2", "--mem-budget", "4000"]);
    let outer = e
        .nicely(&[
            "--cpus",
            "2",
            "--",
            "sh",
            "-c",
            "./hold release & echo $! > helper; kill -KILL $$",
        ])
        .spawn()
        .unwrap();
    assert_eq!(finish(outer).code(), Some(128 + libc::SIGKILL));
    let helper = e.pid("helper");
    until("the helper stopped", || (!running(helper)).then_some(()));
}

#[test]
fn nicely_run_with_a_parent_that_is_gone_leases_from_the_server_and_says_so() {
    // A process that outlived its task inherits NICELY_PARENT, naming a task that isn't among its
    // ancestors any more.
    let e = Env::new("runstale", &["--pool", "8", "--mem-budget", "4000"]);
    let mut dead = Command::new("true").spawn().unwrap();
    dead.wait().unwrap();
    let gone = e.dir.join(format!("n{}.sock", dead.id()));
    let out = e
        .nicely(&[
            "run",
            "-n",
            "8",
            "--",
            "sh",
            "-c",
            "echo $NICELY_GRANTED ${NICELY_PARENT-unset} > g",
        ])
        .env("NICELY_PARENT", &gone)
        .env("NICELY_CPUS", "3")
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        format!(
            "nicely: no task serves NICELY_PARENT={}: asking the server instead\n",
            gone.display()
        )
    );
    assert_eq!(e.read("g"), "8 unset");
    assert!(e.read("server.jsonl").contains("\"ev\":\"request\""));
}

#[test]
fn nicely_run_under_a_live_task_uses_its_private_jobserver_however_busy_the_tasks_socket() {
    // The task (here the test, an ancestor) is alive but its socket takes no connection: whether
    // it's saturated or not listening, the task is there, so the grant bounds a private jobserver.
    let e = Env::new("runbusy", &["--pool", "8", "--mem-budget", "4000"]);
    let parent = e.dir.join(format!("n{}.sock", std::process::id()));
    let out = e
        .nicely(&[
            "run",
            "-n",
            "8",
            "--",
            "sh",
            "-c",
            "echo $NICELY_GRANTED > g",
        ])
        .env("NICELY_PARENT", &parent)
        .env("NICELY_CPUS", "3")
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(String::from_utf8_lossy(&out.stderr), "");
    assert_eq!(e.read("g"), "3");
    assert!(!e.read("server.jsonl").contains("\"ev\":\"request\""));
}
