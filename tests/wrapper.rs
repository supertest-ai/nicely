//! End-to-end tests of `nicely --cpus ... -- cmd` against a real `nicely serve`.
use std::fs;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

/// The wire protocol the server on `sock` says it speaks, from its identity beside the socket.
fn proto(sock: &Path) -> u64 {
    let id = fs::read_to_string(format!("{}.identity.json", sock.display())).unwrap();
    serde_json::from_str::<serde_json::Value>(&id).unwrap()["protocol"]
        .as_u64()
        .unwrap()
}

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";
/// How long a test waits for a condition or a process before calling it hung. Only a hang guard:
/// no test depends on anything happening within a given time, so a loaded machine is just slower.
const GUARD: Duration = Duration::from_secs(30);

struct Env {
    dir: PathBuf,
    server: Child,
    machine: &'static str,
}

impl Env {
    /// A server with its own socket and runtime dir. Short paths: macOS sockets max out at 104 bytes.
    fn new(tag: &str, serve_args: &[&str]) -> Env {
        Self::with_machine(tag, serve_args, MACHINE)
    }

    fn with_machine(tag: &str, serve_args: &[&str], machine: &'static str) -> Env {
        Self::serving_from(Path::new(NICELY), tag, serve_args, machine)
    }

    /// A server run from the executable at `exe`.
    fn serving_from(exe: &Path, tag: &str, serve_args: &[&str], machine: &'static str) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("lw-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let server = Command::new(exe)
            .args(["serve", "--no-feedback"])
            .args(serve_args)
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir) // the event record per test, not the user's
            .env("NICELY_LOG", dir.join("server.jsonl"))
            .env("NICELY_TEST_MACHINE", machine)
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let e = Env {
            dir,
            server,
            machine,
        };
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

    fn go(&self, f: &str) {
        fs::write(self.dir.join(f), "").unwrap();
    }

    fn nicely(&self, args: &[&str]) -> Command {
        let mut c = Command::new(NICELY);
        c.args(args)
            .env("NICELY", "1")
            .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
            .env("NICELY_SOCK", self.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &self.dir)
            .env("NICELY_CGROUP", "0")
            .env("XDG_STATE_HOME", &self.dir)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_CLASS")
            .env_remove("NICELY_GROUP")
            .env_remove("NICELY_TASK_ID")
            .env_remove("NICELY_TAGS")
            .env("NICELY_TEST_MACHINE", self.machine) // a server it starts, if any
            .current_dir(&self.dir);
        unsafe {
            // Detach from any controlling terminal the test runner inherits so non-TTY process-
            // group and crash-reclaim tests behave the same interactively as in CI.
            c.pre_exec(|| {
                let _ = libc::setsid();
                Ok(())
            });
        }
        c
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
            r#"sh -c 'trap "touch worker-stopped; exit 0" TERM; touch worker-ready;
                while [ -f worker-ready ]; do sleep 0.02; done' & echo $$ > pid; wait"#,
        ])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("pid"));
    wait_for(&e.dir.join("worker-ready"));
    let b = e
        .nicely(&["--cpus", "1", "--key", "b", "--", "true"])
        .spawn()
        .unwrap();
    until_listed(&e, "queue", "b");
    a.kill().unwrap(); // SIGKILL: no DONE, no cleanup in the wrapper
    a.wait().unwrap();
    // The command waits indefinitely unless the server reclaims its grant and stops it.
    assert!(finish(b).success());
    // The orphaned command was stopped too.
    let pid = e.pid("pid");
    until("orphaned command stopped", || {
        (unsafe { libc::kill(pid, 0) } != 0).then_some(())
    });
    wait_for(&e.dir.join("worker-stopped"));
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

/// Off with --off-cpus: the command runs at that width (capped at the machine), not the ceiling.
#[test]
fn when_off_it_runs_at_the_off_width_instead_of_the_ceiling() {
    let e = Env::new("offw", &["--pool", "4"]);
    for (cpus, off, want) in [
        ("1..", "2", "2 2 200 2"),
        ("2..6", "1", "1 1 100 1"),
        ("1..2", "99", "8 8 800 8"),
    ] {
        let out = e
            .nicely(&[
                "--cpus",
                cpus,
                "--off-cpus",
                off,
                "--mem-per-worker",
                "100M",
                "--",
                "sh",
                "-c",
                "echo {cpus} {workers} {mem} $NICELY_CPUS",
            ])
            .env("NICELY", "0")
            .output()
            .unwrap();
        assert!(out.status.success(), "{cpus} {off}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            want,
            "--cpus {cpus} --off-cpus {off}"
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stderr),
            "",
            "{cpus} {off}: no output"
        );
    }
    assert!(
        !e.read("server.jsonl").contains("\"want\""),
        "the server saw a request"
    );
}

/// Governed, --off-cpus changes nothing: the grant follows --cpus.
#[test]
fn when_governed_the_off_width_is_ignored() {
    let e = Env::new("offg", &["--pool", "4", "--reserve", "0"]);
    let out = e
        .nicely(&[
            "--cpus",
            "2..2",
            "--off-cpus",
            "1",
            "--",
            "sh",
            "-c",
            "echo {cpus}",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "2");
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
fn memory_history_raises_the_declaration_but_never_lowers_it() {
    let e = Env::new("hist", &["--pool", "4", "--mem-budget", "8000"]);
    // Over-declared (1 GB per worker, really ~200 MB): the declaration stands, run after run.
    let r = history_runs(&e, "over", "1G", 200, 3, true);
    assert!(r.iter().all(|x| x.1), "{r:?}");
    assert!(r.iter().all(|x| x.0 == 1024), "{r:?}");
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

#[test]
fn a_task_that_declared_no_memory_is_charged_from_history_but_never_killed_for_it() {
    // A `docker build` measures only the client: its history may say a few MB while the build it
    // asked for uses gigabytes. Without a declaration, history is a charge, not a limit.
    let e = Env::new("nodecl", &["--pool", "2", "--mem-budget", "4000"]);
    let cgroups: &[&str] = if cfg!(target_os = "linux") {
        &["0", "1"] // the watchdog, then the scope or slice
    } else {
        &["0"]
    };
    for cgroup in cgroups {
        let key = format!("nodecl-{cgroup}");
        let run = |code: &str| {
            e.nicely(&[
                "--cpus",
                "1",
                "--key",
                &key,
                "--",
                "sh",
                "-c",
                &format!("echo {{mem}} >> m-{key}; exec python3 -c \"{code}\""),
            ])
            .env("NICELY_CGROUP", cgroup)
            .output()
            .unwrap()
        };
        // A small first run: history now sizes the task at a few tens of MB.
        assert!(run(&hog(30, 0.5)).status.success());
        // Then it uses far more than any cap on that grant would allow.
        let out = run(&hog(600, 0.5));
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "NICELY_CGROUP={cgroup}: {err}");
        assert!(!err.contains("killed"), "NICELY_CGROUP={cgroup}: {err}");
        let grants: Vec<u64> = e
            .read(&format!("m-{key}"))
            .lines()
            .map(|l| l.parse().unwrap())
            .collect();
        assert!(
            grants[1] > 0 && grants[1] < 600,
            "charged what history measured: {grants:?}"
        );
        let h = history(&e, &key);
        assert!(!h[1].ends_with(" killed"), "history: {h:?}");
    }
}

#[test]
fn an_unmeasured_task_is_granted_what_it_declared_whatever_its_history_says() {
    // Its real work runs elsewhere (a `docker build`, in the daemon): what nicely measured of it
    // neither sizes nor narrows it, and doesn't size the task's measured runs either.
    let e = Env::new(
        "unmeas",
        &["--pool", "8", "--mem-budget", "4000", "--sched", "group"],
    );
    let run = |flags: &[&str], mb: u32, f: &str| {
        let mut args = vec!["--cpus", "2..8", "--key", "u"];
        args.extend(flags);
        let script = format!(
            "echo {{cpus}} {{mem}} > {f}; exec python3 -c \"{}\"",
            hog(mb, 0.3)
        );
        args.extend(["--", "sh", "-c", &script]);
        let out = e.nicely(&args).output().unwrap();
        assert!(
            out.status.success(),
            "{flags:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let got: Vec<u64> = e
            .read(f)
            .split_whitespace()
            .map(|v| v.parse().unwrap())
            .collect();
        (got[0], got[1])
    };
    // A measured run that declared no memory (so no cap): 300 MB, next to no CPU at 8 workers.
    assert_eq!(run(&[], 300, "a").0, 8);
    // Unmeasured: its whole declared width and memory, though history says 2 CPUs and more memory.
    assert_eq!(run(&["--mem", "1G", "--unmeasured"], 900, "b"), (8, 1024));
    // A measured run again: sized by the measured run alone (2 CPUs, the 300 MB), not the
    // unmeasured one's 900 MB.
    let (cpus, mem) = run(&[], 300, "c");
    assert_eq!(cpus, 2);
    assert!((300..900).contains(&mem), "{mem} MB");
}

/// The history file path the wrapper keeps for `key` under the test's state dir.
fn history_file(e: &Env, key: &str) -> PathBuf {
    let dir = e.dir.join("nicely/mem");
    fs::read_dir(&dir)
        .unwrap()
        .map(|d| d.unwrap().path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(&format!("{key}-"))
        })
        .unwrap_or_else(|| panic!("no history for {key} in {}", dir.display()))
}

/// The lines of the memory/duration history the wrapper keeps for `key` under the test's state dir.
fn history(e: &Env, key: &str) -> Vec<String> {
    fs::read_to_string(history_file(e, key))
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
        (unsafe { libc::kill(pid, 0) } != 0).then_some(())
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
        .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env("NICELY_CGROUP", "0")
        .env("XDG_STATE_HOME", &e.dir)
        .env("NICELY_TEST_MACHINE", MACHINE)
        // A real moon is no nicely: this one must stay itself, not hand `run` off to the server's
        // binary (on Linux the hand-off replaces this process, and its name, in place).
        .env("NICELY_HANDOFF", "1")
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
        .env("XDG_CONFIG_HOME", "/nonexistent")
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
    // A history for the holder (1 CPU of 2, leaving 1 CPU free so app:b would fit now and is
    // genuinely held by app:a's EASY reservation rather than a CPU shortfall).
    let c = e
        .nicely(&["--cpus", "1", "--key", "h", "--", "sleep", "1"])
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
    fs::write(&f, "1 1 600000\n").unwrap();
    let holder = e
        .nicely(&["--cpus", "1", "--key", "h", "--", &e.hold()])
        .spawn()
        .unwrap();
    until_listed(&e, "running", "h");
    let waiter = |target: &str, cpus: &str| {
        let err = fs::File::create(e.dir.join(format!("{target}.err"))).unwrap();
        (
            Instant::now(),
            e.nicely(&["--cpus", cpus, "--", "true"])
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
    let (ta, a) = waiter("app:a", "2");
    until_listed(&e, "queue", "app:a");
    let (tb, b) = waiter("app:b", "1");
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

fn descriptor_probe(dir: &Path) -> PathBuf {
    let script = dir.join("descriptor_probe.py");
    fs::write(
        &script,
        r#"
import os
import select

flags = os.environ["MAKEFLAGS"].split()
auth = next(flag.split("=", 1)[1] for flag in flags if flag.startswith("--jobserver-fds="))
read_fd, write_fd = map(int, auth.split(","))
assert select.select([read_fd], [], [], 5)[0], "jobserver never supplied a token"
token = os.read(read_fd, 1)
assert token, "jobserver closed without supplying a token"
assert os.write(write_fd, token) == 1
print(os.environ["NICELY_GRANTED"])
"#,
    )
    .unwrap();
    script
}

#[test]
fn nicely_run_in_a_task_holding_the_whole_pool_runs_on_a_private_jobserver() {
    let e = Env::new("priv-js", &["--pool", "2", "--mem-budget", "4000"]);
    let probe = descriptor_probe(&e.dir);
    let out = e
        .nicely(&[
            "--cpus",
            "2",
            "--",
            "sh",
            "-c",
            r#""$1" run -n 2 -- python3 "$2" && "$1" run -n 8 -- python3 "$2""#,
            "sh",
            NICELY,
            probe.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stdout), "2\n2\n");
}

#[test]
fn a_top_level_nicely_run_unlinks_its_fifo_when_its_command_cannot_start() {
    let e = Env::new("run-miss", &["--pool", "4", "--mem-budget", "4000"]);
    let out = Command::new(NICELY)
        .args(["run", "-n", "2", "--", "./missing"])
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env_remove("NICELY_PARENT")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(127), "{out:?}");
    let rt = e.dir.join(format!("nicely-{}", unsafe { libc::getuid() }));
    let leftover: Vec<_> = fs::read_dir(&rt)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|ent| ent.file_name().to_string_lossy().ends_with(".fifo"))
        .collect();
    assert!(leftover.is_empty(), "leftover fifos: {leftover:?}");
}

#[test]
fn nicely_run_leaves_no_fifo_when_its_command_cannot_start() {
    let e = Env::new("priv-miss", &["--pool", "4", "--mem-budget", "4000"]);
    let out = e
        .nicely(&[
            "--cpus",
            "2",
            "--",
            "sh",
            "-c",
            r#"unset NICELY_CPUS; "$1" run -n 1048576 -- ./missing"#,
            "sh",
            NICELY,
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(127), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("./missing"), "{stderr}");
    // No leftover private fifos in runtime dir.
    let rt = e.dir.join(format!("nicely-{}", unsafe { libc::getuid() }));
    let leftover: Vec<_> = fs::read_dir(&rt)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|ent| ent.file_name().to_string_lossy().ends_with(".fifo"))
        .collect();
    assert!(leftover.is_empty(), "leftover fifos: {leftover:?}");
}

#[test]
fn nicely_run_with_a_parent_that_is_gone_leases_from_the_server_and_says_so() {
    let e = Env::new("stale-par", &["--pool", "4", "--mem-budget", "4000"]);
    let stale = e.dir.join("n999999.sock");
    let out = Command::new(NICELY)
        .args([
            "run",
            "-n",
            "4",
            "--",
            "sh",
            "-c",
            r#"printf "%s|%s\n" "$NICELY_GRANTED" "${NICELY_PARENT:-unset}""#,
        ])
        .env("NICELY_SOCK", e.dir.join("s"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env("NICELY_PARENT", &stale)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let expected = format!(
        "nicely: no task serves NICELY_PARENT={}: asking the server instead",
        stale.display()
    );
    assert!(stderr.contains(&expected), "stderr: {stderr}");
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "4|unset");
}

#[test]
fn nicely_run_under_a_runtime_dir_with_a_space_publishes_descriptor_jobserver() {
    let base = PathBuf::from("/tmp").join(format!("nw space-{}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(&base).unwrap();
    let e = Env::new("space-js", &["--pool", "2", "--mem-budget", "4000"]);
    let probe = descriptor_probe(&e.dir);
    let out = e
        .nicely(&[
            "--cpus",
            "2",
            "--",
            "sh",
            "-c",
            r#""$1" run -n 2 -- python3 "$2""#,
            "sh",
            NICELY,
            probe.to_str().unwrap(),
        ])
        .env("XDG_RUNTIME_DIR", &base)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "2");
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn issue_34_younger_lease_never_overtakes_queued_head_e2e_in_easy_and_group() {
    for mode in ["easy", "group"] {
        let e = Env::new(
            &format!("i34-{mode}"),
            &["--pool", "4", "--reserve", "0", "--sched", mode],
        );
        let holder = e
            .nicely(&["--cpus", "4", "--", &e.hold()])
            .env("MOON_TARGET", "app:holder")
            .spawn()
            .unwrap();
        until_listed(&e, "running", "app:holder");

        let head = e
            .nicely(&[
                "--cpus",
                "4",
                "--",
                "sh",
                "-c",
                "touch head_started; while [ ! -e head_go ]; do sleep 0.02; done",
            ])
            .env("MOON_TARGET", "app:head")
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        until_listed(&e, "queue", "app:head");

        let lease = Command::new(NICELY)
            .args([
                "run",
                "-n",
                "1",
                "--class",
                "background",
                "--",
                "sh",
                "-c",
                "touch lease_started",
            ])
            .env("NICELY_SOCK", e.dir.join("s"))
            .env("XDG_RUNTIME_DIR", &e.dir)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_PARENT_START")
            .current_dir(&e.dir)
            .spawn()
            .unwrap();

        until("the server receives the younger lease", || {
            fs::read_dir(e.dir.join("nicely"))
                .ok()?
                .flatten()
                .find_map(|entry| {
                    if !entry.file_name().to_string_lossy().starts_with("inputs-") {
                        return None;
                    }
                    let trace = fs::read_to_string(entry.path()).ok()?;
                    trace
                        .lines()
                        .any(|line| {
                            let Ok(packet) = serde_json::from_str::<serde_json::Value>(line) else {
                                return false;
                            };
                            packet["kind"]["frame"]["cmd"] == "req"
                                && packet["kind"]["frame"]["class"] == "background"
                        })
                        .then_some(())
                })
        });
        assert!(
            !e.dir.join("lease_started").exists(),
            "{mode}: younger lease started while 4-CPU holder ran"
        );
        // Release holder: 4-CPU head MUST start ahead of the younger lease!
        e.go("go");
        assert!(finish(holder).success());
        until("head started", || {
            e.dir.join("head_started").exists().then_some(())
        });
        assert!(
            !e.dir.join("lease_started").exists(),
            "{mode}: younger lease overtook 4-CPU head!"
        );
        e.go("head_go");
        assert!(finish(head).success());
        assert!(finish(lease).success());
        assert!(e.dir.join("lease_started").exists());
    }
}

#[test]
fn a_task_killed_by_sigkill_stops_its_group_while_sigpipe_leaves_helpers() {
    let e = Env::new("sig-cancel", &["--pool", "2", "--mem-budget", "4000"]);
    // 1. SIGKILL to command leader -> wrapper cancels the rest of the process group.
    let kill_script = "sleep 30 & echo $! > helper.pid; echo $$ > leader.pid; sleep 30";
    let child = e
        .nicely(&["--cpus", "1", "--", "sh", "-c", kill_script])
        .spawn()
        .unwrap();
    let lpid = e.pid("leader.pid");
    let hpid = e.pid("helper.pid");
    unsafe { libc::kill(lpid, libc::SIGKILL) };
    let st = finish(child);
    assert_eq!(st.code(), Some(137));
    until("helper stopped by wrapper SIGTERM", || {
        (unsafe { libc::kill(hpid, 0) != 0 }).then_some(())
    });

    // 2. SIGPIPE to command leader -> NOT cancellation, helper stays alive until we stop it.
    let pipe_script = "sleep 30 & echo $! > pipe_helper.pid; kill -PIPE $$";
    let child2 = e
        .nicely(&["--cpus", "1", "--", "sh", "-c", pipe_script])
        .spawn()
        .unwrap();
    let st2 = finish(child2);
    assert_eq!(st2.code(), Some(128 + libc::SIGPIPE));
    let phpid: i32 = e.read("pipe_helper.pid").parse().unwrap();
    assert_eq!(
        unsafe { libc::kill(phpid, 0) },
        0,
        "SIGPIPE must not cancel helper"
    );
    unsafe { libc::kill(phpid, libc::SIGKILL) };
}

#[test]
fn open_ended_cpu_ranges_scale_to_machine_and_govern_cleanly() {
    // 1. Idle 8-core machine: both 1.. and 1..all get all 8 CPUs, and share room under contention.
    let e = Env::new("open-idle", &["--mem-budget", "16000", "--reserve", "0"]);
    for (i, spec) in ["1..", "1..all"].into_iter().enumerate() {
        let key = format!("open-idle-{i}");
        let out = e
            .nicely(&[
                "--cpus",
                spec,
                "--key",
                &key,
                "--",
                "sh",
                "-c",
                "echo {cpus} {workers} {mem}",
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "{spec}: {out:?}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            "8 8 0",
            "{spec}"
        );
    }

    let holder = e
        .nicely(&["--cpus", "5", "--", "sh", "-c", "touch held; exec ./hold"])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("held"));
    for (i, spec) in ["1..", "1..all"].into_iter().enumerate() {
        let key = format!("open-contention-{i}");
        let out = e
            .nicely(&[
                "--cpus",
                spec,
                "--key",
                &key,
                "--",
                "sh",
                "-c",
                "echo {cpus}",
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "{spec} under contention: {out:?}");
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "3", "{spec}");
    }
    e.go("go");
    assert!(finish(holder).success());

    // 2. Memory bounds workers with --mem-per-worker (and fixed --mem).
    let em = Env::new("open-mem", &["--pool", "8", "--mem-budget", "1000"]);
    let out = em
        .nicely(&[
            "--cpus",
            "1..",
            "--mem-per-worker",
            "300M",
            "--key",
            "open-mem-per-worker",
            "--",
            "sh",
            "-c",
            "echo {cpus} {workers} {mem}",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "3 3 900");

    let out = em
        .nicely(&[
            "--cpus",
            "1..all",
            "--mem",
            "100M",
            "--mem-per-worker",
            "300M",
            "--key",
            "open-mem-fixed-and-per-worker",
            "--",
            "sh",
            "-c",
            "echo {cpus} {workers} {mem}",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "3 3 1000");

    // 3. Edge case: A > machine_cpus (4.. and 4..all on a 2-core machine match 4..4).
    let small = Env::with_machine(
        "open-small",
        &["--mem-budget", "4000", "--reserve", "0"],
        "cpus=2,mem_avail=4000",
    );
    for (i, spec) in ["4..", "4..all", "4..4"].into_iter().enumerate() {
        let key = format!("open-small-{i}");
        let out = small
            .nicely(&[
                "--cpus",
                spec,
                "--mem-per-worker",
                "250M",
                "--key",
                &key,
                "--",
                "sh",
                "-c",
                "echo {cpus} {workers} {mem}",
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "{spec} on 2-core: {out:?}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            "2 2 500",
            "{spec} on 2-core"
        );
    }

    // 4. Nested wrappers with open-ended ranges subdivide the parent's grant without deadlocking.
    // Put the inner invocations in a script so the outer wrapper does not substitute their `{cpus}`/`{mem}`.
    fs::write(
        e.dir.join("open-inner.sh"),
        "nicely --cpus 1.. --mem-per-worker 200M --key open-nested-1 -- sh -c 'echo {cpus} {mem}'\n\
         nicely --cpus 1..all --mem-per-worker 200M --key open-nested-2 -- sh -c 'echo {cpus} {mem}'\n\
         nicely --cpus 4.. --key open-nested-3 -- sh -c 'echo {cpus}'\n",
    )
    .unwrap();
    let nested = e
        .nicely(&[
            "--cpus",
            "3",
            "--mem",
            "900M",
            "--key",
            "open-nested-outer",
            "--",
            "sh",
            "open-inner.sh",
        ])
        .env(
            "PATH",
            format!(
                "{}:{}",
                Path::new(NICELY).parent().unwrap().display(),
                std::env::var("PATH").unwrap()
            ),
        )
        .output()
        .unwrap();
    assert!(nested.status.success(), "{nested:?}");
    assert_eq!(
        String::from_utf8_lossy(&nested.stdout).trim(),
        "3 600\n3 600\n3"
    );
}

#[test]
fn without_a_task_slice_a_task_never_sees_a_cgroup_parent() {
    // NICELY_CGROUP=0 (and macOS): no slice, so a stale value from the caller mustn't reach the task's command,
    // where `docker create --cgroup-parent` would put containers somewhere nobody measures.
    let e = Env::new("nocgp", &["--pool", "2", "--mem-budget", "4000"]);
    let out = e
        .nicely(&[
            "--cpus",
            "1",
            "--",
            "sh",
            "-c",
            "echo \"${NICELY_CGROUP_PARENT-none}\" > cgp",
        ])
        .env("NICELY_CGROUP_PARENT", "stale.slice")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(e.read("cgp"), "none");
}

fn is_valid_task_id(s: &str) -> bool {
    s.len() == 16
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn extract_task_id<'a>(container_args: &'a str, expected_prefix: &str) -> &'a str {
    let id = container_args
        .strip_prefix(expected_prefix)
        .unwrap_or_else(|| {
            panic!("expected prefix {expected_prefix:?} in container args {container_args:?}")
        });
    assert!(
        is_valid_task_id(id),
        "expected 16-char lowercase hex task id, got {id:?}"
    );
    id
}

fn task_events(dir: &Path) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    for f in fs::read_dir(dir.join("nicely"))
        .into_iter()
        .flatten()
        .flatten()
    {
        let name = f.file_name().to_string_lossy().into_owned();
        if !(name.starts_with("events-") && name.ends_with(".jsonl")) {
            continue;
        }
        for line in fs::read_to_string(f.path()).unwrap_or_default().lines() {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(line)
                && v["kind"] == "task"
            {
                out.push(v);
            }
        }
    }
    out
}

#[test]
fn container_args_reflect_the_tasks_grant_and_stay_empty_when_ungoverned() {
    let e = Env::new("cargs", &["--pool", "4", "--mem-budget", "4000"]);

    // Without a task slice (`Env::nicely` sets NICELY_CGROUP=0), declared memory caps each
    // container at the task's hard cap (100M -> max(150, 100 + 256) = 356m), and NICELY_TASK_ID
    // matches the label value.
    let out = e
        .nicely(&[
            "--cpus",
            "2",
            "--mem",
            "100M",
            "--",
            "sh",
            "-c",
            "printf '%s|%s\\n' \"$NICELY_TASK_ID\" \"$NICELY_CONTAINER_ARGS\"",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let line1 = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let (env_id1, args1) = line1.split_once('|').expect("env|args");
    let id1 = extract_task_id(
        args1,
        "--memory=356m --memory-swap=356m --label=nicely.task=",
    );
    assert_eq!(env_id1, id1);

    // Without declared memory there is no cap to pass, and each task gets a distinct task id.
    let out = e
        .nicely(&[
            "--cpus",
            "2",
            "--",
            "sh",
            "-c",
            "printf '%s|%s\\n' \"$NICELY_TASK_ID\" \"$NICELY_CONTAINER_ARGS\"",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let line2 = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let (env_id2, args2) = line2.split_once('|').expect("env|args");
    let id2 = extract_task_id(args2, "--label=nicely.task=");
    assert_eq!(env_id2, id2);
    assert_ne!(id1, id2, "separate tasks must receive distinct task ids");

    // Nested governed task keeps its parent's NICELY_TASK_ID and NICELY_CONTAINER_ARGS.
    let out = e
        .nicely(&[
            "--cpus",
            "2",
            "--mem",
            "100M",
            "--",
            "sh",
            "-c",
            &format!(
                "printf '%s|%s\\n' \"$NICELY_TASK_ID\" \"$NICELY_CONTAINER_ARGS\"; {NICELY} --cpus 1 -- sh -c 'printf \"%s|%s\\n\" \"$NICELY_TASK_ID\" \"$NICELY_CONTAINER_ARGS\"'"
            ),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut lines = stdout.lines();
    let outer = lines.next().expect("outer output");
    let inner = lines.next().expect("inner output");
    let (outer_env_id, outer_args) = outer.split_once('|').expect("outer env|args");
    let outer_id = extract_task_id(
        outer_args,
        "--memory=356m --memory-swap=356m --label=nicely.task=",
    );
    assert_eq!(outer_env_id, outer_id);
    assert_eq!(inner, outer);
    assert_ne!(outer_id, id1);
    assert_ne!(outer_id, id2);

    // Governing off (NICELY=0): unset, even if stale values were in the caller's environment.
    let out = e
        .nicely(&[
            "--cpus",
            "2",
            "--mem",
            "100M",
            "--",
            "sh",
            "-c",
            "printf '%s|%s\\n' \"${NICELY_TASK_ID-unset}\" \"${NICELY_CONTAINER_ARGS-unset}\"",
        ])
        .env("NICELY", "0")
        .env("NICELY_TASK_ID", "stale-id")
        .env("NICELY_CONTAINER_ARGS", "--cpus=99 --label=nicely.task=1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "unset|unset");

    // Ungoverned fallback (no server reachable): unset, clearing any stale values.
    let out = e
        .nicely(&[
            "--cpus",
            "2",
            "--mem",
            "100M",
            "--",
            "sh",
            "-c",
            "printf '%s|%s\\n' \"${NICELY_TASK_ID-unset}\" \"${NICELY_CONTAINER_ARGS-unset}\"",
        ])
        .env("NICELY_SOCK", e.dir.join("missing.sock"))
        .env("NICELY_SUPERVISED", "1")
        .env("NICELY_TEST_START_MS", "50")
        .env("NICELY_TASK_ID", "stale-id")
        .env("NICELY_CONTAINER_ARGS", "--cpus=99 --label=nicely.task=1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "unset|unset");
}

#[test]
fn task_id_correlates_label_env_status_and_events_including_nested_tasks() {
    let e = Env::new("tid-corr", &["--pool", "4", "--mem-budget", "4000"]);
    let script = format!(
        "printf '%s|%s\\n' \"$NICELY_TASK_ID\" \"$NICELY_CONTAINER_ARGS\" > out.tmp && mv out.tmp out; {NICELY} --cpus 1 --key inner-1 -- sh -c 'printf \"%s|%s\\n\" \"$NICELY_TASK_ID\" \"$NICELY_CONTAINER_ARGS\" > nested_out.tmp && mv nested_out.tmp nested_out'; exec ./hold"
    );
    let child = e
        .nicely(&["--cpus", "2", "--key", "outer-1", "--", "sh", "-c", &script])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("out"));
    wait_for(&e.dir.join("nested_out"));

    let out = e.read("out");
    let (env_id, cargs) = out.split_once('|').expect("env|cargs");
    let label_id = extract_task_id(cargs, "--label=nicely.task=");
    assert_eq!(env_id, label_id);

    // Live server status exposes the exact same task_id.
    let running = until_listed(&e, "running", "outer-1");
    assert_eq!(
        running["task_id"].as_str(),
        Some(label_id),
        "status TaskView.task_id must match label and NICELY_TASK_ID: {running}"
    );

    e.go("go");
    assert!(finish(child).success());

    // Event record for the top-level task carries the same task_id.
    let ev = until("task event for outer-1", || {
        task_events(&e.dir)
            .into_iter()
            .find(|v| v["task"] == "outer-1")
    });
    assert_eq!(
        ev["task_id"].as_str(),
        Some(label_id),
        "event task_id must match label and status: {ev}"
    );

    // Nested task inherits the parent's env, label, and event task_id.
    assert_eq!(e.read("nested_out"), out);
    let nested_ev = until("nested task event for inner-1", || {
        task_events(&e.dir)
            .into_iter()
            .find(|v| v["task"] == "inner-1")
    });
    assert_eq!(
        nested_ev["task_id"].as_str(),
        Some(label_id),
        "nested event task_id must agree with parent label: {nested_ev}"
    );
}

#[test]
fn task_id_wire_compat_with_older_wrapper_and_older_server() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::{UnixListener, UnixStream};

    // 1. Newer server + older wrapper (WANT omits task_id=): granted cleanly; status & event omit task_id.
    let e = Env::new("tid-compat", &["--pool", "4", "--mem-budget", "4000"]);
    let mut s = UnixStream::connect(e.dir.join("s")).unwrap();
    writeln!(
        s,
        "WANT 1 1 0 0 background 0 g-old task=old-wrapper run=ci pid=99999 enforce=watchdog wait=1 proto={}",
        proto(&e.dir.join("s"))
    )
    .unwrap();
    let mut r = BufReader::new(s.try_clone().unwrap());
    let mut reply = String::new();
    r.read_line(&mut reply).unwrap();
    assert!(
        reply.starts_with("GRANT 1 0"),
        "expected GRANT for older wrapper, got {reply:?}"
    );
    let listed = until_listed(&e, "running", "old-wrapper");
    assert!(
        listed.get("task_id").is_none(),
        "older wrapper TaskView should omit task_id: {listed}"
    );
    writeln!(s, "EXIT 0 0\nDONE").unwrap();
    drop(r);
    drop(s);
    let ev = until("task event for old-wrapper", || {
        task_events(&e.dir)
            .into_iter()
            .find(|v| v["task"] == "old-wrapper")
    });
    assert!(
        ev.get("task_id").is_none(),
        "older wrapper TaskRecord should omit task_id: {ev}"
    );

    // 2. Older server + newer wrapper: an older server that ignores unknown WANT k=v fields
    //    (including task_id=) grants the newer wrapper cleanly, and WANT carries the same id.
    let fake_sock = e.dir.join("old-srv.sock");
    let listener = UnixListener::bind(&fake_sock).unwrap();
    let srv = std::thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(conn.try_clone().unwrap());
        let mut want = String::new();
        reader.read_line(&mut want).unwrap();
        assert!(want.starts_with("WANT "), "unexpected request: {want:?}");
        writeln!(conn, "GRANT 1 0").unwrap();
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            line.clear();
        }
        want
    });

    let out = e
        .nicely(&[
            "--cpus",
            "1",
            "--",
            "sh",
            "-c",
            "printf '%s|%s\\n' \"$NICELY_TASK_ID\" \"$NICELY_CONTAINER_ARGS\"",
        ])
        .env("NICELY_SOCK", &fake_sock)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let received_want = srv.join().unwrap();
    let line = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let (env_id, cargs) = line.split_once('|').expect("env|cargs");
    let label_id = extract_task_id(cargs, "--label=nicely.task=");
    assert_eq!(env_id, label_id);
    assert!(
        received_want
            .split_whitespace()
            .any(|tok| tok == format!("task_id={label_id}")),
        "WANT sent to server must carry matching task_id={label_id}: {received_want:?}"
    );
}

/// User + system seconds of a shell and its children, from `times` ("XmY.ZZs" each), in ms.
#[cfg(target_os = "linux")]
fn times_ms(times: &str) -> u64 {
    let s: f64 = times
        .split_whitespace()
        .filter_map(|t| {
            let (m, s) = t.strip_suffix('s')?.split_once('m')?;
            Some(m.parse::<f64>().ok()? * 60.0 + s.parse::<f64>().ok()?)
        })
        .sum();
    (s * 1000.0).round() as u64
}

/// CMD that starts SCRIPT as a systemd user service in the task's `$NICELY_CGROUP_PARENT`, the way
/// dockerd starts a container given `--cgroup-parent`: outside CMD's process tree. With `wait`, CMD
/// waits for it and fails with it.
#[cfg(target_os = "linux")]
fn in_cgroup_parent(script: &str, wait: bool) -> String {
    format!(
        "DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/$(id -u)/bus exec systemd-run --user -q {} --slice=\"$NICELY_CGROUP_PARENT\" -- {script}",
        if wait { "--wait" } else { "" }
    )
}

#[cfg(target_os = "linux")]
#[test]
fn work_in_the_tasks_cgroup_parent_is_capped_counted_and_attributed_to_the_task() {
    let e = Env::new("cgp", &["--pool", "4", "--mem-budget", "4000"]);
    let burn = e.dir.join("burn");
    // Two busy loops until `stop`; then their CPU time and the wall time they ran for.
    fs::write(
        &burn,
        "#!/bin/sh\ncd \"$(dirname \"$0\")\"\nb() { while [ ! -e stop ]; do :; done; }\nt0=$(date +%s%N)\nb & b & wait\nt1=$(date +%s%N)\necho $(( (t1 - t0) / 1000000 )) > wall\ntimes > svc\n",
    )
    .unwrap();
    Command::new("chmod")
        .arg("755")
        .arg(&burn)
        .status()
        .unwrap();
    let c = e
        .nicely(&[
            "--cpus",
            "1",
            "--key",
            "outside",
            "--",
            "sh",
            "-c",
            &format!(
                "printf '%s|%s\\n' \"$NICELY_CGROUP_PARENT\" \"$NICELY_CONTAINER_ARGS\" > cargs; {}",
                in_cgroup_parent(&burn.display().to_string(), true)
            ),
        ])
        .env("NICELY_CGROUP", "1")
        .spawn()
        .unwrap();
    // The server charges the service's CPU to the task while it runs, though no process of the
    // task's tree uses any.
    until("the server to count the service's CPU for the task", || {
        status_json(&e)["running"].as_array()?.first()?["cpu_ms"]
            .as_u64()
            .filter(|&ms| ms >= 1500)
    });
    e.go("stop");
    assert!(finish(c).success());
    // Containers get the same slice through $NICELY_CONTAINER_ARGS.
    let cargs_line = e.read("cargs");
    let (cgp, cargs) = cargs_line
        .split_once('|')
        .unwrap_or_else(|| panic!("unexpected cargs line: {cargs_line:?}"));
    assert!(!cgp.is_empty(), "expected non-empty NICELY_CGROUP_PARENT");
    extract_task_id(
        cargs,
        &format!("--cgroup-parent={cgp} --label=nicely.task="),
    );
    let svc = times_ms(&e.read("svc"));
    let wall: u64 = e.read("wall").parse().unwrap();
    // Capped at the grant's 1 CPU: two loops got no more than one core's time.
    assert!(
        svc <= wall * 13 / 10 + 100,
        "two loops used {svc} ms of CPU in {wall} ms under a 1-CPU grant"
    );
    // And counted in the task's history.
    let line = history(&e, "outside").pop().unwrap();
    let cpu: u64 = line
        .split_whitespace()
        .nth(3)
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("no CPU time in {line:?}"));
    assert!(
        cpu + 50 >= svc,
        "recorded {cpu} ms, the service used {svc} ms"
    );
    // So is the most it kept busy at once, which sizes its width (`history::cap`): about the one
    // core it was held to, though the task's own processes kept none busy.
    let peak_mc: u64 = line
        .split_whitespace()
        .nth(4)
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("no peak in {line:?}"));
    assert!(peak_mc >= 500, "recorded a peak of {peak_mc} mc: {line:?}");
}

#[cfg(target_os = "linux")]
#[test]
fn an_oom_kill_in_the_tasks_cgroup_parent_fails_the_task() {
    let e = Env::new("cgp-oom", &["--pool", "2", "--mem-budget", "1000"]);
    // Granted 100 MB (cap max(1.5x, +256 MB) = 356 MB, no swap); the service allocates 600 MB.
    let out = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "100M",
            "--",
            "sh",
            "-c",
            &in_cgroup_parent(
                "/usr/bin/env python3 -c 'b = bytearray(600 << 20); b[::4096] = b\"x\" * len(b[::4096])'",
                true,
            ),
        ])
        .env("NICELY_CGROUP", "1")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{err}");
    assert!(
        err.contains("nicely: killed, exceeded memory grant 100 MB"),
        "{err}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn work_left_in_the_tasks_cgroup_parent_stops_with_the_task() {
    // A container still running when CMD exits would otherwise keep using a grant that's been
    // given back.
    let e = Env::new("cgp-left", &["--pool", "2", "--mem-budget", "4000"]);
    let left = e.dir.join("left");
    fs::write(
        &left,
        "#!/bin/sh\necho $$ > \"$(dirname \"$0\")/left.pid\"\nexec sleep 300\n",
    )
    .unwrap();
    Command::new("chmod")
        .arg("755")
        .arg(&left)
        .status()
        .unwrap();
    let cmd = format!(
        "({}) && while [ ! -s left.pid ]; do sleep 0.02; done",
        in_cgroup_parent(&left.display().to_string(), false)
    );
    let out = e
        .nicely(&["--cpus", "1", "--", "sh", "-c", &cmd])
        .env("NICELY_CGROUP", "1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let pid = e.pid("left.pid");
    until("the service left behind to stop", || {
        (unsafe { libc::kill(pid, 0) } != 0).then_some(())
    });
}

#[cfg(target_os = "linux")]
#[test]
fn a_killed_wrappers_slice_and_sibling_scope_are_reaped_without_restarting_the_server() {
    // When a wrapper is SIGKILLed on Linux, the server must immediately kill and stop that
    // task's slice (including any sibling scope/container placed in it) without restarting the
    // server, while leaving a concurrent second task's slice untouched.
    let mut e = Env::new(
        "cgp-kill",
        &["--pool", "4", "--mem-budget", "4000", "--reserve", "0"],
    );
    let uid = unsafe { libc::getuid() };
    let user_cg = PathBuf::from(format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service"
    ));
    let test_pid = std::process::id();
    let sib1_unit = format!("nicely-test-sib1-{test_pid}");
    let sib2_unit = format!("nicely-test-sib2-{test_pid}");

    let launch_with_sibling = |e: &Env, tag: &str, unit: &str, hold_file: &str| {
        // Place the long-running child in a sibling scope under `$NICELY_CGROUP_PARENT`, in its
        // own session (`setsid`, so CMD's pgid SIGTERM cannot reach it) and ignoring SIGTERM
        // (like a container PID 1), so only the server's slice reap can kill and remove it.
        let cmd = format!(
            concat!(
                "printf '%s' \"$NICELY_CGROUP_PARENT\" > slice-{tag}.tmp && mv slice-{tag}.tmp slice-{tag}; ",
                "( DBUS_SESSION_BUS_ADDRESS=\"unix:path=/run/user/$(id -u)/bus\" ",
                "exec setsid systemd-run --user --scope -q --unit=\"{unit}\" --slice=\"$NICELY_CGROUP_PARENT\" ",
                "-- sh -c 'trap \"\" TERM; echo $$ > sib-{tag}.pid.tmp && mv sib-{tag}.pid.tmp sib-{tag}.pid; exec sleep 300' ",
                ") </dev/null >/dev/null 2>sib-{tag}.err & ",
                "exec ./hold {hold_file}"
            ),
            tag = tag,
            unit = unit,
            hold_file = hold_file
        );
        e.nicely(&[
            "--cpus",
            "1",
            "--key",
            &format!("slice-reap-{tag}"),
            "--",
            "sh",
            "-c",
            &cmd,
        ])
        .env("NICELY_CGROUP", "1")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
    };

    let mut a = launch_with_sibling(&e, "1", &sib1_unit, "hold1");
    let b = launch_with_sibling(&e, "2", &sib2_unit, "hold2");

    wait_for(&e.dir.join("slice-1"));
    wait_for(&e.dir.join("sib-1.pid"));
    wait_for(&e.dir.join("slice-2"));
    wait_for(&e.dir.join("sib-2.pid"));

    let slice1 = e.read("slice-1");
    let slice2 = e.read("slice-2");
    assert_eq!(slice1, format!("nicely_{}.slice", a.id()));
    assert_eq!(slice2, format!("nicely_{}.slice", b.id()));
    assert_ne!(slice1, slice2);

    let sib1_pid = e.pid("sib-1.pid");
    let sib2_pid = e.pid("sib-2.pid");

    let slice1_dir = user_cg.join(&slice1);
    let sib1_scope_dir = slice1_dir.join(format!("{sib1_unit}.scope"));
    let slice2_dir = user_cg.join(&slice2);
    let sib2_scope_dir = slice2_dir.join(format!("{sib2_unit}.scope"));

    assert!(
        slice1_dir.exists() && sib1_scope_dir.exists(),
        "expected task 1 slice and sibling scope to exist (err={:?})",
        e.read("sib-1.err")
    );
    assert!(
        slice2_dir.exists() && sib2_scope_dir.exists(),
        "expected task 2 slice and sibling scope to exist (err={:?})",
        e.read("sib-2.err")
    );

    // Confirm task 1 is running with a registered pgid and its sibling scope is in a distinct
    // process group.
    let t1_pgid = until("task 1 pgid in status", || {
        status_json(&e)["running"]
            .as_array()?
            .iter()
            .find(|t| t["task"] == "slice-reap-1")?["pgid"]
            .as_i64()
    }) as i32;
    let sib1_pgid = unsafe { libc::getpgid(sib1_pid) };
    assert_ne!(
        sib1_pgid, t1_pgid,
        "sibling scope must be in its own process group so pgid SIGTERM alone cannot stop it"
    );
    until_listed(&e, "running", "slice-reap-2");

    // SIGKILL the first wrapper: no DONE, no wrapper cleanup. Reap must happen without any
    // server restart (and even before the test reaps the dead wrapper process).
    a.kill().unwrap();

    let slice_active = |name: &str| {
        Command::new("systemctl")
            .args(["--user", "is-active", "--quiet", name])
            .env(
                "DBUS_SESSION_BUS_ADDRESS",
                format!("unix:path=/run/user/{uid}/bus"),
            )
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    };

    until(
        "first task slice and sibling scope to be reaped without restarting server",
        || {
            let dead = unsafe { libc::kill(sib1_pid, 0) } != 0;
            let dirs_gone = !sib1_scope_dir.exists() && !slice1_dir.exists();
            (dead && dirs_gone && !slice_active(&slice1)).then_some(())
        },
    );
    let _ = a.wait();

    // Server stayed running the whole time (no restart).
    assert!(
        e.server.try_wait().unwrap().is_none(),
        "server must remain running without restart"
    );

    // Second task's slice, sibling scope, and running status must be completely untouched.
    assert!(
        slice2_dir.exists(),
        "second task's slice must remain untouched"
    );
    assert!(
        sib2_scope_dir.exists(),
        "second task's sibling scope must remain untouched"
    );
    assert_eq!(
        unsafe { libc::kill(sib2_pid, 0) },
        0,
        "second task's sibling process must still be running"
    );
    let snap = status_json(&e);
    let running = snap["running"].as_array().unwrap();
    assert!(
        running.iter().any(|t| t["task"] == "slice-reap-2"),
        "second task must still be running: {snap}"
    );
    assert!(
        !running.iter().any(|t| t["task"] == "slice-reap-1"),
        "first task must no longer be running: {snap}"
    );

    // Cleanly finish the second task and verify its slice and sibling scope stop too.
    e.go("hold2");
    assert!(finish(b).success());
    until("second task slice and sibling to stop cleanly", || {
        let dead = unsafe { libc::kill(sib2_pid, 0) } != 0;
        (dead && !slice2_dir.exists()).then_some(())
    });
}

/// Starts the empty transient slice `name` under this user's manager, as a wrapper does.
#[cfg(target_os = "linux")]
fn start_user_slice(name: &str) {
    let ok = |c: &mut Command| {
        c.env("DBUS_SESSION_BUS_ADDRESS", user_bus())
            .stdout(Stdio::null())
            .status()
            .unwrap()
            .success()
    };
    assert!(ok(Command::new("busctl").args([
        "--user",
        "call",
        "org.freedesktop.systemd1",
        "/org/freedesktop/systemd1",
        "org.freedesktop.systemd1.Manager",
        "StartTransientUnit",
        "ssa(sv)a(sa(sv))",
        name,
        "fail",
        "0",
        "0",
    ])));
    assert!(ok(Command::new("systemctl").args(["--user", "start", name])));
}

#[cfg(target_os = "linux")]
fn user_bus() -> String {
    format!("unix:path=/run/user/{}/bus", unsafe { libc::getuid() })
}

/// Slices a test made, stopped with whatever is in them when it ends, pass or fail.
#[cfg(target_os = "linux")]
struct UserSlices(Vec<String>);

#[cfg(target_os = "linux")]
impl Drop for UserSlices {
    fn drop(&mut self) {
        let _ = Command::new("systemctl")
            .args(["--user", "stop"])
            .args(&self.0)
            .env("DBUS_SESSION_BUS_ADDRESS", user_bus())
            .status();
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_wrapper_stops_its_users_empty_slices_no_wrapper_holds_and_no_other() {
    let e = Env::new(
        "sweep",
        &["--pool", "4", "--mem-budget", "4000", "--reserve", "0"],
    );
    let uid = unsafe { libc::getuid() };
    let user_cg = PathBuf::from(format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service"
    ));
    // ADR 0002 §5: each slice's lifetime lock, beside the user's bus.
    let locks = PathBuf::from(format!("/run/user/{uid}/nicely"));
    fs::create_dir_all(&locks).unwrap();
    let lock = |n: &str| locks.join(format!("{n}.lock"));
    // Named above any pid, so no wrapper's own; other tests' wrappers sweep these too.
    let name = |k: u32| format!("nicely_9{:07}{k}.slice", std::process::id());
    let [dead, older, held, busy, making, stopped] = [1, 2, 3, 4, 5, 6].map(name);
    let _cleanup = UserSlices(vec![
        dead.clone(),
        older.clone(),
        held.clone(),
        busy.clone(),
    ]);
    // Every fixture is made under its lock, as a wrapper makes its slice: other tests' wrappers
    // sweep this user's slices meanwhile.
    let take = |n: &str| {
        use std::os::unix::fs::MetadataExt;
        loop {
            let f = fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(lock(n))
                .unwrap();
            f.lock().unwrap();
            // A sweep that held it first removed the file: a lock on it guards nothing.
            let held = f.metadata().unwrap();
            if fs::metadata(lock(n)).is_ok_and(|m| (m.dev(), m.ino()) == (held.dev(), held.ino())) {
                return f;
            }
        }
    };

    // A dead wrapper's empty slice, its lock file left behind.
    let dead_lock = take(&dead);
    start_user_slice(&dead);
    drop(dead_lock);
    // An empty slice with no lock file: an older wrapper's, which took none.
    let older_lock = take(&older);
    start_user_slice(&older);
    fs::remove_file(lock(&older)).unwrap();
    drop(older_lock);
    // A live wrapper's, empty while its CMD hasn't started.
    let _held = take(&held);
    start_user_slice(&held);
    // A dead wrapper's slice with work still in it.
    let busy_lock = take(&busy);
    start_user_slice(&busy);
    let mut occupant = Command::new("systemd-run")
        .args(["--user", "--scope", "-q", &format!("--slice={busy}"), "--"])
        .args(["sleep", "300"])
        .env("DBUS_SESSION_BUS_ADDRESS", user_bus())
        .spawn()
        .unwrap();
    until("the busy slice populated", || {
        fs::read_to_string(user_cg.join(&busy).join("cgroup.events"))
            .ok()?
            .lines()
            .any(|l| l == "populated 1")
            .then_some(())
    });
    drop(busy_lock);
    // A wrapper about to make its slice.
    let _making = take(&making);
    // A dead wrapper's lock file, its slice already stopped.
    fs::write(lock(&stopped), "").unwrap();

    let out = e
        .nicely(&["--cpus", "1", "--", "true"])
        .env("NICELY_CGROUP", "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");

    // Another test's sweep may hold one of these, so this wrapper leaves it to that sweep: once it
    // lets go, both are stopped.
    for gone in [&dead, &older] {
        until(&format!("{gone} stopped"), || {
            (!user_cg.join(gone).exists()).then_some(())
        });
    }
    assert!(user_cg.join(&held).exists(), "a held slice was stopped");
    assert!(
        user_cg.join(&busy).exists(),
        "a populated slice was stopped"
    );
    assert!(
        occupant.try_wait().unwrap().is_none(),
        "the busy slice's work was killed"
    );
    assert!(lock(&held).exists() && lock(&making).exists());
    // Another test's sweep may hold one of these for a moment, its file with it: once it lets go,
    // none is left.
    for gone in [&dead, &older, &busy, &stopped] {
        until(&format!("{gone}'s lock file gone"), || {
            (!lock(gone).exists()).then_some(())
        });
    }
    let _ = occupant.kill();
    let _ = occupant.wait();
    let _ = fs::remove_file(lock(&held));
    let _ = fs::remove_file(lock(&making));
}

/// True once nothing has the FIFO at `p` open to read: no run, make or server can use it.
fn unread(p: &Path) -> bool {
    use std::os::unix::fs::OpenOptionsExt;
    fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(p)
        .is_err_and(|e| e.raw_os_error() == Some(libc::ENXIO))
}

#[test]
fn a_nicely_run_removes_fifos_runs_killed_while_queued_left_and_never_a_live_ones() {
    use std::collections::HashSet;
    use std::os::unix::fs::FileTypeExt;
    let e = Env::new(
        "run-sweep",
        &["--pool", "1", "--mem-budget", "4000", "--reserve", "0"],
    );
    let holder = e.nicely(&["--cpus", "1", "--", &e.hold()]).spawn().unwrap();
    until_listed(&e, "running", "hold");
    let rt = e.dir.join(format!("nicely-{}", unsafe { libc::getuid() }));
    let fifos = || -> HashSet<PathBuf> {
        fs::read_dir(&rt)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|f| f.file_type().is_ok_and(|t| t.is_fifo()))
            .map(|f| f.path())
            .collect()
    };
    let run = |cmd: &str| {
        e.nicely(&["run", "-n", "1", "--", "sh", "-c", cmd])
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    };
    // Waits for the FIFO a run just started makes: one not among `before`.
    let made = |before: &HashSet<PathBuf>| {
        until("a run's FIFO", || {
            fifos().difference(before).next().cloned()
        })
    };

    // Both wait on the pool: one stays, the other is killed while it waits.
    let live = run("true");
    let live_fifo = made(&HashSet::new());
    let mut killed = run("touch killed-ran");
    let killed_fifo = made(&HashSet::from([live_fifo.clone()]));
    killed.kill().unwrap();
    killed.wait().unwrap();
    assert!(killed_fifo.exists(), "a killed run leaves its FIFO behind");
    // Once the server sees the run gone, it lets go of the FIFO.
    until("the server to close the killed run's FIFO", || {
        unread(&killed_fifo).then_some(())
    });

    // The next run sweeps before it makes its own FIFO.
    let next = run("true");
    made(&HashSet::from([live_fifo.clone(), killed_fifo.clone()]));
    assert!(!killed_fifo.exists(), "the killed run's FIFO is left");
    assert!(live_fifo.exists(), "a live run's FIFO was removed");

    e.go("go");
    assert!(finish(holder).success());
    assert!(finish(live).success(), "the live run lost its FIFO");
    assert!(finish(next).success());
    assert!(!e.dir.join("killed-ran").exists(), "the killed run ran");
    let left: Vec<_> = fs::read_dir(&rt)
        .unwrap()
        .flatten()
        .map(|f| f.path())
        .collect();
    assert!(left.is_empty(), "left in the runtime directory: {left:?}");
}

#[test]
fn container_mem_without_container_budget_folds_into_host_reservation_and_sets_cmem_container_args()
{
    // Test machine without fake docker -> container budget is off.
    let e = Env::new(
        "cmem-fold",
        &["--pool", "4", "--mem-budget", "1000", "--reserve", "0"],
    );
    let first = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "100M",
            "--container-mem",
            "300M",
            "--key",
            "cmem-fold-1",
            "--",
            "sh",
            "-c",
            "printf '%s|%s|%s\\n' '{mem}' \"$NICELY_MEM_MB\" \"$NICELY_CONTAINER_ARGS\" > out.tmp && mv out.tmp out; exec ./hold",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("out"));

    // Client sees only its own memory share (100 MB), while non-slice NICELY_CONTAINER_ARGS
    // (Env::nicely sets NICELY_CGROUP=0) carries cap_mb(300) = max(450, 300 + 256) = 556m.
    let line = e.read("out");
    let parts: Vec<&str> = line.split('|').collect();
    assert_eq!(parts.len(), 3, "unexpected output: {line:?}");
    assert_eq!(parts[0], "100", "{line}");
    assert_eq!(parts[1], "100", "{line}");
    extract_task_id(
        parts[2],
        "--memory=556m --memory-swap=556m --label=nicely.task=",
    );

    // Server shows the combined host reservation (100 + 300 = 400 MB) and no VM container budget.
    let snap = status_json(&e);
    assert!(snap.get("container_budget_mb").is_none(), "{snap}");
    assert_eq!(snap["mem_reserved_mb"], 400, "{snap}");

    // A second task needing 400M + 300M = 700M exceeds the remaining 600M host budget and queues
    // on `mem` until the first finishes.
    let second = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "400M",
            "--container-mem",
            "300M",
            "--key",
            "cmem-fold-2",
            "--",
            "true",
        ])
        .spawn()
        .unwrap();
    let q = until_listed(&e, "queue", "cmem-fold-2");
    assert_eq!(q["blocked"], "mem", "{q}");

    e.go("go");
    assert!(finish(first).success());
    assert!(finish(second).success());

    // Non-sliced watchdog caps only the client's own process tree (containers get their own cap via
    // NICELY_CONTAINER_ARGS): `--mem 100M --container-mem 500M` enforces cap_mb(100) = 356 MB on
    // the client (not cap_mb(600) = 900 MB).
    let oom_out = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "100M",
            "--container-mem",
            "500M",
            "--key",
            "cmem-client-cap-oom",
            "--",
            "python3",
            "-c",
            &hog(450, 10.0),
        ])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&oom_out.stderr);
    assert!(!oom_out.status.success(), "{err}");
    assert!(
        err.contains("nicely: killed, exceeded memory grant 100 MB (cap 356 MB"),
        "{err}"
    );
}

#[test]
fn non_sliced_run_with_folded_container_mem_keeps_full_client_peak_in_history() {
    // Non-sliced run (NICELY_CGROUP=0) without a VM container budget: the process-tree peak is
    // client-only, so history keeps it in full and never subtracts --container-mem.
    let e = Env::new(
        "cmem-hist",
        &["--pool", "4", "--mem-budget", "2000", "--reserve", "0"],
    );
    let client_mb = 80u32;
    // Allocates and exits at once, between two of the wrapper's samples: the recorded peak must
    // not depend on a sample landing while the client holds its memory.
    let script = format!(
        "exec python3 -c \"b = bytearray({client_mb} << 20); b[::4096] = b'x' * len(b[::4096])\""
    );
    let first = e
        .nicely(&[
            "--cpus",
            "1",
            "--container-mem",
            "200M",
            "--key",
            "cmem-client-peak",
            "--",
            "sh",
            "-c",
            &script,
        ])
        .spawn()
        .unwrap();
    assert!(finish(first).success());

    let line = history(&e, "cmem-client-peak").pop().unwrap();
    let recorded_mb: u64 = line
        .split_whitespace()
        .nth(1)
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("no peak MB in {line:?}"));
    assert!(
        recorded_mb >= u64::from(client_mb) * 8 / 10,
        "expected full client peak (~{client_mb} MB) in history, got {recorded_mb} MB ({line:?})"
    );

    // Next run with the same key and only --container-mem 200M must ask for ~client_mb * 1.25
    // for the client (not 0 from subtracting 200M), and reserve client + 200M on the host.
    let second = e
        .nicely(&[
            "--cpus",
            "1",
            "--container-mem",
            "200M",
            "--key",
            "cmem-client-peak",
            "--",
            "sh",
            "-c",
            "echo '{mem}' > mem2.tmp && mv mem2.tmp mem2; exec ./hold go-2",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("mem2"));
    let granted_client_mb: u64 = e.read("mem2").parse().unwrap();
    let expected_min = (u64::from(client_mb) * 8 / 10) * 125 / 100;
    assert!(
        granted_client_mb >= expected_min,
        "next run must charge ~{client_mb}*1.25 MB for the client, got {granted_client_mb} MB"
    );
    let snap = status_json(&e);
    assert_eq!(
        snap["mem_reserved_mb"].as_u64(),
        Some(granted_client_mb + 200),
        "host reservation must be client ({granted_client_mb}) + container (200): {snap}"
    );
    e.go("go-2");
    assert!(finish(second).success());
}

#[cfg(target_os = "linux")]
#[test]
fn sliced_run_with_folded_container_mem_records_scope_peak_in_history_and_slice_peak_in_events() {
    let e = Env::new(
        "cmem-slice",
        &["--pool", "4", "--mem-budget", "2000", "--reserve", "0"],
    );
    let sibling = e.dir.join("sibling");
    fs::write(
        &sibling,
        "#!/bin/sh\ncd \"$(dirname \"$0\")\"\nexec python3 -c \"import os, time; b = bytearray(160 << 20); b[::4096] = b'x' * len(b[::4096]); open('sib-ready', 'w').close()\nwhile not os.path.exists('go-slice') and os.path.exists('hold'): time.sleep(0.02)\"\n",
    )
    .unwrap();
    Command::new("chmod")
        .arg("755")
        .arg(&sibling)
        .status()
        .unwrap();
    let start_sib = in_cgroup_parent(&sibling.display().to_string(), false);
    let cmd = format!(
        "({start_sib}) && python3 -c \"import os, time; b = bytearray(40 << 20); b[::4096] = b'x' * len(b[::4096]); open('cli-ready', 'w').close()\nwhile not os.path.exists('go-slice') and os.path.exists('hold'): time.sleep(0.02)\""
    );
    let c = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "50M",
            "--container-mem",
            "300M",
            "--key",
            "cmem-slice-scope",
            "--",
            "sh",
            "-c",
            &cmd,
        ])
        .env("NICELY_CGROUP", "1")
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("sib-ready"));
    wait_for(&e.dir.join("cli-ready"));
    // Let the wrapper's 200 ms sampler observe CMD's scope and the slice while both are resident.
    sleep(Duration::from_millis(500));
    e.go("go-slice");
    assert!(finish(c).success());

    // History records CMD's own scope peak (~40 MB), excluding the 160 MB sibling in the slice.
    let line = history(&e, "cmem-slice-scope").pop().unwrap();
    let hist_mb: u64 = line
        .split_whitespace()
        .nth(1)
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("no peak MB in {line:?}"));
    assert!(
        (25..=120).contains(&hist_mb),
        "expected history to record CMD scope peak (~40 MB), got {hist_mb} MB ({line:?})"
    );
    let tokens: Vec<&str> = line.split_whitespace().collect();
    assert!(
        tokens.iter().skip(5).any(|&t| t == "client_only"),
        "expected `client_only` token on sliced --container-mem history line: {line:?}"
    );
    let cmb_mb: u64 = tokens
        .iter()
        .skip(5)
        .find_map(|t| t.strip_prefix("cmb=")?.parse().ok())
        .unwrap_or_else(|| {
            panic!("expected `cmb=<MB>` token on sliced --container-mem history line: {line:?}")
        });

    // Task event peak_mb keeps the slice peak (client + sibling >= 170 MB) and mirrors the
    // history `cmb=` (approximate container peak memory) token as `container_peak_mb`.
    let (event_peak_mb, event_container_peak_mb) = until("task event for cmem-slice-scope", || {
        for f in fs::read_dir(e.dir.join("nicely"))
            .into_iter()
            .flatten()
            .flatten()
        {
            let name = f.file_name().to_string_lossy().into_owned();
            if !(name.starts_with("events-") && name.ends_with(".jsonl")) {
                continue;
            }
            for l in fs::read_to_string(f.path()).unwrap_or_default().lines() {
                let v: serde_json::Value = serde_json::from_str(l).ok()?;
                if v["kind"] == "task" && v["task"] == "cmem-slice-scope" {
                    return Some((v["peak_mb"].as_u64()?, v["container_peak_mb"].as_u64()));
                }
            }
        }
        None
    });
    assert!(
        event_peak_mb >= 170,
        "expected task event peak_mb to keep slice peak (>= 170 MB), got {event_peak_mb} MB"
    );
    assert_eq!(
        event_container_peak_mb,
        Some(cmb_mb),
        "expected task event container_peak_mb to mirror history cmb={cmb_mb}"
    );
    assert_eq!(
        cmb_mb,
        event_peak_mb.saturating_sub(hist_mb),
        "expected cmb= to equal slice peak ({event_peak_mb}) minus scope peak ({hist_mb}): {line:?}"
    );
    assert!(
        cmb_mb >= 50,
        "expected positive observed container peak for 160 MB sibling, got {cmb_mb} MB ({line:?})"
    );
}

#[test]
fn container_mem_relearns_client_only_history_without_double_counting_prior_runs() {
    let e = Env::with_machine(
        "cmem-relearn",
        &["--pool", "4", "--mem-budget", "20000", "--reserve", "0"],
        "cpus=8,mem_avail=24000",
    );
    let key = "cmem-relearn";

    // Each history line is `workers peak_mb dur_ms cpu_ms peak_mc` plus optional trailing tokens.
    // A line without `client_only` records the whole task's peak (containers included). A line
    // ending in `client_only` records only the wrapped command's own memory without its containers.
    // Create the history file for `key`, then seed it with a 5354 MB line without `client_only`.
    assert!(
        e.nicely(&["--cpus", "1", "--key", key, "--", "true"])
            .status()
            .unwrap()
            .success()
    );
    let hist_path = history_file(&e, key);
    let prior_line = "1 5354 12000 18000 2400";
    fs::write(&hist_path, format!("{prior_line}\n")).unwrap();

    // First `--container-mem` run on this key ignores the 5354 MB entry (which has no
    // `client_only` token). The declared 300 MB sets the command's memory instead of
    // ceil(5354 * 1.25) = 6693 MB, and the server adds 8704 MB on top. Duration learning still
    // uses the prior run.
    let first_cmem = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "300M",
            "--container-mem",
            "8704M",
            "--key",
            key,
            "--",
            "sh",
            "-c",
            "echo '{mem}' > mem-first.tmp && mv mem-first.tmp mem-first; exec ./hold go-first",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("mem-first"));
    let first_client_mb: u64 = e.read("mem-first").parse().unwrap();
    assert_eq!(
        first_client_mb, 300,
        "first --container-mem run must use declared memory, not a prior line without client_only"
    );
    let snap = status_json(&e);
    assert_eq!(
        snap["mem_reserved_mb"].as_u64(),
        Some(300 + 8704),
        "host reservation must be declared memory (300) + container memory (8704): {snap}"
    );
    let want_est_ms: u64 = e
        .read("server.jsonl")
        .lines()
        .rfind(|l| l.contains("\"ev\":\"want\""))
        .and_then(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .and_then(|v| v["est_ms"].as_u64())
        .unwrap_or(0);
    assert_eq!(
        want_est_ms, 12000,
        "duration learning must still use prior runs without client_only"
    );
    e.go("go-first");
    assert!(finish(first_cmem).success());

    // The completed `--container-mem` run must append a history line ending in `client_only`.
    let lines = history(&e, key);
    assert_eq!(lines.len(), 2, "history: {lines:?}");
    assert!(
        lines[1]
            .split_whitespace()
            .skip(5)
            .any(|t| t == "client_only"),
        "expected `client_only` token on --container-mem history line, got {:?}",
        lines[1]
    );

    // Seed both a 5354 MB entry without `client_only` and a 420 MB entry ending in `client_only`.
    fs::write(
        &hist_path,
        format!("{prior_line}\n1 420 12000 18000 2400 client_only\n"),
    )
    .unwrap();

    // Next `--container-mem` run sizes only from the 420 MB `client_only` entry:
    // ceil(420 * 1.25) = 525 MB.
    let second_cmem = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "300M",
            "--container-mem",
            "8704M",
            "--key",
            key,
            "--",
            "sh",
            "-c",
            "echo '{mem}' > mem-second.tmp && mv mem-second.tmp mem-second; exec ./hold go-second",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("mem-second"));
    let second_client_mb: u64 = e.read("mem-second").parse().unwrap();
    assert_eq!(
        second_client_mb, 525,
        "subsequent --container-mem run must size from client_only history"
    );
    let snap = status_json(&e);
    assert_eq!(
        snap["mem_reserved_mb"].as_u64(),
        Some(525 + 8704),
        "host reservation must be learned memory (525) + container memory (8704): {snap}"
    );
    e.go("go-second");
    assert!(finish(second_cmem).success());

    // A non-`--container-mem` run on the same key ignores `client_only` entries and uses the
    // 5354 MB entry (ceil(5354 * 1.25) = 6693 MB) so containers are not under-booked.
    let no_cmem = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "300M",
            "--key",
            key,
            "--",
            "sh",
            "-c",
            "echo '{mem}' > mem-nocmem.tmp && mv mem-nocmem.tmp mem-nocmem; exec ./hold go-nocmem",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("mem-nocmem"));
    let nocmem_mb: u64 = e.read("mem-nocmem").parse().unwrap();
    assert_eq!(
        nocmem_mb, 6693,
        "non-`--container-mem` run must ignore client_only entries and use container-inclusive history"
    );
    e.go("go-nocmem");
    assert!(finish(no_cmem).success());
    let lines = history(&e, key);
    assert!(
        lines
            .last()
            .is_some_and(|l| !l.split_whitespace().skip(5).any(|t| t == "client_only")),
        "expected non-`--container-mem` history line to omit `client_only`, got {lines:?}"
    );
}

#[test]
fn oversize_wrapper_warns_with_figures_and_uses_asked_cap_not_clamped() {
    // Budget 100 MB, task asks 300 MB at lowest width: clamped grant is 100 MB (old cap 356 MB),
    // but asked cap is cap_mb(300) = 556 MB. Allocating 420 MB for 0.6 s must NOT be killed by the
    // watchdog, NICELY_CONTAINER_ARGS must carry --memory=556m, and stderr must warn with the
    // asked (300) and budget (100) figures and that it is running alone.
    let e = Env::with_machine(
        "oversize-cap",
        &["--pool", "4", "--mem-budget", "100", "--reserve", "0"],
        "cpus=4,mem_avail=100",
    );
    let out = e
        .nicely(&[
            "--cpus",
            "1..4",
            "--mem",
            "300M",
            "--key",
            "oversize-cap-job",
            "--",
            "sh",
            "-c",
            &format!(
                "printf 'CPUS=%s CARGS=%s\\n' \"$NICELY_CPUS\" \"$NICELY_CONTAINER_ARGS\"; python3 -c \"{}\"",
                hog(420, 0.6)
            ),
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "oversize task using 420 MB under cap_mb(300)=556 MB must not be killed; stdout={stdout:?} stderr={stderr:?}"
    );
    assert!(
        stdout.contains("CPUS=1 "),
        "oversize task must run at lowest width (1): {stdout:?}"
    );
    assert!(
        stdout.contains("--memory=556m --memory-swap=556m"),
        "NICELY_CONTAINER_ARGS must use asked cap_mb(300)=556m, not clamped 356m: {stdout:?}"
    );
    assert!(
        stderr.contains("300") && stderr.contains("100") && stderr.contains("alone"),
        "wrapper stderr must warn with asked (300), budget (100), and running alone: {stderr:?}"
    );
}

#[test]
fn ceiling_refusal_wrapper_exits_69_with_message() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;

    let d = PathBuf::from("/tmp").join(format!("lw-ceil-refuse-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    let sock = d.join("s");
    let listener = UnixListener::bind(&sock).unwrap();

    let server = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut r = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            let _ = r.read_line(&mut line);
            let _ = writeln!(
                stream,
                "ERR unavailable needs 26000 MB at lowest width, exceeds this host's 24000 MB memory ceiling"
            );
        }
    });

    let out = Command::new(NICELY)
        .args(["--cpus", "1", "--mem", "26000M", "--", "true"])
        .env("NICELY", "1")
        .env("NICELY_SOCK", &sock)
        .env("NICELY_CGROUP", "0")
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_PARENT_START")
        .env_remove("NICELY_SUPERVISED")
        .env("XDG_CONFIG_HOME", &d)
        .env("XDG_STATE_HOME", &d)
        .env("XDG_RUNTIME_DIR", &d)
        .output()
        .unwrap();
    server.join().unwrap();
    let _ = fs::remove_dir_all(&d);

    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(69),
        "ceiling refusal must exit 69 (EX_UNAVAILABLE), got {:?}; stderr={stderr:?}",
        out.status.code()
    );
    assert!(
        stderr.contains("26000") && stderr.contains("24000"),
        "ceiling refusal message must name asked (26000) and ceiling (24000): {stderr:?}"
    );
}

#[test]
fn real_server_with_ceiling_refuses_above_ceiling_and_runs_alone_between_budget_and_ceiling() {
    // Ceiling 2000 MB -> default budget = 3/4 * 2000 = 1500 MB; mem_avail = 1000 MB (outside usage).
    let e = Env::with_machine(
        "ceil-e2e",
        &["--pool", "4", "--mem-budget", "1500", "--reserve", "0"],
        "cpus=4,mem_avail=1000,mem_ceiling=2000",
    );

    // Asking 2500 MB (> 2000 MB ceiling) must be refused with exit 69 naming 2500 and 2000.
    let refused = e
        .nicely(&["--cpus", "1", "--mem", "2500M", "--", "true"])
        .output()
        .unwrap();
    let refused_err = String::from_utf8_lossy(&refused.stderr);
    assert_eq!(
        refused.status.code(),
        Some(69),
        "expected exit 69 for above-ceiling request; stderr={refused_err:?}"
    );
    assert!(
        refused_err.contains("2500") && refused_err.contains("2000"),
        "expected asked (2500) and ceiling (2000) in stderr: {refused_err:?}"
    );

    // Asking 1800 MB (above 1500 MB budget, within 2000 MB ceiling, even with mem_avail=1000)
    // runs alone at lowest width with the warning line.
    let alone = e
        .nicely(&[
            "--cpus",
            "1..4",
            "--mem",
            "1800M",
            "--",
            "sh",
            "-c",
            "echo CPUS=$NICELY_CPUS",
        ])
        .output()
        .unwrap();
    let alone_out = String::from_utf8_lossy(&alone.stdout);
    let alone_err = String::from_utf8_lossy(&alone.stderr);
    assert!(
        alone.status.success(),
        "request between budget and ceiling must run alone; stdout={alone_out:?} stderr={alone_err:?}"
    );
    assert_eq!(alone_out.trim(), "CPUS=1");
    assert!(
        alone_err.contains("1800") && alone_err.contains("1500") && alone_err.contains("alone"),
        "expected warning naming 1800, 1500, and alone: {alone_err:?}"
    );
}

#[test]
fn oversize_grace_env_var_drains_and_reports_draining_in_status() {
    let e = Env::with_machine(
        "alone-grace",
        &[
            "--pool",
            "4",
            "--mem-budget",
            "1000",
            "--reserve",
            "0",
            "--alone-grace",
            "0",
        ],
        "cpus=4,mem_avail=600",
    );

    // Holder occupies 1 CPU / 100 MB.
    let holder = e
        .nicely(&[
            "--cpus", "1", "--mem", "100M", "--key", "holder", "--", "./hold",
        ])
        .spawn()
        .unwrap();
    until_listed(&e, "running", "holder");

    // Oversize job arrives with alone_grace=0 -> immediately draining!
    let big = e
        .nicely(&[
            "--cpus",
            "1..4",
            "--mem",
            "1500M",
            "--key",
            "big-job",
            "--",
            "sh",
            "-c",
            "touch big-ran",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let q = until_listed(&e, "queue", "big-job");
    let why = q["why"].as_str().unwrap_or("");
    assert!(
        why.contains("1500")
            && why.contains("1000")
            && why.contains("draining for an oversize job"),
        "status must report figures and draining for an oversize job: {q}"
    );

    // Small job arriving behind the draining head must stay queued until big-job finishes.
    let small = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "50M",
            "--key",
            "behind-drain",
            "--",
            "true",
        ])
        .spawn()
        .unwrap();
    let q_small = until_listed(&e, "queue", "behind-drain");
    assert!(
        q_small["why"]
            .as_str()
            .is_some_and(|w| w.contains("draining for an oversize job")),
        "task behind draining head must report draining: {q_small}"
    );

    // Release holder -> big-job runs alone and warns on stderr with the same summary text, then
    // small runs.
    e.go("go");
    assert!(finish(holder).success());
    let big_out = big.wait_with_output().unwrap();
    assert!(big_out.status.success());
    let big_err = String::from_utf8_lossy(&big_out.stderr);
    assert!(
        big_err.contains("1500") && big_err.contains("1000") && big_err.contains("alone"),
        "expected grant warning with figures: {big_err:?}"
    );
    assert!(finish(small).success());
}

#[test]
fn non_scoped_wrapper_bounds_client_cap_and_container_args_by_ceiling() {
    // Ceiling 2000 MB, budget 1500 MB. Asking 1800 MB gives cap_mb(1800) = 2700 MB (> 2000 MB).
    // Even without systemd-run scoping (NICELY_CGROUP=0), the client cap and NICELY_CONTAINER_ARGS
    // must be bounded by the 2000 MB ceiling, never 2700 MB.
    let e = Env::with_machine(
        "ceil-unscoped",
        &["--pool", "4", "--mem-budget", "1500", "--reserve", "0"],
        "cpus=4,mem_avail=1000,mem_ceiling=2000",
    );
    let out = e
        .nicely(&[
            "--cpus",
            "1",
            "--mem",
            "1800M",
            "--",
            "sh",
            "-c",
            "printf 'CARGS=%s\\n' \"$NICELY_CONTAINER_ARGS\"",
        ])
        .env("NICELY_CGROUP", "0")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "expected task between budget and ceiling to run alone; stdout={stdout:?} stderr={stderr:?}"
    );
    assert!(
        stdout.contains("--memory=2000m --memory-swap=2000m"),
        "unscoped NICELY_CONTAINER_ARGS must bound cap_mb(1800)=2700m by ceiling 2000m: {stdout:?}"
    );
}

#[test]
fn non_sliced_wrapper_bounds_container_mem_cap_by_ceiling() {
    // Ceiling 8000 MB, budget 6000 MB. Asking --container-mem 6500M gives cap_mb(6500) = 9750 MB
    // (> 8000 MB ceiling). Without a slice (NICELY_CGROUP=0), NICELY_CONTAINER_ARGS --memory must
    // be bounded by the 8000 MB ceiling, never 9750 MB.
    let e = Env::with_machine(
        "ceil-cmem",
        &["--pool", "4", "--mem-budget", "6000", "--reserve", "0"],
        "cpus=4,mem_avail=6000,mem_ceiling=8000",
    );
    let out = e
        .nicely(&[
            "--cpus",
            "1",
            "--container-mem",
            "6500M",
            "--",
            "sh",
            "-c",
            "printf 'CARGS=%s\\n' \"$NICELY_CONTAINER_ARGS\"",
        ])
        .env("NICELY_CGROUP", "0")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "expected oversize container task within ceiling to run alone; stdout={stdout:?} stderr={stderr:?}"
    );
    assert!(
        stdout.contains("--memory=8000m --memory-swap=8000m"),
        "non-sliced NICELY_CONTAINER_ARGS must bound cap_mb(6500)=9750m by ceiling 8000m: {stdout:?}"
    );
}

#[test]
fn container_mem_per_worker_books_at_granted_width_for_two_widths_and_sets_container_args() {
    let e = Env::with_machine(
        "cmempw-widths",
        &["--pool", "8", "--mem-budget", "20000", "--reserve", "0"],
        "cpus=8,mem_avail=24000",
    );

    // Idle 8-CPU pool: granted w=8 -> client 200M, C(8) = 400 + 500*8 = 4400M, host = 4600M.
    // Non-sliced NICELY_CONTAINER_ARGS cap is cap_mb(4400) = 6600m.
    let wide = e
        .nicely(&[
            "--cpus",
            "1..8",
            "--mem",
            "200M",
            "--container-mem",
            "400M",
            "--container-mem-per-worker",
            "500M",
            "--key",
            "cmempw-w8",
            "--",
            "sh",
            "-c",
            "printf '%s|%s|%s\\n' '{cpus}' '{mem}' \"$NICELY_CONTAINER_ARGS\" > out8.tmp && mv out8.tmp out8; exec ./hold go8",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("out8"));
    let out8 = e.read("out8");
    let parts8: Vec<&str> = out8.split('|').collect();
    assert_eq!(parts8[0], "8", "{out8}");
    assert_eq!(parts8[1], "200", "{out8}");
    let wide_id = extract_task_id(
        parts8[2],
        "--memory=6600m --memory-swap=6600m --label=nicely.task=",
    );
    let snap8 = status_json(&e);
    assert_eq!(snap8["mem_reserved_mb"], 4600, "{snap8}");
    e.go("go8");
    assert!(finish(wide).success());

    // Hold 4 CPUs with another task (no mem) so the same command is granted w=4:
    // client 200M, C(4) = 400 + 500*4 = 2400M, host = 2600M, cap_mb(2400) = 3600m.
    let blocker = e
        .nicely(&[
            "--cpus",
            "4",
            "--key",
            "cmempw-blk",
            "--",
            "./hold",
            "goblk",
        ])
        .spawn()
        .unwrap();
    until_listed(&e, "running", "cmempw-blk");

    let narrow = e
        .nicely(&[
            "--cpus",
            "1..8",
            "--mem",
            "200M",
            "--container-mem",
            "400M",
            "--container-mem-per-worker",
            "500M",
            "--key",
            "cmempw-w4",
            "--",
            "sh",
            "-c",
            "printf '%s|%s|%s\\n' '{cpus}' '{mem}' \"$NICELY_CONTAINER_ARGS\" > out4.tmp && mv out4.tmp out4; exec ./hold go4",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("out4"));
    let out4 = e.read("out4");
    let parts4: Vec<&str> = out4.split('|').collect();
    assert_eq!(parts4[0], "4", "{out4}");
    assert_eq!(parts4[1], "200", "{out4}");
    let narrow_id = extract_task_id(
        parts4[2],
        "--memory=3600m --memory-swap=3600m --label=nicely.task=",
    );
    assert_ne!(narrow_id, wide_id);
    let snap4 = status_json(&e);
    assert_eq!(snap4["mem_reserved_mb"], 2600, "{snap4}");
    e.go("go4");
    e.go("goblk");
    assert!(finish(narrow).success());
    assert!(finish(blocker).success());
}

#[test]
fn container_mem_per_worker_floor_holds_on_nominal_below_lo_nested_clamp_and_off_cpus_fallback() {
    // 1. Pool nominal below lo: nominal=3, lo=6..12 -> granted w=3, C(3) = 300 + 500*3 = 1800M.
    let e = Env::with_machine(
        "cmempw-floor",
        &["--pool", "3", "--mem-budget", "20000", "--reserve", "0"],
        "cpus=3,mem_avail=24000",
    );
    let clamped = e
        .nicely(&[
            "--cpus",
            "6..12",
            "--mem",
            "100M",
            "--container-mem",
            "300M",
            "--container-mem-per-worker",
            "500M",
            "--key",
            "cmempw-nom-low",
            "--",
            "sh",
            "-c",
            "printf '%s|%s|%s\\n' '{cpus}' '{mem}' \"$NICELY_CONTAINER_ARGS\" > nom.tmp && mv nom.tmp nom; exec ./hold gonom",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("nom"));
    let nom = e.read("nom");
    let parts: Vec<&str> = nom.split('|').collect();
    assert_eq!(parts[0], "3", "{nom}");
    assert_eq!(parts[1], "100", "{nom}");
    extract_task_id(
        parts[2],
        "--memory=2700m --memory-swap=2700m --label=nicely.task=",
    );
    let snap = status_json(&e);
    assert_eq!(snap["mem_reserved_mb"], 1900, "{snap}");
    e.go("gonom");
    assert!(finish(clamped).success());

    // 2a. Nested clamp below lo: parent has 2 CPUs, 1000M client, 1500M container; inner wants
    //     4..8 with client 100M and C(w) = 200 + 400*w -> clamped to w=2, books C(2) = 1000M.
    fs::write(
        e.dir.join("nested-clamp.sh"),
        concat!(
            "NICELY_VERBOSE=1 nicely --cpus 4..8 --mem 100M --container-mem 200M --container-mem-per-worker 400M --key nest-cmempw-clamp -- ",
            "sh -c 'printf \"%s|%s\" \"{cpus}\" \"{mem}\" > clamp.out' 2>clamp.err\n",
        ),
    )
    .unwrap();
    let path_with_nicely = format!(
        "{}:{}",
        Path::new(NICELY).parent().unwrap().display(),
        std::env::var("PATH").unwrap()
    );
    let clamp_out = e
        .nicely(&[
            "--cpus",
            "2",
            "--mem",
            "1000M",
            "--container-mem",
            "1500M",
            "--key",
            "nest-cmempw-clamp-parent",
            "--",
            "sh",
            "nested-clamp.sh",
        ])
        .env("PATH", &path_with_nicely)
        .output()
        .unwrap();
    assert!(
        clamp_out.status.success(),
        "nested clamp stderr: {}",
        String::from_utf8_lossy(&clamp_out.stderr)
    );
    assert_eq!(e.read("clamp.out"), "2|100");
    let clamp_err = e.read("clamp.err");
    assert!(
        clamp_err.contains("granted 2 CPUs, 100 MB (+ 1000 MB container)"),
        "expected nested clamp to book C(2)=1000 MB container: {clamp_err:?}"
    );

    // 2b. Nested container-memory accounting with spare CPUs and spare client memory (no sleep):
    //     parent has 4 CPUs, 1000M client, 1500M container.
    //     Inner 1 takes 2 CPUs (2 free), 100M client (900M free), C(2) = 1000M container (500M free).
    //     Inner 2 wants 1..2 CPUs, 100M client, C(w) = 100 + 400*w: both CPUs (2) and client mem
    //     (900M) fit w=2, so only the remaining 500M container budget narrows inner 2 to w=1 (C(1)=500M).
    let e4 = Env::with_machine(
        "cmempw-nest-cmem",
        &["--pool", "4", "--mem-budget", "20000", "--reserve", "0"],
        "cpus=4,mem_avail=24000",
    );
    fs::write(
        e4.dir.join("nested-cmem-narrow.sh"),
        concat!(
            "NICELY_VERBOSE=1 nicely --cpus 2 --mem 100M --container-mem 200M --container-mem-per-worker 400M --key nest-cmem-1 -- ",
            "sh -c 'printf \"%s|%s\" \"{cpus}\" \"{mem}\" > nest1.out; exec ./hold gonest1' 2>nest1.err &\n",
            "p1=$!\n",
            "while [ ! -s nest1.out ]; do sleep 0.02; done\n",
            "NICELY_VERBOSE=1 nicely --cpus 1..2 --mem 100M --container-mem 100M --container-mem-per-worker 400M --key nest-cmem-2 -- ",
            "sh -c 'printf \"%s|%s\" \"{cpus}\" \"{mem}\" > nest2.out' 2>nest2.err\n",
            "touch gonest1\n",
            "wait \"$p1\"\n",
        ),
    )
    .unwrap();
    let nest_out = e4
        .nicely(&[
            "--cpus",
            "4",
            "--mem",
            "1000M",
            "--container-mem",
            "1500M",
            "--key",
            "nest-cmem-parent",
            "--",
            "sh",
            "nested-cmem-narrow.sh",
        ])
        .env("PATH", &path_with_nicely)
        .output()
        .unwrap();
    assert!(
        nest_out.status.success(),
        "nested stderr: {}",
        String::from_utf8_lossy(&nest_out.stderr)
    );
    assert_eq!(e4.read("nest1.out"), "2|100");
    assert_eq!(e4.read("nest2.out"), "1|100");
    let nest2_err = e4.read("nest2.err");
    assert!(
        nest2_err.contains("granted 1 CPUs, 100 MB (+ 500 MB container)"),
        "expected container memory (not CPU or client mem) to narrow inner 2 to w=1: {nest2_err:?}"
    );

    // 3. No-server --off-cpus fallback: books C(off_cpus) = 200 + 400*3 = 1400M at off_cpus=3.
    let fb_out = Command::new(NICELY)
        .args([
            "--cpus",
            "6..12",
            "--off-cpus",
            "3",
            "--mem",
            "100M",
            "--container-mem",
            "200M",
            "--container-mem-per-worker",
            "400M",
            "--key",
            "cmempw-fallback",
            "--",
            "echo",
            "{cpus}",
            "{mem}",
        ])
        .env("NICELY", "1")
        .env("NICELY_SUPERVISED", "1")
        .env("NICELY_TEST_START_MS", "50")
        .env("NICELY_VERBOSE", "1")
        .env("NICELY_SOCK", e.dir.join("missing.sock"))
        .env("XDG_RUNTIME_DIR", &e.dir)
        .env("XDG_STATE_HOME", &e.dir)
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_CGROUP", "0")
        .env("NICELY_TEST_MACHINE", "cpus=8,mem_avail=24000")
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_CLASS")
        .env_remove("NICELY_GROUP")
        .output()
        .unwrap();
    assert!(
        fb_out.status.success(),
        "{}",
        String::from_utf8_lossy(&fb_out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&fb_out.stdout).trim(), "3 100");
    let fb_err = String::from_utf8_lossy(&fb_out.stderr);
    assert!(
        fb_err.contains("granted 3 CPUs, 100 MB (+ 1400 MB container)"),
        "expected no-server fallback to book C(3)=1400 MB container: {fb_err:?}"
    );
}

#[test]
fn container_mem_per_worker_alone_marks_client_only_and_isolates_shape_fit() {
    let e = Env::with_machine(
        "cmempw-clonly",
        &[
            "--pool",
            "6",
            "--mem-budget",
            "20000",
            "--reserve",
            "0",
            "--sched",
            "fifo",
        ],
        "cpus=6,mem_avail=24000",
    );
    let key = "cmempw-only-key";

    // Seed two container-inclusive unmarked runs at w=2 and w=6 so shape fit would be ~1000M/w.
    assert!(
        e.nicely(&["--cpus", "1", "--key", key, "--", "true"])
            .status()
            .unwrap()
            .success()
    );
    let hist_path = history_file(&e, key);
    fs::write(&hist_path, "2 2500 5000 4000 1800\n6 5500 5000 8000 3000\n").unwrap();

    // Run with ONLY --container-mem-per-worker 500M (no --container-mem) and --mem-per-worker 100M.
    // Must ignore the unmarked container-inclusive runs -> client gets declared 100*6 = 600M,
    // host reserves 600 + 500*6 = 3600M, and history appends a `client_only` line.
    let run1 = e
        .nicely(&[
            "--cpus",
            "1..6",
            "--mem-per-worker",
            "100M",
            "--container-mem-per-worker",
            "500M",
            "--key",
            key,
            "--",
            "sh",
            "-c",
            "printf '%s|%s' '{cpus}' '{mem}' > r1.tmp && mv r1.tmp r1; exec ./hold gor1",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("r1"));
    assert_eq!(e.read("r1"), "6|600");
    let snap = status_json(&e);
    assert_eq!(snap["mem_reserved_mb"], 3600, "{snap}");
    e.go("gor1");
    assert!(finish(run1).success());

    let lines = history(&e, key);
    assert!(
        lines
            .last()
            .is_some_and(|l| l.split_whitespace().skip(5).any(|t| t == "client_only")),
        "expected `client_only` token when only --container-mem-per-worker is set: {lines:?}"
    );
}

#[test]
fn nested_parent_container_mem_does_not_meter_or_expand_child_client_pool() {
    let e = Env::with_machine(
        "cmem-nest-iso",
        &["--pool", "4", "--mem-budget", "20000", "--reserve", "0"],
        "cpus=4,mem_avail=24000",
    );
    let path_with_nicely = format!(
        "{}:{}",
        Path::new(NICELY).parent().unwrap().display(),
        std::env::var("PATH").unwrap()
    );

    // Parent shape 1: only `--container-mem 1000M` (no `--mem`, so grant.mem == 0).
    // Child client pool stays unmetered (as on main): child 1 holding 700M client memory must NOT
    // narrow concurrent child 2 (`1..2` at `200M/w`, needing 400M for w=2) down to w=1.
    fs::write(
        e.dir.join("cmem-only-parent.sh"),
        concat!(
            "nicely --cpus 1 --mem 700M --key iso-only-1 -- ",
            "sh -c 'touch only1.ready; exec ./hold go-only1' &\n",
            "p1=$!\n",
            "while [ ! -e only1.ready ]; do sleep 0.02; done\n",
            "nicely --cpus 1..2 --mem-per-worker 200M --key iso-only-2 -- ",
            "sh -c 'printf \"%s|%s\" \"{cpus}\" \"{mem}\" > only2.out'\n",
            "touch go-only1\n",
            "wait \"$p1\"\n",
        ),
    )
    .unwrap();
    let out1 = e
        .nicely(&[
            "--cpus",
            "4",
            "--container-mem",
            "1000M",
            "--key",
            "iso-parent-cmem-only",
            "--",
            "sh",
            "cmem-only-parent.sh",
        ])
        .env("PATH", &path_with_nicely)
        .output()
        .unwrap();
    assert!(
        out1.status.success(),
        "cmem-only parent stderr: {}",
        String::from_utf8_lossy(&out1.stderr)
    );
    assert_eq!(
        e.read("only2.out"),
        "2|400",
        "parent with only --container-mem must keep child client pool unmetered"
    );

    // Parent shape 2: both `--mem 1000M` and `--container-mem 2000M`.
    // Child client pool is metered strictly against `grant.mem` (1000M), never `grant.mem + cmem`:
    // child 1 takes 600M (leaving 400M client, 3 spare CPUs), so child 2 (`1..3` at `400M/w`)
    // must be narrowed to w=1 (400M) and must NOT spend the parent's 2000M container reservation.
    fs::write(
        e.dir.join("both-parent.sh"),
        concat!(
            "nicely --cpus 1 --mem 600M --key iso-both-1 -- ",
            "sh -c 'touch both1.ready; exec ./hold go-both1' &\n",
            "p1=$!\n",
            "while [ ! -e both1.ready ]; do sleep 0.02; done\n",
            "nicely --cpus 1..3 --mem-per-worker 400M --key iso-both-2 -- ",
            "sh -c 'printf \"%s|%s\" \"{cpus}\" \"{mem}\" > both2.out'\n",
            "touch go-both1\n",
            "wait \"$p1\"\n",
        ),
    )
    .unwrap();
    let out2 = e
        .nicely(&[
            "--cpus",
            "4",
            "--mem",
            "1000M",
            "--container-mem",
            "2000M",
            "--key",
            "iso-parent-both",
            "--",
            "sh",
            "both-parent.sh",
        ])
        .env("PATH", &path_with_nicely)
        .output()
        .unwrap();
    assert!(
        out2.status.success(),
        "both parent stderr: {}",
        String::from_utf8_lossy(&out2.stderr)
    );
    assert_eq!(
        e.read("both2.out"),
        "1|400",
        "child client memory must not spend the parent's container reservation"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn sliced_run_with_container_mem_per_worker_caps_slice_at_client_plus_cw() {
    let e = Env::with_machine(
        "cmempw-slice",
        &["--pool", "4", "--mem-budget", "10000", "--reserve", "0"],
        "cpus=4,mem_avail=12000",
    );
    // Granted w=4: client 200M, C(4) = 100 + 300*4 = 1300M -> host_grant = 1500M ->
    // cap_mb(1500) = 2250M = 2250 * 1048576 = 2359296000 bytes.
    let c = e
        .nicely(&[
            "--cpus",
            "1..4",
            "--mem",
            "200M",
            "--container-mem",
            "100M",
            "--container-mem-per-worker",
            "300M",
            "--key",
            "cmempw-slice-cap",
            "--",
            "sh",
            "-c",
            "printf '%s' \"$NICELY_CGROUP_PARENT\" > slice.name.tmp && mv slice.name.tmp slice.name; exec ./hold goslice",
        ])
        .env("NICELY_CGROUP", "1")
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("slice.name"));
    let slice = e.read("slice.name");
    let uid = unsafe { libc::getuid() };
    let mem_max_path =
        format!("/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/{slice}/memory.max");
    let mem_max: u64 = fs::read_to_string(&mem_max_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(mem_max, 2250u64 << 20, "slice {slice} memory.max");
    e.go("goslice");
    assert!(finish(c).success());
}

#[test]
fn an_ungoverned_nested_task_drops_inherited_task_id_and_container_args() {
    let dir = std::env::temp_dir().join(format!("nw-nested-off-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let out = Command::new(NICELY)
        .args([
            "--cpus",
            "1",
            "--",
            "sh",
            "-c",
            r#"printf "%s|%s\n" "${NICELY_TASK_ID-unset}" "${NICELY_CONTAINER_ARGS-unset}""#,
        ])
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
        .env("NICELY_TEST_MACHINE", MACHINE)
        .env("NICELY_CGROUP", "0")
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_SOCK", dir.join("s"))
        .env("XDG_RUNTIME_DIR", &dir)
        .env("NICELY_PARENT", dir.join("n999999.sock"))
        .env("NICELY_TASK_ID", "bad id --all")
        .env("NICELY_CONTAINER_ARGS", "--label=nicely.task=bad")
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&dir);
    assert!(out.status.success(), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("running ungoverned"), "stderr: {stderr}");
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "unset|unset");
}

#[test]
fn undeclared_ranged_task_fits_slope_without_enabling_hard_memory_cap() {
    // Seed a ranged undeclared task with multi-width history spanning >= 2x so the wrapper
    // auto-fits `mem_per_worker > 0`. Verify narrow grants book less than wide grants, AND
    // that the auto-fitted per-worker term never turns on MemoryMax or the watchdog kill cap.
    let e = Env::with_machine(
        "undecl-fit",
        &["--pool", "4", "--mem-budget", "4000", "--reserve", "0"],
        "cpus=4,mem_avail=8000",
    );
    let cgroups: &[&str] = if cfg!(target_os = "linux") {
        &["0", "1"] // watchdog, then systemd scope/slice MemoryMax
    } else {
        &["0"]
    };

    for cgroup in cgroups {
        let key = format!("undecl-fit-{cgroup}");
        // Record two clean runs spanning 4x (w=1 -> 40 MB, w=4 -> 160 MB) directly in this
        // test's isolated state dir (never touching host state).
        let seed_path = {
            let out = e
                .nicely(&["--cpus", "1", "--key", &key, "--", "true"])
                .env("NICELY_CGROUP", cgroup)
                .output()
                .unwrap();
            assert!(out.status.success(), "{out:?}");
            let mem_dir = e.dir.join("nicely/mem");
            fs::read_dir(&mem_dir)
                .unwrap()
                .map(|r| r.unwrap().path())
                .find(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with(&format!("{key}-")))
                })
                .expect("seeded history file")
        };
        fs::write(&seed_path, "1 40 2000 1000 1000\n4 160 2000 4000 4000\n").unwrap();

        // 1. Wide grant (idle 4-core pool -> w=4): booked around 200 MB (ceil(160 * 1.25)).
        let wide_out = e
            .nicely(&[
                "--cpus",
                "1..4",
                "--key",
                &key,
                "--",
                "sh",
                "-c",
                &format!("echo {{cpus}} {{mem}} > wide-{cgroup}"),
            ])
            .env("NICELY_CGROUP", cgroup)
            .output()
            .unwrap();
        assert!(wide_out.status.success(), "{wide_out:?}");
        let wide: Vec<u64> = e
            .read(&format!("wide-{cgroup}"))
            .split_whitespace()
            .map(|v| v.parse().unwrap())
            .collect();

        // Re-seed clean ring so the short `echo` run above doesn't perturb the shape.
        fs::write(&seed_path, "1 40 2000 1000 1000\n4 160 2000 4000 4000\n").unwrap();

        // 2. Narrow grant (occupy 3 cores so only w=1 is free): books ~50 MB (< wide booking),
        //    AND allocates 600 MB (> cap_mb(200) = 456 MB) to prove NO hard memory limit is active.
        let holder_key = format!("hold3-{cgroup}");
        let holder = e
            .nicely(&[
                "--cpus",
                "3",
                "--unmeasured",
                "--key",
                &holder_key,
                "--",
                "sh",
                "-c",
                &format!("touch held-{cgroup}; exec ./hold go-fit-{cgroup}"),
            ])
            .env("NICELY_CGROUP", cgroup)
            .spawn()
            .unwrap();
        wait_for(&e.dir.join(format!("held-{cgroup}")));
        let hog_out = e
            .nicely(&[
                "--cpus",
                "1..4",
                "--key",
                &key,
                "--",
                "sh",
                "-c",
                &format!(
                    "echo {{cpus}} {{mem}} > narrow-{cgroup}; exec python3 -c \"{}\"",
                    hog(600, 0.5)
                ),
            ])
            .env("NICELY_CGROUP", cgroup)
            .output()
            .unwrap();
        e.go(&format!("go-fit-{cgroup}"));
        assert!(finish(holder).success());

        let err = String::from_utf8_lossy(&hog_out.stderr);
        assert!(hog_out.status.success(), "NICELY_CGROUP={cgroup}: {err}");
        assert!(!err.contains("killed"), "NICELY_CGROUP={cgroup}: {err}");
        let narrow: Vec<u64> = e
            .read(&format!("narrow-{cgroup}"))
            .split_whitespace()
            .map(|v| v.parse().unwrap())
            .collect();
        assert_eq!(wide[0], 4, "wide grant width: {wide:?}");
        assert_eq!(narrow[0], 1, "narrow grant width: {narrow:?}");
        assert!(
            narrow[1] > 0 && narrow[1] < wide[1],
            "auto-fitted undeclared task must book less at w=1 than w=4: narrow={narrow:?} wide={wide:?}"
        );
        let h = history(&e, &key);
        assert!(
            !h.last().unwrap().ends_with(" killed"),
            "undeclared auto-fit must not be killed: {h:?}"
        );
    }

    // 3. Capped undeclared auto-fit (2*W < hi): seed w=1 -> 40 MB, w=2 -> 80 MB on an 8-core
    //    range (1..8 => W=2, 2*W=4 < 8, line 0 + 50*w, cap = 200 MB). Verify the wide w=8 grant
    //    books the capped 200 MB (not uncapped 400 MB), emits mem_cap_mb + mem_cap_bound in the
    //    task event, and still never enables a hard MemoryMax/watchdog cap when allocating 600 MB.
    let e_cap = Env::with_machine(
        "undecl-fit-cap",
        &["--pool", "8", "--mem-budget", "4000", "--reserve", "0"],
        "cpus=8,mem_avail=8000",
    );
    for cgroup in cgroups {
        let key = format!("undecl-cap-{cgroup}");
        let seed_path = {
            let out = e_cap
                .nicely(&["--cpus", "1", "--key", &key, "--", "true"])
                .env("NICELY_CGROUP", cgroup)
                .output()
                .unwrap();
            assert!(out.status.success(), "{out:?}");
            let mem_dir = e_cap.dir.join("nicely/mem");
            fs::read_dir(&mem_dir)
                .unwrap()
                .map(|r| r.unwrap().path())
                .find(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with(&format!("{key}-")))
                })
                .expect("seeded history file")
        };
        fs::write(&seed_path, "1 40 2000 1000 1000\n2 80 2000 2000 2000\n").unwrap();

        let cap_out = e_cap
            .nicely(&[
                "--cpus",
                "1..8",
                "--key",
                &key,
                "--",
                "sh",
                "-c",
                &format!(
                    "echo {{cpus}} {{mem}} > cap-wide-{cgroup}; exec python3 -c \"{}\"",
                    hog(600, 0.5)
                ),
            ])
            .env("NICELY_CGROUP", cgroup)
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&cap_out.stderr);
        assert!(cap_out.status.success(), "NICELY_CGROUP={cgroup}: {err}");
        assert!(!err.contains("killed"), "NICELY_CGROUP={cgroup}: {err}");
        let got: Vec<u64> = e_cap
            .read(&format!("cap-wide-{cgroup}"))
            .split_whitespace()
            .map(|v| v.parse().unwrap())
            .collect();
        assert_eq!(
            got,
            vec![8, 200],
            "NICELY_CGROUP={cgroup}: expected capped w=8 booking of 200 MB (not uncapped 400 MB)"
        );
        let h = history(&e_cap, &key);
        assert!(
            !h.last().unwrap().ends_with(" killed"),
            "capped undeclared auto-fit must not be killed: {h:?}"
        );

        let ev_line = wait_for_event_line(&e_cap.dir.join("nicely"), &key, |v| {
            v["width"] == 8 && v["mem_cap_mb"] == 200
        });
        assert_eq!(ev_line["mem_mb"], 200, "{ev_line}");
        assert_eq!(ev_line["mem_cap_mb"], 200, "{ev_line}");
        assert_eq!(ev_line["mem_cap_bound"], true, "{ev_line}");
        assert_eq!(ev_line["oom"], false, "{ev_line}");
    }
}

fn wait_for_event_line(
    state_dir: &Path,
    task: &str,
    pred: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(entries) = fs::read_dir(state_dir) {
            for ent in entries.flatten() {
                let path = ent.path();
                if path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("events-") && n.ends_with(".jsonl"))
                    && let Ok(text) = fs::read_to_string(&path)
                {
                    for line in text.lines().rev() {
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(line)
                            && v["kind"] == "task"
                            && v["task"] == task
                            && pred(&v)
                        {
                            return v;
                        }
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for task event for {task}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// Whether this host can run a command in a pid namespace of its own as this user (`sudo -n
/// unshare`, as unprivileged user namespaces are often blocked). Required in CI.
#[cfg(target_os = "linux")]
fn pid_namespaces_available(test: &str) -> bool {
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    let ok = Command::new("sudo")
        .args([
            "-n",
            "unshare",
            "--pid",
            "--fork",
            "--mount-proc",
            "setpriv",
        ])
        .args([format!("--reuid={uid}"), format!("--regid={gid}")])
        .args(["--clear-groups", "--", "true"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    if !ok {
        assert!(
            std::env::var_os("CI").is_none(),
            "{test}: CI must run it: `sudo -n unshare --pid` is unavailable"
        );
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "SKIPPED {test}: `sudo -n unshare --pid` is unavailable"
        );
    }
    ok
}

/// A wrapper run as this user inside a new pid namespace, as a sandbox runs it: the namespace's
/// init (`sh`, pid 1) starts the wrapper in the background, so every wrapper started this way has
/// the same pid, 2, in its own namespace. CMD writes `$NICELY_CGROUP_PARENT` to `slice-<tag>` and
/// holds until `go-<tag>`; init stays up until `done-<tag>`, so an orphaned CMD stays reparented
/// to it rather than dying with the namespace.
#[cfg(target_os = "linux")]
fn wrapper_in_pid_namespace(e: &Env, tag: &str) -> Child {
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    let hold = e.hold();
    let script = format!(
        concat!(
            "{nicely} --cpus 1 --key pidns-{tag} -- sh -c ",
            "'printf %s \"$NICELY_CGROUP_PARENT\" > slice-{tag}.tmp && mv slice-{tag}.tmp slice-{tag}; ",
            "exec {hold} go-{tag}' & ",
            "echo $! > wrapper-{tag}.tmp && mv wrapper-{tag}.tmp wrapper-{tag}; wait; exec {hold} done-{tag}"
        ),
        nicely = NICELY,
        tag = tag,
        hold = hold,
    );
    let env = [
        ("PATH", std::env::var("PATH").unwrap_or_default()),
        ("NICELY", "1".into()),
        ("XDG_CONFIG_HOME", "/nonexistent".into()),
        ("NICELY_SOCK", e.dir.join("s").display().to_string()),
        ("XDG_RUNTIME_DIR", e.dir.display().to_string()),
        ("XDG_STATE_HOME", e.dir.display().to_string()),
        ("NICELY_CGROUP", "1".into()),
        ("NICELY_TEST_MACHINE", e.machine.into()),
    ];
    Command::new("sudo")
        .args([
            "-n",
            "unshare",
            "--pid",
            "--fork",
            "--mount-proc",
            "setpriv",
        ])
        .args([format!("--reuid={uid}"), format!("--regid={gid}")])
        .args(["--clear-groups", "--", "env", "-i"])
        .args(env.iter().map(|(k, v)| format!("{k}={v}")))
        .args(["setsid", "sh", "-c", &script])
        .current_dir(&e.dir)
        .stdin(Stdio::null())
        .spawn()
        .unwrap()
}

/// The pids of `pid` in each pid namespace it is in, outermost (the reader's) first.
#[cfg(target_os = "linux")]
fn ns_pids(pid: i64) -> Vec<i64> {
    fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap_or_default()
        .lines()
        .find_map(|l| l.strip_prefix("NSpid:"))
        .map(|v| {
            v.split_whitespace()
                .filter_map(|n| n.parse().ok())
                .collect()
        })
        .unwrap_or_default()
}

/// `(ppid, state)` of a live process, from `/proc/<pid>/stat`.
#[cfg(target_os = "linux")]
fn ppid_and_state(pid: i64) -> Option<(i64, char)> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut f = stat[stat.rfind(')')? + 2..].split(' ');
    let state = f.next()?.chars().next()?;
    Some((f.next()?.parse().ok()?, state))
}

#[cfg(target_os = "linux")]
#[test]
fn wrappers_with_the_same_pid_in_separate_pid_namespaces_keep_their_own_tasks() {
    // Sandboxes (bubblewrap, a pid namespace per shell) run wrappers in a pid namespace of their
    // own while the server runs on the host, so two wrappers can have the same pid. Each task's
    // pid, process group and slice must be its own host process's, found by the server from the
    // kernel, never the number a wrapper sees for itself.
    let test = "wrappers_with_the_same_pid_in_separate_pid_namespaces_keep_their_own_tasks";
    if !pid_namespaces_available(test) {
        return;
    }
    let uid = unsafe { libc::getuid() };
    if !Path::new(&format!("/run/user/{uid}/bus")).exists() {
        assert!(
            std::env::var_os("CI").is_none(),
            "{test}: CI requires a systemd user bus"
        );
        use std::io::Write;
        let _ = writeln!(std::io::stderr(), "SKIPPED {test}: no systemd user bus");
        return;
    }
    let e = Env::new(
        "pidns",
        &["--pool", "4", "--mem-budget", "4000", "--reserve", "0"],
    );
    let a = wrapper_in_pid_namespace(&e, "a");
    wait_for(&e.dir.join("slice-a"));
    let b = wrapper_in_pid_namespace(&e, "b");
    wait_for(&e.dir.join("slice-b"));
    // The same pid in each namespace.
    let local = e.pid("wrapper-a");
    assert_eq!(e.pid("wrapper-b"), local);
    let local = i64::from(local);

    // Running, with its PGID report taken.
    let task = |tag: &str| {
        until(&format!("pidns-{tag} with a pgid"), || {
            let t = until_listed(&e, "running", &format!("pidns-{tag}"));
            t["pgid"].is_i64().then_some(t)
        })
    };
    let ids = |t: &serde_json::Value| (t["pid"].as_i64().unwrap(), t["pgid"].as_i64().unwrap());
    let (pid_a, pgid_a) = ids(&task("a"));
    let (pid_b, pgid_b) = ids(&task("b"));
    assert_ne!(pid_a, pid_b, "each task shows its own wrapper");
    for (tag, pid, pgid) in [("a", pid_a, pgid_a), ("b", pid_b, pgid_b)] {
        // The host pid of that namespace's wrapper.
        assert_eq!(ns_pids(pid), [pid, local], "task {tag}'s pid");
        // CMD's group, led by the wrapper's child.
        assert_eq!(
            ppid_and_state(pgid).map(|(ppid, _)| ppid),
            Some(pid),
            "task {tag}'s pgid"
        );
        assert_eq!(
            e.read(&format!("slice-{tag}")),
            format!("nicely_{pid}.slice")
        );
    }
    // B starting left A's task alone.
    task("a");

    // A's wrapper dies without DONE: the server stops A's command, and only A's.
    unsafe { libc::kill(pid_a as i32, libc::SIGKILL) };
    until("task a's command stopped", || {
        ppid_and_state(pgid_a)
            .is_none_or(|(_, state)| state == 'Z')
            .then_some(())
    });
    assert!(
        ppid_and_state(pgid_b).is_some_and(|(_, state)| state != 'Z'),
        "task b's command still runs"
    );
    task("b");

    e.go("go-b");
    until("task b finishes", || {
        let running = status_json(&e)["running"].as_array()?.clone();
        (!running.iter().any(|t| t["task"] == "pidns-b")).then_some(())
    });
    e.go("done-a");
    e.go("done-b");
    assert!(finish(a).success());
    assert!(finish(b).success());
}

#[test]
fn nicely_tags_land_on_the_task_record_and_nested_tasks_inherit_them() {
    let e = Env::new("tags", &["--pool", "4", "--mem-budget", "4000"]);
    let tags = "job=123,pr=45,wf.name=CI build 100%=ok";
    let out = e
        .nicely(&[
            "--cpus",
            "2",
            "--key",
            "tagged-outer",
            "--",
            "sh",
            "-c",
            &format!(
                "printf '%s\\n' \"$NICELY_TAGS\"; {NICELY} --cpus 1 --key tagged-inner -- true"
            ),
        ])
        .env("NICELY_TAGS", tags)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(
        !stderr.contains("NICELY_TAGS"),
        "valid tags must not warn: {stderr}"
    );
    // CMD still sees NICELY_TAGS, so a nested wrapper can inherit it.
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), tags);

    let want = serde_json::json!({"job": "123", "pr": "45", "wf.name": "CI build 100%=ok"});
    for task in ["tagged-outer", "tagged-inner"] {
        let ev = until(&format!("task event for {task}"), || {
            task_events(&e.dir).into_iter().find(|v| v["task"] == task)
        });
        assert_eq!(ev["tags"], want, "{task}: {ev}");
    }
}

#[test]
fn invalid_nicely_tags_warn_once_are_dropped_and_the_task_still_runs() {
    let e = Env::new("badtags", &["--pool", "4", "--mem-budget", "4000"]);
    for (i, bad) in ["Job=1", "a=1,a=2", "novalue", "k=x\u{1}y", "=v"]
        .iter()
        .enumerate()
    {
        let key = format!("badtags-{i}");
        let out = e
            .nicely(&["--cpus", "1", "--key", &key, "--", "sh", "-c", "exit 0"])
            .env("NICELY_TAGS", bad)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{bad:?}: {stderr}");
        assert_eq!(
            stderr.matches("NICELY_TAGS").count(),
            1,
            "{bad:?} must warn exactly once: {stderr}"
        );
        let ev = until(&format!("task event for {key}"), || {
            task_events(&e.dir)
                .into_iter()
                .find(|v| v["task"] == key.as_str())
        });
        assert!(
            ev.get("tags").is_none(),
            "{bad:?} must record no tags: {ev}"
        );
    }
}

/// `nicely __gate <fd> sh -c SCRIPT(fd)` with the launcher's end of a fresh socket pair, and ours.
fn gated(dir: &Path, script: impl Fn(i32) -> String) -> (Child, std::os::unix::net::UnixStream) {
    use std::os::fd::AsRawFd;
    let (ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
    let fd = theirs.as_raw_fd();
    let mut c = Command::new(NICELY);
    c.args(["__gate", &fd.to_string(), "sh", "-c", &script(fd)])
        .current_dir(dir);
    unsafe {
        c.pre_exec(move || {
            libc::fcntl(fd, libc::F_SETFD, 0);
            Ok(())
        });
    }
    let child = c.spawn().unwrap();
    drop(theirs);
    (child, ours)
}

#[test]
fn a_launch_gate_whose_wrapper_goes_away_never_starts_the_command() {
    let dir = tempfile::tempdir().unwrap();
    let (child, gate) = gated(dir.path(), |_| "touch ran".into());
    // The wrapper dies here: no go.
    drop(gate);
    assert!(!finish(child).success());
    assert!(!dir.path().join("ran").exists());
}

#[test]
fn a_launch_gate_starts_the_command_on_go_without_passing_it_the_gate() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    // The command is the launcher's own process (exec), and the gate's descriptor is closed.
    let (child, mut gate) = gated(dir.path(), |fd| {
        format!("echo $$ > pid; if [ -e /dev/fd/{fd} ]; then touch leaked; fi; touch ran; exit 7")
    });
    let launcher = child.id();
    gate.write_all(b"g").unwrap();
    assert_eq!(finish(child).code(), Some(7));
    assert!(dir.path().join("ran").exists());
    let pid = fs::read_to_string(dir.path().join("pid")).unwrap();
    assert_eq!(pid.trim(), launcher.to_string());
    assert!(
        !dir.path().join("leaked").exists(),
        "the command got the gate"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn a_killed_wrappers_escaped_orphan_dies_with_its_slice_before_its_charge_goes() {
    let e = Env::new(
        "kh-orphan",
        &["--pool", "2", "--mem-budget", "4000", "--reserve", "0"],
    );
    let uid = unsafe { libc::getuid() };
    // A leftover that leaves CMD's process group and ignores SIGTERM, as a daemon would: only a
    // kill of the whole slice reaches it.
    let a_cmd = format!(
        concat!(
            "printf '%s' \"$NICELY_CGROUP_PARENT\" > slice.tmp && mv slice.tmp slice; ",
            "setsid sh -c 'trap \"\" TERM; echo $$ > orphan.tmp && mv orphan.tmp orphan.pid; ",
            "exec sleep 300' </dev/null >/dev/null 2>&1 & exec {} a"
        ),
        e.hold()
    );
    let mut a = e
        .nicely(&["--cpus", "2", "--key", "kh-a", "--", "sh", "-c", &a_cmd])
        .env("NICELY_CGROUP", "1")
        .current_dir(&e.dir)
        .spawn()
        .unwrap();
    let orphan = e.pid("orphan.pid");
    wait_for(&e.dir.join("slice"));
    let slice_dir = format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/{}",
        e.read("slice")
    );
    // B needs the whole pool. Once granted, it records whether A's slice still held anything.
    let b_cmd = format!("cat {slice_dir}/cgroup.events > seen 2>/dev/null || echo gone > seen");
    let b = e
        .nicely(&["--cpus", "2", "--key", "kh-b", "--", "sh", "-c", &b_cmd])
        .env("NICELY_CGROUP", "1")
        .current_dir(&e.dir)
        .spawn()
        .unwrap();
    until_listed(&e, "queue", "kh-b");

    a.kill().unwrap();
    a.wait().unwrap();
    assert!(finish(b).success());
    let seen = e.read("seen");
    assert!(
        seen == "gone" || seen.lines().any(|l| l == "populated 0"),
        "A's charge went while its slice still ran: {seen}"
    );
    until("the orphan killed with its slice", || {
        (unsafe { libc::kill(orphan, 0) } != 0).then_some(())
    });
}

#[cfg(target_os = "linux")]
#[test]
fn a_wrapper_that_cannot_make_its_launch_gate_never_starts_the_command() {
    let e = Env::new("kh-gate", &["--pool", "2", "--mem-budget", "4000"]);
    let out = e
        .nicely(&["--cpus", "2", "--key", "kh-gate", "--", "touch", "ran"])
        .env("NICELY_CGROUP", "1")
        .env("NICELY_TEST_GATE_FAIL", "1")
        .current_dir(&e.dir)
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(70), "{err}");
    assert!(!e.dir.join("ran").exists(), "the command started: {err}");
    // Its stopped slice gives its charge back: the whole pool is granted again.
    let next = e
        .nicely(&["--cpus", "2", "--key", "kh-next", "--", "touch", "next"])
        .env("NICELY_CGROUP", "1")
        .current_dir(&e.dir)
        .output()
        .unwrap();
    assert!(
        next.status.success(),
        "{}",
        String::from_utf8_lossy(&next.stderr)
    );
    assert!(e.dir.join("next").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn a_queued_wrapper_whose_binary_is_replaced_still_starts_its_command() {
    // The server and B run from an installed nicely that an upgrade replaces while B waits.
    let bin = tempfile::tempdir().unwrap();
    let exe = bin.path().join("nicely");
    fs::copy(NICELY, &exe).unwrap();
    let e = Env::serving_from(
        &exe,
        "kh-upgrade",
        &["--pool", "1", "--mem-budget", "4000", "--reserve", "0"],
        MACHINE,
    );
    let a = e
        .nicely(&["--cpus", "1", "--key", "kh-a", "--", &e.hold()])
        .spawn()
        .unwrap();
    until_listed(&e, "running", "kh-a");
    let like = e.nicely(&["--cpus", "1", "--key", "kh-b", "--", "touch", "ran"]);
    let mut b = Command::new(&exe);
    b.args(like.get_args()).current_dir(&e.dir);
    for (k, v) in like.get_envs() {
        match v {
            Some(v) => b.env(k, v),
            None => b.env_remove(k),
        };
    }
    let b = b
        .env("NICELY_CGROUP", "1")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    until_listed(&e, "queue", "kh-b");
    // As an installer does: the new binary goes in beside the old, then over it.
    fs::copy(NICELY, bin.path().join("nicely.new")).unwrap();
    fs::rename(bin.path().join("nicely.new"), &exe).unwrap();
    e.go("go");
    assert!(finish(a).success());
    let out = b.wait_with_output().unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(e.dir.join("ran").exists());
}
