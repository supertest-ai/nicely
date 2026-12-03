//! End-to-end tests of `nicely --cpus ... -- cmd` against a real `nicely serve`.
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// A hang guard only: tests wait for conditions, never for a fixed time.
const GUARD: Duration = Duration::from_secs(30);

struct Env {
    dir: PathBuf,
    server: Child,
}

impl Env {
    /// A server with its own socket and runtime dir. Short paths: macOS sockets max out at 104 bytes.
    fn new(tag: &str, serve_args: &[&str]) -> Env {
        let dir = PathBuf::from("/tmp").join(format!("lw-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let server = Command::new(NICELY)
            .arg("serve")
            .args(serve_args)
            .env("NICELY_SOCK", dir.join("s"))
            .env("XDG_RUNTIME_DIR", &dir)
            .env("XDG_STATE_HOME", &dir) // the event record per test, not the user's
            .env("NICELY_LOG", dir.join("server.jsonl"))
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let e = Env { dir, server };
        wait_for(&e.dir.join("s"), 5);
        e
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
            .current_dir(&self.dir);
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

fn wait_for(p: &Path, secs: u64) {
    let t = Instant::now();
    while !p.exists() {
        assert!(
            t.elapsed() < Duration::from_secs(secs),
            "timed out waiting for {}",
            p.display()
        );
        sleep(Duration::from_millis(20));
    }
}

fn finish(mut c: Child, secs: u64) -> std::process::ExitStatus {
    let t = Instant::now();
    loop {
        if let Some(s) = c.try_wait().unwrap() {
            return s;
        }
        if t.elapsed() > Duration::from_secs(secs) {
            let _ = c.kill();
            panic!("did not finish within {secs} s");
        }
        sleep(Duration::from_millis(20));
    }
}

#[test]
fn blocks_until_its_minimum_fits_and_substitutes_the_grant() {
    let e = Env::new(
        "min",
        &["--pool", "4", "--mem-budget", "4000", "--reserve", "0"],
    );
    let a = e
        .nicely(&["--cpus", "3", "--", "sh", "-c", "echo {cpus} > a; sleep 1"])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("a"), 5);
    let t = Instant::now();
    // Only 1 CPU is free: a task needing 2..4 waits for `a`, then gets all 4.
    let b = e
        .nicely(&[
            "--cpus",
            "2..4",
            "--",
            "sh",
            "-c",
            "echo {cpus} {workers} > b",
        ])
        .spawn()
        .unwrap();
    assert!(finish(b, 10).success());
    assert!(
        t.elapsed() >= Duration::from_millis(700),
        "b ran before a released"
    );
    assert!(finish(a, 10).success());
    assert_eq!(e.read("a"), "3");
    assert_eq!(e.read("b"), "4 4");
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
    assert!(finish(c, 10).success());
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
            "echo $$ > pid; exec sleep 30",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("pid"), 5);
    let b = e.nicely(&["--cpus", "1", "--", "true"]).spawn().unwrap();
    sleep(Duration::from_millis(300));
    a.kill().unwrap(); // SIGKILL: no DONE, no cleanup in the wrapper
    a.wait().unwrap();
    let t = Instant::now();
    assert!(finish(b, 5).success());
    assert!(
        t.elapsed() < Duration::from_secs(2),
        "grant not reclaimed promptly"
    );
    // The orphaned command was stopped too.
    let pid: i32 = e.read("pid").parse().unwrap();
    let t = Instant::now();
    while unsafe { libc::kill(pid, 0) } == 0 {
        assert!(
            t.elapsed() < Duration::from_secs(3),
            "orphaned command still running"
        );
        sleep(Duration::from_millis(50));
    }
}

#[test]
fn nested_wrappers_subdivide_the_parent_grant_without_deadlock() {
    let e = Env::new("nest", &["--pool", "4", "--mem-budget", "4000"]);
    // Each nested task logs "S <ns> <cpus> <outer>" / "E <ns> <cpus> <outer>".
    fs::write(
        e.dir.join("t.sh"),
        "now() { python3 -c 'import time;print(time.time_ns())'; }\n\
         echo \"S $(now) $NICELY_CPUS $OUTER\" >> log; sleep 0.3; echo \"E $(now) $NICELY_CPUS $OUTER\" >> log\n",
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
    assert!(finish(o1, 20).success());
    assert!(finish(o2, 20).success());
    let log = e.read("log");
    assert_eq!(
        log.lines().filter(|l| l.starts_with('S')).count(),
        5,
        "{log}"
    );
    for outer in ["1", "2"] {
        // CPUs held at once by one outer's nested tasks never exceed its own grant of 2.
        let mut ev: Vec<(u128, i64)> = log
            .lines()
            .map(|l| l.split_whitespace().collect::<Vec<_>>())
            .filter(|f| f[3] == outer)
            .map(|f| {
                (
                    f[1].parse().unwrap(),
                    if f[0] == "S" {
                        f[2].parse().unwrap()
                    } else {
                        -f[2].parse::<i64>().unwrap()
                    },
                )
            })
            .collect();
        ev.sort();
        let (mut cur, mut max) = (0, 0);
        for (_, d) in ev {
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
        .nicely(&["--cpus", "2", "--", "sh", "-c", "touch a; sleep 0.6"])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("a"), 5);
    let bg = e
        .nicely(&[
            "--cpus",
            "2",
            "--class",
            "background",
            "--",
            "sh",
            "-c",
            "date +%s%N >> order; echo bg >> order",
        ])
        .spawn()
        .unwrap();
    sleep(Duration::from_millis(150));
    let ia = e
        .nicely(&[
            "--cpus",
            "2",
            "--class",
            "interactive",
            "--",
            "sh",
            "-c",
            "echo ia >> order; sleep 0.2",
        ])
        .spawn()
        .unwrap();
    assert!(finish(a, 10).success() && finish(ia, 10).success() && finish(bg, 10).success());
    let order: Vec<String> = e
        .read("order")
        .lines()
        .filter(|l| !l.chars().all(|c| c.is_ascii_digit()))
        .map(String::from)
        .collect();
    assert_eq!(order, ["ia", "bg"]);
}

#[test]
fn interactive_starts_at_once_on_credit_within_the_reserve() {
    let e = Env::new(
        "credit",
        &["--pool", "2", "--mem-budget", "4000", "--reserve", "1"],
    );
    let a = e
        .nicely(&["--cpus", "2", "--", "sh", "-c", "touch a; sleep 2"])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("a"), 5);
    let t = Instant::now();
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
    assert!(finish(ia, 5).success());
    assert!(
        t.elapsed() < Duration::from_millis(1000),
        "interactive waited for the background grant"
    );
    assert_eq!(e.read("ia"), "1");
    assert!(finish(a, 10).success());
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
/// RUNS times; returns each run's grant and whether it succeeded.
fn history_runs(e: &Env, key: &str, declared: &str, mb: u32, runs: usize) -> Vec<(u64, bool)> {
    let script = format!("echo {{mem}} >> m-{key}; python3 -c \"{}\"", hog(mb, 0.8));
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
        ok.push(finish(c, 20).success());
    }
    let m: Vec<u64> = e
        .read(&format!("m-{key}"))
        .lines()
        .map(|l| l.parse().unwrap())
        .collect();
    m.into_iter().zip(ok).collect()
}

#[test]
fn memory_history_replaces_the_declaration_within_a_few_runs() {
    let e = Env::new("hist", &["--pool", "4", "--mem-budget", "8000"]);
    // Over-declared (1 GB per worker, really ~200 MB): the grant comes down to the measured peak.
    let r = history_runs(&e, "over", "1G", 200, 3);
    assert!(r.iter().all(|x| x.1), "{r:?}");
    assert_eq!(r[0].0, 1024, "cold start uses the declaration: {r:?}");
    assert!(
        (200..=400).contains(&r[1].0),
        "then the measured peak plus headroom: {r:?}"
    );
    assert!(r[2].0.abs_diff(r[1].0) * 5 <= r[1].0, "converged: {r:?}");
    // Under-declared (50 MB, really ~600 MB, over the 306 MB cap): killed once, then it fits and
    // converges on the measured peak.
    let r = history_runs(&e, "under", "50M", 600, 4);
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
    let t = Instant::now();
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
    assert!(
        t.elapsed() < Duration::from_secs(5),
        "took {:?}",
        t.elapsed()
    );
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
    let pid: i32 = e.read("pid").parse().unwrap();
    sleep(Duration::from_millis(300));
    assert!(
        unsafe { libc::kill(pid, 0) } != 0,
        "the reparented hog survived"
    );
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
    let pid = |name: &str| -> i32 {
        let t = Instant::now();
        loop {
            if let Ok(p) = e.read(&format!("{name}.pid")).parse() {
                return p;
            }
            assert!(t.elapsed() < GUARD, "hang guard: {name} never started");
            sleep(Duration::from_millis(20));
        }
    };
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
        assert!(finish(c, 30).success());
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
    assert!(finish(c, 30).success());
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
    assert!(finish(c, 30).success());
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
    assert!(finish(c, 30).success());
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
    assert!(finish(c, 30).success());
    let mb = recorded_peak(&e, "mapped");
    assert!(
        mb < 100,
        "recorded peak {mb} MB for reading a cached mapped file"
    );
}

#[test]
fn requests_carry_the_expected_duration_from_history() {
    let e = Env::new("dur", &["--pool", "2", "--mem-budget", "4000"]);
    for _ in 0..2 {
        let c = e
            .nicely(&["--cpus", "1", "--key", "d", "--", "sleep", "0.5"])
            .spawn()
            .unwrap();
        assert!(finish(c, 10).success());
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
    assert!(
        (450..3000).contains(&est[1]),
        "the first run's time on the second: {est:?}"
    );
}

#[test]
fn easy_mode_waits_for_the_whole_request_and_still_reclaims_after_a_crash() {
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
            "echo $$ > pid; exec sleep 30",
        ])
        .spawn()
        .unwrap();
    wait_for(&e.dir.join("pid"), 5);
    // A range is taken whole in EASY mode: 2..4 waits for 4, not starting with the 1 free.
    let b = e
        .nicely(&["--cpus", "2..4", "--", "sh", "-c", "echo {cpus} > b"])
        .spawn()
        .unwrap();
    sleep(Duration::from_millis(400));
    assert!(
        !e.dir.join("b").exists(),
        "started without its whole request"
    );
    a.kill().unwrap();
    a.wait().unwrap();
    assert!(finish(b, 5).success());
    assert_eq!(e.read("b"), "4");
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
    assert!(finish(c, 10).success());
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
    fs::copy(NICELY, &moon).unwrap();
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
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_GROUP")
        .current_dir(&e.dir)
        .spawn()
        .unwrap();
    let pid = c.id().to_string();
    assert!(finish(c, 10).success());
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
    let a = e
        .nicely(&["--cpus", "2", "--mem", "100M", "--", "sleep", "5"])
        .env("MOON_TARGET", "app:e2e")
        .current_dir(&repo)
        .spawn()
        .unwrap();
    let b = e
        .nicely(&["--cpus", "1", "--", "sleep", "5"])
        .env("NICELY_LABEL", "adhoc perf check")
        .spawn()
        .unwrap();
    let t = Instant::now();
    let snap = loop {
        let s = status_json(&e);
        if s["running"].as_array().is_some_and(|r| r.len() == 2) {
            break s;
        }
        assert!(
            t.elapsed() < Duration::from_secs(5),
            "never both running: {s}"
        );
        sleep(Duration::from_millis(100));
    };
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
    assert_eq!(task("sleep")["run"], "adhoc perf check");
    let mut runs: Vec<String> = snap["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["label"].as_str().unwrap().to_string())
        .collect();
    runs.sort();
    assert_eq!(runs, vec!["adhoc perf check", "feat/top-demo"]);
    for c in [a, b] {
        assert!(finish(c, 10).success());
    }
}

#[test]
fn the_watch_stream_reports_an_oom_kill_with_its_grant_and_peak() {
    use std::io::{BufRead, BufReader, Write};
    let e = Env::new("wo", &["--pool", "2", "--mem-budget", "4000"]);
    let mut w = std::os::unix::net::UnixStream::connect(e.dir.join("s")).unwrap();
    writeln!(w, "WATCH").unwrap();
    w.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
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
        assert!(t.elapsed() < Duration::from_secs(10), "no oom event");
    };
    assert_eq!(oom["task"], "app:hog");
    assert_eq!(oom["grant_mb"], 100);
    assert!(oom["peak_mb"].as_u64().is_some_and(|p| p >= 356), "{oom}");
}

/// Stderr lines starting with `prefix`.
fn lines_with(out: &std::process::Output, prefix: &str) -> Vec<String> {
    String::from_utf8_lossy(&out.stderr)
        .lines()
        .filter(|l| l.starts_with(prefix))
        .map(String::from)
        .collect()
}

#[test]
fn a_waiting_wrapper_says_where_it_is_in_line_and_when_it_expects_to_start() {
    let e = Env::new(
        "wait",
        &["--pool", "2", "--mem-budget", "4000", "--sched", "easy"],
    );
    // A 2 s history for the holder, so the head gets a reservation time.
    let c = e
        .nicely(&["--cpus", "2", "--key", "h", "--", "sleep", "2"])
        .spawn()
        .unwrap();
    assert!(finish(c, 10).success());
    let holder = e
        .nicely(&["--cpus", "2", "--key", "h", "--", "sleep", "3"])
        .spawn()
        .unwrap();
    sleep(Duration::from_millis(300));
    let waiter = |target: &str| {
        e.nicely(&["--cpus", "2", "--", "sleep", "0.2"])
            .env("MOON_TARGET", target)
            .env("NICELY_WAIT_EVERY", "1") // seconds between lines; 15 by default
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let a = waiter("app:a");
    sleep(Duration::from_millis(200));
    let b = waiter("app:b");
    let (a, b) = (a.wait_with_output().unwrap(), b.wait_with_output().unwrap());
    assert!(finish(holder, 10).success());
    assert!(a.status.success() && b.status.success());

    let wa = lines_with(&a, "nicely: waiting");
    let first = wa
        .first()
        .unwrap_or_else(|| panic!("no wait line: {}", String::from_utf8_lossy(&a.stderr)));
    assert!(first.starts_with("nicely: waiting for 2 cpu"), "{first}");
    assert!(first.contains("position 1, blocked by cpu"), "{first}");
    // ~Ns until the holder's expected end, or "now" once it has overrun (likely under load).
    assert!(
        first.contains("expected start ~")
            || first.contains("expected start now (running work overran)"),
        "{first}"
    );
    // About one a second over ~2.5 s of waiting, not one per server tick or more.
    assert!((1..=3).contains(&wa.len()), "{wa:?}");
    let ga = lines_with(&a, "nicely: granted");
    assert!(
        ga.len() == 1 && ga[0].starts_with("nicely: granted 2 cpu") && ga[0].contains(" after "),
        "{ga:?}"
    );

    let wb = lines_with(&b, "nicely: waiting");
    assert!(
        wb.iter()
            .any(|l| l.contains("position 2, blocked by reservation for ")
                && l.contains("› app:a")
                && (l.contains("expected start ≥") || l.contains("expected start after the head"))),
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
        .nicely(&["--cpus", "2", "--", "sleep", "3"])
        .env("MOON_TARGET", "app:x")
        .env("NICELY_LABEL", "r1")
        .spawn()
        .unwrap();
    sleep(Duration::from_millis(300));
    let y = e
        .nicely(&["--cpus", "2", "--mem", "300M", "--", "true"])
        .env("MOON_TARGET", "app:y")
        .env("NICELY_LABEL", "r2")
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let t = Instant::now();
    while status_json(&e)["queue"]
        .as_array()
        .is_none_or(|q| q.is_empty())
    {
        assert!(t.elapsed() < Duration::from_secs(3), "y never queued");
        sleep(Duration::from_millis(50));
    }
    let q = &status_json(&e)["queue"][0];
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
    for c in [x, y] {
        assert!(finish(c, 10).success());
    }
}
