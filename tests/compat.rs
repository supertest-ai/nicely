//! Task-side syntax compatibility corpus (see CONTRIBUTING.md): with NICELY unset, valid lines
//! become the command with placeholders expanded. Add lines for new syntax; never edit or delete a
//! line's flags or command (before stabilisation, an intentional breaking change updates only the
//! line's expected outcome).
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");

enum Expected {
    /// Succeeds with this trimmed stdout and empty stderr.
    Stdout(&'static str),
    /// Exits with this code, empty stdout, and a diagnostic on stderr.
    Exit(i32),
}

use Expected::{Exit, Stdout};

/// (flags before `--`, the command after it, expected outcome when off).
const CORPUS: &[(&[&str], &[&str], Expected)] = &[
    (
        &[],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("1 1 0"),
    ),
    (
        &["--cpus", "4"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("4 4 0"),
    ),
    (
        &["--cpus", "2..8"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("8 8 0"),
    ),
    (
        &["--cpus", "2..6", "--mem-per-worker", "450M"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("6 6 2700"),
    ),
    (
        &["--cpus", "1", "--mem", "800M"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("1 1 800"),
    ),
    (
        &[
            "--cpus",
            "2..8",
            "--mem-per-worker",
            "300M",
            "--class",
            "gate",
        ],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("8 8 2400"),
    ),
    (
        &[
            "--cpus",
            "1..4",
            "--mem",
            "1.5G",
            "--class",
            "interactive",
            "--key",
            "app:build",
        ],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("4 4 1536"),
    ),
    (
        &["--class", "background", "--cpus", "2"],
        &["echo", "{cpus}"],
        Stdout("2"),
    ),
    (&["--mem", "2g"], &["echo", "{mem}"], Stdout("2048")),
    (&["--mem", "700"], &["echo", "{mem}"], Stdout("700")),
    (
        &["--mem-per-worker", "1024K", "--cpus", "3"],
        &["echo", "{mem}"],
        Stdout("3"),
    ),
    (
        &[
            "--key",
            "web:e2e",
            "--cpus",
            "2..6",
            "--mem-per-worker",
            "450M",
        ],
        &["echo", "playwright", "test", "--workers={cpus}"],
        Stdout("playwright test --workers=6"),
    ),
    (
        &["--cpus", "2..8"],
        &[
            "echo",
            "vitest",
            "run",
            "--maxWorkers={workers}",
            "--pool-mem={mem}",
        ],
        Stdout("vitest run --maxWorkers=8 --pool-mem=0"),
    ),
    // Everything after the first `--` is the command, including another `--`.
    (
        &["--cpus", "2"],
        &["sh", "-c", "echo \"$@\"", "x", "--", "{cpus}"],
        Stdout("-- 2"),
    ),
    (
        &[
            "--cpus", "5", "--cpus", "2", "--class", "ignored", "--class", "gate",
        ],
        &[
            "sh",
            "-c",
            r#"printf '<%s>\n' "$@""#,
            "sh",
            "",
            "--mem",
            "{workers}",
            "two words",
        ],
        // Breaking in 0.8.24: repeated value flags exit 64 instead of taking the last value.
        Exit(64),
    ),
    (
        &["--cpus", "1.."],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("8 8 0"),
    ),
    (
        &["--cpus", "2..all", "--mem-per-worker", "300M"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("8 8 2400"),
    ),
    (
        &["--cpus", "2..6", "--mem", "2G", "--unmeasured"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("6 6 2048"),
    ),
    (
        &["--cpus", "2", "--container-mem", "2G"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("2 2 0"),
    ),
    (
        &["--container-mem", "512M", "--mem", "1G"],
        &["echo", "{mem}"],
        Stdout("1024"),
    ),
    (
        &["--cpus", "2..6", "--container-mem-per-worker", "600M"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("6 6 0"),
    ),
    (
        &[
            "--cpus",
            "2..6",
            "--mem",
            "500M",
            "--container-mem",
            "400M",
            "--container-mem-per-worker",
            "600M",
        ],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("6 6 500"),
    ),
    (
        &[
            "--cpus",
            "3",
            "--mem-per-worker",
            "200M",
            "--container-mem-per-worker",
            "512M",
        ],
        &["echo", "{cpus}", "{mem}"],
        Stdout("3 600"),
    ),
    (
        &["--provisional"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("1 1 0"),
    ),
    (
        &[
            "--provisional",
            "--provisional",
            "--cpus",
            "1..4",
            "--mem",
            "1G",
        ],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("4 4 1024"),
    ),
    (
        &["--provisional", "--probe-json", "--probe-json"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("1 1 0"),
    ),
];

#[test]
fn every_profile_in_the_corpus_parses_to_the_same_command() {
    for (flags, cmd, want) in CORPUS {
        let out = Command::new(NICELY)
            .args(*flags)
            .arg("--")
            .args(*cmd)
            .env_remove("NICELY")
            .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
            .env_remove("NICELY_CLASS")
            .env("NICELY_TEST_MACHINE", "cpus=8,mem_avail=16000")
            .output()
            .unwrap();
        match want {
            Stdout(expected) => {
                assert!(
                    out.status.success(),
                    "{flags:?}: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                assert_eq!(
                    String::from_utf8_lossy(&out.stdout).trim(),
                    *expected,
                    "{flags:?} -- {cmd:?}"
                );
                assert_eq!(String::from_utf8_lossy(&out.stderr), "", "{flags:?}");
            }
            Exit(code) => {
                assert_eq!(
                    out.status.code(),
                    Some(*code),
                    "{flags:?} -- {cmd:?}: {out:?}"
                );
                assert!(out.stdout.is_empty(), "{flags:?}: command must not run");
                assert!(
                    !out.stderr.is_empty(),
                    "{flags:?}: expected diagnostic on stderr"
                );
            }
        }
    }
}

#[test]
fn off_caps_cpus_and_scales_per_worker_memory() {
    for (width, machine, expected) in [
        ("31", "cpus=14,mem_avail=1024", "14 14 4700 14 14 4700"),
        ("16..31", "cpus=7,mem_avail=1024", "7 7 2600 7 7 2600"),
    ] {
        let out = Command::new(NICELY)
            .args([
                "--cpus",
                width,
                "--mem",
                "500M",
                "--mem-per-worker",
                "300M",
                "--",
                "sh",
                "-c",
                r#"echo "$@" "$NICELY_CPUS" "$NICELY_WORKERS" "$NICELY_MEM_MB""#,
                "test",
                "{cpus}",
                "{workers}",
                "{mem}",
            ])
            .env_remove("NICELY")
            .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
            .env("NICELY_TEST_MACHINE", machine)
            .output()
            .unwrap();
        assert!(out.status.success(), "{:?}", out);
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            expected,
            "{width} on {machine}"
        );
        assert!(out.stderr.is_empty(), "{:?}", out);
    }
}

#[test]
fn off_resolves_open_ended_cpu_ranges_and_scales_memory() {
    for (nicely_env, width, machine, expected) in [
        (None, "1..", "cpus=8,mem_avail=16000", "8 8 2900 8 8 2900"),
        (
            Some("0"),
            "1..all",
            "cpus=8,mem_avail=16000",
            "8 8 2900 8 8 2900",
        ),
        (
            Some("0"),
            "4..",
            "cpus=6,mem_avail=16000",
            "6 6 2300 6 6 2300",
        ),
        (
            None,
            "4..all",
            "cpus=6,mem_avail=16000",
            "6 6 2300 6 6 2300",
        ),
        // Edge case: lower bound exceeds available CPUs; matches 4..4 capped at machine CPUs.
        (
            Some("0"),
            "4..",
            "cpus=2,mem_avail=16000",
            "2 2 1100 2 2 1100",
        ),
        (
            None,
            "4..all",
            "cpus=2,mem_avail=16000",
            "2 2 1100 2 2 1100",
        ),
    ] {
        let mut c = Command::new(NICELY);
        c.args([
            "--cpus",
            width,
            "--mem",
            "500M",
            "--mem-per-worker",
            "300M",
            "--",
            "sh",
            "-c",
            r#"echo "$@" "$NICELY_CPUS" "$NICELY_WORKERS" "$NICELY_MEM_MB""#,
            "test",
            "{cpus}",
            "{workers}",
            "{mem}",
        ])
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_TEST_MACHINE", machine);
        match nicely_env {
            Some(v) => c.env("NICELY", v),
            None => c.env_remove("NICELY"),
        };
        let out = c.output().unwrap();
        assert!(out.status.success(), "{width} on {machine}: {out:?}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            expected,
            "{width} on {machine}"
        );
        assert!(out.stderr.is_empty(), "{width} on {machine}: {out:?}");
    }
}

#[test]
fn off_ignores_an_invalid_test_fixture() {
    let out = Command::new(NICELY)
        .args(["--cpus", "1", "--", "echo", "{cpus}"])
        .env("NICELY", "0")
        .env("NICELY_TEST_MACHINE", "invalid")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(out.stdout, b"1\n");
    assert!(out.stderr.is_empty(), "{out:?}");
}

#[test]
fn off_the_wrapper_becomes_the_command_same_pid() {
    let child = Command::new(NICELY)
        .args(["--cpus", "2", "--", "sh", "-c", "echo $$"])
        .env_remove("NICELY")
        .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let out = child.wait_with_output().unwrap();
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), pid.to_string());
}

#[test]
fn off_signals_reach_the_command_and_its_exit_code_comes_back() {
    let mut child = Command::new(NICELY)
        .args([
            "--cpus",
            "1",
            "--",
            "sh",
            "-c",
            "trap 'exit 42' TERM; echo ready; while :; do sleep 0.05; done",
        ])
        .env_remove("NICELY")
        .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    // Wait for the trap to be set (a condition, not a sleep), then signal the pid we spawned.
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line.trim(), "ready");
    unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
    assert_eq!(child.wait().unwrap().code(), Some(42));
}

#[test]
fn invalid_invocations_have_the_legacy_usage_exit_status() {
    for args in [
        &["--cpus", "4", "echo"][..],
        &["--cpus", "2", "--"],
        &["--cpus", "0", "--", "echo"],
        &["--help"],
        &["run", "-n", "0", "--", "echo"],
        &["run", "-n", "2", "echo"],
        &["serve", "--pool", "bogus"],
        &["replay", "/unused", "--charge-rule", "bogus"],
        &["--container-mem", "bogus", "--", "echo"],
        &["--container-mem-per-worker", "bogus", "--", "echo"],
    ] {
        let out = Command::new(NICELY)
            .args(args)
            .env_remove("NICELY")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env_remove("NICELY_TEST_MACHINE")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(64), "{args:?}: {out:?}");
        assert!(out.stdout.is_empty(), "{args:?}: {out:?}");
        assert!(String::from_utf8_lossy(&out.stderr).starts_with("usage: nicely"));
    }
}

#[test]
fn invalid_open_ended_cpu_ranges_exit_with_usage() {
    for bad in [
        "0..", "0..all", "..", "..8", "..all", "all", "1..foo", "1..all2", "1..ALL", "1...",
    ] {
        let out = Command::new(NICELY)
            .args(["--cpus", bad, "--", "echo", "{cpus}"])
            .env("NICELY", "0")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env_remove("NICELY_TEST_MACHINE")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(64), "{bad:?}: {out:?}");
        assert!(out.stdout.is_empty(), "{bad:?}: {out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.starts_with("usage: nicely") && stderr.contains("A..|A..all"),
            "{bad:?}: {stderr}"
        );
    }
}

#[test]
fn serve_rejects_a_nonfinite_feedback_baseline() {
    for baseline in ["NaN", "inf"] {
        let output = Command::new(NICELY)
            .args(["serve", "--baseline", baseline])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(64), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("--baseline must be finite"));
    }
}

#[test]
fn repeated_sizing_flags_exit_64_and_name_both_values() {
    let cases: &[(&str, &str, &str)] = &[
        ("--cpus", "2", "4"),
        ("--cpus", "1..4", "2..8"),
        ("--mem", "500M", "1G"),
        ("--mem-per-worker", "250M", "500M"),
        ("--container-mem", "1G", "2G"),
        ("--container-mem-per-worker", "300M", "600M"),
        ("--off-cpus", "2", "4"),
        ("--key", "alpha:test", "beta:test"),
        ("--class", "gate", "interactive"),
    ];
    for &(flag, first, second) in cases {
        // Space-separated form: `--flag first --flag second`
        let out = Command::new(NICELY)
            .args([flag, first, flag, second, "--", "echo", "should-not-run"])
            .env("NICELY", "0")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_TEST_MACHINE", "cpus=8,mem_avail=16000")
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(64),
            "{flag} {first} {second}: {out:?}"
        );
        assert!(out.stdout.is_empty(), "{flag}: command must not run");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(flag) && stderr.contains(first) && stderr.contains(second),
            "{flag}: stderr must name flag and both values, got: {stderr:?}"
        );

        // `=` form mixed with space-separated: `--flag=first --flag second`
        let eq = format!("{flag}={first}");
        let out_eq = Command::new(NICELY)
            .args([&eq, flag, second, "--", "echo", "should-not-run"])
            .env("NICELY", "0")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_TEST_MACHINE", "cpus=8,mem_avail=16000")
            .output()
            .unwrap();
        assert_eq!(
            out_eq.status.code(),
            Some(64),
            "{eq} {flag} {second}: {out_eq:?}"
        );
        assert!(out_eq.stdout.is_empty(), "{eq}: command must not run");
        let stderr_eq = String::from_utf8_lossy(&out_eq.stderr);
        assert!(
            stderr_eq.contains(flag) && stderr_eq.contains(first) && stderr_eq.contains(second),
            "{eq}: stderr must name flag and both values, got: {stderr_eq:?}"
        );
    }

    // `nicely run` also rejects repeated `--class` naming both values.
    let run_out = Command::new(NICELY)
        .args([
            "run",
            "--class",
            "gate",
            "--class",
            "background",
            "--",
            "echo",
            "should-not-run",
        ])
        .env("NICELY", "0")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .output()
        .unwrap();
    assert_eq!(run_out.status.code(), Some(64), "{run_out:?}");
    assert!(run_out.stdout.is_empty());
    let run_stderr = String::from_utf8_lossy(&run_out.stderr);
    assert!(
        run_stderr.contains("--class")
            && run_stderr.contains("gate")
            && run_stderr.contains("background"),
        "nicely run repeated --class stderr: {run_stderr:?}"
    );

    // Boolean flags stay idempotent, and repeated flags after `--` belong to CMD.
    let ok = Command::new(NICELY)
        .args([
            "--cpus",
            "2",
            "--unmeasured",
            "--unmeasured",
            "--key",
            "--mem",
            "--mem",
            "512M",
            "--",
            "echo",
            "--cpus",
            "4",
            "--cpus",
            "8",
        ])
        .env("NICELY", "0")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_TEST_MACHINE", "cpus=8,mem_avail=16000")
        .output()
        .unwrap();
    assert!(ok.status.success(), "{ok:?}");
    assert_eq!(
        String::from_utf8_lossy(&ok.stdout).trim(),
        "--cpus 4 --cpus 8"
    );
}

#[test]
fn compat_new_client_against_old_server_without_daemon_anon_fields() {
    use std::io::Write;
    use std::os::unix::net::UnixListener;
    use std::path::PathBuf;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::time::Duration;

    let dir = PathBuf::from("/tmp").join(format!("nc-compat-oldsrv-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("s");

    // Pre-change (0.9.4) Snapshot JSON: has legacy daemon_current_mb/daemon_peak_mb/daemon_shared
    // on TaskView and omits all new daemon_anon_* fields everywhere.
    let old_snapshot_val: serde_json::Value = serde_json::from_str(
        r#"{
            "snapshot": {
                "schema": 1,
                "t_ms": 1700000000000,
                "sched": "group",
                "cpus_nominal": 8,
                "cpus_pool": 8,
                "cpus_outside": 0.0,
                "cpus_competing": 0.0,
                "cpus_used": 2,
                "mem_budget_mb": 12000,
                "mem_reserved_mb": 2000,
                "mem_avail_mb": 10000,
                "load1": 0.5,
                "psi_cpu_pct": 0.0,
                "mem_pressure": "psi 0%",
                "mem_backstop": false,
                "supervised": false,
                "head": null,
                "runs": [],
                "running": [{
                    "id": 1,
                    "group": "g1",
                    "run": "deploy",
                    "task": "docker:build",
                    "class": "gate",
                    "want_cpus": "2..2",
                    "want_mem_mb": 2000,
                    "want_mem_per_worker_mb": 0,
                    "need_cpus": 2,
                    "need_mem_mb": 2000,
                    "cpus": 2,
                    "mem_mb": 2000,
                    "peak_mb": 16,
                    "current_mb": 10,
                    "cpu_ms": 100,
                    "cores": 0.1,
                    "cores_now": 0.0,
                    "cores_peak": 0.1,
                    "unmeasured": true,
                    "daemon_current_mb": 180,
                    "daemon_peak_mb": 350,
                    "daemon_shared": 2,
                    "elapsed_s": 5.0,
                    "expected_s": 60.0,
                    "blocked": null,
                    "why": null,
                    "start_in_s": null,
                    "start_at_least": false,
                    "pid": 1234,
                    "pgid": 1234,
                    "enforce": "cgroup",
                    "history_mb": null,
                    "history_cores": null,
                    "thread": null
                }],
                "queue": []
            }
        }"#,
    )
    .unwrap();
    let old_snapshot_line = old_snapshot_val.to_string();

    let listener = UnixListener::bind(&sock).unwrap();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_srv = Arc::clone(&stop);
    let snap_srv = old_snapshot_line.clone();

    let handle = std::thread::spawn(move || {
        while !stop_srv.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    // On macOS/BSD, accepted sockets inherit O_NONBLOCK from the non-blocking
                    // listener; restore blocking mode so read_line waits for DONE instead of
                    // returning WouldBlock immediately after GRANT.
                    stream.set_nonblocking(false).unwrap();
                    let snap_line = snap_srv.clone();
                    std::thread::spawn(move || {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let reader_stream = stream.try_clone().unwrap();
                        let mut reader = BufReader::new(reader_stream);
                        let mut first = String::new();
                        if reader.read_line(&mut first).unwrap_or(0) == 0 {
                            return;
                        }
                        if first.trim() == "WATCH" {
                            // Send two snapshots so `nicely top --once` completes immediately.
                            let _ = writeln!(stream, "{snap_line}");
                            let _ = writeln!(stream, "{snap_line}");
                            let _ = stream.flush();
                        } else if first.starts_with("WANT ") {
                            let _ = writeln!(stream, "GRANT 1 512");
                            let _ = stream.flush();
                            let mut line = String::new();
                            let mut sent_daemon = false;
                            while reader.read_line(&mut line).unwrap_or(0) > 0 {
                                if line.trim() == "DONE" && !sent_daemon {
                                    // Match real server timing: send DAEMON immediately on DONE
                                    // (old server omits `danon=`).
                                    let _ = writeln!(stream, "DAEMON dmb=350 dsh=1");
                                    let _ = stream.flush();
                                    sent_daemon = true;
                                }
                                line.clear();
                            }
                        }
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    // 1. New `nicely status --json` against old server omits daemon_anon_* (never 0) and preserves legacy fields.
    let status = Command::new(NICELY)
        .args(["status", "--json"])
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", &sock)
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_HANDOFF", "1")
        .output()
        .unwrap();
    assert!(
        status.status.success(),
        "status --json failed against old server: {}",
        String::from_utf8_lossy(&status.stderr)
    );
    let snap: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert!(snap.get("daemon_anon_mb").is_none(), "{snap}");
    assert_eq!(snap["running"][0]["daemon_peak_mb"], 350);
    assert!(snap["running"][0].get("daemon_anon_peak_mb").is_none());

    // 2. New `nicely top --once` against old server renders legacy +d... figures cleanly.
    let top = Command::new(NICELY)
        .args(["top", "--once", "140x30"])
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", &sock)
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_HANDOFF", "1")
        .output()
        .unwrap();
    assert!(
        top.status.success(),
        "top --once failed against old server: {}",
        String::from_utf8_lossy(&top.stderr)
    );
    let top_out = String::from_utf8_lossy(&top.stdout);
    assert!(
        top_out.contains("docker:build")
            && top_out.contains("[unm]")
            && top_out.contains("+d180M")
            && top_out.contains("+d350M"),
        "top output missing legacy daemon figures:\n{top_out}"
    );

    // 3. New wrapper with --unmeasured against old server parses `DAEMON dmb=350 dsh=1` (no `danon=`).
    let run = Command::new(NICELY)
        .args([
            "--cpus",
            "1",
            "--mem",
            "512M",
            "--unmeasured",
            "--key",
            "compat:old-srv",
            "--",
            "echo",
            "ok-old-srv",
        ])
        .env("NICELY", "1")
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_SOCK", &sock)
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("NICELY_CGROUP", "0")
        .env("NICELY_HANDOFF", "1")
        .env_remove("NICELY_PARENT")
        .env_remove("NICELY_GROUP")
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "wrapper failed against old server: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&run.stdout).trim(), "ok-old-srv");
    let mem_dir = dir.join("nicely/mem");
    let hist_file = std::fs::read_dir(&mem_dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("compat_old-srv-")
        })
        .expect("history file written");
    let hist = std::fs::read_to_string(hist_file).unwrap();
    assert!(hist.contains("dmb=350 dsh=1"), "{hist}");
    assert!(!hist.contains("danon="), "{hist}");

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn compat_old_client_against_new_server_ignores_additive_daemon_anon_fields() {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::os::unix::net::UnixStream;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    let dir = PathBuf::from("/tmp").join(format!("nc-compat-newsrv-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("s");
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let addr_s = addr.to_string();

    // Start the REAL new server (without NICELY_TEST_MACHINE on Linux, or with a real config)
    // using an isolated socket, state dir, and config dir.
    let mut server = Command::new(NICELY)
        .args([
            "serve",
            "--pool",
            "4",
            "--sched",
            "group",
            "--status-http",
            &addr_s,
        ])
        .env("NICELY_SOCK", &sock)
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_TEST_MACHINE", "cpus=4,mem_avail=8000")
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(15);
    while !sock.exists() || TcpStream::connect(addr).is_err() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for new server"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // 1. Old client sending a minimal legacy WANT (no task_id=, no unmeasured=, no cmem=) gets GRANT.
    {
        let mut s = UnixStream::connect(&sock).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        writeln!(s, "WANT 1 2 0 0 gate 1000 g-old r-old old:task").unwrap();
        let mut reader = BufReader::new(s.try_clone().unwrap());
        let mut grant = String::new();
        reader.read_line(&mut grant).unwrap();
        assert!(
            grant.starts_with("GRANT "),
            "old WANT must be granted by new server, got: {grant:?}"
        );
        writeln!(s, "DONE").unwrap();
        writeln!(s, "EXIT 0 0").unwrap();
        let _ = s.shutdown(std::net::Shutdown::Write);
        let mut eof = Vec::new();
        let _ = s.read_to_end(&mut eof);
    }

    // 2. Old WATCH client deserializing only pre-change Snapshot fields succeeds cleanly.
    #[derive(serde::Deserialize)]
    struct OldWatchLine {
        snapshot: OldSnapshot,
    }
    #[derive(serde::Deserialize)]
    struct OldSnapshot {
        schema: u32,
        sched: String,
        cpus_nominal: usize,
        cpus_pool: usize,
        mem_budget_mb: usize,
        running: Vec<serde_json::Value>,
    }
    {
        let watch_deadline = Instant::now() + Duration::from_secs(10);
        let parsed = loop {
            let mut s = UnixStream::connect(&sock).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            writeln!(s, "WATCH").unwrap();
            let mut line = String::new();
            BufReader::new(s).read_line(&mut line).unwrap();
            let parsed: OldWatchLine = serde_json::from_str(&line)
                .unwrap_or_else(|e| panic!("old WATCH client failed to parse {line}: {e}"));
            if parsed.snapshot.running.is_empty() || Instant::now() >= watch_deadline {
                break parsed;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert_eq!(parsed.snapshot.schema, 1);
        assert_eq!(parsed.snapshot.sched, "group");
        assert_eq!(parsed.snapshot.cpus_nominal, 4);
        assert_eq!(parsed.snapshot.cpus_pool, 4);
        assert!(parsed.snapshot.mem_budget_mb > 0);
        assert!(parsed.snapshot.running.is_empty());
    }

    // 3. Old /v1/status client deserializing only pre-change HttpStatus fields succeeds cleanly.
    #[derive(serde::Deserialize)]
    struct OldHttpStatus {
        schema_version: u32,
        cpus_nominal: usize,
        mem_budget_mb: usize,
        running: usize,
    }
    {
        let http_deadline = Instant::now() + Duration::from_secs(10);
        let st = loop {
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            s.write_all(b"GET /v1/status HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .unwrap();
            let mut resp = String::new();
            s.read_to_string(&mut resp).unwrap();
            let (_, body) = resp.split_once("\r\n\r\n").unwrap();
            let st: OldHttpStatus = serde_json::from_str(body)
                .unwrap_or_else(|e| panic!("old HTTP client failed to parse {body}: {e}"));
            if st.running == 0 || Instant::now() >= http_deadline {
                break st;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert_eq!(st.schema_version, 1);
        assert_eq!(st.cpus_nominal, 4);
        assert!(st.mem_budget_mb > 0);
        assert_eq!(st.running, 0);
    }

    // 4. Old DAEMON parser (only knowing dmb= and dsh=) ignores new `danon=` token cleanly.
    let parse_old_daemon = |line: &str| -> Option<(Option<u64>, Option<usize>)> {
        let parts: Vec<&str> = line.split_whitespace().collect();
        let ["DAEMON", rest @ ..] = parts.as_slice() else {
            return None;
        };
        let (mut dmb, mut dsh) = (None, None);
        for (k, v) in rest.iter().filter_map(|f| f.split_once('=')) {
            match k {
                "dmb" => dmb = v.parse().ok(),
                "dsh" => dsh = v.parse().ok(),
                _ => {}
            }
        }
        dmb.map(|m| (Some(m), dsh))
    };
    assert_eq!(
        parse_old_daemon("DAEMON dmb=350 dsh=1 danon=120\n"),
        Some((Some(350), Some(1)))
    );

    // 5. Old config.toml reader (without `daemon_cgroups`) ignores the new key cleanly.
    #[derive(serde::Deserialize, Debug, PartialEq)]
    struct OldConfig {
        govern: Option<bool>,
        alone_grace_s: Option<u64>,
    }
    let old_cfg: OldConfig = toml::from_str(
        "govern = true\nalone_grace_s = 120\ndaemon_cgroups = [\"system.slice/docker.service\", \"system.slice/containerd.service\"]\n",
    )
    .expect("old config.toml parser must ignore daemon_cgroups");
    assert_eq!(
        old_cfg,
        OldConfig {
            govern: Some(true),
            alone_grace_s: Some(120),
        }
    );

    let _ = server.kill();
    let _ = server.wait();
    let _ = std::fs::remove_dir_all(&dir);
}
