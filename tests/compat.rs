//! Task-side syntax compatibility corpus (see CONTRIBUTING.md): with NICELY unset, valid lines
//! become the command with placeholders expanded. Add lines for new syntax; never edit or delete a
//! line's flags or command (before stabilisation, an intentional breaking change updates only the
//! line's expected outcome).
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");

enum Expected {
    /// Succeeds with this trimmed stdout and empty stderr.
    Stdout(&'static str),
    /// Exits with this code, empty stdout, and a diagnostic on stderr.
    Exit(i32),
}

use Expected::{Exit, Stdout};

/// The wire protocol the server on `sock` says it speaks, from its identity beside the socket.
fn proto(sock: &Path) -> u64 {
    let id = fs::read_to_string(format!("{}.identity.json", sock.display())).unwrap();
    serde_json::from_str::<serde_json::Value>(&id).unwrap()["protocol"]
        .as_u64()
        .unwrap()
}

/// (flags before `--`, the command after it, expected outcome when off).
const CORPUS: &[(&[&str], &[&str], Expected)] = &[
    (
        &[
            "build",
            "--builder",
            "pilot",
            "--key",
            "ci",
            "--cpus",
            "0",
            "--mem",
            "1G",
        ],
        &["--load", "."],
        Exit(64),
    ),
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
fn off_nicely_run_runs_the_command_with_no_jobserver_and_reaches_no_server() {
    // Governing means the server schedules this work. NICELY=0 turns governing off. With no NICELY
    // and no config file, governing is off too. An outer jobserver's variables don't reach the
    // command either. `nicely run` becomes the command. The PIDs therefore match. A stale
    // NICELY_PARENT is dropped silently while governing is off.
    for (nicely, stale_parent) in [(Some("0"), false), (None, false), (Some("0"), true)] {
        let mut c = Command::new(NICELY);
        c.args([
            "run",
            "-n",
            "4",
            "--",
            "sh",
            "-c",
            "echo $$ ${MAKEFLAGS-none} ${CARGO_MAKEFLAGS-none} ${MFLAGS-none} ${NICELY_GRANTED-none}",
        ])
        .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
        .env("NICELY_SOCK", "/nonexistent/s")
        .env("MAKEFLAGS", "-j2 --jobserver-auth=3,4")
        .env("CARGO_MAKEFLAGS", "-j2 --jobserver-auth=3,4")
        .env("MFLAGS", "-j2")
        .env("NICELY_GRANTED", "2")
        .env_remove("NICELY_PARENT");
        if stale_parent {
            c.env("NICELY_PARENT", "/nonexistent/parent")
                .env("NICELY_PARENT_START", "1");
        }
        match nicely {
            Some(v) => c.env("NICELY", v),
            None => c.env_remove("NICELY"),
        };
        let child = c
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let pid = child.id();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "NICELY={nicely:?}: {out:?}");
        let printed = String::from_utf8_lossy(&out.stdout);
        assert_eq!(
            printed,
            format!("{pid} none none none none\n"),
            "NICELY={nicely:?}"
        );
        assert!(out.stderr.is_empty(), "NICELY={nicely:?}: {out:?}");
    }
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

/// Exit 64 is what scripts rely on: a bad line, a removed command or flag, or a bad value never
/// runs anything, prints nothing on stdout, and says why on stderr.
#[test]
fn invalid_invocations_have_the_legacy_usage_exit_status() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path();
    let dead = {
        let mut c = Command::new("true").spawn().unwrap();
        c.wait().unwrap();
        c.id().to_string()
    };
    let usage = "usage: nicely";
    // (argv, what stderr starts with or names)
    let rows: &[(&[&str], &str)] = &[
        (&["--cpus", "4", "echo"], usage),
        (&["--cpus", "2", "--"], usage),
        (&["--cpus", "0", "--", "echo"], usage),
        (&["--help"], usage),
        (&["run", "-n", "0", "--", "echo"], usage),
        (&["run", "-n", "2", "echo"], usage),
        (&["run", "--mem-per-worker", "bogus", "--", "echo"], usage),
        (&["serve", "--pool", "bogus"], usage),
        (&["--provisional", "--", "echo"], usage),
        (&["--probe-json", "--", "echo"], usage),
        (&["replay", "/unused", "--charge-rule", "bogus"], usage),
        (&["--container-mem", "bogus", "--", "echo"], usage),
        (
            &["--container-mem-per-worker", "bogus", "--", "echo"],
            usage,
        ),
        (
            &[
                "bench", "--key", "k", "--class", "bogus", "--", "echo", "{cpus}",
            ],
            usage,
        ),
        // The status endpoint is loopback only.
        (&["serve", "--status-http", "0.0.0.0:9448"], "loopback"),
        (&["serve", "--status-http", "192.0.2.1:9448"], "loopback"),
        // Removed commands and flags: a script still using one gets usage, not a run or silence.
        (&["sample", "1"], usage),
        (&["cpu", &dead], usage),
        (&["agent", "install", "codex"], usage),
        (&["agent", "install", "claude"], usage),
        (&["serve", "--baseline", "0.5"], usage),
    ];
    for &(args, says) in rows {
        let out = Command::new(NICELY)
            .args(args)
            .env_remove("NICELY")
            .env_remove("NICELY_SERVE_ARGS")
            .env_remove("NICELY_TEST_MACHINE")
            .env("HOME", home)
            .env("CODEX_HOME", home.join("codex"))
            .env("CLAUDE_CONFIG_DIR", home.join("claude"))
            .env("XDG_CONFIG_HOME", home.join("xdg"))
            .env("XDG_STATE_HOME", home.join("state"))
            .env("XDG_RUNTIME_DIR", home)
            .env("NICELY_SOCK", home.join("s"))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(64), "{args:?}: {out:?}");
        assert!(out.stdout.is_empty(), "{args:?}: {out:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        let said = if says == usage {
            err.starts_with(usage)
        } else {
            err.contains(says)
        };
        assert!(said, "{args:?}: stderr should say {says:?}: {err}");
        assert!(
            !home.join("codex").exists() && !home.join("claude").exists(),
            "{args:?} wrote agent config"
        );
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
fn repeated_sizing_flags_exit_64_and_name_both_values() {
    // (argv before the flags, flag, first value, second value)
    let cases: &[(&[&str], &str, &str, &str)] = &[
        (&[], "--cpus", "2", "4"),
        (&[], "--cpus", "1..4", "2..8"),
        (&[], "--mem", "500M", "1G"),
        (&[], "--mem-per-worker", "250M", "500M"),
        (&[], "--container-mem", "1G", "2G"),
        (&[], "--container-mem-per-worker", "300M", "600M"),
        (&[], "--off-cpus", "2", "4"),
        (&[], "--key", "alpha:test", "beta:test"),
        (&[], "--class", "gate", "interactive"),
        (&["bench"], "--key", "alpha", "beta"),
        (&["bench", "--key", "k"], "--mem", "500M", "1G"),
        (&["bench", "--key", "k"], "--mem-per-worker", "200M", "400M"),
        (&["bench", "--key", "k"], "--class", "gate", "interactive"),
    ];
    for &(pre, flag, first, second) in cases {
        let flag_row = format!("{pre:?} {flag}");
        let flag_row = flag_row.as_str();
        // Space-separated form: `--flag first --flag second`
        let out = Command::new(NICELY)
            .args(pre)
            .args([flag, first, flag, second, "--", "echo", "should-not-run"])
            .env("XDG_STATE_HOME", "/nonexistent")
            .env("NICELY_SOCK", "/nonexistent/nicely.sock")
            .env("NICELY", "0")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_TEST_MACHINE", "cpus=8,mem_avail=16000")
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(64),
            "{flag_row} {first} {second}: {out:?}"
        );
        assert!(out.stdout.is_empty(), "{flag_row}: command must not run");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(flag) && stderr.contains(first) && stderr.contains(second),
            "{flag_row}: stderr must name flag and both values, got: {stderr:?}"
        );

        // `=` form mixed with space-separated: `--flag=first --flag second`
        let eq = format!("{flag}={first}");
        let out_eq = Command::new(NICELY)
            .args(pre)
            .args([&eq, flag, second, "--", "echo", "should-not-run"])
            .env("XDG_STATE_HOME", "/nonexistent")
            .env("NICELY_SOCK", "/nonexistent/nicely.sock")
            .env("NICELY", "0")
            .env("XDG_CONFIG_HOME", "/nonexistent")
            .env("NICELY_TEST_MACHINE", "cpus=8,mem_avail=16000")
            .output()
            .unwrap();
        assert_eq!(
            out_eq.status.code(),
            Some(64),
            "{pre:?} {eq} {flag} {second}: {out_eq:?}"
        );
        assert!(
            out_eq.stdout.is_empty(),
            "{pre:?} {eq}: command must not run"
        );
        let stderr_eq = String::from_utf8_lossy(&out_eq.stderr);
        assert!(
            stderr_eq.contains(flag) && stderr_eq.contains(first) && stderr_eq.contains(second),
            "{pre:?} {eq}: stderr must name flag and both values, got: {stderr_eq:?}"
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
    use std::net::TcpStream;
    use std::os::unix::net::UnixStream;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    let dir = PathBuf::from("/tmp").join(format!("nc-compat-newsrv-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("s");

    // Start the REAL new server (without NICELY_TEST_MACHINE on Linux, or with a real config)
    // using an isolated socket, state dir, and config dir. It binds the HTTP port itself: a port
    // picked here and released could be taken before the server binds it, and the server would
    // then serve without HTTP while the test talked to whatever took the port.
    let mut server = Command::new(NICELY)
        .args([
            "serve",
            "--pool",
            "4",
            "--sched",
            "group",
            "--status-http",
            "127.0.0.1:0",
        ])
        .env("NICELY_SOCK", &sock)
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_TEST_MACHINE", "cpus=4,mem_avail=8000")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    // The server announces its listeners once both accept connections. The thread keeps
    // draining stderr so the server never blocks on a full pipe.
    let (tx, rx) = std::sync::mpsc::channel();
    let stderr = BufReader::new(server.stderr.take().unwrap());
    std::thread::spawn(move || {
        for line in stderr.lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let addr: std::net::SocketAddr = loop {
        let line = rx
            .recv_timeout(Duration::from_secs(15))
            .expect("new server never announced it was serving");
        if line.starts_with("nicely: serving ") {
            let url = line
                .split_once("status http http://")
                .unwrap_or_else(|| panic!("server is serving without HTTP status: {line}"))
                .1;
            break url.split_once('/').unwrap().0.parse().unwrap();
        }
    };

    // 1. Old client sending a minimal legacy WANT (no task_id=, no unmeasured=, no cmem=) gets GRANT.
    // It says the server's protocol: a client of another one hands off to the server's binary.
    {
        let mut s = UnixStream::connect(&sock).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        writeln!(
            s,
            "WANT 1 2 0 0 gate 1000 g-old r-old old:task proto={}",
            proto(&sock)
        )
        .unwrap();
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
        #[allow(dead_code)] // an old client decodes it, so it must still parse as a number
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
        assert_eq!(st.schema_version, 2);
        assert_eq!(st.cpus_nominal, 4);
        assert!(st.mem_budget_mb > 0);
        assert_eq!(st.running, 0);
    }

    let _ = server.kill();
    let _ = server.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

fn verify_stopped_wire_against_server(server_bin: &Path, tag: &str, expect_stopped_sig: bool) {
    let dir = PathBuf::from("/tmp").join(format!("ncompat-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("s");
    let mut server = Command::new(server_bin)
        .args(["serve", "--pool", "4"])
        .env("NICELY_SOCK", &sock)
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("XDG_CONFIG_HOME", "/nonexistent")
        .env("NICELY_TEST_MACHINE", "cpus=4,mem_avail=8000")
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    // Startup under load has no fixed bound, so wait for the socket to accept or the server to die.
    while UnixStream::connect(&sock).is_err() {
        assert!(
            server.try_wait().unwrap().is_none(),
            "server {server_bin:?} exited before listening on socket {}",
            sock.display()
        );
        sleep(Duration::from_millis(20));
    }

    // 1. Send the exact additive `STOPPED SIGTTOU` wire line before `EXIT` without bumping proto.
    {
        let mut s = UnixStream::connect(&sock).unwrap();
        writeln!(
            s,
            "WANT 1 1 0 0 background 0 g task=wire-stopped run=compat pid=1 enforce=watchdog wait=1 proto={}",
            proto(&sock)
        )
        .unwrap();
        let mut r = BufReader::new(s.try_clone().unwrap());
        let mut reply = String::new();
        r.read_line(&mut reply).unwrap();
        assert!(reply.starts_with("GRANT 1 "), "{tag}: unexpected {reply:?}");
        writeln!(s, "DONE").unwrap();
        writeln!(s, "STOPPED SIGTTOU").unwrap();
        writeln!(s, "CPU 12").unwrap();
        writeln!(s, "PEAK_MC 100").unwrap();
        writeln!(s, "EXIT 150 5").unwrap();
    }

    // 2. Also send an unknown STOPPED token to prove unrecognized values stay ignored cleanly.
    {
        let mut s = UnixStream::connect(&sock).unwrap();
        writeln!(
            s,
            "WANT 1 1 0 0 background 0 g task=wire-unknown run=compat pid=1 enforce=watchdog wait=1 proto={}",
            proto(&sock)
        )
        .unwrap();
        let mut r = BufReader::new(s.try_clone().unwrap());
        let mut reply = String::new();
        r.read_line(&mut reply).unwrap();
        assert!(reply.starts_with("GRANT 1 "), "{tag}: unexpected {reply:?}");
        writeln!(s, "DONE").unwrap();
        writeln!(s, "STOPPED FUTURE_SIG").unwrap();
        writeln!(s, "EXIT 0 5").unwrap();
    }

    // Wait for both tasks to be recorded and grants released.
    let mut stopped_ev = None;
    let mut unknown_ev = None;
    let state = dir.join("nicely");
    loop {
        assert!(
            server.try_wait().unwrap().is_none(),
            "{tag}: server exited before recording every task"
        );
        for entry in fs::read_dir(&state).into_iter().flatten().flatten() {
            let name = entry.file_name();
            let s = name.to_string_lossy();
            if s.starts_with("events-") && s.ends_with(".jsonl") {
                for line in fs::read_to_string(entry.path()).unwrap_or_default().lines() {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(line)
                        && v["kind"] == "task"
                    {
                        if v["task"] == "wire-stopped" {
                            stopped_ev = Some(v);
                        } else if v["task"] == "wire-unknown" {
                            unknown_ev = Some(v);
                        }
                    }
                }
            }
        }
        if stopped_ev.is_some() && unknown_ev.is_some() {
            break;
        }
        sleep(Duration::from_millis(20));
    }

    // Verify server is still healthy and holds 0 running tasks.
    let mut status_conn = UnixStream::connect(&sock).unwrap();
    writeln!(status_conn, "STATUS").unwrap();
    let mut status_line = String::new();
    BufReader::new(status_conn)
        .read_line(&mut status_line)
        .unwrap();

    let _ = server.kill();
    let _ = server.wait();
    let _ = fs::remove_dir_all(&dir);

    assert!(
        status_line.contains("tasks_running=0") && status_line.contains("tasks_waiting=0"),
        "{tag}: server status after STOPPED line: {status_line:?}"
    );
    let ev = stopped_ev.unwrap_or_else(|| panic!("{tag}: wire-stopped task event missing"));
    assert_eq!(ev["ran"], true, "{tag}: {ev}");
    assert_eq!(ev["exit"], 150, "{tag}: {ev}");
    assert_eq!(ev["clean"], true, "{tag}: {ev}");
    assert_eq!(ev["reclaimed"], false, "{tag}: {ev}");
    if expect_stopped_sig {
        assert_eq!(ev["stopped_sig"], "SIGTTOU", "{tag}: {ev}");
    } else {
        assert!(ev.get("stopped_sig").is_none(), "{tag}: {ev}");
    }

    let uev = unknown_ev.unwrap_or_else(|| panic!("{tag}: wire-unknown task event missing"));
    assert_eq!(uev["exit"], 0, "{tag}: {uev}");
    assert_eq!(uev["clean"], true, "{tag}: {uev}");
    assert!(uev.get("stopped_sig").is_none(), "{tag}: {uev}");
}

#[test]
fn additive_stopped_wire_line_before_exit_is_accepted_without_protocol_bump() {
    verify_stopped_wire_against_server(Path::new(NICELY), "current", true);
}

fn find_old_binary(ver: &str, env_var: &str) -> PathBuf {
    if let Ok(p) = std::env::var(env_var) {
        return PathBuf::from(p);
    }
    let home = std::env::var("HOME").expect("HOME must be set");
    let cand = PathBuf::from(home)
        .join(".local/share/mise/installs/github-supertest-ai-nicely")
        .join(ver)
        .join("nicely");
    assert!(
        cand.is_file(),
        "old nicely {ver} binary not found at {} (set {env_var})",
        cand.display()
    );
    cand
}

#[test]
#[ignore = "requires installed 0.9.3 and 0.8.21 binaries (or NICELY_COMPAT_0_9_3 / NICELY_COMPAT_0_8_21)"]
fn old_servers_0_9_3_and_0_8_21_ignore_stopped_wire_line() {
    for (ver, env_var) in [
        ("0.9.3", "NICELY_COMPAT_0_9_3"),
        ("0.8.21", "NICELY_COMPAT_0_8_21"),
    ] {
        let bin = find_old_binary(ver, env_var);
        let ver_out = Command::new(&bin).arg("--version").output().unwrap();
        let ver_str = String::from_utf8_lossy(&ver_out.stdout).trim().to_string();
        assert_eq!(
            ver_str,
            format!("nicely {ver}"),
            "unexpected binary version"
        );
        verify_stopped_wire_against_server(&bin, &ver.replace('.', "_"), false);
    }
}

/// Queues a fresh task, then one re-asking with an `arrived_ms=` from before the server started,
/// and reports which of the two the server grants first once the pool frees.
fn first_granted_after_a_requeue(server_bin: &Path, tag: &str) -> &'static str {
    let dir = PathBuf::from("/tmp").join(format!("ncompat-arr-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("config")).unwrap();
    let sock = dir.join("s");
    let before_start = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let mut server = Command::new(server_bin)
        .args(["serve", "--pool", "1"])
        .env("NICELY_SOCK", &sock)
        .env("XDG_RUNTIME_DIR", &dir)
        .env("XDG_STATE_HOME", &dir)
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .env("NICELY_TEST_MACHINE", "cpus=4,mem_avail=8000")
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let t = Instant::now();
    while UnixStream::connect(&sock).is_err() {
        assert!(t.elapsed() < Duration::from_secs(10), "{tag}: no socket");
        sleep(Duration::from_millis(20));
    }
    let status = || {
        let mut s = UnixStream::connect(&sock).unwrap();
        writeln!(s, "STATUS").unwrap();
        let mut line = String::new();
        BufReader::new(s).read_line(&mut line).unwrap();
        line
    };
    let until_waiting = |n: usize| {
        let t = Instant::now();
        while !status().contains(&format!("tasks_waiting={n} ")) {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "{tag}: never {n} waiting"
            );
            sleep(Duration::from_millis(20));
        }
    };
    let want = |name: &str, extra: &str| {
        let mut s = UnixStream::connect(&sock).unwrap();
        writeln!(
            s,
            "WANT 1 1 0 0 gate 0 {name} task={name} run=compat pid=1 enforce=watchdog wait=1 proto={}{extra}",
            proto(&sock)
        )
        .unwrap();
        s
    };

    let mut holder = want("holder", "");
    let mut reply = String::new();
    BufReader::new(holder.try_clone().unwrap())
        .read_line(&mut reply)
        .unwrap();
    assert!(reply.starts_with("GRANT 1 "), "{tag}: {reply:?}");
    let (tx, rx) = std::sync::mpsc::channel();
    let mut conns = Vec::new();
    for (i, (name, extra)) in [
        ("fresh", String::new()),
        ("requeued", format!(" arrived_ms={}", before_start - 60_000)),
    ]
    .into_iter()
    .enumerate()
    {
        let s = want(name, &extra);
        until_waiting(i + 1);
        let r = s.try_clone().unwrap();
        let tx = tx.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(r).lines().map_while(Result::ok) {
                if line.starts_with("GRANT ") {
                    let _ = tx.send(name);
                    return;
                }
            }
        });
        conns.push(s);
    }
    writeln!(holder, "DONE\nEXIT 0 1").unwrap();
    drop(holder);
    let first = rx.recv_timeout(Duration::from_secs(10)).unwrap();
    for mut s in conns {
        let _ = writeln!(s, "DONE\nEXIT 0 1");
    }
    let _ = server.kill();
    let _ = server.wait();
    let _ = fs::remove_dir_all(&dir);
    first
}

#[test]
#[ignore = "requires installed 0.9.9 and 0.8.21 binaries (or NICELY_COMPAT_0_9_9 / NICELY_COMPAT_0_8_21)"]
fn old_servers_0_9_9_and_0_8_21_ignore_arrived_ms() {
    for (ver, env_var) in [
        ("0.9.9", "NICELY_COMPAT_0_9_9"),
        ("0.8.21", "NICELY_COMPAT_0_8_21"),
    ] {
        let bin = find_old_binary(ver, env_var);
        let out = Command::new(&bin).arg("--version").output().unwrap();
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            format!("nicely {ver}")
        );
        assert_eq!(
            first_granted_after_a_requeue(&bin, &ver.replace('.', "_")),
            "fresh",
            "{ver}: an old server ignores arrived_ms and queues in arrival order"
        );
    }
}
