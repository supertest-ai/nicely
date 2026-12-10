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
    (
        &["--cpus", "1", "--mem", "4.5G", "--session-bus"],
        &["echo", "{cpus}", "{workers}", "{mem}"],
        Stdout("1 1 4608"),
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
