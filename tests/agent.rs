use std::fs;
use std::path::Path;
use std::process::{Command, Output};

fn agent(home: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nicely"))
        .args(["agent"])
        .args(args)
        .env("HOME", home)
        .env("CODEX_HOME", home.join("codex"))
        .env("CLAUDE_CONFIG_DIR", home.join("claude"))
        .env_remove("NICELY")
        .env("XDG_CONFIG_HOME", home.join("xdg"))
        .output()
        .unwrap()
}

#[test]
fn print_shows_the_guidance_and_writes_nothing() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path();
    let printed = agent(home, &["print"]);
    assert!(printed.status.success(), "{printed:?}");
    let guidance = String::from_utf8(printed.stdout).unwrap();
    assert!(!guidance.trim().is_empty());
    assert!(
        guidance.contains("nicely bench")
            && guidance.contains("{cpus}")
            && guidance.contains("proposed"),
        "expected bench guidance in `nicely agent print`: {guidance}"
    );
    assert_eq!(
        fs::read_dir(home).unwrap().count(),
        0,
        "print must be read-only"
    );
}

/// Removed in 0.11: a leftover in someone's script must fail loudly, not run or be ignored.
#[test]
fn removed_commands_and_the_baseline_flag_exit_64_with_usage() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path();
    let dead = {
        let mut c = Command::new("true").spawn().unwrap();
        c.wait().unwrap();
        c.id().to_string()
    };
    for args in [
        vec!["sample", "1"],
        vec!["cpu", dead.as_str()],
        vec!["agent", "install", "codex"],
        vec!["agent", "install", "claude"],
        vec!["serve", "--baseline", "0.5"],
    ] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_nicely"))
            .args(&args)
            .env("HOME", home)
            .env("CODEX_HOME", home.join("codex"))
            .env("CLAUDE_CONFIG_DIR", home.join("claude"))
            .env_remove("NICELY")
            .env_remove("NICELY_SERVE_ARGS")
            .env("XDG_CONFIG_HOME", home.join("xdg"))
            .env("XDG_STATE_HOME", home.join("state"))
            .env("XDG_RUNTIME_DIR", home)
            .env("NICELY_SOCK", home.join("s"))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        // A removed command stops at once; one that still runs (a server, a sampler) is a failure.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while child.try_wait().unwrap().is_none() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        if child.try_wait().unwrap().is_none() {
            let _ = child.kill();
        }
        let out = child.wait_with_output().unwrap();
        assert_eq!(out.status.code(), Some(64), "nicely {args:?}: {out:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.starts_with("usage: "), "nicely {args:?}: {err}");
        assert!(!home.join("codex").exists() && !home.join("claude").exists());
    }
}
