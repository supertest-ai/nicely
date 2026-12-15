use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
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
fn installs_the_printable_rule_for_each_agent_without_enabling_the_governor() {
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

    for (harness, relative_path) in [
        ("codex", "codex/AGENTS.md"),
        ("claude", "claude/rules/nicely-agent-guidance.md"),
    ] {
        let result = agent(home, &["install", harness]);
        assert!(result.status.success(), "{result:?}");
        let installed = fs::read_to_string(home.join(relative_path)).unwrap();
        assert!(installed.contains(&guidance));
        let repeated = agent(home, &["install", harness]);
        assert!(repeated.status.success(), "{repeated:?}");
        assert_eq!(
            fs::read_to_string(home.join(relative_path)).unwrap(),
            installed
        );
    }
    assert!(
        !home.join("xdg").exists(),
        "installing guidance must not change Nicely config"
    );
}

#[test]
fn codex_install_edits_the_effective_file_and_preserves_its_symlink_and_permissions() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path();
    let codex = home.join("codex");
    fs::create_dir(&codex).unwrap();
    let regular = codex.join("AGENTS.md");
    let active = codex.join("AGENTS.override.md");
    let shared = home.join("shared.md");
    fs::write(&regular, "Keep the regular text.\n").unwrap();
    fs::write(&shared, "Keep the override text exactly.").unwrap();
    fs::set_permissions(&shared, fs::Permissions::from_mode(0o640)).unwrap();
    symlink("../shared.md", &active).unwrap();

    let result = agent(home, &["install", "codex"]);
    assert!(result.status.success(), "{result:?}");
    assert_eq!(fs::read_link(active).unwrap(), Path::new("../shared.md"));
    assert_eq!(
        fs::read_to_string(regular).unwrap(),
        "Keep the regular text.\n"
    );
    assert!(
        fs::read_to_string(&shared)
            .unwrap()
            .starts_with("Keep the override text exactly.")
    );
    assert_eq!(
        fs::metadata(shared).unwrap().permissions().mode() & 0o777,
        0o640
    );
}

#[test]
fn claude_install_keeps_existing_user_instructions_and_refuses_a_broken_managed_block() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path();
    let rules = home.join("claude/rules");
    fs::create_dir_all(&rules).unwrap();
    let local_rule = rules.join("my-rule.md");
    fs::write(&local_rule, "My rule\n").unwrap();
    let result = agent(home, &["install", "claude"]);
    assert!(result.status.success(), "{result:?}");
    assert_eq!(fs::read_to_string(local_rule).unwrap(), "My rule\n");

    let managed = rules.join("nicely-agent-guidance.md");
    let contents = fs::read_to_string(&managed).unwrap();
    let broken = contents
        .lines()
        .find(|line| line.starts_with("<!--"))
        .unwrap();
    fs::write(&managed, format!("{broken}\nMy hand-written text\n")).unwrap();
    let before = fs::read(&managed).unwrap();
    let result = agent(home, &["install", "claude"]);
    assert!(!result.status.success(), "{result:?}");
    assert_eq!(fs::read(managed).unwrap(), before);
}

#[test]
fn installs_into_the_default_homes_and_leaves_an_empty_codex_override_empty() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path();
    let codex = home.join(".codex");
    fs::create_dir(&codex).unwrap();
    let override_path = codex.join("AGENTS.override.md");
    fs::write(&override_path, "").unwrap();
    let guidance = String::from_utf8(agent(home, &["print"]).stdout).unwrap();

    for (harness, path) in [
        ("codex", ".codex/AGENTS.md"),
        ("claude", ".claude/rules/nicely-agent-guidance.md"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_nicely"))
            .args(["agent", "install", harness])
            .env("HOME", home)
            .env_remove("CODEX_HOME")
            .env_remove("CLAUDE_CONFIG_DIR")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(
            fs::read_to_string(home.join(path))
                .unwrap()
                .contains(&guidance)
        );
    }
    assert!(fs::read(&override_path).unwrap().is_empty());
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
