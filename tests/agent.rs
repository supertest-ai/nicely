#[path = "support/scrubbed.rs"]
mod scrubbed;
use std::fs;
use std::path::Path;
use std::process::Output;

fn agent(home: &Path, args: &[&str]) -> Output {
    scrubbed::command(env!("CARGO_BIN_EXE_nicely"))
        .args(["agent"])
        .args(args)
        .env("HOME", home)
        .env("CODEX_HOME", home.join("codex"))
        .env("CLAUDE_CONFIG_DIR", home.join("claude"))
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
