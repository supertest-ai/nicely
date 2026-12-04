//! The task-configuration skill's examples must be lines nicely accepts: every `nicely --… -- CMD`
//! line in a fenced block of skills/configuring-tasks/SKILL.md parses (governing off, so this
//! checks only the flags).
use std::process::Command;

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
const SKILL: &str = include_str!("../skills/configuring-tasks/SKILL.md");

#[test]
fn every_nicely_line_in_the_skill_parses() {
    let mut fenced = false;
    let flags: Vec<&str> = SKILL
        .lines()
        .filter(|l| {
            if l.starts_with("```") {
                fenced = !fenced;
            }
            fenced
        })
        .filter_map(|l| l.split_once("nicely --"))
        .filter_map(|(_, rest)| rest.split_once(" -- "))
        .map(|(flags, _)| flags)
        .collect();
    assert!(flags.len() >= 5, "found only {flags:?}");
    for f in flags {
        let args: Vec<String> = format!("--{f}")
            .split_whitespace()
            .map(str::to_string)
            .collect();
        let out = Command::new(NICELY)
            .args(&args)
            .args(["--", "true"])
            .env_remove("NICELY")
            .output()
            .unwrap();
        assert!(
            out.status.success() && out.stderr.is_empty(),
            "nicely {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
