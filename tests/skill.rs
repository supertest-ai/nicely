//! The task-configuration skill's examples must be lines nicely accepts and fills in: every
//! `nicely --…` line in a fenced block of skills/configuring-tasks/SKILL.md has ` -- CMD`, parses,
//! and leaves no placeholder unfilled (governing off, on a fixed machine, so this checks only the
//! public task syntax).
use std::process::Command;

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
const SKILL: &str = include_str!("../skills/configuring-tasks/SKILL.md");

/// Each example's flags and CMD, split on its first ` -- `.
fn examples() -> Vec<(&'static str, &'static str)> {
    let mut fenced = false;
    let found: Vec<_> = SKILL
        .lines()
        .filter(|l| {
            if l.trim_start().starts_with("```") {
                fenced = !fenced;
            }
            fenced
        })
        .filter_map(|l| l.split_once("nicely --"))
        .map(|(_, rest)| match rest.split_once(" -- ") {
            Some((flags, cmd)) if !cmd.trim().is_empty() => (flags, cmd),
            _ => panic!("no ` -- CMD` in: nicely --{rest}"),
        })
        .collect();
    assert!(found.len() >= 5, "found only {found:?}");
    found
}

/// A `{word}` left in the text: a placeholder nicely doesn't know.
fn unfilled(s: &str) -> Option<&str> {
    s.match_indices('{').find_map(|(start, _)| {
        let len = s[start..].find('}')?;
        let inner = &s[start + 1..start + len];
        (!inner.is_empty() && inner.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
            .then(|| &s[start..=start + len])
    })
}

#[test]
fn every_nicely_line_in_the_skill_parses_and_fills_its_placeholders() {
    for (flags, cmd) in examples() {
        let args: Vec<String> = format!("--{flags}")
            .split_whitespace()
            .map(str::to_string)
            .collect();
        let out = Command::new(NICELY)
            .args(&args)
            .args(["--", "echo"])
            .args(cmd.split_whitespace())
            // What the parser and the off path read, so the caller's settings can't change the verdict.
            .env_remove("NICELY")
            .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
            .env_remove("NICELY_CLASS")
            .env("NICELY_TEST_MACHINE", "cpus=4,mem_avail=8000")
            .output()
            .unwrap();
        let echoed = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && out.stderr.is_empty(),
            "nicely {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(unfilled(&echoed), None, "nicely {args:?} -- {cmd}");
    }
}

#[test]
fn every_range_in_the_skill_passes_its_width_to_the_command() {
    for (flags, cmd) in examples() {
        let ranged = format!("--{flags}")
            .split_whitespace()
            .skip_while(|f| *f != "--cpus")
            .nth(1)
            .is_some_and(|v| v.contains(".."));
        assert!(
            !ranged || cmd.contains("{cpus}") || cmd.contains("{workers}"),
            "a range whose command can't use it: nicely --{flags} -- {cmd}"
        );
    }
}

const FIND_TASKS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/skills/configuring-tasks/scripts/find-tasks"
);
const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/skill");

/// find-tasks' rows for the fixtures: the directory walked, and the script named.
fn fixture_rows() -> Vec<serde_json::Value> {
    let out = Command::new(FIND_TASKS)
        .args(["--json", ".", "build.sh"])
        .current_dir(FIXTURES)
        .output()
        .unwrap();
    assert!(
        out.status.success() && out.stderr.is_empty(),
        "find-tasks: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

/// The adopt routine's step: put a HEAVY row's suggested line in place of its command. Each one
/// must run through nicely (governing off, through a shell as a task runner would, from a
/// directory where the fixture's `cd web` works) with its knob filled in at the granted width.
#[test]
fn every_suggested_wrap_runs_through_nicely_with_its_knob_filled() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("skill-suggest");
    std::fs::create_dir_all(dir.join("web")).unwrap();
    let heavy: Vec<_> = fixture_rows()
        .into_iter()
        .filter(|r| r["status"] == "HEAVY")
        .collect();
    assert!(heavy.len() >= 10, "{heavy:?}");
    for row in heavy {
        let suggest = row["suggest"].as_str().unwrap();
        // The line as written, with this build's nicely and `echo` in front of its command.
        let at = suggest
            .find("nicely --")
            .unwrap_or_else(|| panic!("no nicely line: {suggest}"));
        let flags_end = at + suggest[at..].find(" -- ").unwrap();
        let flags = &suggest[at + "nicely".len()..flags_end];
        let script = format!(
            "{}\"$0\"{flags} -- echo {}",
            &suggest[..at],
            &suggest[flags_end + " -- ".len()..]
        );
        let out = Command::new("sh")
            .args(["-c", &script, NICELY])
            .current_dir(&dir)
            .env_remove("NICELY")
            .env("XDG_CONFIG_HOME", "/nonexistent") // not the user's config file
            .env_remove("NICELY_CLASS")
            .env("NICELY_TEST_MACHINE", "cpus=4,mem_avail=8000")
            .output()
            .unwrap();
        let echoed = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && out.stderr.is_empty(),
            "{suggest}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(unfilled(&echoed), None, "{suggest}");
        let knob = row["knob"].as_str().unwrap();
        if knob.starts_with("none") {
            assert_eq!(flags.split_whitespace().nth(1), Some("1"), "{suggest}");
        } else {
            for part in knob.split(" -- ") {
                let filled = part.replace("{cpus}", "4");
                assert!(echoed.contains(&filled), "{suggest} echoed {echoed}");
            }
        }
    }
}
