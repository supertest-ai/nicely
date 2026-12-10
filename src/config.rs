//! The per-user config file, `$XDG_CONFIG_HOME/nicely/config.toml` (default
//! `~/.config/nicely/config.toml`, on macOS too), so whether a wrapper governs (asks the server for
//! its grant rather than running CMD at once) doesn't depend on what a shell loaded into its
//! environment:
//!
//! ```toml
//! govern = true                                     # NICELY, when set, wins
//! serve = "--sched group --feedback --idle-exit 0"  # NICELY_SERVE_ARGS, when set, wins
//! supervised = true                                 # NICELY_SUPERVISED, when set, wins
//! alone_grace_s = 600                               # NICELY_ALONE_GRACE_S, when set, wins
//! daemon_cgroups = ["system.slice/docker.service"]  # Linux daemon cgroups summed for telemetry
//! ```
//!
//! `supervised` says this host has a supervisor running `nicely serve --supervised`: no wrapper
//! and no `nicely ensure` ever starts a server or asks one to retire. A wrapper finding no server
//! waits for the supervisor to bring it back, then runs ungoverned.
//!
//! A missing file changes nothing. A malformed one is warned about once and ignored, so it never
//! breaks a build. Unknown keys are ignored, so an older nicely reads a newer file.
use serde::Deserialize;
use std::collections::HashSet;
use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// Which Linux cgroup v2 directories `nicely serve` sums for daemon memory telemetry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum DaemonCgroups {
    /// Default Docker daemon discovery: rootless user `app.slice/docker.service`, then rootless
    /// user `docker.service`, then `system.slice/docker.service` (first readable wins).
    #[default]
    Default,
    /// Explicit list of normalized cgroup paths relative to `/sys/fs/cgroup` whose readings are
    /// summed. An empty list disables daemon telemetry.
    Configured(Vec<PathBuf>),
}

#[derive(Debug, Default, PartialEq, Deserialize)]
pub struct Config {
    pub govern: Option<bool>,
    /// Arguments for the server a wrapper starts, split on whitespace like NICELY_SERVE_ARGS.
    pub serve: Option<String>,
    pub supervised: Option<bool>,
    /// Seconds an oversize task lets other work run before draining the machine to run alone.
    pub alone_grace_s: Option<u64>,
    /// Linux cgroup v2 paths (relative to `/sys/fs/cgroup`) summed as the daemon for telemetry.
    pub daemon_cgroups: Option<Vec<String>>,
}

/// What decided whether the wrapper governs.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Source {
    Env,
    Config,
    Default,
}

/// `$XDG_CONFIG_HOME/nicely/config.toml`; a relative or empty XDG_CONFIG_HOME is ignored (XDG).
fn path_from(xdg: Option<OsString>, home: Option<OsString>) -> PathBuf {
    xdg.map(PathBuf::from)
        .filter(|d| d.is_absolute())
        .unwrap_or_else(|| PathBuf::from(home.unwrap_or_default()).join(".config"))
        .join("nicely/config.toml")
}

pub fn path() -> PathBuf {
    path_from(
        std::env::var_os("XDG_CONFIG_HOME"),
        std::env::var_os("HOME"),
    )
}

fn parse(text: &str) -> Result<Config, String> {
    toml::from_str(text).map_err(|e| {
        let at = e.span().map_or(String::new(), |s| {
            format!(
                " (line {})",
                text.as_bytes()[..s.start.min(text.len())]
                    .iter()
                    .filter(|&&b| b == b'\n')
                    .count()
                    + 1
            )
        });
        format!("{}{at}", e.message().trim())
    })
}

fn read(p: &Path) -> Result<Config, String> {
    match std::fs::read_to_string(p) {
        Ok(text) => parse(&text),
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Ok(Config::default())
        }
        Err(e) => Err(e.to_string()),
    }
}

/// The file, read once per process; a malformed one is warned about (once) and counts as absent.
pub fn load() -> &'static Config {
    static CONFIG: OnceLock<Config> = OnceLock::new();
    CONFIG.get_or_init(|| {
        let p = path();
        read(&p).unwrap_or_else(|e| {
            eprintln!("nicely: ignoring {}: {e}", p.display());
            Config::default()
        })
    })
}

pub fn serve_args() -> String {
    match std::env::var_os("NICELY_SERVE_ARGS") {
        Some(args) => args.into_string().unwrap_or_default(),
        None => load().serve.clone().unwrap_or_default(),
    }
}

/// A switch: the environment when set, else the file, else off. `env` is whether its variable is
/// `1`, `None` when unset; the file is read only if it decides.
fn setting(env: Option<bool>, file: impl FnOnce() -> Option<bool>) -> (bool, Source) {
    match env {
        Some(on) => (on, Source::Env),
        None => file().map_or((false, Source::Default), |on| (on, Source::Config)),
    }
}

pub fn current() -> (bool, Source) {
    setting(std::env::var_os("NICELY").map(|v| v == "1"), || {
        load().govern
    })
}

/// Whether a supervisor owns the server: NICELY_SUPERVISED when set (only `1` is on), else the
/// file's `supervised`, else off.
pub fn supervised() -> bool {
    setting(
        std::env::var_os("NICELY_SUPERVISED").map(|v| v == "1"),
        || load().supervised,
    )
    .0
}

fn alone_grace_s_from(env: Option<OsString>, file: Option<u64>) -> Result<u64, String> {
    if let Some(raw) = env {
        let s = raw.to_string_lossy();
        return s.trim().parse::<u64>().map_err(|_| {
            format!("NICELY_ALONE_GRACE_S={s:?}: expected a non-negative integer (seconds)")
        });
    }
    Ok(file.unwrap_or(crate::engine::types::DEFAULT_ALONE_GRACE_S))
}

/// Seconds an oversize job lets other work run before draining the machine to run alone:
/// `NICELY_ALONE_GRACE_S` when set, else `alone_grace_s` in `config.toml`, else `600`.
pub fn alone_grace_s() -> Result<u64, String> {
    alone_grace_s_from(
        std::env::var_os("NICELY_ALONE_GRACE_S"),
        load().alone_grace_s,
    )
}

/// Validates and normalizes a single `daemon_cgroups` entry into a path relative to
/// `/sys/fs/cgroup`. Accepts `system.slice/docker.service`, `/system.slice/docker.service`, and
/// `/sys/fs/cgroup/system.slice/docker.service`.
fn validate_daemon_cgroup_entry(raw: &str) -> Result<PathBuf, &'static str> {
    if raw.is_empty() || raw.trim().is_empty() {
        return Err("must not be empty");
    }
    if raw != raw.trim() {
        return Err("must not have leading or trailing whitespace");
    }
    if raw.chars().any(|c| c.is_control() || c == '\\') {
        return Err("contains invalid characters");
    }
    if raw.contains("//") {
        return Err("must not contain empty path segments ('//')");
    }
    let rel = if raw == "/sys/fs/cgroup" || raw == "/sys/fs/cgroup/" {
        return Err("must name a cgroup below the root cgroup");
    } else if let Some(rest) = raw.strip_prefix("/sys/fs/cgroup/") {
        rest
    } else {
        raw.strip_prefix('/').unwrap_or(raw)
    };
    let rel = rel.strip_suffix('/').unwrap_or(rel);
    if rel.is_empty() {
        return Err("must name a cgroup below the root cgroup");
    }
    let mut last = "";
    for seg in rel.split('/') {
        if seg.is_empty() {
            return Err("must not contain empty path segments");
        }
        if seg == "." || seg == ".." {
            return Err("must not contain '.' or '..' path segments");
        }
        last = seg;
    }
    if matches!(last, "memory.current" | "memory.stat") {
        return Err("must name a cgroup directory, not memory.current or memory.stat");
    }
    Ok(PathBuf::from(rel))
}

/// Validates a `daemon_cgroups` list from `config.toml`, returning the resolved cgroup list and
/// one warning message per invalid or duplicate entry. An omitted key keeps [`DaemonCgroups::Default`],
/// an explicitly empty list disables daemon sampling, and a non-empty list whose entries are all
/// invalid falls back to [`DaemonCgroups::Default`].
pub(crate) fn validate_daemon_cgroups(raw: Option<&[String]>) -> (DaemonCgroups, Vec<String>) {
    let Some(entries) = raw else {
        return (DaemonCgroups::Default, Vec::new());
    };
    if entries.is_empty() {
        return (DaemonCgroups::Configured(Vec::new()), Vec::new());
    }
    let mut seen = HashSet::new();
    let mut valid = Vec::new();
    let mut warnings = Vec::new();
    for entry in entries {
        match validate_daemon_cgroup_entry(entry) {
            Ok(norm) => {
                if seen.insert(norm.clone()) {
                    valid.push(norm);
                } else {
                    warnings.push(format!("ignoring duplicate daemon_cgroups entry {entry:?}"));
                }
            }
            Err(reason) => {
                warnings.push(format!(
                    "ignoring invalid daemon_cgroups entry {entry:?}: {reason}"
                ));
            }
        }
    }
    if valid.is_empty() {
        warnings
            .push("no valid entries in daemon_cgroups; using default Docker daemon cgroup".into());
        return (DaemonCgroups::Default, warnings);
    }
    (DaemonCgroups::Configured(valid), warnings)
}

/// Validated `daemon_cgroups` from `config.toml`, loaded once per process; invalid or duplicate
/// entries are reported once to stderr and ignored.
pub fn daemon_cgroups() -> DaemonCgroups {
    static CGROUPS: OnceLock<DaemonCgroups> = OnceLock::new();
    CGROUPS
        .get_or_init(|| {
            let p = path();
            let (cgroups, warnings) = validate_daemon_cgroups(load().daemon_cgroups.as_deref());
            for w in warnings {
                eprintln!("nicely: {}: {w}", p.display());
            }
            cgroups
        })
        .clone()
}

/// For `nicely status`: `{"on", "from"}` for `--json`, and a line of text.
pub fn report() -> (serde_json::Value, String) {
    let (on, from) = current();
    let (from, why) = match from {
        Source::Env => {
            let v = std::env::var_os("NICELY").unwrap_or_default();
            ("env", format!("NICELY={}", v.to_string_lossy()))
        }
        Source::Config => ("config", format!("govern in {}", path().display())),
        Source::Default => ("default", "default".into()),
    };
    let line = format!("governing: {} ({why})", if on { "on" } else { "off" });
    (serde_json::json!({"on": on, "from": from}), line)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_file_is_under_xdg_config_home_else_home_dot_config() {
        let home = Some("/home/u".into());
        assert_eq!(
            path_from(Some("/cfg".into()), home.clone()),
            PathBuf::from("/cfg/nicely/config.toml")
        );
        for xdg in [None, Some("".into()), Some("rel".into())] {
            assert_eq!(
                path_from(xdg.clone(), home.clone()),
                PathBuf::from("/home/u/.config/nicely/config.toml"),
                "{xdg:?}"
            );
        }
    }

    #[test]
    fn it_parses_govern_serve_and_supervised_and_ignores_unknown_keys() {
        assert_eq!(parse(""), Ok(Config::default()));
        assert_eq!(
            parse(
                "govern = true\nserve = \"--sched group --idle-exit 0\"\nsupervised = true\nalone_grace_s = 120\ndaemon_cgroups = [\"system.slice/docker.service\", \"/system.slice/containerd.service\"]\nlater = 3\n[table]\nk = 1\n"
            ),
            Ok(Config {
                govern: Some(true),
                serve: Some("--sched group --idle-exit 0".into()),
                supervised: Some(true),
                alone_grace_s: Some(120),
                daemon_cgroups: Some(vec![
                    "system.slice/docker.service".into(),
                    "/system.slice/containerd.service".into(),
                ]),
            })
        );
        assert_eq!(
            parse("govern = false"),
            Ok(Config {
                govern: Some(false),
                ..Config::default()
            })
        );
    }

    #[test]
    fn a_malformed_file_is_an_error_naming_the_line() {
        let e = parse("serve = \"--pool 2\"\ngovern = tru\n").unwrap_err();
        assert!(e.contains("line 2"), "{e}");
        assert!(!e.contains('\n'), "one line: {e}");
        // The right syntax with the wrong type is malformed too.
        assert!(parse("govern = \"yes\"").is_err());
        assert!(parse("serve = [\"--pool\", \"2\"]").is_err());
        assert!(parse("supervised = 1").is_err());
        assert!(parse("alone_grace_s = -1").is_err());
        assert!(parse("alone_grace_s = \"soon\"").is_err());
        assert!(parse("daemon_cgroups = \"system.slice/docker.service\"").is_err());
        assert!(parse("daemon_cgroups = [123]").is_err());
    }

    #[test]
    fn a_missing_file_is_empty_and_an_unreadable_one_is_an_error() {
        let d = std::env::temp_dir().join(format!("nicely-cfg-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        assert_eq!(read(&d.join("config.toml")), Ok(Config::default()));
        std::fs::create_dir_all(d.join("dir.toml")).unwrap();
        assert!(read(&d.join("dir.toml")).is_err());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn nicely_when_set_wins_then_the_file_then_off() {
        let unread = || -> Option<bool> { panic!("the file decided while NICELY was set") };
        assert_eq!(setting(Some(true), unread), (true, Source::Env));
        assert_eq!(setting(Some(false), unread), (false, Source::Env));
        assert_eq!(setting(None, || Some(true)), (true, Source::Config));
        assert_eq!(setting(None, || Some(false)), (false, Source::Config));
        assert_eq!(setting(None, || None), (false, Source::Default));
    }

    #[test]
    fn alone_grace_prefers_env_then_config_then_default() {
        assert_eq!(alone_grace_s_from(Some("0".into()), Some(120)), Ok(0));
        assert_eq!(alone_grace_s_from(Some("45".into()), None), Ok(45));
        assert_eq!(alone_grace_s_from(None, Some(120)), Ok(120));
        assert_eq!(alone_grace_s_from(None, None), Ok(600));
        assert!(alone_grace_s_from(Some("-5".into()), None).is_err());
        assert!(alone_grace_s_from(Some("abc".into()), None).is_err());
    }

    #[test]
    fn daemon_cgroups_validation_normalizes_valid_paths_and_reports_bad_entries() {
        // Omitted -> default; explicitly empty -> configured empty (disables sampling).
        assert_eq!(
            validate_daemon_cgroups(None),
            (DaemonCgroups::Default, Vec::new())
        );
        assert_eq!(
            validate_daemon_cgroups(Some(&[])),
            (DaemonCgroups::Configured(Vec::new()), Vec::new())
        );

        // Relative, leading `/`, trailing `/`, and `/sys/fs/cgroup/` forms normalize cleanly.
        let entries = vec![
            "system.slice/docker.service".to_string(),
            "/system.slice/containerd.service".to_string(),
            "/sys/fs/cgroup/system.slice/buildkitd.service/".to_string(),
        ];
        let (cg, warnings) = validate_daemon_cgroups(Some(&entries));
        assert_eq!(warnings, Vec::<String>::new());
        assert_eq!(
            cg,
            DaemonCgroups::Configured(vec![
                PathBuf::from("system.slice/docker.service"),
                PathBuf::from("system.slice/containerd.service"),
                PathBuf::from("system.slice/buildkitd.service"),
            ])
        );

        // Bad entries and duplicates produce warnings while keeping valid unique entries.
        let mixed = vec![
            "".to_string(),
            "   ".to_string(),
            " system.slice/docker.service".to_string(),
            "/".to_string(),
            "/sys/fs/cgroup".to_string(),
            "/sys/fs/cgroup/".to_string(),
            "../etc/passwd".to_string(),
            "system.slice/./docker.service".to_string(),
            "system.slice//docker.service".to_string(),
            "system.slice/docker.service\n".to_string(),
            "system.slice\\docker.service".to_string(),
            "system.slice/docker.service/memory.current".to_string(),
            "system.slice/docker.service/memory.stat".to_string(),
            "system.slice/docker.service".to_string(),
            "/system.slice/docker.service".to_string(),
        ];
        let (cg, warnings) = validate_daemon_cgroups(Some(&mixed));
        assert_eq!(
            cg,
            DaemonCgroups::Configured(vec![PathBuf::from("system.slice/docker.service")])
        );
        assert_eq!(warnings.len(), 14, "{warnings:?}");
        assert!(
            warnings.last().unwrap().contains("duplicate"),
            "{warnings:?}"
        );

        // A non-empty list with zero valid entries falls back to Default and warns.
        let all_bad = vec!["../escape".to_string(), "/".to_string()];
        let (cg, warnings) = validate_daemon_cgroups(Some(&all_bad));
        assert_eq!(cg, DaemonCgroups::Default);
        assert_eq!(warnings.len(), 3, "{warnings:?}");
    }
}
