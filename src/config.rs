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
//! ```
//!
//! `supervised` says this host has a supervisor running `nicely serve --supervised`: no wrapper
//! and no `nicely ensure` ever starts a server or asks one to retire. A wrapper finding no server
//! waits for the supervisor to bring it back, then runs ungoverned.
//!
//! A missing file changes nothing. A malformed one is warned about once and ignored, so it never
//! breaks a build. Unknown keys are ignored, so an older nicely reads a newer file.
use serde::Deserialize;
use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

#[derive(Debug, Default, PartialEq, Deserialize)]
pub struct Config {
    pub govern: Option<bool>,
    /// Arguments for the server a wrapper starts, split on whitespace like NICELY_SERVE_ARGS.
    pub serve: Option<String>,
    pub supervised: Option<bool>,
    /// Seconds an oversize task lets other work run before draining the machine to run alone.
    pub alone_grace_s: Option<u64>,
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
                "govern = true\nserve = \"--sched group --idle-exit 0\"\nsupervised = true\nalone_grace_s = 120\nlater = 3\n[table]\nk = 1\n"
            ),
            Ok(Config {
                govern: Some(true),
                serve: Some("--sched group --idle-exit 0".into()),
                supervised: Some(true),
                alone_grace_s: Some(120),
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
}
