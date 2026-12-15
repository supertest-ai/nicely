//! The per-user config file, `$XDG_CONFIG_HOME/nicely/config.toml` (default
//! `~/.config/nicely/config.toml`, on macOS too), so whether a wrapper governs (asks the server for
//! its grant rather than running CMD at once) doesn't depend on what a shell loaded into its
//! environment:
//!
//! ```toml
//! govern = true                                     # NICELY, when set, wins
//! serve = "--idle-exit 0"                           # wins over NICELY_SERVE_ARGS (env is fallback only)
//! supervised = true                                 # NICELY_SUPERVISED, when set, wins
//! alone_grace_s = 600                               # NICELY_ALONE_GRACE_S, when set, wins
//! require_scope = true                              # server: NICELY_REQUIRE_SCOPE, when set, wins
//! daemon_cgroups = ["system.slice/docker.service"]  # Linux daemon cgroups summed for telemetry
//! ```
//!
//! `supervised` says this host has a supervisor running `nicely serve --supervised`: no wrapper
//! and no `nicely ensure` ever starts a server or asks one to retire. A wrapper finding no server
//! waits for the supervisor to bring it back, then runs ungoverned.
//!
//! A missing file changes nothing. For a wrapper or an unsupervised server, a malformed one is
//! warned about once and ignored, so it never breaks a build; a `--supervised` server stops on one
//! instead (see [`check_strict_at`]). Unknown keys are ignored, so an older nicely reads a newer
//! file.
//!
//! The system config, `/etc/nicely/config.toml`, puts a host in system mode (ADR 0002 §1): its
//! `socket` names the host-wide server, and nothing a user sets can change that. Every wrapper is
//! then supervised, and `NICELY_SOCK` and `NICELY_SUPERVISED` are ignored with a warning.
//!
//! ```toml
//! socket = "/run/nicely/nicely.sock"
//! supervised = true
//! ```
use crate::engine::types::ServeArgsSource;
use serde::Deserialize;
use std::collections::HashSet;
use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// A validated single-character class (`[abc]`, `[a-z0-9]`, `[!a-z]`, `[^a-z]`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub(crate) struct CharClass {
    negated: bool,
    ranges: Vec<(char, char)>,
}

#[cfg(any(target_os = "linux", test))]
impl CharClass {
    fn matches(&self, ch: char) -> bool {
        let hit = self.ranges.iter().any(|&(lo, hi)| ch >= lo && ch <= hi);
        if self.negated { !hit } else { hit }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub(crate) enum GlobToken {
    Literal(char),
    AnyChar,
    AnySeq,
    Class(CharClass),
    /// Internal zero-or-more repetition of a character class (emitted after `Class` for `+([...])`).
    StarClass(CharClass),
}

/// A validated single-segment glob pattern (never crosses `/`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub(crate) enum SegmentGlob {
    Positive(Vec<GlobToken>),
    Negated(Vec<Vec<GlobToken>>),
}

#[cfg(any(target_os = "linux", test))]
impl SegmentGlob {
    pub(crate) fn matches(&self, text: &str) -> bool {
        match self {
            Self::Positive(tokens) => tokens_match(tokens, text),
            Self::Negated(alts) => {
                !text.is_empty() && !alts.iter().any(|toks| tokens_match(toks, text))
            }
        }
    }
}

#[cfg(any(target_os = "linux", test))]
fn close_eps(tokens: &[GlobToken], state: &mut [bool]) {
    for j in 0..tokens.len() {
        if state[j] && matches!(tokens[j], GlobToken::AnySeq | GlobToken::StarClass(_)) {
            state[j + 1] = true;
        }
    }
}

#[cfg(any(target_os = "linux", test))]
fn tokens_match(tokens: &[GlobToken], text: &str) -> bool {
    let m = tokens.len();
    let mut cur = vec![false; m + 1];
    let mut next = vec![false; m + 1];
    cur[0] = true;
    close_eps(tokens, &mut cur);

    for ch in text.chars() {
        next.fill(false);
        for j in 0..m {
            if !cur[j] {
                continue;
            }
            match &tokens[j] {
                GlobToken::Literal(c) if *c == ch => next[j + 1] = true,
                GlobToken::AnyChar => next[j + 1] = true,
                GlobToken::AnySeq => next[j] = true,
                GlobToken::Class(cls) if cls.matches(ch) => next[j + 1] = true,
                GlobToken::StarClass(cls) if cls.matches(ch) => next[j] = true,
                _ => {}
            }
        }
        close_eps(tokens, &mut next);
        std::mem::swap(&mut cur, &mut next);
        if !cur.iter().any(|&b| b) {
            return false;
        }
    }
    cur[m]
}

fn parse_char_class(chars: &[char], i: &mut usize) -> Result<CharClass, &'static str> {
    // Caller guarantees chars[*i] == '['.
    *i += 1;
    let negated = if *i < chars.len() && matches!(chars[*i], '!' | '^') {
        *i += 1;
        true
    } else {
        false
    };
    let mut ranges = Vec::new();
    while *i < chars.len() && chars[*i] != ']' {
        let start = chars[*i];
        *i += 1;
        if *i + 1 < chars.len() && chars[*i] == '-' && chars[*i + 1] != ']' {
            let end = chars[*i + 1];
            *i += 2;
            if start > end {
                return Err("character class range is reversed");
            }
            ranges.push((start, end));
        } else {
            ranges.push((start, start));
        }
    }
    if *i >= chars.len() || chars[*i] != ']' {
        return Err("unclosed '[' character class");
    }
    *i += 1;
    if ranges.is_empty() {
        return Err("character class must not be empty");
    }
    Ok(CharClass { negated, ranges })
}

fn parse_glob_tokens(seg: &str) -> Result<Vec<GlobToken>, &'static str> {
    if seg.contains("**") {
        return Err("must not contain '**' recursive wildcards");
    }
    let chars: Vec<char> = seg.chars().collect();
    let mut tokens = Vec::with_capacity(chars.len());
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '*' => {
                tokens.push(GlobToken::AnySeq);
                i += 1;
            }
            '?' => {
                tokens.push(GlobToken::AnyChar);
                i += 1;
            }
            '[' => {
                let cls = parse_char_class(&chars, &mut i)?;
                tokens.push(GlobToken::Class(cls));
            }
            ']' => return Err("unmatched ']' in glob pattern"),
            '+' if chars.get(i + 1) == Some(&'(') => {
                i += 2;
                if chars.get(i) != Some(&'[') {
                    return Err("'+(' extglob must wrap a '[...]' character class");
                }
                let cls = parse_char_class(&chars, &mut i)?;
                if chars.get(i) != Some(&')') {
                    return Err("unclosed '+(' extglob");
                }
                i += 1;
                tokens.push(GlobToken::Class(cls.clone()));
                tokens.push(GlobToken::StarClass(cls));
            }
            '!' if chars.get(i + 1) == Some(&'(') => {
                return Err("'!(' negation must span a whole path segment and cannot be nested");
            }
            '(' | ')' => return Err("unmatched '(' or ')' in glob pattern"),
            c => {
                tokens.push(GlobToken::Literal(c));
                i += 1;
            }
        }
    }
    Ok(tokens)
}

/// One segment of a validated `daemon_cgroups` glob pattern.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub(crate) enum CgroupSegment {
    Literal(String),
    Glob(SegmentGlob),
}

fn segment_has_glob_syntax(seg: &str) -> bool {
    seg.contains(['*', '?', '[', ']', '(', ')'])
}

fn parse_cgroup_segment(seg: &str) -> Result<CgroupSegment, &'static str> {
    if seg.starts_with("!(") {
        if !seg.ends_with(')') {
            return Err("unclosed '!(' negation pattern");
        }
        let inner = &seg[2..seg.len() - 1];
        if inner.is_empty() {
            return Err("empty '!()' negation pattern");
        }
        let mut alts = Vec::new();
        for alt in inner.split('|') {
            if alt.is_empty() {
                return Err("empty alternative in '!(...)' negation pattern");
            }
            alts.push(parse_glob_tokens(alt)?);
        }
        return Ok(CgroupSegment::Glob(SegmentGlob::Negated(alts)));
    }
    if seg.starts_with('!') {
        return Err("leading '!' must use '!(...)' negation syntax");
    }
    if !segment_has_glob_syntax(seg) {
        return Ok(CgroupSegment::Literal(seg.to_string()));
    }
    Ok(CgroupSegment::Glob(SegmentGlob::Positive(
        parse_glob_tokens(seg)?,
    )))
}

/// A validated `daemon_cgroups` entry normalized relative to `/sys/fs/cgroup`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub(crate) enum DaemonCgroupEntry {
    /// Exact cgroup directory relative to `/sys/fs/cgroup` (no wildcards).
    Exact(PathBuf),
    /// Relative pattern containing at least one single-segment wildcard (`*`, `?`, `[...]`,
    /// `+([...])`, or whole-segment `!(pat1|pat2|...)`).
    Glob {
        raw: String,
        segments: Vec<CgroupSegment>,
    },
}

impl DaemonCgroupEntry {
    /// Convenience constructor for an exact cgroup entry (tests and callers with validated paths).
    #[cfg(test)]
    pub(crate) fn exact(path: impl Into<PathBuf>) -> Self {
        Self::Exact(path.into())
    }

    /// Normalized relative string used for duplicate detection.
    pub(crate) fn normalized_key(&self) -> String {
        match self {
            Self::Exact(p) => p.to_string_lossy().into_owned(),
            Self::Glob { raw, .. } => raw.clone(),
        }
    }
}

/// Which Linux cgroup v2 directories `nicely serve` sums for daemon memory telemetry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) enum DaemonCgroups {
    /// Default Docker daemon discovery: rootless user `app.slice/docker.service`, then rootless
    /// user `docker.service`, then `system.slice/docker.service` (first readable wins).
    #[default]
    Default,
    /// Explicit list of normalized cgroup paths or single-segment globs relative to
    /// `/sys/fs/cgroup` whose top-most matching readings are summed. An empty list disables daemon
    /// telemetry.
    Configured(Vec<DaemonCgroupEntry>),
}

#[derive(Debug, Default, PartialEq, Deserialize)]
pub struct Config {
    pub govern: Option<bool>,
    /// Arguments for the server a wrapper starts, split on whitespace like NICELY_SERVE_ARGS.
    pub serve: Option<String>,
    pub supervised: Option<bool>,
    /// Seconds an oversize task lets other work run before draining the machine to run alone.
    pub alone_grace_s: Option<u64>,
    /// The server refuses a task that has no systemd scope instead of running it unscoped.
    pub require_scope: Option<bool>,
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

#[cfg(test)]
fn parse(text: &str) -> Result<Config, String> {
    parse_toml(text)
}

fn parse_toml<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, String> {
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
    read_toml(p)
}

fn read_toml<T: serde::de::DeserializeOwned + Default>(p: &Path) -> Result<T, String> {
    match std::fs::read_to_string(p) {
        Ok(text) => parse_toml(&text),
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Ok(T::default())
        }
        Err(e) => Err(e.to_string()),
    }
}

/// `/etc/nicely/config.toml`; debug builds read `NICELY_TEST_SYSTEM_CONFIG` instead, so tests
/// can put a host in system mode and a user can't take one out of it.
pub fn system_path() -> PathBuf {
    #[cfg(debug_assertions)]
    if let Some(p) = std::env::var_os("NICELY_TEST_SYSTEM_CONFIG") {
        return p.into();
    }
    PathBuf::from("/etc/nicely/config.toml")
}

#[derive(Debug, Default, Deserialize)]
struct SystemFile {
    socket: Option<PathBuf>,
    /// Accepted for clarity: system mode is always supervised.
    #[allow(dead_code)]
    supervised: Option<bool>,
    /// Read on its own so a wrong type costs the host only this setting, not system mode.
    require_scope: Option<toml::Value>,
}

/// A config file's `require_scope`, which must be a boolean if it is there.
fn require_scope_value(v: Option<&toml::Value>) -> Result<Option<bool>, String> {
    match v {
        None => Ok(None),
        Some(toml::Value::Boolean(b)) => Ok(Some(*b)),
        Some(v) => Err(format!(
            "`require_scope` must be true or false, not {}",
            v.type_str()
        )),
    }
}

/// System mode: the system config names the host-wide server's socket.
#[derive(Debug, Clone, PartialEq)]
pub struct System {
    pub socket: PathBuf,
    /// The system config file, named in warnings.
    pub file: PathBuf,
    /// The host-wide server's `require_scope`, over the user config's.
    pub require_scope: Option<bool>,
    /// Why the file's `require_scope` was ignored, if it was: warned about once.
    pub require_scope_error: Option<String>,
}

/// The system config at `p`: `None` when there is no file, an error when it has no absolute
/// `socket` or can't be read.
fn system_at(p: &Path) -> Result<Option<System>, String> {
    let text = match std::fs::read_to_string(p) {
        Ok(text) => text,
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(None);
        }
        Err(e) => return Err(e.to_string()),
    };
    let f: SystemFile = parse_toml(&text)?;
    let (require_scope, require_scope_error) = match require_scope_value(f.require_scope.as_ref()) {
        Ok(v) => (v, None),
        Err(e) => (None, Some(e)),
    };
    match f.socket {
        Some(socket) if socket.is_absolute() => Ok(Some(System {
            socket,
            file: p.to_path_buf(),
            require_scope,
            require_scope_error,
        })),
        Some(_) => Err("`socket` must be an absolute path".into()),
        None => Err("no `socket`".into()),
    }
}

/// The environment variables system mode ignores, those of them set, and the warning naming them.
fn ignored_env_warning(sys: &System, set: impl Fn(&str) -> bool) -> Option<String> {
    let names: Vec<&str> = ["NICELY_SOCK", "NICELY_SUPERVISED"]
        .into_iter()
        .filter(|n| set(n))
        .collect();
    (!names.is_empty()).then(|| {
        format!(
            "nicely: {} ignored: {} sets the host-wide server's socket ({})",
            names.join(" and "),
            sys.file.display(),
            sys.socket.display()
        )
    })
}

/// System mode, read once per process. A broken system config is warned about (once) and counts
/// as absent, as the user's does. The ignored environment is warned about once, except by a
/// wrapper a hand-off started, whose caller already said so.
pub fn system() -> Option<&'static System> {
    static SYSTEM: OnceLock<Option<System>> = OnceLock::new();
    SYSTEM
        .get_or_init(|| {
            let p = system_path();
            let sys = system_at(&p).unwrap_or_else(|e| {
                eprintln!("nicely: ignoring {}: {e}", p.display());
                None
            })?;
            if let Some(e) = &sys.require_scope_error {
                eprintln!("nicely: ignoring require_scope in {}: {e}", p.display());
            }
            if std::env::var_os("NICELY_HANDOFF").is_none()
                && let Some(w) = ignored_env_warning(&sys, |n| std::env::var_os(n).is_some())
            {
                eprintln!("{w}");
            }
            Some(sys)
        })
        .as_ref()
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

/// Internal environment variable set by wrapper autostart and `nicely ensure` on the spawned
/// `nicely serve` process so the server records where its arguments came from.
pub const SERVE_ARGS_SOURCE_ENV: &str = "NICELY_SERVE_ARGS_SOURCE";

/// Resolved arguments for an auto-started `nicely serve` process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedServeArgs {
    /// Whitespace-separated arguments to pass to `nicely serve`.
    pub args: String,
    /// Which source supplied the arguments (`Config`, `EnvFallback`, or `BuiltIn`).
    pub source: ServeArgsSource,
    /// One-line warning to print once per server start when both `config.toml` `serve =` and
    /// `NICELY_SERVE_ARGS` are set and differ after whitespace splitting.
    pub ignored_env_warning: Option<String>,
}

fn resolve_serve_args(
    file: Option<&str>,
    env: Option<&str>,
    config_path: &Path,
) -> ResolvedServeArgs {
    if let Some(cfg_args) = file {
        let ignored_env_warning = env
            .filter(|env_args| !cfg_args.split_whitespace().eq(env_args.split_whitespace()))
            .map(|_| {
                format!(
                    "nicely: NICELY_SERVE_ARGS ignored; config.toml serve = wins ({})",
                    config_path.display()
                )
            });
        return ResolvedServeArgs {
            args: cfg_args.to_string(),
            source: ServeArgsSource::Config,
            ignored_env_warning,
        };
    }
    if let Some(env_args) = env {
        return ResolvedServeArgs {
            args: env_args.to_string(),
            source: ServeArgsSource::EnvFallback,
            ignored_env_warning: None,
        };
    }
    ResolvedServeArgs {
        args: String::new(),
        source: ServeArgsSource::BuiltIn,
        ignored_env_warning: None,
    }
}

/// Resolves auto-start server arguments: `config.toml` `serve =` wins when present,
/// `NICELY_SERVE_ARGS` is a fallback when `serve =` is absent, else built-in defaults.
pub fn serve_args() -> ResolvedServeArgs {
    let file = load().serve.as_deref();
    let env = std::env::var_os("NICELY_SERVE_ARGS").map(|v| v.to_string_lossy().into_owned());
    let p = path();
    resolve_serve_args(file, env.as_deref(), &p)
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

/// Whether a supervisor owns the server: always in system mode; else NICELY_SUPERVISED when set
/// (only `1` is on), else the file's `supervised`, else off.
pub fn supervised() -> bool {
    system().is_some()
        || setting(
            std::env::var_os("NICELY_SUPERVISED").map(|v| v == "1"),
            || load().supervised,
        )
        .0
}

/// Whether the server holds every task to a systemd scope, refusing a task that won't run in
/// one: NICELY_REQUIRE_SCOPE when set, else the system config's `require_scope`, else the user
/// config's, else off. It is the server's setting, not the wrapper's, since every wrapper hands
/// off to the server's binary. A safety setting fails closed: a value that isn't clearly on or
/// off is an error, never "off".
pub fn require_scope() -> Result<bool, String> {
    require_scope_from(
        std::env::var_os("NICELY_REQUIRE_SCOPE"),
        system()
            .and_then(|s| s.require_scope)
            .or(load().require_scope),
    )
}

fn require_scope_from(env: Option<OsString>, file: Option<bool>) -> Result<bool, String> {
    let Some(raw) = env else {
        return Ok(file.unwrap_or(false));
    };
    match raw.to_string_lossy().trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Ok(true),
        "0" | "false" | "no" => Ok(false),
        _ => Err(format!(
            "NICELY_REQUIRE_SCOPE={raw:?}: expected 1, true or yes (on), or 0, false or no (off)"
        )),
    }
}

/// The config files, for a supervised server: one it can't read or parse is an error naming it,
/// not a warning and defaults, since their settings may be safety settings like `require_scope`.
pub fn check_strict() -> Result<(), String> {
    check_strict_at(&path(), &system_path())
}

/// The user config must read and parse whole. The system config is narrower: a supervised
/// server insists only that it reads, parses, and has a boolean `require_scope` if any. Its
/// `socket` and `supervised` keep the warn-and-run handling every other command gives them.
fn check_strict_at(user: &Path, system: &Path) -> Result<(), String> {
    read(user)
        .map(drop)
        .map_err(|e| format!("{}: {e}", user.display()))?;
    read_toml::<toml::Table>(system)
        .and_then(|t| require_scope_value(t.get("require_scope")).map(drop))
        .map_err(|e| format!("{}: {e}", system.display()))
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

/// Validates and normalizes a single `daemon_cgroups` entry into an exact path or compiled
/// single-segment glob relative to `/sys/fs/cgroup`. Accepts `system.slice/docker.service`,
/// `/system.slice/docker.service`, `/sys/fs/cgroup/system.slice/docker.service`, and single-segment
/// globs (`*`, `?`, `[...]`, `+([...])`, or whole-segment `!(pat1|pat2|...)`).
pub(crate) fn validate_daemon_cgroup_entry(raw: &str) -> Result<DaemonCgroupEntry, &'static str> {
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
    let mut segments = Vec::new();
    let mut has_glob = false;
    for seg in rel.split('/') {
        if seg.is_empty() {
            return Err("must not contain empty path segments");
        }
        if seg == "." || seg == ".." {
            return Err("must not contain '.' or '..' path segments");
        }
        let parsed = parse_cgroup_segment(seg)?;
        if matches!(parsed, CgroupSegment::Glob(_)) {
            has_glob = true;
        }
        segments.push(parsed);
        last = seg;
    }
    if matches!(last, "memory.current" | "memory.stat") {
        return Err("must name a cgroup directory, not memory.current or memory.stat");
    }
    if has_glob {
        Ok(DaemonCgroupEntry::Glob {
            raw: rel.to_string(),
            segments,
        })
    } else {
        Ok(DaemonCgroupEntry::Exact(PathBuf::from(rel)))
    }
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
                if seen.insert(norm.normalized_key()) {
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
pub(crate) fn daemon_cgroups() -> DaemonCgroups {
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
                "govern = true\nserve = \"--sched group --idle-exit 0\"\nsupervised = true\nalone_grace_s = 120\nrequire_scope = true\ndaemon_cgroups = [\"system.slice/docker.service\", \"/system.slice/containerd.service\"]\nlater = 3\n[table]\nk = 1\n"
            ),
            Ok(Config {
                govern: Some(true),
                serve: Some("--sched group --idle-exit 0".into()),
                supervised: Some(true),
                alone_grace_s: Some(120),
                require_scope: Some(true),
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
    fn the_system_config_needs_an_absolute_socket_and_its_absence_is_per_user_mode() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("config.toml");
        assert_eq!(system_at(&p), Ok(None));
        std::fs::write(&p, "socket = \"/run/n/s\"\nsupervised = true\nlater = 1\n").unwrap();
        assert_eq!(
            system_at(&p),
            Ok(Some(System {
                socket: "/run/n/s".into(),
                file: p.clone(),
                require_scope: None,
                require_scope_error: None,
            }))
        );
        std::fs::write(&p, "socket = \"/run/n/s\"\nrequire_scope = true\n").unwrap();
        assert_eq!(
            system_at(&p).map(|s| s.and_then(|s| s.require_scope)),
            Ok(Some(true))
        );
        for bad in [
            "supervised = true\n",
            "socket = \"run/s\"\n",
            "socket = 1\n",
        ] {
            std::fs::write(&p, bad).unwrap();
            assert!(system_at(&p).is_err(), "{bad}");
        }
        // A wrong-typed require_scope doesn't cost the host its system mode: the socket stands,
        // and the error is kept to be warned about.
        std::fs::write(&p, "socket = \"/run/n/s\"\nrequire_scope = \"yes\"\n").unwrap();
        let sys = system_at(&p).unwrap().unwrap();
        assert_eq!(sys.socket, PathBuf::from("/run/n/s"));
        assert_eq!(sys.require_scope, None);
        assert!(
            sys.require_scope_error
                .as_deref()
                .is_some_and(|e| e.contains("require_scope")),
            "{sys:?}"
        );
    }

    #[test]
    fn system_mode_warns_once_naming_each_ignored_variable_and_the_file() {
        let sys = System {
            socket: "/run/n/s".into(),
            file: "/etc/n.toml".into(),
            require_scope: None,
            require_scope_error: None,
        };
        assert_eq!(ignored_env_warning(&sys, |_| false), None);
        let both = ignored_env_warning(&sys, |_| true).unwrap();
        assert!(!both.contains('\n'), "{both}");
        for part in [
            "NICELY_SOCK",
            "NICELY_SUPERVISED",
            "/etc/n.toml",
            "/run/n/s",
        ] {
            assert!(both.contains(part), "{both}");
        }
        let one = ignored_env_warning(&sys, |n| n == "NICELY_SUPERVISED").unwrap();
        assert!(!one.contains("NICELY_SOCK"), "{one}");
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
    fn require_scope_takes_clear_env_values_over_the_file_and_rejects_the_rest() {
        let env = |v: &str| Some(OsString::from(v));
        for on in ["1", "true", "YES", " yes "] {
            assert_eq!(require_scope_from(env(on), Some(false)), Ok(true), "{on:?}");
        }
        for off in ["0", "false", "No"] {
            assert_eq!(
                require_scope_from(env(off), Some(true)),
                Ok(false),
                "{off:?}"
            );
        }
        for bad in ["", "on", "enabled", "2", "truee"] {
            let e = require_scope_from(env(bad), Some(true)).unwrap_err();
            assert!(e.contains("NICELY_REQUIRE_SCOPE"), "{bad:?}: {e}");
        }
        assert_eq!(require_scope_from(None, Some(true)), Ok(true));
        assert_eq!(require_scope_from(None, None), Ok(false));
    }

    #[test]
    fn a_strict_check_names_whichever_config_file_is_broken() {
        let d = tempfile::tempdir().unwrap();
        let (user, sys) = (d.path().join("user.toml"), d.path().join("system.toml"));
        assert_eq!(check_strict_at(&user, &sys), Ok(()), "neither exists");
        std::fs::write(&user, "require_scope = true\n").unwrap();
        std::fs::write(&sys, "socket = \"/run/n/s\"\nrequire_scope = true\n").unwrap();
        assert_eq!(check_strict_at(&user, &sys), Ok(()));
        std::fs::write(&sys, "socket = \"/run/n/s\"\nrequire_scope = tru\n").unwrap();
        let e = check_strict_at(&user, &sys).unwrap_err();
        assert!(e.contains("system.toml"), "{e}");
        std::fs::write(&sys, "socket = \"/run/n/s\"\nrequire_scope = \"yes\"\n").unwrap();
        let e = check_strict_at(&user, &sys).unwrap_err();
        assert!(
            e.contains("system.toml") && e.contains("require_scope"),
            "{e}"
        );
        // Only require_scope is strict in the system file: other faults there are warnings.
        for kept in [
            "socket = 1\n",
            "supervised = true\n",
            "socket = \"run/s\"\n",
        ] {
            std::fs::write(&sys, kept).unwrap();
            assert_eq!(check_strict_at(&user, &sys), Ok(()), "{kept}");
        }
        // There but unreadable.
        let dir_sys = d.path().join("system.d");
        std::fs::create_dir(&dir_sys).unwrap();
        let e = check_strict_at(&user, &dir_sys).unwrap_err();
        assert!(e.contains("system.d"), "{e}");
        std::fs::write(&sys, "").unwrap();
        // The user config: a syntax error or a wrong-typed known key.
        for bad in ["require_scope = tru\n", "govern = 3\n"] {
            std::fs::write(&user, bad).unwrap();
            let e = check_strict_at(&user, &sys).unwrap_err();
            assert!(e.contains("user.toml"), "{bad}: {e}");
        }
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
                DaemonCgroupEntry::exact("system.slice/docker.service"),
                DaemonCgroupEntry::exact("system.slice/containerd.service"),
                DaemonCgroupEntry::exact("system.slice/buildkitd.service"),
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
            DaemonCgroups::Configured(vec![DaemonCgroupEntry::exact(
                "system.slice/docker.service"
            )])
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

    #[test]
    fn daemon_cgroups_glob_validation_accepts_valid_globs_and_rejects_malformed() {
        let valid_entries = vec![
            "user.slice/user-900.slice/user@900.service/app.slice/docker.service".to_string(),
            "user.slice/user-900.slice/user@900.service/app.slice/+([a-z0-9])".to_string(),
            "/sys/fs/cgroup/user.slice/user-900.slice/user@900.service/user.slice/docker-*.scope/"
                .to_string(),
            "user.slice/user-900.slice/user@900.service/app.slice/!(*.*)".to_string(),
            "user.slice/docker-+([0-9a-f]).scope".to_string(),
            "user.slice/docker-?.scope".to_string(),
            "user.slice/user-[0-9].slice/app.slice/!(*.slice|*.service|*.scope)".to_string(),
            // Duplicate normalized glob warns once.
            "user.slice/user-900.slice/user@900.service/user.slice/docker-*.scope".to_string(),
        ];
        let (cg, warnings) = validate_daemon_cgroups(Some(&valid_entries));
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("duplicate"), "{warnings:?}");
        let DaemonCgroups::Configured(entries) = cg else {
            panic!("expected Configured");
        };
        assert_eq!(entries.len(), 7);
        assert!(matches!(entries[0], DaemonCgroupEntry::Exact(_)));
        assert!(
            entries[1..]
                .iter()
                .all(|e| matches!(e, DaemonCgroupEntry::Glob { .. }))
        );

        // Malformed globs are rejected at load with clear warnings.
        let bad_globs = vec![
            "user.slice/**/docker.service".to_string(),
            "user.slice/docker-**.scope".to_string(),
            "user.slice/docker-[0-9.scope".to_string(),
            "user.slice/docker-[].scope".to_string(),
            "user.slice/docker-[!].scope".to_string(),
            "user.slice/docker-[^].scope".to_string(),
            "user.slice/docker-[z-a].scope".to_string(),
            "user.slice/docker-].scope".to_string(),
            "user.slice/!(foo".to_string(),
            "user.slice/!()".to_string(),
            "user.slice/!(*|)".to_string(),
            "user.slice/!(|*)".to_string(),
            "user.slice/!(!(*))".to_string(),
            "!user.slice/docker.service".to_string(),
            "user.slice/!docker.service".to_string(),
            "user.slice/+()".to_string(),
            "user.slice/+(abc)".to_string(),
            "user.slice/+([a-z)".to_string(),
            "user.slice/foo(bar)".to_string(),
        ];
        let (cg, warnings) = validate_daemon_cgroups(Some(&bad_globs));
        assert_eq!(cg, DaemonCgroups::Default);
        // One warning per bad entry + fallback-to-default warning.
        assert_eq!(warnings.len(), bad_globs.len() + 1, "{warnings:?}");
    }

    #[test]
    fn segment_glob_matches_buildkit_steps_and_excludes_systemd_and_nicely_units() {
        let b36 = parse_cgroup_segment("+([a-z0-9])").unwrap();
        let CgroupSegment::Glob(b36) = b36 else {
            panic!("expected glob");
        };
        assert!(b36.matches("ktmfuuasp4dec6c2pnywx5eip"));
        assert!(b36.matches("48l6bmu18x324vcn9zqxcnso9"));
        assert!(!b36.matches(""));
        assert!(!b36.matches("docker.service"));
        assert!(!b36.matches("nicely.service"));
        assert!(!b36.matches("runner-cache-cleanup.service"));
        assert!(!b36.matches("app-github\\x2drunner.slice"));
        assert!(!b36.matches("nicely-12345.scope"));
        assert!(!b36.matches("nicely_12345.slice"));

        let no_dot = parse_cgroup_segment("!(*.*)").unwrap();
        let CgroupSegment::Glob(no_dot) = no_dot else {
            panic!("expected glob");
        };
        assert!(no_dot.matches("ktmfuuasp4dec6c2pnywx5eip"));
        assert!(!no_dot.matches(""));
        assert!(!no_dot.matches("docker.service"));
        assert!(!no_dot.matches("app-github\\x2drunner.slice"));
        assert!(!no_dot.matches("nicely.service"));
        assert!(!no_dot.matches("nicely-12345.scope"));
        assert!(!no_dot.matches("nicely_12345.slice"));

        let scope = parse_cgroup_segment("docker-*.scope").unwrap();
        let CgroupSegment::Glob(scope) = scope else {
            panic!("expected glob");
        };
        assert!(scope.matches(
            "docker-38f2acf812ee9dc1ee4aaef7ce2739327e9f6e8115c4d6d21503b11de2ffe86b.scope"
        ));
        assert!(!scope.matches("docker.service"));
        assert!(!scope.matches("nicely-12345.scope"));
        assert!(!scope.matches("nicely_12345.slice"));

        let hex_scope = parse_cgroup_segment("docker-+([0-9a-f]).scope").unwrap();
        let CgroupSegment::Glob(hex_scope) = hex_scope else {
            panic!("expected glob");
        };
        assert!(hex_scope.matches(
            "docker-38f2acf812ee9dc1ee4aaef7ce2739327e9f6e8115c4d6d21503b11de2ffe86b.scope"
        ));
        assert!(!hex_scope.matches("docker-.scope"));
        assert!(!hex_scope.matches("docker-xyz.scope"));
    }

    #[test]
    fn serve_args_prefers_config_then_env_fallback_then_built_in_and_warns_only_when_different() {
        let p = Path::new("/cfg/nicely/config.toml");

        assert_eq!(
            resolve_serve_args(Some("--pool 4"), None, p),
            ResolvedServeArgs {
                args: "--pool 4".into(),
                source: ServeArgsSource::Config,
                ignored_env_warning: None,
            }
        );
        assert_eq!(
            resolve_serve_args(None, Some("--pool 2"), p),
            ResolvedServeArgs {
                args: "--pool 2".into(),
                source: ServeArgsSource::EnvFallback,
                ignored_env_warning: None,
            }
        );
        // Equal after whitespace splitting -> silent.
        assert_eq!(
            resolve_serve_args(
                Some("--sched group --idle-exit 0"),
                Some("  --sched\tgroup  --idle-exit 0 "),
                p
            ),
            ResolvedServeArgs {
                args: "--sched group --idle-exit 0".into(),
                source: ServeArgsSource::Config,
                ignored_env_warning: None,
            }
        );
        // Empty config serve = "" vs whitespace-only env -> equal, silent, source = config.
        assert_eq!(
            resolve_serve_args(Some(""), Some("   "), p),
            ResolvedServeArgs {
                args: "".into(),
                source: ServeArgsSource::Config,
                ignored_env_warning: None,
            }
        );
        // Different tokens -> config wins with one warning naming the file.
        let diff = resolve_serve_args(Some("--pool 4"), Some("--pool 2"), p);
        assert_eq!(diff.args, "--pool 4");
        assert_eq!(diff.source, ServeArgsSource::Config);
        let warn = diff.ignored_env_warning.expect("warning when differing");
        assert!(
            warn.contains("NICELY_SERVE_ARGS") && warn.contains("/cfg/nicely/config.toml"),
            "{warn}"
        );

        // Empty config serve = "" beats non-empty env and warns.
        let empty_cfg = resolve_serve_args(Some(""), Some("--pool 2"), p);
        assert_eq!(empty_cfg.args, "");
        assert_eq!(empty_cfg.source, ServeArgsSource::Config);
        assert!(empty_cfg.ignored_env_warning.is_some());

        // Neither -> built-in.
        assert_eq!(
            resolve_serve_args(None, None, p),
            ResolvedServeArgs {
                args: "".into(),
                source: ServeArgsSource::BuiltIn,
                ignored_env_warning: None,
            }
        );
    }
}
