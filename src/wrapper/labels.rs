//! Labels for a task, its run and its checkout, read without spawning git.
use std::path::Path;

/// The task: MOON_TARGET (`web:e2e`), else --key, else the command's basename.
pub fn task_label(moon_target: Option<&str>, key: Option<&str>, cmd: &[String]) -> String {
    match moon_target.filter(|t| !t.is_empty()).or(key) {
        Some(l) => l.to_string(),
        None => cmd.first().map_or_else(String::new, |c| name(Path::new(c))),
    }
}

/// NICELY_TAGS as sent. Tags only label the record: bad ones are dropped with one warning, never
/// failing the task.
pub fn tags() -> String {
    std::env::var("NICELY_TAGS").map_or_else(
        |_| String::new(),
        |raw| match crate::engine::wire::parse_tags(&raw) {
            Ok(_) => raw,
            Err(why) => {
                eprintln!("nicely: ignoring NICELY_TAGS: {why}");
                String::new()
            }
        },
    )
}

/// The run: NICELY_LABEL, else the git branch at `cwd`, else the worktree's (or cwd's) name.
/// Reads .git directly: no git process per task.
pub fn run_label(over: Option<&str>, cwd: &Path) -> String {
    if let Some(l) = over.filter(|l| !l.is_empty()) {
        return l.to_string();
    }
    let Some((dir, git_dir)) = checkout(cwd) else {
        return name(cwd);
    };
    let head = std::fs::read_to_string(git_dir.join("HEAD")).unwrap_or_default();
    match head.trim().strip_prefix("ref: refs/heads/") {
        Some(branch) => branch.to_string(),
        None => name(dir), // detached
    }
}

/// The checkout's `origin` remote (else its only remote) as lowercase `owner/name`; `None`
/// outside git, or when the URL's path after its host isn't exactly owner/name. The URL,
/// its credentials and its host are never kept. Reads .git directly: no git process per task.
pub fn repo(cwd: &Path) -> Option<String> {
    let (_, git_dir) = checkout(cwd)?;
    // A worktree's config is its primary checkout's, which `commondir` names.
    let common = std::fs::read_to_string(git_dir.join("commondir"))
        .map_or_else(|_| git_dir.clone(), |c| git_dir.join(c.trim()));
    let urls = remote_urls(&std::fs::read_to_string(common.join("config")).ok()?);
    let (_, url) = urls
        .iter()
        .find(|(n, _)| n == "origin")
        .or((urls.len() == 1).then(|| &urls[0]))?;
    owner_name(url)
}

/// The checkout holding `cwd`: its directory and git dir (a worktree's, via `.git`'s `gitdir:`).
fn checkout(cwd: &Path) -> Option<(&Path, std::path::PathBuf)> {
    cwd.ancestors().find_map(|dir| {
        let dot = dir.join(".git");
        if dot.is_dir() {
            return Some((dir, dot));
        }
        let f = std::fs::read_to_string(&dot).ok()?;
        let p = f.trim().strip_prefix("gitdir:")?.trim().to_string();
        Some((dir, dir.join(p))) // an absolute path replaces `dir`
    })
}

/// Each `[remote "name"]`'s first `url`, in file order.
fn remote_urls(config: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut remote: Option<String> = None;
    for line in config.lines().map(str::trim) {
        if let Some(header) = line.strip_prefix('[') {
            // Section names are case-insensitive; the quoted subsection (the remote) is not.
            remote = header
                .split_once('"')
                .filter(|(s, _)| s.trim().eq_ignore_ascii_case("remote"))
                .and_then(|(_, r)| r.split_once('"'))
                .map(|(n, _)| n.to_string());
        } else if let Some(name) = &remote
            && let Some((k, v)) = line.split_once('=')
            && k.trim().eq_ignore_ascii_case("url")
            && !out.iter().any(|(n, _)| n == name)
        {
            out.push((name.clone(), v.trim().trim_matches('"').to_string()));
        }
    }
    out
}

/// `owner/name` from the path after a URL's host (`scheme://[cred@]host[:port]/` or scp-like
/// `[user@]host:`), lowercased, if it is a valid repo (`wire::is_valid_repo`). A remote that
/// names no host (`file:`, an empty host, a bare path) is local and records nothing.
fn owner_name(url: &str) -> Option<String> {
    let (host, path) = match url.split_once("://") {
        Some((scheme, rest)) if !scheme.eq_ignore_ascii_case("file") => rest.split_once('/')?,
        Some(_) => return None,
        None => {
            let (host, path) = url.split_once(':')?;
            if host.contains('/') || host.eq_ignore_ascii_case("file") {
                return None; // a local path, not a host
            }
            (host, path)
        }
    };
    if host.rsplit('@').next().is_none_or(str::is_empty) {
        return None;
    }
    let path = path.trim_matches('/').to_ascii_lowercase();
    let repo = path.strip_suffix(".git").unwrap_or(&path).to_string();
    crate::engine::wire::is_valid_repo(&repo).then_some(repo)
}

fn name(p: &Path) -> String {
    p.file_name().map_or_else(
        || p.display().to_string(),
        |n| n.to_string_lossy().into_owned(),
    )
}
