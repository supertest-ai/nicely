use std::path::Path;

pub fn task_label(moon_target: Option<&str>, key: Option<&str>, cmd: &[String]) -> String {
    match moon_target.filter(|t| !t.is_empty()).or(key) {
        Some(l) => l.to_string(),
        None => cmd.first().map_or_else(String::new, |c| name(Path::new(c))),
    }
}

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
        None => name(dir),
    }
}

pub fn repo(cwd: &Path) -> Option<String> {
    let (_, git_dir) = checkout(cwd)?;
    // Constraint: git keeps a worktree's config in its main git dir, which `commondir` names.
    let common = std::fs::read_to_string(git_dir.join("commondir"))
        .map_or_else(|_| git_dir.clone(), |c| git_dir.join(c.trim()));
    let urls = remote_urls(&std::fs::read_to_string(common.join("config")).ok()?);
    let (_, url) = urls
        .iter()
        .find(|(n, _)| n == "origin")
        .or((urls.len() == 1).then(|| &urls[0]))?;
    owner_name(url)
}

fn checkout(cwd: &Path) -> Option<(&Path, std::path::PathBuf)> {
    cwd.ancestors().find_map(|dir| {
        let dot = dir.join(".git");
        if dot.is_dir() {
            return Some((dir, dot));
        }
        let f = std::fs::read_to_string(&dot).ok()?;
        let p = f.trim().strip_prefix("gitdir:")?.trim().to_string();
        // Constraint: git writes `gitdir:` absolute or relative to the checkout; `join` keeps an
        // absolute one as it is.
        Some((dir, dir.join(p)))
    })
}

fn remote_urls(config: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut remote: Option<String> = None;
    for line in config.lines().map(str::trim) {
        if let Some(header) = line.strip_prefix('[') {
            // Constraint: git config section names are case-insensitive, quoted subsections are not.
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

fn owner_name(url: &str) -> Option<String> {
    let (authority, path) = match url.split_once("://") {
        Some((scheme, rest)) if !scheme.eq_ignore_ascii_case("file") => rest.split_once('/')?,
        Some(_) => return None,
        None => {
            let (authority, path) = url.split_once(':')?;
            // Constraint: git reads `host:path` as scp-like only when no slash comes before the colon.
            if authority.contains('/') || authority.eq_ignore_ascii_case("file") {
                return None;
            }
            (authority, path)
        }
    };
    if authority.is_empty() || authority.ends_with('@') {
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
