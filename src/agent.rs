//! Opt-in installation of the same guidance we print for other harnesses.
use std::env;
use std::fs::{self, Permissions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

pub const GUIDANCE: &str = include_str!("../docs/agent-guidance.md");

pub enum Harness {
    Codex,
    Claude,
}

const START: &str = "<!-- nicely:agent-guidance:start -->";
const END: &str = "<!-- nicely:agent-guidance:end -->";

pub fn install(harness: Harness) -> io::Result<()> {
    let path = match harness {
        Harness::Codex => {
            let root = config_dir("CODEX_HOME", ".codex")?;
            let override_path = resolve_file(root.join("AGENTS.override.md"))?;
            // Codex uses the first non-empty global instruction file.
            if read_instruction(&override_path)?.is_some_and(|(text, _)| !text.trim().is_empty()) {
                override_path
            } else {
                resolve_file(root.join("AGENTS.md"))?
            }
        }
        Harness::Claude => resolve_file(
            config_dir("CLAUDE_CONFIG_DIR", ".claude")?.join("rules/nicely-agent-guidance.md"),
        )?,
    };

    let installed = update_instruction(&path)
        .map_err(|err| io::Error::new(err.kind(), format!("{}: {err}", path.display())))?;
    let status = if installed {
        "installed"
    } else {
        "already current"
    };
    println!("Nicely agent guidance {status} in {}", path.display());
    Ok(())
}

fn config_dir(variable: &str, default: &str) -> io::Result<PathBuf> {
    let dir = env::var_os(variable)
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(default)));
    dir.filter(|dir| dir.is_absolute())
        .ok_or_else(|| io::Error::other(format!("set {variable} or HOME to an absolute path")))
}

fn resolve_file(path: PathBuf) -> io::Result<PathBuf> {
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_symlink() => path.canonicalize().map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("cannot resolve {}: {err}", path.display()),
            )
        }),
        Ok(_) => Ok(path),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(path),
        Err(err) => Err(err),
    }
}

fn read_instruction(path: &Path) -> io::Result<Option<(String, Permissions)>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(Some((fs::read_to_string(path)?, meta.permissions()))),
        Ok(_) => Err(io::Error::other("expected a regular instruction file")),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

fn update_instruction(path: &Path) -> io::Result<bool> {
    let existing = read_instruction(path)?;
    let old = existing.as_ref().map_or("", |(text, _)| text.as_str());
    let new = with_guidance(old)?;
    if new == old {
        return Ok(false);
    }

    let dir = path
        .parent()
        .expect("configuration file has a parent directory");
    fs::create_dir_all(dir)?;
    let mut staged = tempfile::NamedTempFile::new_in(dir)?;
    staged.write_all(new.as_bytes())?;
    if let Some((old, permissions)) = existing {
        staged.as_file().set_permissions(permissions)?;
        if read_instruction(path)?.is_none_or(|(current, _)| current != old) {
            return Err(io::Error::other(
                "instructions changed during install; retry",
            ));
        }
        staged.persist(path)?;
    } else {
        staged.persist_noclobber(path)?;
    }
    Ok(true)
}

fn with_guidance(old: &str) -> io::Result<String> {
    let block = format!("{START}\n{GUIDANCE}{END}");
    let mut starts = old.match_indices(START);
    let mut ends = old.match_indices(END);
    match (starts.next(), ends.next()) {
        (None, None) if old.is_empty() => Ok(format!("{block}\n")),
        (None, None) => Ok(format!("{old}\n\n{block}\n")),
        (Some((start, _)), Some((end, _)))
            if start < end && starts.next().is_none() && ends.next().is_none() =>
        {
            Ok(format!(
                "{}{block}{}",
                &old[..start],
                &old[end + END.len()..]
            ))
        }
        _ => Err(io::Error::other(
            "ambiguous Nicely guidance markers; repair the block before retrying",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refreshing_guidance_replaces_only_the_managed_block() {
        let old = format!("# My rules\n\n{START}\nold guidance\n{END}\n\nKeep these rules too.\n");
        let updated = with_guidance(&old).unwrap();
        assert!(updated.contains(GUIDANCE));
        assert!(!updated.contains("old guidance"));
        assert!(updated.starts_with("# My rules\n\n"));
        assert!(updated.ends_with("\n\nKeep these rules too.\n"));
        assert_eq!(with_guidance(&updated).unwrap(), updated);
    }
}
