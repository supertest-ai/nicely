//! Which server is running: `$XDG_STATE_HOME/nicely/server.json`, written atomically by
//! `nicely serve` when it starts and removed when it exits cleanly. Clients read it to find the
//! server's own binary, which does the client work for it (see the README's "Versions").
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// The wire protocol. Bump it on any change a client or server of another version can't handle;
/// a mismatch is refused loudly.
pub const PROTOCOL: u32 = 1;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Identity {
    pub pid: i32,
    pub version: String,
    pub protocol: u32,
    /// The server's own executable, canonicalised.
    pub exe: String,
    /// The socket it serves.
    pub sock: String,
}

pub fn path() -> PathBuf {
    crate::state_dir().join("server.json")
}

/// This binary's version. Debug builds take NICELY_TEST_VERSION=EXE=VERSION, so tests can make a
/// copy of the binary (EXE) another version.
pub fn version() -> String {
    #[cfg(debug_assertions)]
    if let Some(v) = std::env::var("NICELY_TEST_VERSION").ok().and_then(|v| {
        let (exe, v) = v.rsplit_once('=')?;
        let me = std::env::current_exe().ok()?.canonicalize().ok()?;
        (Path::new(exe) == me).then(|| v.to_string())
    }) {
        return v;
    }
    env!("CARGO_PKG_VERSION").into()
}

/// This process's identity as the server on `sock`.
pub fn mine(sock: &Path) -> std::io::Result<Identity> {
    Ok(Identity {
        pid: std::process::id() as i32,
        version: version(),
        protocol: PROTOCOL,
        exe: std::env::current_exe()?
            .canonicalize()?
            .display()
            .to_string(),
        sock: sock.display().to_string(),
    })
}

/// Writes it atomically (a temporary file renamed over the old one).
pub fn write(id: &Identity) -> std::io::Result<()> {
    let p = path();
    std::fs::create_dir_all(p.parent().unwrap())?;
    let tmp = p.with_extension(format!("json.{}", std::process::id()));
    std::fs::write(&tmp, serde_json::to_vec_pretty(id)?)?;
    std::fs::rename(tmp, p)
}

/// Removes the file if it is this process's.
pub fn remove_if_mine() {
    let p = path();
    let ours = std::fs::read(&p)
        .ok()
        .and_then(|b| serde_json::from_slice::<Identity>(&b).ok())
        .is_some_and(|id| id.pid == std::process::id() as i32);
    if ours {
        let _ = std::fs::remove_file(p);
    }
}

/// The live server on `sock`: None when there is no file, it can't be read, its pid is gone, or it
/// is another socket's server.
pub fn live(sock: &Path) -> Option<Identity> {
    let id: Identity = serde_json::from_slice(&std::fs::read(path()).ok()?).ok()?;
    let alive = id.pid > 0
        && (unsafe { libc::kill(id.pid, 0) } == 0
            || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM));
    (alive && Path::new(&id.sock) == sock).then_some(id)
}

/// `a` is a newer semver than `b` (pre-release and build suffixes are ignored).
pub fn newer(a: &str, b: &str) -> bool {
    fn parse(v: &str) -> Option<(u64, u64, u64)> {
        let core = v.split(['-', '+']).next()?;
        let n = |p: &str| {
            p.bytes()
                .all(|b| b.is_ascii_digit())
                .then(|| p.parse::<u64>().ok())?
        };
        match core.split('.').collect::<Vec<_>>()[..] {
            [a, b, c] => Some((n(a)?, n(b)?, n(c)?)),
            _ => None,
        }
    }
    match (parse(a), parse(b)) {
        (Some(a), Some(b)) => a > b,
        (Some(_), None) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_compare_as_semver() {
        assert!(newer("0.2.0", "0.1.9"));
        assert!(newer("0.10.0", "0.9.0"));
        assert!(newer("1.0.0", "0.99.99"));
        assert!(newer("0.1.1", "0.1.0"));
        assert!(!newer("0.1.0", "0.1.0"));
        assert!(!newer("0.1.0", "0.2.0"));
        assert!(!newer("0.1.0-rc1", "0.1.0"));
        assert!(!newer("garbage", "0.1.0"), "unparsable is never newer");
        for bad in [
            "99.0.0.1",
            "99.0",
            "+99.0.0",
            "99.0.0 ",
            "99.0.0\nx",
            "99..0",
        ] {
            assert!(!newer(bad, "0.1.0"), "{bad:?} is not a version");
        }
        assert!(newer("0.1.0", "garbage"), "anything beats unparsable");
    }

    #[test]
    fn only_a_live_server_on_our_socket_counts() {
        let _g = crate::tests::ENV.lock().unwrap_or_else(|e| e.into_inner());
        let d = std::env::temp_dir().join(format!("nicely-id-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        unsafe { std::env::set_var("XDG_STATE_HOME", &d) };
        let sock = d.join("s");
        assert_eq!(live(&sock), None, "no file");

        let me = mine(&sock).unwrap();
        assert_eq!(me.pid, std::process::id() as i32);
        assert_eq!(me.version, env!("CARGO_PKG_VERSION"));
        assert_eq!(me.protocol, PROTOCOL);
        assert_eq!(
            Path::new(&me.exe),
            std::env::current_exe().unwrap().canonicalize().unwrap()
        );
        write(&me).unwrap();
        assert_eq!(live(&sock), Some(me.clone()));
        assert_eq!(live(&d.join("other")), None, "another socket's server");

        // A dead pid: a server that crashed without cleaning up.
        let mut gone = std::process::Command::new("true").spawn().unwrap();
        gone.wait().unwrap();
        write(&Identity {
            pid: gone.id() as i32,
            ..me.clone()
        })
        .unwrap();
        assert_eq!(live(&sock), None, "stale");

        std::fs::write(path(), "{not json").unwrap();
        assert_eq!(live(&sock), None, "unreadable");

        write(&me).unwrap();
        remove_if_mine();
        assert!(!path().exists());
        write(&Identity { pid: 1, ..me }).unwrap();
        remove_if_mine();
        assert!(path().exists(), "another server's file stays");
        let _ = std::fs::remove_dir_all(&d);
        unsafe { std::env::remove_var("XDG_STATE_HOME") };
    }
}
