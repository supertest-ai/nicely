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

/// This process's identity as the server on `sock`.
pub fn mine(sock: &Path) -> std::io::Result<Identity> {
    let _ = sock;
    unimplemented!()
}

/// Writes it atomically (a temporary file renamed over the old one).
pub fn write(id: &Identity) -> std::io::Result<()> {
    let _ = id;
    unimplemented!()
}

/// Removes the file if it is this process's.
pub fn remove_if_mine() {
    unimplemented!()
}

/// The live server on `sock`: None when there is no file, it can't be read, its pid is gone, or it
/// is another socket's server.
pub fn live(sock: &Path) -> Option<Identity> {
    let _ = sock;
    unimplemented!()
}

/// `a` is a newer semver than `b` (pre-release and build suffixes are ignored).
pub fn newer(a: &str, b: &str) -> bool {
    let _ = (a, b);
    unimplemented!()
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
