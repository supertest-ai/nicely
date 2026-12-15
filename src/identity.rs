//! Which server is running: authoritative per-socket `<sock>.identity.json` (carrying loaded
//! main-image `(exe_dev, exe_ino)`) plus, per-user, legacy `$XDG_STATE_HOME/nicely/server.json`
//! for older clients. Written atomically by `nicely serve` when it starts and removed when it exits cleanly.
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// The wire protocol. Bump it on any change a client or server of another version can't handle;
/// a mismatch is refused loudly. 2: `REQ` says its protocol (`nicely run` hands off). 3: `REQ`
/// carries the client's own jobserver FIFO by descriptor, and a lease's `GRANT` names no path.
/// 4: the `KILL_HANDLE` frame and its reply, frozen from here on (ADR 0002 §8, §12).
pub const PROTOCOL: u32 = 4;

/// The first release whose `nicely run` hands off to the server's binary and says its protocol on
/// `REQ`. A server refuses a `REQ` from an older one (ADR 0002 §12).
pub const RUN_MIN_CLIENT_VERSION: &str = "0.11.0";

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Identity {
    pub pid: i32,
    pub version: String,
    pub protocol: u32,
    /// The server's own executable, canonicalised.
    pub exe: String,
    /// The socket it serves.
    pub sock: String,
    /// Loaded main executable image device & inode (captured without reopening the pathname).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exe_dev: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exe_ino: Option<u64>,
    /// Run by a supervisor (`nicely serve --supervised`). Absent (false) from an older server.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub supervised: bool,
}

/// Legacy single-file identity path (kept updated for older clients).
pub fn path() -> PathBuf {
    crate::state_dir().join("server.json")
}

/// The legacy path, per-user only: no client reads it in system mode, and an older one looks in its
/// own state directory, never the service user's.
fn legacy_path() -> Option<PathBuf> {
    crate::config::system().is_none().then(path)
}

/// Authoritative per-socket identity path (`<sock>.identity.json`).
pub fn socket_path(sock: &Path) -> PathBuf {
    PathBuf::from(format!("{}.identity.json", sock.display()))
}

/// Effective version of this binary (overridable via `NICELY_TEST_VERSION` in debug builds only).
pub fn current_version() -> String {
    #[cfg(debug_assertions)]
    if let Ok(v) = std::env::var("NICELY_TEST_VERSION")
        && !v.is_empty()
    {
        return v;
    }
    env!("CARGO_PKG_VERSION").to_string()
}

/// Captures the `(st_dev, st_ino)` of process `pid`'s loaded main executable image without
/// reopening its pathname.
pub fn loaded_image_id(pid: i32) -> Option<(u64, u64)> {
    if pid <= 0 {
        return None;
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        let p = if pid == std::process::id() as i32 {
            "/proc/self/exe".to_string()
        } else {
            format!("/proc/{pid}/exe")
        };
        let meta = std::fs::File::open(p).ok()?.metadata().ok()?;
        Some((meta.dev(), meta.ino()))
    }
    #[cfg(target_os = "macos")]
    {
        const PROC_PIDREGIONPATHINFO: libc::c_int = 8;

        #[repr(C)]
        struct ProcRegionInfo {
            pri_protection: u32,
            pri_max_protection: u32,
            pri_inheritance: u32,
            pri_flags: u32,
            pri_offset: u64,
            pri_behavior: u32,
            pri_user_wired_count: u32,
            pri_user_tag: u32,
            pri_pages_resident: u32,
            pri_pages_shared_now_private: u32,
            pri_pages_swapped_out: u32,
            pri_pages_dirtied: u32,
            pri_ref_count: u32,
            pri_shadow_depth: u32,
            pri_share_mode: u32,
            pri_private_pages_resident: u32,
            pri_shared_pages_resident: u32,
            pri_obj_id: u32,
            pri_depth: u32,
            pri_address: u64,
            pri_size: u64,
        }

        #[repr(C)]
        struct ProcRegionWithPathInfo {
            prp_prinfo: ProcRegionInfo,
            prp_vip: libc::vnode_info_path,
        }

        // Inspect the process's mapped regions via PROC_PIDREGIONPATHINFO to read the loaded
        // main executable vnode's `(vst_dev, vst_ino)` directly from the kernel.
        let mut main_path_buf = vec![0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
        let plen = unsafe {
            libc::proc_pidpath(
                pid,
                main_path_buf.as_mut_ptr().cast(),
                main_path_buf.len() as u32,
            )
        };
        let main_path: Option<Vec<u8>> = if plen > 0 {
            Some(main_path_buf[..plen as usize].to_vec())
        } else {
            None
        };

        let mut addr: u64 = 0;
        let sz = std::mem::size_of::<ProcRegionWithPathInfo>() as i32;
        let mut first_exec: Option<(u64, u64)> = None;
        for _ in 0..4096 {
            let mut rpi: ProcRegionWithPathInfo = unsafe { std::mem::zeroed() };
            let rc = unsafe {
                libc::proc_pidinfo(pid, PROC_PIDREGIONPATHINFO, addr, (&raw mut rpi).cast(), sz)
            };
            if rc != sz {
                break;
            }
            let prot = rpi.prp_prinfo.pri_protection as i32;
            let dev = rpi.prp_vip.vip_vi.vi_stat.vst_dev as u64;
            let ino = rpi.prp_vip.vip_vi.vi_stat.vst_ino;
            if (prot & libc::PROT_EXEC) != 0 && ino != 0 {
                let path_bytes = unsafe {
                    std::ffi::CStr::from_ptr(rpi.prp_vip.vip_path.as_ptr().cast()).to_bytes()
                };
                if !path_bytes.is_empty() {
                    if first_exec.is_none() {
                        first_exec = Some((dev, ino));
                    }
                    if let Some(ref mp) = main_path
                        && path_bytes == mp.as_slice()
                    {
                        return Some((dev, ino));
                    }
                }
            }
            let next = rpi
                .prp_prinfo
                .pri_address
                .saturating_add(rpi.prp_prinfo.pri_size);
            if next <= addr {
                break;
            }
            addr = next;
        }
        first_exec
    }
}

/// This process's identity as the server on `sock`.
pub fn mine(sock: &Path, supervised: bool) -> std::io::Result<Identity> {
    let pid = std::process::id() as i32;
    let img = loaded_image_id(pid);
    Ok(Identity {
        pid,
        version: current_version(),
        protocol: PROTOCOL,
        exe: std::env::current_exe()?
            .canonicalize()?
            .display()
            .to_string(),
        sock: sock.display().to_string(),
        exe_dev: img.map(|(d, _)| d),
        exe_ino: img.map(|(_, i)| i),
        supervised,
    })
}

fn write_atomic(target: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = target.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = PathBuf::from(format!("{}.tmp.{}", target.display(), std::process::id()));
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, target)
}

/// Writes authoritative per-socket `<sock>.identity.json` (with loaded-image dev/ino) first,
/// then writes legacy `server.json` (without dev/ino for backward compatibility with older
/// clients) so that once `server.json` is visible, `<sock>.identity.json` is already in place.
pub fn write(id: &Identity) -> std::io::Result<()> {
    let sock_id_path = socket_path(Path::new(&id.sock));
    write_atomic(&sock_id_path, &serde_json::to_vec_pretty(id)?)?;

    let legacy = Identity {
        exe_dev: None,
        exe_ino: None,
        ..id.clone()
    };
    match legacy_path() {
        Some(p) => write_atomic(&p, &serde_json::to_vec_pretty(&legacy)?),
        None => Ok(()),
    }
}

/// Removes both `<sock>.identity.json` and legacy `server.json` if owned by this process.
pub fn remove_if_mine(sock: &Path) {
    let me = std::process::id() as i32;
    for p in std::iter::once(socket_path(sock)).chain(legacy_path()) {
        let ours = std::fs::read(&p)
            .ok()
            .and_then(|b| serde_json::from_slice::<Identity>(&b).ok())
            .is_some_and(|id| id.pid == me);
        if ours {
            let _ = std::fs::remove_file(p);
        }
    }
}

fn read_live_at(p: &Path, sock: &Path) -> Option<(Identity, Option<std::time::SystemTime>)> {
    let meta = std::fs::metadata(p).ok();
    let mtime = meta.and_then(|m| m.modified().ok());
    let id: Identity = serde_json::from_slice(&std::fs::read(p).ok()?).ok()?;
    let alive = id.pid > 0
        && (unsafe { libc::kill(id.pid, 0) } == 0
            || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM));
    (alive && Path::new(&id.sock) == sock).then_some((id, mtime))
}

/// The live server on `sock`: reads authoritative `<sock>.identity.json` first, falling back to
/// legacy `server.json` (and respecting a more recently rewritten `server.json` for the same live
/// pid on `sock`, preserving legacy compatibility).
pub fn live(sock: &Path) -> Option<Identity> {
    if crate::config::system().is_some() {
        return live_by_connect(sock);
    }
    let per_sock = read_live_at(&socket_path(sock), sock);
    let legacy = read_live_at(&path(), sock);
    match (per_sock, legacy) {
        (Some((sid, smt)), Some((lid, lmt))) => {
            if sid.pid == lid.pid
                && (lid.version != sid.version || lid.exe != sid.exe)
                && let (Some(st), Some(lt)) = (smt, lmt)
                && lt >= st
            {
                Some(lid)
            } else {
                Some(sid)
            }
        }
        (Some((sid, _)), None) => Some(sid),
        (None, Some((lid, _))) => Some(lid),
        (None, None) => None,
    }
}

/// System mode (ADR 0002 §1): the server's recorded pid may be another pid namespace's, so only
/// the identity beside the socket counts, and only while the socket answers.
fn live_by_connect(sock: &Path) -> Option<Identity> {
    let id: Identity = serde_json::from_slice(&std::fs::read(socket_path(sock)).ok()?).ok()?;
    (Path::new(&id.sock) == sock && std::os::unix::net::UnixStream::connect(sock).is_ok())
        .then_some(id)
}

/// Strictly parses a single-line semver core `MAJOR.MINOR.PATCH` with optional `-pre` / `+build`.
/// Rejects any `\n` or `\r` anywhere (including after `-`/`+`), leading `+`, whitespace, or
/// non-3-component cores (43-7, 43-U3).
pub fn parse_version(v: &str) -> Option<(u64, u64, u64)> {
    if v.is_empty() || v.bytes().any(|b| b == b'\n' || b == b'\r') {
        return None;
    }
    let core = v.split(['-', '+']).next()?;
    let parts: Vec<&str> = core.split('.').collect();
    if parts.len() != 3 {
        return None;
    }
    let mut nums = [0u64; 3];
    for (idx, p) in parts.iter().enumerate() {
        if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        nums[idx] = p.parse::<u64>().ok()?;
    }
    Some((nums[0], nums[1], nums[2]))
}

/// `a` is a newer semver than `b` (pre-release and build suffixes are ignored after strict
/// single-line validation).
pub fn newer(a: &str, b: &str) -> bool {
    match (parse_version(a), parse_version(b)) {
        (Some(a), Some(b)) => a > b,
        (Some(_), None) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn by_connect_a_server_is_live_while_its_socket_answers_whatever_its_pid() {
        let d = tempfile::tempdir().unwrap();
        let sock = d.path().join("s");
        let mut gone = std::process::Command::new("true").spawn().unwrap();
        gone.wait().unwrap();
        let id = Identity {
            pid: gone.id() as i32,
            version: "0.1.0".into(),
            protocol: PROTOCOL,
            exe: "/x/nicely".into(),
            sock: sock.display().to_string(),
            exe_dev: None,
            exe_ino: None,
            supervised: true,
        };
        write_atomic(&socket_path(&sock), &serde_json::to_vec(&id).unwrap()).unwrap();
        assert_eq!(live_by_connect(&sock), None, "nothing answers");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        assert_eq!(
            live_by_connect(&sock),
            Some(id.clone()),
            "a dead pid that answers"
        );
        // Our own, live pid, for another socket: not this server.
        let other = Identity {
            pid: std::process::id() as i32,
            sock: d.path().join("t").display().to_string(),
            ..id
        };
        write_atomic(&socket_path(&sock), &serde_json::to_vec(&other).unwrap()).unwrap();
        assert_eq!(live_by_connect(&sock), None);
        drop(listener);
    }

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
        // #43-7 & #43-U3 strict rejection cases:
        for bad in [
            "99.0.0.1",
            "99.0",
            "+99.0.0",
            "99.0.0 ",
            " 99.0.0",
            "99.0.0\nx",
            "99.0.0-rc\nfoo",
            "99.0.0+build\rbar",
            "99..0",
            "",
        ] {
            assert!(
                !newer(bad, "0.1.0"),
                "must reject malformed version {bad:?}"
            );
        }
    }

    #[test]
    fn an_identity_without_supervised_is_an_unsupervised_server() {
        let older = r#"{"pid":1,"version":"0.8.6","protocol":1,"exe":"/x","sock":"/s"}"#;
        assert!(!serde_json::from_str::<Identity>(older).unwrap().supervised);
    }

    #[test]
    fn only_a_live_server_on_our_socket_counts() {
        let _g = crate::tests::ENV.lock().unwrap_or_else(|e| e.into_inner());
        let d = std::env::temp_dir().join(format!("nicely-id-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        unsafe { std::env::set_var("XDG_STATE_HOME", &d) };
        let sock = d.join("s");
        assert_eq!(live(&sock), None, "no file");

        let me = mine(&sock, false).unwrap();
        assert_eq!(me.pid, std::process::id() as i32);
        assert_eq!(me.version, env!("CARGO_PKG_VERSION"));
        assert_eq!(me.protocol, PROTOCOL);
        assert!(
            me.exe_dev.is_some() && me.exe_ino.is_some(),
            "loaded image id captured"
        );
        assert_eq!(
            Path::new(&me.exe),
            std::env::current_exe().unwrap().canonicalize().unwrap()
        );
        write(&me).unwrap();
        assert_eq!(live(&sock), Some(me.clone()));
        assert_eq!(live(&d.join("other")), None, "another socket's server");

        // Two sockets sharing the same state dir keep independent per-socket identities (#43-12).
        let sock2 = d.join("s2");
        let me2 = mine(&sock2, true).unwrap();
        write(&me2).unwrap();
        assert_eq!(live(&sock), Some(me.clone()));
        assert_eq!(live(&sock2), Some(me2.clone()));

        // A dead pid: a server that crashed without cleaning up.
        let mut gone = std::process::Command::new("true").spawn().unwrap();
        gone.wait().unwrap();
        write(&Identity {
            pid: gone.id() as i32,
            ..me.clone()
        })
        .unwrap();
        assert_eq!(live(&sock), None, "stale");

        std::fs::write(socket_path(&sock), "{not json").unwrap();
        std::fs::write(path(), "{not json").unwrap();
        assert_eq!(live(&sock), None, "unreadable");

        write(&me).unwrap();
        remove_if_mine(&sock);
        assert!(!socket_path(&sock).exists());
        assert!(!path().exists());
        write(&Identity { pid: 1, ..me }).unwrap();
        remove_if_mine(&sock);
        assert!(socket_path(&sock).exists(), "another server's file stays");
        let _ = std::fs::remove_dir_all(&d);
        unsafe { std::env::remove_var("XDG_STATE_HOME") };
    }
}
