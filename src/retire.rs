//! `nicely retire --when-idle`: asks the server to leave at its first idle moment, so its
//! supervisor starts the binary installed since. It returns at once: the server keeps governing
//! until nothing is granted or waiting and no other client is connected.
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

/// Exit code: `0` once the server has agreed (or there is none), `76` when it predates the
/// request, `70` when it can't be asked.
pub(crate) fn main(args: &[String], sock: &Path) -> i32 {
    if args != ["--when-idle"] {
        eprintln!("usage: nicely retire --when-idle");
        return 2;
    }
    let Some(id) = crate::identity::live(sock) else {
        println!("nicely: no server on {}: nothing to retire", sock.display());
        return 0;
    };
    let server = format!("the server (pid {}, nicely {})", id.pid, id.version);
    match ask(sock) {
        Ok(reply) if reply == "RETIRING" => {
            println!("nicely: {server} leaves at its first idle moment");
            0
        }
        Ok(_) => {
            eprintln!(
                "nicely: {server} predates `retire --when-idle`: restart it when it's idle instead"
            );
            76
        }
        Err(e) => {
            eprintln!("nicely: cannot ask {server} to retire: {e}");
            70
        }
    }
}

/// The server's first reply. A server that knows `RETIRE_WHEN_IDLE` answers `RETIRING` and
/// ignores the `STATUS` after it. An older one ignores the retire and answers the `STATUS`.
fn ask(sock: &Path) -> std::io::Result<String> {
    let mut s = UnixStream::connect(sock)?;
    s.set_read_timeout(Some(Duration::from_secs(30)))?;
    s.write_all(b"RETIRE_WHEN_IDLE\nSTATUS\n")?;
    let mut reply = String::new();
    BufReader::new(s).read_line(&mut reply)?;
    Ok(reply.trim().to_string())
}
