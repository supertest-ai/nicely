use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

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

// Constraint: a server older than `RETIRE_WHEN_IDLE` ignores it and answers the `STATUS` after it.
fn ask(sock: &Path) -> std::io::Result<String> {
    let mut s = UnixStream::connect(sock)?;
    s.set_read_timeout(Some(Duration::from_secs(30)))?;
    s.write_all(b"RETIRE_WHEN_IDLE\nSTATUS\n")?;
    let mut reply = String::new();
    BufReader::new(s).read_line(&mut reply)?;
    Ok(reply.trim().to_string())
}
