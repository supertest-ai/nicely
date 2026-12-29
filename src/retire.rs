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

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixListener;

    fn retire_against_a_server_answering(reply: &'static str) -> i32 {
        let dir = std::env::temp_dir().join(format!("nr-{}-{}", std::process::id(), reply.len()));
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("s");
        let listener = UnixListener::bind(&sock).unwrap();
        crate::identity::write(&crate::identity::mine(&sock, false).unwrap()).unwrap();
        let server = std::thread::spawn(move || {
            let (mut c, _) = listener.accept().unwrap();
            let mut line = String::new();
            BufReader::new(c.try_clone().unwrap())
                .read_line(&mut line)
                .unwrap();
            c.write_all(reply.as_bytes()).unwrap();
        });
        let rc = main(&["--when-idle".to_string()], &sock);
        server.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        rc
    }

    #[test]
    fn retire_exits_0_without_a_server_and_76_against_one_that_predates_it() {
        let nowhere = std::env::temp_dir().join(format!("nr-none-{}/s", std::process::id()));
        assert_eq!(main(&["--when-idle".to_string()], &nowhere), 0);
        assert_eq!(retire_against_a_server_answering("{\"snapshot\":{}}\n"), 76);
        assert_eq!(retire_against_a_server_answering("RETIRING\n"), 0);
    }
}
