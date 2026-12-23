//! Every test builds its commands here, so none inherits the NICELY* variables of the host that
//! runs `cargo test`. A host that exports `NICELY_SUPERVISED=1` or its own `NICELY_SOCK` would
//! otherwise reach the servers and wrappers the tests start, and a direct `cargo test` would
//! differ from CI. A test that needs one of these variables sets it on the command itself.
use std::ffi::OsStr;
use std::process::Command;

pub fn command(program: impl AsRef<OsStr>) -> Command {
    let mut c = Command::new(program);
    for (key, _) in std::env::vars_os() {
        if key.as_encoded_bytes().starts_with(b"NICELY") {
            c.env_remove(key);
        }
    }
    c
}
