use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::Command;

use super::slice::{self, Gate, Registration, SliceLock};
use super::{
    kill_and_stop_slice, scope_launcher, server_scope, slice_cgroup, start_slice, user_bus,
};

pub(crate) struct RunSlice {
    name: String,
    gate: Option<Gate>,
    _lock: SliceLock,
}

impl RunSlice {
    pub(crate) fn start(server: &UnixStream) -> Result<Option<RunSlice>, String> {
        if !server_scope() {
            return Ok(None);
        }
        let name = format!("nicely_{}.slice", std::process::id());
        std::thread::spawn(slice::sweep_stale_slices);
        // Constraint: in a sandbox's pid namespace another wrapper on the host can have this pid and
        // hold this lock for as long as its task runs, so never wait for it.
        let Ok(Some(lock)) = SliceLock::take_if_free(&slice::lock_path(&name)) else {
            return Ok(None);
        };
        if !start_slice(&name, 0, 0, false) {
            return Ok(None);
        }
        let mut started = RunSlice {
            name,
            gate: None,
            _lock: lock,
        };
        match slice::register_slice(server, &started.name, &cgroup()) {
            Registration::Kept => {
                let gate = Gate::new().map_err(|e| format!("cannot make the launch gate ({e})"))?;
                started.gate = Some(gate);
                Ok(Some(started))
            }
            Registration::Refused => Ok(None),
            Registration::Lost => Err("the server went away before the command started".into()),
        }
    }

    pub(crate) fn command(&self, cmd: &[String]) -> Command {
        let unit = format!("nicely-{}", std::process::id());
        let scope_options = vec![format!("--slice={}", self.name)];
        let argv = scope_launcher(&unit, scope_options, self.gate.as_ref());
        let mut c = Command::new(&argv[0]);
        c.args(&argv[1..])
            .args(cmd)
            .env("DBUS_SESSION_BUS_ADDRESS", user_bus());
        if let Some(gate) = &self.gate {
            gate.pass_to(&mut c);
        }
        c
    }

    pub(crate) fn open_gate(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.open();
        }
    }
}

impl Drop for RunSlice {
    fn drop(&mut self) {
        kill_and_stop_slice(&self.name, &cgroup());
    }
}

fn cgroup() -> PathBuf {
    PathBuf::from(slice_cgroup(std::process::id() as i32))
}
