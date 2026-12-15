//! The per-user config file, `$XDG_CONFIG_HOME/nicely/config.toml`: with NICELY unset, `govern =
//! true` turns governing on, and `serve` gives the arguments of the server a wrapper starts. So a
//! shell that never loaded NICELY (an agent's) still governs.
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

const NICELY: &str = env!("CARGO_BIN_EXE_nicely");
/// The fixed machine every server here runs on (test-only), so no verdict depends on the host.
const MACHINE: &str = "cpus=8,mem_avail=16000";

/// A runtime, state and config dir with the given config file and no server. Kills whatever
/// server a test started there.
struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str, config: &str) -> Dir {
        let d = PathBuf::from("/tmp").join(format!("nc-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(d.join("cfg/nicely")).unwrap();
        fs::write(d.join("cfg/nicely/config.toml"), config).unwrap();
        Dir(d)
    }

    fn config(&self) -> String {
        self.0.join("cfg/nicely/config.toml").display().to_string()
    }

    /// nicely as a shell without NICELY or NICELY_SERVE_ARGS runs it.
    fn cmd(&self, args: &[&str]) -> Command {
        let mut c = Command::new(NICELY);
        c.args(args)
            .env_remove("NICELY")
            .env_remove("NICELY_SERVE_ARGS")
            .env_remove("NICELY_SUPERVISED")
            .env("XDG_CONFIG_HOME", self.0.join("cfg"))
            .env("HOME", &self.0)
            .env("NICELY_SOCK", self.0.join("s"))
            .env("XDG_RUNTIME_DIR", &self.0)
            .env("XDG_STATE_HOME", &self.0)
            .env("NICELY_CGROUP", "0")
            .env("NICELY_TEST_MACHINE", MACHINE)
            .env_remove("NICELY_PARENT")
            .env_remove("NICELY_GROUP")
            .env_remove("NICELY_CLASS")
            .current_dir(&self.0);
        c
    }

    /// A server the test starts itself, listening once this returns.
    fn serve(&self, args: &[&str]) -> Child {
        let mut c = self.cmd(&["serve"]);
        let mut server = c.args(args).stderr(Stdio::piped()).spawn().unwrap();
        let t = Instant::now();
        while !self.0.join("s").exists() {
            if server.try_wait().unwrap().is_some() {
                let out = server.wait_with_output().unwrap();
                panic!(
                    "server exited before listening: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
            assert!(
                t.elapsed() < Duration::from_secs(30),
                "hang guard: no socket"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        server
    }

    /// The pid of the server holding this socket's lock, if one started.
    fn server_pid(&self) -> Option<i32> {
        fs::read_to_string(self.0.join("s.lock"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    /// `echo {cpus}` under `--cpus 1..8`: the server's grant when governed, 8 (the machine) when off.
    fn width(&self, c: &mut Command) -> (String, String) {
        let out = c
            .args(["--cpus", "1..8", "--", "sh", "-c", "echo {cpus}"])
            .output()
            .unwrap();
        ok(&out);
        (
            String::from_utf8_lossy(&out.stdout).trim().to_string(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        if let Some(pid) = self.server_pid() {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn ok(out: &Output) {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn govern_true_with_nicely_unset_asks_the_server() {
    // Unknown keys and tables are for later versions: ignored, without a word.
    let d = Dir::new(
        "on",
        "govern = true\nlater = 1\n\n[later_table]\nk = \"v\"\n",
    );
    let mut server = d.serve(&["--pool", "2"]);
    let (width, err) = d.width(&mut d.cmd(&[]));
    assert_eq!(width, "2", "granted by the server's pool of 2: {err}");
    assert_eq!(err, "");
    let _ = server.kill();
    let _ = server.wait();
}

#[test]
fn nicely_set_to_anything_but_1_overrides_govern_true() {
    let d = Dir::new("env-off", "govern = true\n");
    for v in ["0", "", "yes"] {
        let (width, err) = d.width(d.cmd(&[]).env("NICELY", v));
        assert_eq!(width, "8", "NICELY={v:?}: off, at the top of the range");
        assert_eq!(err, "", "NICELY={v:?}: silent");
    }
    assert_eq!(d.server_pid(), None, "no server was started");
}

#[test]
fn govern_false_or_no_govern_is_off() {
    for config in ["govern = false\n", "serve = \"--pool 3\"\n", ""] {
        let d = Dir::new("file-off", config);
        let (width, err) = d.width(&mut d.cmd(&[]));
        assert_eq!(width, "8", "{config:?}");
        assert_eq!(err, "", "{config:?}");
        assert_eq!(d.server_pid(), None, "{config:?}: no server was started");
    }
}

#[test]
fn a_malformed_file_warns_once_and_runs_ungoverned() {
    for (config, line) in [
        ("govern = tru\nserve = \"--pool 3\"\n", "line 1"),
        ("govern = true\nserve = [\"--pool\", \"2\"]\n", "line 2"),
    ] {
        let d = Dir::new("bad", config);
        let (width, err) = d.width(&mut d.cmd(&[]));
        assert_eq!(width, "8", "ungoverned: {err}");
        assert_eq!(err.lines().count(), 1, "one warning: {err}");
        assert!(err.contains(&d.config()), "names the file: {err}");
        assert!(err.contains(line), "says where: {err}");
        assert_eq!(d.server_pid(), None, "no server was started");

        let (width, err) = d.width(d.cmd(&[]).env("NICELY", "0"));
        assert_eq!((width.as_str(), err.as_str()), ("8", ""));
        // With config.toml taking precedence for `serve =`, starting a server reads the file,
        // warns once about the syntax error, and falls back to NICELY_SERVE_ARGS.
        let (width, err) = d.width(
            d.cmd(&[])
                .env("NICELY", "1")
                .env("NICELY_SERVE_ARGS", "--pool 2")
                .env("NICELY_SUPERVISED", "0"),
        );
        assert_eq!(width.as_str(), "2", "{err}");
        assert_eq!(err.lines().count(), 1, "one warning: {err}");
        assert!(err.contains(&d.config()), "names the file: {err}");
        assert!(err.contains(line), "says where: {err}");
    }
}

#[test]
fn config_serve_beats_nicely_serve_args_and_warns_once_when_different() {
    for args in ["--pool 2", ""] {
        let d = Dir::new("serve-cfg", "govern = true\nserve = \"--pool 3\"\n");
        let (granted, err) = d.width(d.cmd(&[]).env("NICELY_SERVE_ARGS", args));
        assert_eq!(
            granted, "3",
            "config.toml serve = wins over {args:?}: {err}"
        );
        assert_eq!(err.lines().count(), 1, "one warning on start: {err}");
        assert!(err.contains("NICELY_SERVE_ARGS"), "{err}");
        assert!(err.contains(&d.config()), "names the file: {err}");
        assert!(d.server_pid().is_some(), "the wrapper was governed");

        // Second wrapper call against the already-running server stays silent.
        // Use a distinct key so default `--sched group` does not apply call #1's learned CPU cap.
        let (granted2, err2) = d.width(d.cmd(&["--key", "second"]).env("NICELY_SERVE_ARGS", args));
        assert_eq!(granted2, "3", "{err2}");
        assert!(err2.is_empty(), "no warning after start: {err2}");
    }

    // Identical after whitespace splitting: silent even on start.
    let d = Dir::new("serve-eq", "govern = true\nserve = \"--pool 3\"\n");
    let (granted, err) = d.width(d.cmd(&[]).env("NICELY_SERVE_ARGS", "  --pool\t3  "));
    assert_eq!(granted, "3", "{err}");
    assert!(err.is_empty(), "equal args must not warn: {err}");
}

/// End to end, from the file alone: no NICELY, no NICELY_SERVE_ARGS. The wrapper starts a server
/// with the file's `serve` arguments, the task is granted by it, and the server outlives it.
#[test]
fn the_config_file_alone_starts_a_server_with_its_args_and_the_task_is_granted() {
    let d = Dir::new(
        "e2e",
        "govern = true\nserve = \"--pool 3 --sched group --idle-exit 0\"\n",
    );
    let (width, err) = d.width(&mut d.cmd(&[]));
    assert!(!err.contains("ungoverned"), "{err}");
    assert_eq!(
        width, "3",
        "granted by a server whose pool came from `serve`"
    );
    let pid = d.server_pid().expect("the wrapper started a server");
    assert_eq!(
        unsafe { libc::kill(pid, 0) },
        0,
        "the server outlived the wrapper"
    );
    let st = d.cmd(&["status", "--json"]).output().unwrap();
    ok(&st);
    let snap: serde_json::Value = serde_json::from_slice(&st.stdout).unwrap();
    assert_eq!(snap["cpus_pool"], 3);
}

/// `nicely status` says whether this shell's wrappers govern, and what decided it.
#[test]
fn status_reports_where_governing_comes_from() {
    let d = Dir::new("status", "govern = true\n");
    let mut server = d.serve(&["--pool", "2"]);
    let path = d.config();
    let run = |nicely: Option<&str>, args: &[&str]| {
        let mut c = d.cmd(args);
        if let Some(v) = nicely {
            c.env("NICELY", v);
        }
        let out = c.output().unwrap();
        ok(&out);
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    for (nicely, on, from, line) in [
        (
            None,
            true,
            "config",
            format!("governing: on (govern in {path})"),
        ),
        (Some("0"), false, "env", "governing: off (NICELY=0)".into()),
        (Some("1"), true, "env", "governing: on (NICELY=1)".into()),
    ] {
        let snap: serde_json::Value =
            serde_json::from_str(&run(nicely, &["status", "--json"])).unwrap();
        assert_eq!(
            snap["governing"],
            serde_json::json!({"on": on, "from": from}),
            "NICELY={nicely:?}"
        );
        let text = run(nicely, &["status"]);
        assert_eq!(text.lines().last(), Some(line.as_str()), "{text}");
    }
    let governing = || {
        let snap: serde_json::Value =
            serde_json::from_str(&run(None, &["status", "--json"])).unwrap();
        snap["governing"].clone()
    };
    fs::write(&path, "govern = false\n").unwrap();
    assert_eq!(
        governing(),
        serde_json::json!({"on": false, "from": "config"})
    );
    fs::remove_file(&path).unwrap();
    assert_eq!(
        governing(),
        serde_json::json!({"on": false, "from": "default"})
    );
    let text = run(None, &["status"]);
    assert!(
        text.lines().any(|l| l == "governing: off (default)"),
        "{text}"
    );
    let _ = server.kill();
    let _ = server.wait();
}

fn read_server_start_record(dir: &Dir) -> serde_json::Value {
    let state_dir = dir.0.join("nicely");
    let mut event_files: Vec<PathBuf> = fs::read_dir(&state_dir)
        .unwrap_or_else(|e| panic!("read {}: {e}", state_dir.display()))
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("events-") && n.ends_with(".jsonl"))
        })
        .collect();
    event_files.sort();
    assert!(
        !event_files.is_empty(),
        "expected events-*.jsonl in {}",
        state_dir.display()
    );
    let content = fs::read_to_string(&event_files[0]).unwrap();
    for line in content.lines() {
        let val: serde_json::Value = serde_json::from_str(line).unwrap();
        if val.get("kind").and_then(|k| k.as_str()) == Some("server_start") {
            return val;
        }
    }
    panic!(
        "no server_start record found in {}",
        event_files[0].display()
    );
}

#[test]
fn serve_validates_daemon_cgroups_and_warns_once_per_bad_entry() {
    let d = Dir::new(
        "daemon-cgroups-bad",
        "daemon_cgroups = [\"../escape\", \"user.slice/**/docker.service\", \"system.slice/docker.service\", \"/system.slice/docker.service\", \"user.slice/docker-*.scope\"]\n",
    );
    let mut server = d.serve(&["--pool", "2"]);
    // Server runs normally and grants work despite invalid/duplicate entries.
    let (width, err) = d.width(d.cmd(&[]).env("NICELY", "1"));
    assert_eq!(width, "2", "server must still grant work: {err}");
    assert!(
        err.is_empty(),
        "wrapper must not emit config warnings: {err}"
    );

    let _ = server.kill();
    let out = server.wait_with_output().unwrap();
    let srv_err = String::from_utf8_lossy(&out.stderr);
    let bad_lines: Vec<&str> = srv_err
        .lines()
        .filter(|l| l.contains("daemon_cgroups"))
        .collect();
    assert_eq!(
        bad_lines.len(),
        3,
        "expected exactly one warning per invalid/duplicate entry:\n{srv_err}"
    );
    assert!(
        bad_lines[0].contains("../escape") && bad_lines[0].contains(&d.config()),
        "{bad_lines:?}"
    );
    assert!(
        bad_lines[1].contains("user.slice/**/docker.service") && bad_lines[1].contains("**"),
        "{bad_lines:?}"
    );
    assert!(
        bad_lines[2].contains("duplicate") && bad_lines[2].contains("/system.slice/docker.service"),
        "{bad_lines:?}"
    );

    // server_start in events-*.jsonl records the normalized, deduplicated patterns.
    let ss_cfg = read_server_start_record(&d);
    assert_eq!(
        ss_cfg.get("daemon_cgroups"),
        Some(&serde_json::json!([
            "system.slice/docker.service",
            "user.slice/docker-*.scope"
        ]))
    );

    // Explicitly empty `daemon_cgroups = []` records `[]` in server_start.
    let d_empty = Dir::new("daemon-cgroups-empty", "daemon_cgroups = []\n");
    let mut s_empty = d_empty.serve(&["--pool", "2"]);
    let (w_empty, err_empty) = d_empty.width(d_empty.cmd(&[]).env("NICELY", "1"));
    assert_eq!(w_empty, "2", "server must grant work: {err_empty}");
    let _ = s_empty.kill();
    let _ = s_empty.wait();
    let ss_empty = read_server_start_record(&d_empty);
    assert_eq!(ss_empty.get("daemon_cgroups"), Some(&serde_json::json!([])));

    // Default config (daemon_cgroups omitted) omits `daemon_cgroups` from server_start.
    let d_default = Dir::new("daemon-cgroups-default", "");
    let mut s_default = d_default.serve(&["--pool", "2"]);
    let (w_default, err_default) = d_default.width(d_default.cmd(&[]).env("NICELY", "1"));
    assert_eq!(w_default, "2", "server must grant work: {err_default}");
    let _ = s_default.kill();
    let _ = s_default.wait();
    let ss_default = read_server_start_record(&d_default);
    assert!(
        ss_default.get("daemon_cgroups").is_none(),
        "default config must omit daemon_cgroups from server_start: {ss_default}"
    );
}
