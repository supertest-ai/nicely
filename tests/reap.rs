//! The test reaper (`support/reap.rs`): a test killed outright leaves none of its fixtures running.
use std::fs;
use std::process::Stdio;
use std::thread::sleep;
use std::time::{Duration, Instant};

#[path = "support/reap.rs"]
mod reap;
#[path = "support/scrubbed.rs"]
mod scrubbed;

/// The environment variable naming the directory the fixture test writes its pids to. Only the
/// test below sets it.
const DIR_VAR: &str = "REAP_TEST_DIR";
const GUARD: Duration = Duration::from_secs(30);

/// Starts a fixture shaped like the suite's: a shell that loops until a file appears that no one
/// ever writes. It runs in a process group of its own, as nicely runs a wrapped command, under a
/// parent shell. The test then waits to be killed, giving up after GUARD.
#[test]
#[ignore = "run by a_killed_test_leaves_no_fixture_running"]
fn a_test_holding_a_fixture() {
    let Some(dir) = std::env::var_os(DIR_VAR) else {
        return;
    };
    let reaper = reap::Reaper::new();
    let mut fixture = reaper
        .adopt(&mut scrubbed::command("sh"))
        .args([
            "-c",
            "set -m; sh -c 'echo $$ > inner; while [ ! -e go ]; do sleep 0.02; done' & echo $$ > outer; wait",
        ])
        .current_dir(&dir)
        .spawn()
        .unwrap();
    sleep(GUARD);
    let _ = fixture.kill();
    let _ = fixture.wait();
}

#[test]
fn a_killed_test_leaves_no_fixture_running() {
    let dir = std::env::temp_dir().join(format!("nicely-reap-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let mut test = scrubbed::command(std::env::current_exe().unwrap())
        .args(["--exact", "a_test_holding_a_fixture", "--ignored"])
        .env(DIR_VAR, &dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let pid =
        |f: &str| -> Option<i32> { fs::read_to_string(dir.join(f)).ok()?.trim().parse().ok() };
    let t = Instant::now();
    let pids = loop {
        if let (Some(o), Some(i)) = (pid("outer"), pid("inner")) {
            break [o, i];
        }
        assert!(t.elapsed() < GUARD, "hang guard: the fixture never started");
        sleep(Duration::from_millis(20));
    };
    test.kill().unwrap(); // SIGKILL: no Drop, no unwinding
    test.wait().unwrap();
    let t = Instant::now();
    while let Some(p) = pids.iter().find(|&&p| unsafe { libc::kill(p, 0) } == 0) {
        if t.elapsed() > GUARD {
            for p in pids {
                unsafe { libc::kill(p, libc::SIGKILL) };
            }
            panic!("fixture {p} outlived its killed test");
        }
        sleep(Duration::from_millis(20));
    }
    let _ = fs::remove_dir_all(&dir);
}
