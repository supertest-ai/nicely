//! `lease top`: a live view of leased (ratatui), fed by its WATCH stream.
use crate::snapshot::Snapshot;
use ratatui::Frame;
use std::collections::VecDeque;

#[derive(Default)]
pub struct App {
    pub sock: String,
    pub snap: Option<Snapshot>,
    /// Newest last: (unix ms, text).
    pub events: VecDeque<(u64, String)>,
    /// The selected task (running or queued) and whether its detail is open.
    pub selected: Option<u64>,
    pub detail: bool,
    /// Why there is no snapshot (no server, lost connection).
    pub down: Option<String>,
}

impl App {
    pub fn push_event(&mut self, _e: &serde_json::Value) {}
}

pub fn render(_f: &mut Frame, _app: &App) {}

pub fn main() -> i32 {
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{Head, RunView, TaskView};
    use ratatui::{Terminal, backend::TestBackend};

    fn text(app: &App) -> String {
        let mut t = Terminal::new(TestBackend::new(80, 24)).unwrap();
        t.draw(|f| render(f, app)).unwrap();
        let buf = t.backend().buffer().clone();
        (0..buf.area.height)
            .map(|y| {
                (0..buf.area.width)
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
                    .trim_end()
                    .to_string()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn task(id: u64, run: &str, task: &str) -> TaskView {
        TaskView {
            id,
            run: run.into(),
            task: task.into(),
            class: "gate".into(),
            want_cpus: "6..6".into(),
            ..Default::default()
        }
    }

    fn fixture() -> App {
        let mut e2e = task(11, "fix-login", "web:e2e");
        (e2e.cpus, e2e.mem, e2e.peak_mb, e2e.elapsed_s, e2e.est_s) =
            (6, 3000, 2140, 95.0, Some(240.0));
        (e2e.pid, e2e.pgid, e2e.enforce, e2e.hist_mb) =
            (Some(4242), Some(4243), Some("watchdog".into()), Some(500));
        let mut lint = task(12, "fix-auth", "api:lint");
        (
            lint.cpus,
            lint.mem,
            lint.peak_mb,
            lint.elapsed_s,
            lint.est_s,
        ) = (1, 800, 610, 12.0, None);
        let mut head = task(13, "fix-login", "api:test");
        (head.elapsed_s, head.blocked, head.why) = (
            40.0,
            Some("cpu".into()),
            Some("needs 8 CPUs, 3 free".into()),
        );
        let mut behind = task(14, "fix-auth", "web:vitest");
        (behind.elapsed_s, behind.blocked, behind.why) = (
            18.0,
            Some("reservation".into()),
            Some("would end 80 s after the head's reservation".into()),
        );
        let run = |label: &str, done, running, queued, eta| RunView {
            group: label.into(),
            label: label.into(),
            class: "gate".into(),
            done,
            running,
            queued,
            eta_s: eta,
            ..Default::default()
        };
        let mut app = App {
            sock: "/run/user/1000/lease.sock".into(),
            snap: Some(Snapshot {
                t: 1_000_000,
                sched: "group".into(),
                nominal: 24,
                pool: 22,
                used: 19,
                mem_budget: 9000,
                mem_reserved: 6100,
                mem_avail: 14200,
                load1: 12.3,
                psi_cpu: Some(4.0),
                pressure: "psi 0%".into(),
                mem_backstop: false,
                head: Some(Head {
                    id: 13,
                    reservation_in_s: Some(42.0),
                }),
                runs: vec![
                    run("fix-login", 4, 1, 1, Some(185.0)),
                    run("fix-auth", 2, 1, 1, None),
                ],
                running: vec![e2e, lint],
                queue: vec![head, behind],
            }),
            ..Default::default()
        };
        app.push_event(
            &serde_json::json!({"t": 999_000, "ev": "grant", "id": 12, "run": "fix-auth",
            "task": "api:lint", "cpus": 1, "mem": 800, "backfill": true, "ahead_of": 13,
            "ahead_of_task": "api:test"}),
        );
        app.push_event(
            &serde_json::json!({"t": 999_500, "ev": "oom", "id": 9, "run": "fix-auth",
            "task": "web:build", "grant_mb": 300, "peak_mb": 712}),
        );
        app.push_event(&serde_json::json!({"t": 999_800, "ev": "resize", "from": 24, "to": 22}));
        app
    }

    #[test]
    fn renders_every_panel_in_80x24() {
        let s = text(&fixture());
        for want in [
            "19/24",            // CPUs used of nominal
            "pool 22",          // shrunk by the feedback loop
            "6.1/9.0 GB",       // memory reserved / budget
            "load 12.3",        //
            "fix-login", // a run
            "4/1/1",            // done / running / queued
            "3m05s",            // its expected finish
            "web:e2e",
            "2.1/3.0G", // peak vs grant
            "1m35s/4m00s",
            "api:test",
            "cpu",
            "reservation",
            "reserved in 42s", // the head's reservation
            "backfill",
            "ahead of api:test",
            "OOM",
            "712",
            "backstop",
        ] {
            assert!(s.contains(want), "{want:?} missing from\n{s}");
        }
        assert!(s.lines().count() <= 24);
    }

    #[test]
    fn enter_shows_the_selected_tasks_detail() {
        let mut app = fixture();
        (app.selected, app.detail) = (Some(11), true);
        let s = text(&app);
        for want in ["pid 4242", "pgid 4243", "watchdog", "history 500 MB"] {
            assert!(s.contains(want), "{want:?} missing from\n{s}");
        }
    }

    #[test]
    fn without_a_server_it_says_so_and_retries() {
        let app = App {
            sock: "/tmp/x/lease.sock".into(),
            down: Some("connection refused".into()),
            ..Default::default()
        };
        let s = text(&app);
        assert!(s.contains("no lease server at /tmp/x/lease.sock"), "{s}");
        assert!(s.contains("retrying"), "{s}");
    }
}
