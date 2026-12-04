//! `nicely top`: a live view of the server (ratatui), fed by its WATCH stream. It shows what the server
//! sends and computes nothing the server already knows.
use crate::snapshot::{Line as Msg, Snapshot, TaskView, dur, share};
use ratatui::Frame;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style, Stylize};
use ratatui::text::Line;
use ratatui::widgets::{Block, Clear, Paragraph, Row, Table, TableState};
use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::sync::mpsc;
use std::time::Duration;

const EVENTS: usize = 20;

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
    pub fn push_event(&mut self, e: &serde_json::Value) {
        if let Some(text) = event_text(e) {
            self.events.push_back((e["t"].as_u64().unwrap_or(0), text));
            while self.events.len() > EVENTS {
                self.events.pop_front();
            }
        }
    }

    /// Running tasks, then queued ones: what ↑/↓ moves over.
    fn ids(&self) -> Vec<u64> {
        self.snap.as_ref().map_or_else(Vec::new, |s| {
            s.running.iter().chain(&s.queue).map(|t| t.id).collect()
        })
    }

    fn step(&mut self, by: isize) {
        let ids = self.ids();
        if ids.is_empty() {
            return;
        }
        let at = self.selected.and_then(|s| ids.iter().position(|i| *i == s));
        let next = at.map_or(0, |i| {
            (i as isize + by).clamp(0, ids.len() as isize - 1) as usize
        });
        self.selected = Some(ids[next]);
    }

    fn task(&self, id: u64) -> Option<&TaskView> {
        let s = self.snap.as_ref()?;
        s.running.iter().chain(&s.queue).find(|t| t.id == id)
    }
}

fn event_text(e: &serde_json::Value) -> Option<String> {
    let s = |k: &str| e[k].as_str().unwrap_or("?").to_string();
    let n = |k: &str| e[k].as_u64().unwrap_or(0);
    let who = format!("{} › {}", s("run"), s("task"));
    Some(match e["ev"].as_str()? {
        "want" => format!("queued {who} ({} CPUs)", s("cpus")),
        "grant" if e["backfill"] == true => format!(
            "backfill {who} ({} CPU, {} MB) ahead of {}",
            n("cpus"),
            n("mem"),
            s("ahead_of_task")
        ),
        "grant" => format!(
            "grant {who} ({} CPU, {} MB) after {}",
            n("cpus"),
            n("mem"),
            dur(n("waited_ms") as f64 / 1000.0)
        ),
        "grant_end" if e["reclaimed"] == true => {
            format!("reclaim {who}: wrapper gone, grant taken back")
        }
        "grant_end" => format!("release {who} (peak {} MB)", n("peak_mb")),
        "oom" => format!(
            "OOM kill {who}: grant {} MB, peak {} MB",
            n("grant_mb"),
            n("peak_mb")
        ),
        "resize" => format!("backstop: CPU feedback, pool {} → {}", n("from"), n("to")),
        "mem_pressure" if e["on"] == true => {
            "backstop: memory pressure, no new memory grants".into()
        }
        "mem_pressure" => "backstop off: memory pressure over".into(),
        _ => return None,
    })
}

/// Two sizes in MB as "610/800M" or "2.1/3.0G".
fn sizes(a: u64, b: u64) -> String {
    if a.max(b) < 1000 {
        format!("{a}/{b}M")
    } else {
        format!("{:.1}/{:.1}G", a as f64 / 1000.0, b as f64 / 1000.0)
    }
}

fn clock(ms: u64) -> String {
    let t = (ms / 1000) as libc::time_t;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    unsafe { libc::localtime_r(&t, &mut tm) };
    format!("{:02}:{:02}:{:02}", tm.tm_hour, tm.tm_min, tm.tm_sec)
}

pub fn render(f: &mut Frame, app: &App) {
    let Some(snap) = app.snap.as_ref().filter(|_| app.down.is_none()) else {
        let why = app.down.as_deref().unwrap_or("connecting");
        let msg = vec![
            Line::from(format!("no nicely server at {}", app.sock)).bold(),
            Line::from(format!("{why}; retrying every 1 s · q quits")),
        ];
        let [_, mid, _] = Layout::vertical([
            Constraint::Fill(1),
            Constraint::Length(2),
            Constraint::Fill(1),
        ])
        .areas(f.area());
        f.render_widget(Paragraph::new(msg).centered(), mid);
        return;
    };
    let runs_h = snap.runs.len().clamp(1, 4) as u16 + 3; // borders and the column header
    let [hdr, runs, running, queue, events] = Layout::vertical([
        Constraint::Length(2),
        Constraint::Length(runs_h),
        Constraint::Fill(1),
        Constraint::Fill(1),
        Constraint::Length(5),
    ])
    .areas(f.area());

    // Header: CPUs, memory, load and pressure.
    let share = share(snap);
    let psi = snap
        .psi_cpu
        .map_or_else(String::new, |p| format!(" · psi cpu {p:.0}%"));
    let backstop = if snap.mem_backstop {
        " · MEMORY BACKSTOP"
    } else {
        ""
    };
    f.render_widget(
        Paragraph::new(vec![
            Line::from(format!(
                "{} · CPU {}/{}{share} · mem {:.1}/{:.1} GB",
                snap.sched,
                snap.used,
                snap.nominal,
                snap.mem_reserved as f64 / 1000.0,
                snap.mem_budget as f64 / 1000.0,
            ))
            .bold(),
            Line::from(format!(
                "load {:.1}{psi} · pressure {}{backstop} · {:.1} GB free · ↑↓ enter q",
                snap.load1,
                snap.pressure,
                snap.mem_avail as f64 / 1000.0
            )),
        ]),
        hdr,
    );

    let selected = |id: u64| app.selected == Some(id);
    let hl = Style::new().add_modifier(Modifier::REVERSED);
    let state = |rows: &[TaskView]| {
        TableState::default().with_selected(rows.iter().position(|t| selected(t.id)))
    };

    let rows = snap.runs.iter().map(|r| {
        Row::new([
            r.label.clone(),
            r.class.clone(),
            format!("{}/{}/{}", r.done, r.running, r.queued),
            r.eta_s.map_or("?".into(), dur),
        ])
    });
    f.render_widget(
        Table::new(
            rows,
            [
                Constraint::Fill(1),
                Constraint::Length(11),
                Constraint::Length(9),
                Constraint::Length(8),
            ],
        )
        .header(Row::new(["run", "class", "done/r/q", "ends ≥"]).dim())
        .block(Block::bordered().title(" Runs, oldest first ")),
        runs,
    );

    let rows = snap.running.iter().map(|t| {
        Row::new([
            format!("{} › {}", t.run, t.task),
            t.cores
                .map_or(t.cpus.to_string(), |c| format!("{c:.1}/{}", t.cpus)),
            sizes(t.peak_mb, t.mem as u64),
            format!("{}/{}", dur(t.elapsed_s), t.est_s.map_or("?".into(), dur)),
        ])
    });
    f.render_stateful_widget(
        Table::new(
            rows,
            [
                Constraint::Fill(1),
                Constraint::Length(8),
                Constraint::Length(10),
                Constraint::Length(13),
            ],
        )
        .header(Row::new(["run › task", "used/cpu", "peak/mem", "ran/expected"]).dim())
        .row_highlight_style(hl)
        .block(Block::bordered().title(format!(" Running ({}) ", snap.running.len()))),
        running,
        &mut state(&snap.running),
    );

    let head = snap.head.as_ref();
    let rows = snap.queue.iter().enumerate().map(|(i, t)| {
        let mark = if head.is_some_and(|h| h.id == t.id) {
            "▶".to_string()
        } else {
            (i + 1).to_string()
        };
        let mem = if t.want_mem >= 1000 {
            format!("{:.1}G", t.want_mem as f64 / 1000.0)
        } else {
            format!("{}M", t.want_mem)
        };
        Row::new([
            mark,
            format!("{} › {}", t.run, t.task),
            format!("{}c {mem}", t.want_cpus.split("..").last().unwrap_or("?")),
            t.blocked.clone().unwrap_or_default(),
            dur(t.elapsed_s),
        ])
    });
    let title = match head {
        Some(h) => match h.reservation_in_s {
            // Overdue: the running tasks it waits for have outrun their history.
            Some(r) if r < 0.5 => format!(" Queue ({}): head due now ", snap.queue.len()),
            Some(r) => format!(
                " Queue ({}): head reserved in {} ",
                snap.queue.len(),
                dur(r)
            ),
            None => format!(
                " Queue ({}): head has no reservation time yet ",
                snap.queue.len()
            ),
        },
        None => format!(" Queue ({}) ", snap.queue.len()),
    };
    f.render_stateful_widget(
        Table::new(
            rows,
            [
                Constraint::Length(3),
                Constraint::Fill(1),
                Constraint::Length(10),
                Constraint::Length(11),
                Constraint::Length(6),
            ],
        )
        .header(Row::new(["#", "run › task", "request", "blocked by", "waited"]).dim())
        .row_highlight_style(hl)
        .block(Block::bordered().title(title)),
        queue,
        &mut state(&snap.queue),
    );

    let shown = events.height.saturating_sub(2) as usize;
    let lines: Vec<Line> = app
        .events
        .iter()
        .skip(app.events.len().saturating_sub(shown))
        .map(|(t, text)| Line::from(format!("{} {text}", clock(*t))))
        .collect();
    f.render_widget(
        Paragraph::new(lines).block(Block::bordered().title(" Events ")),
        events,
    );

    if app.detail
        && let Some(t) = app.selected.and_then(|id| app.task(id))
    {
        detail(f, t);
    }
}

fn detail(f: &mut Frame, t: &TaskView) {
    let area = f.area();
    let w = area.width.min(76);
    let r = Rect::new(
        area.x + (area.width - w) / 2,
        area.y + 4,
        w,
        10.min(area.height),
    );
    let per = if t.mem_per_worker > 0 { "/worker" } else { "" };
    let mut lines = vec![
        Line::from(format!("{} › {} ({})", t.run, t.task, t.class)).bold(),
        Line::from(format!(
            "pid {} · pgid {} · memory by {} · history {}",
            t.pid.map_or("?".into(), |p| p.to_string()),
            t.pgid.map_or("?".into(), |p| p.to_string()),
            t.enforce.as_deref().unwrap_or("?"),
            t.hist_mb
                .map_or("none yet".into(), |m| format!("{m} MB{per}")),
        )),
        Line::from(format!(
            "asked {} CPUs, {} MB · granted {} CPUs, {} MB · peak {} MB",
            t.want_cpus, t.want_mem, t.cpus, t.mem, t.peak_mb
        )),
    ];
    let hist = t
        .hist_cores
        .map_or("no history".into(), |c| format!("history {c:.1} cores"));
    if t.cpus > 0 {
        lines.push(Line::from(format!(
            "running {} of {} expected",
            dur(t.elapsed_s),
            t.est_s.map_or("unknown".into(), dur)
        )));
        lines.push(Line::from(match t.cores {
            Some(c) => format!("using {c:.1} cores on average of {} · {hist}", t.cpus),
            None => format!("CPU use not measured yet · {hist}"),
        }));
    } else {
        lines.push(Line::from(format!(
            "waiting {} · blocked by {}",
            dur(t.elapsed_s),
            t.blocked.as_deref().unwrap_or("?")
        )));
        if let Some(why) = &t.why {
            lines.push(Line::from(why.clone()));
        }
    }
    if let Some(th) = &t.thread {
        lines.push(Line::from(format!("T3 thread {th}")));
    }
    f.render_widget(Clear, r);
    f.render_widget(
        Paragraph::new(lines)
            .wrap(ratatui::widgets::Wrap { trim: true })
            .block(Block::bordered().title(format!(" task {} · enter/esc closes ", t.id))),
        r,
    );
}

/// Reads the WATCH stream on a thread, reconnecting every second; draws every 250 ms or on a key.
pub fn main() -> i32 {
    let sock = crate::sock_path();
    let (tx, rx) = mpsc::channel::<Result<Msg, String>>();
    {
        let sock = sock.clone();
        std::thread::spawn(move || {
            loop {
                let why = match UnixStream::connect(&sock) {
                    Ok(mut s) => {
                        let _ = writeln!(s, "WATCH");
                        for line in BufReader::new(s).lines() {
                            let Ok(line) = line else { break };
                            if let Ok(m) = serde_json::from_str(&line)
                                && tx.send(Ok(m)).is_err()
                            {
                                return;
                            }
                        }
                        "the server closed the connection".to_string()
                    }
                    Err(e) => e.to_string(),
                };
                if tx.send(Err(why)).is_err() {
                    return;
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        });
    }
    let mut app = App {
        sock: sock.display().to_string(),
        down: Some("connecting".into()),
        ..Default::default()
    };
    let mut term = ratatui::init();
    let rc = loop {
        while let Ok(m) = rx.try_recv() {
            match m {
                Ok(Msg::Snapshot(s)) => {
                    app.snap = Some(*s);
                    app.down = None;
                }
                Ok(Msg::Event(e)) => app.push_event(&e),
                Err(why) => app.down = Some(why),
            }
        }
        if term.draw(|f| render(f, &app)).is_err() {
            break 1;
        }
        let Ok(true) = event::poll(Duration::from_millis(250)) else {
            continue;
        };
        let Ok(Event::Key(k)) = event::read() else {
            continue;
        };
        if k.kind != KeyEventKind::Press {
            continue;
        }
        match k.code {
            KeyCode::Char('q') => break 0,
            KeyCode::Char('c') if k.modifiers.contains(KeyModifiers::CONTROL) => break 0,
            KeyCode::Esc => app.detail = false,
            KeyCode::Up | KeyCode::Char('k') => app.step(-1),
            KeyCode::Down | KeyCode::Char('j') => app.step(1),
            KeyCode::Enter => app.detail = !app.detail && app.selected.is_some(),
            _ => {}
        }
    };
    ratatui::restore();
    rc
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{Head, RunView, TaskView};
    use ratatui::buffer::Buffer;
    use ratatui::style::Color;
    use ratatui::{Terminal, backend::TestBackend};

    /// The sizes the layout is checked at: a narrow pane, a classic terminal, a large one, a huge
    /// one, a short strip and a tiny split.
    const SIZES: [(u16, u16); 6] = [(60, 15), (80, 24), (120, 40), (200, 60), (80, 6), (40, 8)];

    fn screen(app: &App, w: u16, h: u16) -> Buffer {
        let mut t = Terminal::new(TestBackend::new(w, h)).unwrap();
        t.draw(|f| render(f, app)).unwrap();
        t.backend().buffer().clone()
    }

    fn text_at(app: &App, w: u16, h: u16) -> String {
        dump(&screen(app, w, h))
    }

    fn text(app: &App) -> String {
        text_at(app, 80, 24)
    }

    /// The style of the cell where `needle` first starts on screen.
    fn style_of(buf: &Buffer, needle: &str) -> Style {
        for y in 0..buf.area.height {
            let row: Vec<&str> = (0..buf.area.width).map(|x| buf[(x, y)].symbol()).collect();
            let line = row.concat();
            if let Some(byte) = line.find(needle) {
                // Cells are one column each here (no wide characters on screen).
                let x = line[..byte].chars().count() as u16;
                return buf[(x, y)].style();
            }
        }
        panic!("{needle:?} not on screen:\n{}", dump(buf));
    }

    fn task(id: u64, run: &str, task: &str) -> TaskView {
        TaskView {
            id,
            group: run.into(),
            run: run.into(),
            task: task.into(),
            class: "gate".into(),
            want_cpus: "6..6".into(),
            ..Default::default()
        }
    }

    fn run(label: &str, done: usize, running: usize, queued: usize, eta: Option<f64>) -> RunView {
        RunView {
            group: label.into(),
            label: label.into(),
            class: "gate".into(),
            done,
            running,
            queued,
            eta_s: eta,
            ..Default::default()
        }
    }

    fn fixture() -> App {
        let mut e2e = task(11, "fix-login", "web:e2e");
        (e2e.cpus, e2e.mem, e2e.peak_mb, e2e.elapsed_s, e2e.est_s) =
            (6, 3000, 2140, 95.0, Some(240.0));
        (e2e.pid, e2e.pgid, e2e.enforce, e2e.hist_mb) =
            (Some(4242), Some(4243), Some("watchdog".into()), Some(500));
        (e2e.cpu_ms, e2e.cores, e2e.hist_cores) = (Some(199_500), Some(2.1), Some(2.5));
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
        head.start_in_s = Some(42.0);
        let mut behind = task(14, "fix-auth", "web:vitest");
        (behind.elapsed_s, behind.blocked, behind.why) = (
            18.0,
            Some("reservation".into()),
            Some("would end 80 s after the head's reservation".into()),
        );
        (behind.start_in_s, behind.start_at_least) = (Some(42.0), true);
        let mut app = App {
            sock: "/run/user/1000/nicely.sock".into(),
            snap: Some(Snapshot {
                schema: 1,
                t: 1_000_000,
                sched: "group".into(),
                nominal: 24,
                pool: 13,
                outside: 11.2,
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
        app.push_event(&serde_json::json!({"t": 999_800, "ev": "resize", "from": 24, "to": 13}));
        app
    }

    fn snap(app: &mut App) -> &mut Snapshot {
        app.snap.as_mut().unwrap()
    }

    #[test]
    fn renders_every_panel_in_80x24() {
        let s = text(&fixture());
        for want in [
            "19/13 granted",    // CPUs granted of the governed share
            "of 24",            // the machine's cores
            "outside 11.2",     // the feedback loop's outside load
            "6.1/9.0G",         // memory reserved / budget
            "14.2G free",       //
            "load 12.3",        //
            "fix-login",        // a run
            "4/1/1",            // done / running / queued
            "2/1/1",            // the second run, also visible
            "≥3m05s",           // its expected finish
            "web:e2e",          //
            "2.1/3.0G",         // peak vs grant
            "1m35s/4m00s",      // ran / expected
            "2m25s",            // left
            "api:test",         //
            "cpu",              // what it's blocked by
            "reservation",      //
            "reserved in 42s",  // the head's reservation
            "backfill",         //
            "ahead of api:test", //
            "OOM",              //
            "712",              //
            "backstop",         //
        ] {
            assert!(s.contains(want), "{want:?} missing from\n{s}");
        }
        assert!(s.lines().count() <= 24);
    }

    #[test]
    fn every_size_shows_the_load_what_runs_and_what_waits() {
        for (w, h) in SIZES {
            let s = text_at(&fixture(), w, h);
            for want in ["CPU", "19/13", "6.1/9.0G", "web:e2e", "api:test"] {
                assert!(s.contains(want), "{w}x{h}: {want:?} missing from\n{s}");
            }
        }
        for (w, h) in [(60, 15), (80, 24), (120, 40), (200, 60)] {
            let s = text_at(&fixture(), w, h);
            for want in ["Runs", "Running", "Queue", "fix-login", "api:lint", "web:vitest"] {
                assert!(s.contains(want), "{w}x{h}: {want:?} missing from\n{s}");
            }
        }
        for (w, h) in [(80, 24), (120, 40), (200, 60)] {
            let s = text_at(&fixture(), w, h);
            for want in ["Events", "OOM", "ahead of api:test", "reservation"] {
                assert!(s.contains(want), "{w}x{h}: {want:?} missing from\n{s}");
            }
        }
    }

    #[test]
    fn a_wide_screen_says_why_a_task_waits_and_when_it_starts() {
        let s = text_at(&fixture(), 120, 40);
        assert!(s.contains("needs 8 CPUs, 3 free"), "{s}");
        assert!(s.contains("~42s") && s.contains("≥42s"), "when each starts: {s}");
        assert!(s.contains("nicely") && s.contains("group"), "a title line: {s}");
        assert!(s.contains("q quit"), "key hints: {s}");
    }

    #[test]
    fn a_short_strip_keeps_the_header_running_and_queue() {
        let s = text_at(&fixture(), 80, 6);
        assert!(s.contains("web:e2e") && s.contains("api:test"), "{s}");
        assert!(!s.contains("Events"), "events go first:\n{s}");
    }

    #[test]
    fn columns_sit_next_to_the_names_not_at_the_far_edge() {
        let s = text_at(&fixture(), 200, 60);
        let line = s.lines().find(|l| l.contains("web:e2e")).unwrap();
        let after_name = line.find("web:e2e").unwrap() + "web:e2e".len();
        let peak = line.find("2.1/3.0G").unwrap();
        assert!(peak - after_name < 30, "a gap between name and figures:\n{s}");
    }

    #[test]
    fn spare_rows_go_to_the_section_with_the_most_to_show() {
        // (least, most) rows per section, in priority order.
        let need = [(2, 6), (1, 1), (2, 9)];
        assert_eq!(plan(30, &need), [6, 1, 9], "all of it fits");
        assert_eq!(plan(10, &need), [3, 1, 6], "the longest list gets most");
        assert_eq!(plan(4, &need), [2, 1, 1], "the last gets what's left");
        assert_eq!(plan(2, &need), [2, 0, 0], "then nothing");
    }

    #[test]
    fn many_running_tasks_take_the_room_an_empty_queue_leaves() {
        let mut app = fixture();
        let s = snap(&mut app);
        s.queue.clear();
        s.head = None;
        for i in 0..12 {
            let mut t = task(100 + i, "fix-login", &format!("pkg{i}:test"));
            (t.cpus, t.mem, t.elapsed_s) = (1, 100, 1.0);
            s.running.push(t);
        }
        let out = text_at(&app, 80, 24);
        assert!(out.contains("pkg11:test"), "every running task shown:\n{out}");
        assert_eq!(
            out.lines().filter(|l| l.contains("Queue")).count(),
            1,
            "{out}"
        );
        assert!(out.contains("empty"), "an empty queue says so in one line:\n{out}");
    }

    #[test]
    fn columns_drop_by_rank_as_width_runs_out() {
        let cols = [
            Col::new("task", 20).shrink(8),
            Col::new("run", 12).drop(2),
            Col::new("cpu", 3),
            Col::new("bar", 10).drop(3).grow(30),
        ];
        assert_eq!(fit(&cols, 80), [Some(20), Some(12), Some(3), Some(30)]);
        assert_eq!(fit(&cols, 30), [Some(13), Some(12), Some(3), None]);
        assert_eq!(fit(&cols, 15), [Some(11), None, Some(3), None]);
    }

    #[test]
    fn long_names_end_in_an_ellipsis() {
        assert_eq!(clip("platform-frontend-next:ci", 10), "platform-…");
        assert_eq!(clip("short", 10), "short");
        let mut app = fixture();
        snap(&mut app).running[0].task = "platform-frontend-next:ci-integration-suite".into();
        let s = text_at(&app, 60, 15);
        assert!(s.contains('…'), "{s}");
    }

    #[test]
    fn runs_with_the_same_label_are_told_apart() {
        let mut app = fixture();
        let s = snap(&mut app);
        let mut a = run("t3/wrap-moon-tasks", 1, 0, 0, None);
        let mut b = a.clone();
        (a.group, b.group) = ("17562".into(), "20811".into());
        s.runs = vec![a, b];
        let out = text_at(&app, 80, 24);
        assert!(out.contains("17562") && out.contains("20811"), "{out}");
    }

    #[test]
    fn unknowns_show_a_dash_not_a_question_mark() {
        for (w, h) in SIZES {
            let s = text_at(&fixture(), w, h);
            assert!(!s.contains('?'), "{w}x{h}:\n{s}");
        }
        assert!(text_at(&fixture(), 120, 40).contains('—'));
    }

    #[test]
    fn colour_marks_what_matters() {
        let mut app = fixture();
        snap(&mut app).running[1].peak_mb = 790; // 790 of 800 MB: close to its grant
        snap(&mut app).running[0].elapsed_s = 230.0; // 10 s of 240 left
        let buf = screen(&app, 120, 40);
        assert_eq!(style_of(&buf, "OOM").fg, Some(Color::Red));
        assert_eq!(style_of(&buf, "790/800M").fg, Some(Color::Red));
        assert_eq!(style_of(&buf, "10s").fg, Some(Color::Green), "about to finish");
        assert_eq!(style_of(&buf, "▶").fg, Some(Color::Cyan), "the queue's head");
        assert!(style_of(&buf, "api:test").add_modifier.contains(Modifier::BOLD));
        // Only the terminal's named colours, so its theme (light or dark) picks the shades.
        for y in 0..buf.area.height {
            for x in 0..buf.area.width {
                let st = buf[(x, y)].style();
                for c in [st.fg, st.bg].into_iter().flatten() {
                    assert!(
                        !matches!(
                            c,
                            Color::Rgb(..) | Color::Indexed(_) | Color::White | Color::Black
                        ),
                        "{c:?} at {x},{y}"
                    );
                }
            }
        }
    }

    #[test]
    fn the_memory_backstop_is_loud() {
        let mut app = fixture();
        snap(&mut app).mem_backstop = true;
        for (w, h) in SIZES {
            let buf = screen(&app, w, h);
            assert_eq!(style_of(&buf, "BACKSTOP").fg, Some(Color::Red), "{w}x{h}");
        }
    }

    #[test]
    fn an_overdue_reservation_says_due_now() {
        let mut app = fixture();
        snap(&mut app).head.as_mut().unwrap().reservation_in_s = Some(0.0);
        let s = text(&app);
        assert!(s.contains("head due now"), "{s}");
    }

    #[test]
    fn enter_shows_the_selected_tasks_detail() {
        let mut app = fixture();
        (app.selected, app.detail) = (Some(11), true);
        for (w, h) in SIZES {
            let s = text_at(&app, w, h);
            assert!(s.contains("pid 4242"), "{w}x{h}: {s}");
        }
        let s = text(&app);
        for want in [
            "pid 4242",
            "pgid 4243",
            "watchdog",
            "history 500 MB",
            "using 2.1 cores on average",
            "history 2.5 cores",
        ] {
            assert!(s.contains(want), "{want:?} missing from\n{s}");
        }
    }

    #[test]
    fn without_a_server_it_says_so_and_retries() {
        let app = App {
            sock: "/tmp/x/nicely.sock".into(),
            down: Some("connection refused".into()),
            ..Default::default()
        };
        let s = text(&app);
        assert!(s.contains("no nicely server at /tmp/x/nicely.sock"), "{s}");
        assert!(s.contains("retrying"), "{s}");
    }
}
