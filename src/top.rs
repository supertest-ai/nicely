//! `nicely top`: a live view of the server (ratatui), fed by its WATCH stream. It shows what the server
//! sends and computes nothing the server already knows.
//!
//! The layout adapts to the terminal: a header of machine load (CPU and memory bars), then runs,
//! running tasks, the queue and recent events. Each section gets at least one row when it fits,
//! spare rows fill `Running` first, then whichever of `Runs`/`Queue` has the most still hidden,
//! and `Events` takes whatever is left; `1`–`4` toggle individual panes (`0` restores all), `e`
//! cycles `Events` (wide → narrow → hidden), `Tab` moves pane focus, and `z` zooms the focused
//! pane to full screen.
//! Columns drop by rank as width runs out, and a small pane gets a one-line header and no column
//! headers. Colours are the terminal's named ones, so its own theme (light or dark) picks the
//! shades.
use crate::snapshot::{Line as Msg, Snapshot, TaskView, dur, start_text};
use ratatui::Frame;
use ratatui::buffer::Buffer;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Cell, Clear, Paragraph, Row, Table, TableState, Wrap};
use std::collections::VecDeque;
use std::io::{BufRead, BufReader, IsTerminal, Write};
use std::os::unix::net::UnixStream;
use std::sync::mpsc;
use std::time::Duration;

/// Events kept: enough to fill a tall pane.
const EVENTS: usize = 100;

/// Governed work, the outside load on the machine, and good / caution / danger.
const OURS: Color = Color::Cyan;
const OUTSIDE: Color = Color::Yellow;
const GOOD: Color = Color::Green;
const WARN: Color = Color::Yellow;
const BAD: Color = Color::Red;

/// Width/visibility state for the Events pane, cycled with `e`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EventsMode {
    #[default]
    Wide,
    Narrow,
    Hidden,
}

impl EventsMode {
    fn next(self) -> Self {
        match self {
            Self::Wide => Self::Narrow,
            Self::Narrow => Self::Hidden,
            Self::Hidden => Self::Wide,
        }
    }
}

#[derive(Default)]
pub struct App {
    pub sock: String,
    pub version: String,
    pub host: Option<String>,
    pub server_version: Option<String>,
    pub server_pid: Option<i32>,
    pub snap: Option<Snapshot>,
    /// Newest last: (unix ms, kind, text).
    pub events: VecDeque<(u64, &'static str, String)>,
    /// The selected task (running or queued) and whether its detail is open.
    pub selected: Option<u64>,
    pub detail: bool,
    /// Non-Events panes hidden by the user (indexed by `Sec as usize`; Events uses `events_mode`).
    pub hidden: [bool; 3],
    /// Events pane layout mode (wide, narrow, or hidden).
    pub events_mode: EventsMode,
    /// Currently focused pane (marked in its title; target of `z` zoom).
    pub focused: Sec,
    /// Whether the focused pane is zoomed to fill the body.
    pub zoomed: bool,
    /// Why there is no snapshot (no server, lost connection).
    pub down: Option<String>,
}

impl App {
    pub fn push_event(&mut self, e: &serde_json::Value) {
        if let Some((kind, text)) = event_text(e) {
            self.events
                .push_back((e["t"].as_u64().unwrap_or(0), kind, text));
            while self.events.len() > EVENTS {
                self.events.pop_front();
            }
        }
    }

    fn is_hidden(&self, s: Sec) -> bool {
        match s {
            Sec::Events => self.events_mode == EventsMode::Hidden,
            _ => self.hidden[s as usize],
        }
    }

    fn is_visible(&self, s: Sec) -> bool {
        if self.zoomed {
            self.focused == s && !self.is_hidden(s)
        } else {
            !self.is_hidden(s)
        }
    }

    fn drop_invisible_selection(&mut self) {
        if self.selected.is_some_and(|id| !self.ids().contains(&id)) {
            (self.selected, self.detail) = (None, false);
        }
    }

    fn reconcile_focus(&mut self, newly_shown: Option<Sec>) {
        if let Some(s) = newly_shown
            && !self.is_hidden(s)
        {
            self.focused = s;
            return;
        }
        if self.is_hidden(self.focused) {
            self.zoomed = false;
            let start = self.focused as usize;
            if let Some(next) = (1..=Sec::ALL.len())
                .map(|step| Sec::ALL[(start + step) % Sec::ALL.len()])
                .find(|&s| !self.is_hidden(s))
            {
                self.focused = next;
            }
        }
    }

    fn toggle(&mut self, s: Sec) {
        let was_all_hidden = Sec::ALL.into_iter().all(|sec| self.is_hidden(sec));
        if s == Sec::Events {
            self.events_mode = if self.is_hidden(Sec::Events) {
                EventsMode::Wide
            } else {
                EventsMode::Hidden
            };
        } else {
            self.hidden[s as usize] = !self.hidden[s as usize];
        }
        self.reconcile_focus(was_all_hidden.then_some(s));
        self.drop_invisible_selection();
    }

    fn cycle_events(&mut self) {
        let was_all_hidden = Sec::ALL.into_iter().all(|sec| self.is_hidden(sec));
        self.events_mode = self.events_mode.next();
        self.reconcile_focus(was_all_hidden.then_some(Sec::Events));
        self.drop_invisible_selection();
    }

    fn focus_step(&mut self, dir: isize) {
        let len = Sec::ALL.len() as isize;
        let start = self.focused as isize;
        for step in 1..=len {
            let idx = (start + dir * step).rem_euclid(len) as usize;
            let candidate = Sec::ALL[idx];
            if !self.is_hidden(candidate) {
                self.focused = candidate;
                self.drop_invisible_selection();
                return;
            }
        }
    }

    fn toggle_zoom(&mut self) {
        if self.zoomed {
            self.zoomed = false;
        } else if !self.is_hidden(self.focused) {
            self.zoomed = true;
            self.drop_invisible_selection();
        }
    }

    fn show_all(&mut self) {
        self.hidden = [false; 3];
        self.events_mode = EventsMode::Wide;
        self.zoomed = false;
    }

    fn handle_key(&mut self, code: KeyCode, modifiers: KeyModifiers) -> bool {
        match code {
            KeyCode::Char('q') => return true,
            KeyCode::Char('c') if modifiers.contains(KeyModifiers::CONTROL) => return true,
            KeyCode::Esc => {
                if self.detail {
                    self.detail = false;
                } else if self.zoomed {
                    self.zoomed = false;
                }
            }
            KeyCode::Up | KeyCode::Char('k') => self.step(-1),
            KeyCode::Down | KeyCode::Char('j') => self.step(1),
            KeyCode::Enter => self.detail = !self.detail && self.selected.is_some(),
            KeyCode::Tab => self.focus_step(1),
            KeyCode::BackTab => self.focus_step(-1),
            KeyCode::Char('e') => self.cycle_events(),
            KeyCode::Char('z') => self.toggle_zoom(),
            KeyCode::Char('1') => self.toggle(Sec::Runs),
            KeyCode::Char('2') => self.toggle(Sec::Running),
            KeyCode::Char('3') => self.toggle(Sec::Queue),
            KeyCode::Char('4') => self.toggle(Sec::Events),
            KeyCode::Char('0') => self.show_all(),
            _ => {}
        }
        false
    }

    /// Running tasks, then queued ones (from visible panes): what ↑/↓ moves over.
    fn ids(&self) -> Vec<u64> {
        self.snap.as_ref().map_or_else(Vec::new, |s| {
            let mut out = Vec::new();
            if self.is_visible(Sec::Running) {
                out.extend(s.running.iter().map(|t| t.id));
            }
            if self.is_visible(Sec::Queue) {
                out.extend(s.queue.iter().map(|t| t.id));
            }
            out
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

    /// Refreshes the running server's version and PID from the socket's identity file.
    pub fn refresh_identity(&mut self) {
        if let Some(id) = crate::identity::live(std::path::Path::new(&self.sock)) {
            self.server_version = Some(id.version);
            self.server_pid = Some(id.pid);
        } else {
            self.server_version = None;
            self.server_pid = None;
        }
    }

    /// A new snapshot. A selected task that has left (or moved into a hidden pane) takes its
    /// selection and detail with it, so the next key doesn't open another task's detail.
    pub fn set_snapshot(&mut self, s: Snapshot) {
        let reconnected = self.down.is_some();
        self.snap = Some(s.with_lease_rows());
        self.down = None;
        if reconnected && !self.sock.is_empty() {
            self.refresh_identity();
        }
        if self.selected.is_some_and(|id| !self.ids().contains(&id)) {
            (self.selected, self.detail) = (None, false);
        }
    }

    fn task(&self, id: u64) -> Option<&TaskView> {
        let s = self.snap.as_ref()?;
        s.running.iter().chain(&s.queue).find(|t| t.id == id)
    }
}

/// A CPU ask ("A..B", as status and events carry it) for people: "1 CPU" when it's fixed.
fn cpus_asked(range: &str) -> String {
    match range.split_once("..") {
        Some((lo, hi)) if lo == hi && lo == "1" => "1 CPU".into(),
        Some((lo, hi)) if lo == hi => format!("{lo} CPUs"),
        _ => format!("{range} CPUs"),
    }
}

/// An event as (kind, the rest), or None for kinds top doesn't show.
fn event_text(e: &serde_json::Value) -> Option<(&'static str, String)> {
    let s = |k: &str| e[k].as_str().unwrap_or("—").to_string();
    let n = |k: &str| e[k].as_u64().unwrap_or(0);
    let who = format!("{} › {}", s("run"), s("task"));
    Some(match e["ev"].as_str()? {
        "want" => ("queued", format!("{who} ({})", cpus_asked(&s("cpus")))),
        "grant" if e["backfill"] == true => (
            "backfill",
            format!(
                "{who} ({} CPU, {} MB) ahead of {}",
                n("cpus"),
                n("mem"),
                s("ahead_of_task")
            ),
        ),
        "grant" => (
            "grant",
            format!(
                "{who} ({} CPU, {} MB) after {}",
                n("cpus"),
                n("mem"),
                dur(n("waited_ms") as f64 / 1000.0)
            ),
        ),
        "grant_end" if e["reclaimed"] == true => {
            ("reclaim", format!("{who}: wrapper gone, grant taken back"))
        }
        "grant_end" if e["stopped_sig"].is_string() => (
            "stopped",
            format!("{who}: stopped ({}), grant released", s("stopped_sig")),
        ),
        "grant_end" => ("release", format!("{who} (peak {} MB)", n("peak_mb"))),
        "oom" => (
            "OOM",
            format!(
                "{who} killed: grant {} MB, peak {} MB",
                n("grant_mb"),
                n("peak_mb")
            ),
        ),
        "resize" => (
            "backstop",
            format!("CPU feedback, pool {} → {}", n("from"), n("to")),
        ),
        "mem_pressure" if e["on"] == true => {
            ("backstop", "memory pressure, no new memory grants".into())
        }
        "mem_pressure" => ("backstop", "off: memory pressure over".into()),
        _ => return None,
    })
}

fn event_style(kind: &str) -> Style {
    match kind {
        "grant" => Style::new().fg(GOOD),
        "backfill" => Style::new().fg(OURS),
        "OOM" => Style::new().fg(BAD).bold(),
        "backstop" | "reclaim" | "stopped" => Style::new().fg(WARN),
        "queued" => dim(),
        _ => Style::new(),
    }
}

fn dim() -> Style {
    Style::new().add_modifier(Modifier::DIM)
}

/// Two sizes in MB as "610/800M" or "2.1/3.0G".
fn sizes(a: u64, b: u64) -> String {
    if a.max(b) < 1000 {
        format!("{a}/{b}M")
    } else {
        format!("{:.1}/{:.1}G", a as f64 / 1000.0, b as f64 / 1000.0)
    }
}

/// One size in MB as "610M" or "2.1G".
fn size(mb: u64) -> String {
    if mb < 1000 {
        format!("{mb}M")
    } else {
        format!("{:.1}G", mb as f64 / 1000.0)
    }
}

fn clock(ms: u64) -> String {
    let t = (ms / 1000) as libc::time_t;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    unsafe { libc::localtime_r(&t, &mut tm) };
    format!("{:02}:{:02}:{:02}", tm.tm_hour, tm.tm_min, tm.tm_sec)
}

fn width(s: &str) -> usize {
    Span::raw(s).width()
}

/// `s` cut to `w` columns, ending in "…" when it was longer.
fn clip(s: &str, w: usize) -> String {
    if width(s) <= w {
        return s.to_string();
    }
    let mut out = String::new();
    let mut used = 0;
    for c in s.chars() {
        let cw = width(c.encode_utf8(&mut [0; 4]));
        if used + cw + 1 > w {
            break;
        }
        out.push(c);
        used += cw;
    }
    if w > 0 {
        out.push('…');
    }
    out
}

/// Text of a drawn screen, one line per row, trailing spaces trimmed.
fn dump(buf: &Buffer) -> String {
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

/// Average cores used against CPUs granted: under half means the grant is far above the task's
/// use (CPUs others could have had).
fn cores_style(cores: f64, cpus: usize) -> Style {
    if cores < cpus as f64 * 0.5 {
        Style::new().fg(WARN)
    } else {
        Style::new()
    }
}

/// A `w`-cell bar over `total`: each (amount, glyph, style) in turn, then dim ░ for the rest. A
/// nonzero amount gets at least one cell, so a little work never looks like none.
fn bar(w: usize, total: f64, segs: &[(f64, &str, Style)]) -> Vec<Span<'static>> {
    let mut out = vec![];
    let (mut used, mut acc) = (0, 0.0);
    for &(amount, glyph, style) in segs {
        acc += amount.max(0.0);
        let mut end = (acc / total.max(f64::MIN_POSITIVE) * w as f64).round() as usize;
        if amount > 0.0 {
            end = end.max(used + 1);
        }
        let end = end.min(w);
        if end > used {
            out.push(Span::styled(glyph.repeat(end - used), style));
            used = end;
        }
    }
    if used < w {
        out.push(Span::styled("░".repeat(w - used), dim()));
    }
    out
}

/// A thin `w`-cell meter filled to `frac`.
fn meter(w: u16, frac: f64, style: Style) -> Line<'static> {
    let w = w as usize;
    let n = (frac.clamp(0.0, 1.0) * w as f64).round() as usize;
    Line::from(vec![
        Span::styled("━".repeat(n), style),
        Span::styled("─".repeat(w - n), dim()),
    ])
}

/// Text parts joined by " · ", dropping the highest-ranked parts until they fit in `w`.
fn fit_parts(mut parts: Vec<(u8, Vec<Span<'static>>)>, w: usize) -> Vec<Span<'static>> {
    let join = |parts: &[(u8, Vec<Span<'static>>)]| {
        let mut out = vec![];
        for (i, (_, p)) in parts.iter().enumerate() {
            if i > 0 {
                out.push(Span::styled(" · ", dim()));
            }
            out.extend(p.iter().cloned());
        }
        out
    };
    loop {
        let line = join(&parts);
        if Line::from(line.clone()).width() <= w {
            return line;
        }
        match (0..parts.len())
            .filter(|&i| parts[i].0 > 0)
            .max_by_key(|&i| (parts[i].0, i))
        {
            Some(i) => {
                parts.remove(i);
            }
            None => return line,
        }
    }
}

/// "CPU ███▒▒░░ text" and "MEM ██▒░░░░ text": both bars as wide as the longer text leaves, up to
/// 40 cells, or none under 6.
fn gauges(s: &Snapshot, w: u16) -> [Line<'static>; 2] {
    let w = w as usize;
    // The bars keep at least a fifth of the width: the least important figures go first.
    let texts = [cpu_parts(s), mem_parts(s)]
        .map(|p| fit_parts(p, w.saturating_sub(4 + (w / 5).max(6) + 1)));
    let longest = texts
        .iter()
        .map(|t| Line::from(t.clone()).width())
        .max()
        .unwrap_or(0);
    let room = w.saturating_sub(4 + longest + 1).min(40);
    let bars = [cpu_bar(s, room), mem_bar(s, room)];
    let [cpu, mem] = texts;
    [("CPU ", &bars[0], cpu), ("MEM ", &bars[1], mem)].map(|(label, bar, text)| {
        let mut spans = vec![Span::styled(label, Style::new().bold())];
        if room >= 6 {
            spans.extend(bar.iter().cloned());
            spans.push(Span::raw(" "));
        }
        spans.extend(text);
        Line::from(spans)
    })
}

fn cpu_bar(s: &Snapshot, w: usize) -> Vec<Span<'static>> {
    let used = s.used as f64;
    let pool = s.pool as f64;
    bar(
        w,
        s.nominal as f64,
        &[
            (used, "█", Style::new().fg(OURS)),
            (pool - used, "░", dim()),
            (
                s.nominal as f64 - pool.max(used),
                "▒",
                Style::new().fg(OUTSIDE),
            ),
        ],
    )
}

/// Sum of the running tasks' peaks: what governed work actually uses of what it reserved.
fn peaks(s: &Snapshot) -> u64 {
    s.running.iter().map(|t| t.peak_mb).sum()
}

fn mem_bar(s: &Snapshot, w: usize) -> Vec<Span<'static>> {
    let peak = peaks(s) as f64;
    bar(
        w,
        s.mem_budget as f64,
        &[
            (peak.min(s.mem_reserved as f64), "█", Style::new().fg(OURS)),
            (s.mem_reserved as f64 - peak, "▒", Style::new().fg(OURS)),
        ],
    )
}

/// How full, as a style to lay over a colour: plain under 75%, then caution, then danger from 90%.
fn fullness(used: f64, of: f64) -> Style {
    match used / of.max(f64::MIN_POSITIVE) {
        r if r >= 0.9 => Style::new().fg(BAD).bold(),
        r if r >= 0.75 => Style::new().fg(WARN),
        _ => Style::new(),
    }
}

/// A task's peak against its memory grant. Grants are the history's peak plus 25%, so a usual run
/// sits near 80%: caution from 90%, danger past the grant (on its way to the kill cap).
fn peak_style(peak: u64, grant: usize) -> Style {
    match peak as f64 / (grant as f64).max(f64::MIN_POSITIVE) {
        r if r > 1.0 => Style::new().fg(BAD).bold(),
        r if r >= 0.9 => Style::new().fg(WARN),
        _ => Style::new(),
    }
}

fn pressure_style(s: &Snapshot) -> Style {
    if s.mem_backstop {
        return Style::new().fg(BAD).bold();
    }
    let psi = s
        .pressure
        .strip_prefix("psi ")
        .and_then(|p| p.trim_end_matches('%').parse::<f64>().ok());
    match (s.pressure.as_str(), psi) {
        ("critical", _) => Style::new().fg(BAD).bold(),
        ("warn", _) => Style::new().fg(WARN),
        (_, Some(p)) if p >= 10.0 => Style::new().fg(WARN),
        _ => dim(),
    }
}

fn backstop_badge() -> Span<'static> {
    Span::styled(" MEMORY BACKSTOP ", Style::new().fg(BAD).bold().reversed())
}

fn cpu_parts(s: &Snapshot) -> Vec<(u8, Vec<Span<'static>>)> {
    let mut parts = vec![(
        0,
        vec![
            Span::styled(
                format!("{}/{}", s.used, s.pool),
                Style::new().fg(OURS).bold(),
            ),
            Span::raw(" granted"),
        ],
    )];
    if s.pool < s.nominal {
        parts.push((1, vec![Span::raw(format!("{} cores", s.nominal))]));
        parts.push((
            1,
            vec![Span::styled(
                format!("competing {:.1}", s.competing()),
                Style::new().fg(OUTSIDE),
            )],
        ));
    }
    parts.push((2, vec![Span::raw(format!("load {:.1}", s.load1))]));
    if let Some(peak) = s.cores_busy_peak {
        parts.push((3, vec![Span::raw(format!("peak {peak:.1} busy"))]));
    }
    if let Some(p) = s.psi_cpu {
        parts.push((3, vec![Span::styled(format!("psi cpu {p:.0}%"), dim())]));
    }
    parts
}

fn mem_parts(s: &Snapshot) -> Vec<(u8, Vec<Span<'static>>)> {
    let reserved = (
        0,
        vec![
            Span::styled(
                format!(
                    "{:.1}/{:.1}G",
                    s.mem_reserved as f64 / 1000.0,
                    s.mem_budget as f64 / 1000.0
                ),
                Style::new()
                    .fg(OURS)
                    .patch(fullness(s.mem_reserved as f64, s.mem_budget as f64)),
            ),
            Span::raw(" reserved"),
        ],
    );
    let peak =
        (!s.running.is_empty()).then(|| (3, vec![Span::raw(format!("{} peak", size(peaks(s))))]));
    let free = (
        1,
        vec![Span::raw(format!(
            "{:.1}G free",
            s.mem_avail as f64 / 1000.0
        ))],
    );
    let pressure = (!s.pressure.is_empty()).then(|| {
        (
            2,
            vec![
                Span::raw("pressure "),
                Span::styled(s.pressure.clone(), pressure_style(s)),
            ],
        )
    });
    let daemon_anon = s.daemon_anon_mb.map(|mb| {
        (
            3,
            vec![Span::styled(format!("daemon {} anon", size(mb)), dim())],
        )
    });
    let mut parts: Vec<_> = [Some(reserved), peak, Some(free), pressure, daemon_anon]
        .into_iter()
        .flatten()
        .collect();
    if s.mem_backstop {
        parts.insert(0, (0, vec![backstop_badge()]));
    }
    parts
}

fn short_hostname() -> Option<String> {
    crate::short_hostname()
}

fn title_line(app: &App, s: &Snapshot, w: u16) -> Line<'static> {
    let hidden_labels: Vec<&'static str> = Sec::ALL
        .into_iter()
        .filter(|&sec| app.is_hidden(sec))
        .map(Sec::key_label)
        .collect();
    let (keys_full, keys_med, keys_short) = if app.zoomed {
        (
            "z unzoom  tab focus  1-4 panes  e events  ↑↓ select  ⏎ details  q quit",
            "z unzoom  tab focus  e events  q quit",
            "z unzoom  q quit",
        )
    } else if hidden_labels.is_empty() {
        (
            "1-4 panes  e events  tab focus  z zoom  ↑↓ select  ⏎ details  q quit",
            "1-4 panes  e events  tab focus  z zoom  q quit",
            "1-4 panes  q quit",
        )
    } else {
        (
            "0 all  1-4 panes  e events  tab focus  z zoom  ↑↓ select  ⏎ details  q quit",
            "0 all  1-4  e events  tab/z  q quit",
            "1-4 panes  q quit",
        )
    };

    // Priority 0: brand + version + scheduler. Lower rank survives narrower panes.
    let mut brand = vec![Span::styled("nicely", Style::new().fg(OURS).bold())];
    if !app.version.is_empty() {
        brand.push(Span::styled(
            format!(" v{}", app.version),
            Style::new().fg(OURS),
        ));
    }
    brand.push(Span::styled(format!(" {}", s.sched), dim()));
    let mut parts: Vec<(u8, Vec<Span<'static>>)> = vec![(0, brand)];

    if let Some(sv) = app
        .server_version
        .as_deref()
        .filter(|sv| !app.version.is_empty() && *sv != app.version)
    {
        let note = if crate::identity::newer(&app.version, sv) {
            format!("server v{sv} (upgrade pending)")
        } else {
            format!("server v{sv}")
        };
        parts.push((1, vec![Span::styled(note, Style::new().fg(WARN))]));
    }
    if app.zoomed {
        parts.push((
            1,
            vec![Span::styled(
                format!("zoom: {}", app.focused.key_label()),
                Style::new().fg(WARN),
            )],
        ));
    }
    if !hidden_labels.is_empty() {
        parts.push((
            1,
            vec![Span::styled(
                format!("hidden: {}", hidden_labels.join(" ")),
                Style::new().fg(WARN),
            )],
        ));
    }
    if let Some(host) = app.host.as_deref() {
        // CI runners have 60+ column hostnames; clip so pid and args source still fit.
        parts.push((2, vec![Span::styled(clip(host, 24), dim())]));
    }
    if let Some(pid) = app.server_pid {
        parts.push((3, vec![Span::styled(format!("pid {pid}"), dim())]));
    }
    if let Some(src) = s.args_source.as_deref() {
        let label = match src {
            "config" => "config",
            "env_fallback" => "env fallback",
            "built_in" => "built-in",
            "explicit_argv" => "explicit argv",
            other => other,
        };
        parts.push((4, vec![Span::styled(format!("args {label}"), dim())]));
    }

    let brand_w = Line::from(parts[0].1.clone()).width();
    let must_w = Line::from(
        parts
            .iter()
            .filter(|(rank, _)| *rank <= 1)
            .enumerate()
            .flat_map(|(i, (_, spans))| {
                let mut out = Vec::new();
                if i > 0 {
                    out.push(Span::raw(" · "));
                }
                out.extend(spans.iter().cloned());
                out
            })
            .collect::<Vec<_>>(),
    )
    .width();
    let candidates = [keys_full, keys_med, keys_short];
    let chosen_keys = candidates
        .into_iter()
        .find(|k| (w as usize) >= must_w + width(k) + 2)
        .or_else(|| {
            candidates
                .into_iter()
                .find(|k| (w as usize) >= brand_w + width(k) + 2)
        });
    let left_budget = match chosen_keys {
        Some(k) => (w as usize).saturating_sub(width(k) + 2),
        None => w as usize,
    };
    let mut title = fit_parts(parts, left_budget);
    if let Some(k) = chosen_keys {
        let left_w = Line::from(title.clone()).width();
        let pad = (w as usize).saturating_sub(left_w + width(k));
        title.push(Span::raw(" ".repeat(pad)));
        title.push(Span::styled(k, dim()));
    }
    Line::from(title)
}

/// Machine load: a title line when the screen is tall, a CPU and a memory gauge, or all of it on
/// one line in a small pane.
fn header(app: &App, s: &Snapshot, w: u16, h: u16) -> Vec<Line<'static>> {
    if h < 16 || w < 60 {
        let mini = |b: Vec<Span<'static>>| {
            if w >= 72 {
                let mut b = b;
                b.push(Span::raw(" "));
                b
            } else {
                vec![]
            }
        };
        let mut cpu = vec![Span::styled("CPU ", Style::new().bold())];
        cpu.extend(mini(cpu_bar(s, 8)));
        cpu.push(Span::styled(
            format!("{}/{}", s.used, s.pool),
            Style::new().fg(OURS).bold(),
        ));
        let mut mem = vec![Span::styled("MEM ", Style::new().bold())];
        mem.extend(mini(mem_bar(s, 8)));
        mem.push(Span::styled(
            format!(
                "{:.1}/{:.1}G",
                s.mem_reserved as f64 / 1000.0,
                s.mem_budget as f64 / 1000.0
            ),
            Style::new()
                .fg(OURS)
                .patch(fullness(s.mem_reserved as f64, s.mem_budget as f64)),
        ));
        let mut parts = vec![(0, cpu), (0, mem)];
        if s.mem_backstop {
            parts.insert(0, (0, vec![backstop_badge()]));
        }
        parts.push((2, vec![Span::raw(format!("load {:.1}", s.load1))]));
        if !s.pressure.is_empty() {
            parts.push((
                1,
                vec![
                    Span::raw("mem "),
                    Span::styled(s.pressure.clone(), pressure_style(s)),
                ],
            ));
        }
        if s.pool < s.nominal {
            parts.push((
                3,
                vec![Span::styled(
                    format!("comp {:.1}", s.competing()),
                    Style::new().fg(OUTSIDE),
                )],
            ));
        }
        if let Some(peak) = s.cores_busy_peak {
            parts.push((4, vec![Span::raw(format!("peak {peak:.1} busy"))]));
        }
        return vec![Line::from(fit_parts(parts, w as usize))];
    }
    let mut lines = vec![];
    if h >= 20 {
        lines.push(title_line(app, s, w));
    }
    lines.extend(gauges(s, w));
    lines
}

/// A table column: its header, the width its content wants, the least it shrinks to, its rank in
/// dropping as width runs out (0: never; higher goes first), the rank at which it shrinks (its
/// drop rank unless set), and how wide it grows into spare room.
#[derive(Clone, Copy)]
struct Col {
    head: &'static str,
    want: u16,
    min: u16,
    drop: u8,
    squeeze: u8,
    grow: u16,
}

impl Col {
    fn new(head: &'static str, content: u16) -> Col {
        let want = content.max(width(head) as u16);
        Col {
            head,
            want,
            min: want,
            drop: 0,
            squeeze: 0,
            grow: want,
        }
    }
    fn shrink(self, min: u16) -> Col {
        Col {
            min: min.min(self.want),
            ..self
        }
    }
    fn drop(self, rank: u8) -> Col {
        Col {
            drop: rank,
            squeeze: rank,
            ..self
        }
    }
    /// Shrink to `min` once nothing above `rank` is left, before columns of that rank drop.
    fn squeeze(self, rank: u8) -> Col {
        Col {
            squeeze: rank,
            ..self
        }
    }
    fn grow(self, max: u16) -> Col {
        Col {
            grow: max.max(self.want),
            ..self
        }
    }
}

/// Each column's width in `w` cells (a space between columns), None for those dropped. Columns go
/// by rank, highest first, until the rest fit. A column shrinks only at its own rank, once
/// everything less important is gone: a name stays whole while there's decoration to drop. Spare
/// room widens each kept column to what it wants, then grows them, left to right.
fn fit(cols: &[Col], w: u16) -> Vec<Option<u16>> {
    let mut keep = vec![true; cols.len()];
    // The highest rank still kept, and the width each kept column takes at that point.
    let top = |keep: &[bool]| {
        (0..cols.len())
            .filter(|&i| keep[i])
            .map(|i| cols[i].drop)
            .max()
            .unwrap_or(0)
    };
    let base = |keep: &[bool], c: &Col| {
        if c.squeeze >= top(keep) {
            c.min
        } else {
            c.want
        }
    };
    let total = |keep: &[bool]| {
        let kept = (0..cols.len()).filter(|&i| keep[i]);
        kept.clone().map(|i| base(keep, &cols[i])).sum::<u16>()
            + (kept.count() as u16).saturating_sub(1)
    };
    while total(&keep) > w && top(&keep) > 0 {
        let rank = top(&keep);
        let i = (0..cols.len())
            .rfind(|&i| keep[i] && cols[i].drop == rank)
            .unwrap();
        keep[i] = false;
    }
    let mut ws: Vec<u16> = cols.iter().map(|c| base(&keep, c)).collect();
    let mut spare = w.saturating_sub(total(&keep));
    for target in [(|c: &Col| c.want) as fn(&Col) -> u16, |c| c.grow] {
        for i in (0..cols.len()).filter(|&i| keep[i]) {
            let add = target(&cols[i]).saturating_sub(ws[i]).min(spare);
            ws[i] += add;
            spare -= add;
        }
    }
    ws.into_iter()
        .zip(keep)
        .map(|(w, k)| k.then_some(w))
        .collect()
}

/// A table over `items` with the columns that fit in `w`; `cell(item, column, width)` draws a cell.
fn table<'a, T>(
    cols: &[Col],
    w: u16,
    header: bool,
    items: &'a [T],
    cell: impl Fn(&'a T, usize, u16) -> Line<'static>,
) -> Table<'static> {
    let kept: Vec<(usize, u16)> = fit(cols, w)
        .into_iter()
        .enumerate()
        .filter_map(|(i, w)| Some((i, w?)))
        .collect();
    let rows: Vec<Row> = items
        .iter()
        .map(|t| Row::new(kept.iter().map(|&(i, w)| Cell::from(cell(t, i, w)))))
        .collect();
    let mut table = Table::new(rows, kept.iter().map(|&(_, w)| Constraint::Length(w)))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED));
    if header {
        table = table.header(Row::new(kept.iter().map(|&(i, _)| cols[i].head)).style(dim()));
    }
    table
}

fn widest<'a>(items: impl Iterator<Item = &'a str>) -> u16 {
    items.map(width).max().unwrap_or(0).min(u16::MAX as usize) as u16
}

/// "▸ Running 2 ───── note ─": a section's title, count and note over a rule.
fn heading(
    title: &str,
    count: String,
    note: Vec<Span<'static>>,
    focused: bool,
    w: u16,
) -> Line<'static> {
    let mut spans = Vec::new();
    if focused {
        spans.push(Span::styled("▸ ", Style::new().fg(OURS).bold()));
    }
    spans.push(Span::styled(
        title.to_string(),
        Style::new().fg(OURS).bold(),
    ));
    if !count.is_empty() {
        spans.push(Span::raw(" "));
        spans.push(Span::styled(count, Style::new().bold()));
    }
    if !note.is_empty() {
        spans.push(Span::raw("  "));
        spans.extend(note);
    }
    let used = Line::from(spans.clone()).width();
    if (w as usize) > used + 1 {
        let rule_style = if focused {
            Style::new().fg(OURS)
        } else {
            dim()
        };
        spans.push(Span::styled(
            format!(" {}", "─".repeat(w as usize - used - 1)),
            rule_style,
        ));
    }
    Line::from(spans)
}

/// A run's name, with its group when another run has the same label.
fn run_name(s: &Snapshot, label: &str, group: &str) -> String {
    if s.runs.iter().filter(|r| r.label == label).count() > 1 {
        format!("{label} #{group}")
    } else {
        label.to_string()
    }
}

/// A pane in `nicely top`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Sec {
    Runs = 0,
    #[default]
    Running = 1,
    Queue = 2,
    Events = 3,
}

impl Sec {
    const ALL: [Sec; 4] = [Sec::Runs, Sec::Running, Sec::Queue, Sec::Events];

    fn key_label(self) -> &'static str {
        match self {
            Sec::Runs => "1:Runs",
            Sec::Running => "2:Running",
            Sec::Queue => "3:Queue",
            Sec::Events => "4:Events",
        }
    }
}

/// Gives spare rows one at a time to whichever visible section has the most still hidden.
fn distribute(left: &mut u16, h: &mut [u16], max: &[u16]) {
    while *left > 0 {
        let hidden = |i: usize| max[i].saturating_sub(h[i]);
        let Some(i) = (0..max.len())
            .filter(|&i| h[i] > 0 && hidden(i) > 0)
            .max_by_key(|&i| (hidden(i), std::cmp::Reverse(i)))
        else {
            break;
        };
        h[i] += 1;
        *left -= 1;
    }
}

pub fn render(f: &mut Frame, app: &App) {
    let area = f.area();
    let Some(snap) = app.snap.as_ref().filter(|_| app.down.is_none()) else {
        let why = app.down.as_deref().unwrap_or("connecting");
        let msg = vec![
            Line::from(format!("no nicely server at {}", app.sock)).bold(),
            Line::styled(format!("{why}; retrying every 1 s · q quits"), dim()),
        ];
        let [_, mid, _] = Layout::vertical([
            Constraint::Fill(1),
            Constraint::Length(2),
            Constraint::Fill(1),
        ])
        .areas(area);
        f.render_widget(
            Paragraph::new(msg).centered().wrap(Wrap { trim: true }),
            mid,
        );
        return;
    };
    let (w, h) = (area.width, area.height);
    let head = header(app, snap, w, h);
    let compact = head.len() == 1;
    // A blank line under the header and after each section, when there's room for it.
    let gap = u16::from(h >= 30);
    let [top, body] = Layout::vertical([
        Constraint::Length(head.len() as u16 + gap),
        Constraint::Fill(1),
    ])
    .areas(area);
    f.render_widget(Paragraph::new(head), top);

    let rows = |s: Sec| {
        match s {
            Sec::Runs => snap.runs.len(),
            Sec::Running => snap.running.len(),
            Sec::Queue => snap.queue.len(),
            Sec::Events => app.events.len(),
        }
        .min(u16::MAX as usize) as u16
    };
    let col_head = |s: Sec| u16::from(!compact && s != Sec::Events && rows(s) > 0);

    if app.zoomed && !app.is_hidden(app.focused) {
        if body.height > 0 {
            section(f, app, snap, app.focused, body, col_head(app.focused) == 1);
        }
        if app.detail
            && let Some(t) = app.selected.and_then(|id| app.task(id))
        {
            detail(f, t);
        }
        return;
    }

    // A wide screen gives events a column of their own beside the tasks (unless Events is hidden).
    let (body, beside) = if w >= 150 && !app.is_hidden(Sec::Events) {
        let ev_w = match app.events_mode {
            EventsMode::Wide => (w / 5 * 2).min(100),
            EventsMode::Narrow => (w / 5).clamp(24, 48),
            EventsMode::Hidden => unreachable!(),
        };
        let [main, _, ev] = Layout::horizontal([
            Constraint::Fill(1),
            Constraint::Length(2),
            Constraint::Length(ev_w),
        ])
        .areas(body);
        (main, Some(ev))
    } else {
        (body, None)
    };
    let need = |s: Sec| {
        let base = 1 + col_head(s) + gap;
        (base + rows(s).min(1), base.saturating_add(rows(s)))
    };
    let mut order = vec![Sec::Running, Sec::Queue, Sec::Events, Sec::Runs];
    order.retain(|s| !app.is_hidden(*s));
    if beside.is_some() {
        order.retain(|s| *s != Sec::Events);
    }
    // The selected task's section goes first, so a short pane never hides it.
    if app
        .selected
        .is_some_and(|id| snap.queue.iter().any(|t| t.id == id))
        && let Some(i) = order.iter().position(|s| *s == Sec::Queue)
    {
        let q = order.remove(i);
        order.insert(0, q);
    }
    if order.is_empty() && beside.is_none() {
        let msg = Line::styled("all panes hidden · 1-4 toggle · 0 show all", dim());
        f.render_widget(Paragraph::new(msg).centered(), body);
        return;
    }
    let needs: Vec<(u16, u16)> = order.iter().map(|&s| need(s)).collect();
    let mut left = body.height;
    let mut heights: Vec<u16> = needs
        .iter()
        .map(|&(least, _)| {
            let got = if least <= left { least } else { 0 };
            left -= got;
            got
        })
        .collect();
    // Show every running task before giving spare rows to Queue/Runs; Events take whatever is left
    // when wide, or stay at one row when narrow in stacked layout.
    let caps = |keep: fn(Sec) -> bool| -> Vec<u16> {
        order
            .iter()
            .zip(&needs)
            .map(|(&s, &(least, most))| if keep(s) { most } else { least })
            .collect()
    };
    distribute(&mut left, &mut heights, &caps(|s| s == Sec::Running));
    distribute(
        &mut left,
        &mut heights,
        &caps(|s| matches!(s, Sec::Runs | Sec::Queue)),
    );
    if app.events_mode == EventsMode::Wide {
        distribute(&mut left, &mut heights, &caps(|s| s == Sec::Events));
    }
    let height = |s: Sec| order.iter().position(|o| *o == s).map_or(0, |i| heights[i]);
    let shown: Vec<Sec> = Sec::ALL
        .into_iter()
        .filter(|&s| !app.is_hidden(s) && (beside.is_none() || s != Sec::Events))
        .collect();
    let areas = Layout::vertical(shown.iter().map(|&s| Constraint::Length(height(s)))).split(body);
    for (s, r) in shown.iter().zip(areas.iter()) {
        let r = Rect {
            height: r.height.saturating_sub(gap),
            ..*r
        };
        if r.height > 0 {
            section(f, app, snap, *s, r, col_head(*s) == 1);
        }
    }
    if let Some(r) = beside {
        section(f, app, snap, Sec::Events, r, false);
    }

    if app.detail
        && let Some(t) = app.selected.and_then(|id| app.task(id))
    {
        detail(f, t);
    }
}

/// One section: its heading, then its table or lines in the rows below.
fn section(f: &mut Frame, app: &App, snap: &Snapshot, s: Sec, r: Rect, col_head: bool) {
    let w = r.width;
    let rows_shown = r.height.saturating_sub(1 + u16::from(col_head)) as usize;
    let of = |n: usize| {
        if n == 0 || rows_shown >= n {
            n.to_string()
        } else {
            format!("{rows_shown} of {n}")
        }
    };
    let (title, count, note) = match s {
        Sec::Runs => (
            "Runs",
            of(snap.runs.len()),
            vec![Span::styled(
                if snap.runs.is_empty() {
                    "idle"
                } else {
                    "oldest first"
                },
                dim(),
            )],
        ),
        Sec::Running => (
            "Running",
            of(snap.running.len()),
            if snap.running.is_empty() {
                vec![Span::styled("nothing running", dim())]
            } else {
                vec![]
            },
        ),
        Sec::Queue => {
            let note = match &snap.head {
                Some(h) => match h.reservation_in_s {
                    // Overdue: the running tasks it waits for have outrun their history.
                    Some(r) if r < 0.5 => vec![Span::styled("head due now", Style::new().fg(WARN))],
                    Some(r) => vec![Span::styled(format!("head reserved in {}", dur(r)), dim())],
                    None => vec![Span::styled("head: no estimate yet", dim())],
                },
                None if snap.queue.is_empty() => vec![Span::styled("empty", dim())],
                None => vec![],
            };
            ("Queue", of(snap.queue.len()), note)
        }
        Sec::Events => (
            "Events",
            String::new(),
            if app.events.is_empty() {
                vec![Span::styled("none yet", dim())]
            } else {
                vec![]
            },
        ),
    };
    let mut note = note;
    if app.zoomed {
        if !note.is_empty() {
            note.push(Span::styled(" · ", dim()));
        }
        note.push(Span::styled("zoom", Style::new().fg(OURS)));
    } else if s == Sec::Events && app.events_mode == EventsMode::Narrow {
        if !note.is_empty() {
            note.push(Span::styled(" · ", dim()));
        }
        note.push(Span::styled("narrow", dim()));
    }
    let [top, rest] = Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(r);
    f.render_widget(
        Paragraph::new(heading(title, count, note, app.focused == s, w)),
        top,
    );
    if rest.height == 0 {
        return;
    }
    let selected = |tasks: &[TaskView]| {
        TableState::default().with_selected(tasks.iter().position(|t| app.selected == Some(t.id)))
    };
    match s {
        Sec::Runs => f.render_widget(runs_table(snap, w, col_head), rest),
        Sec::Running => f.render_stateful_widget(
            running_table(snap, w, col_head),
            rest,
            &mut selected(&snap.running),
        ),
        Sec::Queue => f.render_stateful_widget(
            queue_table(snap, w, col_head),
            rest,
            &mut selected(&snap.queue),
        ),
        Sec::Events => {
            let n = rest.height as usize;
            let stamp = w >= 50;
            let lines: Vec<Line> = app
                .events
                .iter()
                .skip(app.events.len().saturating_sub(n))
                .map(|(t, kind, text)| {
                    let mut spans = vec![];
                    if stamp {
                        spans.push(Span::styled(format!("{} ", clock(*t)), dim()));
                    }
                    spans.push(Span::styled(format!("{kind:<8} "), event_style(kind)));
                    let room = (w as usize).saturating_sub(Line::from(spans.clone()).width());
                    spans.push(Span::raw(clip(text, room)));
                    Line::from(spans)
                })
                .collect();
            f.render_widget(Paragraph::new(lines), rest);
        }
    }
}

fn runs_table(s: &Snapshot, w: u16, header: bool) -> Table<'static> {
    let names: Vec<String> = s
        .runs
        .iter()
        .map(|r| run_name(s, &r.label, &r.group))
        .collect();
    let counts: Vec<String> = s
        .runs
        .iter()
        .map(|r| format!("{}/{}/{}", r.done, r.running, r.queued))
        .collect();
    let cols = [
        Col::new("run", widest(names.iter().map(String::as_str))).shrink(10),
        Col::new("class", widest(s.runs.iter().map(|r| r.class.as_str()))).drop(3),
        Col::new("done/run/q", widest(counts.iter().map(String::as_str))),
        Col::new("", 8).drop(4).grow(20),
        Col::new("ends", 7),
    ];
    let items: Vec<usize> = (0..s.runs.len()).collect();
    table(&cols, w, header, &items, |&i, col, cw| {
        let r = &s.runs[i];
        match col {
            0 => {
                let name = clip(&names[i], cw as usize);
                match name.strip_prefix(r.label.as_str()) {
                    Some(tail) if !tail.is_empty() => Line::from(vec![
                        Span::styled(r.label.clone(), Style::new().bold()),
                        Span::styled(tail.to_string(), dim()),
                    ]),
                    _ => Line::styled(name, Style::new().bold()),
                }
            }
            1 => Line::styled(r.class.clone(), dim()),
            2 => Line::from(vec![
                Span::styled(r.done.to_string(), Style::new().fg(GOOD)),
                Span::styled("/", dim()),
                Span::styled(r.running.to_string(), Style::new().fg(OURS)),
                Span::styled("/", dim()),
                Span::raw(r.queued.to_string()),
            ]),
            3 => Line::from(bar(
                cw as usize,
                (r.done + r.running + r.queued) as f64,
                &[
                    (r.done as f64, "━", Style::new().fg(GOOD)),
                    (r.running as f64, "━", Style::new().fg(OURS)),
                    (r.queued as f64, "─", Style::new()),
                ],
            )),
            _ => match r.eta_s {
                Some(e) if e < 30.0 => Line::styled(format!("≥{}", dur(e)), Style::new().fg(GOOD)),
                Some(e) => Line::raw(format!("≥{}", dur(e))),
                None => Line::styled("—", dim()),
            },
        }
    })
}

#[derive(Clone, Copy)]
enum RunCol {
    Task,
    Run,
    Cpu,
    Mean,
    MemNow,
    MemPeak,
    MemBar,
    RanExpected,
    TimeBar,
    Left,
    Class,
}

fn is_unmeasured(t: &TaskView) -> bool {
    t.unmeasured == Some(true)
}

fn daemon_now_suffix(t: &TaskView) -> Option<String> {
    if let Some(da) = t.daemon_anon_current_mb {
        Some(format!(" +da{}", size(da)))
    } else {
        t.daemon_current_mb.map(|dmb| format!(" +d{}", size(dmb)))
    }
}

fn daemon_peak_suffix(t: &TaskView) -> Option<String> {
    let (prefix, mb) = match (t.daemon_anon_peak_mb, t.daemon_peak_mb) {
        (Some(da), _) => ("+da", da),
        (None, Some(dmb)) => ("+d", dmb),
        (None, None) => return None,
    };
    Some(match t.daemon_shared {
        Some(sh) if sh > 1 => format!(" {prefix}{} ({sh}sh)", size(mb)),
        _ => format!(" {prefix}{}", size(mb)),
    })
}

fn running_table(s: &Snapshot, w: u16, header: bool) -> Table<'static> {
    let ts = &s.running;
    let runs: Vec<String> = ts.iter().map(|t| run_name(s, &t.run, &t.group)).collect();
    let has_cpu_shape = ts
        .iter()
        .any(|t| t.cores_now.is_some() && t.cores_peak.is_some());
    let has_cur_mem = ts.iter().any(|t| t.current_mb.is_some());
    let task_label = |t: &TaskView| {
        if is_unmeasured(t) {
            format!("{} [unm]", t.task)
        } else {
            t.task.clone()
        }
    };
    let cpu = |t: &TaskView| match (t.cores_now, t.cores_peak) {
        (Some(now), Some(peak)) => format!("{now:.1} · {peak:.1} / {}", t.cpus),
        _ => match t.cores {
            Some(c) => format!("{c:.1}/{}", t.cpus),
            None => t.cpus.to_string(),
        },
    };
    let mean = |t: &TaskView| t.cores.map_or_else(|| "—".into(), |c| format!("{c:.1}"));
    let mem_now = |t: &TaskView| match t.current_mb {
        Some(mb) => match daemon_now_suffix(t) {
            Some(suf) => format!("{}{suf}", size(mb)),
            None => size(mb),
        },
        None => "—".into(),
    };
    let mem_base = |t: &TaskView| {
        if t.mem > 0 {
            sizes(t.peak_mb, t.mem as u64)
        } else {
            size(t.peak_mb)
        }
    };
    let mem_peak = |t: &TaskView| match daemon_peak_suffix(t) {
        Some(suf) => format!("{}{suf}", mem_base(t)),
        None => mem_base(t),
    };
    let cpu_head = if has_cpu_shape {
        "now·peak/cpu"
    } else if ts.iter().any(|t| t.cores.is_some()) {
        "used/cpu"
    } else {
        "cpu"
    };
    let mut specs: Vec<(RunCol, Col)> = vec![
        (
            RunCol::Task,
            Col::new(
                "task",
                ts.iter()
                    .map(|t| width(&task_label(t)) as u16)
                    .max()
                    .unwrap_or(0),
            )
            .shrink(10)
            // A long name gives way before the mean does.
            .squeeze(1),
        ),
        (
            RunCol::Run,
            Col::new("run", widest(runs.iter().map(String::as_str)))
                .shrink(8)
                .drop(3),
        ),
        (
            RunCol::Cpu,
            Col::new(
                cpu_head,
                ts.iter().map(|t| width(&cpu(t)) as u16).max().unwrap_or(0),
            ),
        ),
    ];
    if has_cpu_shape {
        specs.push((
            RunCol::Mean,
            Col::new(
                "mean",
                ts.iter().map(|t| width(&mean(t)) as u16).max().unwrap_or(0),
            )
            // The "mostly idle" signal: kept until only the essentials are left.
            .drop(1),
        ));
    }
    if has_cur_mem {
        specs.push((
            RunCol::MemNow,
            Col::new(
                "mem",
                ts.iter()
                    .map(|t| width(&mem_now(t)) as u16)
                    .max()
                    .unwrap_or(0),
            )
            .drop(7),
        ));
    }
    specs.extend([
        (
            RunCol::MemPeak,
            Col::new(
                "peak/grant",
                ts.iter()
                    .map(|t| width(&mem_peak(t)) as u16)
                    .max()
                    .unwrap_or(0),
            ),
        ),
        (RunCol::MemBar, Col::new("", 6).drop(6).grow(12)),
        (RunCol::RanExpected, Col::new("ran/expected", 11).drop(2)),
        (RunCol::TimeBar, Col::new("", 6).drop(5).grow(16)),
        (RunCol::Left, Col::new("left", 6)),
        (
            RunCol::Class,
            Col::new("class", widest(ts.iter().map(|t| t.class.as_str()))).drop(8),
        ),
    ]);
    let cols: Vec<Col> = specs.iter().map(|&(_, c)| c).collect();
    let kinds: Vec<RunCol> = specs.iter().map(|&(k, _)| k).collect();
    let items: Vec<usize> = (0..ts.len()).collect();
    table(&cols, w, header, &items, move |&i, col, cw| {
        let t = &ts[i];
        let unm = is_unmeasured(t);
        let left = t.est_s.map(|e| e - t.elapsed_s);
        let mem_style = if unm || t.mem == 0 {
            dim()
        } else {
            peak_style(t.peak_mb, t.mem)
        };
        match kinds[col] {
            RunCol::Task => {
                if unm && cw >= 8 {
                    let name = clip(&t.task, (cw as usize).saturating_sub(6));
                    Line::from(vec![
                        Span::styled(name, Style::new().bold()),
                        Span::styled(" [unm]", dim()),
                    ])
                } else {
                    Line::styled(clip(&task_label(t), cw as usize), Style::new().bold())
                }
            }
            RunCol::Run => Line::styled(clip(&runs[i], cw as usize), dim()),
            RunCol::Cpu => {
                if unm {
                    Line::styled(cpu(t), dim())
                } else if let (Some(now), Some(peak)) = (t.cores_now, t.cores_peak) {
                    Line::from(vec![
                        Span::raw(format!("{now:.1}")),
                        Span::styled(" · ", dim()),
                        Span::styled(format!("{peak:.1}"), cores_style(peak, t.cpus)),
                        Span::styled(" / ", dim()),
                        Span::raw(t.cpus.to_string()),
                    ])
                } else {
                    match t.cores {
                        Some(c) => Line::styled(cpu(t), cores_style(c, t.cpus)),
                        None => Line::raw(cpu(t)),
                    }
                }
            }
            RunCol::Mean => match t.cores {
                Some(c) if !unm => Line::raw(format!("{c:.1}")),
                _ => Line::styled(mean(t), dim()),
            },
            RunCol::MemNow => match t.current_mb {
                Some(mb) => {
                    let st = if unm || t.mem == 0 {
                        dim()
                    } else {
                        peak_style(mb, t.mem)
                    };
                    match daemon_now_suffix(t) {
                        Some(suf) => Line::from(vec![Span::styled(size(mb), st), Span::raw(suf)]),
                        None => Line::styled(size(mb), st),
                    }
                }
                None => Line::styled("—", dim()),
            },
            RunCol::MemPeak => {
                let base = mem_base(t);
                match daemon_peak_suffix(t) {
                    Some(suf) => Line::from(vec![Span::styled(base, mem_style), Span::raw(suf)]),
                    None => Line::styled(base, mem_style),
                }
            }
            RunCol::MemBar if t.mem == 0 => Line::raw(""),
            RunCol::MemBar => meter(
                cw,
                t.peak_mb as f64 / t.mem as f64,
                if unm {
                    dim()
                } else {
                    Style::new().fg(OURS).patch(mem_style)
                },
            ),
            RunCol::RanExpected => match t.est_s {
                Some(e) => Line::raw(format!("{}/{}", dur(t.elapsed_s), dur(e))),
                None => Line::from(vec![Span::raw(dur(t.elapsed_s)), Span::styled("/—", dim())]),
            },
            RunCol::TimeBar => match t.est_s {
                Some(e) if t.elapsed_s > e => meter(cw, 1.0, Style::new().fg(WARN)),
                Some(e) => meter(
                    cw,
                    t.elapsed_s / e.max(f64::MIN_POSITIVE),
                    Style::new().fg(OURS),
                ),
                None => meter(cw, 0.0, dim()),
            },
            RunCol::Left => match (left, t.est_s) {
                // Past its usual time: by how much.
                (Some(l), _) if l < 0.0 => {
                    Line::styled(format!("+{}", dur(-l)), Style::new().fg(WARN))
                }
                (Some(l), Some(e)) if l <= 15.0 || l <= e * 0.1 => {
                    Line::styled(dur(l), Style::new().fg(GOOD).bold())
                }
                (Some(l), _) => Line::raw(dur(l)),
                _ => Line::styled("—", dim()),
            },
            RunCol::Class => Line::styled(t.class.clone(), dim()),
        }
    })
}

fn blocked_style(why: &str) -> Style {
    match why {
        "cpu" => Style::new().fg(WARN),
        "cpu_feedback" => Style::new().fg(WARN).bold(),
        "mem" | "container_mem" => Style::new().fg(Color::Magenta),
        "reservation" => Style::new().fg(OURS),
        "backstop" => Style::new().fg(BAD).bold(),
        _ => dim(),
    }
}

fn queue_table(s: &Snapshot, w: u16, header: bool) -> Table<'static> {
    let ts = &s.queue;
    let head = s.head.as_ref().map(|h| h.id);
    let runs: Vec<String> = ts.iter().map(|t| run_name(s, &t.run, &t.group)).collect();
    let request = |t: &TaskView| {
        let cpus = t.want_cpus.split("..").last().unwrap_or("");
        match t.want_mem {
            0 => format!("{cpus}c"),
            m => format!("{cpus}c {}", size(m as u64)),
        }
    };
    let starts = |t: &TaskView| match t.start_in_s {
        None => "—".to_string(),
        _ => start_text(t.start_in_s, t.start_at_least),
    };
    let cols = [
        Col::new("#", width(&ts.len().to_string()) as u16),
        Col::new("task", widest(ts.iter().map(|t| t.task.as_str()))).shrink(10),
        Col::new("run", widest(runs.iter().map(String::as_str)))
            .shrink(8)
            .drop(2),
        Col::new(
            "request",
            ts.iter()
                .map(|t| width(&request(t)) as u16)
                .max()
                .unwrap_or(0),
        )
        .drop(3),
        Col::new(
            "blocked by",
            widest(ts.iter().filter_map(|t| t.blocked.as_deref())),
        ),
        Col::new("waited", 6).drop(1),
        Col::new(
            "starts",
            ts.iter()
                .map(|t| width(&starts(t)) as u16)
                .max()
                .unwrap_or(0)
                .min(14),
        )
        .drop(4),
        Col::new("why", widest(ts.iter().filter_map(|t| t.why.as_deref())))
            .shrink(12)
            .drop(5),
    ];
    let items: Vec<usize> = (0..ts.len()).collect();
    table(&cols, w, header, &items, move |&i, col, cw| {
        let t = &ts[i];
        match col {
            0 if head == Some(t.id) => Line::styled("▶", Style::new().fg(OURS).bold()),
            0 => Line::styled((i + 1).to_string(), dim()),
            1 => Line::styled(clip(&t.task, cw as usize), Style::new().bold()),
            2 => Line::styled(clip(&runs[i], cw as usize), dim()),
            3 => Line::raw(request(t)),
            4 => {
                let why = t.blocked.as_deref().unwrap_or("—");
                Line::styled(why.to_string(), blocked_style(why))
            }
            5 => Line::raw(dur(t.elapsed_s)),
            6 if t.start_in_s.is_none() => Line::styled("—", dim()),
            6 => Line::raw(clip(&starts(t), cw as usize)),
            _ => Line::styled(clip(t.why.as_deref().unwrap_or(""), cw as usize), dim()),
        }
    })
}

fn detail(f: &mut Frame, t: &TaskView) {
    let area = f.area();
    let per = if t.mem_per_worker > 0 { "/worker" } else { "" };
    let unknown = || "—".to_string();
    let key = |k: &str| Span::styled(format!("{k} "), dim());
    let unm = is_unmeasured(t);
    let mut head_spans = vec![
        Span::styled(t.task.clone(), Style::new().bold()),
        Span::styled(format!("  {} · {}", t.run, t.class), dim()),
    ];
    if unm {
        head_spans.push(Span::styled(" · unmeasured (wrapper only)", dim()));
    }
    let mut mem_spans = vec![
        key("asked"),
        Span::raw(format!(
            "{}, {} MB · ",
            cpus_asked(&t.want_cpus),
            t.want_mem
        )),
        key("granted"),
        Span::raw(format!("{} CPUs, {} MB · ", t.cpus, t.mem)),
    ];
    if let Some(cur) = t.current_mb {
        let cur_style = if unm { dim() } else { peak_style(cur, t.mem) };
        mem_spans.push(key("now"));
        mem_spans.push(Span::styled(format!("{cur} MB"), cur_style));
        mem_spans.push(Span::raw(" · "));
    }
    mem_spans.push(key("peak"));
    mem_spans.push(Span::styled(
        format!("{} MB", t.peak_mb),
        if unm {
            dim()
        } else {
            peak_style(t.peak_mb, t.mem)
        },
    ));
    let mut lines = vec![
        Line::from(head_spans),
        Line::from(vec![
            key("pid"),
            Span::raw(format!(
                "{} · ",
                t.pid.map_or_else(unknown, |p| p.to_string())
            )),
            key("pgid"),
            Span::raw(format!(
                "{} · ",
                t.pgid.map_or_else(unknown, |p| p.to_string())
            )),
            key("memory by"),
            Span::raw(format!("{} · ", t.enforce.as_deref().unwrap_or("—"))),
            key("history"),
            Span::raw(
                t.hist_mb
                    .map_or("none yet".into(), |m| format!("{m} MB{per}")),
            ),
        ]),
        Line::from(mem_spans),
    ];
    if let Some(dapeak) = t.daemon_anon_peak_mb {
        let mut dspans = vec![key("daemon anon")];
        if let Some(dacur) = t.daemon_anon_current_mb {
            dspans.push(Span::raw(format!("{dacur} MB now · ")));
        }
        dspans.push(Span::raw(format!("{dapeak} MB peak")));
        if let Some(sh) = t.daemon_shared
            && sh > 1
        {
            dspans.push(Span::styled(format!(" (shared by {sh})"), dim()));
        }
        lines.push(Line::from(dspans));
    }
    if let Some(dpeak) = t.daemon_peak_mb {
        let mut dspans = vec![key("daemon mem")];
        if let Some(dcur) = t.daemon_current_mb {
            dspans.push(Span::raw(format!("{dcur} MB now · ")));
        }
        dspans.push(Span::raw(format!("{dpeak} MB peak")));
        if let Some(sh) = t.daemon_shared
            && sh > 1
        {
            dspans.push(Span::styled(format!(" (shared by {sh})"), dim()));
        }
        lines.push(Line::from(dspans));
    }
    let hist = t
        .hist_cores
        .map_or("no history".into(), |c| format!("history {c:.1} cores"));
    if t.cpus > 0 {
        lines.push(Line::from(vec![
            key("running"),
            Span::raw(format!(
                "{} of {} expected",
                dur(t.elapsed_s),
                t.est_s.map_or("unknown".into(), dur)
            )),
        ]));
        lines.push(Line::from(match (t.cores_now, t.cores_peak, t.cores) {
            (Some(now), Some(peak), mean) => vec![
                key("cpu"),
                Span::raw(format!("{now:.1} now · ")),
                Span::styled(
                    format!("{peak:.1} peak"),
                    if unm {
                        dim()
                    } else {
                        cores_style(peak, t.cpus)
                    },
                ),
                Span::raw(format!(
                    "{} of {} · {hist}",
                    mean.map_or(String::new(), |m| format!(" · {m:.1} mean")),
                    t.cpus
                )),
            ],
            (_, _, Some(c)) => vec![
                key("using"),
                Span::styled(
                    format!("{c:.1} cores"),
                    if unm { dim() } else { cores_style(c, t.cpus) },
                ),
                Span::raw(format!(" on average of {} · {hist}", t.cpus)),
            ],
            (_, _, None) => vec![Span::raw(format!("CPU use not measured yet · {hist}"))],
        }));
    } else {
        let why = t.blocked.as_deref().unwrap_or("—");
        lines.push(Line::from(vec![
            key("waiting"),
            Span::raw(format!("{} · ", dur(t.elapsed_s))),
            key("blocked by"),
            Span::styled(why.to_string(), blocked_style(why)),
        ]));
        if let Some(why) = &t.why {
            lines.push(Line::raw(why.clone()));
        }
    }
    if let Some(tid) = &t.task_id {
        lines.push(Line::from(vec![key("task id"), Span::raw(tid.clone())]));
    }
    if let Some(th) = &t.thread {
        lines.push(Line::from(vec![key("T3 thread"), Span::raw(th.clone())]));
    }
    let w = area.width.min(76);
    // Wrapped lines take more rows in a narrow pane: give it what it needs, up to the screen.
    let inner = w.saturating_sub(2).max(1) as usize;
    let body: u16 = lines
        .iter()
        .map(|l| l.width().div_ceil(inner).max(1) as u16)
        .sum();
    let h = (body + 2).min(area.height);
    let r = Rect::new(
        area.x + (area.width - w) / 2,
        area.y + (area.height - h) / 2,
        w,
        h,
    );
    f.render_widget(Clear, r);
    f.render_widget(
        Paragraph::new(lines).wrap(Wrap { trim: true }).block(
            Block::bordered()
                .border_type(BorderType::Rounded)
                .border_style(Style::new().fg(OURS))
                .title(Span::styled(
                    format!(" task {} ", t.id),
                    Style::new().bold(),
                ))
                .title_bottom(Line::styled(" esc closes ", dim()).right_aligned()),
        ),
        r,
    );
}

/// Default one-shot render size when stdout is not a terminal.
const DEFAULT_ONCE_SIZE: (u16, u16) = (160, 40);

/// Parses a `WxH` terminal size (strictly positive decimal integers).
pub(crate) fn parse_size(s: &str) -> Option<(u16, u16)> {
    let (w, h) = s.split_once('x')?;
    if !w.bytes().all(|b| b.is_ascii_digit()) || !h.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let (w, h): (u16, u16) = (w.parse().ok()?, h.parse().ok()?);
    (w > 0 && h > 0).then_some((w, h))
}

fn default_once_size() -> (u16, u16) {
    if std::io::stdout().is_terminal()
        && let Ok((w, h)) = ratatui::crossterm::terminal::size()
        && w > 0
        && h > 0
    {
        return (w, h);
    }
    DEFAULT_ONCE_SIZE
}

/// Test-only: parse `NICELY_TEST_TOP=WxH[,events=wide|narrow|hidden][,focus=runs|running|queue|events][,zoom[=pane]]`.
#[cfg(debug_assertions)]
fn parse_test_top(v: &str, app: &mut App) -> Option<(u16, u16)> {
    let mut parts = v.split(',');
    let dims = parse_size(parts.next()?)?;
    let parse_sec = |s: &str| match s {
        "runs" => Some(Sec::Runs),
        "running" => Some(Sec::Running),
        "queue" => Some(Sec::Queue),
        "events" => Some(Sec::Events),
        _ => None,
    };
    for opt in parts {
        if let Some(mode) = opt.strip_prefix("events=") {
            app.events_mode = match mode {
                "wide" => EventsMode::Wide,
                "narrow" => EventsMode::Narrow,
                "hidden" => EventsMode::Hidden,
                _ => continue,
            };
            app.reconcile_focus(None);
        } else if let Some(sec) = opt.strip_prefix("focus=") {
            if let Some(s) = parse_sec(sec)
                && !app.is_hidden(s)
            {
                app.focused = s;
            }
        } else if let Some(sec) = opt.strip_prefix("zoom=") {
            if let Some(s) = parse_sec(sec)
                && !app.is_hidden(s)
            {
                app.focused = s;
                app.zoomed = true;
            }
        } else if opt == "zoom" && !app.is_hidden(app.focused) {
            app.zoomed = true;
        }
    }
    Some(dims)
}

/// Draws one frame as text at `(w, h)` and exits: used by `nicely top --once [WxH]` and
/// (in debug builds) `NICELY_TEST_TOP=WxH`. The frame is the second snapshot, so the recent
/// events the server sends after the first are in it.
fn once(rx: &mpsc::Receiver<Result<Msg, String>>, mut app: App, w: u16, h: u16) -> i32 {
    let mut snapshots = 0;
    while snapshots < 2 {
        match rx.recv_timeout(Duration::from_secs(30)) {
            Ok(Ok(Msg::Snapshot(s))) => {
                app.set_snapshot(*s);
                snapshots += 1;
            }
            Ok(Ok(Msg::Event(e))) => app.push_event(&e),
            Ok(Err(why)) => {
                app.down = Some(why);
                break;
            }
            Err(_) => break,
        }
    }
    let mut t = ratatui::Terminal::new(ratatui::backend::TestBackend::new(w, h)).unwrap();
    t.draw(|f| render(f, &app)).unwrap();
    println!("{}", dump(t.backend().buffer()));
    i32::from(app.down.is_some())
}

/// Reads the WATCH stream on a thread, reconnecting every second; draws every 250 ms or on a key.
/// When `once_arg` is `Some` (or `NICELY_TEST_TOP` is set in debug builds), renders a single frame
/// as plain text and exits without touching a terminal.
pub fn main(once_arg: Option<Option<(u16, u16)>>) -> i32 {
    let sock = crate::sock_path();
    let mut app = App {
        sock: sock.display().to_string(),
        version: crate::identity::current_version(),
        host: short_hostname(),
        down: Some("connecting".into()),
        ..Default::default()
    };
    let once_dims = match once_arg {
        Some(Some(dims)) => Some(dims),
        Some(None) => Some(default_once_size()),
        None => {
            #[cfg(debug_assertions)]
            {
                std::env::var("NICELY_TEST_TOP")
                    .ok()
                    .and_then(|v| parse_test_top(&v, &mut app))
            }
            #[cfg(not(debug_assertions))]
            {
                None
            }
        }
    };
    if once_dims.is_none() && (!std::io::stdin().is_terminal() || !std::io::stdout().is_terminal())
    {
        eprintln!("nicely top: needs a terminal; use --once for a one-shot render");
        return 2;
    }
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
    app.refresh_identity();
    if let Some((w, h)) = once_dims {
        return once(&rx, app, w, h);
    }
    let mut term = match ratatui::try_init() {
        Ok(term) => term,
        Err(e) => {
            eprintln!(
                "nicely top: cannot initialize terminal: {e}; use --once for a one-shot render"
            );
            return 2;
        }
    };
    let rc = loop {
        while let Ok(m) = rx.try_recv() {
            match m {
                Ok(Msg::Snapshot(s)) => {
                    app.set_snapshot(*s);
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
        if app.handle_key(k.code, k.modifiers) {
            break 0;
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
                competing: Some(11.0),
                used: 19,
                mem_budget: 9000,
                mem_reserved: 6100,
                mem_avail: 14200,
                mem_ours_nonreclaimable_mb: None,
                mem_ceiling_cgroup: None,
                mem_ceiling_mb: None,
                container_budget_mb: None,
                container_reserved_mb: None,
                container_vm_mem_mb: None,
                daemon_anon_mb: None,
                swap_used_bytes: None,
                swap_in_bytes_per_sec: None,
                swap_out_bytes_per_sec: None,
                load1: 12.3,
                cores_busy_peak: None,
                psi_cpu: Some(4.0),
                pressure: "psi 0%".into(),
                mem_backstop: false,
                supervised: false,
                retire_requested_ms: None,
                args_source: None,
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
                leases: vec![],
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
    fn a_nicely_run_lease_is_one_running_row_whose_tokens_grow_and_shrink() {
        use crate::snapshot::LeaseView;
        let mut app = fixture();
        for tokens in [2, 5, 3] {
            let mut s = fixture().snap.unwrap();
            s.leases = vec![LeaseView {
                id: 1,
                task: "web:native".into(),
                class: "gate".into(),
                tokens,
                want: 6,
                mem_mb: 650 + 900 * tokens,
                mem_per_worker_mb: 900,
                ..Default::default()
            }];
            app.set_snapshot(s);
            let shown = text(&app);
            let rows: Vec<&str> = shown.lines().filter(|l| l.contains("web:native")).collect();
            assert_eq!(rows.len(), 1, "{shown}");
            let cpus = rows[0]
                .split_whitespace()
                .skip_while(|w| *w != "[run]")
                .nth(1);
            assert_eq!(cpus, Some(tokens.to_string().as_str()), "{shown}");
        }
    }

    #[test]
    fn renders_every_panel_in_80x24() {
        let s = text(&fixture());
        for want in [
            "19/13 granted",     // CPUs granted of the governed share
            "24 cores",          // the machine's cores
            "competing 11.0",    // the outside load the feedback loop sizes the pool by
            "6.1/9.0G",          // memory reserved / budget
            "14.2G free",        //
            "load 12.3",         //
            "fix-login",         // a run
            "4/1/1",             // done / running / queued
            "2/1/1",             // the second run, also visible
            "≥3m05s",            // its expected finish
            "web:e2e",           //
            "2.1/3.0G",          // peak vs grant
            "2.1/6",             // cores used on average vs CPUs granted
            "1m35s/4m00s",       // ran / expected
            "2m25s",             // left
            "api:test",          //
            "cpu",               // what it's blocked by
            "reservation",       //
            "reserved in 42s",   // the head's reservation
            "backfill",          //
            "ahead of api:test", //
            "OOM",               //
            "712",               //
            "backstop",          //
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
            for want in [
                "Runs",
                "Running",
                "Queue",
                "fix-login",
                "api:lint",
                "web:vitest",
            ] {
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
        assert!(
            s.contains("~42s") && s.contains("≥42s"),
            "when each starts: {s}"
        );
        assert!(
            s.contains("nicely") && s.contains("group"),
            "a title line: {s}"
        );
        assert!(s.contains("q quit"), "key hints: {s}");
    }

    #[test]
    fn the_one_line_header_keeps_the_competing_load_at_80_wide() {
        let s = text_at(&fixture(), 80, 10);
        let header = s.lines().next().unwrap();
        assert!(header.contains("comp 11.0"), "{s}");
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
        assert!(
            peak - after_name < 30,
            "a gap between name and figures:\n{s}"
        );
    }

    #[test]
    fn spare_rows_go_to_the_section_with_the_most_to_show() {
        let mut h = [2, 1, 2];
        let mut left = 5;
        distribute(&mut left, &mut h, &[6, 1, 9]);
        assert_eq!(h, [3, 1, 6], "the longest list gets most");
        assert_eq!(left, 0);

        // Zero-height (left-out) sections never receive spare rows.
        let mut h = [2, 1, 0];
        let mut left = 1;
        distribute(&mut left, &mut h, &[6, 1, 9]);
        assert_eq!(h, [3, 1, 0]);
        assert_eq!(left, 0);
    }

    #[test]
    fn title_bar_shows_version_host_pid_and_warns_on_older_server() {
        let mut app = fixture();
        app.version = "0.8.2".into();
        app.host = Some("orchestra".into());
        app.server_version = Some("0.8.2".into());
        app.server_pid = Some(27773);

        let same = text_at(&app, 140, 24);
        let first = same.lines().next().unwrap();
        assert!(first.contains("nicely v0.8.2 group"), "{first}");
        assert!(first.contains("orchestra"), "{first}");
        assert!(first.contains("pid 27773"), "{first}");
        assert!(!first.contains("upgrade pending"), "{first}");

        // Busy older server: top stays in newer binary and surfaces the pending upgrade.
        app.server_version = Some("0.7.0".into());
        for w in [140, 120] {
            let mismatch = text_at(&app, w, 24);
            let first = mismatch.lines().next().unwrap();
            assert!(
                first.contains("server v0.7.0 (upgrade pending)"),
                "{w}: {first}"
            );
            assert!(first.contains("1-4 panes"), "{w}: {first}");
        }

        // Narrow screen drops lower-priority metadata cleanly without panicking.
        let narrow = text_at(&app, 64, 24);
        let first = narrow.lines().next().unwrap();
        assert!(first.contains("nicely v0.8.2 group"), "{first}");
    }

    #[test]
    fn title_bar_shows_args_source_when_present_and_drops_it_first_when_narrow() {
        for (raw, shown) in [
            ("config", "args config"),
            ("env_fallback", "args env fallback"),
            ("built_in", "args built-in"),
            ("explicit_argv", "args explicit argv"),
        ] {
            let mut app = fixture();
            app.version = "0.10.0".into();
            app.host = Some("orchestra".into());
            app.server_pid = Some(27773);
            snap(&mut app).args_source = Some(raw.into());

            let wide = text_at(&app, 160, 24);
            let first = wide.lines().next().unwrap();
            assert!(first.contains(shown), "{raw}: {first}");
            assert!(first.contains("orchestra"), "{raw}: {first}");
            assert!(first.contains("pid 27773"), "{raw}: {first}");
        }

        // A CI-runner-length hostname is clipped, not allowed to push pid and args off the bar.
        let mut long = fixture();
        long.version = "0.10.0".into();
        let host = "sat12-bq161-dae0b738-a0ca-4fd2-8220-8eea627a90b9-8E364FBBF442";
        long.host = Some(host.into());
        long.server_pid = Some(27773);
        snap(&mut long).args_source = Some("config".into());
        let wide = text_at(&long, 160, 24);
        let first = wide.lines().next().unwrap();
        assert!(first.contains("args config"), "{first}");
        assert!(first.contains("pid 27773"), "{first}");
        assert!(first.contains(&host[..12]), "{first}");

        // Absent from older servers: renders cleanly with no args tag.
        let mut old = fixture();
        old.version = "0.10.0".into();
        let wide = text_at(&old, 160, 24);
        assert!(!wide.lines().next().unwrap().contains("args "));
    }

    #[test]
    fn set_snapshot_clears_selection_when_task_moves_into_hidden_pane() {
        let mut app = fixture();
        // Task 13 is queued; hide Running, select 13, then transition 13 from queued -> running.
        app.toggle(Sec::Running);
        (app.selected, app.detail) = (Some(13), true);
        let mut next = app.snap.clone().unwrap();
        let moved = next.queue.remove(0);
        assert_eq!(moved.id, 13);
        next.running.push(moved);
        app.set_snapshot(next);
        assert_eq!((app.selected, app.detail), (None, false));
    }

    #[test]
    fn many_running_tasks_take_the_room_an_empty_queue_leaves() {
        let mut app = fixture();
        let s = snap(&mut app);
        s.queue.clear();
        s.head = None;
        for i in 0..10 {
            let mut t = task(100 + i, "fix-login", &format!("pkg{i}:test"));
            (t.cpus, t.mem, t.elapsed_s) = (1, 100, 1.0);
            s.running.push(t);
        }
        let out = text_at(&app, 80, 24);
        assert!(
            out.contains("pkg9:test"),
            "every running task shown:\n{out}"
        );
        assert_eq!(
            out.lines().filter(|l| l.contains("Queue")).count(),
            1,
            "{out}"
        );
        assert!(
            out.contains("empty"),
            "an empty queue says so in one line:\n{out}"
        );
    }

    #[test]
    fn long_queue_and_runs_get_cut_before_running_tasks() {
        let mut app = fixture();
        let s = snap(&mut app);
        s.runs.clear();
        s.running.clear();
        s.queue.clear();
        for i in 0..14 {
            let is_running = i < 4;
            s.runs.push(run(
                &format!("t3/slice-{i}"),
                0,
                usize::from(is_running),
                usize::from(!is_running),
                Some(600.0),
            ));
            let mut t = task(
                200 + i as u64,
                &format!("t3/slice-{i}"),
                &format!("job-{i}:test"),
            );
            if is_running {
                (t.cpus, t.mem, t.elapsed_s) = (4, 5800, 300.0);
                s.running.push(t);
            } else {
                t.want_cpus = "4..4".into();
                t.need_mem = 5800;
                t.blocked = Some("mem".into());
                s.queue.push(t);
            }
        }
        // Compact height where Runs (14) + Running (4) + Queue (10) cannot all fit.
        let out = text_at(&app, 120, 26);
        for i in 0..4 {
            assert!(
                out.contains(&format!("job-{i}:test")),
                "running task job-{i}:test must not be hidden behind queue/runs:\n{out}"
            );
        }
        assert!(
            !out.contains("Running 1 of 4"),
            "Running must not shrink to 1 of 4 while Queue/Runs take rows:\n{out}"
        );
        assert!(
            out.contains("Queue ") && out.contains(" of 10"),
            "Queue should be truncated first:\n{out}"
        );
    }

    #[test]
    fn hiding_panes_reclaims_space_and_clears_hidden_selection() {
        let mut app = fixture();
        // Select a queued task and open its detail, then hide Queue.
        (app.selected, app.detail) = (Some(13), true);
        app.toggle(Sec::Queue);
        assert_eq!((app.selected, app.detail), (None, false));
        let out = text_at(&app, 120, 30);
        assert!(
            !out.lines().any(|l| l.starts_with("Queue")),
            "Queue pane hidden:\n{out}"
        );
        assert!(
            out.contains("hidden: 3:Queue"),
            "header notes hidden pane:\n{out}"
        );

        // Hiding Events on a wide terminal removes the right-hand Events column too.
        app.toggle(Sec::Events);
        let wide = text_at(&app, 200, 40);
        assert!(
            !wide.lines().skip(1).any(|l| l.contains("Events")),
            "Events hidden on wide screen:\n{wide}"
        );
        assert!(wide.contains("3:Queue 4:Events"), "{wide}");

        // Hiding all panes shows a recovery hint; show_all brings everything back.
        app.toggle(Sec::Runs);
        app.toggle(Sec::Running);
        let empty = text_at(&app, 120, 30);
        assert!(empty.contains("all panes hidden"), "{empty}");
        app.show_all();
        let restored = text_at(&app, 120, 40);
        for want in ["Runs", "Running", "Queue", "Events"] {
            assert!(restored.contains(want), "{want} restored:\n{restored}");
        }
        assert!(!restored.contains("hidden:"), "{restored}");
    }

    #[test]
    fn a_queued_task_shows_a_fixed_cpu_ask_as_one_number_and_a_range_as_a_range() {
        let queued = |cpus: &str| {
            let e = serde_json::json!({"ev": "want", "run": "r", "task": "t", "cpus": cpus});
            event_text(&e).unwrap().1
        };
        assert_eq!(queued("1..1"), "r › t (1 CPU)");
        assert_eq!(queued("4..4"), "r › t (4 CPUs)");
        assert_eq!(queued("1..4"), "r › t (1..4 CPUs)");
    }

    #[test]
    fn stopped_grant_end_renders_signal_in_events_pane() {
        let mut app = fixture();
        app.push_event(&serde_json::json!({
            "t": 1_700_000_000_000u64,
            "ev": "grant_end",
            "run": "fix-login",
            "task": "api:pytest",
            "peak_mb": 42,
            "clean": true,
            "reclaimed": false,
            "stopped_sig": "SIGTTOU"
        }));
        let out = text_at(&app, 120, 40);
        assert!(
            out.contains("stopped") && out.contains("SIGTTOU") && out.contains("api:pytest"),
            "expected stopped_sig in Events pane:\n{out}"
        );
    }

    #[test]
    fn events_get_only_the_rows_the_tasks_leave() {
        let mut app = fixture();
        for i in 0..40 {
            app.push_event(
                &serde_json::json!({"t": 1_000_000 + i, "ev": "want", "run": "r",
                "task": format!("t{i}"), "cpus": "1..1"}),
            );
        }
        let s = snap(&mut app);
        for i in 0..8 {
            let mut t = task(100 + i, "fix-login", &format!("pkg{i}:test"));
            (t.cpus, t.mem, t.elapsed_s) = (1, 100, 1.0);
            s.running.push(t);
        }
        let out = text_at(&app, 80, 24);
        assert!(
            out.contains("pkg7:test") && out.contains("web:vitest"),
            "{out}"
        );
        assert!(
            out.contains("t39"),
            "the newest events fill the rest:\n{out}"
        );
    }

    #[test]
    fn a_wide_screen_puts_events_beside_the_tasks() {
        let s = text_at(&fixture(), 200, 60);
        assert!(
            s.lines()
                .any(|l| l.contains("Runs") && l.contains("Events")),
            "{s}"
        );
        let s = text_at(&fixture(), 120, 40);
        assert!(
            !s.lines()
                .any(|l| l.contains("Runs") && l.contains("Events")),
            "{s}"
        );
    }

    #[test]
    fn columns_drop_by_rank_as_width_runs_out() {
        let cols = [
            Col::new("task", 20).shrink(8),
            Col::new("run", 12).shrink(6).drop(2),
            Col::new("cpu", 3),
            Col::new("bar", 10).drop(3).grow(30),
        ];
        assert_eq!(fit(&cols, 80), [Some(20), Some(12), Some(3), Some(30)]);
        // The bar goes before the run's name shrinks; the name shrinks before it goes.
        assert_eq!(fit(&cols, 40), [Some(20), Some(12), Some(3), None]);
        assert_eq!(fit(&cols, 33), [Some(20), Some(8), Some(3), None]);
        assert_eq!(fit(&cols, 30), [Some(20), None, Some(3), None]);
        // The task's name shrinks last.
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
        snap(&mut app).running[1].peak_mb = 840; // past its 800 MB grant
        snap(&mut app).running[0].peak_mb = 2800; // 2.8 of 3.0 GB: high for its history
        snap(&mut app).running[0].elapsed_s = 230.0; // 10 s of 240 left
        let mut usual = task(15, "fix-auth", "web:lint");
        (usual.cpus, usual.mem, usual.peak_mb) = (1, 2000, 1600);
        snap(&mut app).running.push(usual);
        let buf = screen(&app, 120, 40);
        assert_eq!(style_of(&buf, "OOM").fg, Some(Color::Red));
        assert_eq!(style_of(&buf, "840/800M").fg, Some(Color::Red));
        assert_eq!(style_of(&buf, "2.8/3.0G").fg, Some(Color::Yellow));
        assert!(
            matches!(style_of(&buf, "1.6/2.0G").fg, None | Some(Color::Reset)),
            "a usual run (80% of its grant) is plain"
        );
        assert_eq!(
            style_of(&buf, "10s").fg,
            Some(Color::Green),
            "about to finish"
        );
        assert_eq!(
            style_of(&buf, "▶").fg,
            Some(Color::Cyan),
            "the queue's head"
        );
        assert_eq!(
            style_of(&buf, "2.1/6").fg,
            Some(Color::Yellow),
            "using a third of its grant"
        );
        assert!(
            style_of(&buf, "api:test")
                .add_modifier
                .contains(Modifier::BOLD)
        );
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
    fn high_psi_without_backstop_warns_without_alarm_while_backstop_is_red() {
        let mut app = fixture();
        snap(&mut app).pressure = "psi 92.34%".into();
        snap(&mut app).mem_backstop = false;
        let buf = screen(&app, 120, 40);
        assert_eq!(style_of(&buf, "psi 92.34%").fg, Some(Color::Yellow));
        assert!(!dump(&buf).contains("BACKSTOP"));

        snap(&mut app).pressure = "psi 22.00%".into();
        snap(&mut app).mem_backstop = true;
        let buf = screen(&app, 120, 40);
        assert_eq!(style_of(&buf, "psi 22.00%").fg, Some(Color::Red));
        assert_eq!(style_of(&buf, "BACKSTOP").fg, Some(Color::Red));
    }

    #[test]
    fn any_size_and_an_idle_server_draw_without_panicking() {
        let idle = App {
            snap: Some(Snapshot::default()),
            ..Default::default()
        };
        for (w, h) in [(1, 1), (2, 3), (10, 2), (300, 5), (40000, 3)] {
            screen(&fixture(), w, h);
            let s = text_at(&idle, w, h);
            let head = s.lines().next().unwrap_or("");
            assert!(
                !head.ends_with("pressure") && !head.ends_with("mem"),
                "{w}x{h}: {s}"
            );
        }
        let s = text_at(&idle, 80, 24);
        let mem = s.lines().find(|l| l.starts_with("MEM")).unwrap();
        assert!(!mem.ends_with("pressure"), "{s}");
        assert!(!mem.contains("peak"), "nothing running, no peak: {s}");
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

        snap(&mut app).running[0].task_id = Some("0123456789abcdef".into());
        let s = text(&app);
        assert!(
            s.contains("task id 0123456789abcdef"),
            "task id missing from detail modal:\n{s}"
        );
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

    #[test]
    fn a_task_that_leaves_takes_its_selection_and_detail_with_it() {
        let mut app = fixture();
        (app.selected, app.detail) = (Some(11), true);
        let mut next = app.snap.clone().unwrap();
        next.running.retain(|t| t.id != 11);
        app.set_snapshot(next);
        assert_eq!((app.selected, app.detail), (None, false));
        app.step(1);
        assert!(!app.detail, "the next ↓ selects without popping a detail");
        // A task that stays (queued → running) keeps its selection and detail.
        (app.selected, app.detail) = (Some(13), true);
        let mut next = app.snap.clone().unwrap();
        let t = next.queue.remove(0);
        next.running.push(t);
        app.set_snapshot(next);
        assert_eq!((app.selected, app.detail), (Some(13), true));
    }

    #[test]
    fn the_selected_tasks_section_stays_on_a_short_pane() {
        let mut app = fixture();
        assert!(
            !text_at(&app, 80, 4).contains("api:test"),
            "the queue is left out"
        );
        app.selected = Some(14);
        let s = text_at(&app, 80, 4);
        assert!(s.contains("web:vitest"), "the selected task is shown:\n{s}");
    }

    #[test]
    fn a_queue_past_u16_rows_draws() {
        let mut app = fixture();
        let t = snap(&mut app).queue[1].clone();
        snap(&mut app).queue = vec![t; 70_000];
        let s = text_at(&app, 80, 24);
        assert!(s.contains("of 70000"), "{s}");
    }

    #[test]
    fn cpu_feedback_wait_reason_renders_distinct_from_memory_backstop() {
        let mut app = fixture();
        snap(&mut app).queue[0].blocked = Some("cpu_feedback".into());
        snap(&mut app).queue[0].why =
            Some("needs 8 CPUs, 3 free: CPU feedback shrank the pool 24 -> 13".into());
        let s = text_at(&app, 120, 40);
        assert!(s.contains("cpu_feedback"), "{s}");
        assert_ne!(blocked_style("cpu_feedback"), blocked_style("backstop"));
        assert_ne!(blocked_style("cpu_feedback"), blocked_style("cpu"));
    }

    #[test]
    fn bursty_task_shows_now_peak_grant_mean_and_current_memory() {
        let mut app = fixture();
        let s = snap(&mut app);
        s.running.clear();
        let mut bursty = task(21, "demo", "web:e2e");
        bursty.cpus = 8;
        bursty.mem = 3000;
        bursty.current_mb = Some(420);
        bursty.peak_mb = 2140;
        bursty.cpu_ms = Some(140_000);
        bursty.cores = Some(1.4);
        bursty.cores_now = Some(0.3);
        bursty.cores_peak = Some(8.4);
        bursty.elapsed_s = 100.0;
        bursty.est_s = Some(240.0);

        let mut idle = task(22, "demo", "api:idle");
        idle.cpus = 8;
        idle.mem = 1000;
        idle.current_mb = Some(100);
        idle.peak_mb = 120;
        idle.cpu_ms = Some(20_000);
        idle.cores = Some(0.2);
        idle.cores_now = Some(0.2);
        idle.cores_peak = Some(1.0);
        idle.elapsed_s = 100.0;
        idle.est_s = Some(240.0);

        s.running = vec![bursty, idle];

        for (w, h) in [(160, 40), (120, 40)] {
            let buf = screen(&app, w, h);
            let out = dump(&buf);
            let row = out.lines().find(|l| l.contains("web:e2e")).unwrap();
            assert!(
                row.contains("0.3 · 8.4 / 8"),
                "{w}x{h}: bursty CPU shape missing from row:\n{out}"
            );
            assert!(
                row.contains("1.4"),
                "{w}x{h}: mean missing from row:\n{out}"
            );
            assert!(
                row.contains("420M"),
                "{w}x{h}: current memory missing from row:\n{out}"
            );
            assert!(
                row.contains("2.1/3.0G"),
                "{w}x{h}: peak/grant missing from row:\n{out}"
            );
            // Peak 8.4 >= 8 * 0.5: must not warn yellow despite low now (0.3) and mean (1.4).
            assert_ne!(
                style_of(&buf, "8.4").fg,
                Some(Color::Yellow),
                "{w}x{h}: bursty task reaching its grant should not warn yellow"
            );
            // Truly over-granted task (peak 1.0 < 8 * 0.5) warns yellow.
            assert_eq!(
                style_of(&buf, "1.0").fg,
                Some(Color::Yellow),
                "{w}x{h}: over-granted task peak should warn yellow"
            );
        }

        // Detail modal always shows now, peak, mean, and current + peak memory even when narrow.
        (app.selected, app.detail) = (Some(21), true);
        for (w, h) in [(80, 24), (120, 40)] {
            let out = text_at(&app, w, h);
            for want in ["0.3", "8.4", "1.4", "420 MB", "2140 MB"] {
                assert!(
                    out.contains(want),
                    "{w}x{h}: {want:?} missing from detail:\n{out}"
                );
            }
        }
    }

    #[test]
    fn missing_new_fields_fall_back_to_legacy_display() {
        // Older-server JSON omits every new optional field.
        let legacy_json = r#"{
            "schema": 1,
            "t_ms": 1000000,
            "sched": "group",
            "cpus_nominal": 8,
            "cpus_pool": 8,
            "cpus_outside": 0.0,
            "cpus_used": 6,
            "mem_budget_mb": 8000,
            "mem_reserved_mb": 3000,
            "mem_avail_mb": 5000,
            "load1": 2.4,
            "psi_cpu_pct": null,
            "mem_pressure": "normal",
            "mem_backstop": false,
            "head": null,
            "runs": [{"group": "g1", "label": "ci", "class": "gate", "thread": null, "done": 0, "running": 1, "queued": 0, "finish_in_s": 120.0}],
            "running": [{
                "id": 1,
                "group": "g1",
                "run": "ci",
                "task": "web:e2e",
                "class": "gate",
                "want_cpus": "6..6",
                "want_mem_mb": 3000,
                "want_mem_per_worker_mb": 0,
                "need_cpus": 6,
                "need_mem_mb": 3000,
                "cpus": 6,
                "mem_mb": 3000,
                "peak_mb": 2140,
                "cpu_ms": 199500,
                "cores": 2.1,
                "elapsed_s": 95.0,
                "expected_s": 240.0,
                "blocked": null,
                "why": null,
                "start_in_s": null,
                "start_at_least": false,
                "pid": 100,
                "pgid": 101,
                "enforce": "watchdog",
                "history_mb": 500,
                "history_cores": 2.5,
                "thread": null
            }],
            "queue": []
        }"#;
        let s: Snapshot = serde_json::from_str(legacy_json).unwrap();
        let mut app = App {
            snap: Some(s),
            ..Default::default()
        };
        let out = text_at(&app, 120, 40);
        let row = out.lines().find(|l| l.contains("web:e2e")).unwrap();
        assert!(row.contains("2.1/6"), "legacy CPU fallback missing:\n{out}");
        assert!(row.contains("2.1/3.0G"), "legacy mem missing:\n{out}");
        assert!(
            !out.contains("now·peak/cpu"),
            "new CPU header should not appear for legacy server:\n{out}"
        );
        let cpu_line = out.lines().find(|l| l.starts_with("CPU")).unwrap();
        assert!(
            !cpu_line.contains("busy"),
            "host busy peak should not appear for legacy server:\n{cpu_line}"
        );

        (app.selected, app.detail) = (Some(1), true);
        let det = text_at(&app, 80, 24);
        assert!(det.contains("using 2.1 cores on average"), "{det}");
    }

    #[test]
    fn narrow_widths_keep_mean_longest_and_clip_the_task_name_before_dropping_it() {
        let mut app = fixture();
        let s = snap(&mut app);
        s.running.truncate(1);
        let t = &mut s.running[0];
        t.task = "web:e2e".into();
        t.run = "fix-login".into();
        t.class = "gate".into();
        t.cpus = 8;
        t.mem = 3000;
        t.current_mb = Some(420);
        t.peak_mb = 2140;
        t.cores = Some(1.4);
        t.cores_now = Some(0.3);
        t.cores_peak = Some(8.4);

        let running_row = |app: &App, w: u16, name: &str| -> String {
            let out = text_at(app, w, 40);
            for line in out.lines() {
                assert!(
                    width(line) <= w as usize,
                    "width {w}: line overflowed ({} > {w}): {line:?}",
                    width(line)
                );
            }
            out.lines()
                .find(|l| l.contains(name))
                .unwrap_or("")
                .to_string()
        };

        let wide = running_row(&app, 120, "web:e2e");
        for want in ["0.3 · 8.4 / 8", "1.4", "420M", "2.1/3.0G", "gate"] {
            assert!(wide.contains(want), "wide lacks {want}:\n{wide}");
        }

        // The widest width at which each column is gone, sweeping 120 down to 50.
        let (mut class_gone, mut mem_gone, mut mean_gone) = (None, None, None);
        for w in (50..=120).rev() {
            let row = running_row(&app, w, "web:e2e");
            if !row.contains("gate") && class_gone.is_none() {
                class_gone = Some(w);
            }
            if !row.contains("420M") && mem_gone.is_none() {
                mem_gone = Some(w);
            }
            if !row.contains("1.4") && mean_gone.is_none() {
                mean_gone = Some(w);
            }
        }
        assert!(
            class_gone > mem_gone && mem_gone > mean_gone,
            "drop order must be class ({class_gone:?}), then current mem ({mem_gone:?}), then mean ({mean_gone:?})"
        );

        // The narrow ssh view keeps the mean beside now · peak / grant.
        for (w, h) in [(80, 24), (60, 15)] {
            let out = text_at(&app, w, h);
            let row = out.lines().find(|l| l.contains("web:e2e")).unwrap();
            for want in ["0.3 · 8.4 / 8", "1.4", "2.1/3.0G"] {
                assert!(row.contains(want), "{w}x{h} lacks {want}:\n{out}");
            }
        }

        // A long task name is clipped before the mean goes.
        let long = "platform-frontend-next:integration-native";
        snap(&mut app).running[0].task = long.into();
        let row = running_row(&app, 60, "platform-front");
        assert!(
            !row.contains(long),
            "60 cols should clip the long name: {row}"
        );
        assert!(row.contains("1.4"), "60 cols should keep the mean: {row}");
    }

    #[test]
    fn header_shows_host_busy_cores_high_water_mark_when_present() {
        let mut app = fixture();
        snap(&mut app).cores_busy_peak = Some(18.4);
        let out = text_at(&app, 120, 40);
        let cpu_line = out.lines().find(|l| l.starts_with("CPU")).unwrap();
        assert!(
            cpu_line.contains("18.4") && cpu_line.contains("busy"),
            "host busy peak missing from CPU header:\n{cpu_line}"
        );
        // Fits on narrow 80-col header without overflow.
        let narrow = text_at(&app, 80, 24);
        for line in narrow.lines() {
            assert!(width(line) <= 80, "overflowed 80 cols: {line:?}");
        }
    }

    #[test]
    fn unmeasured_task_shows_marker_and_daemon_figures_when_present() {
        let mut app = fixture();
        let s = snap(&mut app);
        let mut plain_unm = task(31, "deploy", "docker:deploy");
        plain_unm.cpus = 4;
        plain_unm.mem = 2000;
        plain_unm.current_mb = Some(8);
        plain_unm.peak_mb = 12;
        plain_unm.cores = Some(0.0);
        plain_unm.cores_now = Some(0.0);
        plain_unm.cores_peak = Some(0.1);
        plain_unm.unmeasured = Some(true);

        let mut daemon_unm = task(32, "deploy", "docker:build");
        daemon_unm.cpus = 4;
        daemon_unm.mem = 4000;
        daemon_unm.current_mb = Some(10);
        daemon_unm.peak_mb = 16;
        daemon_unm.cores = Some(0.0);
        daemon_unm.cores_now = Some(0.0);
        daemon_unm.cores_peak = Some(0.1);
        daemon_unm.unmeasured = Some(true);
        daemon_unm.daemon_current_mb = Some(180);
        daemon_unm.daemon_peak_mb = Some(350);
        daemon_unm.daemon_shared = Some(2);

        let mut regular = task(33, "deploy", "api:test");
        regular.cpus = 4;
        regular.mem = 1000;
        regular.current_mb = Some(200);
        regular.peak_mb = 400;
        regular.cores = Some(3.0);
        regular.cores_now = Some(3.2);
        regular.cores_peak = Some(3.8);

        s.running = vec![plain_unm, daemon_unm, regular];

        let buf = screen(&app, 140, 40);
        let out = dump(&buf);
        let r_plain = out.lines().find(|l| l.contains("docker:deploy")).unwrap();
        let r_daemon = out.lines().find(|l| l.contains("docker:build")).unwrap();
        let r_reg = out.lines().find(|l| l.contains("api:test")).unwrap();

        assert!(r_plain.contains("[unm]"), "marker missing:\n{r_plain}");
        assert!(r_daemon.contains("[unm]"), "marker missing:\n{r_daemon}");
        assert!(
            !r_reg.contains("[unm]"),
            "regular task must not be marked:\n{r_reg}"
        );

        // Daemon figures appear beside wrapper memory when available.
        assert!(
            r_daemon.contains("180M") && r_daemon.contains("350M") && r_daemon.contains("2sh"),
            "daemon figures missing from row:\n{r_daemon}"
        );
        // Unmeasured row must not warn yellow on low wrapper CPU.
        assert_ne!(
            style_of(&buf, "0.0 · 0.1 / 4").fg,
            Some(Color::Yellow),
            "unmeasured task wrapper CPU should not warn yellow"
        );

        // Detail modal explains unmeasured and shows daemon memory.
        (app.selected, app.detail) = (Some(32), true);
        let det = text_at(&app, 100, 30);
        assert!(
            det.contains("unmeasured"),
            "detail missing unmeasured:\n{det}"
        );
        assert!(
            det.contains("180 MB") && det.contains("350 MB"),
            "detail missing daemon memory:\n{det}"
        );

        // New server with daemon_anon_mb on Snapshot and daemon_anon_* on TaskView:
        // header shows daemon anon, running row prefers +da..., detail shows both anon and mem.
        let s = snap(&mut app);
        s.daemon_anon_mb = Some(420);
        s.running[1].daemon_anon_current_mb = Some(95);
        s.running[1].daemon_anon_peak_mb = Some(210);
        (app.selected, app.detail) = (None, false);

        let out_new = dump(&screen(&app, 140, 40));
        assert!(
            out_new.contains("daemon 420M anon"),
            "header missing daemon anon:\n{out_new}"
        );
        let r_daemon_new = out_new
            .lines()
            .find(|l| l.contains("docker:build"))
            .unwrap();
        assert!(
            r_daemon_new.contains("+da95M")
                && r_daemon_new.contains("+da210M")
                && r_daemon_new.contains("2sh"),
            "running row missing +da figures:\n{r_daemon_new}"
        );

        (app.selected, app.detail) = (Some(32), true);
        let det_new = text_at(&app, 100, 30);
        assert!(
            det_new.contains("daemon anon")
                && det_new.contains("95 MB now")
                && det_new.contains("210 MB peak"),
            "detail missing daemon anon line:\n{det_new}"
        );
        assert!(
            det_new.contains("daemon mem")
                && det_new.contains("180 MB now")
                && det_new.contains("350 MB peak"),
            "detail missing daemon mem line:\n{det_new}"
        );
    }

    fn layout_fixture() -> App {
        let mut app = fixture();
        let s = snap(&mut app);
        let t = &mut s.running[0];
        t.task = "platform:e2e-suite".into();
        t.run = "feat/top-layout".into();
        t.class = "background".into();
        t.cpus = 8;
        t.mem = 3000;
        t.current_mb = Some(420);
        t.peak_mb = 2140;
        t.cores = Some(1.4);
        t.cores_now = Some(0.3);
        t.cores_peak = Some(8.4);
        t.elapsed_s = 95.0;
        t.est_s = Some(240.0);
        app
    }

    fn press(app: &mut App, code: KeyCode) {
        assert!(!app.handle_key(code, KeyModifiers::NONE));
    }

    fn body_lines(screen: &str) -> Vec<&str> {
        // Skip the 3-line header (title + CPU + MEM).
        screen.lines().skip(3).collect()
    }

    fn has_section_heading(screen: &str, name: &str) -> bool {
        body_lines(screen).iter().any(|l| {
            l.contains('─')
                && (l.starts_with(name)
                    || l.starts_with(&format!("▸ {name}"))
                    || l.contains(&format!("  {name}"))
                    || l.contains(&format!("  ▸ {name}")))
        })
    }

    #[test]
    fn events_cycle_wide_narrow_hidden_at_160_and_80() {
        let mut app = layout_fixture();

        // --- 160x40 ---
        let wide_160 = text_at(&app, 160, 40);
        let wide_ev_row = wide_160
            .lines()
            .find(|l| l.contains("Runs") && l.contains("Events"))
            .unwrap_or_else(|| panic!("wide 160 must place Events beside Runs:\n{wide_160}"));
        let wide_ev_col = wide_ev_row.find("Events").unwrap();
        let wide_run_row = wide_160
            .lines()
            .find(|l| l.contains("platform:e2e-suite"))
            .unwrap();
        assert!(
            !wide_run_row.contains("420M") && !wide_run_row.contains("background"),
            "at 160 with wide Events, current mem and class drop by width:\n{wide_160}"
        );

        // First press of `e`: wide -> narrow.
        press(&mut app, KeyCode::Char('e'));
        let narrow_160 = text_at(&app, 160, 40);
        let narrow_ev_row = narrow_160
            .lines()
            .find(|l| l.contains("Runs") && l.contains("Events"))
            .unwrap_or_else(|| panic!("narrow 160 keeps Events beside Runs:\n{narrow_160}"));
        let narrow_ev_col = narrow_ev_row.find("Events").unwrap();
        assert!(
            narrow_ev_col > wide_ev_col,
            "narrow Events must give more horizontal room to tasks ({narrow_ev_col} <= {wide_ev_col}):\n{narrow_160}"
        );
        let narrow_run_row = narrow_160
            .lines()
            .find(|l| l.contains("platform:e2e-suite"))
            .unwrap();
        assert!(
            narrow_run_row.contains("420M"),
            "narrow Events gives Running enough width for current mem:\n{narrow_160}"
        );

        // Second press of `e`: narrow -> hidden.
        press(&mut app, KeyCode::Char('e'));
        let hidden_160 = text_at(&app, 160, 40);
        assert!(
            !has_section_heading(&hidden_160, "Events"),
            "hidden state has no Events heading:\n{hidden_160}"
        );
        let hidden_run_row = hidden_160
            .lines()
            .find(|l| l.contains("platform:e2e-suite"))
            .unwrap();
        assert!(
            hidden_run_row.contains("420M") && hidden_run_row.contains("background"),
            "hidden Events lets Running take full 160 cols so mem and class return:\n{hidden_160}"
        );

        // Third press of `e`: hidden -> wide (full cycle).
        press(&mut app, KeyCode::Char('e'));
        assert_eq!(text_at(&app, 160, 40), wide_160);

        // --- 80x24 ---
        let wide_80 = text_at(&app, 80, 24);
        assert!(
            has_section_heading(&wide_80, "Events")
                && wide_80.contains("ahead of api:test")
                && wide_80.contains("OOM")
                && wide_80.contains("backstop"),
            "default 80x24 keeps stacked Events with all fixture events:\n{wide_80}"
        );

        press(&mut app, KeyCode::Char('e')); // narrow
        let narrow_80 = text_at(&app, 80, 24);
        assert!(
            has_section_heading(&narrow_80, "Events"),
            "narrow 80x24 still shows Events:\n{narrow_80}"
        );
        assert!(
            narrow_80.contains("backstop") && !narrow_80.contains("ahead of api:test"),
            "narrow 80x24 trims stacked Events to the newest row:\n{narrow_80}"
        );

        press(&mut app, KeyCode::Char('e')); // hidden
        let hidden_80 = text_at(&app, 80, 24);
        assert!(
            !has_section_heading(&hidden_80, "Events") && !hidden_80.contains("backstop"),
            "hidden 80x24 removes Events completely:\n{hidden_80}"
        );

        press(&mut app, KeyCode::Char('e')); // wide
        assert_eq!(text_at(&app, 80, 24), wide_80);
    }

    #[test]
    fn focus_and_zoom_of_every_pane_at_80_and_160() {
        let mut app = layout_fixture();
        // Populate plenty of events so zooming Events visibly expands its history.
        for i in 0..25 {
            app.push_event(&serde_json::json!({
                "t": 1_000_000 + i * 1000,
                "ev": "want",
                "run": "feat/top-layout",
                "task": format!("ev-task-{i}"),
                "cpus": "1..1"
            }));
        }

        // Default focus starts on Running and Tab cycles Running -> Queue -> Events -> Runs -> Running.
        let panes = [
            (Sec::Running, "Running", "platform:e2e-suite"),
            (Sec::Queue, "Queue", "api:test"),
            (Sec::Events, "Events", "ev-task-24"),
            (Sec::Runs, "Runs", "fix-login"),
        ];
        let all_names = ["Runs", "Running", "Queue", "Events"];

        for (w, h) in [(80, 24), (160, 40)] {
            for (sec, name, sample_text) in panes {
                assert_eq!(app.focused, sec);
                let before = text_at(&app, w, h);
                // Focused pane carries a visible marker on its title; unfocused panes do not.
                let focused_line = body_lines(&before)
                    .into_iter()
                    .find(|l| l.contains(&format!("▸ {name}")));
                assert!(
                    focused_line.is_some(),
                    "{w}x{h}: focused pane {name} missing title marker:\n{before}"
                );
                for other in all_names.into_iter().filter(|&o| o != name) {
                    assert!(
                        !body_lines(&before)
                            .iter()
                            .any(|l| l.contains(&format!("▸ {other}"))),
                        "{w}x{h}: unfocused pane {other} must not have focus marker:\n{before}"
                    );
                }

                // Zoom shows only the focused pane and its content.
                press(&mut app, KeyCode::Char('z'));
                let zoomed = text_at(&app, w, h);
                for line in zoomed.lines() {
                    assert!(
                        width(line) <= w as usize,
                        "{w}x{h} zoom {name}: line overflowed: {line:?}"
                    );
                }
                assert!(
                    has_section_heading(&zoomed, name),
                    "{w}x{h}: zoomed {name} missing its heading:\n{zoomed}"
                );
                assert!(
                    zoomed.contains(sample_text),
                    "{w}x{h}: zoomed {name} missing {sample_text:?}:\n{zoomed}"
                );
                for other in all_names.into_iter().filter(|&o| o != name) {
                    assert!(
                        !has_section_heading(&zoomed, other),
                        "{w}x{h}: zoomed {name} must not render {other}:\n{zoomed}"
                    );
                }
                if sec == Sec::Running && w == 160 {
                    let row = zoomed
                        .lines()
                        .find(|l| l.contains("platform:e2e-suite"))
                        .unwrap();
                    assert!(
                        row.contains("420M") && row.contains("background"),
                        "zoomed Running at 160 gets full width for mem and class:\n{zoomed}"
                    );
                }
                if sec == Sec::Events {
                    // Zoomed Events fills the body and shows older events that didn't fit before.
                    assert!(
                        zoomed.contains("ev-task-10"),
                        "{w}x{h}: zoomed Events should show many more rows:\n{zoomed}"
                    );
                }

                // Pressing `z` again restores the exact pre-zoom screen.
                press(&mut app, KeyCode::Char('z'));
                assert_eq!(
                    text_at(&app, w, h),
                    before,
                    "{w}x{h}: unzooming {name} must restore previous layout"
                );

                // Move focus to the next pane.
                press(&mut app, KeyCode::Tab);
            }
            assert_eq!(app.focused, Sec::Running);
        }

        // Shift-Tab moves focus backward.
        press(&mut app, KeyCode::BackTab);
        assert_eq!(app.focused, Sec::Runs);
    }

    #[test]
    fn layout_state_survives_terminal_resize() {
        let mut app = layout_fixture();

        // Events narrow survives 160x40 -> 80x24 -> 160x40.
        press(&mut app, KeyCode::Char('e'));
        let narrow_160 = text_at(&app, 160, 40);
        let narrow_80 = text_at(&app, 80, 24);
        assert!(narrow_80.contains("backstop") && !narrow_80.contains("ahead of api:test"));
        assert_eq!(text_at(&app, 160, 40), narrow_160);

        // Events hidden survives 160x40 -> 80x24 -> 160x40.
        press(&mut app, KeyCode::Char('e'));
        let hidden_80 = text_at(&app, 80, 24);
        assert!(!has_section_heading(&hidden_80, "Events"));
        let hidden_160 = text_at(&app, 160, 40);
        assert!(!has_section_heading(&hidden_160, "Events"));
        let row = hidden_160
            .lines()
            .find(|l| l.contains("platform:e2e-suite"))
            .unwrap();
        assert!(row.contains("420M") && row.contains("background"));

        // Zoom on Queue survives 160x40 -> 80x24 -> 160x40 and restores Events hidden on unzoom.
        press(&mut app, KeyCode::Tab); // Running -> Queue (Events is hidden)
        assert_eq!(app.focused, Sec::Queue);
        let before_zoom = text_at(&app, 160, 40);
        press(&mut app, KeyCode::Char('z'));
        for (w, h) in [(160, 40), (80, 24), (160, 40)] {
            let out = text_at(&app, w, h);
            assert!(has_section_heading(&out, "Queue"), "{w}x{h}:\n{out}");
            assert!(!has_section_heading(&out, "Running"), "{w}x{h}:\n{out}");
            assert!(!has_section_heading(&out, "Runs"), "{w}x{h}:\n{out}");
            assert!(!has_section_heading(&out, "Events"), "{w}x{h}:\n{out}");
        }
        press(&mut app, KeyCode::Char('z'));
        assert_eq!(text_at(&app, 160, 40), before_zoom);
    }

    #[test]
    fn key_hints_and_edge_cases_work_cleanly() {
        let mut app = layout_fixture();
        app.version = "0.9.1".into();

        // Title bar fits within 80 and 160 cols, and each layout key visibly updates the frame.
        for (w, h) in [(80, 24), (160, 40)] {
            let base = text_at(&app, w, h);
            let top = base.lines().next().unwrap();
            assert!(width(top) <= w as usize, "{w}: {top:?}");

            press(&mut app, KeyCode::Char('e'));
            assert_ne!(text_at(&app, w, h), base, "{w}x{h}: `e` must update layout");
            press(&mut app, KeyCode::Char('0'));

            press(&mut app, KeyCode::Tab);
            assert_ne!(
                text_at(&app, w, h),
                base,
                "{w}x{h}: `Tab` must move visible focus"
            );
            press(&mut app, KeyCode::BackTab);

            press(&mut app, KeyCode::Char('z'));
            assert_ne!(text_at(&app, w, h), base, "{w}x{h}: `z` must zoom");
            press(&mut app, KeyCode::Char('z'));
        }

        // Zooming Running restricts task selection to Running; Esc closes detail before unzooming.
        press(&mut app, KeyCode::Char('z'));
        press(&mut app, KeyCode::Down);
        assert_eq!(app.selected, Some(11));
        press(&mut app, KeyCode::Down);
        assert_eq!(app.selected, Some(12));
        press(&mut app, KeyCode::Down);
        assert_eq!(
            app.selected,
            Some(12),
            "queued tasks excluded while Running is zoomed"
        );
        press(&mut app, KeyCode::Enter);
        assert!(app.detail);
        press(&mut app, KeyCode::Esc);
        assert!(!app.detail && app.zoomed, "first Esc closes detail only");
        press(&mut app, KeyCode::Esc);
        assert!(!app.zoomed, "second Esc unzooms");

        // Focusing Events, zooming it, then cycling Events to hidden unzooms and moves focus.
        app.focused = Sec::Events;
        press(&mut app, KeyCode::Char('z'));
        assert!(app.zoomed);
        press(&mut app, KeyCode::Char('e')); // wide -> narrow (still zoomed on Events)
        assert!(app.zoomed && app.focused == Sec::Events);
        press(&mut app, KeyCode::Char('e')); // narrow -> hidden
        assert!(!app.zoomed);
        assert_ne!(app.focused, Sec::Events);

        // `0` restores all panes, resets Events to wide, and clears zoom.
        press(&mut app, KeyCode::Char('z'));
        press(&mut app, KeyCode::Char('0'));
        assert!(!app.zoomed);
        assert_eq!(app.events_mode, EventsMode::Wide);
        assert!(!app.is_hidden(Sec::Events));

        // No panics across every terminal size in any layout mode.
        for mode in [EventsMode::Wide, EventsMode::Narrow, EventsMode::Hidden] {
            app.events_mode = mode;
            app.zoomed = false;
            for (w, h) in SIZES {
                screen(&app, w, h);
            }
        }
        app.show_all();
        app.zoomed = true;
        for sec in Sec::ALL {
            app.focused = sec;
            for (w, h) in SIZES {
                screen(&app, w, h);
            }
        }
    }

    #[test]
    fn focus_and_zoom_handle_hidden_panes_cleanly() {
        let mut app = layout_fixture();

        // Tab steps over a hidden pane: Queue -> Runs when Events is hidden.
        press(&mut app, KeyCode::Char('4')); // hide Events
        press(&mut app, KeyCode::Tab); // Running -> Queue
        assert_eq!(app.focused, Sec::Queue);
        press(&mut app, KeyCode::Tab); // skips hidden Events -> Runs
        assert_eq!(app.focused, Sec::Runs);
        let out = text_at(&app, 120, 30);
        assert!(
            body_lines(&out).iter().any(|l| l.contains("▸ Runs")),
            "focus marker should land on Runs after skipping hidden Events:\n{out}"
        );
        assert!(!has_section_heading(&out, "Events"));
        press(&mut app, KeyCode::BackTab); // skips hidden Events -> Queue
        assert_eq!(app.focused, Sec::Queue);

        // Hiding the currently focused pane via 1-4 moves focus to a visible pane (and unzooms).
        press(&mut app, KeyCode::Char('0'));
        press(&mut app, KeyCode::BackTab); // Queue -> Running
        assert_eq!(app.focused, Sec::Running);
        press(&mut app, KeyCode::Char('2')); // hide Running
        assert_eq!(app.focused, Sec::Queue);
        let after_hide = text_at(&app, 120, 30);
        assert!(!has_section_heading(&after_hide, "Running"));
        assert!(
            body_lines(&after_hide)
                .iter()
                .any(|l| l.contains("▸ Queue")),
            "hiding focused Running must move focus marker to Queue:\n{after_hide}"
        );
        press(&mut app, KeyCode::Char('z')); // zoom Queue
        assert!(app.zoomed);
        press(&mut app, KeyCode::Char('3')); // hide zoomed Queue -> unzoom and focus Events
        assert!(!app.zoomed);
        assert_eq!(app.focused, Sec::Events);
        let after_hide_zoomed = text_at(&app, 120, 30);
        assert!(has_section_heading(&after_hide_zoomed, "Runs"));
        assert!(has_section_heading(&after_hide_zoomed, "Events"));
        assert!(!has_section_heading(&after_hide_zoomed, "Queue"));

        // Pressing `z` when all four panes are hidden is a no-op; unhiding one focuses it and allows zoom.
        press(&mut app, KeyCode::Char('1')); // hide Runs
        press(&mut app, KeyCode::Char('4')); // hide Events (now all 4 hidden)
        let all_hidden = text_at(&app, 120, 30);
        assert!(all_hidden.contains("all panes hidden"), "{all_hidden}");
        press(&mut app, KeyCode::Char('z'));
        assert!(!app.zoomed);
        assert_eq!(text_at(&app, 120, 30), all_hidden);

        press(&mut app, KeyCode::Char('3')); // unhide Queue
        assert_eq!(app.focused, Sec::Queue);
        let one_shown = text_at(&app, 120, 30);
        assert!(has_section_heading(&one_shown, "Queue"), "{one_shown}");
        press(&mut app, KeyCode::Char('z'));
        assert!(app.zoomed);
        let zoomed_queue = text_at(&app, 120, 30);
        assert!(
            has_section_heading(&zoomed_queue, "Queue") && zoomed_queue.contains("api:test"),
            "{zoomed_queue}"
        );
    }

    #[test]
    fn parse_size_accepts_positive_wxh_and_rejects_bad_values() {
        assert_eq!(parse_size("80x24"), Some((80, 24)));
        assert_eq!(parse_size("160x40"), Some((160, 40)));
        assert_eq!(parse_size("1x1"), Some((1, 1)));
        for bad in [
            "", "80", "80x", "x24", "0x24", "80x0", "0x0", "-80x24", "+80x24", "80x24x1", "80X24",
            "abcxdef", "99999x24", "80x99999", " 80x24", "80x24 ",
        ] {
            assert_eq!(parse_size(bad), None, "{bad:?} must be rejected");
        }
    }
}
