//! Terminal UI shell for the GDELT downloader.
//!
//! The terminal is owned by one `Tui` on the UI thread. Work happens on other
//! threads and reports through a `Sink`, which is a cheap clone of the same
//! channel. Nothing is shared by reference, so no locks are involved.

use std::collections::VecDeque;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph, Wrap};
use ratatui::Frame;

const LOG_CAP: usize = 500;
const TICK: Duration = Duration::from_millis(100);
const CHROME: u16 = 14; // header 4 + log 7 + footer 1 + item borders 2

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

#[derive(Debug)]
enum Msg {
    Headline(String),
    Status(String),
    Log(String),
    Begin(usize),
    Item(usize, Item),
    Finish,
}

#[derive(Debug, Default, Clone)]
struct Item {
    name: String,
    done: u64,
    total: u64,
    status: &'static str,
}

impl Item {
    fn fraction(&self) -> f64 {
        if self.total == 0 {
            return if self.status == "done" || self.status == "skipped" {
                1.0
            } else {
                0.0
            };
        }
        (self.done as f64 / self.total as f64).clamp(0.0, 1.0)
    }

    fn label(&self) -> &'static str {
        match self.status {
            "queued" => "queued",
            "running" => "downloading",
            "converting" => "converting",
            "done" => "done",
            "skipped" => "already have",
            "failed" => "FAILED",
            _ => "",
        }
    }
}

fn status_color(status: &str) -> Color {
    match status {
        "done" => Color::Green,
        "skipped" => Color::DarkGray,
        "failed" => Color::Red,
        "running" | "converting" => Color::Cyan,
        _ => Color::Gray,
    }
}

#[derive(Default)]
struct State {
    headline: String,
    status: String,
    log: VecDeque<String>,
    items: Vec<Item>,
    finished: bool,
    offset: usize,
    follow: bool,
    start: Option<Instant>,
}

impl State {
    fn settled(&self) -> usize {
        self.items
            .iter()
            .filter(|i| i.status == "done" || i.status == "skipped")
            .count()
    }
}

// ---------------------------------------------------------------------------
// Sink: the write side. Cheap to clone, safe to move to any thread.
// ---------------------------------------------------------------------------

#[pyclass]
pub struct Sink {
    tx: Sender<Msg>,
}

#[pymethods]
impl Sink {
    fn headline(&self, text: &str) {
        let _ = self.tx.send(Msg::Headline(text.to_string()));
    }

    fn status(&self, text: &str) {
        let _ = self.tx.send(Msg::Status(text.to_string()));
    }

    fn log(&self, line: &str) {
        let _ = self.tx.send(Msg::Log(line.to_string()));
    }

    fn begin(&self, count: usize) {
        let _ = self.tx.send(Msg::Begin(count));
    }

    #[pyo3(signature = (index, name, done=0, total=0, status="queued"))]
    fn item(&self, index: usize, name: &str, done: u64, total: u64, status: &str) {
        let status: &'static str = match status {
            "done" => "done",
            "failed" => "failed",
            "skipped" => "skipped",
            "converting" => "converting",
            "running" => "running",
            _ => "queued",
        };
        let _ = self.tx.send(Msg::Item(
            index,
            Item {
                name: name.to_string(),
                done,
                total,
                status,
            },
        ));
    }

    fn finish(&self) {
        let _ = self.tx.send(Msg::Finish);
    }
}

// ---------------------------------------------------------------------------
// Tui: the read side plus the event loop.
// ---------------------------------------------------------------------------

#[pyclass]
pub struct Tui {
    // pyclass needs Sync; the drain lock is held only inside the event loop.
    rx: Mutex<Receiver<Msg>>,
    tx: Sender<Msg>,
    state: State,
    last_area: Rect,
}

/// Restores the terminal even if the UI unwinds through an error or panic.
struct TermGuard;

impl Drop for TermGuard {
    fn drop(&mut self) {
        ratatui::restore();
    }
}

#[pymethods]
impl Tui {
    #[new]
    fn new() -> Self {
        let (tx, rx) = channel();
        Self {
            rx: Mutex::new(rx),
            tx,
            state: State::default(),
            last_area: Rect::default(),
        }
    }

    /// Write handle to hand to worker threads.
    fn sink(&self) -> Sink {
        Sink {
            tx: self.tx.clone(),
        }
    }

    /// Run the progress screen until the work finishes or the user quits.
    /// Returns False if the user cancelled.
    ///
    /// The GIL is released around every wait for input. Without that, a Python
    /// worker thread calling `Sink.finish` could never run and this would spin
    /// forever, because the work it is waiting for runs on the other side of
    /// the GIL.
    fn run(&mut self, py: Python<'_>) -> PyResult<bool> {
        if self.state.start.is_none() {
            self.state.start = Some(Instant::now());
        }
        let _guard = TermGuard;
        let mut terminal = ratatui::init();
        let mut quit = false;

        while !quit && !self.state.finished {
            terminal.draw(|frame| self.render(frame))?;
            self.drain();

            if py.detach(|| event::poll(TICK))? {
                if let Event::Key(key) = py.detach(event::read)? {
                    if key.kind == KeyEventKind::Release {
                        continue;
                    }
                    if self.on_key(key) {
                        quit = true;
                    }
                }
            }
        }

        // Final paint so the last state stays visible after we restore.
        terminal.draw(|frame| self.render(frame))?;
        Ok(self.state.finished)
    }

    /// Modal single-line text prompt. Returns None if the user pressed Esc.
    fn field(&mut self, label: &str, default: &str) -> PyResult<Option<String>> {
        let _guard = TermGuard;
        let mut terminal = ratatui::init();
        let mut buf = default.to_string();

        let result = loop {
            terminal.draw(|frame| self.render_field(frame, label, &buf))?;
            self.drain();

            if !event::poll(TICK)? {
                continue;
            }
            let Event::Key(key) = event::read()? else {
                continue;
            };
            if key.kind == KeyEventKind::Release {
                continue;
            }
            match key.code {
                KeyCode::Esc => break None,
                KeyCode::Enter => break Some(std::mem::take(&mut buf)),
                KeyCode::Backspace => {
                    buf.pop();
                }
                KeyCode::Char(c) if !key.modifiers.contains(KeyModifiers::CONTROL) => buf.push(c),
                _ => {}
            }
        };

        Ok(result)
    }

    /// Modal list. Returns the chosen index, or None if cancelled.
    fn menu(&mut self, title: &str, options: Vec<String>) -> PyResult<Option<usize>> {
        let _guard = TermGuard;
        if options.is_empty() {
            return Ok(None);
        }
        let mut terminal = ratatui::init();
        let mut cursor = 0usize;

        let result = loop {
            terminal.draw(|frame| self.render_menu(frame, title, &options, cursor))?;
            self.drain();

            if !event::poll(TICK)? {
                continue;
            }
            let Event::Key(key) = event::read()? else {
                continue;
            };
            if key.kind == KeyEventKind::Release {
                continue;
            }
            match key.code {
                KeyCode::Esc | KeyCode::Char('q') => break None,
                KeyCode::Enter => break Some(cursor),
                KeyCode::Up | KeyCode::Char('k') => cursor = cursor.saturating_sub(1),
                KeyCode::Down | KeyCode::Char('j') => cursor = (cursor + 1).min(options.len() - 1),
                _ => {}
            }
        };

        Ok(result)
    }
}

impl Tui {
    fn drain(&mut self) {
        // Collect under the lock, then apply, since apply needs &mut self.
        let mut pending = Vec::new();
        if let Ok(rx) = self.rx.lock() {
            while let Ok(msg) = rx.try_recv() {
                pending.push(msg);
            }
        }
        for msg in pending {
            self.apply(msg);
        }
    }

    fn apply(&mut self, msg: Msg) {
        match msg {
            Msg::Headline(text) => self.state.headline = text,
            Msg::Status(text) => self.state.status = text,
            Msg::Log(line) => {
                if self.state.log.len() == LOG_CAP {
                    self.state.log.pop_front();
                }
                self.state.log.push_back(line);
            }
            Msg::Begin(count) => {
                self.state.items = (0..count).map(|_| Item::default()).collect();
                self.state.offset = 0;
                self.state.follow = true;
                self.state.start = Some(Instant::now());
                self.state.finished = false;
            }
            Msg::Item(index, item) => {
                if let Some(slot) = self.state.items.get_mut(index) {
                    *slot = item;
                }
            }
            Msg::Finish => self.state.finished = true,
        }
    }

    /// Returns true when the user asked to quit.
    fn on_key(&mut self, key: KeyEvent) -> bool {
        match key.code {
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => return true,
            KeyCode::Char('q') | KeyCode::Esc => return true,
            KeyCode::Up | KeyCode::Char('k') => self.scroll(-1),
            KeyCode::Down | KeyCode::Char('j') => self.scroll(1),
            KeyCode::PageUp => self.scroll(-10),
            KeyCode::PageDown => self.scroll(10),
            KeyCode::Home => {
                self.state.offset = 0;
                self.state.follow = false;
            }
            KeyCode::End => self.state.follow = true,
            _ => {}
        }
        false
    }

    fn scroll(&mut self, delta: isize) {
        let max_offset = self
            .state
            .items
            .len()
            .saturating_sub(self.last_area.height.saturating_sub(CHROME) as usize);
        let next = (self.state.offset as isize + delta).clamp(0, max_offset as isize);
        self.state.offset = next as usize;
        self.state.follow = next as usize == max_offset;
    }

    fn render(&mut self, frame: &mut Frame) {
        self.last_area = frame.area();
        let chunks = Layout::vertical([
            Constraint::Length(4),
            Constraint::Min(3),
            Constraint::Length(7),
            Constraint::Length(1),
        ])
        .split(self.last_area);

        self.render_header(frame, chunks[0]);
        self.render_items(frame, chunks[1]);
        self.render_log(frame, chunks[2]);
        frame.render_widget(
            Paragraph::new(Span::styled(
                " q quit · ↑↓ scroll · pgup/pgdn",
                Style::default().fg(Color::DarkGray),
            )),
            chunks[3],
        );
    }

    fn render_header(&self, frame: &mut Frame, area: Rect) {
        let done = self.state.settled();
        let total = self.state.items.len();
        let bytes: u64 = self.state.items.iter().map(|i| i.total).sum();
        let moved: u64 = self.state.items.iter().map(|i| i.done).sum();

        let rate = match self.state.start {
            Some(t) if moved > 0 && t.elapsed().as_secs_f64() > 0.5 => format!(
                " · {:.1} MB/s",
                moved as f64 / t.elapsed().as_secs_f64() / 1e6
            ),
            _ => String::new(),
        };

        let status = if self.state.status.is_empty() {
            String::new()
        } else {
            format!(
                "{} · {done}/{total} files · {}/{} · {rate} · {}",
                self.state.status,
                human(moved),
                human(bytes),
                human_secs(self.state.start),
            )
        };

        frame.render_widget(
            Paragraph::new(vec![
                Line::from(Span::styled(
                    self.state.headline.clone(),
                    Style::default().add_modifier(Modifier::BOLD),
                )),
                Line::from(Span::styled(status, Style::default().fg(Color::DarkGray))),
            ])
            .block(Block::default().borders(Borders::ALL).title(" GDELT ")),
            area,
        );
    }

    fn render_items(&mut self, frame: &mut Frame, area: Rect) {
        let height = area.height.saturating_sub(2) as usize;
        if height == 0 {
            return;
        }
        if self.state.follow {
            self.state.offset = self.state.items.len().saturating_sub(height);
        }
        let max_offset = self.state.items.len().saturating_sub(height);
        if self.state.offset > max_offset {
            self.state.offset = max_offset;
        }

        let name_width = self
            .state
            .items
            .iter()
            .map(|i| i.name.len())
            .max()
            .unwrap_or(10)
            .clamp(10, 44);
        let bar_width = (area.width as usize)
            .saturating_sub(name_width + 2 + 14 + 2 + 13)
            .clamp(4, 28);

        let mut lines: Vec<Line> = Vec::with_capacity(height);
        for item in self.state.items.iter().skip(self.state.offset).take(height) {
            let amount = if item.total > 0 {
                format!("{}/{}", human(item.done), human(item.total))
            } else {
                human(item.done)
            };
            let mut spans = vec![Span::raw(format!(" {:<name_width$} ", item.name))];
            spans.extend(bar(item.fraction(), bar_width));
            spans.push(Span::raw(format!(" {amount:>13} ")));
            spans.push(Span::styled(
                format!(" {:<12}", item.label()),
                Style::default().fg(status_color(item.status)),
            ));
            lines.push(Line::from(spans));
        }

        let title = format!(
            " work ({}/{}) ",
            self.state.settled(),
            self.state.items.len()
        );
        frame.render_widget(
            Paragraph::new(lines).block(Block::default().borders(Borders::ALL).title(title)),
            area,
        );
    }

    fn render_log(&self, frame: &mut Frame, area: Rect) {
        let height = area.height.saturating_sub(2) as usize;
        let lines: Vec<Line> = self
            .state
            .log
            .iter()
            .skip(self.state.log.len().saturating_sub(height))
            .map(|text| log_line(text))
            .collect();
        frame.render_widget(
            Paragraph::new(lines)
                .block(Block::default().borders(Borders::ALL).title(" log "))
                .wrap(Wrap { trim: true }),
            area,
        );
    }

    fn render_field(&self, frame: &mut Frame, label: &str, buf: &str) {
        let area = centered(60, 3, frame.area());
        frame.render_widget(Clear, area);
        frame.render_widget(
            Paragraph::new(format!("{buf}█")).block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(format!(" {label} "))
                    .border_style(Style::default().fg(Color::Cyan)),
            ),
            area,
        );
    }

    fn render_menu(&self, frame: &mut Frame, title: &str, options: &[String], cursor: usize) {
        // The modal is the first thing drawn, so it cannot rely on last_area.
        let full = frame.area();
        let area = centered(70, (options.len() as u16 + 2).min(full.height), full);
        frame.render_widget(Clear, area);
        let lines: Vec<Line> = options
            .iter()
            .enumerate()
            .map(|(i, text)| {
                if i == cursor {
                    Line::from(Span::styled(
                        format!(" > {text}"),
                        Style::default()
                            .fg(Color::Black)
                            .bg(Color::Cyan)
                            .add_modifier(Modifier::BOLD),
                    ))
                } else {
                    Line::from(format!("   {text}"))
                }
            })
            .collect();
        frame.render_widget(
            Paragraph::new(lines).block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(format!(" {title} "))
                    .border_style(Style::default().fg(Color::Cyan)),
            ),
            area,
        );
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn bar(fraction: f64, width: usize) -> Vec<Span<'static>> {
    let width = width.max(4);
    let filled = ((fraction * width as f64).round() as usize).min(width);
    vec![
        Span::styled("█".repeat(filled), Style::default().fg(Color::Cyan)),
        Span::styled(
            "░".repeat(width - filled),
            Style::default().fg(Color::DarkGray),
        ),
    ]
}

fn human(bytes: u64) -> String {
    let mut value = bytes as f64;
    for unit in ["B", "KB", "MB", "GB", "TB"] {
        if value < 1024.0 || unit == "TB" {
            return if unit == "B" {
                format!("{value:.0}{unit}")
            } else {
                format!("{value:.1}{unit}")
            };
        }
        value /= 1024.0;
    }
    unreachable!()
}

fn human_secs(start: Option<Instant>) -> String {
    match start {
        Some(t) => {
            let secs = t.elapsed().as_secs();
            format!("{}m{:02}s", secs / 60, secs % 60)
        }
        None => "0s".to_string(),
    }
}

fn log_line(text: &str) -> Line<'static> {
    let lower = text.to_ascii_lowercase();
    let color = if lower.contains("fail") || lower.contains("error") {
        Color::Red
    } else if lower.contains("skip") || lower.contains("have") {
        Color::DarkGray
    } else if lower.starts_with("done") || lower.contains("ok") {
        Color::Green
    } else {
        Color::Gray
    };
    Line::from(Span::styled(text.to_string(), Style::default().fg(color)))
}

fn centered(width: u16, height: u16, area: Rect) -> Rect {
    let w = width.min(area.width);
    let h = height.min(area.height);
    Rect {
        x: area.x + (area.width - w) / 2,
        y: area.y + (area.height - h) / 2,
        width: w,
        height: h,
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Tui>()?;
    m.add_class::<Sink>()?;
    Ok(())
}
