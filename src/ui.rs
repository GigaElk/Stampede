use crate::metrics::Snapshot;
use anyhow::{Context, Result};
use crossterm::{
    event::{self, Event, KeyCode},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use owo_colors::OwoColorize;
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    widgets::{Block, Borders, Paragraph, Sparkline},
    Terminal,
};
use std::{
    io::{self, IsTerminal},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::watch;

#[derive(Clone)]
pub struct Controls {
    pub stop: Arc<AtomicBool>,
    pub burst: Arc<AtomicBool>,
    pub rate_bits: Arc<AtomicU64>,
}

impl Controls {
    pub fn rate(&self) -> f64 {
        f64::from_bits(self.rate_bits.load(Ordering::Relaxed))
    }
    fn set_rate(&self, rate: f64) {
        self.rate_bits.store(rate.to_bits(), Ordering::Relaxed);
    }
}

pub fn start(
    tui: bool,
    no_color: bool,
    mut snapshots: watch::Receiver<Snapshot>,
    controls: Controls,
) -> Result<tokio::task::JoinHandle<Result<()>>> {
    if tui && (!io::stdout().is_terminal() || !io::stdin().is_terminal()) {
        anyhow::bail!("--tui requires an interactive terminal");
    }
    if tui {
        Ok(tokio::task::spawn_blocking(move || {
            dashboard(snapshots, controls)
        }))
    } else {
        Ok(tokio::spawn(async move {
            while snapshots.changed().await.is_ok() {
                let s = snapshots.borrow_and_update().clone();
                let line = format!(
                    "active={} sent/s={} ok/s={} errors/s={} p95={:.2}ms",
                    s.active, s.sent, s.ok, s.errors, s.p95_ms
                );
                if no_color {
                    println!("{line}");
                } else if s.errors > 0 {
                    println!("{}", line.red());
                } else {
                    println!("{}", line.cyan());
                }
            }
            Ok(())
        }))
    }
}

fn dashboard(snapshots: watch::Receiver<Snapshot>, controls: Controls) -> Result<()> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    if let Err(e) = execute!(stdout, EnterAlternateScreen) {
        disable_raw_mode()?;
        return Err(e.into());
    }
    let result = (|| -> Result<()> {
        let mut terminal =
            Terminal::new(CrosstermBackend::new(stdout)).context("initializing terminal")?;
        let mut history = Vec::new();
        let mut active_history = Vec::new();
        let mut latency_history = Vec::new();
        let mut last_epoch = 0;
        while !controls.stop.load(Ordering::Relaxed) {
            let s = snapshots.borrow().clone();
            if s.epoch_ms != last_epoch {
                last_epoch = s.epoch_ms;
                history.push(s.sent);
                active_history.push(s.active.max(0) as u64);
                latency_history.push((s.p95_ms * 1000.0) as u64);
                if history.len() > 120 {
                    history.remove(0);
                }
                if active_history.len() > 120 {
                    active_history.remove(0);
                }
                if latency_history.len() > 120 {
                    latency_history.remove(0);
                }
            }
            terminal.draw(|f| {
                let chunks = Layout::default().direction(Direction::Vertical).constraints([Constraint::Length(5), Constraint::Length(4), Constraint::Length(4), Constraint::Length(4), Constraint::Min(4)]).split(f.area());
                f.render_widget(Paragraph::new(format!("Active VUs: {}    requests/s: {}    p95: {:.2} ms    errors/s: {}\nRate: {:.2}    [b] burst  [+/-] rate  [q] stop", s.active, s.sent, s.p95_ms, s.errors, controls.rate())).block(Block::default().borders(Borders::ALL).title("Stampede")), chunks[0]);
                f.render_widget(Sparkline::default().data(&history).block(Block::default().borders(Borders::ALL).title("Requests/sec")), chunks[1]);
                f.render_widget(Sparkline::default().data(&active_history).block(Block::default().borders(Borders::ALL).title("Active VUs")), chunks[2]);
                f.render_widget(Sparkline::default().data(&latency_history).block(Block::default().borders(Borders::ALL).title("p95 latency (microseconds)")), chunks[3]);
                f.render_widget(Paragraph::new(s.recent_errors.join("\n")).block(Block::default().borders(Borders::ALL).title("Recent errors")), chunks[4]);
            })?;
            if event::poll(Duration::from_millis(100))? {
                if let Event::Key(key) = event::read()? {
                    match key.code {
                        KeyCode::Char('q') => controls.stop.store(true, Ordering::Relaxed),
                        KeyCode::Char('b') => {
                            controls.burst.fetch_xor(true, Ordering::Relaxed);
                        }
                        KeyCode::Char('+') | KeyCode::Char('=') => {
                            controls.set_rate((controls.rate() * 1.1).min(1_000_000.0))
                        }
                        KeyCode::Char('-') => controls.set_rate((controls.rate() / 1.1).max(0.001)),
                        _ => {}
                    }
                }
            }
        }
        Ok(())
    })();
    let leave = execute!(io::stdout(), LeaveAlternateScreen);
    let raw = disable_raw_mode();
    result?;
    leave?;
    raw?;
    Ok(())
}

pub fn summary(s: &Snapshot, no_color: bool) {
    let title = "Final summary";
    if no_color {
        println!("{title}");
    } else {
        println!("{}", title.green().bold());
    }
    println!(
        "sent={} ok={} errors={} disconnects={} dropped telemetry={}",
        s.sent, s.ok, s.errors, s.disconnects, s.dropped_events
    );
    println!(
        "bytes tx={} rx={}  latency p50/p95/p99={:.2}/{:.2}/{:.2} ms",
        s.bytes_tx, s.bytes_rx, s.p50_ms, s.p95_ms, s.p99_ms
    );
}
