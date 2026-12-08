use anyhow::{Context, Result};
use chrono::Utc;
use hdrhistogram::Histogram;
use serde::Serialize;
use std::{
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufWriter},
    sync::{mpsc, watch},
};

#[derive(Debug)]
pub enum Event {
    Active(i32),
    Sent,
    Ok {
        latency_us: u64,
        tx: u64,
        rx: u64,
    },
    Error {
        vu: usize,
        category: String,
        detail: String,
    },
}

#[derive(Clone)]
pub struct Reporter {
    tx: mpsc::Sender<(Event, Option<chrono::DateTime<Utc>>)>,
    dropped: Arc<AtomicU64>,
}

impl Reporter {
    pub fn send(&self, event: Event) {
        let time = matches!(&event, Event::Error { .. }).then(Utc::now);
        if self.tx.try_send((event, time)).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct Snapshot {
    pub timestamp: String,
    pub epoch_ms: i64,
    pub active: i64,
    pub sent: u64,
    pub ok: u64,
    pub errors: u64,
    pub disconnects: u64,
    pub bytes_tx: u64,
    pub bytes_rx: u64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub dropped_events: u64,
    #[serde(skip)]
    pub recent_errors: Vec<String>,
}

fn timestamp() -> (String, i64) {
    let now = Utc::now();
    (
        now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        now.timestamp_millis(),
    )
}

#[derive(Serialize)]
struct ErrorLog<'a> {
    timestamp: String,
    epoch_ms: i64,
    vu: usize,
    category: &'a str,
    detail: &'a str,
}

pub async fn start(
    dir: &Path,
    csv_path: Option<&Path>,
) -> Result<(
    Reporter,
    watch::Receiver<Snapshot>,
    tokio::task::JoinHandle<Result<Snapshot>>,
)> {
    tokio::fs::create_dir_all(dir)
        .await
        .with_context(|| format!("creating log directory {}", dir.display()))?;
    let summary = BufWriter::new(tokio::fs::File::create(dir.join("summary.jsonl")).await?);
    let errors = BufWriter::new(tokio::fs::File::create(dir.join("errors.jsonl")).await?);
    if csv_path
        .is_some_and(|path| path == dir.join("summary.jsonl") || path == dir.join("errors.jsonl"))
    {
        anyhow::bail!("CSV path must differ from JSONL log paths");
    }
    let mut csv = if let Some(path) = csv_path {
        let mut file = BufWriter::new(
            tokio::fs::File::create(path)
                .await
                .with_context(|| format!("creating CSV {}", path.display()))?,
        );
        file.write_all(b"timestamp,epoch_ms,active,sent,ok,errors,disconnects,bytes_tx,bytes_rx,p50_ms,p95_ms,p99_ms,dropped_events\n").await?;
        Some(file)
    } else {
        None
    };
    let (tx, mut rx) = mpsc::channel::<(Event, Option<chrono::DateTime<Utc>>)>(16_384);
    let (snapshot_tx, snapshot_rx) = watch::channel(Snapshot::default());
    let dropped = Arc::new(AtomicU64::new(0));
    let dropped_task = dropped.clone();
    let task = tokio::spawn(async move {
        let (mut summary, mut errors) = (summary, errors);
        let mut total = Snapshot::default();
        let mut bucket = Snapshot::default();
        let mut all_hist = Histogram::<u64>::new(3)?;
        let mut bucket_hist = Histogram::<u64>::new(3)?;
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.tick().await;
        loop {
            tokio::select! {
                event = rx.recv() => match event {
                    Some((Event::Active(n), _)) => { total.active += i64::from(n); bucket.active = total.active; }
                    Some((Event::Sent, _)) => { total.sent += 1; bucket.sent += 1; }
                    Some((Event::Ok { latency_us, tx, rx }, _)) => {
                        total.ok += 1; bucket.ok += 1;
                        total.bytes_tx += tx; bucket.bytes_tx += tx; total.bytes_rx += rx; bucket.bytes_rx += rx;
                        all_hist.record(latency_us.max(1))?; bucket_hist.record(latency_us.max(1))?;
                    }
                    Some((Event::Error { vu, category, detail }, time)) => {
                        total.errors += 1; bucket.errors += 1;
                        if category == "SocketDisconnected" { total.disconnects += 1; bucket.disconnects += 1; }
                        let time = time.expect("errors have an occurrence timestamp");
                        let timestamp = time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
                        let epoch_ms = time.timestamp_millis();
                        let line = serde_json::to_string(&ErrorLog { timestamp, epoch_ms, vu, category: &category, detail: &detail })?;
                        errors.write_all(line.as_bytes()).await?; errors.write_all(b"\n").await?;
                        total.recent_errors.push(format!("{category}: {detail}"));
                        if total.recent_errors.len() > 5 { total.recent_errors.remove(0); }
                    }
                    None => break,
                },
                _ = ticker.tick() => {
                    stamp(&mut bucket, &bucket_hist, dropped_task.load(Ordering::Relaxed));
                    summary.write_all(serde_json::to_string(&bucket)?.as_bytes()).await?;
                    summary.write_all(b"\n").await?;
                    write_csv(&mut csv, &bucket).await?;
                    summary.flush().await?; errors.flush().await?;
                    if let Some(file) = &mut csv { file.flush().await?; }
                    let mut display = bucket.clone();
                    display.recent_errors = total.recent_errors.clone();
                    let _ = snapshot_tx.send(display);
                    bucket = Snapshot { active: total.active, ..Snapshot::default() };
                    bucket_hist.reset();
                }
            }
        }
        stamp(
            &mut bucket,
            &bucket_hist,
            dropped_task.load(Ordering::Relaxed),
        );
        summary
            .write_all(serde_json::to_string(&bucket)?.as_bytes())
            .await?;
        summary.write_all(b"\n").await?;
        write_csv(&mut csv, &bucket).await?;
        summary.flush().await?;
        errors.flush().await?;
        if let Some(file) = &mut csv {
            file.flush().await?;
        }
        stamp(&mut total, &all_hist, dropped_task.load(Ordering::Relaxed));
        Ok(total)
    });
    Ok((Reporter { tx, dropped }, snapshot_rx, task))
}

async fn write_csv(csv: &mut Option<BufWriter<tokio::fs::File>>, s: &Snapshot) -> Result<()> {
    if let Some(file) = csv {
        file.write_all(
            format!(
                "{},{},{},{},{},{},{},{},{},{},{},{},{}\n",
                s.timestamp,
                s.epoch_ms,
                s.active,
                s.sent,
                s.ok,
                s.errors,
                s.disconnects,
                s.bytes_tx,
                s.bytes_rx,
                s.p50_ms,
                s.p95_ms,
                s.p99_ms,
                s.dropped_events
            )
            .as_bytes(),
        )
        .await?;
    }
    Ok(())
}

fn stamp(snapshot: &mut Snapshot, histogram: &Histogram<u64>, dropped: u64) {
    (snapshot.timestamp, snapshot.epoch_ms) = timestamp();
    snapshot.p50_ms = histogram.value_at_quantile(0.50) as f64 / 1000.0;
    snapshot.p95_ms = histogram.value_at_quantile(0.95) as f64 / 1000.0;
    snapshot.p99_ms = histogram.value_at_quantile(0.99) as f64 / 1000.0;
    snapshot.dropped_events = dropped;
}

pub fn category(error: &anyhow::Error) -> String {
    let text = format!("{error:#}");
    for kind in [
        "HandshakeTimeout",
        "ConnectionRefused",
        "SocketDisconnected",
        "AckTimeout",
        "PayloadSerializeError",
    ] {
        if text.contains(kind) {
            return kind.to_owned();
        }
    }
    if let Some(start) = text.find("HttpStatus(") {
        if let Some(end) = text[start..].find(')') {
            return text[start..=start + end].to_owned();
        }
    }
    if text.to_lowercase().contains("connection refused") {
        "ConnectionRefused".into()
    } else {
        "TransportError".into()
    }
}
