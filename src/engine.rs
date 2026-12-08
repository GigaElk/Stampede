use crate::{
    cli::RateMode,
    config::{seconds, Config},
    metrics::{self, Event, Reporter},
    protocols,
    ui::{self, Controls},
};
use anyhow::{bail, Context, Result};
use rand::Rng;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::{watch, Mutex},
    time::Instant,
};

fn client(c: &Config) -> Result<reqwest::Client> {
    let mut headers = reqwest::header::HeaderMap::new();
    for header in &c.headers {
        let (name, value) = header.split_once(':').context("headers must be KEY:VALUE")?;
        headers.append(
            reqwest::header::HeaderName::from_bytes(name.trim().as_bytes())?,
            reqwest::header::HeaderValue::from_str(value.trim())?,
        );
    }
    Ok(reqwest::Client::builder()
        .default_headers(headers)
        .build()?)
}

pub async fn check(mut c: Config) -> Result<()> {
    c.wait_ack = true;
    let client = client(&c)?;
    let mut target = protocols::connect(&c, &client, 0)
        .await
        .context("connectivity check failed")?;
    let body = protocols::payload(c.body.as_deref().unwrap_or(""), 0, 0)?;
    let reply = target
        .send(&body, 0)
        .await
        .context("sample request failed")?;
    println!(
        "Connected; sample succeeded ({} bytes sent, {} bytes received)",
        reply.tx, reply.rx
    );
    if let Some(response) = reply.response {
        println!("Response: {response}");
    }
    Ok(())
}

pub async fn run(c: Config) -> Result<()> {
    protocols::payload(c.body.as_deref().unwrap_or(""), 0, 0)?;
    for step in &c.join {
        let (_, body) = step.split_once('=').context("invalid join step")?;
        let expanded = protocols::payload(body, 0, 0)?;
        serde_json::from_str::<serde_json::Value>(&expanded).context("invalid join JSON")?;
    }
    let client = client(&c)?;
    let duration = seconds(c.duration.as_deref().unwrap_or("60s"))?;
    let ramp = seconds(c.ramp_up.as_deref().unwrap_or("0"))?;
    let burst_at = c.burst_at.as_deref().map(seconds).transpose()?;
    let dir = c.log_dir.clone().unwrap_or_else(|| {
        format!("logs/{}", chrono::Utc::now().format("%Y%m%dT%H%M%S%.3fZ")).into()
    });
    let (reporter, snapshots, collector) = metrics::start(&dir, c.csv.as_deref()).await?;
    let controls = Controls {
        stop: Arc::new(AtomicBool::new(false)),
        burst: Arc::new(AtomicBool::new(false)),
        rate_bits: Arc::new(AtomicU64::new(c.rate.unwrap_or(1.0).to_bits())),
    };
    let display = match ui::start(c.tui, c.no_color, snapshots, controls.clone()) {
        Ok(handle) => handle,
        Err(e) => {
            drop(reporter);
            collector.await??;
            return Err(e);
        }
    };
    let users = c.users.unwrap_or(100);
    let c = Arc::new(c);
    let start = Instant::now();
    let (stop_tx, stop_rx) = watch::channel(false);
    let next_global = Arc::new(Mutex::new(start));
    let mut workers = tokio::task::JoinSet::new();
    for vu in 0..users {
        let delay = ramp.mul_f64(vu as f64 / users as f64);
        workers.spawn(worker(
            vu,
            c.clone(),
            client.clone(),
            reporter.clone(),
            controls.clone(),
            stop_rx.clone(),
            next_global.clone(),
            start,
            delay,
            burst_at,
        ));
    }
    let deadline = tokio::time::sleep(duration);
    tokio::pin!(deadline);
    let mut worker_failure = None;
    loop {
        tokio::select! {
            _ = &mut deadline => break,
            result = tokio::signal::ctrl_c() => { result.context("installing Ctrl-C handler")?; break; },
            _ = tokio::time::sleep(Duration::from_millis(100)) => {
                if controls.stop.load(Ordering::Relaxed) { break; }
                if display.is_finished() { break; }
            }
            result = workers.join_next() => {
                if let Some(Err(e)) = result { worker_failure = Some(e); break; }
                if workers.is_empty() { break; }
            }
        }
    }
    controls.stop.store(true, Ordering::Relaxed);
    let _ = stop_tx.send(true);
    while let Some(result) = workers.join_next().await {
        if let Err(e) = result {
            worker_failure = Some(e);
        }
    }
    drop(reporter);
    let total = collector.await.context("metrics task failed")??;
    display.await.context("display task failed")??;
    ui::summary(&total, c.no_color);
    println!("Logs: {}", dir.display());
    if let Some(e) = worker_failure {
        return Err(e.into());
    }
    if total.dropped_events > 0 {
        bail!("telemetry was dropped; results are incomplete");
    }
    if let Some(limit) = c.fail_on_error_rate {
        let denominator = total.ok + total.errors;
        if denominator > 0 && 100.0 * total.errors as f64 / denominator as f64 > limit {
            bail!("error rate exceeded {limit}%");
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn worker(
    vu: usize,
    c: Arc<Config>,
    client: reqwest::Client,
    reporter: Reporter,
    controls: Controls,
    mut stop: watch::Receiver<bool>,
    global: Arc<Mutex<Instant>>,
    start: Instant,
    delay: Duration,
    burst_at: Option<Duration>,
) {
    tokio::select! { _ = tokio::time::sleep(delay) => {}, _ = stop.changed() => return }
    let mut seq = 0;
    let mut next_user = Instant::now();
    while !*stop.borrow() {
        let connection = tokio::select! {
            result = protocols::connect(&c, &client, vu) => result,
            _ = stop.changed() => return,
        };
        let mut target = match connection {
            Ok(target) => target,
            Err(error) => {
                reporter.send(Event::Error {
                    vu,
                    category: metrics::category(&error),
                    detail: format!("{error:#}"),
                });
                tokio::select! { _ = tokio::time::sleep(Duration::from_secs(1)) => {}, _ = stop.changed() => return }
                continue;
            }
        };
        reporter.send(Event::Active(1));
        let mut churn_at = Instant::now() + Duration::from_secs(10);
        loop {
            if *stop.borrow() {
                break;
            }
            let wait_until = if c.rate_mode.unwrap_or(RateMode::PerUser) == RateMode::Global {
                let mut next = tokio::select! {
                    guard = global.lock() => guard,
                    _ = stop.changed() => break,
                };
                tokio::select! {
                    _ = tokio::time::sleep_until(*next) => {},
                    _ = stop.changed() => break,
                }
                let now = Instant::now();
                *next = now + rate_interval(&c, &controls, start, burst_at);
                *next
            } else {
                let slot = next_user.max(Instant::now());
                next_user = slot + rate_interval(&c, &controls, start, burst_at);
                slot
            };
            let jitter = c.jitter.unwrap_or(0).min(i64::MAX as u64 / 2) as i64;
            let offset = if jitter == 0 {
                0
            } else {
                rand::thread_rng().gen_range(-jitter..=jitter)
            };
            let delay = wait_until.saturating_duration_since(Instant::now());
            let delay = if offset < 0 {
                delay.saturating_sub(Duration::from_millis(offset.unsigned_abs()))
            } else {
                delay.saturating_add(Duration::from_millis(offset as u64))
            };
            tokio::select! { _ = tokio::time::sleep(delay) => {}, _ = stop.changed() => break }
            let body = match protocols::payload(c.body.as_deref().unwrap_or(""), vu, seq) {
                Ok(body) => body,
                Err(error) => {
                    reporter.send(Event::Error {
                        vu,
                        category: "PayloadSerializeError".into(),
                        detail: format!("{error:#}"),
                    });
                    break;
                }
            };
            reporter.send(Event::Sent);
            let began = Instant::now();
            let result = tokio::select! {
                result = target.send(&body, seq) => Some(result),
                _ = stop.changed() => None,
            };
            match result {
                Some(Ok(reply)) => reporter.send(Event::Ok {
                    latency_us: began.elapsed().as_micros().min(u64::MAX as u128) as u64,
                    tx: reply.tx,
                    rx: reply.rx,
                }),
                Some(Err(error)) => {
                    reporter.send(Event::Error {
                        vu,
                        category: metrics::category(&error),
                        detail: format!("{error:#}"),
                    });
                    break;
                }
                None => break,
            }
            seq += 1;
            if Instant::now() >= churn_at {
                churn_at = Instant::now() + Duration::from_secs(10);
                if rand::thread_rng().gen_bool(c.churn.unwrap_or(0.0) / 100.0) {
                    break;
                }
            }
        }
        reporter.send(Event::Active(-1));
    }
}

fn rate_interval(
    c: &Config,
    controls: &Controls,
    start: Instant,
    burst_at: Option<Duration>,
) -> Duration {
    let spike =
        controls.burst.load(Ordering::Relaxed) || burst_at.is_some_and(|at| start.elapsed() >= at);
    let rate = controls.rate()
        * if spike {
            c.burst_multiplier.unwrap_or(2.0)
        } else {
            1.0
        };
    Duration::from_secs_f64((1.0 / rate).min(31_536_000.0))
}
