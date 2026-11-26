//! Connect the existing PAR2 and analytics components without adding storage work to their callbacks.
use std::{
    cell::Cell,
    path::Path,
    sync::{Arc, mpsc::Receiver},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use uuid::Uuid;

use super::{Capture, Epoch, FRAME, Frame, MAX_EDITIONS, ObservationId, Trade, capture};
use crate::{
    analytics::{self, HistoricalRevision, Notice, SeriesConfig, Value},
    market_data as md,
};

pub struct Fixture {
    source: md::synthetic::Session,
    analytics: analytics::Analytics,
    series: analytics::SeriesId,
    notices: Receiver<Notice>,
    notice_health: analytics::Delivery,
    pub epoch: Epoch,
}

#[derive(Serialize)]
pub struct Sample {
    pub offered_frames: u64,
    pub applied_trades: u64,
    pub live_digest: String,
    pub live_samples: usize,
    pub live_p50_ns: u128,
    pub live_p95_ns: u128,
    pub live_p99_ns: u128,
    pub candle_p99_ns: Option<u128>,
    pub offer_p99_ns: u128,
    pub scheduling_p99_ns: Option<u128>,
    pub producer_seconds: f64,
}

impl Fixture {
    pub fn new(
        stream: Uuid,
        epoch: Uuid,
        predecessor: Option<Uuid>,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Self> {
        ensure!(
            from.date_naive() == (until - TimeDelta::nanoseconds(1)).date_naive(),
            "fixture must fit one UTC trading date"
        );
        let policy = md::Policy {
            subscriptions: 1,
            books: 1,
            heartbeat_timeout: std::time::Duration::from_secs(3600),
            ..md::Policy::default()
        };
        let source = md::synthetic::Session::new(1, Instant::now(), policy)?;
        let generation = source.engine.catalog_generation();
        let binding = md::synthetic::binding(0, generation, 1);
        let calendar = Arc::new(analytics::Calendar::new(
            Uuid::from_u128(0x50415243414c31),
            1,
            "Etc/UTC",
            from.date_naive(),
            from.date_naive(),
            &[analytics::Session {
                id: 1,
                volume_session: 1,
                date: from.date_naive(),
                kind: analytics::SessionKind::Regular,
                open: from,
                close: until,
            }],
        )?);
        let config = SeriesConfig {
            binding,
            connection: source.engine.connection(),
            calendar,
            session_kind: analytics::SessionKind::Regular,
            specification: Uuid::from_u128(0x5041525350454331),
            method: analytics::Method::Trades,
            clock: analytics::Clock::Exchange,
            complete_trades: true,
            minimum_seconds: 1,
            frames: vec![FRAME],
        };
        let epoch = Epoch {
            stream,
            epoch,
            predecessor,
            series: config.identity(),
            catalog_generation: generation,
            catalog_version: binding.catalog_version,
            from,
            until,
        };
        epoch.validate()?;
        let mut analytics = analytics::Analytics::new(analytics::Limits {
            series: 1,
            frames: 1,
            candles: 1024,
            samples: 65_536,
            allowed_lateness: TimeDelta::seconds(1),
            correction_window: TimeDelta::seconds(3),
            ..analytics::Limits::default()
        })?;
        let series = analytics.register(config)?;
        analytics.coverage(series, from)?;
        let (notices, notice_health) = analytics.publication(4096)?;
        Ok(Self {
            source,
            analytics,
            series,
            notices,
            notice_health,
            epoch,
        })
    }

    pub fn capture(&self, path: &Path, queue: usize, byte_limit: u64) -> Result<Capture> {
        capture(path, self.epoch.clone(), queue, byte_limit)
    }

    /// The same normalized input, source state and analytics run with or without the history subscriber.
    pub fn run(&mut self, events: u64, rate: u32, history: Option<&Capture>) -> Result<Sample> {
        self.run_inner(events, rate, history, false)
    }

    pub fn run_paced(
        &mut self,
        events: u64,
        rate: u32,
        history: Option<&Capture>,
    ) -> Result<Sample> {
        self.run_inner(events, rate, history, true)
    }

    fn run_inner(
        &mut self,
        events: u64,
        rate: u32,
        history: Option<&Capture>,
        paced: bool,
    ) -> Result<Sample> {
        use sha2::{Digest, Sha256};
        ensure!(
            (1..=100_000).contains(&events) && (1..=100_000).contains(&rate),
            "synthetic slice permits up to 100K frames at 100K/s logical feed time"
        );
        let start = self.epoch.from;
        ensure!(
            i64::try_from(events.div_ceil(u64::from(rate)))?
                == (self.epoch.until - start).num_seconds(),
            "fixture does not cover the declared synthetic window"
        );
        let fixture = md::synthetic::Synthetic::new(
            md::synthetic::Config {
                instruments: 1,
                events,
                rate,
                trade_share: 100,
                depth_every: 0,
                ..md::synthetic::Config::default()
            },
            start.date_naive(),
            Some(start),
        )?;
        let mut latencies = Vec::with_capacity(events as usize);
        let mut candle_samples = Vec::with_capacity(events as usize);
        let mut offer_samples = Vec::with_capacity(events as usize);
        let mut scheduling = Vec::with_capacity(if paced { events as usize } else { 0 });
        let mut count = 0;
        let mut digest = Sha256::new();
        let producer_start = Instant::now();
        let mut last_group = None;
        {
            let trade = Cell::new(None);
            let error = Cell::new(None);
            let candle_sample = Cell::new(None);
            let mut watermark = start;
            let mut bridge = analytics::Bridge::new(1, |update: analytics::Update| {
                let Value::Trade { price, quantity } = update.input.value else {
                    return false;
                };
                let Some(exchange) = update.input.times.exchange else {
                    return false;
                };
                trade.set(Some(Trade {
                    id: ObservationId::SourceSequence {
                        scope: self.epoch.epoch,
                        sequence: update.input.id.number,
                    },
                    exchange,
                    provider: update.input.times.provider,
                    received: update.input.times.received_utc,
                    trading_date: update.input.trading_date,
                    price,
                    quantity,
                }));
                let measured = Instant::now();
                let next = DateTime::from_timestamp(exchange.timestamp(), 0)
                    .expect("synthetic exchange second");
                let advanced = if next > watermark {
                    watermark = next;
                    self.analytics.advance(watermark)
                } else {
                    Ok(())
                };
                let result = advanced.and_then(|()| update.apply(&mut self.analytics));
                candle_sample.set(Some(measured.elapsed().as_nanos()));
                match result {
                    Ok(()) => true,
                    Err(cause) => {
                        error.set(Some(cause));
                        false
                    }
                }
            })?;
            let lease = self
                .source
                .subscription(0)
                .context("missing synthetic subscription")?;
            bridge.route(lease, self.series, analytics::Method::Trades)?;
            for record in fixture {
                let group = record.due.as_millis() as u64;
                if paced && last_group != Some(group) {
                    let due = producer_start + Duration::from_millis(group);
                    if let Some(wait) = due.checked_duration_since(Instant::now()) {
                        std::thread::sleep(wait);
                    }
                    last_group = Some(group);
                }
                let received = start + TimeDelta::from_std(record.due)?;
                let frame = md::Frame::new(record.bytes(), received, Instant::now())?;
                let timing = Instant::now();
                if paced {
                    let due = producer_start + Duration::from_millis(group);
                    scheduling.push(timing.saturating_duration_since(due).as_nanos());
                }
                self.source.on_frame(&frame, &mut bridge)?;
                if let Some(error) = error.take() {
                    return Err(error.into());
                }
                let accepted = trade.take();
                let offering = Instant::now();
                drain(&self.notices, &self.notice_health, accepted, history);
                offer_samples.push(offering.elapsed().as_nanos());
                latencies.push(timing.elapsed().as_nanos());
                if let Some(value) = candle_sample.take() {
                    candle_samples.push(value);
                }
                if let Some(value) = accepted {
                    count += 1;
                    digest.update(value.price.to_le_bytes());
                    digest.update(value.quantity.to_le_bytes());
                    digest.update(value.exchange.timestamp_micros().to_le_bytes());
                }
            }
        }
        self.analytics.advance(self.epoch.until)?;
        drain(&self.notices, &self.notice_health, None, history);
        self.analytics
            .advance(self.epoch.until + TimeDelta::seconds(1))?;
        drain(&self.notices, &self.notice_health, None, history);
        let page = self.analytics.reader().latest_n(self.series, FRAME, 1024)?;
        for value in page.candles {
            digest.update(serde_json::to_vec(&value)?);
        }
        let producer_seconds = producer_start.elapsed().as_secs_f64();
        latencies.sort_unstable();
        candle_samples.sort_unstable();
        offer_samples.sort_unstable();
        scheduling.sort_unstable();
        let quantile =
            |percentile: usize| latencies[(latencies.len() * percentile).div_ceil(100) - 1];
        let p99 = |samples: &[u128]| {
            samples
                .len()
                .checked_sub(1)
                .map(|_| samples[(samples.len() * 99).div_ceil(100) - 1])
        };
        Ok(Sample {
            offered_frames: events,
            applied_trades: count,
            live_digest: hex::encode(digest.finalize()),
            live_samples: latencies.len(),
            live_p50_ns: quantile(50),
            live_p95_ns: quantile(95),
            live_p99_ns: quantile(99),
            candle_p99_ns: p99(&candle_samples),
            offer_p99_ns: p99(&offer_samples).unwrap_or(0),
            scheduling_p99_ns: p99(&scheduling),
            producer_seconds,
        })
    }
}

fn drain(
    notices: &Receiver<Notice>,
    health: &analytics::Delivery,
    mut trade: Option<Trade>,
    capture: Option<&Capture>,
) {
    if health.needs_snapshot()
        && let Some(capture) = capture
    {
        capture.discontinuity();
    }
    let mut editions = Vec::new();
    for notice in notices.try_iter() {
        let edition = match notice {
            Notice::Completed(key, value) => HistoricalRevision {
                key,
                revision: value.revision,
                value: Some(value),
            },
            Notice::Corrected(key, value, revision) => HistoricalRevision {
                key,
                revision,
                value,
            },
            Notice::Gap(..) | Notice::Reset(..) => {
                if let Some(capture) = capture {
                    capture.discontinuity();
                }
                continue;
            }
            _ => continue,
        };
        if let Some(capture) = capture {
            editions.push(edition);
            if editions.len() == MAX_EDITIONS {
                capture.offer(Frame::data(trade.take(), std::mem::take(&mut editions)));
            }
        }
    }
    if let Some(capture) = capture
        && (trade.is_some() || !editions.is_empty())
    {
        capture.offer(Frame::data(trade, editions));
    }
}
