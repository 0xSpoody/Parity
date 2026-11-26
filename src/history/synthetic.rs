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

use super::{
    Capture, Epoch, Evidence, FRAME, Frame, HistoryEvent, MAX_EDITIONS, ObservationId,
    ObservationRecord, Payload, Trade, capture,
};
use crate::{
    analytics::{self, HistoricalRevision, Notice, SeriesConfig, Value},
    gateway, market_data as md,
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
    pub normalization_p99_ns: Option<u128>,
    pub market_apply_p99_ns: Option<u128>,
    pub scheduling_max_ns: Option<u128>,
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
        Self::with_method(
            stream,
            epoch,
            predecessor,
            from,
            until,
            analytics::Method::Trades,
            vec![FRAME],
        )
    }

    pub fn with_method(
        stream: Uuid,
        epoch: Uuid,
        predecessor: Option<Uuid>,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        method: analytics::Method,
        frames: Vec<analytics::Timeframe>,
    ) -> Result<Self> {
        ensure!(
            from.date_naive() == (until - TimeDelta::nanoseconds(1)).date_naive(),
            "fixture must fit one UTC trading date"
        );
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
        Self::with_calendar(
            stream,
            epoch,
            predecessor,
            from..until,
            method,
            frames,
            calendar,
        )
    }

    pub fn with_calendar(
        stream: Uuid,
        epoch: Uuid,
        predecessor: Option<Uuid>,
        coverage: std::ops::Range<DateTime<Utc>>,
        method: analytics::Method,
        frames: Vec<analytics::Timeframe>,
        calendar: Arc<analytics::Calendar>,
    ) -> Result<Self> {
        let (from, until) = (coverage.start, coverage.end);
        let slot = reference_slot(method);
        let policy = md::Policy {
            subscriptions: slot + 1,
            books: slot + 1,
            heartbeat_timeout: std::time::Duration::from_secs(3600),
            ..md::Policy::default()
        };
        let source = md::synthetic::Session::new(slot + 1, Instant::now(), policy)?;
        let generation = source.engine.catalog_generation();
        let binding = md::synthetic::binding(slot, generation, 1);
        let config = SeriesConfig {
            binding,
            connection: source.engine.connection(),
            calendar,
            session_kind: analytics::SessionKind::Regular,
            specification: Uuid::from_u128(0x5041525350454331),
            method,
            clock: analytics::Clock::Exchange,
            complete_trades: method == analytics::Method::Trades,
            minimum_seconds: 1,
            frames,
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
            backfill: None,
        };
        epoch.validate()?;
        let mut analytics = analytics::Analytics::new(analytics::Limits {
            series: 1,
            frames: config.frames.len(),
            candles: 1024,
            samples: 65_536,
            allowed_lateness: TimeDelta::seconds(1),
            correction_window: TimeDelta::seconds(3),
            ..analytics::Limits::default()
        })?;
        let series = analytics.register(config)?;
        if method == analytics::Method::Trades {
            analytics.coverage(series, from)?;
        }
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
        let mut normalization = Vec::with_capacity(events as usize);
        let mut market_apply = Vec::with_capacity(events as usize);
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
                if let Some(stages) = self.source.on_frame(&frame, &mut bridge)? {
                    normalization
                        .push(u128::from(stages.decode_ns) + u128::from(stages.normalize_ns));
                    market_apply.push(u128::from(
                        stages.apply_ns.saturating_sub(stages.handoff_ns),
                    ));
                }
                if let Some(error) = error.take() {
                    return Err(error.into());
                }
                let accepted = trade.take();
                let offering = Instant::now();
                drain(
                    &self.notices,
                    &self.notice_health,
                    Frame::data(accepted, Vec::new()),
                    history,
                    None,
                );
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
        drain(
            &self.notices,
            &self.notice_health,
            Frame::data(None, Vec::new()),
            history,
            None,
        );
        self.analytics
            .advance(self.epoch.until + TimeDelta::seconds(1))?;
        drain(
            &self.notices,
            &self.notice_health,
            Frame::data(None, Vec::new()),
            history,
            None,
        );
        let page = self.analytics.reader().latest_n(self.series, FRAME, 1024)?;
        for value in page.candles {
            digest.update(serde_json::to_vec(&value)?);
        }
        let producer_seconds = producer_start.elapsed().as_secs_f64();
        latencies.sort_unstable();
        candle_samples.sort_unstable();
        offer_samples.sort_unstable();
        scheduling.sort_unstable();
        normalization.sort_unstable();
        market_apply.sort_unstable();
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
            normalization_p99_ns: p99(&normalization),
            market_apply_p99_ns: p99(&market_apply),
            scheduling_max_ns: scheduling.last().copied(),
            producer_seconds,
        })
    }

    /// The fixtures enter through the real PAR2 decoder, market state and candle bridge.
    pub fn mixed(
        &mut self,
        events: u64,
        rate: u32,
        evidence: Evidence,
        history: Option<&Capture>,
    ) -> Result<MixedSample> {
        ensure!(
            (1..=100_000).contains(&events) && (1..=100_000).contains(&rate),
            "invalid mixed fixture rate or count"
        );
        let start = self.epoch.from;
        let samples = (1..=events).map(|sequence| {
            let at = start
                + TimeDelta::nanoseconds(
                    ((sequence - 1) * 1_000_000_000 / u64::from(rate)) as i64 + 123,
                );
            (at, at.date_naive())
        });
        self.calendar_samples(samples, evidence, history)
    }

    pub fn calendar_samples(
        &mut self,
        samples: impl IntoIterator<Item = (DateTime<Utc>, chrono::NaiveDate)>,
        evidence: Evidence,
        history: Option<&Capture>,
    ) -> Result<MixedSample> {
        self.forward_samples(samples, evidence, history, None)
    }

    pub fn gateway_routes(
        &self,
    ) -> [(md::Binding, gateway::Field, Option<analytics::SeriesKey>); 5] {
        let binding = md::synthetic::binding(
            reference_slot(self.epoch.series.method),
            self.epoch.catalog_generation,
            self.epoch.catalog_version,
        );
        [
            (binding, gateway::Field::Quote, None),
            (binding, gateway::Field::Statistics, None),
            (binding, gateway::Field::Trades, None),
            (binding, gateway::Field::Depth, None),
            (
                binding,
                gateway::Field::Candles(FRAME),
                Some(self.epoch.series),
            ),
        ]
    }

    /// Feed the existing gateway and history subscribers from one normalized callback.
    pub fn forward_samples(
        &mut self,
        samples: impl IntoIterator<Item = (DateTime<Utc>, chrono::NaiveDate)>,
        evidence: Evidence,
        history: Option<&Capture>,
        gateway: Option<&gateway::FeedSender>,
    ) -> Result<MixedSample> {
        let start = self.epoch.from;
        let slot = reference_slot(self.epoch.series.method);
        let lease = self
            .source
            .subscription(slot)
            .context("missing fixture subscription")?;
        let samples = samples.into_iter();
        let mut latencies = Vec::with_capacity(samples.size_hint().0.min(100_000));
        let started = Instant::now();
        let mut watermark = start;
        let mut output = gateway.map(|sink| gateway::MarketConsumer {
            reader: self.source.engine.reader(),
            sink: sink.clone(),
        });
        let notice_sink = gateway.map(|sink| (self.epoch.catalog_generation, sink));
        {
            let mut bridge = analytics::Bridge::new(1, |update: analytics::Update| {
                if let Some(at) = update.input.times.exchange
                    && let Some(next) = DateTime::from_timestamp(at.timestamp(), 0)
                    && next > watermark
                {
                    if self.analytics.advance(next).is_err() {
                        return false;
                    }
                    watermark = next;
                }
                update.apply(&mut self.analytics).is_ok()
            })?;
            bridge.route(lease, self.series, self.epoch.series.method)?;
            for (index, (at, date)) in samples.enumerate() {
                ensure!(
                    index < 100_000 && (start..self.epoch.until).contains(&at),
                    "mixed fixture exceeds admitted bounds"
                );
                let frame = md::synthetic::history_record(slot as u32, index as u64 + 1, at, date)?;
                let now = Instant::now();
                let mut subscriber = MixedSubscriber {
                    bridge: &mut bridge,
                    record: None,
                    capture: history.map(|_| (&self.epoch, evidence)),
                    output: output.as_mut(),
                };
                self.source.on_frame(&frame, &mut subscriber)?;
                let record = subscriber.record.transpose()?;
                drain(
                    &self.notices,
                    &self.notice_health,
                    record.map_or_else(
                        || Frame::data(None, Vec::new()),
                        |record| Frame::observed(record, Vec::new()),
                    ),
                    history,
                    notice_sink,
                );
                latencies.push(now.elapsed().as_nanos());
            }
        }
        self.analytics.advance(self.epoch.until)?;
        drain(
            &self.notices,
            &self.notice_health,
            Frame::data(None, Vec::new()),
            history,
            notice_sink,
        );
        self.analytics
            .advance(self.epoch.until + TimeDelta::seconds(2))?;
        drain(
            &self.notices,
            &self.notice_health,
            Frame::data(None, Vec::new()),
            history,
            notice_sink,
        );
        let live = self
            .analytics
            .reader()
            .latest_n(self.series, FRAME, 1024)?
            .candles;
        ensure!(!latencies.is_empty(), "empty mixed fixture");
        latencies.sort_unstable();
        Ok(MixedSample {
            events: latencies.len() as u64,
            elapsed_seconds: started.elapsed().as_secs_f64(),
            p99_ns: latencies[latencies.len().saturating_mul(99).div_ceil(100) - 1],
            candle_count: live.len(),
        })
    }

    pub fn capture_market_status(
        &mut self,
        (at, date): (DateTime<Utc>, chrono::NaiveDate),
        ordinal: u64,
        status: md::TradingStatus,
        evidence: Evidence,
        history: &Capture,
    ) -> Result<()> {
        let now = Instant::now();
        let connection = self.source.engine.connection();
        self.source
            .engine
            .control(connection, md::FeedControl::MarketStatus(status), now)?;
        let binding = md::synthetic::binding(
            reference_slot(self.epoch.series.method),
            self.epoch.catalog_generation,
            self.epoch.catalog_version,
        );
        let received = md::Times {
            exchange: None,
            provider: None,
            received_utc: at,
            received: now,
            normalized: now,
        };
        let event = HistoryEvent {
            connection,
            sequence: None,
            trading_date: date,
            times: received,
            payload: Payload::MarketStatus { status },
        };
        let id = ObservationId::Capture {
            epoch: self.epoch.epoch,
            ordinal,
        };
        let record = ObservationRecord::control(
            &self.epoch,
            binding,
            event,
            id,
            analytics::Clock::ExchangeOrReception,
            evidence,
        )?;
        ensure!(
            history.offer(Frame::observed(record, Vec::new())),
            "failed to offer the synthetic market control"
        );
        Ok(())
    }
}

fn reference_slot(method: analytics::Method) -> usize {
    usize::from(matches!(
        method,
        analytics::Method::Index | analytics::Method::Reference
    ))
}

#[derive(Serialize)]
pub struct MixedSample {
    pub events: u64,
    pub elapsed_seconds: f64,
    pub p99_ns: u128,
    pub candle_count: usize,
}

struct MixedSubscriber<'a, C> {
    bridge: &'a mut C,
    capture: Option<(&'a Epoch, Evidence)>,
    record: Option<Result<ObservationRecord>>,
    output: Option<&'a mut gateway::MarketConsumer>,
}

impl<C: md::Consumer> md::Consumer for MixedSubscriber<'_, C> {
    fn consume(&mut self, binding: md::Binding, event: &md::Event<'_>, applied: Instant) -> bool {
        if let Some((epoch, evidence)) = self.capture {
            self.record = Some(ObservationRecord::accepted(
                epoch,
                binding,
                event,
                ObservationId::SourceSequence {
                    scope: epoch.epoch,
                    sequence: event.sequence.expect("sequenced PAR2 fixture"),
                },
                analytics::Clock::Exchange,
                evidence,
            ));
        }
        self.bridge.consume(binding, event, applied)
            & self
                .output
                .as_mut()
                .is_none_or(|output| output.consume(binding, event, applied))
    }
}

fn drain(
    notices: &Receiver<Notice>,
    health: &analytics::Delivery,
    mut frame: Frame,
    capture: Option<&Capture>,
    gateway: Option<(Uuid, &gateway::FeedSender)>,
) {
    if health.needs_snapshot()
        && let Some(capture) = capture
    {
        capture.discontinuity();
    }
    for notice in notices.try_iter() {
        if let Some((generation, sink)) = gateway {
            sink.submit(
                gateway::Update::Candle {
                    generation,
                    notice,
                    frame: FRAME,
                },
                Some(Instant::now()),
            );
        }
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
            Notice::Gap(_, gap) if gap.kind == analytics::GapKind::UnattributedVolume => {
                if let Some(capture) = capture {
                    let mut quality = Frame::data(None, Vec::new());
                    quality.quality_gap = Some(gap);
                    capture.offer(quality);
                }
                continue;
            }
            Notice::Gap(..) | Notice::Reset(..) => {
                if let Some(capture) = capture {
                    capture.discontinuity();
                }
                continue;
            }
            _ => continue,
        };
        if let Some(capture) = capture {
            frame.editions.push(edition);
            if frame.editions.len() == MAX_EDITIONS {
                capture.offer(std::mem::replace(&mut frame, Frame::data(None, Vec::new())));
            }
        }
    }
    if let Some(capture) = capture
        && (frame.has_observation() || !frame.editions.is_empty())
    {
        capture.offer(frame);
    }
}
