use anyhow::{Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use std::{
    io::{BufReader, Read},
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;

use super::{Directory, FeedSender, Field, Key, MarketConsumer, StatusCode, Update};
use crate::{analytics as a, market_data as m};

pub const CANDLE_FRAME: a::Timeframe = a::Timeframe::Seconds(1);
const LIFETIME: Duration = Duration::from_secs(60 * 60);
const CHART_LIMIT: usize = 8;

pub struct Synthetic {
    pub market: m::synthetic::Session,
    analytics: a::Analytics,
    config: Vec<a::SeriesConfig>,
    charts: Vec<a::SeriesId>,
    notices: std::sync::mpsc::Receiver<a::Notice>,
    delivery: a::Delivery,
    bindings: Vec<m::Binding>,
    wall_origin: DateTime<Utc>,
}

impl Synthetic {
    pub fn origin(&self) -> DateTime<Utc> {
        self.wall_origin
    }
    pub fn new(instruments: usize, origin: DateTime<Utc>) -> Result<Self> {
        ensure!(
            (1..=20_000).contains(&instruments),
            "synthetic universe limit"
        );
        let market = m::synthetic::Session::new(instruments, Instant::now(), m::Policy::default())?;
        let generation = market.engine.catalog_generation();
        let bindings: Vec<_> = (0..instruments)
            .map(|slot| m::synthetic::binding(slot, generation, 1))
            .collect();
        let mut analytics = a::Analytics::new(chart_limits())?;
        let (notices, delivery) = analytics.publication(1024)?;
        let calendar = Arc::new(a::Calendar::new(
            Uuid::from_u128(200_000_000),
            1,
            "Etc/UTC",
            origin.date_naive(),
            origin.date_naive(),
            &[a::Session {
                id: 1,
                volume_session: 1,
                date: origin.date_naive(),
                kind: a::SessionKind::Regular,
                open: origin - TimeDelta::seconds(1),
                close: origin + TimeDelta::minutes(59),
            }],
        )?);
        let mut config = Vec::new();
        let mut charts = Vec::new();
        for (slot, &binding) in bindings.iter().take(CHART_LIMIT).enumerate() {
            let cfg = a::SeriesConfig {
                binding,
                connection: market.engine.connection(),
                calendar: calendar.clone(),
                session_kind: a::SessionKind::Regular,
                specification: Uuid::from_u128(220_000_000 + slot as u128),
                method: a::Method::Trades,
                clock: a::Clock::ExchangeOrReception,
                complete_trades: false,
                minimum_seconds: 1,
                frames: vec![CANDLE_FRAME],
            };
            charts.push(analytics.register(cfg.clone())?);
            config.push(cfg);
        }
        Ok(Self {
            market,
            analytics,
            config,
            charts,
            notices,
            delivery,
            bindings,
            wall_origin: origin,
        })
    }

    pub fn directory(&self) -> Result<Directory> {
        let routes = self
            .bindings
            .iter()
            .copied()
            .flat_map(|binding| {
                [Field::Quote, Field::Statistics, Field::Depth, Field::Trades]
                    .map(|field| (binding, field, None))
            })
            .chain(self.config.iter().map(|cfg| {
                (
                    cfg.binding,
                    Field::Candles(CANDLE_FRAME),
                    Some(cfg.identity()),
                )
            }));
        Directory::synthetic(self.market.engine.catalog_generation(), LIFETIME, routes)
    }

    pub fn keys(&self, slots: impl IntoIterator<Item = usize>, fields: &[Field]) -> Vec<Key> {
        slots
            .into_iter()
            .filter_map(|slot| self.bindings.get(slot))
            .flat_map(|&binding| {
                fields
                    .iter()
                    .copied()
                    .filter(move |f| {
                        *f != Field::Candles(CANDLE_FRAME)
                            || self.config.iter().any(|cfg| cfg.binding == binding)
                    })
                    .map(move |f| Key::new(binding, f))
            })
            .collect()
    }

    pub fn run(
        &mut self,
        mut records: impl Records,
        sink: FeedSender,
        alive: impl Fn() -> bool,
    ) -> Result<SyntheticReport> {
        let generation = self.market.engine.catalog_generation();
        let (tx, rx, continuity) = a::update_channel(1024)?;
        let mut bridge = a::Bridge::new(CHART_LIMIT, move |event| tx.send(event))?;
        for (slot, &series) in self.charts.iter().enumerate() {
            bridge.route(
                self.market.subscription(slot).unwrap(),
                series,
                a::Method::Trades,
            )?;
        }
        let consumer = MarketConsumer {
            reader: self.market.engine.reader(),
            sink: sink.clone(),
        };
        let leases = (0..self.charts.len())
            .map(|slot| self.market.subscription(slot).unwrap())
            .collect();
        let mut output = Capture {
            bridge,
            consumer,
            leases,
        };
        let origin = Instant::now();
        let mut offered = 0_u64;
        let mut accepted = 0;
        let mut source_errors = 0;
        let mut last_connection = self.market.engine.connection();
        let mut changed = 0;
        let mut source_down = None;
        let mut prior_gaps = 0;
        let mut reported_recovery = false;
        let mut previous_utc = self.wall_origin - TimeDelta::nanoseconds(1);
        #[cfg(feature = "gateway-profile")]
        let mut timings = SourceTiming::default();
        while alive() {
            let Some(record) = records.next_record()? else {
                break;
            };
            let due = origin + record.due;
            if !wait_while(due, &alive, false) {
                break;
            }
            offered += 1;
            let now = Instant::now();
            let utc = self.wall_origin + TimeDelta::from_std(record.due)?;
            let frame = m::Frame::new(record.bytes(), utc, now)?;
            let outcome = self.market.on_frame(&frame, &mut output);
            #[cfg(feature = "gateway-profile")]
            let sample = offered.is_multiple_of(127) && timings.market.len() < 16384;
            #[cfg(feature = "gateway-profile")]
            if sample && let Ok(Some(timing)) = &outcome {
                timings.market.push(timing.apply_ns);
                timings.handoff.push(timing.handoff_ns);
                timings.decode.push(timing.decode_ns + timing.normalize_ns);
            }
            match &outcome {
                Ok(Some(_)) => accepted += 1,
                Ok(None) => (),
                Err(_) => source_errors += 1,
            }
            let gaps = self.market.engine.metrics().sequence_gaps;
            let invalid = matches!(
                outcome,
                Err(m::Fault::InvalidBook | m::Fault::InvalidTimestamp)
            );
            let awaiting_image = matches!(outcome, Err(m::Fault::RecoveryRequired));
            // A recovery snapshot can restore one instrument while the
            // other instruments still reject deltas from the same epoch.
            if (gaps != prior_gaps || invalid || (awaiting_image && !reported_recovery))
                && self.market.engine.health().continuity_lost
            {
                reported_recovery = true;
                self.market_status(&sink, StatusCode::UpstreamGap, now);
                let gap = a::Gap {
                    from: previous_utc.min(utc - TimeDelta::nanoseconds(1)),
                    until: utc,
                    kind: a::GapKind::InputLoss,
                };
                for &series in &self.charts {
                    self.analytics.gap(series, gap)?;
                }
            }
            prior_gaps = gaps;
            previous_utc = utc;
            let connection = self.market.engine.connection();
            if connection != last_connection {
                for (slot, &series) in self.charts.iter().enumerate() {
                    if let Some(lease) = output.leases.get(slot) {
                        output.bridge.unroute(*lease);
                    }
                    let lease = self.market.subscription(slot).unwrap();
                    output.bridge.route(lease, series, a::Method::Trades)?;
                    self.analytics.reconnect(
                        series,
                        self.bindings[slot],
                        connection,
                        a::Gap {
                            from: source_down.unwrap_or(utc - TimeDelta::nanoseconds(1)),
                            until: utc,
                            kind: a::GapKind::Disconnected,
                        },
                    )?;
                }
                output.leases = (0..self.charts.len())
                    .map(|slot| self.market.subscription(slot).unwrap())
                    .collect();
                last_connection = connection;
                source_down = None;
                reported_recovery = false;
                changed += 1;
            } else if source_down.is_none()
                && self.market.engine.health().status == m::ConnectionStatus::Disconnected
            {
                source_down = Some(utc);
                self.market_status(&sink, StatusCode::UpstreamReset, now);
            }
            for update in rx.try_iter() {
                #[cfg(feature = "gateway-profile")]
                let at = sample.then(Instant::now);
                let result = update.apply(&mut self.analytics);
                #[cfg(feature = "gateway-profile")]
                if let Some(at) = at {
                    timings.candle.push(at.elapsed().as_nanos() as u64);
                }
                if result.is_err() {
                    source_errors += 1;
                    sink.invalidate();
                }
            }
            if offered.is_multiple_of(256) {
                self.analytics.advance(utc)?;
            }
            for notice in self.notices.try_iter() {
                sink.submit(
                    Update::Candle {
                        generation,
                        notice,
                        frame: CANDLE_FRAME,
                    },
                    Some(now),
                );
            }
            if continuity.lost() || self.delivery.needs_snapshot() {
                sink.invalidate();
            }
        }
        Ok(SyntheticReport {
            offered,
            accepted,
            source_errors,
            source_reconnects: changed,
            seconds: origin.elapsed().as_secs_f64(),
            market_state_bytes: self.market.engine.footprint().approximate_bytes,
            analytics_limits_bytes: chart_limits().capacity_bytes().unwrap_or(0),
            #[cfg(feature = "gateway-profile")]
            timing: timings.report(),
        })
    }

    fn market_status(&self, sink: &FeedSender, reason: StatusCode, now: Instant) {
        for &binding in &self.bindings {
            for field in [
                Field::Quote,
                Field::Statistics,
                Field::Depth,
                Field::Trades,
                Field::Candles(CANDLE_FRAME),
            ] {
                sink.submit(
                    Update::Status {
                        binding,
                        field,
                        reason,
                    },
                    Some(now),
                );
            }
        }
    }
}

struct Capture<D> {
    bridge: a::Bridge<D>,
    consumer: MarketConsumer,
    leases: Vec<m::Subscription>,
}

impl<D: FnMut(a::Update) -> bool> m::Consumer for Capture<D> {
    fn consume(&mut self, b: m::Binding, event: &m::Event<'_>, at: Instant) -> bool {
        self.bridge.consume(b, event, at) & self.consumer.consume(b, event, at)
    }
}

pub trait Records {
    fn next_record(&mut self) -> Result<Option<m::synthetic::Record>>;
}

impl Records for m::synthetic::Synthetic {
    fn next_record(&mut self) -> Result<Option<m::synthetic::Record>> {
        Ok(self.next())
    }
}

pub struct Replay<R: Read>(m::synthetic::Replay<BufReader<R>>);

impl<R: Read> Replay<R> {
    pub fn new(input: R) -> Result<Self> {
        Ok(Self(m::synthetic::Replay::new(BufReader::new(input))?))
    }
}

impl<R: Read> Records for Replay<R> {
    fn next_record(&mut self) -> Result<Option<m::synthetic::Record>> {
        Ok(self.0.next_record()?)
    }
}

pub fn wait(due: Instant) {
    wait_while(due, &|| true, true);
}

fn wait_while(due: Instant, alive: &impl Fn() -> bool, precise: bool) -> bool {
    while let Some(left) = due.checked_duration_since(Instant::now()) {
        if !alive() {
            return false;
        }
        if !precise {
            std::thread::sleep(left.min(Duration::from_millis(20)));
        } else if left > Duration::from_millis(20) {
            std::thread::sleep((left - Duration::from_millis(16)).min(Duration::from_millis(20)));
        } else {
            std::hint::spin_loop();
        }
    }
    alive()
}

#[derive(serde::Serialize)]
pub struct SyntheticReport {
    pub offered: u64,
    pub accepted: u64,
    pub source_errors: u64,
    pub source_reconnects: u64,
    pub seconds: f64,
    pub market_state_bytes: usize,
    pub analytics_limits_bytes: usize,
    #[cfg(feature = "gateway-profile")]
    pub timing: serde_json::Value,
}

fn chart_limits() -> a::Limits {
    a::Limits {
        series: CHART_LIMIT,
        frames: 1,
        ..Default::default()
    }
}

#[cfg(feature = "gateway-profile")]
#[derive(Default)]
struct SourceTiming {
    market: Vec<u64>,
    handoff: Vec<u64>,
    decode: Vec<u64>,
    candle: Vec<u64>,
}

#[cfg(feature = "gateway-profile")]
impl SourceTiming {
    fn report(self) -> serde_json::Value {
        let stats = |mut values: Vec<u64>| {
            values.sort_unstable();
            let p = |rank: usize| {
                values
                    .len()
                    .checked_mul(rank)?
                    .div_ceil(1000)
                    .checked_sub(1)
                    .map(|i| values[i] as f64 / 1000.0)
            };
            serde_json::json!({"n":values.len(),"p50_us":p(500),"p95_us":p(950),"p99_us":p(990),
               "p99_9_us":if values.len()>=1000 {p(999)} else {None},"max_us":p(1000)})
        };
        serde_json::json!({"market_apply":stats(self.market),"downstream_capture":stats(self.handoff),
            "parse_normalize":stats(self.decode),"candle_apply":stats(self.candle)})
    }
}
