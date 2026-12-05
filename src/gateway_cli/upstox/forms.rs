use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, mpsc},
};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use parity_db::{analytics as a, gateway as g, history::eod, market_data as m};
use uuid::Uuid;

const SPECIFICATION: Uuid = Uuid::from_u128(0x47bf680f_a4a8_45ad_97be_35f224660593);

pub(super) fn frames() -> impl Iterator<Item = a::Timeframe> {
    eod::minutes::FRAMES
        .into_iter()
        .filter_map(eod::minutes::timeframe)
        .chain([
            a::Timeframe::Daily,
            a::Timeframe::Weekly,
            a::Timeframe::Monthly,
            a::Timeframe::Yearly,
        ])
}

pub(super) struct Recovery {
    pub listing: Uuid,
    pub minutes: Vec<m::BarImage>,
    pub periods: Vec<(a::Timeframe, eod::LivePeriod)>,
    pub history_revision: Option<Uuid>,
}

fn history_backed(frame: a::Timeframe) -> bool {
    matches!(
        frame,
        a::Timeframe::Weekly | a::Timeframe::Monthly | a::Timeframe::Yearly
    )
}

fn extend_period(period: eod::LivePeriod, today: m::BarImage) -> a::Candle {
    let prices = period.prior_prices.map_or(today.prices, |prior| a::Ohlc {
        open: prior.open,
        high: prior.high.max(today.prices.high),
        low: prior.low.min(today.prices.low),
        close: today.prices.close,
    });
    native(
        period.interval,
        prices,
        today
            .volume
            .map(|volume| period.prior_volume + i128::from(volume)),
        1,
    )
}

struct Writer {
    engine: a::Analytics,
    series: a::SeriesId,
    notices: mpsc::Receiver<a::Notice>,
    connection: Uuid,
    number: u64,
    last: Option<(DateTime<Utc>, i64)>,
}

#[derive(Clone, Copy)]
struct TimedPrice {
    subscription: m::Subscription,
    times: m::Times,
    trading_date: chrono::NaiveDate,
    at: DateTime<Utc>,
    price: i64,
}

struct NativeImage {
    at: DateTime<Utc>,
    latest_frame: DateTime<Utc>,
    image: m::BarImage,
    prices: a::Ohlc,
    last_trade: DateTime<Utc>,
}

impl NativeImage {
    fn new(at: DateTime<Utc>, image: m::BarImage) -> Self {
        Self {
            at,
            latest_frame: at,
            image,
            prices: image.prices,
            last_trade: at,
        }
    }

    fn replace(&mut self, at: DateTime<Utc>, image: m::BarImage) {
        if self.latest_frame > at {
            return;
        }
        if self.image != image {
            *self = Self::new(at, image);
        } else {
            self.latest_frame = at;
        }
    }

    fn observe(&mut self, at: DateTime<Utc>, price: i64) {
        if self.at < at && self.last_trade <= at {
            self.last_trade = at;
            self.prices.high = self.prices.high.max(price);
            self.prices.low = self.prices.low.min(price);
            self.prices.close = price;
        }
    }

    fn forming(&self) -> m::BarImage {
        // LTPC carries no complete trade sequence. Volume comes only from the native image.
        m::BarImage {
            prices: self.prices,
            ..self.image
        }
    }
}

struct Route {
    config: a::SeriesConfig,
    incoming: Option<m::Subscription>,
    writer: Option<Writer>,
    minutes: BTreeMap<DateTime<Utc>, NativeImage>,
    half_hours: BTreeMap<DateTime<Utc>, NativeImage>,
    daily: Option<NativeImage>,
    completed_minutes: Vec<m::BarImage>,
    periods: Vec<(a::Timeframe, eod::LivePeriod)>,
    history_revision: Option<Uuid>,
    published: HashMap<a::Timeframe, (a::Candle, g::CandleProvenance)>,
    completed: HashMap<a::Timeframe, (a::Candle, g::CandleProvenance)>,
    deferred: VecDeque<TimedPrice>,
    watermark: DateTime<Utc>,
    revision: u64,
}

pub(super) struct Forming {
    routes: HashMap<Uuid, Route>,
}

impl Forming {
    pub(super) fn new(
        entries: impl Iterator<Item = (m::Binding, Uuid, a::Session)>,
    ) -> Result<Self> {
        let mut routes = HashMap::new();
        for (binding, calendar, session) in entries {
            let listing = binding
                .listing
                .context("forming candle requires a cash listing")?;
            let calendar = Arc::new(a::Calendar::new(
                calendar,
                1,
                "Asia/Kolkata",
                session.date,
                session.date,
                &[session],
            )?);
            routes.insert(
                listing,
                Route {
                    config: a::SeriesConfig {
                        binding,
                        calendar,
                        connection: Uuid::new_v4(),
                        session_kind: a::SessionKind::Regular,
                        specification: SPECIFICATION,
                        method: a::Method::LastPrice,
                        clock: a::Clock::ExchangeOrProvider,
                        complete_trades: false,
                        minimum_seconds: 60,
                        frames: frames()
                            .filter(|frame| matches!(frame, a::Timeframe::Seconds(_)))
                            .collect(),
                    },
                    incoming: None,
                    writer: None,
                    minutes: BTreeMap::new(),
                    half_hours: BTreeMap::new(),
                    daily: None,
                    completed_minutes: Vec::new(),
                    periods: Vec::new(),
                    history_revision: None,
                    published: HashMap::new(),
                    completed: HashMap::new(),
                    deferred: VecDeque::new(),
                    watermark: session.open,
                    revision: 0,
                },
            );
        }
        Ok(Self { routes })
    }

    pub(super) fn bar_image(
        &mut self,
        binding: m::Binding,
        bar: m::BarImage,
        times: m::Times,
        recovery: bool,
    ) {
        let Some(route) = binding
            .listing
            .and_then(|listing| self.routes.get_mut(&listing))
        else {
            return;
        };
        let Some(at) = times.provider else { return };
        let calendar = &route.config.calendar;
        match bar.period {
            m::BarPeriod::Minute
                if bar.start <= at
                    && calendar
                        .interval(
                            a::SessionKind::Regular,
                            bar.start,
                            a::Timeframe::Seconds(60),
                        )
                        .is_some_and(|interval| interval.start == bar.start) =>
            {
                let entry = route.minutes.entry(bar.start);
                if recovery {
                    entry.or_insert_with(|| NativeImage::new(at, bar));
                } else {
                    entry
                        .and_modify(|image| image.replace(at, bar))
                        .or_insert_with(|| NativeImage::new(at, bar));
                }
            }
            m::BarPeriod::Day
                if calendar
                    .interval(a::SessionKind::Regular, at, a::Timeframe::Daily)
                    .is_some_and(|interval| interval.trading_date == bar.trading_date) =>
            {
                if let Some(image) = &mut route.daily {
                    if !recovery {
                        image.replace(at, bar);
                    }
                } else {
                    route.daily = Some(NativeImage::new(at, bar));
                }
            }
            m::BarPeriod::ThirtyMinutes
                if bar.start <= at
                    && calendar
                        .interval(
                            a::SessionKind::Regular,
                            bar.start,
                            a::Timeframe::Seconds(1800),
                        )
                        .is_some_and(|bucket| bucket.start == bar.start && !bucket.clipped) =>
            {
                let entry = route.half_hours.entry(bar.start);
                if recovery {
                    entry.or_insert_with(|| NativeImage::new(at, bar));
                } else {
                    entry
                        .and_modify(|image| image.replace(at, bar))
                        .or_insert_with(|| NativeImage::new(at, bar));
                }
            }
            _ => (),
        }
    }

    pub(super) fn entries(
        &self,
    ) -> impl Iterator<Item = (m::Binding, g::Field, Option<a::SeriesKey>)> + '_ {
        self.routes.values().flat_map(|route| {
            frames().map(|frame| {
                (
                    route.config.binding,
                    g::Field::Candles(frame),
                    Some(route.config.identity()),
                )
            })
        })
    }

    pub(super) fn recover(&mut self, hub: &g::Hub, history: &[Recovery]) -> Result<()> {
        for item in history {
            if let Some(route) = self.routes.get_mut(&item.listing) {
                route.completed_minutes.clone_from(&item.minutes);
                let revision_changed = route.history_revision != item.history_revision;
                for (frame, _) in &route.periods {
                    if (revision_changed || !item.periods.iter().any(|(next, _)| next == frame))
                        && route.published.remove(frame).is_some()
                    {
                        hub.publish(
                            g::Update::Status {
                                binding: route.config.binding,
                                field: g::Field::Candles(*frame),
                                reason: g::StatusCode::UpstreamStale,
                            },
                            None,
                        )?;
                    }
                }
                if revision_changed {
                    route.completed.retain(|frame, _| !history_backed(*frame));
                }
                route.history_revision = item.history_revision;
                route.periods.clone_from(&item.periods);
            }
        }
        Ok(())
    }

    pub(super) fn observe(
        &mut self,
        hub: &g::Hub,
        binding: m::Binding,
        event: &m::Event<'_>,
    ) -> Result<()> {
        let Some(route) = binding
            .listing
            .and_then(|listing| self.routes.get_mut(&listing))
        else {
            return Ok(());
        };
        let m::Observation::QuoteImage(image) = event.observation else {
            return Ok(());
        };
        let Some(trade_at) = image.details.and_then(|details| details.last_trade_time) else {
            return Ok(());
        };
        if image.indicative
            || !route
                .config
                .calendar
                .is_open(a::SessionKind::Regular, trade_at)
        {
            return Ok(());
        }
        let price = TimedPrice {
            subscription: event.subscription,
            times: event.times,
            trading_date: event.trading_date,
            at: trade_at,
            price: image.last,
        };
        route.advance(
            hub,
            event.times.received_utc,
            event.times.received,
            Some(price),
        )
    }

    pub(super) fn advance(
        &mut self,
        hub: &g::Hub,
        at: DateTime<Utc>,
        received: std::time::Instant,
    ) -> Result<()> {
        for route in self.routes.values_mut() {
            route.advance(hub, at, received, None)?;
        }
        Ok(())
    }

    pub(super) fn reset(&mut self, hub: &g::Hub) {
        for route in self.routes.values_mut() {
            route.incoming = None;
            route.writer = None;
            route.minutes.clear();
            route.half_hours.clear();
            route.daily = None;
            route.published.clear();
            route.deferred.clear();
            for frame in frames() {
                let _ = hub.publish(
                    g::Update::Status {
                        binding: route.config.binding,
                        field: g::Field::Candles(frame),
                        reason: g::StatusCode::UpstreamGap,
                    },
                    None,
                );
            }
        }
    }
}

impl Route {
    fn has_native_minute(&self, start: DateTime<Utc>) -> bool {
        self.minutes.contains_key(&start)
            || self.completed_minutes.iter().any(|bar| bar.start == start)
    }

    fn has_native_half_hour(&self, frame: a::Timeframe, start: DateTime<Utc>) -> bool {
        frame == a::Timeframe::Seconds(1800) && self.half_hours.contains_key(&start)
    }

    fn publish_observed(
        &mut self,
        hub: &g::Hub,
        price: TimedPrice,
        minute: a::Interval,
    ) -> Result<()> {
        let changes = self.observe_prices(price)?;
        let Some(current) = changes.iter().find_map(|(frame, candle)| {
            (*frame == a::Timeframe::Seconds(60) && candle.interval.start == minute.start)
                .then_some(candle.prices)
        }) else {
            return Ok(());
        };
        for (frame, mut candle) in changes {
            let start = candle.interval.start;
            if self.has_native_half_hour(frame, start) {
                continue;
            }
            let prefix = (start < minute.start)
                .then(|| {
                    self.native_intraday(
                        frame,
                        candle.interval,
                        minute.start - chrono::TimeDelta::minutes(1),
                    )
                })
                .flatten();
            let source = if let Some((prefix, source)) = prefix {
                candle.prices = a::Ohlc {
                    open: prefix.prices.open,
                    high: prefix.prices.high.max(current.high),
                    low: prefix.prices.low.min(current.low),
                    close: current.close,
                };
                candle.volume = prefix.volume;
                source
            } else {
                if self.published.get(&frame).is_some_and(|(prior, source)| {
                    prior.interval.start == start && *source != g::CandleProvenance::ObservedPrice
                }) {
                    continue;
                }
                g::CandleProvenance::ObservedPrice
            };
            self.publish(hub, frame, candle, source, price.times.received)?;
        }
        Ok(())
    }

    fn observe_native_prices(&mut self, wall: DateTime<Utc>, at: DateTime<Utc>, price: i64) {
        let calendar = &self.config.calendar;
        let applicable = |frame| {
            calendar
                .interval(a::SessionKind::Regular, wall, frame)
                .filter(|interval| interval.start <= at && at < interval.end)
        };
        if let Some(interval) = applicable(a::Timeframe::Seconds(60))
            && let Some(image) = self.minutes.get_mut(&interval.start)
        {
            image.observe(at, price);
        }
        if let Some(interval) = applicable(a::Timeframe::Seconds(1800))
            && let Some(image) = self.half_hours.get_mut(&interval.start)
        {
            image.observe(at, price);
        }
        if applicable(a::Timeframe::Daily).is_some()
            && let Some(image) = &mut self.daily
        {
            image.observe(at, price);
        }
    }

    fn advance(
        &mut self,
        hub: &g::Hub,
        at: DateTime<Utc>,
        received: std::time::Instant,
        price: Option<TimedPrice>,
    ) -> Result<()> {
        let at = self.watermark.max(at);
        self.watermark = at;
        for frame in frames() {
            if let Some(&(candle, provenance)) = self.published.get(&frame)
                && candle.phase == a::Phase::Active
                && candle.interval.end <= at
            {
                let last_minute = candle.interval.end - chrono::TimeDelta::minutes(1);
                let (candle, provenance) = if matches!(frame, a::Timeframe::Seconds(_))
                    && (self.has_native_minute(last_minute)
                        || self.has_native_half_hour(frame, candle.interval.start))
                {
                    self.native_intraday(frame, candle.interval, last_minute)
                        .unwrap_or((candle, provenance))
                } else {
                    (candle, provenance)
                };
                self.publish(
                    hub,
                    frame,
                    a::Candle {
                        phase: a::Phase::Provisional,
                        ..candle
                    },
                    provenance,
                    received,
                )?;
            }
        }
        let minute =
            self.config
                .calendar
                .interval(a::SessionKind::Regular, at, a::Timeframe::Seconds(60));
        // The provider clock can lead receipt time across a boundary. Keep the
        // trade in its original interval and wait for the wall clock to enter it.
        while self.deferred.front().is_some_and(|price| price.at <= at) {
            let queued = self.deferred.pop_front().expect("due trade");
            self.apply_price(hub, at, minute, queued)?;
        }
        if let Some(price) = price {
            if !self.deferred.is_empty()
                || price.at > at && minute.is_none_or(|interval| price.at >= interval.end)
            {
                if self
                    .deferred
                    .back()
                    .is_none_or(|prior| (prior.at, prior.price) != (price.at, price.price))
                {
                    anyhow::ensure!(
                        self.deferred.len() < 256,
                        "Upstox early trade buffer exhausted"
                    );
                    self.deferred.push_back(price);
                }
            } else {
                self.apply_price(hub, at, minute, price)?;
            }
        }
        if let Some(minute) = minute {
            for frame in frames().filter(|frame| matches!(frame, a::Timeframe::Seconds(_))) {
                let Some(interval) =
                    self.config
                        .calendar
                        .interval(a::SessionKind::Regular, at, frame)
                else {
                    continue;
                };
                self.recover_neighbor(hub, frame, interval, received)?;
                let current_image = self.has_native_minute(minute.start)
                    || self.has_native_half_hour(frame, interval.start);
                if current_image
                    && let Some((candle, provenance)) =
                        self.native_intraday(frame, interval, minute.start)
                {
                    self.publish(hub, frame, candle, provenance, received)?;
                }
            }
        }
        if let (Some(image), Some(mut interval)) = (
            &self.daily,
            self.config
                .calendar
                .interval(a::SessionKind::Regular, at, a::Timeframe::Daily),
        ) {
            let bar = image.forming();
            // Preserve the provider's daily image timestamp. The historical
            // storage and current-session close still use their reviewed bounds.
            interval.start = bar.start;
            self.publish(
                hub,
                a::Timeframe::Daily,
                native(interval, bar.prices, bar.volume.map(i128::from), 1),
                g::CandleProvenance::ProviderImage,
                received,
            )?;
            for (frame, period) in self.periods.clone() {
                self.publish(
                    hub,
                    frame,
                    extend_period(period, bar),
                    g::CandleProvenance::ProviderImage,
                    received,
                )?;
            }
        }
        Ok(())
    }

    fn apply_price(
        &mut self,
        hub: &g::Hub,
        wall: DateTime<Utc>,
        minute: Option<a::Interval>,
        price: TimedPrice,
    ) -> Result<()> {
        self.observe_native_prices(wall, price.at, price.price);
        if let Some(minute) =
            minute.filter(|interval| interval.start <= price.at && price.at < interval.end)
            && !self.has_native_minute(minute.start)
        {
            self.publish_observed(hub, price, minute)?;
        }
        Ok(())
    }

    fn native_intraday(
        &self,
        frame: a::Timeframe,
        interval: a::Interval,
        last_minute: DateTime<Utc>,
    ) -> Option<(a::Candle, g::CandleProvenance)> {
        if frame == a::Timeframe::Seconds(1800)
            && let Some(image) = self.half_hours.get(&interval.start)
        {
            let image = image.forming();
            return Some((
                native(interval, image.prices, image.volume.map(i128::from), 1),
                g::CandleProvenance::ProviderImage,
            ));
        }
        let mut images = self
            .minutes
            .range(interval.start..=last_minute)
            .map(|(stamp, image)| (*stamp, image.forming()))
            .collect::<BTreeMap<_, _>>();
        // The history worker's completed minutes supersede the live images.
        for bar in self
            .completed_minutes
            .iter()
            .filter(|bar| interval.start <= bar.start && bar.start <= last_minute)
        {
            images.insert(bar.start, *bar);
        }
        let mut bars = images.into_values();
        let first = bars.next()?;
        let mut prices = first.prices;
        let mut count = 1;
        let mut volume = first.volume.map(i128::from);
        for bar in bars {
            prices.high = prices.high.max(bar.prices.high);
            prices.low = prices.low.min(bar.prices.low);
            prices.close = bar.prices.close;
            volume = volume
                .zip(bar.volume)
                .map(|(sum, quantity)| sum + i128::from(quantity));
            count += 1;
        }
        let contiguous = count as i64 == (last_minute - interval.start).num_minutes() + 1;
        Some((
            native(interval, prices, volume.filter(|_| contiguous), count),
            if contiguous {
                g::CandleProvenance::ProviderImage
            } else {
                g::CandleProvenance::ProviderImagePartial
            },
        ))
    }

    fn recover_neighbor(
        &mut self,
        hub: &g::Hub,
        frame: a::Timeframe,
        active: a::Interval,
        received: std::time::Instant,
    ) -> Result<()> {
        if self
            .completed
            .get(&frame)
            .is_some_and(|(candle, _)| candle.interval.end >= active.start)
        {
            return Ok(());
        }
        let calendar = &self.config.calendar;
        let Some(prior) = calendar
            .interval(
                a::SessionKind::Regular,
                active.start - chrono::TimeDelta::nanoseconds(1),
                frame,
            )
            .filter(|prior| prior.end == active.start && prior.session == active.session)
        else {
            return Ok(());
        };
        let last = prior.end - chrono::TimeDelta::minutes(1);
        if (self.has_native_minute(last) || self.has_native_half_hour(frame, prior.start))
            && let Some((candle, provenance)) = self.native_intraday(frame, prior, last)
        {
            self.publish(
                hub,
                frame,
                a::Candle {
                    phase: a::Phase::Provisional,
                    ..candle
                },
                provenance,
                received,
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regular_intraday_buckets_close_at_the_reviewed_boundary_even_when_clipped() {
        let open = "2026-12-04T03:45:00Z".parse::<DateTime<Utc>>().unwrap();
        let close = "2026-12-04T10:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let date = open.date_naive();
        let calendar = a::Calendar::new(
            Uuid::new_v4(),
            1,
            "Asia/Kolkata",
            date,
            date,
            &[a::Session {
                id: 1,
                volume_session: 1,
                date,
                kind: a::SessionKind::Regular,
                open,
                close,
            }],
        )
        .unwrap();
        let inside = close - chrono::TimeDelta::nanoseconds(1);
        for (seconds, minutes, clipped) in [
            (60, 1, false),
            (180, 3, false),
            (300, 5, false),
            (900, 15, false),
            (1800, 15, true),
            (3600, 15, true),
        ] {
            let frame = a::Timeframe::Seconds(seconds);
            let begin = calendar
                .interval(a::SessionKind::Regular, open, frame)
                .unwrap();
            let end = calendar
                .interval(a::SessionKind::Regular, inside, frame)
                .unwrap();
            assert_eq!(begin.start, open);
            assert_eq!(end.start, close - chrono::TimeDelta::minutes(minutes));
            assert_eq!(end.end, close);
            assert_eq!(end.clipped, clipped);
            assert!(
                calendar
                    .interval(a::SessionKind::Regular, close, frame)
                    .is_none()
            );
        }
        let daily = calendar
            .interval(a::SessionKind::Regular, inside, a::Timeframe::Daily)
            .unwrap();
        assert_eq!((daily.start, daily.end), (open, close));
        assert!(
            calendar
                .interval(
                    a::SessionKind::Regular,
                    open - chrono::TimeDelta::nanoseconds(1),
                    a::Timeframe::Daily
                )
                .is_none()
        );
    }

    #[test]
    fn later_trades_move_the_close_without_reopening_or_counting_volume() {
        let at = DateTime::from_timestamp(1_786_000_000, 0).unwrap();
        let tick = |second| at + chrono::TimeDelta::seconds(second);
        let source = m::BarImage {
            period: m::BarPeriod::Minute,
            start: at,
            trading_date: at.date_naive(),
            prices: a::Ohlc {
                open: 120,
                high: 123,
                low: 119,
                close: 121,
            },
            volume: Some(400),
        };
        let mut image = NativeImage::new(tick(1), source);
        image.observe(tick(1), 123);
        assert_eq!(image.forming(), source);
        for (second, price, high, low) in [
            (2, 129, 129, 119),
            (3, 124, 129, 119),
            (4, 117, 129, 117),
            (5, 120, 129, 117),
        ] {
            image.observe(tick(second), price);
            image.replace(tick(second), source);
            assert_eq!(
                image.forming().prices,
                a::Ohlc {
                    open: 120,
                    high,
                    low,
                    close: price
                }
            );
            assert_eq!(image.forming().volume, Some(400));
        }
        image.observe(tick(4), 130);
        assert_eq!(image.forming().prices.close, 120);
        assert_eq!(image.forming().prices.high, 129);
        let corrected = m::BarImage {
            volume: Some(480),
            prices: a::Ohlc {
                open: 118,
                high: 129,
                low: 117,
                close: 122,
            },
            ..source
        };
        image.replace(tick(4), corrected);
        assert_eq!(image.forming().volume, Some(400));
        image.replace(tick(6), corrected);
        assert_eq!(image.forming(), corrected);
    }

    #[test]
    fn longer_frames_replace_the_current_day_image_without_counting_its_volume_twice() {
        let at = DateTime::from_timestamp(1_786_000_000, 0).unwrap();
        let date = at.date_naive();
        let open_prices = a::Ohlc {
            open: 120,
            high: 132,
            low: 110,
            close: 130,
        };
        let today = m::BarImage {
            period: m::BarPeriod::Day,
            start: at,
            trading_date: date,
            prices: a::Ohlc {
                open: 130,
                high: 140,
                low: 128,
                close: 135,
            },
            volume: Some(800),
        };
        for days in [7, 31, 365] {
            let period = eod::LivePeriod {
                interval: a::Interval {
                    start: at - chrono::TimeDelta::days(1),
                    end: at + chrono::TimeDelta::days(days),
                    trading_date: date.pred_opt().unwrap(),
                    session: None,
                    clipped: false,
                    calendar_complete: false,
                },
                prior_prices: Some(open_prices),
                prior_volume: 1200,
            };
            let first = extend_period(period, today);
            assert_eq!(first, extend_period(period, today));
            let revised = extend_period(
                period,
                m::BarImage {
                    volume: Some(810),
                    ..today
                },
            );
            assert_eq!(revised.interval, period.interval);
            assert_eq!(
                revised.prices,
                a::Ohlc {
                    open: 120,
                    high: 140,
                    low: 110,
                    close: 135
                }
            );
            assert_eq!(revised.volume.confirmed, Some(2010));
            assert!(!revised.volume.complete);
            assert_eq!(
                extend_period(
                    period,
                    m::BarImage {
                        volume: None,
                        ..today
                    }
                )
                .volume
                .confirmed,
                None
            );
        }
        assert_eq!(frames().count(), 10);
    }
}

fn native(
    interval: a::Interval,
    prices: a::Ohlc,
    volume: Option<i128>,
    observations: u64,
) -> a::Candle {
    a::Candle {
        interval,
        prices,
        volume: a::Volume {
            confirmed: volume,
            complete: false,
        },
        observations,
        trade_count: None,
        phase: a::Phase::Active,
        revision: 0,
        quality: a::Quality {
            time: a::TimeQuality::Provider,
            complete: false,
            corrected: false,
            unresolved: false,
        },
    }
}

impl Route {
    fn observe_prices(
        &mut self,
        observation: TimedPrice,
    ) -> Result<Vec<(a::Timeframe, a::Candle)>> {
        let TimedPrice {
            subscription,
            times,
            trading_date,
            at: trade_at,
            price,
        } = observation;
        if self.incoming != Some(subscription) {
            let mut config = self.config.clone();
            let connection = Uuid::new_v4();
            config.connection = connection;
            let mut engine = a::Analytics::new(a::Limits {
                series: 1,
                frames: 6,
                candles: 32,
                samples: 1024,
                page: 32,
                memory_bytes: 2 * 1024 * 1024,
                ..a::Limits::default()
            })?;
            let series = engine.register(config)?;
            let (notices, _) = engine.publication(32)?;
            self.writer = Some(Writer {
                engine,
                series,
                notices,
                connection,
                number: 0,
                last: None,
            });
            self.incoming = Some(subscription);
        }
        let writer = self.writer.as_mut().context("missing forming writer")?;
        if writer.last != Some((trade_at, price)) {
            writer.number = writer
                .number
                .checked_add(1)
                .context("forming event counter overflow")?;
            writer.engine.apply(
                writer.series,
                self.config.binding,
                a::Input {
                    id: a::EventId {
                        connection: writer.connection,
                        number: writer.number,
                    },
                    times: m::Times {
                        exchange: None,
                        provider: Some(trade_at),
                        ..times
                    },
                    trading_date,
                    value: a::Value::Observed {
                        price: Some(price),
                        cumulative: None,
                    },
                },
            )?;
            writer.last = Some((trade_at, price));
        }
        Ok(writer
            .notices
            .try_iter()
            .filter_map(|notice| match notice {
                a::Notice::Active(key, candle) => Some((key.frame, candle)),
                _ => None,
            })
            .collect())
    }

    fn publish(
        &mut self,
        hub: &g::Hub,
        frame: a::Timeframe,
        mut candle: a::Candle,
        provenance: g::CandleProvenance,
        received: std::time::Instant,
    ) -> Result<()> {
        candle.revision = 0;
        let completed = candle.phase != a::Phase::Active;
        if (completed
            && self.completed.get(&frame).is_some_and(|(prior, source)| {
                prior.interval.start > candle.interval.start
                    || (*prior, *source) == (candle, provenance)
            }))
            || (!completed
                && (self
                    .completed
                    .get(&frame)
                    .is_some_and(|(prior, _)| prior.interval.start >= candle.interval.start)
                    || self.published.get(&frame).is_some_and(|(prior, source)| {
                        prior.interval.start > candle.interval.start
                            || (*prior, *source) == (candle, provenance)
                    })))
        {
            return Ok(());
        }
        self.revision = self
            .revision
            .checked_add(1)
            .context("forming revision overflow")?;
        hub.publish(
            g::Update::ProvisionalCandle {
                generation: self.config.binding.catalog_generation,
                notice: {
                    let key = a::CandleKey {
                        series: self.config.identity(),
                        frame,
                        start: candle.interval.start,
                    };
                    let candle = a::Candle {
                        revision: self.revision,
                        ..candle
                    };
                    if candle.phase == a::Phase::Active {
                        a::Notice::Active(key, candle)
                    } else {
                        a::Notice::Completed(key, candle)
                    }
                },
                frame,
                provenance,
                history_revision: history_backed(frame)
                    .then_some(self.history_revision)
                    .flatten(),
            },
            Some(received),
        )?;
        if completed {
            self.completed.insert(frame, (candle, provenance));
        }
        if self
            .published
            .get(&frame)
            .is_none_or(|(prior, _)| prior.interval.start <= candle.interval.start)
        {
            self.published.insert(frame, (candle, provenance));
        }
        Ok(())
    }
}
