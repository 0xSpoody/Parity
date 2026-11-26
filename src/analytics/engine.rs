use std::{
    collections::{HashMap, HashSet, VecDeque},
    mem::size_of,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
};

use chrono::{DateTime, TimeDelta, Utc};
use uuid::Uuid;

use crate::market_data::Binding;

use super::{calendar::Window, *};

const SHARDS: usize = 64;
const MAX_FRAMES: usize = 15;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub series: usize,
    pub frames: usize,
    pub candles: usize,
    pub samples: usize,
    pub gaps: usize,
    pub page: usize,
    pub memory_bytes: usize,
    pub allowed_lateness: TimeDelta,
    pub correction_window: TimeDelta,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            series: 512,
            frames: 4,
            candles: 512,
            samples: 1024,
            gaps: 32,
            page: 1024,
            memory_bytes: 512 * 1024 * 1024,
            allowed_lateness: TimeDelta::seconds(2),
            correction_window: TimeDelta::minutes(5),
        }
    }
}
impl Limits {
    /// Conservative allowance for owned state capacity. The host budgets calendars,
    /// temporary correction work, query copies and process overhead separately.
    pub fn capacity_bytes(self) -> Option<usize> {
        let candles = self
            .frames
            .checked_mul(self.candles)?
            .checked_mul(size_of::<Roll>() + 32)?;
        let samples = self
            .samples
            .checked_mul(size_of::<Sample>() + 4 * size_of::<EventId>())?;
        let total = candles
            .checked_add(samples)?
            .checked_add(self.gaps.checked_mul(size_of::<Gap>())?)?;
        total.checked_add(4096)?.checked_mul(self.series)
    }
    fn valid(self) -> bool {
        (1..=300_000).contains(&self.series)
            && (1..=MAX_FRAMES).contains(&self.frames)
            && (1..=65_536).contains(&self.candles)
            && (1..=65_536).contains(&self.samples)
            && (1..=4096).contains(&self.gaps)
            && (1..=4096).contains(&self.page)
            && self.allowed_lateness >= TimeDelta::zero()
            && self.correction_window >= self.allowed_lateness
            && self.correction_window <= TimeDelta::days(366)
            && self
                .capacity_bytes()
                .is_some_and(|n| n <= self.memory_bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Sample {
    id: EventId,
    epoch: u64,
    at: DateTime<Utc>,
    quality: TimeQuality,
    value: Value,
    window: Session,
}

impl Sample {
    fn order(self) -> (DateTime<Utc>, u64, u64) {
        (self.at, self.epoch, self.id.number)
    }
    fn cumulative(self) -> Option<i64> {
        match self.value {
            Value::Observed { cumulative, .. } => cumulative,
            Value::Trade { .. } => None,
        }
    }
    fn has_price(self) -> bool {
        matches!(
            self.value,
            Value::Trade { .. } | Value::Observed { price: Some(_), .. }
        )
    }
    fn same_volume_session(self, other: Self) -> bool {
        self.id.connection == other.id.connection
            && self.window.date == other.window.date
            && self.window.volume_session == other.window.volume_session
    }
}

#[derive(Clone, Copy)]
struct Roll {
    candle: Candle,
    first: Option<(DateTime<Utc>, u64, u64)>,
    last: Option<(DateTime<Utc>, u64, u64)>,
    provider_revision: u64,
}
impl Roll {
    fn new(
        interval: Interval,
        rev: u64,
        quality: TimeQuality,
        complete: bool,
        trade: bool,
    ) -> Self {
        Self {
            candle: Candle {
                interval,
                prices: Ohlc {
                    open: 0,
                    high: 0,
                    low: 0,
                    close: 0,
                },
                volume: Volume {
                    confirmed: None,
                    complete,
                },
                observations: 0,
                trade_count: trade.then_some(0),
                revision: rev,
                phase: Phase::Active,
                quality: Quality {
                    time: quality,
                    complete,
                    corrected: false,
                    unresolved: false,
                },
            },
            first: None,
            last: None,
            provider_revision: 0,
        }
    }
    fn apply(&mut self, sample: Sample, volume: Option<i64>) -> Result<()> {
        let price = match sample.value {
            Value::Trade { price, .. } => Some(price),
            Value::Observed { price, .. } => price,
        };
        let candle = &mut self.candle;
        if let Some(p) = price {
            let order = sample.order();
            let prices = &mut candle.prices;
            if self.first.is_none() {
                *prices = Ohlc {
                    open: p,
                    high: p,
                    low: p,
                    close: p,
                };
                self.first = Some(order);
                self.last = Some(order);
            } else {
                if self.first.is_some_and(|first| order < first) {
                    prices.open = p;
                    self.first = Some(order);
                }
                if self.last.is_some_and(|last| order > last) {
                    prices.close = p;
                    self.last = Some(order);
                }
                prices.high = prices.high.max(p);
                prices.low = prices.low.min(p);
            }
            candle.observations = candle.observations.checked_add(1).ok_or(Error::Overflow)?;
            if let Some(trades) = &mut candle.trade_count {
                *trades = candle.observations;
            }
        }
        if let Some(v) = volume {
            candle.volume.confirmed = Some(
                candle
                    .volume
                    .confirmed
                    .unwrap_or(0)
                    .checked_add(i128::from(v))
                    .ok_or(Error::Overflow)?,
            );
        }
        candle.quality.time = candle.quality.time.max(sample.quality);
        if sample.quality != TimeQuality::Exchange {
            candle.quality.complete = false;
            candle.volume.complete = false;
        }
        Ok(())
    }
    fn visible(self) -> Option<Candle> {
        (self.candle.observations > 0).then_some(self.candle)
    }
}

struct FrameState {
    frame: Timeframe,
    data: VecDeque<Roll>,
    evicted: Option<DateTime<Utc>>,
    /// Index of the first record whose lifecycle might still change.
    pending: usize,
}

struct State {
    config: SeriesConfig,
    id: SeriesKey,
    frames: Vec<FrameState>,
    journal: VecDeque<Sample>,
    ids: HashSet<EventId>,
    pruned: Option<(DateTime<Utc>, u64, u64)>,
    epoch: u64,
    last: Option<(DateTime<Utc>, u64, u64)>,
    baseline: Option<Sample>,
    window: Option<Window>,
    coverage: Option<DateTime<Utc>>,
    watermark: Option<DateTime<Utc>>,
    gaps: VecDeque<Gap>,
    gap_floor: Option<DateTime<Utc>>,
    edition: u64,
    stale: bool,
}

impl State {
    fn incomplete(&self, interval: Interval) -> bool {
        !interval.calendar_complete
            || self.coverage.is_none_or(|at| at > interval.start)
            || self.gap_floor.is_some_and(|until| until > interval.start)
            || self
                .gaps
                .iter()
                .any(|g| g.kind != GapKind::UnattributedVolume && overlap(*g, interval))
    }
    fn materialize(
        &mut self,
        input: Input,
        correction_epoch: Option<u64>,
    ) -> Result<(Sample, Window)> {
        if correction_epoch.is_none() && input.id.connection != self.config.connection
            || input.id.connection.is_nil()
        {
            return Err(Error::InvalidScope);
        }
        let (at, quality) = self.config.clock.resolve(input.times)?;
        let window = match self.window {
            Some(w) if w.session.open <= at && at < w.session.close => w,
            _ => self
                .config
                .calendar
                .window(self.config.session_kind, at)
                .ok_or(Error::Closed)?,
        };
        if correction_epoch.is_none()
            && (self.config.binding.valid_from.is_some_and(|from| at < from)
                || self
                    .config
                    .binding
                    .valid_until
                    .is_some_and(|until| at >= until))
        {
            return Err(Error::InvalidScope);
        }
        if window.session.date != input.trading_date {
            return Err(Error::Calendar);
        }
        let p = self.config.binding.precision;
        match (self.config.method, input.value) {
            (Method::Trades, Value::Trade { price, quantity }) if quantity > 0 => {
                p.check_price(price)
                    .and_then(|_| p.check_quantity(quantity))
                    .map_err(|_| Error::InvalidValue)?;
            }
            (Method::LastPrice, Value::Observed { price, cumulative })
                if cumulative.is_some() || price.is_some() =>
            {
                if cumulative.is_some_and(|v| v < 0) {
                    return Err(Error::InvalidValue);
                }
                if let Some(price) = price {
                    p.check_price(price).map_err(|_| Error::InvalidValue)?;
                }
            }
            (
                Method::Index | Method::Reference,
                Value::Observed {
                    price: Some(_),
                    cumulative: None,
                },
            ) => (),
            (Method::Trades, Value::Trade { .. }) => return Err(Error::InvalidValue),
            _ => return Err(Error::Unsupported),
        }
        self.window = Some(window);
        Ok((
            Sample {
                id: input.id,
                epoch: correction_epoch.unwrap_or(self.epoch),
                at,
                quality,
                value: input.value,
                window: window.session,
            },
            window,
        ))
    }
    fn frame(&self, w: Window, s: Sample, frame: Timeframe) -> Result<Interval> {
        w.interval(s.at, frame).ok_or(Error::Calendar)
    }
    fn push_journal(&mut self, s: Sample, limit: usize) {
        if self.journal.len() == limit {
            let old = self.journal.pop_front().expect("bounded journal");
            self.ids.remove(&old.id);
            let order = old.order();
            self.pruned = Some(self.pruned.map_or(order, |prior| prior.max(order)));
        }
        self.ids.insert(s.id);
        self.journal.push_back(s);
    }
    fn classify(&self, end: DateTime<Utc>, limits: Limits) -> Phase {
        self.watermark.map_or(Phase::Active, |wm| {
            if wm < end {
                Phase::Active
            } else if wm - end >= limits.allowed_lateness {
                Phase::Final
            } else {
                Phase::Provisional
            }
        })
    }
}

fn overlap(gap: Gap, interval: Interval) -> bool {
    gap.from < interval.end && interval.start < gap.until
}

fn split(slot: u32) -> (usize, usize) {
    let n = slot as usize;
    (n % SHARDS, n / SHARDS)
}
struct Shared {
    stopped: AtomicBool,
    id: Uuid,
    shards: [RwLock<Vec<State>>; SHARDS],
    limits: Limits,
}

#[derive(Clone)]
pub struct Reader {
    shared: Arc<Shared>,
}

#[derive(Clone, Default)]
pub struct Delivery {
    dropped: Arc<AtomicU64>,
}
impl Delivery {
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Acquire)
    }
    pub fn needs_snapshot(&self) -> bool {
        self.dropped() != 0
    }
}

struct Output {
    sender: SyncSender<Notice>,
    health: Delivery,
}
impl Output {
    fn emit(output: &Option<Self>, notice: Notice) {
        if let Some(out) = output
            && (out.health.needs_snapshot() || out.sender.try_send(notice).is_err())
        {
            out.health.dropped.fetch_add(1, Ordering::Release);
        }
    }
}

pub struct Analytics {
    shared: Arc<Shared>,
    keys: HashMap<SeriesKey, SeriesId>,
    output: Option<Output>,
}

impl Analytics {
    pub fn new(limits: Limits) -> Result<Self> {
        if !limits.valid() {
            return Err(Error::Limit);
        }
        Ok(Self {
            shared: Arc::new(Shared {
                stopped: AtomicBool::new(false),
                id: Uuid::new_v4(),
                shards: std::array::from_fn(|_| RwLock::new(Vec::new())),
                limits,
            }),
            keys: HashMap::new(),
            output: None,
        })
    }
    pub fn reader(&self) -> Reader {
        Reader {
            shared: Arc::clone(&self.shared),
        }
    }
    /// Replacing a failed sink requires a new snapshot before processing more messages.
    pub fn publication(&mut self, capacity: usize) -> Result<(Receiver<Notice>, Delivery)> {
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        let available = self.shared.limits.memory_bytes.saturating_sub(
            self.shared
                .limits
                .capacity_bytes()
                .expect("validated capacity"),
        );
        if capacity == 0 || capacity > 65_536 || capacity > available / (size_of::<Notice>() + 32) {
            return Err(Error::Limit);
        }
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let health = Delivery::default();
        self.output = Some(Output {
            sender,
            health: health.clone(),
        });
        Ok((receiver, health))
    }
    pub fn register(&mut self, config: SeriesConfig) -> Result<SeriesId> {
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        let key = config.identity();
        let limits = self.shared.limits;
        if self.keys.len() == limits.series
            || config.frames.is_empty()
            || config.frames.len() > limits.frames
            || config.minimum_seconds == 0
        {
            return Err(Error::Limit);
        }
        if config.connection.is_nil()
            || config.specification.is_nil()
            || key.instrument.is_nil()
            || config.binding.catalog_generation.is_nil()
            || key.source.provider.is_nil()
            || key.source.dataset.is_nil()
            || key.price_scale > 18
            || key.quantity_scale > 18
            || config.binding.precision.tick <= 0
            || config.binding.precision.step <= 0
            || matches!(key.method, Method::Index | Method::Reference) && key.listing.is_some()
            || config.complete_trades && key.method != Method::Trades
            || config.frames.iter().any(|&f| {
                !f.supported() || matches!(f,Timeframe::Seconds(s) if s<config.minimum_seconds)
            })
            || config.frames.iter().collect::<HashSet<_>>().len() != config.frames.len()
        {
            return Err(Error::InvalidScope);
        }
        if self.keys.contains_key(&key) {
            return Err(Error::Duplicate);
        }
        let id = SeriesId {
            engine: self.shared.id,
            slot: self.keys.len() as u32,
        };
        let (shard, _) = split(id.slot);
        let frames = config
            .frames
            .iter()
            .copied()
            .map(|frame| FrameState {
                frame,
                data: VecDeque::new(),
                evicted: None,
                pending: 0,
            })
            .collect();
        self.shared.shards[shard]
            .write()
            .expect("candle shard")
            .push(State {
                config,
                id: key,
                frames,
                journal: VecDeque::new(),
                ids: HashSet::new(),
                pruned: None,
                epoch: 0,
                last: None,
                baseline: None,
                window: None,
                coverage: None,
                watermark: None,
                gaps: VecDeque::new(),
                gap_floor: None,
                edition: 0,
                stale: false,
            });
        self.keys.insert(key, id);
        Ok(id)
    }
    /// Start an explicitly evidenced continuous trade-coverage interval.
    pub fn coverage(&mut self, id: SeriesId, from: DateTime<Utc>) -> Result<()> {
        self.write(id, |s, _, _| {
            if !s.config.complete_trades
                || s.last.is_some_and(|last| from < last.0)
                || s.coverage.is_some()
            {
                return Err(Error::InvalidScope);
            }
            s.coverage = Some(from);
            Ok(())
        })
    }
    /// Explicitly stop this writer and invalidate views held by existing readers.
    pub fn stop(&mut self) {
        self.shared.stopped.store(true, Ordering::Release);
        self.output.take();
    }
    /// Persist only scoped identity and specification information. Older
    /// bindings and their connection epochs cannot write through this handle.
    pub fn reconnect(
        &mut self,
        id: SeriesId,
        binding: Binding,
        connection: Uuid,
        gap: Gap,
    ) -> Result<()> {
        self.write(id, |s, limits, out| {
            let old = s.config.binding;
            if connection.is_nil()
                || connection == s.config.connection
                || binding.instrument != old.instrument
                || binding.listing != old.listing
                || binding.source != old.source
                || binding.precision != old.precision
                || binding.catalog_generation.is_nil()
                || binding.catalog_version < old.catalog_version
                || gap.kind == GapKind::UnattributedVolume
            {
                return Err(Error::InvalidScope);
            }
            let epoch = s.epoch.checked_add(1).ok_or(Error::Overflow)?;
            apply_gap(s, gap, limits, out)?;
            s.epoch = epoch;
            s.config.binding = binding;
            s.config.connection = connection;
            s.baseline = None;
            s.coverage = None;
            Output::emit(out, Notice::Reset(s.id));
            Ok(())
        })
    }
    pub fn gap(&mut self, id: SeriesId, gap: Gap) -> Result<()> {
        self.write(id, |s, limits, out| apply_gap(s, gap, limits, out))
    }
    pub fn apply(&mut self, id: SeriesId, binding: Binding, input: Input) -> Result<()> {
        self.write(id, |s, limits, out| {
            if s.config.binding != binding {
                return Err(Error::InvalidScope);
            }
            let (sample, window) = s.materialize(input, None)?;
            if s.ids.contains(&sample.id) {
                return Err(if s.journal.iter().any(|entry| *entry == sample) {
                    Error::Duplicate
                } else {
                    Error::Conflict
                });
            }
            if s.pruned.is_some_and(|last| sample.order() <= last) {
                return Err(Error::TooLate);
            }
            if s.last.is_some_and(|last| sample.order() < last)
                || s.watermark.is_some_and(|wm| {
                    sample.at < wm
                        && s.frames.iter().any(|frame| {
                            window
                                .interval(sample.at, frame.frame)
                                .is_some_and(|i| s.classify(i.end, limits) != Phase::Active)
                        })
                })
            {
                revise(s, None, Some(sample), limits, out)
            } else {
                append(s, sample, window, limits, out)
            }
        })
    }
    /// A replacement has the same stable event identity. A removal creates a
    /// candle tombstone whenever the interval loses its last price observation.
    pub fn correct(
        &mut self,
        id: SeriesId,
        target: EventId,
        replacement: Option<Input>,
    ) -> Result<()> {
        self.write(id, |s, limits, out| {
            let old = s
                .journal
                .iter()
                .find(|x| x.id == target)
                .copied()
                .ok_or(Error::Unresolved)?;
            let next = replacement
                .map(|input| {
                    if input.id != target {
                        return Err(Error::InvalidScope);
                    }
                    s.materialize(input, Some(old.epoch)).map(|(v, _)| v)
                })
                .transpose()?;
            if next == Some(old) {
                return Err(Error::Duplicate);
            }
            revise(s, Some(old), next, limits, out)
        })
    }
    /// Accept an explicitly sourced historical image into its own series. A
    /// provider revision must advance and cannot overwrite another methodology.
    pub fn historical(&mut self, id: SeriesId, frame: Timeframe, mut candle: Candle) -> Result<()> {
        self.write(id, |s, limits, out| {
            if s.config.method != Method::ProviderHistory {
                return Err(Error::Unsupported);
            }
            let interval = s
                .config
                .calendar
                .interval(s.config.session_kind, candle.interval.start, frame)
                .filter(|i| *i == candle.interval)
                .ok_or(Error::Calendar)?;
            let prices = candle.prices;
            if candle.revision == 0
                || candle.phase == Phase::Active
                || candle.observations == 0
                || prices.low > prices.open.min(prices.close)
                || prices.high < prices.open.max(prices.close)
                || candle.volume.confirmed.is_some_and(|v| v < 0)
            {
                return Err(Error::InvalidValue);
            }
            let frame_state = s
                .frames
                .iter_mut()
                .find(|state| state.frame == frame)
                .ok_or(Error::Unsupported)?;
            let mut pos = frame_state
                .data
                .partition_point(|r| r.candle.interval.start < interval.start);
            let same = frame_state
                .data
                .get(pos)
                .filter(|r| r.candle.interval.start == interval.start);
            let correction = same.is_some();
            let provider_revision = candle.revision;
            candle.quality.corrected = correction;
            if let Some(existing) = same {
                candle.revision = existing.candle.revision;
                candle.quality.corrected = existing.candle.quality.corrected;
                if provider_revision == existing.provider_revision && existing.candle == candle {
                    return Err(Error::Duplicate);
                }
                if provider_revision <= existing.provider_revision {
                    return Err(Error::Conflict);
                }
                candle.quality.corrected = true;
            } else if frame_state.evicted.is_some_and(|at| interval.start < at)
                || pos == 0 && frame_state.data.len() == limits.candles
            {
                return Err(Error::TooLate);
            }
            let rev = s.edition.checked_add(1).ok_or(Error::Overflow)?;
            candle.revision = rev;
            candle.quality.complete &= interval.calendar_complete;
            candle.volume.complete &= interval.calendar_complete;
            let roll = Roll {
                candle,
                first: None,
                last: None,
                provider_revision,
            };
            if correction {
                frame_state.data[pos] = roll;
            } else {
                if frame_state.data.capacity() == 0 {
                    frame_state.data.reserve_exact(limits.candles);
                }
                if frame_state.data.len() == limits.candles {
                    evict(frame_state);
                    pos -= 1;
                }
                frame_state.data.insert(pos, roll);
            }
            s.edition = rev;
            let key = CandleKey {
                series: s.id,
                frame,
                start: interval.start,
            };
            Output::emit(
                out,
                if correction {
                    Notice::Corrected(key, Some(candle), candle.revision)
                } else {
                    Notice::Completed(key, candle)
                },
            );
            Ok(())
        })
    }
    /// Explicit source watermark, invoked by the scheduler even on quiet lanes.
    pub fn advance(&mut self, watermark: DateTime<Utc>) -> Result<()> {
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        let limits = self.shared.limits;
        for shard in &self.shared.shards {
            let mut lock = shard.write().expect("candle shard");
            for s in &mut *lock {
                if s.watermark.is_some_and(|prior| prior > watermark) {
                    return Err(Error::TooLate);
                }
                s.watermark = Some(watermark);
                if s.config.method == Method::ProviderHistory {
                    continue;
                }
                let mut rev = s.edition;
                for frame in &mut s.frames {
                    for r in frame.data.iter_mut().skip(frame.pending) {
                        let c = &mut r.candle;
                        if c.interval.end > watermark {
                            break;
                        }
                        let phase = if watermark - c.interval.end >= limits.allowed_lateness {
                            Phase::Final
                        } else {
                            Phase::Provisional
                        };
                        if phase != c.phase {
                            if rev == s.edition {
                                rev = rev.checked_add(1).ok_or(Error::Overflow)?;
                            }
                            c.phase = phase;
                            c.revision = rev;
                            if c.observations > 0 {
                                Output::emit(
                                    &self.output,
                                    Notice::Completed(
                                        CandleKey {
                                            series: s.id,
                                            frame: frame.frame,
                                            start: c.interval.start,
                                        },
                                        *c,
                                    ),
                                );
                            }
                        }
                        if phase == Phase::Final {
                            frame.pending += 1;
                        }
                    }
                }
                s.edition = rev;
            }
        }
        Ok(())
    }
    fn write<T>(
        &mut self,
        id: SeriesId,
        f: impl FnOnce(&mut State, Limits, &Option<Output>) -> Result<T>,
    ) -> Result<T> {
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if id.engine != self.shared.id {
            return Err(Error::InvalidScope);
        }
        let (shard, slot) = split(id.slot);
        let mut lock = self.shared.shards[shard].write().expect("candle shard");
        f(
            lock.get_mut(slot).ok_or(Error::InvalidScope)?,
            self.shared.limits,
            &self.output,
        )
    }
}

impl Drop for Analytics {
    fn drop(&mut self) {
        self.stop();
    }
}

fn append(
    s: &mut State,
    sample: Sample,
    window: Window,
    limits: Limits,
    out: &Option<Output>,
) -> Result<()> {
    let rev = s.edition.checked_add(1).ok_or(Error::Overflow)?;
    let prev = s.baseline.filter(|&prev| sample.same_volume_session(prev));
    let volume = sample.cumulative();
    let observed_delta = prev
        .and_then(|p| p.cumulative())
        .zip(volume)
        .map(|(a, b)| b - a);
    if observed_delta.is_some_and(|x| x < 0) {
        if let Some(prev) = prev {
            record_gap(
                s,
                Gap {
                    from: prev.at,
                    until: sample.at,
                    kind: GapKind::UnattributedVolume,
                },
                limits,
                out,
            );
        }
        s.baseline = None;
        s.edition = rev;
        return Err(Error::InvalidValue);
    }
    let mut stage = [None; MAX_FRAMES];
    let comparable = prev.is_some_and(|last| last.quality == sample.quality);
    let delta = observed_delta.filter(|_| comparable);
    let mut spans = observed_delta.is_some_and(|v| v > 0 && !comparable);
    for (index, frame) in s.frames.iter().enumerate() {
        let interval = s.frame(window, sample, frame.frame)?;
        let existing = frame.data.back().filter(|r| r.candle.interval == interval);
        if existing.is_none()
            && frame.data.len() == limits.candles
            && frame
                .data
                .front()
                .is_some_and(|r| r.candle.phase != Phase::Final)
        {
            return Err(Error::Limit);
        }
        if frame
            .data
            .back()
            .is_some_and(|r| r.candle.interval.start > interval.start)
        {
            return Err(Error::TooLate);
        }
        let trade = s.config.method == Method::Trades;
        let mut edit = existing.copied().unwrap_or_else(|| {
            Roll::new(
                interval,
                rev,
                sample.quality,
                trade && s.config.complete_trades && !s.incomplete(interval),
                trade,
            )
        });
        let change = match sample.value {
            Value::Trade { quantity, .. } => Some(quantity),
            Value::Observed { .. } => {
                let within = prev.is_some_and(|p| interval.start <= p.at);
                spans |= delta.is_some_and(|d| d > 0 && !within);
                delta.filter(|&d| within || d == 0)
            }
        };
        edit.apply(sample, change)?;
        edit.candle.revision = rev;
        stage[index] = Some((edit, existing.is_some()));
    }
    s.edition = rev;
    s.last = Some(sample.order());
    if sample.has_price() {
        s.stale = false;
    }
    if volume.is_some() {
        s.baseline = Some(sample);
    }
    if spans && let Some(prev) = prev {
        record_gap(
            s,
            Gap {
                from: prev.at,
                until: sample.at,
                kind: GapKind::UnattributedVolume,
            },
            limits,
            out,
        );
    }
    for (index, entry) in stage.into_iter().enumerate().take(s.frames.len()) {
        let (roll, replace) = entry.expect("one stage per timeframe");
        let frame = &mut s.frames[index];
        if replace {
            *frame.data.back_mut().expect("existing roll") = roll;
        } else {
            if frame.data.len() == limits.candles {
                evict(frame);
            }
            if frame.data.capacity() == 0 {
                frame.data.reserve_exact(limits.candles);
            }
            frame.data.push_back(roll);
        }
        if let Some(candle) = roll.visible() {
            Output::emit(
                out,
                Notice::Active(
                    CandleKey {
                        series: s.id,
                        frame: frame.frame,
                        start: candle.interval.start,
                    },
                    candle,
                ),
            );
        }
    }
    s.push_journal(sample, limits.samples);
    Ok(())
}

fn evict(frame: &mut FrameState) {
    frame.evicted = frame.data.pop_front().map(|r| r.candle.interval.end);
    frame.pending = frame.pending.saturating_sub(1);
}

fn record_gap(s: &mut State, gap: Gap, limits: Limits, out: &Option<Output>) {
    if gap.from >= gap.until {
        return;
    }
    if s.gaps.len() == limits.gaps
        && let Some(old) = s.gaps.pop_front()
    {
        s.gap_floor = Some(s.gap_floor.map_or(old.until, |floor| floor.max(old.until)));
    }
    s.gaps.push_back(gap);
    Output::emit(out, Notice::Gap(s.id, gap));
}

fn apply_gap(s: &mut State, gap: Gap, limits: Limits, out: &Option<Output>) -> Result<()> {
    if gap.from >= gap.until {
        return Err(Error::InvalidValue);
    }
    let rev = s.edition.checked_add(1).ok_or(Error::Overflow)?;
    s.edition = rev;
    record_gap(s, gap, limits, out);
    if gap.kind == GapKind::UnattributedVolume {
        return Ok(());
    }
    if gap.kind != GapKind::Unresolved {
        s.stale = true;
        s.baseline = None;
        s.coverage = None;
        Output::emit(out, Notice::Stale(s.id));
    }
    if s.config.method == Method::ProviderHistory {
        return Ok(());
    }
    for frame in &mut s.frames {
        for roll in &mut frame.data {
            let c = &mut roll.candle;
            if overlap(gap, c.interval) {
                c.quality.complete = false;
                c.quality.unresolved |= gap.kind == GapKind::Unresolved;
                c.volume.complete = false;
                c.revision = rev;
                if c.observations > 0 {
                    Output::emit(
                        out,
                        Notice::Corrected(
                            CandleKey {
                                series: s.id,
                                frame: frame.frame,
                                start: c.interval.start,
                            },
                            Some(*c),
                            rev,
                        ),
                    );
                }
            }
        }
    }
    Ok(())
}

fn revise(
    s: &mut State,
    old: Option<Sample>,
    new: Option<Sample>,
    limits: Limits,
    out: &Option<Output>,
) -> Result<()> {
    let floor = old
        .into_iter()
        .chain(new)
        .map(|v| v.at)
        .min()
        .ok_or(Error::InvalidValue)?;
    let top = old
        .into_iter()
        .chain(new)
        .map(|v| v.at)
        .max()
        .expect("at least one observation");
    let horizon = s
        .watermark
        .into_iter()
        .chain(s.last.map(|last| last.0))
        .max()
        .unwrap_or(top);
    let rev = s.edition.checked_add(1).ok_or(Error::Overflow)?;
    let mut samples = s
        .journal
        .iter()
        .copied()
        .filter(|sample| old.is_none_or(|r| sample.id != r.id))
        .collect::<Vec<_>>();
    samples.extend(new);
    samples.sort_unstable_by_key(|v| v.order());
    let cumulative = old.into_iter().chain(new).any(|v| v.cumulative().is_some());
    let successors = [old, new].map(|edited| {
        edited.filter(|_| cumulative).and_then(|at| {
            samples
                .iter()
                .find(|v| {
                    v.order() > at.order()
                        && v.cumulative().is_some()
                        && at.same_volume_session(**v)
                })
                .map(|v| v.at)
        })
    });
    let upper = successors
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(top)
        .max(top);
    let mut plans: Vec<(usize, Interval, Option<Roll>)> = Vec::new();
    for (index, frame) in s.frames.iter().enumerate() {
        let mut intervals = old
            .into_iter()
            .chain(new)
            .filter_map(|sample| {
                s.config
                    .calendar
                    .interval(s.config.session_kind, sample.at, frame.frame)
            })
            .collect::<Vec<_>>();
        for at in successors.into_iter().flatten() {
            if let Some(window) = s
                .config
                .calendar
                .interval(s.config.session_kind, at, frame.frame)
            {
                intervals.push(window);
            }
        }
        intervals.sort_unstable_by_key(|i| i.start);
        intervals.dedup();
        for interval in intervals {
            if horizon - interval.end > limits.correction_window
                || frame.evicted.is_some_and(|cut| interval.start < cut)
                || frame.data.len() == limits.candles
                    && frame
                        .data
                        .front()
                        .is_some_and(|r| interval.start < r.candle.interval.start)
            {
                return Err(Error::TooLate);
            }
            if s.pruned
                .is_some_and(|(until, _, _)| until >= interval.start)
            {
                let start = interval.start;
                let end = interval.end;
                apply_gap(
                    s,
                    Gap {
                        from: start,
                        until: end,
                        kind: GapKind::Unresolved,
                    },
                    limits,
                    out,
                )?;
                return Err(Error::Unresolved);
            }
            let is_trade = s.config.method == Method::Trades;
            let mut roll = Roll::new(
                interval,
                rev,
                TimeQuality::Exchange,
                is_trade && s.config.complete_trades && !s.incomplete(interval),
                is_trade,
            );
            let mut baseline: Option<Sample> = None;
            for &sample in samples.iter().take_while(|entry| entry.at < interval.end) {
                let mut volume = None;
                if let Some(total) = sample.cumulative() {
                    if let Some(prev) = baseline.filter(|p| {
                        p.same_volume_session(sample)
                            && !s.gaps.iter().any(|g| {
                                g.kind != GapKind::UnattributedVolume
                                    && g.from <= sample.at
                                    && g.until > p.at
                            })
                    }) && let Some(before) = prev.cumulative()
                    {
                        let difference = total - before;
                        if sample.at >= floor && sample.at <= upper && difference < 0 {
                            return Err(Error::InvalidValue);
                        }
                        if difference >= 0
                            && prev.quality == sample.quality
                            && (prev.at >= interval.start || difference == 0)
                        {
                            volume = Some(difference);
                        }
                    }
                    baseline = Some(sample);
                }
                if let Value::Trade { quantity, .. } = sample.value {
                    volume = Some(quantity);
                }
                if sample.at >= interval.start {
                    roll.apply(sample, volume)?;
                }
            }
            roll.candle.phase = s.classify(interval.end, limits);
            roll.candle.quality.corrected = true;
            let keep = roll.visible().is_some() || roll.candle.volume.confirmed.is_some();
            plans.push((index, interval, keep.then_some(roll)));
        }
    }
    for (index, frame) in s.frames.iter().enumerate() {
        let additions = plans
            .iter()
            .filter(|(slot, interval, value)| {
                *slot == index
                    && value.is_some()
                    && !frame
                        .data
                        .get(
                            frame
                                .data
                                .partition_point(|r| r.candle.interval.start < interval.start),
                        )
                        .is_some_and(|r| r.candle.interval.start == interval.start)
            })
            .count();
        if frame.data.len() + additions > limits.candles {
            return Err(Error::Limit);
        }
    }
    s.edition = rev;
    if let Some(prior) = old {
        s.journal.retain(|x| x.id != prior.id);
        s.ids.remove(&prior.id);
    }
    if let Some(replacement) = new {
        s.push_journal(replacement, limits.samples);
    }
    s.last = s.last.into_iter().chain(new.map(Sample::order)).max();
    if cumulative {
        s.baseline = samples
            .iter()
            .rev()
            .find(|x| {
                x.id.connection == s.config.connection
                    && x.cumulative().is_some()
                    && s.gaps
                        .iter()
                        .all(|g| g.kind == GapKind::UnattributedVolume || g.until <= x.at)
            })
            .copied();
    }
    for (index, interval, value) in plans {
        let frame = &mut s.frames[index];
        let pos = frame
            .data
            .partition_point(|entry| entry.candle.interval.start < interval.start);
        let exists = frame
            .data
            .get(pos)
            .is_some_and(|entry| entry.candle.interval.start == interval.start);
        let visible = value.and_then(Roll::visible);
        let had = exists && frame.data[pos].visible().is_some();
        match (exists, value) {
            (true, Some(value)) => frame.data[pos] = value,
            (true, None) => {
                frame.data.remove(pos);
            }
            (false, Some(value)) => {
                if frame.data.capacity() == 0 {
                    frame.data.reserve_exact(limits.candles);
                }
                frame.data.insert(pos, value);
            }
            (false, None) => (),
        }
        frame.pending = frame
            .data
            .partition_point(|r| r.candle.phase == Phase::Final);
        if had || visible.is_some() {
            Output::emit(
                out,
                Notice::Corrected(
                    CandleKey {
                        series: s.id,
                        frame: frame.frame,
                        start: interval.start,
                    },
                    visible,
                    rev,
                ),
            );
        }
    }
    Ok(())
}

impl Reader {
    fn read<T>(&self, id: SeriesId, f: impl FnOnce(&State, Limits) -> Result<T>) -> Result<T> {
        if id.engine != self.shared.id {
            return Err(Error::InvalidScope);
        }
        let (shard, slot) = split(id.slot);
        let state = self.shared.shards[shard].read().expect("candle shard");
        f(
            state.get(slot).ok_or(Error::InvalidScope)?,
            self.shared.limits,
        )
    }
    pub fn frames(&self, id: SeriesId) -> Result<Vec<Timeframe>> {
        self.read(id, |s, _| Ok(s.config.frames.clone()))
    }
    pub fn latest(
        &self,
        id: SeriesId,
        frame: Timeframe,
    ) -> Result<Option<(SeriesKey, Candle, bool)>> {
        self.read(id, |s, _| {
            Ok(s.frames
                .iter()
                .find(|x| x.frame == frame)
                .ok_or(Error::Unsupported)?
                .data
                .iter()
                .rev()
                .find_map(|r| r.visible())
                .map(|c| {
                    (
                        s.id,
                        c,
                        s.stale || self.shared.stopped.load(Ordering::Acquire),
                    )
                }))
        })
    }
    pub fn freshness(&self, id: SeriesId, now: DateTime<Utc>, max_age: TimeDelta) -> Result<bool> {
        if max_age <= TimeDelta::zero() {
            return Err(Error::Limit);
        }
        self.read(id, |s, _| {
            let last = s.frames.first().and_then(|frame| {
                frame
                    .data
                    .iter()
                    .rev()
                    .find_map(|r| r.last.map(|order| order.0))
            });
            Ok(!s.stale
                && !self.shared.stopped.load(Ordering::Acquire)
                && last.is_some_and(|at| at <= now && now - at <= max_age))
        })
    }
    pub fn latest_n(&self, id: SeriesId, frame: Timeframe, limit: usize) -> Result<Batch> {
        self.range(
            id,
            frame,
            DateTime::<Utc>::MIN_UTC,
            DateTime::<Utc>::MAX_UTC,
            limit,
            None,
        )
    }
    pub fn range(
        &self,
        id: SeriesId,
        frame: Timeframe,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Batch> {
        self.read(id, |s, limits| {
            if from >= until || limit == 0 || limit > limits.page {
                return Err(Error::Limit);
            }
            let stop = match cursor {
                Some(c)
                    if (c.series, c.frame, c.start, c.end, c.edition)
                        == (id, frame, from, until, s.edition) =>
                {
                    c.before
                }
                Some(_) => return Err(Error::StaleCursor),
                None => until,
            };
            let state = s
                .frames
                .iter()
                .find(|x| x.frame == frame)
                .ok_or(Error::Unsupported)?;
            let end = state
                .data
                .partition_point(|r| r.candle.interval.start < stop);
            let mut rows = state
                .data
                .range(..end)
                .rev()
                .take_while(|r| r.candle.interval.end > from)
                .filter_map(|r| r.visible());
            let mut candles = rows.by_ref().take(limit).collect::<Vec<_>>();
            let next = if rows.next().is_some() {
                candles.last().map(|row| Cursor {
                    series: id,
                    frame,
                    edition: s.edition,
                    before: row.interval.start,
                    start: from,
                    end: until,
                })
            } else {
                None
            };
            candles.reverse();
            let gaps = s
                .gaps
                .iter()
                .filter(|g| g.from < until && g.until > from)
                .copied()
                .collect();
            Ok(Batch {
                series: s.id,
                frame,
                edition: s.edition,
                stale: s.stale || self.shared.stopped.load(Ordering::Acquire),
                candles,
                gaps,
                gaps_truncated: s.gap_floor.is_some_and(|cut| cut > from),
                next,
            })
        })
    }
    /// Sparse chart metadata. The result describes missing observations only;
    /// callers can get known bucket boundaries from the supplied calendar.
    pub fn missing(
        &self,
        id: SeriesId,
        frame: Timeframe,
        at: DateTime<Utc>,
    ) -> Result<Option<EmptyInterval>> {
        self.read(id, |s, _| {
            if at.date_naive()
                < s.config
                    .calendar
                    .first_date
                    .pred_opt()
                    .unwrap_or(s.config.calendar.first_date)
                || at.date_naive()
                    > s.config
                        .calendar
                        .last_date
                        .succ_opt()
                        .unwrap_or(s.config.calendar.last_date)
            {
                return Ok(Some(EmptyInterval::OutsideRetention));
            }
            let Some(interval) = s.config.calendar.interval(s.config.session_kind, at, frame)
            else {
                return Ok(Some(EmptyInterval::Closed));
            };
            let state = s
                .frames
                .iter()
                .find(|x| x.frame == frame)
                .ok_or(Error::Unsupported)?;
            if state.evicted.is_some_and(|until| interval.start < until)
                || s.gap_floor.is_some_and(|until| interval.start < until)
            {
                return Ok(Some(EmptyInterval::OutsideRetention));
            }
            let pos = state
                .data
                .partition_point(|r| r.candle.interval.start < interval.start);
            if state
                .data
                .get(pos)
                .is_some_and(|r| r.candle.interval == interval && r.visible().is_some())
            {
                return Ok(None);
            }
            if let Some(gap) = s
                .gaps
                .iter()
                .find(|g| g.kind != GapKind::UnattributedVolume && overlap(**g, interval))
            {
                return Ok(Some(EmptyInterval::Gap(gap.kind)));
            }
            Ok(Some(
                if s.config.complete_trades
                    && !s.incomplete(interval)
                    && s.watermark.is_some_and(|wm| wm >= interval.end)
                {
                    EmptyInterval::NoTrades
                } else {
                    EmptyInterval::NoObservations
                },
            ))
        })
    }
}
