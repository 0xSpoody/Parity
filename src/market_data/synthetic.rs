//! The PAR2 wire/replay format is synthetic. It has no exchange compatibility.
use std::{
    io::{Read, Write},
    time::{Duration, Instant},
};

use chrono::{DateTime, Datelike, NaiveDate, Utc};
use serde::Serialize;
use uuid::Uuid;

use super::*;

pub const FRAME_BYTES: usize = 256;
const HEADER: usize = 31;
const MAGIC: &[u8; 8] = b"PAR2SYN1";
const MAX_RECORDS: u64 = 20_000_000;
const MAX_RUN: Duration = Duration::from_secs(3600);
const LAST: u8 = 1;
const QUOTE: u8 = 2;
const TRADE: u8 = 3;
const SNAPSHOT: u8 = 4;
const DELTA: u8 = 5;
const VOLUME: u8 = 6;
const DISCONNECT: u8 = 7;
const RECONNECTED: u8 = 8;
const HEARTBEAT: u8 = 9;
const IMAGE: u8 = 10;
const QUOTE_SNAPSHOT: u8 = 11;
const INTEREST: u8 = 12;
const STATUS: u8 = 13;
const SESSION: u8 = 14;
const IMAGE_WITH_PREVIOUS_CLOSE: u8 = 15;

pub const SOURCE: Source = Source {
    provider: Uuid::from_u128(0x50524132),
    dataset: Uuid::from_u128(0x53594e31),
    stream: 1,
};

#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub instruments: usize,
    pub rate: u32,
    pub seed: u64,
    pub events: u64,
    /// Probability of using the hottest one percent of listings, in percent.
    pub hot_share: u8,
    pub trade_share: u8,
    pub depth_every: u64,
    pub duplicate_every: u64,
    pub reorder_every: u64,
    pub gap_every: u64,
    pub disconnect_every: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            instruments: 10_000,
            rate: 100_000,
            seed: 88,
            events: 100_000,
            hot_share: 85,
            trade_share: 25,
            depth_every: 16,
            duplicate_every: 0,
            reorder_every: 0,
            gap_every: 0,
            disconnect_every: 0,
        }
    }
}

#[derive(Clone)]
pub struct Record {
    pub due: Duration,
    bytes: [u8; FRAME_BYTES],
    len: usize,
}

impl Record {
    pub fn bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

pub struct Synthetic {
    config: Config,
    date: NaiveDate,
    origin: Option<DateTime<Utc>>,
    state: u64,
    index: u64,
    sequence: u64,
    disconnected: bool,
    previous: Option<Record>,
    fixture_terms: Vec<(Precision, bool)>,
}

impl Synthetic {
    pub fn new(config: Config, date: NaiveDate, origin: Option<DateTime<Utc>>) -> Result<Self> {
        if config.instruments == 0
            || config.instruments > MAX_SUBSCRIPTIONS
            || config.rate == 0
            || config.rate > 1_000_000
            || config.events == 0
            || config.events > MAX_RECORDS
            || config.hot_share > 100
            || config.trade_share > 100
            || Duration::from_micros(config.events * 1_000_000 / u64::from(config.rate)) > MAX_RUN
        {
            return Err(Fault::Limit);
        }
        Ok(Self {
            config,
            date,
            origin,
            state: config.seed.max(1),
            index: 0,
            sequence: 0,
            disconnected: false,
            previous: None,
            fixture_terms: Vec::new(),
        })
    }

    /// Use the exact bindings of a disposable catalog in the normal fixture feed.
    pub fn catalog_terms(mut self, bindings: &[Binding]) -> Result<Self> {
        if bindings.len() != self.config.instruments || bindings.iter().any(|b| b.source != SOURCE)
        {
            return Err(Fault::Limit);
        }
        self.fixture_terms = bindings
            .iter()
            .map(|b| (b.precision, b.listing.is_none()))
            .collect();
        Ok(self)
    }

    fn terms(&self, slot: usize) -> (Precision, bool) {
        self.fixture_terms.get(slot).copied().unwrap_or_else(|| {
            let kind = product(slot);
            (kind.precision(), matches!(kind, Product::Index))
        })
    }
}

fn scheduled(index: u64, rate: u32) -> Duration {
    Duration::from_nanos(index * 1_000_000_000 / u64::from(rate))
}

impl Iterator for Synthetic {
    type Item = Record;
    fn next(&mut self) -> Option<Record> {
        if self.index >= self.config.events {
            return None;
        }
        let i = self.index;
        self.index += 1;
        let due = scheduled(i, self.config.rate);
        let occurs = |every: u64| every > 0 && i > 0 && i.is_multiple_of(every);
        if occurs(self.config.duplicate_every)
            && let Some(mut record) = self.previous.clone()
        {
            record.due = due;
            return Some(record);
        }
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        let skew = self.state % 100 < u64::from(self.config.hot_share);
        let universe = if skew {
            (self.config.instruments / 100).max(1)
        } else {
            self.config.instruments
        };
        let mut slot = ((self.state >> 9) as usize % universe) as u32;
        let mut tag = if (self.state >> 21) % 100 < u64::from(self.config.trade_share) {
            TRADE
        } else {
            QUOTE
        };
        if self.terms(slot as usize).1 {
            tag = LAST;
        }
        let depth_index = i.checked_sub(self.fixture_terms.len() as u64);
        if self.config.depth_every > 0
            && let Some(depth_index) = depth_index
            && depth_index.is_multiple_of(self.config.depth_every)
        {
            slot = 0;
            tag = if (depth_index / self.config.depth_every).is_multiple_of(8) {
                SNAPSHOT
            } else {
                DELTA
            };
        }
        if (self.fixture_terms.is_empty() || tag != SNAPSHOT)
            && i % (u64::from(self.config.rate).max(1) / 2 + 1) == 1
        {
            tag = HEARTBEAT;
        }
        if !self.fixture_terms.is_empty() && i < self.config.instruments as u64 {
            slot = i as u32;
            tag = IMAGE_WITH_PREVIOUS_CLOSE;
        }
        if self.disconnected {
            self.disconnected = false;
            self.sequence = 0;
            tag = RECONNECTED;
        } else if occurs(self.config.disconnect_every) {
            self.disconnected = true;
            tag = DISCONNECT;
        }
        if !matches!(tag, DISCONNECT | RECONNECTED | HEARTBEAT) {
            self.sequence += 1;
        }
        if occurs(self.config.gap_every) && !matches!(tag, DISCONNECT | RECONNECTED | HEARTBEAT) {
            self.sequence += 1;
        }
        let sequence = if occurs(self.config.reorder_every) {
            self.sequence.saturating_sub(2)
        } else {
            self.sequence
        };
        let time = self
            .origin
            .map_or(i64::MIN, |t| t.timestamp_micros() + due.as_micros() as i64);
        let mut record = Record {
            due,
            bytes: [0; FRAME_BYTES],
            len: 0,
        };
        record.put(&[tag]);
        record.put(&slot.to_le_bytes());
        record.put(&sequence.to_le_bytes());
        record.put(&self.date.num_days_from_ce().to_le_bytes());
        record.put(&time.to_le_bytes());
        let (terms, _) = self.terms(slot as usize);
        record.put(&[terms.price_scale, terms.quantity_scale]);
        record.put(&[0; 4]); // reserved bytes for this fixture version
        let tick = terms.tick;
        let center = (2_000 + i64::from(slot % 80)) * tick;
        let price = if self.fixture_terms.is_empty() || matches!(tag, SNAPSHOT | DELTA) {
            center
        } else {
            center + (i % 13) as i64 * tick - 6 * tick
        };
        let size = (self.state % 100 + 1) as i64 * terms.step;
        match tag {
            TRADE => {
                record.amount(price);
                record.amount(size);
            }
            QUOTE => {
                record.amount(price - tick);
                record.amount(size);
                record.amount(price + tick);
                record.amount(size + terms.step);
            }
            SNAPSHOT => {
                record.put(&[2, 2]);
                for (p, q) in [
                    (price - tick, size),
                    (price - 2 * tick, size),
                    (price + tick, size),
                    (price + 2 * tick, size),
                ] {
                    record.amount(p);
                    record.amount(q);
                }
            }
            DELTA => {
                record.put(&[1, 0]);
                record.amount(price - tick);
                record.amount(size);
            }
            LAST | VOLUME => record.amount(price),
            IMAGE_WITH_PREVIOUS_CLOSE => {
                record.amount(price);
                record.amount(0);
                record.amount(center + (i64::from(slot % 3) - 1) * tick);
            }
            _ => {}
        }
        self.previous = Some(record.clone());
        Some(record)
    }
}

impl Record {
    fn put(&mut self, bytes: &[u8]) {
        self.bytes[self.len..self.len + bytes.len()].copy_from_slice(bytes);
        self.len += bytes.len();
    }
    fn amount(&mut self, amount: i64) {
        self.put(&amount.to_le_bytes());
    }
}

#[derive(Clone, Copy)]
pub struct Decoded<'a> {
    tag: u8,
    pub dispatch: u32,
    sequence: u64,
    date: NaiveDate,
    exchange: Option<DateTime<Utc>>,
    price_scale: u8,
    qty_scale: u8,
    body: &'a [u8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Control {
    Disconnect,
    Reconnect,
    Heartbeat,
}

impl Decoded<'_> {
    pub fn control(&self) -> Option<Control> {
        match self.tag {
            DISCONNECT => Some(Control::Disconnect),
            RECONNECTED => Some(Control::Reconnect),
            HEARTBEAT => Some(Control::Heartbeat),
            _ => None,
        }
    }
}

pub struct WireDecoder;

impl Decoder for WireDecoder {
    type Decoded<'a> = Decoded<'a>;
    fn decode<'a>(&mut self, frame: &'a [u8]) -> Result<Decoded<'a>> {
        if !(HEADER..=FRAME_BYTES).contains(&frame.len()) {
            return Err(Fault::Limit);
        }
        let mut fields = frame;
        let tag = take::<1>(&mut fields)?[0];
        let dispatch = u32::from_le_bytes(take(&mut fields)?);
        let sequence = u64::from_le_bytes(take(&mut fields)?);
        let date = NaiveDate::from_num_days_from_ce_opt(i32::from_le_bytes(take(&mut fields)?))
            .ok_or(Fault::InvalidTimestamp)?;
        let time = i64::from_le_bytes(take(&mut fields)?);
        let exchange = if time == i64::MIN {
            None
        } else {
            Some(DateTime::from_timestamp_micros(time).ok_or(Fault::InvalidTimestamp)?)
        };
        let [price_scale, qty_scale] = take(&mut fields)?;
        let submicro = u32::from_le_bytes(take(&mut fields)?);
        if submicro >= 1_000
            || (submicro != 0 && exchange.is_none())
            || !(LAST..=IMAGE_WITH_PREVIOUS_CLOSE).contains(&tag)
        {
            return Err(Fault::Malformed);
        }
        let exchange = exchange.map(|at| at + chrono::TimeDelta::nanoseconds(i64::from(submicro)));
        if matches!(tag, DISCONNECT | RECONNECTED | HEARTBEAT) && !fields.is_empty() {
            return Err(Fault::Malformed);
        }
        Ok(Decoded {
            tag,
            dispatch,
            sequence,
            date,
            exchange,
            price_scale,
            qty_scale,
            body: fields,
        })
    }
}

#[derive(Clone, Copy)]
pub struct Dispatch {
    pub subscription: Subscription,
    pub precision: Precision,
}

pub struct Scratch {
    bids: [Level; MAX_DEPTH],
    asks: [Level; MAX_DEPTH],
    changes: [Change; MAX_CHANGES],
}

impl Default for Scratch {
    fn default() -> Self {
        const EMPTY: Level = Level {
            price: 0,
            quantity: 0,
        };
        Self {
            bids: [EMPTY; MAX_DEPTH],
            asks: [EMPTY; MAX_DEPTH],
            changes: [Change {
                side: Side::Bid,
                level: EMPTY,
            }; MAX_CHANGES],
        }
    }
}

impl Scratch {
    pub fn normalize<'a>(
        &'a mut self,
        d: Decoded<'_>,
        dispatch: Dispatch,
        received_utc: DateTime<Utc>,
        received: Instant,
    ) -> Result<Event<'a>> {
        let mut body = d.body;
        let number = |input: &mut &[u8], scale| -> Result<Decimal> {
            Ok(Decimal::new(
                i64::from_le_bytes(take(input)?) as i128,
                scale,
            ))
        };
        let read_price =
            |input: &mut &[u8]| dispatch.precision.price(number(input, d.price_scale)?);
        let read_qty = |input: &mut &[u8]| dispatch.precision.quantity(number(input, d.qty_scale)?);
        let level = |input: &mut &[u8]| -> Result<Level> {
            Ok(Level {
                price: read_price(input)?,
                quantity: read_qty(input)?,
            })
        };
        let observation = match d.tag {
            LAST => Observation::LastPrice(read_price(&mut body)?),
            QUOTE => Observation::BestBidAsk {
                bid: Some(level(&mut body)?),
                ask: Some(level(&mut body)?),
            },
            TRADE => Observation::Trade {
                price: read_price(&mut body)?,
                size: read_qty(&mut body)?,
            },
            SNAPSHOT => {
                let [bids, asks] = take(&mut body)?;
                let bids = self.bids.get_mut(..usize::from(bids)).ok_or(Fault::Limit)?;
                let asks = self.asks.get_mut(..usize::from(asks)).ok_or(Fault::Limit)?;
                for next in bids.iter_mut().chain(asks.iter_mut()) {
                    *next = level(&mut body)?;
                }
                Observation::DepthSnapshot {
                    kind: DepthKind::Full,
                    bids,
                    asks,
                }
            }
            DELTA => {
                let [count] = take(&mut body)?;
                let changes = self
                    .changes
                    .get_mut(..usize::from(count))
                    .ok_or(Fault::Limit)?;
                for next in &mut *changes {
                    *next = Change {
                        side: match take::<1>(&mut body)?[0] {
                            0 => Side::Bid,
                            1 => Side::Ask,
                            _ => return Err(Fault::Malformed),
                        },
                        level: level(&mut body)?,
                    };
                }
                Observation::DepthUpdate(changes)
            }
            VOLUME => Observation::CumulativeVolume(read_qty(&mut body)?),
            IMAGE => Observation::QuoteImage(QuoteImage {
                last: read_price(&mut body)?,
                indicative: false,
                volume: Some(read_qty(&mut body)?),
                interest: None,
                stats: None,
                details: None,
                depth: None,
            }),
            IMAGE_WITH_PREVIOUS_CLOSE => Observation::QuoteImage(QuoteImage {
                last: read_price(&mut body)?,
                indicative: false,
                volume: Some(read_qty(&mut body)?),
                interest: None,
                stats: Some(SessionStats {
                    previous_close: Some(read_price(&mut body)?),
                    ..Default::default()
                }),
                details: None,
                depth: None,
            }),
            QUOTE_SNAPSHOT => Observation::QuoteSnapshot {
                last: None,
                bid: Some(level(&mut body)?),
                ask: None,
                volume: None,
                interest: Some(read_qty(&mut body)?),
            },
            INTEREST => Observation::OpenInterest(read_qty(&mut body)?),
            STATUS => Observation::InstrumentStatus(match take::<1>(&mut body)?[0] {
                0 => TradingStatus::Open,
                1 => TradingStatus::Halted,
                _ => return Err(Fault::Malformed),
            }),
            SESSION => Observation::Session {
                number: u16::from_le_bytes(take(&mut body)?),
            },
            _ => return Err(Fault::Unsupported),
        };
        if !body.is_empty() {
            return Err(Fault::Malformed);
        }
        Ok(Event {
            subscription: dispatch.subscription,
            sequence: Some(d.sequence),
            trading_date: d.date,
            times: Times {
                exchange: d.exchange,
                provider: None,
                received_utc,
                received,
                normalized: Instant::now(),
            },
            observation,
        })
    }
}

/// Deterministic laboratory wire records. The main PAR2 benchmark generator
/// retains its original distribution and encoded bytes.
pub(crate) fn history_record(
    slot: u32,
    sequence: u64,
    at: DateTime<Utc>,
    trading_date: NaiveDate,
) -> Result<Frame<FRAME_BYTES>> {
    let cycle = (sequence - 1) % 12;
    let tag = if slot == 1 {
        LAST
    } else {
        match cycle {
            0 if sequence == 1 => SESSION,
            1 => SNAPSHOT,
            2 => DELTA,
            3 => QUOTE,
            4 => QUOTE_SNAPSHOT,
            5 => IMAGE,
            6 => VOLUME,
            7 => INTEREST,
            8 => STATUS,
            9 => LAST,
            _ => TRADE,
        }
    };
    let p = product(slot as usize).precision();
    let mut record = Record {
        due: Duration::ZERO,
        bytes: [0; FRAME_BYTES],
        len: 0,
    };
    record.put(&[tag]);
    record.put(&slot.to_le_bytes());
    record.put(&sequence.to_le_bytes());
    record.put(&trading_date.num_days_from_ce().to_le_bytes());
    record.put(&at.timestamp_micros().to_le_bytes());
    record.put(&[p.price_scale, p.quantity_scale]);
    record.put(&(at.timestamp_subsec_nanos() % 1_000).to_le_bytes());
    match tag {
        SESSION => record.put(&1u16.to_le_bytes()),
        SNAPSHOT => {
            record.put(&[2, 1]);
            for (price, quantity) in [(95, 2), (90, 3), (105, 4)] {
                record.amount(price);
                record.amount(quantity);
            }
        }
        DELTA => {
            record.put(&[1, 0]);
            record.amount(95);
            record.amount(0);
        }
        QUOTE => {
            for value in [90, 3, 105, 4] {
                record.amount(value);
            }
        }
        QUOTE_SNAPSHOT => {
            for value in [90, 3, 0] {
                record.amount(value);
            }
        }
        IMAGE => {
            record.amount(100);
            record.amount(sequence as i64);
        }
        VOLUME => record.amount(sequence as i64),
        INTEREST => record.amount((sequence / 12) as i64),
        STATUS => record.put(&[0]),
        LAST => record.amount(if slot == 1 { 250 } else { 100 }),
        TRADE => {
            record.amount(-100);
            record.amount(2);
        }
        _ => return Err(Fault::Unsupported),
    }
    Frame::new(
        record.bytes(),
        at + chrono::TimeDelta::milliseconds(1),
        Instant::now(),
    )
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (head, tail) = input.split_at_checked(N).ok_or(Fault::Malformed)?;
    *input = tail;
    head.try_into().map_err(|_| Fault::Malformed)
}

pub fn binding(slot: usize, generation: Uuid, version: i64) -> Binding {
    let id = slot as u128 + 1;
    let product = product(slot);
    Binding {
        source: SOURCE,
        instrument: Uuid::from_u128(id),
        listing: (!matches!(product, Product::Index)).then(|| Uuid::from_u128(1_000_000 + id)),
        catalog_generation: generation,
        catalog_version: version,
        precision: product.precision(),
        valid_from: None,
        valid_until: None,
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
pub enum Product {
    Equity,
    Index,
    EquityFuture,
    EquityOption,
    CommodityFuture,
    CurrencyFuture,
    Etf,
    RateFuture,
}

impl Product {
    pub const ALL: [Self; 8] = [
        Self::Equity,
        Self::Index,
        Self::EquityFuture,
        Self::EquityOption,
        Self::CommodityFuture,
        Self::CurrencyFuture,
        Self::Etf,
        Self::RateFuture,
    ];

    fn precision(self) -> Precision {
        let (price_scale, quantity_scale, tick, step) = match self {
            Self::Equity | Self::Index => (2, 0, 5, 1),
            Self::EquityFuture | Self::EquityOption => (2, 0, 5, 5),
            Self::CommodityFuture => (3, 2, 25, 5),
            Self::CurrencyFuture => (4, 0, 25, 1),
            Self::Etf => (3, 0, 1, 1),
            Self::RateFuture => (4, 0, 50, 1),
        };
        Precision {
            price_scale,
            quantity_scale,
            tick,
            step,
        }
    }
}

pub fn product(slot: usize) -> Product {
    Product::ALL[slot % Product::ALL.len()]
}

#[cfg(test)]
#[test]
fn catalog_fixture_seeds_closes_before_emitting_ordered_depth() {
    let generation = Uuid::from_u128(42);
    let bindings: Vec<_> = (0..13).map(|i| binding(i, generation, 4)).collect();
    let from = Utc::now();
    let start = Instant::now();
    let mut session = Session::with_bindings(bindings.clone(), start, Policy::default()).unwrap();
    let records = Synthetic::new(
        Config {
            instruments: bindings.len(),
            rate: 100,
            events: 160,
            ..Default::default()
        },
        from.date_naive(),
        Some(from),
    )
    .unwrap()
    .catalog_terms(&bindings)
    .unwrap();
    for record in records {
        let at = from + chrono::TimeDelta::from_std(record.due).unwrap();
        let frame = Frame::new(record.bytes(), at, Instant::now()).unwrap();
        session.on_frame(&frame, &mut NoConsumer).unwrap();
    }
    let key = session.subscription(0).unwrap();
    let reader = session.engine.reader();
    assert!(
        reader
            .quote(key, Instant::now())
            .unwrap()
            .statistics
            .previous_close
            .is_some()
    );
    assert!(reader.book(key, Instant::now()).is_some());
}

pub struct ReplayWriter<W>(W);

impl<W: Write> ReplayWriter<W> {
    pub fn new(mut writer: W) -> std::io::Result<Self> {
        writer.write_all(MAGIC)?;
        Ok(Self(writer))
    }
    pub fn write(&mut self, event: &Record) -> std::io::Result<()> {
        self.0
            .write_all(&(event.due.as_nanos() as u64).to_le_bytes())?;
        self.0.write_all(&(event.len as u16).to_le_bytes())?;
        self.0.write_all(event.bytes())
    }
    pub fn finish(mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

pub struct Replay<R> {
    reader: R,
    last: Duration,
    count: u64,
}

impl<R: Read> Replay<R> {
    pub fn new(mut reader: R) -> Result<Self> {
        let mut magic = [0; 8];
        reader
            .read_exact(&mut magic)
            .map_err(|_| Fault::Malformed)?;
        if &magic != MAGIC {
            return Err(Fault::Malformed);
        }
        Ok(Self {
            reader,
            last: Duration::ZERO,
            count: 0,
        })
    }
    pub fn next_record(&mut self) -> Result<Option<Record>> {
        let mut time = [0; 8];
        if self
            .reader
            .read(&mut time[..1])
            .map_err(|_| Fault::Malformed)?
            == 0
        {
            return Ok(None);
        }
        self.reader
            .read_exact(&mut time[1..])
            .map_err(|_| Fault::Malformed)?;
        let mut size = [0; 2];
        self.reader
            .read_exact(&mut size)
            .map_err(|_| Fault::Malformed)?;
        let due = Duration::from_nanos(u64::from_le_bytes(time));
        let len = usize::from(u16::from_le_bytes(size));
        self.count += 1;
        if !(HEADER..=FRAME_BYTES).contains(&len)
            || due < self.last
            || due > MAX_RUN
            || self.count > MAX_RECORDS
        {
            return Err(Fault::Limit);
        }
        self.last = due;
        let mut record = Record {
            due,
            bytes: [0; FRAME_BYTES],
            len,
        };
        self.reader
            .read_exact(&mut record.bytes[..len])
            .map_err(|_| Fault::Malformed)?;
        Ok(Some(record))
    }
}

#[derive(Debug, Default, Serialize)]
pub struct Diagnostics {
    pub frames: u64,
    pub decode_errors: u64,
    pub normalization_errors: u64,
    pub unknown_dispatch: u64,
    pub controls: u64,
    pub rejected: u64,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct StageTimes {
    pub decode_ns: u64,
    pub normalize_ns: u64,
    pub queue_ns: u64,
    pub apply_ns: u64,
    pub handoff_ns: u64,
    pub reception_to_apply_ns: u64,
    pub class: OperationClass,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub enum OperationClass {
    Simple,
    DepthSnapshot,
    DepthUpdate,
}

fn elapsed(start: Instant, end: Instant) -> u64 {
    end.saturating_duration_since(start)
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

/// Bounded test adapter shared by the synthetic and replay commands.
pub struct Session {
    pub engine: Engine,
    pub diagnostics: Diagnostics,
    dispatch: Vec<Dispatch>,
    scratch: Scratch,
    decoder: WireDecoder,
    bindings: Vec<Binding>,
    heartbeat_timeout: Duration,
    backoff: Reconnect,
    reconnect_at: Option<Instant>,
}

impl Session {
    pub fn new(instruments: usize, now: Instant, policy: Policy) -> Result<Self> {
        if instruments == 0 || instruments > policy.subscriptions {
            return Err(Fault::Limit);
        }
        let generation = Uuid::new_v4();
        Self::with_bindings(
            (0..instruments)
                .map(|slot| binding(slot, generation, 1))
                .collect(),
            now,
            policy,
        )
    }

    pub fn with_bindings(bindings: Vec<Binding>, now: Instant, policy: Policy) -> Result<Self> {
        let instruments = bindings.len();
        let first = bindings.first().ok_or(Fault::Limit)?;
        let generation = first.catalog_generation;
        let version = first.catalog_version;
        if instruments > policy.subscriptions
            || bindings.iter().any(|b| {
                b.source != SOURCE
                    || b.catalog_generation != generation
                    || b.catalog_version != version
            })
        {
            return Err(Fault::Limit);
        }
        let capabilities = Capabilities {
            sequences: SequenceMode::Stream,
            depth: DepthMode::Full { updates: true },
            trades: true,
            snapshot_recovery: true,
        };
        let engine = Engine::new(
            FeedAuthorization::synthetic(SOURCE)?,
            generation,
            version,
            now + MAX_RUN,
            capabilities,
            policy,
            now,
        )?;
        let mut session = Self {
            engine,
            diagnostics: Diagnostics::default(),
            dispatch: Vec::with_capacity(instruments),
            scratch: Scratch::default(),
            decoder: WireDecoder,
            bindings,
            heartbeat_timeout: policy.heartbeat_timeout,
            backoff: Reconnect::new(Duration::from_millis(1), Duration::from_millis(100), 71)?,
            reconnect_at: None,
        };
        session.restore(now)?;
        Ok(session)
    }
    fn restore(&mut self, now: Instant) -> Result<()> {
        self.dispatch.clear();
        for &binding in &self.bindings {
            let subscription = self
                .engine
                .subscribe(self.engine.connection(), binding, now)?;
            self.dispatch.push(Dispatch {
                subscription,
                precision: binding.precision,
            });
        }
        Ok(())
    }
    pub fn subscription(&self, slot: usize) -> Option<Subscription> {
        self.dispatch.get(slot).map(|route| route.subscription)
    }
    pub fn transport_timeout(&self) -> Duration {
        self.heartbeat_timeout.min(Duration::from_millis(50))
    }
    pub fn on_frame(
        &mut self,
        frame: &Frame<FRAME_BYTES>,
        consumer: &mut impl Consumer,
    ) -> Result<Option<StageTimes>> {
        self.on_frame_from(self.engine.connection(), frame, consumer)
    }

    /// A transport uses the connection that actually received the frame.
    /// Only the ordered local replay path uses the current frame context.
    pub fn on_frame_from(
        &mut self,
        connection: Uuid,
        frame: &Frame<FRAME_BYTES>,
        consumer: &mut impl Consumer,
    ) -> Result<Option<StageTimes>> {
        self.diagnostics.frames += 1;
        if connection != self.engine.connection() {
            self.diagnostics.rejected += 1;
            return Err(Fault::StaleConnection);
        }
        let start = Instant::now();
        let decoded = self.decoder.decode(frame.bytes()).inspect_err(|_| {
            self.diagnostics.decode_errors += 1;
            self.engine.disconnect();
        })?;
        let parsed = Instant::now();
        if let Some(control) = decoded.control() {
            self.diagnostics.controls += 1;
            match control {
                Control::Heartbeat => self.engine.heartbeat(self.engine.connection(), parsed)?,
                Control::Disconnect => {
                    self.engine.disconnect();
                    self.reconnect_at = Some(parsed + self.backoff.next_delay());
                }
                Control::Reconnect => {
                    // The CLI replays its local source. Simulated reconnect
                    // waits for a capped delay and restores explicit subscriptions.
                    if let Some(remaining) = self
                        .reconnect_at
                        .take()
                        .and_then(|at| at.checked_duration_since(parsed))
                    {
                        std::thread::sleep(remaining);
                    }
                    let now = Instant::now();
                    self.engine.reconnect(now)?;
                    self.restore(now)?;
                    self.backoff.reset();
                }
            }
            return Ok(None);
        }
        let route = *self
            .dispatch
            .get(decoded.dispatch as usize)
            .ok_or_else(|| {
                self.diagnostics.unknown_dispatch += 1;
                self.engine.disconnect();
                Fault::UnknownIdentifier
            })?;
        let event = self
            .scratch
            .normalize(decoded, route, frame.received_utc, frame.received)
            .inspect_err(|_| {
                self.diagnostics.normalization_errors += 1;
                self.engine.disconnect();
            })?;
        let class = match event.observation {
            Observation::DepthSnapshot { .. } => OperationClass::DepthSnapshot,
            Observation::DepthUpdate(_) => OperationClass::DepthUpdate,
            _ => OperationClass::Simple,
        };
        let mark = event.times.normalized;
        let mut timed = TimingConsumer {
            consumer,
            handoff_ns: 0,
        };
        let applied = self.engine.apply(event, &mut timed).inspect_err(|_| {
            self.diagnostics.rejected += 1;
        })?;
        Ok(Some(StageTimes {
            decode_ns: elapsed(start, parsed),
            normalize_ns: elapsed(parsed, mark),
            queue_ns: elapsed(frame.received, start),
            apply_ns: elapsed(mark, applied),
            handoff_ns: timed.handoff_ns,
            reception_to_apply_ns: elapsed(frame.received, applied),
            class,
        }))
    }
}

struct TimingConsumer<'a, C> {
    consumer: &'a mut C,
    handoff_ns: u64,
}
impl<C: Consumer> Consumer for TimingConsumer<'_, C> {
    fn consume(&mut self, binding: Binding, event: &Event<'_>, applied: Instant) -> bool {
        let start = Instant::now();
        let accepted = self.consumer.consume(binding, event, applied);
        self.handoff_ns = elapsed(start, Instant::now());
        accepted
    }
}

pub trait Records {
    fn next_capture(&mut self) -> Result<Option<Record>>;
}
impl Records for Synthetic {
    fn next_capture(&mut self) -> Result<Option<Record>> {
        Ok(self.next())
    }
}
impl<R: Read> Records for Replay<R> {
    fn next_capture(&mut self) -> Result<Option<Record>> {
        self.next_record()
    }
}

/// A bounded local transport for either fixture generation or capture replay.
pub struct LocalTransport<R> {
    records: R,
    description: AdapterDescription,
    connection: Option<Uuid>,
    subscriptions: std::collections::HashSet<u32>,
    pending: Option<Record>,
    started: Option<Instant>,
}

impl<R: Records> LocalTransport<R> {
    pub fn new(records: R, max_subscriptions: usize, rate: u32) -> Result<Self> {
        if max_subscriptions == 0
            || max_subscriptions > MAX_SUBSCRIPTIONS
            || !(1..=1_000_000).contains(&rate)
        {
            return Err(Fault::Limit);
        }
        Ok(Self {
            records,
            connection: None,
            subscriptions: std::collections::HashSet::new(),
            pending: None,
            started: None,
            description: AdapterDescription {
                authentication: Authentication::Synthetic,
                capabilities: Capabilities {
                    sequences: SequenceMode::Stream,
                    depth: DepthMode::Full { updates: true },
                    trades: true,
                    snapshot_recovery: false,
                },
                limits: FeedLimits {
                    max_subscriptions,
                    messages_per_second: rate,
                    max_message_bytes: FRAME_BYTES,
                },
            },
        })
    }
}

impl<R: Records> Transport for LocalTransport<R> {
    fn description(&self) -> AdapterDescription {
        self.description
    }
    fn connect(&mut self, authorization: FeedAuthorization, connection: Uuid) -> Result<()> {
        if !authorization.is_synthetic() || authorization.source() != SOURCE || connection.is_nil()
        {
            return Err(Fault::AccessDenied);
        }
        self.connection = Some(connection);
        self.started.get_or_insert_with(Instant::now);
        Ok(())
    }
    fn subscribe(&mut self, request: SubscribeRequest<'_>) -> Result<SubscriptionAck> {
        let connection = self.connection.ok_or(Fault::Closed)?;
        let dispatch = request
            .token
            .strip_prefix("fixture-")
            .and_then(|text| text.parse::<u32>().ok())
            .ok_or(Fault::UnknownIdentifier)?;
        if dispatch as usize >= self.description.limits.max_subscriptions {
            return Err(Fault::UnknownIdentifier);
        }
        if request.scope != crate::runtime::Scope::Global || request.series.is_some() {
            return Err(Fault::UnknownIdentifier);
        }
        if !self.subscriptions.insert(dispatch) {
            return Err(Fault::Ambiguous);
        }
        Ok(SubscriptionAck {
            connection,
            dispatch,
        })
    }
    fn unsubscribe(&mut self, subscription: SubscriptionAck) -> Result<()> {
        if self.connection != Some(subscription.connection) {
            return Err(Fault::StaleConnection);
        }
        if !self.subscriptions.remove(&subscription.dispatch) {
            return Err(Fault::StaleSubscription);
        }
        Ok(())
    }
    fn request_snapshot(&mut self, _: SubscriptionAck) -> Result<()> {
        Err(Fault::Unsupported)
    }
    fn receive(&mut self, buffer: &mut [u8], deadline: Instant) -> Result<TransportEvent> {
        let started = self
            .started
            .filter(|_| self.connection.is_some())
            .ok_or(Fault::Closed)?;
        if self.pending.is_none() {
            self.pending = self.records.next_capture()?;
        }
        let Some(record) = &self.pending else {
            return Ok(TransportEvent::End);
        };
        let due = started + record.due;
        if due > deadline {
            return Err(Fault::Timeout);
        }
        if let Some(wait) = due.checked_duration_since(Instant::now()) {
            std::thread::sleep(wait);
        }
        let record = self.pending.take().expect("pending replay record");
        let decoded = WireDecoder.decode(record.bytes())?;
        match decoded.control() {
            Some(Control::Heartbeat) => Ok(TransportEvent::Heartbeat),
            Some(Control::Disconnect) => {
                self.close();
                Ok(TransportEvent::Disconnected)
            }
            Some(Control::Reconnect) => Ok(TransportEvent::Heartbeat),
            None => {
                if !self.subscriptions.contains(&decoded.dispatch) {
                    // Filtering an already-sequenced capture would create a gap.
                    self.close();
                    return Err(Fault::UnknownIdentifier);
                }
                let target = buffer.get_mut(..record.len).ok_or(Fault::Limit)?;
                target.copy_from_slice(record.bytes());
                Ok(TransportEvent::Frame(record.len))
            }
        }
    }
    fn close(&mut self) {
        self.connection = None;
        self.subscriptions.clear();
    }
}
