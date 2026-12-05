use anyhow::{Result, ensure};
use bytes::Bytes;
use prost::Message;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::Duration,
};
use uuid::Uuid;

use super::{
    ERROR, Field, INITIAL, Key, MAX_OUTBOUND, MAX_SUBSCRIPTIONS, RESYNC, UPDATES, VERSION,
    exact_quantity,
    transport::Dial,
    wire::{self, record::Data},
};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Time(i64, u32);

fn time(value: &Option<wire::Stamp>) -> Result<Time> {
    let value = value
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing timestamp"))?;
    ensure!(value.nanos < 1_000_000_000, "timestamp nanos");
    Ok(Time(value.seconds, value.nanos))
}

#[derive(Default)]
pub struct Reference {
    epoch: Option<(Uuid, Uuid, Uuid, i64)>,
    revision: u64,
    sequence: u64,
    watermark: u64,
    requested: HashSet<Key>,
    dictionary: HashMap<u32, Key>,
    pub quotes: HashMap<u32, wire::Quote>,
    pub statistics: HashMap<u32, wire::Statistics>,
    pub depth: HashMap<u32, wire::Book>,
    pub stale: HashSet<u32>,
    candles: HashMap<u32, BTreeMap<Time, (u64, Option<wire::Candlestick>)>>,
    trade_sequence: HashMap<u32, u64>,
    failed: bool,
    pub received: u64,
    pub gaps: u64,
    pub resync_reason: Option<u32>,
}

impl Reference {
    pub fn candle_count(&self) -> usize {
        self.candles
            .values()
            .flat_map(|history| history.values())
            .filter(|(_, value)| value.is_some())
            .count()
    }
    pub fn command(&mut self, keys: impl IntoIterator<Item = Key>) -> Result<Bytes> {
        let mut requested = HashSet::new();
        let mut selectors = Vec::new();
        for key in keys {
            ensure!(
                requested.len() < MAX_SUBSCRIPTIONS && requested.insert(key),
                "duplicate or excessive subscription"
            );
            selectors.push(key.selector());
        }
        self.requested = requested;
        Ok(wire::Command {
            version: VERSION,
            revision: self.revision + 1,
            selectors,
            selective_revocation: true,
        }
        .encode_to_vec()
        .into())
    }

    pub fn apply(&mut self, bytes: &[u8]) -> Result<u32> {
        let result = self.decode_and_apply(bytes);
        if result.is_err() {
            self.failed = true;
            self.invalidate();
        }
        result
    }

    pub fn invalidate(&mut self) {
        self.stale.extend(self.dictionary.keys().copied());
        self.depth.clear();
    }

    fn decode_and_apply(&mut self, bytes: &[u8]) -> Result<u32> {
        ensure!(!self.failed, "must reconnect after invalid data");
        ensure!(
            !bytes.is_empty() && bytes.len() <= MAX_OUTBOUND,
            "response frame size"
        );
        let frame = wire::Envelope::decode(bytes)?;
        ensure!(
            frame.version == VERSION && frame.catalog_version >= 0,
            "unsupported protocol or catalog version"
        );
        let epoch = (
            Uuid::from_slice(&frame.instance)?,
            Uuid::from_slice(&frame.connection)?,
            Uuid::from_slice(&frame.catalog_generation)?,
            frame.catalog_version,
        );
        ensure!(
            !epoch.0.is_nil() && !epoch.1.is_nil() && !epoch.2.is_nil(),
            "nil epoch"
        );
        ensure!(
            self.epoch.is_none_or(|prior| prior == epoch),
            "wrong connection or catalog generation"
        );
        ensure!(self.resync_reason.is_none(), "must reconnect after resync");
        match frame.kind {
            INITIAL => {
                ensure!(
                    frame.sequence == 0
                        && self.revision.checked_add(1) == Some(frame.revision)
                        && frame.records.len() <= MAX_SUBSCRIPTIONS * 2
                        && frame.dictionary.len() + frame.withheld.len() == self.requested.len()
                        && frame.withdrawals.is_empty()
                        && frame.watermark >= self.watermark,
                    "snapshot shape or revision"
                );
                let mut dictionary = HashMap::with_capacity(frame.dictionary.len());
                let mut selected = HashSet::new();
                for missing in &frame.withheld {
                    let key = Key::parse(missing)?;
                    ensure!(
                        self.requested.contains(&key) && selected.insert(key),
                        "invalid withheld selector"
                    );
                }
                for entry in &frame.dictionary {
                    let key = Key::parse(
                        entry
                            .selector
                            .as_ref()
                            .ok_or_else(|| anyhow::anyhow!("missing selector"))?,
                    )?;
                    ensure!(
                        self.requested.contains(&key)
                            && selected.insert(key)
                            && entry.key != 0
                            && entry.price_scale <= 18
                            && entry.quantity_scale <= 18
                            && entry.tick > 0
                            && entry.step > 0
                            && entry.series.is_some() == matches!(key.field, Field::Candles(_))
                            && dictionary.insert(entry.key, key).is_none(),
                        "invalid dictionary"
                    );
                }
                self.epoch = Some(epoch);
                self.revision = frame.revision;
                self.sequence = 0;
                self.watermark = frame.watermark;
                self.dictionary = dictionary;
                self.quotes.clear();
                self.statistics.clear();
                self.depth.clear();
                self.candles.clear();
                self.trade_sequence.clear();
                self.stale = self.dictionary.keys().copied().collect();
            }
            UPDATES => {
                ensure!(
                    self.epoch == Some(epoch)
                        && self.revision == frame.revision
                        && self.sequence.checked_add(1) == Some(frame.sequence)
                        && frame.dictionary.is_empty()
                        && frame.watermark >= self.watermark
                        && frame.withheld.is_empty()
                        && frame.withdrawals.len() <= MAX_SUBSCRIPTIONS
                        && frame.records.len() <= 128
                        && (!frame.records.is_empty() || !frame.withdrawals.is_empty()),
                    "downstream continuity gap"
                );
                self.sequence = frame.sequence;
                self.watermark = frame.watermark;
                for key in frame.withdrawals {
                    ensure!(
                        self.dictionary.remove(&key).is_some(),
                        "invalid withdrawn key"
                    );
                    self.quotes.remove(&key);
                    self.statistics.remove(&key);
                    self.depth.remove(&key);
                    self.candles.remove(&key);
                    self.trade_sequence.remove(&key);
                    self.stale.remove(&key);
                }
            }
            RESYNC => {
                ensure!(
                    frame.reason != 0
                        && frame.records.is_empty()
                        && frame.dictionary.is_empty()
                        && frame.withheld.is_empty()
                        && frame.withdrawals.is_empty(),
                    "malformed resync"
                );
                self.invalidate();
                self.resync_reason = Some(frame.reason);
                self.gaps += 1;
                return Ok(frame.kind);
            }
            ERROR => {
                ensure!(
                    frame.reason != 0
                        && frame.records.is_empty()
                        && frame.dictionary.is_empty()
                        && frame.withheld.is_empty()
                        && frame.withdrawals.is_empty(),
                    "malformed error"
                );
                return Ok(frame.kind);
            }
            _ => anyhow::bail!("unsupported message kind"),
        }
        for bytes in frame.records {
            let row = wire::Record::decode(bytes)?;
            self.apply_record(row, frame.kind == INITIAL)?;
            if frame.kind == UPDATES {
                self.received += 1;
            }
        }
        Ok(frame.kind)
    }

    fn apply_record(&mut self, row: wire::Record, initial: bool) -> Result<()> {
        let field = self
            .dictionary
            .get(&row.key)
            .ok_or_else(|| anyhow::anyhow!("unknown dictionary key"))?
            .field;
        let payload = row
            .data
            .ok_or_else(|| anyhow::anyhow!("unsupported record type"))?;
        let current = match (field, payload) {
            (Field::Quote, Data::Quote(q)) => {
                ensure!(
                    (1..=4).contains(&q.freshness) && q.volume.is_none_or(|n| n >= 0),
                    "quote validity"
                );
                if q.received.is_some() {
                    time(&q.received)?;
                }
                let fresh = q.freshness == 2;
                self.quotes.insert(row.key, q);
                fresh
            }
            (Field::Statistics, Data::Statistics(s)) => {
                ensure!(s.ratio_denominator.is_none_or(|n| n > 0), "session ratio");
                let fresh = s.fresh;
                self.statistics.insert(row.key, s);
                fresh
            }
            (Field::Depth, Data::Book(b)) => {
                self.apply_book(row.key, b, initial)?;
                true
            }
            (Field::Candles(_), Data::Active(c)) | (Field::Candles(_), Data::Completed(c)) => {
                let start = time(&c.start)?;
                let revision = c.revision;
                self.apply_candle(row.key, start, revision, Some(c))?;
                true
            }
            (Field::Candles(_), Data::Correction(c)) => {
                self.apply_candle(row.key, time(&c.start)?, c.revision, c.candle)?;
                true
            }
            (Field::Trades, Data::Trade(t)) => {
                ensure!(
                    !initial && t.quantity > 0 && time(&t.received).is_ok(),
                    "invalid trade"
                );
                if let Some(sequence) = t.source_sequence {
                    ensure!(
                        self.trade_sequence
                            .get(&row.key)
                            .is_none_or(|&prior| sequence > prior),
                        "trade order"
                    );
                    self.trade_sequence.insert(row.key, sequence);
                }
                true
            }
            (_, Data::Status(s)) => {
                ensure!(s.code != 0, "invalid status");
                self.depth.remove(&row.key);
                if s.code == super::StatusCode::UpstreamReset as u32 {
                    self.candles.remove(&row.key);
                    self.trade_sequence.remove(&row.key);
                    self.quotes.remove(&row.key);
                    self.statistics.remove(&row.key);
                }
                self.gaps += 1;
                false
            }
            _ => anyhow::bail!("field and record disagree"),
        };
        if current {
            self.stale.remove(&row.key);
        } else {
            self.stale.insert(row.key);
        }
        Ok(())
    }

    fn apply_candle(
        &mut self,
        key: u32,
        start: Time,
        revision: u64,
        candle: Option<wire::Candlestick>,
    ) -> Result<()> {
        ensure!(revision > 0, "zero candle revision");
        if let Some(c) = &candle {
            ensure!(
                time(&c.start)? == start
                    && time(&c.end)? > start
                    && c.revision == revision
                    && (1..=3).contains(&c.phase)
                    && c.low <= c.open.min(c.close)
                    && c.high >= c.open.max(c.close)
                    && c.volume.as_ref().is_none_or(|v| exact_quantity(v) >= 0)
                    && c.trades.is_none_or(|n| n <= c.observations),
                "invalid candle"
            );
        }
        let candles = self.candles.entry(key).or_default();
        if let Some((prior, _)) = candles.get(&start) {
            ensure!(revision >= *prior, "obsolete candle revision");
            if revision == *prior {
                return Ok(());
            }
        }
        candles.insert(start, (revision, candle));
        if candles.len() > 512 {
            candles.pop_first();
        }
        Ok(())
    }

    fn apply_book(&mut self, key: u32, book: wire::Book, initial: bool) -> Result<()> {
        if book.mode != 0 {
            ensure!(
                book.changes.is_empty() && (1..=65).contains(&book.mode),
                "invalid book image"
            );
            validate_book(&book)?;
            self.depth.insert(key, book);
            return Ok(());
        }
        ensure!(
            !initial
                && book.bids.is_empty()
                && book.asks.is_empty()
                && (1..=crate::market_data::MAX_CHANGES).contains(&book.changes.len()),
            "invalid incremental book update"
        );
        let base = self
            .depth
            .get_mut(&key)
            .filter(|b| b.mode == 1)
            .ok_or_else(|| anyhow::anyhow!("delta without full snapshot"))?;
        for update in book.changes {
            let level = update
                .level
                .ok_or_else(|| anyhow::anyhow!("missing depth level"))?;
            ensure!(level.quantity >= 0, "negative depth quantity");
            let side = if update.ask {
                &mut base.asks
            } else {
                &mut base.bids
            };
            side.retain(|v| v.price != level.price);
            if level.quantity > 0 {
                side.push(level);
            }
        }
        base.asks.sort_unstable_by_key(|l| l.price);
        base.bids
            .sort_unstable_by_key(|l| std::cmp::Reverse(l.price));
        validate_book(base)
    }
}

fn validate_book(book: &wire::Book) -> Result<()> {
    let bound = if book.mode == 1 {
        64
    } else {
        (book.mode - 1) as usize
    };
    ensure!(
        book.bids.len() <= bound
            && book.asks.len() <= bound
            && book.bids.iter().chain(&book.asks).all(|l| l.quantity > 0)
            && book.bids.windows(2).all(|p| p[0].price > p[1].price)
            && book.asks.windows(2).all(|p| p[0].price < p[1].price)
            && book
                .bids
                .first()
                .zip(book.asks.first())
                .is_none_or(|(a, b)| a.price < b.price),
        "book image reconciliation"
    );
    Ok(())
}

pub async fn subscribe(
    dial: &mut Dial,
    state: &mut Reference,
    keys: impl IntoIterator<Item = Key>,
    deadline: Duration,
) -> Result<()> {
    dial.send(state.command(keys)?).await?;
    tokio::time::timeout(deadline, async {
        loop {
            let bytes = dial
                .receive()
                .await?
                .ok_or_else(|| anyhow::anyhow!("closed before snapshot"))?;
            match state.apply(&bytes)? {
                INITIAL => return Ok(()),
                UPDATES => (),
                _ => anyhow::bail!("subscription not admitted"),
            }
        }
    })
    .await?
}
