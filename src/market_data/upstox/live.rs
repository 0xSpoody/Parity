//! Wire projection of Upstox MarketDataFeed.proto, including full-mode candles.
use std::{
    collections::{BTreeMap, HashSet},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use prost::Message;
use reqwest::Url;
use serde::Deserialize;
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message as WsMessage, protocol::WebSocketConfig},
};
use uuid::Uuid;

use crate::{
    input::valid_isin,
    market_data::{
        BarImage, BarPeriod, Capabilities, Decimal, DepthMode, Observation, Precision,
        QuoteDetails, QuoteImage, SequenceMode, SessionStats,
    },
};

pub const AUTHORIZE: &str = "https://api.upstox.com/v3/feed/market-data-feed/authorize";
pub(super) const MAX_AUTH_BODY: usize = 4096;
pub(super) const MAX_KEYS: usize = 200;
pub(super) const MIXED_FULL_LIMIT: usize = 1_500;
const MAX_FRAME: usize = 512 * 1024;
pub const CAPABILITIES: Capabilities = Capabilities {
    sequences: SequenceMode::Unsequenced,
    depth: DepthMode::None,
    trades: false,
    snapshot_recovery: false,
};

/// A one-use credential. Consume it at the connection attempt and never log it.
pub struct SocketTicket(Url);

#[derive(Deserialize)]
struct Authorization {
    status: String,
    data: Redirect,
}

#[derive(Deserialize)]
struct Redirect {
    authorized_redirect_uri: String,
}

impl SocketTicket {
    pub fn decode(body: &[u8]) -> Result<Self> {
        ensure!(
            body.len() <= MAX_AUTH_BODY,
            "oversized Upstox authorization response"
        );
        let reply: Authorization = serde_json::from_slice(body)
            .map_err(|_| anyhow::anyhow!("invalid Upstox authorization response"))?;
        ensure!(
            reply.status == "success",
            "Upstox feed authorization refused"
        );
        let uri = zeroize::Zeroizing::new(reply.data.authorized_redirect_uri);
        let url =
            Url::parse(&uri).map_err(|_| anyhow::anyhow!("invalid Upstox socket redirect"))?;
        let host_ok = url
            .domain()
            .is_some_and(|host| host.ends_with(".upstox.com"));
        ensure!(
            url.scheme() == "wss"
                && host_ok
                && url.port_or_known_default() == Some(443)
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
                && url.path() == "/market-data-feeder/v3/upstox-developer-api/feeds",
            "untrusted Upstox socket redirect"
        );
        let mut keys = HashSet::new();
        for (key, value) in url.query_pairs() {
            ensure!(
                matches!(key.as_ref(), "requestId" | "code")
                    && !value.is_empty()
                    && value.len() <= 512
                    && keys.insert(key),
                "invalid Upstox socket parameters"
            );
        }
        ensure!(keys.len() == 2, "incomplete Upstox socket ticket");
        Ok(Self(url))
    }

    pub fn into_url(self) -> Url {
        self.0
    }
}

pub struct Socket {
    wire: WebSocketStream<MaybeTlsStream<TcpStream>>,
    deadline: Duration,
}

pub enum SocketEvent {
    Data {
        frame: Frame,
        received_at: DateTime<Utc>,
        received: Instant,
    },
    Heartbeat,
    Closed,
}

impl Socket {
    /// Authorize each connection separately. A lost connection invalidates its ticket.
    pub async fn connect(ticket: SocketTicket, deadline: Duration) -> Result<Self> {
        ensure!(
            log::max_level() <= log::LevelFilter::Info,
            "verbose socket diagnostics are disallowed with credentials"
        );
        let url = ticket.into_url();
        Self::dial(url.as_str(), deadline).await
    }

    pub(super) async fn dial(url: &str, deadline: Duration) -> Result<Self> {
        ensure!(
            !deadline.is_zero() && deadline <= Duration::from_secs(30),
            "invalid Upstox socket timeout"
        );
        let configuration = WebSocketConfig::default()
            .max_message_size(Some(MAX_FRAME))
            .max_frame_size(Some(MAX_FRAME))
            .read_buffer_size(16 * 1024)
            .write_buffer_size(0)
            .max_write_buffer_size(MAX_FRAME);
        let (wire, _) = timeout(
            deadline,
            connect_async_with_config(url, Some(configuration), true),
        )
        .await
        .context("Upstox socket connection timed out")?
        .map_err(|_| anyhow::anyhow!("Upstox socket connection failed"))?;
        Ok(Self { wire, deadline })
    }

    pub async fn subscription(
        &mut self,
        id: Uuid,
        operation: Subscription,
        keys: &[&str],
    ) -> Result<()> {
        timeout(
            self.deadline,
            self.wire
                .send(WsMessage::Binary(command(id, operation, keys)?.into())),
        )
        .await
        .context("Upstox subscription timed out")?
        .map_err(|_| anyhow::anyhow!("Upstox subscription write failed"))
    }

    pub async fn receive(
        &mut self,
        precision: &BTreeMap<String, Precision>,
    ) -> Result<SocketEvent> {
        let next = timeout(self.deadline, self.wire.next())
            .await
            .context("Upstox socket read timed out")?;
        let Some(next) = next else {
            return Ok(SocketEvent::Closed);
        };
        match next.map_err(|_| anyhow::anyhow!("Upstox socket read failed"))? {
            WsMessage::Binary(bytes) => Ok(SocketEvent::Data {
                received_at: Utc::now(),
                received: Instant::now(),
                frame: decode(&bytes, precision)?,
            }),
            WsMessage::Ping(_) => {
                timeout(self.deadline, self.wire.flush())
                    .await
                    .context("Upstox pong timed out")?
                    .map_err(|_| anyhow::anyhow!("Upstox pong write failed"))?;
                Ok(SocketEvent::Heartbeat)
            }
            WsMessage::Pong(_) => Ok(SocketEvent::Heartbeat),
            WsMessage::Close(_) => {
                let _ = timeout(self.deadline, self.wire.flush()).await;
                Ok(SocketEvent::Closed)
            }
            _ => anyhow::bail!("unsupported Upstox socket frame"),
        }
    }

    pub async fn close(mut self) {
        let _ = timeout(
            self.deadline.min(Duration::from_secs(1)),
            self.wire.close(None),
        )
        .await;
    }
}

#[derive(Clone, Copy)]
pub enum Subscription {
    Add,
    AddFull,
    Promote,
    Demote,
    Remove,
}

pub fn command(id: Uuid, operation: Subscription, keys: &[&str]) -> Result<Vec<u8>> {
    let mut unique = HashSet::new();
    ensure!(
        !id.is_nil()
            && (1..=MAX_KEYS).contains(&keys.len())
            && keys.iter().all(|key| cash_key(key) && unique.insert(*key)),
        "invalid Upstox subscription request"
    );
    let (method, mode) = match operation {
        Subscription::Add => ("sub", "ltpc"),
        Subscription::AddFull => ("sub", "full"),
        Subscription::Promote => ("change_mode", "full"),
        Subscription::Demote => ("change_mode", "ltpc"),
        Subscription::Remove => ("unsub", "ltpc"),
    };
    Ok(serde_json::to_vec(
        &serde_json::json!({"guid":id,"method":method,
        "data":{"mode":mode,"instrumentKeys":keys}}),
    )?)
}

pub(super) fn cash_key(key: &str) -> bool {
    key.split_once('|')
        .is_some_and(|(segment, isin)| matches!(segment, "NSE_EQ" | "BSE_EQ") && valid_isin(isin))
}

// The map wire entries are decoded as repeated messages to detect duplicates.
#[derive(Clone, PartialEq, Message)]
struct Response {
    #[prost(int32, tag = "1")]
    kind: i32,
    #[prost(message, repeated, tag = "2")]
    feeds: Vec<Entry>,
    #[prost(int64, tag = "3")]
    current_ts: i64,
    #[prost(message, optional, tag = "4")]
    market: Option<MarketInfo>,
}

#[derive(Clone, PartialEq, Message)]
struct MarketInfo {
    #[prost(message, repeated, tag = "1")]
    segments: Vec<SegmentStatus>,
}

#[derive(Clone, PartialEq, Message)]
struct SegmentStatus {
    #[prost(string, tag = "1")]
    segment: String,
    #[prost(enumeration = "MarketStatus", tag = "2")]
    status: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum MarketStatus {
    PreOpenStart = 0,
    PreOpenEnd = 1,
    NormalOpen = 2,
    NormalClose = 3,
    ClosingStart = 4,
    ClosingEnd = 5,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct CashMarkets {
    pub nse: Option<MarketStatus>,
    pub bse: Option<MarketStatus>,
}

impl CashMarkets {
    pub(super) fn normal_open(&self, key: &str) -> bool {
        let status = match key.split_once('|').map(|(segment, _)| segment) {
            Some("NSE_EQ") => self.nse,
            Some("BSE_EQ") => self.bse,
            _ => None,
        };
        status == Some(MarketStatus::NormalOpen)
    }
}

#[derive(Clone, PartialEq, Message)]
struct Entry {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(message, optional, tag = "2")]
    feed: Option<Feed>,
}

#[derive(Clone, PartialEq, Message)]
struct Feed {
    #[prost(message, optional, tag = "1")]
    ltpc: Option<Ltpc>,
    #[prost(message, optional, tag = "2")]
    full: Option<FullFeed>,
    #[prost(bytes, optional, tag = "3")]
    depth: Option<Vec<u8>>,
    #[prost(int32, tag = "4")]
    mode: i32,
}

// Field numbers and wire types match the official Market Data Feed V3 proto.
// Unused depth, greeks and auction fields are skipped by prost.
#[derive(Clone, PartialEq, Message)]
struct FullFeed {
    #[prost(message, optional, tag = "1")]
    market: Option<MarketFullFeed>,
    #[prost(bytes, optional, tag = "2")]
    index: Option<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct MarketFullFeed {
    #[prost(message, optional, tag = "1")]
    ltpc: Option<Ltpc>,
    #[prost(message, optional, tag = "4")]
    market_ohlc: Option<MarketOhlc>,
}

#[derive(Clone, PartialEq, Message)]
struct MarketOhlc {
    #[prost(message, repeated, tag = "1")]
    ohlc: Vec<Ohlc>,
}

#[derive(Clone, PartialEq, Message)]
struct Ohlc {
    #[prost(string, tag = "1")]
    interval: String,
    #[prost(double, tag = "2")]
    open: f64,
    #[prost(double, tag = "3")]
    high: f64,
    #[prost(double, tag = "4")]
    low: f64,
    #[prost(double, tag = "5")]
    close: f64,
    #[prost(int64, tag = "6")]
    vol: i64,
    #[prost(int64, tag = "7")]
    ts: i64,
}

impl Ohlc {
    fn normalize(self, terms: Precision, provider_at: DateTime<Utc>) -> Result<Option<BarImage>> {
        let period = match self.interval.as_str() {
            "I1" => BarPeriod::Minute,
            "I30" => BarPeriod::ThirtyMinutes,
            "1d" => BarPeriod::Day,
            _ => return Ok(None),
        };
        let start = timestamp(self.ts)?;
        ensure!(
            self.ts % 60_000 == 0 && start <= provider_at,
            "invalid Upstox bar time"
        );
        let [open, high, low, close] = [self.open, self.high, self.low, self.close];
        let prices = crate::analytics::Ohlc {
            open: coefficient(open, terms)?,
            high: coefficient(high, terms)?,
            low: coefficient(low, terms)?,
            close: coefficient(close, terms)?,
        };
        ensure!(
            prices.low <= prices.open.min(prices.close)
                && prices.high >= prices.open.max(prices.close),
            "invalid Upstox OHLC range"
        );
        // A proto3 scalar does not distinguish absent from zero. Positive
        // interval volume is attributable. A wire zero remains unknown.
        ensure!(self.vol >= 0, "invalid Upstox interval volume");
        let volume = (self.vol > 0)
            .then(|| terms.quantity(Decimal::new(self.vol.into(), 0)))
            .transpose()?;
        Ok(Some(BarImage {
            period,
            start,
            trading_date: start
                .with_timezone(&chrono::FixedOffset::east_opt(19800).expect("IST"))
                .date_naive(),
            prices,
            volume,
        }))
    }
}

#[derive(Clone, PartialEq, Message)]
struct Ltpc {
    #[prost(double, tag = "1")]
    last: f64,
    #[prost(int64, tag = "2")]
    last_time: i64,
    #[prost(int64, tag = "3")]
    last_quantity: i64,
    #[prost(double, tag = "4")]
    previous_close: f64,
    #[prost(message, optional, tag = "5")]
    indicative_price: Option<IndicativePrice>,
}

#[derive(Clone, Copy, PartialEq, Message)]
struct IndicativePrice {
    #[prost(double, tag = "1")]
    value: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Quote {
    pub last: i64,
    pub last_trade_at: DateTime<Utc>,
    pub previous_close: Option<i64>,
    pub auction: bool,
    pub bars: Vec<BarImage>,
}

impl Quote {
    pub fn observation(&self) -> Observation<'static> {
        Observation::QuoteImage(QuoteImage {
            last: self.last,
            indicative: false,
            volume: None,
            stats: self.previous_close.map(|previous_close| SessionStats {
                previous_close: Some(previous_close),
                ..SessionStats::default()
            }),
            details: Some(QuoteDetails {
                last_trade_time: Some(self.last_trade_at),
                ..QuoteDetails::default()
            }),
            depth: None,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Frame {
    MarketInfo {
        provider_at: DateTime<Utc>,
        cash: CashMarkets,
    },
    Quotes {
        initial: bool,
        provider_at: DateTime<Utc>,
        rows: BTreeMap<String, Quote>,
    },
}

pub fn decode(bytes: &[u8], precision: &BTreeMap<String, Precision>) -> Result<Frame> {
    ensure!(
        !bytes.is_empty() && bytes.len() <= MAX_FRAME && precision.len() <= MAX_KEYS,
        "invalid Upstox frame bound"
    );
    let response = Response::decode(bytes).context("invalid Upstox protobuf")?;
    let provider_at = timestamp(response.current_ts)?;
    if response.kind == 2 {
        let info = response
            .market
            .context("missing Upstox market information")?;
        ensure!(
            response.feeds.is_empty() && info.segments.len() <= 64,
            "invalid Upstox market info shape"
        );
        let mut cash = CashMarkets::default();
        for entry in info.segments {
            let status = match entry.segment.as_str() {
                "NSE_EQ" => &mut cash.nse,
                "BSE_EQ" => &mut cash.bse,
                _ => continue,
            };
            ensure!(
                status
                    .replace(
                        MarketStatus::try_from(entry.status)
                            .context("unknown Upstox cash market state")?
                    )
                    .is_none(),
                "duplicate Upstox cash market state"
            );
        }
        return Ok(Frame::MarketInfo { provider_at, cash });
    }
    ensure!(
        matches!(response.kind, 0 | 1)
            && response.market.is_none()
            && !response.feeds.is_empty()
            && response.feeds.len() <= MAX_KEYS,
        "unsupported Upstox frame shape"
    );
    let mut rows = BTreeMap::new();
    for row in response.feeds {
        let terms = precision
            .get(&row.key)
            .copied()
            .filter(|_| cash_key(&row.key))
            .context("unmapped Upstox cash key")?;
        let feed = row.feed.context("missing Upstox feed entry")?;
        let (tick, mut bars) = match (feed.mode, feed.ltpc, feed.full, feed.depth) {
            (0, Some(tick), None, None) => (tick, Vec::new()),
            (
                1,
                None,
                Some(FullFeed {
                    market: Some(market),
                    index: None,
                }),
                None,
            ) => {
                let mut bars = Vec::new();
                let mut seen = HashSet::new();
                if let Some(native) = market.market_ohlc {
                    ensure!(native.ohlc.len() <= 16, "too many Upstox candle images");
                    for image in native.ohlc {
                        if let Some(bar) = image.normalize(terms, provider_at)? {
                            ensure!(
                                seen.insert((bar.period, bar.start)),
                                "duplicate Upstox candle image"
                            );
                            bars.push(bar);
                        }
                    }
                }
                (market.ltpc.context("missing Upstox full-feed LTPC")?, bars)
            }
            _ => anyhow::bail!("unsupported Upstox feed mode"),
        };
        let last_trade_at = timestamp(tick.last_time)?;
        let auction = tick.indicative_price.is_some();
        if auction {
            bars.clear();
        }
        ensure!(
            last_trade_at <= provider_at && tick.last_quantity >= 0,
            "invalid Upstox trade image"
        );
        let last = coefficient(tick.last, terms)?;
        let previous_close = (tick.previous_close != 0.0)
            .then(|| coefficient(tick.previous_close, terms))
            .transpose()?;
        ensure!(
            rows.insert(
                row.key,
                Quote {
                    last,
                    last_trade_at,
                    previous_close,
                    auction,
                    bars,
                }
            )
            .is_none(),
            "duplicate Upstox instrument entry"
        );
    }
    Ok(Frame::Quotes {
        initial: response.kind == 0,
        provider_at,
        rows,
    })
}

fn timestamp(millis: i64) -> Result<DateTime<Utc>> {
    ensure!(millis > 0, "missing Upstox source time");
    DateTime::from_timestamp_millis(millis).context("invalid Upstox source time")
}

fn coefficient(value: f64, precision: Precision) -> Result<i64> {
    ensure!(
        value.is_finite() && value > 0.0 && precision.price_scale <= 18,
        "invalid Upstox price"
    );
    let factor = 10f64.powi(i32::from(precision.price_scale));
    let rounded = (value * factor).round();
    // Within this magnitude, adjacent decimal coefficients encode to distinct
    // doubles. Require the coefficient to round-trip through the wire value.
    ensure!(
        rounded < (1_u64 << 50) as f64 && rounded / factor == value,
        "Upstox price is outside unambiguous catalogue precision"
    );
    precision
        .price(Decimal::new(rounded as i128, precision.price_scale))
        .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documented_subscription_and_redirect_shape() {
        let key = "NSE_EQ|INE999A01015";
        for (operation, method, mode) in [
            (Subscription::Add, "sub", "ltpc"),
            (Subscription::Remove, "unsub", "ltpc"),
            (Subscription::AddFull, "sub", "full"),
            (Subscription::Promote, "change_mode", "full"),
            (Subscription::Demote, "change_mode", "ltpc"),
        ] {
            let data: serde_json::Value =
                serde_json::from_slice(&command(Uuid::from_u128(1), operation, &[key]).unwrap())
                    .unwrap();
            assert_eq!(data["method"], method);
            assert_eq!(data["data"]["mode"], mode);
            assert_eq!(data["data"]["instrumentKeys"], serde_json::json!([key]));
        }
        assert!(command(Uuid::from_u128(1), Subscription::Add, &[key, key]).is_err());
        let decode = |uri: &str| {
            SocketTicket::decode(
                serde_json::to_string(&serde_json::json!({"status":"success",
            "data":{"authorized_redirect_uri":uri}}))
                .unwrap()
                .as_bytes(),
            )
        };
        let path =
            "/market-data-feeder/v3/upstox-developer-api/feeds?requestId=fixture&code=marker";
        let official = format!("wss://xyz.upstox.com{path}");
        assert_eq!(decode(&official).unwrap().into_url().as_str(), official);
        for url in [
            format!("ws://xyz.upstox.com{path}"),
            format!("wss://xyz.upstox.com.invalid{path}"),
            format!("wss://xyz.upstox.com:8080{path}"),
            format!("wss://x@xyz.upstox.com{path}"),
            format!("{official}&code=duplicate"),
        ] {
            assert!(decode(&url).is_err());
        }
    }

    #[test]
    fn full_mode_reads_native_intervals_and_never_substitutes_daily_volume() {
        let key = "NSE_EQ|INE999A01015".to_owned();
        let terms = Precision::new(2, 0, "0.05".parse().unwrap(), "1".parse().unwrap()).unwrap();
        let precision = BTreeMap::from([(key.clone(), terms)]);
        let encode = |minute_volume| {
            let bar = |interval: &str, vol, ts| Ohlc {
                interval: interval.into(),
                open: 125.05,
                high: 125.25,
                low: 125.05,
                close: 125.15,
                vol,
                ts,
            };
            Response {
                kind: 1,
                current_ts: 1744019943812,
                market: None,
                feeds: vec![Entry {
                    key: key.clone(),
                    feed: Some(Feed {
                        mode: 1,
                        full: Some(FullFeed {
                            market: Some(MarketFullFeed {
                                ltpc: Some(Ltpc {
                                    last: 125.15,
                                    last_time: 1744019942000,
                                    last_quantity: 5,
                                    previous_close: 120.50,
                                    indicative_price: None,
                                }),
                                market_ohlc: Some(MarketOhlc {
                                    ohlc: vec![
                                        bar("1d", 50_000, 1743964200000),
                                        bar("I1", minute_volume, 1744019940000),
                                    ],
                                }),
                            }),
                            index: None,
                        }),
                        ..Default::default()
                    }),
                }],
            }
            .encode_to_vec()
        };
        let Frame::Quotes { rows, .. } = decode(&encode(73), &precision).unwrap() else {
            panic!("quotes")
        };
        let quote = &rows[&key];
        assert_eq!(quote.bars[0].volume, Some(50_000));
        assert_eq!(quote.bars[1].volume, Some(73));
        assert_eq!(quote.bars[1].start.timestamp_millis(), 1744019940000);
        assert_eq!(quote.bars[1].prices.high, 12525);
        let Frame::Quotes { rows, .. } = decode(&encode(0), &precision).unwrap() else {
            panic!("quotes")
        };
        assert_eq!(rows[&key].bars[1].volume, None);
        assert!(decode(&encode(-10), &precision).is_err());
    }

    #[test]
    fn wire_cash_price_and_timestamp_are_exact_and_never_trade_evidence() {
        let key = "NSE_EQ|INE999A01015".to_owned();
        let terms = Precision::new(2, 0, "0.05".parse().unwrap(), "1".parse().unwrap()).unwrap();
        let precision = BTreeMap::from([(key.clone(), terms)]);
        let entry = |last| Entry {
            key: key.clone(),
            feed: Some(Feed {
                ltpc: Some(Ltpc {
                    last,
                    last_time: 1_732_775_008_001,
                    last_quantity: 3,
                    previous_close: 123.45,
                    indicative_price: None,
                }),
                ..Default::default()
            }),
        };
        let measure = |feeds| {
            decode(
                &Response {
                    kind: 0,
                    feeds,
                    current_ts: 1_732_775_008_661,
                    market: None,
                }
                .encode_to_vec(),
                &precision,
            )
        };
        let Frame::Quotes {
            initial,
            provider_at,
            rows,
        } = measure(vec![entry(125.05)]).unwrap()
        else {
            panic!("quote image")
        };
        assert!(initial);
        assert_eq!(provider_at.timestamp_millis(), 1_732_775_008_661);
        assert_eq!(
            (
                rows[&key].last,
                rows[&key].previous_close,
                rows[&key].last_trade_at.timestamp_millis()
            ),
            (12505, Some(12345), 1_732_775_008_001)
        );
        let Observation::QuoteImage(image) = rows[&key].observation() else {
            panic!("canonical quote image")
        };
        assert_eq!(image.last, 12505);
        assert_eq!(
            image.stats.and_then(|stats| stats.previous_close),
            Some(12345)
        );
        assert_eq!(
            image.details.and_then(|details| details.last_trade_time),
            Some(rows[&key].last_trade_at)
        );
        assert!(image.volume.is_none() && image.depth.is_none());
        for invalid in [125.051, 125.03, -1.0, 0.0, f64::NAN, f64::INFINITY] {
            assert!(measure(vec![entry(invalid)]).is_err());
        }
        assert!(measure(vec![entry(125.05_f64.next_up())]).is_err());
        assert!(measure(vec![entry(125.05), entry(125.05)]).is_err());
        assert!(decode(&[0x10], &precision).is_err());
    }

    #[tokio::test]
    async fn loopback_uses_binary_subscriptions_pong_and_a_fresh_connection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/", listener.local_addr().unwrap());
        let source = tokio::spawn(async move {
            for session in 0..2 {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut peer = tokio_tungstenite::accept_async(tcp).await.unwrap();
                let assert_command = |msg, method| {
                    let WsMessage::Binary(bytes) = msg else {
                        panic!("expected binary command")
                    };
                    let doc: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                    assert_eq!(doc["method"], method);
                    assert_eq!(
                        doc["data"]["instrumentKeys"],
                        serde_json::json!(["BSE_EQ|INE999A01015"])
                    );
                };
                assert_command(peer.next().await.unwrap().unwrap(), "sub");
                peer.send(WsMessage::Ping(b"offline".as_slice().into()))
                    .await
                    .unwrap();
                assert!(
                    matches!(peer.next().await.unwrap().unwrap(),WsMessage::Pong(bytes) if bytes.as_ref()==b"offline")
                );
                // Market info at timestamp 1 ms, with an empty but present market message.
                peer.send(WsMessage::Binary(
                    vec![0x08, 0x02, 0x18, 0x01, 0x22, 0x00].into(),
                ))
                .await
                .unwrap();
                if session == 0 {
                    assert_command(peer.next().await.unwrap().unwrap(), "unsub");
                }
                peer.close(None).await.unwrap();
            }
        });
        for session in 0..2 {
            let mut socket = Socket::dial(&url, Duration::from_secs(3)).await.unwrap();
            socket
                .subscription(Uuid::new_v4(), Subscription::Add, &["BSE_EQ|INE999A01015"])
                .await
                .unwrap();
            assert!(matches!(
                socket.receive(&BTreeMap::new()).await.unwrap(),
                SocketEvent::Heartbeat
            ));
            assert!(matches!(socket.receive(&BTreeMap::new()).await.unwrap(),
                SocketEvent::Data{frame:Frame::MarketInfo{provider_at,..},..} if provider_at.timestamp_millis()==1));
            if session == 0 {
                socket
                    .subscription(
                        Uuid::new_v4(),
                        Subscription::Remove,
                        &["BSE_EQ|INE999A01015"],
                    )
                    .await
                    .unwrap();
            }
            assert!(matches!(
                socket.receive(&BTreeMap::new()).await.unwrap(),
                SocketEvent::Closed
            ));
        }
        source.await.unwrap();
    }

    #[test]
    fn wire_market_status_distinguishes_open_closed_and_unknown_cash_venues() {
        let segment = |segment: &str, status| SegmentStatus {
            segment: segment.into(),
            status,
        };
        let decode = |segments| {
            super::decode(
                &Response {
                    kind: 2,
                    feeds: vec![],
                    current_ts: 1,
                    market: Some(MarketInfo { segments }),
                }
                .encode_to_vec(),
                &BTreeMap::new(),
            )
        };
        let Frame::MarketInfo { cash, .. } = decode(vec![
            segment("NSE_EQ", 2),
            segment("BSE_EQ", 3),
            segment("UNSUPPORTED", 99),
        ])
        .unwrap() else {
            panic!("market prelude")
        };
        assert!(cash.normal_open("NSE_EQ|INE999A01015"));
        assert!(!cash.normal_open("BSE_EQ|INE999A01015"));
        assert!(decode(vec![segment("NSE_EQ", 99)]).is_err());
        assert!(decode(vec![segment("NSE_EQ", 2), segment("NSE_EQ", 2)]).is_err());
    }
}
