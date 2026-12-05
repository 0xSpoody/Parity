//! Checked-in prost representation of protocol/gateway/v1.proto.
use bytes::Bytes;
use prost::Message;

#[derive(Clone, PartialEq, Message)]
pub struct Stamp {
    #[prost(int64, tag = "1")]
    pub seconds: i64,
    #[prost(uint32, tag = "2")]
    pub nanos: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct Wide {
    #[prost(sfixed64, tag = "1")]
    pub high: i64,
    #[prost(fixed64, tag = "2")]
    pub low: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct Level {
    #[prost(sint64, tag = "1")]
    pub price: i64,
    #[prost(sint64, tag = "2")]
    pub quantity: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct Change {
    #[prost(bool, tag = "1")]
    pub ask: bool,
    #[prost(message, optional, tag = "2")]
    pub level: Option<Level>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Selector {
    #[prost(bytes = "bytes", tag = "1")]
    pub instrument: Bytes,
    #[prost(bytes = "bytes", tag = "2")]
    pub listing: Bytes,
    #[prost(bytes = "bytes", tag = "3")]
    pub provider: Bytes,
    #[prost(bytes = "bytes", tag = "4")]
    pub dataset: Bytes,
    #[prost(uint32, tag = "5")]
    pub stream: u32,
    #[prost(uint32, tag = "6")]
    pub field: u32,
    #[prost(uint32, tag = "7")]
    pub timeframe: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct Command {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(uint64, tag = "2")]
    pub revision: u64,
    #[prost(message, repeated, tag = "3")]
    pub selectors: Vec<Selector>,
    #[prost(bool, tag = "4")]
    pub selective_revocation: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct Dictionary {
    #[prost(uint32, tag = "1")]
    pub key: u32,
    #[prost(message, optional, tag = "2")]
    pub selector: Option<Selector>,
    #[prost(uint32, tag = "3")]
    pub price_scale: u32,
    #[prost(uint32, tag = "4")]
    pub quantity_scale: u32,
    #[prost(sint64, tag = "5")]
    pub tick: i64,
    #[prost(sint64, tag = "6")]
    pub step: i64,
    #[prost(message, optional, tag = "7")]
    pub series: Option<Series>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Series {
    #[prost(uint32, tag = "1")]
    pub method: u32,
    #[prost(bytes = "bytes", tag = "2")]
    pub calendar: Bytes,
    #[prost(uint32, tag = "3")]
    pub calendar_revision: u32,
    #[prost(uint32, tag = "4")]
    pub session_kind: u32,
    #[prost(bytes = "bytes", tag = "5")]
    pub specification: Bytes,
}

#[derive(Clone, PartialEq, Message)]
pub struct Quote {
    #[prost(sint64, optional, tag = "1")]
    pub last: Option<i64>,
    #[prost(message, optional, tag = "2")]
    pub bid: Option<Level>,
    #[prost(message, optional, tag = "3")]
    pub ask: Option<Level>,
    #[prost(sint64, optional, tag = "4")]
    pub volume: Option<i64>,
    #[prost(uint32, tag = "6")]
    pub freshness: u32,
    #[prost(bool, tag = "7")]
    pub last_fresh: bool,
    #[prost(bool, tag = "8")]
    pub best_fresh: bool,
    #[prost(bool, tag = "9")]
    pub book_synchronized: bool,
    #[prost(sint32, optional, tag = "10")]
    pub trading_day: Option<i32>,
    #[prost(uint32, optional, tag = "11")]
    pub session: Option<u32>,
    #[prost(uint32, optional, tag = "12")]
    pub status: Option<u32>,
    #[prost(message, optional, tag = "13")]
    pub exchange: Option<Stamp>,
    #[prost(message, optional, tag = "14")]
    pub provider: Option<Stamp>,
    #[prost(message, optional, tag = "15")]
    pub received: Option<Stamp>,
    #[prost(message, optional, tag = "16")]
    pub last_trade_at: Option<Stamp>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Statistics {
    #[prost(sint64, optional, tag = "1")]
    pub open: Option<i64>,
    #[prost(sint64, optional, tag = "2")]
    pub high: Option<i64>,
    #[prost(sint64, optional, tag = "3")]
    pub low: Option<i64>,
    #[prost(sint64, optional, tag = "4")]
    pub previous_close: Option<i64>,
    #[prost(sint64, optional, tag = "5")]
    pub volume: Option<i64>,
    #[prost(message, optional, tag = "7")]
    pub change: Option<Wide>,
    #[prost(sint64, optional, tag = "8")]
    pub ratio_denominator: Option<i64>,
    #[prost(bool, tag = "9")]
    pub fresh: bool,
    #[prost(message, optional, tag = "10")]
    pub received: Option<Stamp>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Book {
    #[prost(uint32, tag = "1")]
    pub mode: u32,
    #[prost(message, repeated, tag = "2")]
    pub bids: Vec<Level>,
    #[prost(message, repeated, tag = "3")]
    pub asks: Vec<Level>,
    #[prost(message, repeated, tag = "4")]
    pub changes: Vec<Change>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Candlestick {
    #[prost(bytes = "bytes", tag = "18")]
    pub history_revision: Bytes,
    #[prost(message, optional, tag = "1")]
    pub start: Option<Stamp>,
    #[prost(message, optional, tag = "2")]
    pub end: Option<Stamp>,
    #[prost(sint32, tag = "3")]
    pub trading_day: i32,
    #[prost(uint32, optional, tag = "4")]
    pub session: Option<u32>,
    #[prost(bool, tag = "5")]
    pub clipped: bool,
    #[prost(bool, tag = "6")]
    pub calendar_complete: bool,
    #[prost(sint64, tag = "7")]
    pub open: i64,
    #[prost(sint64, tag = "8")]
    pub high: i64,
    #[prost(sint64, tag = "9")]
    pub low: i64,
    #[prost(sint64, tag = "10")]
    pub close: i64,
    #[prost(message, optional, tag = "11")]
    pub volume: Option<Wide>,
    #[prost(bool, tag = "12")]
    pub volume_complete: bool,
    #[prost(uint64, tag = "13")]
    pub observations: u64,
    #[prost(uint64, optional, tag = "14")]
    pub trades: Option<u64>,
    #[prost(uint32, tag = "15")]
    pub phase: u32,
    #[prost(uint32, tag = "16")]
    pub quality: u32,
    #[prost(uint64, tag = "17")]
    pub revision: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct Revision {
    #[prost(message, optional, tag = "1")]
    pub start: Option<Stamp>,
    #[prost(uint64, tag = "2")]
    pub revision: u64,
    #[prost(message, optional, tag = "3")]
    pub candle: Option<Candlestick>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Trade {
    #[prost(sint64, tag = "1")]
    pub price: i64,
    #[prost(sint64, tag = "2")]
    pub quantity: i64,
    #[prost(uint64, optional, tag = "3")]
    pub source_sequence: Option<u64>,
    #[prost(message, optional, tag = "4")]
    pub exchange: Option<Stamp>,
    #[prost(message, optional, tag = "5")]
    pub provider: Option<Stamp>,
    #[prost(message, optional, tag = "6")]
    pub received: Option<Stamp>,
    #[prost(sint32, tag = "7")]
    pub trading_day: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct Status {
    #[prost(uint32, tag = "1")]
    pub code: u32,
    #[prost(message, optional, tag = "2")]
    pub from: Option<Stamp>,
    #[prost(message, optional, tag = "3")]
    pub until: Option<Stamp>,
    #[prost(uint32, tag = "4")]
    pub detail: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct Record {
    #[prost(uint32, tag = "1")]
    pub key: u32,
    #[prost(oneof = "record::Data", tags = "10, 11, 12, 13, 14, 15, 16, 17")]
    pub data: Option<record::Data>,
}
pub mod record {
    use super::*;
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Data {
        #[prost(message, tag = "10")]
        Quote(Quote),
        #[prost(message, tag = "11")]
        Statistics(Statistics),
        #[prost(message, tag = "12")]
        Book(Book),
        #[prost(message, tag = "13")]
        Active(Candlestick),
        #[prost(message, tag = "14")]
        Completed(Candlestick),
        #[prost(message, tag = "15")]
        Correction(Revision),
        #[prost(message, tag = "16")]
        Trade(Trade),
        #[prost(message, tag = "17")]
        Status(Status),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct Envelope {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(bytes = "bytes", tag = "2")]
    pub instance: Bytes,
    #[prost(bytes = "bytes", tag = "3")]
    pub connection: Bytes,
    #[prost(bytes = "bytes", tag = "4")]
    pub catalog_generation: Bytes,
    #[prost(int64, tag = "5")]
    pub catalog_version: i64,
    #[prost(uint64, tag = "6")]
    pub revision: u64,
    #[prost(uint64, tag = "7")]
    pub sequence: u64,
    #[prost(uint32, tag = "8")]
    pub kind: u32,
    #[prost(uint64, tag = "9")]
    pub watermark: u64,
    #[prost(message, repeated, tag = "10")]
    pub dictionary: Vec<Dictionary>,
    #[prost(bytes = "bytes", repeated, tag = "11")]
    pub records: Vec<Bytes>,
    #[prost(uint32, tag = "12")]
    pub reason: u32,
    #[prost(bool, tag = "13")]
    pub history_complete: bool,
    #[prost(message, repeated, tag = "14")]
    pub withheld: Vec<Selector>,
    #[prost(uint32, repeated, tag = "15")]
    pub withdrawals: Vec<u32>,
}
