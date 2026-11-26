use std::{collections::BTreeMap, fmt::Write as _};

use chrono::{DateTime, Datelike, Days, Months, NaiveDate, SecondsFormat};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub const SECOND: i64 = 1_000_000;
const DAY: i64 = 86_400 * SECOND;
const START: i64 = 1_735_689_600 * SECOND;
pub const FRAMES: [i64; 7] = [60, 300, 900, 3600, -1, -7, -30];

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Row {
    pub ts: i64,
    pub id: i64,
    pub rev: i64,
    pub series: i64,
    pub kind: i64,
    pub ticks: Option<String>,
    pub units: Option<String>,
    pub detail: String,
}

fn id(prefix: u32, number: u64) -> String {
    format!("{prefix:08x}-0ecc-49cf-a419-{number:012x}")
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

pub fn source(index: u64) -> Row {
    let rnd = mix(index.wrapping_add(0x9e37_79b9_7f4a_7c15));
    let active = if (4..=5).contains(&index) {
        0
    } else if rnd % 100 < 72 {
        rnd % 32
    } else {
        rnd % 4096
    };
    let kind = match rnd % 100 {
        0..=11 => 1,  // genuine trade-shaped fixture
        12..=20 => 3, // depth base
        21..=25 => 4, // depth delta
        26..=30 => 5, // index
        31..=35 => 6, // open interest
        36..=40 => 7, // session statistics
        41..=42 => 8, // gap
        _ => 2,       // quote image, possibly with cumulative volume
    };
    let partition = index / 250_000;
    let ts = observed_time(index);
    let kind = match index {
        0..=3 => 9,
        4..=5 => 1,
        _ => kind,
    };
    let ticks = match (index, kind) {
        (0, _) => Some(i64::MIN),
        (1, _) => Some(i64::MAX),
        (2, _) => Some(0),
        (4..=5, _) => Some(25),
        (3, _) | (_, 8) => None,
        _ => Some((rnd % 501) as i64 - 100),
    };
    let units = match (index, kind) {
        (0, _) => Some(i128::MAX),
        (1, _) => Some(i128::MIN),
        (2, _) => Some(0),
        (4..=5, _) => Some(13),
        (3, _) | (_, 8) => None,
        _ => Some(i128::from(rnd % 12500)),
    };
    let nanoseconds = ts * 1000
        + if (4..=5).contains(&index) {
            50
        } else {
            (rnd % 1000) as i64
        };
    let provider = if kind == 1 {
        Some((index + 1).to_string())
    } else {
        None
    };
    let book = matches!(kind, 2..=4).then(|| {
        (0..if kind == 3 { 2 + (rnd % 7) } else { 2 })
            .map(|n| [95 - n as i64, 105 + n as i64, (rnd % 10_000) as i64])
            .collect::<Vec<_>>()
    });
    Row {
        ts,
        id: index as i64 + 1,
        rev: 1,
        series: active as i64,
        kind,
        ticks: ticks.map(|v| v.to_string()),
        units: units.map(|v| v.to_string()),
        detail: json!({
            "instrument":id(1, active), "listing":(kind!=5).then(||id(2,active)),
            "asset":active % 8, "expired_fixture":active % 17 == 0, "provider":id(3,active % 3),
            "source_context":id(4,active % 7), "connection":id(5,partition),
            "source_event":provider, "local_sequence":index+1,
            "catalog_version":1 + partition / 3, "specification":id(6, active + 4096 * (partition / 5)),
            "price_scale":active % 5, "quantity_scale":active % 7, "timezone":"Etc/UTC",
            "trading_date":DateTime::from_timestamp_micros(ts).unwrap().date_naive(),
            "received_ns":nanoseconds.to_string(),
            "provider_ns":(kind != 8).then(||(nanoseconds-900).to_string()),
            "exchange_ns":(kind==1).then(|| (nanoseconds-1500).to_string()),
            "quality":u8::from(index.is_multiple_of(97)), "book":book,
        }).to_string(),
    }
}

pub fn observed_time(index: u64) -> i64 {
    let time_index = if index == 5 { 4 } else { index };
    START + (time_index / 250_000) as i64 * DAY + (time_index % 250_000) as i64 * 1000
}

pub fn candle(index: u64, rev: i64) -> Row {
    let (lane, step) = if index < 42_000 {
        (index % 14, index / 14)
    } else {
        (14, index - 42_000)
    };
    let frame = FRAMES[(lane % 7) as usize];
    let anchor = NaiveDate::from_ymd_opt(2005, 1, 3).unwrap();
    let (date, open, end_date, close, session) = if frame > 0 {
        let per_day = 21_600 / frame as u64;
        let day = step / per_day;
        let start = anchor + Days::new(day / 5 * 7 + day % 5);
        let offset = (step % per_day) as i64 * frame + 9 * 3600;
        (start, offset, start, offset + frame, Some(day + 1))
    } else {
        let (start, end) = match frame {
            -1 => {
                let start = anchor + Days::new(step / 5 * 7 + step % 5);
                (start, start + Days::new(1))
            }
            -7 => (
                anchor + Days::new(step * 7),
                anchor + Days::new((step + 1) * 7),
            ),
            _ => {
                let month = anchor.with_day(1).unwrap();
                let step = step as u32;
                (month + Months::new(step), month + Months::new(step + 1))
            }
        };
        (start, 0, end, 0, None)
    };
    let ts = date
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_micros()
        + open * SECOND;
    let until = end_date
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_micros()
        + close * SECOND;
    let price = mix(index) as i64 % 100_000 + rev;
    let method = if lane < 7 { "trades" } else { "last-price" };
    let removed = rev > 1 && index.is_multiple_of(10);
    Row {
        ts,
        id: index as i64 + 1,
        rev,
        series: lane as i64,
        kind: if removed { 2 } else { 1 },
        ticks: (!removed).then(|| price.to_string()),
        units: (!removed && lane < 7).then(|| (i128::from(i64::MAX) * 2 + 1).to_string()),
        detail: json!({
            "instrument":id(1,lane / 7), "listing":id(2,lane / 7), "provider":id(3,0),
            "source_context":id(4,0), "specification":id(6,lane/7), "price_scale":2,
            "quantity_scale":3, "method":method, "calendar":id(7,0), "calendar_revision":1,
            "timezone":"Etc/UTC", "trading_date":date, "session":session, "session_kind":"regular",
            "frame":frame, "until_us":until, "recorded_us":until+rev*SECOND,
            "phase":if rev == 1 {"provisional"} else {"final"}, "corrected":rev>1,
            "ohlc":(!removed).then_some([price-2, price+3, price-5, price]),
            "complete":!removed && lane<7, "gap":removed.then_some("unresolved")
        })
        .to_string(),
    }
}

pub fn iso(ts: i64) -> String {
    DateTime::from_timestamp_micros(ts)
        .unwrap()
        .to_rfc3339_opts(SecondsFormat::Micros, true)
}

/// Length-prefixed canonical JSON preserves nulls, units and field ordering in the oracle.
pub fn hash(rows: impl IntoIterator<Item = Row>) -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    for row in rows {
        let bytes = serde_json::to_vec(&row).expect("serializable fixture");
        hash.update((bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
    }
    let mut result = String::new();
    for byte in hash.finalize() {
        write!(result, "{byte:02x}").expect("string");
    }
    result
}

pub fn latest(rows: &[Row], series: i64, before: (i64, i64), limit: usize) -> Vec<Row> {
    let mut result = BTreeMap::<(i64, i64), &Row>::new();
    for row in rows
        .iter()
        .filter(|r| r.series == series && (r.ts, r.id) < before)
    {
        let current = result.entry((row.ts, row.id)).or_insert(row);
        if current.rev < row.rev {
            *current = row;
        }
    }
    result
        .into_values()
        .rev()
        .filter(|r| r.kind != 2)
        .take(limit)
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_null_zero_limits_and_submicrosecond_clock() {
        let rows: Vec<_> = (0..4).map(source).collect();
        assert_eq!(rows[0].ticks, Some(i64::MIN.to_string()));
        assert_eq!(rows[1].ticks, Some(i64::MAX.to_string()));
        assert_eq!(rows[0].units, Some(i128::MAX.to_string()));
        assert_eq!(rows[1].units, Some(i128::MIN.to_string()));
        assert_eq!(rows[2].units.as_deref(), Some("0"));
        assert_eq!(rows[3].units, None);
        let detail: serde_json::Value = serde_json::from_str(&rows[0].detail).unwrap();
        let received: i64 = detail["received_ns"].as_str().unwrap().parse().unwrap();
        assert_eq!(received.div_euclid(1000), rows[0].ts);
        assert_ne!(received.rem_euclid(1000), 0);
    }

    #[test]
    fn latest_is_revision_aware_before_cursor_and_limit() {
        let rows = vec![
            candle(140, 3),
            candle(0, 2),
            candle(14, 2),
            candle(140, 1),
            candle(14, 1),
            candle(14, 1),
            candle(28, 1),
        ];
        let first = latest(&rows, 0, (i64::MAX, i64::MAX), 1);
        assert_eq!(first, [candle(28, 1)]);
        let next = latest(&rows, 0, (first[0].ts, first[0].id), 100);
        assert_eq!(next, [candle(14, 2)]);
        assert_ne!(hash(rows.clone()), hash(rows.into_iter().rev()));
    }

    #[test]
    fn identical_financial_values_keep_distinct_replay_identity() {
        let first = source(4);
        let second = source(5);
        assert_eq!(
            (first.ts, first.series, first.kind),
            (second.ts, second.series, second.kind)
        );
        assert_eq!((&first.ticks, &first.units), (&second.ticks, &second.units));
        assert_ne!(first.id, second.id);
        assert_ne!(hash([first]), hash([second]));
    }
}
