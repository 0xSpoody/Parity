//! OHLC Quotes V3 keyed by the exact instrument token in the response body.
use std::collections::BTreeMap;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, FixedOffset, Utc};
use reqwest::Url;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::{
    analytics::Ohlc,
    market_data::{BarImage, BarPeriod, Decimal, Precision},
};

use super::{FetchError, HistoricalClient, MAX_BODY, live};

#[derive(Clone, Copy)]
pub enum SnapshotPeriod {
    Minute,
    Day,
}

impl SnapshotPeriod {
    fn period(self) -> BarPeriod {
        match self {
            Self::Minute => BarPeriod::Minute,
            Self::Day => BarPeriod::Day,
        }
    }
    fn url(self, keys: &BTreeMap<String, Precision>) -> Result<Url> {
        ensure!(
            (1..=live::MAX_KEYS).contains(&keys.len())
                && keys.keys().all(|key| live::cash_key(key)),
            "invalid OHLC quote batch"
        );
        let mut url = Url::parse("https://api.upstox.com/v3/market-quote/ohlc")?;
        url.query_pairs_mut()
            .append_pair(
                "instrument_key",
                &keys
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .join(","),
            )
            .append_pair(
                "interval",
                match self {
                    Self::Minute => "I1",
                    Self::Day => "1d",
                },
            );
        Ok(url)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct OhlcSnapshot {
    pub previous: Option<BarImage>,
    pub current: Option<BarImage>,
}

impl HistoricalClient {
    /// Call only after checking receive/process scope for the requested keys.
    /// The last_price field carries no trade timestamp and is not a tick.
    pub async fn quote_bars(
        &self,
        period: SnapshotPeriod,
        keys: &BTreeMap<String, Precision>,
    ) -> Result<BTreeMap<String, OhlcSnapshot>, FetchError> {
        let response = self
            .get(
                period.url(keys).map_err(FetchError::InvalidRequest)?,
                MAX_BODY,
                false,
            )
            .await?;
        decode(&response, keys, period, Utc::now()).map_err(FetchError::Decode)
    }
}

#[derive(Deserialize)]
struct Reply<'a> {
    status: &'a str,
    #[serde(borrow)]
    data: BTreeMap<String, Row<'a>>,
}

#[derive(Deserialize)]
struct Row<'a> {
    instrument_token: &'a str,
    #[serde(borrow)]
    prev_ohlc: Option<Bar<'a>>,
    #[serde(borrow)]
    live_ohlc: Option<Bar<'a>>,
}

#[derive(Deserialize)]
struct Bar<'a> {
    #[serde(borrow)]
    open: &'a RawValue,
    #[serde(borrow)]
    high: &'a RawValue,
    #[serde(borrow)]
    low: &'a RawValue,
    #[serde(borrow)]
    close: &'a RawValue,
    volume: Option<i64>,
    ts: i64,
}

fn decode(
    bytes: &[u8],
    keys: &BTreeMap<String, Precision>,
    period: SnapshotPeriod,
    now: DateTime<Utc>,
) -> Result<BTreeMap<String, OhlcSnapshot>> {
    let reply: Reply<'_> = serde_json::from_slice(bytes)?;
    ensure!(
        reply.status == "success" && reply.data.len() <= keys.len(),
        "invalid Upstox OHLC quote response"
    );
    let mut result = BTreeMap::new();
    for row in reply.data.into_values() {
        let terms = *keys
            .get(row.instrument_token)
            .context("unrequested Upstox OHLC key")?;
        let bar = |bar: Bar<'_>| {
            let start =
                DateTime::from_timestamp_millis(bar.ts).context("invalid Upstox OHLC time")?;
            ensure!(
                bar.ts > 0 && bar.ts % 60_000 == 0 && start <= now,
                "invalid Upstox OHLC start"
            );
            let price = |value: &RawValue| -> Result<i64> {
                let amount = terms.price(value.get().parse()?)?;
                ensure!(amount > 0, "invalid Upstox OHLC price");
                Ok(amount)
            };
            let prices = Ohlc {
                open: price(bar.open)?,
                high: price(bar.high)?,
                low: price(bar.low)?,
                close: price(bar.close)?,
            };
            ensure!(
                prices.low <= prices.open.min(prices.close)
                    && prices.high >= prices.open.max(prices.close),
                "invalid Upstox OHLC range"
            );
            Ok(BarImage {
                period: period.period(),
                start,
                trading_date: start
                    .with_timezone(&FixedOffset::east_opt(19800).expect("IST"))
                    .date_naive(),
                prices,
                volume: bar
                    .volume
                    .map(|quantity| terms.quantity(Decimal::new(quantity.into(), 0)))
                    .transpose()?,
            })
        };
        let previous = row.prev_ohlc.map(bar).transpose()?;
        let current = row.live_ohlc.map(bar).transpose()?;
        ensure!(
            previous.zip(current).is_none_or(|(a, b)| a.start < b.start),
            "Upstox OHLC snapshots out of order"
        );
        ensure!(
            result
                .insert(
                    row.instrument_token.into(),
                    OhlcSnapshot { previous, current }
                )
                .is_none(),
            "duplicate Upstox OHLC token"
        );
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_uses_exact_token_time_decimal_and_interval_quantity() {
        let key = "NSE_EQ|INE999A01015".to_owned();
        let keys = BTreeMap::from([(
            key.clone(),
            Precision::new(2, 0, "0.05".parse().unwrap(), "1".parse().unwrap()).unwrap(),
        )]);
        let body = br#"{"status":"success","data":{"NSE_EQ:SYNTHETIC":{"instrument_token":"NSE_EQ|INE999A01015","last_price":149.99,"prev_ohlc":{"open":125.05,"high":125.25,"low":125.05,"close":125.10,"volume":42,"ts":1744019880000},"live_ohlc":{"open":125.10,"high":125.10,"low":125.10,"close":125.10,"volume":0,"ts":1744019940000}}}}"#;
        let quote = decode(
            body,
            &keys,
            SnapshotPeriod::Minute,
            DateTime::from_timestamp_millis(1744020000000).unwrap(),
        )
        .unwrap();
        let previous = quote[&key].previous.unwrap();
        assert_eq!(
            (previous.prices.open, previous.prices.close, previous.volume),
            (12505, 12510, Some(42))
        );
        assert_eq!(quote[&key].current.unwrap().volume, Some(0));
        assert!(decode(body, &BTreeMap::new(), SnapshotPeriod::Minute, Utc::now()).is_err());
    }
}
