//! Authorized imported daily editions. The synthetic capture and trade replay lane
//! is independent and never receives an observation from this module.
use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use bigdecimal::{BigDecimal, ToPrimitive};
use chrono::{DateTime, Datelike, Days, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgPool, Postgres, Transaction};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::tejhq::{Client, DailyBar, Exchange, Payload, Request};

use super::GrantUse;

pub mod benchmark;
pub mod minutes;
pub mod provider_projection;

const DAY: u8 = 13;
const WEEK: u8 = 14;
const MONTH: u8 = 15;
const YEAR: u8 = 16;
const DAILY_READ: &[GrantUse] = &[GrantUse::Retain, GrantUse::QueryRaw, GrantUse::Display];
const DERIVED_READ: &[GrantUse] = &[
    GrantUse::Retain,
    GrantUse::QueryDerived,
    GrantUse::Derive,
    GrantUse::Display,
];
const MAX_BATCH: usize = 366;
const MAX_ON_DEMAND: usize = 3;
const MAX_SNAPSHOT_ROUTES: usize = 10_000;

#[derive(Clone, FromRow, Serialize)]
pub struct Route {
    pub id: Uuid,
    pub listing_id: Uuid,
    pub instrument_id: Uuid,
    pub dataset_id: Uuid,
    pub provider_id: Uuid,
    pub provider_code: String,
    pub dataset_code: String,
    pub calendar_id: Uuid,
    pub timezone: String,
    pub exchange: String,
    pub symbol: String,
    pub series: String,
    pub isin: String,
    pub from_date: NaiveDate,
    pub until_date: Option<NaiveDate>,
    pub price_scale: i16,
}

#[derive(Clone, Deserialize, Serialize, FromRow, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Bar {
    pub trading_date: NaiveDate,
    #[serde(with = "decimal_text")]
    pub open: BigDecimal,
    #[serde(with = "decimal_text")]
    pub high: BigDecimal,
    #[serde(with = "decimal_text")]
    pub low: BigDecimal,
    #[serde(with = "decimal_text")]
    pub close: BigDecimal,
    pub volume: i64,
}

impl TryFrom<DailyBar> for Bar {
    type Error = anyhow::Error;

    fn try_from(value: DailyBar) -> Result<Self> {
        Ok(Self {
            trading_date: value.date,
            open: value.open,
            high: value.high,
            low: value.low,
            close: value.close,
            volume: value.volume.try_into()?,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputBar {
    pub bar: Bar,
    pub evidence: Uuid,
    pub supersedes: Option<i64>,
}

#[derive(Serialize, Default, Debug)]
pub struct Receipt {
    pub inserted: usize,
    pub replayed: usize,
}

#[derive(Serialize, Default)]
pub struct SnapshotReceipt {
    pub date: Option<NaiveDate>,
    pub source_rows: usize,
    pub eligible_routes: usize,
    pub absent: usize,
    pub ambiguous_or_invalid: usize,
    pub conflicting_editions: usize,
    pub inserted: usize,
    pub replayed: usize,
}

#[derive(Debug)]
pub struct Denied;
impl std::fmt::Display for Denied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("historical dataset scope denied")
    }
}
impl std::error::Error for Denied {}

#[derive(Debug)]
pub struct Conflict;
impl std::fmt::Display for Conflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("historical edition conflict")
    }
}
impl std::error::Error for Conflict {}

#[derive(FromRow)]
struct Day {
    date: NaiveDate,
    start_at: DateTime<Utc>,
    end_at: DateTime<Utc>,
    open_day: bool,
    calendar_known: bool,
    edition: Option<i64>,
    open: Option<BigDecimal>,
    high: Option<BigDecimal>,
    low: Option<BigDecimal>,
    close: Option<BigDecimal>,
    volume: Option<i64>,
    recently_checked: bool,
}

#[derive(Serialize)]
pub struct Candle {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub trading_date: NaiveDate,
    pub edition: i64,
    pub calendar_complete: bool,
    pub open: i64,
    pub high: i64,
    pub low: i64,
    pub close: i64,
    pub volume: i128,
}

pub struct Page {
    pub route: Route,
    pub minute_route: Uuid,
    pub archive: Option<Uuid>,
    pub frames: Vec<u8>,
    pub closures: Vec<(DateTime<Utc>, DateTime<Utc>)>,
    pub rows: Vec<Candle>,
    pub previous: Option<NaiveDate>,
    pub pending_days: u16,
    pub last_available: Option<NaiveDate>,
    pub session: ChartSession,
    pub forming: Option<PeriodProgress>,
    pub provisional_daily: Vec<Candle>,
}

pub struct PeriodProgress {
    pub candle: Candle,
    pub opening_known: bool,
    pub observed_until: DateTime<Utc>,
    pub session_end: DateTime<Utc>,
    pub session_complete: bool,
}

/// Prior completed days from one reviewed daily route. Today's independent
/// daily edition is excluded so it cannot be counted alongside a live image.
#[derive(Clone, Copy)]
pub struct LivePeriod {
    pub interval: crate::analytics::Interval,
    pub prior_prices: Option<crate::analytics::Ohlc>,
    pub prior_volume: i128,
}

#[derive(FromRow, Serialize)]
pub struct ChartSession {
    pub expected_date: Option<NaiveDate>,
    pub state: String,
}

async fn chart_session(db: &mut sqlx::PgConnection, route: &Route) -> Result<ChartSession> {
    Ok(sqlx::query_as("WITH dates AS (
        SELECT d.id,d.trading_date FROM reference.trading_day d WHERE d.calendar_id=$1
          AND upper_inf(d.recorded_during) AND d.trading_date BETWEEN $2 AND coalesce($3::date-1,'infinity'::date)
          AND d.trading_date <= (statement_timestamp() AT TIME ZONE $4)::date
      ), today AS (SELECT id FROM dates WHERE trading_date=(statement_timestamp() AT TIME ZONE $4)::date),
      sessions AS (SELECT d.trading_date,s.session_during FROM dates d JOIN reference.trading_session s ON s.day_id=d.id
        WHERE s.session_code='regular' AND lower(s.session_during)<=statement_timestamp())
      SELECT (SELECT max(trading_date) FROM sessions) AS expected_date,
          CASE WHEN EXISTS(SELECT FROM today JOIN reference.trading_session s ON s.day_id=today.id
                        WHERE s.session_code='closing-auction' AND s.session_during @> statement_timestamp()) THEN 'closing_auction'
               WHEN EXISTS(SELECT FROM today JOIN reference.trading_session s ON s.day_id=today.id
                        WHERE s.session_code='pre-open' AND s.session_during @> statement_timestamp()) THEN 'pre_open'
               WHEN EXISTS(SELECT FROM sessions WHERE session_during @> statement_timestamp()) THEN 'open'
               WHEN EXISTS(SELECT FROM today) THEN 'closed' ELSE 'unreviewed' END AS state")
        .bind(route.calendar_id).bind(route.from_date).bind(route.until_date).bind(&route.timezone)
        .fetch_one(db).await?)
}

struct Capture<'a> {
    date: NaiveDate,
    bar: Option<Bar>,
    uri: String,
    method: &'a str,
}

/// A single development host has bounded fill lanes. A request refreshes coverage
/// after acquiring its lane so concurrent opens cannot spend the same quota twice.
pub struct Store {
    pub(crate) db: PgPool,
    provider: Option<Arc<Client>>,
    fixture: Option<(Uuid, Vec<Bar>)>,
    stripes: Box<[Mutex<()>]>,
    snapshot_sync: Mutex<()>,
}

const ROUTES: &str = "SELECT r.id,r.listing_id,r.instrument_id,r.dataset_id,p.id provider_id,
    p.code::text provider_code,d.code::text dataset_code,lseg.calendar_id,cal.timezone_name timezone,
    r.exchange,r.symbol,r.series::text,r.isin,lower(r.valid_during) from_date,upper(r.valid_during) until_date,
    terms.price_scale
 FROM history_slice.eod_route r JOIN source.dataset d ON d.id=r.dataset_id
 JOIN source.provider p ON p.id=d.provider_id
 JOIN instrument.listing l ON l.id=r.listing_id AND l.instrument_id=r.instrument_id
 JOIN instrument.active_investment i ON i.id=l.instrument_id AND i.kind IN ('equity','fund_unit')
 JOIN reference.segment lseg ON lseg.id=l.segment_id
 JOIN reference.venue venue ON venue.id=lseg.venue_id AND venue.code=r.exchange
 JOIN reference.trading_calendar cal ON cal.id=lseg.calendar_id
 JOIN LATERAL (SELECT greatest(max(t.price_scale),history_slice.provider_chart_scale(r.id,NULL))::smallint price_scale
     FROM instrument.listing_terms t WHERE t.listing_id=l.id AND upper_inf(t.recorded_during)
     AND t.effective_during && tstzrange(lower(r.valid_during)::timestamp AT TIME ZONE cal.timezone_name,
          upper(r.valid_during)::timestamp AT TIME ZONE cal.timezone_name,'[)')) terms ON terms.price_scale IS NOT NULL";

fn coefficient(value: &BigDecimal, scale: i16) -> Result<i64> {
    ensure!((0..=18).contains(&scale), "unsupported price scale");
    let factor = 10_i64.pow(scale as u32);
    let scaled = value * factor;
    let coefficient = scaled.to_i64().context("price exceeds exact chart range")?;
    ensure!(scaled == coefficient, "price does not fit canonical scale");
    Ok(coefficient)
}

async fn grant(
    tx: &mut Transaction<'_, Postgres>,
    source_scope: &str,
    dataset: Uuid,
    operations: &[GrantUse],
) -> Result<Vec<(String, Uuid)>> {
    let codes: Vec<_> = operations.iter().map(|use_code| use_code.code()).collect();
    let grants: Vec<(String, Uuid)> = sqlx::query_as(
        "SELECT use_code::text,id FROM source.dataset_permission
         WHERE dataset_id=$1 AND scope_code=$2 AND use_code=ANY($3::text[]) AND decision='allow'
           AND effective_during @> statement_timestamp() AND upper_inf(recorded_during)",
    )
    .bind(dataset)
    .bind(source_scope)
    .bind(codes)
    .fetch_all(&mut **tx)
    .await?;
    if grants.len() != operations.len() {
        return Err(Denied.into());
    }
    Ok(grants)
}

fn verified_tej_dataset(route: &Route) -> bool {
    matches!(
        (route.exchange.as_str(), route.dataset_code.as_str()),
        ("NSE", "eod-nse-api") | ("BSE", "eod-bse-api")
    )
}

impl Store {
    pub async fn upstox_live_periods(
        &self,
        scope: &str,
        listing: Uuid,
        date: NaiveDate,
        price_scale: i16,
    ) -> Result<Vec<(crate::analytics::Timeframe, LivePeriod)>> {
        use crate::analytics::{Interval, Ohlc, Timeframe};
        let route: Option<Route> = sqlx::query_as(&format!(
            "{ROUTES}
            WHERE r.listing_id=$1 AND r.valid_during @> $2::date
              AND p.code='upstox' AND d.code='historical-daily-v3'"
        ))
        .bind(listing)
        .bind(date)
        .fetch_optional(&self.db)
        .await?;
        let Some(route) = route else {
            return Ok(Vec::new());
        };
        if !self
            .can_display_listing(scope, listing, route.instrument_id)
            .await?
        {
            return Ok(Vec::new());
        }
        match self.authorize(scope, route.dataset_id, DERIVED_READ).await {
            Ok(()) => (),
            Err(error) if error.is::<Denied>() => return Ok(Vec::new()),
            Err(error) => return Err(error),
        }
        let mut periods = Vec::new();
        let days = self
            .query_days(&route, period_start(date, YEAR).max(route.from_date), date)
            .await?;
        if days
            .last()
            .is_none_or(|day| day.date != date || !day.open_day || day.edition.is_some())
        {
            return Ok(periods);
        }
        for (code, frame) in [
            (WEEK, Timeframe::Weekly),
            (MONTH, Timeframe::Monthly),
            (YEAR, Timeframe::Yearly),
        ] {
            let start = period_start(date, code);
            let available = &days[days.partition_point(|day| day.date < start)..];
            if available.len() as i64 != (date - start).num_days() + 1 {
                continue;
            }
            let mut prior_prices: Option<Ohlc> = None;
            let mut prior_volume = 0_i128;
            let prior = &available[..available.len() - 1];
            if prior
                .iter()
                .any(|day| day.open_day && day.edition.is_none())
            {
                continue;
            }
            for day in prior.iter().filter(|day| day.open_day) {
                let exact = |value: &Option<BigDecimal>| {
                    coefficient(
                        value.as_ref().context("missing persisted price")?,
                        price_scale,
                    )
                };
                let high = exact(&day.high)?;
                let low = exact(&day.low)?;
                if let Some(prices) = &mut prior_prices {
                    prices.high = prices.high.max(high);
                    prices.low = prices.low.min(low);
                    prices.close = exact(&day.close)?;
                } else {
                    prior_prices = Some(Ohlc {
                        open: exact(&day.open)?,
                        high,
                        low,
                        close: exact(&day.close)?,
                    });
                }
                prior_volume += i128::from(day.volume.context("missing persisted volume")?);
            }
            let end = sqlx::query_scalar("SELECT $1::date::timestamp AT TIME ZONE $2")
                .bind(next_period(start, code))
                .bind(&route.timezone)
                .fetch_one(&self.db)
                .await?;
            periods.push((
                frame,
                LivePeriod {
                    interval: Interval {
                        start: available[0].start_at,
                        end,
                        trading_date: start,
                        session: None,
                        clipped: false,
                        calendar_complete: false,
                    },
                    prior_prices,
                    prior_volume,
                },
            ));
        }
        self.authorize(scope, route.dataset_id, DERIVED_READ)
            .await?;
        Ok(periods)
    }

    pub fn new(db: PgPool, provider: Option<Arc<Client>>) -> Self {
        Self {
            db,
            provider,
            fixture: None,
            stripes: (0..32).map(|_| Mutex::new(())).collect(),
            snapshot_sync: Mutex::new(()),
        }
    }

    pub fn with_fixture(mut self, route: Uuid, bars: Vec<Bar>) -> Result<Self> {
        ensure!(
            self.provider.is_none() && (1..=MAX_BATCH).contains(&bars.len()),
            "invalid synthetic source configuration"
        );
        self.fixture = Some((route, bars));
        Ok(self)
    }

    fn source_available(&self, route: &Route) -> bool {
        self.provider.is_some() && route.provider_code == "tejhq" && verified_tej_dataset(route)
            || self.fixture.as_ref().is_some_and(|(id, _)| *id == route.id)
                && route.provider_code == "parity-dev-test"
                && route.dataset_code == "eod-fixture"
    }

    pub async fn authorize(
        &self,
        source_scope: &str,
        dataset: Uuid,
        operations: &[GrantUse],
    ) -> Result<()> {
        let mut tx = self.db.begin().await?;
        grant(&mut tx, source_scope, dataset, operations).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn route(&self, id: Uuid) -> Result<Route> {
        sqlx::query_as(&format!("{ROUTES} WHERE r.id=$1"))
            .bind(id)
            .fetch_optional(&self.db)
            .await?
            .context("no qualified historical route")
    }

    pub async fn preflight_upstox(
        &self,
        source_scope: &str,
        route: &Route,
        request: &crate::market_data::upstox::DailyRequest<'_>,
    ) -> Result<()> {
        validate_upstox_route(route, request)?;
        let mut tx = self.db.begin().await?;
        let permitted: bool = sqlx::query_scalar(
            "SELECT history_slice.lock_upstox_daily_permissions($1,$2) IS NOT NULL",
        )
        .bind(route.dataset_id)
        .bind(source_scope)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(
            permitted,
            "Upstox history capture requires current source rights"
        );
        Self::check_closed_calendar(&mut tx, route, request.from, request.through, false).await?;
        Self::check_upstox_mapping(
            &mut tx,
            route,
            request.instrument_key,
            request.from,
            request.through,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn check_closed_calendar(
        tx: &mut Transaction<'_, Postgres>,
        route: &Route,
        from: NaiveDate,
        through: NaiveDate,
        require_regular: bool,
    ) -> Result<()> {
        let reviewed: bool = sqlx::query_scalar("SELECT count(*)=$4 AND coalesce(bool_and(
            NOT d.allows_sessions OR coalesce((SELECT max(upper(s.session_during)) FROM reference.trading_session s
              WHERE s.day_id=d.id AND (NOT $5 OR s.session_code='regular')) <= statement_timestamp(),false)),false)
          FROM reference.trading_day d WHERE d.calendar_id=$1 AND upper_inf(d.recorded_during)
            AND d.trading_date BETWEEN $2 AND $3")
            .bind(route.calendar_id).bind(from).bind(through)
            .bind((through-from).num_days()+1).bind(require_regular).fetch_one(&mut **tx).await?;
        ensure!(
            reviewed,
            "historical acquisition requires a complete reviewed calendar window and closed sessions"
        );
        Ok(())
    }

    /// Check the requested backfill partition even when none of its dates are due.
    pub async fn preflight_reliance_backfill(
        &self,
        scope: &str,
        route: &Route,
        request: &crate::market_data::upstox::DailyRequest<'_>,
        daily: bool,
    ) -> Result<()> {
        validate_upstox_route(route, request)?;
        ensure!(
            route.symbol == "RELIANCE"
                && route.series == "EQ"
                && request.instrument_key == "NSE_EQ|INE002A01018",
            "historical backfill is scoped to the reviewed RELIANCE NSE cash listing"
        );
        ensure!(
            request.from >= NaiveDate::from_ymd_opt(2024, 10, 28).unwrap(),
            "pre-bonus RELIANCE history requires verified price and volume treatment and a separate adjusted series"
        );
        let mut tx = self.db.begin().await?;
        let permission: Option<bool> = if daily {
            Some(
                sqlx::query_scalar(
                    "SELECT history_slice.lock_upstox_daily_permissions($1,$2) IS NOT NULL",
                )
                .bind(route.dataset_id)
                .bind(scope)
                .fetch_one(&mut *tx)
                .await?,
            )
        } else {
            sqlx::query_scalar(
                "SELECT history_slice.lock_upstox_minute_permissions(dataset_id,$2) IS NOT NULL
              FROM history_slice.minute_route WHERE route_id=$1",
            )
            .bind(route.id)
            .bind(scope)
            .fetch_optional(&mut *tx)
            .await?
        };
        ensure!(
            permission == Some(true),
            "backfill requires current source rights"
        );
        Self::check_closed_calendar(&mut tx, route, request.from, request.through, !daily).await?;
        Self::check_upstox_mapping(
            &mut tx,
            route,
            request.instrument_key,
            request.from,
            request.through,
        )
        .await?;
        let terms: bool = sqlx::query_scalar("SELECT coalesce(range_agg(effective_during) @> tstzrange(
              $2::date::timestamp AT TIME ZONE $4, ($3::date+1)::timestamp AT TIME ZONE $4,'[)'),false)
            FROM instrument.listing_terms WHERE listing_id=$1 AND upper_inf(recorded_during)")
            .bind(route.listing_id).bind(request.from).bind(request.through).bind(&route.timezone)
            .fetch_one(&mut *tx).await?;
        ensure!(
            terms,
            "backfill requires reviewed listing terms for every requested date"
        );
        tx.commit().await?;
        Ok(())
    }

    async fn check_upstox_mapping(
        tx: &mut Transaction<'_, Postgres>,
        route: &Route,
        key: &str,
        from: NaiveDate,
        through: NaiveDate,
    ) -> Result<()> {
        let mapped: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS (
                SELECT FROM generate_series($3::date::timestamp,$4::date::timestamp,interval '1 day') AS day(d)
                WHERE NOT EXISTS (
                    SELECT FROM history_slice.eod_route r
                    JOIN instrument.listing l ON l.id=r.listing_id AND l.instrument_id=r.instrument_id
                    JOIN reference.segment s ON s.id=l.segment_id
                    JOIN reference.trading_calendar c ON c.id=s.calendar_id
                    JOIN instrument.identifier_assignment a ON a.listing_id=l.id AND a.instrument_id=l.instrument_id
                       AND a.scope_segment_id=s.id AND a.value=$2 AND upper_inf(a.recorded_during)
                       AND a.effective_during @> (day.d AT TIME ZONE c.timezone_name)
                    JOIN instrument.identifier_namespace n ON n.id=a.namespace_id
                       AND n.authority_id=$5 AND n.reviewed_purpose='market-data'
                    WHERE r.id=$6 AND r.dataset_id=$1 AND r.valid_during @> day.d::date
                      AND c.timezone_name='Asia/Kolkata' AND NOT instrument.identity_quarantined(l.instrument_id)
                )
            )",
        )
        .bind(route.dataset_id)
        .bind(key)
        .bind(from)
        .bind(through)
        .bind(route.provider_id)
        .bind(route.id)
        .fetch_one(&mut **tx)
        .await?;
        ensure!(
            mapped,
            "Upstox historical key is unverified for the requested dates"
        );
        Ok(())
    }

    pub async fn persist(
        &self,
        source_scope: &str,
        route: &Route,
        rows: &[InputBar],
    ) -> Result<Receipt> {
        ensure!(
            !rows.is_empty() && rows.len() <= MAX_BATCH,
            "invalid daily batch bound"
        );
        let mut tx = self.db.begin().await?;
        Self::lock(&mut tx, route.id).await?;
        let permission = Self::write_permission(&mut tx, source_scope, route.dataset_id).await?;
        let mut receipt = Receipt::default();
        for row in rows {
            Self::put(&mut tx, route, row, permission, &mut receipt).await?;
        }
        tx.commit().await?;
        Ok(receipt)
    }

    pub async fn persist_upstox(
        &self,
        source_scope: &str,
        route: &Route,
        artifact: Uuid,
        request: &crate::market_data::upstox::DailyRequest<'_>,
        packet: &[u8],
        mut corrections: std::collections::BTreeMap<NaiveDate, i64>,
    ) -> Result<Receipt> {
        validate_upstox_route(route, request)?;
        let bars = request.decode(packet)?;
        ensure!(
            !bars.is_empty() && bars.len() <= crate::market_data::upstox::MAX_DAILY_ROWS,
            "empty or oversized Upstox history batch"
        );
        let mut tx = self.db.begin().await?;
        Self::lock(&mut tx, route.id).await?;
        let permission: Option<Uuid> =
            sqlx::query_scalar("SELECT history_slice.lock_upstox_daily_permissions($1,$2)")
                .bind(route.dataset_id)
                .bind(source_scope)
                .fetch_one(&mut *tx)
                .await?;
        let permission = permission.ok_or(Denied)?;
        let digest = Sha256::digest(packet);
        let qualified:bool=sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM source.artifact f
               JOIN history_slice.upstox_daily_request_review review ON review.artifact_id=f.id
               WHERE f.id=$1 AND f.dataset_id=$2 AND review.route_id=$6 AND review.instrument_key=$7
               AND review.from_date=$9 AND review.through_date=$10
               AND format_version='upstox-daily-response-v3' AND sha256=$3 AND byte_size=$4
               AND captured_at<=statement_timestamp()
               AND NOT EXISTS (SELECT FROM unnest($5::date[]) x(d) WHERE NOT EXISTS (
                   SELECT FROM reference.trading_day day WHERE day.calendar_id=$11 AND day.trading_date=x.d
                     AND upper_inf(day.recorded_during) AND (SELECT max(upper(s.session_during))
                       FROM reference.trading_session s WHERE s.day_id=day.id) <= f.captured_at)))
               AND NOT EXISTS (SELECT FROM unnest($5::date[]) day(d) WHERE NOT EXISTS (
                 SELECT FROM history_slice.eod_route r
                 JOIN instrument.listing l ON l.id=r.listing_id AND l.instrument_id=r.instrument_id
                 JOIN reference.segment s ON s.id=l.segment_id
                 JOIN reference.trading_calendar c ON c.id=s.calendar_id
                 JOIN instrument.identifier_assignment a ON a.listing_id=l.id AND a.instrument_id=l.instrument_id
                   AND a.scope_segment_id=s.id AND a.value=$7 AND upper_inf(a.recorded_during)
                   AND a.effective_during @> (day.d::timestamp AT TIME ZONE c.timezone_name)
                 JOIN instrument.identifier_namespace n ON n.id=a.namespace_id AND n.authority_id=$8
                   AND n.reviewed_purpose='market-data'
                 WHERE r.id=$6 AND r.valid_during @> day.d
                   AND c.timezone_name='Asia/Kolkata' AND NOT instrument.identity_quarantined(l.instrument_id)
               ))",
        ).bind(artifact).bind(route.dataset_id).bind(digest.as_slice()).bind(packet.len() as i64)
        .bind(bars.iter().map(|b|b.trading_date).collect::<Vec<_>>()).bind(route.id)
        .bind(request.instrument_key).bind(route.provider_id).bind(request.from).bind(request.through)
        .bind(route.calendar_id)
        .fetch_one(&mut *tx).await?;
        ensure!(
            qualified,
            "Upstox history response, reviewed request or dated market-data mapping is unverified"
        );
        if !corrections.is_empty() {
            let reviewed: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM history_slice.upstox_daily_correction_review
                    WHERE artifact_id=$1 AND predecessors=$2)",
            )
            .bind(artifact)
            .bind(serde_json::to_value(&corrections)?)
            .fetch_one(&mut *tx)
            .await?;
            ensure!(
                reviewed,
                "Upstox correction lacks a reviewed predecessor for this capture"
            );
        }
        let mut receipt = Receipt::default();
        for bar in bars {
            let locator = format!("{}:{}", request.instrument_key, bar.trading_date);
            let evidence:Uuid=sqlx::query_scalar(
                "WITH added AS (INSERT INTO source.evidence(artifact_id,locator,basis,method_ref)
                  VALUES($1,$2,'derived','upstox-daily-v3') ON CONFLICT DO NOTHING RETURNING id)
                 SELECT id FROM added UNION ALL SELECT id FROM source.evidence WHERE artifact_id=$1 AND locator=$2
                   AND basis='derived' AND method_ref='upstox-daily-v3' LIMIT 1",
            ).bind(artifact).bind(locator).fetch_one(&mut *tx).await?;
            let supersedes = corrections.remove(&bar.trading_date);
            Self::put(
                &mut tx,
                route,
                &InputBar {
                    bar,
                    evidence,
                    supersedes,
                },
                permission,
                &mut receipt,
            )
            .await?;
        }
        ensure!(
            corrections.is_empty(),
            "Upstox correction references a date absent from the capture"
        );
        tx.commit().await?;
        Ok(receipt)
    }

    async fn lock(tx: &mut Transaction<'_, Postgres>, route: Uuid) -> Result<()> {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text,7382857))")
            .bind(route)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn write_permission(
        tx: &mut Transaction<'_, Postgres>,
        source_scope: &str,
        dataset: Uuid,
    ) -> Result<Uuid> {
        let grants = grant(
            tx,
            source_scope,
            dataset,
            &[
                GrantUse::Receive,
                GrantUse::Process,
                GrantUse::PersistRaw,
                GrantUse::Retain,
            ],
        )
        .await?;
        grants
            .into_iter()
            .find_map(|(code, id)| (code == GrantUse::PersistRaw.code()).then_some(id))
            .ok_or(Denied.into())
    }

    async fn put(
        tx: &mut Transaction<'_, Postgres>,
        route: &Route,
        input: &InputBar,
        permission: Uuid,
        receipt: &mut Receipt,
    ) -> Result<()> {
        let bar = &input.bar;
        for price in [&bar.open, &bar.high, &bar.low, &bar.close] {
            coefficient(price, route.price_scale)?;
        }
        ensure!(
            bar.volume >= 0
                && bar.low > 0
                && bar.low <= bar.open
                && bar.low <= bar.close
                && bar.high >= bar.open
                && bar.high >= bar.close,
            "invalid authoritative OHLCV"
        );
        let verified: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM source.evidence e JOIN source.artifact a ON a.id=e.artifact_id
              JOIN history_slice.eod_route r ON r.dataset_id=a.dataset_id
              JOIN instrument.listing l ON l.id=r.listing_id
              JOIN reference.segment s ON s.id=l.segment_id
              JOIN reference.trading_calendar c ON c.id=s.calendar_id
              JOIN reference.trading_day day ON day.calendar_id=s.calendar_id
                 AND day.trading_date=$2 AND day.allows_sessions AND upper_inf(day.recorded_during)
              JOIN instrument.listing_terms t ON t.listing_id=l.id AND upper_inf(t.recorded_during)
                 AND t.effective_during @> (day.trading_date::timestamp AT TIME ZONE c.timezone_name)
              WHERE r.id=$1 AND e.id=$3 AND r.valid_during @> $2 AND
                 greatest(min_scale($4::numeric),min_scale($5::numeric),min_scale($6::numeric),min_scale($7::numeric))<=t.price_scale)",
        ).bind(route.id).bind(bar.trading_date).bind(input.evidence)
            .bind(&bar.open).bind(&bar.high).bind(&bar.low).bind(&bar.close).fetch_one(&mut **tx).await?;
        ensure!(
            verified,
            "daily row lacks dated listing terms, calendar or source evidence"
        );
        let replay: Option<Bar> = sqlx::query_as(
            "SELECT b.trading_date,b.open,b.high,b.low,b.close,b.volume
             FROM history_slice.eod_receipt p JOIN history_slice.eod_bar b USING(route_id,trading_date,edition)
             WHERE p.route_id=$1 AND p.trading_date=$2 AND p.evidence_id=$3",
        ).bind(route.id).bind(bar.trading_date).bind(input.evidence).fetch_optional(&mut **tx).await?;
        if let Some(prior) = replay {
            if prior != *bar {
                return Err(Conflict.into());
            }
            receipt.replayed += 1;
            return Ok(());
        }
        #[derive(FromRow)]
        struct Latest {
            edition: i64,
            #[sqlx(flatten)]
            bar: Bar,
        }
        let latest: Option<Latest> = sqlx::query_as(
            "SELECT edition,trading_date,open,high,low,close,volume FROM history_slice.eod_bar
             WHERE route_id=$1 AND trading_date=$2 ORDER BY edition DESC LIMIT 1",
        )
        .bind(route.id)
        .bind(bar.trading_date)
        .fetch_optional(&mut **tx)
        .await?;
        let edition = if let Some(prior) = latest.as_ref().filter(|prior| prior.bar == *bar) {
            receipt.replayed += 1;
            prior.edition
        } else {
            if latest.as_ref().map(|prior| prior.edition) != input.supersedes {
                return Err(Conflict.into());
            }
            receipt.inserted += 1;
            sqlx::query_scalar("INSERT INTO history_slice.eod_bar
                (route_id,trading_date,predecessor,open,high,low,close,volume,evidence_id,permission_id)
                VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING edition")
                .bind(route.id).bind(bar.trading_date).bind(input.supersedes).bind(&bar.open).bind(&bar.high)
                .bind(&bar.low).bind(&bar.close).bind(bar.volume).bind(input.evidence).bind(permission)
                .fetch_one(&mut **tx).await?
        };
        sqlx::query("INSERT INTO history_slice.eod_receipt VALUES($1,$2,$3,$4)")
            .bind(route.id)
            .bind(bar.trading_date)
            .bind(input.evidence)
            .bind(edition)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn query_days(
        &self,
        route: &Route,
        from: NaiveDate,
        through: NaiveDate,
    ) -> Result<Vec<Day>> {
        Ok(sqlx::query_as(
            "WITH bars AS MATERIALIZED (
                SELECT DISTINCT ON (trading_date) trading_date,edition,open,high,low,close,volume
                FROM history_slice.eod_bar WHERE route_id=$1 AND trading_date BETWEEN $2 AND $3
                ORDER BY trading_date,edition DESC
             ) SELECT dates.day::date AS date,dates.day AT TIME ZONE $4 start_at,
               (dates.day+interval '1 day') AT TIME ZONE $4 end_at,
               coalesce(d.allows_sessions,b.edition IS NOT NULL) open_day,d.id IS NOT NULL AS calendar_known,
               b.edition,b.open,b.high,b.low,b.close,b.volume,
               coalesce(c.checked_at > now()-interval '6 hours',false) recently_checked
             FROM generate_series($2::date::timestamp,$3::date::timestamp,interval '1 day') dates(day)
             LEFT JOIN reference.trading_day d ON d.calendar_id=$5 AND d.trading_date=dates.day::date
               AND upper_inf(d.recorded_during)
             LEFT JOIN bars b ON b.trading_date=dates.day::date
             LEFT JOIN history_slice.eod_checked c ON c.route_id=$1 AND c.trading_date=dates.day::date
             WHERE d.id IS NOT NULL OR (b.edition IS NOT NULL AND EXISTS (
                 SELECT FROM history_slice.provider_chart_observation o WHERE o.route_id=$1))
             ORDER BY dates.day",
        ).bind(route.id).bind(from).bind(through).bind(&route.timezone).bind(route.calendar_id)
            .fetch_all(&self.db).await?)
    }

    async fn fill(&self, source_scope: &str, route: &Route, date: NaiveDate) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let permission = Self::write_permission(&mut tx, source_scope, route.dataset_id).await?;
        tx.commit().await?;
        let exchange = match route.exchange.as_str() {
            "NSE" => Exchange::Nse,
            "BSE" => Exchange::Bse,
            _ => bail!("unqualified venue"),
        };
        let (bar, uri, method) = if let Some(provider) = &self.provider {
            let response = provider.fetch(&Request::Snapshot(exchange, date)).await?;
            let Payload::Snapshot(snapshot) = &response.payload else {
                bail!("expected exchange snapshot");
            };
            let bar = snapshot
                .cash_bar(&route.symbol, &route.series, &route.isin)?
                .map(Bar::try_from)
                .transpose()?;
            let uri = format!(
                "https://api.tejhq.dev/v1/snapshot/{}?date={date}",
                route.exchange.to_ascii_lowercase()
            );
            (bar, uri, "tejhq-eod-v1")
        } else {
            let (_, rows) = self
                .fixture
                .as_ref()
                .context("no authorized daily source")?;
            println!("PARITY_DEV_SYNTHETIC_SOURCE_READ {date}");
            let row = rows.iter().find(|bar| bar.trading_date == date).cloned();
            (
                row,
                format!("urn:parity:synthetic-eod:{date}"),
                "synthetic-eod-v1",
            )
        };
        self.record_capture(
            source_scope,
            route,
            permission,
            Capture {
                date,
                bar,
                uri,
                method,
            },
        )
        .await?;
        Ok(())
    }

    async fn record_capture(
        &self,
        source_scope: &str,
        route: &Route,
        permission: Uuid,
        Capture {
            date,
            bar,
            uri,
            method,
        }: Capture<'_>,
    ) -> Result<Receipt> {
        let mut receipt = Receipt::default();
        let mut tx = self.db.begin().await?;
        Self::lock(&mut tx, route.id).await?;
        let current = Self::write_permission(&mut tx, source_scope, route.dataset_id).await?;
        if permission != current {
            return Err(Denied.into());
        }
        if let Some(bar) = bar {
            let normalized = serde_json::to_vec(&bar)?;
            let hash: [u8; 32] = Sha256::digest(&normalized).into();
            let revision = format!("{}:{}", route.exchange, date);
            let artifact: Uuid = sqlx::query_scalar(
                "WITH added AS (INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
                  VALUES($1,'normalized-eod-v1',$2,$3,$4,$5,clock_timestamp()) ON CONFLICT DO NOTHING RETURNING id)
                 SELECT id FROM added UNION ALL SELECT id FROM source.artifact WHERE dataset_id=$1 AND
                   format_version='normalized-eod-v1' AND sha256=$2 AND source_revision=$3 LIMIT 1",
            ).bind(route.dataset_id).bind(hash.as_slice()).bind(revision).bind(uri)
                .bind(i64::try_from(normalized.len())?).fetch_one(&mut *tx).await?;
            let locator = format!("{}:{}:{}", route.symbol, route.series, route.isin);
            let evidence: Uuid = sqlx::query_scalar(
                "WITH added AS (INSERT INTO source.evidence(artifact_id,locator,basis,method_ref)
                   VALUES($1,$2,'derived',$3) ON CONFLICT DO NOTHING RETURNING id)
                 SELECT id FROM added UNION ALL SELECT id FROM source.evidence WHERE artifact_id=$1 AND
                   locator=$2 AND basis='derived' AND method_ref=$3 LIMIT 1",
            ).bind(artifact).bind(locator).bind(method).fetch_one(&mut *tx).await?;
            Self::put(
                &mut tx,
                route,
                &InputBar {
                    bar,
                    evidence,
                    supersedes: None,
                },
                current,
                &mut receipt,
            )
            .await?;
        } else {
            sqlx::query(
                "INSERT INTO history_slice.eod_checked(route_id,trading_date,permission_id)
              VALUES($1,$2,$3) ON CONFLICT(route_id,trading_date) DO UPDATE
              SET permission_id=excluded.permission_id,checked_at=excluded.checked_at",
            )
            .bind(route.id)
            .bind(date)
            .bind(permission)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(receipt)
    }

    /// Fetch one exchange snapshot for approved, date-effective routes and retain
    /// only uniquely matched rows. A conflicting receipt still requires an explicit correction.
    pub async fn sync_snapshot(
        &self,
        source_scope: &str,
        exchange: Exchange,
        requested: Option<NaiveDate>,
    ) -> Result<SnapshotReceipt> {
        let (venue, dataset_code) = match exchange {
            Exchange::Nse => ("NSE", "eod-nse-api"),
            Exchange::Bse => ("BSE", "eod-bse-api"),
        };
        let dataset: Uuid = sqlx::query_scalar(
            "SELECT d.id FROM source.dataset d JOIN source.provider p ON p.id=d.provider_id
             WHERE p.code='tejhq' AND d.code=$1 AND EXISTS (
                 SELECT FROM history_slice.eod_route r WHERE r.dataset_id=d.id AND r.exchange=$2
             )",
        )
        .bind(dataset_code)
        .bind(venue)
        .fetch_optional(&self.db)
        .await?
        .ok_or(Denied)?;
        let mut tx = self.db.begin().await?;
        let permission = Self::write_permission(&mut tx, source_scope, dataset).await?;
        tx.commit().await?;
        let _lane = self
            .snapshot_sync
            .try_lock()
            .context("snapshot sync is busy")?;
        let provider = self
            .provider
            .as_ref()
            .context("TejHQ provider unavailable")?;
        let date = if let Some(date) = requested {
            date
        } else {
            let response = provider.fetch(&Request::Status).await?;
            let Payload::Status(latest) = &response.payload else {
                bail!("expected publication date")
            };
            sqlx::query_scalar(
                "SELECT max(day.trading_date) FROM history_slice.eod_route r
                 JOIN instrument.listing l ON l.id=r.listing_id
                 JOIN reference.segment s ON s.id=l.segment_id
                 JOIN reference.trading_day day ON day.calendar_id=s.calendar_id
                 WHERE r.dataset_id=$1 AND r.exchange=$2 AND r.valid_during @> day.trading_date
                   AND day.allows_sessions AND upper_inf(day.recorded_during) AND day.trading_date <= $3",
            )
            .bind(dataset).bind(venue).bind(latest)
            .fetch_one(&self.db).await?
        };
        let routes: Vec<Route> = sqlx::query_as(&format!(
            "{ROUTES} WHERE r.dataset_id=$1 AND r.exchange=$2 AND r.valid_during @> $3
             AND EXISTS (SELECT FROM reference.trading_day day WHERE day.calendar_id=lseg.calendar_id
                AND day.trading_date=$3 AND day.allows_sessions AND upper_inf(day.recorded_during))
             ORDER BY r.id LIMIT $4"
        ))
        .bind(dataset).bind(venue).bind(date).bind((MAX_SNAPSHOT_ROUTES + 1) as i64)
        .fetch_all(&self.db).await?;
        ensure!(
            !routes.is_empty() && routes.len() <= MAX_SNAPSHOT_ROUTES,
            "no bounded open-session route set for snapshot"
        );
        let mut tx = self.db.begin().await?;
        if Self::write_permission(&mut tx, source_scope, dataset).await? != permission {
            return Err(Denied.into());
        }
        tx.commit().await?;
        let response = provider.fetch(&Request::Snapshot(exchange, date)).await?;
        let Payload::Snapshot(snapshot) = &response.payload else {
            bail!("expected exchange snapshot")
        };
        let mut result = SnapshotReceipt {
            date: Some(date),
            source_rows: snapshot.row_count(),
            eligible_routes: routes.len(),
            ..Default::default()
        };
        let uri = format!(
            "https://api.tejhq.dev/v1/snapshot/{}?date={date}",
            venue.to_ascii_lowercase()
        );
        for route in routes {
            let matched = snapshot.cash_bar(&route.symbol, &route.series, &route.isin);
            let bar = match matched {
                Ok(Some(row)) => match Bar::try_from(row) {
                    Ok(row)
                        if [&row.open, &row.high, &row.low, &row.close]
                            .iter()
                            .all(|p| coefficient(p, route.price_scale).is_ok()) =>
                    {
                        row
                    }
                    _ => {
                        result.ambiguous_or_invalid += 1;
                        continue;
                    }
                },
                Ok(None) => {
                    result.absent += 1;
                    continue;
                }
                Err(_) => {
                    result.ambiguous_or_invalid += 1;
                    continue;
                }
            };
            match self
                .record_capture(
                    source_scope,
                    &route,
                    permission,
                    Capture {
                        date,
                        bar: Some(bar),
                        uri: uri.clone(),
                        method: "tejhq-eod-v1",
                    },
                )
                .await
            {
                Ok(receipt) => {
                    result.inserted += receipt.inserted;
                    result.replayed += receipt.replayed;
                }
                Err(error) if error.is::<Conflict>() => result.conflicting_editions += 1,
                Err(error) => return Err(error),
            }
        }
        Ok(result)
    }

    pub async fn page(
        &self,
        source_scope: &str,
        listing: Uuid,
        instrument: Uuid,
        frame: u8,
        cursor: Option<(NaiveDate, Option<Uuid>)>,
        advertised: Option<&[u8]>,
    ) -> Result<Option<Page>> {
        let (window, uses) = match frame {
            DAY => (45, DAILY_READ),
            WEEK => (168, DERIVED_READ),
            MONTH => (372, DERIVED_READ),
            YEAR => (1_097, DERIVED_READ),
            _ => bail!("unsupported EOD timeframe"),
        };
        if !self
            .can_display_listing(source_scope, listing, instrument)
            .await?
        {
            return Ok(None);
        }
        let before = cursor.map(|(date, _)| date);
        let archive = cursor.and_then(|(_, route)| route);
        let route: Option<Route> = sqlx::query_as(&format!(
            "{ROUTES}
            WHERE r.listing_id=$1 AND r.instrument_id=$2
            AND (($5::uuid IS NULL AND lower(r.valid_during)<=coalesce($3,current_date)) OR r.id=$5)
            AND history_slice.provider_chart_compatible(r.id,'1d',r.id,'1d',$4)
            AND EXISTS (SELECT FROM source.dataset_permission p WHERE p.dataset_id=r.dataset_id
              AND p.scope_code=$4 AND p.use_code='display' AND p.decision='allow'
              AND p.effective_during @> statement_timestamp() AND upper_inf(p.recorded_during))
            ORDER BY lower(r.valid_during) DESC,r.id LIMIT 1"
        ))
        .bind(listing)
        .bind(instrument)
        .bind(before)
        .bind(source_scope)
        .bind(archive)
        .fetch_optional(&self.db)
        .await?;
        let Some(mut route) = route else {
            return Ok(None);
        };
        self.authorize(source_scope, route.dataset_id, uses).await?;
        let upstox = route.provider_code == "upstox";
        let window = if upstox && frame == DAY { 150 } else { window };
        let mut head = route.clone();
        if upstox && before.is_some() && archive.is_none() {
            let current = sqlx::query_as(&format!("{ROUTES}
                WHERE r.listing_id=$1 AND r.dataset_id=$2
                  AND lower(r.valid_during)<=(statement_timestamp() AT TIME ZONE cal.timezone_name)::date
                  AND history_slice.provider_chart_compatible(r.id,'1d',r.id,'1d',$3)
                ORDER BY lower(r.valid_during) DESC,r.id LIMIT 1"))
                .bind(listing).bind(route.dataset_id).bind(source_scope).fetch_optional(&self.db).await?;
            if let Some(current) = current {
                head = current;
            }
        }
        let session = chart_session(&mut *self.db.acquire().await?, &head).await?;
        let mut last_complete = None;
        let mut known_frames = None;
        if upstox {
            let scale: i16 = sqlx::query_scalar(&format!(
                "SELECT max(r.price_scale) FROM ({ROUTES} WHERE r.listing_id=$1 AND r.dataset_id=$2
                  AND history_slice.provider_chart_compatible($3,'1d',r.id,'1d',$4)) r"
            ))
            .bind(listing)
            .bind(route.dataset_id)
            .bind(head.id)
            .bind(source_scope)
            .fetch_one(&self.db)
            .await?;
            head.price_scale = scale;
            let mut tx = self.db.begin().await?;
            let selection = if frame != DAY && before.is_none() {
                let periods =
                    Self::complete_upstox_periods(&mut tx, source_scope, &head, None).await?;
                let raw_exists =
                    Self::available_upstox_route(&mut tx, source_scope, &head, DAY, None)
                        .await?
                        .is_some();
                let mut frames = Vec::with_capacity(4);
                if raw_exists {
                    frames.push(DAY);
                }
                frames.extend(periods.iter().map(|(unit, _, _)| *unit as u8));
                known_frames = Some(frames);
                periods
                    .into_iter()
                    .find(|(unit, _, _)| *unit == i16::from(frame))
                    .map(|(_, id, end)| (id, end))
            } else {
                Self::available_upstox_route(&mut tx, source_scope, &head, frame, before).await?
            };
            tx.commit().await?;
            if let Some((selected, end_date)) = selection {
                if selected != head.id || frame != DAY || before.is_some() {
                    last_complete = Some(end_date);
                }
                if selected != route.id {
                    route = self.route(selected).await?;
                }
            } else if before.is_some() {
                return Ok(None);
            }
            route.price_scale = scale;
        }
        let latest: Option<NaiveDate> = sqlx::query_scalar(
            "SELECT max(trading_date) FROM reference.trading_day
           WHERE calendar_id=$1 AND upper_inf(recorded_during) AND (trading_date <
             (statement_timestamp() AT TIME ZONE $2)::date OR (
               trading_date = (statement_timestamp() AT TIME ZONE $2)::date AND $4
               AND (SELECT max(upper(session_during)) FROM reference.trading_session WHERE day_id=trading_day.id
               ) <= statement_timestamp()
               AND (EXISTS(SELECT FROM history_slice.eod_bar WHERE route_id=$3 AND trading_date=trading_day.trading_date)
                 OR EXISTS(SELECT FROM history_slice.minute_route WHERE route_id=$3))))",
        )
        .bind(route.calendar_id)
        .bind(&route.timezone)
        .bind(route.id)
        .bind(route.provider_code == "upstox")
        .fetch_one(&self.db)
        .await?;
        let Some(latest) = latest.or_else(|| {
            (route.provider_code == "upstox" && before.is_none() && session.state == "open")
                .then_some(session.expected_date)
                .flatten()
        }) else {
            return Ok(None);
        };
        let through = before
            .unwrap_or(latest)
            .min(latest)
            .min(last_complete.unwrap_or(latest))
            .min(
                route
                    .until_date
                    .and_then(|date| date.pred_opt())
                    .unwrap_or(latest),
            );
        let cross_route_period = upstox && frame != DAY;
        let first: NaiveDate = if cross_route_period {
            sqlx::query_scalar(
                "SELECT min(lower(r.valid_during)) FROM history_slice.eod_route r
                 WHERE r.listing_id=$1 AND r.dataset_id=$2
                   AND history_slice.provider_chart_compatible($3,'1d',r.id,'1d',$4)
                   AND history_slice.provider_chart_compatible($5,'1d',r.id,'1d',$4)",
            )
            .bind(listing)
            .bind(route.dataset_id)
            .bind(head.id)
            .bind(source_scope)
            .bind(route.id)
            .fetch_one(&self.db)
            .await?
        } else {
            route.from_date
        };
        let nominal = (through - Days::new(window - 1)).max(first);
        let from = period_start(nominal, frame).max(first);
        if from > through {
            return Ok(None);
        }
        let mut dates = if cross_route_period {
            self.compatible_daily_dates(&head, &route, source_scope, frame, from, through)
                .await?
        } else {
            self.query_days(&route, from, through).await?
        };
        let needed: Vec<_> = dates
            .iter()
            .rev()
            .filter(|day| day.open_day && day.edition.is_none() && !day.recently_checked)
            .take(MAX_ON_DEMAND)
            .map(|day| day.date)
            .collect();
        if !cross_route_period && self.source_available(&route) && !needed.is_empty() {
            let slot = usize::from(route.id.as_bytes()[0]) % self.stripes.len();
            let _lane =
                tokio::time::timeout(Duration::from_secs(30), self.stripes[slot].lock()).await?;
            self.authorize(source_scope, route.dataset_id, uses).await?;
            dates = self.query_days(&route, from, through).await?;
            for day in dates.iter().rev().filter(|day| {
                needed.contains(&day.date)
                    && day.open_day
                    && day.edition.is_none()
                    && !day.recently_checked
            }) {
                // A provider or quota error never turns an unknown day into a negative receipt.
                self.fill(source_scope, &route, day.date).await?;
            }
            dates = self.query_days(&route, from, through).await?;
        }
        let last_available: Option<NaiveDate> = sqlx::query_scalar(
            "SELECT max(trading_date) FROM history_slice.eod_bar WHERE route_id=$1",
        )
        .bind(route.id)
        .fetch_one(&self.db)
        .await?;
        self.authorize(source_scope, route.dataset_id, uses).await?;
        if !self
            .can_display_listing(source_scope, listing, instrument)
            .await?
        {
            return Ok(None);
        }
        let pending_days = dates
            .iter()
            .filter(|d| d.open_day && d.edition.is_none())
            .count() as u16;
        let rows = fold(&dates, frame, route.price_scale)?;
        let mut frames = if upstox {
            let mut tx = self.db.begin().await?;
            let frames = Self::stored_daily_frames(
                &mut tx,
                source_scope,
                &route,
                known_frames.as_deref().or(advertised),
            )
            .await?;
            tx.commit().await?;
            frames
        } else {
            let mut frames = Vec::with_capacity(3);
            for (candidates, required) in
                [(&[DAY][..], DAILY_READ), (&[WEEK, MONTH][..], DERIVED_READ)]
            {
                let permitted = if required == uses {
                    true
                } else {
                    match self
                        .authorize(source_scope, route.dataset_id, required)
                        .await
                    {
                        Ok(()) => true,
                        Err(error) if error.is::<Denied>() => false,
                        Err(error) => return Err(error),
                    }
                };
                if permitted {
                    frames.extend_from_slice(candidates);
                }
            }
            if frame == YEAR
                || (frames.contains(&MONTH) && self.has_complete_year(&route, through).await?)
            {
                frames.push(YEAR);
            }
            frames
        };
        let mut closures: Vec<(DateTime<Utc>, DateTime<Utc>)> = Vec::new();
        if frame == DAY {
            for day in dates
                .iter()
                .filter(|day| day.calendar_known && !day.open_day)
            {
                if let Some(last) = closures.last_mut().filter(|last| last.1 == day.start_at) {
                    last.1 = day.end_at;
                } else {
                    closures.push((day.start_at, day.end_at));
                }
            }
        }
        let previous = if upstox {
            let mut tx = self.db.begin().await?;
            let bound = from.pred_opt().context("invalid chart page boundary")?;
            let older =
                Self::available_upstox_route(&mut tx, source_scope, &head, frame, Some(bound))
                    .await?;
            tx.commit().await?;
            older.map(|_| bound)
        } else if from > route.from_date {
            from.pred_opt()
        } else {
            None
        };
        let forming = match session.expected_date {
            Some(date) if upstox && before.is_none() && session.state == "open" => {
                self.forming_period(source_scope, &head, frame, date)
                    .await?
            }
            _ => None,
        };
        let provisional_daily = if frame == DAY && upstox && before.is_none() {
            self.provisional_daily(source_scope, &head, session.expected_date, 45)
                .await?
        } else {
            Vec::new()
        };
        if frame == DAY
            && (forming.is_some() || !provisional_daily.is_empty())
            && !frames.contains(&DAY)
        {
            frames.push(DAY);
        }
        Ok(Some(Page {
            route,
            minute_route: head.id,
            archive: upstox.then_some(head.id),
            frames,
            closures,
            rows,
            previous,
            pending_days,
            last_available,
            session,
            forming,
            provisional_daily,
        }))
    }

    async fn provisional_daily(
        &self,
        scope: &str,
        route: &Route,
        expected: Option<NaiveDate>,
        window: u64,
    ) -> Result<Vec<Candle>> {
        let Some(through) = expected else {
            return Ok(Vec::new());
        };
        let from = (through - Days::new(window - 1)).max(route.from_date);
        let mut provisional = Vec::new();
        for day in self.query_days(route, from, through).await? {
            if day.open_day
                && day.edition.is_none()
                && let Some(progress) = self.minute_progress(scope, route, day.date).await?
                && progress.session_complete
            {
                provisional.push(Candle {
                    start: day.start_at,
                    end: day.end_at,
                    ..progress.candle
                });
            }
        }
        Ok(provisional)
    }

    async fn forming_period(
        &self,
        scope: &str,
        route: &Route,
        frame: u8,
        date: NaiveDate,
    ) -> Result<Option<PeriodProgress>> {
        let start = period_start(date, frame);
        if start < route.from_date {
            return Ok(None);
        }
        let days = self.query_days(route, start, date).await?;
        if days.len() as i64 != (date - start).num_days() + 1
            || days.last().is_none_or(|day| day.edition.is_some())
        {
            return Ok(None);
        }
        let final_days = &days[..days.len() - 1];
        if final_days
            .iter()
            .any(|day| day.open_day && day.edition.is_none())
        {
            return Ok(None);
        }
        let Some(mut progress) = self.minute_progress(scope, route, date).await? else {
            return Ok(None);
        };
        if let Some(day) = final_days.iter().find(|day| day.open_day) {
            progress.candle.open = coefficient(
                day.open.as_ref().context("missing persisted open")?,
                route.price_scale,
            )?;
            progress.opening_known = true;
        }
        for day in final_days.iter().filter(|day| day.open_day) {
            progress.candle.high = progress.candle.high.max(coefficient(
                day.high.as_ref().context("missing persisted high")?,
                route.price_scale,
            )?);
            progress.candle.low = progress.candle.low.min(coefficient(
                day.low.as_ref().context("missing persisted low")?,
                route.price_scale,
            )?);
            progress.candle.volume += i128::from(day.volume.context("missing persisted volume")?);
        }
        progress.candle.start = days[0].start_at;
        progress.candle.trading_date = start;
        progress.candle.end = sqlx::query_scalar("SELECT $1::date::timestamp AT TIME ZONE $2")
            .bind(next_period(start, frame))
            .bind(&route.timezone)
            .fetch_one(&self.db)
            .await?;
        Ok(Some(progress))
    }

    async fn stored_daily_frames(
        tx: &mut Transaction<'_, Postgres>,
        scope: &str,
        route: &Route,
        advertised: Option<&[u8]>,
    ) -> Result<Vec<u8>> {
        let permitted = |result: Result<Vec<(String, Uuid)>>| match result {
            Ok(_) => Ok(true),
            Err(error) if error.is::<Denied>() => Ok(false),
            Err(error) => Err(error),
        };
        let raw = permitted(grant(tx, scope, route.dataset_id, DAILY_READ).await)?;
        let derived = permitted(grant(tx, scope, route.dataset_id, DERIVED_READ).await)?;
        if let Some(available) = advertised {
            return Ok(available
                .iter()
                .copied()
                .filter(|frame| match *frame {
                    DAY => raw,
                    WEEK | MONTH | YEAR => derived,
                    _ => false,
                })
                .collect());
        }
        if !raw && !derived {
            return Ok(Vec::new());
        }
        let mut frames = Vec::with_capacity(4);
        if raw
            && Self::available_upstox_route(tx, scope, route, DAY, None)
                .await?
                .is_some()
        {
            frames.push(DAY);
        }
        if derived {
            frames.extend(
                Self::complete_upstox_periods(tx, scope, route, None)
                    .await?
                    .into_iter()
                    .map(|(frame, _, _)| frame as u8),
            );
        }
        Ok(frames)
    }

    async fn available_upstox_route(
        tx: &mut Transaction<'_, Postgres>,
        scope: &str,
        route: &Route,
        frame: u8,
        through: Option<NaiveDate>,
    ) -> Result<Option<(Uuid, NaiveDate)>> {
        if frame != DAY {
            return Ok(Self::complete_upstox_periods(tx, scope, route, through)
                .await?
                .into_iter()
                .find(|(unit, _, _)| *unit == i16::from(frame))
                .map(|(_, id, end)| (id, end)));
        }
        Ok(sqlx::query_as(
            "SELECT r.id,latest.trading_date FROM history_slice.eod_route r
              JOIN LATERAL (
                SELECT b.trading_date FROM history_slice.eod_bar b
                LEFT JOIN reference.trading_day d ON d.calendar_id=$3 AND d.trading_date=b.trading_date
                  AND upper_inf(d.recorded_during)
                WHERE b.route_id=r.id AND b.trading_date>=lower(r.valid_during)
                  AND b.trading_date<coalesce(upper(r.valid_during),'infinity'::date)
                  AND b.trading_date<=least(coalesce($4,'infinity'::date), (statement_timestamp() AT TIME ZONE $5)::date)
                  AND (d.allows_sessions OR (d.id IS NULL AND EXISTS (
                      SELECT FROM history_slice.provider_chart_observation o WHERE o.route_id=r.id)))
                  AND (b.trading_date < (statement_timestamp() AT TIME ZONE $5)::date
                    OR (SELECT max(upper(session_during)) FROM reference.trading_session
                        WHERE day_id=d.id)<=statement_timestamp())
                ORDER BY b.trading_date DESC LIMIT 1
              ) latest ON true
              WHERE r.listing_id=$1 AND r.dataset_id=$2
                AND lower(r.valid_during)<=coalesce($4,'infinity'::date)
                AND history_slice.provider_chart_compatible($6,'1d',r.id,'1d',$7)
              ORDER BY latest.trading_date DESC,r.id LIMIT 1",
        ).bind(route.listing_id).bind(route.dataset_id).bind(route.calendar_id)
            .bind(through).bind(&route.timezone).bind(route.id).bind(scope).fetch_optional(&mut **tx).await?)
    }

    async fn compatible_daily_dates(
        &self,
        anchor: &Route,
        selected: &Route,
        scope: &str,
        frame: u8,
        from: NaiveDate,
        through: NaiveDate,
    ) -> Result<Vec<Day>> {
        let unit = match frame {
            WEEK => "week",
            MONTH => "month",
            YEAR => "year",
            _ => bail!("invalid daily aggregation frame"),
        };
        Ok(sqlx::query_as(
            "WITH eligible AS MATERIALIZED (
             SELECT r.id,r.valid_during FROM history_slice.eod_route r
             WHERE r.listing_id=$1 AND r.dataset_id=$2
               AND r.valid_during && daterange($5,$6,'[]')
               AND history_slice.provider_chart_compatible($7,'1d',r.id,'1d',$8)
               AND history_slice.provider_chart_compatible($9,'1d',r.id,'1d',$8)
             ), bars AS MATERIALIZED (
             SELECT DISTINCT ON (b.route_id,b.trading_date) b.route_id,b.trading_date,
                    b.edition,b.open,b.high,b.low,b.close,b.volume
             FROM history_slice.eod_bar b JOIN eligible r ON r.id=b.route_id
             WHERE b.trading_date BETWEEN $5 AND $6
             ORDER BY b.route_id,b.trading_date,b.edition DESC
             ), days AS (
             SELECT r.id,d.trading_date AS date,d.trading_date::timestamp AT TIME ZONE $4 AS start_at,
               (d.trading_date+1)::timestamp AT TIME ZONE $4 AS end_at,d.allows_sessions AS open_day,true AS calendar_known,
               b.edition,b.open,b.high,b.low,b.close,b.volume,false AS recently_checked,
               date_trunc($10,d.trading_date::timestamp) AS period
             FROM eligible r JOIN reference.trading_day d ON r.valid_during @> d.trading_date
             LEFT JOIN bars b ON b.route_id=r.id AND b.trading_date=d.trading_date
             WHERE d.calendar_id=$3 AND upper_inf(d.recorded_during)
               AND d.trading_date BETWEEN $5 AND $6
             ), cohorts AS (SELECT DISTINCT period,id FROM days), incompatible AS (
                SELECT DISTINCT a.period FROM cohorts a JOIN cohorts b ON b.period=a.period AND a.id<b.id
                WHERE NOT history_slice.provider_chart_compatible(a.id,'1d',b.id,'1d',$8)
             ) SELECT d.* FROM days d WHERE NOT EXISTS (SELECT FROM incompatible i WHERE i.period=d.period)
               ORDER BY d.date",
        ).bind(anchor.listing_id).bind(anchor.dataset_id).bind(anchor.calendar_id).bind(&anchor.timezone)
         .bind(from).bind(through).bind(anchor.id).bind(scope).bind(selected.id).bind(unit)
         .fetch_all(&self.db).await?)
    }

    /// Require full reviewed dates and pairwise basis compatibility across a period.
    async fn complete_upstox_periods(
        tx: &mut Transaction<'_, Postgres>,
        scope: &str,
        route: &Route,
        through: Option<NaiveDate>,
    ) -> Result<Vec<(i16, Uuid, NaiveDate)>> {
        Ok(sqlx::query_as("WITH eligible AS MATERIALIZED (
            SELECT r.id,r.valid_during FROM history_slice.eod_route r
            WHERE r.listing_id=$1 AND r.dataset_id=$2
              AND lower(r.valid_during)<=coalesce($4,'infinity'::date)
              AND history_slice.provider_chart_compatible($6,'1d',r.id,'1d',$7)
          ), dates AS MATERIALIZED (
            SELECT d.trading_date,d.allows_sessions FROM reference.trading_day d
            WHERE d.calendar_id=$3 AND upper_inf(d.recorded_during)
              AND d.trading_date <= least(coalesce($4,'infinity'::date),(statement_timestamp() AT TIME ZONE $5)::date)
          ), bars AS MATERIALIZED (
            SELECT DISTINCT b.route_id,b.trading_date FROM history_slice.eod_bar b JOIN eligible r ON r.id=b.route_id
            WHERE b.trading_date BETWEEN (SELECT min(trading_date) FROM dates) AND (SELECT max(trading_date) FROM dates)
          ), coverage AS (
            SELECT r.id,d.trading_date,d.allows_sessions,b.trading_date IS NOT NULL AS has_bar
            FROM eligible r JOIN dates d ON r.valid_during @> d.trading_date
            LEFT JOIN bars b ON b.route_id=r.id AND b.trading_date=d.trading_date
          ), periods AS (
            SELECT (array_agg(c.id ORDER BY c.trading_date DESC))[1] AS id,
              array_agg(DISTINCT c.id) AS route_ids,t.frame,date_trunc(t.unit,c.trading_date::timestamp) AS start_at,
              (date_trunc(t.unit,c.trading_date::timestamp)+t.duration)::date-1 AS end_date
            FROM coverage c CROSS JOIN (VALUES (14::smallint,'week',interval '1 week'),
                (15::smallint,'month',interval '1 month'),(16::smallint,'year',interval '1 year')) t(frame,unit,duration)
            GROUP BY t.frame,t.unit,t.duration,date_trunc(t.unit,c.trading_date::timestamp)
            HAVING count(*)=extract(day FROM date_trunc(t.unit,c.trading_date::timestamp)+t.duration
                 - date_trunc(t.unit,c.trading_date::timestamp))
                AND bool_and(NOT c.allows_sessions OR c.has_bar) AND bool_or(c.allows_sessions)
          ) SELECT DISTINCT ON(frame) frame,id,end_date FROM periods p
            WHERE NOT EXISTS (
               SELECT FROM unnest(p.route_ids) a(id) CROSS JOIN unnest(p.route_ids) b(id)
               WHERE a.id<b.id AND NOT history_slice.provider_chart_compatible(a.id,'1d',b.id,'1d',$7)
            ) ORDER BY frame,start_at DESC,id")
            .bind(route.listing_id).bind(route.dataset_id).bind(route.calendar_id).bind(through)
            .bind(&route.timezone).bind(route.id).bind(scope).fetch_all(&mut **tx).await?)
    }

    async fn has_complete_year(&self, route: &Route, through: NaiveDate) -> Result<bool> {
        let current = period_start(through, YEAR);
        let next = next_period(current, YEAR);
        let end = if next.pred_opt() == Some(through) {
            next
        } else {
            current
        };
        let last = end.pred_opt().context("year exceeds calendar")?;
        let first = period_start(last, YEAR);
        if route.from_date > first {
            return Ok(false);
        }
        let dates = self.query_days(route, first, last).await?;
        Ok(!fold(&dates, YEAR, route.price_scale)?.is_empty())
    }
}

fn validate_upstox_route(
    route: &Route,
    request: &crate::market_data::upstox::DailyRequest<'_>,
) -> Result<()> {
    request.url()?;
    let (segment, isin) = request
        .instrument_key
        .split_once('|')
        .context("invalid Upstox route key")?;
    ensure!(
        route.provider_code == "upstox"
            && route.dataset_code == "historical-daily-v3"
            && matches!(
                (route.exchange.as_str(), segment),
                ("NSE", "NSE_EQ") | ("BSE", "BSE_EQ")
            )
            && route.isin == isin
            && route.timezone == "Asia/Kolkata"
            && request.from >= route.from_date
            && route.until_date.is_none_or(|end| request.through < end),
        "Upstox request disagrees with the authorized canonical history route"
    );
    Ok(())
}

fn period_start(date: NaiveDate, frame: u8) -> NaiveDate {
    match frame {
        WEEK => date - Days::new(date.weekday().num_days_from_monday().into()),
        MONTH => date.with_day(1).expect("calendar month"),
        YEAR => date.with_ordinal(1).expect("calendar year"),
        _ => date,
    }
}

fn next_period(date: NaiveDate, frame: u8) -> NaiveDate {
    match frame {
        WEEK => date + Days::new(7),
        MONTH => date
            .checked_add_months(chrono::Months::new(1))
            .expect("calendar month"),
        YEAR => date
            .checked_add_months(chrono::Months::new(12))
            .expect("calendar year"),
        _ => date.succ_opt().expect("calendar day"),
    }
}

fn fold(days: &[Day], frame: u8, scale: i16) -> Result<Vec<Candle>> {
    let mut result = Vec::new();
    for period in days
        .chunk_by(|left, right| period_start(left.date, frame) == period_start(right.date, frame))
    {
        let start = period_start(period[0].date, frame);
        let end = next_period(start, frame);
        let last = period.last().expect("nonempty period");
        if period[0].date != start
            || period.len() as i64 != (end - start).num_days()
            || last.date.succ_opt() != Some(end)
            || period.iter().any(|d| d.open_day && d.edition.is_none())
            || (frame != DAY && period.iter().any(|d| !d.calendar_known))
        {
            continue;
        }
        let mut rows = period.iter().filter(|d| d.open_day);
        let Some(first) = rows.next() else {
            continue;
        };
        let exact = |value: &Option<BigDecimal>| {
            coefficient(value.as_ref().context("missing confirmed price")?, scale)
        };
        let mut candle = Candle {
            start: period[0].start_at,
            end: last.end_at,
            trading_date: start,
            edition: first.edition.context("unconfirmed edition")?,
            calendar_complete: period.iter().all(|day| day.calendar_known),
            open: exact(&first.open)?,
            high: exact(&first.high)?,
            low: exact(&first.low)?,
            close: exact(&first.close)?,
            volume: first.volume.context("missing confirmed volume")?.into(),
        };
        for day in rows {
            candle.high = candle.high.max(exact(&day.high)?);
            candle.low = candle.low.min(exact(&day.low)?);
            candle.close = exact(&day.close)?;
            candle.volume += i128::from(day.volume.context("missing confirmed volume")?);
            candle.edition = candle
                .edition
                .max(day.edition.context("unconfirmed edition")?);
        }
        result.push(candle);
    }
    Ok(result)
}

#[cfg(test)]
mod period_tests {
    use super::*;

    #[test]
    fn long_periods_require_every_reviewed_date_and_every_open_day() {
        let first = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
        let stop = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
        let fixed_zone = chrono::FixedOffset::east_opt(19_800).unwrap();
        let midnight = |date: NaiveDate| {
            date.and_hms_opt(0, 0, 0)
                .unwrap()
                .and_local_timezone(fixed_zone)
                .single()
                .unwrap()
                .to_utc()
        };
        let fixture = |date: NaiveDate, index: i64| {
            let open = date.weekday().num_days_from_monday() < 5 && date.day() != 1;
            Day {
                date,
                start_at: midnight(date),
                end_at: midnight(date.succ_opt().unwrap()),
                open_day: open,
                calendar_known: true,
                edition: open.then_some(index + 1),
                open: open.then(|| (100 + index).into()),
                high: open.then(|| (103 + index).into()),
                low: open.then(|| (98 + index).into()),
                close: open.then(|| (101 + index).into()),
                volume: open.then_some(2),
                recently_checked: true,
            }
        };
        let mut days = first
            .iter_days()
            .take_while(|date| *date < stop)
            .enumerate()
            .map(|(i, date)| fixture(date, i as i64))
            .collect::<Vec<_>>();
        let week = &fold(&days, WEEK, 0).unwrap()[0];
        let month = &fold(&days, MONTH, 0).unwrap()[0];
        let years = fold(&days, YEAR, 0).unwrap();
        assert_eq!(
            (
                week.start,
                week.end,
                week.open,
                week.high,
                week.low,
                week.close,
                week.volume
            ),
            (
                midnight(first),
                midnight(first + Days::new(7)),
                101,
                107,
                99,
                105,
                8
            )
        );
        assert_eq!(
            (month.start, month.end),
            (
                midnight(first),
                midnight(NaiveDate::from_ymd_opt(2024, 2, 1).unwrap())
            )
        );
        assert_eq!(years.len(), 2);
        assert_eq!(years[0].end, midnight(first + Days::new(366)));
        assert_eq!(years[1].end, midnight(stop));
        days[1].calendar_known = false;
        assert!(!fold(&days, DAY, 0).unwrap()[0].calendar_complete);
        assert_ne!(fold(&days, WEEK, 0).unwrap()[0].start, midnight(first));
        days[1].calendar_known = true;
        days[1].edition = None;
        assert_ne!(fold(&days, WEEK, 0).unwrap()[0].start, midnight(first));
        assert_ne!(fold(&days, MONTH, 0).unwrap()[0].start, midnight(first));
        assert_eq!(fold(&days, YEAR, 0).unwrap().len(), 1);
        days.pop();
        assert!(fold(&days, YEAR, 0).unwrap().is_empty());
    }
}

pub fn read_import(path: &Path) -> Result<Vec<InputBar>> {
    read_manifest(path)
}

pub fn read_manifest<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(1_048_577)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= 1_048_576,
        "EOD import manifest exceeds byte bound"
    );
    Ok(serde_json::from_slice(&bytes)?)
}

mod decimal_text {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        value: &BigDecimal,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BigDecimal, D::Error> {
        let value = String::deserialize(deserializer)?;
        if value.len() > 48
            || !value
                .bytes()
                .all(|part| part.is_ascii_digit() || b"-.".contains(&part))
        {
            return Err(serde::de::Error::custom("invalid exact decimal"));
        }
        value.parse().map_err(serde::de::Error::custom)
    }
}

pub async fn verify_admin(conn: &mut sqlx::PgConnection) -> Result<()> {
    let isolated: bool = sqlx::query_scalar(
        "SELECT current_database() = 'parity_development' AND session_user='parity_dev_admin'
            AND coalesce(host(inet_server_addr())='127.0.0.1' AND host(inet_client_addr())='127.0.0.1',false)
            AND current_setting('server_version_num')='180007' AND current_setting('fsync')='on'",
    )
    .fetch_one(conn).await?;
    ensure!(
        isolated,
        "expected the dedicated, durable Parity development database"
    );
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Research {
    AdjustedClose {
        trading_date: NaiveDate,
        #[serde(with = "decimal_text")]
        close: BigDecimal,
        #[serde(with = "decimal_text")]
        factor: BigDecimal,
    },
    Delivery {
        trading_date: NaiveDate,
        traded: i64,
        delivered: i64,
        #[serde(with = "decimal_text")]
        percent: BigDecimal,
    },
    CorporateAction {
        trading_date: NaiveDate,
        isin: String,
        exchange: String,
        symbol: String,
        subject: String,
    },
    SymbolHistory {
        trading_date: NaiveDate,
        isin: String,
        exchange: String,
        symbol: String,
        through: NaiveDate,
    },
}

impl Research {
    fn validate(&self, route: &Route) -> Result<(&'static str, NaiveDate)> {
        let result = match self {
            Self::AdjustedClose {
                trading_date,
                close,
                factor,
            } => {
                ensure!(
                    *close > 0
                        && *factor > 0
                        && close.fractional_digit_count() <= 18
                        && factor.fractional_digit_count() <= 18,
                    "invalid adjusted close or factor"
                );
                ("adjusted-close", *trading_date)
            }
            Self::Delivery {
                trading_date,
                traded,
                delivered,
                percent,
            } => {
                ensure!(
                    *traded >= 0
                        && *delivered >= 0
                        && delivered <= traded
                        && *percent >= 0
                        && *percent <= 100,
                    "invalid delivery figures"
                );
                ensure!(
                    route.series == "EQ"
                        || route.exchange == "BSE" && route.dataset_code == "eod-fixture",
                    "delivery scope requires a verified eligible series"
                );
                ("delivery", *trading_date)
            }
            Self::CorporateAction {
                trading_date,
                isin,
                exchange,
                symbol,
                subject,
            } => {
                ensure!(
                    isin == &route.isin
                        && exchange == &route.exchange
                        && symbol == &route.symbol
                        && !subject.trim().is_empty()
                        && subject.len() <= 1000
                        && !subject.chars().any(char::is_control),
                    "unverified corporate action identity"
                );
                ("corporate-action", *trading_date)
            }
            Self::SymbolHistory {
                trading_date,
                isin,
                exchange,
                symbol,
                through,
            } => {
                ensure!(
                    isin == &route.isin
                        && exchange == &route.exchange
                        && symbol == &route.symbol
                        && through >= trading_date
                        && route.until_date.is_none_or(|end| *through < end),
                    "unverified symbol validity"
                );
                ("symbol-history", *trading_date)
            }
        };
        ensure!(
            result.1 >= route.from_date && route.until_date.is_none_or(|end| result.1 < end),
            "research outside dated route"
        );
        Ok(result)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResearchInput {
    pub record: Research,
    pub ordinal: i32,
    pub evidence: Uuid,
    pub supersedes: Option<i64>,
}

impl Store {
    pub async fn persist_research(
        &self,
        source_scope: &str,
        route: &Route,
        rows: &[ResearchInput],
    ) -> Result<Receipt> {
        ensure!(
            !rows.is_empty() && rows.len() <= MAX_BATCH,
            "invalid research batch"
        );
        let mut tx = self.db.begin().await?;
        Self::lock(&mut tx, route.id).await?;
        let permission = Self::write_permission(&mut tx, source_scope, route.dataset_id).await?;
        let mut report = Receipt::default();
        for row in rows {
            let (kind, date) = row.record.validate(route)?;
            ensure!(row.ordinal >= 0, "negative research ordinal");
            let verified:bool=sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM source.evidence e JOIN source.artifact a ON a.id=e.artifact_id
                 WHERE e.id=$1 AND a.dataset_id=$2)"
            ).bind(row.evidence).bind(route.dataset_id).fetch_one(&mut *tx).await?;
            ensure!(verified, "research evidence is outside the dataset");
            let payload = serde_json::to_value(&row.record)?;
            let prior: Option<serde_json::Value> = sqlx::query_scalar(
                "SELECT payload FROM history_slice.eod_research WHERE route_id=$1 AND kind=$2
                 AND trading_date=$3 AND ordinal=$4 AND evidence_id=$5",
            )
            .bind(route.id)
            .bind(kind)
            .bind(date)
            .bind(row.ordinal)
            .bind(row.evidence)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(prior) = prior {
                if payload != prior {
                    return Err(Conflict.into());
                }
                report.replayed += 1;
                continue;
            }
            let latest:Option<(i64,serde_json::Value)>=sqlx::query_as(
                "SELECT edition,payload FROM history_slice.eod_research WHERE route_id=$1 AND kind=$2
                 AND trading_date=$3 AND ordinal=$4 ORDER BY edition DESC LIMIT 1"
            ).bind(route.id).bind(kind).bind(date).bind(row.ordinal).fetch_optional(&mut *tx).await?;
            if latest.as_ref().map(|(edition, _)| *edition) != row.supersedes {
                return Err(Conflict.into());
            }
            sqlx::query("INSERT INTO history_slice.eod_research(route_id,kind,trading_date,ordinal,payload,evidence_id,permission_id,predecessor)
                VALUES($1,$2,$3,$4,$5,$6,$7,$8)")
                .bind(route.id).bind(kind).bind(date).bind(row.ordinal).bind(payload)
                .bind(row.evidence).bind(permission).bind(row.supersedes).execute(&mut *tx).await?;
            report.inserted += 1;
        }
        tx.commit().await?;
        Ok(report)
    }

    pub async fn research(
        &self,
        source_scope: &str,
        listing: Uuid,
        instrument: Uuid,
    ) -> Result<Vec<serde_json::Value>> {
        if !self
            .can_display_listing(source_scope, listing, instrument)
            .await?
        {
            return Ok(Vec::new());
        }
        let values=sqlx::query_scalar(
            "WITH visible AS (
               SELECT DISTINCT ON (v.route_id,v.kind,v.trading_date,v.ordinal) v.payload,v.trading_date
               FROM history_slice.eod_research v JOIN history_slice.eod_route r ON r.id=v.route_id
               WHERE r.listing_id=$1 AND r.instrument_id=$2
                 AND v.trading_date>=current_date-interval '5 years'
                 AND (SELECT count(*) FROM source.dataset_permission p WHERE p.dataset_id=r.dataset_id
                   AND p.scope_code=$3 AND p.decision='allow' AND p.effective_during @> statement_timestamp()
                   AND upper_inf(p.recorded_during) AND p.use_code IN('display','retain','query-raw'))=3
               ORDER BY v.route_id,v.kind,v.trading_date,v.ordinal,v.edition DESC
            ) SELECT payload FROM visible ORDER BY trading_date DESC LIMIT 64",
        ).bind(listing).bind(instrument).bind(source_scope).fetch_all(&self.db).await?;
        Ok(values)
    }

    async fn can_display_listing(
        &self,
        source_scope: &str,
        listing: Uuid,
        instrument: Uuid,
    ) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT FROM instrument.listing l JOIN instrument.active_investment i ON i.id=l.instrument_id
                WHERE l.id=$1 AND i.id=$2 AND i.kind IN ('equity','fund_unit')
                  AND NOT EXISTS (
                    SELECT FROM source.evidence e JOIN source.artifact a ON a.id=e.artifact_id
                    WHERE e.id IN (l.evidence_id,i.evidence_id) AND NOT EXISTS (
                        SELECT FROM source.dataset_permission p WHERE p.dataset_id=a.dataset_id
                          AND p.scope_code=$3 AND p.use_code='display' AND p.decision='allow'
                          AND p.effective_during @> statement_timestamp() AND upper_inf(p.recorded_during)
                    )
                  )
            )",
        )
        .bind(listing)
        .bind(instrument)
        .bind(source_scope)
        .fetch_one(&self.db)
        .await?)
    }
}
