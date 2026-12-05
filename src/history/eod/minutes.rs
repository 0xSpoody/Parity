use std::{collections::BTreeMap, path::Path};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Acquire, types::Json};
use uuid::Uuid;

use crate::{
    analytics::{Calendar, Interval, Session, SessionKind, Timeframe},
    market_data::upstox::{MinuteBar, MinuteRequest},
};

use super::{
    ChartSession, DAILY_READ, DERIVED_READ, Denied, PeriodProgress, Route, Store, chart_session,
    coefficient, grant,
};

const MINUTE: Timeframe = Timeframe::Seconds(60);
pub const FRAMES: [u8; 6] = [5, 6, 7, 8, 9, 10];
const PAGE_SIZE: usize = 120;

#[derive(Default)]
pub struct MinuteAvailability {
    pub frames: Vec<u8>,
    pub latest: Option<StoredMinuteClose>,
}

#[derive(sqlx::FromRow)]
pub struct StoredMinuteClose {
    pub trading_date: NaiveDate,
    pub until: DateTime<Utc>,
    pub close: i64,
    pub price_scale: i16,
}

pub fn timeframe(code: u8) -> Option<Timeframe> {
    let position = FRAMES.iter().position(|candidate| *candidate == code)?;
    Some(Timeframe::Seconds(
        [60, 180, 300, 900, 1800, 3600][position],
    ))
}

#[derive(Deserialize, Serialize)]
pub struct Capture {
    pub source: String,
    pub observed_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_at: Option<DateTime<Utc>>,
    pub bytes: usize,
    pub sha256: String,
    pub key: String,
    pub frame: String,
    pub from: NaiveDate,
    pub through: NaiveDate,
    pub route: Uuid,
    pub listing: Uuid,
    pub records: usize,
}

impl Capture {
    pub fn request(&self) -> MinuteRequest<'_> {
        MinuteRequest {
            instrument_key: &self.key,
            from: self.from,
            through: self.through,
        }
    }

    pub fn response_evidence(&self) -> (&'static str, String) {
        let mut revision = format!(
            "{}:{}:{}:{}",
            self.route, self.from, self.through, self.sha256
        );
        let format = if let Some(cutoff) = self.requested_at {
            revision.push_str(&format!(":{cutoff}"));
            "upstox-intraday-response-v3"
        } else {
            "upstox-minute-response-v3"
        };
        (format, revision)
    }
}

#[derive(Serialize)]
pub struct Receipt {
    pub rows: usize,
    pub inserted: u64,
    pub reused: usize,
    pub missing: usize,
    pub replay: bool,
}

#[derive(sqlx::FromRow)]
struct Window {
    id: Uuid,
    date: NaiveDate,
    open: DateTime<Utc>,
    close: DateTime<Utc>,
}

struct Schedule {
    windows: Vec<Window>,
    calendar: Calendar,
}

#[derive(sqlx::FromRow)]
struct Stored {
    start_at: DateTime<Utc>,
    session_id: Uuid,
    edition: i64,
    predecessor: Option<i64>,
    price_scale: i16,
    open: i64,
    high: i64,
    low: i64,
    close: i64,
    volume: i64,
    intraday: bool,
}

const STORED_MINUTES: &str = "SELECT DISTINCT ON(b.start_at) b.start_at,b.session_id,b.edition,
        CASE WHEN (b.open,b.high,b.low,b.close,b.volume,b.price_scale) IS DISTINCT FROM
             (prior.open,prior.high,prior.low,prior.close,prior.volume,prior.price_scale) THEN b.predecessor END AS predecessor,
        b.price_scale,b.open,b.high,b.low,b.close,b.volume,a.format_version='upstox-intraday-response-v3' AS intraday
    FROM history_slice.minute_bar b JOIN source.evidence e ON e.id=b.evidence_id
    JOIN source.artifact a ON a.id=e.artifact_id
    LEFT JOIN history_slice.minute_bar prior ON prior.route_id=b.route_id AND prior.start_at=b.start_at AND prior.edition=b.predecessor
        AND prior.start_at >= $2 AND prior.start_at < $3
    WHERE b.route_id=$1 AND b.start_at >= $2 AND b.start_at < $3 ORDER BY b.start_at,b.edition DESC";

pub struct Candle {
    pub interval: Interval,
    pub edition: i64,
    pub open: i64,
    pub opening_known: bool,
    pub high: i64,
    pub low: i64,
    pub close: i64,
    pub volume: i128,
    pub observed: usize,
    pub expected: usize,
    pub corrected: bool,
}

impl Candle {
    pub fn complete(&self) -> bool {
        self.observed == self.expected
    }
}

#[derive(Serialize)]
pub struct Gap {
    pub from: DateTime<Utc>,
    pub until: DateTime<Utc>,
    pub kind: &'static str,
}

pub struct Page {
    pub route: Route,
    pub archive: Uuid,
    pub dataset: Uuid,
    pub rows: Vec<Candle>,
    pub gaps: Vec<Gap>,
    pub closures: Vec<(DateTime<Utc>, DateTime<Utc>)>,
    pub regular_windows: Vec<(DateTime<Utc>, DateTime<Utc>)>,
    pub minute_frames: Vec<u8>,
    pub daily_frames: Vec<u8>,
    pub before: Option<DateTime<Utc>>,
    pub date: NaiveDate,
    pub missing: usize,
    pub session: ChartSession,
    pub awaiting_dated_archive: bool,
}

fn aggregate(
    schedule: &Schedule,
    frame: Timeframe,
    scale: i16,
    rows: Vec<Stored>,
    cutoff: DateTime<Utc>,
) -> Result<(Vec<Candle>, Vec<Gap>, usize)> {
    let base = schedule.calendar.intervals(
        SessionKind::Regular,
        schedule.windows[0].open,
        schedule.windows.last().unwrap().close,
        MINUTE,
        4096,
    )?;
    let expected: BTreeMap<_, _> = base.iter().map(|minute| (minute.start, *minute)).collect();
    let mut buckets = BTreeMap::<_, Candle>::new();
    let mut present = std::collections::BTreeSet::new();
    for row in rows {
        let minute = expected
            .get(&row.start_at)
            .context("stored candle is outside the current calendar")?;
        let session =
            schedule.windows[(minute.session.context("missing regular session")? - 1) as usize].id;
        ensure!(
            row.session_id == session,
            "stored candle refers to a superseded session"
        );
        let adjustment = u32::try_from(scale - row.price_scale)
            .context("stored minute precision exceeds route")?;
        let factor = 10_i64
            .checked_pow(adjustment)
            .context("unsupported minute price precision")?;
        let scaled = |price: i64| {
            price
                .checked_mul(factor)
                .context("minute price exceeds chart range")
        };
        let interval = schedule.interval(row.start_at, frame)?;
        let open = scaled(row.open)?;
        let high = scaled(row.high)?;
        let low = scaled(row.low)?;
        let close = scaled(row.close)?;
        let candle = buckets.entry(interval.start).or_insert(Candle {
            interval,
            edition: 0,
            open,
            opening_known: row.start_at == interval.start,
            high,
            low,
            close,
            volume: 0,
            observed: 0,
            expected: ((interval.end - interval.start).num_seconds() as usize).div_ceil(60),
            corrected: false,
        });
        candle.edition = candle.edition.max(row.edition);
        candle.high = candle.high.max(high);
        candle.low = candle.low.min(low);
        candle.close = close;
        candle.volume += i128::from(row.volume);
        candle.corrected |= row.predecessor.is_some();
        candle.observed += 1;
        present.insert(row.start_at);
    }
    let mut gaps: Vec<Gap> = Vec::new();
    let mut missing = 0;
    for minute in base {
        if minute.end > cutoff || present.contains(&minute.start) {
            continue;
        }
        missing += 1;
        if let Some(last) = gaps.last_mut().filter(|gap| gap.until == minute.start) {
            last.until = minute.end;
        } else {
            gaps.push(Gap {
                from: minute.start,
                until: minute.end,
                kind: "Unobserved provider minutes",
            });
        }
    }
    Ok((buckets.into_values().collect(), gaps, missing))
}

async fn authorized_frames(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    scope: &str,
    dataset: Uuid,
    base: &[u8],
    derived: &[u8],
) -> Result<Vec<u8>> {
    let mut frames = Vec::new();
    for (candidates, requirements) in [(base, DAILY_READ), (derived, DERIVED_READ)] {
        match grant(tx, scope, dataset, requirements).await {
            Ok(_) => frames.extend_from_slice(candidates),
            Err(error) if error.is::<Denied>() => {}
            Err(error) => return Err(error),
        }
    }
    Ok(frames)
}

impl Schedule {
    async fn load(
        conn: &mut sqlx::PgConnection,
        route: &Route,
        from: NaiveDate,
        through: NaiveDate,
    ) -> Result<Option<Self>> {
        let known: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM reference.trading_day WHERE calendar_id=$1
              AND trading_date BETWEEN $2 AND $3 AND upper_inf(recorded_during)",
        )
        .bind(route.calendar_id)
        .bind(from)
        .bind(through)
        .fetch_one(&mut *conn)
        .await?;
        ensure!(
            known == (through - from).num_days() + 1,
            "unreviewed date in minute calendar"
        );
        let windows = sqlx::query_as::<_, Window>(
            "SELECT s.id,d.trading_date AS date,lower(s.session_during) AS open,upper(s.session_during) AS close
               FROM reference.trading_day d JOIN reference.trading_session s ON s.day_id=d.id
              WHERE d.calendar_id=$1 AND d.trading_date BETWEEN $2 AND $3 AND upper_inf(d.recorded_during)
                AND s.session_code='regular' ORDER BY lower(s.session_during)",
        ).bind(route.calendar_id).bind(from).bind(through).fetch_all(&mut *conn).await?;
        if windows.is_empty() {
            return Ok(None);
        }
        let sessions = windows
            .iter()
            .enumerate()
            .map(|(i, window)| Session {
                id: i as u32 + 1,
                volume_session: i as u32 + 1,
                kind: SessionKind::Regular,
                date: window.date,
                open: window.open,
                close: window.close,
            })
            .collect::<Vec<_>>();
        let calendar = Calendar::new(
            route.calendar_id,
            1,
            &route.timezone,
            from,
            through,
            &sessions,
        )?;
        Ok(Some(Self { windows, calendar }))
    }

    fn interval(&self, at: DateTime<Utc>, frame: Timeframe) -> Result<Interval> {
        self.calendar
            .interval(SessionKind::Regular, at, frame)
            .context("minute outside reviewed regular session")
    }

    fn completed_minutes(&self, cutoff: DateTime<Utc>, final_archive: bool) -> Result<usize> {
        let mut expected = 0;
        for window in &self.windows {
            ensure!(
                !final_archive || window.close <= cutoff,
                "capture includes an unfinished regular session"
            );
            if window.open < cutoff {
                expected += self
                    .calendar
                    .intervals(
                        SessionKind::Regular,
                        window.open,
                        window.close.min(cutoff),
                        MINUTE,
                        4096,
                    )
                    .with_context(|| {
                        format!("cannot enumerate reviewed minutes for {}", window.date)
                    })?
                    .iter()
                    .filter(|interval| interval.end <= cutoff)
                    .count();
            }
        }
        Ok(expected)
    }
}

#[derive(Serialize)]
struct Input {
    start_at: DateTime<Utc>,
    session_id: Uuid,
    open: i64,
    high: i64,
    low: i64,
    close: i64,
    volume: i64,
    locator: String,
}

impl Input {
    fn new(
        row: MinuteBar,
        schedule: &Schedule,
        scale: i16,
        observed: DateTime<Utc>,
    ) -> Result<Self> {
        let start_at = row.at.to_utc();
        let interval = schedule.interval(start_at, MINUTE)?;
        ensure!(
            start_at == interval.start
                && interval.end <= observed
                && interval.trading_date == row.bar.trading_date,
            "minute is unaligned or was captured before completion"
        );
        let session = schedule.windows
            [(interval.session.context("missing regular session")? - 1) as usize]
            .id;
        let bar = row.bar;
        Ok(Self {
            start_at,
            session_id: session,
            open: coefficient(&bar.open, scale)?,
            high: coefficient(&bar.high, scale)?,
            low: coefficient(&bar.low, scale)?,
            close: coefficient(&bar.close, scale)?,
            volume: bar.volume,
            locator: format!("data.candles[{}]", row.response_row),
        })
    }
}

const INPUT_ROWS: &str = "jsonb_to_recordset($1::jsonb) AS i(start_at timestamptz, session_id uuid,
    open bigint, high bigint, low bigint, close bigint, volume bigint, locator text)";

pub(super) async fn project_provider_minutes(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    route: &Route,
    proof: &super::provider_projection::Slice,
    rows: impl Iterator<Item = MinuteBar>,
    replacement: bool,
) -> Result<super::provider_projection::Receipt> {
    use super::provider_projection::{Incompatible, Receipt};
    let schedule = Schedule::load(tx, route, proof.first_date, proof.last_date)
        .await
        .map_err(|error| {
            if error.is::<sqlx::Error>() {
                error
            } else {
                Incompatible("unreviewed-session").into()
            }
        })?;
    let auction_windows: Vec<(DateTime<Utc>, DateTime<Utc>)> =
        sqlx::query_as("SELECT * FROM history_slice.reviewed_auction_archive($1,$2,$3)")
            .bind(route.id)
            .bind(proof.first_date)
            .bind(proof.last_date)
            .fetch_all(&mut **tx)
            .await?;
    let rows = rows.filter(|row| {
        let instant = row.at.to_utc();
        !auction_windows
            .iter()
            .any(|&(open, close)| open <= instant && instant < close)
    });
    let Some(schedule) = schedule else {
        ensure!(rows.count() == 0, Incompatible("unreviewed-session"));
        return Receipt::result(0, 0, 0);
    };
    let expected = schedule
        .completed_minutes(proof.observed_at, true)
        .map_err(|_| Incompatible("unfinished-session"))?;
    let rows = rows
        .map(|row| {
            Input::new(row, &schedule, route.price_scale, proof.observed_at)
                .map_err(|_| Incompatible("session-or-price-scale"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(!rows.is_empty(), Incompatible("missing-session-data"));
    let missing = expected
        .checked_sub(rows.len())
        .ok_or(Incompatible("session-overflow"))?;
    // Store each normalized row once in connection-local staging. Every batch
    // stays inside the same route lock and outer transaction.
    let started = std::time::Instant::now();
    let temporary: bool =
        sqlx::query_scalar("SELECT has_database_privilege(current_database(),'TEMPORARY')")
            .fetch_one(&mut **tx)
            .await?;
    if temporary {
        stage_provider_minutes(tx, &rows).await?;
    }
    let staging_ms = started.elapsed().as_millis();
    let started = std::time::Instant::now();
    let mut inserted = 0;
    let mut pending: Vec<_> = rows.chunks(2_250).rev().collect();
    while let Some(chunk) = pending.pop() {
        let mut attempt = tx.begin().await?;
        match write_provider_minutes(&mut attempt, route, proof, chunk, temporary, replacement)
            .await
        {
            Ok(count) => {
                attempt.commit().await?;
                inserted += count;
            }
            Err(error) => {
                attempt.rollback().await?;
                let sqlstate = error
                    .downcast_ref::<sqlx::Error>()
                    .and_then(sqlx::Error::as_database_error)
                    .and_then(|failure| failure.code());
                if sqlstate.as_deref() != Some("57014") || chunk.len() == 1 {
                    return Err(error);
                }
                let (first, second) = chunk.split_at(chunk.len() / 2);
                pending.push(second);
                pending.push(first);
                tracing::warn!(route = %route.id, rows = chunk.len(), "retrying minute projection in smaller batches");
            }
        }
    }
    tracing::info!(route = %route.id, rows = rows.len(), binary_copy = temporary, staging_ms, write_ms = started.elapsed().as_millis(),
        "projected provider minute batch");
    Receipt::result(rows.len(), inserted, missing)
}

async fn stage_provider_minutes(conn: &mut sqlx::PgConnection, rows: &[Input]) -> Result<()> {
    sqlx::query(
        "CREATE TEMP TABLE IF NOT EXISTS pg_temp.provider_minute_stage (
        start_at timestamptz PRIMARY KEY, session_id uuid NOT NULL, open bigint NOT NULL,
        high bigint NOT NULL, low bigint NOT NULL, close bigint NOT NULL, volume bigint NOT NULL,
        locator text NOT NULL) ON COMMIT DELETE ROWS",
    )
    .execute(&mut *conn)
    .await?;
    let packet = minute_copy_packet(rows)?;
    let mut writer = conn
        .copy_in_raw(
            "COPY pg_temp.provider_minute_stage
        (start_at,session_id,open,high,low,close,volume,locator) FROM STDIN (FORMAT binary)",
        )
        .await?;
    if let Err(error) = writer.send(packet).await {
        let _ = writer.abort("provider minute staging interrupted").await;
        return Err(error.into());
    }
    ensure!(
        writer.finish().await? == rows.len() as u64,
        "provider minute staging row count changed"
    );
    Ok(())
}

fn minute_copy_packet(rows: &[Input]) -> Result<Vec<u8>> {
    const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;
    fn field(dst: &mut Vec<u8>, value: &[u8]) {
        dst.extend_from_slice(&(value.len() as i32).to_be_bytes());
        dst.extend_from_slice(value);
    }
    let mut packet = Vec::with_capacity(21 + 120 * rows.len());
    packet.extend_from_slice(b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0");
    for row in rows {
        let time = row
            .start_at
            .timestamp_micros()
            .checked_sub(PG_EPOCH_MICROS)
            .context("minute timestamp outside COPY range")?;
        packet.extend_from_slice(&8_i16.to_be_bytes());
        field(&mut packet, &time.to_be_bytes());
        field(&mut packet, row.session_id.as_bytes());
        for value in [row.open, row.high, row.low, row.close, row.volume] {
            field(&mut packet, &value.to_be_bytes());
        }
        field(&mut packet, row.locator.as_bytes());
    }
    packet.extend_from_slice(&(-1_i16).to_be_bytes());
    Ok(packet)
}

async fn write_provider_minutes(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    route: &Route,
    proof: &super::provider_projection::Slice,
    rows: &[Input],
    temporary: bool,
    replacement: bool,
) -> Result<u64> {
    use super::provider_projection::Incompatible;
    let from = rows[0].start_at;
    let through = rows[rows.len() - 1].start_at;
    // Deployments that revoke TEMP use the same set checks over a bounded
    // JSON batch. Moving to COPY never requires changing a role's grants.
    let source = |parameter: u8| {
        if temporary {
            "pg_temp.provider_minute_stage".into()
        } else {
            INPUT_ROWS.replacen("$1", &format!("${parameter}"), 1)
        }
    };
    let validation = source(8);
    let statement = format!(
        "WITH staged AS MATERIALIZED (SELECT * FROM {validation} WHERE start_at BETWEEN $4 AND $5),
         existing AS MATERIALIZED (
           SELECT DISTINCT ON (start_at) start_at,session_id,open,high,low,close,volume,price_scale
           FROM history_slice.minute_bar WHERE route_id=$1 AND start_at BETWEEN $4 AND $5
           ORDER BY start_at,edition DESC)
         SELECT NOT EXISTS(SELECT FROM staged i LEFT JOIN existing b USING(start_at)
         WHERE CASE WHEN $7 THEN b.session_id IS DISTINCT FROM i.session_id
             ELSE b.start_at IS NOT NULL AND (b.session_id,b.open,b.high,b.low,b.close,b.volume,b.price_scale)
             IS DISTINCT FROM (i.session_id,i.open,i.high,i.low,i.close,i.volume,$2) END)
         AND ($2<=coalesce(history_slice.provider_chart_scale($1,'1m'),-1) OR NOT EXISTS(
         SELECT FROM (SELECT DISTINCT (start_at AT TIME ZONE $3)::date AS day FROM staged) date
         WHERE NOT EXISTS(SELECT FROM instrument.listing_terms t WHERE t.listing_id=$6
           AND upper_inf(t.recorded_during) AND t.effective_during @> (date.day::timestamp AT TIME ZONE $3)
           AND t.price_scale>=$2)))"
    );
    let mut check = sqlx::query_scalar(&statement)
        .bind(route.id)
        .bind(route.price_scale)
        .bind(&route.timezone)
        .bind(from)
        .bind(through)
        .bind(route.listing_id)
        .bind(replacement);
    if !temporary {
        check = check.bind(Json(rows));
    }
    let compatible: bool = check.fetch_one(&mut **tx).await?;
    ensure!(compatible, Incompatible("conflicting-history-or-terms"));
    let evidence = source(4);
    let statement = format!(
        "INSERT INTO source.evidence(artifact_id,locator,basis)
         SELECT $1,locator,'observed' FROM {evidence} WHERE start_at BETWEEN $2 AND $3
         ON CONFLICT DO NOTHING"
    );
    let mut stage_evidence = sqlx::query(&statement)
        .bind(proof.artifact_id)
        .bind(from)
        .bind(through);
    if !temporary {
        stage_evidence = stage_evidence.bind(Json(rows));
    }
    stage_evidence.execute(&mut **tx).await?;
    let candles = source(9);
    let statement = format!("WITH existing AS MATERIALIZED (
           SELECT DISTINCT ON (start_at) start_at,edition FROM history_slice.minute_bar
           WHERE route_id=$1 AND start_at BETWEEN $6 AND $7 ORDER BY start_at,edition DESC)
        INSERT INTO history_slice.minute_bar
        (route_id,start_at,session_id,predecessor,open,high,low,close,volume,price_scale,evidence_id,permission_id,observed_at)
        SELECT $1,i.start_at,i.session_id,old.edition,i.open,i.high,i.low,i.close,i.volume,$2,e.id,$4,$5
        FROM (SELECT * FROM {candles} WHERE start_at BETWEEN $6 AND $7) i JOIN source.evidence e
          ON e.artifact_id=$3 AND e.locator=i.locator AND e.basis='observed'
        LEFT JOIN existing old USING(start_at)
        WHERE $8 OR old.start_at IS NULL ORDER BY i.start_at");
    let mut insert = sqlx::query(&statement)
        .bind(route.id)
        .bind(route.price_scale)
        .bind(proof.artifact_id)
        .bind(proof.permission_id)
        .bind(proof.observed_at)
        .bind(from)
        .bind(through)
        .bind(replacement);
    if !temporary {
        insert = insert.bind(Json(rows));
    }
    Ok(insert.execute(&mut **tx).await?.rows_affected())
}

impl Store {
    pub async fn upstox_completed_minutes(
        &self,
        scope: &str,
        listing: Uuid,
        date: NaiveDate,
        before: DateTime<Utc>,
        price_scale: i16,
    ) -> Result<Vec<crate::market_data::BarImage>> {
        let route: Option<Uuid> = sqlx::query_scalar(
            "SELECT r.id FROM history_slice.eod_route r JOIN history_slice.minute_route mr ON mr.route_id=r.id
               JOIN source.dataset d ON d.id=r.dataset_id JOIN source.provider p ON p.id=d.provider_id
              WHERE r.listing_id=$1 AND r.valid_during @> $2::date AND p.code='upstox' AND d.code='historical-daily-v3'",
        ).bind(listing).bind(date).fetch_optional(&self.db).await?;
        let Some(route) = route else {
            return Ok(Vec::new());
        };
        let mut route = self.route(route).await?;
        route.price_scale = price_scale;
        if !self
            .can_display_listing(scope, listing, route.instrument_id)
            .await?
        {
            return Ok(Vec::new());
        }
        let mut tx = self.db.begin().await?;
        let dataset: Uuid = sqlx::query_scalar(
            "SELECT dataset_id FROM history_slice.minute_route WHERE route_id=$1",
        )
        .bind(route.id)
        .fetch_one(&mut *tx)
        .await?;
        match grant(&mut tx, scope, dataset, DERIVED_READ).await {
            Ok(_) => (),
            Err(error) if error.is::<Denied>() => return Ok(Vec::new()),
            Err(error) => return Err(error),
        }
        let Some(schedule) = Schedule::load(&mut tx, &route, date, date).await? else {
            return Ok(Vec::new());
        };
        let rows = sqlx::query_as::<_, Stored>(STORED_MINUTES)
            .bind(route.id)
            .bind(schedule.windows[0].open)
            .bind(before.min(schedule.windows.last().unwrap().close))
            .fetch_all(&mut *tx)
            .await?;
        let (minutes, _, _) = aggregate(&schedule, MINUTE, price_scale, rows, before)?;
        tx.commit().await?;
        minutes
            .into_iter()
            .filter(|bar| bar.complete() && bar.interval.end <= before)
            .map(|bar| {
                Ok(crate::market_data::BarImage {
                    period: crate::market_data::BarPeriod::Minute,
                    start: bar.interval.start,
                    trading_date: date,
                    prices: crate::analytics::Ohlc {
                        open: bar.open,
                        high: bar.high,
                        low: bar.low,
                        close: bar.close,
                    },
                    volume: Some(bar.volume.try_into()?),
                })
            })
            .collect()
    }

    pub(super) async fn minute_progress(
        &self,
        scope: &str,
        route: &Route,
        date: NaiveDate,
    ) -> Result<Option<PeriodProgress>> {
        let mut tx = self.db.begin().await?;
        let dataset: Option<Uuid> = sqlx::query_scalar(
            "SELECT dataset_id FROM history_slice.minute_route WHERE route_id=$1
              AND history_slice.provider_chart_compatible($1,'1d',$1,'1m',$2)",
        )
        .bind(route.id)
        .bind(scope)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(dataset) = dataset else {
            return Ok(None);
        };
        match grant(&mut tx, scope, dataset, DERIVED_READ).await {
            Ok(_) => {}
            Err(error) if error.is::<Denied>() => return Ok(None),
            Err(error) => return Err(error),
        }
        let Some(schedule) = Schedule::load(&mut tx, route, date, date).await? else {
            return Ok(None);
        };
        let open = schedule.windows[0].open;
        let close = schedule.windows.last().unwrap().close;
        let rows = sqlx::query_as::<_, Stored>(STORED_MINUTES)
            .bind(route.id)
            .bind(open)
            .bind(close)
            .fetch_all(&mut *tx)
            .await?;
        let cutoff = Utc::now();
        let (minutes, _, missing) = aggregate(&schedule, MINUTE, route.price_scale, rows, cutoff)?;
        let (Some(first), Some(last)) = (minutes.first(), minutes.last()) else {
            return Ok(None);
        };
        let result = PeriodProgress {
            candle: super::Candle {
                start: open,
                end: close,
                trading_date: date,
                edition: last.edition,
                calendar_complete: true,
                open: first.open,
                high: minutes.iter().map(|bar| bar.high).max().unwrap(),
                low: minutes.iter().map(|bar| bar.low).min().unwrap(),
                close: last.close,
                volume: minutes.iter().map(|bar| bar.volume).sum(),
            },
            opening_known: first.interval.start == open,
            observed_until: last.interval.end,
            session_end: close,
            session_complete: cutoff >= close && missing == 0 && last.interval.end == close,
        };
        tx.commit().await?;
        Ok(Some(result))
    }
    pub async fn preflight_minutes(
        &self,
        scope: &str,
        route: &Route,
        request: &MinuteRequest<'_>,
    ) -> Result<()> {
        request.url()?;
        let mut tx = self.db.begin().await?;
        let permitted: Option<bool> = sqlx::query_scalar(
            "SELECT history_slice.lock_upstox_minute_permissions(dataset_id,$2) IS NOT NULL
            FROM history_slice.minute_route WHERE route_id=$1",
        )
        .bind(route.id)
        .bind(scope)
        .fetch_optional(&mut *tx)
        .await?;
        if permitted != Some(true) {
            return Err(Denied.into());
        }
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

    pub async fn available_minutes(&self, scope: &str, route: Uuid) -> Result<MinuteAvailability> {
        let mut tx = self.db.begin().await?;
        let dataset: Option<Uuid> = sqlx::query_scalar(
            "SELECT m.dataset_id FROM history_slice.minute_route m JOIN history_slice.eod_route r ON r.id=m.route_id
              JOIN instrument.listing l ON l.id=r.listing_id JOIN reference.segment s ON s.id=l.segment_id
             WHERE m.route_id=$1 AND (EXISTS(
                    SELECT FROM history_slice.minute_route candidate
                    JOIN history_slice.eod_route peer ON peer.id=candidate.route_id
                    WHERE candidate.dataset_id=m.dataset_id AND peer.listing_id=r.listing_id
                      AND history_slice.provider_chart_compatible(r.id,'1m',peer.id,'1m',$2)
                      AND EXISTS(SELECT FROM history_slice.minute_bar b WHERE b.route_id=peer.id))
                OR EXISTS(SELECT FROM reference.trading_day d JOIN reference.trading_session t ON t.day_id=d.id
                    WHERE d.calendar_id=s.calendar_id AND upper_inf(d.recorded_during) AND r.valid_during @> d.trading_date
                    AND t.session_code='regular' AND t.session_during @> statement_timestamp()))
               AND history_slice.provider_chart_compatible(m.route_id,'1m',m.route_id,'1m',$2)",
        )
        .bind(route)
        .bind(scope)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(dataset) = dataset else {
            return Ok(MinuteAvailability::default());
        };
        let frames = authorized_frames(&mut tx, scope, dataset, &FRAMES[..1], &FRAMES[1..]).await?;
        let latest = if frames.contains(&FRAMES[0]) {
            sqlx::query_as::<_, StoredMinuteClose>("SELECT head.trading_date,head.until,head.close,head.price_scale
               FROM history_slice.eod_route anchor
               JOIN history_slice.eod_route peer ON peer.listing_id=anchor.listing_id
               JOIN history_slice.minute_route m ON m.route_id=peer.id AND m.dataset_id=$2
               JOIN LATERAL (
                 SELECT d.trading_date,least(b.start_at+interval '1 minute',upper(s.session_during)) AS until,b.close,b.price_scale
                 FROM history_slice.minute_bar b JOIN reference.trading_session s ON s.id=b.session_id
                   AND s.session_code='regular' AND s.session_during @> b.start_at
                 JOIN reference.trading_day d ON d.id=s.day_id AND upper_inf(d.recorded_during)
                 WHERE b.route_id=peer.id AND b.start_at<=statement_timestamp()-interval '1 minute'
                 ORDER BY b.start_at DESC,b.edition DESC LIMIT 1
               ) head ON true
               WHERE anchor.id=$1 AND history_slice.provider_chart_compatible(anchor.id,'1m',peer.id,'1m',$3)
               ORDER BY head.until DESC LIMIT 1")
                .bind(route).bind(dataset).bind(scope).fetch_optional(&mut *tx).await?
        } else {
            None
        };
        tx.commit().await?;
        Ok(MinuteAvailability { frames, latest })
    }

    pub async fn minute_page(
        &self,
        scope: &str,
        listing: Uuid,
        instrument: Uuid,
        code: u8,
        before: Option<DateTime<Utc>>,
        advertised_daily: Option<(Uuid, &[u8])>,
    ) -> Result<Option<Page>> {
        let frame = timeframe(code).context("unsupported minute chart frame")?;
        if !self.can_display_listing(scope, listing, instrument).await? {
            return Ok(None);
        }
        let mut tx = self.db.begin().await?;
        let head: Option<(Uuid, Uuid)> = sqlx::query_as(
            "SELECT r.id,m.dataset_id FROM history_slice.minute_route m
              JOIN history_slice.eod_route r ON r.id=m.route_id
              WHERE r.listing_id=$1 AND r.instrument_id=$2
                AND lower(r.valid_during)<=(now() AT TIME ZONE 'Asia/Kolkata')::date
                AND history_slice.provider_chart_compatible(r.id,'1m',r.id,'1m',$3)
              ORDER BY lower(r.valid_during) DESC,r.id LIMIT 1",
        )
        .bind(listing)
        .bind(instrument)
        .bind(scope)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((head, dataset)) = head else {
            return Ok(None);
        };
        let selected: Option<(Uuid, Uuid, Option<DateTime<Utc>>)> = sqlx::query_as(
            "SELECT r.id,m.dataset_id,b.start_at FROM history_slice.minute_route m
               JOIN history_slice.eod_route r ON r.id=m.route_id
               LEFT JOIN LATERAL (SELECT start_at FROM history_slice.minute_bar WHERE route_id=r.id
                    AND start_at >= lower(r.valid_during)::timestamp AT TIME ZONE 'Asia/Kolkata'
                    AND start_at < least(coalesce($3,now()),upper(r.valid_during)::timestamp AT TIME ZONE 'Asia/Kolkata')
                    ORDER BY start_at DESC LIMIT 1) b ON true
              WHERE r.listing_id=$1 AND r.instrument_id=$2 AND m.dataset_id=$4
                AND lower(r.valid_during) <= (coalesce($3,now()) AT TIME ZONE 'Asia/Kolkata')::date
                AND history_slice.provider_chart_compatible($5,'1m',r.id,'1m',$6)
                AND (b.start_at IS NOT NULL OR r.id=$5 AND $3 IS NULL)
              ORDER BY b.start_at DESC NULLS LAST,r.id LIMIT 1",
        )
        .bind(listing)
        .bind(instrument)
        .bind(before)
        .bind(dataset)
        .bind(head)
        .bind(scope)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((id, dataset, latest)) = selected else {
            return Ok(None);
        };
        let mut route: Route = sqlx::query_as(&format!("{} WHERE r.id=$1", super::ROUTES))
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
        // Preserve the exact price coefficients and archive identity on older pages.
        route.price_scale = sqlx::query_scalar(&format!(
            "SELECT max(covered.price_scale) FROM ({} WHERE r.listing_id=$1
              AND EXISTS(SELECT FROM history_slice.minute_route m WHERE m.route_id=r.id AND m.dataset_id=$2)
              AND history_slice.provider_chart_compatible($3,'1m',r.id,'1m',$4)) covered",
            super::ROUTES,
        ))
        .bind(listing)
        .bind(dataset)
        .bind(head)
        .bind(scope)
        .fetch_one(&mut *tx)
        .await?;
        let minute_frames =
            authorized_frames(&mut tx, scope, dataset, &FRAMES[..1], &FRAMES[1..]).await?;
        if !minute_frames.contains(&code) {
            return Err(Denied.into());
        }
        let advertised_daily = advertised_daily
            .filter(|(hint_route, _)| *hint_route == id)
            .map(|(_, frames)| frames);
        let daily_frames =
            Self::stored_daily_frames(&mut tx, scope, &route, advertised_daily).await?;
        let date: NaiveDate =
            sqlx::query_scalar("SELECT (coalesce($1::timestamptz, now()) AT TIME ZONE $2)::date")
                .bind(latest)
                .bind(&route.timezone)
                .fetch_one(&mut *tx)
                .await?;
        if latest.is_none() {
            let has_session: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM reference.trading_day d
                JOIN reference.trading_session s ON s.day_id=d.id AND s.session_code='regular'
                WHERE d.calendar_id=$1 AND d.trading_date=$2 AND upper_inf(d.recorded_during))",
            )
            .bind(route.calendar_id)
            .bind(date)
            .fetch_one(&mut *tx)
            .await?;
            if !has_session
                || date < route.from_date
                || route.until_date.is_some_and(|until| date >= until)
            {
                return Ok(None);
            }
        }
        let schedule = Schedule::load(&mut tx, &route, date, date)
            .await?
            .context("no regular session for stored minute")?;
        let rows = sqlx::query_as::<_, Stored>(STORED_MINUTES)
            .bind(id)
            .bind(schedule.windows[0].open)
            .bind(schedule.windows.last().unwrap().close)
            .fetch_all(&mut *tx)
            .await?;
        let awaiting_dated_archive = rows.iter().any(|bar| bar.intraday);
        let (mut rows, mut gaps, missing) =
            aggregate(&schedule, frame, route.price_scale, rows, Utc::now())?;
        // Compress only periods bounded by reviewed regular sessions and a complete
        // intervening calendar. An open session with zero stored rows remains visible.
        let closures = sqlx::query_as(
            "WITH d AS (SELECT id,trading_date,allows_sessions FROM reference.trading_day
              WHERE calendar_id=$1 AND upper_inf(recorded_during)
                AND trading_date BETWEEN $2::date-45 AND $2::date+45
                AND trading_date<= (now() AT TIME ZONE $3)::date),
             s AS (SELECT trading_date,lower(session_during) AS opens,
                       lag(upper(session_during)) OVER w AS prior_close,
                       lag(trading_date) OVER w AS prior_date
                FROM d JOIN reference.trading_session ON day_id=d.id AND session_code='regular'
                WINDOW w AS (ORDER BY lower(session_during)))
             SELECT prior_close,opens FROM s WHERE prior_close<opens AND opens<=now()
                AND (SELECT count(*) FROM d WHERE trading_date BETWEEN prior_date AND s.trading_date)
                    = s.trading_date-prior_date+1
                AND NOT EXISTS(SELECT FROM d missing WHERE missing.trading_date BETWEEN prior_date AND s.trading_date
                    AND missing.allows_sessions AND NOT EXISTS(SELECT FROM reference.trading_session known
                        WHERE known.day_id=missing.id AND known.session_code='regular')) ORDER BY opens",
        ).bind(route.calendar_id).bind(date).bind(&route.timezone).fetch_all(&mut *tx).await?;
        if let Some(before) = before {
            rows.retain(|row| row.interval.start < before);
        }
        if rows.len() > PAGE_SIZE {
            rows.drain(..rows.len() - PAGE_SIZE);
        }
        let mut previous = None;
        if let Some(first) = rows.first() {
            let older: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM history_slice.minute_route m
                  JOIN history_slice.eod_route r ON r.id=m.route_id
                  WHERE r.listing_id=$1 AND r.instrument_id=$2 AND m.dataset_id=$3
                    AND history_slice.provider_chart_compatible($5,'1m',r.id,'1m',$6)
                    AND lower(r.valid_during) <= ($4::timestamptz AT TIME ZONE 'Asia/Kolkata')::date
                    AND EXISTS(SELECT FROM history_slice.minute_bar b WHERE b.route_id=r.id AND b.start_at<$4
                        AND b.start_at >= lower(r.valid_during)::timestamp AT TIME ZONE 'Asia/Kolkata'))",
            )
            .bind(listing)
            .bind(instrument)
            .bind(dataset)
            .bind(first.interval.start)
            .bind(head)
            .bind(scope)
            .fetch_one(&mut *tx)
            .await?;
            previous = older.then_some(first.interval.start);
            if let Some(last) = rows.last() {
                gaps.retain(|gap| gap.until > first.interval.start && gap.from < last.interval.end);
                gaps.truncate(24);
            }
        }
        let allowed =
            authorized_frames(&mut tx, scope, dataset, &FRAMES[..1], &FRAMES[1..]).await?;
        if !allowed.contains(&code) {
            return Err(Denied.into());
        }
        let session = chart_session(&mut tx, &route).await?;
        tx.commit().await?;
        Ok(Some(Page {
            route,
            archive: head,
            dataset,
            rows,
            gaps,
            closures,
            regular_windows: schedule
                .windows
                .iter()
                .map(|window| (window.open, window.close))
                .collect(),
            minute_frames: allowed,
            daily_frames,
            before: previous,
            date,
            missing,
            session,
            awaiting_dated_archive,
        }))
    }

    pub async fn import_minutes(
        &self,
        scope: &str,
        proof: &Capture,
        receipt_path: &Path,
        receipt: &[u8],
        path: &Path,
        bytes: &[u8],
    ) -> Result<Receipt> {
        let digest = Sha256::digest(bytes);
        let request = proof.request();
        let current = proof.requested_at.is_some();
        let cutoff = proof.requested_at.unwrap_or(proof.observed_at);
        let source = if current {
            request.intraday_url()?
        } else {
            request.url()?
        };
        ensure!(
            proof.frame == "1m"
                && source.as_str() == proof.source
                && proof.bytes == bytes.len()
                && proof.sha256 == hex::encode(digest)
                && cutoff <= proof.observed_at
                && proof.observed_at <= Utc::now(),
            "minute capture differs from its receipt"
        );
        let route = self.route(proof.route).await?;
        ensure!(
            route.listing_id == proof.listing
                && route.provider_code == "upstox"
                && route.dataset_code == "historical-daily-v3",
            "minute request lacks reviewed listing route"
        );
        let mut tx = self.db.begin().await?;
        Self::lock(&mut tx, route.id).await?;
        if current {
            let same_exchange_date: bool = sqlx::query_scalar("SELECT
                ($1::timestamptz AT TIME ZONE $3)::date=$4 AND ($2::timestamptz AT TIME ZONE $3)::date=$4")
                .bind(cutoff).bind(proof.observed_at).bind(&route.timezone).bind(proof.from)
                .fetch_one(&mut *tx).await?;
            ensure!(
                same_exchange_date,
                "intraday capture is not for its current exchange date"
            );
        }
        let (dataset, permission): (Uuid, Option<Uuid>) = sqlx::query_as(
            "SELECT dataset_id,history_slice.lock_upstox_minute_permissions(dataset_id,$2)
               FROM history_slice.minute_route WHERE route_id=$1",
        )
        .bind(route.id)
        .bind(scope)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Denied)?;
        let permission = permission.ok_or(Denied)?;
        Self::check_upstox_mapping(&mut tx, &route, &proof.key, proof.from, proof.through).await?;
        let (response_format, revision) = proof.response_evidence();
        let request_format = if current {
            "upstox-intraday-request-v3"
        } else {
            "upstox-minute-request-v3"
        };
        let already: Option<(i32,i32)> = sqlx::query_as(
            "SELECT c.rows_seen,c.rows_missing FROM history_slice.minute_capture c JOIN source.artifact a ON a.id=c.response_id
              WHERE c.route_id=$1 AND c.first_date=$2 AND c.last_date=$3 AND a.format_version=$4 AND a.source_revision=$5",
        ).bind(route.id).bind(proof.from).bind(proof.through).bind(response_format).bind(&revision).fetch_optional(&mut *tx).await?;
        if let Some((rows, missing)) = already {
            tx.commit().await?;
            return Ok(Receipt {
                rows: rows as usize,
                missing: missing as usize,
                inserted: 0,
                reused: rows as usize,
                replay: true,
            });
        }
        if current {
            let finalized: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM history_slice.minute_capture c
                JOIN source.artifact a ON a.id=c.response_id WHERE c.route_id=$1 AND $2 BETWEEN c.first_date AND c.last_date
                  AND c.rows_seen>0 AND c.rows_missing=0 AND a.format_version='upstox-minute-response-v3')")
                .bind(route.id).bind(proof.from).fetch_one(&mut *tx).await?;
            ensure!(
                !finalized,
                "intraday capture cannot supersede a dated historical capture"
            );
        }
        let decoded = request.decode(bytes)?;
        ensure!(
            decoded.len() == proof.records,
            "minute capture row count does not match the exact response"
        );
        let schedule = Schedule::load(&mut tx, &route, proof.from, proof.through).await?;
        // A monthly response can span more than the calendar's per-call bound.
        let expected = schedule
            .as_ref()
            .map(|schedule| schedule.completed_minutes(cutoff, !current))
            .transpose()?
            .unwrap_or(0);
        // The archived response remains intact. A separately reviewed Phase 1
        // boundary keeps broker auction prints out of regular candle coverage.
        let auction_windows = if current {
            Vec::new()
        } else {
            sqlx::query_as::<_, (DateTime<Utc>, DateTime<Utc>)>(
                "SELECT * FROM history_slice.reviewed_auction_archive($5,$2,$3)
                 UNION
                 SELECT lower(s.session_during),upper(s.session_during)
                 FROM reference.trading_day d JOIN reference.trading_session s ON s.day_id=d.id
                 JOIN source.evidence e ON e.id=s.evidence_id
                 WHERE d.calendar_id=$1 AND d.trading_date BETWEEN $2 AND $3 AND upper_inf(d.recorded_during)
                   AND s.session_code='closing-auction' AND e.method_ref='upstox-phase-one-minute-archive'
                   AND $4='NSE_EQ|INE002A01018'",
            )
            .bind(route.calendar_id)
            .bind(proof.from)
            .bind(proof.through)
            .bind(&proof.key)
            .bind(route.id)
            .fetch_all(&mut *tx)
            .await?
        };
        let mut rows = Vec::new();
        for row in decoded {
            let start = row.at.to_utc();
            ensure!(
                start <= proof.observed_at,
                "minute starts after the response was observed"
            );
            if auction_windows
                .iter()
                .any(|&(open, close)| open <= start && start < close)
            {
                continue;
            }
            let schedule = schedule.as_ref().context("no eligible sessions")?;
            let interval = schedule.interval(start, MINUTE)?;
            ensure!(start == interval.start, "minute is unaligned");
            if current && interval.end > cutoff {
                continue;
            }
            rows.push(Input::new(row, schedule, route.price_scale, cutoff)?);
        }
        let missing = expected
            .checked_sub(rows.len())
            .context("unexpected minute coverage")?;
        ensure!(
            current || !rows.is_empty() || expected == 0,
            "Upstox dated archive is empty for a reviewed trading session"
        );
        let capture_uri = reqwest::Url::from_file_path(path)
            .map_err(|_| anyhow::anyhow!("invalid minute capture path"))?;
        let receipt_uri = reqwest::Url::from_file_path(receipt_path)
            .map_err(|_| anyhow::anyhow!("invalid minute receipt path"))?;
        let response_id = artifact(
            &mut tx,
            dataset,
            response_format,
            &revision,
            capture_uri.as_str(),
            bytes,
            proof.observed_at,
        )
        .await?;
        let request_id = artifact(
            &mut tx,
            dataset,
            request_format,
            &revision,
            receipt_uri.as_str(),
            receipt,
            proof.observed_at,
        )
        .await?;
        let stale: bool = sqlx::query_scalar(&format!("SELECT EXISTS(SELECT FROM {INPUT_ROWS}
              JOIN LATERAL (SELECT b.* FROM history_slice.minute_bar b WHERE b.route_id=$2 AND b.start_at=i.start_at
                   ORDER BY b.edition DESC LIMIT 1) b ON true
              JOIN source.evidence prior ON prior.id=b.evidence_id JOIN source.artifact prior_source ON prior_source.id=prior.artifact_id
              WHERE (NOT $7 OR prior_source.format_version<>'upstox-minute-response-v3')
                AND (i.open,i.high,i.low,i.close,i.volume,$3) IS DISTINCT FROM (b.open,b.high,b.low,b.close,b.volume,b.price_scale)
                AND EXISTS (SELECT FROM history_slice.minute_capture c JOIN source.artifact a ON a.id=c.response_id
                  WHERE c.route_id=$2 AND c.observed_at >= $4 AND c.rows_seen>0 AND a.format_version=$5
                  AND (i.start_at AT TIME ZONE $6)::date BETWEEN c.first_date AND c.last_date))"))
            .bind(Json(&rows)).bind(route.id).bind(route.price_scale).bind(proof.observed_at)
            .bind(response_format).bind(&route.timezone).bind(current).fetch_one(&mut *tx).await?;
        ensure!(
            !stale,
            "minute correction predates already reviewed overlapping evidence"
        );
        sqlx::query(&format!(
            "INSERT INTO source.evidence(artifact_id,locator,basis)
            SELECT $2,i.locator,'observed' FROM {INPUT_ROWS} ON CONFLICT DO NOTHING"
        ))
        .bind(Json(&rows))
        .bind(response_id)
        .execute(&mut *tx)
        .await?;
        let inserted = sqlx::query(&format!("INSERT INTO history_slice.minute_bar(route_id,start_at,session_id,predecessor,
                open,high,low,close,volume,price_scale,evidence_id,permission_id,observed_at)
            SELECT $2,i.start_at,i.session_id,b.edition,i.open,i.high,i.low,i.close,i.volume,$3,e.id,$5,$6
              FROM {INPUT_ROWS}
              JOIN source.evidence e ON e.artifact_id=$4 AND e.locator=i.locator AND e.basis='observed'
              LEFT JOIN LATERAL (SELECT existing.*,a.format_version FROM history_slice.minute_bar existing
                   JOIN source.evidence prior ON prior.id=existing.evidence_id JOIN source.artifact a ON a.id=prior.artifact_id
                   WHERE existing.route_id=$2 AND existing.start_at=i.start_at ORDER BY existing.edition DESC LIMIT 1) b ON true
              WHERE (NOT $7 OR b.format_version IS DISTINCT FROM 'upstox-minute-response-v3')
                AND ((i.open,i.high,i.low,i.close,i.volume,$3,i.session_id) IS DISTINCT FROM
                    (b.open,b.high,b.low,b.close,b.volume,b.price_scale,b.session_id)
                   OR (NOT $7 AND b.format_version='upstox-intraday-response-v3')) ORDER BY i.start_at"))
            .bind(Json(&rows)).bind(route.id).bind(route.price_scale).bind(response_id).bind(permission).bind(proof.observed_at).bind(current)
            .execute(&mut *tx).await?.rows_affected();
        sqlx::query("INSERT INTO history_slice.minute_capture(route_id,first_date,last_date,response_id,request_id,observed_at,rows_seen,rows_missing)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8)").bind(route.id).bind(proof.from).bind(proof.through).bind(response_id).bind(request_id)
            .bind(proof.observed_at).bind(i32::try_from(rows.len())?).bind(i32::try_from(missing)?).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Receipt {
            rows: rows.len(),
            inserted,
            reused: rows.len() - inserted as usize,
            missing,
            replay: false,
        })
    }
}

async fn artifact(
    conn: &mut sqlx::PgConnection,
    dataset: Uuid,
    format: &str,
    revision: &str,
    uri: &str,
    bytes: &[u8],
    at: DateTime<Utc>,
) -> Result<Uuid> {
    let id = sqlx::query_scalar("INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
        VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id").bind(dataset).bind(format).bind(Sha256::digest(bytes).as_slice())
        .bind(revision).bind(uri).bind(i64::try_from(bytes.len())?).bind(at).fetch_one(conn).await?;
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn aggregation_matches_sparse_constituents_at_every_intraday_frame(
            observations in prop::collection::vec(
                prop::option::of((10_000_i64..20_000, 10_000_i64..20_000, 0_i64..100, 0_i64..100, 0_i64..1_000_000)),
                1..=121,
            ),
            minutes in prop::sample::select(vec![1_i64, 3, 5, 15, 30, 60]),
        ) {
            let open = "2026-12-01T03:45:00Z".parse::<DateTime<Utc>>().unwrap();
            let date = open.date_naive();
            let length = observations.len() as i64;
            let close = open + TimeDelta::minutes(length);
            let session_id = Uuid::from_u128(1);
            let windows = vec![Window { id: session_id, date, open, close }];
            let regular = [Session {
                id: 1, volume_session: 1, date, kind: SessionKind::Regular, open, close,
            }];
            let calendar = Calendar::new(Uuid::from_u128(2), 1, "Asia/Kolkata", date, date, &regular).unwrap();
            let schedule = Schedule { windows, calendar };
            let rows = observations.iter().enumerate().filter_map(|(index, row)| {
                let (first, last, down, up, volume) = (*row)?;
                Some(Stored {
                    start_at: open + TimeDelta::minutes(index as i64), session_id,
                    edition: index as i64 + 1, predecessor: None, price_scale: 2,
                    open: first, high: first.max(last) + up, low: first.min(last) - down,
                    close: last, volume, intraday: false,
                })
            }).collect();
            let (derived, gaps, missing) = aggregate(
                &schedule, Timeframe::Seconds((minutes * 60) as u32), 2, rows, close,
            ).unwrap();
            let mut got = derived.iter();
            for (i, group) in observations.chunks(minutes as usize).enumerate() {
                let inputs: Vec<_> = group.iter().flatten().copied().collect();
                let Some(first) = inputs.first() else { continue };
                let candle = got.next().unwrap();
                let start = i as i64 * minutes;
                prop_assert_eq!(candle.interval.start, open + TimeDelta::minutes(start));
                prop_assert_eq!(candle.interval.end, open + TimeDelta::minutes((start + minutes).min(length)));
                prop_assert_eq!(candle.open, first.0);
                prop_assert_eq!(candle.high, inputs.iter().map(|&(o,c,_,h,_)| o.max(c) + h).max().unwrap());
                prop_assert_eq!(candle.low, inputs.iter().map(|&(o,c,l,_,_)| o.min(c) - l).min().unwrap());
                prop_assert_eq!(candle.close, inputs.last().unwrap().1);
                prop_assert_eq!(candle.volume, inputs.iter().map(|row| i128::from(row.4)).sum::<i128>());
                prop_assert_eq!(candle.complete(), inputs.len() == group.len());
                prop_assert_eq!(candle.opening_known, group[0].is_some());
            }
            prop_assert!(got.next().is_none());
            prop_assert_eq!(missing, observations.iter().filter(|row| row.is_none()).count());
            prop_assert_eq!(gaps.iter().map(|gap| (gap.until - gap.from).num_minutes()).sum::<i64>(), missing as i64);
        }
    }

    #[test]
    fn session_rollup_marks_missing_minutes_and_clips_after_a_break() {
        let open = "2026-12-01T03:45:00Z".parse::<DateTime<Utc>>().unwrap();
        let date = open.date_naive();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let time = |minutes| open + TimeDelta::minutes(minutes);
        let windows = vec![
            Window {
                id: first,
                date,
                open,
                close: time(5),
            },
            Window {
                id: second,
                date,
                open: time(30),
                close: time(32),
            },
        ];
        let regular = windows
            .iter()
            .enumerate()
            .map(|(i, row)| Session {
                id: i as u32 + 1,
                volume_session: 1,
                date,
                kind: SessionKind::Regular,
                open: row.open,
                close: row.close,
            })
            .collect::<Vec<_>>();
        let calendar =
            Calendar::new(Uuid::new_v4(), 1, "Asia/Kolkata", date, date, &regular).unwrap();
        let schedule = Schedule { windows, calendar };
        let stored = |minute| Stored {
            start_at: time(minute),
            session_id: if minute < 5 { first } else { second },
            edition: minute + 1,
            predecessor: (minute == 2).then_some(1),
            price_scale: 2,
            open: 100 + minute,
            high: 101 + minute,
            low: 99 + minute,
            close: 100 + minute,
            volume: 10,
            intraday: false,
        };
        let rows = [0, 2, 3, 4, 30, 31].into_iter().map(stored).collect();
        let (derived, gaps, missing) =
            aggregate(&schedule, Timeframe::Seconds(180), 2, rows, time(32)).unwrap();
        assert_eq!(derived.len(), 3);
        assert_eq!(missing, 1);
        assert_eq!((gaps[0].from, gaps[0].until), (time(1), time(2)));
        assert_eq!(
            (
                derived[0].open,
                derived[0].high,
                derived[0].low,
                derived[0].close,
                derived[0].volume,
                derived[0].edition
            ),
            (100, 103, 99, 102, 20, 3)
        );
        assert!(derived[0].corrected && !derived[0].complete());
        assert!(
            derived[1].complete()
                && derived[1].interval.clipped
                && derived[1].interval.end == time(5)
        );
        assert!(
            derived[2].complete()
                && derived[2].interval.clipped
                && derived[2].interval.start == time(30)
        );
        let (forming_period, current_gaps, missing) = aggregate(
            &schedule,
            Timeframe::Seconds(180),
            2,
            vec![stored(0)],
            time(1),
        )
        .unwrap();
        assert!(!forming_period[0].complete());
        assert_eq!(forming_period[0].volume, 10);
        assert!(current_gaps.is_empty());
        assert_eq!(missing, 0);
    }

    #[test]
    fn monthly_capture_counts_more_minutes_than_the_calendar_call_limit() {
        let dates = [9, 11, 12, 13, 16, 17, 18, 19, 20, 23, 25, 26, 27, 30];
        let windows = dates.map(|day| {
            let date = NaiveDate::from_ymd_opt(2026, 11, day).unwrap();
            let open = date.and_hms_opt(3, 45, 0).unwrap().and_utc();
            Window {
                id: Uuid::nil(),
                date,
                open,
                close: open + chrono::TimeDelta::minutes(375),
            }
        });
        let sessions = windows
            .iter()
            .enumerate()
            .map(|(i, window)| Session {
                id: i as u32 + 1,
                volume_session: i as u32 + 1,
                date: window.date,
                kind: SessionKind::Regular,
                open: window.open,
                close: window.close,
            })
            .collect::<Vec<_>>();
        let first = &windows[0];
        let last = windows.last().unwrap();
        let calendar = Calendar::new(
            Uuid::from_u128(1),
            1,
            "Asia/Kolkata",
            first.date,
            last.date,
            &sessions,
        )
        .unwrap();
        assert!(matches!(
            calendar.intervals(SessionKind::Regular, first.open, last.close, MINUTE, 4096),
            Err(crate::analytics::Error::Limit)
        ));
        let close = last.close;
        let schedule = Schedule {
            windows: Vec::from(windows),
            calendar,
        };
        assert_eq!(5250, schedule.completed_minutes(close, true).unwrap());
        assert_eq!(
            5249,
            schedule
                .completed_minutes(close - chrono::TimeDelta::seconds(1), false)
                .unwrap()
        );
        assert!(
            schedule
                .completed_minutes(close - chrono::TimeDelta::seconds(1), true)
                .is_err()
        );
    }
}
