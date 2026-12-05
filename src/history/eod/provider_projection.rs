//! Publish an exact private capture only through a reviewed canonical binding.

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::{Acquire, FromRow, PgPool, Postgres, Transaction, types::Json};
use uuid::Uuid;

use crate::market_data::upstox::{DailyRequest, MinuteRequest};

use super::{Bar, Route, Store, coefficient, minutes};

#[derive(Clone, Debug, FromRow, PartialEq, Eq)]
pub struct Slice {
    pub window_id: Uuid,
    pub route_id: Uuid,
    pub series_id: Uuid,
    pub artifact_id: Uuid,
    pub review_evidence_id: Uuid,
    pub instrument_key: String,
    pub frame: String,
    pub capture_first: NaiveDate,
    pub capture_last: NaiveDate,
    pub first_date: NaiveDate,
    pub last_date: NaiveDate,
    pub requested_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
    pub digest: Vec<u8>,
    pub byte_size: i64,
    pub rows: i32,
    pub permission_id: Uuid,
}

#[derive(Debug, FromRow, PartialEq, Eq, Serialize)]
pub struct Receipt {
    pub outcome: String,
    pub reason: Option<String>,
    pub source_rows: i32,
    pub inserted_rows: i32,
    pub missing_minutes: i32,
}

#[derive(Debug)]
pub(super) struct Incompatible(pub &'static str);

impl std::fmt::Display for Incompatible {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Incompatible {}

impl Receipt {
    pub(super) fn result(rows: usize, inserted: u64, missing: usize) -> Result<Self> {
        Ok(Self {
            outcome: if rows == 0 { "empty" } else { "published" }.into(),
            reason: None,
            source_rows: rows.try_into()?,
            inserted_rows: inserted.try_into()?,
            missing_minutes: missing.try_into()?,
        })
    }
}

const INPUT_DAILY: &str = "jsonb_to_recordset($1::jsonb) AS i(trading_date date,
    open numeric, high numeric, low numeric, close numeric, volume bigint)";
const LOAD_SLICE: &str = "SELECT * FROM history_slice.provider_projection_slice($1,$2,$3)";

pub async fn slice(db: &PgPool, scope: &str, window: Uuid, route: Uuid) -> Result<Option<Slice>> {
    Ok(sqlx::query_as(LOAD_SLICE)
        .bind(window)
        .bind(route)
        .bind(scope)
        .fetch_optional(db)
        .await?)
}

pub async fn publish(db: &PgPool, scope: &str, proof: &Slice, packet: &[u8]) -> Result<Receipt> {
    let started = std::time::Instant::now();
    let mut tx = db.begin().await?;
    // Order provider publications for one security across worker processes.
    // The route lock also coordinates ordinary historical writers.
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended(instrument_id::text,5613409))
        FROM history_slice.eod_route WHERE id=$1",
    )
    .bind(proof.route_id)
    .execute(&mut *tx)
    .await?;
    Store::lock(&mut tx, proof.route_id).await?;
    let reference: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(&mut *tx)
        .await?;
    let route: Route = sqlx::query_as(&format!("{} WHERE r.id=$1", super::ROUTES))
        .bind(proof.route_id)
        .fetch_optional(&mut *tx)
        .await?
        .context("no qualified historical route")?;
    let current: Slice = sqlx::query_as(LOAD_SLICE)
        .bind(proof.window_id)
        .bind(route.id)
        .bind(scope)
        .fetch_optional(&mut *tx)
        .await?
        .context("provider history projection authorization changed")?;
    ensure!(
        current == *proof,
        "provider history projection proof changed"
    );
    if let Some(existing) = sqlx::query_as(
        "SELECT outcome,reason,source_rows,inserted_rows,missing_minutes FROM history_slice.provider_history_projection
         WHERE window_id=$1 AND route_id=$2 AND review_evidence_id=$3",
    )
    .bind(proof.window_id)
    .bind(route.id)
    .bind(proof.review_evidence_id)
    .fetch_optional(&mut *tx)
    .await?
    {
        return Ok(existing);
    }
    let fence_ms = started.elapsed().as_millis();

    // Business-rule failures roll back the entire chart slice. The outer
    // transaction still records its quarantine without changing the capture.
    let mut work = tx.begin().await?;
    let started = std::time::Instant::now();
    let receipt = match project(&mut work, &route, proof, packet, false).await {
        Ok(receipt) => {
            work.commit().await?;
            receipt
        }
        Err(error) if error.is::<Incompatible>() => {
            work.rollback().await?;
            Receipt {
                outcome: "quarantined".into(),
                reason: error
                    .downcast_ref::<Incompatible>()
                    .map(|reason| reason.0.into()),
                source_rows: 0,
                inserted_rows: 0,
                missing_minutes: 0,
            }
        }
        Err(error) => return Err(error),
    };
    let write_ms = started.elapsed().as_millis();
    let started = std::time::Instant::now();
    sqlx::query("SELECT history_slice.fence_projection_reference($1)")
        .bind(reference)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO history_slice.provider_history_projection
        (window_id,route_id,review_evidence_id,first_date,last_date,outcome,reason,source_rows,inserted_rows,missing_minutes)
        VALUES($1,$2,$3,$4,$5,$6,$7::reference.code,$8,$9,$10)",
    )
    .bind(proof.window_id).bind(route.id).bind(proof.review_evidence_id)
    .bind(proof.first_date).bind(proof.last_date).bind(&receipt.outcome).bind(&receipt.reason)
    .bind(receipt.source_rows).bind(receipt.inserted_rows).bind(receipt.missing_minutes)
    .execute(&mut *tx).await?;
    let receipt_ms = started.elapsed().as_millis();
    let started = std::time::Instant::now();
    tx.commit().await?;
    tracing::info!(window = %proof.window_id, route = %route.id, fence_ms, write_ms, receipt_ms,
        commit_ms = started.elapsed().as_millis(), "committed provider history projection");
    Ok(receipt)
}

pub async fn replace(
    tx: &mut Transaction<'_, Postgres>,
    proof: &Slice,
    packet: &[u8],
) -> Result<Receipt> {
    let route: Route = sqlx::query_as(&format!("{} WHERE r.id=$1", super::ROUTES))
        .bind(proof.route_id)
        .fetch_one(&mut **tx)
        .await?;
    project(tx, &route, proof, packet, true).await
}

async fn project(
    tx: &mut Transaction<'_, Postgres>,
    route: &Route,
    proof: &Slice,
    packet: &[u8],
    replacement: bool,
) -> Result<Receipt> {
    ensure!(
        route.timezone == "Asia/Kolkata",
        Incompatible("incompatible-exchange-timezone")
    );
    ensure!(
        proof.byte_size == packet.len() as i64 && proof.digest == Sha256::digest(packet)[..],
        Incompatible("capture-bytes-mismatch")
    );
    let provider_observed = if replacement {
        sqlx::query_scalar(
            "SELECT history_slice.restatement_observed_route($6,$1,$2,$3,$4,$5)
            FROM history_slice.provider_chart_observation WHERE route_id=$1",
        )
        .bind(route.id)
        .bind(&proof.instrument_key)
        .bind(proof.first_date)
        .bind(proof.last_date)
        .bind(proof.observed_at)
        .bind(proof.window_id)
        .fetch_optional(&mut **tx)
        .await?
    } else {
        sqlx::query_scalar(
            "SELECT history_slice.provider_observed_route($1,$2,$3,$4,$5)
            FROM history_slice.provider_chart_observation WHERE route_id=$1",
        )
        .bind(route.id)
        .bind(&proof.instrument_key)
        .bind(proof.first_date)
        .bind(proof.last_date)
        .bind(proof.observed_at)
        .fetch_optional(&mut **tx)
        .await?
    };
    ensure!(
        provider_observed != Some(false),
        Incompatible("unverified-identity-or-cohort")
    );
    let dates = proof.first_date..=proof.last_date;
    if proof.frame == "1m" {
        let started = std::time::Instant::now();
        let rows = MinuteRequest {
            instrument_key: &proof.instrument_key,
            from: proof.capture_first,
            through: proof.capture_last,
        }
        .decode(packet)
        .map_err(|_| Incompatible("invalid-capture"))?;
        ensure!(
            rows.len() == proof.rows as usize,
            Incompatible("capture-row-mismatch")
        );
        tracing::info!(window = %proof.window_id, parse_validation_ms = started.elapsed().as_millis(),
            "decoded exact provider minute prices");
        if provider_observed.is_none() {
            Store::check_upstox_mapping(
                tx,
                route,
                &proof.instrument_key,
                proof.first_date,
                proof.last_date,
            )
            .await
            .map_err(check_identity)?;
        }
        return minutes::project_provider_minutes(
            tx,
            route,
            proof,
            rows.into_iter()
                .filter(|row| dates.contains(&row.bar.trading_date)),
            replacement,
        )
        .await;
    }
    let started = std::time::Instant::now();
    let rows = DailyRequest {
        instrument_key: &proof.instrument_key,
        from: proof.capture_first,
        through: proof.capture_last,
    }
    .decode(packet)
    .map_err(|_| Incompatible("invalid-capture"))?;
    ensure!(
        rows.len() == proof.rows as usize,
        Incompatible("capture-row-mismatch")
    );
    tracing::info!(window = %proof.window_id, parse_validation_ms = started.elapsed().as_millis(),
        "decoded exact provider daily prices");
    let rows: Vec<_> = rows
        .into_iter()
        .filter(|row| dates.contains(&row.trading_date))
        .collect();
    project_daily(
        tx,
        route,
        proof,
        &rows,
        provider_observed == Some(true),
        replacement,
    )
    .await
}

fn check_identity(error: anyhow::Error) -> anyhow::Error {
    if error.is::<sqlx::Error>() {
        error
    } else {
        Incompatible("unverified-identity").into()
    }
}

async fn project_daily(
    tx: &mut Transaction<'_, Postgres>,
    route: &Route,
    proof: &Slice,
    rows: &[Bar],
    provider_observed: bool,
    replacement: bool,
) -> Result<Receipt> {
    let mut inserted = 0;
    let mut pending: Vec<_> = rows.chunks(750).rev().collect();
    while let Some(batch) = pending.pop() {
        let mut attempt = tx.begin().await?;
        match write_provider_daily(
            &mut attempt,
            route,
            proof,
            batch,
            provider_observed,
            replacement,
        )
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
                if sqlstate.as_deref() != Some("57014") || batch.len() == 1 {
                    return Err(error);
                }
                // Creating several historical TimescaleDB chunks in one
                // statement can exceed the normal deadline. Retry smaller
                // statements inside the original all-or-nothing window.
                let (first, second) = batch.split_at(batch.len() / 2);
                pending.push(second);
                pending.push(first);
                tracing::warn!(route = %route.id, rows = batch.len(), "retrying daily projection in smaller batches");
            }
        }
    }
    Receipt::result(rows.len(), inserted, 0)
}

async fn write_provider_daily(
    tx: &mut Transaction<'_, Postgres>,
    route: &Route,
    proof: &Slice,
    rows: &[Bar],
    provider_observed: bool,
    replacement: bool,
) -> Result<u64> {
    let first = rows
        .first()
        .context("empty provider daily batch")?
        .trading_date;
    let last = rows
        .last()
        .context("empty provider daily batch")?
        .trading_date;
    for bar in rows {
        for price in [&bar.open, &bar.high, &bar.low, &bar.close] {
            coefficient(price, route.price_scale).map_err(|_| Incompatible("price-scale"))?;
        }
    }
    let invalid: Option<String> = sqlx::query_scalar(&format!(
        "WITH existing AS MATERIALIZED (
           SELECT DISTINCT ON (trading_date) trading_date,edition,open,high,low,close,volume
           FROM history_slice.eod_bar WHERE route_id=$2 AND trading_date BETWEEN $9 AND $10
           ORDER BY trading_date,edition DESC
        ) SELECT reason FROM (
        SELECT i.trading_date,CASE
          WHEN NOT $8 AND NOT EXISTS(SELECT FROM instrument.identifier_assignment a JOIN instrument.identifier_namespace n ON n.id=a.namespace_id
            WHERE a.listing_id=r.listing_id AND a.instrument_id=r.instrument_id AND a.scope_segment_id=l.segment_id
              AND a.scope_venue_id=seg.venue_id AND a.value=$4 AND upper_inf(a.recorded_during)
              AND n.authority_id=$5 AND n.reviewed_purpose='market-data'
              AND a.effective_during @> (i.trading_date::timestamp AT TIME ZONE $6))
            THEN 'unverified-identity'
          WHEN d.allows_sessions IS FALSE OR (NOT $8 AND (d.id IS NULL OR NOT EXISTS(
              SELECT FROM reference.trading_session s WHERE s.day_id=d.id AND s.session_code='regular')))
              OR EXISTS(SELECT FROM reference.trading_session s WHERE s.day_id=d.id AND upper(s.session_during)>$7)
            THEN 'unreviewed-session'
          WHEN greatest(min_scale(i.open),min_scale(i.high),min_scale(i.low),min_scale(i.close))
              > coalesce(history_slice.provider_chart_scale(r.id,'1d'),-1)
            AND NOT EXISTS(SELECT FROM instrument.listing_terms t WHERE t.listing_id=r.listing_id
            AND upper_inf(t.recorded_during) AND t.effective_during @> (i.trading_date::timestamp AT TIME ZONE $6)
            AND greatest(min_scale(i.open),min_scale(i.high),min_scale(i.low),min_scale(i.close))<=t.price_scale)
            THEN 'unreviewed-listing-terms'
          WHEN $11 AND b.edition IS NULL THEN 'unknown-predecessor'
          WHEN NOT $11 AND b.edition IS NOT NULL AND (b.open,b.high,b.low,b.close,b.volume)
            IS DISTINCT FROM (i.open,i.high,i.low,i.close,i.volume) THEN 'conflicting-history'
        END AS reason
        FROM {INPUT_DAILY}
        JOIN history_slice.eod_route r ON r.id=$2
        JOIN instrument.listing l ON l.id=r.listing_id
        JOIN reference.segment seg ON seg.id=l.segment_id
        LEFT JOIN reference.trading_day d ON d.calendar_id=$3 AND d.trading_date=i.trading_date AND upper_inf(d.recorded_during)
        LEFT JOIN existing b ON b.trading_date=i.trading_date
        ) checked WHERE reason IS NOT NULL ORDER BY trading_date LIMIT 1"
    ))
    .bind(Json(rows)).bind(route.id).bind(route.calendar_id).bind(&proof.instrument_key)
    .bind(route.provider_id).bind(&route.timezone).bind(proof.observed_at).bind(provider_observed).bind(first).bind(last).bind(replacement)
    .fetch_optional(&mut **tx).await?;
    if let Some(reason) = invalid {
        return Err(Incompatible(match reason.as_str() {
            "unverified-identity" => "unverified-identity",
            "unreviewed-session" => "unreviewed-session",
            "unreviewed-listing-terms" => "unreviewed-listing-terms",
            "unknown-predecessor" => "unknown-predecessor",
            _ => "conflicting-history",
        })
        .into());
    }
    sqlx::query(&format!("INSERT INTO source.evidence(artifact_id,locator,basis,method_ref)
        SELECT $2,$3||':'||i.trading_date,'derived','upstox-daily-v3' FROM {INPUT_DAILY} ON CONFLICT DO NOTHING"))
        .bind(Json(rows)).bind(proof.artifact_id).bind(&proof.instrument_key).execute(&mut **tx).await?;
    let inserted = sqlx::query(&format!("WITH existing AS MATERIALIZED (
         SELECT DISTINCT ON (trading_date) trading_date,edition FROM history_slice.eod_bar
         WHERE route_id=$2 AND trading_date BETWEEN $6 AND $7 ORDER BY trading_date,edition DESC)
        INSERT INTO history_slice.eod_bar
        (route_id,trading_date,predecessor,open,high,low,close,volume,evidence_id,permission_id)
        SELECT $2,i.trading_date,b.edition,i.open,i.high,i.low,i.close,i.volume,e.id,$4 FROM {INPUT_DAILY}
        JOIN source.evidence e ON e.artifact_id=$3 AND e.locator=$5||':'||i.trading_date
          AND e.basis='derived' AND e.method_ref='upstox-daily-v3'
        LEFT JOIN existing b ON b.trading_date=i.trading_date WHERE $8 OR b.trading_date IS NULL
        ORDER BY i.trading_date"))
        .bind(Json(rows)).bind(route.id).bind(proof.artifact_id).bind(proof.permission_id)
        .bind(&proof.instrument_key).bind(first).bind(last).bind(replacement).execute(&mut **tx).await?.rows_affected();
    sqlx::query(&format!(
        "WITH existing AS MATERIALIZED (
        SELECT DISTINCT ON (trading_date) trading_date,edition FROM history_slice.eod_bar
           WHERE route_id=$2 AND trading_date BETWEEN $5 AND $6 ORDER BY trading_date,edition DESC)
        INSERT INTO history_slice.eod_receipt(route_id,trading_date,evidence_id,edition)
        SELECT $2,i.trading_date,e.id,b.edition FROM {INPUT_DAILY}
        JOIN source.evidence e ON e.artifact_id=$3 AND e.locator=$4||':'||i.trading_date
          AND e.basis='derived' AND e.method_ref='upstox-daily-v3'
        JOIN existing b ON b.trading_date=i.trading_date ON CONFLICT DO NOTHING"
    ))
    .bind(Json(rows))
    .bind(route.id)
    .bind(proof.artifact_id)
    .bind(&proof.instrument_key)
    .bind(first)
    .bind(last)
    .execute(&mut **tx)
    .await?;
    Ok(inserted)
}
