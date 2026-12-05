use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, Postgres, Transaction};
use uuid::Uuid;

use crate::{
    history::GrantUse,
    market_data::upstox::{BenchmarkDailyBar, BenchmarkDailyRequest},
};

use super::{DAILY_READ, Store, coefficient, grant};

#[derive(FromRow)]
pub struct Route {
    pub id: Uuid,
    pub calendar: Uuid,
    pub dataset: Uuid,
    pub provider: Uuid,
    pub price_scale: i16,
    pub timezone: String,
}

const ROUTES: &str = "SELECT r.id,r.calendar_id calendar,r.dataset_id dataset,
   d.provider_id provider,r.price_scale,c.timezone_name timezone
 FROM history_slice.upstox_benchmark_route r
 JOIN instrument.identifier_assignment a ON a.id=r.mapping_id AND a.instrument_id=r.instrument_id
 JOIN instrument.identifier_namespace n ON n.id=a.namespace_id AND n.target_kind='instrument'
 JOIN source.dataset d ON d.id=r.dataset_id AND d.provider_id=n.authority_id AND d.code='historical-daily-v3'
 JOIN source.provider p ON p.id=d.provider_id AND p.code='upstox'
 JOIN reference.trading_calendar c ON c.id=r.calendar_id AND c.timezone_name='Asia/Kolkata'
 JOIN reference.segment s ON s.id=a.scope_segment_id AND s.venue_id=a.scope_venue_id AND s.calendar_id=r.calendar_id
 JOIN reference.venue v ON v.id=s.venue_id AND starts_with(a.value,v.code||'_INDEX|')
 JOIN source.evidence evidence ON evidence.id=a.evidence_id
 JOIN source.artifact artifact ON artifact.id=evidence.artifact_id
 JOIN source.dataset mapping_source ON mapping_source.id=artifact.dataset_id AND mapping_source.provider_id=p.id
 WHERE a.listing_id IS NULL AND upper_inf(a.recorded_during)
   AND a.effective_during @> tstzrange(lower(r.valid_during)::timestamp AT TIME ZONE c.timezone_name,
          upper(r.valid_during)::timestamp AT TIME ZONE c.timezone_name,'[)')
   AND NOT instrument.identity_quarantined(r.instrument_id)";

const WRITE: &[GrantUse] = &[
    GrantUse::Receive,
    GrantUse::Process,
    GrantUse::PersistRaw,
    GrantUse::Retain,
];

impl Store {
    pub async fn benchmark_capture_admit(
        &self,
        scope: &str,
        id: Uuid,
        request: &BenchmarkDailyRequest<'_>,
    ) -> Result<Route> {
        request.url()?;
        let mut tx = self.db.begin().await?;
        let route = admit(&mut tx, scope, id, request).await?;
        tx.commit().await?;
        Ok(route)
    }

    pub async fn persist_benchmark(
        &self,
        scope: &str,
        id: Uuid,
        request: &BenchmarkDailyRequest<'_>,
        packet: &[u8],
        path: &std::path::Path,
        observed_at: DateTime<Utc>,
    ) -> Result<u64> {
        let bars = request.decode(packet)?;
        ensure!(
            !bars.is_empty(),
            "benchmark history returned no daily observations"
        );
        let mut tx = self.db.begin().await?;
        Self::lock(&mut tx, id).await?;
        let route = admit(&mut tx, scope, id, request).await?;
        let permission = grant(&mut tx, scope, route.dataset, WRITE)
            .await?
            .into_iter()
            .find(|(code, _)| code == "persist-raw")
            .context("benchmark storage permission missing")?
            .1;
        let actual = reqwest::Url::from_file_path(path)
            .map_err(|_| anyhow::anyhow!("invalid private benchmark capture path"))?;
        let revision = format!(
            "{}:{}:{}:{}",
            id, request.instrument_key, request.from, request.through
        );
        let digest = Sha256::digest(packet);
        let artifact: Uuid = sqlx::query_scalar("WITH added AS (
            INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
            VALUES($1,'upstox-benchmark-daily-v3',$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING RETURNING id
        ) SELECT id FROM added UNION ALL SELECT id FROM source.artifact WHERE dataset_id=$1 AND sha256=$2
            AND source_revision=$3 AND format_version='upstox-benchmark-daily-v3' LIMIT 1")
            .bind(route.dataset).bind(digest.as_slice()).bind(revision).bind(actual.as_str())
            .bind(packet.len() as i64).bind(observed_at).fetch_one(&mut *tx).await?;
        let mut inserted = 0;
        for bar in bars {
            for price in [&bar.open, &bar.high, &bar.low, &bar.close] {
                coefficient(price, route.price_scale)?;
            }
            let prior = sqlx::query_as::<_,(sqlx::types::BigDecimal,sqlx::types::BigDecimal,sqlx::types::BigDecimal,sqlx::types::BigDecimal,Option<i64>)>(
                "SELECT open,high,low,close,source_volume FROM history_slice.upstox_benchmark_daily WHERE route_id=$1 AND trading_date=$2")
                .bind(id).bind(bar.date).fetch_optional(&mut *tx).await?;
            if let Some(prior) = prior {
                ensure!(
                    prior == (bar.open, bar.high, bar.low, bar.close, bar.source_volume),
                    "benchmark response differs from the retained edition; requires correction review"
                );
                continue;
            }
            inserted += put(&mut tx, &route, bar, artifact, permission, observed_at).await?;
        }
        tx.commit().await?;
        Ok(inserted)
    }

    pub async fn benchmark_daily_page(
        &self,
        scope: &str,
        instrument: Uuid,
        before: Option<NaiveDate>,
    ) -> Result<Option<(Route, Vec<Value>, Option<NaiveDate>)>> {
        let mut tx = self.db.begin().await?;
        let route: Option<Route> = sqlx::query_as(&format!(
            "{ROUTES}
            AND r.instrument_id=$1 AND lower(r.valid_during)<=coalesce($2,current_date)
            AND EXISTS(SELECT FROM history_slice.upstox_benchmark_daily b WHERE b.route_id=r.id
                AND b.trading_date<=coalesce($2,current_date))
            ORDER BY lower(r.valid_during) DESC LIMIT 1"
        ))
        .bind(instrument)
        .bind(before)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(route) = route else {
            return Ok(None);
        };
        grant(&mut tx, scope, route.dataset, DAILY_READ).await?;
        ensure!(sqlx::query_scalar::<_,bool>(
            "SELECT NOT EXISTS (SELECT FROM instrument.benchmark b
               JOIN instrument.instrument i ON i.id=b.instrument_id
               JOIN source.evidence e ON e.id IN (i.evidence_id,b.evidence_id)
               JOIN source.artifact a ON a.id=e.artifact_id WHERE b.instrument_id=$1
                 AND NOT EXISTS(SELECT FROM source.dataset_permission p WHERE p.dataset_id=a.dataset_id
                   AND p.scope_code=$2 AND p.use_code='display' AND p.decision='allow'
                   AND p.effective_during @> statement_timestamp() AND upper_inf(p.recorded_during)))")
                  .bind(instrument).bind(scope).fetch_one(&mut *tx).await?, "benchmark identity display is unavailable");
        #[derive(FromRow)]
        struct Row {
            date: NaiveDate,
            start: DateTime<Utc>,
            end: DateTime<Utc>,
            open: sqlx::types::BigDecimal,
            high: sqlx::types::BigDecimal,
            low: sqlx::types::BigDecimal,
            close: sqlx::types::BigDecimal,
        }
        let raw: Vec<Row> = sqlx::query_as(
            "SELECT trading_date AS date,trading_date::timestamp AT TIME ZONE $3 AS start,
              (trading_date+1)::timestamp AT TIME ZONE $3 AS end,open,high,low,close
             FROM history_slice.upstox_benchmark_daily WHERE route_id=$1
               AND trading_date<=coalesce($2,current_date) ORDER BY trading_date DESC LIMIT 120",
        )
        .bind(route.id)
        .bind(before)
        .bind(&route.timezone)
        .fetch_all(&mut *tx)
        .await?;
        let previous = raw.last().and_then(|bar| bar.date.pred_opt());
        let next = if let Some(date) = previous {
            sqlx::query_scalar::<_,bool>(
                "SELECT EXISTS(SELECT FROM history_slice.upstox_benchmark_daily b JOIN history_slice.upstox_benchmark_route r
                 ON r.id=b.route_id WHERE r.instrument_id=$1 AND r.dataset_id=$2 AND b.trading_date<=$3)",
            ).bind(instrument).bind(route.dataset).bind(date).fetch_one(&mut *tx).await?.then_some(date)
        } else {
            None
        };
        let mut rows = Vec::with_capacity(raw.len());
        for bar in raw.into_iter().rev() {
            let exact = |value| coefficient(value, route.price_scale).map(|n| n.to_string());
            rows.push(json!({"start":bar.start,"edition":"1","revision":"1",
                "candle":{"end":bar.end,"trading_date":bar.date,"session":null,"clipped":false,"calendar_complete":true,
                    "open":exact(&bar.open)?,"high":exact(&bar.high)?,"low":exact(&bar.low)?,"close":exact(&bar.close)?,
                    "volume":null,"volume_complete":false,"phase":"Final",
                    "quality":{"complete":true,"corrected":false,"unresolved":false,"time":"Provider"}}}));
        }
        tx.commit().await?;
        Ok(Some((route, rows, next)))
    }
}

async fn admit(
    tx: &mut Transaction<'_, Postgres>,
    scope: &str,
    id: Uuid,
    request: &BenchmarkDailyRequest<'_>,
) -> Result<Route> {
    let route: Route = sqlx::query_as(&format!(
        "{ROUTES} AND r.id=$1 AND a.value=$2
        AND r.valid_during @> $3::date AND r.valid_during @> $4::date"
    ))
    .bind(id)
    .bind(request.instrument_key)
    .bind(request.from)
    .bind(request.through)
    .fetch_optional(&mut **tx)
    .await?
    .context("no matching dated Upstox benchmark route")?;
    grant(tx, scope, route.dataset, WRITE).await?;
    let schedule: bool = sqlx::query_scalar(
        "SELECT count(*)=$4 AND coalesce(bool_and(NOT d.allows_sessions OR coalesce((
            SELECT max(upper(s.session_during)) FROM reference.trading_session s WHERE s.day_id=d.id
          )<=statement_timestamp(),false)),false)
          FROM reference.trading_day d WHERE d.calendar_id=$1 AND upper_inf(d.recorded_during)
            AND d.trading_date BETWEEN $2 AND $3",
    )
    .bind(route.calendar)
    .bind(request.from)
    .bind(request.through)
    .bind((request.through - request.from).num_days() + 1)
    .fetch_one(&mut **tx)
    .await?;
    ensure!(
        schedule,
        "benchmark capture requires closed sessions and a complete reviewed calendar"
    );
    Ok(route)
}

async fn put(
    tx: &mut Transaction<'_, Postgres>,
    route: &Route,
    bar: BenchmarkDailyBar,
    artifact: Uuid,
    permission: Uuid,
    observed_at: DateTime<Utc>,
) -> Result<u64> {
    let evidence: Uuid = sqlx::query_scalar(
        "INSERT INTO source.evidence(artifact_id,locator,basis,method_ref)
         VALUES($1,$2,'derived','upstox-benchmark-daily-v3')
         RETURNING id",
    )
    .bind(artifact)
    .bind(bar.date.to_string())
    .fetch_one(&mut **tx)
    .await?;
    let count=sqlx::query("INSERT INTO history_slice.upstox_benchmark_daily
        (route_id,trading_date,open,high,low,close,source_volume,evidence_id,permission_id)
        SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9 FROM reference.trading_day d
         WHERE d.calendar_id=$10 AND d.trading_date=$2 AND upper_inf(d.recorded_during)
           AND d.allows_sessions AND (SELECT max(upper(s.session_during)) FROM reference.trading_session s
             WHERE s.day_id=d.id)<=$11")
        .bind(route.id).bind(bar.date).bind(bar.open).bind(bar.high).bind(bar.low).bind(bar.close)
        .bind(bar.source_volume).bind(evidence).bind(permission).bind(route.calendar)
        .bind(observed_at).execute(&mut **tx).await?.rows_affected();
    ensure!(
        count == 1,
        "benchmark candle lacks a completed reviewed session"
    );
    Ok(count)
}
