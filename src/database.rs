use std::collections::HashMap;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgConnection};
use uuid::Uuid;

use crate::{
    catalog::Request,
    input::{Archived, Reject},
};

#[derive(Clone, Debug, FromRow)]
pub(crate) struct Scope {
    pub dataset: Uuid,
    pub crosswalk: Uuid,
    pub venue: Uuid,
    pub market_date: chrono::NaiveDate,
    pub sync_controls: bool,
}

pub(crate) async fn scope(db: &mut PgConnection, request: &Request) -> Result<Scope> {
    sqlx::query_as(
        "SELECT d.id AS dataset, c.id AS crosswalk, s.venue_id AS venue,
                ($8::timestamptz AT TIME ZONE cal.timezone_name)::date AS market_date,
                to_regclass('source.catalog_sync_policy') IS NOT NULL AS sync_controls
         FROM source.provider p JOIN source.dataset d ON d.provider_id=p.id AND d.code=$2
         JOIN reference.segment s ON s.id=$4
         JOIN reference.trading_calendar cal ON cal.id=s.calendar_id
         JOIN reference.venue v ON v.id=s.venue_id AND v.code=$7
         JOIN instrument.identifier_namespace n ON n.id=$5 AND n.authority_id=p.id
              AND n.standard='symbol_series' AND n.scope_kind='segment' AND n.target_kind='listing'
         JOIN instrument.issuer_registry r ON r.id=$6
         JOIN source.dataset c ON c.provider_id=r.authority_id AND c.code=$3
         WHERE p.code=$1 AND d.id <> c.id",
    )
    .bind(request.source.code())
    .bind(&request.dataset)
    .bind(&request.crosswalk_dataset)
    .bind(request.segment)
    .bind(request.symbol_namespace)
    .bind(request.issuer_registry)
    .bind(match request.source {
        crate::input::Source::Nse => "NSE",
        crate::input::Source::Bse => "BSE",
        crate::input::Source::FixtureNse => "FIXTURE-XA",
        crate::input::Source::FixtureBse => "FIXTURE-XB",
    })
    .bind(request.effective_at.to_utc())
    .fetch_optional(db)
    .await?
    .context("no approved dataset, issuer registry, segment and symbol namespace configuration")
}

pub(crate) async fn authorize(db: &mut PgConnection, scope: &Scope) -> Result<()> {
    let allowed: bool = sqlx::query_scalar(
        "SELECT count(*) = 6 AND coalesce(bool_and(decision = 'allow'), false)
         FROM source.dataset_permission
         WHERE dataset_id IN ($1,$2) AND use_code IN ('ingest','retain','publish')
           AND scope_code='internal' AND upper_inf(recorded_during)
           AND effective_during @> statement_timestamp()",
    )
    .bind(scope.dataset)
    .bind(scope.crosswalk)
    .fetch_one(db)
    .await?;
    ensure!(
        allowed,
        "publication requires current internal ingest, retain and publish grants for both datasets"
    );
    Ok(())
}

#[derive(FromRow)]
pub(crate) struct Checkpoint {
    pub last_run_id: Uuid,
    pub effective_at: Option<DateTime<Utc>>,
    pub segment_id: Option<Uuid>,
    pub symbol_namespace_id: Option<Uuid>,
    pub issuer_registry_id: Option<Uuid>,
    pub format: Option<String>,
}

pub(crate) async fn checkpoint(db: &mut PgConnection, dataset: Uuid) -> Result<Option<Checkpoint>> {
    Ok(sqlx::query_as(
        "SELECT c.last_run_id, m.effective_at, m.segment_id, m.symbol_namespace_id, m.issuer_registry_id,
                a.format_version::text AS format
         FROM ops.checkpoint c LEFT JOIN ops.equity_import_manifest m ON m.run_id=c.last_run_id
         LEFT JOIN ops.publication_batch b ON b.publication_version=c.publication_version
         LEFT JOIN source.artifact a ON a.id=b.artifact_id
         WHERE c.dataset_id=$1 AND c.stream_code='equity'",
    ).bind(dataset).fetch_optional(db).await?)
}

pub(crate) async fn register_artifact(
    db: &mut PgConnection,
    dataset: Uuid,
    format: &str,
    revision: &str,
    source_published_at: Option<DateTime<Utc>>,
    artifact: &Archived,
) -> Result<Uuid> {
    sqlx::query(
        "INSERT INTO source.artifact (dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,
                source_published_at,captured_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,clock_timestamp()) ON CONFLICT DO NOTHING",
    ).bind(dataset).bind(format).bind(artifact.sha256.as_slice()).bind(revision)
        .bind(&artifact.path).bind(artifact.bytes).bind(source_published_at).execute(&mut *db).await?;
    let (id, existing_date): (Uuid, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT id,source_published_at FROM source.artifact WHERE dataset_id=$1 AND format_version=$2
             AND sha256=$3 AND source_revision=$4",
    ).bind(dataset).bind(format).bind(artifact.sha256.as_slice()).bind(revision).fetch_one(db).await?;
    ensure!(
        existing_date == source_published_at,
        "source publication time conflicts with existing artifact metadata"
    );
    Ok(id)
}

pub(crate) const BATCH: usize = 2_000;

pub(crate) async fn evidence(
    db: &mut PgConnection,
    artifact: Uuid,
    lines: impl Iterator<Item = u64>,
) -> Result<HashMap<u64, Uuid>> {
    row_evidence(db, artifact, "csv:", lines).await
}

pub(crate) async fn row_evidence(
    db: &mut PgConnection,
    artifact: Uuid,
    prefix: &str,
    lines: impl Iterator<Item = u64>,
) -> Result<HashMap<u64, Uuid>> {
    let mut lines: Vec<_> = lines.collect();
    lines.sort_unstable();
    lines.dedup();
    let mut ids = HashMap::with_capacity(lines.len());
    for chunk in lines.chunks(BATCH) {
        let keys: Vec<_> = chunk.iter().map(|line| format!("{prefix}{line}")).collect();
        let inserted: Vec<(String, Uuid)> = sqlx::query_as(
            "INSERT INTO source.evidence (artifact_id,locator,basis)
             SELECT $1, locator, 'observed' FROM unnest($2::text[]) AS x(locator)
             ON CONFLICT DO NOTHING RETURNING locator,id",
        )
        .bind(artifact)
        .bind(&keys)
        .fetch_all(&mut *db)
        .await?;
        let resolved: Vec<(String, Uuid)> = if inserted.len() == chunk.len() {
            inserted
        } else {
            sqlx::query_as(
                "SELECT locator,id FROM source.evidence
                 WHERE artifact_id=$1 AND locator=ANY($2) AND basis='observed'",
            )
            .bind(artifact)
            .bind(&keys)
            .fetch_all(&mut *db)
            .await?
        };
        ensure!(
            resolved.len() == chunk.len(),
            "incomplete artifact evidence"
        );
        for (locator, id) in resolved {
            ids.insert(
                locator
                    .strip_prefix(prefix)
                    .context("unexpected evidence locator")?
                    .parse()?,
                id,
            );
        }
    }
    Ok(ids)
}

pub(crate) async fn reject_run(
    db: &mut PgConnection,
    run: Uuid,
    rejects: &[Reject],
    reason: &'static str,
) -> Result<()> {
    let mut tx = db.begin().await?;
    for chunk in rejects.chunks(BATCH) {
        sqlx::query(
            "INSERT INTO ops.rejected_record (run_id,locator,reason_code,detail)
             SELECT $1,'csv:' || r.line,r.code,r.detail
             FROM jsonb_to_recordset($2) AS r(line bigint,code text,detail text)
             ON CONFLICT DO NOTHING",
        )
        .bind(run)
        .bind(sqlx::types::Json(chunk))
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(
        "INSERT INTO ops.quality_issue (run_id,issue_code,severity,detail) VALUES ($1,$2,'error','Publication rolled back or was rejected')",
    ).bind(run).bind(reason).execute(&mut *tx).await?;
    sqlx::query("SELECT ops.fail_ingestion_run($1)")
        .bind(run)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

use sqlx::Connection;
