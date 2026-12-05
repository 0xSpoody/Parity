use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    time::Instant,
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, FixedOffset, Utc};
use serde::Serialize;
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use uuid::Uuid;

use crate::{
    catalog_sync::{self, Attempt},
    database::{self, Checkpoint, Scope},
    input::{self, Claim, Format, Input, Record, Reject, Source},
    reconcile,
};

pub struct Request {
    pub source: Source,
    pub dataset: String,
    pub crosswalk_dataset: String,
    pub format: Format,
    pub revision: String,
    pub source_published_at: Option<DateTime<FixedOffset>>,
    pub effective_at: DateTime<FixedOffset>,
    pub file: PathBuf,
    pub crosswalk: PathBuf,
    pub archive: PathBuf,
    pub segment: Uuid,
    pub symbol_namespace: Uuid,
    pub issuer_registry: Uuid,
    pub corrects: Option<[u8; 32]>,
}

impl Request {
    pub fn validate(&self) -> Result<()> {
        self.format.validate_source(self.source)?;
        ensure!(!self.format.history(), "NSE notices are audit-only");
        ensure!(
            input::code(&self.dataset) && input::code(&self.crosswalk_dataset),
            "invalid dataset code"
        );
        ensure!(input::code(&self.revision), "invalid source revision");
        ensure!(
            self.effective_at
                .timestamp_subsec_nanos()
                .is_multiple_of(1_000)
                && self
                    .source_published_at
                    .is_none_or(|t| t.timestamp_subsec_nanos().is_multiple_of(1_000)),
            "timestamps must have PostgreSQL microsecond precision"
        );
        Ok(())
    }
}

pub fn is_isolated_test(options: &PgConnectOptions) -> bool {
    options.get_host() == "127.0.0.1"
        && options.get_socket().is_none()
        && options
            .get_database()
            .and_then(|s| s.strip_prefix("parity_test_"))
            .is_some_and(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

#[derive(Debug, Serialize)]
pub struct Summary {
    pub outcome: &'static str,
    pub source: &'static str,
    pub format: &'static str,
    pub fixture_profile: bool,
    pub revision: String,
    pub sha256: String,
    pub crosswalk_sha256: String,
    pub source_rows: usize,
    pub candidates: usize,
    pub duplicate_rows: usize,
    pub accepted: usize,
    pub rejected: Vec<Reject>,
    pub failure: Option<String>,
    pub run: Option<Uuid>,
    pub publication_version: Option<i64>,
    pub new_listings: u64,
    pub changed_symbols: usize,
    pub changed_lifecycle: usize,
    pub parse_ms: f64,
    pub validation_ms: f64,
    pub prepare_ms: f64,
    pub publication_ms: f64,
    pub publication_begin_ms: f64,
    pub lock_held_ms: f64,
    pub evidence_ms: f64,
    pub resolution_ms: f64,
    pub listing_writes_ms: f64,
    pub state_reads_ms: f64,
    pub history_writes_ms: f64,
    pub finish_ms: f64,
}

impl Summary {
    fn from_input(source: Source, format: Format, revision: &str, input: &mut Input) -> Self {
        Self {
            outcome: "validated",
            source: source.code(),
            format: format.code(),
            fixture_profile: source.fixture(),
            revision: revision.into(),
            sha256: hex::encode(input.source.sha256),
            crosswalk_sha256: hex::encode(input.crosswalk.sha256),
            source_rows: input.source_rows,
            candidates: input.records.len(),
            duplicate_rows: input.duplicate_rows,
            accepted: 0,
            rejected: std::mem::take(&mut input.rejects),
            failure: None,
            run: None,
            publication_version: None,
            new_listings: 0,
            changed_symbols: 0,
            changed_lifecycle: 0,
            parse_ms: milliseconds(input.parse_time),
            validation_ms: milliseconds(input.validation_time),
            prepare_ms: 0.0,
            publication_ms: 0.0,
            publication_begin_ms: 0.0,
            lock_held_ms: 0.0,
            evidence_ms: 0.0,
            resolution_ms: 0.0,
            listing_writes_ms: 0.0,
            state_reads_ms: 0.0,
            history_writes_ms: 0.0,
            finish_ms: 0.0,
        }
    }
}

fn milliseconds(value: std::time::Duration) -> f64 {
    value.as_secs_f64() * 1000.0
}

pub fn dry_run(
    source: Source,
    format: Format,
    revision: &str,
    effective_at: DateTime<FixedOffset>,
    file: &Path,
    crosswalk: &Path,
) -> Result<Summary> {
    format.validate_source(source)?;
    ensure!(input::code(revision), "invalid source revision");
    let started = Instant::now();
    let mut input = input::load(file, crosswalk, format, effective_at.date_naive(), None)?;
    let mut summary = Summary::from_input(source, format, revision, &mut input);
    if !summary.rejected.is_empty() {
        summary.outcome = "rejected";
    }
    summary.prepare_ms = milliseconds(started.elapsed());
    Ok(summary)
}

pub struct Prepared<'a> {
    request: &'a Request,
    attempt: Option<&'a Attempt<'a>>,
    scope: Scope,
    checkpoint: Option<Checkpoint>,
    source_artifact: Uuid,
    crosswalk_artifact: Uuid,
    claims: Vec<Claim>,
    records: Vec<Record>,
    source_evidence: HashMap<u64, Uuid>,
    crosswalk_evidence: HashMap<u64, Uuid>,
    summary: Summary,
}

impl Prepared<'_> {
    pub fn run_id(&self) -> Uuid {
        self.summary.run.expect("prepared run has an ID")
    }
}

pub async fn prepare<'a>(db: &mut PgConnection, request: &'a Request) -> Result<Prepared<'a>> {
    prepare_internal(db, request, None).await
}

pub(crate) async fn prepare_synchronized<'a>(
    db: &mut PgConnection,
    request: &'a Request,
    attempt: &'a Attempt<'a>,
) -> Result<Prepared<'a>> {
    prepare_internal(db, request, Some(attempt)).await
}

async fn prepare_internal<'a>(
    db: &mut PgConnection,
    request: &'a Request,
    attempt: Option<&'a Attempt<'a>>,
) -> Result<Prepared<'a>> {
    request.validate()?;
    ensure!(
        request.source != Source::Bse || attempt.is_some(),
        "BSE cash publication requires the managed synchronization controls"
    );
    if request.source.fixture() {
        let isolated: bool = sqlx::query_scalar(
            "SELECT current_database() ~ '^parity_test_[0-9a-f]{32}$'
                AND coalesce(inet_client_addr() = '127.0.0.1'::inet AND inet_server_addr() = '127.0.0.1'::inet,false)",
        ).fetch_one(&mut *db).await?;
        ensure!(
            isolated,
            "synthetic publication requires a disposable loopback parity_test_<32 hex digits> database"
        );
    }
    let started = Instant::now();
    let scope = database::scope(db, request).await?;
    if attempt.is_some() {
        catalog_sync::authorize(db, &scope).await?;
    } else {
        database::authorize(db, &scope).await?;
    }
    if scope.sync_controls {
        catalog_sync::lock(db, scope.dataset, attempt).await?;
    }
    let checkpoint = database::checkpoint(db, scope.dataset).await?;
    let directory = request
        .archive
        .canonicalize()
        .context("open approved artifact directory")?;
    ensure!(directory.is_dir(), "artifact archive must be a directory");
    let mut input = input::load_with_limit(
        &request.file,
        &request.crosswalk,
        request.format,
        scope.market_date,
        Some(&directory),
        attempt.map(|_| 32 * 1024 * 1024),
    )?;
    if let Some(attempt) = attempt {
        attempt
            .validate_input(db, scope.dataset, &mut input)
            .await?;
    }
    let mut summary = Summary::from_input(
        request.source,
        request.format,
        &request.revision,
        &mut input,
    );
    let mut tx = db.begin().await?;
    if attempt.is_some() {
        catalog_sync::lock(&mut tx, scope.dataset, attempt).await?;
        catalog_sync::authorize(&mut tx, &scope).await?;
    } else {
        database::authorize(&mut tx, &scope).await?;
    }
    let crosswalk = input.crosswalk.archive(&directory)?;
    let source = input.source.archive(&directory)?;
    let source_artifact = database::register_artifact(
        &mut tx,
        scope.dataset,
        request.format.code(),
        &request.revision,
        request.source_published_at.map(|t| t.to_utc()),
        &source,
    )
    .await?;
    let crosswalk_artifact = database::register_artifact(
        &mut tx,
        scope.crosswalk,
        "verified-crosswalk-v1",
        &hex::encode(crosswalk.sha256),
        None,
        &crosswalk,
    )
    .await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run (dataset_id,artifact_id,importer_version)
         VALUES ($1,$2,'parity-equity-1b') RETURNING id",
    )
    .bind(scope.dataset)
    .bind(source_artifact)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO ops.equity_import_manifest
            (run_id,crosswalk_artifact_id,segment_id,symbol_namespace_id,issuer_registry_id,effective_at)
         VALUES ($1,$2,$3,$4,$5,$6)",
    ).bind(run).bind(crosswalk_artifact).bind(request.segment).bind(request.symbol_namespace)
        .bind(request.issuer_registry).bind(request.effective_at.to_utc()).execute(&mut *tx).await?;
    let known_artifact: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM ops.publication_batch WHERE artifact_id=$1)",
    )
    .bind(source_artifact)
    .fetch_one(&mut *tx)
    .await?;
    let staging = Instant::now();
    let (source_evidence, crosswalk_evidence) = if known_artifact || !summary.rejected.is_empty() {
        (HashMap::new(), HashMap::new())
    } else {
        (
            database::evidence(
                &mut tx,
                source_artifact,
                input.records.iter().map(|r| r.line),
            )
            .await?,
            database::evidence(
                &mut tx,
                crosswalk_artifact,
                input.records.iter().map(|r| input.claims[r.claim].line),
            )
            .await?,
        )
    };
    summary.evidence_ms = milliseconds(staging.elapsed());
    if let Some(attempt) = attempt {
        attempt.attach(&mut tx, run, summary.candidates).await?;
        let fingerprint_started = Instant::now();
        let normalized_sha256 = if summary.rejected.is_empty() {
            input.normalized_sha256()?
        } else {
            None
        };
        let fingerprint_ms = milliseconds(fingerprint_started.elapsed());
        let subjects: std::collections::HashSet<_> = input
            .records
            .iter()
            .map(|r| input.claims[r.claim].isin.as_str())
            .collect();
        crate::catalog_report::record(&mut tx,run,serde_json::json!({
            "received":summary.source_rows,"validated":summary.candidates,"duplicate_rows":summary.duplicate_rows,
            "matched_instruments":subjects.len(),"snapshot_completeness":attempt.coverage(summary.rejected.is_empty()),
            "normalized_sha256":normalized_sha256,"parse_ms":summary.parse_ms,
            "validation_ms":summary.validation_ms,"fingerprint_ms":fingerprint_ms
        })).await?;
    }
    tx.commit().await?;
    summary.run = Some(run);
    summary.prepare_ms = milliseconds(started.elapsed());
    Ok(Prepared {
        request,
        attempt,
        scope,
        checkpoint,
        source_artifact,
        crosswalk_artifact,
        claims: input.claims,
        records: input.records,
        source_evidence,
        crosswalk_evidence,
        summary,
    })
}

pub async fn publish(db: &mut PgConnection, mut prepared: Prepared<'_>) -> Result<Summary> {
    let run = prepared.run_id();
    if !prepared.summary.rejected.is_empty() {
        database::reject_run(db, run, &prepared.summary.rejected, "validation-failed").await?;
        if let Some(attempt) = prepared.attempt {
            attempt.reject(db, Some(run), "validation-failed").await?;
        }
        prepared.summary.outcome = "rejected";
        return Ok(prepared.summary);
    }
    let publication = Instant::now();
    let mut tx = db.begin().await?;
    let apply = apply(&mut tx, &mut prepared).await;
    match apply {
        Ok(locked) => {
            tx.commit().await.context(
                "commit outcome may be uncertain; check run and artifact receipt before retry",
            )?;
            prepared.summary.lock_held_ms = milliseconds(locked.elapsed());
        }
        Err(error) => {
            tx.rollback()
                .await
                .context("rollback publication; inspect the running attempt before retry")?;
            database::reject_run(db, run, &prepared.summary.rejected, "publication-failed").await?;
            if let Some(attempt) = prepared.attempt {
                attempt.reject(db, Some(run), "publication-failed").await?;
            }
            prepared.summary.outcome = "rejected";
            prepared.summary.failure = Some(error.to_string());
            prepared.summary.accepted = 0;
            prepared.summary.new_listings = 0;
            prepared.summary.changed_symbols = 0;
            prepared.summary.changed_lifecycle = 0;
            prepared.summary.publication_version = None;
        }
    }
    prepared.summary.publication_ms = milliseconds(publication.elapsed());
    Ok(prepared.summary)
}

async fn apply(db: &mut PgConnection, prepared: &mut Prepared<'_>) -> Result<Instant> {
    let request = prepared.request;
    sqlx::raw_sql("SET LOCAL lock_timeout='15s'; SET LOCAL statement_timeout='120s'")
        .execute(&mut *db)
        .await?;
    if prepared.scope.sync_controls {
        catalog_sync::lock(db, prepared.scope.dataset, prepared.attempt).await?;
    }
    let started = Instant::now();
    let (version, replay): (i64, bool) =
        sqlx::query_as("SELECT version,is_replay FROM ops.begin_publication($1)")
            .bind(prepared.run_id())
            .fetch_one(&mut *db)
            .await?;
    let locked = Instant::now();
    prepared.summary.publication_begin_ms = milliseconds(started.elapsed());
    if prepared.attempt.is_some() {
        catalog_sync::authorize(db, &prepared.scope).await?;
    } else {
        database::authorize(db, &prepared.scope).await?;
    }
    if replay {
        let matches: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT FROM ops.publication_batch b JOIN ops.equity_import_manifest m ON m.run_id=b.run_id
                WHERE b.publication_version=$1 AND m.crosswalk_artifact_id=$2 AND m.effective_at=$3
                  AND m.segment_id=$4 AND m.symbol_namespace_id=$5 AND m.issuer_registry_id=$6)",
        ).bind(version).bind(prepared.crosswalk_artifact).bind(request.effective_at.to_utc())
            .bind(request.segment).bind(request.symbol_namespace).bind(request.issuer_registry)
            .fetch_one(&mut *db).await?;
        ensure!(
            matches,
            "artifact was already published with a different interpretation or without a manifest"
        );
        prepared.summary.outcome = "replayed";
        prepared.summary.publication_version = Some(version);
        if let Some(attempt) = prepared.attempt {
            attempt.finish(db, "replayed", version).await?;
        }
        return Ok(locked);
    }

    let previous = prepared.checkpoint.as_ref().map(|c| c.last_run_id);
    let current = database::checkpoint(db, prepared.scope.dataset).await?;
    ensure!(
        current.as_ref().map(|c| c.last_run_id) == previous,
        "stale checkpoint; validate and reprepare"
    );
    check_revision(db, request, prepared).await?;
    let stats = reconcile::apply(
        db,
        request,
        &prepared.scope,
        reconcile::Batch {
            records: &prepared.records,
            claims: &prepared.claims,
            source_evidence: &prepared.source_evidence,
            crosswalk_evidence: &prepared.crosswalk_evidence,
        },
        &mut prepared.summary.rejected,
    )
    .await?;
    ensure!(
        prepared.summary.rejected.is_empty(),
        "catalog conflict; no canonical changes committed"
    );
    if let Some(attempt) = prepared.attempt {
        attempt.check_capture(db, prepared.scope.dataset).await?;
        catalog_sync::authorize(db, &prepared.scope).await?;
    } else {
        database::authorize(db, &prepared.scope).await?;
    }
    let accepted = prepared.records.len();
    let finish = Instant::now();
    let committed_version: i64 =
        sqlx::query_scalar("SELECT ops.finish_publication($1,'equity',$2,$3)")
            .bind(i64::try_from(accepted)?)
            .bind(request.effective_at.to_utc().to_rfc3339())
            .bind(previous)
            .fetch_one(&mut *db)
            .await?;
    ensure!(
        version == committed_version,
        "unexpected publication receipt version"
    );
    if let Some(attempt) = prepared.attempt {
        attempt.finish(db, "published", version).await?;
    }
    // Surface deferred integrity errors while the application can still take its rollback path.
    sqlx::query("SET CONSTRAINTS ALL IMMEDIATE")
        .execute(&mut *db)
        .await?;
    prepared.summary.finish_ms = milliseconds(finish.elapsed());
    prepared.summary.outcome = "published";
    prepared.summary.publication_version = Some(version);
    prepared.summary.accepted = accepted;
    prepared.summary.new_listings = stats.new_listings;
    prepared.summary.changed_symbols = stats.changed_symbols;
    prepared.summary.changed_lifecycle = stats.changed_lifecycle;
    prepared.summary.resolution_ms = milliseconds(stats.resolution);
    prepared.summary.listing_writes_ms = milliseconds(stats.listing_writes);
    prepared.summary.state_reads_ms = milliseconds(stats.state_reads);
    prepared.summary.history_writes_ms = milliseconds(stats.history_writes);
    Ok(locked)
}

async fn check_revision(
    db: &mut PgConnection,
    request: &Request,
    prepared: &Prepared<'_>,
) -> Result<()> {
    let committed_revision: Option<(Uuid, Vec<u8>, Option<DateTime<Utc>>)> = sqlx::query_as(
        "SELECT b.run_id,a.sha256,m.effective_at FROM source.artifact a
         JOIN ops.publication_batch b ON b.artifact_id=a.id
         LEFT JOIN ops.equity_import_manifest m ON m.run_id=b.run_id
         WHERE a.dataset_id=$1 AND a.format_version=$2 AND a.source_revision=$3 AND a.id<>$4
         ORDER BY b.publication_version DESC LIMIT 1",
    )
    .bind(prepared.scope.dataset)
    .bind(request.format.code())
    .bind(&request.revision)
    .bind(prepared.source_artifact)
    .fetch_optional(db)
    .await?;
    let effective = request.effective_at.to_utc();
    if let Some(previous) = &prepared.checkpoint {
        ensure!(
            previous.segment_id == Some(request.segment)
                && previous.symbol_namespace_id == Some(request.symbol_namespace)
                && previous.issuer_registry_id == Some(request.issuer_registry)
                && previous.format.as_deref() == Some(request.format.code()),
            "checkpoint scope or format changed; an operator must reconcile the stream"
        );
        let last_at = previous
            .effective_at
            .context("legacy checkpoint requires reconciliation")?;
        if effective <= last_at {
            ensure!(
                committed_revision
                    .as_ref()
                    .is_some_and(|(run, hash, recorded)| *run == previous.last_run_id
                        && Some(effective) == *recorded
                        && effective == last_at
                        && request
                            .corrects
                            .as_ref()
                            .is_some_and(|expected| expected.as_slice() == hash)),
                "effective time is not newer and no matching current-artifact correction was supplied"
            );
            return Ok(());
        }
    }
    if committed_revision.is_some() || request.corrects.is_some() {
        bail!(
            "conflicting source revision; correct the current artifact at its original effective time and supply its SHA-256"
        );
    }
    Ok(())
}
