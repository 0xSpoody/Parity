use std::{
    collections::{BTreeSet, HashMap},
    path::Path,
    time::Instant,
};

use anyhow::{Context as _, Result, ensure};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{Connection, FromRow, PgConnection, types::Json};
use uuid::Uuid;

use crate::database::{self, BATCH};

use super::{
    fixture::{self, Batch, Row},
    history::{MEMBERSHIP, METHODOLOGY},
};

#[derive(FromRow)]
pub(super) struct Scope {
    dataset: Uuid,
    administrator: Uuid,
}

#[derive(Debug, Serialize)]
pub struct Receipt {
    pub run: Uuid,
    pub outcome: &'static str,
    pub version: Option<i64>,
    pub accepted: usize,
    pub duplicates: usize,
    pub sha256: String,
    pub parse_ms: f64,
    pub underlying_resolution_ms: f64,
    pub resolution_ms: f64,
    pub lock_wait_ms: f64,
    pub lock_ms: f64,
    pub elapsed_ms: f64,
    pub stages: PublicationStages,
    pub error: Option<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct PublicationStages {
    preflight_ms: f64,
    archive_ms: f64,
    register_ms: f64,
    evidence_ms: f64,
    checkpoint_and_revision_ms: f64,
    benchmark_writes_ms: f64,
    finalize_version_ms: f64,
    deferred_checks_ms: f64,
    commit_ms: f64,
}

pub(super) struct Context {
    pub effective_at: DateTime<Utc>,
    pub(super) scope: Scope,
    pub(super) evidence: HashMap<u64, Uuid>,
}

#[derive(FromRow, PartialEq)]
struct Checkpoint {
    last_run_id: Uuid,
    cursor_value: String,
    source_revision: String,
    sha256: Vec<u8>,
}

#[derive(Debug)]
struct RecordLine(u64);

impl std::fmt::Display for RecordLine {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "fixture line {}", self.0)
    }
}

async fn checkpoint(db: &mut PgConnection, dataset: Uuid) -> Result<Option<Checkpoint>> {
    Ok(sqlx::query_as(
        "SELECT c.last_run_id,c.cursor_value,a.source_revision::text,a.sha256
         FROM ops.checkpoint c JOIN ops.publication_batch b ON b.publication_version=c.publication_version
         JOIN source.artifact a ON a.id=b.artifact_id WHERE c.dataset_id=$1 AND c.stream_code='reference-fixture'",
    ).bind(dataset).fetch_optional(db).await?)
}

async fn authorize(db: &mut PgConnection, dataset: Uuid) -> Result<()> {
    let allowed: bool = sqlx::query_scalar(
        "SELECT count(*)=3 AND coalesce(bool_and(decision='allow'),false) FROM source.dataset_permission
         WHERE dataset_id=$1 AND use_code IN ('ingest','retain','publish') AND scope_code='internal'
            AND upper_inf(recorded_during) AND effective_during @> statement_timestamp()",
    ).bind(dataset).fetch_one(db).await?;
    ensure!(allowed, "missing fixture-only internal grants");
    Ok(())
}

fn ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1_000.0
}

pub async fn publish_fixture(
    db: &mut PgConnection,
    file: &Path,
    archive: &Path,
) -> Result<Receipt> {
    let started = Instant::now();
    let isolated: bool = sqlx::query_scalar(
        "SELECT current_database() ~ '^parity_test_[0-9a-f]{32}$'
          AND coalesce(inet_client_addr()='127.0.0.1'::inet AND inet_server_addr()='127.0.0.1'::inet,false)",
    ).fetch_one(&mut *db).await?;
    ensure!(
        isolated,
        "reference fixtures require a fresh isolated loopback parity_test_<32 hex digits> database"
    );
    let scope: Scope = sqlx::query_as(
        "SELECT d.id AS dataset,i.id AS administrator
         FROM source.provider p JOIN source.dataset d ON d.provider_id=p.id AND d.code='reference-fixture'
         JOIN instrument.issuer i ON i.entity_key='reference-fixture-administrator'
         WHERE p.code='reference-fixture'",
    ).fetch_optional(&mut *db).await?.context("missing isolated reference fixture scope")?;
    authorize(db, scope.dataset).await?;
    let prior = checkpoint(db, scope.dataset).await?;
    let preflight_ms = ms(started);
    let file = file.to_path_buf();
    let archive = archive.to_path_buf();
    let (batch, artifact, archive_ms) = tokio::task::spawn_blocking(move || {
        let directory = archive
            .canonicalize()
            .context("open existing fixture archive directory")?;
        ensure!(directory.is_dir(), "fixture archive must be a directory");
        let mut batch = fixture::load(&file, Some(&directory))?;
        let archiving = Instant::now();
        let artifact = batch.artifact.archive(&directory)?;
        Ok::<_, anyhow::Error>((batch, artifact, ms(archiving)))
    })
    .await
    .context("fixture preparation task stopped")??;
    let registering = Instant::now();
    let artifact_id = database::register_artifact(
        db,
        scope.dataset,
        fixture::FORMAT,
        &batch.manifest.revision,
        None,
        &artifact,
    )
    .await?;
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
         VALUES ($1,$2,'reference-fixture-v1') RETURNING id",
    )
    .bind(scope.dataset)
    .bind(artifact_id)
    .fetch_one(&mut *db)
    .await?;
    let mut receipt = Receipt {
        run,
        outcome: "rejected",
        version: None,
        accepted: 0,
        duplicates: batch.duplicates,
        sha256: hex::encode(artifact.sha256),
        parse_ms: batch.elapsed_ms,
        underlying_resolution_ms: 0.0,
        resolution_ms: 0.0,
        lock_wait_ms: 0.0,
        lock_ms: 0.0,
        elapsed_ms: 0.0,
        stages: PublicationStages {
            preflight_ms,
            archive_ms,
            register_ms: ms(registering),
            ..PublicationStages::default()
        },
        error: None,
    };
    let building_evidence = Instant::now();
    let evidence = async {
        let published: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM ops.publication_batch WHERE artifact_id=$1)",
        )
        .bind(artifact_id)
        .fetch_one(&mut *db)
        .await?;
        if published {
            return Ok::<_, anyhow::Error>(HashMap::new());
        }
        database::row_evidence(
            db,
            artifact_id,
            "jsonl:",
            batch
                .indexes
                .iter()
                .map(|r| r.line)
                .chain(batch.members.iter().map(|r| r.line)),
        )
        .await
    }
    .await;
    let evidence = match evidence {
        Ok(evidence) => evidence,
        Err(error) => {
            database::reject_run(db, run, &[], "reference-evidence-failed").await?;
            return Err(error);
        }
    };
    receipt.stages.evidence_ms = ms(building_evidence);
    let context = Context {
        effective_at: batch.manifest.effective_at,
        scope,
        evidence,
    };
    let mut tx = db.begin().await?;
    let mut locked = None;
    let result = apply(
        &mut tx,
        &context,
        &batch,
        prior.as_ref(),
        &mut receipt,
        &mut locked,
    )
    .await;
    match result {
        Ok(()) => {
            let committing = Instant::now();
            tx.commit().await?;
            receipt.stages.commit_ms = ms(committing);
        }
        Err(error) => {
            tx.rollback().await?;
            receipt.lock_ms = locked.map_or(0.0, ms);
            let detail = format!("{error:#}");
            let locator = error
                .downcast_ref::<RecordLine>()
                .map_or_else(|| "artifact".to_owned(), |line| format!("jsonl:{}", line.0));
            let mut failed = db.begin().await?;
            sqlx::query(
                "INSERT INTO ops.rejected_record(run_id,locator,reason_code,detail)
                 VALUES ($1,$2,'reference-conflict',$3)",
            )
            .bind(run)
            .bind(locator)
            .bind(&detail)
            .execute(&mut *failed)
            .await?;
            sqlx::query("SELECT ops.fail_ingestion_run($1)")
                .bind(run)
                .execute(&mut *failed)
                .await?;
            failed.commit().await?;
            receipt.error = Some(detail);
        }
    }
    if receipt.error.is_none() {
        receipt.lock_ms = locked.map_or(0.0, ms);
    }
    receipt.elapsed_ms = ms(started);
    Ok(receipt)
}

async fn apply(
    db: &mut PgConnection,
    ctx: &Context,
    batch: &Batch,
    prior: Option<&Checkpoint>,
    receipt: &mut Receipt,
    locked: &mut Option<Instant>,
) -> Result<()> {
    // Bulk reference writes can legitimately hold the shared catalog lock longer than cash files.
    sqlx::raw_sql("SET LOCAL lock_timeout='120s'; SET LOCAL statement_timeout='300s'")
        .execute(&mut *db)
        .await?;
    let waiting = Instant::now();
    let (version, replay): (i64, bool) =
        sqlx::query_as("SELECT version,is_replay FROM ops.begin_publication($1)")
            .bind(receipt.run)
            .fetch_one(&mut *db)
            .await?;
    *locked = Some(Instant::now());
    receipt.lock_wait_ms = ms(waiting);
    let validating = Instant::now();
    let dataset = ctx.scope.dataset;
    authorize(db, dataset).await?;
    if replay {
        receipt.stages.checkpoint_and_revision_ms = ms(validating);
        receipt.version = Some(version);
        receipt.outcome = "replayed";
        return Ok(());
    }
    ensure!(
        checkpoint(db, dataset).await?.as_ref() == prior,
        "stale reference checkpoint; reprepare"
    );
    let manifest = &batch.manifest;
    let revision_seen: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM ops.publication_batch b JOIN source.artifact a ON a.id=b.artifact_id
            WHERE a.dataset_id=$1 AND a.source_revision=$2)",
    ).bind(dataset).bind(&manifest.revision).fetch_one(&mut *db).await?;
    if let Some(hash) = &manifest.corrects {
        ensure!(
            prior.is_some_and(|p| p.source_revision == manifest.revision
                && p.cursor_value == ctx.effective_at.to_rfc3339()
                && *hash == hex::encode(&p.sha256)),
            "correction must reference the current artifact hash, revision and effective instant"
        );
    } else {
        ensure!(
            !revision_seen,
            "conflicting source revision without a matching correction"
        );
        if let Some(p) = prior {
            ensure!(
                ctx.effective_at > p.cursor_value.parse::<DateTime<Utc>>()?,
                "non-advancing effective instant"
            );
        }
    }

    receipt.stages.checkpoint_and_revision_ms = ms(validating);
    let resolving = Instant::now();
    let resolved = resolve(db, ctx, batch).await?;
    receipt.resolution_ms = ms(resolving);
    receipt.underlying_resolution_ms = resolved.underlying_resolution_ms;
    let writing_indexes = Instant::now();
    write_indexes(db, ctx, batch, &resolved).await?;
    receipt.stages.benchmark_writes_ms = ms(writing_indexes);
    let finalizing = Instant::now();
    authorize(db, dataset).await?;
    let committed: i64 =
        sqlx::query_scalar("SELECT ops.finish_publication($1,'reference-fixture',$2,$3)")
            .bind(i64::try_from(batch.unique())?)
            .bind(ctx.effective_at.to_rfc3339())
            .bind(prior.map(|p| p.last_run_id))
            .fetch_one(&mut *db)
            .await?;
    ensure!(
        committed == version,
        "unexpected reference publication version"
    );
    receipt.stages.finalize_version_ms = ms(finalizing);
    let checking = Instant::now();
    sqlx::query("SET CONSTRAINTS ALL IMMEDIATE")
        .execute(db)
        .await?;
    receipt.stages.deferred_checks_ms = ms(checking);
    receipt.accepted = batch.unique();
    receipt.version = Some(version);
    receipt.outcome = "published";
    Ok(())
}

struct Resolved<'a> {
    indexes: HashMap<&'a str, (Uuid, bool)>,
    equities: HashMap<String, Uuid>,
    underlying_resolution_ms: f64,
}

impl Resolved<'_> {
    fn constituent(&self, key: &str, line: u64) -> Result<Uuid> {
        if let Some(index) = key.strip_prefix("index:") {
            return self
                .indexes
                .get(index)
                .map(|(id, _)| *id)
                .with_context(|| format!("unresolved benchmark {index}"))
                .with_context(|| RecordLine(line));
        }
        let isin = key
            .strip_prefix("isin:")
            .context("invalid constituent key")?;
        self.equities
            .get(isin)
            .copied()
            .with_context(|| format!("unresolved equity ISIN {isin}"))
            .with_context(|| RecordLine(line))
    }
}

async fn resolve<'a>(
    db: &mut PgConnection,
    ctx: &Context,
    batch: &'a Batch,
) -> Result<Resolved<'a>> {
    let started = Instant::now();
    let members = batch.members.iter().map(|r| r.value.member.as_str());
    let mut index_keys: BTreeSet<_> = batch
        .indexes
        .iter()
        .map(|r| r.value.key.as_str())
        .chain(batch.members.iter().map(|r| r.value.benchmark.as_str()))
        .collect();
    let mut isins = BTreeSet::new();
    for key in members {
        if let Some(index) = key.strip_prefix("index:") {
            index_keys.insert(index);
        } else if let Some(isin) = key.strip_prefix("isin:") {
            isins.insert(isin);
        }
    }
    let mut indexes = HashMap::with_capacity(index_keys.len());
    let index_keys = index_keys.into_iter().collect::<Vec<_>>();
    let isins = isins.into_iter().collect::<Vec<_>>();
    for chunk in index_keys.chunks(BATCH) {
        let existing: Vec<(String, Uuid)> = sqlx::query_as(
            "SELECT benchmark_key::text,instrument_id FROM instrument.benchmark
             WHERE administrator_id=$1 AND benchmark_key=ANY($2::text[])",
        )
        .bind(ctx.scope.administrator)
        .bind(chunk)
        .fetch_all(&mut *db)
        .await?;
        let existing: HashMap<_, _> = existing.into_iter().collect();
        for key in chunk {
            if let Some(id) = existing.get(*key) {
                indexes.insert(*key, (*id, false));
            }
        }
    }
    for index in &batch.indexes {
        indexes
            .entry(index.value.key.as_str())
            .or_insert_with(|| (Uuid::new_v4(), true));
    }
    let mut equities = HashMap::with_capacity(isins.len());
    for chunk in isins.chunks(BATCH) {
        let existing: Vec<(String, Uuid)> = sqlx::query_as(
            "SELECT a.value,a.instrument_id FROM instrument.identifier_assignment a
             JOIN instrument.instrument i ON i.id=a.instrument_id AND i.kind='equity'
             WHERE a.standard='isin' AND a.value=ANY($1::text[]) AND upper_inf(a.recorded_during)
                AND a.effective_during @> $2::timestamptz",
        )
        .bind(chunk)
        .bind(ctx.effective_at)
        .fetch_all(&mut *db)
        .await?;
        for (isin, id) in existing {
            ensure!(
                equities.insert(isin, id).is_none(),
                "ambiguous canonical ISIN"
            );
        }
    }

    let resolved = Resolved {
        indexes,
        equities,
        underlying_resolution_ms: ms(started),
    };
    for row in &batch.members {
        ensure!(
            resolved.indexes.contains_key(row.value.benchmark.as_str()),
            "line {}: unresolved constituent benchmark",
            row.line
        );
        resolved.constituent(&row.value.member, row.line)?;
    }
    Ok(resolved)
}

async fn write_indexes(
    db: &mut PgConnection,
    ctx: &Context,
    batch: &Batch,
    resolved: &Resolved<'_>,
) -> Result<()> {
    #[derive(Serialize)]
    struct IndexFact<'a> {
        benchmark_id: Uuid,
        evidence_id: Uuid,
        #[serde(flatten)]
        row: &'a Row<fixture::Index>,
    }
    for chunk in batch.indexes.chunks(BATCH) {
        let rows: Vec<_> = chunk
            .iter()
            .map(|row| IndexFact {
                benchmark_id: resolved.indexes[row.value.key.as_str()].0,
                evidence_id: ctx.evidence[&row.line],
                row,
            })
            .collect();
        let new: Vec<_> = rows
            .iter()
            .filter(|fact| resolved.indexes[fact.row.value.key.as_str()].1)
            .collect();
        if !new.is_empty() {
            sqlx::query(
                "INSERT INTO instrument.instrument(id,kind,display_name,evidence_id)
                 SELECT benchmark_id,'benchmark',name,evidence_id FROM jsonb_to_recordset($1)
                    AS j(benchmark_id uuid,name text,evidence_id uuid)",
            )
            .bind(Json(&new))
            .execute(&mut *db)
            .await?;
            sqlx::query(
                "INSERT INTO instrument.benchmark(instrument_id,administrator_id,benchmark_key,evidence_id)
                 SELECT benchmark_id,$2,key,evidence_id FROM jsonb_to_recordset($1)
                    AS j(benchmark_id uuid,key text,evidence_id uuid)",
            ).bind(Json(&new)).bind(ctx.scope.administrator).execute(&mut *db).await?;
        }
        METHODOLOGY.apply(db, ctx.effective_at, &rows).await?;
    }
    #[derive(Serialize)]
    struct MemberFact<'a> {
        benchmark_id: Uuid,
        member_id: Uuid,
        evidence_id: Uuid,
        #[serde(flatten)]
        row: &'a Row<fixture::Member>,
    }
    let rows = batch
        .members
        .iter()
        .map(|row| {
            Ok(MemberFact {
                benchmark_id: resolved.indexes[row.value.benchmark.as_str()].0,
                member_id: resolved.constituent(&row.value.member, row.line)?,
                evidence_id: ctx.evidence[&row.line],
                row,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    // A membership graph should be checked after all superseded edges are closed.
    for chunk in rows.chunks(BATCH) {
        MEMBERSHIP.close(db, ctx.effective_at, &chunk).await?;
    }
    for chunk in rows.chunks(BATCH) {
        MEMBERSHIP.insert(db, ctx.effective_at, &chunk).await?;
    }
    Ok(())
}
