use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, FixedOffset, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection};
use uuid::Uuid;

use crate::{
    catalog::{self, Request, Summary},
    database,
    input::{Format, Input, Reject, Source},
};

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SnapshotKind {
    Full,
    Partial,
    Incremental,
    Event,
}

impl SnapshotKind {
    fn code(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Partial => "partial",
            Self::Incremental => "incremental",
            Self::Event => "event",
        }
    }
}

pub struct Snapshot {
    pub kind: SnapshotKind,
    pub sha256: [u8; 32],
    pub crosswalk_sha256: [u8; 32],
    pub observed_at: DateTime<FixedOffset>,
    pub acquired_at: DateTime<FixedOffset>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Controls {
    pub enabled: bool,
    pub suspended: bool,
    pub minimum_full_rows: i64,
    pub maximum_drop_percent: i16,
    pub maximum_inactive_rows: i64,
}

#[derive(sqlx::FromRow, Serialize)]
pub struct AttemptStatus {
    pub id: Uuid,
    pub source_revision: String,
    pub snapshot_kind: String,
    pub sha256: String,
    pub observed_at: DateTime<chrono::Utc>,
    pub acquired_at: DateTime<chrono::Utc>,
    pub recorded_at: DateTime<chrono::Utc>,
    pub status: String,
    pub failure: Option<String>,
    pub run_id: Option<Uuid>,
    pub candidate_rows: Option<i64>,
    pub publication_version: Option<i64>,
}

#[derive(sqlx::FromRow)]
struct Policy {
    enabled: bool,
    suspended: bool,
    generation: i64,
    minimum_full_rows: i64,
    maximum_drop_percent: i16,
    maximum_inactive_rows: i64,
}

pub(crate) struct Attempt<'a> {
    id: Uuid,
    generation: i64,
    snapshot: &'a Snapshot,
    acquisition_generation: Option<i64>,
}

pub async fn configure(db: &mut PgConnection, dataset: Uuid, controls: &Controls) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "INSERT INTO source.catalog_sync_policy AS p
             (dataset_id,enabled,suspended,minimum_full_rows,maximum_drop_percent,maximum_inactive_rows)
         VALUES ($1,$2,$3,$4,$5,$6)
         ON CONFLICT (dataset_id) DO UPDATE SET enabled=excluded.enabled,suspended=excluded.suspended,
             minimum_full_rows=excluded.minimum_full_rows,maximum_drop_percent=excluded.maximum_drop_percent,
             maximum_inactive_rows=excluded.maximum_inactive_rows,
             generation=p.generation+1,changed_at=clock_timestamp()
         RETURNING generation",
    )
    .bind(dataset)
    .bind(controls.enabled)
    .bind(controls.suspended)
    .bind(controls.minimum_full_rows)
    .bind(controls.maximum_drop_percent)
    .bind(controls.maximum_inactive_rows)
    .fetch_one(db)
    .await?)
}

pub async fn status(db: &mut PgConnection, dataset: Uuid) -> Result<Vec<AttemptStatus>> {
    Ok(sqlx::query_as(
        "SELECT id,source_revision::text,snapshot_kind,encode(expected_sha256,'hex') AS sha256,
                observed_at,acquired_at,recorded_at,status,failure,run_id,candidate_rows,publication_version
         FROM ops.catalog_sync_attempt WHERE dataset_id=$1 ORDER BY recorded_at DESC,id LIMIT 50",
    )
    .bind(dataset)
    .fetch_all(db)
    .await?)
}

#[derive(sqlx::FromRow, Serialize)]
pub struct Conflict {
    pub locator: String,
    pub code: String,
    pub detail: String,
}

pub async fn conflicts(db: &mut PgConnection, attempt: Uuid) -> Result<Vec<Conflict>> {
    Ok(sqlx::query_as(
        "SELECT r.locator,r.reason_code::text AS code,r.detail
         FROM ops.catalog_sync_attempt a JOIN ops.rejected_record r ON r.run_id=a.run_id
         WHERE a.id=$1 ORDER BY r.locator,r.reason_code LIMIT 100",
    )
    .bind(attempt)
    .fetch_all(db)
    .await?)
}

pub async fn abandon(db: &mut PgConnection, dataset: Uuid, attempt: Uuid) -> Result<()> {
    let mut tx = db.begin().await?;
    sqlx::query("SET LOCAL lock_timeout='15s'")
        .execute(&mut *tx)
        .await?;
    locked_policy(&mut tx, dataset)
        .await?
        .context("dataset is not configured")?;
    let run: Option<Uuid> = sqlx::query_scalar(
        "UPDATE ops.catalog_sync_attempt SET status='rejected',failure='abandoned-by-operator',
             finished_at=clock_timestamp() WHERE id=$1 AND dataset_id=$2 AND status='running'
         RETURNING run_id",
    )
    .bind(attempt)
    .bind(dataset)
    .fetch_optional(&mut *tx)
    .await?
    .context("attempt is missing or already completed")?;
    if let Some(run) = run {
        sqlx::query("SELECT ops.fail_ingestion_run(id) FROM ops.ingestion_run WHERE id=$1 AND status='running'")
            .bind(run).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct Receipt {
    pub attempt: Uuid,
    pub summary: Summary,
}

pub async fn run(db: &mut PgConnection, request: &Request, snapshot: &Snapshot) -> Result<Receipt> {
    run_checked(db, request, snapshot, None).await
}

/// Publish an explicitly reviewed interpretation of the current durable capture.
pub async fn run_acquired(
    db: &mut PgConnection,
    mut request: Request,
    mut snapshot: Snapshot,
    archive: &Path,
) -> Result<Receipt> {
    request.validate()?;
    let scope = database::scope(db, &request).await?;
    let (generation, acquired_at) =
        current_capture(db, scope.dataset, &snapshot.sha256, None).await?;
    request.file = archive
        .join(scope.dataset.to_string())
        .join(hex::encode(snapshot.sha256));
    snapshot.acquired_at = acquired_at.fixed_offset();
    run_checked(db, &request, &snapshot, Some(generation)).await
}

/// Explicit enrollment for positive current-state exchange snapshots. The
/// reviewed crosswalk has independent source rights and a pinned digest.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcquiredProfile {
    pub source: String,
    pub dataset: String,
    pub crosswalk_dataset: String,
    pub format: String,
    pub crosswalk: PathBuf,
    pub crosswalk_sha256: String,
    pub segment: Uuid,
    pub symbol_namespace: Uuid,
    pub issuer_registry: Uuid,
}

impl AcquiredProfile {
    pub async fn publish(
        &self,
        db: &mut PgConnection,
        config_directory: &Path,
        archive: &Path,
    ) -> Result<Option<Receipt>> {
        let source: Source =
            clap::ValueEnum::from_str(&self.source, false).map_err(anyhow::Error::msg)?;
        let format: Format =
            clap::ValueEnum::from_str(&self.format, false).map_err(anyhow::Error::msg)?;
        ensure!(
            format.exchange_snapshot() || source.fixture() && !format.history(),
            "only reviewed current-state exchange snapshots may be enrolled"
        );
        let mut crosswalk_sha256 = [0u8; 32];
        hex::decode_to_slice(&self.crosswalk_sha256, &mut crosswalk_sha256)
            .context("invalid crosswalk SHA-256")?;
        let mut request = Request {
            source,
            dataset: self.dataset.clone(),
            crosswalk_dataset: self.crosswalk_dataset.clone(),
            format,
            revision: "capture".to_owned(),
            source_published_at: None,
            effective_at: DateTime::<Utc>::UNIX_EPOCH.fixed_offset(),
            file: PathBuf::new(),
            crosswalk: config_directory.join(&self.crosswalk),
            archive: archive.to_owned(),
            segment: self.segment,
            symbol_namespace: self.symbol_namespace,
            issuer_registry: self.issuer_registry,
            corrects: None,
        };
        request.validate()?;
        let scope = database::scope(db, &request).await?;
        let capture: Option<(Vec<u8>,DateTime<Utc>,i64)> = sqlx::query_as("SELECT c.sha256,c.acquired_at,c.generation
            FROM ops.catalog_acquisition_checkpoint c JOIN source.catalog_acquisition_policy a USING(dataset_id)
            JOIN source.catalog_sync_policy p USING(dataset_id)
            WHERE c.dataset_id=$1 AND c.generation=a.generation AND a.enabled AND p.enabled AND NOT p.suspended
              AND c.sha256 IS NOT NULL AND c.last_verified_at + make_interval(secs=>a.freshness_seconds)>statement_timestamp()
              AND source.catalog_acquisition_allowed(c.dataset_id,a.input_kind)
              AND NOT EXISTS (SELECT FROM ops.catalog_sync_attempt t WHERE t.dataset_id=c.dataset_id
                  AND t.policy_generation=p.generation AND t.expected_sha256=c.sha256
                  AND t.expected_crosswalk_sha256=$2 AND t.acquired_at=c.acquired_at AND t.status<>'running')")
            .bind(scope.dataset).bind(crosswalk_sha256.as_slice()).fetch_optional(&mut *db).await?;
        let Some((digest, acquired, generation)) = capture else {
            return Ok(None);
        };
        let sha256: [u8; 32] = digest
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid current capture digest"))?;
        let day = acquired.fixed_offset();
        request.revision = format!(
            "capture-{}-{}-{}",
            acquired.timestamp_micros(),
            hex::encode(&sha256[..8]),
            hex::encode(&crosswalk_sha256[..8])
        );
        request.effective_at = day;
        request.file = archive
            .join(scope.dataset.to_string())
            .join(hex::encode(sha256));
        let snapshot = Snapshot {
            kind: SnapshotKind::Full,
            sha256,
            crosswalk_sha256,
            observed_at: day,
            acquired_at: day,
        };
        run_checked(db, &request, &snapshot, Some(generation))
            .await
            .map(Some)
    }
}

async fn current_capture(
    db: &mut PgConnection,
    dataset: Uuid,
    digest: &[u8; 32],
    generation: Option<i64>,
) -> Result<(i64, DateTime<chrono::Utc>)> {
    sqlx::query_as(
        "SELECT c.generation,c.acquired_at FROM ops.catalog_acquisition_checkpoint c
        JOIN source.catalog_acquisition_policy p USING (dataset_id)
        WHERE c.dataset_id=$1 AND c.sha256=$2 AND ($3::bigint IS NULL OR c.generation=$3)
          AND p.generation=c.generation AND p.enabled
          AND c.last_verified_at+make_interval(secs=>p.freshness_seconds)>clock_timestamp()
          AND source.catalog_acquisition_allowed(p.dataset_id,p.input_kind)
        FOR SHARE OF c",
    )
    .bind(dataset)
    .bind(digest.as_slice())
    .bind(generation)
    .fetch_optional(db)
    .await?
    .context("capture missing, superseded, stale or no longer permitted")
}

async fn run_checked(
    db: &mut PgConnection,
    request: &Request,
    snapshot: &Snapshot,
    acquisition_generation: Option<i64>,
) -> Result<Receipt> {
    request.validate()?;
    if !request.source.fixture() {
        ensure!(
            request.format.exchange_snapshot()
                == matches!(snapshot.kind, SnapshotKind::Full | SnapshotKind::Partial),
            "snapshot type does not match the approved source format"
        );
    }
    ensure!(
        snapshot.observed_at <= snapshot.acquired_at
            && [snapshot.observed_at, snapshot.acquired_at]
                .into_iter()
                .all(|time| time.timestamp_subsec_nanos().is_multiple_of(1_000)),
        "invalid source observation or acquisition time"
    );
    let mut tx = db.begin().await?;
    let scope = database::scope(&mut tx, request).await?;
    ensure!(
        scope.sync_controls,
        "install the catalogue synchronization migration first"
    );
    let policy = locked_policy(&mut tx, scope.dataset)
        .await?
        .context("dataset is not configured for synchronization")?;
    ensure_active(&policy)?;
    if acquisition_generation.is_some() {
        let (_, acquired) = current_capture(
            &mut tx,
            scope.dataset,
            &snapshot.sha256,
            acquisition_generation,
        )
        .await?;
        ensure!(
            acquired == snapshot.acquired_at,
            "capture changed during validation"
        );
    }
    authorize(&mut tx, &scope).await?;
    let id = sqlx::query_scalar(
        "INSERT INTO ops.catalog_sync_attempt (dataset_id,policy_generation,source_revision,format_version,
             snapshot_kind,expected_sha256,expected_crosswalk_sha256,effective_at,observed_at,acquired_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING id",
    )
    .bind(scope.dataset)
    .bind(policy.generation)
    .bind(&request.revision)
    .bind(request.format.code())
    .bind(snapshot.kind.code())
    .bind(snapshot.sha256.as_slice())
    .bind(snapshot.crosswalk_sha256.as_slice())
    .bind(request.effective_at.to_utc())
    .bind(snapshot.observed_at.to_utc())
    .bind(snapshot.acquired_at.to_utc())
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    let attempt = Attempt {
        id,
        generation: policy.generation,
        snapshot,
        acquisition_generation,
    };
    let prepared = match catalog::prepare_synchronized(db, request, &attempt).await {
        Ok(prepared) => prepared,
        Err(error) => {
            attempt.reject(db, None, "preparation-failed").await?;
            return Err(error.context(format!("synchronization attempt {id}")));
        }
    };
    // An uncertain commit stays discoverable by attempt ID. A new attempt can
    // safely replay the artifact using the canonical publication receipt.
    let summary = catalog::publish(db, prepared)
        .await
        .with_context(|| format!("synchronization attempt {id}"))?;
    Ok(Receipt {
        attempt: id,
        summary,
    })
}

async fn locked_policy(db: &mut PgConnection, dataset: Uuid) -> Result<Option<Policy>> {
    Ok(sqlx::query_as(
        "SELECT enabled,suspended,generation,minimum_full_rows,maximum_drop_percent,maximum_inactive_rows
         FROM source.lock_catalog_sync_policy($1)",
    )
    .bind(dataset)
    .fetch_optional(db)
    .await?)
}

pub(crate) async fn authorize(db: &mut PgConnection, scope: &database::Scope) -> Result<()> {
    let allowed: bool = sqlx::query_scalar("SELECT source.lock_catalog_sync_permissions($1,$2)")
        .bind(scope.dataset)
        .bind(scope.crosswalk)
        .fetch_one(db)
        .await?;
    ensure!(
        allowed,
        "synchronization requires current internal ingest, retain, publish and display grants for both datasets"
    );
    Ok(())
}

fn ensure_active(policy: &Policy) -> Result<()> {
    ensure!(policy.enabled, "catalogue synchronization is disabled");
    ensure!(!policy.suspended, "catalogue publication is suspended");
    Ok(())
}

pub(crate) async fn lock(
    db: &mut PgConnection,
    dataset: Uuid,
    attempt: Option<&Attempt<'_>>,
) -> Result<()> {
    let policy = locked_policy(db, dataset).await?;
    match (policy, attempt) {
        (None, None) => Ok(()),
        (Some(policy), Some(attempt)) => {
            ensure_active(&policy)?;
            ensure!(
                policy.generation == attempt.generation,
                "stale synchronization policy"
            );
            attempt.check_capture(db, dataset).await?;
            let running: Option<Uuid> = sqlx::query_scalar(
                "SELECT id FROM ops.catalog_sync_attempt WHERE id=$1 AND dataset_id=$2
                 AND policy_generation=$3 AND status='running'",
            )
            .bind(attempt.id)
            .bind(dataset)
            .bind(attempt.generation)
            .fetch_optional(db)
            .await?;
            ensure!(
                running.is_some(),
                "synchronization attempt is no longer current"
            );
            Ok(())
        }
        _ => anyhow::bail!("managed datasets require a configured synchronization attempt"),
    }
}

impl Attempt<'_> {
    pub(crate) fn coverage(&self, accepted: bool) -> &'static str {
        match (self.snapshot.kind, accepted) {
            (SnapshotKind::Partial, _) => "partial-retained",
            (_, false) => "validation-failed",
            (SnapshotKind::Full, true) => "validated-coverage",
            (SnapshotKind::Incremental | SnapshotKind::Event, true) => "validated-changes-only",
        }
    }

    pub(crate) async fn check_capture(&self, db: &mut PgConnection, dataset: Uuid) -> Result<()> {
        if self.acquisition_generation.is_some() {
            let (_, acquired) = current_capture(
                db,
                dataset,
                &self.snapshot.sha256,
                self.acquisition_generation,
            )
            .await?;
            ensure!(
                acquired == self.snapshot.acquired_at,
                "capture changed during publication"
            );
        }
        Ok(())
    }

    pub(crate) async fn validate_input(
        &self,
        db: &mut PgConnection,
        dataset: Uuid,
        input: &mut Input,
    ) -> Result<()> {
        ensure!(
            input.source.sha256 == self.snapshot.sha256,
            "source checksum mismatch"
        );
        ensure!(
            input.crosswalk.sha256 == self.snapshot.crosswalk_sha256,
            "crosswalk checksum mismatch"
        );
        let policy = locked_policy(db, dataset)
            .await?
            .context("missing synchronization policy")?;
        ensure_active(&policy)?;
        ensure!(
            policy.generation == self.generation,
            "stale synchronization policy"
        );
        let inactive = i64::try_from(
            input
                .records
                .iter()
                .filter(|r| r.status != "active")
                .count(),
        )?;
        let candidates = i64::try_from(input.records.len())?;
        if inactive > policy.maximum_inactive_rows {
            input.rejects.push(Reject::new(
                1,
                "mass-deactivation",
                "inactive records exceed the approved bound",
            ));
        }
        match self.snapshot.kind {
            SnapshotKind::Partial => input.rejects.push(Reject::new(
                1,
                "incomplete-snapshot",
                "partial snapshots are retained for review",
            )),
            SnapshotKind::Full => {
                let last: Option<i64> = sqlx::query_scalar(
                    "SELECT candidate_rows FROM ops.catalog_sync_attempt
                     WHERE dataset_id=$1 AND status='published' AND snapshot_kind='full'
                     ORDER BY publication_version DESC LIMIT 1",
                )
                .bind(dataset)
                .fetch_optional(db)
                .await?;
                let below_prior = last.is_some_and(|previous| {
                    i128::from(candidates) * 100
                        < i128::from(previous) * i128::from(100 - policy.maximum_drop_percent)
                });
                if candidates < policy.minimum_full_rows || below_prior {
                    input.rejects.push(Reject::new(
                        1,
                        "suspicious-snapshot-size",
                        "unique valid records are below the full-snapshot bound",
                    ));
                }
            }
            SnapshotKind::Incremental | SnapshotKind::Event => {}
        }
        Ok(())
    }

    pub(crate) async fn attach(
        &self,
        db: &mut PgConnection,
        run: Uuid,
        candidates: usize,
    ) -> Result<()> {
        let updated = sqlx::query(
            "UPDATE ops.catalog_sync_attempt SET run_id=$2,candidate_rows=$3
            WHERE id=$1 AND status='running' AND run_id IS NULL",
        )
        .bind(self.id)
        .bind(run)
        .bind(i64::try_from(candidates)?)
        .execute(db)
        .await?;
        ensure!(updated.rows_affected() == 1, "attempt was already prepared");
        Ok(())
    }

    pub(crate) async fn finish(
        &self,
        db: &mut PgConnection,
        status: &str,
        version: i64,
    ) -> Result<()> {
        let updated = sqlx::query(
            "UPDATE ops.catalog_sync_attempt SET status=$2,publication_version=$3,
            finished_at=clock_timestamp() WHERE id=$1 AND status='running'",
        )
        .bind(self.id)
        .bind(status)
        .bind(version)
        .execute(db)
        .await?;
        ensure!(
            updated.rows_affected() == 1,
            "attempt changed before publication"
        );
        Ok(())
    }

    pub(crate) async fn reject(
        &self,
        db: &mut PgConnection,
        run: Option<Uuid>,
        failure: &str,
    ) -> Result<()> {
        let updated = sqlx::query("UPDATE ops.catalog_sync_attempt SET status='rejected',failure=$3,
            finished_at=clock_timestamp() WHERE id=$1 AND status='running' AND run_id IS NOT DISTINCT FROM $2")
            .bind(self.id).bind(run).bind(failure).execute(db).await?;
        ensure!(
            updated.rows_affected() == 1,
            "attempt changed before rejection"
        );
        Ok(())
    }
}
