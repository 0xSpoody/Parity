//! Scheduled capture of permitted source artifacts. Publication has independent gates.

mod endpoints;
mod transport;

use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use futures_util::{StreamExt, stream};
use reqwest::{Client, Url};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgConnection, PgPool};
use uuid::Uuid;

use transport::{Failure, Received};

pub fn init_tracing() {
    use tracing_subscriber::filter::{LevelFilter, Targets};
    use tracing_subscriber::prelude::*;

    let level = if std::env::var_os("PARITY_TRACE_ACQUISITION").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        LevelFilter::INFO
    } else {
        LevelFilter::WARN
    };
    let targets = Targets::new()
        .with_target("parity_db::catalog_acquisition", level)
        .with_target("parity_db::history::eod", level)
        .with_target("parity_gateway::development", level)
        .with_target("parity_gateway::provider_history", level)
        .with_target("parity_ingest::sync_cli", level);
    let _ = tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_filter(targets),
        )
        .try_init();
}

#[derive(FromRow)]
pub(crate) struct VerifiedCapture {
    pub digest: Vec<u8>,
    pub acquired_at: DateTime<Utc>,
    pub generation: i64,
    pub byte_size: i64,
}

impl VerifiedCapture {
    pub async fn receipted(
        &self,
        db: &mut PgConnection,
        dataset: Uuid,
        stream: &str,
    ) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM ops.checkpoint c JOIN ops.publication_batch b ON b.run_id=c.last_run_id
             JOIN source.artifact a ON a.id=b.artifact_id WHERE c.dataset_id=$1 AND c.stream_code=$2
               AND a.sha256=$3 AND a.captured_at=$4)",
        ).bind(dataset).bind(stream).bind(&self.digest).bind(self.acquired_at).fetch_one(db).await?)
    }

    pub async fn register(
        &self,
        db: &mut PgConnection,
        dataset: Uuid,
        format: &str,
    ) -> Result<Uuid> {
        let revision = self
            .acquired_at
            .to_rfc3339_opts(SecondsFormat::Micros, true);
        self.register_revision(db, dataset, format, &revision).await
    }

    pub async fn register_revision(
        &self,
        db: &mut PgConnection,
        dataset: Uuid,
        format: &str,
        revision: &str,
    ) -> Result<Uuid> {
        sqlx::query(
            "INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
             VALUES($1,$2,$3,$4,$5,$6,$7)
             ON CONFLICT(dataset_id,source_revision,format_version,sha256) DO NOTHING",
        ).bind(dataset).bind(format).bind(&self.digest).bind(revision)
         .bind(format!("urn:parity:catalog-capture:{dataset}:{}",hex::encode(&self.digest)))
         .bind(self.byte_size).bind(self.acquired_at).execute(&mut *db).await?;
        Ok(sqlx::query_scalar(
            "SELECT id FROM source.artifact WHERE dataset_id=$1 AND format_version=$2 AND sha256=$3
             AND source_revision=$4 AND byte_size=$5 AND captured_at=$6 AND source_published_at IS NULL",
        ).bind(dataset).bind(format).bind(&self.digest).bind(revision).bind(self.byte_size).bind(self.acquired_at)
         .fetch_one(db).await?)
    }

    pub async fn current(db: &mut PgConnection, dataset: Uuid) -> Result<Option<Self>> {
        Ok(sqlx::query_as(
            "SELECT c.sha256 AS digest,c.acquired_at,c.generation,c.byte_size
             FROM ops.catalog_acquisition_checkpoint c JOIN source.catalog_acquisition_policy p USING(dataset_id)
             JOIN source.catalog_sync_policy s USING(dataset_id)
             WHERE c.dataset_id=$1 AND c.generation=p.generation AND p.enabled AND s.enabled AND NOT s.suspended
               AND c.sha256 IS NOT NULL
               AND c.last_verified_at+make_interval(secs=>p.freshness_seconds)>statement_timestamp()
               AND source.catalog_acquisition_allowed(c.dataset_id,p.input_kind)",
        )
        .bind(dataset)
        .fetch_optional(db)
        .await?)
    }

    /// A reviewed digest can recover after a newer transport capture supersedes it.
    pub async fn reviewed(
        db: &mut PgConnection,
        dataset: Uuid,
        digest: &[u8],
    ) -> Result<Option<Self>> {
        Ok(sqlx::query_as(
            "SELECT c.sha256 AS digest,c.acquired_at,c.generation,c.byte_size
             FROM ops.catalog_acquisition_edition c JOIN source.catalog_acquisition_policy p USING(dataset_id)
             JOIN source.catalog_sync_policy s USING(dataset_id)
             WHERE c.dataset_id=$1 AND c.sha256=$2 AND c.generation=p.generation AND p.enabled
               AND s.enabled AND NOT s.suspended AND source.catalog_acquisition_allowed(c.dataset_id,p.input_kind)
             ORDER BY c.acquired_at DESC LIMIT 1",
        )
        .bind(dataset).bind(digest).fetch_optional(db).await?)
    }

    pub async fn read(&self, archive: &Path, dataset: Uuid, maximum: u64) -> Result<Vec<u8>> {
        use std::io::Read as _;

        ensure!(
            self.byte_size > 0 && self.byte_size as u64 <= maximum,
            "catalogue capture exceeds source bounds"
        );
        let file = archive
            .join(dataset.to_string())
            .join(hex::encode(&self.digest));
        let bytes = tokio::task::spawn_blocking(move || {
            let mut bytes = Vec::new();
            std::fs::File::open(file)?
                .take(maximum + 1)
                .read_to_end(&mut bytes)?;
            Ok::<_, std::io::Error>(bytes)
        })
        .await??;
        ensure!(
            bytes.len() as i64 == self.byte_size
                && Sha256::digest(&bytes).as_slice() == self.digest,
            "catalogue archive differs from verified capture"
        );
        Ok(bytes)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub enabled: bool,
    pub input_kind: String,
    pub location: String,
    pub poll_seconds: i32,
    pub freshness_seconds: i32,
    pub maximum_bytes: i64,
}

fn validate_location(provider: &str, kind: &str, location: &str) -> Result<()> {
    ensure!(
        !matches!(provider, "dhan" | "dhanhq"),
        "retired provider cannot be configured for acquisition"
    );
    ensure!(
        (1..=2048).contains(&location.len()),
        "invalid acquisition location length"
    );
    if kind == "file" {
        ensure!(
            Path::new(location).is_absolute(),
            "acquisition file must use an absolute path"
        );
        return Ok(());
    }
    let url = Url::parse(location).map_err(|_| anyhow::anyhow!("invalid acquisition URL"))?;
    let transport_ok = match kind {
        "https" => endpoints::approved(provider, &url),
        "fixture" => url.scheme() == "http" && url.host_str() == Some("127.0.0.1"),
        _ => false,
    };
    ensure!(
        transport_ok
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "unsupported acquisition URL or input type"
    );
    Ok(())
}

async fn isolated_fixture(db: &mut PgConnection) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT coalesce(inet_server_addr() = '127.0.0.1'::inet, false)
        AND current_database() ~ '^parity_test_[0-9a-f]{32}$'",
    )
    .fetch_one(db)
    .await?)
}

pub async fn configure(pool: &PgPool, dataset: Uuid, policy: &Policy) -> Result<i64> {
    let mut tx = pool.begin().await?;
    let provider: String = sqlx::query_scalar(
        "SELECT lower(p.code::text) FROM source.dataset d
        JOIN source.provider p ON p.id=d.provider_id WHERE d.id=$1",
    )
    .bind(dataset)
    .fetch_one(&mut *tx)
    .await?;
    validate_location(&provider, &policy.input_kind, &policy.location)?;
    if policy.input_kind == "fixture" {
        ensure!(
            isolated_fixture(&mut tx).await?,
            "HTTP fixtures require an isolated loopback test database"
        );
    }
    let generation: i64 = sqlx::query_scalar(
        "INSERT INTO source.catalog_acquisition_policy AS p
          (dataset_id,enabled,input_kind,location,poll_seconds,freshness_seconds,maximum_bytes)
         VALUES ($1,$2,$3,$4,$5,$6,$7)
         ON CONFLICT (dataset_id) DO UPDATE SET enabled=excluded.enabled,input_kind=excluded.input_kind,
           location=excluded.location,poll_seconds=excluded.poll_seconds,freshness_seconds=excluded.freshness_seconds,
           maximum_bytes=excluded.maximum_bytes,generation=p.generation+1 RETURNING generation",
    ).bind(dataset).bind(policy.enabled).bind(&policy.input_kind).bind(&policy.location)
        .bind(policy.poll_seconds).bind(policy.freshness_seconds).bind(policy.maximum_bytes)
        .fetch_one(&mut *tx).await?;
    sqlx::query("INSERT INTO ops.catalog_acquisition_checkpoint (dataset_id,generation) VALUES ($1,$2)
        ON CONFLICT (dataset_id) DO UPDATE SET generation=excluded.generation,next_attempt_at=clock_timestamp(),
          lease=NULL,lease_expires_at=NULL,last_attempt_at=NULL,last_verified_at=NULL,acquired_at=NULL,
          sha256=NULL,byte_size=NULL,etag=NULL,last_modified=NULL,failure_streak=0,last_failure=NULL")
        .bind(dataset).bind(generation).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(generation)
}

#[derive(FromRow, Serialize)]
pub struct Status {
    pub dataset_id: Uuid,
    pub generation: i64,
    pub enabled: bool,
    pub next_attempt_at: DateTime<Utc>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub last_attempt_at: Option<DateTime<Utc>>,
    pub last_verified_at: Option<DateTime<Utc>>,
    pub acquired_at: Option<DateTime<Utc>>,
    pub transport_fresh: bool,
    pub sha256: Option<String>,
    pub byte_size: Option<i64>,
    pub last_modified: Option<String>,
    pub failure_streak: i32,
    pub last_failure: Option<String>,
}

pub async fn status(pool: &PgPool, dataset: Uuid) -> Result<Status> {
    sqlx::query_as(
        "SELECT c.dataset_id,c.generation,p.enabled,c.next_attempt_at,c.lease_expires_at,c.last_attempt_at,
            c.last_verified_at,c.acquired_at,(p.enabled AND coalesce(c.last_verified_at + make_interval(secs => p.freshness_seconds)
                > statement_timestamp(),false) AND source.catalog_acquisition_allowed(p.dataset_id,p.input_kind)) AS transport_fresh,
            encode(c.sha256,'hex') AS sha256,c.byte_size,c.last_modified,c.failure_streak,c.last_failure
         FROM ops.catalog_acquisition_checkpoint c JOIN source.catalog_acquisition_policy p USING (dataset_id)
         WHERE c.dataset_id=$1",
    ).bind(dataset).fetch_optional(pool).await?.context("acquisition dataset is not configured")
}

#[derive(FromRow)]
struct Claim {
    dataset_id: Uuid,
    generation: i64,
    lease: Uuid,
    input_kind: String,
    provider: String,
    location: String,
    poll_seconds: i32,
    maximum_bytes: i64,
    sha256: Option<Vec<u8>>,
    byte_size: Option<i64>,
    etag: Option<String>,
    last_modified: Option<String>,
    failure_streak: i32,
}

impl Claim {
    fn previous(&self) -> Option<([u8; 32], i64)> {
        Some((self.sha256.as_deref()?.try_into().ok()?, self.byte_size?))
    }

    fn delay(&self, failure: &Failure) -> i64 {
        let pause = (30_i64 << self.failure_streak.min(6)).min(1800);
        let jitter = i64::from(self.lease.as_bytes()[0]) % (pause / 4);
        let base = if matches!(failure.code, "permission-denied" | "provider-access-denied") {
            i64::from(self.poll_seconds)
        } else {
            pause + jitter
        };
        base.max(failure.retry_after)
    }
}

pub struct Scheduler {
    http: Client,
    archive: PathBuf,
}

#[derive(Serialize)]
pub struct Attempt {
    pub dataset_id: Uuid,
    pub outcome: &'static str,
    pub sha256: Option<String>,
    pub byte_size: Option<i64>,
}

impl Scheduler {
    pub fn new(archive: &Path) -> Result<Self> {
        let archive = archive
            .canonicalize()
            .context("open configured acquisition archive")?;
        ensure!(archive.is_dir(), "acquisition archive must be a directory");
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(Duration::from_secs(20))
            .connect_timeout(Duration::from_secs(5))
            .retry(reqwest::retry::never())
            .build()?;
        Ok(Self { http, archive })
    }

    /// Take at most four per-source leases per tick. Multiple workers can share the checkpoint.
    pub async fn tick(&self, pool: &PgPool) -> Result<Vec<Attempt>> {
        let started = Instant::now();
        let claims: Vec<Claim> = sqlx::query_as(
            "WITH due AS (
                SELECT c.dataset_id FROM ops.catalog_acquisition_checkpoint c
                JOIN source.catalog_acquisition_policy p USING (dataset_id)
                WHERE p.enabled AND c.generation=p.generation AND c.next_attempt_at <= statement_timestamp()
                  AND (c.lease_expires_at IS NULL OR c.lease_expires_at <= statement_timestamp())
                ORDER BY c.next_attempt_at,c.dataset_id LIMIT 4 FOR UPDATE OF c SKIP LOCKED
             ) UPDATE ops.catalog_acquisition_checkpoint c SET lease=gen_random_uuid(),
                   lease_expires_at=clock_timestamp()+interval '2 minutes',last_attempt_at=clock_timestamp()
               FROM due,source.catalog_acquisition_policy p, source.dataset d, source.provider s
               WHERE c.dataset_id=due.dataset_id AND d.id=c.dataset_id AND s.id=d.provider_id
                 AND c.dataset_id=p.dataset_id AND c.generation=p.generation
               RETURNING c.dataset_id,c.generation,c.lease,p.input_kind,lower(s.code::text) AS provider,p.location,p.poll_seconds,p.maximum_bytes,
                   c.sha256,c.byte_size,c.etag,c.last_modified,c.failure_streak",
        ).fetch_all(pool).await?;
        if !claims.is_empty() {
            tracing::info!(
                stage = "claim",
                windows = claims.len(),
                elapsed_ms = started.elapsed().as_millis()
            );
        }
        let outcomes: Vec<Result<Attempt>> = stream::iter(claims)
            .map(|claim| self.acquire(pool, claim))
            .buffer_unordered(4)
            .collect()
            .await;
        outcomes.into_iter().collect()
    }

    async fn acquire(&self, pool: &PgPool, claim: Claim) -> Result<Attempt> {
        let started = Instant::now();
        let mut connection = pool.acquire().await?;
        let valid = validate_location(&claim.provider, &claim.input_kind, &claim.location).is_ok()
            && (claim.input_kind != "fixture" || isolated_fixture(&mut connection).await?);
        let allowed = valid && permitted(&mut connection, &claim).await?;
        drop(connection);

        let directory = self.archive.join(claim.dataset_id.to_string());
        let received = if !valid {
            Err("invalid-acquisition-source".into())
        } else if !allowed {
            Err("permission-denied".into())
        } else if tokio::fs::create_dir_all(&directory).await.is_err() {
            Err("archive-unavailable".into())
        } else {
            transport::receive(&self.http, &claim, &directory).await
        };
        let receive_ms = started.elapsed().as_millis();
        let finish_started = Instant::now();
        let result = self.finish(pool, claim, &directory, received).await?;
        tracing::info!(dataset = %result.dataset_id, outcome = result.outcome,
            receive_ms, commit_ms = finish_started.elapsed().as_millis());
        Ok(result)
    }

    async fn finish(
        &self,
        pool: &PgPool,
        claim: Claim,
        directory: &Path,
        received: Result<Received, Failure>,
    ) -> Result<Attempt> {
        let mut tx = pool.begin().await?;
        let current: Option<i64> = sqlx::query_scalar(
            "SELECT generation FROM ops.catalog_acquisition_checkpoint WHERE dataset_id=$1
             AND generation=$2 AND lease=$3 AND lease_expires_at>clock_timestamp() FOR NO KEY UPDATE",
        )
        .bind(claim.dataset_id)
        .bind(claim.generation)
        .bind(claim.lease)
        .fetch_optional(&mut *tx)
        .await?;
        if current.is_none() {
            return Ok(outcome(&claim, "superseded", None));
        }
        let received = match received {
            Ok(mut body) if permitted(&mut tx, &claim).await? => {
                transport::persist(&mut body, directory).map(|()| body)
            }
            Ok(_) => Err("permission-denied".into()),
            Err(error) => Err(error),
        };
        let result = match received {
            Ok(body) => {
                let unchanged = claim
                    .previous()
                    .is_some_and(|(digest, _)| digest == body.digest);
                sqlx::query("UPDATE ops.catalog_acquisition_checkpoint SET
                    last_verified_at=clock_timestamp(),
                    acquired_at=CASE WHEN sha256=$2 THEN acquired_at ELSE clock_timestamp() END,
                    sha256=$2,byte_size=$3,etag=$4,last_modified=$5,failure_streak=0,last_failure=NULL,
                    next_attempt_at=clock_timestamp()+make_interval(secs=>$6),lease=NULL,lease_expires_at=NULL
                  WHERE dataset_id=$1")
                    .bind(claim.dataset_id).bind(body.digest.as_slice()).bind(body.size)
                    .bind(&body.etag).bind(&body.last_modified).bind(f64::from(claim.poll_seconds))
                    .execute(&mut *tx).await?;
                outcome(
                    &claim,
                    if unchanged { "unchanged" } else { "acquired" },
                    Some(&body),
                )
            }
            Err(failure) => {
                sqlx::query("UPDATE ops.catalog_acquisition_checkpoint SET last_failure=$2,
                    failure_streak=least(failure_streak+1,16),
                    next_attempt_at=clock_timestamp()+make_interval(secs=>$3),lease=NULL,lease_expires_at=NULL
                  WHERE dataset_id=$1")
                    .bind(claim.dataset_id).bind(failure.code).bind(claim.delay(&failure) as f64)
                    .execute(&mut *tx).await?;
                outcome(&claim, failure.code, None)
            }
        };
        tx.commit().await?;
        Ok(result)
    }
}

fn outcome(claim: &Claim, state: &'static str, body: Option<&Received>) -> Attempt {
    Attempt {
        dataset_id: claim.dataset_id,
        outcome: state,
        sha256: body.map(|b| hex::encode(b.digest)),
        byte_size: body.map(|b| b.size),
    }
}

async fn permitted(db: &mut PgConnection, claim: &Claim) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT source.catalog_acquisition_allowed($1,$2)")
            .bind(claim.dataset_id)
            .bind(&claim.input_kind)
            .fetch_one(db)
            .await?,
    )
}
