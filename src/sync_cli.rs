use std::{
    ffi::OsString,
    io::Read,
    path::{Path, PathBuf},
    process::ExitCode,
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, FixedOffset, NaiveDate};
use clap::{Parser, Subcommand};
use parity_db::{
    catalog::Request,
    catalog_acquisition::{self, Scheduler},
    catalog_crosswalk,
    catalog_sync::{self, Controls, Snapshot, SnapshotKind},
    input::Format,
};
use serde::{Deserialize, de::DeserializeOwned};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection};
use uuid::Uuid;
use zeroize::Zeroizing;

#[derive(Parser)]
#[command(
    name = "parity-ingest sync",
    about = "Synchronize approved instrument reference data"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    AuditBseCash {
        file: PathBuf,
        #[arg(long)]
        header_sha256: Option<String>,
    },
    Run {
        manifest: PathBuf,
    },
    RunAcquired {
        manifest: PathBuf,
        acquisition_archive: PathBuf,
    },
    RecordEquityAction {
        manifest: PathBuf,
    },
    RecordIdentityReview {
        manifest: PathBuf,
    },
    RecordListingCorrection {
        manifest: PathBuf,
    },
    RecordSecurityCorrection {
        manifest: PathBuf,
    },
    RecordProviderCorrection {
        manifest: PathBuf,
    },
    RecordIssuerCorrection {
        manifest: PathBuf,
    },
    RecordIpo {
        manifest: PathBuf,
    },
    ReviewIpoCapture {
        dataset: Uuid,
        manifest: PathBuf,
    },
    EnrollIndexMembership {
        dataset: Uuid,
        review: PathBuf,
    },
    ReviewFundIdentity {
        dataset: Uuid,
        review: PathBuf,
    },
    RecordFundEvent {
        manifest: PathBuf,
    },
    ReviewUpstoxPair {
        dataset: Uuid,
        review: PathBuf,
    },
    Configure {
        dataset: Uuid,
        controls: PathBuf,
    },
    Status {
        dataset: Uuid,
    },
    Conflicts {
        attempt: Uuid,
    },
    Abandon {
        dataset: Uuid,
        attempt: Uuid,
    },
    Acquire {
        #[command(subcommand)]
        command: Acquisition,
    },
    Crosswalk {
        #[arg(value_enum)]
        format: Format,
        cutoff: NaiveDate,
        snapshot: PathBuf,
        issues: PathBuf,
        listings: PathBuf,
        output: PathBuf,
    },
}

#[derive(Subcommand)]
enum Acquisition {
    Configure {
        dataset: Uuid,
        policy: PathBuf,
    },
    Status {
        dataset: Uuid,
    },
    Diagnostics {
        dataset: Uuid,
    },
    Report {
        dataset: Uuid,
        #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(i64).range(1..=25))]
        limit: i64,
    },
    Retry {
        dataset: Uuid,
    },
    Tick {
        archive: PathBuf,
    },
    Watch {
        archive: PathBuf,
    },
    PublishTick {
        archive: PathBuf,
        profiles: PathBuf,
    },
    PublishWatch {
        archive: PathBuf,
        profiles: PathBuf,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u16,
    source: String,
    dataset: String,
    crosswalk_dataset: String,
    format: String,
    kind: SnapshotKind,
    revision: String,
    sha256: String,
    crosswalk_sha256: String,
    observed_at: DateTime<FixedOffset>,
    acquired_at: DateTime<FixedOffset>,
    effective_at: DateTime<FixedOffset>,
    source_published_at: Option<DateTime<FixedOffset>>,
    file: PathBuf,
    crosswalk: PathBuf,
    archive: PathBuf,
    segment: Uuid,
    symbol_namespace: Uuid,
    issuer_registry: Uuid,
    corrects: Option<String>,
}

fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let mut body = Vec::new();
    std::fs::File::open(path)?
        .take(16 * 1024 + 1)
        .read_to_end(&mut body)?;
    ensure!(body.len() <= 16 * 1024, "configuration exceeds 16 KiB");
    Ok(serde_json::from_slice(&body)?)
}

fn digest(value: &str) -> Result<[u8; 32]> {
    let mut bytes = [0; 32];
    hex::decode_to_slice(value, &mut bytes).context("invalid SHA-256")?;
    Ok(bytes)
}

impl Manifest {
    fn parts(self, base: &Path) -> Result<(Request, Snapshot)> {
        ensure!(
            self.version == 1,
            "unsupported synchronization manifest version"
        );
        let source = clap::ValueEnum::from_str(&self.source, false).map_err(anyhow::Error::msg)?;
        let format = clap::ValueEnum::from_str(&self.format, false).map_err(anyhow::Error::msg)?;
        let request = Request {
            source,
            dataset: self.dataset,
            crosswalk_dataset: self.crosswalk_dataset,
            format,
            revision: self.revision,
            source_published_at: self.source_published_at,
            effective_at: self.effective_at,
            file: base.join(self.file),
            crosswalk: base.join(self.crosswalk),
            archive: base.join(self.archive),
            segment: self.segment,
            symbol_namespace: self.symbol_namespace,
            issuer_registry: self.issuer_registry,
            corrects: self.corrects.as_deref().map(digest).transpose()?,
        };
        let snapshot = Snapshot {
            kind: self.kind,
            sha256: digest(&self.sha256)?,
            crosswalk_sha256: digest(&self.crosswalk_sha256)?,
            observed_at: self.observed_at,
            acquired_at: self.acquired_at,
        };
        Ok((request, snapshot))
    }
}

impl Command {
    async fn execute(self) -> Result<(serde_json::Value, bool)> {
        if let Self::AuditBseCash {
            file,
            header_sha256,
        } = self
        {
            let report = parity_db::bse_audit::audit(&file, header_sha256.as_deref())?;
            let rejected = !report.rejected.is_empty();
            return Ok((serde_json::to_value(report)?, rejected));
        }
        if let Self::Acquire { command } = self {
            return command.execute().await;
        }
        if let Self::Crosswalk {
            format,
            cutoff,
            snapshot,
            issues,
            listings,
            output,
        } = self
        {
            let report = catalog_crosswalk::reconcile(
                &snapshot, format, cutoff, &issues, &listings, &output,
            )?;
            let rejected = !report.rejected.is_empty();
            return Ok((serde_json::to_value(report)?, rejected));
        }
        let setting = if matches!(
            self,
            Self::Configure { .. }
                | Self::Abandon { .. }
                | Self::RecordEquityAction { .. }
                | Self::RecordIdentityReview { .. }
                | Self::RecordListingCorrection { .. }
                | Self::RecordSecurityCorrection { .. }
                | Self::RecordProviderCorrection { .. }
                | Self::RecordIssuerCorrection { .. }
                | Self::RecordIpo { .. }
                | Self::ReviewIpoCapture { .. }
                | Self::EnrollIndexMembership { .. }
                | Self::ReviewFundIdentity { .. }
                | Self::RecordFundEvent { .. }
                | Self::ReviewUpstoxPair { .. }
        ) {
            "PARITY_SYNC_OPERATOR_DATABASE_URL"
        } else {
            "PARITY_INGEST_DATABASE_URL"
        };
        let url = Zeroizing::new(
            std::env::var(setting).with_context(|| format!("{setting} is required"))?,
        );
        let mut db = PgConnection::connect(&url)
            .await
            .map_err(|_| anyhow::anyhow!("cannot connect to the configured catalogue database"))?;
        match self {
            Self::Run { manifest } => {
                let manifest = manifest.canonicalize()?;
                let (request, snapshot) = read::<Manifest>(&manifest)?
                    .parts(manifest.parent().context("missing manifest directory")?)?;
                let receipt = catalog_sync::run(&mut db, &request, &snapshot).await?;
                let rejected = receipt.summary.outcome == "rejected";
                Ok((serde_json::to_value(receipt)?, rejected))
            }
            Self::RunAcquired {
                manifest,
                acquisition_archive,
            } => {
                let manifest = manifest.canonicalize()?;
                let (request, snapshot) = read::<Manifest>(&manifest)?
                    .parts(manifest.parent().context("missing manifest directory")?)?;
                let receipt =
                    catalog_sync::run_acquired(&mut db, request, snapshot, &acquisition_archive)
                        .await?;
                let rejected = receipt.summary.outcome == "rejected";
                Ok((serde_json::to_value(receipt)?, rejected))
            }
            Self::RecordEquityAction { manifest } => {
                let action = read(&manifest)?;
                let receipt = parity_db::catalog_actions::publish(&mut db, &action).await?;
                Ok((serde_json::to_value(receipt)?, false))
            }
            Self::RecordIdentityReview { manifest } => {
                let receipt =
                    parity_db::catalog_identity_review::publish(&mut db, read(&manifest)?).await?;
                Ok((serde_json::to_value(receipt)?, false))
            }
            Self::RecordListingCorrection { manifest } => {
                let receipt =
                    parity_db::catalog_identity_review::correct_listing(&mut db, read(&manifest)?)
                        .await?;
                Ok((serde_json::to_value(receipt)?, false))
            }
            Self::RecordSecurityCorrection { manifest } => {
                let receipt = parity_db::catalog_identity_review::security::publish(
                    &mut db,
                    read(&manifest)?,
                )
                .await?;
                Ok((serde_json::to_value(receipt)?, false))
            }
            Self::RecordProviderCorrection { manifest } => {
                let receipt = parity_db::catalog_identity_review::provider::publish(
                    &mut db,
                    read(&manifest)?,
                )
                .await?;
                Ok((serde_json::to_value(receipt)?, false))
            }
            Self::RecordIssuerCorrection { manifest } => {
                let receipt =
                    parity_db::catalog_identity_review::issuer::publish(&mut db, read(&manifest)?)
                        .await?;
                Ok((serde_json::to_value(receipt)?, false))
            }
            Self::RecordIpo { manifest } => {
                let receipt = parity_db::catalog_ipo::publish(&mut db, &read(&manifest)?).await?;
                Ok((serde_json::to_value(receipt)?, false))
            }
            Self::ReviewIpoCapture { dataset, manifest } => {
                parity_db::catalog_ipo::review_capture(&mut db, dataset, &read(&manifest)?).await?;
                Ok((
                    serde_json::json!({"dataset":dataset,"reviewed":true}),
                    false,
                ))
            }
            Self::EnrollIndexMembership { dataset, review } => {
                parity_db::reference::acquired::enroll(&mut db, dataset, &read(&review)?).await?;
                Ok((
                    serde_json::json!({"dataset":dataset,"enrolled":true}),
                    false,
                ))
            }
            Self::ReviewFundIdentity { dataset, review } => {
                parity_db::investment::fund_onboarding::enroll(&mut db, dataset, &read(&review)?)
                    .await?;
                Ok((
                    serde_json::json!({"dataset":dataset,"reviewed":true}),
                    false,
                ))
            }
            Self::RecordFundEvent { manifest } => {
                let receipt = parity_db::investment::fund_onboarding::publish_event(
                    &mut db,
                    &read(&manifest)?,
                )
                .await?;
                Ok((serde_json::to_value(receipt)?, false))
            }
            Self::ReviewUpstoxPair { dataset, review } => {
                parity_db::upstox_catalog::review_pair(&mut db, dataset, &read(&review)?).await?;
                Ok((
                    serde_json::json!({"dataset":dataset,"reviewed":true}),
                    false,
                ))
            }
            Self::Configure { dataset, controls } => {
                let generation =
                    catalog_sync::configure(&mut db, dataset, &read::<Controls>(&controls)?)
                        .await?;
                Ok((
                    serde_json::json!({"dataset":dataset,"policy_generation":generation}),
                    false,
                ))
            }
            Self::Status { dataset } => Ok((
                serde_json::to_value(catalog_sync::status(&mut db, dataset).await?)?,
                false,
            )),
            Self::Conflicts { attempt } => Ok((
                serde_json::to_value(catalog_sync::conflicts(&mut db, attempt).await?)?,
                false,
            )),
            Self::Abandon { dataset, attempt } => {
                catalog_sync::abandon(&mut db, dataset, attempt).await?;
                Ok((
                    serde_json::json!({"attempt":attempt,"status":"rejected"}),
                    false,
                ))
            }
            Self::Acquire { .. } | Self::Crosswalk { .. } | Self::AuditBseCash { .. } => {
                unreachable!()
            }
        }
    }
}

impl Acquisition {
    async fn execute(self) -> Result<(serde_json::Value, bool)> {
        let setting = if matches!(self, Self::Configure { .. } | Self::Retry { .. }) {
            "PARITY_SYNC_OPERATOR_DATABASE_URL"
        } else {
            "PARITY_INGEST_DATABASE_URL"
        };
        let url = Zeroizing::new(
            std::env::var(setting).with_context(|| format!("{setting} is required"))?,
        );
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(&url)
            .await
            .map_err(|_| anyhow::anyhow!("cannot connect to the configured catalogue database"))?;
        let payload = match self {
            Self::Configure { dataset, policy } => serde_json::json!({"dataset":dataset,
                "generation":catalog_acquisition::configure(&pool, dataset, &read(&policy)?).await?}),
            Self::Status { dataset } => {
                serde_json::to_value(catalog_acquisition::status(&pool, dataset).await?)?
            }
            Self::Diagnostics { dataset } => {
                let mut db = pool.acquire().await?;
                sqlx::query_scalar(
                    "SELECT jsonb_build_object('dataset',d.id,'provider',p.code,'code',d.code,
                    'transport',to_jsonb(c)-'lease'-'etag','publication',to_jsonb(r)-'fingerprint',
                    'last_canonical_publication',(SELECT max(updated_at) FROM ops.checkpoint x WHERE x.dataset_id=d.id),
                    'recent',coalesce((SELECT jsonb_agg(to_jsonb(e) ORDER BY e.id DESC)
                         FROM (SELECT stage,attempt,outcome,observed_at,retry_at,encode(sha256,'hex') sha256,id
                               FROM ops.catalog_scheduler_event WHERE dataset_id=d.id ORDER BY id DESC LIMIT 50) e),
                       '[]'::jsonb))
                     FROM source.dataset d JOIN source.provider p ON p.id=d.provider_id
                     LEFT JOIN ops.catalog_acquisition_checkpoint c ON c.dataset_id=d.id
                     LEFT JOIN ops.catalog_reference_progress r ON r.dataset_id=d.id WHERE d.id=$1",
                ).bind(dataset).fetch_optional(&mut *db).await?.context("unknown diagnostics dataset")?
            }
            Self::Report { dataset, limit } => {
                parity_db::catalog_report::read(&mut *pool.acquire().await?, dataset, limit).await?
            }
            Self::Retry { dataset } => {
                let ready: bool = sqlx::query_scalar("SELECT ops.retry_catalog_reference($1)")
                    .bind(dataset)
                    .fetch_one(&pool)
                    .await?;
                serde_json::json!({"dataset":dataset,"retry_requested":ready})
            }
            Self::Tick { archive } => {
                serde_json::to_value(Scheduler::new(&archive)?.tick(&pool).await?)?
            }
            Self::PublishTick { archive, profiles } => {
                let (basedir, parsed) = read_profiles(&profiles)?;
                let scheduler = Scheduler::new(&archive)?;
                acquisition_tick(&scheduler, &pool, &archive, Some((&basedir, &parsed))).await?
            }
            Self::Watch { archive } => watch_acquisition(&pool, &archive, None).await?,
            Self::PublishWatch { archive, profiles } => {
                let (basedir, parsed) = read_profiles(&profiles)?;
                watch_acquisition(&pool, &archive, Some((&basedir, &parsed))).await?
            }
        };
        Ok((payload, false))
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum PublicationProfile {
    Equity(catalog_sync::AcquiredProfile),
    Reference(ReferenceProfile),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReferenceProfile {
    source: ReferenceSource,
    dataset_id: Uuid,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum ReferenceSource {
    Amfi,
    AmfiSchemes,
    NseEtf,
    IpoReviewed,
    NseIndices,
    Upstox,
}

impl PublicationProfile {
    fn identity(&self) -> (&str, String) {
        match self {
            Self::Equity(profile) => (&profile.source, profile.dataset.clone()),
            Self::Reference(profile) => (
                match profile.source {
                    ReferenceSource::Amfi => "amfi",
                    ReferenceSource::AmfiSchemes => "amfi-schemes",
                    ReferenceSource::NseEtf => "nse-etf",
                    ReferenceSource::IpoReviewed => "ipo-reviewed",
                    ReferenceSource::NseIndices => "nse-indices",
                    ReferenceSource::Upstox => "upstox",
                },
                profile.dataset_id.to_string(),
            ),
        }
    }

    async fn publish(
        &self,
        db: &mut PgConnection,
        base: &Path,
        archive: &Path,
    ) -> Result<Option<serde_json::Value>> {
        let result = match self {
            Self::Equity(profile) => profile
                .publish(db, base, archive)
                .await?
                .map(serde_json::to_value),
            Self::Reference(profile) => match profile.source {
                ReferenceSource::Amfi => {
                    parity_db::history::fund_nav::publish_captured(db, profile.dataset_id, archive)
                        .await?
                        .map(serde_json::to_value)
                }
                ReferenceSource::AmfiSchemes => {
                    parity_db::investment::amfi::publish(db, profile.dataset_id, archive)
                        .await?
                        .map(serde_json::to_value)
                }
                ReferenceSource::NseEtf => parity_db::investment::fund_onboarding::publish_etfs(
                    db,
                    profile.dataset_id,
                    archive,
                )
                .await?
                .map(serde_json::to_value),
                ReferenceSource::NseIndices => {
                    parity_db::reference::acquired::publish(db, profile.dataset_id, archive)
                        .await?
                        .map(serde_json::to_value)
                }
                ReferenceSource::IpoReviewed => {
                    parity_db::catalog_ipo::publish_captured(db, profile.dataset_id, archive)
                        .await?
                        .map(serde_json::to_value)
                }
                ReferenceSource::Upstox => {
                    parity_db::upstox_catalog::publish_captured(db, profile.dataset_id, archive)
                        .await?
                        .map(serde_json::to_value)
                }
            },
        };
        Ok(result.transpose()?)
    }
}

type Profiles<'a> = Option<(&'a Path, &'a [PublicationProfile])>;

fn read_profiles(path: &Path) -> Result<(PathBuf, Vec<PublicationProfile>)> {
    let path = path.canonicalize()?;
    let profiles: Vec<PublicationProfile> = read(&path)?;
    ensure!(
        (1..=16).contains(&profiles.len()),
        "invalid publication profile count"
    );
    let mut unique = std::collections::HashSet::new();
    ensure!(
        profiles.iter().all(|p| unique.insert(p.identity())),
        "duplicate acquired publication profile"
    );
    Ok((
        path.parent()
            .context("missing profile directory")?
            .to_owned(),
        profiles,
    ))
}

async fn acquisition_tick(
    scheduler: &Scheduler,
    pool: &sqlx::PgPool,
    archive: &Path,
    profiles: Profiles<'_>,
) -> Result<serde_json::Value> {
    let captures = scheduler.tick(pool).await?;
    let mut publications = Vec::new();
    if let Some((base, profiles)) = profiles {
        use futures_util::{StreamExt, stream};
        publications=stream::iter(profiles).map(|profile| async move {
            let (source,dataset)=profile.identity();
            let result=async {
                let mut db=pool.acquire().await?;
                if let PublicationProfile::Reference(reference)=profile {
                    let attempt:Option<Uuid>=sqlx::query_scalar("SELECT ops.claim_catalog_reference($1,$2)")
                        .bind(reference.dataset_id).bind(matches!(reference.source,ReferenceSource::Upstox))
                        .fetch_one(&mut *db).await?;
                    let Some(attempt)=attempt else {return Ok(None)};
                    let started=std::time::Instant::now();
                    let result=profile.publish(&mut db,base,archive).await;
                    let (state,reason)=match &result {
                        Ok(Some(_))=>("published",None),
                        Ok(None)=>("waiting",None),
                        Err(error)=>reference_failure(error)
                    };
                    let detail=result.as_ref().err().map(|e| {
                        // Detailed row validation is safe to retain. Do not journal I/O paths or DB messages.
                        if e.is::<sqlx::Error>() || state=="temporary" {reason.unwrap_or("publication-failed").to_owned()}
                        else {e.to_string().chars().take(600).collect()}
                    });
                    sqlx::query("SELECT ops.finish_catalog_reference_report($1,$2,$3,$4::reference.code,$5)")
                        .bind(reference.dataset_id).bind(attempt).bind(state).bind(reason).bind(detail)
                        .execute(&mut *db).await?;
                    tracing::info!(dataset = %reference.dataset_id, %attempt, outcome = state,
                        reason = ?reason, elapsed_ms = started.elapsed().as_millis());
                    result
                } else {
                    profile.publish(&mut db,base,archive).await
                }
            }.await;
            match result {
                Ok(None)=>None,
                Ok(Some(receipt))=>Some(serde_json::json!({"source":source,"dataset":dataset,"receipt":receipt})),
                Err(error)=>Some(serde_json::json!({"source":source,"dataset":dataset,"outcome":"error","error":format!("{error:#}")})),
            }
        }).buffer_unordered(4).filter_map(futures_util::future::ready).collect().await;
    }
    Ok(serde_json::json!({"captures":captures,"publications":publications}))
}

fn reference_failure(error: &anyhow::Error) -> (&'static str, Option<&'static str>) {
    if error.is::<parity_db::investment::fund_onboarding::ReviewPermissionDenied>() {
        return ("permission", Some("proof-permission-denied"));
    }
    if let Some(sqlx::Error::Database(db)) = error.downcast_ref::<sqlx::Error>() {
        let code = db.code();
        return match code.as_deref() {
            Some("42501") => ("permission", Some("permission-denied")),
            Some("23514")
                if db.message().contains("managed dataset")
                    || db.message().contains("lacks permission") =>
            {
                ("permission", Some("publication-fence"))
            }
            Some(code) if code.starts_with("22") || code.starts_with("23") => {
                ("quarantined", Some("financial-integrity"))
            }
            _ => ("temporary", Some("database-unavailable")),
        };
    }
    if error.is::<std::io::Error>()
        || error.is::<sqlx::Error>()
        || error.is::<tokio::task::JoinError>()
    {
        ("temporary", Some("publication-transport"))
    } else {
        ("quarantined", Some("source-validation"))
    }
}

async fn watch_acquisition(
    pool: &sqlx::PgPool,
    archive: &Path,
    profiles: Profiles<'_>,
) -> Result<serde_json::Value> {
    let scheduler = Scheduler::new(archive)?;
    let mut timer = tokio::time::interval(std::time::Duration::from_secs(5));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let signal = tokio::signal::ctrl_c();
    tokio::pin!(signal);
    loop {
        tokio::select! {
            stop=&mut signal=>{stop?; break;}
            result=async {timer.tick().await; acquisition_tick(&scheduler,pool,archive,profiles).await}=>{
                match result {
                    Ok(value) if value["captures"].as_array().is_some_and(|v|!v.is_empty())
                        || value["publications"].as_array().is_some_and(|v|!v.is_empty())=>{
                        if profiles.is_some() { println!("{value}"); }
                        else { println!("{}",value["captures"]); }
                    }
                    Ok(_)=>(),
                    Err(_)=>eprintln!("catalogue acquisition tick failed; retrying"),
                }
            }
        }
    }
    Ok(serde_json::json!({"outcome":"stopped"}))
}

pub async fn run(args: impl Iterator<Item = OsString>) -> ExitCode {
    match Cli::parse_from(args).command.execute().await {
        Ok((payload, rejected)) => {
            println!("{payload}");
            ExitCode::from(if rejected { 2 } else { 0 })
        }
        Err(error) => {
            println!(
                "{}",
                serde_json::json!({"outcome":"error","error":format!("{error:#}")})
            );
            ExitCode::from(1)
        }
    }
}
