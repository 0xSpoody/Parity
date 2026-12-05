use std::{path::PathBuf, process::ExitCode};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, FixedOffset};
use clap::Parser;
use parity_db::{
    catalog::{self, Request},
    input::{self, Format, Source},
    nse_audit,
};
use sqlx::{Connection, PgConnection};
use uuid::Uuid;

mod investment_cli;
mod sync_cli;
#[derive(Parser)]
#[command(
    about = "Validate or publish an offline equity reference artifact and verified issuer crosswalk"
)]
struct Args {
    #[arg(long, value_enum)]
    source: Source,
    #[arg(long, value_enum)]
    format: Format,
    #[arg(long)]
    file: PathBuf,
    #[arg(long, required_if_eq("publish", "true"))]
    crosswalk: Option<PathBuf>,
    #[arg(long, requires = "compare_sme", conflicts_with_all = ["publish", "crosswalk"])]
    compare_equity: Option<PathBuf>,
    #[arg(long, requires = "compare_equity", conflicts_with_all = ["publish", "crosswalk"])]
    compare_sme: Option<PathBuf>,
    #[arg(long)]
    revision: String,
    #[arg(long)]
    effective_at: DateTime<FixedOffset>,
    #[arg(
        long,
        conflicts_with = "publish",
        help = "Validate files only (the default)"
    )]
    dry_run: bool,
    #[arg(long, help = "Explicitly publish using PARITY_INGEST_DATABASE_URL")]
    publish: bool,
    #[arg(long, required_if_eq("publish", "true"))]
    dataset: Option<String>,
    #[arg(long, required_if_eq("publish", "true"))]
    crosswalk_dataset: Option<String>,
    #[arg(long, required_if_eq("publish", "true"))]
    segment: Option<Uuid>,
    #[arg(long, required_if_eq("publish", "true"))]
    symbol_namespace: Option<Uuid>,
    #[arg(long, required_if_eq("publish", "true"))]
    issuer_registry: Option<Uuid>,
    #[arg(long, required_if_eq("publish", "true"))]
    archive: Option<PathBuf>,
    #[arg(
        long,
        help = "Original artifact SHA-256 for a correction of the latest revision"
    )]
    corrects: Option<String>,
    #[arg(long)]
    source_published_at: Option<DateTime<FixedOffset>>,
}

impl Args {
    async fn run(self) -> Result<(serde_json::Value, bool)> {
        self.format.validate_source(self.source)?;
        if !self.publish && self.crosswalk.is_none() {
            ensure!(
                self.source == Source::Nse,
                "this source profile requires --crosswalk"
            );
            ensure!(input::code(&self.revision), "invalid source revision");
            let report = nse_audit::audit(
                self.format,
                &self.file,
                self.effective_at.date_naive(),
                self.compare_equity
                    .as_deref()
                    .zip(self.compare_sme.as_deref()),
            )?;
            let rejected = report.outcome == "rejected";
            let mut payload = serde_json::to_value(report)?;
            payload["revision"] = self.revision.into();
            return Ok((payload, rejected));
        }
        ensure!(
            !self.format.history(),
            "NSE notices are audit-only and do not take a crosswalk"
        );
        let crosswalk = self
            .crosswalk
            .context("--crosswalk is required for publication")?;
        if !self.publish {
            let summary = catalog::dry_run(
                self.source,
                self.format,
                &self.revision,
                self.effective_at,
                &self.file,
                &crosswalk,
            )?;
            let rejected = summary.outcome == "rejected";
            return Ok((serde_json::to_value(summary)?, rejected));
        }
        let corrects = self
            .corrects
            .map(|hash| {
                let mut bytes = [0u8; 32];
                hex::decode_to_slice(hash, &mut bytes).context("invalid correction SHA-256")?;
                Ok::<_, anyhow::Error>(bytes)
            })
            .transpose()?;
        let request = Request {
            source: self.source,
            format: self.format,
            file: self.file,
            crosswalk,
            revision: self.revision,
            effective_at: self.effective_at,
            source_published_at: self.source_published_at,
            corrects,
            dataset: self.dataset.context("--dataset is required")?,
            crosswalk_dataset: self
                .crosswalk_dataset
                .context("--crosswalk-dataset is required")?,
            segment: self.segment.context("--segment is required")?,
            symbol_namespace: self
                .symbol_namespace
                .context("--symbol-namespace is required")?,
            issuer_registry: self
                .issuer_registry
                .context("--issuer-registry is required")?,
            archive: self.archive.context("--archive is required")?,
        };
        request.validate()?;
        let url = std::env::var("PARITY_INGEST_DATABASE_URL")
            .context("PARITY_INGEST_DATABASE_URL is required")?;
        let mut database = PgConnection::connect(&url)
            .await
            .context("connect with the configured ingestion login")?;
        let prepared = catalog::prepare(&mut database, &request).await?;
        let summary = catalog::publish(&mut database, prepared).await?;
        let rejected = summary.outcome == "rejected";
        Ok((serde_json::to_value(summary)?, rejected))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    parity_db::catalog_acquisition::init_tracing();
    let mut arguments = std::env::args_os();
    let executable = arguments.next();
    match arguments
        .next()
        .as_deref()
        .and_then(std::ffi::OsStr::to_str)
    {
        Some("investment") => {
            return investment_cli::run(executable.into_iter().chain(arguments)).await;
        }
        Some("sync") => return sync_cli::run(executable.into_iter().chain(arguments)).await,
        _ => {}
    }
    match Args::parse().run().await {
        Ok((payload, rejected)) => {
            println!("{payload}");
            if rejected {
                ExitCode::from(2)
            } else {
                ExitCode::SUCCESS
            }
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
