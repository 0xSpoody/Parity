use std::path::PathBuf;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use parity_db::{history::eod, upstox_catalog};
use sqlx::{Connection, PgConnection};
use uuid::Uuid;
use zeroize::Zeroizing;

#[derive(clap::Args)]
pub struct Crosswalk {
    #[arg(long)]
    complete: PathBuf,
    #[arg(long)]
    suspended: PathBuf,
    #[arg(long)]
    funds: Option<PathBuf>,
    #[arg(long)]
    as_of: DateTime<Utc>,
    #[arg(long)]
    dataset: Option<Uuid>,
    #[arg(long)]
    publish: bool,
    #[arg(long, requires = "publish")]
    confirmed_removals: Option<PathBuf>,
}

pub async fn run(args: Crosswalk) -> Result<()> {
    let mut db = if args.publish {
        let url = Zeroizing::new(
            std::env::var("PARITY_DEV_MIGRATION_URL")
                .context("development publisher settings missing")?,
        );
        let mut db = PgConnection::connect(&url)
            .await
            .map_err(|_| anyhow::anyhow!("cannot connect to development publisher"))?;
        eod::verify_admin(&mut db).await?;
        Some(db)
    } else {
        None
    };
    let connection = match &mut db {
        Some(db) => Some((
            db,
            args.dataset
                .context("publication requires an explicitly registered dataset")?,
        )),
        None => None,
    };
    let report = upstox_catalog::read_and_publish(
        upstox_catalog::Request {
            complete: args.complete,
            suspended: args.suspended,
            funds: args.funds,
            as_of: args.as_of,
            confirmed_removals: args.confirmed_removals,
        },
        connection,
    )
    .await?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}
