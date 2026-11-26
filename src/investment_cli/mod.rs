use std::{
    path::{Path, PathBuf},
    process::ExitCode,
};

use clap::{Parser, Subcommand};
use parity_db::investment::audit::{self, Profile};
use parity_db::investment::{fixture, publication};
use sqlx::{Connection, PgConnection};

#[derive(Parser)]
#[command(
    name = "parity-ingest investment",
    about = "Audit offline investment instrument sources"
)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Audit {
        #[arg(long)]
        file: PathBuf,
        #[arg(long, value_enum)]
        profile: Option<Profile>,
    },
    Inventory {
        #[arg(long)]
        directory: PathBuf,
    },
    Compare {
        #[arg(long)]
        directory: PathBuf,
    },
    CheckFixture {
        #[arg(long)]
        file: PathBuf,
    },
    PublishFixture {
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        archive: PathBuf,
    },
}

pub async fn run(args: impl IntoIterator<Item = std::ffi::OsString>) -> ExitCode {
    let result = match Args::parse_from(args).command {
        Command::Audit { file, profile } => profile
            .or_else(|| Profile::discover(&file))
            .ok_or_else(|| anyhow::anyhow!("unknown source filename; specify --profile"))
            .and_then(|profile| Ok(serde_json::to_value(audit::audit(profile, &file)?)?)),
        Command::Inventory { directory } => inventory(&directory),
        Command::Compare { directory } => compare(&directory),
        Command::CheckFixture { file } => {
            fixture::dry_run(&file).and_then(|report| Ok(serde_json::to_value(report)?))
        }
        Command::PublishFixture { file, archive } => {
            async {
                let url = std::env::var("PARITY_INVESTMENT_DATABASE_URL")?;
                let mut db = PgConnection::connect(&url).await.map_err(|_| {
                    anyhow::anyhow!("could not connect to investment test database")
                })?;
                Ok(serde_json::to_value(
                    publication::publish(&mut db, &file, &archive).await?,
                )?)
            }
            .await
        }
    };
    match result {
        Ok(value) => {
            println!("{value}");
            if value["outcome"] == "rejected" {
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

fn inventory(directory: &Path) -> anyhow::Result<serde_json::Value> {
    let mut files = Vec::new();
    collect(directory, &mut files, 0)?;
    files.sort();
    let results = files
        .into_iter()
        .filter_map(|file| {
            let profile = Profile::discover(&file)?;
            let path = file.strip_prefix(directory).unwrap_or(&file);
            Some(match audit::audit(profile, &file) {
                Ok(report) => serde_json::json!({"file":path,"report":report}),
                Err(error) => serde_json::json!({"file":path,"error":format!("{error:#}")}),
            })
        })
        .collect::<Vec<_>>();
    Ok(serde_json::to_value(results)?)
}

fn collect(path: &Path, files: &mut Vec<PathBuf>, depth: usize) -> anyhow::Result<()> {
    anyhow::ensure!(depth <= 12, "source directory nesting exceeds limit");
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            collect(&entry.path(), files, depth + 1)?;
        } else if kind.is_file() {
            anyhow::ensure!(files.len() < 2_000, "too many source files");
            files.push(entry.path());
        }
    }
    Ok(())
}

fn compare(path: &Path) -> anyhow::Result<serde_json::Value> {
    let mut files = Vec::new();
    collect(path, &mut files, 0)?;
    files.sort();
    let required = [
        Profile::AmfiNav,
        Profile::AmfiSchemes,
        Profile::NseEtf,
        Profile::NseClosedFund,
        Profile::NseDebt,
        Profile::NseRedeemed,
        Profile::NseDefault,
        Profile::NseDebtListings,
        Profile::NseReconciliation,
    ]
    .map(|required| {
        let mut candidates = files.iter().filter(|p| Profile::discover(p) == Some(required));
        let file = candidates.next().ok_or_else(|| anyhow::anyhow!("missing {required:?} source for comparison"))?;
        if let Some(other) = candidates.next() {
            anyhow::ensure!(required == Profile::AmfiNav, "multiple {required:?} sources for comparison");
            let sha = audit::audit(required, file)?.sha256;
            for duplicate in std::iter::once(other).chain(candidates) {
                anyhow::ensure!(audit::audit(required, duplicate)?.sha256 == sha,
                    "multiple different AMFI NAV reports; compare a directory with one report at a time");
            }
        }
        Ok::<_,anyhow::Error>(file)
    });
    let [
        nav,
        schemes,
        etfs,
        closed,
        debt,
        redeemed,
        default,
        new_debt,
        reconciliation,
    ] = required;
    Ok(serde_json::to_value(audit::compare([
        nav?,
        schemes?,
        etfs?,
        closed?,
        debt?,
        redeemed?,
        default?,
        new_debt?,
        reconciliation?,
    ])?)?)
}
