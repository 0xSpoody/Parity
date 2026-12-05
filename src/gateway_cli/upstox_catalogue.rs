use std::{path::PathBuf, time::Duration};

use anyhow::Result;
use parity_db::runtime::{AssetClass, upstox_preview::Preview};
use serde_json::json;

#[derive(clap::Args)]
#[command(group(clap::ArgGroup::new("source").required(true).args(["download", "edition"])))]
pub struct Args {
    /// Read each of the three documented public files once, into memory.
    #[arg(long)]
    download: bool,
    /// Use an operator-supplied local manifest with the three file digests.
    #[arg(long)]
    edition: Option<PathBuf>,
    /// Watch only the local manifest for newer editions.
    #[arg(long, requires = "edition", value_parser = clap::value_parser!(u64).range(1..=3600))]
    watch_seconds: Option<u64>,
    /// Search by name, symbol, ISIN or provider key. Repeat to measure several lookups.
    #[arg(long)]
    query: Vec<String>,
    #[arg(long, value_enum)]
    asset: Option<Asset>,
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..=2000))]
    samples: u32,
    /// Include source-backed discovery rows in the owner's local terminal output.
    #[arg(long, requires = "query")]
    show_rows: bool,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum Asset {
    Equity,
    Fund,
    Index,
}

impl From<Asset> for AssetClass {
    fn from(asset: Asset) -> Self {
        match asset {
            Asset::Equity => Self::Equity,
            Asset::Fund => Self::Fund,
            Asset::Index => Self::Benchmark,
        }
    }
}

fn emit(preview: &Preview, args: &Args) -> Result<()> {
    println!("{}", preview.report()?);
    println!("{}", preview.verify()?);
    for query in &args.query {
        println!(
            "{}",
            preview.search(
                query,
                args.asset.map(Into::into),
                args.samples as usize,
                args.show_rows
            )?
        );
    }
    Ok(())
}

pub async fn run(args: Args) -> Result<()> {
    let mut preview = Preview::default();
    if args.download {
        preview.download().await?;
        return emit(&preview, &args);
    }
    let edition = args.edition.as_ref().expect("clap requires a source");
    preview.local(edition)?;
    emit(&preview, &args)?;
    if let Some(seconds) = args.watch_seconds {
        let pause = Duration::from_secs(seconds);
        let mut had_error = false;
        loop {
            tokio::select! {
                signal = tokio::signal::ctrl_c() => { signal?; break; }
                _ = tokio::time::sleep(pause) => {}
            }
            match preview.local(edition) {
                Ok(true) => {
                    had_error = false;
                    emit(&preview, &args)?;
                }
                Ok(false) => had_error = false,
                Err(error) if !had_error => {
                    had_error = true;
                    eprintln!(
                        "{}",
                        json!({"outcome":"refresh-rejected","reason":error.to_string()})
                    );
                }
                Err(_) => {}
            }
        }
    }
    Ok(())
}
