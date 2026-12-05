use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use clap::Parser;
use parity_db::tejhq::{Client, Exchange, HistoryKind, Payload, Request};
use zeroize::Zeroizing;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    private_research: bool,
    #[arg(long)]
    keyless: bool,
    #[arg(long, requires = "keyless")]
    identity_sample: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(
        args.private_research,
        "TejHQ qualification is for individual private research"
    );
    let path = std::env::var_os("LOCALAPPDATA")
        .map(std::path::PathBuf::from)
        .context("LOCALAPPDATA is required")?
        .join("Parity/tejhq");
    let secret = if args.keyless {
        None
    } else {
        Some(Zeroizing::new(
            std::env::var("TEJHQ_API_KEY").context("launch through invoke-tejhq.ps1")?,
        ))
    };
    let client = Client::open(&path, secret.as_ref().map(|value| value.as_str()))?;
    drop(secret);
    let date = NaiveDate::from_ymd_opt(2025, 5, 28).expect("known trading date");
    let raw =
        |exchange| Request::History(HistoryKind::Raw, exchange, "RELIANCE".into(), date, date);
    if args.identity_sample {
        let history = client.fetch(&raw(Exchange::Nse)).await?;
        let snapshot = client
            .fetch(&Request::Snapshot(Exchange::Nse, date))
            .await?;
        let (Payload::Raw(rows), Payload::Snapshot(snapshot)) =
            (&history.payload, &snapshot.payload)
        else {
            anyhow::bail!("unexpected TejHQ sample shapes");
        };
        ensure!(
            snapshot
                .cash_bar("RELIANCE", "EQ", "INE002A01018")?
                .as_ref()
                == rows.first()
                && rows.len() == 1,
            "daily OHLCV differs from the unique dated venue listing"
        );
        println!(
            "NSE daily OHLCV agrees with unique symbol, series and ISIN in same-date snapshot"
        );
        return Ok(());
    }
    let mut requests = vec![
        ("status", Request::Status),
        ("nse_raw", raw(Exchange::Nse)),
        ("bse_raw", raw(Exchange::Bse)),
        ("nse_snapshot", Request::Snapshot(Exchange::Nse, date)),
        ("actions", Request::Actions("RELIANCE".into())),
    ];
    if !args.keyless {
        requests.extend([
            (
                "adjusted",
                Request::History(
                    HistoryKind::Adjusted,
                    Exchange::Nse,
                    "RELIANCE".into(),
                    date,
                    date,
                ),
            ),
            (
                "delivery",
                Request::History(
                    HistoryKind::Delivery,
                    Exchange::Nse,
                    "RELIANCE".into(),
                    date,
                    date,
                ),
            ),
            (
                "symbols",
                Request::Symbols(Exchange::Nse, "INE002A01018".into()),
            ),
        ]);
    }
    for (name, request) in requests {
        let started = std::time::Instant::now();
        let response = client
            .fetch(&request)
            .await
            .with_context(|| format!("TejHQ {name}"))?;
        let end_to_end = started.elapsed();
        let warmed = std::time::Instant::now();
        let repeat = client.fetch(&request).await?;
        ensure!(
            std::sync::Arc::ptr_eq(&response, &repeat),
            "expected warm in-process response"
        );
        println!(
            "{name} rows={} bytes={} upstream_body_ms={:.2} client_total_ms={:.2} warm_us={:.2}",
            response.payload.row_count(),
            response.bytes,
            response.elapsed.as_secs_f64() * 1_000.0,
            end_to_end.as_secs_f64() * 1_000.0,
            warmed.elapsed().as_secs_f64() * 1_000_000.0,
        );
        if let Payload::Status(date) = response.payload {
            println!("latest_trading_date={date}");
        }
    }
    Ok(())
}
