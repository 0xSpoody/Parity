use std::{
    io::{Read, Write},
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use parity_db::{
    analytics::{Session as Window, SessionKind},
    gateway as g,
    history::eod,
    market_data::{
        self as m,
        upstox::{
            DailyRequest, FetchError, HistoricalClient, MAX_MINUTE_BODY, MinuteRequest,
            session::{Selection, Session},
        },
    },
    runtime::{CatalogStore, Limits, ProviderPurpose, ProviderRoute},
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::{net::TcpListener, sync::watch};
use uuid::Uuid;
use zeroize::Zeroizing;

#[path = "upstox/forms.rs"]
mod forms;

#[derive(clap::Args)]
pub struct Args {
    config: PathBuf,
    #[arg(long, conflicts_with = "serve")]
    preflight: bool,
    #[arg(long, requires_all=["cert","key"])]
    serve: bool,
    #[arg(long)]
    cert: Option<PathBuf>,
    #[arg(long)]
    key: Option<PathBuf>,
    #[arg(long, default_value = "127.0.0.1:8790")]
    listen: SocketAddr,
    #[arg(long, requires = "serve")]
    scope_file: Option<PathBuf>,
    #[arg(long, requires = "serve")]
    stop_file: Option<PathBuf>,
    #[arg(long)]
    forming: bool,
    #[arg(long, requires = "serve")]
    measure: bool,
}

#[derive(serde::Serialize, Deserialize)]
pub(super) struct LiveScope {
    pub generation: Uuid,
    pub source: m::Source,
    pub catalog_version: i64,
    pub selections: Vec<(Uuid, Uuid)>,
    #[serde(default)]
    pub forming: bool,
    #[serde(default)]
    pub daily_forming: bool,
}

#[derive(clap::Args)]
pub struct CaptureDaily {
    #[arg(long)]
    route: Uuid,
    #[arg(long)]
    key: String,
    #[arg(long)]
    from: NaiveDate,
    #[arg(long)]
    through: NaiveDate,
    /// Write a raw response to a new file in the owner's private archive.
    #[arg(
        long,
        required_unless_present = "preflight",
        conflicts_with = "preflight"
    )]
    output: Option<PathBuf>,
    #[arg(long)]
    preflight: bool,
    #[arg(long, conflicts_with = "preflight")]
    scheduled: bool,
    #[arg(long)]
    backfill: bool,
}

#[derive(clap::Args)]
pub struct ImportMinutes {
    response: PathBuf,
}

pub async fn import_minutes(args: ImportMinutes) -> Result<()> {
    let response = args.response.canonicalize()?;
    let explicit = args.response.with_extension("json.receipt.json");
    let receipt_path = if explicit.is_file() {
        explicit
    } else {
        args.response.with_extension("receipt.json")
    }
    .canonicalize()?;
    ensure!(
        response.parent() == receipt_path.parent(),
        "minute response and receipt must share their private directory"
    );
    let bytes = bounded_read(&response, MAX_MINUTE_BODY as u64)?;
    let receipt = bounded_read(&receipt_path, 16 * 1024)?;
    let proof: eod::minutes::Capture = serde_json::from_slice(&receipt)?;
    let db = super::development::data_pool().await?;
    let scope = super::development::source_scope(&db).await?;
    let result = eod::Store::new(db, None)
        .import_minutes(&scope, &proof, &receipt_path, &receipt, &response, &bytes)
        .await?;
    println!("{}", serde_json::to_string(&result)?);
    Ok(())
}

fn bounded_read(path: &std::path::Path, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(limit + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= limit,
        "minute evidence exceeds its byte bound"
    );
    Ok(bytes)
}

async fn recover_minute_archive(
    conn: &mut sqlx::PgConnection,
    store: &eod::Store,
    scope: &str,
    archive: &std::path::Path,
    route: &eod::Route,
    dates: (NaiveDate, NaiveDate),
    current: bool,
) -> Result<Option<eod::minutes::Receipt>> {
    let prefix = minute_archive_prefix(route.listing_id, dates, current);
    let mut receipts = Vec::new();
    for entry in std::fs::read_dir(archive)? {
        let entry = entry?;
        let filename = entry.file_name();
        let filename = filename.to_string_lossy();
        if filename.starts_with(&prefix)
            && filename.ends_with(".receipt.json")
            && entry.file_type()?.is_file()
        {
            receipts.push(entry.path());
        }
    }
    recover_minute_receipts(conn, store, scope, route, dates, current, receipts).await
}

async fn recover_minute_receipts(
    conn: &mut sqlx::PgConnection,
    store: &eod::Store,
    scope: &str,
    route: &eod::Route,
    (from, through): (NaiveDate, NaiveDate),
    current: bool,
    mut receipts: Vec<PathBuf>,
) -> Result<Option<eod::minutes::Receipt>> {
    receipts.sort_unstable();
    for receipt_path in receipts.into_iter().rev().take(8) {
        let receipt = bounded_read(&receipt_path, 16 * 1024)?;
        let proof: eod::minutes::Capture = serde_json::from_slice(&receipt)?;
        ensure!(
            proof.route == route.id
                && proof.listing == route.listing_id
                && proof.from == from
                && proof.through == through
                && proof.requested_at.is_some() == current,
            "archived minute proof conflicts with its route or date"
        );
        if !current && proof.records == 0 {
            continue;
        }
        let (format, revision) = proof.response_evidence();
        let recorded: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM history_slice.minute_capture c
            JOIN source.artifact a ON a.id=c.response_id WHERE c.route_id=$1 AND c.first_date=$2 AND c.last_date=$3
                AND a.format_version=$4 AND a.source_revision=$5)")
            .bind(route.id).bind(from).bind(through).bind(format).bind(revision).fetch_one(&mut *conn).await?;
        if recorded {
            continue;
        }
        let response_path = receipt_path.with_extension("").with_extension("json");
        let bytes = bounded_read(&response_path, MAX_MINUTE_BODY as u64)?;
        return Ok(Some(
            store
                .import_minutes(
                    scope,
                    &proof,
                    &receipt_path,
                    &receipt,
                    &response_path,
                    &bytes,
                )
                .await?,
        ));
    }
    Ok(None)
}

fn minute_archive_prefix(
    listing: Uuid,
    (from, through): (NaiveDate, NaiveDate),
    current: bool,
) -> String {
    if from != through {
        return format!("upstox-month-{listing}-{from}-{through}-");
    }
    let kind = if current { "intraday" } else { "minute" };
    format!("upstox-{kind}-{listing}-{from}-")
}

async fn save_minute_capture(
    store: &eod::Store,
    scope: &str,
    archive: &std::path::Path,
    route: &eod::Route,
    request: &MinuteRequest<'_>,
    capture: m::upstox::MinuteCapture,
    requested_at: Option<DateTime<Utc>>,
) -> Result<eod::minutes::Receipt> {
    let observed_at = Utc::now();
    store.preflight_minutes(scope, route, request).await?;
    let proof = eod::minutes::Capture {
        source: (if requested_at.is_some() {
            request.intraday_url()?
        } else {
            request.url()?
        })
        .to_string(),
        observed_at,
        requested_at,
        bytes: capture.response.len(),
        sha256: hex::encode(Sha256::digest(&capture.response)),
        key: request.instrument_key.to_owned(),
        frame: "1m".into(),
        from: request.from,
        through: request.through,
        route: route.id,
        listing: route.listing_id,
        records: capture.bars.len(),
    };
    let stem = format!(
        "{}{}",
        minute_archive_prefix(
            route.listing_id,
            (request.from, request.through),
            requested_at.is_some()
        ),
        observed_at.timestamp_millis()
    );
    let body_path = archive.join(format!("{stem}.json"));
    let receipt_path = archive.join(format!("{stem}.receipt.json"));
    let receipt = serde_json::to_vec(&proof)?;
    for (path, bytes) in [
        (&body_path, capture.response.as_slice()),
        (&receipt_path, receipt.as_slice()),
    ] {
        let mut file = tempfile::NamedTempFile::new_in(archive)?;
        file.write_all(bytes)?;
        file.as_file().sync_all()?;
        file.persist_noclobber(path)?;
    }
    store
        .import_minutes(
            scope,
            &proof,
            &receipt_path,
            &receipt,
            &body_path,
            &capture.response,
        )
        .await
}

#[derive(clap::Args)]
pub struct SyncMinutes {
    #[arg(long)]
    route: Uuid,
    #[arg(long)]
    key: String,
    #[arg(long)]
    from: NaiveDate,
    #[arg(long)]
    through: NaiveDate,
    #[arg(long)]
    archive: PathBuf,
    #[arg(long,value_parser=clap::value_parser!(u64).range(30..=3600))]
    watch_seconds: Option<u64>,
    #[arg(long, conflicts_with = "recheck")]
    current_session: bool,
    #[arg(long, conflicts_with = "watch_seconds")]
    recheck: bool,
    #[arg(long, conflicts_with = "watch_seconds")]
    preflight: bool,
    #[arg(long, requires = "preflight")]
    daily_plan: bool,
    /// Plan or run one bounded batch of closed RELIANCE sessions, newest first.
    #[arg(long, conflicts_with_all = ["current_session", "recheck", "watch_seconds"])]
    backfill: bool,
    #[arg(long, default_value_t = 8, value_parser=clap::value_parser!(u32).range(1..=8))]
    batch_days: u32,
}

const DUE_DAILY: &str = "SELECT d.trading_date FROM reference.trading_day d
 WHERE d.calendar_id=$2 AND upper_inf(d.recorded_during) AND d.trading_date BETWEEN $3 AND $4
   AND (SELECT max(upper(session_during)) FROM reference.trading_session WHERE day_id=d.id)
        < statement_timestamp()-interval '10 minutes'
   AND NOT EXISTS(SELECT FROM history_slice.eod_bar b WHERE b.route_id=$1 AND b.trading_date=d.trading_date)
   AND NOT EXISTS(SELECT FROM history_slice.upstox_daily_retry p WHERE p.route_id=$1
       AND p.trading_date=d.trading_date AND p.retry_after>statement_timestamp())
 ORDER BY d.trading_date DESC LIMIT $5";

// A complete dated capture covers every regular minute of the calendar revision
// it was validated against. Only inspect bars for uncovered or revised days.
const DUE_MINUTES: &str = "SELECT d.trading_date,false FROM reference.trading_day d
 WHERE d.calendar_id=$2 AND upper_inf(d.recorded_during) AND d.trading_date BETWEEN $3 AND $4
   AND (SELECT max(upper(session_during)) FROM reference.trading_session WHERE day_id=d.id
        AND session_code='regular') < statement_timestamp()-interval '10 minutes'
   AND CASE
       WHEN $5 THEN true
       WHEN EXISTS(SELECT FROM history_slice.minute_sync_progress p WHERE p.route_id=$1
           AND p.trading_date=d.trading_date AND p.retry_after > statement_timestamp()) THEN false
       WHEN EXISTS(SELECT FROM history_slice.minute_capture c JOIN source.artifact a ON a.id=c.response_id
           WHERE c.route_id=$1 AND c.first_date<=d.trading_date AND c.last_date>=d.trading_date
             AND c.rows_missing=0 AND c.rows_seen>0 AND c.observed_at>=lower(d.recorded_during)
             AND a.format_version='upstox-minute-response-v3') THEN false
       ELSE EXISTS(SELECT FROM reference.trading_session s
           CROSS JOIN LATERAL (
             SELECT count(*) AS minutes, bool_or(a.format_version='upstox-intraday-response-v3') AS interim
             FROM (
               SELECT DISTINCT ON (b.start_at) b.evidence_id
               FROM history_slice.minute_bar b
               WHERE b.route_id=$1 AND b.session_id=s.id
                 AND b.start_at>=lower(s.session_during) AND b.start_at<upper(s.session_during)
               ORDER BY b.start_at,b.edition DESC
             ) latest
             JOIN source.evidence e ON e.id=latest.evidence_id
             JOIN source.artifact a ON a.id=e.artifact_id
           ) coverage
           WHERE s.day_id=d.id AND s.session_code='regular'
             AND (coverage.minutes < ceil(extract(epoch FROM upper(s.session_during)-lower(s.session_during))/60)
                  OR coverage.interim))
       END";

const DUE_CURRENT_MINUTES: &str = "SELECT d.trading_date,true FROM reference.trading_day d
 WHERE $6 AND d.calendar_id=$2 AND upper_inf(d.recorded_during) AND d.trading_date BETWEEN $3 AND $4
   AND d.trading_date=(statement_timestamp() AT TIME ZONE $7)::date
   AND (EXISTS(SELECT FROM reference.trading_session s WHERE s.day_id=d.id AND s.session_code='regular'
       AND statement_timestamp() >= lower(s.session_during)+interval '1 minute 2 seconds'
       AND statement_timestamp() < upper(s.session_during))
     OR EXISTS(SELECT FROM reference.trading_session s WHERE s.day_id=d.id AND s.session_code='regular'
       AND upper(s.session_during) BETWEEN statement_timestamp()-interval '10 minutes' AND statement_timestamp()
       AND NOT EXISTS(SELECT FROM history_slice.minute_bar b WHERE b.route_id=$1 AND b.session_id=s.id
          AND b.start_at >= upper(s.session_during)-interval '1 minute')))
   AND NOT EXISTS(SELECT FROM history_slice.minute_sync_progress p WHERE p.route_id=$1
       AND p.trading_date=d.trading_date AND p.retry_after > statement_timestamp())";

async fn next_cooldown(
    db: &sqlx::PgPool,
    args: &SyncMinutes,
    daily: bool,
) -> Result<Option<DateTime<Utc>>> {
    let sql = if daily {
        "SELECT min(p.retry_after) FROM history_slice.upstox_daily_retry p WHERE p.route_id=$1
          AND p.trading_date BETWEEN $2 AND $3 AND p.retry_after>statement_timestamp()
          AND NOT EXISTS(SELECT FROM history_slice.eod_bar b
              WHERE b.route_id=p.route_id AND b.trading_date=p.trading_date)"
    } else {
        "SELECT min(p.retry_after) FROM history_slice.minute_sync_progress p WHERE p.route_id=$1
          AND p.trading_date BETWEEN $2 AND $3 AND p.retry_after>statement_timestamp()
          AND NOT EXISTS(SELECT FROM history_slice.minute_capture c JOIN source.artifact a ON a.id=c.response_id
              WHERE c.route_id=p.route_id AND p.trading_date BETWEEN c.first_date AND c.last_date
               AND c.rows_missing=0 AND a.format_version='upstox-minute-response-v3')"
    };
    Ok(sqlx::query_scalar(sql)
        .bind(args.route)
        .bind(args.from)
        .bind(args.through)
        .fetch_one(db)
        .await?)
}

fn newest_minute_window(
    dates: &[(NaiveDate, bool)],
) -> Option<(NaiveDate, NaiveDate, Vec<NaiveDate>)> {
    let through = dates.first()?.0;
    let month = through.with_day(1)?;
    let sessions: Vec<_> = dates
        .iter()
        .map(|&(day, _)| day)
        .take_while(|&day| day >= month)
        .collect();
    Some((*sessions.last()?, through, sessions))
}

pub async fn sync_minutes(args: SyncMinutes) -> Result<()> {
    ensure!(
        (0..if args.backfill { 3660 } else { 366 })
            .contains(&(args.through - args.from).num_days())
            && (!args.recheck || args.from == args.through),
        "invalid minute sync window"
    );
    let direction = if args.backfill { "DESC" } else { "ASC" };
    let due = format!(
        "{DUE_CURRENT_MINUTES} UNION ALL {DUE_MINUTES} ORDER BY 2 DESC,1 {direction} LIMIT $8"
    );
    let db = super::development::data_pool().await?;
    let scope = super::development::source_scope(&db).await?;
    let store = eod::Store::new(db.clone(), None);
    let route = store.route(args.route).await?;
    let archive = if args.preflight {
        args.archive.clone()
    } else {
        args.archive.canonicalize()?
    };
    ensure!(
        args.from >= route.from_date && route.until_date.is_none_or(|until| args.through < until),
        "sync window exceeds the reviewed route"
    );
    if args.backfill {
        let review = store
            .preflight_reliance_backfill(
                &scope,
                &route,
                &DailyRequest {
                    instrument_key: &args.key,
                    from: args.from,
                    through: args.through,
                },
                args.daily_plan,
            )
            .await;
        if let Err(err) = review {
            if args.preflight {
                let reason = match err.to_string().as_str() {
                    "backfill requires current source rights" => {
                        "Current source permissions or minute route are missing"
                    }
                    "historical acquisition requires a complete reviewed calendar window and closed sessions" => {
                        "Exchange calendar coverage or session close is unverified"
                    }
                    "Upstox historical key is unverified for the requested dates" => {
                        "Date-valid Upstox mapping is missing"
                    }
                    "backfill requires reviewed listing terms for every requested date" => {
                        "Date-valid listing terms are missing"
                    }
                    "pre-bonus RELIANCE history requires verified price and volume treatment and a separate adjusted series" => {
                        "Adjusted prices and volumes need a separately reviewed series"
                    }
                    _ => return Err(err),
                };
                println!(
                    "{}",
                    serde_json::json!({"route":route.id,"blocked_reason":reason,"upstream_requests":0})
                );
                return Ok(());
            }
            return Err(err);
        }
    }
    let mut client = None;
    if args.daily_plan {
        let dates: Vec<NaiveDate> = sqlx::query_scalar(DUE_DAILY)
            .bind(route.id)
            .bind(route.calendar_id)
            .bind(args.from)
            .bind(args.through)
            .bind(if args.backfill { 3660_i64 } else { 8_i64 })
            .fetch_all(&db)
            .await?;
        for &date in dates.iter().filter(|_| !args.backfill) {
            store
                .preflight_upstox(
                    &scope,
                    &route,
                    &DailyRequest {
                        instrument_key: &args.key,
                        from: date,
                        through: date,
                    },
                )
                .await?;
        }
        let cooldown = next_cooldown(&db, &args, true).await?;
        println!(
            "{}",
            serde_json::json!({"route":route.id,"daily_due":dates,"next_cooldown_end":cooldown,"upstream_requests":0})
        );
        return Ok(());
    }
    if args.backfill && !args.preflight {
        return sync_bulk_minutes(&db, &store, &scope, &route, &args, &archive, &due).await;
    }
    loop {
        let dates: Vec<(NaiveDate, bool)> = sqlx::query_as(&due)
            .bind(route.id)
            .bind(route.calendar_id)
            .bind(args.from)
            .bind(args.through)
            .bind(args.recheck)
            .bind(args.current_session)
            .bind(&route.timezone)
            .bind(if args.backfill {
                3660_i64
            } else {
                i64::from(args.batch_days)
            })
            .fetch_all(&db)
            .await?;
        if args.preflight {
            for (date, _) in dates.iter().filter(|_| !args.backfill) {
                store
                    .preflight_minutes(
                        &scope,
                        &route,
                        &MinuteRequest {
                            instrument_key: &args.key,
                            from: *date,
                            through: *date,
                        },
                    )
                    .await?;
            }
            let cooldown = next_cooldown(&db, &args, false).await?;
            let window = args.backfill.then(|| newest_minute_window(&dates)).flatten()
                .map(|(from,through, sessions)| serde_json::json!({"from":from,"through":through,"trading_dates":sessions.len()}));
            println!(
                "{}",
                serde_json::json!({"route":route.id,"due":dates.iter().map(|(date,_)| date).collect::<Vec<_>>(),
                    "current_session_due":dates.iter().any(|(_,current)| *current),"next_window":window,"next_cooldown_end":cooldown,"upstream_requests":0})
            );
            return Ok(());
        }
        if dates.is_empty() && args.watch_seconds.is_none() {
            let cooldown = next_cooldown(&db, &args, false).await?;
            println!(
                "{}",
                serde_json::json!({"route":route.id,"due":[],"next_cooldown_end":cooldown,"upstream_requests":0})
            );
            return Ok(());
        }
        for (date, current) in dates {
            let mut lease = db.begin().await?;
            let lock_key = format!("parity-minute-sync:{}:{date}", route.id);
            let acquired: bool =
                sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))")
                    .bind(lock_key)
                    .fetch_one(&mut *lease)
                    .await?;
            if !acquired {
                continue;
            }
            let still_due: Option<(NaiveDate, bool)> = sqlx::query_as(&due)
                .bind(route.id)
                .bind(route.calendar_id)
                .bind(date)
                .bind(date)
                .bind(args.recheck)
                .bind(args.current_session)
                .bind(&route.timezone)
                .bind(i64::from(args.batch_days))
                .fetch_optional(&mut *lease)
                .await?;
            if still_due != Some((date, current)) {
                continue;
            }
            let request = MinuteRequest {
                instrument_key: &args.key,
                from: date,
                through: date,
            };
            store.preflight_minutes(&scope, &route, &request).await?;
            if let Some(recovered) = recover_minute_archive(
                &mut lease,
                &store,
                &scope,
                &archive,
                &route,
                (date, date),
                current,
            )
            .await?
            {
                lease.commit().await?;
                println!(
                    "{}",
                    serde_json::json!({"date":date,"recovered":true,"upstream_requests":0,"receipt":recovered})
                );
                continue;
            }
            if client.is_none() {
                client = Some(client_from_environment(db.clone())?);
            }
            let client = client.as_ref().unwrap();
            let dated = !current;
            let mut current = current;
            let mut requested_at = Utc::now();
            let mut requests = 1;
            let mut result = client.capture_minute(&request, current).await;
            if dated && result.as_ref().is_ok_and(|capture| capture.bars.is_empty()) {
                let can_fallback: bool = sqlx::query_scalar("SELECT $2=(statement_timestamp() AT TIME ZONE $3)::date
                   AND NOT EXISTS(SELECT FROM history_slice.minute_capture c JOIN source.artifact a ON a.id=c.response_id
                     WHERE c.route_id=$1 AND c.first_date=$2 AND c.last_date=$2 AND c.rows_seen>0 AND c.rows_missing=0
                       AND a.format_version='upstox-intraday-response-v3' AND c.observed_at >= (
                         SELECT max(upper(s.session_during)) FROM reference.trading_session s
                         JOIN reference.trading_day d ON d.id=s.day_id WHERE d.calendar_id=$4 AND d.trading_date=$2
                           AND upper_inf(d.recorded_during) AND s.session_code='regular'))")
                    .bind(route.id).bind(date).bind(&route.timezone).bind(route.calendar_id).fetch_one(&mut *lease).await?;
                if can_fallback && args.current_session {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    current = true;
                    requested_at = Utc::now();
                    result = client.capture_minute(&request, true).await;
                    requests += 1;
                }
                if result.as_ref().is_ok_and(|capture| capture.bars.is_empty()) {
                    result = Err(FetchError::Decode(anyhow::anyhow!(
                        "HTTP 200 with zero candles; completed minute archive is not yet available"
                    )));
                }
            }
            let retry_seconds = match &result {
                Err(FetchError::Cooldown(delay)) => delay.as_secs().clamp(60, 86_400),
                _ if !dated => 55,
                _ => 900,
            };
            let retry_at = Utc::now() + chrono::TimeDelta::seconds(retry_seconds as i64);
            sqlx::query("INSERT INTO history_slice.minute_sync_progress(route_id,trading_date,retry_after)
                VALUES($1,$2,clock_timestamp()+make_interval(secs=>$3)) ON CONFLICT(route_id,trading_date) DO UPDATE
                SET attempts=least(history_slice.minute_sync_progress.attempts::bigint+1,2147483647)::integer,retry_after=excluded.retry_after")
                .bind(route.id).bind(date).bind(retry_seconds as f64).execute(&mut *lease).await?;
            if let Ok(capture) = result {
                let imported = save_minute_capture(
                    &store,
                    &scope,
                    &archive,
                    &route,
                    &request,
                    capture,
                    current.then_some(requested_at),
                )
                .await?;
                lease.commit().await?;
                println!(
                    "{}",
                    serde_json::json!({"date":date,"source":if current {"intraday"} else {"dated"},
                    "upstream_requests":requests,"http_status":200,"receipt":imported})
                );
            } else if let Err(error) = result {
                lease.commit().await?;
                if args.watch_seconds.is_none() {
                    return Err(error).context(format!(
                        "Upstox minutes {date} remain due; retry at {retry_at}"
                    ));
                }
                eprintln!("Upstox minutes {date}: {error}");
                if matches!(
                    error,
                    FetchError::Cooldown(_)
                        | FetchError::Response(_)
                        | FetchError::HistoricalWindowRejected(_)
                        | FetchError::QuotaUnavailable
                ) {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        let Some(delay) = args.watch_seconds else {
            return Ok(());
        };
        tokio::select! { result = tokio::signal::ctrl_c() => return Ok(result?), _ = tokio::time::sleep(Duration::from_secs(delay)) => {} }
    }
}

async fn sync_bulk_minutes(
    db: &sqlx::PgPool,
    store: &eod::Store,
    scope: &str,
    route: &eod::Route,
    args: &SyncMinutes,
    archive: &std::path::Path,
    due: &str,
) -> Result<()> {
    let mut lease = db.begin().await?;
    let locked: bool =
        sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))")
            .bind(format!("parity-bulk-minute:{}", route.id))
            .fetch_one(&mut *lease)
            .await?;
    ensure!(
        locked,
        "another RELIANCE bulk minute worker is active for this route"
    );
    // A response may have reached disk before its transaction failed. Recover it
    // even during the upstream cooldown and before choosing another date window.
    let prefix = format!("upstox-month-{}-", route.listing_id);
    let single_prefix = format!("upstox-minute-{}-", route.listing_id);
    let mut saved = std::collections::BTreeMap::<_, Vec<_>>::new();
    for entry in std::fs::read_dir(archive)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str().filter(|name| name.ends_with(".receipt.json")) else {
            continue;
        };
        let (stem, single) = if let Some(stem) = name.strip_prefix(&prefix) {
            (stem, false)
        } else if let Some(stem) = name.strip_prefix(&single_prefix) {
            (stem, true)
        } else {
            continue;
        };
        if entry.file_type()?.is_file()
            && let Some(from) = stem
                .get(..10)
                .and_then(|date| date.parse::<NaiveDate>().ok())
            && let Some(through) = if single {
                Some(from)
            } else {
                stem.get(11..21)
                    .and_then(|date| date.parse::<NaiveDate>().ok())
            }
            && args.from <= from
            && through <= args.through
        {
            saved.entry((from, through)).or_default().push(entry.path());
        }
    }
    for ((from, through), receipts) in saved.into_iter().rev() {
        if let Some(receipt) = recover_minute_receipts(
            &mut lease,
            store,
            scope,
            route,
            (from, through),
            false,
            receipts,
        )
        .await?
        {
            lease.commit().await?;
            println!(
                "{}",
                serde_json::json!({"from":from,"through":through,"recovered":true,"upstream_requests":0,"receipt":receipt})
            );
            return Ok(());
        }
    }
    let dates: Vec<(NaiveDate, bool)> = sqlx::query_as(due)
        .bind(route.id)
        .bind(route.calendar_id)
        .bind(args.from)
        .bind(args.through)
        .bind(false)
        .bind(false)
        .bind(&route.timezone)
        .bind(3660_i64)
        .fetch_all(&mut *lease)
        .await?;
    let Some((from, through, eligible)) = newest_minute_window(&dates) else {
        println!("{}", serde_json::json!({"due":[],"upstream_requests":0}));
        return Ok(());
    };
    let request = MinuteRequest {
        instrument_key: &args.key,
        from,
        through,
    };
    store.preflight_minutes(scope, route, &request).await?;
    if let Some(receipt) = recover_minute_archive(
        &mut lease,
        store,
        scope,
        archive,
        route,
        (from, through),
        false,
    )
    .await?
    {
        lease.commit().await?;
        println!(
            "{}",
            serde_json::json!({"from":from,"through":through,"recovered":true,"upstream_requests":0,"receipt":receipt})
        );
        return Ok(());
    }
    let client = client_from_environment(db.clone())?;
    eprintln!(
        "RELIANCE minute acquisition {from} through {through} ({} sessions due)",
        eligible.len()
    );
    let result = client.capture_minute(&request, false).await;
    let retry = match &result {
        Err(FetchError::Cooldown(delay)) => delay.as_secs().clamp(60, 86_400),
        _ => 900,
    };
    let retry_at = Utc::now() + chrono::TimeDelta::seconds(retry as i64);
    sqlx::query("INSERT INTO history_slice.minute_sync_progress(route_id,trading_date,retry_after)
        SELECT $1,d,clock_timestamp()+make_interval(secs=>$3) FROM unnest($2::date[]) d
        ON CONFLICT(route_id,trading_date) DO UPDATE SET retry_after=excluded.retry_after,
          attempts=least(history_slice.minute_sync_progress.attempts::bigint+1,2147483647)::integer")
        .bind(route.id).bind(&eligible).bind(retry as f64).execute(&mut *lease).await?;
    let receipt = match result {
        Err(error @ FetchError::RequestTransport { .. }) => {
            // Only this monthly window is cooling down. Keeping the outcome
            // structured lets the supervisor continue with other eligible dates.
            lease.commit().await?;
            eprintln!("RELIANCE minutes {from} through {through}: {error}; retry at {retry_at}");
            println!(
                "{}",
                serde_json::json!({"from":from,"through":through,"upstream_requests":1,
                    "status":"transport_retry","next_cooldown_end":retry_at})
            );
            return Ok(());
        }
        Ok(capture) if !capture.bars.is_empty() => {
            let received = capture.bars.len();
            save_minute_capture(store, scope, archive, route, &request, capture, None)
                .await
                .with_context(|| {
                    format!("local minute archive/import failed after HTTP 200 ({received} rows)")
                })
                .map(|receipt| (receipt, received))
        }
        Ok(_) => Err(anyhow::anyhow!(
            "Upstox returned HTTP 200 with zero completed minute candles"
        )),
        Err(error) => Err(error.into()),
    };
    lease.commit().await?;
    let (receipt, received) = receipt.with_context(|| {
        format!("RELIANCE minutes {from} through {through}; retry at {retry_at}")
    })?;
    println!(
        "{}",
        serde_json::json!({"from":from,"through":through,"upstream_requests":1,"http_status":200,
            "sessions_due_before":eligible.len(),"next_retry_at":(receipt.missing > 0).then_some(retry_at),
            "archived_rows":received,"auction_rows":received-receipt.rows,"receipt":receipt})
    );
    Ok(())
}

fn client_from_environment(db: sqlx::PgPool) -> Result<HistoricalClient> {
    let token = Zeroizing::new(
        std::env::var("PARITY_UPSTOX_ANALYTICS_TOKEN")
            .context("the Parity process requires PARITY_UPSTOX_ANALYTICS_TOKEN")?,
    );
    HistoricalClient::with_shared_quota(&token, db)
}

pub async fn capture_daily(args: CaptureDaily) -> Result<()> {
    let db = super::development::data_pool().await?;
    let scope = super::development::source_scope(&db).await?;
    let store = eod::Store::new(db.clone(), None);
    let route = store.route(args.route).await?;
    let request = DailyRequest {
        instrument_key: &args.key,
        from: args.from,
        through: args.through,
    };
    if args.backfill {
        store
            .preflight_reliance_backfill(&scope, &route, &request, true)
            .await?;
    }
    store.preflight_upstox(&scope, &route, &request).await?;
    if args.preflight {
        println!(
            "{}",
            serde_json::json!({"authorized":true,"route":route.id,"upstream_requests":0})
        );
        return Ok(());
    }
    let output = args.output.context("a private output file is required")?;
    ensure!(!output.exists(), "the capture output already exists");
    let directory = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let client = client_from_environment(db.clone())?;
    if args.scheduled {
        ensure!(
            args.backfill || args.from == args.through,
            "a multi-session scheduled capture requires reviewed backfill"
        );
        let mut reservation = db.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))")
            .bind(format!("parity-upstox-daily:{}", route.id))
            .execute(&mut *reservation)
            .await?;
        let admitted: Vec<NaiveDate> = sqlx::query_scalar("INSERT INTO history_slice.upstox_daily_retry AS p (route_id,trading_date,retry_after)
            SELECT $1,d.trading_date,clock_timestamp()+interval '15 minutes' FROM reference.trading_day d
            WHERE d.calendar_id=$2 AND d.trading_date BETWEEN $3 AND $4 AND upper_inf(d.recorded_during)
              AND d.allows_sessions AND NOT EXISTS(SELECT FROM history_slice.eod_bar b
                WHERE b.route_id=$1 AND b.trading_date=d.trading_date)
            ON CONFLICT(route_id,trading_date) DO UPDATE SET retry_after=excluded.retry_after
            WHERE p.retry_after<=clock_timestamp() RETURNING trading_date")
            .bind(route.id).bind(route.calendar_id).bind(args.from).bind(args.through).fetch_all(&mut *reservation).await?;
        ensure!(
            !admitted.is_empty(),
            "daily window is complete or retrying after its stored cooldown"
        );
        reservation.commit().await?;
    }
    let started = Instant::now();
    if args.scheduled {
        eprintln!(
            "RELIANCE daily acquisition {} through {}",
            request.from, request.through
        );
    }
    let capture = client.capture_daily(&request).await.with_context(|| {
        format!(
            "Upstox daily history {} through {}",
            request.from, request.through
        )
    })?;
    let observed_at = Utc::now();
    let request_ms = 1_000.0 * started.elapsed().as_secs_f64();
    ensure!(
        !capture.bars.is_empty(),
        "Upstox returned HTTP 200 with zero daily candles for {} through {}",
        request.from,
        request.through
    );
    store.preflight_upstox(&scope, &route, &request).await?;
    let mut staging = tempfile::NamedTempFile::new_in(directory)?;
    staging.write_all(&capture.response)?;
    staging.as_file().sync_all()?;
    staging.persist_noclobber(output)?;
    let digest = hex::encode(Sha256::digest(&capture.response));
    println!(
        "{}",
        serde_json::json!({"route":route.id,"instrument_key":args.key,
        "from":request.from,"through":request.through,"observed_at":observed_at,
        "response_sha256":digest,"response_bytes":capture.response.len(),"candles":capture.bars.len(),
            "http_status":200,"upstream_requests":1,"first_date":capture.bars.first().map(|row| row.trading_date),
        "last_date":capture.bars.last().map(|row| row.trading_date),"request_ms":request_ms})
    );
    Ok(())
}

pub async fn capture_benchmark(args: CaptureDaily) -> Result<()> {
    use m::upstox::BenchmarkDailyRequest;
    ensure!(
        !args.scheduled && !args.backfill,
        "benchmark history needs an explicitly selected range"
    );
    let db = super::development::data_pool().await?;
    let scope = super::development::source_scope(&db).await?;
    let store = eod::Store::new(db.clone(), None);
    let request = BenchmarkDailyRequest {
        instrument_key: &args.key,
        from: args.from,
        through: args.through,
    };
    store
        .benchmark_capture_admit(&scope, args.route, &request)
        .await?;
    if args.preflight {
        println!(
            "{}",
            serde_json::json!({"authorized":true,"route":args.route,"upstream_requests":0})
        );
        return Ok(());
    }
    let output = args.output.context("a private output file is required")?;
    ensure!(!output.exists(), "benchmark capture output already exists");
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    let packet = client_from_environment(db)?
        .capture_benchmark(&request)
        .await?;
    let observed_at = Utc::now();
    let bars = request.decode(&packet)?;
    ensure!(
        !bars.is_empty(),
        "Upstox returned no benchmark observations"
    );
    store
        .benchmark_capture_admit(&scope, args.route, &request)
        .await?;
    let mut staging = tempfile::NamedTempFile::new_in(parent)?;
    staging.write_all(&packet)?;
    staging.as_file().sync_all()?;
    staging.persist_noclobber(&output)?;
    let path = output.canonicalize()?;
    let inserted = store
        .persist_benchmark(&scope, args.route, &request, &packet, &path, observed_at)
        .await?;
    println!(
        "{}",
        serde_json::json!({"route":args.route,"instrument_key":args.key,"from":args.from,
        "through":args.through,"observed_at":observed_at,"response_sha256":hex::encode(Sha256::digest(&packet)),
        "response_bytes":packet.len(),"candles":bars.len(),"inserted":inserted})
    );
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    source: m::Source,
    namespace: Uuid,
    capability: Uuid,
    selections: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    key: String,
    instrument: Uuid,
    listing: Uuid,
    segment: Uuid,
    venue: Uuid,
    #[serde(default)]
    background_ohlc: bool,
}

pub async fn run(args: Args) -> Result<()> {
    ensure!(
        args.preflight || args.serve,
        "select --preflight or --serve"
    );
    ensure!(
        args.listen.ip().is_loopback(),
        "Upstox host must use loopback"
    );
    let config: Config = eod::read_manifest(&args.config)?;
    ensure!(
        (1..=200).contains(&config.selections.len()),
        "invalid Upstox selection count"
    );
    ensure!(
        !args.forming
            || config.selections.len() * (1 + forms::frames().count()) <= g::MAX_SUBSCRIPTIONS,
        "forming quote and candle selectors exceed the gateway limit"
    );
    let db = super::development::data_pool().await?;
    let scope = super::development::source_scope(&db).await?;
    let route = ProviderRoute {
        provider: config.source.provider,
        capability: config.capability,
        namespace: config.namespace,
        purpose: ProviderPurpose::MarketData,
    };
    let lifetime = Duration::from_secs(8 * 3600);
    let age = lifetime;
    let store = Arc::new(CatalogStore::new(Limits::default(), vec![route]));
    store.refresh(&mut *db.acquire().await?).await?;
    let mut last_wait = None;
    let (selections, calendars, next_open) = loop {
        let mut selections = Vec::with_capacity(config.selections.len());
        let mut calendars = std::collections::HashMap::with_capacity(config.selections.len());
        let mut next_open = None;
        for (index, entry) in config.selections.iter().enumerate() {
            let windows: Vec<(NaiveDate, DateTime<Utc>, DateTime<Utc>, Uuid)> = sqlx::query_as(
            "SELECT d.trading_date,lower(t.session_during),upper(t.session_during),d.calendar_id
             FROM reference.segment s JOIN reference.trading_day d ON d.calendar_id=s.calendar_id
             JOIN reference.trading_session t ON t.day_id=d.id
             WHERE s.id=$1 AND upper_inf(d.recorded_during) AND t.session_code='regular'
               AND upper(t.session_during)>statement_timestamp()
               AND EXISTS(SELECT FROM history_slice.eod_route r JOIN source.dataset ds ON ds.id=r.dataset_id
                   WHERE r.listing_id=$2 AND r.instrument_id=$3 AND r.valid_during @> d.trading_date
                     AND ds.provider_id=$4 AND ds.code='historical-daily-v3')
               ORDER BY lower(t.session_during) LIMIT 1",
        )
        .bind(entry.segment)
        .bind(entry.listing)
        .bind(entry.instrument)
        .bind(config.source.provider)
        .fetch_all(&db)
        .await?;
            if let [(date, open, close, calendar)] = windows.as_slice() {
                if *open > Utc::now() {
                    next_open =
                        Some(next_open.map_or(*open, |prior: DateTime<Utc>| prior.min(*open)));
                    if args.stop_file.is_some() {
                        continue;
                    }
                    anyhow::bail!("Upstox selection lacks one current regular calendar window");
                }
                let id = u32::try_from(index + 1)?;
                let window = Window {
                    id,
                    volume_session: id,
                    date: *date,
                    kind: SessionKind::Regular,
                    open: *open,
                    close: *close,
                };
                selections.push(Selection {
                    instrument_key: &entry.key,
                    route,
                    venue: entry.venue,
                    segment: entry.segment,
                    instrument: entry.instrument,
                    listing: entry.listing,
                    window,
                });
                calendars.insert(entry.listing, (*calendar, window));
            } else if args.stop_file.is_none() {
                anyhow::bail!("Upstox selection lacks one current regular calendar window");
            }
        }
        if !selections.is_empty() {
            break (selections, calendars, next_open);
        }
        let wait = Some(next_open);
        if last_wait != wait {
            match next_open {
                Some(open) => println!("PARITY_UPSTOX_WAITING_FOR_REVIEWED_SESSION {open}"),
                None => println!("PARITY_UPSTOX_NO_REVIEWED_FUTURE_SESSION"),
            }
            last_wait = wait;
        }
        let next_review = Utc::now() + chrono::TimeDelta::minutes(1);
        let until = next_open.map_or(next_review, |open| open.min(next_review));
        if stop_requested(args.stop_file.clone(), until).await?
            || args.stop_file.as_ref().is_some_and(|file| file.is_file())
        {
            return Ok(());
        }
        store.refresh(&mut *db.acquire().await?).await?;
    };
    let mut session = Session::authorize_native(
        db.clone(),
        &scope,
        config.source,
        &store,
        &selections,
        age,
        lifetime,
    )
    .await?;
    let bindings: Vec<_> = session.bindings().collect();
    let history_scales: std::collections::HashMap<_, _> = bindings
        .iter()
        .filter_map(|binding| Some((binding.listing?, i16::from(binding.precision.price_scale))))
        .collect();
    let keys: Vec<_> = bindings
        .iter()
        .map(|b| g::Key::new(*b, g::Field::Quote))
        .collect();
    let quote_grant = g::DatasetGrant::open(db.clone(), &scope, &keys, lifetime).await?;
    let forming = if args.forming {
        Some(forms::Forming::new(bindings.iter().filter_map(
            |&binding| {
                let (calendar, window) = calendars.get(&binding.listing?)?;
                Some((binding, *calendar, *window))
            },
        ))?)
    } else {
        None
    };
    let grant = if let Some(forming) = &forming {
        let keys: Vec<_> = forming
            .entries()
            .map(|(binding, field, _)| g::Key::new(binding, field))
            .collect();
        let derived = g::DatasetGrant::open(db.clone(), &scope, &keys, lifetime).await?;
        g::DatasetGrant::multiplex(&[quote_grant, derived], lifetime)?
    } else {
        quote_grant
    };
    let directory = g::Directory::from_catalog(
        Arc::clone(&store),
        age,
        bindings
            .iter()
            .copied()
            .map(|b| (b, g::Field::Quote, None))
            .chain(forming.iter().flat_map(forms::Forming::entries)),
    )?;
    if args.preflight {
        println!(
            "{}",
            serde_json::json!({"authorized":true,"selections":bindings.len(),"source":config.source,
            "first_calendar_date":selections[0].window.date,"upstream_requests":0})
        );
        return Ok(());
    }
    let mut live_lease = db.begin().await?;
    let owns_feed: bool =
        sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))")
            .bind(format!("parity-upstox-live:{scope}"))
            .fetch_one(&mut *live_lease)
            .await?;
    ensure!(
        owns_feed,
        "the owner-scoped Upstox live worker is already running"
    );
    let client = client_from_environment(db.clone())?;
    let tls = g::transport::server_tls(
        &args.cert.context("host certificate required")?,
        &args.key.context("host key required")?,
    )?;
    let listener = TcpListener::bind(args.listen).await?;
    if let Some(path) = &args.scope_file {
        let snapshot = store
            .acquire_fresh(age)
            .map_err(|_| m::Fault::StaleCatalog)?;
        let scope = LiveScope {
            generation: snapshot.generation(),
            source: config.source,
            catalog_version: snapshot.version().publication,
            forming: args.forming,
            daily_forming: args.forming,
            selections: selections
                .iter()
                .map(|entry| (entry.instrument, entry.listing))
                .collect(),
        };
        let directory = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."));
        let mut temporary = tempfile::NamedTempFile::new_in(directory)?;
        serde_json::to_writer(temporary.as_file_mut(), &scope)?;
        temporary.persist(path)?;
    }
    let hub = g::Hub::new(directory, g::Limits::default())?;
    let timings = args
        .measure
        .then(|| Arc::new(Mutex::new(LiveTimings::default())));
    let socket_metrics = Arc::new(if args.measure {
        g::transport::SocketMetrics::instrumented()
    } else {
        g::transport::SocketMetrics::default()
    });
    let (recovery_updates, recovery) = watch::channel(Vec::new());
    let mut sink = QuoteSink {
        hub: Arc::clone(&hub),
        reader: session.reader(),
        bindings,
        forming,
        timings: timings.clone(),
        recovery: args.forming.then_some(recovery),
        background_ohlc: config
            .selections
            .iter()
            .filter(|entry| entry.background_ohlc)
            .map(|entry| entry.listing)
            .collect(),
    };
    let server = g::transport::Server {
        hub: hub.clone(),
        grant,
        tls,
        limits: g::transport::SocketLimits::default(),
        metrics: socket_metrics.clone(),
    };
    let (stop, stopped) = watch::channel(false);
    let mut server_task = tokio::spawn(server.serve(listener, stopped));
    println!("PARITY_UPSTOX_HOST_READY");
    let first = store
        .acquire_fresh(age)
        .map_err(|_| m::Fault::StaleCatalog)?
        .version()
        .publication;
    let mut refresh = tokio::time::interval(Duration::from_secs(2));
    let mut history_tick = tokio::time::interval(Duration::from_secs(10));
    let history = eod::Store::new(db.clone(), None);
    let mut metric_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(30),
        Duration::from_secs(30),
    );
    let (halt, halted) = tokio::sync::oneshot::channel();
    let feed = session.run_native(
        &store,
        age,
        &client,
        async {
            let _ = halted.await;
        },
        &mut sink,
    );
    tokio::pin!(feed);
    let outcome = tokio::select! {
        result=&mut feed=>result,
        result=async {
            tokio::select! {
                result=stop_requested(args.stop_file.clone(),
                    selections.iter().map(|s| s.window.close).chain(next_open).min().expect("reviewed windows"))=>result.map(|_| ()),
                _=async {
                    loop {
                        history_tick.tick().await;
                        let at=Utc::now();
                        let mut entries=Vec::new();
                        for selection in &selections {
                            let listing=selection.listing;
                            let Some(scale)=history_scales.get(&listing).copied() else { continue; };
                            let date=selection.window.date;
                            let minutes=history.upstox_completed_minutes(&scope,listing,date,at,scale).await;
                            let revision=super::development::history_revision(&db,selection.instrument).await;
                            let periods=history.upstox_live_periods(&scope,listing,date,scale).await;
                            let after=super::development::history_revision(&db,selection.instrument).await;
                            if minutes.is_err() || periods.is_err() {
                                eprintln!("Upstox candle recovery unavailable for reviewed listing {listing}");
                            }
                            let (history_revision,periods)=match (revision,after) {
                                (Ok(before),Ok(after)) if before==after => (after,periods.unwrap_or_default()),
                                (_,after) => (after.ok().flatten(),Vec::new()),
                            };
                            entries.push(forms::Recovery{listing,minutes:minutes.unwrap_or_default(),periods,history_revision});
                        }
                        recovery_updates.send_replace(entries);
                    }
                }, if args.forming => unreachable!(),
                result=async {
                    loop {
                        tokio::select! {
                            _=refresh.tick()=>{
                                let version:i64=sqlx::query_scalar("SELECT ops.catalog_version()").fetch_one(&db).await?;
                                ensure!(version==first,"Upstox host catalogue changed; repeat route admission");
                            },
                            _=metric_tick.tick(), if timings.is_some()=>{
                                if let Some(timings)=&timings { report_timings(timings,&socket_metrics); }
                            },
                        }
                    }
                }=>result,
            }
        }=>{
            let _=halt.send(());
            match tokio::time::timeout(Duration::from_secs(5),&mut feed).await {
                Ok(shutdown)=>result.and(shutdown),
                Err(error)=>Err(error.into()),
            }
        },
        result=&mut server_task=>{
            let _=halt.send(());
            tokio::time::timeout(Duration::from_secs(5),&mut feed).await??;
            return result?;
        },
    };
    let _ = stop.send(true);
    server_task.await??;
    if let Some(timings) = &timings {
        report_timings(timings, &socket_metrics);
    }
    outcome
}

async fn stop_requested(file: Option<PathBuf>, close: DateTime<Utc>) -> Result<bool> {
    tokio::select! {
        result = tokio::signal::ctrl_c() => { result?; Ok(true) },
        _ = async {
            loop {
                if Utc::now() >= close || file.as_ref().is_some_and(|path| path.is_file()) { break; }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        } => Ok(false),
    }
}

#[derive(Clone, Default)]
struct LiveTimings {
    observations: u64,
    provider_to_receive_us: Vec<i64>,
    receive_to_normalized_ns: Vec<u64>,
    normalized_to_publish_ns: Vec<u64>,
}

fn distribution<T: Copy + Ord + serde::Serialize>(mut values: Vec<T>) -> serde_json::Value {
    values.sort_unstable();
    let count = values.len();
    let percentile = |p| {
        count
            .checked_mul(p)
            .and_then(|v| v.div_ceil(100).checked_sub(1))
            .and_then(|i| values.get(i))
    };
    serde_json::json!({"samples":count,"p50":percentile(50),"p95":percentile(95)})
}

fn report_timings(timings: &Mutex<LiveTimings>, sockets: &g::transport::SocketMetrics) {
    let timings = timings.lock().expect("live timing samples").clone();
    let socket = sockets.timings();
    println!(
        "{}",
        serde_json::json!({"upstox_measure":true,"observations":timings.observations,
        "provider_to_gateway_receive_us":distribution(timings.provider_to_receive_us.clone()),
        "gateway_decode_and_route_ns":distribution(timings.receive_to_normalized_ns.clone()),
        "gateway_engine_and_projection_ns":distribution(timings.normalized_to_publish_ns.clone()),
        "downstream_queue_ns":distribution(socket.queue_ns),"envelope_encode_ns":distribution(socket.envelope_encode_ns),
        "tls_write_flush_ns":distribution(socket.tls_write_flush_ns),"socket":sockets.report()})
    );
}

struct QuoteSink {
    hub: Arc<g::Hub>,
    reader: m::Reader,
    bindings: Vec<m::Binding>,
    forming: Option<forms::Forming>,
    timings: Option<Arc<Mutex<LiveTimings>>>,
    recovery: Option<watch::Receiver<Vec<forms::Recovery>>>,
    background_ohlc: std::collections::HashSet<Uuid>,
}

impl m::Consumer for QuoteSink {
    fn bar_image(&mut self, binding: m::Binding, bar: m::BarImage, times: m::Times) -> bool {
        if let Some(forming) = &mut self.forming {
            forming.bar_image(binding, bar, times, false);
        }
        true
    }

    fn recover_bar_image(&mut self, binding: m::Binding, bar: m::BarImage, times: m::Times) {
        if let Some(forming) = &mut self.forming {
            forming.bar_image(binding, bar, times, true);
        }
    }

    fn advance_candles(&mut self, at: DateTime<Utc>, received: Instant) {
        if let Some(forming) = &mut self.forming {
            let result = (|| {
                if let Some(recovery) = &mut self.recovery
                    && recovery.has_changed().unwrap_or(false)
                {
                    forming.recover(&self.hub, &recovery.borrow_and_update())?;
                }
                forming.advance(&self.hub, at, received)
            })();
            if let Err(error) = result {
                eprintln!("Upstox candle clock could not publish: {error}");
                forming.reset(&self.hub);
            }
        }
    }

    fn needs_bar_images(&self, binding: m::Binding) -> bool {
        self.forming.is_some()
            && (binding
                .listing
                .is_some_and(|listing| self.background_ohlc.contains(&listing))
                || forms::frames().any(|frame| {
                    self.hub
                        .subscriber_count(g::Key::new(binding, g::Field::Candles(frame)))
                        > 0
                }))
    }

    fn consume(&mut self, binding: m::Binding, event: &m::Event<'_>, at: Instant) -> bool {
        if let Some(forming) = &mut self.forming
            && forming.observe(&self.hub, binding, event).is_err()
        {
            forming.reset(&self.hub);
        }
        let published = self
            .reader
            .quote(event.subscription, at)
            .is_some_and(|quote| {
                let last_trade_at = match event.observation {
                    m::Observation::QuoteImage(image) if quote.last_price == Some(image.last) => {
                        image.details.and_then(|details| details.last_trade_time)
                    }
                    _ => None,
                };
                let update = last_trade_at.map_or(g::Update::Quote(binding, quote), |time| {
                    g::Update::QuoteWithTradeTime(binding, quote, time)
                });
                self.hub.publish(update, Some(event.times.received)).is_ok()
            });
        if let Some(timings) = &self.timings {
            let finished = Instant::now();
            let mut sample = timings.lock().expect("live timing samples");
            sample.observations += 1;
            if sample.receive_to_normalized_ns.len() < 8192 {
                if let Some(provider) = event.times.provider
                    && let Some(age) = (event.times.received_utc - provider).num_microseconds()
                {
                    sample.provider_to_receive_us.push(age);
                }
                sample.receive_to_normalized_ns.push(
                    event
                        .times
                        .normalized
                        .saturating_duration_since(event.times.received)
                        .as_nanos() as u64,
                );
                sample.normalized_to_publish_ns.push(
                    finished
                        .saturating_duration_since(event.times.normalized)
                        .as_nanos() as u64,
                );
            }
        }
        published
    }

    fn upstream_gap(&mut self) {
        if let Some(forming) = &mut self.forming {
            forming.reset(&self.hub);
        }
        for &binding in &self.bindings {
            let _ = self.hub.publish(
                g::Update::Status {
                    binding,
                    field: g::Field::Quote,
                    reason: g::StatusCode::UpstreamGap,
                },
                None,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use g::wire::{Record, record::Data};
    use m::{Consumer, upstox::live};
    use prost::Message;

    #[test]
    fn forming_uses_observed_prices_with_unknown_volume_and_withdraws_on_gap() {
        let generation = Uuid::new_v4();
        let binding = m::synthetic::binding(0, generation, 1);
        let now = Instant::now();
        let lifetime = Duration::from_secs(5);
        let date = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
        let open = date.and_hms_opt(3, 45, 0).unwrap().and_utc();
        let session = Window {
            id: 1,
            volume_session: 1,
            date,
            kind: SessionKind::Regular,
            open,
            close: open + chrono::TimeDelta::minutes(3),
        };
        let mut forming =
            forms::Forming::new(std::iter::once((binding, Uuid::new_v4(), session))).unwrap();
        let hub = g::Hub::new(
            g::Directory::synthetic(generation, lifetime, forming.entries()).unwrap(),
            g::Limits::default(),
        )
        .unwrap();
        let key = g::Key::new(
            binding,
            g::Field::Candles(parity_db::analytics::Timeframe::Seconds(60)),
        );
        let client = hub
            .connect(g::Grant::isolated([key], lifetime).unwrap())
            .unwrap();
        assert_eq!(hub.subscriber_count(key), 0);
        client
            .subscribe(g::wire::Command {
                version: g::VERSION,
                revision: 1,
                selectors: vec![key.selector()],
                selective_revocation: true,
            })
            .unwrap();
        assert_eq!(hub.subscriber_count(key), 1);
        assert!(client.poll(true).is_some());
        let mut engine = m::Engine::new(
            m::FeedAuthorization::synthetic(binding.source).unwrap(),
            generation,
            binding.catalog_version,
            now + lifetime,
            live::CAPABILITIES,
            m::Policy::default(),
            now,
        )
        .unwrap();
        let subscription = engine.subscribe(engine.connection(), binding, now).unwrap();
        for (second, price) in [(1, 70005), (2, 70025), (3, 69995)] {
            let at = open + chrono::TimeDelta::seconds(second);
            let image = live::Quote {
                last: price,
                last_trade_at: at,
                previous_close: None,
                auction: false,
                bars: Vec::new(),
            };
            forming
                .observe(
                    &hub,
                    binding,
                    &m::Event {
                        subscription,
                        sequence: None,
                        trading_date: date,
                        times: m::Times {
                            exchange: None,
                            provider: Some(at),
                            received_utc: at,
                            received: now,
                            normalized: now,
                        },
                        observation: image.observation(),
                    },
                )
                .unwrap();
        }
        let messages = client.poll(true).unwrap();
        let records = messages
            .envelope
            .records
            .into_iter()
            .map(|bytes| Record::decode(bytes).unwrap())
            .collect::<Vec<_>>();
        assert!(records.iter().any(|r| matches!(&r.data, Some(Data::Active(c)) if c.open==70005 && c.high==70025 && c.low==69995
            && c.close==69995 && c.volume.is_none() && !c.volume_complete)));
        let at = open + chrono::TimeDelta::seconds(4);
        let times = m::Times {
            exchange: None,
            provider: Some(at),
            received_utc: at,
            received: now,
            normalized: now,
        };
        let native = m::BarImage {
            period: m::BarPeriod::Minute,
            start: open,
            trading_date: date,
            prices: parity_db::analytics::Ohlc {
                open: 69980,
                high: 70050,
                low: 69975,
                close: 70015,
            },
            volume: Some(35),
        };
        forming.bar_image(binding, native, times, false);
        let image = live::Quote {
            last: 70075,
            last_trade_at: at,
            previous_close: None,
            auction: false,
            bars: Vec::new(),
        };
        forming
            .observe(
                &hub,
                binding,
                &m::Event {
                    subscription,
                    sequence: None,
                    trading_date: date,
                    times,
                    observation: image.observation(),
                },
            )
            .unwrap();
        let records = client.poll(true).unwrap().envelope.records;
        assert!(records.into_iter().any(|bytes| matches!(Record::decode(bytes).unwrap().data,
            Some(Data::Active(c)) if (c.open,c.high,c.low,c.close)==(69980,70050,69975,70015)
                && c.volume.as_ref().is_some_and(|quantity| quantity.low==35) && !c.volume_complete && (c.quality >> 5)==1)));
        let until = open + chrono::TimeDelta::minutes(1);
        let just_before = until - chrono::TimeDelta::milliseconds(250);
        let lead = until + chrono::TimeDelta::milliseconds(900);
        let repeated = m::Times {
            provider: Some(lead),
            received_utc: just_before,
            ..times
        };
        forming.bar_image(binding, native, repeated, false);
        forming
            .observe(
                &hub,
                binding,
                &m::Event {
                    subscription,
                    sequence: None,
                    trading_date: date,
                    times: repeated,
                    observation: live::Quote {
                        last_trade_at: lead,
                        ..image
                    }
                    .observation(),
                },
            )
            .unwrap();
        assert!(
            client.poll(true).is_none(),
            "a repeated provider image must not republish volume or roll over before the boundary"
        );
        forming.advance(&hub, until, now).unwrap();
        assert!(client.poll(true).unwrap().envelope.records.into_iter().any(
            |bytes| matches!(Record::decode(bytes).unwrap().data, Some(Data::Completed(c))
                if c.phase == 2 && c.end.as_ref().is_some_and(|end| end.seconds == until.timestamp())
                   && c.volume.as_ref().is_some_and(|quantity| quantity.low == 35))
        ));
        forming
            .advance(&hub, lead - chrono::TimeDelta::nanoseconds(1), now)
            .unwrap();
        assert!(
            client.poll(true).is_none(),
            "an early next-minute trade must wait for its timestamp"
        );
        forming.advance(&hub, lead, now).unwrap();
        let resumed = client.poll(true).unwrap().envelope.records;
        assert!(resumed.into_iter().any(|bytes| matches!(Record::decode(bytes).unwrap().data,
            Some(Data::Active(c)) if c.start.as_ref().is_some_and(|start| start.seconds == until.timestamp())
                && c.open == 70075 && c.close == 70075 && c.volume.is_none())));
        let reconnect = hub
            .connect(g::Grant::isolated([key], lifetime).unwrap())
            .unwrap();
        reconnect
            .subscribe(g::wire::Command {
                version: g::VERSION,
                revision: 1,
                selectors: vec![key.selector()],
                selective_revocation: true,
            })
            .unwrap();
        let recovered: Vec<_> = reconnect
            .poll(true)
            .unwrap()
            .envelope
            .records
            .into_iter()
            .map(|bytes| Record::decode(bytes).unwrap().data.unwrap())
            .collect();
        assert!(
            matches!(recovered.as_slice(), [Data::Completed(previous), Data::Active(current)]
            if previous.phase == 2 && previous.end == current.start && current.phase == 1)
        );
        forming
            .advance(&hub, until + chrono::TimeDelta::minutes(1), now)
            .unwrap();
        assert!(client.poll(true).unwrap().envelope.records.into_iter().any(|bytes|
            matches!(Record::decode(bytes).unwrap().data, Some(Data::Completed(c)) if c.open == 70075)));
        forming
            .advance(&hub, until + chrono::TimeDelta::minutes(2), now)
            .unwrap();
        assert!(
            client.poll(true).is_none(),
            "the clock must not create a quiet candle"
        );
        forming.reset(&hub);
        assert!(
            client
                .poll(true)
                .unwrap()
                .envelope
                .records
                .into_iter()
                .any(|bytes| matches!(Record::decode(bytes).unwrap().data, Some(Data::Status(_))))
        );
    }

    #[test]
    fn normalized_upstox_quote_reaches_gateway_and_gap_invalidates_it() {
        let generation = Uuid::new_v4();
        let binding = m::synthetic::binding(0, generation, 1);
        let now = Instant::now();
        let lifetime = Duration::from_secs(5);
        let mut engine = m::Engine::new(
            m::FeedAuthorization::synthetic(binding.source).unwrap(),
            generation,
            binding.catalog_version,
            now + lifetime,
            live::CAPABILITIES,
            m::Policy::default(),
            now,
        )
        .unwrap();
        let subscription = engine.subscribe(engine.connection(), binding, now).unwrap();
        let key = g::Key::new(binding, g::Field::Quote);
        let directory =
            g::Directory::synthetic(generation, lifetime, [(binding, g::Field::Quote, None)])
                .unwrap();
        let hub = g::Hub::new(directory, g::Limits::default()).unwrap();
        let client = hub
            .connect(g::Grant::isolated([key], lifetime).unwrap())
            .unwrap();
        client
            .subscribe(g::wire::Command {
                version: g::VERSION,
                revision: 1,
                selectors: vec![key.selector()],
                selective_revocation: true,
            })
            .unwrap();
        assert!(client.poll(true).is_some());
        let mut sink = QuoteSink {
            hub,
            reader: engine.reader(),
            bindings: vec![binding],
            forming: None,
            timings: None,
            recovery: None,
            background_ohlc: Default::default(),
        };
        let now_utc = Utc::now();
        let image = live::Quote {
            last: 70005,
            last_trade_at: now_utc,
            previous_close: Some(69995),
            auction: false,
            bars: Vec::new(),
        };
        engine
            .apply(
                m::Event {
                    subscription,
                    sequence: None,
                    trading_date: now_utc.date_naive(),
                    times: m::Times {
                        exchange: None,
                        provider: Some(now_utc),
                        received_utc: now_utc,
                        received: now,
                        normalized: now,
                    },
                    observation: image.observation(),
                },
                &mut sink,
            )
            .unwrap();
        let records = |outbound: g::Outbound| {
            outbound
                .envelope
                .records
                .into_iter()
                .map(|bytes| Record::decode(bytes).unwrap())
                .collect::<Vec<_>>()
        };
        let data = records(client.poll(true).unwrap());
        assert!(data.iter().any(
            |r| matches!(&r.data, Some(Data::Quote(q)) if q.last==Some(70005) && q.last_fresh
                && q.last_trade_at.as_ref().is_some_and(|s| s.seconds == now_utc.timestamp() && s.nanos == now_utc.timestamp_subsec_nanos()))
        ));
        assert!(!data.iter().any(|r| matches!(r.data, Some(Data::Trade(_)))));
        sink.upstream_gap();
        let data = records(client.poll(true).unwrap());
        assert!(data.iter().any(|r| matches!(&r.data, Some(Data::Status(s)) if s.code==g::StatusCode::UpstreamGap as u32)));
    }
}
