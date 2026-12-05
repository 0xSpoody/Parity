use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Months, NaiveDate, Utc};
use parity_db::history::eod::{Bar, provider_projection};
use parity_db::market_data::upstox::{
    DailyRequest, FetchError, HistoricalClient, MAX_DAILY_BODY, MAX_MINUTE_BODY, MinuteRequest,
};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, postgres::PgListener};
use uuid::Uuid;
use zeroize::Zeroizing;

const MAGIC: &[u8; 8] = b"PARITYH1";
const COMPRESSED_MAGIC: &[u8; 8] = b"PARITYH2";
const HEADER: usize = 8 + 16 + 16 + 8 + 8 + 32;
const MIN_COMPRESSION_SIZE: usize = 4096;
const HISTORY_READY: &str = "parity_provider_history_ready";

#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    operation: Operation,
}

#[derive(clap::Subcommand)]
enum Operation {
    Plan {
        series: Uuid,
        #[arg(long)]
        from: NaiveDate,
        #[arg(long)]
        through: NaiveDate,
        #[arg(long, default_value_t = 1)]
        edition: i32,
        /// Queue only this many newest missing windows in the approved period.
        #[arg(long, value_parser = clap::value_parser!(i32).range(1..=12))]
        recent_windows: Option<i32>,
    },
    Tick {
        series: Uuid,
        archive: PathBuf,
        #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u8).range(1..=4))]
        lanes: u8,
    },
    Watch {
        archive: PathBuf,
        #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u8).range(1..=4))]
        lanes: u8,
        #[arg(long)]
        publish_reviewed: bool,
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..=4))]
        publication_lanes: u8,
        #[arg(long)]
        stop_file: Vec<PathBuf>,
    },
    Project {
        archive: PathBuf,
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..=4))]
        publication_lanes: u8,
        #[arg(long, requires = "route")]
        window: Option<Uuid>,
        #[arg(long, requires = "window")]
        route: Option<Uuid>,
    },
    Audit {
        archive: PathBuf,
        #[arg(long)]
        instrument_key: String,
    },
    /// Compare overlapping captures without changing chart coverage or requesting upstream data.
    Compare {
        archive: PathBuf,
        #[arg(long)]
        instrument_key: String,
        #[arg(long)]
        baseline: Uuid,
        #[arg(long)]
        candidate: Uuid,
    },
    ValidateRestatements {
        archive: PathBuf,
    },
    ApplyRestatement {
        archive: PathBuf,
        review: Uuid,
    },
}

#[derive(Clone, sqlx::FromRow)]
struct Job {
    window_id: Uuid,
    lease_token: Uuid,
    series_id: Uuid,
    instrument_key: String,
    frame: String,
    first_date: NaiveDate,
    last_date: NaiveDate,
    attempt: i32,
}

impl Job {
    fn minute(&self) -> MinuteRequest<'_> {
        MinuteRequest {
            instrument_key: &self.instrument_key,
            from: self.first_date,
            through: self.last_date,
        }
    }

    fn daily(&self) -> DailyRequest<'_> {
        DailyRequest {
            instrument_key: &self.instrument_key,
            from: self.first_date,
            through: self.last_date,
        }
    }

    fn size_limit(&self) -> usize {
        if self.frame == "1m" {
            MAX_MINUTE_BODY
        } else {
            MAX_DAILY_BODY
        }
    }

    fn count(&self, body: &[u8]) -> Result<usize> {
        if self.frame == "1m" {
            Ok(self.minute().decode(body)?.len())
        } else {
            Ok(self.daily().decode(body)?.len())
        }
    }
}

struct Capture {
    requested: DateTime<Utc>,
    observed: DateTime<Utc>,
    body: Vec<u8>,
}

fn load(path: &Path, job: &Job) -> Result<Option<Capture>> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    ensure!(
        metadata.file_type().is_file(),
        "provider archive is not a regular file"
    );
    let file = File::open(path)?;
    let mut buffer = Vec::new();
    file.take((HEADER + job.size_limit() + 1) as u64)
        .read_to_end(&mut buffer)?;
    ensure!(
        (HEADER + 1..=HEADER + job.size_limit()).contains(&buffer.len())
            && matches!(&buffer[..8], marker if marker == MAGIC || marker == COMPRESSED_MAGIC)
            && &buffer[8..24] == job.window_id.as_bytes()
            && &buffer[24..40] == job.series_id.as_bytes(),
        "invalid provider archive envelope"
    );
    let timestamp = |range: std::ops::Range<usize>| {
        DateTime::from_timestamp_micros(i64::from_be_bytes(buffer[range].try_into().unwrap()))
            .context("invalid provider archive timestamp")
    };
    let requested = timestamp(40..48)?;
    let observed = timestamp(48..56)?;
    let stored = buffer.split_off(HEADER);
    let body = if &buffer[..8] == COMPRESSED_MAGIC {
        let mut decoder =
            zstd::stream::read::Decoder::with_buffer(stored.as_slice())?.single_frame();
        decoder.window_log_max(23)?;
        let mut raw = Vec::new();
        (&mut decoder)
            .take((job.size_limit() + 1) as u64)
            .read_to_end(&mut raw)?;
        ensure!(
            (1..=job.size_limit()).contains(&raw.len()) && decoder.finish().is_empty(),
            "provider archive decompression exceeds its bound or has trailing data"
        );
        raw
    } else {
        stored
    };
    ensure!(
        observed >= requested && buffer[56..88] == Sha256::digest(&body)[..],
        "invalid provider archive digest or time"
    );
    Ok(Some(Capture {
        requested,
        observed,
        body,
    }))
}

fn save(path: &Path, job: &Job, capture: Capture) -> Result<(Capture, bool)> {
    let mut file =
        tempfile::NamedTempFile::new_in(path.parent().context("missing archive directory")?)?;
    let compressed = if capture.body.len() >= MIN_COMPRESSION_SIZE {
        let candidate = zstd::bulk::compress(&capture.body, 3)?;
        (candidate.len() <= capture.body.len() * 4 / 5).then_some(candidate)
    } else {
        None
    };
    file.write_all(if compressed.is_some() {
        COMPRESSED_MAGIC
    } else {
        MAGIC
    })?;
    file.write_all(job.window_id.as_bytes())?;
    file.write_all(job.series_id.as_bytes())?;
    file.write_all(&capture.requested.timestamp_micros().to_be_bytes())?;
    file.write_all(&capture.observed.timestamp_micros().to_be_bytes())?;
    file.write_all(&Sha256::digest(&capture.body))?;
    file.write_all(compressed.as_deref().unwrap_or(&capture.body))?;
    file.as_file().sync_all()?;
    match file.persist_noclobber(path) {
        Ok(_) => Ok((capture, false)),
        Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => Ok((
            load(path, job)?.context("provider archive was concurrently removed")?,
            true,
        )),
        Err(error) => Err(error.error.into()),
    }
}

async fn read_archive(path: &Path, job: &Job) -> Result<Option<Capture>> {
    let path = path.to_owned();
    let job = job.clone();
    tokio::task::spawn_blocking(move || load(&path, &job)).await?
}

fn windows(
    frame: &str,
    from: NaiveDate,
    through: NaiveDate,
) -> Result<Vec<(NaiveDate, NaiveDate)>> {
    ensure!(
        from <= through && (through - from).num_days() < 20_000,
        "invalid provider plan length"
    );
    let (months, floor) = match frame {
        "1m" => (1, 2022),
        "1d" => (120, 2000),
        _ => anyhow::bail!("unsupported provider duration"),
    };
    ensure!(
        from >= NaiveDate::from_ymd_opt(floor, 1, 1).unwrap(),
        "provider request predates documented range"
    );
    let mut start = from;
    let mut result = Vec::new();
    loop {
        let until = start
            .checked_add_months(Months::new(months))
            .context("invalid date range")?;
        let end = through.min(until.pred_opt().context("invalid window end")?);
        result.push((start, end));
        if end == through {
            return Ok(result);
        }
        start = until;
    }
}

pub async fn run(args: Args) -> Result<()> {
    let db = super::development::data_pool().await?;
    match args.operation {
        Operation::Plan {
            series,
            from,
            through,
            edition,
            recent_windows,
        } => {
            let mut tx = db.begin().await?;
            let frame: String =
                sqlx::query_scalar("SELECT history_slice.provider_series_frame($1)")
                    .bind(series)
                    .fetch_one(&mut *tx)
                    .await?;
            let windows = windows(&frame, from, through)?;
            let mut enrolled = Vec::with_capacity(windows.len());
            if let Some(budget) = recent_windows {
                let proposed: Vec<_> = windows
                    .iter()
                    .map(|(first, last)| {
                        serde_json::json!({
                            "first_day":first,"last_day":last
                        })
                    })
                    .collect();
                let jobs: Vec<(Uuid, NaiveDate, NaiveDate)> = sqlx::query_as(
                    "SELECT * FROM history_slice.enqueue_recent_provider_history($1,$2,$3,$4)",
                )
                .bind(series)
                .bind(sqlx::types::Json(proposed))
                .bind(budget)
                .bind(edition)
                .fetch_all(&mut *tx)
                .await?;
                enrolled.extend(jobs.into_iter().map(|(id,first,last)| serde_json::json!({"window":id,"from":first,"through":last})));
            } else {
                for (first, last) in windows {
                    let id: Uuid = sqlx::query_scalar(
                        "SELECT history_slice.enqueue_provider_history($1,$2,$3,$4)",
                    )
                    .bind(series)
                    .bind(first)
                    .bind(last)
                    .bind(edition)
                    .fetch_one(&mut *tx)
                    .await?;
                    enrolled.push(serde_json::json!({"window":id,"from":first,"through":last}));
                }
            }
            tx.commit().await?;
            println!(
                "{}",
                serde_json::json!({"series":series,"windows":enrolled,"upstream_requests":0})
            );
        }
        Operation::Tick {
            series,
            archive,
            lanes,
        } => {
            let (client, archive) = worker(&db, archive, lanes)?;
            let jobs = sqlx::query_as::<_, Job>(
                "SELECT * FROM history_slice.claim_provider_history($1,$2)",
            )
            .bind(series)
            .bind(i32::from(lanes))
            .fetch_all(&db)
            .await?;
            process(&db, &client, &archive, jobs).await?;
        }
        Operation::Project {
            archive,
            window,
            route,
            publication_lanes,
        } => {
            let archive = private_archive(archive)?;
            let scope = super::development::source_scope(&db).await?;
            project(
                &db,
                &scope,
                &archive,
                window.zip(route),
                publication_lanes,
                true,
            )
            .await?;
        }
        Operation::Audit {
            archive,
            instrument_key,
        } => {
            let archive = private_archive(archive)?;
            let scope = super::development::source_scope(&db).await?;
            audit(&db, &scope, &archive, &instrument_key).await?;
        }
        Operation::Compare {
            archive,
            instrument_key,
            baseline,
            candidate,
        } => {
            let archive = private_archive(archive)?;
            let scope = super::development::source_scope(&db).await?;
            let captures = audit_captures(&db, &scope, &instrument_key).await?;
            let baseline = captures
                .iter()
                .find(|row| row.window == baseline)
                .context("baseline capture unavailable")?;
            let candidate = captures
                .iter()
                .find(|row| row.window == candidate)
                .context("candidate capture unavailable")?;
            println!(
                "{}",
                serde_json::to_string(&compare(&archive, &instrument_key, baseline, candidate)?)?
            );
        }
        Operation::ValidateRestatements { archive } => {
            let archive = private_archive(archive)?;
            let scope = super::development::source_scope(&db).await?;
            validate_restatements(&db, &scope, &archive).await?;
        }
        Operation::ApplyRestatement { archive, review } => {
            let archive = private_archive(archive)?;
            let scope = super::development::source_scope(&db).await?;
            apply_restatement(&db, &scope, &archive, review).await?;
        }
        Operation::Watch {
            archive,
            lanes,
            publish_reviewed,
            publication_lanes,
            stop_file,
        } => {
            let (client, archive) = worker(&db, archive, lanes)?;
            let scope = if publish_reviewed {
                Some(super::development::source_scope(&db).await?)
            } else {
                None
            };
            let stop = tokio::signal::ctrl_c();
            tokio::pin!(stop);
            let mounted_stop = async {
                if stop_file.is_empty() {
                    std::future::pending::<()>().await;
                }
                loop {
                    if stop_file.iter().any(|path| path.exists()) {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }
            };
            tokio::pin!(mounted_stop);
            let mut failed = false;
            let mut listener = subscribe_history_ready(&db).await;
            loop {
                if stop_file.iter().any(|path| path.exists()) {
                    break;
                }
                let next = sqlx::query_as::<_, Job>(
                    "SELECT * FROM history_slice.claim_due_provider_history($1)",
                )
                .bind(i32::from(lanes))
                .fetch_all(&db)
                .await;
                let busy = next.as_ref().is_ok_and(|jobs| !jobs.is_empty());
                let outcome = match next {
                    Ok(jobs) => process(&db, &client, &archive, jobs).await,
                    Err(error) => Err(error.into()),
                };
                if outcome.is_err() != failed {
                    failed = outcome.is_err();
                    if failed {
                        tracing::warn!("provider history watcher will retry");
                    } else {
                        tracing::info!("provider history watcher recovered");
                    }
                }
                let projected = if let Some(scope) = &scope {
                    if let Err(error) = validate_restatements(&db, scope, &archive).await {
                        tracing::warn!(%error, "private restatement comparison will retry");
                    }
                    match project(&db, scope, &archive, None, publication_lanes, false).await {
                        Ok(count) => count > 0,
                        Err(_) => {
                            tracing::warn!("provider history projection will retry");
                            false
                        }
                    }
                } else {
                    false
                };
                if let Some(scope) = &scope {
                    let ready = sqlx::query_scalar(
                        "SELECT * FROM history_slice.ready_provider_restatements($1)",
                    )
                    .bind(scope)
                    .fetch_all(&db)
                    .await;
                    match ready {
                        Ok(reviews) => {
                            for review in reviews {
                                if let Err(error) =
                                    apply_restatement(&db, scope, &archive, review).await
                                {
                                    if let Err(failure) = sqlx::query(
                                        "SELECT history_slice.defer_provider_restatement($1,$2)",
                                    )
                                    .bind(review)
                                    .bind(scope)
                                    .execute(&db)
                                    .await
                                    {
                                        tracing::warn!(%review,%failure,"could not defer provider restatement");
                                    }
                                    tracing::warn!(%review,%error,"provider restatement remains private");
                                }
                            }
                        }
                        Err(error) => {
                            tracing::warn!(%error,"provider restatement discovery will retry")
                        }
                    }
                }
                let delay = if (busy && !failed) || projected {
                    1
                } else {
                    15
                };
                tokio::select! {
                    result = &mut stop => { result?; break; }
                    _ = &mut mounted_stop => break,
                    _ = tokio::time::sleep(Duration::from_secs(delay)) => {}
                    hint = receive_history_ready(&mut listener) => {
                        if let Err(error) = hint {
                            tracing::debug!(%error, "provider history notification connection lost");
                            listener = None;
                        }
                    }
                }
                if listener.is_none() {
                    // Subscribe before the next durable scan to cover the gap
                    // between enrollment and entering the notification wait.
                    listener = subscribe_history_ready(&db).await;
                }
            }
        }
    }
    Ok(())
}

async fn subscribe_history_ready(db: &PgPool) -> Option<PgListener> {
    let subscribe = async {
        let mut listener = PgListener::connect_with(db).await?;
        listener.listen(HISTORY_READY).await?;
        Ok::<_, sqlx::Error>(listener)
    };
    match tokio::time::timeout(Duration::from_secs(2), subscribe).await {
        Ok(Ok(listener)) => Some(listener),
        _ => {
            tracing::debug!("provider history notification unavailable, using recovery scan");
            None
        }
    }
}

async fn receive_history_ready(listener: &mut Option<PgListener>) -> Result<(), sqlx::Error> {
    match listener {
        Some(listener) => listener.recv().await.map(|_| ()),
        None => std::future::pending().await,
    }
}

#[derive(sqlx::FromRow)]
struct AuditCapture {
    #[sqlx(rename = "window_id")]
    window: Uuid,
    series: Uuid,
    frame: String,
    basis: String,
    first_date: NaiveDate,
    last_date: NaiveDate,
    requested: DateTime<Utc>,
    observed: DateTime<Utc>,
    digest: Vec<u8>,
    bytes: i64,
    rows: i32,
    reviewed_dates: i64,
    mapped_dates: i64,
    terms_dates: i64,
    published_rows: i64,
}

async fn audit_captures(db: &PgPool, scope: &str, key: &str) -> Result<Vec<AuditCapture>> {
    Ok(
        sqlx::query_as("SELECT * FROM history_slice.audit_provider_history($1,$2)")
            .bind(scope)
            .bind(key)
            .fetch_all(db)
            .await?,
    )
}

impl AuditCapture {
    fn read(&self, archive: &Path, key: &str) -> Result<(Job, Capture, u64)> {
        let job = Job {
            window_id: self.window,
            lease_token: Uuid::nil(),
            series_id: self.series,
            instrument_key: key.into(),
            frame: self.frame.clone(),
            first_date: self.first_date,
            last_date: self.last_date,
            attempt: 0,
        };
        let path = archive.join(format!("{}.pvh", self.window));
        let capture = load(&path, &job)?.context("provider archive is missing")?;
        ensure!(
            capture.requested == self.requested
                && capture.observed == self.observed
                && capture.body.len() as i64 == self.bytes
                && self.digest == Sha256::digest(&capture.body)[..],
            "provider archive disagrees with durable receipt"
        );
        Ok((job, capture, fs::metadata(path)?.len()))
    }
}

#[derive(serde::Serialize)]
struct Comparison {
    unchanged: usize,
    changed: usize,
    baseline_only: usize,
    candidate_only: usize,
}

#[derive(serde::Serialize)]
struct ComparisonReport {
    baseline: Uuid,
    candidate: Uuid,
    from: NaiveDate,
    through: NaiveDate,
    frame: String,
    observations: Comparison,
    covers_entire_baseline_window: bool,
}

fn compare_observations<T: Ord>(
    baseline: &BTreeMap<T, Bar>,
    candidate: &BTreeMap<T, Bar>,
) -> Comparison {
    let mut result = Comparison {
        unchanged: 0,
        changed: 0,
        baseline_only: 0,
        candidate_only: 0,
    };
    for (at, prior) in baseline {
        match candidate.get(at) {
            Some(current) if prior == current => result.unchanged += 1,
            Some(_) => result.changed += 1,
            None => result.baseline_only += 1,
        }
    }
    result.candidate_only = candidate
        .keys()
        .filter(|at| !baseline.contains_key(at))
        .count();
    result
}

fn compare(
    archive: &Path,
    key: &str,
    baseline: &AuditCapture,
    candidate: &AuditCapture,
) -> Result<ComparisonReport> {
    let from = baseline.first_date.max(candidate.first_date);
    let through = baseline.last_date.min(candidate.last_date);
    ensure!(
        from <= through
            && baseline.frame == candidate.frame
            && baseline.observed < candidate.observed,
        "comparison requires overlapping history of the same key and frame with a newer capture"
    );
    let (prior, a, _) = baseline.read(archive, key)?;
    let (next, b, _) = candidate.read(archive, key)?;
    let included = |bar: &Bar| (from..=through).contains(&bar.trading_date);
    let result = if baseline.frame == "1m" {
        let observations = |job: &Job, capture: &Capture, rows: i32| -> Result<BTreeMap<_, _>> {
            let values = job.minute().decode(&capture.body)?;
            ensure!(values.len() == rows as usize, "decoded row count differs");
            Ok(values
                .into_iter()
                .filter(|row| included(&row.bar))
                .map(|row| (row.at, row.bar))
                .collect())
        };
        compare_observations(
            &observations(&prior, &a, baseline.rows)?,
            &observations(&next, &b, candidate.rows)?,
        )
    } else {
        let observations = |job: &Job, capture: &Capture, rows: i32| -> Result<BTreeMap<_, _>> {
            let values = job.daily().decode(&capture.body)?;
            ensure!(values.len() == rows as usize, "decoded row count differs");
            Ok(values
                .into_iter()
                .filter(included)
                .map(|row| (row.trading_date, row))
                .collect())
        };
        compare_observations(
            &observations(&prior, &a, baseline.rows)?,
            &observations(&next, &b, candidate.rows)?,
        )
    };
    Ok(ComparisonReport {
        baseline: baseline.window,
        candidate: candidate.window,
        from,
        through,
        frame: baseline.frame.clone(),
        observations: result,
        covers_entire_baseline_window: from == baseline.first_date && through == baseline.last_date,
    })
}

async fn validate_restatements(db: &PgPool, scope: &str, archive: &Path) -> Result<()> {
    let pending: Vec<(Uuid, Uuid, String)> =
        sqlx::query_as("SELECT * FROM history_slice.pending_restatement_comparisons($1,4)")
            .bind(scope)
            .fetch_all(db)
            .await?;
    for (baseline, candidate, key) in pending {
        let captures: Vec<AuditCapture> = sqlx::query_as(
            "SELECT c.*,0::bigint AS reviewed_dates,0::bigint AS mapped_dates,0::bigint AS terms_dates,
             0::bigint AS published_rows FROM history_slice.provider_comparison_capture($1,$2,$3) c",
        )
        .bind(scope).bind(&key).bind([baseline, candidate].as_slice()).fetch_all(db).await?;
        let started = Instant::now();
        let directory = archive.to_owned();
        let result = tokio::task::spawn_blocking(move || {
            let find = |id| {
                captures
                    .iter()
                    .find(|row| row.window == id)
                    .context("restatement capture unavailable")
            };
            compare(&directory, &key, find(baseline)?, find(candidate)?)
        })
        .await?;
        let report = match result {
            Ok(report) if report.covers_entire_baseline_window => report,
            _ => {
                tracing::warn!(%baseline, %candidate, "restatement archive requires recovery");
                continue;
            }
        };
        let c = &report.observations;
        let recorded: bool = sqlx::query_scalar(
            "SELECT history_slice.record_restatement_comparison($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(scope)
        .bind(candidate)
        .bind(baseline)
        .bind(i32::try_from(c.unchanged)?)
        .bind(i32::try_from(c.changed)?)
        .bind(i32::try_from(c.baseline_only)?)
        .bind(i32::try_from(c.candidate_only)?)
        .fetch_one(db)
        .await?;
        if recorded {
            tracing::info!(%candidate, elapsed_ms = started.elapsed().as_millis(), "verified private provider restatement");
            println!("{}", serde_json::to_string(&report)?);
        }
    }
    Ok(())
}

async fn apply_restatement(db: &PgPool, scope: &str, archive: &Path, review: Uuid) -> Result<()> {
    let started = Instant::now();
    let mut tx = db.begin().await?;
    let fresh: bool = sqlx::query_scalar("SELECT history_slice.begin_provider_restatement($1,$2)")
        .bind(review)
        .bind(scope)
        .fetch_one(&mut *tx)
        .await?;
    if !fresh {
        tx.rollback().await?;
        println!("{}", serde_json::json!({"review":review,"replay":true}));
        return Ok(());
    }
    let targets: Vec<provider_projection::Slice> =
        sqlx::query_as("SELECT * FROM history_slice.provider_restatement_targets($1,$2)")
            .bind(review)
            .bind(scope)
            .fetch_all(&mut *tx)
            .await?;
    ensure!(
        !targets.is_empty(),
        "no authorized provider restatement targets"
    );
    for target in &targets {
        let capture = projection_capture(archive, target).await?;
        provider_projection::replace(&mut tx, target, &capture.body).await?;
    }
    let (minutes, daily): (i64, i64) =
        sqlx::query_as("SELECT * FROM history_slice.finish_provider_restatement($1,$2,$3)")
            .bind(review)
            .bind(scope)
            .bind(i32::try_from(targets.len())?)
            .fetch_one(&mut *tx)
            .await?;
    tx.commit().await?;
    println!(
        "{}",
        serde_json::json!({"review":review,"replay":false,"targets":targets.len(),
        "minute_rows":minutes,"daily_rows":daily,"elapsed_ms":started.elapsed().as_millis()})
    );
    Ok(())
}

async fn projection_capture(archive: &Path, proof: &provider_projection::Slice) -> Result<Capture> {
    let job = Job {
        window_id: proof.window_id,
        lease_token: Uuid::nil(),
        series_id: proof.series_id,
        instrument_key: proof.instrument_key.clone(),
        frame: proof.frame.clone(),
        first_date: proof.capture_first,
        last_date: proof.capture_last,
        attempt: 0,
    };
    read_archive(&archive.join(format!("{}.pvh", proof.window_id)), &job)
        .await?
        .filter(|capture| {
            capture.requested == proof.requested_at && capture.observed == proof.observed_at
        })
        .context("provider archive is missing or differs from its receipt")
}

async fn audit(db: &PgPool, scope: &str, archive: &Path, key: &str) -> Result<()> {
    use chrono::Datelike;
    let captures = audit_captures(db, scope, key).await?;
    let mut failed = 0;
    for row in captures {
        let start = Instant::now();
        let result = (|| -> Result<_> {
            let (job, capture, bytes) = row.read(archive, key)?;
            let frame = if row.frame == "1m" {
                let values = job.minute().decode(&capture.body)?;
                (
                    values.len(),
                    values.first().map(|b| b.bar.trading_date),
                    values.last().map(|b| b.bar.trading_date),
                )
            } else {
                let values = job.daily().decode(&capture.body)?;
                (
                    values.len(),
                    values.first().map(|b| b.trading_date),
                    values.last().map(|b| b.trading_date),
                )
            };
            ensure!(frame.0 as i32 == row.rows, "decoded row count differs");
            Ok((frame, bytes))
        })();
        match result {
            Ok(((records, first, last), archive_bytes)) => {
                let days =
                    i64::from(row.last_date.num_days_from_ce() - row.first_date.num_days_from_ce())
                        + 1;
                println!(
                    "{}",
                    serde_json::json!({
                        "window": row.window, "frame": row.frame, "rows": records,
                        "request_from": row.first_date, "request_through": row.last_date,
                        "first_observed_date": first, "last_observed_date": last,
                        "request_ms": (row.observed-row.requested).num_milliseconds(),
                        "requested_at": row.requested, "observed_at": row.observed,
                        "audit_ms": start.elapsed().as_millis(), "raw_bytes": row.bytes, "archive_bytes":archive_bytes,
                        "reviewed_calendar_dates": row.reviewed_dates, "dated_mappings": row.mapped_dates,
                        "dated_terms": row.terms_dates, "calendar_days": days, "private_basis": row.basis,
                        "published_source_rows": row.published_rows
                    })
                );
            }
            Err(_) => {
                failed += 1;
                eprintln!(
                    "Provider archive verification failed for window {}",
                    row.window
                );
            }
        }
    }
    ensure!(
        failed == 0,
        "{failed} provider archive windows require recovery"
    );
    Ok(())
}

fn private_archive(archive: PathBuf) -> Result<PathBuf> {
    let archive = archive
        .canonicalize()
        .context("private provider archive directory required")?;
    ensure!(
        archive.is_dir(),
        "private provider archive directory required"
    );
    Ok(archive)
}

fn worker(db: &PgPool, archive: PathBuf, lanes: u8) -> Result<(HistoricalClient, PathBuf)> {
    let archive = private_archive(archive)?;
    let token = Zeroizing::new(
        std::env::var("PARITY_UPSTOX_ANALYTICS_TOKEN")
            .context("the owner Analytics Token is required")?,
    );
    Ok((
        HistoricalClient::with_history_lanes(&token, db.clone(), lanes.into())?,
        archive,
    ))
}

async fn project(
    db: &PgPool,
    scope: &str,
    archive: &Path,
    selected: Option<(Uuid, Uuid)>,
    lanes: u8,
    report: bool,
) -> Result<usize> {
    let candidates = match selected {
        Some((window, route)) => vec![(window, route, Uuid::nil(), None)],
        None => {
            sqlx::query_as::<_, (Uuid, Uuid, Uuid, Option<Uuid>)>(
                "SELECT * FROM history_slice.claim_provider_projections($1,$2)",
            )
            .bind(scope)
            .bind(4 * i32::from(lanes))
            .fetch_all(db)
            .await?
        }
    };
    tracing::debug!(
        lanes,
        queued = candidates.len(),
        "scheduled provider chart projection"
    );
    use futures_util::StreamExt;
    let candidates = candidates.into_iter().enumerate();
    let groups: Vec<Vec<_>> = if lanes == 1 {
        candidates
            .map(|(index, (window, route, _, lease))| vec![(index, window, route, lease)])
            .collect()
    } else {
        // Serialize competing routes for a security across venues, frames,
        // and adjustment editions.
        let mut groups = BTreeMap::<Uuid, Vec<_>>::new();
        for (index, (window, route, instrument, lease)) in candidates {
            groups
                .entry(instrument)
                .or_default()
                .push((index, window, route, lease));
        }
        groups.into_values().collect()
    };
    let mut outcomes: Vec<_> = futures_util::stream::iter(groups)
        .map(|group| async move {
            let mut outcomes = Vec::with_capacity(group.len());
            for (index, window, route, lease) in group {
                let result = project_one(db, scope, archive, window, route).await;
                if let Some(token) = lease {
                    let retry = !matches!(&result, Ok(Some(_)));
                    if let Err(error) = sqlx::query(
                        "SELECT history_slice.finish_provider_projection_lease($1,$2,$3,$4)",
                    )
                    .bind(window)
                    .bind(route)
                    .bind(token)
                    .bind(retry)
                    .execute(db)
                    .await
                    {
                        tracing::warn!(%window, %route, %error, "provider projection lease will expire");
                    }
                }
                outcomes.push((index, window, route, result));
            }
            outcomes
        })
        .buffer_unordered(usize::from(lanes))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flatten()
        .collect();
    outcomes.sort_unstable_by_key(|(index, ..)| *index);
    let mut failed = false;
    let mut published = 0;
    for (_, window, route, result) in outcomes {
        match result {
            Ok(Some(receipt)) => {
                published += 1;
                println!(
                    "{}",
                    serde_json::json!({"window":window,"route":route,"projection":receipt})
                );
            }
            Ok(None) if report => println!(
                "{}",
                serde_json::json!({"window":window,"route":route,"outcome":"waiting-for-compatible-review"})
            ),
            Ok(None) => {}
            Err(error) if selected.is_some() => return Err(error),
            Err(error) => {
                let code = error
                    .downcast_ref::<sqlx::Error>()
                    .and_then(sqlx::Error::as_database_error)
                    .and_then(|error| error.code());
                tracing::warn!(%window, %route, sqlstate = ?code, "provider projection did not commit");
                failed = true;
            }
        }
    }
    ensure!(
        !failed,
        "one or more provider history projections will retry"
    );
    Ok(published)
}

async fn project_one(
    db: &PgPool,
    scope: &str,
    archive: &Path,
    window: Uuid,
    route: Uuid,
) -> Result<Option<provider_projection::Receipt>> {
    let Some(proof) = provider_projection::slice(db, scope, window, route).await? else {
        return Ok(None);
    };
    let job = Job {
        window_id: window,
        lease_token: Uuid::nil(),
        series_id: proof.series_id,
        instrument_key: proof.instrument_key.clone(),
        frame: proof.frame.clone(),
        first_date: proof.capture_first,
        last_date: proof.capture_last,
        attempt: 0,
    };
    let file = archive.join(format!("{window}.pvh"));
    let load_started = Instant::now();
    let capture = match read_archive(&file, &job).await {
        Ok(None) => anyhow::bail!("provider archive is missing and can be restored"),
        Ok(capture) => capture,
        Err(error)
            if error.downcast_ref::<io::Error>().is_some_and(|error| {
                matches!(
                    error.kind(),
                    io::ErrorKind::PermissionDenied | io::ErrorKind::Interrupted
                )
            }) =>
        {
            return Err(error);
        }
        Err(_) => None,
    };
    let bytes = capture
        .as_ref()
        .filter(|capture| {
            capture.requested == proof.requested_at && capture.observed == proof.observed_at
        })
        .map_or([].as_slice(), |capture| capture.body.as_slice());
    let load_ms = load_started.elapsed().as_millis();
    let started = Instant::now();
    // First writes for older dates can contend with vacuum while TimescaleDB
    // creates a chunk and clones its foreign keys. Retry a whole transaction.
    let mut retry = [300, 750, 1_500].into_iter();
    let receipt = loop {
        match provider_projection::publish(db, scope, &proof, bytes).await {
            Ok(receipt) => break receipt,
            Err(error) => {
                let code = error
                    .downcast_ref::<sqlx::Error>()
                    .and_then(sqlx::Error::as_database_error)
                    .and_then(|failure| failure.code());
                let delay = retry
                    .next()
                    .filter(|_| matches!(code.as_deref(), Some("55P03" | "40001" | "40P01")));
                let Some(delay) = delay else {
                    return Err(error);
                };
                tracing::warn!(%window, %route, sqlstate = ?code, retry_ms = delay, "retrying provider projection transaction");
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            }
        }
    };
    tracing::info!(%window, %route, outcome = receipt.outcome, load_ms,
        projection_ms = started.elapsed().as_millis(), inserted_rows = receipt.inserted_rows);
    Ok(Some(receipt))
}

async fn process(
    db: &PgPool,
    client: &HistoricalClient,
    archive: &Path,
    jobs: Vec<Job>,
) -> Result<()> {
    let mut pending = jobs
        .into_iter()
        .map(|job| execute(db, client, archive, job))
        .collect::<futures_util::stream::FuturesUnordered<_>>();
    use futures_util::StreamExt;
    let mut failed = false;
    while let Some(receipt) = pending.next().await {
        match receipt {
            Ok(row) => println!("{row}"),
            Err(error) => {
                failed = true;
                let code = error
                    .downcast_ref::<sqlx::Error>()
                    .and_then(sqlx::Error::as_database_error)
                    .and_then(|error| error.code());
                tracing::warn!(sqlstate = ?code, "provider lease requires recovery");
            }
        }
    }
    ensure!(!failed, "one or more provider leases require recovery");
    Ok(())
}

fn retry(error: &FetchError, attempt: i32) -> (&'static str, i32) {
    let delay = 15 * (1_i32 << attempt.clamp(0, 7));
    match error {
        FetchError::Cooldown(wait) => ("throttled", wait.as_secs().clamp(1, 86_400) as i32),
        FetchError::QuotaUnavailable | FetchError::Busy => ("quota", 15),
        FetchError::RequestTransport { .. } | FetchError::Transport => ("transport", delay),
        FetchError::Response(code) if code.as_u16() == 401 || code.as_u16() == 403 => {
            ("access", 900)
        }
        FetchError::Response(_) => ("unavailable", delay),
        FetchError::InvalidRequest(_) | FetchError::HistoricalWindowRejected(_) => {
            ("invalid-window", delay)
        }
        FetchError::Oversized | FetchError::Decode(_) => ("invalid-response", delay),
    }
}

async fn execute(
    db: &PgPool,
    client: &HistoricalClient,
    archive: &Path,
    job: Job,
) -> Result<serde_json::Value> {
    let started = Instant::now();
    let path = archive.join(format!("{}.pvh", job.window_id));
    let mut http_ms = None;
    let allowed = || async {
        sqlx::query_scalar::<_, bool>("SELECT history_slice.provider_history_claim_current($1,$2)")
            .bind(job.window_id)
            .bind(job.lease_token)
            .fetch_one(db)
            .await
    };
    ensure!(allowed().await?, "provider capture authorization changed");
    let capture = match read_archive(&path, &job).await {
        Ok(Some(capture)) => Ok((capture, true)),
        Err(error) if error.downcast_ref::<io::Error>().is_some() => Err(("interrupted", 60)),
        Err(_) => Err(("invalid-response", 900)),
        Ok(None) => {
            let requested = Utc::now();
            let sent = Instant::now();
            let body = if job.frame == "1m" {
                client.fetch_minute_bytes(&job.minute(), false).await
            } else {
                client.fetch_daily_bytes(&job.daily()).await
            };
            http_ms = Some(sent.elapsed().as_millis());
            body.map(|body| {
                (
                    Capture {
                        requested,
                        observed: Utc::now(),
                        body,
                    },
                    false,
                )
            })
            .map_err(|error| retry(&error, job.attempt))
        }
    };
    let validation_started = Instant::now();
    let mut archive_ms = None;
    let mut parse_ms = None;
    let mut observed_fields = None;
    let mut persistence = None;
    let (result, delay) = match capture {
        Ok((capture, recovered)) => match {
            // Each in-flight request owns at most one blocking task. The claim
            // lanes already bound response memory, parsing and archive work.
            let parse_job = job.clone();
            let (capture, parsed) = tokio::task::spawn_blocking(move || {
                let parsed = parse_job.count(&capture.body);
                (capture, parsed)
            })
            .await?;
            parse_ms = Some(validation_started.elapsed().as_millis());
            parsed.map(|count| (capture, count))
        } {
            Ok((_, 0)) => ("empty", 900),
            Err(_) => ("invalid-response", 900),
            Ok((capture, count)) => {
                let mut tx = db.begin().await?;
                let current: bool = sqlx::query_scalar(
                    "SELECT history_slice.provider_history_claim_current($1,$2)",
                )
                .bind(job.window_id)
                .bind(job.lease_token)
                .fetch_one(&mut *tx)
                .await?;
                ensure!(current, "provider capture rights withdrawn");
                let archive_started = Instant::now();
                let archive_path = path.clone();
                let archive_job = job.clone();
                let (retained, count, digest) =
                    tokio::task::spawn_blocking(move || -> Result<_> {
                        let (retained, concurrent) = if recovered {
                            (capture, false)
                        } else {
                            save(&archive_path, &archive_job, capture)
                                .context("unable to persist provider envelope")?
                        };
                        let count = if concurrent {
                            archive_job.count(&retained.body)?
                        } else {
                            count
                        };
                        let digest = Sha256::digest(&retained.body).to_vec();
                        Ok((retained, count, digest))
                    })
                    .await??;
                archive_ms = Some(archive_started.elapsed().as_millis());
                ensure!(count > 0, "retained provider response is empty");
                let uri = reqwest::Url::from_file_path(&path)
                    .map_err(|_| anyhow::anyhow!("invalid private archive location"))?;
                observed_fields = Some((
                    retained.requested,
                    retained.observed,
                    digest,
                    uri.to_string(),
                    retained.body.len() as i64,
                    count as i32,
                ));
                persistence = Some(tx);
                ("captured", 1)
            }
        },
        Err(retry) => retry,
    };
    let validation_ms = validation_started.elapsed().as_millis();
    let persist_started = Instant::now();
    let (requested, observed, digest, location, bytes, records) = observed_fields.map_or(
        (None, None, None, None, None, None),
        |(a, b, c, d, e, f)| (Some(a), Some(b), Some(c), Some(d), Some(e), Some(f)),
    );
    let mut persistence = match persistence {
        Some(tx) => tx,
        None => db.begin().await?,
    };
    let committed: bool = sqlx::query_scalar("SELECT history_slice.finish_provider_history($1,$2,$3::reference.code,$4,$5,$6,$7,$8,$9,$10)")
        .bind(job.window_id).bind(job.lease_token).bind(result).bind(delay).bind(requested)
        .bind(observed).bind(digest).bind(location).bind(bytes).bind(records).fetch_one(&mut *persistence).await?;
    ensure!(committed, "provider window lease is stale");
    persistence.commit().await?;
    let persist_ms = persist_started.elapsed().as_millis();
    tracing::info!(window = %job.window_id, series = %job.series_id, outcome = result,
        attempt = job.attempt, rows = ?records, http_ms = ?http_ms, validation_ms, persist_ms);
    Ok(
        serde_json::json!({"window":job.window_id,"series":job.series_id,"outcome":result,
        "frame":job.frame,"from":job.first_date,"through":job.last_date,"attempt":job.attempt,
        "rows":records,"http_path_ms":http_ms,"parse_validation_ms":parse_ms,"archive_ms":archive_ms,
        "validate_and_archive_ms":validation_ms,
        "persist_ms":persist_ms,"elapsed_ms":started.elapsed().as_millis()}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn partitions_cover_each_date_once(offset in 0..1600_u64, length in 0..900_u64, minute in any::<bool>()) {
            let floor = if minute { "2022-01-01" } else { "2000-01-01" };
            let start = floor.parse::<NaiveDate>().unwrap() + chrono::Days::new(offset);
            let end = start + chrono::Days::new(length);
            let frame = if minute { "1m" } else { "1d" };
            let plan = windows(frame, start, end).unwrap();
            prop_assert_eq!(plan[0].0, start);
            prop_assert_eq!(plan.last().unwrap().1, end);
            for pair in plan.windows(2) {
                prop_assert_eq!(pair[0].1.succ_opt(), Some(pair[1].0));
            }
            for (first, last) in plan {
                let job = job(frame, first, last);
                let accepted = if minute { job.minute().url() } else { job.daily().url() };
                prop_assert!(accepted.is_ok());
            }
        }

        #[test]
        fn archive_recovers_exact_bytes_and_rejects_modified_bytes(body in proptest::collection::vec(any::<u8>(), 1..4096)) {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("window.pvh");
            let date = "2024-09-02".parse().unwrap();
            let job = job("1m", date, date);
            let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
            let capture = Capture { requested: now, observed: now, body: body.clone() };
            prop_assert!(!save(&path, &job, capture).unwrap().1);
            let replay = load(&path, &job).unwrap().unwrap();
            prop_assert_eq!(replay.body, body);
            prop_assert_eq!(replay.observed, now);
            let mut changed = fs::read(&path).unwrap();
            *changed.last_mut().unwrap() ^= 1;
            fs::write(&path, changed).unwrap();
            prop_assert!(load(&path, &job).is_err());
        }

        #[test]
        fn exact_ohlcv_replays_and_conflicts_are_independent_of_arrival(
            low in 1..1_000_000_i64, span in 1..1000_i64, volume in 0..1_000_000_i64, reverse in any::<bool>(),
        ) {
            let date = "2024-09-02".parse().unwrap();
            let job = job("1m", date, date);
            let quote = serde_json::json!(["2024-09-02T09:15:00+05:30", low, low + span, low,
                low + span, volume, 0]);
            let mut corrected = quote.clone();
            corrected[5] = (volume + 1).into();
            let other_minute = serde_json::json!(["2024-09-02T09:16:00+05:30", low, low + span,
                low, low + span, volume, 0]);
            let reply = |mut rows: Vec<serde_json::Value>| {
                if reverse { rows.reverse(); }
                serde_json::to_vec(&serde_json::json!({"status":"success","data":{"candles":rows}})).unwrap()
            };
            let decoded = job.minute().decode(&reply(vec![quote.clone(), other_minute, quote.clone()])).unwrap();
            prop_assert_eq!(decoded.len(), 2);
            prop_assert!(decoded[0].at < decoded[1].at);
            prop_assert_eq!(decoded[0].bar.open.clone(), bigdecimal::BigDecimal::from(low));
            prop_assert_eq!(decoded[0].bar.volume, volume);
            prop_assert!(job.minute().decode(&reply(vec![quote.clone(), corrected])).is_err());
            let mut malformed = quote;
            malformed[2] = (low - 1).into();
            prop_assert!(job.minute().decode(&reply(vec![malformed])).is_err());
        }
    }

    fn job(frame: &str, first_date: NaiveDate, last_date: NaiveDate) -> Job {
        Job {
            window_id: Uuid::new_v4(),
            lease_token: Uuid::new_v4(),
            series_id: Uuid::new_v4(),
            instrument_key: "NSE_EQ|INE002A01018".into(),
            frame: frame.into(),
            first_date,
            last_date,
            attempt: 1,
        }
    }

    #[test]
    fn compressed_archive_reconstructs_original_and_rejects_an_appended_frame() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("window.pvh");
        let date = "2024-09-02".parse().unwrap();
        let job = job("1m", date, date);
        let body = b"{\"open\":148.25,\"close\":150.10,\"volume\":5323}".repeat(1000);
        let now = Utc::now();
        let capture = Capture {
            requested: now,
            observed: now,
            body: body.clone(),
        };
        save(&path, &job, capture).unwrap();
        let mut stored = fs::read(&path).unwrap();
        assert!(stored.starts_with(COMPRESSED_MAGIC));
        assert!(stored.len() < body.len());
        assert_eq!(load(&path, &job).unwrap().unwrap().body, body);
        stored.extend(zstd::bulk::compress(&body, 1).unwrap());
        fs::write(&path, stored).unwrap();
        assert!(load(&path, &job).is_err());
    }
}
