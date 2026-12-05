use std::{fmt, fmt::Write as _, net::IpAddr, path::Path, time::Instant};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions, types::Json};
use uuid::Uuid;

use crate::analytics::{HistoricalRevision, SeriesKey};

use super::{Epoch, Frame, GapReason, Journal, MAX_CONTINUOUS_BATCH, Trade};

static MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!("./history-migrations");

pub struct History(pub(super) PgConnection, bool);

const STAGE_COLUMNS: &str = "position bigint PRIMARY KEY, digest bytea, effective timestamptz, submicro smallint, body jsonb";

#[derive(Default, Serialize)]
pub struct BatchProfile {
    pub frames: usize,
    pub entitlement_ns: u128,
    pub copy_bytes: usize,
    pub copy_encode_ns: u128,
    pub transaction_begin_ns: u128,
    pub stream_lock_ns: u128,
    pub stage_ns: u128,
    pub copy_ns: u128,
    pub receipts_match_ns: u128,
    pub identity_ns: u128,
    pub observation_ns: u128,
    pub candle_ns: u128,
    pub receipt_write_ns: u128,
    pub checkpoint_ns: u128,
    pub commit_ns: u128,
}

fn lap(timer: &mut Instant) -> u128 {
    std::mem::replace(timer, Instant::now())
        .elapsed()
        .as_nanos()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Progress {
    pub through: i64,
    pub sealed: bool,
    pub gap: Option<GapReason>,
    pub from: DateTime<Utc>,
    pub until: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredEdition {
    pub edition: i64,
    pub epoch: Uuid,
    pub revision: HistoricalRevision,
}

#[derive(Debug)]
pub(super) struct Conflict(&'static str);
impl fmt::Display for Conflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Conflict {}

impl History {
    pub async fn confirmed(&mut self, epoch: &Epoch) -> Result<Option<Progress>> {
        let result: Option<(Json<Epoch>, i64, bool, Option<String>)> = sqlx::query_as(
            "SELECT manifest,through,sealed,gap_reason FROM history_slice.epoch WHERE stream=$1 AND id=$2",
        ).bind(epoch.stream).bind(epoch.epoch).fetch_optional(&mut self.0).await?;
        result
            .map(|(manifest, through, sealed, gap)| {
                ensure!(
                    manifest.0 == *epoch,
                    "database epoch differs from journal manifest"
                );
                progress(epoch, through, sealed, gap.as_deref())
            })
            .transpose()
    }

    pub async fn connect(options: PgConnectOptions) -> Result<Self> {
        let host = options.get_host().parse::<IpAddr>().ok();
        let suffix = options
            .get_database()
            .and_then(|name| name.strip_prefix("parity_history_test_"));
        ensure!(
            options.get_socket().is_none()
                && host.is_some_and(|ip| ip.is_loopback())
                && suffix
                    .is_some_and(|s| s.len() == 32 && s.bytes().all(|c| c.is_ascii_hexdigit())),
            "history slice requires a disposable loopback history database"
        );
        let mut db = tokio::time::timeout(
            std::time::Duration::from_secs(4),
            PgConnection::connect_with(&options),
        )
        .await??;
        let settings: (String, String) = sqlx::query_as(
            "SELECT current_setting('server_version_num'), current_setting('fsync')",
        )
        .fetch_one(&mut db)
        .await?;
        ensure!(
            settings == ("180007".into(), "on".into()),
            "expected PostgreSQL 18.7 with fsync on"
        );
        sqlx::raw_sql(
            "SET statement_timeout = '15s'; SET lock_timeout = '3s'; SET synchronous_commit = on",
        )
        .execute(&mut db)
        .await?;
        Ok(Self(db, false))
    }

    pub async fn reuse_staging(&mut self) -> Result<()> {
        if !self.1 {
            sqlx::raw_sql(&format!(
                "CREATE TEMP TABLE stage_history({STAGE_COLUMNS}) ON COMMIT DELETE ROWS"
            ))
            .execute(&mut self.0)
            .await?;
            self.1 = true;
        }
        Ok(())
    }

    pub async fn migrate(&mut self) -> Result<()> {
        MIGRATIONS.run(&mut self.0).await?;
        let extension: String =
            sqlx::query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")
                .fetch_one(&mut self.0)
                .await?;
        ensure!(extension == "2.32.1", "unexpected TimescaleDB release");
        Ok(())
    }

    /// Replay the finite journal. A connection failure leaves the journal intact for the next attempt.
    pub async fn replay(&mut self, path: &Path) -> Result<Progress> {
        self.replay_measured(path, |_| {}).await
    }

    pub async fn replay_measured(
        &mut self,
        path: &Path,
        mut emit: impl FnMut(serde_json::Value),
    ) -> Result<Progress> {
        let mut timer = Instant::now();
        let mut journal = Journal::open(path)?;
        journal.recover()?;
        emit(serde_json::json!({"recovery_scan_ns": lap(&mut timer)}));
        let epoch = journal.epoch().clone();
        let mut progress = None;
        loop {
            let read = Instant::now();
            let batch = journal.read_batch()?;
            if batch.is_empty() {
                break;
            }
            let read = read.elapsed().as_nanos();
            let (recorded, profile) = self.persist_profiled(&epoch, &batch).await?;
            emit(serde_json::json!({"decode_and_checksum_ns": read,"persist":profile}));
            progress = Some(recorded);
        }
        progress.context("journal missing terminal receipt")
    }

    /// The return value follows a synchronous database commit, including exact replay.
    pub async fn persist(&mut self, epoch: &Epoch, batch: &[(i64, Frame)]) -> Result<Progress> {
        Ok(self.persist_profiled(epoch, batch).await?.0)
    }

    pub async fn persist_profiled(
        &mut self,
        epoch: &Epoch,
        batch: &[(i64, Frame)],
    ) -> Result<(Progress, BatchProfile)> {
        let mut timer = Instant::now();
        epoch.validate()?;
        ensure!(
            !batch.is_empty() && batch.len() <= MAX_CONTINUOUS_BATCH,
            "invalid history batch size"
        );
        let first = batch[0].0;
        let mut copy = String::new();
        for (index, (position, frame)) in batch.iter().enumerate() {
            ensure!(
                first > 0
                    && first.checked_add(index as i64) == Some(*position)
                    && (frame.close.is_none() || index + 1 == batch.len()),
                "noncontiguous batch or premature terminal frame"
            );
            frame.validate(epoch)?;
            let body = serde_json::to_string(frame)?;
            let current = Sha256::digest(body.as_bytes()).into();
            let digest = hex::encode(match frame.legacy_receipt.as_deref() {
                Some((expected, original)) if *expected == current => *original,
                _ => current,
            });
            // PostgreSQL COPY text escapes the backslashes in JSON and in the bytea input.
            let exact = frame
                .trade
                .map(|trade| trade.exchange)
                .or_else(|| frame.observation.as_ref().map(|record| record.effective));
            let submicro = exact.map_or(0, |at| at.timestamp_subsec_nanos() % 1000);
            let effective = exact.map(|at| {
                DateTime::from_timestamp_micros(at.timestamp_micros())
                    .expect("history exchange timestamp is representable")
                    .to_rfc3339()
            });
            writeln!(
                copy,
                "{position}\t\\\\x{digest}\t{}\t{submicro}\t{}",
                effective.as_deref().unwrap_or("\\N"),
                body.replace('\\', "\\\\")
            )?;
        }
        let mut profile = BatchProfile {
            frames: batch.len(),
            copy_bytes: copy.len(),
            copy_encode_ns: lap(&mut timer),
            ..BatchProfile::default()
        };
        let mut tx = self.0.begin().await?;
        profile.transaction_begin_ns = lap(&mut timer);
        match apply(
            &mut tx,
            epoch,
            first..=batch.last().expect("nonempty batch").0,
            &copy,
            self.1,
            batch.iter().any(|(_, frame)| {
                frame.observation.as_ref().is_some_and(|record| {
                    matches!(record.payload, super::Payload::TradeAmendment { .. })
                })
            }),
            &mut profile,
        )
        .await
        {
            Ok(progress) => {
                let commit = Instant::now();
                tx.commit().await?;
                profile.commit_ns = commit.elapsed().as_nanos();
                Ok((progress, profile))
            }
            Err(error) => {
                tx.rollback().await?;
                if let Some(conflict) = error.downcast_ref::<Conflict>() {
                    sqlx::query("INSERT INTO history_slice.conflict (stream,epoch,first_position,attempted_digest,reason)
                        VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING")
                        .bind(epoch.stream).bind(epoch.epoch).bind(first)
                        .bind(Sha256::digest(copy.as_bytes()).to_vec()).bind(conflict.0)
                        .execute(&mut self.0).await.context("recording historical conflict")?;
                }
                Err(error)
            }
        }
    }

    pub async fn observations(
        &mut self,
        stream: Uuid,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<Trade>> {
        validate_read(from, until, limit)?;
        let rows: Vec<(Json<Trade>, i64, i64)> = sqlx::query_as(
            "SELECT i.body,o.price,o.quantity FROM history_slice.observation o
             JOIN history_slice.observation_identity i USING (stream, identity, effective)
             WHERE o.stream=$1 AND o.effective >= $2 AND o.effective < $3 AND o.version=0
             ORDER BY o.effective,o.identity LIMIT $4",
        )
        .bind(stream)
        .bind(from)
        .bind(until)
        .bind(limit)
        .fetch_all(&mut self.0)
        .await?;
        rows.into_iter()
            .map(|(row, price, quantity)| {
                ensure!(
                    row.0.price == price && row.0.quantity == quantity,
                    "historical typed values disagree with immutable observation"
                );
                Ok(row.0)
            })
            .collect()
    }

    pub async fn editions(
        &mut self,
        stream: Uuid,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<StoredEdition>> {
        validate_read(from, until, limit)?;
        let rows: Vec<(i64, Uuid, Json<HistoricalRevision>)> = sqlx::query_as(
            "SELECT edition,epoch,value FROM history_slice.candle
             WHERE stream=$1 AND start_at >= $2 AND start_at < $3
             ORDER BY start_at,edition LIMIT $4",
        )
        .bind(stream)
        .bind(from)
        .bind(until)
        .bind(limit)
        .fetch_all(&mut self.0)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(edition, epoch, value)| StoredEdition {
                edition,
                epoch,
                revision: value.0,
            })
            .collect())
    }
}

fn validate_read(from: DateTime<Utc>, until: DateTime<Utc>, limit: i64) -> Result<()> {
    ensure!(
        from < until
            && from.timestamp_subsec_nanos().is_multiple_of(1_000)
            && until.timestamp_subsec_nanos().is_multiple_of(1_000)
            && (until - from).num_seconds() <= 31 * 86_400
            && (1..=10_000).contains(&limit),
        "history read requires a bounded time range and row limit"
    );
    Ok(())
}

async fn apply(
    db: &mut PgConnection,
    epoch: &Epoch,
    positions: std::ops::RangeInclusive<i64>,
    copy: &str,
    reuse_stage: bool,
    has_amendment: bool,
    profile: &mut BatchProfile,
) -> Result<Progress> {
    let (first, last) = positions.into_inner();
    let mut timer = Instant::now();
    super::lifecycle::admit(db, false).await?;
    sqlx::query(
        "INSERT INTO history_slice.stream (id,series) VALUES ($1,$2) ON CONFLICT (id) DO NOTHING",
    )
    .bind(epoch.stream)
    .bind(Json(epoch.series))
    .execute(&mut *db)
    .await?;
    let (series, current, edition, visible): (Json<SeriesKey>, Option<Uuid>, i64, i64) = sqlx::query_as(
        "SELECT series,current_epoch,last_edition,visible FROM history_slice.stream WHERE id=$1 FOR UPDATE",
    )
    .bind(epoch.stream)
    .fetch_one(&mut *db)
    .await?;
    if series.0 != epoch.series {
        return Err(Conflict("history series changed").into());
    }
    let prior: Option<(Json<Epoch>, i64, bool, Option<String>)> = sqlx::query_as(
        "SELECT manifest,through,sealed,gap_reason FROM history_slice.epoch WHERE stream=$1 AND id=$2")
        .bind(epoch.stream).bind(epoch.epoch).fetch_optional(&mut *db).await?;
    let (through, sealed, gap) = if let Some((manifest, through, sealed, gap)) = prior {
        if manifest.0 != *epoch {
            return Err(Conflict("history epoch manifest changed").into());
        }
        (through, sealed, gap)
    } else {
        if epoch.predecessor != current || first != 1 {
            return Err(Conflict("unexpected epoch or initial position").into());
        }
        if let Some(current) = current {
            let (sealed,): (bool,) =
                sqlx::query_as("SELECT sealed FROM history_slice.epoch WHERE stream=$1 AND id=$2")
                    .bind(epoch.stream)
                    .bind(current)
                    .fetch_one(&mut *db)
                    .await?;
            if !sealed {
                return Err(Conflict("predecessor is unsealed").into());
            }
            let live_until: Option<DateTime<Utc>> = sqlx::query_scalar(
                "SELECT until_at FROM history_slice.epoch WHERE stream=$1 AND NOT (manifest ? 'backfill')
                 ORDER BY until_at DESC LIMIT 1",
            ).bind(epoch.stream).fetch_optional(&mut *db).await?;
            if let Some(backfill) = epoch.backfill {
                let covered: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM history_slice.epoch e
                     WHERE e.stream=$1 AND NOT (manifest ? 'backfill') AND e.from_at <= $2 AND e.until_at >= $3
                       AND ($4::uuid IS NULL OR (e.id=$4 AND e.gap_reason <> 'IncompleteSource'
                         AND e.from_at=$2 AND e.until_at=$3 AND NOT EXISTS
                         (SELECT 1 FROM history_slice.gap_repair r WHERE r.stream=e.stream AND r.gap_epoch=e.id))))",
                ).bind(epoch.stream).bind(epoch.from).bind(epoch.until).bind(backfill.gap_epoch)
                    .fetch_one(&mut *db).await?;
                if !covered {
                    return Err(Conflict("backfill lacks matching admitted coverage").into());
                }
            } else if live_until.is_some_and(|until| until > epoch.from) {
                return Err(Conflict("predecessor is unsealed or coverage overlaps").into());
            } else if live_until != Some(epoch.from) {
                return Err(Conflict("successor leaves an unaccounted coverage interval").into());
            }
        }
        sqlx::query("INSERT INTO history_slice.epoch (stream,id,manifest,from_at,until_at) VALUES ($1,$2,$3,$4,$5)")
            .bind(epoch.stream).bind(epoch.epoch).bind(Json(epoch)).bind(epoch.from).bind(epoch.until)
            .execute(&mut *db).await?;
        sqlx::query("UPDATE history_slice.stream SET current_epoch=$2 WHERE id=$1")
            .bind(epoch.stream)
            .bind(epoch.epoch)
            .execute(&mut *db)
            .await?;
        (0, false, None)
    };
    if first
        > through
            .checked_add(1)
            .context("history position exhausted")?
    {
        return Err(Conflict("history checkpoint would skip positions").into());
    }

    profile.stream_lock_ns = lap(&mut timer);
    if !reuse_stage {
        sqlx::raw_sql(&format!(
            "CREATE TEMP TABLE stage_history({STAGE_COLUMNS}) ON COMMIT DROP"
        ))
        .execute(&mut *db)
        .await?;
    }
    profile.stage_ns = lap(&mut timer);
    let mut writer = db.copy_in_raw("COPY stage_history FROM STDIN").await?;
    writer.send(copy.as_bytes()).await?;
    writer.finish().await?;
    profile.copy_ns = lap(&mut timer);
    // Legacy quotes retain their acknowledged digest and may carry the retired field in the stored body.
    let bad_retry = if !reuse_stage || first <= through {
        sqlx::query_scalar(
            "SELECT coalesce(bool_or(s.position <= $3 AND
                (r.digest IS DISTINCT FROM s.digest OR
                 (r.body IS DISTINCT FROM s.body AND
                  (r.body #- '{observation,payload,interest}') IS DISTINCT FROM s.body))), false)
             FROM stage_history s LEFT JOIN history_slice.receipt r
             ON r.stream=$1 AND r.epoch=$2 AND r.position=s.position",
        )
        .bind(epoch.stream)
        .bind(epoch.epoch)
        .bind(through)
        .fetch_one(&mut *db)
        .await?
    } else {
        false
    };
    profile.receipts_match_ns = lap(&mut timer);
    if bad_retry {
        return Err(Conflict("immutable history receipt conflict").into());
    }
    if last <= through {
        return progress(epoch, through, sealed, gap.as_deref());
    }
    if sealed || (current.is_some() && current != Some(epoch.epoch) && through > 0) {
        return Err(Conflict("retired history epoch cannot append").into());
    }
    if epoch.backfill.is_some() {
        let stale: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM stage_history WHERE position>$1 AND
                (body->>'rebuild_at')::bigint<>$2)",
        )
        .bind(through)
        .bind(visible)
        .fetch_one(&mut *db)
        .await?;
        if stale {
            return Err(Conflict("historical inputs changed during reconstruction").into());
        }
    }
    let visible = visible
        .checked_add(1)
        .context("history visibility exhausted")?;

    const IDENTITY_INSERT: &str =
        "WITH records AS (
             SELECT position,effective,coalesce(body->'observation',body->'trade') AS record,
                    coalesce(body->'observation'->'payload'->>'kind','trade') AS kind
             FROM stage_history WHERE position > $2 AND effective IS NOT NULL
         ), first_record AS (
             SELECT DISTINCT ON (record->'id') record, effective FROM records ORDER BY record->'id', position
         ), added AS (
             INSERT INTO history_slice.observation_identity (stream,identity,effective,body)
             SELECT $1, record->'id', effective, record FROM first_record
             ON CONFLICT DO NOTHING RETURNING identity,body
         ), expired AS (
             SELECT 1 FROM records r JOIN history_slice.retained_from f ON f.stream=$1 AND f.kind=r.kind
             WHERE r.effective < f.earliest
         ) SELECT EXISTS(SELECT 1 FROM expired),";
    let comparison = if reuse_stage {
        // An insert already returns the exact stored body. Probe the global identity
        // index only for keys that existed before this transaction.
        "EXISTS (SELECT 1 FROM records t
            LEFT JOIN added a ON a.identity=t.record->'id'
            WHERE coalesce(a.body,(SELECT CASE WHEN t.kind IN ('quote_image','quote_snapshot')
                THEN i.body #- '{payload,interest}' ELSE i.body END FROM history_slice.observation_identity i
                WHERE i.stream=$1 AND i.identity=t.record->'id')) IS DISTINCT FROM t.record)"
    } else {
        "
         EXISTS (SELECT 1 FROM records t
             LEFT JOIN added a ON a.identity=t.record->'id'
             LEFT JOIN history_slice.observation_identity i ON i.stream=$1 AND i.identity=t.record->'id'
             WHERE coalesce(a.body, CASE WHEN t.kind IN ('quote_image','quote_snapshot')
                 THEN i.body #- '{payload,interest}' ELSE i.body END) IS DISTINCT FROM t.record)"
    };
    let (expired, conflicting_record): (bool, bool) =
        sqlx::query_as(&format!("{IDENTITY_INSERT} {comparison}"))
            .bind(epoch.stream)
            .bind(through)
            .fetch_one(&mut *db)
            .await?;
    profile.identity_ns = lap(&mut timer);
    if expired {
        return Err(Conflict("observation falls before its retention frontier").into());
    }
    if conflicting_record {
        return Err(Conflict("same observation identity with different time or body").into());
    }
    sqlx::query(
        "INSERT INTO history_slice.observation (stream,identity,effective,price,quantity,kind,version,visible,submicro)
         SELECT $1, record->'id', effective, (financial->>'price')::bigint,
                (financial->>'quantity')::bigint, coalesce(financial->>'kind','trade'),
                coalesce((record->>'version')::smallint,0), $3, submicro
         FROM (
            SELECT effective, submicro, coalesce(body->'observation',body->'trade') AS record,
                   coalesce(body->'observation'->'payload',body->'trade') AS payload
            FROM stage_history WHERE position > $2 AND effective IS NOT NULL
         ) s CROSS JOIN LATERAL (
            SELECT CASE WHEN coalesce(payload->>'kind','trade')='trade' THEN payload
                        ELSE jsonb_build_object('kind',payload->>'kind') END AS financial
         ) f ON CONFLICT DO NOTHING",
    )
    .bind(epoch.stream)
    .bind(through)
    .bind(visible)
    .execute(&mut *db)
    .await?;
    profile.observation_ns = lap(&mut timer);

    let (inserted_editions, bad_edition): (i64, bool) = sqlx::query_as(
        "WITH edits AS (
            SELECT position, ordinal, (value->'key'->>'start')::timestamptz AS start_at,
                   (value->>'revision')::numeric AS upstream, value, value->'key'->'frame' AS frame,
                   (body->>'supersedes')::bigint AS fence
            FROM stage_history, LATERAL jsonb_array_elements(body->'editions') WITH ORDINALITY AS e(value,ordinal)
            WHERE position > $3
         ), ordered AS (
             SELECT *, lag(upstream) OVER (PARTITION BY start_at,frame ORDER BY position,ordinal) AS prev,
                    row_number() OVER (ORDER BY position,ordinal) AS n FROM edits
         ), bad AS (
             SELECT 1 FROM ordered o LEFT JOIN LATERAL (
                 SELECT c.epoch,c.edition,(c.value->>'revision')::numeric AS revision FROM history_slice.candle c
                 WHERE c.stream=$1 AND c.start_at=o.start_at AND c.value->'key'->'frame'=o.frame
                 ORDER BY c.edition DESC LIMIT 1
             ) prior ON o.prev IS NULL
             WHERE CASE
                 WHEN o.prev IS NOT NULL THEN o.fence IS NOT NULL OR o.upstream <= o.prev
                 WHEN prior.epoch=$2 THEN o.fence IS NOT NULL OR o.upstream <= prior.revision
                 WHEN prior.edition IS NOT NULL THEN o.fence IS DISTINCT FROM prior.edition
                 ELSE o.fence IS NOT NULL
             END
         ), inserted AS (
             INSERT INTO history_slice.candle (stream,epoch,start_at,edition,value,visible)
             SELECT $1,$2,start_at,$4+n,value,$5 FROM ordered WHERE NOT EXISTS (SELECT 1 FROM bad)
             RETURNING 1
         ) SELECT (SELECT count(*) FROM inserted), EXISTS (SELECT 1 FROM bad)")
        .bind(epoch.stream).bind(epoch.epoch).bind(through).bind(edition).bind(visible).fetch_one(&mut *db).await?;
    profile.candle_ns = lap(&mut timer);
    if bad_edition {
        return Err(Conflict("candle producer revision did not advance").into());
    }
    sqlx::query(
        r"WITH fresh AS (
            INSERT INTO history_slice.receipt (stream,epoch,position,digest,body)
            SELECT $1,$2,position,digest,body FROM stage_history WHERE position > $3
            RETURNING position,body
          )
          INSERT INTO history_slice.quality_gap (stream,epoch,position,from_at,until_at,visible)
          SELECT $1,$2,position,
                 regexp_replace(body->'quality_gap'->>'from', '([.][0-9]{6})[0-9]+Z$', '\1Z')::timestamptz,
                 regexp_replace(body->'quality_gap'->>'until','([.][0-9]{6})[0-9]+Z$', '\1Z')::timestamptz
                     + CASE WHEN body->'quality_gap'->>'until' ~ '[.][0-9]{6}[0-9]{3}Z$'
                            THEN interval '1 microsecond' ELSE interval '0' END,$4
          FROM fresh WHERE body ? 'quality_gap'",
    ).bind(epoch.stream).bind(epoch.epoch).bind(through).bind(visible).execute(&mut *db).await?;
    profile.receipt_write_ns = lap(&mut timer);

    if has_amendment {
        apply_amendments(db, epoch, through, visible).await?;
    }

    if let Some(mode) = epoch.backfill
        && let Some(gap) = mode.gap_epoch
    {
        let repair: Option<Json<super::GapRepair>> =
            sqlx::query_scalar("SELECT body->'repair' FROM stage_history WHERE position=$1")
                .bind(last)
                .fetch_one(&mut *db)
                .await?;
        if let Some(Json(repair)) = repair {
            let declared: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM history_slice.epoch e
                 JOIN history_slice.receipt r ON r.stream=e.stream AND r.epoch=e.id AND r.position=e.through
                 WHERE e.stream=$1 AND e.id=$2 AND r.body->'missing'=$3)"
            ).bind(epoch.stream).bind(gap).bind(Json(repair)).fetch_one(&mut *db).await?;
            if !declared {
                return Err(Conflict(
                    "repair does not match an independently declared sequence gap",
                )
                .into());
            }
            let matches: i64 = sqlx::query_scalar(
                "SELECT count(DISTINCT (sequence::numeric)) FROM (
                    SELECT body->'observation'->'id'->'SourceSequence'->>'sequence' AS sequence
                    FROM history_slice.receipt WHERE stream=$1 AND epoch=$2
                      AND body->'observation'->'payload'->>'kind'='trade'
                      AND body->'observation'->'id'->'SourceSequence'->>'scope'=$3
                ) recovered WHERE sequence::numeric BETWEEN $4::text::numeric AND $5::text::numeric"
            ).bind(epoch.stream).bind(epoch.epoch).bind(repair.scope.to_string())
                .bind(repair.first.to_string()).bind(repair.last.to_string()).fetch_one(&mut *db).await?;
            if matches != (repair.last - repair.first + 1) as i64 {
                return Err(Conflict("gap repair lacks the full evidenced trade sequence").into());
            }
            sqlx::query("INSERT INTO history_slice.gap_repair VALUES ($1,$2,$3,$4,$5,$6)")
                .bind(epoch.stream)
                .bind(gap)
                .bind(epoch.epoch)
                .bind(last)
                .bind(mode.evidence)
                .bind(visible)
                .execute(&mut *db)
                .await?;
        }
    }

    let (sealed, gap): (bool, Option<String>) = sqlx::query_as(
        "SELECT body->'close' <> 'null'::jsonb, body->'close'->>'gap' FROM stage_history WHERE position=$1")
        .bind(last).fetch_one(&mut *db).await?;
    sqlx::query("UPDATE history_slice.epoch SET through=$3,sealed=$4,gap_reason=$5,visible=$6 WHERE stream=$1 AND id=$2")
        .bind(epoch.stream).bind(epoch.epoch).bind(last).bind(sealed).bind(gap.as_deref()).bind(visible)
        .execute(&mut *db).await?;
    sqlx::query(
        "UPDATE history_slice.stream SET last_edition=last_edition+$2,visible=$3 WHERE id=$1",
    )
    .bind(epoch.stream)
    .bind(inserted_editions)
    .bind(visible)
    .execute(&mut *db)
    .await?;
    profile.checkpoint_ns = lap(&mut timer);
    progress(epoch, last, sealed, gap.as_deref())
}

async fn apply_amendments(
    db: &mut PgConnection,
    epoch: &Epoch,
    through: i64,
    visible: i64,
) -> Result<()> {
    let bad: bool = sqlx::query_scalar(
        "WITH staged AS (
          SELECT position,body->'observation'->'id' identity,body->'observation'->'payload' payload
          FROM stage_history WHERE position>$3 AND body->'observation'->'payload'->>'kind'='trade_amendment'
        ), pending AS (
          SELECT DISTINCT ON (s.identity) position, identity, payload->'original' original,
            nullif(payload->'prior','null'::jsonb) AS expected
          FROM staged s WHERE NOT EXISTS (
             SELECT 1 FROM history_slice.trade_amendment a WHERE a.stream=$1 AND a.identity=s.identity
          ) ORDER BY s.identity,position
        ), ordered AS (
          SELECT *,lag(identity) OVER(PARTITION BY original ORDER BY position) predecessor FROM pending
        ), invalid AS (
          SELECT 1 FROM ordered o WHERE NOT EXISTS (
              SELECT 1 FROM history_slice.observation_identity i JOIN history_slice.observation f
              USING(stream,identity,effective) WHERE i.stream=$1 AND i.identity=o.original
                AND f.kind='trade' AND f.visible<$4 AND f.effective >= $5 AND f.effective < $6
          ) OR o.expected IS DISTINCT FROM coalesce(o.predecessor,(
              SELECT a.identity FROM history_slice.trade_amendment a
              WHERE a.stream=$1 AND a.original=o.original ORDER BY a.visible DESC,a.position DESC LIMIT 1
          ))
        ), committed AS (
          INSERT INTO history_slice.trade_amendment (stream,original,identity,epoch,position,visible)
          SELECT $1,original,identity,$2,position,$4 FROM ordered
          WHERE NOT EXISTS (SELECT 1 FROM invalid) RETURNING 1
        ) SELECT EXISTS (SELECT 1 FROM invalid)",
    ).bind(epoch.stream).bind(epoch.epoch).bind(through).bind(visible).bind(epoch.from).bind(epoch.until)
        .fetch_one(db).await?;
    if bad {
        return Err(Conflict(
            "trade amendment target is unavailable or the prior amendment changed",
        )
        .into());
    }
    Ok(())
}

pub(super) fn progress(
    epoch: &Epoch,
    through: i64,
    sealed: bool,
    gap: Option<&str>,
) -> Result<Progress> {
    let gap = gap
        .map(|text| serde_json::from_str(&format!("\"{text}\"")))
        .transpose()?;
    Ok(Progress {
        through,
        sealed,
        gap,
        from: epoch.from,
        until: epoch.until,
    })
}
