//! Explicit, bounded synthetic maintenance in the separate history database.
use chrono::{DateTime, Utc};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions, types::Json};
use uuid::Uuid;

use crate::analytics::SeriesKey;

use super::{Access, GrantUse, History, HistoryError, HistoryService, ObservationKind};

pub(super) const MAINTENANCE_KEY: i64 = 0x5041_5249_5459_4849;
type Result<T> = std::result::Result<T, HistoryError>;

#[derive(Debug, Clone, Copy)]
pub enum AgedTable {
    Observations,
    Candles,
}

impl AgedTable {
    fn name(self) -> &'static str {
        match self {
            Self::Observations => "observation",
            Self::Candles => "candle",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Retention {
    pub id: Uuid,
    pub series: SeriesKey,
    pub kind: ObservationKind,
    /// Caller supplies the cutoff after applying all applicable source rights.
    pub cutoff: DateTime<Utc>,
    pub correction_floor: DateTime<Utc>,
    pub replay_floor: DateTime<Utc>,
    pub max_rows: u32,
}

#[derive(Debug, Clone, Copy)]
pub struct RetentionHold {
    pub series: SeriesKey,
    pub id: Uuid,
    pub kind: ObservationKind,
    pub from: DateTime<Utc>,
    pub until: DateTime<Utc>,
}

#[derive(Debug, serde::Serialize)]
pub struct RetentionResult {
    pub removed: u64,
    pub replay: bool,
}

pub struct Maintenance(History);

pub(super) async fn admit(db: &mut PgConnection, exclusive: bool) -> Result<()> {
    let sql = if exclusive {
        "SELECT pg_try_advisory_xact_lock($1)"
    } else {
        "SELECT pg_try_advisory_xact_lock_shared($1)"
    };
    let permitted: bool = sqlx::query_scalar(sql)
        .bind(MAINTENANCE_KEY)
        .fetch_one(db)
        .await?;
    if permitted {
        Ok(())
    } else {
        Err(HistoryError::Busy)
    }
}

impl Maintenance {
    pub async fn connect(options: PgConnectOptions) -> Result<Self> {
        let mut db = History::connect(options)
            .await
            .map_err(|_| HistoryError::Storage)?;
        sqlx::raw_sql("SET lock_timeout='250ms'; SET idle_in_transaction_session_timeout='3s'")
            .execute(&mut db.0)
            .await?;
        Ok(Self(db))
    }

    pub async fn hold(
        &mut self,
        service: &HistoryService,
        access: &Access,
        hold: RetentionHold,
    ) -> Result<()> {
        let RetentionHold {
            series,
            id,
            kind,
            from,
            until,
        } = hold;
        if id.is_nil() || from >= until {
            return Err(HistoryError::Invalid);
        }
        service.authorize(access, series, GrantUse::Retain).await?;
        let mut tx = self.0.0.begin().await?;
        let result = async {
            admit(&mut tx, true).await?;
            let updated = sqlx::query(
                "INSERT INTO history_slice.retention_hold (stream,id,kind,protected)
             SELECT s.id,$2,$3,tstzrange($4,$5,'[)') FROM history_slice.stream s WHERE s.series=$1
               AND NOT EXISTS (SELECT 1 FROM history_slice.retained_from f
                               WHERE f.stream=s.id AND f.kind=$3 AND f.earliest > $4)",
            )
            .bind(Json(series))
            .bind(id)
            .bind(kind.code())
            .bind(from)
            .bind(until)
            .execute(&mut *tx)
            .await?;
            if updated.rows_affected() != 1 {
                return Err(HistoryError::Invalid);
            }
            service.authorize(access, series, GrantUse::Retain).await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub async fn expire(
        &mut self,
        service: &HistoryService,
        access: &Access,
        policy: Retention,
    ) -> Result<RetentionResult> {
        if policy.id.is_nil()
            || !(1..=50_000).contains(&policy.max_rows)
            || policy.cutoff
                > policy
                    .correction_floor
                    .min(policy.replay_floor)
                    .min(Utc::now())
            || policy.series.source != crate::market_data::synthetic::SOURCE
            || policy.kind == ObservationKind::TradeAmendment
        {
            return Err(HistoryError::Invalid);
        }
        service
            .authorize(access, policy.series, GrantUse::Retain)
            .await?;
        let mut tx = self.0.0.begin().await?;
        let result = expire_transaction(&mut tx, service, access, policy).await;
        match result {
            Ok(result) if !result.replay => {
                tx.commit().await?;
                Ok(result)
            }
            result => {
                tx.rollback().await?;
                result
            }
        }
    }

    /// Opt-in layout for an isolated database. No background jobs are installed.
    pub async fn configure_columnstore(&mut self, table: AgedTable) -> Result<()> {
        let mut tx = self.0.0.begin().await?;
        let result = async {
            admit(&mut tx, true).await?;
            require_columnstore(&mut tx).await?;
            let order = match table {
                AgedTable::Observations => "effective DESC, submicro DESC",
                AgedTable::Candles => "start_at DESC, edition DESC",
            };
            let sql = format!("ALTER TABLE history_slice.{} SET (timescaledb.enable_columnstore=true, timescaledb.segmentby='stream', timescaledb.orderby='{order}')",table.name());
            sqlx::query(&sql).execute(&mut *tx).await?;
            Ok(())
        }.await;
        finish(tx, result).await
    }

    /// Move one chunk whose complete time range is older than the supplied cutoff.
    pub async fn convert(
        &mut self,
        table: AgedTable,
        chunk: &str,
        cutoff: DateTime<Utc>,
        to_columnstore: bool,
    ) -> Result<()> {
        if cutoff > Utc::now() || chunk.len() > 128 {
            return Err(HistoryError::Invalid);
        }
        let mut tx = self.0.0.begin().await?;
        let result = async {
            sqlx::raw_sql("SET LOCAL lock_timeout='250ms'; SET LOCAL statement_timeout='15s'; SET LOCAL work_mem='16MB'; SET LOCAL temp_file_limit='256MB'")
                .execute(&mut *tx).await?;
            admit(&mut tx, true).await?;
            require_columnstore(&mut tx).await?;
            let eligible: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM timescaledb_information.chunks
                 WHERE hypertable_schema='history_slice' AND hypertable_name=$1
                   AND format('%I.%I',chunk_schema,chunk_name)=$2 AND range_end <= $3
                   AND range_end <= coalesce((SELECT min(from_at) FROM history_slice.epoch WHERE NOT sealed),'infinity'))",
            ).bind(table.name()).bind(chunk).bind(cutoff).fetch_one(&mut *tx).await?;
            if !eligible { return Err(HistoryError::Invalid); }
            let sql = if to_columnstore { "CALL convert_to_columnstore($1::text::regclass)" }
                else { "CALL convert_to_rowstore($1::text::regclass)" };
            sqlx::query(sql).bind(chunk).execute(&mut *tx).await?;
            Ok(())
        }.await;
        finish(tx, result).await
    }
}

async fn finish(tx: sqlx::Transaction<'_, sqlx::Postgres>, result: Result<()>) -> Result<()> {
    if result.is_ok() {
        tx.commit().await?;
    } else {
        tx.rollback().await?;
    }
    result
}

async fn expire_transaction(
    db: &mut PgConnection,
    service: &HistoryService,
    access: &Access,
    policy: Retention,
) -> Result<RetentionResult> {
    sqlx::raw_sql("SET LOCAL lock_timeout='250ms'; SET LOCAL statement_timeout='5s'")
        .execute(&mut *db)
        .await?;
    admit(db, true).await?;
    let stream: Uuid = sqlx::query_scalar("SELECT id FROM history_slice.stream WHERE series=$1")
        .bind(Json(policy.series))
        .fetch_optional(&mut *db)
        .await?
        .ok_or(HistoryError::Invalid)?;
    let prior: Option<(String, DateTime<Utc>, i64)> = sqlx::query_as(
        "SELECT kind,cutoff,removed FROM history_slice.retention_receipt WHERE stream=$1 AND id=$2",
    )
    .bind(stream)
    .bind(policy.id)
    .fetch_optional(&mut *db)
    .await?;
    if let Some((kind, cutoff, removed)) = prior {
        if kind != policy.kind.code() || cutoff != policy.cutoff {
            return Err(HistoryError::Conflict);
        }
        return Ok(RetentionResult {
            removed: removed as u64,
            replay: true,
        });
    }
    let eligible: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS (SELECT 1 FROM history_slice.epoch WHERE stream=$1 AND NOT sealed AND from_at < $3)
              AND NOT EXISTS (SELECT 1 FROM history_slice.retention_hold WHERE stream=$1 AND kind=$2
                  AND protected && tstzrange(NULL,$3,'[)'))
              AND NOT EXISTS (SELECT 1 FROM history_slice.retained_from WHERE stream=$1 AND kind=$2
                  AND earliest >= $3)
              AND NOT EXISTS (SELECT 1 FROM history_slice.trade_amendment a
                  JOIN history_slice.observation_identity i ON i.stream=a.stream AND i.identity=a.original
                  WHERE a.stream=$1 AND $2='trade' AND i.effective < $3)",
        ).bind(stream).bind(policy.kind.code()).bind(policy.cutoff).fetch_one(&mut *db).await?;
    if !eligible {
        return Err(HistoryError::Conflict);
    }
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT 1 FROM history_slice.observation
             WHERE stream=$1 AND kind=$2 AND effective < $3 LIMIT $4) candidates",
    )
    .bind(stream)
    .bind(policy.kind.code())
    .bind(policy.cutoff)
    .bind(i64::from(policy.max_rows) + 1)
    .fetch_one(&mut *db)
    .await?;
    if count > i64::from(policy.max_rows) {
        return Err(HistoryError::Invalid);
    }
    let removed = sqlx::query(
        "DELETE FROM history_slice.observation WHERE stream=$1 AND kind=$2 AND effective < $3",
    )
    .bind(stream)
    .bind(policy.kind.code())
    .bind(policy.cutoff)
    .execute(&mut *db)
    .await?
    .rows_affected();
    if removed != count as u64 {
        return Err(HistoryError::Conflict);
    }
    sqlx::query(
        "INSERT INTO history_slice.retained_from VALUES ($1,$2,$3)
             ON CONFLICT(stream,kind) DO UPDATE SET earliest=excluded.earliest",
    )
    .bind(stream)
    .bind(policy.kind.code())
    .bind(policy.cutoff)
    .execute(&mut *db)
    .await?;
    sqlx::query(
        "UPDATE history_slice.stream SET retention_version=retention_version+1,visible=visible+1 WHERE id=$1",
    )
    .bind(stream)
    .execute(&mut *db)
    .await?;
    sqlx::query("INSERT INTO history_slice.retention_receipt (stream,id,kind,cutoff,removed) VALUES ($1,$2,$3,$4,$5)")
            .bind(stream).bind(policy.id).bind(policy.kind.code()).bind(policy.cutoff).bind(count).execute(&mut *db).await?;
    service
        .authorize(access, policy.series, GrantUse::Retain)
        .await?;
    Ok(RetentionResult {
        removed,
        replay: false,
    })
}

async fn require_columnstore(db: &mut PgConnection) -> Result<()> {
    let enabled: bool = sqlx::query_scalar(
        "SELECT current_setting('timescaledb.license',true)='timescale' AND EXISTS
           (SELECT 1 FROM pg_extension WHERE extname='timescaledb' AND extversion='2.32.1')",
    )
    .fetch_one(db)
    .await?;
    if enabled {
        Ok(())
    } else {
        Err(HistoryError::Denied)
    }
}
