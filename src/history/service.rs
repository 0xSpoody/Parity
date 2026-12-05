use std::{
    fmt,
    future::Future,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use ring::hmac;
use serde::{Deserialize, Serialize};
use sqlx::{
    Connection, PgConnection, Postgres, QueryBuilder, postgres::PgConnectOptions, types::Json,
};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{
    analytics::{Gap, HistoricalRevision, SeriesKey, Timeframe},
    market_data::Source,
};

use super::{
    Epoch, Frame, GapReason, History, ObservationId, ObservationKind, Progress, StoredEdition,
    StoredObservation,
};

const MAX_ROWS: u16 = 1_000;
const MAX_BYTES: usize = 2 * 1024 * 1024;
const MAX_CURSOR: usize = 4_096;
const DEADLINE: Duration = Duration::from_secs(2);
const CURSOR_SECONDS: i64 = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryError {
    Invalid,
    Denied,
    Busy,
    Deadline,
    Cursor,
    Storage,
    Conflict,
}

impl fmt::Display for HistoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for HistoryError {}

impl From<sqlx::Error> for HistoryError {
    fn from(error: sqlx::Error) -> Self {
        if matches!(
            error.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("57014" | "55P03")
        ) {
            Self::Deadline
        } else {
            Self::Storage
        }
    }
}

impl From<serde_json::Error> for HistoryError {
    fn from(_: serde_json::Error) -> Self {
        Self::Storage
    }
}

type Result<T> = std::result::Result<T, HistoryError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantUse {
    Receive,
    Process,
    PersistRaw,
    Derive,
    Retain,
    QueryRaw,
    QueryDerived,
    Display,
    Export,
    Archive,
    Backup,
    Restore,
}

impl GrantUse {
    pub(super) fn code(self) -> &'static str {
        match self {
            Self::Receive => "receive",
            Self::Process => "process",
            Self::PersistRaw => "persist-raw",
            Self::Derive => "derive",
            Self::Retain => "retain",
            Self::QueryRaw => "query-raw",
            Self::QueryDerived => "query-derived",
            Self::Display => "display",
            Self::Export => "export",
            Self::Archive => "archive",
            Self::Backup => "backup",
            Self::Restore => "restore",
        }
    }
}

/// Constructed by the trusted internal host after identity resolution.
/// Neither the account nor the approved series list is read from a request.
pub struct Access {
    account: Uuid,
    source_scope: String,
    series: Box<[SeriesKey]>,
    uses: Box<[GrantUse]>,
}

impl Access {
    pub(crate) fn account(&self) -> Uuid {
        self.account
    }

    pub fn new(
        account: Uuid,
        source_scope: String,
        series: Box<[SeriesKey]>,
        uses: Box<[GrantUse]>,
    ) -> Result<Self> {
        if account.is_nil()
            || !source_scope
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            || source_scope.len() > 80
            || !source_scope
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
            || !(1..=256).contains(&series.len())
            || uses.len() > 12
        {
            return Err(HistoryError::Invalid);
        }
        Ok(Self {
            account,
            source_scope,
            series,
            uses,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Shape {
    Raw(ObservationKind),
    Latest(Timeframe),
    Editions(Timeframe),
    Gaps,
    QualityGaps,
}

impl Shape {
    fn grant(self) -> GrantUse {
        match self {
            Self::Raw(_) => GrantUse::QueryRaw,
            _ => GrantUse::QueryDerived,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadRequest {
    pub version: u8,
    pub series: SeriesKey,
    pub shape: Shape,
    pub from: DateTime<Utc>,
    pub until: DateTime<Utc>,
    pub limit: u16,
}

impl ReadRequest {
    fn validate(self) -> Result<()> {
        if self.version != 1
            || self.from >= self.until
            || self.limit == 0
            || self.limit > MAX_ROWS
            || !self.from.timestamp_subsec_nanos().is_multiple_of(1_000)
            || !self.until.timestamp_subsec_nanos().is_multiple_of(1_000)
            || self.until - self.from > chrono::TimeDelta::days(31)
        {
            return Err(HistoryError::Invalid);
        }
        if let Shape::Latest(frame) | Shape::Editions(frame) = self.shape
            && !Timeframe::STANDARD.contains(&frame)
        {
            return Err(HistoryError::Invalid);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
// Keep candle pages contiguous and avoid a heap allocation for every row.
#[allow(clippy::large_enum_variant)]
pub enum Item {
    Raw(StoredObservation),
    Candle(StoredEdition),
    QualityGap(Gap),
    Gap {
        epoch: Uuid,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
        reason: GapReason,
        repair: Option<Uuid>,
    },
}

#[derive(Debug, Serialize)]
pub struct Page {
    pub version: u8,
    pub items: Vec<Item>,
    pub next: Option<String>,
    pub retained_from: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct Contract {
    pub version: u8,
    pub series: SeriesKey,
    pub frames: Vec<Timeframe>,
}

#[derive(Debug, Serialize)]
pub struct Status {
    pub checkpoint: Option<Progress>,
    pub recorded_at: Option<DateTime<Utc>>,
    pub checkpoint_age_ms: Option<i64>,
    pub visibility: i64,
    pub unresolved_gaps: i64,
    pub pages: u64,
    pub errors: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
enum Key {
    Raw(DateTime<Utc>, i16, ObservationId),
    Candle(DateTime<Utc>, i64),
    Gap(DateTime<Utc>, Uuid),
    QualityGap(DateTime<Utc>, Uuid, i64),
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    version: u8,
    request: ReadRequest,
    account: Uuid,
    scope: String,
    grant: Uuid,
    stream: Uuid,
    frontier: i64,
    retention: i64,
    expires_at: i64,
    after: Key,
}

/// Coarse internal storage boundary. Requests and cursors have independent
/// versioned contracts. A caller can drop the future to cancel its wait.
pub trait HistoricalReader {
    fn read(
        &self,
        access: &Access,
        request: ReadRequest,
        cursor: Option<&str>,
    ) -> impl Future<Output = Result<Page>> + Send;
}

pub struct HistoryService {
    reader: Mutex<History>,
    authority: Mutex<PgConnection>,
    cursor_key: hmac::Key,
    pages: AtomicU64,
    errors: AtomicU64,
}

impl HistoryService {
    /// Use independently provisioned loopback test databases. The host must
    /// supply the same high-entropy 32-byte cursor key across reader restarts.
    pub async fn connect(
        store: PgConnectOptions,
        authority: PgConnectOptions,
        key: [u8; 32],
    ) -> Result<Self> {
        let mut reader = History::connect(store)
            .await
            .map_err(|_| HistoryError::Storage)?;
        let mut authority = History::connect(authority)
            .await
            .map_err(|_| HistoryError::Storage)?
            .0;
        for db in [&mut reader.0, &mut authority] {
            sqlx::raw_sql("SET statement_timeout='750ms'; SET lock_timeout='250ms'; SET idle_in_transaction_session_timeout='3s'; SET default_transaction_read_only=on")
                .execute(db).await?;
        }
        Ok(Self {
            reader: Mutex::new(reader),
            authority: Mutex::new(authority),
            cursor_key: hmac::Key::new(hmac::HMAC_SHA256, &key),
            pages: AtomicU64::new(0),
            errors: AtomicU64::new(0),
        })
    }

    pub async fn ready(&self) -> Result<()> {
        bounded(async {
            {
                let mut db = self.reader.try_lock().map_err(|_| HistoryError::Busy)?;
                let supported: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname='timescaledb' AND extversion='2.32.1')
                            AND to_regclass('history_slice.gap_repair') IS NOT NULL",
                ).fetch_one(&mut db.0).await?;
                if !supported {
                    return Err(HistoryError::Storage);
                }
            }
            let mut db = self.authority.try_lock().map_err(|_| HistoryError::Busy)?;
            sqlx::query("SELECT id FROM source.dataset_permission WHERE false")
                .execute(&mut *db).await?;
            Ok(())
        }).await
    }

    async fn grant(&self, access: &Access, series: SeriesKey, operation: GrantUse) -> Result<Uuid> {
        if !access.series.contains(&series) || !access.uses.contains(&operation) {
            return Err(HistoryError::Denied);
        }
        let mut db = self.authority.try_lock().map_err(|_| HistoryError::Busy)?;
        sqlx::query_scalar(
            "SELECT p.id FROM source.dataset_permission p JOIN source.dataset d ON d.id=p.dataset_id
             WHERE d.id=$1 AND d.provider_id=$2 AND p.use_code=$3 AND p.scope_code=$4
               AND p.decision='allow' AND p.effective_during @> statement_timestamp()
               AND p.recorded_during @> statement_timestamp()",
        ).bind(series.source.dataset).bind(series.source.provider).bind(operation.code())
            .bind(&access.source_scope).fetch_optional(&mut *db).await?.ok_or(HistoryError::Denied)
    }

    pub async fn authorize(
        &self,
        access: &Access,
        series: SeriesKey,
        operation: GrantUse,
    ) -> Result<Uuid> {
        bounded(self.grant(access, series, operation)).await
    }

    /// Admission for the internal writer. Low-level journal recovery remains a
    /// separate synthetic lab operation.
    pub async fn persist(
        &self,
        access: &Access,
        writer: &mut History,
        epoch: &Epoch,
        frames: &[(i64, Frame)],
    ) -> Result<Progress> {
        self.admit_batch(access, epoch, frames).await?;
        writer.persist(epoch, frames).await.map_err(|e| {
            if let Some(error) = e.downcast_ref::<HistoryError>() {
                *error
            } else if e.is::<super::store::Conflict>() {
                HistoryError::Conflict
            } else {
                HistoryError::Storage
            }
        })
    }

    pub(super) async fn admit_batch(
        &self,
        access: &Access,
        epoch: &Epoch,
        frames: &[(i64, Frame)],
    ) -> Result<()> {
        let raw = frames.iter().any(|(_, f)| f.has_observation());
        let derived = frames
            .iter()
            .any(|(_, f)| !f.editions.is_empty() || f.quality_gap.is_some());
        let grant = self
            .admit_capture(access, epoch.series, raw, derived)
            .await?;
        if let Some(grant) = grant
            && frames.iter().any(|(_, f)| {
                f.has_observation()
                    && f.observation
                        .as_ref()
                        .is_none_or(|r| r.evidence.permission != grant)
            })
        {
            return Err(HistoryError::Denied);
        }
        Ok(())
    }

    pub async fn admit_capture(
        &self,
        access: &Access,
        series: SeriesKey,
        raw: bool,
        derived: bool,
    ) -> Result<Option<Uuid>> {
        let mut operations = vec![GrantUse::Receive, GrantUse::Process, GrantUse::Retain];
        operations.extend(raw.then_some(GrantUse::PersistRaw));
        operations.extend(derived.then_some(GrantUse::Derive));
        if !access.series.contains(&series) || !operations.iter().all(|op| access.uses.contains(op))
        {
            return Err(HistoryError::Denied);
        }
        let codes: Vec<&str> = operations.iter().map(|op| op.code()).collect();
        bounded(async {
            let mut db = self.authority.try_lock().map_err(|_| HistoryError::Busy)?;
            let grants: Vec<(String, Uuid)> = sqlx::query_as(
                "SELECT p.use_code::text,p.id FROM source.dataset_permission p JOIN source.dataset d ON d.id=p.dataset_id
                 WHERE d.id=$1 AND d.provider_id=$2 AND p.use_code::text=ANY($3) AND p.scope_code=$4
                   AND p.decision='allow' AND p.effective_during @> statement_timestamp()
                   AND p.recorded_during @> statement_timestamp()",
            ).bind(series.source.dataset).bind(series.source.provider).bind(codes.as_slice())
                .bind(&access.source_scope).fetch_all(&mut *db).await?;
            if grants.len() != operations.len() {
                return Err(HistoryError::Denied);
            }
            Ok(grants.into_iter().find_map(|(code, id)| (code == GrantUse::PersistRaw.code()).then_some(id)))
        }).await
    }

    pub async fn discover(
        &self,
        access: &Access,
        instrument: Uuid,
        source: Source,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Vec<Contract>> {
        bounded(async {
            let mut out = Vec::new();
            for &series in access
                .series
                .iter()
                .filter(|s| s.instrument == instrument && s.source == source)
            {
                ReadRequest {
                    version: 1,
                    series,
                    shape: Shape::Gaps,
                    from,
                    until,
                    limit: 1,
                }
                .validate()?;
                let grant = match self.grant(access, series, GrantUse::QueryDerived).await {
                    Ok(grant) => grant,
                    Err(HistoryError::Denied) => continue,
                    Err(other) => return Err(other),
                };
                let mut db = self.reader.try_lock().map_err(|_| HistoryError::Busy)?;
                let mut tx = db.0.begin().await?;
                let result = async {
                    super::lifecycle::admit(&mut tx, false).await?;
                    let frames: Vec<i16> = sqlx::query_scalar(
                        "SELECT DISTINCT c.frame_code FROM history_slice.candle c
                     WHERE c.stream=(SELECT id FROM history_slice.stream WHERE series=$1)
                       AND c.start_at >= $2 AND c.start_at < $3 LIMIT 15",
                    )
                    .bind(Json(series))
                    .bind(from)
                    .bind(until)
                    .fetch_all(&mut *tx)
                    .await?;
                    Ok::<_, HistoryError>(frames)
                }
                .await;
                let frames = match result {
                    Ok(frames) => {
                        tx.commit().await?;
                        frames
                    }
                    Err(error) => {
                        tx.rollback().await?;
                        return Err(error);
                    }
                };
                drop(db);
                if grant != self.grant(access, series, GrantUse::QueryDerived).await? {
                    return Err(HistoryError::Denied);
                }
                if !frames.is_empty() {
                    out.push(Contract {
                        version: 1,
                        series,
                        frames: Timeframe::STANDARD
                            .into_iter()
                            .filter(|frame| frames.contains(&super::frame_code(*frame)))
                            .collect(),
                    });
                }
            }
            Ok(out)
        })
        .await
    }

    pub async fn status(&self, access: &Access, series: SeriesKey) -> Result<Status> {
        bounded(async {
            let grant = self.grant(access, series, GrantUse::QueryDerived).await?;
            let mut db = self.reader.try_lock().map_err(|_| HistoryError::Busy)?;
            #[derive(sqlx::FromRow)]
            struct Checkpoint {
                manifest: Json<Epoch>,
                through: i64,
                sealed: bool,
                gap_reason: Option<String>,
                recorded_at: Option<DateTime<Utc>>,
                visible: i64,
                gaps: i64,
            }
            let row = sqlx::query_as::<_, Checkpoint>(
                "SELECT e.manifest,e.through,e.sealed,e.gap_reason,r.recorded_at,s.visible,
                  (SELECT count(*) FROM history_slice.epoch g WHERE g.stream=s.id AND g.gap_reason IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM history_slice.gap_repair x WHERE x.stream=s.id AND x.gap_epoch=g.id)) AS gaps
                 FROM history_slice.stream s JOIN history_slice.epoch e ON e.stream=s.id AND e.id=s.current_epoch
                 LEFT JOIN history_slice.receipt r ON r.stream=e.stream AND r.epoch=e.id AND r.position=e.through
                 WHERE s.series=$1",
            ).bind(Json(series)).fetch_optional(&mut db.0).await?;
            let (checkpoint, recorded_at, visibility, unresolved_gaps) = if let Some(row) = row {
                let progress = super::store::progress(&row.manifest.0,row.through,row.sealed,row.gap_reason.as_deref())
                    .map_err(|_| HistoryError::Storage)?;
                (Some(progress), row.recorded_at, row.visible, row.gaps)
            } else { (None, None, 0, 0) };
            drop(db);
            if grant != self.grant(access, series, GrantUse::QueryDerived).await? {
                return Err(HistoryError::Denied);
            }
            Ok(Status { checkpoint, recorded_at, visibility, unresolved_gaps,
                checkpoint_age_ms: recorded_at.map(|at| (Utc::now() - at).num_milliseconds().max(0)),
                pages: self.pages.load(Ordering::Relaxed), errors: self.errors.load(Ordering::Relaxed) })
        }).await
    }

    async fn read_page(
        &self,
        access: &Access,
        request: ReadRequest,
        token: Option<&str>,
    ) -> Result<Page> {
        request.validate()?;
        let operation = request.shape.grant();
        let grant = self.grant(access, request.series, operation).await?;
        let cursor = token.map(|t| self.decode(t)).transpose()?;
        if let Some(c) = &cursor
            && (c.request != request
                || c.account != access.account
                || c.scope != access.source_scope
                || c.grant != grant
                || c.expires_at <= Utc::now().timestamp())
        {
            return Err(HistoryError::Cursor);
        }
        let mut db = self.reader.try_lock().map_err(|_| HistoryError::Busy)?;
        let mut tx = db.0.begin().await?;
        let kind = match request.shape {
            Shape::Raw(kind) => Some(kind.code()),
            _ => None,
        };
        #[derive(sqlx::FromRow)]
        struct ReadFrontier {
            admitted: bool,
            id: Option<Uuid>,
            visible: Option<i64>,
            retention_version: Option<i64>,
            earliest: Option<DateTime<Utc>>,
        }
        let admission: ReadFrontier = sqlx::query_as(
            "WITH admission AS MATERIALIZED (SELECT pg_try_advisory_xact_lock_shared($2) AS admitted)
             SELECT a.admitted,s.id,s.visible,s.retention_version,f.earliest
             FROM admission a LEFT JOIN history_slice.stream s ON a.admitted AND s.series=$1
             LEFT JOIN history_slice.retained_from f ON f.stream=s.id AND f.kind=$3",
        )
        .bind(Json(request.series))
        .bind(super::lifecycle::MAINTENANCE_KEY)
        .bind(kind)
        .fetch_one(&mut *tx)
        .await?;
        if !admission.admitted {
            tx.rollback().await?;
            return Err(HistoryError::Busy);
        }
        let Some(stream) = admission.id else {
            tx.rollback().await?;
            drop(db);
            if grant != self.grant(access, request.series, operation).await? {
                return Err(HistoryError::Denied);
            }
            return if cursor.is_some() {
                Err(HistoryError::Cursor)
            } else {
                Ok(Page {
                    version: 1,
                    items: Vec::new(),
                    next: None,
                    retained_from: None,
                })
            };
        };
        let visible = admission.visible.ok_or(HistoryError::Storage)?;
        let retention = admission.retention_version.ok_or(HistoryError::Storage)?;
        if let Some(c) = &cursor
            && (c.stream != stream || c.retention != retention || c.frontier > visible)
        {
            tx.rollback().await?;
            return Err(HistoryError::Cursor);
        }
        let frontier = cursor.as_ref().map_or(visible, |c| c.frontier);
        let after = cursor.as_ref().map(|c| c.after);
        let (items, next) = match query_page(&mut tx, stream, frontier, request, after).await {
            Ok(page) => page,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        let current = self.grant(access, request.series, operation).await;
        if current != Ok(grant) {
            tx.rollback().await?;
            return Err(current.err().unwrap_or(HistoryError::Denied));
        }
        tx.commit().await?;
        let next = next
            .map(|after| {
                self.encode(&Cursor {
                    version: 1,
                    request,
                    account: access.account,
                    scope: access.source_scope.clone(),
                    grant,
                    stream,
                    frontier,
                    retention,
                    expires_at: cursor
                        .as_ref()
                        .map_or_else(|| Utc::now().timestamp() + CURSOR_SECONDS, |c| c.expires_at),
                    after,
                })
            })
            .transpose()?;
        Ok(Page {
            version: 1,
            items,
            next,
            retained_from: admission.earliest,
        })
    }

    fn encode(&self, cursor: &Cursor) -> Result<String> {
        let body = serde_json::to_vec(cursor)?;
        let tag = hmac::sign(&self.cursor_key, &body);
        Ok(format!(
            "{}.{}",
            hex::encode(body),
            hex::encode(tag.as_ref())
        ))
    }

    fn decode(&self, cursor: &str) -> Result<Cursor> {
        if cursor.len() > MAX_CURSOR {
            return Err(HistoryError::Cursor);
        }
        let (body, tag) = cursor.split_once('.').ok_or(HistoryError::Cursor)?;
        let body = hex::decode(body).map_err(|_| HistoryError::Cursor)?;
        let mut signature = [0; 32];
        hex::decode_to_slice(tag, &mut signature).map_err(|_| HistoryError::Cursor)?;
        hmac::verify(&self.cursor_key, &body, &signature).map_err(|_| HistoryError::Cursor)?;
        let cursor: Cursor = serde_json::from_slice(&body).map_err(|_| HistoryError::Cursor)?;
        if cursor.version != 1 {
            return Err(HistoryError::Cursor);
        }
        Ok(cursor)
    }
}

impl HistoricalReader for HistoryService {
    async fn read(
        &self,
        access: &Access,
        request: ReadRequest,
        cursor: Option<&str>,
    ) -> Result<Page> {
        let result = bounded(self.read_page(access, request, cursor)).await;
        if result.is_ok() {
            &self.pages
        } else {
            &self.errors
        }
        .fetch_add(1, Ordering::Relaxed);
        result
    }
}

async fn bounded<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(DEADLINE, work)
        .await
        .map_err(|_| HistoryError::Deadline)?
}

async fn query_page(
    db: &mut PgConnection,
    stream: Uuid,
    frontier: i64,
    request: ReadRequest,
    after: Option<Key>,
) -> Result<(Vec<Item>, Option<Key>)> {
    let mut sql = match request.shape {
        Shape::Raw(_) => QueryBuilder::<Postgres>::new(
            "SELECT o.effective,o.submicro,o.identity,o.version,i.body::text,NULL::bigint,NULL::uuid,
                 NULL::timestamptz,NULL::text,NULL::uuid FROM history_slice.observation o
             JOIN history_slice.observation_identity i USING (stream,identity,effective)
             WHERE o.stream="),
        Shape::Latest(_) => QueryBuilder::new(
            "SELECT start_at,NULL::smallint,NULL::jsonb,NULL::smallint,value::text,edition,epoch,
                 NULL::timestamptz,NULL::text,NULL::uuid
             FROM (SELECT DISTINCT ON (start_at) start_at,value,edition,epoch,tombstone FROM history_slice.candle WHERE stream="),
        Shape::Editions(_) => QueryBuilder::new(
            "SELECT start_at,NULL::smallint,NULL::jsonb,NULL::smallint,value::text,edition,epoch,
                 NULL::timestamptz,NULL::text,NULL::uuid FROM history_slice.candle WHERE stream="),
        Shape::Gaps => QueryBuilder::new(
            "SELECT e.from_at,NULL::smallint,NULL::jsonb,NULL::smallint,NULL::text,NULL::bigint,e.id,
                 e.until_at,e.gap_reason,(SELECT r.evidence FROM history_slice.gap_repair r
                    WHERE r.stream=e.stream AND r.gap_epoch=e.id AND r.visible<="),
        Shape::QualityGaps => QueryBuilder::new(
            "SELECT g.from_at,NULL::smallint,NULL::jsonb,NULL::smallint,(r.body->'quality_gap')::text,g.position,g.epoch,
                 NULL::timestamptz,NULL::text,NULL::uuid FROM history_slice.quality_gap g
             JOIN history_slice.receipt r USING (stream,epoch,position) WHERE g.stream="),
    };
    if request.shape == Shape::Gaps {
        sql.push_bind(frontier)
            .push(") FROM history_slice.epoch e WHERE e.stream=");
    }
    sql.push_bind(stream);
    match request.shape {
        Shape::Raw(kind) => {
            sql.push(" AND o.effective >= ")
                .push_bind(request.from)
                .push(" AND o.effective < ")
                .push_bind(request.until)
                .push(" AND o.visible <= ")
                .push_bind(frontier)
                .push(" AND o.kind = ")
                .push_bind(kind.code());
            if let Some(Key::Raw(at, fraction, id)) = after {
                // Give Timescale a scalar time bound it can push into
                // decompression and ordinary chunk scans.
                sql.push(" AND o.effective <= ")
                    .push_bind(at)
                    .push(" AND (o.effective < ")
                    .push_bind(at)
                    .push(" OR (o.effective = ")
                    .push_bind(at)
                    .push(" AND (o.submicro,o.identity) < (")
                    .push_bind(fraction)
                    .push(",")
                    .push_bind(Json(id))
                    .push(")))");
            }
            sql.push(" ORDER BY o.effective DESC,o.submicro DESC,o.identity DESC");
        }
        Shape::Latest(frame) | Shape::Editions(frame) => {
            sql.push(" AND start_at >= ")
                .push_bind(request.from)
                .push(" AND start_at < ")
                .push_bind(request.until)
                .push(" AND visible <= ")
                .push_bind(frontier)
                .push(" AND frame_code = ")
                .push_bind(super::frame_code(frame));
            if request.shape == Shape::Latest(frame) {
                if let Some(Key::Candle(at, _)) = after {
                    sql.push(" AND start_at < ").push_bind(at);
                }
                sql.push(
                    " ORDER BY start_at DESC,edition DESC) latest
                           WHERE NOT tombstone ORDER BY start_at DESC",
                );
            } else {
                if let Some(Key::Candle(at, edition)) = after {
                    sql.push(" AND (start_at,edition) < (")
                        .push_bind(at)
                        .push(",")
                        .push_bind(edition)
                        .push(")");
                }
                sql.push(" ORDER BY start_at DESC,edition DESC");
            }
        }
        Shape::Gaps => {
            sql.push(" AND e.from_at < ")
                .push_bind(request.until)
                .push(" AND e.until_at > ")
                .push_bind(request.from)
                .push(" AND e.visible <= ")
                .push_bind(frontier)
                .push(" AND e.gap_reason IS NOT NULL AND NOT (e.manifest ? 'backfill')");
            if let Some(Key::Gap(at, id)) = after {
                sql.push(" AND (e.from_at,e.id) < (")
                    .push_bind(at)
                    .push(",")
                    .push_bind(id)
                    .push(")");
            }
            sql.push(" ORDER BY e.from_at DESC,e.id DESC");
        }
        Shape::QualityGaps => {
            sql.push(" AND g.from_at < ")
                .push_bind(request.until)
                .push(" AND g.until_at > ")
                .push_bind(request.from)
                .push(" AND g.visible <= ")
                .push_bind(frontier);
            if let Some(Key::QualityGap(at, epoch, position)) = after {
                sql.push(" AND (g.from_at,g.epoch,g.position) < (")
                    .push_bind(at)
                    .push(",")
                    .push_bind(epoch)
                    .push(",")
                    .push_bind(position)
                    .push(")");
            }
            sql.push(" ORDER BY g.from_at DESC,g.epoch DESC,g.position DESC");
        }
    }
    sql.push(" LIMIT ").push_bind(i64::from(request.limit) + 1);
    type Row = (
        DateTime<Utc>,
        Option<i16>,
        Option<Json<ObservationId>>,
        Option<i16>,
        Option<String>,
        Option<i64>,
        Option<Uuid>,
        Option<DateTime<Utc>>,
        Option<String>,
        Option<Uuid>,
    );
    let query = sql.build_query_as::<Row>().persistent(false);
    let mut rows = query.fetch(db);
    let mut items = Vec::with_capacity(usize::from(request.limit));
    let mut bytes = MAX_CURSOR + 256;
    let mut last = None;
    while let Some((at, fraction, id, version, body, edition, epoch, until, reason, repair)) =
        rows.try_next().await?
    {
        // JSONB text includes separators and spaces. The fixed allowance
        // covers the typed response envelope, identifiers and delimiters.
        bytes += body.as_ref().map_or(0, String::len) + 256;
        if bytes > MAX_BYTES || items.len() == usize::from(request.limit) {
            return Ok((items, Some(last.ok_or(HistoryError::Storage)?)));
        }
        let (key, item) = match request.shape {
            Shape::Raw(_) => {
                let id = id.ok_or(HistoryError::Storage)?.0;
                let body = body.ok_or(HistoryError::Storage)?;
                let item = match version {
                    Some(0) => StoredObservation::Trade(serde_json::from_str(&body)?),
                    Some(1) => StoredObservation::Normalized(serde_json::from_str(&body)?),
                    _ => return Err(HistoryError::Storage),
                };
                (
                    Key::Raw(at, fraction.ok_or(HistoryError::Storage)?, id),
                    Item::Raw(item),
                )
            }
            Shape::Latest(_) | Shape::Editions(_) => {
                let edition = edition.ok_or(HistoryError::Storage)?;
                let revision: HistoricalRevision =
                    serde_json::from_str(&body.ok_or(HistoryError::Storage)?)?;
                (
                    Key::Candle(at, edition),
                    Item::Candle(StoredEdition {
                        edition,
                        epoch: epoch.ok_or(HistoryError::Storage)?,
                        revision,
                    }),
                )
            }
            Shape::Gaps => {
                let epoch = epoch.ok_or(HistoryError::Storage)?;
                let reason = serde_json::from_value(serde_json::Value::String(
                    reason.ok_or(HistoryError::Storage)?,
                ))?;
                (
                    Key::Gap(at, epoch),
                    Item::Gap {
                        epoch,
                        from: at,
                        until: until.ok_or(HistoryError::Storage)?,
                        reason,
                        repair,
                    },
                )
            }
            Shape::QualityGaps => {
                let epoch = epoch.ok_or(HistoryError::Storage)?;
                let position = edition.ok_or(HistoryError::Storage)?;
                let gap: Gap = serde_json::from_str(&body.ok_or(HistoryError::Storage)?)?;
                (Key::QualityGap(at, epoch, position), Item::QualityGap(gap))
            }
        };
        items.push(item);
        last = Some(key);
    }
    Ok((items, None))
}
