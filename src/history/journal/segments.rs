use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgConnectOptions;
use uuid::Uuid;

use super::{Capture, MAX_FILE, Record, capture_gap, encode, read, read_frame, start_capture};
use crate::history::{Epoch, Frame, GapReason, History, MAX_CONTINUOUS_BATCH, Progress};

const MANIFEST: &str = "manifest";
const COMMITTED: &str = "committed";
const OPEN: &str = "producer.pending";
const TERMINAL: &str = "terminal.pending";
const MAGIC: &[u8; 8] = b"PARHSEG1";
const METADATA_BYTES: u64 = 32 * 1024;
const MIN_SEGMENT: usize = 32 * 1024;
const MAX_SEGMENT: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct SegmentOptions {
    pub segment_bytes: usize,
    pub max_segments: usize,
    pub group_frames: usize,
    pub age_ms: u64,
}

impl Default for SegmentOptions {
    fn default() -> Self {
        Self {
            segment_bytes: 256 * 1024,
            max_segments: 32,
            group_frames: 512,
            age_ms: 125,
        }
    }
}

impl SegmentOptions {
    fn validate(self) -> Result<()> {
        ensure!(
            (MIN_SEGMENT..=MAX_SEGMENT).contains(&self.segment_bytes)
                && (1..=128).contains(&self.max_segments)
                && (1..=2048).contains(&self.group_frames)
                && (1..=1000).contains(&self.age_ms)
                && self.budget_bytes() <= MAX_FILE,
            "invalid segmented journal bounds"
        );
        Ok(())
    }

    pub fn budget_bytes(self) -> u64 {
        self.segment_bytes
            .saturating_mul(self.max_segments.saturating_add(2)) as u64
            + METADATA_BYTES
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    epoch: Epoch,
    options: SegmentOptions,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Group {
    epoch: Uuid,
    first: i64,
    through: i64,
    opened: DateTime<Utc>,
    sealed: bool,
}

#[derive(Default, Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Watermark {
    through: i64,
    trades: u64,
    editions: u64,
    sealed: bool,
    gap: Option<GapReason>,
}

#[derive(Clone, Copy)]
pub struct DrainOptions {
    pub retry_ms: u64,
    pub batch_frames: usize,
    pub batch_bytes: usize,
    pub reuse_stage: bool,
}

impl Default for DrainOptions {
    fn default() -> Self {
        Self {
            retry_ms: 15_000,
            batch_frames: MAX_CONTINUOUS_BATCH,
            batch_bytes: 192 * 1024,
            reuse_stage: true,
        }
    }
}

#[derive(Debug, Default, Serialize)]
pub struct DrainReport {
    pub through: i64,
    pub database_acknowledged_frames: i64,
    pub verified_trade_frames: u64,
    pub verified_editions: u64,
    pub sealed: bool,
    pub gap: Option<GapReason>,
    pub retries: u64,
    pub reclaimed_segments: u64,
    pub bytes_read: u64,
    pub bytes_reclaimed: u64,
    pub backlog_peak_bytes: u64,
    pub backlog_peak_segments: usize,
    pub oldest_uncommitted_ms: i64,
    pub elapsed_seconds: f64,
}

#[derive(Clone)]
pub struct Spool {
    path: PathBuf,
    manifest: Manifest,
}

struct Part {
    first: i64,
    last: i64,
    bytes: u64,
    path: PathBuf,
}

struct Loaded {
    header: Group,
    frames: Vec<(i64, Frame)>,
    sizes: Vec<usize>,
}

fn lock(path: &Path) -> Result<Option<File>> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(error) => Err(std::io::Error::from(error).into()),
    }
}

fn sync_directory(_path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(_path)?.sync_all()?;
    // Windows local process-restart scope uses same-directory replacement after file sync.
    Ok(())
}

fn load<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    let mut file = File::open(path)?;
    let mut magic = [0; 8];
    file.read_exact(&mut magic)?;
    ensure!(&magic == MAGIC, "unrecognized segmented journal format");
    let value = read(&mut file)?.context("missing journal metadata")?;
    let mut extra = [0; 1];
    ensure!(
        file.read(&mut extra)? == 0,
        "unexpected journal metadata tail"
    );
    Ok(value)
}

fn replace<T: Serialize>(root: &Path, name: &str, value: &T) -> Result<()> {
    let path = root.join(format!("{name}.tmp"));
    let mut file = File::create(&path)?;
    file.write_all(MAGIC)?;
    file.write_all(&encode(value)?)?;
    file.sync_all()?;
    drop(file);
    fs::rename(path, root.join(name))?;
    sync_directory(root)
}

impl Spool {
    pub fn spawn_drain(
        self,
        connection: PgConnectOptions,
        options: DrainOptions,
        emit: impl FnMut(serde_json::Value) + Send + 'static,
    ) -> Result<std::thread::JoinHandle<Result<DrainReport>>> {
        Ok(std::thread::Builder::new()
            .name("history-drain".into())
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(self.drain(connection, options, emit))
            })?)
    }

    fn create(path: &Path, epoch: Epoch, options: SegmentOptions) -> Result<(Self, File)> {
        epoch.validate()?;
        options.validate()?;
        fs::create_dir(path)?;
        let guard = lock(&path.join("producer.lock"))?.context("producer already attached")?;
        let manifest = Manifest { epoch, options };
        replace(path, MANIFEST, &manifest)?;
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            sync_directory(parent)?;
        }
        Ok((
            Self {
                path: path.into(),
                manifest,
            },
            guard,
        ))
    }

    pub fn open(path: &Path) -> Result<Self> {
        let manifest: Manifest = load(&path.join(MANIFEST))?;
        manifest.epoch.validate()?;
        manifest.options.validate()?;
        Ok(Self {
            path: path.into(),
            manifest,
        })
    }

    pub fn epoch(&self) -> &Epoch {
        &self.manifest.epoch
    }

    fn watermark(&self) -> Result<Watermark> {
        match load(&self.path.join(COMMITTED)) {
            Ok(mark) => Ok(mark),
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
            {
                Ok(Watermark::default())
            }
            Err(error) => Err(error),
        }
    }

    fn parts(&self) -> Result<Vec<Part>> {
        let mut parts = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_str().context("invalid spool file name")?;
            let Some(range) = name.strip_suffix(".ready") else {
                continue;
            };
            let (first, last) = range.split_once('-').context("invalid segment range")?;
            let (first, last) = (first.parse::<i64>()?, last.parse::<i64>()?);
            ensure!(first > 0 && last >= first, "invalid segment position");
            let bytes = match entry.metadata() {
                Ok(metadata) => metadata.len(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            parts.push(Part {
                first,
                last,
                bytes,
                path: entry.path(),
            });
            ensure!(
                parts.len() <= self.manifest.options.max_segments + 1,
                "spool extent exceeds segment bound"
            );
        }
        parts.sort_unstable_by_key(|part| part.first);
        Ok(parts)
    }

    fn publish(
        &self,
        group: &Group,
        data: &[u8],
        emit: &mut impl FnMut(serde_json::Value),
    ) -> Result<()> {
        let header = encode(group)?;
        ensure!(
            data.len() + header.len() + MAGIC.len() <= self.manifest.options.segment_bytes,
            "encoded journal group exceeds configured segment size"
        );
        let pending = self.path.join(if group.sealed { TERMINAL } else { OPEN });
        let append = Instant::now();
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&pending)?;
        let open_ns = append.elapsed().as_nanos();
        let write = Instant::now();
        file.write_all(MAGIC)?;
        file.write_all(&header)?;
        file.write_all(data)?;
        let append_ns = append.elapsed().as_nanos();
        let write_ns = write.elapsed().as_nanos();
        emit(
            serde_json::json!({"journal_phase":"before_sync","through":group.through,"terminal":group.sealed}),
        );
        let sync = Instant::now();
        file.sync_all()?;
        let sync_ns = sync.elapsed().as_nanos();
        drop(file);
        emit(
            serde_json::json!({"journal_phase":"synced_unpublished","through":group.through,"terminal":group.sealed}),
        );
        let publishing = Instant::now();
        let destination = self
            .path
            .join(format!("{:019}-{:019}.ready", group.first, group.through));
        ensure!(!destination.exists(), "segment already exists");
        fs::rename(pending, destination)?;
        sync_directory(&self.path)?;
        emit(serde_json::json!({"journal_publish": {
            "first": group.first, "through": group.through, "bytes": MAGIC.len()+header.len()+data.len(),
            "append_ns": append_ns, "open_ns":open_ns,"write_ns":write_ns,
            "sync_ns": sync_ns, "publish_ns": publishing.elapsed().as_nanos()
        }}));
        Ok(())
    }

    fn seal(
        &self,
        through: i64,
        gap: Option<GapReason>,
        emit: &mut impl FnMut(serde_json::Value),
    ) -> Result<i64> {
        let next = through
            .checked_add(1)
            .context("journal position exhausted")?;
        self.publish(
            &Group {
                epoch: self.epoch().epoch,
                first: next,
                through: next,
                opened: Utc::now(),
                sealed: true,
            },
            &encode(&Record {
                position: next,
                frame: Frame::close(gap),
            })?,
            emit,
        )?;
        Ok(next)
    }

    fn load_part(&self, part: &Part) -> Result<Loaded> {
        ensure!(
            part.bytes <= self.manifest.options.segment_bytes as u64,
            "oversized journal segment"
        );
        let mut file = std::io::BufReader::new(File::open(&part.path)?);
        let mut magic = [0; 8];
        file.read_exact(&mut magic)?;
        ensure!(&magic == MAGIC, "unrecognized journal segment");
        let group: Group = read(&mut file)?.context("missing journal segment header")?;
        ensure!(
            group.epoch == self.epoch().epoch
                && group.first == part.first
                && group.through == part.last,
            "journal segment header does not match its declared identity"
        );
        let count = usize::try_from(group.through - group.first + 1)?;
        ensure!(
            count <= self.manifest.options.group_frames,
            "too many frames in segment"
        );
        let mut frames = Vec::with_capacity(count);
        let mut sizes = Vec::with_capacity(count);
        for expected in group.first..=group.through {
            let (record, size): (Record<Frame>, usize) =
                read_frame(&mut file)?.context("truncated published journal segment")?;
            ensure!(
                record.position == expected
                    && record.frame.close.is_some() == (group.sealed && expected == group.through),
                "noncontiguous segment or invalid terminal control"
            );
            record.frame.validate(self.epoch())?;
            frames.push((record.position, record.frame));
            // The numbered record wraps the same canonical body. Allow the COPY timestamp,
            // digest, separators and text escaping in addition to its encoded length.
            sizes.push(size + 160);
        }
        let mut extra = [0; 1];
        ensure!(
            file.read(&mut extra)? == 0,
            "unverified journal data after declared segment"
        );
        Ok(Loaded {
            header: group,
            frames,
            sizes,
        })
    }

    /// A single drainer owns reconciliation and reclamation for this directory.
    /// A stopped producer is sealed only when its exclusive lock can be acquired.
    pub async fn drain(
        &self,
        connection: PgConnectOptions,
        options: DrainOptions,
        emit: impl FnMut(serde_json::Value),
    ) -> Result<DrainReport> {
        self.drain_inner(connection, options, None, emit).await
    }

    pub async fn drain_authorized(
        &self,
        connection: PgConnectOptions,
        options: DrainOptions,
        service: &crate::history::HistoryService,
        access: &crate::history::Access,
        emit: impl FnMut(serde_json::Value),
    ) -> Result<DrainReport> {
        self.drain_inner(connection, options, Some((service, access)), emit)
            .await
    }

    async fn drain_inner(
        &self,
        connection: PgConnectOptions,
        options: DrainOptions,
        authorization: Option<(&crate::history::HistoryService, &crate::history::Access)>,
        mut emit: impl FnMut(serde_json::Value),
    ) -> Result<DrainReport> {
        ensure!(
            (1..=60_000).contains(&options.retry_ms)
                && (1..=MAX_CONTINUOUS_BATCH).contains(&options.batch_frames)
                && (17 * 1024..=1024 * 1024).contains(&options.batch_bytes),
            "invalid history drain limits"
        );
        let _guard =
            lock(&self.path.join("drain.lock"))?.context("history drainer already attached")?;
        let started = Instant::now();
        let mut mark = self.watermark()?;
        let mut report = DrainReport::default();
        let mut db = Drainer::new(connection, options, authorization);
        if mark.through > 0 {
            let confirmed = db
                .confirm(self.epoch(), &mut report, &mut emit)
                .await?
                .context("journal watermark has no matching database epoch")?;
            ensure!(
                confirmed.through >= mark.through
                    && (!mark.sealed || (confirmed.sealed && confirmed.gap == mark.gap)),
                "journal watermark is ahead of the verified database; restore the original history before reclamation"
            );
        }
        loop {
            let parts = self.parts()?;
            report.backlog_peak_segments = report.backlog_peak_segments.max(parts.len());
            report.backlog_peak_bytes = report
                .backlog_peak_bytes
                .max(parts.iter().map(|p| p.bytes).sum());
            if let Some(part) = parts.first() {
                let started_read = Instant::now();
                let Loaded {
                    header,
                    frames,
                    sizes,
                } = self.load_part(part)?;
                report.bytes_read += part.bytes;
                let age = (Utc::now() - header.opened).num_milliseconds().max(0);
                report.oldest_uncommitted_ms = report.oldest_uncommitted_ms.max(age);
                emit(serde_json::json!({"journal_read": {
                    "first": part.first, "through": part.last, "decode_checksum_ns": started_read.elapsed().as_nanos(),
                    "age_ms": age, "pending_segments": parts.len(),
                    "pending_bytes": parts.iter().map(|p| p.bytes).sum::<u64>()
                }}));
                ensure!(
                    part.first <= mark.through + 1,
                    "missing published segment before requested position"
                );
                ensure!(
                    !mark.sealed || part.last <= mark.through,
                    "journal data follows a terminal watermark"
                );
                let mut offset = 0;
                while offset < frames.len() {
                    let mut charged = 0;
                    let mut len = 0;
                    let sizing = Instant::now();
                    for &size in sizes.iter().skip(offset).take(options.batch_frames) {
                        if charged + size > options.batch_bytes && len != 0 {
                            break;
                        }
                        charged += size;
                        len += 1;
                    }
                    let batch = &frames[offset..offset + len];
                    offset += len;
                    let sizing_ns = sizing.elapsed().as_nanos();
                    db.persist(self.epoch(), batch, sizing_ns, &mut report, &mut emit)
                        .await?;
                }
                let checked = Instant::now();
                let confirmed = db
                    .confirm(self.epoch(), &mut report, &mut emit)
                    .await?
                    .context("committed history epoch missing")?;
                ensure!(
                    confirmed.through >= part.last,
                    "database did not confirm the segment end"
                );
                if header.sealed {
                    let terminal = frames
                        .last()
                        .and_then(|(_, f)| f.close)
                        .context("missing terminal frame")?;
                    ensure!(
                        confirmed.sealed
                            && confirmed.through == part.last
                            && confirmed.gap == terminal.gap,
                        "database terminal disposition conflicts with journal"
                    );
                }
                let reconciliation_ns = checked.elapsed().as_nanos();
                let reclaim = Instant::now();
                if part.last > mark.through {
                    for (_, frame) in frames
                        .iter()
                        .filter(|(position, _)| *position > mark.through)
                    {
                        mark.trades += u64::from(frame.is_trade());
                        mark.editions += frame.editions.len() as u64;
                    }
                    mark.through = part.last;
                    mark.sealed = header.sealed;
                    mark.gap = if header.sealed { confirmed.gap } else { None };
                    replace(&self.path, COMMITTED, &mark)?;
                    emit(serde_json::json!({"reclaim_marked":mark.through}));
                }
                fs::remove_file(&part.path)?;
                sync_directory(&self.path)?;
                report.reclaimed_segments += 1;
                report.bytes_reclaimed += part.bytes;
                emit(serde_json::json!({"journal_reclaim": {
                    "through": mark.through, "bytes": part.bytes, "verified_trades": mark.trades,
                    "reconcile_ns": reconciliation_ns, "checkpoint_and_remove_ns": reclaim.elapsed().as_nanos()
                }}));
                continue;
            }
            if mark.sealed {
                report.through = mark.through;
                report.database_acknowledged_frames = mark.through;
                report.verified_trade_frames = mark.trades;
                report.verified_editions = mark.editions;
                report.sealed = true;
                report.gap = mark.gap;
                report.elapsed_seconds = started.elapsed().as_secs_f64();
                return Ok(report);
            }
            if let Some(_producer) = lock(&self.path.join("producer.lock"))? {
                // Inspect again after acquiring the producer lock. A final segment may have just published.
                if self.parts()?.is_empty() {
                    let pending = self.path.join(OPEN);
                    if pending.exists() {
                        let abandoned = self.path.join("producer.abandoned");
                        ensure!(
                            !abandoned.exists(),
                            "multiple abandoned journal segments need reconciliation"
                        );
                        fs::rename(pending, abandoned)?;
                    }
                    // This path contains only an unpublished terminal control. It has no
                    // accepted market data or acknowledged position and is safe to rebuild.
                    let terminal = self.path.join(TERMINAL);
                    if terminal.exists() {
                        fs::remove_file(terminal)?;
                    }
                    self.seal(mark.through, Some(GapReason::ProducerStopped), &mut emit)?;
                }
                continue;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

struct Drainer<'a> {
    connection: PgConnectOptions,
    history: Option<History>,
    retry: Duration,
    reuse_stage: bool,
    authorization: Option<(
        &'a crate::history::HistoryService,
        &'a crate::history::Access,
    )>,
}

impl<'a> Drainer<'a> {
    fn new(
        connection: PgConnectOptions,
        options: DrainOptions,
        authorization: Option<(
            &'a crate::history::HistoryService,
            &'a crate::history::Access,
        )>,
    ) -> Self {
        Self {
            connection,
            history: None,
            retry: Duration::from_millis(options.retry_ms),
            reuse_stage: options.reuse_stage,
            authorization,
        }
    }

    async fn confirm(
        &mut self,
        epoch: &Epoch,
        report: &mut DrainReport,
        emit: &mut impl FnMut(serde_json::Value),
    ) -> Result<Option<Progress>> {
        let deadline = Instant::now() + self.retry;
        let mut pause = Duration::from_millis(25);
        let retries_before = report.retries;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let work = async { self.session().await?.confirmed(epoch).await };
            match tokio::time::timeout(left.min(Duration::from_secs(10)), work).await {
                Ok(Ok(progress)) => {
                    if report.retries > retries_before {
                        emit(serde_json::json!({"state":"ready"}));
                    }
                    return Ok(progress);
                }
                result => {
                    self.history = None;
                    let error = result
                        .map_err(anyhow::Error::from)
                        .and_then(|value| value)
                        .unwrap_err();
                    retry(error, deadline, &mut pause, report, emit).await?;
                }
            }
        }
    }

    async fn session(&mut self) -> Result<&mut History> {
        if self.history.is_none() {
            let mut history = History::connect(self.connection.clone()).await?;
            if self.reuse_stage {
                history.reuse_staging().await?;
            }
            self.history = Some(history);
        }
        Ok(self.history.as_mut().expect("connected"))
    }

    async fn persist(
        &mut self,
        epoch: &Epoch,
        batch: &[(i64, Frame)],
        sizing_ns: u128,
        report: &mut DrainReport,
        emit: &mut impl FnMut(serde_json::Value),
    ) -> Result<()> {
        let deadline = Instant::now() + self.retry;
        let mut pause = Duration::from_millis(25);
        let retries_before = report.retries;
        loop {
            let result = self.persist_once(epoch, batch, deadline).await;
            match result {
                Ok((progress, profile)) => {
                    if report.retries > retries_before {
                        emit(serde_json::json!({"state":"ready"}));
                    }
                    ensure!(
                        progress.through >= batch.last().expect("nonempty batch").0,
                        "database acknowledgement did not cover the batch"
                    );
                    emit(
                        serde_json::json!({"persist": profile, "batch_sizing_ns": sizing_ns,
                        "database_acknowledged_through": progress.through }),
                    );
                    return Ok(());
                }
                Err(error) => {
                    self.history = None;
                    retry(error, deadline, &mut pause, report, emit).await?;
                }
            }
        }
    }

    async fn persist_once(
        &mut self,
        epoch: &Epoch,
        batch: &[(i64, Frame)],
        deadline: Instant,
    ) -> Result<(crate::history::Progress, crate::history::BatchProfile)> {
        let work = async {
            let mut entitlement_ns = 0;
            if let Some((service, access)) = self.authorization {
                let started = Instant::now();
                service.admit_batch(access, epoch, batch).await?;
                entitlement_ns = started.elapsed().as_nanos();
            }
            let (progress, mut profile) =
                self.session().await?.persist_profiled(epoch, batch).await?;
            profile.entitlement_ns = entitlement_ns;
            Ok((progress, profile))
        };
        let left = deadline.saturating_duration_since(Instant::now());
        tokio::time::timeout(left.min(Duration::from_secs(10)), work).await?
    }
}

async fn retry(
    error: anyhow::Error,
    deadline: Instant,
    pause: &mut Duration,
    report: &mut DrainReport,
    emit: &mut impl FnMut(serde_json::Value),
) -> Result<()> {
    let transient = error
        .downcast_ref::<tokio::time::error::Elapsed>()
        .is_some()
        || error
            .downcast_ref::<crate::history::HistoryError>()
            .is_some_and(|e| {
                matches!(
                    e,
                    crate::history::HistoryError::Busy
                        | crate::history::HistoryError::Deadline
                        | crate::history::HistoryError::Storage
                )
            })
        || error
            .downcast_ref::<sqlx::Error>()
            .is_some_and(|err| match err {
                sqlx::Error::Io(_) | sqlx::Error::Protocol(_) => true,
                sqlx::Error::Database(err) => err.code().is_some_and(|code| {
                    code.starts_with("08")
                        || code.starts_with("57P")
                        || matches!(code.as_ref(), "40001" | "40P01" | "55P03" | "57014")
                }),
                _ => false,
            });
    if !transient {
        return Err(error);
    }
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        emit(serde_json::json!({"state":"unavailable", "pending_journal":"retained"}));
        bail!("historical database retry budget expired: {error}");
    }
    report.retries += 1;
    emit(serde_json::json!({"state":"degraded", "retry":report.retries}));
    tokio::time::sleep((*pause).min(left)).await;
    *pause = (*pause * 2).min(Duration::from_millis(500));
    Ok(())
}

pub fn stream_capture(
    path: &Path,
    epoch: Epoch,
    queue: usize,
    options: SegmentOptions,
    mut emit: impl FnMut(serde_json::Value) + Send + 'static,
) -> Result<(Spool, Capture)> {
    let (spool, guard) = Spool::create(path, epoch, options)?;
    let publisher = spool.clone();
    let capture = start_capture(queue, move |receiver, monitor, durable, metrics| {
        let _guard = guard;
        let mut through = 0_i64;
        let mut pending = None;
        let mut full = false;
        let mut data = Vec::with_capacity(options.segment_bytes.min(128 * 1024));
        let mut json = Vec::with_capacity(1024);
        while let Some(first) = pending
            .take()
            .or_else(|| receiver.recv().ok().map(|f| metrics.dequeue(f)))
        {
            let scan = Instant::now();
            if publisher.parts()?.len() >= options.max_segments {
                monitor.store(3, Ordering::Release);
                full = true;
                break;
            }
            let quota_scan_ns = scan.elapsed().as_nanos();
            let age_started = Instant::now();
            let opened = Utc::now();
            let start = through + 1;
            data.clear();
            let mut n = 0;
            let mut trades = 0;
            let mut encoding_ns = 0;
            let mut checksum_ns = 0;
            let mut candidate = first;
            loop {
                candidate.validate(publisher.epoch())?;
                let clock = Instant::now();
                json.clear();
                serde_json::to_writer(
                    &mut json,
                    &Record {
                        position: through + 1,
                        frame: &candidate,
                    },
                )?;
                encoding_ns += clock.elapsed().as_nanos();
                if data.len() + 36 + json.len() + 1024 > options.segment_bytes {
                    ensure!(n > 0, "single record exceeds configured segment");
                    pending = Some(candidate);
                    break;
                }
                let clock = Instant::now();
                super::append_encoded(&mut data, &json)?;
                checksum_ns += clock.elapsed().as_nanos();
                n += 1;
                through += 1;
                trades += u64::from(candidate.is_trade());
                let left =
                    Duration::from_millis(options.age_ms).saturating_sub(age_started.elapsed());
                if n >= options.group_frames || left.is_zero() {
                    break;
                }
                match receiver.recv_timeout(left) {
                    Ok(frame) => candidate = metrics.dequeue(frame),
                    Err(_) => break,
                }
            }
            publisher.publish(
                &Group {
                    epoch: publisher.epoch().epoch,
                    first: start,
                    through,
                    opened,
                    sealed: false,
                },
                &data,
                &mut emit,
            )?;
            durable.store(through, Ordering::Release);
            emit(serde_json::json!({"journal_group": {
                "frames": n, "trades": trades, "encoding_ns": encoding_ns, "checksum_ns": checksum_ns,
                "quota_scan_ns":quota_scan_ns,"queue_depth":metrics.occupancy.load(Ordering::Relaxed),
                "construction_wall_ns": age_started.elapsed().as_nanos()
            }}));
        }
        let gap = if full {
            Some(GapReason::SpoolFull)
        } else {
            capture_gap(&monitor)
        };
        let last = publisher.seal(through, gap, &mut emit)?;
        durable.store(last, Ordering::Release);
        Ok(last)
    })?;
    Ok((spool, capture))
}
