use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU8, Ordering},
        mpsc::{self, SyncSender},
    },
    thread::{self, JoinHandle},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use super::{Epoch, Frame, GapReason, MAX_BATCH, MAX_EDITIONS};

mod segments;
pub use segments::{DrainOptions, DrainReport, SegmentOptions, Spool, stream_capture};

const MAGIC: &[u8] = b"PARHIST1";
const MAX_RECORD: usize = 16 * 1024;
const TERMINAL_RESERVE: u64 = 256;
const MAX_FILE: u64 = 256 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    epoch: Epoch,
    byte_limit: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record<T> {
    position: i64,
    frame: T,
}

pub struct Journal {
    file: File,
    header: Header,
    data_offset: u64,
    position: i64,
    sealed: bool,
}

impl Journal {
    pub fn create(path: &Path, epoch: Epoch, byte_limit: u64) -> Result<Self> {
        epoch.validate()?;
        ensure!(
            (2048..=MAX_FILE).contains(&byte_limit),
            "invalid spool size"
        );
        let header = Header { epoch, byte_limit };
        let encoded = encode(&header)?;
        ensure!(
            MAGIC.len() as u64 + encoded.len() as u64 + TERMINAL_RESERVE < byte_limit,
            "journal header exceeds capacity"
        );
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        file.try_lock()?;
        file.write_all(MAGIC)?;
        file.write_all(&encoded)?;
        file.sync_all()?;
        let data_offset = file.stream_position()?;
        Ok(Self {
            file,
            header,
            data_offset,
            position: 0,
            sealed: false,
        })
    }

    pub fn open(path: &Path) -> Result<Self> {
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        file.try_lock()?;
        let mut magic = [0; 8];
        file.read_exact(&mut magic)?;
        ensure!(magic == MAGIC, "unrecognized history journal version");
        let header: Header = read(&mut file)?.context("missing journal header")?;
        header.epoch.validate()?;
        ensure!(
            (2048..=MAX_FILE).contains(&header.byte_limit)
                && file.metadata()?.len() <= header.byte_limit,
            "invalid journal extent"
        );
        let data_offset = file.stream_position()?;
        Ok(Self {
            file,
            header,
            data_offset,
            position: 0,
            sealed: false,
        })
    }

    pub fn epoch(&self) -> &Epoch {
        &self.header.epoch
    }

    pub fn rewind(&mut self) -> Result<()> {
        self.file.seek(SeekFrom::Start(self.data_offset))?;
        self.position = 0;
        self.sealed = false;
        Ok(())
    }

    pub fn read_batch(&mut self) -> Result<Vec<(i64, Frame)>> {
        let mut batch = Vec::new();
        while batch.len() < MAX_BATCH {
            let Some((Record { position, frame }, _)) = read_frame(&mut self.file)? else {
                break;
            };
            ensure!(!self.sealed, "history journal contains records after close");
            ensure!(
                position == self.position + 1,
                "noncontiguous journal position"
            );
            frame.validate(&self.header.epoch)?;
            self.position = position;
            self.sealed = frame.close.is_some();
            batch.push((self.position, frame));
        }
        Ok(batch)
    }

    /// Reconcile an unclean producer end after verifying every frame in the bounded file.
    pub fn recover(&mut self) -> Result<()> {
        self.rewind()?;
        while !self.read_batch()?.is_empty() {}
        if !self.sealed {
            self.write_frames(&[Frame::close(Some(GapReason::ProducerStopped))])?;
        } else {
            // A complete surviving frame may have been written before the prior process synced it.
            self.file.sync_all()?;
        }
        self.rewind()
    }

    fn write_frames(&mut self, frames: &[Frame]) -> Result<usize> {
        let mut written = 0;
        let mut bytes = Vec::new();
        let offset = self.file.stream_position()?;
        for frame in frames {
            ensure!(!self.sealed, "history journal already sealed");
            frame.validate(&self.header.epoch)?;
            let encoded = encode(&Record {
                position: self.position + i64::try_from(written)? + 1,
                frame,
            })?;
            let reserve = if frame.close.is_some() {
                0
            } else {
                TERMINAL_RESERVE
            };
            if offset + bytes.len() as u64 + encoded.len() as u64 + reserve > self.header.byte_limit
            {
                ensure!(frame.close.is_none(), "terminal journal space exhausted");
                break;
            }
            bytes.extend_from_slice(&encoded);
            written += 1;
            self.sealed = frame.close.is_some();
        }
        if written > 0 {
            self.file.write_all(&bytes)?;
            self.file.sync_all()?;
            self.position += i64::try_from(written)?;
        }
        Ok(written)
    }
}

fn encode<T: Serialize>(message: &T) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(message)?;
    encode_body(&body)
}

fn encode_body(body: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(body.len() + 36);
    append_encoded(&mut bytes, body)?;
    Ok(bytes)
}

fn append_encoded(bytes: &mut Vec<u8>, body: &[u8]) -> Result<()> {
    ensure!(
        !body.is_empty() && body.len() <= MAX_RECORD,
        "invalid journal frame size"
    );
    bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&Sha256::digest(body));
    bytes.extend_from_slice(body);
    Ok(())
}

fn read<T: DeserializeOwned>(file: &mut impl Read) -> Result<Option<T>> {
    read_verified(file)?
        .map(|body| serde_json::from_slice(&body).map_err(Into::into))
        .transpose()
}

fn read_frame(file: &mut impl Read) -> Result<Option<(Record<Frame>, usize)>> {
    let Some(body) = read_verified(file)? else {
        return Ok(None);
    };
    // The original digest remains authoritative for acknowledgment recovery.
    // The decoded frame projects the current financial fields for new writes.
    if body
        .windows(b"\"interest\":".len())
        .any(|byte| byte == b"\"interest\":")
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct LegacyRecord<'a> {
            position: i64,
            #[serde(borrow)]
            frame: &'a serde_json::value::RawValue,
        }
        let raw: LegacyRecord<'_> = serde_json::from_slice(&body)?;
        let mut frame: Frame = serde_json::from_str(raw.frame.get())?;
        let current = Sha256::digest(serde_json::to_vec(&frame)?).into();
        let original = Sha256::digest(raw.frame.get().as_bytes()).into();
        frame.legacy_receipt = Some(Box::new((current, original)));
        return Ok(Some((
            Record {
                position: raw.position,
                frame,
            },
            body.len(),
        )));
    }
    Ok(Some((serde_json::from_slice(&body)?, body.len())))
}

fn read_verified(file: &mut impl Read) -> Result<Option<Vec<u8>>> {
    let mut size = [0; 4];
    if file.read(&mut size[..1])? == 0 {
        return Ok(None);
    }
    file.read_exact(&mut size[1..])
        .context("torn journal frame length")?;
    let size = u32::from_le_bytes(size) as usize;
    ensure!(
        (1..=MAX_RECORD).contains(&size),
        "invalid journal frame length"
    );
    let mut expected = [0; 32];
    file.read_exact(&mut expected)
        .context("torn journal checksum")?;
    let mut body = vec![0; size];
    file.read_exact(&mut body)
        .context("torn journal frame body")?;
    ensure!(
        Sha256::digest(&body)[..] == expected,
        "journal checksum mismatch"
    );
    Ok(Some(body))
}

pub struct Capture {
    sender: SyncSender<Captured>,
    outcome: Arc<AtomicU8>,
    durable: Arc<AtomicI64>,
    queued: Arc<AtomicI64>,
    queue: Arc<QueueProfile>,
    worker: JoinHandle<Result<i64>>,
}

struct Captured {
    frame: Frame,
    offered: std::time::Instant,
}

struct QueueProfile {
    started: std::time::Instant,
    occupancy: AtomicI64,
    high_water: AtomicI64,
    admitted: AtomicI64,
    first_full_ns: AtomicI64,
    max_wait_ns: AtomicI64,
}

impl QueueProfile {
    fn elapsed_ns(since: std::time::Instant) -> i64 {
        since.elapsed().as_nanos().min(i64::MAX as u128) as i64
    }

    fn dequeue(&self, record: Captured) -> Frame {
        self.occupancy.fetch_sub(1, Ordering::Relaxed);
        self.max_wait_ns
            .fetch_max(Self::elapsed_ns(record.offered), Ordering::Relaxed);
        record.frame
    }
}

impl Capture {
    pub fn queue_metrics(&self) -> serde_json::Value {
        let full = self.queue.first_full_ns.load(Ordering::Relaxed);
        serde_json::json!({
            "admitted_frames":self.queue.admitted.load(Ordering::Relaxed),
            "occupancy":self.queue.occupancy.load(Ordering::Relaxed),
            "high_water_frames":self.queue.high_water.load(Ordering::Relaxed),
            "first_full_since_attach_ns":(full >= 0).then_some(full),
            "max_queue_wait_ns":self.queue.max_wait_ns.load(Ordering::Relaxed)
        })
    }
    pub fn durable_through(&self) -> i64 {
        self.durable.load(Ordering::Acquire)
    }

    /// Number of trade observations admitted to the volatile capture queue.
    pub fn queued_trades(&self) -> i64 {
        self.queued.load(Ordering::Relaxed)
    }

    pub fn discontinuity(&self) {
        let _ = self
            .outcome
            .compare_exchange(0, 2, Ordering::AcqRel, Ordering::Acquire);
    }

    /// Offer a financial frame without waiting for disk, database or channel capacity.
    pub fn offer(&self, frame: Frame) -> bool {
        if self.outcome.load(Ordering::Acquire) != 0 {
            return false;
        }
        if frame.close.is_some()
            || frame.editions.capacity() > MAX_EDITIONS
            || !frame.has_data()
            || frame
                .observation
                .as_ref()
                .is_some_and(|o| !o.payload.bounded())
        {
            self.discontinuity();
            return false;
        }
        let trade = frame.is_trade();
        let offered = std::time::Instant::now();
        let occupancy = self.queue.occupancy.fetch_add(1, Ordering::Relaxed) + 1;
        match self.sender.try_send(Captured { frame, offered }) {
            Ok(()) => {
                self.queue
                    .high_water
                    .fetch_max(occupancy, Ordering::Relaxed);
                self.queue.admitted.fetch_add(1, Ordering::Relaxed);
            }
            Err(error) => {
                self.queue.occupancy.fetch_sub(1, Ordering::Relaxed);
                let status = match error {
                    mpsc::TrySendError::Full(_) => {
                        let _ = self.queue.first_full_ns.compare_exchange(
                            -1,
                            QueueProfile::elapsed_ns(self.queue.started),
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        );
                        1
                    }
                    mpsc::TrySendError::Disconnected(_) => 5,
                };
                let _ =
                    self.outcome
                        .compare_exchange(0, status, Ordering::AcqRel, Ordering::Acquire);
                return false;
            }
        }
        if trade {
            self.queued.fetch_add(1, Ordering::Relaxed);
        }
        true
    }

    pub fn finish(self, covered: bool) -> Result<i64> {
        if covered {
            let _ = self
                .outcome
                .compare_exchange(0, 4, Ordering::AcqRel, Ordering::Acquire);
        } else {
            self.discontinuity();
        }
        drop(self.sender);
        self.worker
            .join()
            .map_err(|_| anyhow::anyhow!("journal worker panicked"))?
    }
}

pub fn capture(path: &Path, epoch: Epoch, queue: usize, byte_limit: u64) -> Result<Capture> {
    let mut journal = Journal::create(path, epoch, byte_limit)?;
    start_capture(queue, move |receiver, monitor, acknowledgement, metrics| {
        let mut batch = Vec::with_capacity(MAX_BATCH);
        let mut full = false;
        while let Ok(frame) = receiver.recv() {
            batch.push(metrics.dequeue(frame));
            batch.extend(
                receiver
                    .try_iter()
                    .take(MAX_BATCH - 1)
                    .map(|f| metrics.dequeue(f)),
            );
            let written = journal.write_frames(&batch)?;
            acknowledgement.store(journal.position, Ordering::Release);
            if written < batch.len() {
                monitor.store(3, Ordering::Release);
                full = true;
                break;
            }
            batch.clear();
        }
        let gap = if full {
            Some(GapReason::SpoolFull)
        } else {
            capture_gap(&monitor)
        };
        journal.write_frames(&[Frame::close(gap)])?;
        acknowledgement.store(journal.position, Ordering::Release);
        Ok(journal.position)
    })
}

fn capture_gap(outcome: &AtomicU8) -> Option<GapReason> {
    match outcome.load(Ordering::Acquire) {
        4 => None,
        0 | 5 => Some(GapReason::ProducerStopped),
        1 => Some(GapReason::QueueOverflow),
        _ => Some(GapReason::SourceDiscontinuity),
    }
}

fn start_capture(
    queue: usize,
    run: impl FnOnce(
        mpsc::Receiver<Captured>,
        Arc<AtomicU8>,
        Arc<AtomicI64>,
        Arc<QueueProfile>,
    ) -> Result<i64>
    + Send
    + 'static,
) -> Result<Capture> {
    ensure!(
        (1..=8192).contains(&queue),
        "invalid history queue capacity"
    );
    let (sender, receiver) = mpsc::sync_channel(queue);
    let outcome = Arc::new(AtomicU8::new(0));
    let monitor = Arc::clone(&outcome);
    let durable = Arc::new(AtomicI64::new(0));
    let acknowledgement = Arc::clone(&durable);
    let metrics = Arc::new(QueueProfile {
        started: std::time::Instant::now(),
        occupancy: AtomicI64::new(0),
        high_water: AtomicI64::new(0),
        admitted: AtomicI64::new(0),
        max_wait_ns: AtomicI64::new(0),
        first_full_ns: AtomicI64::new(-1),
    });
    let worker_metrics = Arc::clone(&metrics);
    let worker = thread::Builder::new()
        .name("history-journal".into())
        .spawn(move || run(receiver, monitor, acknowledgement, worker_metrics))?;
    Ok(Capture {
        sender,
        outcome,
        durable,
        queued: Arc::new(AtomicI64::new(0)),
        queue: metrics,
        worker,
    })
}
