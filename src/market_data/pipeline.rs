use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc::{self, RecvTimeoutError, TrySendError},
    },
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use serde::Serialize;

use super::{engine::OverloadFlag, *};

const MAX_QUEUE: usize = 65_536;

pub struct Frame<const N: usize> {
    bytes: [u8; N],
    len: usize,
    pub received_utc: DateTime<Utc>,
    pub received: Instant,
}

impl<const N: usize> Frame<N> {
    pub fn new(bytes: &[u8], received_utc: DateTime<Utc>, received: Instant) -> Result<Self> {
        if N > MAX_FRAME || bytes.is_empty() || bytes.len() > N {
            return Err(Fault::Limit);
        }
        let mut frame = Self {
            bytes: [0; N],
            len: bytes.len(),
            received_utc,
            received,
        };
        frame.bytes[..bytes.len()].copy_from_slice(bytes);
        Ok(frame)
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

#[derive(Default)]
struct QueueMetrics {
    queued: AtomicUsize,
    high_water: AtomicUsize,
    rejected: AtomicU64,
    discarded: AtomicU64,
    stopped: AtomicBool,
    failed: AtomicBool,
}

#[derive(Debug, Serialize)]
pub struct QueueReport {
    pub queued: usize,
    pub high_water: usize,
    pub rejected: u64,
    pub discarded: u64,
    pub coalesced: u64,
    pub failed: bool,
}

pub struct Ingress<T> {
    sender: mpsc::SyncSender<T>,
    metrics: Arc<QueueMetrics>,
    overload: OverloadFlag,
    capacity: usize,
}

pub struct Drain<T> {
    receiver: mpsc::Receiver<T>,
    metrics: Arc<QueueMetrics>,
}

pub fn bounded_ingress<T>(engine: &Engine, capacity: usize) -> Result<(Ingress<T>, Drain<T>)> {
    if capacity == 0 || capacity > MAX_QUEUE {
        return Err(Fault::Limit);
    }
    let (sender, receiver) = mpsc::sync_channel(capacity);
    let metrics = Arc::new(QueueMetrics::default());
    Ok((
        Ingress {
            sender,
            metrics: Arc::clone(&metrics),
            overload: engine.overload_flag(),
            capacity,
        },
        Drain { receiver, metrics },
    ))
}

impl<T> Ingress<T> {
    /// A full queue is a discontinuity. The producer must terminate its
    /// connection and restore subscriptions before starting a fresh lane.
    pub fn try_push(&self, event: T) -> Result<()> {
        if self.metrics.stopped.load(Ordering::Acquire) {
            return Err(Fault::Closed);
        }
        if self.metrics.failed.load(Ordering::Acquire) {
            self.metrics.rejected.fetch_add(1, Ordering::Relaxed);
            return Err(Fault::Overload);
        }
        let count = self.metrics.queued.fetch_add(1, Ordering::Relaxed) + 1;
        match self.sender.try_send(event) {
            Ok(()) => {
                self.metrics
                    .high_water
                    .fetch_max(count.min(self.capacity), Ordering::Relaxed);
                Ok(())
            }
            Err(error) => {
                self.metrics.queued.fetch_sub(1, Ordering::Relaxed);
                self.metrics.rejected.fetch_add(1, Ordering::Relaxed);
                self.metrics.failed.store(true, Ordering::Release);
                self.overload.set();
                Err(match error {
                    TrySendError::Full(_) => Fault::Overload,
                    TrySendError::Disconnected(_) => Fault::Closed,
                })
            }
        }
    }
    /// Close producer admission. The consumer may drain accepted frames.
    pub fn close(self) {
        self.metrics.stopped.store(true, Ordering::Release);
    }
}

impl<T> Drain<T> {
    pub fn receive(&self, timeout: Duration) -> Result<Option<T>> {
        loop {
            match self.receiver.recv_timeout(timeout) {
                Ok(event) => {
                    self.metrics.queued.fetch_sub(1, Ordering::Relaxed);
                    if self.metrics.failed.load(Ordering::Acquire) {
                        self.metrics.discarded.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    return Ok(Some(event));
                }
                Err(RecvTimeoutError::Timeout) => return Ok(None),
                Err(RecvTimeoutError::Disconnected) => return Err(Fault::Closed),
            }
        }
    }
    pub fn report(&self) -> QueueReport {
        QueueReport {
            queued: self.metrics.queued.load(Ordering::Relaxed),
            high_water: self.metrics.high_water.load(Ordering::Relaxed),
            rejected: self.metrics.rejected.load(Ordering::Relaxed),
            discarded: self.metrics.discarded.load(Ordering::Relaxed),
            coalesced: 0,
            failed: self.metrics.failed.load(Ordering::Acquire),
        }
    }
}

/// Downstream consumers receive immutable event data only if their own queue
/// keeps up. Loss is terminal for that sink and its counter is observable.
pub struct BoundedSink<T, F> {
    tx: mpsc::SyncSender<T>,
    encode: F,
    failed: Arc<AtomicBool>,
}

#[derive(Clone)]
pub struct SinkHealth(Arc<AtomicBool>);
impl SinkHealth {
    pub fn continuity_lost(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

pub type SinkParts<T, F> = (BoundedSink<T, F>, mpsc::Receiver<T>, SinkHealth);

pub fn bounded_sink<T, F>(capacity: usize, encode: F) -> Result<SinkParts<T, F>> {
    if capacity == 0 || capacity > MAX_QUEUE {
        return Err(Fault::Limit);
    }
    let (tx, rx) = mpsc::sync_channel(capacity);
    let failed = Arc::new(AtomicBool::new(false));
    Ok((
        BoundedSink {
            tx,
            encode,
            failed: Arc::clone(&failed),
        },
        rx,
        SinkHealth(failed),
    ))
}

impl<T, F: FnMut(Binding, &Event<'_>, Instant) -> T> Consumer for BoundedSink<T, F> {
    fn consume(&mut self, binding: Binding, event: &Event<'_>, applied: Instant) -> bool {
        if self.failed.load(Ordering::Acquire) {
            return false;
        }
        if self
            .tx
            .try_send((self.encode)(binding, event, applied))
            .is_err()
        {
            self.failed.store(true, Ordering::Release);
            return false;
        }
        true
    }
}
