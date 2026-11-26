use super::{Field, Hub, StatusCode, Update, model::trade};
use crate::market_data::{Binding, Consumer, Event, Observation, Reader};
use anyhow::{Result, ensure};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::{Notify, mpsc};

struct Loss {
    lost: AtomicBool,
    signal: Notify,
}

#[derive(Clone)]
pub struct FeedSender {
    tx: mpsc::Sender<(Update, Option<Instant>)>,
    loss: Arc<Loss>,
}

pub struct FeedReceiver {
    rx: mpsc::Receiver<(Update, Option<Instant>)>,
    loss: Arc<Loss>,
    scope: (uuid::Uuid, i64),
}

pub fn feed(hub: &Hub, capacity: usize) -> Result<(FeedSender, FeedReceiver)> {
    ensure!((1..=65_536).contains(&capacity), "gateway ingest capacity");
    let (tx, rx) = mpsc::channel(capacity);
    let loss = Arc::new(Loss {
        lost: AtomicBool::new(false),
        signal: Notify::new(),
    });
    Ok((
        FeedSender {
            tx,
            loss: loss.clone(),
        },
        FeedReceiver {
            rx,
            loss,
            scope: hub.scope(),
        },
    ))
}

impl FeedSender {
    /// An authoritative writer never waits for the gateway. Any lost gateway
    /// input ends this feed epoch. Start a new one from checked snapshots.
    pub fn submit(&self, update: Update, received: Option<Instant>) -> bool {
        if self.loss.lost.load(Ordering::Acquire) {
            return false;
        }
        if self.tx.try_send((update, received)).is_ok() {
            return true;
        }
        self.invalidate();
        false
    }

    pub fn invalidate(&self) {
        self.loss.lost.store(true, Ordering::Release);
        self.loss.signal.notify_one();
    }
}

impl FeedReceiver {
    pub async fn run(mut self, hub: Arc<Hub>) -> Result<()> {
        let scope = self.scope;
        loop {
            if self.loss.lost.load(Ordering::Acquire) {
                hub.ingress_gap_at(scope);
                anyhow::bail!("gateway input discontinuity");
            }
            let next = tokio::select! {
                biased;
                _=self.loss.signal.notified()=>continue,
                next=self.rx.recv()=>next,
            };
            let Some((update, time)) = next else {
                break;
            };
            if let Err(error) = hub.publish_at(scope, update, time) {
                hub.ingress_gap_at(scope);
                return Err(error);
            }
        }
        hub.ingress_gap_at(scope);
        Ok(())
    }
}

/// Post-commit hook for the existing market-data writer. Use a separate
/// authoritative analytics bridge before constructing this output.
pub struct MarketConsumer {
    pub reader: Reader,
    pub sink: FeedSender,
}

impl Consumer for MarketConsumer {
    fn consume(&mut self, b: Binding, event: &Event<'_>, at: Instant) -> bool {
        let source = Some(event.times.received);
        let Some(quote) = self.reader.quote(event.subscription, at) else {
            self.sink.invalidate();
            return false;
        };
        let mut ok = self.sink.submit(Update::Quote(b, quote), source)
            & self.sink.submit(Update::Statistics(b, quote), source);
        if let Some(trade) = trade(b, event) {
            ok &= self.sink.submit(trade, source);
        }
        let depth = match event.observation {
            Observation::QuoteImage(image) if image.depth.is_some() => self
                .reader
                .book(event.subscription, at)
                .map(|book| Update::Depth(b, book)),
            Observation::DepthSnapshot { .. } => self
                .reader
                .book(event.subscription, at)
                .map(|book| Update::Depth(b, book)),
            Observation::DepthUpdate(changes) => self
                .reader
                .book(event.subscription, at)
                .map(|book| Update::DepthChanges(b, changes.to_vec(), book)),
            Observation::Session { .. } => Some(Update::Status {
                binding: b,
                field: Field::Depth,
                reason: StatusCode::UpstreamReset,
            }),
            _ => None,
        };
        if let Some(depth) = depth {
            ok &= self.sink.submit(depth, source);
        } else if matches!(event.observation, Observation::QuoteImage(image) if image.depth.is_some())
            || matches!(
                event.observation,
                Observation::DepthSnapshot { .. } | Observation::DepthUpdate(_)
            )
        {
            ok &= self.sink.submit(
                Update::Status {
                    binding: b,
                    field: Field::Depth,
                    reason: StatusCode::UpstreamGap,
                },
                source,
            );
        }
        ok
    }
}
