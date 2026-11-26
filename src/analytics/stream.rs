use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    time::Instant,
};

use crate::market_data::{Binding, Consumer, Event, Observation, Subscription};

use super::{Analytics, Error, EventId, Input, Method, Result, SeriesId, Value};

#[derive(Debug, Clone, Copy)]
pub struct Update {
    pub series: SeriesId,
    pub binding: Binding,
    pub input: Input,
}
impl Update {
    pub fn apply(self, engine: &mut Analytics) -> Result<()> {
        engine.apply(self.series, self.binding, self.input)
    }
}

/// A subscription's selected series are registered outside the receive path.
/// Use the exact Phase 2A subscription lease, including the connection epoch
/// and slot revision. A retired transport lease cannot be remapped.
pub struct Bridge<D> {
    routes: HashMap<Subscription, Vec<(SeriesId, Method)>>,
    send: D,
    ordinal: u64,
    limit: usize,
}

impl<D: FnMut(Update) -> bool> Bridge<D> {
    pub fn new(limit: usize, send: D) -> Result<Self> {
        if limit == 0 || limit > 300_000 {
            return Err(Error::Limit);
        }
        Ok(Self {
            routes: HashMap::new(),
            send,
            ordinal: 0,
            limit,
        })
    }
    pub fn route(&mut self, lease: Subscription, series: SeriesId, method: Method) -> Result<()> {
        if method == Method::ProviderHistory {
            return Err(Error::Unsupported);
        }
        if !self.routes.contains_key(&lease) && self.routes.len() == self.limit {
            return Err(Error::Limit);
        }
        let routes = self.routes.entry(lease).or_default();
        if routes
            .iter()
            .any(|(id, kind)| *id == series || *kind == method)
        {
            return Err(Error::Duplicate);
        }
        routes.push((series, method));
        Ok(())
    }
    pub fn unroute(&mut self, lease: Subscription) -> bool {
        self.routes.remove(&lease).is_some()
    }
}

impl<D: FnMut(Update) -> bool> Consumer for Bridge<D> {
    fn consume(&mut self, binding: Binding, event: &Event<'_>, _: Instant) -> bool {
        let Some(routes) = self.routes.get(&event.subscription) else {
            return true;
        };
        let Some(ordinal) = self.ordinal.checked_add(1) else {
            return false;
        };
        self.ordinal = ordinal;
        let mut accepted = true;
        for &(series, method) in routes {
            let Some(value) = project(method, event.observation) else {
                continue;
            };
            let input = Input {
                id: EventId {
                    connection: event.subscription.connection,
                    number: event.sequence.unwrap_or(ordinal),
                },
                times: event.times,
                trading_date: event.trading_date,
                value,
            };
            accepted &= (self.send)(Update {
                series,
                binding,
                input,
            });
        }
        accepted
    }
}

fn project(method: Method, observation: Observation<'_>) -> Option<Value> {
    let observed = |price, cumulative| Some(Value::Observed { price, cumulative });
    match (method, observation) {
        (Method::Trades, Observation::Trade { price, size }) => Some(Value::Trade {
            price,
            quantity: size,
        }),
        (Method::LastPrice, Observation::QuoteImage(q)) if !q.indicative => {
            observed(Some(q.last), q.volume)
        }
        (Method::LastPrice, Observation::QuoteSnapshot { last, volume, .. })
            if last.is_some() || volume.is_some() =>
        {
            observed(last, volume)
        }
        (Method::LastPrice, Observation::CumulativeVolume(volume)) => observed(None, Some(volume)),
        (Method::LastPrice | Method::Index | Method::Reference, Observation::LastPrice(p)) => {
            observed(Some(p), None)
        }
        (Method::Index | Method::Reference, Observation::QuoteImage(q)) if q.indicative => {
            observed(Some(q.last), None)
        }
        _ => None,
    }
}

#[derive(Clone, Default)]
pub struct Continuity(Arc<AtomicBool>);
impl Continuity {
    pub fn lost(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

pub struct UpdateSender {
    tx: SyncSender<Update>,
    state: Continuity,
}
impl UpdateSender {
    pub fn send(&self, update: Update) -> bool {
        if self.state.lost() {
            return false;
        }
        if self.tx.try_send(update).is_ok() {
            return true;
        }
        self.state.0.store(true, Ordering::Release);
        false
    }
}

/// Any loss is terminal for this lane. The host must mark a gap before
/// opening a replacement lane and recovering from elected replay coverage.
pub fn update_channel(capacity: usize) -> Result<(UpdateSender, Receiver<Update>, Continuity)> {
    if capacity == 0 || capacity > 65_536 {
        return Err(Error::Limit);
    }
    let (tx, rx) = mpsc::sync_channel(capacity);
    let state = Continuity::default();
    Ok((
        UpdateSender {
            tx,
            state: state.clone(),
        },
        rx,
        state,
    ))
}
