use anyhow::{Result, ensure};
use bytes::Bytes;
use prost::Message;
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;
use uuid::Uuid;

use super::{
    model::{Directory, Field, Key, Projection, StatusCode, Update, id, status},
    wire::{self, record::Data},
};

pub const VERSION: u32 = 1;
pub const MAX_INBOUND: usize = 24 * 1024;
pub const MAX_OUTBOUND: usize = 128 * 1024;
pub const MAX_SUBSCRIPTIONS: usize = 200;
// The largest packed withdrawal list is 200 three-byte dictionary keys.
const MAX_FRAME_OVERHEAD: usize = 1024;
pub const INITIAL: u32 = 1;
pub const UPDATES: u32 = 2;
pub const RESYNC: u32 = 3;
pub const ERROR: u32 = 4;

#[derive(Clone, Copy)]
pub struct Limits {
    pub sessions: usize,
    pub slots: usize,
    pub mailbox_bytes: usize,
    pub all_mailboxes_bytes: usize,
    pub batch_rows: usize,
    pub batch_delay: Duration,
    pub adaptive: bool,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            sessions: 1000,
            slots: 64,
            mailbox_bytes: 256 * 1024,
            all_mailboxes_bytes: 128 * 1024 * 1024,
            batch_rows: 32,
            batch_delay: Duration::from_millis(1),
            adaptive: true,
        }
    }
}

/// Capability established by the isolated host. A route in a catalog alone
/// cannot authorize transport. A grant is shared only by the same ACL object.
pub struct Grant {
    id: Uuid,
    allowed: HashSet<Key>,
    deadline: Instant,
    revoked: AtomicBool,
    authority_lease: Option<Mutex<Instant>>,
    delegated: Option<HashMap<Key, Arc<Grant>>>,
}

impl Grant {
    pub fn isolated(
        allowed: impl IntoIterator<Item = Key>,
        duration: Duration,
    ) -> Result<Arc<Self>> {
        Self::create(allowed, duration, None)
    }

    pub(crate) fn create(
        allowed: impl IntoIterator<Item = Key>,
        duration: Duration,
        authority_lease: Option<Instant>,
    ) -> Result<Arc<Self>> {
        let mut keys = HashSet::new();
        for key in allowed {
            ensure!(keys.len() < 100_000, "grant limit");
            keys.insert(key);
        }
        let deadline = Instant::now()
            .checked_add(duration)
            .ok_or_else(|| anyhow::anyhow!("grant lifetime"))?;
        ensure!(
            !keys.is_empty() && !duration.is_zero(),
            "empty or expired grant"
        );
        Ok(Arc::new(Self {
            id: Uuid::new_v4(),
            allowed: keys,
            deadline,
            revoked: AtomicBool::new(false),
            authority_lease: authority_lease.map(Mutex::new),
            delegated: None,
        }))
    }

    pub(crate) fn combine(grants: &[Arc<Self>], duration: Duration) -> Result<Arc<Self>> {
        let mut delegated = HashMap::new();
        for grant in grants {
            ensure!(
                grant.authority_lease.is_some(),
                "multiplex requires independently leased grants"
            );
            for &key in &grant.allowed {
                ensure!(
                    delegated.len() < MAX_SUBSCRIPTIONS
                        && delegated.insert(key, grant.clone()).is_none(),
                    "duplicate or excessive multiplex entitlement"
                );
            }
        }
        let mut combined = Self::create(delegated.keys().copied(), duration, None)?;
        Arc::get_mut(&mut combined).expect("new grant").delegated = Some(delegated);
        Ok(combined)
    }

    fn multiplexed(&self) -> bool {
        self.delegated.is_some()
    }

    pub(crate) fn database_backed(&self) -> bool {
        self.authority_lease.is_some() || self.multiplexed()
    }

    fn permits_slot(&self, key: &Key, now: Instant) -> bool {
        self.delegated
            .as_ref()
            .is_none_or(|items| items.get(key).is_some_and(|grant| grant.live(now)))
    }

    pub fn revoke(&self) {
        self.revoked.store(true, Ordering::Release);
    }

    pub(crate) fn live(&self, now: Instant) -> bool {
        now < self.deadline
            && !self.revoked.load(Ordering::Acquire)
            && self
                .authority_lease
                .as_ref()
                .is_none_or(|lease| lease.lock().is_ok_and(|until| now < *until))
    }

    pub(crate) fn renew_authority(&self, until: Instant) -> bool {
        self.authority_lease.as_ref().is_some_and(|lease| {
            lease.lock().is_ok_and(|mut prior| {
                if Instant::now() >= *prior || self.revoked.load(Ordering::Acquire) {
                    return false;
                }
                *prior = until;
                true
            })
        })
    }
}

#[derive(Clone, Copy, Default, Debug, Serialize)]
pub struct Metrics {
    pub accepted: u64,
    pub unmapped: u64,
    pub invalid: u64,
    pub logical_deliveries: u64,
    pub encoded_records: u64,
    pub encoded_payload_bytes: u64,
    pub shared_references: u64,
    pub coalesced: u64,
    pub display_drops: u64,
    pub display_evicted_for_required: u64,
    pub reliable_overflows: u64,
    pub invalidations: u64,
    pub forced_disconnects: u64,
    pub denied_subscriptions: u64,
    pub queue_high_bytes: usize,
    pub queue_high_items: usize,
    pub live_sessions: usize,
    pub peak_sessions: usize,
    pub active_subscriptions: usize,
    pub retained_bytes: usize,
}

struct Item {
    bytes: Bytes,
    queued: Instant,
    source: Option<Instant>,
    slot: u32,
    replaceable: bool,
}

#[derive(Default)]
struct Mailbox {
    next: u64,
    bytes: usize,
    since: Option<Instant>,
    deadline_notified: bool,
    ordered: BTreeMap<u64, Item>,
    latest: HashMap<u32, u64>,
}

impl Mailbox {
    fn remove_slots(&mut self, removed: &[u32]) {
        self.ordered.retain(|_, item| {
            if removed.contains(&item.slot) {
                self.bytes -= item.bytes.len();
                false
            } else {
                true
            }
        });
        self.latest.retain(|slot, _| !removed.contains(slot));
        self.since = self.ordered.first_key_value().map(|(_, item)| item.queued);
        self.deadline_notified = false;
    }

    fn evict_display(&mut self) -> Option<usize> {
        let (&key, _) = self.ordered.iter().find(|(_, item)| item.replaceable)?;
        let item = self.ordered.remove(&key).expect("selected mailbox slot");
        if self.latest.get(&item.slot) == Some(&key) {
            self.latest.remove(&item.slot);
        }
        self.bytes -= item.bytes.len();
        self.since = self.ordered.first_key_value().map(|(_, item)| item.queued);
        Some(item.bytes.len())
    }

    fn push(&mut self, item: Item) {
        self.next += 1;
        self.since.get_or_insert(item.queued);
        self.bytes += item.bytes.len();
        if item.replaceable {
            self.latest.insert(item.slot, self.next);
        }
        self.ordered.insert(self.next, item);
    }

    fn reached_deadline(&mut self, now: Instant, limit: Duration) -> bool {
        if !self.deadline_notified
            && self
                .since
                .is_some_and(|since| now.saturating_duration_since(since) >= limit)
        {
            self.deadline_notified = true;
            return true;
        }
        false
    }

    fn drain(&mut self, budget: usize) -> Vec<Item> {
        let mut items = Vec::with_capacity(self.ordered.len().min(budget));
        let mut encoded = 0;
        while let Some((&key, item)) = self.ordered.first_key_value() {
            if items.len() == budget
                || encoded + item.bytes.len() + 5 > MAX_OUTBOUND - MAX_FRAME_OVERHEAD
            {
                break;
            }
            let item = self.ordered.pop_first().unwrap().1;
            if self.latest.get(&item.slot) == Some(&key) {
                self.latest.remove(&item.slot);
            }
            encoded += item.bytes.len() + 5;
            self.bytes -= item.bytes.len();
            items.push(item);
        }
        self.since = self.ordered.first_key_value().map(|(_, item)| item.queued);
        self.deadline_notified = false;
        items
    }

    fn clear(&mut self) {
        self.ordered.clear();
        self.since = None;
        self.deadline_notified = false;
        self.latest.clear();
        self.bytes = 0;
    }
}

struct Connection {
    grant: Arc<Grant>,
    notify: Arc<Notify>,
    keys: Vec<u32>,
    epoch: Uuid,
    catalog_version: i64,
    revision: u64,
    sequence: u64,
    control: Option<(wire::Envelope, Vec<u32>)>,
    control_bytes: usize,
    withdrawn: Vec<u32>,
    mail: Mailbox,
    ended: Option<StatusCode>,
}

impl Connection {
    fn bytes(&self) -> usize {
        self.mail.bytes + self.control_bytes
    }
}

#[derive(Default)]
struct Current {
    snapshot: Option<wire::Record>,
    previous_completed: Option<wire::Record>,
    provisional_candles: bool,
    candle: Option<(chrono::DateTime<chrono::Utc>, u64)>,
    book_synchronized: bool,
    status: Option<wire::Record>,
    book: Option<wire::Book>,
    trade_sequence: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct OverflowSample {
    pub session: Uuid,
    pub topic: u32,
    pub payload: &'static str,
    pub queued_items: usize,
    pub queued_bytes: usize,
    pub pending_required: usize,
    pub oldest_us: u64,
    pub record_bytes: usize,
    pub pressure: &'static str,
}

struct State {
    directory: Directory,
    current: Vec<Current>,
    connections: HashMap<Uuid, Connection>,
    postings: Vec<HashSet<Uuid>>,
    watermark: u64,
    healthy: bool,
    draining: bool,
    metrics: Metrics,
    overflows: Vec<OverflowSample>,
}

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Publish,
    Subscribe,
    Poll,
    Catalog,
    Disconnect,
    Connect,
}

#[cfg(feature = "gateway-profile")]
type StateGuard<'a> = super::profile::Guard<'a, State>;
#[cfg(not(feature = "gateway-profile"))]
type StateGuard<'a> = MutexGuard<'a, State>;

impl State {
    fn withdraw_slots(&mut self, id: Uuid, client: &mut Connection, now: Instant) {
        if !client.grant.multiplexed() {
            return;
        }
        let begin = client.withdrawn.len();
        client.keys.retain(|slot| {
            let entry = &self.directory.entries[*slot as usize];
            if client.grant.permits_slot(&entry.key, now) {
                return true;
            }
            client.withdrawn.push(*slot);
            self.postings[*slot as usize].remove(&id);
            self.metrics.active_subscriptions -= 1;
            false
        });
        if begin < client.withdrawn.len() {
            let before = client.mail.bytes;
            client.mail.remove_slots(&client.withdrawn[begin..]);
            self.metrics.retained_bytes -= before - client.mail.bytes;
        }
    }

    fn unsubscribe(&mut self, id: Uuid, client: &mut Connection) {
        for slot in client.keys.drain(..) {
            self.postings[slot as usize].remove(&id);
            self.metrics.active_subscriptions -= 1;
        }
        self.metrics.retained_bytes -= client.bytes();
        client.control = None;
        client.control_bytes = 0;
        client.withdrawn.clear();
        client.mail.clear();
    }

    fn fail(&mut self, id: Uuid, client: &mut Connection, reason: StatusCode) {
        if client.ended.is_none() {
            self.unsubscribe(id, client);
            client.ended = Some(reason);
            client.notify.notify_one();
            self.metrics.invalidations += 1;
        }
    }

    fn fence(&mut self, reason: StatusCode) {
        self.healthy = false;
        self.current
            .iter_mut()
            .for_each(|c| *c = Current::default());
        let mut connections = std::mem::take(&mut self.connections);
        for (&id, client) in &mut connections {
            self.fail(id, client, reason);
        }
        self.connections = connections;
    }
}

pub struct Hub {
    instance: Uuid,
    limits: Limits,
    codec: Arc<dyn Codec>,
    state: Mutex<State>,
    #[cfg(feature = "gateway-profile")]
    profile: super::profile::Profile,
}

pub trait Codec: Send + Sync {
    fn decode_command(&self, bytes: &[u8]) -> Result<wire::Command>;
    fn encode_record(&self, record: &wire::Record) -> Bytes;
    fn encode_envelope(&self, envelope: &wire::Envelope) -> Result<Bytes>;
}

pub struct Protobuf;

impl Codec for Protobuf {
    fn decode_command(&self, bytes: &[u8]) -> Result<wire::Command> {
        ensure!(
            !bytes.is_empty() && bytes.len() <= MAX_INBOUND,
            "command frame bound"
        );
        Ok(wire::Command::decode(bytes)?)
    }
    fn encode_record(&self, record: &wire::Record) -> Bytes {
        record.encode_to_vec().into()
    }
    fn encode_envelope(&self, envelope: &wire::Envelope) -> Result<Bytes> {
        ensure!(
            envelope.encoded_len() <= MAX_OUTBOUND,
            "response frame bound"
        );
        Ok(envelope.encode_to_vec().into())
    }
}

impl Hub {
    pub fn new(directory: Directory, limits: Limits) -> Result<Arc<Self>> {
        Self::with_codec(directory, limits, Arc::new(Protobuf))
    }

    pub fn with_codec(
        directory: Directory,
        limits: Limits,
        codec: Arc<dyn Codec>,
    ) -> Result<Arc<Self>> {
        ensure!(
            (1..=10_000).contains(&limits.sessions)
                && (1..=512).contains(&limits.slots)
                && (4096..=1024 * 1024).contains(&limits.mailbox_bytes)
                && limits.all_mailboxes_bytes >= limits.mailbox_bytes
                && limits.all_mailboxes_bytes <= 2 * 1024 * 1024 * 1024
                && (1..=128).contains(&limits.batch_rows)
                && limits.batch_delay <= Duration::from_millis(20),
            "gateway limits"
        );
        let count = directory.entries.len();
        Ok(Arc::new(Self {
            instance: Uuid::new_v4(),
            limits,
            codec,
            #[cfg(feature = "gateway-profile")]
            profile: Default::default(),
            state: Mutex::new(State {
                directory,
                current: (0..count).map(|_| Current::default()).collect(),
                connections: HashMap::new(),
                postings: (0..count).map(|_| HashSet::new()).collect(),
                watermark: 0,
                healthy: true,
                draining: false,
                metrics: Metrics::default(),
                overflows: Vec::new(),
            }),
        }))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("gateway state poisoned")
    }

    fn operation(&self, operation: Operation) -> StateGuard<'_> {
        #[cfg(feature = "gateway-profile")]
        return self.profile.lock(&self.state, operation);
        #[cfg(not(feature = "gateway-profile"))]
        {
            let _ = operation;
            self.state()
        }
    }

    pub fn overflow_samples(&self) -> Vec<OverflowSample> {
        self.state().overflows.clone()
    }

    #[cfg(feature = "gateway-profile")]
    pub fn profile_timings(&self) -> Vec<(String, Vec<u64>)> {
        self.profile.take()
    }

    pub fn metrics(&self) -> Metrics {
        self.state().metrics
    }

    pub fn ready(&self) -> bool {
        let state = self.state();
        state.healthy && !state.draining && state.directory.valid(Instant::now())
    }

    pub fn scope(&self) -> (Uuid, i64) {
        let state = self.state();
        (state.directory.generation, state.directory.version)
    }

    pub fn contains(&self, key: Key) -> bool {
        self.state().directory.by_key.contains_key(&key)
    }

    pub fn subscriber_count(&self, key: Key) -> usize {
        let state = self.operation(Operation::Poll);
        state.directory.by_key.get(&key).map_or(0, |slot| {
            state.postings[*slot as usize]
                .iter()
                .filter(|id| {
                    state.connections.get(id).is_some_and(|session| {
                        let now = Instant::now();
                        session.ended.is_none()
                            && session.grant.live(now)
                            && session.grant.permits_slot(&key, now)
                    })
                })
                .count()
        })
    }

    pub fn isolated(&self) -> bool {
        self.state().directory.is_synthetic()
    }

    pub fn replace(&self, directory: Directory) -> Result<()> {
        let mut state = self.operation(Operation::Catalog);
        ensure!(
            !state.draining
                && state.directory.generation != directory.generation
                && state.directory.is_synthetic() == directory.is_synthetic()
                && directory.version >= state.directory.version,
            "invalid catalog replacement"
        );
        state.fence(StatusCode::CatalogChanged);
        let count = directory.entries.len();
        state.current = (0..count).map(|_| Current::default()).collect();
        state.postings = (0..count).map(|_| HashSet::new()).collect();
        state.directory = directory;
        state.watermark = 0;
        state.healthy = true;
        Ok(())
    }

    pub fn ingress_gap(&self) {
        self.state().fence(StatusCode::IngressGap);
    }

    pub(crate) fn ingress_gap_at(&self, scope: (Uuid, i64)) {
        let mut state = self.state();
        if (state.directory.generation, state.directory.version) == scope && !state.draining {
            state.fence(StatusCode::IngressGap);
        }
    }

    pub fn shutdown(&self) {
        let mut state = self.state();
        state.draining = true;
        state.fence(StatusCode::Shutdown);
    }

    pub fn connect(self: &Arc<Self>, grant: Arc<Grant>) -> Result<Session> {
        let mut state = self.operation(Operation::Connect);
        let now = Instant::now();
        ensure!(
            state.healthy
                && state.directory.valid(now)
                && !state.draining
                && grant.live(now)
                && state.connections.len() < self.limits.sessions,
            "gateway admission unavailable"
        );
        let id = Uuid::new_v4();
        let notify = Arc::new(Notify::new());
        let generation = state.directory.generation;
        let catalog_version = state.directory.version;
        state.connections.insert(
            id,
            Connection {
                grant,
                notify: notify.clone(),
                keys: Vec::new(),
                epoch: generation,
                catalog_version,
                revision: 0,
                sequence: 0,
                control: None,
                control_bytes: 0,
                withdrawn: Vec::new(),
                mail: Mailbox::default(),
                ended: None,
            },
        );
        state.metrics.live_sessions += 1;
        state.metrics.peak_sessions = state.metrics.peak_sessions.max(state.metrics.live_sessions);
        Ok(Session {
            hub: self.clone(),
            id,
            notify,
        })
    }

    pub fn publish(&self, update: Update, event_received: Option<Instant>) -> Result<()> {
        self.publish_inner(None, update, event_received)
    }

    pub(crate) fn publish_at(
        &self,
        scope: (Uuid, i64),
        update: Update,
        at: Option<Instant>,
    ) -> Result<()> {
        self.publish_inner(Some(scope), update, at)
    }

    fn publish_inner(
        &self,
        scope: Option<(Uuid, i64)>,
        update: Update,
        event_received: Option<Instant>,
    ) -> Result<()> {
        let mut state = self.operation(Operation::Publish);
        #[cfg(feature = "gateway-profile")]
        let sampled = state.sampled();
        #[cfg(feature = "gateway-profile")]
        let start = sampled.then(Instant::now);
        let now = Instant::now();
        ensure!(
            scope.is_none_or(
                |expected| expected == (state.directory.generation, state.directory.version)
            ),
            "retired gateway input"
        );
        if !state.healthy {
            anyhow::bail!("gateway view requires replacement");
        }
        if !state.directory.valid(now) {
            state.fence(StatusCode::CatalogChanged);
            anyhow::bail!("catalog generation expired");
        }
        let provisional = matches!(&update, Update::ProvisionalCandle { .. });
        let projection = match Projection::new(&state.directory, update) {
            Ok(Some(p)) => p,
            Ok(None) => {
                state.metrics.unmapped += 1;
                return Ok(());
            }
            Err(error) => {
                state.metrics.invalid += 1;
                return Err(error);
            }
        };
        #[cfg(feature = "gateway-profile")]
        let projection_ns = super::profile::elapsed(start);
        #[cfg(feature = "gateway-profile")]
        let start = sampled.then(Instant::now);
        let slot = projection.slot as usize;
        let scoped_key = state.directory.entries[slot].key;
        let record = wire::Record {
            key: projection.slot + 1,
            data: Some(projection.data),
        };
        match apply_current(
            &mut state.current[slot],
            &record,
            projection.snapshot,
            projection.candle_start,
            projection.candle_revision,
            provisional,
        ) {
            Ok(false) => return Ok(()),
            Ok(true) => (),
            Err(error) => {
                state.metrics.invalid += 1;
                state.fence(StatusCode::IngressGap);
                return Err(error);
            }
        }
        state.metrics.accepted += 1;
        state.watermark += 1;
        #[cfg(feature = "gateway-profile")]
        let current_ns = super::profile::elapsed(start);
        #[cfg(feature = "gateway-profile")]
        let started = sampled.then(Instant::now);
        #[cfg(feature = "gateway-profile")]
        let mut encode_ns = 0;
        let State {
            postings,
            connections,
            metrics,
            overflows,
            ..
        } = &mut *state;
        let mut retire = Vec::new();
        let mut encoded: Option<(Uuid, Bytes)> = None;
        let mut others = HashMap::new();
        for id in &postings[slot] {
            let client = connections
                .get_mut(id)
                .expect("posting with no live client");
            if !client.grant.live(now) {
                retire.push((*id, StatusCode::EntitlementEnded));
                continue;
            }
            if !client.grant.permits_slot(&scoped_key, now) {
                client.notify.notify_one();
                continue;
            }
            metrics.logical_deliveries += 1;
            let bytes = if let Some((group, bytes)) = &encoded {
                if *group == client.grant.id {
                    metrics.shared_references += 1;
                    bytes.clone()
                } else {
                    match others.entry(client.grant.id) {
                        std::collections::hash_map::Entry::Occupied(e) => {
                            metrics.shared_references += 1;
                            Bytes::clone(e.get())
                        }
                        std::collections::hash_map::Entry::Vacant(e) => {
                            #[cfg(feature = "gateway-profile")]
                            let start = sampled.then(Instant::now);
                            let bytes = e.insert(self.encode(&record, metrics)).clone();
                            #[cfg(feature = "gateway-profile")]
                            {
                                encode_ns += super::profile::elapsed(start);
                            }
                            bytes
                        }
                    }
                }
            } else {
                #[cfg(feature = "gateway-profile")]
                let start = sampled.then(Instant::now);
                let bytes = self.encode(&record, metrics);
                #[cfg(feature = "gateway-profile")]
                {
                    encode_ns += super::profile::elapsed(start);
                }
                encoded = Some((client.grant.id, bytes.clone()));
                bytes
            };
            if projection.replaceable {
                if let Some(ticket) = client.mail.latest.get(&projection.slot) {
                    let item = client
                        .mail
                        .ordered
                        .get_mut(ticket)
                        .expect("indexed display");
                    let old = item.bytes.len();
                    let new = bytes.len();
                    if client.control_bytes + client.mail.bytes - old + new
                        > self.limits.mailbox_bytes
                        || metrics.retained_bytes - old + new > self.limits.all_mailboxes_bytes
                    {
                        metrics.display_drops += 1;
                        continue;
                    }
                    // Only an image in the same uninterrupted display lane
                    // may be replaced. A required record removes this index.
                    item.bytes = bytes;
                    item.source = event_received;
                    client.mail.bytes = client.mail.bytes - old + new;
                    metrics.retained_bytes = metrics.retained_bytes - old + new;
                    metrics.coalesced += 1;
                    metrics.queue_high_bytes = metrics.queue_high_bytes.max(client.bytes());
                    if client.mail.reached_deadline(now, self.limits.batch_delay) {
                        client.notify.notify_one();
                    }
                    continue;
                }
            } else {
                client.mail.latest.remove(&projection.slot);
                while self.pressure(client, metrics, bytes.len()).is_some() {
                    let Some(size) = client.mail.evict_display() else {
                        break;
                    };
                    metrics.retained_bytes -= size;
                    metrics.display_evicted_for_required += 1;
                }
            }
            if let Some(pressure) = self.pressure(client, metrics, bytes.len()) {
                if projection.replaceable {
                    metrics.display_drops += 1;
                } else {
                    metrics.reliable_overflows += 1;
                    metrics.forced_disconnects += 1;
                    if overflows.len() < 64 {
                        overflows.push(overflow(*id, client, &record, bytes.len(), pressure, now));
                    }
                    retire.push((*id, StatusCode::ClientOverflow));
                }
                continue;
            }
            let was_empty = client.mail.ordered.is_empty();
            metrics.retained_bytes += bytes.len();
            client.mail.push(Item {
                bytes,
                queued: now,
                source: event_received,
                slot: projection.slot,
                replaceable: projection.replaceable,
            });
            let queued = client.mail.ordered.len();
            metrics.queue_high_bytes = metrics.queue_high_bytes.max(client.bytes());
            metrics.queue_high_items = metrics.queue_high_items.max(queued);
            if was_empty
                || !projection.replaceable
                || queued == self.limits.batch_rows
                || (self.limits.adaptive && queued == self.limits.batch_rows.div_ceil(2))
                || client.mail.reached_deadline(now, self.limits.batch_delay)
            {
                client.notify.notify_one();
            }
        }
        for (id, reason) in retire {
            let mut client = state
                .connections
                .remove(&id)
                .expect("retiring live session");
            state.fail(id, &mut client, reason);
            state.connections.insert(id, client);
        }
        #[cfg(feature = "gateway-profile")]
        state.points([
            projection_ns,
            current_ns,
            super::profile::elapsed(started),
            encode_ns,
        ]);
        Ok(())
    }

    fn pressure(
        &self,
        client: &Connection,
        metrics: &Metrics,
        size: usize,
    ) -> Option<&'static str> {
        if client.bytes() + size > self.limits.mailbox_bytes {
            Some("mailbox_bytes")
        } else if metrics.retained_bytes + size > self.limits.all_mailboxes_bytes {
            Some("process_bytes")
        } else if client.mail.ordered.len() >= self.limits.slots {
            Some("items")
        } else {
            None
        }
    }

    fn encode(&self, record: &wire::Record, metrics: &mut Metrics) -> Bytes {
        let bytes = self.codec.encode_record(record);
        metrics.encoded_records += 1;
        metrics.encoded_payload_bytes += bytes.len() as u64;
        bytes
    }
}

fn overflow(
    id: Uuid,
    client: &Connection,
    record: &wire::Record,
    size: usize,
    pressure: &'static str,
    now: Instant,
) -> OverflowSample {
    let payload = match record.data.as_ref() {
        Some(Data::Quote(_)) => "quote_status",
        Some(Data::Statistics(_)) => "statistics_status",
        Some(Data::Book(book)) if book.mode == 0 => "depth_delta",
        Some(Data::Book(_)) => "depth_image",
        Some(Data::Completed(_)) => "completed_candle",
        Some(Data::Correction(_)) => "candle_correction",
        Some(Data::Trade(_)) => "trade",
        Some(Data::Status(_)) => "status",
        _ => "other",
    };
    OverflowSample {
        session: id,
        topic: record.key,
        payload,
        queued_items: client.mail.ordered.len(),
        queued_bytes: client.bytes(),
        pending_required: client
            .mail
            .ordered
            .values()
            .filter(|item| !item.replaceable)
            .count(),
        oldest_us: client.mail.since.map_or(0, |start| {
            now.saturating_duration_since(start).as_micros() as u64
        }),
        record_bytes: size,
        pressure,
    }
}

// Provisional feeds retain one completed interval alongside the newest active image.
fn apply_current(
    current: &mut Current,
    record: &wire::Record,
    snapshot: Option<Data>,
    candle_start: Option<chrono::DateTime<chrono::Utc>>,
    revision: Option<u64>,
    provisional: bool,
) -> Result<bool> {
    let data = record.data.as_ref().expect("projection data");
    let mut replace = true;
    match data {
        Data::Active(_) | Data::Completed(_) | Data::Correction(_) => {
            let (start, revision) = (candle_start.unwrap(), revision.unwrap());
            if current
                .candle
                .is_some_and(|(last, version)| start == last && revision <= version)
            {
                return Ok(false);
            }
            current.provisional_candles |= provisional;
            if provisional && let Data::Completed(next) = data {
                if current.previous_completed.as_ref().is_some_and(|row| {
                    matches!(&row.data, Some(Data::Completed(prior)) if prior.start == next.start && prior.revision >= next.revision)
                }) {
                    return Ok(false);
                }
                if current.previous_completed.as_ref().is_none_or(|row| {
                    let at = |stamp: &wire::Stamp| (stamp.seconds, stamp.nanos);
                    matches!(&row.data, Some(Data::Completed(prior)) if prior.start.as_ref().map(at) <= next.start.as_ref().map(at))
                }) {
                    current.previous_completed = Some(record.clone());
                }
            }
            if provisional && let Data::Active(next) = data
                && current.previous_completed.as_ref().is_some_and(|row| {
                    matches!(&row.data, Some(Data::Completed(prior)) if prior.start == next.start)
                })
            {
                return Ok(false);
            }
            if current.candle.is_some_and(|(last, _)| start < last) {
                return Ok(matches!(data, Data::Correction(_) | Data::Completed(_)));
            }
            current.candle = Some((start, revision));
        }
        Data::Book(b) if b.mode == 0 => {
            if !current.book_synchronized {
                ensure!(current.book.is_none(), "depth delta requires a full image");
                return Ok(false);
            }
            let Some(Data::Book(expected)) = snapshot.as_ref() else {
                anyhow::bail!("missing depth checkpoint");
            };
            let mut changed = current.book.as_ref().unwrap().clone();
            for update in &b.changes {
                let level = update.level.as_ref().unwrap();
                let side = if update.ask {
                    &mut changed.asks
                } else {
                    &mut changed.bids
                };
                let found = side.binary_search_by(|other| {
                    if update.ask {
                        other.price.cmp(&level.price)
                    } else {
                        level.price.cmp(&other.price)
                    }
                });
                match (found, level.quantity) {
                    (Ok(i), 0) => {
                        side.remove(i);
                    }
                    (Err(_), 0) => (),
                    (Ok(i), _) => side[i] = level.clone(),
                    (Err(i), _) => side.insert(i, level.clone()),
                }
            }
            if changed != *expected {
                current.book_synchronized = false;
                current.snapshot = None;
                current.book = None;
                current.status = Some(wire::Record {
                    key: record.key,
                    data: Some(Data::Status(status(StatusCode::UpstreamGap, None))),
                });
                anyhow::bail!("depth delta and committed image disagree");
            }
            current.book = Some(changed);
        }
        Data::Book(b) => {
            current.book_synchronized = b.mode == 1;
            current.book = Some(b.clone());
        }
        Data::Trade(t) => {
            if t.source_sequence
                .zip(current.trade_sequence)
                .is_some_and(|(a, b)| a <= b)
            {
                return Ok(false);
            }
            current.trade_sequence = t.source_sequence.or(current.trade_sequence);
            replace = false;
        }
        Data::Status(s) => {
            current.status = Some(record.clone());
            if s.code == StatusCode::UpstreamReset as u32 {
                current.snapshot = None;
                current.previous_completed = None;
                current.candle = None;
                current.trade_sequence = None;
            } else if current.provisional_candles {
                current.snapshot = None;
                if s.code != StatusCode::UpstreamGap as u32
                    && s.code != StatusCode::UpstreamStale as u32
                {
                    current.previous_completed = None;
                }
            }
            current.book_synchronized = false;
            current.book = None;
            return Ok(true);
        }
        _ => (),
    }
    if replace {
        current.snapshot = Some(snapshot.map_or_else(
            || record.clone(),
            |data| wire::Record {
                key: record.key,
                data: Some(data),
            },
        ));
        current.status = None;
    }
    Ok(true)
}

pub struct Session {
    hub: Arc<Hub>,
    id: Uuid,
    notify: Arc<Notify>,
}

pub struct Outbound {
    pub envelope: wire::Envelope,
    pub queue_age: Duration,
    pub quote_age: Option<Duration>,
    record_slots: Vec<u32>,
}

impl Outbound {
    fn redact(&mut self, removed: Vec<u32>) {
        if removed.is_empty() {
            return;
        }
        let mut index = 0;
        self.envelope.records.retain(|_| {
            let keep = !removed.contains(&self.record_slots[index]);
            index += 1;
            keep
        });
        self.record_slots.retain(|slot| !removed.contains(slot));
        if self.envelope.kind == INITIAL {
            self.envelope.dictionary.retain(|entry| {
                if removed.contains(&(entry.key - 1)) {
                    self.envelope
                        .withheld
                        .push(entry.selector.clone().expect("dictionary selector"));
                    false
                } else {
                    true
                }
            });
        } else {
            self.envelope
                .withdrawals
                .extend(removed.into_iter().map(|slot| slot + 1));
        }
    }
}

impl Session {
    fn envelope(&self, state: &State, session: &Connection, kind: u32) -> wire::Envelope {
        wire::Envelope {
            version: VERSION,
            instance: id(self.hub.instance),
            connection: id(self.id),
            catalog_generation: id(session.epoch),
            catalog_version: session.catalog_version,
            revision: session.revision,
            sequence: session.sequence,
            kind,
            watermark: state.watermark,
            ..Default::default()
        }
    }

    pub fn subscribe(&self, cmd: wire::Command) -> std::result::Result<(), StatusCode> {
        if cmd.version != VERSION {
            return Err(StatusCode::Unsupported);
        }
        if cmd.selectors.len() > MAX_SUBSCRIPTIONS {
            return Err(StatusCode::SnapshotLimit);
        }
        let mut state = self.hub.operation(Operation::Subscribe);
        let mut connection = state
            .connections
            .remove(&self.id)
            .ok_or(StatusCode::Shutdown)?;
        let result = self.subscribe_locked(&mut state, &mut connection, cmd);
        state.connections.insert(self.id, connection);
        result
    }

    fn subscribe_locked(
        &self,
        state: &mut State,
        client: &mut Connection,
        cmd: wire::Command,
    ) -> std::result::Result<(), StatusCode> {
        let now = Instant::now();
        if let Some(reason) = client.ended {
            return Err(reason);
        }
        if !state.healthy
            || !state.directory.valid(now)
            || client.epoch != state.directory.generation
        {
            state.fail(self.id, client, StatusCode::CatalogChanged);
            return Err(StatusCode::CatalogChanged);
        }
        if !client.grant.live(now) {
            state.fail(self.id, client, StatusCode::EntitlementEnded);
            return Err(StatusCode::EntitlementEnded);
        }
        if client.grant.multiplexed() && !cmd.selective_revocation {
            return Err(StatusCode::Unsupported);
        }
        if client.revision.checked_add(1) != Some(cmd.revision) || client.control.is_some() {
            return Err(StatusCode::InvalidRevision);
        }
        let mut selected = HashSet::with_capacity(cmd.selectors.len());
        for selector in &cmd.selectors {
            let key = Key::parse(selector).map_err(|_| StatusCode::Malformed)?;
            let slot = state
                .directory
                .by_key
                .get(&key)
                .copied()
                .filter(|_| client.grant.allowed.contains(&key))
                .ok_or_else(|| {
                    state.metrics.denied_subscriptions += 1;
                    StatusCode::Unauthorized
                })?;
            if !selected.insert(slot) {
                return Err(StatusCode::InvalidRevision);
            }
        }
        let mut selected: Vec<_> = selected.into_iter().collect();
        selected.sort_unstable();
        let mut initial = self.envelope(state, client, INITIAL);
        initial.revision = cmd.revision;
        initial.sequence = 0;
        let multiplexed = client.grant.multiplexed();
        let mut record_slots = Vec::new();
        selected.retain(|&slot| {
            let entry = &state.directory.entries[slot as usize];
            if !client.grant.permits_slot(&entry.key, now) {
                initial.withheld.push(entry.key.selector());
                return false;
            }
            initial.dictionary.push(entry.dictionary(slot));
            let current = &state.current[slot as usize];
            let completed = current
                .previous_completed
                .as_ref()
                .filter(|item| current.snapshot.as_ref() != Some(*item));
            for item in [
                completed,
                current.snapshot.as_ref(),
                current.status.as_ref(),
            ]
            .into_iter()
            .flatten()
            {
                initial.records.push(self.hub.codec.encode_record(item));
                if multiplexed {
                    record_slots.push(slot);
                }
            }
            if current.snapshot.is_none()
                && current.status.is_none()
                && state.directory.entries[slot as usize].key.field != Field::Trades
            {
                initial
                    .records
                    .push(self.hub.codec.encode_record(&wire::Record {
                        key: slot + 1,
                        data: Some(Data::Status(status(StatusCode::UpstreamStale, None))),
                    }));
                if multiplexed {
                    record_slots.push(slot);
                }
            }
            true
        });
        let bytes = initial.encoded_len();
        if bytes > MAX_OUTBOUND
            || bytes > self.hub.limits.mailbox_bytes
            || state.metrics.retained_bytes - client.bytes() + bytes
                > self.hub.limits.all_mailboxes_bytes
        {
            return Err(StatusCode::SnapshotLimit);
        }
        state.unsubscribe(self.id, client);
        client.revision = cmd.revision;
        client.sequence = 0;
        for &slot in &selected {
            state.postings[slot as usize].insert(self.id);
        }
        state.metrics.active_subscriptions += selected.len();
        state.metrics.retained_bytes += bytes;
        state.metrics.queue_high_bytes = state.metrics.queue_high_bytes.max(bytes);
        client.keys = selected;
        client.control_bytes = bytes;
        client.control = Some((initial, record_slots));
        client.notify.notify_one();
        Ok(())
    }

    pub fn allowed(&self) -> bool {
        let state = self.hub.state();
        let now = Instant::now();
        state.healthy
            && state.directory.valid(now)
            && state.connections.get(&self.id).is_some_and(|c| {
                c.ended.is_none() && c.grant.live(now) && c.epoch == state.directory.generation
            })
    }

    pub fn error(&self, reason: StatusCode) -> Option<wire::Envelope> {
        let state = self.hub.state();
        let client = state.connections.get(&self.id)?;
        let mut frame = self.envelope(&state, client, ERROR);
        frame.reason = reason as u32;
        Some(frame)
    }

    pub fn decode(&self, bytes: &[u8]) -> Result<wire::Command> {
        self.hub.codec.decode_command(bytes)
    }
    pub fn encode(&self, envelope: &wire::Envelope) -> Result<Bytes> {
        self.hub.codec.encode_envelope(envelope)
    }

    /// The last authorization check is the handoff to the transport. Once
    /// handed off, a frame can already be in TLS buffers or on the wire.
    pub fn seal(&self, outbound: &mut Outbound) -> Result<Option<Bytes>> {
        loop {
            let bytes = self.encode(&outbound.envelope)?;
            if outbound.envelope.kind == RESYNC {
                return Ok(Some(bytes));
            }
            let mut state = self.hub.state();
            let now = Instant::now();
            let Some(client) = state.connections.get(&self.id) else {
                return Ok(None);
            };
            if !state.healthy
                || !state.directory.valid(now)
                || client.ended.is_some()
                || !client.grant.live(now)
                || client.epoch != state.directory.generation
                || outbound.envelope.revision != client.revision
            {
                return Ok(None);
            }
            if !client.grant.multiplexed() {
                return Ok(Some(bytes));
            }
            let permitted = |slot: u32| {
                client.keys.binary_search(&slot).is_ok()
                    && client
                        .grant
                        .permits_slot(&state.directory.entries[slot as usize].key, now)
            };
            if outbound.record_slots.iter().copied().all(permitted)
                && outbound
                    .envelope
                    .dictionary
                    .iter()
                    .all(|entry| permitted(entry.key - 1))
            {
                return Ok(Some(bytes));
            }
            let mut client = state.connections.remove(&self.id).expect("live session");
            state.withdraw_slots(self.id, &mut client, now);
            let removed = std::mem::take(&mut client.withdrawn);
            state.connections.insert(self.id, client);
            ensure!(
                !removed.is_empty(),
                "stale or subsequently dispatched gateway frame"
            );
            outbound.redact(removed);
        }
    }

    pub fn poll(&self, force: bool) -> Option<Outbound> {
        let mut state = self.hub.operation(Operation::Poll);
        let mut client = state.connections.remove(&self.id)?;
        let view = self.poll_locked(&mut state, &mut client, force);
        state.connections.insert(self.id, client);
        view
    }

    fn poll_locked(
        &self,
        state: &mut State,
        client: &mut Connection,
        force: bool,
    ) -> Option<Outbound> {
        let now = Instant::now();
        if client.ended.is_none() {
            if !client.grant.live(now) {
                state.fail(self.id, client, StatusCode::EntitlementEnded);
            } else if !state.directory.valid(now) {
                state.fail(self.id, client, StatusCode::CatalogChanged);
            }
        }
        let response = |envelope| Outbound {
            envelope,
            queue_age: Duration::ZERO,
            quote_age: None,
            record_slots: Vec::new(),
        };
        if let Some(reason) = client.ended {
            let mut frame = self.envelope(state, client, RESYNC);
            frame.reason = reason as u32;
            return Some(response(frame));
        }
        state.withdraw_slots(self.id, client, now);
        if let Some((frame, record_slots)) = client.control.take() {
            state.metrics.retained_bytes -= std::mem::take(&mut client.control_bytes);
            let mut output = response(frame);
            output.record_slots = record_slots;
            output.redact(std::mem::take(&mut client.withdrawn));
            return Some(output);
        }
        if client.mail.since.is_none() && client.withdrawn.is_empty() {
            return None;
        }
        if !force
            && client.withdrawn.is_empty()
            && client.mail.ordered.len() < self.hub.limits.batch_rows
            && client.mail.ordered.values().all(|item| item.replaceable)
            && client
                .mail
                .since
                .is_some_and(|since| now.duration_since(since) < self.batch_limit(&client.mail))
        {
            return None;
        }
        let before = client.mail.bytes;
        let records = client.mail.drain(self.hub.limits.batch_rows);
        state.metrics.retained_bytes -= before - client.mail.bytes;
        client.sequence += 1;
        let mut envelope = self.envelope(state, client, UPDATES);
        let oldest = records
            .iter()
            .map(|record| record.queued)
            .min()
            .unwrap_or(now);
        let mut record_slots = Vec::new();
        let mut quote_age = None::<Duration>;
        for record in records {
            if let Some(source) = record.source {
                let age = now.saturating_duration_since(source);
                quote_age = Some(quote_age.map_or(age, |p| p.max(age)));
            }
            envelope.records.push(record.bytes);
            if client.grant.multiplexed() {
                record_slots.push(record.slot);
            }
        }
        let mut output = Outbound {
            envelope,
            queue_age: now.duration_since(oldest),
            quote_age,
            record_slots,
        };
        output.redact(std::mem::take(&mut client.withdrawn));
        Some(output)
    }

    pub(crate) fn batch_wait(&self) -> Option<Duration> {
        let state = self.hub.state();
        let client = state.connections.get(&self.id)?;
        let since = client.mail.since?;
        Some(
            self.batch_limit(&client.mail)
                .saturating_sub(since.elapsed()),
        )
    }

    fn batch_limit(&self, mailbox: &Mailbox) -> Duration {
        let configured = self.hub.limits.batch_delay;
        if self.hub.limits.adaptive
            && mailbox.ordered.len() >= self.hub.limits.batch_rows.div_ceil(2)
        {
            configured.min(Duration::from_micros(250))
        } else {
            configured
        }
    }

    pub async fn changed(&self) {
        self.notify.notified().await;
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let mut state = self.hub.operation(Operation::Disconnect);
        if let Some(mut client) = state.connections.remove(&self.id) {
            state.unsubscribe(self.id, &mut client);
            state.metrics.live_sessions -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overdue_display_wakes_once_until_mailbox_drains() {
        let mut mailbox = Mailbox::default();
        let at = Instant::now();
        let window = Duration::from_millis(1);
        mailbox.push(Item {
            bytes: Bytes::from_static(b"display"),
            queued: at,
            source: None,
            slot: 0,
            replaceable: true,
        });
        assert!(!mailbox.reached_deadline(at, window));
        assert!(mailbox.reached_deadline(at + window, window));
        assert!(!mailbox.reached_deadline(at + window * 2, window));
        assert_eq!(mailbox.drain(1).len(), 1);
        mailbox.push(Item {
            bytes: Bytes::from_static(b"new"),
            queued: at + window * 2,
            source: None,
            slot: 0,
            replaceable: true,
        });
        assert!(mailbox.reached_deadline(at + window * 3, window));
    }
}
