//! Bind an Upstox V3 cash socket to the existing market engine.
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use futures_util::{StreamExt, stream::FuturesUnordered};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    analytics::Session as TradingWindow,
    gateway::{DatasetGrant, Field, Grant, Key},
    market_data::{
        self as m, Binding, Consumer, Engine, FeedAuthorization, Precision, SubscribeRequest,
    },
    runtime::{CatalogStore, ListingStatus, MarketFilter, ProviderRoute, Scope},
};

use super::{
    FetchError, HistoricalClient, SnapshotPeriod,
    live::{self, Frame, Quote, Socket, SocketEvent},
};

pub struct Selection<'a> {
    pub instrument_key: &'a str,
    pub route: ProviderRoute,
    pub venue: Uuid,
    pub segment: Uuid,
    pub instrument: Uuid,
    pub listing: Uuid,
    pub window: TradingWindow,
}

struct Route {
    binding: Binding,
    window: TradingWindow,
    subscription: Option<m::Subscription>,
    previous: Option<(DateTime<Utc>, Quote)>,
}

pub struct Session {
    engine: Engine,
    routes: BTreeMap<String, Route>,
    terms: BTreeMap<String, Precision>,
    provider_at: Option<DateTime<Utc>>,
    initialized: bool,
    socket: Option<Socket>,
    receive_grant: Option<Arc<Grant>>,
    full: BTreeSet<String>,
}

impl Session {
    /// Open the scoped, database-backed capability before requesting any
    /// upstream credentials or data. The host still supplies verified calendar windows.
    pub async fn authorize_native(
        db: PgPool,
        scope: &str,
        source: m::Source,
        store: &CatalogStore,
        selections: &[Selection<'_>],
        max_age: Duration,
        lifetime: Duration,
    ) -> Result<Self> {
        ensure!(
            (1..=live::MAX_KEYS).contains(&selections.len())
                && lifetime <= Duration::from_secs(24 * 60 * 60),
            "invalid Upstox authorization bounds"
        );
        let known = tokio::time::timeout(Duration::from_millis(250),sqlx::query_scalar::<_,bool>(
            "SELECT EXISTS(SELECT FROM source.dataset d JOIN source.provider p ON p.id=d.provider_id
             WHERE d.id=$1 AND p.id=$2 AND p.code='upstox' AND d.code='market-data-v3')")
            .bind(source.dataset).bind(source.provider).fetch_one(&db)).await??;
        ensure!(known, "Upstox source is not registered for this provider");
        let keys: Vec<_> = selections
            .iter()
            .map(|selection| Key {
                instrument: selection.instrument,
                listing: Some(selection.listing),
                source,
                field: Field::Quote,
            })
            .collect();
        let grant = DatasetGrant::open(db, scope, &keys, lifetime).await?;
        let mut session = Self::resolve(
            store,
            FeedAuthorization::approved_native(source)?,
            selections,
            max_age,
        )?;
        session.receive_grant = Some(grant);
        Ok(session)
    }

    /// The host supplies separately authorized routes and verified venue windows.
    pub fn resolve(
        store: &CatalogStore,
        auth: FeedAuthorization,
        selections: &[Selection<'_>],
        age: Duration,
    ) -> Result<Self> {
        ensure!(
            (1..=live::MAX_KEYS).contains(&selections.len()),
            "invalid Upstox route count"
        );
        let catalog = store
            .acquire_fresh(age)
            .map_err(|_| m::Fault::StaleCatalog)?;
        let wall = Utc::now();
        let now = Instant::now();
        let mut routes = Vec::with_capacity(selections.len());
        let mut deadline = catalog
            .version()
            .usable_until(age)
            .context("catalogue expired")?;
        for selected in selections {
            ensure!(
                live::cash_key(selected.instrument_key),
                "unsupported Upstox instrument key"
            );
            let (binding, expires) = m::bind_catalog(
                store,
                auth,
                selected.route,
                SubscribeRequest {
                    token: selected.instrument_key,
                    // The broker identifier has no series component. Venue and
                    // listing identity are verified independently of the wire key.
                    series: None,
                    scope: Scope::Segment(selected.segment),
                    market: MarketFilter {
                        venue: Some(selected.venue),
                        segment: Some(selected.segment),
                    },
                },
                age,
            )?;
            ensure!(
                binding.instrument == selected.instrument
                    && binding.listing == Some(selected.listing)
                    && binding.catalog_generation == catalog.generation()
                    && catalog
                        .listing(selected.listing)
                        .is_some_and(|v| v.status == ListingStatus::Active),
                "Upstox mapping disagrees with the approved listing"
            );
            ensure!(
                selected.window.open <= wall && wall < selected.window.close,
                "Upstox trading window unavailable"
            );
            let window_deadline = now
                .checked_add((selected.window.close - wall).to_std()?)
                .context("invalid Upstox trading deadline")?;
            deadline = deadline.min(expires).min(window_deadline);
            routes.push((selected.instrument_key.to_owned(), binding, selected.window));
        }
        Self::new(auth, routes, deadline, now)
    }

    fn new(
        auth: FeedAuthorization,
        routes: Vec<(String, Binding, TradingWindow)>,
        deadline: Instant,
        now: Instant,
    ) -> Result<Self> {
        let binding = routes.first().context("Upstox routes required")?.1;
        let mut state = Self {
            engine: Engine::new(
                auth,
                binding.catalog_generation,
                binding.catalog_version,
                deadline,
                live::CAPABILITIES,
                m::Policy {
                    subscriptions: live::MAX_KEYS,
                    books: 0,
                    // The authenticated Upstox wire can lead the local clock
                    // slightly. Keep its original timestamp and the shared
                    // stale-data limit, with a bounded provider-specific lead.
                    future_skew: Duration::from_secs(2),
                    ..m::Policy::default()
                },
                now,
            )?,
            routes: BTreeMap::new(),
            terms: BTreeMap::new(),
            provider_at: None,
            initialized: false,
            socket: None,
            receive_grant: None,
            full: BTreeSet::new(),
        };
        for (key, binding, window) in routes {
            ensure!(
                window.open < window.close
                    && window.close - window.open <= chrono::TimeDelta::hours(24)
                    && window.kind == crate::analytics::SessionKind::Regular
                    && binding.listing.is_some(),
                "invalid Upstox route window"
            );
            ensure!(
                state.terms.insert(key.clone(), binding.precision).is_none(),
                "duplicate Upstox key"
            );
            let subscription = state.engine.subscribe(state.connection(), binding, now)?;
            state.routes.insert(
                key,
                Route {
                    binding,
                    window,
                    subscription: Some(subscription),
                    previous: None,
                },
            );
        }
        Ok(state)
    }

    pub fn connection(&self) -> Uuid {
        self.engine.connection()
    }

    pub fn reader(&self) -> m::Reader {
        self.engine.reader()
    }

    pub fn bindings(&self) -> impl Iterator<Item = Binding> + '_ {
        self.routes.values().map(|route| route.binding)
    }

    pub fn subscription(&self, key: &str) -> Option<m::Subscription> {
        self.routes.get(key)?.subscription
    }

    pub async fn subscribe(
        &mut self,
        socket: Socket,
        store: &CatalogStore,
        age: Duration,
    ) -> Result<()> {
        self.subscribe_generation(
            socket,
            store
                .acquire_fresh(age)
                .map_err(|_| m::Fault::StaleCatalog)?
                .generation(),
        )
        .await
    }

    async fn subscribe_generation(&mut self, mut socket: Socket, generation: Uuid) -> Result<()> {
        ensure!(
            self.socket.is_none()
                && self.provider_at.is_none()
                && self.engine.health().status == m::ConnectionStatus::Connected,
            "Upstox socket already attached or requires reconnect"
        );
        self.engine.verify_catalog(generation)?;
        let keys: Vec<_> = self
            .routes
            .iter()
            .filter(|(_, r)| r.subscription.is_some())
            .map(|(key, _)| key.as_str())
            .collect();
        if let Err(error) = socket
            .subscription(Uuid::new_v4(), live::Subscription::Add, &keys)
            .await
        {
            self.disconnect();
            return Err(error);
        }
        self.socket = Some(socket);
        Ok(())
    }

    /// The host must supply a continuously checked receive lease for all selected
    /// routes. A rejected credential ends the run so the host can supply a new one.
    pub async fn run_native(
        &mut self,
        store: &CatalogStore,
        max_age: Duration,
        credentials: &HistoricalClient,
        shutdown: impl Future<Output = ()>,
        sink: &mut impl Consumer,
    ) -> Result<()> {
        let grant = self
            .receive_grant
            .clone()
            .context("Upstox native credentials require an approved source")?;
        let available = || {
            if !grant.live(Instant::now()) {
                return None;
            }
            store.acquire_fresh(max_age).ok().map(|c| c.generation())
        };
        self.drive(
            available,
            || async {
                let ticket = credentials.authorize_live().await?;
                Socket::connect(ticket, Duration::from_secs(15))
                    .await
                    .map_err(|_| FetchError::Transport)
            },
            shutdown,
            sink,
            Some(credentials),
        )
        .await
    }

    async fn drive<F>(
        &mut self,
        available: impl Fn() -> Option<Uuid>,
        mut dial: impl FnMut() -> F,
        shutdown: impl Future<Output = ()>,
        sink: &mut impl Consumer,
        snapshots: Option<&HistoricalClient>,
    ) -> Result<()>
    where
        F: Future<Output = Result<Socket, FetchError>>,
    {
        let generation = available().ok_or(m::Fault::AccessDenied)?;
        self.engine.verify_catalog(generation)?;
        let invalid = async {
            loop {
                if available() != Some(generation) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        };
        tokio::pin!(shutdown, invalid);
        let mut retry = m::Reconnect::new(
            Duration::from_secs(2),
            Duration::from_secs(25),
            Uuid::new_v4().as_u128() as u64,
        )?;
        let mut attempts = 0;
        let result = loop {
            if available() != Some(generation) {
                break Err(m::Fault::AccessDenied.into());
            }
            if let Err(error) = self.reset(generation, Instant::now()) {
                break Err(error);
            }
            let connected = Instant::now();
            let connect = tokio::select! {
                biased;
                _ = &mut shutdown => break Ok(()),
                _ = &mut invalid => break Err(m::Fault::AccessDenied.into()),
                result = dial() => result,
            };
            let (error, cooldown) = match connect {
                Ok(socket) => {
                    if available() != Some(generation) {
                        socket.close().await;
                        break Err(m::Fault::AccessDenied.into());
                    }
                    let attached = tokio::select! {
                        biased;
                        _ = &mut shutdown => break Ok(()),
                        _ = &mut invalid => break Err(m::Fault::AccessDenied.into()),
                        result = self.subscribe_generation(socket, generation) => result,
                    };
                    let delivery = async {
                        if let Err(error) = attached {
                            return error;
                        }
                        let initial_deadline =
                            tokio::time::Instant::now() + Duration::from_secs(15);
                        while !self.initialized {
                            match tokio::time::timeout_at(
                                initial_deadline,
                                self.receive_checked(&available, sink),
                            )
                            .await
                            {
                                Ok(Ok(_)) => (),
                                Ok(Err(error)) => return error,
                                Err(_) => {
                                    return anyhow::anyhow!("Upstox initial snapshot timed out");
                                }
                            }
                        }
                        let mut demand_check = tokio::time::interval(Duration::from_secs(1));
                        let mut next_recovery = Instant::now();
                        let mut pending = FuturesUnordered::new();
                        let mut requested = BTreeSet::new();
                        loop {
                            let result = tokio::select! {
                                _ = demand_check.tick() => {
                                    sink.advance_candles(Utc::now(), Instant::now());
                                    if let Err(error) = self.update_demand(sink).await { return error; }
                                    if let Some(client) = snapshots.filter(|_| pending.is_empty() && Instant::now() >= next_recovery) {
                                        let missing: BTreeMap<_, _> = self.full.difference(&requested).map(|key| (key.clone(), self.terms[key])).collect();
                                        if !missing.is_empty() {
                                            pending.push(async move {
                                                let minute = client.quote_bars(SnapshotPeriod::Minute, &missing).await;
                                                tokio::time::sleep(Duration::from_millis(250)).await;
                                                let day = if minute.is_ok() { client.quote_bars(SnapshotPeriod::Day, &missing).await.ok() } else { None };
                                                (minute, day)
                                            });
                                            next_recovery = Instant::now() + Duration::from_secs(30);
                                        }
                                    }
                                    Ok(())
                                },
                                Some((minute, day)) = pending.next(), if !pending.is_empty() => {
                                    if available() != Some(generation) { return m::Fault::AccessDenied.into(); }
                                    if let Err(FetchError::Cooldown(delay)) = &minute {
                                        next_recovery = next_recovery.max(Instant::now() + *delay);
                                    }
                                    if let (Ok(minutes), Some(days)) = (&minute, &day) {
                                        requested.extend(minutes.keys().filter(|key| days.contains_key(*key)).cloned());
                                    }
                                    let utc = Utc::now();
                                    let now = Instant::now();
                                    for result in minute.ok().into_iter().chain(day) {
                                        for (key, snapshot) in result {
                                            if !self.full.contains(&key) { continue; }
                                            let Some(route) = self.routes.get(&key) else { continue; };
                                            if utc < route.window.open || utc >= route.window.close { continue; }
                                            let times = m::Times { exchange: None, provider: Some(utc), received_utc: utc, received: now, normalized: now };
                                            for bar in [snapshot.previous, snapshot.current].into_iter().flatten() {
                                                sink.recover_bar_image(route.binding, bar, times);
                                            }
                                        }
                                    }
                                    Ok(())
                                },
                                result = self.receive_checked(&available, sink) => result.map(|_| ()),
                            };
                            if let Err(error) = result {
                                return error;
                            }
                        }
                    };
                    let error = tokio::select! {
                        biased;
                        _ = &mut shutdown => break Ok(()),
                        _ = &mut invalid => break Err(m::Fault::AccessDenied.into()),
                        result = delivery => result,
                    };
                    if self.initialized && connected.elapsed() >= Duration::from_secs(30) {
                        attempts = 0;
                        retry.reset();
                    }
                    (error, Duration::ZERO)
                }
                Err(FetchError::Cooldown(delay)) => (FetchError::Cooldown(delay).into(), delay),
                Err(FetchError::Busy) => (FetchError::Busy.into(), Duration::from_secs(1)),
                Err(FetchError::QuotaUnavailable) => {
                    (FetchError::QuotaUnavailable.into(), Duration::from_secs(5))
                }
                Err(error @ (FetchError::Transport | FetchError::RequestTransport { .. })) => {
                    (error.into(), Duration::ZERO)
                }
                Err(FetchError::Response(status)) if status.is_server_error() => {
                    (FetchError::Response(status).into(), Duration::ZERO)
                }
                Err(error) => break Err(error.into()),
            };
            self.disconnect();
            sink.upstream_gap();
            attempts += 1;
            if attempts >= 6 {
                break Err(error);
            }
            let delay = retry.next_delay().max(cooldown);
            tokio::select! {
                biased;
                _ = &mut shutdown => break Ok(()),
                _ = &mut invalid => break Err(m::Fault::AccessDenied.into()),
                _ = tokio::time::sleep(delay) => {}
            }
        };
        sink.advance_candles(Utc::now(), Instant::now());
        let socket = self.socket.take();
        self.disconnect();
        sink.upstream_gap();
        if let Some(socket) = socket {
            socket.close().await;
        }
        result
    }

    pub async fn unsubscribe(&mut self, key: &str) -> Result<()> {
        let socket = self.socket.as_mut().context("Upstox socket unavailable")?;
        let route = self
            .routes
            .get_mut(key)
            .context("unknown Upstox subscription")?;
        let subscription = route
            .subscription
            .take()
            .context("Upstox subscription already withdrawn")?;
        self.engine.unsubscribe(subscription)?;
        self.full.remove(key);
        if let Err(error) = socket
            .subscription(Uuid::new_v4(), live::Subscription::Remove, &[key])
            .await
        {
            self.disconnect();
            return Err(error);
        }
        Ok(())
    }

    pub fn disconnect(&mut self) {
        self.engine.disconnect();
        self.socket = None;
    }

    async fn update_demand(&mut self, sink: &impl Consumer) -> Result<()> {
        // The reviewed host itself retains a lightweight quote subscription
        // per admitted listing. Authorized downstream chart readers share one
        // full-mode promotion per key. Stay below the mixed-mode provider caps.
        let desired = self
            .routes
            .iter()
            .filter(|(_, route)| {
                route.subscription.is_some() && sink.needs_bar_images(route.binding)
            })
            .map(|(key, _)| key.clone())
            .take(live::MIXED_FULL_LIMIT)
            .collect::<BTreeSet<_>>();
        let socket = self.socket.as_mut().context("Upstox socket unavailable")?;
        for (operation, keys) in [
            (
                live::Subscription::Demote,
                self.full
                    .difference(&desired)
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
            ),
            (
                live::Subscription::Promote,
                desired.difference(&self.full).map(String::as_str).collect(),
            ),
        ] {
            if !keys.is_empty() {
                socket
                    .subscription(Uuid::new_v4(), operation, &keys)
                    .await?;
            }
        }
        self.full = desired;
        Ok(())
    }

    /// Call after a fresh socket handshake and before sending subscriptions.
    pub fn reconnect(&mut self, store: &CatalogStore, age: Duration) -> Result<()> {
        self.disconnect();
        let generation = store
            .acquire_fresh(age)
            .map_err(|_| m::Fault::StaleCatalog)?
            .generation();
        self.reset(generation, Instant::now())
    }

    fn reset(&mut self, generation: Uuid, now: Instant) -> Result<()> {
        self.disconnect();
        self.engine.verify_catalog(generation)?;
        let connection = self.engine.reconnect(now)?;
        self.provider_at = None;
        self.initialized = false;
        self.full.clear();
        for route in self.routes.values_mut() {
            route.previous = None;
            if route.subscription.is_some() {
                route.subscription = Some(self.engine.subscribe(connection, route.binding, now)?);
            }
        }
        Ok(())
    }

    pub async fn receive(
        &mut self,
        store: &CatalogStore,
        age: Duration,
        sink: &mut impl Consumer,
    ) -> Result<usize> {
        self.receive_checked(
            || {
                store
                    .acquire_fresh(age)
                    .ok()
                    .map(|catalog| catalog.generation())
            },
            sink,
        )
        .await
    }

    async fn receive_checked(
        &mut self,
        generation: impl Fn() -> Option<Uuid>,
        sink: &mut impl Consumer,
    ) -> Result<usize> {
        let result = self.receive_inner(generation, sink).await;
        if result.is_err() {
            self.disconnect();
        }
        result
    }

    async fn receive_inner(
        &mut self,
        generation: impl Fn() -> Option<Uuid>,
        sink: &mut impl Consumer,
    ) -> Result<usize> {
        self.engine
            .verify_catalog(generation().ok_or(m::Fault::StaleCatalog)?)?;
        let connection = self.connection();
        let socket = self.socket.as_mut().context("Upstox socket unavailable")?;
        let event = socket.receive(&self.terms).await?;
        self.engine
            .verify_catalog(generation().ok_or(m::Fault::StaleCatalog)?)?;
        self.apply(connection, event, sink)
    }

    fn apply(
        &mut self,
        connection: Uuid,
        event: SocketEvent,
        sink: &mut impl Consumer,
    ) -> Result<usize> {
        ensure!(connection == self.connection(), "stale Upstox socket epoch");
        let SocketEvent::Data {
            frame,
            received_at,
            received,
        } = event
        else {
            match event {
                SocketEvent::Heartbeat => self.engine.heartbeat(connection, Instant::now())?,
                SocketEvent::Closed => anyhow::bail!("Upstox socket closed"),
                SocketEvent::Data { .. } => unreachable!(),
            }
            return Ok(0);
        };
        self.engine.heartbeat(connection, received)?;
        let (initial, provider_at, rows) = match frame {
            Frame::MarketInfo { provider_at, cash } => {
                ensure!(
                    self.provider_at.is_none(),
                    "unexpected Upstox market prelude"
                );
                if self.receive_grant.is_some() {
                    ensure!(
                        self.routes
                            .iter()
                            .filter(|(_, route)| route.subscription.is_some())
                            .all(|(key, _)| cash.normal_open(key)),
                        "Upstox regular trading segment is closed or absent from market prelude"
                    );
                    self.engine
                        .market_status(connection, m::TradingStatus::Open, received)?;
                }
                self.provider_at = Some(provider_at);
                return Ok(0);
            }
            Frame::Quotes {
                initial,
                provider_at,
                rows,
            } => (initial, provider_at, rows),
        };
        ensure!(
            self.provider_at.is_some_and(|prior| provider_at >= prior)
                && (self.initialized || initial),
            "Upstox source time moved backward or snapshot sequence was invalid"
        );
        if !self.initialized {
            ensure!(
                self.routes
                    .iter()
                    .filter(|(_, r)| r.subscription.is_some())
                    .all(|(key, _)| rows.contains_key(key)),
                "incomplete Upstox initial snapshot"
            );
        }
        let mut applied = 0;
        for (key, quote) in rows {
            let route = self
                .routes
                .get_mut(&key)
                .context("unresolved Upstox route")?;
            let Some(subscription) = route.subscription else {
                continue;
            };
            if quote.auction {
                // The LTPC wrapper declares an auction. Its indicative price
                // and whole-day images must not leak into a regular candle.
                continue;
            }
            ensure!(
                route.window.open <= provider_at && provider_at < route.window.close,
                "Upstox observation outside verified trading window"
            );
            if let Some((previous_time, previous_quote)) = &route.previous {
                if *previous_time == provider_at && previous_quote == &quote {
                    continue;
                }
                if quote.last_trade_at < previous_quote.last_trade_at {
                    // A delayed trade must not replace the last traded price.
                    // Its timestamped OHLC images can still revise older intervals.
                    for &bar in &quote.bars {
                        if !sink.bar_image(
                            route.binding,
                            bar,
                            m::Times {
                                exchange: None,
                                provider: Some(provider_at),
                                received_utc: received_at,
                                received,
                                normalized: Instant::now(),
                            },
                        ) {
                            anyhow::bail!("Upstox candle delivery failed");
                        }
                    }
                    continue;
                }
            }
            let times = m::Times {
                exchange: None,
                provider: Some(provider_at),
                received_utc: received_at,
                received,
                normalized: Instant::now(),
            };
            for &bar in &quote.bars {
                if !sink.bar_image(route.binding, bar, times) {
                    anyhow::bail!("Upstox candle delivery failed");
                }
            }
            self.engine
                .apply(
                    m::Event {
                        subscription,
                        sequence: None,
                        trading_date: route.window.date,
                        times,
                        observation: quote.observation(),
                    },
                    sink,
                )
                .with_context(|| {
                    format!(
                        "Upstox quote rejected for reviewed window, provider_clock_lead_ms={}",
                        (provider_at - received_at).num_milliseconds()
                    )
                })?;
            route.previous = Some((provider_at, quote));
            applied += 1;
        }
        self.provider_at = Some(provider_at);
        self.initialized = true;
        Ok(applied)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analytics::SessionKind;
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    #[tokio::test]
    async fn chart_demand_promotes_once_and_demotes_on_the_same_connection() {
        struct Demand(bool);
        impl Consumer for Demand {
            fn consume(&mut self, _: Binding, _: &m::Event<'_>, _: Instant) -> bool {
                true
            }
            fn needs_bar_images(&self, _: Binding) -> bool {
                self.0
            }
        }
        let now = Instant::now();
        let at = Utc::now();
        let generation = Uuid::new_v4();
        let key = "NSE_EQ|INE999A01015";
        let binding = m::synthetic::binding(0, generation, 1);
        let auth = FeedAuthorization::synthetic(binding.source).unwrap();
        let window = TradingWindow {
            id: 1,
            volume_session: 1,
            date: at.date_naive(),
            kind: SessionKind::Regular,
            open: at - chrono::TimeDelta::minutes(1),
            close: at + chrono::TimeDelta::minutes(1),
        };
        let mut session = Session::new(
            auth,
            vec![(key.into(), binding, window)],
            now + Duration::from_secs(5),
            now,
        )
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/", listener.local_addr().unwrap());
        let peer = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
            for (method, mode) in [
                ("sub", "ltpc"),
                ("change_mode", "full"),
                ("change_mode", "ltpc"),
            ] {
                let Message::Binary(bytes) = socket.next().await.unwrap().unwrap() else {
                    panic!("binary command")
                };
                let command: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(command["method"], method);
                assert_eq!(command["data"]["mode"], mode);
                assert_eq!(command["data"]["instrumentKeys"], serde_json::json!([key]));
            }
        });
        session
            .subscribe_generation(
                Socket::dial(&url, Duration::from_secs(2)).await.unwrap(),
                generation,
            )
            .await
            .unwrap();
        session.update_demand(&Demand(true)).await.unwrap();
        session.update_demand(&Demand(true)).await.unwrap();
        session.update_demand(&Demand(false)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), peer)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn supervisor_reconnects_then_fences_withdrawal_and_rejected_credentials() {
        use std::cell::Cell;
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        let at = Utc::now();
        let now = Instant::now();
        let generation = Uuid::new_v4();
        let binding = m::synthetic::binding(0, generation, 1);
        let auth = FeedAuthorization::synthetic(binding.source).unwrap();
        let key = "NSE_EQ|INE999A01015";
        let window = TradingWindow {
            id: 1,
            volume_session: 1,
            date: at.date_naive(),
            kind: SessionKind::Regular,
            open: at - chrono::TimeDelta::minutes(1),
            close: at + chrono::TimeDelta::minutes(1),
        };
        let mut lane = Session::new(
            auth,
            vec![(key.to_owned(), binding, window)],
            now + Duration::from_secs(15),
            now,
        )
        .unwrap();
        let before = lane.connection();
        let mut sink = m::NoConsumer;
        let calls = Cell::new(0);
        let unauthorized = || {
            calls.set(calls.get() + 1);
            std::future::ready(Err(FetchError::Response(reqwest::StatusCode::UNAUTHORIZED)))
        };
        assert!(
            lane.drive(
                || None,
                unauthorized,
                std::future::pending(),
                &mut sink,
                None
            )
            .await
            .is_err()
        );
        assert_eq!(calls.get(), 0);
        assert!(
            lane.drive(
                || Some(generation),
                unauthorized,
                std::future::pending(),
                &mut sink,
                None,
            )
            .await
            .is_err()
        );
        assert_eq!(calls.get(), 1);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/", listener.local_addr().unwrap());
        let allowed = Arc::new(AtomicBool::new(true));
        let permission = allowed.clone();
        let peer = tokio::spawn(async move {
            let mut prior = None;
            for index in 0..2 {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut websocket = tokio_tungstenite::accept_async(tcp).await.unwrap();
                let Message::Binary(bytes) = websocket.next().await.unwrap().unwrap() else {
                    panic!("binary subscription")
                };
                let command: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(command["data"]["instrumentKeys"], serde_json::json!([key]));
                let guid = command["guid"].as_str().unwrap().to_owned();
                assert_ne!(prior.replace(guid.clone()), Some(guid));
                if index == 0 {
                    websocket.send(Message::Close(None)).await.unwrap();
                } else {
                    permission.store(false, Ordering::Release);
                    assert_eq!(
                        websocket.next().await.unwrap().unwrap(),
                        Message::Close(None)
                    );
                }
            }
        });
        let result = tokio::time::timeout(
            Duration::from_secs(8),
            lane.drive(
                || allowed.load(Ordering::Acquire).then_some(generation),
                || async {
                    Socket::dial(&url, Duration::from_secs(4))
                        .await
                        .map_err(|_| FetchError::Transport)
                },
                std::future::pending(),
                &mut sink,
                None,
            ),
        )
        .await
        .unwrap();
        assert!(matches!(
            result.unwrap_err().downcast_ref::<m::Fault>(),
            Some(m::Fault::AccessDenied)
        ));
        assert_ne!(lane.connection(), before);
        assert_eq!(
            lane.engine.health().status,
            m::ConnectionStatus::Disconnected
        );
        tokio::time::timeout(Duration::from_secs(2), peer)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn quote_images_use_existing_engine_and_require_new_snapshot_after_disconnect() {
        let at = Utc::now();
        let now = Instant::now();
        let generation = Uuid::new_v4();
        let binding = m::synthetic::binding(0, generation, 1);
        let auth = FeedAuthorization::synthetic(binding.source).unwrap();
        let key = "NSE_EQ|INE999A01015";
        let window = TradingWindow {
            id: 1,
            volume_session: 1,
            date: at.date_naive(),
            kind: SessionKind::Regular,
            open: at - chrono::TimeDelta::minutes(1),
            close: at + chrono::TimeDelta::minutes(1),
        };
        let mut lane = Session::new(
            auth,
            vec![(key.to_owned(), binding, window)],
            now + Duration::from_secs(5),
            now,
        )
        .unwrap();
        let reader = lane.reader();
        let old = lane.subscription(key).unwrap();
        let mut sink = m::NoConsumer;
        let image = |initial, provider_at, last| Frame::Quotes {
            initial,
            provider_at,
            rows: BTreeMap::from([(
                key.to_owned(),
                Quote {
                    last,
                    last_trade_at: provider_at - chrono::TimeDelta::milliseconds(50),
                    previous_close: Some(12345),
                    auction: false,
                    bars: Vec::new(),
                },
            )]),
        };
        let data = |frame| SocketEvent::Data {
            frame,
            received_at: Utc::now(),
            received: Instant::now(),
        };
        let first = lane.connection();
        assert!(
            lane.apply(first, data(image(false, at, 12505)), &mut sink)
                .is_err()
        );
        assert_eq!(
            lane.apply(
                first,
                data(Frame::MarketInfo {
                    provider_at: at,
                    cash: live::CashMarkets::default()
                }),
                &mut sink
            )
            .unwrap(),
            0
        );
        assert_eq!(
            lane.apply(first, data(image(true, at, 12505)), &mut sink)
                .unwrap(),
            1
        );
        assert_eq!(
            lane.apply(first, data(image(false, at, 12505)), &mut sink)
                .unwrap(),
            0
        );
        assert!(
            lane.apply(
                first,
                data(image(false, at - chrono::TimeDelta::seconds(1), 12510)),
                &mut sink
            )
            .is_err()
        );
        let timed = |lead| SocketEvent::Data {
            frame: image(false, at + chrono::TimeDelta::milliseconds(lead), 12505),
            received_at: at,
            received: Instant::now(),
        };
        assert_eq!(lane.apply(first, timed(1193), &mut sink).unwrap(), 1);
        assert!(
            lane.apply(first, timed(2001), &mut sink)
                .unwrap_err()
                .is::<m::Fault>()
        );
        let current = reader.quote(old, Instant::now()).unwrap();
        assert_eq!(current.last_price, Some(12505));
        assert_eq!(current.statistics.previous_close, Some(12345));
        assert_eq!(current.volume, None);
        lane.disconnect();
        assert_eq!(
            reader.quote(old, Instant::now()).unwrap().freshness,
            m::Freshness::Stale
        );
        lane.reset(generation, Instant::now()).unwrap();
        let resumed = lane.connection();
        let new = lane.subscription(key).unwrap();
        assert_ne!(first, resumed);
        assert!(reader.quote(old, Instant::now()).is_none());
        assert!(
            lane.apply(first, data(image(false, at, 12505)), &mut sink)
                .is_err()
        );
        assert!(
            lane.apply(resumed, data(image(false, at, 12505)), &mut sink)
                .is_err()
        );
        lane.apply(
            resumed,
            data(Frame::MarketInfo {
                provider_at: at,
                cash: live::CashMarkets::default(),
            }),
            &mut sink,
        )
        .unwrap();
        lane.apply(resumed, data(image(true, at, 12510)), &mut sink)
            .unwrap();
        assert_eq!(
            reader.quote(new, Instant::now()).unwrap().last_price,
            Some(12510)
        );
        assert!(lane.reset(Uuid::new_v4(), Instant::now()).is_err());
        assert_eq!(
            reader.quote(new, Instant::now()).unwrap().freshness,
            m::Freshness::Stale
        );
    }
}
