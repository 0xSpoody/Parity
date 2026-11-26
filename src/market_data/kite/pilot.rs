use super::transport::{Credentials, Result};
use super::{FeedError, Lane, Mode, Route, Selection, Socket, SocketEvent, TextControl};
use crate::{
    market_data::{FeedAuthorization, NoConsumer, Reconnect, Source},
    runtime::{CatalogStore, Limits},
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use sqlx::{
    Connection as _, PgConnection,
    postgres::{PgConnectOptions, PgSslMode},
};
use std::{
    collections::HashSet,
    io::Read,
    path::Path,
    time::{Duration, Instant},
};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use uuid::Uuid;

const DB_TIMEOUT: Duration = Duration::from_secs(12);
const MAX_AGE: Duration = Duration::from_secs(90);
const MAX_TRIES: u32 = 4;
const MAX_CONFIG_BYTES: u64 = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PilotConfig {
    version: u32,
    provider: Uuid,
    dataset: Uuid,
    authorization: Authorization,
    #[serde(default = "default_connect_seconds")]
    connect_timeout_seconds: u64,
    routes: Vec<Route>,
    instruments: Vec<Selection>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Authorization {
    approval_reference: String,
    approved_for_internal_ephemeral_market_data: bool,
    expires_at: DateTime<Utc>,
}

fn default_connect_seconds() -> u64 {
    12
}

impl PilotConfig {
    pub fn read(path: &Path) -> Result<Self> {
        let mut data = Vec::new();
        std::fs::File::open(path)
            .map_err(|_| FeedError::RuntimeInput)?
            .take(MAX_CONFIG_BYTES + 1)
            .read_to_end(&mut data)
            .map_err(|_| FeedError::RuntimeInput)?;
        if data.len() > MAX_CONFIG_BYTES as usize {
            return Err(FeedError::Limit);
        }
        serde_json::from_slice(&data).map_err(|_| FeedError::RuntimeInput)
    }

    fn authorize(&self) -> Result<FeedAuthorization> {
        self.check_window(Utc::now())?;
        if self.version != 1
            || !(10..=25).contains(&self.instruments.len())
            || self.routes.is_empty()
            || self.routes.len() > self.instruments.len()
            || !(2..=30).contains(&self.connect_timeout_seconds)
        {
            return Err(FeedError::Limit);
        }
        let mut unique = HashSet::new();
        for instrument in &self.instruments {
            let route = self
                .routes
                .get(instrument.route)
                .ok_or(FeedError::RuntimeInput)?;
            if instrument.token == 0
                || !unique.insert(instrument.token)
                || instrument.instrument.is_nil()
                || route.namespace.is_nil()
                || route.capability.is_nil()
            {
                return Err(FeedError::RuntimeInput);
            }
        }
        FeedAuthorization::approved_native(Source {
            provider: self.provider,
            dataset: self.dataset,
            stream: 1,
        })
        .map_err(|_| FeedError::Permission)
    }

    fn check_window(&self, now: DateTime<Utc>) -> Result<()> {
        let approval = &self.authorization;
        if approval.approval_reference.trim().is_empty()
            || approval.approval_reference.len() > 128
            || !approval.approved_for_internal_ephemeral_market_data
            || approval.expires_at <= now
            || self.routes.iter().any(|route| {
                !route.window.contains(now)
                    || route.window.closes - route.window.opens > chrono::TimeDelta::hours(24)
            })
        {
            return Err(FeedError::Permission);
        }
        Ok(())
    }

    fn resolve(&self, store: &CatalogStore, auth: FeedAuthorization) -> Result<Lane> {
        let now = Instant::now();
        let mut lane = None::<Lane>;
        for selection in &self.instruments {
            let route = &self.routes[selection.route];
            let (binding, expires) = selection
                .resolve(store, auth, route, MAX_AGE)
                .map_err(|_| FeedError::Catalog)?;
            if lane.is_none() {
                lane =
                    Some(Lane::new(auth, binding, expires, now).map_err(|_| FeedError::Catalog)?);
            }
            lane.as_mut()
                .expect("validated pilot instruments")
                .add(selection.token, binding, selection.mode, route.window, now)
                .map_err(|_| FeedError::Catalog)?;
        }
        lane.ok_or(FeedError::Catalog)
    }

    async fn check_grant(&self, db: &mut PgConnection) -> Result<()> {
        let allowed = timeout(
            DB_TIMEOUT,
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (
                 SELECT 1 FROM source.dataset d
                 JOIN source.dataset_permission p ON p.dataset_id=d.id
                 WHERE d.id=$1 AND d.provider_id=$2
                   AND p.use_code='stream' AND p.scope_code='internal'
                   AND p.decision='allow' AND p.terms_ref=$3
                   AND upper_inf(p.recorded_during)
                   AND p.effective_during @> statement_timestamp()
                   AND (upper_inf(p.effective_during) OR upper(p.effective_during) >= $4)
             )",
            )
            .bind(self.dataset)
            .bind(self.provider)
            .bind(&self.authorization.approval_reference)
            .bind(self.authorization.expires_at)
            .fetch_one(db),
        )
        .await
        .map_err(|_| FeedError::Permission)?
        .map_err(|_| FeedError::Permission)?;
        if allowed {
            Ok(())
        } else {
            Err(FeedError::Permission)
        }
    }
}

pub async fn run_pilot(config: PilotConfig, duration: Duration) -> Result<()> {
    if std::env::var("PARITY_KITE_LIVE").ok().as_deref() != Some("1") {
        return Err(FeedError::Permission);
    }
    if duration.is_zero() || duration > Duration::from_secs(300) {
        return Err(FeedError::Limit);
    }
    let auth = config.authorize()?;
    let credentials = Credentials::from_runtime()?;
    let database = std::env::var("PARITY_KITE_CATALOG_URL").map_err(|_| FeedError::RuntimeInput)?;
    let db_options = catalog_options(&database)?;
    drop(database);
    let routes = config
        .routes
        .iter()
        .map(|route| route.provider_route(config.provider))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let store = CatalogStore::new(Limits::default(), routes);
    let mut db = timeout(DB_TIMEOUT, PgConnection::connect_with(&db_options))
        .await
        .map_err(|_| FeedError::Catalog)?
        .map_err(|_| FeedError::Catalog)?;
    drop(db_options);
    let finish = tokio::time::Instant::now() + duration;
    let mut retry = Reconnect::new(
        Duration::from_secs(2),
        Duration::from_secs(25),
        Uuid::new_v4().as_u128() as u64,
    )
    .map_err(|_| FeedError::RuntimeInput)?;
    let cancel = tokio::signal::ctrl_c();
    tokio::pin!(cancel);
    for attempt in 1..=MAX_TRIES {
        config.check_window(Utc::now())?;
        let prepared = async {
            config.check_grant(&mut db).await?;
            timeout(DB_TIMEOUT, store.refresh(&mut db))
                .await
                .map_err(|_| FeedError::Catalog)?
                .map_err(|_| FeedError::Catalog)?;
            let started = Instant::now();
            let lane = config.resolve(&store, auth)?;
            let binding_us = started.elapsed().as_micros();
            config.check_window(Utc::now())?;
            config.check_grant(&mut db).await?;
            let connected_at = Instant::now();
            let mut socket = Socket::native(
                &credentials,
                Duration::from_secs(config.connect_timeout_seconds),
            )
            .await?;
            println!(
                "{}",
                serde_json::json!({"connection":"open","authentication":"websocket_upgraded",
                "attempt":attempt,"establish_us":connected_at.elapsed().as_micros(),"binding_total_us":binding_us})
            );
            let tokens = config
                .instruments
                .iter()
                .map(|s| s.token)
                .collect::<Vec<_>>();
            socket.subscribe(&tokens).await?;
            for mode in [Mode::Ltp, Mode::Quote, Mode::Full] {
                let tokens = config
                    .instruments
                    .iter()
                    .filter(|s| s.mode == mode)
                    .map(|s| s.token)
                    .collect::<Vec<_>>();
                if !tokens.is_empty() {
                    socket.set_mode(mode, &tokens).await?;
                }
            }
            Ok::<_, FeedError>((socket, lane))
        };
        let result = tokio::select! {
            _ = &mut cancel => return Ok(()),
            _ = tokio::time::sleep_until(finish) => return Err(FeedError::Timeout),
            value = prepared => value,
        };
        let failure = match result {
            Ok((mut socket, mut lane)) => {
                let end = tokio::select! {
                    _ = &mut cancel => Ok(()),
                    _ = tokio::time::sleep_until(finish) => if lane.diagnostics().applied > 0 { Ok(()) } else { Err(FeedError::Timeout) },
                    outcome = receive(&mut socket, &mut lane, &config, &store, &mut db, attempt) => outcome,
                };
                lane.stop();
                report(&lane, attempt, "closed");
                socket.close().await;
                match end {
                    Ok(()) => return Ok(()),
                    Err(error) => error,
                }
            }
            Err(error) => error,
        };
        eprintln!(
            "{}",
            serde_json::json!({"connection":"closed","reason":failure,"attempt":attempt})
        );
        if attempt == MAX_TRIES
            || matches!(
                failure,
                FeedError::Permission
                    | FeedError::Authentication
                    | FeedError::RateLimited
                    | FeedError::ProviderError
                    | FeedError::Protocol
                    | FeedError::Catalog
            )
        {
            return Err(failure);
        }
        tokio::select! {
            _ = &mut cancel => return Ok(()),
            _ = tokio::time::sleep_until(finish) => return Err(failure),
            _ = sleep(retry.next_delay()) => (),
        }
    }
    Err(FeedError::Disconnected)
}

fn catalog_options(database: &str) -> Result<PgConnectOptions> {
    let options: PgConnectOptions = database.parse().map_err(|_| FeedError::RuntimeInput)?;
    let local = options.get_socket().is_some()
        || options
            .get_host()
            .parse::<std::net::IpAddr>()
            .is_ok_and(|host| host.is_loopback());
    if !local && !matches!(options.get_ssl_mode(), PgSslMode::VerifyFull) {
        return Err(FeedError::Permission);
    }
    Ok(options.options([("default_transaction_read_only", "on")]))
}

async fn receive(
    socket: &mut Socket,
    lane: &mut Lane,
    config: &PilotConfig,
    store: &CatalogStore,
    db: &mut PgConnection,
    attempt: u32,
) -> Result<()> {
    let mut watch = interval(Duration::from_secs(1));
    watch.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut seconds = 0u32;
    let mut sink = NoConsumer;
    let mut next_catalog_check = Instant::now();
    let mut timings: [Vec<u64>; 4] = std::array::from_fn(|_| Vec::with_capacity(4096));
    loop {
        tokio::select! {
            _ = watch.tick() => {
                config.check_window(Utc::now())?;
                let now = Instant::now();
                if lane.poll_timeout(now) { return Err(FeedError::Timeout); }
                let catalog = store.acquire_fresh(MAX_AGE).map_err(|_| FeedError::Disconnected)?;
                let version = catalog.version();
                let generation = catalog.generation();
                drop(catalog);
                if lane.verify_catalog(generation).is_err() { return Err(FeedError::Disconnected); }
                if now >= next_catalog_check {
                    config.check_grant(db).await?;
                    let committed: i64 = timeout(Duration::from_secs(2), sqlx::query_scalar("SELECT ops.catalog_version()").fetch_one(&mut *db))
                        .await.map_err(|_| FeedError::Catalog)?.map_err(|_| FeedError::Catalog)?;
                    if committed != version.publication { return Err(FeedError::Disconnected); }
                    next_catalog_check = now + Duration::from_secs(5);
                }
                seconds += 1;
                if seconds.is_multiple_of(5) {
                    report(lane, attempt, "open");
                    let [normalize, reception, frame, sizes] = &mut timings;
                    println!("{}", serde_json::json!({"sample_latency_us": {
                        "normalize":distribution(normalize,1000.0), "reception_to_apply":distribution(reception,1000.0),
                        "frame_processing":distribution(frame,1000.0)
                    }, "sample_message_bytes":distribution(sizes,1.0)}));
                }
            }
            frame = socket.receive() => match frame? {
                SocketEvent::Binary { bytes, utc, received } => {
                    config.check_window(utc)?;
                    let sampled = lane.diagnostics().frames.is_multiple_of(16);
                    let [normalize, reception, frame, sizes] = &mut timings;
                    let dispatch = Instant::now();
                    lane.receive(lane.connection(), &bytes, utc, received, &mut sink, |timing| {
                        if sampled && normalize.len() < 4096 {
                            normalize.push(timing.normalize.as_nanos() as u64);
                            reception.push(timing.reception_to_apply.as_nanos() as u64);
                        }
                    }).map_err(|error| if error == crate::market_data::Fault::StaleCatalog {
                        FeedError::Disconnected
                    } else { FeedError::Protocol })?;
                    if sampled && frame.len() < 4096 {
                        frame.push(dispatch.elapsed().as_nanos() as u64);
                        sizes.push(bytes.len() as u64);
                    }
                }
                SocketEvent::Heartbeat => lane.heartbeat(Instant::now()).map_err(|_| FeedError::Disconnected)?,
                SocketEvent::Text(TextControl::ProviderError) => return Err(FeedError::ProviderError),
                SocketEvent::Text(_) => (),
                SocketEvent::Closed => return Err(FeedError::Disconnected),
            }
        }
    }
}

fn distribution(samples: &mut Vec<u64>, divisor: f64) -> serde_json::Value {
    samples.sort_unstable();
    let n = samples.len();
    let at = |p: usize| {
        samples
            .get((n * p).div_ceil(100).saturating_sub(1))
            .map(|value| *value as f64 / divisor)
    };
    let value =
        serde_json::json!({"samples":n,"p50":at(50),"p95":at(95),"p99":at(99),"max":at(100)});
    samples.clear();
    value
}

fn report(lane: &Lane, attempt: u32, status: &str) {
    let health = lane.reader().health();
    println!(
        "{}",
        serde_json::json!({"connection":status,"connection_generation":health.connection,
        "catalog_version":health.catalog_version,"attempt":attempt,"subscriptions":health.subscriptions,
        "awaiting_first_image":lane.pending(),"stale":lane.stale(Instant::now()),
        "queue_capacity":0,"diagnostics":lane.diagnostics()})
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_catalog_requires_verified_tls_and_starts_read_only() {
        assert!(matches!(
            catalog_options("postgres://catalog.example.invalid/database?sslmode=require"),
            Err(FeedError::Permission)
        ));
        for url in [
            "postgres://catalog.example.invalid/database?sslmode=verify-full",
            "postgres://127.0.0.1/database?sslmode=disable",
        ] {
            assert!(
                catalog_options(url)
                    .unwrap()
                    .get_options()
                    .unwrap()
                    .contains("default_transaction_read_only=on")
            );
        }
    }
}
