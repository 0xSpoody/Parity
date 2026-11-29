//! Narrow loopback-only discovery and market presentation fixture.
use std::{
    collections::HashMap,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path as Param, Query, Request, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::Utc;
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use parity_db::{assets, gateway as g, identity, market_data as m, runtime as r};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection, migrate::Migrator, postgres::PgConnectOptions};
use subtle::ConstantTimeEq;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinSet,
    time::timeout,
};
use uuid::Uuid;
use zeroize::Zeroizing;

#[path = "mobile_chart.rs"]
mod chart;
#[path = "mobile_execution.rs"]
mod execution;
#[path = "mobile_portfolio.rs"]
mod portfolio;

const LIFE: Duration = Duration::from_secs(3600);
const SEARCH_CURSOR_LIMIT: usize = 128;

#[derive(clap::Args)]
pub struct Args {
    #[arg(long)]
    cert: PathBuf,
    #[arg(long)]
    key: PathBuf,
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(10..=1000))]
    rate: u32,
    #[arg(long, default_value_t = 120, value_parser = clap::value_parser!(u32).range(20..=900))]
    seconds: u32,
}

#[derive(clap::Args)]
pub struct IdentityArgs {
    #[command(flatten)]
    identity: super::identity::Args,
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(10..=1000))]
    rate: u32,
    #[arg(long, default_value_t = 120, value_parser = clap::value_parser!(u32).range(20..=900))]
    seconds: u32,
}

enum Authorization {
    Fixture([u8; 32]),
    Identity(Arc<identity::Identity>),
}

type Cursor = (
    r::SearchCursor,
    Instant,
    Option<parity_db::execution::Principal>,
);

struct RequestScope {
    id: Uuid,
    scope: Option<execution::Scope>,
}

#[derive(Clone, Serialize)]
struct Asset {
    instrument: Uuid,
    listing: Option<Uuid>,
    name: String,
    symbol: String,
    kind: String,
    class: String,
    venue: Option<String>,
    venue_id: Option<Uuid>,
    segment: Option<String>,
    segment_id: Option<Uuid>,
    currency: Option<String>,
    timezone: Option<String>,
    status: String,
    reference_only: bool,
    scales: Option<(u8, u8)>,
    tick: Option<String>,
    step: Option<String>,
    underlying: Option<Uuid>,
    expiry: Option<String>,
    strike: Option<String>,
    right: Option<String>,
    lot: Option<String>,
    multiplier: Option<String>,
    live: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    logos: Option<assets::Logos>,
}

#[derive(sqlx::FromRow)]
struct FixtureRow {
    instrument: Uuid,
    listing: Option<Uuid>,
    symbol: String,
    venue: Option<String>,
    segment: Option<String>,
    currency: Option<String>,
    timezone: Option<String>,
}

struct Mobile {
    catalog: Arc<r::Catalog>,
    store: Arc<r::CatalogStore>,
    hub: Arc<g::Hub>,
    authorization: Authorization,
    rows: Vec<Asset>,
    logos: Option<Arc<assets::Store>>,
    charts: Option<chart::Api>,
    execution: Option<Arc<execution::Api>>,
    cursors: Mutex<HashMap<Uuid, Cursor>>,
    keys: Vec<g::Key>,
    socket_gate: Arc<Semaphore>,
    socket_metrics: g::transport::SocketMetrics,
}

async fn seed() -> Result<PgConnection> {
    let url = std::env::var("PARITY_MOBILE_TEST_DATABASE_URL")
        .context("use the disposable mobile launcher")?;
    let options = PgConnectOptions::from_str(&url)
        .map_err(|_| anyhow::anyhow!("invalid fixture database settings"))?;
    let name = options
        .get_database()
        .unwrap_or_default()
        .strip_prefix("parity_test_")
        .unwrap_or_default();
    ensure!(
        options.get_host() == "127.0.0.1"
            && options.get_username() == "parity_test_admin"
            && name.len() == 32
            && name.bytes().all(|b| b.is_ascii_hexdigit()),
        "disposable loopback database only"
    );
    let mut db = PgConnection::connect_with(&options)
        .await
        .context("connect to disposable catalog")?;
    ensure!(
        sqlx::query_scalar::<_, bool>("SELECT to_regnamespace('instrument') IS NULL")
            .fetch_one(&mut db)
            .await?,
        "mobile fixture requires a fresh catalog"
    );
    sqlx::raw_sql("CREATE ROLE parity_execution NOLOGIN;
        DO $$ BEGIN EXECUTE format('GRANT TEMPORARY ON DATABASE %I TO parity_migrator',current_database()); END $$;
        SET ROLE parity_migrator").execute(&mut db).await?;
    Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
        .await?
        .run_direct(&mut db)
        .await?;
    for file in [
        include_str!("../../tests/sql/import_registry.sql"),
        include_str!("../../tests/sql/reference_registry.sql"),
        include_str!("../../tests/sql/execution_catalog.sql"),
        include_str!("../../tests/sql/execution_assets.sql"),
        include_str!("../../tests/sql/mobile_catalog.sql"),
    ] {
        sqlx::raw_sql(file).execute(&mut db).await?;
    }
    sqlx::raw_sql("GRANT SELECT ON reference.venue,reference.segment,reference.currency,reference.trading_calendar TO parity_app;
        GRANT SELECT ON instrument.identifier_assignment,instrument.listing_terms TO parity_app;
        RESET ROLE; SET ROLE parity_app").execute(&mut db).await?;
    Ok(db)
}

fn class_name(class: r::AssetClass) -> String {
    format!("{class:?}").to_ascii_lowercase()
}

async fn catalog_rows(
    db: &mut PgConnection,
    cat: &r::Catalog,
) -> Result<(Vec<Asset>, Vec<m::Binding>)> {
    let metadata: Vec<FixtureRow> = sqlx::query_as(
        "SELECT a.instrument_id instrument,a.listing_id listing,upper(a.value) symbol,
             v.code::text venue,s.code::text segment,c.code::text currency,k.timezone_name::text timezone
         FROM instrument.identifier_assignment a
         JOIN reference.venue v ON v.id=a.scope_venue_id
         JOIN reference.segment s ON s.id=a.scope_segment_id
         JOIN reference.trading_calendar k ON k.id=s.calendar_id
         LEFT JOIN instrument.listing_terms t ON t.listing_id=a.listing_id AND upper_inf(t.recorded_during) AND t.effective_during @> transaction_timestamp()
         LEFT JOIN reference.currency c ON c.id=t.quote_currency_id
         WHERE a.namespace_id IN (md5('provider-token')::uuid,md5('fixture-xa-symbol')::uuid,md5('fixture-xb-symbol')::uuid)
           AND upper_inf(a.recorded_during) AND a.effective_during @> transaction_timestamp()
         UNION ALL SELECT md5('execution-underlier')::uuid,NULL,'SYN-INDEX',NULL,NULL,'XTS','Asia/Kolkata'
         ORDER BY listing NULLS FIRST LIMIT 64",
    ).fetch_all(db).await?;
    let mut assets = Vec::new();
    let mut bindings = Vec::new();
    for entry in metadata {
        let instrument = cat
            .instrument(entry.instrument)
            .context("fixture catalog instrument")?;
        let listing = entry
            .listing
            .map(|key| cat.listing(key).context("fixture catalog listing"))
            .transpose()?;
        let issuance = listing.and_then(|l| cat.listing_terms(l.id));
        let contract = cat.contract(instrument.id);
        let spec = contract.and_then(|c| c.specification.as_ref());
        let live = listing.is_none_or(|l| l.status == r::ListingStatus::Active)
            && !contract.is_some_and(|c| c.expired || !c.specification_complete);
        let precision = if let Some(terms) = issuance {
            m::Precision::new(
                terms.price_scale.try_into()?,
                terms.quantity_scale.try_into()?,
                terms.price_tick.to_string().parse()?,
                terms.quantity_step.to_string().parse()?,
            )?
        } else {
            m::Precision::new(2, 0, "0.01".parse()?, "1".parse()?)?
        };
        if live {
            bindings.push(m::Binding {
                source: m::synthetic::SOURCE,
                instrument: instrument.id,
                listing: entry.listing,
                catalog_generation: cat.generation(),
                catalog_version: cat.version().publication,
                precision,
                valid_from: None,
                valid_until: None,
            });
        }
        assets.push(Asset {
            instrument: instrument.id,
            listing: entry.listing,
            name: instrument.name.to_string(),
            symbol: entry.symbol,
            kind: format!("{:?}", instrument.kind).to_ascii_lowercase(),
            class: class_name(instrument.asset_class),
            venue: entry.venue,
            venue_id: listing.map(|l| l.venue_id),
            segment: entry.segment,
            segment_id: listing.map(|l| l.segment_id),
            currency: entry.currency,
            timezone: entry.timezone,
            status: if contract.is_some_and(|c| c.expired) {
                "expired".into()
            } else {
                listing.map_or_else(
                    || "reference".into(),
                    |l| format!("{:?}", l.status).to_ascii_lowercase(),
                )
            },
            reference_only: listing.is_none(),
            scales: Some((precision.price_scale, precision.quantity_scale)),
            tick: issuance.map(|t| t.price_tick.to_string()),
            step: issuance.map(|t| t.quantity_step.to_string()),
            underlying: cat.underlying(instrument.id).map(|u| u.id),
            expiry: spec.map(|s| s.expiry.to_string()),
            strike: spec
                .and_then(|s| s.strike.as_ref())
                .map(ToString::to_string),
            right: contract
                .and_then(|c| c.right)
                .map(|right| format!("{right:?}").to_ascii_lowercase()),
            lot: spec.map(|s| s.lot_size.to_string()),
            multiplier: spec.map(|s| s.multiplier.to_string()),
            live,
            logos: None,
        });
    }
    // The generator's depth image targets slot zero, which must be a listing.
    bindings.sort_by_key(|b| b.listing.is_none());
    Ok((assets, bindings))
}

#[derive(Deserialize)]
struct Search {
    q: Option<String>,
    venue: Option<Uuid>,
    segment: Option<Uuid>,
    kind: Option<String>,
    cursor: Option<Uuid>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct Detail {
    listing: Option<Uuid>,
}

#[derive(Deserialize)]
struct LogoQuery {
    ids: String,
}

fn answer(status: StatusCode, id: Uuid, data: serde_json::Value) -> Response {
    (
        status,
        [("Cache-Control", "no-store")],
        Json(serde_json::json!({"version":1,"request_id":id,"data":data})),
    )
        .into_response()
}

async fn batch_logos(
    State(app): State<Arc<Mobile>>,
    headers: HeaderMap,
    Query(query): Query<LogoQuery>,
) -> Response {
    let RequestScope { id, scope } = match app.request(&headers).await {
        Ok(call) => call,
        Err(error) => return *error,
    };
    let error = |code, kind| answer(code, id, serde_json::json!({"error":kind}));
    if query.ids.len() > 64 * 37 {
        return error(StatusCode::BAD_REQUEST, "logo_batch_bound");
    }
    let ids: std::result::Result<std::collections::HashSet<Uuid>, _> =
        query.ids.split(',').map(str::parse).collect();
    let Ok(ids) = ids else {
        return error(StatusCode::BAD_REQUEST, "invalid_logo_ids");
    };
    if ids.len() > 64 {
        return error(StatusCode::BAD_REQUEST, "logo_batch_bound");
    }
    if !app.current() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "stale_catalog");
    }
    let Ok(grants) = app.market(scope).await else {
        return error(StatusCode::FORBIDDEN, "market_denied");
    };
    let logos: HashMap<_, _> = app
        .logos
        .as_ref()
        .into_iter()
        .flat_map(|store| {
            ids.iter().filter_map(|&instrument| {
                let logos = store.logos(instrument)?;
                app.catalog.instrument(instrument)?;
                if grants.as_ref().is_some_and(|allowed| {
                    !app.catalog
                        .instrument_listings(instrument)
                        .any(|listing| allowed.binary_search(&listing.id).is_ok())
                }) {
                    return None;
                }
                Some((instrument, logos))
            })
        })
        .collect();
    answer(StatusCode::OK, id, serde_json::json!({"logos":logos}))
}

impl Mobile {
    async fn request(
        &self,
        headers: &HeaderMap,
    ) -> std::result::Result<RequestScope, Box<Response>> {
        let id = headers
            .get("x-request-id")
            .and_then(|v| v.to_str().ok())
            .and_then(|id| id.parse().ok())
            .unwrap_or(Uuid::nil());
        let reject = |code, kind| Box::new(answer(code, id, serde_json::json!({"error":kind})));
        let bearer = identity::http::bearer(headers)
            .map_err(|_| reject(StatusCode::UNAUTHORIZED, "unauthorized"))?;
        let scope = match &self.authorization {
            Authorization::Fixture(digest) => {
                if bearer.len() > 256
                    || !bool::from(digest.ct_eq(Sha256::digest(bearer.as_bytes()).as_ref()))
                {
                    return Err(reject(StatusCode::UNAUTHORIZED, "unauthorized"));
                }
                None
            }
            Authorization::Identity(identity) => {
                if headers.contains_key("x-fixture-session") {
                    return Err(reject(StatusCode::UNAUTHORIZED, "unauthorized"));
                }
                Some(
                    self.resolve(identity, bearer)
                        .await
                        .map_err(|error| match error {
                            identity::Error::Unavailable => {
                                reject(StatusCode::SERVICE_UNAVAILABLE, "authority_unavailable")
                            }
                            _ => reject(StatusCode::FORBIDDEN, "unauthorized"),
                        })?,
                )
            }
        };
        if id.is_nil() {
            return Err(reject(StatusCode::BAD_REQUEST, "invalid_request_id"));
        }
        Ok(RequestScope { id, scope })
    }

    async fn resolve(
        &self,
        identity: &identity::Identity,
        bearer: &str,
    ) -> identity::Result<execution::Scope> {
        let actor = identity.financial_principal(bearer).await?;
        self.execution
            .as_ref()
            .and_then(|service| service.member(actor))
            .ok_or(identity::Error::Denied)
    }

    async fn market(&self, scope: Option<execution::Scope>) -> identity::Result<Option<Vec<Uuid>>> {
        let Some(scope) = scope else { return Ok(None) };
        let api = self.execution.as_ref().ok_or(identity::Error::Denied)?;
        api.portfolio()
            .permit_market()
            .await
            .map_err(|_| identity::Error::Denied)?;
        Ok(Some(
            api.listings(scope)
                .await
                .map_err(|_| identity::Error::Denied)?,
        ))
    }

    fn current(&self) -> bool {
        self.store
            .acquire_fresh(LIFE)
            .is_ok_and(|c| c.generation() == self.catalog.generation())
            && self.hub.ready()
    }
}

async fn search(
    State(s): State<Arc<Mobile>>,
    headers: HeaderMap,
    Query(q): Query<Search>,
) -> Response {
    let RequestScope { id, scope } = match s.request(&headers).await {
        Ok(call) => call,
        Err(error) => return *error,
    };
    let error = |status, kind| answer(status, id, serde_json::json!({"error":kind}));
    if !s.current() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "stale_catalog");
    }
    let Ok(allowed) = s.market(scope).await else {
        return error(StatusCode::FORBIDDEN, "market_denied");
    };
    let owner = scope.map(|scope| scope.actor);
    let mut cursors = s.cursors.lock().expect("search cursor lock");
    let now = Instant::now();
    cursors.retain(|_, (_, until, _)| *until > now);
    let after = if let Some(key) = q.cursor {
        let Some((cursor, _, issued_to)) = cursors.get(&key) else {
            return error(StatusCode::CONFLICT, "invalid_cursor");
        };
        if *issued_to != owner {
            return error(StatusCode::CONFLICT, "invalid_cursor");
        }
        Some(*cursor)
    } else {
        None
    };
    let query =
        q.q.as_deref()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or("Synthetic");
    // Match using the canonical index. One instrument may have several distinct listing rows.
    let market = r::MarketFilter {
        venue: q.venue,
        segment: q.segment,
    };
    let limit = q.limit.unwrap_or(30).clamp(1, 30);
    let Ok(page) = s.catalog.search(r::SearchRequest {
        query,
        market,
        asset_class: None,
        limit,
        after,
    }) else {
        return error(
            if after.is_some() {
                StatusCode::CONFLICT
            } else {
                StatusCode::BAD_REQUEST
            },
            "invalid_search",
        );
    };
    let rows: Vec<_> = page
        .hits
        .iter()
        .flat_map(|hit| {
            s.rows
                .iter()
                .filter(move |row| row.instrument == hit.instrument.id)
        })
        .filter(|a| {
            allowed
                .as_ref()
                .is_none_or(|ids| a.listing.is_some_and(|id| ids.binary_search(&id).is_ok()))
                && q.venue.is_none_or(|v| Some(v) == a.venue_id)
                && q.segment.is_none_or(|v| Some(v) == a.segment_id)
                && q.kind.as_ref().is_none_or(|kind| kind == &a.kind)
        })
        .collect();
    let next = page.next.and_then(|cursor| {
        if cursors.len() == SEARCH_CURSOR_LIMIT {
            return None;
        }
        let key = Uuid::new_v4();
        cursors.insert(key, (cursor, now + Duration::from_secs(60), owner));
        Some(key)
    });
    answer(
        StatusCode::OK,
        id,
        serde_json::json!({"rows":rows,"cursor":next,
        "partial": page.candidate_limit_reached || (page.next.is_some() && next.is_none()),"generation":s.catalog.generation()}),
    )
}

async fn detail(
    State(s): State<Arc<Mobile>>,
    headers: HeaderMap,
    Param(instrument): Param<Uuid>,
    Query(q): Query<Detail>,
) -> Response {
    let RequestScope { id, scope } = match s.request(&headers).await {
        Ok(call) => call,
        Err(error) => return *error,
    };
    let Ok(allowed) = s.market(scope).await else {
        return answer(
            StatusCode::FORBIDDEN,
            id,
            serde_json::json!({"error":"market_denied"}),
        );
    };
    let result = s.rows.iter().find(|row| {
        row.instrument == instrument
            && row.listing == q.listing
            && allowed
                .as_ref()
                .is_none_or(|ids| row.listing.is_some_and(|id| ids.binary_search(&id).is_ok()))
    });
    if !s.current() {
        return answer(
            StatusCode::SERVICE_UNAVAILABLE,
            id,
            serde_json::json!({"error":"stale_catalog"}),
        );
    }
    if let Some(row) = result {
        return answer(
            StatusCode::OK,
            id,
            serde_json::json!({"row":row,"generation":s.catalog.generation()}),
        );
    }
    answer(
        StatusCode::NOT_FOUND,
        id,
        serde_json::json!({"error":"unknown_instrument_or_listing"}),
    )
}

async fn health(State(s): State<Arc<Mobile>>, headers: HeaderMap) -> Response {
    let RequestScope { id, scope } = match s.request(&headers).await {
        Ok(call) => call,
        Err(error) => return *error,
    };
    if s.market(scope).await.is_err() {
        return answer(
            StatusCode::FORBIDDEN,
            id,
            serde_json::json!({"error":"market_denied"}),
        );
    }
    answer(
        StatusCode::OK,
        id,
        serde_json::json!({"catalog":if s.current(){"current"}else{"stale"}, "account":scope.map(|scope| scope.account.id),
        "generation":s.catalog.generation(),"synthetic":true,"history":if s.charts.is_some(){"fixture"}else{"unavailable"},"execution":if s.execution.is_some(){"fixture"}else{"disabled"},
        "source":m::synthetic::SOURCE.provider,"dataset":m::synthetic::SOURCE.dataset,"stream":1}),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WatchlistChange {
    listing: Uuid,
    add: bool,
}

async fn watchlist(
    State(app): State<Arc<Mobile>>,
    headers: HeaderMap,
    Param(id): Param<Uuid>,
) -> Response {
    watchlist_operation(&app, &headers, id, None).await
}

async fn watchlist_change(
    State(app): State<Arc<Mobile>>,
    headers: HeaderMap,
    Param(id): Param<Uuid>,
    Json(change): Json<WatchlistChange>,
) -> Response {
    watchlist_operation(&app, &headers, id, Some(change)).await
}

async fn watchlist_operation(
    app: &Mobile,
    headers: &HeaderMap,
    list: Uuid,
    change: Option<WatchlistChange>,
) -> Response {
    let RequestScope { id, scope } = match app.request(headers).await {
        Ok(request) => request,
        Err(response) => return *response,
    };
    let denied = || {
        answer(
            StatusCode::FORBIDDEN,
            id,
            serde_json::json!({"error":"watchlist_denied"}),
        )
    };
    let Authorization::Identity(service) = &app.authorization else {
        return denied();
    };
    let Ok(Some(allowed)) = app.market(scope).await else {
        return denied();
    };
    let Ok(token) = identity::http::bearer(headers) else {
        return denied();
    };
    let Ok(user) = service.authenticate(token).await else {
        return denied();
    };
    if let Some(change) = change
        && ((change.add && allowed.binary_search(&change.listing).is_err())
            || service
                .set_watchlist_item(user, list, change.listing, change.add)
                .await
                .is_err())
    {
        return denied();
    }
    let Ok(listings) = service.watchlist_items(user, list).await else {
        return denied();
    };
    if !app
        .request(headers)
        .await
        .is_ok_and(|call| call.scope == scope)
    {
        return denied();
    }
    let Ok(Some(allowed)) = app.market(scope).await else {
        return denied();
    };
    let symbols = app
        .rows
        .iter()
        .filter(|row| {
            row.listing.is_some_and(|listing| {
                listings.binary_search(&listing).is_ok() && allowed.binary_search(&listing).is_ok()
            })
        })
        .collect::<Vec<_>>();
    answer(StatusCode::OK, id, serde_json::json!({"rows":symbols}))
}

async fn socket(State(app): State<Arc<Mobile>>, request: Request) -> Response {
    let denied = || StatusCode::FORBIDDEN.into_response();
    let Authorization::Identity(identity) = &app.authorization else {
        return denied();
    };
    let mut request = request.map(|_| ());
    let headers = request.headers();
    if request.uri().query().is_some()
        || headers.contains_key("origin")
        || headers.contains_key("x-fixture-session")
    {
        return denied();
    }
    let Ok(response) = tokio_tungstenite::tungstenite::handshake::server::create_response(&request)
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(bearer) = identity::http::bearer(headers) else {
        return denied();
    };
    let Ok(permit) = app.socket_gate.clone().try_acquire_owned() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let Ok(scope) = app.resolve(identity, bearer).await else {
        return denied();
    };
    let Ok(Some(listings)) = app.market(Some(scope)).await else {
        return denied();
    };
    let allowed = app.keys.iter().copied().filter(|key| {
        key.listing
            .is_some_and(|id| listings.binary_search(&id).is_ok())
    });
    let Ok(grant) = g::Grant::isolated(allowed, LIFE) else {
        return denied();
    };
    let actor = scope.actor;
    let guarded = app.clone();
    let lease = identity::financial::PrivateLease::start(
        identity.clone(),
        Zeroizing::new(bearer.to_owned()),
        move |current| {
            let guarded = guarded.clone();
            let listings = listings.clone();
            async move {
                if current != actor
                    || !guarded.current()
                    || guarded.market(Some(scope)).await? != Some(listings)
                {
                    return Err(identity::Error::Denied);
                }
                if let Some(charts) = &guarded.charts {
                    charts
                        .verify_display()
                        .await
                        .map_err(|_| identity::Error::Denied)?;
                }
                Ok(())
            }
        },
    )
    .await;
    let Ok(lease) = lease else { return denied() };
    let Ok(session) = app.hub.connect(grant) else {
        return denied();
    };
    let upgrading = hyper::upgrade::on(&mut request);
    tokio::spawn(async move {
        let _permit = permit;
        if let Ok(Ok(stream)) = timeout(Duration::from_secs(3), upgrading).await {
            let _ = g::transport::serve_private(
                stream,
                session,
                Default::default(),
                &app.socket_metrics,
                lease,
            )
            .await;
        }
    });
    response.map(|()| axum::body::Body::empty())
}

async fn http(
    router: Router,
    listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    let permits = Arc::new(Semaphore::new(16));
    let mut tasks = JoinSet::new();
    while !*stop.borrow() {
        tokio::select! {
            _=stop.changed()=>break,
            _=tasks.join_next(), if !tasks.is_empty()=>(),
            accepted=listener.accept()=>{
                let (tcp,peer)=accepted?;
                let Ok(permit)=permits.clone().try_acquire_owned() else { continue; };
                let acceptor=acceptor.clone();
                let service=TowerToHyperService::new(router.clone().layer(axum::Extension(peer)));
                tasks.spawn(async move {
                    let _permit=permit;
                    let _=timeout(Duration::from_secs(4),async {
                        tcp.set_nodelay(true)?;
                        let stream=acceptor.accept(tcp).await?;
                        hyper::server::conn::http1::Builder::new().keep_alive(true).max_headers(24)
                            .max_buf_size(8192).serve_connection(TokioIo::new(stream),service).with_upgrades().await?;
                        Ok::<_,anyhow::Error>(())
                    }).await;
                });
            }
        }
    }
    tasks.shutdown().await;
    Ok(())
}

pub async fn run(args: Args) -> Result<()> {
    let secret = super::secret()?;
    let tls = g::transport::server_tls(&args.cert, &args.key)?;
    let authorization = Authorization::Fixture(Sha256::digest(secret.as_bytes()).into());
    run_host(
        args.rate,
        args.seconds,
        authorization,
        Router::new(),
        tls,
        (Ipv4Addr::LOCALHOST, 8791).into(),
        Some(secret),
    )
    .await
}

pub async fn run_identity(args: IdentityArgs) -> Result<()> {
    ensure!(
        std::env::var_os("PARITY_MOBILE_BROKER_DATABASE_URL").is_some(),
        "identity integration requires an isolated financial fixture"
    );
    let runtime = super::identity::configure(&args.identity).await?;
    let cleanup = super::identity::maintenance(runtime.identity.clone());
    let result = run_host(
        args.rate,
        args.seconds,
        Authorization::Identity(runtime.identity),
        runtime.router,
        runtime.tls,
        args.identity.listen,
        None,
    )
    .await;
    cleanup.abort();
    result
}

async fn run_host(
    rate: u32,
    seconds: u32,
    authorization: Authorization,
    identity_routes: Router,
    tls: Arc<rustls::ServerConfig>,
    listen: SocketAddr,
    fixture_secret: Option<String>,
) -> Result<()> {
    let mut db = seed().await?;
    let store = Arc::new(r::CatalogStore::new(r::Limits::default(), vec![]));
    store.refresh(&mut db).await?;
    let catalog = store
        .acquire_fresh(LIFE)
        .map_err(|_| anyhow::anyhow!("fixture catalog unavailable"))?;
    let (mut rows, bindings) = catalog_rows(&mut db, &catalog).await?;
    let logos = std::env::var_os("PARITY_ASSET_ROOT").and_then(|root| {
        match assets::Store::open(Path::new(&root)) {
            Ok(store) => Some(store),
            Err(error) => {
                eprintln!("MOBILE_LOGOS_UNAVAILABLE {error:#}");
                None
            }
        }
    });
    if let Some(logos) = &logos {
        for row in &mut rows {
            row.logos = logos.logos(row.instrument).cloned();
        }
    }
    let execution = execution::prepare(&mut db, &rows, catalog.generation()).await?;
    let portfolio = execution.as_ref().map(|api| api.portfolio().clone());
    let session = m::synthetic::Session::with_bindings(
        bindings.clone(),
        Instant::now(),
        m::Policy::default(),
    )?;
    let chart_listings: Vec<_> = rows
        .iter()
        .filter(|r| {
            r.symbol == "SYN-CURRENCY-OPTION"
                || (r.symbol == "SYN-EQ" && r.venue.as_deref() == Some("FIXTURE-XA"))
        })
        .filter_map(|r| r.listing)
        .collect();
    let chart_specs = if std::env::var_os("PARITY_MOBILE_HISTORY_URL").is_some() {
        sqlx::query_as::<_, (Uuid, Uuid)>(
            "SELECT l.id,coalesce(s.id,t.id) FROM instrument.listing l
             JOIN instrument.listing_terms t ON t.listing_id=l.id
                 AND t.effective_during @> transaction_timestamp() AND upper_inf(t.recorded_during)
             LEFT JOIN instrument.contract_specification s ON s.contract_id=l.instrument_id
                 AND s.effective_during @> transaction_timestamp() AND upper_inf(s.recorded_during)
             WHERE l.id=ANY($1)",
        )
        .bind(&chart_listings)
        .fetch_all(&mut db)
        .await?
    } else {
        vec![]
    };
    let (chart_api, producer_charts, chart_writer) =
        chart::prepare(&session, &bindings, &chart_specs).await?;
    let mut routes: Vec<_> = bindings
        .iter()
        .flat_map(|&b| {
            [g::Field::Quote, g::Field::Statistics, g::Field::Depth]
                .into_iter()
                .filter(move |f| *f != g::Field::Depth || b.listing.is_some())
                .map(move |f| (b, f, None))
        })
        .collect();
    if let Some(chart) = &chart_api {
        routes.extend(chart.routes());
    }
    let keys = routes
        .iter()
        .map(|(b, f, _)| g::Key::new(*b, *f))
        .collect::<Vec<_>>();
    let hub = g::Hub::new(
        g::Directory::synthetic_version(
            catalog.generation(),
            catalog.version().publication,
            LIFE,
            routes,
        )?,
        g::Limits::default(),
    )?;
    let server = fixture_secret
        .as_ref()
        .map(|secret| -> Result<_> {
            Ok(g::transport::Server {
                hub: hub.clone(),
                identity: Arc::new(g::transport::Identity::new(
                    secret,
                    g::Grant::isolated(keys.iter().copied(), LIFE)?,
                )?),
                tls: tls.clone(),
                limits: g::transport::SocketLimits::default(),
                metrics: Arc::new(g::transport::SocketMetrics::default()),
            })
        })
        .transpose()?;
    let data = Arc::new(Mobile {
        catalog,
        store,
        hub: hub.clone(),
        authorization,
        rows,
        logos: logos.clone(),
        charts: chart_api,
        execution: execution.clone(),
        cursors: Mutex::default(),
        keys,
        socket_gate: Arc::new(Semaphore::new(32)),
        socket_metrics: g::transport::SocketMetrics::default(),
    });
    let mut router = Router::new()
        .route("/mobile/v1/search", get(search))
        .route("/mobile/v1/logos", get(batch_logos))
        .route("/mobile/v1/instruments/{id}", get(detail))
        .route("/mobile/v1/health", get(health))
        .route("/mobile/v1/charts/{id}", get(chart::read))
        .route(
            "/mobile/v1/execution",
            post(execution::request).layer(DefaultBodyLimit::max(4096)),
        )
        .route(
            "/mobile/v1/portfolio/stream",
            get(execution::portfolio_stream),
        );
    if server.is_none() {
        router = router.route("/gateway/v1", get(socket)).route(
            "/mobile/v1/watchlists/{id}",
            get(watchlist)
                .post(watchlist_change)
                .layer(DefaultBodyLimit::max(1024)),
        );
    }
    let mut router = router.with_state(data.clone()).merge(identity_routes);
    if let Some(logos) = logos {
        router = router.merge(logos.router());
    }
    let web = TcpListener::bind(listen).await?;
    let ws = if server.is_some() {
        Some(TcpListener::bind((Ipv4Addr::LOCALHOST, 8790)).await?)
    } else {
        None
    };
    let (stop, stopping) = watch::channel(false);
    let execution_task = execution.map(|api| {
        let stopping = stopping.clone();
        tokio::spawn(async move { api.run(stopping).await })
    });
    let portfolio_task = portfolio.clone().map(|api| {
        let stopping = stopping.clone();
        tokio::spawn(async move { api.run(stopping).await })
    });
    let http_task = tokio::spawn(http(router, web, tls, stopping.clone()));
    let ws_task = server
        .zip(ws)
        .map(|(server, ws)| tokio::spawn(server.serve(ws, stopping)));
    let (input, drain) = g::feed(&hub, 1024)?;
    let worker = tokio::spawn(drain.run(hub.clone()));
    let alive = Arc::new(AtomicBool::new(true));
    let flag = alive.clone();
    let origin = Utc::now();
    let feed = m::synthetic::Synthetic::new(
        m::synthetic::Config {
            instruments: bindings.len(),
            rate,
            events: u64::from(rate) * u64::from(seconds),
            hot_share: 0,
            ..Default::default()
        },
        origin.date_naive(),
        Some(origin),
    )?
    .catalog_terms(&bindings)?;
    let mut session = session;
    let mut producer = tokio::task::spawn_blocking(move || -> Result<usize> {
        let consumer = g::MarketConsumer {
            reader: session.engine.reader(),
            sink: input,
        };
        let mut charts = chart::Consumer::new(consumer, producer_charts, &session)?;
        charts.start(origin)?;
        let mut consumer = portfolio::Feed {
            inner: charts,
            api: portfolio,
        };
        let start = Instant::now();
        let mut applied = 0;
        for record in feed {
            if !flag.load(Ordering::Acquire) {
                break;
            }
            if let Some(wait) = (start + record.due).checked_duration_since(Instant::now()) {
                std::thread::sleep(wait);
            }
            let frame = m::Frame::new(
                record.bytes(),
                origin + chrono::TimeDelta::from_std(record.due)?,
                Instant::now(),
            )?;
            if session.on_frame(&frame, &mut consumer)?.is_some() {
                applied += 1;
            }
            consumer
                .inner
                .publish(origin + chrono::TimeDelta::from_std(record.due)?)?;
        }
        Ok(applied)
    });
    println!(
        "MOBILE_FIXTURE_READY rows={} generation={}",
        data.rows.len(),
        data.catalog.generation()
    );
    let verify = async {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let published = sqlx::query_scalar::<_, i64>("SELECT ops.catalog_version()")
                .fetch_one(&mut db)
                .await;
            let grant = match &data.charts {
                Some(api) => api.verify_display().await,
                None => Ok(()),
            };
            if published.ok() != Some(data.catalog.version().publication)
                || !data.current()
                || !matches!(grant, Ok(()) | Err(parity_db::history::HistoryError::Busy))
            {
                data.hub.ingress_gap();
                break;
            }
        }
    };
    let result = tokio::select! {
        completed=&mut producer=>completed?,
        _=tokio::signal::ctrl_c()=>{ alive.store(false,Ordering::Release);producer.await? },
        _=verify=>{ alive.store(false,Ordering::Release);producer.await? },
    };
    let _ = stop.send(true);
    if let Some(execution) = execution_task {
        execution.await?;
    }
    if let Some(portfolio) = portfolio_task {
        portfolio.await?;
    }
    http_task.await??;
    if let Some(ws_task) = ws_task {
        ws_task.await??;
    } else {
        hub.shutdown();
    }
    worker.abort();
    if let Some(writer) = chart_writer {
        writer.await??;
    }
    println!("MOBILE_FIXTURE_STOP applied={}", result?);
    Ok(())
}
