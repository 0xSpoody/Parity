//! Narrow loopback-only discovery and market presentation fixture.
use std::{
    collections::HashMap,
    net::Ipv4Addr,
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
    extract::{DefaultBodyLimit, Path as Param, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::Utc;
use parity_db::{assets, gateway as g, market_data as m, runtime as r};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection, migrate::Migrator, postgres::PgConnectOptions};
use tokio::{net::TcpListener, sync::watch};
use uuid::Uuid;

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

type Cursor = (r::SearchCursor, Instant);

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
    lot: Option<String>,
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
    rows: Vec<Asset>,
    logos: Option<Arc<assets::Store>>,
    charts: Option<chart::Api>,
    execution: Option<Arc<execution::Api>>,
    cursors: Mutex<HashMap<Uuid, Cursor>>,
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
        let live = listing.is_none_or(|l| l.status == r::ListingStatus::Active);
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
            status: listing.map_or_else(
                || "reference".into(),
                |l| format!("{:?}", l.status).to_ascii_lowercase(),
            ),
            reference_only: listing.is_none(),
            scales: Some((precision.price_scale, precision.quantity_scale)),
            tick: issuance.map(|t| t.price_tick.to_string()),
            step: issuance.map(|t| t.quantity_step.to_string()),
            lot: issuance.map(|t| t.quantity_step.to_string()),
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
    let id = match request_id(&headers) {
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
    let logos: HashMap<_, _> = app
        .logos
        .as_ref()
        .into_iter()
        .flat_map(|store| {
            ids.iter().filter_map(|&instrument| {
                let logos = store.logos(instrument)?;
                app.catalog.instrument(instrument)?;
                Some((instrument, logos))
            })
        })
        .collect();
    answer(StatusCode::OK, id, serde_json::json!({"logos":logos}))
}

fn request_id(headers: &HeaderMap) -> std::result::Result<Uuid, Box<Response>> {
    headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok())
        .filter(|id| !id.is_nil())
        .ok_or_else(|| {
            Box::new(answer(
                StatusCode::BAD_REQUEST,
                Uuid::nil(),
                serde_json::json!({"error":"invalid_request_id"}),
            ))
        })
}

impl Mobile {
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
    let id = match request_id(&headers) {
        Ok(call) => call,
        Err(error) => return *error,
    };
    let error = |status, kind| answer(status, id, serde_json::json!({"error":kind}));
    if !s.current() {
        return error(StatusCode::SERVICE_UNAVAILABLE, "stale_catalog");
    }
    let mut cursors = s.cursors.lock().expect("search cursor lock");
    let now = Instant::now();
    cursors.retain(|_, (_, until)| *until > now);
    let after = if let Some(key) = q.cursor {
        let Some((cursor, _)) = cursors.get(&key) else {
            return error(StatusCode::CONFLICT, "invalid_cursor");
        };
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
            q.venue.is_none_or(|v| Some(v) == a.venue_id)
                && q.segment.is_none_or(|v| Some(v) == a.segment_id)
                && q.kind.as_ref().is_none_or(|kind| kind == &a.kind)
        })
        .collect();
    let next = page.next.and_then(|cursor| {
        if cursors.len() == SEARCH_CURSOR_LIMIT {
            return None;
        }
        let key = Uuid::new_v4();
        cursors.insert(key, (cursor, now + Duration::from_secs(60)));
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
    let id = match request_id(&headers) {
        Ok(call) => call,
        Err(error) => return *error,
    };
    let result = s
        .rows
        .iter()
        .find(|row| row.instrument == instrument && row.listing == q.listing);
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
    let id = match request_id(&headers) {
        Ok(call) => call,
        Err(error) => return *error,
    };
    answer(
        StatusCode::OK,
        id,
        serde_json::json!({"catalog":if s.current(){"current"}else{"stale"}, "account":s.execution.as_ref().map(|api| api.local_scope().account.id),
        "generation":s.catalog.generation(),"synthetic":true,"history":if s.charts.is_some(){"fixture"}else{"unavailable"},"execution":if s.execution.is_some(){"fixture"}else{"disabled"},
        "source":m::synthetic::SOURCE.provider,"dataset":m::synthetic::SOURCE.dataset,"stream":1}),
    )
}

pub async fn run(args: Args) -> Result<()> {
    let tls = g::transport::server_tls(&args.cert, &args.key)?;
    let Args { rate, seconds, .. } = args;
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
    sqlx::query("RESET ROLE").execute(&mut db).await?;
    super::development::migrate_artwork(&mut db).await?;
    super::development::retire_catalogue(&mut db).await?;
    sqlx::query("SET ROLE parity_app").execute(&mut db).await?;
    let portfolio = execution.as_ref().map(|api| api.portfolio().clone());
    let session = m::synthetic::Session::with_bindings(
        bindings.clone(),
        Instant::now(),
        m::Policy::default(),
    )?;
    let chart_listings: Vec<_> = rows
        .iter()
        .filter(|r| {
            r.symbol == "SYN-FOREIGN-EQUITY"
                || (r.symbol == "SYN-EQ" && r.venue.as_deref() == Some("FIXTURE-XA"))
        })
        .filter_map(|r| r.listing)
        .collect();
    let chart_specs = if std::env::var_os("PARITY_MOBILE_HISTORY_URL").is_some() {
        sqlx::query_as::<_, (Uuid, Uuid)>(
            "SELECT l.id,t.id FROM instrument.listing l
             JOIN instrument.listing_terms t ON t.listing_id=l.id
                 AND t.effective_during @> transaction_timestamp() AND upper_inf(t.recorded_during)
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
    let server = g::transport::Server {
        hub: hub.clone(),
        grant: g::Grant::isolated(keys, LIFE)?,
        tls: tls.clone(),
        limits: g::transport::SocketLimits::default(),
        metrics: Arc::new(g::transport::SocketMetrics::default()),
    };
    let data = Arc::new(Mobile {
        catalog,
        store,
        hub: hub.clone(),
        rows,
        logos: logos.clone(),
        charts: chart_api,
        execution: execution.clone(),
        cursors: Mutex::default(),
    });
    let router = Router::new()
        .route("/mobile/v2/search", get(search))
        .route("/mobile/v2/logos", get(batch_logos))
        .route("/mobile/v2/instruments/{id}", get(detail))
        .route("/mobile/v2/health", get(health))
        .route("/mobile/v2/charts/{id}", get(chart::read))
        .route(
            "/mobile/v2/execution",
            post(execution::request).layer(DefaultBodyLimit::max(4096)),
        )
        .route(
            "/mobile/v2/portfolio/stream",
            get(execution::portfolio_stream),
        );
    let mut router = router.with_state(data.clone());
    if let Some(logos) = logos {
        router = router.merge(logos.router());
    }
    let web = TcpListener::bind((Ipv4Addr::LOCALHOST, 8791)).await?;
    let ws = TcpListener::bind((Ipv4Addr::LOCALHOST, 8790)).await?;
    let (stop, stopping) = watch::channel(false);
    let execution_task = execution.map(|api| {
        let stopping = stopping.clone();
        tokio::spawn(async move { api.run(stopping).await })
    });
    let portfolio_task = portfolio.clone().map(|api| {
        let stopping = stopping.clone();
        tokio::spawn(async move { api.run(stopping).await })
    });
    let http_task = tokio::spawn(super::local_http::serve_until(router, web, tls, {
        let mut stopping = stopping.clone();
        async move {
            let _ = stopping.changed().await;
        }
    }));
    let ws_task = tokio::spawn(server.serve(ws, stopping));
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
    ws_task.await??;
    worker.abort();
    if let Some(writer) = chart_writer {
        writer.await??;
    }
    println!("MOBILE_FIXTURE_STOP applied={}", result?);
    Ok(())
}
