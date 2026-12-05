use std::{
    io::Read,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{NaiveDate, Utc};
use parity_db::{assets, gateway, history::eod, tejhq};
use ring::hmac;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Digest;
use sqlx::{
    Connection, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::net::TcpListener;
use uuid::Uuid;
use zeroize::Zeroizing;

static CATALOG: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");
static EXECUTION: sqlx::migrate::Migrator = sqlx::migrate!("./execution-migrations");
static PORTFOLIO: sqlx::migrate::Migrator = sqlx::migrate!("./portfolio-migrations");
static EOD: sqlx::migrate::Migrator = sqlx::migrate!("./eod-migrations");
static ASSETS: sqlx::migrate::Migrator = sqlx::migrate!("./asset-migrations");
static SCOPE: sqlx::migrate::Migrator = sqlx::migrate!("./scope-migrations");

#[derive(clap::Args)]
pub struct DevelopmentArgs {
    #[arg(long, default_value = "127.0.0.1:8794")]
    listen: SocketAddr,
    #[arg(long)]
    cert: PathBuf,
    #[arg(long)]
    key: PathBuf,
    #[arg(long)]
    stop_file: Option<PathBuf>,
    #[arg(long)]
    upstox_scope_file: Option<PathBuf>,
    #[arg(long, conflicts_with = "synthetic_bars")]
    tejhq_quota: Option<PathBuf>,
    #[arg(long, requires = "synthetic_route", hide = true)]
    synthetic_bars: Option<PathBuf>,
    #[arg(long, requires = "synthetic_bars", hide = true)]
    synthetic_route: Option<Uuid>,
}

#[derive(clap::Args)]
pub struct Import {
    #[arg(long)]
    route: Uuid,
    #[arg(long)]
    file: PathBuf,
    #[arg(long)]
    research: bool,
}

#[derive(clap::Args)]
pub struct ImportNav {
    #[arg(long)]
    artifact: Uuid,
    #[arg(long)]
    file: PathBuf,
}

#[derive(clap::Args)]
pub struct ImportUpstox {
    manifest: PathBuf,
}

#[derive(clap::Args)]
pub struct ReviewUpstoxRequest {
    manifest: PathBuf,
    #[arg(long)]
    evidence: Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpstoxHistoryManifest {
    route: Uuid,
    artifact: Uuid,
    file: PathBuf,
    instrument_key: String,
    from: NaiveDate,
    through: NaiveDate,
    #[serde(default)]
    corrections: std::collections::BTreeMap<NaiveDate, i64>,
}

pub async fn review_upstox_request(args: ReviewUpstoxRequest) -> Result<()> {
    let manifest: UpstoxHistoryManifest = eod::read_manifest(&args.manifest)?;
    let url = Zeroizing::new(
        std::env::var("PARITY_DEV_MIGRATION_URL")
            .context("development history review settings missing")?,
    );
    let mut conn = PgConnection::connect(&url)
        .await
        .map_err(|_| anyhow::anyhow!("cannot open development history review connection"))?;
    eod::verify_admin(&mut conn).await?;
    let mut tx = conn.begin().await?;
    let permitted: bool = sqlx::query_scalar(
        "SELECT history_slice.lock_upstox_daily_permissions(r.dataset_id, a.scope_code::text) IS NOT NULL
         FROM history_slice.eod_route r CROSS JOIN local_workspace.account a WHERE r.id=$1",
    ).bind(manifest.route).fetch_optional(&mut *tx).await?.unwrap_or(false);
    ensure!(
        permitted,
        "Upstox history review requires current source rights"
    );
    let inserted = sqlx::query(
        "INSERT INTO history_slice.upstox_daily_request_review
         (artifact_id,route_id,instrument_key,from_date,through_date,evidence_id)
         SELECT f.id,r.id,$3,$4,$5,e.id FROM history_slice.eod_route r
         JOIN source.artifact f ON f.id=$1 AND f.dataset_id=r.dataset_id
         JOIN source.evidence e ON e.id=$6 AND e.basis='observed'
         JOIN source.artifact proof ON proof.id=e.artifact_id AND proof.dataset_id=r.dataset_id
         WHERE r.id=$2 AND r.exchange IN ('NSE','BSE') AND $3=r.exchange||'_EQ|'||r.isin
           AND r.valid_during @> $4::date AND r.valid_during @> $5::date
           AND f.format_version='upstox-daily-response-v3' AND f.captured_at<=statement_timestamp()
           AND proof.format_version='upstox-daily-request-v3' AND proof.captured_at<=statement_timestamp()
           AND proof.sha256=sha256(convert_to($3 || chr(10) || to_char($4::date,'YYYY-MM-DD') || chr(10)
               || to_char($5::date,'YYYY-MM-DD') || chr(10) || encode(f.sha256,'hex') || chr(10),'UTF8'))
         ON CONFLICT(artifact_id) DO NOTHING",
    ).bind(manifest.artifact).bind(manifest.route).bind(&manifest.instrument_key)
        .bind(manifest.from).bind(manifest.through).bind(args.evidence).execute(&mut *tx).await?
        .rows_affected();
    if inserted == 0 {
        let same: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM history_slice.upstox_daily_request_review
            WHERE artifact_id=$1 AND route_id=$2 AND instrument_key=$3 AND from_date=$4 AND through_date=$5 AND evidence_id=$6)")
            .bind(manifest.artifact).bind(manifest.route).bind(&manifest.instrument_key).bind(manifest.from)
            .bind(manifest.through).bind(args.evidence).fetch_one(&mut *tx).await?;
        ensure!(
            same,
            "Upstox response review conflicts or lacks observed request evidence"
        );
    }
    if !manifest.corrections.is_empty() {
        ensure!(
            manifest.corrections.iter().all(|(day, edition)| {
                *edition > 0 && (manifest.from..=manifest.through).contains(day)
            }),
            "correction review requires a predecessor for a date in the capture"
        );
        let predecessors = serde_json::to_value(&manifest.corrections)?;
        sqlx::query(
            "INSERT INTO history_slice.upstox_daily_correction_review(artifact_id,predecessors)
             SELECT $1,$2 WHERE NOT EXISTS (
                SELECT FROM jsonb_each_text($2::jsonb) p(day,edition)
                WHERE p.edition::bigint IS DISTINCT FROM (
                   SELECT CASE WHEN prior.captured_at<fresh.captured_at THEN b.edition END
                   FROM history_slice.eod_bar b JOIN source.evidence e ON e.id=b.evidence_id
                   JOIN source.artifact prior ON prior.id=e.artifact_id
                   JOIN source.artifact fresh ON fresh.id=$1
                   WHERE b.route_id=$3 AND b.trading_date=p.day::date ORDER BY b.edition DESC LIMIT 1))
             ON CONFLICT(artifact_id) DO NOTHING",
        )
        .bind(manifest.artifact)
        .bind(&predecessors)
        .bind(manifest.route)
        .execute(&mut *tx)
        .await?;
        let matches_review: bool = sqlx::query_scalar(
            "SELECT predecessors=$2 FROM history_slice.upstox_daily_correction_review WHERE artifact_id=$1",
        )
        .bind(manifest.artifact)
        .bind(&predecessors)
        .fetch_optional(&mut *tx)
        .await?
        .unwrap_or(false);
        ensure!(
            matches_review,
            "Upstox correction predecessors differ from the reviewed or current editions"
        );
    }
    tx.commit().await?;
    println!(
        "{}",
        json!({"artifact":manifest.artifact,"reviewed":true,"replay":inserted==0})
    );
    Ok(())
}

pub async fn import_upstox(args: ImportUpstox) -> Result<()> {
    let path = args.manifest.canonicalize()?;
    let manifest: UpstoxHistoryManifest = eod::read_manifest(&path)?;
    let packet_path = path
        .parent()
        .context("missing manifest directory")?
        .join(manifest.file);
    let mut packet = Vec::new();
    let limit = parity_db::market_data::upstox::MAX_DAILY_BODY;
    std::fs::File::open(packet_path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut packet)?;
    ensure!(packet.len() <= limit, "Upstox daily capture exceeds 2 MiB");
    let db = data_pool().await?;
    let scope = source_scope(&db).await?;
    let store = eod::Store::new(db, None);
    let route = store.route(manifest.route).await?;
    let request = parity_db::market_data::upstox::DailyRequest {
        instrument_key: &manifest.instrument_key,
        from: manifest.from,
        through: manifest.through,
    };
    let receipt = store
        .persist_upstox(
            &scope,
            &route,
            manifest.artifact,
            &request,
            &packet,
            manifest.corrections,
        )
        .await?;
    println!("{}", serde_json::to_string(&receipt)?);
    Ok(())
}

pub async fn import_nav(args: ImportNav) -> Result<()> {
    let url = Zeroizing::new(
        std::env::var("PARITY_DEV_MIGRATION_URL")
            .context("development NAV writer settings missing")?,
    );
    let mut conn = PgConnection::connect(&url)
        .await
        .map_err(|_| anyhow::anyhow!("cannot open development NAV writer connection"))?;
    eod::verify_admin(&mut conn).await?;
    let scope: String =
        sqlx::query_scalar("SELECT scope_code::text FROM local_workspace.account WHERE singleton")
            .fetch_one(&mut conn)
            .await?;
    let receipt =
        parity_db::history::fund_nav::import(&mut conn, &scope, args.artifact, &args.file).await?;
    println!("{}", serde_json::to_string(&receipt)?);
    Ok(())
}

const MIGRATION_LEDGERS: [(&str, &str, &sqlx::migrate::Migrator); 6] = [
    ("migrations", "public", &CATALOG),
    ("execution-migrations", "execution_migrations", &EXECUTION),
    ("portfolio-migrations", "portfolio_migrations", &PORTFOLIO),
    ("eod-migrations", "eod_migrations", &EOD),
    ("asset-migrations", "asset_migrations", &ASSETS),
    ("scope-migrations", "scope_migrations", &SCOPE),
];

pub fn migration_manifest() -> Result<()> {
    let entries: Vec<_> = MIGRATION_LEDGERS
        .iter()
        .flat_map(|&(directory, _, migrator)| {
            migrator
                .iter()
                .filter(|migration| migration.migration_type.is_up_migration())
                .map(move |migration| {
                    json!({"directory":directory,"version":migration.version,
                "sha384":hex::encode(&migration.checksum)})
                })
        })
        .collect();
    println!("{}", serde_json::to_string(&entries)?);
    Ok(())
}

async fn migration_connection() -> Result<PgConnection> {
    let url = Zeroizing::new(
        std::env::var("PARITY_DEV_MIGRATION_URL")
            .context("development migration settings missing")?,
    );
    let mut conn = PgConnection::connect(&url)
        .await
        .map_err(|_| anyhow::anyhow!("cannot open development migration connection"))?;
    eod::verify_admin(&mut conn).await?;
    Ok(conn)
}

pub async fn verify_migrations(allow_pending: bool) -> Result<()> {
    let mut conn = migration_connection().await?;
    sqlx::query("SET default_transaction_read_only=on")
        .execute(&mut conn)
        .await?;
    check_migration_ledgers(&mut conn, allow_pending).await?;
    println!("PARITY_DEV_MIGRATIONS_VERIFIED");
    Ok(())
}

async fn check_migration_ledgers(conn: &mut PgConnection, allow_pending: bool) -> Result<()> {
    for (directory, schema, migrator) in MIGRATION_LEDGERS {
        let ledger = format!("{schema}._sqlx_migrations");
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(&ledger)
            .fetch_one(&mut *conn)
            .await?;
        let applied: Vec<(i64, Vec<u8>, bool)> = if exists {
            sqlx::query_as(&format!(
                "SELECT version,checksum,success FROM {ledger} ORDER BY version"
            ))
            .fetch_all(&mut *conn)
            .await?
        } else {
            Vec::new()
        };
        let expected: Vec<_> = migrator
            .iter()
            .filter(|migration| migration.migration_type.is_up_migration())
            .collect();
        for (version, checksum, success) in &applied {
            ensure!(
                *success,
                "{directory} version {version} has a failed migration"
            );
            let Some(migration) = expected
                .iter()
                .find(|migration| migration.version == *version)
            else {
                anyhow::bail!(
                    "{directory} version {version} is missing from the gateway executable"
                );
            };
            ensure!(
                migration.checksum.as_ref() == checksum,
                "{directory} version {version} differs from the gateway executable"
            );
        }
        if !allow_pending {
            ensure!(
                expected.len() == applied.len(),
                "{directory} ledger has unapplied migrations"
            );
        }
    }
    Ok(())
}

pub async fn migrate() -> Result<()> {
    let mut conn = migration_connection().await?;
    check_migration_ledgers(&mut conn, true).await?;
    sqlx::raw_sql("SET search_path=public,pg_catalog; SET ROLE parity_migrator")
        .execute(&mut conn)
        .await?;
    let result = CATALOG.run_direct(&mut conn).await;
    sqlx::raw_sql("RESET ROLE; RESET search_path")
        .execute(&mut conn)
        .await?;
    result?;
    sqlx::raw_sql("DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='parity_execution') THEN CREATE ROLE parity_execution NOLOGIN; END IF; END $$;
        CREATE SCHEMA IF NOT EXISTS execution_migrations; REVOKE ALL ON SCHEMA execution_migrations FROM PUBLIC;
        SET search_path=execution_migrations,pg_catalog").execute(&mut conn).await?;
    EXECUTION.run_direct(&mut conn).await?;
    sqlx::raw_sql("CREATE SCHEMA IF NOT EXISTS portfolio_migrations; REVOKE ALL ON SCHEMA portfolio_migrations FROM PUBLIC;
        SET search_path=portfolio_migrations,pg_catalog").execute(&mut conn).await?;
    PORTFOLIO.run_direct(&mut conn).await?;
    sqlx::raw_sql(
        "CREATE SCHEMA IF NOT EXISTS eod_migrations;
        REVOKE ALL ON SCHEMA eod_migrations FROM PUBLIC;
        SET search_path=eod_migrations,public,reference,pg_catalog",
    )
    .execute(&mut conn)
    .await?;
    EOD.run_direct(&mut conn).await?;
    migrate_artwork(&mut conn).await?;
    retire_catalogue(&mut conn).await?;
    check_migration_ledgers(&mut conn, false).await?;
    println!("PARITY_DEV_MIGRATED");
    Ok(())
}

pub(super) async fn migrate_artwork(conn: &mut PgConnection) -> Result<()> {
    sqlx::raw_sql(
        "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='parity_asset_writer')
          THEN CREATE ROLE parity_asset_writer NOLOGIN; END IF; END $$;
        CREATE SCHEMA IF NOT EXISTS asset_migrations;
        REVOKE ALL ON SCHEMA asset_migrations FROM PUBLIC;
        SET search_path=asset_migrations,pg_catalog",
    )
    .execute(&mut *conn)
    .await?;
    let result = ASSETS.run_direct(conn).await;
    sqlx::query("RESET search_path").execute(conn).await?;
    result?;
    Ok(())
}

pub(super) async fn retire_catalogue(conn: &mut PgConnection) -> Result<()> {
    sqlx::raw_sql(
        "CREATE SCHEMA IF NOT EXISTS scope_migrations;
        REVOKE ALL ON SCHEMA scope_migrations FROM PUBLIC;
        SET search_path=scope_migrations,pg_catalog",
    )
    .execute(&mut *conn)
    .await?;
    let result = SCOPE.run_direct(conn).await;
    sqlx::query("RESET search_path").execute(conn).await?;
    result?;
    Ok(())
}

pub(super) async fn data_pool() -> Result<PgPool> {
    let url = Zeroizing::new(
        std::env::var("PARITY_DEV_DATA_URL").context("development data settings missing")?,
    );
    let options = url
        .parse::<PgConnectOptions>()
        .map_err(|_| anyhow::anyhow!("invalid development data settings"))?
        .options([
            ("statement_timeout", "2500ms"),
            ("lock_timeout", "750ms"),
            ("synchronous_commit", "on"),
        ]);
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .acquire_timeout(Duration::from_secs(3))
        .connect_with(options)
        .await
        .map_err(|_| anyhow::anyhow!("cannot open restricted development data connection"))?;
    let valid:bool=sqlx::query_scalar("SELECT current_database()='parity_development' AND
       coalesce(host(inet_server_addr())='127.0.0.1',false) AND current_setting('fsync')='on' AND
       current_setting('server_version_num')='180007' AND EXISTS(SELECT FROM pg_extension WHERE extname='timescaledb' AND extversion='2.32.1')
       AND to_regclass('instrument.derivative_contract') IS NULL
       AND to_regnamespace('scope_migrations') IS NOT NULL
       AND pg_has_role(current_user,'parity_dev_data','USAGE') AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)
       FROM pg_roles WHERE rolname=current_user")
        .fetch_one(&pool).await?;
    ensure!(
        valid,
        "unexpected development connection or database version"
    );
    Ok(pool)
}

pub async fn import(args: Import) -> Result<()> {
    let db = data_pool().await?;
    let source_scope = source_scope(&db).await?;
    let history = eod::Store::new(db, None);
    let route = history.route(args.route).await?;
    let receipt = if args.research {
        let rows: Vec<eod::ResearchInput> = eod::read_manifest(&args.file)?;
        history
            .persist_research(&source_scope, &route, &rows)
            .await?
    } else {
        let rows = eod::read_import(&args.file)?;
        history.persist(&source_scope, &route, &rows).await?
    };
    println!("{}", serde_json::to_string(&receipt)?);
    Ok(())
}

struct App {
    source_scope: String,
    db: PgPool,
    history: eod::Store,
    cursors: hmac::Key,
    logos: Option<Arc<assets::Store>>,
    upstox_scope_file: Option<PathBuf>,
}

pub async fn run(args: DevelopmentArgs) -> Result<()> {
    ensure!(
        args.listen.ip() == Ipv4Addr::LOCALHOST,
        "development gateway requires IPv4 loopback"
    );
    let db = data_pool().await?;
    let cursor_material = Zeroizing::new(
        std::env::var("PARITY_DEV_CURSOR_KEY").context("missing development cursor key")?,
    );
    let mut key = Zeroizing::new([0_u8; 32]);
    hex::decode_to_slice(cursor_material.as_bytes(), key.as_mut())
        .map_err(|_| anyhow::anyhow!("invalid cursor key"))?;
    let provider = args
        .tejhq_quota
        .as_deref()
        .map(|directory| {
            let api_key = Zeroizing::new(
                std::env::var("TEJHQ_API_KEY").context("missing TejHQ DPAPI credential")?,
            );
            Ok::<_, anyhow::Error>(Arc::new(tejhq::Client::open(
                directory,
                Some(api_key.as_str()),
            )?))
        })
        .transpose()?;
    let mut history = eod::Store::new(db.clone(), provider);
    if let Some(file) = args.synthetic_bars {
        let route = args.synthetic_route.context("synthetic route required")?;
        history = history.with_fixture(route, eod::read_manifest(&file)?)?;
    }
    let logos = std::env::var_os("PARITY_ASSET_ROOT").and_then(|root| {
        assets::Store::open(&PathBuf::from(root))
            .inspect_err(|_| eprintln!("Development logo manifest unavailable"))
            .ok()
    });
    let state = Arc::new(App {
        source_scope: source_scope(&db).await?,
        db: db.clone(),
        history,
        logos: logos.clone(),
        upstox_scope_file: args.upstox_scope_file,
        cursors: hmac::Key::new(hmac::HMAC_SHA256, key.as_slice()),
    });
    let mut routes = Router::new()
        .route("/dev/health", get(health))
        .route("/mobile/v2/catalogue-generation", get(generation))
        .route(
            "/mobile/v2/upstox-quote-scope/{instrument}/{listing}",
            get(upstox_quote_scope),
        )
        .route("/dev/eod/snapshot", post(snapshot))
        .route("/mobile/v2/search", get(search))
        .route("/mobile/v2/instruments/{instrument}", get(detail))
        .route("/mobile/v2/charts/{instrument}", get(chart))
        .route("/mobile/v2/nav/{instrument}", get(nav))
        .route("/mobile/v2/ipos", get(ipo_search))
        .route("/mobile/v2/ipos/{issue}", get(ipo_detail))
        .route("/mobile/v2/research/{instrument}", get(research))
        .route(
            "/mobile/v2/watchlists/{list}",
            get(watchlist).post(change_watchlist),
        )
        .route(
            "/mobile/v2/watchlists",
            get(watchlists).post(create_watchlist),
        )
        .route(
            "/mobile/v2/watchlists/{list}/delete",
            post(delete_watchlist),
        )
        .route("/mobile/v2/orders", get(orders))
        .route(
            "/mobile/v2/watchlists/{list}/rename",
            post(rename_watchlist),
        )
        .route("/mobile/v2/portfolio", get(portfolio))
        .route("/mobile/v2/execution", post(disabled))
        .with_state(state);
    if let Some(logos) = logos {
        routes = routes.merge(logos.router());
    }
    let listener = TcpListener::bind(args.listen).await?;
    println!("PARITY_DEV_READY {}", listener.local_addr()?);
    super::local_http::serve(
        routes,
        listener,
        gateway::transport::server_tls(&args.cert, &args.key)?,
        args.stop_file,
    )
    .await
}

async fn upstox_quote_scope(
    State(app): State<Arc<App>>,
    Path((instrument, listing)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Response {
    let unavailable = || error(StatusCode::NOT_FOUND, &headers, "quote_scope_unavailable");
    let Some(file) = &app.upstox_scope_file else {
        return unavailable();
    };
    let Ok(scope) = eod::read_manifest::<super::upstox::LiveScope>(file) else {
        return unavailable();
    };
    if !scope.selections.contains(&(instrument, listing)) {
        return unavailable();
    }
    let permitted = sqlx::query_scalar::<_, bool>(
        "SELECT ops.catalog_version()=$1 AND EXISTS (
            SELECT FROM source.dataset d JOIN source.provider p ON p.id=d.provider_id
            WHERE d.id=$2 AND p.id=$3 AND d.code='market-data-v3' AND p.code='upstox'
              AND 3=(SELECT count(*) FROM source.dataset_permission g WHERE g.dataset_id=d.id
                AND g.scope_code=$4 AND g.use_code IN ('receive','process','display') AND g.decision='allow'
                AND upper_inf(g.recorded_during) AND g.effective_during @> statement_timestamp())
        )",
    ).bind(scope.catalog_version).bind(scope.source.dataset).bind(scope.source.provider).bind(&app.source_scope)
     .fetch_one(&app.db).await.unwrap_or(false);
    if !permitted {
        return unavailable();
    }
    let forming = scope.forming && sqlx::query_scalar::<_, bool>("SELECT EXISTS(
        SELECT FROM source.dataset_permission WHERE dataset_id=$1 AND scope_code=$2 AND use_code='derive'
          AND decision='allow' AND upper_inf(recorded_during) AND effective_during @> statement_timestamp())")
        .bind(scope.source.dataset).bind(&app.source_scope).fetch_one(&app.db).await.unwrap_or(false);
    answer(
        StatusCode::OK,
        &headers,
        json!({"generation":scope.generation,"provider":scope.source.provider,
        "dataset":scope.source.dataset,"stream":scope.source.stream,"forming":forming,
        "daily_forming":forming && scope.daily_forming}),
    )
}

pub(super) async fn source_scope(db: &PgPool) -> Result<String> {
    Ok(
        sqlx::query_scalar("SELECT scope_code::text FROM local_workspace.account WHERE singleton")
            .fetch_one(db)
            .await?,
    )
}

async fn health(State(app): State<Arc<App>>) -> StatusCode {
    if sqlx::query("SELECT 1 FROM history_slice.eod_route LIMIT 1")
        .execute(&app.db)
        .await
        .is_ok()
    {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

fn answer(status: StatusCode, headers: &HeaderMap, payload: Value) -> Response {
    let request_id = headers
        .get("x-request-id")
        .and_then(|header| header.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok())
        .unwrap_or_default();
    (
        status,
        [("cache-control", "no-store")],
        Json(json!({"version":1,"request_id":request_id,"data":payload})),
    )
        .into_response()
}

fn error(status: StatusCode, headers: &HeaderMap, kind: &str) -> Response {
    answer(status, headers, json!({"error":kind}))
}

async fn disabled(headers: HeaderMap) -> Response {
    error(StatusCode::FORBIDDEN, &headers, "execution_disabled")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotRequest {
    exchange: String,
    date: Option<NaiveDate>,
}

async fn snapshot(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(request): Json<SnapshotRequest>,
) -> Response {
    let exchange = match request.exchange.as_str() {
        "NSE" => tejhq::Exchange::Nse,
        "BSE" => tejhq::Exchange::Bse,
        _ => return error(StatusCode::BAD_REQUEST, &headers, "unsupported_exchange"),
    };
    match app
        .history
        .sync_snapshot(&app.source_scope, exchange, request.date)
        .await
    {
        Ok(receipt) => answer(StatusCode::OK, &headers, json!(receipt)),
        Err(failure) if failure.is::<eod::Denied>() => {
            error(StatusCode::FORBIDDEN, &headers, "snapshot_scope_denied")
        }
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            &headers,
            "snapshot_unavailable",
        ),
    }
}

#[derive(Deserialize, Default)]
struct Catalogue {
    q: Option<String>,
    listing: Option<Uuid>,
    cursor: Option<String>,
    venue: Option<String>,
    kind: Option<String>,
    segment: Option<Uuid>,
    #[serde(skip)]
    reference: Option<Uuid>,
}

#[derive(Deserialize, Serialize)]
struct MarketCursor {
    anchor: Uuid,
    reference: bool,
    generation: Uuid,
    filter: [u8; 32],
}

#[derive(Debug)]
struct InvalidMarketCursor;

impl std::fmt::Display for InvalidMarketCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid or stale market cursor")
    }
}

impl std::error::Error for InvalidMarketCursor {}

async fn listings(
    app: &App,
    args: &Catalogue,
    ids: Option<&[Uuid]>,
) -> Result<(Uuid, Option<String>, Vec<Value>)> {
    let q = args.q.as_deref().unwrap_or("").trim();
    ensure!(
        q.chars().count() <= 100 && !q.chars().any(char::is_control),
        "invalid search"
    );
    let q = q.to_uppercase();
    let pattern = format!(
        "%{}%",
        q.replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_")
    );
    let venue = args
        .venue
        .as_ref()
        .map(|v| v.trim().to_uppercase())
        .map(|v| Uuid::parse_str(&v).map_or(v, |id| id.to_string()));
    let kind = args
        .kind
        .as_ref()
        .map(|v| v.trim().to_lowercase().replace('_', ""));
    ensure!(
        venue.as_ref().is_none_or(|v| v.len() <= 36) && kind.as_ref().is_none_or(|v| v.len() <= 32),
        "invalid search filter"
    );
    let filter_input = serde_json::to_vec(&(
        &q,
        &venue,
        &kind,
        args.segment,
        args.listing,
        args.reference,
    ))?;
    let filter = sha2::Sha256::digest(filter_input).into();
    let cursor = args
        .cursor
        .as_deref()
        .map(|token| {
            let value: MarketCursor =
                open_token(&app.cursors, token).map_err(|_| InvalidMarketCursor)?;
            if value.filter != filter {
                return Err(InvalidMarketCursor);
            }
            Ok(value)
        })
        .transpose()?;
    let (generation, mut rows): (Uuid, Vec<Value>) = sqlx::query_as(concat!(
        "SELECT local_workspace.market_generation($1),ARRAY(SELECT entry FROM (",
        include_str!("development_catalogue.sql"),
        ") AS listed(row_key,entry))"
    ))
    .bind(&app.source_scope)
    .bind(q)
    .bind(args.listing)
    .bind(cursor.as_ref().map(|v| v.anchor))
    .bind(ids)
    .bind(if ids.is_some() { 100_i64 } else { 31 })
    .bind(venue)
    .bind(kind)
    .bind(args.segment)
    .bind(pattern)
    .bind(args.reference)
    .bind(cursor.as_ref().is_some_and(|v| v.reference))
    .fetch_one(&app.db)
    .await?;
    if cursor.is_some_and(|v| v.generation != generation) {
        return Err(InvalidMarketCursor.into());
    }
    let next = if ids.is_none() && rows.len() > 30 {
        rows.truncate(30);
        let last = rows.last().context("missing page anchor")?;
        let listing = last["listing"].as_str();
        let anchor = listing
            .or_else(|| last["instrument"].as_str())
            .context("missing catalogue identity")?;
        Some(issue_token(
            &app.cursors,
            &MarketCursor {
                anchor: Uuid::parse_str(anchor)?,
                reference: listing.is_none(),
                generation,
                filter,
            },
        )?)
    } else {
        None
    };
    for value in &mut rows {
        if let Some(logo) = app.logos.as_ref().and_then(|store| {
            value["instrument"]
                .as_str()
                .and_then(|id| Uuid::parse_str(id).ok())
                .and_then(|id| store.logos(id))
        }) {
            value["logos"] = json!(logo);
        }
    }
    Ok((generation, next, rows))
}

async fn catalogue_generation(app: &App) -> Result<Uuid> {
    Ok(
        sqlx::query_scalar("SELECT local_workspace.market_generation($1)")
            .bind(&app.source_scope)
            .fetch_one(&app.db)
            .await?,
    )
}

async fn generation(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    match catalogue_generation(&app).await {
        Ok(value) => answer(StatusCode::OK, &headers, json!({"generation":value})),
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            &headers,
            "catalog_unavailable",
        ),
    }
}

#[derive(Deserialize)]
struct NavQuery {
    dataset: Uuid,
    from: NaiveDate,
    through: NaiveDate,
    recorded_at: Option<chrono::DateTime<Utc>>,
}

async fn nav(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(instrument): Path<Uuid>,
    Query(q): Query<NavQuery>,
) -> Response {
    if !(0..=365).contains(&(q.through - q.from).num_days())
        || q.recorded_at.is_some_and(|v| v > Utc::now())
    {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            &headers,
            "invalid_nav_range",
        );
    }
    let result: Result<Option<Value>, sqlx::Error> =
        sqlx::query_scalar(include_str!("development_nav.sql"))
            .bind(&app.source_scope)
            .bind(instrument)
            .bind(q.dataset)
            .bind(q.from)
            .bind(q.through)
            .bind(q.recorded_at)
            .fetch_one(&app.db)
            .await;
    match result {
        Ok(Some(rows)) => answer(
            StatusCode::OK,
            &headers,
            json!({"instrument":instrument,"dataset":q.dataset,"rows":rows}),
        ),
        Ok(None) => error(StatusCode::NOT_FOUND, &headers, "nav_unavailable"),
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, &headers, "nav_unavailable"),
    }
}

#[derive(Deserialize)]
struct IpoQuery {
    q: Option<String>,
    cursor: Option<String>,
    effective_at: Option<chrono::DateTime<Utc>>,
    recorded_at: Option<chrono::DateTime<Utc>>,
}

#[derive(Deserialize, Serialize)]
struct IpoCursor {
    issue: Uuid,
    generation: Uuid,
    filter: [u8; 32],
}

async fn ipo_search(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Query(args): Query<IpoQuery>,
) -> Response {
    ipo_response(&app, &headers, None, args).await
}

async fn ipo_detail(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(issue): Path<Uuid>,
    Query(args): Query<IpoQuery>,
) -> Response {
    ipo_response(&app, &headers, Some(issue), args).await
}

async fn ipo_response(
    app: &App,
    headers: &HeaderMap,
    issue: Option<Uuid>,
    args: IpoQuery,
) -> Response {
    let q = args.q.as_deref().unwrap_or_default().trim();
    if q.chars().count() > 100
        || q.chars().any(char::is_control)
        || args.recorded_at.is_some_and(|v| v > Utc::now())
        || issue.is_some() && (args.cursor.is_some() || !q.is_empty())
    {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            headers,
            "invalid_ipo_filter",
        );
    }
    let pattern = if q.is_empty() {
        String::new()
    } else {
        format!(
            "%{}%",
            q.replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_")
        )
    };
    // Keep effective and recorded query semantics tied to the cursor and distinguish it from other routes.
    let filter = sha2::Sha256::digest(format!(
        "ipo:{:?}:{:?}:{q}",
        args.effective_at, args.recorded_at
    ))
    .into();
    let cursor = if let Some(raw) = &args.cursor {
        match open_token::<IpoCursor>(&app.cursors, raw) {
            Ok(cursor) if cursor.filter == filter => Some(cursor),
            _ => return error(StatusCode::CONFLICT, headers, "invalid_cursor"),
        }
    } else {
        None
    };
    let result: Result<(Uuid, Vec<Value>), sqlx::Error> =
        sqlx::query_as(include_str!("development_ipo.sql"))
            .bind(&app.source_scope)
            .bind(args.effective_at)
            .bind(args.recorded_at)
            .bind(issue)
            .bind(cursor.as_ref().map(|v| v.issue))
            .bind(pattern)
            .fetch_one(&app.db)
            .await;
    let Ok((generation, mut rows)) = result else {
        return error(StatusCode::SERVICE_UNAVAILABLE, headers, "ipo_unavailable");
    };
    if cursor.is_some_and(|v| v.generation != generation) {
        return error(StatusCode::CONFLICT, headers, "invalid_cursor");
    }
    if issue.is_some() {
        return match rows.pop() {
            Some(row) => answer(
                StatusCode::OK,
                headers,
                json!({"row":row,"generation":generation}),
            ),
            None => error(StatusCode::NOT_FOUND, headers, "ipo_unavailable"),
        };
    }
    let next = if rows.len() > 30 {
        rows.truncate(30);
        let token = rows
            .last()
            .and_then(|row| row["issue"].as_str())
            .and_then(|value| Uuid::parse_str(value).ok())
            .and_then(|issue| {
                issue_token(
                    &app.cursors,
                    &IpoCursor {
                        issue,
                        generation,
                        filter,
                    },
                )
                .ok()
            });
        let Some(token) = token else {
            return error(StatusCode::SERVICE_UNAVAILABLE, headers, "ipo_unavailable");
        };
        Some(token)
    } else {
        None
    };
    answer(
        StatusCode::OK,
        headers,
        json!({"rows":rows,"cursor":next,"generation":generation}),
    )
}

async fn search(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Query(request): Query<Catalogue>,
) -> Response {
    let (generation, next, rows) = match listings(&app, &request, None).await {
        Ok(page) => page,
        Err(e) if e.is::<InvalidMarketCursor>() => {
            return error(StatusCode::CONFLICT, &headers, "invalid_cursor");
        }
        Err(_) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                &headers,
                "catalog_unavailable",
            );
        }
    };
    answer(
        StatusCode::OK,
        &headers,
        json!({"rows":rows,"cursor":next,"partial":false,"generation":generation}),
    )
}

async fn detail(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(instrument): Path<Uuid>,
    Query(mut request): Query<Catalogue>,
) -> Response {
    if request.listing.is_none() {
        request.reference = Some(instrument);
    }
    let Ok((generation, _, rows)) = listings(&app, &request, None).await else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            &headers,
            "catalog_unavailable",
        );
    };
    match rows.into_iter().find(|row| {
        row.get("instrument").and_then(Value::as_str) == Some(instrument.to_string().as_str())
    }) {
        Some(row) => answer(
            StatusCode::OK,
            &headers,
            json!({"row":row,"generation":generation}),
        ),
        None => error(StatusCode::NOT_FOUND, &headers, "instrument_unavailable"),
    }
}

#[derive(Deserialize)]
struct ChartRequest {
    listing: Option<Uuid>,
    frame: Option<u8>,
    cursor: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct Cursor {
    listing: Uuid,
    instrument: Uuid,
    frame: u8,
    before: NaiveDate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    minute_before: Option<chrono::DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    daily_archive: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    chart_frames: Option<(i64, Vec<u8>)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    history_revision: Option<Uuid>,
    expiry: i64,
}

impl Cursor {
    fn issue(&self, key: &hmac::Key) -> Result<String> {
        issue_token(key, self)
    }

    fn open(value: &str, key: &hmac::Key) -> Result<Self> {
        let cursor: Self = open_token(key, value)?;
        ensure!(cursor.expiry >= Utc::now().timestamp(), "cursor expired");
        Ok(cursor)
    }
}

fn issue_token(key: &hmac::Key, value: &impl Serialize) -> Result<String> {
    let payload = serde_json::to_vec(value)?;
    Ok(format!(
        "{}.{}",
        hex::encode(&payload),
        hex::encode(hmac::sign(key, &payload))
    ))
}

fn open_token<T: serde::de::DeserializeOwned>(key: &hmac::Key, value: &str) -> Result<T> {
    ensure!(value.len() <= 1024, "invalid cursor");
    let (payload, tag) = value.split_once('.').context("invalid cursor")?;
    let payload = hex::decode(payload)?;
    hmac::verify(key, &payload, &hex::decode(tag)?)
        .map_err(|_| anyhow::anyhow!("invalid cursor"))?;
    Ok(serde_json::from_slice(&payload)?)
}

async fn chart(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(instrument): Path<Uuid>,
    Query(request): Query<ChartRequest>,
) -> Response {
    let frame = request.frame.unwrap_or(13);
    let Some(listing) = request.listing else {
        return benchmark_chart(&app, &headers, instrument, frame, request.cursor.as_deref()).await;
    };
    let revision = match history_revision(&app.db, instrument).await {
        Ok(revision) => revision,
        Err(_) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                &headers,
                "history_unavailable",
            );
        }
    };
    if revision.is_some()
        && headers
            .get("x-parity-chart-revisions")
            .is_none_or(|value| value != "1")
    {
        return error(
            StatusCode::CONFLICT,
            &headers,
            "history_client_revision_required",
        );
    }
    let response = cash_chart(
        &app,
        &headers,
        (instrument, listing),
        frame,
        request.cursor,
        revision,
    )
    .await;
    if response.status().is_success() {
        match history_revision(&app.db, instrument).await {
            Ok(after) if revision == after => {}
            _ => {
                return error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    &headers,
                    "history_revision_changed",
                );
            }
        }
    }
    response
}

pub(super) async fn history_revision(db: &PgPool, instrument: Uuid) -> Result<Option<Uuid>> {
    Ok(
        sqlx::query_scalar("SELECT history_slice.history_revision($1)")
            .bind(instrument)
            .fetch_one(db)
            .await?,
    )
}

async fn cash_chart(
    app: &App,
    headers: &HeaderMap,
    (instrument, listing): (Uuid, Uuid),
    frame: u8,
    cursor: Option<String>,
    revision: Option<Uuid>,
) -> Response {
    let started = std::time::Instant::now();
    let denied = || error(StatusCode::FORBIDDEN, headers, "history_denied");
    if !matches!(frame, 13..=16) && eod::minutes::timeframe(frame).is_none() {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            headers,
            "timeframe_unsupported",
        );
    }
    let before = if let Some(cursor) = cursor {
        match Cursor::open(&cursor, &app.cursors) {
            Ok(cursor)
                if cursor.instrument == instrument
                    && cursor.listing == listing
                    && cursor.frame == frame
                    && cursor.history_revision == revision =>
            {
                Some(cursor)
            }
            _ => return error(StatusCode::CONFLICT, headers, "history_cursor"),
        }
    } else {
        None
    };
    // Continuations can reuse recent frame availability. The store still
    // checks current grants and resolves the actual data route on each read.
    let frame_hint = before
        .as_ref()
        .and_then(|cursor| cursor.chart_frames.as_ref())
        .filter(|(until, _)| *until >= Utc::now().timestamp());
    if eod::minutes::timeframe(frame).is_some() {
        let before_cursor_route = before.as_ref().and_then(|cursor| cursor.daily_archive);
        let before = match before.as_ref() {
            Some(cursor) => match cursor.minute_before {
                Some(at) => Some(at),
                None => return error(StatusCode::CONFLICT, headers, "history_cursor"),
            },
            None => None,
        };
        let frame_hint = before_cursor_route.zip(frame_hint);
        return minute_chart(
            app,
            headers,
            (instrument, listing),
            frame,
            before,
            frame_hint,
            revision,
        )
        .await;
    }
    let page = match app
        .history
        .page(
            &app.source_scope,
            listing,
            instrument,
            frame,
            before
                .as_ref()
                .map(|cursor| (cursor.before, cursor.daily_archive)),
            frame_hint.map(|(_, frames)| frames.as_slice()),
        )
        .await
    {
        Ok(Some(page)) => page,
        Ok(None) => return error(StatusCode::NOT_FOUND, headers, "chart_unavailable"),
        Err(failure) if failure.is::<eod::Denied>() => return denied(),
        Err(failure) => {
            eprintln!(
                "daily_chart listing={} frame={frame} error={failure:#}",
                listing
            );
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                headers,
                "history_unavailable",
            );
        }
    };
    let mapping = std::time::Instant::now();
    let rows:Vec<_>=page.rows.iter().map(|candle|json!({
        "start":candle.start,"edition":candle.edition.to_string(),"revision":candle.edition.to_string(),
        "candle":{"end":candle.end,"trading_date":candle.trading_date,"session":null,
          "clipped":false,"calendar_complete":candle.calendar_complete,"open":candle.open.to_string(),"high":candle.high.to_string(),
          "low":candle.low.to_string(),"close":candle.close.to_string(),"volume":candle.volume.to_string(),
          "volume_complete":true,"phase":"Final","quality":{"complete":true,"corrected":false,"unresolved":false,"time":"Provider"}}
    })).collect();
    let provisional_daily: Vec<_> = page.provisional_daily.iter().map(|candle| json!({
        "start":candle.start,
        "candle":{"end":candle.end,"trading_date":candle.trading_date,"session":null,
          "clipped":false,"calendar_complete":true,"open":candle.open.to_string(),"high":candle.high.to_string(),
          "low":candle.low.to_string(),"close":candle.close.to_string(),"volume":candle.volume.to_string(),
          "volume_complete":true,"phase":"Provisional","derived_from_minutes":true,
          "quality":{"complete":false,"corrected":false,"unresolved":false,"time":"Provider"}}
    })).collect();
    let next = page.previous.and_then(|before| {
        Cursor {
            listing,
            instrument,
            frame,
            before,
            minute_before: None,
            daily_archive: page.archive,
            chart_frames: page.archive.map(|_| {
                (
                    frame_hint.map_or_else(|| Utc::now().timestamp() + 300, |(until, _)| *until),
                    page.frames.clone(),
                )
            }),
            history_revision: revision,
            expiry: Utc::now().timestamp() + 300,
        }
        .issue(&app.cursors)
        .ok()
    });
    let route = page.route;
    let mapping_time = mapping.elapsed();
    let minutes = app
        .history
        .available_minutes(&app.source_scope, page.minute_route)
        .await
        .unwrap_or_default();
    let mut frames = minutes.frames;
    frames.extend(page.frames);
    let latest_minute = minutes.latest.map(|bar| {
        json!({"trading_date":bar.trading_date,
        "until":bar.until,"close":bar.close.to_string(),"price_scale":bar.price_scale})
    });
    let forming = page.forming.map(|progress| {
        let candle = progress.candle;
        json!({"start":candle.start,"observed_until":progress.observed_until,"session_end":progress.session_end,
          "candle":{"end":candle.end,"trading_date":candle.trading_date,"session":null,
          "clipped":false,"calendar_complete":false,"open":candle.open.to_string(),"high":candle.high.to_string(),
          "low":candle.low.to_string(),"close":candle.close.to_string(),"opening_known":progress.opening_known,
          "volume":candle.volume.to_string(),"volume_complete":false,"phase":"Provisional",
          "quality":{"complete":false,"corrected":false,"unresolved":false,"time":"Provider"}}})
    });
    let assembly = std::time::Instant::now();
    let count = rows.len();
    let response = answer(
        StatusCode::OK,
        headers,
        json!({
            "generation":route.id,"archive":page.archive,"history_revision":revision,"series":{"instrument":instrument,"listing":listing,
            "source":{"provider":route.provider_id,"dataset":route.dataset_id,"stream":0},
            "method":"AuthoritativeDaily","session_kind":"Regular","specification":route.id,"calendar":route.calendar_id,
            "calendar_revision":1,"price_scale":route.price_scale,"quantity_scale":0},
            "timezone":route.timezone,"rows":rows,"gaps":[],"closures":page.closures,"cursor":next,"frames":frames,
            "source_label":match route.provider_code.as_str() {
                "tejhq" => "TejHQ", "upstox" => "Upstox", _ => "Synthetic development history",
            },
            "last_available":page.last_available,"pending_days":page.pending_days,"end_of_day":true,
            "session_status":page.session,"forming_period":forming,"latest_stored_minute":latest_minute,
            "provisional_daily":provisional_daily
        }),
    );
    let encoding = mapping_time + assembly.elapsed();
    let elapsed = started.elapsed();
    tracing::info!(
        frame,
        rows = count,
        continuation = before.is_some(),
        read_us = elapsed.saturating_sub(encoding).as_micros(),
        encode_us = encoding.as_micros(),
        "served development daily chart"
    );
    chart_timing(
        response,
        elapsed.saturating_sub(encoding),
        encoding,
        elapsed,
    )
}

async fn benchmark_chart(
    app: &App,
    headers: &HeaderMap,
    instrument: Uuid,
    frame: u8,
    cursor: Option<&str>,
) -> Response {
    if frame != 13 {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            headers,
            "timeframe_unsupported",
        );
    }
    let before = if let Some(value) = cursor {
        match Cursor::open(value, &app.cursors) {
            Ok(token)
                if token.instrument == instrument
                    && token.listing.is_nil()
                    && token.frame == frame =>
            {
                Some(token.before)
            }
            _ => return error(StatusCode::CONFLICT, headers, "history_cursor"),
        }
    } else {
        None
    };
    let (route, rows, next) = match app
        .history
        .benchmark_daily_page(&app.source_scope, instrument, before)
        .await
    {
        Ok(Some(page)) => page,
        Ok(None) => return error(StatusCode::NOT_FOUND, headers, "chart_unavailable"),
        Err(failure) if failure.is::<eod::Denied>() => {
            return error(StatusCode::FORBIDDEN, headers, "history_denied");
        }
        Err(failure) => {
            eprintln!("benchmark_chart instrument={instrument} error={failure:#}");
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                headers,
                "history_unavailable",
            );
        }
    };
    let cursor = next.and_then(|before| {
        Cursor {
            listing: Uuid::nil(),
            instrument,
            frame,
            before,
            minute_before: None,
            daily_archive: None,
            chart_frames: None,
            history_revision: None,
            expiry: Utc::now().timestamp() + 300,
        }
        .issue(&app.cursors)
        .ok()
    });
    answer(
        StatusCode::OK,
        headers,
        json!({
            "generation":route.id,"series":{"instrument":instrument,"listing":null,
                "source":{"provider":route.provider,"dataset":route.dataset,"stream":0},
                "method":"AuthoritativeDaily","session_kind":"Regular","specification":route.id,
                "calendar":route.calendar,"calendar_revision":1,"price_scale":route.price_scale,"quantity_scale":0},
            "timezone":route.timezone,"rows":rows,"gaps":[],"closures":[],"cursor":cursor,"frames":[13],
            "source_label":"Upstox index history","end_of_day":true
        }),
    )
}

async fn minute_chart(
    app: &App,
    headers: &HeaderMap,
    (instrument, listing): (Uuid, Uuid),
    frame: u8,
    before: Option<chrono::DateTime<Utc>>,
    frame_hint: Option<(Uuid, &(i64, Vec<u8>))>,
    revision: Option<Uuid>,
) -> Response {
    let started = std::time::Instant::now();
    let page = match app
        .history
        .minute_page(
            &app.source_scope,
            listing,
            instrument,
            frame,
            before,
            frame_hint.map(|(route, (_, frames))| (route, frames.as_slice())),
        )
        .await
    {
        Ok(Some(page)) => page,
        Ok(None) => return error(StatusCode::NOT_FOUND, headers, "chart_unavailable"),
        Err(failure) if failure.is::<eod::Denied>() => {
            return error(StatusCode::FORBIDDEN, headers, "history_denied");
        }
        Err(_) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                headers,
                "history_unavailable",
            );
        }
    };
    let read = started.elapsed();
    let encoding = std::time::Instant::now();
    let rows: Vec<_> = page.rows.iter().map(|bar| json!({
        "start":bar.interval.start,"edition":bar.edition.to_string(),"revision":bar.edition.to_string(),
        "candle":{"end":bar.interval.end,"trading_date":bar.interval.trading_date,"session":bar.interval.session,
          "clipped":bar.interval.clipped,"calendar_complete":bar.interval.calendar_complete,
          "open":bar.open.to_string(),"high":bar.high.to_string(),"low":bar.low.to_string(),"close":bar.close.to_string(),
          "opening_known":bar.opening_known,
          "volume":bar.volume.to_string(),"volume_complete":bar.complete(),"phase":if bar.complete(){"Final"}else{"Provisional"},
          "quality":{"complete":bar.complete(),"corrected":bar.corrected,"unresolved":false,"time":"Provider"}}
    })).collect();
    let next = page.before.and_then(|minute_before| {
        Cursor {
            listing,
            instrument,
            frame,
            before: page.date,
            minute_before: Some(minute_before),
            daily_archive: Some(page.route.id),
            chart_frames: Some((
                frame_hint
                    .filter(|(route, _)| *route == page.route.id)
                    .map_or_else(|| Utc::now().timestamp() + 300, |(_, (until, _))| *until),
                page.daily_frames.clone(),
            )),
            history_revision: revision,
            expiry: Utc::now().timestamp() + 300,
        }
        .issue(&app.cursors)
        .ok()
    });
    let route = page.route;
    let frames: Vec<_> = page
        .minute_frames
        .into_iter()
        .chain(page.daily_frames)
        .collect();
    let count = rows.len();
    let response = answer(
        StatusCode::OK,
        headers,
        json!({
            "generation":page.dataset,"archive":page.archive,"history_revision":revision,"series":{"instrument":instrument,"listing":listing,
            "source":{"provider":route.provider_id,"dataset":page.dataset,"stream":0},"method":"ProviderHistory",
            "session_kind":"Regular","specification":route.id,"calendar":route.calendar_id,"calendar_revision":1,
            "price_scale":route.price_scale,"quantity_scale":0},
            "timezone":route.timezone,"rows":rows,"cursor":next,"gaps":page.gaps,"closures":page.closures,"frames":frames,"source_label":"Upstox",
            "regular_windows":page.regular_windows,
            "last_available":page.date,"missing_minutes":page.missing,"end_of_day":false,
            "session_status":page.session,"awaiting_dated_archive":page.awaiting_dated_archive
        }),
    );
    let encoded = encoding.elapsed();
    tracing::info!(
        frame,
        rows = count,
        continuation = before.is_some(),
        read_us = read.as_micros(),
        encode_us = encoded.as_micros(),
        "served development minute chart"
    );
    chart_timing(response, read, encoded, started.elapsed())
}

fn chart_timing(
    mut response: Response,
    load: Duration,
    encode: Duration,
    total: Duration,
) -> Response {
    let header = format!(
        "history;dur={:.3}, encode;dur={:.3}, gateway;dur={:.3}",
        load.as_secs_f64() * 1_000.0,
        encode.as_secs_f64() * 1_000.0,
        total.as_secs_f64() * 1_000.0
    );
    if let Ok(value) = axum::http::HeaderValue::from_str(&header) {
        response.headers_mut().insert("server-timing", value);
    }
    response
}

#[derive(Deserialize)]
struct Change {
    listing: Uuid,
    add: bool,
}

async fn watchlist(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(list): Path<Uuid>,
) -> Response {
    items(&app, &headers, list, None).await
}

async fn change_watchlist(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(list): Path<Uuid>,
    Json(change): Json<Change>,
) -> Response {
    items(&app, &headers, list, Some(change)).await
}

async fn items(app: &App, headers: &HeaderMap, list: Uuid, change: Option<Change>) -> Response {
    let denied = || error(StatusCode::FORBIDDEN, headers, "watchlist_denied");
    let result = async {
        if let Some(change) = &change
            && change.add
            && listings(app, &Catalogue { listing: Some(change.listing), ..Default::default() }, None)
                .await?.2.is_empty()
        {
            return Ok(None);
        }
        let mut tx = app.db.begin().await?;
        if change.is_some() {
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 93))")
                .bind(list).execute(&mut *tx).await?;
        }
        let exists: Option<Uuid> = sqlx::query_scalar("SELECT id FROM local_workspace.watchlist WHERE id=$1")
            .bind(list).fetch_optional(&mut *tx).await?;
        if exists.is_none() { return Ok::<_, anyhow::Error>(None); }
        if let Some(change) = change {
            if change.add {
                sqlx::query("INSERT INTO local_workspace.watchlist_item(watchlist_id,listing_id)
                   SELECT $1,$2 WHERE (SELECT count(*) FROM local_workspace.watchlist_item WHERE watchlist_id=$1)<100
                   ON CONFLICT DO NOTHING").bind(list).bind(change.listing).execute(&mut *tx).await?;
            } else {
                sqlx::query("DELETE FROM local_workspace.watchlist_item WHERE watchlist_id=$1 AND listing_id=$2")
                    .bind(list).bind(change.listing).execute(&mut *tx).await?;
            }
        }
        type MembershipRow = (Vec<Uuid>, Option<Uuid>, sqlx::types::Json<Vec<(Uuid, Uuid)>>);
        let (ids, reviewed_at, sqlx::types::Json(mut aliases)) = sqlx::query_as::<_,MembershipRow>(
            "WITH members AS (SELECT ARRAY(SELECT listing_id FROM local_workspace.watchlist_item
                  WHERE watchlist_id=$1 ORDER BY listing_id LIMIT 100) ids),
             review AS MATERIALIZED (SELECT ids,(SELECT jsonb_agg(ARRAY[legacy,canonical])
                  FROM local_workspace.reviewed_watchlist_aliases($1,members.ids)) aliases FROM members)
              SELECT ids,CASE WHEN aliases IS NOT NULL THEN local_workspace.market_generation($2) END,
                  coalesce(aliases,'[]'::jsonb) FROM review")
            .bind(list).bind(&app.source_scope).fetch_one(&mut *tx).await?;
        tx.commit().await?;
        let (generation, _, rows) = listings(app, &Catalogue::default(), Some(&ids)).await?;
        if reviewed_at != Some(generation) {
            aliases.clear();
        } else if !aliases.is_empty() {
            let visible = rows.iter().filter_map(|row| row["listing"].as_str())
                .filter_map(|id| Uuid::parse_str(id).ok()).collect::<std::collections::HashSet<_>>();
            aliases.retain(|(_,canonical)|visible.contains(canonical));
        }
        Ok(Some((generation, rows, aliases)))
    }.await;
    match result {
        Ok(Some((generation, rows, aliases))) => answer(
            StatusCode::OK,
            headers,
            json!({"rows":rows,"generation":generation,"reviewed_aliases":aliases}),
        ),
        Ok(None) => denied(),
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            headers,
            "watchlist_unavailable",
        ),
    }
}

async fn watchlists(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    let rows = sqlx::query_scalar::<_, Value>(
        "SELECT jsonb_build_object('id',id,'name',name)
      FROM local_workspace.watchlist ORDER BY name,id LIMIT 100",
    )
    .fetch_all(&app.db)
    .await;
    match rows {
        Ok(rows) => answer(StatusCode::OK, &headers, json!({"watchlists":rows})),
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            &headers,
            "watchlist_unavailable",
        ),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WatchlistName {
    name: String,
}

async fn create_watchlist(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(input): Json<WatchlistName>,
) -> Response {
    let name = input.name.trim();
    if !(1..=80).contains(&name.chars().count()) || name.chars().any(char::is_control) {
        return error(StatusCode::BAD_REQUEST, &headers, "invalid_watchlist_name");
    }
    match sqlx::query_scalar::<_, Uuid>(
        "INSERT INTO local_workspace.watchlist(name) VALUES($1)
        ON CONFLICT DO NOTHING RETURNING id",
    )
    .bind(name)
    .fetch_optional(&app.db)
    .await
    {
        Ok(Some(id)) => answer(StatusCode::OK, &headers, json!({"id":id,"name":name})),
        Ok(None) => error(StatusCode::CONFLICT, &headers, "watchlist_exists"),
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            &headers,
            "watchlist_unavailable",
        ),
    }
}

async fn delete_watchlist(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(list): Path<Uuid>,
) -> Response {
    let result = async {
        let mut tx = app.db.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 93))")
            .bind(list)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM local_workspace.watchlist WHERE id=$1")
            .bind(list)
            .execute(&mut *tx)
            .await?;
        tx.commit().await
    }
    .await;
    match result {
        Ok(_) => answer(StatusCode::OK, &headers, json!({"deleted":true})),
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            &headers,
            "watchlist_unavailable",
        ),
    }
}

async fn rename_watchlist(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(list): Path<Uuid>,
    Json(input): Json<WatchlistName>,
) -> Response {
    let name = input.name.trim();
    if !(1..=80).contains(&name.chars().count()) || name.chars().any(char::is_control) {
        return error(StatusCode::BAD_REQUEST, &headers, "invalid_watchlist_name");
    }
    match sqlx::query_scalar::<_, Uuid>(
        "UPDATE local_workspace.watchlist SET name=$2 WHERE id=$1 RETURNING id",
    )
    .bind(list)
    .bind(name)
    .fetch_optional(&app.db)
    .await
    {
        Ok(Some(id)) => answer(StatusCode::OK, &headers, json!({"id":id,"name":name})),
        Ok(None) => error(StatusCode::NOT_FOUND, &headers, "watchlist_unavailable"),
        Err(sqlx::Error::Database(error_kind)) if error_kind.is_unique_violation() => {
            error(StatusCode::CONFLICT, &headers, "watchlist_exists")
        }
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            &headers,
            "watchlist_unavailable",
        ),
    }
}

async fn orders(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    let rows = sqlx::query_scalar::<_, Value>(
        "SELECT jsonb_build_object('id',id,'account',account,'listing',listing,
            'instrument',instrument,'name',local_workspace.market_name($1,instrument),'status',projection->>'status')
         FROM local_workspace.orders ORDER BY id LIMIT 100",
    )
    .bind(&app.source_scope).fetch_all(&app.db)
    .await;
    match rows {
        Ok(rows) => answer(StatusCode::OK, &headers, json!({"rows":rows})),
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            &headers,
            "orders_unavailable",
        ),
    }
}

async fn portfolio(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    let mut tx = match app.db.begin().await {
        Ok(tx) => tx,
        Err(_) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                &headers,
                "portfolio_unavailable",
            );
        }
    };
    let read = async {
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let books = sqlx::query_scalar::<_, Value>(
            "SELECT to_jsonb(b) FROM local_workspace.books b ORDER BY id LIMIT 100",
        )
        .fetch_all(&mut *tx)
        .await?;
        let holdings = sqlx::query_scalar::<_, Value>(
            "SELECT jsonb_build_object('book',book,'instrument',instrument,'listing',listing,
                'name',local_workspace.market_name($1,instrument),'product',product,'units',payload->>'units','quantity_scale',payload#>>'{terms,quantity_scale}')
            FROM local_workspace.holdings ORDER BY book,instrument,listing_key,product LIMIT 100",
        )
        .bind(&app.source_scope).fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok::<_, sqlx::Error>((books, holdings))
    }
    .await;
    match read {
        Ok((books, holdings)) => answer(
            StatusCode::OK,
            &headers,
            json!({"books":books,"holdings":holdings}),
        ),
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            &headers,
            "portfolio_unavailable",
        ),
    }
}

async fn research(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Path(instrument): Path<Uuid>,
    Query(request): Query<Catalogue>,
) -> Response {
    let Some(listing) = request.listing else {
        return error(StatusCode::NOT_FOUND, &headers, "instrument_unavailable");
    };
    let Ok(records) = app
        .history
        .research(&app.source_scope, listing, instrument)
        .await
    else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            &headers,
            "history_unavailable",
        );
    };
    answer(StatusCode::OK, &headers, json!({"rows":records}))
}
