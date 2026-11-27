use std::{
    str::FromStr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use axum::{
    body::{Body, Bytes},
    extract::{Query as Parameters, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use chrono::Utc;
use parity_db::{execution as e, market_data::Decimal, runtime as r};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{
    Connection, PgConnection,
    postgres::{PgConnectOptions, PgPoolOptions},
    types::Json,
};
use tokio::sync::watch;
use uuid::Uuid;

use super::{Asset, Authorization, Mobile, RequestScope, answer, portfolio};

const LEASE: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) struct Scope {
    pub account: e::Account,
    pub actor: e::Principal,
    subscriber: Uuid,
}

pub(super) struct Api {
    engine: e::Engine<e::synthetic::SyntheticBroker>,
    portfolio: Arc<portfolio::Api>,
    scopes: [Scope; 2],
    sessions: Mutex<[Option<(Uuid, Instant)>; 2]>,
    lifetime: Duration,
    portfolio_streams: Arc<tokio::sync::Semaphore>,
}

fn options(name: &str) -> Result<PgConnectOptions> {
    let opts = PgConnectOptions::from_str(&std::env::var(name)?)
        .map_err(|_| anyhow::anyhow!("invalid fixture database settings"))?;
    let suffix = opts
        .get_database()
        .and_then(|s| s.strip_prefix("parity_test_"));
    ensure!(
        opts.get_host() == "127.0.0.1"
            && opts.get_username() == "parity_test_admin"
            && suffix.is_some_and(|v| v.len() == 32 && v.bytes().all(|b| b.is_ascii_hexdigit())),
        "disposable execution database required"
    );
    Ok(opts)
}

pub(super) async fn prepare(
    db: &mut PgConnection,
    assets: &[Asset],
    generation: Uuid,
) -> Result<Option<Arc<Api>>> {
    if std::env::var_os("PARITY_MOBILE_BROKER_DATABASE_URL").is_none() {
        return Ok(None);
    }
    let writer = options("PARITY_MOBILE_TEST_DATABASE_URL")?;
    let broker = options("PARITY_MOBILE_BROKER_DATABASE_URL")?;
    ensure!(
        writer.get_database() != broker.get_database(),
        "separate broker database required"
    );
    let ttl = match std::env::var("PARITY_MOBILE_SESSION_SECONDS") {
        Ok(value) => value.parse()?,
        Err(_) => 300,
    };
    ensure!(
        (5..=900).contains(&ttl),
        "invalid synthetic session duration"
    );
    let mut external = PgConnection::connect_with(&broker).await?;
    ensure!(
        sqlx::query_scalar::<_, bool>("SELECT to_regnamespace('synthetic_broker') IS NULL")
            .fetch_one(&mut external)
            .await?,
        "fresh broker database required"
    );

    sqlx::query("RESET ROLE").execute(&mut *db).await?;
    e::migrate_synthetic(db).await?;
    sqlx::raw_sql(
        "CREATE ROLE parity_test_broker NOLOGIN;
         INSERT INTO execution.mutation_origin(system_identifier,database_oid)
         SELECT s.system_identifier,d.oid FROM pg_control_system() s JOIN pg_database d ON d.datname=current_database()
         WHERE NOT EXISTS(SELECT FROM execution.command)",
    ).execute(&mut *db).await?;
    e::synthetic::SyntheticBroker::initialize(&mut external).await?;
    let (provider, namespace, capability, segment, xts, xyq, holding) =
        sqlx::query_as::<_, (Uuid, Uuid, Uuid, Uuid, Uuid, Uuid, Uuid)>(
            "SELECT md5('reference-fixture')::uuid,md5('provider-token')::uuid,
         md5('execution-synthetic-capability')::uuid,md5('reference-fixture-segment')::uuid,
         md5('fixture-xts')::uuid,md5('exec-xyq')::uuid,md5('exec-listing-equity')::uuid",
        )
        .fetch_one(&mut *db)
        .await?;
    let operator = e::Principal(Uuid::from_u128(77));
    let scopes = [1, 2].map(|slot| Scope {
        account: e::Account {
            tenant: Uuid::from_u128(10 + slot),
            id: Uuid::from_u128(20 + slot),
        },
        actor: e::Principal(Uuid::from_u128(30 + slot)),
        subscriber: Uuid::from_u128(40 + slot),
    });
    for scope in scopes {
        let a = scope.account;
        sqlx::query("INSERT INTO execution.account(tenant,id,provider) VALUES($1,$2,$3)")
            .bind(a.tenant)
            .bind(a.id)
            .bind(provider)
            .execute(&mut *db)
            .await?;
        sqlx::query(
            "INSERT INTO execution.account_grant(tenant,account,principal,listing,expires_at)
             SELECT DISTINCT $1,$2,p.actor,v.listing_id,clock_timestamp()+interval '2 hours'
             FROM instrument.provider_availability v CROSS JOIN (SELECT unnest($4::uuid[]) actor) p
             WHERE v.capability_id=$3 AND v.listing_id IS NOT NULL",
        )
        .bind(a.tenant)
        .bind(a.id)
        .bind(capability)
        .bind([scope.actor.0, operator.0])
        .execute(&mut *db)
        .await?;
        sqlx::query(
            "INSERT INTO execution.subscriber(id,tenant,account,principal) VALUES($1,$2,$3,$4)",
        )
        .bind(scope.subscriber)
        .bind(a.tenant)
        .bind(a.id)
        .bind(scope.actor.0)
        .execute(&mut *db)
        .await?;
        let balances = [xts, xyq]
            .into_iter()
            .map(|currency| e::ReportedBalance {
                currency,
                available_funds: Some(Decimal::new(
                    if a.id == scopes[0].account.id {
                        2500125
                    } else {
                        1000750
                    },
                    3,
                )),
                available_margin: Some(Decimal::new(200000, 2)),
                utilized_margin: Some(Decimal::new(0, 2)),
                margin_requirement: None,
            })
            .collect();
        let observation = e::AccountReport {
            account: a,
            provider,
            observed_at: Utc::now(),
            balances,
            positions: vec![],
            holdings: vec![e::ReportedHolding {
                listing: holding,
                currency: xts,
                quantity: Decimal::new(25, 0),
            }],
        };
        sqlx::query("INSERT INTO synthetic_broker.account_observation VALUES($1,$2)")
            .bind(a.id)
            .bind(Json(observation))
            .execute(&mut external)
            .await?;
    }
    let portfolio = portfolio::Api::prepare(
        db,
        writer.clone(),
        generation,
        scopes.map(|s| (s.account, s.actor)),
    )
    .await?;
    let route = e::Route {
        provider: r::ProviderRoute {
            provider,
            namespace,
            capability,
            purpose: r::ProviderPurpose::Execution,
        },
        scope: r::Scope::Segment(segment),
        catalog_age: Duration::from_secs(1000),
    };
    sqlx::query("SET ROLE parity_app").execute(&mut *db).await?;
    let catalog = Arc::new(r::CatalogStore::new(
        r::Limits::default(),
        vec![route.provider],
    ));
    catalog.refresh(db).await?;
    let pool = PgPoolOptions::new()
        .max_connections(6)
        .acquire_timeout(Duration::from_secs(2))
        .connect_with(writer.options([("role", "parity_execution"), ("statement_timeout", "2200")]))
        .await?;
    let broker_pool = PgPoolOptions::new()
        .max_connections(3)
        .acquire_timeout(Duration::from_secs(2))
        .connect_with(broker.options([
            ("role", "parity_test_broker"),
            ("statement_timeout", "1800"),
        ]))
        .await?;
    let prices = assets
        .iter()
        .filter_map(|a| {
            Some((
                a.listing?,
                decimal(a.tick.as_ref()?)
                    .ok()?
                    .at(a.scales?.0)
                    .ok()?
                    .checked_mul(400)?,
            ))
        })
        .collect();
    Ok(Some(Arc::new(Api {
        engine: e::Engine::new(
            e::ExecutionStore::new(pool, catalog, route),
            e::synthetic::SyntheticBroker::new(broker_pool, true).with_mobile_ioc_prices(prices),
            operator,
        ),
        scopes,
        portfolio,
        sessions: Mutex::default(),
        lifetime: Duration::from_secs(ttl),
        portfolio_streams: Arc::new(tokio::sync::Semaphore::new(4)),
    })))
}

impl Api {
    pub(super) fn member(&self, actor: e::Principal) -> Option<Scope> {
        self.scopes
            .iter()
            .copied()
            .find(|scope| scope.actor == actor)
    }

    pub(super) async fn listings(&self, scope: Scope) -> Result<Vec<Uuid>> {
        self.engine
            .store
            .mobile_listings(scope.actor, scope.account)
            .await
    }

    pub(super) async fn stream_permitted(&self, scope: Scope) -> Result<()> {
        self.listings(scope).await?;
        self.portfolio
            .permit_account(scope.account, scope.actor)
            .await
    }

    pub(super) fn portfolio(&self) -> &Arc<portfolio::Api> {
        &self.portfolio
    }
    pub(super) async fn run(&self, mut stop: watch::Receiver<bool>) {
        let mut next_tick = Instant::now();
        while !*stop.borrow() {
            let result = async {
                self.engine.reconcile_next().await?;
                self.engine.recover_report_gap().await?;
                self.engine.work_once().await?;
                if Instant::now() >= next_tick {
                    for s in self.scopes {
                        self.engine
                            .mobile_counterparty_tick(s.actor, s.account)
                            .await?;
                    }
                    next_tick = Instant::now() + Duration::from_millis(250);
                }
                Ok::<_, anyhow::Error>(())
            }
            .await;
            let pause = if result.is_ok() { 25 } else { 500 };
            if result.is_err() {
                eprintln!("MOBILE_EXECUTION_WORKER_RETRY");
            }
            tokio::select! {
                _=stop.changed()=>break,
                _=tokio::time::sleep(Duration::from_millis(pause))=>(),
            }
        }
    }

    fn slot(&self, token: Uuid) -> Option<usize> {
        let now = Instant::now();
        self.sessions
            .lock()
            .unwrap()
            .iter()
            .position(|entry| entry.is_some_and(|(id, expiry)| id == token && now < expiry))
    }

    async fn command(
        &self,
        s: Scope,
        catalog: &Mobile,
        key: Uuid,
        generation: Uuid,
        act: Mutation,
    ) -> Result<Value> {
        ensure!(
            !key.is_nil() && key.get_version_num() == 4,
            e::Denial::InvalidTerms
        );
        let recover = !self
            .engine
            .store
            .mobile_commands(s.actor, s.account, Some(key))
            .await?
            .is_empty();
        if !recover && (generation != catalog.catalog.generation() || !catalog.current()) {
            return Err(e::Denial::StaleCatalog.into());
        }
        let action = match act {
            Mutation::Place {
                instrument,
                listing,
                specification,
                publication,
                side,
                instruction,
                terms,
            } => {
                if !recover {
                    self.validate_spec(s, instrument, listing, specification, publication)
                        .await?;
                }
                e::Action::PlaceOrder {
                    instrument,
                    listing,
                    side,
                    instruction,
                    terms: terms.parse()?,
                }
            }
            Mutation::Exit {
                instrument,
                listing,
                specification,
                publication,
                side,
                product,
                quantity,
                expected_position,
            } => {
                if !recover {
                    self.validate_spec(s, instrument, listing, specification, publication)
                        .await?;
                }
                e::Action::ExitPosition {
                    instrument,
                    listing,
                    side,
                    product,
                    quantity: decimal(&quantity)?,
                    expected_position: decimal(&expected_position)?,
                }
            }
            Mutation::Amend {
                order,
                expected,
                terms,
            } => e::Action::AmendOrder {
                order,
                expected,
                terms: terms.parse()?,
            },
            Mutation::Cancel { order, expected } => e::Action::Cancel { order, expected },
        };
        Ok(json!(
            self.engine
                .accept(
                    s.actor,
                    e::Command {
                        key,
                        account: s.account,
                        action
                    }
                )
                .await?
        ))
    }

    async fn validate_spec(
        &self,
        s: Scope,
        instrument: Uuid,
        listing: Uuid,
        specification: Uuid,
        publication: i64,
    ) -> Result<()> {
        let ticket = self
            .engine
            .mobile_ticket(s.actor, s.account, instrument, listing)
            .await?;
        ensure!(
            ticket.specification == specification && ticket.publication == publication,
            e::Denial::StaleCatalog
        );
        Ok(())
    }

    async fn dispatch(&self, s: Scope, req: Operation, catalog: &Mobile) -> Result<Value> {
        let store = &self.engine.store;
        Ok(match req {
            Operation::Ticket {
                instrument,
                listing,
            } => json!(
                self.engine
                    .mobile_ticket(s.actor, s.account, instrument, listing)
                    .await?
            ),
            Operation::Orders { after, order } => json!(
                store
                    .mobile_orders(s.actor, s.account, after.unwrap_or_default(), order, 32)
                    .await?
            ),
            Operation::Events { order, after } => json!(
                store
                    .mobile_events(s.actor, s.account, order, after.unwrap_or(0))
                    .await?
            ),
            Operation::Commands { key } => {
                json!(store.mobile_commands(s.actor, s.account, key).await?)
            }
            Operation::Mutate {
                key,
                generation,
                action,
            } => self.command(s, catalog, key, generation, action).await?,
            Operation::Claim => {
                let events = store
                    .claim_subscriber(s.actor, s.account, s.subscriber, 32, LEASE)
                    .await?;
                json!(events.into_iter().map(|e| json!({"id":e.id,"claim":e.claim,"order":e.order_id,
                    "sequence":e.sequence,"version":e.version,"kind":e.kind,"recorded_at":e.recorded_at,
                    "status":e.payload.status,"quality":e.payload.quality})).collect::<Vec<_>>())
            }
            Operation::Ack { event, claim } => json!(
                store
                    .acknowledge_subscriber(s.actor, s.account, s.subscriber, event, claim)
                    .await?
            ),
            Operation::Account { listing } => {
                let report = self
                    .engine
                    .broker_account(s.actor, s.account, listing, Duration::from_secs(900))
                    .await?;
                let balances: Vec<_> = report.balances.iter().map(|b| json!({"currency":b.currency,
                    "available_funds":wire(b.available_funds),"available_margin":wire(b.available_margin),
                    "utilized_margin":wire(b.utilized_margin),"margin_requirement":wire(b.margin_requirement)})).collect();
                let positions: Vec<_> = report
                    .positions
                    .iter()
                    .map(|p| {
                        json!({"listing":p.listing,"currency":p.currency,
                    "product":p.product,"quantity":wire(Some(p.quantity))})
                    })
                    .collect();
                let holdings: Vec<_> = report
                    .holdings
                    .iter()
                    .map(|h| {
                        json!({"listing":h.listing,"currency":h.currency,
                    "quantity":wire(Some(h.quantity))})
                    })
                    .collect();
                json!({"account":report.account.id,"source":"synthetic_broker","observed_at":report.observed_at,
                    "balances":balances,"positions":positions,"holdings":holdings})
            }
            Operation::Fills { order } => {
                let history = self
                    .engine
                    .broker_order_history(s.actor, s.account, order)
                    .await?;
                json!(history.into_iter().filter_map(|r| r.fill.map(|f| json!({"id":f.id,"sequence":r.sequence,
                    "price":f.price.to_string(),"quantity":f.quantity.to_string(),"effective_at":r.effective_at}))).collect::<Vec<_>>())
            }
            Operation::Portfolio { query } => {
                self.portfolio.query(s.account, s.actor, query).await?
            }
            Operation::Login { .. } | Operation::Logout => unreachable!(),
        })
    }
}

fn decimal(value: &str) -> Result<Decimal> {
    value.parse().map_err(|_| e::Denial::InvalidTerms.into())
}

fn wire(value: Option<Decimal>) -> Option<Value> {
    value.map(|d| json!({"coefficient":d.coefficient.to_string(),"scale":d.scale}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u16,
    request_id: Uuid,
    request: Operation,
}

#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    Login {
        slot: usize,
    },
    Logout,
    Ticket {
        instrument: Uuid,
        listing: Uuid,
    },
    Orders {
        after: Option<Uuid>,
        order: Option<Uuid>,
    },
    Events {
        order: Uuid,
        after: Option<i64>,
    },
    Commands {
        key: Option<Uuid>,
    },
    Mutate {
        key: Uuid,
        generation: Uuid,
        action: Mutation,
    },
    Claim,
    Ack {
        event: Uuid,
        claim: Uuid,
    },
    Account {
        listing: Uuid,
    },
    Fills {
        order: Uuid,
    },
    Portfolio {
        query: portfolio::Query,
    },
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Mutation {
    Place {
        instrument: Uuid,
        listing: Uuid,
        specification: Uuid,
        publication: i64,
        side: e::Side,
        instruction: e::Instruction,
        terms: Terms,
    },
    Exit {
        instrument: Uuid,
        listing: Uuid,
        specification: Uuid,
        publication: i64,
        side: e::Side,
        product: e::Product,
        quantity: String,
        expected_position: String,
    },
    Amend {
        order: Uuid,
        expected: i64,
        terms: Terms,
    },
    Cancel {
        order: Uuid,
        expected: i64,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Terms {
    quantity: String,
    limit: Option<String>,
    trigger: Option<String>,
}

impl Terms {
    fn parse(self) -> Result<e::OrderRequest> {
        Ok(e::OrderRequest {
            quantity: decimal(&self.quantity)?,
            limit: self.limit.as_deref().map(decimal).transpose()?,
            trigger: self.trigger.as_deref().map(decimal).transpose()?,
        })
    }
}

fn failure(id: Uuid, status: StatusCode, error: &str) -> Response {
    answer(status, id, json!({"error":error}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Resume {
    epoch: Uuid,
    after: i64,
    market: u64,
}

struct Subscription {
    app: Arc<Mobile>,
    api: Arc<Api>,
    scope: Scope,
    proof: SubscriptionProof,
    id: Uuid,
    resume: Resume,
    expires: Instant,
    delay: Duration,
    done: bool,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

enum SubscriptionProof {
    Fixture(Uuid, usize),
    Identity(zeroize::Zeroizing<String>),
}

impl Subscription {
    async fn authorized(&self) -> bool {
        match (&self.proof, &self.app.authorization) {
            (SubscriptionProof::Fixture(token, slot), Authorization::Fixture(_)) => {
                self.api.slot(*token) == Some(*slot)
            }
            (SubscriptionProof::Identity(token), Authorization::Identity(identity)) => {
                self.app
                    .resolve(identity, token)
                    .await
                    .is_ok_and(|scope| scope.actor == self.scope.actor)
                    && self.api.stream_permitted(self.scope).await.is_ok()
            }
            _ => false,
        }
    }

    async fn next(
        mut self,
    ) -> Option<(std::result::Result<Bytes, std::convert::Infallible>, Self)> {
        if self.done || Instant::now() >= self.expires {
            return None;
        }
        tokio::time::sleep(self.delay).await;
        let scope = self.scope;
        let result = if self.authorized().await && self.app.current() {
            self.api
                .portfolio
                .query(
                    scope.account,
                    scope.actor,
                    portfolio::Query::Delta {
                        epoch: self.resume.epoch,
                        after: self.resume.after,
                        market: self.resume.market,
                    },
                )
                .await
        } else {
            Err(parity_db::portfolio::Fault::Scope.into())
        };
        let envelope = match result {
            Ok(delta) if self.authorized().await && self.app.current() => {
                let head = delta["head"].as_i64()?;
                let through = delta["through"].as_i64()?;
                self.resume.after = through;
                if let Some(market) = delta["display"]["market"].as_u64() {
                    self.resume.market = market;
                }
                self.delay = Duration::from_millis(if through < head { 15 } else { 250 });
                json!({"version":1,"request_id":self.id,"data":delta})
            }
            fault => {
                self.done = true;
                let status = if !self.authorized().await {
                    401
                } else if matches!(
                    fault.as_ref().err().and_then(|e| e.downcast_ref()),
                    Some(parity_db::portfolio::Fault::Scope)
                ) {
                    403
                } else {
                    409
                };
                json!({"version":1,"request_id":self.id,"status":status})
            }
        };
        let mut line = serde_json::to_vec(&envelope).ok()?;
        if line.len() >= 65_536 {
            return None;
        }
        line.push(b'\n');
        Some((Ok(Bytes::from(line)), self))
    }
}

pub(super) async fn portfolio_stream(
    State(app): State<Arc<Mobile>>,
    headers: HeaderMap,
    Parameters(resume): Parameters<Resume>,
) -> Response {
    let RequestScope { id, scope } = match app.request(&headers).await {
        Ok(call) => call,
        Err(response) => return *response,
    };
    let Some(api) = app.execution.clone() else {
        return failure(id, StatusCode::NOT_FOUND, "execution_disabled");
    };
    let (scope, proof) = if let Some(scope) = scope {
        if api.stream_permitted(scope).await.is_err() {
            return failure(id, StatusCode::FORBIDDEN, "unauthorized");
        }
        if !app.current()
            || api
                .portfolio
                .query(
                    scope.account,
                    scope.actor,
                    portfolio::Query::Delta {
                        epoch: resume.epoch,
                        after: resume.after,
                        market: resume.market,
                    },
                )
                .await
                .is_err()
        {
            return failure(id, StatusCode::CONFLICT, "portfolio_resnapshot");
        }
        let Ok(bearer) = parity_db::identity::http::bearer(&headers) else {
            return failure(id, StatusCode::UNAUTHORIZED, "session_unavailable");
        };
        (
            scope,
            SubscriptionProof::Identity(zeroize::Zeroizing::new(bearer.to_owned())),
        )
    } else {
        let Some((token, slot)) = fixture_slot(&api, &headers) else {
            return failure(id, StatusCode::UNAUTHORIZED, "session_unavailable");
        };
        (api.scopes[slot], SubscriptionProof::Fixture(token, slot))
    };
    let Ok(permit) = api.portfolio_streams.clone().try_acquire_owned() else {
        return failure(id, StatusCode::TOO_MANY_REQUESTS, "busy");
    };
    let sub = Subscription {
        app,
        api,
        scope,
        proof,
        id,
        resume,
        expires: Instant::now() + Duration::from_secs(2),
        delay: Duration::ZERO,
        done: false,
        _permit: permit,
    };
    (
        StatusCode::OK,
        [
            ("Content-Type", "application/x-ndjson"),
            ("Cache-Control", "no-store"),
        ],
        Body::from_stream(futures_util::stream::unfold(sub, Subscription::next)),
    )
        .into_response()
}

fn fixture_slot(api: &Api, headers: &HeaderMap) -> Option<(Uuid, usize)> {
    let token = headers
        .get("x-fixture-session")?
        .to_str()
        .ok()?
        .parse()
        .ok()?;
    Some((token, api.slot(token)?))
}

pub(super) async fn request(
    State(state): State<Arc<Mobile>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let RequestScope { id, scope } = match state.request(&headers).await {
        Ok(call) => call,
        Err(response) => return *response,
    };
    let Some(api) = &state.execution else {
        return failure(id, StatusCode::NOT_FOUND, "execution_disabled");
    };
    let Ok(envelope) = serde_json::from_slice::<Envelope>(&body) else {
        return failure(id, StatusCode::BAD_REQUEST, "invalid_request");
    };
    if envelope.version != 1 || envelope.request_id != id {
        return failure(id, StatusCode::BAD_REQUEST, "invalid_envelope");
    }
    if let Operation::Login { slot } = envelope.request
        && scope.is_none()
        && slot < 2
    {
        let token = Uuid::new_v4();
        api.sessions.lock().unwrap()[slot] = Some((token, Instant::now() + api.lifetime));
        return answer(
            StatusCode::OK,
            id,
            json!({"session":token,"account":api.scopes[slot].account.id,
            "expires_in":api.lifetime.as_secs(),"synthetic":true}),
        );
    }
    let result = if let Some(scope) = scope {
        if matches!(
            envelope.request,
            Operation::Login { .. } | Operation::Logout
        ) {
            return failure(id, StatusCode::FORBIDDEN, "fixture_auth_disabled");
        }
        if api.listings(scope).await.is_err() {
            return failure(id, StatusCode::FORBIDDEN, "unauthorized");
        }
        let command_gate = if matches!(envelope.request, Operation::Mutate { .. }) {
            let Authorization::Identity(identity) = &state.authorization else {
                unreachable!()
            };
            let Ok(bearer) = parity_db::identity::http::bearer(&headers) else {
                return failure(id, StatusCode::UNAUTHORIZED, "session_unavailable");
            };
            let Ok(gate) = identity.financial_command(bearer, scope.actor).await else {
                return failure(id, StatusCode::FORBIDDEN, "unauthorized");
            };
            Some(gate)
        } else {
            None
        };
        let result = api.dispatch(scope, envelope.request, &state).await;
        if let Some(gate) = command_gate
            && gate.commit().await.is_err()
        {
            return failure(id, StatusCode::SERVICE_UNAVAILABLE, "execution_unavailable");
        }
        if !state.request(&headers).await.is_ok_and(|call| {
            call.scope
                .is_some_and(|current| current.actor == scope.actor)
        }) || api.listings(scope).await.is_err()
        {
            return failure(id, StatusCode::FORBIDDEN, "unauthorized");
        }
        result
    } else {
        let Some((token, slot)) = fixture_slot(api, &headers) else {
            return failure(id, StatusCode::UNAUTHORIZED, "session_unavailable");
        };
        if matches!(envelope.request, Operation::Logout) {
            let mut sessions = api.sessions.lock().unwrap();
            if sessions[slot].is_some_and(|(id, _)| id == token) {
                sessions[slot] = None;
            }
            return answer(StatusCode::OK, id, json!(true));
        }
        if matches!(envelope.request, Operation::Login { .. }) {
            return failure(id, StatusCode::BAD_REQUEST, "invalid_account_slot");
        }
        let result = api
            .dispatch(api.scopes[slot], envelope.request, &state)
            .await;
        if api.slot(token) != Some(slot) {
            return failure(id, StatusCode::UNAUTHORIZED, "session_unavailable");
        }
        result
    };
    match result {
        Ok(data) => answer(StatusCode::OK, id, data),
        Err(error) => match error.downcast_ref::<e::Denial>() {
            Some(e::Denial::Unauthorized) => failure(id, StatusCode::FORBIDDEN, "unauthorized"),
            Some(e::Denial::OrderUnavailable) => {
                failure(id, StatusCode::NOT_FOUND, "order_unavailable")
            }
            Some(e::Denial::Busy) => failure(id, StatusCode::TOO_MANY_REQUESTS, "busy"),
            Some(e::Denial::UnknownOutcome) => failure(id, StatusCode::CONFLICT, "unknown_outcome"),
            Some(
                denial @ (e::Denial::Conflict | e::Denial::StaleOrder | e::Denial::StaleCatalog),
            ) => failure(id, StatusCode::CONFLICT, &denial.to_string()),
            Some(
                denial @ (e::Denial::BrokerUnavailable
                | e::Denial::BrokerStale
                | e::Denial::BrokerConflict
                | e::Denial::RestoreFenced),
            ) => failure(id, StatusCode::SERVICE_UNAVAILABLE, &denial.to_string()),
            Some(denial) => failure(id, StatusCode::UNPROCESSABLE_ENTITY, &denial.to_string()),
            None => match error.downcast_ref::<parity_db::portfolio::Fault>() {
                Some(parity_db::portfolio::Fault::Scope) => {
                    failure(id, StatusCode::FORBIDDEN, "unauthorized")
                }
                Some(parity_db::portfolio::Fault::Conflict) => {
                    failure(id, StatusCode::CONFLICT, "portfolio_resnapshot")
                }
                Some(parity_db::portfolio::Fault::Invalid) => {
                    failure(id, StatusCode::BAD_REQUEST, "invalid_portfolio_query")
                }
                _ => failure(id, StatusCode::SERVICE_UNAVAILABLE, "execution_unavailable"),
            },
        },
    }
}
