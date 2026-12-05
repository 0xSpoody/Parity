use std::{
    path::{Path, PathBuf},
    process::{Command as Process, Stdio},
    str::FromStr,
    sync::Arc,
};

use sqlx::{
    Connection, PgConnection, PgPool,
    migrate::Migrator,
    postgres::{PgConnectOptions, PgPoolOptions},
};

use super::*;
use crate::{
    execution::{
        Action, Capability, RequestTerms, Route, Side, Status, migrate_synthetic,
        synthetic::{Script, SyntheticBroker},
    },
    runtime::{CatalogStore, Limits, ProviderPurpose, ProviderRoute, Scope},
};

const EXECUTION_URL: &str = "PARITY_EXECUTION_TEST_DATABASE_URL";
const BROKER_URL: &str = "PARITY_SYNTHETIC_BROKER_TEST_DATABASE_URL";
const CHILD: &str = "PARITY_EXECUTION_TEST_CHILD";
#[path = "expanded_tests.rs"]
mod expanded;
#[path = "profile_tests.rs"]
mod profile;
#[path = "protocol_tests.rs"]
mod protocol;
#[path = "restore_tests.rs"]
mod restore;

fn options(variable: &str) -> PgConnectOptions {
    let value =
        PgConnectOptions::from_str(&std::env::var(variable).expect("use the isolated launcher"))
            .unwrap();
    let name = value
        .get_database()
        .unwrap()
        .strip_prefix("parity_test_")
        .unwrap();
    assert_eq!(name.len(), 32);
    assert!(name.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(value.get_host(), "127.0.0.1");
    assert_eq!(value.get_username(), "parity_test_admin");
    value.options([("statement_timeout", "10000"), ("lock_timeout", "3000")])
}

async fn pool(options: PgConnectOptions) -> PgPool {
    PgPoolOptions::new()
        .max_connections(8)
        .acquire_timeout(Duration::from_secs(3))
        .connect_with(options)
        .await
        .unwrap()
}

fn execution_options() -> PgConnectOptions {
    options(EXECUTION_URL)
        .username("parity_test_execution")
        .password(&std::env::var("PARITY_EXECUTION_TEST_WRITER_PASSWORD").unwrap())
}

fn broker_options() -> PgConnectOptions {
    options(BROKER_URL)
        .username("parity_test_broker")
        .password(&std::env::var("PARITY_EXECUTION_TEST_BROKER_PASSWORD").unwrap())
}

async fn fixture_ids(db: &PgPool) -> (Uuid, Uuid, Route) {
    let (instrument, listing, provider, namespace, capability, segment) =
        sqlx::query_as::<_, (Uuid, Uuid, Uuid, Uuid, Uuid, Uuid)>(
            "SELECT md5('execution-instrument')::uuid,md5('execution-listing')::uuid,
             md5('reference-fixture')::uuid,md5('provider-token')::uuid,
             md5('execution-synthetic-capability')::uuid,md5('reference-fixture-segment')::uuid",
        )
        .fetch_one(db)
        .await
        .unwrap();
    (
        instrument,
        listing,
        Route {
            provider: ProviderRoute {
                provider,
                namespace,
                capability,
                purpose: ProviderPurpose::Execution,
            },
            scope: Scope::Segment(segment),
            catalog_age: Duration::from_secs(300),
        },
    )
}

async fn new_engine(admin: &PgPool, searchable: bool) -> Engine<SyntheticBroker> {
    new_engine_at(
        admin,
        searchable,
        options(EXECUTION_URL).get_database().unwrap(),
    )
    .await
}

async fn new_engine_at(
    admin: &PgPool,
    searchable: bool,
    database: &str,
) -> Engine<SyntheticBroker> {
    let (_, _, route) = fixture_ids(admin).await;
    let catalog = Arc::new(CatalogStore::new(Limits::default(), vec![route.provider]));
    let mut reader = PgConnection::connect_with(
        &options(EXECUTION_URL)
            .database(database)
            .username("parity_test_app"),
    )
    .await
    .unwrap();
    catalog.refresh(&mut reader).await.unwrap();
    Engine::new(
        ExecutionStore::new(
            pool(execution_options().database(database)).await,
            catalog,
            route,
        ),
        SyntheticBroker::new(pool(broker_options()).await, searchable),
        operator(),
    )
}

fn operator() -> Principal {
    Principal(Uuid::from_u128(77))
}

async fn initialize(admin: &PgPool, mock: &PgPool) {
    let mut db = admin.acquire().await.unwrap();
    sqlx::raw_sql(
        "DO $$ BEGIN EXECUTE format('GRANT TEMPORARY ON DATABASE %I TO parity_migrator',current_database()); END $$;",
    ).execute(&mut *db).await.unwrap();
    sqlx::query("SET ROLE parity_migrator")
        .execute(&mut *db)
        .await
        .unwrap();
    let old = Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
        .await
        .unwrap();
    old.run_direct(&mut *db).await.unwrap();
    for file in [
        include_str!("../../tests/sql/import_registry.sql"),
        include_str!("../../tests/sql/reference_registry.sql"),
        include_str!("../../tests/sql/execution_catalog.sql"),
        include_str!("../../tests/sql/execution_assets.sql"),
    ] {
        sqlx::raw_sql(file).execute(&mut *db).await.unwrap();
    }
    sqlx::query("RESET ROLE").execute(&mut *db).await.unwrap();
    sqlx::raw_sql(
        "DO $$ BEGIN EXECUTE format('REVOKE TEMPORARY ON DATABASE %I FROM parity_migrator',current_database()); END $$;
         CREATE SCHEMA execution_migrations; SET search_path=execution_migrations,pg_catalog",
    ).execute(&mut *db).await.unwrap();
    let mut legacy = sqlx::migrate!("./execution-migrations");
    legacy.migrations.to_mut().truncate(1);
    legacy.run_direct(&mut *db).await.unwrap();
    sqlx::raw_sql(
        "RESET search_path;
         INSERT INTO execution.account(tenant,id,provider)
         VALUES(md5('legacy-tenant')::uuid,md5('legacy-account')::uuid,md5('reference-fixture')::uuid);
         INSERT INTO execution.orders(id,tenant,account,instrument,listing,binding,projection,sequence)
         VALUES(md5('legacy-order')::uuid,md5('legacy-tenant')::uuid,md5('legacy-account')::uuid,
                md5('execution-instrument')::uuid,md5('execution-listing')::uuid,'{}',
                jsonb_build_object('working',jsonb_build_object('total',5,'limit',10025)),1);
         INSERT INTO execution.terms_revision VALUES(md5('legacy-order')::uuid,0,NULL,5,100.25)",
    ).execute(&mut *db).await.unwrap();
    migrate_synthetic(&mut db).await.unwrap();
    migrate_synthetic(&mut db).await.unwrap();
    let can_mutate: bool = sqlx::query_scalar("SELECT execution.mutations_allowed()")
        .fetch_one(&mut *db)
        .await
        .unwrap();
    assert!(
        !can_mutate,
        "migration must never authorize a restored database"
    );
    sqlx::query(
        "INSERT INTO execution.mutation_origin(system_identifier,database_oid)
         SELECT s.system_identifier,d.oid FROM pg_catalog.pg_control_system() s
         JOIN pg_catalog.pg_database d ON d.datname=pg_catalog.current_database()
         WHERE NOT EXISTS(SELECT FROM execution.command)",
    )
    .execute(&mut *db)
    .await
    .unwrap();
    let rights: (bool, bool, bool) = sqlx::query_as(
        "SELECT has_table_privilege('parity_execution','execution.mutation_origin','INSERT,UPDATE'),
                has_function_privilege('parity_execution','execution.mutations_allowed()','EXECUTE'),
                has_table_privilege('parity_execution','execution.subscriber','INSERT,UPDATE')",
    ).fetch_one(&mut *db).await.unwrap();
    assert_eq!(rights, (false, true, false));
    let (Json(legacy),shape):(Json<Terms>,bool)=sqlx::query_as(
        "SELECT projection->'working', order_type='limit' AND quantity=5 AND limit_price=100.25 AND trigger_price IS NULL
         FROM execution.orders o JOIN execution.terms_revision t ON t.order_id=o.id
         WHERE o.id=md5('legacy-order')::uuid",
    ).fetch_one(&mut *db).await.unwrap();
    assert!(shape && legacy.limit == Some(10025) && legacy.trigger.is_none());
    let migrations: (i64,i64,i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM public._sqlx_migrations WHERE success),
         (SELECT count(*) FROM execution_migrations._sqlx_migrations WHERE success),
         (SELECT count(*) FROM pg_tables WHERE schemaname IN ('reference','source','instrument','ops'))",
    ).fetch_one(&mut *db).await.unwrap();
    assert_eq!(migrations, (35, 10, 80));
    let product_rights: (bool, bool, bool) = sqlx::query_as(
        "SELECT has_column_privilege('parity_execution','instrument.equity_detail','paid_status','SELECT'),
                has_column_privilege('parity_execution','instrument.scheme_profile','vehicle','SELECT'),
                has_table_privilege('parity_execution','instrument.scheme_profile','SELECT,UPDATE')",
    ).fetch_one(&mut *db).await.unwrap();
    assert_eq!(product_rights, (true, true, false));
    let rights: (bool, bool, bool, bool, bool, bool) = sqlx::query_as(
        "SELECT has_table_privilege('parity_execution','execution.command','INSERT'),
         has_column_privilege('parity_execution','execution.command','state','UPDATE'),
         has_column_privilege('parity_execution','execution.command','canonical','UPDATE'),
         has_table_privilege('parity_execution','execution.fill','UPDATE'),
         has_table_privilege('parity_execution','source.artifact','SELECT'),
         has_schema_privilege('parity_app','execution','USAGE')",
    )
    .fetch_one(&mut *db)
    .await
    .unwrap();
    assert_eq!(rights, (true, true, false, false, false, false));
    SyntheticBroker::initialize(&mut mock.acquire().await.unwrap())
        .await
        .unwrap();
    let wrong_db = broker_options().database(options(EXECUTION_URL).get_database().unwrap());
    assert!(PgConnection::connect_with(&wrong_db).await.is_err());
}

async fn add_account(db: &PgPool, n: u128, listing: Uuid, provider: Uuid) -> (Account, Principal) {
    let account = Account {
        tenant: Uuid::from_u128(1 + n / 2),
        id: Uuid::from_u128(100 + n),
    };
    let actor = Principal(Uuid::from_u128(200 + n));
    sqlx::query("INSERT INTO execution.account(tenant,id,provider) VALUES($1,$2,$3)")
        .bind(account.tenant)
        .bind(account.id)
        .bind(provider)
        .execute(db)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO execution.account_grant(tenant,account,principal,listing,expires_at)
                 VALUES($1,$2,$3,$4,clock_timestamp()+interval '1 hour')",
    )
    .bind(account.tenant)
    .bind(account.id)
    .bind(actor.0)
    .bind(listing)
    .execute(db)
    .await
    .unwrap();
    (account, actor)
}

fn terms(qty: &str, limit: &str) -> RequestTerms {
    RequestTerms {
        quantity: qty.parse().unwrap(),
        limit: limit.parse().unwrap(),
    }
}

fn place(account: Account, instrument: Uuid, listing: Uuid, side: Side) -> Command {
    Command {
        key: Uuid::new_v4(),
        account,
        action: Action::Place {
            instrument,
            listing,
            side,
            terms: terms("20", "100.25"),
            capability: Capability::DayLimit,
        },
    }
}

fn change(account: Account, action: Action) -> Command {
    Command {
        key: Uuid::new_v4(),
        account,
        action,
    }
}

fn denied(result: Result<impl Sized>, denial: Denial) {
    assert_eq!(
        result.err().and_then(|e| e.downcast::<Denial>().ok()),
        Some(denial)
    );
}

async fn order(
    engine: &Engine<SyntheticBroker>,
    actor: Principal,
    a: Account,
    receipt: &Receipt,
) -> Projection {
    engine
        .store
        .projection(actor, a, receipt.order)
        .await
        .unwrap()
}

async fn state(admin: &PgPool, receipt: &Receipt) -> (String, Option<String>) {
    sqlx::query_as("SELECT state,disposition FROM execution.command WHERE id=$1")
        .bind(receipt.command)
        .fetch_one(admin)
        .await
        .unwrap()
}

async fn check_financial_oracle(admin: &PgPool, mock: &PgPool) {
    use sqlx::types::BigDecimal;
    type BrokerLedger = (Uuid, Uuid, Uuid, i16, Json<Vec<Report>>);
    let independent: Vec<BrokerLedger> =
        sqlx::query_as("SELECT account,id,currency,quantity_scale,reports FROM synthetic_broker.orders ORDER BY id")
            .fetch_all(mock)
            .await
            .unwrap();
    let currency_fixture: Uuid = sqlx::query_scalar("SELECT md5('exec-xyq')::uuid")
        .fetch_one(admin)
        .await
        .unwrap();
    let mut exact = 0;
    for (account, broker_order, currency, quantity_scale, Json(ledger)) in independent {
        let local: Option<(Uuid,Json<Projection>)> = sqlx::query_as(
            "SELECT o.id,o.projection FROM execution.external_order e JOIN execution.orders o ON e.order_id=o.id
             WHERE e.account=$1 AND e.broker_order=$2",
        ).bind(account).bind(broker_order).fetch_optional(admin).await.unwrap();
        let Some((id, Json(p))) = local else {
            // This deliberately unresolved profile has no searchable key.
            assert_eq!(account, Uuid::from_u128(103));
            continue;
        };
        let final_report = ledger.last().unwrap();
        let original_fills: Vec<_> = ledger.iter().filter_map(|r| r.fill).collect();
        let independent_qty: i64 = original_fills.iter().map(|f| f.quantity).sum();
        let durable: (i64, BigDecimal, Vec<BigDecimal>) = sqlx::query_as(
            "SELECT count(*)::bigint,coalesce(sum(quantity),0)::numeric,
             coalesce(array_agg(price::numeric ORDER BY fill_id),ARRAY[]::numeric[]) FROM execution.fill WHERE order_id=$1",
        ).bind(id).fetch_one(admin).await.unwrap();
        let mut by_id = original_fills.clone();
        by_id.sort_unstable_by_key(|f| f.id);
        assert_eq!(durable.0, i64::try_from(by_id.len()).unwrap());
        assert_eq!(
            durable.1,
            BigDecimal::new(independent_qty.into(), i64::from(quantity_scale))
        );
        let price_scale = if currency == currency_fixture { 3 } else { 2 };
        assert_eq!(
            durable.2,
            by_id
                .iter()
                .map(|f| BigDecimal::new(f.price.into(), price_scale))
                .collect::<Vec<_>>()
        );
        let local_evidence:Vec<Json<Report>>=sqlx::query_scalar(
            "SELECT payload FROM execution.broker_evidence WHERE order_id=$1 ORDER BY broker_sequence",
        ).bind(id).fetch_all(admin).await.unwrap();
        assert_eq!(
            local_evidence.into_iter().map(|j| j.0).collect::<Vec<_>>(),
            ledger
        );
        assert_eq!(
            (p.filled, p.status, p.working, p.broker_sequence),
            (
                independent_qty,
                final_report.status,
                final_report.terms,
                final_report.sequence
            )
        );
        let (events, minimum, maximum): (i64, i64, i64) = sqlx::query_as(
            "SELECT count(*),min(sequence),max(sequence) FROM execution.outbox WHERE order_id=$1",
        )
        .bind(id)
        .fetch_one(admin)
        .await
        .unwrap();
        assert_eq!((events, minimum, maximum), (p.version, 1, p.version));
        exact += 1;
    }
    let unintended: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT account,command FROM synthetic_broker.mutations GROUP BY account,command HAVING count(*)>1) d",
    ).fetch_one(mock).await.unwrap();
    assert_eq!(unintended, 0);
    println!("EXECUTION_ORACLE exact_orders={exact} duplicate_external_mutations={unintended}");
}

#[tokio::test]
#[ignore = "requires the disposable two-database execution fixture"]
async fn integrated() {
    let admin = pool(options(EXECUTION_URL)).await;
    let mock = pool(options(BROKER_URL)).await;
    initialize(&admin, &mock).await;
    let (instrument, listing, route) = fixture_ids(&admin).await;
    let (a, actor) = add_account(&admin, 0, listing, route.provider.provider).await;
    let mut engine = new_engine(&admin, true).await;
    if std::env::var_os("PARITY_EXECUTION_BENCHMARK").is_some() {
        if std::env::var_os("PARITY_EXECUTION_PROTOCOL").is_some() {
            protocol::evaluate(&admin, &mock, instrument, listing, route).await;
            return;
        }
        if std::env::var_os("PARITY_EXECUTION_PROFILE").is_some() {
            if std::env::var_os("PARITY_EXECUTION_EVAL_ACCEPT_WHILE_ARMED").is_some() {
                engine.store.evaluate_queued_admission();
                println!("EXECUTION_EXPERIMENT queue_behind_active_dispatch");
            }
            profile::run(
                &admin,
                &mock,
                &engine,
                instrument,
                listing,
                route.provider.provider,
            )
            .await;
            return;
        }
        benchmark(
            &admin,
            &mock,
            &engine,
            instrument,
            listing,
            route.provider.provider,
        )
        .await;
        return;
    }
    let (other, stranger) = add_account(&admin, 2, listing, route.provider.provider).await;
    let request = place(a, instrument, listing, Side::Buy);
    let absent = Arc::new(CatalogStore::new(Limits::default(), vec![route.provider]));
    let unavailable = ExecutionStore::new(engine.store.pool.clone(), absent.clone(), route);
    denied(
        unavailable
            .accept(actor, request.clone(), engine.broker.capabilities())
            .await,
        Denial::StaleCatalog,
    );
    let mut data_route = route;
    data_route.provider.purpose = ProviderPurpose::MarketData;
    let data_only = ExecutionStore::new(engine.store.pool.clone(), absent, data_route);
    denied(
        data_only
            .accept(actor, request.clone(), engine.broker.capabilities())
            .await,
        Denial::Mapping,
    );
    denied(
        engine.accept(stranger, request.clone()).await,
        Denial::Unauthorized,
    );
    for (q, px) in [
        ("21", "100.25"),
        ("9223372036854775810", "100.25"),
        ("20", "100.24"),
        ("0", "100.25"),
        ("20", "0"),
    ] {
        let bad = change(
            a,
            Action::Place {
                instrument,
                listing,
                side: Side::Buy,
                capability: Capability::DayLimit,
                terms: terms(q, px),
            },
        );
        denied(engine.accept(actor, bad).await, Denial::InvalidTerms);
    }
    denied(
        engine
            .accept(
                actor,
                change(
                    a,
                    Action::Place {
                        instrument,
                        listing,
                        side: Side::Buy,
                        capability: Capability::Other,
                        terms: terms("20", "100.25"),
                    },
                ),
            )
            .await,
        Denial::Unsupported,
    );
    let normalized = Command {
        action: Action::Place {
            instrument,
            listing,
            side: Side::Buy,
            capability: Capability::DayLimit,
            terms: terms("20.00", "100.250"),
        },
        ..request.clone()
    };
    let (first, replay) = tokio::join!(
        engine.accept(actor, request.clone()),
        engine.accept(actor, normalized)
    );
    let receipt = first.unwrap();
    assert_eq!(receipt, replay.unwrap());
    assert_eq!(
        engine
            .store
            .command_status(actor, a, request.key)
            .await
            .unwrap()
            .state,
        crate::execution::CommandState::Accepted,
    );
    denied(
        engine.store.command_status(stranger, a, request.key).await,
        Denial::Unauthorized,
    );
    let conflicting = Command {
        action: Action::Place {
            instrument,
            listing,
            side: Side::Sell,
            capability: Capability::DayLimit,
            terms: terms("20", "100.25"),
        },
        ..request.clone()
    };
    denied(engine.accept(actor, conflicting).await, Denial::Conflict);
    denied(
        engine
            .store
            .projection(stranger, other, receipt.order)
            .await,
        Denial::OrderUnavailable,
    );
    for action in [
        Action::Cancel {
            order: receipt.order,
            expected: 1,
        },
        Action::Amend {
            order: receipt.order,
            expected: 1,
            terms: terms("30", "101.00"),
        },
    ] {
        denied(
            engine.accept(stranger, change(other, action)).await,
            Denial::OrderUnavailable,
        );
    }
    assert_eq!(
        order(&engine, actor, a, &receipt).await.status,
        Status::Unreported
    );
    let mut delivery = engine
        .store
        .claim_outbox(1, Duration::from_millis(20))
        .await
        .unwrap();
    let first = delivery.pop().unwrap();
    assert_eq!((first.order_id, first.sequence), (receipt.order, 1));
    tokio::time::sleep(Duration::from_millis(25)).await;
    let redelivered = engine
        .store
        .claim_outbox(1, Duration::from_secs(5))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(redelivered.id, first.id);
    assert_ne!(redelivered.claim, first.claim);
    assert!(
        !engine
            .store
            .acknowledge_outbox(first.id, first.claim)
            .await
            .unwrap()
    );
    assert!(
        engine
            .store
            .acknowledge_outbox(redelivered.id, redelivered.claim)
            .await
            .unwrap()
    );
    assert_eq!(engine.work_once().await.unwrap().result, Step::Recorded);
    let p = order(&engine, actor, a, &receipt).await;
    assert_eq!(p.status, Status::Registered);
    assert!(p.venue_order.is_none());
    let id = p.broker_order.unwrap();
    let venue = engine.broker.venue_accept(a, id, Utc::now()).await.unwrap();
    engine.receive(venue).await.unwrap();
    let f1 = engine
        .broker
        .fill(a, id, 5, 10000, Utc::now())
        .await
        .unwrap();
    let f2 = engine
        .broker
        .fill(a, id, 5, 10025, Utc::now())
        .await
        .unwrap();
    engine.receive(f2.clone()).await.unwrap();
    let p = order(&engine, actor, a, &receipt).await;
    assert_eq!((p.quality, p.filled), (Quality::Incomplete, 0));
    assert_eq!(engine.recover_report_gap().await.unwrap(), Some(true));
    engine.receive(f1).await.unwrap();
    let p = order(&engine, actor, a, &receipt).await;
    assert_eq!(
        (p.status, p.quality, p.filled),
        (Status::Partial, Quality::Verified, 10)
    );
    engine.receive(f2).await.unwrap();
    assert_eq!(order(&engine, actor, a, &receipt).await, p);
    let cancel = engine
        .accept(
            actor,
            change(
                a,
                Action::Cancel {
                    order: receipt.order,
                    expected: p.version,
                },
            ),
        )
        .await
        .unwrap();
    engine
        .broker
        .script(Script {
            before_mutation_fill: Some((5, 10000)),
            lose_response: true,
            ..Script::default()
        })
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Unknown);
    denied(
        engine
            .accept(actor, request_with_key(request.clone()))
            .await,
        Denial::UnknownOutcome,
    );
    let recovery_started = Instant::now();
    assert_eq!(engine.reconcile_next().await.unwrap(), Some(true));
    println!(
        "EXECUTION_RECONCILE lost_cancel_read_and_commit_us={}",
        recovery_started.elapsed().as_micros()
    );
    assert_eq!(state(&admin, &cancel).await.0, "resolved");
    let p = order(&engine, actor, a, &receipt).await;
    assert_eq!((p.filled, p.status), (15, Status::Canceled));

    let sale = place(a, instrument, listing, Side::Sell);
    let sell = engine.accept(actor, sale.clone()).await.unwrap();
    let equal = engine
        .accept(actor, request_with_key(sale.clone()))
        .await
        .unwrap();
    assert_ne!(sell.order, equal.order);
    assert_eq!(engine.work_once().await.unwrap().result, Step::Recorded);
    assert_eq!(engine.work_once().await.unwrap().result, Step::Recorded);
    let p = order(&engine, actor, a, &sell).await;
    let amendment = engine
        .accept(
            actor,
            change(
                a,
                Action::Amend {
                    order: sell.order,
                    expected: p.version,
                    terms: terms("5", "101.00"),
                },
            ),
        )
        .await
        .unwrap();
    denied(
        engine
            .accept(
                actor,
                change(
                    a,
                    Action::Amend {
                        order: sell.order,
                        expected: p.version,
                        terms: terms("10", "101.00"),
                    },
                ),
            )
            .await,
        Denial::StaleOrder,
    );
    engine
        .broker
        .script(Script {
            before_mutation_fill: Some((10, 10050)),
            ..Script::default()
        })
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Recorded);
    assert_eq!(
        state(&admin, &amendment).await.1.as_deref(),
        Some("broker_invalid_total")
    );
    let p = order(&engine, actor, a, &sell).await;
    let amendment = engine
        .accept(
            actor,
            change(
                a,
                Action::Amend {
                    order: sell.order,
                    expected: p.version,
                    terms: terms("30", "101.00"),
                },
            ),
        )
        .await
        .unwrap();
    engine
        .broker
        .script(Script {
            lose_response: true,
            ..Script::default()
        })
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Unknown);
    assert_eq!(engine.reconcile_next().await.unwrap(), Some(true));
    let p = order(&engine, actor, a, &sell).await;
    assert_eq!(
        (p.working.total, p.working.limit, p.filled, p.terms_revision),
        (30, Some(10100), 10, 2)
    );
    assert_eq!(state(&admin, &amendment).await.0, "resolved");
    let last = engine
        .broker
        .fill(a, p.broker_order.unwrap(), 20, 10125, Utc::now())
        .await
        .unwrap();
    engine.receive(last.clone()).await.unwrap();
    let mut conflict = last;
    conflict.fill.as_mut().unwrap().price += 25;
    assert!(!engine.receive(conflict).await.unwrap());
    assert_eq!(
        (
            order(&engine, actor, a, &sell).await.status,
            order(&engine, actor, a, &sell).await.quality
        ),
        (Status::Filled, Quality::Conflicted)
    );

    let p = order(&engine, actor, a, &equal).await;
    engine
        .receive(
            engine
                .broker
                .expire(a, p.broker_order.unwrap(), Utc::now())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        order(&engine, actor, a, &equal).await.status,
        Status::Expired
    );

    let unknown = engine
        .accept(actor, request_with_key(request.clone()))
        .await
        .unwrap();
    engine
        .broker
        .script(Script {
            lose_response: true,
            ..Script::default()
        })
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Unknown);
    let p = order(&engine, actor, a, &unknown).await;
    assert_eq!(
        (p.status, p.quality),
        (Status::Unreported, Quality::Unknown)
    );
    denied(
        engine
            .accept(
                actor,
                change(
                    a,
                    Action::Cancel {
                        order: unknown.order,
                        expected: p.version,
                    },
                ),
            )
            .await,
        Denial::UnknownOutcome,
    );
    denied(
        engine.set_enabled(stranger, a, false).await,
        Denial::Unauthorized,
    );
    engine.set_enabled(operator(), a, false).await.unwrap();
    assert_eq!(engine.reconcile_next().await.unwrap(), Some(true));
    denied(
        engine
            .accept(actor, request_with_key(request.clone()))
            .await,
        Denial::Disabled,
    );
    engine.set_enabled(operator(), a, true).await.unwrap();

    engine
        .broker
        .script(Script {
            reject_place: true,
            ..Script::default()
        })
        .unwrap();
    let margin = engine
        .accept(actor, request_with_key(request.clone()))
        .await
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Recorded);
    assert_eq!(
        state(&admin, &margin).await.1.as_deref(),
        Some("broker_margin_rejected")
    );
    assert_eq!(
        order(&engine, actor, a, &margin).await.status,
        Status::Rejected
    );
    engine
        .broker
        .script(Script {
            rate_limit: true,
            ..Script::default()
        })
        .unwrap();
    let rate = engine
        .accept(actor, request_with_key(request.clone()))
        .await
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Denied);
    assert_eq!(
        state(&admin, &rate).await.1.as_deref(),
        Some("rate_limited")
    );
    engine.broker.disconnect(true);
    let off = engine
        .accept(actor, request_with_key(request.clone()))
        .await
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Denied);
    assert_eq!(
        state(&admin, &off).await.1.as_deref(),
        Some("session_unavailable")
    );
    engine.broker.disconnect(false);
    atomic_boundaries(&admin, &engine, actor, a, &request).await;
    let _cluster = crash_recovery(&admin, &mock, &engine, actor, a, &request).await;

    let blocked = engine
        .accept(stranger, place(other, instrument, listing, Side::Buy))
        .await
        .unwrap();
    sqlx::query("UPDATE execution.account_grant SET may_place=false WHERE account=$1")
        .bind(other.id)
        .execute(&admin)
        .await
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Denied);
    assert_eq!(state(&admin, &blocked).await.0, "denied");
    denied(
        engine
            .accept(stranger, place(other, instrument, listing, Side::Buy))
            .await,
        Denial::Unauthorized,
    );
    sqlx::query("UPDATE execution.account_grant SET may_place=true WHERE account=$1")
        .bind(other.id)
        .execute(&admin)
        .await
        .unwrap();

    for _ in 0..super::super::store::PENDING_LIMIT {
        engine
            .accept(stranger, place(other, instrument, listing, Side::Buy))
            .await
            .unwrap();
    }
    denied(
        engine
            .accept(stranger, place(other, instrument, listing, Side::Buy))
            .await,
        Denial::Busy,
    );
    engine.set_enabled(operator(), other, false).await.unwrap();
    while engine.work_once().await.unwrap().result == Step::Denied {}

    let (closed_account, closed_actor) =
        add_account(&admin, 3, listing, route.provider.provider).await;
    let blind = new_engine(&admin, false).await;
    let hidden = blind
        .accept(
            closed_actor,
            place(closed_account, instrument, listing, Side::Buy),
        )
        .await
        .unwrap();
    blind
        .broker
        .script(Script {
            lose_response: true,
            ..Script::default()
        })
        .unwrap();
    assert_eq!(blind.work_once().await.unwrap().result, Step::Unknown);
    for _ in 0..3 {
        assert_eq!(blind.reconcile_next().await.unwrap(), Some(false));
        tokio::time::sleep(Duration::from_millis(105)).await;
    }
    assert_eq!(state(&admin, &hidden).await.0, "escalated");
    assert_eq!(blind.work_once().await.unwrap().result, Step::Idle);
    check_financial_oracle(&admin, &mock).await;
    queued_admission_fault(&admin, &mock, &request, route).await;
    expanded::scenarios(&admin, &mock, &engine, route.provider.provider).await;
    restore::scenarios(&admin, &mock, &new_engine(&admin, true).await).await;
    check_financial_oracle(&admin, &mock).await;
    let (stop, watch) = watch::channel(false);
    stop.send(true).unwrap();
    engine.run(watch).await.unwrap();
    println!(
        "EXECUTION_GATE independent_broker_ledger ordered_outbox exact_tick_lot account_isolation"
    );
}

async fn queued_admission_fault(admin: &PgPool, mock: &PgPool, sample: &Command, route: Route) {
    let Action::Place { listing, .. } = sample.action else {
        unreachable!()
    };
    let (account, actor) = add_account(admin, 37, listing, route.provider.provider).await;
    let mut probe = new_engine(admin, true).await;
    probe.store.evaluate_queued_admission();
    let original = Command {
        account,
        ..request_with_key(sample.clone())
    };
    let first = probe.accept(actor, original.clone()).await.unwrap();
    let (_, Some(arm)) = probe.arm().await.unwrap() else {
        panic!("expected one armed mutation")
    };
    let second = probe
        .accept(actor, request_with_key(original.clone()))
        .await
        .unwrap();
    probe
        .broker
        .script(Script {
            lose_response: true,
            ..Script::default()
        })
        .unwrap();
    let (reply, _) = probe.send_if_enabled(&arm).await.unwrap().unwrap();
    assert_eq!(
        probe.persist_response(&arm, reply).await.unwrap(),
        Step::Unknown
    );
    assert_eq!(probe.work_once().await.unwrap().result, Step::Idle);
    assert_eq!(state(admin, &second).await.0, "accepted");
    denied(
        probe.accept(actor, request_with_key(original)).await,
        Denial::UnknownOutcome,
    );
    let writes: i64 =
        sqlx::query_scalar("SELECT count(*) FROM synthetic_broker.mutations WHERE account=$1")
            .bind(account.id)
            .fetch_one(mock)
            .await
            .unwrap();
    assert_eq!(writes, 1);
    assert_eq!(probe.reconcile_next().await.unwrap(), Some(true));
    assert_eq!(state(admin, &first).await.0, "resolved");
    assert_eq!(probe.work_once().await.unwrap().result, Step::Recorded);
    assert_eq!(state(admin, &second).await.0, "resolved");
    println!("EXECUTION_GATE queued_admission_unknown_holds_all_new_dispatch");
}

async fn atomic_boundaries(
    admin: &PgPool,
    engine: &Engine<SyntheticBroker>,
    actor: Principal,
    account: Account,
    request: &Command,
) {
    async fn fail_outbox(admin: &PgPool, kind: &str) {
        sqlx::raw_sql(
            "CREATE OR REPLACE FUNCTION execution.test_fail_outbox() RETURNS trigger
             LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic precommit loss'; END $$;",
        )
        .execute(admin)
        .await
        .unwrap();
        // The trigger's WHEN marker is a fixed fixture value.
        assert!(matches!(kind, "command_accepted" | "broker_report"));
        sqlx::raw_sql(&format!(
            "CREATE TRIGGER test_rollback BEFORE INSERT ON execution.outbox FOR EACH ROW
             WHEN (NEW.kind='{kind}') EXECUTE FUNCTION execution.test_fail_outbox();",
        ))
        .execute(admin)
        .await
        .unwrap();
    }
    let count =
        || sqlx::query_scalar::<_, i64>("SELECT count(*) FROM execution.orders").fetch_one(admin);
    let before = count().await.unwrap();
    let request = request_with_key(request.clone());
    fail_outbox(admin, "command_accepted").await;
    assert!(engine.accept(actor, request.clone()).await.is_err());
    assert_eq!(count().await.unwrap(), before);
    sqlx::query("DROP TRIGGER test_rollback ON execution.outbox")
        .execute(admin)
        .await
        .unwrap();
    let receipt = engine.accept(actor, request).await.unwrap();
    fail_outbox(admin, "broker_report").await;
    assert!(engine.work_once().await.is_err());
    assert_eq!(state(admin, &receipt).await.0, "armed");
    assert_eq!(
        order(engine, actor, account, &receipt)
            .await
            .broker_sequence,
        0
    );
    let facts: i64 =
        sqlx::query_scalar("SELECT count(*) FROM execution.broker_evidence WHERE order_id=$1")
            .bind(receipt.order)
            .fetch_one(admin)
            .await
            .unwrap();
    assert_eq!(facts, 0);
    sqlx::raw_sql("DROP TRIGGER test_rollback ON execution.outbox; DROP FUNCTION execution.test_fail_outbox()")
        .execute(admin).await.unwrap();
    assert_eq!(engine.reconcile_next().await.unwrap(), Some(true));
    assert_eq!(
        order(engine, actor, account, &receipt).await.status,
        Status::Registered
    );
    println!("EXECUTION_GATE command_and_report_atomic_rollback");
}

fn request_with_key(request: Command) -> Command {
    Command {
        key: Uuid::new_v4(),
        ..request
    }
}

fn child_process(mode: &str) -> Process {
    let mut child = Process::new(std::env::current_exe().unwrap());
    child
        .args([
            "--ignored",
            "--exact",
            "execution::worker::tests::interrupted_worker",
        ])
        .env(CHILD, mode);
    child
}

struct RestartedCluster {
    pgctl: PathBuf,
    pgdata: PathBuf,
}

impl Drop for RestartedCluster {
    fn drop(&mut self) {
        // The restarted Windows server can keep an enclosing cargo capture
        // handle open. Stop the owned server before this test process exits.
        let stopped = Process::new(&self.pgctl)
            .args(["stop", "-m", "fast", "-w", "-t", "20", "-D"])
            .arg(&self.pgdata)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success());
        println!("EXECUTION_CLUSTER_STOP success={stopped}");
        if !std::thread::panicking() {
            assert!(stopped, "restarted execution test cluster did not stop");
        }
    }
}

#[tokio::test]
#[ignore = "fault harness child"]
async fn interrupted_worker() {
    let Ok(mode) = std::env::var(CHILD) else {
        return;
    };
    let admin = pool(options(EXECUTION_URL)).await;
    let engine = new_engine(&admin, true).await;
    if mode == "publisher-after-claim" {
        restore::interrupted_publisher(&engine.store).await;
    }
    if mode == "before-send" {
        assert!(engine.arm().await.unwrap().1.is_some());
        // A real process exit after the arm COMMIT, with no broker call.
        std::process::exit(71);
    }
    engine
        .broker
        .script(Script {
            delay: Duration::from_millis(1900),
            ..Script::default()
        })
        .unwrap();
    engine.work_once().await.unwrap();
}

async fn crash_recovery(
    admin: &PgPool,
    mock: &PgPool,
    engine: &Engine<SyntheticBroker>,
    actor: Principal,
    account: Account,
    request: &Command,
) -> RestartedCluster {
    let queued = engine
        .accept(actor, request_with_key(request.clone()))
        .await
        .unwrap();
    let mut child = child_process("after-broker-commit").spawn().unwrap();
    let observed = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM synthetic_broker.mutations WHERE command=$1)",
            )
            .bind(queued.command)
            .fetch_one(mock)
            .await
            .unwrap();
            if exists {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let killed = child.kill();
    let _ = child.wait().unwrap();
    observed.unwrap();
    killed.unwrap();
    assert_eq!(state(admin, &queued).await.0, "armed");
    let restarted = new_engine(admin, true).await;
    assert_eq!(restarted.reconcile_next().await.unwrap(), Some(true));
    assert_eq!(
        order(&restarted, actor, account, &queued).await.status,
        Status::Registered
    );

    // Isolate the negative proof case on a different account so it cannot
    // hold the primary account. A missing search result stays uncertain.
    let (instrument, listing, route) = fixture_ids(admin).await;
    let (separate, separate_actor) = add_account(admin, 4, listing, route.provider.provider).await;
    let armed = restarted
        .accept(
            separate_actor,
            place(separate, instrument, listing, Side::Buy),
        )
        .await
        .unwrap();
    let cut = child_process("before-send").status().unwrap();
    assert_eq!(cut.code(), Some(71));
    assert_eq!(state(admin, &armed).await.0, "armed");
    for _ in 0..3 {
        assert_eq!(restarted.reconcile_next().await.unwrap(), Some(false));
        tokio::time::sleep(Duration::from_millis(105)).await;
    }
    assert_eq!(state(admin, &armed).await.0, "escalated");
    let writes: i64 =
        sqlx::query_scalar("SELECT count(*) FROM synthetic_broker.mutations WHERE command=$1")
            .bind(armed.command)
            .fetch_one(mock)
            .await
            .unwrap();
    assert_eq!(writes, 0);

    let pgdata = PathBuf::from(std::env::var_os("PARITY_EXECUTION_TEST_PGDATA").unwrap());
    assert!(
        pgdata
            .parent()
            .unwrap()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("parity-db-")
    );
    assert_eq!(pgdata.file_name().unwrap(), "data");
    let pgctl = PathBuf::from(std::env::var_os("PARITY_EXECUTION_TEST_PGCTL").unwrap());
    let cluster = RestartedCluster { pgctl, pgdata };
    let restarted_order = restarted
        .accept(actor, request_with_key(request.clone()))
        .await
        .unwrap();
    // A Windows background server can inherit pg_ctl's output handles.
    let control_log =
        std::fs::File::create(cluster.pgdata.parent().unwrap().join("restart.log")).unwrap();
    let status = Process::new(&cluster.pgctl)
        .args(["restart", "-m", "immediate", "-w", "-t", "20", "-D"])
        .arg(&cluster.pgdata)
        .arg("-l")
        .arg(cluster.pgdata.parent().unwrap().join("postgres.log"))
        .stdin(Stdio::null())
        .stdout(control_log.try_clone().unwrap())
        .stderr(control_log)
        .status()
        .unwrap();
    assert!(status.success(), "isolated PostgreSQL restart failed");
    let fresh_admin = pool(options(EXECUTION_URL)).await;
    let fresh_mock = pool(options(BROKER_URL)).await;
    let after_db = new_engine(&fresh_admin, true).await;
    assert_eq!(state(&fresh_admin, &restarted_order).await.0, "accepted");
    assert_eq!(after_db.work_once().await.unwrap().result, Step::Recorded);
    check_financial_oracle(&fresh_admin, &fresh_mock).await;
    println!(
        "EXECUTION_GATE killed_after_external_commit arm_before_send database_immediate_restart"
    );
    cluster
}

async fn benchmark(
    admin: &PgPool,
    mock: &PgPool,
    engine: &Engine<SyntheticBroker>,
    instrument: Uuid,
    listing: Uuid,
    provider: Uuid,
) {
    println!("EXECUTION_BENCH_PROCESS pid={}", std::process::id());
    let mut accounts = Vec::new();
    for n in 10..18 {
        accounts.push(add_account(admin, n, listing, provider).await);
    }
    let wall = Instant::now();
    let mut intake = Vec::new();
    let mut rejected = 0;
    let mut queue_high_water = 0;
    let mut lock_high_water = 0;
    let mut profiles = Vec::new();
    let (stop, watch) = watch::channel(false);
    let load = async {
        for chunk in 0..25 {
            let scheduled = wall + Duration::from_millis(chunk * 80);
            tokio::time::sleep_until(scheduled.into()).await;
            let samples =
                futures_util::future::join_all(accounts.iter().map(|(a, actor)| async move {
                    let start = Instant::now();
                    let request = place(*a, instrument, listing, Side::Buy);
                    let result = engine.accept_profile(*actor, request).await;
                    result.map(|(receipt, validation)| {
                        (
                            start.elapsed().as_micros(),
                            scheduled.elapsed().as_micros(),
                            start.saturating_duration_since(scheduled).as_micros(),
                            validation.as_micros(),
                            receipt,
                        )
                    })
                }))
                .await;
            for sample in samples {
                match sample {
                    Ok(sample) => intake.push(sample),
                    Err(error) if error.downcast_ref::<Denial>() == Some(&Denial::Busy) => {
                        rejected += 1
                    }
                    Err(error) => panic!("unexpected benchmark outcome: {error:#}"),
                }
            }
            let (queue,locks): (i64,i64) = sqlx::query_as(
                "SELECT (SELECT count(*) FROM execution.command WHERE state='accepted'),
                 (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock')",
            ).fetch_one(admin).await.unwrap();
            queue_high_water = queue_high_water.max(queue);
            lock_high_water = lock_high_water.max(locks);
        }
        stop.send(true).unwrap();
    };
    let dispatch = async {
        loop {
            let profile = engine.work_once().await.unwrap();
            if profile.result == Step::Idle {
                if *watch.borrow() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            } else {
                assert_eq!(profile.result, Step::Recorded);
                profiles.push(profile);
            }
        }
    };
    tokio::join!(load, dispatch);
    assert_eq!(intake.len() + rejected, 200);
    assert_eq!(profiles.len(), intake.len());
    let completed = wall.elapsed();
    let max_pending = profiles.iter().map(|p| p.queued.as_micros()).max().unwrap();
    let mut deliveries = Vec::new();
    let mut cursors = std::collections::HashMap::new();
    loop {
        let events = engine
            .store
            .claim_outbox(64, Duration::from_secs(10))
            .await
            .unwrap();
        if events.is_empty() {
            break;
        }
        for event in events {
            let last = cursors.entry(event.order_id).or_insert(0);
            assert_eq!(event.sequence, *last + 1);
            *last = event.sequence;
            let start = Instant::now();
            assert!(
                engine
                    .store
                    .acknowledge_outbox(event.id, event.claim)
                    .await
                    .unwrap()
            );
            deliveries.push(start.elapsed().as_micros());
        }
    }
    assert_eq!(deliveries.len(), 3 * intake.len());
    let outbox_age: i64 = sqlx::query_scalar(
        "SELECT percentile_disc(0.99) WITHIN GROUP
         (ORDER BY (extract(epoch FROM (d.claimed_until - interval '10 seconds' - e.recorded_at))
         * 1000000)::bigint)
         FROM execution.outbox e JOIN execution.outbox_delivery d ON d.event=e.id",
    )
    .fetch_one(admin)
    .await
    .unwrap();
    check_financial_oracle(admin, mock).await;
    let p99 = |mut values: Vec<u128>| {
        values.sort_unstable();
        values[(values.len() * 99).div_ceil(100) - 1]
    };
    println!(
        "EXECUTION_BENCH offered=200 completed={} busy={rejected} nominal_offer_per_s=100 duration_ms={} peak_sampled_pending={queue_high_water} peak_sampled_lock_waiters={lock_high_water} intake_p99_us={} scheduled_intake_p99_us={} scheduling_p99_us={} validation_p99_us={} transaction_start_to_arm_p99_us={} max_transaction_start_to_arm_us={max_pending} arm_p99_us={} send_fence_p99_us={} simulated_broker_p99_us={} report_p99_us={} paused_outbox_record_to_claim_p99_us={outbox_age} outbox_ack_p99_us={}",
        intake.len(),
        completed.as_millis(),
        p99(intake.iter().map(|x| x.0).collect()),
        p99(intake.iter().map(|x| x.1).collect()),
        p99(intake.iter().map(|x| x.2).collect()),
        p99(intake.iter().map(|x| x.3).collect()),
        p99(profiles.iter().map(|p| p.queued.as_micros()).collect()),
        p99(profiles.iter().map(|p| p.arm.as_micros()).collect()),
        p99(profiles.iter().map(|p| p.fence.as_micros()).collect()),
        p99(profiles.iter().map(|p| p.broker.as_micros()).collect()),
        p99(profiles.iter().map(|p| p.persist.as_micros()).collect()),
        p99(deliveries),
    );
}
