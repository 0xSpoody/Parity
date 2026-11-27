use std::{
    path::Path,
    process::{Command, Stdio},
    str::FromStr,
    time::Instant,
};

use chrono::Utc;
use parity_db::execution::{
    self, Account, AccountReport, ExecutionAsset, Fill, Instruction, Principal, Product, Report,
    Side, Status,
};
use parity_db::market_data::Precision;
use sqlx::{
    ConnectOptions, PgPool,
    migrate::Migrator,
    postgres::{PgConnectOptions, PgPoolOptions},
    types::Json,
};

use super::*;

const TEST_URL: &str = "PARITY_EXECUTION_TEST_DATABASE_URL";

async fn runtime(options: &PgConnectOptions) -> PgPool {
    PgPoolOptions::new()
        .max_connections(6)
        .connect_with(
            options
                .clone()
                .username("parity_test_portfolio")
                .password(&std::env::var("PARITY_PORTFOLIO_TEST_PASSWORD").unwrap()),
        )
        .await
        .unwrap()
}

async fn initialize(options: &PgConnectOptions) -> PgPool {
    assert_eq!(options.get_host(), "127.0.0.1");
    assert_eq!(options.get_username(), "parity_test_admin");
    assert!(options.get_database().unwrap().starts_with("parity_test_"));
    let admin = PgPoolOptions::new()
        .max_connections(3)
        .connect_with(options.clone())
        .await
        .unwrap();
    let mut db = admin.acquire().await.unwrap();
    sqlx::raw_sql("DO $$ BEGIN EXECUTE format('GRANT TEMPORARY ON DATABASE %I TO parity_migrator',current_database()); END $$;
        SET ROLE parity_migrator").execute(&mut *db).await.unwrap();
    Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
        .await
        .unwrap()
        .run_direct(&mut *db)
        .await
        .unwrap();
    for sql in [
        include_str!("../sql/import_registry.sql"),
        include_str!("../sql/reference_registry.sql"),
        include_str!("../sql/execution_catalog.sql"),
        include_str!("../sql/execution_assets.sql"),
    ] {
        sqlx::raw_sql(sql).execute(&mut *db).await.unwrap();
    }
    sqlx::query("RESET ROLE").execute(&mut *db).await.unwrap();
    execution::migrate_synthetic(&mut db).await.unwrap();
    migrate_synthetic(&mut db).await.unwrap();
    migrate_synthetic(&mut db).await.unwrap();
    let password = std::env::var("PARITY_PORTFOLIO_TEST_PASSWORD").unwrap();
    assert_eq!(password.len(), 32);
    assert!(password.bytes().all(|byte| byte.is_ascii_hexdigit()));
    sqlx::query(&format!(
        "CREATE ROLE parity_test_portfolio LOGIN PASSWORD '{password}'"
    ))
    .execute(&mut *db)
    .await
    .expect("disposable portfolio login");
    sqlx::raw_sql(
        "GRANT parity_portfolio TO parity_test_portfolio;
        DO $$ BEGIN EXECUTE format('GRANT CONNECT ON DATABASE %I TO parity_portfolio',current_database()); END $$;
        ALTER ROLE parity_test_portfolio SET statement_timeout='15s';
        ALTER ROLE parity_test_portfolio SET lock_timeout='10s'",
    )
    .execute(&mut *db)
    .await
    .unwrap();
    drop(db);
    admin
}

async fn setup(
    admin: &PgPool,
) -> (
    Scope,
    Scope,
    Principal,
    Principal,
    Uuid,
    Uuid,
    PositionKey,
    Terms,
) {
    let (provider,currency,instrument,listing,specification,scale): (Uuid,Uuid,Uuid,Uuid,Uuid,i16) = sqlx::query_as(
        "SELECT md5('reference-fixture')::uuid,c.id,l.instrument_id,l.id,t.id,c.minor_unit
         FROM instrument.listing l JOIN instrument.listing_terms t ON t.listing_id=l.id
         JOIN reference.currency c ON c.id=t.quote_currency_id WHERE l.id=md5('exec-listing-equity')::uuid",
    ).fetch_one(admin).await.unwrap();
    let a = Account {
        tenant: id(194),
        id: id(90),
    };
    let b = Account {
        tenant: id(194),
        id: id(91),
    };
    let alice = Principal(id(42));
    let reader = Principal(id(43));
    for (account, book, principal) in [(a, id(920), alice), (b, id(921), Principal(id(44)))] {
        sqlx::query("INSERT INTO execution.account(tenant,id,provider) VALUES($1,$2,$3)")
            .bind(account.tenant)
            .bind(account.id)
            .bind(provider)
            .execute(admin)
            .await
            .unwrap();
        sqlx::query("INSERT INTO portfolio.book(id,tenant,account,policy) VALUES($1,$2,$3,1)")
            .bind(book)
            .bind(account.tenant)
            .bind(account.id)
            .execute(admin)
            .await
            .unwrap();
        sqlx::query("INSERT INTO portfolio.grant VALUES($1,$2,true,clock_timestamp()+interval '1 hour',false)")
            .bind(book).bind(principal.0).execute(admin).await.unwrap();
    }
    sqlx::query(
        "INSERT INTO portfolio.grant VALUES($1,$2,false,clock_timestamp()+interval '1 hour',false)",
    )
    .bind(id(920))
    .bind(reader.0)
    .execute(admin)
    .await
    .unwrap();
    let t = Terms {
        asset: Asset::Equity,
        specification,
        currency,
        money_scale: scale as u8,
        quantity_scale: 0,
        multiplier: d("1"),
    };
    (
        Scope {
            portfolio: id(920),
            account: a,
        },
        Scope {
            portfolio: id(921),
            account: b,
        },
        alice,
        reader,
        provider,
        currency,
        PositionKey {
            instrument,
            listing: Some(listing),
            book: PositionKey::book(Product::Delivery),
        },
        t,
    )
}

async fn recorded_fill(
    admin: &PgPool,
    scope: Scope,
    key: PositionKey,
    terms: Terms,
    provider: Uuid,
) -> (Uuid, Uuid) {
    let order = id(101);
    let broker_order = id(102);
    let fill = id(103);
    let listing = key.listing.unwrap();
    let binding = serde_json::json!({"instrument":key.instrument,"listing":listing,"currency":terms.currency,
        "provider":provider,"listing_terms":terms.specification,"date":"2023-11-14",
        "precision":Precision::new(2,0,d("0.25"),d("1")).unwrap(), "multiplier":d("1"), "asset":ExecutionAsset::Equity});
    let working = execution::Terms {
        total: 5,
        limit: Some(1025),
        trigger: None,
        instruction: Instruction {
            product: Product::Delivery,
            ..Instruction::default()
        },
        reduce_from: None,
    };
    let report = Report {
        account: scope.account,
        listing,
        order: broker_order,
        venue_order: Some(id(104)),
        sequence: 1,
        effective_at: time(100),
        terms_revision: 0,
        terms: working,
        status: Status::Filled,
        cumulative: 5,
        remaining: 0,
        fill: Some(Fill {
            id: fill,
            quantity: 5,
            price: 1025,
        }),
        trigger_observed: None,
        outcome: None,
    };
    let mut tx = admin.begin().await.unwrap();
    sqlx::query("INSERT INTO execution.orders(id,tenant,account,instrument,listing,binding,projection,sequence)
        VALUES($1,$2,$3,$4,$5,$6,jsonb_build_object('side',$7::jsonb),1)")
        .bind(order).bind(scope.account.tenant).bind(scope.account.id).bind(key.instrument).bind(listing)
        .bind(Json(binding)).bind(Json(Side::Buy)).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO execution.external_order VALUES($1,$2,$3,$4)")
        .bind(scope.account.tenant)
        .bind(scope.account.id)
        .bind(order)
        .bind(broker_order)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("INSERT INTO execution.broker_evidence(order_id,broker_sequence,payload,effective_at) VALUES($1,1,$2,$3)")
        .bind(order).bind(Json(&report)).bind(report.effective_at).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO execution.fill VALUES($1,$2,1,5,10.25)")
        .bind(order)
        .bind(fill)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    (order, fill)
}

async fn verify_catalog_assets(
    store: &PortfolioStore,
    admin: &PgPool,
    scope: Scope,
    actor: Principal,
    provider: Uuid,
    currency: Uuid,
) {
    let (instrument,specification):(Uuid,Uuid)=sqlx::query_as("SELECT i.instrument_id,p.id FROM instrument.issued_security i
        JOIN instrument.scheme_profile p ON p.scheme_id=i.scheme_id WHERE i.instrument_id=md5('exec-instrument-fund')::uuid")
        .fetch_one(admin).await.unwrap();
    let mut nav = trade(
        800,
        400,
        PositionKey {
            instrument,
            listing: None,
            book: 1,
        },
        Terms {
            asset: Asset::FundNav,
            specification,
            currency,
            money_scale: 2,
            quantity_scale: 3,
            multiplier: d("1"),
        },
        "1.125",
        "20",
        "0",
    );
    nav.provenance.source = provider;
    let mut false_venue = nav.clone();
    if let Action::Apply {
        fact: Fact::Trade { key, .. },
    } = &mut false_venue.action
    {
        key.listing = Some(
            sqlx::query_scalar("SELECT md5('exec-listing-fund')::uuid")
                .fetch_one(admin)
                .await
                .unwrap(),
        );
    }
    expect(
        store.append(scope, actor, &false_venue).await.unwrap_err(),
        Fault::Conflict,
    );
    store.append(scope, actor, &nav).await.unwrap();
    let (instrument,listing,specification):(Uuid,Uuid,Uuid)=sqlx::query_as("SELECT l.instrument_id,l.id,s.id FROM instrument.listing l
        JOIN instrument.contract_specification s ON s.contract_id=l.instrument_id WHERE l.id=md5('execution-listing')::uuid")
        .fetch_one(admin).await.unwrap();
    let key = PositionKey {
        instrument,
        listing: Some(listing),
        book: 4,
    };
    let terms = Terms {
        asset: Asset::Future,
        specification,
        currency,
        money_scale: 2,
        quantity_scale: 0,
        multiplier: d("25"),
    };
    let mut future = trade(801, 401, key, terms, "5", "100.00", "0");
    future.provenance.source = provider;
    let mut off_lot = trade(801, 401, key, terms, "4", "100.00", "0");
    off_lot.provenance.source = provider;
    expect(
        store.append(scope, actor, &off_lot).await.unwrap_err(),
        Fault::Conflict,
    );
    store.append(scope, actor, &future).await.unwrap();
    let mut settlement = event(
        802,
        402,
        Fact::Variation {
            key,
            terms,
            settlement_price: d("101.00"),
            observed_cash: d("125"),
        },
    );
    settlement.provenance.source = provider;
    store.append(scope, actor, &settlement).await.unwrap();
    let (_, state) = store.snapshot(scope, actor).await.unwrap();
    assert_eq!(state.positions[&key].realized_net, 12_500);
    assert_eq!(state.cash[&currency].variation, 12_500);
}

fn cash_event(n: u128, at: i64, provider: Uuid, currency: Uuid, amount: &str) -> Event {
    let mut event = event(
        n,
        at,
        Fact::Cash {
            currency,
            scale: 2,
            amount: d(amount),
            category: CashKind::Deposit,
            movement: None,
        },
    );
    event.provenance.source = provider;
    event
}

fn expect(error: anyhow::Error, fault: Fault) {
    assert_eq!(error.downcast_ref::<Fault>(), Some(&fault), "{error:?}");
}

struct RestartedPortfolioCluster {
    control: String,
    data: String,
}

impl Drop for RestartedPortfolioCluster {
    fn drop(&mut self) {
        if !Path::new(&self.data).join("postmaster.pid").exists() {
            return;
        }
        // The restarted server can inherit Windows Cargo capture handles.
        // Stop it before the launcher tries to read EOF from the test process.
        let output = Command::new(&self.control)
            .args(["stop", "-D", &self.data, "-m", "fast", "-w", "-t", "20"])
            .output();
        let stopped = output.as_ref().is_ok_and(|result| result.status.success());
        if let Ok(output) = output {
            eprint!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        if !std::thread::panicking() {
            assert!(stopped, "restarted portfolio test cluster did not stop");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run only with scripts/test-db.ps1 -Portfolio on a fresh disposable cluster"]
async fn durable_portfolio() {
    let options = PgConnectOptions::from_str(&std::env::var(TEST_URL).unwrap())
        .unwrap()
        .disable_statement_logging();
    let mut admin = initialize(&options).await;
    let pool = runtime(&options).await;
    let store = PortfolioStore::new(pool.clone());
    let (scope, other, actor, reader, provider, currency, key, terms) = setup(&admin).await;
    if std::env::var_os("PARITY_PORTFOLIO_BENCHMARK").is_some() {
        let mut initial = trade(70_000, 10, key, terms, "1", "5", "0");
        initial.provenance.source = provider;
        store.append(scope, actor, &initial).await.unwrap();
        measure(&store, &admin, scope, actor, provider, currency, key).await;
        return;
    }
    let (order, fill) = recorded_fill(&admin, scope, key, terms, provider).await;
    let (first, duplicate) = tokio::join!(
        store.import_fill(scope, actor, order, fill),
        store.import_fill(scope, actor, order, fill)
    );
    let (first, duplicate) = (first.unwrap(), duplicate.unwrap());
    assert_ne!(first.replay, duplicate.replay);
    assert_eq!(
        (first.sequence, first.recorded_at),
        (duplicate.sequence, duplicate.recorded_at)
    );
    assert_eq!(
        store
            .position(scope, reader, key)
            .await
            .unwrap()
            .1
            .unwrap()
            .units,
        5
    );
    verify_identity_authority(
        &admin,
        &options,
        &store,
        (scope, other),
        actor,
        provider,
        key,
    )
    .await;
    expect(
        store
            .import_fill(other, Principal(id(44)), order, fill)
            .await
            .unwrap_err(),
        Fault::Scope,
    );
    expect(
        store.snapshot(other, actor).await.unwrap_err(),
        Fault::Scope,
    );
    expect(
        store
            .snapshot(
                Scope {
                    account: other.account,
                    ..scope
                },
                actor,
            )
            .await
            .unwrap_err(),
        Fault::Scope,
    );
    let other_actor = Principal(id(44));
    let mut initial = trade(300, 90, key, terms, "1", "10", "0");
    initial.provenance.source = provider;
    store.append(other, other_actor, &initial).await.unwrap();
    let mut revised = trade(11, 310, key, terms, "1", "10", "0");
    revised.provenance.source = provider;
    if let Action::Apply { fact } = revised.action {
        revised.action = Action::Replace {
            previous: initial.id,
            fact,
        };
    }
    store.append(other, other_actor, &revised).await.unwrap();
    let mut tied = trade(100, 310, key, terms, "1", "20", "0");
    tied.provenance.source = provider;
    store.append(other, other_actor, &tied).await.unwrap();
    let mut later = trade(80, 320, key, terms, "-1", "25", "0");
    later.provenance.source = provider;
    store.append(other, other_actor, &later).await.unwrap();
    let tied_projection = store.snapshot(other, other_actor).await.unwrap().1;
    assert_eq!(tied_projection.positions[&key].realized_gross, 500);
    assert_eq!(
        store
            .at(other, other_actor, time(350), Utc::now())
            .await
            .unwrap(),
        tied_projection
    );
    verify_catalog_assets(&store, &admin, other, other_actor, provider, currency).await;
    let deposit = cash_event(650, 200, provider, currency, "100");
    expect(
        store.append(scope, reader, &deposit).await.unwrap_err(),
        Fault::Scope,
    );
    let receipt = store.append(scope, actor, &deposit).await.unwrap();
    // Discard the client acceptance result. A fresh service instance must recover the committed receipt.
    let reconnected = PortfolioStore::new(runtime(&options).await);
    let replay = reconnected.append(scope, actor, &deposit).await.unwrap();
    assert_eq!(
        (receipt.sequence, receipt.recorded_at),
        (replay.sequence, replay.recorded_at)
    );
    assert!(replay.replay);
    let mut conflict = deposit.clone();
    conflict.id = id(651);
    expect(
        store.append(scope, actor, &conflict).await.unwrap_err(),
        Fault::Conflict,
    );
    let late = cash_event(652, 150, provider, currency, "3");
    store.append(scope, actor, &late).await.unwrap();
    let mut bad = trade(700, 230, key, terms, "1", "2", "0");
    bad.provenance.source = provider;
    if let Action::Apply {
        fact: Fact::Trade { charges, .. },
    } = &mut bad.action
    {
        *charges = Some(d("-0.01"));
    }
    expect(
        store.append(scope, actor, &bad).await.unwrap_err(),
        Fault::Invalid,
    );
    assert_eq!(store.history(scope, actor, 0, 20).await.unwrap().1.len(), 3);
    let mut corrected = cash_event(653, 200, provider, currency, "75");
    let replacement = match corrected.action {
        Action::Apply { fact } => fact,
        _ => unreachable!(),
    };
    corrected.action = Action::Replace {
        previous: deposit.id,
        fact: replacement,
    };
    let corrected_at = store
        .append(scope, actor, &corrected)
        .await
        .unwrap()
        .recorded_at;
    assert_eq!(
        store
            .at(scope, actor, time(250), receipt.recorded_at)
            .await
            .unwrap()
            .cash[&currency]
            .balance,
        4875
    );
    assert_eq!(
        store
            .at(scope, actor, time(250), corrected_at)
            .await
            .unwrap()
            .cash[&currency]
            .balance,
        2675
    );
    let mut reversal = corrected.clone();
    reversal.id = id(654);
    reversal.provenance.external_id = "654".into();
    reversal.action = Action::Reverse {
        previous: corrected.id,
    };
    store.append(scope, actor, &reversal).await.unwrap();
    let (version, before) = store.snapshot(scope, actor).await.unwrap();
    assert_eq!((version, before.cash[&currency].balance), (5, -4825));
    let mut split = event(
        655,
        240,
        Fact::Split {
            key,
            numerator: 2,
            denominator: 1,
            dates: Default::default(),
        },
    );
    split.provenance.source = provider;
    store.append(scope, actor, &split).await.unwrap();
    assert_eq!(
        store
            .position(scope, actor, key)
            .await
            .unwrap()
            .1
            .unwrap()
            .units,
        10
    );
    let mut reverse_split = split.clone();
    reverse_split.id = id(656);
    reverse_split.provenance.external_id = "656".into();
    reverse_split.action = Action::Reverse { previous: split.id };
    store.append(scope, actor, &reverse_split).await.unwrap();
    assert_eq!(store.snapshot(scope, actor).await.unwrap().1, before);
    let report = AccountReport {
        account: scope.account,
        provider,
        observed_at: time(245),
        balances: vec![],
        holdings: vec![execution::ReportedHolding {
            listing: key.listing.unwrap(),
            currency,
            quantity: d("5"),
        }],
        positions: vec![execution::ReportedPosition {
            listing: key.listing.unwrap(),
            currency,
            product: Product::Delivery,
            quantity: d("6"),
        }],
    };
    let finding = store.reconcile(scope, actor, key, &report).await.unwrap();
    assert_eq!(finding.resolution, Reconciliation::Discrepancy);
    let holding = store
        .reconcile_holding(scope, actor, key, &report)
        .await
        .unwrap();
    assert_eq!(
        (holding.kind, holding.resolution),
        (FindingKind::Holding, Reconciliation::Matched)
    );
    assert_eq!(
        store.findings(scope, reader, key, 10).await.unwrap(),
        vec![(7, finding.clone()), (7, holding)]
    );
    expect(
        store.findings(other, actor, key, 10).await.unwrap_err(),
        Fault::Scope,
    );
    assert_eq!(
        store.reconcile(scope, actor, key, &report).await.unwrap(),
        finding
    );
    let mut contradictory = report.clone();
    contradictory.positions[0].quantity = d("7");
    expect(
        store
            .reconcile(scope, actor, key, &contradictory)
            .await
            .unwrap_err(),
        Fault::Conflict,
    );
    assert_eq!(store.snapshot(scope, actor).await.unwrap().1, before);
    let identity_writes: bool=sqlx::query_scalar("SELECT has_table_privilege(current_user,'portfolio.event','UPDATE') OR
        has_table_privilege(current_user,'portfolio.grant','INSERT') OR has_table_privilege(current_user,'execution.fill','UPDATE')")
        .fetch_one(&pool).await.unwrap();
    assert!(!identity_writes);
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT has_schema_privilege('parity_app','portfolio','USAGE')"
        )
        .fetch_one(&admin)
        .await
        .unwrap()
    );
    // A connection dies with a projection update in progress. PostgreSQL must discard it.
    let mut doomed = pool.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *doomed)
        .await
        .unwrap();
    sqlx::query("UPDATE portfolio.book SET version=9000 WHERE id=$1")
        .bind(scope.portfolio)
        .execute(&mut *doomed)
        .await
        .unwrap();
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT pg_terminate_backend($1,5000)")
            .bind(pid)
            .fetch_one(&admin)
            .await
            .unwrap()
    );
    drop(doomed);
    assert_eq!(
        store.snapshot(scope, actor).await.unwrap(),
        (7, before.clone())
    );
    // Revoke through the same row fenced by the read/write transaction.
    sqlx::query("UPDATE portfolio.grant SET revoked=true WHERE book=$1 AND principal=$2")
        .bind(scope.portfolio)
        .bind(reader.0)
        .execute(&admin)
        .await
        .unwrap();
    expect(
        store.snapshot(scope, reader).await.unwrap_err(),
        Fault::Scope,
    );
    let last = store.history(scope, actor, 0, 32).await.unwrap().1;
    let reference = reconstruct(
        Policy::FifoV1,
        last.iter().map(|r| (&r.event, r.recorded_at)),
        time(500),
        Utc::now(),
    )
    .unwrap();
    assert_eq!(reference, before);
    let effects = store
        .effects(scope, actor, time(500), Utc::now(), None, 10)
        .await
        .unwrap();
    assert_eq!(
        effects.iter().map(|e| e.event).collect::<Vec<_>>(),
        vec![fill, late.id]
    );
    assert_eq!(effects[0].realized_net, None);
    assert_eq!(effects[1].cash[0].after.balance, -4825);
    sqlx::query("DELETE FROM portfolio.position WHERE book=$1")
        .bind(scope.portfolio)
        .execute(&admin)
        .await
        .unwrap();
    assert!(store.position(scope, actor, key).await.unwrap().1.is_none());
    assert_eq!(store.repair(scope, actor).await.unwrap(), 7);
    assert_eq!(
        store.snapshot(scope, actor).await.unwrap(),
        (7, reference.clone())
    );
    // Stop and restart the launcher-owned PostgreSQL instance.
    let warm = Instant::now();
    drop(reconnected);
    pool.close().await;
    admin.close().await;
    let control = std::env::var("PARITY_PORTFOLIO_TEST_PGCTL").unwrap();
    let pgdata = std::env::var("PARITY_PORTFOLIO_TEST_PGDATA").unwrap();
    assert!(
        Path::new(&pgdata)
            .parent()
            .and_then(Path::file_name)
            .unwrap()
            .to_string_lossy()
            .starts_with("parity-db-")
    );
    let directory = Path::new(&pgdata).parent().unwrap();
    assert_eq!(Path::new(&pgdata).file_name().unwrap(), "data");
    let cluster = RestartedPortfolioCluster {
        control,
        data: pgdata.clone(),
    };
    let control_log = std::fs::File::create(directory.join("portfolio-restart.log")).unwrap();
    assert!(
        Command::new(&cluster.control)
            .args([
                "restart", "-D", &pgdata, "-m", "fast", "-w", "-t", "20", "-l"
            ])
            .arg(directory.join("postgres.log"))
            .stdin(Stdio::null())
            .stdout(control_log.try_clone().unwrap())
            .stderr(control_log)
            .status()
            .unwrap()
            .success()
    );
    let restarted = PortfolioStore::new(runtime(&options).await);
    assert_eq!(
        restarted.snapshot(scope, actor).await.unwrap(),
        (7, reference)
    );
    assert!(
        restarted
            .append(scope, actor, &reversal)
            .await
            .unwrap()
            .replay
    );
    println!(
        "PORTFOLIO_RECOVERY restart_and_recheck_ms={:.3} events=7 duplicate_effects=0",
        warm.elapsed().as_secs_f64() * 1000.0
    );
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "--nocapture",
            "portfolio_db::restart_reader",
        ])
        .env("PARITY_PORTFOLIO_CHILD", "1")
        .status()
        .unwrap();
    assert!(child.success());
    admin = PgPool::connect_with(options).await.unwrap();
    let migrated: (i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM public._sqlx_migrations WHERE success),
        (SELECT count(*) FROM execution_migrations._sqlx_migrations WHERE success),(SELECT count(*) FROM portfolio_migrations._sqlx_migrations WHERE success)")
        .fetch_one(&admin).await.unwrap();
    assert_eq!(migrated, (14, 4, 2));
    sqlx::query("UPDATE portfolio.book SET version=8 WHERE id=$1")
        .bind(scope.portfolio)
        .execute(&admin)
        .await
        .unwrap();
    expect(
        restarted.repair(scope, actor).await.unwrap_err(),
        Fault::Corrupt,
    );
    sqlx::query("UPDATE portfolio.book SET version=7 WHERE id=$1")
        .bind(scope.portfolio)
        .execute(&admin)
        .await
        .unwrap();
    assert_eq!(restarted.snapshot(scope, actor).await.unwrap().0, 7);
    verify_analytics_authority(
        &restarted,
        &admin,
        (scope, other),
        actor,
        reader,
        key,
        terms,
    )
    .await;
    println!(
        "PASS durable portfolio, exact fill lineage, correction and reversal replay, reconciliation, scope and permissions"
    );
}

async fn verify_identity_authority(
    admin: &PgPool,
    options: &PgConnectOptions,
    store: &PortfolioStore,
    (scope, other): (Scope, Scope),
    principal: Principal,
    provider: Uuid,
    key: PositionKey,
) {
    use parity_db::{
        identity::{self, Identity, Keyring, Mail, MailDelivery, Passwords, financial},
        runtime,
    };
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    #[derive(Default)]
    struct Mailbox(Mutex<Option<Mail>>);
    impl MailDelivery for Mailbox {
        async fn send(&self, mail: Mail) -> identity::Result<()> {
            *self.0.lock().unwrap() = Some(mail);
            Ok(())
        }
    }
    identity::migrate_isolated(&mut admin.acquire().await.unwrap())
        .await
        .unwrap();
    let role = |statement| {
        PgPoolOptions::new()
            .after_connect(move |db, _| {
                Box::pin(async move {
                    sqlx::query(statement).execute(db).await?;
                    Ok(())
                })
            })
            .connect_with(options.clone())
    };
    let auth_pool = role("SET ROLE parity_identity").await.unwrap();
    let keys = || Keyring::new(1, [(1, [31; 32])]).unwrap();
    let identity = Identity::new(
        auth_pool,
        keys(),
        Passwords::new(1, "a known compromised password").unwrap(),
        identity::Policy::default(),
    )
    .unwrap();
    let mail = Mailbox::default();
    identity
        .request_email("portfolio-authority@example.test", false)
        .await
        .unwrap();
    assert!(
        identity::deliver_one(
            &role("SET ROLE parity_identity_delivery").await.unwrap(),
            &keys(),
            &mail
        )
        .await
        .unwrap()
    );
    let code = mail.0.lock().unwrap().take().unwrap().code.unwrap();
    let primary = identity
        .verify_email(&code, "several words from a synthetic oracle".into(), false)
        .await
        .unwrap()
        .unwrap();
    let mfa = identity.start_mfa(&primary.challenge, false).await.unwrap();
    let totp = totp_rs::Totp::from_url(&mfa.setup_uri)
        .unwrap()
        .generate(Utc::now().timestamp() as u64)
        .to_string();
    let tokens = identity
        .confirm_mfa(&mfa.challenge, &totp, "Portfolio authority fixture")
        .await
        .unwrap()
        .tokens;
    let auth = identity.authenticate(&tokens.access).await.unwrap();
    assert!(matches!(
        financial::holdings(&identity, store, &tokens.access, scope).await,
        Err(identity::Error::Denied)
    ));
    sqlx::query("INSERT INTO identity.financial_principal(user_id,principal_id) VALUES($1,$2)")
        .bind(auth.user())
        .bind(principal.0)
        .execute(admin)
        .await
        .unwrap();
    let (_, positions) = financial::holdings(&identity, store, &tokens.access, scope)
        .await
        .unwrap();
    assert_eq!(positions.positions[&key].units, 5);
    assert_eq!(
        financial::transactions(&identity, store, &tokens.access, scope, 0, 10)
            .await
            .unwrap()
            .1
            .len(),
        1
    );
    assert!(matches!(
        financial::holdings(&identity, store, &tokens.access, other).await,
        Err(identity::Error::Denied)
    ));
    assert!(matches!(
        financial::transactions(&identity, store, &tokens.access, other, 0, 10).await,
        Err(identity::Error::Denied)
    ));
    let scopes = [scope, other];
    let cuts = [time(99), time(500)];
    let request = analytics::HistoricalRequest {
        scopes: &scopes,
        cuts: &cuts,
        knowledge: analytics::Knowledge::Restated {
            known_through: Utc::now(),
        },
        currency: analytics::ReportingCurrency {
            id: positions.positions[&key].terms.currency,
            scale: 2,
        },
        evidence: &[],
        operation: analytics::AnalyticalUse::Internal,
    };
    assert!(matches!(
        financial::portfolio_valuation(&identity, store, &tokens.access, request).await,
        Err(identity::Error::Denied)
    ));
    let orders = execution::ExecutionStore::new(
        role("SET ROLE parity_execution").await.unwrap(),
        Arc::new(runtime::CatalogStore::new(
            runtime::Limits::default(),
            vec![],
        )),
        execution::Route {
            provider: runtime::ProviderRoute {
                provider,
                namespace: Uuid::nil(),
                capability: Uuid::nil(),
                purpose: runtime::ProviderPurpose::Execution,
            },
            scope: runtime::Scope::Global,
            catalog_age: Duration::from_secs(1),
        },
    );
    let order: Uuid =
        sqlx::query_scalar("SELECT id FROM execution.orders WHERE account=$1 LIMIT 1")
            .bind(scope.account.id)
            .fetch_one(admin)
            .await
            .unwrap();
    assert!(
        financial::orders(
            &identity,
            &orders,
            &tokens.access,
            scope.account,
            Uuid::nil(),
            Some(order),
            10
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert!(
        financial::orders(
            &identity,
            &orders,
            &tokens.access,
            other.account,
            Uuid::nil(),
            Some(order),
            10
        )
        .await
        .unwrap()
        .is_empty()
    );
    identity.revoke(auth, None).await.unwrap();
    assert!(matches!(
        financial::orders(
            &identity,
            &orders,
            &tokens.access,
            scope.account,
            Uuid::nil(),
            None,
            10
        )
        .await,
        Err(identity::Error::Denied)
    ));
    println!(
        "PASS identity authority to exact holdings, financial transactions, orders, and consolidated analytics"
    );
}

async fn verify_analytics_authority(
    store: &PortfolioStore,
    admin: &PgPool,
    (scope, other): (Scope, Scope),
    actor: Principal,
    revoked: Principal,
    key: PositionKey,
    terms: Terms,
) {
    use parity_db::{
        analytics::{Method, SeriesKey, SessionKind},
        history::{Access, GrantUse, HistoryService, ObservationId},
        market_data::Source,
        portfolio::analytics::{
            AnalyticalUse, HistoricalEvidence, HistoricalRequest, Issue, Knowledge,
            ReportingCurrency, SourceUse,
        },
    };
    let cuts = [time(99), time(500)];
    let known = Utc::now();
    let currency = ReportingCurrency {
        id: terms.currency,
        scale: terms.money_scale,
    };
    let request = |scopes| HistoricalRequest {
        scopes,
        cuts: &cuts,
        knowledge: Knowledge::Restated {
            known_through: known,
        },
        currency,
        evidence: &[],
        operation: AnalyticalUse::Internal,
    };
    let accounts = [scope, other];
    let only = [scope];
    let duplicate = [scope, scope];
    expect(
        store
            .historical_valuation(actor, request(&accounts))
            .await
            .unwrap_err(),
        Fault::Scope,
    );
    expect(
        store
            .historical_valuation(revoked, request(&only))
            .await
            .unwrap_err(),
        Fault::Scope,
    );
    expect(
        store
            .historical_valuation(actor, request(&duplicate))
            .await
            .unwrap_err(),
        Fault::Scope,
    );

    let name = format!("parity_history_test_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(admin)
        .await
        .unwrap();
    let options = admin.connect_options().as_ref().clone().database(&name);
    let authority = PgPool::connect_with(options.clone()).await.unwrap();
    sqlx::raw_sql(include_str!("../../migrations/0001_reference_source.sql"))
        .execute(&authority)
        .await
        .unwrap();
    sqlx::raw_sql(
        "INSERT INTO source.provider(id,code,name) VALUES(md5('analytics-provider')::uuid,'analytics-provider','Synthetic provider');
         INSERT INTO source.dataset(id,provider_id,code,description)
         VALUES(md5('analytics-market')::uuid,md5('analytics-provider')::uuid,'analytics-market','Synthetic analytics');
         INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
         SELECT md5('analytics-market')::uuid,code,'fixture-analytics','allow','synthetic-only',
                tstzrange(clock_timestamp()-interval '1 day',NULL,'[)')
         FROM unnest(ARRAY['query-raw','derive']) AS code"
    ).execute(&authority).await.unwrap();
    let (dataset, provider): (Uuid, Uuid) =
        sqlx::query_as("SELECT id,provider_id FROM source.dataset")
            .fetch_one(&authority)
            .await
            .unwrap();
    let auth = HistoryService::connect(options.clone(), options, [73; 32])
        .await
        .unwrap();
    let series = SeriesKey {
        source: Source {
            provider,
            dataset,
            stream: 1,
        },
        instrument: key.instrument,
        listing: key.listing,
        specification: terms.specification,
        method: Method::Trades,
        calendar: id(52),
        calendar_revision: 1,
        session_kind: SessionKind::Regular,
        price_scale: 2,
        quantity_scale: 0,
    };
    let access = Access::new(
        scope.account.id,
        "fixture-analytics".into(),
        Box::new([series]),
        Box::new([GrantUse::QueryRaw, GrantUse::Derive, GrantUse::Display]),
    )
    .unwrap();
    let evidence = [HistoricalEvidence {
        account: scope.account,
        access: &access,
        authorization: &auth,
        series: &[SourceUse {
            series,
            raw: true,
            fx_pair: None,
        }],
        marks: &[Mark {
            instrument: key.instrument,
            listing: key.listing,
            currency: terms.currency,
            specification: terms.specification,
            source: series.source,
            revision: 0,
            observation: ObservationId::Capture {
                epoch: id(55),
                ordinal: 1,
            },
            effective_at: time(400),
            recorded_at: time(401),
            fresh_until: time(501),
            kind: MarkKind::Trade,
            price: d("11.25"),
        }],
        fx: &[],
    }];
    let directed = |operation| HistoricalRequest {
        evidence: &evidence,
        operation,
        ..request(&only)
    };
    let started = Instant::now();
    let (read, accounting) = tokio::join!(
        store.historical_valuation(actor, directed(AnalyticalUse::Internal)),
        store.snapshot(scope, actor)
    );
    let result = read.unwrap();
    assert_eq!(result.revisions[0].version, accounting.unwrap().0);
    assert_eq!(result.final_accounts[0].positions[&key].1.value, 5625);
    assert_eq!(result.points[1].value, Err(Issue::Incomplete)); // missing broker fill charges
    println!(
        "ANALYTICS_SQLX two_snapshot_with_four_authority_checks_and_concurrent_account_read_ms={:.3}",
        started.elapsed().as_secs_f64() * 1000.0
    );
    if !cfg!(debug_assertions) {
        let mut samples = Vec::with_capacity(120);
        let wall = Instant::now();
        for _ in 0..120 {
            let start = Instant::now();
            let (valuation, accounting) = tokio::join!(
                store.historical_valuation(actor, directed(AnalyticalUse::Internal)),
                store.snapshot(scope, actor)
            );
            let valuation = valuation.unwrap();
            assert_eq!(valuation.revisions[0].version, accounting.unwrap().0);
            assert_eq!(valuation.final_accounts[0].positions[&key].1.value, 5625);
            samples.push(start.elapsed().as_nanos());
        }
        summarize("assignment_two_authorized_history_release", wall, samples);
    }
    sqlx::query(
        "INSERT INTO portfolio.grant VALUES($1,$2,false,clock_timestamp()+interval '1 hour',false)",
    )
    .bind(other.portfolio)
    .bind(actor.0)
    .execute(admin)
    .await
    .unwrap();
    let late = cash_event(
        87300,
        510,
        sqlx::query_scalar("SELECT provider FROM execution.account WHERE tenant=$1 AND id=$2")
            .bind(other.account.tenant)
            .bind(other.account.id)
            .fetch_one(admin)
            .await
            .unwrap(),
        terms.currency,
        "1",
    );
    let (both, written) = tokio::join!(
        store.historical_valuation(
            actor,
            HistoricalRequest {
                scopes: &accounts,
                ..directed(AnalyticalUse::Internal)
            }
        ),
        store.append(other, Principal(id(44)), &late)
    );
    assert_eq!(both.unwrap().revisions.len(), 2);
    assert!(!written.unwrap().replay);
    let rejected = store
        .historical_valuation(actor, directed(AnalyticalUse::Display))
        .await
        .unwrap_err();
    assert!(matches!(
        rejected.downcast_ref::<Issue>(),
        Some(Issue::Unauthorized)
    ));
    sqlx::query("UPDATE source.dataset_permission SET recorded_during=tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
        WHERE use_code='derive' AND upper_inf(recorded_during)")
        .execute(&authority).await.unwrap();
    let rejected = store
        .historical_valuation(actor, directed(AnalyticalUse::Internal))
        .await
        .unwrap_err();
    assert!(matches!(
        rejected.downcast_ref::<Issue>(),
        Some(Issue::Unauthorized)
    ));
    println!(
        "PASS analytical restart, same-account capture, cross-account denial, missing fee coverage, display denial and source revocation"
    );
}

#[tokio::test]
#[ignore = "invoked by the durable portfolio test after database restart"]
async fn restart_reader() {
    assert_eq!(std::env::var("PARITY_PORTFOLIO_CHILD").as_deref(), Ok("1"));
    let options = PgConnectOptions::from_str(&std::env::var(TEST_URL).unwrap())
        .unwrap()
        .disable_statement_logging();
    assert_eq!(options.get_host(), "127.0.0.1");
    assert!(options.get_database().unwrap().starts_with("parity_test_"));
    let scope = Scope {
        portfolio: id(920),
        account: Account {
            tenant: id(194),
            id: id(90),
        },
    };
    let store = PortfolioStore::new(runtime(&options).await);
    let (version, state) = store.snapshot(scope, Principal(id(42))).await.unwrap();
    assert_eq!(version, 7);
    assert_eq!(state.cash.values().next().unwrap().balance, -4825);
    assert_eq!(state.positions.values().next().unwrap().units, 5);
    println!("PASS fresh accounting process recovered exact committed checkpoint");
}

pub(super) fn summarize(label: &str, elapsed: Instant, mut ns: Vec<u128>) {
    ns.sort_unstable();
    let p = |percent: usize| ns[(ns.len() * percent).div_ceil(100) - 1];
    println!(
        "PORTFOLIO_BENCH {label} n={} wall_ms={:.3} per_second={:.0} p50_ns={} p95_ns={} p99_ns={} max_ns={}",
        ns.len(),
        elapsed.elapsed().as_secs_f64() * 1000.0,
        ns.len() as f64 / elapsed.elapsed().as_secs_f64(),
        p(50),
        p(95),
        p(99),
        p(100)
    );
}

async fn measure(
    store: &PortfolioStore,
    admin: &PgPool,
    scope: Scope,
    actor: Principal,
    provider: Uuid,
    currency: Uuid,
    key: PositionKey,
) {
    let work: Vec<_> = (1..=500)
        .map(|n| cash_event(30000 + n as u128, 1000 + n, provider, currency, "1.10"))
        .collect();
    let cloned = store.clone();
    let reader = tokio::spawn(async move {
        let start = Instant::now();
        let mut ns = Vec::new();
        for _ in 0..250 {
            let q = Instant::now();
            assert_eq!(
                cloned
                    .position(scope, actor, key)
                    .await
                    .unwrap()
                    .1
                    .unwrap()
                    .units,
                1
            );
            ns.push(q.elapsed().as_nanos());
        }
        summarize("bounded_sqlx_position_with_concurrent_writer", start, ns);
    });
    let start = Instant::now();
    let mut ns = Vec::new();
    for event in &work {
        let q = Instant::now();
        store.append(scope, actor, event).await.unwrap();
        ns.push(q.elapsed().as_nanos());
    }
    summarize("durable_cash_append_with_concurrent_reader", start, ns);
    reader.await.unwrap();
    let (version, before) = store.snapshot(scope, actor).await.unwrap();
    assert_eq!((version, before.cash[&currency].balance), (501, 54500));
    let start = Instant::now();
    let mut ns = Vec::new();
    for i in 0..15 {
        let q = Instant::now();
        store
            .append(
                scope,
                actor,
                &cash_event(40000 + i, 800, provider, currency, "0.01"),
            )
            .await
            .unwrap();
        ns.push(q.elapsed().as_nanos());
    }
    summarize("late_event_repair_500_to_515_rows", start, ns);
    let start = Instant::now();
    let mut ns = Vec::new();
    for _ in 0..20 {
        let q = Instant::now();
        assert_eq!(
            store
                .at(scope, actor, time(2000), Utc::now())
                .await
                .unwrap()
                .cash[&currency]
                .balance,
            54515
        );
        ns.push(q.elapsed().as_nanos());
    }
    summarize("sqlx_as_known_515_events", start, ns);

    let mut ns = Vec::with_capacity(100);
    let start = Instant::now();
    for _ in 0..100 {
        let q = Instant::now();
        let (version, state) = store.snapshot(scope, actor).await.unwrap();
        assert_eq!(version, 516);
        assert_eq!(state.positions[&key].units, 1);
        ns.push(q.elapsed().as_nanos());
    }
    summarize("isolated_sqlx_one_position_snapshot", start, ns);
    for _ in 0..100 {
        let Json(plan): Json<serde_json::Value> = sqlx::query_scalar("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
            SELECT payload FROM portfolio.position WHERE book=$1 AND instrument=$2 AND listing_key=$3 AND product=$4")
            .bind(scope.portfolio).bind(key.instrument).bind(key.listing).bind(i16::from(key.book)).fetch_one(admin).await.unwrap();
        let sample = &plan[0];
        println!(
            "PORTFOLIO_SERVER planning_ms={} execution_ms={} scan={}",
            sample["Planning Time"], sample["Execution Time"], sample["Plan"]["Node Type"]
        );
    }
}
