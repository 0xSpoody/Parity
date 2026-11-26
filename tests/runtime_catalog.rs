#[allow(dead_code, reason = "shared registry and cash importer support")]
mod support;

use std::{path::Path, str::FromStr, sync::Arc, time::Duration};

use chrono::Utc;
use parity_db::{
    catalog::is_isolated_test,
    input::Source,
    reference::{
        fixture, markets::Market, publication::publish_market_fixture, queries::IDENTIFIER_AT,
    },
    runtime::{
        AssetClass, Authorization, CatalogStore, ChainFilter, Freshness, Limits, MarketFilter,
        ProviderPurpose, ProviderRoute, RefreshFailure, Resolution, Scope, SearchRank,
        SearchRequest,
    },
};
use serde_json::{Value, json};
use sqlx::{PgConnection, migrate::Migrator, postgres::PgConnectOptions, types::BigDecimal};
use support::{check, role, write};
use uuid::Uuid;

const AGE: Duration = Duration::from_secs(60);

async fn id(db: &mut PgConnection, key: &str) -> Uuid {
    sqlx::query_scalar("SELECT md5($1)::uuid")
        .bind(key)
        .fetch_one(db)
        .await
        .unwrap()
}

async fn anchor(db: &mut PgConnection) -> (i64, chrono::DateTime<chrono::Utc>) {
    sqlx::query_as("SELECT ops.catalog_version(),clock_timestamp()")
        .fetch_one(db)
        .await
        .unwrap()
}

fn listed(
    path: &Path,
    revision: &str,
    effective: chrono::DateTime<chrono::Utc>,
    tick: &str,
    token: &str,
) -> std::path::PathBuf {
    let template = include_str!("fixtures/synthetic-listed-markets.jsonl");
    let (manifest, row) = template.split_once('\n').unwrap();
    let mut manifest: Value = serde_json::from_str(manifest).unwrap();
    let mut row: Value = serde_json::from_str(row).unwrap();
    manifest["revision"] = json!(revision);
    manifest["effective_at"] = json!(effective);
    let expiry = effective.date_naive() + chrono::Days::new(60);
    row["original_expiry_date"] = json!(expiry);
    row["expiry_date"] = json!(expiry);
    row["last_trade_at"] = json!(expiry.and_hms_opt(10, 0, 0).unwrap().and_utc());
    row["market_terms"]["delivery_from"] = json!(expiry + chrono::Days::new(1));
    row["market_terms"]["delivery_through"] = json!(expiry + chrono::Days::new(3));
    row["price_tick"] = json!(tick);
    row["provider_token"] = json!(token);
    write(
        path,
        &format!("{revision}.jsonl"),
        format!("{manifest}\n{row}\n"),
    )
}

#[tokio::test]
#[ignore = "uses the isolated PostgreSQL launcher"]
async fn supervised_runtime_release() {
    let options = PgConnectOptions::from_str(
        &std::env::var("PARITY_RUNTIME_TEST_DATABASE_URL").expect("use the isolated launcher"),
    )
    .unwrap();
    assert!(is_isolated_test(&options));
    assert_eq!(options.get_username(), "parity_test_admin");
    let mut admin = role(&options, "parity_test_admin").await;
    sqlx::query("SET ROLE parity_migrator")
        .execute(&mut admin)
        .await
        .unwrap();
    let migration = Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
        .await
        .unwrap();
    migration.run_direct(&mut admin).await.unwrap();
    migration.run_direct(&mut admin).await.unwrap();
    check(
        &mut admin,
        "Phase 1G fresh SQLx migration and bounded app capability projection",
        "
        SELECT (SELECT count(*)=14 FROM public._sqlx_migrations WHERE success)
            AND has_function_privilege('parity_app','instrument.runtime_capabilities()','EXECUTE')
            AND NOT has_schema_privilege('parity_app','source','USAGE')",
    )
    .await;
    for sql in [
        include_str!("sql/import_registry.sql"),
        include_str!("sql/reference_registry.sql"),
        include_str!("sql/investment_registry.sql"),
        include_str!("sql/markets_registry.sql"),
    ] {
        sqlx::raw_sql(sql).execute(&mut admin).await.unwrap();
    }
    let mut writer = role(&options, "parity_test_ingest").await;
    let mut reader = role(&options, "parity_test_app").await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let request=support::request(&mut admin,path,Source::FixtureNse,"runtime-cash",1,
        "000ABC,EQ,XS0000000009,Synthetic common equity,active\n000ABC,BE,XS0000000009,Synthetic common equity,active\n").await;
    assert_eq!(support::import(&mut writer, &request).await.accepted, 2);
    let request = support::request(
        &mut admin,
        path,
        Source::FixtureBse,
        "runtime-cash",
        1,
        "000022,A,XS0000000009,Synthetic common equity,active\n",
    )
    .await;
    assert_eq!(support::import(&mut writer, &request).await.accepted, 1);
    let (_, observed) = anchor(&mut reader).await;
    let effective = (observed - chrono::Duration::days(3))
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc();
    let first = listed(path, "gold-first", effective, "1", "synthetic-001");
    let second = listed(
        path,
        "gold-next",
        effective + chrono::Duration::hours(1),
        "2",
        "synthetic-002",
    );
    let dry = fixture::read(&first).unwrap();
    let before = anchor(&mut reader).await.0;
    assert_eq!(dry.unique(), 1);
    assert_eq!(anchor(&mut reader).await.0, before);
    let release = publish_market_fixture(
        &mut writer,
        &first,
        &path.join("archive"),
        Market::McxCommodity,
    )
    .await
    .unwrap();
    assert_eq!(release.outcome, "published", "{release:?}");
    assert_eq!(release.sha256, hex::encode(dry.artifact.sha256));
    assert_eq!(release.version, Some(before + 1));

    let mut fund: Value =
        serde_json::from_str(include_str!("fixtures/synthetic-investment.json")).unwrap();
    fund["securities"][0]["isin"] = json!("XS0000000025");
    fund["codes"] = json!([{"code":"000031","variant":"growth","isin":"XS0000000025"}]);
    fund["effective_at"] = json!(effective);
    let fund = write(path, "runtime-fund.json", fund.to_string());
    let receipt =
        parity_db::investment::publication::publish(&mut writer, &fund, &path.join("archive"))
            .await
            .unwrap();
    assert_eq!(receipt.outcome, "published", "{receipt:?}");

    sqlx::raw_sql("
        INSERT INTO source.provider_capability (id,provider_id,code,description)
        VALUES (md5('runtime-feed')::uuid,md5('reference-fixture')::uuid,'synthetic-feed','Fixture data only'),
               (md5('runtime-trade')::uuid,md5('reference-fixture')::uuid,'synthetic-trade','Fixture execution mapping');
        INSERT INTO source.artifact (id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
        VALUES (md5('runtime-route-artifact')::uuid,md5('reference-fixture-dataset')::uuid,'bootstrap',
          decode(repeat('34',32),'hex'),'runtime-routing','fixture:runtime-routes',0,statement_timestamp());
        INSERT INTO source.evidence (id,artifact_id,locator,basis)
        VALUES (md5('runtime-route-evidence')::uuid,md5('runtime-route-artifact')::uuid,'runtime-route','observed');
        BEGIN;
        INSERT INTO ops.ingestion_run (id,dataset_id,artifact_id,importer_version)
        VALUES(md5('runtime-route-run')::uuid,md5('reference-fixture-dataset')::uuid,md5('runtime-route-artifact')::uuid,'bootstrap');
        SELECT ops.begin_publication(md5('runtime-route-run')::uuid);
        INSERT INTO instrument.provider_availability (capability_id,instrument_id,listing_id,status,evidence_id,effective_during)
        SELECT id,d.instrument_id,d.listing_id,CASE c.code WHEN 'synthetic-feed' THEN 'available' ELSE 'unavailable' END,
             md5('runtime-route-evidence')::uuid,'[2000-01-01 00:00+00,)'
        FROM source.provider_capability c CROSS JOIN instrument.derivative_contract d
        WHERE d.continuity_key='fixture-gold-march';
        SELECT ops.finish_publication(2,'runtime-routes','first',NULL);
        COMMIT;").execute(&mut admin).await.unwrap();
    let feed = ProviderRoute {
        provider: id(&mut reader, "reference-fixture").await,
        namespace: id(&mut reader, "provider-token").await,
        capability: id(&mut reader, "runtime-feed").await,
        purpose: ProviderPurpose::MarketData,
    };
    let execution = ProviderRoute {
        namespace: id(&mut reader, "exchange-token").await,
        capability: id(&mut reader, "runtime-trade").await,
        purpose: ProviderPurpose::Execution,
        ..feed
    };
    let scope = Scope::Segment(id(&mut reader, "fixture-mcx-commodity").await);
    let store = Arc::new(CatalogStore::new(Limits::default(), vec![feed, execution]));
    assert_eq!(store.freshness(AGE), Freshness::Empty(None));
    let mut concurrent = role(&options, "parity_test_app").await;
    let (a, b) = tokio::join!(store.refresh(&mut reader), store.refresh(&mut concurrent));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.publication, b.publication);
    let prior = store.acquire_fresh(AGE).unwrap();
    use parity_db::market_data as md;
    let data_auth = md::FeedAuthorization::synthetic(md::Source {
        provider: feed.provider,
        dataset: Uuid::from_u128(33),
        stream: 1,
    })
    .unwrap();
    let request = md::SubscribeRequest {
        token: "synthetic-001",
        series: None,
        scope,
        market: MarketFilter::default(),
    };
    assert!(matches!(
        md::bind_catalog(&store, data_auth, execution, request, AGE),
        Err(md::Fault::AccessDenied)
    ));
    assert!(matches!(
        md::bind_catalog(
            &store,
            data_auth,
            feed,
            md::SubscribeRequest {
                token: "unknown-provider-token",
                ..request
            },
            AGE
        ),
        Err(md::Fault::UnknownIdentifier)
    ));
    let (data_binding, deadline) = md::bind_catalog(&store, data_auth, feed, request, AGE).unwrap();
    let mut market_engine = md::Engine::new(
        data_auth,
        data_binding.catalog_generation,
        data_binding.catalog_version,
        deadline,
        md::Capabilities {
            sequences: md::SequenceMode::Stream,
            depth: md::DepthMode::None,
            trades: true,
            snapshot_recovery: true,
        },
        md::Policy::default(),
        std::time::Instant::now(),
    )
    .unwrap();
    let handle = market_engine
        .subscribe(
            market_engine.connection(),
            data_binding,
            std::time::Instant::now(),
        )
        .unwrap();
    let received = std::time::Instant::now();
    let event = md::Event {
        subscription: handle,
        sequence: Some(1),
        trading_date: Utc::now().date_naive(),
        times: md::Times {
            exchange: None,
            provider: None,
            received_utc: Utc::now(),
            received,
            normalized: received,
        },
        observation: md::Observation::LastPrice(101),
    };
    market_engine.apply(event, &mut md::NoConsumer).unwrap();
    assert_eq!(
        market_engine
            .reader()
            .quote(handle, std::time::Instant::now())
            .unwrap()
            .last_price,
        Some(101)
    );
    let recorded = anchor(&mut reader).await.1;
    let Resolution::Found(mapping) = prior.provider_identifier(feed, scope, "synthetic-001", None)
    else {
        panic!("unresolved synthetic provider");
    };
    let contract = mapping.target.instrument.id;
    let listing = mapping.target.listing.unwrap().id;
    let token_id = prior.runtime_instrument_id(contract).unwrap();
    assert!(matches!(
        prior.provider_mapping(feed, contract, Some(listing), scope),
        Resolution::Found(_)
    ));
    assert!(matches!(
        prior.provider_identifier(execution, scope, "fixture-100", None),
        Resolution::Unsupported
    ));
    assert_eq!(
        prior
            .contract(contract)
            .unwrap()
            .denomination
            .as_ref()
            .unwrap()
            .quotation_quantity,
        BigDecimal::from(10)
    );
    assert_eq!(
        prior
            .chain(
                prior.underlying(contract).unwrap().id,
                ChainFilter::default(),
                8
            )
            .count(),
        1
    );
    let readiness = prior.readiness(listing).unwrap();
    assert!(readiness.specification_complete);
    assert_eq!(readiness.authorization, Authorization::Unchecked);
    let Resolution::Found(equity) = prior.isin("XS0000000009") else {
        panic!("seeded equity ISIN");
    };
    assert_eq!(prior.instrument_listings(equity.instrument.id).count(), 3);
    assert!(matches!(
        prior.symbol("000ABC", None, MarketFilter::default()),
        Resolution::Ambiguous
    ));
    assert!(matches!(
        prior.symbol("000ABC", Some("BE"), MarketFilter::default()),
        Resolution::Found(_)
    ));
    assert!(matches!(
        prior.fund_code(
            id(&mut reader, "investment-fixture").await,
            "000031",
            Some("growth")
        ),
        Resolution::Found(_)
    ));
    let hit = prior
        .search(SearchRequest {
            query: "  fIxTuRe-gOlD-mAr  ",
            market: MarketFilter::default(),
            asset_class: Some(AssetClass::Commodity),
            limit: 2,
            after: None,
        })
        .unwrap();
    assert_eq!(hit.hits[0].rank, SearchRank::ExactIdentifier);
    assert_eq!(hit.hits[0].instrument.id, contract);
    assert!(matches!(
        prior.symbol("fixture-gold-mar", None, MarketFilter::default()),
        Resolution::NotFound
    ));
    println!(
        "PASS runtime SQL projection preserves exact identifiers, ambiguous series, fund codes and product-specific terms"
    );

    let release = publish_market_fixture(
        &mut writer,
        &second,
        &path.join("archive"),
        Market::McxCommodity,
    )
    .await
    .unwrap();
    assert_eq!(release.outcome, "published", "{release:?}");
    assert_eq!(
        prior.listing_terms(listing).unwrap().price_tick,
        BigDecimal::from(1)
    );
    let refresh = store.refresh(&mut reader).await.unwrap();
    assert_eq!(refresh.publication, release.version.unwrap());
    let updated = store.acquire_fresh(AGE).unwrap();
    assert_eq!(
        market_engine.verify_catalog(updated.generation()),
        Err(md::Fault::StaleCatalog)
    );
    assert_eq!(
        market_engine.reconnect(std::time::Instant::now()),
        Err(md::Fault::StaleCatalog)
    );
    assert_eq!(
        market_engine
            .reader()
            .quote(handle, std::time::Instant::now())
            .unwrap()
            .freshness,
        md::Freshness::Stale
    );
    assert!(matches!(
        md::bind_catalog(&store, data_auth, feed, request, AGE),
        Err(md::Fault::UnknownIdentifier)
    ));
    let (resolved, _) = md::bind_catalog(
        &store,
        data_auth,
        feed,
        md::SubscribeRequest {
            token: "synthetic-002",
            ..request
        },
        AGE,
    )
    .unwrap();
    assert_eq!(resolved.instrument, data_binding.instrument);
    assert_eq!(resolved.listing, data_binding.listing);
    assert_eq!(resolved.precision.tick, 2);
    println!(
        "PASS Phase 2A market subscription requires current scoped mapping and replaces terms without reinterpreting queued observations"
    );
    assert_eq!(
        updated.listing_terms(listing).unwrap().price_tick,
        BigDecimal::from(2)
    );
    assert!(
        prior.instrument_by_runtime(token_id).is_some()
            && updated.instrument_by_runtime(token_id).is_none()
    );
    assert!(matches!(
        updated.provider_identifier(feed, scope, "synthetic-002", None),
        Resolution::Found(_)
    ));
    assert!(matches!(
        updated.provider_identifier(feed, scope, "synthetic-001", None),
        Resolution::NotFound
    ));
    let Scope::Segment(segment) = scope else {
        unreachable!()
    };
    let historic: (Uuid, Uuid) = sqlx::query_as(IDENTIFIER_AT)
        .bind(feed.namespace)
        .bind(segment)
        .bind("synthetic-001")
        .bind(effective)
        .bind(recorded)
        .fetch_one(&mut reader)
        .await
        .unwrap();
    assert_eq!(historic, (contract, listing));
    println!(
        "PASS supervised synthetic release atomically replaces the runtime view while history and pinned readers remain correct"
    );

    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut concurrent)
        .await
        .unwrap();
    let blocked_store = Arc::clone(&store);
    let mut blocker = role(&options, "parity_test_admin").await;
    sqlx::raw_sql("BEGIN; LOCK TABLE instrument.instrument IN ACCESS EXCLUSIVE MODE")
        .execute(&mut blocker)
        .await
        .unwrap();
    let task = tokio::spawn(async move { blocked_store.refresh(&mut concurrent).await });
    tokio::time::timeout(Duration::from_secs(4),async {
        loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid=$1 AND wait_event_type='Lock')")
                .bind(pid).fetch_one(&mut blocker).await.unwrap();
            if waiting {break;}
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    sqlx::query("ROLLBACK").execute(&mut blocker).await.unwrap();
    assert_eq!(
        store.freshness(AGE),
        Freshness::RefreshFailed(RefreshFailure::Interrupted)
    );
    assert_eq!(store.current().unwrap().generation(), updated.generation());
    store.refresh(&mut reader).await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut reader)
        .await
        .unwrap();
    sqlx::query("SELECT pg_terminate_backend($1,5000)")
        .bind(pid)
        .execute(&mut blocker)
        .await
        .unwrap();
    assert!(store.refresh(&mut reader).await.is_err());
    assert_eq!(
        store.freshness(AGE),
        Freshness::RefreshFailed(RefreshFailure::Read)
    );
    assert!(store.acquire_fresh(AGE).is_err());
    assert_eq!(
        store.current().unwrap().version().publication,
        refresh.publication
    );
    let mut reader = role(&options, "parity_test_app").await;
    store.refresh(&mut reader).await.unwrap();
    assert_eq!(store.freshness(AGE), Freshness::Current);
    println!(
        "PASS interrupted and disconnected runtime refreshes preserve the prior snapshot and fail freshness until recovery"
    );

    let incomplete = CatalogStore::new(
        Limits {
            identifiers: 1,
            ..Limits::default()
        },
        vec![],
    );
    assert!(incomplete.refresh(&mut reader).await.is_err());
    assert_eq!(
        incomplete.freshness(AGE),
        Freshness::Empty(Some(RefreshFailure::Read))
    );
    let boundary: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT clock_timestamp()+interval '3 seconds'")
            .fetch_one(&mut reader)
            .await
            .unwrap();
    let original = std::fs::read_to_string(&second).unwrap();
    let (manifest, contract_json) = original.split_once('\n').unwrap();
    let mut manifest: Value = serde_json::from_str(manifest).unwrap();
    let mut contract_json: Value = serde_json::from_str(contract_json).unwrap();
    manifest["revision"] = json!("scheduled-runtime-fixture");
    manifest["effective_at"] = json!(boundary);
    contract_json["price_tick"] = json!("3");
    let scheduled = write(
        path,
        "scheduled.jsonl",
        format!("{manifest}\n{contract_json}"),
    );
    let receipt = publish_market_fixture(
        &mut writer,
        &scheduled,
        &path.join("archive"),
        Market::McxCommodity,
    )
    .await
    .unwrap();
    assert_eq!(receipt.outcome, "published", "{receipt:?}");
    let time_projection = store.refresh(&mut reader).await.unwrap();
    assert_eq!(time_projection.publication, receipt.version.unwrap());
    let time_generation = store.acquire_fresh(AGE).unwrap();
    assert_eq!(time_generation.version().next_transition, Some(boundary));
    assert_eq!(
        time_generation.listing_terms(listing).unwrap().price_tick,
        BigDecimal::from(2)
    );
    let (_, now) = anchor(&mut reader).await;
    tokio::time::sleep((boundary - now).to_std().unwrap_or_default() + Duration::from_millis(30))
        .await;
    assert_eq!(store.freshness(AGE), Freshness::EffectiveBoundary);
    let after_boundary = store.refresh(&mut reader).await.unwrap();
    assert_eq!(after_boundary.publication, time_projection.publication);
    assert_eq!(
        store
            .acquire_fresh(AGE)
            .unwrap()
            .listing_terms(listing)
            .unwrap()
            .price_tick,
        BigDecimal::from(3)
    );
    println!(
        "PASS scheduled financial terms expire freshness and refresh at the same durable version"
    );
    sqlx::query("DELETE FROM source.dataset_permission WHERE dataset_id=md5('fixture-mcx-commodity')::uuid AND use_code='publish'")
        .execute(&mut admin).await.unwrap();
    assert!(
        publish_market_fixture(
            &mut writer,
            &second,
            &path.join("archive"),
            Market::McxCommodity
        )
        .await
        .is_err()
    );
    assert_eq!(anchor(&mut reader).await.0, after_boundary.publication);
    println!("PASS release authorization and runtime projection budgets fail closed");
}

#[tokio::test]
#[ignore = "uses the isolated release-mode runtime benchmark launcher"]
async fn runtime_postgres_workload() {
    let expected: usize = std::env::var("PARITY_RUNTIME_DATABASE_ROWS")
        .unwrap()
        .parse()
        .unwrap();
    assert!([10_000, 100_000, 250_000].contains(&expected));
    let options = PgConnectOptions::from_str(
        &std::env::var("PARITY_RUNTIME_TEST_DATABASE_URL").expect("use the isolated launcher"),
    )
    .unwrap();
    assert!(is_isolated_test(&options) && options.get_username() == "parity_test_admin");
    let mut admin = role(&options, "parity_test_admin").await;
    // Give the isolated benchmark staging privilege only on this disposable database.
    let name = options.get_database().unwrap();
    assert!(
        name.strip_prefix("parity_test_")
            .is_some_and(|x| x.len() == 32 && x.bytes().all(|c| c.is_ascii_hexdigit()))
    );
    sqlx::query(&format!("GRANT TEMP ON DATABASE {name} TO parity_migrator"))
        .execute(&mut admin)
        .await
        .unwrap();
    sqlx::query("SET ROLE parity_migrator")
        .execute(&mut admin)
        .await
        .unwrap();
    Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
        .await
        .unwrap()
        .run_direct(&mut admin)
        .await
        .unwrap();
    for sql in [
        include_str!("sql/import_registry.sql"),
        include_str!("sql/reference_registry.sql"),
        include_str!("sql/investment_registry.sql"),
        include_str!("sql/markets_registry.sql"),
    ] {
        sqlx::raw_sql(sql).execute(&mut admin).await.unwrap();
    }
    let mut writer = role(&options, "parity_test_ingest").await;
    let dir = tempfile::tempdir().unwrap();
    let equity = support::request(
        &mut admin,
        dir.path(),
        Source::FixtureNse,
        "runtime-cash",
        1,
        "000ABC,EQ,XS0000000009,Synthetic common equity,active\n",
    )
    .await;
    assert_eq!(support::import(&mut writer, &equity).await.accepted, 1);
    let _ =
        sqlx::query_scalar::<_, String>("SELECT set_config('parity.runtime_bench_rows',$1,false)")
            .bind(expected.to_string())
            .fetch_one(&mut admin)
            .await
            .unwrap();
    let seed = std::time::Instant::now();
    sqlx::raw_sql(include_str!("sql/runtime_benchmark.sql"))
        .execute(&mut admin)
        .await
        .unwrap();
    let seed_time = seed.elapsed().as_secs_f64() * 1000.0;
    let mut reader = role(&options, "parity_test_app").await;
    let store = CatalogStore::new(Limits::default(), vec![]);
    let result = store.refresh(&mut reader).await.unwrap();
    let snapshot = store.acquire_fresh(AGE).unwrap();
    assert!(snapshot.instrument_count() >= expected);
    let second = store.refresh(&mut reader).await.unwrap();
    assert_eq!(result.publication, second.publication);
    assert_eq!(
        snapshot.instrument_count(),
        store.current().unwrap().instrument_count()
    );
    println!(
        "RUNTIME_POSTGRES {}",
        json!({"seeded":expected,"instruments":snapshot.instrument_count(),"listings":snapshot.listing_count(),
        "identifiers":snapshot.identifier_count(),"seed_ms":seed_time,"read_ms":result.read_time.as_secs_f64()*1000.0,
        "build_ms":result.build_time.as_secs_f64()*1000.0,"rebuild_read_ms":second.read_time.as_secs_f64()*1000.0,
        "rebuild_build_ms":second.build_time.as_secs_f64()*1000.0,"rebuild_swap_ns":second.swap_time.as_nanos() as u64})
    );
}
