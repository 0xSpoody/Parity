#[allow(dead_code, reason = "shared registry and cash importer support")]
mod support;

use std::{path::Path, str::FromStr, time::Duration};

use parity_db::{
    catalog::is_isolated_test,
    input::Source,
    runtime::{CatalogStore, Limits, MarketFilter, Resolution, SearchRequest},
};
use serde_json::json;
use sqlx::{migrate::Migrator, postgres::PgConnectOptions};
use support::{check, role};

const AGE: Duration = Duration::from_secs(60);

#[tokio::test]
#[ignore = "uses the isolated PostgreSQL launcher"]
async fn supervised_runtime_release() {
    let options = PgConnectOptions::from_str(
        &std::env::var("PARITY_RUNTIME_TEST_DATABASE_URL").expect("use the isolated launcher"),
    )
    .unwrap();
    assert!(is_isolated_test(&options) && options.get_username() == "parity_test_admin");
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
        "Runtime role can resolve supported catalog data with an isolated capability projection",
        "SELECT (SELECT count(*)=35 FROM public._sqlx_migrations WHERE success)
            AND has_function_privilege('parity_app','instrument.runtime_capabilities()','EXECUTE')
            AND NOT has_schema_privilege('parity_app','source','USAGE')",
    )
    .await;
    sqlx::raw_sql(include_str!("sql/import_registry.sql"))
        .execute(&mut admin)
        .await
        .unwrap();
    let mut writer = role(&options, "parity_test_ingest").await;
    let mut reader = role(&options, "parity_test_app").await;
    let dir = tempfile::tempdir().unwrap();
    let equity = support::request(
        &mut admin,
        dir.path(),
        Source::FixtureNse,
        "runtime-cash",
        1,
        "000ABC,EQ,XS0000000009,Synthetic common equity,active
",
    )
    .await;
    assert_eq!(support::import(&mut writer, &equity).await.accepted, 1);
    let store = CatalogStore::new(Limits::default(), vec![]);
    store.refresh(&mut reader).await.unwrap();
    let prior = store.acquire_fresh(AGE).unwrap();
    let Resolution::Found(found) = prior.symbol("000ABC", Some("EQ"), MarketFilter::default())
    else {
        panic!("equity missing")
    };
    let id = found.instrument.id;
    let amended = support::request(
        &mut admin,
        dir.path(),
        Source::FixtureNse,
        "runtime-renamed",
        2,
        "RENAMED,EQ,XS0000000009,Synthetic common equity,active
",
    )
    .await;
    let result = support::import(&mut writer, &amended).await;
    assert_eq!(result.changed_symbols, 1, "{result:?}");
    store.refresh(&mut reader).await.unwrap();
    let current = store.acquire_fresh(AGE).unwrap();
    assert_ne!(prior.generation(), current.generation());
    assert!(
        matches!(current.symbol("RENAMED", Some("EQ"), MarketFilter::default()), Resolution::Found(t) if t.instrument.id == id)
    );
    assert!(matches!(
        current.symbol("000ABC", Some("EQ"), MarketFilter::default()),
        Resolution::NotFound
    ));
    assert!(
        matches!(prior.symbol("000ABC", Some("EQ"), MarketFilter::default()), Resolution::Found(t) if t.instrument.id == id)
    );
    let hits = current
        .search(SearchRequest {
            query: "synthetic common",
            market: MarketFilter::default(),
            asset_class: None,
            after: None,
            limit: 5,
        })
        .unwrap()
        .hits;
    assert_eq!(hits[0].instrument.id, id);
    println!(
        "PASS supported instrument identity and catalog generation stay consistent across a symbol change"
    );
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
