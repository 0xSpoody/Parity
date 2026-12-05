#[expect(
    dead_code,
    reason = "the cash-equity bootstrap has its own test target"
)]
mod support;

use std::{
    fs::File,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    process::Command,
    str::FromStr,
};

use chrono::{DateTime, Utc};
use flate2::{Compression, write::GzEncoder};
use parity_db::{
    catalog::is_isolated_test,
    input::Source,
    reference::{audit, fixture, publication, queries},
};
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions, types::BigDecimal};
use uuid::Uuid;

use support::{check, import, request, role};

fn at(day: u8) -> DateTime<Utc> {
    format!("2026-01-{day:02}T09:00:00Z").parse().unwrap()
}

fn manifest(revision: &str, day: u8, corrects: Option<&str>) -> Value {
    json!({"type":"manifest", "fixture":true, "format":fixture::FORMAT, "revision":revision,
        "effective_at":at(day), "corrects":corrects})
}

fn index(id: usize, revision: &str) -> Value {
    json!({"type":"index","key":format!("index-{id}"),"name":format!("Synthetic Index {id}"),
        "category":"broad-market","methodology_revision":revision,"methodology_ref":format!("test:{revision}")})
}

fn member(present: bool, weight: Option<&str>) -> Value {
    json!({"type":"member","benchmark":"index-0","member":"isin:XS0000000009","present":present,"weight":weight})
}

fn file(dir: &Path, name: &str, manifest: Value, rows: impl IntoIterator<Item = Value>) -> PathBuf {
    let path = dir.join(name);
    let mut writer = BufWriter::new(File::create(&path).unwrap());
    for row in std::iter::once(manifest).chain(rows) {
        serde_json::to_writer(&mut writer, &row).unwrap();
        writeln!(writer).unwrap();
    }
    writer.flush().unwrap();
    path
}

async fn bootstrap(dir: &Path) -> (PgConnectOptions, PgConnection) {
    let url = std::env::var("PARITY_REFERENCE_TEST_DATABASE_URL").expect("use scripts/test-db.ps1");
    let options = PgConnectOptions::from_str(&url).unwrap();
    assert!(is_isolated_test(&options));
    assert_eq!(options.get_username(), "parity_test_admin");
    let mut db = PgConnection::connect_with(&options).await.unwrap();
    sqlx::raw_sql("SET ROLE parity_migrator")
        .execute(&mut db)
        .await
        .unwrap();
    let migrations =
        sqlx::migrate::Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
            .await
            .unwrap();
    migrations.run_direct(&mut db).await.unwrap();
    migrations.run_direct(&mut db).await.unwrap();
    check(
        &mut db,
        "Phase 1D fresh migration and checksum verification",
        "SELECT count(*)=10 FROM public._sqlx_migrations WHERE success AND version<=10",
    )
    .await;
    check(
        &mut db,
        "Phase 1D-P fresh migration verifies selective exclusion keys",
        "SELECT count(*)=1 FROM public._sqlx_migrations WHERE success AND version=11
          AND EXISTS (SELECT FROM pg_constraint WHERE conname='identifier_assignment_scoped_value_excl'
            AND pg_get_constraintdef(oid) LIKE 'EXCLUDE USING gist (value WITH =,%')",
    ).await;
    sqlx::raw_sql(include_str!("sql/import_registry.sql"))
        .execute(&mut db)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!("sql/reference_registry.sql"))
        .execute(&mut db)
        .await
        .unwrap();
    let mut writer = role(&options, "parity_test_ingest").await;
    let equity = request(
        &mut writer,
        dir,
        Source::FixtureNse,
        "stock",
        2,
        "000ABC,EQ,XS0000000009,Synthetic Equity,active\n",
    )
    .await;
    assert_eq!(import(&mut writer, &equity).await.outcome, "published");
    (options, db)
}

#[test]
fn index_profiles_and_rejected_contract_fixture() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("members.csv.gz");
    let mut gzip = GzEncoder::new(File::create(&path).unwrap(), Compression::default());
    gzip.write_all(
        b"Company Name,Industry,Symbol,Series,ISIN Code
Example,Industrial,SYN,EQ,XS0000000009
",
    )
    .unwrap();
    gzip.finish().unwrap();
    let report =
        serde_json::to_value(audit::run(audit::Profile::NseIndexMembers, &path).unwrap()).unwrap();
    assert_eq!(report["rows"], 1);
    assert_eq!(report["findings"], json!({}));
    let retired = file(
        dir.path(),
        "retired.jsonl",
        manifest("retired", 3, None),
        [index(0, "v1"), json!({"type":"contract","kind":"future"})],
    );
    assert!(fixture::read(&retired).is_err());
}

#[tokio::test]
#[ignore = "use scripts/test-db.ps1 against the isolated PostgreSQL cluster"]
async fn reference_pipeline() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let archive = path.join("archive");
    std::fs::create_dir(&archive).unwrap();
    let (options, mut admin) = bootstrap(path).await;
    let mut writer = role(&options, "parity_test_ingest").await;
    let mut second = role(&options, "parity_test_ingest").await;
    let mut reader = role(&options, "parity_test_app").await;
    let initial = file(
        path,
        "initial.jsonl",
        manifest("initial", 3, None),
        [index(0, "v1"), member(true, Some("0.25")), index(0, "v1")],
    );
    let (first, rival) = tokio::join!(
        publication::publish_fixture(&mut writer, &initial, &archive),
        publication::publish_fixture(&mut second, &initial, &archive)
    );
    let (first, rival) = (first.unwrap(), rival.unwrap());
    let (first, rival) = if first.outcome == "published" {
        (first, rival)
    } else {
        (rival, first)
    };
    assert_eq!(first.outcome, "published");
    assert_eq!(rival.outcome, "replayed");
    assert_eq!(first.version, rival.version);
    assert_eq!(first.duplicates, 1);
    let benchmark: Uuid = sqlx::query_scalar(
        "SELECT instrument_id FROM instrument.benchmark WHERE benchmark_key='index-0'",
    )
    .fetch_one(&mut reader)
    .await
    .unwrap();
    let correction = file(
        path,
        "corrected.jsonl",
        manifest("initial", 3, Some(&first.sha256)),
        [index(0, "v2"), member(true, Some("0.5"))],
    );
    let corrected = publication::publish_fixture(&mut writer, &correction, &archive)
        .await
        .unwrap();
    assert_eq!(corrected.outcome, "published", "{corrected:?}");
    assert_eq!(corrected.accepted, 2);
    for (version, weight) in [
        (first.version.unwrap(), "0.25"),
        (corrected.version.unwrap(), "0.5"),
    ] {
        let known: DateTime<Utc> = sqlx::query_scalar(
            "SELECT published_at FROM ops.publication_batch WHERE publication_version=$1",
        )
        .bind(version)
        .fetch_one(&mut admin)
        .await
        .unwrap();
        let (_, actual): (Uuid, Option<BigDecimal>) = sqlx::query_as(queries::CONSTITUENTS_AT)
            .bind(benchmark)
            .bind(at(3))
            .bind(known)
            .fetch_one(&mut reader)
            .await
            .unwrap();
        assert_eq!(actual, Some(weight.parse().unwrap()));
    }
    let cycle = file(
        path,
        "cycle.jsonl",
        manifest("cycle", 4, None),
        [
            index(1, "v1"),
            json!({"type":"member","benchmark":"index-0","member":"index:index-1","present":true}),
            json!({"type":"member","benchmark":"index-1","member":"index:index-0","present":true}),
        ],
    );
    let rejected = publication::publish_fixture(&mut writer, &cycle, &archive)
        .await
        .unwrap();
    assert_eq!(rejected.outcome, "rejected", "{rejected:?}");
    assert_eq!(rejected.version, None);
    check(&mut admin, "INDEX membership cycle rolled back atomically",
        &format!("SELECT ops.catalog_version()={} AND NOT EXISTS(SELECT FROM instrument.benchmark WHERE benchmark_key='index-1')", corrected.version.unwrap())).await;
    let cli = Command::new(env!("CARGO_BIN_EXE_parity-reference"))
        .args(["check-fixture", "--file"])
        .arg(&initial)
        .output()
        .unwrap();
    assert!(cli.status.success(), "{cli:?}");
}
