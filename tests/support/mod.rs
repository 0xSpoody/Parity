use std::{path::Path, str::FromStr};

use chrono::{DateTime, FixedOffset};
use parity_db::{
    catalog::{Request, Summary, is_isolated_test, prepare, publish},
    input::{Format, Source},
};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use uuid::Uuid;

pub const HEADER: &str = "symbol,series,isin,display_name,status\n";
pub const CROSSWALK: &str = include_str!("../fixtures/synthetic-crosswalk.csv");

pub fn at(day: u8) -> DateTime<FixedOffset> {
    format!("2024-01-{day:02}T09:15:00+05:30").parse().unwrap()
}

pub fn write(dir: &Path, name: &str, contents: impl AsRef<[u8]>) -> std::path::PathBuf {
    let file = dir.join(name);
    std::fs::write(&file, contents).unwrap();
    file
}

pub async fn bootstrap() -> (PgConnectOptions, PgConnection) {
    let url = std::env::var("PARITY_IMPORT_TEST_DATABASE_URL").expect("run scripts/test-db.ps1");
    let options = PgConnectOptions::from_str(&url).unwrap();
    assert!(is_isolated_test(&options));
    assert_eq!(options.get_username(), "parity_test_admin");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    sqlx::raw_sql("SET ROLE parity_migrator")
        .execute(&mut admin)
        .await
        .unwrap();
    let migration_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut migrations = sqlx::migrate::Migrator::new(migration_path).await.unwrap();
    migrations.migrations.to_mut().retain(|m| m.version <= 9);
    migrations.run_direct(&mut admin).await.unwrap();
    let migrated: bool =
        sqlx::query_scalar("SELECT count(*) = 9 FROM public._sqlx_migrations WHERE success")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(migrated);
    sqlx::raw_sql(include_str!("../sql/import_registry.sql"))
        .execute(&mut admin)
        .await
        .unwrap();
    (options, admin)
}

pub async fn role(options: &PgConnectOptions, role: &str) -> PgConnection {
    PgConnection::connect_with(&options.clone().username(role))
        .await
        .unwrap()
}

pub async fn request(
    db: &mut PgConnection,
    dir: &Path,
    source: Source,
    revision: &str,
    day: u8,
    contents: &str,
) -> Request {
    let (segment, namespace) = match source {
        Source::FixtureNse => ("fixture-xa-cash", "fixture-xa-symbol"),
        Source::FixtureBse => ("fixture-xb-cash", "fixture-xb-symbol"),
        _ => panic!("test request only allows synthetic sources"),
    };
    let (segment, symbol_namespace, issuer_registry): (Uuid, Uuid, Uuid) =
        sqlx::query_as("SELECT md5($1)::uuid,md5($2)::uuid,md5('fixture-corporates')::uuid")
            .bind(segment)
            .bind(namespace)
            .fetch_one(db)
            .await
            .unwrap();
    let archive = dir.join("archive");
    std::fs::create_dir_all(&archive).unwrap();
    Request {
        source,
        dataset: "equities".into(),
        crosswalk_dataset: "verified".into(),
        format: Format::FixtureEquityV1,
        revision: revision.into(),
        effective_at: at(day),
        source_published_at: None,
        file: write(
            dir,
            &format!("{revision}.csv"),
            format!("{HEADER}{contents}"),
        ),
        crosswalk: write(dir, "crosswalk.csv", CROSSWALK),
        archive,
        segment,
        symbol_namespace,
        issuer_registry,
        corrects: None,
    }
}

pub async fn import(db: &mut PgConnection, request: &Request) -> Summary {
    let staged = prepare(db, request).await.unwrap();
    publish(db, staged).await.unwrap()
}

pub async fn check(db: &mut PgConnection, name: &str, query: &str) {
    let result: bool = sqlx::query_scalar(query).fetch_one(db).await.unwrap();
    assert!(result, "{name}");
    println!("PASS {name}");
}
