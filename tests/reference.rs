#[path = "reference_performance/faults.rs"]
mod faults;
#[path = "reference_performance/identifier_probe.rs"]
mod identifier_probe;
#[path = "reference_performance/matrix.rs"]
mod matrix;
#[path = "reference_performance/stats.rs"]
mod stats;
#[expect(
    dead_code,
    reason = "the cash-equity bootstrap has its own test target"
)]
mod support;

use std::{
    cell::Cell,
    fs::{self, File},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    process::Command,
    str::FromStr,
    time::{Duration, Instant},
};

use chrono::{DateTime, NaiveDate, Utc};
use flate2::{Compression, write::GzEncoder};
use parity_db::{
    catalog::is_isolated_test,
    input::Source,
    reference::{audit, fixture, publication, queries},
};
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions, types::BigDecimal};
use uuid::Uuid;

use support::{check, import, request, role, write};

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

fn contract(id: usize, underlying: &str, kind: &str) -> Value {
    let option = kind == "option";
    let expiry = format!("2026-12-{:02}", id % 20 + 1);
    let strike = option.then(|| (100 + id / 2).to_string());
    json!({
        "type":"contract", "key":format!("key-{id}"),"series_key":format!("series-{id}"),"underlying":underlying,
        "kind":kind,"original_expiry_date":expiry,"original_strike":strike,
        "option_right":option.then_some(if id.is_multiple_of(2) {"call"} else {"put"}),
        "expiry_date":expiry,"last_trade_at":null,"strike":strike,
        "exercise_style":option.then_some("european"),"lot_size":"50","multiplier":"1","price_tick":"0.05",
        "price_scale":2,"quantity_step":"1","quantity_scale":0,"quantity_freeze":"5000",
        "settlement_method":if underlying.starts_with("isin:") {"physical"} else {"cash"},
        "status":"active","reason":null,"exchange_token":format!("et-{id}"),"provider_token":format!("pt-{id}"),
        "symbol":format!("SYMBOL-{id}"),
    })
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
fn gzip_and_adversarial_fixture_validation() {
    let dir = tempfile::tempdir().unwrap();
    let option = contract(2, "index:index-0", "option");
    let mut equivalent = option.clone();
    equivalent["price_tick"] = json!("0.0500");
    let path = file(
        dir.path(),
        "good.jsonl",
        manifest("initial", 1, None),
        [index(0, "v1"), option.clone(), equivalent],
    );
    let parsed = fixture::read(&path).unwrap();
    assert_eq!(parsed.unique(), 2);
    assert_eq!(parsed.duplicates, 1);
    let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
    gzip.write_all(&fs::read(&path).unwrap()).unwrap();
    let mut compressed = gzip.finish().unwrap();
    let zipped = write(dir.path(), "good.gz", &compressed);
    let decoded = fixture::read(&zipped).unwrap();
    assert_eq!(decoded.contracts[0].value, parsed.contracts[0].value);
    assert_ne!(parsed.artifact.sha256, decoded.artifact.sha256);
    compressed.pop();
    assert!(fixture::read(&write(dir.path(), "truncated.gz", compressed)).is_err());

    for (field, bad) in [
        ("quantity_freeze", json!(null)),
        ("price_tick", json!("0.001")),
        ("underlying", json!("SYMBOL")),
        ("expiry_date", json!("2026-02-30")),
        ("strike", json!("9e500")),
        ("provider_token", json!(null)),
    ] {
        let mut malformed = option.clone();
        malformed[field] = bad;
        let bad = file(
            dir.path(),
            "bad.jsonl",
            manifest("bad", 1, None),
            [malformed],
        );
        assert!(fixture::read(&bad).is_err(), "{field}");
    }
    let mut changed = option.clone();
    changed["key"] = json!("other");
    changed["exchange_token"] = json!("other-exchange");
    changed["provider_token"] = json!("other-provider");
    changed["symbol"] = json!("other-symbol");
    let ambiguous = file(
        dir.path(),
        "ambiguous.jsonl",
        manifest("bad", 1, None),
        [option.clone(), changed],
    );
    assert!(
        fixture::read(&ambiguous)
            .err()
            .unwrap()
            .to_string()
            .contains("ambiguous original")
    );
    let mut duplicate = option.clone();
    duplicate["lot_size"] = json!("60");
    let conflicting = file(
        dir.path(),
        "conflicting.jsonl",
        manifest("bad", 1, None),
        [option, duplicate],
    );
    assert!(
        format!("{:#}", fixture::read(&conflicting).err().unwrap()).contains("conflicting record")
    );

    let csv = b"S.No.,SYMBOL,VOL_FRZ_QTY\r\n1,SYNTH,500\r\n2,SYNTH,0\r\n";
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(csv).unwrap();
    let report = audit::run(
        audit::Profile::NseFoFreeze,
        &write(dir.path(), "freeze.csv.gz", encoder.finish().unwrap()),
    )
    .unwrap();
    assert_eq!(report.rows, 2);
    assert!(report.findings.contains_key("duplicate-key"));
    assert!(report.findings.contains_key("invalid-freeze-record"));
    assert!(
        audit::run(
            audit::Profile::NseFoLots,
            &write(
                dir.path(),
                "invalid.csv",
                "UNDERLYING,SYMBOL,JAN-26,JAN-26\n"
            )
        )
        .is_err()
    );
}

async fn publish(db: &mut PgConnection, file: &Path, dir: &Path) -> publication::Receipt {
    let receipt = publication::publish_fixture(db, file, &dir.join("archive"))
        .await
        .unwrap();
    assert!(receipt.error.is_none(), "{receipt:?}");
    receipt
}

async fn recorded(db: &mut PgConnection, version: i64) -> DateTime<Utc> {
    sqlx::query_scalar(
        "SELECT published_at FROM ops.publication_batch WHERE publication_version=$1",
    )
    .bind(version)
    .fetch_one(db)
    .await
    .unwrap()
}

async fn id(db: &mut PgConnection, key: &str) -> Uuid {
    sqlx::query_scalar(
        "SELECT instrument_id FROM instrument.derivative_contract WHERE continuity_key=$1",
    )
    .bind(key)
    .fetch_one(db)
    .await
    .unwrap()
}

async fn chain(
    db: &mut PgConnection,
    underlying: Uuid,
    effective: DateTime<Utc>,
    expiry: Option<NaiveDate>,
    right: Option<&str>,
) -> Vec<Uuid> {
    sqlx::query_scalar(queries::ACTIVE_CHAIN)
        .bind(underlying)
        .bind(effective)
        .bind(expiry)
        .bind(right)
        .fetch_all(db)
        .await
        .unwrap()
}

async fn alias(
    db: &mut PgConnection,
    value: &str,
    effective: DateTime<Utc>,
    recorded: DateTime<Utc>,
) -> Option<Uuid> {
    let (namespace, segment): (Uuid, Uuid) =
        sqlx::query_as("SELECT md5('exchange-token')::uuid,md5('reference-fixture-segment')::uuid")
            .fetch_one(&mut *db)
            .await
            .unwrap();
    sqlx::query_scalar(queries::IDENTIFIER_AT)
        .bind(namespace)
        .bind(segment)
        .bind(value)
        .bind(effective)
        .bind(recorded)
        .fetch_optional(db)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "use scripts/test-db.ps1 against the isolated PostgreSQL cluster"]
async fn reference_pipeline() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (options, mut admin) = bootstrap(path).await;
    let mut writer = role(&options, "parity_test_ingest").await;
    let mut second = role(&options, "parity_test_ingest").await;
    let mut reader = role(&options, "parity_test_app").await;
    let index_option = contract(0, "index:index-0", "option");
    let index_future = contract(1, "index:index-0", "future");
    let stock_option = contract(2, "isin:XS0000000009", "option");
    let stock_future = contract(3, "isin:XS0000000009", "future");
    let initial = file(
        path,
        "initial.jsonl",
        manifest("initial", 1, None),
        [
            index(0, "v1"),
            member(true, Some("0.25")),
            index_option.clone(),
            index_future.clone(),
            stock_option,
            stock_future,
            index_option.clone(),
        ],
    );
    let (first, rival) = tokio::join!(
        publish(&mut writer, &initial, path),
        publish(&mut second, &initial, path)
    );
    let (first, rival) = if first.outcome == "published" {
        (first, rival)
    } else {
        (rival, first)
    };
    assert_eq!(first.outcome, "published");
    assert_eq!(rival.outcome, "replayed");
    assert_eq!(first.version, rival.version);
    assert_eq!(first.new_contracts, 4);
    assert_eq!(first.duplicates, 1);
    let first_recorded = recorded(&mut admin, first.version.unwrap()).await;
    let original = id(&mut reader, "key-0").await;
    let future = id(&mut reader, "key-1").await;
    let benchmark: Uuid = sqlx::query_scalar(
        "SELECT instrument_id FROM instrument.benchmark WHERE benchmark_key='index-0'",
    )
    .fetch_one(&mut reader)
    .await
    .unwrap();
    assert_eq!(
        chain(&mut reader, benchmark, at(1), None, None).await.len(),
        2
    );
    assert_eq!(
        chain(
            &mut reader,
            benchmark,
            at(1),
            Some("2026-12-01".parse().unwrap()),
            Some("call")
        )
        .await,
        [original]
    );
    assert_eq!(
        alias(&mut reader, "et-0", at(1), first_recorded).await,
        Some(original)
    );
    check(
        &mut admin,
        "all four contract kinds were published with JSONL provenance",
        "SELECT count(DISTINCT (underlying_kind,kind))=4 AND bool_and(e.locator LIKE 'jsonl:%')
         FROM instrument.derivative_contract d JOIN source.evidence e ON e.id=d.evidence_id",
    )
    .await;
    let stock_option_id = id(&mut reader, "key-2").await;
    let rename = request(
        &mut writer,
        path,
        Source::FixtureNse,
        "stock-symbol-change",
        3,
        "RENAMED,EQ,XS0000000009,Synthetic Equity,active\n",
    )
    .await;
    let renamed = import(&mut writer, &rename).await;
    assert_eq!(renamed.outcome, "published");
    assert_eq!(renamed.changed_symbols, 1);

    let stock = file(
        path,
        "stock-continuity.jsonl",
        manifest("initial", 1, Some(&first.sha256)),
        [contract(2, "isin:XS0000000009", "option")],
    );
    assert_eq!(publish(&mut writer, &stock, path).await.new_contracts, 0);
    assert_eq!(id(&mut reader, "key-2").await, stock_option_id);

    let mut adjustment = index_option.clone();
    adjustment["strike"] = json!("120.15");
    adjustment["expiry_date"] = json!("2026-12-22");
    adjustment["lot_size"] = json!("30");
    adjustment["price_tick"] = json!("0.01");
    adjustment["reason"] = json!("synthetic corporate action");
    let mut expired = index_future.clone();
    expired["status"] = json!("expired");
    expired["expiry_date"] = json!("2026-01-02");
    for alias in ["exchange_token", "provider_token", "symbol"] {
        expired[alias] = Value::Null;
    }
    let mut introduced = contract(5, "index:index-0", "option");
    introduced["exchange_token"] = json!("et-1");
    let amend = file(
        path,
        "amend.jsonl",
        manifest("update", 2, None),
        [
            index(0, "v2"),
            member(false, None),
            adjustment.clone(),
            expired,
            introduced,
        ],
    );
    let updated = publish(&mut writer, &amend, path).await;
    let updated_recorded = recorded(&mut admin, updated.version.unwrap()).await;
    let replacement = id(&mut reader, "key-5").await;
    assert_eq!(updated.new_contracts, 1);
    assert_eq!(id(&mut reader, "key-0").await, original);
    assert_eq!(
        alias(&mut reader, "et-1", at(2), updated_recorded).await,
        Some(replacement)
    );
    assert_eq!(
        alias(&mut reader, "et-1", at(2), first_recorded).await,
        Some(future)
    );
    assert_eq!(
        alias(&mut reader, "et-1", at(1), updated_recorded).await,
        Some(future)
    );
    assert_eq!(
        chain(
            &mut reader,
            benchmark,
            at(2),
            Some("2026-12-22".parse().unwrap()),
            Some("call")
        )
        .await,
        [original]
    );
    assert_eq!(
        chain(&mut reader, benchmark, at(2), None, Some("put")).await,
        [replacement]
    );
    let expired_at: Vec<Uuid> = sqlx::query_scalar(queries::EXPIRED_AT)
        .bind(benchmark)
        .bind(at(2))
        .bind(updated_recorded)
        .fetch_all(&mut reader)
        .await
        .unwrap();
    assert_eq!(expired_at, [future]);
    for (effective, known, tick) in [
        (at(1), updated_recorded, "0.05"),
        (at(2), first_recorded, "0.05"),
        (at(2), updated_recorded, "0.01"),
    ] {
        let observed: BigDecimal = sqlx::query_scalar(
            "SELECT t.price_tick FROM instrument.listing_terms t JOIN instrument.derivative_contract d
               ON d.listing_id=t.listing_id WHERE d.instrument_id=$1
               AND t.effective_during @> $2::timestamptz AND t.recorded_during @> $3::timestamptz",
        )
        .bind(original)
        .bind(effective)
        .bind(known)
        .fetch_one(&mut reader)
        .await
        .unwrap();
        assert_eq!(observed, tick.parse::<BigDecimal>().unwrap());
    }
    for (effective, known, count) in [
        (at(1), updated_recorded, 1),
        (at(2), first_recorded, 1),
        (at(2), updated_recorded, 0),
    ] {
        let members: Vec<Uuid> = sqlx::query_scalar(queries::CONSTITUENTS_AT)
            .bind(benchmark)
            .bind(effective)
            .bind(known)
            .fetch_all(&mut reader)
            .await
            .unwrap();
        assert_eq!(members.len(), count);
    }

    let mut corrected = adjustment.clone();
    corrected["quantity_freeze"] = json!("2700");
    let fix = file(
        path,
        "fix.jsonl",
        manifest("update", 2, Some(&updated.sha256)),
        [corrected.clone()],
    );
    let correction = publish(&mut writer, &fix, path).await;
    let correction_recorded = recorded(&mut admin, correction.version.unwrap()).await;
    let replay = publish(&mut writer, &fix, path).await;
    assert_eq!(replay.outcome, "replayed");
    assert_eq!(replay.version, correction.version);
    for (effective, known, freeze, expected_lot, strike) in [
        (at(1), correction_recorded, "5000", "50", "100"),
        (at(2), first_recorded, "5000", "50", "100"),
        (at(2), updated_recorded, "5000", "30", "120.15"),
        (at(2), correction_recorded, "2700", "30", "120.15"),
    ] {
        let spec: (BigDecimal, BigDecimal, BigDecimal) = sqlx::query_as(queries::SPECIFICATION_AT)
            .bind(original)
            .bind(effective)
            .bind(known)
            .fetch_one(&mut reader)
            .await
            .unwrap();
        assert_eq!(
            spec,
            (
                freeze.parse().unwrap(),
                expected_lot.parse().unwrap(),
                strike.parse().unwrap()
            )
        );
    }
    let mut suspended = corrected.clone();
    suspended["status"] = json!("suspended");
    let suspend = file(
        path,
        "suspend.jsonl",
        manifest("suspend", 3, None),
        [suspended],
    );
    let suspended = publish(&mut writer, &suspend, path).await;
    assert_eq!(
        chain(&mut reader, benchmark, at(3), None, None).await,
        [replacement]
    );

    let mut collision = contract(6, "index:index-0", "option");
    collision["exchange_token"] = json!("et-1");
    let mut rebind = corrected.clone();
    rebind["original_strike"] = json!("110");
    let reject_cases = [
        (
            "unknown",
            manifest("unknown", 4, None),
            vec![index(2, "v1"), contract(7, "index:index-404", "option")],
            "unresolved benchmark",
        ),
        (
            "alias",
            manifest("alias", 4, None),
            vec![index(2, "v1"), collision],
            "conflicting identifier",
        ),
        (
            "rebind",
            manifest("rebind", 4, None),
            vec![rebind],
            "continuity key conflicts",
        ),
        (
            "revision",
            manifest("suspend", 4, None),
            vec![corrected.clone()],
            "conflicting source revision",
        ),
        (
            "bad-correction",
            manifest("suspend", 3, Some(&updated.sha256)),
            vec![corrected],
            "current artifact hash",
        ),
        (
            "cycle",
            manifest("cycle", 4, None),
            vec![
                index(2, "v1"),
                json!({"type":"member","benchmark":"index-0","member":"index:index-2","present":true}),
                json!({"type":"member","benchmark":"index-2","member":"index:index-0","present":true}),
            ],
            "cyclic membership",
        ),
    ];
    for (name, version, rows, reason) in reject_cases {
        let rejected = file(path, &format!("{name}.jsonl"), version, rows);
        let receipt = publication::publish_fixture(&mut writer, &rejected, &path.join("archive"))
            .await
            .unwrap();
        assert_eq!(receipt.outcome, "rejected");
        assert!(
            receipt.error.as_ref().unwrap().contains(reason),
            "{receipt:?}"
        );
        assert_eq!(receipt.version, None);
    }
    check(
        &mut admin,
        "rollback preserves checkpoint, original contracts and rejection receipts",
        &format!(
            "SELECT ops.catalog_version()={}
            AND (SELECT count(*) FROM instrument.derivative_contract)=5
            AND (SELECT count(*) FROM ops.rejected_record WHERE reason_code='reference-conflict')=6
            AND NOT EXISTS(SELECT FROM instrument.benchmark WHERE benchmark_key='index-2')",
            suspended.version.unwrap()
        ),
    )
    .await;
    check(
        &mut admin,
        "methodology history preserves both releases",
        "SELECT count(*)=3 AND count(DISTINCT revision)=2 FROM instrument.benchmark_methodology",
    )
    .await;

    let cli = Command::new(env!("CARGO_BIN_EXE_parity-reference"))
        .args(["check-fixture", "--file"])
        .arg(&initial)
        .output()
        .unwrap();
    assert!(cli.status.success(), "{:?}", cli);
    let cli = Command::new(env!("CARGO_BIN_EXE_parity-reference"))
        .env(
            "PARITY_REFERENCE_DATABASE_URL",
            std::env::var("PARITY_REFERENCE_TEST_DATABASE_URL").unwrap(),
        )
        .args(["publish-fixture", "--file"])
        .arg(&fix)
        .arg("--archive")
        .arg(path.join("archive"))
        .output()
        .unwrap();
    assert!(cli.status.success(), "{:?}", cli);
    assert!(String::from_utf8_lossy(&cli.stdout).contains("replayed"));

    sqlx::raw_sql(include_str!("sql/reference_incomplete.sql"))
        .execute(&mut admin)
        .await
        .unwrap();
    assert_eq!(
        chain(&mut reader, benchmark, at(3), None, None).await,
        [replacement]
    );
    faults::exercise(&options, &mut admin, &mut reader, path).await;
    cross_batch_identifier_handoff(path, &mut writer, &mut reader, &mut admin).await;
}

async fn cross_batch_identifier_handoff(
    path: &Path,
    writer: &mut PgConnection,
    reader: &mut PgConnection,
    admin: &mut PgConnection,
) {
    let previous = |i, key| {
        let mut row = contract(i, "index:index-0", "option");
        row["key"] = json!(key);
        row
    };
    let left = previous(10_001, "a-transfer");
    let right = previous(10_002, "z-transfer");
    let initial = file(
        path,
        "handoff-seed",
        manifest("handoff-seed", 16, None),
        [left.clone(), right.clone()],
    );
    let baseline = publish(writer, &initial, path).await;
    let left_id = id(reader, "a-transfer").await;
    let right_id = id(reader, "z-transfer").await;
    let old_recorded = recorded(admin, baseline.version.unwrap()).await;
    let mut new_left = left;
    new_left["exchange_token"] = right["exchange_token"].clone();
    let mut new_right = right;
    new_right["exchange_token"] = json!("replacement-token");
    let updated = file(
        path,
        "handoff",
        manifest("handoff", 17, None),
        std::iter::once(new_left.clone())
            .chain((20_000..21_999).map(|i| contract(i, "index:index-0", "option")))
            .chain([new_right.clone()]),
    );
    let committed = publish(writer, &updated, path).await;
    assert_eq!(committed.new_contracts, 1_999);
    let new_recorded = recorded(admin, committed.version.unwrap()).await;
    assert_eq!(
        alias(reader, "et-10002", at(17), old_recorded).await,
        Some(right_id)
    );
    assert_eq!(
        alias(reader, "et-10002", at(16), new_recorded).await,
        Some(right_id)
    );
    assert_eq!(
        alias(reader, "et-10002", at(17), new_recorded).await,
        Some(left_id)
    );
    assert_eq!(
        alias(reader, "replacement-token", at(17), new_recorded).await,
        Some(right_id)
    );

    let unchanged = file(
        path,
        "handoff-repeat",
        manifest("handoff-repeat", 18, None),
        [new_left, new_right],
    );
    let repeat = publish(writer, &unchanged, path).await;
    assert_eq!(repeat.new_contracts, 0);
    let stages = serde_json::to_value(&repeat.stages).unwrap();
    assert_eq!(stages["identifier_rows_closed"], 0);
    assert_eq!(stages["identifier_rows_inserted"], 0);
    check(admin,"identifier handoff across batches preserves recorded predecessors and avoids unchanged writes",
        "SELECT (SELECT count(*) FROM instrument.identifier_assignment a JOIN instrument.derivative_contract d
                    ON d.instrument_id=a.instrument_id
                 WHERE d.continuity_key IN ('a-transfer','z-transfer')
                   AND coalesce(series_code::text,'')='')=10").await;
}

fn percentiles(samples: &mut [f64]) -> [f64; 3] {
    samples.sort_unstable_by(f64::total_cmp);
    [50, 95, 99].map(|p| samples[(samples.len() * p).div_ceil(100) - 1])
}

fn peak_working_set() -> u64 {
    let output = Command::new("powershell.exe")
        .args([
            "-NoProfile",
            "-Command",
            &format!("(Get-Process -Id {}).PeakWorkingSet64", std::process::id()),
        ])
        .output()
        .unwrap();
    String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

#[tokio::test]
#[ignore = "use scripts/test-db.ps1 -ReferenceBenchmarkRows"]
async fn reference_benchmark() {
    let rows: usize = std::env::var("PARITY_REFERENCE_BENCHMARK_ROWS")
        .unwrap()
        .parse()
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (options, mut admin) = bootstrap(path).await;
    let mut writer = role(&options, "parity_test_ingest").await;
    let mut reader = role(&options, "parity_test_app").await;
    let indexes = file(
        path,
        "indexes",
        manifest("indexes", 1, None),
        (0..100).map(|n| index(n, "v1")).chain([member(true, None)]),
    );
    publish(&mut writer, &indexes, path).await;
    let key: Uuid = sqlx::query_scalar(
        "SELECT instrument_id FROM instrument.benchmark WHERE benchmark_key='index-0'",
    )
    .fetch_one(&mut reader)
    .await
    .unwrap();
    let make = |i: usize| {
        let underlying = if i.is_multiple_of(101) {
            "isin:XS0000000009".to_string()
        } else {
            format!("index:index-{}", i % 100)
        };
        contract(
            i,
            &underlying,
            if i.is_multiple_of(12) {
                "future"
            } else {
                "option"
            },
        )
    };
    let baseline_rows = 100;
    let baseline = file(
        path,
        "baseline.jsonl",
        manifest("baseline", 2, None),
        (rows..rows + baseline_rows).map(|i| contract(i, "index:index-0", "option")),
    );
    publish(&mut writer, &baseline, path).await;
    let contracts = file(
        path,
        "work.jsonl",
        manifest("initial", 3, None),
        (0..rows).map(make),
    );
    let bytes = fs::metadata(&contracts).unwrap().len();
    stats::flush(&mut writer).await;
    stats::setup(&mut admin).await;
    stats::collect(&mut admin, "seed").await;
    let done = Cell::new(false);
    let (initial, mut samples) = tokio::join!(
        async {
            let result = publish(&mut writer, &contracts, path).await;
            done.set(true);
            result
        },
        async {
            let mut samples = Vec::new();
            while !done.get() {
                let started = Instant::now();
                assert!(chain(&mut reader, key, at(3), None, None).await.len() >= baseline_rows);
                samples.push(started.elapsed().as_secs_f64() * 1000.0);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            samples
        }
    );
    assert_eq!(initial.new_contracts, rows);
    stats::flush(&mut writer).await;
    stats::flush(&mut reader).await;
    stats::collect(&mut admin, "initial").await;
    let replay = publish(&mut writer, &contracts, path).await;
    assert_eq!(replay.outcome, "replayed");
    stats::flush(&mut writer).await;
    stats::collect(&mut admin, "replay").await;
    let update = file(
        path,
        "update.jsonl",
        manifest("update", 4, None),
        (0..100).map(|i| {
            let mut row = make(i);
            row["lot_size"] = json!("45");
            row
        }),
    );
    let incremental = publish(&mut writer, &update, path).await;
    assert_eq!(incremental.new_contracts, 0);
    assert_eq!(incremental.accepted, 100);
    stats::flush(&mut writer).await;
    stats::collect(&mut admin, "incremental").await;
    sqlx::raw_sql("ANALYZE instrument.derivative_contract; ANALYZE instrument.contract_specification;
                  ANALYZE instrument.listing_terms; ANALYZE instrument.lifecycle; ANALYZE instrument.identifier_assignment;")
        .execute(&mut admin).await.unwrap();
    let mut steady = Vec::new();
    for _ in 0..50 {
        let started = Instant::now();
        let chain_rows = chain(&mut reader, key, at(4), None, None).await;
        assert!(chain_rows.len() >= rows / 110 + baseline_rows);
        steady.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    let concurrent_n = samples.len();
    let counts: (i64,i64,i64,i64,i64) = sqlx::query_as("SELECT
        (SELECT count(*) FROM instrument.derivative_contract),(SELECT count(*) FROM instrument.contract_specification),
        (SELECT count(*) FROM instrument.listing_terms),(SELECT count(*) FROM instrument.lifecycle),
        (SELECT count(*) FROM instrument.identifier_assignment WHERE scope_kind='segment' AND standard='generic')")
        .fetch_one(&mut admin).await.unwrap();
    println!(
        "REFERENCE_RESULT {}",
        json!({"unique_contracts":rows,"baseline_contracts":baseline_rows,"contract_input_bytes":bytes,
        "initial":initial,"unchanged_replay":replay,"incremental":incremental,"concurrent_chain_samples":concurrent_n,
        "concurrent_chain_ms":percentiles(&mut samples),"steady_chain_ms":percentiles(&mut steady),
        "peak_working_set_bytes":peak_working_set(),"physical_counts":counts})
    );
    let plan = format!("EXPLAIN (ANALYZE, BUFFERS, WAL) {}", queries::ACTIVE_CHAIN);
    let chain_plan: Vec<String> = sqlx::query_scalar(&plan)
        .bind(key)
        .bind(at(4))
        .bind(None::<NaiveDate>)
        .bind(None::<&str>)
        .fetch_all(&mut reader)
        .await
        .unwrap();
    println!("REFERENCE_CHAIN_PLAN\n{}", chain_plan.join("\n"));
    let expiry = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
    let filtered: Vec<String> = sqlx::query_scalar(&plan)
        .bind(key)
        .bind(at(4))
        .bind(Some(expiry))
        .bind(Some("call"))
        .fetch_all(&mut reader)
        .await
        .unwrap();
    println!("REFERENCE_FILTERED_CHAIN_PLAN\n{}", filtered.join("\n"));
    let alias = format!("EXPLAIN (ANALYZE, BUFFERS) {}", queries::IDENTIFIER_AT);
    let (namespace, segment): (Uuid, Uuid) =
        sqlx::query_as("SELECT md5('exchange-token')::uuid,md5('reference-fixture-segment')::uuid")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    let id_plan: Vec<String> = sqlx::query_scalar(&alias)
        .bind(namespace)
        .bind(segment)
        .bind("et-199")
        .bind(at(3))
        .bind(recorded(&mut admin, initial.version.unwrap()).await)
        .fetch_all(&mut reader)
        .await
        .unwrap();
    println!("REFERENCE_IDENTIFIER_PLAN\n{}", id_plan.join("\n"));
    let member_plan: Vec<String> = sqlx::query_scalar(&format!(
        "EXPLAIN (ANALYZE, BUFFERS) {}",
        queries::CONSTITUENTS_AT
    ))
    .bind(key)
    .bind(at(4))
    .bind(recorded(&mut admin, initial.version.unwrap()).await)
    .fetch_all(&mut reader)
    .await
    .unwrap();
    println!("REFERENCE_CONSTITUENTS_PLAN\n{}", member_plan.join("\n"));
    stats::plan_counts(&mut reader).await;
    if stats::cold_catalog(&mut admin).await {
        let cold: Vec<String> = sqlx::query_scalar(&plan)
            .bind(key)
            .bind(at(4))
            .bind(Some(expiry))
            .bind(Some("call"))
            .fetch_all(&mut reader)
            .await
            .unwrap();
        println!(
            "REFERENCE_SHARED_BUFFER_COLD_CHAIN_PLAN\n{}",
            cold.join("\n")
        );
    }
    stats::source_stages(&contracts);
    identifier_probe::run(&mut admin).await;
}
