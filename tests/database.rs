use std::{borrow::Cow, path::Path, str::FromStr};

use sqlx::Connection;
use sqlx::postgres::{PgConnectOptions, PgConnection};

mod hardening;

async fn run(connection: &mut PgConnection, statements: &str) {
    sqlx::raw_sql(statements)
        .execute(connection)
        .await
        .unwrap_or_else(|error| panic!("{error}\nwhile executing\n{statements}"));
}

async fn verify(connection: &mut PgConnection, label: &str, predicate: &str) {
    let result = sqlx::query_scalar::<_, bool>(predicate)
        .fetch_one(connection)
        .await
        .unwrap_or_else(|error| panic!("{label}: {error}"));
    assert!(result, "{label}");
    println!("PASS {label}");
}

async fn reject(connection: &mut PgConnection, label: &str, state: &str, statements: &str) {
    let error = sqlx::raw_sql(statements)
        .execute(connection)
        .await
        .expect_err(label);
    let actual = error.as_database_error().and_then(|error| error.code());
    assert_eq!(actual.as_deref(), Some(state), "{label}: {error}");
    println!("PASS {label}");
}

fn test_options(variable: &str) -> PgConnectOptions {
    let url = std::env::var(variable).expect("isolated test database URL required");
    let options = PgConnectOptions::from_str(&url).expect("valid test database connection options");
    let suffix = options
        .get_database()
        .and_then(|name| name.strip_prefix("parity_test_"))
        .expect("expected disposable parity_test_<32 hex digits> database");
    assert!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_eq!(options.get_host(), "127.0.0.1");
    assert_eq!(options.get_username(), "parity_test_admin");
    assert!(options.get_socket().is_none());
    options
}

async fn migrations() -> sqlx::migrate::Migrator {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut migrator = sqlx::migrate::Migrator::new(path)
        .await
        .expect("load SQLx migrations");
    // Keep the Phase 1A audit runnable at its original schema boundary.
    migrator
        .migrations
        .to_mut()
        .retain(|migration| migration.version <= 8);
    migrator
}

#[tokio::test]
#[ignore = "run with the isolated cluster launcher in docs/TESTING.md"]
async fn original_invariants_and_forward_upgrade() {
    let options = test_options("PARITY_TEST_DATABASE_URL");
    let mut db = PgConnection::connect_with(&options).await.unwrap();
    let version: String = sqlx::query_scalar("SHOW server_version")
        .fetch_one(&mut db)
        .await
        .unwrap();
    println!("PostgreSQL {version}");
    verify(
        &mut db,
        "fresh isolated database",
        "SELECT NOT EXISTS (SELECT FROM pg_namespace WHERE nspname IN ('reference','source','ops','instrument'))
         AND to_regclass('public._sqlx_migrations') IS NULL",
    )
    .await;
    run(&mut db, "SET ROLE parity_migrator").await;
    let full_migrator = migrations().await;
    let original = sqlx::migrate::Migrator {
        migrations: Cow::Owned(
            full_migrator
                .iter()
                .filter(|migration| migration.version <= 5)
                .cloned()
                .collect(),
        ),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    original
        .run_direct(&mut db)
        .await
        .expect("fresh SQLx migration");
    original
        .run_direct(&mut db)
        .await
        .expect("repeat SQLx migration");
    verify(
        &mut db,
        "five successful migrations and 37 foundation tables",
        "SELECT (SELECT count(*) FROM public._sqlx_migrations WHERE success) = 5
          AND (SELECT count(*) FROM information_schema.tables
              WHERE table_schema IN ('reference','source','ops','instrument')) = 37
          AND (SELECT count(*) FROM pg_namespace
              WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema') = 5",
    )
    .await;
    run(&mut db, include_str!("sql/registry.sql")).await;
    run(&mut db, "SET ROLE parity_ingest").await;
    run(&mut db, include_str!("sql/fixtures.sql")).await;
    versioned_registries(&mut db).await;
    fixtures_and_constraints(&mut db).await;
    temporal_and_access(&mut db).await;
    reproduce_original_findings(&mut db, &options).await;
    hardening::verify_forward_upgrade(&mut db, &full_migrator).await;
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut latest = sqlx::migrate::Migrator::new(path).await.unwrap();
    latest
        .migrations
        .to_mut()
        .retain(|migration| migration.version <= 9);
    latest
        .run_direct(&mut db)
        .await
        .expect("Phase 1B forward migration");
    latest
        .run_direct(&mut db)
        .await
        .expect("Phase 1B checksum validation");
    verify(
        &mut db,
        "Phase 1B manifest migrates over populated data with existing identities intact",
        "SELECT (SELECT count(*) FROM public._sqlx_migrations WHERE success)=9
         AND (SELECT count(*) FROM instrument.instrument)=16
         AND to_regclass('ops.equity_import_manifest') IS NOT NULL",
    )
    .await;
    run(&mut db, "SET ROLE parity_migrator").await;
    let all =
        sqlx::migrate::Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
            .await
            .unwrap();
    let mut phase_d = sqlx::migrate::Migrator {
        migrations: all.migrations.clone(),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    phase_d.migrations.to_mut().retain(|m| m.version <= 10);
    phase_d
        .run_direct(&mut db)
        .await
        .expect("Phase 1D populated upgrade");
    phase_d
        .run_direct(&mut db)
        .await
        .expect("Phase 1D checksum validation");
    verify(&mut db, "Phase 1D forward upgrade preserves original derivative facts",
        "SELECT (SELECT count(*) FROM public._sqlx_migrations WHERE success)=10
           AND (SELECT count(*) FROM instrument.instrument)=16
           AND EXISTS (SELECT FROM instrument.derivative_contract WHERE continuity_key IS NULL)
           AND NOT EXISTS (SELECT FROM instrument.contract_specification WHERE quantity_freeze IS NOT NULL)
           AND to_regclass('instrument.benchmark_methodology') IS NOT NULL").await;
    let before: (i64, String) = sqlx::query_as(
        "SELECT count(*), md5(string_agg(to_jsonb(a)::text, ',' ORDER BY id))
         FROM instrument.identifier_assignment a",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    let mut phase_dp = sqlx::migrate::Migrator {
        migrations: all.migrations.clone(),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    phase_dp.migrations.to_mut().retain(|m| m.version <= 11);
    phase_dp
        .run_direct(&mut db)
        .await
        .expect("Phase 1D-P populated upgrade");
    phase_dp
        .run_direct(&mut db)
        .await
        .expect("Phase 1D-P checksum validation");
    let after: (i64, String) = sqlx::query_as(
        "SELECT count(*), md5(string_agg(to_jsonb(a)::text, ',' ORDER BY id))
         FROM instrument.identifier_assignment a",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    assert_eq!(before, after);
    verify(&mut db, "Phase 1D-P rebuild preserves populated bitemporal identifier history",
        "SELECT (SELECT count(*) FROM public._sqlx_migrations WHERE success)=11
            AND (SELECT count(*) FROM pg_constraint
                 WHERE conrelid='instrument.identifier_assignment'::regclass
                   AND contype='x' AND (pg_get_constraintdef(oid) LIKE 'EXCLUDE USING gist (value WITH =, namespace_id WITH =,%'
                      OR pg_get_constraintdef(oid) LIKE 'EXCLUDE USING gist (listing_id WITH =, namespace_id WITH =,%')) = 2").await;
    let mut investment =
        sqlx::migrate::Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
            .await
            .unwrap();
    investment.migrations.to_mut().retain(|m| m.version <= 12);
    investment
        .run_direct(&mut db)
        .await
        .expect("Phase 1E populated upgrade");
    investment
        .run_direct(&mut db)
        .await
        .expect("Phase 1E checksum validation");
    let after_investment: (i64, String) = sqlx::query_as(
        "SELECT count(*), md5(string_agg(to_jsonb(a)::text, ',' ORDER BY id)) FROM instrument.identifier_assignment a",
    ).fetch_one(&mut db).await.unwrap();
    assert_eq!(before, after_investment);
    verify(
        &mut db,
        "Phase 1E populated upgrade preserves canonical instruments and identifiers",
        "SELECT (SELECT count(*) FROM public._sqlx_migrations WHERE success)=12
           AND (SELECT count(*) FROM instrument.instrument)=16
           AND to_regclass('instrument.debt_terms') IS NOT NULL",
    )
    .await;
    let old_counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT
        (SELECT count(*) FROM instrument.derivative_contract),
        (SELECT count(*) FROM instrument.contract_specification),
        (SELECT count(*) FROM instrument.issued_security)",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    let mut markets =
        sqlx::migrate::Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))
            .await
            .unwrap();
    markets.migrations.to_mut().retain(|m| m.version <= 13);
    markets
        .run_direct(&mut db)
        .await
        .expect("Phase 1F populated upgrade");
    markets
        .run_direct(&mut db)
        .await
        .expect("Phase 1F checksum validation");
    let new_counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT
        (SELECT count(*) FROM instrument.derivative_contract WHERE product_id IS NULL),
        (SELECT count(*) FROM instrument.contract_specification),
        (SELECT count(*) FROM instrument.issued_security)",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    assert_eq!(old_counts, new_counts);
    verify(
        &mut db,
        "Phase 1F populated upgrade preserves existing derivatives and verifies all checksums",
        "SELECT (SELECT count(*) FROM public._sqlx_migrations WHERE success)=13
        AND NOT EXISTS(SELECT FROM instrument.listed_derivative_terms)",
    )
    .await;
    let mut before_retirement = sqlx::migrate::Migrator {
        migrations: all.migrations.clone(),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    before_retirement
        .migrations
        .to_mut()
        .retain(|m| m.version <= 17);
    before_retirement.run_direct(&mut db).await.unwrap();
    run(&mut db, "
      INSERT INTO source.provider (id,code,name) VALUES (md5('historical-retired-provider')::uuid,'dhan','Synthetic retired provider');
      INSERT INTO source.dataset(id,provider_id,code,description) VALUES
        (md5('historical-retired-dataset')::uuid,md5('historical-retired-provider')::uuid,'legacy','Synthetic legacy evidence');
      INSERT INTO source.catalog_acquisition_policy(dataset_id,enabled,input_kind,location,poll_seconds,freshness_seconds,maximum_bytes)
        VALUES (md5('historical-retired-dataset')::uuid,true,'https','https://invalid.test/file',60,120,1024);
      INSERT INTO ops.catalog_acquisition_checkpoint(dataset_id,generation,lease,lease_expires_at)
        VALUES (md5('historical-retired-dataset')::uuid,1,gen_random_uuid(),clock_timestamp()+interval '1 minute');
      INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
        VALUES (md5('historical-retired-dataset')::uuid,'synthetic-v1',sha256('fixture'::bytea),'archive','test:fixture',7,now());
    ").await;
    let mut before_scope = sqlx::migrate::Migrator {
        migrations: all.migrations.clone(),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    before_scope.migrations.to_mut().retain(|m| m.version <= 19);
    before_scope.run_direct(&mut db).await.unwrap();
    run(&mut db, "
      INSERT INTO source.provider(id,code,name)
        VALUES (md5('fixture-scope-provider')::uuid,'fixture-scope-provider','Synthetic scope provider');
      INSERT INTO source.dataset(id,provider_id,code,description)
        VALUES (md5('historical-debt-dataset')::uuid,md5('fixture-scope-provider')::uuid,'debt','Synthetic retired endpoint test');
      INSERT INTO source.catalog_acquisition_policy(dataset_id,enabled,input_kind,location,poll_seconds,freshness_seconds,maximum_bytes)
        VALUES (md5('historical-debt-dataset')::uuid,true,'https','https://nsearchives.nseindia.com/content/equities/DEBT.csv',60,120,1024);
      INSERT INTO ops.catalog_acquisition_checkpoint(dataset_id,generation,lease,lease_expires_at)
        VALUES (md5('historical-debt-dataset')::uuid,1,gen_random_uuid(),clock_timestamp()+interval '1 minute');
    ").await;
    all.run_direct(&mut db)
        .await
        .expect("Phase 1G populated upgrade");
    all.run_direct(&mut db)
        .await
        .expect("Phase 1G SQLx checksum validation");
    verify(
        &mut db,
        "Phase 1G capability projection upgrades an existing populated catalog",
        "
       SELECT (SELECT count(*)=14 FROM public._sqlx_migrations WHERE success AND version<=14)
           AND (SELECT count(*)=16 FROM instrument.instrument)
           AND has_function_privilege('parity_app','instrument.runtime_capabilities()','EXECUTE')
           AND NOT has_table_privilege('parity_app','source.provider_capability','SELECT')",
    )
    .await;
    verify(
        &mut db,
        "Investment write fence applies without erasing a populated legacy catalogue",
        "SELECT (SELECT count(*)=35 FROM public._sqlx_migrations WHERE success)
           AND EXISTS (SELECT FROM instrument.instrument WHERE kind='future')
           AND EXISTS (SELECT FROM pg_constraint WHERE conname='investment_instrument_kind'
                        AND conrelid='instrument.instrument'::regclass AND NOT convalidated)",
    )
    .await;
    verify(&mut db, "Retired provider upgrade fences acquisition without losing archived source evidence",
        "SELECT EXISTS (SELECT FROM source.catalog_acquisition_policy a JOIN ops.catalog_acquisition_checkpoint c USING(dataset_id)
            WHERE a.dataset_id=md5('historical-retired-dataset')::uuid AND NOT a.enabled AND a.generation=2 AND c.generation=2 AND c.lease IS NULL)
         AND EXISTS (SELECT FROM source.artifact WHERE dataset_id=md5('historical-retired-dataset')::uuid)
         AND NOT source.catalog_acquisition_allowed(md5('historical-retired-dataset')::uuid,'https')").await;
    verify(&mut db, "Active scope upgrade fences retired endpoint leases without changing legacy instrument identities",
        "SELECT EXISTS (SELECT FROM source.catalog_acquisition_policy a JOIN ops.catalog_acquisition_checkpoint c USING(dataset_id)
            WHERE a.dataset_id=md5('historical-debt-dataset')::uuid AND NOT a.enabled AND a.generation=2 AND c.generation=2 AND c.lease IS NULL)
         AND NOT EXISTS (SELECT FROM instrument.active_investment WHERE kind NOT IN ('equity','fund_unit','benchmark'))").await;
}

async fn reproduce_original_findings(db: &mut PgConnection, options: &PgConnectOptions) {
    run(db, "SET ROLE parity_ingest; BEGIN").await;
    run(db, include_str!("sql/audit_baseline.sql")).await;
    verify(db, "original schema accepted malformed and recycled ISINs, orphan publication and a benchmark cycle",
        "SELECT (SELECT count(*) FROM instrument.identifier_assignment WHERE value = 'INVALID-ISIN') = 2
            AND (SELECT count(*) FROM instrument.index_constituent WHERE evidence_id = md5('observed')::uuid) = 2
            AND EXISTS (SELECT FROM ops.checkpoint c JOIN ops.ingestion_run r ON r.id = c.last_run_id
                        WHERE r.status = 'running')
            AND EXISTS (SELECT FROM ops.publication_batch b JOIN ops.ingestion_run r ON r.id = b.run_id
                        WHERE r.status = 'failed')").await;
    run(db, "ROLLBACK; SET ROLE parity_migrator; BEGIN").await;
    run(
        db,
        "INSERT INTO reference.classification_node (scheme_id,code,label,parent_code)
             VALUES (md5('class-v1')::uuid,'cycle-a','Cycle A','cycle-b'),
                    (md5('class-v1')::uuid,'cycle-b','Cycle B','cycle-a')",
    )
    .await;
    verify(db, "original schema accepted a classification cycle",
        "SELECT count(*) = 2 FROM reference.classification_node WHERE code IN ('cycle-a','cycle-b')").await;
    run(db, "ROLLBACK").await;

    run(db, "SET ROLE parity_ingest").await;
    reject(db, "original unqualified symbol conflicts across two trading lines in one segment", "23P01",
        "INSERT INTO instrument.listing (id,instrument_id,instrument_kind,segment_id,line_key,evidence_id)
         VALUES (md5('series-other')::uuid,md5('equity-a')::uuid,'equity',md5('a-cash')::uuid,'second-line',md5('observed')::uuid);
         INSERT INTO instrument.identifier_assignment
            (namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,value,instrument_id,
                listing_id,listing_segment_id,evidence_id,effective_during)
         VALUES (md5('symbol-a')::uuid,'segment','listing',md5('venue-a')::uuid,md5('a-cash')::uuid,'NEW',
             md5('equity-a')::uuid,md5('series-other')::uuid,md5('a-cash')::uuid,md5('observed')::uuid,'[2024-02-01 00:00+00,)')").await;

    let mut other = PgConnection::connect_with(options).await.unwrap();
    run(db, "SET ROLE parity_ingest; BEGIN").await;
    let earlier: String = sqlx::query_scalar("SELECT transaction_timestamp()::text")
        .fetch_one(&mut *db)
        .await
        .unwrap();
    run(&mut other, "SET ROLE parity_ingest; BEGIN;
        INSERT INTO instrument.lifecycle (instrument_id,status,evidence_id,effective_during)
        VALUES (md5('equity-b')::uuid,'active',md5('observed')::uuid,'[2000-01-01 00:00+00,)'); COMMIT").await;
    run(db, "INSERT INTO instrument.lifecycle (instrument_id,status,evidence_id,effective_during)
        VALUES (md5('debt-a')::uuid,'active',md5('observed')::uuid,'[2000-01-01 00:00+00,)'); COMMIT").await;
    let (recorded_first, recorded_second): (String, bool) = sqlx::query_as(
        "SELECT lower(early.recorded_during)::text, lower(early.recorded_during) < lower(late.recorded_during)
         FROM instrument.lifecycle early CROSS JOIN instrument.lifecycle late
         WHERE early.instrument_id = md5('debt-a')::uuid AND late.instrument_id = md5('equity-b')::uuid",
    ).fetch_one(&mut *db).await.unwrap();
    assert_eq!(recorded_first, earlier);
    assert!(recorded_second);
    println!("PASS original recorded timestamps inverted actual commit order over two connections");
}

async fn versioned_registries(db: &mut PgConnection) {
    run(db, "SET ROLE parity_migrator").await;
    run(
        db,
        "INSERT INTO reference.classification_scheme (id,owner_id,code,version,evidence_id)
         VALUES (md5('class-v1')::uuid,md5('registry-a')::uuid,'industry','v1',md5('observed')::uuid),
                (md5('class-v2')::uuid,md5('registry-a')::uuid,'industry','v2',md5('observed')::uuid);
         INSERT INTO reference.classification_node (scheme_id,code,label)
         VALUES (md5('class-v1')::uuid,'root','Root'), (md5('class-v2')::uuid,'root','Root');
         INSERT INTO reference.classification_node (scheme_id,code,label,parent_code)
         VALUES (md5('class-v1')::uuid,'software','Software','root');
         INSERT INTO reference.settlement_convention (id,code,revision,day_basis,lag_days,calendar_id,evidence_id)
         VALUES (md5('convention-b')::uuid,'b-clearing',1,'business',2,md5('cal-b')::uuid,md5('observed')::uuid);
         INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
         VALUES (md5('contracts')::uuid,'display','external','deny','fixture-only','[2024-01-01 00:00+00,)');",
    )
    .await;
    run(db, "SET ROLE parity_ingest").await;
    run(
        db,
        "INSERT INTO instrument.classification_assignment (instrument_id,scheme_id,node_code,evidence_id,effective_during)
         VALUES (md5('equity-a')::uuid,md5('class-v1')::uuid,'software',md5('observed')::uuid,'[2024-01-01 00:00+00,)');
         INSERT INTO instrument.listing_terms (listing_id,quote_currency_id,settlement_convention_id,
            price_scale,quantity_scale,price_tick,quantity_step,evidence_id,effective_during)
         VALUES (md5('listing-b')::uuid,md5('cur-b')::uuid,md5('convention-b')::uuid,4,3,0.0005,0.001,
                 md5('observed')::uuid,'[2023-01-01 00:00+00,2024-01-01 00:00+00)');",
    )
    .await;
    verify(
        db,
        "settlement conventions reference an independent business-day calendar",
        "SELECT c.day_basis = 'business' AND c.lag_days = 2 AND c.calendar_id = md5('cal-b')::uuid
         FROM instrument.listing_terms t JOIN reference.settlement_convention c ON c.id = t.settlement_convention_id",
    )
    .await;
    reject(
        db,
        "a classification node belongs to a specific release",
        "23503",
        "INSERT INTO instrument.classification_assignment (instrument_id,scheme_id,node_code,evidence_id,effective_during)
         VALUES (md5('equity-a')::uuid,md5('class-v2')::uuid,'software',md5('observed')::uuid,'[2024-01-01 00:00+00,)')",
    )
    .await;
    reject(
        db,
        "ingestion cannot change recorded data-usage permissions",
        "42501",
        "UPDATE source.dataset_permission SET decision = 'allow'",
    )
    .await;
}

async fn fixtures_and_constraints(db: &mut PgConnection) {
    for (label, predicate) in [
        ("one equity security, two independently quoted venue listings",
         "SELECT count(*) = 2 AND count(DISTINCT segment_id) = 2
              AND count(DISTINCT quote_currency_id) = 2
          FROM instrument.listing l JOIN instrument.listing_terms t ON t.listing_id = l.id
          WHERE l.instrument_id = md5('equity-a')::uuid AND t.effective_during @> TIMESTAMPTZ '2024-01-01 00:00+00'"),
        ("same issuer name does not merge separate issue identities",
         "SELECT count(*) = 2 AND count(DISTINCT issuer_id) = 2
          FROM instrument.issued_security s JOIN instrument.issuer i ON i.id = s.issuer_id
          WHERE i.legal_name = 'Synthetic Holdings' AND s.issue_key = 'common'"),
        ("historical symbols use half-open intervals",
         "SELECT count(*) = 2 AND bool_and(CASE value WHEN 'OLD' THEN
              effective_during @> TIMESTAMPTZ '2024-01-31 23:59+00'
              AND NOT effective_during @> TIMESTAMPTZ '2024-02-01 00:00+00'
              WHEN 'NEW' THEN effective_during @> TIMESTAMPTZ '2024-02-01 00:00+00' ELSE false END)
          FROM instrument.identifier_assignment WHERE listing_id = md5('listing-a')::uuid AND is_primary"),
        ("exchange and broker tokens can be reused only after the prior assignment ends",
         "SELECT count(*) = 2 AND count(DISTINCT namespace_id) = 2
              AND bool_and(instrument_id = md5('future-feb')::uuid)
          FROM instrument.identifier_assignment
          WHERE value = '0007' AND (scope_segment_id = md5('a-fo')::uuid OR scope_kind = 'global')
            AND effective_during @> TIMESTAMPTZ '2024-02-01 00:00+00'"),
        ("exchange token can overlap in a different segment",
         "SELECT count(*) = 2 AND count(DISTINCT scope_segment_id) = 2
          FROM instrument.identifier_assignment WHERE namespace_id = md5('exchange-token')::uuid
            AND value = '0007' AND effective_during @> TIMESTAMPTZ '2024-01-15 00:00+00'"),
        ("expired derivative remains resolvable with its original expiry and exact specification",
         "SELECT d.original_expiry_date = DATE '2024-01-31' AND s.lot_size = 25
            AND l.status = 'expired' AND d.kind = 'future'
          FROM instrument.derivative_contract d JOIN instrument.lifecycle l ON l.instrument_id = d.instrument_id
          JOIN instrument.contract_specification s ON s.contract_id = d.instrument_id
          WHERE d.instrument_id = md5('future-jan')::uuid AND l.effective_during @> TIMESTAMPTZ '2024-02-01 00:00+00'"),
        ("option on a commodity future retains its exact signed strike",
         "SELECT underlying_kind = 'future' AND option_right = 'put' AND original_strike = -2.50
          FROM instrument.derivative_contract WHERE instrument_id = md5('commodity-option')::uuid"),
        ("suspension and delisting preserve independent listing history",
         "SELECT count(*) = 3 AND count(DISTINCT status) = 3 AND count(DISTINCT listing_id) = 2
          FROM instrument.lifecycle WHERE instrument_id = md5('equity-a')::uuid"),
        ("fund plans, options and classes have separate issuances without a listing",
         "SELECT count(*) = 4 AND count(DISTINCT plan_code) = 2 AND count(DISTINCT option_code) = 2
              AND count(DISTINCT unit_class_code) = 3 AND count(l.id) = 0
          FROM instrument.issued_security s LEFT JOIN instrument.listing l ON l.instrument_id = s.instrument_id
          WHERE scheme_id = md5('scheme-a')::uuid"),
        ("fund registry code and security identifier use independent namespaces",
         "SELECT count(*) = 2 AND count(DISTINCT target_kind) = 2
          FROM instrument.identifier_assignment WHERE instrument_id = md5('fund-direct')::uuid"),
        ("benchmark membership resolves derived evidence to exact input and publisher instant",
         "SELECT e.basis = 'derived' AND e.method_ref = 'parse-v1' AND e.locator = 'row:1'
             AND octet_length(a.sha256) = 32 AND a.format_version = 'v1'
             AND a.source_published_at < a.captured_at AND a.captured_at < a.recorded_at
             AND d.provider_id = md5('venue-a-source')::uuid
          FROM instrument.index_constituent c JOIN source.evidence e ON e.id = c.evidence_id
          JOIN source.artifact a ON a.id = e.artifact_id JOIN source.dataset d ON d.id = a.dataset_id"),
        ("namespace ownership is independent of the reporting dataset",
         "SELECT bool_and(n.authority_id <> d.provider_id)
          FROM instrument.identifier_assignment i JOIN instrument.identifier_namespace n ON n.id = i.namespace_id
          JOIN source.evidence e ON e.id = i.evidence_id JOIN source.artifact a ON a.id = e.artifact_id
          JOIN source.dataset d ON d.id = a.dataset_id WHERE i.namespace_id = md5('broker-token')::uuid"),
        ("special session preserves local trading date and crosses the DST change",
         "SELECT d.trading_date = (lower(s.session_during) AT TIME ZONE c.timezone_name)::date
            AND (upper(s.session_during) AT TIME ZONE c.timezone_name)::date = DATE '2024-11-03'
            AND upper(s.session_during) - lower(s.session_during) = INTERVAL '5 hours'
          FROM reference.trading_session s JOIN reference.trading_day d ON d.id = s.day_id
          JOIN reference.trading_calendar c ON c.id = d.calendar_id"),
    ] {
        verify(db, label, predicate).await;
    }

    for (label, state, statements) in [
        ("duplicate canonical UUID", "23505",
         "INSERT INTO instrument.instrument (id,kind,display_name,evidence_id)
          VALUES (md5('equity-a')::uuid,'equity','copy',md5('observed')::uuid)"),
        ("duplicate issue even with a different canonical UUID", "23505",
         "INSERT INTO instrument.instrument (id,kind,display_name,evidence_id)
          VALUES (md5('copy')::uuid,'equity','copy',md5('observed')::uuid);
          INSERT INTO instrument.issued_security (instrument_id,kind,issuer_id,issue_key,evidence_id)
          VALUES (md5('copy')::uuid,'equity',md5('issuer-a')::uuid,'common',md5('observed')::uuid)"),
        ("orphan canonical instrument rejected at commit", "23503",
         "INSERT INTO instrument.instrument (kind,display_name,evidence_id)
          VALUES ('equity','orphan',md5('observed')::uuid)"),
        ("ordinary equity cannot carry fund terms", "23514",
         "INSERT INTO instrument.issued_security (instrument_id,kind,issuer_id,issue_key,plan_code,evidence_id)
          VALUES (md5('equity-a')::uuid,'equity',md5('issuer-a')::uuid,'other','direct',md5('observed')::uuid)"),
        ("a derivative cannot acquire a second defining listing", "23503",
         "INSERT INTO instrument.listing (instrument_id,instrument_kind,segment_id,evidence_id)
          VALUES (md5('future-jan')::uuid,'future',md5('b-cash')::uuid,md5('observed')::uuid)"),
        ("future cannot reference an option", "23514",
         "INSERT INTO instrument.derivative_contract
          (instrument_id,kind,listing_id,segment_id,underlying_id,underlying_kind,original_expiry_date,evidence_id)
          VALUES (md5('future-jan')::uuid,'future',md5('listing-jan')::uuid,md5('a-fo')::uuid,
              md5('option-feb')::uuid,'option','2025-01-31',md5('observed')::uuid)"),
        ("underlying cannot claim a different subtype", "23503",
         "INSERT INTO instrument.instrument (id,kind,display_name,evidence_id)
          VALUES (md5('bad-contract')::uuid,'future','fixture',md5('observed')::uuid);
          INSERT INTO instrument.listing (id,instrument_id,instrument_kind,segment_id,evidence_id)
          VALUES (md5('bad-listing')::uuid,md5('bad-contract')::uuid,'future',md5('a-fo')::uuid,md5('observed')::uuid);
          INSERT INTO instrument.derivative_contract
          (instrument_id,kind,listing_id,segment_id,underlying_id,underlying_kind,original_expiry_date,evidence_id)
          VALUES (md5('bad-contract')::uuid,'future',md5('bad-listing')::uuid,md5('a-fo')::uuid,
              md5('option-feb')::uuid,'benchmark','2025-01-31',md5('observed')::uuid)"),
        ("option-specific fields are invalid for a futures specification", "23514",
         "INSERT INTO instrument.contract_specification
          (contract_id,kind,expiry_date,strike,exercise_style,lot_size,multiplier,settlement_method,evidence_id,effective_during)
          VALUES (md5('future-jan')::uuid,'future','2024-01-31',18.5,'european',1,1,'physical',
              md5('observed')::uuid,'[2023-01-01 00:00+00,2024-01-01 00:00+00)')"),
        ("zero derivative lot is invalid", "23514",
         "INSERT INTO instrument.contract_specification
          (contract_id,kind,expiry_date,lot_size,multiplier,settlement_method,evidence_id,effective_during)
          VALUES (md5('future-jan')::uuid,'future','2024-01-31',0,1,'physical',
              md5('observed')::uuid,'[2023-01-01 00:00+00,2024-01-01 00:00+00)')"),
        ("authoritative decimals reject over-precision and NaN", "23514",
         "SELECT 0.0000000000000000001::reference.exact_value"),
        ("NaN is rejected before being persisted", "23514",
         "SELECT 'NaN'::reference.exact_value"),
        ("unsafe open-lower or infinite range bounds are rejected", "23514",
         "SELECT '[2024-01-01 00:00+00,infinity)'::reference.time_range"),
        ("evidence for a derived fact names its method", "23514",
         "INSERT INTO source.evidence (artifact_id,locator,basis) VALUES (md5('artifact')::uuid,'row:2','derived')"),
        ("evidence cannot reference an unknown artifact", "23503",
         "INSERT INTO source.evidence (artifact_id,locator,basis) VALUES (md5('missing')::uuid,'row:2','observed')"),
        ("ingestion run cannot attach an artifact from a different dataset", "23503",
         "INSERT INTO ops.ingestion_run (dataset_id,artifact_id,importer_version)
          VALUES (md5('other-dataset')::uuid,md5('artifact')::uuid,'test-v1')"),
        ("provider availability cannot pair a listing with the wrong security", "23503",
         "INSERT INTO instrument.provider_availability
          (capability_id,instrument_id,listing_id,status,evidence_id,effective_during)
          VALUES (md5('a-quotes')::uuid,md5('equity-b')::uuid,md5('listing-a')::uuid,'available',
              md5('observed')::uuid,'[2024-01-01 00:00+00,)')"),
        ("ISIN namespace cannot target a benchmark", "23503",
         "INSERT INTO instrument.identifier_assignment
          (namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
          VALUES (md5('isin')::uuid,'global','security','XS0000000100',md5('index-a')::uuid,
              md5('observed')::uuid,'[2024-01-01 00:00+00,)')"),
        ("venue-scoped identifier cannot point outside the venue", "23503",
         "INSERT INTO instrument.identifier_assignment
          (namespace_id,scope_kind,target_kind,scope_venue_id,value,instrument_id,listing_id,
              listing_segment_id,evidence_id,effective_during)
          VALUES (md5('symbol-b')::uuid,'venue','listing',md5('venue-b')::uuid,'WRONG',md5('equity-a')::uuid,
              md5('listing-a')::uuid,md5('a-cash')::uuid,md5('observed')::uuid,'[2024-01-01 00:00+00,)')"),
        ("same provider token cannot overlap in effective and recorded time", "23P01",
         "INSERT INTO instrument.identifier_assignment
          (namespace_id,scope_kind,target_kind,value,instrument_id,listing_id,listing_segment_id,evidence_id,effective_during)
          VALUES (md5('broker-token')::uuid,'global','listing','0007',md5('future-jan')::uuid,
              md5('listing-jan')::uuid,md5('a-fo')::uuid,md5('observed')::uuid,'[2024-02-01 00:00+00,)')"),
        ("a listing cannot have overlapping primary symbols in a namespace", "23P01",
         "INSERT INTO instrument.identifier_assignment
          (namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,value,instrument_id,
              listing_id,listing_segment_id,is_primary,evidence_id,effective_during)
          VALUES (md5('symbol-a')::uuid,'segment','listing',md5('venue-a')::uuid,md5('a-cash')::uuid,
              'OTHER',md5('equity-a')::uuid,md5('listing-a')::uuid,md5('a-cash')::uuid,true,
              md5('observed')::uuid,'[2024-01-01 00:00+00,)')"),
        ("cannot add a session retroactively to a published day revision", "23514",
         "INSERT INTO reference.trading_session (day_id,session_code,session_during,evidence_id)
          VALUES (md5('special-day')::uuid,'other','[2024-11-03 02:00+00,2024-11-03 03:00+00)',md5('observed')::uuid)"),
    ] {
        reject(db, label, state, statements).await;
    }
}

async fn temporal_and_access(db: &mut PgConnection) {
    run(
        db,
        "BEGIN;
         UPDATE instrument.contract_specification
         SET recorded_during = tstzrange(lower(recorded_during), transaction_timestamp(), '[)')
         WHERE contract_id = md5('future-jan')::uuid AND upper_inf(recorded_during);
         INSERT INTO instrument.contract_specification
         (contract_id, kind, expiry_date, lot_size, multiplier, settlement_method, settlement_currency_id,
             evidence_id, effective_during)
         VALUES (md5('future-jan')::uuid, 'future', '2024-01-31', 25, 1, 'cash', md5('cur-a')::uuid,
                md5('observed')::uuid, '[2024-01-01 00:00+00,2024-01-15 00:00+00)'),
                (md5('future-jan')::uuid, 'future', '2024-01-30', 20, 1, 'cash', md5('cur-a')::uuid,
                md5('derived')::uuid, '[2024-01-15 00:00+00,)');
         COMMIT;",
    )
    .await;
    verify(
        db,
        "specification correction preserves the prior recorded view and unaffected effective slice",
        "SELECT prior.lot_size = 25 AND prior.expiry_date = DATE '2024-01-31'
            AND current.lot_size = 20 AND current.expiry_date = DATE '2024-01-30'
            AND prior.effective_during @> TIMESTAMPTZ '2024-01-20 00:00+00'
            AND current.effective_during @> TIMESTAMPTZ '2024-01-20 00:00+00'
            AND (SELECT count(*) FROM instrument.contract_specification rest
                 WHERE rest.contract_id = prior.contract_id AND upper_inf(rest.recorded_during)
                   AND rest.effective_during @> TIMESTAMPTZ '2024-01-10 00:00+00' AND rest.lot_size = 25) = 1
         FROM instrument.contract_specification prior JOIN instrument.contract_specification current
            ON current.contract_id = prior.contract_id
            AND lower(current.recorded_during) = upper(prior.recorded_during)
         WHERE prior.contract_id = md5('future-jan')::uuid AND current.lot_size = 20",
    )
    .await;
    reject(
        db,
        "a closed recorded version cannot be reopened",
        "23514",
        "UPDATE instrument.contract_specification SET recorded_during = tstzrange(lower(recorded_during), NULL, '[)')
         WHERE contract_id = md5('future-jan')::uuid AND NOT upper_inf(recorded_during)",
    )
    .await;
    run(
        db,
        "BEGIN;
         UPDATE instrument.contract_specification
         SET recorded_during = tstzrange(lower(recorded_during), transaction_timestamp(), '[)')
         WHERE contract_id = md5('future-jan')::uuid AND upper_inf(recorded_during);
         INSERT INTO ops.publication_batch (run_id,batch_key,accepted_count) VALUES (md5('run')::uuid,'rollback',0);
         ROLLBACK;",
    )
    .await;
    verify(
        db,
        "rolled-back writes leave the current specifications and publication receipts consistent",
        "SELECT NOT EXISTS (SELECT FROM ops.publication_batch WHERE batch_key = 'rollback')
            AND (SELECT count(*) FROM instrument.contract_specification
                 WHERE contract_id = md5('future-jan')::uuid AND upper_inf(recorded_during)) = 2",
    )
    .await;
    for (label, statements) in [
        (
            "ingestion cannot delete historical financial identities",
            "DELETE FROM instrument.instrument WHERE id = md5('equity-a')::uuid",
        ),
        (
            "ingestion cannot rewrite historic fact values",
            "UPDATE instrument.contract_specification SET lot_size = 1 WHERE contract_id = md5('future-jan')::uuid",
        ),
        (
            "ingestion cannot alter source ownership",
            "UPDATE source.dataset SET provider_id = md5('broker-a')::uuid WHERE id = md5('contracts')::uuid",
        ),
        (
            "ingestion cannot change schema or bypass integrity",
            "ALTER TABLE instrument.instrument DISABLE TRIGGER ALL",
        ),
    ] {
        reject(db, label, "42501", statements).await;
    }
    run(db, "SET ROLE parity_app").await;
    verify(
        db,
        "application role reads canonical instruments",
        "SELECT count(*) = 16 FROM instrument.instrument",
    )
    .await;
    for (label, statements) in [
        (
            "application cannot create identities",
            "INSERT INTO instrument.instrument (kind,display_name,evidence_id)
          VALUES ('equity','unauthorized',md5('observed')::uuid)",
        ),
        (
            "application cannot read artifact locations",
            "SELECT storage_uri FROM source.artifact",
        ),
        (
            "application cannot read operations",
            "SELECT * FROM ops.ingestion_run",
        ),
        (
            "application cannot create public objects",
            "CREATE TABLE public.unauthorized (id int)",
        ),
    ] {
        reject(db, label, "42501", statements).await;
    }
    run(db, "SET ROLE parity_migrator").await;
    reject(
        db,
        "even table ownership does not cascade-delete a referenced issuer",
        "23503",
        "DELETE FROM instrument.issuer WHERE id = md5('issuer-a')::uuid",
    )
    .await;
}
