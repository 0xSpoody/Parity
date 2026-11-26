use std::{str::FromStr, time::Duration};

use sqlx::Connection;
use sqlx::migrate::{Migrate, Migrator};
use sqlx::postgres::PgConnection;
use sqlx::types::BigDecimal;

use super::{migrations, reject, run, test_options, verify};

const EQUITY_NEWER: &str = "SELECT instrument_id::text, outcome FROM instrument.resolve_equity(
    'XS0000000108', md5('legal-registry')::uuid, 'legal-key-1', 'Fixture Legal Name', 'Fixture Equity',
    'ordinary', 'A', 'fully_paid', '2024-01-01 00:00+00', md5('ev-newer')::uuid, md5('ev-newer')::uuid)";
const EQUITY_OLDER: &str = "SELECT instrument_id::text, outcome FROM instrument.resolve_equity(
    'XS0000000108', md5('legal-registry')::uuid, 'legal-key-1', 'Alternate Published Name', 'Fixture Equity B',
    'ordinary', 'A', 'fully_paid', '2024-01-01 00:00+00', md5('ev-older')::uuid, md5('ev-newer')::uuid)";

pub(super) async fn verify_forward_upgrade(db: &mut PgConnection, migrator: &Migrator) {
    run(
        db,
        "BEGIN; SET ROLE parity_ingest;
        INSERT INTO instrument.identifier_assignment
            (namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
        VALUES (md5('isin')::uuid,'global','security','XS0000000100',md5('equity-b')::uuid,
            md5('observed')::uuid,'[2000-01-01 00:00+00,)'); COMMIT; SET ROLE parity_migrator",
    )
    .await;
    let invalid = migrator
        .run_direct(&mut *db)
        .await
        .expect_err("invalid legacy ISIN must block upgrade");
    assert!(invalid.to_string().contains("isin_identity"), "{invalid}");
    db.unlock().await.unwrap();
    verify(
        db,
        "failed identity migration preserves the invalid legacy input and rolls back its DDL",
        "SELECT to_regclass('instrument.isin_identity') IS NULL AND EXISTS
            (SELECT FROM instrument.identifier_assignment WHERE value = 'XS0000000100')",
    )
    .await;
    run(
        db,
        "DELETE FROM instrument.identifier_assignment WHERE value = 'XS0000000100'",
    )
    .await;
    migrator
        .run_direct(&mut *db)
        .await
        .expect("populated forward migration");
    migrator
        .run_direct(&mut *db)
        .await
        .expect("forward SQLx checksum recheck");
    verify(db, "forward migration preserves canonical UUIDs, closed history, and legacy provenance",
        "SELECT (SELECT count(*) FROM public._sqlx_migrations WHERE success) = 8
            AND (SELECT instrument_id = md5('equity-a')::uuid
                 FROM instrument.isin_identity WHERE isin = 'XS0000000009')
            AND (SELECT count(*) FROM instrument.contract_specification
                 WHERE contract_id = md5('future-jan')::uuid AND publication_version IS NULL) = 3
            AND (SELECT count(*) FROM instrument.contract_specification
                 WHERE contract_id = md5('future-jan')::uuid AND NOT upper_inf(recorded_during)) = 1
            AND (SELECT publication_version IS NULL FROM ops.publication_batch WHERE id = md5('batch')::uuid)
            AND (SELECT publication_version IS NULL FROM ops.checkpoint WHERE last_run_id = md5('run')::uuid)
            AND ops.catalog_version() = 0").await;
}

#[tokio::test]
#[ignore = "run with the isolated cluster launcher in docs/TESTING.md"]
async fn fresh_hardened_database() {
    let options = test_options("PARITY_FRESH_TEST_DATABASE_URL");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let mut ingest = PgConnection::connect_with(&options.clone().username("parity_test_ingest"))
        .await
        .unwrap();
    let mut competing = PgConnection::connect_with(&options.clone().username("parity_test_ingest"))
        .await
        .unwrap();
    let mut app = PgConnection::connect_with(&options.username("parity_test_app"))
        .await
        .unwrap();

    run(&mut admin, "SET ROLE parity_migrator").await;
    let migrator = migrations().await;
    migrator
        .run_direct(&mut admin)
        .await
        .expect("clean full migration");
    migrator
        .run_direct(&mut admin)
        .await
        .expect("fresh SQLx checksum recheck");
    verify(&mut admin, "fresh hardened schemas contain eight migrations and 42 domain tables",
        "SELECT (SELECT count(*) FROM public._sqlx_migrations WHERE success) = 8
            AND (SELECT count(*) FROM information_schema.tables WHERE table_schema IN ('reference','instrument','source','ops')) = 42
            AND (SELECT count(*) FROM pg_namespace WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema') = 5").await;
    let base_registry = include_str!("../sql/registry.sql")
        .split("INSERT INTO instrument.identifier_namespace")
        .next()
        .unwrap();
    run(&mut admin, base_registry).await;
    run(&mut admin, include_str!("../sql/hardening_registry.sql")).await;
    run(&mut ingest, include_str!("../sql/hardening_inputs.sql")).await;
    run(&mut admin, "INSERT INTO reference.classification_scheme (id,owner_id,code,version,evidence_id)
        VALUES (md5('fixture-class')::uuid,md5('registry-a')::uuid,'fixture-class','v1',md5('ev-graph')::uuid)").await;

    permissions(&mut ingest, &mut app).await;
    concurrent_publications(&mut ingest, &mut competing, &mut app).await;
    invalid_operations(&mut ingest, &mut app).await;
    instrument_constraints(&mut ingest).await;
    hierarchy_and_calendar(&mut admin, &mut ingest).await;
    concurrent_artifact_replay(&mut ingest, &mut competing).await;
    exact_values_and_plans(&mut ingest).await;
}

async fn permissions(ingest: &mut PgConnection, app: &mut PgConnection) {
    verify(ingest, "ingestion uses a real non-owner login and inherited runtime grants",
        "SELECT current_user = 'parity_test_ingest' AND pg_has_role(current_user,'parity_ingest','USAGE')
            AND NOT pg_has_role(current_user,'parity_migrator','MEMBER')").await;
    verify(
        app,
        "application login reads the initial cache epoch without operations-table grants",
        "SELECT current_user = 'parity_test_app' AND ops.catalog_version() = 0
            AND NOT has_table_privilege(current_user, 'ops.ingestion_run', 'SELECT')",
    )
    .await;
    for (label, statement) in [
        (
            "application login cannot elevate",
            "SET ROLE parity_migrator",
        ),
        (
            "application login cannot call publication writer",
            "SELECT * FROM ops.begin_publication(md5('run-newer')::uuid)",
        ),
        (
            "application login cannot read private provenance",
            "SELECT * FROM source.artifact",
        ),
        (
            "application login cannot create temporary objects",
            "CREATE TEMP TABLE denied (id int)",
        ),
    ] {
        reject(app, label, "42501", statement).await;
    }
    for (label, statement) in [
        (
            "ingestion cannot insert a receipt directly",
            "INSERT INTO ops.publication_batch
            (run_id,batch_key,accepted_count) VALUES (md5('run-newer')::uuid,'direct',1)",
        ),
        (
            "ingestion cannot advance a checkpoint directly",
            "INSERT INTO ops.checkpoint
            (dataset_id,stream_code,last_run_id,cursor_value)
            VALUES (md5('contracts')::uuid,'daily',md5('run-newer')::uuid,'raw')",
        ),
        (
            "ingestion cannot set the terminal state directly",
            "UPDATE ops.ingestion_run SET status = 'succeeded'",
        ),
        (
            "ingestion cannot tamper with catalog version",
            "UPDATE ops.publication_head SET version = 900",
        ),
        (
            "ingestion cannot call the internal publication context helper",
            "SELECT ops.current_publication()",
        ),
        (
            "ingestion cannot mint permanent ISIN bindings directly",
            "INSERT INTO instrument.isin_identity
            (isin,instrument_id) VALUES ('XS0000000108',md5('missing')::uuid)",
        ),
    ] {
        reject(ingest, label, "42501", statement).await;
    }
    reject(
        ingest,
        "canonical writes require a publication",
        "23514",
        "INSERT INTO instrument.issuer (entity_key,legal_name,evidence_id)
         VALUES ('rogue','Fixture Name',md5('ev-newer')::uuid)",
    )
    .await;
}

async fn concurrent_publications(
    older: &mut PgConnection,
    newer: &mut PgConnection,
    app: &mut PgConnection,
) {
    run(older, "BEGIN").await;
    let old_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *older)
        .await
        .unwrap();
    let old_start: String = sqlx::query_scalar("SELECT transaction_timestamp()::text")
        .fetch_one(&mut *older)
        .await
        .unwrap();
    run(newer, "BEGIN").await;
    verify(
        newer,
        "the competing publication transaction started after the first one",
        &format!("SELECT transaction_timestamp() > TIMESTAMPTZ '{old_start}'"),
    )
    .await;
    verify(
        newer,
        "later-started transaction reserves the first catalog version",
        "SELECT version = 1 AND NOT is_replay FROM ops.begin_publication(md5('run-newer')::uuid)",
    )
    .await;
    let created: (String, String) = sqlx::query_as(EQUITY_NEWER)
        .fetch_one(&mut *newer)
        .await
        .unwrap();
    assert_eq!(created.1, "created");
    run(app, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").await;
    verify(
        app,
        "reader sees neither uncommitted identity nor provisional catalog version",
        "SELECT ops.catalog_version() = 0 AND NOT EXISTS (SELECT FROM instrument.issued_security)",
    )
    .await;

    let competing = async {
        verify(older, "waiting older transaction takes the next publication version",
            "SELECT version = 2 AND NOT is_replay FROM ops.begin_publication(md5('run-older')::uuid)").await;
        let reused: (String, String) = sqlx::query_as(EQUITY_OLDER)
            .fetch_one(&mut *older)
            .await
            .unwrap();
        assert_eq!(reused, (created.0, "matched".to_string()));
        run(older, "SELECT ops.finish_publication(1,'daily','revision-older',md5('run-newer')::uuid); COMMIT").await;
    };
    let first_commit = async {
        wait_for_catalog_lock(newer, old_pid).await;
        run(
            newer,
            "SELECT ops.finish_publication(1,'daily','revision-newer',NULL); COMMIT",
        )
        .await;
    };
    tokio::join!(competing, first_commit);

    verify(
        app,
        "an existing reader snapshot keeps its earlier consistent cache epoch",
        "SELECT ops.catalog_version() = 0 AND NOT EXISTS (SELECT FROM instrument.issued_security)",
    )
    .await;
    run(app, "COMMIT").await;
    verify(
        app,
        "a new reader snapshot sees version two and exactly one canonical equity and issuer",
        "SELECT ops.catalog_version() = 2 AND (SELECT count(*) FROM instrument.issued_security) = 1
            AND (SELECT count(*) FROM instrument.issuer) = 1",
    )
    .await;
    verify(older, "publication recording order follows serialization, linking fact, bound artifact and checkpoint",
        "SELECT first.published_at < second.published_at AND second.artifact_id = md5('artifact-older')::uuid
            AND lower(a.recorded_during) = first.published_at AND c.publication_version = second.publication_version
            AND r.status = 'succeeded'
         FROM ops.publication_batch first JOIN ops.publication_batch second ON second.publication_version = 2
         JOIN instrument.identifier_assignment a ON a.publication_version = first.publication_version
         JOIN ops.checkpoint c ON c.last_run_id = second.run_id JOIN ops.ingestion_run r ON r.id = second.run_id
         WHERE first.publication_version = 1").await;
}

async fn wait_for_catalog_lock(holder: &mut PgConnection, waiter_pid: i32) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let blocked: bool =
                sqlx::query_scalar("SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))")
                    .bind(waiter_pid)
                    .fetch_one(&mut *holder)
                    .await
                    .unwrap();
            if blocked {
                println!("PASS real competing connection waits for the catalog row lock");
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("contender waiting on catalog lock");
}

async fn concurrent_artifact_replay(first: &mut PgConnection, duplicate: &mut PgConnection) {
    run(
        first,
        "BEGIN; SELECT ops.begin_publication(md5('run-inflight')::uuid)",
    )
    .await;
    let waiter_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *duplicate)
        .await
        .unwrap();
    tokio::join!(
        verify(
            duplicate,
            "a concurrent replay observes the committed artifact and reuses the same version",
            "SELECT version = 6 AND is_replay FROM ops.begin_publication(md5('run-inflight-copy')::uuid)"
        ),
        async {
            wait_for_catalog_lock(first, waiter_pid).await;
            run(first, "SELECT ops.finish_publication(0,'daily','revision-inflight',md5('run-calendar')::uuid); COMMIT").await;
        }
    );
    verify(duplicate, "overlapping artifact attempts leave one receipt and one checkpoint advance",
        "SELECT ops.catalog_version() = 6
          AND (SELECT count(*) FROM ops.publication_batch WHERE artifact_id = md5('artifact-inflight')::uuid) = 1
          AND (SELECT replay_of_version = 6 FROM ops.ingestion_run WHERE id = md5('run-inflight-copy')::uuid)
          AND (SELECT last_run_id = md5('run-inflight')::uuid FROM ops.checkpoint WHERE stream_code='daily')").await;
}

async fn invalid_operations(db: &mut PgConnection, app: &mut PgConnection) {
    reject(
        db,
        "an unfinished publication fails at commit",
        "23514",
        "BEGIN; SELECT ops.begin_publication(md5('run-failed')::uuid);
         INSERT INTO instrument.issuer (entity_key,legal_name,evidence_id)
         VALUES ('rollback','Rollback Fixture',md5('ev-failed')::uuid); COMMIT",
    )
    .await;
    verify(db, "unfinished publication rolls back catalog and version without a receipt",
        "SELECT ops.catalog_version() = 2 AND NOT EXISTS (SELECT FROM instrument.issuer WHERE entity_key = 'rollback')
            AND NOT EXISTS (SELECT FROM ops.publication_batch WHERE run_id = md5('run-failed')::uuid)").await;
    run(db, "SELECT ops.fail_ingestion_run(md5('run-failed')::uuid)").await;
    reject(
        db,
        "failed runs cannot publish",
        "23514",
        "SELECT ops.begin_publication(md5('run-failed')::uuid)",
    )
    .await;
    reject(db, "a terminal run cannot exchange its source artifact", "23514",
        "UPDATE ops.ingestion_run SET artifact_id = md5('artifact-newer')::uuid WHERE id = md5('run-failed')::uuid").await;
    reject(
        db,
        "a terminal run cannot add rejected records",
        "23514",
        "INSERT INTO ops.rejected_record (run_id,locator,reason_code,detail)
         VALUES (md5('run-newer')::uuid,'row:2','late','Late fixture rejection')",
    )
    .await;
    reject(
        db,
        "initial run status cannot bypass the state machine",
        "23514",
        "INSERT INTO ops.ingestion_run (dataset_id,importer_version,status,finished_at)
         VALUES (md5('contracts')::uuid,'fixture','succeeded',clock_timestamp())",
    )
    .await;

    verify(
        db,
        "artifact replay returns the existing publication and reserves no new version",
        "SELECT version = 1 AND is_replay FROM ops.begin_publication(md5('run-replay')::uuid)",
    )
    .await;
    verify(db, "replayed run identifies the original receipt without changing the checkpoint",
        "SELECT r.status = 'replayed' AND r.replay_of_version = 1 AND c.publication_version = 2 AND ops.catalog_version() = 2
         FROM ops.ingestion_run r CROSS JOIN ops.checkpoint c WHERE r.id = md5('run-replay')::uuid").await;

    reject(
        db,
        "stale checkpoint compare-and-set rejects the entire publication",
        "40001",
        "SELECT ops.begin_publication(md5('run-terms')::uuid);
         INSERT INTO instrument.issuer (entity_key,legal_name,evidence_id)
         VALUES ('stale','Stale Fixture',md5('ev-terms')::uuid);
         SELECT ops.finish_publication(1,'daily','stale',md5('run-newer')::uuid)",
    )
    .await;
    verify(app, "failed checkpoint advancement leaves the cache epoch and facts unchanged",
        "SELECT ops.catalog_version() = 2 AND NOT EXISTS (SELECT FROM instrument.issuer WHERE entity_key = 'stale')").await;
    reject(
        db,
        "a publishing transaction cannot start a second ingestion publication",
        "23514",
        "SELECT ops.begin_publication(md5('run-terms')::uuid);
         SELECT ops.begin_publication(md5('run-graph')::uuid)",
    )
    .await;
    reject(
        db,
        "a publishing transaction cannot fail an unrelated run",
        "23514",
        "SELECT ops.begin_publication(md5('run-terms')::uuid);
         SELECT ops.fail_ingestion_run(md5('run-graph')::uuid)",
    )
    .await;
}

async fn instrument_constraints(db: &mut PgConnection) {
    verify(db, "ISIN validation covers format, letters in the body, case and checksum",
        "SELECT instrument.is_valid_isin('US0378331005') AND instrument.is_valid_isin('IN0020210095')
            AND NOT instrument.is_valid_isin('US0378331004') AND NOT instrument.is_valid_isin('us0378331005')
            AND NOT instrument.is_valid_isin('A00378331005')").await;
    reject(db, "direct ISIN assignment rejects malformed input", "23514",
        "SELECT ops.begin_publication(md5('run-terms')::uuid);
         INSERT INTO instrument.identifier_assignment
            (namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
         SELECT md5('isin')::uuid,'global','security','XS0000000100',instrument_id,md5('ev-terms')::uuid,'[2000-01-01 00:00+00,)'
         FROM instrument.issued_security").await;
    run(
        db,
        "BEGIN; SELECT ops.begin_publication(md5('run-terms')::uuid)",
    )
    .await;
    let outcome: String = sqlx::query_scalar(
        "SELECT outcome FROM instrument.resolve_equity('XS0000000108',md5('legal-registry')::uuid,'conflict',
         'Other Claim','Other Security','ordinary','A','fully_paid','2024-01-01 00:00+00',
         md5('ev-terms')::uuid,md5('ev-newer')::uuid)"
    ).fetch_one(&mut *db).await.unwrap();
    assert_eq!(outcome, "quarantined");
    let classification: Vec<String> = sqlx::query_scalar(
        "SELECT outcome FROM instrument.resolve_equity('XS0000000116',md5('legal-registry')::uuid,'legal-key-1',
            'Fixture Legal Name','Preference class B','preference','B','fully_paid','2024-01-01 00:00+00',
            md5('ev-terms')::uuid,md5('ev-newer')::uuid)
         UNION ALL
         SELECT outcome FROM instrument.resolve_equity('XS0000000124',md5('legal-registry')::uuid,'legal-key-1',
            'Fixture Legal Name','Ordinary partly paid class A','ordinary','A','partly_paid','2024-01-01 00:00+00',
            md5('ev-terms')::uuid,md5('ev-newer')::uuid)"
    ).fetch_all(&mut *db).await.unwrap();
    assert_eq!(classification, ["created", "created"]);
    run(db, include_str!("../sql/hardened_listings.sql")).await;
    run(
        db,
        "SELECT ops.finish_publication(5,'daily','revision-terms',md5('run-older')::uuid); COMMIT",
    )
    .await;
    verify(db, "trusted issuer key, issue attributes, cross-venue lines and quarantine retain distinct identities",
        "SELECT (SELECT count(DISTINCT issuer_id) = 1 AND count(*) = 3 FROM instrument.issued_security)
            AND (SELECT count(DISTINCT (share_form,share_class,paid_status)) = 3 FROM instrument.equity_detail)
            AND (SELECT count(DISTINCT segment_id) = 2 AND count(*) = 3 FROM instrument.listing)
            AND (SELECT count(*) FROM instrument.identifier_assignment WHERE value='DUAL' AND standard='symbol_series') = 2
            AND EXISTS (SELECT FROM ops.rejected_record
                        WHERE run_id=md5('run-terms')::uuid AND reason_code='conflicting-identity')").await;
    for (label, state, statement) in [
        ("ISIN cannot be reused on a different instrument even outside the prior interval", "23505",
         "INSERT INTO instrument.identifier_assignment
            (namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
          SELECT md5('isin')::uuid,'global','security','XS0000000108',instrument_id,md5('ev-graph')::uuid,
             '[2000-01-01 00:00+00,2001-01-01 00:00+00)'
          FROM instrument.equity_detail WHERE share_form='preference'"),
        ("another ISIN cannot be concurrently assigned to the same security", "23P01",
         "INSERT INTO instrument.identifier_assignment
            (namespace_id,scope_kind,target_kind,value,instrument_id,evidence_id,effective_during)
          SELECT md5('isin')::uuid,'global','security','XS0000000140',instrument_id,md5('ev-graph')::uuid,'[2024-01-01 00:00+00,)'
          FROM instrument.equity_detail WHERE share_form='preference'"),
        ("the same symbol and series cannot be assigned to two trading lines at once", "23P01",
         "INSERT INTO instrument.identifier_assignment
            (namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,value,series_code,instrument_id,
                listing_id,listing_segment_id,evidence_id,effective_during)
          SELECT md5('symbol-series')::uuid,'segment','listing',md5('venue-a')::uuid,segment_id,'DUAL','EQ',
                 instrument_id,id,segment_id,md5('ev-graph')::uuid,'[2024-01-01 00:00+00,)'
          FROM instrument.listing WHERE id=md5('dual-be')::uuid"),
        ("cash equity creation without verified issuer, ISIN and typed details rejects commit", "23514",
         "INSERT INTO instrument.instrument (id,kind,display_name,evidence_id)
          VALUES (md5('unanchored')::uuid,'equity','No issuer anchor',md5('ev-graph')::uuid);
          INSERT INTO instrument.issued_security (instrument_id,kind,issuer_id,issue_key,evidence_id)
          SELECT md5('unanchored')::uuid,'equity',id,'unanchored',md5('ev-graph')::uuid FROM instrument.issuer;
          SELECT ops.finish_publication(1,'daily','no-anchor',md5('run-terms')::uuid)"),
    ] {
        reject(db,label,state,&format!("SELECT ops.begin_publication(md5('run-graph')::uuid); {statement}")).await;
    }
}

async fn hierarchy_and_calendar(admin: &mut PgConnection, db: &mut PgConnection) {
    reject(admin, "classification rejects indirect cycles in one insert", "23514",
        "INSERT INTO reference.classification_node (scheme_id,code,label,parent_code)
         VALUES (md5('fixture-class')::uuid,'a','Node A','b'), (md5('fixture-class')::uuid,'b','Node B','a')").await;
    run(
        admin,
        "INSERT INTO reference.classification_node (scheme_id,code,label)
        VALUES (md5('fixture-class')::uuid,'root','Root')",
    )
    .await;
    reject(
        admin,
        "classification nodes require a new release for a revision",
        "23514",
        "UPDATE reference.classification_node SET label='Changed' WHERE code='root'",
    )
    .await;

    run(
        db,
        "BEGIN; SELECT ops.begin_publication(md5('run-graph')::uuid)",
    )
    .await;
    run(db, include_str!("../sql/hardened_graph.sql")).await;
    run(
        db,
        "SELECT ops.finish_publication(4,'daily','revision-graph',md5('run-terms')::uuid); COMMIT",
    )
    .await;
    verify(
        db,
        "nested benchmark edges with disjoint effective time do not form a cycle",
        "SELECT count(*) = 2 FROM instrument.index_constituent",
    )
    .await;
    reject(db, "an overlapping indirect benchmark cycle rejects the publication", "23514",
        "SELECT ops.begin_publication(md5('run-calendar')::uuid);
         INSERT INTO instrument.index_constituent (benchmark_id,member_id,evidence_id,effective_during)
         VALUES (md5('graph-c')::uuid,md5('graph-a')::uuid,md5('ev-calendar')::uuid,'[2024-01-01 00:00+00,2024-02-01 00:00+00)'),
                (md5('graph-b')::uuid,md5('graph-c')::uuid,md5('ev-calendar')::uuid,'[2024-01-01 00:00+00,2024-02-01 00:00+00)')").await;
    reject(db, "session cannot attach to a day revision published by another transaction", "23514",
        "SELECT ops.begin_publication(md5('run-calendar')::uuid);
         INSERT INTO reference.trading_session (day_id,session_code,session_during,evidence_id)
         VALUES (md5('run-graph-day')::uuid,'retro','[2024-11-03 02:00+00,2024-11-03 03:00+00)',md5('ev-calendar')::uuid)").await;
    run(db, include_str!("../sql/hardened_calendar.sql")).await;
    verify(db, "calendar correction and overnight session share a publication and keep recorded history",
        "SELECT prior.closed_by_publication_version = replacement.publication_version
            AND upper(prior.recorded_during) = lower(replacement.recorded_during)
            AND session.publication_version = replacement.publication_version
            AND (upper(session.session_during) AT TIME ZONE 'America/New_York')::date = DATE '2024-11-03'
            AND upper(session.session_during) - lower(session.session_during) = INTERVAL '5 hours'
         FROM reference.trading_day prior JOIN reference.trading_day replacement USING (calendar_id,trading_date)
         JOIN reference.trading_session session ON session.day_id = replacement.id
         WHERE prior.id = md5('run-graph-day')::uuid AND replacement.id = md5('run-calendar-day')::uuid").await;
}

async fn exact_values_and_plans(db: &mut PgConnection) {
    for literal in [
        "99999999999999999999.999999999999999999",
        "-99999999999999999999.999999999999999999",
        "0.000000000000000001",
        "0.125000000000000000000",
        "0",
    ] {
        let exact = BigDecimal::from_str(literal).unwrap();
        let round_tripped: BigDecimal =
            sqlx::query_scalar("SELECT ($1::numeric::reference.exact_value)::numeric")
                .bind(&exact)
                .fetch_one(&mut *db)
                .await
                .unwrap();
        assert_eq!(round_tripped, exact);
    }
    println!(
        "PASS SQLx BigDecimal binary encoding and decoding round-trip signed 38-digit bounds and minimum quantum"
    );
    for (label, literal) in [
        (
            "exact domain rejects fractional scale overflow",
            "0.0000000000000000001",
        ),
        (
            "exact domain rejects integer overflow",
            "100000000000000000000",
        ),
        (
            "exact domain rejects negative integer overflow",
            "-100000000000000000000",
        ),
        ("exact domain rejects NaN", "'NaN'"),
        ("exact domain rejects infinity", "'Infinity'"),
        ("exact domain rejects negative infinity", "'-Infinity'"),
    ] {
        reject(
            db,
            label,
            "23514",
            &format!("SELECT {literal}::reference.exact_value"),
        )
        .await;
    }
    verify(
        db,
        "PostgreSQL 18 identifies current UUID defaults as v4 and supports optional v7 generation",
        "SELECT uuid_extract_version(gen_random_uuid()) = 4 AND uuid_extract_version(uuidv7()) = 7",
    )
    .await;
    let (foreign_keys, leading_indexes): (i64, i64) = sqlx::query_as(
        "SELECT count(*), count(*) FILTER (WHERE EXISTS (
            SELECT FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid
            JOIN pg_am am ON am.oid = ic.relam
            WHERE i.indrelid = fk.conrelid AND i.indisvalid AND i.indpred IS NULL
                AND i.indnkeyatts >= cardinality(fk.conkey) AND am.amname IN ('btree', 'gist')
                AND ARRAY(SELECT key FROM unnest(i.indkey) WITH ORDINALITY AS p(key, position)
                          WHERE position <= cardinality(fk.conkey) ORDER BY key)
                    = ARRAY(SELECT key FROM unnest(fk.conkey) AS k(key) ORDER BY key)))
         FROM pg_constraint fk JOIN pg_namespace ns ON ns.oid = fk.connamespace
         WHERE fk.contype = 'f' AND ns.nspname IN ('reference', 'instrument', 'source', 'ops')",
    )
    .fetch_one(&mut *db)
    .await
    .unwrap();
    println!(
        "FK INDEX REVIEW {leading_indexes}/{foreign_keys} have all child columns as leading full-index keys"
    );
    for query in [
        "SELECT id FROM instrument.identifier_assignment
         WHERE namespace_id=md5('symbol-series')::uuid AND scope_key=md5('a-cash')::uuid AND value='DUAL'
           AND (coalesce(series_code::text, '') COLLATE \"C\")='EQ' AND upper_inf(recorded_during)
           AND effective_during @> TIMESTAMPTZ '2024-01-01 00:00+00'",
        "SELECT d.instrument_id, s.expiry_date FROM instrument.derivative_contract d
         JOIN instrument.contract_specification s ON s.contract_id=d.instrument_id
         WHERE d.underlying_id=md5('fixture-underlying')::uuid AND upper_inf(s.recorded_during)
           AND s.effective_during @> TIMESTAMPTZ '2024-01-01 00:00+00'
           AND s.expiry_date >= DATE '2024-01-01' ORDER BY s.expiry_date",
    ] {
        let explain = format!("EXPLAIN (COSTS OFF) {query}");
        let plan: Vec<String> = sqlx::query_scalar(&explain).fetch_all(&mut *db).await.unwrap();
        println!("PLAN {}",plan.join("\n     "));
    }
}
