use std::{
    fmt::Write,
    hint::black_box,
    time::{Duration, Instant},
};

use parity_db::{
    catalog::{Request, prepare, publish},
    catalog_actions::{self, Action, Successor},
    catalog_identity_review, catalog_ipo,
    catalog_sync::{self, Controls, Snapshot, SnapshotKind},
    input::Source,
    runtime::{CatalogStore, Limits, MarketFilter, Resolution, SearchRequest},
};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::{
    benchmark::{isin, peak_working_set, percentile},
    support::{CROSSWALK, at, bootstrap_in, request, role},
};

const FULL: &str =
    "000ABC,EQ,XS0000000009,Synthetic A,active\nSMEFIX,SM,XS0000000017,Synthetic SME,active\n";
const ONE: &str = "000ABC,EQ,XS0000000009,Synthetic A,active\n";

fn snapshot(request: &Request, kind: SnapshotKind) -> Snapshot {
    let sha256 = |path: &std::path::Path| Sha256::digest(std::fs::read(path).unwrap()).into();
    Snapshot {
        kind,
        sha256: sha256(&request.file),
        crosswalk_sha256: sha256(&request.crosswalk),
        observed_at: at(15),
        acquired_at: at(16),
    }
}

async fn grant_display(admin: &mut PgConnection) {
    sqlx::raw_sql(
        "INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
         SELECT id,'display','internal','allow','synthetic-only','[2000-01-01 00:00+00,)' FROM source.dataset",
    ).execute(admin).await.unwrap();
}

async fn identities(db: &mut PgConnection) -> Vec<(String, Uuid, String, String)> {
    sqlx::query_as(
        "SELECT i.isin, i.instrument_id, v.code::text, l.line_key::text FROM instrument.isin_identity i
         JOIN instrument.listing l USING (instrument_id) JOIN reference.segment s ON s.id=l.segment_id
         JOIN reference.venue v ON v.id=s.venue_id ORDER BY i.isin,v.code,l.line_key",
    ).fetch_all(db).await.unwrap()
}

#[tokio::test]
#[ignore = "run scripts/test-db.ps1 against disposable clusters"]
async fn catalog_sync_pipeline() {
    let (options, mut admin) = bootstrap_in("PARITY_CATALOG_SYNC_TEST_DATABASE_URL").await;
    let (reverse_options, mut reverse_admin) =
        bootstrap_in("PARITY_CATALOG_SYNC_REVERSE_TEST_DATABASE_URL").await;
    let mut writer = role(&options, "parity_test_ingest").await;
    let mut other = role(&options, "parity_test_ingest").await;
    let mut reverse_writer = role(&reverse_options, "parity_test_ingest").await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let nse = request(
        &mut writer,
        path,
        Source::FixtureNse,
        "initial-nse",
        2,
        FULL,
    )
    .await;
    let bse = request(
        &mut writer,
        path,
        Source::FixtureBse,
        "initial-bse",
        4,
        "000022,A,XS0000000009,Synthetic name on venue B,active\n",
    )
    .await;
    let xa: Uuid = sqlx::query_scalar("SELECT md5('fixture-nse-dataset')::uuid")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    let xb: Uuid = sqlx::query_scalar("SELECT md5('fixture-bse-dataset')::uuid")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    let full = snapshot(&nse, SnapshotKind::Full);
    let bse_full = snapshot(&bse, SnapshotKind::Full);
    let controls = Controls {
        enabled: true,
        suspended: false,
        minimum_full_rows: 1,
        maximum_drop_percent: 25,
        maximum_inactive_rows: 0,
    };
    let old_worker = prepare(&mut other, &nse).await.unwrap();
    assert!(
        catalog_sync::configure(&mut writer, xa, &controls)
            .await
            .is_err()
    );
    for db in [&mut admin, &mut reverse_admin] {
        for dataset in [xa, xb] {
            assert_eq!(
                catalog_sync::configure(db, dataset, &controls)
                    .await
                    .unwrap(),
                1
            );
        }
    }
    assert_eq!(
        publish(&mut other, old_worker).await.unwrap().outcome,
        "rejected"
    );
    assert!(prepare(&mut other, &nse).await.is_err());
    assert!(
        catalog_sync::run(&mut writer, &nse, &full)
            .await
            .unwrap_err()
            .to_string()
            .contains("display grants")
    );
    grant_display(&mut admin).await;
    grant_display(&mut reverse_admin).await;

    let (a, b) = tokio::join!(
        catalog_sync::run(&mut writer, &nse, &full),
        catalog_sync::run(&mut other, &nse, &full)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    let mut outcomes = [a.summary.outcome, b.summary.outcome];
    outcomes.sort_unstable();
    assert_eq!(outcomes, ["published", "replayed"]);
    assert_eq!(a.summary.publication_version, b.summary.publication_version);
    assert_eq!(
        catalog_sync::run(&mut writer, &bse, &bse_full)
            .await
            .unwrap()
            .summary
            .outcome,
        "published"
    );
    for (request, snapshot) in [(&bse, &bse_full), (&nse, &full)] {
        assert_eq!(
            catalog_sync::run(&mut reverse_writer, request, snapshot)
                .await
                .unwrap()
                .summary
                .outcome,
            "published"
        );
    }
    let before = identities(&mut admin).await;
    let reverse = identities(&mut reverse_admin).await;
    let keys = |rows: &[(String, Uuid, String, String)]| {
        rows.iter()
            .map(|(isin, _, venue, listing)| (isin.clone(), venue.clone(), listing.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(&before), keys(&reverse));
    assert_eq!(before.len(), 3);
    for rows in [&before, &reverse] {
        assert_eq!(rows[0].1, rows[1].1);
        assert_ne!(rows[0].1, rows[2].1);
    }
    for db in [&mut admin, &mut reverse_admin] {
        let resolved: (String, chrono::DateTime<chrono::Utc>, bool) = sqlx::query_as(
            "SELECT i.display_name,lower(a.effective_during),f.format_version='verified-crosswalk-v1'
             FROM instrument.instrument i JOIN instrument.identifier_assignment a ON a.instrument_id=i.id
             JOIN source.evidence e ON e.id=i.evidence_id JOIN source.artifact f ON f.id=e.artifact_id
             WHERE a.standard='isin' AND a.value='XS0000000009' AND upper_inf(a.recorded_during)",
        ).fetch_one(db).await.unwrap();
        assert_eq!(
            resolved,
            ("Synthetic, Incorporated".into(), at(2).to_utc(), true)
        );
    }
    println!(
        "SYNC initial_ms={} replay_ms={}",
        if a.summary.outcome == "published" {
            a.summary.publication_ms
        } else {
            b.summary.publication_ms
        },
        if a.summary.outcome == "replayed" {
            a.summary.publication_ms
        } else {
            b.summary.publication_ms
        }
    );

    let removed = request(&mut writer, path, Source::FixtureNse, "truncated", 3, ONE).await;
    for (kind, code) in [
        (SnapshotKind::Full, "suspicious-snapshot-size"),
        (SnapshotKind::Partial, "incomplete-snapshot"),
    ] {
        let receipt = catalog_sync::run(&mut writer, &removed, &snapshot(&removed, kind))
            .await
            .unwrap();
        assert_eq!(receipt.summary.outcome, "rejected");
        assert_eq!(receipt.summary.rejected[0].code, code);
        let conflicts = catalog_sync::conflicts(&mut writer, receipt.attempt)
            .await
            .unwrap();
        assert_eq!(conflicts[0].code, code);
    }
    let inactive = request(
        &mut writer,
        path,
        Source::FixtureNse,
        "inactive",
        3,
        "000ABC,EQ,XS0000000009,Synthetic A,delisted\n",
    )
    .await;
    let summary = catalog_sync::run(
        &mut writer,
        &inactive,
        &snapshot(&inactive, SnapshotKind::Event),
    )
    .await
    .unwrap()
    .summary;
    assert_eq!(summary.rejected[0].code, "mass-deactivation");

    let old_update = request(&mut writer, path, Source::FixtureNse, "old", 1, ONE).await;
    let summary = catalog_sync::run(
        &mut writer,
        &old_update,
        &snapshot(&old_update, SnapshotKind::Incremental),
    )
    .await
    .unwrap()
    .summary;
    assert_eq!(summary.outcome, "rejected");
    assert!(
        summary
            .failure
            .unwrap()
            .contains("effective time is not newer")
    );

    let mut corrupt = snapshot(&removed, SnapshotKind::Incremental);
    corrupt.sha256 = [0; 32];
    assert!(
        format!(
            "{:#}",
            catalog_sync::run(&mut writer, &removed, &corrupt)
                .await
                .unwrap_err()
        )
        .contains("source checksum mismatch")
    );
    let mut unknown_schema =
        request(&mut writer, path, Source::FixtureNse, "unknown", 3, ONE).await;
    unknown_schema.file =
        crate::support::write(path, "bad.csv", "symbol,isin,unknown\nABC,XS0000000009,A\n");
    assert!(
        format!(
            "{:#}",
            catalog_sync::run(
                &mut writer,
                &unknown_schema,
                &snapshot(&unknown_schema, SnapshotKind::Incremental)
            )
            .await
            .unwrap_err()
        )
        .contains("unexpected CSV header")
    );

    let renamed = request(
        &mut writer,
        path,
        Source::FixtureNse,
        "rename",
        3,
        "RENAMED,EQ,XS0000000009,Synthetic A,active\n",
    )
    .await;
    let mut app = role(&options, "parity_test_app").await;
    let store = CatalogStore::new(Limits::default(), vec![]);
    let age = std::time::Duration::from_secs(60);
    store.refresh(&mut app).await.unwrap();
    let prior = store.acquire_fresh(age).unwrap();
    sqlx::raw_sql("CREATE FUNCTION ops.sync_test_receipt_fault() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.status='published' THEN RAISE EXCEPTION 'fixture receipt fault'; END IF; RETURN NEW; END $$;
        CREATE TRIGGER sync_test_receipt_fault BEFORE UPDATE ON ops.catalog_sync_attempt
        FOR EACH ROW EXECUTE FUNCTION ops.sync_test_receipt_fault()")
        .execute(&mut admin).await.unwrap();
    let failing = catalog_sync::run(
        &mut writer,
        &renamed,
        &snapshot(&renamed, SnapshotKind::Event),
    )
    .await
    .unwrap();
    assert_eq!(failing.summary.outcome, "rejected");
    assert!(
        failing
            .summary
            .failure
            .unwrap()
            .contains("fixture receipt fault")
    );
    let version: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(&mut writer)
        .await
        .unwrap();
    assert_eq!(version, 2);
    sqlx::raw_sql("DROP TRIGGER sync_test_receipt_fault ON ops.catalog_sync_attempt; DROP FUNCTION ops.sync_test_receipt_fault()")
        .execute(&mut admin).await.unwrap();
    let receipt = catalog_sync::run(
        &mut writer,
        &renamed,
        &snapshot(&renamed, SnapshotKind::Event),
    )
    .await
    .unwrap();
    assert_eq!(receipt.summary.outcome, "published");
    assert_eq!(receipt.summary.changed_symbols, 1);
    assert_eq!(identities(&mut admin).await, before);
    let attempts = catalog_sync::status(&mut writer, xa).await.unwrap();
    let known = attempts.iter().find(|a| a.id == receipt.attempt).unwrap();
    assert_eq!(known.status, "published");
    assert_eq!(
        known.publication_version,
        receipt.summary.publication_version
    );
    assert_eq!(known.candidate_rows, Some(1));
    let restarted_store = CatalogStore::new(Limits::default(), vec![]);
    restarted_store.refresh(&mut app).await.unwrap();
    let current = restarted_store.acquire_fresh(age).unwrap();
    let market = MarketFilter::default();
    assert!(
        matches!(prior.symbol("000ABC", Some("EQ"), market), Resolution::Found(row) if row.instrument.id == before[0].1)
    );
    assert!(matches!(
        prior.symbol("RENAMED", Some("EQ"), market),
        Resolution::NotFound
    ));
    assert!(
        matches!(current.symbol("RENAMED", Some("EQ"), market), Resolution::Found(row) if row.instrument.id == before[0].1)
    );
    assert_ne!(prior.generation(), current.generation());

    sqlx::raw_sql("UPDATE source.dataset_permission SET recorded_during=tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
                  WHERE dataset_id=md5('fixture-nse-dataset')::uuid AND use_code='display'").execute(&mut admin).await.unwrap();
    assert!(
        catalog_sync::run(
            &mut writer,
            &renamed,
            &snapshot(&renamed, SnapshotKind::Event)
        )
        .await
        .is_err()
    );
    let suspended = Controls {
        suspended: true,
        ..controls
    };
    assert_eq!(
        catalog_sync::configure(&mut admin, xb, &suspended)
            .await
            .unwrap(),
        2
    );
    assert!(
        catalog_sync::run(&mut writer, &bse, &bse_full)
            .await
            .unwrap_err()
            .to_string()
            .contains("suspended")
    );
    let version: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(&mut writer)
        .await
        .unwrap();
    assert_eq!(Some(version), receipt.summary.publication_version);
    verified_broker_retirement(&mut admin, &before).await;
    verified_upstox_live_mapping(&mut admin, &options).await;
    verified_series_continuity(&mut reverse_admin, &mut reverse_writer, path, xa).await;
    verified_corporate_actions(&mut reverse_admin, &mut reverse_writer, path).await;
    verified_issuer_registry_correction(&mut reverse_admin, &mut reverse_writer).await;
    verified_provider_reassignment(&mut reverse_admin, &mut reverse_writer, &reverse_options).await;
    verified_ipos(&mut reverse_admin, &mut reverse_writer).await;
    verified_dataset_revocation(&mut admin, &options, xa, xb).await;
}

async fn verified_issuer_registry_correction(admin: &mut PgConnection, writer: &mut PgConnection) {
    use parity_db::catalog_identity_review::issuer;
    use sqlx::Connection;
    let (registry,dataset):(Uuid,Uuid)=sqlx::query_as("SELECT md5('fixture-corporates')::uuid,id FROM source.dataset WHERE code='identity-corrections'")
        .fetch_one(&mut *admin).await.unwrap();
    let source = action_evidence(admin, dataset, "issuer-registry-native-keys").await;
    let mut tx = admin.begin().await.unwrap();
    let artifact: Uuid = sqlx::query_scalar("SELECT artifact_id FROM source.evidence WHERE id=$1")
        .bind(source)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
        VALUES($1,$2,'issuer-registry-fixture') RETURNING id",
    )
    .bind(dataset)
    .bind(artifact)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    sqlx::query("SELECT * FROM ops.begin_publication($1)")
        .bind(run)
        .execute(&mut *tx)
        .await
        .unwrap();
    let legal: Vec<Uuid> = sqlx::query_scalar(
        "SELECT issuer_id FROM instrument.issuer_identity WHERE registry_id=$1
        AND value IN ('000ISSUER','000LOCAL') ORDER BY value",
    )
    .bind(registry)
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    let [original, other] = legal.as_slice() else {
        panic!("two permanent issuers")
    };
    let (original, other) = (*original, *other);
    let third: Uuid = sqlx::query_scalar(
        "INSERT INTO instrument.issuer(entity_key,legal_name,evidence_id)
        VALUES('synthetic-separated-entity','Independent synthetic issuer',$1) RETURNING id",
    )
    .bind(source)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let branch_a = Uuid::new_v4();
    let branch_b = Uuid::new_v4();
    sqlx::query("INSERT INTO instrument.issuer_registry(id,authority_id,code,jurisdiction)
        SELECT $1,authority_id,'fixture-branch-a','XJ' FROM instrument.issuer_registry WHERE id=$3
        UNION ALL SELECT $2,authority_id,'fixture-branch-b','XK' FROM instrument.issuer_registry WHERE id=$3")
        .bind(branch_a).bind(branch_b).bind(registry).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO instrument.issuer_identity(registry_id,value,issuer_id,evidence_id) VALUES
        ($1,'branch-one',$3,$6),($2,'branch-two',$3,$6),($1,'independent-origin',$4,$6),($2,'proven-successor',$5,$6)")
        .bind(branch_a).bind(branch_b).bind(original).bind(other).bind(third).bind(source).execute(&mut *tx).await.unwrap();
    sqlx::query("SELECT ops.finish_publication(4,'issuer-registry-fixture','key-proof',NULL)")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let members:Vec<Uuid>=sqlx::query_scalar("SELECT instrument_id FROM instrument.issued_security WHERE kind='equity' AND issuer_id=ANY($1)")
        .bind([original,other,third].as_slice()).fetch_all(&mut *admin).await.unwrap();
    assert!(!members.is_empty());
    let case = Uuid::new_v4();
    let review = |evidence, decision, day| {
        serde_json::from_value(serde_json::json!({"case_id":case,"evidence":evidence,
        "affected":members,"decision":decision,"effective_at":at(day),"reason":"Independent issuer registry evidence"})).unwrap()
    };
    let proof = action_evidence(admin, dataset, "issuer-registry-quarantine").await;
    catalog_identity_review::publish(admin, review(proof, "quarantine", 21))
        .await
        .unwrap();
    let create = |evidence, day, operation| {
        serde_json::from_value(serde_json::json!({"case_id":case,"evidence":evidence,
        "effective_at":at(day),"operation":operation}))
        .unwrap()
    };
    let registry_for = |key| {
        if key == "branch-two" {
            branch_b
        } else {
            branch_a
        }
    };
    let edge = |key, original, target| serde_json::json!({"registry":registry_for(key),"value":key,"original":original,"target":target});
    let first = edge("branch-one", original, other);
    let second = edge("branch-two", original, third);
    let split = |proof| {
        create(
            proof,
            22,
            serde_json::json!({"kind":"split","keys":[first,second]}),
        )
    };
    let proof = action_evidence(admin, dataset, "issuer-registry-split").await;
    assert!(issuer::publish(writer, split(proof)).await.is_err());
    let version = issuer::publish(admin, split(proof))
        .await
        .unwrap()
        .publication_version;
    assert!(
        issuer::publish(
            admin,
            create(
                proof,
                22,
                serde_json::json!({"kind":"split","keys":[second,first]})
            )
        )
        .await
        .unwrap()
        .replayed
    );
    let resolved = |key: &'static str, day| {
        sqlx::query_scalar::<_, Uuid>(
            "SELECT instrument.issuer_at_key($1,$2,$3,statement_timestamp())",
        )
        .bind(registry_for(key))
        .bind(key)
        .bind(at(day).to_utc())
    };
    assert_eq!(
        resolved("branch-one", 21)
            .fetch_one(&mut *admin)
            .await
            .unwrap(),
        original
    );
    assert_eq!(
        resolved("branch-one", 22)
            .fetch_one(&mut *admin)
            .await
            .unwrap(),
        other
    );
    assert_eq!(
        resolved("branch-two", 22)
            .fetch_one(&mut *admin)
            .await
            .unwrap(),
        third
    );
    let before: Uuid = sqlx::query_scalar(
        "SELECT instrument.issuer_at_key($1,'branch-two',$2,c.recorded_at-interval '1 microsecond')
        FROM instrument.issuer_registry_correction c WHERE c.publication_version=$3",
    )
    .bind(branch_b)
    .bind(at(22).to_utc())
    .bind(version)
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    assert_eq!(before, original);
    let contradictory = action_evidence(admin, dataset, "issuer-overlap").await;
    assert!(
        issuer::publish(
            admin,
            create(
                contradictory,
                23,
                serde_json::json!({"kind":"reassociate","keys":[edge("branch-one",original,third)]})
            )
        )
        .await
        .is_err()
    );
    let reverse = action_evidence(admin, dataset, "issuer-registry-reverse").await;
    issuer::publish(
        admin,
        create(
            reverse,
            24,
            serde_json::json!({"kind":"reverse","publication":version}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        resolved("branch-two", 23)
            .fetch_one(&mut *admin)
            .await
            .unwrap(),
        third
    );
    assert_eq!(
        resolved("branch-two", 24)
            .fetch_one(&mut *admin)
            .await
            .unwrap(),
        original
    );
    let proof = action_evidence(admin, dataset, "issuer-registry-merge").await;
    issuer::publish(admin,create(proof,25,serde_json::json!({"kind":"merge","keys":[edge("branch-one",original,third),edge("independent-origin",other,third)]}))).await.unwrap();
    assert_eq!(
        resolved("branch-one", 25)
            .fetch_one(&mut *admin)
            .await
            .unwrap(),
        third
    );
    assert_eq!(
        resolved("independent-origin", 25)
            .fetch_one(&mut *admin)
            .await
            .unwrap(),
        third
    );
    let attribution: bool = sqlx::query_scalar(
        "SELECT count(*)=$1 AND bool_and(issuer_id<>$2) FROM instrument.issued_security
        WHERE instrument_id=ANY($3)",
    )
    .bind(members.len() as i64)
    .bind(third)
    .bind(&members)
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    assert!(attribution);
    assert!(
        catalog_identity_review::publish(admin, review(proof, "release", 26))
            .await
            .is_err()
    );
    let clear = action_evidence(admin, dataset, "issuer-registry-clearance").await;
    catalog_identity_review::publish(admin, review(clear, "release", 26))
        .await
        .unwrap();
    println!(
        "PASS reviewed issuer registry split, merge and reversal preserve legal and financial UUIDs across both time axes"
    );
}

async fn verified_provider_reassignment(
    admin: &mut PgConnection,
    writer: &mut PgConnection,
    options: &sqlx::postgres::PgConnectOptions,
) {
    use parity_db::{
        catalog_identity_review::provider,
        runtime::{ProviderPurpose, ProviderRoute, Scope},
    };
    use sqlx::Connection;
    let case = Uuid::new_v4();
    let dataset: Uuid =
        sqlx::query_scalar("SELECT id FROM source.dataset WHERE code='identity-corrections'")
            .fetch_one(&mut *admin)
            .await
            .unwrap();
    let ((old, original), (new, target), venue, segment, provider): (
        (Uuid, Uuid),
        (Uuid, Uuid),
        Uuid,
        Uuid,
        Uuid,
    ) = {
        let (old,original,new,target,venue,segment,provider):(Uuid,Uuid,Uuid,Uuid,Uuid,Uuid,Uuid)=sqlx::query_as(
            "SELECT x.id,x.instrument_id,y.id,y.instrument_id,s.venue_id,s.id,p.id
             FROM instrument.listing x JOIN instrument.listing y ON y.segment_id=x.segment_id
             JOIN reference.segment s ON s.id=x.segment_id JOIN source.provider p ON p.code='fixture-nse'
             WHERE x.line_key='line-a' AND y.line_key='line-later'")
             .fetch_one(&mut *admin).await.unwrap();
        ((old, original), (new, target), venue, segment, provider)
    };
    let (market_ns, exec_ns, market_cap, exec_cap) = (
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
    );
    let mut tx = admin.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO source.provider_capability(id,provider_id,code,description) VALUES
        ($1,$3,'reviewed-quotes','Synthetic quotes'),($2,$3,'reviewed-orders','Synthetic orders')",
    )
    .bind(market_cap)
    .bind(exec_cap)
    .bind(provider)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("INSERT INTO instrument.identifier_namespace(id,authority_id,code,scope_kind,target_kind,standard,definition) VALUES
        ($1,$3,'reviewed-exchange-token','segment','listing','generic','Synthetic reusable quote token'),
        ($2,$3,'reviewed-order-key','segment','listing','generic','Independent execution order key')")
        .bind(market_ns).bind(exec_ns).bind(provider).execute(&mut *tx).await.unwrap();
    let (artifact, _) = begin_broker_fixture(&mut tx, dataset, "provider-initial").await;
    let proof: Uuid = sqlx::query_scalar(
        "INSERT INTO source.evidence(artifact_id,locator,basis)
        VALUES($1,'synthetic wire token','observed') RETURNING id",
    )
    .bind(artifact)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let ids:Vec<(Uuid,Uuid)>=sqlx::query_as("INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,
        target_kind,scope_venue_id,scope_segment_id,value,instrument_id,listing_id,listing_segment_id,evidence_id,effective_during)
        SELECT n,'segment','listing',$3,$4,'0007',$5,$6,$4,$7,tstzrange($8,NULL,'[)')
        FROM unnest(ARRAY[$1::uuid,$2::uuid]) x(n) RETURNING namespace_id,id")
        .bind(market_ns).bind(exec_ns).bind(venue).bind(segment).bind(original).bind(old).bind(proof)
        .bind(at(2).to_utc()).fetch_all(&mut *tx).await.unwrap();
    let assignment = ids.iter().find(|(n, _)| *n == market_ns).unwrap().1;
    let execution_assignment = ids.iter().find(|(n, _)| *n == exec_ns).unwrap().1;
    sqlx::query("INSERT INTO instrument.provider_availability(capability_id,instrument_id,listing_id,status,evidence_id,effective_during)
        VALUES ($1,$3,$5,'available',$7,tstzrange($8,NULL,'[)')),($1,$4,$6,'available',$7,tstzrange($8,NULL,'[)')),
        ($2,$3,$5,'available',$7,tstzrange($8,NULL,'[)'))")
         .bind(market_cap).bind(exec_cap).bind(original).bind(target).bind(old).bind(new).bind(proof)
         .bind(at(2).to_utc()).execute(&mut *tx).await.unwrap();
    sqlx::query("SELECT ops.finish_publication(2,'provider-test','initial',NULL)")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let market = ProviderRoute {
        provider,
        namespace: market_ns,
        capability: market_cap,
        purpose: ProviderPurpose::MarketData,
    };
    let wrong = ProviderRoute {
        capability: exec_cap,
        purpose: ProviderPurpose::Execution,
        ..market
    };
    let execution = ProviderRoute {
        namespace: exec_ns,
        ..wrong
    };
    let store = CatalogStore::new(Limits::default(), vec![market, wrong, execution]);
    let mut reader = role(options, "parity_test_app").await;
    store.refresh(&mut reader).await.unwrap();
    let age = Duration::from_secs(30);
    let pinned = store.acquire_fresh(age).unwrap();
    let observed = |evidence, decision| {
        serde_json::from_value(serde_json::json!({"case_id":case,"evidence":evidence,
        "affected":[original,target],"decision":decision,"effective_at":at(10),"reason":"Separate synthetic correction review"})).unwrap()
    };
    let change = |evidence, listing, until| {
        serde_json::from_value(serde_json::json!({"case_id":case,"evidence":evidence,
        "operation":{"kind":"reassign","assignment":assignment,"listing":listing,"capability":market_cap,
        "purpose":"market-data","from":at(12),"until":until}})).unwrap()
    };
    let proof = action_evidence(admin, dataset, "provider-correction").await;
    assert!(
        provider::publish(admin, change(proof, new, Some(at(15))))
            .await
            .is_err()
    );
    let hold = action_evidence(admin, dataset, "provider-review-hold").await;
    catalog_identity_review::publish(admin, observed(hold, "quarantine"))
        .await
        .unwrap();
    assert!(
        provider::publish(writer, change(proof, new, Some(at(15))))
            .await
            .is_err()
    );
    assert!(
        provider::publish(admin, change(proof, Uuid::nil(), Some(at(15))))
            .await
            .is_err()
    );
    let mut competing = role(options, "parity_test_admin").await;
    sqlx::query("SET ROLE parity_migrator")
        .execute(&mut competing)
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        provider::publish(admin, change(proof, new, Some(at(15)))),
        provider::publish(&mut competing, change(proof, new, Some(at(15))))
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.publication_version, b.publication_version);
    assert_ne!(a.replayed, b.replayed);
    assert!(
        provider::publish(admin, change(proof, new, None))
            .await
            .is_err()
    );
    let historical = |when| {
        sqlx::query_scalar::<_,Uuid>("SELECT listing_id FROM instrument.identifier_assignment
        WHERE namespace_id=$1 AND value='0007' AND effective_during @> $2 AND upper_inf(recorded_during)")
        .bind(market_ns).bind(at(when).to_utc())
    };
    assert_eq!(historical(11).fetch_one(&mut *admin).await.unwrap(), old);
    assert_eq!(historical(12).fetch_one(&mut *admin).await.unwrap(), new);
    assert_eq!(historical(15).fetch_one(&mut *admin).await.unwrap(), old);
    let old_history: Uuid = sqlx::query_scalar(
        "SELECT listing_id FROM instrument.identifier_assignment
        WHERE id=$1 AND NOT upper_inf(recorded_during) AND effective_during @> $2",
    )
    .bind(assignment)
    .bind(at(12).to_utc())
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    assert_eq!(old_history, old);
    store.refresh(&mut reader).await.unwrap();
    let refreshed = store.acquire_fresh(age).unwrap();
    assert_ne!(refreshed.generation(), pinned.generation());
    assert!(matches!(
        refreshed.provider_identifier(wrong, Scope::Segment(segment), "0007", None),
        Resolution::Unsupported
    ));
    assert!(
        matches!(refreshed.provider_identifier(execution,Scope::Segment(segment),"0007",None),
        Resolution::Found(row) if row.target.listing.unwrap().id==old)
    );
    let independent: bool =
        sqlx::query_scalar("SELECT instrument.execution_mapping_current($1,$2,$3)")
            .bind(execution_assignment)
            .bind(old)
            .bind(exec_cap)
            .fetch_one(&mut *admin)
            .await
            .unwrap();
    assert!(independent);
    let reverse = action_evidence(admin, dataset, "provider-reversal").await;
    let manifest = || {
        serde_json::from_value(serde_json::json!({"case_id":case,"evidence":reverse,
        "operation":{"kind":"reverse","publication":a.publication_version}}))
        .unwrap()
    };
    let mut aborted = admin.begin().await.unwrap();
    provider::publish(&mut aborted, manifest()).await.unwrap();
    aborted.rollback().await.unwrap();
    assert_eq!(historical(12).fetch_one(&mut competing).await.unwrap(), new);
    assert!(
        !provider::publish(&mut competing, manifest())
            .await
            .unwrap()
            .replayed
    );
    assert_eq!(historical(12).fetch_one(&mut *admin).await.unwrap(), old);
    assert!(provider::publish(admin, manifest()).await.unwrap().replayed);
    let clear = action_evidence(admin, dataset, "provider-review-clearance").await;
    let release = |evidence| {
        serde_json::from_value(serde_json::json!({"case_id":case,"evidence":evidence,
        "affected":[original,target],"decision":"release","effective_at":at(25),"reason":"Separate synthetic clearance"})).unwrap()
    };
    assert!(
        catalog_identity_review::publish(admin, release(proof))
            .await
            .is_err()
    );
    catalog_identity_review::publish(admin, release(clear))
        .await
        .unwrap();
    println!(
        "PASS audited provider reassignment and reversal preserve before/after ranges, scope, concurrent replay and rollback"
    );
}

async fn verified_upstox_live_mapping(
    admin: &mut PgConnection,
    options: &sqlx::postgres::PgConnectOptions,
) {
    use parity_db::{
        analytics, market_data as m,
        runtime::{ProviderPurpose, ProviderRoute},
    };
    use sqlx::Connection;

    let (provider,dataset,namespace,listing,instrument,venue,segment): (Uuid,Uuid,Uuid,Uuid,Uuid,Uuid,Uuid) = sqlx::query_as(
        "SELECT d.provider_id,d.id,n.id,l.id,l.instrument_id,s.venue_id,s.id
         FROM source.dataset d JOIN source.provider p ON p.id=d.provider_id AND p.code='fixture-broker'
         JOIN instrument.identifier_namespace n ON n.authority_id=p.id AND n.code='upstox-instrument-key'
         JOIN instrument.identifier_assignment a ON a.namespace_id=n.id AND upper_inf(a.recorded_during) AND upper_inf(a.effective_during)
         JOIN instrument.listing l ON l.id=a.listing_id JOIN reference.segment s ON s.id=l.segment_id",
    ).fetch_one(&mut *admin).await.unwrap();
    let capability: Uuid = sqlx::query_scalar(
        "INSERT INTO source.provider_capability(provider_id,code,description)
        VALUES($1,'fixture-market-data','Synthetic LTPC market data') RETURNING id",
    )
    .bind(provider)
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    let route = ProviderRoute {
        provider,
        namespace,
        capability,
        purpose: ProviderPurpose::MarketData,
    };
    let store = CatalogStore::new(Limits::default(), vec![route]);
    let mut reader = role(options, "parity_test_app").await;
    let wall = chrono::Utc::now();
    let mut selection = m::upstox::session::Selection {
        instrument_key: "NSE_EQ|XS0000000009",
        route,
        venue,
        segment,
        instrument,
        listing,
        window: analytics::Session {
            id: 1,
            volume_session: 1,
            date: wall.date_naive(),
            kind: analytics::SessionKind::Regular,
            open: wall - chrono::TimeDelta::minutes(1),
            close: wall + chrono::TimeDelta::minutes(5),
        },
    };
    let auth = m::FeedAuthorization::synthetic(m::Source {
        provider,
        dataset,
        stream: 0,
    })
    .unwrap();
    let age = Duration::from_secs(60);
    store.refresh(&mut reader).await.unwrap();
    let resolve = |selection: &m::upstox::session::Selection<'_>| {
        m::upstox::session::Session::resolve(&store, auth, std::slice::from_ref(selection), age)
    };
    assert!(resolve(&selection).is_err());
    let mut tx = admin.begin().await.unwrap();
    let (artifact, _) = begin_broker_fixture(&mut tx, dataset, "verified-live-availability").await;
    let evidence: Uuid = sqlx::query_scalar(
        "INSERT INTO source.evidence(artifact_id,locator,basis)
        VALUES($1,'reviewed synthetic live capability and terms','observed') RETURNING id",
    )
    .bind(artifact)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    sqlx::query("INSERT INTO instrument.provider_availability(capability_id,instrument_id,listing_id,status,evidence_id,effective_during)
        VALUES($1,$2,$3,'available',$4,tstzrange($5,NULL,'[)'))")
        .bind(capability).bind(instrument).bind(listing).bind(evidence).bind(at(6).to_utc())
        .execute(&mut *tx).await.unwrap();
    sqlx::query("WITH money AS (INSERT INTO reference.currency(code,name,minor_unit) VALUES('XTS','Test unit',2) RETURNING id)
        INSERT INTO instrument.listing_terms(listing_id,quote_currency_id,price_scale,quantity_scale,price_tick,quantity_step,evidence_id,effective_during)
        SELECT $1,id,2,0,0.05,1,$2,tstzrange($3,NULL,'[)') FROM money")
        .bind(listing).bind(evidence).bind(at(6).to_utc()).execute(&mut *tx).await.unwrap();
    sqlx::query(
        "SELECT ops.finish_publication(2,'upstox-live-fixture','verified-availability',NULL)",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    store.refresh(&mut reader).await.unwrap();
    let session = resolve(&selection).unwrap();
    let handle = session.subscription(selection.instrument_key).unwrap();
    let quote = session.reader().quote(handle, Instant::now()).unwrap();
    assert_eq!(
        (
            quote.instrument,
            quote.listing,
            quote.precision.tick,
            quote.last_price
        ),
        (instrument, Some(listing), 5, None)
    );
    use m::upstox::{HistoricalClient, session::Session};
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap();
    let live_dataset: Uuid = sqlx::query_scalar(
        "INSERT INTO source.dataset(provider_id,code,description)
        VALUES($1,'market-data-v3','Synthetic live feed') RETURNING id",
    )
    .bind(provider)
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    let source = m::Source {
        dataset: live_dataset,
        ..auth.source()
    };
    let lifetime = Duration::from_secs(10);
    let authorize = || {
        Session::authorize_native(
            pool.clone(),
            "internal",
            source,
            &store,
            std::slice::from_ref(&selection),
            age,
            lifetime,
        )
    };
    assert!(authorize().await.is_err());
    sqlx::query("UPDATE source.provider SET code='upstox' WHERE id=$1")
        .bind(provider)
        .execute(&mut *admin)
        .await
        .unwrap();
    assert!(authorize().await.is_err());
    sqlx::query("INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        SELECT $1,permission.code,'internal','allow','synthetic live preflight','[2000-01-01 UTC,)'
        FROM unnest(ARRAY['receive','process','display']) permission(code)
        WHERE NOT EXISTS(SELECT FROM source.dataset_permission p WHERE p.dataset_id=$1 AND p.use_code=permission.code AND upper_inf(p.recorded_during))")
        .bind(live_dataset).execute(&mut *admin).await.unwrap();
    let mut native = authorize().await.unwrap();
    let dummy = HistoricalClient::new("synthetic-unused-credential").unwrap();
    native
        .run_native(
            &store,
            age,
            &dummy,
            std::future::ready(()),
            &mut m::NoConsumer,
        )
        .await
        .unwrap();
    sqlx::query("UPDATE source.dataset_permission SET recorded_during=tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
        WHERE dataset_id=$1 AND use_code='receive' AND upper_inf(recorded_during)")
        .bind(live_dataset).execute(&mut *admin).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(
        native
            .run_native(
                &store,
                age,
                &dummy,
                std::future::ready(()),
                &mut m::NoConsumer
            )
            .await
            .is_err()
    );
    sqlx::query("UPDATE source.provider SET code='fixture-broker' WHERE id=$1")
        .bind(provider)
        .execute(&mut *admin)
        .await
        .unwrap();
    selection.listing = Uuid::nil();
    assert!(resolve(&selection).is_err());
    println!(
        "PASS Upstox market engine resolves an independently available cash listing with exact terms and refuses a conflicting canonical key"
    );
}

async fn verified_dataset_revocation(
    admin: &mut PgConnection,
    options: &sqlx::postgres::PgConnectOptions,
    xa: Uuid,
    xb: Uuid,
) {
    use parity_db::{gateway as g, market_data as m};
    use prost::Message;
    let scope = "live-fixture";
    for dataset in [xa, xb] {
        sqlx::query("INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
            SELECT $1,u,$2,'allow','synthetic live fence','[2000-01-01 UTC,)' FROM unnest(ARRAY['receive','process','display']) u")
            .bind(dataset).bind(scope).execute(&mut *admin).await.unwrap();
    }
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap();
    let store = std::sync::Arc::new(CatalogStore::new(Limits::default(), vec![]));
    let mut app = role(options, "parity_test_app").await;
    store.refresh(&mut app).await.unwrap();
    let lifetime = Duration::from_secs(30);
    let catalog = store.acquire_fresh(lifetime).unwrap();
    let epoch = catalog.generation();
    let version = catalog.version().publication;
    let instrument: Uuid = sqlx::query_scalar(
        "SELECT instrument_id FROM instrument.isin_identity WHERE isin='XS0000000009'",
    )
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    let mut a = m::synthetic::binding(0, epoch, 1);
    let mut b = m::synthetic::binding(1, epoch, 1);
    for (binding, dataset) in [(&mut a, xa), (&mut b, xb)] {
        binding.instrument = instrument;
        binding.listing = None;
        binding.catalog_version = version;
        binding.source.dataset = dataset;
        binding.source.provider =
            sqlx::query_scalar("SELECT provider_id FROM source.dataset WHERE id=$1")
                .bind(dataset)
                .fetch_one(&mut *admin)
                .await
                .unwrap();
    }
    b.instrument = sqlx::query_scalar(
        "SELECT instrument_id FROM instrument.isin_identity WHERE isin='XS0000000017'",
    )
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    let hub = g::Hub::new(
        g::Directory::from_catalog(
            store,
            lifetime,
            [(a, g::Field::Quote, None), (b, g::Field::Quote, None)],
        )
        .unwrap(),
        g::Limits::default(),
    )
    .unwrap();
    let a_key = g::Key::new(a, g::Field::Quote);
    let b_key = g::Key::new(b, g::Field::Quote);
    assert!(
        g::DatasetGrant::open(pool.clone(), scope, &[a_key, b_key], lifetime)
            .await
            .is_err()
    );
    let a_grant = g::DatasetGrant::open(pool.clone(), scope, &[a_key], lifetime)
        .await
        .unwrap();
    let b_grant = g::DatasetGrant::open(pool.clone(), scope, &[b_key], lifetime)
        .await
        .unwrap();
    let a_session = hub.connect(a_grant.clone()).unwrap();
    let pending = hub.connect(a_grant.clone()).unwrap();
    let b_session = hub.connect(b_grant.clone()).unwrap();
    let mux_grant = g::DatasetGrant::multiplex(&[a_grant.clone(), b_grant], lifetime).unwrap();
    let mux = hub.connect(mux_grant.clone()).unwrap();
    let initial_in_flight = hub.connect(mux_grant.clone()).unwrap();
    let subscribe = |key: g::Key| g::wire::Command {
        version: g::VERSION,
        revision: 1,
        selectors: vec![key.selector()],
        ..Default::default()
    };
    for (session, key) in [(&a_session, a_key), (&pending, a_key), (&b_session, b_key)] {
        session.subscribe(subscribe(key)).unwrap();
    }
    assert_eq!(
        mux.subscribe(subscribe(a_key)),
        Err(g::StatusCode::Unsupported)
    );
    let mut reference = g::client::Reference::default();
    let command = reference.command([a_key, b_key]).unwrap();
    mux.subscribe(mux.decode(&command).unwrap()).unwrap();
    initial_in_flight
        .subscribe(initial_in_flight.decode(&command).unwrap())
        .unwrap();
    let mut delayed_snapshot = initial_in_flight.poll(true).unwrap();
    assert_eq!(delayed_snapshot.envelope.dictionary.len(), 2);
    let mut first = mux.poll(true).unwrap();
    reference
        .apply(&mux.seal(&mut first).unwrap().unwrap())
        .unwrap();
    assert_eq!(a_session.poll(true).unwrap().envelope.kind, g::INITIAL);
    assert_eq!(b_session.poll(true).unwrap().envelope.kind, g::INITIAL);
    let send = |binding| {
        hub.publish(
            g::Update::Status {
                binding,
                field: g::Field::Quote,
                reason: g::StatusCode::UpstreamReset,
            },
            None,
        )
        .unwrap()
    };
    send(a);
    send(b);
    let mut delayed_delta = mux.poll(true).unwrap();
    assert_eq!(delayed_delta.envelope.records.len(), 2);
    sqlx::query("UPDATE source.dataset_permission SET recorded_during=tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
        WHERE dataset_id=$1 AND scope_code=$2 AND use_code='display' AND upper_inf(recorded_during)")
        .bind(xa).bind(scope).execute(&mut *admin).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while a_session.allowed() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(hub.connect(a_grant.clone()).is_err());
    assert!(pending.subscribe(subscribe(a_key)).is_err());
    for session in [&a_session, &pending] {
        let envelope = session.poll(true).unwrap().envelope;
        assert_eq!(
            (envelope.kind, envelope.reason),
            (g::RESYNC, g::StatusCode::EntitlementEnded as u32)
        );
        assert!(envelope.dictionary.is_empty() && envelope.records.is_empty());
    }
    assert!(b_session.allowed());
    assert_eq!(b_session.poll(true).unwrap().envelope.kind, g::UPDATES);
    let safe = initial_in_flight
        .seal(&mut delayed_snapshot)
        .unwrap()
        .unwrap();
    let initial = g::wire::Envelope::decode(safe).unwrap();
    assert_eq!(initial.withheld, [a_key.selector()]);
    assert_eq!(initial.dictionary.len(), 1);
    assert_eq!(initial.dictionary[0].selector, Some(b_key.selector()));
    assert!(
        initial
            .records
            .iter()
            .all(|record| g::wire::Record::decode(record.clone()).unwrap().key == 2)
    );
    let safe = mux.seal(&mut delayed_delta).unwrap().unwrap();
    reference.apply(&safe).unwrap();
    let delta = g::wire::Envelope::decode(safe).unwrap();
    assert_eq!(delta.withdrawals, [1]);
    assert_eq!(delta.records.len(), 1);
    assert_eq!(
        g::wire::Record::decode(delta.records[0].clone())
            .unwrap()
            .key,
        2
    );
    let new_session = hub.connect(mux_grant).unwrap();
    new_session
        .subscribe(new_session.decode(&command).unwrap())
        .unwrap();
    let late = new_session.poll(true).unwrap().envelope;
    assert_eq!(late.withheld, [a_key.selector()]);
    assert_eq!(late.dictionary[0].selector, Some(b_key.selector()));
    hub.publish(
        g::Update::Status {
            binding: b,
            field: g::Field::Quote,
            reason: g::StatusCode::UpstreamGap,
        },
        None,
    )
    .unwrap();
    let mut still_live = mux.poll(true).unwrap();
    assert_eq!(still_live.envelope.sequence, 2);
    assert!(still_live.envelope.withdrawals.is_empty());
    reference
        .apply(&mux.seal(&mut still_live).unwrap().unwrap())
        .unwrap();
    assert!(
        g::DatasetGrant::open(pool.clone(), scope, &[a_key], lifetime)
            .await
            .is_err()
    );
    sqlx::query("INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        VALUES($1,'display',$2,'allow','synthetic restored live fence','[2000-01-01 UTC,)')")
        .bind(xa).bind(scope).execute(&mut *admin).await.unwrap();
    let restored = g::DatasetGrant::open(pool.clone(), scope, &[a_key], lifetime)
        .await
        .unwrap();
    assert!(hub.connect(a_grant).is_err());
    let restored = hub.connect(restored.clone()).unwrap();
    restored.subscribe(subscribe(a_key)).unwrap();
    assert_eq!(restored.poll(true).unwrap().envelope.kind, g::INITIAL);
    pool.close().await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while restored.allowed() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(restored.poll(true).unwrap().envelope.kind, g::RESYNC);
    println!(
        "PASS database dataset permission fencing purges unsent snapshots and updates and preserves separately granted subscriptions"
    );
    println!(
        "PASS multiplexed entitlement withdrawal redacts prepared snapshots and updates and preserves same-connection delivery sequence"
    );
    let wire_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap();
    let mut app = role(options, "parity_test_app").await;
    let wire_store = std::sync::Arc::new(CatalogStore::new(Limits::default(), vec![]));
    wire_store.refresh(&mut app).await.unwrap();
    let wire_generation = wire_store.acquire_fresh(lifetime).unwrap().generation();
    a.catalog_generation = wire_generation;
    b.catalog_generation = wire_generation;
    wire_subscription_revocation(admin, wire_pool, scope, wire_store, a, b).await;
}

async fn wire_subscription_revocation(
    admin: &mut PgConnection,
    pool: sqlx::PgPool,
    scope: &str,
    store: std::sync::Arc<CatalogStore>,
    a: parity_db::market_data::Binding,
    b: parity_db::market_data::Binding,
) {
    use parity_db::{gateway as g, market_data as m};
    use prost::Message;
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
    use std::sync::Arc;
    use tokio::{net::TcpListener, sync::watch, time::timeout};
    let lifetime = Duration::from_secs(30);
    let bound = Duration::from_secs(3);
    let keys = [
        g::Key::new(a, g::Field::Quote),
        g::Key::new(b, g::Field::Quote),
    ];
    let hub = g::Hub::new(
        g::Directory::from_catalog(
            store,
            lifetime,
            [(a, g::Field::Quote, None), (b, g::Field::Quote, None)],
        )
        .unwrap(),
        g::Limits::default(),
    )
    .unwrap();
    let quote = |binding: m::Binding, price| {
        g::Update::Quote(
            binding,
            m::Quote {
                source: binding.source,
                instrument: binding.instrument,
                listing: binding.listing,
                catalog_version: binding.catalog_version,
                precision: binding.precision,
                trading_date: None,
                session: None,
                last_price: Some(price),
                last_price_fresh: true,
                bid: None,
                ask: None,
                best_fresh: false,
                volume: Some(0),
                statistics: m::SessionStats::default(),
                status: None,
                times: None,
                applied: None,
                freshness: m::Freshness::Current,
                book_synchronized: false,
            },
        )
    };
    hub.publish(quote(a, 12505), None).unwrap();
    hub.publish(quote(b, 12605), None).unwrap();
    let a_hold = g::DatasetGrant::open(pool.clone(), scope, &keys[..1], lifetime)
        .await
        .unwrap();
    let a_probe = hub.connect(a_hold.clone()).unwrap();
    let b_hold = g::DatasetGrant::open(pool.clone(), scope, &keys[1..], lifetime)
        .await
        .unwrap();
    let combined = g::DatasetGrant::multiplex(&[a_hold.clone(), b_hold.clone()], lifetime).unwrap();
    let native = std::env::var("PARITY_MULTIPLEX_ANDROID").ok();
    let (tls, trust) = if native.is_some() {
        let ca = std::path::PathBuf::from(std::env::var_os("PARITY_MULTIPLEX_CA").unwrap());
        let leaf = std::path::PathBuf::from(std::env::var_os("PARITY_MULTIPLEX_LEAF").unwrap());
        (
            g::transport::server_tls(&leaf, &leaf.with_extension("key")).unwrap(),
            g::transport::client_tls(&ca).unwrap(),
        )
    } else {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let trust = g::transport::trust(vec![cert.cert.der().clone()]).unwrap();
        let tls = g::transport::configure_server(
            vec![cert.cert.der().clone()],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der())),
        )
        .unwrap();
        (tls, trust)
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopping) = watch::channel(false);
    let metrics = Arc::new(g::transport::SocketMetrics::default());
    let server = g::transport::Server {
        hub: hub.clone(),
        grant: combined,
        tls,
        limits: g::transport::SocketLimits::default(),
        metrics: Arc::clone(&metrics),
    };
    let task = tokio::spawn(server.serve(listener, stopping));
    let mut dial = g::transport::Dial::connect(addr, "localhost", trust.clone(), bound)
        .await
        .unwrap();
    let mut reference = g::client::Reference::default();
    let command = reference.command(keys).unwrap();
    dial.send(command.clone()).await.unwrap();
    let initial = timeout(bound, dial.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reference.apply(&initial).unwrap(), g::INITIAL);
    let frame = g::wire::Envelope::decode(initial.clone()).unwrap();
    assert_eq!(frame.dictionary.len(), 2);
    let a_slot = frame
        .dictionary
        .iter()
        .find(|row| row.selector.as_ref() == Some(&keys[0].selector()))
        .unwrap()
        .key;
    let b_slot = frame
        .dictionary
        .iter()
        .find(|row| row.selector.as_ref() == Some(&keys[1].selector()))
        .unwrap()
        .key;
    let android = if let Some(serial) = native {
        let argument = hex::encode(&initial);
        let task = tokio::task::spawn_blocking(move || {
            run_multiplex_android(&serial, addr.port(), &argument)
        });
        timeout(Duration::from_secs(18), async {
            while metrics.report().frames < 2 && !task.is_finished() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            metrics.report().frames >= 2,
            "Android did not open the native socket: {:?}",
            task.await
        );
        Some(task)
    } else {
        None
    };
    let revoke=sqlx::query("UPDATE source.dataset_permission SET recorded_during=tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
        WHERE dataset_id=$1 AND scope_code=$2 AND use_code='display' AND upper_inf(recorded_during)")
        .bind(a.source.dataset).bind(scope).execute(&mut *admin);
    let race = async {
        // These records may be sent while their lease is still valid. Once it
        // is observed revoked, no later frame may include the restricted slot.
        for binding in [a, b] {
            hub.publish(
                g::Update::Status {
                    binding,
                    field: g::Field::Quote,
                    reason: g::StatusCode::UpstreamGap,
                },
                None,
            )
            .unwrap();
        }
    };
    let (reverted, ()) = tokio::join!(revoke, race);
    assert_eq!(reverted.unwrap().rows_affected(), 1);
    let mut wire_frames = vec![initial];
    timeout(bound, async {
        loop {
            let bytes = dial.receive().await.unwrap().unwrap();
            let frame = g::wire::Envelope::decode(bytes.clone()).unwrap();
            assert_eq!(reference.apply(&bytes).unwrap(), g::UPDATES);
            wire_frames.push(bytes);
            if frame.withdrawals == [a_slot] {
                assert!(
                    frame
                        .records
                        .iter()
                        .all(|row| g::wire::Record::decode(row.clone()).unwrap().key != a_slot)
                );
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(!a_probe.allowed());
    assert!(hub.connect(a_hold.clone()).is_err());
    hub.publish(quote(a, 12510), None).unwrap();
    hub.publish(quote(b, 12610), None).unwrap();
    let bytes = timeout(bound, dial.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let after = g::wire::Envelope::decode(bytes.clone()).unwrap();
    assert_eq!(reference.apply(&bytes).unwrap(), g::UPDATES);
    assert!(after.withdrawals.is_empty());
    assert_eq!(after.records.len(), 1);
    assert_eq!(
        g::wire::Record::decode(after.records[0].clone())
            .unwrap()
            .key,
        b_slot
    );
    assert_eq!(reference.quotes[&b_slot].last, Some(12610));
    if let Some(android) = android {
        let output = timeout(Duration::from_secs(12), android)
            .await
            .unwrap()
            .unwrap();
        assert!(
            output.contains("PARITY_NATIVE_MULTIPLEX_VERIFIED") && output.contains("OK (1 test)"),
            "{output}"
        );
        println!("PASS native Android consumed selective revocation on the same TLS WebSocket");
    }
    wire_frames.push(bytes);
    if let Some(directory) = std::env::var_os("PARITY_MULTIPLEX_EVIDENCE") {
        let directory = std::path::PathBuf::from(directory);
        let sample = wire_frames
            .iter()
            .map(hex::encode)
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(directory.join("multiplex-wire.txt"), sample).unwrap();
    }
    sqlx::query("INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        VALUES($1,'display',$2,'allow','synthetic WSS restored','[2000-01-01 UTC,)')")
        .bind(a.source.dataset).bind(scope).execute(admin).await.unwrap();
    let mut stale = g::transport::Dial::connect(addr, "localhost", trust, bound)
        .await
        .unwrap();
    stale.send(command.clone()).await.unwrap();
    let late = timeout(bound, stale.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let late = g::wire::Envelope::decode(late).unwrap();
    assert_eq!(late.withheld, [keys[0].selector()]);
    let fresh = g::DatasetGrant::open(pool, scope, &keys[..1], lifetime)
        .await
        .unwrap();
    let fresh = g::DatasetGrant::multiplex(&[fresh, b_hold], lifetime).unwrap();
    let fresh = hub.connect(fresh).unwrap();
    fresh.subscribe(fresh.decode(&command).unwrap()).unwrap();
    assert_eq!(fresh.poll(true).unwrap().envelope.dictionary.len(), 2);
    stale.close().await;
    dial.close().await;
    stop.send(true).unwrap();
    timeout(bound, task).await.unwrap().unwrap().unwrap();
    println!(
        "PASS integrated PostgreSQL-backed TLS WebSocket retains authorized traffic and rejects stale multiplexed grants"
    );
}

fn run_multiplex_android(serial: &str, port: u16, argument: &str) -> String {
    use std::process::Command;
    let adb = |arguments: &[&str]| {
        Command::new("adb")
            .args(["-s", serial])
            .args(arguments)
            .output()
            .expect("run fixture ADB")
    };
    assert!(
        adb(&["reverse", "tcp:8790", &format!("tcp:{port}")])
            .status
            .success(),
        "register the native fixture's loopback reverse route"
    );
    let output = adb(&[
        "shell",
        "am",
        "instrument",
        "--user",
        "0",
        "-w",
        "-r",
        "-e",
        "class",
        "dev.parity.mobile.MarketSocketIntegrationTest",
        "-e",
        "multiplex_snapshot",
        argument,
        "dev.parity.mobile.development.debug.test/androidx.test.runner.AndroidJUnitRunner",
    ]);
    let _ = adb(&["reverse", "--remove", "tcp:8790"]);
    let report = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    if let Some(directory) = std::env::var_os("PARITY_MULTIPLEX_EVIDENCE") {
        std::fs::write(
            std::path::PathBuf::from(directory).join("multiplex-native-android.txt"),
            &report,
        )
        .unwrap();
    }
    report
}

async fn ipo_evidence(admin: &mut PgConnection, dataset: Uuid, revision: &str, day: u8) -> Uuid {
    sqlx::query_scalar("WITH a AS (
        INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at,source_published_at)
        VALUES($1,'ipo-reviewed-v1',sha256(convert_to($2,'UTF8')),$2,'test:synthetic',1,clock_timestamp(),$3) RETURNING id
    ) INSERT INTO source.evidence(artifact_id,locator,basis) SELECT id,'reviewed synthetic notice','observed' FROM a RETURNING id")
        .bind(dataset).bind(revision).bind(at(day).to_utc()).fetch_one(admin).await.unwrap()
}

async fn verified_ipos(admin: &mut PgConnection, writer: &mut PgConnection) {
    let datasets: Vec<(String, Uuid)> = sqlx::query_as(
        "INSERT INTO source.dataset(provider_id,code,description)
         SELECT id,k,'Synthetic IPO notices' FROM source.provider,unnest(ARRAY['ipo-offers','ipo-admissions']) k
         WHERE code='fixture-nse' RETURNING code::text,id",
    ).fetch_all(&mut *admin).await.unwrap();
    for (_, id) in &datasets {
        sqlx::query("INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
            SELECT $1,u,'internal','allow','synthetic-only','[2000-01-01 UTC,)' FROM unnest(ARRAY['ingest','retain','publish']) u")
            .bind(id).execute(&mut *admin).await.unwrap();
    }
    let dataset = |code: &str| datasets.iter().find(|(name, _)| name == code).unwrap().1;
    let (offers, admissions) = (dataset("ipo-offers"), dataset("ipo-admissions"));
    let (issuer, instrument, listing): (Uuid, Uuid, Uuid) = sqlx::query_as(
        "SELECT u.issuer_id,l.instrument_id,l.id FROM instrument.listing l
         JOIN instrument.issued_security u USING(instrument_id)
         JOIN reference.segment s ON s.id=l.segment_id JOIN reference.venue v ON v.id=s.venue_id
         JOIN instrument.isin_identity i USING(instrument_id) WHERE v.code='FIXTURE-XA' AND i.isin='XS0000000009'",
    ).fetch_one(&mut *admin).await.unwrap();
    let currency: Uuid =
        sqlx::query_scalar("INSERT INTO reference.currency(code,name,minor_unit) VALUES('XTS','Test unit',2) RETURNING id")
            .fetch_one(&mut *admin)
            .await
            .unwrap();
    let mut offer = serde_json::json!({"kind":"offer","evidence":ipo_evidence(admin,offers,"corrected",14).await,
        "issue_key":"fixture-offer","issuer":issuer,"effective_at":at(7),"name":"Synthetic IPO",
        "status":"open","opens_on":"2024-01-07","closes_on":"2024-01-12",
        "price":{"currency":currency,"minimum":"123.45001","maximum":"125.99001"},"lot":32});
    let submit = |value: &serde_json::Value| serde_json::from_value(value.clone()).unwrap();
    assert!(catalog_ipo::publish(writer, &submit(&offer)).await.is_err());
    let first = catalog_ipo::publish(admin, &submit(&offer)).await.unwrap();
    let repeat = catalog_ipo::publish(admin, &submit(&offer)).await.unwrap();
    assert_eq!(
        (repeat.issue, repeat.version, repeat.replayed),
        (first.issue, first.version, true)
    );
    assert_ne!(first.issue, instrument);
    assert_ne!(first.issue, listing);
    offer["lot"] = 64.into();
    assert!(catalog_ipo::publish(admin, &submit(&offer)).await.is_err());
    offer["evidence"] = serde_json::json!(ipo_evidence(admin, offers, "original", 13).await);
    offer["price"]["minimum"] = "123.4e0".into();
    assert!(catalog_ipo::publish(admin, &submit(&offer)).await.is_err());
    offer["price"]["minimum"] = "123.45000".into();
    assert_eq!(
        catalog_ipo::publish(admin, &submit(&offer))
            .await
            .unwrap()
            .issue,
        first.issue
    );
    let exact: Vec<(String, i64)> = sqlx::query_as(
        "SELECT min_price::text,lot FROM instrument.ipo_offer
        WHERE issue_id=$1 ORDER BY source_published_at DESC",
    )
    .bind(first.issue)
    .fetch_all(&mut *admin)
    .await
    .unwrap();
    assert_eq!(
        exact,
        [("123.45001".to_owned(), 32), ("123.45000".to_owned(), 64)]
    );
    let before_conflict: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(&mut *admin)
        .await
        .unwrap();
    let conflict = ipo_evidence(admin, offers, "conflicting-edition", 14).await;
    offer["evidence"] = serde_json::json!(conflict);
    assert!(catalog_ipo::publish(admin, &submit(&offer)).await.is_err());
    let after_conflict: (i64, i64) = sqlx::query_as("SELECT ops.catalog_version(),
        (SELECT count(*) FROM ops.ingestion_run r JOIN source.evidence e USING(artifact_id) WHERE e.id=$1)")
        .bind(conflict).fetch_one(&mut *admin).await.unwrap();
    assert_eq!(after_conflict, (before_conflict, 0));
    let correction = serde_json::json!({"kind":"offer","evidence":ipo_evidence(admin,offers,"postponed",15).await,
        "issue_key":"fixture-offer","issuer":issuer,"effective_at":at(8),"name":"Synthetic IPO","status":"postponed"});
    assert_eq!(
        catalog_ipo::publish(admin, &submit(&correction))
            .await
            .unwrap()
            .issue,
        first.issue
    );
    let mut conflicting_issuer = correction.clone();
    conflicting_issuer["issuer"] = serde_json::json!(Uuid::nil());
    assert!(
        catalog_ipo::publish(admin, &submit(&conflicting_issuer))
            .await
            .is_err()
    );
    for (day, status) in [(9, "cancelled"), (10, "withdrawn")] {
        let mut change = correction.clone();
        change["effective_at"] = serde_json::json!(at(day));
        change["evidence"] = serde_json::json!(ipo_evidence(admin, offers, status, day + 8).await);
        change["status"] = status.into();
        assert_eq!(
            catalog_ipo::publish(admin, &submit(&change))
                .await
                .unwrap()
                .issue,
            first.issue
        );
    }
    let statuses: Vec<String> = sqlx::query_scalar(
        "SELECT status FROM instrument.ipo_offer
        WHERE issue_id=$1 ORDER BY effective_at,source_published_at",
    )
    .bind(first.issue)
    .fetch_all(&mut *admin)
    .await
    .unwrap();
    assert_eq!(
        statuses,
        ["open", "open", "postponed", "cancelled", "withdrawn"]
    );
    let mut admission = serde_json::json!({"kind":"admission","evidence":ipo_evidence(admin,admissions,"first-admission",16).await,
        "issue":first.issue,"listing":Uuid::nil(),"admitted_on":"2024-01-12"});
    assert!(
        catalog_ipo::publish(admin, &submit(&admission))
            .await
            .is_err()
    );
    admission["listing"] = serde_json::json!(listing);
    catalog_ipo::publish(admin, &submit(&admission))
        .await
        .unwrap();
    assert!(
        catalog_ipo::publish(admin, &submit(&admission))
            .await
            .unwrap()
            .replayed
    );
    let edges: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT instrument_id,listing_id FROM instrument.ipo_admission WHERE issue_id=$1",
    )
    .bind(first.issue)
    .fetch_all(admin)
    .await
    .unwrap();
    assert_eq!(edges, [(instrument, listing)]);
    println!(
        "PASS reviewed IPO editions preserve exact prices, late corrections, identity, admission and atomic replay"
    );
}

async fn verified_corporate_actions(
    admin: &mut PgConnection,
    writer: &mut PgConnection,
    path: &std::path::Path,
) {
    let extra = request(writer, path, Source::FixtureNse, "action-equities", 9,
        "FIXPREF,P1,XS0000000025,Preferred,active\nFIXPAID,E1,XS0000000033,Partly paid,active\n000LATER,EQ,XS0000000116,Successor,active\n").await;
    let imported = catalog_sync::run(writer, &extra, &snapshot(&extra, SnapshotKind::Incremental))
        .await
        .unwrap();
    assert_eq!(imported.summary.accepted, 3);
    let ids: std::collections::HashMap<String, Uuid> = sqlx::query_as::<_, (String, Uuid)>(
        "SELECT isin,instrument_id FROM instrument.isin_identity",
    )
    .fetch_all(&mut *admin)
    .await
    .unwrap()
    .into_iter()
    .collect();
    let original = ids["XS0000000009"];
    let original_listings: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM instrument.listing WHERE instrument_id=$1 ORDER BY id")
            .bind(original)
            .fetch_all(&mut *admin)
            .await
            .unwrap();
    let dataset: Uuid = sqlx::query_scalar("INSERT INTO source.dataset(provider_id,code,description)
        SELECT id,'corporate-actions','Synthetic reviewed actions' FROM source.provider WHERE code='fixture-nse' RETURNING id")
        .fetch_one(&mut *admin).await.unwrap();
    sqlx::query("INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        SELECT $1,u,'internal','allow','synthetic-only','[2000-01-01 UTC,)' FROM unnest(ARRAY['ingest','retain','publish']) u")
        .bind(dataset).execute(&mut *admin).await.unwrap();
    let new_isin = isin(47);
    assert!(!ids.contains_key(&new_isin));
    let mut split = Action {
        evidence: action_evidence(admin, dataset, "split").await,
        predecessor: original,
        old_isin: "XS0000000009".into(),
        kind: "split".into(),
        effective_at: at(10).to_utc(),
        successors: vec![Successor {
            instrument: original,
            isin: new_isin.clone(),
        }],
    };
    assert!(catalog_actions::publish(writer, &split).await.is_err());
    split.successors[0].isin = "XS0000000017".into();
    assert!(catalog_actions::publish(admin, &split).await.is_err());
    split.successors[0].isin = new_isin.clone();
    let split_receipt = catalog_actions::publish(admin, &split).await.unwrap();
    assert_eq!(split_receipt.edges, 1);
    assert!(!split_receipt.replayed);
    assert!(
        catalog_actions::publish(admin, &split)
            .await
            .unwrap()
            .replayed
    );
    split.effective_at = at(11).to_utc();
    assert!(catalog_actions::publish(admin, &split).await.is_err());
    for (day, expected_isin) in [(9, "XS0000000009"), (10, new_isin.as_str())] {
        let selected: String = sqlx::query_scalar("SELECT value FROM instrument.identifier_assignment
            WHERE instrument_id=$1 AND standard='isin' AND upper_inf(recorded_during) AND effective_during @> $2")
            .bind(original).bind(at(day).to_utc()).fetch_one(&mut *admin).await.unwrap();
        assert_eq!(selected, expected_isin);
    }
    let original_bound: Uuid = sqlx::query_scalar(
        "SELECT instrument_id FROM instrument.isin_identity WHERE isin='XS0000000009'",
    )
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    assert_eq!(original_bound, original);

    for (kind, predecessor, successors) in [
        ("merger", "XS0000000025", vec!["XS0000000116"]),
        (
            "demerger",
            "XS0000000033",
            vec!["XS0000000116", "XS0000000017"],
        ),
    ] {
        let mut action = Action {
            evidence: action_evidence(admin, dataset, kind).await,
            predecessor: ids[predecessor],
            old_isin: predecessor.into(),
            kind: kind.into(),
            effective_at: at(12).to_utc(),
            successors: successors
                .iter()
                .map(|isin| Successor {
                    instrument: ids[*isin],
                    isin: (*isin).into(),
                })
                .collect(),
        };
        let result = catalog_actions::publish(admin, &action).await.unwrap();
        assert_eq!(result.edges, successors.len() as i64);
        action.successors.reverse();
        assert!(
            catalog_actions::publish(admin, &action)
                .await
                .unwrap()
                .replayed
        );
        let rows: Vec<(Uuid, Uuid, String)> = sqlx::query_as("SELECT predecessor,successor,successor_isin
            FROM instrument.equity_corporate_action WHERE publication_version=$1 ORDER BY successor_isin")
            .bind(result.version).fetch_all(&mut *admin).await.unwrap();
        let mut expected: Vec<_> = successors
            .iter()
            .map(|isin| (ids[predecessor], ids[*isin], (*isin).to_owned()))
            .collect();
        expected.sort_by(|a, b| a.2.cmp(&b.2));
        assert_eq!(rows, expected);
        assert!(rows.iter().all(|(old, new, _)| old != new));
    }
    let after: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM instrument.listing WHERE instrument_id=$1 ORDER BY id")
            .bind(original)
            .fetch_all(&mut *admin)
            .await
            .unwrap();
    assert_eq!(original_listings, after);
    assert_eq!(after.len(), 2);
    println!(
        "PASS reviewed stock split changes ISIN without changing its UUID, while merger and demerger preserve distinct successors"
    );
    verified_identity_review(admin, writer, original, ids["XS0000000116"]).await;
}

async fn verified_identity_review(
    admin: &mut PgConnection,
    writer: &mut PgConnection,
    original: Uuid,
    other: Uuid,
) {
    let dataset: Uuid = sqlx::query_scalar("INSERT INTO source.dataset(provider_id,code,description)
        SELECT id,'identity-corrections','Synthetic identity review' FROM source.provider WHERE code='fixture-nse' RETURNING id")
        .fetch_one(&mut *admin).await.unwrap();
    sqlx::query("INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        SELECT $1,u,'internal','allow','synthetic-only','[2000-01-01 UTC,)' FROM unnest(ARRAY['ingest','retain','publish']) u")
        .bind(dataset).execute(&mut *admin).await.unwrap();
    let evidence = action_evidence(admin, dataset, "identity-quarantine").await;
    let clearance = action_evidence(admin, dataset, "identity-release").await;
    let case = Uuid::new_v4();
    let manifest = |evidence, decision, affected| {
        serde_json::from_value(serde_json::json!({
            "case_id":case,"evidence":evidence,"affected":affected,"decision":decision,
            "reason":"Independent synthetic reconciliation", "effective_at":at(10)
        }))
        .unwrap()
    };
    assert!(
        catalog_identity_review::publish(
            writer,
            manifest(evidence, "quarantine", vec![original, other])
        )
        .await
        .is_err()
    );
    let receipt = catalog_identity_review::publish(
        admin,
        manifest(evidence, "quarantine", vec![original, other]),
    )
    .await
    .unwrap();
    assert!(!receipt.replayed);
    assert!(
        catalog_identity_review::publish(
            admin,
            manifest(evidence, "quarantine", vec![other, original])
        )
        .await
        .unwrap()
        .replayed
    );
    assert!(
        catalog_identity_review::publish(admin, manifest(clearance, "release", vec![other]))
            .await
            .is_err()
    );
    let holdings: (bool, bool, i64) = sqlx::query_as(
        "SELECT instrument.identity_quarantined($1),instrument.identity_quarantined($2),
        (SELECT count(*) FROM instrument.listing WHERE instrument_id=$1)",
    )
    .bind(original)
    .bind(other)
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    assert_eq!(holdings, (true, true, 2));
    let receipt = catalog_identity_review::publish(
        admin,
        manifest(clearance, "release", vec![other, original]),
    )
    .await
    .unwrap();
    assert!(!receipt.replayed);
    let after: (bool, bool, i64) = sqlx::query_as(
        "SELECT instrument.identity_quarantined($1),instrument.identity_quarantined($2),
        (SELECT count(*) FROM instrument.identity_review WHERE case_id=$3 AND actor=session_user)",
    )
    .bind(original)
    .bind(other)
    .bind(case)
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    assert_eq!(after, (false, false, 4));
    println!(
        "PASS audited identity quarantine, symmetric release, atomic state and exact replay preserve original listing references"
    );
    let (old, replacement): (Uuid,Uuid) = sqlx::query_as("SELECT l.id,n.id FROM instrument.listing l
        JOIN instrument.listing n ON n.segment_id=l.segment_id AND n.instrument_id=$2 WHERE l.instrument_id=$1")
        .bind(original).bind(other).fetch_one(&mut *admin).await.unwrap();
    let action = action_evidence(admin, dataset, "listing-correction").await;
    let correction = |old, replacement| {
        serde_json::from_value(serde_json::json!({"case_id":case,"evidence":action,
        "old_listing":old,"replacement_listing":replacement,"effective_at":at(11)}))
        .unwrap()
    };
    assert!(
        catalog_identity_review::correct_listing(admin, correction(old, replacement))
            .await
            .is_err()
    );
    let hold = action_evidence(admin, dataset, "reopened-listing").await;
    catalog_identity_review::publish(admin, manifest(hold, "quarantine", vec![original, other]))
        .await
        .unwrap();
    assert!(
        catalog_identity_review::correct_listing(writer, correction(old, replacement))
            .await
            .is_err()
    );
    let changed = catalog_identity_review::correct_listing(admin, correction(old, replacement))
        .await
        .unwrap();
    assert!(!changed.replayed);
    let replayed = catalog_identity_review::correct_listing(admin, correction(old, replacement))
        .await
        .unwrap();
    assert!(replayed.replayed && replayed.publication_version == changed.publication_version);
    assert!(
        catalog_identity_review::correct_listing(admin, correction(replacement, old))
            .await
            .is_err()
    );
    let wrong_proof: Uuid = sqlx::query_scalar("INSERT INTO source.evidence(artifact_id,locator,basis)
        SELECT artifact_id,'same artifact different locator','observed' FROM source.evidence WHERE id=$1 RETURNING id")
        .bind(action).fetch_one(&mut *admin).await.unwrap();
    assert!(
        catalog_identity_review::publish(
            admin,
            manifest(wrong_proof, "release", vec![original, other])
        )
        .await
        .is_err()
    );
    let independent = action_evidence(admin, dataset, "independent-listing-clearance").await;
    assert!(
        catalog_identity_review::publish(
            admin,
            manifest(independent, "release", vec![original, other])
        )
        .await
        .is_err()
    );
    let release = serde_json::from_value(
        serde_json::json!({"case_id":case,"evidence":independent,"affected":[original,other],
        "decision":"release","reason":"Independent listing validation","effective_at":at(12)}),
    )
    .unwrap();
    catalog_identity_review::publish(admin, release)
        .await
        .unwrap();
    let resolved: (Uuid,Uuid,bool,bool,bool,bool) = sqlx::query_as("SELECT o.instrument_id,n.instrument_id,
        instrument.listing_identity_superseded(o.id),instrument.listing_identity_superseded(n.id),
        instrument.identity_quarantined(o.instrument_id),instrument.identity_quarantined(n.instrument_id)
        FROM instrument.listing o JOIN instrument.listing n ON n.id=$2 WHERE o.id=$1")
        .bind(old).bind(replacement).fetch_one(&mut *admin).await.unwrap();
    assert_eq!(resolved, (original, other, true, false, false, false));
    println!(
        "PASS reviewed listing correction preserves both UUIDs and separately fences superseded execution after clearance"
    );
    use catalog_identity_review::security;
    let sme: Uuid = sqlx::query_scalar(
        "SELECT instrument_id FROM instrument.isin_identity WHERE isin='XS0000000017'",
    )
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    let case = Uuid::new_v4();
    let review = |proof, decision, day| {
        serde_json::from_value(serde_json::json!({"case_id":case,"evidence":proof,
        "affected":[original,other,sme],"decision":decision,"reason":"Independent corrected identity review","effective_at":at(day)})).unwrap()
    };
    let proof = action_evidence(admin, dataset, "security-quarantine").await;
    catalog_identity_review::publish(admin, review(proof, "quarantine", 13))
        .await
        .unwrap();
    let statement = |evidence, day, operation| {
        serde_json::from_value(serde_json::json!({"case":case,"evidence":evidence,
        "operation":operation,"effective_at":at(day)}))
        .unwrap()
    };
    let split = |targets| serde_json::json!({"kind":"split","original":original,"targets":targets});
    let evidence = action_evidence(admin, dataset, "security-split").await;
    assert!(
        security::publish(writer, statement(evidence, 14, split(vec![sme, other])))
            .await
            .is_err()
    );
    assert!(
        security::publish(
            admin,
            statement(evidence, 14, split(vec![sme, Uuid::nil()]))
        )
        .await
        .is_err()
    );
    let split_version = security::publish(admin, statement(evidence, 14, split(vec![sme, other])))
        .await
        .unwrap()
        .publication_version;
    assert!(
        security::publish(admin, statement(evidence, 14, split(vec![other, sme])))
            .await
            .unwrap()
            .replayed
    );
    let different_ss: Vec<Uuid> = sqlx::query_scalar(
        "SELECT target FROM instrument.security_identity_edge
        WHERE publication_version=$1 ORDER BY target",
    )
    .bind(split_version)
    .fetch_all(&mut *admin)
    .await
    .unwrap();
    let mut targets = vec![sme, other];
    targets.sort_unstable();
    assert_eq!(different_ss, targets);
    let fence = || {
        sqlx::query_scalar::<_, bool>("SELECT instrument.security_identity_superseded($1)")
            .bind(original)
    };
    assert!(fence().fetch_one(&mut *admin).await.unwrap());
    let release = action_evidence(admin, dataset, "independent-release-securities").await;
    catalog_identity_review::publish(admin, review(release, "release", 15))
        .await
        .unwrap();
    assert!(fence().fetch_one(&mut *admin).await.unwrap());
    let reversal = |publication| serde_json::json!({"kind":"reverse","publication":publication});
    let proof = action_evidence(admin, dataset, "reversed-security-split").await;
    assert!(
        security::publish(admin, statement(proof, 17, reversal(split_version)))
            .await
            .is_err()
    );
    let hold = action_evidence(admin, dataset, "reopen-security-case").await;
    catalog_identity_review::publish(admin, review(hold, "quarantine", 16))
        .await
        .unwrap();
    security::publish(admin, statement(proof, 17, reversal(split_version)))
        .await
        .unwrap();
    assert!(!fence().fetch_one(&mut *admin).await.unwrap());
    let historical: bool=sqlx::query_scalar("SELECT $1=ANY(ARRAY(SELECT instrument.active_security_identity_corrections($2,statement_timestamp())))")
        .bind(split_version).bind(at(16).to_utc()).fetch_one(&mut *admin).await.unwrap();
    assert!(historical);
    let merge =
        |originals| serde_json::json!({"kind":"merge","originals":originals,"target":original});
    let proof = action_evidence(admin, dataset, "security-merge").await;
    let version = security::publish(admin, statement(proof, 17, merge(vec![sme, other])))
        .await
        .unwrap()
        .publication_version;
    let fenced: (bool, bool, bool) = sqlx::query_as(
        "SELECT instrument.security_identity_superseded($1),
        instrument.security_identity_superseded($2),instrument.security_identity_superseded($3)",
    )
    .bind(sme)
    .bind(other)
    .bind(original)
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    assert_eq!(fenced, (true, true, false));
    let proof = action_evidence(admin, dataset, "reverse-security-merge").await;
    security::publish(admin, statement(proof, 18, reversal(version)))
        .await
        .unwrap();
    let (old_issuer, new_issuer): (Uuid, Uuid) = sqlx::query_as(
        "SELECT o.issuer_id,n.issuer_id FROM instrument.issued_security o
        CROSS JOIN instrument.issued_security n WHERE o.instrument_id=$1 AND n.instrument_id=$2",
    )
    .bind(original)
    .bind(sme)
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    let issuer = serde_json::json!({"kind":"issuer","associations":[{"instrument":original,"original":old_issuer,"target":new_issuer}]});
    let proof = action_evidence(admin, dataset, "reassociate-issuer").await;
    let edition = security::publish(admin, statement(proof, 18, issuer))
        .await
        .unwrap()
        .publication_version;
    let issuers: (Uuid, Uuid, Uuid) = sqlx::query_as(
        "SELECT u.issuer_id,
        instrument.security_issuer_at(u.instrument_id,$2,statement_timestamp()),
        instrument.security_issuer_at(u.instrument_id,$2,c.recorded_at-interval '1 microsecond')
        FROM instrument.issued_security u CROSS JOIN instrument.security_identity_correction c
        WHERE c.publication_version=$3 AND u.instrument_id=$1",
    )
    .bind(original)
    .bind(at(18).to_utc())
    .bind(edition)
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    assert_eq!(issuers, (old_issuer, new_issuer, old_issuer));
    let proof = action_evidence(admin, dataset, "reverse-issuer-approved").await;
    security::publish(admin, statement(proof, 19, reversal(edition)))
        .await
        .unwrap();
    let proof = action_evidence(admin, dataset, "security-case-validation").await;
    catalog_identity_review::publish(admin, review(proof, "release", 20))
        .await
        .unwrap();
    println!(
        "PASS audited security split, merge, reversal and recorded-as-of issuer correction retain original financial UUIDs"
    );
}

async fn action_evidence(admin: &mut PgConnection, dataset: Uuid, revision: &str) -> Uuid {
    sqlx::query_scalar("WITH a AS (
        INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
        VALUES($1,'synthetic-action-v1',sha256(convert_to($2,'UTF8')),$2,'test:synthetic',1,clock_timestamp()) RETURNING id
    ) INSERT INTO source.evidence(artifact_id,locator,basis) SELECT id,'reviewed synthetic notice','observed' FROM a RETURNING id")
        .bind(dataset).bind(revision).fetch_one(admin).await.unwrap()
}

async fn verified_series_continuity(
    admin: &mut PgConnection,
    writer: &mut PgConnection,
    path: &std::path::Path,
    dataset: Uuid,
) {
    let identity: (Uuid, Uuid) = sqlx::query_as(
        "SELECT l.instrument_id,l.id FROM instrument.listing l
        WHERE l.segment_id=md5('fixture-xa-cash')::uuid AND l.line_key='line-a'",
    )
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    catalog_sync::configure(
        admin,
        dataset,
        &Controls {
            enabled: true,
            suspended: false,
            minimum_full_rows: 1,
            maximum_drop_percent: 25,
            maximum_inactive_rows: 1,
        },
    )
    .await
    .unwrap();
    for (revision, day, data, amended_crosswalk, changed_symbols) in [
        (
            "series-be",
            5,
            "000ABC,BE,XS0000000009,Synthetic A,active\n",
            true,
            1,
        ),
        (
            "series-eq",
            6,
            "000ABC,EQ,XS0000000009,Synthetic A,active\n",
            false,
            1,
        ),
        (
            "series-suspended",
            7,
            "000ABC,EQ,XS0000000009,Synthetic A,suspended\n",
            false,
            0,
        ),
        (
            "series-resumed",
            8,
            "000ABC,EQ,XS0000000009,Synthetic A,active\n",
            false,
            0,
        ),
    ] {
        let row = request(writer, path, Source::FixtureNse, revision, day, data).await;
        if amended_crosswalk {
            std::fs::write(
                &row.crosswalk,
                CROSSWALK.replace("000ABC,BE,line-b", "000ABC,BE,line-a"),
            )
            .unwrap();
        }
        let result = catalog_sync::run(writer, &row, &snapshot(&row, SnapshotKind::Event))
            .await
            .unwrap()
            .summary;
        assert_eq!(result.outcome, "published", "{:?}", result.failure);
        assert_eq!(result.new_listings, 0);
        assert_eq!(result.changed_symbols, changed_symbols);
    }
    for (day, series, status) in [
        (4, "EQ", "active"),
        (5, "BE", "active"),
        (6, "EQ", "active"),
        (7, "EQ", "suspended"),
        (8, "EQ", "active"),
    ] {
        let actual: (Uuid, Uuid, String, String) = sqlx::query_as("SELECT a.instrument_id,a.listing_id,
            a.series_code::text,l.status FROM instrument.identifier_assignment a JOIN instrument.lifecycle l USING (listing_id)
            WHERE a.listing_id=$1 AND a.standard='symbol_series' AND a.value='000ABC'
              AND upper_inf(a.recorded_during) AND upper_inf(l.recorded_during)
              AND a.effective_during @> $2 AND l.effective_during @> $2")
            .bind(identity.1).bind(at(day).to_utc()).fetch_one(&mut *admin).await.unwrap();
        assert_eq!(
            actual,
            (identity.0, identity.1, series.into(), status.into())
        );
    }
    let eligibility: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM instrument.provider_availability WHERE listing_id=$1",
    )
    .bind(identity.1)
    .fetch_one(&mut *admin)
    .await
    .unwrap();
    assert_eq!(eligibility, 0);
    println!(
        "PASS witnessed EQ to BE to EQ continuity and suspension preserve the original listing without inferring eligibility"
    );
}

async fn verified_broker_retirement(
    db: &mut PgConnection,
    before: &[(String, Uuid, String, String)],
) {
    use sqlx::Connection;

    let mut tx = db.begin().await.unwrap();
    let listing: Uuid =
        sqlx::query_scalar("SELECT id FROM instrument.listing WHERE line_key='line-a'")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    let broker: Uuid = sqlx::query_scalar(
        "INSERT INTO source.provider(code,name) VALUES('fixture-broker','Synthetic broker') RETURNING id",
    ).fetch_one(&mut *tx).await.unwrap();
    let dataset: Uuid = sqlx::query_scalar(
        "INSERT INTO source.dataset(provider_id,code,description) VALUES($1,'instrument-master','Synthetic broker master') RETURNING id",
    ).bind(broker).fetch_one(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO instrument.identifier_namespace(authority_id,code,scope_kind,target_kind,standard,definition)
        SELECT $1, name, 'segment','listing','generic','Synthetic broker evidence'
        FROM unnest(ARRAY['upstox-instrument-key','independent-broker-key']) n(name)")
        .bind(broker).execute(&mut *tx).await.unwrap();
    let (first, run) = begin_broker_fixture(&mut tx, dataset, "initial").await;
    sqlx::query("WITH proof AS (
        INSERT INTO source.evidence(artifact_id,locator,basis) VALUES($1,'synthetic attached listing','observed') RETURNING id
      ) INSERT INTO instrument.identifier_assignment(namespace_id,scope_kind,target_kind,scope_venue_id,scope_segment_id,
        value,instrument_id,listing_id,listing_segment_id,evidence_id,effective_during)
      SELECT n.id,'segment','listing',s.venue_id,s.id,'NSE_EQ|XS0000000009',l.instrument_id,l.id,s.id,proof.id,tstzrange($4,NULL,'[)')
      FROM proof,instrument.listing l JOIN reference.segment s ON s.id=l.segment_id
        JOIN instrument.identifier_namespace n ON n.authority_id=$2 WHERE l.id=$3")
        .bind(first).bind(broker).bind(listing).bind(at(2).to_utc()).execute(&mut *tx).await.unwrap();
    sqlx::query("SELECT ops.finish_publication(2,'upstox-crosswalk','initial',NULL)")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let removal = |target: Uuid| serde_json::json!([{"key":"NSE_EQ|XS0000000009","listing":target,"source_locator":"synthetic notice row 1"}]);
    let mut tx = db.begin().await.unwrap();
    let (artifact, removal_run) = begin_broker_fixture(&mut tx, dataset, "removal").await;
    let retired = sqlx::query_as::<_, (i64, i64)>(include_str!("../../src/sql/upstox_retire.sql"))
        .bind(removal(Uuid::nil()))
        .bind(artifact)
        .bind(at(4).to_utc())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(retired, (0, 0));
    let retired = sqlx::query_as::<_, (i64, i64)>(include_str!("../../src/sql/upstox_retire.sql"))
        .bind(removal(listing))
        .bind(artifact)
        .bind(at(4).to_utc())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(retired, (1, 1));
    sqlx::query("SELECT ops.finish_publication(1,'upstox-crosswalk','confirmed-removal',$1)")
        .bind(run)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let actual: (i64, i64, i64, i64) = sqlx::query_as("SELECT
      count(*) FILTER (WHERE n.code='upstox-instrument-key' AND upper_inf(a.recorded_during) AND a.effective_during @> $1),
      count(*) FILTER (WHERE n.code='upstox-instrument-key' AND upper_inf(a.recorded_during) AND a.effective_during @> $2),
      count(*) FILTER (WHERE n.code='upstox-instrument-key' AND NOT upper_inf(a.recorded_during) AND upper_inf(a.effective_during)),
      count(*) FILTER (WHERE n.code='independent-broker-key' AND upper_inf(a.recorded_during) AND a.effective_during @> $2)
      FROM instrument.identifier_assignment a JOIN instrument.identifier_namespace n ON n.id=a.namespace_id
      WHERE n.authority_id=$3 AND a.listing_id=$4")
        .bind(at(3).to_utc()).bind(at(4).to_utc()).bind(broker).bind(listing).fetch_one(&mut *db).await.unwrap();
    assert_eq!(actual, (1, 0, 1, 1));
    let mut tx = db.begin().await.unwrap();
    let (artifact, restore_run) = begin_broker_fixture(&mut tx, dataset, "restored").await;
    let (venue, symbol, series): (String, String, String) = sqlx::query_as(
        "SELECT v.code::text,a.value,a.series_code::text FROM instrument.listing l
         JOIN reference.segment s ON s.id=l.segment_id JOIN reference.venue v ON v.id=s.venue_id
         JOIN instrument.identifier_assignment a ON a.listing_id=l.id AND a.standard='symbol_series'
         WHERE l.id=$1 AND upper_inf(a.recorded_during) AND a.effective_during @> $2",
    )
    .bind(listing)
    .bind(at(6).to_utc())
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let staged = serde_json::json!([{"key":"NSE_EQ|XS0000000009","exchange":venue,"symbol":symbol,
        "series":series,"isin":"XS0000000009","suspended":false,"overlap":false}]);
    let result: (i64, i64) = sqlx::query_as(include_str!("../../src/sql/upstox_attach.sql"))
        .bind(dataset)
        .bind(artifact)
        .bind(at(6).to_utc())
        .bind(staged)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(result, (1, 1));
    sqlx::query("SELECT ops.finish_publication(1,'upstox-crosswalk','restored',$1)")
        .bind(removal_run)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let ranges: Vec<(chrono::DateTime<chrono::Utc>, Option<chrono::DateTime<chrono::Utc>>)> = sqlx::query_as(
        "SELECT lower(a.effective_during),upper(a.effective_during)
         FROM instrument.identifier_assignment a JOIN instrument.identifier_namespace n ON n.id=a.namespace_id
         WHERE n.authority_id=$1 AND n.code='upstox-instrument-key' AND a.listing_id=$2 AND upper_inf(a.recorded_during)
         ORDER BY lower(a.effective_during)",
    ).bind(broker).bind(listing).fetch_all(&mut *db).await.unwrap();
    assert_eq!(
        ranges,
        [
            (at(2).to_utc(), Some(at(4).to_utc())),
            (at(6).to_utc(), None)
        ]
    );
    let checkpoint: Uuid = sqlx::query_scalar(
        "SELECT last_run_id FROM ops.checkpoint WHERE dataset_id=$1
        AND stream_code='upstox-crosswalk'",
    )
    .bind(dataset)
    .fetch_one(&mut *db)
    .await
    .unwrap();
    assert_eq!(checkpoint, restore_run);
    assert_eq!(identities(db).await, before);
    println!(
        "PASS confirmed provider removal and restoration preserve canonical identities and independent broker aliases"
    );
}

async fn begin_broker_fixture(
    db: &mut PgConnection,
    dataset: Uuid,
    revision: &str,
) -> (Uuid, Uuid) {
    let artifact: Uuid = sqlx::query_scalar("INSERT INTO source.artifact(dataset_id,format_version,sha256,source_revision,
        storage_uri,byte_size,captured_at) VALUES($1,'synthetic-broker-manifest',sha256(convert_to($2,'UTF8')),$2,'test:broker',1,now()) RETURNING id")
        .bind(dataset).bind(revision).fetch_one(&mut *db).await.unwrap();
    let run: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.ingestion_run(dataset_id,artifact_id,importer_version)
         VALUES($1,$2,'synthetic-broker-test') RETURNING id",
    )
    .bind(dataset)
    .bind(artifact)
    .fetch_one(&mut *db)
    .await
    .unwrap();
    sqlx::query("SELECT * FROM ops.begin_publication($1)")
        .bind(run)
        .execute(db)
        .await
        .unwrap();
    (artifact, run)
}

#[tokio::test]
#[ignore = "run scripts/test-db.ps1 -CatalogSync -CatalogSyncRelease"]
async fn catalog_sync_budget() {
    let (options, mut admin) = bootstrap_in("PARITY_CATALOG_SYNC_TEST_DATABASE_URL").await;
    let mut writer = role(&options, "parity_test_ingest").await;
    let mut app = role(&options, "parity_test_app").await;
    grant_display(&mut admin).await;
    let dataset = sqlx::query_scalar("SELECT md5('fixture-nse-dataset')::uuid")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    const ROWS: usize = 2_500;
    catalog_sync::configure(
        &mut admin,
        dataset,
        &Controls {
            enabled: true,
            suspended: false,
            minimum_full_rows: i64::try_from(ROWS).unwrap(),
            maximum_drop_percent: 5,
            maximum_inactive_rows: 0,
        },
    )
    .await
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rows = String::new();
    let mut claims = String::from(crate::support::CROSSWALK.lines().next().unwrap());
    claims.push('\n');
    for ordinal in 0..ROWS {
        let isin = isin(1_000 + ordinal);
        writeln!(rows, "S{ordinal:06},EQ,{isin},Listed {ordinal},active").unwrap();
        writeln!(claims, "{isin},S{ordinal:06},EQ,primary,I{ordinal},Synthetic Issuer {ordinal},ordinary,common,fully_paid").unwrap();
    }
    let full = request(
        &mut writer,
        dir.path(),
        Source::FixtureNse,
        "budget-full",
        2,
        &rows,
    )
    .await;
    std::fs::write(&full.crosswalk, claims).unwrap();
    let source_bytes = std::fs::metadata(&full.file).unwrap().len();
    let crosswalk_bytes = std::fs::metadata(&full.crosswalk).unwrap().len();
    let full_manifest = snapshot(&full, SnapshotKind::Full);
    let now = Instant::now();
    let initial = catalog_sync::run(&mut writer, &full, &full_manifest)
        .await
        .unwrap()
        .summary;
    let initial_ms = now.elapsed().as_secs_f64() * 1_000.0;
    assert_eq!(initial.accepted, ROWS, "{initial:?}");
    assert_eq!(initial.new_listings, ROWS as u64);
    let now = Instant::now();
    let replay = catalog_sync::run(&mut writer, &full, &full_manifest)
        .await
        .unwrap()
        .summary;
    let replay_ms = now.elapsed().as_secs_f64() * 1_000.0;
    assert_eq!(replay.outcome, "replayed");
    assert_eq!(replay.publication_version, initial.publication_version);

    let first_isin = isin(1_000);
    let delta = request(
        &mut writer,
        dir.path(),
        Source::FixtureNse,
        "budget-delta",
        3,
        &format!("UPDATED,EQ,{first_isin},Renamed,active\n"),
    )
    .await;
    std::fs::write(&delta.crosswalk, format!("{}\n{first_isin},UPDATED,EQ,primary,I0,Synthetic Issuer 0,ordinary,common,fully_paid\n",
        crate::support::CROSSWALK.lines().next().unwrap())).unwrap();
    let delta_manifest = snapshot(&delta, SnapshotKind::Event);
    let now = Instant::now();
    let delta = catalog_sync::run(&mut writer, &delta, &delta_manifest)
        .await
        .unwrap()
        .summary;
    let delta_ms = now.elapsed().as_secs_f64() * 1_000.0;
    assert_eq!(delta.changed_symbols, 1);
    assert_eq!(delta.new_listings, 0);

    let mut changes = Vec::new();
    for (size, first, day) in [(25, 1_001, 4), (1_000, 1_050, 5)] {
        let mut rows = String::new();
        let mut crosswalk = format!("{}\n", crate::support::CROSSWALK.lines().next().unwrap());
        for ordinal in first..first + size {
            let symbol = format!("REN{ordinal:06}");
            let key = isin(1_000 + ordinal);
            writeln!(rows, "{symbol},EQ,{key},Listed {ordinal},active").unwrap();
            writeln!(crosswalk,"{key},{symbol},EQ,primary,I{ordinal},Synthetic Issuer {ordinal},ordinary,common,fully_paid").unwrap();
        }
        let revision = format!("budget-delta-{size}");
        let change = request(
            &mut writer,
            dir.path(),
            Source::FixtureNse,
            &revision,
            day,
            &rows,
        )
        .await;
        std::fs::write(&change.crosswalk, crosswalk).unwrap();
        let manifest = snapshot(&change, SnapshotKind::Event);
        let now = Instant::now();
        let result = catalog_sync::run(&mut writer, &change, &manifest)
            .await
            .unwrap()
            .summary;
        let elapsed_ms = now.elapsed().as_secs_f64() * 1_000.0;
        assert_eq!(result.accepted, size, "{result:?}");
        assert_eq!(result.changed_symbols, size);
        assert_eq!(result.new_listings, 0);
        let replay = catalog_sync::run(&mut writer, &change, &manifest)
            .await
            .unwrap()
            .summary;
        assert_eq!(replay.outcome, "replayed");
        assert_eq!(replay.publication_version, result.publication_version);
        changes.push(serde_json::json!({"size":size,"elapsed_ms":elapsed_ms,"summary":result}));
    }

    let store = CatalogStore::new(Limits::default(), vec![]);
    let now = Instant::now();
    store.refresh(&mut app).await.unwrap();
    let refresh_ms = now.elapsed().as_secs_f64() * 1_000.0;
    let view = store.acquire_fresh(Duration::from_secs(60)).unwrap();
    let mut times = Vec::with_capacity(1_000);
    for ordinal in 1..=1_000 {
        let query = format!("S{ordinal:06}");
        let now = Instant::now();
        let result = view
            .search(SearchRequest {
                query: &query,
                market: MarketFilter::default(),
                asset_class: None,
                after: None,
                limit: 10,
            })
            .unwrap();
        times.push(now.elapsed().as_secs_f64() * 1_000.0);
        assert_eq!(black_box(result.hits).len(), 1);
    }
    println!(
        "SYNC_BUDGET {}",
        serde_json::json!({
            "source_bytes": source_bytes, "crosswalk_bytes": crosswalk_bytes, "rows": ROWS,
            "initial_ms": initial_ms, "replay_ms": replay_ms, "delta_ms": delta_ms,
            "runtime_refresh_ms": refresh_ms, "peak_process_working_set_bytes": peak_working_set(),
            "runtime_estimated_bytes": view.footprint().estimated_bytes(),
            "search_samples": times.len(), "search_p50_ms": percentile(&mut times, 50),
            "search_p95_ms": percentile(&mut times, 95), "search_p99_ms": percentile(&mut times, 99),
            "initial": initial, "replay": replay, "delta": delta, "larger_deltas": changes,
        })
    );
}
