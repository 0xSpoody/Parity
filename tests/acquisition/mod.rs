use std::{path::Path, time::Duration};

use parity_db::{
    catalog_acquisition::{Attempt, Policy, Scheduler, configure, status},
    catalog_sync::{self, Controls, Snapshot, SnapshotKind},
    input::Source,
    runtime::{CatalogStore, Limits, ListingStatus, MarketFilter, Resolution},
};
use sha2::{Digest, Sha256};
use sqlx::{ConnectOptions, PgConnection, postgres::PgPoolOptions};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
};
use uuid::Uuid;

use crate::support::{at, bootstrap_in, request};

async fn due(admin: &mut PgConnection, dataset: Uuid) {
    sqlx::query(
        "UPDATE ops.catalog_acquisition_checkpoint SET next_attempt_at=clock_timestamp()
                 WHERE dataset_id=$1",
    )
    .bind(dataset)
    .execute(admin)
    .await
    .unwrap();
}

fn item(attempts: &[Attempt], dataset: Uuid) -> &Attempt {
    attempts
        .iter()
        .find(|item| item.dataset_id == dataset)
        .expect("dataset attempted")
}

fn stored(archive: &Path, attempt: &Attempt) -> std::path::PathBuf {
    archive
        .join(attempt.dataset_id.to_string())
        .join(attempt.sha256.as_deref().unwrap())
}

#[tokio::test]
#[ignore = "run scripts/test-db.ps1 -Offline -CatalogAcquisition"]
async fn catalog_acquisition_pipeline() {
    let (options, mut admin) = bootstrap_in("PARITY_CATALOG_ACQUISITION_TEST_DATABASE_URL").await;
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect_with(options.clone().username("parity_test_ingest"))
        .await
        .unwrap();
    let operator = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options.clone())
        .await
        .unwrap();
    let http: Uuid = sqlx::query_scalar("SELECT md5('fixture-nse-dataset')::uuid")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    let file: Uuid = sqlx::query_scalar("SELECT md5('fixture-bse-dataset')::uuid")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let input = crate::support::write(directory.path(), "fixture.csv", b"synthetic local input\n");
    let archive = directory.path().join("archive");
    std::fs::create_dir(&archive).unwrap();
    let scheduler = Scheduler::new(&archive).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let location = format!("http://{}/official-fixture", listener.local_addr().unwrap());
    let http_policy = Policy {
        enabled: true,
        input_kind: "fixture".into(),
        location,
        poll_seconds: 60,
        freshness_seconds: 120,
        maximum_bytes: 32,
    };
    let file_policy = Policy {
        enabled: true,
        input_kind: "file".into(),
        location: input.to_str().unwrap().into(),
        poll_seconds: 120,
        freshness_seconds: 240,
        maximum_bytes: 32,
    };
    assert!(configure(&pool, http, &http_policy).await.is_err());
    assert_eq!(configure(&operator, http, &http_policy).await.unwrap(), 1);
    assert_eq!(configure(&operator, file, &file_policy).await.unwrap(), 1);

    let first = scheduler.tick(&pool).await.unwrap();
    assert_eq!(item(&first, http).outcome, "permission-denied");
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
    let local = item(&first, file);
    assert_eq!(local.outcome, "acquired");
    assert_eq!(
        std::fs::read(stored(&archive, local)).unwrap(),
        b"synthetic local input\n"
    );
    assert!(scheduler.tick(&pool).await.unwrap().is_empty());
    sqlx::query("INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        VALUES ($1,'acquire','internal','allow','synthetic-only','[2000-01-01 00:00+00,)')")
        .bind(http).execute(&mut admin).await.unwrap();

    let (replies, mut script) = mpsc::channel::<&'static str>(4);
    let (requests, mut observed) = mpsc::channel(4);
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = Vec::new();
            let mut bytes = [0; 256];
            while !request.ends_with(b"\r\n\r\n") {
                let n = stream.read(&mut bytes).await.unwrap();
                assert!(n > 0 && request.len() < 2048);
                request.extend_from_slice(&bytes[..n]);
            }
            requests
                .send(String::from_utf8(request).unwrap().to_ascii_lowercase())
                .await
                .unwrap();
            let reply = script.recv().await.unwrap();
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
    });

    const OK: &str = "HTTP/1.1 200 OK\r\nContent-Length: 9\r\nETag: \"first\"\r\nLast-Modified: Tue, 01 Dec 2026 00:00:00 GMT\r\nConnection: close\r\n\r\nsynthetic";
    const NOT_MODIFIED: &str = "HTTP/1.1 304 Not Modified\r\nConnection: close\r\n\r\n";
    due(&mut admin, http).await;
    replies.send(OK).await.unwrap();
    let first = scheduler.tick(&pool).await.unwrap();
    let captured = item(&first, http);
    assert_eq!(captured.outcome, "acquired");
    assert_eq!(captured.byte_size, Some(9));
    assert_eq!(
        std::fs::read(stored(&archive, captured)).unwrap(),
        b"synthetic"
    );
    assert!(!observed.recv().await.unwrap().contains("if-none-match"));
    let acquired = status(&pool, http).await.unwrap();
    assert!(acquired.transport_fresh);

    let restarted = Scheduler::new(&archive).unwrap();
    due(&mut admin, http).await;
    replies.send(NOT_MODIFIED).await.unwrap();
    let (a, b) = tokio::join!(scheduler.tick(&pool), restarted.tick(&pool));
    let results: Vec<_> = a.unwrap().into_iter().chain(b.unwrap()).collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].outcome, "unchanged");
    let conditional = observed.recv().await.unwrap();
    assert!(conditional.contains("if-none-match: \"first\""));
    assert!(conditional.contains("if-modified-since: tue, 01 dec 2026 00:00:00 gmt"));
    let unchanged = status(&pool, http).await.unwrap();
    assert_eq!(unchanged.acquired_at, acquired.acquired_at);
    assert!(unchanged.last_verified_at > acquired.last_verified_at);

    std::fs::remove_file(stored(&archive, captured)).unwrap();
    due(&mut admin, http).await;
    replies.send(NOT_MODIFIED).await.unwrap();
    replies.send(OK).await.unwrap();
    let restored = restarted.tick(&pool).await.unwrap();
    assert_eq!(item(&restored, http).outcome, "unchanged");
    assert!(observed.recv().await.unwrap().contains("if-none-match"));
    assert!(!observed.recv().await.unwrap().contains("if-none-match"));
    assert_eq!(
        std::fs::read(stored(&archive, captured)).unwrap(),
        b"synthetic"
    );

    due(&mut admin, http).await;
    due(&mut admin, file).await;
    std::fs::write(&input, b"new local revision").unwrap();
    replies.send("HTTP/1.1 503 Unavailable\r\nRetry-After: 180\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
    let result = scheduler.tick(&pool).await.unwrap();
    observed.recv().await.unwrap();
    assert_eq!(item(&result, file).outcome, "acquired");
    assert_eq!(item(&result, http).outcome, "provider-server-error");
    let outage = status(&pool, http).await.unwrap();
    assert_eq!(outage.sha256, acquired.sha256);
    assert!(
        outage.next_attempt_at - outage.last_attempt_at.unwrap() >= chrono::Duration::seconds(180)
    );

    due(&mut admin, http).await;
    replies.send("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n24\r\n012345678901234567890123456789012345\r\n0\r\n\r\n").await.unwrap();
    let oversized = scheduler.tick(&pool).await.unwrap();
    observed.recv().await.unwrap();
    assert_eq!(item(&oversized, http).outcome, "body-too-large");

    due(&mut admin, http).await;
    replies
        .send("HTTP/1.1 200 OK\r\nContent-Length: 9\r\nConnection: close\r\n\r\nshort")
        .await
        .unwrap();
    let interrupted = scheduler.tick(&pool).await.unwrap();
    observed.recv().await.unwrap();
    assert_eq!(item(&interrupted, http).outcome, "http-body-interrupted");
    assert_eq!(status(&pool, http).await.unwrap().sha256, acquired.sha256);
    assert_eq!(
        std::fs::read_dir(archive.join(http.to_string()))
            .unwrap()
            .count(),
        1
    );

    due(&mut admin, http).await;
    let pending = scheduler.tick(&pool);
    tokio::pin!(pending);
    tokio::select! { _ = &mut pending => panic!("finished before fixture response"), _ = observed.recv() => () }
    assert_eq!(configure(&operator, http, &http_policy).await.unwrap(), 2);
    replies.send(OK).await.unwrap();
    assert_eq!(item(&pending.await.unwrap(), http).outcome, "superseded");
    assert!(status(&pool, http).await.unwrap().sha256.is_none());

    let pending = scheduler.tick(&pool);
    tokio::pin!(pending);
    tokio::select! { _ = &mut pending => panic!("finished before fixture response"), _ = observed.recv() => () }
    sqlx::query("UPDATE source.dataset_permission SET recorded_during=tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
                 WHERE dataset_id=$1 AND use_code='acquire'").bind(http).execute(&mut admin).await.unwrap();
    replies.send(OK).await.unwrap();
    assert_eq!(
        item(&pending.await.unwrap(), http).outcome,
        "permission-denied"
    );
    assert!(!status(&pool, http).await.unwrap().transport_fresh);
    assert!(status(&pool, http).await.unwrap().sha256.is_none());

    sqlx::query("UPDATE ops.catalog_acquisition_checkpoint SET next_attempt_at=clock_timestamp()-interval '1 day',
        lease=gen_random_uuid(),lease_expires_at=clock_timestamp()-interval '1 minute',
        last_verified_at=clock_timestamp()-interval '1 hour' WHERE dataset_id=$1")
        .bind(file).execute(&mut admin).await.unwrap();
    assert!(!status(&pool, file).await.unwrap().transport_fresh);
    let recovered = restarted.tick(&pool).await.unwrap();
    assert_eq!(item(&recovered, file).outcome, "unchanged");
    let recovered = status(&pool, file).await.unwrap();
    assert!(recovered.lease_expires_at.is_none());
    assert!(recovered.next_attempt_at > chrono::Utc::now());
    assert!(recovered.transport_fresh);
    assert!(restarted.tick(&pool).await.unwrap().is_empty());

    let active: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert_eq!(active, 0);
    println!(
        "PASS scheduled acquisition leases, restart, retry, bounds and revocation with zero catalogue writes"
    );
    server.abort();

    let mut writer = pool.acquire().await.unwrap();
    let equity = request(
        &mut writer,
        directory.path(),
        Source::FixtureBse,
        "acquired-equities",
        2,
        "000022,A,XS0000000009,Acquired synthetic,active\n",
    )
    .await;
    let digest: [u8; 32] = Sha256::digest(std::fs::read(&equity.file).unwrap()).into();
    let crosswalk_sha256 = Sha256::digest(std::fs::read(&equity.crosswalk).unwrap()).into();
    let snapshot = || Snapshot {
        kind: SnapshotKind::Full,
        sha256: digest,
        crosswalk_sha256,
        observed_at: at(2),
        acquired_at: at(2),
    };
    let make_request = |file| parity_db::catalog::Request {
        source: equity.source,
        dataset: equity.dataset.clone(),
        crosswalk_dataset: equity.crosswalk_dataset.clone(),
        format: equity.format,
        revision: equity.revision.clone(),
        source_published_at: None,
        effective_at: equity.effective_at,
        file,
        crosswalk: equity.crosswalk.clone(),
        archive: equity.archive.clone(),
        segment: equity.segment,
        symbol_namespace: equity.symbol_namespace,
        issuer_registry: equity.issuer_registry,
        corrects: None,
    };
    let file_policy = Policy {
        location: equity.file.to_str().unwrap().into(),
        maximum_bytes: 1024,
        ..file_policy
    };
    configure(&operator, file, &file_policy).await.unwrap();
    assert_eq!(
        item(&scheduler.tick(&pool).await.unwrap(), file).outcome,
        "acquired"
    );
    let capture = status(&pool, file).await.unwrap();
    sqlx::query("INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        SELECT id,'display','internal','allow','synthetic-only','[2000-01-01 00:00+00,)' FROM source.dataset
        WHERE id IN ($1,md5('fixture-crosswalk')::uuid)").bind(file).execute(&mut admin).await.unwrap();
    catalog_sync::configure(
        &mut admin,
        file,
        &Controls {
            enabled: true,
            suspended: false,
            minimum_full_rows: 1,
            maximum_drop_percent: 10,
            maximum_inactive_rows: 0,
        },
    )
    .await
    .unwrap();
    let untrusted_path = directory.path().join("not-the-capture.csv");
    let receipt = catalog_sync::run_acquired(
        &mut writer,
        make_request(untrusted_path.clone()),
        snapshot(),
        &archive,
    )
    .await
    .unwrap();
    assert_eq!(receipt.summary.accepted, 1);
    let publication = receipt.summary.publication_version.unwrap();
    let recorded: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT acquired_at FROM ops.catalog_sync_attempt WHERE id=$1")
            .bind(receipt.attempt)
            .fetch_one(&mut *writer)
            .await
            .unwrap();
    assert_eq!(Some(recorded), capture.acquired_at);
    let replay = catalog_sync::run_acquired(
        &mut writer,
        make_request(untrusted_path.clone()),
        snapshot(),
        &archive,
    )
    .await
    .unwrap();
    assert_eq!(replay.summary.outcome, "replayed");
    assert_eq!(replay.summary.publication_version, Some(publication));

    let mut wrong_digest = snapshot();
    wrong_digest.sha256 = [0; 32];
    assert!(
        catalog_sync::run_acquired(
            &mut writer,
            make_request(untrusted_path.clone()),
            wrong_digest,
            &archive
        )
        .await
        .is_err()
    );
    sqlx::query("UPDATE ops.catalog_acquisition_checkpoint SET last_verified_at=clock_timestamp()-interval '1 hour' WHERE dataset_id=$1")
        .bind(file).execute(&mut admin).await.unwrap();
    assert!(
        catalog_sync::run_acquired(
            &mut writer,
            make_request(untrusted_path.clone()),
            snapshot(),
            &archive
        )
        .await
        .is_err()
    );
    due(&mut admin, file).await;
    assert_eq!(
        item(&scheduler.tick(&pool).await.unwrap(), file).outcome,
        "unchanged"
    );
    sqlx::query("UPDATE source.dataset_permission SET recorded_during=tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
        WHERE dataset_id=$1 AND use_code='retain'").bind(file).execute(&mut admin).await.unwrap();
    assert!(
        catalog_sync::run_acquired(
            &mut writer,
            make_request(untrusted_path),
            snapshot(),
            &archive
        )
        .await
        .is_err()
    );
    let version: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    assert_eq!(version, publication);
    println!(
        "PASS captured bytes publish once under reviewed provenance, with digest, freshness and permission fences"
    );
    drop(writer);
    let password_url = options
        .clone()
        .username("parity_test_ingest")
        .to_url_lossy();
    let mut writer = pool.acquire().await.unwrap();
    let nse = request(
        &mut writer,
        directory.path(),
        Source::FixtureNse,
        "daily-nse",
        3,
        "000ABC,EQ,XS0000000009,Scheduled synthetic,active\n",
    )
    .await;
    drop(writer);
    sqlx::query("INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        VALUES($1,'retain','internal','allow','restored synthetic','[2000-01-01 UTC,)'),
              ($2,'display','internal','allow','scheduled synthetic','[2000-01-01 UTC,)')")
        .bind(file).bind(http).execute(&mut admin).await.unwrap();
    for (dataset, location, poll) in [(http, &nse.file, 60), (file, &equity.file, 120)] {
        configure(
            &operator,
            dataset,
            &Policy {
                enabled: true,
                input_kind: "file".into(),
                location: location.to_str().unwrap().into(),
                poll_seconds: poll,
                freshness_seconds: 300,
                maximum_bytes: 1024,
            },
        )
        .await
        .unwrap();
        catalog_sync::configure(
            &mut admin,
            dataset,
            &Controls {
                enabled: true,
                suspended: false,
                minimum_full_rows: 1,
                maximum_drop_percent: 10,
                maximum_inactive_rows: 1,
            },
        )
        .await
        .unwrap();
    }
    let profile_file = directory.path().join("reviewed-profiles.json");
    let profile = |entry: &parity_db::catalog::Request, source| {
        use clap::ValueEnum;
        serde_json::json!({"source":source,"dataset":entry.dataset,"crosswalk_dataset":entry.crosswalk_dataset,
            "format":entry.format.to_possible_value().unwrap().get_name(),"crosswalk":entry.crosswalk,
            "crosswalk_sha256":hex::encode(crosswalk_sha256),"segment":entry.segment,
            "symbol_namespace":entry.symbol_namespace,"issuer_registry":entry.issuer_registry})
    };
    std::fs::write(
        &profile_file,
        serde_json::to_vec(&[
            profile(&nse, "fixture-nse"),
            profile(&equity, "fixture-bse"),
        ])
        .unwrap(),
    )
    .unwrap();
    let tick = || {
        let run = std::process::Command::new(env!("CARGO_BIN_EXE_parity-ingest"))
            .args(["sync", "acquire", "publish-tick"])
            .arg(&archive)
            .arg(&profile_file)
            .env("PARITY_INGEST_DATABASE_URL", password_url.as_str())
            .output()
            .unwrap();
        assert!(
            run.status.success(),
            "publication command refused fixture: {}",
            String::from_utf8_lossy(&run.stdout)
        );
        serde_json::from_slice::<serde_json::Value>(&run.stdout).unwrap()
    };
    let first = tick();
    assert_eq!(first["captures"].as_array().unwrap().len(), 2);
    assert!(
        first["publications"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["source"] == "fixture-nse"
                && row["receipt"]["summary"]["outcome"] == "published"),
        "{first}"
    );
    let id: (Uuid, Uuid) = sqlx::query_as(
        "SELECT l.id,l.instrument_id FROM instrument.listing l WHERE line_key='line-a'",
    )
    .fetch_one(&mut admin)
    .await
    .unwrap();
    let mut app = crate::support::role(&options, "parity_test_app").await;
    let store = CatalogStore::new(Limits::default(), vec![]);
    let age = Duration::from_secs(60);
    store.refresh(&mut app).await.unwrap();
    let initial = store.acquire_fresh(age).unwrap();
    let nse_snapshot = |content| {
        std::fs::write(&nse.file, format!("{}{content}", crate::support::HEADER)).unwrap()
    };
    nse_snapshot("RENAMED,EQ,XS0000000009,Scheduled synthetic,active\n");
    due(&mut admin, http).await;
    let second = tick();
    assert_eq!(second["captures"].as_array().unwrap().len(), 1);
    assert_eq!(
        second["publications"][0]["receipt"]["summary"]["changed_symbols"], 1,
        "{second}"
    );
    nse_snapshot("RENAMED,EQ,XS0000000009,Scheduled synthetic,suspended\n");
    due(&mut admin, http).await;
    let suspended = tick();
    assert_eq!(
        suspended["publications"][0]["receipt"]["summary"]["changed_lifecycle"], 1,
        "{suspended}"
    );
    store.refresh(&mut app).await.unwrap();
    let held = store.acquire_fresh(age).unwrap();
    assert_eq!(held.listing(id.0).unwrap().status, ListingStatus::Suspended);
    assert_eq!(initial.listing(id.0).unwrap().status, ListingStatus::Active);
    let version: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    due(&mut admin, http).await;
    let unchanged = tick();
    assert_eq!(unchanged["captures"][0]["outcome"], "unchanged");
    assert_eq!(unchanged["publications"], serde_json::json!([]));
    nse_snapshot("");
    due(&mut admin, http).await;
    let truncated = tick();
    assert!(!truncated["publications"].as_array().unwrap().is_empty());
    let after: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert_eq!(after, version);
    nse_snapshot("FINAL,EQ,XS0000000009,Scheduled synthetic,active\n");
    due(&mut admin, http).await;
    assert_eq!(
        item(&scheduler.tick(&pool).await.unwrap(), http).outcome,
        "acquired"
    );
    let after_restart = tick();
    assert_eq!(after_restart["captures"], serde_json::json!([]));
    assert_eq!(
        after_restart["publications"][0]["receipt"]["summary"]["outcome"],
        "published"
    );
    let current: (Uuid,Uuid,String,String)=sqlx::query_as("SELECT a.listing_id,a.instrument_id,a.value,l.status
        FROM instrument.identifier_assignment a JOIN instrument.lifecycle l USING(listing_id)
        JOIN instrument.listing v ON v.id=a.listing_id AND v.line_key='line-a'
        WHERE a.standard='symbol_series' AND upper_inf(a.recorded_during) AND upper_inf(a.effective_during)
          AND upper_inf(l.recorded_during) AND upper_inf(l.effective_during)")
        .fetch_one(&mut admin).await.unwrap();
    assert_eq!(current, (id.0, id.1, "FINAL".into(), "active".into()));
    store.refresh(&mut app).await.unwrap();
    let active = store.acquire_fresh(age).unwrap();
    assert!(
        matches!(active.symbol("FINAL", Some("EQ"), MarketFilter::default()),
        Resolution::Found(row) if row.instrument.id == id.1)
    );
    assert_eq!(active.listing(id.0).unwrap().status, ListingStatus::Active);
    assert_ne!(held.generation(), active.generation());
    println!(
        "PASS enrolled exchange acquisition and publication run unattended across scheduled fixture changes, truncation and process restart"
    );

    let (provider, dataset, venue, segment, namespace) = (
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
    );
    sqlx::query("INSERT INTO source.provider(id,code,name) VALUES($1,'bse','Synthetic BSE cash scrip source')")
        .bind(provider).execute(&mut admin).await.unwrap();
    sqlx::query("INSERT INTO source.dataset(id,provider_id,code,description) VALUES($1,$2,'cash-scrip-test','Synthetic positional contract')")
        .bind(dataset).bind(provider).execute(&mut admin).await.unwrap();
    sqlx::query("INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        SELECT $1,u,'internal','allow','synthetic BSE contract fixture','[2000-01-01 UTC,)' FROM unnest(ARRAY['ingest','retain','publish','display']) u")
        .bind(dataset).execute(&mut admin).await.unwrap();
    sqlx::query("INSERT INTO reference.venue(id,code,name) VALUES($1,'BSE','Synthetic BSE')")
        .bind(venue)
        .execute(&mut admin)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO reference.segment(id,venue_id,calendar_id,code,name)
        VALUES($1,$2,md5('fixture-calendar')::uuid,'BSE_EQ','Synthetic cash scrips')",
    )
    .bind(segment)
    .bind(venue)
    .execute(&mut admin)
    .await
    .unwrap();
    sqlx::query("INSERT INTO instrument.identifier_namespace(id,authority_id,code,scope_kind,target_kind,standard,definition)
        VALUES($1,$2,'cash-scrip-symbol','segment','listing','symbol_series','Synthetic listing symbol and settlement group')")
        .bind(namespace).bind(provider).execute(&mut admin).await.unwrap();
    let scrip_file = directory.path().join("BSE_EQ_SCRIP_02122026.csv");
    let scrip = |state| {
        let mut row = [""; 120];
        for (position, value) in [
            (1, "010101"),
            (2, "000022"),
            (3, "A"),
            (4, "Synthetic equity"),
            (5, "XS0000000009"),
            (6, "20"),
            (7, "1000"),
            (8, "EQ"),
            (9, "0.05"),
            (58, "0.05"),
            (60, state),
            (64, "E"),
        ] {
            row[position - 1] = value;
        }
        format!("{}\n", row.join(","))
    };
    std::fs::write(&scrip_file, scrip("A")).unwrap();
    configure(
        &operator,
        dataset,
        &Policy {
            enabled: true,
            input_kind: "file".into(),
            location: scrip_file.display().to_string(),
            poll_seconds: 180,
            freshness_seconds: 600,
            maximum_bytes: 4096,
        },
    )
    .await
    .unwrap();
    catalog_sync::configure(
        &mut admin,
        dataset,
        &Controls {
            enabled: true,
            suspended: false,
            minimum_full_rows: 1,
            maximum_drop_percent: 10,
            maximum_inactive_rows: 1,
        },
    )
    .await
    .unwrap();
    std::fs::write(&profile_file,serde_json::to_vec(&[profile(&nse,"fixture-nse"),serde_json::json!({
        "source":"bse","dataset":"cash-scrip-test","crosswalk_dataset":nse.crosswalk_dataset,
        "format":"bse-cash-scrip-v1","crosswalk":nse.crosswalk,"crosswalk_sha256":hex::encode(crosswalk_sha256),
        "segment":segment,"symbol_namespace":namespace,"issuer_registry":nse.issuer_registry
    })]).unwrap()).unwrap();
    let first = tick();
    assert_eq!(first["captures"].as_array().unwrap().len(), 1, "{first}");
    assert_eq!(
        first["publications"][0]["receipt"]["summary"]["outcome"], "published",
        "{first}"
    );
    let native_listing: (Uuid, Uuid) =
        sqlx::query_as("SELECT id,instrument_id FROM instrument.listing WHERE segment_id=$1")
            .bind(segment)
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert_eq!(native_listing.1, id.1);
    std::fs::write(&scrip_file, scrip("S")).unwrap();
    due(&mut admin, dataset).await;
    let held = tick();
    assert_eq!(
        held["publications"][0]["receipt"]["summary"]["changed_lifecycle"], 1,
        "{held}"
    );
    let version: i64 = sqlx::query_scalar("SELECT ops.catalog_version()")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    std::fs::write(&scrip_file, scrip("I")).unwrap();
    due(&mut admin, dataset).await;
    let unknown = tick();
    assert_eq!(
        unknown["publications"][0]["receipt"]["summary"]["outcome"], "rejected",
        "{unknown}"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT ops.catalog_version()")
            .fetch_one(&mut admin)
            .await
            .unwrap(),
        version
    );
    store.refresh(&mut app).await.unwrap();
    assert_eq!(
        store
            .acquire_fresh(age)
            .unwrap()
            .listing(native_listing.0)
            .unwrap()
            .status,
        ListingStatus::Suspended
    );
    let original_bytes = std::fs::read(&scrip_file).unwrap();
    let digest = hex::encode(Sha256::digest(&original_bytes));
    assert_eq!(
        std::fs::read(archive.join(dataset.to_string()).join(digest)).unwrap(),
        original_bytes
    );
    std::fs::write(&scrip_file, scrip("A")).unwrap();
    due(&mut admin, dataset).await;
    let restored = tick();
    assert_eq!(
        restored["publications"][0]["receipt"]["summary"]["changed_lifecycle"], 1,
        "{restored}"
    );
    store.refresh(&mut app).await.unwrap();
    let snapshot = store.acquire_fresh(age).unwrap();
    assert_eq!(
        snapshot.listing(native_listing.0).unwrap().status,
        ListingStatus::Active
    );
    assert!(matches!(
        snapshot.symbol("000022", Some("A"), MarketFilter { venue: Some(venue), segment: Some(segment) }),
        Resolution::Found(row) if row.instrument.id == native_listing.1
            && row.listing.is_some_and(|listing|listing.id==native_listing.0)
    ));
    println!(
        "PASS native BSE positional capture preserves original evidence, permanent identity, suspension and restoration"
    );
}
