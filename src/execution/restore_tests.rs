use super::*;
use crate::execution::{Delivery, Rejection};

const LEASE: Duration = Duration::from_secs(30);

pub(super) async fn interrupted_publisher(store: &ExecutionStore) -> ! {
    let id = |key| Uuid::parse_str(&std::env::var(key).unwrap()).unwrap();
    let account = Account {
        tenant: id("PARITY_EXECUTION_TEST_SUBSCRIBER_TENANT"),
        id: id("PARITY_EXECUTION_TEST_SUBSCRIBER_ACCOUNT"),
    };
    let batch = store
        .claim_subscriber(
            Principal(id("PARITY_EXECUTION_TEST_SUBSCRIBER_ACTOR")),
            account,
            id("PARITY_EXECUTION_TEST_SUBSCRIBER_ID"),
            1,
            Duration::from_millis(500),
        )
        .await
        .unwrap();
    assert_eq!(batch.len(), 1);
    std::process::exit(72);
}

async fn provision(admin: &PgPool, account: Account, actor: Principal) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO execution.subscriber VALUES(gen_random_uuid(),$1,$2,$3) RETURNING id",
    )
    .bind(account.tenant)
    .bind(account.id)
    .bind(actor.0)
    .fetch_one(admin)
    .await
    .unwrap()
}

async fn claim(store: &ExecutionStore, account: Account, actor: Principal, id: Uuid) -> Delivery {
    let mut batch = store
        .claim_subscriber(actor, account, id, 1, LEASE)
        .await
        .unwrap();
    assert_eq!(batch.len(), 1);
    batch.pop().unwrap()
}

async fn digest(admin: &PgPool) -> Vec<(String, i64, String)> {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT tablename::text FROM pg_catalog.pg_tables WHERE schemaname='execution' ORDER BY tablename",
    ).fetch_all(admin).await.unwrap();
    let mut digests = Vec::new();
    for table in tables {
        assert!(table.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'));
        let (n, hash) = sqlx::query_as(&format!(
            "SELECT count(*),md5(coalesce(string_agg(hash,'' ORDER BY hash),''))
             FROM (SELECT md5(to_jsonb(t)::text) hash FROM execution.{table} t) rows",
        ))
        .fetch_one(admin)
        .await
        .unwrap();
        digests.push((table, n, hash));
    }
    digests
}

fn pg_tool(name: &str, args: &[&str], options: &PgConnectOptions) {
    let pgctl = PathBuf::from(std::env::var_os("PARITY_EXECUTION_TEST_PGCTL").unwrap());
    let tool = pgctl.with_file_name(format!("{name}{}", std::env::consts::EXE_SUFFIX));
    let output = Process::new(tool)
        .args([
            "-w",
            "-h",
            "127.0.0.1",
            "-p",
            &options.get_port().to_string(),
            "-U",
            options.get_username(),
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{name}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

pub(super) async fn scenarios(admin: &PgPool, mock: &PgPool, engine: &Engine<SyntheticBroker>) {
    let (instrument, listing, route) = fixture_ids(admin).await;
    let (account, actor) = add_account(admin, 87, listing, route.provider.provider).await;
    let (other, outsider) = add_account(admin, 88, listing, route.provider.provider).await;
    let mut order_request = place(account, instrument, listing, Side::Buy);
    let first = provision(admin, account, actor).await;
    let second = provision(admin, account, actor).await;
    let store = &engine.store;

    // The mutation outcome is lost even though the independent broker has a rejection.
    let reject = engine.accept(actor, order_request.clone()).await.unwrap();
    engine
        .broker
        .script(Script {
            place_rejection: Some(Rejection::Funds),
            lose_response: true,
            ..Script::default()
        })
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Unknown);
    assert_eq!(engine.reconcile_next().await.unwrap(), Some(true));
    assert_eq!(
        order(engine, actor, account, &reject).await.status,
        Status::Rejected
    );
    assert_eq!(
        state(admin, &reject).await.1.as_deref(),
        Some("broker_insufficient_funds")
    );
    println!("EXECUTION_FINAL lost_broker_rejection_reconciled");

    order_request = request_with_key(order_request);
    let pending = engine.accept(actor, order_request.clone()).await.unwrap();
    let (a, b) = tokio::join!(
        claim(store, account, actor, first),
        claim(store, account, actor, second)
    );
    assert_eq!((a.id, a.sequence, a.version), (b.id, 1, 1));
    assert_ne!(a.claim, b.claim);
    assert!(
        store
            .claim_subscriber(outsider, account, first, 1, LEASE)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .claim_subscriber(actor, other, first, 1, LEASE)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .claim_subscriber(actor, account, first, 65, LEASE)
            .await
            .is_err()
    );
    assert!(
        !store
            .acknowledge_subscriber(actor, account, second, a.id, a.claim)
            .await
            .unwrap()
    );
    assert!(
        store
            .acknowledge_subscriber(actor, account, first, a.id, a.claim)
            .await
            .unwrap()
    );
    assert!(
        !store
            .acknowledge_subscriber(actor, account, first, a.id, a.claim)
            .await
            .unwrap()
    );
    sqlx::query("UPDATE execution.account_grant SET may_read=false WHERE account=$1")
        .bind(account.id)
        .execute(admin)
        .await
        .unwrap();
    assert!(
        !store
            .acknowledge_subscriber(actor, account, second, b.id, b.claim)
            .await
            .unwrap()
    );
    assert!(
        store
            .claim_subscriber(actor, account, first, 1, LEASE)
            .await
            .unwrap()
            .is_empty()
    );
    sqlx::query("UPDATE execution.account_grant SET may_read=true WHERE account=$1")
        .bind(account.id)
        .execute(admin)
        .await
        .unwrap();
    // Model a publisher failing after claim and before ACK. Expire the lease
    // via the test administrator so the fixture is deterministic.
    sqlx::query("UPDATE execution.subscriber_cursor SET claimed_until=clock_timestamp() WHERE subscriber=$1")
        .bind(second).execute(admin).await.unwrap();
    let redelivered = claim(store, account, actor, second).await;
    assert_eq!(redelivered.id, b.id);
    assert_ne!(redelivered.claim, b.claim);
    assert!(
        !store
            .acknowledge_subscriber(actor, account, second, b.id, b.claim)
            .await
            .unwrap()
    );
    assert!(
        store
            .acknowledge_subscriber(actor, account, second, b.id, redelivered.claim)
            .await
            .unwrap()
    );
    let later = claim(store, account, actor, first).await;
    let next = claim(store, account, actor, second).await;
    assert_eq!(later.order_id, reject.order);
    assert_eq!((later.id, later.sequence), (next.id, 2));
    assert!(
        store
            .acknowledge_subscriber(actor, account, first, later.id, later.claim)
            .await
            .unwrap()
    );
    let third = provision(admin, account, actor).await;
    let child = child_process("publisher-after-claim")
        .env(
            "PARITY_EXECUTION_TEST_SUBSCRIBER_TENANT",
            account.tenant.to_string(),
        )
        .env(
            "PARITY_EXECUTION_TEST_SUBSCRIBER_ACCOUNT",
            account.id.to_string(),
        )
        .env(
            "PARITY_EXECUTION_TEST_SUBSCRIBER_ACTOR",
            actor.0.to_string(),
        )
        .env("PARITY_EXECUTION_TEST_SUBSCRIBER_ID", third.to_string())
        .status()
        .unwrap();
    assert_eq!(child.code(), Some(72));
    let (orphaned, orphaned_order): (Uuid, Uuid) = sqlx::query_as(
        "SELECT claim,order_id FROM execution.subscriber_cursor WHERE subscriber=$1",
    )
    .bind(third)
    .fetch_one(admin)
    .await
    .unwrap();
    let recovered_lease = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let batch = store
                .claim_subscriber(actor, account, third, 2, LEASE)
                .await
                .unwrap();
            if let Some(event) = batch
                .into_iter()
                .find(|event| event.order_id == orphaned_order)
            {
                break event;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        (recovered_lease.order_id, recovered_lease.sequence),
        (orphaned_order, 1)
    );
    assert_ne!(recovered_lease.claim, orphaned);
    assert!(
        store
            .acknowledge_subscriber(
                actor,
                account,
                third,
                recovered_lease.id,
                recovered_lease.claim
            )
            .await
            .unwrap()
    );
    println!(
        "EXECUTION_FINAL independent_subscribers bounded_batch ordered_resume lease_replay grant_revocation publisher_process_exit"
    );

    let source = options(EXECUTION_URL);
    let db_name = format!("parity_test_{}", Uuid::new_v4().simple());
    let test_data = PathBuf::from(std::env::var_os("PARITY_EXECUTION_TEST_PGDATA").unwrap());
    let file = test_data.parent().unwrap().join("execution-final.backup");
    let path = file.to_str().unwrap();
    let expected = digest(admin).await;
    let t = Instant::now();
    pg_tool(
        "pg_dump",
        &["-Fc", "-f", path, source.get_database().unwrap()],
        &source,
    );
    let dump_ms = t.elapsed().as_millis();
    let dump_bytes = std::fs::metadata(&file).unwrap().len();

    // The broker advances after the backup snapshot. The broker database is
    // independent and deliberately stays at the newer point in time.
    assert_eq!(engine.work_once().await.unwrap().result, Step::Recorded);
    assert_eq!(state(admin, &pending).await.0, "resolved");
    let broker_digest: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM synthetic_broker.orders),(SELECT count(*) FROM synthetic_broker.mutations)",
    ).fetch_one(mock).await.unwrap();

    sqlx::query(&format!("CREATE DATABASE {db_name}"))
        .execute(admin)
        .await
        .unwrap();
    sqlx::raw_sql(&format!("REVOKE CONNECT ON DATABASE {db_name} FROM PUBLIC; GRANT CONNECT ON DATABASE {db_name} TO parity_execution,parity_test_app"))
        .execute(admin).await.unwrap();
    let t = Instant::now();
    pg_tool(
        "pg_restore",
        &["--exit-on-error", "-d", &db_name, path],
        &source,
    );
    let restore_ms = t.elapsed().as_millis();
    let restored_admin = pool(source.database(&db_name)).await;
    assert_eq!(digest(&restored_admin).await, expected);
    assert_eq!(state(&restored_admin, &pending).await.0, "accepted");
    let restored = new_engine_at(&restored_admin, true, &db_name).await;
    assert_eq!(
        restored.accept(actor, order_request.clone()).await.unwrap(),
        pending
    );
    denied(
        restored
            .accept(actor, request_with_key(order_request))
            .await,
        Denial::RestoreFenced,
    );
    assert_eq!(restored.work_once().await.unwrap().result, Step::Idle);
    assert_eq!(restored.reconcile_next().await.unwrap(), Some(true));
    assert_eq!(state(&restored_admin, &pending).await.0, "resolved");
    let mut recovered = order(&restored, actor, account, &pending).await;
    let authoritative = order(engine, actor, account, &pending).await;
    recovered.version = authoritative.version;
    assert_eq!(recovered, authoritative);
    assert_eq!(restored.work_once().await.unwrap().result, Step::Idle);
    let observed: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM synthetic_broker.orders),(SELECT count(*) FROM synthetic_broker.mutations)",
    ).fetch_one(mock).await.unwrap();
    assert_eq!(observed, broker_digest);
    assert!(
        !restored
            .store
            .acknowledge_subscriber(outsider, account, second, next.id, next.claim)
            .await
            .unwrap()
    );
    assert!(
        restored
            .store
            .acknowledge_subscriber(actor, account, second, next.id, next.claim)
            .await
            .unwrap()
    );
    println!(
        "EXECUTION_FINAL logical_restore tables={} dump_ms={dump_ms} restore_ms={restore_ms} bytes={dump_bytes} no_duplicate_mutation",
        expected.len()
    );
}
