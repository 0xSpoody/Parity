use std::{
    collections::BTreeMap,
    path::Path,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{Value, json};
use sqlx::{PgConnection, postgres::PgConnectOptions};
use uuid::Uuid;

use super::{
    at, bootstrap, contract, file, index, manifest, member, peak_working_set, publish, recorded,
    role,
};
use parity_db::reference::queries;

const INTERVAL: Duration = Duration::from_millis(100);
const KINDS: [&str; 7] = [
    "instrument",
    "listing",
    "provider",
    "specification",
    "filtered_chain",
    "historical_chain",
    "constituents",
];

#[derive(Clone)]
struct ReadKeys {
    instrument: Uuid,
    listing: Uuid,
    underlying: Uuid,
    provider_namespace: Uuid,
    segment: Uuid,
    alias: String,
    recorded: DateTime<Utc>,
}

async fn lookup(db: &mut PgConnection, keys: &ReadKeys, kind: usize) -> sqlx::Result<usize> {
    let count = match kind {
        0 => usize::from(
            sqlx::query_scalar::<_, Uuid>("SELECT id FROM instrument.instrument WHERE id=$1")
                .bind(keys.instrument)
                .fetch_optional(db)
                .await?
                .is_some(),
        ),
        1 => usize::from(
            sqlx::query_scalar::<_, Uuid>("SELECT id FROM instrument.listing WHERE id=$1")
                .bind(keys.listing)
                .fetch_optional(db)
                .await?
                .is_some(),
        ),
        2 => usize::from(
            sqlx::query_scalar::<_, Uuid>(queries::IDENTIFIER_AT)
                .bind(keys.provider_namespace)
                .bind(keys.segment)
                .bind(&keys.alias)
                .bind(at(3))
                .bind(keys.recorded)
                .fetch_optional(db)
                .await?
                .is_some(),
        ),
        3 => usize::from(
            sqlx::query(queries::SPECIFICATION_AT)
                .bind(keys.instrument)
                .bind(at(3))
                .bind(keys.recorded)
                .fetch_optional(db)
                .await?
                .is_some(),
        ),
        4 => sqlx::query_scalar::<_, Uuid>(queries::ACTIVE_CHAIN)
            .bind(keys.underlying)
            .bind(at(3))
            .bind(NaiveDate::from_ymd_opt(2026, 12, 1))
            .bind("call")
            .fetch_all(db)
            .await?
            .len(),
        5 => sqlx::query_scalar::<_, Uuid>(queries::EXPIRED_AT)
            .bind(keys.underlying)
            .bind(at(3))
            .bind(keys.recorded)
            .fetch_all(db)
            .await?
            .len(),
        _ => sqlx::query_scalar::<_, Uuid>(queries::CONSTITUENTS_AT)
            .bind(keys.underlying)
            .bind(at(3))
            .bind(keys.recorded)
            .fetch_all(db)
            .await?
            .len(),
    };
    Ok(count)
}

#[derive(Default)]
struct Calls {
    scheduled: usize,
    missed: usize,
    errors: usize,
    timeouts: usize,
    rows: usize,
    latency: Vec<f64>,
    queue: Vec<f64>,
    query: Vec<f64>,
}

fn elapsed_ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn summary(mut samples: Vec<f64>) -> Option<[f64; 4]> {
    if samples.is_empty() {
        return None;
    }
    samples.sort_unstable_by(f64::total_cmp);
    Some([50, 95, 99, 100].map(|p| samples[(samples.len() * p).div_ceil(100) - 1]))
}

struct Readers {
    ready: tokio::sync::oneshot::Receiver<()>,
    stop: Arc<AtomicBool>,
    task: thread::JoinHandle<([Calls; 7], Duration)>,
}

impl Readers {
    fn start(
        options: &PgConnectOptions,
        keys: &ReadKeys,
        lanes: usize,
        window: Option<Duration>,
    ) -> Self {
        let options = options.clone();
        let keys = keys.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let (signal, ready) = tokio::sync::oneshot::channel();
        let task = thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                let mut connections = Vec::with_capacity(lanes);
                for _ in 0..lanes {
                    let mut connection = role(&options,"parity_test_app").await;
                    sqlx::raw_sql("SET application_name='parity-matrix-reader'; SET statement_timeout='2s'")
                        .execute(&mut connection).await.unwrap();
                    connections.push(connection);
                }
                let start = Instant::now();
                signal.send(()).unwrap();
                let mut readers = tokio::task::JoinSet::new();
                for (lane, mut connection) in connections.into_iter().enumerate() {
                    let keys = keys.clone();
                    let stopping = Arc::clone(&stopping);
                    readers.spawn(async move {
                        let mut samples: [Calls;7] = std::array::from_fn(|_| Calls::default());
                        let mut due = start + INTERVAL.mul_f64(lane as f64 / lanes as f64);
                        let mut turn = lane;
                        loop {
                            tokio::time::sleep_until(due.into()).await;
                            if stopping.load(Ordering::Relaxed) || window.is_some_and(|span| due >= start + span) { break; }
                            let began = Instant::now();
                            while began.saturating_duration_since(due) >= INTERVAL
                                && window.is_none_or(|span| due < start + span) {
                                let call = &mut samples[turn % KINDS.len()];
                                call.scheduled += 1;
                                call.missed += 1;
                                turn += 1;
                                due += INTERVAL;
                            }
                            if window.is_some_and(|span| due >= start + span) { break; }
                            let kind = turn % KINDS.len();
                            let call = &mut samples[kind];
                            call.scheduled += 1;
                            let result = lookup(&mut connection, &keys, kind).await;
                            let ended = Instant::now();
                            match result {
                                Ok(rows) => {
                                    call.rows += rows;
                                    call.latency.push(elapsed_ms(ended.duration_since(due)));
                                    call.queue.push(elapsed_ms(began.saturating_duration_since(due)));
                                    call.query.push(elapsed_ms(ended.duration_since(began)));
                                }
                                Err(error) => {
                                    call.errors += 1;
                                    if error.as_database_error().and_then(|error| error.code()).as_deref() == Some("57014") {
                                        call.timeouts += 1;
                                    }
                                }
                            }
                            turn += 1;
                            due += INTERVAL;
                        }
                        samples
                    });
                }
                let mut total: [Calls;7] = std::array::from_fn(|_| Calls::default());
                while let Some(samples) = readers.join_next().await {
                    for (total, mut lane) in total.iter_mut().zip(samples.unwrap()) {
                        total.scheduled += lane.scheduled;
                        total.missed += lane.missed;
                        total.errors += lane.errors;
                        total.timeouts += lane.timeouts;
                        total.rows += lane.rows;
                        total.latency.append(&mut lane.latency);
                        total.queue.append(&mut lane.queue);
                        total.query.append(&mut lane.query);
                    }
                }
                (total,start.elapsed())
            })
        });
        Self { ready, stop, task }
    }
}

fn report(name: &str, lanes: usize, measurements: ([Calls; 7], Duration)) {
    let (rows, elapsed) = measurements;
    for (kind, call) in KINDS.iter().zip(rows) {
        let completed = call.latency.len();
        println!(
            "REFERENCE_MATRIX {}",
            json!({
                "phase":name,"connections":lanes,"kind":kind,"measured_s":elapsed.as_secs_f64(),
                "scheduled":call.scheduled,"completed":completed,"missed":call.missed,"errors":call.errors,
                "timeouts":call.timeouts,"throughput_qps": completed as f64 / elapsed.as_secs_f64(),
                "response_rows":call.rows,"scheduled_latency_ms":summary(call.latency),
                "scheduler_delay_ms":summary(call.queue),"request_ms":summary(call.query),
            })
        );
        assert_eq!(call.errors, 0, "{name} {kind}");
        assert_eq!(call.scheduled, completed + call.missed + call.errors);
    }
}

async fn stats_watch(db: &mut PgConnection, stop: &AtomicBool) -> BTreeMap<String, i64> {
    let mut samples = BTreeMap::new();
    while !stop.load(Ordering::Relaxed) {
        let rows: Vec<(String,i64)> = sqlx::query_as(
            "SELECT application_name||'/'||state||'/'||coalesce(wait_event_type,'none')||'/'||coalesce(wait_event,'none'),count(*)
               FROM pg_stat_activity WHERE application_name IN ('parity-matrix-writer','parity-matrix-reader')
                 AND state IS NOT NULL GROUP BY 1"
        ).fetch_all(&mut *db).await.unwrap();
        for (state, count) in rows {
            *samples.entry(state).or_default() += count;
        }
        tokio::time::sleep(Duration::from_millis(97)).await;
    }
    samples
}

fn make(i: usize) -> Value {
    let underlying = if i.is_multiple_of(101) {
        "isin:XS0000000009".to_owned()
    } else {
        format!("index:index-{}", i % 100)
    };
    let mut row = contract(
        i,
        &underlying,
        if i.is_multiple_of(12) {
            "future"
        } else {
            "option"
        },
    );
    diversify_expiry(&mut row, i);
    row
}

fn diversify_expiry(row: &mut Value, i: usize) {
    let expiry = format!("2026-12-{:02}", i / 100 % 5 + 1);
    row["original_expiry_date"] = json!(expiry);
    row["expiry_date"] = json!(expiry);
    if row["kind"] == "option" {
        row["option_right"] = json!(if (i / 100 + i).is_multiple_of(2) {
            "call"
        } else {
            "put"
        });
    }
}

fn expire(row: &mut Value, day: u8) {
    row["status"] = json!("expired");
    row["expiry_date"] = json!(format!("2026-01-{day:02}"));
    for field in ["exchange_token", "provider_token", "symbol"] {
        row[field] = Value::Null;
    }
}

async fn storage(db: &mut PgConnection, label: &str) {
    let sizes: Value = sqlx::query_scalar(
        "SELECT jsonb_build_object('database_bytes',pg_database_size(current_database()),
            'tables_bytes',sum(pg_table_size(relid)),'index_bytes',sum(pg_indexes_size(relid)),
            'estimated_live_rows',sum(n_live_tup),'estimated_dead_rows',sum(n_dead_tup),
            'wal_lsn',pg_current_wal_insert_lsn()::text)
         FROM pg_stat_user_tables WHERE schemaname IN ('reference','source','instrument','ops')",
    )
    .fetch_one(db)
    .await
    .unwrap();
    println!("REFERENCE_MATRIX_STORAGE {label} {sizes}");
}

fn process_usage(writer_pid: i32) -> Value {
    let script = format!(
        "Get-Process -Id {},{} | Select-Object Id,CPU,WorkingSet64,PeakWorkingSet64 | ConvertTo-Json -Compress",
        std::process::id(),
        writer_pid
    );
    let output = Command::new("powershell.exe")
        .args(["-NoProfile", "-Command", &script])
        .output()
        .unwrap();
    assert!(output.status.success());
    serde_json::from_slice(&output.stdout).unwrap()
}

async fn fact_count(db: &mut PgConnection) -> (i64, i64, i64, i64) {
    sqlx::query_as("SELECT (SELECT count(*) FROM instrument.contract_specification),
           (SELECT count(*) FROM instrument.listing_terms),(SELECT count(*) FROM instrument.lifecycle),
           (SELECT count(*) FROM instrument.identifier_assignment)")
        .fetch_one(db).await.unwrap()
}

async fn observed_publication(
    writer: &mut PgConnection,
    path: &Path,
    input: &Path,
    readers: (&PgConnectOptions, &ReadKeys),
    label: &str,
) -> parity_db::reference::publication::Receipt {
    let Readers { ready, stop, task } = Readers::start(readers.0, readers.1, 8, None);
    ready.await.unwrap();
    let receipt = publish(writer, input, path).await;
    stop.store(true, Ordering::Relaxed);
    report(label, 8, task.join().unwrap());
    receipt
}

async fn incremental(
    writer: &mut PgConnection,
    admin: &mut PgConnection,
    path: &Path,
    rows: usize,
    readers: (&PgConnectOptions, &ReadKeys),
) {
    let before = fact_count(admin).await;
    let unchanged = file(
        path,
        "unchanged.jsonl",
        manifest("unchanged", 4, None),
        (0..rows).map(make),
    );
    println!(
        "REFERENCE_INCREMENTAL no-change {}",
        serde_json::to_string(
            &observed_publication(writer, path, &unchanged, readers, "unchanged-facts").await
        )
        .unwrap()
    );
    assert_eq!(
        before,
        fact_count(admin).await,
        "unchanged assertions created history"
    );
    for (stage, percent) in [1, 10, 50, 100].into_iter().enumerate() {
        let count = rows * percent / 1000;
        let day = stage as u8 + 5;
        let revision = format!("changes-{percent}");
        let change = file(
            path,
            &format!("{revision}.jsonl"),
            manifest(&revision, day, None),
            (0..count).map(|i| {
                let mut row = make(i);
                row["lot_size"] = json!((40 + stage).to_string());
                row["price_tick"] = json!("0.01");
                if row["kind"] == "option" {
                    row["strike"] = json!((111 + i).to_string());
                    row["expiry_date"] = json!("2026-12-09");
                }
                row
            }),
        );
        let receipt = if percent == 100 {
            observed_publication(writer, path, &change, readers, "incremental-10pct").await
        } else {
            publish(writer, &change, path).await
        };
        println!(
            "REFERENCE_INCREMENTAL {percent} {}",
            serde_json::to_string(&receipt).unwrap()
        );
    }
    let mut old = make(0);
    expire(&mut old, 9);
    let mut added = make(rows + 100);
    added["exchange_token"] = json!("et-0");
    added["provider_token"] = json!("pt-0");
    let replace = file(
        path,
        "introduce-expire-reuse.jsonl",
        manifest("replace", 9, None),
        [old, added.clone()],
    );
    let replaced = publish(writer, &replace, path).await;
    assert_eq!(replaced.new_contracts, 1);
    println!(
        "REFERENCE_INCREMENTAL introduce-expire-reuse {}",
        serde_json::to_string(&replaced).unwrap()
    );
    added["quantity_freeze"] = json!("4000");
    let correction = file(
        path,
        "correct.jsonl",
        manifest("replace", 9, Some(&replaced.sha256)),
        [added],
    );
    let fixed = publish(writer, &correction, path).await;
    assert_eq!(fixed.new_contracts, 0);
    println!(
        "REFERENCE_INCREMENTAL correction {}",
        serde_json::to_string(&fixed).unwrap()
    );
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(writer)
        .await
        .unwrap();
    storage(admin, "after-generations").await;
    let maintenance = Instant::now();
    sqlx::query(
        "VACUUM (ANALYZE) instrument.identifier_assignment,instrument.contract_specification,
                    instrument.listing_terms,instrument.lifecycle",
    )
    .execute(&mut *admin)
    .await
    .unwrap();
    println!("REFERENCE_VACUUM_MS {}", elapsed_ms(maintenance.elapsed()));
    storage(admin, "after-vacuum").await;
}

async fn scheduler_probe() {
    let mut samples = Vec::with_capacity(40);
    let start = Instant::now();
    for step in 1..=40 {
        let due = start + Duration::from_millis(37) * step;
        tokio::time::sleep_until(due.into()).await;
        samples.push(elapsed_ms(Instant::now().saturating_duration_since(due)));
    }
    println!(
        "REFERENCE_SCHEDULER_ONLY {}",
        json!({"samples":samples.len(),"p50_p95_p99_max_ms":summary(samples)})
    );
}

#[tokio::test]
#[ignore = "run scripts/test-db.ps1 -ReferenceMatrix"]
async fn reference_matrix() {
    let rows: usize = std::env::var("PARITY_REFERENCE_BENCHMARK_ROWS")
        .unwrap()
        .parse()
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (options, mut admin) = bootstrap(path).await;
    let mut writer = role(&options, "parity_test_ingest").await;
    sqlx::query("SET application_name='parity-matrix-writer'")
        .execute(&mut writer)
        .await
        .unwrap();
    let indexes = file(
        path,
        "indexes",
        manifest("indexes", 1, None),
        (0..100).map(|n| index(n, "v1")).chain([member(true, None)]),
    );
    publish(&mut writer, &indexes, path).await;
    let seeds = file(
        path,
        "seeds",
        manifest("seed", 2, None),
        (rows..rows + 100).map(|i| {
            let mut row = contract(i, "index:index-0", "option");
            diversify_expiry(&mut row, i);
            if i >= rows + 90 {
                expire(&mut row, 2);
            }
            row
        }),
    );
    let seed = publish(&mut writer, &seeds, path).await;
    let (instrument,listing,underlying): (Uuid,Uuid,Uuid) =
        sqlx::query_as("SELECT instrument_id,listing_id,underlying_id FROM instrument.derivative_contract WHERE continuity_key=$1")
        .bind(format!("key-{rows}")).fetch_one(&mut admin).await.unwrap();
    let (provider_namespace, segment): (Uuid, Uuid) =
        sqlx::query_as("SELECT md5('provider-token')::uuid,md5('reference-fixture-segment')::uuid")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    let keys = ReadKeys {
        instrument,
        listing,
        underlying,
        provider_namespace,
        segment,
        alias: format!("pt-{rows}"),
        recorded: recorded(&mut admin, seed.version.unwrap()).await,
    };
    let input = file(
        path,
        "matrix.jsonl",
        manifest("initial", 3, None),
        (0..rows).map(make),
    );
    let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut writer)
        .await
        .unwrap();
    let before = process_usage(writer_pid);
    let Readers { ready, stop, task } = Readers::start(&options, &keys, 8, None);
    ready.await.unwrap();
    sqlx::query("RESET ROLE").execute(&mut admin).await.unwrap();
    let (initial, waits) = tokio::join!(
        async {
            let result = publish(&mut writer, &input, path).await;
            stop.store(true, Ordering::Relaxed);
            result
        },
        stats_watch(&mut admin, &stop)
    );
    report("concurrent", 8, task.join().unwrap());
    println!("REFERENCE_WAITS {}", json!(waits));
    println!(
        "REFERENCE_PROCESS {}",
        json!({"before":before,"after":process_usage(writer_pid)})
    );
    println!(
        "REFERENCE_MATRIX_PUBLICATION {}",
        serde_json::to_string(&initial).unwrap()
    );
    sqlx::raw_sql("ANALYZE instrument.derivative_contract; ANALYZE instrument.contract_specification; ANALYZE instrument.lifecycle; ANALYZE instrument.identifier_assignment")
        .execute(&mut admin).await.unwrap();
    for lanes in [1, 8, 32, 64] {
        let Readers { ready, task, .. } =
            Readers::start(&options, &keys, lanes, Some(Duration::from_secs(4)));
        ready.await.unwrap();
        report("idle", lanes, task.join().unwrap());
    }
    let handshake = Instant::now();
    let mut inventory = role(&options, "parity_test_app").await;
    println!(
        "REFERENCE_NEW_CONNECTION_MS {}",
        elapsed_ms(handshake.elapsed())
    );
    let start = Instant::now();
    let contracts: i64 = sqlx::query_scalar("SELECT count(*) FROM instrument.derivative_contract")
        .fetch_one(&mut inventory)
        .await
        .unwrap();
    println!(
        "REFERENCE_INVENTORY_SCAN {}",
        json!({"client_ms":elapsed_ms(start.elapsed()),"contracts":contracts})
    );
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(&mut writer)
        .await
        .unwrap();
    storage(&mut admin, "after-initial").await;
    let replay =
        observed_publication(&mut writer, path, &input, (&options, &keys), "exact-replay").await;
    assert_eq!(replay.outcome, "replayed");
    println!(
        "REFERENCE_MATRIX_REPLAY {}",
        serde_json::to_string(&replay).unwrap()
    );
    incremental(&mut writer, &mut admin, path, rows, (&options, &keys)).await;
    scheduler_probe().await;
    println!("REFERENCE_MATRIX_PEAK {}", peak_working_set());
}
