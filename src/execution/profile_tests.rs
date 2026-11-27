use super::*;
use crate::execution::IntakeProfile;
use std::sync::atomic::{AtomicBool, Ordering};

struct Offer {
    scheduling: Duration,
    total: Duration,
    scheduled: Duration,
    outcome: Result<(Receipt, IntakeProfile)>,
}

type IntakeStage = (&'static str, fn(&IntakeProfile) -> Duration);

fn dist(values: impl IntoIterator<Item = Duration>) -> serde_json::Value {
    let mut us: Vec<_> = values
        .into_iter()
        .map(|value| value.as_micros() as u64)
        .collect();
    us.sort_unstable();
    let quantile = |p: usize| {
        us.get((us.len() * p).div_ceil(100).saturating_sub(1))
            .copied()
    };
    serde_json::json!({"n":us.len(),"p50_us":quantile(50),"p95_us":quantile(95),"p99_us":quantile(99),"max_us":us.last()})
}

pub(super) async fn run(
    admin: &PgPool,
    mock: &PgPool,
    engine: &Engine<SyntheticBroker>,
    instrument: Uuid,
    listing: Uuid,
    provider: Uuid,
) {
    println!("EXECUTION_BENCH_PROCESS pid={}", std::process::id());
    sqlx::query(
        "CREATE TABLE synthetic_broker.execution_sink(
        id uuid PRIMARY KEY,aggregate uuid NOT NULL,sequence bigint NOT NULL,
        payload jsonb NOT NULL, UNIQUE(aggregate,sequence))",
    )
    .execute(mock)
    .await
    .unwrap();
    let rates = if let Ok(value) = std::env::var("PARITY_EXECUTION_PROFILE_RATE") {
        let count = std::env::var("PARITY_EXECUTION_PROFILE_COUNT")
            .ok()
            .map_or(200, |n| n.parse::<usize>().unwrap());
        vec![(value.parse::<u64>().unwrap(), count)]
    } else {
        vec![(25, 75), (100, 200), (200, 280)]
    };
    let slow = std::env::var_os("PARITY_EXECUTION_PROFILE_SLOW").is_some();
    if let Some(path) = std::env::var_os("PARITY_EXECUTION_PROFILE_START") {
        println!("EXECUTION_PROFILE_READY pid={}", std::process::id());
        tokio::time::timeout(Duration::from_secs(90), async {
            while !std::path::Path::new(&path).exists() {
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap();
    }
    for (cell, (rate, count)) in rates.into_iter().enumerate() {
        let mut accounts = Vec::new();
        for id in 0..8 {
            accounts
                .push(add_account(admin, 300 + (cell * 16 + id) as u128, listing, provider).await);
        }
        let first = Instant::now() + Duration::from_millis(50);
        let offered = (0..count).map(|n| {
            let (a, actor) = accounts[n % accounts.len()];
            async move {
                let scheduled = first + Duration::from_nanos(n as u64 * 1_000_000_000 / rate);
                tokio::time::sleep_until(scheduled.into()).await;
                let start = Instant::now();
                let outcome = engine
                    .accept_detailed(actor, place(a, instrument, listing, Side::Buy))
                    .await;
                let end = Instant::now();
                Offer {
                    scheduling: start - scheduled,
                    total: end - start,
                    scheduled: end - scheduled,
                    outcome,
                }
            }
        });
        let source_done = AtomicBool::new(false);
        let dispatch_done = AtomicBool::new(false);
        let before = engine.store.busy_refusals();
        let (before_local, before_broker) = ledger_counts(admin, mock).await;
        let wal_before: String = sqlx::query_scalar("SELECT pg_current_wal_insert_lsn()::text")
            .fetch_one(admin)
            .await
            .unwrap();
        let load = async {
            let result = futures_util::future::join_all(offered).await;
            source_done.store(true, Ordering::Relaxed);
            result
        };
        let driver = async {
            let mut profiles = Vec::new();
            loop {
                let profile = engine.work_once().await.unwrap();
                if profile.result == Step::Idle {
                    if source_done.load(Ordering::Relaxed) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                } else {
                    assert_eq!(profile.result, Step::Recorded);
                    profiles.push(profile);
                }
            }
            dispatch_done.store(true, Ordering::Relaxed);
            (profiles, first.elapsed())
        };
        let subscriber = async {
            let mut held = None;
            let mut duplicate = 0;
            let mut ages = Vec::new();
            let mut outage = Duration::ZERO;
            let mut idle = 0;
            let mut empty_polls = 0;
            let mut claims = Vec::new();
            let mut visible_to_claim = Vec::new();
            let mut application = Vec::new();
            let mut ack = Vec::new();
            loop {
                let poll = Instant::now();
                let deliveries = engine
                    .store
                    .claim_outbox(if slow { 8 } else { 32 }, Duration::from_millis(700))
                    .await
                    .unwrap();
                if deliveries.is_empty() {
                    empty_polls += 1;
                    if dispatch_done.load(Ordering::Relaxed) && held.is_none() {
                        break;
                    }
                    assert!(idle < 300, "subscriber did not recover claimed events");
                    idle += 1;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    continue;
                }
                claims.push(poll.elapsed());
                let claimed = Utc::now();
                visible_to_claim.extend(
                    deliveries
                        .iter()
                        .map(|event| (claimed - event.recorded_at).to_std().unwrap()),
                );
                idle = 0;
                if slow {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                let sink = Instant::now();
                let mut tx = mock.begin().await.unwrap();
                let mut inserted_at = Vec::with_capacity(deliveries.len());
                for event in &deliveries {
                    let inserted = sqlx::query(
                        "INSERT INTO synthetic_broker.execution_sink VALUES($1,$2,$3,$4)
                         ON CONFLICT(id) DO NOTHING",
                    )
                    .bind(event.id)
                    .bind(event.order_id)
                    .bind(event.sequence)
                    .bind(&event.payload)
                    .execute(&mut *tx)
                    .await
                    .unwrap()
                    .rows_affected()
                        != 0;
                    if inserted {
                        inserted_at.push(event.recorded_at);
                    } else {
                        let same:bool=sqlx::query_scalar(
                            "SELECT aggregate=$2 AND sequence=$3 AND payload=$4 FROM synthetic_broker.execution_sink WHERE id=$1",
                        ).bind(event.id).bind(event.order_id).bind(event.sequence).bind(&event.payload)
                            .fetch_one(&mut *tx).await.unwrap();
                        assert!(same);
                        duplicate += 1;
                    }
                }
                tx.commit().await.unwrap();
                application.push(sink.elapsed());
                let committed = Utc::now();
                ages.extend(
                    inserted_at
                        .into_iter()
                        .map(|recorded| (committed - recorded).to_std().unwrap()),
                );
                for event in &deliveries {
                    if !ages.is_empty() && held.is_none() && outage.is_zero() {
                        held = Some((event.id, Instant::now()));
                        continue;
                    }
                    let ack_start = Instant::now();
                    let confirmed = engine
                        .store
                        .acknowledge_outbox(event.id, event.claim)
                        .await
                        .unwrap();
                    ack.push(ack_start.elapsed());
                    if let Some((id, at)) = held
                        && id == event.id
                        && confirmed
                    {
                        outage = at.elapsed();
                        held = None;
                    }
                }
            }
            assert!(!outage.is_zero() && duplicate >= 1);
            (
                ages,
                duplicate,
                outage,
                serde_json::json!({
                    "empty_polls":empty_polls,"nonempty_claim_round_trip":dist(claims),
                    "record_to_claim":dist(visible_to_claim),"sink_transaction":dist(application),
                    "ack_round_trip":dist(ack)
                }),
            )
        };
        let monitor = async {
            let (mut queue, mut waits, mut connections) = (0, 0, 0);
            while !dispatch_done.load(Ordering::Relaxed) {
                let sample: (i64, i64, i64) = sqlx::query_as(
                    "SELECT (SELECT count(*) FROM execution.command WHERE state='accepted'),
                     count(*) FILTER(WHERE wait_event_type='Lock'),
                     count(*) FILTER(WHERE backend_type='client backend')
                     FROM pg_stat_activity WHERE datname=current_database()",
                )
                .fetch_one(admin)
                .await
                .unwrap();
                queue = queue.max(sample.0);
                waits = waits.max(sample.1);
                connections = connections.max(sample.2);
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            (queue, waits, connections)
        };
        let (
            offers,
            (steps, elapsed),
            (ages, duplicates, recovery, subscriber_stages),
            (peak, waits, connections),
        ) = tokio::time::timeout(Duration::from_secs(50), async {
            tokio::join!(load, driver, subscriber, monitor)
        })
        .await
        .unwrap();
        let cluster_wal_bytes: i64 = sqlx::query_scalar(
            "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint",
        )
        .bind(wal_before)
        .fetch_one(admin)
        .await
        .unwrap();
        let completed = offers.iter().filter(|o| o.outcome.is_ok()).count();
        let refused = offers
            .iter()
            .filter(|o| {
                o.outcome.as_ref().err().is_some_and(|e| {
                    e.is::<Denial>() && e.downcast_ref::<Denial>() == Some(&Denial::Busy)
                })
            })
            .count();
        assert_eq!(offers.len(), completed + refused);
        assert_eq!(completed, steps.len());
        assert_eq!(ages.len(), 3 * completed);
        let (after_local, after_broker) = ledger_counts(admin, mock).await;
        let expected = i64::try_from(completed).unwrap();
        let totals = std::array::from_fn::<_, 5, _>(|i| after_local[i] - before_local[i]);
        let mutations = after_broker - before_broker;
        assert_eq!(
            totals,
            [expected, expected, expected, expected, 3 * expected]
        );
        assert_eq!(mutations, expected);
        let after = engine.store.busy_refusals();
        let [armed, pending, outbox] = std::array::from_fn(|i| after[i] - before[i]);
        let profiles: Vec<_> = offers
            .iter()
            .filter_map(|o| o.outcome.as_ref().ok().map(|(_, p)| p))
            .collect();
        let stages: [IntakeStage; 13] = [
            ("canonicalize", |p| p.canonicalize),
            ("acquire", |p| p.acquire),
            ("begin", |p| p.begin),
            ("account_lock", |p| p.account_lock),
            ("authorization", |p| p.authorization),
            ("idempotency", |p| p.idempotency),
            ("budget", |p| p.budget),
            ("resolve", |p| p.resolve),
            ("financial", |p| p.financial),
            ("order", |p| p.order),
            ("command", |p| p.command),
            ("outbox", |p| p.outbox),
            ("commit", |p| p.commit),
        ];
        let by_stage: serde_json::Map<_, _> = stages
            .into_iter()
            .map(|(name, read)| (name.to_owned(), dist(profiles.iter().map(|p| read(p)))))
            .collect();
        println!(
            "EXECUTION_PROFILE {}",
            serde_json::json!({
                "offered_rate":rate,"offered":count,"completed":completed,"refused_busy":refused,
                "durably_accepted":totals[0],"dispatch_attempts":totals[1],
                "broker_acknowledgements":totals[2],"broker_mutations":mutations,
                "execution_reports":totals[3],"outbox_events":totals[4],
                "validation_rejections":offers.len()-completed-refused,"slow_subscriber":slow,
                "busy_armed":armed,"busy_pending":pending,"busy_outbox":outbox,"busy_admission":refused as u64-armed-pending-outbox,
                "elapsed_ms":elapsed.as_millis() as u64,"peak_queue":peak,"lock_wait_snapshot_peak":waits,
                "connection_snapshot_peak":connections,"subscriber_events":ages.len(),"duplicate_deliveries":duplicates,
                "cluster_wal_bytes":cluster_wal_bytes,"subscriber_stages":subscriber_stages,
                "subscriber_recovery_us":recovery.as_micros() as u64,
                "after_dispatch":dist(offers.iter().filter(|o|o.outcome.is_ok()).map(|o|o.total)),
                "scheduled":dist(offers.iter().map(|o|o.scheduled)),"scheduling":dist(offers.iter().map(|o|o.scheduling)),
                "dispatch_age":dist(steps.iter().map(|p|p.queued)),
                "arm_tx":dist(steps.iter().map(|p|p.arm)),"send_fence":dist(steps.iter().map(|p|p.fence)),
                "broker":dist(steps.iter().map(|p|p.broker)),"persist":dist(steps.iter().map(|p|p.persist)),
                "subscriber_age":dist(ages),"admission_stages":by_stage,
            })
        );
    }
    let invalid: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT aggregate FROM synthetic_broker.execution_sink
         GROUP BY aggregate HAVING min(sequence)<>1 OR max(sequence)<>count(*)) invalid",
    )
    .fetch_one(mock)
    .await
    .unwrap();
    assert_eq!(invalid, 0);
    check_financial_oracle(admin, mock).await;
}

async fn ledger_counts(admin: &PgPool, mock: &PgPool) -> ([i64; 5], i64) {
    let (commands,arms,acknowledgements,reports,outbox)=sqlx::query_as(
        "SELECT (SELECT count(*) FROM execution.command),
         (SELECT count(*) FROM execution.dispatch_attempt),
         (SELECT count(*) FROM execution.command WHERE state='resolved' AND disposition='broker_accepted'),
         (SELECT count(*) FROM execution.broker_evidence),
         (SELECT count(*) FROM execution.outbox)",
    ).fetch_one(admin).await.unwrap();
    let mutations = sqlx::query_scalar("SELECT count(*) FROM synthetic_broker.mutations")
        .fetch_one(mock)
        .await
        .unwrap();
    (
        [commands, arms, acknowledgements, reports, outbox],
        mutations,
    )
}
