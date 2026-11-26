use std::{
    env,
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use chrono::{DateTime, TimeDelta, Utc};
use parity_db::{
    analytics::{Clock, Method, SeriesKey, Timeframe},
    history::{
        Access, Backfill, DrainOptions, Evidence, Frame, GapReason, GapRepair, GrantUse,
        HistoricalReader, History, HistoryError, HistoryEvent, HistoryService, Item, ObservationId,
        ObservationKind, ObservationRecord, Payload, Quality, ReadRequest, SegmentOptions, Shape,
        StoredObservation, stream_capture, synthetic::Fixture,
    },
    market_data::{self as md, Decimal, Level, Times, TradingStatus},
};
use serde_json::json;
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions, types::Json};
use uuid::Uuid;

#[path = "history_core/chain.rs"]
mod chain;
#[path = "history_core/lifecycle.rs"]
mod lifecycle;
#[path = "history_core/rebuild.rs"]
mod rebuild;
#[path = "history_core/same_feed.rs"]
mod same_feed;

const USES: [GrantUse; 12] = [
    GrantUse::Receive,
    GrantUse::Process,
    GrantUse::PersistRaw,
    GrantUse::Derive,
    GrantUse::Retain,
    GrantUse::QueryRaw,
    GrantUse::QueryDerived,
    GrantUse::Display,
    GrantUse::Export,
    GrantUse::Archive,
    GrantUse::Backup,
    GrantUse::Restore,
];
const KEY: [u8; 32] = [67; 32]; // Isolated fixture only.
const SECOND: Timeframe = Timeframe::Seconds(1);

#[tokio::test]
#[ignore = "requires the lifecycle harness to restore the aged database"]
async fn isolated_restored_history() -> Result<()> {
    let store: PgConnectOptions = env::var("PARITY_HISTORY_SLICE_URL")?.parse()?;
    let auth: PgConnectOptions = env::var("PARITY_HISTORY_AUTHORITY_URL")?.parse()?;
    let mut db = PgConnection::connect_with(&store).await?;
    let (Json(series), from, until): (Json<SeriesKey>, DateTime<Utc>, DateTime<Utc>) =
        sqlx::query_as(
            "SELECT s.series,e.from_at,e.until_at FROM history_slice.stream s
         JOIN history_slice.epoch e ON e.stream=s.id
         WHERE s.series->>'method'='LastPrice' AND e.from_at='2025-04-02T09:00:00Z'
           AND NOT (e.manifest ? 'backfill')",
        )
        .fetch_one(&mut db)
        .await?;
    let owner = access(Uuid::new_v4(), "synthetic-internal", &[series], &USES);
    let svc = HistoryService::connect(store, auth, KEY).await?;
    svc.ready().await?;
    assert!(matches!(
        svc.read(
            &owner,
            request(series, Shape::Raw(ObservationKind::Trade), from, until, 10),
            None
        )
        .await,
        Err(HistoryError::Denied)
    ));
    assert_eq!(
        svc.read(
            &owner,
            request(series, Shape::Latest(SECOND), from, until, 10),
            None
        )
        .await?
        .items
        .len(),
        10
    );
    Ok(())
}

fn access(account: Uuid, scope: &str, series: &[SeriesKey], uses: &[GrantUse]) -> Access {
    Access::new(account, scope.into(), series.into(), uses.into()).unwrap()
}

fn request(
    series: SeriesKey,
    shape: Shape,
    from: DateTime<Utc>,
    until: DateTime<Utc>,
    limit: u16,
) -> ReadRequest {
    ReadRequest {
        version: 1,
        series,
        shape,
        from,
        until,
        limit,
    }
}

async fn setup_grants(db: &mut PgConnection) -> Result<()> {
    sqlx::raw_sql(include_str!("../migrations/0001_reference_source.sql"))
        .execute(&mut *db)
        .await?;
    let src = md::synthetic::SOURCE;
    sqlx::query("INSERT INTO source.provider (id,code,name) VALUES ($1,'par2','Synthetic source')")
        .bind(src.provider)
        .execute(&mut *db)
        .await?;
    sqlx::query("INSERT INTO source.dataset (id,provider_id,code,description) VALUES ($1,$2,'par2-history','Synthetic history')")
        .bind(src.dataset).bind(src.provider).execute(&mut *db).await?;
    sqlx::query(
        "INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
         SELECT $1,code,'synthetic-internal','allow','fixture-permission',
           tstzrange(statement_timestamp()-interval '1 day',NULL,'[)') FROM unnest($2::text[]) AS code
         UNION ALL
         SELECT $1,'export','synthetic-internal','allow','fixture-expired',
           tstzrange(statement_timestamp()-interval '2 days',statement_timestamp()-interval '1 day','[)')",
    ).bind(src.dataset).bind([
        "receive", "process", "persist-raw", "derive", "retain", "query-raw", "query-derived",
    ].as_slice()).execute(&mut *db).await?;
    Ok(())
}

async fn normalized_page(
    service: &HistoryService,
    owner: &Access,
    r: ReadRequest,
) -> Result<Vec<ObservationRecord>> {
    let mut out = Vec::new();
    let mut next = None;
    loop {
        let page = service.read(owner, r, next.as_deref()).await?;
        for item in page.items {
            let Item::Raw(StoredObservation::Normalized(observation)) = item else {
                panic!("unexpected record")
            };
            out.push(*observation);
        }
        next = page.next;
        if next.is_none() {
            return Ok(out);
        }
        anyhow::ensure!(
            out.len() <= 100_000,
            "fixture pagination exceeded its workload limit"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a disposable TimescaleDB and a disposable source-authority database"]
async fn isolated_history_core() -> Result<()> {
    let cfg: PgConnectOptions = env::var("PARITY_HISTORY_SLICE_URL")?.parse()?;
    let auth: PgConnectOptions = env::var("PARITY_HISTORY_AUTHORITY_URL")?.parse()?;
    let evidence_path = env::var("PARITY_HISTORY_EVIDENCE_DIR")?;
    let mut authority = PgConnection::connect_with(&auth).await?;
    setup_grants(&mut authority).await?;
    let mut store = History::connect(cfg.clone()).await?;
    store.migrate().await?;
    let mut inspect = PgConnection::connect_with(&cfg).await?;
    let service = HistoryService::connect(cfg.clone(), auth.clone(), KEY).await?;
    service.ready().await?;
    rebuild::verify(&service, &cfg, &mut store).await?;
    same_feed::verify(&service, &cfg, Path::new(&evidence_path)).await?;
    chain::verify(&service, &cfg, Path::new(&evidence_path)).await?;
    let start = DateTime::parse_from_rfc3339("2025-04-02T09:00:00Z")?.to_utc();
    let end = start + TimeDelta::seconds(32);
    let n = 3_000;
    let mut mix = Fixture::with_method(
        Uuid::new_v4(),
        Uuid::new_v4(),
        None,
        start,
        end,
        Method::LastPrice,
        vec![SECOND, Timeframe::Seconds(5)],
    )?;
    let mut index = Fixture::with_method(
        Uuid::new_v4(),
        Uuid::new_v4(),
        None,
        start,
        end,
        Method::Index,
        vec![SECOND],
    )?;
    let series = [mix.epoch.series, index.epoch.series];
    let account = Uuid::new_v4();
    let owner = access(account, "synthetic-internal", &series, &USES);
    let derived = access(
        account,
        "synthetic-internal",
        &series,
        &[GrantUse::QueryDerived],
    );
    let other = access(Uuid::new_v4(), "synthetic-internal", &series, &USES);
    let wrong_scope = access(account, "other-scope", &series, &USES);
    let mut alien = series[0];
    alien.instrument = Uuid::new_v4();
    assert_eq!(
        service.authorize(&owner, alien, GrantUse::QueryRaw).await,
        Err(HistoryError::Denied)
    );
    alien = series[0];
    alien.source.dataset = Uuid::new_v4();
    let dataset_account = access(account, "synthetic-internal", &[alien], &USES);
    assert_eq!(
        service
            .authorize(&dataset_account, alien, GrantUse::QueryRaw)
            .await,
        Err(HistoryError::Denied)
    );
    for (a, operation) in [
        (&wrong_scope, GrantUse::QueryRaw),
        (&owner, GrantUse::Export),
        (&owner, GrantUse::Display),
    ] {
        assert_eq!(
            service.authorize(a, series[0], operation).await,
            Err(HistoryError::Denied)
        );
    }
    let grant = service
        .admit_capture(&owner, series[0], true, true)
        .await?
        .unwrap();
    let evidence = Evidence {
        currency: Some(Uuid::from_u128(0x123)),
        multiplier: Some(Decimal::new(125, 2)),
        permission: grant,
        quality: Quality::Observed,
    };
    let tmp = tempfile::tempdir()?;
    let segment = SegmentOptions {
        segment_bytes: 32 * 1024,
        max_segments: 128,
        group_frames: 48,
        age_ms: 25,
    };
    let mut baseline = Fixture::with_method(
        mix.epoch.stream,
        Uuid::new_v4(),
        None,
        start,
        end,
        Method::LastPrice,
        vec![SECOND, Timeframe::Seconds(5)],
    )?;
    let sample_base = baseline
        .mixed(n, 100, evidence, None)
        .context("baseline mix")?;
    let path = tmp.path().join("mix");
    let (spool, capture) = stream_capture(&path, mix.epoch.clone(), 4096, segment, |_| {})?;
    let full = Instant::now();
    let sample_mix = mix
        .mixed(n, 100, evidence, Some(&capture))
        .context("captured mix")?;
    let through = capture.finish(true)?;
    let mut profiles = Vec::new();
    let report = spool
        .drain_authorized(
            cfg.clone(),
            DrainOptions {
                batch_frames: 31,
                ..DrainOptions::default()
            },
            &service,
            &owner,
            |event| profiles.push(event),
        )
        .await
        .context("drain mixed observations")?;
    let total_seconds = full.elapsed().as_secs_f64();
    assert_eq!(sample_base.candle_count, sample_mix.candle_count);
    assert!(
        report.reclaimed_segments > 1 && report.sealed && report.gap.is_none(),
        "{report:?}"
    );
    assert_eq!(report.database_acknowledged_frames, through);
    assert_eq!(report.verified_trade_frames, 749);
    let replay = spool
        .drain_authorized(
            cfg.clone(),
            DrainOptions::default(),
            &service,
            &owner,
            |_| {},
        )
        .await?;
    assert_eq!(replay.through, report.through);
    assert_eq!(replay.reclaimed_segments, 0);
    std::fs::write(
        Path::new(&evidence_path).join("mixed.json"),
        serde_json::to_vec_pretty(
            &json!({"baseline":sample_base,"mixed":sample_mix,"drain":report,"complete_seconds":total_seconds}),
        )?,
    )?;
    std::fs::write(
        Path::new(&evidence_path).join("mixed-profiles.json"),
        serde_json::to_vec(&profiles)?,
    )?;

    let path = tmp.path().join("index");
    let (spool, capture) = stream_capture(&path, index.epoch.clone(), 32, segment, |_| {})?;
    index.mixed(12, 10, evidence, Some(&capture))?;
    capture.finish(true)?;
    spool
        .drain_authorized(
            cfg.clone(),
            DrainOptions::default(),
            &service,
            &owner,
            |_| {},
        )
        .await?;
    let indexes = normalized_page(
        &service,
        &owner,
        request(series[1], Shape::Raw(ObservationKind::Index), start, end, 3),
    )
    .await?;
    assert_eq!(indexes.len(), 12);
    assert!(
        series[1].listing.is_none()
            && indexes
                .iter()
                .all(|r| r.payload == (Payload::Index { value: 250 }))
    );
    benchmark_chart(
        &service,
        &owner,
        &cfg,
        &mut inspect,
        &index.epoch,
        Path::new(&evidence_path),
        evidence,
    )
    .await?;

    let trades = request(
        series[0],
        Shape::Raw(ObservationKind::Trade),
        start,
        end,
        211,
    );
    let raw = normalized_page(&service, &owner, trades).await?;
    let expected_sequences: Vec<_> = (1..=n)
        .rev()
        .filter(|s| (*s > 1 && (*s - 1) % 12 == 0) || (*s - 1) % 12 >= 10)
        .collect();
    assert_eq!(raw.len(), expected_sequences.len());
    for (entry, sequence) in raw.iter().zip(expected_sequences) {
        assert_eq!(entry.sequence, Some(sequence));
        assert_eq!(
            entry.effective,
            start + TimeDelta::nanoseconds(((sequence - 1) * 10_000_000 + 123) as i64)
        );
        assert_eq!(entry.provider, None);
        assert_eq!(entry.received - entry.effective, TimeDelta::milliseconds(1));
        assert_eq!(
            entry.payload,
            Payload::Trade {
                price: -100,
                quantity: 2
            }
        );
        assert_eq!(entry.evidence, evidence);
    }
    let small = |kind| {
        request(
            series[0],
            Shape::Raw(kind),
            start,
            start + TimeDelta::seconds(1),
            19,
        )
    };
    for (kind, want) in [
        (ObservationKind::Session, Payload::Session { number: 1 }),
        (
            ObservationKind::InstrumentStatus,
            Payload::InstrumentStatus {
                status: TradingStatus::Open,
            },
        ),
        (
            ObservationKind::CumulativeVolume,
            Payload::CumulativeVolume { value: 7 },
        ),
        (
            ObservationKind::OpenInterest,
            Payload::OpenInterest { value: 0 },
        ),
        (
            ObservationKind::LastPrice,
            Payload::LastPrice { price: 100 },
        ),
        (
            ObservationKind::QuoteSnapshot,
            Payload::QuoteSnapshot {
                last: None,
                bid: Some(Level {
                    price: 90,
                    quantity: 3,
                }),
                ask: None,
                volume: None,
                interest: Some(0),
            },
        ),
        (
            ObservationKind::BestBidAsk,
            Payload::BestBidAsk {
                bid: Some(Level {
                    price: 90,
                    quantity: 3,
                }),
                ask: Some(Level {
                    price: 105,
                    quantity: 4,
                }),
            },
        ),
    ] {
        let obs = normalized_page(&service, &owner, small(kind)).await?;
        assert_eq!(obs.last().unwrap().payload, want);
    }
    let images = normalized_page(&service, &owner, small(ObservationKind::QuoteImage)).await?;
    assert!(matches!(
        images.last().unwrap().payload,
        Payload::QuoteImage {
            last: 100,
            volume: Some(6),
            interest: None,
            ..
        }
    ));
    let snapshots =
        normalized_page(&service, &owner, small(ObservationKind::DepthSnapshot)).await?;
    let updates = normalized_page(&service, &owner, small(ObservationKind::DepthUpdate)).await?;
    let Payload::DepthSnapshot { book, .. } = &snapshots.last().unwrap().payload else {
        panic!("no book")
    };
    let Payload::DepthUpdate { changes } = &updates.last().unwrap().payload else {
        panic!("no updates")
    };
    let mut bids: std::collections::BTreeMap<_, _> =
        book.bids.iter().map(|l| (l.price, l.quantity)).collect();
    for change in changes.iter() {
        assert_eq!(change.side, md::Side::Bid);
        if change.level.quantity == 0 {
            bids.remove(&change.level.price);
        } else {
            bids.insert(change.level.price, change.level.quantity);
        }
    }
    assert_eq!(bids.into_iter().collect::<Vec<_>>(), [(90, 3)]);

    let quality = service
        .read(
            &derived,
            request(series[0], Shape::QualityGaps, start, end, 30),
            None,
        )
        .await?;
    assert!(matches!(quality.items.first(), Some(Item::QualityGap(gap))
        if gap.kind == parity_db::analytics::GapKind::UnattributedVolume && gap.from < gap.until));
    let chart = request(series[0], Shape::Latest(SECOND), start, end, 1);
    let first = service.read(&owner, chart, None).await?;
    let cursor = first.next.as_deref().unwrap();
    assert!(matches!(
        service.read(&other, chart, Some(cursor)).await,
        Err(HistoryError::Cursor)
    ));
    let bad = String::from("a") + &cursor[1..];
    assert!(matches!(
        service.read(&owner, chart, Some(&bad)).await,
        Err(HistoryError::Cursor)
    ));
    assert!(matches!(
        service.read(&owner, trades, Some(cursor)).await,
        Err(HistoryError::Cursor)
    ));
    let token_body = hex::decode(cursor.split_once('.').unwrap().0)?;
    let mut expired: serde_json::Value = serde_json::from_slice(&token_body)?;
    expired["expires_at"] = 0.into();
    let expired = serde_json::to_vec(&expired)?;
    let signature = ring::hmac::sign(
        &ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &KEY),
        &expired,
    );
    let expired = format!(
        "{}.{}",
        hex::encode(expired),
        hex::encode(signature.as_ref())
    );
    assert!(matches!(
        service.read(&owner, chart, Some(&expired)).await,
        Err(HistoryError::Cursor)
    ));
    assert!(matches!(
        service.read(&derived, trades, None).await,
        Err(HistoryError::Denied)
    ));
    assert_eq!(
        service
            .discover(&derived, series[0].instrument, series[0].source, start, end)
            .await?[0]
            .frames,
        [SECOND, Timeframe::Seconds(5)]
    );

    let old_page = service.read(&owner, chart, Some(cursor)).await?;
    let Item::Candle(candle) = old_page.items[0] else {
        panic!("missing candle")
    };
    let mut backfill = mix.epoch.clone();
    backfill.predecessor = Some(backfill.epoch);
    backfill.epoch = Uuid::new_v4();
    backfill.catalog_generation = Uuid::new_v4();
    backfill.backfill = Some(Backfill {
        gap_epoch: None,
        evidence: Uuid::new_v4(),
    });
    let mut correction = Frame::data(
        None,
        vec![parity_db::analytics::HistoricalRevision {
            value: None,
            revision: 1,
            key: candle.revision.key,
        }],
    );
    correction.supersedes = Some(candle.edition - 1);
    assert!(matches!(
        service
            .persist(&owner, &mut store, &backfill, &[(1, correction.clone())])
            .await,
        Err(HistoryError::Conflict)
    ));
    assert!(store.confirmed(&backfill).await?.is_none());
    correction.supersedes = Some(candle.edition);
    let batch = [(1, correction), (2, Frame::close(None))];
    let (before, applied) = tokio::join!(service.read(&owner, chart, Some(cursor)), async {
        // Reader and writer share the same source authority but use independent database sessions.
        for _ in 0..20 {
            match service.persist(&owner, &mut store, &backfill, &batch).await {
                Err(HistoryError::Busy) => tokio::time::sleep(Duration::from_millis(5)).await,
                other => return other,
            }
        }
        Err(HistoryError::Busy)
    });
    if let Ok(before) = before {
        assert_eq!(before.items, old_page.items);
    }
    assert!(applied?.sealed);
    let restarted = HistoryService::connect(cfg.clone(), auth.clone(), KEY).await?;
    assert_eq!(
        restarted.read(&owner, chart, Some(cursor)).await?.items,
        old_page.items
    );
    assert_eq!(
        service
            .persist(&owner, &mut store, &backfill, &batch)
            .await?
            .through,
        2
    );
    let current = service
        .read(
            &owner,
            ReadRequest {
                limit: 100,
                ..chart
            },
            None,
        )
        .await?;
    assert!(!current.items.iter().any(
        |item| matches!(item, Item::Candle(value) if value.revision.key == candle.revision.key)
    ));
    let editions = service
        .read(
            &owner,
            request(series[0], Shape::Editions(SECOND), start, end, 100),
            None,
        )
        .await?;
    assert!(
        editions
            .items
            .iter()
            .any(|item| matches!(item, Item::Candle(value)
        if value.revision.key == candle.revision.key && value.revision.value.is_none()))
    );
    assert!(
        editions
            .items
            .iter()
            .any(|item| matches!(item, Item::Candle(value)
        if value.revision.key == candle.revision.key && value.revision.value.is_some()))
    );

    verify_gap_and_conflict(
        &service, &owner, &mut store, &mix.epoch, &backfill, evidence,
    )
    .await?;
    let status = service.status(&owner, series[0]).await?;
    assert!(status.visibility > 20 && status.unresolved_gaps == 1 && status.recorded_at.is_some());

    if env::var_os("PARITY_HISTORY_LIFECYCLE").is_some() {
        lifecycle::verify(
            &service,
            &owner,
            &cfg,
            &mut store,
            &mut inspect,
            &mix.epoch,
            (evidence, Path::new(&evidence_path)),
        )
        .await?;
    }
    let snapshot = service.read(&owner, trades, None).await?;
    sqlx::query(
        "UPDATE history_slice.stream SET retention_version=retention_version+1 WHERE id=$1",
    )
    .bind(mix.epoch.stream)
    .execute(&mut inspect)
    .await?;
    assert!(matches!(
        service.read(&owner, trades, snapshot.next.as_deref()).await,
        Err(HistoryError::Cursor)
    ));
    let snapshot = service.read(&owner, trades, None).await?;
    let mut held = inspect.begin().await?;
    sqlx::raw_sql("LOCK TABLE history_slice.observation IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *held)
        .await?;
    let (timed_out, refused) = tokio::join!(service.read(&owner, trades, None), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        service.read(&owner, trades, None).await
    });
    assert!(matches!(timed_out, Err(HistoryError::Deadline)));
    assert!(matches!(refused, Err(HistoryError::Busy)));
    let canceled = tokio::time::timeout(
        Duration::from_millis(50),
        service.read(&owner, trades, None),
    )
    .await;
    assert!(canceled.is_err());
    held.rollback().await?;
    assert!(!service.read(&owner, trades, None).await?.items.is_empty());
    sqlx::raw_sql("BEGIN;
        UPDATE source.dataset_permission SET recorded_during=tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
        WHERE use_code='query-raw' AND upper_inf(recorded_during);
        INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
        SELECT id,'query-raw','synthetic-internal','deny','fixture-revoked',tstzrange(transaction_timestamp(),NULL,'[)')
        FROM source.dataset; COMMIT;").execute(&mut authority).await?;
    assert!(matches!(
        service.read(&owner, trades, snapshot.next.as_deref()).await,
        Err(HistoryError::Denied)
    ));
    assert!(!service.read(&derived, chart, None).await?.items.is_empty());
    let mut blocked = Fixture::new(Uuid::new_v4(), Uuid::new_v4(), None, start, end)?;
    let blocked_access = access(
        account,
        "synthetic-internal",
        &[blocked.epoch.series],
        &USES,
    );
    assert_eq!(
        service
            .admit_capture(&blocked_access, blocked.epoch.series, true, true)
            .await?,
        Some(grant)
    );
    let (spool, capture) = stream_capture(
        &tmp.path().join("revoked"),
        blocked.epoch.clone(),
        64,
        SegmentOptions::default(),
        |_| {},
    )?;
    blocked.mixed(12, 10, evidence, Some(&capture))?;
    capture.finish(true)?;
    sqlx::raw_sql(
        "UPDATE source.dataset_permission
        SET recorded_during=tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
        WHERE use_code='persist-raw' AND upper_inf(recorded_during)",
    )
    .execute(&mut authority)
    .await?;
    let denied = spool
        .drain_authorized(
            cfg.clone(),
            DrainOptions::default(),
            &service,
            &blocked_access,
            |_| {},
        )
        .await
        .unwrap_err();
    assert_eq!(denied.downcast_ref(), Some(&HistoryError::Denied));
    assert!(store.confirmed(&blocked.epoch).await?.is_none());
    collect_storage(
        &mut inspect,
        Path::new(&evidence_path),
        mix.epoch.stream,
        start,
        end,
    )
    .await?;
    Ok(())
}

async fn benchmark_chart(
    service: &HistoryService,
    owner: &Access,
    cfg: &PgConnectOptions,
    db: &mut PgConnection,
    previous: &parity_db::history::Epoch,
    output: &Path,
    evidence: Evidence,
) -> Result<()> {
    let from = previous.until;
    let until = from + TimeDelta::seconds(1_100);
    let mut fixture = Fixture::with_method(
        previous.stream,
        Uuid::new_v4(),
        Some(previous.epoch),
        from,
        until,
        Method::Index,
        vec![SECOND],
    )?;
    let (spool, capture) = stream_capture(
        &output.join("chart-spool"),
        fixture.epoch.clone(),
        2048,
        SegmentOptions::default(),
        |_| {},
    )?;
    fixture.mixed(1_100, 1, evidence, Some(&capture))?;
    capture.finish(true)?;
    spool
        .drain_authorized(cfg.clone(), DrainOptions::default(), service, owner, |_| {})
        .await?;
    let query = request(previous.series, Shape::Latest(SECOND), from, until, 1_000);
    let mut rust_ms = Vec::new();
    let mut server_ms = Vec::new();
    let mut plan = None;
    let frontier: i64 = sqlx::query_scalar("SELECT visible FROM history_slice.stream WHERE id=$1")
        .bind(previous.stream)
        .fetch_one(&mut *db)
        .await?;
    let samples = if env::var_os("PARITY_HISTORY_LIFECYCLE").is_some() {
        200
    } else {
        40
    };
    for i in 0..5 + samples {
        let started = Instant::now();
        let page = service.read(owner, query, None).await?;
        let elapsed = started.elapsed().as_secs_f64() * 1_000.0;
        assert_eq!(page.items.len(), 1_000);
        assert!(page.next.is_some());
        if i == 0 {
            assert!(serde_json::to_vec(&page)?.len() <= 2 * 1024 * 1024);
        }
        let explain: Json<serde_json::Value> = sqlx::query_scalar(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
            SELECT start_at,value::text,edition,epoch FROM (
              SELECT DISTINCT ON (start_at) start_at,value,edition,epoch,tombstone FROM history_slice.candle
              WHERE stream=$1 AND start_at >= $2 AND start_at < $3
                AND visible <= $5 AND frame_code=$4
              ORDER BY start_at DESC,edition DESC
            ) latest WHERE NOT tombstone ORDER BY start_at DESC LIMIT 1001",
        )
        .bind(previous.stream)
        .bind(from)
        .bind(until)
        .bind(1_i16)
        .bind(frontier)
        .persistent(false)
        .fetch_one(&mut *db)
        .await?;
        if i >= 5 {
            rust_ms.push(elapsed);
            server_ms.push(explain.0[0]["Execution Time"].as_f64().unwrap());
        }
        plan = Some(explain.0);
    }
    rust_ms.sort_by(f64::total_cmp);
    server_ms.sort_by(f64::total_cmp);
    let full = service.read(owner, query, None).await?;
    for limit in [100, 500] {
        let request = ReadRequest { limit, ..query };
        let mut cursor = None;
        let mut collected = Vec::new();
        for _ in 0..(1_000 / limit) {
            let page = service.read(owner, request, cursor.as_deref()).await?;
            assert_eq!(page.items.len(), usize::from(limit));
            collected.extend(page.items);
            cursor = page.next;
            assert!(cursor.is_some());
        }
        assert_eq!(collected, full.items);
    }
    std::fs::write(
        output.join("chart-1000.json"),
        serde_json::to_vec_pretty(
            &json!({"rows":1_000,"warmup":5,"samples":samples,"rust_ms":rust_ms,"server_execute_ms":server_ms,
            "plan":plan}),
        )?,
    )?;
    Ok(())
}

async fn verify_gap_and_conflict(
    service: &HistoryService,
    owner: &Access,
    store: &mut History,
    original: &parity_db::history::Epoch,
    parent: &parity_db::history::Epoch,
    evidence: Evidence,
) -> Result<()> {
    let mut gap = original.clone();
    gap.epoch = Uuid::new_v4();
    gap.predecessor = Some(parent.epoch);
    gap.from = original.until;
    gap.until = gap.from + TimeDelta::seconds(3);
    let missing = GapRepair {
        scope: Uuid::new_v4(),
        first: 1,
        last: 1,
    };
    let mut declaration = Frame::close(Some(GapReason::SourceDiscontinuity));
    declaration.missing = Some(missing);
    store.persist(&gap, &[(1, declaration)]).await?;
    let gaps = request(gap.series, Shape::Gaps, gap.from, gap.until, 10);
    assert!(matches!(
        service.read(owner, gaps, None).await?.items[0],
        Item::Gap { repair: None, .. }
    ));
    let mut recovery = gap.clone();
    recovery.predecessor = Some(gap.epoch);
    recovery.epoch = Uuid::new_v4();
    let proof = Uuid::new_v4();
    recovery.backfill = Some(Backfill {
        gap_epoch: Some(gap.epoch),
        evidence: proof,
    });
    let mut repair = Frame::close(None);
    repair.repair = Some(missing);
    assert!(
        store
            .persist(&recovery, &[(1, repair.clone())])
            .await
            .is_err()
    );
    let mut binding =
        md::synthetic::binding(0, recovery.catalog_generation, recovery.catalog_version);
    binding.source = recovery.series.source;
    let now = Instant::now();
    let control = ObservationRecord::control(
        &recovery,
        binding,
        HistoryEvent {
            connection: Uuid::new_v4(),
            sequence: None,
            trading_date: gap.from.date_naive(),
            times: Times {
                exchange: None,
                provider: Some(gap.from),
                received_utc: gap.from,
                received: now,
                normalized: now,
            },
            payload: Payload::MarketStatus {
                status: TradingStatus::Halted,
            },
        },
        ObservationId::Capture {
            epoch: recovery.epoch,
            ordinal: 1,
        },
        Clock::ExchangeOrProvider,
        evidence,
    )?;
    assert!(
        store
            .persist(
                &recovery,
                &[
                    (1, Frame::observed(control.clone(), Vec::new())),
                    (2, repair.clone())
                ]
            )
            .await
            .is_err()
    ); // A status or image is not missing trade evidence.
    assert!(store.confirmed(&recovery).await?.is_none());
    let mut recovered = control;
    recovered.id = ObservationId::SourceSequence {
        scope: missing.scope,
        sequence: 1,
    };
    recovered.sequence = Some(1);
    recovered.payload = Payload::Trade {
        price: -5,
        quantity: 1,
    };
    let frames = [
        (1, Frame::observed(recovered.clone(), Vec::new())),
        (2, repair),
    ];
    assert!(
        service
            .persist(owner, store, &recovery, &frames)
            .await?
            .sealed
    );
    assert!(
        matches!(service.read(owner,gaps,None).await?.items[0], Item::Gap { repair:Some(id), .. } if id==proof)
    );
    let mut later = gap;
    later.predecessor = Some(recovery.epoch);
    later.epoch = Uuid::new_v4();
    later.from = recovery.until;
    later.until = later.from + TimeDelta::days(9);
    // Change effective time sufficiently to target a different Timescale chunk.
    recovered.effective = later.from + TimeDelta::days(8);
    recovered.provider = Some(recovered.effective);
    recovered.received = recovered.effective;
    assert!(matches!(
        service
            .persist(
                owner,
                store,
                &later,
                &[(1, Frame::observed(recovered, Vec::new()))]
            )
            .await,
        Err(HistoryError::Conflict)
    ));
    assert!(store.confirmed(&later).await?.is_none());
    assert!(
        store
            .persist(
                &later,
                &[(1, Frame::close(Some(GapReason::IncompleteSource)))]
            )
            .await?
            .sealed
    );
    Ok(())
}

async fn collect_storage(
    db: &mut PgConnection,
    directory: &Path,
    stream: Uuid,
    from: DateTime<Utc>,
    until: DateTime<Utc>,
) -> Result<()> {
    let storage: Json<serde_json::Value> = sqlx::query_scalar(
        "SELECT jsonb_build_object(
          'identity',pg_total_relation_size('history_slice.observation_identity'),
          'identity_indexes',pg_indexes_size('history_slice.observation_identity'),
          'raw',hypertable_size('history_slice.observation'),
          'raw_indexes',(SELECT sum(index_bytes) FROM chunks_detailed_size('history_slice.observation')),
          'candle',hypertable_size('history_slice.candle'),
          'candle_indexes',(SELECT sum(index_bytes) FROM chunks_detailed_size('history_slice.candle')),
          'receipt',pg_total_relation_size('history_slice.receipt'),
          'receipt_indexes',pg_indexes_size('history_slice.receipt'),
          'checkpoint',pg_total_relation_size('history_slice.epoch')+pg_total_relation_size('history_slice.stream'),
          'conflicts',pg_total_relation_size('history_slice.conflict'),
          'regular_relations',(SELECT jsonb_object_agg(c.relname,jsonb_build_object(
               'allocated',pg_total_relation_size(c.oid),'indexes',pg_indexes_size(c.oid)))
               FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
               WHERE n.nspname='history_slice' AND c.relkind='r' AND c.relname NOT IN ('observation','candle')),
          'database_bytes',pg_database_size(current_database()),
          'wal_allocated',(SELECT sum(size) FROM pg_ls_waldir()),
          'temporary_bytes',(SELECT coalesce(sum(size),0) FROM pg_ls_tmpdir()),
          'uuid',pg_column_size(gen_random_uuid()),'bigint',pg_column_size(1::bigint),
          'by_class',(SELECT jsonb_object_agg(kind,jsonb_build_object('count',n,'bytes',size)) FROM
            (SELECT o.kind,count(*) n,sum(pg_column_size(i.body)) size FROM history_slice.observation o
            JOIN history_slice.observation_identity i USING (stream,identity,effective) GROUP BY o.kind) t))",
    ).fetch_one(&mut *db).await?;
    let plan: Json<serde_json::Value> = sqlx::query_scalar(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT start_at,value FROM history_slice.candle
         WHERE stream=$1 AND start_at >= $2 AND start_at < $3 AND visible <= 100000
           AND value->'key'->'frame'=$4 AND value->'value' <> 'null'::jsonb
         ORDER BY start_at DESC,edition DESC LIMIT 1000",
    )
    .bind(stream)
    .bind(from)
    .bind(until)
    .bind(Json(SECOND))
    .persistent(false)
    .fetch_one(&mut *db)
    .await?;
    std::fs::write(
        directory.join("storage.json"),
        serde_json::to_vec_pretty(&storage.0)?,
    )?;
    std::fs::write(
        directory.join("candle-plan.json"),
        serde_json::to_vec_pretty(&plan.0)?,
    )?;
    Ok(())
}
