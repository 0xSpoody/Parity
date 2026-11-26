use super::*;
use parity_db::history::{AgedTable, Epoch, Maintenance, Retention, RetentionHold};

pub(super) async fn verify(
    service: &HistoryService,
    access: &Access,
    cfg: &PgConnectOptions,
    writer: &mut History,
    inspect: &mut PgConnection,
    original: &Epoch,
    (evidence, output): (Evidence, &Path),
) -> Result<()> {
    verify_calendar(service, cfg, evidence).await?;
    eprintln!("Lifecycle calendar and reference replay passed");
    let chart = request(
        original.series,
        Shape::Editions(SECOND),
        original.from,
        original.until,
        250,
    );
    let chart_expected = service.read(access, chart, None).await?.items;
    let raw = ReadRequest {
        shape: Shape::Raw(ObservationKind::Trade),
        ..chart
    };
    let originals = service.read(access, raw, None).await?.items;
    let hot_reads = compare_aged_reads(service, access, chart, raw).await?;
    let mut month = Maintenance::connect(cfg.clone()).await?;
    let old = original.from + TimeDelta::days(120);
    let aged = [
        (AgedTable::Observations, "observation"),
        (AgedTable::Candles, "candle"),
    ];
    let mut metrics = Vec::new();
    for (relation, table) in aged {
        let chunks: Vec<String> = sqlx::query_scalar(
            "SELECT format('%I.%I',chunk_schema,chunk_name) FROM timescaledb_information.chunks
             WHERE hypertable_schema='history_slice' AND hypertable_name=$1 AND range_end <= $2
             ORDER BY range_start",
        )
        .bind(table)
        .bind(old)
        .fetch_all(&mut *inspect)
        .await?;
        assert!(!chunks.is_empty());
        let total = format!("history_slice.{table}");
        let before = storage(inspect, &total).await?;
        let wal: String = sqlx::query_scalar("SELECT pg_current_wal_insert_lsn()::text")
            .fetch_one(&mut *inspect)
            .await?;
        month.configure_columnstore(relation).await.context(table)?;
        if matches!(relation, AgedTable::Observations) {
            verify_conversion_cancel(cfg, inspect, relation, &chunks[0], old).await?;
        }
        let mut monitor = PgConnection::connect_with(cfg).await?;
        let before_disk = conversion_disk(&mut monitor).await?;
        let done = std::sync::atomic::AtomicBool::new(false);
        use std::sync::atomic::Ordering::Relaxed;
        let started = Instant::now();
        let (conversion, sampled) = tokio::join!(
            async {
                let result = async {
                    for chunk in &chunks {
                        month
                            .convert(relation, chunk, old, true)
                            .await
                            .with_context(|| format!("converting {table}"))?;
                    }
                    Ok::<_, anyhow::Error>(started.elapsed().as_secs_f64() * 1_000.0)
                }
                .await;
                done.store(true, Relaxed);
                result
            },
            async {
                let mut peak = before_disk;
                let mut count = 0;
                while !done.load(Relaxed) {
                    let sample = conversion_disk(&mut monitor).await?;
                    peak = (
                        peak.0.max(sample.0),
                        peak.1.max(sample.1),
                        peak.2.max(sample.2),
                    );
                    count += 1;
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                Ok::<_, anyhow::Error>((peak, count))
            }
        );
        let milliseconds = conversion?;
        let (peak, samples) = sampled?;
        let after = storage(inspect, &total).await?;
        let wal_bytes: i64 = sqlx::query_scalar(
            "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::text::pg_lsn)::bigint",
        )
        .bind(wal)
        .fetch_one(&mut *inspect)
        .await?;
        metrics.push(
            json!({"table":table,"chunks":chunks,"before":before,"after":after,
            "conversion_ms":milliseconds,"wal_bytes":wal_bytes, "disk_samples":samples,
            "disk_before":{"database_bytes":before_disk.0,"wal_directory_bytes":before_disk.1,"temp_bytes":before_disk.2},
            "disk_peak_sampled":{"database_bytes":peak.0,"wal_directory_bytes":peak.1,"temp_bytes":peak.2}}),
        );
        std::fs::write(
            output.join("conversion.json"),
            serde_json::to_vec_pretty(&metrics)?,
        )?;
    }
    assert_eq!(
        service.read(access, chart, None).await?.items,
        chart_expected
    );
    assert_eq!(service.read(access, raw, None).await?.items, originals);
    eprintln!("Lifecycle converted rows and editions match rowstore");
    let aged_reads = compare_aged_reads(service, access, chart, raw).await?;
    std::fs::write(
        output.join("aged-pages.json"),
        serde_json::to_vec_pretty(&json!({
            "samples":20,"rowstore":hot_reads,"columnstore":aged_reads,
            "trade_rows":originals.len(),"candle_editions":chart_expected.len(),
        }))?,
    )?;
    let prefix: Vec<(i64,Json<Frame>)> = sqlx::query_as(
        "SELECT position,body FROM history_slice.receipt WHERE stream=$1 AND epoch=$2 ORDER BY position LIMIT 23",
    ).bind(original.stream).bind(original.epoch).fetch_all(&mut *inspect).await?;
    let replay: Vec<_> = prefix
        .into_iter()
        .map(|(i, Json(frame))| (i, frame))
        .collect();
    assert_eq!(replay.len(), 23);
    assert!(
        service
            .persist(access, writer, original, &replay)
            .await?
            .sealed
    );

    // The stream has already been through the core tombstone and gap-repair cases.
    let predecessor: Uuid =
        sqlx::query_scalar("SELECT current_epoch FROM history_slice.stream WHERE id=$1")
            .bind(original.stream)
            .fetch_one(&mut *inspect)
            .await?;
    let mut backfill = original.clone();
    backfill.epoch = Uuid::new_v4();
    backfill.predecessor = Some(predecessor);
    backfill.catalog_generation = Uuid::new_v4();
    backfill.backfill = Some(Backfill {
        gap_epoch: None,
        evidence: Uuid::new_v4(),
    });
    let Item::Raw(StoredObservation::Normalized(record)) = &originals[0] else {
        panic!("no raw trade")
    };
    let make_amendment = |ordinal, prior, replacement| -> Result<Frame> {
        let binding =
            md::synthetic::binding(0, backfill.catalog_generation, backfill.catalog_version);
        let now = Instant::now();
        let amended = ObservationRecord::control(
            &backfill,
            binding,
            HistoryEvent {
                connection: Uuid::new_v4(),
                sequence: None,
                trading_date: record.trading_date,
                times: Times {
                    exchange: None,
                    provider: None,
                    received_utc: original.from,
                    received: now,
                    normalized: now,
                },
                payload: Payload::TradeAmendment {
                    original: record.id,
                    prior,
                    replacement,
                    evidence: backfill.backfill.unwrap().evidence,
                },
            },
            ObservationId::Capture {
                epoch: backfill.epoch,
                ordinal,
            },
            Clock::ExchangeOrReception,
            evidence,
        )?;
        Ok(Frame::observed(amended, Vec::new()))
    };
    let change = make_amendment(
        1,
        None,
        Some(Level {
            price: -50,
            quantity: 3,
        }),
    )?;
    let cancel = make_amendment(2, Some(change.observation.as_ref().unwrap().id), None)?;
    assert!(matches!(
        service
            .persist(access, writer, &backfill, &[(1, cancel.clone())])
            .await,
        Err(HistoryError::Conflict)
    ));
    assert!(store_has_no_receipt(writer, &backfill).await?);
    eprintln!("Lifecycle bad amendment predecessor rolled back");
    let first = [(1, change), (2, cancel)];
    service.persist(access, writer, &backfill, &first).await?;
    writer.reuse_staging().await?;
    let five_second = Timeframe::Seconds(5);
    let chart_five = ReadRequest {
        shape: Shape::Latest(five_second),
        ..chart
    };
    let five_rows = service.read(access, chart_five, None).await?.items;
    let Item::Candle(aged) = five_rows
        .first()
        .context("missing aged five-second candle")?
    else {
        anyhow::bail!("invalid aged candle response");
    };
    let mut tombstone = Frame::data(
        None,
        vec![parity_db::analytics::HistoricalRevision {
            key: aged.revision.key,
            revision: 1,
            value: None,
        }],
    );
    tombstone.supersedes = Some(aged.edition);
    let replay = [
        (2, first[1].1.clone()),
        (3, tombstone),
        (4, Frame::close(None)),
    ];
    assert!(
        service
            .persist(access, writer, &backfill, &replay)
            .await?
            .sealed
    );
    assert_eq!(
        service
            .persist(access, writer, &backfill, &first)
            .await?
            .through,
        4
    );
    let current = service.read(access, chart_five, None).await?;
    assert_eq!(current.items, five_rows[1..]);
    let edition_history = service
        .read(
            access,
            ReadRequest {
                shape: Shape::Editions(five_second),
                ..chart_five
            },
            None,
        )
        .await?;
    assert!(edition_history.items.contains(&Item::Candle(*aged)));
    assert!(
        edition_history
            .items
            .iter()
            .any(|item| matches!(item,Item::Candle(c)
        if c.revision.key == aged.revision.key && c.revision.value.is_none()))
    );
    assert_eq!(service.read(access, raw, None).await?.items, originals);
    let changes = service
        .read(
            access,
            ReadRequest {
                shape: Shape::Raw(ObservationKind::TradeAmendment),
                ..raw
            },
            None,
        )
        .await?;
    assert_eq!(changes.items.len(), 2);
    eprintln!("Lifecycle exact and partial amendment replay passed");

    let cutoff = original.from + TimeDelta::seconds(11);
    let policy = Retention {
        id: Uuid::new_v4(),
        series: original.series,
        kind: ObservationKind::QuoteImage,
        cutoff,
        correction_floor: cutoff + TimeDelta::seconds(1),
        replay_floor: cutoff,
        max_rows: 1_000,
    };
    let images = ReadRequest {
        shape: Shape::Raw(policy.kind),
        limit: 7,
        ..raw
    };
    let old_page = service.read(access, images, None).await?;
    let old_cursor = old_page.next.as_deref().unwrap();
    let before = normalized_page(service, access, images).await?;
    eprintln!(
        "Lifecycle read {} compressed images before expiry",
        before.len()
    );
    let protected = RetentionHold {
        id: Uuid::new_v4(),
        series: original.series,
        kind: ObservationKind::OpenInterest,
        from: original.from,
        until: cutoff,
    };
    month.hold(service, access, protected).await?;
    eprintln!("Lifecycle hold registered");
    assert!(matches!(
        month
            .expire(
                service,
                access,
                Retention {
                    kind: protected.kind,
                    ..policy
                }
            )
            .await,
        Err(HistoryError::Conflict)
    ));
    assert!(matches!(
        month
            .expire(
                service,
                access,
                Retention {
                    max_rows: 1,
                    ..policy
                }
            )
            .await,
        Err(HistoryError::Invalid)
    ));
    eprintln!("Lifecycle holds and work budget checked");

    let failed = {
        let mut lock =
            tokio::time::timeout(Duration::from_secs(3), PgConnection::connect_with(cfg)).await??;
        let mut held = lock.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
            .bind(0x5041_5249_5459_4849_i64)
            .execute(&mut *held)
            .await?;
        eprintln!("Lifecycle reader ownership held");
        let failed = month.expire(service, access, policy).await;
        held.rollback().await?;
        failed
    };
    assert!(matches!(failed, Err(HistoryError::Busy)));
    let mut exclusive = inspect.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(0x5041_5249_5459_4849_i64)
        .execute(&mut *exclusive)
        .await?;
    assert!(matches!(
        service.read(access, images, None).await,
        Err(HistoryError::Busy)
    ));
    let disjoint = ReadRequest {
        from: original.until,
        until: original.until + TimeDelta::days(1),
        ..images
    };
    assert!(matches!(
        service.read(access, disjoint, None).await,
        Err(HistoryError::Busy)
    ));
    assert!(matches!(
        service
            .persist(access, writer, &backfill, &[(1, first[0].1.clone())])
            .await,
        Err(HistoryError::Busy)
    ));
    exclusive.rollback().await?;
    eprintln!("Lifecycle overlapping maintenance rejected");
    interrupted_expiry(cfg, inspect, service, access, policy).await?;
    let result = month.expire(service, access, policy).await?;
    assert!(result.removed > 0);
    assert!(month.expire(service, access, policy).await?.replay);
    assert!(matches!(
        service.read(access, images, Some(old_cursor)).await,
        Err(HistoryError::Cursor)
    ));
    assert_eq!(
        service.read(access, images, None).await?.retained_from,
        Some(cutoff)
    );
    let survivors = normalized_page(service, access, images).await?;
    let wanted: Vec<_> = before
        .into_iter()
        .filter(|row| row.effective >= cutoff)
        .collect();
    assert_eq!(survivors, wanted);
    let expired: (i64, Json<Frame>) = sqlx::query_as(
        "SELECT position,body FROM history_slice.receipt WHERE stream=$1 AND epoch=$2
          AND body->'observation'->'payload'->>'kind'='quote_image' ORDER BY position LIMIT 1",
    )
    .bind(original.stream)
    .bind(original.epoch)
    .fetch_one(&mut *inspect)
    .await?;
    assert!(
        service
            .persist(
                access,
                writer,
                original,
                &[(expired.0, expired.1.0.clone())]
            )
            .await?
            .sealed
    );
    let mut attempt = backfill.clone();
    attempt.predecessor = Some(backfill.epoch);
    attempt.epoch = Uuid::new_v4();
    let mut expired_frame = expired.1.0;
    expired_frame.observation.as_mut().unwrap().id = ObservationId::Capture {
        epoch: attempt.epoch,
        ordinal: 1,
    };
    expired_frame
        .observation
        .as_mut()
        .unwrap()
        .catalog_generation = attempt.catalog_generation;
    assert!(matches!(
        service
            .persist(access, writer, &attempt, &[(1, expired_frame)])
            .await,
        Err(HistoryError::Conflict)
    ));
    assert!(writer.confirmed(&attempt).await?.is_none());
    assert_eq!(normalized_page(service, access, images).await?, wanted);
    assert_eq!(
        service.read(access, chart, None).await?.items,
        chart_expected
    );
    let results = json!({"expired":result.removed,"surviving_images":wanted.len(),"candle_editions_preserved":chart_expected.len()});
    std::fs::write(
        output.join("retention.json"),
        serde_json::to_vec_pretty(&results)?,
    )?;
    analytical(inspect, original, output).await?;
    compare_series_keys(inspect, output).await?;
    compare_batches(cfg, service, inspect, evidence, output).await?;
    mixed_pressure(cfg, service, access, original, evidence, output).await?;
    Ok(())
}

async fn conversion_disk(db: &mut PgConnection) -> Result<(i64, i64, i64)> {
    Ok(sqlx::query_as(
        "SELECT pg_database_size(current_database()),
            coalesce((SELECT sum(size)::bigint FROM pg_ls_waldir()),0),
            coalesce((SELECT sum(size)::bigint FROM pg_ls_tmpdir()),0)",
    )
    .fetch_one(db)
    .await?)
}

async fn verify_conversion_cancel(
    cfg: &PgConnectOptions,
    db: &mut PgConnection,
    relation: AgedTable,
    chunk: &str,
    cutoff: DateTime<Utc>,
) -> Result<()> {
    let mut worker =
        Maintenance::connect(cfg.clone().application_name("parity_conversion_cancel")).await?;
    anyhow::ensure!(
        chunk.starts_with("_timescaledb_internal.")
            && chunk
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._".contains(&b)),
        "unexpected fixture chunk name"
    );
    let mut held = db.begin().await?;
    let lock = format!("LOCK TABLE {chunk} IN ACCESS EXCLUSIVE MODE");
    sqlx::raw_sql(&lock).execute(&mut *held).await?;
    let (conversion, canceled) = tokio::join!(
        worker.convert(relation, chunk, cutoff, true),
        async {
            for _ in 0..40 {
                sqlx::query("SELECT pg_stat_clear_snapshot()")
                    .execute(&mut *held)
                    .await?;
                let blocked:Option<i32> = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity WHERE datname=current_database()
                 AND application_name='parity_conversion_cancel' AND wait_event_type='Lock'
                 AND query LIKE 'CALL convert_to_columnstore%' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))",
            ).fetch_optional(&mut *held).await?;
                if let Some(pid) = blocked {
                    let canceled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
                        .bind(pid)
                        .fetch_one(&mut *held)
                        .await?;
                    return Ok::<_, sqlx::Error>(canceled);
                }
                tokio::time::sleep(Duration::from_millis(4)).await;
            }
            Ok(false)
        }
    );
    held.rollback().await?;
    assert!(canceled? && matches!(conversion, Err(HistoryError::Deadline)));
    let compressed:bool = sqlx::query_scalar(
        "SELECT is_compressed FROM timescaledb_information.chunks WHERE format('%I.%I',chunk_schema,chunk_name)=$1",
    ).bind(chunk).fetch_one(db).await?;
    assert!(!compressed);
    Ok(())
}

async fn compare_aged_reads(
    service: &HistoryService,
    access: &Access,
    chart: ReadRequest,
    raw: ReadRequest,
) -> Result<serde_json::Value> {
    let mut candles = Vec::new();
    let mut trades = Vec::new();
    for index in 0..23 {
        for (request, samples) in [(chart, &mut candles), (raw, &mut trades)] {
            let at = Instant::now();
            let result = service.read(access, request, None).await?;
            assert!(!result.items.is_empty());
            if index >= 3 {
                samples.push(at.elapsed().as_secs_f64() * 1_000.0);
            }
        }
    }
    candles.sort_by(f64::total_cmp);
    trades.sort_by(f64::total_cmp);
    Ok(json!({"candle_editions_ms":candles,"raw_trade_ms":trades}))
}

async fn mixed_pressure(
    cfg: &PgConnectOptions,
    service: &HistoryService,
    owner: &Access,
    chart_epoch: &Epoch,
    evidence: Evidence,
    output: &Path,
) -> Result<()> {
    use parity_db::analytics::{Calendar, Session, SessionKind};
    let start = DateTime::parse_from_rfc3339("2025-08-04T09:00:00Z")?.to_utc();
    let end = start + TimeDelta::seconds(61);
    let date = start.date_naive();
    let mut outcomes = Vec::new();
    let chart = request(
        chart_epoch.series,
        Shape::Latest(SECOND),
        chart_epoch.from,
        chart_epoch.until,
        100,
    );
    let expected = service.read(owner, chart, None).await?.items;
    for analytical in [false, true] {
        let calendar = std::sync::Arc::new(Calendar::new(
            Uuid::new_v4(),
            1,
            "Etc/UTC",
            date,
            date,
            &[Session {
                id: 1,
                volume_session: 1,
                date,
                kind: SessionKind::Regular,
                open: start,
                close: end,
            }],
        )?);
        let mut fixture = Fixture::with_calendar(
            Uuid::new_v4(),
            Uuid::new_v4(),
            None,
            start..end,
            Method::Trades,
            vec![SECOND, Timeframe::Daily],
            calendar,
        )?;
        let epoch = fixture.epoch.clone();
        let writer_access = access(Uuid::new_v4(), "synthetic-internal", &[epoch.series], &USES);
        let writer_service = HistoryService::connect(
            cfg.clone(),
            env::var("PARITY_HISTORY_AUTHORITY_URL")?.parse()?,
            KEY,
        )
        .await?;
        let temp = tempfile::tempdir()?;
        let (spool, capture) = stream_capture(
            &temp.path().join("pressure"),
            epoch.clone(),
            8192,
            SegmentOptions {
                group_frames: 256,
                max_segments: 64,
                ..SegmentOptions::default()
            },
            |_| {},
        )?;
        fixture.mixed(6_000, 100, evidence, Some(&capture))?;
        capture.finish(true)?;
        let mut db = PgConnection::connect_with(cfg).await?;
        let run_start = Instant::now();
        let (drain, reads, scans) = tokio::join!(
            spool.drain_authorized(
                cfg.clone(),
                DrainOptions::default(),
                &writer_service,
                &writer_access,
                |_| {}
            ),
            async {
                let mut samples = Vec::new();
                for i in 0..40 {
                    let due = run_start + Duration::from_millis(i * 20);
                    tokio::time::sleep_until(due.into()).await;
                    let at = Instant::now();
                    let page = service.read(owner, chart, None).await;
                    let completed = Instant::now();
                    if let Ok(page) = &page {
                        assert_eq!(page.items, expected);
                    }
                    samples.push(json!({"scheduling_ns":at.saturating_duration_since(due).as_nanos(),
                        "after_dispatch_ns":completed.duration_since(at).as_nanos(),
                        "scheduled_to_response_ns":completed.saturating_duration_since(due).as_nanos(),
                        "error":page.err().map(|error|error.to_string())}));
                }
                samples
            },
            async {
                let mut samples = Vec::new();
                if analytical {
                    for _ in 0..40 {
                        let at = Instant::now();
                        let result: (i64,String) = sqlx::query_as(
                            "SELECT count(*),coalesce(sum(quantity),0)::text FROM history_slice.observation
                             WHERE stream=$1 AND effective >= $2 AND effective < $3 AND kind='trade'",
                        ).bind(epoch.stream).bind(epoch.from).bind(epoch.until).fetch_one(&mut db).await?;
                        assert_eq!(result.1.parse::<i64>()?, result.0 * 2);
                        samples.push(at.elapsed().as_nanos());
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
                Ok::<_, anyhow::Error>(samples)
            },
        );
        let drain = drain?;
        assert_eq!(drain.verified_trade_frames, 1_499);
        let exact: (i64, String, String) = sqlx::query_as(
            "SELECT count(*),sum(quantity)::text, (SELECT value->'value'->'volume'->>'confirmed'
                 FROM history_slice.candle WHERE stream=$1 AND frame_code=-1 AND NOT tombstone
                 ORDER BY edition DESC LIMIT 1) FROM history_slice.observation
             WHERE stream=$1 AND effective >= $2 AND effective < $3 AND kind='trade'",
        )
        .bind(epoch.stream)
        .bind(epoch.from)
        .bind(epoch.until)
        .fetch_one(&mut db)
        .await?;
        assert_eq!(exact, (1499, "2998".to_owned(), "2998".to_owned()));
        let plans = [
            ("query_time", "SELECT sum(quantity) FROM history_slice.observation
             WHERE stream=$1 AND effective >= $2 AND effective < $3 AND kind='trade'"),
            ("precomputed", "SELECT value->'value'->'volume'->>'confirmed' FROM history_slice.candle
             WHERE stream=$1 AND start_at >= $2 AND start_at < $3 AND frame_code=-1 AND NOT tombstone
             ORDER BY edition DESC LIMIT 1"),
        ];
        let mut aggregate = Vec::new();
        for (name, sql) in plans {
            let sql = format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}");
            let mut samples = Vec::new();
            for _ in 0..20 {
                let p: Json<serde_json::Value> = sqlx::query_scalar(&sql)
                    .bind(epoch.stream)
                    .bind(epoch.from)
                    .bind(epoch.until)
                    .persistent(false)
                    .fetch_one(&mut db)
                    .await?;
                samples.push(p.0[0]["Execution Time"].as_f64().unwrap());
            }
            aggregate.push(json!({"mode":name,"server_execution_ms":samples}));
        }
        outcomes.push(json!({"analytical_reader":analytical,"drain":drain,"chart":reads,
            "scan_after_dispatch_ns":scans?,"exact_volume":exact.1,"aggregate_comparison":aggregate}));
    }
    std::fs::write(
        output.join("mixed-pressure.json"),
        serde_json::to_vec_pretty(&outcomes)?,
    )?;
    Ok(())
}

async fn interrupted_expiry(
    cfg: &PgConnectOptions,
    db: &mut PgConnection,
    service: &HistoryService,
    access: &Access,
    policy: Retention,
) -> Result<()> {
    let mut fault =
        Maintenance::connect(cfg.clone().application_name("parity_lifecycle_fault")).await?;
    sqlx::raw_sql(
        "CREATE FUNCTION history_slice.pause_retention_receipt() RETURNS trigger LANGUAGE plpgsql AS
         $$ BEGIN PERFORM pg_advisory_xact_lock(448012); RETURN NEW; END $$;
         CREATE TRIGGER pause_retention_receipt BEFORE INSERT ON history_slice.retention_receipt
         FOR EACH ROW EXECUTE FUNCTION history_slice.pause_retention_receipt()",
    )
    .execute(&mut *db)
    .await?;
    let mut fence = db.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(448012)")
        .execute(&mut *fence)
        .await?;
    let (expired, stopped) = tokio::join!(fault.expire(service, access, policy), async {
        for _ in 0..50 {
            sqlx::query("SELECT pg_stat_clear_snapshot()")
                .execute(&mut *fence)
                .await?;
            let task: Option<i32> = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity WHERE datname=current_database()
                 AND application_name='parity_lifecycle_fault' AND wait_event='advisory'
                 AND pg_backend_pid() = ANY(pg_blocking_pids(pid))",
            )
            .fetch_optional(&mut *fence)
            .await?;
            if let Some(task) = task {
                let stopped: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1,1000)")
                    .bind(task)
                    .fetch_one(&mut *fence)
                    .await?;
                return Ok::<_, sqlx::Error>(stopped);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(false)
    });
    fence.rollback().await?;
    sqlx::raw_sql(
        "DROP TRIGGER pause_retention_receipt ON history_slice.retention_receipt;
                   DROP FUNCTION history_slice.pause_retention_receipt()",
    )
    .execute(&mut *db)
    .await?;
    assert!(
        stopped? && expired.is_err(),
        "expiry was not interrupted at its receipt"
    );
    let escaped: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM history_slice.retention_receipt WHERE id=$1)",
    )
    .bind(policy.id)
    .fetch_one(&mut *db)
    .await?;
    assert!(!escaped);
    Ok(())
}

async fn compare_batches(
    cfg: &PgConnectOptions,
    service: &HistoryService,
    db: &mut PgConnection,
    evidence: Evidence,
    output: &Path,
) -> Result<()> {
    use parity_db::analytics::{Calendar, Session, SessionKind};
    let start = DateTime::parse_from_rfc3339("2025-06-02T09:00:00Z")?.to_utc();
    let end = start + TimeDelta::seconds(25);
    let calendar_date = start.date_naive();
    let mut results = Vec::new();
    for batch_frames in [31, 512, 100, 100, 512, 31] {
        let calendar = std::sync::Arc::new(Calendar::new(
            Uuid::new_v4(),
            1,
            "Etc/UTC",
            calendar_date,
            calendar_date,
            &[Session {
                id: 1,
                volume_session: 1,
                date: calendar_date,
                kind: SessionKind::Regular,
                open: start,
                close: end,
            }],
        )?);
        let mut fixture = Fixture::with_calendar(
            Uuid::new_v4(),
            Uuid::new_v4(),
            None,
            start..end,
            Method::LastPrice,
            vec![SECOND],
            calendar,
        )?;
        let owner = access(
            Uuid::new_v4(),
            "synthetic-internal",
            &[fixture.epoch.series],
            &USES,
        );
        let temp = tempfile::tempdir()?;
        let (spool, capture) = stream_capture(
            &temp.path().join("benchmark"),
            fixture.epoch.clone(),
            4096,
            SegmentOptions {
                group_frames: 360,
                ..SegmentOptions::default()
            },
            |_| {},
        )?;
        let sample = fixture.mixed(2_400, 100, evidence, Some(&capture))?;
        capture.finish(true)?;
        let mut profile = Vec::new();
        let drain = spool
            .drain_authorized(
                cfg.clone(),
                DrainOptions {
                    batch_frames,
                    ..DrainOptions::default()
                },
                service,
                &owner,
                |record| {
                    if let Some(p) = record.get("persist") {
                        profile.push(p.clone());
                    }
                },
            )
            .await?;
        assert!(drain.sealed && drain.gap.is_none());
        assert_eq!(drain.verified_trade_frames, 599);
        let (trades, all_exact, observations): (i64, bool, i64) = sqlx::query_as(
            "SELECT count(*) FILTER(WHERE kind='trade'),
                    bool_and(price=-100 AND quantity=2) FILTER(WHERE kind='trade'),count(*)
             FROM history_slice.observation WHERE stream=$1 AND effective >= $2 AND effective < $3",
        )
        .bind(fixture.epoch.stream)
        .bind(start)
        .bind(end)
        .fetch_one(&mut *db)
        .await?;
        assert_eq!((trades, all_exact, observations), (599, true, 2_400));
        results.push(
            json!({"batch_max":batch_frames,"producer":sample,"drain":drain,"profiles":profile}),
        );
    }
    std::fs::write(
        output.join("batch-comparison.json"),
        serde_json::to_vec(&results)?,
    )?;
    Ok(())
}

async fn verify_calendar(
    service: &HistoryService,
    cfg: &PgConnectOptions,
    evidence: Evidence,
) -> Result<()> {
    use parity_db::analytics::{Calendar, Phase, Session, SessionKind};
    use std::sync::Arc;
    let at = |value| DateTime::parse_from_rfc3339(value).unwrap().to_utc();
    let date = |day| chrono::NaiveDate::from_ymd_opt(2025, 4, day).unwrap();
    let start = at("2025-04-03T23:00:00Z");
    let end = at("2025-04-07T06:00:00Z");
    let sessions = [
        Session {
            id: 1,
            volume_session: 1,
            date: date(4),
            kind: SessionKind::Regular,
            open: start,
            close: at("2025-04-04T02:00:00Z"),
        },
        Session {
            id: 2,
            volume_session: 1,
            date: date(4),
            kind: SessionKind::Regular,
            open: at("2025-04-04T04:00:00Z"),
            close: at("2025-04-04T06:00:00Z"),
        },
        Session {
            id: 3,
            volume_session: 2,
            date: date(7),
            kind: SessionKind::Regular,
            open: at("2025-04-07T02:00:00Z"),
            close: end,
        },
    ];
    let calendar = Arc::new(Calendar::new(
        Uuid::new_v4(),
        2,
        "Asia/Kolkata",
        date(1),
        date(30),
        &sessions,
    )?);
    let frames = [
        SECOND,
        Timeframe::Seconds(3600),
        Timeframe::Daily,
        Timeframe::Weekly,
        Timeframe::Monthly,
    ];
    let mut fixture = Fixture::with_calendar(
        Uuid::new_v4(),
        Uuid::new_v4(),
        None,
        start..end,
        Method::Reference,
        frames.to_vec(),
        calendar,
    )?;
    let owner = super::access(
        Uuid::new_v4(),
        "synthetic-internal",
        &[fixture.epoch.series],
        &USES,
    );
    let template = |shape| request(fixture.epoch.series, shape, start, end, 60);
    let reference = template(Shape::Raw(ObservationKind::Reference));
    let status = template(Shape::Raw(ObservationKind::MarketStatus));
    let queries = [
        Timeframe::Daily,
        Timeframe::Weekly,
        Timeframe::Monthly,
        Timeframe::Seconds(3600),
    ]
    .map(|frame| template(Shape::Latest(frame)));
    let temp = tempfile::tempdir()?;
    let (spool, capture) = stream_capture(
        &temp.path().join("calendar"),
        fixture.epoch.clone(),
        64,
        SegmentOptions::default(),
        |_| {},
    )?;
    let sample = [
        (start + TimeDelta::minutes(15), date(4)),
        (sessions[1].open + TimeDelta::minutes(15), date(4)),
        (sessions[2].open + TimeDelta::minutes(15), date(7)),
    ];
    fixture.capture_market_status((start, date(4)), 1, TradingStatus::Open, evidence, &capture)?;
    fixture.calendar_samples(sample, evidence, Some(&capture))?;
    capture.finish(true)?;
    let drain = spool
        .drain_authorized(
            cfg.clone(),
            DrainOptions::default(),
            service,
            &owner,
            |_| {},
        )
        .await?;
    assert!(drain.sealed && drain.gap.is_none());
    let refs = normalized_page(service, &owner, reference).await?;
    let controls = normalized_page(service, &owner, status).await?;
    assert_eq!(controls.len(), 1);
    let control = &controls[0];
    assert_eq!(
        control.payload,
        Payload::MarketStatus {
            status: TradingStatus::Open
        }
    );
    assert_eq!(
        control.id,
        ObservationId::Capture {
            epoch: fixture.epoch.epoch,
            ordinal: 1
        }
    );
    assert_eq!(
        (
            control.exchange,
            control.provider,
            control.sequence,
            control.received
        ),
        (None, None, None, start)
    );
    assert!(matches!(
        refs[2].id,
        ObservationId::SourceSequence { sequence: 1, .. }
    ));
    assert_eq!(refs.len(), 3);
    assert_eq!(
        (refs[2].exchange, refs[2].trading_date),
        (Some(sample[0].0), date(4))
    );
    assert!(
        refs.iter()
            .all(|row| row.payload == Payload::Reference { value: 250 })
    );
    for (query, count) in queries.into_iter().zip([2, 2, 1, 3]) {
        let result = service.read(&owner, query, None).await?;
        assert_eq!(result.items.len(), count);
        assert!(result.items.iter().all(|row| matches!(row, Item::Candle(c) if c.revision.value.is_some_and(|v|
            v.phase==Phase::Final && v.prices.high==250 && v.prices.low==250 && v.trade_count.is_none()))));
        if query.shape == Shape::Latest(Timeframe::Monthly) {
            let Item::Candle(candle) = result.items[0] else {
                panic!("expected monthly edition")
            };
            let value = candle.revision.value.unwrap();
            assert_eq!(
                (value.interval.start, value.interval.end, value.observations),
                (start, end, 3)
            );
        }
    }
    let replay = spool
        .drain_authorized(
            cfg.clone(),
            DrainOptions::default(),
            service,
            &owner,
            |_| {},
        )
        .await?;
    assert_eq!(replay.through, drain.through);
    assert_eq!(replay.reclaimed_segments, 0);
    let mut next = fixture.epoch.clone();
    next.epoch = Uuid::new_v4();
    next.predecessor = Some(fixture.epoch.epoch);
    next.from = end;
    next.until = end + TimeDelta::seconds(30);
    next.series.specification = Uuid::new_v4();
    next.catalog_generation = Uuid::new_v4();
    next.catalog_version += 1;
    let scope = super::access(
        Uuid::new_v4(),
        "synthetic-internal",
        &[fixture.epoch.series, next.series],
        &USES,
    );
    let mut history = History::connect(cfg.clone()).await?;
    assert!(matches!(
        service
            .persist(&scope, &mut history, &next, &[(1, Frame::close(None))])
            .await,
        Err(HistoryError::Conflict)
    ));
    next.stream = Uuid::new_v4();
    next.predecessor = None;
    let mut switched = (*control).clone();
    switched.catalog_generation = next.catalog_generation;
    switched.catalog_version = next.catalog_version;
    switched.evidence.multiplier = Some(Decimal::new(175, 2));
    switched.id = ObservationId::Capture {
        epoch: next.epoch,
        ordinal: 1,
    };
    switched.effective = end;
    switched.received = end;
    switched.trading_date = end.date_naive();
    let batch = [
        (1, Frame::observed(switched.clone(), Vec::new())),
        (2, Frame::close(None)),
    ];
    assert!(
        service
            .persist(&scope, &mut history, &next, &batch)
            .await?
            .sealed
    );
    let switched_result = normalized_page(
        service,
        &scope,
        request(
            next.series,
            Shape::Raw(ObservationKind::MarketStatus),
            next.from,
            next.until,
            5,
        ),
    )
    .await?;
    assert_eq!(switched_result, [switched]);
    assert_eq!(normalized_page(service, &scope, status).await?, controls);
    let mut unsupported = next.clone();
    unsupported.series.source.dataset = Uuid::new_v4();
    let source_scope = super::access(
        Uuid::new_v4(),
        "synthetic-internal",
        &[unsupported.series],
        &USES,
    );
    assert_eq!(
        service
            .authorize(&source_scope, unsupported.series, GrantUse::Receive)
            .await,
        Err(HistoryError::Denied)
    );
    Ok(())
}

async fn analytical(db: &mut PgConnection, epoch: &Epoch, output: &Path) -> Result<()> {
    let mut metrics = Vec::new();
    let queries = [
        ("raw_range_volume", "SELECT stream,min(price),max(price),max(price)::numeric-min(price),sum(quantity),count(*)
           FROM history_slice.observation WHERE effective >= $1 AND effective < $2 AND kind='trade' GROUP BY stream"),
        ("raw_activity_ranking", "SELECT f.stream,count(*) n,sum(f.quantity) total FROM history_slice.observation f
           WHERE f.effective >= $1 AND f.effective < $2 AND f.kind='trade' GROUP BY f.stream ORDER BY total DESC,f.stream"),
        ("open_interest", "SELECT f.stream,min((d.body->'payload'->>'value')::bigint),max((d.body->'payload'->>'value')::bigint)
           FROM history_slice.observation f JOIN history_slice.observation_identity d USING(stream,identity,effective)
           WHERE f.effective >= $1 AND f.effective < $2 AND f.kind='open_interest' GROUP BY f.stream"),
        ("raw_time_buckets", "SELECT time_bucket(INTERVAL '1 second',effective),stream,sum(quantity)
           FROM history_slice.observation WHERE effective >= $1 AND effective < $2 AND kind='trade'
           GROUP BY 1,2 ORDER BY 1,2"),
        ("candle_comparison", "WITH ranked AS (
           SELECT DISTINCT ON (stream,start_at) stream,start_at,value,tombstone FROM history_slice.candle
           WHERE start_at >= $1 AND start_at < $2 AND frame_code=1 ORDER BY stream,start_at,edition DESC
         ), bars AS (
           SELECT stream,start_at,(value->'value'->'prices'->>'close')::numeric close
           FROM ranked WHERE NOT tombstone
         )
         SELECT stream,start_at,close-lag(close) OVER w AS move,lag(close) OVER w AS prior_close,
           sum(close) OVER (PARTITION BY stream ORDER BY start_at ROWS 4 PRECEDING) AS rolling_numerator,
           count(*) OVER (PARTITION BY stream ORDER BY start_at ROWS 4 PRECEDING) AS rolling_denominator
         FROM bars WINDOW w AS (PARTITION BY stream ORDER BY start_at)"),
        ("candle_breadth", "WITH ranked AS (
           SELECT DISTINCT ON (stream,start_at) stream,start_at,value,tombstone FROM history_slice.candle
           WHERE start_at >= $1 AND start_at < $2 AND frame_code=1 ORDER BY stream,start_at,edition DESC
         ) SELECT start_at,count(*) FILTER (WHERE (value->'value'->'prices'->>'close')::bigint >
                    (value->'value'->'prices'->>'open')::bigint) advancers,
                 count(*) FILTER (WHERE (value->'value'->'prices'->>'close')::bigint <
                    (value->'value'->'prices'->>'open')::bigint) decliners, count(*) instruments
           FROM ranked WHERE NOT tombstone GROUP BY start_at ORDER BY start_at"),
    ];
    let raw: (i64, i64, i64, String) = sqlx::query_as(
        "SELECT min(price), max(price),count(*),sum(quantity)::text FROM history_slice.observation
         WHERE stream=$1 AND effective >= $2 AND effective < $3 AND kind='trade'",
    )
    .bind(epoch.stream)
    .bind(epoch.from)
    .bind(epoch.until)
    .fetch_one(&mut *db)
    .await?;
    assert_eq!(raw, (-100, -100, 749, "1498".to_owned()));
    for (name, sql) in queries {
        let mut elapsed_ms = Vec::new();
        let mut last_plan = None;
        let explain = format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}");
        for _ in 0..20 {
            let plan: Json<serde_json::Value> = sqlx::query_scalar(&explain)
                .bind(epoch.from)
                .bind(epoch.until)
                .persistent(false)
                .fetch_one(&mut *db)
                .await?;
            elapsed_ms.push(plan.0[0]["Execution Time"].as_f64().unwrap());
            last_plan = Some(plan.0);
        }
        elapsed_ms.sort_by(f64::total_cmp);
        metrics.push(json!({"name":name,"execution_ms":elapsed_ms,"plan":last_plan}));
    }
    std::fs::write(
        output.join("analytical.json"),
        serde_json::to_vec_pretty(&metrics)?,
    )?;
    let bound_chart = format!(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE lifecycle_chart('{}','{}','{}')",
        epoch.stream,
        epoch.from.to_rfc3339(),
        epoch.until.to_rfc3339()
    );
    sqlx::raw_sql(
        "PREPARE lifecycle_chart(uuid,timestamptz,timestamptz) AS
         SELECT start_at,value::text FROM (
           SELECT DISTINCT ON (start_at) start_at,value,tombstone FROM history_slice.candle
           WHERE stream=$1 AND start_at >= $2 AND start_at < $3 AND frame_code=1
           ORDER BY start_at DESC,edition DESC
         ) latest WHERE NOT tombstone ORDER BY start_at DESC LIMIT 1001",
    )
    .execute(&mut *db)
    .await?;
    let mut charts = Vec::new();
    for (mode, sql) in [
        ("custom", "SET plan_cache_mode=force_custom_plan"),
        ("generic", "SET plan_cache_mode=force_generic_plan"),
    ] {
        sqlx::raw_sql(sql).execute(&mut *db).await?;
        let chart: Json<serde_json::Value> = sqlx::query_scalar(&bound_chart)
            .persistent(false)
            .fetch_one(&mut *db)
            .await?;
        charts.push(json!({"mode":mode,"plan":chart.0}));
    }
    sqlx::raw_sql("DEALLOCATE lifecycle_chart; RESET plan_cache_mode")
        .execute(&mut *db)
        .await?;
    std::fs::write(
        output.join("chart-plan-cache.json"),
        serde_json::to_vec_pretty(&charts)?,
    )?;
    Ok(())
}

async fn store_has_no_receipt(writer: &mut History, epoch: &Epoch) -> Result<bool> {
    Ok(writer.confirmed(epoch).await?.is_none())
}

async fn compare_series_keys(db: &mut PgConnection, output: &Path) -> Result<()> {
    let started = Instant::now();
    sqlx::raw_sql(
        "CREATE TEMP TABLE lab_series_map (key bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, stable uuid NOT NULL UNIQUE);
         INSERT INTO lab_series_map (stable) SELECT id FROM history_slice.stream ORDER BY id;
         CREATE TEMP TABLE lab_uuid (stream uuid NOT NULL, at timestamptz NOT NULL, number bigint NOT NULL, PRIMARY KEY(stream,at,number));
         CREATE TEMP TABLE lab_compact (stream bigint NOT NULL REFERENCES lab_series_map(key), at timestamptz NOT NULL,
                                        number bigint NOT NULL, PRIMARY KEY(stream,at,number));
         INSERT INTO lab_uuid SELECT stream,effective,row_number() OVER (ORDER BY stream,effective,identity)
             FROM history_slice.observation;
         INSERT INTO lab_compact SELECT m.key,r.at,r.number FROM lab_uuid r JOIN lab_series_map m ON m.stable=r.stream;
         ANALYZE lab_uuid; ANALYZE lab_compact; ANALYZE lab_series_map;",
    ).execute(&mut *db).await?;
    let same: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM lab_uuid) - (SELECT count(*) FROM (
           SELECT stream,at,number FROM lab_uuid INTERSECT ALL
           SELECT m.stable,r.at,r.number FROM lab_compact r JOIN lab_series_map m ON m.key=r.stream
        ) matched)",
    )
    .fetch_one(&mut *db)
    .await?;
    assert_eq!(same, 0);
    let result:Json<serde_json::Value> = sqlx::query_scalar(
        "SELECT jsonb_build_object('uuid_heap',pg_table_size('lab_uuid'),'compact_heap',pg_table_size('lab_compact'),
                'uuid_index',pg_indexes_size('lab_uuid'),'compact_index',pg_indexes_size('lab_compact'),
                'mapping_allocated',pg_total_relation_size('lab_series_map'),'rows',(SELECT count(*) FROM lab_uuid))",
    ).fetch_one(&mut *db).await?;
    std::fs::write(
        output.join("series-key-layout.json"),
        serde_json::to_vec_pretty(
            &json!({"layout":result.0,"build_seconds":started.elapsed().as_secs_f64()}),
        )?,
    )?;
    Ok(())
}

async fn storage(db: &mut PgConnection, name: &str) -> Result<serde_json::Value> {
    let sizes: Json<serde_json::Value> = sqlx::query_scalar(
        "SELECT jsonb_build_object('allocated',hypertable_size($1::text::regclass),
            'heap',sum(table_bytes),'indexes',sum(index_bytes),'toast',sum(toast_bytes))
        FROM chunks_detailed_size($1::text::regclass)",
    )
    .bind(name)
    .fetch_one(db)
    .await?;
    Ok(sizes.0)
}
