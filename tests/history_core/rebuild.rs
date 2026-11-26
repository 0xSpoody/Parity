use super::*;
use parity_db::analytics::{Calendar, SeriesConfig, Session, SessionKind};
use parity_db::history::Rebuild;
use std::sync::Arc;

pub(super) async fn verify(
    service: &HistoryService,
    cfg: &PgConnectOptions,
    db: &mut History,
) -> Result<()> {
    let from = DateTime::parse_from_rfc3339("2025-10-01T09:00:00Z")?.to_utc();
    let until = from + TimeDelta::seconds(6);
    let day = from.date_naive();
    let calendar = Arc::new(Calendar::new(
        Uuid::new_v4(),
        1,
        "Etc/UTC",
        day,
        day,
        &[Session {
            id: 1,
            volume_session: 1,
            date: day,
            kind: SessionKind::Regular,
            open: from,
            close: until,
        }],
    )?);
    let mut fixture = Fixture::with_calendar(
        Uuid::new_v4(),
        Uuid::new_v4(),
        None,
        from..until,
        Method::Trades,
        vec![SECOND, Timeframe::Daily],
        calendar.clone(),
    )?;
    let original = fixture.epoch.clone();
    let access = super::access(
        Uuid::new_v4(),
        "synthetic-internal",
        &[original.series],
        &USES,
    );
    let permission = service
        .admit_capture(&access, original.series, true, true)
        .await?
        .unwrap();
    let evidence = Evidence {
        currency: None,
        multiplier: None,
        permission,
        quality: Quality::Observed,
    };
    let dir = tempfile::tempdir()?;
    let (spool, capture) = stream_capture(
        &dir.path().join("rebuild"),
        original.clone(),
        512,
        SegmentOptions::default(),
        |_| {},
    )?;
    fixture.mixed(24, 4, evidence, Some(&capture))?;
    capture.finish(true)?;
    spool
        .drain_authorized(
            cfg.clone(),
            DrainOptions::default(),
            service,
            &access,
            |_| {},
        )
        .await?;
    let trades = request(
        original.series,
        Shape::Raw(ObservationKind::Trade),
        from,
        until,
        50,
    );
    let raw = normalized_page(service, &access, trades).await?;
    assert_eq!(raw.len(), 5);
    let mut amendment = original.clone();
    amendment.epoch = Uuid::new_v4();
    amendment.predecessor = Some(original.epoch);
    let proof = Uuid::new_v4();
    amendment.backfill = Some(Backfill {
        gap_epoch: None,
        evidence: proof,
    });
    let binding =
        md::synthetic::binding(0, amendment.catalog_generation, amendment.catalog_version);
    let now = Instant::now();
    let changes = [
        (
            raw[0].id,
            Some(Level {
                price: 50,
                quantity: 7,
            }),
        ),
        (raw[1].id, None),
        (raw[2].id, None),
    ];
    let mut batch = Vec::new();
    for (n, (target, replacement)) in changes.into_iter().enumerate() {
        let id = ObservationId::Capture {
            epoch: amendment.epoch,
            ordinal: n as u64 + 1,
        };
        let record = ObservationRecord::control(
            &amendment,
            binding,
            HistoryEvent {
                connection: Uuid::new_v4(),
                sequence: None,
                trading_date: day,
                times: Times {
                    exchange: None,
                    provider: None,
                    received_utc: from,
                    received: now,
                    normalized: now,
                },
                payload: Payload::TradeAmendment {
                    original: target,
                    prior: None,
                    replacement,
                    evidence: proof,
                },
            },
            id,
            Clock::ExchangeOrReception,
            evidence,
        )?;
        batch.push((n as i64 + 1, Frame::observed(record, Vec::new())));
    }
    batch.push((4, Frame::close(None)));
    assert!(
        service
            .persist(&access, db, &amendment, &batch)
            .await?
            .sealed
    );
    let mut rebuild = amendment.clone();
    rebuild.predecessor = Some(amendment.epoch);
    rebuild.epoch = Uuid::new_v4();
    let config = SeriesConfig {
        binding,
        connection: Uuid::new_v4(),
        calendar,
        session_kind: SessionKind::Regular,
        specification: rebuild.series.specification,
        method: Method::Trades,
        clock: Clock::Exchange,
        complete_trades: true,
        minimum_seconds: 1,
        frames: vec![SECOND, Timeframe::Daily],
    };
    let before = service
        .read(
            &access,
            request(
                original.series,
                Shape::Latest(Timeframe::Daily),
                from,
                until,
                10,
            ),
            None,
        )
        .await?;
    assert!(matches!(
        service
            .rebuild_trades(&access, db, &rebuild, config.clone())
            .await?,
        Rebuild::Applied(_)
    ));
    let daily = service
        .read(
            &access,
            request(
                original.series,
                Shape::Latest(Timeframe::Daily),
                from,
                until,
                10,
            ),
            None,
        )
        .await?;
    let Item::Candle(corrected) = daily.items[0] else {
        panic!("missing corrected daily candle")
    };
    let bar = corrected.revision.value.unwrap();
    assert_eq!(
        (
            bar.prices.open,
            bar.prices.high,
            bar.prices.low,
            bar.prices.close
        ),
        (-100, 50, -100, 50)
    );
    assert_eq!(
        (bar.volume.confirmed, bar.trade_count, bar.quality.corrected),
        (Some(11), Some(3), true)
    );
    let after = service
        .read(
            &access,
            request(
                original.series,
                Shape::Editions(Timeframe::Daily),
                from,
                until,
                10,
            ),
            None,
        )
        .await?;
    assert!(after.items.contains(&before.items[0]));
    let after = service
        .read(
            &access,
            request(original.series, Shape::Editions(SECOND), from, until, 30),
            None,
        )
        .await?;
    assert!(
        after
            .items
            .iter()
            .any(|x| matches!(x,Item::Candle(e) if e.revision.value.is_none()))
    );
    assert_eq!(normalized_page(service, &access, trades).await?, raw);
    let mut restart = History::connect(cfg.clone()).await?;
    assert!(matches!(
        service
            .rebuild_trades(&access, &mut restart, &rebuild, config.clone())
            .await?,
        Rebuild::Unchanged
    ));
    let mut incomplete = rebuild.clone();
    incomplete.from += TimeDelta::seconds(1);
    assert!(matches!(
        service
            .rebuild_trades(&access, &mut restart, &incomplete, config)
            .await?,
        Rebuild::Incomplete(_)
    ));
    Ok(())
}
