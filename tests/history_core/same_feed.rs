use super::*;
use parity_db::{
    analytics::{Calendar, Session, SessionKind},
    gateway as g,
};
use prost::Message;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use std::sync::{Arc, Mutex};
use tokio::{net::TcpListener, sync::watch, task::JoinSet, time::timeout};

const EVENTS: u64 = 120;
const CLIENTS: usize = 4;

pub(super) async fn verify(
    service: &HistoryService,
    cfg: &PgConnectOptions,
    output: &Path,
) -> Result<()> {
    let started = DateTime::parse_from_rfc3339("2025-10-03T09:00:00Z")?.to_utc();
    let mut reports = Vec::new();
    for (history_enabled, sleep_us, outage) in [
        (false, 2_000, false),
        (false, 100, false),
        (true, 2_000, false),
        (true, 100, false),
        (true, 100, true),
    ] {
        let until = started + TimeDelta::seconds(6);
        let date = started.date_naive();
        let calendar = Arc::new(Calendar::new(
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
                open: started,
                close: until,
            }],
        )?);
        let mut fixture = Fixture::with_calendar(
            Uuid::new_v4(),
            Uuid::new_v4(),
            None,
            started..until,
            Method::Trades,
            vec![SECOND],
            calendar,
        )?;
        let epoch = fixture.epoch.clone();
        let access = super::access(Uuid::new_v4(), "synthetic-internal", &[epoch.series], &USES);
        let evidence = Evidence {
            currency: None,
            multiplier: None,
            permission: service
                .admit_capture(&access, epoch.series, true, true)
                .await?
                .unwrap(),
            quality: Quality::Observed,
        };
        let routes = fixture.gateway_routes();
        let keys = routes.map(|(binding, field, _)| g::Key::new(binding, field));
        let hub = g::Hub::new(
            g::Directory::synthetic(epoch.catalog_generation, Duration::from_secs(30), routes)?,
            g::Limits {
                sessions: CLIENTS,
                ..g::Limits::default()
            },
        )?;
        let grant = g::Grant::isolated(keys, Duration::from_secs(30))?;
        let key = Uuid::new_v4().simple().to_string();
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
        let tmp = tempfile::tempdir()?;
        let roots = vec![certificate.cert.der().clone()];
        let tls = g::transport::configure_server(
            roots.clone(),
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
                certificate.signing_key.serialize_der(),
            )),
        )?;
        let local = g::transport::Server {
            hub: hub.clone(),
            identity: Arc::new(g::transport::Identity::new(&key, grant)?),
            tls,
            limits: g::transport::SocketLimits::default(),
            metrics: Arc::new(g::transport::SocketMetrics::instrumented()),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (stop, stop_rx) = watch::channel(false);
        let transport = tokio::spawn(local.serve(listener, stop_rx));
        let (sink, ingress) = g::feed(&hub, 4096)?;
        let fanout = tokio::spawn(ingress.run(hub.clone()));
        let tls = g::transport::trust(roots)?;
        let mut clients = JoinSet::new();
        let dispatches = Arc::new(Mutex::new(vec![None; EVENTS as usize]));
        for client in 0..CLIENTS {
            let mut dial = g::transport::Dial::connect(
                addr,
                "localhost",
                &key,
                tls.clone(),
                Duration::from_secs(3),
            )
            .await?;
            let mut reference = g::client::Reference::default();
            g::client::subscribe(&mut dial, &mut reference, keys, Duration::from_secs(3)).await?;
            let dispatches = Arc::clone(&dispatches);
            clients.spawn(async move {
                if client == 0 {
                    tokio::time::sleep(Duration::from_millis(35)).await;
                }
                collect(dial, reference, dispatches).await
            });
        }
        let (spool, capture) = if history_enabled {
            let (spool, capture) = stream_capture(
                &tmp.path().join("journal"),
                epoch.clone(),
                256,
                SegmentOptions::default(),
                |_| {},
            )?;
            (Some(spool), Some(capture))
        } else {
            (None, None)
        };
        let producer_sink = sink.clone();
        let producer = tokio::task::spawn_blocking(move || {
            let samples = (0..EVENTS).map(|index| {
                std::thread::sleep(Duration::from_micros(sleep_us));
                dispatches.lock().unwrap()[index as usize] = Some(Instant::now());
                (started + TimeDelta::milliseconds(50 * index as i64), date)
            });
            let report = fixture.forward_samples(
                samples,
                evidence,
                capture.as_ref(),
                Some(&producer_sink),
            )?;
            if let Some(capture) = capture {
                capture.finish(true)?;
            }
            Ok::<_, anyhow::Error>(report)
        });
        let (producer, drained) = tokio::join!(producer, async {
            let mut attempts = 0;
            if let Some(spool) = &spool {
                if outage {
                    let interrupted = TcpListener::bind("127.0.0.1:0").await?;
                    let port = interrupted.local_addr()?.port();
                    let responder = tokio::spawn(async move {
                        while let Ok((connection, _)) = interrupted.accept().await {
                            drop(connection);
                        }
                    });
                    let result = spool
                        .drain_authorized(
                            cfg.clone().port(port),
                            DrainOptions {
                                retry_ms: 200,
                                ..DrainOptions::default()
                            },
                            service,
                            &access,
                            |event| {
                                if event.get("state").and_then(|value| value.as_str())
                                    == Some("degraded")
                                {
                                    attempts += 1;
                                }
                            },
                        )
                        .await;
                    responder.abort();
                    anyhow::ensure!(
                        result.is_err() && attempts > 0,
                        "historical endpoint fault did not interrupt the drain"
                    );
                    let query = request(
                        epoch.series,
                        Shape::Raw(ObservationKind::Trade),
                        started,
                        until,
                        64,
                    );
                    anyhow::ensure!(
                        service.read(&access, query, None).await?.items.is_empty(),
                        "failed endpoint prematurely acknowledged history"
                    );
                }
                let report = spool
                    .drain_authorized(
                        cfg.clone(),
                        DrainOptions::default(),
                        service,
                        &access,
                        |_| {},
                    )
                    .await?;
                Ok::<_, anyhow::Error>((Some(report), attempts))
            } else {
                Ok((None, attempts))
            }
        });
        let sample = producer??;
        let (drain, attempts) = drained?;
        let mut checked = Vec::new();
        while let Some(result) = clients.join_next().await {
            checked.push(result??);
        }
        let metrics = hub.metrics();
        assert_eq!(checked.len(), CLIENTS);
        assert_eq!(metrics.reliable_overflows, 0);
        if let Some(drain) = &drain {
            assert!(drain.sealed && drain.gap.is_none() && drain.reclaimed_segments > 0);
            let raw = normalized_page(
                service,
                &access,
                request(
                    epoch.series,
                    Shape::Raw(ObservationKind::Trade),
                    started,
                    until,
                    64,
                ),
            )
            .await?;
            let seen: Vec<_> = raw.iter().rev().map(|row| row.sequence.unwrap()).collect();
            assert_eq!(seen, required_trades());
            assert_eq!(drain.verified_trade_frames, seen.len() as u64);
            let history = service
                .read(
                    &access,
                    request(epoch.series, Shape::Latest(SECOND), started, until, 20),
                    None,
                )
                .await?;
            assert!(
                history
                    .items
                    .iter()
                    .any(|item| matches!(item, Item::Candle(_)))
            );
        }
        stop.send(true)?;
        transport.await??;
        drop(sink);
        fanout.await??;
        reports.push(
                json!({"history":history_enabled,"offered":EVENTS,"sleep_us":sleep_us,"endpoint_outage":outage,"endpoint_retries":attempts,
                "clients":checked,"live":sample,"drain":drain,"gateway":metrics}),
            );
        std::fs::write(
            output.join("same-feed.json"),
            serde_json::to_vec_pretty(&reports)?,
        )?;
    }
    Ok(())
}

fn required_trades() -> Vec<u64> {
    (1..=EVENTS)
        .filter(|&n| n > 1 && (matches!((n - 1) % 12, 0 | 10 | 11)))
        .collect()
}

async fn collect(
    mut dial: g::transport::Dial,
    mut reference: g::client::Reference,
    dispatches: Arc<Mutex<Vec<Option<Instant>>>>,
) -> Result<serde_json::Value> {
    let mut trades = Vec::new();
    let mut deltas = 0;
    let mut images = 0;
    let mut delay = Vec::new();
    let began = Instant::now();
    let initial_gaps = reference.gaps;
    let mut source_resets = 0;
    let expected = required_trades();
    while trades.len() < expected.len() || deltas < 10 || reference.candle_count() == 0 {
        anyhow::ensure!(
            began.elapsed() < Duration::from_secs(4),
            "same-feed client did not complete"
        );
        let bytes = timeout(Duration::from_secs(2), dial.receive())
            .await??
            .context("gateway closed before oracle")?;
        let received = Instant::now();
        assert_eq!(reference.apply(&bytes)?, g::UPDATES);
        let envelope = g::wire::Envelope::decode(bytes)?;
        for payload in envelope.records {
            use g::wire::record::Data;
            let row = g::wire::Record::decode(payload)?;
            match row.data {
                Some(Data::Trade(trade)) => {
                    assert_eq!(trade.price, -100);
                    assert_eq!(trade.quantity, 2);
                    let sequence = trade.source_sequence.context("missing gateway sequence")?;
                    trades.push(sequence);
                    let dispatched = dispatches.lock().unwrap()[sequence as usize - 1]
                        .context("missing sampled dispatch")?;
                    delay.push(received.saturating_duration_since(dispatched).as_micros());
                }
                Some(Data::Book(book)) if book.mode == 0 => deltas += 1,
                Some(Data::Book(_)) => images += 1,
                Some(Data::Status(status)) => {
                    assert_eq!(status.code, g::StatusCode::UpstreamReset as u32);
                    source_resets += 1;
                }
                _ => {}
            }
        }
    }
    assert_eq!(trades, expected);
    assert_eq!(deltas, 10);
    assert!(images > 0 && reference.gaps == initial_gaps + source_resets);
    assert!(source_resets <= 1);
    dial.close().await;
    delay.sort_unstable();
    Ok(
        json!({"required_trades":trades.len(),"depth_deltas":deltas,"depth_images":images,
        "candles_seen":reference.candle_count(),"trade_after_dispatch_us":delay,"elapsed_ms":began.elapsed().as_millis()}),
    )
}
