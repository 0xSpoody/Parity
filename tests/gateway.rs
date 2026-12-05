use anyhow::{Result, ensure};
use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use g::wire::{self, record::Data};
use parity_db::{analytics as a, gateway as g, market_data as m};
use prost::Message;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use std::{
    sync::{Arc, Barrier},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::watch, time::timeout};
use uuid::Uuid;

const LIFETIME: Duration = Duration::from_secs(60);

fn scopes(generation: Uuid) -> [m::Binding; 2] {
    [
        m::synthetic::binding(0, generation, 1),
        m::synthetic::binding(1, generation, 1),
    ]
}

fn hub(bindings: [m::Binding; 2], limits: g::Limits) -> Result<Arc<g::Hub>> {
    g::Hub::new(directory(bindings)?, limits)
}

fn directory(bindings: [m::Binding; 2]) -> Result<g::Directory> {
    g::Directory::synthetic(
        bindings[0].catalog_generation,
        LIFETIME,
        bindings.into_iter().flat_map(|b| {
            [
                g::Field::Quote,
                g::Field::Depth,
                g::Field::Trades,
                g::Field::Statistics,
            ]
            .map(|f| (b, f, None))
        }),
    )
}

fn key(b: m::Binding, f: g::Field) -> g::Key {
    g::Key::new(b, f)
}

fn quote(binding: m::Binding, value: i64) -> g::Update {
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
            last_price: Some(value),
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
}

fn command(rev: u64, keys: &[g::Key]) -> wire::Command {
    wire::Command {
        version: g::VERSION,
        revision: rev,
        selectors: keys.iter().map(|k| k.selector()).collect(),
        ..Default::default()
    }
}

fn read(session: &g::Session, reference: &mut g::client::Reference) -> Result<g::Outbound> {
    let out = session.poll(true).expect("missing server packet");
    reference.apply(&session.encode(&out.envelope)?)?;
    Ok(out)
}

#[test]
fn financial_presence_and_schema_compatibility() -> Result<()> {
    use g::Codec;
    let value = wire::Quote {
        last: Some(0),
        volume: None,
        ..Default::default()
    };
    assert_ne!(
        value.encode_to_vec(),
        wire::Quote::default().encode_to_vec()
    );
    assert_eq!(
        wire::Quote::decode(value.encode_to_vec().as_slice())?.last,
        Some(0)
    );
    let wide = wire::Wide {
        high: i64::MAX,
        low: u64::MAX,
    };
    assert_eq!(
        g::exact_quantity(&wire::Wide::decode(wide.encode_to_vec().as_slice())?),
        i128::MAX
    );
    let mut encoded = command(1, &[]).encode_to_vec();
    encoded.extend_from_slice(&[0xf0, 0x01, 0x01]);
    assert_eq!(g::Protobuf.decode_command(&encoded)?, command(1, &[]));
    assert!(g::Protobuf.decode_command(&[0xff]).is_err());
    assert!(
        g::Protobuf
            .decode_command(&vec![0; g::MAX_INBOUND + 1])
            .is_err()
    );
    let b = scopes(Uuid::new_v4());
    let h = hub(b, Default::default())?;
    let session = h.connect(g::Grant::isolated([key(b[0], g::Field::Quote)], LIFETIME)?)?;
    let mut wrong = command(1, &[]);
    wrong.version = 2;
    assert_eq!(session.subscribe(wrong), Err(g::StatusCode::Unsupported));
    Ok(())
}

#[test]
fn admission_duplicate_revocation_and_shared_scope() -> Result<()> {
    let b = scopes(Uuid::new_v4());
    let h = hub(b, Default::default())?;
    let left = key(b[0], g::Field::Quote);
    let right = key(b[1], g::Field::Quote);
    let grant = g::Grant::isolated([left], LIFETIME)?;
    let a = h.connect(grant.clone())?;
    let same = h.connect(grant.clone())?;
    let both = h.connect(g::Grant::isolated([left, right], LIFETIME)?)?;
    assert_eq!(
        a.subscribe(command(1, &[left, left])),
        Err(g::StatusCode::InvalidRevision)
    );
    assert_eq!(
        a.subscribe(command(1, &[right])),
        Err(g::StatusCode::Unauthorized)
    );
    for session in [&a, &same, &both] {
        assert!(session.subscribe(command(1, &[left])).is_ok());
        assert_eq!(session.poll(true).unwrap().envelope.kind, g::INITIAL);
    }
    h.publish(quote(b[0], 101), None)?;
    h.publish(quote(b[1], 202), None)?;
    let m = h.metrics();
    assert_eq!(
        (m.logical_deliveries, m.encoded_records, m.shared_references),
        (3, 2, 1)
    );
    let first = a.poll(true).unwrap().envelope.records;
    let second = same.poll(true).unwrap().envelope.records;
    let third = both.poll(true).unwrap().envelope.records;
    assert_eq!(first, second);
    assert_eq!(second, third);
    assert_eq!(first[0].as_ptr(), second[0].as_ptr());
    assert_ne!(second[0].as_ptr(), third[0].as_ptr());

    h.publish(quote(b[0], 303), None)?;
    grant.revoke();
    assert!(!a.allowed());
    let revoked = a.poll(true).unwrap().envelope;
    assert_eq!(revoked.reason, g::StatusCode::EntitlementEnded as u32);
    assert!(revoked.records.is_empty());
    assert_eq!(both.poll(true).unwrap().envelope.records.len(), 1);
    let expires = g::Grant::isolated([left], Duration::from_millis(50))?;
    let timed = h.connect(expires)?;
    std::thread::sleep(Duration::from_millis(60));
    assert_eq!(
        timed.poll(true).unwrap().envelope.reason,
        g::StatusCode::EntitlementEnded as u32
    );
    drop((timed, a, same, both));
    assert_eq!(
        (
            h.metrics().live_sessions,
            h.metrics().active_subscriptions,
            h.metrics().retained_bytes
        ),
        (0, 0, 0)
    );
    Ok(())
}

#[test]
fn snapshot_and_concurrent_publication_replace_subscription() -> Result<()> {
    let b = scopes(Uuid::new_v4());
    let h = hub(b, Default::default())?;
    let keys = b.map(|b| key(b, g::Field::Quote));
    let writer = h.clone();
    let starting = Arc::new(Barrier::new(2));
    let worker_start = starting.clone();
    let worker = std::thread::spawn(move || {
        worker_start.wait();
        for n in 1..=1_000 {
            writer.publish(quote(b[0], n), None).unwrap();
        }
    });
    let session = h.connect(g::Grant::isolated(keys, LIFETIME)?)?;
    let mut client = g::client::Reference::default();
    client.command([keys[0]])?;
    starting.wait();
    assert!(session.subscribe(command(1, &keys[..1])).is_ok());
    worker.join().unwrap();
    let initial = read(&session, &mut client)?.envelope;
    assert_eq!(initial.kind, g::INITIAL);
    let latest = if initial.watermark < 1000 {
        let updates = read(&session, &mut client)?.envelope;
        assert_eq!(updates.sequence, 1);
        assert!(updates.watermark >= initial.watermark);
        updates.watermark
    } else {
        initial.watermark
    };
    assert_eq!(latest, 1000);
    assert_eq!(client.quotes[&1].last, Some(1000));
    h.publish(quote(b[0], 1001), None)?;
    client.command([keys[1]])?;
    assert!(session.subscribe(command(2, &keys[1..])).is_ok());
    h.publish(quote(b[0], -1), None)?;
    h.publish(quote(b[1], -50), None)?;
    let replacement = read(&session, &mut client)?.envelope;
    assert_eq!(replacement.revision, 2);
    assert!(!client.quotes.contains_key(&1));
    read(&session, &mut client)?;
    assert_eq!(client.quotes[&5].last, Some(-50));
    Ok(())
}

#[test]
fn catalog_replacement_rejects_old_generation_and_reuses_compact_slot() -> Result<()> {
    let old = scopes(Uuid::new_v4());
    let mut new = scopes(Uuid::new_v4());
    new.swap(0, 1);
    let h = hub(old, Default::default())?;
    let selected = old.map(|b| key(b, g::Field::Quote));
    let grant = g::Grant::isolated(selected, LIFETIME)?;
    let session = h.connect(grant.clone())?;
    let mut initial = g::client::Reference::default();
    initial.command([selected[0]])?;
    assert!(session.subscribe(command(1, &selected[..1])).is_ok());
    let old_snapshot = read(&session, &mut initial)?;
    h.replace(directory(new)?)?;
    assert!(h.publish(quote(old[0], 99), None).is_err());
    let ended = read(&session, &mut initial)?;
    assert_eq!(ended.envelope.reason, g::StatusCode::CatalogChanged as u32);
    let restore = h.connect(grant)?;
    let mut client = g::client::Reference::default();
    client.command([selected[1]])?;
    assert!(restore.subscribe(command(1, &selected[1..])).is_ok());
    h.publish(quote(new[0], 111), None)?;
    read(&restore, &mut client)?;
    read(&restore, &mut client)?;
    assert_eq!(client.quotes[&1].last, Some(111));
    assert!(
        client
            .apply(&old_snapshot.envelope.encode_to_vec())
            .is_err()
    );
    assert!(client.stale.contains(&1));
    Ok(())
}

#[test]
fn reliable_overflow_isolated_and_latest_replaced() -> Result<()> {
    let b = scopes(Uuid::new_v4());
    let h = hub(
        b,
        g::Limits {
            slots: 2,
            batch_delay: Duration::from_millis(5),
            ..Default::default()
        },
    )?;
    let depth = key(b[0], g::Field::Depth);
    let display = key(b[0], g::Field::Quote);
    let grant = g::Grant::isolated([depth, display], LIFETIME)?;
    let stalled = h.connect(grant.clone())?;
    let reader = h.connect(grant)?;
    assert!(stalled.subscribe(command(1, &[depth])).is_ok());
    assert!(reader.subscribe(command(1, &[display])).is_ok());
    let mut client = g::client::Reference::default();
    client.command([display])?;
    read(&reader, &mut client)?;
    for n in 0..5 {
        h.publish(
            g::Update::Depth(
                b[0],
                m::BookView {
                    kind: m::DepthKind::Full,
                    bids: vec![],
                    asks: vec![],
                },
            ),
            None,
        )?;
        h.publish(quote(b[0], n), None)?;
    }
    let failed = stalled.poll(true).unwrap().envelope;
    assert_eq!(failed.reason, g::StatusCode::ClientOverflow as u32);
    let got = read(&reader, &mut client)?.envelope;
    assert_eq!(got.records.len(), 1);
    assert_eq!(client.quotes[&1].last, Some(4));
    assert_eq!(
        (h.metrics().reliable_overflows, h.metrics().coalesced),
        (1, 4)
    );
    Ok(())
}

#[test]
fn depth_snapshot_deltas_gap_and_recovery() -> Result<()> {
    let b = scopes(Uuid::new_v4());
    let h = hub(b, Default::default())?;
    let depth = key(b[0], g::Field::Depth);
    let grant = g::Grant::isolated([depth], LIFETIME)?;
    let bid = |quantity| m::Level {
        price: 100,
        quantity,
    };
    let image = |quantity| m::BookView {
        kind: m::DepthKind::Full,
        bids: vec![bid(quantity)],
        asks: vec![m::Level {
            price: 105,
            quantity: 20,
        }],
    };
    let delta = |quantity| {
        g::Update::DepthChanges(
            b[0],
            vec![m::Change {
                side: m::Side::Bid,
                level: bid(quantity),
            }],
            image(quantity),
        )
    };
    h.publish(g::Update::Depth(b[0], image(10)), None)?;
    let session = h.connect(grant.clone())?;
    let mut client = g::client::Reference::default();
    client.command([depth])?;
    assert!(session.subscribe(command(1, &[depth])).is_ok());
    h.publish(delta(15), None)?;
    read(&session, &mut client)?;
    assert_eq!(client.depth[&2].bids[0].quantity, 10);
    read(&session, &mut client)?;
    assert_eq!(client.depth[&2].bids[0].quantity, 15);
    h.publish(
        g::Update::Status {
            binding: b[0],
            field: g::Field::Depth,
            reason: g::StatusCode::UpstreamGap,
        },
        None,
    )?;
    h.publish(delta(18), None)?;
    read(&session, &mut client)?;
    assert!(client.stale.contains(&2) && client.depth.is_empty() && session.poll(true).is_none());
    h.publish(g::Update::Depth(b[0], image(20)), None)?;
    read(&session, &mut client)?;
    assert_eq!(client.depth[&2].bids[0].quantity, 20);
    assert!(!client.stale.contains(&2));
    let mut top = image(20);
    top.kind = m::DepthKind::Top(1);
    h.publish(g::Update::Depth(b[0], top), None)?;
    assert!(h.publish(delta(21), None).is_err());
    assert_eq!(
        read(&session, &mut client)?.envelope.reason,
        g::StatusCode::IngressGap as u32
    );
    Ok(())
}

#[test]
fn candle_correction_exact_volume_and_stale_signal() -> Result<()> {
    let b = scopes(Uuid::new_v4())[0];
    let frame = a::Timeframe::Seconds(60);
    let series = a::SeriesKey {
        instrument: b.instrument,
        listing: b.listing,
        source: b.source,
        method: a::Method::Trades,
        calendar: Uuid::from_u128(58),
        calendar_revision: 2,
        session_kind: a::SessionKind::Regular,
        specification: Uuid::from_u128(91),
        price_scale: b.precision.price_scale,
        quantity_scale: b.precision.quantity_scale,
    };
    let directory = g::Directory::synthetic(
        b.catalog_generation,
        LIFETIME,
        [(b, g::Field::Candles(frame), Some(series))],
    )?;
    let h = g::Hub::new(directory, Default::default())?;
    let wanted = key(b, g::Field::Candles(frame));
    let session = h.connect(g::Grant::isolated([wanted], LIFETIME)?)?;
    let now = Utc::now();
    let mut candle = a::Candle {
        interval: a::Interval {
            start: now,
            end: now + ChronoDuration::seconds(60),
            trading_date: now.date_naive(),
            session: None,
            clipped: false,
            calendar_complete: true,
        },
        prices: a::Ohlc {
            open: 0,
            high: 10,
            low: -15,
            close: -5,
        },
        volume: a::Volume {
            confirmed: Some((1_i128 << 64) + 31),
            complete: true,
        },
        observations: u64::from(u32::MAX) + 1,
        trade_count: Some(0),
        phase: a::Phase::Active,
        revision: 1,
        quality: a::Quality {
            time: a::TimeQuality::Exchange,
            complete: true,
            corrected: false,
            unresolved: false,
        },
    };
    let candle_key = a::CandleKey {
        series,
        frame,
        start: now,
    };
    let publish = |notice| {
        h.publish(
            g::Update::Candle {
                generation: b.catalog_generation,
                notice,
                frame,
            },
            None,
        )
    };
    let mut client = g::client::Reference::default();
    client.command([wanted])?;
    assert!(session.subscribe(command(1, &[wanted])).is_ok());
    read(&session, &mut client)?;
    publish(a::Notice::Active(candle_key, candle))?;
    candle.revision = 2;
    candle.phase = a::Phase::Final;
    publish(a::Notice::Completed(candle_key, candle))?;
    publish(a::Notice::Corrected(candle_key, None, 3))?;
    let envelope = read(&session, &mut client)?.envelope;
    assert_eq!(envelope.records.len(), 3);
    let completed = wire::Record::decode(envelope.records[1].clone())?;
    let Some(Data::Completed(candle)) = completed.data else {
        panic!("missing completed candle");
    };
    assert_eq!(
        g::exact_quantity(&candle.volume.unwrap()),
        (1_i128 << 64) + 31
    );
    assert_eq!(candle.trades, Some(0));
    publish(a::Notice::Stale(series))?;
    read(&session, &mut client)?;
    assert!(client.stale.contains(&1));
    Ok(())
}

#[tokio::test]
async fn ingress_overflow_invalidates_without_holding_feed_writer() -> Result<()> {
    let b = scopes(Uuid::new_v4());
    let h = hub(b, Default::default())?;
    let (sender, receiver) = g::feed(&h, 1)?;
    let client = h.connect(g::Grant::isolated([key(b[0], g::Field::Quote)], LIFETIME)?)?;
    assert!(sender.submit(quote(b[0], 0), None));
    assert!(!sender.submit(quote(b[0], 1), None));
    assert!(receiver.run(h.clone()).await.is_err());
    assert!(!h.ready() && !client.allowed());
    assert_eq!(
        client.poll(true).unwrap().envelope.reason,
        g::StatusCode::IngressGap as u32
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn loopback_wss_rejects_browser_origin_and_reconnects() -> Result<()> {
    let limit = Duration::from_secs(4);
    timeout(limit * 3, async {
        let b = scopes(Uuid::new_v4());
        let h = hub(b, Default::default())?;
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
        let tls = g::transport::configure_server(
            vec![cert.cert.der().clone()],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der())),
        )?;
        let trust = g::transport::trust(vec![cert.cert.der().clone()])?;
        let wrong = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
        let wrong = g::transport::trust(vec![wrong.cert.der().clone()])?;
        let keys = [
            key(b[0], g::Field::Quote),
            key(b[0], g::Field::Depth),
            key(b[1], g::Field::Quote),
        ];
        let grant = g::Grant::isolated(keys, LIFETIME)?;

        let metrics = Arc::new(g::transport::SocketMetrics::default());
        let server = g::transport::Server {
            hub: h.clone(),
            grant,
            tls,
            metrics: metrics.clone(),
            limits: g::transport::SocketLimits {
                heartbeat: Duration::from_millis(50),
                idle: Duration::from_secs(2),
                ..Default::default()
            },
        };
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let addr = socket.local_addr()?;
        let (stop, stopping) = watch::channel(false);
        let serving = tokio::spawn(server.serve(socket, stopping));
        assert!(
            g::transport::Dial::connect(addr, "localhost", wrong, limit)
                .await
                .is_err()
        );
        use tokio_tungstenite::{
            Connector,
            tungstenite::{self, client::IntoClientRequest},
        };
        for (name, value) in [
            ("origin", "https://example.invalid"),
            ("host", "example.invalid"),
        ] {
            let mut request =
                format!("wss://localhost:{}/gateway/v1", addr.port()).into_client_request()?;
            request.headers_mut().insert(
                tungstenite::http::header::HeaderName::from_static(name),
                tungstenite::http::HeaderValue::from_static(value),
            );
            let tcp = tokio::net::TcpStream::connect(addr).await?;
            let result = tokio_tungstenite::client_async_tls_with_config(
                request,
                tcp,
                None,
                Some(Connector::Rustls(trust.clone())),
            )
            .await;
            assert!(matches!(result, Err(tungstenite::Error::Http(response))
                if response.status() == tungstenite::http::StatusCode::FORBIDDEN));
        }
        {
            use futures_util::{SinkExt, StreamExt};
            use tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};
            let tcp=tokio::net::TcpStream::connect(addr).await?;
            let (mut ws, _) = tokio_tungstenite::client_async_tls_with_config(
                format!("wss://localhost:{}/gateway/v1", addr.port()), tcp, None, Some(Connector::Rustls(trust.clone())),
            ).await?;
            ws.send(tungstenite::Message::Close(Some(CloseFrame { code: CloseCode::Normal, reason: "".into() }))).await?;
            let reply = loop {
                match ws.next().await.transpose()? {
                    Some(tungstenite::Message::Ping(_) | tungstenite::Message::Pong(_)) => continue,
                    reply => break reply,
                }
            };
            assert!(matches!(reply, Some(tungstenite::Message::Close(Some(frame))) if frame.code == CloseCode::Normal));
        }
        let mut seen = Vec::new();
        for attempt in 0..3 {
            let mut dial =
                g::transport::Dial::connect(addr, "localhost", trust.clone(), limit).await?;
            let mut reference = g::client::Reference::default();
            g::client::subscribe(&mut dial, &mut reference, keys[..2].iter().copied(), limit)
                .await?;
            let sig = Instant::now();
            h.publish(quote(b[0], attempt), Some(sig))?;
            let received = dial.receive().await?.unwrap();
            let envelope = wire::Envelope::decode(received.as_ref())?;
            assert_eq!(reference.apply(&received)?, g::UPDATES);
            assert_eq!(reference.quotes[&1].last, Some(attempt));
            seen.push(envelope.connection);
            if attempt == 0 {
                tokio::time::sleep(Duration::from_millis(25)).await;
                g::client::subscribe(&mut dial, &mut reference, [keys[2]], limit).await?;
                h.publish(quote(b[1], 77), None)?;
                assert_eq!(
                    reference.apply(&dial.receive().await?.unwrap())?,
                    g::UPDATES
                );
                assert_eq!(reference.quotes[&5].last, Some(77));
                dial.close().await;
            } else if attempt == 1 {
                drop(dial);
            } else {
                stop.send(true)?;
                let outcome = dial.receive().await?.unwrap();
                assert_eq!(reference.apply(&outcome)?, g::RESYNC);
                assert_eq!(
                    reference.resync_reason,
                    Some(g::StatusCode::Shutdown as u32)
                );
                dial.close().await;
            }
        }
        serving.await??;
        ensure!(
            seen[0] != seen[1]
                && h.metrics().active_subscriptions == 0
                && h.metrics().live_sessions == 0
                && metrics.report().opened == 4
                && metrics.report().failed >= 3,
            "network verification"
        );
        let report = metrics.report();
        assert_eq!(report.failure_reasons["tls"], 1);
        assert_eq!(report.failure_reasons["upgrade"], 2);
        assert_eq!(report.failure_reasons["abrupt_peer_close"], 1);
        assert_eq!(report.graceful, 3);
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    Ok(())
}

#[test]
fn malformed_response_and_dictionary_order_fail_closed() -> Result<()> {
    let mut client = g::client::Reference::default();
    let id = || Bytes::copy_from_slice(Uuid::new_v4().as_bytes());
    let update = wire::Envelope {
        version: 1,
        instance: id(),
        connection: id(),
        catalog_generation: id(),
        catalog_version: 1,
        revision: 1,
        sequence: 1,
        kind: g::UPDATES,
        records: vec![Bytes::from_static(b"bad")],
        ..Default::default()
    };
    assert!(client.apply(&update.encode_to_vec()).is_err());
    assert!(client.apply(&vec![0; g::MAX_OUTBOUND + 1]).is_err());
    Ok(())
}

#[test]
fn required_record_evicts_display_before_invalidating_session() -> Result<()> {
    let bindings = scopes(Uuid::new_v4());
    let h = hub(
        bindings,
        g::Limits {
            slots: 2,
            ..Default::default()
        },
    )?;
    let wanted = [
        key(bindings[0], g::Field::Quote),
        key(bindings[1], g::Field::Quote),
        key(bindings[0], g::Field::Depth),
    ];
    let session = h.connect(g::Grant::isolated(wanted, LIFETIME)?)?;
    let mut consumer = g::client::Reference::default();
    consumer.command(wanted)?;
    assert!(session.subscribe(command(1, &wanted)).is_ok());
    read(&session, &mut consumer)?;
    h.publish(quote(bindings[0], 19), None)?;
    h.publish(quote(bindings[1], 20), None)?;
    h.publish(quote(bindings[0], 21), None)?;
    let book = |quantity| {
        g::Update::Depth(
            bindings[0],
            m::BookView {
                kind: m::DepthKind::Full,
                bids: vec![m::Level {
                    price: 100,
                    quantity,
                }],
                asks: vec![],
            },
        )
    };
    h.publish(book(10), None)?;
    h.publish(book(20), None)?;
    let view = read(&session, &mut consumer)?;
    assert_eq!(view.envelope.records.len(), 2);
    assert_eq!(consumer.depth[&2].bids[0].quantity, 20);
    assert_eq!(h.metrics().display_evicted_for_required, 2);
    assert_eq!(h.metrics().reliable_overflows, 0);
    assert_eq!(h.metrics().queue_high_items, 2);
    assert_eq!(h.metrics().retained_bytes, 0);
    assert_eq!(h.metrics().coalesced, 1);
    h.publish(book(30), None)?;
    h.publish(book(40), None)?;
    h.publish(book(50), None)?;
    let control = read(&session, &mut consumer)?;
    assert_eq!(
        control.envelope.reason,
        g::StatusCode::ClientOverflow as u32
    );
    let samples = h.overflow_samples();
    assert_eq!(samples.len(), 1);
    assert_eq!(
        (
            samples[0].payload,
            samples[0].queued_items,
            samples[0].pending_required
        ),
        ("depth_image", 2, 2)
    );
    Ok(())
}

#[test]
fn revocation_fences_concurrent_subscription_and_publisher() -> Result<()> {
    let bindings = scopes(Uuid::new_v4());
    let quote_key = key(bindings[0], g::Field::Quote);
    let h = hub(bindings, Default::default())?;
    let grant = g::Grant::isolated([quote_key], LIFETIME)?;
    let subscriber = h.connect(grant.clone())?;
    let active = h.connect(grant.clone())?;
    assert!(active.subscribe(command(1, &[quote_key])).is_ok());
    let independent = h.connect(g::Grant::isolated([quote_key], LIFETIME)?)?;
    assert!(independent.subscribe(command(1, &[quote_key])).is_ok());
    h.publish(quote(bindings[0], 0), None)?;
    let barrier = Arc::new(Barrier::new(3));
    let publish = barrier.clone();
    let access = barrier.clone();
    let observer = h.clone();
    let retry = grant.clone();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            publish.wait();
            for price in 1..100 {
                observer.publish(quote(bindings[0], price), None).unwrap();
            }
        });
        scope.spawn(|| {
            access.wait();
            let _ = subscriber.subscribe(command(1, &[quote_key]));
        });
        barrier.wait();
        retry.revoke();
    });
    assert!(h.connect(grant).is_err());
    for session in [active, subscriber] {
        let frame = session.poll(true).unwrap().envelope;
        assert_eq!(frame.reason, g::StatusCode::EntitlementEnded as u32);
        assert!(frame.records.is_empty() && frame.dictionary.is_empty());
    }
    assert_eq!(independent.poll(true).unwrap().envelope.kind, g::INITIAL);
    assert_eq!(independent.poll(true).unwrap().envelope.records.len(), 1);
    Ok(())
}

#[tokio::test]
async fn cancelled_old_feed_does_not_fence_new_catalog() -> Result<()> {
    let first = scopes(Uuid::new_v4());
    let second = scopes(Uuid::new_v4());
    let h = hub(first, Default::default())?;
    let (tx, rx) = g::feed(&h, 1)?;
    assert!(tx.submit(quote(first[0], 19), None));
    h.replace(directory(second)?)?;
    tx.invalidate();
    assert!(rx.run(h.clone()).await.is_err());
    assert!(h.ready());
    h.publish(quote(second[0], 20), None)?;
    assert!(h.ready());
    Ok(())
}

#[test]
fn cancelling_an_unsent_snapshot_releases_the_entire_subscription() -> Result<()> {
    let bindings = scopes(Uuid::new_v4());
    let h = hub(bindings, Default::default())?;
    let wanted = [key(bindings[0], g::Field::Quote)];
    let grant = g::Grant::isolated(wanted, LIFETIME)?;
    h.publish(quote(bindings[0], -42), None)?;
    let first = h.connect(grant.clone())?;
    assert!(first.subscribe(command(1, &wanted)).is_ok());
    assert!(h.metrics().retained_bytes > 0);
    assert_eq!(h.metrics().active_subscriptions, 1);
    drop(first);
    assert_eq!(h.metrics().retained_bytes, 0);
    assert_eq!(h.metrics().active_subscriptions, 0);
    h.publish(quote(bindings[0], -39), None)?;
    let replacement = h.connect(grant)?;
    let mut consumer = g::client::Reference::default();
    consumer.command(wanted)?;
    assert!(replacement.subscribe(command(1, &wanted)).is_ok());
    let snapshot = read(&replacement, &mut consumer)?;
    assert_eq!(snapshot.envelope.kind, g::INITIAL);
    assert_eq!(snapshot.envelope.sequence, 0);
    assert_eq!(consumer.quotes[&1].last, Some(-39));
    assert!(replacement.poll(true).is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abrupt_gateway_restart_requires_a_new_dictionary() -> Result<()> {
    let duration = Duration::from_secs(3);
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let tls = g::transport::configure_server(
        vec![cert.cert.der().clone()],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der())),
    )?;
    let trust = g::transport::trust(vec![cert.cert.der().clone()])?;

    let conn = async |generation: Uuid, price: i64| -> Result<_> {
        let bindings = scopes(generation);
        let h = hub(bindings, Default::default())?;
        let want = key(bindings[0], g::Field::Quote);
        let grant = g::Grant::isolated([want], LIFETIME)?;
        h.publish(quote(bindings[0], price), None)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = g::transport::Server {
            hub: h.clone(),
            grant,
            tls: tls.clone(),
            limits: Default::default(),
            metrics: Default::default(),
        };
        let (stop, running) = watch::channel(false);
        let server = tokio::spawn(server.serve(listener, running));
        let mut dial =
            g::transport::Dial::connect(address, "localhost", trust.clone(), duration).await?;
        let mut client = g::client::Reference::default();
        dial.send(client.command([want])?).await?;
        let first = timeout(duration, dial.receive()).await??.unwrap();
        assert_eq!(client.apply(&first)?, g::INITIAL);
        assert_eq!(client.quotes[&1].last, Some(price));
        Ok((h, stop, server, dial, client, first))
    };
    let first = conn(Uuid::new_v4(), -42).await?;
    let (old_hub, _old_stop, old_server, mut old_socket, mut old_client, old_initial) = first;
    old_server.abort();
    assert!(old_server.await.unwrap_err().is_cancelled());
    let stopped = timeout(duration, old_socket.receive()).await?;
    assert!(
        !matches!(stopped, Ok(Some(_))),
        "old connection survived instance loss"
    );
    old_client.invalidate();
    assert!(old_client.stale.contains(&1));

    let (_, stop, replacement, dial, mut new_client, initial) = conn(Uuid::new_v4(), -21).await?;
    let old = wire::Envelope::decode(old_initial.as_ref())?;
    let new = wire::Envelope::decode(initial.as_ref())?;
    assert_ne!(old.instance, new.instance);
    assert_ne!(old.catalog_generation, new.catalog_generation);
    assert!(new_client.apply(&old_initial).is_err());
    assert_eq!(new_client.quotes[&1].last, Some(-21));
    stop.send(true)?;
    dial.close().await;
    replacement.await??;
    assert_eq!(old_hub.metrics().live_sessions, 0);
    assert_eq!(old_hub.metrics().retained_bytes, 0);
    Ok(())
}
