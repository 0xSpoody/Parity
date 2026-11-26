//! Synthetic wire-format fixtures derived from public protocol documentation.
use std::{
    hint::black_box,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::{TimeDelta, Utc};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::{sleep, timeout},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use uuid::Uuid;

use super::super::{
    Binding, Decimal, DepthKind, Event, Fault, FeedAuthorization, Freshness, NoConsumer, Reconnect,
    Source, bounded_sink,
};
use super::*;
use crate::runtime::{CatalogStore, Limits, kite_fixture};

const fn uid(id: u128) -> Uuid {
    Uuid::from_u128(id)
}

fn window() -> Window {
    let now = Utc::now();
    Window {
        date: now.date_naive(),
        opens: now - TimeDelta::hours(1),
        closes: now + TimeDelta::hours(1),
    }
}

fn route(segment: Segment) -> Route {
    Route {
        namespace: uid(1_000_000_005),
        capability: uid(1_000_000_007),
        venue: Some(uid(1_000_000_001)),
        segment: Some(uid(1_000_000_002)),
        wire_segment: segment,
        window: window(),
    }
}

fn auth() -> FeedAuthorization {
    FeedAuthorization::synthetic(Source {
        provider: uid(1_000_000_003),
        dataset: uid(333),
        stream: 1,
    })
    .unwrap()
}

fn selection(token: u32, mode: Mode, target: u128) -> Selection {
    Selection {
        token,
        mode,
        route: 0,
        instrument: uid(target),
        listing: Some(uid(1_100_000_000 + target)),
        series: None,
        reference_price_scale: None,
    }
}

fn bind(store: &CatalogStore, token: u32, mode: Mode, target: u128) -> (Binding, Instant) {
    selection(token, mode, target)
        .resolve(
            store,
            auth(),
            &route(Segment::from_token(token).unwrap()),
            Duration::from_secs(90),
        )
        .unwrap()
}

fn new_store() -> CatalogStore {
    let store = CatalogStore::new(
        Limits::default(),
        vec![
            route(Segment::Nse).provider_route(auth().source().provider),
            index_route().provider_route(auth().source().provider),
        ],
    );
    kite_fixture(&store, 1, false);
    store
}

fn index_route() -> Route {
    Route {
        namespace: uid(1_000_000_009),
        venue: None,
        segment: None,
        ..route(Segment::Index)
    }
}

#[test]
fn index_quote_is_indicative_and_timestamped_without_depth_or_trades() {
    let store = new_store();
    let selected = Selection {
        token: 1289,
        mode: Mode::Full,
        route: 0,
        instrument: uid(2),
        listing: None,
        series: None,
        reference_price_scale: Some(3),
    };
    let route = index_route();
    let (binding, deadline) = selected
        .resolve(&store, auth(), &route, Duration::from_secs(60))
        .unwrap();
    let now = Instant::now();
    let mut lane = Lane::new(auth(), binding, deadline, now).unwrap();
    lane.add(1289, binding, Mode::Full, route.window, now)
        .unwrap();
    let mut bytes = packet(1289, Mode::Full);
    let epoch = Utc::now().timestamp() as u32;
    bytes[28..32].copy_from_slice(&epoch.to_be_bytes());
    ingest(&mut lane, &frame(&[bytes])).unwrap();
    let key = lane.key(1289).unwrap();
    let (quote, extra) = lane.reader().quote_details(key, Instant::now()).unwrap();
    assert_eq!(quote.last_price, Some(100_000));
    assert_eq!(
        quote.times.unwrap().exchange.unwrap().timestamp(),
        i64::from(epoch)
    );
    assert_eq!(quote.times.unwrap().provider, None);
    assert_eq!(quote.volume, None);
    assert_eq!(extra, None);
    assert!(lane.reader().book(key, Instant::now()).is_none());
}

fn lane(store: &CatalogStore, chosen: &[(u32, Mode, u128)]) -> Lane {
    let (first, deadline) = bind(store, chosen[0].0, chosen[0].1, chosen[0].2);
    let now = Instant::now();
    let mut lane = Lane::new(auth(), first, deadline, now).unwrap();
    for &(token, mode, target) in chosen {
        let (binding, _) = bind(store, token, mode, target);
        lane.add(token, binding, mode, window(), now).unwrap();
    }
    lane
}

fn packet(token: u32, mode: Mode) -> Vec<u8> {
    let index = token & 0xff == 9;
    let currency = token & 0xff == 3;
    let size = match (mode, index) {
        (Mode::Ltp, _) => 8,
        (Mode::Quote, true) => 28,
        (Mode::Full, true) => 32,
        (Mode::Quote, false) => 44,
        (Mode::Full, false) => 184,
    };
    let (mid, tick) = if currency {
        (834_250_000u32, 25_000)
    } else {
        (10_000, 5)
    };
    let mut bytes = vec![0; size];
    let mut put = |at, value: u32| {
        bytes[at..at + 4].copy_from_slice(&value.to_be_bytes());
    };
    put(0, token);
    put(4, mid);
    if mode == Mode::Ltp {
        return bytes;
    }
    if index {
        for (at, price) in [
            (8, mid + tick),
            (12, mid - tick),
            (16, mid),
            (20, mid - 2 * tick),
        ] {
            put(at, price);
        }
        return bytes;
    }
    for (at, raw) in [
        (8, 3),
        (12, mid + 1),
        (16, 300),
        (20, 100),
        (24, 200),
        (28, mid + 1),
        (32, mid + 2 * tick),
        (36, mid - 2 * tick),
        (40, mid - tick),
    ] {
        put(at, raw);
    }
    if mode == Mode::Full {
        for (at, raw) in [(48, 2), (52, 3), (56, 1)] {
            put(at, raw);
        }
        for i in 0..10 {
            let price = if i < 5 {
                mid - tick * (i + 1)
            } else {
                mid + tick * (i - 4)
            };
            put(64 + 12 * i as usize, 10);
            put(68 + 12 * i as usize, price);
        }
        bytes[72..74].copy_from_slice(&300u16.to_be_bytes());
    }
    bytes
}

fn frame(packets: &[Vec<u8>]) -> Vec<u8> {
    let mut frame = (packets.len() as u16).to_be_bytes().to_vec();
    for packet in packets {
        frame.extend_from_slice(&(packet.len() as u16).to_be_bytes());
        frame.extend_from_slice(packet);
    }
    frame
}

fn ingest(lane: &mut Lane, bytes: &[u8]) -> Result<(), Fault> {
    lane.receive(
        lane.connection(),
        bytes,
        Utc::now(),
        Instant::now(),
        &mut NoConsumer,
        |_| {},
    )
}

#[test]
fn older_exchange_image_is_rejected_even_after_an_untimed_image() {
    let store = new_store();
    let mut lane = lane(&store, &[(257, Mode::Full, 4)]);
    let base = Utc::now().timestamp() as u32 - 2;
    let mut input = packet(257, Mode::Full);
    let key = lane.key(257).unwrap();
    for seconds in [base, 0, base - 1, base + 1] {
        input[60..64].copy_from_slice(&seconds.to_be_bytes());
        ingest(&mut lane, &frame(&[input.clone()])).unwrap();
    }
    assert_eq!(lane.diagnostics().late, 1);
    assert_eq!(lane.diagnostics().applied, 3);
    assert_eq!(
        lane.reader()
            .quote(key, Instant::now())
            .unwrap()
            .times
            .unwrap()
            .exchange
            .unwrap()
            .timestamp(),
        i64::from(base + 1)
    );
}

#[test]
fn documented_layouts_divisors_controls_and_adversarial_frames() {
    let cases = [
        (257, Mode::Ltp),
        (514, Mode::Quote),
        (771, Mode::Full),
        (1031, Mode::Full),
        (1289, Mode::Quote),
        (1289, Mode::Full),
        (1289, Mode::Ltp),
        (1542, Mode::Full),
        (1804, Mode::Quote),
    ];
    let packets = cases.map(|(token, mode)| packet(token, mode));
    let bytes = frame(&packets);
    let Frame::Packets(decoded) = Frame::decode(&bytes).unwrap() else {
        panic!("data frame")
    };
    assert_eq!(
        decoded.map(|p| (p.token(), p.mode())).collect::<Vec<_>>(),
        cases
    );
    assert_eq!(Segment::from_token(771).unwrap().scale(), 7);
    assert_eq!(Segment::from_token(1542).unwrap().scale(), 4);
    assert_eq!(Segment::from_token(1804).unwrap().scale(), 4);
    assert!(matches!(Frame::decode(&[0]), Ok(Frame::Heartbeat)));
    assert!(matches!(Frame::decode(&[]), Err(Fault::Malformed)));
    for len in 2..bytes.len() {
        assert!(Frame::decode(&bytes[..len]).is_err(), "truncated at {len}");
    }
    assert!(matches!(Frame::decode(&[0, 0]), Err(Fault::Malformed)));
    assert!(matches!(Frame::decode(&[255, 255]), Err(Fault::Limit)));
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(matches!(Frame::decode(&trailing), Err(Fault::Malformed)));
    assert!(matches!(
        Frame::decode(&frame(&[vec![0; 9]])),
        Err(Fault::Unsupported)
    ));
    assert!(matches!(
        Frame::decode(&vec![0; super::protocol::MAX_BINARY + 1]),
        Err(Fault::Limit)
    ));
    let mut mixed = packet(1289, Mode::Full);
    mixed[..4].copy_from_slice(&257u32.to_be_bytes());
    let mixed = frame(&[mixed]);
    let Frame::Packets(mut parsed) = Frame::decode(&mixed).unwrap() else {
        panic!("fixture frame")
    };
    assert_eq!(parsed.next().unwrap().segment(), Err(Fault::Malformed));
    assert_eq!(
        decode_text(r#"{"type":"error","data":"discard me"}"#),
        Ok(TextControl::ProviderError)
    );
    assert_eq!(
        decode_text(r#"{"type":"message","data":"fixture"}"#),
        Ok(TextControl::Notice)
    );
    assert_eq!(
        decode_text(r#"{"type":"order","data":{}}"#),
        Ok(TextControl::OrderPostback)
    );
    assert_eq!(
        decode_text(r#"{"type":"unknown"}"#),
        Ok(TextControl::Unknown)
    );
    assert_eq!(
        decode_text(r#"{"type":"error","data":{}}"#),
        Err(Fault::Malformed)
    );
    assert_eq!(decode_text("{"), Err(Fault::Malformed));
    assert_eq!(
        decode_text(&" ".repeat(super::protocol::MAX_TEXT + 1)),
        Err(Fault::Limit)
    );
}

#[test]
fn mapping_precision_generation_ordering_and_freshness() {
    let store = new_store();
    let mut session = lane(&store, &[(257, Mode::Full, 4), (771, Mode::Full, 6)]);
    let reader = session.reader();
    let key = session.key(257).unwrap();
    let currency = session.key(771).unwrap();
    assert_eq!(session.pending(), 2);
    assert!(reader.book(key, Instant::now()).is_none());
    ingest(
        &mut session,
        &frame(&[
            packet(257, Mode::Quote),
            packet(514, Mode::Quote),
            packet(257, Mode::Full),
            packet(771, Mode::Full),
        ]),
    )
    .unwrap();
    assert_eq!(
        (
            session.pending(),
            session.stale(Instant::now()),
            session.diagnostics().awaiting_mode,
            session.diagnostics().unknown
        ),
        (0, 0, 1, 1)
    );
    let (quote, details) = reader.quote_details(currency, Instant::now()).unwrap();
    assert_eq!(quote.last_price, Some(834_250_000));
    assert_eq!(details.unwrap().average, Some(Decimal::new(834_250_001, 7)));
    assert_eq!(quote.statistics.open, Some(834_250_001));
    assert_eq!(quote.volume, Some(300));
    assert_eq!(quote.open_interest, Some(2));
    assert_eq!(quote.times.unwrap().exchange, None);
    let book = reader.book(key, Instant::now()).unwrap();
    assert_eq!(
        (book.kind, book.bids.len(), book.asks.len()),
        (DepthKind::Top(5), 5, 5)
    );
    assert_eq!(
        reader
            .quote(key, Instant::now() + Duration::from_secs(6))
            .unwrap()
            .freshness,
        Freshness::Stale
    );
    session.set_mode(257, Mode::Ltp, Instant::now()).unwrap();
    assert!(reader.book(key, Instant::now()).is_none());
    assert_eq!(
        session.set_mode(257, Mode::Full, Instant::now()),
        Err(Fault::StaleSubscription)
    );
    ingest(&mut session, &frame(&[packet(257, Mode::Ltp)])).unwrap();
    let before = session.connection();
    let old_catalog = store.current().unwrap();
    kite_fixture(&store, 2, true);
    assert_eq!(
        session.verify_catalog(store.current().unwrap().generation()),
        Err(Fault::StaleCatalog)
    );
    assert_eq!(
        selection(257, Mode::Ltp, 4).resolve(
            &store,
            auth(),
            &route(Segment::Nse),
            Duration::from_secs(2)
        ),
        Err(Fault::Unresolved)
    );
    let mut fresh = lane(&store, &[(257, Mode::Ltp, 8)]);
    assert_eq!(
        fresh.receive(
            before,
            &frame(&[packet(257, Mode::Ltp)]),
            Utc::now(),
            Instant::now(),
            &mut NoConsumer,
            |_| {}
        ),
        Err(Fault::StaleConnection)
    );
    ingest(&mut fresh, &frame(&[packet(257, Mode::Ltp)])).unwrap();
    assert_eq!(
        fresh
            .reader()
            .quote(fresh.key(257).unwrap(), Instant::now())
            .unwrap()
            .instrument,
        uid(8)
    );
    let old = Arc::downgrade(&old_catalog);
    drop(old_catalog);
    assert!(old.upgrade().is_none());
    assert!(fresh.poll_timeout(Instant::now() + Duration::from_secs(11)));
    assert_eq!(fresh.stale(Instant::now()), 1);
}

#[test]
fn incomplete_depth_or_invalid_session_never_leaves_healthy_state() {
    let store = new_store();
    let mut session = lane(&store, &[(257, Mode::Full, 4)]);
    let key = session.key(257).unwrap();
    ingest(&mut session, &frame(&[packet(257, Mode::Full)])).unwrap();
    let mut partial = packet(257, Mode::Full);
    partial[64..76].fill(0);
    assert_eq!(
        ingest(&mut session, &frame(&[partial])),
        Err(Fault::InvalidBook)
    );
    assert!(session.reader().book(key, Instant::now()).is_none());
    let (binding, deadline) = bind(&store, 257, Mode::Ltp, 4);
    let now = Instant::now();
    let mut next = Lane::new(auth(), binding, deadline, now).unwrap();
    let mut tomorrow = window();
    tomorrow.opens += TimeDelta::days(1);
    tomorrow.closes += TimeDelta::days(1);
    tomorrow.date += TimeDelta::days(1);
    next.add(257, binding, Mode::Ltp, tomorrow, now).unwrap();
    assert_eq!(
        ingest(&mut next, &frame(&[packet(257, Mode::Ltp)])),
        Err(Fault::InvalidSession)
    );
}

#[tokio::test]
async fn loopback_wire_subscription_receive_ping_reconnect_and_http_auth() {
    let store = new_store();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for expected in [4, 8] {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let subscribe = ws.next().await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(subscribe.to_text().unwrap()).unwrap(),
                json!({"a":"subscribe","v":[257]})
            );
            let mode = ws.next().await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(mode.to_text().unwrap()).unwrap(),
                json!({"a":"mode","v":["full",[257]]})
            );
            ws.send(Message::Binary(vec![0].into())).await.unwrap();
            ws.send(Message::Ping(vec![1].into())).await.unwrap();
            assert!(matches!(
                ws.next().await.unwrap().unwrap(),
                Message::Pong(_)
            ));
            ws.send(Message::Binary(
                frame(&[packet(257, Mode::Quote), packet(257, Mode::Full)]).into(),
            ))
            .await
            .unwrap();
            if expected == 4 {
                let unsubscribe = ws.next().await.unwrap().unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(unsubscribe.to_text().unwrap()).unwrap(),
                    json!({"a":"unsubscribe","v":[257]})
                );
            }
            ws.close(None).await.unwrap();
        }
        let (mut stream, _) = listener.accept().await.unwrap();
        assert!(stream.read(&mut [0u8; 1024]).await.unwrap() > 0);
        stream.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 20\r\nConnection: close\r\n\r\nsecret-error-content").await.unwrap();
    });
    let mut old = None;
    let mut retry =
        Reconnect::new(Duration::from_millis(2), Duration::from_millis(40), 11).unwrap();
    for expected in [4, 8] {
        let mut socket = Socket::loopback(address, Duration::from_secs(2))
            .await
            .unwrap();
        let mut session = lane(&store, &[(257, Mode::Full, expected)]);
        socket.subscribe(&[257]).await.unwrap();
        socket.set_mode(Mode::Full, &[257]).await.unwrap();
        let data = frame(&[packet(257, Mode::Full)]);
        if let Some(previous) = old {
            assert_eq!(
                session.receive(
                    previous,
                    &data,
                    Utc::now(),
                    Instant::now(),
                    &mut NoConsumer,
                    |_| {}
                ),
                Err(Fault::StaleConnection)
            );
        }
        for _ in 0..3 {
            match socket.receive().await.unwrap() {
                SocketEvent::Binary {
                    bytes,
                    utc,
                    received,
                } => session
                    .receive(
                        session.connection(),
                        &bytes,
                        utc,
                        received,
                        &mut NoConsumer,
                        |_| {},
                    )
                    .unwrap(),
                SocketEvent::Heartbeat => session.heartbeat(Instant::now()).unwrap(),
                _ => panic!("expected fixture traffic"),
            }
        }
        assert_eq!(session.diagnostics().applied, 1);
        assert_eq!(
            session
                .reader()
                .quote(session.key(257).unwrap(), Instant::now())
                .unwrap()
                .instrument,
            uid(expected)
        );
        if expected == 4 {
            session.remove(257).unwrap();
            socket.unsubscribe(&[257]).await.unwrap();
            let (binding, _) = bind(&store, 257, Mode::Full, 4);
            assert_eq!(
                session.add(257, binding, Mode::Full, window(), Instant::now()),
                Err(Fault::Ambiguous)
            );
        }
        assert!(matches!(
            socket.receive().await.unwrap(),
            SocketEvent::Closed
        ));
        session.disconnect();
        old = Some(session.connection());
        if expected == 4 {
            kite_fixture(&store, 2, true);
            sleep(retry.next_delay()).await;
        }
    }
    assert!(matches!(
        Socket::loopback(address, Duration::from_secs(2)).await,
        Err(FeedError::Authentication)
    ));
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn transport_times_out_then_reports_abrupt_peer_loss() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (break_socket, wait_for_break) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.send(Message::Binary(frame(&[packet(257, Mode::Full)]).into()))
            .await
            .unwrap();
        wait_for_break.await.unwrap();
        drop(ws);
    });
    let store = new_store();
    let mut lane = lane(&store, &[(257, Mode::Full, 4)]);
    let mut socket = Socket::loopback(address, Duration::from_millis(500))
        .await
        .unwrap();
    let SocketEvent::Binary {
        bytes,
        utc,
        received,
    } = socket.receive().await.unwrap()
    else {
        panic!("expected first image");
    };
    lane.receive(
        lane.connection(),
        &bytes,
        utc,
        received,
        &mut NoConsumer,
        |_| {},
    )
    .unwrap();
    let reader = lane.reader();
    let key = lane.key(257).unwrap();
    assert!(reader.book(key, Instant::now()).is_some());
    assert!(matches!(socket.receive().await, Err(FeedError::Timeout)));
    break_socket.send(()).unwrap();
    server.await.unwrap();
    assert!(matches!(
        socket.receive().await,
        Ok(SocketEvent::Closed) | Err(FeedError::Disconnected)
    ));
    lane.disconnect();
    assert!(reader.book(key, Instant::now()).is_none());
    assert_eq!(
        reader.quote(key, Instant::now()).unwrap().freshness,
        Freshness::Stale
    );
    socket.close().await;
}

#[test]
#[ignore = "release-mode synthetic protocol microbenchmarks"]
fn kite_protocol_workload() {
    let store = new_store();
    for (mode, token, target) in [
        (Mode::Ltp, 257, 4),
        (Mode::Quote, 514, 5),
        (Mode::Full, 771, 6),
        (Mode::Full, 1031, 7),
    ] {
        let mut session = lane(&store, &[(token, mode, target)]);
        for count in [1, 24] {
            let bytes = frame(&vec![packet(token, mode); count]);
            let mut decode = Vec::new();
            let mut normalize = Vec::new();
            let mut apply = Vec::new();
            let t = Instant::now();
            for iteration in 0..60_000 {
                let mark = Instant::now();
                let Frame::Packets(packets) = Frame::decode(black_box(&bytes)).unwrap() else {
                    unreachable!()
                };
                for packet in packets {
                    black_box((packet.segment().unwrap(), packet.mode(), packet.token()));
                }
                if iteration % 7 == 0 {
                    decode.push(mark.elapsed().as_nanos() as u64);
                }
                let received = Instant::now();
                session
                    .receive(
                        session.connection(),
                        black_box(&bytes),
                        Utc::now(),
                        received,
                        &mut NoConsumer,
                        |event| {
                            if iteration % 7 == 0 && apply.len() < 100_000 {
                                normalize.push(event.normalize.as_nanos() as u64);
                                apply.push(event.reception_to_apply.as_nanos() as u64);
                            }
                        },
                    )
                    .unwrap();
            }
            println!(
                "KITE_BENCH {}",
                json!({"mode":mode,"token":token,"packets_per_frame":count,"frame_bytes":bytes.len(),
                "iterations":60_000,"observations_per_second":(60_000*count) as f64/t.elapsed().as_secs_f64(),
                "decode_frame_us":dist(decode),"normalize_observation_us":dist(normalize),"frame_reception_to_apply_us":dist(apply)})
            );
        }
    }
    let samples = (0..25_000)
        .map(|_| {
            let now = Instant::now();
            black_box(bind(&store, 257, Mode::Full, 4));
            now.elapsed().as_nanos() as u64
        })
        .collect();
    println!("KITE_BIND {}", dist(samples));
}

fn dist(mut samples: Vec<u64>) -> Value {
    samples.sort_unstable();
    let n = samples.len();
    let at = |p: usize| {
        samples
            .get((n * p).div_ceil(100).saturating_sub(1))
            .map(|v| *v as f64 / 1000.)
    };
    json!({"n":n,"p50":at(50),"p95":at(95),"p99":at(99),"max":at(100)})
}

#[tokio::test]
#[ignore = "release-mode local WebSocket throughput and open-loop latency"]
async fn kite_loopback_workload() {
    for per_frame in [1, 24] {
        run_loopback(per_frame).await;
    }
}

async fn run_loopback(per_frame: usize) {
    const OFFERED: usize = 12_000;
    const INTERVAL_US: u64 = 100;
    let store = new_store();
    let choices = [
        (257, Mode::Ltp, 4),
        (514, Mode::Quote, 5),
        (771, Mode::Full, 6),
        (1031, Mode::Full, 7),
    ];
    let mut lane = lane(&store, &choices);
    let frames: Vec<tokio_tungstenite::tungstenite::Bytes> = (0..choices.len())
        .map(|offset| {
            let packets = (0..per_frame)
                .map(|index| {
                    let (token, mode, _) = choices[(offset + index) % choices.len()];
                    packet(token, mode)
                })
                .collect::<Vec<_>>();
            frame(&packets).into()
        })
        .collect();
    let total_bytes = (0..OFFERED)
        .map(|i| frames[i % frames.len()].len())
        .sum::<usize>();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sync_tx, sync_rx) = tokio::sync::oneshot::channel();
    let server = std::thread::spawn(move || {
        // Separate producer and consumer OS threads. One timer drives paced groups.
        let service = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let listener = listener.into_std().unwrap();
        service.block_on(async move {
            let listener = TcpListener::from_std(listener).unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            stream.set_nodelay(true).unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            for _ in 0..4 {
                assert!(ws.next().await.unwrap().unwrap().is_text());
            }
            let start = Instant::now() + Duration::from_millis(10);
            sync_tx.send(start).unwrap();
            let mut dispatch = Vec::with_capacity(OFFERED);
            for index in 0..OFFERED {
                let rounded = (index.div_ceil(5) * 5) as u64 * INTERVAL_US;
                let due = start + Duration::from_micros(rounded);
                while let Some(remaining) = due.checked_duration_since(Instant::now()) {
                    if remaining > Duration::from_millis(2) {
                        std::thread::sleep(remaining - Duration::from_millis(1));
                    } else {
                        std::hint::spin_loop();
                    }
                }
                dispatch.push(Instant::now());
                ws.send(Message::Binary(frames[index % frames.len()].clone()))
                    .await
                    .unwrap();
            }
            ws.close(None).await.unwrap();
            dispatch
        })
    });
    let mut socket = Socket::loopback(address, Duration::from_secs(10))
        .await
        .unwrap();
    socket.subscribe(&[257, 514, 771, 1031]).await.unwrap();
    socket.set_mode(Mode::Ltp, &[257]).await.unwrap();
    socket.set_mode(Mode::Quote, &[514]).await.unwrap();
    socket.set_mode(Mode::Full, &[771, 1031]).await.unwrap();
    let start = sync_rx.await.unwrap();
    let mut received_observations = Vec::new();
    let mut samples = Vec::new();
    let mut frame_count = 0;
    let mut last = start;
    while let SocketEvent::Binary {
        bytes,
        utc,
        received,
    } = socket.receive().await.unwrap()
    {
        let sample = frame_count % 7 == 0;
        lane.receive(
            lane.connection(),
            &bytes,
            utc,
            received,
            &mut NoConsumer,
            |timing| {
                last = received + timing.reception_to_apply;
                if sample {
                    received_observations.push(timing.reception_to_apply.as_nanos() as u64);
                }
            },
        )
        .unwrap();
        if sample {
            samples.push((frame_count, received, last));
        }
        frame_count += 1;
    }
    let output = server.join().unwrap();
    let mut scheduling = Vec::new();
    let mut completed = Vec::new();
    let mut wire = Vec::new();
    for (index, received, applied) in samples {
        let due = start + Duration::from_micros(index as u64 * INTERVAL_US);
        scheduling.push(output[index].saturating_duration_since(due).as_nanos() as u64);
        completed.push(applied.saturating_duration_since(due).as_nanos() as u64);
        wire.push(received.saturating_duration_since(output[index]).as_nanos() as u64);
    }
    lane.stop();
    assert_eq!(frame_count, OFFERED);
    assert_eq!(lane.diagnostics().applied as usize, OFFERED * per_frame);
    println!(
        "KITE_LOOPBACK {}",
        json!({
            "frames":OFFERED,"packets_per_frame":per_frame,"payload_bytes":total_bytes,
            "seconds":last.saturating_duration_since(start).as_secs_f64(),
            "observations_per_second": lane.diagnostics().applied as f64 / last.saturating_duration_since(start).as_secs_f64(),
            "scheduling_us":dist(scheduling),"dispatch_to_receive_us":dist(wire),
            "reception_to_apply_us":dist(received_observations),"scheduled_to_apply_us":dist(completed)
        })
    );
}

#[tokio::test]
#[ignore = "release-mode loopback endurance, defaults to 30 minutes"]
async fn kite_endurance() {
    let seconds = std::env::var("PARITY_KITE_ENDURANCE_SECONDS")
        .ok()
        .map(|s| s.parse::<u64>().unwrap())
        .unwrap_or(1800);
    let store = new_store();
    let start = Instant::now();
    let mut rounds = 0;
    let mut applied = 0;
    let mut readers = 0;
    let mut sink_losses = 0;
    let mut latencies = Vec::new();
    let mut read_samples = Vec::new();
    let mut reconnect = Vec::new();
    let mut delay =
        Reconnect::new(Duration::from_millis(2), Duration::from_millis(16), 44).unwrap();
    let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
    let address = listener.local_addr().unwrap();
    while start.elapsed() < Duration::from_secs(seconds) {
        let begin = Instant::now();
        let listener = Arc::clone(&listener);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            stream.set_nodelay(true).unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            for expected in [
                json!({"a":"subscribe","v":[257,771,514]}),
                json!({"a":"mode","v":["full",[257,771]]}),
                json!({"a":"mode","v":["ltp",[514]]}),
            ] {
                let command = ws.next().await.unwrap().unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(command.to_text().unwrap()).unwrap(),
                    expected
                );
            }
            let batch = frame(&[
                packet(257, Mode::Full),
                packet(771, Mode::Full),
                packet(514, Mode::Ltp),
            ]);
            let due = tokio::time::Instant::now();
            for n in 0..250 {
                tokio::time::sleep_until(due + Duration::from_millis(n * 4)).await;
                ws.send(Message::Binary(batch.clone().into()))
                    .await
                    .unwrap();
            }
            let command = ws.next().await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(command.to_text().unwrap()).unwrap(),
                json!({"a":"unsubscribe","v":[514]})
            );
            ws.close(None).await.unwrap();
        });
        let target = if rounds % 2 == 0 { 4 } else { 8 };
        let mut session = lane(
            &store,
            &[
                (257, Mode::Full, target),
                (771, Mode::Full, 6),
                (514, Mode::Ltp, 5),
            ],
        );
        let mut socket = Socket::loopback(address, Duration::from_secs(2))
            .await
            .unwrap();
        socket.subscribe(&[257, 771, 514]).await.unwrap();
        socket.set_mode(Mode::Full, &[257, 771]).await.unwrap();
        socket.set_mode(Mode::Ltp, &[514]).await.unwrap();
        let (mut sink, rx, sink_health) =
            bounded_sink(8, |_: Binding, _: &Event<'_>, _: Instant| 1u8).unwrap();
        let reader = session.reader();
        let key = session.key(257).unwrap();
        let running = Arc::new(AtomicBool::new(true));
        let running_reader = Arc::clone(&running);
        let thread = std::thread::spawn(move || {
            let mut measured = Vec::new();
            while running_reader.load(Ordering::Acquire) {
                let at = Instant::now();
                black_box(reader.quote(key, at));
                measured.push(at.elapsed().as_nanos() as u64);
                std::thread::sleep(Duration::from_millis(5));
            }
            measured
        });
        for n in 0..250 {
            let SocketEvent::Binary {
                bytes,
                utc,
                received,
            } = socket
                .receive()
                .await
                .unwrap_or_else(|error| panic!("round {rounds}, frame {n}: {error:?}"))
            else {
                panic!("fixture data")
            };
            session
                .receive(
                    session.connection(),
                    &bytes,
                    utc,
                    received,
                    &mut sink,
                    |timing| {
                        if n % 16 == 0 && latencies.len() < 100_000 {
                            latencies.push(timing.reception_to_apply.as_nanos() as u64);
                        }
                    },
                )
                .unwrap();
            if n == 0 {
                reconnect.push(begin.elapsed().as_nanos() as u64);
            }
            if n == 100 {
                let pinned = store.current().unwrap();
                kite_fixture(&store, rounds as i64 + 2, rounds % 2 == 0);
                let old = Arc::downgrade(&pinned);
                drop(pinned);
                assert!(old.upgrade().is_none());
            }
        }
        assert!(sink_health.continuity_lost());
        assert_eq!(rx.try_iter().count(), 8);
        sink_losses += 742;
        session.remove(514).unwrap();
        socket.unsubscribe(&[514]).await.unwrap();
        assert!(matches!(
            socket.receive().await.unwrap(),
            SocketEvent::Closed
        ));
        session.disconnect();
        assert_eq!(session.stale(Instant::now()), 2);
        session.stop();
        socket.close().await;
        server.await.unwrap();
        running.store(false, Ordering::Release);
        let samples = thread.join().unwrap();
        readers += samples.len();
        if read_samples.len() < 100_000 {
            read_samples.extend(samples);
        }
        applied += session.diagnostics().applied;
        rounds += 1;
        sleep(delay.next_delay()).await;
        delay.reset();
        if rounds % 60 == 0 {
            println!(
                "KITE_ENDURANCE_PROGRESS {}",
                json!({"elapsed":start.elapsed().as_secs_f64(),"rounds":rounds,"applied":applied})
            );
        }
    }
    println!(
        "KITE_ENDURANCE {}",
        json!({"elapsed":start.elapsed().as_secs_f64(),"rounds":rounds,"applied":applied,
        "read_calls":readers,"sink_loss":sink_losses,"reception_us":dist(latencies),"quote_read_us":dist(read_samples),"reconnect_first_image_us":dist(reconnect)})
    );
}
