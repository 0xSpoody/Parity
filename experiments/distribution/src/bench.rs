use std::{
    hint::black_box,
    net::Ipv4Addr,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use clap::Args;
use serde_json::{Value, json};
use tokio::{
    sync::{broadcast, mpsc, watch},
    task::JoinSet,
    time::timeout,
};

use crate::{
    codec::Codec,
    impair::{Impairment, Relay},
    model::{Batch, Kind, MAX_RECORDS, fixture},
    transport::{self, BytesOnSocket, Listener, Mode, Server, Tls},
};

const IO_LIMIT: Duration = Duration::from_secs(5);
const QUEUE: usize = 64;
const DATAGRAM_BUDGET: usize = 1100;

pub fn quantiles(mut nanos: Vec<u64>) -> Value {
    nanos.sort_unstable();
    let p = |rank: usize| -> Option<f64> {
        let index = nanos
            .len()
            .checked_mul(rank)?
            .div_ceil(1000)
            .checked_sub(1)?;
        nanos.get(index).map(|&n| n as f64 / 1000.0)
    };
    json!({"n":nanos.len(),"p50":p(500),"p95":p(950),"p99":p(990),"p99_9":p(999),"max":p(1000)})
}

fn ns(duration: Duration) -> u64 {
    duration.as_nanos() as u64
}

const MIXED: [Kind; 9] = [
    Kind::Last,
    Kind::Quote,
    Kind::Depth,
    Kind::Active,
    Kind::Final,
    Kind::Correction,
    Kind::Trade,
    Kind::Invalidate,
    Kind::History,
];

fn frame(sequence: u64, rows: usize, session: u64, latest_policy: bool) -> Batch {
    const REQUIRED: [Kind; 5] = [
        Kind::Depth,
        Kind::Final,
        Kind::Correction,
        Kind::Trade,
        Kind::History,
    ];
    let kinds: &[Kind] = if !latest_policy {
        &MIXED
    } else if sequence.is_multiple_of(2) {
        &[Kind::Quote]
    } else {
        &REQUIRED
    };
    let records = (0..rows)
        .map(|row| {
            let index = sequence * rows as u64 + row as u64;
            fixture(kinds[index as usize % kinds.len()], (row + 1) as u32, index)
        })
        .collect();
    Batch {
        catalog: session,
        session,
        sequence,
        records,
    }
}

pub fn codec_bench(iterations: usize) -> Result<()> {
    ensure!(
        (1..=100_000).contains(&iterations),
        "iterations out of range"
    );
    for codec in [Codec::Proto, Codec::Sbe, Codec::Fixed] {
        for rows in [1, 8, 32, 128] {
            let cases: Vec<_> = (1..=97).map(|i| frame(i, rows, 1, false)).collect();
            let mut enc = Vec::with_capacity(iterations);
            let mut dec = Vec::with_capacity(iterations);
            let mut size = 0;
            let wall = Instant::now();
            for i in 0..iterations {
                let batch = &cases[i % cases.len()];
                let start = Instant::now();
                let bytes = codec.encode(black_box(batch))?;
                enc.push(ns(start.elapsed()));
                let start = Instant::now();
                let decoded = codec.decode(black_box(&bytes))?;
                dec.push(ns(start.elapsed()));
                ensure!(decoded == *batch, "codec disagreement");
                size += bytes.len();
            }
            println!(
                "{}",
                json!({"codec":format!("{codec:?}"),"rows":rows,"bytes_per_frame":size as f64/iterations as f64,
                "encode_us":quantiles(enc),"decode_us":quantiles(dec),"checked_rows_per_sec":(rows*iterations) as f64/wall.elapsed().as_secs_f64()})
            );
        }
    }
    Ok(())
}

#[derive(Args, Clone, Copy)]
pub struct Net {
    #[arg(long, value_enum)]
    mode: Mode,
    #[arg(long, value_enum, default_value = "proto")]
    codec: Codec,
    #[arg(long, default_value_t = 100)]
    clients: usize,
    #[arg(long, default_value_t = 500)]
    frames: u64,
    #[arg(long, default_value_t = 8)]
    batch: usize,
    #[arg(long, default_value_t = 10_000)]
    rate: u64,
    #[arg(long, default_value_t = 1)]
    rounds: u64,
    #[arg(long)]
    slow: bool,
    #[arg(long)]
    latest: bool,
    #[arg(long)]
    require_all: bool,
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..=32))]
    tcp_source_addresses: u8,
    #[command(flatten)]
    impairment: Impairment,
}

#[derive(Clone)]
struct Frame {
    bytes: Bytes,
    datagram: bool,
}

type Samples = (u64, u64, u64, Vec<u64>, Vec<u64>);

struct Run {
    args: Net,
    session: u64,
    start: OnceLock<Instant>,
    // Lane selection is independent of arrival order.
    datagrams: Vec<bool>,
}

impl Run {
    fn delay(&self, sequence: u64) -> Duration {
        Duration::from_nanos(
            (sequence - 1) * self.args.batch as u64 * 1_000_000_000 / self.args.rate,
        )
    }
    fn age(&self, sequence: u64) -> u64 {
        ns(self
            .start
            .get()
            .unwrap()
            .elapsed()
            .saturating_sub(self.delay(sequence)))
    }
    fn samples_per_client(&self) -> usize {
        (1_000_000 / self.args.clients).clamp(1, 4096)
    }
    fn control_batch(&self, kind: Kind, sequence: u64) -> Batch {
        let count = if matches!(kind, Kind::Subscribe | Kind::Dictionary | Kind::Snapshot) {
            self.args.batch
        } else {
            1
        };
        let records = (1..=count)
            .map(|key| {
                let mut record = fixture(kind, key as u32, self.session);
                if kind == Kind::Dictionary {
                    record.evidence = u128::from(self.session) << 64 | key as u128;
                }
                record
            })
            .collect();
        Batch {
            catalog: self.session,
            session: self.session,
            sequence,
            records,
        }
    }
    fn control(&self, kind: Kind, sequence: u64) -> Result<Bytes> {
        self.args.codec.encode(&self.control_batch(kind, sequence))
    }
    fn matches(&self, batch: &Batch, kind: Kind, sequence: u64) -> Result<()> {
        ensure!(
            *batch == self.control_batch(kind, sequence),
            "invalid control or epoch"
        );
        Ok(())
    }
    fn message(&self, batch: &Batch) -> Result<()> {
        ensure!(
            (1..=self.args.frames).contains(&batch.sequence),
            "sequence bounds"
        );
        ensure!(
            *batch
                == frame(
                    batch.sequence,
                    self.args.batch,
                    self.session,
                    self.args.latest
                ),
            "unexpected financial values or generation"
        );
        Ok(())
    }
}

#[derive(Default)]
struct Delivery {
    receipt_sent: bool,
    datagrams: u64,
    ring_skipped: u64,
    write_deadline: bool,
}

async fn server_worker(
    mut socket: Server,
    run: Arc<Run>,
    mut rx: broadcast::Receiver<Frame>,
    ready: mpsc::Sender<()>,
    count: Arc<BytesOnSocket>,
) -> (Delivery, Result<()>) {
    let mut delivery = Delivery::default();
    let completed = async {
        run.matches(
            &run.args.codec.decode(&socket.receive().await?)?,
            Kind::Subscribe,
            0,
        )?;
        socket.send(run.control(Kind::Dictionary, 0)?).await?;
        socket.send(run.control(Kind::Snapshot, 0)?).await?;
        run.matches(
            &run.args.codec.decode(&socket.receive().await?)?,
            Kind::Ack,
            0,
        )?;
        ready.send(()).await?;
        loop {
            let item = match rx.recv().await {
                Ok(item) => item,
                // Once a reliable message is skipped the session must be reset.
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    delivery.ring_skipped = skipped;
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
            };
            if item.bytes.is_empty() {
                socket.send(item.bytes).await.context("end marker write")?;
                run.matches(
                    &run.args.codec.decode(
                        &socket
                            .receive()
                            .await
                            .context("client acknowledgement read")?,
                    )?,
                    Kind::Ack,
                    run.args.frames,
                )?;
                socket
                    .send(run.control(Kind::Ack, run.args.frames)?)
                    .await
                    .context("server receipt write")?;
                delivery.receipt_sent = true;
                return Ok(());
            }
            if item.datagram {
                socket
                    .datagram(item.bytes)
                    .context("display datagram write")?;
                delivery.datagrams += 1;
            } else if let Ok(result) = timeout(IO_LIMIT, socket.send(item.bytes)).await {
                result.context("reliable data write")?;
            } else {
                delivery.write_deadline = true;
                return Ok(());
            }
        }
    }
    .await;
    socket.cleanup(&count).await;
    (delivery, completed)
}

async fn watch_datagrams(
    connection: quinn::Connection,
    run: Arc<Run>,
    index: usize,
    mut stop: tokio::sync::oneshot::Receiver<()>,
) -> Result<(u64, u64, Vec<u64>)> {
    let mut latest = 0;
    let mut accepted = 0;
    let mut superseded = 0;
    let mut ages = Vec::new();
    let sample_budget = run.samples_per_client();
    loop {
        let packet = tokio::select! {
            result = connection.read_datagram() => match result { Ok(packet) => packet, Err(_) => break },
            _ = &mut stop => break,
        };
        let batch = run.args.codec.decode(&packet)?;
        run.message(&batch)?;
        ensure!(
            run.datagrams[batch.sequence as usize]
                && batch.records.iter().all(|r| r.kind.replaceable()),
            "unexpected datagram class"
        );
        if batch.sequence > latest {
            latest = batch.sequence;
            accepted += 1;
            if sample(index, latest) && ages.len() < sample_budget {
                ages.push(run.age(latest));
            }
        } else {
            superseded += 1;
        }
    }
    Ok((accepted, superseded, ages))
}

fn sample(client: usize, sequence: u64) -> bool {
    (client as u64 + sequence).is_multiple_of(7)
}

async fn consume(mut client: transport::Client, run: Arc<Run>, index: usize) -> Result<Samples> {
    if run.args.slow && index == 0 {
        tokio::time::sleep(run.delay(run.args.frames) + IO_LIMIT + Duration::from_secs(2)).await;
        return Ok((0, 0, 0, Vec::new(), Vec::new()));
    }
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let datagrams = if run.args.mode.hybrid() {
        Some(tokio::spawn(watch_datagrams(
            client.datagrams().context("missing QUIC connection")?,
            Arc::clone(&run),
            index,
            stopped,
        )))
    } else {
        None
    };
    let mut ages = Vec::new();
    let sample_budget = run.samples_per_client();
    let mut reliable = 0;
    let mut expected = (1..=run.args.frames).filter(|&n| !run.datagrams[n as usize]);
    let result = async {
        loop {
            let bytes = timeout(IO_LIMIT, client.receive())
                .await
                .context("client data deadline")?
                .context("client data read")?;
            if bytes.is_empty() {
                ensure!(expected.next().is_none(), "incomplete reliable delivery");
                break;
            }
            let batch = run.args.codec.decode(&bytes)?;
            ensure!(
                Some(batch.sequence) == expected.next(),
                "reliable sequence gap"
            );
            run.message(&batch)?;
            reliable += 1;
            if sample(index, batch.sequence) && ages.len() < sample_budget {
                ages.push(run.age(batch.sequence));
            }
        }
        client
            .send(run.control(Kind::Ack, run.args.frames)?)
            .await
            .context("client acknowledgement write")?;
        run.matches(
            &run.args.codec.decode(
                &timeout(IO_LIMIT, client.receive())
                    .await
                    .context("server receipt deadline")?
                    .context("server receipt read")?,
            )?,
            Kind::Ack,
            run.args.frames,
        )?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let _ = stop.send(());
    let (accepted, superseded, freshness) = match datagrams {
        Some(task) => task.await??,
        None => (0, 0, Vec::new()),
    };
    result?;
    Ok((reliable, accepted, superseded, ages, freshness))
}

async fn attempt(args: Net, session: u64) -> Result<Value> {
    let bound = usize::try_from(args.frames + 1)?;
    let mut datagrams = vec![false; bound];
    if args.mode.hybrid() && args.latest {
        for n in (2..=args.frames).step_by(2) {
            datagrams[n as usize] = args
                .codec
                .encode(&frame(n, args.batch, session, true))?
                .len()
                <= DATAGRAM_BUDGET;
        }
    }
    let eligible = if args.latest { args.frames / 2 } else { 0 };
    let planned_datagrams = datagrams.iter().filter(|&&active| active).count();
    let run = Arc::new(Run {
        args,
        session,
        start: OnceLock::new(),
        datagrams,
    });
    let tls = Tls::synthetic()?;
    let listener = Listener::local(args.mode, &tls).await?;
    let endpoint = transport::client_endpoint(args.mode, &tls)?;
    let server_address = listener.address()?;
    let relay = Relay::start(args.impairment, server_address, args.mode.quic()).await?;
    let address = relay.as_ref().map_or(server_address, |relay| relay.address);
    let count = Arc::new(BytesOnSocket::default());
    let (tx, _) = broadcast::channel(QUEUE);
    let (ready, mut wait) = mpsc::channel(args.clients);
    let mut workers = JoinSet::new();
    let mut clients = JoinSet::new();
    let (connected, mut connections) = mpsc::channel(args.clients);
    let (start_signal, live) = watch::channel(false);
    // Limit connection storms by wave so the loopback SYN backlog is not the
    // sole limiting factor. Report timings from inside each admitted wave.
    for first in (0..args.clients).step_by(128) {
        let last = args.clients.min(first + 128);
        for index in first..last {
            let run = Arc::clone(&run);
            let connected = connected.clone();
            let client_tls = transport::client_tls(&tls);
            let endpoint = endpoint.clone();
            let mut live = live.clone();
            let tcp_source = (args.tcp_source_addresses > 1).then(|| {
                Ipv4Addr::new(
                    127,
                    0,
                    0,
                    (index % usize::from(args.tcp_source_addresses) + 1) as u8,
                )
            });
            clients.spawn(async move {
                let start = Instant::now();
                let mut client =
                    transport::connect(args.mode, address, client_tls, endpoint, tcp_source)
                        .await?;
                client.send(run.control(Kind::Subscribe, 0)?).await?;
                run.matches(
                    &args.codec.decode(&client.receive().await?)?,
                    Kind::Dictionary,
                    0,
                )?;
                run.matches(
                    &args.codec.decode(&client.receive().await?)?,
                    Kind::Snapshot,
                    0,
                )?;
                client.send(run.control(Kind::Ack, 0)?).await?;
                connected.send(ns(start.elapsed())).await?;
                live.wait_for(|started| *started).await?;
                consume(client, run, index).await
            });
        }
        for _ in first..last {
            let pending = timeout(
                IO_LIMIT,
                listener.accept(args.mode, transport::server_tls(&tls), Arc::clone(&count)),
            )
            .await??;
            let (run, rx, ready, count) = (
                Arc::clone(&run),
                tx.subscribe(),
                ready.clone(),
                Arc::clone(&count),
            );
            workers.spawn(async move {
                let socket = timeout(IO_LIMIT, pending).await??;
                if planned_datagrams > 0 {
                    ensure!(
                        socket
                            .datagram_limit()
                            .is_some_and(|max| max >= DATAGRAM_BUDGET),
                        "datagram MTU below test budget"
                    );
                }
                Ok::<_, anyhow::Error>(server_worker(socket, run, rx, ready, count).await)
            });
        }
        for _ in first..last {
            timeout(IO_LIMIT, wait.recv())
                .await?
                .context("ready barrier closed")?;
        }
    }
    let mut handshake = Vec::with_capacity(args.clients);
    for _ in 0..args.clients {
        handshake.push(
            connections
                .recv()
                .await
                .context("handshake counter closed")?,
        );
    }
    // Process and encode after the scheduled time. Do not shift the schedule
    // when overloaded. The producer never blocks on a subscriber.
    let payloads = tx.clone();
    let producer_run = Arc::clone(&run);
    let (scheduled, total_bytes, used_us) = tokio::task::spawn_blocking(move || -> Result<_> {
        let start = Instant::now();
        producer_run.start.set(start).unwrap();
        let _ = start_signal.send(true);
        let mut scheduled = Vec::new();
        let mut dispatch = Vec::new();
        let mut bytes_total = 0;
        for sequence in 1..=args.frames {
            let due = start + producer_run.delay(sequence);
            while let Some(left) = due.checked_duration_since(Instant::now()) {
                if left > Duration::from_millis(20) {
                    std::thread::sleep(left - Duration::from_millis(16));
                } else {
                    std::hint::spin_loop();
                }
            }
            scheduled.push(producer_run.age(sequence));
            let bytes = args
                .codec
                .encode(&frame(sequence, args.batch, session, args.latest))?;
            bytes_total += bytes.len();
            dispatch.push(producer_run.age(sequence));
            let _ = payloads.send(Frame {
                bytes,
                datagram: producer_run.datagrams[sequence as usize],
            });
        }
        let _ = payloads.send(Frame {
            bytes: Bytes::new(),
            datagram: false,
        });
        Ok((
            (scheduled, dispatch),
            bytes_total,
            start.elapsed().as_secs_f64() * 1e6,
        ))
    })
    .await??;
    let finish = Instant::now();
    let mut frames = 0;
    let mut datagrams_received = 0;
    let mut stale = 0;
    let mut samples = Vec::new();
    let mut datagram_samples = Vec::new();
    let mut client_errors = 0;
    let mut client_issues = std::collections::BTreeMap::new();
    while let Some(result) = timeout(IO_LIMIT + Duration::from_secs(5), clients.join_next()).await?
    {
        match result? {
            Ok((regular, accepted, redundant, ages, freshness)) => {
                frames += regular;
                datagrams_received += accepted;
                stale += redundant;
                // Upper bound aggregate sample memory independently of clients.
                samples.extend(
                    ages.into_iter()
                        .take(1_000_000_usize.saturating_sub(samples.len())),
                );
                datagram_samples.extend(
                    freshness
                        .into_iter()
                        .take(1_000_000_usize.saturating_sub(datagram_samples.len())),
                );
            }
            Err(error) => {
                if client_errors == 0 {
                    eprintln!("first client incomplete: {error:#}");
                }
                *client_issues.entry(error.to_string()).or_insert(0_u64) += 1;
                client_errors += 1;
            }
        }
    }
    let mut completed = 0;
    let mut datagrams_sent = 0;
    let mut worker_errors = 0;
    let mut lagged_sessions = 0;
    let mut skipped_ring_slots = 0;
    let mut write_deadlines = 0;
    let mut server_issues = std::collections::BTreeMap::new();
    while let Some(result) = timeout(IO_LIMIT, workers.join_next()).await? {
        let (delivery, outcome) = result?.unwrap_or_else(|error| (Delivery::default(), Err(error)));
        completed += usize::from(delivery.receipt_sent);
        datagrams_sent += delivery.datagrams;
        lagged_sessions += usize::from(delivery.ring_skipped > 0);
        skipped_ring_slots += delivery.ring_skipped;
        write_deadlines += usize::from(delivery.write_deadline);
        if let Err(error) = outcome {
            if worker_errors == 0 {
                eprintln!("first server incomplete: {error:#}");
            }
            *server_issues.entry(error.to_string()).or_insert(0_u64) += 1;
            worker_errors += 1;
        }
    }
    timeout(IO_LIMIT, listener.idle()).await?;
    if let Some(endpoint) = endpoint {
        timeout(IO_LIMIT, endpoint.wait_idle()).await?;
    }
    let (wire_tx, wire_rx) = count.counts();
    let all_reliable_verified = completed == args.clients - usize::from(args.slow)
        && client_errors == 0
        && frames == (args.frames - planned_datagrams as u64) * completed as u64;
    let delivered = frames + datagrams_received;
    Ok(json!({
        "mode":format!("{:?}", args.mode),"codec":format!("{:?}", args.codec), "round":session,
        "clients":args.clients,"frames_offered":args.frames,"rows_per_frame":args.batch,"offered_rows_per_sec":args.rate,
        "logical_rows":args.frames*args.batch as u64,"producer_elapsed_us":used_us,
        "producer_rows_per_sec":(args.frames*args.batch as u64) as f64*1e6/used_us,"encoded_bytes":total_bytes,
        "completed_sessions":completed,"reliable_frames_verified":frames,"client_errors":client_errors,"worker_errors":worker_errors,
        "ring_capacity_frames":QUEUE,"ring_lagged_sessions":lagged_sessions,"skipped_ring_slots":skipped_ring_slots,
        "reliable_write_deadlines":write_deadlines,"server_error_phases":server_issues,"client_error_phases":client_issues,
        "all_reliable_verified":all_reliable_verified,
        "egress_bytes":wire_tx,"ingress_bytes":wire_rx,"datagrams_submitted":datagrams_sent,
        "datagrams_applied":datagrams_received,"datagrams_stale":stale,"planned_datagram_frames":planned_datagrams,
        "latest_frames_reliable":eligible-planned_datagrams as u64,
        "delivered_rows_verified":delivered*args.batch as u64,"delivered_frames_verified":delivered,
        "drain_and_cleanup_us":ns(finish.elapsed())/1000,
        "handshake_and_snapshot_us":quantiles(handshake),"schedule_delay_us":quantiles(scheduled.0),
        "schedule_through_encode_us":quantiles(scheduled.1),
        "reliable_scheduled_to_verified_us":quantiles(samples),
        "datagram_scheduled_to_verified_us":quantiles(datagram_samples),
        "udp_relay":relay.as_ref().map(Relay::report)
    }))
}

pub async fn network(args: Net) -> Result<()> {
    ensure!(
        (1..=100_000).contains(&args.clients)
            && (1..=MAX_RECORDS).contains(&args.batch)
            && (1..=100_000).contains(&args.frames)
            && (1..=1_000_000).contains(&args.rate)
            && (1..=600).contains(&args.rounds),
        "network workload exceeds bounds"
    );
    ensure!(
        args.frames * args.batch as u64 <= 120 * args.rate,
        "round would exceed two minutes"
    );
    for session in 1..=args.rounds {
        let report = attempt(args, session).await?;
        println!("{report}");
        ensure!(
            !args.require_all || report["all_reliable_verified"] == true,
            "reliable recovery incomplete: {}/{}",
            report["completed_sessions"],
            args.clients
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn encrypted_candidates_complete_and_reconnect() {
        for mode in [
            Mode::Tungstenite,
            Mode::Websockets,
            Mode::Quinn,
            Mode::Hybrid,
        ] {
            for session in [1, 2] {
                let report = attempt(
                    Net {
                        mode,
                        codec: Codec::Proto,
                        clients: 3,
                        frames: 60,
                        batch: 4,
                        rate: 2000,
                        rounds: 1,
                        slow: false,
                        latest: true,
                        require_all: true,
                        tcp_source_addresses: 1,
                        impairment: Impairment::default(),
                    },
                    session,
                )
                .await
                .unwrap();
                assert_eq!(report["all_reliable_verified"], true);
                if mode.hybrid() {
                    assert!(report["datagrams_applied"].as_u64().unwrap() > 0);
                }
            }
        }
    }
}
