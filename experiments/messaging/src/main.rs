use anyhow::{Result, ensure};
use bytes::Bytes;
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde_json::{Value, json};
use std::{
    hint::black_box,
    sync::{
        Arc, Barrier, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

type Age = u64;

fn elapsed(start: Instant) -> Age {
    start.elapsed().as_nanos() as u64
}

fn percentiles(mut samples: Vec<Age>) -> Value {
    samples.sort_unstable();
    let p = |rank: usize| {
        samples
            .len()
            .checked_mul(rank)?
            .div_ceil(1000)
            .checked_sub(1)
            .map(|index| samples[index] as f64 / 1000.0)
    };
    json!({"n":samples.len(),"p50_us":p(500),"p95_us":p(950),"p99_us":p(990),
        "p99_9_us":if samples.len()>=1000 {p(999)} else {None},"max_us":p(1000)})
}

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Queue(QueueArgs),
    Fanout(FanoutArgs),
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Mode {
    Tokio,
    Crossbeam,
    Ring,
}

#[derive(Args)]
struct QueueArgs {
    #[arg(value_enum)]
    mode: Mode,
    #[arg(long, default_value_t = 1)]
    producers: usize,
    #[arg(long, default_value_t = 300_000)]
    rows: usize,
    #[arg(long, default_value_t = 8192)]
    slots: usize,
    #[arg(long, default_value_t = 0)]
    idle_ms: u64,
}

#[derive(Clone)]
struct Packet {
    producer: usize,
    sequence: usize,
    dispatch: Instant,
    data: Bytes,
}

struct Wake {
    waiting: AtomicBool,
    lock: Mutex<()>,
    signal: Condvar,
    waits: AtomicU64,
}

impl Default for Wake {
    fn default() -> Self {
        Self {
            waiting: AtomicBool::new(false),
            lock: Mutex::new(()),
            signal: Condvar::new(),
            waits: AtomicU64::new(0),
        }
    }
}

impl Wake {
    fn wake(&self) {
        if self.waiting.load(Ordering::SeqCst) {
            let _guard = self.lock.lock().unwrap();
            self.signal.notify_one();
        }
    }

    fn wait<T>(&self, mut check: impl FnMut() -> Option<T>) -> T {
        if let Some(value) = check() {
            return value;
        }
        let mut guard = self.lock.lock().unwrap();
        self.waiting.store(true, Ordering::SeqCst);
        loop {
            if let Some(value) = check() {
                self.waiting.store(false, Ordering::SeqCst);
                return value;
            }
            self.waits.fetch_add(1, Ordering::Relaxed);
            guard = self.signal.wait(guard).unwrap();
        }
    }
}

enum Send {
    Tokio(tokio::sync::mpsc::Sender<Packet>),
    Crossbeam(crossbeam_channel::Sender<Packet>),
    Ring {
        tx: rtrb::Producer<Packet>,
        read: Arc<Wake>,
        free: Arc<Wake>,
    },
}

impl Send {
    fn put(&mut self, value: Packet) -> bool {
        match self {
            Self::Tokio(tx) => tx.blocking_send(value).is_ok(),
            Self::Crossbeam(tx) => tx.send(value).is_ok(),
            Self::Ring { tx, read, free } => {
                let mut value = Some(value);
                let sent = free.wait(|| {
                    if tx.is_abandoned() {
                        return Some(false);
                    }
                    match tx.push(value.take().unwrap()) {
                        Ok(()) => Some(true),
                        Err(rtrb::PushError::Full(back)) => {
                            value = Some(back);
                            None
                        }
                    }
                });
                read.wake();
                sent
            }
        }
    }

    fn finish(self) {
        if let Self::Ring { tx, read, .. } = self {
            drop(tx);
            read.wake();
        }
    }
}

struct RingLane {
    rx: rtrb::Consumer<Packet>,
    free: Arc<Wake>,
}

enum Receive {
    Tokio(tokio::sync::mpsc::Receiver<Packet>),
    Crossbeam(crossbeam_channel::Receiver<Packet>),
    Ring {
        lanes: Vec<RingLane>,
        next: usize,
        read: Arc<Wake>,
    },
}

impl Receive {
    fn get(&mut self) -> Option<Packet> {
        match self {
            Self::Tokio(rx) => rx.blocking_recv(),
            Self::Crossbeam(rx) => rx.recv().ok(),
            Self::Ring { lanes, next, read } => read.wait(|| {
                for offset in 0..lanes.len() {
                    let at = (*next + offset) % lanes.len();
                    if let Ok(packet) = lanes[at].rx.pop() {
                        lanes[at].free.wake();
                        *next = (at + 1) % lanes.len();
                        return Some(Some(packet));
                    }
                }
                lanes
                    .iter()
                    .all(|lane| lane.rx.is_abandoned())
                    .then_some(None)
            }),
        }
    }

    fn wait_counts(&self) -> Option<(u64, u64)> {
        match self {
            Self::Ring { lanes, read, .. } => Some((
                read.waits.load(Ordering::Relaxed),
                lanes
                    .iter()
                    .map(|l| l.free.waits.load(Ordering::Relaxed))
                    .sum(),
            )),
            _ => None,
        }
    }

    fn finish(self) {
        if let Self::Ring { lanes, .. } = self {
            for RingLane { rx, free } in lanes {
                drop(rx);
                free.wake();
            }
        }
    }
}

fn link(mode: Mode, producers: usize, slots: usize) -> (Vec<Send>, Receive) {
    match mode {
        Mode::Tokio => {
            let (tx, rx) = tokio::sync::mpsc::channel(slots);
            (
                (0..producers).map(|_| Send::Tokio(tx.clone())).collect(),
                Receive::Tokio(rx),
            )
        }
        Mode::Crossbeam => {
            let (tx, rx) = crossbeam_channel::bounded(slots);
            (
                (0..producers)
                    .map(|_| Send::Crossbeam(tx.clone()))
                    .collect(),
                Receive::Crossbeam(rx),
            )
        }
        Mode::Ring => {
            let read = Arc::new(Wake::default());
            let (mut senders, mut lanes) = (Vec::new(), Vec::new());
            for _ in 0..producers {
                let (tx, rx) = rtrb::RingBuffer::new(slots / producers);
                let free = Arc::new(Wake::default());
                senders.push(Send::Ring {
                    tx,
                    read: read.clone(),
                    free: free.clone(),
                });
                lanes.push(RingLane { rx, free });
            }
            (
                senders,
                Receive::Ring {
                    lanes,
                    next: 0,
                    read,
                },
            )
        }
    }
}

fn saturation_and_cancel(mode: Mode) -> Result<()> {
    let (send, mut rx) = link(mode, 1, 2);
    let mut tx = send.into_iter().next().unwrap();
    let data = Bytes::from_static(b"row");
    for sequence in 0..2 {
        ensure!(
            tx.put(Packet {
                producer: 0,
                sequence,
                dispatch: Instant::now(),
                data: data.clone()
            }),
            "early close"
        );
    }
    // No worker consumes anything while checking that the next send parks.
    let worker = thread::spawn(move || {
        tx.put(Packet {
            producer: 0,
            sequence: 2,
            dispatch: Instant::now(),
            data,
        })
    });
    thread::sleep(Duration::from_millis(15));
    ensure!(
        !worker.is_finished(),
        "saturation lost a packet or expanded the queue"
    );
    let first = rx.get().unwrap();
    ensure!(first.sequence == 0, "queue order");
    ensure!(worker.join().unwrap(), "worker never resumed");
    ensure!(
        rx.get().unwrap().sequence == 1 && rx.get().unwrap().sequence == 2,
        "queued records out of order"
    );
    rx.finish();
    let (send, rx) = link(mode, 1, 2);
    let mut tx = send.into_iter().next().unwrap();
    rx.finish();
    ensure!(
        !tx.put(Packet {
            producer: 0,
            sequence: 0,
            dispatch: Instant::now(),
            data: Bytes::new()
        }),
        "closed receiver accepted data"
    );
    Ok(())
}

fn queue(args: QueueArgs) -> Result<()> {
    ensure!(
        (1..=8).contains(&args.producers)
            && (16..=65_536).contains(&args.slots)
            && (1000..=2_000_000).contains(&args.rows)
            && args.slots.is_multiple_of(args.producers)
            && args.idle_ms <= 10_000,
        "invalid workload"
    );
    saturation_and_cancel(args.mode)?;
    let (send, mut receive) = link(args.mode, args.producers, args.slots);
    let start = Instant::now();
    let barrier = Barrier::new(args.producers + 1);
    let idle = Duration::from_millis(args.idle_ms);
    let digest =
        Bytes::from_static(b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    let (send_wait, age, dequeue, verified, busy) = thread::scope(|scope| {
        let mut workers = Vec::new();
        for (producer, mut tx) in send.into_iter().enumerate() {
            let barrier = &barrier;
            let digest = digest.clone();
            workers.push(scope.spawn(move || {
                let mut times = Vec::new();
                barrier.wait();
                thread::sleep(idle);
                for sequence in 0..args.rows {
                    let start = Instant::now();
                    assert!(tx.put(Packet {
                        producer,
                        sequence,
                        dispatch: start,
                        data: digest.clone()
                    }));
                    if sequence.is_multiple_of(16) {
                        times.push(elapsed(start));
                    }
                }
                tx.finish();
                times
            }));
        }
        barrier.wait();
        let mut order = vec![0; args.producers];
        let mut age = Vec::new();
        let mut dequeue = Vec::new();
        let mut first = None;
        loop {
            let start = Instant::now();
            let Some(packet) = receive.get() else {
                break;
            };
            let took = elapsed(start);
            first.get_or_insert_with(Instant::now);
            assert_eq!(packet.sequence, order[packet.producer]);
            assert_eq!(packet.data, digest);
            order[packet.producer] += 1;
            if packet.sequence.is_multiple_of(16) {
                age.push(elapsed(packet.dispatch));
                dequeue.push(took);
            }
        }
        let busy = first.unwrap().elapsed().as_secs_f64();
        let send_wait = workers
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect();
        (
            send_wait,
            age,
            dequeue,
            order.into_iter().sum::<usize>(),
            busy,
        )
    });
    let counts = receive.wait_counts();
    receive.finish();
    ensure!(verified == args.producers * args.rows, "incomplete");
    println!(
        "{}",
        json!({"mode":format!("{:?}",args.mode),"producers":args.producers,"slots":args.slots,
        "slot_bytes_floor":args.slots*size_of::<Packet>(),"verified":verified,"rows_per_busy_sec":verified as f64/busy,
        "busy_seconds":busy,"wall_seconds":start.elapsed().as_secs_f64(),"idle_ms":args.idle_ms,
        "enqueue_blocking_us":percentiles(send_wait),"dispatch_through_dequeue_us":percentiles(age),
        "dequeue_call_us":percentiles(dequeue),
        "adapter_waits":counts,"saturation_cancel":true})
    );
    Ok(())
}

#[derive(Args)]
struct FanoutArgs {
    #[arg(long, default_value_t = 100)]
    clients: usize,
    #[arg(long, default_value_t = 10_000)]
    events: usize,
    /// Zero models one owner calling locally, otherwise bounded workers.
    #[arg(long, default_value_t = 0)]
    workers: usize,
}

#[derive(Clone)]
struct Delivery {
    number: usize,
    topic: usize,
    required: bool,
    bytes: Bytes,
    at: Instant,
}

struct Owner {
    routes: Vec<Vec<usize>>,
    last: Vec<usize>,
    reliable: Vec<usize>,
    count: u64,
    required: u64,
    hash: u64,
    samples: Vec<u64>,
}

impl Owner {
    fn new(first: usize, last: usize) -> Self {
        let mut routes = vec![Vec::new(); 64];
        for index in first..last {
            routes[0].push(index - first);
            for offset in 0..9 {
                routes[1 + (index * 7 + offset) % 63].push(index - first);
            }
        }
        Self {
            routes,
            last: vec![0; last - first],
            reliable: vec![0; last - first],
            count: 0,
            required: 0,
            hash: 0,
            samples: Vec::new(),
        }
    }
    fn route(&mut self, update: Delivery) {
        for &client in &self.routes[update.topic] {
            assert!(update.number > self.last[client]);
            self.last[client] = update.number;
            self.count += 1;
            if update.required {
                assert!(update.number > self.reliable[client]);
                self.reliable[client] = update.number;
                self.required += 1;
            }
            let value = black_box(update.bytes.clone());
            self.hash = self
                .hash
                .wrapping_add(value.len() as u64 + update.number as u64);
        }
        if update.number.is_multiple_of(16) {
            self.samples.push(elapsed(update.at));
        }
    }
}

fn deliveries(events: usize) -> impl Iterator<Item = Delivery> {
    (1..=events).map(|number| {
        let required = number.is_multiple_of(13);
        let topic = if required || number % 10 < 7 {
            0
        } else {
            (number * 37) % 63 + 1
        };
        Delivery {
            number,
            topic,
            required,
            bytes: Bytes::from(vec![number as u8; 64]),
            at: Instant::now(),
        }
    })
}

fn fanout(args: FanoutArgs) -> Result<()> {
    ensure!(
        (1..=10_000).contains(&args.clients)
            && (1..=100_000).contains(&args.events)
            && args.workers <= 16
            && args.workers <= args.clients,
        "invalid workload"
    );
    let started = Instant::now();
    let owners = if args.workers == 0 {
        let mut local = Owner::new(0, args.clients);
        for update in deliveries(args.events) {
            local.route(update);
        }
        vec![local]
    } else {
        thread::scope(|scope| {
            let queues = (0..args.workers)
                .map(|worker| {
                    let (tx, mut rx) = tokio::sync::mpsc::channel(512);
                    let start = worker * args.clients / args.workers;
                    let end = (worker + 1) * args.clients / args.workers;
                    let worker = scope.spawn(move || {
                        let mut owner = Owner::new(start, end);
                        while let Some(item) = rx.blocking_recv() {
                            owner.route(item);
                        }
                        owner
                    });
                    (tx, worker)
                })
                .collect::<Vec<_>>();
            for update in deliveries(args.events) {
                for (queue, _) in &queues {
                    queue.blocking_send(update.clone()).unwrap();
                }
            }
            queues
                .into_iter()
                .map(|(sender, worker)| {
                    drop(sender);
                    worker.join().unwrap()
                })
                .collect()
        })
    };
    let seconds = started.elapsed().as_secs_f64();
    let mut samples = Vec::new();
    let (mut delivered, mut required, mut checksum) = (0, 0, 0_u64);
    for owner in owners {
        delivered += owner.count;
        required += owner.required;
        checksum = checksum.wrapping_add(owner.hash);
        samples.extend(owner.samples);
    }
    ensure!(
        required == (args.events / 13 * args.clients) as u64,
        "required delivery lost"
    );
    println!(
        "{}",
        json!({"clients":args.clients,"events":args.events,"workers":args.workers,
        "worker_capacity":512,"seconds":seconds,"logical_recipients":delivered,"required":required,
        "recipient_rate":delivered as f64/seconds,"checksum":checksum,
        "dispatch_through_route_us":percentiles(samples)})
    );
    Ok(())
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Queue(a) => queue(a),
        Command::Fanout(a) => fanout(a),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturation_and_cancellation() -> Result<()> {
        for mode in [Mode::Tokio, Mode::Crossbeam, Mode::Ring] {
            saturation_and_cancel(mode)?;
        }
        Ok(())
    }

    #[test]
    fn ring_parked_reader_wakes_on_producer_drop() {
        let (senders, mut reader) = link(Mode::Ring, 4, 16);
        let task = thread::spawn(move || reader.get());
        thread::sleep(Duration::from_millis(10));
        for producer in senders {
            producer.finish();
        }
        assert!(task.join().unwrap().is_none());
    }

    #[test]
    fn cancelling_a_full_queue_releases_blocked_producer() {
        for mode in [Mode::Tokio, Mode::Crossbeam, Mode::Ring] {
            let (writers, reader) = link(mode, 1, 1);
            let mut writer = writers.into_iter().next().unwrap();
            let packet = Packet {
                producer: 0,
                sequence: 0,
                dispatch: Instant::now(),
                data: Bytes::new(),
            };
            assert!(writer.put(packet.clone()));
            let (done, waiting) = std::sync::mpsc::channel();
            let worker = thread::spawn(move || {
                done.send(writer.put(packet)).unwrap();
            });
            thread::sleep(Duration::from_millis(15));
            assert!(waiting.try_recv().is_err());
            reader.finish();
            assert!(!waiting.recv_timeout(Duration::from_secs(2)).unwrap());
            worker.join().unwrap();
        }
    }
}
