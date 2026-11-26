use std::{
    collections::{HashMap, VecDeque},
    hint::black_box,
    time::Instant,
};

use anyhow::{Result, ensure};
use bytes::Bytes;
use clap::Args;
use serde_json::json;

use crate::{
    bench::quantiles,
    codec::Codec,
    model::{Batch, Kind, Record, fixture},
};

const UNIVERSE: usize = 16_384;

#[derive(Args)]
pub struct Fanout {
    #[arg(long, default_value_t = 1000)]
    clients: u32,
    #[arg(long, default_value_t = 50)]
    subscriptions: u32,
    #[arg(long, default_value_t = 10_000)]
    rows: u32,
    #[arg(long, default_value_t = 50_000)]
    rate: u64,
}

type Members = Vec<u32>;
type Sparse = HashMap<u32, Members>;
type Indexed = Vec<Members>;

fn membership(clients: u32, subscriptions: u32) -> (Sparse, Indexed) {
    let mut sparse: Sparse = HashMap::new();
    let mut indexed = vec![Vec::new(); UNIVERSE];
    for client in 0..clients {
        for slot in 0..subscriptions {
            // Four watchlist names are shared. Derivative subscriptions are
            // distributed across a much larger universe without duplicates.
            let key = if slot < 4 {
                slot
            } else {
                4 + (client.wrapping_mul(977) + slot * 17) % (UNIVERSE as u32 - 4)
            };
            sparse.entry(key).or_default().push(client);
            indexed[key as usize].push(client);
        }
    }
    (sparse, indexed)
}

fn replaceable_key(row: Record) -> (u32, u8, u16) {
    (row.instrument, row.kind as u8, row.period)
}

fn workload(index: u32) -> Record {
    let mix = [
        Kind::Last,
        Kind::Quote,
        Kind::Depth,
        Kind::Active,
        Kind::Final,
        Kind::Correction,
        Kind::Trade,
    ];
    let instrument = if index % 20 < 13 {
        index % 4 + 1
    } else {
        (index.wrapping_mul(2897) % (UNIVERSE as u32 - 4)) + 5
    };
    let kind = mix[index as usize % mix.len()];
    fixture(kind, instrument, u64::from(index))
}

fn sample_index<F: Fn(u32) -> usize>(
    rows: &[Record],
    lookup: F,
) -> (usize, serde_json::Value, f64) {
    let mut deliveries = 0;
    let mut samples = Vec::with_capacity(rows.len());
    let start = Instant::now();
    for row in rows {
        let tick = Instant::now();
        deliveries += black_box(lookup(black_box(row.instrument - 1)));
        samples.push(tick.elapsed().as_nanos() as u64);
    }
    (
        deliveries,
        quantiles(samples),
        start.elapsed().as_secs_f64(),
    )
}

fn measure_buffers(rows: &[Record], index: &Indexed, shared: bool) -> Result<serde_json::Value> {
    let codec = Codec::Proto;
    let mut delivered = 0;
    let mut encodes = 0;
    let mut encoded_bytes = 0;
    let mut visible_bytes = 0;
    #[cfg(feature = "allocations")]
    let baseline = crate::allocation::Counts::read();
    let start = Instant::now();
    for (sequence, row) in rows.iter().enumerate() {
        let clients = &index[(row.instrument - 1) as usize];
        if clients.is_empty() {
            continue;
        }
        let batch = Batch {
            catalog: 1,
            session: 1,
            sequence: sequence as u64,
            records: vec![*row],
        };
        if shared {
            let bytes = codec.encode(&batch)?;
            encodes += 1;
            encoded_bytes += bytes.len();
            visible_bytes += bytes.len() * clients.len();
            for client in clients {
                black_box((client, bytes.clone()));
            }
        } else {
            for client in clients {
                let bytes = codec.encode(&batch)?;
                encoded_bytes += bytes.len();
                visible_bytes += bytes.len();
                black_box((client, bytes));
                encodes += 1;
            }
        }
        delivered += clients.len();
    }
    let elapsed = start.elapsed().as_secs_f64();
    #[cfg(feature = "allocations")]
    let allocator = crate::allocation::Counts::read().since(&baseline, elapsed);
    #[cfg(not(feature = "allocations"))]
    let allocator = serde_json::Value::Null;
    Ok(
        json!({"shared":shared,"logical_rows":rows.len(),"deliveries":delivered,
        "encode_calls":encodes,"materialized_payload_bytes":encoded_bytes,"logical_payload_bytes":visible_bytes,
        "seconds":elapsed,"deliveries_per_sec":delivered as f64/elapsed,"allocator":allocator}),
    )
}

fn batch_policy(rows: &[Record], rate: u64, window: Option<u64>) -> Result<serde_json::Value> {
    let mut oldest = Vec::new();
    let mut buffered = Vec::with_capacity(128);
    let mut latest = HashMap::new();
    let mut coalesced = 0;
    let mut emitted = 0;
    let mut required = 0;
    let mut batches = 0;
    let mut bytes = 0;
    let start = Instant::now();
    let mut due = 0;
    let mut flush = |records: &mut Vec<(u64, Record)>, due| -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        batches += 1;
        emitted += records.len();
        let mut payload = Vec::with_capacity(records.len());
        for (arrival, row) in records.drain(..) {
            let age: u64 = due - arrival;
            oldest.push(age);
            required += usize::from(!row.kind.replaceable());
            payload.push(row);
        }
        bytes += Codec::Proto
            .encode(&Batch {
                catalog: 1,
                session: 1,
                sequence: batches,
                records: payload,
            })?
            .len();
        Ok(())
    };
    for (i, &row) in rows.iter().enumerate() {
        let arrived = i as u64 * 1_000_000_000 / rate;
        if arrived >= due || buffered.len() == 128 {
            flush(&mut buffered, due.min(arrived))?;
            latest.clear();
            // Adaptive policy halves the window when the estimated arrival
            // rate would fill half a batch before the maximum 2 ms.
            let duration = window.unwrap_or((64_000_000_000 / rate).clamp(250_000, 2_000_000));
            due = arrived + duration;
        }
        if row.kind.replaceable() && window != Some(0) {
            let key = replaceable_key(row);
            if let Some(&slot) = latest.get(&key) {
                buffered[slot] = (arrived, row);
                coalesced += 1;
                continue;
            }
            latest.insert(key, buffered.len());
        }
        buffered.push((arrived, row));
    }
    flush(&mut buffered, due)?;
    ensure!(
        required == rows.iter().filter(|r| !r.kind.replaceable()).count(),
        "required loss"
    );
    Ok(
        json!({"window_ms":window.map(|n|n as f64/1e6),"adaptive":window.is_none(),
        "batches":batches,"emitted":emitted,"coalesced":coalesced,"required_delivered":required,
        "encoded_bytes":bytes,"cpu_wall_us":start.elapsed().as_micros() as u64, "simulated_freshness_us":quantiles(oldest)}),
    )
}

#[derive(Hash, PartialEq, Eq, Debug)]
struct Context {
    schema: u16,
    catalog: u64,
    session: u64,
    entitlement_revision: u64,
}

struct Subscription {
    context: Context,
    expires_at: u64,
    instruments: Vec<u32>,
}

impl Subscription {
    fn authorize(&self, context: &Context, now: u64, key: u32) -> Result<()> {
        ensure!(
            self.context == *context && now < self.expires_at,
            "stale session or entitlement"
        );
        ensure!(
            self.instruments.binary_search(&key).is_ok(),
            "unauthorized instrument"
        );
        Ok(())
    }
}

fn remove(members: &mut Members, client: u32) {
    if let Ok(position) = members.binary_search(&client) {
        members.remove(position);
    }
}

fn join(members: &mut Members, client: u32) {
    if let Err(position) = members.binary_search(&client) {
        members.insert(position, client);
    }
}

// The slow-client model is addressed by an individual client, separate from
// the network benchmark's shared ring. Any overload requiring reliable loss
// invalidates this client's queue rather than permitting a partial replay.
struct Queue {
    bytes: usize,
    limit: usize,
    valid: bool,
    items: VecDeque<((u32, u8, u16), Bytes)>,
}

impl Queue {
    fn new(limit: usize) -> Self {
        Self {
            bytes: 0,
            limit,
            valid: true,
            items: VecDeque::new(),
        }
    }

    fn push(&mut self, row: Record, payload: Bytes) -> bool {
        if !self.valid {
            return false;
        }
        let key = replaceable_key(row);
        if row.kind.replaceable()
            && let Some(pos) = self.items.iter().position(|(other, _)| *other == key)
        {
            let (_, old) = self.items.remove(pos).unwrap();
            self.bytes -= old.len();
        }
        if self.bytes + payload.len() > self.limit || self.items.len() >= 64 {
            if !row.kind.replaceable() {
                self.bytes = 0;
                self.items.clear();
                self.valid = false;
            }
            return false;
        }
        self.bytes += payload.len();
        self.items.push_back((key, payload));
        true
    }
}

pub fn measure(args: Fanout) -> Result<()> {
    ensure!(
        (1..=10_000).contains(&args.clients)
            && (1..=200).contains(&args.subscriptions)
            && (1..=150_000).contains(&args.rows)
            && args.rate > 0,
        "fanout workload bounds"
    );
    let (sparse, mut indexed) = membership(args.clients, args.subscriptions);
    let rows: Vec<_> = (0..args.rows).map(workload).collect();
    let (hash_hits, hash_us, hash_secs) =
        sample_index(&rows, |key| sparse.get(&key).map_or(0, Vec::len));
    let (index_hits, index_us, index_secs) = sample_index(&rows, |key| indexed[key as usize].len());
    ensure!(hash_hits == index_hits, "membership disagreement");
    let slots: usize = indexed.iter().map(Vec::capacity).sum();
    let old = indexed[0].len();
    let start = Instant::now();
    for i in 0..5000 {
        let client = i % args.clients;
        remove(&mut indexed[0], client);
        join(&mut indexed[0], client);
    }
    let churn_us = start.elapsed().as_micros() as u64;
    ensure!(indexed[0].len() == old, "churn disagreement");
    let context = Context {
        schema: 1,
        catalog: 1,
        session: 1,
        entitlement_revision: 1,
    };
    let grant = Subscription {
        context,
        expires_at: 10,
        instruments: vec![1, 2],
    };
    grant.authorize(&grant.context, 0, 1)?;
    let mut queue = Queue::new(128);
    let latest = fixture(Kind::Quote, 1, 0);
    let final_row = fixture(Kind::Final, 1, 1);
    ensure!(
        queue.push(latest, Bytes::from_static(&[0; 96]))
            && queue.push(latest, Bytes::from_static(&[1; 96]))
            && !queue.push(final_row, Bytes::from_static(&[2; 96]))
            && !queue.valid,
        "slow client policy"
    );
    println!(
        "{}",
        json!({"clients":args.clients,"subscriptions_per_client":args.subscriptions,"logical_rows":rows.len(),
        "index_deliveries":index_hits,"hash_lookup_us":hash_us,"compact_lookup_us":index_us,"hash_seconds":hash_secs,
        "compact_seconds":index_secs,"sparse_keys":sparse.len(),"compact_vec_slots":slots,
        "compact_modeled_capacity_bytes":slots*size_of::<u32>()+UNIVERSE*size_of::<Members>(),"hot_churn_pairs":5000,"hot_churn_us":churn_us,
        "slow_client_reliable_overflow_reset":!queue.valid})
    );
    let subset = &rows[..rows.len().min(1000)];
    for shared in [false, true] {
        println!("{}", measure_buffers(subset, &indexed, shared)?);
    }
    for window in [
        Some(0),
        Some(1_000_000),
        Some(2_000_000),
        Some(5_000_000),
        Some(10_000_000),
        Some(20_000_000),
        None,
    ] {
        println!("{}", batch_policy(&rows, args.rate, window)?);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_entitlement_and_generation() {
        let grant = Subscription {
            context: Context {
                schema: 1,
                catalog: 2,
                session: 3,
                entitlement_revision: 4,
            },
            expires_at: 10,
            instruments: vec![1, 3],
        };
        assert!(grant.authorize(&grant.context, 9, 3).is_ok());
        assert!(grant.authorize(&grant.context, 10, 3).is_err());
        assert!(grant.authorize(&grant.context, 9, 2).is_err());
        for context in [
            Context {
                schema: 2,
                catalog: 2,
                session: 3,
                entitlement_revision: 4,
            },
            Context {
                schema: 1,
                catalog: 3,
                session: 3,
                entitlement_revision: 4,
            },
            Context {
                schema: 1,
                catalog: 2,
                session: 4,
                entitlement_revision: 4,
            },
            Context {
                schema: 1,
                catalog: 2,
                session: 3,
                entitlement_revision: 5,
            },
        ] {
            assert!(grant.authorize(&context, 9, 3).is_err());
        }
    }

    #[test]
    fn reliable_saturation_and_latest_replacement() {
        let mut queue = Queue::new(100);
        let latest = fixture(Kind::Active, 5, 1);
        let final_row = fixture(Kind::Final, 5, 2);
        assert!(queue.push(latest, Bytes::from_static(&[1; 100])));
        assert!(queue.push(latest, Bytes::from_static(&[2; 100])));
        assert_eq!(queue.items.len(), 1);
        assert_eq!(queue.bytes, 100);
        assert_eq!(queue.items[0].1[0], 2);
        assert!(!queue.push(final_row, Bytes::from_static(&[3])));
        assert!(queue.items.is_empty());
        assert!(!queue.push(latest, Bytes::from_static(&[1])));
    }

    #[test]
    fn cleanup_and_batched_required_events() {
        let (sparse, mut indexed) = membership(150, 50);
        for (key, members) in sparse {
            assert_eq!(members, indexed[key as usize]);
            remove(&mut indexed[key as usize], 10);
            assert!(!indexed[key as usize].contains(&10));
        }
        let rows: Vec<_> = (0..1000).map(workload).collect();
        for window in [Some(0), Some(1_000_000), Some(20_000_000), None] {
            let report = batch_policy(&rows, 50_000, window).unwrap();
            assert_eq!(
                report["emitted"].as_u64().unwrap() + report["coalesced"].as_u64().unwrap(),
                1000
            );
        }
    }
}
