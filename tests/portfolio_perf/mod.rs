use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::Instant,
};

use super::*;

struct Counter;
static RECORD: AtomicBool = AtomicBool::new(false);
static CALLS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

fn allocation(size: usize) {
    if RECORD.load(Ordering::Relaxed) {
        CALLS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(size as u64, Ordering::Relaxed);
    }
}

// Test-process instrumentation only. No allocator dependency enters the application.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        allocation(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        allocation(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counter = Counter;

fn measure(label: &str, count: usize, mut operation: impl FnMut(usize)) {
    let mut samples = Vec::with_capacity(count);
    let start = Instant::now();
    for i in 0..count {
        let began = Instant::now();
        operation(i);
        samples.push(began.elapsed().as_nanos());
    }
    super::portfolio_db::summarize(label, start, samples);
    CALLS.store(0, Ordering::Relaxed);
    BYTES.store(0, Ordering::Relaxed);
    RECORD.store(true, Ordering::Relaxed);
    for i in count..count + 100 {
        operation(i);
    }
    RECORD.store(false, Ordering::Relaxed);
    println!(
        "PORTFOLIO_ALLOC {label} operations=100 allocations={} bytes={}",
        CALLS.load(Ordering::Relaxed),
        BYTES.load(Ordering::Relaxed)
    );
}

fn fresh_mark(k: PositionKey, index: usize) -> Mark {
    let mut m = mark(k, 50, MarkKind::Trade, "100.05", index as u64 + 100);
    m.fresh_until = time(100_000);
    m
}

fn census(label: &str) {
    if cfg!(windows) {
        let handle = std::process::id();
        let args = format!(
            "Get-Process -Id {handle} | Select-Object CPU,WorkingSet64,PeakWorkingSet64 | ConvertTo-Json -Compress"
        );
        if let Ok(result) = std::process::Command::new("powershell")
            .args(["-NoProfile", "-Command", &args])
            .output()
        {
            println!(
                "PORTFOLIO_PROCESS {label} {}",
                String::from_utf8_lossy(&result.stdout).trim()
            );
        }
    }
}

#[test]
#[ignore = "run the release baseline independently"]
fn incremental_baseline() {
    census("start");
    let t = terms(Asset::Equity, 50, "1");
    let one = trade(20_000, 1, key(1), t, "1", "99", "0");
    let encoded = serde_json::to_vec(&one).unwrap();
    measure("decode_normalized_event_json", 10_000, |_| {
        black_box(serde_json::from_slice::<Event>(black_box(&encoded)).unwrap());
    });
    for size in [100, 1000, 10_000] {
        let k = key(1);
        let mut state = Accounting::new(Policy::FifoV1);
        let rows: Vec<_> = (1..=size)
            .map(|i| trade(i as u128, i as i64, key(i as u128), t, "1", "99", "0"))
            .collect();
        for entry in &rows {
            state.apply(entry).unwrap();
        }
        let mut book = ValuationBook::new(&state, id(50), 2).unwrap();
        let initial = fresh_mark(k, 0);
        let position = &state.positions[&k];
        measure(
            &format!("valuation_arithmetic_positions={size}"),
            10_000,
            |_| {
                black_box(value_position(k, black_box(position), black_box(initial)).unwrap());
            },
        );
        for &key in state.positions.keys() {
            book.mark(key, fresh_mark(key, 0), time(100_000), time(100_000))
                .unwrap();
        }
        measure(
            &format!("one_position_incremental_positions={size}"),
            10_000,
            |i| {
                assert!(
                    book.mark(k, fresh_mark(k, i + 1), time(100_000), time(100_000))
                        .unwrap()
                );
                assert_eq!(
                    black_box(book.total(time(100_000), time(100_000)).unwrap()),
                    Availability::Available(Decimal::new(size as i128 * 105, 2))
                );
            },
        );
        measure(
            &format!("repeat_full_valuation_positions={size}"),
            100,
            |i| {
                let value: i128 = state
                    .positions
                    .iter()
                    .map(|(&key, position)| {
                        value_position(key, position, fresh_mark(key, i + 1))
                            .unwrap()
                            .value
                    })
                    .sum();
                assert_eq!(
                    black_box(value + state.cash[&id(50)].balance),
                    size as i128 * 105
                );
            },
        );
        measure(&format!("reconstruct_events={size}"), 30, |_| {
            let whole = reconstruct(
                Policy::FifoV1,
                rows.iter().map(|row| (row, time(100_000))),
                time(100_000),
                time(100_000),
            )
            .unwrap();
            assert_eq!(black_box(whole.positions.len()), size);
        });
    }
    for count in [1, 100, 1000] {
        let k = key(1);
        let mut state = Accounting::new(Policy::FifoV1);
        state.apply(&one).unwrap();
        let mut owners: Vec<_> = (0..count)
            .map(|_| ValuationBook::new(&state, id(50), 2).unwrap())
            .collect();
        measure(&format!("shared_instrument_portfolios={count}"), 500, |i| {
            let mark = fresh_mark(k, i + 1);
            for owner in &mut owners {
                assert!(owner.mark(k, mark, time(100_000), time(100_000)).unwrap());
            }
        });
    }
    weighted_pairs();
    census("finish");
}

#[test]
#[ignore = "run the matched weighted-average release workload independently"]
fn weighted_pairs() {
    let t = terms(Asset::Equity, 50, "1");
    let k = key(1);
    let mut state = Accounting::new(Policy::WeightedAverageV1);
    for i in 1..=100 {
        state
            .apply(&trade(i, i as i64, k, t, "1", "99", "0.01"))
            .unwrap();
    }
    let a = trade(350, 101, k, t, "-1", "100", "0.01");
    let b = trade(351, 102, k, t, "1", "99", "0.01");
    measure("weighted_average_realtime_100_open_lots", 5_000, |_| {
        state.apply(&a).unwrap();
        state.apply(&b).unwrap();
    });
    assert_eq!(state.positions[&k].units, 10_000);
    assert_eq!(state.positions[&k].gross_basis, 990_000);
    assert_eq!(state.positions[&k].realized_net, 499_800);
}
