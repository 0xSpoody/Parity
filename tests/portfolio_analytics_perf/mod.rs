use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    time::Instant,
};

use super::*;

struct Counter;
static RECORD: AtomicBool = AtomicBool::new(false);
static CALLS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

fn record(size: usize) {
    if RECORD.load(Relaxed) {
        CALLS.fetch_add(1, Relaxed);
        BYTES.fetch_add(size as u64, Relaxed);
    }
}

unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counter = Counter;

fn measure(label: &str, n: usize, mut operation: impl FnMut(usize)) {
    operation(0);
    let mut samples = Vec::with_capacity(n);
    let start = Instant::now();
    for tick in 0..n {
        let begin = Instant::now();
        operation(tick);
        samples.push(begin.elapsed().as_nanos());
    }
    let wall = start.elapsed().as_secs_f64();
    samples.sort_unstable();
    let p = |rank: usize| samples[(n * rank).div_ceil(100) - 1];
    CALLS.store(0, Relaxed);
    BYTES.store(0, Relaxed);
    RECORD.store(true, Relaxed);
    for tick in 0..20 {
        operation(tick);
    }
    RECORD.store(false, Relaxed);
    println!(
        "ANALYTICS_BENCH {label} n={n} wall_ms={:.3} ops_s={:.0} p50_ns={} p95_ns={} p99_ns={} max_ns={} alloc_sample=20 calls={} bytes={}",
        wall * 1000.0,
        n as f64 / wall,
        p(50),
        p(95),
        p(99),
        p(100),
        CALLS.load(Relaxed),
        BYTES.load(Relaxed)
    );
}

fn census(label: &str) {
    if cfg!(windows) {
        let command = format!(
            "Get-Process -Id {} | Select-Object CPU,WorkingSet64,PeakWorkingSet64 | ConvertTo-Json -Compress",
            std::process::id()
        );
        let output = std::process::Command::new("powershell")
            .args(["-NoProfile", "-Command", &command])
            .output()
            .unwrap();
        println!(
            "ANALYTICS_PROCESS {label} {}",
            String::from_utf8_lossy(&output.stdout).trim()
        );
    }
}

#[test]
#[ignore = "release performance baseline"]
fn analytics_baseline() {
    census("begin");
    let sampling = Sampling {
        periods_per_year: 252,
        minimum: 2,
    };
    for n in [252, 1260, 2520] {
        let sample = series(
            &(0..n)
                .map(|i| f64::from((i * 301) % 137) / 10_000.0 - 0.007)
                .collect::<Vec<_>>(),
        );
        let reference = series(
            &(0..n)
                .map(|i| f64::from((i * 389) % 151) / 10_000.0 - 0.007)
                .collect::<Vec<_>>(),
        );
        measure(&format!("compounded_returns_samples={n}"), 150, |_| {
            black_box(sample.cumulative().unwrap());
        });
        measure(&format!("rolling_risk_60_samples={n}"), 150, |_| {
            black_box(rolling_volatility(&sample, 60, sampling).unwrap());
        });
        measure(
            &format!("complete_case_covariance_8_samples={n}"),
            100,
            |_| {
                black_box(
                    portfolio_risk(
                        &[
                            &sample, &reference, &sample, &reference, &sample, &reference, &sample,
                            &reference,
                        ],
                        &[0.125; 8],
                        sampling,
                    )
                    .unwrap(),
                );
            },
        );
        let mut cash: Vec<_> = (0..n - 1)
            .map(|i| DatedCash {
                date: at(i64::from(i)).date_naive(),
                amount: -1_000,
            })
            .collect();
        cash.push(DatedCash {
            date: at(i64::from(n)).date_naive(),
            amount: i128::from(n) * 1_100,
        });
        measure(&format!("xirr_unique_samples={n}"), 100, |_| {
            black_box(xirr(&cash).unwrap());
        });
        let attribution: Vec<_> = (0..n)
            .map(|time| {
                brinson_bhb(
                    period(i64::from(time), i64::from(time) + 1),
                    id(5),
                    [0.0004, 0.0005],
                    &[AttributionBucket {
                        group: id(6),
                        portfolio_weight: 1.0,
                        benchmark_weight: 1.0,
                        portfolio_return: 0.0004,
                        benchmark_return: 0.0005,
                    }],
                )
                .unwrap()
            })
            .collect();
        measure(&format!("link_attribution_periods={n}"), 100, |_| {
            black_box(link_brinson(&attribution).unwrap());
        });
    }
    for depth in [100, 1_000, 10_000] {
        let key = |i| PositionKey {
            instrument: id(i as u128 + 100),
            listing: None,
            book: 1,
        };
        let mut cache = ExposureCache::default();
        let mut full = vec![10_000_i128; depth];
        for i in 0..depth {
            cache.update(id(1), key(i), Some(10_000)).unwrap();
        }
        measure(
            &format!("exposure_incremental_positions={depth}"),
            10_000,
            |i| {
                let index = i % depth;
                cache
                    .update(id(1), key(index), Some(i as i128 - 200))
                    .unwrap();
                black_box(cache.total());
            },
        );
        measure(&format!("exposure_full_positions={depth}"), 10_000, |i| {
            full[i % depth] = i as i128 - 200;
            let (long, short) = full.iter().fold((0, 0), |(long, short), &x| {
                (long + x.max(0), short - x.min(0))
            });
            black_box((long, short));
        });
        assert_eq!(
            (cache.total().long, cache.total().short_magnitude),
            full.iter().fold((0, 0), |(long, short), &x| (
                long + x.max(0),
                short - x.min(0)
            ))
        );
    }
    for population in [1, 100, 1_000] {
        let key = PositionKey {
            instrument: id(30),
            listing: None,
            book: 1,
        };
        let mut cache = ExposureCache::default();
        for account in 1..=population {
            cache.update(id(account), key, Some(10_000)).unwrap();
        }
        measure(
            &format!("exposure_shared_instrument_and_currency_books={population}"),
            1_000,
            |i| {
                for account in 1..=population {
                    cache
                        .update(id(account), key, Some((10_000 + i) as i128))
                        .unwrap();
                }
                black_box(cache.total());
            },
        );
    }
    census("finish");
}

#[test]
#[ignore = "release scenario and concurrent arithmetic baseline"]
fn scenarios_and_concurrent_requests() {
    census("scenario_begin");
    let currency = ReportingCurrency {
        id: id(1),
        scale: 2,
    };
    let account = Account {
        id: id(2),
        tenant: id(3),
    };
    for depth in [100, 1_000, 10_000] {
        let lines = (0..depth)
            .map(|i| ExposureLine {
                account,
                key: Some(PositionKey {
                    instrument: id(i as u128 + 100),
                    listing: None,
                    book: 1,
                }),
                class: ExposureClass::Equity,
                local_currency: currency.id,
                classification: None,
                economic: 10_000,
                market: Some(10_000),
                contract_notional: None,
                premium: None,
                invested_basis: 8_000,
                derivative_cash: 0,
            })
            .collect();
        let exposure = Exposure {
            currency,
            lines,
            total: ExposureTotal::default(),
            conversion_rounding: 0,
            by_class: BTreeMap::new(),
            by_instrument: BTreeMap::new(),
            by_currency: BTreeMap::new(),
            by_sector: BTreeMap::new(),
            by_industry: BTreeMap::new(),
            by_geography: BTreeMap::new(),
            by_counterparty: BTreeMap::new(),
            by_maturity: BTreeMap::new(),
            by_expiry: BTreeMap::new(),
        };
        let shocks = [Shock {
            target: ShockTarget::Class(ExposureClass::Equity),
            change: -0.15,
        }];
        let map = HashMap::new();
        let empty_allocation = HashMap::new();
        measure(&format!("scenario_equity_positions={depth}"), 100, |_| {
            let out = scenario(
                &exposure,
                Scenario {
                    shocks: &shocks,
                    rate_shift: 0.0,
                    bond_risk: &map,
                    allocation: &empty_allocation,
                },
            )
            .unwrap();
            close(out.economic_after_supported, 85.0 * depth as f64);
            black_box(out);
        });
    }
    let returns = series(
        &(0..2520)
            .map(|i| f64::from(i % 137) / 10_000.0 - 0.007)
            .collect::<Vec<_>>(),
    );
    let barrier = std::sync::Barrier::new(5);
    let begin = Instant::now();
    let mut elapsed = std::thread::scope(|workers| {
        let tasks: Vec<_> = (0..4)
            .map(|_| {
                workers.spawn(|| {
                    barrier.wait();
                    (0..100)
                        .map(|_| {
                            let start = Instant::now();
                            black_box(
                                rolling_volatility(
                                    &returns,
                                    60,
                                    Sampling {
                                        periods_per_year: 252,
                                        minimum: 2,
                                    },
                                )
                                .unwrap(),
                            );
                            start.elapsed().as_nanos()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        barrier.wait();
        tasks
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    let wall = begin.elapsed().as_secs_f64();
    elapsed.sort_unstable();
    let pick = |rank: usize| elapsed[(rank * elapsed.len()).div_ceil(100) - 1];
    println!(
        "ANALYTICS_CONCURRENT workers=4 n={} ops_s={:.0} p50_ns={} p95_ns={} p99_ns={} max_ns={}",
        elapsed.len(),
        elapsed.len() as f64 / wall,
        pick(50),
        pick(95),
        pick(99),
        pick(100)
    );
    census("scenario_finish");
}
