use std::{
    hint::black_box,
    sync::{
        Barrier,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::{TimeZone, Utc};
use serde_json::{Value, json};
use sqlx::types::BigDecimal;
use uuid::Uuid;

use super::{load::*, *};

const fn uid(value: u128) -> Uuid {
    Uuid::from_u128(value)
}
const VENUE: Uuid = uid(1_000_000_001);
const SEGMENT: Uuid = uid(1_000_000_002);
const PROVIDER: Uuid = uid(1_000_000_003);
const SYMBOL: Uuid = uid(1_000_000_004);
const TOKEN: Uuid = uid(1_000_000_005);
const ISIN: Uuid = uid(1_000_000_006);
const CAPABILITY: Uuid = uid(1_000_000_007);
const CURRENCY: Uuid = uid(1_000_000_008);
const ROUTE: ProviderRoute = ProviderRoute {
    provider: PROVIDER,
    namespace: TOKEN,
    capability: CAPABILITY,
    purpose: ProviderPurpose::MarketData,
};

fn clock(sequence: i64) -> SnapshotVersion {
    SnapshotVersion {
        publication: sequence,
        effective_at: Utc.with_ymd_and_hms(2026, 11, 25, 10, 0, 0).unwrap(),
        next_transition: None,
        observed: Instant::now(),
    }
}

fn listing(instrument: Uuid, listing: Uuid) -> ListingRow {
    ListingRow {
        id: listing,
        instrument,
        venue: VENUE,
        segment: SEGMENT,
        status: Some("active".into()),
        currency: Some(CURRENCY),
        tick: Some("0.000000000000000001".parse().unwrap()),
        step: Some(BigDecimal::from(1)),
        price_scale: Some(18),
        quantity_scale: Some(0),
        settlement_convention: None,
    }
}

fn alias(
    instrument: Uuid,
    listing: Uuid,
    namespace: Uuid,
    value: String,
    series: Option<&str>,
) -> AliasRow {
    AliasRow {
        namespace,
        venue: Some(VENUE),
        segment: Some(SEGMENT),
        value,
        series: series.map(str::to_owned),
        instrument,
        listing: Some(listing),
        lower: None,
        upper: None,
    }
}

fn projection(count: usize) -> Projection {
    let mut data = Projection::default();
    data.instruments.reserve_exact(count);
    data.listings.reserve_exact(count);
    data.aliases.reserve_exact(count * 2);
    data.namespaces.extend([
        NamespaceRow {
            id: SYMBOL,
            provider: PROVIDER,
            scope_kind: "segment".into(),
            target_kind: "listing".into(),
            standard: "symbol_series".into(),
            reviewed_purpose: None,
            reviewed_capability: None,
        },
        NamespaceRow {
            id: TOKEN,
            provider: PROVIDER,
            scope_kind: "segment".into(),
            target_kind: "listing".into(),
            standard: "generic".into(),
            reviewed_purpose: None,
            reviewed_capability: None,
        },
        NamespaceRow {
            id: ISIN,
            provider: PROVIDER,
            scope_kind: "global".into(),
            target_kind: "security".into(),
            standard: "isin".into(),
            reviewed_purpose: None,
            reviewed_capability: None,
        },
    ]);
    data.capabilities.push(CapabilityRow {
        id: CAPABILITY,
        provider_id: PROVIDER,
    });
    for i in 1..=count {
        let instrument = uid(i as u128);
        let l = uid(1_100_000_000 + i as u128);
        let kind = match i {
            1 => "equity",
            2 => "benchmark",
            3 => "trust_unit",
            _ => match i % 20 {
                0..=7 => "equity",
                8..=10 => "fixed_income",
                11..=13 => "fund_unit",
                14 => "benchmark",
                _ => "trust_unit",
            },
        };
        let name = match i {
            1 => "Copper Industries".into(),
            2 => "Synthetic Liquidity Benchmark".into(),
            3 => "Synthetic Property Trust".into(),
            _ => format!("Synthetic {kind} {i:06}"),
        };
        data.instruments.push(InstrumentRow {
            id: instrument,
            kind: kind.into(),
            name,
            issuer: matches!(kind, "equity" | "fixed_income" | "fund_unit")
                .then(|| format!("Example Industries {}", i % 113)),
            scheme: (kind == "fund_unit").then(|| format!("Example Scheme {}", i % 311)),
            product: (kind == "fixed_income").then(|| "fixture-corporate-bond".into()),
            category: (kind == "fund_unit").then(|| "growth".into()),
        });
        if matches!(kind, "benchmark" | "fund_unit") {
            continue;
        }
        data.listings.push(listing(instrument, l));
        data.aliases.push(alias(
            instrument,
            l,
            SYMBOL,
            format!("SYM{i:06}"),
            Some("EQ"),
        ));
        data.aliases
            .push(alias(instrument, l, TOKEN, format!("token-{i:06}"), None));
        data.availability.push(AvailabilityRow {
            capability: CAPABILITY,
            instrument,
            listing: Some(l),
            status: "available".into(),
            lower: None,
            upper: None,
        });
    }
    data
}

#[test]
fn broker_and_market_data_keys_use_independent_routes_and_venue_lines() {
    let mut data = projection(1);
    let instrument = data.instruments[0].id;
    let first_listing = data.listings[0].id;
    let second_listing = uid(70_002);
    let second_venue = uid(70_003);
    let second_segment = uid(70_004);
    let broker = ProviderRoute {
        provider: uid(70_005),
        namespace: uid(70_006),
        capability: uid(70_007),
        purpose: ProviderPurpose::Execution,
    };
    data.listings.push(ListingRow {
        venue: second_venue,
        segment: second_segment,
        ..listing(instrument, second_listing)
    });
    data.namespaces.push(NamespaceRow {
        id: broker.namespace,
        provider: broker.provider,
        scope_kind: "segment".into(),
        target_kind: "listing".into(),
        standard: "generic".into(),
        reviewed_purpose: None,
        reviewed_capability: None,
    });
    data.capabilities.push(CapabilityRow {
        id: broker.capability,
        provider_id: broker.provider,
    });
    let token = "synthetic-shared-key";
    data.aliases.extend([
        alias(instrument, first_listing, TOKEN, token.into(), None),
        AliasRow {
            venue: Some(second_venue),
            segment: Some(second_segment),
            ..alias(instrument, second_listing, TOKEN, token.into(), None)
        },
        alias(
            instrument,
            first_listing,
            broker.namespace,
            token.into(),
            None,
        ),
    ]);
    data.availability.extend([
        AvailabilityRow {
            capability: CAPABILITY,
            instrument,
            listing: Some(second_listing),
            status: "available".into(),
            lower: None,
            upper: None,
        },
        AvailabilityRow {
            capability: broker.capability,
            instrument,
            listing: Some(first_listing),
            status: "available".into(),
            lower: None,
            upper: None,
        },
    ]);
    let catalog = Catalog::build(clock(1), data, &[ROUTE, broker], Limits::default()).unwrap();
    for (route, scope, expected) in [
        (ROUTE, Scope::Segment(SEGMENT), first_listing),
        (ROUTE, Scope::Segment(second_segment), second_listing),
        (broker, Scope::Segment(SEGMENT), first_listing),
    ] {
        assert!(
            matches!(catalog.provider_identifier(route, scope, token, None),
            Resolution::Found(target) if target.target.instrument.id == instrument
                && target.target.listing.unwrap().id == expected)
        );
    }
    assert!(matches!(
        catalog.provider_identifier(broker, Scope::Segment(second_segment), token, None),
        Resolution::NotFound
    ));
    assert!(matches!(
        catalog.provider_identifier(
            ProviderRoute {
                purpose: ProviderPurpose::Execution,
                ..ROUTE
            },
            Scope::Segment(SEGMENT),
            token,
            None
        ),
        Resolution::Unsupported
    ));
}

pub(crate) fn kite_fixture(store: &CatalogStore, publication: i64, reassigned: bool) {
    let mut data = projection(24);
    for (value, instrument) in [(257, 4), (513, 5), (772, 6), (1025, 7)] {
        let target = if reassigned && value == 257 {
            8
        } else {
            instrument
        };
        data.aliases.push(alias(
            uid(target),
            uid(1_100_000_000 + target),
            TOKEN,
            value.to_string(),
            None,
        ));
        let terms = data
            .listings
            .iter_mut()
            .find(|l| l.instrument == uid(target))
            .unwrap();
        let (scale, tick) = (2, "0.05");
        terms.price_scale = Some(scale);
        terms.tick = Some(tick.parse().unwrap());
    }
    data.namespaces.push(NamespaceRow {
        id: uid(1_000_000_009),
        provider: PROVIDER,
        scope_kind: "global".into(),
        target_kind: "instrument".into(),
        standard: "generic".into(),
        reviewed_purpose: None,
        reviewed_capability: None,
    });
    data.aliases.push(AliasRow {
        namespace: uid(1_000_000_009),
        venue: None,
        segment: None,
        value: "1289".into(),
        series: None,
        instrument: uid(2),
        listing: None,
        lower: None,
        upper: None,
    });
    data.availability.push(AvailabilityRow {
        capability: CAPABILITY,
        instrument: uid(2),
        listing: None,
        status: "available".into(),
        lower: None,
        upper: None,
    });
    let mut version = clock(publication);
    version.effective_at = Utc::now();
    store
        .install(
            Catalog::build(
                version,
                data,
                &[
                    ROUTE,
                    ProviderRoute {
                        namespace: uid(1_000_000_009),
                        ..ROUTE
                    },
                ],
                Limits::default(),
            )
            .unwrap(),
        )
        .unwrap();
}

fn request(query: &str, limit: usize) -> SearchRequest<'_> {
    SearchRequest {
        query,
        market: MarketFilter::default(),
        asset_class: None,
        limit,
        after: None,
    }
}

#[test]
fn exact_id_scope_pages_and_resolution_stay_separate_from_discovery() {
    let mut data = projection(400);
    data.aliases.push(AliasRow {
        namespace: ISIN,
        venue: None,
        segment: None,
        value: "XS0000000009".into(),
        series: None,
        instrument: uid(4),
        listing: None,
        lower: None,
        upper: None,
    });
    let second_l = uid(1_150_000_000);
    data.listings.push(listing(uid(4), second_l));
    let mut third = listing(uid(4), uid(1_150_000_001));
    third.venue = uid(1_000_000_010);
    third.segment = uid(1_000_000_011);
    data.listings.push(third);
    data.aliases.push(alias(
        uid(4),
        second_l,
        SYMBOL,
        "SYM000004".into(),
        Some("BE"),
    ));
    data.funds.extend([
        FundRow {
            authority: PROVIDER,
            code: "00123".into(),
            variant: "growth".into(),
            instrument: uid(11),
        },
        FundRow {
            authority: PROVIDER,
            code: "00123".into(),
            variant: "payout".into(),
            instrument: uid(12),
        },
    ]);
    let expired = uid(15);
    let incomplete = uid(1_100_000_016);
    data.listings
        .iter_mut()
        .find(|row| row.instrument == expired)
        .unwrap()
        .status = Some("expired".into());
    let row = data
        .listings
        .iter_mut()
        .find(|row| row.id == incomplete)
        .unwrap();
    row.currency = None;
    row.tick = None;
    row.step = None;
    row.price_scale = None;
    row.quantity_scale = None;
    data.classifications.push(ClassificationRow {
        instrument: uid(4),
        scheme: uid(999),
        code: "core".into(),
        label: "Core Market".into(),
    });
    let snapshot = Catalog::build(clock(1), data, &[ROUTE], Limits::default()).unwrap();
    assert_eq!(
        snapshot.instrument(uid(4)).unwrap().name.as_ref(),
        "Synthetic equity 000004"
    );
    assert_eq!(snapshot.instrument_listings(uid(4)).count(), 3);
    assert_eq!(
        snapshot.listing(second_l).unwrap().status,
        ListingStatus::Active
    );
    assert_eq!(
        snapshot
            .classifications(uid(4))
            .next()
            .unwrap()
            .code
            .as_ref(),
        "core"
    );
    assert!(
        matches!(snapshot.isin("XS0000000009"),Resolution::Found(t) if t.instrument.id==uid(4))
    );
    assert!(matches!(
        snapshot.isin("xs0000000009"),
        Resolution::NotFound
    ));
    assert!(matches!(
        snapshot.symbol("SYM000004", None, MarketFilter::default()),
        Resolution::Ambiguous
    ));
    assert!(
        matches!(snapshot.symbol("SYM000004",Some("BE"),MarketFilter::default()),Resolution::Found(t) if t.listing.unwrap().id==second_l)
    );
    assert!(matches!(
        snapshot.symbol(
            "SYM000004",
            Some("BE"),
            MarketFilter {
                venue: Some(uid(111)),
                segment: None
            }
        ),
        Resolution::NotFound
    ));
    assert!(matches!(
        snapshot.provider_identifier(ROUTE, Scope::Global, "token-000004", None),
        Resolution::NotFound
    ));
    assert!(matches!(
        snapshot.provider_identifier(
            ProviderRoute {
                purpose: ProviderPurpose::Execution,
                ..ROUTE
            },
            Scope::Segment(SEGMENT),
            "token-000004",
            None
        ),
        Resolution::Unsupported
    ));
    assert!(matches!(
        snapshot.provider_identifier(ROUTE, Scope::Segment(SEGMENT), "token-000004", None),
        Resolution::Found(_)
    ));
    assert!(matches!(
        snapshot.provider_mapping(ROUTE, uid(4), Some(second_l), Scope::Segment(SEGMENT)),
        Resolution::Unresolved
    ));
    assert!(matches!(
        snapshot.fund_code(PROVIDER, "00123", None),
        Resolution::Ambiguous
    ));
    assert!(
        matches!(snapshot.fund_code(PROVIDER,"00123",Some("payout")),Resolution::Found(i) if i.id==uid(12))
    );
    assert!(matches!(
        snapshot.provider_identifier(
            ROUTE,
            Scope::Segment(SEGMENT),
            &format!("token-{:06}", expired.as_u128()),
            None
        ),
        Resolution::Expired
    ));
    assert!(
        !snapshot
            .readiness(incomplete)
            .unwrap()
            .specification_complete
    );
    assert_eq!(
        snapshot.readiness(incomplete).unwrap().authorization,
        Authorization::Unchecked
    );
    let page = snapshot.search(request("  sym000004  ", 4)).unwrap();
    assert_eq!(page.hits[0].rank, SearchRank::ExactIdentifier);
    assert!(matches!(
        snapshot.symbol("sym000004", None, MarketFilter::default()),
        Resolution::NotFound
    ));
    let fuzzy = snapshot.search(request("coper", 5)).unwrap();
    assert!(
        fuzzy
            .hits
            .iter()
            .any(|h| h.rank == SearchRank::Fuzzy && h.instrument.id == uid(1))
    );
    assert!(matches!(
        snapshot.symbol("coper", None, MarketFilter::default()),
        Resolution::NotFound
    ));
    let page = snapshot.search(request("synthetic", 10)).unwrap();
    assert_eq!(page.hits.len(), 10);
    let next = snapshot
        .search(SearchRequest {
            after: page.next,
            ..request("synthetic", 10)
        })
        .unwrap();
    assert_eq!(next.hits.len(), 10);
    assert!(!next.hits.iter().any(|h| {
        page.hits
            .iter()
            .any(|previous| previous.instrument.id == h.instrument.id)
    }));
    assert!(
        snapshot
            .search(SearchRequest {
                after: page.next,
                ..request("Copper", 10)
            })
            .is_err()
    );
    assert!(snapshot.search(request("synthetic", 101)).is_err());
    assert!(snapshot.search(request(&"A".repeat(129), 10)).is_err());
    assert_eq!(
        snapshot
            .listing_terms(second_l)
            .unwrap()
            .price_tick
            .to_string(),
        "1E-18"
    );
}

#[test]
fn validations_bounds_and_generation_transitions_are_fail_closed() {
    let mut malformed = projection(40);
    malformed.aliases[0].instrument = uid(987654);
    assert!(Catalog::build(clock(1), malformed, &[ROUTE], Limits::default()).is_err());
    assert!(
        Catalog::build(
            clock(1),
            projection(30),
            &[ROUTE],
            Limits {
                search_entries: 1,
                ..Limits::default()
            }
        )
        .is_err()
    );
    assert!(
        Catalog::build(
            clock(1),
            projection(30),
            &[ROUTE],
            Limits {
                string_bytes: 24,
                ..Limits::default()
            }
        )
        .is_err()
    );
    assert!(
        Catalog::build(
            clock(1),
            projection(30),
            &[ProviderRoute {
                provider: uid(8),
                ..ROUTE
            }],
            Limits::default()
        )
        .is_err()
    );
    let store = CatalogStore::new(Limits::default(), vec![ROUTE]);
    let mut stamp = clock(1);
    stamp.next_transition = Some(stamp.effective_at + chrono::Duration::milliseconds(10));
    stamp.observed -= Duration::from_secs(1);
    let first = Catalog::build(stamp, projection(30), &[ROUTE], Limits::default()).unwrap();
    store.install(first).unwrap();
    assert_eq!(
        store.freshness(Duration::from_secs(10)),
        Freshness::EffectiveBoundary
    );
    let old = store.current().unwrap();
    let handle = old.runtime_instrument_id(uid(4)).unwrap();
    let listing = old.instrument_listings(uid(4)).next().unwrap().id;
    let line = old.runtime_listing_id(listing).unwrap();
    let mut later = clock(1);
    later.effective_at += chrono::Duration::seconds(1);
    let update = Catalog::build(later, projection(32), &[ROUTE], Limits::default()).unwrap();
    store.install(update).unwrap();
    let current = store.current().unwrap();
    assert_eq!(current.version().publication, old.version().publication);
    assert!(current.instrument_by_runtime(handle).is_none());
    assert!(current.listing_by_runtime(line).is_none());
    assert!(old.instrument_by_runtime(handle).is_some());
    assert!(old.listing_by_runtime(line).is_some());
    let retired = std::sync::Arc::downgrade(&old);
    drop(old);
    assert!(retired.upgrade().is_none());
    let restart = CatalogStore::new(Limits::default(), vec![ROUTE]);
    restart
        .install(Catalog::build(later, projection(32), &[ROUTE], Limits::default()).unwrap())
        .unwrap();
    assert!(
        restart
            .current()
            .unwrap()
            .instrument_by_runtime(handle)
            .is_none()
    );
    assert!(
        store
            .install(Catalog::build(clock(0), projection(32), &[ROUTE], Limits::default()).unwrap())
            .is_err()
    );
    assert!(
        store
            .install(Catalog::build(clock(2), projection(32), &[ROUTE], Limits::default()).unwrap())
            .is_err()
    );
    assert_eq!(store.current().unwrap().generation(), current.generation());
    assert_eq!(store.freshness(Duration::ZERO), Freshness::TooOld);
}

#[test]
fn process_local_generation_survives_restart_without_reusing_identity() {
    let catalog = Catalog::build(clock(9), projection(30), &[ROUTE], Limits::default()).unwrap();
    if std::env::var_os("PARITY_RUNTIME_EPOCH_CHILD").is_some() {
        println!("RUNTIME_EPOCH {}", catalog.generation());
        return;
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "runtime::tests::process_local_generation_survives_restart_without_reusing_identity",
            "--nocapture",
        ])
        .env("PARITY_RUNTIME_EPOCH_CHILD", "1")
        .output()
        .unwrap();
    assert!(child.status.success());
    let text = String::from_utf8(child.stdout).unwrap();
    let epoch = Uuid::parse_str(
        text.lines()
            .find_map(|line| line.strip_prefix("RUNTIME_EPOCH "))
            .unwrap(),
    )
    .unwrap();
    assert_ne!(epoch, catalog.generation());
}

fn statistics(mut samples: Vec<f64>) -> Value {
    samples.sort_unstable_by(f64::total_cmp);
    let nth = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
    json!({"samples":samples.len(),"p50":nth(50),"p95":nth(95),"p99":nth(99),"max":samples.last()})
}

fn measure<T>(count: usize, mut call: impl FnMut(usize) -> T) -> Value {
    let mut samples = Vec::with_capacity(count);
    let all = Instant::now();
    for i in 0..count {
        let start = Instant::now();
        black_box(call(black_box(i)));
        samples.push(start.elapsed().as_secs_f64() * 1_000_000.0);
    }
    let elapsed = all.elapsed();
    let mut result = statistics(samples);
    result["ops_per_second"] = json!(count as f64 / elapsed.as_secs_f64());
    result
}

#[test]
#[ignore = "run the release-mode runtime workload"]
fn runtime_workload() {
    let n = std::env::var("PARITY_RUNTIME_BENCHMARK_ROWS")
        .unwrap_or_else(|_| "10000".into())
        .parse::<usize>()
        .unwrap();
    assert!([10_000, 100_000, 250_000].contains(&n));
    let generated = Instant::now();
    let input = projection(n);
    let projected_ms = generated.elapsed().as_secs_f64() * 1000.0;
    let listings = input.listings.len();
    let aliases = input.aliases.len();
    let setup = Instant::now();
    let store = CatalogStore::new(Limits::default(), vec![ROUTE]);
    store
        .install(Catalog::build(clock(1), input, &[ROUTE], Limits::default()).unwrap())
        .unwrap();
    let build_ms = setup.elapsed().as_secs_f64() * 1000.0;
    let pinned = store.current().unwrap();
    let probes = (0..30_000)
        .map(|i| {
            let key = (i * 1657 % (n / 20)) * 20 + 4;
            (
                uid(key as u128),
                format!("SYM{key:06}"),
                format!("token-{key:06}"),
            )
        })
        .collect::<Vec<_>>();
    let point = measure(probes.len(), |i| pinned.instrument(probes[i].0).unwrap().id);
    let slots: Vec<_> = probes
        .iter()
        .map(|probe| pinned.runtime_instrument_id(probe.0).unwrap())
        .collect();
    let dense = measure(slots.len(), |i| {
        pinned.instrument_by_runtime(slots[i]).unwrap().id
    });
    let symbol = measure(probes.len(), |i| {
        let Resolution::Found(t) = pinned.symbol(&probes[i].1, Some("EQ"), MarketFilter::default())
        else {
            panic!("expected exact symbol");
        };
        t.instrument.id
    });
    let provider = measure(probes.len(), |i| {
        let Resolution::Found(t) =
            pinned.provider_identifier(ROUTE, Scope::Segment(SEGMENT), &probes[i].2, None)
        else {
            panic!("expected exact provider mapping");
        };
        t.target.instrument.id
    });
    let search = measure(1200, |i| {
        let query = match i % 5 {
            0 => "Example Industries 7",
            1 => "synthetic equity 0001",
            2 => "SYM0000",
            3 => "coper",
            _ => "fixture-corporate-bond",
        };
        let page = pinned.search(request(query, 20)).unwrap();
        black_box(page.hits.first().map(|hit| hit.instrument.id));
        page.hits.len()
    });
    let start_barrier = Barrier::new(5);
    let switched = AtomicBool::new(false);
    let (
        replacement_ms,
        swap_ns,
        concurrent,
        observations,
        old_generation_bytes,
        new_generation_bytes,
    ) = std::thread::scope(|scope| {
        let mut readers = Vec::new();
        for thread in 0..4 {
            let (start_barrier, store, probes, switched) =
                (&start_barrier, &store, &probes, &switched);
            readers.push(scope.spawn(move || {
                let mut values = Vec::with_capacity(30_000);
                let mut operations = 0;
                let mut new_count = 0;
                start_barrier.wait();
                while !switched.load(Ordering::Acquire) || new_count < 10_000 {
                    let timings = operations % 256 == 0 && values.len() < 30_000;
                    let start = timings.then(Instant::now);
                    let handle = store.current().unwrap();
                    let generation = handle.version().publication;
                    let key = probes[(operations * 31 + thread) % probes.len()].0;
                    assert_eq!(handle.instrument(key).unwrap().id, key);
                    assert!(matches!(generation, 1 | 2));
                    new_count += usize::from(generation == 2);
                    operations += 1;
                    if let Some(start) = start {
                        values.push(start.elapsed().as_secs_f64() * 1_000_000.0);
                    }
                }
                (operations, values)
            }));
        }
        start_barrier.wait();
        let old_bytes = pinned.footprint().estimated_bytes();
        let start = Instant::now();
        let second = Catalog::build(clock(2), projection(n), &[ROUTE], Limits::default()).unwrap();
        let new_bytes = second.footprint().estimated_bytes();
        let (_, swap) = store.install(second).unwrap();
        let replacement_ms = start.elapsed().as_secs_f64() * 1000.0;
        switched.store(true, Ordering::Release);
        let mut all = Vec::new();
        let mut observations = 0;
        for reader in readers {
            let (count, read_samples) = reader.join().unwrap();
            observations += count;
            all.extend(read_samples);
        }
        (
            replacement_ms,
            swap.as_nanos() as u64,
            statistics(all),
            observations,
            old_bytes,
            new_bytes,
        )
    });
    assert_eq!(pinned.version().publication, 1);
    assert_eq!(store.current().unwrap().version().publication, 2);
    println!(
        "RUNTIME_BENCH {}",
        json!({"instruments":n,"listings":listings,"identifiers":aliases,
        "generate_ms":projected_ms,"build_ms":build_ms,"replacement_ms":replacement_ms,"swap_ns":swap_ns,
        "footprint":pinned.footprint(),"old_bytes":old_generation_bytes,"new_bytes":new_generation_bytes,
        "canonical_us":point,"dense_us":dense,"symbol_us":symbol,"provider_us":provider,
        "search_us":search,"concurrent_us":concurrent,"concurrent_observations":observations})
    );
}

#[test]
fn market_binding_rejects_ambiguous_and_expired_provider_keys() {
    use crate::market_data as md;

    let mut data = projection(24);
    let second_l = uid(1_150_000_000);
    data.listings.push(listing(uid(4), second_l));
    data.aliases.push(alias(
        uid(4),
        second_l,
        SYMBOL,
        "SYM000004".into(),
        Some("BE"),
    ));
    let expired = &mut data.listings[0];
    expired.status = Some("expired".into());
    let token = data
        .aliases
        .iter()
        .find(|alias| alias.namespace == TOKEN && alias.instrument == expired.instrument)
        .unwrap()
        .value
        .clone();
    let symbols = ProviderRoute {
        namespace: SYMBOL,
        ..ROUTE
    };
    let store = CatalogStore::new(Limits::default(), vec![ROUTE, symbols]);
    store
        .install(Catalog::build(clock(1), data, &[ROUTE, symbols], Limits::default()).unwrap())
        .unwrap();
    let auth = md::FeedAuthorization::synthetic(md::Source {
        provider: PROVIDER,
        dataset: uid(1_240_000_000),
        stream: 1,
    })
    .unwrap();
    let request = md::SubscribeRequest {
        token: "SYM000004",
        series: None,
        scope: Scope::Segment(SEGMENT),
        market: MarketFilter {
            venue: Some(VENUE),
            segment: Some(SEGMENT),
        },
    };
    let age = Duration::from_secs(60);
    assert_eq!(
        md::bind_catalog(&store, auth, symbols, request, age),
        Err(md::Fault::Ambiguous)
    );
    assert_eq!(
        md::bind_catalog(
            &store,
            auth,
            ROUTE,
            md::SubscribeRequest {
                token: &token,
                ..request
            },
            age
        ),
        Err(md::Fault::Expired)
    );
}

#[test]
#[ignore = "release-mode catalog replacement during active market-data application"]
fn market_catalog_workload() {
    use crate::market_data as md;
    fn sample_phase(phase: &str) {
        println!("CATALOG_PHASE {phase}");
        std::thread::sleep(Duration::from_millis(150));
    }
    let n = std::env::var("PARITY_MARKET_CATALOG_ROWS")
        .unwrap_or_else(|_| "250000".into())
        .parse::<usize>()
        .unwrap();
    assert!([10_000, 100_000, 250_000].contains(&n));
    let store = CatalogStore::new(Limits::default(), vec![ROUTE]);
    let started = Instant::now();
    store
        .install(Catalog::build(clock(1), projection(n), &[ROUTE], Limits::default()).unwrap())
        .unwrap();
    let initial_ms = started.elapsed().as_secs_f64() * 1000.0;
    let pinned = store.current().unwrap();
    let generation = pinned.generation();
    let catalog_bytes = pinned.footprint().estimated_bytes();
    sample_phase("catalog-only");
    let auth = md::FeedAuthorization::synthetic(md::Source {
        provider: PROVIDER,
        dataset: uid(1_240_000_000),
        stream: 1,
    })
    .unwrap();
    let linked = md::SubscribeRequest {
        token: "token-000004",
        series: None,
        scope: Scope::Segment(SEGMENT),
        market: MarketFilter::default(),
    };
    let horizon = Duration::from_secs(120);
    let (binding, deadline) = md::bind_catalog(&store, auth, ROUTE, linked, horizon).unwrap();
    let lookup = measure(25_000, |_| {
        md::bind_catalog(&store, auth, ROUTE, linked, horizon)
            .unwrap()
            .0
            .instrument
    });
    let missing = md::SubscribeRequest {
        token: "unknown",
        ..linked
    };
    assert_eq!(
        md::bind_catalog(&store, auth, ROUTE, missing, horizon),
        Err(md::Fault::UnknownIdentifier)
    );
    let now = Instant::now();
    let caps = md::Capabilities {
        sequences: md::SequenceMode::Stream,
        depth: md::DepthMode::None,
        trades: true,
        snapshot_recovery: true,
    };
    let mut engine = md::Engine::new(
        auth,
        generation,
        1,
        deadline,
        caps,
        md::Policy::default(),
        now,
    )
    .unwrap();
    let mut handles = Vec::with_capacity(n);
    for i in 0..n {
        let synthetic = if i == 0 {
            binding
        } else {
            md::Binding {
                instrument: uid((i + 1 + n) as u128),
                listing: None,
                ..binding
            }
        };
        handles.push(
            engine
                .subscribe(engine.connection(), synthetic, now)
                .unwrap(),
        );
    }
    let reader = engine.reader();
    let key = handles[0];
    let state = *black_box(&engine.footprint());
    sample_phase("catalog-with-market");
    let started = Barrier::new(2);
    let installed = AtomicBool::new(false);
    let timestamp = Utc::now();
    println!("CATALOG_PHASE build-and-swap");
    let (updates, sample, replacement_ms, swap_us) = std::thread::scope(|threads| {
        let consumer = threads.spawn(|| {
            let mut events = 0;
            let mut samples = Vec::new();
            started.wait();
            let mut sink = md::NoConsumer;
            while !installed.load(Ordering::Acquire) || events < 1_000 {
                let start = Instant::now();
                let hot_slot = (events * 311) % ((n / 100).max(1));
                let event = md::Event {
                    subscription: handles[hot_slot],
                    sequence: Some(events as u64 + 1),
                    trading_date: timestamp.date_naive(),
                    times: md::Times {
                        exchange: None,
                        provider: None,
                        received_utc: timestamp,
                        received: start,
                        normalized: start,
                    },
                    observation: md::Observation::LastPrice(100),
                };
                engine.apply(event, &mut sink).unwrap();
                if events % 256 == 0 && samples.len() < 50_000 {
                    samples.push(start.elapsed().as_secs_f64() * 1_000_000.0);
                }
                events += 1;
            }
            assert_eq!(
                engine.verify_catalog(store.current().unwrap().generation()),
                Err(md::Fault::StaleCatalog)
            );
            assert_eq!(
                reader.quote(key, Instant::now()).unwrap().freshness,
                md::Freshness::Stale
            );
            (events, statistics(samples))
        });
        started.wait();
        let start = Instant::now();
        let mut next = projection(n);
        let alias = next
            .aliases
            .iter_mut()
            .find(|alias| alias.namespace == TOKEN && alias.value == "token-000004")
            .unwrap();
        alias.value = "token-000004-current".into();
        let candidate = Catalog::build(clock(2), next, &[ROUTE], Limits::default()).unwrap();
        let (_, swap) = store.install(candidate).unwrap();
        let replacement_ms = start.elapsed().as_secs_f64() * 1000.0;
        installed.store(true, Ordering::Release);
        let (updates, sample) = consumer.join().unwrap();
        (
            updates,
            sample,
            replacement_ms,
            swap.as_secs_f64() * 1_000_000.0,
        )
    });
    assert_eq!(
        md::bind_catalog(&store, auth, ROUTE, linked, horizon),
        Err(md::Fault::UnknownIdentifier)
    );
    let (current, _) = md::bind_catalog(
        &store,
        auth,
        ROUTE,
        md::SubscribeRequest {
            token: "token-000004-current",
            ..linked
        },
        horizon,
    )
    .unwrap();
    assert_eq!(current.instrument, binding.instrument);
    assert_ne!(current.catalog_generation, generation);
    sample_phase("old-pinned");
    let previous = std::sync::Arc::downgrade(&pinned);
    drop(pinned);
    assert!(
        previous.upgrade().is_none(),
        "market processing retained the catalog"
    );
    sample_phase("old-released");
    println!(
        "MARKET_CATALOG {}",
        json!({"instruments":n,"initial_ms":initial_ms,"catalog_estimated_bytes":catalog_bytes,
        "old_retained_estimated_bytes":catalog_bytes,"both_catalogs_estimated_bytes":2*catalog_bytes,
        "state":state,"replacement_ms":replacement_ms,"swap_us":swap_us,"updates":updates,
        "direct_apply_us":sample,"steady_single_token_resolution_us":lookup})
    );
}

#[test]
#[ignore = "release-mode replacement of 250,000 catalog instruments during candle updates"]
fn candle_catalog_workload() {
    use crate::{analytics as ca, market_data as md};

    let store = CatalogStore::new(Limits::default(), vec![ROUTE]);
    store
        .install(
            Catalog::build(clock(1), projection(250_000), &[ROUTE], Limits::default()).unwrap(),
        )
        .unwrap();
    let pinned = store.current().unwrap();
    let prior = std::sync::Arc::downgrade(&pinned);
    let authorization = md::FeedAuthorization::synthetic(md::Source {
        provider: PROVIDER,
        dataset: uid(201),
        stream: 1,
    })
    .unwrap();
    let request = md::SubscribeRequest {
        token: "token-000004",
        series: None,
        scope: Scope::Segment(SEGMENT),
        market: MarketFilter::default(),
    };
    let (binding, _) = md::bind_catalog(
        &store,
        authorization,
        ROUTE,
        request,
        Duration::from_secs(120),
    )
    .unwrap();
    let at = pinned.version().effective_at;
    let trading_date = at.date_naive();
    let session = ca::Session {
        id: 1,
        volume_session: 1,
        date: trading_date,
        kind: ca::SessionKind::Regular,
        open: at,
        close: at + chrono::TimeDelta::hours(1),
    };
    let mut engine = ca::Analytics::new(ca::Limits {
        series: 1,
        ..ca::Limits::default()
    })
    .unwrap();
    let frame = ca::Timeframe::Seconds(5);
    let key = engine
        .register(ca::SeriesConfig {
            binding,
            connection: uid(16),
            calendar: std::sync::Arc::new(
                ca::Calendar::new(
                    uid(195),
                    1,
                    "Etc/UTC",
                    trading_date,
                    trading_date,
                    &[session],
                )
                .unwrap(),
            ),
            session_kind: ca::SessionKind::Regular,
            specification: uid(194),
            method: ca::Method::Trades,
            clock: ca::Clock::Exchange,
            complete_trades: true,
            minimum_seconds: 1,
            frames: vec![frame, ca::Timeframe::Daily],
        })
        .unwrap();
    engine.coverage(key, at).unwrap();
    let reader = engine.reader();
    let started = Barrier::new(2);
    let installed = AtomicBool::new(false);
    let (updates, timing, build_ms, swap_us) = std::thread::scope(|threads| {
        let feed = threads.spawn(|| {
            let mut updates = 0;
            let mut samples = Vec::new();
            started.wait();
            while !installed.load(Ordering::Acquire) || updates < 1000 {
                let received = Instant::now();
                let times = md::Times {
                    exchange: Some(at),
                    provider: None,
                    received_utc: at,
                    received,
                    normalized: received,
                };
                engine
                    .apply(
                        key,
                        binding,
                        ca::Input {
                            id: ca::EventId {
                                connection: uid(16),
                                number: updates,
                            },
                            times,
                            trading_date,
                            value: ca::Value::Trade {
                                price: 100,
                                quantity: 1,
                            },
                        },
                    )
                    .unwrap();
                if updates % 256 == 0 && samples.len() < 50_000 {
                    samples.push(received.elapsed().as_secs_f64() * 1_000_000.0);
                }
                updates += 1;
            }
            (updates, statistics(samples))
        });
        started.wait();
        let mark = Instant::now();
        let mut next = projection(250_000);
        let assignment = next
            .aliases
            .iter_mut()
            .find(|row| row.namespace == TOKEN && row.value == "token-000004")
            .unwrap();
        assignment.instrument = uid(5);
        assignment.listing = Some(uid(1_100_000_005));
        let (_, swap) = store
            .install(Catalog::build(clock(2), next, &[ROUTE], Limits::default()).unwrap())
            .unwrap();
        installed.store(true, Ordering::Release);
        let elapsed = mark.elapsed().as_secs_f64() * 1000.0;
        let (updates, timing) = feed.join().unwrap();
        (updates, timing, elapsed, swap.as_secs_f64() * 1_000_000.0)
    });
    let (replacement, _) = md::bind_catalog(
        &store,
        authorization,
        ROUTE,
        request,
        Duration::from_secs(120),
    )
    .unwrap();
    let gap = ca::Gap {
        from: at,
        until: at + chrono::TimeDelta::seconds(1),
        kind: ca::GapKind::Disconnected,
    };
    assert_eq!(
        engine.reconnect(key, replacement, uid(17), gap),
        Err(ca::Error::InvalidScope)
    );
    engine.gap(key, gap).unwrap();
    let (identity, candle, stale) = reader.latest(key, frame).unwrap().unwrap();
    assert_eq!(identity.instrument, uid(4));
    assert_eq!(candle.observations, updates);
    assert!(stale);
    drop(pinned);
    assert!(prior.upgrade().is_none());
    println!(
        "CANDLE_CATALOG {}",
        json!({"catalog":250_000,"active":1,"timeframes":2,"updates":updates,
        "build_and_install_ms":build_ms,"swap_us":swap_us,"update_us":timing,"old_reclaimed":true})
    );
}
