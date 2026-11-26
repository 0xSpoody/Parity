# Phase 1G runtime instrument catalog

Parity now builds one immutable Rust projection of the committed PostgreSQL catalog. It resolves permanent UUIDs, listings, scoped identifiers, fund codes and provider mappings, supplies discovery search and current derivative terms, and swaps validated generations atomically. The supervised release rehearsal used isolated synthetic cash equity, mutual fund and listed-commodity sources. Native publication continues to require approved source rights, authoritative formats and verified crosswalks.

## Ownership and consistency

PostgreSQL remains authoritative for permanent identities, source evidence, effective history, recorded history and publication order. There was no runtime cache or search implementation before this phase. The new `parity_db::runtime` module reuses the existing publication version, canonical and listing UUIDs, temporal ranges, fund-code variants, listing terms, provider availability and derivative detail. Migration `0014_runtime_capability_projection.sql` adds one restricted read function so the application role can validate capability ownership. The function leaves source evidence, dataset permissions, artifact locations and ingestion state in their existing restricted tables. It adds no tables. The one new direct dependency is `arc-swap` 1.9.5. [ArcSwap documentation](https://docs.rs/arc-swap/1.9.5/arc_swap/)

A refresh runs under one asynchronous writer slot per store. It reads the publication version, effective instant and all projected relations in one PostgreSQL `REPEATABLE READ READ ONLY` transaction. It selects the current recorded view at that effective instant, commits the read, then constructs and validates indexes on a blocking worker. It checks parents, scopes, alias uniqueness, instrument/listing ownership and provider capability ownership. Row, text and search-index limits do not allow a partial install. The store atomically swaps the complete generation and keeps the previous one alive for any reader that holds it.

Default limits are 300,000 instruments and derivative facts, 450,000 listings, 1.5 million rows per identifier-related relation, five million search entries and 192 MiB of text. The loader checks projected text while streaming SQL rows. The builder also bounds interned text and limits the namespace and capability registries to 4,096 rows each and configured provider routes to 256. These are bounds on a single candidate. Existing pinned generations consume separate memory.

`CatalogStore::current()` returns the last complete generation for discovery and diagnostic reads. `CatalogStore::acquire_fresh(max_age)` also checks the last refresh result, the requested age and the first known effective boundary. Boundaries include future starts and ends of projected histories, contract last-trade instants and exchange-local expiry days. A refresh after a boundary can change operative terms at the same publication version. A load, build, validation or cancellation failure preserves the prior generation and exposes stale status. A disconnected worker retries against a new read-only connection. Lower publication versions and backwards effective timestamps cannot overwrite an installed generation. One store serves one database lineage and a fixed set of explicitly configured provider routes. A restored or independently seeded database requires an operator to establish the intended lineage before creating a new store.

Install uses `ArcSwap` rather than a read lock around the live projection. Each reader holds an `Arc<Catalog>` and serves a group of lookups from that generation. An interrupted DB read drops its read-only transaction. If a caller cancels after the blocking build begins, that build retains the writer slot until it finishes and its result cannot install. The failure mark is conditional on the observed prior state, so a delayed cancellation cannot label a newer snapshot stale. The runtime has no daemon or PostgreSQL listener. The host should poll the durable version, refresh on notification hints, schedule same-version time-boundary refreshes and reconcile after reconnect. Keep a bounded refresh timeout and periodically rebuild even at unchanged versions to pick up authorized registry maintenance.

## Identity, exact resolution and search

Permanent UUIDs are the durable identity and integration keys. Each runtime handle contains a generation UUID and a dense `u32` slot into a contiguous instrument or listing array. A handle remains valid in its pinned generation after replacement. The current generation rejects handles from an earlier refresh or process. Expired instruments can still be inspected by their permanent ID. An expired derivative returns `Expired` when a current alias points to it, and aliases absent from the projection can be queried historically in PostgreSQL. Historical identifier lookups must bind namespace, scope, value, effective time and recorded time, with series as a qualifier where applicable.

| Read path | Representation and behavior |
| --- | --- |
| Permanent instrument and listing UUID | Hash maps into contiguous arrays. Runtime handles bypass the hash lookup inside their generation. |
| ISIN, scoped identifier and symbol | Sorted slices keyed by namespace, scope, value and series. A secondary symbol index supports venue and segment filters. Resolution preserves case, leading zeroes and the exact value. Omitting qualifiers can yield `Ambiguous`. |
| AMFI code | Sorted authority/code/variant entries linked to a fund unit. Multiple economic unit matches require an explicit payout, growth or reinvestment variant. |
| Operative derivative chain | Active, unexpired contracts with current specs indexed by exact underlying and operative expiry, strike and option right. Filtered chain, expiry and strike reads are paged by bounded iterators and use amendments on the effective axis. An option on futures is indexed against the actual future. |
| Text discovery | Interned UTF-8 display, symbol and descriptive terms. Sorted prefix entries include asset class and venue/segment filters via the canonical instrument and associated listing. |

Search normalizes Unicode case and whitespace into separate discovery keys. It ranks exact identifiers, identifier prefixes, exact descriptive names, descriptive prefixes and then one-edit suggestions. A suggestion search runs only when no eligible prefix or exact match survived. Its bounded leading-character scan deliberately sacrifices typo recall. Whole names and up to 24 constituent words cover instrument, issuer and scheme names, categories, registered commodity product keys, symbols and aliases. Equal scores are sorted by permanent instrument identity. Results deduplicate by instrument and preserve a matching listing when known. Queries have a 128-byte limit, result pages have a 100-hit limit, and prefix and typo candidate scans cap at 12,000 and 2,000 entries respectively. The result exposes candidate truncation. An opaque in-process cursor binds the normalized query, filters and generation. Acquire a new cursor after refresh. Search hits are discovery results. Adapter code must resolve an exact registered namespace to obtain a mapping. PostgreSQL `pg_trgm` remains a plausible later option for broader fuzzy recall or catalogs larger than the runtime memory envelope. Its round trips and index maintenance are unnecessary for this measured prefix workload.

## Provider mapping, readiness and Phase 2 API

The host configures a `ProviderRoute { provider, namespace, capability, purpose }` for each supported path. `ProviderPurpose::MarketData` and `ProviderPurpose::Execution` are separate registrations. The refresh validates namespace and capability ownership and never infers a routing role from an alias string. `provider_identifier` resolves an incoming exact scoped identifier. `provider_mapping` resolves an outgoing alias from the canonical instrument and optional listing, capability and scope. A successful mapping carries the effective validity intersection and canonical target. Availability is checked at the target granularity. An unlisted or instrument-level capability does not establish listing-specific support. Unknown capability is unresolved, explicit unavailability is unsupported, and multiple exact candidates are ambiguous. This is a reference adapter interface. The operation, entitlement, licensing and jurisdiction checks remain independent.

`Catalog::readiness` reports identity presence, active or other lifecycle status, expiry, completeness of available financial specifications and `Authorization::Unchecked`. A complete specification requires current terms including tick and quantity increments. Commodity denomination, delivery, expiry and option devolvement references remain accessible as exact, structured data. An incomplete, expired or suspended contract may still have a canonical identity and searchable record. Presence, provider mapping and eligibility are distinct.

Phase 2 consumers should use `CatalogStore::refresh` with an app-role connection, `acquire_fresh` for each reference-sensitive request or bounded processing batch, and `runtime_instrument_id`/`runtime_listing_id` only while pinning the corresponding `Arc<Catalog>`. Re-resolve UUIDs or provider keys when acquiring a new generation. Store permanent UUIDs in durable observations or future messages, along with independently recorded provenance and time. A market-data adapter can resolve a scoped provider token, reject ambiguity or expiry and hand the event to an independently authorized stream processor. An execution adapter must require fresh exact mapping, listing and specification checks plus separately approved entitlement and operation eligibility. This phase exposes an in-process Rust API and leaves public HTTP, feeds and execution separate.

## Supervised reference release

1. Verify the supplier, collection, retention and internal-use grants, approved target, native file revision and checksum. Review the exact authorized format and identity crosswalk. Resolve conflicting records or quarantine the affected release.
2. Run the adapter's database-free validation and compare its checksum, eligible rows and findings with the proposed release. Obtain explicit approval for the small supervised scope.
3. Publish through the guarded database transaction. Verify the artifact receipt, accepted counts, active checkpoint and catalog version with operator access. Confirm historical facts remain reproducible. Publication failure leaves the previous checkpoint visible and retries use the same approved bytes.
4. Refresh a runtime store through an app-role connection and confirm the durable publication version, effective timestamp, sampling of canonical and scoped keys and current terms. Check any scheduled transition separately. Existing readers may complete using their pinned generation.
5. On failed refresh retain the prior complete generation for discovery, fail freshness checks and reconcile the cause with the operator. Reconnect and rebuild from the committed head. Reverse an incorrect committed release through an approved, evidenced correction or superseding publication. A runtime rollback cannot change the authority or re-enable execution against old mappings.

`./scripts/test-db.ps1 -Offline` rehearses the release using authorized synthetic grants and a disposable loopback database. It proves file checksum agreement, unauthorized publication denial, version advancement, one-snapshot reads, preservation of historical tokens, exact tick amendments, refresh after a scheduled change and recovery after cancellation and disconnect. [Database publication protocol](PUBLICATION.md) · [Current source gates](PHASE_1F.md#remaining-risks-and-phase-1g)

<!-- runtime performance results -->
## Performance

Measured on Windows with an AMD Ryzen 7 8845HS, 16 logical CPUs, 15.3 GiB RAM, Rust and Cargo 1.99.1, and PostgreSQL 18.6 for database runs. All timed binaries were optimized release builds. The in-process fixture mixes equities, funds, bonds, benchmarks, commodity and currency references, and futures and options, with about one-quarter derivatives. An independent synthetic PostgreSQL seed also exercises the real typed SQL projection. The database uses an isolated SCRAM loopback server and default durability settings.

```powershell
$env:PARITY_RUNTIME_BENCHMARK_ROWS = '250000'
cargo test --locked --offline --release --lib runtime::tests::runtime_workload -- --ignored --nocapture
./scripts/test-db.ps1 -Offline -RuntimeDatabaseRows 10000
```

### Construction, replacement and memory

| Instruments | Listings | Alias rows | Derivatives | Generate projection ms | Build ms | Replacement under readers ms | Pointer swap µs | Peak process MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 7,997 | 15,994 | 2,500 | 8.5 | 62.1 | 99.6 | 0.8 | 35.6 |
| 100,000 | 79,997 | 159,994 | 25,000 | 124.3 | 930.3 | 1251.7 | 1.3 | 258.3 |
| 250,000 | 199,997 | 399,994 | 62,500 | 270.9 | 2501.6 | 4353.2 | 0.8 | 682.7 |

Initial build includes validation, arrays and indexes. Replacement includes creating and building the candidate while four threads repeatedly acquire a generation and do a point lookup. One test reader pins the previous generation throughout replacement. Pointer swap excludes retiring the old allocation. Peak process working set includes input objects, indices, both generations and the test threads. The test confirms that the old generation remains accessible while pinned and can be reclaimed after release.

| Instruments | Instruments and listings MiB | Identifier rows MiB | Interned strings MiB | Lookup indexes MiB | Search index MiB | Chain index MiB | Derivative and other terms MiB | One generation MiB | Two pinned generations MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 1.56 | 1.59 | 1.61 | 0.70 | 2.82 | 0.02 | 2.01 | 10.30 | 20.60 |
| 100,000 | 15.56 | 15.87 | 15.81 | 6.01 | 28.23 | 0.12 | 25.76 | 107.36 | 214.72 |
| 250,000 | 38.91 | 39.67 | 39.47 | 17.07 | 70.57 | 0.25 | 56.89 | 262.83 | 525.66 |

The Rust instrument and listing headers occupy 112 and 64 bytes, respectively. The footprint estimates use record and collection capacities. The estimate omits allocator fragmentation and dynamic exact-decimal limbs. The measured peak is the sampled Windows working set for the entire benchmark process. A slow reader can retain each pinned generation independently. Allow overlapping-generation headroom, bound handle lifetime for future service consumers, and monitor version lag and RSS.

### Local lookup latency and throughput

Cells show P50 / P95 / P99 / maximum in microseconds. Each exact lookup has 30,000 pre-generated probes. Search runs 1,200 requests with up to 20 results across names, prefixes, one-edit suggestions and product terms. Chain filters select underlying, expiry and call right and return up to 64 contracts in 3,000 requests. The concurrent path includes generation acquisition and point lookup. It samples every 256th operation during four-thread rebuilding and shortly after the replacement. Local timings exclude serialization, PostgreSQL and network service latency. The timer can record sub-resolution lookups as zero.

| Local operation | 10,000 | 100,000 | 250,000 |
| --- | ---: | ---: | ---: |
| Canonical UUID | 0.1 / 0.2 / 0.4 / 265.4 | 0.1 / 0.5 / 0.7 / 75.8 | 0.2 / 0.4 / 0.6 / 37.5 |
| Dense runtime ID | 0.0 / 0.1 / 0.1 / 0.6 | 0.0 / 0.2 / 0.3 / 92.4 | 0.0 / 0.2 / 0.2 / 10.5 |
| Provider mapping | 0.7 / 1.5 / 3.0 / 171.4 | 3.2 / 5.4 / 8.7 / 1119.7 | 3.1 / 4.0 / 8.1 / 311.6 |
| Exact symbol and series | 0.4 / 0.9 / 2.2 / 54.6 | 1.9 / 2.7 / 4.1 / 349.7 | 2.6 / 4.1 / 6.2 / 77.7 |
| Search | 7.3 / 235.3 / 260.2 / 560.7 | 18.3 / 1283.6 / 1398.7 / 2092.3 | 23.2 / 1986.7 / 2290.5 / 6805.8 |
| Filtered chain | 0.3 / 0.3 / 0.3 / 15.8 | 1.0 / 1.6 / 1.9 / 249.8 | 2.8 / 4.0 / 4.6 / 89.6 |
| Concurrent acquire and UUID lookup | 0.2 / 0.3 / 0.3 / 52.9 | 0.2 / 0.3 / 0.5 / 191.0 | 0.3 / 0.5 / 0.7 / 71.1 |

| Local throughput | 10,000 ops/s | 100,000 ops/s | 250,000 ops/s |
| --- | ---: | ---: | ---: |
| Canonical UUID | 6,833,090 | 4,329,879 | 3,178,235 |
| Dense runtime ID | 11,230,907 | 7,978,511 | 9,847,043 |
| Provider mapping | 1,112,392 | 272,778 | 294,790 |
| Exact symbol and series | 1,760,450 | 514,593 | 353,175 |
| Search | 18,195 | 2,843 | 1,496 |
| Filtered chain | 2,998,201 | 792,079 | 317,982 |

Concurrent readers performed 2,353,160 / 22,315,231 / 57,190,333 lookups across the three workloads. Tail samples numbered 9,194 / 87,171 / 120,000. Filtered chains returned 21 / 64 / 64 contracts. They avoid a full-catalog scan.

The measured canonical, symbol, search and bounded chain workloads met their proposed targets. Provider P99 exceeded 5 µs at 100,000 and 250,000 instruments. The provider path adds availability lookup and ownership checks to the sorted alias match. Its larger alias and capability working set and extra binary probes are likely contributors. This run did not isolate their individual costs. A dedicated provider hash index would trade memory and rebuild pressure for fewer comparisons. Reconsider it after measuring live provider key cardinality and access locality. No custom hash, allocator or spin-based synchronization was added.

### PostgreSQL projection

Read time includes repeatable-read setup, effective-boundary scan, typed SQL decoding and read transaction commit over loopback. Build time includes validation and index construction after the transaction. The seed duration measures a synthetic canonical write using existing constraints and is excluded from refresh timings. Initial read and same-version reread are separate observations.

| Seed instruments | Projected instruments | Aliases | Fixture seed s | Initial read ms | Initial build ms | Reread ms | Rebuild ms | Swap µs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 10,012 | 20,003 | 7.40 | 187.4 | 67.7 | 126.5 | 87.6 | 1.0 |
| 100,000 | 100,012 | 200,003 | 107.71 | 3499.1 | 1129.9 | 1802.7 | 1412.9 | 1.4 |
| 250,000 | 250,012 | 500,003 | 280.64 | 7675.9 | 3523.5 | 3772.5 | 3024.7 | 2.0 |

PostgreSQL server-only plans and service-level request latency were outside this runtime benchmark. The in-process timing probes do not measure SQL time, and the catalog read phase is measured at the SQLx client boundary. No native publication or earlier Phase 1D-P stress matrix was rerun. Heap allocation count was not sampled. Exact point and chain APIs borrow the generation's arrays, and search allocates bounded candidate and result storage.

## Verification

Formatting, Clippy with warnings denied, locked offline debug and release builds, and all ordinary Cargo tests passed. PostgreSQL passed 166 labeled checks, including all 159 earlier checks. Fresh and populated upgrade paths verified the 14 migrations and the least-privilege capability projection. Runtime unit tests covered deterministic exact and fuzzy resolution, search bounds, generation transitions and an independent child process. The supervised workflow verified corporate and fund identity, current precision, scheduled amendments at an unchanged version, stale retention, authorization, disconnection and cancellation. All 13 original migrations and 50 original source artifacts matched their pre-work SHA-256 hashes.

<!-- end runtime performance results -->

## Operating limits and Phase 2 readiness

The catalog lowers dependence on per-request database lookups. It still relies on timely durable publication and a successful projection refresh. Phase 1D-P's new unchanged full derivative snapshot held the database writer lock for 504 seconds. Phase 1F's 100-contract amendment took 157 ms and held the writer lock for 143 ms. Its scheduled database reader P99 was 16.94 ms, with only nine reads dispatched during the publishing future. These are database workloads with a distinct timing boundary. [Phase 1D-P results](PHASE_1D_P.md) · [Phase 1F results](PHASE_1F.md#performance)

The recommended Phase 2 scope is an isolated market-data integration pilot using synthetic or authorized feeds and a size and freshness budget. Establish an authorized small native reference publication and verify venue/provider mappings before connecting any live path. NSE currency, COM and rates masters, approved spread semantics, the MCX member master and source rights remain open. BSE and NCDEX still require representative authorized files. Government-debt completeness and warrant/IDR publication are unresolved from earlier phases. Production capacity, entitlement behavior and live operation eligibility require their own verification.
