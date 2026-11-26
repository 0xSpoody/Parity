# Phase 1D offline reference ingestion

Parity audits five native NSE layouts and publishes a separate synthetic reference format to isolated PostgreSQL test databases. The native audit reports shape, checksums, counts and sampled line numbers. The source files remain in the local ignored data directory. No real NSE index, derivative or constituent facts were published.

## Native findings

The NSE MII rollout and its segment-specific report notice distinguish the NSE file from the combined exchange report. The supplied NSE contract specifications PDF confirms the four product labels and option rights. The human-facing specification describes trade dates. The machine file represents expiry fields as integers. The audit checks the raw representation without assuming an epoch or units for prices or ticks. [MII rollout](https://nsearchives.nseindia.com/content/circulars/MSD60315.pdf) · [NSE and combined reports](https://nsearchives.nseindia.com/content/circulars/FAOP73629.pdf) · [NSE contract specifications](https://betanseapi.nseindia.com/static/products-services/equity-derivatives-contract-specifications)

| Input | Observed result |
| --- | --- |
| `NSE_FO_contract_23112026.csv` | 150 columns and 123,615 rows. 36,020 deletion-marked rows. The other 87,595 rows comprise 18 index futures, 669 stock futures, 12,882 index options and 74,026 stock options. |
| `fo_mktlots.csv` | 225 physical data rows, including a repeated section header on line 8. There are 224 symbol records, 14 expiry-month columns, 683 positive lot cells and 2,453 unspecified cells. |
| `qtyfreeze.csv` | 224 unique symbols with positive integer freezes. Coverage matches the lot file. |
| `ind_close_all_23112026.csv` | 169 distinct index labels dated 23 November 2026. The profile checks label and date. It ignores closing levels, valuations and volume. |
| Constituent CSVs | Nine files and seven distinct hashes. Nifty 50 and Financial Services each have a byte-identical second copy. The distinct files contain 50, 50, 14, 20, 25, 150 and 501 rows. Nifty 500 has a dummy row with an invalid ISIN at line 150. Its source series counts include two BE, three RR and 496 EQ. |

- Contract tokens are unique within this snapshot. Non-deleted rows have 242 distinct source symbols and 242 native underlying tokens, paired one-to-one in the file. The lot and freeze files each lack 18 of those symbols. Symbol overlap does not establish point-in-time alignment. [NSE lot and freeze reports](https://nsearchives.nseindia.com/content/circulars/FAOP65435.pdf)
- The non-deleted rows lack original expiry, multiplier, settlement method, currency, ISIN and segment in the relevant MII fields. Normal-market status occurs 87,371 times as `2`, 224 times as `6`, and on the 36,020 deletion-marked rows as `0`. The audit counts these source values without assigning lifecycle states. Futures carry `XX` and `-1` for option type and strike. The machine file carries exercise style `E` even on futures.
- Constituent files supply company name, industry, symbol, series and ISIN. They omit weights, as-of timestamps and an authoritative index key. The November 2026 local methodology PDF covers broad-market, sectoral and other index families. Use verified methodology references and licensed, effective-dated weight inputs once available. [Nifty methodology catalog](https://www.niftyindices.com/resources/index-methodology) · [NSE Indices weight data](https://www.niftyindices.com/offerings/data-subscription)
- The contract file SHA-256 is `aa5c7753128dcf1d6586f4faa983d2bc651a57db8a62d5bf4a774fd96581f559`. The CLI emits every other artifact's SHA-256 and exact byte count. Gzip checksums cover the raw compressed bytes.

## Commands and format

```powershell
cargo build --release --locked --offline --bin parity-reference
.\target\release\parity-reference.exe audit --profile nse-fo-mii --file local-data/nse/derivatives/NSE_FO_contract_23112026.csv
.\target\release\parity-reference.exe check-fixture --file tests/fixtures/synthetic-reference.jsonl
.\scripts\test-db.ps1 -Offline
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 10000
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 100000
```

The other audit profiles are `nse-fo-lots`, `nse-fo-freeze`, `nse-index-names` and `nse-index-members`. The reader detects gzip by its signature and validates its footer. It enforces 128 MiB raw and 256 MiB decoded limits, 16 KiB CSV physical rows, and 32 KiB JSONL rows. The fixture validator stages unique normalized facts in memory and caps the input at 250,000 records. Audit findings give a count and up to ten sampled line positions each.

`publish-fixture --file <synthetic.jsonl> --archive <existing-local-directory>` uses `PARITY_REFERENCE_DATABASE_URL`. The publisher checks that the actual connection is loopback and that its database has an isolated test name. The test launcher bootstraps the fixture scope and grants, exercises publisher and reader accounts, and removes the test databases.

A JSONL file starts with a `parity-reference-fixture-v1` manifest containing the fixture marker, effective instant and revision. It accepts index definitions, member assertions and derivative facts. Equal normalized duplicates collapse. Conflicting duplicate keys, original identities and scoped aliases fail validation. An unresolved underlying or persisted identity conflict fails the batch and retains a rejection receipt. Explicit removals and terminal states close affected effective spans. Omission leaves prior facts in force. Exact artifact replay returns the original version. A correction names the current artifact SHA-256 and keeps its effective instant and source revision. Corrections affect supplied records. Backdated or omitted-fact reversals require reviewed evidence and reconciliation of intervening revisions.

## Identity and storage

- A benchmark has a permanent UUID scoped to an approved administrator and benchmark key. The instrument row retains its original display name. Category and methodology revisions use both time axes. Members resolve by verified ISIN or benchmark key and can carry an exact weight. Benchmarks need no listing.
- A contract keeps its segment, verified underlying UUID, original expiry, original option terms and series. The segment-scoped continuity key binds amendments to that original identity. Exchange tokens, provider tokens and symbols have separate namespaces. A continuation repeats the original terms while operative expiry, strike, lot, tick, freeze, exercise, settlement and lifecycle can change. A reused token requires explicit closure of the previous assignment.
- Migration `0010` adds the continuity key, historical quantity freeze and benchmark methodology revisions. It preserves existing UUIDs, facts and migration bytes. Legacy contracts can lack a continuity key or freeze. Linking a legacy identity to a continuity key requires reconciliation. A unique original contract tuple continues to protect legacy and new facts.
- `src/reference` separates compressed I/O, native audit, fixture validation, publication, history and query SQL. Parsing, hashing, archiving and evidence registration precede the publication lock. Distinct underlyings and contract claims resolve in batches of up to 2,000. The existing durable catalog protocol commits canonical facts, receipts and checkpoint together.
- Active chains use operative expiry and strike, listing terms and status, and the calendar's local date. They exclude rows missing current terms, a specification or quantity freeze. Historical expiry, provider IDs and constituents take effective and recorded instants. Execution eligibility has additional requirements and is outside this phase.

## Benchmark method

The release tests ran on Windows 11 with a Ryzen 7 8845HS, eight cores and 16 logical processors, 15.3 GiB of RAM, Rust 1.99.1, and PostgreSQL 18.6 on loopback with its default 128 MiB of shared buffers. Each workload uses a fresh SCRAM-authenticated cluster. One writer and one application reader share the benchmark process. The reader repeatedly queries an already populated chain during initial publication, with a 10 ms pause between requests. The steady-chain sample contains 50 client round trips after publication and `ANALYZE`.

Both workloads use 100 synthetic benchmark identities and one independently resolved equity. Each seeds 100 contracts before adding the 10,000 or 100,000 unique contract records. Each contract supplies three external assignments. The replay repeats the same bytes. The incremental revision changes 100 lots and adds no identities. The chain measurement targets one underlying. Most test underlyings concentrate their contracts in one operative expiry even though the full workload spans multiple dates. The tests preserve PostgreSQL constraints and the catalog commit boundary.

Parsing includes normalization, duplicate checks and byte hashing and archiving for fixture publication. Underlying resolution includes collecting distinct references and matching them in SQL. Total identity resolution also includes reconciling the original contract claims. The lock duration starts after reservation returns and ends after commit. Peak working set is the Windows benchmark process high-water mark and excludes PostgreSQL.

Five database-free release runs of the 40,897,807-byte MII file had a median in-process time of 608.3 ms and a median CLI time of 708.5 ms. The in-process throughput was 203,224 rows/s and the largest observed peak working set was 19.05 MiB. These measurements cover structural audit and raw byte hashing. Native publication still requires permissions, authoritative definitions and verified crosswalks.

### Synthetic release results

| Metric | 10,000 unique contracts | 100,000 unique contracts |
| --- | ---: | ---: |
| Input bytes, excluding seed | 5,516,001 | 55,835,360 |
| Parsing and validation | 139.3 ms | 1,245.7 ms |
| Parse throughput | 71,809 rows/s | 80,275 rows/s |
| Distinct underlying resolution | 1.5 ms | 14.9 ms |
| Total identity resolution | 142.1 ms | 2,074.1 ms |
| Initial publication | 14.37 s | 172.82 s |
| Initial writer lock | 14.04 s | 169.18 s |
| Peak working set | 30.48 MiB | 174.33 MiB |
| Concurrent chain P50 / P95 / P99 | 86.8 / 350.3 / 392.3 ms | 63.0 / 97.2 / 1,131.4 ms |
| Concurrent chain samples | 89 | 1,606 |
| Steady chain P50 / P95 / P99 | 23.5 / 33.0 / 52.4 ms | 284.3 / 363.9 / 371.1 ms |
| Exact replay elapsed / lock | 209.8 ms / 0.56 ms | 1,999.4 ms / 0.56 ms |
| 100-contract incremental elapsed / lock | 1.21 s / 1.18 s | 4.27 s / 4.23 s |
| Server unfiltered / filtered chain | 12.56 / 4.11 ms | 68.29 / 17.83 ms |

Neither measured input contained duplicate records. After the incremental revision, the database had 10,100 and 100,100 derivative identities respectively. There were 10,300 and 100,300 specification rows because each updated lot added two temporal slices. There were 30,300 and 300,300 derivative identifier assignments. The numbers include the 100 seed contracts in each database.

At 100,000 contracts the first unfiltered chain plan used a lifecycle index probe on the listing key alone. It took 5,582 ms on the server and hit about 2.04 million shared buffers. The correlated existence check used both the instrument and listing keys after the change. The repeat plan returned 1,090 rows in 68.3 ms. It still read 100,100 visible specification rows before the hash join, so the unfiltered chain remains sensitive to catalog size. The filtered chain returned 665 rows in 17.8 ms. The scoped identifier query used the assignment GiST exclusion index and the constituent query used its bitemporal exclusion index. Their server times were 2.88 and 0.213 ms respectively. These plans are individual `EXPLAIN (ANALYZE, BUFFERS)` executions, measured separately from client percentiles.

## Verification

The isolated PostgreSQL run passed 132 labeled checks, including the previous 127. It verified fresh and populated migration paths, the fixture CLI, all four derivative types, bitemporal specification and membership changes, underlying symbol changes, token reuse, correction, replay, concurrent publication and rollback. Parser tests covered gzip and malformed, ambiguous and incomplete input. Rust formatting, Clippy with warnings denied, offline tests and the release build passed.

## Limitations and next phase

- The native audit recognizes the supplied layouts. A live integration would need authorized, effective-dated source revisions and authoritative definitions of time units, precision, statuses, identity continuity and corporate-action links. The 18-symbol coverage gap remains open.
- The fixture wrapper has one configured synthetic administrator, segment and test currency. The catalog supports multiple currencies, calendars, scopes and administrators. Add a versioned multi-artifact interpretation manifest when an authorized adapter needs independently licensed inputs or settlement profiles in one atomic batch.
- Fixture staging memory scales with unique normalized facts. The 100,000-contract snapshot held the writer lock for 169 seconds, which can exceed competing writers' lock-wait budgets. Agree on a lock and reader-latency budget with authorized workload evidence before scheduling routine full snapshots. Keep atomicity where readers require a single catalog version.
- The next phase should be an authorized, supervised pilot with verified underlying and continuity crosswalks, an initial snapshot and a point-in-time amendment or token reuse event. Confirm approved uses and coverage before enabling real publication. Phase 1C cash-equity gates still apply, and BSE remains gated on representative authorized files. [NSE data policy](https://betanseapi.nseindia.com/static/market-data/nse-data-policy)
