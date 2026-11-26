# Phase 1F listed derivatives

Parity extended its reference catalog for listed commodity, commodity-index, currency and government-security derivatives. The synthetic writer uses the existing contract, listing, temporal history and atomic publication machinery. Four local MCX public listing exports passed the format audit, with contract-key ambiguities reported for review. Neither an NSE market master for these new segments nor an MCX member master was present. Native publication and execution remain outside the verified scope.

| Product | Canonical model | Native layout verified | Synthetic publication | Authorized native publication | Execution readiness |
| --- | --- | --- | --- | --- | --- |
| MCX commodity futures | Venue product family, commodity reference and independent denominations | Public FUTCOM listing | Gold, Gold Mini, Gold Ten, Gold Guinea, Gold Petal, Crude Oil and Mini | Pending grants, crosswalk and master | Unverified |
| MCX commodity options | Exact underlying future and exercise outcome | Public OPTFUT listing | Option economically linked to the specific future | Pending master leg/underlier IDs and inconsistent observations | Unverified |
| MCX index futures and options | Benchmark instrument and scoped product | Public FUTIDX and headerless OPTIDX listing | Cash-settled index future and European option | Pending master and benchmark crosswalk | Unverified |
| NSE commodity futures and options | Commodity reference, venue product, delivery or cash terms, future underlying where supported | Specifications only | Commodity gold and electricity futures. Option-on-future path verified in the separate MCX scope | Pending COM master, terms and rights | Unverified |
| NSE INR and cross-currency futures and options | Directional pair with independent denomination, quotation and settlement currencies | Specifications only | JPY/INR quotation per 100, directional pair distinction and cross-currency option | Pending CD master and rights | Unverified |
| NSE G-Sec futures and options | Verified fixed-income underlier and price-per-par terms. A registered rates benchmark can underlie a future | Specifications and launch circulars only | Synthetic government future, option and separate benchmark future | Pending segment master and issue crosswalk | Unverified |
| NSE currency and rates spreads | Source-described combinations; canonical subtype deferred | Product descriptions only | Deferred without verified native leg fields and identifiers | Pending spread master and classification | Unverified |
| NCDEX and BSE | Same venue and product boundaries available for future verification | No authorized representative source | Deferred | Pending authorized files | Unverified |

## Local inventory and verification

Paths are relative to `local-data/`. MCX filenames suggest an export label of 25 November 2026 at 20:28, with no timestamp or timezone in the CSV. The four files have different SHA-256 hashes. Windows filename suffixes alone offer no product classification.

| Path | Scope and format | Bytes | Records | Observation keys | SHA-256 |
| --- | --- | ---: | ---: | ---: | --- |
| `mcx/masters/ContractAvailableForTrading_251120262028.csv` | MCX FUTCOM, UTF-8 CSV | 13,636 | 169 | 169 | `7fb8162e79374e8d030e5adff36abc2ea6860679b45ed70639d13498e221c76d` |
| `mcx/masters/ContractAvailableForTrading_251120262028 (1).csv` | MCX FUTIDX, UTF-8 CSV | 564 | 7 | 7 | `cc3812eb61a1e0d2834237c2febc108d6e72219f3cd4121bfd3b3017f9251802` |
| `mcx/masters/ContractAvailableForTrading_251120262028 (2).csv` | MCX OPTIDX, UTF-8 CSV (headerless) | 77,988 | 894 | 894 | `d2f221b48fd31bb897bddc0ae3c53b85f90aed5a87679ad5c4d58b61d39fb993` |
| `mcx/masters/ContractAvailableForTrading_251120262028 (4).csv` | MCX OPTFUT, UTF-8 CSV | 1,858,600 | 22,182 | 21,172 | `94c04b5359d7716db90f29cb8a394f5eeda083c096f9a7e09fb817232101ffdc` |
| `nse/derivatives/NSE_FO_contract_23112026.csv` | NSE equity and index F&O, plain MII CSV | 40,897,807 | 123,615 | Excluded | `aa5c7753128dcf1d6586f4faa983d2bc651a57db8a62d5bf4a774fd96581f559` |

| Specification path | Pages | Stated publication, revision or update | Bytes | SHA-256 |
| --- | ---: | --- | ---: | --- |
| `mcx/masters/mcxctcl5062021-mcx-reference-data-files-(masters).pdf` | 15 | 10 March 2026, CTCL/123/2026, v1.2 | 555,517 | `ea2c22fc522403bc77facd578586fa138f4214e58f957ba5bafaaba7f5504dc0` |
| `nse/commodities/specifications/Contract Specifications - Agri - NSE India.pdf` | 7 | Page updated 29/07/2025 | 321,668 | `1947fef13c9109d85a8598c18a5d971e4eb25fe036c7a8fe4cab787bc7a2515d` |
| `nse/commodities/specifications/Contract Specifications - Base Metal - NSE India.pdf` | 11 | Page updated 17/09/2026 | 415,850 | `69fe4a63b9851bf0ea2fa1ee7cf6bdae90dbf8b22e7bf3aabd791bee1f880c0d` |
| `nse/commodities/specifications/Contract Specifications - Bullion - NSE India.pdf` | 8 | Page updated 02/11/2026 | 371,375 | `a1497df08dd9243ddb004d9c881accca68697bbd1c649d00024e42d729f51137` |
| `nse/commodities/specifications/Contract Specifications - Electricity Futures - NSE India.pdf` | 7 | Page updated 18/09/2026 | 307,377 | `5884aa10fd842f1467c587cc1984fcd004f7f1a199aeb97b849524c263b2320f` |
| `nse/commodities/specifications/Contract Specifications - Energy Futures - NSE India.pdf` | 6 | Page updated 18/11/2026 | 354,408 | `d1de3e02ff5e634d519678ad79d866829beeae751b4a887d7c55d84050a3b4f8` |
| `nse/commodities/specifications/Delivery and Settlement Procedure - NSE India.pdf` | 12 | Page updated 06/08/2024 | 394,830 | `242b7444c20929bbc65e17931542f9d24d95401d188e4cabd168cd4c5d6c26e1` |
| `nse/commodities/specifications/Spot Price Polling Mechanism - NSE India.pdf` | 5 | Page updated 15/06/2026 | 259,479 | `4ba5a32d9f0ff746a44acc8211bbf6daec381517c027e3d13478d1ae813a7809` |
| `nse/currency/specifications/Contract Specifications - Cross Currency - NSE India.pdf` | 5 | Page updated 09/05/2025 | 255,727 | `64646f076ab7fa9c83765e667049b0da248a53ef4434f7d3ee2a49c563710a9d` |
| `nse/currency/specifications/Contract Specifications - Futures & Options on INR pairs - NSE India.pdf` | 7 | Page updated 22/07/2024 | 337,697 | `0d3a7070f44c66270e8b85dd9c5e3b422772e634af425a4eb2bca43369c2b09a` |
| `nse/interest-rate/Contract Specifications - Government Securities - NSE India.pdf` | 6 | Page updated 04/01/2023 | 273,539 | `630626e026b31b59c6a561d2efa535a39b5c28cc154666c61586d9f5ec3704f5` |

The NSE PDFs are webpage captures generated 25 November 2026, based on their metadata. The page-update label and contract applicability are different from the capture time. PDF content supplies documentation rather than rows from a contract master. The MCX PDF's cover supersedes the date suggested by its filename. It documents member masters such as the comma-separated `MCXScrips.bcp`, with a product ID, instrument ID, partition, series, expiry and trading permission. Delivery dates, exercise, settlement and unit factors are separate fields. None of the public CSVs carries that contract identity surface. [MCX trading interfaces](https://www.mcxindia.com/technology/ctcl/trading-interfaces)

| MCX category | Distinct symbols | Earliest start | Latest end | Missing or conflicting observations |
| --- | ---: | --- | --- | --- |
| FUTCOM | 29 | 2025-10-16 | 2028-03-20 | Option Type 169 |
| FUTIDX | 2 | 2026-08-20 | 2027-02-26 | Option Type 7, Tender/Staggered EndDate 7, Tender/Staggered StartDate 7 |
| OPTFUT | 10 | 2025-12-16 | 2027-09-28 | 1,010 differing-rows-same-observation-key, 5,444 product-month-key-spans-multiple-end-dates |
| OPTIDX | 1 | 2026-08-31 | 2027-01-29 | No missing values in the nine public fields |

All 23,252 public rows passed row-shape and lexical validation. There were zero identical parsed rows, unknown categories or invalid rows in the supplied MCX exports. The OPTFUT listing had 1,010 differences within the same type, symbol, product month, normalized strike, right and end date. A coarser key that omits end date spans multiple end dates for 5,444 combinations. The audit retains the counts and source row locators. Start dates and period columns remain observations. Do not choose between disagreements or resolve futures from a shared product month.

The public exports include instrument category, symbol, product month, right, strike, start/end and two period columns. The headerless OPTIDX layout has two unlabelled date positions. The OPTFUT header says tender/exercise, while the futures files label tender/staggered periods. The parser accepts the observed `Sep` and `Sept` spelling in month and date fields. Gzip uses the existing bounded reader with raw-byte hashing and footer validation. Files are capped at 128 MiB raw, 256 MiB decoded and 300,000 records. PDF content was reviewed with read-only local tooling and selected table renders. [MCX listing page](https://www.mcxindia.com/market-data/contractavailablefortrading)

The NSE F&O audit found FUTIDX, FUTSTK, OPTIDX and OPTSTK in the trading observations, alongside 36,020 deletion-marked rows. The file was excluded from currency, commodity and rates onboarding regardless of the folder originally requested. No native CD, COM, rates, spread or member-master observations could be verified from the supplied files. No NSE CD or COM parser timing is inferred from the equity file.

## Source authority and specification applicability

- **NSE currency.** The INR specification, updated 22 July 2024, lists USD/INR, EUR/INR, GBP/INR and JPY/INR futures and options. JPY/INR uses 100,000 JPY per trading unit and quotes INR per 100 JPY. The resulting quote factor is 1,000. The cross-currency specification, updated 9 May 2025, describes EUR/USD, GBP/USD and USD/JPY. The USD/JPY product is denominated in USD, quoted in JPY and cash-settled in INR. Exchange calendars and later contract circulars govern operative expiries and hours. The synthetic opposite pair verifies orientation without claiming that NSE lists it. [NSE INR pairs](https://www.nseindia.com/static/products-services/currency-derivatives-contract-specification-inr) · [NSE cross-currency pairs](https://www.nseindia.com/static/products-services/currency-derivatives-contact-specification-cross-currency)
- **NSE commodity.** The category pages cover electricity, agriculture, bullion, base metals, energy, delivery and spot polling. The supplied electricity printout gives a page update of 18 September 2026. Cash-settled electricity and certain energy references have different units and settlement inputs from deliverable bullion or base metals. These documents inform field semantics. Individual listings, applicable series, eligible grades, location, delivery periods, expiry and settlement references still require an effective contract notice and an authorized master. [NSE commodity specification index](https://www.nseindia.com/static/products-services/commodity-derivatives-contract-information)
- **MCX commodity.** The August 2026-onward Gold circular specifies a 1 kg trading unit quoted per 10 g, an exact factor of 100. MCX documents separate 100 g Gold Mini, 10 g Gold Ten, 8 g Gold Guinea and 1 g Gold Petal products. The January 2026-onward crude-oil specifications give standard and Mini trading units of 100 and 10 barrels respectively, both quoted per barrel and cash-settled. The July 2026-onward Gold option document relates specific option expiries to futures expiries and describes devolvement into the referenced future. Use each applicable expiry calendar. The MCX site also links future-dated specifications, which require separate applicability checks. [MCX Gold products](https://www.mcxindia.com/products/bullion/gold) · [Gold August 2026 terms](https://www.mcxindia.com/docs/default-source/products/contract-specification/gold/gold-august-2026-contract-onwardsd4df534857fb64e3bdfdff00007acb3574ea8ae7-7504-4567-a819-64dc0c700557.pdf) · [Gold options July 2026 terms](https://www.mcxindia.com/docs/default-source/options/gold-option-july-2026-contract-onwards8d88befa-a326-4ac6-8de1-4bfec750135e.pdf) · [MCX Crude Oil and Mini](https://www.mcxindia.com/products/energy/crude-oil)
- **MCX indices.** BULLDEX tracks gold and silver futures. Its November 2026 option specifications, issued under circular MCX/TRD/457/2026 dated 7 August 2026, identify the benchmark itself as the option's underlying and describe cash settlement. The METLDEX listing file supplies futures observations only. Neither a commodity grade nor a future constituent is substituted for an index derivative's underlying. [MCX indices](https://www.mcxindia.com/products/index) · [BULLDEX option specification](https://www.mcxindia.com/docs/default-source/about-us/mcx-bulldex-options-november-2026-contract-onwardsb2e79990-5b64-4ba0-ace6-c14e66c09b73.pdf)
- **NSE G-Secs and spreads.** The product page updated 4 January 2023 describes FUTIRC and OPTIRC on government securities. A lot covers INR 200,000 face value, equivalent to 2,000 units at INR 100 face value each. The option is on the specific bond. Circular NSE/CD/68490 of 12 June 2025 identifies dated contract launches and calendar-spread expiry pairs. These show exchange-defined combinations and price-difference quotation. Stable spread identity, leg directions and ratios, aliases and relationship to an executable instrument still require an authorized native sample. No generic single-underlying derivative is created for a spread. Phase 1E government-debt coverage remains incomplete. No MIBOR or standalone rate-index source was onboarded. [NSE G-Sec specifications](https://www.nseindia.com/static/products-services/interest-rate-derivatives-contract-specifications-g-sec) · [Government contract and spread launch circular](https://nsearchives.nseindia.com/content/circulars/CD68490.pdf)

## Identity, denomination and settlement

A permanent underlying can be a commodity reference, a benchmark, an oriented currency pair or a verified sovereign issue. It is independent of the venue product and its individual contracts. A venue registers a product key within a segment. The derivative keeps its founding economic tuple and original expiry/strike, segment-scoped continuity key, and defining listing. Product membership is immutable. Options on futures reference the exact listed future, including when that future first appears in the same revision. A changed strike, expiry, tick, freeze, lot, delivery window or alias is recorded by the relevant history. The publisher checks amended futures against attached options at the revision's effective instant, including unchanged options. A missing row in a public snapshot has no lifecycle effect.

`reference.measurement_unit` stores positive exact factors into a common dimension basis. Unknown or incompatible units are rejected. Quote factor is the exact ratio `trading quantity × trading unit factor / (quotation quantity × quotation unit factor)`. The lookup returns an exact numerator and denominator, so non-terminating ratios do not require rounding. For gold, `1000 g / 10 g` gives 100 quote units per described trading unit. The quote is a price per quotation quantity. Lot count, quantity step, product multiplier and tick retain their existing meanings. No per-position valuation or currency conversion is performed.

`instrument.derivative_product` records the stable venue family and the typed economic underlying. `instrument.listed_derivative_terms` records operative denomination, quotation, delivery unit/quantity, grade and quality reference, location, tender and delivery windows, settlement citation and exercise outcome. Existing listing terms hold the quote currency, exact tick and scales, and existing contract specifications hold the settlement method/currency, freeze, lot, multiplier and last trading instant. Delivery windows do not set expiry. The specification lookup checks whether required terms are present, while active status, expiry, broker mapping, operation eligibility and data rights remain independent. The reference supports physical, cash and futures-position outcomes and does not implement these operations.

Migration `0013_listed_derivative_terms.sql` adds three tables and a nullable scoped product reference for old derivatives. It uses composite foreign keys for dimensions and product scope, typed checks for the underlying and exercise path, publication attribution, restricted role privileges and a GiST temporal exclusion. Unit and product registrations are migration-owner operations with evidence and publication stamps. The fixture writer reads them, inserts new derivative facts or closes recorded intervals, and cannot rekey the registries. No legacy classification is backfilled. The product index supports family discovery, while the existing derivative chain and history indexes serve the tested reads.

## Operational workflow

```powershell
cargo build --locked --offline --release
target/release/parity-reference.exe inventory-mcx --directory local-data/mcx/masters
target/release/parity-reference.exe audit-mcx-list --file "local-data/mcx/masters/ContractAvailableForTrading_251120262028 (2).csv"
target/release/parity-reference.exe audit --profile nse-fo-mii --file local-data/nse/derivatives/NSE_FO_contract_23112026.csv
target/release/parity-reference.exe check-fixture --file tests/fixtures/synthetic-listed-markets.jsonl
target/release/parity-reference.exe publish-fixture --market mcx-commodity --file tests/fixtures/synthetic-listed-markets.jsonl --archive path/to/isolated-archive
./scripts/test-db.ps1 -Offline
./scripts/test-db.ps1 -Offline -MarketsBenchmark
```

The audits and fixture dry run require no database and archive no source. MCX inventory compares raw-byte SHA-256 even when the operating system appends different suffixes. The synthetic manifest declares a market and every contract carries `market_terms`. Publication requires a matching explicit market, a fixture dataset and namespaced segment on a disposable loopback database and current ingest, retain and internal publication grants. The pre-existing equity/index fixture command remains valid without `--market`. The same guarded writer assigns row evidence, reconciles identifiers in typed batches, checks the expected checkpoint and commits the receipt, histories, aliases and version atomically. Replaying exact bytes reuses the committed version; a changed artifact containing unchanged facts adds provenance and a receipt without rewriting their canonical terms.

For an authorized onboarding, register scoped rights, hash retained bytes from the approved source, verify format and actual exchange segment, prove each product and underlying crosswalk and resolve contradictory records before release. Verify per-series effective economics, lifecycle and identifiers. Obtain explicit approval for a named target, publish a small supervised release, and reconcile source totals, effective and recorded visibility, versions and checkpoint. On conflict or interruption, verify the head and checkpoint, reconcile the failed or abandoned run against the artifact and replay the same bytes or register an evidenced correction. A native publication entry point remains gated on established authority, format and mapping. Apply the same process to member MCX masters and future BSE or NCDEX data. [Publication protocol](PUBLICATION.md)

## Performance

Measured on Windows with an AMD Ryzen 7 8845HS, 16 logical CPUs, 15.3 GiB RAM, Cargo 1.99.1 and PostgreSQL 18.6. The synthetic release run used one writer and one loopback reader on an isolated SCRAM test cluster, default durability, and UTC session settings. No million-row workloads were run.

### Offline parsing

The table shows medians across three release processes per artifact and the highest observed Windows peak working set. Time measures work inside the process, including hashing over raw bytes. Validation of MCX rows includes lexical/date checks, deduplication and conflict counts. The excluded equity F&O audit reports its own combined time only.

| Source | Records | Parse and I/O ms | Validation ms | Combined ms | Records/s | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ContractAvailableForTrading_251120262028 (1).csv` | 7 | 0.36 | 0.10 | 0.46 | 15,057 | 8.59 |
| `ContractAvailableForTrading_251120262028 (2).csv` | 894 | 1.47 | 3.12 | 4.59 | 194,831 | 8.58 |
| `ContractAvailableForTrading_251120262028 (4).csv` | 22,182 | 26.78 | 84.04 | 110.82 | 200,154 | 12.91 |
| `ContractAvailableForTrading_251120262028.csv` | 169 | 0.45 | 0.51 | 0.95 | 177,484 | 8.58 |
| `NSE_FO_contract_23112026.csv` | 123,615 | n/a | n/a | 605.67 | 204,095 | 19.07 |

### Synthetic publication

The five groups publish 606 unique synthetic contracts. The product groups contain normalized fixture claims, with no native source assigned to any synthetic namespace. Peak Windows working set of the test process was 16.61 MiB, including client, fixture generation and reads. Times below are individual observations. End-to-end time includes artifact staging, registration, evidence, transaction and commit. Parse and validation are combined for normalized fixture claims. Lock wait includes the acquisition query. Lock held includes the commit round trip.

| Workload | Input contracts | Parse+validate ms | Resolution ms | Lock wait ms | Lock held ms | End-to-end ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| MCX commodity initial | 241 | 5.23 | 32.58 | 7.81 | 489.36 | 577.18 |
| MCX commodity replay | 241 | 5.88 | 0.00 | 1.01 | 0.72 | 27.31 |
| MCX commodity new unchanged | 241 | 10.31 | 22.38 | 0.66 | 185.44 | 213.86 |
| NSE commodity initial | 80 | 10.30 | 1.79 | 0.66 | 88.77 | 116.79 |
| NSE commodity replay | 80 | 2.18 | 0.00 | 0.74 | 0.37 | 15.85 |
| NSE commodity new unchanged | 80 | 9.95 | 13.46 | 0.86 | 48.37 | 75.36 |
| NSE currency initial | 120 | 10.65 | 2.91 | 0.46 | 130.83 | 151.69 |
| NSE currency replay | 120 | 2.04 | 0.00 | 0.73 | 0.42 | 11.59 |
| NSE currency new unchanged | 120 | 9.10 | 17.20 | 0.44 | 62.28 | 81.51 |
| NSE rates initial | 64 | 8.11 | 0.66 | 0.29 | 73.30 | 88.58 |
| NSE rates replay | 64 | 1.96 | 0.00 | 1.07 | 0.61 | 14.68 |
| NSE rates new unchanged | 64 | 12.00 | 9.86 | 0.29 | 37.45 | 57.20 |
| MCX indices initial | 101 | 8.82 | 1.55 | 0.40 | 115.01 | 132.86 |
| MCX indices replay | 101 | 2.13 | 0.00 | 0.70 | 0.42 | 13.45 |
| MCX indices new unchanged | 101 | 13.47 | 19.80 | 0.36 | 64.83 | 87.69 |
| MCX commodity 100-term amendment | 100 | 2.61 | 22.93 | 0.43 | 142.73 | 157.14 |

Each new unchanged revision advanced provenance and the checkpoint. No new contracts or alias changes were produced. The incremental revision amended quotation ticks and settlement references while preserving identities, with zero identifier closes or inserts. The mixed benchmark tests staged writes and overlapping client reads. Per-market concurrent tail distributions, host storage writes and native publication timings were not measured.

### Query plans and latency

| Client measure | Samples | P50 ms | P95 ms | P99 ms |
| --- | ---: | ---: | ---: | ---: |
| Current contract-term point read | 150 | 0.197 | 0.292 | 0.392 |
| Bitemporal complete specification | 150 | 0.640 | 1.193 | 3.285 |
| Filtered 240-option chain | 150 | 4.489 | 6.652 | 8.062 |
| Scheduled read after dispatch | 200 | 0.424 | 0.831 | 1.222 |
| Scheduled read dispatch delay | 200 | 8.397 | 15.594 | 16.128 |
| Scheduled read, complete | 200 | 9.040 | 16.178 | 16.941 |

The scheduled run requested 200 reads every 20 ms, missed 0 slots and dispatched 9 while the publishing future was active. That overlap is too small for a writer-only P99. After-dispatch time includes SQLx, loopback transport and result processing. Dispatch delay is relative to the scheduled instant. Complete time includes both.

Individual PostgreSQL `EXPLAIN (ANALYZE, BUFFERS)` executions took 0.122 ms for the current point read, 0.417 ms for the historical specification join, and 4.476 ms for the filtered chain. Both point queries used the new history GiST index. The chain used temporal probes for operative specifications, listing terms and lifecycle. Server execution times exclude planning and client scheduling. The new product index supports product discovery and was not the access path of these queries.

## Verification and recovery

Formatting, Clippy with warnings denied, offline locked debug and release compilation, and all ordinary Cargo tests passed. PostgreSQL passed 159 labeled checks including the existing 149, with fresh and populated upgrades to migration 0013. The two new fixture/parser tests covered raw duplicate artifacts, observation collisions, wrong segment, unknown category, missing header, malformed CSV and gzip, exact value boundaries and invalid market types. The isolated pipeline verified cash and physical terms, incomplete specifications, quote factors, option expiry consistency, alias reuse, replay, conflicts, authorization and writer recovery. All 12 previous migrations and all 50 source artifacts matched their pre-work SHA-256 hashes.

Two simultaneous attempts at the same artifact yielded one commit and one replay. A contradictory alias, cross-product link, incompatible unit, attached option expiry conflict or unresolved ISIN preserved the catalog and checkpoint and left a rejection. A backend terminated while blocked in a history insert left no catalog changes. Retrying the file reused its artifact and advanced once. A same-effective correction retained the prior recorded history. The existing Phase 1E restoration drill remains the last backup measurement. No Phase 1F dump/restore or older stress matrix was rerun.

## Remaining risks and Phase 1G

The missing sources are `NSE_CD_contract_25112026.csv.gz`, `NSE_CD_contract_23112026.csv.gz`, `NSE_CD_spdcontract_25112026.csv.gz`, `NSE_COM_contract_24112026.csv.gz`, a native rates extract or authorized CD crosswalk, the MCX member master, and representative NCDEX inputs. The local NSE F&O file is equity and index data. The four MCX files are public listings. They lack provider and exchange tokens, verified futures underlier IDs, original/effective economics and evidence of executable status. Differences across listing dates remain unresolved until approved master and circulars establish the contract continuity. Source-use grants and supervised target approval are pending. [NSE derivative reports](https://www.nseindia.com/all-reports-derivatives) · [MCX reference-data interfaces](https://www.mcxindia.com/technology/ctcl/trading-interfaces)

Carry forward the unresolved 504-second writer lock for a new unchanged full derivative snapshot. The earlier 100-contract amendment took about 0.98 s, 1,000 amendments held the lock for 1.64 s, and exact replay held it for 0.81 ms. Scheduled provider lookup P99 was 16.80 ms end to end. Phase 1E used a different workload: a 100-bond amendment took 70 ms with a 38 ms writer lock, an unchanged mixed revision held it for 157 ms, and exact replay for 0.79 ms. Its scheduled P99 was 17.09 ms, with only four requests dispatched while the writer ran. These are separate workloads. [Phase 1D-P benchmarks](PHASE_1D_P.md) · [Phase 1E benchmarks](PHASE_1E.md#performance-and-query-plans)

Phase 1G should start with an authorized reference release for one public-list-to-master crosswalk and one government bond or currency pair, then prove a live-grant dry run, supervised incremental publication, correction and recovery. Keep full snapshots, spread identity decisions and any source with unresolved license or operative terms on hold. The storage and execution architecture is outside this phase. [Market-data storage evaluation](MARKET_DATA_STORAGE.md)
