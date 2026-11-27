# Phase 6 Assignment 1 portfolio accounting

## Continuation checkpoint

| Milestone | Evidence |
| --- | --- |
| Entry reviewed | Owner's Assignment 1 brief authorizes fixture-only work from `cba412a`. The repository roadmap gives the earlier product boundary. Architecture and ADR 0004 give the original portfolio ownership and incremental versus repeated calculation evaluation. The original initialization and context handover establish downstream portfolio infrastructure. A separate detailed earlier Phase 6 specification did not appear in the repository baseline or available attachments. |
| Core implementation | `src/portfolio/` has exact arithmetic, local event projection, historical replay, valuation and reconciliation. `portfolio-migrations/0001_accounting.sql` owns a separate SQLx history. Changes leave approved ADRs and catalog, history and execution migration bytes intact. |
| Recovered local commit | `a10330d` contains the interrupted implementation, built and tested before resuming. Three unstaged changes preserved exact multiplier comparison, same-time revision ordering and the associated database test. |
| Resumed implementation | Preserved the three ordering and precision edits. Added independent mixed-lot weighted and fixed-coupon tests, verified historical mark and FX translation inputs, reconciled delivery holdings, and rejected incomplete journals during rebuild. Portfolio migration 0002 adds the holdings discriminator and read access to the canonical scheme and debt terms. |
| Resumed evidence | Matched weighted-release timings, seeded position reads, bounded SQL plans, the financial oracles and interrupted-write recovery are preserved under `target/phase-6-assignment-1/`. The local `checkpoint.json` records the completed suites, evidence paths and reviewed commit. |

## Original direction and scope

The original ownership model calls for replayable positions and portfolio projections from fills, movements, and corporate actions. PostgreSQL owns durable financial facts. TimescaleDB holds separately authorized historical observations. ADR 0004 calls for an equal-output comparison of incremental portfolio accounting with repeated calculation. The Assignment 1 brief expands the accounting semantics while preserving those boundaries. The separate authoritative ledger, broker order state, and statistical analytics remain separate domains. [Roadmap](ROADMAP.md) [Architecture](ARCHITECTURE.md) [Decision policy](decisions/0004-evidence-based-technology-evaluation.md)

## Authority and contracts

Portfolio acceptance attaches a book to one existing tenant and account. A principal requires an explicit book grant, including write permission when accepting evidence. A listing grant alone cannot grant access to account-wide accounting data. The SQL service role cannot register itself as a principal, modify grants or write into execution. Administrative provision and the authenticated principal are separate from the Rust caller's queries. Assignment 1 has an in-process versioned contract for trusted synthetic readers and writers.

The journal records version, stable event and source identities, a source-specific evidence locator, observed time, business-effective time, optional trading and settlement dates, and the system-assigned recorded time. Original prices, quantities, and currency retain exact decimal coefficients and scale. Execution import joins the scoped fill, broker evidence, accepted external order identity and immutable listing binding, compares the evidence quantities, prices and sequence, and attaches the catalog specification. The reserved `fill:` external namespace is writable only through this read-backed bridge. Commands, order intent, unsupported legacy bindings and broker balances cannot generate a fill. Included charges require explicit evidence. Missing charges remain marked unknown.

Policy versions are fixed on each scope. FIFO V1 releases the earliest acquired units, including transferred acquisition dates. Weighted Average V1 releases pooled gross cost and transaction charges proportionally while retaining lot dates and provenance. Rounded remainders stay with open lots and the final disposal consumes the remainder. The policies are analytical and make no jurisdictional tax claim. Amounts use signed `i128` minor units and scale up to 18. Rust uses checked fixed-width arithmetic with the existing BigDecimal stack's integer fallback for wider intermediate multiplication and division. Final monetary products and proportional allocations round half-even at the currency boundary. Input money must convert exactly to the registered currency scale. Transfers, fees, execution cash, capital, income, FX, and variations each have their own cash-flow category.

## Scope and capability

| Asset or input | Implemented | Dependencies and limits |
| --- | --- | --- |
| Listed equities, ETFs, REITs, InvITs | Signed fills, acquisitions, disposals, transfers with supplied basis, two cost policies, trade marks, splits, reverse splits, explicit bonus ratios, evidenced distributions | Account, instrument and listing identity must resolve. REITs and InvITs use the trust model. Complex action allocations or entitlement rules require source evidence. |
| Mutual funds | Fractional subscriptions and redemptions represented by signed trades, scheme and share-class instrument identity, distributions, NAV marks | Unlisted funding terms need approved supporting evidence. Intraday trade marks cannot value a NAV position. |
| Fixed income | Explicit quantity/face multiplier, observed coupon cash, quoted clean plus supplied accrued amount, complete dirty valuation and evidenced redemption consideration. Fixed-rate Actual/360, Actual/365 Fixed and 30E/360 accrue from a supplied coupon period. | Floating and irregular conventions, calendar-adjusted or ex-coupon accrual, inferred principal, cost amortization and automatic coupon schedules need authoritative inputs. |
| Futures and listed derivatives | Signed quantity, operative contract lots and multiplier, notional separated from value, unsettled P&L and independently observed variation cash | Durable accounting requires matching quote and settlement currency. Nonmatching variation or unavailable specifications fail closed. Cash close requires a cash-settled contract. Physical delivery and novel rate conventions require verified terms and treatment. |
| Options | Signed contracts, premium cash, price-times-multiplier value, closure, zero expiry and explicit cash consideration | Premium value alone cannot determine underlying exposure. Physical assignment and exercise require verified contractual movements and a cross-asset event contract. |
| Cash and FX | Deposits, withdrawals, transfers, fees, taxes, interest, exact confirmed two-legged conversion, indicative reporting-currency totals and the translation difference when two verified rates apply to the same local amount | Internal transfer legs share a movement reference. Importers need verified movement matching across different sources and portfolios. FX return attribution against changing balances belongs to Assignment 2. |
| Corporate actions | Published split and bonus ratios preserve original lots and total basis. Same-identity symbol changes preserve holdings and journal the old and new identifiers. Income can retain an instrument and corporate dates. Revisions and reversals rebuild derived state. | Cash-in-lieu remains an explicit cash observation. Rights, mergers, demergers, rescoped identities, fractional entitlements and legal cost allocations require verified policies. Unsupported facts stay in the journal and flag the projection as incomplete. |

## Durability, valuation and operational boundaries

An in-order append checks idempotency before changing any state. It persists the event, one affected position and affected currencies under one PostgreSQL lock and transaction, then advances the version. A retry after a lost receipt returns its original identity, order and recorded time. Same-key different payloads fail with a conflict. Corrections and late inserts reconstruct the same bounded book inside the transaction and retain superseded records. The original revision root determines the ordering of ties. Point-in-time reads and realized-P&L and cash-effect history take inclusive business-effective and system-recorded cutoffs. A rebuild verifies the full journal sequence against the book version before reconstructing it. Each book is admitted up to 50,000 events, 10,000 positions, 4,096 lots per position and 256 cash currencies. Reader history pages are capped at 512 records. Invalid events roll back. A supported application must durably retain incoming evidence and retry or quarantine refused inputs outside the core journal.

The in-memory valuation cache indexes position keys by instrument, updates one contribution per accepted mark, and sums currency totals. Marks retain observation ID, source, specification edition, revision and both clocks. Incorrect mark types, future information, stale quotes, corrections from another source and unavailable FX have explicit outcomes. Unpriced charges or unsupported financial facts flag the aggregate as incomplete. The raw trade adapter reuses the authorized historical observation and series types. Source coverage, historical revision selection and the accounting version are pinned by the caller. Keep the cache on a single as-known view and replace it upon a historical repair that removes or changes a position or currency. Market ticks have no database write dependency.

Broker reconciliation stores the scoped observation, checkpoint and finding. Position quantities compare listing and product. Holdings comparison is restricted to a supplied delivery book with comparable settlement coverage. Broker spendable funds and margin cannot be used to reconcile analytical cash. Source contracts must provide comparable acquisition cost and independent cash-flow, income or settlement identities before those can be reconciled. Repeated identical observations at one checkpoint preserve the same finding. Contradictory payloads with the same observation identity fail even after the book advances. Reconciliation leaves accounting and broker state separate.

## Verification commands

```powershell
cargo fmt --all -- --check
cargo clippy --locked --offline --all-targets --all-features -- -D warnings
cargo test --locked --offline
cargo build --locked --offline
cargo build --locked --offline --release
$pg = (Resolve-Path target/phase-3r/pg187-lab/pgsql/bin).Path
./scripts/test-db.ps1 -Offline -PgBin $pg -Portfolio
./scripts/test-db.ps1 -Offline -PgBin $pg -PortfolioBenchmark
./scripts/test-db.ps1 -Offline -PgBin $pg
./scripts/test-db.ps1 -Offline -PgBin $pg -Execution
cargo test --locked --offline --release --test portfolio -- --ignored --exact --nocapture portfolio_perf::incremental_baseline
cargo test --locked --offline --release --test portfolio -- --ignored --exact --nocapture portfolio_perf::weighted_pairs
cargo test --locked --offline --release --lib -- --ignored --exact --nocapture portfolio::ledger::profile::weighted_disposal_components
python -u scripts/test-history-slice.py --pg-bin $pg --core --integration-only
```

## Performance and release status

The original release baseline ran on Windows 11 build 26300, Ryzen 7 8845HS (8 cores, 16 logical processors), 15.3 GiB visible RAM, Rust 1.99.1, SQLx 0.8.6 and PostgreSQL 18.7 loopback. The benchmark uses synthetic prices and books. It measures warm in-process operations separately from client-observed SQLx transactions. Durations and allocations include the stated operation boundaries and exclude cluster setup and compilation.

| Positions | Isolated valuation P99 | One mark plus aggregate P99 | Equivalent repeated full valuation P99 | Full journal rebuild P99 |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 0.30 µs | 0.40 µs | 15.10 µs | 0.319 ms |
| 1,000 | 0.20 µs | 0.50 µs | 336.70 µs | 3.333 ms |
| 10,000 | 0.10 µs | 0.40 µs | 3,226.70 µs | 33.973 ms |

Isolated valuation and the warm mark-plus-aggregate path recorded zero allocations in separate 100-operation samples. The shared-instrument fanout visited one, 100 and 1,000 books sequentially. P99 was 0.30, 53.40 and 524.50 µs for the complete update respectively. Each workload verified equal resulting values. Normalized event JSON decoding had 5.40 µs P99 and six allocations averaging 50 allocated bytes per event. The process recorded a 43.83 MiB peak working set over the full synthetic suite. [Original release artifacts](../target/phase-6-assignment-1/in-memory-release.log)

| PostgreSQL loopback workload | N | Ops/s | P50 | P95 | P99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Per-position read with concurrent writer | 250 | 142 | 4.539 ms | 13.357 ms | 79.332 ms | 136.918 ms |
| Durable cash append with concurrent reader | 500 | 159 | 4.628 ms | 11.713 ms | 24.109 ms | 213.946 ms |
| Late event repair over 500–515 events | 15 | 72 | 13.655 ms | 23.038 ms | 23.038 ms | 23.038 ms |
| As-known reconstruction over 515 events | 20 | 121 | 8.141 ms | 10.293 ms | 10.460 ms | 10.460 ms |

The initial concurrent read looked up an empty position while the writer committed cash events. The follow-up below seeds one position and reads its exact lot and quantity. The two trials used different fixtures. [Initial durable fixture](../target/phase-6-assignment-1/db-release.log)

| Seeded PostgreSQL 18.7 loopback workload | N | Ops/s | P50 | P95 | P99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One-position read with cash writer | 250 | 327 | 2.260 ms | 4.962 ms | 16.917 ms | 52.047 ms |
| Durable cash append with position reader | 500 | 356 | 2.226 ms | 5.012 ms | 7.055 ms | 69.566 ms |
| Late event replay from 501 to 516 events | 15 | 104 | 8.154 ms | 23.570 ms | 23.570 ms | 23.570 ms |
| As-known reconstruction of a 516-event book | 20 | 229 | 4.092 ms | 5.153 ms | 5.298 ms | 5.298 ms |
| Isolated authorized snapshot of one position and one cash currency | 100 | 1,136 | 0.804 ms | 1.212 ms | 1.671 ms | 2.281 ms |

The reader ran for 765 ms within the 1,403 ms writer trial. The table reflects elapsed calls including local scheduling, SQLx pool use, authorization, loopback round trips, lock wait, work and commit as applicable. The benchmark has no external ingress queue. It gives no separate lock-wait, allocation or CPU profile for PostgreSQL. The concurrent position read exceeded 10 ms at P99. In 100 separate, isolated `EXPLAIN (ANALYZE, BUFFERS)` samples, each bounded position statement used an index scan. Planning P50/P95/P99/max was 0.052/0.087/1.385/1.945 ms and execution was 0.020/0.031/0.073/0.135 ms. Combined planning plus execution P99 was 1.402 ms. The bounded server statement met the 10 ms reference within this fixture. Whole-book reconstruction and mixed-load service latency have separate budgets. The raw late-repair and as-known labels omit the seed position from their event counts. [Seeded durable fixture and plans](../target/phase-6-assignment-1/db-release-resumed.log)

The original in-memory process used 3.69 CPU-seconds over a 5.20-second test and finished with 10.91 MiB resident. This includes the untimed allocation samples and fixture setup. Peak process working set was 43.83 MiB. Individual workload CPU utilization and database-side utilization were outside this measurement.

### Weighted-average attribution

An isolated release instrument measured 20,000 operations per stage on one, ten, 100 and 1,000 equal-size lots. Each lot held one unit acquired at 99.00 and a 0.01 charge. It measured copy duration and then measured each release with the copy excluded. At 100 open lots, clone, FIFO release and weighted release P99 were 0.90, 0.20 and 8.70 µs. At 1,000 lots, weighted release P99 was 84.80 µs. The timed weighted path includes rebasing all surviving lots, which requires two divisions per remaining lot in the general case. The test checks that FIFO and weighted outputs match under this uniform input. The mixed-cost and rounding oracles exercise the general weighted rule separately. [Pre-change component profile](../target/phase-6-assignment-1/weighted-profile-before-verified.log)

When the remaining lot quantities are equal and both the residual gross basis and charges divide exactly by lot count, one exact quotient for each value supplies the resulting allocation for every remaining lot. Mixed sizes and rounded remainders keep the original rule. Growing a position reserves one spare lot in its transactional copy. Component weighted-release P99 after the changes was 0.50 µs at 100 lots and 3.80 µs at 1,000 lots. The loop still visits the surviving lots. [Post-change component profile](../target/phase-6-assignment-1/weighted-profile-after.log)

The matched benchmark used 5,000 sequential pairs. Each pair sold one unit at 100.00, bought one at 99.00 and recorded a 0.01 fee per leg. It held 100 open one-unit lots and asserted final units, basis and exact cumulative net realized P&L. A separate sample counted allocations across 100 pairs.

| Weighted-average paired release workload | Wall | Pairs/s | P50 | P95 | P99 | Max | Allocations per 100 | Allocated bytes per 100 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Before | 34.093 ms | 146,634 | 5.90 µs | 8.90 µs | 11.90 µs | 191.30 µs | 700 | 3,534,400 |
| After | 9.602 ms | 520,443 | 1.30 µs | 3.00 µs | 3.60 µs | 193.60 µs | 600 | 1,958,400 |

The original broad release run measured 21.10 µs P99 and 100,190 pairs/s for the same shape within a longer suite. The matched pair above isolates that workload. The observed maximum remained near 0.19 ms. Allocated bytes represent cumulative allocator requests. The run qualifies the equal-size lot path at this depth. General rounding, unequal sizes, deeper books and multi-account concurrent writes retain separate performance limits. [Matched pre-change log](../target/phase-6-assignment-1/weighted-pairs-before.log) [Matched post-change log](../target/phase-6-assignment-1/weighted-pairs-after.log)

## Financial and failure verification

- The eight in-memory portfolio tests cover hand-derived exact fees and P&L, fractional lots, long and short transitions, corporate distributions, split and bonus reversals, transfers, clean and dirty bond values, coupon accrual, fund NAV, futures variation, option premium and expiry, FX, stale coverage, historical corrections, arithmetic overflow and precision. The seeded integer FIFO oracle covers four 512-event sequences. The independent decimal weighted-pool oracle covers three 300-event sequences, including fractional units and fees. Each compares exact monetary results and conservation, and the replay comparison includes lot provenance. [Portfolio oracles](../tests/portfolio.rs)
- The isolated PostgreSQL fixture imports an execution fill backed by broker evidence and races duplicate acceptance. It verifies one financial effect, original receipt on retry, conflicting event and unauthorized scope refusal, as-known and restated revisions, registered scheme NAV, rejection of a futures trade outside its operative lot size, exact futures variation, reconciliation of quantities, projection repair and journal continuity. Killing the writer connection before commit rolled back both the journal and the projection. The final PostgreSQL restart, reconnection and checkpoint recheck took 2,635.218 ms. A separate reader process then verified the same seven-event checkpoint in 0.10 s. [Durable portfolio tests](../tests/portfolio_db/mod.rs) [Final recovery](../target/phase-6-assignment-1/portfolio-db-final-checkpoint.log)
- The first durable attempt found a missing disposable-login `CONNECT` grant. The rerun added the grant only to the disposable database. The first new corruption assertion found that reconstruction accepted a checkpoint ahead of journal length. The repair now verifies a contiguous journal through the recorded version and refuses the artificially advanced checkpoint. The first component profiler also needed an explicit integer type for its percentile calculation before it could run. The unsuccessful logs are retained. [Initial role failure](../target/phase-6-assignment-1/portfolio-db.log) [Corruption failure](../target/phase-6-assignment-1/portfolio-db-resumed.log) [Profiler compile failure](../target/phase-6-assignment-1/weighted-profile-before.log)
- Formatting, all-target all-feature Clippy with warnings denied, 75 default Rust tests, and debug and release builds passed. The existing isolated catalog suite passed all 167 labeled checks. The execution regression checked 33 orders with zero duplicate external mutations and restored 18 tables. The isolated historical core integration passed its existing storage and financial oracle checks. All 64 reference hashes, seven benchmark archive hashes, protected database migrations, existing approved ADRs and Android files matched the earlier checkpoint. [Rust tests](../target/phase-6-assignment-1/rust-owner-review.log) [Catalog](../target/phase-6-assignment-1/db-regressions.log) [Execution](../target/phase-6-assignment-1/execution-regression.log) [Historical](../target/phase-6-assignment-1/history-regression.log) [Integrity](../target/phase-6-assignment-1/integrity-owner-review.json)

## Owner review boundary

The synthetic accounting foundation, proposed ADR 0011 and original requirement mapping are ready for owner review. Verified source contracts are still needed for complete broker statement reconciliation, fractional or complex capital actions, series with distinct settlement and quotation conventions, and physical exercise or delivery. The evidence supports a reference workload, with bounded repair and book limits. Dedicated-host contention, bank and broker evidence, provider authorization, portable restore and recovery objectives remain separate production gates. Earlier historical and execution performance and production gates remain open. Assignment 2 analytics, Assignment 3 client integration and capacity qualification, and Phase 7 remain outside this assignment. [Decision](decisions/0011-portfolio-accounting-journal.md) [Traceability](REQUIREMENTS_TRACEABILITY.md#phase-6-assignment-1-portfolio-accounting) [Operational risks](OPERATIONAL_RISKS.md#portfolio-accounting-fixture)
