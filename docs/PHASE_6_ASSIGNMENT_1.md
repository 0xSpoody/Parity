# Phase 6 Assignment 1 portfolio accounting

## Continuation checkpoint

| Milestone | Evidence |
| --- | --- |
| Entry reviewed | Owner's Assignment 1 brief authorizes fixture-only work from `cba412a`. The repository roadmap gives the earlier product boundary. Architecture and ADR 0004 give the original portfolio ownership and incremental versus repeated calculation evaluation. The original initialization and context handover establish downstream portfolio infrastructure. A separate detailed earlier Phase 6 specification did not appear in the repository baseline or available attachments. |
| Core implementation | `src/portfolio/` has exact arithmetic, local event projection, historical replay, valuation and reconciliation. `portfolio-migrations/0001_accounting.sql` owns a separate SQLx history. Changes leave approved ADRs and catalog, history and execution migration bytes intact. |
| Verification in progress | Check `target/phase-6-assignment-1/` for oracle, isolated PostgreSQL, recovery and benchmark logs. Run the pending checks below before recommending owner review. |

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
| Fixed income | Explicit quantity/face multiplier, observed coupon cash, quoted clean plus supplied accrued amount, or complete dirty valuation, and evidenced redemption consideration | No inferred day-count, coupon schedule, cost amortization, callable redemption schedule or missing principal terms. |
| Futures and listed derivatives | Signed quantity, immutable multiplier and settlement currency, notional separated from value, unsettled P&L and independently observed variation cash | Same-currency quote and settlement for the supplied fill adapter. Nonmatching variation or unavailable settlement specifications fail closed. Physical delivery and novel rate conventions require verified terms and treatment. |
| Options | Signed contracts, premium cash, derivative notionals, closure, zero expiry and explicit cash consideration | No inferred assignment or exercise. Physical settlement requires a separately verified cross-asset event contract. |
| Cash and FX | Deposits, withdrawals, transfers, fees, taxes, interest, exact confirmed two-legged conversion and indicative reporting-currency totals | Internal transfers require a shared movement identity and controlled evidence. Scope does not claim cross-portfolio atomic posting or statutory ledger authority. FX attribution against historical basis belongs to Assignment 2. |
| Corporate actions | Published split and bonus quantity changes preserve original lots and total acquisition basis. Income retains optional linked instrument and corporate dates. Revisions and reversals rebuild derived state. | Cash-in-lieu remains an explicit cash observation. Rights, mergers, demergers, instrument migrations, fractional entitlement calculation and cost allocation require verified policies. Unsupported facts stay in the journal and flag the projection as incomplete. |

## Durability, valuation and operational boundaries

An in-order append checks idempotency before changing any state. It persists the event, one affected position and affected currencies under one PostgreSQL lock and transaction, then advances the version. A retry after a lost receipt returns its original identity, order and recorded time. Same-key different payloads fail with a conflict. Corrections and late inserts reconstruct the same bounded book inside the transaction and retain superseded records. Historical reads take effective and recorded cutoffs, allowing as-known and restated results. Reader queries are scope-bound and keyset history pages are capped at 512 records. Application-managed account-wide access and an administrative provisioning boundary are required if a transport is added.

The in-memory valuation cache indexes position keys by instrument, updates one contribution per accepted mark, and sums currency totals. Marks retain observation ID, source, revision and both clocks. Incorrect mark types, future information, stale quotes, corrections from another source and unavailable FX have explicit outcomes. The caller must pass a permitted price snapshot at the desired point in time. The cache does not perform history I/O, mutate the journal or write storage per tick.

Broker reconciliation stores the scoped observation, checkpoint and result. A mismatch neither changes a position nor creates a financial event. Existing broker account reports expose quantities and coverage, with no authoritative acquisition cost or complete movement identifiers. Position findings are implemented. Holdings that cannot be matched to a known account product, cost, income, cash-flow and settlement comparisons remain dependent on an independent comparable record. Repeated identical observations return the same result and conflicting same-identity payloads are rejected.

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
cargo test --locked --offline --release --test portfolio -- --ignored --exact --nocapture portfolio_perf::incremental_baseline
```

## Performance and release status

Measurements and results will be added after the isolated fixtures complete. Assignment 2 analytics, Assignment 3 client integration, Phase 7, and the remaining earlier release gates stay outside this checkpoint.
