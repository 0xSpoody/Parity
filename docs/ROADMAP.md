# Parity roadmap

| Phase | Deliverable |
| --- | --- |
| 0 | Product boundaries, canonical identities and relationships, architecture, operating assumptions and decisions. |
| 1A | Four PostgreSQL foundation schemas, auditable catalog publication, equity identity hardening, and isolated fresh and forward-upgrade verification. |
| 1B | Offline instrument-master CLI, synthetic validation and publication, and release-mode benchmarks. Exchange sample onboarding remains gated by authorization. |
| 1C | Verify four real local NSE files and measure the database-free audit. Supervised real publication remains gated on approvals and a verified crosswalk. [Verification report](PHASE_1C.md) |
| 1D | Audit local NSE F&O and index sources. Publish synthetic index and derivative reference data with bitemporal changes and measure test workloads. [Verification report](PHASE_1D.md) |
| 1D-P | Profile catalog writes, history and reader latency, preserve atomic publication, and verify recovery. [Performance and readiness report](PHASE_1D_P.md) |
| 1D-P final pass | Reconcile identifiers in typed batches and define the future market-data storage evaluation. [Performance report](PHASE_1D_P.md) · [Storage plan](MARKET_DATA_STORAGE.md) |
| 1E | Audit offline ETF, fund, trust, debt, SGB and supplementary inputs. Verify synthetic publication, temporal history and recovery. Native publication remains gated. [Verification report](PHASE_1E.md) |
| 1F | Model listed commodity, currency and rates products. Verify MCX public listings and synthetic publication. Native masters and grants remain onboarding dependencies. [Verification report](PHASE_1F.md) |
| 1G | Build immutable runtime catalog generations, scoped resolution, universal search and derivative chains. Verify a supervised synthetic release and recovery. [Verification report](PHASE_1G.md) |
| 2A | Implement the provider-neutral current market-state engine. Verify it with deterministic synthetic feeds, replay, catalog replacement and overload testing. [Verification report](PHASE_2A.md) |
| 2B | Implement the Kite Connect V3 quote adapter and verify it with synthetic protocol fixtures and loopback WebSockets. Native validation requires an approved dataset, account access and current mappings. [Phase 2B report and pilot gates](PHASE_2B.md) |
| 2C | Incremental source-scoped candles, basic market statistics, bounded revisions and chart reads. Compare layouts, SIMD and timeframe strategies. [Phase 2C report](PHASE_2C.md) |
| 2D-R | Offline evaluation of encrypted transport, binary codecs, fan-out and recovery. [Evaluation report](PHASE_2D_R.md) |
| 2D | Implement and verify the isolated binary WebSocket and Protobuf gateway with indexed fan-out, financial snapshots, and recovery. [Phase 2D report](PHASE_2D.md) |
| 2E | Profile and harden the existing gateway, compare bounded messaging and fan-out, and stage market-session testing. Representative Linux capacity and multi-hour continuous workloads remain deployment gates. [Phase 2E measurements](PHASE_2E.md) |
| 3R | Compare ClickHouse, TimescaleDB and QuestDB under equivalent historical financial contracts. Require owner approval before implementing the selected storage path. [Phase 3R evaluation](PHASE_3R.md) |
| Later | Evaluate historical storage, build read APIs, and introduce investment and brokerage workflows as separately scoped work. |

The evidence-based evaluation policy assigns the candidate technologies for phases 2C through 8, including QuestDB in the common Phase 3 historical-store benchmark. [Technology evaluation decision](decisions/0004-evidence-based-technology-evaluation.md)

## Recommended Phase 1B

1. Confirm collection, retention and internal-use rights for archived NSE and BSE cash-equity and SME reference files. Obtain approved sample versions, authoritative symbology and issuer registry crosswalks, and relevant symbol-change and delisting notices. Start with synthetic data. Gate BSE parsing on authorized sample files and verified identifier semantics.
2. Build a local Rust import command with SQLx that accepts explicit files, validates format versions, records SHA-256 and record locators, and emits a deterministic validation report. Start with synthetic fixtures and an authorized sample date range that includes a cross-listed issue and a symbol change.
3. Implement issue matching from authorized identifiers, venue listing normalization, lifecycle import, and ambiguity quarantine. Produce a reconciliation report comparing source, accepted, rejected and previously published records. Surface unmatched and ambiguous records individually.
4. Integrate the database [publication protocol](PUBLICATION.md). Supply the complete reconciliation count and expected checkpoint predecessor. Exercise repeat artifacts, overlapping workers, late corrections, interruption before and after commit, and rollback through the importer boundary. Demonstrate that corrected records retain both time axes and that token or symbol lookup stays unambiguous.
5. Verify representative lookup plans and report batch throughput, elapsed time, memory, database round trips, and concurrent lookup latency with dataset sizes and environment recorded. Repeat the same run to demonstrate stable identity allocation and reconcile every record outcome.

The Phase 1B exit criteria are an auditable, replayable file import, an explicit license decision for its intended internal uses, exact reconciliation, controlled rejection of ambiguity, and a reproducible performance baseline. Prioritize one working offline slice before extending importers to derivatives, funds or other asset families. Live feeds, trading, brokerage adapters, and public APIs are separately scoped work.

## Recommended Phase 1C

1. Obtain and register an authorized NSE main-board sample and an authorized SME sample, plus one symbol-change notice and one explicit suspension or delisting event. Approve the ingest, retention and internal publication purposes for the exchange and issuer datasets. Validate the exact bytes and issuer-to-listing crosswalk against the registered profiles.
2. Prove one import, one unchanged repeat and one same-revision correction through a staffed offline job. Add supervised abandonment and retry handling, monitoring for a stalled checkpoint or unexpected reject counts, and an operator runbook for permission expiry and artifact recovery.
3. Load a representative change-heavy sample and measure the publication lock, reader p99 and database growth. Agree an operational lock budget from that workload before selecting any database-side optimization.
4. Onboard BSE as a separate adapter only after authorized cash-equity and SME samples establish the current layout, identifier reuse rules and verified issue linkage. Keep the initial delivery within offline instrument ingestion and operational verification.

## Later performance and reliability gates

- Benchmark TimescaleDB with simultaneous high-volume writes and historical reads. Compare p50, p95 and p99 latency, ingest lag, compaction or retention behavior, disk cost, failure recovery and operational load. Record concurrency, series cardinality, data mix and hardware.
- Evaluate ClickHouse when analytical scans, aggregates or retention requirements exceed the measured performance or cost envelope of the incumbent historical store. Keep transactional state under relational integrity.
- Introduce Redis only for measured distributed-state, caching or fan-out workloads with defined source of truth, staleness budget and failure behavior.
- Use gRPC only when an independently deployed boundary actually requires its transport or typed streaming behavior. Reassess connection counts, allocation and serialization cost first.
- Isolate execution workers, connection capacity and operational controls from market-data and research workloads. Define authority, idempotency, replay, reconciliation and crash recovery. Persist or recover critical execution events and raise incidents for gaps.
