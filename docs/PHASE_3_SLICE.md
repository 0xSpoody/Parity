# Phase 3 first historical vertical slice

## Limited development entry

The owner authorized isolated synthetic Phase 3 development for this slice from `0f30f667e9dc7c3934a40c40fe475b7a45bdf013`. This amendment lifts the prior implementation hold only for the first integrated synthetic slice. Use the already staged TimescaleDB 2.32.1 Community and PostgreSQL 18.7 binaries in a fresh disposable loopback cluster. Internal synthetic engineering fits the reviewed use of the existing package. Source and deployable-edition rights, dedicated Linux verification, capacity, approved retention, numerical RPO/RTO, off-host recovery and rollout remain outstanding for live integration or release according to the existing gate register. [Pinned Timescale License](https://github.com/timescale/timescaledb/blob/2.32.1/tsl/LICENSE-TIMESCALE) · [ADR 0007](decisions/0007-historical-storage-evaluation-gates.md) · [Gate register](PHASE_3R_DECISION_REVIEW.md#phase-3-development-entry)

## Durable contract

- The slice uses explicit PAR2 synthetic trades and the resulting existing Phase 2C candle notices. Preserve permanent instrument and listing UUIDs, provider/dataset/stream scope, precision, source clocks, recorded reception and trading date. A declared stable source sequence needs an immutable feed scope. A local capture identity uses the durable producer epoch and source ordinal and gives no exchange deduplication guarantee. Preserve the immutable effective instant and canonical fact body. An exact retry reuses the stored payload. Same identity with different time or content rejects the transaction and leaves the checkpoint unchanged, including across chunks.
- Candle identity uses the full existing series and timeframe key and interval start. Keep the original analytics revision as evidence and allocate a stable durable edition from the ordered history checkpoint. The stored producer epoch and notice position make retry deterministic. Old epochs can only replay receipts. A new epoch requires a sealed predecessor and an adjacent, nonoverlapping coverage window. This slice resumes an existing epoch by replaying the journal and accounts for an unclean producer end explicitly. Cross-epoch affected-interval rebuild and late historical corrections remain for subsequent work.
- The live market and candle paths offer owned bounded data using a nonblocking queue. A refused offer marks a discontinuity and suspends further history admission for that epoch. The history worker serializes bounded groups on its own thread and synchronizes the journal before any database write. Queue acceptance is volatile. A successful file sync acknowledges the journal milestone. Successful database commit with synchronous commit enabled acknowledges the database milestone. Query visibility is verified separately. Process interruption before either durable acknowledgement can leave an explicit unknown suffix. No host, disk or power guarantee follows from these tests.
- Journal frames are versioned, length-bounded and checksummed. The journal has a fixed byte cap with space reserved for terminal gap/close controls. Exhaustion preserves the durable prefix and records the uncovered suffix; a worker can later replay that prefix during database recovery. An incomplete or corrupt frame fails closed and leaves its bytes available for reconciliation. The finite synthetic journal keeps its acknowledged evidence. Rotation, reclaim and multi-session spooling require additional qualification.
- Batch staging uses the Phase 3R COPY pattern. Separate regular identity and receipt records guard the time-partitioned facts. Facts, cursor, outcome and receipt are written in one transaction. Uncertain commits are resolved by replaying the same journal position and bytes. A gap is durable coverage metadata, never a stored observation. Source-authorized repair will need an exact replay range and scoped superseding evidence. The first slice preserves gaps and has no automatic gap closure.
- Bounded SQL reads scope the exact series and time range. Candle reads retain the complete stored editions. Production authorization, chart paging, mixed-load performance, retention and archival are separate qualifications. The current first slice does not change any of the 49 traceability statuses. [Original traceability](REQUIREMENTS_TRACEABILITY.md) · [Proposed full specification](PHASE_3_IMPLEMENTATION_SPEC.md)

## Implementation and reuse

```mermaid
flowchart LR
    PAR2["PAR2 deterministic trade frames"] --> Normalize["Existing WireDecoder and Scratch"]
    Normalize --> State["Existing market Engine"]
    State --> Bridge["Existing analytics Bridge"]
    Bridge --> Candle["Existing Analytics and completed/revised notices"]
    Candle --> Offer["Independent bounded history offer"]
    State --> Offer
    Offer --> Spool["Journal worker and synchronized frame prefix"]
    Spool --> Replay["Independent bounded replay and SQLx COPY"]
    Replay --> DB["Separate TimescaleDB facts, receipts and checkpoint"]
    DB --> Reads["Bounded exact trade and edition reads"]
```

`src/history/synthetic.rs` reuses the in-process PAR2 fixture and market-data normalization, the existing market writer, the analytics bridge and the existing candle writer. The existing source and candle types gain Serde support and retain their runtime and gateway contracts. The history-specific objects are capture identity, immutable trade evidence, the producer epoch, journal frames and durable edition/receipt results. Analytics' process-local edition stays intact. Durable history editions advance in order for a stream, with retry mapped to the same receipt and a retired epoch fenced from further writes.

`src/history/journal.rs` owns fixed-size bounds, file locking, numbered checksummed frames, explicit synchronization, recovery scan and the nonblocking capture handoff. The producer uses one finite spool per epoch. Replay uses at most 128 frames per group. The development command separates capture and replay so the producer can run with no database process. The measured path drains a completed spool or an interrupted spool that has been verified and sealed. It does not reclaim committed spool segments or tail an open spool. Corruption or a torn tail requires reconciliation before replay. A durable gap identifies the potentially incomplete epoch and preserves the exact known durable prefix. The gap does not assert that all observations in the window were lost or that an unknown loss range has been repaired.

`history-migrations/0001_synthetic_history.sql` is a separate SQLx migration. The catalog's authoritative migration directory and existing PostgreSQL are outside this change.

| Relation | Material change |
| --- | --- |
| `history_slice.stream` | Unique full canonical series with a current producer epoch and monotonically allocated durable edition counter. One stream/series and one-second timeframe for this slice. |
| `history_slice.epoch` | Immutable manifest, generation and coverage, ordered checkpoint, terminal seal and scoped gap outcome. This is durable history state independent of catalog publication. |
| `history_slice.receipt` | Primary key for stream, epoch and ordinal. Stores digest and exact financial frame to identify immutable replay and reject a changed receipt. Current JSONB duplication carries a storage cost. |
| `history_slice.conflict` | Deduplicated diagnostic reference recorded after a rolled-back conflict, with attempted digest and reason. The rejected journal is retained locally; a failed diagnostic write does not advance the financial cursor. |
| `history_slice.observation_identity` | Regular uniqueness independent of time partition, with exact content and effective index time. It catches same-identity changes across time chunks. |
| `history_slice.observation` | Seven-day time hypertable with native exact integer price/quantity, validated against canonical evidence on reads. The partition key uses floored microseconds. Original exchange, provider and reception instants remain exact in the evidence. |
| `history_slice.candle` | 90-day time hypertable preserving all candle editions and tombstones. The exact typed Rust revision is stored in JSONB, including signed wide volume, and associated with the accepted epoch. |

`src/history/store.rs` promotes the Phase 3R COPY-compatible text staging, transactional set-based inserts, exact types and time-bounded retrieval shape. The lab's conflict-blind skip becomes an explicit content check for observations and receipt replays. The stream row serializes writes within one series. SQLx COPY staging is temporary. Existing history laboratory code, alternate candidates and their saved artifacts remain separate. The entry command `parity-history-slice` supports `produce`, `migrate`, `replay` and bounded `read` for a named disposable loopback history database.

## Reproduction and continuation

From the repository root with the existing pinned Windows lab binaries:

```powershell
cargo build --locked --offline --release --bin parity-history-slice
python scripts/test-history-slice.py --pg-bin target/phase-3r/pg187-lab/pgsql/bin
```

The runner creates a fresh SCRAM-protected loopback cluster with telemetry disabled, checksums enabled, fsync, synchronous commit and full-page writes. It saves commands' outcomes, PostgreSQL logs, exact-oracle assertions, measurements and checkpoints under `target/phase-3-slice/`. It stops only the cluster it launched. The local resume checkpoint is `target/phase-3-slice/resume-checkpoint.txt`.

## Recovery and correctness evidence

The interruption left the authority and schema decisions, history modules, CLI, migration and partial tests in the working tree. The recovered tree had 19 changed files with nothing staged. The earlier compiler check and two default history tests had passed. There was no completed slice database or benchmark checkpoint. The resumed work added the isolated runner, hardened frame admission and exact observation retrieval, and extended the fixture to exercise producer death and both provisional and final candle editions from the existing analytics engine.

The independent oracle reads the deterministic PAR2 trade payload directly rather than using the normalization code under test. It compares exact observations, distinct identities for equal financial values, submicrosecond clock preservation, and independently bucketed OHLC, wide volume sums, and trade counts. The database test reads both candle editions for each interval, verifies stable edition ordering across a producer and catalog-generation change, tests exact and partial replay, and rejects stale producer appends, overlapping epoch coverage, changed receipt payloads and same-identity changes within and across chunks. A rejected batch containing a separate valid trade leaves the preceding checkpoint and row set intact.

The fault runner withheld a successful PostgreSQL COMMIT response and independently checked the durable 128-frame prefix before replay. It also killed the producer process after one frame had received the journal sync acknowledgement. The reopened spool recovered that frame and appended a durable producer-stopped gap. An immediate database restart preserved the prior observation, candle and checkpoint fingerprints. The producer ran during database unavailability and matched its baseline live digest. The recovered database then accepted the complete outage journal. Replaying it again preserved the exact durable state.

Corrupt and torn frames fail closed. The small-capacity journal and oversized-frame test verify that pressure or invalid intake leaves an explicit gap while the market and candle pipeline can continue. An earlier unpaced 20,000-frame run reached queue overflow, sealed its prefix at receipt 10,399 and retained the gap evidence in run `a648a28835e140c4a3e8a2ae7a8e3dc6`. This is a measured overload outcome. It does not set a sustained load capacity.

## Measured performance and regressions

Final run `b99d37696b784cb8b53aaea288e24a40` used the Windows 11 build 26300 Ryzen 7 8845HS workstation, with PostgreSQL 18.7 and TimescaleDB 2.32.1 Community. Each of three paired trials offered 8,000 frames at a scheduled 2,000/s across four seconds. Each applied 7,992 trades, matched its baseline live digest and sealed 7,995 journal positions including terminal control. The three windows retained 23,976 trades and 24 candle editions across 12 unique intervals. Each journal occupied 2.60 MiB.

| Trial | Baseline live p50 / p95 / p99 (µs) | Capture live p50 / p95 / p99 (µs) | Producer through journal sync (s) | Journal replay through commit (s) | Trades processed per replay second |
| --- | --- | --- | ---: | ---: | ---: |
| 1 | 3.5 / 20.6 / 29.0 | 3.8 / 20.4 / 34.2 | 4.010 | 3.248 | 2,460 |
| 2 | 2.8 / 12.7 / 24.4 | 3.7 / 23.0 / 31.5 | 4.207 | 5.762 | 1,387 |
| 3 | 3.5 / 20.6 / 28.2 | 4.4 / 21.3 / 32.5 | 4.009 | 3.591 | 2,225 |

The live timer starts after fixture pacing and frame construction. It includes normalization, state and candle work, notice drain and the bounded offer in capture runs. It excludes journal and SQL latency. Replay includes full journal validation and bounded transactions through synchronous commit. Trial 1 reconciles its already committed 128-position prefix. Trial 3 drains the spool produced during database unavailability. The comparison sampled 8,000 frames per variant. The workstation also ran regression work in the same verification window. These are short local observations. The fixture does not measure client-side gateway tails with concurrent history reads and writes, representative Linux performance or peak process RSS.

Final formatting, all-target/all-feature Clippy with warnings denied, debug and release builds and 66 default root tests passed, including the three new journal and bound tests. The isolated history case, eight distribution, three messaging and four existing history experiment tests also passed. The authoritative catalog regression launcher passed the same 167 labeled checks as Phase 3R. Java verified exact Rust fixtures and Rust verified the Java subscription command. All 14 authoritative migration files, 50 protected local artifact hashes and seven benchmark archives matched their retained references.

The final run contains `integration.stdout`, `wire-receipt-loss.json`, `measurements.json`, the before and after fingerprint outputs and `checkpoint.txt`. The continuation checkpoint and integrity report are under `target/phase-3-slice/`. The repository retains the first vertical slice as an uncommitted working-tree change.

## Remaining Phase 3 work

The slice covers one synthetic explicit-trade series and its one-second candle editions. It uses finite journal capture followed by independent replay. General streaming drain, rotation, space reclamation and source-scoped gap repair remain open. Torn or corrupt spools require operator reconciliation. Terminal metadata can fail to reach storage during an actual device or filesystem failure. In this case the abandoned epoch remains incomplete until reconciled. The sync and restart tests cover local process or database interruption. Node, storage and power loss and independent off-host recovery retain separate gates.

The proposed full specification still requires authorized source binding and ingestion beyond this cohort, provider-specific replay and correction semantics, entitlement and archive policy, a general bounded history read and cursor contract, maintenance admission and equivalent aged-storage Linux evidence, independent backup and shadow rebuild, and monitoring against approved retention, capacity and numerical RPO/RTO. Preserve the original 100K sustained, 500K controlled burst, 1,000-candle warm database p99 below 10 ms and complete local Rust p99 below 20 ms, exact financial outcomes, no unexplained acknowledged loss, and bounded memory and backlog objectives. The broader analytical workload and integrated live-impact requirements retain their original open statuses. The current slice adds evidence without approving a scope or objective change. [Original requirements](REQUIREMENTS_TRACEABILITY.md) · [Remaining gates](PHASE_3R_DECISION_REVIEW.md#phase-3-development-entry)
