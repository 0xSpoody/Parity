# Phase 3 continuous durable history

## Scope and baseline

This package uses the owner-authorized isolated synthetic lab with TimescaleDB 2.32.1 Community and PostgreSQL 18.7. The verified first slice is preserved at local commit `4ce7d227c7db26c2d9a9a11cff41696cf7f2eb2c`. Its finite journal and verification route remain available. Source and edition rights, the representative Linux and aged-storage envelope, approved retention, RPO/RTO, off-host restore and release gates remain in force. [First slice](PHASE_3_SLICE.md) · [Decision and gates](PHASE_3R_DECISION_REVIEW.md)

The interruption left a valid baseline profile, a draft segmented journal and SQL profiling changes. The incomplete build had a SQLx future threading error. The resumed implementation runs the asynchronous drainer on an independent thread with a local Tokio runtime. It reuses the same SQLx transactions and COPY pattern, PAR2 normalization, market state, candle notices, canonical series and exact financial comparisons. Neither migration directory changed.

## Continuous contract

~~~mermaid
flowchart LR
    Market["PAR2 normalization and existing market writer"] --> Candles["Existing candle analytics"]
    Market --> Offer["Independent bounded history offer"]
    Candles --> Offer
    Offer --> Journal["Encode, checksum, sync and publish segment"]
    Journal --> Drain["Independent async drain"]
    Drain --> DB["TimescaleDB facts, receipts and checkpoint"]
    DB --> Reclaim["Confirm, sync local watermark, reclaim"]
~~~

- One producer and one drainer per synthetic epoch directory hold separate file locks. The existing checksummed record encoding is wrapped in a versioned segment with epoch, first and last ordinal, opening clock and terminal flag. The drainer verifies framing, checksums, extent, order and terminal position. The writer rotates by count, encoded bytes or age, syncs the file and publishes by same-directory rename. Volatile queue acceptance and a published synced prefix are different milestones.
- Defaults are 8,192 queued frames, 512 per segment group, a 125 ms age trigger, 256 KiB per segment and 32 ordinary segments. The cap reserves two more segment capacities and 32 KiB of metadata for terminal and abandoned files. One frame is capped at 16 KiB serialized and eight editions; one drainer holds at most a segment and submits count- and byte-bounded COPY batches. The reserve is a logical budget. A full or failed filesystem can delay durable gap recording until space is restored.
- PostgreSQL commits facts, receipts and checkpoint in one synchronous transaction. The drainer verifies the database epoch and committed position, then syncs the local witness before deleting a segment. Restart revalidates the witness against the database. If commit succeeded but the response was lost or the local witness was unsynced, existing exact receipts reconcile. If the witness was synced before interruption, the retained segment can be checked and reclaimed. An older or unrelated database cannot accept a newer witness.
- Database interruptions trigger exponential backoff, reconnection and explicit degraded, ready and unavailable events. A bounded retry budget preserves the pending journal on exhaustion. The producer can continue until the spool or queue cap. Saturation seals an explicit gap and preserves the accepted prefix. Normal shutdown drains the last group and terminal control. Recovery saves the published prefix, quarantines a pending file whose publication did not finish and seals a producer-stopped gap. Published corruption fails closed.
- Unix directory changes are synchronized. The Windows runs cover process restart on NTFS with file sync and same-directory publication. Physical ENOSPC, device or power loss, restore to another host and recovery of sector corruption remain unverified. The isolated logical quota test uses a tiny bound and leaves the host filesystem available.

## Original persistence profile

The preserved profile used the finite journal and original per-transaction staging on Windows. It replayed two paced 8,000-frame fixtures after capture. Each held 7,992 trades and eight candle editions. Replay took 3.365 and 3.511 seconds, about 2,375 and 2,276 processed trade positions/s; the first trial reconciled an existing 128-frame prefix. There were 126 successful transactions. SQL wall time includes SQLx and loopback. Index work is included in the corresponding write spans.

| Span | Total seconds | p50 / p95 / p99 ms |
| --- | ---: | --- |
| Global identity and conflict check | 1.848 | 14.619 / 18.410 / 20.867 |
| Synchronous COMMIT acknowledgement | 1.410 | 4.414 / 22.225 / 27.408 |
| Temporary staging relation | 0.848 | 6.318 / 8.940 / 15.728 |
| Exact receipt checking | 0.608 | 4.542 / 9.185 / 10.618 |
| COPY transmission and backend staging | 0.359 | 2.578 / 3.961 / 7.412 |
| Observation insertion and indexes | 0.330 | 2.410 / 3.273 / 5.599 |
| Receipt insertion | 0.297 | 2.215 / 3.299 / 4.714 |
| Journal batch decode and checksum | 0.245 | 1.795 / 2.581 / 2.896 |
| Candle insertion and indexes | 0.218 | 1.517 / 2.293 / 7.119 |
| Epoch and stream lock | 0.142 | 0.927 / 1.399 / 11.373 |
| Checkpoint | 0.139 | 1.095 / 1.458 / 2.132 |
| COPY encoding | 0.052 | 0.383 / 0.617 / 0.718 |
| Transaction begin | 0.041 | 0.325 / 0.444 / 0.462 |

Initial verification scans took 119.5 and 131.6 ms. Saved evidence is in `target/phase-3-slice/f4553c5e537c405baebd502be0921951/`. Phase 3R's 23,786/s Linux result used different hardware, fixture data and receipt, checkpoint and cross-chunk identity semantics. Use the matched continuous comparison for implementation decisions. [Phase 3R](PHASE_3R.md#first-million-observation-round)

## Optimizations and matched results

The continuous worker reuses one connection and a session-local staging relation with `ON COMMIT DELETE ROWS`. COPY and prepared queries remain connection-scoped. Reconnect recreates staging. The stream lock fences a confirmed contiguous new suffix; only overlapping positions need receipt-content checks. The identity statement compares the complete body for all keys. Newly inserted keys use the returned body and existing keys use an indexed lookup. Both paths reject a changed payload, including time changes that span chunks. Batch selection reuses the decoded record byte lengths and supports up to 512 positions. Receipt write, checkpoint advancement, commit, confirmation and file sync retain the same semantics.

The stepped runs used Windows 11 on the Ryzen 7 8845HS lab with PostgreSQL 18.7 and TimescaleDB 2.32.1. Each 2K/s control used 8,000 matched frames over four seconds, including eight heartbeat frames, 7,992 trade observations and eight candle editions. The continuity index, exact receipts and database durability settings remained enabled.

| Configuration | Successful transactions | Identity p50 / p95 / p99 ms | COMMIT p50 / p95 / p99 ms | Drain wall s / trades per drain second | Live p99 baseline / enabled µs |
| --- | ---: | --- | --- | --- | --- |
| Per-transaction stage, 128 frames | 88 | 14.544 / 18.087 / 20.458 | 6.197 / 24.069 / 116.524 | 4.417 / 1,809 | 27.9 / 46.9 |
| Reusable stage and indexed conflict check, 128 frames | 88 | 5.663 / 7.353 / 10.425 | 34.478 / 53.402 / 127.394 | 5.007 / 1,596 | 29.7 / 52.4 |
| Reusable stage and indexed conflict check, 512 frames | 31 | 12.273 / 15.737 / 18.640 | 47.614 / 60.825 / 114.250 | 4.274 / 1,870 | 29.5 / 56.2 |

At 128 frames staging creation fell from 0.572 s total to below 1 ms across the measured transactions. The reusable stage's startup cost is outside that span. COMMIT grew enough that the 128-frame comparison was slower end to end. On the earlier continuous run with reusable staging and the legacy identity join, 30 transactions at the 512-frame setting spent 1.527 s in identity work, p50 53.260 ms. The indexed variant spent 0.373 s across 31 transactions, p50 12.273 ms. These were separate trials. The selected 512-frame setting reduced transactions and backlog at the matched offer. Synchronous commit was the largest measured persistence span after optimization. No separate server timing isolates the added cost of temporary table cleanup, index maintenance or filesystem scheduling.

In the 20-second 2K/s run, 147 transactions spent 6.938 s waiting for COMMIT, 2.040 s in identity checks and 0.682 s in COPY. Of the 146 data groups, encoding p50/p95/p99 was 1.571/1.775/1.862 ms, checksum 0.238/0.272/0.328 ms. The 147 publication and reclamation groups had append 3.448/19.444/21.346 ms, file sync 1.983/7.011/13.136 ms, confirmation 0.392/0.580/0.845 ms and local watermark plus removal 7.767/11.470/14.368 ms. Group construction includes time waiting for paced input. Raw profiles include capture offer, candle application, producer delay, batch sizing, COPY encoding, receipt creation and database cursor update. Distinct SQL and filesystem timers can overlap across workers.

| Offered input frames/s, duration | Applied trades | Queued trades | Journaled and verified query-visible trades | Candle editions | Drain elapsed / remaining after producer sync | Peak pending MiB / oldest age | Outcome |
| --- | ---: | ---: | ---: | ---: | --- | --- | --- |
| 2,000, 20 s | 39,960 | 39,960 | 39,960 | 40 | 20.114 / 0.092 s | 0.18 / 297 ms | Bounded across all four windows |
| 5,000, 4 s | 19,992 | 19,992 | 19,992 | 8 | 6.502 / 2.462 s | 2.52 / 2,454 ms | Completed with growing backlog |
| 10,000, 4 s | 39,992 | 23,825 | 23,552 | 3 | 7.623 / 3.621 s | 5.22 / 5,220 ms | Spool quota gap |
| 25,000, 2 s | 49,996 | 18,248 | 17,920 | 0 | 5.887 / 3.884 s | 5.21 / 5,141 ms | Spool quota gap |
| 50,000, 2 s | 99,996 | 21,799 | 16,896 | 0 | 5.685 / 3.679 s | 5.21 / 5,222 ms | Spool quota gap |
| 100,000, 1 s | 99,998 | 18,432 | 16,384 | 0 | 5.239 / 4.234 s | 5.21 / 4,869 ms | Spool quota gap |

The 20-second run had peak pending bytes of 192,069, 187,229, 112,675 and 113,005 in successive 10,000-position windows. Its live p99 was 23.7 µs baseline and 50.7 µs with history. Candle application p99 was 10.6 µs and scheduled producer delay p99 was 1.131 ms with history. Each live distribution used 40,000 samples. The timer separates scheduled delay and live processing. The process used 4.14 CPU seconds and 25.3 MiB peak working set, with about 13.7 MB read and 13.9 MB written in process I/O counters. PostgreSQL WAL advanced by 80.8 MB. Those counters exclude device-level disk utilization and PostgreSQL process RSS. High-offer live p99 is measured over all input frames, including frames after history admission has closed.

During the separate database outage run, history retained 11,988 trades and 12 candle editions with 16 reconnect attempts, 3.83 MiB peak pending and maximum observed age 9.455 seconds. All records drained in 13.045 seconds from writer start, including downtime. The interval from the restart command's recorded completion to the result file was about 4.06 seconds, roughly 2,950 trades/s over that approximate window, which overlaps continued input. This is a catch-up observation. It does not establish a sustained service rate. The live digest matched the baseline. Counts were queried after synchronous commit and compared against the spool totals; the independent exact-row and candle oracle covers the integration fixture separately.

The main evidence is `target/phase-3-continuous/e9fa7d9e33c248879a4f679c231af318/`. The pre-identity-optimization sweep in `ad2dd46e7a6a4d07bcfdb6f0b78a95d2/` retains its own results and overload outcomes. The later focused terminal-publication correction keeps terminal controls in a separate pending file. It does not change the timed data-group path.

## Reproduction

~~~powershell
cargo build --locked --offline --release --bin parity-history-slice
python scripts/test-history-slice.py --pg-bin target/phase-3r/pg187-lab/pgsql/bin --continuous
~~~

The script uses fresh loopback databases, SCRAM, fsync, synchronous commit and full-page writes. It preserves per-stage samples, journal and WAL bytes, process CPU, peak working set and process I/O where available. The `--integration-only` option isolates fault verification from benchmarks. Local checkpoints are under `target/phase-3-continuous/`.

## Financial and recovery verification

| Test | Observed result |
| --- | --- |
| Concurrent append and drain, rotation, graceful terminal and repeat drain | Database progress was observed before the running producer sealed. Multiple segments rotated and were reclaimed. The independent PAR2 oracle matched every stored trade. The three one-second candle intervals retained both provisional and final editions. A second drain revalidated the final watermark. |
| Exact and partial replay, identity conflict and restarted candle producer | The retained vertical-slice oracle ran against the updated adapter, including reusable staging. Equal-valued trades retained distinct identities. Changed position contents, changed observation bodies and cross-chunk conflicts left the valid prefix unmodified. The successor producer retained increasing durable edition order and the old epoch could only replay. |
| Hard producer interruption around sync and publication | The test subprocess was terminated after the before-sync, synced-unpublished, published and synced-but-unpublished terminal markers. Recovery excluded the unpublished ordinary data and retained it as abandoned evidence. It recovered the published trade and sealed an explicit producer-stopped gap, including when the terminal control had been interrupted. |
| Database transaction interrupted before receipt write | A separate session in the disposable database held the receipt write lock. The test terminated the backend after it reached the blocked insert, verified that no observation or checkpoint became visible, then released the lock and verified a successful retry. |
| Lost COMMIT and unavailable database | The proxy withheld the successful COMMIT response. The final performance-run fault retained 125 verified committed positions before restart of the drainer, with all unreclaimed files available. Exact receipts reconciled, and the outage drill separately rebuilt backlog while PostgreSQL was stopped. |
| Interrupt after local watermark, before reclamation | A deterministic worker panic occurred after the witness was synced and before deletion. Reopened drain validated the witness and receipt, removed the retained segment and preserved the single stored trade. |
| Corruption and quota | A checksummed published segment was deliberately damaged. Drain failed closed, keeping the file and creating no database epoch. The small logical quota preserved its durable prefix with an explicit gap, and the main rate matrix independently exercised full quotas. |

The retained exact suite and final focused fault output are under `target/phase-3-slice/27b5545e1d6145ea89a6cc37bae862d0/` and `target/phase-3-continuous/1d9977d13a944033a574757bbc26c113/`. Final formatting, all-target/all-feature Clippy with warnings denied, debug and release builds, 66 default root tests, 15 experiment tests, both isolated history integration cases and Java/Rust interoperability passed. All 167 isolated authoritative catalog labels match the baseline. The 14 authoritative migrations, history migration, 50 restricted source artifacts, all 64 reference digests and seven Phase 3R archives were preserved. The 49-section statuses remain 12 verified, 35 partial and two open.

## Outstanding work

The 100K/s sustainable and 500K/s controlled-burst objectives remain. Higher rates already exceeded the measured spool and database budget, so this package stops at the 100K/s diagnostic offer. Warm server p99 below 10 ms and complete Rust p99 below 20 ms for 1,000 candles retain their original workloads and separate measurement boundaries. The work package did not repeat the chart study. Zero incorrect records and zero unexplained loss apply within the verified local fault contract. A representative Linux mixed workload must include concurrent readers, recovery, time-scoped queries, aged data and gateway clients. The earlier analytical workload and representative live-impact sections stay open.

Remaining Phase 3 work includes authorized source onboarding and expanded observation classes, independent recovery and tested restore after node, disk or power loss, source-aware gap repair, rights enforcement and scoped cursor reads, retention and aged storage, deployment observability, numerical recovery and storage budgets, and off-host backup and rollback. Fresh files cannot recover observations lost before segment publication. A missing or damaged spool or an older restored database requires reconciliation. No cross-host spool transfer, automatic historical correction across restarted epochs, production retention, public API or Phase 4 work is part of this package. [Original requirements](REQUIREMENTS_TRACEABILITY.md) · [Entry and release gates](PHASE_3R_DECISION_REVIEW.md#phase-3-development-entry)
