# Phase 4 first synthetic execution lifecycle

## Scope and sequence

ADR 0008 was accepted for isolated synthetic DAY limit orders, amendment and cancellation. The reviewed architecture checkpoint is `b635349fc846eba72891da6234f244e8519b0165`. The Phase 3 engineering checkpoint is `954ebafced09ff2677422b124a0cf8f59bfb0bb1`. Phase 3 retains its original acceptance and release gates, including both ingest targets, representative endurance, Linux mixed load, permissions, capacity and off-host recovery. The first lifecycle is a bounded lab implementation. [ADR 0008](decisions/0008-synthetic-execution-boundaries.md) · [Outstanding historical gates](PHASE_4_ENTRY_PROPOSAL.md#preserved-phase-3-acceptance-gates)

The test cluster has a catalog and execution database and a separate broker database, with restricted catalog, execution and mock logins. The execution and mock roles use separate ephemeral secrets. The broker persists its own report ledger and independently records every mutating call before optionally suppressing the response. It can deliberately create two distinct external orders from repeated calls. The oracle checks its ledger against immutable Parity facts, exact fills, outbox sequences and current projections. The fixture runs with the historical service absent.

## Requirements and evidence

| Milestone | Implementation and verification |
| --- | --- |
| A · Scope and economics | Use immutable catalog resolution, venue listing UUIDs and execution-purpose mapping, publication/time fence, contract specification, dated trading session and account grant. Existing exact `Decimal` and checked `Precision` normalize input. The test fixture uses a price tick of 0.25, a five-unit lot, a 1,000-unit freeze and multiplier 25. The suite rejects invalid tick, lot and range, zero, unsupported type and unauthorized account. [Domain](../src/execution/domain.rs) · [Store](../src/execution/store.rs) · [Fixture](../tests/sql/execution_catalog.sql) |
| B · PostgreSQL | Separate migration history creates execution account/grant, immutable command identity/digest, order terms revisions, immutable fills, scoped external references, evidence, dispatch, reconciliation, audit and outbox. Exact values in fill and terms relations use `reference.exact_value`. The runtime keeps checked scaled integers with pinned scales. Only projection, disposition, runtime control and delivery metadata are writable after insertion with the execution role. Migration and persisted replay verify 14 catalog checksums, 52 original domain tables and one independent execution migration. [Migration](../execution-migrations/0001_synthetic_execution.sql) |
| C–D · Adapter and broker | Narrow typed adapter for capabilities, session, mutation and authoritative reads. The isolated broker model independently records order state and exact fills. It scripts prior fills, rejection, delay, loss, rate limiting and interruption. Persistent synthetic state survives Parity subprocess termination. [Adapter](../src/execution/broker.rs) · [Synthetic broker](../src/execution/synthetic.rs) |
| E · Durable lifecycle | Local request and original receipt commit with intent and an ordered outbox record. The worker requires committed acceptance evidence, records an armed attempt and a dispatch digest, and ends the transaction before broker I/O. A separate lease-fenced claim handles business outbox replay. Explicit statuses distinguish local receipt, armed attempt, broker registration, venue reference, reported fill, and reconciliation. [Worker](../src/execution/worker.rs) · [Outbox](../src/execution/outbox.rs) |
| F · Concurrency and transitions | Concurrent same-key equivalent input resolves to one receipt, changed content conflicts, and distinct keys with identical economics produce distinct orders. Broker report versions advance a contiguous verified frontier. Later arrivals fill gaps, and duplicate deliveries preserve financial quantities. The oracle covers both directions, broker acknowledgement before venue evidence, multiple fills, cancel/amend races, expiration and a conflicting same-sequence report. [Reducer](../src/execution/evidence.rs) · [Integration oracle](../src/execution/tests.rs) |
| G · Recovery | Injected failure at the local outbox insertion proves acceptance and report projection rollback. The subprocess exits after arming before calling the broker, and a separate subprocess is killed after independently observed broker COMMIT while its response is delayed. PostgreSQL is stopped immediately and restarted against the disposable cluster. Lookup resolves lost place, amend and cancel responses where the broker has sufficient evidence. Three inconclusive reads yield explicit escalation. The worker never resubmits an armed command. [Fault tests](../src/execution/tests.rs) |
| H · Security and capacity | Two tenants and multiple accounts verify cross-scope read/amend/cancel rejection, scoped idempotency and revocation at dispatch. Account disablement allows previously needed reconciliation. Dispatcher resources are bounded by pool, one local egress owner and statement/session limits in the fixture. Local admission is capped at 32 simultaneous calls, 64 pending commands/account and a 512-event outbox backlog threshold per account. Reports are maintained under the synthetic profile's 128-event horizon and reconciliation reads use bounded timeouts. [Test roles](../tests/sql/execution_roles.sql) · [Admission and dispatch](../src/execution/store.rs) |
| I–J · Performance and independent verification | A release-mode loopback trial compares finished work to the independent broker ledger and validates outbox delivery. See the recorded results and scope below. The correctness fixture uses faulted and steady scopes with zero unintended repeat external mutations where exercised. |

## Implementation boundaries and deviations

- One staged single-listing synthetic operation profile uses positive limit prices and total-quantity amendments. Signed prices, different denominations requiring conversion, richer order products, provider-specific event corrections and real certifications remain outside this slice. The registrar uses exact decimals and checked i64 projection ranges, so out-of-range values are explicitly rejected. The original financial reference range is preserved.
- One account-scoped enable generation and trusted internal principal model replace a public security surface. The environment grants synthetic listing and per-operation account rights. All framework endpoint, public authentication, legal/commercial and pilot work remains open. A disabled or unknown scope can continue read-only recovery. Manual broker-backed resolution of a conflict and global controls are future operational work.
- The synthetic report sequence gives the source a complete bounded history and rejects conflicting payloads. When an out-of-order report is received, the evidence is retained and the confirmed projection waits for the missing prefix. Malformed or unknown reports do not invent missing facts. Execution corrections and broker-defined sequence ambiguities outside the fixture require a separate contract.
- The worker never resends an uncertain action, even when a broker capability could eventually allow safe retry. A provably unsent action can be denied locally. If a restarted worker sees only an interrupted arm and an empty broker lookup, it escalates without treating absence as proof. The outbox implements one synthetic destination; a production subscriber needs its own durable event-ID deduplication and resource/retention policy.
- First-slice dispatch uses PostgreSQL polling and an in-process synthetic adapter. The mock uses its own PostgreSQL database for reproducible true process recovery. This establishes neither real protocol behavior nor dedicated-host resource isolation. Portable simulator fixtures and matched protocol evaluation remain under ADR 0004.

## Reproduction and evidence

Run from the repository root on Windows using the isolated PostgreSQL launcher.

```powershell
.\scripts\test-db.ps1 -Execution -Offline
.\scripts\test-db.ps1 -ExecutionBenchmark -Offline
```

The launcher uses random loopback ports, disposable databases and transient SCRAM credentials. The correctness test restarts only its cluster and terminates only its own worker child. The benchmark uses synchronous PostgreSQL commit on both sides.

### Focused release workload

Windows loopback with plain PostgreSQL 18.6, eight synthetic accounts and groups of eight offered commands every 80 ms. One local egress worker processed the bounded set. At a nominal 100 commands/s, 200 offers yielded 189 completions and 11 explicit busy refusals. Drain took 2.277 seconds from the first scheduled offer, about 83 completed commands/s during that span. The independent broker ledger matched all 189 orders, with zero unintended duplicate external mutations. All 567 outbox events were claimed and acknowledged in the subsequent drain. Peak sampled accepted backlog was 47 commands. No PostgreSQL lock waiter appeared in the 25 backlog snapshots. Transient lock waits between samples and server-only query time remain unmeasured.

| Stage | P99 |
| --- | ---: |
| Scheduled arrival to start of acceptance | 153.20 ms |
| Catalog and exact terms validation inside acceptance | 65.76 ms |
| Acceptance call through durable receipt | 207.42 ms |
| Scheduled arrival through durable receipt | 208.96 ms |
| Acceptance transaction start through dispatch arm timestamp | 499.92 ms, maximum 507.76 ms |
| Worker arm, including its DB round trips | 18.08 ms |
| Send fence | 5.34 ms |
| Simulated broker call and its independent synchronous commit | 5.27 ms |
| Report persistence and projection | 23.99 ms |
| Post-claim outbox acknowledgement call | 4.46 ms |

Individual P99 values describe separate distributions. The transaction-start measure includes acceptance work and waiting for the worker. It does not isolate the interval after acceptance commit. The outbox acknowledgement measure excludes residence time and external subscriber work. In the final correctness fixture the lost-cancel lookup and reconciled commit took 35.34 ms in one observed case. The benchmark process used 12.1 MiB peak working set and 3.18 MiB peak sampled private memory. Its lifetime CPU was 281 ms user and 609 ms kernel, including setup, outbox drain and the oracle. PostgreSQL CPU and memory were outside that process sample. The remote side of this measurement is the independent synthetic broker.

A companion run instrumented outbox residence and verified actual delivery order per order. It completed 186 of 200 offers in 2.264 seconds, refused 14 as busy and reconciled all 186 against the broker ledger. It drained all 558 expected outbox events. P99 from the recorded event timestamp to claim was 2.106 seconds with the consumer intentionally paused until ingestion drained. Post-claim acknowledgement P99 was 1.18 ms. This measures backlog recovery. A continuous subscriber exercise is needed to evaluate the proposed 100 ms delivery budget.

The first release attempt stopped on a transient armed account, which the original harness incorrectly expected to admit every offer. The final harness records refusal counts and separately identifies a genuinely unknown broker outcome. The proposed 10 ms local acceptance goal did not hold in this Windows run. It is too short to certify a sustainable rate. For a later review, start with a 10 commands/s continuously consumed workload on isolated Linux, then establish intake, backlog and report latency under repeated steady load before expanding the concurrency target. Measure outbox commit-to-consumer time, database waits, and CPU and memory for both processes and database services on that topology.

### Recovery evidence

The isolated run compared eight attributable broker orders across the fault/lifecycle scenarios and found zero repeated external mutations. A ninth broker order deliberately could not be attributed by the configured profile and remained escalated. The interrupted arm before a broker call generated zero broker writes. An early fixture reused a catalog bootstrap artifact and correctly hit the replay path. PostgreSQL recovery passed in the later interrupted runs, which exposed Windows output handle inheritance in the restart supervisor. The final test writes the controller output to a file and shuts down its restarted server before exiting. It verified that the server stopped.

### Protected regressions

The 66 ordinary Rust tests and 15 experiment tests passed, as did the isolated PostgreSQL catalog suite with the exact 167 original labels and the Java/Rust Protobuf exchange. Formatting, all-target and all-feature Clippy with warnings denied, and locked offline debug and release builds passed. The 14 original catalog migrations, three historical migrations, 50 restricted source files and seven Phase 3R archives matched their recorded hashes. No original roadmap or Phase 3 gate was edited. The historical continuous oracle recovered a lost COMMIT at prefix 125 and verified an outage/restart. Separate Windows rate diagnostics continued to report explicit spool and queue gaps under load.

The initial finite historical regression used `--rounds 1`. That combined withheld acknowledgement and outage replay in one epoch. The two checksummed headers had the same epoch ID and distinct catalog generations, and storage rejected the conflicting manifest. With `--rounds 2`, the recovery scenarios used separate epochs. The regression verified the 128-receipt withheld acknowledgement, exact results after immediate database restart, and unchanged observation, candle and checkpoint fingerprints after replay. Both attempts are retained. The existing history guard and benchmark runner are unchanged.

## Remaining Phase 4 work

Qualify another adapter only under the separately reviewed synthetic evaluation instructions. Establish partner access, exact mapping and contract evidence, signed capabilities, report identity and replay horizon, rate windows, account consent and documented incident escalation before any supervised pilot. Compare persistent connection candidates with equivalent financial outcomes before adopting a transport. Complete representative Linux resource and endurance verification, restart assumptions and failover fencing, agreed execution RPO/RTO, off-host restore and broker reconciliation before reopening writes. Retain the original holdings, portfolio, clearing, settlement, exchange-routing, real risk authority and production boundaries.

## Continuation

The reviewed design is in the local architecture commit. The scratch checkpoint at `target/phase-4-implementation/checkpoint.json` records exact test logs, owned cluster status, and the protected hash results. Execution code and its single new migration can be reviewed independently of Phase 3. The next authorized assignment needs its own scope. [Phase 4 entry and gates](PHASE_4_ENTRY_PROPOSAL.md#decisions-and-blockers)
