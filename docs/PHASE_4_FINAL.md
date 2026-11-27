# Phase 4 final engineering and acceptance review

**Recommendation for owner review** — Phase 4 is substantially implemented within the isolated synthetic scope, with outstanding acceptance gates. The applicable synthetic financial, authorization and logical-restore checks passed. The lab has yet to establish the proposed 10 ms durable acceptance P99 or a sustainable execution rate. Representative Linux mixed load, physical recovery and broker qualification remain open. The review keeps the original authority and Phase 3 acceptance boundaries in place. [Approved scope](decisions/0008-synthetic-execution-boundaries.md) · [Requirements traceability](REQUIREMENTS_TRACEABILITY.md)

| Assessment | Result |
| --- | --- |
| Core authorized synthetic functionality | Implemented. Durable intake, broker-neutral dispatch, the single reducer, exact fills and revisions, scoped outbox claims and bounded recovery are present. |
| Correctness, security, recovery and performance qualification | Applicable isolated tests passed, including a logically restored stale command. Performance, external contract and physical failover gates remain open. |
| Real brokerage integration | Unqualified. Requires a named partner, written authority, route evidence, session/quotas/ambiguity certification and an explicitly authorized evaluation. |
| Production execution | Unqualified. Requires measured capacity, incident controls, public service security, deployed data rights and recovery across host and site loss. |

## Correctness and account ownership

Reviewed and committed the 20 expanded paths at `e6dc056` after verifying their recorded hashes. The final integrated run matched 33 attributable orders against the independent synthetic brokerage and found zero repeated mutations. One previous deliberately unattributable submission remained escalated. Existing tests cover market, limit, stop limit and stop market; DAY and ordinary IOC; delivery, intraday, financing and carry; equity, ETF and equity/commodity/currency derivatives; stop activation, tick/lot bounds, expiry, signed price eligibility, exact and partial fills, catalog replacement, duplicate/conflicting evidence and amendment/cancellation races. Advanced conditional order services, IPOs, SIPs and borrower or clearing obligations remain separate workflows. [Expanded evidence](PHASE_4_EXPANDED_EXECUTION.md) · [Final integration fixture](../src/execution/restore_tests.rs)

Financial evidence stays immutable. Each broker report is attributed to the account, listing, broker order and sequence. The reducer buffers missing sequences and preserves fills that precede a terminal transition in authoritative sequence, including when network arrival order differs. Under the tested synthetic contract, a new fill sequenced after a terminal report is contradictory and leaves an immutable conflict record for review. A partner with a separate post-terminal correction contract needs explicit support and verification. The order projection remains separate from broker evidence and from market data. In a new race, two guarded exits against the same one-unit position were durably admitted, one filled, and the broker independently rejected the second on the changed position. A separately injected insufficient-funds rejection with a lost reply reconciled to the exact rejection disposition before further dispatch. [Reducer](../src/execution/evidence.rs) · [Exact oracle](../src/execution/tests.rs) · [Guarded exits](../src/execution/expanded_tests.rs)

Intake uses account-first locking, verifies a scoped grant and resolves replay before applying the new-command budget. Same-key same-content retries return the same receipt. Different content conflicts. The per-order partial unique index prevents concurrent mutations on one order. The account gate protects uncertain external effects and shared position/financial constraints. Its refusal during an ordinary armed attempt is conservative. The process mutex also serializes send and reconciliation within an engine, and the database fence must survive worker replacement. Across accounts, admission can proceed independently. Disablement and grants are checked again at the sender before external submission. An already in-flight request remains an uncertain external boundary. Independent cancellation control can remain enabled when placement and amendment are disabled. Reconciliation continues regardless of that placement setting. [Worker](../src/execution/worker.rs) · [Storage](PHASE_4_EXECUTION_STORAGE.md)

Earlier test-only bounded admission behind an armed command achieved 200/200 offers and 5.88 ms intake P99 at nominal 100/s. At 200/s it accumulated 178 queued commands with dispatch age P99 1.676 s. Armed-only refusals improved while the work still saturated, and introducing the queue lengthens financial terms exposure. The implementation keeps the existing conservative policy. Revisit per-order or parallel dispatch when isolated Linux profiles identify the ownership boundary as a measurable limit and a broker contract proves safe concurrent exposure, position guards, mutation recovery and bounded waiting. [Prior admission experiment](PHASE_4_EXPANDED_EXECUTION.md)

## Storage and uncertain recovery

Forward migration `0003` adds a database-origin binding and subscriber state. Installing the migration leaves mutation admission closed. The isolated test initializer binds a clean execution store using the PostgreSQL cluster system identifier and database OID. The runtime role can check the binding and has no rights to establish or change it. New acceptance, dispatch arming and the immediate pre-send fence check it. Same-content replay is still readable. Accepted commands from a logically restored copy can enter read reconciliation without pretending an attempt was present in the backup. Broker facts still go through the same reducer. Negative or ambiguous reads leave explicit uncertainty and bounded escalation. [Migration](../execution-migrations/0003_origin_and_subscribers.sql)

`pg_dump` and `pg_restore` preserved exact row fingerprints for all 18 execution tables, including commands, orders, fills, immutable evidence, grants, idempotency, pending and escalated commands, outbox and independent subscriber checkpoints. A command pending at backup was executed by the independent broker after the snapshot. The restored copy denied new admission, kept dispatch idle, recovered the actual broker outcome by authoritative read and left broker order and mutation counts unchanged. A checkpoint acknowledgement survived restoration while a wrong principal remained blocked. The isolated backup was 428,512 bytes and took 561 ms to dump and 1,977 ms to restore. The fixture includes the local catalog; the 18-table digest specifically covers the execution schema. [Restore fixture](../src/execution/restore_tests.rs)

The binding detects logical restores that change either identity. Physical copies and some PITR or standby promotion paths can preserve both. They require an out-of-database network and credential interlock, an authoritative cross-session ledger reconciliation and an owner-reviewed recovery procedure before writes resume. No generic rebind or reopen operation is exposed. An original running deployment or other authorized system may keep sending while a backup is being reconciled, so independent verification must cover effects after the recovery point. Broker history coverage must include every still-uncertain command. Durable consumers must also deduplicate resumed event IDs after a restore and reconcile any state newer than the snapshot. Off-host storage, RPO/RTO, failover and physical-loss guarantees remain open.

Process faults covered local atomic acceptance rollback, a worker exit before send, an exit after broker commit before local record, PostgreSQL immediate restart, lost accept/reject/amend/cancel replies, duplicate and contradictory evidence, late reports, a missed report on stream replacement and inconclusive lookup escalation. Write fencing to the authoritative venue, simultaneous failover, cross-session completeness and production credential revocation require later independent qualification. [Worker fault fixture](../src/execution/tests.rs) · [Protocol recovery](PHASE_4_BROKER_EVALUATION.md)

## Outbox and performance

Each account-facing subscription binds a durable ID to an operator-provisioned tenant, account and principal. Claims and acknowledgements check current `may_read` listing grants. The versioned event carries a stable ID and per-order sequence. Each subscriber advances independently and acknowledges only the next sequence with a current lease. Two subscribers received the same event with distinct claim tokens, and grant revocation, cross-account/principal access, a stale ACK and an oversized batch failed closed. A real child publisher exited after committing a claim; lease expiry made the same event available, and a replacement claim advanced its checkpoint. Application is at least once and per-order ordered. Network delivery and client-side apply/ack need an authenticated service contract. [Outbox code](../src/execution/outbox.rs)

Up to 64 events and 60 seconds per claim are allowed. One claim per order is in flight within each subscriber. The existing trusted internal drain still controls execution admission backpressure and is separate from scoped subscriptions. The scoped scan and sparse cursor table grow with order history. Retention, replay horizon, subscription count and per-client network/resource limits need qualification before service exposure. No notification mechanism was installed. Polling remains backed by durable rows and reclaims on lease expiration. A wake-up hint may be evaluated if record-to-claim delay still governs under representative load. A hint must never replace durable cursor recovery.

### Windows release evidence

The final release measurements are from a Windows loopback fixture on an AMD Ryzen 7 8845HS, 16 logical processors and approximately 15.3 GiB physical RAM. It uses PostgreSQL 18.6 with synchronous commit and fsync and eight synthetic accounts. The profile is an open-loop place-order diagnostic with one mutation worker and the trusted internal drain. Acceptance after actual dispatch starts immediately before calling the Rust engine and ends when the durable receipt is returned. Scheduled completion starts at the prospective send time and includes scheduler delay and declined responses where stated. Local SQL call timing includes SQLx, loopback, DB work and waking the task. Reported P99 stage samples need not refer to the same command. There is no production command network hop in the profile. [Fixture](../src/execution/profile_tests.rs)

The original grouped 100/s cell returned 189/200 offers with 11 busy refusals and a 207.42 ms acceptance P99. The matched earlier 100/s comparison improved from 15.77 ms to 12.82 ms and then 11.45 ms. The earlier 25/s control and optimization reached 66.17 and 74.55 ms, with a 137.66 ms repeat. At 200/s, 7.03 ms rose to 46.46 ms and then 15.22 ms, alongside queues above 100. These are short, variable Windows cells. Workload scheduling and catalog resolution both varied, and changed lock, dispatch and subscriber timing can shift contention. Neither the direction nor magnitude of a permanent regression can be attributed to a single operator from these samples. No relaxed validation, cached route evidence or weakened synchronous commit was adopted. [Baseline and earlier stages](PHASE_4_EXPANDED_EXECUTION.md)

| Run | Offered rate | Accepted / offered | Armed refusals | Durable acceptance P50 / P95 / P99 ms | Scheduled P99 / scheduling P99 ms | Peak queue / dispatch age P99 ms | Delivered events / sink P99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 25/s | 75/75 | 0 | 4.33 / 24.99 / 116.48 | 117.56 / 14.79 | 4 / 151.96 | 225 / 141.89 |
| B | 25/s | 75/75 | 0 | 4.31 / 71.70 / 131.09 | 131.74 / 15.71 | 2 / 139.60 | 225 / 28.76 |
| A | 100/s | 200/200 | 0 | 3.30 / 4.95 / 6.98 | 16.84 / 12.06 | 3 / 27.66 | 600 / 20.39 |
| B | 100/s | 192/200 | 8 | 3.37 / 5.89 / 16.39 | 16.34 / 8.76 | 8 / 101.51 | 576 / 20.18 |
| A | 200/s | 250/280 | 30 | 3.83 / 16.06 / 51.13 | 51.31 / 6.36 | 130 / 1,134.42 | 750 / 61.00 |
| B | 200/s | 251/280 | 29 | 3.42 / 5.64 / 9.31 | 11.36 / 5.96 | 108 / 922.93 | 753 / 51.15 |
| Slow consumer | 100/s | 179/200 | 21 | 4.00 / 89.91 / 167.65 | 159.70 / 6.14 | 40 / 417.73 | 537 / 528.18 |

For each accepted offer there was one durable command, one arm, one broker acknowledgement, one authoritative mutation, one broker report and three ordered outbox events. Validation rejections and unknown outcomes were zero in these cells. The independently checked normal matrices attributed 525 and 518 orders exactly. Every slow-consumer event reached the durable sink, including successful replay after one withheld acknowledgement per cell. Two seconds of offers at 100/s yielded a complete run and a repeat with eight refusals. The 200/s cells accumulated over 100 queued orders and near-second or greater dispatch age. The evidence supports local diagnostic use and short 25/s cells without refusal, with severe variable tails even at that rate. It establishes neither the 10 ms P99 objective across repeats nor a sustained envelope at any rate.

An extended 30-second schedule at 100 offers/s admitted and applied 2,762 of 3,000 offers. All 238 refusals were associated with an armed account. Final dispatch drained by 33.62 seconds, about 82.2 completed mutations/s including drain. The sampled queue reached 280, dispatch-age P99 reached 3.61 s, and durable acceptance P50/P95/P99 was 5.72/10.02/37.76 ms. Scheduled P99 was 39.51 ms with 2.31 ms scheduling P99. The sink committed all 8,286 required events with 10.31 ms event age P99. The independent oracle matched all 2,762 orders with zero duplicate mutations. WAL grew 45.61 MB cluster-wide. The Rust fixture peaked at 25.75 MiB working set and 16.33 MiB sampled private memory, with 6.38 s user and 12.33 s kernel CPU. This profile shows accumulating dispatch backlog and misses a steady 100/s envelope despite eventually applying all admitted commands.

| Acceptance stage P99 in ms | 25/s A / B | 100/s A / B | 200/s A / B |
| --- | ---: | ---: | ---: |
| Canonicalize and hash | 0.05 / 0.09 | 0.02 / 0.02 | 0.02 / 0.01 |
| Acquire connection / begin | 40.07 / 44.78 · 0.73 / 1.22 | 0.47 / 0.54 · 0.30 / 0.41 | 0.58 / 0.39 · 0.30 / 0.40 |
| Account lock / authorization | 5.05 / 4.74 · 4.15 / 3.53 | 0.51 / 2.59 · 0.34 / 0.54 | 9.28 / 1.77 · 0.60 / 0.37 |
| Idempotency / admission budget | 6.16 / 7.57 · 11.75 / 12.93 | 0.34 / 0.47 · 1.17 / 2.18 | 0.45 / 0.30 · 1.96 / 1.74 |
| Resolution and authoritative catalog query | 45.96 / 52.66 | 1.27 / 10.61 | 43.06 / 1.31 |
| Financial normalization | 0.006 / 0.036 | 0.003 / 0.003 | 0.002 / 0.002 |
| Order / command / outbox inserts | 10.42 / 14.26 · 10.08 / 2.73 · 10.57 / 13.93 | 1.37 / 1.89 · 0.70 / 1.03 · 0.65 / 0.85 | 2.72 / 1.15 · 0.81 / 0.84 · 0.90 / 0.69 |
| Synchronous COMMIT round trip | 7.07 / 3.81 | 2.96 / 0.81 | 5.86 / 5.57 |

At 25/s, acquire and resolution expanded along with several unrelated SQL stages. At 100/s B and 200/s A, resolution dominated several accepted-command tails while brief lock and scheduling spikes also appeared. At 100/s the worker's arm/fence/broker/persist P99 was 6.01/1.60/1.88/5.07 ms in A and 14.88/2.46/1.74/10.56 ms in B. Across both normal runs the execution database activity sample peaked at 10 connections and two backends waiting on locks. Cluster-wide WAL position grew about 1.28–1.31 MB at 25/s, 3.23–3.36 MB at 100/s and 4.09–4.10 MB at 200/s. WAL includes both execution and broker/sink activity. A focused 100/s resource run accepted 194/200 and delivered 582 events. Across 84 samples the Rust fixture peaked at 13.09 MiB working set and 3.45 MiB sampled private memory, with 406 ms user and 656 ms kernel CPU. This excludes PostgreSQL process usage. Device write/flush time, server-only SQL resolution and OS scheduling contribution inside individual calls remain unmeasured. The laboratory timer starts after command struct construction. HTTP parsing and response delivery need a real service path. The storage query already uses SQLx prepared statements and bounded pools. A catalog cache or batched acceptance still needs evidence of correct route freshness and equivalent durability before adoption.

`record_to_claim` includes commit visibility, scheduling/polling and claim work. The recorded timestamp precedes COMMIT. The timed claim is a SQL round trip. Sink transaction includes local SQL serialization, exact projection write and COMMIT. ACK time is a separate request. In the normal 100/s cells, record-to-claim P99 was 19.19 and 19.44 ms, nonempty claim P99 was 1.75 and 1.97 ms, sink transaction P99 was 1.60 and 1.77 ms, and ACK P99 was 0.91 and 0.89 ms. With the deliberate 25 ms pause per batch, the corresponding P99 rose to 489.39, 24.08, 5.00 and 1.15 ms. The forced 700 ms lease recovery can delay later events on one order even when the sink processes other orders. Batch P99 and event P99 are separate samples. This experiment has no event delivery network serialization or TLS. The separate broker protocol profile measures codec and loopback transport costs. The scoped subscriber tests exercise independent cursors and real process exit, while the latency matrix measures the trusted drain only. A continuous multi-subscriber load envelope remains open.

### Broker protocol repeat

The final release repeat matched 50 orders exactly with zero duplicate mutations. Both cold and reused connections received 33 successful correlated replies. Reuse avoided 31 TLS handshakes and reduced request-through-reply P99 from 52.16 to 14.31 ms. WebSocket dispatch-to-receipt P99 was 126.57 and 155.90 ms respectively, with 24 reports per arm. Restoring one missing update via authoritative read took 40.52 and 33.05 ms, one sample per arm. The repeat supports prioritizing reuse for the next evaluation and shows separate variability in the report stream. Proposed ADR 0009 retains authenticated WebSocket plus authoritative reconciliation and leaves permanent broker/protocol adoption to the owner. [Protocol fixtures and earlier comparison](PHASE_4_BROKER_EVALUATION.md) · [Proposed ADR 0009](decisions/0009-partner-execution-protocol-evaluation.md)

## Integrated isolation and Linux qualification

The prior matched Windows co-run recorded quiet 184/200 with 169.06 ms acceptance P99 and 46.09 ms subscriber P99, versus 189/200 with 163.02 ms and 55.57 ms while the history and gateway processes overlapped. The sampled queue rose from 37 to 84 and dispatch-age P99 from 410.46 to 872.59 ms. Chart queries, capture, candle calculation, TimescaleDB compression and maintenance, and a live-market-data gateway fixture shared host resources during the bounded experiment. No statistical throughput or physical isolation claim follows from the brief overlap. The focused historical database stop recorded 184/200, 552 delivered events and 149.01 ms acceptance P99 while the independent history postmaster was absent. History later recovered 128 captured observations and verified the final observation, candle and checkpoint fingerprints. Maintenance/catch-up, chart traffic and market bursts were not separately attributable to individual execution tails. Execution and reconciliation use separate pools from history. Dedicated-host co-location, longer overload and rate envelopes remain open. [Co-run and outage evidence](PHASE_4_EXPANDED_EXECUTION.md)

The final code repeated the co-location comparison at 100 offers/s. Quiet completed 185/200 with 555 events, 144.40 ms acceptance P99, 21.88 ms sink P99 and a peak queue of 36. Co-located completed 188/200 with 564 events, 282.79 ms acceptance P99, 72.98 ms sink P99 and a peak queue of 69. Dispatch-age P99 rose from 404.72 to 712.99 ms. Execution matched the independent ledger in both runs. History finished its own exact aged-schema restore. The process overlap confirms contention was present in this trial. It gives no per-operation attribution to a particular history query or storage device.

WSL returned `Wsl/CallMsi/Install/REGDB_E_CLASSNOTREG`. A Docker command was unavailable. The repository has a pinned, private GitHub Phase 3 Linux workflow for history and no qualified Phase 4 execution runner. A free hosted allocation for this task could not be verified. No hosted workload was dispatched. Use an approved dedicated Linux host and the commands below for the first matched synthetic run, then repeat with an authorized isolated history workload, process-level CPU/memory and I/O tracing, and controlled pressure, outage and recovery. Profile executor scheduling, database locks and WAL/device sync separately. [Pinned history Linux workflow](../.github/workflows/phase-3-integrated-linux.yml)

### Reproduce on dedicated Linux

Use PostgreSQL 18 binaries and Rust 1.99.1 from the repository root as an unprivileged user. Choose a free loopback port. Run the block once per profile or regression on a freshly created temporary cluster. Default mode runs the crash and restore integration fixture. Setting `PARITY_EXECUTION_PROFILE=1` runs the release matrix. Setting `PARITY_EXECUTION_PROTOCOL=1` runs protocol recovery. The Bash commands are provided for an authorized Linux environment and remain unverified here.

```bash
set -euo pipefail
port=${PARITY_EXECUTION_LINUX_PORT:-55488}
lab=$(mktemp -d "${TMPDIR:-/tmp}/parity-execution.XXXXXXXX")
suffix=$(tr -d '-' < /proc/sys/kernel/random/uuid)
second=$(tr -d '-' < /proc/sys/kernel/random/uuid)
export PGPASSWORD=$suffix$second
export PARITY_EXECUTION_TEST_WRITER_PASSWORD=$(tr -d '-' < /proc/sys/kernel/random/uuid)
export PARITY_EXECUTION_TEST_BROKER_PASSWORD=$(tr -d '-' < /proc/sys/kernel/random/uuid)
export PARITY_EXECUTION_TEST_PGCTL=$(command -v pg_ctl)
export PARITY_EXECUTION_TEST_PGDATA=$lab/data
printf '%s\n' "$PGPASSWORD" > "$lab/password"
chmod 600 "$lab/password"
trap 'pg_ctl -D "$lab/data" -m fast -w stop >/dev/null 2>&1 || true' EXIT
initdb -D "$lab/data" -U parity_test_admin --auth=scram-sha-256 --pwfile="$lab/password"
rm -- "$lab/password"
printf "listen_addresses = '127.0.0.1'\nport = %s\nunix_socket_directories = ''\n" "$port" >> "$lab/data/postgresql.conf"
pg_ctl -D "$lab/data" -l "$lab/postgres.log" -w start
psql_cmd=(psql -X -w -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$port" -U parity_test_admin)
execution=parity_test_$suffix
broker=parity_test_$second
for database in "$execution" "$broker"; do
  "${psql_cmd[@]}" -d postgres -c "CREATE DATABASE $database"
  "${psql_cmd[@]}" -d "$database" -f bootstrap/roles.sql
done
"${psql_cmd[@]}" -d postgres -f tests/sql/runtime_roles.sql
"${psql_cmd[@]}" -d "$execution" -f tests/sql/execution_roles.sql
"${psql_cmd[@]}" -d postgres -c "GRANT CONNECT ON DATABASE $broker TO parity_test_broker"
export PARITY_EXECUTION_TEST_DATABASE_URL="postgresql://parity_test_admin:$PGPASSWORD@127.0.0.1:$port/$execution"
export PARITY_SYNTHETIC_BROKER_TEST_DATABASE_URL="postgresql://parity_test_admin:$PGPASSWORD@127.0.0.1:$port/$broker"
args=()
if [[ ${PARITY_EXECUTION_PROFILE:-0} == 1 || ${PARITY_EXECUTION_PROTOCOL:-0} == 1 ]]; then
  export PARITY_EXECUTION_BENCHMARK=1
  args+=(--release)
fi
cargo +1.99.1 test --locked "${args[@]}" --lib \
  execution::worker::tests::integrated -- --ignored --exact --nocapture | tee "$lab/execution.log"
```

Archive the profile JSON and safe metrics after the cluster stops. Record PostgreSQL configuration, service isolation, duration, distribution shapes, accepted/refused counts and outcome/queue ages. Use a separate host and scope for external qualification. This recipe uses only synthetic accounts and disposable credentials.

## Authorization and dependencies

The writer, catalog reader and broker ledger use distinct disposable roles. Account grants scope listing and action and are rechecked on dispatch and subscriber ACK. Registry setup needs administrator rights. Caller identities must already be authenticated by the trusted caller. `Engine::receive`, the background reconciler and the internal drain are privileged adapter interfaces. A public or untrusted service must prevent their direct use, provision credentials separately, enforce quotas and authenticate broker reports and subscriber callers. The test checks safe fixture role grants and exact outcomes. Production authentication, secrets lifecycle, logging review, broker event-source verification, penetration testing, bounded network limits and credential revocation still require the actual deployment surface. [Execution boundary](PHASE_4_EXECUTION_DOMAIN.md) · [Security and protocol evaluation](PHASE_4_EXECUTION_EVALUATION.md)

Refreshed RustSec advisory snapshot `c9f6c91a44dbad9d71742329e9df061279f9c4be` and audited four lockfiles. The root lockfile flagged `libsqlite3-sys` (`RUSTSEC-2026-0459`) and `rsa` (`RUSTSEC-2023-0071`). Both packages are absent from the resolved all-feature Windows and Linux target trees used here. Chrono 0.4.45 remains active and carries a maintenance warning (`RUSTSEC-2026-0543`) in the root and historical experiment. The distribution and messaging locks returned no findings. Assess active dependencies and advisories again for each deployed graph and certify calendar/time behavior before a Chrono replacement. Java interoperability passed and emitted the runtime warning about deprecated `sun.misc.Unsafe` use inside the existing Protobuf Java JAR. No dependency or lockfile changed. [RustSec advisory database](https://github.com/rustsec/advisory-db/tree/c9f6c91a44dbad9d71742329e9df061279f9c4be)

## Regression evidence and owner decisions

The final checkpoint stores fresh logs in `target/phase-4-final/`. Formatting, warning-denied all-target/all-feature Clippy, locked offline debug and release builds, 66 Rust tests, 15 experiment tests, all 167 exact PostgreSQL catalog labels, Java interoperability, the Phase 3 finite and continuous independent history oracles and the Phase 4 execution and protocol integration passed. The expanded and pre-existing performance, failed attempts and recovery evidence remain under `target/phase-4-expanded/` and the earlier phase directories. The final iteration retains failures from a deliberately replaced fixture catalog, an incorrect fixture-wide ordering assertion and a benchmark launcher and sampler correction. Integrity verification matched 14 catalog migrations, three historical migrations, two earlier execution migrations, 50 source artifacts, all 64 reference hashes and seven benchmark archives. [Expanded evidence](PHASE_4_EXPANDED_EXECUTION.md)

| Remaining category | Gate and minimum next action |
| --- | --- |
| Unfinished interfaces | Define scoped public command, projection, subscription and resume contracts with actual client auth, bounded network state and service-side deduplication. Keep the internal fixture isolated. Blocks partner-facing or production exposure. |
| Financial/recovery qualification | Certify source-authentic events, negative lookup completeness, client-reference uniqueness and historical repair. Prove physical/PITR mutation interlock, duplicate prevention across stale restore and operational guardrails. Blocks an authorized integration with actual financial effects and release. |
| Performance | Select the representative Linux workload and agree acceptance criteria. Measure longer stable schedules, mixed mutation kinds, subscriber counts and contention. The proposed 10 ms objective remains recorded. No supported production workload envelope established. |
| Infrastructure | Obtain a dedicated approved Linux server, profile CPU/shaping/DB/IO and run shared-resource and isolated resource trials. Agree execution RPO/RTO, off-host backup and cross-site recovery. |
| Protocol and partner | Review proposed ADR 0009. Obtain written scope, credentials and route/capability evidence for a named authorized partner. Evaluate FIX only if the partner can supply a profile supporting equivalent lifecycle and reconciliation. [Protocol recommendation](decisions/0009-partner-execution-protocol-evaluation.md) |
| Permissions and release | Obtain broker/data permissions, agree exact environments/accounts/listings/limits and operator response mechanisms. Phase 3's 100,000/s sustained and 500,000/s burst targets and earlier production gates remain open. [Operational risks](OPERATIONAL_RISKS.md) |
| Phase 5 | Review the proposed fixture-only entry, which depends on a narrower set of backend contracts. Any native implementation needs owner approval. [Phase 5 proposal](PHASE_5_ENTRY_PROPOSAL.md) |
