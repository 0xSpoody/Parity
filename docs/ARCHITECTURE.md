# Parity architecture

## Runtime and storage boundaries

Use Rust with Tokio and SQLx. When HTTP is needed, use Axum over the same application services. Start with one deployable application organized by domain ownership, with independently runnable ingestion jobs when needed. A request should use in-process calls and one SQL transaction where the consistency boundary calls for it. Use set-based SQL, bounded batches, bounded queues, connection pools sized to measured workload, and explicit backpressure. Release a connection before waiting on an external provider. Avoid cloning large payloads and repeated serialization on hot paths. Optimize against profiles and measured round trips.

PostgreSQL owns the transactional and reference facts. A replaceable historical market-data repository holds observations and analytical projections independently of authoritative transactions. History uses stable Parity instrument and listing IDs and retains source identity, time semantics and adjustment policy. The initial historical engine is TimescaleDB 2.32.1 on PostgreSQL 18.7, selected after comparison with ClickHouse and QuestDB. [Storage boundaries](MARKET_DATA_STORAGE.md) · [ADR 0007](decisions/0007-historical-storage-evaluation-gates.md)

Market-data and execution providers are independent integration boundaries. The same company may offer both services, but keys, authorization, availability and outage handling must be scoped to the capability. A quote key or data entitlement cannot establish an executable route. Execution adapters translate provider-specific identifiers and statuses at the boundary. Application commands, positions and historical observations carry canonical identities and immutable facts relevant to reconciliation.

Reference and instrument publications commit behind a shared database lock. Canonical UUIDs, affected histories, the receipt, and the checkpoint share that atomic boundary. A durable catalog version supports consistent reader snapshots and cache invalidation. Large reference batches can hold the writer lock for a substantial period. Future execution events need their own outbox and authority rules. [Publication protocol](PUBLICATION.md) · [Reference ingestion measurements](PHASE_1D.md)

Phase 1B adds an offline Rust process with one SQLx connection per import. `input.rs` hashes and validates source artifacts and the verified crosswalk. `database.rs` handles permissions, scope, evidence and diagnostics. `catalog.rs` owns preparation, checkpoints, revision policy and publication. `reconcile.rs` resolves equities once per distinct ISIN and writes bitemporal listing changes in bounded SQL batches. `main.rs` provides the CLI. [Ingestion guide](INGESTION.md)

Phase 1D adds a reference CLI and keeps native file audit separate from synthetic publication. The reference writer reuses the evidence registry and catalog transaction. It resolves underlyings and stable continuation claims in sets and records specifications, listing terms, lifecycle and aliases in their existing catalog tables. [Reference ingestion](PHASE_1D.md)

## Future ownership and extraction

| Domain | Owns | Extraction constraint |
| --- | --- | --- |
| Reference and instrument | Calendars, instrument and listing identities, mappings and canonical histories | Preserve IDs and expose versioned lookup or projections. Replicate required facts when a separate process cannot afford a synchronous lookup. |
| Market observations | Series definitions, source observations, derived prices and adjustment policies | Persist market history independently and rebuild it from permitted inputs. |
| Execution | Order intent, provider routes, acknowledgments, fills and reconciliation | Keep the write path and latency budget isolated from ingest, queries and research. Keep provider authority explicit and fail closed when outcome is uncertain. |
| Portfolio | Positions and performance projections | Consume fills, movements and corporate-action facts. Make projections replayable and reconcile with external statements. |
| Financial ledger | Future authoritative postings, balances and reversals where applicable | Establish accounting invariants, settlement dates, currency precision and external reconciliation before accepting financial responsibility. |
| Customer and access | Authentication, authorization, accounts and audit | Use stable customer/account references. Minimize exposure of identity, personal and credential data to other domains. |

Keep each write in its owning module. Other modules use application interfaces, read models, or durable facts as appropriate. Establish transaction and authority boundaries before extracting services. Replace any cross-domain database dependency at extraction with a local projection, explicit API or versioned event. Measure capacity, failure isolation and independent deployment needs first. Use shadow comparisons, reconciliation and rollback plans before switching consumers.

## Versioned contracts

Introduce a versioned public HTTP contract such as `/v1` when needed. Serialize IDs as opaque strings, exact decimals as documented base-10 strings, instants with a UTC offset, and local trading dates as explicit date fields with calendar context. Document currency, quantity units, precision, timestamp meaning, error codes, retry behavior and idempotency for each relevant operation. Keep provider DTOs out of public responses.

Within a major version, changes must remain compatible for existing clients. Prefer optional additive fields, preserve semantic defaults, and document handling of unknown enum values before extending them. Treat changed units, identity scope, required fields, precision semantics, and status transitions observed by clients as potentially breaking. Introduce a new version for incompatible changes, publish a deprecation interval, and exercise compatibility with contracted examples and consumer tests. Internal database migrations use expand, backfill, and contract when old and new application versions overlap.

## Durable business events and transactional outbox

Future execution and finance transactions must persist authoritative local state changes and their outbox records in the same database transaction. Include a stable event ID, aggregate ID, per-aggregate sequence, event type and schema version, business-effective and recorded instants, source authority and correlation or causation metadata. Keep immutable payloads as small as possible. Preserve critical acknowledgments, fills, rejects, corrections and balance movements across retries, outages and deploys.

Assume at-least-once delivery. A dispatcher may crash after publish and before marking a row complete. Deduplicate per consumer by event ID and use unique operation keys for command idempotency. Define ordering per aggregate, replay, retention, explicit poison-event handling, alerts on lag and missing sequences, and reconciliation against provider or accounting records. Design tests for crashes before and after commit and before and after acknowledgment. For uncertain provider outcomes, reconcile using provider IDs and idempotency keys before retrying an external action. An outbox cannot make an external order atomic with a local SQL commit.

No event delivery path or ledger is needed by Phase 1A. Revisit design and storage when the first durable execution or financial write is specified. See [decision records](decisions/0001-foundation-boundaries.md) for other revisit criteria.

## Synthetic execution boundary

The first synthetic execution slice uses a separate plain PostgreSQL schema and migration history alongside the authoritative catalog. A restricted role reads canonical identity and temporal facts under the immutable runtime catalog and a version fence. Local intent, the order transition and the outbox commit together. The command worker records one immutable armed attempt with its canonical request digest before asking the independently persisted synthetic broker to act. No transaction spans a broker call. Account, command and evidence scopes fence projection updates. Broker reports apply through their verified contiguous frontier. An inherited arm, lost response or insufficient evidence requires read-only reconciliation and can keep the account held for escalation.

The outbox delivers local business facts through an ordered, lease-fenced replay boundary. It carries no authority to repeat a broker mutation. Report ingestion and reconciliation remain available when an account is disabled for execution. No command, storage or recovery path connects to history or market data. The synthetic isolation fixture runs without a history database. A shared production catalog/transactional-server topology still needs representative isolation and recovery evidence. [Implementation and evidence](PHASE_4_SYNTHETIC_EXECUTION.md) · [ADR 0008](decisions/0008-synthetic-execution-boundaries.md)

The expanded synthetic profile keeps order type, product, validity and permanent listing identity separate. Broker-observed activation and actual execution are distinct reports. The forward execution migration preserves old limits while allowing absent limit and trigger fields where the order type requires it. Expanded outbox payloads are versioned separately. New submits and amendments can be disabled while a known, authorized broker order remains cancelable under its own control. An unknown mutation remains held for read-only reconciliation. Account balances, holdings, margins and positions retain broker provenance. [Expanded implementation and evidence](PHASE_4_EXPANDED_EXECUTION.md) · [Protocol evaluation](PHASE_4_BROKER_EVALUATION.md)

## Listed derivative reference data

The scoped derivative publisher resolves registered products and underlyings before reusing the existing contract, listing and publication paths. Unit registries and delivery terms are canonical reference facts. Public listing verification and source access controls remain adapter responsibilities. [Phase 1F implementation](PHASE_1F.md)

## Runtime instrument catalog

A read-only repeatable-read projection builds one immutable generation and atomically publishes it through `ArcSwap`. Readers pin a generation to resolve permanent identifiers, scoped provider keys and current terms. Dense process-local IDs are scoped by generation. Reference consumers check age and effective boundaries, and source-use and operation authorization remain outside the projection. [Phase 1G architecture and API](PHASE_1G.md)

## Real-time market observations

The in-process Rust engine accepts typed observations from provider adapters. The adapter resolves and copies canonical IDs, precision, validity and the catalog generation at subscription time. The writer uses generation-scoped subscription slots and one source per lane. Readers copy a quote from its shard or read a bounded depth snapshot. Catalog access and refresh stay on the control path. Live processing has no dependency on PostgreSQL, HTTP or historical storage. [Phase 2A engine](PHASE_2A.md#design-and-module-boundaries)

The Kite Connect V3 adapter translates documented binary packets into provider-neutral quote images and applies them inline. It confirms a subscription on its first valid image for the requested mode. A new socket and catalog binding isolate old observations after a disconnect or identifier change. Fixed five-level depth images establish the visible book, while the absence of exchange sequence numbers limits continuity verification. [Phase 2B architecture and recovery](PHASE_2B.md#adapter-architecture)

Loss-sensitive state follows the declared sequence scope. Gaps, invalid incremental depth and ingress overload invalidate the affected read views. Recovery requires a valid same-source snapshot or a new connection and renewed subscriptions. Downstream consumers can enqueue independently and detect a loss of continuity. Current state and the downstream event stream have separate guarantees. A historical consumer needs explicit retention rights, its own bounded write path and a policy for replay or gaps. [Recovery and sizing](PHASE_2A.md#sequencing-recovery-and-backpressure) · [Historical storage evaluation](MARKET_DATA_STORAGE.md)

## Candles and market statistics

The analytics writer consumes typed normalized observations by exact subscription lease. It owns independent series for explicit trades, observed last prices, indexes, reference prices and published provider history. Session boundaries come from immutable dated calendar windows. Current candle reads copy a single record. Bounded range queries copy one consistent series edition. The correction journal supports exact recomputation within the retained evidence, and the publication contract carries revisions, tombstones and gaps. Persistence and client encoding remain separate. [Phase 2C architecture](PHASE_2C.md#engine-and-data-contract)

Future technology choices follow the approved workload-specific sequence. Preserve output equivalence and independently test resource saturation, portability and recovery before adoption. [Technology evaluation decision](decisions/0004-evidence-based-technology-evaluation.md)

## Distribution boundary

The Phase 2D-R experiment is outside the application dependency graph. The implemented gateway projects authorized market-state and analytics events, pins a catalog generation, indexes subscriptions and manages bounded delivery. Application sequences, acknowledgement and snapshot recovery are part of its delivery contract. Durable replay for missed required events remains an owning-domain responsibility. [Distribution decision](decisions/0005-distribution-transport-and-encoding.md) · [Phase 2D-R measurements](PHASE_2D_R.md)

Phase 2D implements the gateway with the existing Tokio runtime, binary WebSocket over certificate-verified TLS, and Protobuf. The subscriber directory, entitlement capability, per-client mailbox and versioned frame are separate from the market-data and candle engines. One snapshot watermark orders dictionary installation and initial state against later publications. Isolated TLS listener access is synthetic-only. [Gateway implementation and verification](PHASE_2D.md)

Phase 2E keeps publication and subscription changes under one state owner. Within each client's bounded mailbox, a newer display image can replace an older image for the same topic until a required message establishes a boundary. Required messages may reclaim queued display space. Exhausting the required budget invalidates the affected session and requires a fresh scoped snapshot. The same authorization revision fences both pending and live delivery. [Publication and messaging decision](decisions/0006-gateway-publication-and-messaging.md) [Operational risks](OPERATIONAL_RISKS.md)

## Historical storage evaluation

History groups observations and candle revisions by permanent financial identity and source context. The owner approved a first integrated slice on isolated development infrastructure using synthetic data. Its persistence path is independent of the live writer and owns bounded capture, replay, database acknowledgement and explicit gaps. Authorized live use and production qualification retain their separate gates. [Phase 3R report](PHASE_3R.md) · [Phase 3 entry amendment and slice](PHASE_3_SLICE.md)

The isolated continuous path publishes synced checksummed segments, drains over an independent connection, and reclaims segments after database confirmation and a synced local witness. The finite journal remains available for original slice replay and regressions. The internal reader binds the request, account, grant, retention generation and publication watermark to a signed cursor. The source catalog remains the grant authority. [Continuous history](PHASE_3_CONTINUOUS.md) · [Core history](PHASE_3_CORE_HISTORY.md)

The owner approved TimescaleDB for isolated synthetic development. The service uses a separately budgeted history instance. A future replacement must preserve exact precision, immutable identities, retained editions, replay compatibility and explicit source entitlement. The integration and deployment gates retain their approved scope. [Storage decision](decisions/0007-historical-storage-evaluation-gates.md)

The hosted runner evaluates disposable historical databases behind the standalone experiment crate. It uses synthetic inputs, ephemeral credentials and scoped loopback listeners. Hosted artifacts contain bounded evaluation records and configuration templates. Production storage and canonical source access are separate decisions. [Hosted workflow runbook](PHASE_3R_GH_RUNBOOK.md)

The integrated history database has opt-in synthetic maintenance with transaction-scoped shared reader and writer admission and exclusive conversion or expiry admission. The class-scoped expiry receipt advances the retained frontier and invalidates prior cursors. Raw amendments use independent immutable observation identities with a durable predecessor fence. Rollout gates include approved data deletion across audit and backup stores, held-record policy, exact rebuilds for source corrections and representative Linux qualification. [History lifecycle](PHASE_3_LIFECYCLE.md)

The final synthetic reconstruction uses the existing analytics engine on a bounded, sealed historical window. Raw amendment lineage and retained calendar inputs determine the new candle editions. Atomic publication fences the stream visibility and each prior candle edition. Same-feed verification sends the normalized event to both the existing gateway and optional durable history. Storage and live writers keep their established authority boundaries. [Engineering closeout](PHASE_3_FINAL.md)

### Final synthetic execution boundary

The execution store uses the authoritative catalog to pin route evidence and exact quantity and price terms. Local command intake commits the receipt, projection and outbox together. Broker-attributed reports enter the same reducer during normal processing, gap recovery and restored-state reconciliation. Runtime grants authorize business operations. Distinct catalog, execution and broker roles and pools preserve their operational boundaries. [Phase 4 final review](PHASE_4_FINAL.md)

Scoped subscribers independently acknowledge each order's durable sequence. A logically restored execution store remains closed to new mutation admission and dispatch while authoritative reads can reconcile stale commands. Physical recovery needs an independent mutation interlock. The first partner protocol profile remains a proposal and the native Android entry remains conditional. [Execution storage](PHASE_4_EXECUTION_STORAGE.md) · [Proposed ADR 0009](decisions/0009-partner-execution-protocol-evaluation.md) · [Conditional Phase 5 entry](PHASE_5_ENTRY_PROPOSAL.md)

### Native Android fixture boundary

The native fixture uses a single Kotlin and Compose activity, app-private watchlists of permanent listing IDs and isolated session-scoped live state. A local TLS-only adapter in the existing Rust gateway reads the synthetic runtime catalog and serves the existing binary WebSocket schema. Android owns presentation and subscription recovery. The established backend services retain financial authority. [Assignment 1](PHASE_5_ASSIGNMENT_1.md) · [ADR 0010](decisions/0010-native-android-fixture-architecture.md)

The chart fixture reads exact TimescaleDB editions over a bounded versioned HTTPS route and receives authoritative live updates through the existing WSS subscription. The separate historical authority controls chart display. Android reconciles revisions in bounded transient state. A shared Android Canvas painter runs under a provisional Compose host and a replaceable View host. Display aggregation, indicators and screen coordinates remain presentation data. Customer historical and execution surfaces retain their separate acceptance gates. [Assignment 2](PHASE_5_ASSIGNMENT_2.md)

## Account identity

PostgreSQL owns permanent user identity, credentials, device sessions, revocation and security events in the separately versioned identity schema. Financial principals remain independently provisioned and the financial domains retain their existing book, execution and source grants. The identity pilot uses the gateway executable with its own loopback listener and database roles, and the native pilot has a separate application ID. [Identity implementation and limits](IDENTITY_SECURITY.md)
