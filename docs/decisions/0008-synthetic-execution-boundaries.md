# ADR 0008 — Durable partner-broker execution and isolated synthetic evaluation

**Status** Accepted on 27 November 2026 for the first isolated synthetic DAY limit order, cancellation and amendment slice. The owner authorized implementation under this decision. Real brokerage connectivity, protocol selection, production performance commitments and deployment require separate approval. [Conditional entry](../PHASE_4_ENTRY_PROPOSAL.md)

## Decision

Keep the broker as the external order and trade authority. Parity records authenticated intent, scoped references, immutable broker evidence, which outcomes are uncertain, reconciled local state and durable business events. Reuse the existing Instrument Master UUIDs, temporal specifications, exact numbers and permissions boundary. Select no broker, protocol or new dependency at this decision.

Use a transactional PostgreSQL execution schema for the initial synthetic slice, with separate migration history, restricted roles, budgeted pool and per-account/order admission. Commit execution state and ordered outbox together. Record an armed attempt before external I/O and quarantine uncertain outcomes until source-backed reconciliation resolves them. A broker registration and exchange acceptance have their own evidence. A successful database commit says only which local transaction was durable.

Start with a single-listing DAY limit order and a separately versioned amend or cancel command through a deterministic mock. Keep first-slice execution independent of history availability, market-data sessions and their resource budgets. Later integration requires the applicable permission, semantics and measured safety review. [Domain and recovery](../PHASE_4_EXECUTION_DOMAIN.md) · [Storage and outbox](../PHASE_4_EXECUTION_STORAGE.md) · [Protocol and validation](../PHASE_4_EXECUTION_EVALUATION.md)

## Alternatives and revisit conditions

| Choice | Limitation or reason to revisit |
| --- | --- |
| Local module and transactional database | Fewer hops and direct catalog constraints. A shared transactional PostgreSQL server still has shared WAL, locks and failure domains. Extract when measured concurrency, containment or separate recovery objectives warrant the operational cost. Revalidate the identity and grant projection after extraction. |
| Direct broker-native order model versus normalized facts | Broker-specific semantics remain at the adapter and in evidence. A new native order family can demand explicit contract extensions. Adopt an extension only after recovery and financial invariants can describe the full provider outcome. |
| Blind retry or rely on an outbox for external order placement | Local transaction and business event delivery cannot prove an external effect. Preserve holds, explicit pre-send proof and documented broker idempotency/reconciliation. Revisit restrictions with bilateral proof of real deduplication and evidence retention, plus fault tests. |
| Polling, persistent HTTP, pushed updates and FIX | Recovery coverage, tail latency, session cost and support depend on the profile. Run the ADR 0004 matched evaluation before adoption. Use push with reconciliation if verified. Compare FIX only with an applicable profile or label any mock subset as such. |
| Third-party messaging or distributed workflow infrastructure | Extra delivery and failure surfaces need a demonstrated bottleneck and replay/ordering semantics. Start with ordered PostgreSQL outbox polling and revisit based on measured lag, database contention or independently deployed consumer requirements. |
| Proprietary OMS, RMS, funds, exchange gateway, clearing or settlement | The initial product integrates authorized brokers. A change of regulated authority or customer product model requires a separate owner and regulatory decision and a new reviewed architecture. |

The owner approved the limited implementation scope. Adopting connectivity or deploying against real accounts requires its own decision and evidence. Phase 3 open gates and the original roadmap retain their current status. [ADR 0004](0004-evidence-based-technology-evaluation.md) · [ADR 0007](0007-historical-storage-evaluation-gates.md) · [Original roadmap](../ROADMAP.md)
