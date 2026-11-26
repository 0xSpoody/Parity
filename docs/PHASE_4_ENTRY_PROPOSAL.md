# Proposed Phase 4 entry conditions

**Status: proposal for owner review.** Phase 4 has not been started. Current Phase 3 certification remains open. Independent synthetic execution evaluation could be authorized separately without changing the original Phase 3 gates.

## Recovered requirements

- The original product brief starts with authorized third-party brokerages in India and keeps the domain suitable for a future regulated brokerage boundary. Identifiers, venues, currencies, scales, schedules and settlement conventions remain canonical and extensible. Market-data provider mappings and grants are separate from authorization to place an order.
- ADR 0004 assigns comparison of broker-neutral adapters, persistent connections and FIX compatibility where supported. It requires an equivalent closed-loop fixture, independent verification, scheduled and observed timing and operational evidence before any technology adoption.
- Durable authorities for execution and financial transactions stay in PostgreSQL. The independent history store remains replaceable. The approved transactional-outbox direction requires an atomic local state change and event, stable event and aggregate identity, aggregate ordering, schema version, source authority, effective and recorded time and correlation.
- Existing approved records do not specify approved brokers, support for a particular order type or stop-loss semantics, nor an approved Phase 4 hosting or live rollout. The retrieved requirements are the original product brief, existing catalog contracts, documented authority and all applicable ADRs. [Roadmap](ROADMAP.md) · [Evidence-based evaluation](decisions/0004-evidence-based-technology-evaluation.md) · [Financial and event ownership](ARCHITECTURE.md)

## Proposed synthetic entry

1. Obtain explicit owner approval of scope, recovery gates, synthetic-only data and isolation. Document which licensing and live integration gates must remain in force. The synthetic program would not depend on historical service availability.
2. Use effective and recorded catalog terms, listing identity, financial specification, tradability and session/calendar context. Require an explicit execution-purpose provider mapping and independent account/venue permission. Stale, unknown and conflicting routes fail closed.
3. Evaluate broker-neutral intents and state transitions that keep Parity's local order identity and idempotency key distinct from broker-assigned identifiers. Define a conservative uncertain-acknowledgement state, reconcile with an authorized broker lookup and apply broker-confirmed fills exactly once under a durable replay key.
4. Evaluate persistent and request-driven connections and supported FIX variants against the same synthetic acknowledgement and fill script. Provider terms, credentials, versions, session sequencing and integration support must be established before any actual connectivity.
5. Isolate the transactional outbox, emulator resources and failure tests from current state, gateway and history. Measure end-to-end acknowledgements, uncertain-state resolution, ordering and shutdown. Keep numerical budgets and production rollout subject to separately approved verified requirements.

No proposal approves live execution, changes an existing gate or authorizes implementation before an owner decision.
