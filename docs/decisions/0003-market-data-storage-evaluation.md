# ADR 0003 — Keep market history replaceable and benchmark the candidates

**Status** Accepted storage boundary. Historical engine selection is deferred.

**Context** Parity needs auditable financial identity and transactions, while future high-volume observations and historical analytical reads have different storage and latency requirements. Phase 1D-P measurements profile reference-data writes and do not measure market ticks or charts.

**Decision** Keep Rust and Tokio, use Axum when HTTP APIs are introduced, and keep SQLx and PostgreSQL for authoritative relational data. Use stable canonical IDs and explicitly versioned observation and projection semantics for historical storage. Evaluate ClickHouse first as the leading analytical candidate and benchmark TimescaleDB as the alternative against the same correctness, latency, durability and recovery criteria. Keep future process-local Rust state rebuildable from committed catalog versions and permitted observations. Evaluate DuckDB and Parquet for offline work and Redis, Kafka or NATS only against separate workloads with independently justified requirements.

**Consequences** Cross-store joins use permanent keys and explicit freshness or as-of semantics. Derived historical data can be rebuilt independently from approved replay inputs. Running multiple stores would increase operational and recovery obligations. Store-specific merge, compression and aggregation behavior can complicate corrections. Phase 1E engineering can proceed without committing to an engine. Access to real inputs, production capacity and operating budgets are separate decisions.

**Reconsider when** Feed permissions, representative sample sizes, expected ingestion bursts, query shapes and retention targets are known. Approve an engine only after correctness, capacity, migration, recovery and cost gates pass. The evidence must cover raw observations and corrections as well as derived projections. [Evaluation protocol](../MARKET_DATA_STORAGE.md)
