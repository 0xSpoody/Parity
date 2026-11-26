# ADR 0004 — Evaluate technologies against the workload

**Status** Accepted. Each phase authorizes evaluation in its own scope. Adoption requires a separate decision backed by measured results.

| Phase | Evaluation |
| --- | --- |
| 2C | AoS versus SoA, scalar versus SIMD, and independent versus hierarchical incremental aggregation |
| 2D | Binary WebSocket versus QUIC, Protobuf versus SBE, and other appropriate compact binary encodings |
| 2E | Tokio channels versus bounded ring buffers, Linux profiling and endurance testing |
| 3 | ClickHouse versus TimescaleDB versus QuestDB |
| 4 | Broker-neutral adapters, persistent connections and FIX compatibility where supported |
| 5 | Canvas/Skia versus custom GPU rendering, including OpenGL ES, Vulkan and wgpu where justified |
| 6 | Incremental portfolio accounting versus repeated calculations |
| 7 | Arrow, Polars, DuckDB and vectorized analytical execution |
| 8 | Allocators, io_uring, kernel tuning, replication and horizontal scaling |

Keep financial identity, validity, precision and lifecycle semantics stable across implementations. Keep transport, serialization, historical storage and rendering replaceable at their existing boundaries. Specify output equivalence, resource limits, acceptable data loss and recovery conditions before comparing candidates. Evaluate steady load, bursts, supported failure modes, portability, operations and migration cost with the same input. Measure queueing and scheduled end-to-end latency separately from time inside the candidate. Record the hardware, sample shape, data permissions and unverified claims.

Prefer the simplest implementation that meets the documented envelope. Keep in-process paths direct when profiling gives no reason for an extra layer. Defer candidates when representative data or infrastructure is unavailable. Revisit a choice when a measured issue exceeds the agreed envelope or correctness, permissions, recovery or operating requirements change. Preserve the historical store evaluation and the transactional ownership in PostgreSQL. [Storage architecture](../MARKET_DATA_STORAGE.md)

The Phase 2E comparison and the criteria for revisiting bounded queues and fan-out ownership are recorded separately. [Gateway publication and messaging](0006-gateway-publication-and-messaging.md)

Phase 3R records the candidate versions, equivalent financial fixture and decision gates for the historical-store comparison. [Historical storage evaluation gates](0007-historical-storage-evaluation-gates.md)
