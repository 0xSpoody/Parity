# ADR 0005 - Binary WebSocket and Protobuf for the initial distribution gateway

**Status** Recommended after Phase 2D-R. Implementation requires separate scope. The [technology evaluation policy](0004-evidence-based-technology-evaluation.md) still applies.

## Decision

Use binary WebSocket over TLS 1.3 with `tokio-tungstenite` as the initial server adapter and Protobuf as the first versioned encoding. Evaluate `tokio-websockets` as a drop-in candidate with the same contract. Keep Quinn with reliable streams and an optional replaceable display lane as a conditional candidate. When QUIC is evaluated on a client, retain binary WebSocket with the same application controls as the fallback after UDP failure or missing QUIC features. Reconnect with a fresh session and snapshot on either adapter.

Reuse the existing catalog, market-state and analytics boundaries. Use sparse postings indexed by a generation-scoped integer key, independently bounded connection queues, and immutable encoded payloads shared by clients with identical delivery contexts. Preserve reliable events across batching. Coalesce complete display images only after financial aggregation. Make gaps, acknowledgements and recovery explicit in the application protocol. [Architecture and evidence](../PHASE_2D_R.md#implementation-design)

## Evidence

Both WSS libraries and all-stream Quinn completed the matched 100-client Protobuf workload. Windows loopback reliable p99 was 2.04 ms for tungstenite, 1.76 ms for tokio-websockets and 24.63 ms for Quinn streams. Quinn had a lower median and lower average CPU across both endpoints, with higher RSS and wider latency spreads. In the equivalent latest/required mix one Quinn attempt reached 99/100 and two repeats reached 100/100. WSS and hybrid QUIC each verified reliable continuity in 1,500 reconnecting sessions during their bounded endurance runs. Hybrid delivered display traffic under a lossy contract, so it had fewer reliable events per round. At the 500,000-record/s burst both adapters exceeded the shared harness queue envelope. At 200 ms nominal RTT the lower-rate hybrid run completed all eight reliable sessions with a 1.889 s reliable p99. [Matched results and failure attribution](../PHASE_2D_R.md#results)

For eight rows Protobuf averaged about 344 application bytes, versus 900 for reference-generated SBE and 892 for the private control. The WSS end-to-end measurements retained a similar footprint advantage. SBE and fixed-width encoding consumed less codec time. Protobuf and SBE both passed JVM interoperability. The wire footprint, tail results and maintenance cost of one portable schema support Protobuf for the initial contract. Binary WSS is the initial operating baseline. These trials leave capacity, physical mobile behavior and the secure deployment design to separate verification.

## Alternatives

- `tokio-websockets` completed the same reliable workload with similar bytes and tail latency. A representative Linux mixed-load gain and mobile soak would justify changing the server adapter.
- Quinn enables independent streams and recoverable display datagrams. The Windows results show different median and tail behavior, including datagram loss. Shared connection congestion persists. Linux packet impairment, UDP fallback, network migration and physical Android evidence are needed.
- FIX SBE generated interoperable Java and Rust codecs and improved codec throughput on this fixture. The fixture's uniform SBE rows used more bandwidth than Protobuf. Revisit equivalent, typed SBE templates when live-shaped workload profiles identify serialization CPU as the dominant cost. Keep the existing Rust domain types independent of generated code.
- The private fixed-width control was also quick to encode and decode. It adds format ownership and evolution work and has a similar footprint to the evaluated SBE layout. Retain it as an experimental reference.

## Consequences and revisit conditions

A WebSocket connection orders all frames over TCP. Limit batch size and write quantum and prioritize control before a write starts. A separate logical stream on the same TCP socket cannot overtake a stalled write. Revisit if a representative Linux or mobile workload breaches the freshness budget despite bounded scheduling, or if practical UDP coverage and a repeatable QUIC improvement justify a second adapter.

Protobuf brings compact payloads at the cost of allocations and validation. Reserve tags, exercise old and new readers, and use a new major version for changed units or meanings. Review allocator counts and encoded bytes using a fixture that matches the target client mix. Use the results and the limitations in the [evaluation report](../PHASE_2D_R.md).

The queue can force resynchronization and snapshots have finite coverage. Required events that cannot be recovered from an authoritative snapshot require replay, an explicit gap, or an unavailable state. A future execution service requires a durable authenticated acknowledgement and replay contract backed by its owning transaction and outbox. [Durable events](../ARCHITECTURE.md#durable-business-events-and-transactional-outbox)
