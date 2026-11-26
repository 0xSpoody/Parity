# ADR 0006 - Keep bounded Tokio ingress and one publication lock

**Status** Accepted for Phase 2E. The gateway retains its selected transport and codec. [Evaluation policy](0004-evidence-based-technology-evaluation.md) [Transport decision](0005-distribution-transport-and-encoding.md)

Use bounded Tokio MPSC for the nonblocking handoff from normalized sources. Keep current-state projection, dictionary and snapshot publication, scope changes and per-client enqueue under the existing publication lock. Visit each indexed subscriber in place. Replace a pending display image in its existing mailbox position and keep its original deadline. A required record closes the replacement interval for its topic. When a required enqueue would overflow, it can evict only replaceable display images in that same client's queue. If it still cannot fit, invalidate the session and require a new snapshot. Preserve the original mailbox, connection and process budgets.

The exchange/source lane owns accepted event order and uses the existing generation fence. Snapshot watermarks and subscription installation remain a single linearization point. Scope-specific reliable records preserve order. A replaceable image can be superseded ahead of an independent topic in the queue. Consumers use its exact timestamp, revision and scope. Ready deadlines can wake the owning task once per drain cycle. TLS, socket writes and final envelope encoding occur after lock release.

## Evaluated alternatives

- Crossbeam bounded channels provided higher isolated handoff throughput. Its blocking receiver would require a separate thread or async bridge. The isolated producer measurements omit gateway publication and client work, where the baseline spent most of its time.
- The rtrb ring performed well for one producer and used fixed capacity. Four producers required four rings, a fair merge and explicit wake and shutdown coordination. That topology has per-producer ordering. A shared application order would need its own sequencing rules.
- Direct ownership lowered routing tails in the fan-out model. At 5,000 mock clients, eight workers routed about 282 million recipients/s at a 10.29 ms route p99. Direct ownership routed about 60 million/s at a 0.13 ms p99. The isolated worker model omits wire I/O, atomic cross-shard dictionary installation, live revocation and recovery. This evidence supports keeping the existing owner.
- Raising the queue limit would move the overload boundary and retain more display images and shared buffers. The stress evidence showed that promptly reducing replaceable backlog is more useful than accumulating it.

## Revisit conditions

The Windows TLS tests bounded the low-latency envelope at the observed 100-client workloads. A hot 100,000/s mixed offer reached about 55,000/s. A 5,000-client mixed run held its 1,000/s offer and verified every required trade, while delivery p99 reached 340 ms. Both findings constrain admission and capacity planning. The bounded code paths do not provide a client-wide wall-clock delivery limit.

Profile a representative Linux path with separate producers and clients. Reconsider ownership partitioning if serialized per-recipient enqueue still exhausts a measured operating budget after load shedding and batching. Require equal per-series output and prove snapshot watermarks, revocation, catalog fences and restart semantics across shards. Measure zero-work CPU, cleanup and worst-case shard and process memory. Reconsider the input channel if it becomes the profiled bottleneck and a candidate improves the end-to-end receive path with equivalent bounded capacity and ordering. Durable replay remains a separate storage responsibility. [Measurements and open gates](../PHASE_2E.md)
