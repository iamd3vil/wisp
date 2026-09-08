# Wisp improvements — 2026-09-08

This report records the optimization stage before the [slow-consumer policy follow-up](../slow-consumer-policy/REPORT.md); its queue limits and remaining-work list describe that earlier version.

The main latency and memory bottlenecks are fixed, eviction no longer scans the entire cache, and the measured delivery-semantics bugs have regression coverage. Final medians exceed NATS in the original throughput matrix; the 64 B 1:1 margin is small. This is a substantial improvement, not a claim of universal superiority or full NATS feature parity.

## Changes

- Writer drains only ready messages, with byte/command bounds, and flushes immediately when the queue empties. TCP_NODELAY is enabled. The idle timer is gone.
- Payloads share initialized socket-read chunks instead of allocating and copying every PUB body. Outbound queues shrink from 10,000 to 1,024 messages. Payload size and control-line length are checked before unbounded growth; unsafe uninitialized payload reads are removed.
- A bounded sharded FIFO dispatch cache replaces full-map LRU scans and per-publish global clock updates. Shards share the capacity budget, avoiding early eviction from uneven hashing. Versioned invalidation is synchronized with routing updates so a concurrent cache fill cannot publish a stale plan.
- Each connection has a two-hit last-subject cache for repeated publications, backed by the shared cache for other subjects.
- Routing indexes individual subscriptions. Queue groups select one eligible member per group; overlapping and duplicate-subject SIDs receive independent deliveries; unsubscribe limits count prior deliveries and concurrent publishers; wildcard depth follows NATS semantics. Echo defaults to true, and disabling echo suppresses self-publications without suppressing PONG.
- Reader EOF or writer failure removes subscriptions and terminates the paired writer, avoiding a shutdown wait behind a backed-up subscriber.
- WISP_PORT now works, INFO no longer advertises unsupported headers, the comparison scripts rebuild when requested and include aggregate statistics, and unused DashMap/formatting code is removed.

## Final baseline matrix

Three runs per server/workload, medians. Counts, payload sizes, affinity sets, and client are identical to the original comparison. Rates below are **millions of completed subscriber deliveries per second**; fan-out counts each delivery. The old Wisp column comes from the earlier baseline, while NATS and new Wisp were remeasured together.

| Workload | Old Wisp M/s | NATS M/s | New Wisp M/s | New vs NATS |
|---|---:|---:|---:|---:|
| 1 pub / 1 sub, 64 B | 5.202 | 5.549 | 5.776 | +4.1% |
| 1 pub / 1 sub, 1 KiB | 1.946 | 2.287 | 3.149 | +37.7% |
| 1 pub / 1 sub, 8 KiB | 0.232 | 0.402 | 0.513 | +27.5% |
| 1 pub / 10 subs, 64 B | 10.314 | 7.344 | 12.101 | +64.8% |
| 1 pub / 100 subs, 128 B | 15.351 | 5.842 | 15.019 | +157.1% |
| 8 pubs / 1 sub, 64 B | 3.671 | 5.898 | 7.972 | +35.2% |
| 5,000 subjects, 64 B | 5.595 | 1.945 | 4.796 | +146.5% |
| 100,000 subjects, 64 B | 3.288 | 1.993 | 3.686 | +85.0% |

[Final raw runs](final/results.json), [original baseline](../2026-09-08/results.json). The 5,000-subject case is about 14% below old Wisp, and 100-subscriber fan-out is about 2% below it. The latter is a small difference in a variable workload; the former needs follow-up profiling. Both remain well ahead of NATS.

## Longer final-binary checks

Three repeats with ten times the messages: 30 million at 64 B/eight publishers, 10 million at 1 KiB, and 2 million at 8 KiB. These run for several seconds rather than fractions of a second.

| Workload | NATS M/s | Wisp M/s | Wisp vs NATS | NATS CPU s | Wisp CPU s |
|---|---:|---:|---:|---:|---:|
| 1 pub / 1 sub, 64 B | 5.601 | 5.807 | +3.7% | 7.01 | 5.23 |
| 1 pub / 1 sub, 1 KiB | 2.813 | 3.295 | +17.1% | 5.06 | 3.15 |
| 1 pub / 1 sub, 8 KiB | 0.414 | 0.479 | +15.7% | 7.15 | 4.90 |
| 8 pubs / 1 sub, 64 B | 5.885 | 7.699 | +30.8% | 10.85 | 19.97 |

[Final longer runs](final-long/results.json). Intermediate optimization runs are local artifacts and are not committed.

Large-payload results vary substantially: final long 8 KiB Wisp runs range from 0.351 to 0.524 M/s. The median advantage should not be treated as a guaranteed margin on another machine.

## Latency and memory

| Metric | Old Wisp | Final Wisp | Remeasured NATS |
|---|---:|---:|---:|
| Idle request/reply p50 | 4,146.04 µs | 17.12 µs | 19.33 µs |
| Idle request/reply p99 | 4,222.59 µs | 25.11 µs | 24.13 µs |
| 1 KiB peak server RSS | 218.43 MiB | 12.48 MiB | 111.27 MiB |
| 8 KiB peak server RSS | 990.46 MiB | 45.41 MiB | 112.63 MiB |

RTT includes both server deliveries with a fixed reply subscription; it is not publisher API timing. Peak RSS includes warmup and allocator retention and is not a live-heap/leak measurement. The final long 8 KiB run has median Wisp peak RSS of 50.7 MiB.

## Eviction stress

At 110,000 unique subjects, beyond the default 100,000-entry capacity:

| Version | Messages/s |
|---|---:|
| Original Wisp (original single diagnostic run) | 9,599 |
| Final Wisp (three-run median) | 1,759,385 |
| NATS (three-run median) | 1,901,346 |

This removes the catastrophic performance drop without increasing the cache limit. Wisp remains about 7.5% behind NATS in this cold-subject test. [Raw runs](final-cache-cliff/results.json).

## Validation

- `cargo test --locked`: 10 passing tests covering routing, concurrent unsubscribe accounting, cache capacity/invalidation races, immediate flushing, batch bounds and short writes.
- `python3 tests/protocol_integration.py`: 8 passing real TCP tests, including fragmented binary/maximum-size payloads, subscription churn, no-echo/PONG, queue delivery, unsubscribe totals, size limits and half-closed slow-subscriber cleanup.
- `cargo clippy --locked --all-targets -- -D warnings`: passes without warnings.
- `cargo build --release --locked`, formatting/diff checks and shell syntax checks pass.
- All 84 final timed runs (54 baseline, 24 longer, 6 eviction stress) complete without reported client errors. Expected counts and payload lengths are checked by the benchmark; binary integrity/order is separately exercised by integration tests.
- The original [raw protocol probes](protocol.json) now agree with NATS on queue-group totals, overlapping subscriptions, auto-unsubscribe and echo-false PONG.

## Remaining work

- Reduce multi-publisher CPU cost: the longer eight-publisher case uses about 1.84× NATS server CPU for the same delivered message count, despite higher throughput.
- Recover the 5,000-subject regression relative to old Wisp and improve cold-subject/cache-miss throughput. Generational invalidation is deliberately broad; subscription churn can make unrelated cached plans cold.
- Isolate a subscriber that stays connected but stops reading. Closed/half-closed peers are now cleaned up, but a full queue can still backpressure its publisher and delay that publisher’s other subscribers. Queue limits are message counts, not byte budgets.
- Add loaded-latency, multi-host/network, exact-subscription-cardinality and long-running churn/slow-consumer benchmarks.
- Implement the remaining NATS features before claiming replacement readiness: headers, no-responders responses, authentication/TLS, clustering and persistence are outside this change.

## Reproduction and interpretation

Use the [harness instructions](../../bench/README.md). The final binary/source hashes are in [environment.json](environment.json), with automatically recorded metadata for the final cache run. NATS Server 2.14.6 and pinned nats.go 1.53.1 are unchanged. Server and client use disjoint affinity sets (four physical cores/eight logical CPUs each) on the shared Ryzen 7 9700X host. Other host services can still affect timings. These are three-run medians, not confidence intervals or production guarantees. No external service was deployed.

## Follow-up: 1,000 subscribers

The [1-publisher/1,000-subscriber comparison](../fanout1000/REPORT.md) measures 100 million deliveries per run and finds a 4.37× median throughput advantage over NATS, with all expected counts reached.
