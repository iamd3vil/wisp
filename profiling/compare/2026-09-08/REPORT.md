# Wisp vs NATS — 2026-09-08

Wisp wins the tested fan-out and cache-resident many-subject workloads. The main gaps are idle delivery latency, large-payload throughput/memory, concurrent publishers, and cache eviction beyond 100,000 subjects. Protocol probes also reveal delivery-semantics gaps.

## Setup

Fresh `cargo build --release --locked` of commit `e9e363a`, compared with [NATS Server v2.14.6](https://github.com/nats-io/nats-server/releases/tag/v2.14.6). Both use the same pinned nats.go v1.53.1 load generator, loopback TCP, no TLS/auth/persistence. Ryzen 7 9700X, Linux; four physical cores/eight logical CPUs per server, four separate physical cores for the client. Three repetitions per baseline case, alternating order, fresh server and untimed warmup per run. No server source changes.

The host has background services (initial load average 3.84). These are finite-burst results, mostly subsecond, not sustained production capacity or confidence intervals. Fan-out figures count subscriber deliveries, not unique publications. All 54 baseline runs completed without reported client errors. RTT is idle sequential request/reply with a fixed inbox, not publisher API call latency. See [harness methodology](../../bench/README.md), [environment](environment.json), and [raw results](results.json).

## Completed-delivery throughput

| Workload | NATS M deliveries/s | Wisp M deliveries/s | Wisp change |
|---|---:|---:|---:|
| 1 pub / 1 sub, 64 B | 5.398 | 5.202 | -3.6% |
| 1 pub / 1 sub, 1 KiB | 2.948 | 1.946 | -34.0% |
| 1 pub / 1 sub, 8 KiB | 0.457 | 0.232 | -49.2% |
| 1 pub / 10 subs, 64 B | 7.446 | 10.314 | +38.5% |
| 1 pub / 100 subs, 128 B | 6.038 | 15.351 | +154.2% |
| 8 pubs / 1 sub, 64 B | 5.625 | 3.671 | -34.7% |
| 5,000 subjects, 64 B | 1.971 | 5.595 | +183.9% |
| 100,000 subjects, 64 B | 1.994 | 3.288 | +64.9% |

The 64 B 1:1 difference is within observed variability (NATS 4.22–5.56 M/s; Wisp 5.20–5.60 M/s). The 1 KiB, 8 KiB, and eight-publisher ranges do not overlap between servers in these runs. The many-subject cases use one wildcard subscription per subscriber and warm the cache during the measured burst. They do not test many distinct subscriptions.

## CPU and memory

Medians across the same three runs. CPU seconds cover the benchmark process invocation, including client setup/teardown. RSS is server process peak including warmup; it is not live-buffer size or a steady-state leak measurement.

| Workload | NATS CPU s | Wisp CPU s | NATS peak MiB | Wisp peak MiB |
|---|---:|---:|---:|---:|
| 1 pub / 1 sub, 64 B | 0.72 | 0.53 | 20.3 | 7.6 |
| 1 pub / 1 sub, 1 KiB | 0.43 | 0.70 | 74.0 | 218.4 |
| 1 pub / 1 sub, 8 KiB | 0.50 | 1.21 | 114.5 | 990.5 |
| 1 pub / 10 subs, 64 B | 3.90 | 2.99 | 20.6 | 14.0 |
| 1 pub / 100 subs, 128 B | 12.84 | 4.75 | 25.7 | 34.0 |
| 8 pubs / 1 sub, 64 B | 1.16 | 2.40 | 20.8 | 316.2 |
| 5,000 subjects, 64 B | 1.87 | 0.66 | 20.4 | 29.6 |
| 100,000 subjects, 64 B | 0.62 | 0.34 | 20.3 | 45.2 |

## Priorities and evidence

1. **Fix the writer flush policy.** Default idle RTT p50 is **4,146 µs for Wisp versus 19.74 µs for NATS** (about 210×). Wisp p99 is about 4.22 ms. Setting only `WISP_WRITEV_FLUSH_THRESHOLD_BYTES=1` reduced Wisp median p50 to **16.40 µs**, p99 to **27.27 µs** over three repeats. This directly implicates buffering, not the underlying transport or basic dispatch cost. The writer waits on a 1,000 µs Tokio timer for a partial batch and resets its deadline on each newly processed batch. Request/reply passes through two such writer flushes. Prefer immediate flushing after draining ready work, bounded batching under load, and a deadline anchored to the first buffered message. Immediate-flush tuning was tested only for RTT; it is not validated as a global throughput setting. [Default samples](results.json), [flush experiment](flush-immediate/results.json), [writer](../../../src/server.rs).

2. **Bound the writer drain by bytes/work, then remeasure large payloads.** Wisp is 34% slower at 1 KiB and 49% slower at 8 KiB; the 8 KiB run takes 2.42× the server CPU and peaks at **990.5 MiB versus 114.5 MiB**. The writer copies payloads into one Vec and drains `try_recv()` until empty before checking the 64 KiB threshold. A producer can keep the queue nonempty while the output Vec grows far past that threshold, delaying delivery. The retained Vec capacity and allocator behavior can then preserve the high-water memory footprint. This is a source-supported explanation, not a heap-profile attribution; live allocation profiling and a bounded-drain A/B remain needed. Also assess per-message payload allocation/copying. [Writer drain](../../../src/server.rs), [payload reads](../../../src/server.rs).

3. **Replace full-cache scans on eviction.** A separate single-run stress case publishes 110,000 messages on 110,000 unique subjects, exceeding the default 100,000-entry cache. Wisp falls to **9,599 messages/s (11.46 s)** versus **1,555,877 messages/s (0.071 s)** for NATS. Increasing only Wisp cache capacity to 200,000 gives **835,040 messages/s (0.132 s)**, roughly 87× recovery. `maybe_evict_dispatch_cache_entries` scans every entry to evict one key. Use eviction with bounded work (e.g. approximate/sampled eviction); increasing the limit only moves the cliff. Diagnostic runs are short and single-repetition, so their exact ratios are illustrative. [Default](cache-cliff/results.json), [expanded](cache-expanded/results.json), [cache implementation](../../../src/handler.rs).

4. **Investigate concurrent publisher contention after the writer fixes.** Eight publishers deliver 3.67 M/s in Wisp versus 5.63 M/s in NATS, using 2.07× the server CPU. Wisp slows relative to its own one-publisher result. All publishers contend on the same subscriber channel; the shared dispatch-cache access counter and cache synchronization are additional candidates. These are hypotheses from source inspection; no CPU-profile attribution is claimed. [Dispatch path](../../../src/handler.rs).

## Delivery semantics checked separately

The [raw protocol probes](protocol.json) use a handful of messages, outside timed throughput runs. Expected queue-group, unsubscribe and echo behavior follows the [NATS client protocol](https://docs.nats.io/reference/protocols/client).

| Probe | NATS | Wisp |
|---|---|---|
| 10 messages, two subscribers in the same queue group | 10 total | 20 total (10 each) |
| One client, exact and wildcard subscriptions both match | 2 deliveries | 1 delivery |
| Auto-unsubscribe after one message; publish three | 1 delivery | 3 deliveries |
| `CONNECT echo:false`, then `PING` | `PONG` received | No `PONG` within 100 ms |

Source confirms queue group is logged but not used for routing, the dispatch list is per client rather than per matching subscription, positive unsubscribe limits are explicitly unimplemented, and PONG is incorrectly conditional on echo. These semantics need fixes before claiming broad NATS compatibility. The default benchmark Go client has echo enabled and uses one subscription per subscriber connection, so these defects do not invalidate that narrow workload, but they limit what its results establish.

Additional source-only observations: INFO advertises headers although the command handler has no HPUB branch; the fast PUB path reads the supplied payload size without checking the advertised maximum. These were not exercised by this comparison.

## Existing benchmark caveats

`benchmark.sh` only rebuilds if the release binary is absent, even with BUILD_RELEASE=1. `compare-benchmark.sh` defaults Wisp to port 4223, but src/main.rs hardcodes 4222 and ignores WISP_PORT. The subscriber startup sleep is not a subscription-readiness barrier. The old journal mixes publisher API timing with delivery latency, so its latency conclusions should not be compared to this RTT test. The new harness bypasses those issues; the original scripts and server source were left unchanged.

## Reproduce and extend

See [instructions](../../bench/README.md). Server logs are generated beside the results during reproduction and ignored by Git. Harness builds and `go vet ./...` pass. Next validation after fixes should include sustained multi-second traffic, byte-bounded slow-consumer behavior, loaded latency, subscription churn, exact-subscription cardinality, and network-separated clients. Those scenarios were not measured here.
