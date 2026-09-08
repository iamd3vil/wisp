# Publish-path regression profiling and optimization — 2026-09-08

The regression is real, and most of it arrived with resource admission, followed
by per-message metrics. Operations reload/shutdown did not produce a distinguishable
additional slowdown in this comparison. `f0bf8e5` recovers roughly half of the
small-message throughput loss while preserving hard limits and accounting.

## Commit attribution

Fresh prebuilt release binaries from each commit, identical harness and machine,
20 million 64-byte messages per run, one publisher/subscriber, five runs/version.
No builds, tests or profilers overlapped timed measurements. CPU affinity was
server `0-3,8-11`, client `4-7,12-15`, with a 10,000-message untimed warmup on separate
connections. Version order was rotated/reversed; results retain actual run order.
These are finite bursts on a shared host, not statistical confidence intervals.

| Version | Median deliveries/s | Server CPU-s | Change from preceding row |
|---|---:|---:|---:|
| Baseline `930749b` | 6.653 M | 3.06 | — |
| Limits `13ace80` | 5.818 M | 3.48 | −12.5% |
| Metrics `7ff5dca` | 5.519 M | 3.67 | −5.1% |
| Operations `26d0376` | 5.568 M | 3.64 | +0.9% |

All 20 attribution runs completed with zero errors. The small operations difference
is within the observed variation; it does not establish a speedup.
[Results](attribution/results.json), [binary hashes](attribution/environment.json).

## CPU profile evidence

`perf record -F 997 --call-graph dwarf,8192 -p <server-pid> -- sleep 8`, during
30 million 64-byte publications. The server retained the same CPU affinity;
the benchmark client ran on the separate client CPU set. Privileged perf attached
to the server; host profiling settings were not changed. Raw perf captures and
full reports remain ignored under `profiling/local/path-regression/`.

Approximate sampled cycles were 23.24 billion at baseline, 27.72 billion after
limits, 29.37 billion after metrics, and 29.05 billion after operations. Samples
include input budget CAS reservation and `Arc<Budget>`/lease destruction inside
publication processing. Code inspection confirms a new Arc increment/decrement
per publication, exact input/output admission atomics, and three shared traffic
counter updates per single-subscriber publication. The commit experiments isolate
the added cost; samples alone cannot assign precise percentages to each atomic
operation or establish cache-line contention. Inlining and unwind artifacts also
limit fine-grained source attribution.

The optimized profile recorded approximately 26.26 billion cycles, about 9.6%
below operations, consistent with the separate unprofiled CPU-time measurements.
All five profiles reported zero lost samples. [Compact profile evidence](profiles.json)
includes binary hashes, top self-sampled symbols and profiled benchmark results.

## Optimization

- Input reservations now borrow the existing budget instead of cloning its Arc.
  Atomic admission remains exact; RAII releases capacity on completion, errors
  and future cancellation. A borrowed-only exploratory comparison measured about
  2.9% improvement ([results](borrowed/results.json)); the final comparison below
  tests the combined change.
- Publication, body-byte and delivery counters accumulate under the existing
  publisher-local lock, removing shared counter atomics from each message and
  recipient. Flushes happen before input waits, PONGs, yields, pressure pauses,
  cleanup, and every 1024 publications. Scrapes can temporarily lag during a burst;
  counts are retained and flushed. Resource gauges and hard limits are immediate.

See [counter semantics](../../../docs/operations.md#prometheus-and-health-probes).
No limits were increased or disabled. Metrics remain active even with HTTP disabled.

Five alternating runs/version, 20 million messages each:

| Version | Median deliveries/s | Server CPU-s |
|---|---:|---:|
| Baseline | 6.607 M | 3.07 |
| Operations before optimization | 5.571 M | 3.65 |
| Optimized `f0bf8e5` | 6.143 M | 3.30 |

That is **+10.3% throughput and −9.6% server CPU time** versus operations. The
optimized version is still **7.0% below baseline**; this does not remove every
cost of the new features. All 15 runs completed successfully.
[Results](optimized/results.json), [binary hashes](optimized/environment.json).

For one publisher and 1000 separate subscriber connections, three runs/version
with 100,000 publications of 128 bytes (100 million deliveries per run):

| Version | Median deliveries/s | Server CPU-s |
|---|---:|---:|
| Operations | 8.967 M | 87.49 |
| Optimized | 9.496 M | 82.78 |

All six runs completed without errors: **+5.9% throughput**. This is a paired Wisp
comparison, not a new 1000-subscriber NATS ratio.
[Results](fanout/results.json), [binary hashes](fanout/environment.json).

## Remaining multi-publisher limitation and failed stress run

The first extended eight-publisher optimized run (20 million messages total) hit
`PendingMessages` at the unchanged 65,536-command subscriber cap and failed to
complete. The preceding operations run succeeded. This failed run is **not included
in throughput medians**: [failure record](publishers8/failure.json) preserves the
server evidence, alongside the initial session metadata. The initial harness did
not retain the client stderr; the updated harness now retains failed results and
continues the comparison.

Three additional paired runs of the same 20-million-message workload all succeeded.
Median throughput was 5.468 M before and 5.554 M after (+1.6%); median server CPU
was 25.03 versus 24.60 CPU-s. The failure was not reproduced, but these rechecks do
not establish that it is resolved. Faster publication, runtime scheduling and host
variation are possible contributors; no specific cause has been isolated. The
queue-cap policy was not weakened to make the benchmark pass.
[Recheck results](publishers8-recheck/results.json).

## Fresh NATS comparison

NATS 2.14.6, three alternating runs/server; 15 million publications for 64-byte
single/eight-publisher cases, 5 million for 1 KiB, 1000 sequential RTT samples.
Default Wisp limits, plaintext, authentication and HTTP listener disabled. Traffic
counters remain enabled. All 24 runs completed successfully.

| Case | Wisp median | NATS median | Wisp / NATS throughput |
|---|---:|---:|---:|
| 1 pub / 1 sub, 64 B | 6.105 M deliveries/s | 5.697 M | 1.07x |
| 1 pub / 1 sub, 1 KiB | 2.695 M deliveries/s | 2.634 M | 1.02x |
| 8 pubs / 1 sub, 64 B | 5.532 M deliveries/s | 5.874 M | 0.94x |
| Sequential RTT p50 | 17.28 microseconds | 20.10 microseconds | lower is better |

Single-publisher 64-byte throughput is now about 7.2% above NATS in this session.
Eight-publisher throughput remains about 5.8% below NATS, with substantially more
server CPU use (18.43 versus 5.46 CPU-s). Multi-publisher contention and overload
behavior remain targets for future profiling; this optimization does not establish
universal superiority or TLS/auth-enabled capacity.
[Results](nats/results.json), [metadata](nats/environment.json), [all medians](summary.json).

## Validation and reproduction

28 Rust tests, 51 TCP/client integrations, strict Clippy, formatting, whitespace
checks and release build pass. Added tests cover borrowed-admission cancellation,
failed-reservation refunds, and traffic counter flushing during partial input and
disconnects without relying on publisher PINGs. Existing slow-consumer, resource,
TLS/security, reload and shutdown regressions also pass.

Build each revision in an isolated checkout/target directory, then supply its
binary to [compare_versions.py](../../bench/compare_versions.py). Verify binary
hashes; do not copy older timestamped source snapshots into a shared Cargo target
without forcing recompilation. Example with already-built binaries:

```bash
WISP_VERSIONS='{"before":"/tmp/wisp-before","after":"/tmp/wisp-after"}' REPEATS=5 BENCH_OUT=profiling/local/new-pair python3 profiling/bench/compare_versions.py
```

Set `SUBSCRIBERS=1000 PAYLOAD_SIZE=128 MESSAGES=100000 REPEATS=3` for fanout, or
`PUBLISHERS=8` for the extended multi-publisher check. For the NATS matrix:

```bash
CASES=single64,single1k,publishers8,rtt64 MSGS_MULTIPLIER=5 REPEATS=3 BENCH_OUT=profiling/local/new-nats python3 profiling/bench/run.py
```
