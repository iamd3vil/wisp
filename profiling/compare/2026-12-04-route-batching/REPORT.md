# Wisp vs nats-server after route batching, 2026-12-04

These are the numbers the top-level README quotes. They measure the
`perf/route-1k` changes: payloads of 512 bytes or more are no longer copied into
batch frames but written with `writev`, small flushed frames are compacted so
slow subscribers can't hold large input buffers, and the publish and `RMSG` paths
take fewer locks and parse in one pass.

Every run used one host (AMD Ryzen 7 9700X, Linux 7.0) with server CPUs
`0-3,8-11`, client CPUs `4-7,12-15`, nats-server v2.14.6 and the pinned nats.go
client from `profiling/bench`. Traffic is plaintext with no authentication. Each
directory holds the runner's `results.json` and `environment.json`, which
records binary hashes. Server logs were not kept. All four directories measured
the same Wisp binary, built from `7d813df` (`7ee73d9` only changes a test).

| Directory | Runner |
|---|---|
| `single-node/` | `run.py`, every default case, 3 repeats |
| `stress/` | `compare_versions.py`, 8 publishers, 100M messages, 5 repeats |
| `fanout1000/` | `compare_versions.py`, 1 publisher, 1,000 subscribers, 100k messages, 5 repeats |
| `cluster/` | `run_cluster.py`, `wisp-wisp` and `nats-nats`, 5 repeats |

## Single node (medians of 3)

| Case | Wisp | nats-server |
|---|---:|---:|
| `single64`, 1 pub, 1 sub, 64 B | 8.39M msg/s | 5.57M msg/s |
| `single1k`, 1 KiB | 2.97M | 2.97M |
| `single8k`, 8 KiB | 0.51M | 0.43M |
| `publishers8`, 8 pubs, 64 B | 7.89M | 5.39M |
| `fanout10`, 10 subs, deliveries | 13.6M/s | 7.5M/s |
| `fanout100`, 100 subs, 128 B, deliveries | 14.0M/s | 6.0M/s |
| `fanout1000`, 1,000 subs, 128 B, deliveries | 8.2M/s | 2.7M/s |
| `topics5000`, one wildcard sub over 5,000 subjects | 6.64M | 1.93M |
| `topics100000`, 100,000 subjects | 4.70M | 1.96M |
| `rtt64`, request/reply p50 | 17.0 µs | 20.9 µs |

With 100,000 subjects Wisp peaked at 47 MiB RSS against nats-server's 22 MiB.
The `fanout1000` row here comes from short runs; the long run below is the
better measure of that case.

## Long runs (medians of 5)

| Workload | Server | Throughput | Server CPU | Peak RSS |
|---|---|---:|---:|---:|
| 8 publishers, 100M × 64 B | Wisp | 8.02M msg/s | 18.4 s | 29 MiB |
| | nats-server | 5.57M msg/s | 38.8 s | 24 MiB |
| 1,000 subscribers, 100k × 128 B | Wisp | 9.24M deliveries/s | 84.3 s | 85 MiB |
| | nats-server | 2.81M deliveries/s | 269.0 s | 99 MiB |

All runs completed with every expected delivery.

## Two-node cluster (medians of 5)

Publishers connect to node A, subscribers to node B, so every message crosses
one route.

| Case | Wisp ↔ Wisp | nats-server ↔ nats-server |
|---|---:|---:|
| `x_single64` | 7.88M msg/s | 4.50M msg/s |
| `x_single1k` | 2.57M | 2.71M |
| `x_publishers8` | 7.85M | 4.74M |
| `x_fanout100`, deliveries | 13.1M/s | 5.8M/s |
| `x_rtt64`, p50 | 31.5 µs | 39.7 µs |

## Against main before these changes

Main at `93a419b` against this build, measured in the same session with
`compare_versions.py` and `run_cluster.py`:

| Case | main | route batching |
|---|---:|---:|
| `x_single1k` | 2.18M | 2.57M (+18%) |
| `x_single64` | 6.86M | 7.88M (+15%) |
| `x_publishers8` | 6.44M | 7.85M (+22%) |
| `fanout1000`, 10 repeats | 8.83M, 264 s CPU | 8.77M, 266 s CPU |
| `single64` | 8.07M | 8.16M |
| `single1k` | 2.83M | 2.93M |
| 8 publishers, 50M | 7.97M, 9.6 s CPU | 8.04M, 9.4 s CPU |

The cross-node 1 KiB gap to nats-server went from about 20% to about 5%. Peak
RSS in `single64` rose from 10 to about 25 MiB because the faster publisher now
regularly fills the subscriber's queue to the 4 MiB pressure mark; main shows
the same 21–23 MiB on runs where it reaches that mark.

In a test where a paused subscriber gets one 1 KiB message for every 63 sent to
a fast one, main held 486 MiB of input and frame buffers for 5.5 MiB of pending
messages, because each small frame kept a whole 72 KiB chunk alive. This build
holds 22 MiB in the same test, and compaction caps the overhead at 4×.
