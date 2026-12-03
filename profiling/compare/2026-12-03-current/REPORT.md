# Wisp vs nats-server, 2026-12-03

These are the numbers the top-level README quotes. Every run used one host
(AMD Ryzen 7 9700X, Linux 7.0) with server CPUs `0-3,8-11`, client CPUs
`4-7,12-15`, nats-server v2.14.6 and the pinned nats.go client from
`profiling/bench`. Traffic is plaintext with no authentication. Each directory
holds the runner's `results.json` and `environment.json`, which records binary
hashes. Server logs were not kept.

| Directory | Runner | Wisp build |
|---|---|---|
| `single-node/` | `run.py`, every default case, 3 repeats | `bd74930` |
| `stress/` | `compare_versions.py`, 8 publishers, 100M messages, 5 repeats | `bd74930` ("after"), `f9ee160` ("before") |
| `fanout1000/` | `compare_versions.py`, 1 publisher, 1,000 subscribers, 5 repeats | `bd74930` ("after"), `f9ee160` ("before") |
| `cluster/` | `run_cluster.py`, `wisp-wisp` and `nats-nats`, 3 repeats | `0caf708` |

`0caf708` only changed how route deliveries wait for slow subscribers, so the
single-node numbers from `bd74930` still apply. The single-node 8-publisher
check run for that change measured 8.17 to 8.40M msg/s, the same as before.

## Single node (medians of 3)

| Case | Wisp | nats-server |
|---|---:|---:|
| `single64`, 1 pub, 1 sub, 64 B | 8.34M msg/s | 5.66M msg/s |
| `single1k`, 1 KiB | 2.72M | 3.01M |
| `single8k`, 8 KiB | 0.51M | 0.40M |
| `publishers8`, 8 pubs, 64 B | 7.96M | 5.75M |
| `fanout10`, 10 subs, deliveries | 12.2M/s | 7.2M/s |
| `fanout100`, 100 subs, 128 B, deliveries | 13.6M/s | 5.8M/s |
| `fanout1000`, 1,000 subs, 128 B, deliveries | 9.4M/s | 2.7M/s |
| `topics5000`, one wildcard sub over 5,000 subjects | 6.38M | 1.94M |
| `topics100000`, 100,000 subjects | 4.57M | 1.91M |
| `rtt64`, request/reply p50 | 17.3 µs | 20.0 µs |

Wisp is behind on 1 KiB messages by about 10%. With 100,000 subjects it peaked
at 45 MiB RSS against nats-server's 22 MiB.

## Long runs (medians of 5)

| Workload | Server | Throughput | Server CPU | Peak RSS |
|---|---|---:|---:|---:|
| 8 publishers, 100M × 64 B | Wisp | 8.01M msg/s | 20.5 s | 23 MiB |
| | nats-server | 5.72M msg/s | 37.4 s | 23 MiB |
| 1,000 subscribers, 100k × 128 B | Wisp | 8.9M deliveries/s | 87 s | 87 MiB |
| | nats-server | 2.7M deliveries/s | 285 s | 97 MiB |

All runs completed with every expected delivery.

## Two-node cluster (medians of 3)

Publishers connect to node A, subscribers to node B, so every message crosses
one route.

| Case | Wisp ↔ Wisp | nats-server ↔ nats-server |
|---|---:|---:|
| `x_single64` | 7.41M msg/s | 4.20M msg/s |
| `x_single1k` | 2.22M | 2.45M |
| `x_publishers8` | 6.54M | 4.28M |
| `x_fanout100`, deliveries | 13.5M/s | 6.1M/s |
| `x_rtt64` p50 | 26.0 µs | 33.8 µs |

The 1 KiB gap comes from the publishing node. With nats-server as node A and
Wisp as node B, the same case ran fastest of any pairing. The cause is not yet
known. Other builds were running on the host during part of the cluster session,
so these medians are noisier than the single-node ones.
