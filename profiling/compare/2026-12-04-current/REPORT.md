# Wisp vs nats-server, 2026-12-04

These are the numbers the top-level README quotes. They were taken after route
TLS, NATS monitoring endpoints, NKey/bcrypt/certificate authentication, leaf
nodes and leaf node TLS were merged. Every run used one host (AMD Ryzen 7
9700X, Linux 7.0) with server CPUs `0-3,8-11`, client CPUs `4-7,12-15`,
nats-server v2.14.6 and the pinned nats.go client from `profiling/bench`.
Traffic is plaintext with no authentication, and none of the new features was
configured. Each directory holds the runner's `results.json` and
`environment.json`, which records binary hashes. Server logs were not kept.

All four directories measured the same Wisp build, `4704a4b`.

| Directory | Runner |
|---|---|
| `single-node/` | `run.py`, every default case, 3 repeats |
| `stress/` | `compare_versions.py`, 8 publishers, 100M messages, 5 repeats |
| `fanout1000/` | `compare_versions.py`, 1 publisher, 1,000 subscribers, 100k messages, 5 repeats |
| `cluster/` | `run_cluster.py`, `wisp-wisp` and `nats-nats`, 3 repeats |

## Single node (medians of 3)

| Case | Wisp | nats-server |
|---|---:|---:|
| `single64`, 1 pub, 1 sub, 64 B | 8.36M msg/s | 5.77M msg/s |
| `single1k`, 1 KiB | 2.90M | 2.91M |
| `single8k`, 8 KiB | 0.51M | 0.43M |
| `publishers8`, 8 pubs, 64 B | 8.03M | 5.79M |
| `fanout10`, 10 subs, deliveries | 13.5M/s | 7.6M/s |
| `fanout100`, 100 subs, 128 B, deliveries | 15.0M/s | 6.1M/s |
| `fanout1000`, 1,000 subs, 128 B, deliveries | 9.2M/s | 2.9M/s |
| `topics5000`, one wildcard sub over 5,000 subjects | 6.34M | 1.95M |
| `topics100000`, 100,000 subjects | 4.69M | 1.94M |
| `rtt64`, request/reply p50 | 17.1 µs | 19.9 µs |

With 100,000 subjects Wisp peaked at 47 MiB RSS against nats-server's 22 MiB.
In every other single-node case it used the same or less memory.

## Long runs (medians of 5)

| Workload | Server | Throughput | Server CPU | Peak RSS |
|---|---|---:|---:|---:|
| 8 publishers, 100M × 64 B | Wisp | 8.04M msg/s | 18.8 s | 24 MiB |
| | nats-server | 5.66M msg/s | 37.9 s | 24 MiB |
| 1,000 subscribers, 100k × 128 B | Wisp | 8.65M deliveries/s | 86.9 s | 88 MiB |
| | nats-server | 2.82M deliveries/s | 265.8 s | 97 MiB |

All runs completed with every expected delivery.

## Two-node cluster (medians of 3)

Publishers connect to node A, subscribers to node B, so every message crosses
one route.

| Case | Wisp ↔ Wisp | nats-server ↔ nats-server |
|---|---:|---:|
| `x_single64` | 6.77M msg/s | 4.55M msg/s |
| `x_single1k` | 2.11M | 2.70M |
| `x_publishers8` | 6.50M | 4.60M |
| `x_fanout100`, deliveries | 13.3M/s | 5.8M/s |
| `x_rtt64`, p50 | 30.9 µs | 39.9 µs |

Wisp is 22% behind with 1 KiB messages across a route. On one node the same
case is now level with nats-server, so the gap is in how a route sends larger
frames, not in delivery.

## Against the previous release

Compared with main before these features (`a33185c`, measured the same day
with `compare_versions.py`), single-publisher 64 B throughput is about 3%
lower (8.32M against 8.56M msg/s over 8 repeats; the ranges overlap). The
8-publisher run used 8% less server CPU. Fan-out and 1 KiB were within noise.
