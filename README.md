# Wisp

Wisp is a pub/sub server written in Rust that speaks the NATS Core protocol.
Existing NATS clients connect to it unchanged, and it can join a cluster with
`nats-server` over the NATS route protocol. It is experimental. JetStream and
persistence are out of scope, so a message nobody is subscribed to is gone.

## Quick start

Each [release](https://github.com/iamd3vil/wisp/releases) has two Linux x86_64
binaries. `wisp-Linux-x86_64` needs glibc 2.34 or newer (Ubuntu 22.04, Debian
12, RHEL 9). `wisp-Linux-musl-x86_64` is fully static and runs anywhere, but is
about 25% slower with small messages because of musl's `memcpy`. The same
release is published as an image on GitHub's container registry:

```bash
docker run --rm -p 4222:4222 ghcr.io/iamd3vil/wisp:latest
```

To build from source you need a Rust toolchain with 2024 edition support:

```bash
cargo run --release
```

Then point any NATS client at `nats://127.0.0.1:4222`. The server binds
`0.0.0.0:4222` unless you set `WISP_HOST` or `WISP_PORT`.

## What works

- Publish and subscribe with `*` and `>` wildcards, queue groups, reply
  subjects, auto-unsubscribe after N messages, and no-echo connections.
- Headers. Clients that negotiate them get `HMSG` and immediate 503 replies
  when a request has no responders. Older clients get the payload without
  headers.
- `verbose` and `pedantic` modes. Both default to on when CONNECT omits them,
  as in nats-server.
- Token, user/password (plaintext or bcrypt), NKey, and TLS client
  certificate-to-user mapping (`tls_verify_and_map`), plus `no_auth_user`,
  per-user subject and queue-group permissions, dynamic `allow_responses`, and
  account isolation, set in a config file. JWT operator mode and auth callouts
  are not supported. See [security](docs/security.md).
- TLS 1.2 and 1.3 with optional client certificates, certificate revocation
  lists (CRLs), and either the standard NATS upgrade or TLS-handshake-first
  mode.
- Full-mesh clustering with gossip discovery, interest propagation per account,
  queue groups that span servers and `connect_urls` for client failover. Wisp
  joins `nats-server` 2.x clusters as an unpooled route, tested against v2.14.6.
  Routes always use mutual verified TLS when `cluster.tls` is configured (with
  CRLs and SIGHUP certificate rotation) and are uncompressed. See
  [clustering](docs/clustering.md).
- Leaf node hub listeners and solicited remotes with per-account binding,
  interest and queue group propagation (preferring local and cluster members),
  `$LDS.` loop detection, and automatic reconnection. Tested in both directions
  against `nats-server` v2.14.6. Leafnode links support TLS and mutual TLS
  (standard upgrade or handshake-first, with CRLs and SIGHUP certificate
  rotation) and are uncompressed. See [leaf nodes](docs/leafnodes.md).
- Prometheus metrics, health probes, and `nats-server`-compatible HTTP JSON
  monitoring (`/varz`, `/connz`, `/subsz`, `/routez`, `/accountz`, `/leafz`,
  `/gatewayz`), config files in JSON, TOML or HUML, reload on SIGHUP (including
  certificate rotation) and a bounded drain on SIGTERM or SIGINT. Signal
  handling is Unix-only. See [operations](docs/operations.md).

Gateways, route pooling and compression, `$SYS` system events, JWT operator
mode, account imports and exports, WebSocket and MQTT are not implemented.

## Performance

Measured on 2026-12-04 on one 8-core Ryzen host against nats-server v2.14.6,
with plaintext connections and no authentication. Median throughput:

| Workload | Wisp | nats-server |
|---|---:|---:|
| 1 publisher, 1 subscriber, 64 B | 8.39M msg/s | 5.57M msg/s |
| 1 publisher, 1 subscriber, 1 KiB | 2.97M msg/s | 2.97M msg/s |
| 8 publishers, 1 subscriber, 64 B, 100M messages | 8.02M msg/s | 5.57M msg/s |
| 1 publisher, 1,000 subscribers, 128 B | 9.24M deliveries/s | 2.81M deliveries/s |
| Request/reply round trip, p50 | 17.0 µs | 20.9 µs |
| Two-node cluster, 64 B across the route | 7.88M msg/s | 4.50M msg/s |
| Two-node cluster, 1 KiB across the route | 2.57M msg/s | 2.71M msg/s |

In the 100M-message run Wisp used 18.4 CPU-seconds to nats-server's 38.8. In the
1,000-subscriber run it used 84 CPU-seconds to nats-server's 269. Wisp is about
5% slower with 1 KiB messages across a route, and used twice the memory with
100,000 distinct subjects (47 MiB against 22 MiB).

Most of these runs are bursts shorter than a second on one machine. They
compare the two servers on that machine and say little about capacity on
yours. The [full results](profiling/compare/2026-12-04-route-batching/REPORT.md) cover
every case along with CPU and memory. The
[benchmark harness](profiling/bench/README.md) reproduces them.

## Configuration

Settings come from a file named by `WISP_CONFIG`, overridden by environment
variables. The file can be JSON, TOML or HUML; Wisp picks the parser from the
extension (`.toml`, `.huml`, anything else is JSON).

```toml
host = "127.0.0.1"
port = 4222
security_config = "security.toml"

[resources]
max_connections = 10000
```

The most common settings:

| Variable | Default | Purpose |
|---|---:|---|
| `WISP_HOST` | `0.0.0.0` | Client listener IP |
| `WISP_PORT` | `4222` | Client listener port |
| `WISP_CONFIG` | unset | Configuration file (JSON, TOML or HUML) |
| `WISP_MONITOR_ADDR` | unset | HTTP listener for `/metrics`, `/healthz`, `/readyz`, and NATS JSON endpoints (`/varz`, `/connz`, `/subsz`, `/routez`, `/accountz`, `/leafz`, `/gatewayz`) |
| `WISP_SECURITY_CONFIG` | unset | File with users, permissions and accounts |
| `WISP_TLS_CERT`, `WISP_TLS_KEY` | unset | PEM certificate chain and key; set both to enable TLS |
| `WISP_TLS_CLIENT_CA` | unset | PEM CA bundle; requires client certificates |
| `WISP_TLS_CRL` | unset | Comma-separated PEM CRL files for client certificate revocation |
| `WISP_TLS_HANDSHAKE_FIRST` | `false` | Run the TLS handshake before sending `INFO` |
| `WISP_TLS_VERIFY_AND_MAP` | `false` | Map verified client certificates to configured users |
| `WISP_MAX_PAYLOAD` | `1048576` | Largest message, headers included (1 MiB) |
| `WISP_MAX_PENDING_BYTES` | `67108864` | Output a connection may have queued before it is disconnected (64 MiB) |
| `WISP_MAX_PENDING_MESSAGES` | `524288` | The same limit counted in messages |
| `WISP_CLUSTER_ROUTES` | unset | Comma-separated route URLs; any `WISP_CLUSTER_*` variable enables clustering |

The other limits, timeouts and the file key for each are in
[operations](docs/operations.md), [security](docs/security.md),
[clustering](docs/clustering.md) and [leaf nodes](docs/leafnodes.md).

## Delivery and slow consumers

Each connection has an output queue that a writer task drains in batches of up
to 64 KiB. When a subject has a single subscriber, or a route is its only
recipient, the publisher batches its messages into one frame and hands it over
every 1,024 messages or 64 KiB, or sooner when it runs out of input to read.
Payloads of 512 bytes or more are not copied; the writer sends them straight
from the input buffer with `writev`. A frame under 16 KiB is copied into its own
buffer before it is queued, so a slow subscriber can't keep large input buffers
alive. Fan-out and queue groups queue each delivery on its own. Frames a
publisher is still filling don't count against the subscriber's limits yet.

Once a subscriber has half its limit queued, capped at 4 MiB or 32,768 messages,
publishers sending to it wait for up to 2 ms at a time, and no more than 10 ms
in total per 1,024 publications. Messages that arrive over a route or a leaf
node link wait only when the subscriber is within a quarter of its limit. Such
a link carries every subject from the other server, so if it waited at the
lower mark, one slow subscriber would hold up all traffic behind it.

A subscriber that goes over either limit, or takes more than 10 seconds to
write one batch, is disconnected and its queued messages are dropped. There is
no replay. Separately, the server pings every connection every 2 minutes. If
two pings are still unanswered at the next check, it disconnects the client,
even one that stopped partway through sending a message.

[Operations](docs/operations.md) explains the pending budgets and metrics. The
[slow consumer report](profiling/compare/slow-consumer-policy/REPORT.md) covers
how the policy was tested.

## Development

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --release --locked
for t in tests/*_integration.py; do python3 "$t" || break; done
```

The integration tests start their own servers from the release build. The TLS,
cluster and leaf node suites generate certificates with `openssl`. Cases that need Go or a `nats-server`
binary (found through `NATS_SERVER` or `PATH`) skip themselves when it is
missing.

Benchmark methodology, the cluster runner and the older optimization reports
are in [profiling/bench/README.md](profiling/bench/README.md). Put new
experiments under `profiling/local/`, which git ignores.

## License

Wisp is licensed under the [Apache License 2.0](LICENSE), the same license as
`nats-server`.
