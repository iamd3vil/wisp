# Wisp

An experimental Rust pub/sub server using the NATS Core wire protocol.
Build with a Rust toolchain that supports the 2024 edition.

```bash
cargo run --release
# Connect with a NATS client at nats://127.0.0.1:4222
```

The server listens on `0.0.0.0:4222` by default. Messages have a maximum payload
of 1 MiB by default, and control lines default to a 4096-byte limit. Both are
configurable. See [operations and resource limits](docs/operations.md).

Wisp supports exact subjects, `*` and `>` subscriptions, queue groups, multiple
subscriptions per connection, unsubscribe limits, reply subjects, and no-echo
connections. Header-aware clients receive `HMSG`; legacy clients receive the
payload without headers. Header negotiation also enables immediate 503 responses
for requests with no responders. Verbose acknowledgements and pedantic publish
subject validation are supported; omitted CONNECT flags default to `verbose:true`
and `pedantic:true`, matching NATS. Static token/user authentication, subject
permissions, and account isolation are available through the
[security configuration](docs/security.md). TLS 1.2/1.3 and optional mTLS use
NATS-compatible connection negotiation. Servers form a full mesh over the NATS
route protocol with per-account interest propagation, cluster-wide queue groups,
gossip discovery, and `connect_urls` for client failover; see
[clustering](docs/clustering.md). Wisp joins meshes with `nats-server` 2.x as
an unpooled route, verified against 2.14.6 in the cluster tests; route TLS and
compression are not implemented. Wisp is not yet a full NATS Core replacement.
JetStream and persistence are out of scope.

Configuration also supports a JSON file, validated SIGHUP reloads, certificate
rotation, and bounded SIGTERM/SIGINT draining on Unix. See the
[operations guide](docs/operations.md) for reload scope and shutdown semantics.

Configuration:

| Variable | Default | Purpose |
|---|---:|---|
| `WISP_PING_INTERVAL_MS` | `120000` | Interval between server-initiated PINGs |
| `WISP_PING_MAX` | `2` | Unanswered PINGs allowed before the next check disconnects |
| `WISP_SECURITY_CONFIG` | unset | JSON file enabling static authentication and permissions |
| `WISP_AUTH_TIMEOUT_MS` | `1000` | CONNECT deadline when authentication is enabled |
| `WISP_TLS_CERT` | unset | PEM server certificate chain; requires `WISP_TLS_KEY` |
| `WISP_TLS_KEY` | unset | PEM server private key |
| `WISP_TLS_CLIENT_CA` | unset | PEM client CA bundle; enables mandatory client-certificate verification |
| `WISP_TLS_TIMEOUT_MS` | `1000` | TLS handshake deadline |
| `WISP_MONITOR_ADDR` | unset | HTTP listener for `/metrics`, `/healthz`, and `/readyz` |
| `WISP_CONFIG` | unset | JSON configuration file; environment overrides file settings |
| `WISP_HOST` | `0.0.0.0` | Client TCP bind IP |
| `WISP_SHUTDOWN_GRACE_MS` | `5000` | Maximum graceful shutdown drain time |
| `WISP_PORT` | `4222` | TCP listen port |
| `WISP_MAX_PENDING_BYTES` | `67108864` | Per-connection pending output byte limit (64 MiB) |
| `WISP_MAX_PENDING_MESSAGES` | `524288` | Per-connection pending output message limit |
| `WISP_WRITE_DEADLINE_MS` | `10000` | Maximum time to write one output batch |
| `WISP_DISPATCH_CACHE_CAPACITY` | `100000` | Maximum cached subject plans per account |
| `WISP_WRITEV_FLUSH_THRESHOLD_BYTES` | `65536` | Target batch byte limit; a single frame may exceed it |
| `WISP_CLUSTER_NAME` | `wisp` | Cluster name; any `WISP_CLUSTER_*` variable enables clustering |
| `WISP_CLUSTER_HOST` | `0.0.0.0` | Route listener bind IP |
| `WISP_CLUSTER_PORT` | `6222` | Route listener port |
| `WISP_CLUSTER_ROUTES` | unset | Comma-separated route URLs to solicit |
| `WISP_CLUSTER_ADVERTISE` | `host:port` | Route address gossiped to peers |

Publishers batch deliveries to a subject's single subscriber into one pre-encoded
frame and admit it with one queue operation once 1024 messages or the 64 KiB
threshold is reached (one frame may exceed it), and earlier whenever the connection would block on input, wait for
a pressured recipient, process a non-publish command, or emit anything to itself,
including errors. Fan-out, queue groups, and no-responders replies admit directly
after held deliveries. Held deliveries are bounded per connection but are not yet
counted against the recipient's or the aggregate pending limits. The writer swaps queued messages into a private buffer, releases the queue lock,
and assembles bounded batches. It flushes when the queue is empty
or its batch limit is reached. It does not wait for an idle timer. Reader payloads
share TCP input buffers. Pending output includes both queues and the current
writer batch. At half of either pending limit, capped at 4 MiB or 32,768 messages,
publishers may briefly pause before recipient admission:
each wait ends when a selected recipient recovers, closes, or a 2 ms timer expires.
A 10 ms allowance per 1024 publications is shared across all recipients and charged
for actual elapsed waiting. Runtime scheduling can make a timeout overshoot.
Messages arriving over a cluster route pause only for a recipient within a quarter
of either pending limit. A route carries every subject from its peer, so pausing
it at the pressure mark would let one slow subscriber hold up all traffic behind
it (nats-server never pauses routes).

If admitting another frame would exceed either limit, or a batch write times out,
Wisp disconnects that subscriber's entire connection and discards its pending
output. Publisher waits are limited by that shared allowance. Healthy subscribers
continue receiving messages. There is no persistence or replay for lost messages.
The byte budget counts protocol bytes, not kernel buffers or total process memory.
Disconnect logs include the reason, pending counts, and a cumulative slow-consumer
counter. See the [policy and validation report](profiling/compare/slow-consumer-policy/REPORT.md).

The server checks liveness independently of socket reads. PONG resets the
unanswered-PING count; clients exceeding the configured allowance disconnect
with a stale-connection error, including clients stalled partway through a frame.

Validation:

```bash
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo build --release --locked
python3 tests/protocol_integration.py
python3 tests/slow_consumer_integration.py
python3 tests/compatibility_integration.py
python3 tests/heartbeat_integration.py
python3 tests/security_integration.py
python3 tests/tls_integration.py  # requires openssl
python3 tests/nats_client_integration.py  # requires Go
python3 tests/resource_integration.py
python3 tests/monitoring_integration.py
python3 tests/operations_integration.py
python3 tests/multipublisher_integration.py
python3 tests/cluster_integration.py  # Go client and nats-server cases need Go / nats-server
```

The earlier [publish-path profiling report](profiling/compare/path-regression/REPORT.md)
isolates the overhead added by resource budgets and metrics. Borrowed reservations
and batched traffic counters improve 64-byte single-subscriber throughput by 10.3%
versus the operations build, while remaining 7.0% below the pre-feature baseline.
A paired 1,000-subscriber comparison improves by 5.9%, with all expected deliveries.
In fresh NATS runs, Wisp is 7.2% ahead for one publisher with 64-byte messages, but
5.8% behind with eight publishers. The report also retains an intermittent queue-cap
failure from an extended multi-publisher stress run. These are plaintext measurements
on one shared host; they do not establish TLS/auth-enabled capacity or universal
NATS superiority. The earlier [operations comparison](profiling/compare/operations/REPORT.md)
contains the most recent 1,000-subscriber NATS measurement.

The [multi-publisher contention investigation](profiling/compare/multipublisher-contention/REPORT.md)
adds shorter output-queue critical sections and recovery-aware pressure waits.
Successful multi-publisher runs improve, but default-worker extended stress still
hits the command cap. A one-worker diagnostic completed five 100-million-message
runs with far less CPU; the default remains unchanged because that setting is not
validated across workloads. The report includes failed runs and current comparisons.

See the [benchmark harness and reproduction instructions](profiling/bench/README.md)
and the earlier [optimization report](profiling/compare/improvements/REPORT.md)
for methodology and historical measurements. The harness, reports, and supporting
JSON results are versioned; raw profiler captures, generated server logs and
binaries, and intermediate runs are ignored. Use `profiling/local/` for new
benchmark experiments.
