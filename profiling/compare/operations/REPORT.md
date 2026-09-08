# Resource limits, monitoring and operations — 2026-09-08

Implemented as three conventional commits with bodies:

- `13ace80`: server/account connection caps, per-connection/account subscription
  caps, configurable payload/control-line limits, aggregate input/output budgets.
- `7ff5dca`: opt-in Prometheus `/metrics`, `/healthz` and `/readyz`; fixed-cardinality
  counters and resource gauges, with a bounded separate HTTP listener.
- `26d0376`: JSON/environment configuration, configurable bind IP, atomic SIGHUP
  validation/reload, server certificate rotation, security-change session revocation,
  and bounded SIGTERM/SIGINT draining with task cancellation and cleanup.

See [operations](../../../docs/operations.md) for defaults, reload scope, and exact
shutdown/delivery semantics. Listener/resource/cache changes require a restart;
connection settings reload for new connections. Security/CA changes revoke existing
sessions. Server certificate-only rotation preserves established TLS connections.
JetStream and persistence remain out of scope; clustering remains deferred.

Validation: 27 Rust tests and 50 TCP/client integration tests pass, including global
admission/refunds, account/subscription limits, metrics, invalid/restart-only reload
rollback, credential revocation, certificate rotation and mismatched-key rejection,
mTLS trust revocation, queued-message draining, partial input/handshakes, readiness
withdrawal, and a stalled subscriber cancelled by the shutdown deadline. Formatting,
strict Clippy, the release build and whitespace checks pass.

## Regression comparison

Measured binary: `26d0376`, with source and binary hashes in
[environment.json](environment.json). Pinned NATS 2.14.6 and nats.go client; three
alternating repeats, fresh servers, disjoint CPU sets, plaintext loopback, default
Wisp limits and counters active. The HTTP listener was disabled; this does not
measure scrape overhead or TLS/auth-enabled capacity. Same finite-burst methodology
as the [harness](../../bench/README.md), not a steady-state or controlled historical A/B.

| Case | Wisp median | NATS median | Wisp / NATS throughput |
|---|---:|---:|---:|
| 1 pub / 1 sub, 64 B | 5.524 M deliveries/s | 5.708 M | 0.97x |
| 1 pub / 100 subs, 128 B | 15.853 M deliveries/s | 5.938 M | 2.67x |
| 1 pub / 1000 subs, 128 B | 9.212 M deliveries/s | 2.487 M | 3.70x |
| Sequential request/reply p50 | 16.87 microseconds | 19.50 microseconds | lower is better |

All 24 runs completed with zero client errors and all expected deliveries. Each
1000-subscriber run delivered 100 million messages across separate connections.
Wisp's fanout1000 range was 8.84–9.96 M deliveries/s; NATS's was 2.12–2.71 M.

The 64-byte single-subscriber case remains a gap: Wisp is about 3.2% slower than
NATS here and about 16% below its previous Core/security session median. The
1000-subscriber median is about 1.3% below that historical Wisp median, while the
100-subscriber median improved. Separate shared-host sessions cannot attribute
these differences to a specific code change. Further small-message throughput
tuning is warranted; these results do not establish universal NATS superiority.

[Results](results.json) and [medians](summary.json) retain the measured evidence.
Raw server logs remain local and ignored. Reproduce after a release build:

```bash
CASES=single64,fanout100,fanout1000,rtt64 REPEATS=3 BENCH_OUT=profiling/local/new-operations-run python3 profiling/bench/run.py
```
