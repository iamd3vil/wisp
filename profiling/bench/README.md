# Wisp / NATS comparison harness

Run from the repository root. Requires Go, Rust, Python 3, Linux `taskset`, and a NATS server binary. The recorded comparison used nats-server v2.14.6 and the pinned nats.go version in go.mod. Obtain the server from https://github.com/nats-io/nats-server/releases/tag/v2.14.6.

```bash
cargo build --release --locked
mkdir -p /tmp/wisp-bench-tools
(cd profiling/bench && go build -o /tmp/wisp-bench-tools/bench .)
NATS_SERVER=/path/to/nats-server BENCH_OUT=profiling/compare/new-run python3 profiling/bench/run.py
```

Port 4222 must be free for the comparison runner. Wisp itself also supports WISP_PORT. The runner starts and stops its own servers sequentially. Defaults assign server CPUs `0-3,8-11` and client CPUs `4-7,12-15` (four distinct physical cores each on the benchmark host). Override `SERVER_CPUS` and `CLIENT_CPUS` to suit the machine. Do not reuse these sets blindly on another CPU topology. The default output directory includes a timestamp. The runner refuses to overwrite existing results; choose a fresh `BENCH_OUT` for named runs. Each run records binary hashes and source hashes.

Set `MSGS_MULTIPLIER=10` for ten times as many messages in each throughput workload (RTT sample count is unchanged).

The runner alternates server order across three repetitions and launches a fresh server for every workload. It does an untimed warmup on separate connections. Subscription setup is completed with a protocol flush before publishers start. The Go client measures from publish start until every subscriber receives the expected message count and publishers finish flushing. It rejects client asynchronous errors, timeouts, and wrong payload lengths. This is an expected-count check, not a sequence-number or full-payload integrity check. Subjects use precomputed names, and multi-subject cases use one wildcard subscription per subscriber. These cases measure subject cardinality, not a population of independent exact subscriptions.

RTT uses a persistent responder and fixed reply subscription, 100 warmup requests, then 1,000 sequential measured requests. It measures two server deliveries and responder execution, including queueing/flush delays. It does not measure fresh-inbox churn, one-way latency, or latency under saturated load.

The server CPU measure spans the client invocation, including connection setup and teardown; peak RSS includes warmup. CPU accounting has 10 ms granularity on this host. Process memory does not include the benchmark client. Throughput runs are finite bursts, often shorter than a second, rather than steady-state capacity measurements.

Diagnostics (environment variables affect Wisp only):

```bash
CACHE_CLIFF=1 REPEATS=1 BENCH_OUT=profiling/compare/cliff python3 profiling/bench/run.py
WISP_DISPATCH_CACHE_CAPACITY=200000 CACHE_CLIFF=1 REPEATS=1 BENCH_OUT=profiling/compare/expanded python3 profiling/bench/run.py
WISP_WRITEV_FLUSH_THRESHOLD_BYTES=1 CASES=rtt64 BENCH_OUT=profiling/compare/immediate python3 profiling/bench/run.py
```

Against either running server, `python3 profiling/bench/protocol_probe.py` prints observed queue-group, overlapping-subscription, auto-unsubscribe, and echo/PONG behavior. These bounded probes are separate from the throughput harness.

For the 1 publisher / 1,000 subscriber case (128-byte payload, 100,000
published messages = 100 million subscriber deliveries per measured run):

```bash
CASES=fanout1000 REPEATS=3 BENCH_OUT=profiling/compare/new-fanout1000 python3 profiling/bench/run.py
```

This uses separate subscriber connections and the same CPU affinity as the other
cases. Report aggregate deliveries separately from the publication rate.

## Artifacts in Git

Keep the harness, reports, and compact results/environment JSON supporting the
published comparisons. The baseline diagnostic JSON files are retained because
the original report cites them. Raw profiler captures, server logs, generated
binaries, and intermediate optimization runs are ignored. Previously tracked
historical artifacts remain unchanged.

Use `BENCH_OUT=profiling/local/<run-name>` for new experiments. That directory and
the runner's default timestamped directories are ignored. Promote reviewed final
results and their environment metadata into a named report directory when ready
for version control; leave generated server logs local.

Run `python3 tests/nats_client_integration.py` from the repository root to test
header round trips and typed authorization, permission, and no-responder errors
with the pinned Go client. The test starts its own authenticated Wisp server and
checks that permission errors leave the connection usable.
