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

## Isolating changes between Wisp versions

Build revisions into separate target directories and preserve each executable.
`compare_versions.py` compares prebuilt binaries without compiling during timing;
it records executable hashes, parameters, actual run order, CPU time, RSS and
failures. It runs forward/reversed pairs and rotates the starting version between
pairs. The default is five runs/version with 20 million 64-byte publications.
It clears Wisp/Tokio environment overrides so each binary uses its own defaults.
For explicit runtime experiments, `VERSION_ENV` maps version labels to environment
overrides; these are recorded in `environment.json`. For example:

```bash
VERSION_ENV='{"one":{"TOKIO_WORKER_THREADS":"1"}}' WISP_VERSIONS='{"one":"/tmp/wisp-after"}' PUBLISHERS=8 MESSAGES=100000000 BENCH_OUT=profiling/local/one-worker python3 profiling/bench/compare_versions.py
```

The client also rejects connection closure while waiting for completed deliveries,
avoiding the extra 60-second delivery timeout after a subscriber disconnects.
Publisher completion still precedes that delivery wait.

```bash
WISP_VERSIONS='{"before":"/tmp/wisp-before","after":"/tmp/wisp-after"}' BENCH_OUT=profiling/local/version-pair python3 profiling/bench/compare_versions.py
```

Use `MESSAGES`, `PAYLOAD_SIZE`, `PUBLISHERS`, `SUBSCRIBERS`, and `REPEATS` to select
the workload. CPU and benchmark-binary overrides match the NATS runner. Both scripts
require an unused port 4222. Failed runs invalidate that run's throughput; retain
and report them alongside successful samples. The [publish-path report](../compare/path-regression/REPORT.md)
contains commit attribution, sampled CPU profiles and a paired optimization check.

## Two-node cluster

`run_cluster.py` starts two servers that list each other as routes, waits until
both report the route and their route connections have been unchanged for 1.5 s
(nats-server replaces pooled duplicate connections about a second after a mutual
dial, and messages on a replaced connection are lost), then publishes to node A
while subscribers (and the RTT responder) connect to node B through the client's
`-suburl` flag, so every message crosses one route. `TOPOLOGIES` lists node A-B pairs; mixed pairs such
as `wisp-nats` and `nats-wisp` exercise interoperability as well as speed. The
client waits 500 ms after subscribing whenever `-suburl` differs from `-url`,
because interest crosses a route asynchronously. Ports 4222-4223, 6222-6223 and
8222-8223 must be free; server CPU time is reported per node.

```bash
TOPOLOGIES=nats-nats,wisp-wisp,wisp-nats,nats-wisp BENCH_OUT=profiling/local/cluster python3 profiling/bench/run_cluster.py
```

## Subscriber stall tolerance

`stall_tolerance.py` starts one server on port 4333 (server CPUs `0-3,8-11`),
connects one raw subscriber and eight raw publishers that stream 64-byte
publications as fast as the socket accepts, reads for 0.5 s, stops reading for
the requested pause, then resumes and reports whether the server disconnected
the subscriber. A binary whose name contains `nats` is started with `-p 4333`;
extra `KEY=VALUE` arguments become server environment variables:

```bash
python3 profiling/bench/stall_tolerance.py target/release/wisp 400
python3 profiling/bench/stall_tolerance.py target/release/wisp 400 WISP_MAX_PENDING_MESSAGES=65536
python3 profiling/bench/stall_tolerance.py /tmp/wisp-bench-tools/nats-server 400
```

Survival depends on the headroom between the pressure mark and the cap and on
how fast publishers admit once their stall allowance is exhausted, so results
are host-specific. It is a policy experiment, not a throughput measurement.
