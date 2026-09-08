# One publisher, 1,000 subscribers — 2026-09-08

Wisp completes this workload **4.37× faster than NATS** by median delivery throughput. All six measured runs complete with the expected subscriber counts and no reported client errors.

Three runs per server, one publisher connection, 1,000 separate subscriber connections, one exact subject, 128-byte payloads, and 100,000 publications per measured run. Each subscriber receives 100,000 messages: **100 million aggregate deliveries per run**. The publisher rate and aggregate delivery rate are distinct.

| Metric (median) | Wisp | NATS 2.14.6 |
|---|---:|---:|
| Aggregate deliveries/sec | 9,023,597 | 2,066,099 |
| Publications/sec, measured through completed delivery | 9,024 | 2,066 |
| Time to complete 100 million deliveries | 11.08 s | 48.40 s |
| Server CPU time | 87.38 CPU-s | 370.99 CPU-s |
| Peak server RSS | 61.2 MiB | 92.8 MiB |

Wisp uses **76.4% less server CPU time** for the same delivered count. This is total CPU cost, not instantaneous CPU utilization: both servers use their allotted CPUs heavily.

Run ranges: Wisp **8.76–9.04 million deliveries/sec**, NATS **1.95–2.11 million/sec**.

## Scaling relative to 100 subscribers

The earlier final 100-subscriber comparison used the same 128-byte payload and 100,000 publications: Wisp delivered 15.02 million/sec and NATS 5.84 million/sec. At 1,000 subscribers, aggregate throughput falls to 9.02 million/sec and 2.07 million/sec respectively. Wisp still incurs extra overhead as fan-out grows, but its advantage over NATS widens from about 2.6× to 4.4×. These are separate measurement sessions on the same shared host, not a controlled scalability curve.

## Method and limits

Fresh release build; unchanged server source. Same pinned Go client and loopback TCP as the previous comparison. Server CPU affinity is `0-3,8-11`; client affinity is `4-7,12-15`, giving each four physical cores/eight logical CPUs on the Ryzen 7 9700X. Server order alternates across repetitions, with a fresh server and untimed 10,000-publication warmup per run. Subscription flushes establish readiness before timing starts. The file descriptor limit is 1,048,576.

The benchmark waits for every subscriber to reach its expected count and checks payload length and asynchronous client errors. It does not verify per-message sequence numbers or measure loaded latency. Server CPU spans the benchmark-client invocation, including setup/teardown; peak RSS includes warmup and excludes client memory. The host runs other services, and client/loopback costs are part of these measurements. Three medians do not establish performance on other hardware or over a real network.

## Reproduce

```bash
cargo build --release --locked
CASES=fanout1000 REPEATS=3 BENCH_OUT=profiling/compare/new-fanout1000 python3 profiling/bench/run.py
```

See [harness setup](../../bench/README.md), [raw results](results.json), [summary](summary.json), and [binary/source metadata](environment.json). Per-run server logs are generated locally and ignored by Git.
