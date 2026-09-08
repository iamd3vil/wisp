# Multithreaded stress investigation handoff

Snapshot: production code through `58c9926`, benchmark harness through `b5a14f7`,
results through `1f09a34`. This document records the investigation state for the next
session; it does not claim the remaining stress failure is fixed.

## Objective and priority

Make Wisp competitive with NATS Core under sustained concurrent publishing, including
CPU efficiency and predictable slow-consumer handling. Persistence and JetStream are
out of scope. Clustering comes last. Continue making atomic conventional commits
with explanatory bodies.

My assessment: this blocks a broad claim that Wisp is better than NATS or ready for
sustained multi-publisher production workloads. It does not block development.
Disconnecting an actually slow consumer is expected behavior. The unresolved issue
is whether contention or scheduling makes an otherwise capable subscriber appear
slow. Do not equate a correctly enforced queue cap with acceptable system behavior.

## What is established

The hot workload is **8 publishers, 1 subscriber, one subject, 64-byte payloads**,
using separate TCP connections and the pinned Go NATS client. Many producer tasks
contend with one subscriber writer on the same output queue mutex.

The last controlled 20-million-publication comparison was:

| Server | Completed runs | Median M messages/sec | Median server CPU-seconds |
|---|---:|---:|---:|
| Wisp before (`f0bf8e5`) | 3/5 | 5.454 | 25.00 |
| Wisp after (`58c9926`) | 5/5 | 6.681 | 21.47 |
| NATS 2.14.6 | 5/5 | 5.872 | 7.28 |

Medians use successful runs only. Wisp's 22.5% throughput improvement and 14.1% CPU
reduction are real measurements, but selection of successful runs limits the
comparison. Wisp still used 2.95 times NATS's server CPU. Multi-publisher median
peak RSS increased from 14.2 to 33.7 MiB; retaining two queue allocations has a cost.

Longer diagnostic runs exposed what the shorter comparison missed:

- The pre-admission candidate failed **5/5 runs of 100 million publications** with
  default workers, reaching the pending-message cap.
- The same candidate with `TOKIO_WORKER_THREADS=1` completed **5/5 runs of 100 million
  publications** without reported delivery errors. Median throughput was 6.082M/sec
  and server CPU time was 16.41 seconds per run.
- A smaller 20M worker sweep completed 2/2 with one worker, 0/2 with two, 0/2 with
  four, and 1/2 with the default eight available logical CPUs.

These worker experiments are diagnostic, not a controlled same-length NATS
comparison. Some overlapped functional checks. Reproduce them cleanly before
changing defaults or using their timing as a headline result. Five successful
one-worker runs are encouraging evidence, not a general reliability guarantee.

The final controlled regression checks completed all runs: single-publisher
throughput changed by −1.1%; 1 publisher / 1000 subscribers changed by +0.4%.
Those differences were small relative to observed run variation.

## Current implementation and semantics

- `e88b8b1` moves global output reservation before the recipient mutex and swaps
  shared queued work into a writer-owned queue in constant time. Batch assembly
  happens outside the lock. Older local work precedes newer shared work.
- `58c9926` replaces fixed post-admission sleeps with pressure checks **before**
  admission and notification-based waits. A full recipient with a fresh allowance
  now has a chance to recover before its next admission disconnects it.
- Pressure starts at 75% of either per-connection limit. Each wait requests at most
  2 ms and ends on recovery, closure, or timeout. Actual elapsed waiting consumes
  a 10 ms allowance per publisher per 1024 publications, shared across recipients.
  Scheduling can cause timeout overshoot. Once allowance is exhausted, admissions
  continue and hard caps can close the connection.
- Defaults remain 65,536 pending commands, 64 MiB pending protocol bytes, and a
  10-second batch write deadline. Accounting covers shared queued work, local queued
  work, and the in-flight batch. Global reservations also cover admissions in progress.
- Exceeding a cap closes the entire subscriber connection and discards pending
  output. There is no replay. `wisp_pressured_connections` exposes pressure state;
  `wisp_output_limit_disconnects_total` distinguishes failure reasons.

Do not silently raise caps, extend waits indefinitely, or switch to one worker just
to make the benchmark pass. A deliberate policy change needs separate justification
and before/after evidence, including effects on healthy recipients.

## My current interpretation

**Contention is a demonstrated performance problem. Its exact connection to each
disconnect remains a hypothesis.** The pre-change optimized CPU profile spent 15.58%
of samples in a kernel contended spin-lock path, 13.51% in the standard mutex's
contended path, and 7.39% in output admission. Much of this existed before metrics
and resource limits. Symbols alone cannot attribute every lock, but queue-specific
changes improved throughput and the one-worker result strongly supports the diagnosis.

The key question is what stops output progress while publishers consume their wait
allowances. Possibilities include writer scheduling delays, repeated mutex contention,
actual socket/client backpressure, or an overly coarse pressure allowance window.
These are not yet separated experimentally. Client GC traces did not establish GC
as the cause; do not carry that forward as a finding.

Temporary instrumentation observed about 97 waits totaling 263 ms across publishers,
followed by about 16,300 admissions with exhausted allowance before a cap failure.
This proves that waits occur and allowance exhaustion matters. It does not prove why
the writer or consumer failed to recover. The 75% threshold leaves only 16,384 commands
of headroom, and for small messages the command cap binds well before the byte cap.

The prior source comparison found that NATS also uses bounded, recovery-aware waits,
but resets its allowance per read-loop invocation. Wisp resets per 1024 publications
and enforces both command and byte caps. Therefore defaults are not equivalent in
burst tolerance. See the source link and details in the [investigation report](profiling/compare/multipublisher-contention/REPORT.md).

## Suggested next session

1. **Reproduce before redesigning.** Run the current committed binary with 1, 2, 4,
   and 8 explicit workers, 100M publications, at least five repeats, plus NATS with
   the same client and affinity. Keep every failure. Run no builds, tests, or heavy
   profiler alongside the timing sequence. Record whether failure occurs early in
   the burst or after sustained operation, rather than inferring it from client exit.
2. **Explain one failure with bounded instrumentation.** Correlate queue occupancy,
   publisher allowance exhaustion, writer wake-to-poll delay, queue-lock wait/hold
   time, and socket write progress. Distinguish a writer that cannot get CPU/lock
   from one whose socket cannot accept bytes. Measure actual elapsed waits and
   scheduling overshoot. Use sampled counters or a bounded event buffer; per-message
   logs would change the workload. Collect client-side progress separately if needed.
3. **Test one small hypothesis at a time.** First isolate reader/writer fairness and
   the allowance reset window. A read-boundary reset is a policy experiment, not a
   proven fix; preserve a bound for unusually large buffered input. Do not add
   unbounded waits or await midway through a publication's fanout without reviewing
   cancellation and partial-delivery semantics.
4. **Then evaluate ownership/batching if contention remains dominant.** Producer
   admission batching or a single owner for each hot output queue could reduce
   cross-thread synchronization per message. A separate reader runtime is another
   untested option, with substantial lifecycle and fairness implications. Measure
   independent subjects and slow/healthy recipients together so a hot queue cannot
   monopolize unrelated traffic. Do not start with a wholesale runtime rewrite.

Changing worker count changes both parallelism and offered load. One worker may
avoid contention, pace publishers, improve writer fairness, or combine these effects.
Its success alone cannot distinguish these explanations. A rate-controlled test
below demonstrated consumer capacity would help separate server starvation from
legitimate transient overload; the existing harness is an unpaced finite burst.

## Reproduction starting point

The runner requires Linux `taskset`, Go, Rust, Python, a free port 4222, and suitable
CPU affinity. Existing defaults use server `0-3,8-11` and client `4-7,12-15`, four
separate physical cores each on the original host. Inspect the current machine's
CPU topology before reusing them. NATS 2.14.6 was used; preserve the reference binary.

Build once, before starting measurements:

```bash
cargo build --release --locked
mkdir -p /tmp/wisp-stress-handoff
cp target/release/wisp /tmp/wisp-stress-handoff/wisp
(cd profiling/bench && go build -o /tmp/wisp-stress-handoff/bench .)
```

A clean worker comparison (choose a fresh `BENCH_OUT` for each invocation):

```bash
BENCH_BIN=/tmp/wisp-stress-handoff/bench \
WISP_VERSIONS='{"one":"/tmp/wisp-stress-handoff/wisp","two":"/tmp/wisp-stress-handoff/wisp","four":"/tmp/wisp-stress-handoff/wisp","eight":"/tmp/wisp-stress-handoff/wisp"}' \
VERSION_ENV='{"one":{"TOKIO_WORKER_THREADS":"1"},"two":{"TOKIO_WORKER_THREADS":"2"},"four":{"TOKIO_WORKER_THREADS":"4"},"eight":{"TOKIO_WORKER_THREADS":"8"}}' \
PUBLISHERS=8 SUBSCRIBERS=1 PAYLOAD_SIZE=64 MESSAGES=100000000 REPEATS=5 \
BENCH_OUT=profiling/local/stress-handoff-workers \
python3 profiling/bench/compare_versions.py
```

For a NATS pair, use `WISP_VERSIONS` labels pointing to Wisp and the NATS executable;
use `VERSION_ENV` only for the Wisp label. Explicit worker settings must go through
`VERSION_ENV`: the runner clears inherited `WISP_*` and `TOKIO_*` overrides.
See the [harness documentation](profiling/bench/README.md) for other workloads.

The Go benchmark checks expected counts, payload lengths, and client errors; it does
not check every payload's identity or ordering. Connection closure invalidates the
completion wait, but publishers finish before that wait, so failure reporting can
lag subscriber closure. Failed-run CPU time may include publishing after the
subscriber disappeared and must not be compared as completed-work efficiency.
`tests/multipublisher_integration.py` separately checks exact payloads and per-publisher
ordering on a smaller workload.

## Acceptance criteria

Before calling this resolved, demonstrate repeatable long-run delivery to a healthy
subscriber at a stated supported load, without cap disconnects caused by server
starvation. Repeat against NATS on the same host and report failures, CPU, memory,
and completed throughput, not just the fastest successful sample.

Also verify that a genuinely stalled consumer remains bounded and disconnects
predictably, healthy recipients keep progressing, FIFO and budget accounting survive
concurrency/cancellation, and single-publisher, independent-subject, queue-group,
1000-subscriber, and TLS/auth workloads do not suffer material regressions. Add
rate-controlled latency/fairness measurements if changing scheduling or batching.
Do not require arbitrary overload to be lossless; define the offered load and reader
behavior so the result is interpretable.

Latest validation was 32 Rust tests, 52 Python integration tests, formatting, strict
Clippy, and a release build. Run relevant checks after implementation changes;
functional passes do not replace the stress acceptance checks.

## Evidence and pitfalls to retain

- [Full investigation](profiling/compare/multipublisher-contention/REPORT.md),
  [final controlled rows](profiling/compare/multipublisher-contention/verified.json),
  [experiments including failures](profiling/compare/multipublisher-contention/experiments.json),
  and [profile summaries](profiling/compare/multipublisher-contention/profiles.json).
- Ignored local material is under `profiling/local/multipub/`; old binaries may be
  under `/tmp/wisp-path-build/` and tools under `/tmp/wisp-bench-tools/`. These paths
  are disposable, not prerequisites for a new session. Verify hashes against metadata.
- `parking_lot` was slower in the queue experiment; padding gave inconsistent gains.
  Do not repeat these without a new hypothesis.
- Heavy 997 Hz DWARF profiling induced a failure. Lightweight 499 Hz IP-only profiles
  completed. Profiling is a separate experiment from throughput measurement.
- An early `final` sequence was aborted. `single`, `fanout`, and `reviewed` overlapped
  builds/tests and were excluded. Use `verified-*` for final timing conclusions.
- Do not share Cargo target directories across archived revisions with stale mtimes:
  that previously reused an incorrect executable. Use isolated builds and record hashes.
- Keep compact reviewed evidence and reports in Git; leave raw captures, logs, generated
  binaries, and temporary instrumentation ignored. No temporary diagnostic counters
  are part of the committed implementation.
