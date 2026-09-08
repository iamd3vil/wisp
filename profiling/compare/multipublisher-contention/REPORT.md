# Multi-publisher contention investigation

Scope: NATS Core-style transient messaging. Persistence and clustering are excluded.
The output-queue changes improve successful multi-publisher runs, but **the default
multi-worker configuration still disconnects under extended stress**. Do not treat
successful-run throughput as reliable sustained capacity.

## What the profile says

On the pre-change optimized build, an 8-publisher/1-subscriber CPU sample attributed
15.58% of samples to kernel spin-lock contention, 13.51% to the standard mutex's
contended path, and 7.39% to output admission. The pre-resource-limit build already
spent 16.18% and 15.33% in the first two paths. Most contention therefore predates
metrics and resource limits. Symbol samples alone cannot identify every contested
mutex; the queue-specific experiments below support the recipient queue diagnosis.

Eight publisher tasks and the subscriber writer share one queue mutex. Previously,
the writer removed up to 1024 commands under that lock, and publishers reserved
global capacity while holding it. Moving batch assembly outside the lock and
reserving capacity before locking materially reduce the critical section.

Lightweight profiles used 499 Hz instruction-pointer sampling, without DWARF stack
capture, on 30 million publications. Both completed with zero reported delivery
errors. A heavier 997 Hz DWARF capture itself caused a queue-cap failure and was
excluded from performance conclusions. See [sample summaries](profiles.json).

## Changes

- `e88b8b1`: swap queued commands into a writer-owned queue in constant time;
  reserve aggregate capacity before the recipient mutex. Preserve FIFO ordering,
  hard limits, and accounting across both queues and in-flight writes.
- `58c9926`: wait before admission when a recipient is pressured; wake on recovery
  or close instead of always sleeping. Charge actual elapsed waits against the
  existing allowance and expose `wisp_pressured_connections`.
- The harness records per-version environment overrides and rejects connection
  closure during the completion wait. This does not change its per-message callback.

No output limit or default worker count was raised or changed. Two reusable queues
can retain more allocation capacity after a burst; protocol-byte caps are not RSS caps.

## Why cap failures remain

Diagnostics observed recovery waits actually running, followed by exhausted stall
allowances and admission reaching the 65,536-command cap. A temporary instrumented
run recorded roughly 97 waits totaling 263 ms across publishers, then about 16,300
admissions without remaining allowance. These counters establish budget exhaustion,
not the exact cause of the subscriber's delay. Client GC traces did not establish a
causal GC explanation.

The pressure threshold leaves 16,384 commands of headroom. With 64-byte payloads,
Wisp's command cap binds well before its 64 MiB byte cap. NATS's byte-based policy
has different burst headroom. [NATS 2.14.6's implementation](https://github.com/nats-io/nats-server/blob/v2.14.6/server/client.go)
waits on recovery with bounded timeouts and charges elapsed time per read-loop
invocation. Wisp still uses a 1024-publication window and both message and byte caps.
The policies are similar, not identical. Bounded waits cannot promise lossless
operation when consumers remain behind.

The deterministic pre-admission regression is fixed: a full recipient with a fresh
allowance gets a chance to drain before the next admission closes it. That fix alone
does not eliminate the stress failures.

## Runtime isolation experiment

Using the same pre-admission candidate and CPU affinity, changing only
`TOKIO_WORKER_THREADS` produced:

| Workers | Successful 20M runs | Successful-run median M deliveries/s | Server CPU-seconds |
|---|---:|---:|---:|
| 1 | 2/2 | 6.075 | 3.29 |
| 2 | 0/2 | — | — |
| 4 | 0/2 | — | — |
| Default (8 available logical CPUs) | 1/2 | 7.095 | 20.50 |

Five subsequent one-worker runs of **100 million publications each all completed**:
median 6.082M deliveries/s, 16.41 server CPU-seconds per run. Five corresponding
100M runs with the candidate's default workers all failed. These are diagnostic
sets, not an alternating same-length comparison against NATS; some diagnostic runs
overlapped functional checks, so their timing is not a controlled comparison. One worker is an
opt-in workload-specific setting, not a validated replacement default for TLS,
multiple independent subjects, or 1000 subscribers.

This strongly implicates shared queue contention and runtime scheduling in the CPU
cost and overload behavior. It does not establish which scheduling event triggers
every disconnect. The next architectural experiment should batch producer admission
or give each hot output queue a single owner, then check fairness across unrelated
subscribers. A smaller worker default should not substitute for that evaluation.

## Final controlled comparison

No builds or tests overlapped this sequence. Medians below use successful runs only;
the success column includes every attempted run. Failed samples are not silently dropped.

| Workload | Version | Completed | M deliveries/s | CPU-seconds | Peak RSS MiB |
|---|---|---:|---:|---:|---:|
| 1 pub / 1 sub, 20M × 64B | before | 3/3 | 6.128 | 3.32 | 8.5 |
| 1 pub / 1 sub, 20M × 64B | after | 3/3 | 6.059 | 3.35 | 8.0 |
| 1 pub / 1000 subs, 100k × 128B | before | 3/3 | 9.636 | 81.91 | 68.1 |
| 1 pub / 1000 subs, 100k × 128B | after | 3/3 | 9.678 | 81.61 | 65.5 |
| 8 pubs / 1 sub, 20M × 64B | before | 3/5 | 5.454 | 25.00 | 14.2 |
| 8 pubs / 1 sub, 20M × 64B | after | 5/5 | 6.681 | 21.47 | 33.7 |
| 8 pubs / 1 sub, 20M × 64B | nats | 5/5 | 5.872 | 7.28 | 21.1 |

Successful-run medians improve by 22.5% against the previous Wisp build with
14.1% less CPU time. Wisp is 13.8% faster than NATS in this finite workload,
but consumes 2.95× its server CPU time. Before Wisp failed 2/5 runs; after Wisp
and NATS completed 5/5. The longer candidate stress failures above prevent treating
this shorter successful set as proof of reliability.

Single-publisher median throughput changes by −1.1%; 1000-subscriber aggregate
throughput changes by +0.4%. These small differences sit within the observed
run-to-run variation. The fanout workload delivers 100 million messages per run;
its publication rate is aggregate delivery rate divided by 1000.

The after multi-publisher RSS median is higher (two retained queues); limits track
protocol work, not allocator capacity. See [all final rows and binary metadata](verified.json).

## Experiments retained

[Experiments and environment metadata](experiments.json) retain all measured failures:

- Queue swap alone: about 6.29M/s; moving reservations outside the lock: 6.94M/s
  in the three-repeat variant set. Padding had inconsistent gains; replacing the
  queue mutex with `parking_lot` was slower and was rejected.
- An early notification candidate passed five 20M runs, then failed four of five
  100M runs. The pre-admission candidate failed all five default-worker 100M runs.
- An earlier paired comparison had failures in both Wisp versions; NATS completed
  all five 20M runs at median 5.901M/s and 7.20 CPU-seconds.
- The first `final` sequence was aborted and is explicitly marked incomplete.
- `single`, `fanout`, and `reviewed` overlapped compilation/testing. They are retained
  but excluded from final timing claims and replaced by `verified-*` runs.

Raw profiler captures, generated logs, binaries, and temporary diagnostics remain
ignored. Failure rows have no valid delivery throughput and are never counted as
successful samples.

## Validation and reproduction

32 Rust tests and 52 Python integration tests pass, including per-publisher ordering
and exact payload checks across eight concurrent publishers, FIFO across queue swaps,
close/refund accounting, pressure notifications, and pre-admission recovery. Formatting,
strict Clippy, and the release build pass. No builds or tests run during the final
`verified-*` sequence.

Use the [comparison runner](../../bench/README.md) with preserved prebuilt binaries.
Default affinity is server `0-3,8-11`, client `4-7,12-15`; each receives four distinct
physical cores on this host. Results are plaintext on one shared host, with rotating
forward/reverse order and a fresh server per sample. Environment JSON records binary
hashes, benchmark hash, workload, affinity, and overrides. The before binary is
`f0bf8e5` (same production source as `8fbe4b9`); the final after binary is `58c9926`.
