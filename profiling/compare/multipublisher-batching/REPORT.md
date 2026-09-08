# Multi-publisher stress: batched admission

Scope: the 8-publisher / 1-subscriber / 64-byte workload from the
[contention investigation](../multipublisher-contention/REPORT.md), 100 million
publications per run on the same host (Ryzen 7 9700X, server CPUs `0-3,8-11`,
client CPUs `4-7,12-15`, nats-server 2.14.6, pinned nats.go client). Persistence
and clustering remain out of scope. All raw rows, environment metadata and binary
hashes are in [experiments.json](experiments.json); the bounded diagnostic
counters are in [diagnostic-counters.json](diagnostic-counters.json).

## Reproduction

The committed `58c9926` binary failed the 100M workload on an otherwise idle
machine: 2 of 5 runs in the first sequence and 4 of 5 in the second, always with
`PendingMessages` at the 65,536-command cap, between 40% and 90% of the way
through the burst. Server CPU for a completed run was about 109 seconds; NATS
completed the same work in about 37 CPU-seconds, so Wisp used about three times
NATS's CPU. NATS itself disconnected the subscriber in 3 of 15 runs across the
day's sequences (`Slow Consumer Detected: MaxPending of 67108864 Exceeded`).

## What the counters showed

A feature-gated diagnostic build (not committed) recorded per-batch write
durations, writer wake-to-poll delay, pressure-wait durations, and admission
counts. Every failing run shows the same picture:

- The writer was not starved. Wake-to-poll delay never exceeded 1.4 ms.
- The writer averaged about 41 messages per socket write (2.4 million writes
  per 100M messages) and almost never found the queue empty. Eight producers
  and the writer each took the recipient's mutex per message.
- In the failure episode, every pressure wait timed out (96 of 96, about 2.8 ms
  each including timer overshoot), the queue rose from the 75% mark to the cap
  without once dropping below it (exactly 16,385 pressured admissions), and
  16,288 admissions happened with an exhausted allowance. Individual writes
  during the episode took 1 to 7 ms and completed fewer than 16K messages in
  about 35 ms, roughly 14 times below the writer's normal rate.

That combination (short writes, no progress, writer runnable) is a socket that
accepts only a few kilobytes at a time, so the subscriber side stopped draining
for tens of milliseconds. Whether the Go application, its runtime, or the kernel
path was responsible was not measured on the client. Wisp's headroom above the pressure mark is 16,384
commands; with eight producers admitting about 1024 commands per 10 ms of
exhausted allowance, that headroom lasts about 20 ms. NATS's byte-only cap holds
about 25 times as many 64-byte messages, which is why it usually rides out the
same client hiccup and occasionally does not.

## Change

Each connection now batches deliveries to a subject's single plain subscriber
and admits them with one reservation and one critical section once 1024
commands or the 64 KiB threshold is reached (one frame may exceed it), and
earlier before the connection blocks on input, before it waits for a pressured
recipient, before any non-publish command, before `+OK`/`-ERR` to the publisher
itself (including fatal protocol errors), and on disconnect. Held deliveries
are bounded per connection but are not counted against the recipient's or the
aggregate pending-byte limits until admitted. A first review found three
ordering gaps in the initial commit (no-responders replies, fatal `-ERR`, and
pressure waits could precede held deliveries); they are fixed in the follow-up
commit and covered by tests; that build completed 3 of 3 further 100M runs at
8.07M deliveries/s and 47.9 CPU-seconds. Fan-out and queue-group deliveries admit directly, after any held
deliveries, so per-publisher wire order is unchanged. Batch admission is all or
nothing against the existing caps and refunds its reservation on rejection. The
writer's queue swap remains; a producer only takes the shared queue's storage
when it is not more than twice its own batch capacity, so producers do not each
retain a backlog-sized allocation after a pressure episode (peak RSS 115 MiB
without that guard, 46 MiB with it).

No cap, threshold, allowance, or worker default changed. The message cap was
tested at 524,288 as a policy alternative: it also completed 5/5 but only
deepened the standing backlog under overload (peak RSS 210 MiB versus 46 MiB)
with no throughput or reliability gain, so it was not adopted.

## Results

Medians use successful runs; the completion column counts every attempt.
Rotating forward/reverse order, fresh server per run, no builds or tests
overlapped a timed sequence.

| Workload | Version | Completed | M deliveries/s | Server CPU-s | Peak RSS MiB |
|---|---|---:|---:|---:|---:|
| 8 pubs / 1 sub, 100M × 64B | `58c9926` | 1/5 | 6.187 | 113.4 | 33.8 |
| 8 pubs / 1 sub, 100M × 64B | batched, no swap guard | 5/5 | 7.996 | 47.8 | 115.4 |
| 8 pubs / 1 sub, 100M × 64B | NATS 2.14.6 | 3/5 | 5.754 | 37.0 | 21.1 |
| 8 pubs / 1 sub, 100M × 64B | batched, swap guard | 5/5 | 7.959 | 47.5 | 45.8 |
| 8 pubs / 1 sub, 100M × 64B | NATS 2.14.6 (same sequence) | 5/5 | 5.786 | 36.9 | 21.6 |
| 1 pub / 1 sub, 20M × 64B | `58c9926` | 3/3 | 6.027 | 3.37 | 8.2 |
| 1 pub / 1 sub, 20M × 64B | batched | 3/3 | 6.089 | 3.34 | 8.3 |
| 1 pub / 1000 subs, 100k × 128B | `58c9926` | 3/3 | 8.216 | 93.9 | 81.1 |
| 1 pub / 1000 subs, 100k × 128B | batched | 3/3 | 9.124 | 86.0 | 76.8 |

Final sequence with the committed binary, after the diagnostics were removed:

| Workload | Version | Completed | M deliveries/s | Server CPU-s | Peak RSS MiB |
|---|---|---:|---:|---:|---:|
| 8 pubs / 1 sub, 100M × 64B | committed batched build | 5/5 | 7.882 | 47.9 | 47.3 |
| 8 pubs / 1 sub, 100M × 64B | NATS 2.14.6 | 5/5 | 5.783 | 36.6 | 21.2 |

Request/reply and subject-cardinality checks with the standard runner (three
repetitions each, NATS run alongside each Wisp binary):

| Case | `58c9926` | batched | NATS alongside |
|---|---:|---:|---:|
| rtt64 p50 / p99 µs | 17.11 / 24.59 | 17.22 / 25.82 | 19.34 / 25.95 and 19.48 / 26.22 |
| topics5000 M deliveries/s (CPU-s) | 5.128 (0.59) | 5.147 (0.59) | 1.934 (1.92) and 1.979 (1.86) |

Batching adds no timer: a held delivery is admitted before the connection
blocks on input, so a lone request is admitted exactly as before. Across all
batched sequences, 18 of 18 default-worker runs of 100M publications completed
(5 of 5 with the exact committed build; the rest with the diagnostic, cap, and
pre-swap-guard variants); the previous binary completed 4 of 10 on the same day.

A CPU profile of the batched build was not captured: `perf_event_paranoid` is 4
on this host and the session had no elevated privileges.

Server CPU per 100M publications fell from about 110 to about 48 seconds, 1.3
times NATS instead of 3 times. Throughput rose because the subscriber receives
about 750 messages per write instead of 41 and spends less of its own CPU on
reads. The single-publisher and fan-out differences are within their observed
run-to-run spread.

Diagnostic counters on the batched build show the new regime: about 134,000
writes per 100M messages, zero admissions with an exhausted allowance, and 92%
of pressure waits ending on relief rather than timeout. Producers spent roughly
half their time in pressure waits, so the system is now paced by the consumer
rather than by server CPU. This is the expected behaviour for an unpaced burst
that exceeds a single consumer's capacity.

## What is and is not established

- Established: per-message admission contention was the dominant CPU cost and
  the reason small writer batches saturated the server; the disconnects came
  from the consumer stalling with only 16,384 commands of headroom.
- Interpretation, not proof: the batched build survives the same client because
  larger writes lower the client's read overhead and pressure waits now throttle
  producers before their allowance runs out. A consumer that truly stops reading
  for longer than the allowance window will still be disconnected at the cap, by
  design, and NATS shows the same failure mode at its own cap.
- Not measured: TLS and authenticated variants of the multi-publisher workload,
  and independent-subject fan-in from many publishers to several subscribers.
  Fan-out and queue groups deliberately bypass batching, so they behave as before.
