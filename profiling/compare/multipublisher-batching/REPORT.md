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

## Frame-encoded batches and headroom

The remaining gap after batching was burst tolerance: 16,384 commands of
headroom above the pressure mark, about 20 ms of eight-producer exhausted-
allowance admission, versus roughly 25 times that in NATS's byte-only cap.
Raising the message cap alone had cost 210 MiB of peak RSS because every queued
message held a 128-byte entry plus a pinned input chunk.

The follow-up commit encodes each producer batch into one contiguous wire frame
at admission time. The queue then holds one entry per frame with the message
count it carries, so a backlog costs the recipient its protocol bytes, the
writer no longer encodes per message, and payload slices no longer pin input
chunks. With that in place the default pending-message limit rises to 524,288 and the
pressure mark moves from 75% to 50% of either limit, as in NATS. At 64-byte
payloads that is about 262,000 messages of headroom above the pressure mark,
sixteen times before, while the 64 MiB byte limit still bounds memory. Fan-out and queue groups still
queue one entry per message, so the message limit remains their memory bound.

| Workload (100M × 64B, 8 pubs / 1 sub) | Completed | M deliveries/s | Server CPU-s | Peak RSS MiB |
|---|---:|---:|---:|---:|
| frames, cap 524,288 (default) | 5/5 | 8.033 | 49.5 | 91.9 |
| frames, cap 65,536 | 5/5 | 7.996 | 49.4 | 30.1 |
| NATS 2.14.6, same sequence | 3/5 | 5.867 | 36.1 | 74.7 |
| earlier: per-message entries, cap 524,288 | 5/5 | 7.941 | 48.6 | 209.8 |

NATS's peak RSS in this sequence also reflects a deep backlog: its consumer
stalled long enough to disconnect in two runs. Regression checks for the frame
build: single publisher 6.27M/s at 3.23 CPU-s (previous 5.92M/s, 3.43),
rtt64 p50/p99 16.98/20.6 µs (previous 17.2/25.8; NATS alongside 19.5/24.8),
topics5000 5.14M/s (unchanged). The first frame build queued the
message count in every entry, growing it from 128 to 136 bytes; 1000-subscriber
fan-out, which queues one entry per delivery, dropped from 8.9M to 7.2M
deliveries/s over five runs each. Carrying the count in a dedicated `Frame`
command variant restored the entry size and the fan-out result (8.92M versus
8.89M deliveries/s, equal CPU). See the `frames-fanout-regression-first` and
`frames-variant-fanout` rows.

### Subscriber stall tolerance

`profiling/bench/stall_tolerance.py` streams 64-byte publications from eight
raw publishers into one raw subscriber, stops reading for a fixed pause, then
resumes. Whether the server disconnects the subscriber is the measurement
([rows](stall-tolerance.json)):

| Pause | Wisp, cap 65,536, pressure 75% | Wisp, cap 524,288, pressure 75% | Wisp, cap 524,288, pressure 50% (committed) | NATS 2.14.6 |
|---:|---|---|---|---|
| 50 ms | disconnected | survived | survived | survived |
| 150 ms | disconnected | survived | survived | survived |
| 400 ms | disconnected | disconnected | survived | survived |
| 550 ms | | | disconnected | |
| 700 ms | | | | disconnected (2/2) |
| 1000 ms | disconnected | disconnected | disconnected | disconnected |

The previous defaults lost the subscriber at a 50 ms pause; the committed
defaults survive 400 ms and lose it between 400 and 550 ms, against NATS's
400 to 700 ms. Wisp accepts about 2.6 times as many publications per second
from these raw publishers, so its backlog also fills faster once the stall
allowance is exhausted. These are single runs per cell on one host.

### Final measurements for the committed build

| Workload | Version | Completed | M deliveries/s | Server CPU-s | Peak RSS MiB |
|---|---|---:|---:|---:|---:|
| 8 pubs / 1 sub, 100M × 64B | committed (frames, cap 524,288, 50%) | 5/5 | 7.969 | 50.4 | 72.8 |
| 8 pubs / 1 sub, 100M × 64B | NATS 2.14.6 | 5/5 | 5.676 | 37.3 | 21.4 |
| 1 pub / 1 sub, 20M × 64B | previous batched build | 3/3 | 5.919 | 3.41 | 20.3 |
| 1 pub / 1 sub, 20M × 64B | committed | 3/3 | 6.155 | 3.30 | 9.5 |
| 1 pub / 1000 subs, 100k × 128B | previous batched build | 5/5 | 8.946 | 88.4 | 74.9 |
| 1 pub / 1000 subs, 100k × 128B | committed | 5/5 | 8.452 | 92.9 | 77.0 |
| rtt64 p50 / p99 µs | committed | | 16.86 / 21.43 | | |
| rtt64 p50 / p99 µs | NATS alongside | | 20.26 / 26.11 | | |
| topics5000 | committed | 3/3 | 5.102 | 0.60 | |

The fan-out rows overlap in range (8.18 to 8.98 versus 7.87 to 9.21); the
earlier five-run pair of the same code measured 8.92 against 8.89. Peak RSS
in the stress case is higher than before (72.8 versus 46 MiB) because the
backlog may now legitimately grow to 262,000 messages before producers pause;
that is the cost of the headroom, and it is a third of what the same headroom
cost with per-message queue entries.

The 499 Hz profile of the frame build (`perf record -g`, 7,000 samples) is 89%
in Wisp itself and 6% kernel, against roughly 30% kernel spin-lock and mutex
paths before batching. The top symbols are the publish path (23%), delivery
(10%), the reader loop (9%), control-line parsing (7%), frame encoding (6%),
and input buffer splitting (5%). The writer no longer appears above 1%.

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
