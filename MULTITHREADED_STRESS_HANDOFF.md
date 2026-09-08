# Multithreaded stress investigation handoff

Snapshot: production code through the batched-admission commit that follows
`07c3b14`; evidence in
[profiling/compare/multipublisher-batching](profiling/compare/multipublisher-batching/REPORT.md).
This supersedes the previous handoff's open question. The failure is explained
and did not reproduce in 18 runs across batched variants (5 of 5 with the exact
committed build); the remaining gaps are listed at the end.

## Objective and priority

Make Wisp competitive with NATS Core under sustained concurrent publishing,
including CPU efficiency and predictable slow-consumer handling. Persistence and
JetStream are out of scope. Clustering comes last. Continue making atomic
conventional commits with explanatory bodies.

## What was established this session

The hot workload is 8 publishers, 1 subscriber, one subject, 64-byte payloads,
100 million publications per run, on the original host with the original CPU
affinity and NATS 2.14.6.

- The committed `58c9926` binary failed 6 of 10 idle-machine runs at the
  65,536-command cap. NATS failed 3 of 15 runs at its own 64 MiB cap.
- Bounded diagnostic counters (feature-gated, not committed) showed the writer
  was never starved (wake-to-poll under 1.4 ms) but averaged 41 messages per
  socket write, because eight producers and the writer took the recipient
  mutex per message. That contention cost about 1 µs of CPU per publication
  and put Wisp at three times NATS's CPU.
- In every failure, all pressure waits timed out, the queue rose from the 75%
  mark to the cap without dipping, and the writer completed under 16K messages
  in about 35 ms with short, unproductive writes. The subscriber's socket had
  stopped accepting bytes: the Go client stalled. With 16,384 commands of
  headroom and eight producers admitting about 1024 commands per 10 ms of
  exhausted allowance, a stall over about 20 ms is fatal. NATS holds about 25
  times as many 64-byte messages above its own pressure mark.

## What changed

Producer-side batched admission (see `PendingDeliveries` in `src/handler.rs`
and `Sender::try_send_batch` in `src/outbound.rs`): a connection holds
deliveries to a subject's single plain subscriber and admits them with one
reservation and one critical section, bounded at 1024 commands or 64 KiB, and
always flushed before the connection blocks on input, before any non-publish
command, before `+OK`/`-ERR` to itself, at the 1024-command yield, and on
disconnect. Fan-out and queue groups admit directly after any held deliveries,
so per-publisher wire order is preserved. Batch admission is all-or-nothing
against the existing caps. The producer only takes over the shared queue's
storage when it is at most twice its own batch capacity, which keeps peak RSS
at about 46 MiB rather than 115 MiB.

A follow-up commit encodes each batch into one wire frame at admission
(`ServerCommand::Frame` carries the message count), so a backlog costs the
recipient protocol bytes rather than a 128-byte entry per message and the
writer no longer encodes per message. With that, the default pending-message
limit is 524,288 and pressure starts at half of either limit, as in NATS.
`profiling/bench/stall_tolerance.py` measures the effect: the old defaults
disconnected a subscriber that paused reading for 50 ms; the committed
defaults survive 400 ms and disconnect between 400 and 550 ms; NATS survives
400 ms and disconnects between 400 and 700 ms. Peak RSS in the stress case is
73 MiB against 46 MiB with the old cap, the cost of the deeper allowed backlog.
Keep the queue entry at 128 bytes: adding a field to it cost 20% of fan-out
throughput before the count moved into the `Frame` variant.

Results: every default-worker 100M run of every batched build completed (31
runs across variants; 5 of 5 for the committed build at 7.97M messages/s and
50 server CPU-seconds), versus 4 of 10 at 6.2M/s and 113 CPU-seconds for the
previous binary and 5.7M/s and 37 CPU-seconds for NATS. Single publisher
6.16M/s (+4%), 1000-subscriber fan-out within its run-to-run spread,
request/reply p50 16.9 µs against NATS 20.3, 5000-subject case unchanged. 35 Rust tests, 52 Python integration tests,
formatting, strict Clippy, and the release build pass.

## Interpretation and limits

Diagnostic counters on the batched build show zero exhausted-allowance
admissions and 92% of pressure waits ending on relief. Producers spend about
half their time waiting, so the system is paced by the consumer. Why the client
no longer stalls long enough to hit the cap is an interpretation, not a proof:
larger writes reduce the client's read overhead, and pressure now throttles
producers before their allowance runs out. A consumer that stops reading for
longer than the allowance window is still disconnected at the cap, by design.

## Suggested next steps

1. Keep the stress case in regular runs: 8 pubs / 1 sub / 100M, five repeats,
   with NATS alongside, using `profiling/bench/compare_versions.py`. Treat any
   default-worker failure as a regression and capture the server log.
2. Measure the multi-publisher workload under TLS and authentication, and a
   fan-in with several subscribers on independent subjects. Batching bypasses
   fan-out and queue groups, so those paths still admit per message; that is
   a possible further optimization, not a deficit against NATS, which Wisp
   already beats 4.4x on the recorded 1000-subscriber fan-out
   (`profiling/compare/fanout1000`) at a quarter of the CPU.
3. If CPU still matters, the 499 Hz profile of the committed build is 89%
   Wisp / 6% kernel; the top symbols are the publish path (23%), delivery
   (10%), the reader loop (9%), control-line parsing (7%), frame encoding
   (6%), and input buffer splitting (5%). Per-delivery header `Bytes`
   refcount traffic and the per-subscription delivered counter remain
   contended atomics per message. `sudo perf record` works on this host.
4. A rate-controlled harness below the consumer's demonstrated capacity would
   separate server starvation from legitimate overload more cleanly than the
   current unpaced burst.

## Reproduction

```bash
cargo build --release --locked
mkdir -p /tmp/wisp-stress
cp target/release/wisp /tmp/wisp-stress/wisp
(cd profiling/bench && go build -o /tmp/wisp-stress/bench .)
BENCH_BIN=/tmp/wisp-stress/bench \
WISP_VERSIONS='{"wisp":"/tmp/wisp-stress/wisp","nats":"/tmp/wisp-bench-tools/nats-server"}' \
PUBLISHERS=8 SUBSCRIBERS=1 PAYLOAD_SIZE=64 MESSAGES=100000000 REPEATS=5 \
BENCH_OUT=profiling/local/stress-$(date +%s) \
python3 profiling/bench/compare_versions.py
```

Do not build, test, or profile alongside a timed sequence. Diagnostic counters,
when needed again, should stay behind a Cargo feature and out of commits.
