# Slow-consumer isolation — 2026-09-08

Wisp now bounds pending output per connection and disconnects slow consumers,
replacing the previous indefinite wait on a full 1024-command channel.

## NATS reference

The pinned comparison server is NATS 2.14.6. Its defaults are 64 MiB pending
output and a 10-second write deadline, confirmed in the
[versioned constants](https://github.com/nats-io/nats-server/blob/v2.14.6/server/const.go).
[NATS client handling](https://github.com/nats-io/nats-server/blob/v2.14.6/server/client.go)
closes clients whose pending bytes exceed the limit and normally closes clients
on write timeout. Above 75% pending bytes, it permits short producer stalls
(2–5 ms, with a 10 ms allowance per read-processing batch).
See also [NATS configuration](https://docs.nats.io/reference/config/) and
[slow-consumer documentation](https://github.com/nats-io/nats.docs/blob/master/running-a-nats-service/nats_admin/slow_consumers.md).
Server-side disconnection differs from a NATS client library overflowing its own
subscription queue: that library can drop locally while keeping the connection.

## Wisp policy

- Defaults: 64 MiB pending protocol bytes, 65,536 pending output commands, 10-second
  deadline per batch write. All three are configurable through the README's
  environment variables; nonpositive or invalid values fail startup.
- Accounting includes headers, payloads, CRLFs, control responses, and the entire
  in-flight writer batch. Successful writes release both budgets. The byte limit
  is not a process RSS limit: shared allocation backing, queue metadata, encoded
  writer buffers, and kernel socket buffers have separate memory costs.
- At 75% of either limit, a producer may sleep for 2 ms after admitting the current
  publication to all recipients. At most five sleeps are requested per 1024
  publications, across all subscribers combined. Scheduling can extend actual
  elapsed time. This approximates NATS's bounded stall policy; it does not copy
  its drain notification or per-read-loop accounting exactly.
- Equality with the hard limit is allowed; the next admission that would exceed
  it closes the entire connection. No producer waits for queue space or socket
  progress. Multiple publishers cannot race past the bounds.
- A write deadline covers the whole batch, including partial writes. Expiry closes
  the connection instead of retrying a partially written protocol frame.
- Closure discards queued output, cancels the writer, removes all subscriptions,
  and rejects subsequent admission. Bytes already accepted by the kernel may
  still arrive. There is no guarantee of a final `-ERR` on a blocked socket.
- Other subscribers continue; queue groups try another eligible member when
  admission fails. A publisher subscribing on the same connection can itself be
  disconnected because limits apply to connections, not individual SIDs.
- Each slow closure logs client ID, reason (`PendingBytes`, `PendingMessages`,
  `WriteDeadline`), pending counts, limits, and a global cumulative count. This
  adds logs, not a monitoring endpoint.

This is Core-style best-effort delivery: pending messages lost on disconnection
are not persisted or replayed, and publisher PONG does not acknowledge subscriber
receipt. Increasing limits absorbs longer bursts but cannot sustain a consumer
whose processing rate remains below the producer's rate.

## Validation

Rust tests cover exact wire accounting (including empty payloads and replies),
in-flight budget retention, refund after writes, concurrent overflow, close
notifications, partial-write timeouts, temporary pauses with recovery, bounded
producer pause allowance, queue-group fallback, and independent broadcasts.

The real-TCP tests use an open, non-reading subscriber. One test publishes 2048
sequence-marked 8 KiB payloads to a healthy subscriber and two SIDs on the slow
connection; every healthy payload arrives intact and in order, while only the
slow connection closes for pending bytes. Another sends 8 MiB below the 64 MiB
budget and verifies a 200 ms configured write deadline closes the socket without
further publication. Both verify the reason log and actual socket EOF. The earlier
protocol suite also verifies producer progress with 32 MiB of unread output and
subsequent half-close cleanup.

## Healthy throughput

Three alternating runs per server, the existing Go/NATS client harness, and
separate four-core CPU sets for server and clients. Throughput includes completion
of all expected subscriber callbacks; errors invalidate a run. Loopback results
are workload-specific, not a general claim that Wisp replaces or outperforms NATS.

| Case | Wisp median | NATS median | Wisp / NATS throughput |
|---|---:|---:|---:|
| 1 publisher / 1 subscriber, 64 B | 6.848 M deliveries/s | 5.756 M | 1.19x |
| 1 publisher / 1 subscriber, 1 KiB | 2.861 M | 2.563 M | 1.12x |
| 1 publisher / 1 subscriber, 8 KiB | 0.465 M | 0.434 M | 1.07x |
| 1 publisher / 100 subscribers, 128 B | 13.406 M | 5.994 M | 2.24x |
| 8 publishers / 1 subscriber, 64 B | 6.686 M | 6.035 M | 1.11x |
| 1 publisher / 1000 subscribers, 128 B | 8.939 M | 2.038 M | 4.39x |
| Sequential request/reply p50 | 16.94 microseconds | 19.37 microseconds | lower is better |

All 36 short runs completed without delivery errors. Raw records and binary/source hashes are in `final/`; generated server logs
are local artifacts ignored by Git. Two test-only handler cases and formatting
were added afterward; `fanout1000/` records the resulting rebuilt binary.

Compared with the earlier `improvements/final/` measurements, Wisp's short-run
64 B throughput is up 19%, but 1 KiB and 8 KiB are down about 9%, 100-subscriber
fanout is down 11%, and eight-publisher throughput is down 16%. These are historical
comparisons, not a fresh controlled A/B. Per-connection accounting, synchronization,
and bounded pauses have costs; this change does not claim zero regression.
The 8 KiB runs varied from 0.322 M to 0.476 M deliveries/s. More tuning remains.
Median Wisp peak RSS was 170 MiB for 1 KiB and 141 MiB for 8 KiB, consistent with
allowing substantially more queued data than the old 1024-command channel.

The first immediate-disconnect prototype
(local-only `healthy/`, ignored by Git) overflowed the byte budget during a healthy 1 KiB burst. That run was
stopped, and the bounded producer pause above was added before final measurement.

The 1000-subscriber test uses one TCP connection per subscriber and 100,000
publications of 128 bytes: 100 million expected deliveries per run. All six runs
completed with zero client errors and no Wisp slow-consumer closures. Median
completion was 11.19 seconds for Wisp versus 49.08 seconds for NATS (4.39x
throughput). Wisp ranged from 6.22 M to 9.32 M deliveries/s; its median is about
0.9% below the previous fanout1000 report's 9.024 M. Median server CPU was
87.81 CPU-seconds versus NATS's 384.22, and median peak RSS was 70.9 MiB versus
93.8 MiB. Raw data and medians are in `fanout1000/`.

Final checks: 19 Rust tests, 10 real-TCP integration tests, strict Clippy, release
build, and whitespace checks passed. These tests validate bounded server output
and isolation; they do not measure application-side queues hidden behind a client
library that continues reading TCP.
