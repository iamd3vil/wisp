# Core protocol, connection health, and security — 2026-09-08

This follow-up adds header-aware delivery and no-responder status responses,
verbose/pedantic CONNECT behavior, independent server heartbeat detection, static
authentication, subject permissions, isolated accounts, TLS, and optional mTLS.
JetStream and persistence are out of scope. Clustering remains deferred.

## Implemented and validated

- `289af25`: HPUB/HMSG, legacy header stripping, requester-only no-responder 503,
  verbose acknowledgements, pedantic publish/reply validation, UTF-8 subjects,
  and bounded terminal-error flushing.
- `9f0355d`: server PINGs, PONG reset, missed-PONG limits, and stale-client cleanup
  even during partial input frames.
- `a94cf99`: token or username/password authentication, CONNECT deadline,
  account-local routing/caches, independent publish/subscribe grants, wildcard
  containment, and denied-subject filtering before dispatch plans are cached.
- `b32e51f`: NATS INFO-then-TLS upgrade, TLS 1.2/1.3, optional client certificate
  verification, handshake deadlines, and buffered transport flush deadlines.
- `c4dfb8b`: NATS defaults for omitted verbose/pedantic CONNECT flags.
- `0c7e6d2`: canonical wire error names, verified with the pinned Go client;
  permission denials remain nonfatal and authentication errors retain their type.

Tests include malformed frames, legacy and header-aware receivers, no-responder
isolation, partial-input liveness, unauthorized commands, wildcard permission
bypasses, account isolation, denied HPUB body consumption, credential redaction,
certificate/hostname verification, missing/untrusted client certificates, invalid
TLS configuration, and interoperability with the pinned NATS Go client over TLS.

The [security guide](../../../docs/security.md) documents configuration and limits.
This is static security, not complete NATS security parity: NKeys/JWT operator
mode, external auth callouts, account imports/exports, dynamic response grants,
queue-name-specific permissions, and configuration/certificate reload remain
unimplemented. An explicit empty allow list denies everything in Wisp. This is
stricter than NATS's documented empty-list interpretation.

## Plaintext throughput regression check

Three alternating runs per case/server using the existing pinned NATS 2.14.6 and
nats.go harness, fresh servers, loopback TCP, and separate four-physical-core CPU
sets for server and client. As before, all expected callbacks must complete;
client errors invalidate a run. This does not measure TLS or authorization-enabled
throughput, loaded latency, or durability. Those are not implied by the functional
TLS/authentication tests.

| Case | Wisp median | NATS median | Wisp / NATS throughput |
|---|---:|---:|---:|
| 1 publisher / 1 subscriber, 64 B | 6.592 M deliveries/s | 5.640 M | 1.17x |
| 1 publisher / 1 subscriber, 1 KiB | 2.742 M | 2.539 M | 1.08x |
| 1 publisher / 1 subscriber, 8 KiB | 0.487 M | 0.466 M | 1.04x |
| 1 publisher / 100 subscribers, 128 B | 11.972 M | 6.165 M | 1.94x |
| 8 publishers / 1 subscriber, 64 B | 6.452 M | 5.343 M | 1.21x |
| Sequential request/reply p50 | 16.84 microseconds | 20.98 microseconds | lower is better |

All 36 short runs completed without delivery errors. [Raw results](final/results.json)
and [binary/source metadata](final/environment.json) record the TLS commit's binary.
The subsequent CONNECT-default correction does not change the benchmark client's
explicit verbose/pedantic flags. Measurements on this shared host are not a
controlled before/after A/B: relative to the previous slow-consumer report,
64 B, 1 KiB, and eight-publisher medians are about 3–4% lower, 100-subscriber
fanout is 11% lower, and 8 KiB is 5% higher. Performance still needs tuning;
these results do not establish a guaranteed advantage on other workloads/hosts.

## One publisher and 1000 subscribers

Each of three runs per server publishes 100,000 messages of 128 bytes to 1000
separate subscriber connections: 100 million expected deliveries per run.
All six runs completed with zero client errors and no Wisp slow-consumer closures.

| Median | Wisp | NATS |
|---|---:|---:|
| Deliveries/second | 9,330,676 | 2,396,835 |
| Completion time | 10.72 s | 41.72 s |
| Server CPU | 83.47 CPU-s | 320.96 CPU-s |
| Peak server RSS | 77.3 MiB | 94.6 MiB |

Wisp's median throughput is 3.89x NATS in this run set, with a range of 8.98–9.67 M
versus 2.09–2.78 M deliveries/s. Compared with the earlier slow-consumer report,
Wisp's median is about 4.4% higher; NATS also improved, so the relative ratio fell.
These separate sessions cannot attribute that variation to a particular change.

[Results](fanout1000/results.json), [medians](fanout1000/summary.json), and
[binary/source metadata](fanout1000/environment.json) identify the CONNECT-default
fix binary. The final wire-error-format correction followed these measurements;
it changes error reporting, not the successful delivery behavior exercised here.
Neither these fanout measurements nor the short matrix establish TLS/auth-enabled
capacity. Raw logs remain local and ignored by Git.

Final validation: 24 Rust tests and 34 TCP/client integration tests passed, with
strict Clippy, release build, formatting, and whitespace checks. The Go-client
integration also verifies repeated headers and typed no-responder responses.
