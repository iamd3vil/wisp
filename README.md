# Wisp

An experimental Rust pub/sub server using the NATS Core wire protocol.

```bash
cargo run --release
# Connect with a NATS client at nats://127.0.0.1:4222
```

Wisp supports exact subjects, `*` and `>` subscriptions, queue groups, multiple
subscriptions per connection, unsubscribe limits, reply subjects, and no-echo
connections. Headers, JetStream, authentication, TLS, and clustering are not
implemented; Wisp is not yet a full NATS replacement.

Configuration:

| Variable | Default | Purpose |
|---|---:|---|
| `WISP_PORT` | `4222` | TCP listen port |
| `WISP_MAX_PENDING_BYTES` | `67108864` | Per-connection pending output byte limit (64 MiB) |
| `WISP_MAX_PENDING_MESSAGES` | `65536` | Per-connection pending output command limit |
| `WISP_WRITE_DEADLINE_MS` | `10000` | Maximum time to write one output batch |
| `WISP_DISPATCH_CACHE_CAPACITY` | `100000` | Maximum shared cached subject plans |
| `WISP_WRITEV_FLUSH_THRESHOLD_BYTES` | `65536` | Target batch byte limit; a single frame may exceed it |

The writer batches messages already queued and flushes when the queue is empty
or its batch limit is reached. It does not wait for an idle timer. Reader payloads
share TCP input buffers. Pending output includes queued frames and the current
writer batch. At 75% of either pending limit, publishers may briefly pause:
at most five 2 ms sleeps per 1024 publications, shared across all recipients.
These are requested timer durations; runtime scheduling can add delay.

If admitting another frame would exceed either limit, or a batch write times out,
Wisp disconnects that subscriber's entire connection and discards its pending
output. Publishers never await space in a subscriber queue. Healthy subscribers
continue receiving messages. There is no persistence or replay for lost messages.
The byte budget counts protocol bytes, not kernel buffers or total process memory.
Disconnect logs include the reason, pending counts, and a cumulative slow-consumer
counter. See the [policy and validation report](profiling/compare/slow-consumer-policy/REPORT.md).

Validation:

```bash
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo build --release --locked
python3 tests/protocol_integration.py
python3 tests/slow_consumer_integration.py
```

See the [NATS comparison harness](profiling/bench/README.md) and
[optimization results](profiling/compare/improvements/REPORT.md).
