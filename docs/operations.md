# Operating Wisp

## Resource limits

All limits are positive integers. Invalid values fail startup. Limits apply to
the whole server unless their name specifies a connection or account scope.

| Environment variable | Default | Meaning |
|---|---:|---|
| `WISP_MAX_CONNECTIONS` | 65536 | Concurrent accepted connections, including TLS/authentication handshakes |
| `WISP_MAX_ACCOUNT_CONNECTIONS` | 65536 | Concurrent connections in each account |
| `WISP_MAX_SUBSCRIPTIONS` | 65536 | Subscriptions per connection |
| `WISP_MAX_ACCOUNT_SUBSCRIPTIONS` | 1000000 | Subscriptions per account |
| `WISP_MAX_PAYLOAD` | 1048576 | Maximum PUB payload or HPUB combined headers/body, advertised in INFO |
| `WISP_MAX_CONTROL_LINE` | 4096 | Maximum command line bytes, including line ending |
| `WISP_MAX_TOTAL_PENDING_BYTES` | 1073741824 | Aggregate pending outbound protocol bytes across connections |
| `WISP_MAX_TOTAL_INPUT_BYTES` | 268435456 | Aggregate reserved PUB/HPUB bodies that must wait for more input, held until dispatched |

Connection capacity is released on disconnect, including failed handshakes and
authentication. Subscription limits are checked together under the account routing
lock. Duplicate SIDs do not consume another slot. UNSUB, auto-unsubscribe, and
connection cleanup release slots. Exceeding a subscription cap returns a nonfatal
`Maximum Subscriptions Exceeded` error.

The aggregate output budget is shared across accounts. It includes commands whose
admission is in progress, both output queues, and writer batches. Global capacity
is reserved before acquiring a recipient's queue lock; rejected admissions refund
the reservation. The writer swaps queued work into a private buffer in constant
time and assembles batches after releasing the lock. Private queued commands still
count toward every pending limit, and older work is written before newly queued work.
A publisher whose subject has exactly one plain subscriber (or a single route)
batches its deliveries into one wire frame and admits the frame as a single
queue entry once it holds 1024 messages or 64 KiB, and earlier before the
connection blocks on input, waits for a pressured recipient, processes a
non-publish command, yields cooperatively (at least every 1024 messages or
128 KiB of payload bytes), or emits anything to itself. Payloads smaller than
512 bytes are encoded into a contiguous 72 KiB frame chunk; payloads of 512
bytes or more keep pre-encoded headers in a separate 4 KiB header chunk and
retain zero-copy slices into bounded 64 KiB read-buffer chunks so the writer
flushes them with `writev` (in batches of up to 128 `IoSlice`s) without copying
payloads. Any flushed batch smaller than 16 KiB is compacted into an exact-sized
buffer before queueing so a slow subscriber interleaved with fast subjects does
not pin whole 64 KiB read chunks or 72 KiB frame chunks (bounding chunk-pinning
amplification on the batch path to at most 4×). Fan-out, queue-group, and
no-responders deliveries admit directly, after any held deliveries, so each
publisher's wire order is preserved. Held deliveries are not yet counted against
the recipient's or the aggregate pending limits; one batch admission checks the
whole frame against both caps, counting every message it carries, and closes the
recipient if it does not fit.

Because a frame costs the recipient only its protocol bytes, a deep backlog no
longer needs a queue entry per message. The default pending-message limit is
therefore 524,288 per connection. Pressure starts at half of either limit, capped
at 4 MiB or 32,768 messages, whichever is reached first. Under sustained overload
the backlog settles at this mark, so the cap sets steady-state memory: with eight
publishers outrunning one subscriber, the backlog holds about 3 MiB where half of
the default limits held 22 MiB, at the same throughput. The limits above the mark
are burst headroom for a consumer that pauses, about 490,000 64-byte messages by
default, while the 64 MiB byte limit still bounds memory. NATS stalls producers
at three quarters of its byte limit and has no message limit. Fan-out and
queue-group deliveries still queue one entry (about 128 bytes) per message, so
the message limit remains the memory bound for those paths.
At exhaustion, admission closes the receiving connection that cannot reserve space;
it does not search for the largest slow consumer. This can affect a healthy peer
when other connections exhaust the server budget. Input capacity is reserved before
reading a declared body that is not already buffered and released on completion
or cancellation; failure closes the publishing connection before accepting its
body. A body that arrived with its control line uses no further memory and is
not reserved, which keeps the shared counter off the per-message path. These budgets complement the
existing per-connection output caps and write deadlines.

These are protocol-work budgets, not strict RSS limits. Kernel/TLS buffers,
allocator retention, control-line/read-buffer capacity, shared allocation backing,
caches, and subscription metadata also use memory. The two reusable output queues
can retain more allocation capacity than a single queue after a burst. Closing a connection releases
its accounted output while writer cancellation reclaims any remaining batch.
Configure connection/subscription counts and cache capacity alongside byte limits.

## Monitoring and health probes

Set `WISP_MONITOR_ADDR=127.0.0.1:8222` to enable the separate HTTP listener.
Monitoring is disabled when this setting is absent. Bind it to a reachable address
when a remote Prometheus server or NATS monitoring tool needs access; this
listener has no authentication or TLS, so use your private management network or
a secured proxy.

- `GET /metrics`: Prometheus text exposition (`version=0.0.4`), with HELP and TYPE
  metadata and fixed-cardinality labels.
- `GET /healthz`: 200 (`ok\n`, `text/plain`) while the monitoring server is alive,
  including during shutdown drain. Accepts `nats-server`'s `js-enabled-only` and
  `js-server-only` boolean query parameters and returns 400 on invalid boolean
  values.
- `GET /readyz`: 200 when ready, 503 when not accepting new work during shutdown.
- `GET /varz`: server identity, configured limits, uptime, process memory (Linux
  RSS from `/proc/self/status`) and CPU percentage (Linux `/proc/self/stat`),
  connection/route/subscription counts, message and byte totals, slow-consumer
  and stale-connection breakdowns, and HTTP request counts.
- `GET /connz`: live and recently closed client connections (the closed ring holds
  up to 1024 entries). Supports `offset` (default 0), `limit` (default 1024),
  `sort` (`cid`, `start`, `subs`, `pending`, `msgs_to`, `msgs_from`, `bytes_to`,
  `bytes_from`, `last`, `idle`, `uptime`, `stop`, `reason`), `subs=1|detail`,
  `cid=<id>`, `state=open|closed|all`, `auth=1` (includes `account` and
  `authorized_user` when authenticated by username; never passwords or tokens),
  `acc=<account>`, and `user=<username>`.
- `GET /subsz`: aggregate routing-table and dispatch-cache statistics. Supports
  `subs=1`, `offset`, `limit`, `test=<subject>` (must be a valid publish subject),
  and `acc=<account>`.
- `GET /routez`: active cluster routes with peer info, counters, `pending_size`,
  and `subs=1|detail`.
- `GET /accountz`: list of known accounts, or per-account connection and sublist
  details with `?acc=<account>`. Returns 400 if the account does not exist.
- `GET /leafz`: active leafnode connections with peer name, `is_spoke`, bound
  account, `ip`, `port`, batched `in_msgs`/`out_msgs`/`in_bytes`/`out_bytes`,
  subscription count, and optional `?subs=1` (`subscriptions_list`) and
  `?acc=<account>` filtering.
- `GET /gatewayz`: valid empty `nats-server` structure (empty
  `outbound_gateways`/`inbound_gateways`).

All JSON endpoints accept an optional `callback=<identifier>` query parameter for
JSONP (`application/javascript`). Responses are computed on demand when scraped.
Per-connection inbound counters are batched per connection alongside the
publication metrics, and per-connection outbound counters are updated by each
connection's writer task after flushing a batch, avoiding shared per-message
atomic writes. Passwords, authentication tokens, and cluster route credentials are
never included in any monitoring output.

### Differences from nats-server v2.14.6

Top-level JSON keys on `/varz`, `/connz`, `/subsz`, `/routez`, `/accountz`,
`/leafz`, and `/gatewayz` are a subset of `nats-server` v2.14.6. Fields for
unimplemented features are omitted or zeroed:

- `/varz` omits `gomaxprocs`, `config_digest`, `feature_flags`, `system_account`,
  and `disk_io_wait_stats`, and leaves `gateway`, `mqtt`, `websocket`, and
  `jetstream` as empty objects (`remotes: 0`). `leaf` is populated when
  leafnodes are configured (with sanitized remote `host:port` URLs and no
  credentials), and `leafnodes` reports active leaf connections. `go` is `"rustc"`.
- `/connz` omits `rtt` and `name_tag`. When `auth=1` is passed, `account` is
  always included (for example `"$G"`), and `authorized_user` is included only for
  username/password logins.
- `/subsz` reports `cache_hit_rate`, `max_fanout`, and `avg_fanout` from Wisp's
  dispatch cache rather than nats-server's sublist tree.
- `/routez` and `/leafz` omit `rtt` and always report `compression: "off"`.
- `/accountz` omits `system_account`, `imports`, `exports`, and `name_tag`.
- `/healthz` keeps Wisp's plain-text `200 OK` (`ok\n`) liveness behaviour during
  shutdown draining instead of returning JSON `{"status":"ok"}` or 503.

```yaml
scrape_configs:
  - job_name: wisp
    static_configs:
      - targets: ['127.0.0.1:8222']
```

Gauges include connections (including handshakes), subscriptions, pending output,
reserved input, configured server budgets, readiness, and uptime. Counters cover
admitted connections, resource rejections, authorized publications and body bytes,
enqueued subscriber deliveries, successfully flushed protocol bytes, no-responder
responses, permission/authentication errors, TLS failures, and stale clients.
`wisp_routes` and `wisp_routed_messages_received_total` cover [clustering](clustering.md).
`wisp_output_limit_disconnects_total{reason="..."}` uses four fixed reasons:
`pending_bytes`, `pending_messages`, `write_deadline`, and `global_pending_bytes`.
Reload outcomes increment `wisp_reload_success_total` or `wisp_reload_failure_total`.

Enqueue counts are not subscriber receipt acknowledgements: subsequent disconnects
can discard output. Successfully flushed bytes include control frames, count whole
completed batches, and exclude TLS record overhead; a partial failed batch is not
counted. Independent atomic samples are not a transactionally consistent snapshot.
Publication, publication-byte, and delivery counters are accumulated per publisher
between socket reads, then added to the shared counters. They are flushed before
input waits, protocol PONGs, cooperative yields, slow-consumer pauses, and connection
cleanup, and at least every 1024 publications. Scrapes during an active input burst
can lag by up to 1023 completed publications per publisher (and their deliveries).
Input/output admission gauges and rejection counters are not batched; hard limits
still apply immediately to every message. There are no subject, user, account, or
client-ID labels and no credential exposure.

HTTP requests are limited to 8 KiB of headers, two seconds total, and 64 concurrent
connections. Excess monitor connections are closed. Each response closes its
connection; keep-alive, arbitrary HTTP bodies, and administrative mutation APIs
are not supported. Monitoring is separate from the client connection quota.

## Configuration and reload (Unix)

Configuration precedence is defaults, then the file selected by `WISP_CONFIG`,
then environment overrides. The file can be JSON, TOML or HUML, chosen by its
extension: `.toml` and `.huml` select those formats, and any other name is read as
JSON. The security file follows the same rule. Unknown keys, values of the wrong
type, invalid addresses, zero limits and malformed security/TLS settings fail
startup. Parse errors name the file and format but not the cause, because these
files can hold passwords and some parsers quote the offending line. `WISP_HOST` selects the client
bind IP (default `0.0.0.0`); `WISP_PORT` selects its port (default `4222`). IPv6
addresses are supported. Port zero requests an OS-assigned port, reported in INFO.

The same configuration in each format. `wisp.json`:

```json
{
  "host": "127.0.0.1",
  "port": 4222,
  "monitor_addr": "127.0.0.1:8222",
  "shutdown_grace_ms": 5000,
  "security_config": "security.json",
  "tls_cert": "certs/server.pem",
  "tls_key": "certs/server.key",
  "resources": {
    "max_connections": 10000,
    "max_subscriptions": 1000,
    "max_total_pending_bytes": 536870912
  }
}
```

`wisp.toml`:

```toml
host = "127.0.0.1"
port = 4222
monitor_addr = "127.0.0.1:8222"
shutdown_grace_ms = 5000
security_config = "security.toml"
tls_cert = "certs/server.pem"
tls_key = "certs/server.key"

[resources]
max_connections = 10000
max_subscriptions = 1000
max_total_pending_bytes = 536870912
```

`wisp.huml`:

```
%HUML v0.2.0
host: "127.0.0.1"
port: 4222
monitor_addr: "127.0.0.1:8222"
shutdown_grace_ms: 5000
security_config: "security.huml"
tls_cert: "certs/server.pem"
tls_key: "certs/server.key"
resources::
  max_connections: 10000
  max_subscriptions: 1000
  max_total_pending_bytes: 536870912
```

Start with `WISP_CONFIG=./wisp.toml ./target/release/wisp`. Omit security and TLS
keys if not used. Paths inside the file resolve relative to the configuration
file; environment-provided paths resolve relative to the working directory.
Keys otherwise match the environment variable suffix in lowercase, without
`WISP_`. Resource-limit keys live under `resources`; the writer batch setting is
`write_batch_bytes` (environment: `WISP_WRITEV_FLUSH_THRESHOLD_BYTES`).

Send `kill -HUP <pid>` after atomically replacing configuration/security/certificate
files. Wisp validates a complete replacement before applying any of it. A rejected
reload preserves the previous runtime, logs an error, and increments the failure
counter. Environment overrides continue to win on every reload; a running process
cannot pick up environment changes made in another shell.

- Client/monitor bind addresses, port, all `resources` limits, dispatch-cache
  capacity, and structural `cluster` and `leafnodes` settings (enabling/disabling
  the block, name, host, port, routes, remotes, advertise addresses, and
  credentials) require a restart. Changing one rejects the whole reload.
  `cluster.tls`, `leafnodes.tls`, and `leafnodes.remotes[].tls` can be reloaded.
- Output limits, writer batching/deadlines, heartbeat, and authentication/TLS
  timeouts apply to newly accepted connections. Existing connections retain their
  snapshots. The shutdown grace period applies to the next shutdown.
- Any security-file content change, TLS enable/disable, `tls_verify_and_map`
  toggle, client-CA content change, or client CRL change disconnects all
  existing clients, including pending handshakes. Clients must reconnect and
  authenticate under the new policy. Even formatting-only security, CA, or CRL
  changes trigger this conservative revocation. Pending output can be lost.
- Server certificate/key rotation alone preserves established TLS connections;
  new connections use the replacement certificate. Invalid certificates, a
  mismatched private key, or malformed CRLs reject the whole reload.
- Route TLS (`cluster.tls`) and leafnode TLS (`leafnodes.tls`,
  `leafnodes.remotes[].tls`) follow the same rules on SIGHUP: rotating
  certificates/keys alone preserves established links, while changing CA, CRL,
  `verify`, `handshake_first`, or enabling/disabling TLS disconnects affected
  links so they reconnect under the new policy.

## Graceful shutdown

SIGTERM or SIGINT stops accepting connections and marks `/readyz` unavailable.
The monitoring listener remains alive during draining, with `/healthz` returning
200. Clients stop reading new commands and unregister subscriptions, then flush
already queued output. Protocol-1 clients receive an INFO update with `ldm: true`
when output admission permits it. This is a shutdown notification, not NATS's
staggered rolling-upgrade migration scheduler.

`WISP_SHUTDOWN_GRACE_MS` (file key `shutdown_grace_ms`, default 5000) bounds the entire
drain, including incomplete TLS handshakes and stalled writers. After that deadline,
remaining tasks are cancelled and sockets closed. A second SIGTERM/SIGINT forces
cancellation immediately. Normal signal shutdown exits successfully (status 0).
Connection/subscription reservations are also released on forced cancellation.

Draining attempts to flush queued protocol output to the transport; it does not
confirm application receipt. Partially read frames, work still in socket buffers,
and output remaining at the deadline can be lost. Publishers should stop and flush
before shutdown when delivery matters. There is no persistence or replay.

## Producer pressure waits

At the pressure mark (half of either per-connection output limit, capped at 4 MiB
or 32,768 messages), publications may wait briefly before recipient admission. The allowance is reset before admitting work in a fresh window. A selected pressured recipient signals waiting
publishers when pending output falls below the high-water mark or the connection
closes. Each wait has a maximum requested duration of 2 ms; actual elapsed waits
consume a shared 10 ms allowance per publisher per 1024 publications. Early recovery
therefore preserves allowance for later pressure events. Scheduling delays can
overshoot a requested timeout. Recipient count does not multiply the allowance.

`wisp_pressured_connections` exposes the count of connections currently at or above
a high-water mark. A zero count lets the normal publish path skip recipient pressure
scanning. This follows [NATS's recovery-notification and elapsed-time approach](https://github.com/nats-io/nats-server/blob/v2.14.6/server/client.go), but Wisp keeps
its 1024-publication window and enforces both byte and message caps. NATS resets its
allowance per read-loop invocation. Exhausting the allowance does not disable hard
admission: a recipient that exceeds a cap is disconnected, and its queued output
is discarded. Overload can still cause disconnections; there is no replay.

Messages that arrive over a cluster route or a leaf node link wait only for a
recipient within a quarter of either limit, using the same 2 ms waits and 10 ms
allowance. Such a link carries every subject from its peer, so waiting at the
pressure mark let one slow subscriber hold up all traffic behind it. See
[clustering](clustering.md) and [leaf nodes](leafnodes.md).
