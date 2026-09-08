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
| `WISP_MAX_TOTAL_INPUT_BYTES` | 268435456 | Aggregate reserved PUB/HPUB bodies currently being read or dispatched |

Connection capacity is released on disconnect, including failed handshakes and
authentication. Subscription limits are checked together under the account routing
lock. Duplicate SIDs do not consume another slot. UNSUB, auto-unsubscribe, and
connection cleanup release slots. Exceeding a subscription cap returns a nonfatal
`Maximum Subscriptions Exceeded` error.

The aggregate output budget is shared across accounts and includes writer batches.
At exhaustion, admission closes the receiving connection that cannot reserve space;
it does not search for the largest slow consumer. This can affect a healthy peer
when other connections exhaust the server budget. Input capacity is reserved before
reading a declared body and released on completion or cancellation; failure closes
the publishing connection before accepting its body. These budgets complement the
existing per-connection output caps and write deadlines.

These are protocol-work budgets, not strict RSS limits. Kernel/TLS buffers,
allocator retention, control-line/read-buffer capacity, shared allocation backing,
caches, and subscription metadata also use memory. Closing a connection releases
its accounted output while writer cancellation reclaims any remaining batch.
Configure connection/subscription counts and cache capacity alongside byte limits.

## Prometheus and health probes

Set `WISP_MONITOR_ADDR=127.0.0.1:8222` to enable the separate HTTP listener.
Monitoring is disabled when this setting is absent. Bind it to a reachable address
when a remote Prometheus server needs access; this listener has no authentication
or TLS, so use your private management network or a secured proxy.

- `GET /metrics`: Prometheus text exposition (`version=0.0.4`), with HELP and TYPE
  metadata and fixed-cardinality labels.
- `GET /healthz`: 200 while the monitoring server is alive.
- `GET /readyz`: 200 when ready, 503 when not accepting new work during shutdown.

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
`wisp_output_limit_disconnects_total{reason="..."}` uses four fixed reasons:
`pending_bytes`, `pending_messages`, `write_deadline`, and `global_pending_bytes`.
Reload success/failure counters are reserved for the operational reload path.

Enqueue counts are not subscriber receipt acknowledgements: subsequent disconnects
can discard output. Successfully flushed bytes include control frames, count whole
completed batches, and exclude TLS record overhead; a partial failed batch is not
counted. Independent atomic samples are not a transactionally consistent snapshot.
There are no subject, user, account, or client-ID labels and no credential exposure.

HTTP requests are limited to 8 KiB of headers, two seconds total, and 64 concurrent
connections. Excess monitor connections are closed. Each response closes its
connection; keep-alive, arbitrary HTTP bodies, and administrative mutation APIs
are not supported. Monitoring is separate from the client connection quota.
