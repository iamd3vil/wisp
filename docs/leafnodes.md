# Leaf nodes

A leaf node extends a hub server or cluster over a single TCP connection bound
to one account on each side. Unlike cluster routes, leaf connections do not
require a full mesh: a leaf dials a hub, bridges one local account to one
remote account, and exchanges only the subscriptions and messages of that
account.

## Configuration

Leaf nodes are enabled by a `leafnodes` block in the configuration file (JSON,
TOML or HUML) or by any `WISP_LEAFNODES_*` environment variable. Environment
values override the file.

A hub server configures a listener (`host`/`port`), optional `advertise`
address, and optional `authorization`. A solicit-only leaf configures `remotes`
without `host` or `port` and does not open a listener socket. A server can set
both to act as an intermediate hub.

```toml
host = "127.0.0.1"
port = 4222

[leafnodes]
host = "127.0.0.1"
port = 7422
advertise = "10.0.0.1:7422"

[leafnodes.tls]
cert = "certs/leaf-hub.pem"
key = "certs/leaf-hub.key"
ca = "certs/leaf-ca.pem"
verify = true

[[leafnodes.authorization.users]]
user = "edge-a"
password = "use-a-secret-manager"
account = "orders"
```

```toml
host = "127.0.0.1"
port = 4223

[[leafnodes.remotes]]
urls = ["tls://edge-a:use-a-secret-manager@10.0.0.1:7422"]
account = "local_orders"

[leafnodes.remotes.tls]
ca = "certs/leaf-ca.pem"
cert = "certs/leaf-edge.pem"
key = "certs/leaf-edge.key"
```

| Key | Environment | Default | Meaning |
|---|---|---:|---|
| `leafnodes.host` | `WISP_LEAFNODES_HOST` | `0.0.0.0` (when listening) | Leafnode listener bind IP |
| `leafnodes.port` | `WISP_LEAFNODES_PORT` | `7422` (when listening) | Leafnode listener port |
| `leafnodes.advertise` | `WISP_LEAFNODES_ADVERTISE` | `host:port` | Address published in `INFO.leafnode_urls` and `INFO.ip` |
| `leafnodes.tls.cert` | `WISP_LEAFNODES_TLS_CERT` | none | PEM certificate chain for accepted leaf connections |
| `leafnodes.tls.key` | `WISP_LEAFNODES_TLS_KEY` | none | PEM private key matching `leafnodes.tls.cert` |
| `leafnodes.tls.ca` | `WISP_LEAFNODES_TLS_CA` | none | PEM CA bundle used to verify leaf client certificates when `verify` is `true` |
| `leafnodes.tls.crl` | `WISP_LEAFNODES_TLS_CRL` (comma-separated) | none | PEM CRL files checked for incoming leaf client certificates |
| `leafnodes.tls.verify` | `WISP_LEAFNODES_TLS_VERIFY` | `false` | Require and verify client certificates on accepted leaf connections |
| `leafnodes.tls.handshake_first` | `WISP_LEAFNODES_TLS_HANDSHAKE_FIRST` | `false` | Run the TLS handshake before sending leafnode `INFO` |
| `leafnodes.tls.timeout_ms` | `WISP_LEAFNODES_TLS_TIMEOUT_MS` | `tls_timeout_ms` | Leafnode accept TLS handshake timeout in milliseconds |
| `leafnodes.authorization` | none | none | Credentials and account mapping for accepted leaves |
| `leafnodes.remotes` | `WISP_LEAFNODES_REMOTES` (comma-separated URLs) | none | Remote hubs to solicit |

Each entry in `leafnodes.remotes` accepts:

- `url` or `urls`: one or more hub addresses (`nats-leaf://`, `nats://`, `leaf://`,
  `tls://`, `nats-leaf+tls://`, `nats+tls://`, `leaf+tls://`, or bare
  `[user:pass@|token@]host:port`). Multiple URLs in one entry act as failover
  endpoints for the same remote hub cluster.
- `account`: local account bound to this remote connection. Defaults to `$G`.
- `user` and `password`, or `token`: credentials sent in leaf `CONNECT`
  (override any credentials embedded in the URL).
- `tls`: optional per-remote TLS block with:
  - `ca`: PEM CA bundle used to verify the hub's certificate and dialed
    hostname or IP (required).
  - `cert`, `key`: optional PEM client certificate chain and private key for
    mutual TLS (set both or neither).
  - `crl`: optional PEM CRL file path or list of paths checked against the
    hub's server certificate.
  - `handshake_first`: run the TLS handshake before reading hub `INFO`
    (default `false`).
  - `timeout_ms`: TLS handshake timeout in milliseconds (defaults to
    `tls_timeout_ms`).
- `credentials`: reserved for JWT `.creds` files; currently rejected at startup
  because JWT `.creds` files and NKey/JWT leafnode authentication are not
  implemented (NKey user authentication is currently supported on client
  connections only; use `user`/`password` or `token` for leafnode remotes).

Structural leafnode settings (enabling or disabling `leafnodes`, `host`, `port`,
`advertise`, `authorization`, or adding, removing, or modifying remote URLs,
accounts, or credentials) require a restart; a reload (`SIGHUP`) that alters
them is rejected. `leafnodes.tls` and `leafnodes.remotes[].tls` can be reloaded
on `SIGHUP`.

## Leafnode TLS

Adding a `leafnodes.tls` block enables TLS 1.2 and 1.3 on the leafnode accept
listener, and adding a `tls` block to a `leafnodes.remotes` entry enables TLS
when dialing that hub.

Matching `nats-server`, leafnode TLS uses INFO-then-upgrade by default (unlike
cluster routes, which are always TLS-first):

- **Default upgrade (`handshake_first: false`)**: the hub sends plaintext `INFO`
  with `tls_required: true` and `tls_verify`, then immediately upgrades the TCP
  stream to TLS. A solicited leaf with `remotes[].tls` configured reads the
  hub's `INFO`, confirms `tls_required: true`, and upgrades the stream to TLS
  before sending `CONNECT`.
- **TLS-first (`handshake_first: true`)**: when enabled on both the hub
  (`leafnodes.tls.handshake_first`) and remote
  (`leafnodes.remotes[].tls.handshake_first`), both sides run the TLS handshake
  immediately after TCP connect, and `INFO` is sent over the encrypted stream.
- **Hub client verification**: `leafnodes.tls.verify` defaults to `false`,
  matching `nats-server`. Setting `verify: true` requires `leafnodes.tls.ca`
  and rejects leaves without a certificate signed by that CA. Setting
  `leafnodes.tls.crl` requires both `verify: true` and `ca`.
- **Remote hub verification**: a remote with `tls://`, `nats-leaf+tls://`,
  `nats+tls://`, or `leaf+tls://` requires a `remotes[].tls` block with `ca`.
  Wisp always verifies the hub certificate chain against `ca`, checks any
  configured `crl` files, and validates the certificate SAN against the dialed
  hostname or IP (there is no option to bypass verification). A TLS-configured
  remote refuses to downgrade to plaintext if a hub does not advertise
  `tls_required: true`; a plaintext remote rejects a hub that advertises
  `tls_required: true`.

On `SIGHUP`, leafnode TLS reload follows the same policy as cluster route TLS:

- Rotating `cert` or `key` alone (on `leafnodes.tls` or a remote's `tls`) keeps
  established leaf links connected and applies the new certificate to future
  handshakes.
- Changing `ca`, `crl`, `verify`, `handshake_first`, or enabling or disabling
  TLS disconnects the affected existing leaf links so they reconnect under the
  new trust policy.
- Invalid certificates, mismatched keys, missing CAs, or malformed CRLs reject
  the reload atomically without disrupting active leaf links.

## Account binding and authorization

Each accepted leafnode connection binds to one account on the hub:

1. If `leafnodes.authorization` sets `users`, each entry has `user`, `password`
   and `account` (default `$G`). The matched user determines the hub account.
2. If `leafnodes.authorization` sets `user`/`password` or `token`, a matching
   leaf binds to `leafnodes.authorization.account` (default `$G`).
3. If `leafnodes.authorization` sets only `account` without credentials, every
   accepted leaf binds to that account without authentication.
4. If `leafnodes.authorization` is omitted and server-wide `security_config` is
   enabled, accepted leaves authenticate against `security_config` and bind to
   that user's account (`$G` for token auth). Otherwise leaves connect without
   credentials and bind to `$G`.

On the solicit side, `remotes[].account` selects the local account bound to the
link. The local and remote account names do not need to match.

## Semantics

- Plain subscriptions: interest propagates across leaf links as
  `LS+ <subject>` and `LS- <subject>`. Interest from a leaf is never echoed
  back to that leaf or to another leaf sharing the same origin cluster. Two
  leaves connected to the same hub can exchange messages through the hub.
- Queue groups: interest propagates as `LS+ <subject> <queue> <weight>` and
  `LS- <subject> <queue>`. Local subscribers and cluster routes are always
  preferred over leafnodes, matching `nats-server`. A publication selects a
  leafnode queue member only when no local or cluster member is available,
  rotating across eligible leaf connections by their advertised weight.
- Request/reply and `no_responders`: replies travel back over the leaf link
  because the requester's inbox subscription is propagated as `LS+`. When no
  local, cluster, or leaf responder has interest, `no_responders` clients
  receive an immediate 503 response.
- Headers: headers always travel across leaf links as `HMSG`; each server
  strips headers for legacy clients on delivery.
- Cluster interaction: leafnode interest is advertised to cluster routes as
  `RS+`/`RS-`, and route interest is advertised to leaves as `LS+`/`LS-`.
  Messages arriving over a cluster route are delivered to local subscribers and
  eligible leaves (never back to routes). Messages arriving over a leaf are
  delivered to local subscribers, cluster routes, and other leaves outside the
  origin cluster.
- Loop detection: each account generates a unique `$LDS.<id>` subject and
  announces it in `LS+` when a leaf connects. Received `$LDS.*` subjects
  propagate to all other leaf connections (regardless of origin cluster) and to
  cluster routes. If a server receives its own `$LDS.<id>` back over a leaf
  link, or sees its own `server_id` or cluster name during handshake, it sends
  `-ERR 'Loop detected ...'` and closes the connection.

## nats-server interoperability

Wisp is tested in both directions against `nats-server` v2.14.6 (Wisp as leaf
to a `nats-server` hub, `nats-server` as leaf to a Wisp hub, and Wisp as leaf
to a `nats-server` hub cluster).

Protocol details observed from `nats-server -DV` traces:

- Hub `INFO` requirements: `nats-server` 2.x checks that a hub's initial
  leafnode `INFO` contains both a non-zero `client_id` and a non-empty
  `leafnode_urls` array. If either field is missing, `nats-server` closes the
  connection immediately with `attempted to connect to wrong port`
  (`Incorrect Port`).
- Wire framing: leafnode messages omit the account token used on routes. Plain
  messages use `LMSG <subject> [reply] <size>` (with `+ <reply> <queue>...` or
  `| <queue>...` when queue groups are selected), and messages with headers use
  `HMSG <subject> [reply] <header_len> <total>`. Interest uses `LS+` and `LS-`
  without an account token; `LS+ <subject> <queue> 0` withdraws interest.
- Handshake ordering: when soliciting a `nats-server` hub with
  `info_on_connect: true`, the hub sends a second `INFO` (`connect_info: true`)
  and its initial `LS+` snapshot right after `CONNECT`. Wisp sends `CONNECT`
  followed by `PING`, buffers any `LS+`/`LS-` frames that arrive ahead of
  `PONG`, and registers the link once `PONG` arrives so failed credentials do
  not register a broken leaf.
- Origin cluster names: standalone Wisp servers share the default server name
  `Wisp`. When clustering is disabled, Wisp sends its unique `server_id` in
  leaf `CONNECT.cluster` so two standalone Wisp leaves connected to the same
  hub do not collide on origin cluster.
- TLS upgrade order: `nats-server` leafnode listeners send plaintext `INFO`
  with `tls_required: true` (and `tls_verify: true` when `verify` is enabled)
  before running the TLS handshake, unless `handshake_first: true` is set on
  both hub and remote. `nats-server` remotes accept `tls://`, `nats-leaf://`,
  `nats-leaf+tls://`, `nats://`, `nats+tls://`, `leaf://`, and `leaf+tls://`
  and verify the hub against the dialed URL host (there is no separate
  `server_name` override in `nats-server`).
- Compression and routes: Wisp negotiates uncompressed leaf connections
  (`proto: 2`, no `compression` field). Over cluster routes without `lnoc`,
  `nats-server` translates attached leafnode interest and messages into
  standard `RS+`/`RMSG`/`HMSG` frames.

Not covered yet:

- JWT `.creds` files (`remotes[].credentials`) and NKey/JWT authentication on
  leafnode connections (NKey user authentication is supported on client
  connections only).
- Leafnode stream compression (`s2_auto`).
- Leafnode certificate-to-user mapping (`verify_and_map`).

## Connection lifecycle

Solicited remotes reconnect automatically after disconnection with exponential
backoff from 200 ms up to 2 s plus up to 100 ms of random jitter, rotating
through configured `urls` and any `leafnode_urls` learned from hub `INFO`
messages. When a loop is detected, the remote waits 5 s (plus jitter) before
retrying.

Leafnode connections use the same output limits, write deadline, and heartbeat
settings as clients and routes. Like routes, a leafnode reader carries every
subject from the remote side, so it pauses only for a local subscriber within a
quarter of its pending limits (`is_critical`) rather than at the lower client
pressure mark. A single leafnode that is the sole recipient of a subject
batches deliveries into frames through the same per-connection batching path as
a single subscriber or route.

Without `leafnodes.tls`, leafnode connections are plaintext. Configure
`leafnodes.tls` (with `verify: true` for mutual TLS) and `leafnodes.remotes[].tls`,
or bind the listener to a private network with `leafnodes.authorization`.

## Monitoring

- Prometheus metrics:
  - `wisp_leafnodes`: established leafnode connections.
  - `wisp_leafnode_messages_received_total`: messages received over leafnode
    connections.
  - `wisp_tls_handshake_errors_total`: failed or timed-out TLS handshakes
    (shared across client, route, and leafnode listeners/dialers).
- NATS-compatible HTTP JSON endpoints:
  - `GET /leafz` (and `/leafz?subs=1`, `/leafz?acc=<account>`): active leafnode
    connections with peer name, `is_spoke`, bound account, `ip`, `port`,
    batched `in_msgs`/`out_msgs`/`in_bytes`/`out_bytes`, subscription count,
    and optional `subscriptions_list`.
  - `GET /varz`: reports active `leafnodes` count and sanitized `leaf`
    configuration (listener host/port/timeouts/TLS flags and remote
    `local_account`/sanitized `host:port` URLs, never credentials).
  - `GET /accountz?acc=<account>`: reports per-account `leafnode_connections`.

Leafnode establishment, disconnection, loop detection, TLS handshake failures,
and authentication errors are logged with the remote identifier and account name.

## Validation

```bash
NATS_SERVER=/path/to/nats-server python3 tests/leafnode_integration.py
```

The suite starts real Wisp and `nats-server` binaries on free ports and covers
Wisp-to-Wisp, Wisp leaf to `nats-server` hub, `nats-server` leaf to Wisp hub,
and `nats-server` hub cluster with Wisp leaf: pub/sub, headers, wildcards,
request/reply, `no_responders`, queue group local preference and weighted
fallback, two leaves talking through a hub, hub restart reconnection,
credentials and account binding, loop detection, cluster-plus-leaf routing, and
leafnode TLS (INFO-then-upgrade and `handshake_first`, mutual TLS with untrusted
client rejection, hub hostname mismatch and plaintext downgrade rejection, CRL
revocation, SIGHUP certificate and CRL rotation, and bidirectional TLS interop
with `nats-server` v2.14.6).
