# Clustering

Wisp servers form a full mesh over the NATS route protocol. Each server accepts
routes on a cluster listener and solicits the routes it is configured with.
Subscription interest propagates between servers per account; messages cross
exactly one route, so every server must be connected to every other server.
Newly established routes are gossiped, so a server that knows one seed learns
the rest of the mesh.

## Configuration

Clustering is enabled by a `cluster` block in the configuration file or by any
`WISP_CLUSTER_*` variable. Environment values override the file.

```json
{
  "host": "10.0.0.1",
  "port": 4222,
  "cluster": {
    "name": "prod",
    "host": "10.0.0.1",
    "port": 6222,
    "routes": ["nats-route://10.0.0.2:6222", "nats-route://10.0.0.3:6222"],
    "user": "route",
    "password": "use-a-secret-manager",
    "tls": {
      "cert": "certs/route.pem",
      "key": "certs/route.key",
      "ca": "certs/cluster-ca.pem"
    }
  }
}
```

| Key | Environment | Default | Meaning |
|---|---|---:|---|
| `cluster.name` | `WISP_CLUSTER_NAME` | `wisp` | Cluster name; peers with a different name are rejected |
| `cluster.host` | `WISP_CLUSTER_HOST` | `0.0.0.0` | Route listener bind IP |
| `cluster.port` | `WISP_CLUSTER_PORT` | `6222` | Route listener port |
| `cluster.routes` | `WISP_CLUSTER_ROUTES` (comma-separated) | none | Route URLs to solicit; `host:port` or `nats-route://host:port` |
| `cluster.advertise` | `WISP_CLUSTER_ADVERTISE` | `host:port` | Route address gossiped to peers; set it when the bind IP is not reachable |
| `cluster.client_advertise` | none | client `host:port` | Client address peers include in their clients' `connect_urls` |
| `cluster.user`, `cluster.password` | none | none | Credentials accepted routes must present; set both or neither |
| `cluster.tls.cert` | `WISP_CLUSTER_TLS_CERT` | none | PEM certificate chain for accepted and dialed routes |
| `cluster.tls.key` | `WISP_CLUSTER_TLS_KEY` | none | PEM private key matching `cluster.tls.cert` |
| `cluster.tls.ca` | `WISP_CLUSTER_TLS_CA` | none | PEM CA bundle used to verify peer certificates |
| `cluster.tls.crl` | `WISP_CLUSTER_TLS_CRL` (comma-separated) | none | PEM CRL files checked for both incoming and outgoing route peers |
| `cluster.tls.verify` | `WISP_CLUSTER_TLS_VERIFY` | `true` | Require and verify client certificates on accepted routes |
| `cluster.tls.insecure` | `WISP_CLUSTER_TLS_INSECURE` | `false` | Skip server certificate and hostname verification when dialing routes |
| `cluster.tls.timeout_ms` | `WISP_CLUSTER_TLS_TIMEOUT_MS` | `tls_timeout_ms` | Route TLS handshake timeout in milliseconds |

Listing a server's own route address in `routes` is harmless: the connection is
recognised and dropped. Route URLs accept IPv4, `[IPv6]`, and hostnames.

Clients see the cluster name in `INFO.cluster`. When this server's client bind
address is a concrete IP, or `client_advertise` is set, `INFO.connect_urls`
lists the client addresses of every connected server, and protocol-1 clients
receive an INFO update whenever membership changes. A server bound to
`0.0.0.0` without `client_advertise` contributes no client URL.

Structural cluster settings (enabling or disabling `cluster`, `name`, `host`,
`port`, `routes`, `advertise`, `client_advertise`, `user`, `password`) require a
restart; a reload that changes them is rejected. `cluster.tls` can be reloaded
on SIGHUP. Route connections use the same output limits, write deadline, and
heartbeat interval as client connections, taken from the configuration in force
when the route was accepted.

## Route TLS

Adding a `cluster.tls` block enables TLS 1.2 and 1.3 on all route connections in
both directions. Matching `nats-server`, routes run the TLS handshake
immediately after TCP connect, before exchanging `INFO` or `CONNECT`. Over TLS,
route `INFO` advertises `tls_required: true` and `tls_verify`, and route
`CONNECT` sets `tls_required: true`.

Mutual verification is enabled by default (`verify: true`, `insecure: false`):

- Accepted routes must present a client certificate signed by `cluster.tls.ca`.
- Dialed routes verify the peer's server certificate and hostname or IP against
  `cluster.tls.ca`, and present `cluster.tls.cert`/`cluster.tls.key` as a client
  certificate.
- Route certificates used for mutual TLS must carry both `serverAuth` and
  `clientAuth` extended key usages (or omit extended key usage) and list the
  dialed hostname or IP in Subject Alternative Names.
- `cluster.tls.ca` is required unless both `verify` is `false` and `insecure` is
  `true` and `cluster.tls.crl` is empty.
- When `cluster.tls.crl` is set, Wisp checks peer certificates against the given
  PEM CRL files on both accepted routes (`WebPkiClientVerifier`) and dialed
  routes (`WebPkiServerVerifier`). Empty or invalid CRL files fail startup and
  reload.

Setting `verify: false` stops requiring client certificates on accepted routes;
Wisp still presents its own certificate when dialing so it can connect to peers
that require one (including `nats-server`, which always requires client
certificates on TLS routes). Setting `insecure: true` skips certificate chain
and hostname verification on dialed routes and is intended for testing only.

On SIGHUP, rotating `cluster.tls.cert` or `cluster.tls.key` alone keeps
established routes connected and applies the new certificate to future
handshakes. Changing `cluster.tls.ca`, `cluster.tls.crl`, `verify`, `insecure`,
or enabling or disabling `cluster.tls` disconnects existing routes so they
reconnect under the new policy. Invalid certificates, mismatched keys, or
malformed CRLs reject the reload atomically without disrupting active routes.

## Semantics

- Plain subscriptions: a message published on any server reaches every matching
  subscriber on every server exactly once.
- Queue groups: a publication selects one member across the whole cluster, as
  nats-server does. Local members count one each and each route counts the
  weight it advertised in `RS+` (its number of members), so a group with one
  member here and two behind a route sends two thirds of the traffic over that
  route. Wisp rotates through the weighted candidates where nats-server starts
  at a random one; the long-run distribution is the same. A message that arrives
  over a route is delivered only to local members of the groups the origin
  selected, so it never crosses a second hop.
- Requests and replies work across servers, including `no_responders` 503
  responses when no server has interest in the subject.
- Accounts are isolated across the mesh. Interest and messages carry the account
  name, and a server without that account configured ignores them. Servers must
  share the same security configuration for account names to line up.
- Publish permissions are checked on the publisher's server; subscribe permissions
  on the subscriber's server.
- Headers always travel between servers; each server strips them for legacy
  clients as it does for local publications.

Interest is exchanged as `RS+ <account> <subject> [<queue> <weight>]` and
`RS- <account> <subject> [<queue>]`. Plain subjects are announced when the first
local subscription appears and withdrawn when the last one goes; queue groups
also re-announce their weight on every membership change. A newly established route receives a snapshot
of all current interest. Messages are `RMSG <account> <subject> [reply] <size>`,
with `+ <reply> <queue>...` or `| <queue>...` when queue groups are selected, and
`HMSG <account> <subject> [reply] <header_len> <total>` for messages with headers.

## nats-server interoperability

Wisp joins a mesh of `nats-server` 2.x nodes as what NATS calls an old server:
its route INFO carries no `route_pool_size`, so a NATS peer opens a single
unpooled connection to it and, for its per-account (`$SYS`) route, logs
`Not possible to have a dedicated route for account "$SYS"` once and stops
trying. Wisp logs that refusal at debug level. Everything else follows NATS:
the route CONNECT carries the cluster name and no `lang`, the first connection
registered for a NATS peer's server ID wins and later ones are closed as
duplicates, and gossip INFO uses the `ip` route URL. Wisp's route INFO adds a
`dialer_tiebreak` field, which nats-server ignores. NATS-to-NATS routes in the same mesh keep
their pooling. `tests/cluster_integration.py` runs mixed meshes against a real
`nats-server` when one is found on `PATH` or in `NATS_SERVER`.

Not covered: route compression (leave `cluster.compression` off on
NATS peers or they will negotiate it away for Wisp), leafnode origin (`LS+`),
gateways, and account import/export permissions on routes.

## Connection lifecycle

Each configured route is redialled one second (plus up to 100 ms of random
jitter) after it closes, indefinitely, but not while a route to the same address
is up. Discovered routes are dialled up to three times and then forgotten until
a peer gossips them again.

When two servers dial each other at once, each may register its own connection
first. Between Wisp servers, which advertise `dialer_tiebreak`, both sides keep
the connection dialed by the server with the smaller server ID, replacing a
connection they registered first if necessary, so a mutual dial always ends with
one route and no outage. The losing connection stops carrying interest at once,
so nothing is forwarded on both, but it stays open for two seconds and still
delivers what the peer sent on it: closing it immediately could reach a peer
that has not yet registered the winner and drop its route in the meantime.

With a nats-server peer the first connection each side registers survives and
the later one is closed quietly as a duplicate, as nats-server does. If the two
sides keep opposite connections, both close and both redial; the jitter, which
nats-server also applies, makes a repeat collision unlikely. A dialer whose
connection lost waits until the surviving route is gone before dialling again.

A route's reader does not pause for a pressured local subscriber the way a
client publisher does: the route carries every subject from its peer, so one
slow subscriber would hold up all traffic behind it. In a two-node test, one
subscriber that stopped reading cut unrelated cross-node throughput from about
6.8M to 0.57M msg/s when routes paused at the pressure mark. A route pauses (2 ms
waits, 10 ms per 1024 messages, as for clients) only for a recipient within a
quarter of either pending limit, a last chance before that recipient is
disconnected as a slow consumer. nats-server never pauses route readers, so a
subscriber that falls behind a fast route is disconnected sooner there. A
subscriber fed by a route can therefore hold up to three quarters of its byte
limit (48 MiB by default) before the route slows, where a client publisher
pauses at the 4 MiB pressure mark.

A route that fails its heartbeat, exceeds its output limits, or misses its write
deadline is closed like a slow client. Messages queued for it are discarded, and
the peer's interest is removed until it reconnects and resends its snapshot.
There is no store-and-forward: a message published while a route is down is not
delivered to that server's subscribers.

Without `cluster.tls`, route connections are plaintext, and without
`cluster.user`/`cluster.password`, any process that can reach the route port can
register interest and inject messages. Bind the route listener to a private
network and configure `cluster.tls` (and optionally route credentials).

## Monitoring

- `wisp_routes`: established routes to other servers.
- `wisp_routed_messages_received_total`: messages received over routes.

Route establishment and disconnection are logged at INFO with the remote server
ID; duplicates and connections that lost a mutual dial are logged at debug.

## Validation

```bash
python3 tests/cluster_integration.py
```

The suite starts two- and three-node meshes from real binaries and covers
fan-out, queue groups, no-responders, interest withdrawal, gossip discovery,
`connect_urls` updates, reconnection with interest resynchronisation, route
credentials, mutual TLS routes (including untrusted peer rejection, CRLs, SIGHUP
rotation, and `nats-server` interop in both dial directions), and a Go client
request/reply across servers.
