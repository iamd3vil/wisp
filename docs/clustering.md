# Clustering

Wisp servers form a full mesh over the NATS route protocol. Each server accepts
routes on a cluster listener and solicits the routes it is configured with.
Subscription interest propagates between servers per account; messages cross
exactly one route, so every server must be connected to every other server.
Newly established routes are gossiped, so a server that knows one seed learns
the rest of the mesh.

## Configuration

Clustering is enabled by a `cluster` block in the JSON configuration or by any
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
    "password": "use-a-secret-manager"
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

Listing a server's own route address in `routes` is harmless: the connection is
recognised and dropped. Route URLs accept IPv4, `[IPv6]`, and hostnames.

Clients see the cluster name in `INFO.cluster`. When this server's client bind
address is a concrete IP, or `client_advertise` is set, `INFO.connect_urls`
lists the client addresses of every connected server, and protocol-1 clients
receive an INFO update whenever membership changes. A server bound to
`0.0.0.0` without `client_advertise` contributes no client URL.

Cluster settings require a restart; a reload that changes them is rejected.
Route connections use the same output limits, write deadline, and heartbeat
interval as client connections, taken from the configuration in force when the
route was accepted.

## Semantics

- Plain subscriptions: a message published on any server reaches every matching
  subscriber on every server exactly once.
- Queue groups: a local member is preferred. When the publishing server has no
  member of a group, it selects one remote server round-robin, and that server
  delivers to exactly one of its own members. Members on other servers are not
  offered the message.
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
`RS- <account> <subject> [<queue>]`, sent only when the first local subscription
appears or the last one disappears. A newly established route receives a snapshot
of all current interest. Messages are `RMSG <account> <subject> [reply] <size>`,
with `+ <reply> <queue>...` or `| <queue>...` when queue groups are selected, and
`HRMSG` carrying a header length. This is the NATS route wire format, but
interoperability with `nats-server` routes has not been verified: NATS 2.10+
negotiates route pooling and per-account routes that Wisp does not implement.

## Connection lifecycle

Each configured route is redialled one second after it closes, indefinitely.
Discovered routes are dialled up to three times and then forgotten until a peer
gossips them again. When two servers dial each other, the connection whose dialer
has the lexically smaller server ID survives on both sides; the other is closed
with `-ERR 'Duplicate Route'` and its dialer waits until the surviving route is
gone before dialling again.

A route that fails its heartbeat, exceeds its output limits, or misses its write
deadline is closed like a slow client. Messages queued for it are discarded, and
the peer's interest is removed until it reconnects and resends its snapshot.
There is no store-and-forward: a message published while a route is down is not
delivered to that server's subscribers.

Route connections are plaintext. Without `cluster.user`/`cluster.password`, any
process that can reach the route port can register interest and inject messages.
Bind the route listener to a private network and set credentials. Route TLS is
not yet implemented.

## Monitoring

- `wisp_routes`: established routes to other servers.
- `wisp_routed_messages_received_total`: messages received over routes.

Route establishment, disconnection, and rejected duplicates are logged at INFO
with the remote server ID.

## Validation

```bash
python3 tests/cluster_integration.py
```

The suite starts two- and three-node meshes from real binaries and covers
fan-out, queue groups, no-responders, interest withdrawal, gossip discovery,
`connect_urls` updates, reconnection with interest resynchronisation, route
credentials, and a Go client request/reply across servers.
