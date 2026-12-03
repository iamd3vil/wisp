# Security

Set `WISP_SECURITY_CONFIG` to a JSON, TOML or HUML file to enable static
authentication; the extension picks the format, as for the
[main configuration](operations.md#configuration-and-reload-unix). Without it,
authentication is disabled. A configured file must contain exactly one of a
nonempty `token` or a nonempty `users` list. Invalid configuration fails
startup. Unknown fields are rejected. This is Wisp's own format, not NATS's
configuration-file syntax.

```json
{
  "no_auth_user": "guest",
  "users": [
    {
      "user": "publisher",
      "password": "$2b$12$replace-this-with-a-real-bcrypt-hash",
      "account": "orders",
      "publish": {"allow": ["orders.>"], "deny": ["orders.secret"]},
      "subscribe": {"allow": ["_INBOX.>"]}
    },
    {
      "nkey": "UAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
      "account": "orders",
      "subscribe": {"allow": ["orders.req workers"]},
      "allow_responses": {"max": 1, "expires": "30s"}
    },
    {
      "user": "guest",
      "account": "public",
      "publish": {"allow": ["public.>"]},
      "subscribe": {"allow": ["public.>"]}
    }
  ]
}
```

The same file in `security.toml`:

```toml
no_auth_user = "guest"

[[users]]
user = "publisher"
password = "$2b$12$replace-this-with-a-real-bcrypt-hash"
account = "orders"
publish = { allow = ["orders.>"], deny = ["orders.secret"] }
subscribe = { allow = ["_INBOX.>"] }

[[users]]
nkey = "UAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
account = "orders"
subscribe = { allow = ["orders.req workers"] }
allow_responses = { max = 1, expires = "30s" }

[[users]]
user = "guest"
account = "public"
publish = { allow = ["public.>"] }
subscribe = { allow = ["public.>"] }
```

And in `security.huml`:

```
no_auth_user: "guest"
users::
  - ::
    user: "publisher"
    password: "$2b$12$replace-this-with-a-real-bcrypt-hash"
    account: "orders"
    publish::
      allow:: "orders.>"
      deny:: "orders.secret"
    subscribe::
      allow:: "_INBOX.>"
  - ::
    nkey: "UAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
    account: "orders"
    subscribe::
      allow:: "orders.req workers"
    allow_responses::
      max: 1
      expires: "30s"
  - ::
    user: "guest"
    account: "public"
    publish::
      allow:: "public.>"
    subscribe::
      allow:: "public.>"
```

## Authentication methods

### Token and user/password

Use `{"token":"replace-this-example-token"}` to require CONNECT `auth_token`, or
configure `users` with `user` and `password` for CONNECT `user` and `pass`.
Password and token values starting with `$2a$`, `$2b$` or `$2y$` are parsed as
bcrypt hashes at startup and verified on a blocking worker pool. Other values
are compared as plaintext using SHA-256 fixed-length digests and constant-time
equality. Keep the security file outside Git and restrict its filesystem
permissions. Credentials, hashes, nonces, signatures, and malformed CONNECT
contents are not included in error messages or logs.

### NKeys

Configure a user entry with `"nkey": "U..."` (public user NKey, validated with
unpadded Base32, the `U` prefix byte, 32-byte key length, and CRC16) instead of
`user` and `password`. When at least one NKey user is configured, Wisp includes
a per-connection random 16-byte base64url `nonce` (22 characters, compared to
nats-server's 11-byte / 15-character nonce) in the initial INFO. Clients connect
with CONNECT `nkey` and `sig` (the base64url Ed25519 signature over the ASCII
bytes of `nonce`, with standard base64 fallback). NKey users can be mixed with
password users in the same `users` list and support the same `account`,
`publish`, `subscribe`, and `allow_responses` fields.

### Unauthenticated fallback (`no_auth_user`)

Set `no_auth_user` to the `user` name or `nkey` public key of a configured user.
Clients that send CONNECT without credentials are assigned that user's account
and permissions. The user named by `no_auth_user` may omit `password`. When
`no_auth_user` is configured, INFO advertises `auth_required: false` to match
nats-server, while the server still requires CONNECT before other commands so
the connection is bound to its identity. Clients that supply invalid credentials
fail with `Authorization Violation` instead of falling back to `no_auth_user`.

## Accounts and permissions

Accounts have independent routing tables, queue groups, and dispatch caches.
Users with the same account share messages; different accounts cannot exchange
them. Omitting `account` selects `$G`. Cross-account imports/exports are not
implemented. A connection cannot authenticate again to switch identity or
account.

Publish and subscribe permissions are independent. Omitted permissions are
unrestricted. `allow` grants subject patterns; `deny` takes precedence. `*`
matches one token and `>` one or more trailing tokens. A requested subscription
must fit entirely within an allowed pattern: an `orders.*` grant cannot
authorize `>`. A broad allowed subscription may overlap a denied subject; those
concrete messages are filtered from delivery, including queue-group selection
and cached plans. In Wisp, an explicit empty `allow: []` denies everything.
This deliberately differs from NATS's empty-list behavior.

### Queue-group subscribe permissions

Entries in `subscribe.allow` and `subscribe.deny` may include an optional queue
group separated by whitespace (`"subject queue"`). Queue patterns accept `*` and
`>` wildcards as well as literal queue names.

- An allow entry with a queue group (`"orders.req workers"`) permits subscribing
  only when using a matching queue group, not as a plain subscription or with a
  different queue group.
- A plain allow entry (`"orders.>"`) permits both plain and queue subscriptions
  unless a queue-qualified allow entry also matches the subject.
- A plain deny entry blocks both plain and queue subscriptions. A queue-scoped
  deny entry (such as `"> >"` or `"orders.secret workers"`) blocks only matching
  queue subscriptions and filters concrete deliveries for that queue without
  affecting other queues or plain subscriptions.
- Publish permissions reject queue qualifiers at startup.

### Dynamic response permissions (`allow_responses`)

Set `allow_responses` on a user to `true`, `false`, or an object with optional
`max` and `expires` fields (`{"max": 1, "expires": "2m"}`). Defaults match
nats-server: `max` is `1` and `expires` is `2m` (Go duration syntax: `ns`, `us`,
`ms`, `s`, `m`, `h`). Negative values remove the corresponding limit (`max: -1`
for unlimited responses per received reply subject, `expires: "-1s"` for no
expiration); `0` selects the default.

When a user with `allow_responses` receives a message carrying a reply subject,
the connection may publish back to that reply subject within the configured
count and duration limits. Enabling `allow_responses` when `publish.allow` is
omitted turns off the blanket publish grant (equivalent to `publish: {"allow":
[]}`), matching nats-server; explicit `publish.allow` rules remain active
alongside tracked reply subjects.

With authentication enabled, CONNECT must succeed before any other command.
`WISP_AUTH_TIMEOUT_MS` defaults to 1000 ms and also covers a partial CONNECT.
Permission denials send `-ERR` and leave the connection usable; rejected
PUB/HPUB bodies are consumed so subsequent frames remain aligned. Authentication
failures close the connection. For remote credentials, configure TLS as
described below.

JWT operator mode and external auth callouts remain future extensions.
Reference: [NATS authorization](https://docs.nats.io/learn/security/authorization).

## TLS and client certificates

```bash
WISP_TLS_CERT=/etc/wisp/server-chain.pem \
WISP_TLS_KEY=/etc/wisp/server.key \
WISP_SECURITY_CONFIG=/etc/wisp/security.json \
cargo run --release
```

A configured TLS listener requires TLS for every connection. By default it uses
the standard NATS upgrade sequence: it sends plaintext `INFO` advertising
`tls_required`, then performs the TLS handshake before reading `CONNECT`. Set
`tls_handshake_first: true` in the configuration file (or
`WISP_TLS_HANDSHAKE_FIRST=true`) to expect the TLS handshake immediately on
connect and send `INFO` over TLS instead, matching `nats-server`'s
`handshake_first` option and `nats.go`'s `TLSHandshakeFirst()`. Enabling
`tls_handshake_first` without `tls_cert` and `tls_key` fails startup.

TLS 1.2 and 1.3 are enabled. Configure the client's trusted CA and connect using
`tls://hostname:4222`; the certificate must cover that hostname. Certificates,
private keys, CRLs, and security settings are loaded at startup and can be
reloaded with SIGHUP. See [reload behavior](operations.md#configuration-and-reload-unix):
security, client-CA, CRL, and `tls_verify_and_map` changes disconnect existing clients; server
certificate rotation alone preserves established sessions. Plaintext listeners
reject CONNECT options that require TLS.

Set `WISP_TLS_CLIENT_CA` (file key `tls_client_ca`) to a PEM CA bundle to
require a client certificate signed by a trusted CA. Missing or untrusted
certificates fail the handshake. Set `WISP_TLS_CRL` (comma-separated) or
`tls_crl` (a single path or a list of paths in JSON, TOML, or HUML) to check
client certificates against PEM certificate revocation lists using rustls's
`WebPkiClientVerifier`. `tls_crl` requires `tls_client_ca`, and an empty or
malformed CRL file fails startup or reload. Without `tls_verify_and_map`,
certificate validation does not assign a user or account; configure static
credentials as well, or all clients with trusted certificates share `$G`.

Cluster route TLS (`cluster.tls`) is always mutual and verified: it requires
its own certificate, key, and CA bundle (plus optional CRL files) and never
accepts unverified peers; see [clustering](clustering.md#route-tls). Leafnode
TLS (`leafnodes.tls` and `leafnodes.remotes[].tls`) verifies hub certificates
against a configured CA and supports optional client-certificate verification
and CRLs; see [leaf nodes](leafnodes.md#leafnode-tls).

`WISP_TLS_TIMEOUT_MS` defaults to 1000 ms and bounds initial INFO transmission
(when not in handshake-first mode) and the handshake. Authentication's separate
CONNECT deadline starts afterward. Incomplete TLS configuration, invalid
keys/certificates, an empty client CA bundle, or invalid CRL files fail startup.
Buffered TLS writes and their flushes share the existing write deadline and
pending-byte accounting.

### Certificate-to-user mapping (`tls_verify_and_map`)

Set `tls_verify_and_map = true` (environment variable `WISP_TLS_VERIFY_AND_MAP=true`)
alongside `tls_client_ca` and a `security_config` containing named `users` to
authenticate clients from their verified leaf certificate. Users mapped from a
certificate may omit `password` so the certificate alone authenticates them and
assigns their account and permissions. If a mapped user also has a `password`
configured, CONNECT must supply that matching password as well.

Wisp matches the verified leaf certificate against configured `user` names in
the same priority order as nats-server:

1. Subject Alternative Name email addresses (`rfc822Name`), exact match.
2. Subject Alternative Name DNS names (`dNSName`), exact match.
3. Subject Alternative Name URIs (`uniformResourceIdentifier`), exact match.
4. Subject Distinguished Name parsed per RFC 4514, exact RDN order (case-insensitive
   attribute types, whitespace-tolerant around separators, order-independent
   within multi-valued RDNs).
5. Subject Distinguished Name with reordered RDNs (one-to-one RDN match).
6. Literal RFC 4514 formatted Subject Distinguished Name string.

If no configured user matches the certificate, authentication fails with
`Authorization Violation` and does not fall back to CONNECT `user` or
`no_auth_user`. Clients presenting an NKey in CONNECT still authenticate via
NKey after the client certificate passes CA verification.

Differences from nats-server's `verify_and_map`:

- Wisp requires both `tls_client_ca` and `security_config` with named users at
  startup when `tls_verify_and_map` is enabled.
- Wisp formats and matches Subject DNs using RFC 4514 attribute names (`CN`,
  `SERIALNUMBER`, `C`, `L`, `ST`, `STREET`, `O`, `OU`, `POSTALCODE`, `DC`,
  `UID`, and dotted numeric OIDs for other attributes) and does not implement
  nats-server's legacy Go `pkix.ToRDNSequence` string fallback that appends
  `DC` attributes at the end.

The security and TLS tests generate temporary keys, certificates and CRLs at
runtime using `openssl` and Python; no test keys are committed. They verify
NKeys (including with the pinned NATS Go client), bcrypt hashes, `no_auth_user`,
queue-group permissions, `allow_responses`, TLS 1.2/1.3, hostname/CA validation,
handshake-first mode, mTLS rejection, CRL enforcement and SIGHUP revocation,
`tls_verify_and_map` matching rules, combined certificate/token authentication,
handshake deadlines, and the NATS Go client's TLS upgrade and
`TLSHandshakeFirst()` modes.

Reference: [NATS TLS configuration](https://docs.nats.io/reference/config/tls).
