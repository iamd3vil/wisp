# Security

Set `WISP_SECURITY_CONFIG` to a JSON, TOML or HUML file to enable static
authentication; the extension picks the format, as for the
[main configuration](operations.md#configuration-and-reload-unix). Without it,
authentication is disabled. A configured file must contain exactly one of a
nonempty token or a nonempty users list. Invalid configuration fails startup.
Unknown fields are rejected. This is Wisp's own format, not NATS's
configuration-file syntax.

```json
{
  "users": [
    {
      "user": "publisher",
      "password": "replace-this-example-password",
      "account": "orders",
      "publish": {"allow": ["orders.>"], "deny": ["orders.secret"]},
      "subscribe": {"allow": ["_INBOX.>"]}
    }
  ]
}
```

The same users in `security.toml`:

```toml
[[users]]
user = "publisher"
password = "replace-this-example-password"
account = "orders"
publish = { allow = ["orders.>"], deny = ["orders.secret"] }
subscribe = { allow = ["_INBOX.>"] }
```

And in `security.huml`:

```
users::
  - ::
    user: "publisher"
    password: "replace-this-example-password"
    account: "orders"
    publish::
      allow:: "orders.>"
      deny:: "orders.secret"
    subscribe::
      allow:: "_INBOX.>"
```

Alternatively, use `{"token":"replace-this-example-token"}` and connect with
NATS's `auth_token` option. User authentication uses CONNECT `user` and `pass`.
Credentials in this file are plaintext; keep the file outside Git and restrict
its filesystem permissions. Secret comparisons use fixed-length digests and
constant-time equality. Digests are an internal comparison mechanism, not a
password-storage format. Credentials and malformed CONNECT contents are not
included in error messages or logs.

Accounts have independent routing tables, queue groups, and dispatch caches.
Users with the same account share messages; different accounts cannot exchange
them. Omitting `account` selects `$G`. Cross-account imports/exports are not
implemented. A connection cannot authenticate again to switch identity/accounts.

Publish and subscribe permissions are independent. Omitted permissions are
unrestricted. `allow` grants subject patterns; `deny` takes precedence. `*` matches
one token and `>` one or more trailing tokens. A requested subscription must fit
entirely within an allowed pattern: an `orders.*` grant cannot authorize `>`.
A broad allowed subscription may overlap a denied subject; those concrete
messages are filtered from delivery, including queue-group selection and cached
plans. In Wisp, an explicit empty `allow: []` denies everything. This deliberately
differs from NATS's empty-list behavior. Queue-name-specific and dynamic response
permissions are not implemented; replies need an appropriate publish grant.

With authentication enabled, CONNECT must succeed before any other command.
`WISP_AUTH_TIMEOUT_MS` defaults to 1000 ms and also covers a partial CONNECT.
Permission denials send `-ERR` and leave the connection usable; rejected PUB/HPUB
bodies are consumed so subsequent frames remain aligned. Authentication failures
close the connection. For remote credentials, configure TLS as described below.

NKeys/JWT operator mode and external auth callouts remain future extensions.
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
security, client-CA, and CRL changes disconnect existing clients; server
certificate rotation alone preserves established sessions. Plaintext listeners
reject CONNECT options that require TLS.

Set `WISP_TLS_CLIENT_CA` (file key `tls_client_ca`) to a PEM CA bundle to
require a client certificate signed by a trusted CA. Missing or untrusted
certificates fail the handshake. Set `WISP_TLS_CRL` (comma-separated) or
`tls_crl` (a single path or a list of paths in JSON, TOML, or HUML) to check
client certificates against PEM certificate revocation lists using rustls's
`WebPkiClientVerifier`. `tls_crl` requires `tls_client_ca`, and an empty or
malformed CRL file fails startup or reload. Certificate validation does not map
a certificate to an account/user: configure static credentials as well to assign
account identity and permissions. Without static authentication, all clients
with trusted certificates share the global account.

Cluster route TLS (`cluster.tls`) uses its own certificate, CA bundle, and
optional CRL files; see [clustering](clustering.md#route-tls).

`WISP_TLS_TIMEOUT_MS` defaults to 1000 ms and bounds initial INFO transmission
(when not in handshake-first mode) and the handshake. Authentication's separate
CONNECT deadline starts afterward. Incomplete TLS configuration, invalid
keys/certificates, an empty client CA bundle, or invalid CRL files fail startup.
Buffered TLS writes and their flushes share the existing write deadline and
pending-byte accounting.

The TLS tests generate temporary certificates and CRLs using `openssl`; no test
keys are committed. They verify TLS 1.2/1.3, hostname/CA validation,
handshake-first mode, mTLS rejection, CRL enforcement and SIGHUP revocation,
combined certificate/token authentication, handshake deadlines, and the NATS Go
client's TLS upgrade and `TLSHandshakeFirst()` modes.

Reference: [NATS TLS configuration](https://docs.nats.io/reference/config/tls).
