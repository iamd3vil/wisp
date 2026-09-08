# Security

Set `WISP_SECURITY_CONFIG` to a JSON file to enable static authentication. Without
it, authentication is disabled. A configured file must contain exactly one of a
nonempty token or a nonempty users list. Invalid configuration fails startup.
Unknown fields are rejected. This is Wisp's configuration format, not NATS's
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
close the connection. TLS transport is documented separately when enabled.

NKeys/JWT operator mode and external auth callouts remain future extensions.
Reference: [NATS authorization](https://docs.nats.io/learn/security/authorization).
