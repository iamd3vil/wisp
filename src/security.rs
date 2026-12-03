//! Static authentication and immutable, account-local subject permissions.
use crate::config_format::Format;
use crate::error::{ServerError, ServerResult};
use crate::nkey;
use crate::protocol::ConnectOptions;
use crate::x509::{self, ClientCertIdentity, DistinguishedName};
use ahash::AHashMap;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;

#[derive(Debug, Default, Deserialize)]
#[cfg_attr(test, derive(PartialEq))]
#[serde(deny_unknown_fields)]
pub struct Permission {
    pub allow: Option<Vec<String>>,
    #[serde(default)]
    pub deny: Vec<String>,
}
impl Permission {
    pub fn permits(&self, subject: &str) -> bool {
        self.allow
            .as_ref()
            .is_none_or(|a| a.iter().any(|p| covers(p, subject)))
            && !self.deny.iter().any(|p| covers(p, subject))
    }
    pub fn validate(&self) -> bool {
        self.allow
            .iter()
            .flatten()
            .chain(self.deny.iter())
            .all(|p| valid_pattern(p))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SubscribeRule {
    subject: String,
    queue: Option<String>,
}

/// Subscribe permissions support optional queue-group qualifiers (`"subject queue"`).
#[derive(Debug, Default)]
pub struct SubscribePermission {
    allow: Option<Vec<SubscribeRule>>,
    deny: Vec<SubscribeRule>,
}

impl SubscribePermission {
    fn from_raw(raw: Permission) -> ServerResult<Self> {
        let parse = |entry: String| -> ServerResult<SubscribeRule> {
            parse_subscribe_entry(&entry).ok_or_else(|| {
                ServerError::InvalidProtocol("Invalid user or permission configuration".into())
            })
        };
        let allow = raw
            .allow
            .map(|entries| {
                entries
                    .into_iter()
                    .map(parse)
                    .collect::<ServerResult<Vec<_>>>()
            })
            .transpose()?;
        let deny = raw
            .deny
            .into_iter()
            .map(parse)
            .collect::<ServerResult<Vec<_>>>()?;
        Ok(Self { allow, deny })
    }

    pub fn permits(&self, subject: &str, queue: Option<&str>) -> bool {
        let allowed = match &self.allow {
            None => true,
            Some(rules) => {
                let mut has_plain = false;
                let mut has_queue_rule = false;
                let mut queue_matched = false;
                for rule in rules {
                    if !covers(&rule.subject, subject) {
                        continue;
                    }
                    match (&rule.queue, queue) {
                        (None, _) => has_plain = true,
                        (Some(grant_q), Some(req_q)) => {
                            has_queue_rule = true;
                            if grant_q == req_q || covers(grant_q, req_q) {
                                queue_matched = true;
                            }
                        }
                        (Some(_), None) => {}
                    }
                }
                match queue {
                    None => has_plain,
                    Some(_) if has_queue_rule => queue_matched,
                    Some(_) => has_plain,
                }
            }
        };
        if !allowed {
            return false;
        }
        for rule in &self.deny {
            if !covers(&rule.subject, subject) {
                continue;
            }
            match (&rule.queue, queue) {
                (None, _) => return false,
                (Some(deny_q), Some(req_q)) if deny_q == req_q || covers(deny_q, req_q) => {
                    return false;
                }
                _ => {}
            }
        }
        true
    }
}

fn parse_subscribe_entry(entry: &str) -> Option<SubscribeRule> {
    if entry.is_empty() || entry != entry.trim() || entry.as_bytes().contains(&0) {
        return None;
    }
    let mut parts = entry.split_ascii_whitespace();
    let subject = parts.next()?;
    let queue = parts.next();
    if parts.next().is_some() || !valid_pattern(subject) {
        return None;
    }
    if let Some(q) = queue
        && !valid_pattern(q)
    {
        return None;
    }
    Some(SubscribeRule {
        subject: subject.to_owned(),
        queue: queue.map(str::to_owned),
    })
}

/// Whether every subject in `requested` is contained in `grant`.
/// This also handles literal publications and denies on concrete deliveries.
pub fn covers(grant: &str, requested: &str) -> bool {
    let mut a = grant.split('.');
    let mut b = requested.split('.');
    loop {
        match (a.next(), b.next()) {
            (Some(">"), Some(_)) => return true,
            (Some(_), Some(">")) => return false,
            (Some("*"), Some(_)) => {}
            (Some(x), Some(y)) if x == y => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}
fn valid_pattern(s: &str) -> bool {
    let mut parts = s.split('.').peekable();
    while let Some(p) = parts.next() {
        if p.is_empty() || p.bytes().any(|b| b.is_ascii_whitespace() || b == 0) {
            return false;
        }
        if p == ">" {
            return parts.peek().is_none();
        }
        if p != "*" && (p.contains('*') || p.contains('>')) {
            return false;
        }
    }
    true
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Debug, PartialEq))]
#[serde(deny_unknown_fields)]
struct FileConfig {
    token: Option<String>,
    no_auth_user: Option<String>,
    #[serde(default)]
    users: Vec<FileUser>,
}
#[derive(Deserialize)]
#[cfg_attr(test, derive(Debug, PartialEq))]
#[serde(deny_unknown_fields)]
struct FileUser {
    user: Option<String>,
    password: Option<String>,
    nkey: Option<String>,
    #[serde(default = "global_account")]
    account: String,
    #[serde(default)]
    publish: Permission,
    #[serde(default)]
    subscribe: Permission,
    #[serde(default)]
    allow_responses: Option<AllowResponsesConfig>,
}
fn global_account() -> String {
    "$G".into()
}

/// Default response-permission limits matching nats-server.
const DEFAULT_RESPONSE_MAX: u64 = 1;
const DEFAULT_RESPONSE_EXPIRES: Duration = Duration::from_secs(120);
const REPLY_PRUNE_THRESHOLD: usize = 1024;
const REPLY_PRUNE_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
#[cfg_attr(test, derive(PartialEq, Eq))]
enum AllowResponsesConfig {
    Bool(bool),
    Policy {
        max: Option<i64>,
        expires: Option<String>,
    },
}

impl<'de> Deserialize<'de> for AllowResponsesConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = AllowResponsesConfig;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a boolean or an object with optional max and expires")
            }
            fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Self::Value, E> {
                Ok(AllowResponsesConfig::Bool(v))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut max = None;
                let mut expires = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "max" => {
                            if max.is_some() {
                                return Err(serde::de::Error::duplicate_field("max"));
                            }
                            max = Some(map.next_value::<i64>()?);
                        }
                        "expires" => {
                            if expires.is_some() {
                                return Err(serde::de::Error::duplicate_field("expires"));
                            }
                            expires = Some(map.next_value::<String>()?);
                        }
                        other => {
                            return Err(serde::de::Error::unknown_field(
                                other,
                                &["max", "expires"],
                            ));
                        }
                    }
                }
                Ok(AllowResponsesConfig::Policy { max, expires })
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResponsePolicy {
    /// Maximum number of responses allowed per received reply subject (`None` = unlimited).
    pub max: Option<u64>,
    /// Maximum age of a tracked reply subject (`None` = no expiration).
    pub expires: Option<Duration>,
}

impl Default for ResponsePolicy {
    fn default() -> Self {
        Self {
            max: Some(DEFAULT_RESPONSE_MAX),
            expires: Some(DEFAULT_RESPONSE_EXPIRES),
        }
    }
}

impl AllowResponsesConfig {
    fn into_policy(self) -> ServerResult<Option<ResponsePolicy>> {
        match self {
            Self::Bool(false) => Ok(None),
            Self::Bool(true) => Ok(Some(ResponsePolicy::default())),
            Self::Policy { max, expires } => {
                let max = match max {
                    None | Some(0) => Some(DEFAULT_RESPONSE_MAX),
                    Some(n) if n > 0 => Some(n as u64),
                    Some(_) => None,
                };
                let expires = match expires {
                    None => Some(DEFAULT_RESPONSE_EXPIRES),
                    Some(s) => match parse_go_duration(&s) {
                        Some(ParsedDuration::Zero) => Some(DEFAULT_RESPONSE_EXPIRES),
                        Some(ParsedDuration::Negative) => None,
                        Some(ParsedDuration::Positive(d)) => Some(d),
                        None => {
                            return Err(ServerError::InvalidProtocol(
                                "Invalid allow_responses expires duration".into(),
                            ));
                        }
                    },
                };
                Ok(Some(ResponsePolicy { max, expires }))
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ParsedDuration {
    Zero,
    Negative,
    Positive(Duration),
}

/// Parse a Go `time.ParseDuration`-style string (`ns`, `us`/`µs`, `ms`, `s`, `m`, `h`).
fn parse_go_duration(input: &str) -> Option<ParsedDuration> {
    if input.is_empty() {
        return None;
    }
    let (neg, mut s) = if let Some(rest) = input.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = input.strip_prefix('+') {
        (false, rest)
    } else {
        (false, input)
    };
    if s == "0" {
        return Some(ParsedDuration::Zero);
    }
    if s.is_empty() {
        return None;
    }
    let mut total_nanos: u128 = 0;
    while !s.is_empty() {
        let num_end = s
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(s.len());
        let num_str = &s[..num_end];
        if num_str.is_empty() || num_str == "." {
            return None;
        }
        s = &s[num_end..];
        let unit_end = s
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(s.len());
        let unit = &s[..unit_end];
        s = &s[unit_end..];
        let scale: u128 = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60 * 1_000_000_000,
            "h" => 3600 * 1_000_000_000,
            _ => return None,
        };
        let (int_part, frac_part) = match num_str.split_once('.') {
            Some((a, b)) => {
                if b.contains('.') {
                    return None;
                }
                (a, b)
            }
            None => (num_str, ""),
        };
        let whole: u128 = if int_part.is_empty() {
            0
        } else {
            int_part.parse().ok()?
        };
        let mut nanos = whole.checked_mul(scale)?;
        if !frac_part.is_empty() {
            // Compute fractional nanoseconds without floating point inaccuracy.
            let mut frac_scale = scale;
            for b in frac_part.bytes() {
                if !b.is_ascii_digit() {
                    return None;
                }
                frac_scale /= 10;
                if frac_scale == 0 {
                    break;
                }
                nanos = nanos.checked_add(u128::from(b - b'0') * frac_scale)?;
            }
        }
        total_nanos = total_nanos.checked_add(nanos)?;
    }
    if total_nanos == 0 {
        return Some(ParsedDuration::Zero);
    }
    if neg {
        return Some(ParsedDuration::Negative);
    }
    let secs = u64::try_from(total_nanos / 1_000_000_000).ok()?;
    let subsec_nanos = (total_nanos % 1_000_000_000) as u32;
    Some(ParsedDuration::Positive(Duration::new(secs, subsec_nanos)))
}

#[derive(Debug)]
struct ReplyGrant {
    created: Instant,
    used: u64,
}

#[derive(Debug)]
struct ResponseState {
    replies: AHashMap<String, ReplyGrant>,
    since_prune: usize,
    last_prune: Instant,
}

/// Per-connection dynamic reply-subject tracker for `allow_responses`.
#[derive(Debug)]
pub struct ResponseTracker {
    policy: ResponsePolicy,
    publish: Arc<Permission>,
    state: Mutex<ResponseState>,
}

impl ResponseTracker {
    pub fn new(policy: ResponsePolicy, publish: Arc<Permission>) -> Self {
        Self {
            policy,
            publish,
            state: Mutex::new(ResponseState {
                replies: AHashMap::new(),
                since_prune: 0,
                last_prune: Instant::now(),
            }),
        }
    }

    /// Record a reply subject from a message delivered to this connection.
    pub fn record(&self, reply: &str) {
        if self.publish.permits(reply) {
            return;
        }
        let now = Instant::now();
        let mut state = self.state.lock().unwrap();
        state.replies.insert(
            reply.to_owned(),
            ReplyGrant {
                created: now,
                used: 0,
            },
        );
        state.since_prune += 1;
        if state.since_prune >= REPLY_PRUNE_THRESHOLD
            || now.saturating_duration_since(state.last_prune) >= REPLY_PRUNE_INTERVAL
        {
            let policy = self.policy;
            state.replies.retain(|_, grant| {
                let within_max = policy.max.is_none_or(|m| grant.used < m);
                let within_ttl = policy
                    .expires
                    .is_none_or(|ttl| now.saturating_duration_since(grant.created) <= ttl);
                within_max && within_ttl
            });
            state.since_prune = 0;
            state.last_prune = now;
        }
    }

    /// Authorize one response publish to `subject`, consuming a response slot if valid.
    pub fn consume(&self, subject: &str) -> bool {
        let now = Instant::now();
        let mut state = self.state.lock().unwrap();
        let Some(grant) = state.replies.get_mut(subject) else {
            return false;
        };
        if self
            .policy
            .expires
            .is_some_and(|ttl| now.saturating_duration_since(grant.created) > ttl)
        {
            state.replies.remove(subject);
            return false;
        }
        grant.used += 1;
        if let Some(max) = self.policy.max {
            if grant.used > max {
                state.replies.remove(subject);
                return false;
            }
            if grant.used == max {
                state.replies.remove(subject);
            }
        }
        true
    }
}

pub struct Identity {
    pub user: String,
    pub account: String,
    pub publish: Arc<Permission>,
    pub subscribe: Arc<SubscribePermission>,
    pub allow_responses: Option<ResponsePolicy>,
}
enum Secret {
    PlainDigest([u8; 32]),
    Bcrypt(String),
}
impl Secret {
    fn from_configured(value: &str) -> ServerResult<Self> {
        if value.is_empty() {
            return Err(failure());
        }
        if is_bcrypt_hash(value) {
            value
                .parse::<bcrypt::HashParts>()
                .map_err(|_| ServerError::InvalidProtocol("Invalid bcrypt hash".into()))?;
            Ok(Self::Bcrypt(value.to_owned()))
        } else {
            Ok(Self::PlainDigest(digest(value)))
        }
    }
    async fn verify(&self, supplied: &str) -> bool {
        match self {
            Self::PlainDigest(expected) => bool::from(expected.ct_eq(&digest(supplied))),
            Self::Bcrypt(hash) => {
                let supplied = supplied.to_owned();
                let hash = hash.clone();
                tokio::task::spawn_blocking(move || {
                    bcrypt::verify(supplied, &hash).unwrap_or(false)
                })
                .await
                .unwrap_or(false)
            }
        }
    }
}
fn is_bcrypt_hash(value: &str) -> bool {
    value.starts_with("$2a$") || value.starts_with("$2b$") || value.starts_with("$2y$")
}
struct User {
    name: String,
    dn: Option<DistinguishedName>,
    password: Option<Secret>,
    identity: Arc<Identity>,
}
struct NkeyUser {
    nkey: String,
    public_key: [u8; 32],
    identity: Arc<Identity>,
}
#[derive(Default)]
pub struct Security {
    token: Option<Secret>,
    users: Vec<User>,
    nkeys: Vec<NkeyUser>,
    no_auth_identity: Option<Arc<Identity>>,
    verify_and_map: bool,
}
fn digest(s: &str) -> [u8; 32] {
    Sha256::digest(s.as_bytes()).into()
}
fn failure() -> ServerError {
    ServerError::InvalidProtocol("Authorization Violation".into())
}
fn has_credentials(options: &ConnectOptions) -> bool {
    options.user.as_deref().is_some_and(|s| !s.is_empty())
        || options.pass.as_deref().is_some_and(|s| !s.is_empty())
        || options.auth_token.as_deref().is_some_and(|s| !s.is_empty())
        || options.nkey.as_deref().is_some_and(|s| !s.is_empty())
        || options.sig.as_deref().is_some_and(|s| !s.is_empty())
}
impl Security {
    #[cfg(test)]
    pub fn from_bytes(bytes: &[u8], format: Format) -> ServerResult<Self> {
        Self::from_bytes_with_options(bytes, format, false)
    }
    pub fn from_bytes_with_options(
        bytes: &[u8],
        format: Format,
        verify_and_map: bool,
    ) -> ServerResult<Self> {
        let config: FileConfig = format
            .parse(bytes)
            .ok_or_else(|| ServerError::InvalidProtocol("Invalid security configuration".into()))?;
        Self::from_config(config, verify_and_map)
    }
    fn from_config(config: FileConfig, verify_and_map: bool) -> ServerResult<Self> {
        if config.token.is_some() == !config.users.is_empty() {
            return Err(ServerError::InvalidProtocol(
                "Configure exactly one of token or users".into(),
            ));
        }
        if let Some(ref name) = config.no_auth_user
            && (name.is_empty() || config.users.is_empty())
        {
            return Err(ServerError::InvalidProtocol(
                "Invalid no_auth_user configuration".into(),
            ));
        }
        let mut names = HashSet::new();
        let mut nkeys = HashSet::new();
        let mut security = Self {
            verify_and_map,
            ..Self::default()
        };
        if let Some(token) = config.token {
            if verify_and_map {
                return Err(ServerError::InvalidProtocol(
                    "tls_verify_and_map requires configured users".into(),
                ));
            }
            security.token = Some(Secret::from_configured(&token)?);
        }
        for mut user in config.users {
            if user.account.is_empty() || !user.publish.validate() {
                return Err(ServerError::InvalidProtocol(
                    "Invalid user or permission configuration".into(),
                ));
            }
            let allow_responses = user
                .allow_responses
                .take()
                .map(AllowResponsesConfig::into_policy)
                .transpose()?
                .flatten();
            if allow_responses.is_some() && user.publish.allow.is_none() {
                // Match nats-server: enabling allow_responses without an explicit
                // publish.allow turns off the blanket allow so only replies pass.
                user.publish.allow = Some(Vec::new());
            }
            let subscribe = SubscribePermission::from_raw(user.subscribe)?;
            let display = user
                .user
                .clone()
                .or_else(|| user.nkey.clone())
                .unwrap_or_default();
            let identity = Arc::new(Identity {
                user: display,
                account: user.account,
                publish: Arc::new(user.publish),
                subscribe: Arc::new(subscribe),
                allow_responses,
            });
            match (user.user, user.password, user.nkey) {
                (None, None, Some(encoded)) => {
                    let Some(public_key) = nkey::decode_public_user_key(&encoded) else {
                        return Err(ServerError::InvalidProtocol(
                            "Invalid user or permission configuration".into(),
                        ));
                    };
                    if !nkeys.insert(encoded.clone()) {
                        return Err(ServerError::InvalidProtocol(
                            "Invalid user or permission configuration".into(),
                        ));
                    }
                    security.nkeys.push(NkeyUser {
                        nkey: encoded,
                        public_key,
                        identity,
                    });
                }
                (Some(name), password, None) => {
                    if name.is_empty() || !names.insert(name.clone()) {
                        return Err(ServerError::InvalidProtocol(
                            "Invalid user or permission configuration".into(),
                        ));
                    }
                    let secret = match password {
                        Some(pw) => Some(Secret::from_configured(&pw).map_err(|_| {
                            ServerError::InvalidProtocol(
                                "Invalid user or permission configuration".into(),
                            )
                        })?),
                        None if verify_and_map
                            || Some(name.as_str()) == config.no_auth_user.as_deref() =>
                        {
                            None
                        }
                        None => {
                            return Err(ServerError::InvalidProtocol(
                                "Invalid user or permission configuration".into(),
                            ));
                        }
                    };
                    let dn = verify_and_map.then(|| x509::parse_dn(&name)).flatten();
                    security.users.push(User {
                        name,
                        dn,
                        password: secret,
                        identity,
                    });
                }
                _ => {
                    return Err(ServerError::InvalidProtocol(
                        "Invalid user or permission configuration".into(),
                    ));
                }
            }
        }
        if verify_and_map && security.users.is_empty() {
            return Err(ServerError::InvalidProtocol(
                "tls_verify_and_map requires configured users".into(),
            ));
        }
        if let Some(ref name) = config.no_auth_user {
            let identity = security
                .users
                .iter()
                .find(|u| u.name == *name)
                .map(|u| u.identity.clone())
                .or_else(|| {
                    security
                        .nkeys
                        .iter()
                        .find(|u| u.nkey == *name)
                        .map(|u| u.identity.clone())
                })
                .ok_or_else(|| {
                    ServerError::InvalidProtocol("Invalid no_auth_user configuration".into())
                })?;
            security.no_auth_identity = Some(identity);
        }
        Ok(security)
    }
    pub fn enabled(&self) -> bool {
        self.token.is_some() || !self.users.is_empty() || !self.nkeys.is_empty()
    }
    pub fn advertises_auth_required(&self) -> bool {
        self.enabled() && self.no_auth_identity.is_none()
    }
    pub fn nonce_required(&self) -> bool {
        !self.nkeys.is_empty()
    }
    pub fn verify_and_map(&self) -> bool {
        self.verify_and_map
    }
    pub fn accounts(&self) -> impl Iterator<Item = &str> {
        self.users
            .iter()
            .map(|u| u.identity.account.as_str())
            .chain(self.nkeys.iter().map(|u| u.identity.account.as_str()))
    }
    fn match_cert_user(&self, cert: &ClientCertIdentity) -> Option<&User> {
        // Priority matches nats-server checkClientTLSCertSubject:
        // SAN Email -> SAN DNS -> SAN URI -> Subject DN (exact order) ->
        // Subject DN (reordered RDNs) -> Subject RFC 4514 string.
        for email in &cert.emails {
            if let Some(u) = self.users.iter().find(|u| u.name == *email) {
                return Some(u);
            }
        }
        for dns in &cert.dns_names {
            if let Some(u) = self.users.iter().find(|u| u.name == *dns) {
                return Some(u);
            }
        }
        for uri in &cert.uris {
            if let Some(u) = self.users.iter().find(|u| u.name == *uri) {
                return Some(u);
            }
        }
        if let Some(cert_dn) = &cert.subject_dn {
            if let Some(u) = self
                .users
                .iter()
                .find(|u| u.dn.as_ref().is_some_and(|d| d.equal(cert_dn)))
            {
                return Some(u);
            }
            if let Some(u) = self
                .users
                .iter()
                .find(|u| u.dn.as_ref().is_some_and(|d| d.rdns_match(cert_dn)))
            {
                return Some(u);
            }
        }
        if !cert.subject_rfc4514.is_empty() {
            return self.users.iter().find(|u| u.name == cert.subject_rfc4514);
        }
        None
    }
    pub async fn authenticate(
        &self,
        options: &ConnectOptions,
        nonce: Option<&str>,
        peer_cert: Option<&ClientCertIdentity>,
    ) -> ServerResult<Option<Arc<Identity>>> {
        if !self.enabled() {
            return Ok(None);
        }
        if let Some(expected) = &self.token {
            let supplied = options.auth_token.as_deref().unwrap_or("");
            return if expected.verify(supplied).await {
                Ok(None)
            } else {
                Err(failure())
            };
        }
        if let Some(supplied_nkey) = options.nkey.as_deref().filter(|s| !s.is_empty()) {
            let Some(user) = self.nkeys.iter().find(|u| u.nkey == supplied_nkey) else {
                return Err(failure());
            };
            let Some(nonce) = nonce else {
                return Err(failure());
            };
            let Some(sig) = options.sig.as_deref() else {
                return Err(failure());
            };
            return if nkey::verify_signature(&user.public_key, nonce, sig) {
                Ok(Some(user.identity.clone()))
            } else {
                Err(failure())
            };
        }
        if self.verify_and_map {
            let Some(cert) = peer_cert else {
                return Err(failure());
            };
            let Some(user) = self.match_cert_user(cert) else {
                return Err(failure());
            };
            let supplied = options.pass.as_deref().unwrap_or("");
            return match &user.password {
                Some(secret) => {
                    if secret.verify(supplied).await {
                        Ok(Some(user.identity.clone()))
                    } else {
                        Err(failure())
                    }
                }
                None => {
                    if supplied.is_empty() {
                        Ok(Some(user.identity.clone()))
                    } else {
                        Err(failure())
                    }
                }
            };
        }
        if !has_credentials(options)
            && let Some(identity) = &self.no_auth_identity
        {
            return Ok(Some(identity.clone()));
        }
        let supplied = options.pass.as_deref().unwrap_or("");
        let user = self
            .users
            .iter()
            .find(|u| Some(u.name.as_str()) == options.user.as_deref());
        match user {
            Some(user) => match &user.password {
                Some(secret) => {
                    if secret.verify(supplied).await {
                        Ok(Some(user.identity.clone()))
                    } else {
                        Err(failure())
                    }
                }
                None => {
                    if supplied.is_empty() {
                        Ok(Some(user.identity.clone()))
                    } else {
                        Err(failure())
                    }
                }
            },
            None => {
                // Keep constant-time work on the unknown-user path.
                let _ = [0u8; 32].ct_eq(&digest(supplied));
                Err(failure())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wildcard_grants_cannot_be_broadened() {
        for (grant, sub, allowed) in [
            ("a.>", "a.*", true),
            ("a.>", "a", false),
            ("a.*", "a.>", false),
            ("a.b", "a.*", false),
            (">", "a.>", true),
            ("a.*.c", "a.b.c", true),
            ("a.*.c", "a.*.*", false),
            ("a.*.>", "a.>", false),
        ] {
            assert_eq!(covers(grant, sub), allowed, "{grant} {sub}");
        }
    }
    #[test]
    fn explicit_empty_allow_denies_all_and_deny_overrides_allow() {
        let p = Permission {
            allow: Some(vec![]),
            deny: vec![],
        };
        assert!(!p.permits("a"));
        let p = Permission {
            allow: Some(vec!["a.>".into()]),
            deny: vec!["a.secret".into()],
        };
        assert!(p.permits("a.public"));
        assert!(!p.permits("a.secret"));
        assert!(p.permits("a.>")); // Filter denied subjects when building delivery plans.
    }
    #[test]
    fn invalid_security_configuration_fails_closed() {
        for json in [
            r#"{}"#,
            r#"{"token":""}"#,
            r#"{"token":"x","users":[{"user":"u","password":"p"}]}"#,
            r#"{"users":[{"user":"u","password":"p","subscribe":{"allow":["a.>.b"]}}]}"#,
        ] {
            assert!(Security::from_config(serde_json::from_str(json).unwrap(), false).is_err());
        }
    }

    #[test]
    fn security_files_parse_the_same_in_json_toml_and_huml() {
        let json = r#"{"users": [
            {"user": "publisher", "password": "p1", "account": "orders",
             "publish": {"allow": ["orders.>"], "deny": ["orders.secret"]},
             "subscribe": {"allow": ["_INBOX.>"]}},
            {"user": "reader", "password": "p2"}
        ]}"#;
        let toml = r#"
[[users]]
user = "publisher"
password = "p1"
account = "orders"
publish = { allow = ["orders.>"], deny = ["orders.secret"] }
subscribe = { allow = ["_INBOX.>"] }

[[users]]
user = "reader"
password = "p2"
"#;
        let huml = r#"users::
  - ::
    user: "publisher"
    password: "p1"
    account: "orders"
    publish::
      allow:: "orders.>"
      deny:: "orders.secret"
    subscribe::
      allow:: "_INBOX.>"
  - ::
    user: "reader"
    password: "p2"
"#;
        let expected: FileConfig = Format::Json.parse(json.as_bytes()).unwrap();
        assert_eq!(expected.users[0].publish.deny, ["orders.secret"]);
        assert_eq!(expected.users[1].account, "$G");
        assert_eq!(
            Format::Toml.parse::<FileConfig>(toml.as_bytes()),
            Some(expected)
        );
        let expected: FileConfig = Format::Json.parse(json.as_bytes()).unwrap();
        assert_eq!(
            Format::Huml.parse::<FileConfig>(huml.as_bytes()),
            Some(expected)
        );
        for (text, format) in [
            (json, Format::Json),
            (toml, Format::Toml),
            (huml, Format::Huml),
        ] {
            assert!(Security::from_bytes(text.as_bytes(), format).is_ok());
        }
        let typo = "[[users]]\nuser = \"u\"\npassword = \"p\"\npublsh = {}";
        assert!(Security::from_bytes(typo.as_bytes(), Format::Toml).is_err());
    }

    #[tokio::test]
    async fn nkey_users_authenticate_with_nonce_signature_and_keep_account_and_permissions() {
        use ring::rand::SystemRandom;
        use ring::signature::{Ed25519KeyPair, KeyPair};

        let rng = SystemRandom::new();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        let kp = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
        let raw: [u8; 32] = kp.public_key().as_ref().try_into().unwrap();
        let pub_nkey = nkey::encode_public_user_key(&raw);

        let json = format!(
            r#"{{"users": [
                {{"nkey": "{pub_nkey}", "account": "ops", "publish": {{"allow": ["ops.>"]}}, "subscribe": {{"allow": ["ops.>"]}}}},
                {{"user": "legacy", "password": "pw", "account": "app"}}
            ]}}"#
        );
        let toml = format!(
            "[[users]]\nnkey = \"{pub_nkey}\"\naccount = \"ops\"\npublish = {{ allow = [\"ops.>\"] }}\nsubscribe = {{ allow = [\"ops.>\"] }}\n\n[[users]]\nuser = \"legacy\"\npassword = \"pw\"\naccount = \"app\"\n"
        );
        let huml = format!(
            "users::\n  - ::\n    nkey: \"{pub_nkey}\"\n    account: \"ops\"\n    publish::\n      allow:: \"ops.>\"\n    subscribe::\n      allow:: \"ops.>\"\n  - ::\n    user: \"legacy\"\n    password: \"pw\"\n    account: \"app\"\n"
        );
        let expected: FileConfig = Format::Json.parse(json.as_bytes()).unwrap();
        assert_eq!(Format::Toml.parse(toml.as_bytes()), Some(expected));
        let expected: FileConfig = Format::Json.parse(json.as_bytes()).unwrap();
        assert_eq!(Format::Huml.parse(huml.as_bytes()), Some(expected));

        let security = Security::from_bytes(json.as_bytes(), Format::Json).unwrap();
        assert!(security.enabled());
        assert!(security.nonce_required());
        let accounts: HashSet<&str> = security.accounts().collect();
        assert!(accounts.contains("ops"));
        assert!(accounts.contains("app"));

        let nonce = nkey::generate_nonce().unwrap();
        let sig = nkey::encode_base64url(kp.sign(nonce.as_bytes()).as_ref());
        let good = ConnectOptions {
            nkey: Some(pub_nkey.clone()),
            sig: Some(sig.clone()),
            ..Default::default()
        };
        let identity = security
            .authenticate(&good, Some(&nonce), None)
            .await
            .unwrap()
            .expect("nkey identity");
        assert_eq!(identity.account, "ops");
        assert!(identity.publish.permits("ops.status"));
        assert!(!identity.publish.permits("other.status"));

        // Missing sig, wrong nonce, or unknown nkey all fail.
        assert!(
            security
                .authenticate(
                    &ConnectOptions {
                        nkey: Some(pub_nkey.clone()),
                        ..Default::default()
                    },
                    Some(&nonce),
                    None
                )
                .await
                .is_err()
        );
        assert!(
            security
                .authenticate(&good, Some("wrong-nonce"), None)
                .await
                .is_err()
        );
        assert!(security.authenticate(&good, None, None).await.is_err());

        // Password user in the same config still works.
        let pw_opts = ConnectOptions {
            user: Some("legacy".into()),
            pass: Some("pw".into()),
            ..Default::default()
        };
        assert_eq!(
            security
                .authenticate(&pw_opts, Some(&nonce), None)
                .await
                .unwrap()
                .unwrap()
                .account,
            "app"
        );

        // Reject invalid nkey, duplicate nkey, or nkey mixed with user/password.
        for bad in [
            r#"{"users":[{"nkey":"not-an-nkey"}]}"#.to_string(),
            format!(r#"{{"users":[{{"nkey":"{pub_nkey}","user":"x"}}]}}"#),
            format!(r#"{{"users":[{{"nkey":"{pub_nkey}","password":"p"}}]}}"#),
            format!(r#"{{"users":[{{"nkey":"{pub_nkey}"}},{{"nkey":"{pub_nkey}"}}]}}"#),
        ] {
            assert!(Security::from_bytes(bad.as_bytes(), Format::Json).is_err());
        }
    }

    #[tokio::test]
    async fn bcrypt_hashes_verify_2a_2b_2y_alongside_plaintext_and_reject_malformed() {
        let h2a = bcrypt::hash_with_result("alpha-pass", 4)
            .unwrap()
            .format_for_version(bcrypt::Version::TwoA);
        let h2b = bcrypt::hash_with_result("beta-pass", 4)
            .unwrap()
            .format_for_version(bcrypt::Version::TwoB);
        let h2y = bcrypt::hash_with_result("gamma-pass", 4)
            .unwrap()
            .format_for_version(bcrypt::Version::TwoY);
        assert!(h2a.starts_with("$2a$"));
        assert!(h2b.starts_with("$2b$"));
        assert!(h2y.starts_with("$2y$"));

        let json = format!(
            r#"{{"users":[
                {{"user":"a","password":"{h2a}","account":"A"}},
                {{"user":"b","password":"{h2b}","account":"B"}},
                {{"user":"c","password":"{h2y}","account":"C"}},
                {{"user":"plain","password":"plain-pass","account":"P"}}
            ]}}"#
        );
        let security = Security::from_bytes(json.as_bytes(), Format::Json).unwrap();
        for (user, pass, account) in [
            ("a", "alpha-pass", "A"),
            ("b", "beta-pass", "B"),
            ("c", "gamma-pass", "C"),
            ("plain", "plain-pass", "P"),
        ] {
            let ok = security
                .authenticate(
                    &ConnectOptions {
                        user: Some(user.into()),
                        pass: Some(pass.into()),
                        ..Default::default()
                    },
                    None,
                    None,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(ok.account, account);
            assert!(
                security
                    .authenticate(
                        &ConnectOptions {
                            user: Some(user.into()),
                            pass: Some("wrong".into()),
                            ..Default::default()
                        },
                        None,
                        None,
                    )
                    .await
                    .is_err()
            );
        }

        // Bcrypt token also works.
        let tok_hash = bcrypt::hash_with_result("tok-secret", 4)
            .unwrap()
            .format_for_version(bcrypt::Version::TwoB);
        let tok_sec = Security::from_bytes(
            format!(r#"{{"token":"{tok_hash}"}}"#).as_bytes(),
            Format::Json,
        )
        .unwrap();
        assert!(
            tok_sec
                .authenticate(
                    &ConnectOptions {
                        auth_token: Some("tok-secret".into()),
                        ..Default::default()
                    },
                    None,
                    None,
                )
                .await
                .is_ok()
        );
        assert!(
            tok_sec
                .authenticate(
                    &ConnectOptions {
                        auth_token: Some("wrong".into()),
                        ..Default::default()
                    },
                    None,
                    None,
                )
                .await
                .is_err()
        );

        // Malformed bcrypt hash fails config load.
        assert!(
            Security::from_bytes(
                br#"{"users":[{"user":"u","password":"$2b$10$not-a-valid-hash"}]}"#,
                Format::Json,
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn no_auth_user_assigns_identity_when_unauthenticated_and_rejects_bad_creds() {
        let json = r#"{
            "no_auth_user": "guest",
            "users": [
                {"user": "admin", "password": "pw", "account": "admin"},
                {"user": "guest", "account": "public", "publish": {"allow": ["public.>"]}}
            ]
        }"#;
        let toml = r#"
no_auth_user = "guest"

[[users]]
user = "admin"
password = "pw"
account = "admin"

[[users]]
user = "guest"
account = "public"
publish = { allow = ["public.>"] }
"#;
        let huml = r#"no_auth_user: "guest"
users::
  - ::
    user: "admin"
    password: "pw"
    account: "admin"
  - ::
    user: "guest"
    account: "public"
    publish::
      allow:: "public.>"
"#;
        let expected: FileConfig = Format::Json.parse(json.as_bytes()).unwrap();
        assert_eq!(Format::Toml.parse(toml.as_bytes()), Some(expected));
        let expected: FileConfig = Format::Json.parse(json.as_bytes()).unwrap();
        assert_eq!(Format::Huml.parse(huml.as_bytes()), Some(expected));

        let security = Security::from_bytes(json.as_bytes(), Format::Json).unwrap();
        assert!(security.enabled());
        assert!(!security.advertises_auth_required());

        // No credentials -> treated as guest.
        let guest = security
            .authenticate(&ConnectOptions::default(), None, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(guest.account, "public");
        assert!(guest.publish.permits("public.news"));
        assert!(!guest.publish.permits("private.news"));

        // Valid admin credentials still authenticate as admin.
        let admin = security
            .authenticate(
                &ConnectOptions {
                    user: Some("admin".into()),
                    pass: Some("pw".into()),
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(admin.account, "admin");

        // Wrong credentials do NOT fall back to guest.
        for bad in [
            ConnectOptions {
                user: Some("admin".into()),
                pass: Some("wrong".into()),
                ..Default::default()
            },
            ConnectOptions {
                user: Some("nobody".into()),
                pass: Some("pw".into()),
                ..Default::default()
            },
            ConnectOptions {
                auth_token: Some("bogus".into()),
                ..Default::default()
            },
            ConnectOptions {
                user: Some("guest".into()),
                pass: Some("wrong".into()),
                ..Default::default()
            },
        ] {
            assert!(security.authenticate(&bad, None, None).await.is_err());
        }

        // Invalid no_auth_user configurations fail startup.
        for bad in [
            r#"{"no_auth_user":"missing","users":[{"user":"u","password":"p"}]}"#,
            r#"{"no_auth_user":"","users":[{"user":"u","password":"p"}]}"#,
            r#"{"no_auth_user":"u","token":"t"}"#,
            r#"{"users":[{"user":"u"}]}"#,
        ] {
            assert!(
                Security::from_bytes(bad.as_bytes(), Format::Json).is_err(),
                "{bad}"
            );
        }
    }

    #[tokio::test]
    async fn verify_and_map_follows_nats_matching_priority_and_password_rules() {
        let json = r#"{"users": [
            {"user": "alice@example.com", "account": "email-acc"},
            {"user": "svc.example.com", "account": "dns-acc"},
            {"user": "spiffe://example.com/app", "account": "uri-acc"},
            {"user": "CN=worker, O=Acme", "account": "dn-acc"},
            {"user": "O=Beta, CN=reordered", "account": "reordered-acc"},
            {"user": "twofa@example.com", "password": "secret", "account": "twofa-acc"}
        ]}"#;
        let security =
            Security::from_bytes_with_options(json.as_bytes(), Format::Json, true).unwrap();

        // Priority: email wins over DNS and Subject DN when multiple match.
        let multi = ClientCertIdentity {
            emails: vec!["alice@example.com".into()],
            dns_names: vec!["svc.example.com".into()],
            uris: vec!["spiffe://example.com/app".into()],
            subject_dn: x509::parse_dn("CN=worker,O=Acme"),
            subject_rfc4514: "CN=worker,O=Acme".into(),
        };
        assert_eq!(
            security
                .authenticate(&ConnectOptions::default(), None, Some(&multi))
                .await
                .unwrap()
                .unwrap()
                .account,
            "email-acc"
        );

        // DNS matches when email does not.
        let dns_only = ClientCertIdentity {
            emails: vec!["unmatched@example.com".into()],
            dns_names: vec!["svc.example.com".into()],
            uris: vec![],
            subject_dn: x509::parse_dn("CN=worker,O=Acme"),
            subject_rfc4514: "CN=worker,O=Acme".into(),
        };
        assert_eq!(
            security
                .authenticate(&ConnectOptions::default(), None, Some(&dns_only))
                .await
                .unwrap()
                .unwrap()
                .account,
            "dns-acc"
        );

        // Subject DN exact-order match (case-insensitive attr type, whitespace-tolerant).
        let dn_only = ClientCertIdentity {
            emails: vec![],
            dns_names: vec![],
            uris: vec![],
            subject_dn: x509::parse_dn("cn=worker,o=Acme"),
            subject_rfc4514: "CN=worker,O=Acme".into(),
        };
        assert_eq!(
            security
                .authenticate(&ConnectOptions::default(), None, Some(&dn_only))
                .await
                .unwrap()
                .unwrap()
                .account,
            "dn-acc"
        );

        // Reordered RDNs match via second pass.
        let reordered = ClientCertIdentity {
            emails: vec![],
            dns_names: vec![],
            uris: vec![],
            subject_dn: x509::parse_dn("CN=reordered,O=Beta"),
            subject_rfc4514: "CN=reordered,O=Beta".into(),
        };
        assert_eq!(
            security
                .authenticate(&ConnectOptions::default(), None, Some(&reordered))
                .await
                .unwrap()
                .unwrap()
                .account,
            "reordered-acc"
        );

        // User with configured password requires matching password in addition to cert.
        let twofa_cert = ClientCertIdentity {
            emails: vec!["twofa@example.com".into()],
            dns_names: vec![],
            uris: vec![],
            subject_dn: None,
            subject_rfc4514: String::new(),
        };
        assert!(
            security
                .authenticate(&ConnectOptions::default(), None, Some(&twofa_cert))
                .await
                .is_err()
        );
        assert_eq!(
            security
                .authenticate(
                    &ConnectOptions {
                        pass: Some("secret".into()),
                        ..Default::default()
                    },
                    None,
                    Some(&twofa_cert),
                )
                .await
                .unwrap()
                .unwrap()
                .account,
            "twofa-acc"
        );

        // Passwordless cert user rejects non-empty password, and unmapped cert fails even if CONNECT names a valid user.
        assert!(
            security
                .authenticate(
                    &ConnectOptions {
                        pass: Some("unexpected".into()),
                        ..Default::default()
                    },
                    None,
                    Some(&multi),
                )
                .await
                .is_err()
        );
        let unknown_cert = ClientCertIdentity {
            emails: vec!["nobody@example.com".into()],
            dns_names: vec![],
            uris: vec![],
            subject_dn: x509::parse_dn("CN=nobody"),
            subject_rfc4514: "CN=nobody".into(),
        };
        assert!(
            security
                .authenticate(
                    &ConnectOptions {
                        user: Some("twofa@example.com".into()),
                        pass: Some("secret".into()),
                        ..Default::default()
                    },
                    None,
                    Some(&unknown_cert),
                )
                .await
                .is_err()
        );
        assert!(
            security
                .authenticate(&ConnectOptions::default(), None, None)
                .await
                .is_err()
        );

        // Token-only config is rejected when verify_and_map is enabled.
        assert!(
            Security::from_bytes_with_options(br#"{"token":"x"}"#, Format::Json, true).is_err()
        );
    }

    #[test]
    fn queue_group_subscribe_permissions_match_nats_rules() {
        let perms = |allow: Option<&[&str]>, deny: &[&str]| {
            SubscribePermission::from_raw(Permission {
                allow: allow.map(|a| a.iter().map(|s| (*s).to_owned()).collect()),
                deny: deny.iter().map(|s| (*s).to_owned()).collect(),
            })
            .unwrap()
        };

        // Queue-qualified allow permits only that queue, not plain or other queues.
        let p = perms(Some(&["foo bar"]), &[]);
        assert!(p.permits("foo", Some("bar")));
        assert!(!p.permits("foo", Some("fizz")));
        assert!(!p.permits("foo", None));

        // Wildcard queue group patterns (* and >).
        let p = perms(Some(&["foo bar.*", "> v1.>"]), &[]);
        assert!(p.permits("foo", Some("bar.fizz")));
        assert!(!p.permits("foo", Some("bar.fizz.buzz")));
        assert!(p.permits("whizz", Some("v1.prod.a")));
        assert!(!p.permits("whizz", None));

        // Plain allow permits both plain and any queue group when no queue allow matches.
        let p = perms(Some(&["foo"]), &[]);
        assert!(p.permits("foo", None));
        assert!(p.permits("foo", Some("bar")));

        // Plain deny blocks both plain and queue subscriptions.
        let p = perms(Some(&[">"]), &["foo", "admin.>", "> restricted"]);
        assert!(!p.permits("foo", None));
        assert!(!p.permits("foo", Some("bar")));
        assert!(!p.permits("admin.secret", Some("workers")));
        assert!(p.permits("bar", None));
        assert!(!p.permits("bar", Some("restricted")));

        // Deny all queues (`> >`) still allows plain subscriptions.
        let p = perms(Some(&[">"]), &["> >"]);
        assert!(p.permits("foo", None));
        assert!(!p.permits("foo", Some("bar")));

        // Queue-scoped deny on wildcard subscription filters concrete deliveries per queue.
        let p = perms(Some(&["orders.>"]), &["orders.secret workers"]);
        assert!(p.permits("orders.>", Some("workers")));
        assert!(!p.permits("orders.secret", Some("workers")));
        assert!(p.permits("orders.secret", Some("auditors")));
        assert!(p.permits("orders.public", Some("workers")));

        // Publish permissions reject queue qualifiers; malformed subscribe rules fail.
        for bad in [
            r#"{"users":[{"user":"u","password":"p","publish":{"allow":["foo bar"]}}]}"#,
            r#"{"users":[{"user":"u","password":"p","publish":{"deny":["foo bar"]}}]}"#,
            r#"{"users":[{"user":"u","password":"p","subscribe":{"allow":["foo bar baz"]}}]}"#,
            r#"{"users":[{"user":"u","password":"p","subscribe":{"allow":["foo a.>.b"]}}]}"#,
            r#"{"users":[{"user":"u","password":"p","subscribe":{"allow":[" foo bar"]}}]}"#,
        ] {
            assert!(
                Security::from_bytes(bad.as_bytes(), Format::Json).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn allow_responses_parses_across_formats_and_enforces_max_and_expiry() {
        let json = r#"{"users": [
            {"user": "unary", "password": "p", "subscribe": {"allow": ["svc.>"]}, "allow_responses": true},
            {"user": "stream", "password": "p", "subscribe": {"allow": ["svc.>"]}, "allow_responses": {"max": 3, "expires": "50ms"}},
            {"user": "unlimited", "password": "p", "publish": {"allow": ["metrics.>"]}, "allow_responses": {"max": -1, "expires": "-1s"}},
            {"user": "disabled", "password": "p", "allow_responses": false}
        ]}"#;
        let toml = r#"
[[users]]
user = "unary"
password = "p"
subscribe = { allow = ["svc.>"] }
allow_responses = true

[[users]]
user = "stream"
password = "p"
subscribe = { allow = ["svc.>"] }
allow_responses = { max = 3, expires = "50ms" }

[[users]]
user = "unlimited"
password = "p"
publish = { allow = ["metrics.>"] }
allow_responses = { max = -1, expires = "-1s" }

[[users]]
user = "disabled"
password = "p"
allow_responses = false
"#;
        let huml = r#"users::
  - ::
    user: "unary"
    password: "p"
    subscribe::
      allow:: "svc.>"
    allow_responses: true
  - ::
    user: "stream"
    password: "p"
    subscribe::
      allow:: "svc.>"
    allow_responses::
      max: 3
      expires: "50ms"
  - ::
    user: "unlimited"
    password: "p"
    publish::
      allow:: "metrics.>"
    allow_responses::
      max: -1
      expires: "-1s"
  - ::
    user: "disabled"
    password: "p"
    allow_responses: false
"#;
        let expected: FileConfig = Format::Json.parse(json.as_bytes()).unwrap();
        assert_eq!(Format::Toml.parse(toml.as_bytes()), Some(expected));
        let expected: FileConfig = Format::Json.parse(json.as_bytes()).unwrap();
        assert_eq!(Format::Huml.parse(huml.as_bytes()), Some(expected));

        let security = Security::from_bytes(json.as_bytes(), Format::Json).unwrap();
        let unary = &security.users[0].identity;
        assert_eq!(unary.allow_responses, Some(ResponsePolicy::default()));
        // Omitted publish.allow is turned into empty allow when allow_responses is active.
        assert!(!unary.publish.permits("anything"));

        let stream = &security.users[1].identity;
        assert_eq!(
            stream.allow_responses,
            Some(ResponsePolicy {
                max: Some(3),
                expires: Some(Duration::from_millis(50)),
            })
        );
        let unlimited = &security.users[2].identity;
        assert_eq!(
            unlimited.allow_responses,
            Some(ResponsePolicy {
                max: None,
                expires: None,
            })
        );
        assert!(unlimited.publish.permits("metrics.cpu"));
        assert!(!unlimited.publish.permits("_INBOX.1"));

        let disabled = &security.users[3].identity;
        assert_eq!(disabled.allow_responses, None);
        assert!(disabled.publish.permits("anything"));

        // Tracker enforces max count.
        let tracker = ResponseTracker::new(
            ResponsePolicy {
                max: Some(2),
                expires: Some(Duration::from_secs(10)),
            },
            unary.publish.clone(),
        );
        assert!(!tracker.consume("_INBOX.1"));
        tracker.record("_INBOX.1");
        assert!(tracker.consume("_INBOX.1"));
        assert!(tracker.consume("_INBOX.1"));
        assert!(!tracker.consume("_INBOX.1"));

        // Tracker enforces expiration.
        let expiring = ResponseTracker::new(
            ResponsePolicy {
                max: None,
                expires: Some(Duration::from_millis(20)),
            },
            unary.publish.clone(),
        );
        expiring.record("_INBOX.2");
        assert!(expiring.consume("_INBOX.2"));
        std::thread::sleep(Duration::from_millis(35));
        assert!(!expiring.consume("_INBOX.2"));

        // Invalid allow_responses configs fail startup.
        for bad in [
            r#"{"users":[{"user":"u","password":"p","allow_responses":{"expires":"not-a-dur"}}]}"#,
            r#"{"users":[{"user":"u","password":"p","allow_responses":{"unknown":1}}]}"#,
            r#"{"users":[{"user":"u","password":"p","allow_responses":"yes"}]}"#,
        ] {
            assert!(
                Security::from_bytes(bad.as_bytes(), Format::Json).is_err(),
                "{bad}"
            );
        }

        // Go duration parser edge cases.
        assert_eq!(
            parse_go_duration("1h30m"),
            Some(ParsedDuration::Positive(Duration::from_secs(5400)))
        );
        assert_eq!(
            parse_go_duration("1.5s"),
            Some(ParsedDuration::Positive(Duration::from_millis(1500)))
        );
        assert_eq!(parse_go_duration("0s"), Some(ParsedDuration::Zero));
        assert_eq!(parse_go_duration("-1ms"), Some(ParsedDuration::Negative));
        assert_eq!(parse_go_duration("10"), None);
    }
}
