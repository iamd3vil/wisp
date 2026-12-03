//! Configuration snapshots: defaults < file (JSON, TOML or HUML) < environment.
//! No env mutation.
use crate::config_format::Format;
use crate::error::{ServerError, ServerResult};
use crate::{
    heartbeat, outbound, resources,
    security::Security,
    transport::{LeafClientTls, LeafTls, RouteTls, TlsSettings},
};
use serde::{Deserialize, Deserializer};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::Arc, time::Duration};

/// Accept either a single path string or a list of path strings in JSON, TOML and HUML.
fn deserialize_path_list<'de, D>(deserializer: D) -> Result<Vec<PathBuf>, D::Error>
where
    D: Deserializer<'de>,
{
    struct PathListVisitor;
    impl<'de> serde::de::Visitor<'de> for PathListVisitor {
        type Value = Vec<PathBuf>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a path string or a list of path strings")
        }

        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
            Ok(vec![PathBuf::from(value)])
        }

        fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
            Ok(vec![PathBuf::from(value)])
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> Result<Self::Value, A::Error> {
            let mut paths = Vec::new();
            while let Some(path) = seq.next_element::<PathBuf>()? {
                paths.push(path);
            }
            Ok(paths)
        }
    }
    deserializer.deserialize_any(PathListVisitor)
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub monitor_addr: Option<String>,
    pub security_config: Option<PathBuf>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub tls_client_ca: Option<PathBuf>,
    #[serde(deserialize_with = "deserialize_path_list")]
    pub tls_crl: Vec<PathBuf>,
    pub tls_handshake_first: bool,
    pub tls_verify_and_map: bool,
    pub tls_timeout_ms: u64,
    pub auth_timeout_ms: u64,
    pub ping_interval_ms: u64,
    pub ping_max: usize,
    pub max_pending_bytes: usize,
    pub max_pending_messages: usize,
    pub write_deadline_ms: u64,
    pub write_batch_bytes: usize,
    pub dispatch_cache_capacity: usize,
    pub shutdown_grace_ms: u64,
    pub resources: resources::Settings,
    pub cluster: Option<ClusterConfig>,
    pub leafnodes: Option<LeafNodesConfig>,
}

/// TLS configuration for the leafnode accept listener (`leafnodes.tls`).
/// Client certificate verification is opt-in (`verify: false`), matching
/// `nats-server`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LeafTlsConfig {
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
    pub ca: Option<PathBuf>,
    #[serde(deserialize_with = "deserialize_path_list")]
    pub crl: Vec<PathBuf>,
    pub verify: bool,
    pub handshake_first: bool,
    pub timeout_ms: Option<u64>,
}

impl LeafTlsConfig {
    fn validate(&self) -> ServerResult<()> {
        if self.cert.is_none() || self.key.is_none() {
            return Err(invalid(
                "leafnodes.tls requires both cert and key certificate paths",
            ));
        }
        if self.timeout_ms == Some(0) {
            return Err(invalid("leafnodes.tls.timeout_ms must be positive"));
        }
        if self.verify && self.ca.is_none() {
            return Err(invalid("leafnodes.tls.verify requires leafnodes.tls.ca"));
        }
        if !self.crl.is_empty() && (!self.verify || self.ca.is_none()) {
            return Err(invalid(
                "leafnodes.tls.crl requires leafnodes.tls.verify and leafnodes.tls.ca",
            ));
        }
        Ok(())
    }
}

/// Per-remote TLS configuration for solicited leafnode links (`leafnodes.remotes[].tls`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LeafRemoteTlsConfig {
    pub ca: Option<PathBuf>,
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
    #[serde(deserialize_with = "deserialize_path_list")]
    pub crl: Vec<PathBuf>,
    pub handshake_first: bool,
    pub insecure: bool,
    pub timeout_ms: Option<u64>,
}

impl LeafRemoteTlsConfig {
    fn validate(&self) -> ServerResult<()> {
        if self.timeout_ms == Some(0) {
            return Err(invalid("leafnodes.remotes.tls.timeout_ms must be positive"));
        }
        if self.cert.is_some() != self.key.is_some() {
            return Err(invalid(
                "leafnodes.remotes.tls cert and key must be set together",
            ));
        }
        if !self.insecure && self.ca.is_none() {
            return Err(invalid(
                "leafnodes.remotes.tls.ca is required unless insecure is true",
            ));
        }
        if self.insecure && !self.crl.is_empty() {
            return Err(invalid(
                "leafnodes.remotes.tls.crl cannot be combined with insecure",
            ));
        }
        Ok(())
    }
}

/// Leaf node listener and solicited remote hubs speaking the NATS leafnode
/// protocol. Absent means leaf nodes are disabled.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LeafNodesConfig {
    pub host: Option<String>,
    pub port: Option<u16>,
    /// Address advertised to peers in leafnode INFO (`leafnode_urls`).
    /// Defaults to `host:port` when listening.
    pub advertise: Option<String>,
    /// TLS settings for incoming leafnode connections.
    pub tls: Option<LeafTlsConfig>,
    /// Authorization for incoming leafnode connections.
    pub authorization: Option<LeafAuthorizationConfig>,
    /// Remote hubs to solicit as a leaf node.
    pub remotes: Vec<LeafRemoteConfig>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LeafAuthorizationConfig {
    pub user: Option<String>,
    pub password: Option<String>,
    pub token: Option<String>,
    /// Account bound to matching single-user, token, or unauthenticated leaves.
    /// Defaults to `$G`.
    pub account: Option<String>,
    pub users: Vec<LeafUserConfig>,
    pub timeout_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafUserConfig {
    pub user: String,
    pub password: String,
    #[serde(default = "default_global_account")]
    pub account: String,
}

fn default_global_account() -> String {
    "$G".into()
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LeafRemoteConfig {
    /// Single remote URL (`nats-server` accepts `url` or `urls`).
    pub url: Option<String>,
    /// Failover URLs for one remote hub cluster.
    pub urls: Vec<String>,
    /// Local account bound to this remote connection; defaults to `$G`.
    pub account: Option<String>,
    /// Path to an NKey/JWT `.creds` file (not yet supported without NKey auth).
    pub credentials: Option<PathBuf>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub token: Option<String>,
    /// TLS settings for dialing this remote hub.
    pub tls: Option<LeafRemoteTlsConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedLeafUrl {
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub user: Option<String>,
    pub password: Option<String>,
    pub token: Option<String>,
}

impl ParsedLeafUrl {
    pub fn host_port(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

/// Accept `nats-leaf://`, `nats://`, `leaf://`, `tls://`, `nats-leaf+tls://`,
/// `nats+tls://`, `leaf+tls://`, or bare `[user:pass@|token@]host:port`.
pub fn parse_leaf_url(url: &str) -> Option<ParsedLeafUrl> {
    let (tls, rest) = if let Some((scheme, rest)) = url.split_once("://") {
        let tls = match scheme {
            "nats-leaf" | "nats" | "leaf" => false,
            "tls" | "nats-leaf+tls" | "nats+tls" | "leaf+tls" => true,
            _ => return None,
        };
        (tls, rest)
    } else {
        (false, url)
    };
    let rest = rest.trim_end_matches('/');
    let (userinfo, host_port) = match rest.rsplit_once('@') {
        Some((info, hp)) => (Some(info), hp),
        None => (None, rest),
    };
    let (user, password, token) = match userinfo {
        None => (None, None, None),
        Some("") => return None,
        Some(info) => match info.split_once(':') {
            Some((u, p)) => {
                if u.is_empty() || p.is_empty() {
                    return None;
                }
                (Some(u.to_owned()), Some(p.to_owned()), None)
            }
            None => (None, None, Some(info.to_owned())),
        },
    };
    let (host, port) = route_host_port(host_port)?;
    Some(ParsedLeafUrl {
        host: host.to_owned(),
        port,
        tls,
        user,
        password,
        token,
    })
}

impl LeafRemoteConfig {
    pub fn all_urls(&self) -> Vec<&str> {
        self.url
            .as_deref()
            .into_iter()
            .chain(self.urls.iter().map(String::as_str))
            .collect()
    }

    pub fn local_account(&self) -> &str {
        self.account.as_deref().unwrap_or("$G")
    }

    fn same_structure(&self, other: &Self) -> bool {
        self.url == other.url
            && self.urls == other.urls
            && self.account == other.account
            && self.credentials == other.credentials
            && self.user == other.user
            && self.password == other.password
            && self.token == other.token
    }

    fn validate(&self) -> ServerResult<()> {
        let urls = self.all_urls();
        if urls.is_empty() {
            return Err(invalid(
                "leafnodes.remotes entry must specify at least one url",
            ));
        }
        for url in urls {
            let Some(parsed) = parse_leaf_url(url) else {
                return Err(invalid("Invalid leafnode remote URL"));
            };
            if parsed.tls && self.tls.is_none() {
                return Err(invalid(
                    "leafnodes.remotes TLS URL requires a tls configuration block",
                ));
            }
        }
        if let Some(tls) = &self.tls {
            tls.validate()?;
        }
        if self.account.as_ref().is_some_and(|a| a.is_empty()) {
            return Err(invalid("leafnodes.remotes.account must be non-empty"));
        }
        if self.credentials.is_some() {
            return Err(invalid(
                "leafnodes.remotes.credentials (.creds files) require NKey/JWT auth, which is not yet supported; use user/password or token",
            ));
        }
        if self.user.is_some() != self.password.is_some()
            || self.user.as_ref().is_some_and(|u| u.is_empty())
            || self.password.as_ref().is_some_and(|p| p.is_empty())
        {
            return Err(invalid(
                "leafnodes.remotes user and password must be set together and non-empty",
            ));
        }
        if self.token.as_ref().is_some_and(|t| t.is_empty()) {
            return Err(invalid("leafnodes.remotes.token must be non-empty"));
        }
        if self.user.is_some() && self.token.is_some() {
            return Err(invalid(
                "leafnodes.remotes cannot set both user/password and token",
            ));
        }
        Ok(())
    }
}

impl LeafAuthorizationConfig {
    fn validate(&self) -> ServerResult<()> {
        if self.user.is_some() != self.password.is_some()
            || self.user.as_ref().is_some_and(|u| u.is_empty())
            || self.password.as_ref().is_some_and(|p| p.is_empty())
        {
            return Err(invalid(
                "leafnodes.authorization user and password must be set together and non-empty",
            ));
        }
        if self.token.as_ref().is_some_and(|t| t.is_empty()) {
            return Err(invalid("leafnodes.authorization.token must be non-empty"));
        }
        if self.account.as_ref().is_some_and(|a| a.is_empty()) {
            return Err(invalid("leafnodes.authorization.account must be non-empty"));
        }
        if self.timeout_ms == Some(0) {
            return Err(invalid(
                "leafnodes.authorization.timeout_ms must be positive",
            ));
        }
        let methods = usize::from(self.user.is_some())
            + usize::from(self.token.is_some())
            + usize::from(!self.users.is_empty());
        if methods > 1 {
            return Err(invalid(
                "leafnodes.authorization may configure at most one of user/password, token, or users",
            ));
        }
        let mut names = std::collections::HashSet::new();
        for user in &self.users {
            if user.user.is_empty()
                || user.password.is_empty()
                || user.account.is_empty()
                || !names.insert(user.user.as_str())
            {
                return Err(invalid("Invalid leafnodes.authorization.users entry"));
            }
        }
        Ok(())
    }
}

impl LeafNodesConfig {
    /// Listen when `host` or `port` is set, or when no remotes are configured.
    /// A config with only `remotes` acts as a pure solicit-only leaf node.
    pub fn listen_enabled(&self) -> bool {
        self.host.is_some() || self.port.is_some() || self.remotes.is_empty()
    }

    pub fn listen_host(&self) -> &str {
        self.host.as_deref().unwrap_or("0.0.0.0")
    }

    pub fn listen_port(&self) -> u16 {
        self.port.unwrap_or(7422)
    }

    pub fn listen_addr(&self) -> Option<std::net::SocketAddr> {
        self.listen_enabled().then(|| {
            std::net::SocketAddr::new(
                self.listen_host().parse().expect("validated host"),
                self.listen_port(),
            )
        })
    }

    /// Address advertised in `leafnode_urls` and `ip` of leafnode INFO.
    pub fn advertised_leaf(&self, bound_port: u16) -> String {
        if let Some(adv) = &self.advertise
            && let Some((host, port)) = route_host_port(adv)
        {
            return if host.contains(':') {
                format!("[{host}]:{port}")
            } else {
                format!("{host}:{port}")
            };
        }
        let host = self.listen_host();
        if host.contains(':') {
            format!("[{host}]:{bound_port}")
        } else {
            format!("{host}:{bound_port}")
        }
    }

    /// Account names referenced by leafnode authorization or remote bindings.
    pub fn referenced_accounts(&self) -> Vec<&str> {
        let mut accounts = Vec::new();
        if let Some(auth) = &self.authorization {
            if let Some(acc) = &auth.account {
                accounts.push(acc.as_str());
            }
            for user in &auth.users {
                accounts.push(user.account.as_str());
            }
        }
        for remote in &self.remotes {
            if let Some(acc) = &remote.account {
                accounts.push(acc.as_str());
            }
        }
        accounts
    }

    fn validate(&self) -> ServerResult<()> {
        if self.listen_enabled() {
            if self.listen_host().parse::<std::net::IpAddr>().is_err() {
                return Err(invalid("leafnodes.host must be an IP address"));
            }
            if self.listen_port() == 0 {
                return Err(invalid("leafnodes.port must be positive"));
            }
        } else if self.tls.is_some() {
            return Err(invalid(
                "leafnodes.tls requires leafnodes.host or leafnodes.port when remotes are configured",
            ));
        }
        if let Some(adv) = &self.advertise
            && route_host_port(adv).is_none()
        {
            return Err(invalid(format!("Invalid leafnodes.advertise '{adv}'")));
        }
        if let Some(tls) = &self.tls {
            tls.validate()?;
        }
        if let Some(auth) = &self.authorization {
            auth.validate()?;
        }
        for remote in &self.remotes {
            remote.validate()?;
        }
        Ok(())
    }

    fn same_structure(&self, other: &Self) -> bool {
        self.host == other.host
            && self.port == other.port
            && self.advertise == other.advertise
            && self.authorization == other.authorization
            && self.remotes.len() == other.remotes.len()
            && self
                .remotes
                .iter()
                .zip(&other.remotes)
                .all(|(a, b)| a.same_structure(b))
    }
}

/// TLS configuration for cluster routes (`cluster.tls`). Mutual verification is
/// enabled by default: accepted routes must present a certificate signed by `ca`
/// (`verify: true`) and dialed routes verify the peer against `ca` (`insecure: false`).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClusterTlsConfig {
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
    pub ca: Option<PathBuf>,
    #[serde(deserialize_with = "deserialize_path_list")]
    pub crl: Vec<PathBuf>,
    pub verify: bool,
    pub insecure: bool,
    pub timeout_ms: Option<u64>,
}

impl Default for ClusterTlsConfig {
    fn default() -> Self {
        Self {
            cert: None,
            key: None,
            ca: None,
            crl: Vec::new(),
            verify: true,
            insecure: false,
            timeout_ms: None,
        }
    }
}

impl ClusterTlsConfig {
    fn validate(&self) -> ServerResult<()> {
        if self.cert.is_none() || self.key.is_none() {
            return Err(invalid(
                "cluster.tls requires both cert and key certificate paths",
            ));
        }
        if self.timeout_ms == Some(0) {
            return Err(invalid("cluster.tls.timeout_ms must be positive"));
        }
        if (self.verify || !self.insecure || !self.crl.is_empty()) && self.ca.is_none() {
            return Err(invalid(
                "cluster.tls.ca is required unless verify is false and insecure is true",
            ));
        }
        Ok(())
    }
}

/// Full-mesh routes speaking the NATS route protocol. Absent means standalone.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClusterConfig {
    pub name: String,
    pub host: String,
    pub port: u16,
    /// Route URLs to solicit: `nats-route://host:port` or `host:port`.
    pub routes: Vec<String>,
    /// Route address other servers are told to dial; defaults to host:port.
    pub advertise: Option<String>,
    /// Client address advertised to peers for their clients' `connect_urls`.
    pub client_advertise: Option<String>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub tls: Option<ClusterTlsConfig>,
}
impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            name: "wisp".into(),
            host: "0.0.0.0".into(),
            port: 6222,
            routes: Vec::new(),
            advertise: None,
            client_advertise: None,
            user: None,
            password: None,
            tls: None,
        }
    }
}
impl ClusterConfig {
    pub fn listen_addr(&self) -> std::net::SocketAddr {
        std::net::SocketAddr::new(self.host.parse().expect("validated host"), self.port)
    }
    /// Address peers should dial to reach this server's route listener.
    pub fn advertised_route(&self) -> String {
        self.advertise
            .clone()
            .unwrap_or_else(|| format!("{}:{}", self.host, self.port))
    }
    fn validate(&self) -> ServerResult<()> {
        if self.name.is_empty() || self.name.bytes().any(|b| b.is_ascii_whitespace()) {
            return Err(invalid("cluster.name must be a non-empty token"));
        }
        if self.host.parse::<std::net::IpAddr>().is_err() {
            return Err(invalid("cluster.host must be an IP address"));
        }
        if self.port == 0 {
            return Err(invalid("cluster.port must be positive"));
        }
        if self.user.is_some() != self.password.is_some()
            || self.user.as_ref().is_some_and(|u| u.is_empty())
            || self.password.as_ref().is_some_and(|p| p.is_empty())
        {
            return Err(invalid(
                "cluster.user and cluster.password must be set together and non-empty",
            ));
        }
        for url in self
            .routes
            .iter()
            .chain(&self.advertise)
            .chain(&self.client_advertise)
        {
            if route_host_port(url).is_none() {
                return Err(invalid(format!("Invalid route address '{url}'")));
            }
        }
        if let Some(tls) = &self.tls {
            tls.validate()?;
        }
        Ok(())
    }

    fn same_structure(&self, other: &Self) -> bool {
        self.name == other.name
            && self.host == other.host
            && self.port == other.port
            && self.routes == other.routes
            && self.advertise == other.advertise
            && self.client_advertise == other.client_advertise
            && self.user == other.user
            && self.password == other.password
    }
}
/// Accept `nats-route://host:port`, `nats://host:port`, or `host:port`.
pub fn route_host_port(url: &str) -> Option<(&str, u16)> {
    let rest = url
        .split_once("://")
        .map_or(url, |(_, rest)| rest)
        .trim_end_matches('/');
    let (host, port) = rest.rsplit_once(':')?;
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    let port: u16 = port.parse().ok()?;
    (!host.is_empty() && port != 0).then_some((host, port))
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".into(),
            port: 4222,
            monitor_addr: None,
            security_config: None,
            tls_cert: None,
            tls_key: None,
            tls_client_ca: None,
            tls_crl: Vec::new(),
            tls_handshake_first: false,
            tls_verify_and_map: false,
            tls_timeout_ms: 1000,
            auth_timeout_ms: 1000,
            ping_interval_ms: 120_000,
            ping_max: 2,
            max_pending_bytes: 64 * 1024 * 1024,
            // Batched deliveries queue as frames, so a backlog costs protocol
            // bytes; the command cap mainly bounds per-message fan-out entries.
            max_pending_messages: 524_288,
            write_deadline_ms: 10_000,
            write_batch_bytes: 65_536,
            dispatch_cache_capacity: 100_000,
            shutdown_grace_ms: 5000,
            resources: resources::Settings::default(),
            cluster: None,
            leafnodes: None,
        }
    }
}
fn invalid(message: impl Into<String>) -> ServerError {
    ServerError::InvalidProtocol(message.into())
}
impl Config {
    pub fn load() -> ServerResult<Self> {
        let path = std::env::var_os("WISP_CONFIG").map(PathBuf::from);
        let mut c = if let Some(path) = &path {
            let format = Format::of(path);
            format
                .parse::<Self>(&std::fs::read(path)?)
                .ok_or_else(|| invalid(format!("Invalid WISP_CONFIG {}", format.name())))?
        } else {
            Self::default()
        };
        // Relative paths in a config file are resolved beside that file.
        if let Some(parent) = path.as_ref().and_then(|p| p.parent()) {
            let resolve = |p: &mut PathBuf| {
                if p.is_relative() {
                    *p = parent.join(&*p);
                }
            };
            for p in [
                &mut c.security_config,
                &mut c.tls_cert,
                &mut c.tls_key,
                &mut c.tls_client_ca,
            ]
            .into_iter()
            .flatten()
            {
                resolve(p);
            }
            for p in &mut c.tls_crl {
                resolve(p);
            }
            if let Some(tls) = c.cluster.as_mut().and_then(|c| c.tls.as_mut()) {
                for p in [&mut tls.cert, &mut tls.key, &mut tls.ca]
                    .into_iter()
                    .flatten()
                {
                    resolve(p);
                }
                for p in &mut tls.crl {
                    resolve(p);
                }
            }
            if let Some(leafnodes) = &mut c.leafnodes {
                if let Some(tls) = &mut leafnodes.tls {
                    for p in [&mut tls.cert, &mut tls.key, &mut tls.ca]
                        .into_iter()
                        .flatten()
                    {
                        resolve(p);
                    }
                    for p in &mut tls.crl {
                        resolve(p);
                    }
                }
                for remote in &mut leafnodes.remotes {
                    if let Some(creds) = &mut remote.credentials {
                        resolve(creds);
                    }
                    if let Some(tls) = &mut remote.tls {
                        for p in [&mut tls.ca, &mut tls.cert, &mut tls.key]
                            .into_iter()
                            .flatten()
                        {
                            resolve(p);
                        }
                        for p in &mut tls.crl {
                            resolve(p);
                        }
                    }
                }
            }
        }
        macro_rules! number {
            ($field:expr,$name:literal) => {
                match std::env::var($name) {
                    Ok(v) => {
                        $field = v
                            .parse()
                            .map_err(|_| invalid(concat!($name, " must be an integer")))?
                    }
                    Err(std::env::VarError::NotPresent) => {}
                    Err(_) => return Err(invalid(concat!($name, " must contain valid text"))),
                }
            };
        }
        macro_rules! boolean {
            ($field:expr,$name:literal) => {
                match std::env::var($name) {
                    Ok(v) => {
                        $field = match v.trim().to_ascii_lowercase().as_str() {
                            "1" | "true" => true,
                            "0" | "false" => false,
                            _ => return Err(invalid(concat!($name, " must be true or false"))),
                        };
                    }
                    Err(std::env::VarError::NotPresent) => {}
                    Err(_) => return Err(invalid(concat!($name, " must contain valid text"))),
                }
            };
        }
        macro_rules! optional {
            ($field:expr,$name:literal) => {
                if let Some(v) = std::env::var_os($name) {
                    $field = Some(v.into());
                }
            };
        }
        match std::env::var("WISP_HOST") {
            Ok(v) => c.host = v,
            Err(std::env::VarError::NotPresent) => {}
            Err(_) => return Err(invalid("WISP_HOST must contain valid text")),
        }
        match std::env::var("WISP_MONITOR_ADDR") {
            Ok(v) => c.monitor_addr = Some(v),
            Err(std::env::VarError::NotPresent) => {}
            Err(_) => return Err(invalid("WISP_MONITOR_ADDR must contain valid text")),
        }
        optional!(c.security_config, "WISP_SECURITY_CONFIG");
        optional!(c.tls_cert, "WISP_TLS_CERT");
        optional!(c.tls_key, "WISP_TLS_KEY");
        optional!(c.tls_client_ca, "WISP_TLS_CLIENT_CA");
        match std::env::var("WISP_TLS_CRL") {
            Ok(v) => {
                c.tls_crl = v
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(PathBuf::from)
                    .collect();
            }
            Err(std::env::VarError::NotPresent) => {}
            Err(_) => return Err(invalid("WISP_TLS_CRL must contain valid text")),
        }
        boolean!(c.tls_handshake_first, "WISP_TLS_HANDSHAKE_FIRST");
        boolean!(c.tls_verify_and_map, "WISP_TLS_VERIFY_AND_MAP");
        number!(c.port, "WISP_PORT");
        number!(c.tls_timeout_ms, "WISP_TLS_TIMEOUT_MS");
        number!(c.auth_timeout_ms, "WISP_AUTH_TIMEOUT_MS");
        number!(c.ping_interval_ms, "WISP_PING_INTERVAL_MS");
        number!(c.ping_max, "WISP_PING_MAX");
        number!(c.max_pending_bytes, "WISP_MAX_PENDING_BYTES");
        number!(c.max_pending_messages, "WISP_MAX_PENDING_MESSAGES");
        number!(c.write_deadline_ms, "WISP_WRITE_DEADLINE_MS");
        number!(c.write_batch_bytes, "WISP_WRITEV_FLUSH_THRESHOLD_BYTES");
        number!(c.dispatch_cache_capacity, "WISP_DISPATCH_CACHE_CAPACITY");
        number!(c.shutdown_grace_ms, "WISP_SHUTDOWN_GRACE_MS");
        number!(c.resources.max_connections, "WISP_MAX_CONNECTIONS");
        number!(
            c.resources.max_account_connections,
            "WISP_MAX_ACCOUNT_CONNECTIONS"
        );
        number!(c.resources.max_subscriptions, "WISP_MAX_SUBSCRIPTIONS");
        number!(
            c.resources.max_account_subscriptions,
            "WISP_MAX_ACCOUNT_SUBSCRIPTIONS"
        );
        number!(
            c.resources.max_total_pending_bytes,
            "WISP_MAX_TOTAL_PENDING_BYTES"
        );
        number!(
            c.resources.max_total_input_bytes,
            "WISP_MAX_TOTAL_INPUT_BYTES"
        );
        number!(c.resources.max_payload, "WISP_MAX_PAYLOAD");
        number!(c.resources.max_control_line, "WISP_MAX_CONTROL_LINE");
        // Any cluster variable enables clustering with defaults for the rest.
        let cluster_tls_env = [
            "WISP_CLUSTER_TLS_CERT",
            "WISP_CLUSTER_TLS_KEY",
            "WISP_CLUSTER_TLS_CA",
            "WISP_CLUSTER_TLS_CRL",
            "WISP_CLUSTER_TLS_VERIFY",
            "WISP_CLUSTER_TLS_INSECURE",
            "WISP_CLUSTER_TLS_TIMEOUT_MS",
        ];
        let cluster_env = [
            "WISP_CLUSTER_NAME",
            "WISP_CLUSTER_HOST",
            "WISP_CLUSTER_PORT",
            "WISP_CLUSTER_ROUTES",
            "WISP_CLUSTER_ADVERTISE",
        ];
        let has_cluster_tls_env = cluster_tls_env
            .iter()
            .any(|name| std::env::var_os(name).is_some());
        if has_cluster_tls_env
            || cluster_env
                .iter()
                .any(|name| std::env::var_os(name).is_some())
        {
            let cluster = c.cluster.get_or_insert_with(ClusterConfig::default);
            let text = |name: &'static str| match std::env::var(name) {
                Ok(v) => Ok(Some(v)),
                Err(std::env::VarError::NotPresent) => Ok(None),
                Err(_) => Err(invalid(format!("{name} must contain valid text"))),
            };
            if let Some(v) = text("WISP_CLUSTER_NAME")? {
                cluster.name = v;
            }
            if let Some(v) = text("WISP_CLUSTER_HOST")? {
                cluster.host = v;
            }
            if let Some(v) = text("WISP_CLUSTER_ADVERTISE")? {
                cluster.advertise = Some(v);
            }
            if let Some(v) = text("WISP_CLUSTER_ROUTES")? {
                cluster.routes = v
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .collect();
            }
            number!(cluster.port, "WISP_CLUSTER_PORT");
            if has_cluster_tls_env {
                let tls = cluster.tls.get_or_insert_with(ClusterTlsConfig::default);
                optional!(tls.cert, "WISP_CLUSTER_TLS_CERT");
                optional!(tls.key, "WISP_CLUSTER_TLS_KEY");
                optional!(tls.ca, "WISP_CLUSTER_TLS_CA");
                if let Some(v) = text("WISP_CLUSTER_TLS_CRL")? {
                    tls.crl = v
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(PathBuf::from)
                        .collect();
                }
                boolean!(tls.verify, "WISP_CLUSTER_TLS_VERIFY");
                boolean!(tls.insecure, "WISP_CLUSTER_TLS_INSECURE");
                if let Some(v) = text("WISP_CLUSTER_TLS_TIMEOUT_MS")? {
                    tls.timeout_ms =
                        Some(v.parse().map_err(|_| {
                            invalid("WISP_CLUSTER_TLS_TIMEOUT_MS must be an integer")
                        })?);
                }
            }
        }
        let leafnodes_tls_env = [
            "WISP_LEAFNODES_TLS_CERT",
            "WISP_LEAFNODES_TLS_KEY",
            "WISP_LEAFNODES_TLS_CA",
            "WISP_LEAFNODES_TLS_CRL",
            "WISP_LEAFNODES_TLS_VERIFY",
            "WISP_LEAFNODES_TLS_HANDSHAKE_FIRST",
            "WISP_LEAFNODES_TLS_TIMEOUT_MS",
        ];
        let leafnodes_env = [
            "WISP_LEAFNODES_HOST",
            "WISP_LEAFNODES_PORT",
            "WISP_LEAFNODES_ADVERTISE",
            "WISP_LEAFNODES_REMOTES",
        ];
        let has_leafnodes_tls_env = leafnodes_tls_env
            .iter()
            .any(|name| std::env::var_os(name).is_some());
        if has_leafnodes_tls_env
            || leafnodes_env
                .iter()
                .any(|name| std::env::var_os(name).is_some())
        {
            let leafnodes = c.leafnodes.get_or_insert_with(LeafNodesConfig::default);
            let text = |name: &'static str| match std::env::var(name) {
                Ok(v) => Ok(Some(v)),
                Err(std::env::VarError::NotPresent) => Ok(None),
                Err(_) => Err(invalid(format!("{name} must contain valid text"))),
            };
            if let Some(v) = text("WISP_LEAFNODES_HOST")? {
                leafnodes.host = Some(v);
            }
            if let Some(v) = text("WISP_LEAFNODES_ADVERTISE")? {
                leafnodes.advertise = Some(v);
            }
            if let Some(v) = text("WISP_LEAFNODES_PORT")? {
                let port: u16 = v
                    .parse()
                    .map_err(|_| invalid("WISP_LEAFNODES_PORT must be an integer"))?;
                leafnodes.port = Some(port);
            }
            if let Some(v) = text("WISP_LEAFNODES_REMOTES")? {
                let urls: Vec<String> = v
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .collect();
                if !urls.is_empty() {
                    leafnodes.remotes = vec![LeafRemoteConfig {
                        urls,
                        ..LeafRemoteConfig::default()
                    }];
                }
            }
            if has_leafnodes_tls_env {
                let tls = leafnodes.tls.get_or_insert_with(LeafTlsConfig::default);
                optional!(tls.cert, "WISP_LEAFNODES_TLS_CERT");
                optional!(tls.key, "WISP_LEAFNODES_TLS_KEY");
                optional!(tls.ca, "WISP_LEAFNODES_TLS_CA");
                if let Some(v) = text("WISP_LEAFNODES_TLS_CRL")? {
                    tls.crl = v
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(PathBuf::from)
                        .collect();
                }
                boolean!(tls.verify, "WISP_LEAFNODES_TLS_VERIFY");
                boolean!(tls.handshake_first, "WISP_LEAFNODES_TLS_HANDSHAKE_FIRST");
                if let Some(v) = text("WISP_LEAFNODES_TLS_TIMEOUT_MS")? {
                    tls.timeout_ms = Some(v.parse().map_err(|_| {
                        invalid("WISP_LEAFNODES_TLS_TIMEOUT_MS must be an integer")
                    })?);
                }
            }
        }
        c.validate()?;
        Ok(c)
    }
    pub fn validate(&self) -> ServerResult<()> {
        let r = self.resources;
        if self.host.parse::<std::net::IpAddr>().is_err() {
            return Err(invalid("host must be an IP address"));
        }
        if self
            .monitor_addr
            .as_ref()
            .is_some_and(|a| a.parse::<std::net::SocketAddr>().is_err())
        {
            return Err(invalid("monitor_addr must be an IP address and port"));
        }
        if [
            self.ping_max,
            self.max_pending_bytes,
            self.max_pending_messages,
            self.write_batch_bytes,
            self.dispatch_cache_capacity,
            r.max_connections,
            r.max_account_connections,
            r.max_subscriptions,
            r.max_account_subscriptions,
            r.max_total_pending_bytes,
            r.max_total_input_bytes,
            r.max_payload,
            r.max_control_line,
        ]
        .contains(&0)
            || [
                self.tls_timeout_ms,
                self.auth_timeout_ms,
                self.ping_interval_ms,
                self.write_deadline_ms,
                self.shutdown_grace_ms,
            ]
            .contains(&0)
            || r.max_payload > usize::MAX - 2
            || r.max_control_line > usize::MAX - 2
        {
            return Err(invalid(
                "Limits and durations must be positive and within range",
            ));
        }
        if self.tls_verify_and_map && self.tls_client_ca.is_none() {
            return Err(invalid("tls_verify_and_map requires tls_client_ca"));
        }
        if let Some(cluster) = &self.cluster {
            cluster.validate()?;
        }
        if let Some(leafnodes) = &self.leafnodes {
            leafnodes.validate()?;
        }
        Ok(())
    }
    pub fn check_reload(&self, previous: &Self) -> ServerResult<()> {
        let same_cluster = match (&self.cluster, &previous.cluster) {
            (None, None) => true,
            (Some(a), Some(b)) => a.same_structure(b),
            _ => false,
        };
        let same_leafnodes = match (&self.leafnodes, &previous.leafnodes) {
            (None, None) => true,
            (Some(a), Some(b)) => a.same_structure(b),
            _ => false,
        };
        if self.host != previous.host
            || self.port != previous.port
            || self.monitor_addr != previous.monitor_addr
            || self.resources != previous.resources
            || self.dispatch_cache_capacity != previous.dispatch_cache_capacity
            || !same_cluster
            || !same_leafnodes
        {
            return Err(invalid(
                "Listener, resource, cache, cluster and leafnode changes require a restart",
            ));
        }
        Ok(())
    }
    pub fn outbound(&self) -> outbound::Limits {
        outbound::Limits {
            max_bytes: self.max_pending_bytes,
            max_messages: self.max_pending_messages,
            write_deadline: Duration::from_millis(self.write_deadline_ms),
        }
    }
    pub fn routes(&self) -> crate::cluster::RouteSettings {
        crate::cluster::RouteSettings {
            limits: self.outbound(),
            heartbeat: self.heartbeat(),
            write_batch_bytes: self.write_batch_bytes,
            max_control_line: self.resources.max_control_line,
            max_payload: self.resources.max_payload,
        }
    }
    pub fn leafnodes(&self) -> crate::leafnode::LeafSettings {
        crate::leafnode::LeafSettings {
            limits: self.outbound(),
            heartbeat: self.heartbeat(),
            write_batch_bytes: self.write_batch_bytes,
            max_control_line: self.resources.max_control_line,
            max_payload: self.resources.max_payload,
            auth_timeout: Duration::from_millis(self.auth_timeout_ms),
        }
    }
    pub fn heartbeat(&self) -> heartbeat::Settings {
        heartbeat::Settings {
            interval: Duration::from_millis(self.ping_interval_ms),
            max_outstanding: self.ping_max,
        }
    }
    pub fn listen_addr(&self) -> std::net::SocketAddr {
        std::net::SocketAddr::new(self.host.parse().expect("validated host"), self.port)
    }
}

pub struct Runtime {
    pub config: Config,
    pub security: Arc<Security>,
    pub security_hash: Option<[u8; 32]>,
    pub tls: Option<TlsSettings>,
    pub route_tls: Option<RouteTls>,
    pub leaf_tls: LeafTls,
}
impl Runtime {
    pub fn load(config: Config) -> ServerResult<Self> {
        config.validate()?;
        let (security, security_hash) = if let Some(path) = &config.security_config {
            let bytes = std::fs::read(path)?;
            (
                Security::from_bytes_with_options(
                    &bytes,
                    Format::of(path),
                    config.tls_verify_and_map,
                )?,
                Some(Sha256::digest(&bytes).into()),
            )
        } else {
            if config.tls_verify_and_map {
                return Err(invalid(
                    "tls_verify_and_map requires security_config with users",
                ));
            }
            (Security::default(), None)
        };
        let tls = TlsSettings::load(
            config.tls_cert.as_deref(),
            config.tls_key.as_deref(),
            config.tls_client_ca.as_deref(),
            &config.tls_crl,
            config.tls_handshake_first,
            config.tls_timeout_ms,
        )?;
        let route_tls = match config.cluster.as_ref().and_then(|c| c.tls.as_ref()) {
            Some(tls) => Some(RouteTls::load(
                tls.cert.as_deref(),
                tls.key.as_deref(),
                tls.ca.as_deref(),
                &tls.crl,
                tls.verify,
                tls.insecure,
                tls.timeout_ms.unwrap_or(config.tls_timeout_ms),
            )?),
            None => None,
        };
        let leaf_tls = match &config.leafnodes {
            Some(leafnodes) => {
                let server = match &leafnodes.tls {
                    Some(tls) => Some(TlsSettings::load_leaf(
                        tls.cert.as_deref(),
                        tls.key.as_deref(),
                        tls.ca.as_deref(),
                        &tls.crl,
                        tls.verify,
                        tls.handshake_first,
                        tls.timeout_ms.unwrap_or(config.tls_timeout_ms),
                    )?),
                    None => None,
                };
                let mut remotes = Vec::with_capacity(leafnodes.remotes.len());
                for remote in &leafnodes.remotes {
                    let client = match &remote.tls {
                        Some(tls) => Some(LeafClientTls::load(
                            tls.ca.as_deref(),
                            tls.cert.as_deref(),
                            tls.key.as_deref(),
                            &tls.crl,
                            tls.handshake_first,
                            tls.insecure,
                            tls.timeout_ms.unwrap_or(config.tls_timeout_ms),
                        )?),
                        None => None,
                    };
                    remotes.push(client);
                }
                LeafTls { server, remotes }
            }
            None => LeafTls::default(),
        };
        Ok(Self {
            config,
            security: Arc::new(security),
            security_hash,
            tls,
            route_tls,
            leaf_tls,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_unknown_fields_zero_limits_and_invalid_addresses() {
        assert!(serde_json::from_str::<Config>(r#"{"resouces":{}}"#).is_err());
        assert!(serde_json::from_str::<Config>(r#"{"resources":{"unknown":1}}"#).is_err());
        let mut c = Config::default();
        c.resources.max_payload = 0;
        assert!(c.validate().is_err());
        let c = Config {
            host: "not an ip".into(),
            ..Config::default()
        };
        assert!(c.validate().is_err());
        let c = Config {
            tls_verify_and_map: true,
            ..Config::default()
        };
        assert!(c.validate().is_err());
    }
    #[test]
    fn cluster_addresses_and_credentials_are_validated() {
        assert_eq!(
            route_host_port("nats-route://10.0.0.2:6222/"),
            Some(("10.0.0.2", 6222))
        );
        assert_eq!(route_host_port("[::1]:6222"), Some(("::1", 6222)));
        assert_eq!(route_host_port("host"), None);
        assert_eq!(route_host_port("host:0"), None);
        let mut cluster = ClusterConfig {
            routes: vec!["nats-route://127.0.0.1:6222".into()],
            ..ClusterConfig::default()
        };
        assert!(cluster.validate().is_ok());
        cluster.routes.push("nowhere".into());
        assert!(cluster.validate().is_err());
        cluster.routes.pop();
        cluster.user = Some("route".into());
        assert!(cluster.validate().is_err());
        cluster.password = Some("secret".into());
        assert!(cluster.validate().is_ok());
        assert!(serde_json::from_str::<Config>(r#"{"cluster":{"name":"c","bogus":1}}"#).is_err());
        assert!(
            serde_json::from_str::<Config>(r#"{"cluster":{"name":"c","tls":{"bogus":1}}}"#)
                .is_err()
        );

        let mut tls = ClusterTlsConfig::default();
        assert!(tls.verify && !tls.insecure);
        assert!(tls.validate().is_err());
        tls.cert = Some("a.pem".into());
        tls.key = Some("a.key".into());
        // Mutual verification by default requires a CA bundle.
        assert!(tls.validate().is_err());
        tls.ca = Some("ca.pem".into());
        assert!(tls.validate().is_ok());
        tls.timeout_ms = Some(0);
        assert!(tls.validate().is_err());
        tls.timeout_ms = Some(500);
        assert!(tls.validate().is_ok());
        // CA may only be omitted when both verify is false and insecure is true and no CRLs are set.
        tls.ca = None;
        tls.verify = false;
        assert!(tls.validate().is_err());
        tls.insecure = true;
        assert!(tls.validate().is_ok());
        tls.crl.push("revoked.crl".into());
        assert!(tls.validate().is_err());

        // Reload permits cluster.tls changes while keeping structural cluster fields restart-only.
        let mut a = Config {
            cluster: Some(ClusterConfig::default()),
            ..Config::default()
        };
        let mut b = a.clone();
        b.cluster.as_mut().unwrap().tls = Some(ClusterTlsConfig {
            cert: Some("a.pem".into()),
            key: Some("a.key".into()),
            ca: Some("ca.pem".into()),
            ..ClusterTlsConfig::default()
        });
        assert!(b.check_reload(&a).is_ok());
        a.cluster.as_mut().unwrap().port = 6223;
        assert!(b.check_reload(&a).is_err());
    }

    const JSON: &str = r#"{
        "host": "127.0.0.1",
        "port": 4333,
        "monitor_addr": "127.0.0.1:8222",
        "security_config": "security.toml",
        "tls_crl": ["a.crl", "b.crl"],
        "tls_handshake_first": true,
        "tls_verify_and_map": true,
        "ping_max": 3,
        "max_pending_bytes": 33554432,
        "shutdown_grace_ms": 2500,
        "resources": {"max_connections": 1000, "max_payload": 65536},
        "cluster": {
            "name": "prod",
            "port": 6333,
            "routes": ["nats-route://10.0.0.2:6222", "10.0.0.3:6222"],
            "user": "route",
            "password": "secret",
            "tls": {
                "cert": "route.pem",
                "key": "route.key",
                "ca": "ca.pem",
                "crl": ["r1.crl"],
                "verify": true,
                "insecure": false,
                "timeout_ms": 1500
            }
        }
    }"#;
    const TOML: &str = r#"
host = "127.0.0.1"
port = 4333
monitor_addr = "127.0.0.1:8222"
security_config = "security.toml"
tls_crl = ["a.crl", "b.crl"]
tls_handshake_first = true
tls_verify_and_map = true
ping_max = 3
max_pending_bytes = 33554432
shutdown_grace_ms = 2500

[resources]
max_connections = 1000
max_payload = 65536

[cluster]
name = "prod"
port = 6333
routes = ["nats-route://10.0.0.2:6222", "10.0.0.3:6222"]
user = "route"
password = "secret"

[cluster.tls]
cert = "route.pem"
key = "route.key"
ca = "ca.pem"
crl = ["r1.crl"]
verify = true
insecure = false
timeout_ms = 1500
"#;
    const HUML: &str = r#"%HUML v0.2.0
host: "127.0.0.1"
port: 4333
monitor_addr: "127.0.0.1:8222"
security_config: "security.toml"
tls_crl::
  - "a.crl"
  - "b.crl"
tls_handshake_first: true
tls_verify_and_map: true
ping_max: 3
max_pending_bytes: 33554432
shutdown_grace_ms: 2500
resources::
  max_connections: 1000
  max_payload: 65536
cluster::
  name: "prod"
  port: 6333
  routes::
    - "nats-route://10.0.0.2:6222"
    - "10.0.0.3:6222"
  user: "route"
  password: "secret"
  tls::
    cert: "route.pem"
    key: "route.key"
    ca: "ca.pem"
    crl::
      - "r1.crl"
    verify: true
    insecure: false
    timeout_ms: 1500
"#;

    #[test]
    fn json_toml_and_huml_describe_the_same_configuration() {
        let json: Config = Format::Json.parse(JSON.as_bytes()).unwrap();
        assert_eq!(json.port, 4333);
        assert_eq!(json.resources.max_connections, 1000);
        assert_eq!(json.cluster.as_ref().unwrap().routes.len(), 2);
        assert_eq!(
            json.tls_crl,
            vec![PathBuf::from("a.crl"), PathBuf::from("b.crl")]
        );
        assert!(json.tls_handshake_first);
        // Unset keys keep their defaults in every format.
        assert_eq!(json.ping_interval_ms, Config::default().ping_interval_ms);
        assert_eq!(
            Format::Toml.parse::<Config>(TOML.as_bytes()),
            Some(json.clone())
        );
        assert_eq!(Format::Huml.parse::<Config>(HUML.as_bytes()), Some(json));

        // Single-string CRL path also works in every format.
        let single_json: Config = Format::Json.parse(br#"{"tls_crl":"one.crl"}"#).unwrap();
        let single_toml: Config = Format::Toml.parse(b"tls_crl = \"one.crl\"\n").unwrap();
        let single_huml: Config = Format::Huml.parse(b"tls_crl: \"one.crl\"\n").unwrap();
        assert_eq!(single_json.tls_crl, vec![PathBuf::from("one.crl")]);
        assert_eq!(single_toml, single_json);
        assert_eq!(single_huml, single_json);
    }

    #[test]
    fn toml_and_huml_reject_unknown_keys_and_wrong_types() {
        // Each invalid snippet is paired with a valid one that differs only in
        // the fault, so a rejection cannot come from unrelated syntax.
        for (valid, invalid) in [
            ("resources = {}", "resouces = {}"),
            ("[resources]\nmax_payload = 1", "[resources]\nunknown = 1"),
            ("port = 4222", "port = \"4222\""),
            ("port = 4222", "port = 70000"),
            ("[cluster]\nname = \"c\"", "[cluster]\nbogus = 1"),
        ] {
            assert!(
                Format::Toml.parse::<Config>(valid.as_bytes()).is_some(),
                "{valid}"
            );
            assert!(
                Format::Toml.parse::<Config>(invalid.as_bytes()).is_none(),
                "{invalid}"
            );
        }
        for (valid, invalid) in [
            (
                "resources::\n  max_payload: 1\n",
                "resouces::\n  max_payload: 1\n",
            ),
            (
                "resources::\n  max_payload: 1\n",
                "resources::\n  unknown: 1\n",
            ),
            ("port: 4222\n", "port: \"4222\"\n"),
            ("port: 4222\n", "port: 70000\n"),
            ("cluster::\n  name: \"c\"\n", "cluster::\n  bogus: 1\n"),
        ] {
            assert!(
                Format::Huml.parse::<Config>(valid.as_bytes()).is_some(),
                "{valid}"
            );
            assert!(
                Format::Huml.parse::<Config>(invalid.as_bytes()).is_none(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn leafnode_urls_and_config_are_validated_across_formats() {
        assert_eq!(
            parse_leaf_url("nats-leaf://alice:secret@10.0.0.1:7422/"),
            Some(ParsedLeafUrl {
                host: "10.0.0.1".into(),
                port: 7422,
                tls: false,
                user: Some("alice".into()),
                password: Some("secret".into()),
                token: None,
            })
        );
        assert_eq!(
            parse_leaf_url("nats-leaf://tok123@[::1]:7422"),
            Some(ParsedLeafUrl {
                host: "::1".into(),
                port: 7422,
                tls: false,
                user: None,
                password: None,
                token: Some("tok123".into()),
            })
        );
        assert_eq!(
            parse_leaf_url("127.0.0.1:7422"),
            Some(ParsedLeafUrl {
                host: "127.0.0.1".into(),
                port: 7422,
                tls: false,
                user: None,
                password: None,
                token: None,
            })
        );
        for (raw, expected_host) in [
            ("tls://hub.example:7422", "hub.example"),
            ("nats-leaf+tls://alice:secret@10.0.0.1:7422/", "10.0.0.1"),
            ("nats+tls://tok@[::1]:7422", "::1"),
            ("leaf+tls://127.0.0.1:7422", "127.0.0.1"),
        ] {
            let parsed = parse_leaf_url(raw).expect(raw);
            assert!(parsed.tls, "{raw}");
            assert_eq!(parsed.host, expected_host);
            assert_eq!(parsed.port, 7422);
        }
        for bad in [
            "http://127.0.0.1:7422",
            "wss://127.0.0.1:7422",
            "nats-leaf://:pass@127.0.0.1:7422",
            "nats-leaf://user:@127.0.0.1:7422",
            "nats-leaf://@127.0.0.1:7422",
            "nats-leaf://127.0.0.1:0",
        ] {
            assert!(parse_leaf_url(bad).is_none(), "{bad}");
        }

        let json = r#"{
            "leafnodes": {
                "host": "127.0.0.1",
                "port": 7422,
                "advertise": "10.0.0.1:7422",
                "tls": {
                    "cert": "leaf-hub.pem",
                    "key": "leaf-hub.key",
                    "ca": "leaf-ca.pem",
                    "crl": ["leaf.crl"],
                    "verify": true,
                    "handshake_first": true,
                    "timeout_ms": 1500
                },
                "authorization": {
                    "users": [
                        {"user": "leaf1", "password": "pw1", "account": "A"},
                        {"user": "leaf2", "password": "pw2"}
                    ]
                },
                "remotes": [
                    {
                        "urls": ["nats-leaf+tls://u:p@10.0.0.2:7422", "tls://10.0.0.3:7422"],
                        "account": "local_a",
                        "tls": {
                            "ca": "hub-ca.pem",
                            "cert": "leaf-client.pem",
                            "key": "leaf-client.key",
                            "crl": ["hub.crl"],
                            "handshake_first": false,
                            "insecure": false,
                            "timeout_ms": 2000
                        }
                    }
                ]
            }
        }"#;
        let toml = r#"
[leafnodes]
host = "127.0.0.1"
port = 7422
advertise = "10.0.0.1:7422"

[leafnodes.tls]
cert = "leaf-hub.pem"
key = "leaf-hub.key"
ca = "leaf-ca.pem"
crl = ["leaf.crl"]
verify = true
handshake_first = true
timeout_ms = 1500

[[leafnodes.authorization.users]]
user = "leaf1"
password = "pw1"
account = "A"

[[leafnodes.authorization.users]]
user = "leaf2"
password = "pw2"

[[leafnodes.remotes]]
urls = ["nats-leaf+tls://u:p@10.0.0.2:7422", "tls://10.0.0.3:7422"]
account = "local_a"

[leafnodes.remotes.tls]
ca = "hub-ca.pem"
cert = "leaf-client.pem"
key = "leaf-client.key"
crl = ["hub.crl"]
handshake_first = false
insecure = false
timeout_ms = 2000
"#;
        let huml = r#"leafnodes::
  host: "127.0.0.1"
  port: 7422
  advertise: "10.0.0.1:7422"
  tls::
    cert: "leaf-hub.pem"
    key: "leaf-hub.key"
    ca: "leaf-ca.pem"
    crl::
      - "leaf.crl"
    verify: true
    handshake_first: true
    timeout_ms: 1500
  authorization::
    users::
      - ::
        user: "leaf1"
        password: "pw1"
        account: "A"
      - ::
        user: "leaf2"
        password: "pw2"
  remotes::
    - ::
      urls::
        - "nats-leaf+tls://u:p@10.0.0.2:7422"
        - "tls://10.0.0.3:7422"
      account: "local_a"
      tls::
        ca: "hub-ca.pem"
        cert: "leaf-client.pem"
        key: "leaf-client.key"
        crl::
          - "hub.crl"
        handshake_first: false
        insecure: false
        timeout_ms: 2000
"#;
        let expected: Config = Format::Json.parse(json.as_bytes()).unwrap();
        assert!(expected.validate().is_ok());
        assert_eq!(
            Format::Toml.parse::<Config>(toml.as_bytes()),
            Some(expected.clone())
        );
        assert_eq!(
            Format::Huml.parse::<Config>(huml.as_bytes()),
            Some(expected.clone())
        );

        let leaf_cfg = expected.leafnodes.clone().unwrap();
        assert!(leaf_cfg.listen_enabled());
        assert_eq!(leaf_cfg.advertised_leaf(7422), "10.0.0.1:7422");
        assert_eq!(leaf_cfg.referenced_accounts(), ["A", "$G", "local_a"]);

        // Solicit-only leafnode config does not bind a listener.
        let solicit_only: Config =
            serde_json::from_str(r#"{"leafnodes":{"remotes":[{"url":"127.0.0.1:7422"}]}}"#)
                .unwrap();
        assert!(solicit_only.validate().is_ok());
        assert!(!solicit_only.leafnodes.unwrap().listen_enabled());

        // TLS remote without a tls block fails validation (no silent skip-verify).
        let tls_remote_no_block: Config =
            serde_json::from_str(r#"{"leafnodes":{"remotes":[{"url":"tls://127.0.0.1:7422"}]}}"#)
                .unwrap();
        assert!(tls_remote_no_block.validate().is_err());
        let nats_leaf_tls_no_block: Config = serde_json::from_str(
            r#"{"leafnodes":{"remotes":[{"url":"nats-leaf+tls://127.0.0.1:7422"}]}}"#,
        )
        .unwrap();
        assert!(nats_leaf_tls_no_block.validate().is_err());

        // .creds fails validation explicitly.
        let creds_remote: Config = serde_json::from_str(
            r#"{"leafnodes":{"remotes":[{"url":"127.0.0.1:7422","credentials":"leaf.creds"}]}}"#,
        )
        .unwrap();
        assert!(creds_remote.validate().is_err());

        // Hub leafnodes.tls validation rules.
        let mut hub_tls = LeafTlsConfig::default();
        assert!(!hub_tls.verify && !hub_tls.handshake_first);
        assert!(hub_tls.validate().is_err());
        hub_tls.cert = Some("h.pem".into());
        hub_tls.key = Some("h.key".into());
        assert!(hub_tls.validate().is_ok());
        hub_tls.verify = true;
        assert!(hub_tls.validate().is_err());
        hub_tls.ca = Some("ca.pem".into());
        assert!(hub_tls.validate().is_ok());
        hub_tls.crl.push("r.crl".into());
        assert!(hub_tls.validate().is_ok());
        hub_tls.verify = false;
        assert!(hub_tls.validate().is_err());
        hub_tls.crl.clear();
        hub_tls.timeout_ms = Some(0);
        assert!(hub_tls.validate().is_err());

        // Hub leafnodes.tls requires an enabled listener when remotes are set.
        let orphan_hub_tls: Config = serde_json::from_str(
            r#"{"leafnodes":{"tls":{"cert":"h.pem","key":"h.key"},"remotes":[{"url":"127.0.0.1:7422"}]}}"#,
        )
        .unwrap();
        assert!(orphan_hub_tls.validate().is_err());

        // Remote leafnodes.remotes[].tls validation rules.
        let mut remote_tls = LeafRemoteTlsConfig::default();
        assert!(!remote_tls.insecure && !remote_tls.handshake_first);
        assert!(remote_tls.validate().is_err());
        remote_tls.ca = Some("ca.pem".into());
        assert!(remote_tls.validate().is_ok());
        remote_tls.cert = Some("c.pem".into());
        assert!(remote_tls.validate().is_err());
        remote_tls.key = Some("c.key".into());
        assert!(remote_tls.validate().is_ok());
        remote_tls.timeout_ms = Some(0);
        assert!(remote_tls.validate().is_err());
        remote_tls.timeout_ms = Some(500);
        remote_tls.ca = None;
        remote_tls.insecure = true;
        assert!(remote_tls.validate().is_ok());
        remote_tls.crl.push("r.crl".into());
        assert!(remote_tls.validate().is_err());

        // Unknown fields under leafnodes.tls and remotes[].tls are rejected.
        assert!(serde_json::from_str::<Config>(r#"{"leafnodes":{"tls":{"bogus":1}}}"#).is_err());
        assert!(
            serde_json::from_str::<Config>(
                r#"{"leafnodes":{"remotes":[{"url":"127.0.0.1:7422","tls":{"bogus":1}}]}}"#
            )
            .is_err()
        );

        // Reload permits leafnodes.tls and remotes[].tls changes while rejecting structural changes.
        let mut reloaded = expected.clone();
        reloaded
            .leafnodes
            .as_mut()
            .unwrap()
            .tls
            .as_mut()
            .unwrap()
            .cert = Some("rotated.pem".into());
        reloaded.leafnodes.as_mut().unwrap().remotes[0]
            .tls
            .as_mut()
            .unwrap()
            .ca = Some("new-ca.pem".into());
        assert!(reloaded.check_reload(&expected).is_ok());
        reloaded.leafnodes.as_mut().unwrap().port = Some(7423);
        assert!(reloaded.check_reload(&expected).is_err());
        let mut changed_remote = expected.clone();
        changed_remote.leafnodes.as_mut().unwrap().remotes[0].account = Some("other".into());
        assert!(changed_remote.check_reload(&expected).is_err());
    }
}
