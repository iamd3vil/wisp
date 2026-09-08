//! Configuration snapshots: defaults < JSON file < environment. No env mutation.
use crate::error::{ServerError, ServerResult};
use crate::{heartbeat, outbound, resources, security::Security, transport::TlsSettings};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::Arc, time::Duration};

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
            serde_json::from_slice::<Self>(&std::fs::read(path)?)
                .map_err(|_| invalid("Invalid WISP_CONFIG JSON"))?
        } else {
            Self::default()
        };
        // Relative paths in a config file are resolved beside that file.
        if let Some(parent) = path.as_ref().and_then(|p| p.parent()) {
            for p in [
                &mut c.security_config,
                &mut c.tls_cert,
                &mut c.tls_key,
                &mut c.tls_client_ca,
            ]
            .into_iter()
            .flatten()
            {
                if p.is_relative() {
                    *p = parent.join(&*p);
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
        Ok(())
    }
    pub fn check_reload(&self, previous: &Self) -> ServerResult<()> {
        if self.host != previous.host
            || self.port != previous.port
            || self.monitor_addr != previous.monitor_addr
            || self.resources != previous.resources
            || self.dispatch_cache_capacity != previous.dispatch_cache_capacity
        {
            return Err(invalid(
                "Listener, resource and cache changes require a restart",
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
}
impl Runtime {
    pub fn load(config: Config) -> ServerResult<Self> {
        config.validate()?;
        let (security, security_hash) = if let Some(path) = &config.security_config {
            let bytes = std::fs::read(path)?;
            (
                Security::from_json(&bytes)?,
                Some(Sha256::digest(&bytes).into()),
            )
        } else {
            (Security::default(), None)
        };
        let tls = TlsSettings::load(
            config.tls_cert.as_deref(),
            config.tls_key.as_deref(),
            config.tls_client_ca.as_deref(),
            config.tls_timeout_ms,
        )?;
        Ok(Self {
            config,
            security: Arc::new(security),
            security_hash,
            tls,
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
    }
}
