//! Static authentication and immutable, account-local subject permissions.
use crate::config_format::Format;
use crate::error::{ServerError, ServerResult};
use crate::protocol::ConnectOptions;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::sync::Arc;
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
    #[serde(default)]
    users: Vec<FileUser>,
}
#[derive(Deserialize)]
#[cfg_attr(test, derive(Debug, PartialEq))]
#[serde(deny_unknown_fields)]
struct FileUser {
    user: String,
    password: String,
    #[serde(default = "global_account")]
    account: String,
    #[serde(default)]
    publish: Permission,
    #[serde(default)]
    subscribe: Permission,
}
fn global_account() -> String {
    "$G".into()
}

pub struct Identity {
    pub user: String,
    pub account: String,
    pub publish: Permission,
    pub subscribe: Arc<Permission>,
}
struct User {
    name: String,
    password: [u8; 32],
    identity: Arc<Identity>,
}
#[derive(Default)]
pub struct Security {
    token: Option<[u8; 32]>,
    users: Vec<User>,
}
fn digest(s: &str) -> [u8; 32] {
    Sha256::digest(s.as_bytes()).into()
}
fn failure() -> ServerError {
    ServerError::InvalidProtocol("Authorization Violation".into())
}
impl Security {
    pub fn from_bytes(bytes: &[u8], format: Format) -> ServerResult<Self> {
        let config: FileConfig = format
            .parse(bytes)
            .ok_or_else(|| ServerError::InvalidProtocol("Invalid security configuration".into()))?;
        Self::from_config(config)
    }
    fn from_config(config: FileConfig) -> ServerResult<Self> {
        if config.token.is_some() == !config.users.is_empty() {
            return Err(ServerError::InvalidProtocol(
                "Configure exactly one of token or users".into(),
            ));
        }
        let mut names = HashSet::new();
        let mut security = Self::default();
        if let Some(token) = config.token {
            if token.is_empty() {
                return Err(failure());
            }
            security.token = Some(digest(&token));
        }
        for user in config.users {
            if user.user.is_empty()
                || user.password.is_empty()
                || user.account.is_empty()
                || !names.insert(user.user.clone())
                || !user.publish.validate()
                || !user.subscribe.validate()
            {
                return Err(ServerError::InvalidProtocol(
                    "Invalid user or permission configuration".into(),
                ));
            }
            security.users.push(User {
                name: user.user.clone(),
                password: digest(&user.password),
                identity: Arc::new(Identity {
                    user: user.user,
                    account: user.account,
                    publish: user.publish,
                    subscribe: Arc::new(user.subscribe),
                }),
            });
        }
        Ok(security)
    }
    pub fn enabled(&self) -> bool {
        self.token.is_some() || !self.users.is_empty()
    }
    pub fn accounts(&self) -> impl Iterator<Item = &str> {
        self.users.iter().map(|u| u.identity.account.as_str())
    }
    pub fn authenticate(&self, options: &ConnectOptions) -> ServerResult<Option<Arc<Identity>>> {
        if !self.enabled() {
            return Ok(None);
        }
        if let Some(expected) = self.token {
            let supplied = digest(options.auth_token.as_deref().unwrap_or(""));
            return if bool::from(expected.ct_eq(&supplied)) {
                Ok(None)
            } else {
                Err(failure())
            };
        }
        let supplied = digest(options.pass.as_deref().unwrap_or(""));
        let user = self
            .users
            .iter()
            .find(|u| Some(u.name.as_str()) == options.user.as_deref());
        let expected = user.map_or([0; 32], |u| u.password);
        if bool::from(expected.ct_eq(&supplied))
            && let Some(user) = user
        {
            Ok(Some(user.identity.clone()))
        } else {
            Err(failure())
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
            assert!(Security::from_config(serde_json::from_str(json).unwrap()).is_err());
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
}
