//! Static authentication and immutable, account-local subject permissions.
use crate::config_format::Format;
use crate::error::{ServerError, ServerResult};
use crate::nkey;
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
    user: Option<String>,
    password: Option<String>,
    nkey: Option<String>,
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
    pub account: String,
    pub publish: Permission,
    pub subscribe: Arc<Permission>,
}
struct User {
    name: String,
    password: [u8; 32],
    identity: Arc<Identity>,
}
struct NkeyUser {
    nkey: String,
    public_key: [u8; 32],
    identity: Arc<Identity>,
}
#[derive(Default)]
pub struct Security {
    token: Option<[u8; 32]>,
    users: Vec<User>,
    nkeys: Vec<NkeyUser>,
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
        let mut nkeys = HashSet::new();
        let mut security = Self::default();
        if let Some(token) = config.token {
            if token.is_empty() {
                return Err(failure());
            }
            security.token = Some(digest(&token));
        }
        for user in config.users {
            if user.account.is_empty() || !user.publish.validate() || !user.subscribe.validate() {
                return Err(ServerError::InvalidProtocol(
                    "Invalid user or permission configuration".into(),
                ));
            }
            let identity = Arc::new(Identity {
                account: user.account,
                publish: user.publish,
                subscribe: Arc::new(user.subscribe),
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
                (Some(name), Some(password), None) => {
                    if name.is_empty() || password.is_empty() || !names.insert(name.clone()) {
                        return Err(ServerError::InvalidProtocol(
                            "Invalid user or permission configuration".into(),
                        ));
                    }
                    security.users.push(User {
                        name,
                        password: digest(&password),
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
        Ok(security)
    }
    pub fn enabled(&self) -> bool {
        self.token.is_some() || !self.users.is_empty() || !self.nkeys.is_empty()
    }
    pub fn nonce_required(&self) -> bool {
        !self.nkeys.is_empty()
    }
    pub fn accounts(&self) -> impl Iterator<Item = &str> {
        self.users
            .iter()
            .map(|u| u.identity.account.as_str())
            .chain(self.nkeys.iter().map(|u| u.identity.account.as_str()))
    }
    pub fn authenticate(
        &self,
        options: &ConnectOptions,
        nonce: Option<&str>,
    ) -> ServerResult<Option<Arc<Identity>>> {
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

    #[test]
    fn nkey_users_authenticate_with_nonce_signature_and_keep_account_and_permissions() {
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
            .authenticate(&good, Some(&nonce))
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
                    Some(&nonce)
                )
                .is_err()
        );
        assert!(security.authenticate(&good, Some("wrong-nonce")).is_err());
        assert!(security.authenticate(&good, None).is_err());

        // Password user in the same config still works.
        let pw_opts = ConnectOptions {
            user: Some("legacy".into()),
            pass: Some("pw".into()),
            ..Default::default()
        };
        assert_eq!(
            security
                .authenticate(&pw_opts, Some(&nonce))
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
}
