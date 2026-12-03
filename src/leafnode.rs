//! Leaf node connections speaking the NATS leafnode protocol (`LS+`, `LS-`,
//! `LMSG`, `HMSG`).
//!
//! A server can accept incoming leafnode connections on a configured listener,
//! solicit outbound connections to remote hubs, or both. Every leaf connection
//! binds to a single account on each side; interest propagates without echo
//! across local clients, cluster routes, and other leafnodes, and `$LDS.`
//! subscriptions detect routing loops.
use crate::cluster::Accounts;
use crate::command::{Origin, Publication, ServerCommand};
use crate::config::{
    LeafAuthorizationConfig, LeafNodesConfig, LeafRemoteConfig, ParsedLeafUrl, parse_leaf_url,
};
use crate::error::{ServerError, ServerResult};
use crate::handler::NatsServerHandler;
use crate::heartbeat::Heartbeat;
use crate::outbound::{self, CloseReason, Sender};
use crate::protocol::{self, ConnectOptions, ServerInfo};
use crate::security::Security;
use bytes::{Bytes, BytesMut};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncRead, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const INITIAL_RECONNECT_DELAY: Duration = Duration::from_millis(200);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(2);
const LOOP_RECONNECT_DELAY: Duration = Duration::from_secs(5);
const RECONNECT_JITTER_MS: u64 = 100;
const YIELD_EVERY: usize = 1024;

fn jitter_delay(base: Duration) -> Duration {
    use std::hash::{BuildHasher, Hasher};
    let random = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    base + Duration::from_millis(random % RECONNECT_JITTER_MS)
}

fn digest(s: &str) -> [u8; 32] {
    Sha256::digest(s.as_bytes()).into()
}

fn is_loop_error(message: &str) -> bool {
    message.to_ascii_lowercase().contains("loop detected")
}

#[derive(Clone, Copy)]
pub struct LeafSettings {
    pub limits: outbound::Limits,
    pub heartbeat: crate::heartbeat::Settings,
    pub write_batch_bytes: usize,
    pub max_control_line: usize,
    pub max_payload: usize,
    pub auth_timeout: Duration,
}

struct LeafAuthUser {
    name: String,
    password: [u8; 32],
    account: String,
}

enum LeafAuth {
    /// No `leafnodes.authorization` credentials configured; falls back to
    /// server-wide security when `explicit_account` is `None`.
    Open {
        explicit_account: Option<String>,
    },
    SingleUser {
        user: [u8; 32],
        password: [u8; 32],
        account: String,
    },
    Token {
        token: [u8; 32],
        account: String,
    },
    Users(Vec<LeafAuthUser>),
}

impl LeafAuth {
    fn from_config(config: Option<&LeafAuthorizationConfig>) -> Self {
        let Some(cfg) = config else {
            return Self::Open {
                explicit_account: None,
            };
        };
        let default_account = cfg.account.clone().unwrap_or_else(|| "$G".into());
        if !cfg.users.is_empty() {
            let users = cfg
                .users
                .iter()
                .map(|u| LeafAuthUser {
                    name: u.user.clone(),
                    password: digest(&u.password),
                    account: u.account.clone(),
                })
                .collect();
            return Self::Users(users);
        }
        if let (Some(user), Some(password)) = (&cfg.user, &cfg.password) {
            return Self::SingleUser {
                user: digest(user),
                password: digest(password),
                account: default_account,
            };
        }
        if let Some(token) = &cfg.token {
            return Self::Token {
                token: digest(token),
                account: default_account,
            };
        }
        Self::Open {
            explicit_account: cfg.account.clone(),
        }
    }

    fn requires_auth(&self, fallback: &Security) -> bool {
        match self {
            Self::Open {
                explicit_account: Some(_),
            } => false,
            Self::Open {
                explicit_account: None,
            } => fallback.enabled(),
            Self::SingleUser { .. } | Self::Token { .. } | Self::Users(_) => true,
        }
    }

    async fn authenticate(
        &self,
        options: &ConnectOptions,
        fallback: &Security,
    ) -> ServerResult<String> {
        let fail = || ServerError::InvalidProtocol("Authorization Violation".into());
        match self {
            Self::Open {
                explicit_account: Some(account),
            } => Ok(account.clone()),
            Self::Open {
                explicit_account: None,
            } => {
                if !fallback.enabled() {
                    return Ok("$G".into());
                }
                // Leaf connections carry no nonce and no TLS yet, so NKey and
                // certificate-mapped users cannot authenticate here.
                let identity = fallback.authenticate(options, None, None).await?;
                Ok(identity.map_or_else(|| "$G".into(), |id| id.account.clone()))
            }
            Self::SingleUser {
                user,
                password,
                account,
            } => {
                let supplied_user = digest(options.user.as_deref().unwrap_or(""));
                let supplied_pass = digest(options.pass.as_deref().unwrap_or(""));
                if bool::from(user.ct_eq(&supplied_user) & password.ct_eq(&supplied_pass)) {
                    Ok(account.clone())
                } else {
                    Err(fail())
                }
            }
            Self::Token { token, account } => {
                let supplied = digest(options.auth_token.as_deref().unwrap_or(""));
                if bool::from(token.ct_eq(&supplied)) {
                    Ok(account.clone())
                } else {
                    Err(fail())
                }
            }
            Self::Users(users) => {
                let supplied = digest(options.pass.as_deref().unwrap_or(""));
                let matched = users
                    .iter()
                    .find(|u| Some(u.name.as_str()) == options.user.as_deref());
                let expected = matched.map_or([0; 32], |u| u.password);
                if bool::from(expected.ct_eq(&supplied))
                    && let Some(user) = matched
                {
                    Ok(user.account.clone())
                } else {
                    Err(fail())
                }
            }
        }
    }
}

pub struct LeafNodes {
    pub config: LeafNodesConfig,
    pub server_id: String,
    pub server_name: String,
    pub version: String,
    pub cluster_name: Option<String>,
    base_info: ServerInfo,
    auth: LeafAuth,
    security: RwLock<Arc<Security>>,
    next_connection: AtomicU64,
    resources: Arc<crate::resources::Resources>,
}

impl LeafNodes {
    pub fn new(
        config: LeafNodesConfig,
        server_info: &ServerInfo,
        security: Arc<Security>,
        resources: Arc<crate::resources::Resources>,
    ) -> Arc<Self> {
        let auth = LeafAuth::from_config(config.authorization.as_ref());
        Arc::new(Self {
            server_id: server_info.server_id.clone(),
            server_name: server_info.server_name.clone(),
            version: server_info.version.clone(),
            cluster_name: server_info.cluster.clone(),
            base_info: server_info.clone(),
            auth,
            security: RwLock::new(security),
            config,
            next_connection: AtomicU64::new(1),
            resources,
        })
    }

    pub fn update_security(&self, security: Arc<Security>) {
        *self.security.write().unwrap() = security;
    }

    fn current_security(&self) -> Arc<Security> {
        self.security.read().unwrap().clone()
    }

    fn auth_required(&self) -> bool {
        self.auth.requires_auth(&self.current_security())
    }

    fn accept_info_frame(&self, connection: u64, bound_port: u16) -> ServerResult<Bytes> {
        let advertised = self.config.advertised_leaf(bound_port);
        let mut info = self.base_info.clone();
        info.host = self.config.listen_host().to_owned();
        info.port = bound_port;
        info.proto = 2;
        info.headers = true;
        // nats-server requires both a non-zero client_id and a non-empty
        // leafnode_urls list in the hub's INFO; without either it rejects the
        // connection with "attempted to connect to wrong port".
        info.client_id = Some(connection);
        info.ip = Some(advertised.clone());
        info.leafnode_urls = Some(vec![advertised]);
        info.connect_urls = None;
        info.ws_connect_urls = None;
        info.auth_required = Some(self.auth_required());
        info.tls_required = None;
        info.tls_verify = None;
        info.dialer_tiebreak = None;
        info.compression = None;
        info.info_on_connect = None;
        Ok(Bytes::from(info.to_wire_string()?))
    }

    fn connect_frame(
        &self,
        remote: &LeafRemoteConfig,
        url: &ParsedLeafUrl,
        local_account: &str,
    ) -> Bytes {
        // Standalone Wisp servers share the default server_name "Wisp", so use
        // server_id as the origin cluster name when clustering is not enabled.
        let origin_cluster = self
            .cluster_name
            .as_deref()
            .unwrap_or(self.server_id.as_str());
        let mut options = serde_json::json!({
            "version": self.version,
            "server_id": self.server_id,
            "name": self.server_name,
            "cluster": origin_cluster,
            "headers": true,
            "protocol": 2,
            "remote_account": local_account,
        });
        if let (Some(user), Some(pass)) = (&remote.user, &remote.password) {
            options["user"] = user.as_str().into();
            options["pass"] = pass.as_str().into();
        } else if let Some(token) = &remote.token {
            options["auth_token"] = token.as_str().into();
        } else if let (Some(user), Some(pass)) = (&url.user, &url.password) {
            options["user"] = user.as_str().into();
            options["pass"] = pass.as_str().into();
        } else if let Some(token) = &url.token {
            options["auth_token"] = token.as_str().into();
        }
        Bytes::from(format!("CONNECT {options}\r\n"))
    }
}

/// Accept incoming leafnode connections and dial configured remote hubs until
/// `shutdown` flips.
pub async fn run<H: NatsServerHandler + Clone>(
    leafnodes: Arc<LeafNodes>,
    accounts: Arc<Accounts<H>>,
    listener: Option<TcpListener>,
    settings: LeafSettings,
    shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut tasks = tokio::task::JoinSet::new();
    for remote in leafnodes.config.remotes.clone() {
        tasks.spawn(dial_remote(
            leafnodes.clone(),
            accounts.clone(),
            remote,
            settings,
            shutdown.clone(),
        ));
    }
    let bound_port = listener
        .as_ref()
        .and_then(|l| l.local_addr().ok())
        .map_or(leafnodes.config.listen_port(), |a| a.port());
    let mut shutdown_rx = shutdown.clone();
    if let Some(listener) = listener {
        loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => break,
                _ = tasks.join_next(), if !tasks.is_empty() => {}
                accepted = listener.accept() => match accepted {
                    Ok((stream, addr)) => {
                        debug!(%addr, "Accepted leafnode connection");
                        let (leafnodes, accounts, shutdown) =
                            (leafnodes.clone(), accounts.clone(), shutdown.clone());
                        tasks.spawn(async move {
                            if stream.set_nodelay(true).is_err() {
                                return;
                            }
                            let (read_half, write_half) = stream.into_split();
                            let _ = run_leaf(
                                leafnodes,
                                accounts,
                                read_half,
                                write_half,
                                Mode::Accept { bound_port },
                                settings,
                                shutdown,
                            )
                            .await;
                        });
                    }
                    Err(e) => warn!(error=%e, "Failed to accept leafnode connection"),
                },
            }
        }
    } else {
        loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => break,
                _ = tasks.join_next(), if !tasks.is_empty() => {}
            }
        }
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

struct RemoteUrlPool {
    urls: Mutex<Vec<ParsedLeafUrl>>,
    fallback_user: Option<String>,
    fallback_pass: Option<String>,
    fallback_token: Option<String>,
}

impl RemoteUrlPool {
    fn new(remote: &LeafRemoteConfig) -> Self {
        let parsed: Vec<ParsedLeafUrl> = remote
            .all_urls()
            .into_iter()
            .filter_map(parse_leaf_url)
            .collect();
        let fallback_user = remote
            .user
            .clone()
            .or_else(|| parsed.iter().find_map(|u| u.user.clone()));
        let fallback_pass = remote
            .password
            .clone()
            .or_else(|| parsed.iter().find_map(|u| u.password.clone()));
        let fallback_token = remote
            .token
            .clone()
            .or_else(|| parsed.iter().find_map(|u| u.token.clone()));
        Self {
            urls: Mutex::new(parsed),
            fallback_user,
            fallback_pass,
            fallback_token,
        }
    }

    fn get(&self, index: usize) -> Option<(ParsedLeafUrl, usize)> {
        let urls = self.urls.lock().unwrap();
        if urls.is_empty() {
            return None;
        }
        let next = (index + 1) % urls.len();
        Some((urls[index % urls.len()].clone(), next))
    }

    fn merge_discovered(&self, advertised: &[String]) {
        let mut urls = self.urls.lock().unwrap();
        for raw in advertised {
            let Some(mut parsed) = parse_leaf_url(raw) else {
                continue;
            };
            if parsed.user.is_none() && parsed.token.is_none() {
                parsed.user = self.fallback_user.clone();
                parsed.password = self.fallback_pass.clone();
                parsed.token = self.fallback_token.clone();
            }
            let hp = parsed.host_port();
            if !urls.iter().any(|u| u.host_port() == hp) {
                urls.push(parsed);
            }
        }
    }
}

async fn dial_remote<H: NatsServerHandler + Clone>(
    leafnodes: Arc<LeafNodes>,
    accounts: Arc<Accounts<H>>,
    remote: LeafRemoteConfig,
    settings: LeafSettings,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let pool = Arc::new(RemoteUrlPool::new(&remote));
    let mut index = 0usize;
    let mut backoff = INITIAL_RECONNECT_DELAY;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let Some((url, next_index)) = pool.get(index) else {
            break;
        };
        index = next_index;
        let addr = (url.host.as_str(), url.port);
        let connected = tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            res = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)) => res,
        };
        let mut sleep_delay = backoff;
        match connected {
            Ok(Ok(stream)) => {
                if stream.set_nodelay(true).is_ok() {
                    let (read_half, write_half) = stream.into_split();
                    let outcome = run_leaf(
                        leafnodes.clone(),
                        accounts.clone(),
                        read_half,
                        write_half,
                        Mode::Solicit(Box::new(SolicitMode {
                            remote: remote.clone(),
                            url: url.clone(),
                            pool: pool.clone(),
                        })),
                        settings,
                        shutdown.clone(),
                    )
                    .await;
                    match outcome {
                        Outcome::SelfLeaf | Outcome::Shutdown => break,
                        Outcome::Established => {
                            backoff = INITIAL_RECONNECT_DELAY;
                            sleep_delay = INITIAL_RECONNECT_DELAY;
                        }
                        Outcome::LoopDetected => {
                            backoff = MAX_RECONNECT_DELAY;
                            sleep_delay = LOOP_RECONNECT_DELAY;
                        }
                        Outcome::Failed => {
                            backoff = (backoff * 2).min(MAX_RECONNECT_DELAY);
                        }
                    }
                }
            }
            Ok(Err(e)) => {
                debug!(target = %url.host_port(), error=%e, "Leafnode remote dial failed");
                backoff = (backoff * 2).min(MAX_RECONNECT_DELAY);
            }
            Err(_) => {
                debug!(target = %url.host_port(), "Leafnode remote dial timed out");
                backoff = (backoff * 2).min(MAX_RECONNECT_DELAY);
            }
        }
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = tokio::time::sleep(jitter_delay(sleep_delay)) => {}
        }
    }
}

struct SolicitMode {
    remote: LeafRemoteConfig,
    url: ParsedLeafUrl,
    pool: Arc<RemoteUrlPool>,
}

enum Mode {
    Accept { bound_port: u16 },
    Solicit(Box<SolicitMode>),
}

enum Outcome {
    Established,
    Failed,
    LoopDetected,
    SelfLeaf,
    Shutdown,
}

/// Drive one leafnode connection over generic async read/write halves so a
/// future leaf TLS wrapper can plug in without changing session logic.
async fn run_leaf<R, W, H>(
    leafnodes: Arc<LeafNodes>,
    accounts: Arc<Accounts<H>>,
    reader: R,
    writer: W,
    mode: Mode,
    settings: LeafSettings,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Outcome
where
    R: AsyncRead + Unpin,
    W: AsyncWriteExt + Unpin + Send + 'static,
    H: NatsServerHandler + Clone,
{
    let connection = leafnodes.next_connection.fetch_add(1, Ordering::Relaxed);
    let (sender, mut receiver) = outbound::instrumented_channel(
        u64::MAX / 2 - connection,
        settings.limits,
        leafnodes.resources.pending.clone(),
        leafnodes.resources.metrics.clone(),
    );
    let mut writer_task = tokio::spawn(async move {
        if let Err(e) =
            crate::server::write_commands(writer, &mut receiver, settings.write_batch_bytes).await
        {
            debug!(error=%e, "Leafnode writer stopped");
        }
    });
    let heartbeat = Heartbeat::default();
    let mut session = Session {
        leafnodes: leafnodes.clone(),
        accounts,
        sender: sender.clone(),
        mode,
        settings,
        connection,
        reader,
        buffer: BytesMut::with_capacity(64 * 1024),
        handler: None,
        account_name: None,
        origin_cluster: None,
        remote_id: None,
        registered: false,
        received_messages: 0,
        heartbeat: &heartbeat,
        leaf_id: crate::server::generate_client_id(),
    };
    let mut interrupted = false;
    let result = tokio::select! {
        biased;
        _ = shutdown.changed() => { interrupted = true; Ok(()) }
        result = session.process() => result,
        _ = &mut writer_task => Err(ServerError::ClientDisconnected),
        _ = sender.closed() => Err(ServerError::ClientDisconnected),
        result = heartbeat.run(settings.heartbeat, &sender) => result,
    };
    let outcome = match &result {
        Err(ServerError::InvalidProtocol(msg)) if msg == "Leafnode to self" => Outcome::SelfLeaf,
        Err(ServerError::InvalidProtocol(msg)) if is_loop_error(msg) => Outcome::LoopDetected,
        _ if interrupted => Outcome::Shutdown,
        _ if session.registered => Outcome::Established,
        _ => Outcome::Failed,
    };
    if let Err(e) = &result
        && !matches!(e, ServerError::ClientDisconnected | ServerError::Io(_))
    {
        if matches!(
            e.wire_message(),
            "Authorization Violation" | "Authentication Timeout"
        ) {
            leafnodes
                .resources
                .metrics
                .auth_errors
                .fetch_add(1, Ordering::Relaxed);
        }
        session.flush();
        let _ = sender.try_send(ServerCommand::SendImmediate(protocol::format_err(
            e.wire_message(),
        )));
        let _ = tokio::time::timeout(Duration::from_millis(100), sender.drained()).await;
    }
    match &result {
        Ok(()) => {}
        Err(ServerError::ClientDisconnected) | Err(ServerError::Io(_)) => {
            debug!(connection, "Leafnode closed")
        }
        Err(e) => {
            warn!(connection, remote = ?session.remote_id, error=%e, "Leafnode connection error")
        }
    }
    session.close();
    sender.close(CloseReason::Disconnected);
    writer_task.abort();
    outcome
}

enum DeferredInterest {
    Add {
        subject: String,
        queue: Option<String>,
        weight: u32,
    },
    Remove {
        subject: String,
        queue: Option<String>,
    },
}

struct Session<'a, R: AsyncRead + Unpin, H: NatsServerHandler + Clone> {
    leafnodes: Arc<LeafNodes>,
    accounts: Arc<Accounts<H>>,
    sender: Sender,
    mode: Mode,
    settings: LeafSettings,
    connection: u64,
    reader: R,
    buffer: BytesMut,
    /// Connection-local handler clone for the single account bound to this leaf.
    handler: Option<H>,
    account_name: Option<String>,
    origin_cluster: Option<Arc<str>>,
    remote_id: Option<String>,
    registered: bool,
    received_messages: u64,
    heartbeat: &'a Heartbeat,
    leaf_id: u64,
}

impl<R: AsyncRead + Unpin, H: NatsServerHandler + Clone> Session<'_, R, H> {
    fn flush(&mut self) {
        if let Some(handler) = &self.handler {
            handler.flush();
        }
        if self.received_messages != 0 {
            self.leafnodes
                .resources
                .metrics
                .leafnode_messages
                .fetch_add(self.received_messages, Ordering::Relaxed);
            self.received_messages = 0;
        }
    }

    fn close(&mut self) {
        self.flush();
        if self.registered {
            self.registered = false;
            self.leafnodes
                .resources
                .metrics
                .leafnodes
                .fetch_sub(1, Ordering::Relaxed);
            if let Some(handler) = self.handler.take() {
                handler.disconnect(self.leaf_id);
            }
            info!(
                remote = ?self.remote_id,
                account = ?self.account_name,
                connection = self.connection,
                "Leafnode disconnected"
            );
        }
    }

    fn send(&self, frame: Bytes) -> ServerResult<()> {
        self.sender
            .try_send(ServerCommand::Send(frame))
            .map_err(|_| ServerError::ClientDisconnected)
    }

    fn send_immediate(&self, frame: Bytes) -> ServerResult<()> {
        self.sender
            .try_send(ServerCommand::SendImmediate(frame))
            .map_err(|_| ServerError::ClientDisconnected)
    }

    async fn read_line(&mut self) -> ServerResult<Bytes> {
        let handler = &self.handler;
        let metrics = &self.leafnodes.resources.metrics;
        let received = &mut self.received_messages;
        crate::transport::read_line(
            &mut self.reader,
            &mut self.buffer,
            self.settings.max_control_line,
            || {
                if let Some(handler) = handler {
                    handler.flush();
                }
                if *received != 0 {
                    metrics
                        .leafnode_messages
                        .fetch_add(*received, Ordering::Relaxed);
                    *received = 0;
                }
            },
        )
        .await
    }

    async fn process(&mut self) -> ServerResult<()> {
        let solicited = matches!(self.mode, Mode::Solicit(_));
        if solicited {
            self.handshake_solicited().await?;
        } else {
            self.handshake_accepted().await?;
        }
        self.command_loop().await
    }

    async fn handshake_accepted(&mut self) -> ServerResult<()> {
        let bound_port = match self.mode {
            Mode::Accept { bound_port } => bound_port,
            Mode::Solicit(_) => unreachable!(),
        };
        let info_frame = self
            .leafnodes
            .accept_info_frame(self.connection, bound_port)?;
        self.send_immediate(info_frame)?;

        let auth_timeout = self
            .leafnodes
            .config
            .authorization
            .as_ref()
            .and_then(|a| a.timeout_ms)
            .map(Duration::from_millis)
            .unwrap_or(self.settings.auth_timeout);
        let timeout = if self.leafnodes.auth_required() {
            auth_timeout
        } else {
            CONNECT_TIMEOUT
        };

        let options = tokio::time::timeout(timeout, async {
            loop {
                let line = self.read_line().await?;
                let line = line.strip_suffix(b"\n").unwrap_or(&line);
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                let (command, args) = protocol::parse_command_line_bytes(line)?;
                let args = std::str::from_utf8(args)
                    .map_err(|_| ServerError::InvalidProtocol("Invalid UTF-8 arguments".into()))?;
                if command.eq_ignore_ascii_case(b"CONNECT") {
                    return protocol::parse_connect_args(args);
                }
                if command.eq_ignore_ascii_case(b"PING") {
                    self.send_immediate(Bytes::from_static(b"PONG\r\n"))?;
                    continue;
                }
                if command.eq_ignore_ascii_case(b"PONG") {
                    self.heartbeat.pong();
                    continue;
                }
                return Err(ServerError::InvalidProtocol(
                    if self.leafnodes.auth_required() {
                        "Authorization Violation".into()
                    } else {
                        "Protocol Violation: expected CONNECT".into()
                    },
                ));
            }
        })
        .await
        .map_err(|_| ServerError::InvalidProtocol("Authentication Timeout".into()))??;

        if options.tls_required {
            return Err(ServerError::InvalidProtocol("TLS Required".into()));
        }
        if options.server_id.as_deref() == Some(self.leafnodes.server_id.as_str()) {
            return Err(ServerError::InvalidProtocol("Leafnode to self".into()));
        }
        if let (Some(ours), Some(theirs)) = (
            self.leafnodes.cluster_name.as_deref(),
            options.cluster.as_deref(),
        ) && ours == theirs
        {
            return Err(ServerError::InvalidProtocol(
                "Loop detected: leafnode shares cluster name".into(),
            ));
        }

        let security = self.leafnodes.current_security();
        let account = self
            .leafnodes
            .auth
            .authenticate(&options, &security)
            .await?;
        let Some(shared) = self.accounts.get(&account) else {
            return Err(ServerError::InvalidProtocol(
                "Authorization Violation".into(),
            ));
        };
        let origin_cluster: Option<Arc<str>> = options
            .cluster
            .or_else(|| options.server_id.clone())
            .map(Arc::from);
        let remote_id = options
            .server_id
            .or(options.name)
            .unwrap_or_else(|| format!("leaf-{}", self.connection));

        let local_handler = (*shared).clone();
        local_handler.leaf_register(self.leaf_id, origin_cluster.clone(), &self.sender);
        self.handler = Some(local_handler);
        self.account_name = Some(account.clone());
        self.origin_cluster = origin_cluster;
        self.remote_id = Some(remote_id.clone());
        self.registered = true;
        self.leafnodes
            .resources
            .metrics
            .leafnodes
            .fetch_add(1, Ordering::Relaxed);
        info!(
            remote = remote_id,
            account,
            solicited = false,
            connection = self.connection,
            "Leafnode established"
        );
        Ok(())
    }

    async fn handshake_solicited(&mut self) -> ServerResult<()> {
        let (remote, url, pool) = match &self.mode {
            Mode::Solicit(s) => (s.remote.clone(), s.url.clone(), s.pool.clone()),
            Mode::Accept { .. } => unreachable!(),
        };
        // 1. Read the hub's initial INFO line.
        let info = tokio::time::timeout(CONNECT_TIMEOUT, async {
            let line = self.read_line().await?;
            let line = line.strip_suffix(b"\n").unwrap_or(&line);
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            let (command, args) = protocol::parse_command_line_bytes(line)?;
            if !command.eq_ignore_ascii_case(b"INFO") {
                return Err(ServerError::InvalidProtocol(
                    "Expected INFO from leafnode hub".into(),
                ));
            }
            let args = std::str::from_utf8(args)
                .map_err(|_| ServerError::InvalidProtocol("Invalid UTF-8 leafnode INFO".into()))?;
            serde_json::from_str::<ServerInfo>(args)
                .map_err(|_| ServerError::InvalidProtocol("Invalid leafnode INFO".into()))
        })
        .await
        .map_err(|_| ServerError::InvalidProtocol("Leafnode INFO timeout".into()))??;

        if info.server_id == self.leafnodes.server_id {
            return Err(ServerError::InvalidProtocol("Leafnode to self".into()));
        }
        if let (Some(ours), Some(theirs)) = (
            self.leafnodes.cluster_name.as_deref(),
            info.cluster.as_deref(),
        ) && ours == theirs
        {
            return Err(ServerError::InvalidProtocol(
                "Loop detected: remote hub shares cluster name".into(),
            ));
        }
        if info.tls_required == Some(true) {
            return Err(ServerError::InvalidProtocol(
                "Remote hub requires TLS; leafnode TLS is not supported".into(),
            ));
        }
        if let Some(urls) = &info.leafnode_urls {
            pool.merge_discovered(urls);
        }

        let local_account = remote.local_account().to_owned();
        let Some(shared) = self.accounts.get(&local_account) else {
            return Err(ServerError::InvalidProtocol(format!(
                "Unknown local account '{local_account}' for leafnode remote"
            )));
        };

        // 2. Send CONNECT followed by PING to confirm acceptance before
        // registering interest or marking the link established.
        let connect = self.leafnodes.connect_frame(&remote, &url, &local_account);
        self.send(connect)?;
        self.send_immediate(Bytes::from_static(b"PING\r\n"))?;

        // 3. Wait for PONG, buffering any LS+/LS- the hub sends ahead of it.
        let mut deferred = Vec::new();
        tokio::time::timeout(CONNECT_TIMEOUT, async {
            loop {
                let line = self.read_line().await?;
                let line = line.strip_suffix(b"\n").unwrap_or(&line);
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                let (command, args) = protocol::parse_command_line_bytes(line)?;
                let args = std::str::from_utf8(args)
                    .map_err(|_| ServerError::InvalidProtocol("Invalid UTF-8 arguments".into()))?;
                if command.eq_ignore_ascii_case(b"PONG") {
                    return Ok(());
                }
                if command.eq_ignore_ascii_case(b"PING") {
                    self.send_immediate(Bytes::from_static(b"PONG\r\n"))?;
                    continue;
                }
                if command.eq_ignore_ascii_case(b"INFO") {
                    let updated: ServerInfo = serde_json::from_str(args).map_err(|_| {
                        ServerError::InvalidProtocol("Invalid leafnode INFO".into())
                    })?;
                    if let Some(urls) = &updated.leafnode_urls {
                        pool.merge_discovered(urls);
                    }
                    continue;
                }
                if command.eq_ignore_ascii_case(b"LS+") {
                    let (subject, queue, weight) = protocol::parse_ls_plus_args(args)?;
                    deferred.push(DeferredInterest::Add {
                        subject: subject.to_owned(),
                        queue: queue.map(str::to_owned),
                        weight,
                    });
                    continue;
                }
                if command.eq_ignore_ascii_case(b"LS-") {
                    let (subject, queue) = protocol::parse_ls_minus_args(args)?;
                    deferred.push(DeferredInterest::Remove {
                        subject: subject.to_owned(),
                        queue: queue.map(str::to_owned),
                    });
                    continue;
                }
                if command.eq_ignore_ascii_case(b"-ERR") {
                    let message = args.trim().trim_matches('\'');
                    return Err(ServerError::InvalidProtocol(message.to_owned()));
                }
                if command.eq_ignore_ascii_case(b"+OK") {
                    continue;
                }
                return Err(ServerError::InvalidCommand(format!(
                    "Unexpected command during leafnode handshake: {}",
                    String::from_utf8_lossy(command)
                )));
            }
        })
        .await
        .map_err(|_| ServerError::InvalidProtocol("Leafnode handshake timeout".into()))??;

        let origin_cluster: Arc<str> = info
            .cluster
            .unwrap_or_else(|| info.server_id.clone())
            .into();
        let local_handler = (*shared).clone();
        local_handler.leaf_register(self.leaf_id, Some(origin_cluster.clone()), &self.sender);
        self.handler = Some(local_handler);
        self.account_name = Some(local_account.clone());
        self.origin_cluster = Some(origin_cluster);
        self.remote_id = Some(info.server_id.clone());
        self.registered = true;
        self.leafnodes
            .resources
            .metrics
            .leafnodes
            .fetch_add(1, Ordering::Relaxed);

        for item in deferred {
            let handler = self.handler.as_ref().expect("registered");
            match item {
                DeferredInterest::Add {
                    subject,
                    queue,
                    weight,
                } => {
                    if weight == 0 {
                        handler.leaf_unsubscribe(self.leaf_id, &subject, queue.as_deref());
                    } else {
                        handler.leaf_subscribe(
                            self.leaf_id,
                            &subject,
                            queue.as_deref(),
                            weight,
                            &self.sender,
                        )?;
                    }
                }
                DeferredInterest::Remove { subject, queue } => {
                    handler.leaf_unsubscribe(self.leaf_id, &subject, queue.as_deref());
                }
            }
        }

        info!(
            remote = info.server_id,
            remote_name = info.server_name,
            account = local_account,
            target = %url.host_port(),
            solicited = true,
            connection = self.connection,
            "Leafnode established"
        );
        Ok(())
    }

    async fn command_loop(&mut self) -> ServerResult<()> {
        let mut processed = 0usize;
        loop {
            processed += 1;
            if processed == YIELD_EVERY {
                processed = 0;
                self.flush();
                tokio::task::yield_now().await;
            }
            let line = self.read_line().await?;
            let line = line.strip_suffix(b"\n").unwrap_or(&line);
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            let (command, args) = protocol::parse_command_line_bytes(line)?;
            let args = std::str::from_utf8(args)
                .map_err(|_| ServerError::InvalidProtocol("Invalid UTF-8 arguments".into()))?;

            let has_headers = command.eq_ignore_ascii_case(b"HMSG");
            if has_headers || command.eq_ignore_ascii_case(b"LMSG") {
                self.leaf_message(args, has_headers).await?;
            } else if command.eq_ignore_ascii_case(b"LS+") {
                self.flush();
                let (subject, queue, weight) = protocol::parse_ls_plus_args(args)?;
                let handler = self.handler.as_ref().expect("registered");
                if weight == 0 {
                    handler.leaf_unsubscribe(self.leaf_id, subject, queue);
                } else {
                    handler.leaf_subscribe(self.leaf_id, subject, queue, weight, &self.sender)?;
                }
            } else if command.eq_ignore_ascii_case(b"LS-") {
                self.flush();
                let (subject, queue) = protocol::parse_ls_minus_args(args)?;
                let handler = self.handler.as_ref().expect("registered");
                handler.leaf_unsubscribe(self.leaf_id, subject, queue);
            } else if command.eq_ignore_ascii_case(b"INFO") {
                self.flush();
                let info: ServerInfo = serde_json::from_str(args)
                    .map_err(|_| ServerError::InvalidProtocol("Invalid leafnode INFO".into()))?;
                if let Mode::Solicit(s) = &self.mode
                    && let Some(urls) = &info.leafnode_urls
                {
                    s.pool.merge_discovered(urls);
                }
            } else if command.eq_ignore_ascii_case(b"PING") {
                self.flush();
                self.send_immediate(Bytes::from_static(b"PONG\r\n"))?;
            } else if command.eq_ignore_ascii_case(b"PONG") {
                self.heartbeat.pong();
            } else if command.eq_ignore_ascii_case(b"-ERR") {
                let message = args.trim().trim_matches('\'');
                if is_loop_error(message) {
                    warn!(
                        connection = self.connection,
                        message, "Leafnode peer reported a loop"
                    );
                    return Err(ServerError::InvalidProtocol(message.to_owned()));
                }
                warn!(
                    connection = self.connection,
                    message, "Leafnode peer reported an error"
                );
                return Err(ServerError::ClientDisconnected);
            } else if !command.eq_ignore_ascii_case(b"+OK") {
                return Err(ServerError::InvalidCommand(format!(
                    "Unknown leafnode command: {}",
                    String::from_utf8_lossy(command)
                )));
            }
        }
    }

    async fn leaf_message(&mut self, args: &str, headers: bool) -> ServerResult<()> {
        let parsed = protocol::parse_lmsg_args(args, headers)?;
        if parsed.size > self.settings.max_payload {
            return Err(ServerError::InvalidProtocol(
                "Maximum Payload Violation".into(),
            ));
        }
        let body =
            crate::transport::read_payload(&mut self.reader, &mut self.buffer, parsed.size).await?;
        if let Some(n) = parsed.header_len {
            protocol::validate_headers(&body[..n])?;
        }
        self.received_messages += 1;
        let handler = self.handler.as_ref().expect("registered");
        let publication = Publication {
            body,
            header_len: parsed.header_len,
            no_responders: false,
            origin: Origin::Leaf {
                queues: parsed
                    .queues
                    .iter()
                    .map(|q| Bytes::copy_from_slice(q.as_bytes()))
                    .collect(),
                cluster: self.origin_cluster.clone(),
            },
        };
        handler
            .handle_pub(
                self.leaf_id,
                parsed.subject,
                parsed.reply,
                publication,
                &self.sender,
            )
            .await
    }
}
