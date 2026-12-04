//! Full-mesh routes speaking the NATS route protocol (`RS+`, `RS-`, `RMSG`,
//! `HMSG`).
//!
//! Every server solicits its configured routes and accepts routes on the
//! cluster listener. Interest propagates as `RS+`/`RS-` per account; messages
//! travel exactly one hop as `RMSG`/`HMSG`, so the mesh must be complete.
//! Newly established routes are gossiped as `INFO` so peers dial each other.
use crate::command::{Publication, ServerCommand};
use crate::config::{ClusterConfig, route_host_port};
use crate::error::{ServerError, ServerResult};
use crate::handler::NatsServerHandler;
use crate::heartbeat::Heartbeat;
use crate::monitor_state::ConnStats;
use crate::outbound::{self, CloseReason, Sender};
use crate::protocol::{self, ConnectOptions, ServerInfo};
use crate::transport::RouteTls;
use ahash::{AHashMap, AHashSet};
use bytes::{Bytes, BytesMut};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime};
use subtle::ConstantTimeEq;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

const RECONNECT_DELAY: Duration = Duration::from_secs(1);
/// How long the losing connection of a mutual dial stays open after the
/// winner registers. Neither side closes it at once: the other side may not
/// have registered the winner yet and would see its route drop. Until then
/// the loser carries no interest, so nothing new is forwarded on it, but
/// what the peer already sent on it is still delivered.
const SUPERSEDED_GRACE: Duration = Duration::from_secs(2);
/// Upper bound of the random delay added to every redial, as nats-server
/// does, so two servers that lost a mutual dial do not collide again.
const RECONNECT_JITTER_MS: u64 = 100;

/// `RECONNECT_DELAY` plus up to `RECONNECT_JITTER_MS` of jitter.
fn reconnect_delay() -> Duration {
    use std::hash::{BuildHasher, Hasher};
    let random = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    RECONNECT_DELAY + Duration::from_millis(random % RECONNECT_JITTER_MS)
}
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Route commands or payload bytes processed between cooperative yields.
const YIELD_EVERY: usize = 1024;
const YIELD_BYTES: usize = 128 * 1024;
/// Discovered (gossiped) routes are retried this many times, then forgotten
/// until a peer gossips them again.
const IMPLICIT_ATTEMPTS: u32 = 3;

/// Encode interest for one subject: `RS-` when `count` is zero, otherwise
/// `RS+` with the queue weight for queue groups.
pub fn interest_frame(account: &str, subject: &str, queue: Option<&str>, count: usize) -> Bytes {
    let mut frame = String::with_capacity(12 + account.len() + subject.len());
    frame.push_str(if count > 0 { "RS+ " } else { "RS- " });
    frame.push_str(account);
    frame.push(' ');
    frame.push_str(subject);
    if let Some(queue) = queue {
        frame.push(' ');
        frame.push_str(queue);
        if count > 0 {
            frame.push(' ');
            frame.push_str(itoa::Buffer::new().format(count));
        }
    }
    frame.push_str("\r\n");
    Bytes::from(frame)
}

/// Account handlers a route delivers into. `$G` is the default handler unless
/// the security configuration names it explicitly.
pub struct Accounts<H> {
    default: Arc<H>,
    named: RwLock<Arc<HashMap<String, Arc<H>>>>,
}
impl<H> Accounts<H> {
    pub fn new(default: Arc<H>, named: Arc<HashMap<String, Arc<H>>>) -> Self {
        Self {
            default,
            named: RwLock::new(named),
        }
    }
    pub fn replace(&self, named: Arc<HashMap<String, Arc<H>>>) {
        *self.named.write().unwrap() = named;
    }
    pub fn get(&self, name: &str) -> Option<Arc<H>> {
        let named = self.named.read().unwrap();
        match named.get(name) {
            Some(handler) => Some(handler.clone()),
            None if name == "$G" => Some(self.default.clone()),
            None => None,
        }
    }
    pub fn all(&self) -> Vec<Arc<H>> {
        let named = self.named.read().unwrap();
        let mut all: Vec<Arc<H>> = named.values().cloned().collect();
        if !named.contains_key("$G") {
            all.push(self.default.clone());
        }
        all
    }
    pub fn entries(&self) -> Vec<(String, Arc<H>)> {
        let named = self.named.read().unwrap();
        let mut out: Vec<(String, Arc<H>)> =
            named.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        if !named.contains_key("$G") {
            out.push(("$G".to_owned(), self.default.clone()));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }
}

#[derive(Clone, Copy)]
pub struct RouteSettings {
    pub limits: outbound::Limits,
    pub heartbeat: crate::heartbeat::Settings,
    pub write_batch_bytes: usize,
    pub max_control_line: usize,
    pub max_payload: usize,
}

#[derive(Debug, Clone)]
pub struct RouteSnapshot {
    pub rid: u64,
    pub route_id: u64,
    pub remote_id: String,
    pub remote_name: Option<String>,
    pub did_solicit: bool,
    pub is_configured: bool,
    pub ip: String,
    pub port: u16,
    pub start: SystemTime,
    pub start_ns: u64,
    pub last_activity: SystemTime,
    pub last_activity_ns: u64,
    pub pending_size: usize,
    pub in_msgs: u64,
    pub out_msgs: u64,
    pub in_bytes: u64,
    pub out_bytes: u64,
}

struct RouteEntry {
    connection: u64,
    /// Pseudo client id under which this connection's remote interest is registered.
    route_id: u64,
    sender: Sender,
    url: String,
    client_urls: Vec<String>,
    remote_name: Option<String>,
    ip: String,
    port: u16,
    /// This server dialed the connection.
    solicited: bool,
    /// This server dialed a configured route URL (not discovered via gossip).
    is_configured: bool,
    start: SystemTime,
    start_ns: u64,
    stats: Arc<ConnStats>,
    /// The peer advertised `dialer_tiebreak`.
    tiebreak: bool,
    /// Set when a duplicate from the same peer replaced this connection.
    superseded: Arc<AtomicBool>,
}

pub struct Cluster {
    pub config: ClusterConfig,
    pub server_id: String,
    route_url: String,
    client_url: Option<String>,
    base_info: ServerInfo,
    info: RwLock<Bytes>,
    tls: RwLock<Option<RouteTls>>,
    revoke: tokio::sync::watch::Sender<u64>,
    auth: Option<([u8; 32], [u8; 32])>,
    routes: Mutex<AHashMap<String, RouteEntry>>,
    dialing: Mutex<AHashSet<String>>,
    next_connection: AtomicU64,
    resources: Arc<crate::resources::Resources>,
    /// Client URLs of the whole cluster, for `connect_urls` in client INFO.
    membership: tokio::sync::watch::Sender<Arc<Vec<String>>>,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster")
            .field("name", &self.config.name)
            .field("server_id", &self.server_id)
            .finish_non_exhaustive()
    }
}

fn digest(s: &str) -> [u8; 32] {
    Sha256::digest(s.as_bytes()).into()
}
fn normalize(url: &str) -> Option<String> {
    route_host_port(url).map(|(host, port)| format!("{host}:{port}"))
}
fn route_info_wire(base: &ServerInfo, tls: Option<&RouteTls>) -> ServerResult<Bytes> {
    let mut info = base.clone();
    info.tls_required = tls.map(|_| true);
    info.tls_verify = tls.map(|_| true);
    Ok(Bytes::from(info.to_wire_string()?))
}

impl Cluster {
    pub fn new(
        config: ClusterConfig,
        server_info: &ServerInfo,
        route_tls: Option<RouteTls>,
        resources: Arc<crate::resources::Resources>,
    ) -> ServerResult<Arc<Self>> {
        let route_url = format!("nats-route://{}/", config.advertised_route());
        let client_url = match &config.client_advertise {
            Some(url) => normalize(url),
            None if server_info
                .host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_unspecified()) =>
            {
                None
            }
            None => Some(format!("{}:{}", server_info.host, server_info.port)),
        };
        let auth = match (&config.user, &config.password) {
            (Some(user), Some(password)) => Some((digest(user), digest(password))),
            _ => None,
        };
        let mut base_info = server_info.clone();
        base_info.host = config.host.clone();
        base_info.port = config.port;
        base_info.cluster = Some(config.name.clone());
        base_info.ip = Some(route_url.clone());
        // In a route INFO, nats-server carries its client URLs in connect_urls.
        base_info.connect_urls = client_url.clone().map(|url| vec![url]);
        base_info.auth_required = Some(auth.is_some());
        base_info.tls_required = None;
        base_info.tls_verify = None;
        base_info.dialer_tiebreak = Some(true);
        let wire_info = route_info_wire(&base_info, route_tls.as_ref())?;
        let (membership, _) =
            tokio::sync::watch::channel(Arc::new(client_url.iter().cloned().collect::<Vec<_>>()));
        let (revoke, _) = tokio::sync::watch::channel(0u64);
        Ok(Arc::new(Self {
            server_id: server_info.server_id.clone(),
            base_info,
            info: RwLock::new(wire_info),
            tls: RwLock::new(route_tls),
            revoke,
            route_url,
            client_url,
            auth,
            config,
            routes: Mutex::new(AHashMap::new()),
            dialing: Mutex::new(AHashSet::new()),
            next_connection: AtomicU64::new(1),
            resources,
            membership,
        }))
    }

    pub fn reload_tls(&self, next: Option<RouteTls>) -> ServerResult<()> {
        let wire_info = route_info_wire(&self.base_info, next.as_ref())?;
        let revoke = {
            let mut current = self.tls.write().unwrap();
            let changed = RouteTls::policy_changed(current.as_ref(), next.as_ref());
            *current = next;
            changed
        };
        *self.info.write().unwrap() = wire_info;
        if revoke {
            self.revoke
                .send_modify(|generation| *generation = generation.wrapping_add(1));
        }
        Ok(())
    }

    fn tls(&self) -> Option<RouteTls> {
        self.tls.read().unwrap().clone()
    }

    fn info(&self) -> Bytes {
        self.info.read().unwrap().clone()
    }

    fn subscribe_revoke(&self) -> tokio::sync::watch::Receiver<u64> {
        self.revoke.subscribe()
    }

    /// Send a control frame to every established route.
    pub fn broadcast(&self, frame: Bytes) {
        for route in self.routes.lock().unwrap().values() {
            let _ = route.sender.try_send(ServerCommand::Send(frame.clone()));
        }
    }

    pub fn membership(&self) -> tokio::sync::watch::Receiver<Arc<Vec<String>>> {
        self.membership.subscribe()
    }

    pub fn connect_urls(&self) -> Vec<String> {
        self.membership.borrow().as_ref().clone()
    }

    pub fn route_snapshots(&self) -> Vec<RouteSnapshot> {
        let server_start = self.resources.metrics.start_time();
        let routes = self.routes.lock().unwrap();
        let mut out: Vec<RouteSnapshot> = routes
            .iter()
            .map(|(remote_id, r)| {
                let last_activity_ns = r
                    .stats
                    .last_activity_ns()
                    .max(r.sender.last_write_ns())
                    .max(r.start_ns);
                RouteSnapshot {
                    rid: r.connection,
                    route_id: r.route_id,
                    remote_id: remote_id.clone(),
                    remote_name: r.remote_name.clone(),
                    did_solicit: r.solicited,
                    is_configured: r.is_configured,
                    ip: r.ip.clone(),
                    port: r.port,
                    start: r.start,
                    start_ns: r.start_ns,
                    last_activity: server_start + Duration::from_nanos(last_activity_ns),
                    last_activity_ns,
                    pending_size: r.sender.pending_bytes(),
                    in_msgs: r.stats.in_msgs(),
                    out_msgs: r.sender.out_msgs(),
                    in_bytes: r.stats.in_bytes(),
                    out_bytes: r.sender.out_bytes(),
                }
            })
            .collect();
        out.sort_by_key(|r| r.rid);
        out
    }

    fn has_route(&self, server_id: &str) -> bool {
        self.routes.lock().unwrap().contains_key(server_id)
    }

    /// Register a route, settling duplicates for the same server ID, and
    /// return the connection it replaced, if any.
    ///
    /// When two servers dial each other at once, each may register its own
    /// connection first. Keeping the first registered on both sides, as
    /// nats-server's unpooled mode does, then rejects both connections, and
    /// the two redial in step. Between peers that advertise `dialer_tiebreak`
    /// both sides instead keep the connection dialed by the smaller server
    /// ID, replacing a registered connection if needed, so a mutual dial
    /// always leaves one route. With other peers the first registered
    /// connection wins and reconnect jitter breaks repeated collisions. A
    /// dialer whose connection lost waits for the survivor to close before
    /// dialing again.
    fn register(&self, server_id: &str, entry: RouteEntry) -> Result<Option<RouteEntry>, Rejected> {
        let mut routes = self.routes.lock().unwrap();
        let replaced = match routes.get(server_id) {
            None => None,
            Some(existing) if entry.tiebreak && existing.solicited != entry.solicited => {
                if !self.dialed_by_smaller(server_id, entry.solicited) {
                    return Err(Rejected::LostTiebreak);
                }
                routes.remove(server_id)
            }
            Some(_) => return Err(Rejected::Duplicate),
        };
        routes.insert(server_id.to_owned(), entry);
        if replaced.is_none() {
            self.resources
                .metrics
                .routes
                .fetch_add(1, Ordering::Relaxed);
        }
        self.publish_membership(&routes);
        Ok(replaced)
    }

    /// Whether a connection to `server_id` was dialed by the smaller server ID.
    fn dialed_by_smaller(&self, server_id: &str, solicited: bool) -> bool {
        if solicited {
            self.server_id.as_str() < server_id
        } else {
            server_id < self.server_id.as_str()
        }
    }

    fn unregister(&self, server_id: &str, connection: u64) {
        let mut routes = self.routes.lock().unwrap();
        if routes
            .get(server_id)
            .is_some_and(|r| r.connection == connection)
        {
            routes.remove(server_id);
            self.resources
                .metrics
                .routes
                .fetch_sub(1, Ordering::Relaxed);
            self.publish_membership(&routes);
        }
    }

    fn publish_membership(&self, routes: &AHashMap<String, RouteEntry>) {
        let mut urls: Vec<String> = self.client_url.iter().cloned().collect();
        for route in routes.values() {
            urls.extend(route.client_urls.iter().cloned());
        }
        urls.sort();
        urls.dedup();
        self.membership.send_if_modified(|current| {
            if **current == urls {
                false
            } else {
                *current = Arc::new(urls);
                true
            }
        });
    }

    fn gossip(&self, from: &str, frame: Bytes) {
        for (id, route) in self.routes.lock().unwrap().iter() {
            if id != from {
                let _ = route.sender.try_send(ServerCommand::Send(frame.clone()));
            }
        }
    }

    /// Claim a URL for dialing; false when this server or a dialer owns it.
    fn claim(&self, url: &str) -> bool {
        let Some(key) = normalize(url) else {
            return false;
        };
        if Some(&key) == normalize(&self.route_url).as_ref() {
            return false;
        }
        if self.has_route_to(&key) {
            return false;
        }
        self.dialing.lock().unwrap().insert(key)
    }

    /// Whether a registered route advertises the normalized address `key`.
    fn has_route_to(&self, key: &str) -> bool {
        self.routes
            .lock()
            .unwrap()
            .values()
            .any(|route| normalize(&route.url).as_deref() == Some(key))
    }
    fn release(&self, url: &str) {
        if let Some(key) = normalize(url) {
            self.dialing.lock().unwrap().remove(&key);
        }
    }

    fn authenticate(&self, options: &ConnectOptions) -> bool {
        let Some((user, password)) = &self.auth else {
            return true;
        };
        let supplied_user = digest(options.user.as_deref().unwrap_or(""));
        let supplied_pass = digest(options.pass.as_deref().unwrap_or(""));
        bool::from(user.ct_eq(&supplied_user) & password.ct_eq(&supplied_pass))
    }

    /// nats-server treats a route CONNECT carrying `lang` as a misdirected
    /// client and requires the cluster name; `name` is the server ID.
    fn connect_frame(&self, encrypted: bool) -> Bytes {
        let mut options = serde_json::json!({
            "verbose": false,
            "pedantic": false,
            "tls_required": encrypted,
            "echo": true,
            "headers": true,
            "name": self.server_id,
            "cluster": self.config.name,
        });
        if let (Some(user), Some(password)) = (&self.config.user, &self.config.password) {
            options["user"] = user.as_str().into();
            options["pass"] = password.as_str().into();
        }
        Bytes::from(format!("CONNECT {options}\r\n"))
    }
}

/// Accept routes and solicit configured ones until `shutdown` flips.
pub async fn run<H: NatsServerHandler + Clone>(
    cluster: Arc<Cluster>,
    accounts: Arc<Accounts<H>>,
    listener: TcpListener,
    settings: RouteSettings,
    shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut tasks = tokio::task::JoinSet::new();
    for url in cluster.config.routes.clone() {
        if cluster.claim(&url) {
            tasks.spawn(dial(
                cluster.clone(),
                accounts.clone(),
                url,
                false,
                settings,
                shutdown.clone(),
            ));
        }
    }
    let mut shutdown_rx = shutdown.clone();
    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            _ = tasks.join_next(), if !tasks.is_empty() => {}
            accepted = listener.accept() => match accepted {
                Ok((stream, addr)) => {
                    debug!(%addr, "Accepted route connection");
                    let (cluster, accounts, shutdown) = (cluster.clone(), accounts.clone(), shutdown.clone());
                    tasks.spawn(async move {
                        let _ = run_route(cluster, accounts, stream, None, false, settings, shutdown).await;
                    });
                }
                Err(e) => warn!(error=%e, "Failed to accept route connection"),
            },
        }
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

async fn dial<H: NatsServerHandler + Clone>(
    cluster: Arc<Cluster>,
    accounts: Arc<Accounts<H>>,
    url: String,
    implicit: bool,
    settings: RouteSettings,
    shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let Some((host, port)) = route_host_port(&url) else {
        return;
    };
    let key = normalize(&url);
    let mut attempts = 0u32;
    loop {
        // The peer may have dialed in while this loop waited to retry; a
        // second connection would only be settled as a duplicate. A
        // discovered route has served its purpose once the peer is reachable.
        while key.as_deref().is_some_and(|key| cluster.has_route_to(key)) && !*shutdown.borrow() {
            if implicit {
                cluster.release(&url);
                return;
            }
            tokio::time::sleep(reconnect_delay()).await;
            attempts = 0;
        }
        if *shutdown.borrow() {
            break;
        }
        attempts += 1;
        let connected =
            tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect((host, port))).await;
        match connected {
            Ok(Ok(stream)) => {
                let outcome = run_route(
                    cluster.clone(),
                    accounts.clone(),
                    stream,
                    Some(url.clone()),
                    !implicit,
                    settings,
                    shutdown.clone(),
                )
                .await;
                match outcome {
                    Outcome::SelfRoute | Outcome::Shutdown => break,
                    Outcome::Duplicate(remote) if implicit => {
                        debug!(url, remote, "Discovered route already established");
                        break;
                    }
                    Outcome::Duplicate(remote) => {
                        // The other direction won; redial only once it is gone.
                        while cluster.has_route(&remote) && !*shutdown.borrow() {
                            tokio::time::sleep(reconnect_delay()).await;
                        }
                        attempts = 0;
                    }
                    Outcome::Established => attempts = 0,
                    Outcome::Failed => {}
                }
            }
            Ok(Err(e)) => debug!(url, error=%e, "Route connection failed"),
            Err(_) => debug!(url, "Route connection timed out"),
        }
        if *shutdown.borrow() || (implicit && attempts >= IMPLICIT_ATTEMPTS) {
            break;
        }
        tokio::time::sleep(reconnect_delay()).await;
    }
    cluster.release(&url);
}

enum Rejected {
    /// First registered wins (peers without `dialer_tiebreak`, or a second
    /// connection in the same direction).
    Duplicate,
    /// The peer's connection won a mutual dial.
    LostTiebreak,
}

enum Outcome {
    /// The route registered and later closed; retry promptly.
    Established,
    /// Closed before registering.
    Failed,
    /// Another connection to this server id was registered first, or
    /// replaced this one after it registered.
    Duplicate(String),
    SelfRoute,
    Shutdown,
}

struct Registered {
    server_id: String,
    connection: u64,
}

/// Monitoring facts about a route connection, read from the TCP socket
/// before any TLS handshake wraps it.
struct RouteMeta {
    is_configured: bool,
    peer_ip: String,
    peer_port: u16,
    start: SystemTime,
    start_ns: u64,
}

/// Drive one route connection until it closes.
async fn run_route<H: NatsServerHandler + Clone>(
    cluster: Arc<Cluster>,
    accounts: Arc<Accounts<H>>,
    stream: TcpStream,
    solicited: Option<String>,
    is_configured: bool,
    settings: RouteSettings,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Outcome {
    if stream.set_nodelay(true).is_err() {
        return Outcome::Failed;
    }
    let peer = stream.peer_addr().ok();
    let meta = RouteMeta {
        is_configured,
        peer_ip: peer.map_or_else(String::new, |a| a.ip().to_string()),
        peer_port: peer.map_or(0, |a| a.port()),
        start: SystemTime::now(),
        start_ns: cluster.resources.metrics.elapsed_nanos(),
    };
    let mut revoke = cluster.subscribe_revoke();
    revoke.borrow_and_update();
    let tls = cluster.tls();
    if let Some(tls) = tls {
        // nats-server routes always run the TLS handshake immediately on connect,
        // before exchanging INFO or CONNECT.
        let handshake = async {
            if let Some(url) = &solicited {
                let (host, _) = route_host_port(url)
                    .ok_or_else(|| ServerError::InvalidProtocol("Invalid route address".into()))?;
                let server_name =
                    tokio_rustls::rustls::pki_types::ServerName::try_from(host.to_owned())
                        .map_err(|_| ServerError::InvalidProtocol("Invalid route host".into()))?;
                let stream = tls.connector.connect(server_name, stream).await?;
                Ok::<_, ServerError>(tokio_rustls::TlsStream::Client(stream))
            } else {
                let stream = tls.acceptor.accept(stream).await?;
                Ok::<_, ServerError>(tokio_rustls::TlsStream::Server(stream))
            }
        };
        let tls_stream = tokio::select! {
            biased;
            _ = shutdown.changed() => return Outcome::Shutdown,
            _ = revoke.changed() => return Outcome::Failed,
            result = tokio::time::timeout(tls.timeout, handshake) => match result {
                Ok(Ok(stream)) => stream,
                Ok(Err(e)) => {
                    warn!(solicited = solicited.is_some(), error=%e, "Route TLS handshake failed");
                    cluster.resources.metrics.tls_errors.fetch_add(1, Ordering::Relaxed);
                    return Outcome::Failed;
                }
                Err(_) => {
                    warn!(solicited = solicited.is_some(), "Route TLS handshake timed out");
                    cluster.resources.metrics.tls_errors.fetch_add(1, Ordering::Relaxed);
                    return Outcome::Failed;
                }
            }
        };
        let (read_half, write_half) = tokio::io::split(tls_stream);
        run_route_io(
            cluster, accounts, read_half, write_half, solicited, meta, settings, true, shutdown,
            revoke,
        )
        .await
    } else {
        // Plaintext routes keep unboxed owned TCP halves for zero-overhead IO.
        let (read_half, write_half) = stream.into_split();
        run_route_io(
            cluster, accounts, read_half, write_half, solicited, meta, settings, false, shutdown,
            revoke,
        )
        .await
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_route_io<H, R, W>(
    cluster: Arc<Cluster>,
    accounts: Arc<Accounts<H>>,
    read_half: R,
    write_half: W,
    solicited: Option<String>,
    meta: RouteMeta,
    settings: RouteSettings,
    encrypted: bool,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    mut revoke: tokio::sync::watch::Receiver<u64>,
) -> Outcome
where
    H: NatsServerHandler + Clone,
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let RouteMeta {
        is_configured,
        peer_ip,
        peer_port,
        start,
        start_ns,
    } = meta;
    let stats = Arc::new(ConnStats::new(start_ns));
    let connection = cluster.next_connection.fetch_add(1, Ordering::Relaxed);
    let (sender, mut receiver) = outbound::instrumented_route_channel(
        u64::MAX - connection,
        settings.limits,
        cluster.resources.pending.clone(),
        cluster.resources.metrics.clone(),
    );
    let mut writer_task = tokio::spawn(async move {
        if let Err(e) =
            crate::server::write_commands(write_half, &mut receiver, settings.write_batch_bytes)
                .await
        {
            debug!(error=%e, "Route writer stopped");
        }
    });
    let heartbeat = Heartbeat::default();
    let superseded = Arc::new(AtomicBool::new(false));
    let mut session = Session {
        cluster: cluster.clone(),
        accounts: accounts.clone(),
        sender: sender.clone(),
        solicited,
        is_configured,
        peer_ip,
        peer_port,
        start,
        start_ns,
        stats,
        settings,
        encrypted,
        connection,
        reader: read_half,
        buffer: BytesMut::with_capacity(64 * 1024),
        publishers: AHashMap::new(),
        registered: None,
        remote_id: None,
        authenticated: false,
        heartbeat: &heartbeat,
        shutdown: shutdown.clone(),
        superseded: superseded.clone(),
        route_id: crate::server::generate_client_id(),
    };
    let mut interrupted = false;
    let result = tokio::select! {
        biased;
        _ = shutdown.changed() => { interrupted = true; Ok(()) }
        _ = revoke.changed() => Err(ServerError::ClientDisconnected),
        result = session.process() => result,
        _ = &mut writer_task => Err(ServerError::ClientDisconnected),
        _ = sender.closed() => Err(ServerError::ClientDisconnected),
        result = heartbeat.run(settings.heartbeat, &sender) => result,
    };
    if let Err(e) = &result
        && e.wire_message() == "Stale Connection"
    {
        cluster
            .resources
            .metrics
            .stale_routes
            .fetch_add(1, Ordering::Relaxed);
    }
    let outcome = match &result {
        Err(ServerError::InvalidProtocol(message)) if message == "Duplicate Route" => {
            Outcome::Duplicate(session.remote_id.clone().unwrap_or_default())
        }
        _ if superseded.load(Ordering::Acquire) => {
            Outcome::Duplicate(session.remote_id.clone().unwrap_or_default())
        }
        Err(ServerError::InvalidProtocol(message)) if message == "Route to self" => {
            Outcome::SelfRoute
        }
        _ if interrupted => Outcome::Shutdown,
        _ if session.registered.is_some() => Outcome::Established,
        _ => Outcome::Failed,
    };
    // Duplicates close quietly: the peer detects the same duplicate itself.
    if let Err(e) = &result
        && !matches!(e, ServerError::ClientDisconnected | ServerError::Io(_))
        && !matches!(&outcome, Outcome::Duplicate(_))
    {
        session.flush();
        let _ = sender.try_send(ServerCommand::SendImmediate(protocol::format_err(
            e.wire_message(),
        )));
        let _ = tokio::time::timeout(Duration::from_millis(100), sender.drained()).await;
    }
    match &result {
        Ok(()) => {}
        Err(ServerError::ClientDisconnected) | Err(ServerError::Io(_)) => {
            debug!(connection, "Route closed")
        }
        Err(e) if matches!(&outcome, Outcome::Duplicate(_)) => {
            debug!(connection, remote = ?session.remote_id, error=%e, "Duplicate route closed")
        }
        Err(e) => warn!(connection, error=%e, "Route connection error"),
    }
    session.close();
    sender.close(CloseReason::Disconnected);
    writer_task.abort();
    outcome
}

struct Session<'a, H: NatsServerHandler + Clone, R: AsyncRead + Unpin> {
    cluster: Arc<Cluster>,
    accounts: Arc<Accounts<H>>,
    sender: Sender,
    solicited: Option<String>,
    is_configured: bool,
    peer_ip: String,
    peer_port: u16,
    start: SystemTime,
    start_ns: u64,
    stats: Arc<ConnStats>,
    settings: RouteSettings,
    encrypted: bool,
    connection: u64,
    reader: R,
    buffer: BytesMut,
    /// Connection-local handler clones per account, for batching state.
    publishers: AHashMap<String, H>,
    registered: Option<Registered>,
    remote_id: Option<String>,
    authenticated: bool,
    heartbeat: &'a Heartbeat,
    shutdown: tokio::sync::watch::Receiver<bool>,
    /// Set once the peer's connection won a mutual dial. A superseded
    /// connection stays open for `SUPERSEDED_GRACE`, delivering what the peer
    /// still sends on it, but accepts no interest, so nothing is forwarded on it.
    superseded: Arc<AtomicBool>,
    /// Pseudo client id for interest and publications from this connection.
    route_id: u64,
}

impl<H: NatsServerHandler + Clone, R: AsyncRead + Unpin> Session<'_, H, R> {
    fn flush(&self) {
        for handler in self.publishers.values() {
            handler.flush();
        }
    }

    fn close(&mut self) {
        self.flush();
        if self.registered.is_none() && self.superseded.load(Ordering::Acquire) {
            for handler in self.accounts.all() {
                handler.disconnect(self.route_id);
            }
        }
        if let Some(registered) = self.registered.take() {
            self.cluster
                .unregister(&registered.server_id, registered.connection);
            for handler in self.accounts.all() {
                handler.disconnect(self.route_id);
            }
            if self.superseded.load(Ordering::Acquire) {
                debug!(
                    remote = registered.server_id,
                    connection = self.connection,
                    "Superseded route closed"
                );
            } else {
                info!(
                    remote = registered.server_id,
                    connection = self.connection,
                    "Route disconnected"
                );
            }
        }
    }

    fn send(&self, frame: Bytes) -> ServerResult<()> {
        self.sender
            .try_send(ServerCommand::Send(frame))
            .map_err(|_| ServerError::ClientDisconnected)
    }

    async fn process(&mut self) -> ServerResult<()> {
        use bytes::Buf;
        if self.solicited.is_some() {
            self.send(self.cluster.connect_frame(self.encrypted))?;
        }
        self.send(self.cluster.info())?;
        let mut processed = 0usize;
        let mut processed_bytes = 0usize;
        let mut line_buf = Vec::with_capacity(256);
        loop {
            // As on client connections: hand held deliveries over and yield
            // periodically. A writer this task wakes waits in its worker's
            // LIFO slot, which other workers cannot steal, so a route that
            // never runs dry would otherwise starve the writers it feeds.
            processed += 1;
            if processed == YIELD_EVERY || processed_bytes >= YIELD_BYTES {
                processed = 0;
                processed_bytes = 0;
                self.flush();
                tokio::task::yield_now().await;
            }
            let len = crate::transport::read_line_len(
                &mut self.reader,
                &mut self.buffer,
                self.settings.max_control_line,
                || {
                    for handler in self.publishers.values() {
                        handler.flush();
                    }
                },
            )
            .await?;
            line_buf.clear();
            crate::small_copy::extend_small(&mut line_buf, &self.buffer[..len]);
            self.buffer.advance(len);
            let line = line_buf.strip_suffix(b"\n").unwrap_or(&line_buf);
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            // An accepted route must authenticate before anything is acted on.
            let requires_connect =
                self.cluster.auth.is_some() && self.solicited.is_none() && !self.authenticated;
            if !requires_connect
                && line.len() >= 5
                && line[..4].eq_ignore_ascii_case(b"RMSG")
                && line[4].is_ascii_whitespace()
            {
                if let Some((account, subject, size)) = protocol::try_parse_rmsg_simple(&line[5..])
                {
                    processed_bytes += self
                        .routed_message_parts(account, subject, None, &[], None, size)
                        .await?;
                } else {
                    let args = std::str::from_utf8(&line[5..]).map_err(|_| {
                        ServerError::InvalidProtocol("Invalid UTF-8 arguments".into())
                    })?;
                    processed_bytes += self.routed_message(args, false).await?;
                }
                continue;
            }
            let (command, args) = protocol::parse_command_line_bytes(line)?;
            let args = std::str::from_utf8(args)
                .map_err(|_| ServerError::InvalidProtocol("Invalid UTF-8 arguments".into()))?;
            if requires_connect
                && !command.eq_ignore_ascii_case(b"CONNECT")
                && !command.eq_ignore_ascii_case(b"PING")
                && !command.eq_ignore_ascii_case(b"PONG")
            {
                return Err(ServerError::InvalidProtocol(
                    "Authorization Violation".into(),
                ));
            }
            // nats-server routes header messages as HMSG, not HRMSG.
            let routed_headers = command.eq_ignore_ascii_case(b"HMSG");
            if routed_headers || command.eq_ignore_ascii_case(b"RMSG") {
                processed_bytes += self.routed_message(args, routed_headers).await?;
                continue;
            }
            self.stats
                .touch(self.cluster.resources.metrics.elapsed_nanos());
            if command.eq_ignore_ascii_case(b"RS+") {
                self.flush();
                let (account, subject, queue, weight) = protocol::parse_rs_plus_args(args)?;
                if self.superseded.load(Ordering::Acquire) {
                    continue;
                }
                if self.registered.is_none() {
                    return Err(ServerError::InvalidProtocol("Route not registered".into()));
                }
                if let Some(handler) = self.accounts.get(account) {
                    if weight == 0 {
                        handler.route_unsubscribe(self.route_id, subject, queue);
                    } else {
                        handler.route_subscribe(
                            self.route_id,
                            subject,
                            queue,
                            weight,
                            &self.sender,
                        )?;
                        // Superseded between the check and the subscription:
                        // retiring this connection may already have removed
                        // its interest, so remove what was just added.
                        if self.superseded.load(Ordering::Acquire) {
                            handler.disconnect(self.route_id);
                        }
                    }
                }
            } else if command.eq_ignore_ascii_case(b"RS-") {
                self.flush();
                let (account, subject, queue) = protocol::parse_rs_minus_args(args)?;
                if self.registered.is_some()
                    && let Some(handler) = self.accounts.get(account)
                {
                    handler.route_unsubscribe(self.route_id, subject, queue);
                }
            } else if command.eq_ignore_ascii_case(b"INFO") {
                self.flush();
                if self.superseded.load(Ordering::Acquire) {
                    continue;
                }
                let info: ServerInfo = serde_json::from_str(args)
                    .map_err(|_| ServerError::InvalidProtocol("Invalid route INFO".into()))?;
                if self.registered.is_some() {
                    self.discover(&info);
                } else {
                    // Gossip the peer's own INFO verbatim, re-terminated.
                    let mut frame = BytesMut::with_capacity(line.len() + 2);
                    frame.extend_from_slice(line);
                    frame.extend_from_slice(b"\r\n");
                    self.register(info, frame.freeze())?;
                }
            } else if command.eq_ignore_ascii_case(b"CONNECT") {
                let options = protocol::parse_connect_args(args)?;
                if options.tls_required && !self.encrypted {
                    return Err(ServerError::InvalidProtocol("TLS Required".into()));
                }
                if !self.cluster.authenticate(&options) {
                    return Err(ServerError::InvalidProtocol(
                        "Authorization Violation".into(),
                    ));
                }
                if options
                    .cluster
                    .as_deref()
                    .is_some_and(|name| name != self.cluster.config.name)
                {
                    return Err(ServerError::InvalidProtocol("Cluster name mismatch".into()));
                }
                self.authenticated = true;
            } else if command.eq_ignore_ascii_case(b"PING") {
                self.flush();
                self.sender
                    .try_send(ServerCommand::SendImmediate(Bytes::from_static(
                        b"PONG\r\n",
                    )))
                    .map_err(|_| ServerError::ClientDisconnected)?;
            } else if command.eq_ignore_ascii_case(b"PONG") {
                self.heartbeat.pong();
            } else if command.eq_ignore_ascii_case(b"-ERR") {
                let message = args.trim().trim_matches('\'');
                if message == "Duplicate Route" {
                    return Err(ServerError::InvalidProtocol("Duplicate Route".into()));
                }
                if message.starts_with("Not possible to have a dedicated route") {
                    // nats-server wanted a per-account route, saw that this
                    // server does not pool routes, and gives up on that one
                    // connection without retrying. The shared route still works.
                    debug!(
                        connection = self.connection,
                        message, "Peer declined a per-account route"
                    );
                    return Err(ServerError::ClientDisconnected);
                }
                warn!(
                    connection = self.connection,
                    message, "Route peer reported an error"
                );
                return Err(ServerError::ClientDisconnected);
            } else if !command.eq_ignore_ascii_case(b"+OK") {
                return Err(ServerError::InvalidCommand(format!(
                    "Unknown command: {}",
                    String::from_utf8_lossy(command)
                )));
            }
        }
    }

    fn register(&mut self, info: ServerInfo, frame: Bytes) -> ServerResult<()> {
        self.remote_id = Some(info.server_id.clone());
        if info.server_id == self.cluster.server_id {
            return Err(ServerError::InvalidProtocol("Route to self".into()));
        }
        if info.cluster.as_deref() != Some(self.cluster.config.name.as_str()) {
            return Err(ServerError::InvalidProtocol("Cluster name mismatch".into()));
        }
        let url = info
            .ip
            .clone()
            .or_else(|| self.solicited.clone())
            .unwrap_or_default();
        let entry = RouteEntry {
            connection: self.connection,
            route_id: self.route_id,
            sender: self.sender.clone(),
            url,
            client_urls: info.connect_urls.clone().unwrap_or_default(),
            remote_name: (!info.server_name.is_empty()).then(|| info.server_name.clone()),
            ip: self.peer_ip.clone(),
            port: self.peer_port,
            solicited: self.solicited.is_some(),
            is_configured: self.is_configured,
            start: self.start,
            start_ns: self.start_ns,
            stats: self.stats.clone(),
            tiebreak: info.dialer_tiebreak == Some(true),
            superseded: self.superseded.clone(),
        };
        let replaced = match self.cluster.register(&info.server_id, entry) {
            Ok(replaced) => replaced,
            Err(Rejected::LostTiebreak) => {
                debug!(
                    remote = info.server_id,
                    connection = self.connection,
                    "Mutual dial lost to the peer's connection"
                );
                self.superseded.store(true, Ordering::Release);
                self.retire_later(self.sender.clone());
                return Ok(());
            }
            Err(_) => return Err(ServerError::InvalidProtocol("Duplicate Route".into())),
        };
        self.registered = Some(Registered {
            server_id: info.server_id.clone(),
            connection: self.connection,
        });
        info!(
            remote = info.server_id,
            remote_name = info.server_name,
            solicited = self.solicited.is_some(),
            connection = self.connection,
            "Route established"
        );
        if let Some(old) = replaced {
            self.retire(&info.server_id, old);
        }
        for handler in self.accounts.all() {
            handler.send_interest(&self.sender);
        }
        self.cluster.gossip(&info.server_id, frame);
        self.discover(&info);
        Ok(())
    }

    /// Stop routing through a connection this one replaced. Its interest is
    /// removed before this connection announces or accepts any, so no
    /// publication is forwarded on both; it closes after `SUPERSEDED_GRACE`.
    fn retire(&self, server_id: &str, old: RouteEntry) {
        debug!(
            remote = server_id,
            connection = old.connection,
            "Route replaced by the connection dialed by the smaller server ID"
        );
        old.superseded.store(true, Ordering::Release);
        for handler in self.accounts.all() {
            handler.disconnect(old.route_id);
        }
        self.retire_later(old.sender);
    }

    fn retire_later(&self, sender: Sender) {
        tokio::spawn(async move {
            tokio::time::sleep(SUPERSEDED_GRACE).await;
            sender.close(CloseReason::Disconnected);
        });
    }

    /// Dial a server we learned about through gossip unless already reachable.
    fn discover(&self, info: &ServerInfo) {
        if info.server_id == self.cluster.server_id || self.cluster.has_route(&info.server_id) {
            return;
        }
        let Some(url) = info.ip.clone() else {
            return;
        };
        if self.cluster.claim(&url) {
            debug!(url, remote = info.server_id, "Dialing discovered route");
            let (cluster, accounts, settings) =
                (self.cluster.clone(), self.accounts.clone(), self.settings);
            tokio::spawn(dial(
                cluster,
                accounts,
                url,
                true,
                settings,
                self.shutdown.clone(),
            ));
        }
    }

    async fn routed_message(&mut self, args: &str, headers: bool) -> ServerResult<usize> {
        let parsed = protocol::parse_rmsg_args(args, headers)?;
        self.routed_message_parts(
            parsed.account,
            parsed.subject,
            parsed.reply,
            &parsed.queues,
            parsed.header_len,
            parsed.size,
        )
        .await
    }

    async fn routed_message_parts(
        &mut self,
        account: &str,
        subject: &str,
        reply: Option<&str>,
        queues_slice: &[&str],
        header_len: Option<usize>,
        size: usize,
    ) -> ServerResult<usize> {
        if size > self.settings.max_payload {
            return Err(ServerError::InvalidProtocol(
                "Maximum Payload Violation".into(),
            ));
        }
        let body = crate::transport::read_payload(&mut self.reader, &mut self.buffer, size).await?;
        if let Some(n) = header_len {
            protocol::validate_headers(&body[..n])?;
        }
        // A superseded connection still delivers what the peer sent on it.
        if self.registered.is_none() && !self.superseded.load(Ordering::Acquire) {
            return Err(ServerError::InvalidProtocol("Route not registered".into()));
        }
        let route_id = self.route_id;
        self.cluster
            .resources
            .metrics
            .routed_messages
            .fetch_add(1, Ordering::Relaxed);
        let handler = if let Some(handler) = self.publishers.get(account) {
            handler
        } else {
            let Some(shared) = self.accounts.get(account) else {
                debug!(account, "Dropping routed message for unknown account");
                return Ok(size);
            };
            let cloned = (*shared).clone();
            cloned.attach_stats(self.stats.clone());
            self.publishers.entry(account.to_owned()).or_insert(cloned)
        };
        let queues = if queues_slice.is_empty() {
            Vec::new()
        } else {
            queues_slice
                .iter()
                .map(|q| Bytes::copy_from_slice(q.as_bytes()))
                .collect()
        };
        let publication = Publication {
            body,
            header_len,
            no_responders: false,
            origin: crate::command::Origin::Route(queues),
        };
        handler
            .handle_pub(route_id, subject, reply, publication, &self.sender)
            .await?;
        Ok(size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interest_frames_match_the_route_protocol() {
        assert_eq!(interest_frame("$G", "a.b", None, 1), "RS+ $G a.b\r\n");
        assert_eq!(interest_frame("$G", "a.b", None, 0), "RS- $G a.b\r\n");
        assert_eq!(
            interest_frame("acc", "a", Some("q"), 1),
            "RS+ acc a q 1\r\n"
        );
        assert_eq!(interest_frame("acc", "a", Some("q"), 0), "RS- acc a q\r\n");
    }

    #[test]
    fn default_account_falls_back_unless_configured() {
        let named: Arc<HashMap<String, Arc<u32>>> =
            Arc::new([("acc".to_owned(), Arc::new(2))].into_iter().collect());
        let accounts = Accounts::new(Arc::new(1), named);
        assert_eq!(*accounts.get("$G").unwrap(), 1);
        assert_eq!(*accounts.get("acc").unwrap(), 2);
        assert!(accounts.get("other").is_none());
        assert_eq!(accounts.all().len(), 2);
        accounts.replace(Arc::new(
            [("$G".to_owned(), Arc::new(3))].into_iter().collect(),
        ));
        assert_eq!(*accounts.get("$G").unwrap(), 3);
        assert_eq!(accounts.all().len(), 1);
    }
}
