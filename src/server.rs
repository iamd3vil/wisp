// src/server.rs
use crate::cluster::{Accounts, Cluster};
use crate::command::{Publication, ServerCommand}; // Import ServerCommand
use crate::error::{ServerError, ServerResult};
use crate::handler::NatsServerHandler;
use crate::heartbeat::Heartbeat;
use crate::leafnode::LeafNodes;
use crate::monitor_state::{
    ClientRegistry, ClientUpdater, DEFAULT_MAX_CLOSED_CLIENTS, MonitorState, RuntimeSnapshot,
    close_reason_label,
};
use crate::outbound::{self, CloseReason, Receiver, Sender};
use crate::protocol::{self, ConnectOptions, ServerInfo}; // Add ServerCommand
use crate::resources::{Lease, Resources};
use crate::security::{Identity, ResponseTracker, Security};
use crate::transport::{Reader, Writer};
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::SystemTime;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tracing::{debug, error, info, warn};

lazy_static::lazy_static! {
    static ref NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);
}

pub(crate) fn generate_client_id() -> u64 {
    NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed)
}

#[inline]
fn command_slice(cmd: &ServerCommand, part: usize) -> Option<&[u8]> {
    match cmd {
        ServerCommand::Send(b)
        | ServerCommand::SendImmediate(b)
        | ServerCommand::Frame { bytes: b, .. } => (part == 0).then_some(b.as_ref()),
        ServerCommand::VectoredFrame(frame) => {
            let m = frame.payloads.len();
            if part > 2 * m {
                return None;
            }
            if part.is_multiple_of(2) {
                let i = part / 2;
                let start = if i == 0 {
                    0
                } else {
                    frame.header_ends[i - 1] as usize
                };
                if i < m {
                    let end = frame.header_ends[i] as usize;
                    Some(&frame.headers[start..end])
                } else {
                    Some(&frame.headers[start..])
                }
            } else {
                Some(frame.payloads[part / 2].as_ref())
            }
        }
        ServerCommand::SendMessage { .. } => unreachable!(),
    }
}

async fn write_all_vectored<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    commands: &[ServerCommand],
) -> std::io::Result<()> {
    const MAX_IOV: usize = 128;
    let mut cmd_idx = 0usize;
    let mut part_idx = 0usize;
    let mut byte_off = 0usize;

    std::future::poll_fn(|cx| {
        use std::pin::Pin;
        use std::task::Poll;
        // Stack-only iovec array: lives only during this poll call so it adds
        // zero bytes to the writer task's async state machine.
        let mut iov = [std::io::IoSlice::new(&[]); MAX_IOV];
        loop {
            let mut n = 0usize;
            let mut queued_bytes = 0usize;
            let mut c = cmd_idx;
            let mut p = part_idx;
            let mut off = byte_off;
            while c < commands.len() && n < MAX_IOV {
                match command_slice(&commands[c], p) {
                    Some(slice) => {
                        let rem = &slice[off..];
                        if !rem.is_empty() {
                            iov[n] = std::io::IoSlice::new(rem);
                            queued_bytes += rem.len();
                            n += 1;
                        }
                        p += 1;
                        off = 0;
                    }
                    None => {
                        c += 1;
                        p = 0;
                        off = 0;
                    }
                }
            }
            if n == 0 {
                return Poll::Ready(Ok(()));
            }
            match Pin::new(&mut *writer).poll_write_vectored(cx, &iov[..n]) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "failed to write whole vectored buffer",
                    )));
                }
                Poll::Ready(Ok(mut written)) => {
                    if written == queued_bytes {
                        cmd_idx = c;
                        part_idx = p;
                        byte_off = off;
                        continue;
                    }
                    while written > 0 {
                        let slice = command_slice(&commands[cmd_idx], part_idx)
                            .expect("written bytes cannot exceed queued slices");
                        let avail = slice.len() - byte_off;
                        if avail == 0 {
                            part_idx += 1;
                            byte_off = 0;
                        } else if written >= avail {
                            written -= avail;
                            part_idx += 1;
                            byte_off = 0;
                        } else {
                            byte_off += written;
                            written = 0;
                        }
                        while cmd_idx < commands.len()
                            && command_slice(&commands[cmd_idx], part_idx).is_none()
                        {
                            cmd_idx += 1;
                            part_idx = 0;
                            byte_off = 0;
                        }
                    }
                }
            }
        }
    })
    .await
}

/// Run `fut` under `deadline`, allocating and registering a Tokio sleep timer
/// only if `fut` returns `Pending` on its first poll.
async fn with_lazy_deadline<F, T>(deadline: std::time::Duration, fut: F) -> Result<T, ()>
where
    F: std::future::Future<Output = T>,
{
    use std::task::Poll;
    tokio::pin!(fut);
    let mut sleep = None;
    std::future::poll_fn(|cx| {
        if let Poll::Ready(v) = fut.as_mut().poll(cx) {
            return Poll::Ready(Ok(v));
        }
        let timer = sleep.get_or_insert_with(|| Box::pin(tokio::time::sleep(deadline)));
        if timer.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(()));
        }
        Poll::Pending
    })
    .await
}

/// Batch only work already queued, with a byte and command bound. Never wait on
/// a timer for a partial batch: that adds milliseconds to idle request/reply.
pub(crate) async fn write_commands<W: AsyncWriteExt + Unpin>(
    mut writer: W,
    rx: &mut Receiver,
    threshold: usize,
) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(threshold.min(1024 * 1024));
    let mut commands = Vec::new();
    let vectored = writer.is_write_vectored();
    while let Some((bytes, messages)) = rx.recv_batch(&mut commands, threshold).await {
        // Pre-encoded frames and vectored frames are written directly via
        // writev when supported, avoiding copying payloads into `buf`.
        let use_vectored = vectored
            && commands.iter().all(|c| c.slice_count().is_some())
            && (commands
                .iter()
                .any(|c| matches!(c, ServerCommand::VectoredFrame(_)))
                || (commands.len() > 1 && bytes >= commands.len() * 1024));
        let single = if !use_vectored {
            match commands.pop() {
                Some(command) if commands.is_empty() => {
                    command.into_encoded().map_err(|c| commands.push(c)).ok()
                }
                Some(command) => {
                    commands.push(command);
                    None
                }
                None => None,
            }
        } else {
            None
        };
        if !use_vectored {
            for command in commands.drain(..) {
                command.encode(&mut buf);
            }
        }
        // A deadline covers the entire batch, including partial writes. On
        // timeout we close the connection; replaying a partial frame is unsafe.
        match with_lazy_deadline(rx.write_deadline(), async {
            if use_vectored {
                write_all_vectored(&mut writer, &commands).await?;
            } else {
                let out: &[u8] = single.as_deref().unwrap_or(&buf);
                writer.write_all(out).await?;
            }
            writer.flush().await
        })
        .await
        {
            Ok(result) => result?,
            Err(_) => {
                rx.close(CloseReason::WriteDeadline);
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "slow consumer write deadline",
                ));
            }
        }
        rx.complete_batch(bytes, messages);
        commands.clear();
        buf.clear();
    }
    writer.shutdown().await
}

// Main server structure (remains mostly the same)
pub struct NatsServer<H: NatsServerHandler> {
    listener: TcpListener,
    handler: Arc<H>,
    server_info: Arc<ServerInfo>,
    security: Arc<Security>,
    accounts: Arc<HashMap<String, Arc<H>>>,
    directory: Arc<Accounts<H>>,
    cluster: Option<Arc<Cluster>>,
    route_listener: Option<TcpListener>,
    leafnodes: Option<(Arc<LeafNodes>, Option<TcpListener>)>,
    leafnodes_handle: Option<Arc<LeafNodes>>,
    runtime: Arc<crate::config::Runtime>,
    resources: Arc<Resources>,
    clients: Arc<ClientRegistry>,
    runtime_snapshot: Arc<RwLock<RuntimeSnapshot>>,
}

impl NatsServer<crate::handler::ClientHandler> {
    pub fn monitor_state(&self) -> Arc<MonitorState> {
        MonitorState::from_parts(
            self.resources.clone(),
            self.runtime_snapshot.clone(),
            self.directory.clone(),
            self.cluster.clone(),
            self.leafnodes_handle.clone(),
            self.clients.clone(),
        )
    }
}

impl<H: NatsServerHandler + Clone> NatsServer<H> {
    pub async fn new(
        handler: H,
        mut server_info: ServerInfo,
        runtime: Arc<crate::config::Runtime>,
        resources: Arc<Resources>,
        cluster: Option<Arc<Cluster>>,
        leafnodes: Option<Arc<LeafNodes>>,
    ) -> ServerResult<Self> {
        let listener = TcpListener::bind(runtime.config.listen_addr()).await?;
        server_info.port = listener.local_addr()?.port();
        info!(address=%listener.local_addr()?, "NATS server listening");
        let route_listener = match &cluster {
            Some(cluster) => {
                let routes = TcpListener::bind(cluster.config.listen_addr()).await?;
                info!(address=%routes.local_addr()?, cluster=%cluster.config.name, "Cluster route listener");
                Some(routes)
            }
            None => None,
        };
        let leafnodes_handle = leafnodes.clone();
        let leafnodes = match leafnodes {
            Some(leafnodes) => {
                let leaf_listener = if let Some(addr) = leafnodes.config.listen_addr() {
                    let l = TcpListener::bind(addr).await?;
                    info!(address=%l.local_addr()?, "Leafnode listener");
                    Some(l)
                } else {
                    None
                };
                Some((leafnodes, leaf_listener))
            }
            None => None,
        };
        let security = runtime.security.clone();
        let handler = Arc::new(handler);
        let mut account_map: HashMap<String, Arc<H>> = HashMap::new();
        for name in security.accounts().chain(
            leafnodes_handle
                .as_ref()
                .into_iter()
                .flat_map(|l| l.config.referenced_accounts()),
        ) {
            account_map.entry(name.to_owned()).or_insert_with(|| {
                if name == "$G" {
                    handler.clone()
                } else {
                    Arc::new(handler.isolated(name))
                }
            });
        }
        let accounts = Arc::new(account_map);
        let runtime_snapshot = Arc::new(RwLock::new(RuntimeSnapshot {
            server_info: server_info.clone(),
            config: runtime.config.clone(),
            config_load_time: resources.metrics.start_time(),
        }));
        Ok(NatsServer {
            resources,
            runtime,
            security,
            directory: Arc::new(Accounts::new(handler.clone(), accounts.clone())),
            accounts,
            cluster,
            route_listener,
            leafnodes,
            leafnodes_handle,
            listener,
            handler,
            server_info: Arc::new(server_info),
            clients: Arc::new(ClientRegistry::new(DEFAULT_MAX_CLOSED_CLIENTS)),
            runtime_snapshot,
        })
    }

    async fn reload(&mut self) -> ServerResult<bool> {
        let replacement = tokio::task::spawn_blocking(|| {
            crate::config::Runtime::load(crate::config::Config::load()?)
        })
        .await
        .map_err(|_| ServerError::InvalidProtocol("Configuration loader failed".into()))??;
        replacement.config.check_reload(&self.runtime.config)?;
        let revoke = replacement.security_hash != self.runtime.security_hash
            || replacement.tls.is_some() != self.runtime.tls.is_some()
            || replacement.tls.as_ref().and_then(|t| t.client_ca_hash)
                != self.runtime.tls.as_ref().and_then(|t| t.client_ca_hash)
            || replacement.tls.as_ref().and_then(|t| t.client_crl_hash)
                != self.runtime.tls.as_ref().and_then(|t| t.client_crl_hash)
            || replacement.config.tls_verify_and_map != self.runtime.config.tls_verify_and_map;
        let mut accounts: HashMap<String, Arc<H>> = HashMap::new();
        for name in replacement.security.accounts().chain(
            self.leafnodes_handle
                .as_ref()
                .into_iter()
                .flat_map(|l| l.config.referenced_accounts()),
        ) {
            accounts.entry(name.to_owned()).or_insert_with(|| {
                if name == "$G" {
                    self.handler.clone()
                } else {
                    self.accounts
                        .get(name)
                        .cloned()
                        .unwrap_or_else(|| Arc::new(self.handler.isolated(name)))
                }
            });
        }
        let mut info = (*self.server_info).clone();
        info.auth_required = Some(replacement.security.advertises_auth_required());
        info.tls_required = replacement.tls.as_ref().map(|_| true);
        info.tls_verify = replacement.tls.as_ref().map(|t| t.verify);
        if let Some(cluster) = &self.cluster {
            cluster.reload_tls(replacement.route_tls.clone())?;
        }
        self.server_info = Arc::new(info.clone());
        self.security = replacement.security.clone();
        if let Some(leafnodes) = &self.leafnodes_handle {
            leafnodes.update_security(self.security.clone());
            leafnodes.reload_tls(replacement.leaf_tls.clone());
        }
        self.accounts = Arc::new(accounts);
        self.directory.replace(self.accounts.clone());
        {
            let mut snapshot = self.runtime_snapshot.write().unwrap();
            snapshot.server_info = info;
            snapshot.config = replacement.config.clone();
            snapshot.config_load_time = SystemTime::now();
        }
        self.runtime = Arc::new(replacement);
        Ok(revoke)
    }

    pub async fn run(mut self) -> ServerResult<()> {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut hangup = signal(SignalKind::hangup())?;
        let (shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
        let (revoke, revoke_rx) = tokio::sync::watch::channel(0u64);
        let mut connections = tokio::task::JoinSet::new();
        let cluster_task = match (self.cluster.clone(), self.route_listener.take()) {
            (Some(cluster), Some(routes)) => {
                let settings = self.runtime.config.routes();
                Some(tokio::spawn(crate::cluster::run(
                    cluster,
                    self.directory.clone(),
                    routes,
                    settings,
                    shutdown_rx.clone(),
                )))
            }
            _ => None,
        };
        let leafnodes_task = self.leafnodes.take().map(|(leafnodes, listener)| {
            let settings = self.runtime.config.leafnodes();
            tokio::spawn(crate::leafnode::run(
                leafnodes,
                self.directory.clone(),
                listener,
                settings,
                shutdown_rx.clone(),
            ))
        });
        self.resources.metrics.ready.store(true, Ordering::Release);

        loop {
            let accepted = tokio::select! {
                biased;
                _ = terminate.recv() => break,
                _ = interrupt.recv() => break,
                _ = hangup.recv() => {
                    match self.reload().await {
                        Ok(revoke_existing) => {
                            if revoke_existing { revoke.send_modify(|generation| *generation = generation.wrapping_add(1)); }
                            self.resources.metrics.reload_success.fetch_add(1, Ordering::Relaxed);
                            info!("Configuration reloaded");
                        }
                        Err(e) => {
                            self.resources.metrics.reload_failure.fetch_add(1, Ordering::Relaxed);
                            warn!(error=%e, "Configuration reload rejected; keeping previous configuration");
                        }
                    }
                    continue;
                }
                _ = connections.join_next(), if !connections.is_empty() => continue,
                result = self.listener.accept() => result,
            };
            match accepted {
                Ok((mut stream, addr)) => {
                    let Some(connection_lease) = self.resources.connections.lease(1) else {
                        self.resources
                            .metrics
                            .server_limit
                            .fetch_add(1, Ordering::Relaxed);
                        let _ = tokio::time::timeout(
                            std::time::Duration::from_millis(10),
                            stream.write_all(b"-ERR 'Maximum Connections Exceeded'\r\n"),
                        )
                        .await;
                        continue;
                    };
                    self.resources
                        .metrics
                        .accepted
                        .fetch_add(1, Ordering::Relaxed);
                    let resources = self.resources.clone();
                    debug!("Accepted connection from: {}", addr);
                    stream.set_nodelay(true)?;
                    let handler_clone = Arc::new((*self.handler).clone());
                    let mut membership = self.cluster.as_ref().map(|c| c.membership());
                    let server_info_clone = match &membership {
                        Some(membership) => {
                            let mut info = (*self.server_info).clone();
                            info.connect_urls = Some(membership.borrow().as_ref().clone());
                            Arc::new(info)
                        }
                        None => Arc::clone(&self.server_info),
                    };
                    let tls = self.runtime.tls.clone();
                    let config = self.runtime.config.clone();
                    let security = self.security.clone();
                    let accounts = self.accounts.clone();
                    let clients = self.clients.clone();

                    let limits = config.outbound();
                    let heartbeat_settings = config.heartbeat();
                    let mut shutdown_rx = shutdown_rx.clone();
                    let mut revoke_rx = revoke_rx.clone();
                    // New connections start at the current security generation.
                    revoke_rx.borrow_and_update();
                    connections.spawn(async move {
                        let _connection_lease = connection_lease;
                        let client_id = generate_client_id();
                        let registration = clients.register(
                            client_id,
                            addr,
                            SystemTime::now(),
                            resources.metrics.elapsed_nanos(),
                        );
                        handler_clone.attach_stats(registration.stats());
                        let nonce = if security.nonce_required() {
                            let Some(nonce) = crate::nkey::generate_nonce() else {
                                error!(client_id, "Failed to generate connection nonce");
                                return;
                            };
                            Some(nonce)
                        } else {
                            None
                        };
                        let initial_info = if let Some(ref nonce) = nonce {
                            let mut info = (*server_info_clone).clone();
                            info.nonce = Some(nonce.clone());
                            Arc::new(info)
                        } else {
                            server_info_clone.clone()
                        };

                        let encrypted = tls.is_some();
                        let send_initial_info = tls.as_ref().is_none_or(|t| t.handshake_first);
                        let extract_cert = security.verify_and_map();
                        let (read_stream, write_stream, peer_cert) = if let Some(tls) = tls {
                            let handshake = async {
                                let mut stream = stream;
                                if !tls.handshake_first {
                                    let info = initial_info.to_wire_string()?;
                                    stream.write_all(info.as_bytes()).await?;
                                    resources
                                        .metrics
                                        .output_bytes
                                        .fetch_add(info.len() as u64, Ordering::Relaxed);
                                }
                                let stream = tls.acceptor.accept(stream).await?;
                                let connection = stream.get_ref().1;
                                let tls_version = connection.protocol_version().map(|v| match v {
                                    tokio_rustls::rustls::ProtocolVersion::TLSv1_2 => {
                                        "1.2".to_owned()
                                    }
                                    tokio_rustls::rustls::ProtocolVersion::TLSv1_3 => {
                                        "1.3".to_owned()
                                    }
                                    other => format!("{other:?}"),
                                });
                                let tls_cipher = connection
                                    .negotiated_cipher_suite()
                                    .map(|s| format!("{:?}", s.suite()));
                                let peer_cert = if extract_cert {
                                    connection
                                        .peer_certificates()
                                        .and_then(|certs| certs.first())
                                        .and_then(|c| {
                                            crate::x509::ClientCertIdentity::from_der(c.as_ref())
                                        })
                                } else {
                                    None
                                };
                                Ok::<_, ServerError>((
                                    tokio::io::split(stream),
                                    tls_version,
                                    tls_cipher,
                                    peer_cert,
                                ))
                            };
                            let handshake_result = tokio::select! {
                                biased;
                                _ = shutdown_rx.changed() => {
                                    registration.close(resources.metrics.elapsed_nanos(), "Server Shutdown");
                                    return;
                                }
                                _ = revoke_rx.changed() => {
                                    registration.close(resources.metrics.elapsed_nanos(), "Authorization Revoked");
                                    return;
                                }
                                result = tokio::time::timeout(tls.timeout, handshake) => result,
                            };
                            match handshake_result {
                                Ok(Ok(((r, w), tls_version, tls_cipher, peer_cert))) => {
                                    registration.set_tls(tls_version, tls_cipher);
                                    (Reader::Tls(Box::new(r)), Writer::Tls(Box::new(w)), peer_cert)
                                }
                                _ => {
                                    debug!(client_id, "TLS handshake failed or timed out");
                                    resources.metrics.tls_errors.fetch_add(1, Ordering::Relaxed);
                                    registration.close(
                                        resources.metrics.elapsed_nanos(),
                                        "TLS Handshake Error",
                                    );
                                    return;
                                }
                            }
                        } else {
                            let (r, w) = stream.into_split();
                            (Reader::Plain(r), Writer::Plain(w), None)
                        };

                        // Spawn a dedicated writer task
                        let (write_task_tx, mut write_task_rx) = outbound::instrumented_channel(
                            client_id,
                            limits,
                            resources.pending.clone(),
                            resources.metrics.clone(),
                        );
                        let connection_control = write_task_tx.clone();
                        registration.set_sender(write_task_tx.clone());

                        let mut writer_task = tokio::spawn(async move {
                            let threshold = config.write_batch_bytes;
                            if let Err(e) =
                                write_commands(write_stream, &mut write_task_rx, threshold).await
                            {
                                debug!("[Client {}] Writer stopped: {}", client_id, e);
                            }
                        });

                        let _writer_guard = AbortOnDrop(writer_task.abort_handle());
                        let heartbeat = Arc::new(Heartbeat::default());
                        let authenticated = Arc::new(tokio::sync::Notify::new());
                        let require_auth = security.enabled();
                        let account_lease = if !security.enabled() {
                            resources.account("$G")
                        } else {
                            None
                        };
                        if !security.enabled() && account_lease.is_none() {
                            resources
                                .metrics
                                .account_limit
                                .fetch_add(1, Ordering::Relaxed);
                            let _ = connection_control.try_send(ServerCommand::SendImmediate(
                                protocol::format_err("Maximum Account Active Connections Exceeded"),
                            ));
                            let _ = tokio::time::timeout(
                                std::time::Duration::from_millis(100),
                                connection_control.drained(),
                            )
                            .await;
                            writer_task.abort();
                            registration.close(
                                resources.metrics.elapsed_nanos(),
                                "Maximum Account Active Connections Exceeded",
                            );
                            return;
                        }
                        let protocol_one = Arc::new(AtomicBool::new(false));
                        let mut connection_logic = ClientConnectionLogic {
                            protocol_one: protocol_one.clone(),
                            resources,
                            account_lease,
                            encrypted,
                            send_initial_info,
                            security,
                            accounts,
                            identity: None,
                            response_tracker: None,
                            authenticated: authenticated.clone(),
                            heartbeat: heartbeat.clone(),
                            id: client_id,
                            reader: read_stream,
                            read_buffer: BytesMut::with_capacity(64 * 1024),
                            handler: handler_clone,
                            server_info: server_info_clone.clone(),
                            initial_info,
                            nonce,
                            peer_cert,
                            connect_options: None,
                            sender_to_writer: write_task_tx,
                            updater: registration.updater(),
                        };

                        let mut draining = false;
                        let mut revoked = false;
                        let result = tokio::select! {
                            biased;
                            _ = shutdown_rx.changed() => { draining = true; Ok(()) },
                            _ = revoke_rx.changed() => { revoked = true; Err(ServerError::ClientDisconnected) },
                            result = connection_logic.process_incoming() => result,
                            _ = &mut writer_task => Err(ServerError::ClientDisconnected),
                            _ = connection_control.closed() => Err(ServerError::ClientDisconnected),
                            result = heartbeat.run(heartbeat_settings, &connection_control) => result,
                            // Cluster membership changes reach protocol-1 clients as INFO updates.
                            result = async {
                                let membership = membership.as_mut().expect("guarded");
                                loop {
                                    if membership.changed().await.is_err() {
                                        std::future::pending::<()>().await;
                                    }
                                    let urls = membership.borrow_and_update().clone();
                                    if !protocol_one.load(Ordering::Acquire) {
                                        continue;
                                    }
                                    let mut info = (*server_info_clone).clone();
                                    info.connect_urls = Some(urls.as_ref().clone());
                                    let wire = info.to_wire_string()?;
                                    connection_control
                                        .try_send(ServerCommand::Send(Bytes::from(wire)))
                                        .map_err(|_| ServerError::ClientDisconnected)?;
                                }
                            }, if membership.is_some() => result,
                            _ = async {
                                if tokio::time::timeout(std::time::Duration::from_millis(config.auth_timeout_ms), authenticated.notified()).await.is_ok() {
                                    std::future::pending::<()>().await;
                                }
                            }, if require_auth => Err(ServerError::InvalidProtocol("Authentication Timeout".into())),
                        };
                        let close_reason: String = if draining {
                            "Server Shutdown".to_owned()
                        } else if revoked {
                            "Authorization Revoked".to_owned()
                        } else if let Some(reason) = connection_control
                            .close_reason()
                            .filter(|r| *r != CloseReason::Disconnected)
                        {
                            close_reason_label(reason).to_owned()
                        } else if let Err(ref e) = result {
                            match e {
                                ServerError::ClientDisconnected | ServerError::Io(_) => {
                                    "Client Closed".to_owned()
                                }
                                other => other.wire_message().to_owned(),
                            }
                        } else {
                            "Client Closed".to_owned()
                        };
                        if let Err(e) = result {
                            match e.wire_message() {
                                "Authorization Violation" | "Authentication Timeout" => {
                                    connection_logic
                                        .resources
                                        .metrics
                                        .auth_errors
                                        .fetch_add(1, Ordering::Relaxed);
                                }
                                "Stale Connection" => {
                                    connection_logic
                                        .resources
                                        .metrics
                                        .stale
                                        .fetch_add(1, Ordering::Relaxed);
                                }
                                _ => {}
                            }
                            if !matches!(e, ServerError::ClientDisconnected | ServerError::Io(_)) {
                                // Deliveries accepted before the fatal command precede the error.
                                connection_logic.handler.flush();
                                let _ = connection_control.try_send(ServerCommand::SendImmediate(
                                    protocol::format_err(e.wire_message()),
                                ));
                                let _ = tokio::time::timeout(
                                    std::time::Duration::from_millis(100),
                                    connection_control.drained(),
                                )
                                .await;
                            }
                            match e {
                                ServerError::Io(ref io_err)
                                    if io_err.kind() == std::io::ErrorKind::UnexpectedEof =>
                                {
                                    debug!(
                                        "[Client {} Reader] Connection closed by peer.",
                                        connection_logic.id
                                    );
                                }
                                ServerError::ClientDisconnected => {
                                    debug!(
                                        "[Client {} Reader] Client disconnected expectedly.",
                                        connection_logic.id
                                    );
                                }
                                _ => error!(
                                    "[Client {} Reader] Error processing connection: {}",
                                    connection_logic.id, e
                                ),
                            }
                        }
                        connection_logic.handler.disconnect(connection_logic.id);
                        if draining {
                            if connection_logic.connect_options.as_ref().is_some_and(|c| c.protocol == Some(1)) {
                                let mut info = (*connection_logic.server_info).clone();
                                info.ldm = Some(true);
                                if let Ok(wire) = info.to_wire_string() {
                                    let _ = connection_control.try_send(ServerCommand::SendImmediate(Bytes::from(wire)));
                                }
                            }
                            connection_control.drained().await;
                            connection_control.close(CloseReason::Disconnected);
                            if !writer_task.is_finished() { let _ = (&mut writer_task).await; }
                        }
                        connection_control.close(CloseReason::Disconnected);
                        // Reader EOF (including a half-close) or writer failure
                        // ends the connection. Never wait for a full output queue
                        // to drain into a peer that has stopped reading.

                        writer_task.abort();
                        registration.close(
                            connection_logic.resources.metrics.elapsed_nanos(),
                            close_reason,
                        );
                        debug!(
                            "[Client {} Reader] Reader task finished.",
                            connection_logic.id
                        );
                    });
                }
                Err(e) => {
                    error!("Failed to accept connection: {}", e);
                }
            }
        }
        self.resources.metrics.ready.store(false, Ordering::Release);
        drop(self.listener);
        shutdown.send_replace(true);
        if let Some(task) = &cluster_task {
            task.abort();
        }
        if let Some(task) = &leafnodes_task {
            task.abort();
        }
        info!(
            grace_ms = self.runtime.config.shutdown_grace_ms,
            "Draining connections"
        );
        let drain = async { while connections.join_next().await.is_some() {} };
        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_millis(self.runtime.config.shutdown_grace_ms)) => {},
            _ = terminate.recv() => {},
            _ = interrupt.recv() => {},
            _ = drain => {},
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
        info!("Server stopped");
        Ok(())
    }
}

struct AbortOnDrop(tokio::task::AbortHandle);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// Extracted logic for processing incoming commands for clarity
struct ClientConnectionLogic<H: NatsServerHandler> {
    id: u64,
    protocol_one: Arc<AtomicBool>,
    resources: Arc<Resources>,
    account_lease: Option<Lease>,
    reader: Reader,
    encrypted: bool,
    send_initial_info: bool,
    // Complete payloads are shared slices of socket-read chunks, avoiding a
    // separate allocation and copy for every published message.
    read_buffer: BytesMut,
    handler: Arc<H>,
    server_info: Arc<ServerInfo>,
    initial_info: Arc<ServerInfo>,
    nonce: Option<String>,
    peer_cert: Option<crate::x509::ClientCertIdentity>,
    connect_options: Option<ConnectOptions>,
    heartbeat: Arc<Heartbeat>,
    security: Arc<Security>,
    accounts: Arc<HashMap<String, Arc<H>>>,
    identity: Option<Arc<Identity>>,
    response_tracker: Option<Arc<ResponseTracker>>,
    authenticated: Arc<tokio::sync::Notify>,
    sender_to_writer: Sender,
    updater: ClientUpdater,
}

impl<H: NatsServerHandler> Drop for ClientConnectionLogic<H> {
    fn drop(&mut self) {
        self.handler.disconnect(self.id);
        self.sender_to_writer.close(CloseReason::Disconnected);
    }
}

type ParsedPub<'a> = (&'a str, Option<&'a str>, usize);

impl<H: NatsServerHandler + Clone> ClientConnectionLogic<H> {
    /// Fast-path inline PUB parser. Parses "PUB <subject> [reply-to] <size>"
    /// directly from bytes without going through the generic parse pipeline.
    /// Returns (subject, reply_to, size) or None if the line is not a PUB command.
    #[inline]
    fn try_parse_pub_fast(line: &[u8]) -> Option<ServerResult<ParsedPub<'_>>> {
        if line.len() < 4
            || !line[..3].eq_ignore_ascii_case(b"PUB")
            || !line[3].is_ascii_whitespace()
        {
            return None;
        }
        if let Some((subject, size)) = protocol::try_parse_pub_simple(&line[4..]) {
            return Some(Ok((subject, None, size)));
        }
        Some(
            std::str::from_utf8(&line[4..])
                .map_err(|_| ServerError::InvalidProtocol("Invalid UTF-8 PUB arguments".into()))
                .and_then(protocol::parse_pub_args),
        )
    }

    async fn read_line_into(&mut self, line_buf: &mut Vec<u8>) -> ServerResult<()> {
        use bytes::Buf;
        let max_control_line = self.resources.settings.max_control_line;
        let handler = &self.handler;
        let len = crate::transport::read_line_len(
            &mut self.reader,
            &mut self.read_buffer,
            max_control_line,
            || handler.flush(),
        )
        .await?;
        line_buf.clear();
        line_buf.extend_from_slice(&self.read_buffer[..len]);
        self.read_buffer.advance(len);
        Ok(())
    }

    /// Processes incoming commands from the client's reader half.
    async fn process_incoming(&mut self) -> ServerResult<()> {
        /// Cooperative yield bounds: keep readers from starving writers sitting
        /// in this worker's LIFO slot for both small (message count) and large
        /// (byte volume) payloads.
        const YIELD_EVERY: usize = 1024;
        const YIELD_BYTES: usize = 128 * 1024;
        if self.send_initial_info {
            let info = self.initial_info.to_wire_string()?;
            self.sender_to_writer
                .send(ServerCommand::Send(Bytes::from(info)))
                .await
                .map_err(|_| ServerError::ClientDisconnected)?;
        }
        let mut processed = 0usize;
        let mut processed_bytes = 0usize;
        let mut line_buf = Vec::with_capacity(256);
        loop {
            self.read_line_into(&mut line_buf).await?;
            let line = line_buf.strip_suffix(b"\n").unwrap_or(&line_buf);
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            // PUB dominates traffic: parse and validate its arguments once
            // instead of also running the generic splitter over the line.
            let fast_pub = Self::try_parse_pub_fast(line);
            let (command, args) = if fast_pub.is_some() {
                (&b"PUB"[..], "")
            } else {
                let (command, args) = protocol::parse_command_line_bytes(line)?;
                let args = std::str::from_utf8(args)
                    .map_err(|_| ServerError::InvalidProtocol("Invalid UTF-8 arguments".into()))?;
                (command, args)
            };
            if self.security.enabled()
                && self.connect_options.is_none()
                && !command.eq_ignore_ascii_case(b"CONNECT")
            {
                return Err(ServerError::InvalidProtocol(
                    "Authorization Violation".into(),
                ));
            }
            let result = if let Some(parsed) = fast_pub {
                let (subject, reply, size) = parsed?;
                processed_bytes += size;
                self.publish(subject, reply, None, size).await
            } else {
                self.handle_command_bytes(command, args).await
            };
            match result {
                Ok(()) => {
                    if self.connect_options.as_ref().is_some_and(|o| o.verbose)
                        && !command.eq_ignore_ascii_case(b"PING")
                        && !command.eq_ignore_ascii_case(b"PONG")
                    {
                        self.handler.flush();
                        self.sender_to_writer
                            .try_send(ServerCommand::Send(Bytes::from_static(b"+OK\r\n")))
                            .map_err(|_| ServerError::ClientDisconnected)?;
                    }
                }
                Err(ServerError::InvalidArgument { argument, .. }) => {
                    if argument.starts_with("Permissions Violation") {
                        self.resources
                            .metrics
                            .permission_errors
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    self.handler.flush();
                    let _ = self.sender_to_writer.try_send(ServerCommand::SendImmediate(
                        protocol::format_err(&argument),
                    ));
                }
                Err(e) => return Err(e),
            }
            processed += 1;
            if processed == YIELD_EVERY || processed_bytes >= YIELD_BYTES {
                self.handler.flush();
                tokio::task::yield_now().await;
                processed = 0;
                processed_bytes = 0;
            }
        }
    }

    async fn publish(
        &mut self,
        subject: &str,
        reply: Option<&str>,
        header_len: Option<usize>,
        size: usize,
    ) -> ServerResult<()> {
        if size > self.server_info.max_payload {
            return Err(ServerError::InvalidProtocol(
                "Maximum Payload Violation".into(),
            ));
        }
        // A body already in the read buffer needs no further memory. Reserve
        // only when the connection must wait for more input, so publishers do
        // not all write the server-wide counter for every message.
        let _input_lease = if self.read_buffer.len() < size + 2 {
            let lease = self.resources.input.borrow_lease(size).ok_or_else(|| {
                self.resources
                    .metrics
                    .input_limit
                    .fetch_add(1, Ordering::Relaxed);
                ServerError::InvalidProtocol("Server Input Buffer Limit Exceeded".into())
            })?;
            self.handler.flush();
            Some(lease)
        } else {
            None
        };
        let body =
            crate::transport::read_payload(&mut self.reader, &mut self.read_buffer, size).await?;
        if self.identity.as_ref().is_some_and(|i| {
            !i.publish.permits(subject)
                && !self
                    .response_tracker
                    .as_ref()
                    .is_some_and(|tracker| tracker.consume(subject))
        }) {
            return Err(ServerError::InvalidArgument {
                command: "PUB".into(),
                argument: format!("Permissions Violation for Publish to {subject}"),
            });
        }
        let options = self.connect_options.as_ref();
        if (self.identity.is_some() || options.is_some_and(|o| o.pedantic))
            && (!protocol::valid_publish_subject(subject)
                || reply.is_some_and(|r| !protocol::valid_publish_subject(r)))
        {
            return Err(ServerError::InvalidArgument {
                command: "PUB".into(),
                argument: "Invalid Publish Subject".into(),
            });
        }
        if let Some(n) = header_len {
            protocol::validate_headers(&body[..n])?;
        }
        let payload = Publication {
            body,
            header_len,
            no_responders: options.is_some_and(|o| o.no_responders == Some(true)),
            origin: crate::command::Origin::Local,
        };
        self.handler
            .handle_pub(self.id, subject, reply, payload, &self.sender_to_writer)
            .await
    }

    /// Zero-allocation version of handle_command that works with byte slices
    async fn handle_command_bytes(
        &mut self,
        command_bytes: &[u8],
        args_str: &str,
    ) -> ServerResult<()> {
        // Only publications batch; anything else observes every earlier delivery.
        if !protocol::command_matches(command_bytes, b"HPUB") {
            self.handler.flush();
            self.updater
                .stats()
                .touch(self.resources.metrics.elapsed_nanos());
        }
        // Use case-insensitive byte comparison instead of string conversion
        if protocol::command_matches(command_bytes, b"CONNECT") {
            let options = protocol::parse_connect_args(args_str)?;
            if options.tls_required && !self.encrypted {
                return Err(ServerError::InvalidProtocol("TLS Required".into()));
            }
            if self.connect_options.is_some() {
                return Err(ServerError::InvalidProtocol("Duplicate CONNECT".into()));
            }
            if options.no_responders == Some(true) && options.headers != Some(true) {
                return Err(ServerError::InvalidProtocol(
                    "no responders requires headers".into(),
                ));
            }
            if !matches!(options.protocol, None | Some(0) | Some(1)) {
                return Err(ServerError::InvalidProtocol(
                    "Unsupported protocol version".into(),
                ));
            }
            let identity = self
                .security
                .authenticate(&options, self.nonce.as_deref(), self.peer_cert.as_ref())
                .await?;
            if self.account_lease.is_none() {
                self.account_lease = Some(
                    self.resources
                        .account(identity.as_ref().map_or("$G", |i| i.account.as_str()))
                        .ok_or_else(|| {
                            ServerError::InvalidProtocol({
                                self.resources
                                    .metrics
                                    .account_limit
                                    .fetch_add(1, Ordering::Relaxed);
                                "Maximum Account Active Connections Exceeded".into()
                            })
                        })?,
                );
            }
            if let Some(identity) = &identity {
                let handler = self
                    .accounts
                    .get(&identity.account)
                    .expect("configured account");
                self.handler = Arc::new((**handler).clone());
                self.handler.attach_stats(self.updater.stats());
                self.handler
                    .set_subscribe_permission(self.id, identity.subscribe.clone());
                if let Some(policy) = identity.allow_responses {
                    let tracker = Arc::new(ResponseTracker::new(policy, identity.publish.clone()));
                    self.handler.set_response_tracker(self.id, tracker.clone());
                    self.response_tracker = Some(tracker);
                }
            }
            let account = identity
                .as_ref()
                .map_or_else(|| "$G".to_owned(), |i| i.account.clone());
            let authorized_user = identity.as_ref().map(|i| i.user.clone());
            self.updater.set_connect(
                options.name.clone(),
                options.lang.clone(),
                options.version.clone(),
                account,
                authorized_user,
            );
            self.identity = identity;
            // Pass the sender clone to the handler
            self.handler
                .handle_connect(self.id, &options, &self.sender_to_writer)
                .await?;
            self.authenticated.notify_one();
            if options.protocol == Some(1) {
                self.protocol_one.store(true, Ordering::Release);
            }
            self.connect_options = Some(options); // Store options after successful handling
        } else if protocol::command_matches(command_bytes, b"PUB") {
            // Fallback PUB path (fast path in process_incoming handles most PUBs)
            let (subject, reply_to, size) = protocol::parse_pub_args(args_str)?;
            self.publish(subject, reply_to, None, size).await?;
        } else if protocol::command_matches(command_bytes, b"HPUB") {
            let (subject, reply_to, header_len, size) = protocol::parse_hpub_args(args_str)?;
            self.publish(subject, reply_to, Some(header_len), size)
                .await?;
        } else if protocol::command_matches(command_bytes, b"SUB") {
            let (subject, queue_group, sid) = protocol::parse_sub_args(args_str)?;
            if self
                .identity
                .as_ref()
                .is_some_and(|i| !i.subscribe.permits(subject, queue_group))
            {
                let argument = match queue_group {
                    Some(queue) => {
                        format!(
                            "Permissions Violation for Subscription to {subject} using queue {queue}"
                        )
                    }
                    None => format!("Permissions Violation for Subscription to {subject}"),
                };
                return Err(ServerError::InvalidArgument {
                    command: "SUB".into(),
                    argument,
                });
            }
            self.handler
                .handle_sub(self.id, subject, queue_group, sid, &self.sender_to_writer)
                .await?;
        } else if protocol::command_matches(command_bytes, b"UNSUB") {
            let (sid, max_msgs) = protocol::parse_unsub_args(args_str)?;
            self.handler
                .handle_unsub(self.id, sid, max_msgs, &self.sender_to_writer)
                .await?;
        } else if protocol::command_matches(command_bytes, b"PING") {
            if !args_str.is_empty() {
                warn!(
                    "[Client {}] PING received with unexpected arguments: '{}'",
                    self.id, args_str
                );
            }
            self.handler
                .handle_ping(self.id, &self.sender_to_writer)
                .await?;
            // Echo controls self-published messages, never protocol keepalives.
            self.sender_to_writer
                .send(ServerCommand::SendImmediate(Bytes::from_static(
                    b"PONG\r\n",
                )))
                .await
                .map_err(|_| ServerError::ClientDisconnected)?;
        } else if protocol::command_matches(command_bytes, b"PONG") {
            self.heartbeat.pong();
            if !args_str.is_empty() {
                warn!(
                    "[Client {}] PONG received with unexpected arguments: '{}'",
                    self.id, args_str
                );
            }
            self.handler
                .handle_pong(self.id, &self.sender_to_writer)
                .await?;
        } else {
            let command_str = String::from_utf8_lossy(command_bytes);
            warn!(
                "[Client {}] Received unknown command: {}",
                self.id, command_str
            );
            return Err(ServerError::InvalidCommand(format!(
                "Unknown command: {}",
                command_str
            ))); // Return error to send -ERR
        }
        Ok(()) // Command handled successfully (at least by the parser/dispatcher)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outbound::Limits;
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncReadExt, AsyncWrite};

    #[derive(Clone, Default)]
    struct RecordingWriter(
        Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
        Arc<std::sync::Mutex<Vec<usize>>>,
    );
    impl AsyncWrite for RecordingWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            // Short writes exercise write_all's progress handling as well.
            self.1.lock().unwrap().push(buf.len());
            let n = buf.len().min(7);
            self.0.lock().unwrap().push(buf[..n].to_vec());
            Poll::Ready(Ok(n))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn writer_flushes_partial_batch_without_waiting_for_more_commands() {
        let (tx, mut rx) = outbound::test_channel(8);
        let (writer, mut reader) = tokio::io::duplex(128);
        let task =
            tokio::spawn(async move { write_commands(writer, &mut rx, 65536).await.unwrap() });
        tx.send(ServerCommand::Send(Bytes::from_static(b"INFO {}\r\n")))
            .await
            .unwrap();
        let mut bytes = [0; 9];
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            reader.read_exact(&mut bytes),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&bytes, b"INFO {}\r\n");
        drop(tx);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn writer_preserves_frames_across_short_writes_and_shutdown() {
        let (tx, mut rx) = outbound::test_channel(8);
        let writer = RecordingWriter::default();
        tx.send(ServerCommand::Send(Bytes::from_static(b"1234567890123456")))
            .await
            .unwrap();
        tx.send(ServerCommand::SendImmediate(Bytes::from_static(
            b"PONG\r\n",
        )))
        .await
        .unwrap();
        drop(tx);
        write_commands(writer.clone(), &mut rx, 8).await.unwrap();
        let bytes: Vec<_> = writer.0.lock().unwrap().iter().flatten().copied().collect();
        assert_eq!(&bytes, b"1234567890123456PONG\r\n");
        assert!(*writer.1.lock().unwrap().iter().max().unwrap() <= 16);
    }
    #[tokio::test]
    async fn stalled_partial_write_times_out_and_closes_connection() {
        let (tx, mut rx) = outbound::channel(
            0,
            Limits {
                write_deadline: std::time::Duration::from_millis(20),
                ..Limits::default()
            },
        );
        let (writer, _reader) = tokio::io::duplex(4);
        tx.try_send(ServerCommand::Send(Bytes::from_static(b"123456789")))
            .unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            write_commands(writer, &mut rx, 65536),
        )
        .await
        .unwrap();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(
            tx.try_send(ServerCommand::Send(Bytes::new())),
            Err(CloseReason::WriteDeadline)
        );
    }

    #[tokio::test]
    async fn temporarily_paused_reader_resumes_without_loss() {
        let (tx, mut rx) = outbound::channel(
            0,
            Limits {
                write_deadline: std::time::Duration::from_secs(1),
                ..Limits::default()
            },
        );
        let (writer, mut reader) = tokio::io::duplex(4);
        tx.try_send(ServerCommand::Send(Bytes::from_static(b"123456789")))
            .unwrap();
        let task = tokio::spawn(async move { write_commands(writer, &mut rx, 65536).await });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let mut bytes = [0; 9];
        reader.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"123456789");
        tx.try_send(ServerCommand::SendImmediate(Bytes::from_static(
            b"PONG\r\n",
        )))
        .unwrap();
        let mut pong = [0; 6];
        reader.read_exact(&mut pong).await.unwrap();
        assert_eq!(&pong, b"PONG\r\n");
        drop(tx);
        task.await.unwrap().unwrap();
    }

    #[test]
    fn wire_budget_matches_encoded_frames() {
        for size in [0, 1, 9, 10, 99, 100, 1024, 1048576] {
            for reply_to in [None, Some(Bytes::from_static(b"reply.subject"))] {
                let cmd = ServerCommand::SendMessage {
                    header_prefix: Bytes::from_static(b"MSG subject 123 "),
                    reply_to,
                    header_len: None,
                    payload_len: size,
                    payload: Bytes::from(vec![b'x'; size]),
                };
                let expected = cmd.wire_len();
                let mut encoded = Vec::new();
                cmd.encode(&mut encoded);
                assert_eq!(expected, encoded.len());
            }
        }
    }
    #[test]
    fn header_wire_budget_includes_both_lengths_and_prefix() {
        let cmd = ServerCommand::SendMessage {
            header_prefix: Bytes::from_static(b"MSG a 1 "),
            reply_to: None,
            header_len: Some(12),
            payload_len: 13,
            payload: Bytes::from_static(b"NATS/1.0\r\n\r\nx"),
        };
        let n = cmd.wire_len();
        let mut encoded = Vec::new();
        cmd.encode(&mut encoded);
        assert_eq!(encoded, b"HMSG a 1 12 13\r\nNATS/1.0\r\n\r\nx\r\n");
        assert_eq!(encoded.len(), n);
    }
    struct StalledFlush;
    impl AsyncWrite for StalledFlush {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    #[tokio::test]
    async fn write_deadline_covers_buffered_transport_flush() {
        let (tx, mut rx) = outbound::channel(
            0,
            Limits {
                write_deadline: std::time::Duration::from_millis(20),
                ..Limits::default()
            },
        );
        tx.try_send(ServerCommand::Send(Bytes::from_static(b"x")))
            .unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            write_commands(StalledFlush, &mut rx, 65536),
        )
        .await
        .unwrap();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(
            tx.try_send(ServerCommand::Send(Bytes::new())),
            Err(CloseReason::WriteDeadline)
        );
    }

    #[derive(Clone)]
    struct VectoredShortWriter {
        out: Arc<std::sync::Mutex<Vec<u8>>>,
        vectored_calls: Arc<std::sync::atomic::AtomicUsize>,
        max_per_call: usize,
        pending_every: usize,
        polls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl VectoredShortWriter {
        fn new(max_per_call: usize, pending_every: usize) -> Self {
            Self {
                out: Arc::new(std::sync::Mutex::new(Vec::new())),
                vectored_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                max_per_call,
                pending_every,
                polls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }
        }
    }

    impl AsyncWrite for VectoredShortWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let n = buf.len().min(self.max_per_call);
            self.out.lock().unwrap().extend_from_slice(&buf[..n]);
            Poll::Ready(Ok(n))
        }
        fn poll_write_vectored(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bufs: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let poll = self.polls.fetch_add(1, Ordering::Relaxed);
            if self.pending_every > 0 && poll.is_multiple_of(self.pending_every) {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.vectored_calls.fetch_add(1, Ordering::Relaxed);
            let mut remaining = self.max_per_call;
            let mut written = 0usize;
            let mut out = self.out.lock().unwrap();
            for slice in bufs {
                if remaining == 0 {
                    break;
                }
                let take = slice.len().min(remaining);
                out.extend_from_slice(&slice[..take]);
                written += take;
                remaining -= take;
            }
            Poll::Ready(Ok(written))
        }
        fn is_write_vectored(&self) -> bool {
            true
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn write_commands_vectored_frame_handles_short_writes_and_overflow_iov() {
        // 80 messages => 161 slices (> MAX_IOV = 128), split by short partial writes
        // and interspersed Poll::Pending wakeups.
        let (tx, mut rx) = outbound::test_channel(1024);
        let mut batch = outbound::Batch::default();
        let mut expected = Vec::new();
        for i in 0..80u8 {
            let payload = vec![b'A' + (i % 26); 600 + (i as usize % 7)];
            crate::command::encode_message(&mut expected, b"MSG t 1 ", None, None, &payload);
            batch.push_message_bytes(b"MSG t 1 ", None, None, Bytes::from(payload));
        }
        tx.try_send_batch(&mut batch).unwrap();
        let pong = b"PONG\r\n";
        expected.extend_from_slice(pong);
        tx.try_send(ServerCommand::SendImmediate(Bytes::from_static(pong)))
            .unwrap();
        drop(tx);

        let writer = VectoredShortWriter::new(37, 5);
        write_commands(writer.clone(), &mut rx, 128 * 1024)
            .await
            .unwrap();
        assert_eq!(*writer.out.lock().unwrap(), expected);
        assert!(writer.vectored_calls.load(Ordering::Relaxed) > 1);
    }

    #[tokio::test]
    async fn write_commands_vectored_frame_falls_back_when_writer_not_vectored() {
        let (tx, mut rx) = outbound::test_channel(64);
        let mut batch = outbound::Batch::default();
        let mut expected = Vec::new();
        for i in 0..3u8 {
            let payload = vec![b'0' + i; 512];
            crate::command::encode_message(&mut expected, b"MSG a 1 ", None, None, &payload);
            batch.push_message_bytes(b"MSG a 1 ", None, None, Bytes::from(payload));
        }
        tx.try_send_batch(&mut batch).unwrap();
        drop(tx);

        let writer = RecordingWriter::default();
        write_commands(writer.clone(), &mut rx, 65536)
            .await
            .unwrap();
        let bytes: Vec<_> = writer.0.lock().unwrap().iter().flatten().copied().collect();
        assert_eq!(bytes, expected);
    }
}
