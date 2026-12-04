use crate::cluster::Cluster;
use crate::command::{Publication, ServerCommand};
use crate::dispatch_cache::DispatchCache;
use crate::error::{ServerError, ServerResult};
use crate::monitor_state::{ConnStats, SubSnapshot, SublistStats};
use crate::outbound::Sender;
use crate::protocol::{self, ConnectOptions};
use crate::resources::Resources;
use crate::security::{ResponseTracker, SubscribePermission};
use ahash::AHashMap;
use bytes::Bytes;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

/// Trait defining the callbacks for handling NATS client commands.
/// Implement this trait to define the server's behavior.
///
/// Uses native async fn in traits (Rust 2024 edition) to avoid
/// the per-call Box allocation imposed by #[async_trait].
pub trait NatsServerHandler: Send + Sync + 'static {
    /// A fresh routing table for `account`, sharing resources and cluster.
    fn isolated(&self, account: &str) -> Self
    where
        Self: Sized;
    fn set_subscribe_permission(&self, client_id: u64, permission: Arc<SubscribePermission>);
    fn set_response_tracker(&self, client_id: u64, tracker: Arc<ResponseTracker>);
    /// Remote interest learned from a route (`RS+`). Deliveries to it are
    /// encoded as routed messages on `sender`.
    fn route_subscribe(
        &self,
        route_id: u64,
        subject: &str,
        queue: Option<&str>,
        weight: u32,
        sender: &Sender,
    ) -> ServerResult<()>;
    /// Remote interest withdrawn by a route (`RS-`).
    fn route_unsubscribe(&self, route_id: u64, subject: &str, queue: Option<&str>);
    /// Send this account's current local interest to a newly connected route.
    fn send_interest(&self, sender: &Sender);
    /// Register an established leafnode connection for this account and send
    /// the initial loop-detection and interest snapshot on `sender`.
    fn leaf_register(&self, leaf_id: u64, origin_cluster: Option<Arc<str>>, sender: &Sender);
    /// Remote interest learned from a leafnode (`LS+`). Returns an error on
    /// invalid syntax or when this account's loop-detection subject returns.
    fn leaf_subscribe(
        &self,
        leaf_id: u64,
        subject: &str,
        queue: Option<&str>,
        weight: u32,
        sender: &Sender,
    ) -> ServerResult<()>;
    /// Remote interest withdrawn by a leafnode (`LS-`).
    fn leaf_unsubscribe(&self, leaf_id: u64, subject: &str, queue: Option<&str>);
    /// Called when a client issues a CONNECT command.
    fn handle_connect(
        &self,
        client_id: u64,
        options: &ConnectOptions,
        sender: &Sender,
    ) -> impl Future<Output = ServerResult<()>> + Send;

    /// Called when a client issues a PUB command.
    fn handle_pub(
        &self,
        client_id: u64,
        subject: &str,
        reply_to: Option<&str>,
        payload: Publication,
        sender: &Sender,
    ) -> impl Future<Output = ServerResult<()>> + Send;

    /// Called when a client issues a SUB command.
    fn handle_sub(
        &self,
        client_id: u64,
        subject: &str,
        queue_group: Option<&str>,
        sid: &str,
        sender: &Sender,
    ) -> impl Future<Output = ServerResult<()>> + Send;

    /// Called when a client issues an UNSUB command.
    fn handle_unsub(
        &self,
        client_id: u64,
        sid: &str,
        max_msgs: Option<u64>,
        sender: &Sender,
    ) -> impl Future<Output = ServerResult<()>> + Send;

    /// Called when a client issues a PING command.
    fn handle_ping(
        &self,
        client_id: u64,
        sender: &Sender,
    ) -> impl Future<Output = ServerResult<()>> + Send;

    /// Called when a client issues a PONG command.
    fn handle_pong(
        &self,
        client_id: u64,
        sender: &Sender,
    ) -> impl Future<Output = ServerResult<()>> + Send;

    /// Attach per-connection inbound stats flushed alongside metrics batches.
    fn attach_stats(&self, _stats: Arc<ConnStats>) {}
    /// Called when a client connection is closed (normally or due to error).
    fn disconnect(&self, client_id: u64);
    /// Hand any locally batched deliveries to their recipient and publish
    /// counters. Called before the connection blocks on input, before any
    /// non-publish command, and before output to the publisher itself, so
    /// batching never reorders a publisher's own wire sequence.
    fn flush(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SubKind {
    Local,
    Route,
    Leaf,
}

/// Field order is fixed so the per-delivery counter, which every publisher
/// to this subscription bumps, never shares a cache line with the fields
/// those publishers only read: the read-mostly block comes first, then at
/// least 64 bytes of fields untouched per message, then the counter.
#[derive(Debug)]
#[repr(C)]
struct Subscription {
    // Read on every delivery.
    client_id: u64,
    limit: AtomicU64,
    echo: Arc<AtomicBool>,
    headers: Arc<AtomicBool>,
    sender: Sender,
    response_tracker: Option<Arc<ResponseTracker>>,
    /// Queue members behind a route or leaf subscription, as advertised by
    /// `RS+` or `LS+`. Local subscriptions weigh one.
    weight: AtomicU32,
    active: AtomicBool,
    kind: SubKind,
    // Not touched per message; spaces the counter away from the block above.
    id: u64,
    permission: Option<Arc<SubscribePermission>>,
    sid: String,
    subject: String,
    // Written on every delivery.
    delivered: AtomicU64,
    queue: Option<String>,
    /// Remote cluster name for leafnode subscriptions, used to avoid echoing
    /// interest or messages back to the same remote cluster.
    origin_cluster: Option<Arc<str>>,
}

impl Subscription {
    fn reserve(&self, publisher: u64) -> Option<bool> {
        if !self.active.load(Ordering::Acquire)
            || (self.client_id == publisher && !self.echo.load(Ordering::Relaxed))
        {
            return None;
        }
        let n = self.delivered.fetch_add(1, Ordering::Relaxed);
        let limit = self.limit.load(Ordering::Acquire);
        if n >= limit {
            return None;
        }
        Some(n + 1 == limit)
    }
}

#[derive(Debug)]
struct SubscriberDispatch {
    subscription: Arc<Subscription>,
    header: Bytes,
}

#[derive(Debug, Default)]
struct QueueDispatch {
    name: String,
    /// Local members.
    members: Vec<SubscriberDispatch>,
    /// Routes with members of this group as (route, queue) indices into the
    /// plan's routes. Each counts its advertised weight when a local or leaf
    /// publication selects one member across the cluster.
    remotes: Vec<(usize, usize)>,
    /// Leafnodes with members of this group as (leaf, queue) indices into the
    /// plan's leaves. Selected only when no local or cluster member exists.
    leaves: Vec<(usize, usize)>,
    next: AtomicUsize,
}

/// One routed message per publication reaches each route with any interest.
#[derive(Debug)]
struct RouteDispatch {
    /// `RMSG <account> <subject> `; the reply field carries queue names.
    header: Bytes,
    /// `MSG <account> <subject> `: with the encoder's `H` prefix this is the
    /// `HMSG` form nats-server uses for routed messages with headers.
    header_with_headers: Bytes,
    sender: Sender,
    plain: Option<Arc<Subscription>>,
    queues: Vec<(String, Arc<Subscription>)>,
}

/// One leafnode message per publication reaches each leafnode with any
/// interest (excluding the sender and its origin cluster).
#[derive(Debug)]
struct LeafDispatch {
    leaf_id: u64,
    origin_cluster: Option<Arc<str>>,
    /// `LMSG <subject> `; the reply field carries queue names.
    header: Bytes,
    /// `MSG <subject> `: with the encoder's `H` prefix this is the `HMSG` form
    /// nats-server uses for leafnode messages with headers.
    header_with_headers: Bytes,
    sender: Sender,
    plain: Option<Arc<Subscription>>,
    queues: Vec<(String, Arc<Subscription>)>,
}

#[derive(Debug, Default)]
struct DispatchPlan {
    broadcast: Vec<SubscriberDispatch>,
    queues: Vec<QueueDispatch>,
    routes: Vec<RouteDispatch>,
    leaves: Vec<LeafDispatch>,
}

/// Interest in one (subject, queue). Most subjects only have local
/// interest, so route and leaf interest live behind an optional box.
#[derive(Debug, Default)]
struct InterestEntry {
    local: usize,
    remote: Option<Box<RemoteInterest>>,
}

#[derive(Debug, Default)]
struct RemoteInterest {
    routes: AHashMap<u64, u32>,
    leaves: AHashMap<u64, (u32, Option<Arc<str>>)>,
}

impl InterestEntry {
    fn routes(&self) -> impl Iterator<Item = (&u64, &u32)> {
        self.remote.iter().flat_map(|r| r.routes.iter())
    }
    fn leaves(&self) -> impl Iterator<Item = (&u64, &(u32, Option<Arc<str>>))> {
        self.remote.iter().flat_map(|r| r.leaves.iter())
    }
    fn has_leaves(&self) -> bool {
        self.remote.as_ref().is_some_and(|r| !r.leaves.is_empty())
    }
    fn remote_mut(&mut self) -> &mut RemoteInterest {
        self.remote.get_or_insert_with(Box::default)
    }
    /// Drops an emptied remote box and reports whether nothing is left.
    fn settle(&mut self) -> bool {
        if self
            .remote
            .as_ref()
            .is_some_and(|r| r.routes.is_empty() && r.leaves.is_empty())
        {
            self.remote = None;
        }
        self.local == 0 && self.remote.is_none()
    }
}

#[derive(Debug)]
struct LeafPeer {
    leaf_id: u64,
    sender: Sender,
    origin_cluster: Option<Arc<str>>,
}

enum InterestDelta {
    LocalAdd,
    LocalRemove,
    RouteSet(u64, u32),
    RouteRemove(u64),
    LeafSet(u64, u32, Option<Arc<str>>),
    LeafRemove(u64),
}

fn same_cluster(a: Option<&str>, b: Option<&str>) -> bool {
    matches!((a, b), (Some(x), Some(y)) if x == y)
}

#[derive(Debug)]
struct RoutingTable {
    next_id: u64,
    // Index subscription IDs, not client IDs: overlapping subscriptions must
    // each receive a delivery and each SID has its own lifetime and counter.
    index: submap::SubMap<u64>,
    subscriptions: AHashMap<u64, Arc<Subscription>>,
    by_client: AHashMap<u64, AHashMap<String, u64>>,
    echo: AHashMap<u64, Arc<AtomicBool>>,
    headers: AHashMap<u64, Arc<AtomicBool>>,
    permissions: AHashMap<u64, Arc<SubscribePermission>>,
    response_trackers: AHashMap<u64, Arc<ResponseTracker>>,
    resources: Arc<Resources>,
    account: Arc<str>,
    cluster: Option<Arc<Cluster>>,
    /// Interest per (subject, queue) across local clients, cluster routes, and
    /// leafnodes. Transitions drive `RS+`/`RS-` and `LS+`/`LS-` updates.
    interest: AHashMap<(String, Option<String>), InterestEntry>,
    /// Active leafnode connections bound to this account.
    leaves: AHashMap<u64, LeafPeer>,
    /// Unique `$LDS.<id>` loop-detection subject advertised to leafnodes.
    loop_subject: String,
    inserts: u64,
    removes: u64,
}

impl RoutingTable {
    fn new(resources: Arc<Resources>, account: Arc<str>, cluster: Option<Arc<Cluster>>) -> Self {
        Self {
            resources,
            account,
            cluster,
            interest: AHashMap::new(),
            inserts: 0,
            removes: 0,
            leaves: AHashMap::new(),
            loop_subject: format!("$LDS.{}", uuid::Uuid::new_v4().simple()),
            next_id: 1,
            index: submap::SubMap::new()
                .separator('.')
                .wildcard(">")
                .match_any("*"),
            subscriptions: AHashMap::new(),
            by_client: AHashMap::new(),
            echo: AHashMap::new(),
            headers: AHashMap::new(),
            permissions: AHashMap::new(),
            response_trackers: AHashMap::new(),
        }
    }

    fn route_weight(entry: &InterestEntry, queue: Option<&str>) -> usize {
        if queue.is_some() {
            if entry.local > 0 {
                entry.local
            } else {
                entry.leaves().map(|(_, (w, _))| *w as usize).sum()
            }
        } else {
            usize::from(entry.local > 0 || entry.has_leaves())
        }
    }

    fn leaf_weight_for(
        entry: &InterestEntry,
        peer: &LeafPeer,
        subject: &str,
        queue: Option<&str>,
    ) -> usize {
        // Loop-detection subjects propagate to every other leafnode regardless
        // of origin cluster so direct and multi-hop loops are always caught.
        let is_lds = subject.starts_with("$LDS.");
        let route_total: usize = entry.routes().map(|(_, &w)| w as usize).sum();
        let other_leaves: usize = entry
            .leaves()
            .filter(|&(&lid, (_, src_cluster))| {
                lid != peer.leaf_id
                    && (is_lds
                        || !same_cluster(src_cluster.as_deref(), peer.origin_cluster.as_deref()))
            })
            .map(|(_, (w, _))| *w as usize)
            .sum();
        let total = entry.local + route_total + other_leaves;
        if queue.is_some() {
            total
        } else {
            usize::from(total > 0)
        }
    }

    fn remove(&mut self, id: u64) -> bool {
        let Some(sub) = self.subscriptions.remove(&id) else {
            return false;
        };
        self.removes += 1;
        self.resources.subscriptions.fetch_sub(1, Ordering::Relaxed);
        sub.active.store(false, Ordering::Release);
        self.index.unregister_client(&id);
        if let Some(sids) = self.by_client.get_mut(&sub.client_id) {
            sids.remove(&sub.sid);
            if sids.is_empty() {
                self.by_client.remove(&sub.client_id);
            }
        }
        let delta = match sub.kind {
            SubKind::Local => InterestDelta::LocalRemove,
            SubKind::Route => InterestDelta::RouteRemove(sub.client_id),
            SubKind::Leaf => InterestDelta::LeafRemove(sub.client_id),
        };
        self.update_interest(&sub.subject, sub.queue.as_deref(), delta);
        true
    }

    /// Update interest for `(subject, queue)` and propagate transitions to
    /// cluster routes (`RS+`/`RS-`) and leafnodes (`LS+`/`LS-`). Called under
    /// the write lock so updates reach every peer in table order.
    fn update_interest(&mut self, subject: &str, queue: Option<&str>, delta: InterestDelta) {
        let key = (subject.to_owned(), queue.map(str::to_owned));
        let prev_route = self
            .interest
            .get(&key)
            .map_or(0, |e| Self::route_weight(e, queue));
        let prev_leaves: Vec<(u64, usize)> = if self.leaves.is_empty() {
            Vec::new()
        } else {
            self.leaves
                .values()
                .map(|peer| {
                    let w = self
                        .interest
                        .get(&key)
                        .map_or(0, |e| Self::leaf_weight_for(e, peer, subject, queue));
                    (peer.leaf_id, w)
                })
                .collect()
        };

        let remove_entry = match delta {
            InterestDelta::LocalAdd => {
                self.interest.entry(key.clone()).or_default().local += 1;
                false
            }
            InterestDelta::LocalRemove => {
                let Some(entry) = self.interest.get_mut(&key) else {
                    return;
                };
                entry.local = entry.local.saturating_sub(1);
                entry.settle()
            }
            InterestDelta::RouteSet(route_id, weight) => {
                self.interest
                    .entry(key.clone())
                    .or_default()
                    .remote_mut()
                    .routes
                    .insert(route_id, weight);
                false
            }
            InterestDelta::RouteRemove(route_id) => {
                let Some(entry) = self.interest.get_mut(&key) else {
                    return;
                };
                if let Some(remote) = entry.remote.as_mut() {
                    remote.routes.remove(&route_id);
                }
                entry.settle()
            }
            InterestDelta::LeafSet(leaf_id, weight, origin_cluster) => {
                self.interest
                    .entry(key.clone())
                    .or_default()
                    .remote_mut()
                    .leaves
                    .insert(leaf_id, (weight, origin_cluster));
                false
            }
            InterestDelta::LeafRemove(leaf_id) => {
                let Some(entry) = self.interest.get_mut(&key) else {
                    return;
                };
                if let Some(remote) = entry.remote.as_mut() {
                    remote.leaves.remove(&leaf_id);
                }
                entry.settle()
            }
        };
        if remove_entry {
            self.interest.remove(&key);
        }

        let new_route = self
            .interest
            .get(&key)
            .map_or(0, |e| Self::route_weight(e, queue));
        if new_route != prev_route
            && let Some(cluster) = &self.cluster
        {
            cluster.broadcast(crate::cluster::interest_frame(
                &self.account,
                subject,
                queue,
                new_route,
            ));
        }

        for (leaf_id, prev_w) in prev_leaves {
            let Some(peer) = self.leaves.get(&leaf_id) else {
                continue;
            };
            let new_w = self
                .interest
                .get(&key)
                .map_or(0, |e| Self::leaf_weight_for(e, peer, subject, queue));
            if new_w != prev_w {
                let frame = protocol::leaf_interest_frame(subject, queue, new_w);
                let _ = peer.sender.try_send(ServerCommand::Send(frame));
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn insert(
        &mut self,
        client_id: u64,
        subject: &str,
        queue: Option<&str>,
        sid: &str,
        sender: &Sender,
        kind: SubKind,
        weight: u32,
        origin_cluster: Option<Arc<str>>,
    ) {
        let id = self.next_id;
        self.next_id += 1;
        let is_remote = kind != SubKind::Local;
        let echo = self
            .echo
            .entry(client_id)
            .or_insert_with(|| Arc::new(AtomicBool::new(true)))
            .clone();
        let headers = self
            .headers
            .entry(client_id)
            .or_insert_with(|| Arc::new(AtomicBool::new(is_remote)))
            .clone();
        let sub = Arc::new(Subscription {
            id,
            client_id,
            sid: sid.into(),
            subject: subject.into(),
            queue: queue.map(str::to_owned),
            sender: sender.clone(),
            echo,
            headers,
            permission: self.permissions.get(&client_id).cloned(),
            response_tracker: if is_remote {
                None
            } else {
                self.response_trackers.get(&client_id).cloned()
            },
            kind,
            origin_cluster: origin_cluster.clone(),
            weight: AtomicU32::new(weight),
            active: AtomicBool::new(true),
            delivered: AtomicU64::new(0),
            limit: AtomicU64::new(u64::MAX),
        });
        self.index.register_client(&id);
        self.index.subscribe(subject, &id);
        self.subscriptions.insert(id, sub);
        self.inserts += 1;
        self.resources.subscriptions.fetch_add(1, Ordering::Relaxed);
        self.by_client
            .entry(client_id)
            .or_default()
            .insert(sid.into(), id);
        let delta = match kind {
            SubKind::Local => InterestDelta::LocalAdd,
            SubKind::Route => InterestDelta::RouteSet(client_id, weight),
            SubKind::Leaf => InterestDelta::LeafSet(client_id, weight, origin_cluster),
        };
        self.update_interest(subject, queue, delta);
    }
}

/// Route interest is keyed by subject and queue; no client SID exists.
fn route_sid(subject: &str, queue: Option<&str>) -> String {
    match queue {
        Some(queue) => format!("{subject} {queue}"),
        None => subject.to_owned(),
    }
}

/// A dispatch plan taken out of the connection's last-subject slot. Every
/// publisher to a subject shares one plan, so cloning its `Arc` per message
/// would bounce the refcount's cache line between their cores; moving it out
/// and back keeps the hot path free of shared writes. Dropping a lease taken
/// from the slot returns the plan unless the slot moved on to another subject
/// or generation; other leases drop normally, keeping the two-hit policy.
struct PlanLease<'a> {
    handler: &'a ClientHandler,
    subject: &'a str,
    generation: u64,
    plan: Option<Arc<DispatchPlan>>,
    from_slot: bool,
}

impl std::ops::Deref for PlanLease<'_> {
    type Target = DispatchPlan;
    fn deref(&self) -> &DispatchPlan {
        self.plan.as_deref().expect("plan is present until drop")
    }
}

impl Drop for PlanLease<'_> {
    fn drop(&mut self) {
        if !self.from_slot {
            return;
        }
        let mut local = self.handler.local.lock().unwrap();
        if let Some(last) = local.last_dispatch.as_mut()
            && last.plan.is_none()
            && last.generation == self.generation
            && crate::small_copy::str_eq_small(&last.subject, self.subject)
        {
            last.plan = self.plan.take();
        }
    }
}

#[derive(Debug)]
struct LastDispatch {
    subject: String,
    generation: u64,
    plan: Option<Arc<DispatchPlan>>,
}

/// At most 10 ms of measured pressure waits per 1024 publications, shared across recipients.
#[derive(Debug, Default)]
struct StallBudget {
    publications: usize,
    stalled: std::time::Duration,
    metric_publications: u64,
    metric_bytes: u64,
    metric_deliveries: u64,
    metric_delivery_bytes: u64,
    metric_client_publications: u64,
    metric_client_bytes: u64,
    metric_client_deliveries: u64,
    metric_client_delivery_bytes: u64,
}
impl StallBudget {
    fn flush_metrics(
        &mut self,
        metrics: &crate::metrics::Metrics,
        matches: &AtomicU64,
        conn_stats: Option<&ConnStats>,
    ) {
        if self.metric_publications != 0 {
            metrics
                .publications
                .fetch_add(self.metric_publications, Ordering::Relaxed);
            metrics
                .publication_bytes
                .fetch_add(self.metric_bytes, Ordering::Relaxed);
            metrics
                .deliveries
                .fetch_add(self.metric_deliveries, Ordering::Relaxed);
            metrics
                .delivery_bytes
                .fetch_add(self.metric_delivery_bytes, Ordering::Relaxed);
            if self.metric_client_publications != 0 {
                metrics
                    .client_publications
                    .fetch_add(self.metric_client_publications, Ordering::Relaxed);
                metrics
                    .client_publication_bytes
                    .fetch_add(self.metric_client_bytes, Ordering::Relaxed);
            }
            if self.metric_client_deliveries != 0 {
                metrics
                    .client_deliveries
                    .fetch_add(self.metric_client_deliveries, Ordering::Relaxed);
                metrics
                    .client_delivery_bytes
                    .fetch_add(self.metric_client_delivery_bytes, Ordering::Relaxed);
            }
            matches.fetch_add(self.metric_publications, Ordering::Relaxed);
            if let Some(stats) = conn_stats {
                stats.add_in(
                    self.metric_publications,
                    self.metric_bytes,
                    metrics.elapsed_nanos(),
                );
            }
            self.metric_publications = 0;
            self.metric_bytes = 0;
            self.metric_deliveries = 0;
            self.metric_delivery_bytes = 0;
            self.metric_client_publications = 0;
            self.metric_client_bytes = 0;
            self.metric_client_deliveries = 0;
            self.metric_client_delivery_bytes = 0;
        }
    }

    fn finish_publication(&mut self) {
        self.publications += 1;
        if self.publications == 1024 {
            self.publications = 0;
            self.stalled = std::time::Duration::ZERO;
        }
    }

    fn pause_duration(&self) -> Option<std::time::Duration> {
        let remaining = std::time::Duration::from_millis(10).saturating_sub(self.stalled);
        (!remaining.is_zero()).then(|| remaining.min(std::time::Duration::from_millis(2)))
    }

    fn record_pause(&mut self, elapsed: std::time::Duration) {
        self.stalled = self.stalled.saturating_add(elapsed);
    }
}

/// Bound on deliveries held back per connection between flush points. Matches
/// the writer's default batch so one admission fills one socket write.
const BATCH_MESSAGES: usize = 1024;
const BATCH_BYTES: usize = 64 * 1024;

/// Deliveries to one recipient waiting for a flush point. Only subjects whose
/// sole recipient is one plain subscriber or one route batch: fan-out and
/// queue groups admit directly, so a hot single-consumer queue costs one
/// critical section per input chunk instead of one per message, without
/// adding per-recipient bookkeeping.
#[derive(Debug, Default)]
struct PendingDeliveries {
    recipient: Option<Recipient>,
    batch: crate::outbound::Batch,
}

#[derive(Debug)]
enum Recipient {
    Subscriber(Arc<Subscription>),
    Route(Sender),
}

impl Recipient {
    fn sender(&self) -> &Sender {
        match self {
            Self::Subscriber(sub) => &sub.sender,
            Self::Route(sender) => sender,
        }
    }
}

impl PendingDeliveries {
    /// Admit held deliveries. On rejection, return the subscription to remove
    /// (`None` for a route, which closes itself).
    fn flush(&mut self) -> Result<(), Option<u64>> {
        let Some(recipient) = self.recipient.as_ref() else {
            return Ok(());
        };
        if self.batch.is_empty() || recipient.sender().try_send_batch(&mut self.batch).is_ok() {
            return Ok(());
        }
        Err(match self.recipient.take() {
            Some(Recipient::Subscriber(sub)) => Some(sub.id),
            _ => None,
        })
    }
}

/// Per-connection mutable state kept under one lock so the unpressured
/// single-recipient fast path takes one mutex acquisition per message instead
/// of four.
#[derive(Debug, Default)]
struct LocalState {
    last_dispatch: Option<LastDispatch>,
    stall_budget: StallBudget,
    pending: PendingDeliveries,
}

#[derive(Debug)]
pub struct ClientHandler {
    routing: Arc<RwLock<RoutingTable>>,
    generation: Arc<AtomicU64>,
    cache: Arc<DispatchCache<DispatchPlan>>,
    matches: Arc<AtomicU64>,
    cache_misses: Arc<AtomicU64>,
    // Each connection gets its own last-subject cache, stall budget, and
    // pending delivery batch.
    local: Mutex<LocalState>,
    conn_stats: OnceLock<Arc<ConnStats>>,
    cache_capacity: usize,
    resources: Arc<Resources>,
    account: Arc<str>,
    cluster: Option<Arc<Cluster>>,
}

impl Clone for ClientHandler {
    fn clone(&self) -> Self {
        Self {
            routing: self.routing.clone(),
            generation: self.generation.clone(),
            cache: self.cache.clone(),
            matches: self.matches.clone(),
            cache_misses: self.cache_misses.clone(),
            local: Mutex::new(LocalState::default()),
            conn_stats: OnceLock::new(),
            resources: self.resources.clone(),
            cache_capacity: self.cache_capacity,
            account: self.account.clone(),
            cluster: self.cluster.clone(),
        }
    }
}

impl ClientHandler {
    #[cfg(test)]
    pub fn new() -> Self {
        Self::with_resources(
            Resources::new(crate::resources::Settings::default()),
            100_000,
        )
    }

    #[cfg(test)]
    pub fn with_resources(resources: Arc<Resources>, capacity: usize) -> Self {
        Self::for_account(resources, capacity, "$G", None)
    }

    pub fn for_account(
        resources: Arc<Resources>,
        capacity: usize,
        account: &str,
        cluster: Option<Arc<Cluster>>,
    ) -> Self {
        let account: Arc<str> = account.into();
        Self {
            routing: Arc::new(RwLock::new(RoutingTable::new(
                resources.clone(),
                account.clone(),
                cluster.clone(),
            ))),
            generation: Arc::new(AtomicU64::new(0)),
            cache: Arc::new(DispatchCache::new(capacity)),
            matches: Arc::new(AtomicU64::new(0)),
            cache_misses: Arc::new(AtomicU64::new(0)),
            local: Mutex::new(LocalState::default()),
            conn_stats: OnceLock::new(),
            resources,
            cache_capacity: capacity,
            account,
            cluster,
        }
    }

    pub fn client_sub_count(&self, client_id: u64) -> usize {
        self.routing
            .read()
            .unwrap()
            .by_client
            .get(&client_id)
            .map_or(0, |sids| sids.len())
    }

    pub fn client_subscriptions(&self, client_id: u64) -> Vec<SubSnapshot> {
        let routing = self.routing.read().unwrap();
        let Some(sids) = routing.by_client.get(&client_id) else {
            return Vec::new();
        };
        let mut out: Vec<SubSnapshot> = sids
            .values()
            .filter_map(|id| routing.subscriptions.get(id))
            .map(|sub| sub_snapshot(&routing.account, sub, client_id))
            .collect();
        out.sort_by(|a, b| a.sid.cmp(&b.sid));
        out
    }

    pub fn all_client_subscriptions(&self, test_subject: Option<&str>) -> Vec<SubSnapshot> {
        let routing = self.routing.read().unwrap();
        let mut out: Vec<SubSnapshot> = routing
            .subscriptions
            .values()
            .filter(|sub| sub.kind == SubKind::Local)
            .filter(|sub| test_subject.is_none_or(|subject| subject_matches(&sub.subject, subject)))
            .map(|sub| sub_snapshot(&routing.account, sub, sub.client_id))
            .collect();
        out.sort_by(|a, b| a.cid.cmp(&b.cid).then_with(|| a.sid.cmp(&b.sid)));
        out
    }

    pub fn route_subscriptions(&self, route_id: u64, rid: u64) -> Vec<SubSnapshot> {
        let routing = self.routing.read().unwrap();
        let Some(sids) = routing.by_client.get(&route_id) else {
            return Vec::new();
        };
        let mut out: Vec<SubSnapshot> = sids
            .values()
            .filter_map(|id| routing.subscriptions.get(id))
            .map(|sub| {
                let mut snap = sub_snapshot(&routing.account, sub, rid);
                snap.sid = format!("R {} {}", routing.account, sub.sid);
                snap
            })
            .collect();
        out.sort_by(|a, b| {
            a.subject
                .cmp(&b.subject)
                .then_with(|| a.qgroup.cmp(&b.qgroup))
        });
        out
    }

    pub fn leaf_subscriptions(&self, leaf_id: u64) -> Vec<String> {
        let routing = self.routing.read().unwrap();
        let Some(sids) = routing.by_client.get(&leaf_id) else {
            return Vec::new();
        };
        let mut out: Vec<String> = sids
            .values()
            .filter_map(|id| routing.subscriptions.get(id))
            .map(|sub| sub.subject.clone())
            .collect();
        out.sort();
        out
    }

    pub fn sublist_stats(&self) -> SublistStats {
        let generation = self.generation.load(Ordering::Acquire);
        let (num_subscriptions, num_inserts, num_removes) = {
            let routing = self.routing.read().unwrap();
            (
                routing.subscriptions.len(),
                routing.inserts,
                routing.removes,
            )
        };
        let (cache_entries_sampled, max_fanout, total_fanout) =
            self.cache.fanout_stats(generation, |plan| {
                plan.broadcast.len()
                    + plan.queues.iter().map(|q| q.members.len()).sum::<usize>()
                    + plan.routes.len()
            });
        SublistStats {
            num_subscriptions,
            num_cache: self.cache.len(),
            num_inserts,
            num_removes,
            num_matches: self.matches.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            cache_entries_sampled,
            max_fanout,
            total_fanout,
        }
    }

    fn invalidate(&self) {
        // Called under the routing write lock. A cache miss holds a read lock
        // through plan construction and insertion, preventing stale fills.
        self.generation.fetch_add(1, Ordering::Release);
    }

    fn remove(&self, id: u64) {
        let mut routing = self.routing.write().unwrap();
        if routing.remove(id) {
            self.invalidate();
        }
    }

    fn dispatches<'a>(&'a self, subject: &'a str) -> PlanLease<'a> {
        let lease = |generation, plan, from_slot| PlanLease {
            handler: self,
            subject,
            generation,
            plan: Some(plan),
            from_slot,
        };
        let generation = self.generation.load(Ordering::Acquire);
        {
            let mut local = self.local.lock().unwrap();
            if let Some(last) = local.last_dispatch.as_mut()
                && last.generation == generation
                && crate::small_copy::str_eq_small(&last.subject, subject)
                && let Some(plan) = last.plan.take()
            {
                return lease(generation, plan, true);
            }
        }
        if let Some(plan) = self.cache.get(subject, generation) {
            self.remember(subject, generation, &plan);
            return lease(generation, plan, false);
        }
        let routing = self.routing.read().unwrap();
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
        let generation = self.generation.load(Ordering::Acquire);
        let mut plan = DispatchPlan::default();
        let mut queues: AHashMap<&str, QueueDispatch> = AHashMap::new();
        let mut routes_by_id: AHashMap<u64, usize> = AHashMap::new();
        let mut leaves_by_id: AHashMap<u64, usize> = AHashMap::new();
        for id in routing.index.get_subscribers(subject) {
            let sub = &routing.subscriptions[&id];
            // submap permits a zero-token trailing wildcard. NATS requires at
            // least one token after the prefix before a terminal `>` can match.
            if !subject_matches(&sub.subject, subject)
                || sub
                    .permission
                    .as_ref()
                    .is_some_and(|p| !p.permits(subject, sub.queue.as_deref()))
            {
                continue;
            }
            match sub.kind {
                SubKind::Route => {
                    let route = *routes_by_id.entry(sub.client_id).or_insert_with(|| {
                        plan.routes.push(RouteDispatch {
                            header: Bytes::from(format!("RMSG {} {subject} ", routing.account)),
                            header_with_headers: Bytes::from(format!(
                                "MSG {} {subject} ",
                                routing.account
                            )),
                            sender: sub.sender.clone(),
                            plain: None,
                            queues: Vec::new(),
                        });
                        plan.routes.len() - 1
                    });
                    let dispatch = &mut plan.routes[route];
                    match sub.queue.as_deref() {
                        Some(queue) => {
                            dispatch.queues.push((queue.to_owned(), sub.clone()));
                            queues
                                .entry(queue)
                                .or_insert_with(|| QueueDispatch {
                                    name: queue.to_owned(),
                                    ..QueueDispatch::default()
                                })
                                .remotes
                                .push((route, dispatch.queues.len() - 1));
                        }
                        None => dispatch.plain = Some(sub.clone()),
                    }
                }
                SubKind::Leaf => {
                    let leaf = *leaves_by_id.entry(sub.client_id).or_insert_with(|| {
                        plan.leaves.push(LeafDispatch {
                            leaf_id: sub.client_id,
                            origin_cluster: sub.origin_cluster.clone(),
                            header: Bytes::from(format!("LMSG {subject} ")),
                            header_with_headers: Bytes::from(format!("MSG {subject} ")),
                            sender: sub.sender.clone(),
                            plain: None,
                            queues: Vec::new(),
                        });
                        plan.leaves.len() - 1
                    });
                    let dispatch = &mut plan.leaves[leaf];
                    match sub.queue.as_deref() {
                        Some(queue) => {
                            dispatch.queues.push((queue.to_owned(), sub.clone()));
                            queues
                                .entry(queue)
                                .or_insert_with(|| QueueDispatch {
                                    name: queue.to_owned(),
                                    ..QueueDispatch::default()
                                })
                                .leaves
                                .push((leaf, dispatch.queues.len() - 1));
                        }
                        None => dispatch.plain = Some(sub.clone()),
                    }
                }
                SubKind::Local => {
                    let dispatch = SubscriberDispatch {
                        subscription: sub.clone(),
                        header: protocol::format_msg_header_prefix(subject, &sub.sid),
                    };
                    if let Some(queue) = sub.queue.as_deref() {
                        queues
                            .entry(queue)
                            .or_insert_with(|| QueueDispatch {
                                name: queue.to_owned(),
                                ..QueueDispatch::default()
                            })
                            .members
                            .push(dispatch);
                    } else {
                        plan.broadcast.push(dispatch);
                    }
                }
            }
        }
        plan.queues = queues.into_values().collect();
        let plan = Arc::new(plan);
        self.cache.insert(subject, generation, plan.clone());
        self.remember(subject, generation, &plan);
        lease(generation, plan, false)
    }

    fn remember(&self, subject: &str, generation: u64, plan: &Arc<DispatchPlan>) {
        let mut local = self.local.lock().unwrap();
        match local.last_dispatch.as_mut() {
            Some(last)
                if last.generation == generation
                    && crate::small_copy::str_eq_small(&last.subject, subject) =>
            {
                last.plan = Some(plan.clone());
            }
            Some(last) => {
                last.subject.clear();
                last.subject.push_str(subject);
                last.generation = generation;
                last.plan = None;
            }
            None => {
                local.last_dispatch = Some(LastDispatch {
                    subject: subject.into(),
                    generation,
                    plan: None,
                })
            }
        }
    }

    fn deliver(
        &self,
        dispatch: &SubscriberDispatch,
        publisher: u64,
        reply: &Option<Bytes>,
        body: &mut Bytes,
        payload_header_len: Option<usize>,
        batch: bool,
    ) -> Option<usize> {
        let sub = &dispatch.subscription;
        let last = sub.reserve(publisher)?;
        let header_len = payload_header_len.filter(|_| sub.headers.load(Ordering::Relaxed));
        // A legacy recipient gets the payload without the header block.
        let skip = if header_len.is_none() {
            payload_header_len.unwrap_or(0)
        } else {
            0
        };
        let delivered_len = body.len().saturating_sub(skip);
        // Over-limit admission closes the entire subscriber connection. No
        // admission waits on queue space; bounded pressure waits happen beforehand.
        let sent = if batch {
            // Single recipient: move `body` without touching its refcount.
            let body = if skip == 0 {
                std::mem::take(body)
            } else {
                std::mem::take(body).split_off(skip)
            };
            self.enqueue(sub, |frame| {
                frame.push_message_bytes(&dispatch.header, reply.as_deref(), header_len, body)
            })
        } else {
            let body = body.slice(skip..);
            sub.sender
                .try_send_with_pressure(ServerCommand::SendMessage {
                    header_prefix: dispatch.header.clone(),
                    reply_to: reply.clone(),
                    header_len,
                    payload_len: body.len(),
                    payload: body,
                })
                .is_ok()
        };
        if sent
            && let Some(reply_bytes) = reply
            && let Some(tracker) = &sub.response_tracker
            && let Ok(reply_str) = std::str::from_utf8(reply_bytes)
        {
            tracker.record(reply_str);
        }
        if last || !sent {
            self.remove(sub.id);
        }
        sent.then_some(delivered_len)
    }

    /// Hold a delivery in this connection's batch; switching recipients or
    /// reaching the batch bound admits the held commands first.
    fn enqueue(
        &self,
        sub: &Arc<Subscription>,
        push: impl FnOnce(&mut crate::outbound::Batch),
    ) -> bool {
        self.enqueue_to(
            |r| matches!(r, Recipient::Subscriber(held) if Arc::ptr_eq(held, sub)),
            || Recipient::Subscriber(sub.clone()),
            push,
        )
    }

    /// Hold a forwarded message for a route that is the subject's only recipient.
    fn enqueue_route(
        &self,
        sender: &Sender,
        push: impl FnOnce(&mut crate::outbound::Batch),
    ) -> bool {
        self.enqueue_to(
            |r| matches!(r, Recipient::Route(held) if held.same_channel(sender)),
            || Recipient::Route(sender.clone()),
            push,
        )
    }

    fn enqueue_to(
        &self,
        is_current: impl FnOnce(&Recipient) -> bool,
        recipient: impl FnOnce() -> Recipient,
        push: impl FnOnce(&mut crate::outbound::Batch),
    ) -> bool {
        let mut local = self.local.lock().unwrap();
        let pending = &mut local.pending;
        let mut switched_remove = None;
        if !pending.recipient.as_ref().is_some_and(is_current) {
            if let Err(Some(id)) = pending.flush() {
                switched_remove = Some(id);
            }
            pending.recipient = Some(recipient());
        }
        push(&mut pending.batch);
        let outcome =
            if pending.batch.messages() < BATCH_MESSAGES && pending.batch.bytes() < BATCH_BYTES {
                Ok(())
            } else {
                pending.flush()
            };
        drop(local);
        if let Some(id) = switched_remove {
            self.remove(id);
        }
        match outcome {
            Ok(()) => true,
            Err(id) => {
                if let Some(id) = id {
                    self.remove(id);
                }
                false
            }
        }
    }

    fn flush_deliveries(&self) {
        let rejected = self.local.lock().unwrap().pending.flush();
        if let Err(Some(id)) = rejected {
            self.remove(id);
        }
    }

    /// Single-lock fast path for unpressured plain publications whose subject
    /// hits the connection's last-dispatch slot and targets either one route
    /// or one local subscriber. Returns `None` if handled, or
    /// `Some(matched_lease)` on fallback so fan-out avoids a second `local` lock.
    #[inline]
    fn try_handle_pub_fast<'a>(
        &'a self,
        client_id: u64,
        subject: &'a str,
        payload: &mut Publication,
    ) -> Option<Option<PlanLease<'a>>> {
        let body_len = payload.body.len() as u64;
        let is_remote = payload.origin.is_remote();
        let is_route_origin = payload.origin.is_route();
        let generation = self.generation.load(Ordering::Acquire);
        let mut local = self.local.lock().unwrap();
        let LocalState {
            last_dispatch,
            stall_budget,
            pending,
        } = &mut *local;
        let Some(last) = last_dispatch.as_mut().filter(|last| {
            last.generation == generation && crate::small_copy::str_eq_small(&last.subject, subject)
        }) else {
            return Some(None);
        };
        let Some(plan) = last.plan.as_deref() else {
            return Some(None);
        };
        let single_route = !is_route_origin
            && plan.queues.is_empty()
            && plan.leaves.is_empty()
            && plan.broadcast.is_empty()
            && plan.routes.len() == 1;
        let single_local = !single_route
            && plan.queues.is_empty()
            && plan.leaves.is_empty()
            && plan.broadcast.len() == 1
            && (is_route_origin || plan.routes.is_empty());
        if !single_route && !single_local {
            let plan = last.plan.take();
            return Some(Some(PlanLease {
                handler: self,
                subject,
                generation,
                plan,
                from_slot: true,
            }));
        }
        let mut remove_ids = (None::<u64>, None::<u64>);
        let (delivered, delivered_bytes, client_delivered, client_delivered_bytes) = if single_route
        {
            let route = &plan.routes[0];
            let plain = route
                .plain
                .as_ref()
                .is_some_and(|sub| sub.active.load(Ordering::Acquire));
            if !plain {
                (0, 0, 0, 0)
            } else {
                if !pending.recipient.as_ref().is_some_and(
                    |r| matches!(r, Recipient::Route(held) if held.same_channel(&route.sender)),
                ) {
                    if let Err(Some(id)) = pending.flush() {
                        remove_ids.0 = Some(id);
                    }
                    pending.recipient = Some(Recipient::Route(route.sender.clone()));
                }
                let body = std::mem::take(&mut payload.body);
                pending
                    .batch
                    .push_message_bytes(&route.header, None, None, body);
                let sent = if pending.batch.messages() < BATCH_MESSAGES
                    && pending.batch.bytes() < BATCH_BYTES
                {
                    true
                } else {
                    match pending.flush() {
                        Ok(()) => true,
                        Err(id) => {
                            remove_ids.1 = id;
                            false
                        }
                    }
                };
                if sent {
                    (1, body_len, 0, 0)
                } else {
                    (0, 0, 0, 0)
                }
            }
        } else {
            let dispatch = &plan.broadcast[0];
            let sub = &dispatch.subscription;
            match sub.reserve(client_id) {
                None => (0, 0, 0, 0),
                Some(last) => {
                    if !pending.recipient.as_ref().is_some_and(
                        |r| matches!(r, Recipient::Subscriber(held) if Arc::ptr_eq(held, sub)),
                    ) {
                        if let Err(Some(id)) = pending.flush() {
                            remove_ids.0 = Some(id);
                        }
                        pending.recipient = Some(Recipient::Subscriber(sub.clone()));
                    }
                    let body = std::mem::take(&mut payload.body);
                    pending
                        .batch
                        .push_message_bytes(&dispatch.header, None, None, body);
                    let sent = if pending.batch.messages() < BATCH_MESSAGES
                        && pending.batch.bytes() < BATCH_BYTES
                    {
                        true
                    } else {
                        match pending.flush() {
                            Ok(()) => true,
                            Err(id) => {
                                remove_ids.1 = id;
                                false
                            }
                        }
                    };
                    if last || !sent {
                        remove_ids.1 = Some(sub.id);
                    }
                    if sent {
                        (1, body_len, 1, body_len)
                    } else {
                        (0, 0, 0, 0)
                    }
                }
            }
        };
        stall_budget.metric_publications += 1;
        stall_budget.metric_bytes += body_len;
        stall_budget.metric_deliveries += delivered;
        stall_budget.metric_delivery_bytes += delivered_bytes;
        if !is_remote {
            stall_budget.metric_client_publications += 1;
            stall_budget.metric_client_bytes += body_len;
        }
        stall_budget.metric_client_deliveries += client_delivered;
        stall_budget.metric_client_delivery_bytes += client_delivered_bytes;
        stall_budget.finish_publication();
        if stall_budget.metric_publications >= 1024 {
            stall_budget.flush_metrics(
                &self.resources.metrics,
                &self.matches,
                self.conn_stats.get().map(Arc::as_ref),
            );
        }
        drop(local);
        if let Some(id) = remove_ids.0 {
            self.remove(id);
        }
        if let Some(id) = remove_ids.1 {
            self.remove(id);
        }
        None
    }
}

fn sub_snapshot(account: &str, sub: &Subscription, cid: u64) -> SubSnapshot {
    let limit = sub.limit.load(Ordering::Relaxed);
    SubSnapshot {
        account: account.to_owned(),
        subject: sub.subject.clone(),
        qgroup: sub.queue.clone(),
        sid: sub.sid.clone(),
        msgs: sub.delivered.load(Ordering::Relaxed),
        max: (limit != u64::MAX).then_some(limit),
        cid,
    }
}

pub(crate) fn subject_matches(pattern: &str, subject: &str) -> bool {
    let mut p = pattern.split('.');
    let mut s = subject.split('.');
    loop {
        match (p.next(), s.next()) {
            (Some(">"), Some(_)) => return p.next().is_none(),
            (Some("*"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn valid_subscription(subject: &str) -> bool {
    let mut tokens = subject.split('.').peekable();
    while let Some(t) = tokens.next() {
        if t.is_empty() || t.bytes().any(|b| b.is_ascii_whitespace()) {
            return false;
        }
        if t == ">" {
            return tokens.peek().is_none();
        }
        if t != "*" && (t.contains('*') || t.contains('>')) {
            return false;
        }
    }
    true
}

impl NatsServerHandler for ClientHandler {
    fn isolated(&self, account: &str) -> Self {
        Self::for_account(
            self.resources.clone(),
            self.cache_capacity,
            account,
            self.cluster.clone(),
        )
    }
    fn route_subscribe(
        &self,
        route_id: u64,
        subject: &str,
        queue: Option<&str>,
        weight: u32,
        sender: &Sender,
    ) -> ServerResult<()> {
        if !valid_subscription(subject)
            || queue.is_some_and(|q| !protocol::valid_publish_subject(q))
        {
            return Err(ServerError::InvalidProtocol(
                "Invalid route subscription".into(),
            ));
        }
        let sid = route_sid(subject, queue);
        let mut routing = self.routing.write().unwrap();
        // A repeated RS+ updates the queue weight of the existing entry.
        // Plans read the weight at dispatch time, so no invalidation is needed.
        if let Some(id) = routing.by_client.get(&route_id).and_then(|s| s.get(&sid)) {
            routing.subscriptions[id]
                .weight
                .store(weight, Ordering::Relaxed);
            routing.update_interest(subject, queue, InterestDelta::RouteSet(route_id, weight));
            return Ok(());
        }
        routing.insert(
            route_id,
            subject,
            queue,
            &sid,
            sender,
            SubKind::Route,
            weight,
            None,
        );
        self.invalidate();
        Ok(())
    }
    fn route_unsubscribe(&self, route_id: u64, subject: &str, queue: Option<&str>) {
        let sid = route_sid(subject, queue);
        let mut routing = self.routing.write().unwrap();
        let Some(id) = routing
            .by_client
            .get(&route_id)
            .and_then(|s| s.get(&sid))
            .copied()
        else {
            return;
        };
        routing.remove(id);
        self.invalidate();
    }
    fn send_interest(&self, sender: &Sender) {
        // Held under the read lock so no concurrent RS- can be sent ahead of
        // an already-stale RS+ from this snapshot.
        let routing = self.routing.read().unwrap();
        for ((subject, queue), entry) in &routing.interest {
            let count = RoutingTable::route_weight(entry, queue.as_deref());
            if count == 0 {
                continue;
            }
            let frame =
                crate::cluster::interest_frame(&routing.account, subject, queue.as_deref(), count);
            if sender.try_send(ServerCommand::Send(frame)).is_err() {
                return;
            }
        }
    }
    fn leaf_register(&self, leaf_id: u64, origin_cluster: Option<Arc<str>>, sender: &Sender) {
        // Held under the write lock so registration and initial snapshot are
        // atomic with respect to concurrent LS+/LS- updates.
        let mut routing = self.routing.write().unwrap();
        let peer = LeafPeer {
            leaf_id,
            sender: sender.clone(),
            origin_cluster,
        };
        let loop_frame = protocol::leaf_interest_frame(&routing.loop_subject, None, 1);
        if sender.try_send(ServerCommand::Send(loop_frame)).is_err() {
            return;
        }
        for ((subject, queue), entry) in &routing.interest {
            let count = RoutingTable::leaf_weight_for(entry, &peer, subject, queue.as_deref());
            if count == 0 {
                continue;
            }
            let frame = protocol::leaf_interest_frame(subject, queue.as_deref(), count);
            if sender.try_send(ServerCommand::Send(frame)).is_err() {
                return;
            }
        }
        routing.leaves.insert(leaf_id, peer);
    }
    fn leaf_subscribe(
        &self,
        leaf_id: u64,
        subject: &str,
        queue: Option<&str>,
        weight: u32,
        sender: &Sender,
    ) -> ServerResult<()> {
        if !valid_subscription(subject)
            || queue.is_some_and(|q| !protocol::valid_publish_subject(q))
        {
            return Err(ServerError::InvalidProtocol(
                "Invalid leafnode subscription".into(),
            ));
        }
        let sid = route_sid(subject, queue);
        let mut routing = self.routing.write().unwrap();
        if subject == routing.loop_subject {
            return Err(ServerError::InvalidProtocol(format!(
                "Loop detected for leafnode account=\"{}\"",
                routing.account
            )));
        }
        let origin_cluster = routing
            .leaves
            .get(&leaf_id)
            .and_then(|peer| peer.origin_cluster.clone());
        if let Some(id) = routing.by_client.get(&leaf_id).and_then(|s| s.get(&sid)) {
            routing.subscriptions[id]
                .weight
                .store(weight, Ordering::Relaxed);
            routing.update_interest(
                subject,
                queue,
                InterestDelta::LeafSet(leaf_id, weight, origin_cluster),
            );
            return Ok(());
        }
        routing.insert(
            leaf_id,
            subject,
            queue,
            &sid,
            sender,
            SubKind::Leaf,
            weight,
            origin_cluster,
        );
        self.invalidate();
        Ok(())
    }
    fn leaf_unsubscribe(&self, leaf_id: u64, subject: &str, queue: Option<&str>) {
        let sid = route_sid(subject, queue);
        let mut routing = self.routing.write().unwrap();
        let Some(id) = routing
            .by_client
            .get(&leaf_id)
            .and_then(|s| s.get(&sid))
            .copied()
        else {
            return;
        };
        routing.remove(id);
        self.invalidate();
    }
    fn set_subscribe_permission(&self, client_id: u64, permission: Arc<SubscribePermission>) {
        self.routing
            .write()
            .unwrap()
            .permissions
            .insert(client_id, permission);
    }
    fn set_response_tracker(&self, client_id: u64, tracker: Arc<ResponseTracker>) {
        self.routing
            .write()
            .unwrap()
            .response_trackers
            .insert(client_id, tracker);
    }
    async fn handle_connect(
        &self,
        client_id: u64,
        options: &ConnectOptions,
        _sender: &Sender,
    ) -> ServerResult<()> {
        let mut routing = self.routing.write().unwrap();
        routing
            .echo
            .entry(client_id)
            .or_insert_with(|| Arc::new(AtomicBool::new(true)))
            .store(options.echo, Ordering::Relaxed);
        routing
            .headers
            .entry(client_id)
            .or_insert_with(|| Arc::new(AtomicBool::new(false)))
            .store(options.headers.unwrap_or(false), Ordering::Relaxed);
        Ok(())
    }

    async fn handle_pub(
        &self,
        client_id: u64,
        subject: &str,
        reply_to: Option<&str>,
        mut payload: Publication,
        _sender: &Sender,
    ) -> ServerResult<()> {
        let plan = if reply_to.is_none()
            && payload.header_len.is_none()
            && !payload.no_responders
            && self.resources.metrics.pressured.load(Ordering::Acquire) == 0
        {
            match self.try_handle_pub_fast(client_id, subject, &mut payload) {
                None => return Ok(()),
                Some(Some(lease)) => lease,
                Some(None) => self.dispatches(subject),
            }
        } else {
            self.dispatches(subject)
        };
        let body_len = payload.body.len() as u64;
        // A message from a route stops at routes (full mesh, one hop), but still
        // forwards to local subscribers and leafnodes. A message from a leaf
        // forwards to local subscribers, routes, and other leafnodes outside its
        // origin cluster.
        let forward_routes = !payload.origin.is_route() && !plan.routes.is_empty();
        let origin_cluster = payload.origin.leaf_cluster();
        let leaf_eligible = |leaf: &LeafDispatch| {
            leaf.leaf_id != client_id
                && !same_cluster(origin_cluster, leaf.origin_cluster.as_deref())
        };
        let forward_leaves = !plan.leaves.is_empty() && plan.leaves.iter().any(leaf_eligible);
        // A client publisher pauses for any pressured recipient. Routes and
        // leafnodes carry every subject from their peers, so a pause for one
        // slow subscriber would hold up all traffic behind it: remote origins
        // pause only for a recipient within a quarter of its limits.
        let is_remote = payload.origin.is_remote();
        if self.resources.metrics.pressured.load(Ordering::Acquire) != 0 {
            let recipient = plan
                .broadcast
                .iter()
                .chain(plan.queues.iter().flat_map(|q| q.members.iter()))
                .filter(|d| {
                    d.subscription.active.load(Ordering::Acquire)
                        && (d.subscription.client_id != client_id
                            || d.subscription.echo.load(Ordering::Relaxed))
                })
                .map(|d| &d.subscription.sender)
                .chain(
                    plan.routes
                        .iter()
                        .filter(|_| forward_routes)
                        .map(|r| &r.sender),
                )
                .chain(
                    plan.leaves
                        .iter()
                        .filter(|l| forward_leaves && leaf_eligible(l))
                        .map(|l| &l.sender),
                )
                .find(|sender| {
                    if is_remote {
                        sender.is_critical()
                    } else {
                        sender.is_pressured()
                    }
                });
            if let Some(recipient) = recipient {
                let timeout = {
                    let mut local = self.local.lock().unwrap();
                    let timeout = local.stall_budget.pause_duration();
                    if timeout.is_some() {
                        local.stall_budget.flush_metrics(
                            &self.resources.metrics,
                            &self.matches,
                            self.conn_stats.get().map(Arc::as_ref),
                        );
                    }
                    timeout
                };
                if let Some(timeout) = timeout {
                    // Held deliveries must not wait behind this publication.
                    self.flush_deliveries();
                    let started = std::time::Instant::now();
                    let _ = tokio::time::timeout(timeout, recipient.pressure_relieved()).await;
                    self.local
                        .lock()
                        .unwrap()
                        .stall_budget
                        .record_pause(started.elapsed());
                }
            }
        }
        let reply = reply_to.map(|s| crate::small_copy::copy_to_bytes_small(s.as_bytes()));
        let mut delivered = 0u64;
        let mut delivered_bytes = 0u64;
        let mut client_delivered = 0u64;
        let mut client_delivered_bytes = 0u64;
        // One local subscriber, or one route or leaf and nothing else, batches.
        let route_batch = forward_routes
            && !forward_leaves
            && plan.broadcast.is_empty()
            && plan.queues.is_empty()
            && plan.routes.len() == 1;
        let leaf_batch = forward_leaves
            && !forward_routes
            && plan.broadcast.is_empty()
            && plan.queues.is_empty()
            && plan.leaves.len() == 1;
        let batch = (plan.broadcast.len() == 1
            && plan.queues.is_empty()
            && !forward_routes
            && !forward_leaves)
            || route_batch
            || leaf_batch;
        if !batch {
            // Direct admissions, including a no-responders reply to the
            // publisher itself, must not overtake this publisher's held deliveries.
            self.flush_deliveries();
        }
        for dispatch in &plan.broadcast {
            if let Some(bytes) = self.deliver(
                dispatch,
                client_id,
                &reply,
                &mut payload.body,
                payload.header_len,
                batch,
            ) {
                delivered += 1;
                delivered_bytes += bytes as u64;
                client_delivered += 1;
                client_delivered_bytes += bytes as u64;
            }
        }
        // Queue groups each route or leaf was selected to deliver to.
        let mut route_queues: Vec<Vec<&str>> = Vec::new();
        let mut leaf_queues: Vec<Vec<&str>> = Vec::new();
        for queue in &plan.queues {
            if let Some(selected) = payload.origin.queues()
                && !selected.iter().any(|q| q.as_ref() == queue.name.as_bytes())
            {
                continue;
            }
            // Tier 1: local members and cluster routes (weighted as in
            // nats-server). Local cluster members are preferred over leafnodes.
            let locals = queue.members.len();
            let route_weight = |route: usize, index: usize| {
                let (_, sub) = &plan.routes[route].queues[index];
                if sub.active.load(Ordering::Acquire) {
                    sub.weight.load(Ordering::Relaxed) as usize
                } else {
                    0
                }
            };
            let remote_total: usize = if forward_routes {
                queue.remotes.iter().map(|&(r, i)| route_weight(r, i)).sum()
            } else {
                0
            };
            let total = locals + remote_total;
            let mut picked_tier1 = false;
            if total > 0 {
                let start = queue.next.fetch_add(1, Ordering::Relaxed) % total;
                for offset in 0..total {
                    let slot = (start + offset) % total;
                    if slot < locals {
                        if let Some(bytes) = self.deliver(
                            &queue.members[slot],
                            client_id,
                            &reply,
                            &mut payload.body,
                            payload.header_len,
                            false,
                        ) {
                            delivered += 1;
                            delivered_bytes += bytes as u64;
                            client_delivered += 1;
                            client_delivered_bytes += bytes as u64;
                            picked_tier1 = true;
                            break;
                        }
                        continue;
                    }
                    let mut remaining = slot - locals;
                    let chosen = queue.remotes.iter().find(|&&(r, i)| {
                        let w = route_weight(r, i);
                        if remaining < w {
                            true
                        } else {
                            remaining -= w;
                            false
                        }
                    });
                    if let Some(&(route, index)) = chosen {
                        route_queues.resize_with(plan.routes.len(), Vec::new);
                        route_queues[route].push(plan.routes[route].queues[index].0.as_str());
                        picked_tier1 = true;
                        break;
                    }
                }
            }
            // Tier 2: leafnode queue members, used only when no local or
            // cluster member took the message.
            if !picked_tier1 && forward_leaves && !queue.leaves.is_empty() {
                let leaf_weight = |leaf_idx: usize, index: usize| {
                    let leaf = &plan.leaves[leaf_idx];
                    if !leaf_eligible(leaf) {
                        return 0;
                    }
                    let (_, sub) = &leaf.queues[index];
                    if sub.active.load(Ordering::Acquire) {
                        sub.weight.load(Ordering::Relaxed) as usize
                    } else {
                        0
                    }
                };
                let leaf_total: usize = queue.leaves.iter().map(|&(l, i)| leaf_weight(l, i)).sum();
                if leaf_total > 0 {
                    let mut remaining = queue.next.fetch_add(1, Ordering::Relaxed) % leaf_total;
                    let chosen = queue.leaves.iter().find(|&&(l, i)| {
                        let w = leaf_weight(l, i);
                        if remaining < w {
                            true
                        } else {
                            remaining -= w;
                            false
                        }
                    });
                    if let Some(&(leaf_idx, index)) = chosen {
                        leaf_queues.resize_with(plan.leaves.len(), Vec::new);
                        leaf_queues[leaf_idx].push(plan.leaves[leaf_idx].queues[index].0.as_str());
                    }
                }
            }
        }
        if forward_routes {
            for (index, route) in plan.routes.iter().enumerate() {
                let queues = route_queues.get(index).map_or(&[][..], Vec::as_slice);
                let plain = route
                    .plain
                    .as_ref()
                    .is_some_and(|sub| sub.active.load(Ordering::Acquire));
                if !plain && queues.is_empty() {
                    continue;
                }
                let reply_field = match (reply_to, queues.is_empty()) {
                    (None, true) => None,
                    (Some(_), true) => reply.clone(),
                    (Some(reply), false) => {
                        Some(Bytes::from(format!("+ {reply} {}", queues.join(" "))))
                    }
                    (None, false) => Some(Bytes::from(format!("| {}", queues.join(" ")))),
                };
                let header_prefix = if payload.header_len.is_some() {
                    &route.header_with_headers
                } else {
                    &route.header
                };
                let sent = if route_batch {
                    // Eight publishers forwarding to one route otherwise take
                    // its queue lock once per message.
                    let body = std::mem::take(&mut payload.body);
                    self.enqueue_route(&route.sender, |frame| {
                        frame.push_message_bytes(
                            header_prefix,
                            reply_field.as_deref(),
                            payload.header_len,
                            body,
                        )
                    })
                } else {
                    route
                        .sender
                        .try_send_with_pressure(ServerCommand::SendMessage {
                            header_prefix: header_prefix.clone(),
                            reply_to: reply_field,
                            header_len: payload.header_len,
                            payload_len: payload.body.len(),
                            payload: payload.body.clone(),
                        })
                        .is_ok()
                };
                if sent {
                    delivered += 1;
                    delivered_bytes += body_len;
                }
            }
        }
        if forward_leaves {
            for (index, leaf) in plan.leaves.iter().enumerate() {
                if !leaf_eligible(leaf) {
                    continue;
                }
                let queues = leaf_queues.get(index).map_or(&[][..], Vec::as_slice);
                let plain = leaf
                    .plain
                    .as_ref()
                    .is_some_and(|sub| sub.active.load(Ordering::Acquire));
                if !plain && queues.is_empty() {
                    continue;
                }
                let reply_field = match (reply_to, queues.is_empty()) {
                    (None, true) => None,
                    (Some(_), true) => reply.clone(),
                    (Some(reply), false) => {
                        Some(Bytes::from(format!("+ {reply} {}", queues.join(" "))))
                    }
                    (None, false) => Some(Bytes::from(format!("| {}", queues.join(" ")))),
                };
                let header_prefix = if payload.header_len.is_some() {
                    &leaf.header_with_headers
                } else {
                    &leaf.header
                };
                let sent = if leaf_batch {
                    let body = std::mem::take(&mut payload.body);
                    self.enqueue_route(&leaf.sender, |frame| {
                        frame.push_message_bytes(
                            header_prefix,
                            reply_field.as_deref(),
                            payload.header_len,
                            body,
                        )
                    })
                } else {
                    leaf.sender
                        .try_send_with_pressure(ServerCommand::SendMessage {
                            header_prefix: header_prefix.clone(),
                            reply_to: reply_field,
                            header_len: payload.header_len,
                            payload_len: payload.body.len(),
                            payload: payload.body.clone(),
                        })
                        .is_ok()
                };
                if sent {
                    delivered += 1;
                    delivered_bytes += body_len;
                }
            }
        }
        if delivered == 0
            && payload.no_responders
            && let Some(reply_to) = reply_to
        {
            let reply_plan = self.dispatches(reply_to);
            if let Some(target) = reply_plan.broadcast.iter().find(|d| {
                d.subscription.client_id == client_id
                    && d.subscription.active.load(Ordering::Acquire)
            }) {
                let headers =
                    Bytes::from(format!("NATS/1.0 503\r\nNats-Subject: {subject}\r\n\r\n"));
                let sent = target
                    .subscription
                    .sender
                    .try_send(ServerCommand::SendMessage {
                        header_prefix: target.header.clone(),
                        reply_to: None,
                        header_len: Some(headers.len()),
                        payload_len: headers.len(),
                        payload: headers,
                    });
                if sent.is_ok() {
                    self.resources
                        .metrics
                        .no_responders
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        {
            let mut local = self.local.lock().unwrap();
            let budget = &mut local.stall_budget;
            budget.metric_publications += 1;
            budget.metric_bytes += body_len;
            budget.metric_deliveries += delivered;
            budget.metric_delivery_bytes += delivered_bytes;
            if !is_remote {
                budget.metric_client_publications += 1;
                budget.metric_client_bytes += body_len;
            }
            budget.metric_client_deliveries += client_delivered;
            budget.metric_client_delivery_bytes += client_delivered_bytes;
            budget.finish_publication();
            if budget.metric_publications >= 1024 {
                budget.flush_metrics(
                    &self.resources.metrics,
                    &self.matches,
                    self.conn_stats.get().map(Arc::as_ref),
                );
            }
        }
        Ok(())
    }

    async fn handle_sub(
        &self,
        client_id: u64,
        subject: &str,
        queue_group: Option<&str>,
        sid: &str,
        sender: &Sender,
    ) -> ServerResult<()> {
        if !valid_subscription(subject) {
            return Err(ServerError::InvalidArgument {
                command: "SUB".into(),
                argument: subject.into(),
            });
        }
        let mut routing = self.routing.write().unwrap();
        // An existing SID is not a second subscription (matches NATS behavior).
        if routing
            .by_client
            .get(&client_id)
            .is_some_and(|sids| sids.contains_key(sid))
        {
            return Ok(());
        }
        if routing.by_client.get(&client_id).map_or(0, |s| s.len())
            >= self.resources.settings.max_subscriptions
            || routing.subscriptions.len() >= self.resources.settings.max_account_subscriptions
        {
            return Err(ServerError::InvalidArgument {
                command: "SUB".into(),
                argument: {
                    self.resources
                        .metrics
                        .subscription_limit
                        .fetch_add(1, Ordering::Relaxed);
                    "Maximum Subscriptions Exceeded".into()
                },
            });
        }
        routing.insert(
            client_id,
            subject,
            queue_group,
            sid,
            sender,
            SubKind::Local,
            1,
            None,
        );
        self.invalidate();
        Ok(())
    }

    async fn handle_unsub(
        &self,
        client_id: u64,
        sid: &str,
        max_msgs: Option<u64>,
        _sender: &Sender,
    ) -> ServerResult<()> {
        let mut routing = self.routing.write().unwrap();
        let Some(id) = routing
            .by_client
            .get(&client_id)
            .and_then(|s| s.get(sid))
            .copied()
        else {
            return Ok(());
        };
        if let Some(limit) = max_msgs.filter(|n| *n > 0) {
            let sub = &routing.subscriptions[&id];
            sub.limit.store(limit, Ordering::Release);
            if sub.delivered.load(Ordering::Acquire) < limit {
                return Ok(());
            }
        }
        routing.remove(id);
        self.invalidate();
        Ok(())
    }

    async fn handle_ping(&self, _client_id: u64, _sender: &Sender) -> ServerResult<()> {
        self.flush();
        Ok(())
    }
    async fn handle_pong(&self, _client_id: u64, _sender: &Sender) -> ServerResult<()> {
        Ok(())
    }

    fn attach_stats(&self, stats: Arc<ConnStats>) {
        let _ = self.conn_stats.set(stats);
    }

    fn flush(&self) {
        let rejected = {
            let mut local = self.local.lock().unwrap();
            let rejected = local.pending.flush();
            local.stall_budget.flush_metrics(
                &self.resources.metrics,
                &self.matches,
                self.conn_stats.get().map(Arc::as_ref),
            );
            rejected
        };
        if let Err(Some(id)) = rejected {
            self.remove(id);
        }
    }

    fn disconnect(&self, client_id: u64) {
        self.flush();
        self.local.lock().unwrap().pending.recipient = None;
        let mut routing = self.routing.write().unwrap();
        routing.leaves.remove(&client_id);
        if let Some(sids) = routing.by_client.remove(&client_id) {
            for id in sids.into_values() {
                routing.remove(id);
            }
            self.invalidate();
        }
        routing.echo.remove(&client_id);
        routing.headers.remove(&client_id);
        routing.permissions.remove(&client_id);
        routing.response_trackers.remove(&client_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivery_counter_is_a_cache_line_away_from_fields_read_per_delivery() {
        use std::mem::{offset_of, size_of};
        let read_end = offset_of!(Subscription, kind) + size_of::<SubKind>();
        let counter = offset_of!(Subscription, delivered);
        assert!(counter - read_end >= 64, "{read_end} {counter}");
        assert!(
            size_of::<Subscription>() <= 176,
            "{}",
            size_of::<Subscription>()
        );
    }
    use crate::command::Origin;

    async fn publish(h: &ClientHandler, subject: &str, sender: &Sender) {
        h.handle_pub(99, subject, None, Bytes::from_static(b"x").into(), sender)
            .await
            .unwrap();
        h.flush();
    }

    /// Header prefixes (`MSG <subject> <sid> `) of every queued message, whether
    /// it was admitted alone or inside a producer-encoded frame.
    fn drain(rx: &mut crate::outbound::Receiver) -> Vec<Bytes> {
        let mut headers = Vec::new();
        loop {
            match rx.try_recv() {
                Ok(ServerCommand::SendMessage { header_prefix, .. }) => headers.push(header_prefix),
                Ok(cmd @ ServerCommand::Frame { .. }) => {
                    let mut encoded = Vec::new();
                    cmd.encode(&mut encoded);
                    let mut rest = &encoded[..];
                    while !rest.is_empty() {
                        let end = rest.windows(2).position(|w| w == b"\r\n").unwrap();
                        let line = std::str::from_utf8(&rest[..end]).unwrap();
                        let parts: Vec<&str> = line.split(' ').collect();
                        assert!(
                            matches!(parts[0], "MSG" | "HMSG" | "RMSG" | "LMSG"),
                            "{line}"
                        );
                        if parts[0] == "LMSG" {
                            headers.push(Bytes::from(format!("LMSG {} ", parts[1])));
                        } else {
                            let verb = if parts[0] == "RMSG" { "RMSG" } else { "MSG" };
                            headers.push(Bytes::from(format!("{verb} {} {} ", parts[1], parts[2])));
                        }
                        let payload: usize = parts.last().unwrap().parse().unwrap();
                        rest = &rest[end + 2 + payload + 2..];
                    }
                }
                Ok(ServerCommand::Send(_) | ServerCommand::SendImmediate(_)) => {}
                Err(()) => return headers,
            }
        }
    }

    #[tokio::test]
    async fn a_lone_route_recipient_batches_in_order_with_local_deliveries() {
        let h = ClientHandler::new();
        let (local, mut local_rx) = crate::outbound::test_channel(64);
        let (route, mut route_rx) = crate::outbound::test_channel(64);
        let (publisher, _publisher_rx) = crate::outbound::test_channel(64);
        h.handle_sub(1, "here", None, "1", &local).await.unwrap();
        h.route_subscribe(7, "there", None, 1, &route).unwrap();
        let (h, publisher) = (&h, &publisher);
        let raw = |subject: &'static str| async move {
            h.handle_pub(
                99,
                subject,
                None,
                Bytes::from_static(b"x").into(),
                publisher,
            )
            .await
            .unwrap();
        };
        raw("there").await;
        raw("there").await;
        assert!(drain(&mut route_rx).is_empty()); // Held like a local recipient.
        raw("here").await; // Switching recipients admits the route's frame first.
        match route_rx.try_recv() {
            Ok(ServerCommand::Frame { messages, .. }) => assert_eq!(messages, 2),
            other => panic!("expected one frame, got {other:?}"),
        }
        h.flush();
        assert_eq!(drain(&mut local_rx), [Bytes::from_static(b"MSG here 1 ")]);
        raw("there").await;
        h.flush();
        assert_eq!(
            drain(&mut route_rx),
            [Bytes::from_static(b"RMSG $G there ")]
        );
    }

    #[tokio::test]
    async fn single_recipient_deliveries_batch_until_a_flush_point_in_order() {
        let h = ClientHandler::new();
        let (x, mut xr) = crate::outbound::test_channel(4096);
        let (y, mut yr) = crate::outbound::test_channel(32);
        h.handle_sub(1, "a", None, "1", &x).await.unwrap();
        h.handle_sub(2, "b", None, "1", &y).await.unwrap();
        h.handle_sub(2, "both", None, "2", &y).await.unwrap();
        h.handle_sub(1, "both", None, "3", &x).await.unwrap();
        let (h, x) = (&h, &x);
        let raw = |subject: &'static str| async move {
            h.handle_pub(99, subject, None, Bytes::from_static(b"x").into(), x)
                .await
                .unwrap();
        };
        raw("a").await;
        assert!(drain(&mut xr).is_empty()); // Held until a flush point.
        raw("b").await; // Switching recipients admits the held delivery first.
        assert_eq!(drain(&mut xr), [Bytes::from_static(b"MSG a 1 ")]);
        assert!(drain(&mut yr).is_empty());
        raw("both").await; // Fan-out admits directly, after held deliveries.
        assert_eq!(
            drain(&mut yr),
            [
                Bytes::from_static(b"MSG b 1 "),
                Bytes::from_static(b"MSG both 2 ")
            ]
        );
        assert_eq!(drain(&mut xr), [Bytes::from_static(b"MSG both 3 ")]);
        for _ in 0..BATCH_MESSAGES {
            raw("a").await;
        }
        assert_eq!(drain(&mut xr).len(), BATCH_MESSAGES); // Bound flushes by itself.
        raw("a").await;
        assert!(drain(&mut xr).is_empty());
        h.flush();
        assert_eq!(drain(&mut xr).len(), 1);
        raw("a").await;
        h.disconnect(99); // A departing publisher still delivers what it sent.
        assert_eq!(drain(&mut xr).len(), 1);
        assert!(h.local.lock().unwrap().pending.recipient.is_none());
    }

    #[tokio::test]
    async fn rejected_batch_closes_recipient_and_removes_its_subscription() {
        let h = ClientHandler::new();
        let (x, _xr) = crate::outbound::instrumented_channel(
            1,
            crate::outbound::Limits {
                max_messages: 2,
                ..Default::default()
            },
            h.resources.pending.clone(),
            h.resources.metrics.clone(),
        );
        let (publisher, _publisher_rx) = crate::outbound::test_channel(32);
        h.handle_sub(1, "a", None, "1", &x).await.unwrap();
        for _ in 0..3 {
            h.handle_pub(99, "a", None, Bytes::from_static(b"x").into(), &publisher)
                .await
                .unwrap();
        }
        assert!(!h.routing.read().unwrap().subscriptions.is_empty());
        h.flush();
        assert!(h.routing.read().unwrap().subscriptions.is_empty());
        assert_eq!(
            x.try_send(ServerCommand::Send(Bytes::from_static(b"x"))),
            Err(crate::outbound::CloseReason::PendingMessages)
        );
        assert_eq!(h.resources.metrics.slow[1].load(Ordering::Relaxed), 1);
        publish(&h, "a", &publisher).await; // No recipients remain; still fine.
    }

    #[tokio::test]
    async fn no_responders_reply_follows_the_publishers_held_deliveries() {
        let h = ClientHandler::new();
        let (tx, mut rx) = crate::outbound::test_channel(32);
        h.handle_sub(1, "prior", None, "1", &tx).await.unwrap();
        h.handle_sub(1, "inbox", None, "2", &tx).await.unwrap();
        h.handle_pub(1, "prior", None, Bytes::from_static(b"a").into(), &tx)
            .await
            .unwrap();
        assert!(drain(&mut rx).is_empty()); // Held: single subscriber.
        let request = Publication {
            body: Bytes::new(),
            header_len: None,
            no_responders: true,
            origin: Origin::Local,
        };
        h.handle_pub(1, "missing", Some("inbox"), request, &tx)
            .await
            .unwrap();
        assert_eq!(
            drain(&mut rx),
            [
                Bytes::from_static(b"MSG prior 1 "),
                Bytes::from_static(b"MSG inbox 2 ")
            ]
        );
    }

    #[tokio::test]
    async fn pressure_wait_admits_held_deliveries_before_waiting() {
        let h = ClientHandler::new();
        let (sender, mut receiver) = crate::outbound::instrumented_channel(
            1,
            crate::outbound::Limits {
                max_messages: 8,
                ..Default::default()
            },
            h.resources.pending.clone(),
            h.resources.metrics.clone(),
        );
        h.handle_sub(1, "a", None, "1", &sender).await.unwrap();
        h.handle_pub(99, "a", None, Bytes::from_static(b"x").into(), &sender)
            .await
            .unwrap();
        for _ in 0..6 {
            sender
                .try_send(ServerCommand::Send(Bytes::from_static(b"x")))
                .unwrap();
        }
        assert!(sender.is_pressured());
        // The wait times out (nothing drains), but the earlier delivery must
        // already be queued behind the six raw commands, ahead of the new one.
        h.handle_pub(99, "a", None, Bytes::from_static(b"y").into(), &sender)
            .await
            .unwrap();
        for _ in 0..6 {
            assert!(matches!(receiver.try_recv(), Ok(ServerCommand::Send(_))));
        }
        assert_eq!(drain(&mut receiver).len(), 1);
        h.flush();
        assert_eq!(drain(&mut receiver).len(), 1);
    }

    #[tokio::test]
    async fn routed_publications_pause_only_for_a_recipient_near_its_limit() {
        let h = ClientHandler::new();
        let (sender, _receiver) = crate::outbound::instrumented_channel(
            1,
            crate::outbound::Limits {
                max_messages: 8,
                ..Default::default()
            },
            h.resources.pending.clone(),
            h.resources.metrics.clone(),
        );
        let (route, _route_rx) = crate::outbound::test_channel(32);
        h.handle_sub(1, "a", None, "1", &sender).await.unwrap();
        // Four of eight pending: pressured, but not near the limit.
        for _ in 0..4 {
            sender
                .try_send(ServerCommand::Send(Bytes::from_static(b"x")))
                .unwrap();
        }
        assert!(sender.is_pressured() && !sender.is_critical());
        let stalled = |h: &ClientHandler| h.local.lock().unwrap().stall_budget.stalled;
        let routed = Publication {
            body: Bytes::from_static(b"r"),
            origin: Origin::Route(Vec::new()),
            ..Default::default()
        };
        h.handle_pub(7, "a", None, routed, &route).await.unwrap();
        assert_eq!(stalled(&h), std::time::Duration::ZERO);
        // A client publisher to the same recipient still pauses.
        h.handle_pub(99, "a", None, Bytes::from_static(b"c").into(), &sender)
            .await
            .unwrap();
        let client_pause = stalled(&h);
        assert!(client_pause > std::time::Duration::ZERO);
        // Both deliveries admitted make six of eight, within a quarter of the
        // limit: now a routed publication pauses as well.
        h.flush();
        assert!(sender.is_critical());
        let routed = Publication {
            body: Bytes::from_static(b"r"),
            origin: Origin::Route(Vec::new()),
            ..Default::default()
        };
        h.handle_pub(7, "a", None, routed, &route).await.unwrap();
        assert!(stalled(&h) > client_pause);
    }

    #[tokio::test]
    async fn fresh_pause_window_waits_before_admitting_to_a_full_recipient() {
        let h = ClientHandler::new();
        let (sender, mut receiver) = crate::outbound::instrumented_channel(
            1,
            crate::outbound::Limits {
                max_messages: 4,
                ..Default::default()
            },
            h.resources.pending.clone(),
            h.resources.metrics.clone(),
        );
        h.handle_sub(1, "a", None, "1", &sender).await.unwrap();
        // Fill without dispatch pauses, then begin a fresh publisher window.
        for _ in 0..4 {
            sender
                .try_send(ServerCommand::Send(Bytes::from_static(b"x")))
                .unwrap();
        }
        assert_eq!(h.resources.metrics.pressured.load(Ordering::Acquire), 1);
        let draining = async {
            tokio::task::yield_now().await;
            let mut batch = Vec::new();
            let (bytes, messages) = receiver.recv_batch(&mut batch, 4096).await.unwrap();
            assert_eq!(messages, 4);
            receiver.complete_batch(bytes, messages);
        };
        // An admission-before-pause implementation disconnects immediately here.
        tokio::join!(publish(&h, "a", &sender), draining);
        let mut batch = Vec::new();
        assert_eq!(
            receiver.recv_batch(&mut batch, 4096).await.map(|(_, m)| m),
            Some(1)
        );
        assert!(
            matches!(&batch[0], ServerCommand::Frame { bytes, messages: 1, .. } if bytes.starts_with(b"MSG a 1 1\r\n"))
        );
        assert_eq!(h.resources.metrics.slow[1].load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn dispatch_plan_returns_to_its_slot_unless_a_nested_lookup_moved_it() {
        let h = ClientHandler::new();
        let (tx, _rx) = crate::outbound::test_channel(32);
        h.handle_sub(1, "a", None, "1", &tx).await.unwrap();
        h.handle_sub(1, "b", None, "2", &tx).await.unwrap();
        let slot = |h: &ClientHandler| {
            let local = h.local.lock().unwrap();
            let last = &local.last_dispatch;
            let last = last.as_ref().unwrap();
            (last.subject.clone(), last.plan.clone())
        };
        // Two hits fill the slot; the third lookup borrows the plan and the
        // lease puts the same allocation back.
        drop(h.dispatches("a"));
        drop(h.dispatches("a"));
        let (_, filled) = slot(&h);
        let filled = filled.unwrap();
        let lease = h.dispatches("a");
        assert!(lease.from_slot);
        assert!(slot(&h).1.is_none());
        drop(lease);
        assert!(Arc::ptr_eq(&slot(&h).1.unwrap(), &filled));
        // A no-responders reply looks up another subject mid-publication.
        let outer = h.dispatches("a");
        drop(h.dispatches("b"));
        drop(outer);
        let (subject, plan) = slot(&h);
        assert_eq!(subject, "b");
        assert!(plan.is_none_or(|p| !Arc::ptr_eq(&p, &filled)));
    }

    #[tokio::test]
    async fn overlapping_and_duplicate_subjects_keep_independent_sids() {
        let h = ClientHandler::new();
        let (tx, mut rx) = crate::outbound::test_channel(32);
        h.handle_sub(1, "a.b", None, "1", &tx).await.unwrap();
        h.handle_sub(1, "a.*", None, "2", &tx).await.unwrap();
        h.handle_sub(1, "a.b", None, "3", &tx).await.unwrap();
        publish(&h, "a.b", &tx).await;
        assert_eq!(drain(&mut rx).len(), 3);
        h.handle_unsub(1, "1", None, &tx).await.unwrap();
        publish(&h, "a.b", &tx).await;
        let headers = drain(&mut rx);
        assert_eq!(headers.len(), 2);
        assert!(headers.contains(&Bytes::from_static(b"MSG a.b 2 ")));
        assert!(headers.contains(&Bytes::from_static(b"MSG a.b 3 ")));
    }

    #[tokio::test]
    async fn queue_groups_deliver_once_per_group_and_skip_removed_members() {
        let h = ClientHandler::new();
        let (a, mut ar) = crate::outbound::test_channel(32);
        let (b, mut br) = crate::outbound::test_channel(32);
        let (c, mut cr) = crate::outbound::test_channel(32);
        h.handle_sub(1, "a.*", Some("workers"), "1", &a)
            .await
            .unwrap();
        h.handle_sub(2, "a.b", Some("workers"), "1", &b)
            .await
            .unwrap();
        h.handle_sub(3, "a.b", Some("other"), "1", &c)
            .await
            .unwrap();
        for _ in 0..10 {
            publish(&h, "a.b", &a).await;
        }
        assert_eq!(drain(&mut ar).len(), 5);
        assert_eq!(drain(&mut br).len(), 5);
        assert_eq!(drain(&mut cr).len(), 10);
        h.disconnect(1);
        publish(&h, "a.b", &b).await;
        assert_eq!(drain(&mut ar).len(), 0);
        assert_eq!(drain(&mut br).len(), 1);
        assert_eq!(drain(&mut cr).len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn unsubscribe_limit_counts_previous_messages_and_concurrent_publishers() {
        let h = ClientHandler::new();
        let (tx, mut rx) = crate::outbound::test_channel(64);
        h.handle_sub(1, "a", None, "1", &tx).await.unwrap();
        for _ in 0..3 {
            publish(&h, "a", &tx).await;
        }
        h.handle_unsub(1, "1", Some(5), &tx).await.unwrap();
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let h = h.clone();
            let tx = tx.clone();
            tasks.push(tokio::spawn(async move {
                publish(&h, "a", &tx).await;
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(drain(&mut rx).len(), 5);
        assert!(h.routing.read().unwrap().subscriptions.is_empty());
    }

    #[tokio::test]
    async fn wildcard_depth_and_cached_subscription_updates() {
        let h = ClientHandler::new();
        let (tx, mut rx) = crate::outbound::test_channel(32);
        publish(&h, "a.b", &tx).await; // Cache an empty plan.
        h.handle_sub(1, "a.*", None, "1", &tx).await.unwrap();
        h.handle_sub(1, "a.>", None, "2", &tx).await.unwrap();
        publish(&h, "a", &tx).await;
        assert_eq!(drain(&mut rx).len(), 0);
        publish(&h, "a.b", &tx).await;
        assert_eq!(drain(&mut rx).len(), 2);
        publish(&h, "a.b.c", &tx).await;
        assert_eq!(drain(&mut rx).len(), 1);
        h.disconnect(1);
        publish(&h, "a.b", &tx).await;
        assert_eq!(drain(&mut rx).len(), 0);
    }

    #[tokio::test]
    async fn no_echo_only_suppresses_self_publications() {
        let h = ClientHandler::new();
        let (tx, mut rx) = crate::outbound::test_channel(32);
        h.handle_connect(
            1,
            &ConnectOptions {
                echo: false,
                ..Default::default()
            },
            &tx,
        )
        .await
        .unwrap();
        h.handle_sub(1, "a", None, "1", &tx).await.unwrap();
        h.handle_pub(1, "a", None, Bytes::new().into(), &tx)
            .await
            .unwrap();
        assert_eq!(drain(&mut rx).len(), 0);
        publish(&h, "a", &tx).await;
        assert_eq!(drain(&mut rx).len(), 1);
        assert!(protocol::parse_connect_args("{}").unwrap().echo);
    }
    #[test]
    fn producer_pause_allowance_is_bounded_and_resets() {
        let mut budget = StallBudget::default();
        for _ in 0..2 {
            let mut pauses = 0;
            for _ in 0..1024 {
                if let Some(duration) = budget.pause_duration() {
                    budget.record_pause(duration);
                    pauses += 1;
                }
                budget.finish_publication();
            }
            assert_eq!(pauses, 5);
        }
        for _ in 0..100 {
            assert!(budget.pause_duration().is_some());
            budget.record_pause(std::time::Duration::from_micros(100));
        }
        assert!(budget.pause_duration().is_none());
    }

    #[tokio::test]
    async fn queue_groups_weigh_route_members_like_nats_and_stop_routed_messages() {
        let h = ClientHandler::new();
        let (local, mut local_rx) = crate::outbound::test_channel(64);
        let (route, mut route_rx) = crate::outbound::test_channel(64);
        let (publisher, _publisher_rx) = crate::outbound::test_channel(64);
        h.handle_sub(1, "work", Some("workers"), "1", &local)
            .await
            .unwrap();
        h.route_subscribe(7, "work", Some("workers"), 2, &route)
            .unwrap();
        for _ in 0..6 {
            publish(&h, "work", &publisher).await;
        }
        // One local weight unit against two behind the route.
        assert_eq!(drain(&mut local_rx).len(), 2);
        let routed = drain(&mut route_rx);
        assert_eq!(routed.len(), 4);
        assert!(routed.iter().all(|h| h.as_ref() == b"RMSG $G work "));
        // A weight update takes effect without a new plan.
        h.route_subscribe(7, "work", Some("workers"), 1, &route)
            .unwrap();
        for _ in 0..6 {
            publish(&h, "work", &publisher).await;
        }
        assert_eq!(drain(&mut local_rx).len(), 3);
        assert_eq!(drain(&mut route_rx).len(), 3);
        // A routed message reaches only listed local groups and no route.
        for (queues, expected) in [(vec![Bytes::from_static(b"workers")], 1), (vec![], 0)] {
            let message = Publication {
                body: Bytes::from_static(b"x"),
                header_len: None,
                no_responders: false,
                origin: Origin::Route(queues),
            };
            h.handle_pub(7, "work", None, message, &route)
                .await
                .unwrap();
            h.flush();
            assert_eq!(drain(&mut local_rx).len(), expected);
            assert!(drain(&mut route_rx).is_empty());
        }
    }

    #[tokio::test]
    async fn full_queue_member_falls_back_and_broadcast_remains_independent() {
        let h = ClientHandler::new();
        let (slow, _slow_rx) = crate::outbound::test_channel(1);
        let (fast, mut fast_rx) = crate::outbound::test_channel(32);
        let (publisher, _publisher_rx) = crate::outbound::test_channel(32);
        h.handle_sub(1, "a", Some("workers"), "slow", &slow)
            .await
            .unwrap();
        h.handle_sub(1, "a", None, "slow-broadcast", &slow)
            .await
            .unwrap();
        h.handle_sub(2, "a", Some("workers"), "fast", &fast)
            .await
            .unwrap();
        h.handle_sub(2, "a", None, "fast-broadcast", &fast)
            .await
            .unwrap();
        slow.try_send(ServerCommand::Send(Bytes::from_static(b"already queued")))
            .unwrap();
        publish(&h, "a", &publisher).await;
        let headers = drain(&mut fast_rx);
        assert_eq!(headers.len(), 2);
        assert!(headers.contains(&Bytes::from_static(b"MSG a fast ")));
        assert!(headers.contains(&Bytes::from_static(b"MSG a fast-broadcast ")));
        h.disconnect(1);
        publish(&h, "a", &publisher).await;
        assert_eq!(drain(&mut fast_rx).len(), 2);
    }

    fn drain_controls(rx: &mut crate::outbound::Receiver) -> Vec<String> {
        let mut lines = Vec::new();
        while let Ok(cmd) = rx.try_recv() {
            if let ServerCommand::Send(bytes) | ServerCommand::SendImmediate(bytes) = cmd {
                lines.push(String::from_utf8(bytes.to_vec()).unwrap());
            }
        }
        lines
    }

    #[tokio::test]
    async fn leaf_interest_propagates_without_echo_and_detects_loops() {
        let h = ClientHandler::new();
        let (local, _local_rx) = crate::outbound::test_channel(64);
        let (leaf1, mut leaf1_rx) = crate::outbound::test_channel(64);
        let (leaf2, mut leaf2_rx) = crate::outbound::test_channel(64);
        let (leaf1_twin, mut leaf1_twin_rx) = crate::outbound::test_channel(64);

        h.handle_sub(1, "pre.existing", None, "1", &local)
            .await
            .unwrap();
        h.leaf_register(10, Some(Arc::from("c1")), &leaf1);
        let snap1 = drain_controls(&mut leaf1_rx);
        let lds = snap1
            .iter()
            .find(|l| l.starts_with("LS+ $LDS."))
            .expect("initial $LDS")
            .trim()
            .strip_prefix("LS+ ")
            .unwrap()
            .to_owned();
        assert!(snap1.contains(&"LS+ pre.existing\r\n".to_owned()));

        // Loop detection rejects our own $LDS subject.
        assert!(h.leaf_subscribe(10, &lds, None, 1, &leaf1).is_err());

        // Leaf1 subscribes: never echoed back to leaf1 or same-cluster twin,
        // but propagated to leaf2 in a different cluster.
        h.leaf_register(20, Some(Arc::from("c2")), &leaf2);
        let _ = drain_controls(&mut leaf2_rx);
        h.leaf_register(30, Some(Arc::from("c1")), &leaf1_twin);
        let _ = drain_controls(&mut leaf1_twin_rx);

        h.leaf_subscribe(10, "only.leaf1", None, 1, &leaf1).unwrap();
        assert!(drain_controls(&mut leaf1_rx).is_empty());
        assert!(drain_controls(&mut leaf1_twin_rx).is_empty());
        assert_eq!(drain_controls(&mut leaf2_rx), ["LS+ only.leaf1\r\n"]);

        // $LDS from leaf1 DOES propagate even to same-cluster twin so loops are caught.
        h.leaf_subscribe(10, "$LDS.remote1", None, 1, &leaf1)
            .unwrap();
        assert!(drain_controls(&mut leaf1_rx).is_empty());
        assert_eq!(drain_controls(&mut leaf1_twin_rx), ["LS+ $LDS.remote1\r\n"]);
        assert_eq!(drain_controls(&mut leaf2_rx), ["LS+ $LDS.remote1\r\n"]);

        // Disconnecting leaf1 withdraws its interest from leaf2 and twin.
        h.disconnect(10);
        let l2_after = drain_controls(&mut leaf2_rx);
        assert!(l2_after.contains(&"LS- only.leaf1\r\n".to_owned()));
        assert!(l2_after.contains(&"LS- $LDS.remote1\r\n".to_owned()));
        assert_eq!(drain_controls(&mut leaf1_twin_rx), ["LS- $LDS.remote1\r\n"]);
    }

    #[tokio::test]
    async fn queue_groups_prefer_local_and_route_over_leafnodes() {
        let h = ClientHandler::new();
        let (local, mut local_rx) = crate::outbound::test_channel(64);
        let (route, mut route_rx) = crate::outbound::test_channel(64);
        let (leaf1, mut leaf1_rx) = crate::outbound::test_channel(64);
        let (leaf2, mut leaf2_rx) = crate::outbound::test_channel(64);
        let (pub_tx, _pub_rx) = crate::outbound::test_channel(64);

        h.handle_sub(1, "work", Some("workers"), "1", &local)
            .await
            .unwrap();
        h.route_subscribe(2, "work", Some("workers"), 1, &route)
            .unwrap();
        h.leaf_register(10, Some(Arc::from("c1")), &leaf1);
        h.leaf_register(20, Some(Arc::from("c2")), &leaf2);
        let _ = drain_controls(&mut leaf1_rx);
        let _ = drain_controls(&mut leaf2_rx);
        h.leaf_subscribe(10, "work", Some("workers"), 1, &leaf1)
            .unwrap();
        h.leaf_subscribe(20, "work", Some("workers"), 2, &leaf2)
            .unwrap();
        let _ = drain_controls(&mut leaf1_rx);
        let _ = drain_controls(&mut leaf2_rx);

        // Local + route both present: leafnodes get 0.
        for _ in 0..6 {
            publish(&h, "work", &pub_tx).await;
        }
        assert_eq!(drain(&mut local_rx).len(), 3);
        assert_eq!(drain(&mut route_rx).len(), 3);
        assert!(drain(&mut leaf1_rx).is_empty());
        assert!(drain(&mut leaf2_rx).is_empty());

        // Remove local: route still preferred over leafnodes.
        h.disconnect(1);
        let _ = drain_controls(&mut leaf1_rx);
        let _ = drain_controls(&mut leaf2_rx);
        for _ in 0..4 {
            publish(&h, "work", &pub_tx).await;
        }
        assert_eq!(drain(&mut route_rx).len(), 4);
        assert!(drain(&mut leaf1_rx).is_empty());
        assert!(drain(&mut leaf2_rx).is_empty());

        // Remove route: now leafnodes take traffic by weight (1 vs 2).
        h.disconnect(2);
        let _ = drain_controls(&mut leaf1_rx);
        let _ = drain_controls(&mut leaf2_rx);
        for _ in 0..6 {
            publish(&h, "work", &pub_tx).await;
        }
        assert_eq!(drain(&mut leaf1_rx).len(), 2);
        assert_eq!(drain(&mut leaf2_rx).len(), 4);

        // A message from leaf1 with queue "workers" forwards only to leaf2, never back to leaf1.
        let msg = Publication {
            body: Bytes::from_static(b"q"),
            origin: Origin::Leaf {
                queues: vec![Bytes::from_static(b"workers")],
                cluster: Some(Arc::from("c1")),
            },
            ..Default::default()
        };
        h.handle_pub(10, "work", None, msg, &leaf1).await.unwrap();
        h.flush();
        assert!(drain(&mut leaf1_rx).is_empty());
        assert_eq!(drain(&mut leaf2_rx).len(), 1);
    }

    #[tokio::test]
    async fn lone_leaf_batches_and_leaf_origin_pauses_only_at_critical_mark() {
        let h = ClientHandler::new();
        let (leaf, mut leaf_rx) = crate::outbound::test_channel(64);
        let (pub_tx, _pub_rx) = crate::outbound::test_channel(64);
        h.leaf_register(10, Some(Arc::from("c1")), &leaf);
        let _ = drain_controls(&mut leaf_rx);
        h.leaf_subscribe(10, "remote.only", None, 1, &leaf).unwrap();

        h.handle_pub(
            99,
            "remote.only",
            None,
            Bytes::from_static(b"a").into(),
            &pub_tx,
        )
        .await
        .unwrap();
        h.handle_pub(
            99,
            "remote.only",
            None,
            Bytes::from_static(b"b").into(),
            &pub_tx,
        )
        .await
        .unwrap();
        assert!(drain(&mut leaf_rx).is_empty()); // Batched until flush.
        h.flush();
        match leaf_rx.try_recv() {
            Ok(ServerCommand::Frame { messages, .. }) => assert_eq!(messages, 2),
            other => panic!("expected one batched leaf frame, got {other:?}"),
        }

        // Leaf origin does not pause at the pressured mark, only at critical.
        let (sub, _sub_rx) = crate::outbound::instrumented_channel(
            1,
            crate::outbound::Limits {
                max_messages: 8,
                ..Default::default()
            },
            h.resources.pending.clone(),
            h.resources.metrics.clone(),
        );
        h.handle_sub(1, "local.only", None, "1", &sub)
            .await
            .unwrap();
        for _ in 0..4 {
            sub.try_send(ServerCommand::Send(Bytes::from_static(b"x")))
                .unwrap();
        }
        assert!(sub.is_pressured() && !sub.is_critical());
        let from_leaf = Publication {
            body: Bytes::from_static(b"l"),
            origin: Origin::Leaf {
                queues: Vec::new(),
                cluster: Some(Arc::from("c1")),
            },
            ..Default::default()
        };
        h.handle_pub(10, "local.only", None, from_leaf, &leaf)
            .await
            .unwrap();
        assert_eq!(
            h.local.lock().unwrap().stall_budget.stalled,
            std::time::Duration::ZERO
        );
    }
}
