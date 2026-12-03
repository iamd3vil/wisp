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

#[derive(Debug)]
struct Subscription {
    id: u64,
    client_id: u64,
    sid: String,
    subject: String,
    queue: Option<String>,
    sender: Sender,
    echo: Arc<AtomicBool>,
    headers: Arc<AtomicBool>,
    permission: Option<Arc<SubscribePermission>>,
    response_tracker: Option<Arc<ResponseTracker>>,
    /// Interest learned from a route rather than a local client.
    route: bool,
    /// Queue members behind a route subscription, as advertised by `RS+`.
    /// Local subscriptions weigh one.
    weight: AtomicU32,
    active: AtomicBool,
    delivered: AtomicU64,
    limit: AtomicU64,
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
    /// Local members; a routed message reaches a group only through these.
    members: Vec<SubscriberDispatch>,
    /// Routes with members of this group as (route, queue) indices into the
    /// plan's routes. Each counts its advertised weight when a local
    /// publication selects one member across the cluster.
    remotes: Vec<(usize, usize)>,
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

#[derive(Debug, Default)]
struct DispatchPlan {
    broadcast: Vec<SubscriberDispatch>,
    queues: Vec<QueueDispatch>,
    routes: Vec<RouteDispatch>,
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
    /// Local subscriptions per (subject, queue). Routes learn only the
    /// transitions to and from zero.
    interest: AHashMap<(String, Option<String>), usize>,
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
        if !sub.route {
            self.interest_changed(&sub.subject, sub.queue.as_deref(), false);
        }
        true
    }

    /// Track local interest and tell routes. Plain subjects report only the
    /// transitions to and from zero; queue groups report every count change as
    /// their weight, as nats-server does. Called under the write lock so
    /// interest updates reach every route in table order.
    fn interest_changed(&mut self, subject: &str, queue: Option<&str>, added: bool) {
        let key = (subject.to_owned(), queue.map(str::to_owned));
        let count = if added {
            let count = self.interest.entry(key).or_insert(0);
            *count += 1;
            *count
        } else {
            match self.interest.get_mut(&key) {
                Some(count) if *count > 1 => {
                    *count -= 1;
                    *count
                }
                Some(_) => {
                    self.interest.remove(&key);
                    0
                }
                None => return,
            }
        };
        let report = queue.is_some() || count == 0 || (added && count == 1);
        if report && let Some(cluster) = &self.cluster {
            cluster.broadcast(crate::cluster::interest_frame(
                &self.account,
                subject,
                queue,
                count,
            ));
        }
    }

    fn insert(
        &mut self,
        client_id: u64,
        subject: &str,
        queue: Option<&str>,
        sid: &str,
        sender: &Sender,
        route: bool,
    ) {
        let id = self.next_id;
        self.next_id += 1;
        let echo = self
            .echo
            .entry(client_id)
            .or_insert_with(|| Arc::new(AtomicBool::new(true)))
            .clone();
        let headers = self
            .headers
            .entry(client_id)
            .or_insert_with(|| Arc::new(AtomicBool::new(route)))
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
            response_tracker: if route {
                None
            } else {
                self.response_trackers.get(&client_id).cloned()
            },
            route,
            weight: AtomicU32::new(1),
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
        if !route {
            self.interest_changed(subject, queue, true);
        }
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
        let mut last = self.handler.last_dispatch.lock().unwrap();
        if let Some(last) = last.as_mut()
            && last.plan.is_none()
            && last.generation == self.generation
            && last.subject == self.subject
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

#[derive(Debug)]
pub struct ClientHandler {
    routing: Arc<RwLock<RoutingTable>>,
    generation: Arc<AtomicU64>,
    cache: Arc<DispatchCache<DispatchPlan>>,
    matches: Arc<AtomicU64>,
    cache_misses: Arc<AtomicU64>,
    // Each connection gets its own two-hit last-subject cache. Repeated
    // subjects avoid shared hash-table locks; changing subjects reuse storage.
    last_dispatch: Mutex<Option<LastDispatch>>,
    stall_budget: Mutex<StallBudget>,
    pending: Mutex<PendingDeliveries>,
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
            last_dispatch: Mutex::new(None),
            stall_budget: Mutex::new(StallBudget::default()),
            pending: Mutex::new(PendingDeliveries::default()),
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
            last_dispatch: Mutex::new(None),
            stall_budget: Mutex::new(StallBudget::default()),
            pending: Mutex::new(PendingDeliveries::default()),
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
            .filter(|sub| !sub.route)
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
            let mut last = self.last_dispatch.lock().unwrap();
            if let Some(last) = last.as_mut()
                && last.generation == generation
                && last.subject == subject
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
            if sub.route {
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
                            .or_default()
                            .remotes
                            .push((route, dispatch.queues.len() - 1));
                    }
                    None => dispatch.plain = Some(sub.clone()),
                }
                continue;
            }
            let dispatch = SubscriberDispatch {
                subscription: sub.clone(),
                header: protocol::format_msg_header_prefix(subject, &sub.sid),
            };
            if let Some(queue) = sub.queue.as_deref() {
                queues.entry(queue).or_default().members.push(dispatch);
            } else {
                plan.broadcast.push(dispatch);
            }
        }
        plan.queues = queues.into_values().collect();
        let plan = Arc::new(plan);
        self.cache.insert(subject, generation, plan.clone());
        self.remember(subject, generation, &plan);
        lease(generation, plan, false)
    }

    fn remember(&self, subject: &str, generation: u64, plan: &Arc<DispatchPlan>) {
        let mut last = self.last_dispatch.lock().unwrap();
        match last.as_mut() {
            Some(last) if last.subject == subject && last.generation == generation => {
                last.plan = Some(plan.clone());
            }
            Some(last) => {
                last.subject.clear();
                last.subject.push_str(subject);
                last.generation = generation;
                last.plan = None;
            }
            None => {
                *last = Some(LastDispatch {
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
        payload: &Publication,
        batch: bool,
    ) -> Option<usize> {
        let sub = &dispatch.subscription;
        let last = sub.reserve(publisher)?;
        let header_len = payload
            .header_len
            .filter(|_| sub.headers.load(Ordering::Relaxed));
        // A legacy recipient gets the payload without the header block.
        let skip = if header_len.is_none() {
            payload.header_len.unwrap_or(0)
        } else {
            0
        };
        let delivered_len = payload.body.len().saturating_sub(skip);
        // Over-limit admission closes the entire subscriber connection. No
        // admission waits on queue space; bounded pressure waits happen beforehand.
        let sent = if batch {
            self.enqueue(sub, |frame| {
                frame.push_message(
                    &dispatch.header,
                    reply.as_deref(),
                    header_len,
                    &payload.body[skip..],
                )
            })
        } else {
            let body = payload.body.slice(skip..);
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
        let mut pending = self.pending.lock().unwrap();
        if !pending.recipient.as_ref().is_some_and(is_current) {
            if let Err(Some(id)) = pending.flush() {
                self.remove(id);
            }
            pending.recipient = Some(recipient());
        }
        push(&mut pending.batch);
        if pending.batch.messages() < BATCH_MESSAGES && pending.batch.bytes() < BATCH_BYTES {
            return true;
        }
        match pending.flush() {
            Ok(()) => true,
            Err(id) => {
                drop(pending);
                if let Some(id) = id {
                    self.remove(id);
                }
                false
            }
        }
    }

    fn flush_deliveries(&self) {
        let rejected = self.pending.lock().unwrap().flush();
        if let Err(Some(id)) = rejected {
            self.remove(id);
        }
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
            return Ok(());
        }
        routing.insert(route_id, subject, queue, &sid, sender, true);
        routing.subscriptions[&(routing.next_id - 1)]
            .weight
            .store(weight, Ordering::Relaxed);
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
        for ((subject, queue), count) in &routing.interest {
            let frame =
                crate::cluster::interest_frame(&routing.account, subject, queue.as_deref(), *count);
            if sender.try_send(ServerCommand::Send(frame)).is_err() {
                return;
            }
        }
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
        payload: Publication,
        _sender: &Sender,
    ) -> ServerResult<()> {
        let plan = self.dispatches(subject);
        // A message from a route stops here; its queue list is authoritative.
        let forward = payload.routed.is_none() && !plan.routes.is_empty();
        // A client publisher pauses for any pressured recipient. A route
        // carries every subject from its peer, so a pause for one slow
        // subscriber holds up all traffic behind it: routes pause only for a
        // recipient within a quarter of its limits, a last chance before it
        // is disconnected as a slow consumer (nats-server never pauses them).
        let routed = payload.routed.is_some();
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
                .chain(plan.routes.iter().filter(|_| forward).map(|r| &r.sender))
                .find(|sender| {
                    if routed {
                        sender.is_critical()
                    } else {
                        sender.is_pressured()
                    }
                });
            if let Some(recipient) = recipient {
                let timeout = {
                    let mut budget = self.stall_budget.lock().unwrap();
                    let timeout = budget.pause_duration();
                    if timeout.is_some() {
                        budget.flush_metrics(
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
                    self.stall_budget
                        .lock()
                        .unwrap()
                        .record_pause(started.elapsed());
                }
            }
        }
        let reply = reply_to.map(|s| Bytes::copy_from_slice(s.as_bytes()));
        let mut delivered = 0u64;
        let mut delivered_bytes = 0u64;
        let mut client_delivered = 0u64;
        let mut client_delivered_bytes = 0u64;
        // One local subscriber, or one route and nothing else, batches.
        let route_batch = forward
            && plan.broadcast.is_empty()
            && plan.queues.is_empty()
            && plan.routes.len() == 1;
        let batch =
            (plan.broadcast.len() == 1 && plan.queues.is_empty() && !forward) || route_batch;
        if !batch {
            // Direct admissions, including a no-responders reply to the
            // publisher itself, must not overtake this publisher's held deliveries.
            self.flush_deliveries();
        }
        for dispatch in &plan.broadcast {
            if let Some(bytes) = self.deliver(dispatch, client_id, &reply, &payload, batch) {
                delivered += 1;
                delivered_bytes += bytes as u64;
                client_delivered += 1;
                client_delivered_bytes += bytes as u64;
            }
        }
        // Queue groups each route was selected to deliver to.
        let mut route_queues: Vec<Vec<&str>> = Vec::new();
        for queue in &plan.queues {
            if let Some(routed) = &payload.routed {
                // Only local members exist for a routed message, and only the
                // groups the origin selected for this server receive it.
                let Some(name) = queue
                    .members
                    .first()
                    .and_then(|m| m.subscription.queue.as_deref())
                else {
                    continue;
                };
                if !routed.iter().any(|q| q.as_ref() == name.as_bytes()) {
                    continue;
                }
            }
            // One candidate list across the cluster: local members count one
            // each and a route counts its advertised weight, as nats-server
            // shadows remote queue members by weight. Rotate through it;
            // a local member that cannot take the message yields to the next.
            let locals = queue.members.len();
            let weight = |route: usize, index: usize| {
                let (_, sub) = &plan.routes[route].queues[index];
                if sub.active.load(Ordering::Acquire) {
                    sub.weight.load(Ordering::Relaxed) as usize
                } else {
                    0
                }
            };
            let remote_total: usize = if forward {
                queue.remotes.iter().map(|&(r, i)| weight(r, i)).sum()
            } else {
                0
            };
            let total = locals + remote_total;
            if total == 0 {
                continue;
            }
            let start = queue.next.fetch_add(1, Ordering::Relaxed) % total;
            for offset in 0..total {
                let slot = (start + offset) % total;
                if slot < locals {
                    if let Some(bytes) =
                        self.deliver(&queue.members[slot], client_id, &reply, &payload, false)
                    {
                        delivered += 1;
                        delivered_bytes += bytes as u64;
                        client_delivered += 1;
                        client_delivered_bytes += bytes as u64;
                        break;
                    }
                    continue;
                }
                let mut remaining = slot - locals;
                let chosen = queue.remotes.iter().find(|&&(r, i)| {
                    let w = weight(r, i);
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
                    break;
                }
            }
        }
        if forward {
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
                    self.enqueue_route(&route.sender, |frame| {
                        frame.push_message(
                            header_prefix,
                            reply_field.as_deref(),
                            payload.header_len,
                            &payload.body,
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
                    delivered_bytes += payload.body.len() as u64;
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
            let mut budget = self.stall_budget.lock().unwrap();
            let body_len = payload.body.len() as u64;
            budget.metric_publications += 1;
            budget.metric_bytes += body_len;
            budget.metric_deliveries += delivered;
            budget.metric_delivery_bytes += delivered_bytes;
            if !routed {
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
        routing.insert(client_id, subject, queue_group, sid, sender, false);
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
        self.flush_deliveries();
        self.stall_budget.lock().unwrap().flush_metrics(
            &self.resources.metrics,
            &self.matches,
            self.conn_stats.get().map(Arc::as_ref),
        );
    }

    fn disconnect(&self, client_id: u64) {
        self.flush();
        self.pending.lock().unwrap().recipient = None;
        let mut routing = self.routing.write().unwrap();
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
                Ok(ServerCommand::Frame { bytes: frame, .. }) => {
                    let mut rest = &frame[..];
                    while !rest.is_empty() {
                        let end = rest.windows(2).position(|w| w == b"\r\n").unwrap();
                        let line = std::str::from_utf8(&rest[..end]).unwrap();
                        let parts: Vec<&str> = line.split(' ').collect();
                        assert!(matches!(parts[0], "MSG" | "HMSG" | "RMSG"), "{line}");
                        let verb = if parts[0] == "RMSG" { "RMSG" } else { "MSG" };
                        headers.push(Bytes::from(format!("{verb} {} {} ", parts[1], parts[2])));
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
        assert!(h.pending.lock().unwrap().recipient.is_none());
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
            routed: None,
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
        let stalled = |h: &ClientHandler| h.stall_budget.lock().unwrap().stalled;
        let routed = Publication {
            body: Bytes::from_static(b"r"),
            routed: Some(Vec::new()),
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
            routed: Some(Vec::new()),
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
            let last = h.last_dispatch.lock().unwrap();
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
                routed: Some(queues),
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
}
