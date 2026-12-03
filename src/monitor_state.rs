//! Pull-based monitoring state: per-connection counters, live/closed client
//! registry, runtime snapshot, and process/time formatting helpers.
use crate::cluster::{Accounts, Cluster};
use crate::config::Config;
use crate::handler::ClientHandler;
use crate::leafnode::LeafNodes;
use crate::outbound::{CloseReason, Sender};
use crate::protocol::ServerInfo;
use crate::resources::Resources;
use ahash::AHashMap;
use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const DEFAULT_MAX_CLOSED_CLIENTS: usize = 1024;

/// Per-connection inbound counters written only by that connection's task.
/// Updates happen at batch/flush points, never per message on a shared line.
#[derive(Debug, Default)]
pub struct ConnStats {
    in_msgs: AtomicU64,
    in_bytes: AtomicU64,
    last_activity_ns: AtomicU64,
}

impl ConnStats {
    pub fn new(start_ns: u64) -> Self {
        Self {
            in_msgs: AtomicU64::new(0),
            in_bytes: AtomicU64::new(0),
            last_activity_ns: AtomicU64::new(start_ns),
        }
    }

    /// Single-writer addition: avoids atomic RMW on the connection's own counters.
    pub fn add_in(&self, msgs: u64, bytes: u64, now_ns: u64) {
        if msgs != 0 {
            let next_msgs = self.in_msgs.load(Ordering::Relaxed) + msgs;
            self.in_msgs.store(next_msgs, Ordering::Relaxed);
            let next_bytes = self.in_bytes.load(Ordering::Relaxed) + bytes;
            self.in_bytes.store(next_bytes, Ordering::Relaxed);
        }
        self.last_activity_ns.store(now_ns, Ordering::Relaxed);
    }

    pub fn touch(&self, now_ns: u64) {
        self.last_activity_ns.store(now_ns, Ordering::Relaxed);
    }

    pub fn in_msgs(&self) -> u64 {
        self.in_msgs.load(Ordering::Relaxed)
    }

    pub fn in_bytes(&self) -> u64 {
        self.in_bytes.load(Ordering::Relaxed)
    }

    pub fn last_activity_ns(&self) -> u64 {
        self.last_activity_ns.load(Ordering::Relaxed)
    }
}

/// Snapshot of a single subscription for `/connz`, `/subsz`, and `/routez`.
#[derive(Debug, Clone)]
pub struct SubSnapshot {
    pub account: String,
    pub subject: String,
    pub qgroup: Option<String>,
    pub sid: String,
    pub msgs: u64,
    pub max: Option<u64>,
    pub cid: u64,
}

/// Sublist statistics for one account or aggregated across all accounts.
#[derive(Debug, Clone, Default)]
pub struct SublistStats {
    pub num_subscriptions: usize,
    pub num_cache: usize,
    pub num_inserts: u64,
    pub num_removes: u64,
    pub num_matches: u64,
    pub cache_misses: u64,
    pub cache_entries_sampled: usize,
    pub max_fanout: usize,
    pub total_fanout: u64,
}

impl SublistStats {
    pub fn cache_hit_rate(&self) -> f64 {
        if self.num_matches == 0 {
            return 0.0;
        }
        let hits = self.num_matches.saturating_sub(self.cache_misses);
        hits as f64 / self.num_matches as f64
    }

    pub fn avg_fanout(&self) -> f64 {
        if self.cache_entries_sampled == 0 {
            return 0.0;
        }
        self.total_fanout as f64 / self.cache_entries_sampled as f64
    }

    pub fn merge(&mut self, other: &Self) {
        self.num_subscriptions += other.num_subscriptions;
        self.num_cache += other.num_cache;
        self.num_inserts += other.num_inserts;
        self.num_removes += other.num_removes;
        self.num_matches += other.num_matches;
        self.cache_misses += other.cache_misses;
        self.cache_entries_sampled += other.cache_entries_sampled;
        self.max_fanout = self.max_fanout.max(other.max_fanout);
        self.total_fanout += other.total_fanout;
    }
}

/// Metadata set during TLS handshake and CONNECT (never stores credentials).
#[derive(Debug, Clone, Default)]
pub struct ClientMeta {
    pub name: Option<String>,
    pub lang: Option<String>,
    pub version: Option<String>,
    pub account: String,
    pub authorized_user: Option<String>,
    pub tls_version: Option<String>,
    pub tls_cipher_suite: Option<String>,
}

/// Live client entry stored in `ClientRegistry`.
#[derive(Debug)]
struct OpenClient {
    cid: u64,
    ip: String,
    port: u16,
    start: SystemTime,
    start_ns: u64,
    stats: Arc<ConnStats>,
    sender: Mutex<Option<Sender>>,
    meta: Mutex<ClientMeta>,
}

/// Immutable snapshot of a client connection (either open or closed).
#[derive(Debug, Clone)]
pub struct ClientSnapshot {
    pub cid: u64,
    pub ip: String,
    pub port: u16,
    pub start: SystemTime,
    pub start_ns: u64,
    pub last_activity: SystemTime,
    pub last_activity_ns: u64,
    pub stop: Option<SystemTime>,
    pub stop_ns: Option<u64>,
    pub reason: Option<String>,
    pub pending_bytes: usize,
    pub in_msgs: u64,
    pub out_msgs: u64,
    pub in_bytes: u64,
    pub out_bytes: u64,
    pub subscriptions: usize,
    pub name: Option<String>,
    pub lang: Option<String>,
    pub version: Option<String>,
    pub account: String,
    pub authorized_user: Option<String>,
    pub tls_version: Option<String>,
    pub tls_cipher_suite: Option<String>,
    pub open: bool,
}

impl ClientSnapshot {
    pub fn uptime(&self, now_ns: u64) -> Duration {
        let end = self.stop_ns.unwrap_or(now_ns);
        Duration::from_nanos(end.saturating_sub(self.start_ns))
    }

    pub fn idle(&self, now_ns: u64) -> Duration {
        let end = self.stop_ns.unwrap_or(now_ns);
        Duration::from_nanos(end.saturating_sub(self.last_activity_ns))
    }
}

/// Bounded registry of live and recently closed client connections.
#[derive(Debug)]
pub struct ClientRegistry {
    open: Mutex<AHashMap<u64, Arc<OpenClient>>>,
    closed: Mutex<VecDeque<ClientSnapshot>>,
    max_closed: usize,
}

impl ClientRegistry {
    pub fn new(max_closed: usize) -> Self {
        Self {
            open: Mutex::new(AHashMap::new()),
            closed: Mutex::new(VecDeque::with_capacity(max_closed.min(64))),
            max_closed,
        }
    }

    /// Register a newly accepted client connection and return a handle to update
    /// its metadata and record closure.
    pub fn register(
        self: &Arc<Self>,
        cid: u64,
        addr: SocketAddr,
        start_time: SystemTime,
        start_ns: u64,
    ) -> ClientRegistration {
        let stats = Arc::new(ConnStats::new(start_ns));
        let entry = Arc::new(OpenClient {
            cid,
            ip: addr.ip().to_string(),
            port: addr.port(),
            start: start_time,
            start_ns,
            stats: stats.clone(),
            sender: Mutex::new(None),
            meta: Mutex::new(ClientMeta {
                account: "$G".to_owned(),
                ..ClientMeta::default()
            }),
        });
        self.open.lock().unwrap().insert(cid, entry.clone());
        ClientRegistration {
            registry: self.clone(),
            entry,
            closed: false,
            server_start: start_time
                .checked_sub(Duration::from_nanos(start_ns))
                .unwrap_or(start_time),
        }
    }

    pub fn open_count_for_account(&self, account: &str) -> usize {
        let open = self.open.lock().unwrap();
        open.values()
            .filter(|entry| entry.meta.lock().unwrap().account == account)
            .count()
    }

    pub fn open_snapshots(
        &self,
        server_start: SystemTime,
        sub_counts: &impl Fn(&str, u64) -> usize,
    ) -> Vec<ClientSnapshot> {
        let entries: Vec<Arc<OpenClient>> = self.open.lock().unwrap().values().cloned().collect();
        entries
            .into_iter()
            .map(|entry| snapshot_open(&entry, server_start, sub_counts))
            .collect()
    }

    pub fn closed_snapshots(&self) -> Vec<ClientSnapshot> {
        self.closed.lock().unwrap().iter().cloned().collect()
    }

    fn finish(
        &self,
        entry: &OpenClient,
        server_start: SystemTime,
        stop: SystemTime,
        stop_ns: u64,
        reason: String,
    ) {
        self.open.lock().unwrap().remove(&entry.cid);
        if self.max_closed == 0 {
            return;
        }
        let mut snap = snapshot_open(entry, server_start, &|_, _| 0);
        snap.open = false;
        snap.stop = Some(stop);
        snap.stop_ns = Some(stop_ns);
        snap.pending_bytes = 0;
        snap.subscriptions = 0;
        snap.reason = Some(reason);
        let mut closed = self.closed.lock().unwrap();
        if closed.len() >= self.max_closed {
            closed.pop_front();
        }
        closed.push_back(snap);
    }
}

fn snapshot_open(
    entry: &OpenClient,
    server_start: SystemTime,
    sub_counts: &impl Fn(&str, u64) -> usize,
) -> ClientSnapshot {
    let meta = entry.meta.lock().unwrap().clone();
    let sender = entry.sender.lock().unwrap().clone();
    let (pending_bytes, out_msgs, out_bytes, last_write_ns) = match sender {
        Some(sender) => (
            sender.pending_bytes(),
            sender.out_msgs(),
            sender.out_bytes(),
            sender.last_write_ns(),
        ),
        None => (0, 0, 0, 0),
    };
    let in_msgs = entry.stats.in_msgs();
    let in_bytes = entry.stats.in_bytes();
    let last_activity_ns = entry
        .stats
        .last_activity_ns()
        .max(last_write_ns)
        .max(entry.start_ns);
    let last_activity = server_start + Duration::from_nanos(last_activity_ns);
    let subscriptions = sub_counts(&meta.account, entry.cid);
    ClientSnapshot {
        cid: entry.cid,
        ip: entry.ip.clone(),
        port: entry.port,
        start: entry.start,
        start_ns: entry.start_ns,
        last_activity,
        last_activity_ns,
        stop: None,
        stop_ns: None,
        reason: None,
        pending_bytes,
        in_msgs,
        out_msgs,
        in_bytes,
        out_bytes,
        subscriptions,
        name: meta.name,
        lang: meta.lang,
        version: meta.version,
        account: meta.account,
        authorized_user: meta.authorized_user,
        tls_version: meta.tls_version,
        tls_cipher_suite: meta.tls_cipher_suite,
        open: true,
    }
}

/// Cheap cloneable handle for updating a live connection's metadata from its reader task.
#[derive(Clone)]
pub struct ClientUpdater {
    entry: Arc<OpenClient>,
}

impl ClientUpdater {
    pub fn stats(&self) -> Arc<ConnStats> {
        self.entry.stats.clone()
    }

    pub fn set_connect(
        &self,
        name: Option<String>,
        lang: Option<String>,
        version: Option<String>,
        account: String,
        authorized_user: Option<String>,
    ) {
        let mut meta = self.entry.meta.lock().unwrap();
        meta.name = name.filter(|s| !s.is_empty());
        meta.lang = lang.filter(|s| !s.is_empty());
        meta.version = version.filter(|s| !s.is_empty());
        meta.account = account;
        meta.authorized_user = authorized_user.filter(|s| !s.is_empty());
    }
}

/// RAII handle for a registered client connection. Dropping removes the
/// connection from the open map and records it in the closed ring buffer even
/// if the task is aborted on shutdown.
pub struct ClientRegistration {
    registry: Arc<ClientRegistry>,
    entry: Arc<OpenClient>,
    closed: bool,
    server_start: SystemTime,
}

impl ClientRegistration {
    pub fn updater(&self) -> ClientUpdater {
        ClientUpdater {
            entry: self.entry.clone(),
        }
    }

    pub fn stats(&self) -> Arc<ConnStats> {
        self.entry.stats.clone()
    }

    pub fn set_sender(&self, sender: Sender) {
        *self.entry.sender.lock().unwrap() = Some(sender);
    }

    pub fn set_tls(&self, version: Option<String>, cipher_suite: Option<String>) {
        let mut meta = self.entry.meta.lock().unwrap();
        meta.tls_version = version;
        meta.tls_cipher_suite = cipher_suite;
    }

    pub fn close(mut self, stop_ns: u64, reason: impl Into<String>) {
        if !self.closed {
            self.closed = true;
            self.registry.finish(
                &self.entry,
                self.server_start,
                SystemTime::now(),
                stop_ns,
                reason.into(),
            );
        }
    }
}

impl Drop for ClientRegistration {
    fn drop(&mut self) {
        if !self.closed {
            self.closed = true;
            let now = SystemTime::now();
            let stop_ns = now
                .duration_since(self.server_start)
                .unwrap_or_default()
                .as_nanos()
                .min(u64::MAX as u128) as u64;
            self.registry.finish(
                &self.entry,
                self.server_start,
                now,
                stop_ns,
                "Server Shutdown".to_owned(),
            );
        }
    }
}

pub fn close_reason_label(reason: CloseReason) -> &'static str {
    match reason {
        CloseReason::Disconnected => "Client Closed",
        CloseReason::PendingBytes => "Slow Consumer: Pending Bytes",
        CloseReason::PendingMessages => "Slow Consumer: Pending Messages",
        CloseReason::WriteDeadline => "Slow Consumer: Write Deadline",
        CloseReason::GlobalPendingBytes => "Slow Consumer: Global Pending Bytes",
    }
}

/// Snapshot of mutable runtime configuration refreshed on startup and SIGHUP.
#[derive(Debug, Clone)]
pub struct RuntimeSnapshot {
    pub server_info: ServerInfo,
    pub config: Config,
    pub config_load_time: SystemTime,
}

/// Shared state read by HTTP monitoring endpoints on demand.
pub struct MonitorState {
    pub resources: Arc<Resources>,
    pub runtime: Arc<RwLock<RuntimeSnapshot>>,
    pub accounts: Arc<Accounts<ClientHandler>>,
    pub cluster: Option<Arc<Cluster>>,
    pub leafnodes: Option<Arc<LeafNodes>>,
    pub clients: Arc<ClientRegistry>,
    http_req_stats: Mutex<BTreeMap<String, u64>>,
    cpu_sampler: Mutex<CpuSampler>,
}

impl MonitorState {
    pub fn from_parts(
        resources: Arc<Resources>,
        runtime: Arc<RwLock<RuntimeSnapshot>>,
        accounts: Arc<Accounts<ClientHandler>>,
        cluster: Option<Arc<Cluster>>,
        leafnodes: Option<Arc<LeafNodes>>,
        clients: Arc<ClientRegistry>,
    ) -> Arc<Self> {
        Arc::new(Self {
            resources,
            runtime,
            accounts,
            cluster,
            leafnodes,
            clients,
            http_req_stats: Mutex::new(BTreeMap::new()),
            cpu_sampler: Mutex::new(CpuSampler::new()),
        })
    }

    pub fn record_http_request(&self, path: &str) {
        let mut stats = self.http_req_stats.lock().unwrap();
        *stats.entry(path.to_owned()).or_insert(0) += 1;
    }

    pub fn http_req_stats(&self) -> BTreeMap<String, u64> {
        self.http_req_stats.lock().unwrap().clone()
    }

    pub fn sample_cpu(&self) -> f64 {
        self.cpu_sampler.lock().unwrap().sample()
    }
}

/// Pull-based Linux process CPU % sampler backed by `/proc/self/stat`.
struct CpuSampler {
    last_ticks: Option<(u64, Instant)>,
}

impl CpuSampler {
    fn new() -> Self {
        Self {
            last_ticks: read_proc_cpu_ticks().map(|t| (t, Instant::now())),
        }
    }

    fn sample(&mut self) -> f64 {
        let Some(ticks) = read_proc_cpu_ticks() else {
            return 0.0;
        };
        let now = Instant::now();
        let pct = match self.last_ticks {
            Some((prev_ticks, prev_at)) => {
                let dt = now.saturating_duration_since(prev_at).as_secs_f64();
                let d_ticks = ticks.saturating_sub(prev_ticks) as f64;
                if dt > 0.0 {
                    // Linux USER_HZ is 100 ticks/s; (d_ticks / 100) / dt * 100 == d_ticks / dt.
                    let raw = d_ticks / dt;
                    (raw * 10.0).round() / 10.0
                } else {
                    0.0
                }
            }
            None => 0.0,
        };
        self.last_ticks = Some((ticks, now));
        pct
    }
}

fn read_proc_cpu_ticks() -> Option<u64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let after_comm = stat.rsplit_once(')')?.1;
    let mut fields = after_comm.split_ascii_whitespace();
    let utime: u64 = fields.nth(11)?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    Some(utime.saturating_add(stime))
}

/// Pull-based Linux process RSS in bytes from `/proc/self/status`.
pub fn process_rss_bytes() -> u64 {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            if let Some(kb) = rest.split_ascii_whitespace().next()
                && let Ok(kb) = kb.parse::<u64>()
            {
                return kb.saturating_mul(1024);
            }
            break;
        }
    }
    0
}

/// Format a `SystemTime` as RFC 3339 UTC (`2026-12-03T16:20:04.032568126Z`).
pub fn format_rfc3339(time: SystemTime) -> String {
    let dur = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let total_secs = dur.as_secs() as i64;
    let nanos = dur.subsec_nanos();
    let days = total_secs.div_euclid(86_400);
    let rem = total_secs.rem_euclid(86_400) as u64;

    // Howard Hinnant's civil_from_days algorithm.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };

    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;

    if nanos == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
    } else {
        let mut frac = format!("{nanos:09}");
        while frac.ends_with('0') {
            frac.pop();
        }
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{frac}Z")
    }
}

/// Format a duration like nats-server's `myUptime` (`0s`, `45s`, `3m12s`, `1h2m3s`, `2d3h4m5s`).
pub fn format_duration(d: Duration) -> String {
    let total = d.as_secs();
    let days = total / 86_400;
    let hours = (total % 86_400) / 3600;
    let mins = (total % 3600) / 60;
    let secs = total % 60;
    if days > 0 {
        format!("{days}d{hours}h{mins}m{secs}s")
    } else if hours > 0 {
        format!("{hours}h{mins}m{secs}s")
    } else if mins > 0 {
        format!("{mins}m{secs}s")
    } else {
        format!("{secs}s")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_formats_epoch_leap_days_and_nanoseconds() {
        assert_eq!(format_rfc3339(UNIX_EPOCH), "1970-01-01T00:00:00Z");
        // 2024-02-29T12:34:56.005Z == 1709210096s + 5_000_000ns
        let leap = UNIX_EPOCH + Duration::new(1_709_210_096, 5_000_000);
        assert_eq!(format_rfc3339(leap), "2024-02-29T12:34:56.005Z");
        // 2000-02-29T00:00:00Z == 951782400s
        assert_eq!(
            format_rfc3339(UNIX_EPOCH + Duration::from_secs(951_782_400)),
            "2000-02-29T00:00:00Z"
        );
    }

    #[test]
    fn duration_formats_like_nats_server() {
        assert_eq!(format_duration(Duration::from_secs(0)), "0s");
        assert_eq!(format_duration(Duration::from_millis(999)), "0s");
        assert_eq!(format_duration(Duration::from_secs(45)), "45s");
        assert_eq!(format_duration(Duration::from_secs(65)), "1m5s");
        assert_eq!(format_duration(Duration::from_secs(3661)), "1h1m1s");
        assert_eq!(
            format_duration(Duration::from_secs(2 * 86_400 + 3 * 3600 + 4 * 60 + 5)),
            "2d3h4m5s"
        );
    }

    #[test]
    fn closed_client_ring_is_bounded_and_evicts_oldest() {
        let registry = Arc::new(ClientRegistry::new(3));
        let start = SystemTime::now();
        let addr: SocketAddr = "127.0.0.1:12345".parse().unwrap();
        for cid in 1..=5 {
            let reg = registry.register(cid, addr, start, cid * 1000);
            reg.close(cid * 1000 + 500, "Client Closed");
        }
        let closed = registry.closed_snapshots();
        let cids: Vec<u64> = closed.iter().map(|c| c.cid).collect();
        assert_eq!(cids, vec![3, 4, 5]);
        assert!(registry.open_snapshots(start, &|_, _| 0).is_empty());
    }
}
