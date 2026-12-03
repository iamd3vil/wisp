//! Fixed-cardinality Prometheus text exposition. No subjects, users or secrets.
use crate::resources::Resources;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[derive(Debug)]
pub struct Metrics {
    pub ready: AtomicBool,
    pub pressured: AtomicUsize,
    pub accepted: AtomicU64,
    pub server_limit: AtomicU64,
    pub account_limit: AtomicU64,
    pub subscription_limit: AtomicU64,
    pub input_limit: AtomicU64,
    pub publications: AtomicU64,
    pub publication_bytes: AtomicU64,
    pub deliveries: AtomicU64,
    pub delivery_bytes: AtomicU64,
    pub client_publications: AtomicU64,
    pub client_publication_bytes: AtomicU64,
    pub client_deliveries: AtomicU64,
    pub client_delivery_bytes: AtomicU64,
    pub output_bytes: AtomicU64,
    pub no_responders: AtomicU64,
    pub permission_errors: AtomicU64,
    pub auth_errors: AtomicU64,
    pub stale: AtomicU64,
    pub stale_routes: AtomicU64,
    pub tls_errors: AtomicU64,
    pub slow: [AtomicU64; 4],
    pub slow_routes: AtomicU64,
    pub reload_success: AtomicU64,
    pub reload_failure: AtomicU64,
    pub routes: AtomicUsize,
    pub routed_messages: AtomicU64,
    pub leafnodes: AtomicUsize,
    pub leafnode_messages: AtomicU64,
    started: Instant,
    start_time: SystemTime,
    epoch: u64,
}
impl Default for Metrics {
    fn default() -> Self {
        let start_time = SystemTime::now();
        Self {
            ready: AtomicBool::new(false),
            pressured: AtomicUsize::new(0),
            accepted: AtomicU64::new(0),
            server_limit: AtomicU64::new(0),
            account_limit: AtomicU64::new(0),
            subscription_limit: AtomicU64::new(0),
            input_limit: AtomicU64::new(0),
            publications: AtomicU64::new(0),
            publication_bytes: AtomicU64::new(0),
            deliveries: AtomicU64::new(0),
            delivery_bytes: AtomicU64::new(0),
            client_publications: AtomicU64::new(0),
            client_publication_bytes: AtomicU64::new(0),
            client_deliveries: AtomicU64::new(0),
            client_delivery_bytes: AtomicU64::new(0),
            output_bytes: AtomicU64::new(0),
            no_responders: AtomicU64::new(0),
            permission_errors: AtomicU64::new(0),
            auth_errors: AtomicU64::new(0),
            stale: AtomicU64::new(0),
            stale_routes: AtomicU64::new(0),
            tls_errors: AtomicU64::new(0),
            slow: std::array::from_fn(|_| AtomicU64::new(0)),
            slow_routes: AtomicU64::new(0),
            reload_success: AtomicU64::new(0),
            reload_failure: AtomicU64::new(0),
            routes: AtomicUsize::new(0),
            routed_messages: AtomicU64::new(0),
            leafnodes: AtomicUsize::new(0),
            leafnode_messages: AtomicU64::new(0),
            started: Instant::now(),
            start_time,
            epoch: start_time
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        }
    }
}
impl Metrics {
    pub fn start_time(&self) -> SystemTime {
        self.start_time
    }
    pub fn elapsed(&self) -> std::time::Duration {
        self.started.elapsed()
    }
    pub fn elapsed_nanos(&self) -> u64 {
        self.started.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }
    pub fn slow_consumers_total(&self) -> u64 {
        self.slow.iter().map(|c| c.load(Ordering::Relaxed)).sum()
    }
    pub fn render(&self, r: &Resources) -> String {
        use std::fmt::Write;
        let mut text = String::with_capacity(4096);
        macro_rules! metric {
            ($name:literal, $kind:literal, $help:literal, $value:expr) => {
                writeln!(
                    text,
                    concat!(
                        "# HELP wisp_",
                        $name,
                        " ",
                        $help,
                        "\n# TYPE wisp_",
                        $name,
                        " ",
                        $kind,
                        "\nwisp_",
                        $name,
                        " {}"
                    ),
                    $value
                )
                .unwrap();
            };
        }
        macro_rules! counter {
            ($name:literal, $help:literal, $field:ident) => {
                metric!($name, "counter", $help, self.$field.load(Ordering::Relaxed));
            };
        }
        metric!(
            "ready",
            "gauge",
            "Whether the server accepts new client connections.",
            u8::from(self.ready.load(Ordering::Relaxed))
        );
        metric!(
            "pressured_connections",
            "gauge",
            "Connections at or above an output high-water mark.",
            self.pressured.load(Ordering::Acquire)
        );
        metric!(
            "uptime_seconds",
            "gauge",
            "Process uptime in seconds.",
            self.started.elapsed().as_secs_f64()
        );
        metric!(
            "start_time_seconds",
            "gauge",
            "Process start time as Unix seconds.",
            self.epoch
        );
        metric!(
            "connections",
            "gauge",
            "Admitted live connections including handshakes.",
            r.connections.used.load(Ordering::Relaxed)
        );
        metric!(
            "subscriptions",
            "gauge",
            "Active subscriptions across accounts.",
            r.subscriptions.load(Ordering::Relaxed)
        );
        metric!(
            "pending_bytes",
            "gauge",
            "Accounted queued and in-flight outbound protocol bytes.",
            r.pending.used.load(Ordering::Relaxed)
        );
        metric!(
            "input_reserved_bytes",
            "gauge",
            "Reserved inbound publication body bytes.",
            r.input.used.load(Ordering::Relaxed)
        );
        metric!(
            "max_connections",
            "gauge",
            "Configured server connection limit.",
            r.settings.max_connections
        );
        metric!(
            "max_pending_bytes",
            "gauge",
            "Configured aggregate outbound budget.",
            r.pending.max
        );
        metric!(
            "max_input_bytes",
            "gauge",
            "Configured aggregate inbound body budget.",
            r.input.max
        );
        counter!(
            "connections_accepted_total",
            "TCP connections admitted by the server connection cap.",
            accepted
        );
        counter!(
            "connection_limit_rejections_total",
            "Connections rejected by the server cap.",
            server_limit
        );
        counter!(
            "account_connection_limit_rejections_total",
            "Connections rejected by an account cap.",
            account_limit
        );
        counter!(
            "subscription_limit_rejections_total",
            "Subscriptions rejected by connection or account limits.",
            subscription_limit
        );
        counter!(
            "input_limit_rejections_total",
            "Publications rejected by the input budget.",
            input_limit
        );
        counter!(
            "publications_total",
            "Validated authorized publications routed by the server.",
            publications
        );
        counter!(
            "publication_bytes_total",
            "Publication body bytes including any message headers.",
            publication_bytes
        );
        counter!(
            "deliveries_enqueued_total",
            "Subscriber deliveries admitted to outbound queues; not receipt acknowledgements.",
            deliveries
        );
        counter!(
            "output_bytes_total",
            "Protocol bytes in successfully written and flushed batches including controls.",
            output_bytes
        );
        counter!(
            "no_responders_total",
            "Generated no-responder status responses admitted to output.",
            no_responders
        );
        counter!(
            "permission_errors_total",
            "Publish or subscription permission denials.",
            permission_errors
        );
        counter!(
            "authentication_errors_total",
            "Authentication failures or CONNECT timeouts.",
            auth_errors
        );
        counter!(
            "stale_connections_total",
            "Connections closed after missed heartbeats.",
            stale
        );
        counter!(
            "tls_handshake_errors_total",
            "Failed or timed-out TLS handshakes.",
            tls_errors
        );
        counter!(
            "reload_success_total",
            "Successful configuration reloads.",
            reload_success
        );
        metric!(
            "routes",
            "gauge",
            "Established cluster routes to other servers.",
            self.routes.load(Ordering::Relaxed)
        );
        counter!(
            "routed_messages_received_total",
            "Messages received from cluster routes.",
            routed_messages
        );
        metric!(
            "leafnodes",
            "gauge",
            "Established leafnode connections.",
            self.leafnodes.load(Ordering::Relaxed)
        );
        counter!(
            "leafnode_messages_received_total",
            "Messages received from leafnode connections.",
            leafnode_messages
        );
        counter!(
            "reload_failure_total",
            "Rejected configuration reloads.",
            reload_failure
        );
        text.push_str("# HELP wisp_output_limit_disconnects_total Connections closed by output limits or write deadlines.\n# TYPE wisp_output_limit_disconnects_total counter\n");
        for (reason, value) in [
            "pending_bytes",
            "pending_messages",
            "write_deadline",
            "global_pending_bytes",
        ]
        .iter()
        .zip(&self.slow)
        {
            writeln!(
                text,
                "wisp_output_limit_disconnects_total{{reason=\"{reason}\"}} {}",
                value.load(Ordering::Relaxed)
            )
            .unwrap();
        }
        text
    }
}
