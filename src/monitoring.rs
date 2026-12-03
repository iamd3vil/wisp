//! Separate bounded HTTP listener for Prometheus, health probes, and
//! nats-server-compatible JSON monitoring endpoints.
use crate::monitor_state::{
    ClientSnapshot, MonitorState, SubSnapshot, SublistStats, format_duration, format_rfc3339,
    process_rss_bytes,
};
use crate::protocol;
use serde::Serialize;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, atomic::Ordering};
use std::time::{Duration, SystemTime};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinHandle,
};

const DEFAULT_LIMIT: usize = 1024;

pub async fn start(addr: &str, state: Arc<MonitorState>) -> std::io::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    tracing::info!(address=%local_addr, "Monitoring listener started");
    Ok(tokio::spawn(async move {
        let slots = Arc::new(Semaphore::new(64));
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            let Ok(permit) = slots.clone().try_acquire_owned() else {
                drop(stream);
                continue;
            };
            let state = state.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let _ =
                    tokio::time::timeout(Duration::from_secs(2), serve(stream, &state, local_addr))
                        .await;
            });
        }
    }))
}

async fn serve(
    mut stream: TcpStream,
    state: &MonitorState,
    local_addr: SocketAddr,
) -> std::io::Result<()> {
    let mut request = Vec::with_capacity(1024);
    let mut buf = [0; 1024];
    let (status, body, content_type) = loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        request.extend_from_slice(&buf[..n]);
        if request.len() > 8192 {
            break (
                "431 Request Header Fields Too Large",
                "request too large\n".into(),
                "text/plain",
            );
        }
        if request.windows(4).any(|w| w == b"\r\n\r\n") {
            let line =
                std::str::from_utf8(request.split(|b| *b == b'\n').next().unwrap_or_default())
                    .unwrap_or("");
            let mut parts = line.split_whitespace();
            let method = parts.next();
            let target = parts.next();
            let version = parts.next();
            if !matches!(version, Some("HTTP/1.0" | "HTTP/1.1")) || parts.next().is_some() {
                break ("400 Bad Request", "bad request\n".into(), "text/plain");
            }
            if method != Some("GET") {
                break (
                    "405 Method Not Allowed",
                    "GET required\n".into(),
                    "text/plain",
                );
            }
            break route_request(target.unwrap_or(""), state, local_addr);
        }
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

fn route_request(
    target: &str,
    state: &MonitorState,
    local_addr: SocketAddr,
) -> (&'static str, String, &'static str) {
    let (path, query_str) = target.split_once('?').unwrap_or((target, ""));
    let query = parse_query(query_str);
    match path {
        "/metrics" => (
            "200 OK",
            state.resources.metrics.render(&state.resources),
            "text/plain; version=0.0.4; charset=utf-8",
        ),
        "/healthz" => handle_healthz(state, &query),
        "/readyz" if state.resources.metrics.ready.load(Ordering::Acquire) => {
            ("200 OK", "ready\n".into(), "text/plain")
        }
        "/readyz" => (
            "503 Service Unavailable",
            "not ready\n".into(),
            "text/plain",
        ),
        "/varz" => json_response(handle_varz(state, local_addr), &query),
        "/connz" => json_response(handle_connz(state, &query), &query),
        "/subsz" => json_response(handle_subsz(state, &query), &query),
        "/routez" => json_response(handle_routez(state, &query), &query),
        "/accountz" => json_response(handle_accountz(state, &query), &query),
        "/leafz" => json_response(handle_leafz(state, &query), &query),
        "/gatewayz" => json_response(Ok(handle_gatewayz(state)), &query),
        _ => ("404 Not Found", "not found\n".into(), "text/plain"),
    }
}

fn json_response<T: Serialize>(
    result: Result<T, String>,
    query: &BTreeMap<String, String>,
) -> (&'static str, String, &'static str) {
    let value = match result {
        Ok(value) => value,
        Err(message) => return ("400 Bad Request", format!("{message}\n"), "text/plain"),
    };
    let Ok(json) = serde_json::to_string_pretty(&value) else {
        return (
            "500 Internal Server Error",
            "serialization error\n".into(),
            "text/plain",
        );
    };
    if let Some(callback) = query.get("callback").filter(|c| !c.is_empty()) {
        if !valid_jsonp_callback(callback) {
            return (
                "400 Bad Request",
                "invalid callback parameter\n".into(),
                "text/plain",
            );
        }
        return (
            "200 OK",
            format!("{callback}({json})"),
            "application/javascript",
        );
    }
    ("200 OK", json, "application/json")
}

fn valid_jsonp_callback(cb: &str) -> bool {
    let mut bytes = cb.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == b'_' || first == b'$') || cb.len() > 128 {
        return false;
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'$'))
}

fn handle_healthz(
    state: &MonitorState,
    query: &BTreeMap<String, String>,
) -> (&'static str, String, &'static str) {
    for key in ["js-enabled-only", "js-server-only"] {
        if let Some(val) = query.get(key)
            && parse_bool(val).is_none()
        {
            return (
                "400 Bad Request",
                format!("Error decoding boolean for '{key}': invalid syntax\n"),
                "text/plain",
            );
        }
    }
    state.record_http_request("/healthz");
    ("200 OK", "ok\n".into(), "text/plain")
}

fn parse_query(query: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    if query.is_empty() {
        return map;
    }
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(k), percent_decode(v));
    }
    map
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn parse_bool(v: &str) -> Option<bool> {
    match v {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
        _ => None,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SubsOption {
    Off,
    List,
    Detail,
}

fn parse_subs(query: &BTreeMap<String, String>) -> Result<SubsOption, String> {
    let Some(val) = query.get("subs") else {
        return Ok(SubsOption::Off);
    };
    if val.eq_ignore_ascii_case("detail") {
        return Ok(SubsOption::Detail);
    }
    match parse_bool(val) {
        Some(true) => Ok(SubsOption::List),
        Some(false) => Ok(SubsOption::Off),
        None => Err(format!("invalid subs option: {val}")),
    }
}

fn parse_offset(query: &BTreeMap<String, String>) -> Result<usize, String> {
    match query.get("offset") {
        None => Ok(0),
        Some(val) => {
            let n: i64 = val
                .parse()
                .map_err(|_| format!("invalid offset value: {val}"))?;
            Ok(n.max(0) as usize)
        }
    }
}

fn parse_limit(query: &BTreeMap<String, String>, default: usize) -> Result<usize, String> {
    match query.get("limit") {
        None => Ok(default),
        Some(val) => {
            let n: i64 = val
                .parse()
                .map_err(|_| format!("invalid limit value: {val}"))?;
            Ok(if n <= 0 { default } else { n as usize })
        }
    }
}

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Serialize)]
struct EmptyObj {}

#[derive(Serialize)]
struct ClusterVarz {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    addr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cluster_port: Option<u16>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    urls: Vec<String>,
}

#[derive(Serialize)]
struct LeafRemoteVarz {
    local_account: String,
    urls: Vec<String>,
}

#[derive(Serialize, Default)]
struct LeafVarz {
    #[serde(skip_serializing_if = "Option::is_none")]
    host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    auth_timeout: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tls_timeout: Option<f64>,
    #[serde(skip_serializing_if = "is_false")]
    tls_required: bool,
    #[serde(skip_serializing_if = "is_false")]
    tls_verify: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    remotes: Vec<LeafRemoteVarz>,
}

#[derive(Serialize)]
struct TypeStats {
    clients: u64,
    routes: u64,
    gateways: u64,
    leafs: u64,
}

#[derive(Serialize)]
struct Varz {
    server_id: String,
    server_name: String,
    version: String,
    proto: i32,
    go: String,
    host: String,
    port: u16,
    #[serde(skip_serializing_if = "is_false")]
    auth_required: bool,
    #[serde(skip_serializing_if = "is_false")]
    tls_required: bool,
    #[serde(skip_serializing_if = "is_false")]
    tls_verify: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    connect_urls: Vec<String>,
    max_connections: usize,
    ping_interval: u64,
    ping_max: usize,
    http_host: String,
    http_port: u16,
    http_base_path: String,
    https_port: u16,
    auth_timeout: f64,
    max_control_line: usize,
    max_payload: usize,
    max_pending: usize,
    cluster: ClusterVarz,
    gateway: EmptyObj,
    leaf: LeafVarz,
    mqtt: EmptyObj,
    websocket: EmptyObj,
    jetstream: EmptyObj,
    tls_timeout: f64,
    write_deadline: u64,
    start: String,
    now: String,
    uptime: String,
    mem: u64,
    cores: usize,
    cpu: f64,
    connections: usize,
    total_connections: u64,
    routes: usize,
    remotes: usize,
    leafnodes: usize,
    in_msgs: u64,
    in_bytes: u64,
    in_client_msgs: u64,
    in_client_bytes: u64,
    out_msgs: u64,
    out_bytes: u64,
    out_client_msgs: u64,
    out_client_bytes: u64,
    slow_consumers: u64,
    stale_connections: u64,
    stalled_clients: usize,
    subscriptions: usize,
    http_req_stats: BTreeMap<String, u64>,
    config_load_time: String,
    slow_consumer_stats: TypeStats,
    stale_connection_stats: TypeStats,
}

fn handle_varz(state: &MonitorState, local_addr: SocketAddr) -> Result<Varz, String> {
    state.record_http_request("/varz");
    let rt = state.runtime.read().unwrap().clone();
    let metrics = &state.resources.metrics;
    let now = SystemTime::now();
    let connect_urls = state
        .cluster
        .as_ref()
        .map(|c| c.connect_urls())
        .unwrap_or_default();
    let cluster = match &rt.config.cluster {
        Some(c) => ClusterVarz {
            name: Some(c.name.clone()),
            addr: Some(c.host.clone()),
            cluster_port: Some(c.port),
            urls: c
                .routes
                .iter()
                .filter_map(|u| crate::config::route_host_port(u).map(|(h, p)| format!("{h}:{p}")))
                .collect(),
        },
        None => ClusterVarz {
            name: None,
            addr: None,
            cluster_port: None,
            urls: Vec::new(),
        },
    };
    let leaf = match &rt.config.leafnodes {
        Some(l) => {
            let listening = l.listen_enabled();
            let auth_timeout = l
                .authorization
                .as_ref()
                .and_then(|a| a.timeout_ms)
                .unwrap_or(rt.config.auth_timeout_ms) as f64
                / 1000.0;
            let tls_timeout = l
                .tls
                .as_ref()
                .and_then(|t| t.timeout_ms)
                .unwrap_or(rt.config.tls_timeout_ms) as f64
                / 1000.0;
            let remotes = l
                .remotes
                .iter()
                .map(|r| LeafRemoteVarz {
                    local_account: r.local_account().to_owned(),
                    urls: r
                        .all_urls()
                        .into_iter()
                        .filter_map(crate::config::parse_leaf_url)
                        .map(|u| u.host_port())
                        .collect(),
                })
                .collect();
            LeafVarz {
                host: listening.then(|| l.listen_host().to_owned()),
                port: listening.then(|| l.listen_port()),
                auth_timeout: listening.then_some(auth_timeout),
                tls_timeout: listening.then_some(tls_timeout),
                tls_required: listening && l.tls.is_some(),
                tls_verify: listening && l.tls.as_ref().is_some_and(|t| t.verify),
                remotes,
            }
        }
        None => LeafVarz::default(),
    };
    let slow_total = metrics.slow_consumers_total();
    let slow_routes = metrics.slow_routes.load(Ordering::Relaxed);
    let slow_clients = slow_total.saturating_sub(slow_routes);
    let stale_clients = metrics.stale.load(Ordering::Relaxed);
    let stale_routes = metrics.stale_routes.load(Ordering::Relaxed);
    Ok(Varz {
        server_id: rt.server_info.server_id,
        server_name: rt.server_info.server_name,
        version: rt.server_info.version,
        proto: rt.server_info.proto,
        go: rt.server_info.go,
        host: rt.server_info.host,
        port: rt.server_info.port,
        auth_required: rt.server_info.auth_required.unwrap_or(false),
        tls_required: rt.server_info.tls_required.unwrap_or(false),
        tls_verify: rt.server_info.tls_verify.unwrap_or(false),
        connect_urls,
        max_connections: state.resources.settings.max_connections,
        ping_interval: rt.config.ping_interval_ms.saturating_mul(1_000_000),
        ping_max: rt.config.ping_max,
        http_host: local_addr.ip().to_string(),
        http_port: local_addr.port(),
        http_base_path: String::new(),
        https_port: 0,
        auth_timeout: rt.config.auth_timeout_ms as f64 / 1000.0,
        max_control_line: state.resources.settings.max_control_line,
        max_payload: state.resources.settings.max_payload,
        max_pending: rt.config.max_pending_bytes,
        cluster,
        gateway: EmptyObj {},
        leaf,
        mqtt: EmptyObj {},
        websocket: EmptyObj {},
        jetstream: EmptyObj {},
        tls_timeout: rt.config.tls_timeout_ms as f64 / 1000.0,
        write_deadline: rt.config.write_deadline_ms.saturating_mul(1_000_000),
        start: format_rfc3339(metrics.start_time()),
        now: format_rfc3339(now),
        uptime: format_duration(metrics.elapsed()),
        mem: process_rss_bytes(),
        cores: std::thread::available_parallelism().map_or(1, |n| n.get()),
        cpu: state.sample_cpu(),
        connections: state.resources.connections.used.load(Ordering::Relaxed),
        total_connections: metrics.accepted.load(Ordering::Relaxed),
        routes: metrics.routes.load(Ordering::Relaxed),
        remotes: 0,
        leafnodes: metrics.leafnodes.load(Ordering::Relaxed),
        in_msgs: metrics.publications.load(Ordering::Relaxed),
        in_bytes: metrics.publication_bytes.load(Ordering::Relaxed),
        in_client_msgs: metrics.client_publications.load(Ordering::Relaxed),
        in_client_bytes: metrics.client_publication_bytes.load(Ordering::Relaxed),
        out_msgs: metrics.deliveries.load(Ordering::Relaxed),
        out_bytes: metrics.delivery_bytes.load(Ordering::Relaxed),
        out_client_msgs: metrics.client_deliveries.load(Ordering::Relaxed),
        out_client_bytes: metrics.client_delivery_bytes.load(Ordering::Relaxed),
        slow_consumers: slow_total,
        stale_connections: stale_clients + stale_routes,
        stalled_clients: metrics.pressured.load(Ordering::Relaxed),
        subscriptions: state.resources.subscriptions.load(Ordering::Relaxed),
        http_req_stats: state.http_req_stats(),
        config_load_time: format_rfc3339(rt.config_load_time),
        slow_consumer_stats: TypeStats {
            clients: slow_clients,
            routes: slow_routes,
            gateways: 0,
            leafs: 0,
        },
        stale_connection_stats: TypeStats {
            clients: stale_clients,
            routes: stale_routes,
            gateways: 0,
            leafs: 0,
        },
    })
}

#[derive(Serialize)]
struct SubDetail {
    #[serde(skip_serializing_if = "Option::is_none")]
    account: Option<String>,
    subject: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    qgroup: Option<String>,
    sid: String,
    msgs: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    max: Option<u64>,
    cid: u64,
}

impl SubDetail {
    fn from_snapshot(s: SubSnapshot, include_account: bool) -> Self {
        Self {
            account: include_account.then_some(s.account),
            subject: s.subject,
            qgroup: s.qgroup,
            sid: s.sid,
            msgs: s.msgs,
            max: s.max,
            cid: s.cid,
        }
    }
}

#[derive(Serialize)]
struct ConnInfo {
    cid: u64,
    kind: &'static str,
    #[serde(rename = "type")]
    conn_type: &'static str,
    ip: String,
    port: u16,
    start: String,
    last_activity: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    uptime: String,
    idle: String,
    pending_bytes: usize,
    in_msgs: u64,
    out_msgs: u64,
    in_bytes: u64,
    out_bytes: u64,
    subscriptions: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lang: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tls_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tls_cipher_suite: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    authorized_user: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    account: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    subscriptions_list: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    subscriptions_list_detail: Option<Vec<SubDetail>>,
}

#[derive(Serialize)]
struct Connz {
    server_id: String,
    now: String,
    num_connections: usize,
    total: usize,
    offset: usize,
    limit: usize,
    connections: Vec<ConnInfo>,
}

#[derive(Clone, Copy)]
enum ConnStateFilter {
    Open,
    Closed,
    All,
}

#[derive(Clone, Copy)]
enum SortBy {
    Cid,
    Start,
    Subs,
    Pending,
    MsgsTo,
    MsgsFrom,
    BytesTo,
    BytesFrom,
    Last,
    Idle,
    Uptime,
    Stop,
    Reason,
}

fn parse_sort(query: &BTreeMap<String, String>) -> Result<SortBy, String> {
    let Some(val) = query.get("sort").filter(|s| !s.is_empty()) else {
        return Ok(SortBy::Cid);
    };
    match val.to_ascii_lowercase().as_str() {
        "cid" => Ok(SortBy::Cid),
        "start" => Ok(SortBy::Start),
        "subs" => Ok(SortBy::Subs),
        "pending" => Ok(SortBy::Pending),
        "msgs_to" => Ok(SortBy::MsgsTo),
        "msgs_from" => Ok(SortBy::MsgsFrom),
        "bytes_to" => Ok(SortBy::BytesTo),
        "bytes_from" => Ok(SortBy::BytesFrom),
        "last" => Ok(SortBy::Last),
        "idle" => Ok(SortBy::Idle),
        "uptime" => Ok(SortBy::Uptime),
        "stop" => Ok(SortBy::Stop),
        "reason" => Ok(SortBy::Reason),
        _ => Err(format!("invalid sorting option: {val}")),
    }
}

fn parse_state(query: &BTreeMap<String, String>) -> Result<ConnStateFilter, String> {
    let Some(val) = query.get("state").filter(|s| !s.is_empty()) else {
        return Ok(ConnStateFilter::Open);
    };
    match val.to_ascii_lowercase().as_str() {
        "open" => Ok(ConnStateFilter::Open),
        "closed" => Ok(ConnStateFilter::Closed),
        "all" => Ok(ConnStateFilter::All),
        _ => Err(format!("Error decoding state for {val}")),
    }
}

fn handle_connz(state: &MonitorState, query: &BTreeMap<String, String>) -> Result<Connz, String> {
    state.record_http_request("/connz");
    let sort = parse_sort(query)?;
    let subs = parse_subs(query)?;
    let state_filter = parse_state(query)?;
    let auth = match query.get("auth") {
        None => false,
        Some(v) => parse_bool(v).ok_or_else(|| format!("invalid auth option: {v}"))?,
    };
    let cid_filter = match query.get("cid") {
        None => None,
        Some(v) => Some(
            v.parse::<u64>()
                .map_err(|_| format!("invalid cid value: {v}"))?,
        ),
    };
    let offset = parse_offset(query)?;
    let default_limit = if cid_filter.is_some() {
        1
    } else {
        DEFAULT_LIMIT
    };
    let limit = parse_limit(query, default_limit)?;
    let acc_filter = query.get("acc").filter(|s| !s.is_empty());
    let user_filter = query.get("user").filter(|s| !s.is_empty());

    let server_id = state.runtime.read().unwrap().server_info.server_id.clone();
    let server_start = state.resources.metrics.start_time();
    let now = SystemTime::now();
    let now_ns = state.resources.metrics.elapsed_nanos();

    let sub_counts = |account: &str, cid: u64| {
        state
            .accounts
            .get(account)
            .map_or(0, |h| h.client_sub_count(cid))
    };

    let mut list: Vec<ClientSnapshot> = match state_filter {
        ConnStateFilter::Open => state.clients.open_snapshots(server_start, &sub_counts),
        ConnStateFilter::Closed => state.clients.closed_snapshots(),
        ConnStateFilter::All => {
            let mut all = state.clients.open_snapshots(server_start, &sub_counts);
            all.extend(state.clients.closed_snapshots());
            all
        }
    };

    if let Some(acc) = acc_filter {
        list.retain(|c| c.account == *acc);
    }
    if let Some(user) = user_filter {
        list.retain(|c| c.authorized_user.as_deref() == Some(user.as_str()));
    }

    let total = list.len();
    if let Some(cid) = cid_filter {
        list.retain(|c| c.cid == cid);
    }

    list.sort_by(|a, b| {
        let ord = match sort {
            SortBy::Cid => a.cid.cmp(&b.cid),
            SortBy::Start => a.start_ns.cmp(&b.start_ns),
            SortBy::Subs => b.subscriptions.cmp(&a.subscriptions),
            SortBy::Pending => b.pending_bytes.cmp(&a.pending_bytes),
            SortBy::MsgsTo => b.out_msgs.cmp(&a.out_msgs),
            SortBy::MsgsFrom => b.in_msgs.cmp(&a.in_msgs),
            SortBy::BytesTo => b.out_bytes.cmp(&a.out_bytes),
            SortBy::BytesFrom => b.in_bytes.cmp(&a.in_bytes),
            SortBy::Last => b.last_activity_ns.cmp(&a.last_activity_ns),
            SortBy::Idle => b.idle(now_ns).cmp(&a.idle(now_ns)),
            SortBy::Uptime => a.uptime(now_ns).cmp(&b.uptime(now_ns)),
            SortBy::Stop => b.stop_ns.cmp(&a.stop_ns),
            SortBy::Reason => a.reason.cmp(&b.reason),
        };
        ord.then_with(|| a.cid.cmp(&b.cid))
    });

    let page = if offset >= list.len() {
        Vec::new()
    } else {
        let end = offset.saturating_add(limit).min(list.len());
        list.drain(offset..end).collect()
    };

    let connections: Vec<ConnInfo> = page
        .into_iter()
        .map(|c| {
            let (subscriptions_list, subscriptions_list_detail) = if c.open {
                match subs {
                    SubsOption::Off => (None, None),
                    SubsOption::List => {
                        let items: Vec<String> = state
                            .accounts
                            .get(&c.account)
                            .map(|h| {
                                h.client_subscriptions(c.cid)
                                    .into_iter()
                                    .map(|s| s.subject)
                                    .collect()
                            })
                            .unwrap_or_default();
                        ((!items.is_empty()).then_some(items), None)
                    }
                    SubsOption::Detail => {
                        let items: Vec<SubDetail> = state
                            .accounts
                            .get(&c.account)
                            .map(|h| {
                                h.client_subscriptions(c.cid)
                                    .into_iter()
                                    .map(|s| SubDetail::from_snapshot(s, false))
                                    .collect()
                            })
                            .unwrap_or_default();
                        (None, (!items.is_empty()).then_some(items))
                    }
                }
            } else {
                (None, None)
            };
            ConnInfo {
                cid: c.cid,
                kind: "Client",
                conn_type: "nats",
                ip: c.ip.clone(),
                port: c.port,
                start: format_rfc3339(c.start),
                last_activity: format_rfc3339(c.last_activity),
                stop: c.stop.map(format_rfc3339),
                reason: c.reason.clone(),
                uptime: format_duration(c.uptime(now_ns)),
                idle: format_duration(c.idle(now_ns)),
                pending_bytes: c.pending_bytes,
                in_msgs: c.in_msgs,
                out_msgs: c.out_msgs,
                in_bytes: c.in_bytes,
                out_bytes: c.out_bytes,
                subscriptions: c.subscriptions,
                name: c.name,
                lang: c.lang,
                version: c.version,
                tls_version: c.tls_version,
                tls_cipher_suite: c.tls_cipher_suite,
                authorized_user: if auth { c.authorized_user } else { None },
                account: if auth { Some(c.account) } else { None },
                subscriptions_list,
                subscriptions_list_detail,
            }
        })
        .collect();

    Ok(Connz {
        server_id,
        now: format_rfc3339(now),
        num_connections: connections.len(),
        total,
        offset,
        limit,
        connections,
    })
}

#[derive(Serialize)]
struct SublistStatsJson {
    num_subscriptions: usize,
    num_cache: usize,
    num_inserts: u64,
    num_removes: u64,
    num_matches: u64,
    cache_hit_rate: f64,
    max_fanout: usize,
    avg_fanout: f64,
}

impl From<&SublistStats> for SublistStatsJson {
    fn from(s: &SublistStats) -> Self {
        Self {
            num_subscriptions: s.num_subscriptions,
            num_cache: s.num_cache,
            num_inserts: s.num_inserts,
            num_removes: s.num_removes,
            num_matches: s.num_matches,
            cache_hit_rate: s.cache_hit_rate(),
            max_fanout: s.max_fanout,
            avg_fanout: s.avg_fanout(),
        }
    }
}

#[derive(Serialize)]
struct Subsz {
    server_id: String,
    now: String,
    num_subscriptions: usize,
    num_cache: usize,
    num_inserts: u64,
    num_removes: u64,
    num_matches: u64,
    cache_hit_rate: f64,
    max_fanout: usize,
    avg_fanout: f64,
    total: usize,
    offset: usize,
    limit: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    subscriptions_list: Option<Vec<SubDetail>>,
}

fn handle_subsz(state: &MonitorState, query: &BTreeMap<String, String>) -> Result<Subsz, String> {
    state.record_http_request("/subsz");
    let subs_opt = parse_subs(query)?;
    let offset = parse_offset(query)?;
    let limit = parse_limit(query, DEFAULT_LIMIT)?;
    let test = query.get("test").filter(|s| !s.is_empty());
    if let Some(subject) = test
        && !protocol::valid_publish_subject(subject)
    {
        return Err(format!(
            "invalid test subject, must be valid publish subject: {subject}"
        ));
    }
    let acc_filter = query.get("acc").filter(|s| !s.is_empty());
    let handlers = match acc_filter {
        Some(acc) => match state.accounts.get(acc) {
            Some(handler) => vec![(acc.clone(), handler)],
            None => return Err(format!("Account {acc} does not exist")),
        },
        None => state.accounts.entries(),
    };

    let mut aggregate = SublistStats::default();
    for (_, handler) in &handlers {
        aggregate.merge(&handler.sublist_stats());
    }

    let (total, subscriptions_list) = if subs_opt != SubsOption::Off {
        let mut all = Vec::new();
        for (_, handler) in &handlers {
            all.extend(handler.all_client_subscriptions(test.map(String::as_str)));
        }
        let total = all.len();
        let page = if offset >= all.len() {
            Vec::new()
        } else {
            let end = offset.saturating_add(limit).min(all.len());
            all.drain(offset..end)
                .map(|s| SubDetail::from_snapshot(s, true))
                .collect()
        };
        (total, Some(page))
    } else {
        (0, None)
    };

    let server_id = state.runtime.read().unwrap().server_info.server_id.clone();
    Ok(Subsz {
        server_id,
        now: format_rfc3339(SystemTime::now()),
        num_subscriptions: aggregate.num_subscriptions,
        num_cache: aggregate.num_cache,
        num_inserts: aggregate.num_inserts,
        num_removes: aggregate.num_removes,
        num_matches: aggregate.num_matches,
        cache_hit_rate: aggregate.cache_hit_rate(),
        max_fanout: aggregate.max_fanout,
        avg_fanout: aggregate.avg_fanout(),
        total,
        offset,
        limit,
        subscriptions_list,
    })
}

#[derive(Serialize)]
struct RouteInfo {
    rid: u64,
    remote_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    remote_name: Option<String>,
    did_solicit: bool,
    is_configured: bool,
    ip: String,
    port: u16,
    start: String,
    last_activity: String,
    uptime: String,
    idle: String,
    pending_size: usize,
    in_msgs: u64,
    out_msgs: u64,
    in_bytes: u64,
    out_bytes: u64,
    subscriptions: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    subscriptions_list: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    subscriptions_list_detail: Option<Vec<SubDetail>>,
    compression: &'static str,
}

#[derive(Serialize)]
struct Routez {
    server_id: String,
    server_name: String,
    now: String,
    num_routes: usize,
    routes: Vec<RouteInfo>,
}

fn handle_routez(state: &MonitorState, query: &BTreeMap<String, String>) -> Result<Routez, String> {
    state.record_http_request("/routez");
    let subs_opt = parse_subs(query)?;
    let (server_id, server_name) = {
        let rt = state.runtime.read().unwrap();
        (
            rt.server_info.server_id.clone(),
            rt.server_info.server_name.clone(),
        )
    };
    let now = SystemTime::now();
    let now_ns = state.resources.metrics.elapsed_nanos();
    let handlers = state.accounts.all();

    let routes: Vec<RouteInfo> = match &state.cluster {
        Some(cluster) => cluster
            .route_snapshots()
            .into_iter()
            .map(|r| {
                let mut route_subs = Vec::new();
                for handler in &handlers {
                    route_subs.extend(handler.route_subscriptions(r.route_id, r.rid));
                }
                route_subs.sort_by(|a, b| {
                    a.account
                        .cmp(&b.account)
                        .then_with(|| a.subject.cmp(&b.subject))
                        .then_with(|| a.qgroup.cmp(&b.qgroup))
                });
                let sub_count = route_subs.len();
                let (subscriptions_list, subscriptions_list_detail) = match subs_opt {
                    SubsOption::Off => (None, None),
                    SubsOption::List => {
                        let list: Vec<String> = route_subs.into_iter().map(|s| s.subject).collect();
                        ((!list.is_empty()).then_some(list), None)
                    }
                    SubsOption::Detail => {
                        let list: Vec<SubDetail> = route_subs
                            .into_iter()
                            .map(|s| SubDetail::from_snapshot(s, false))
                            .collect();
                        (None, (!list.is_empty()).then_some(list))
                    }
                };
                RouteInfo {
                    rid: r.rid,
                    remote_id: r.remote_id,
                    remote_name: r.remote_name,
                    did_solicit: r.did_solicit,
                    is_configured: r.is_configured,
                    ip: r.ip,
                    port: r.port,
                    start: format_rfc3339(r.start),
                    last_activity: format_rfc3339(r.last_activity),
                    uptime: format_duration(Duration::from_nanos(
                        now_ns.saturating_sub(r.start_ns),
                    )),
                    idle: format_duration(Duration::from_nanos(
                        now_ns.saturating_sub(r.last_activity_ns),
                    )),
                    pending_size: r.pending_size,
                    in_msgs: r.in_msgs,
                    out_msgs: r.out_msgs,
                    in_bytes: r.in_bytes,
                    out_bytes: r.out_bytes,
                    subscriptions: sub_count,
                    subscriptions_list,
                    subscriptions_list_detail,
                    compression: "off",
                }
            })
            .collect(),
        None => Vec::new(),
    };

    Ok(Routez {
        server_id,
        server_name,
        now: format_rfc3339(now),
        num_routes: routes.len(),
        routes,
    })
}

#[derive(Serialize)]
struct AccountDetail {
    account_name: String,
    update_time: String,
    expired: bool,
    complete: bool,
    jetstream_enabled: bool,
    leafnode_connections: usize,
    client_connections: usize,
    subscriptions: usize,
    sublist_stats: SublistStatsJson,
}

#[derive(Serialize)]
struct Accountz {
    server_id: String,
    now: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    accounts: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    account_detail: Option<AccountDetail>,
}

fn handle_accountz(
    state: &MonitorState,
    query: &BTreeMap<String, String>,
) -> Result<Accountz, String> {
    state.record_http_request("/accountz");
    let (server_id, update_time) = {
        let rt = state.runtime.read().unwrap();
        (rt.server_info.server_id.clone(), rt.config_load_time)
    };
    let now = format_rfc3339(SystemTime::now());
    if let Some(acc) = query.get("acc").filter(|s| !s.is_empty()) {
        let Some(handler) = state.accounts.get(acc) else {
            return Err(format!("Account {acc} does not exist"));
        };
        let stats = handler.sublist_stats();
        let detail = AccountDetail {
            account_name: acc.clone(),
            update_time: format_rfc3339(update_time),
            expired: false,
            complete: true,
            jetstream_enabled: false,
            leafnode_connections: state
                .leafnodes
                .as_ref()
                .map_or(0, |l| l.count_for_account(acc)),
            client_connections: state.clients.open_count_for_account(acc),
            subscriptions: stats.num_subscriptions,
            sublist_stats: SublistStatsJson::from(&stats),
        };
        Ok(Accountz {
            server_id,
            now,
            accounts: None,
            account_detail: Some(detail),
        })
    } else {
        let accounts: Vec<String> = state
            .accounts
            .entries()
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        Ok(Accountz {
            server_id,
            now,
            accounts: Some(accounts),
            account_detail: None,
        })
    }
}

#[derive(Serialize)]
struct LeafInfo {
    id: u64,
    name: String,
    is_spoke: bool,
    account: String,
    ip: String,
    port: u16,
    in_msgs: u64,
    out_msgs: u64,
    in_bytes: u64,
    out_bytes: u64,
    subscriptions: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    subscriptions_list: Option<Vec<String>>,
    compression: &'static str,
}

#[derive(Serialize)]
struct Leafz {
    server_id: String,
    now: String,
    leafnodes: usize,
    leafs: Vec<LeafInfo>,
}

fn handle_leafz(state: &MonitorState, query: &BTreeMap<String, String>) -> Result<Leafz, String> {
    state.record_http_request("/leafz");
    let show_subs = match query.get("subs") {
        None => false,
        Some(val) => parse_bool(val).ok_or_else(|| format!("invalid subs option: {val}"))?,
    };
    let acc_filter = query.get("acc").filter(|s| !s.is_empty());
    let server_id = state.runtime.read().unwrap().server_info.server_id.clone();

    let leafs: Vec<LeafInfo> = match &state.leafnodes {
        Some(leafnodes) => leafnodes
            .leaf_snapshots()
            .into_iter()
            .filter(|l| acc_filter.is_none_or(|acc| &l.account == acc))
            .map(|l| {
                let subs = state
                    .accounts
                    .get(&l.account)
                    .map(|h| h.leaf_subscriptions(l.leaf_id))
                    .unwrap_or_default();
                let sub_count = subs.len();
                let subscriptions_list = (show_subs && !subs.is_empty()).then_some(subs);
                LeafInfo {
                    id: l.id,
                    name: l.name,
                    is_spoke: l.is_spoke,
                    account: l.account,
                    ip: l.ip,
                    port: l.port,
                    in_msgs: l.in_msgs,
                    out_msgs: l.out_msgs,
                    in_bytes: l.in_bytes,
                    out_bytes: l.out_bytes,
                    subscriptions: sub_count,
                    subscriptions_list,
                    compression: "off",
                }
            })
            .collect(),
        None => Vec::new(),
    };

    Ok(Leafz {
        server_id,
        now: format_rfc3339(SystemTime::now()),
        leafnodes: leafs.len(),
        leafs,
    })
}

#[derive(Serialize)]
struct Gatewayz {
    server_id: String,
    now: String,
    outbound_gateways: BTreeMap<String, EmptyObj>,
    inbound_gateways: BTreeMap<String, EmptyObj>,
}

fn handle_gatewayz(state: &MonitorState) -> Gatewayz {
    state.record_http_request("/gatewayz");
    let server_id = state.runtime.read().unwrap().server_info.server_id.clone();
    Gatewayz {
        server_id,
        now: format_rfc3339(SystemTime::now()),
        outbound_gateways: BTreeMap::new(),
        inbound_gateways: BTreeMap::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_parsing_handles_percent_encoding_booleans_and_jsonp() {
        let q = parse_query("acc=%24G&subs=detail&offset=-5&limit=0&auth=true");
        assert_eq!(q.get("acc").map(String::as_str), Some("$G"));
        assert!(matches!(parse_subs(&q), Ok(SubsOption::Detail)));
        assert_eq!(parse_offset(&q).unwrap(), 0);
        assert_eq!(parse_limit(&q, DEFAULT_LIMIT).unwrap(), DEFAULT_LIMIT);
        assert_eq!(parse_bool("TRUE"), Some(true));
        assert_eq!(parse_bool("0"), Some(false));
        assert_eq!(parse_bool("nope"), None);
        assert!(valid_jsonp_callback("my_cb.fn$1"));
        assert!(!valid_jsonp_callback("1bad"));
        assert!(!valid_jsonp_callback("cb();alert(1)"));
    }
}
