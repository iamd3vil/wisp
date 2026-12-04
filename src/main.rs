#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

mod cluster;
mod command;
mod config;
mod config_format;
mod dispatch_cache;
mod error;
mod handler;
mod heartbeat;
mod leafnode;
mod metrics;
mod monitor_state;
mod monitoring;
mod nkey;
mod outbound;
mod protocol;
mod resources;
mod security;
mod server;
mod small_copy;
mod transport;
mod x509;

use crate::error::ServerResult;
use crate::handler::ClientHandler;
use crate::protocol::ServerInfo;
use crate::server::NatsServer;
use tracing::Level;

const SERVER_NAME: &str = "Wisp";
/// Reported in INFO and /varz; follows the crate version.
const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

#[tokio::main]
async fn main() -> ServerResult<()> {
    // Setup tracing/logging
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO) // Log DEBUG and above
        .init();

    let runtime = std::sync::Arc::new(config::Runtime::load(config::Config::load()?)?);
    let resources = resources::Resources::new(runtime.config.resources);
    // Define Server Info
    let server_info = ServerInfo {
        server_id: format!("{}_{}", SERVER_NAME, uuid::Uuid::new_v4()), // Unique ID
        server_name: SERVER_NAME.to_string(),
        version: SERVER_VERSION.to_string(),
        go: "rustc".to_string(), // Mimic Go client field name convention
        host: runtime.config.host.clone(), // Listen host
        port: runtime.config.port,
        headers: true,
        max_payload: resources.settings.max_payload,
        proto: 1, // Protocol level 1
        auth_required: Some(runtime.security.advertises_auth_required()),
        tls_required: runtime.tls.as_ref().map(|_| true),
        tls_verify: runtime.tls.as_ref().map(|t| t.verify),
        connect_urls: None, // Filled from cluster membership per connection
        ws_connect_urls: None,
        ldm: None,
        git_commit: None,
        jetstream: None, // Persistence is out of scope
        // These can be filled per-client if needed, but are often part of the general INFO
        client_id: None,
        ip: None,
        client_ip: None,
        dialer_tiebreak: None,
        nonce: None,
        cluster: runtime.config.cluster.as_ref().map(|c| c.name.clone()),
        domain: None,
        leafnode_urls: None,
        info_on_connect: None,
        connect_info: None,
        remote_account: None,
        compression: None,
    };
    let cluster = match &runtime.config.cluster {
        Some(config) => Some(cluster::Cluster::new(
            config.clone(),
            &server_info,
            runtime.route_tls.clone(),
            resources.clone(),
        )?),
        None => None,
    };
    let leafnodes = runtime.config.leafnodes.as_ref().map(|config| {
        leafnode::LeafNodes::new(
            config.clone(),
            &server_info,
            runtime.security.clone(),
            runtime.leaf_tls.clone(),
            resources.clone(),
        )
    });
    let handler = ClientHandler::for_account(
        resources.clone(),
        runtime.config.dispatch_cache_capacity,
        "$G",
        cluster.clone(),
    );

    // Create and run the server
    let nats_server = NatsServer::new(
        handler,
        server_info,
        runtime.clone(),
        resources.clone(),
        cluster,
        leafnodes,
    )
    .await?;
    let monitor = if let Some(addr) = &runtime.config.monitor_addr {
        Some(monitoring::start(addr, nats_server.monitor_state()).await?)
    } else {
        None
    };
    let result = nats_server.run().await;
    resources
        .metrics
        .ready
        .store(false, std::sync::atomic::Ordering::Release);
    if let Some(monitor) = monitor {
        monitor.abort();
    }
    result?;

    Ok(())
}
