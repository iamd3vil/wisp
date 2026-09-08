#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

mod command;
mod dispatch_cache;
mod error;
mod handler;
mod heartbeat;
mod metrics;
mod monitoring;
mod outbound;
mod protocol;
mod resources;
mod security;
mod server;
mod transport;

use crate::error::ServerResult;
use crate::handler::ClientHandler;
use crate::protocol::ServerInfo;
use crate::server::NatsServer;
use tracing::Level;

// Basic Server Configuration
const SERVER_NAME: &str = "Wisp";
const SERVER_VERSION: &str = "0.1.0";
const DEFAULT_PORT: u16 = 4222;

#[tokio::main]
async fn main() -> ServerResult<()> {
    // Setup tracing/logging
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO) // Log DEBUG and above
        .init();

    let resources = resources::Resources::new(resources::Settings::from_env());
    let tls = transport::TlsSettings::from_env()?;
    let security = std::sync::Arc::new(security::Security::from_env()?);
    let port = std::env::var("WISP_PORT")
        .ok()
        .map(|s| s.parse::<u16>().expect("WISP_PORT must be a valid port"))
        .unwrap_or(DEFAULT_PORT);
    let listen_addr = format!("0.0.0.0:{}", port);

    // Create the handler instance
    let handler = ClientHandler::with_resources(resources.clone());

    // Define Server Info
    let server_info = ServerInfo {
        server_id: format!("{}_{}", SERVER_NAME, uuid::Uuid::new_v4()), // Unique ID
        server_name: SERVER_NAME.to_string(),
        version: SERVER_VERSION.to_string(),
        go: "rustc".to_string(),     // Mimic Go client field name convention
        host: "0.0.0.0".to_string(), // Listen host
        port,
        headers: true,
        max_payload: resources.settings.max_payload,
        proto: 1, // Protocol level 1
        auth_required: Some(security.enabled()),
        tls_required: tls.as_ref().map(|_| true),
        tls_verify: tls.as_ref().map(|t| t.verify),
        connect_urls: None, // Add cluster discovery URLs if needed
        ws_connect_urls: None,
        ldm: None,
        git_commit: None,
        jetstream: None, // No JetStream support yet
        // These can be filled per-client if needed, but are often part of the general INFO
        client_id: None,
        ip: None,
        client_ip: None,
        nonce: None,
        cluster: None,
        domain: None,
    };

    // Create and run the server
    let nats_server = NatsServer::new(
        &listen_addr,
        handler,
        server_info,
        security,
        tls,
        resources.clone(),
    )
    .await?;
    resources
        .metrics
        .ready
        .store(true, std::sync::atomic::Ordering::Release);
    let monitor = if let Ok(addr) = std::env::var("WISP_MONITOR_ADDR") {
        Some(monitoring::start(&addr, resources.clone()).await?)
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

    Ok(()) // Although run() is an infinite loop typically
}
