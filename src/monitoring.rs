//! Separate bounded HTTP listener for Prometheus and health probes.
use crate::resources::Resources;
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinHandle,
};

pub async fn start(addr: &str, resources: Arc<Resources>) -> std::io::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(address=%listener.local_addr()?, "Monitoring listener started");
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
            let resources = resources.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let _ =
                    tokio::time::timeout(Duration::from_secs(2), serve(stream, &resources)).await;
            });
        }
    }))
}
async fn serve(mut stream: TcpStream, resources: &Resources) -> std::io::Result<()> {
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
            let path = parts.next();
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
            break match path.unwrap_or("").split('?').next().unwrap_or("") {
                "/metrics" => (
                    "200 OK",
                    resources.metrics.render(resources),
                    "text/plain; version=0.0.4; charset=utf-8",
                ),
                "/healthz" => ("200 OK", "ok\n".into(), "text/plain"),
                "/readyz" if resources.metrics.ready.load(Ordering::Acquire) => {
                    ("200 OK", "ready\n".into(), "text/plain")
                }
                "/readyz" => (
                    "503 Service Unavailable",
                    "not ready\n".into(),
                    "text/plain",
                ),
                _ => ("404 Not Found", "not found\n".into(), "text/plain"),
            };
        }
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}
