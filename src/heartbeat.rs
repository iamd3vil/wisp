//! Server-initiated liveness checks run independently of reads and partial frames.
use crate::command::ServerCommand;
use crate::error::{ServerError, ServerResult};
use crate::outbound::Sender;
use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Clone, Copy)]
pub struct Settings {
    pub interval: Duration,
    pub max_outstanding: usize,
}
impl Settings {
    pub fn from_env() -> Self {
        fn positive(name: &str, default: usize) -> usize {
            std::env::var(name).map_or(default, |s| {
                s.parse()
                    .ok()
                    .filter(|n| *n > 0)
                    .unwrap_or_else(|| panic!("{name} must be a positive integer"))
            })
        }
        Self {
            interval: Duration::from_millis(positive("WISP_PING_INTERVAL_MS", 120_000) as u64),
            max_outstanding: positive("WISP_PING_MAX", 2),
        }
    }
}

#[derive(Default)]
pub struct Heartbeat {
    outstanding: AtomicUsize,
}
impl Heartbeat {
    pub fn pong(&self) {
        self.outstanding.store(0, Ordering::Release);
    }

    pub async fn run(&self, settings: Settings, sender: &Sender) -> ServerResult<()> {
        loop {
            tokio::time::sleep(settings.interval).await;
            if self.outstanding.fetch_add(1, Ordering::AcqRel) >= settings.max_outstanding {
                return Err(ServerError::InvalidProtocol("Stale Connection".into()));
            }
            sender
                .try_send(ServerCommand::SendImmediate(Bytes::from_static(
                    b"PING\r\n",
                )))
                .map_err(|_| ServerError::ClientDisconnected)?;
        }
    }
}
