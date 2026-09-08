//! Per-connection output with bounded admission. Publishers never await socket
//! progress. Accounting includes the batch currently owned by the writer.
use crate::command::ServerCommand;
use crate::resources::Budget;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

static SLOW_CONSUMERS: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_bytes: usize,
    pub max_messages: usize,
    pub write_deadline: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bytes: 64 * 1024 * 1024,
            max_messages: 65_536,
            write_deadline: Duration::from_secs(10),
        }
    }
}

impl Limits {
    pub fn from_env() -> Self {
        fn positive(name: &str, default: usize) -> usize {
            match std::env::var(name) {
                Ok(value) => value
                    .parse::<usize>()
                    .ok()
                    .filter(|v| *v > 0)
                    .unwrap_or_else(|| panic!("{name} must be a positive integer")),
                Err(std::env::VarError::NotPresent) => default,
                Err(_) => panic!("{name} must contain valid text"),
            }
        }
        let defaults = Self::default();
        Self {
            max_bytes: positive("WISP_MAX_PENDING_BYTES", defaults.max_bytes),
            max_messages: positive("WISP_MAX_PENDING_MESSAGES", defaults.max_messages),
            write_deadline: Duration::from_millis(positive("WISP_WRITE_DEADLINE_MS", 10_000) as u64),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseReason {
    Disconnected,
    PendingBytes,
    PendingMessages,
    WriteDeadline,
    GlobalPendingBytes,
}

#[derive(Debug)]
struct Queued {
    command: ServerCommand,
    bytes: usize,
}

#[derive(Debug, Default)]
struct State {
    queue: VecDeque<Queued>,
    pending_bytes: usize,
    pending_messages: usize,
    closed: Option<CloseReason>,
}

#[derive(Debug)]
struct Inner {
    client_id: u64,
    limits: Limits,
    budget: Arc<Budget>,
    metrics: Arc<crate::metrics::Metrics>,
    state: Mutex<State>,
    ready: Notify,
    closed: Notify,
    drained: Notify,
    senders: AtomicUsize,
}

impl Inner {
    // The queue must be detached while holding the admission lock, so no send
    // can race an overflow and re-open or exceed the closed connection's budget.
    fn mark_closed(&self, state: &mut State, reason: CloseReason) -> VecDeque<Queued> {
        self.budget.release(state.pending_bytes);
        state.closed = Some(reason);
        state.pending_bytes = 0;
        state.pending_messages = 0;
        std::mem::take(&mut state.queue)
    }

    fn announce_close(&self, reason: CloseReason, bytes: usize, messages: usize) {
        self.ready.notify_one();
        self.closed.notify_waiters();
        self.drained.notify_waiters();
        let index = match reason {
            CloseReason::PendingBytes => Some(0),
            CloseReason::PendingMessages => Some(1),
            CloseReason::WriteDeadline => Some(2),
            CloseReason::GlobalPendingBytes => Some(3),
            CloseReason::Disconnected => None,
        };
        if let Some(index) = index {
            self.metrics.slow[index].fetch_add(1, Ordering::Relaxed);
        }
        if reason != CloseReason::Disconnected {
            let total = SLOW_CONSUMERS.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::warn!(
                client_id = self.client_id,
                ?reason,
                pending_bytes = bytes,
                pending_messages = messages,
                max_pending_bytes = self.limits.max_bytes,
                max_pending_messages = self.limits.max_messages,
                slow_consumers_total = total,
                "Slow consumer disconnected"
            );
        }
    }

    fn close(&self, reason: CloseReason) {
        let (discarded, bytes, messages) = {
            let mut state = self.state.lock().unwrap();
            if state.closed.is_some() {
                return;
            }
            let bytes = state.pending_bytes;
            let messages = state.pending_messages;
            (self.mark_closed(&mut state, reason), bytes, messages)
        };
        self.announce_close(reason, bytes, messages);
        drop(discarded);
    }
}

#[derive(Debug)]
pub struct Sender(Arc<Inner>);

impl Clone for Sender {
    fn clone(&self) -> Self {
        self.0.senders.fetch_add(1, Ordering::Relaxed);
        Self(self.0.clone())
    }
}
impl Drop for Sender {
    fn drop(&mut self) {
        if self.0.senders.fetch_sub(1, Ordering::AcqRel) == 1 {
            // Production connection teardown is explicit; this also ensures a
            // receiver never waits forever if all producers disappear.
            self.0.ready.notify_one();
        }
    }
}

impl Sender {
    pub fn try_send(&self, command: ServerCommand) -> Result<(), CloseReason> {
        self.try_send_with_pressure(command).map(|_| ())
    }

    /// Return whether admission reached the soft high-water mark.
    pub fn try_send_with_pressure(&self, command: ServerCommand) -> Result<bool, CloseReason> {
        let bytes = command.wire_len();
        let mut state = self.0.state.lock().unwrap();
        if let Some(reason) = state.closed {
            return Err(reason);
        }
        let reason = if bytes > self.0.limits.max_bytes.saturating_sub(state.pending_bytes) {
            Some(CloseReason::PendingBytes)
        } else if state.pending_messages >= self.0.limits.max_messages {
            Some(CloseReason::PendingMessages)
        } else if !self.0.budget.reserve(bytes) {
            Some(CloseReason::GlobalPendingBytes)
        } else {
            None
        };
        if let Some(reason) = reason {
            let pending_bytes = state.pending_bytes;
            let pending_messages = state.pending_messages;
            let discarded = self.0.mark_closed(&mut state, reason);
            drop(state);
            self.0
                .announce_close(reason, pending_bytes, pending_messages);
            drop(discarded);
            return Err(reason);
        }
        let wake = state.queue.is_empty();
        state.pending_bytes += bytes;
        state.pending_messages += 1;
        state.queue.push_back(Queued { command, bytes });
        let pressured = state.pending_bytes
            >= self.0.limits.max_bytes - self.0.limits.max_bytes / 4
            || state.pending_messages
                >= self.0.limits.max_messages - self.0.limits.max_messages / 4;
        drop(state);
        if wake {
            self.0.ready.notify_one();
        }
        Ok(pressured)
    }

    // Control-plane callers retain an async interface, but admission never waits.
    pub async fn send(&self, command: ServerCommand) -> Result<(), CloseReason> {
        self.try_send(command)
    }

    pub fn close(&self, reason: CloseReason) {
        self.0.close(reason);
    }

    pub async fn drained(&self) {
        loop {
            let notified = self.0.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.0.state.lock().unwrap().pending_messages == 0 {
                return;
            }
            notified.await;
        }
    }

    pub async fn closed(&self) {
        loop {
            let notified = self.0.closed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.0.state.lock().unwrap().closed.is_some() {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Debug)]
pub struct Receiver(Arc<Inner>);
impl Drop for Receiver {
    fn drop(&mut self) {
        self.0.close(CloseReason::Disconnected);
    }
}

impl Receiver {
    pub async fn recv_batch(
        &mut self,
        commands: &mut Vec<ServerCommand>,
        threshold: usize,
    ) -> Option<usize> {
        debug_assert!(commands.is_empty());
        loop {
            {
                let mut state = self.0.state.lock().unwrap();
                if state.closed.is_some() {
                    return None;
                }
                if !state.queue.is_empty() {
                    let mut bytes = 0;
                    while let Some(queued) = state.queue.pop_front() {
                        let immediate = matches!(queued.command, ServerCommand::SendImmediate(_));
                        bytes += queued.bytes;
                        commands.push(queued.command);
                        if bytes >= threshold || commands.len() >= 1024 || immediate {
                            break;
                        }
                    }
                    return Some(bytes);
                }
                if self.0.senders.load(Ordering::Acquire) == 0 {
                    return None;
                }
            }
            // Single receiver, notify_one retains a permit across this gap.
            self.0.ready.notified().await;
        }
    }

    pub fn complete_batch(&self, bytes: usize, messages: usize) {
        self.0
            .metrics
            .output_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        let mut state = self.0.state.lock().unwrap();
        if state.closed.is_none() {
            self.0.budget.release(bytes);
            state.pending_bytes -= bytes;
            state.pending_messages -= messages;
            if state.pending_messages == 0 {
                self.0.drained.notify_waiters();
            }
        }
    }

    pub fn close(&self, reason: CloseReason) {
        self.0.close(reason);
    }
    pub fn write_deadline(&self) -> Duration {
        self.0.limits.write_deadline
    }

    #[cfg(test)]
    pub fn try_recv(&mut self) -> Result<ServerCommand, ()> {
        let mut state = self.0.state.lock().unwrap();
        let queued = state.queue.pop_front().ok_or(())?;
        self.0.budget.release(queued.bytes);
        state.pending_bytes -= queued.bytes;
        state.pending_messages -= 1;
        Ok(queued.command)
    }
}

#[cfg(test)]
pub fn channel(client_id: u64, limits: Limits) -> (Sender, Receiver) {
    shared_channel(client_id, limits, Budget::new(usize::MAX))
}
#[cfg(test)]
pub fn shared_channel(client_id: u64, limits: Limits, budget: Arc<Budget>) -> (Sender, Receiver) {
    instrumented_channel(
        client_id,
        limits,
        budget,
        Arc::new(crate::metrics::Metrics::default()),
    )
}
pub fn instrumented_channel(
    client_id: u64,
    limits: Limits,
    budget: Arc<Budget>,
    metrics: Arc<crate::metrics::Metrics>,
) -> (Sender, Receiver) {
    assert!(limits.max_bytes > 0 && limits.max_messages > 0 && !limits.write_deadline.is_zero());
    let inner = Arc::new(Inner {
        client_id,
        limits,
        budget,
        metrics,
        state: Mutex::new(State::default()),
        ready: Notify::new(),
        closed: Notify::new(),
        drained: Notify::new(),
        senders: AtomicUsize::new(1),
    });
    (Sender(inner.clone()), Receiver(inner))
}

#[cfg(test)]
pub fn test_channel(messages: usize) -> (Sender, Receiver) {
    channel(
        0,
        Limits {
            max_messages: messages,
            ..Limits::default()
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn message(n: usize) -> ServerCommand {
        ServerCommand::Send(Bytes::from(vec![b'x'; n]))
    }

    #[tokio::test]
    async fn byte_limit_includes_inflight_batch_and_overflow_closes_every_sender() {
        let (tx, mut rx) = channel(
            0,
            Limits {
                max_bytes: 10,
                ..Limits::default()
            },
        );
        let other = tx.clone();
        tx.try_send(message(10)).unwrap(); // Equality is allowed.
        let mut batch = Vec::new();
        assert_eq!(rx.recv_batch(&mut batch, 64).await, Some(10));
        assert_eq!(other.try_send(message(1)), Err(CloseReason::PendingBytes));
        tx.closed().await; // Also observes closure before registration.
        assert_eq!(tx.try_send(message(1)), Err(CloseReason::PendingBytes));
        rx.complete_batch(10, 1); // Closing while writing must not underflow.
        batch.clear();
        assert_eq!(rx.recv_batch(&mut batch, 64).await, None);
    }

    #[tokio::test]
    async fn completed_writes_release_both_budgets() {
        let (tx, mut rx) = channel(
            0,
            Limits {
                max_bytes: 10,
                max_messages: 1,
                ..Limits::default()
            },
        );
        let mut batch = Vec::new();
        for _ in 0..100 {
            tx.try_send(message(10)).unwrap();
            assert_eq!(rx.recv_batch(&mut batch, 64).await, Some(10));
            rx.complete_batch(10, batch.len());
            batch.clear();
        }
        tx.try_send(message(1)).unwrap();
        assert_eq!(tx.try_send(message(1)), Err(CloseReason::PendingMessages));
        assert!(rx.0.state.lock().unwrap().queue.is_empty());
    }

    #[test]
    fn concurrent_admission_cannot_exceed_limit() {
        let (tx, _rx) = test_channel(100);
        let successes = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let tx = tx.clone();
                let successes = &successes;
                scope.spawn(move || {
                    for _ in 0..100 {
                        if tx.try_send(message(1)).is_ok() {
                            successes.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        assert_eq!(successes.load(Ordering::Relaxed), 100);
        assert_eq!(
            tx.0.state.lock().unwrap().closed,
            Some(CloseReason::PendingMessages)
        );
    }

    #[tokio::test]
    async fn closing_wakes_registered_waiter_and_dropping_receiver_rejects_sends() {
        let (tx, rx) = test_channel(1);
        let waiter = tx.closed();
        tokio::pin!(waiter);
        tokio::select! {
            _ = &mut waiter => panic!("closed too early"),
            _ = tokio::task::yield_now() => {},
        }
        drop(rx);
        tokio::time::timeout(Duration::from_millis(100), waiter)
            .await
            .unwrap();
        assert_eq!(tx.try_send(message(1)), Err(CloseReason::Disconnected));
    }
    #[tokio::test]
    async fn shared_budget_limits_multiple_connections_and_refunds_on_close() {
        let budget = Budget::new(10);
        let (a, mut ar) = shared_channel(1, Limits::default(), budget.clone());
        let (b, _br) = shared_channel(2, Limits::default(), budget.clone());
        a.try_send(message(6)).unwrap();
        let mut batch = Vec::new();
        assert_eq!(ar.recv_batch(&mut batch, 64).await, Some(6));
        assert_eq!(b.try_send(message(5)), Err(CloseReason::GlobalPendingBytes));
        assert_eq!(budget.used.load(Ordering::Relaxed), 6);
        ar.complete_batch(6, 1);
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
        a.try_send(message(10)).unwrap();
        drop(ar);
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
    }
}
