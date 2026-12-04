//! Per-connection output with bounded admission and pressure notifications.
//! Accounting includes both queues and the batch currently owned by the writer.
use crate::command::ServerCommand;
use crate::resources::Budget;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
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
            max_messages: 524_288,
            write_deadline: Duration::from_secs(10),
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

/// Allocation unit for producer frames: one full batch plus headroom for the
/// message that crosses the 64 KiB flush threshold.
const FRAME_CHUNK: usize = 72 * 1024;
/// Allocation unit for header-only buffers when payloads stay zero-copy.
const HEADER_CHUNK: usize = 4 * 1024;
/// Payloads at or above this size stay in their shared `Bytes` buffers and are
/// written via `writev`, avoiding copying them into a contiguous frame.
const ZERO_COPY_PAYLOAD_BYTES: usize = 512;
/// Small flushed batches (below one quarter of a 64 KiB read chunk) are copied
/// into exact-sized `Bytes` frames instead of pinning shared 64 KiB read chunks
/// or 72 KiB producer frame chunks, bounding memory amplification to <= 4x when
/// a slow subscriber is interleaved with fast subjects on the same publisher.
const COMPACT_BATCH_BYTES: usize = 16 * 1024;

/// Deliveries a producer has accepted locally but not yet handed to a
/// recipient, already encoded as one wire frame (contiguous for small payloads,
/// or pre-encoded headers paired with shared `Bytes` payloads for larger ones).
/// One admission then moves the whole frame, so many publications share a
/// single reservation, critical section, queue entry, and writer wake-up, and
/// a backlog costs the recipient its protocol bytes rather than a queue entry
/// per message.
#[derive(Debug, Default)]
pub struct Batch {
    frame: bytes::BytesMut,
    header_ends: Vec<u32>,
    payloads: Vec<bytes::Bytes>,
    wire_bytes: usize,
    messages: usize,
    payload_bytes: usize,
}

impl Batch {
    #[cfg(test)]
    pub fn push(&mut self, command: ServerCommand) {
        let (_, payload) = command.delivery_stats();
        command.encode(&mut self.frame);
        self.wire_bytes = self.frame.len();
        self.messages += 1;
        self.payload_bytes += payload as usize;
    }
    /// Encode a message into this batch. Small payloads are copied into one
    /// contiguous wire buffer; larger payloads stay in `payload` and are
    /// interleaved with pre-encoded headers for `writev`.
    pub fn push_message_bytes(
        &mut self,
        header_prefix: &[u8],
        reply_to: Option<&[u8]>,
        header_len: Option<usize>,
        payload: bytes::Bytes,
    ) {
        use bytes::BufMut;
        let plen = payload.len();
        if plen < ZERO_COPY_PAYLOAD_BYTES && self.payloads.is_empty() {
            // Upper bound: H, prefix, reply and space, two sizes, CRLFs, payload.
            let needed = header_prefix.len() + reply_to.map_or(0, |r| r.len() + 1) + 48 + plen;
            if self.frame.capacity() - self.frame.len() < needed {
                // Grow in whole chunks: frames split off a chunk keep sharing its
                // remainder, where doubling from empty reallocated and copied the
                // partial frame several times per batch.
                self.frame.reserve(needed.max(FRAME_CHUNK));
            }
            crate::command::encode_message(
                &mut self.frame,
                header_prefix,
                reply_to,
                header_len,
                &payload,
            );
            self.wire_bytes = self.frame.len();
        } else {
            // Reserve room for optional previous CRLF + header + final CRLF.
            let needed = header_prefix.len() + reply_to.map_or(0, |r| r.len() + 1) + 52;
            if self.frame.capacity() - self.frame.len() < needed {
                self.frame.reserve(needed.max(HEADER_CHUNK));
            }
            let has_prev = !self.payloads.is_empty();
            if !has_prev {
                // Pre-size for a typical 64 KiB batch of 1 KiB messages to avoid
                // repeated doubling allocations per batch.
                self.header_ends.reserve(64);
                self.payloads.reserve(64);
            }
            let header_bytes = if needed <= 128 && reply_to.is_none() && header_len.is_none() {
                // Fast path: assemble the short header on the stack and copy into
                // `self.frame` in one slice extend instead of 4 separate put_slice calls.
                let mut stack = [0u8; 128];
                let mut pos = 0usize;
                if has_prev {
                    stack[0] = b'\r';
                    stack[1] = b'\n';
                    pos = 2;
                }
                let hdr_start = pos;
                let pfx_len = header_prefix.len();
                stack[pos..pos + pfx_len].copy_from_slice(header_prefix);
                pos += pfx_len;
                let mut size_buf = itoa::Buffer::new();
                let sz = size_buf.format(plen).as_bytes();
                stack[pos..pos + sz.len()].copy_from_slice(sz);
                pos += sz.len();
                stack[pos] = b'\r';
                stack[pos + 1] = b'\n';
                pos += 2;
                self.frame.extend_from_slice(&stack[..pos]);
                pos - hdr_start
            } else {
                if has_prev {
                    // Previous message's trailing CRLF was already counted in wire_bytes.
                    self.frame.put_slice(b"\r\n");
                }
                let before = self.frame.len();
                crate::command::encode_message_header(
                    &mut self.frame,
                    header_prefix,
                    reply_to,
                    header_len,
                    plen,
                );
                self.frame.len() - before
            };
            self.header_ends.push(self.frame.len() as u32);
            self.payloads.push(payload);
            self.wire_bytes += header_bytes + plen + 2;
        }
        self.messages += 1;
        self.payload_bytes += plen;
    }
    pub fn messages(&self) -> usize {
        self.messages
    }
    pub fn is_empty(&self) -> bool {
        self.messages == 0
    }
    pub fn bytes(&self) -> usize {
        self.wire_bytes
    }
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
    is_route: bool,
    limits: Limits,
    budget: Arc<Budget>,
    metrics: Arc<crate::metrics::Metrics>,
    state: Mutex<State>,
    ready: Notify,
    closed: Notify,
    drained: Notify,
    relief: Notify,
    pressured: AtomicBool,
    critical: AtomicBool,
    senders: AtomicUsize,
    // Single-writer counters updated only by the connection's writer task.
    out_msgs: AtomicU64,
    out_bytes: AtomicU64,
    last_write_ns: AtomicU64,
}

/// Ceilings for the pressure mark. Under sustained overload the backlog
/// settles at the mark, so it sets steady-state memory; the caps above it are
/// only burst headroom for a consumer that pauses. A few MiB keeps the writer
/// supplied with full batches (no throughput change at 8M msgs/s down to about
/// 1.5 MiB), where half of the default caps held 22 MiB per pressured recipient.
const PRESSURE_BYTES: usize = 4 * 1024 * 1024;
const PRESSURE_MESSAGES: usize = 32_768;

impl State {
    fn pressured(&self, limits: Limits) -> bool {
        // Half of either limit, capped so that a large limit buys headroom
        // for stalls rather than a deeper standing backlog.
        self.pending_bytes >= limits.max_bytes.div_ceil(2).min(PRESSURE_BYTES)
            || self.pending_messages >= limits.max_messages.div_ceil(2).min(PRESSURE_MESSAGES)
    }

    /// Within a quarter of either limit: the recipient is close to being
    /// disconnected as a slow consumer. Routes pause only for this.
    fn critical(&self, limits: Limits) -> bool {
        self.pending_bytes >= limits.max_bytes - limits.max_bytes / 4
            || self.pending_messages >= limits.max_messages - limits.max_messages / 4
    }
}

impl Inner {
    // Called under the queue lock; only transitions modify the global gauge.
    fn set_pressure(&self, pressured: bool) {
        if self.pressured.load(Ordering::Relaxed) == pressured {
            return;
        }
        self.pressured.store(pressured, Ordering::Release);
        if pressured {
            self.metrics.pressured.fetch_add(1, Ordering::AcqRel);
        } else {
            self.metrics.pressured.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Refreshes both marks from `state`; returns whether it is pressured.
    fn update_marks(&self, state: &State) -> bool {
        let pressured = state.pressured(self.limits);
        self.set_pressure(pressured);
        // Store only on transitions: producers and the writer share this line.
        let critical = pressured && state.critical(self.limits);
        if self.critical.load(Ordering::Relaxed) != critical {
            self.critical.store(critical, Ordering::Release);
        }
        pressured
    }

    // The queue must be detached while holding the admission lock, so no send
    // can race an overflow and re-open or exceed the closed connection's budget.
    fn mark_closed(&self, state: &mut State, reason: CloseReason) -> VecDeque<Queued> {
        self.budget.release(state.pending_bytes);
        state.closed = Some(reason);
        self.set_pressure(false);
        self.critical.store(false, Ordering::Release);
        state.pending_bytes = 0;
        state.pending_messages = 0;
        std::mem::take(&mut state.queue)
    }

    fn announce_close(&self, reason: CloseReason, bytes: usize, messages: usize) {
        self.ready.notify_one();
        self.closed.notify_waiters();
        self.drained.notify_waiters();
        self.relief.notify_waiters();
        let index = match reason {
            CloseReason::PendingBytes => Some(0),
            CloseReason::PendingMessages => Some(1),
            CloseReason::WriteDeadline => Some(2),
            CloseReason::GlobalPendingBytes => Some(3),
            CloseReason::Disconnected => None,
        };
        if let Some(index) = index {
            self.metrics.slow[index].fetch_add(1, Ordering::Relaxed);
            if self.is_route {
                self.metrics.slow_routes.fetch_add(1, Ordering::Relaxed);
            }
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
        self.admit(bytes, 1, |queue| queue.push_back(Queued { command, bytes }))
    }

    /// Admit every delivery in `batch` as one frame with one reservation and
    /// one critical section. Admission is all or nothing: a batch that would
    /// exceed a cap closes the connection exactly as its first over-limit
    /// message would. The batch is always left empty.
    pub fn try_send_batch(&self, batch: &mut Batch) -> Result<bool, CloseReason> {
        use bytes::BufMut;
        if batch.is_empty() {
            return Ok(self.is_pressured());
        }
        let bytes = std::mem::take(&mut batch.wire_bytes);
        let messages = std::mem::take(&mut batch.messages);
        let payload_bytes = std::mem::take(&mut batch.payload_bytes);
        let command = if batch.payloads.is_empty() {
            let frame_bytes = if bytes < COMPACT_BATCH_BYTES {
                let copy = bytes::Bytes::copy_from_slice(&batch.frame);
                batch.frame.clear();
                copy
            } else {
                batch.frame.split().freeze()
            };
            ServerCommand::Frame {
                bytes: frame_bytes,
                vectored: None,
                wire_bytes: bytes,
                messages,
                payload_bytes,
            }
        } else if bytes < COMPACT_BATCH_BYTES {
            // Compact small interleaved/partial flushes into an exact-sized
            // contiguous frame so they release shared 64 KiB read chunks.
            let mut compact = bytes::BytesMut::with_capacity(bytes);
            let mut start = 0usize;
            for (&end, payload) in batch.header_ends.iter().zip(&batch.payloads) {
                let end = end as usize;
                compact.put_slice(&batch.frame[start..end]);
                compact.put_slice(payload);
                start = end;
            }
            compact.put_slice(&batch.frame[start..]);
            compact.put_slice(b"\r\n");
            batch.frame.clear();
            batch.header_ends.clear();
            batch.payloads.clear();
            ServerCommand::Frame {
                bytes: compact.freeze(),
                vectored: None,
                wire_bytes: bytes,
                messages,
                payload_bytes,
            }
        } else {
            batch.frame.put_slice(b"\r\n");
            ServerCommand::Frame {
                bytes: batch.frame.split().freeze(),
                vectored: Some(Box::new(crate::command::VectoredParts {
                    header_ends: std::mem::take(&mut batch.header_ends),
                    payloads: std::mem::take(&mut batch.payloads),
                })),
                wire_bytes: bytes,
                messages,
                payload_bytes,
            }
        };
        self.admit(bytes, messages, |queue| {
            queue.push_back(Queued { command, bytes })
        })
    }

    fn admit(
        &self,
        bytes: usize,
        messages: usize,
        enqueue: impl FnOnce(&mut VecDeque<Queued>),
    ) -> Result<bool, CloseReason> {
        // Reserve shared capacity before taking the recipient lock. The lease
        // refunds every rejected/closed admission; accepted State owns it below.
        let reservation = self.0.budget.borrow_lease(bytes);
        let mut state = self.0.state.lock().unwrap();
        if let Some(reason) = state.closed {
            return Err(reason);
        }
        let reason = if bytes > self.0.limits.max_bytes.saturating_sub(state.pending_bytes) {
            Some(CloseReason::PendingBytes)
        } else if messages
            > self
                .0
                .limits
                .max_messages
                .saturating_sub(state.pending_messages)
        {
            Some(CloseReason::PendingMessages)
        } else if reservation.is_none() {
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
        state.pending_messages += messages;
        enqueue(&mut state.queue);
        // Transfer the reservation to State until complete_batch or close.
        std::mem::forget(reservation.unwrap());
        let pressured = self.0.update_marks(&state);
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

    /// Whether both senders feed the same connection.
    pub fn same_channel(&self, other: &Sender) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub fn is_pressured(&self) -> bool {
        self.0.pressured.load(Ordering::Acquire)
    }

    /// Whether the recipient is within a quarter of its pending limits.
    pub fn is_critical(&self) -> bool {
        self.0.critical.load(Ordering::Acquire)
    }

    /// The caller supplies the bounded timeout shared across all recipients.
    pub async fn pressure_relieved(&self) {
        loop {
            let notified = self.0.relief.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.0.state.lock().unwrap();
                if state.closed.is_some() || !state.pressured(self.0.limits) {
                    return;
                }
            }
            notified.await;
        }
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

    pub fn pending_bytes(&self) -> usize {
        self.0.state.lock().unwrap().pending_bytes
    }

    pub fn out_msgs(&self) -> u64 {
        self.0.out_msgs.load(Ordering::Relaxed)
    }

    pub fn out_bytes(&self) -> u64 {
        self.0.out_bytes.load(Ordering::Relaxed)
    }

    pub fn last_write_ns(&self) -> u64 {
        self.0.last_write_ns.load(Ordering::Relaxed)
    }

    pub fn close_reason(&self) -> Option<CloseReason> {
        self.0.state.lock().unwrap().closed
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
pub struct Receiver {
    inner: Arc<Inner>,
    // These commands still count toward pending bytes/messages until written.
    queue: VecDeque<Queued>,
    inflight_msgs: u64,
    inflight_bytes: u64,
}
impl Drop for Receiver {
    fn drop(&mut self) {
        self.inner.close(CloseReason::Disconnected);
    }
}

impl Receiver {
    /// Return the protocol bytes and messages moved into `commands`.
    pub async fn recv_batch(
        &mut self,
        commands: &mut Vec<ServerCommand>,
        threshold: usize,
    ) -> Option<(usize, usize)> {
        debug_assert!(commands.is_empty());
        loop {
            {
                let mut state = self.inner.state.lock().unwrap();
                if state.closed.is_some() {
                    drop(state);
                    self.queue.clear();
                    return None;
                }
                if self.queue.is_empty() {
                    // Move ownership in constant time. Encoding/draining a batch
                    // must not hold the queue lock against concurrent publishers.
                    std::mem::swap(&mut self.queue, &mut state.queue);
                }
                if self.queue.is_empty() && self.inner.senders.load(Ordering::Acquire) == 0 {
                    return None;
                }
            }
            if !self.queue.is_empty() {
                let (mut bytes, mut messages) = (0, 0);
                let (mut delivered_msgs, mut delivered_bytes) = (0u64, 0u64);
                while let Some(queued) = self.queue.pop_front() {
                    let immediate = matches!(queued.command, ServerCommand::SendImmediate(_));
                    bytes += queued.bytes;
                    messages += queued.command.messages();
                    let (dm, db) = queued.command.delivery_stats();
                    delivered_msgs += dm;
                    delivered_bytes += db;
                    commands.push(queued.command);
                    if bytes >= threshold || messages >= 1024 || immediate {
                        break;
                    }
                }
                self.inflight_msgs = delivered_msgs;
                self.inflight_bytes = delivered_bytes;
                return Some((bytes, messages));
            }
            // Single receiver, notify_one retains a permit across this gap.
            self.inner.ready.notified().await;
        }
    }

    pub fn complete_batch(&mut self, bytes: usize, messages: usize) {
        self.inner
            .metrics
            .output_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        let delivered_msgs = std::mem::take(&mut self.inflight_msgs);
        let delivered_bytes = std::mem::take(&mut self.inflight_bytes);
        if delivered_msgs > 0 {
            let out_msgs = self.inner.out_msgs.load(Ordering::Relaxed) + delivered_msgs;
            self.inner.out_msgs.store(out_msgs, Ordering::Relaxed);
            let out_bytes = self.inner.out_bytes.load(Ordering::Relaxed) + delivered_bytes;
            self.inner.out_bytes.store(out_bytes, Ordering::Relaxed);
            self.inner
                .last_write_ns
                .store(self.inner.metrics.elapsed_nanos(), Ordering::Relaxed);
        }
        let mut state = self.inner.state.lock().unwrap();
        if state.closed.is_none() {
            let pressured = state.pressured(self.inner.limits);
            self.inner.budget.release(bytes);
            state.pending_bytes -= bytes;
            state.pending_messages -= messages;
            let drained = state.pending_messages == 0;
            let now_pressured = self.inner.update_marks(&state);
            let relieved = pressured && !now_pressured;
            drop(state);
            if drained {
                self.inner.drained.notify_waiters();
            }
            if relieved {
                self.inner.relief.notify_waiters();
            }
        }
    }

    pub fn close(&self, reason: CloseReason) {
        self.inner.close(reason);
    }
    pub fn write_deadline(&self) -> Duration {
        self.inner.limits.write_deadline
    }

    #[cfg(test)]
    pub fn try_recv(&mut self) -> Result<ServerCommand, ()> {
        let mut state = self.inner.state.lock().unwrap();
        if state.closed.is_some() {
            return Err(());
        }
        let queued = self
            .queue
            .pop_front()
            .or_else(|| state.queue.pop_front())
            .ok_or(())?;
        self.inner.budget.release(queued.bytes);
        state.pending_bytes -= queued.bytes;
        state.pending_messages -= queued.command.messages();
        let pressured = self.inner.update_marks(&state);
        if !pressured {
            self.inner.relief.notify_waiters();
        }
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
    instrumented_channel_inner(client_id, false, limits, budget, metrics)
}
pub fn instrumented_route_channel(
    client_id: u64,
    limits: Limits,
    budget: Arc<Budget>,
    metrics: Arc<crate::metrics::Metrics>,
) -> (Sender, Receiver) {
    instrumented_channel_inner(client_id, true, limits, budget, metrics)
}
fn instrumented_channel_inner(
    client_id: u64,
    is_route: bool,
    limits: Limits,
    budget: Arc<Budget>,
    metrics: Arc<crate::metrics::Metrics>,
) -> (Sender, Receiver) {
    assert!(limits.max_bytes > 0 && limits.max_messages > 0 && !limits.write_deadline.is_zero());
    let inner = Arc::new(Inner {
        client_id,
        is_route,
        limits,
        budget,
        metrics,
        state: Mutex::new(State::default()),
        ready: Notify::new(),
        closed: Notify::new(),
        drained: Notify::new(),
        relief: Notify::new(),
        pressured: AtomicBool::new(false),
        critical: AtomicBool::new(false),
        senders: AtomicUsize::new(1),
        out_msgs: AtomicU64::new(0),
        out_bytes: AtomicU64::new(0),
        last_write_ns: AtomicU64::new(0),
    });
    (
        Sender(inner.clone()),
        Receiver {
            inner,
            queue: VecDeque::new(),
            inflight_msgs: 0,
            inflight_bytes: 0,
        },
    )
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

    #[test]
    fn pressure_mark_is_capped_below_large_limits() {
        let (tx, _rx) = test_channel(Limits::default().max_messages);
        for _ in 1..PRESSURE_MESSAGES {
            tx.try_send(message(1)).unwrap();
        }
        assert!(!tx.is_pressured());
        assert!(tx.try_send_with_pressure(message(1)).unwrap());
        let (tx, _rx) = test_channel(Limits::default().max_messages);
        assert!(
            !tx.try_send_with_pressure(message(PRESSURE_BYTES - 1))
                .unwrap()
        );
        assert!(tx.try_send_with_pressure(message(1)).unwrap());
    }

    #[test]
    fn critical_mark_is_three_quarters_of_a_limit_and_clears_on_drain() {
        let (tx, mut rx) = test_channel(8);
        for _ in 0..5 {
            tx.try_send(message(1)).unwrap();
        }
        assert!(tx.is_pressured() && !tx.is_critical());
        tx.try_send(message(1)).unwrap();
        assert!(tx.is_critical());
        rx.try_recv().unwrap();
        assert!(tx.is_pressured() && !tx.is_critical());
        let (tx, _rx) = test_channel(Limits::default().max_messages);
        let limit = Limits::default().max_bytes;
        tx.try_send(message(limit - limit / 4 - 1)).unwrap();
        assert!(!tx.is_critical());
        tx.try_send(message(1)).unwrap();
        assert!(tx.is_critical());
    }

    #[tokio::test]
    async fn pressure_relief_wakes_all_waiters_before_full_drain_and_on_close() {
        let (tx, mut rx) = test_channel(5);
        for _ in 0..3 {
            tx.try_send(message(1)).unwrap();
        }
        let other = tx.clone();
        let waiters = async {
            tokio::join!(tx.pressure_relieved(), other.pressure_relieved());
        };
        tokio::pin!(waiters);
        tokio::select! {
            _ = &mut waiters => panic!("pressure relieved before any progress"),
            _ = tokio::task::yield_now() => {},
        }
        let mut batch = Vec::new();
        assert_eq!(rx.recv_batch(&mut batch, 1).await, Some((1, 1)));
        rx.complete_batch(1, 1);
        // Two commands remain pending: relief does not require an empty queue.
        tokio::time::timeout(Duration::from_millis(100), &mut waiters)
            .await
            .unwrap();
        tx.pressure_relieved().await; // Recovery before registration is observed.
        tx.try_send(message(1)).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(2), tx.pressure_relieved())
                .await
                .is_err()
        );
        tx.close(CloseReason::Disconnected);
        tokio::time::timeout(Duration::from_millis(100), tx.pressure_relieved())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn batch_admission_is_fifo_and_all_or_nothing() {
        let budget = Budget::new(64);
        let (tx, mut rx) = shared_channel(
            1,
            Limits {
                max_messages: 4,
                ..Limits::default()
            },
            budget.clone(),
        );
        let text = |t: &'static [u8]| ServerCommand::Send(Bytes::from_static(t));
        let mut batch = Batch::default();
        assert_eq!(tx.try_send_batch(&mut batch), Ok(false));
        tx.try_send(text(b"a")).unwrap();
        batch.push(text(b"b"));
        batch.push(text(b"c"));
        assert_eq!((batch.messages(), batch.bytes()), (2, 2));
        // The frame queues behind earlier work, counts every message it
        // carries, and reports the resulting pressure (two of four is the
        // high-water mark).
        assert_eq!(tx.try_send_batch(&mut batch), Ok(true));
        assert!(batch.is_empty());
        let mut out = Vec::new();
        assert_eq!(rx.recv_batch(&mut out, 64).await, Some((3, 3)));
        let order: Vec<(&[u8], usize)> = out
            .iter()
            .map(|c| match c {
                ServerCommand::Send(b) => (b.as_ref(), 1),
                ServerCommand::Frame {
                    bytes, messages, ..
                } => (bytes.as_ref(), *messages),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(order, [(b"a".as_slice(), 1), (b"bc".as_slice(), 2)]);
        rx.complete_batch(3, 3);
        out.clear();
        for t in [b"d", b"e", b"f"] {
            batch.push(text(t));
        }
        assert_eq!(tx.try_send_batch(&mut batch), Ok(true));
        assert_eq!(budget.used.load(Ordering::Relaxed), 3);
        // A batch exceeding the remaining cap is rejected whole and closes.
        batch.push(text(b"g"));
        batch.push(text(b"h"));
        assert_eq!(
            tx.try_send_batch(&mut batch),
            Err(CloseReason::PendingMessages)
        );
        assert!(batch.is_empty());
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
        assert_eq!(rx.recv_batch(&mut out, 64).await, None);
        batch.push(text(b"i"));
        assert_eq!(
            tx.try_send_batch(&mut batch),
            Err(CloseReason::PendingMessages)
        );
        assert!(batch.is_empty());
    }

    #[tokio::test]
    async fn swapped_queue_preserves_order_and_counts_until_completed() {
        let budget = Budget::new(12);
        let (tx, mut rx) = shared_channel(
            1,
            Limits {
                max_messages: 3,
                ..Limits::default()
            },
            budget.clone(),
        );
        for text in [b"aaaa", b"bbbb", b"cccc"] {
            tx.try_send(ServerCommand::Send(Bytes::copy_from_slice(text)))
                .unwrap();
        }
        let mut batch = Vec::new();
        assert_eq!(rx.recv_batch(&mut batch, 4).await, Some((4, 1)));
        assert_eq!(rx.queue.len(), 2);
        assert_eq!(budget.used.load(Ordering::Relaxed), 12);
        assert!(matches!(&batch[0], ServerCommand::Send(b) if b.as_ref() == b"aaaa"));
        rx.complete_batch(4, 1);
        batch.clear();
        tx.try_send(ServerCommand::Send(Bytes::from_static(b"dddd")))
            .unwrap();
        for expected in [b"bbbb", b"cccc", b"dddd"] {
            assert_eq!(rx.recv_batch(&mut batch, 4).await, Some((4, 1)));
            assert!(matches!(&batch[0], ServerCommand::Send(b) if b.as_ref() == expected));
            rx.complete_batch(4, 1);
            batch.clear();
        }
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
        tx.drained().await;
    }

    #[tokio::test]
    async fn closing_refunds_shared_writer_local_and_inflight_commands_once() {
        // The global reservation succeeds before the connection's message cap
        // rejects admission. Both the reservation and existing output refund.
        let budget = Budget::new(10);
        let (tx, mut rx) = shared_channel(
            1,
            Limits {
                max_messages: 3,
                ..Limits::default()
            },
            budget.clone(),
        );
        for _ in 0..3 {
            tx.try_send(message(1)).unwrap();
        }
        let mut batch = Vec::new();
        assert_eq!(rx.recv_batch(&mut batch, 1).await, Some((1, 1)));
        assert_eq!(rx.queue.len(), 2);
        assert_eq!(tx.try_send(message(1)), Err(CloseReason::PendingMessages));
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
        rx.complete_batch(1, 1);
        batch.clear();
        assert_eq!(rx.recv_batch(&mut batch, 1).await, None);
        assert!(rx.queue.is_empty());
        assert_eq!(tx.try_send(message(1)), Err(CloseReason::PendingMessages));
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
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
        assert_eq!(rx.recv_batch(&mut batch, 64).await, Some((10, 1)));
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
            assert_eq!(rx.recv_batch(&mut batch, 64).await, Some((10, 1)));
            rx.complete_batch(10, 1);
            batch.clear();
        }
        tx.try_send(message(1)).unwrap();
        assert_eq!(tx.try_send(message(1)), Err(CloseReason::PendingMessages));
        assert!(rx.inner.state.lock().unwrap().queue.is_empty());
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
        assert_eq!(ar.recv_batch(&mut batch, 64).await, Some((6, 1)));
        assert_eq!(b.try_send(message(5)), Err(CloseReason::GlobalPendingBytes));
        assert_eq!(budget.used.load(Ordering::Relaxed), 6);
        ar.complete_batch(6, 1);
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
        a.try_send(message(10)).unwrap();
        drop(ar);
        assert_eq!(budget.used.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn queued_stays_within_128_bytes() {
        assert!(
            std::mem::size_of::<Queued>() <= 128,
            "Queued grew to {} bytes",
            std::mem::size_of::<Queued>()
        );
    }

    #[tokio::test]
    async fn batch_small_payloads_stay_contiguous_frame() {
        let (tx, mut rx) = test_channel(16);
        let mut batch = Batch::default();
        batch.push_message_bytes(b"MSG a 1 ", None, None, bytes::Bytes::from_static(b"hello"));
        batch.push_message_bytes(
            b"MSG a 1 ",
            Some(b"r.1"),
            None,
            bytes::Bytes::from_static(b"world"),
        );
        assert_eq!(batch.messages(), 2);
        let expected = b"MSG a 1 5\r\nhello\r\nMSG a 1 r.1 5\r\nworld\r\n";
        assert_eq!(batch.bytes(), expected.len());
        tx.try_send_batch(&mut batch).unwrap();
        assert!(batch.is_empty());

        let mut drained = Vec::new();
        assert_eq!(
            rx.recv_batch(&mut drained, 65536).await,
            Some((expected.len(), 2))
        );
        assert_eq!(drained.len(), 1);
        assert!(matches!(drained[0], ServerCommand::Frame { .. }));
        assert_eq!(drained[0].wire_len(), expected.len());
        assert_eq!(drained[0].delivery_stats(), (2, 10));
        let mut out = Vec::new();
        drained.pop().unwrap().encode(&mut out);
        assert_eq!(out, expected);
    }

    #[tokio::test]
    async fn batch_large_payloads_use_zero_copy_vectored_frame() {
        let (tx, mut rx) = test_channel(16);
        let mut batch = Batch::default();
        let p1 = bytes::Bytes::from(vec![b'a'; ZERO_COPY_PAYLOAD_BYTES]);
        let p1_ptr = p1.as_ptr();
        let p2 = bytes::Bytes::from(vec![b'b'; 16 * 1024]);
        let p2_ptr = p2.as_ptr();
        let mut hpayload = b"NATS/1.0\r\n\r\n".to_vec();
        hpayload.resize(600, b'c');
        let p3 = bytes::Bytes::from(hpayload);
        let p3_ptr = p3.as_ptr();

        batch.push_message_bytes(b"MSG foo 1 ", None, None, p1);
        batch.push_message_bytes(b"MSG foo 1 ", Some(b"inbox"), None, p2);
        batch.push_message_bytes(b"MSG foo 1 ", None, Some(12), p3);

        let mut expected = Vec::new();
        crate::command::encode_message(
            &mut expected,
            b"MSG foo 1 ",
            None,
            None,
            &vec![b'a'; ZERO_COPY_PAYLOAD_BYTES],
        );
        crate::command::encode_message(
            &mut expected,
            b"MSG foo 1 ",
            Some(b"inbox"),
            None,
            &vec![b'b'; 16 * 1024],
        );
        let mut expected_h = b"NATS/1.0\r\n\r\n".to_vec();
        expected_h.resize(600, b'c');
        crate::command::encode_message(&mut expected, b"MSG foo 1 ", None, Some(12), &expected_h);

        assert_eq!(batch.messages(), 3);
        assert_eq!(batch.bytes(), expected.len());
        tx.try_send_batch(&mut batch).unwrap();
        assert!(batch.is_empty());

        let mut drained = Vec::new();
        assert_eq!(
            rx.recv_batch(&mut drained, 65536).await,
            Some((expected.len(), 3))
        );
        assert_eq!(drained.len(), 1);
        let cmd = drained.pop().unwrap();
        assert_eq!(cmd.wire_len(), expected.len());
        assert_eq!(cmd.messages(), 3);
        assert_eq!(
            cmd.delivery_stats(),
            (3, (ZERO_COPY_PAYLOAD_BYTES + 16 * 1024 + 600) as u64)
        );
        match &cmd {
            ServerCommand::Frame {
                vectored: Some(vf), ..
            } => {
                assert_eq!(vf.payloads[0].as_ptr(), p1_ptr);
                assert_eq!(vf.payloads[1].as_ptr(), p2_ptr);
                assert_eq!(vf.payloads[2].as_ptr(), p3_ptr);
            }
            other => panic!("expected vectored Frame, got {other:?}"),
        }
        let mut out = Vec::new();
        cmd.encode(&mut out);
        assert_eq!(out, expected);
    }

    #[tokio::test]
    async fn batch_mixed_small_and_large_payloads_preserve_wire_order() {
        let (tx, mut rx) = test_channel(16);
        let mut batch = Batch::default();
        let small1 = bytes::Bytes::from_static(b"tiny");
        let large = bytes::Bytes::from(vec![b'L'; 16 * 1024]);
        let small2 = bytes::Bytes::from_static(b"after");
        let empty = bytes::Bytes::new();

        batch.push_message_bytes(b"MSG s 1 ", None, None, small1.clone());
        batch.push_message_bytes(b"MSG s 1 ", None, None, large.clone());
        batch.push_message_bytes(b"MSG s 1 ", None, None, small2.clone());
        batch.push_message_bytes(b"MSG s 1 ", None, None, empty.clone());

        let mut expected = Vec::new();
        for p in [&small1, &large, &small2, &empty] {
            crate::command::encode_message(&mut expected, b"MSG s 1 ", None, None, p);
        }
        assert_eq!(batch.messages(), 4);
        assert_eq!(batch.bytes(), expected.len());
        tx.try_send_batch(&mut batch).unwrap();

        let mut drained = Vec::new();
        assert_eq!(
            rx.recv_batch(&mut drained, 65536).await,
            Some((expected.len(), 4))
        );
        let cmd = drained.pop().unwrap();
        assert!(cmd.is_vectored_frame());
        assert_eq!(cmd.wire_len(), expected.len());
        let mut out = Vec::new();
        cmd.encode(&mut out);
        assert_eq!(out, expected);
    }

    #[tokio::test]
    async fn small_flushed_batches_compact_to_avoid_pinning_large_chunks() {
        let (tx, mut rx) = test_channel(16);
        let mut batch = Batch::default();
        // Slice 1 KiB out of a 64 KiB backing buffer; flushing a small batch
        // (< COMPACT_BATCH_BYTES) must compact it so the 64 KiB backing buffer
        // is not pinned by the queued frame.
        let mut read_chunk = bytes::BytesMut::with_capacity(64 * 1024);
        read_chunk.resize(1024, b'p');
        let slice = read_chunk.split_to(1024).freeze();
        let slice_ptr = slice.as_ptr();
        batch.push_message_bytes(b"MSG slow 1 ", None, None, slice);
        tx.try_send_batch(&mut batch).unwrap();

        let mut drained = Vec::new();
        rx.recv_batch(&mut drained, 65536).await.unwrap();
        let cmd = drained.pop().unwrap();
        assert!(!cmd.is_vectored_frame());
        match &cmd {
            ServerCommand::Frame {
                bytes,
                vectored: None,
                ..
            } => {
                assert_ne!(bytes.as_ptr(), slice_ptr);
                assert_eq!(bytes.len(), cmd.wire_len());
            }
            other => panic!("expected compacted Frame, got {other:?}"),
        }
        // Reclaiming the original read chunk now succeeds because no slice pins it.
        assert!(read_chunk.try_reclaim(64 * 1024));
    }

    #[test]
    fn vectored_batch_enforces_pending_limits_and_clears_batch() {
        let (tx, _rx) = channel(
            0,
            Limits {
                max_bytes: 1000,
                max_messages: 10,
                ..Limits::default()
            },
        );
        let mut batch = Batch::default();
        batch.push_message_bytes(
            b"MSG x 1 ",
            None,
            None,
            bytes::Bytes::from(vec![b'z'; 1024]),
        );
        assert_eq!(
            tx.try_send_batch(&mut batch),
            Err(CloseReason::PendingBytes)
        );
        assert!(batch.is_empty());
    }
}
