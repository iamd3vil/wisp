use bytes::Bytes;
use std::sync::Arc;

/// Interleaved payload slices for a `ServerCommand::Frame` whose headers live in
/// `Frame::bytes` and whose payloads stay in their shared input chunks for `writev`.
#[derive(Debug)]
pub struct VectoredParts {
    /// Message `i`'s header is `headers[prev..header_ends[i]]`, followed by
    /// `payloads[i]`. Every header after the first begins with the previous
    /// message's trailing `\r\n`; the final `\r\n` sits at `headers[last_end..]`.
    pub header_ends: Vec<u32>,
    pub payloads: Vec<Bytes>,
}

/// Commands sent internally from handler/server logic to the client connection task.
#[derive(Debug)]
pub enum ServerCommand {
    /// Send these specific bytes to the client.
    Send(Bytes),
    /// Send these bytes and force an immediate writer flush.
    ///
    /// Used for latency-sensitive control-plane responses (e.g. PONG, -ERR)
    /// without extending the current batch.
    SendImmediate(Bytes),
    /// Send a message using pre-split protocol parts.
    ///
    /// `header_prefix` contains: `MSG <subject> <sid> `
    /// If `reply_to` is present, writer sends: `<reply_to> ` between prefix and payload size.
    /// `payload` is shared across subscribers via Bytes refcount.
    SendMessage {
        header_prefix: Bytes,
        reply_to: Option<Bytes>,
        header_len: Option<usize>,
        payload_len: usize,
        payload: Bytes,
    },
    /// Several complete message frames already encoded by a producer.
    /// When `vectored` is `None`, `bytes` is one contiguous wire frame; when
    /// `Some`, `bytes` holds the pre-encoded headers interleaved with
    /// `vectored.payloads`.
    Frame {
        bytes: Bytes,
        vectored: Option<Box<VectoredParts>>,
        wire_bytes: usize,
        messages: usize,
        payload_bytes: usize,
    },
}

#[cold]
#[inline(never)]
fn encode_vectored(buf: &mut impl bytes::BufMut, headers: &[u8], parts: &VectoredParts) {
    let mut start = 0usize;
    for (end, payload) in parts.header_ends.iter().zip(&parts.payloads) {
        let end = *end as usize;
        buf.put_slice(&headers[start..end]);
        buf.put_slice(payload);
        start = end;
    }
    buf.put_slice(&headers[start..]);
}

impl ServerCommand {
    /// Append the complete wire frame. Returns whether the command must end
    /// the current writer batch.
    #[inline]
    pub fn encode(self, buf: &mut impl bytes::BufMut) -> bool {
        match self {
            Self::SendImmediate(bytes) => {
                buf.put_slice(&bytes);
                true
            }
            Self::Send(bytes) => {
                buf.put_slice(&bytes);
                false
            }
            Self::Frame {
                bytes, vectored, ..
            } => {
                if let Some(parts) = vectored {
                    encode_vectored(buf, &bytes, &parts);
                } else {
                    buf.put_slice(&bytes);
                }
                false
            }
            Self::SendMessage {
                header_prefix,
                reply_to,
                header_len,
                payload_len,
                payload,
            } => {
                debug_assert_eq!(payload_len, payload.len());
                encode_message(
                    buf,
                    &header_prefix,
                    reply_to.as_deref(),
                    header_len,
                    &payload,
                );
                false
            }
        }
    }

    /// The wire bytes of a command that is already encoded as one contiguous
    /// buffer, or the command itself.
    pub fn into_encoded(self) -> Result<Bytes, Self> {
        match self {
            Self::Send(bytes)
            | Self::SendImmediate(bytes)
            | Self::Frame {
                bytes,
                vectored: None,
                ..
            } => Ok(bytes),
            other => Err(other),
        }
    }

    /// Whether this command can be written directly via `writev` without
    /// encoding into a scratch buffer.
    #[inline]
    pub fn is_preencoded(&self) -> bool {
        !matches!(self, Self::SendMessage { .. })
    }

    /// Whether this command carries zero-copy vectored payloads.
    #[inline]
    pub fn is_vectored_frame(&self) -> bool {
        matches!(
            self,
            Self::Frame {
                vectored: Some(_),
                ..
            }
        )
    }

    /// Protocol messages this command carries.
    #[inline]
    pub fn messages(&self) -> usize {
        match self {
            Self::Frame { messages, .. } => *messages,
            _ => 1,
        }
    }

    /// Delivered message count and payload bytes (excludes protocol controls).
    #[inline]
    pub fn delivery_stats(&self) -> (u64, u64) {
        match self {
            Self::Send(_) | Self::SendImmediate(_) => (0, 0),
            Self::SendMessage { payload_len, .. } => (1, *payload_len as u64),
            Self::Frame {
                messages,
                payload_bytes,
                ..
            } => (*messages as u64, *payload_bytes as u64),
        }
    }

    /// Account for the complete encoded frame, including headers and CRLFs.
    #[inline]
    pub fn wire_len(&self) -> usize {
        match self {
            Self::Send(bytes) | Self::SendImmediate(bytes) => bytes.len(),
            Self::Frame { wire_bytes, .. } => *wire_bytes,
            Self::SendMessage {
                header_prefix,
                reply_to,
                payload_len,
                header_len,
                ..
            } => {
                let digits = if *payload_len == 0 {
                    1
                } else {
                    payload_len.ilog10() as usize + 1
                };
                header_len.map_or(0, |n| 2 + n.checked_ilog10().unwrap_or(0) as usize + 1)
                    + header_prefix.len()
                    + reply_to.as_ref().map_or(0, |reply| reply.len() + 1)
                    + digits
                    + 2
                    + payload_len
                    + 2
            }
        }
    }
}

/// Append the control line of a `MSG`/`HMSG` frame (including its trailing CRLF),
/// without the payload or final CRLF.
#[inline]
pub fn encode_message_header(
    buf: &mut impl bytes::BufMut,
    header_prefix: &[u8],
    reply_to: Option<&[u8]>,
    header_len: Option<usize>,
    payload_len: usize,
) {
    if header_len.is_some() {
        buf.put_u8(b'H');
    }
    buf.put_slice(header_prefix);
    if let Some(reply) = reply_to {
        buf.put_slice(reply);
        buf.put_u8(b' ');
    }
    let mut size_buf = itoa::Buffer::new();
    if let Some(n) = header_len {
        buf.put_slice(size_buf.format(n).as_bytes());
        buf.put_u8(b' ');
    }
    buf.put_slice(size_buf.format(payload_len).as_bytes());
    buf.put_slice(b"\r\n");
}

/// Append one `MSG`/`HMSG` frame from borrowed parts. `header_prefix` is
/// `MSG <subject> <sid> `; a present `header_len` makes it `HMSG`.
#[inline]
pub fn encode_message(
    buf: &mut impl bytes::BufMut,
    header_prefix: &[u8],
    reply_to: Option<&[u8]>,
    header_len: Option<usize>,
    payload: &[u8],
) {
    encode_message_header(buf, header_prefix, reply_to, header_len, payload.len());
    buf.put_slice(payload);
    buf.put_slice(b"\r\n");
}

/// Where a publication entered this server.
#[derive(Debug, Default)]
pub enum Origin {
    #[default]
    Local,
    /// Delivered over a cluster route. Never travels a second route hop, and
    /// only the listed queue groups receive it here (or via attached leaves).
    Route(Vec<Bytes>),
    /// Delivered over a leafnode connection. Forwards to local subscribers,
    /// cluster routes, and other leafnodes outside `cluster`, for plain
    /// interest and the listed queue groups.
    Leaf {
        queues: Vec<Bytes>,
        cluster: Option<Arc<str>>,
    },
}

impl Origin {
    pub fn is_remote(&self) -> bool {
        !matches!(self, Self::Local)
    }
    pub fn is_route(&self) -> bool {
        matches!(self, Self::Route(_))
    }
    pub fn queues(&self) -> Option<&[Bytes]> {
        match self {
            Self::Local => None,
            Self::Route(queues) | Self::Leaf { queues, .. } => Some(queues),
        }
    }
    pub fn leaf_cluster(&self) -> Option<&str> {
        match self {
            Self::Leaf { cluster, .. } => cluster.as_deref(),
            _ => None,
        }
    }
}

/// Header bytes and payload share the same input allocation.
#[derive(Debug, Default)]
pub struct Publication {
    pub body: Bytes,
    pub header_len: Option<usize>,
    pub no_responders: bool,
    pub origin: Origin,
}
impl From<Bytes> for Publication {
    fn from(body: Bytes) -> Self {
        Self {
            body,
            ..Self::default()
        }
    }
}
