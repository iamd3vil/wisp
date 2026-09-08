use bytes::Bytes;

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
}

impl ServerCommand {
    /// Account for the complete encoded frame, including headers and CRLFs.
    pub fn wire_len(&self) -> usize {
        match self {
            Self::Send(bytes) | Self::SendImmediate(bytes) => bytes.len(),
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

/// Header bytes and payload share the same input allocation.
#[derive(Debug, Default)]
pub struct Publication {
    pub body: Bytes,
    pub header_len: Option<usize>,
    pub no_responders: bool,
}
impl From<Bytes> for Publication {
    fn from(body: Bytes) -> Self {
        Self {
            body,
            ..Self::default()
        }
    }
}
