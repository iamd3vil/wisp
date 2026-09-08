// src/server.rs
use crate::command::ServerCommand; // Import ServerCommand
use crate::error::{ServerError, ServerResult};
use crate::handler::NatsServerHandler;
use crate::outbound::{self, CloseReason, Limits, Receiver, Sender};
use crate::protocol::{self, ConnectOptions, ServerInfo}; // Add ServerCommand
use bytes::{Bytes, BytesMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing::{debug, error, info, warn};

lazy_static::lazy_static! {
    static ref NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);
}

fn generate_client_id() -> u64 {
    NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed)
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

/// Append a server command directly into the contiguous write buffer.
/// Returns whether this command ends the current batch.
#[inline]
fn append_command_to_buf(buf: &mut Vec<u8>, cmd: ServerCommand) -> bool {
    match cmd {
        ServerCommand::SendImmediate(bytes) => {
            buf.extend_from_slice(&bytes);
            true
        }
        ServerCommand::Send(bytes) => {
            buf.extend_from_slice(&bytes);
            false
        }
        ServerCommand::SendMessage {
            header_prefix,
            reply_to,
            payload_len,
            payload,
        } => {
            buf.extend_from_slice(&header_prefix);
            if let Some(ref reply) = reply_to {
                buf.extend_from_slice(reply);
                buf.push(b' ');
            }
            let mut size_buf = itoa::Buffer::new();
            buf.extend_from_slice(size_buf.format(payload_len).as_bytes());
            buf.extend_from_slice(b"\r\n");
            buf.extend_from_slice(&payload);
            buf.extend_from_slice(b"\r\n");
            false
        }
    }
}

/// Batch only work already queued, with a byte and command bound. Never wait on
/// a timer for a partial batch: that adds milliseconds to idle request/reply.
async fn write_commands<W: AsyncWriteExt + Unpin>(
    mut writer: W,
    rx: &mut Receiver,
    threshold: usize,
) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(threshold.min(1024 * 1024));
    let mut commands = Vec::new();
    while let Some(bytes) = rx.recv_batch(&mut commands, threshold).await {
        let count = commands.len();
        for command in commands.drain(..) {
            append_command_to_buf(&mut buf, command);
        }
        // A deadline covers the entire batch, including partial writes. On
        // timeout we close the connection; replaying a partial frame is unsafe.
        match tokio::time::timeout(rx.write_deadline(), writer.write_all(&buf)).await {
            Ok(result) => result?,
            Err(_) => {
                rx.close(CloseReason::WriteDeadline);
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "slow consumer write deadline",
                ));
            }
        }
        rx.complete_batch(bytes, count);
        buf.clear();
    }
    writer.shutdown().await
}

// Main server structure (remains mostly the same)
pub struct NatsServer<H: NatsServerHandler> {
    listener: TcpListener,
    handler: Arc<H>,
    server_info: Arc<ServerInfo>,
}

impl<H: NatsServerHandler + Clone> NatsServer<H> {
    pub async fn new(addr: &str, handler: H, server_info: ServerInfo) -> ServerResult<Self> {
        let listener = TcpListener::bind(addr).await?;
        info!("NATS server listening on {}", addr);
        Ok(NatsServer {
            listener,
            handler: Arc::new(handler),
            server_info: Arc::new(server_info),
        })
    }

    pub async fn run(self) -> ServerResult<()> {
        let limits = Limits::from_env();

        loop {
            match self.listener.accept().await {
                Ok((stream, addr)) => {
                    debug!("Accepted connection from: {}", addr);
                    stream.set_nodelay(true)?;
                    let handler_clone = Arc::new((*self.handler).clone());
                    let server_info_clone = Arc::clone(&self.server_info);

                    tokio::spawn(async move {
                        let client_id = generate_client_id();

                        let (read_stream, write_stream) = stream.into_split();

                        // Spawn a dedicated writer task
                        let (write_task_tx, mut write_task_rx) =
                            outbound::channel(client_id, limits);
                        let connection_control = write_task_tx.clone();

                        let mut writer_task = tokio::spawn(async move {
                            let threshold =
                                env_usize("WISP_WRITEV_FLUSH_THRESHOLD_BYTES", 64 * 1024);
                            if let Err(e) =
                                write_commands(write_stream, &mut write_task_rx, threshold).await
                            {
                                debug!("[Client {}] Writer stopped: {}", client_id, e);
                            }
                        });

                        let mut connection_logic = ClientConnectionLogic {
                            id: client_id,
                            reader: read_stream,
                            read_buffer: BytesMut::with_capacity(64 * 1024),
                            handler: handler_clone,
                            server_info: server_info_clone,
                            connect_options: None,
                            sender_to_writer: write_task_tx,
                        };

                        let result = tokio::select! {
                            result = connection_logic.process_incoming() => result,
                            _ = &mut writer_task => Err(ServerError::ClientDisconnected),
                            _ = connection_control.closed() => Err(ServerError::ClientDisconnected),
                        };
                        if let Err(e) = result {
                            match e {
                                ServerError::Io(ref io_err)
                                    if io_err.kind() == std::io::ErrorKind::UnexpectedEof =>
                                {
                                    debug!(
                                        "[Client {} Reader] Connection closed by peer.",
                                        connection_logic.id
                                    );
                                }
                                ServerError::ClientDisconnected => {
                                    debug!(
                                        "[Client {} Reader] Client disconnected expectedly.",
                                        connection_logic.id
                                    );
                                }
                                _ => error!(
                                    "[Client {} Reader] Error processing connection: {}",
                                    connection_logic.id, e
                                ),
                            }
                        }
                        connection_control.close(CloseReason::Disconnected);
                        // Reader EOF (including a half-close) or writer failure
                        // ends the connection. Never wait for a full output queue
                        // to drain into a peer that has stopped reading.
                        connection_logic
                            .handler
                            .handle_disconnect(connection_logic.id)
                            .await;
                        writer_task.abort();
                        debug!(
                            "[Client {} Reader] Reader task finished.",
                            connection_logic.id
                        );
                    });
                }
                Err(e) => {
                    error!("Failed to accept connection: {}", e);
                }
            }
        }
    }
}

// Extracted logic for processing incoming commands for clarity
struct ClientConnectionLogic<H: NatsServerHandler> {
    id: u64,
    reader: tokio::net::tcp::OwnedReadHalf,
    // Complete payloads are shared slices of socket-read chunks, avoiding a
    // separate allocation and copy for every published message.
    read_buffer: BytesMut,
    handler: Arc<H>,
    server_info: Arc<ServerInfo>,
    connect_options: Option<ConnectOptions>,
    sender_to_writer: Sender,
}

type ParsedPub<'a> = (&'a str, Option<&'a str>, usize);

impl<H: NatsServerHandler> ClientConnectionLogic<H> {
    /// Fast-path inline PUB parser. Parses "PUB <subject> [reply-to] <size>"
    /// directly from bytes without going through the generic parse pipeline.
    /// Returns (subject, reply_to, size) or None if the line is not a PUB command.
    #[inline]
    fn try_parse_pub_fast(line: &[u8]) -> Option<ServerResult<ParsedPub<'_>>> {
        // Check for "PUB " or "pub " prefix (4 bytes)
        if line.len() < 5 {
            return None;
        }
        let cmd = &line[..3];
        if !((cmd[0] == b'P' || cmd[0] == b'p')
            && (cmd[1] == b'U' || cmd[1] == b'u')
            && (cmd[2] == b'B' || cmd[2] == b'b')
            && line[3] == b' ')
        {
            return None;
        }

        let args = &line[4..];
        if !args.is_ascii() {
            return Some(Err(ServerError::InvalidProtocol(
                "Non-ASCII PUB arguments".to_string(),
            )));
        }
        // SAFETY: validated ASCII above
        let args_str = unsafe { std::str::from_utf8_unchecked(args) };

        // Parse: <subject> [reply-to] <size>
        // Find first space → end of subject
        let subject_end = match memchr::memchr(b' ', args) {
            Some(i) => i,
            None => {
                return Some(Err(ServerError::InvalidCommand(
                    "PUB missing size argument".to_string(),
                )));
            }
        };
        let subject = &args_str[..subject_end];

        // Check for wildcards in subject
        if memchr::memchr(b'*', subject.as_bytes()).is_some()
            || memchr::memchr(b'>', subject.as_bytes()).is_some()
        {
            return Some(Err(ServerError::InvalidArgument {
                command: "PUB".to_string(),
                argument: format!("wildcard subjects are not allowed: '{}'", subject),
            }));
        }

        // Skip spaces after subject
        let mut pos = subject_end + 1;
        while pos < args.len() && args[pos] == b' ' {
            pos += 1;
        }
        if pos >= args.len() {
            return Some(Err(ServerError::InvalidCommand(
                "PUB missing size argument".to_string(),
            )));
        }

        // Find next space (if any) → determines if there's a reply-to
        let rest = &args_str[pos..];
        match memchr::memchr(b' ', rest.as_bytes()) {
            Some(i) => {
                // Three tokens: subject reply-to size
                let reply_to = &rest[..i];
                let size_str = rest[i + 1..].trim_start();
                match size_str.parse::<usize>() {
                    Ok(size) => Some(Ok((subject, Some(reply_to), size))),
                    Err(_) => Some(Err(ServerError::InvalidArgument {
                        command: "PUB".to_string(),
                        argument: format!("Invalid size: {}", size_str),
                    })),
                }
            }
            None => {
                // Two tokens: subject size
                match rest.parse::<usize>() {
                    Ok(size) => Some(Ok((subject, None, size))),
                    Err(_) => Some(Err(ServerError::InvalidArgument {
                        command: "PUB".to_string(),
                        argument: format!("Invalid size: {}", rest),
                    })),
                }
            }
        }
    }

    async fn fill_buffer(&mut self) -> ServerResult<()> {
        // Reserve a chunk rather than promoting every individual payload into
        // its own allocation. read_buf initializes only bytes read from TCP.
        self.read_buffer.reserve(64 * 1024);
        if self.reader.read_buf(&mut self.read_buffer).await? == 0 {
            return Err(ServerError::ClientDisconnected);
        }
        Ok(())
    }

    async fn read_line(&mut self) -> ServerResult<Bytes> {
        const MAX_CONTROL_LINE: usize = 4096;
        loop {
            if let Some(end) = memchr::memchr(b'\n', &self.read_buffer) {
                if end >= MAX_CONTROL_LINE {
                    return Err(ServerError::InvalidProtocol("Control line too long".into()));
                }
                return Ok(self.read_buffer.split_to(end + 1).freeze());
            }
            if self.read_buffer.len() >= MAX_CONTROL_LINE {
                return Err(ServerError::InvalidProtocol("Control line too long".into()));
            }
            self.fill_buffer().await?;
        }
    }

    async fn read_pub_payload(&mut self, size: usize) -> ServerResult<Bytes> {
        if size > self.server_info.max_payload {
            return Err(ServerError::InvalidProtocol(
                "Maximum payload exceeded".into(),
            ));
        }
        let total = size + 2;
        while self.read_buffer.len() < total {
            self.fill_buffer().await?;
        }
        let mut payload = self.read_buffer.split_to(total).freeze();
        if &payload[size..] != b"\r\n" {
            return Err(ServerError::InvalidProtocol(
                "PUB payload not followed by CRLF".into(),
            ));
        }
        payload.truncate(size);
        Ok(payload)
    }

    /// Processes incoming commands from the client's reader half.
    async fn process_incoming(&mut self) -> ServerResult<()> {
        let info_wire_string = self.server_info.to_wire_string()?;
        let info_bytes = Bytes::from(info_wire_string);

        if self
            .sender_to_writer
            .send(ServerCommand::Send(info_bytes))
            .await
            .is_err()
        {
            return Err(ServerError::ClientDisconnected);
        }
        debug!("[Client {}] Queued INFO for sending", self.id);

        let mut processed = 0;

        // Main command processing loop
        loop {
            processed += 1;
            if processed == 1024 {
                tokio::task::yield_now().await;
                processed = 0;
            }
            let read_result = self.read_line().await;

            match read_result {
                Ok(line_buffer) => {
                    // Trim trailing \r\n or \n
                    let mut line_bytes = &line_buffer[..];
                    if line_bytes.ends_with(b"\r\n") {
                        line_bytes = &line_bytes[..line_bytes.len() - 2];
                    } else if line_bytes.ends_with(b"\n") {
                        line_bytes = &line_bytes[..line_bytes.len() - 1];
                    }

                    if line_bytes.is_empty() {
                        continue;
                    }

                    // === Fast path: PUB command (most frequent in benchmarks) ===
                    if let Some(pub_result) = Self::try_parse_pub_fast(line_bytes) {
                        let handler_result = match pub_result {
                            Ok((subject, reply_to, size)) => {
                                let payload = self.read_pub_payload(size).await?;
                                self.handler
                                    .handle_pub(
                                        self.id,
                                        subject,
                                        reply_to,
                                        payload,
                                        &self.sender_to_writer,
                                    )
                                    .await
                            }
                            Err(e) => Err(e),
                        };

                        if let Err(e) = handler_result {
                            error!("[Client {}] Error handling PUB: {}", self.id, e);
                            let err_msg = protocol::format_err(&e.to_string());
                            if self
                                .sender_to_writer
                                .send(ServerCommand::SendImmediate(err_msg))
                                .await
                                .is_err()
                            {
                                return Err(ServerError::ClientDisconnected);
                            }
                        }
                        continue;
                    }

                    // === Slow path: all other commands ===
                    let parse_result = protocol::parse_command_line_bytes(line_bytes);

                    match parse_result {
                        Ok((command_bytes, args_bytes)) => {
                            let handler_result =
                                if protocol::command_matches(command_bytes, b"CONNECT") {
                                    let args_str = std::str::from_utf8(args_bytes).map_err(|_| {
                                        ServerError::InvalidProtocol(
                                            "Invalid UTF-8 in command arguments".to_string(),
                                        )
                                    });

                                    match args_str {
                                        Ok(args_str) => {
                                            self.handle_command_bytes(command_bytes, args_str).await
                                        }
                                        Err(e) => Err(e),
                                    }
                                } else {
                                    if !args_bytes.is_ascii() {
                                        Err(ServerError::InvalidProtocol(
                                            "Non-ASCII command arguments".to_string(),
                                        ))
                                    } else {
                                        let args_str =
                                            unsafe { std::str::from_utf8_unchecked(args_bytes) };
                                        self.handle_command_bytes(command_bytes, args_str).await
                                    }
                                };

                            if let Err(e) = handler_result {
                                let command_str = String::from_utf8_lossy(command_bytes);
                                error!(
                                    "[Client {}] Error handling command '{}': {}",
                                    self.id, command_str, e
                                );
                                let err_msg = protocol::format_err(&e.to_string());
                                if self
                                    .sender_to_writer
                                    .send(ServerCommand::SendImmediate(err_msg))
                                    .await
                                    .is_err()
                                {
                                    return Err(ServerError::ClientDisconnected);
                                }
                            }
                        }
                        Err(e) => {
                            let line_str = String::from_utf8_lossy(line_bytes);
                            warn!(
                                "[Client {}] Invalid protocol line '{}': {}",
                                self.id, line_str, e
                            );
                            let err_msg = protocol::format_err("Unknown Protocol Operation");
                            if self
                                .sender_to_writer
                                .send(ServerCommand::SendImmediate(err_msg))
                                .await
                                .is_err()
                            {
                                return Err(ServerError::ClientDisconnected);
                            }
                        }
                    }
                }
                Err(e) => {
                    error!("[Client {}] Error reading from stream: {}", self.id, e);
                    return Err(e);
                }
            }
        }
    }

    /// Zero-allocation version of handle_command that works with byte slices
    async fn handle_command_bytes(
        &mut self,
        command_bytes: &[u8],
        args_str: &str,
    ) -> ServerResult<()> {
        // Use case-insensitive byte comparison instead of string conversion
        if protocol::command_matches(command_bytes, b"CONNECT") {
            let options = protocol::parse_connect_args(args_str)?;
            // Pass the sender clone to the handler
            self.handler
                .handle_connect(self.id, &options, &self.sender_to_writer)
                .await?;
            self.connect_options = Some(options); // Store options after successful handling
        } else if protocol::command_matches(command_bytes, b"PUB") {
            // Fallback PUB path (fast path in process_incoming handles most PUBs)
            let (subject, reply_to, size) = protocol::parse_pub_args(args_str)?;
            let payload = self.read_pub_payload(size).await?;
            self.handler
                .handle_pub(self.id, subject, reply_to, payload, &self.sender_to_writer)
                .await?;
        } else if protocol::command_matches(command_bytes, b"SUB") {
            let (subject, queue_group, sid) = protocol::parse_sub_args(args_str)?;
            self.handler
                .handle_sub(self.id, subject, queue_group, sid, &self.sender_to_writer)
                .await?;
        } else if protocol::command_matches(command_bytes, b"UNSUB") {
            let (sid, max_msgs) = protocol::parse_unsub_args(args_str)?;
            self.handler
                .handle_unsub(self.id, sid, max_msgs, &self.sender_to_writer)
                .await?;
        } else if protocol::command_matches(command_bytes, b"PING") {
            if !args_str.is_empty() {
                warn!(
                    "[Client {}] PING received with unexpected arguments: '{}'",
                    self.id, args_str
                );
            }
            self.handler
                .handle_ping(self.id, &self.sender_to_writer)
                .await?;
            // Echo controls self-published messages, never protocol keepalives.
            self.sender_to_writer
                .send(ServerCommand::SendImmediate(Bytes::from_static(
                    b"PONG\r\n",
                )))
                .await
                .map_err(|_| ServerError::ClientDisconnected)?;
        } else if protocol::command_matches(command_bytes, b"PONG") {
            if !args_str.is_empty() {
                warn!(
                    "[Client {}] PONG received with unexpected arguments: '{}'",
                    self.id, args_str
                );
            }
            self.handler
                .handle_pong(self.id, &self.sender_to_writer)
                .await?;
        } else {
            let command_str = String::from_utf8_lossy(command_bytes);
            warn!(
                "[Client {}] Received unknown command: {}",
                self.id, command_str
            );
            return Err(ServerError::InvalidCommand(format!(
                "Unknown command: {}",
                command_str
            ))); // Return error to send -ERR
        }
        Ok(()) // Command handled successfully (at least by the parser/dispatcher)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::AsyncWrite;

    #[derive(Clone, Default)]
    struct RecordingWriter(
        Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
        Arc<std::sync::Mutex<Vec<usize>>>,
    );
    impl AsyncWrite for RecordingWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            // Short writes exercise write_all's progress handling as well.
            self.1.lock().unwrap().push(buf.len());
            let n = buf.len().min(7);
            self.0.lock().unwrap().push(buf[..n].to_vec());
            Poll::Ready(Ok(n))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn writer_flushes_partial_batch_without_waiting_for_more_commands() {
        let (tx, mut rx) = outbound::test_channel(8);
        let (writer, mut reader) = tokio::io::duplex(128);
        let task =
            tokio::spawn(async move { write_commands(writer, &mut rx, 65536).await.unwrap() });
        tx.send(ServerCommand::Send(Bytes::from_static(b"INFO {}\r\n")))
            .await
            .unwrap();
        let mut bytes = [0; 9];
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            reader.read_exact(&mut bytes),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&bytes, b"INFO {}\r\n");
        drop(tx);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn writer_preserves_frames_across_short_writes_and_shutdown() {
        let (tx, mut rx) = outbound::test_channel(8);
        let writer = RecordingWriter::default();
        tx.send(ServerCommand::Send(Bytes::from_static(b"1234567890123456")))
            .await
            .unwrap();
        tx.send(ServerCommand::SendImmediate(Bytes::from_static(
            b"PONG\r\n",
        )))
        .await
        .unwrap();
        drop(tx);
        write_commands(writer.clone(), &mut rx, 8).await.unwrap();
        let bytes: Vec<_> = writer.0.lock().unwrap().iter().flatten().copied().collect();
        assert_eq!(&bytes, b"1234567890123456PONG\r\n");
        assert!(*writer.1.lock().unwrap().iter().max().unwrap() <= 16);
    }
    #[tokio::test]
    async fn stalled_partial_write_times_out_and_closes_connection() {
        let (tx, mut rx) = outbound::channel(
            0,
            Limits {
                write_deadline: std::time::Duration::from_millis(20),
                ..Limits::default()
            },
        );
        let (writer, _reader) = tokio::io::duplex(4);
        tx.try_send(ServerCommand::Send(Bytes::from_static(b"123456789")))
            .unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            write_commands(writer, &mut rx, 65536),
        )
        .await
        .unwrap();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(
            tx.try_send(ServerCommand::Send(Bytes::new())),
            Err(CloseReason::WriteDeadline)
        );
    }

    #[tokio::test]
    async fn temporarily_paused_reader_resumes_without_loss() {
        let (tx, mut rx) = outbound::channel(
            0,
            Limits {
                write_deadline: std::time::Duration::from_secs(1),
                ..Limits::default()
            },
        );
        let (writer, mut reader) = tokio::io::duplex(4);
        tx.try_send(ServerCommand::Send(Bytes::from_static(b"123456789")))
            .unwrap();
        let task = tokio::spawn(async move { write_commands(writer, &mut rx, 65536).await });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let mut bytes = [0; 9];
        reader.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"123456789");
        tx.try_send(ServerCommand::SendImmediate(Bytes::from_static(
            b"PONG\r\n",
        )))
        .unwrap();
        let mut pong = [0; 6];
        reader.read_exact(&mut pong).await.unwrap();
        assert_eq!(&pong, b"PONG\r\n");
        drop(tx);
        task.await.unwrap().unwrap();
    }

    #[test]
    fn wire_budget_matches_encoded_frames() {
        for size in [0, 1, 9, 10, 99, 100, 1024, 1048576] {
            for reply_to in [None, Some(Bytes::from_static(b"reply.subject"))] {
                let cmd = ServerCommand::SendMessage {
                    header_prefix: Bytes::from_static(b"MSG subject 123 "),
                    reply_to,
                    payload_len: size,
                    payload: Bytes::from(vec![b'x'; size]),
                };
                let expected = cmd.wire_len();
                let mut encoded = Vec::new();
                append_command_to_buf(&mut encoded, cmd);
                assert_eq!(expected, encoded.len());
            }
        }
    }
}
