//! NATS TLS upgrade: plaintext INFO first, then TLS before CONNECT.
use std::io::{self, BufReader};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf, ReadHalf, WriteHalf};
use tokio::net::{
    TcpStream,
    tcp::{OwnedReadHalf, OwnedWriteHalf},
};
use tokio_rustls::{TlsAcceptor, rustls, server::TlsStream};

#[derive(Clone)]
pub struct TlsSettings {
    pub acceptor: TlsAcceptor,
    pub verify: bool,
    pub timeout: Duration,
    pub client_ca_hash: Option<[u8; 32]>,
}
impl TlsSettings {
    pub fn load(
        cert: Option<&std::path::Path>,
        key: Option<&std::path::Path>,
        ca: Option<&std::path::Path>,
        timeout: u64,
    ) -> io::Result<Option<Self>> {
        if cert.is_none() && key.is_none() && ca.is_none() {
            return Ok(None);
        }
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "TLS requires a valid certificate and private key",
            )
        };
        let mut cert_reader = BufReader::new(std::fs::File::open(cert.ok_or_else(invalid)?)?);
        let certs = rustls_pemfile::certs(&mut cert_reader).collect::<Result<Vec<_>, _>>()?;
        let mut key_reader = BufReader::new(std::fs::File::open(key.ok_or_else(invalid)?)?);
        let key = rustls_pemfile::private_key(&mut key_reader)?.ok_or_else(invalid)?;
        let builder = rustls::ServerConfig::builder();
        let verify = ca.is_some();
        let mut client_ca_hash = None;
        let builder = if let Some(ca) = ca {
            use sha2::{Digest, Sha256};
            let bytes = std::fs::read(ca)?;
            client_ca_hash = Some(Sha256::digest(&bytes).into());
            let mut reader = BufReader::new(bytes.as_slice());
            let mut roots = rustls::RootCertStore::empty();
            for cert in rustls_pemfile::certs(&mut reader) {
                roots
                    .add(cert?)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            }
            let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            builder.with_client_cert_verifier(verifier)
        } else {
            builder.with_no_client_auth()
        };
        let config = builder
            .with_single_cert(certs, key)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        Ok(Some(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
            verify,
            client_ca_hash,
            timeout: Duration::from_millis(timeout),
        }))
    }
}

/// Split one control line (including its terminator) from `buffer`, reading
/// more input as needed. `refill` runs before every blocking read so callers
/// can flush batched work first.
pub async fn read_line<R: AsyncRead + Unpin>(
    reader: &mut R,
    buffer: &mut bytes::BytesMut,
    max_control_line: usize,
    mut refill: impl FnMut(),
) -> crate::error::ServerResult<bytes::Bytes> {
    use tokio::io::AsyncReadExt;
    loop {
        if let Some(end) = memchr::memchr(b'\n', buffer) {
            if end >= max_control_line {
                return Err(crate::error::ServerError::InvalidProtocol(
                    "Control line too long".into(),
                ));
            }
            return Ok(buffer.split_to(end + 1).freeze());
        }
        if buffer.len() >= max_control_line {
            return Err(crate::error::ServerError::InvalidProtocol(
                "Control line too long".into(),
            ));
        }
        refill();
        // Reserve a chunk rather than promoting every individual payload into
        // its own allocation. read_buf initializes only bytes read from TCP.
        buffer.reserve(64 * 1024);
        if reader.read_buf(buffer).await? == 0 {
            return Err(crate::error::ServerError::ClientDisconnected);
        }
    }
}

/// Read a `size`-byte body followed by CRLF; the body shares the read buffer.
pub async fn read_payload<R: AsyncRead + Unpin>(
    reader: &mut R,
    buffer: &mut bytes::BytesMut,
    size: usize,
) -> crate::error::ServerResult<bytes::Bytes> {
    use tokio::io::AsyncReadExt;
    let total = size + 2; // The caller validates max_payload before reserving.
    while buffer.len() < total {
        buffer.reserve(64 * 1024);
        if reader.read_buf(buffer).await? == 0 {
            return Err(crate::error::ServerError::ClientDisconnected);
        }
    }
    let mut payload = buffer.split_to(total).freeze();
    if &payload[size..] != b"\r\n" {
        return Err(crate::error::ServerError::InvalidProtocol(
            "PUB payload not followed by CRLF".into(),
        ));
    }
    payload.truncate(size);
    Ok(payload)
}

// Preserve owned TCP halves for plaintext connections; only TLS needs generic split.
pub enum Reader {
    Plain(OwnedReadHalf),
    Tls(Box<ReadHalf<TlsStream<TcpStream>>>),
}
pub enum Writer {
    Plain(OwnedWriteHalf),
    Tls(Box<WriteHalf<TlsStream<TcpStream>>>),
}
impl AsyncRead for Reader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(r) => Pin::new(r).poll_read(cx, buf),
            Self::Tls(r) => Pin::new(r.as_mut()).poll_read(cx, buf),
        }
    }
}
impl AsyncWrite for Writer {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_write(cx, buf),
            Self::Tls(w) => Pin::new(w.as_mut()).poll_write(cx, buf),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_flush(cx),
            Self::Tls(w) => Pin::new(w.as_mut()).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_shutdown(cx),
            Self::Tls(w) => Pin::new(w.as_mut()).poll_shutdown(cx),
        }
    }
}
