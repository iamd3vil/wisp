//! NATS TLS transport: client upgrade (or handshake-first), route TLS, and leafnode TLS.
use sha2::{Digest, Sha256};
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf, ReadHalf, WriteHalf};
use tokio::net::{
    TcpStream,
    tcp::{OwnedReadHalf, OwnedWriteHalf},
};
use tokio_rustls::rustls::pki_types::{
    CertificateDer, CertificateRevocationListDer, PrivateKeyDer,
};
use tokio_rustls::{TlsAcceptor, TlsConnector, rustls, server::TlsStream};

fn invalid_tls(message: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

pub(crate) fn load_cert_and_key(
    cert: Option<&Path>,
    key: Option<&Path>,
) -> io::Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
    let missing = || invalid_tls("TLS requires a valid certificate and private key");
    let mut cert_reader = BufReader::new(std::fs::File::open(cert.ok_or_else(missing)?)?);
    let certs = rustls_pemfile::certs(&mut cert_reader).collect::<Result<Vec<_>, _>>()?;
    let mut key_reader = BufReader::new(std::fs::File::open(key.ok_or_else(missing)?)?);
    let key = rustls_pemfile::private_key(&mut key_reader)?.ok_or_else(missing)?;
    Ok((certs, key))
}

pub(crate) fn load_root_store(ca: &Path) -> io::Result<(Arc<rustls::RootCertStore>, [u8; 32])> {
    let bytes = std::fs::read(ca)?;
    let hash: [u8; 32] = Sha256::digest(&bytes).into();
    let mut reader = BufReader::new(bytes.as_slice());
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut reader) {
        roots.add(cert?).map_err(invalid_tls)?;
    }
    if roots.is_empty() {
        return Err(invalid_tls("CA bundle contains no valid certificates"));
    }
    Ok((Arc::new(roots), hash))
}

pub(crate) fn load_crls(
    paths: &[PathBuf],
) -> io::Result<(Vec<CertificateRevocationListDer<'static>>, Option<[u8; 32]>)> {
    if paths.is_empty() {
        return Ok((Vec::new(), None));
    }
    let mut hasher = Sha256::new();
    let mut crls = Vec::new();
    for path in paths {
        let bytes = std::fs::read(path)?;
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(&bytes);
        let mut reader = BufReader::new(bytes.as_slice());
        let before = crls.len();
        for crl in rustls_pemfile::crls(&mut reader) {
            crls.push(crl?);
        }
        if crls.len() == before {
            return Err(invalid_tls(
                "CRL file contains no valid PEM certificate revocation lists",
            ));
        }
    }
    Ok((crls, Some(hasher.finalize().into())))
}

pub(crate) fn build_client_verifier(
    roots: Arc<rustls::RootCertStore>,
    crls: Vec<CertificateRevocationListDer<'static>>,
) -> io::Result<Arc<dyn rustls::server::danger::ClientCertVerifier>> {
    let mut builder = rustls::server::WebPkiClientVerifier::builder(roots);
    if !crls.is_empty() {
        builder = builder.with_crls(crls);
    }
    builder.build().map_err(invalid_tls)
}

pub(crate) fn build_server_verifier(
    roots: Arc<rustls::RootCertStore>,
    crls: Vec<CertificateRevocationListDer<'static>>,
) -> io::Result<Arc<rustls::client::WebPkiServerVerifier>> {
    let mut builder = rustls::client::WebPkiServerVerifier::builder(roots);
    if !crls.is_empty() {
        builder = builder.with_crls(crls);
    }
    builder.build().map_err(invalid_tls)
}

fn build_server_acceptor(
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    client_auth: Option<(
        Arc<rustls::RootCertStore>,
        Vec<CertificateRevocationListDer<'static>>,
    )>,
) -> io::Result<TlsAcceptor> {
    let builder = rustls::ServerConfig::builder();
    let builder = match client_auth {
        Some((roots, crls)) => {
            let verifier = build_client_verifier(roots, crls)?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let config = builder.with_single_cert(certs, key).map_err(invalid_tls)?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

fn build_client_connector(
    roots: Arc<rustls::RootCertStore>,
    crls: Vec<CertificateRevocationListDer<'static>>,
    client_cert: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
) -> io::Result<TlsConnector> {
    let verifier = build_server_verifier(roots, crls)?;
    let builder = rustls::ClientConfig::builder().with_webpki_verifier(verifier);
    let config = match client_cert {
        Some((certs, key)) => builder
            .with_client_auth_cert(certs, key)
            .map_err(invalid_tls)?,
        None => builder.with_no_client_auth(),
    };
    Ok(TlsConnector::from(Arc::new(config)))
}

#[derive(Clone)]
pub struct TlsSettings {
    pub acceptor: TlsAcceptor,
    pub verify: bool,
    pub handshake_first: bool,
    pub timeout: Duration,
    pub client_ca_hash: Option<[u8; 32]>,
    pub client_crl_hash: Option<[u8; 32]>,
}
impl TlsSettings {
    pub fn load(
        cert: Option<&Path>,
        key: Option<&Path>,
        ca: Option<&Path>,
        crl_paths: &[PathBuf],
        handshake_first: bool,
        timeout: u64,
    ) -> io::Result<Option<Self>> {
        if cert.is_none()
            && key.is_none()
            && ca.is_none()
            && crl_paths.is_empty()
            && !handshake_first
        {
            return Ok(None);
        }
        if !crl_paths.is_empty() && ca.is_none() {
            return Err(invalid_tls("tls_crl requires tls_client_ca"));
        }
        let verify = ca.is_some();
        Self::load_with_verify(cert, key, ca, crl_paths, verify, handshake_first, timeout).map(Some)
    }

    pub fn load_leaf(
        cert: Option<&Path>,
        key: Option<&Path>,
        ca: Option<&Path>,
        crl_paths: &[PathBuf],
        verify: bool,
        handshake_first: bool,
        timeout: u64,
    ) -> io::Result<Self> {
        if verify && ca.is_none() {
            return Err(invalid_tls(
                "leafnodes.tls.verify requires leafnodes.tls.ca",
            ));
        }
        if !crl_paths.is_empty() && (!verify || ca.is_none()) {
            return Err(invalid_tls(
                "leafnodes.tls.crl requires leafnodes.tls.verify and leafnodes.tls.ca",
            ));
        }
        Self::load_with_verify(cert, key, ca, crl_paths, verify, handshake_first, timeout)
    }

    fn load_with_verify(
        cert: Option<&Path>,
        key: Option<&Path>,
        ca: Option<&Path>,
        crl_paths: &[PathBuf],
        verify: bool,
        handshake_first: bool,
        timeout: u64,
    ) -> io::Result<Self> {
        let (certs, key) = load_cert_and_key(cert, key)?;
        let (client_auth, client_ca_hash, client_crl_hash) = if verify {
            let (roots, ca_hash) = load_root_store(ca.expect("validated CA for verify"))?;
            let (crls, crl_hash) = load_crls(crl_paths)?;
            (Some((roots, crls)), Some(ca_hash), crl_hash)
        } else {
            (None, None, None)
        };
        let acceptor = build_server_acceptor(certs, key, client_auth)?;
        Ok(Self {
            acceptor,
            verify,
            handshake_first,
            client_ca_hash,
            client_crl_hash,
            timeout: Duration::from_millis(timeout),
        })
    }

    /// Whether server TLS trust policy changed and accepted connections must
    /// reconnect. Certificate/key rotation alone returns false.
    pub fn policy_changed(old: Option<&Self>, new: Option<&Self>) -> bool {
        match (old, new) {
            (None, None) => false,
            (Some(a), Some(b)) => {
                a.verify != b.verify
                    || a.handshake_first != b.handshake_first
                    || a.client_ca_hash != b.client_ca_hash
                    || a.client_crl_hash != b.client_crl_hash
            }
            _ => true,
        }
    }
}

/// Mutual TLS state for cluster routes, covering both accepted and dialed
/// connections. Peer certificates are always required and verified against `ca`.
#[derive(Clone)]
pub struct RouteTls {
    pub acceptor: TlsAcceptor,
    pub connector: TlsConnector,
    pub timeout: Duration,
    pub ca_hash: [u8; 32],
    pub crl_hash: Option<[u8; 32]>,
}

impl RouteTls {
    pub fn load(
        cert: Option<&Path>,
        key: Option<&Path>,
        ca: Option<&Path>,
        crl_paths: &[PathBuf],
        timeout: u64,
    ) -> io::Result<Self> {
        let ca = ca.ok_or_else(|| invalid_tls("cluster.tls requires ca"))?;
        let (certs, key) = load_cert_and_key(cert, key)?;
        let (roots, ca_hash) = load_root_store(ca)?;
        let (crls, crl_hash) = load_crls(crl_paths)?;

        let acceptor = build_server_acceptor(
            certs.clone(),
            key.clone_key(),
            Some((roots.clone(), crls.clone())),
        )?;
        let connector = build_client_connector(roots, crls, Some((certs, key)))?;

        Ok(Self {
            acceptor,
            connector,
            timeout: Duration::from_millis(timeout),
            ca_hash,
            crl_hash,
        })
    }

    /// Whether route trust policy changed and established routes must reconnect.
    /// Certificate/key rotation alone returns false.
    pub fn policy_changed(old: Option<&Self>, new: Option<&Self>) -> bool {
        match (old, new) {
            (None, None) => false,
            (Some(a), Some(b)) => a.ca_hash != b.ca_hash || a.crl_hash != b.crl_hash,
            _ => true,
        }
    }
}

/// TLS state for a solicited leafnode remote connection. Hub certificates are
/// always verified against `ca` and the dialed host or IP.
#[derive(Clone)]
pub struct LeafClientTls {
    pub connector: TlsConnector,
    pub handshake_first: bool,
    pub timeout: Duration,
    pub ca_hash: [u8; 32],
    pub crl_hash: Option<[u8; 32]>,
}

impl LeafClientTls {
    pub fn load(
        ca: Option<&Path>,
        cert: Option<&Path>,
        key: Option<&Path>,
        crl_paths: &[PathBuf],
        handshake_first: bool,
        timeout: u64,
    ) -> io::Result<Self> {
        if cert.is_some() != key.is_some() {
            return Err(invalid_tls(
                "leafnodes.remotes.tls cert and key must be set together",
            ));
        }
        let ca = ca.ok_or_else(|| invalid_tls("leafnodes.remotes.tls requires ca"))?;
        let (roots, ca_hash) = load_root_store(ca)?;
        let (crls, crl_hash) = load_crls(crl_paths)?;
        let client_cert = if cert.is_some() {
            Some(load_cert_and_key(cert, key)?)
        } else {
            None
        };
        let connector = build_client_connector(roots, crls, client_cert)?;
        Ok(Self {
            connector,
            handshake_first,
            timeout: Duration::from_millis(timeout),
            ca_hash,
            crl_hash,
        })
    }

    /// Whether remote trust policy changed and an established remote link must
    /// reconnect. Client certificate/key rotation alone returns false.
    pub fn policy_changed(old: Option<&Self>, new: Option<&Self>) -> bool {
        match (old, new) {
            (None, None) => false,
            (Some(a), Some(b)) => {
                a.handshake_first != b.handshake_first
                    || a.ca_hash != b.ca_hash
                    || a.crl_hash != b.crl_hash
            }
            _ => true,
        }
    }
}

/// Loaded TLS material for leafnode accept listener and solicited remotes.
#[derive(Clone, Default)]
pub struct LeafTls {
    pub server: Option<TlsSettings>,
    pub remotes: Vec<Option<LeafClientTls>>,
}

const READ_CHUNK: usize = 64 * 1024;
const MIN_READ_SPARE: usize = 8 * 1024;

/// Ensure `buffer` has room for at least `min_spare` additional bytes without
/// abandoning partially filled shared buffers or letting `BytesMut::reserve`
/// double backing allocations when earlier payload slices are still queued.
#[inline]
fn reserve_read_chunk(buffer: &mut bytes::BytesMut, min_spare: usize) {
    let want_spare = min_spare.max(MIN_READ_SPARE);
    if buffer.capacity() - buffer.len() >= want_spare {
        return;
    }
    if buffer.try_reclaim(want_spare) {
        return;
    }
    let new_cap = (buffer.len() + want_spare).max(READ_CHUNK);
    let mut fresh = bytes::BytesMut::with_capacity(new_cap);
    crate::small_copy::extend_small(&mut fresh, buffer);
    *buffer = fresh;
}

/// Ensure one control line (including its trailing `\n`) is present at the
/// front of `buffer` and return its byte length, without splitting a `Bytes`
/// slice out of `buffer`. `refill` runs before every blocking read so callers
/// can flush batched work first.
pub async fn read_line_len<R: AsyncRead + Unpin>(
    reader: &mut R,
    buffer: &mut bytes::BytesMut,
    max_control_line: usize,
    mut refill: impl FnMut(),
) -> crate::error::ServerResult<usize> {
    use tokio::io::AsyncReadExt;
    loop {
        if let Some(end) = memchr::memchr(b'\n', buffer) {
            if end >= max_control_line {
                return Err(crate::error::ServerError::InvalidProtocol(
                    "Control line too long".into(),
                ));
            }
            return Ok(end + 1);
        }
        if buffer.len() >= max_control_line {
            return Err(crate::error::ServerError::InvalidProtocol(
                "Control line too long".into(),
            ));
        }
        refill();
        reserve_read_chunk(buffer, 1);
        if reader.read_buf(buffer).await? == 0 {
            return Err(crate::error::ServerError::ClientDisconnected);
        }
    }
}

/// Split one control line (including its terminator) from `buffer`, reading
/// more input as needed. `refill` runs before every blocking read so callers
/// can flush batched work first.
pub async fn read_line<R: AsyncRead + Unpin>(
    reader: &mut R,
    buffer: &mut bytes::BytesMut,
    max_control_line: usize,
    refill: impl FnMut(),
) -> crate::error::ServerResult<bytes::Bytes> {
    let len = read_line_len(reader, buffer, max_control_line, refill).await?;
    Ok(buffer.split_to(len).freeze())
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
        reserve_read_chunk(buffer, total - buffer.len());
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
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_write_vectored(cx, bufs),
            Self::Tls(w) => Pin::new(w.as_mut()).poll_write_vectored(cx, bufs),
        }
    }
    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Plain(w) => w.is_write_vectored(),
            Self::Tls(w) => w.is_write_vectored(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{Buf, BytesMut};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn reserve_read_chunk_reclaims_exclusive_and_bounds_shared_growth() {
        // Exclusive buffer reclaims space in place without growing.
        let mut buf = BytesMut::with_capacity(READ_CHUNK);
        buf.extend_from_slice(&vec![b'a'; READ_CHUNK - 1024]);
        buf.advance(READ_CHUNK - 2048);
        let ptr_before = buf.as_ptr();
        reserve_read_chunk(&mut buf, 1);
        assert!(buf.capacity() - buf.len() >= MIN_READ_SPARE);
        assert_eq!(buf.capacity(), READ_CHUNK);
        assert!(buf.as_ptr() <= ptr_before);

        // Shared buffer keeps filling until spare < MIN_READ_SPARE, then allocates
        // a bounded READ_CHUNK rather than doubling.
        let mut shared = BytesMut::with_capacity(READ_CHUNK);
        shared.extend_from_slice(&vec![b'b'; 16 * 1024]);
        let held = shared.split_to(16 * 1024).freeze();
        assert_eq!(shared.capacity(), READ_CHUNK - 16 * 1024);
        reserve_read_chunk(&mut shared, 1);
        assert_eq!(shared.capacity(), READ_CHUNK - 16 * 1024);

        shared.extend_from_slice(&vec![b'c'; READ_CHUNK - 16 * 1024 - 1024]);
        let held2 = shared.split_to(shared.len() - 100).freeze();
        reserve_read_chunk(&mut shared, 1);
        assert_eq!(shared.len(), 100);
        assert_eq!(shared.capacity(), READ_CHUNK);
        drop((held, held2));
    }

    #[tokio::test]
    async fn read_line_len_reads_lines_invokes_refill_and_enforces_limit() {
        let mut input: &[u8] = b"PUB foo 3\r\nbar\r\nPING\r\n";
        let mut buf = BytesMut::new();
        let refills = AtomicUsize::new(0);
        let len = read_line_len(&mut input, &mut buf, 64, || {
            refills.fetch_add(1, Ordering::Relaxed);
        })
        .await
        .unwrap();
        assert_eq!(&buf[..len], b"PUB foo 3\r\n");
        assert_eq!(refills.load(Ordering::Relaxed), 1);
        buf.advance(len);

        let payload = read_payload(&mut input, &mut buf, 3).await.unwrap();
        assert_eq!(&payload[..], b"bar");

        let len2 = read_line_len(&mut input, &mut buf, 64, || {
            refills.fetch_add(1, Ordering::Relaxed);
        })
        .await
        .unwrap();
        assert_eq!(&buf[..len2], b"PING\r\n");
        // Already buffered: refill was not invoked again.
        assert_eq!(refills.load(Ordering::Relaxed), 1);

        let mut too_long: &[u8] = b"0123456789\r\n";
        let mut buf2 = BytesMut::new();
        let err = read_line_len(&mut too_long, &mut buf2, 8, || {})
            .await
            .unwrap_err();
        assert!(matches!(err, crate::error::ServerError::InvalidProtocol(_)));
    }
}
