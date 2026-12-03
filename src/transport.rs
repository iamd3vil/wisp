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
    CertificateDer, CertificateRevocationListDer, PrivateKeyDer, ServerName, UnixTime,
};
use tokio_rustls::{TlsAcceptor, TlsConnector, rustls, server::TlsStream};
use tracing::warn;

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
    server_auth: Option<(
        Arc<rustls::RootCertStore>,
        Vec<CertificateRevocationListDer<'static>>,
    )>,
    client_cert: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
) -> io::Result<TlsConnector> {
    let builder = rustls::ClientConfig::builder();
    let builder = match server_auth {
        Some((roots, crls)) => {
            let verifier = build_server_verifier(roots, crls)?;
            builder.with_webpki_verifier(verifier)
        }
        None => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(InsecureServerVerifier::new())),
    };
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

/// Skips certificate chain and hostname verification when `insecure` is
/// explicitly enabled, while still validating TLS handshake signatures.
#[derive(Debug)]
struct InsecureServerVerifier(rustls::crypto::WebPkiSupportedAlgorithms);

impl InsecureServerVerifier {
    fn new() -> Self {
        Self(rustls::crypto::ring::default_provider().signature_verification_algorithms)
    }
}

impl rustls::client::danger::ServerCertVerifier for InsecureServerVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.0)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.0)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.supported_schemes()
    }
}

/// TLS state for cluster routes, covering both accepted and dialed connections.
#[derive(Clone)]
pub struct RouteTls {
    pub acceptor: TlsAcceptor,
    pub connector: TlsConnector,
    pub verify: bool,
    pub insecure: bool,
    pub timeout: Duration,
    pub ca_hash: Option<[u8; 32]>,
    pub crl_hash: Option<[u8; 32]>,
}

impl RouteTls {
    pub fn load(
        cert: Option<&Path>,
        key: Option<&Path>,
        ca: Option<&Path>,
        crl_paths: &[PathBuf],
        verify: bool,
        insecure: bool,
        timeout: u64,
    ) -> io::Result<Self> {
        if (verify || !insecure || !crl_paths.is_empty()) && ca.is_none() {
            return Err(invalid_tls(
                "cluster.tls.ca is required unless verify is false and insecure is true",
            ));
        }
        let (certs, key) = load_cert_and_key(cert, key)?;
        let (roots, ca_hash) = match ca {
            Some(ca) => {
                let (roots, hash) = load_root_store(ca)?;
                (Some(roots), Some(hash))
            }
            None => (None, None),
        };
        let (crls, crl_hash) = load_crls(crl_paths)?;

        let server_auth = verify.then(|| {
            (
                roots.clone().expect("validated CA for verify"),
                crls.clone(),
            )
        });
        let acceptor = build_server_acceptor(certs.clone(), key.clone_key(), server_auth)?;

        let client_server_auth =
            (!insecure).then(|| (roots.expect("validated CA for server verification"), crls));
        let connector = build_client_connector(client_server_auth, Some((certs, key)))?;

        Ok(Self {
            acceptor,
            connector,
            verify,
            insecure,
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
            (Some(a), Some(b)) => {
                a.verify != b.verify
                    || a.insecure != b.insecure
                    || a.ca_hash != b.ca_hash
                    || a.crl_hash != b.crl_hash
            }
            _ => true,
        }
    }
}

/// TLS state for a solicited leafnode remote connection.
#[derive(Clone)]
pub struct LeafClientTls {
    pub connector: TlsConnector,
    pub handshake_first: bool,
    pub insecure: bool,
    pub timeout: Duration,
    pub ca_hash: Option<[u8; 32]>,
    pub crl_hash: Option<[u8; 32]>,
}

impl LeafClientTls {
    pub fn load(
        ca: Option<&Path>,
        cert: Option<&Path>,
        key: Option<&Path>,
        crl_paths: &[PathBuf],
        handshake_first: bool,
        insecure: bool,
        timeout: u64,
    ) -> io::Result<Self> {
        if cert.is_some() != key.is_some() {
            return Err(invalid_tls(
                "leafnodes.remotes.tls cert and key must be set together",
            ));
        }
        if !insecure && ca.is_none() {
            return Err(invalid_tls(
                "leafnodes.remotes.tls.ca is required unless insecure is true",
            ));
        }
        if insecure && !crl_paths.is_empty() {
            return Err(invalid_tls(
                "leafnodes.remotes.tls.crl cannot be combined with insecure",
            ));
        }
        let (server_auth, ca_hash, crl_hash) = if insecure {
            warn!(
                "Leafnode remote TLS has insecure=true; hub certificate and hostname verification are disabled"
            );
            (None, None, None)
        } else {
            let (roots, ca_hash) =
                load_root_store(ca.expect("validated CA for leaf remote verification"))?;
            let (crls, crl_hash) = load_crls(crl_paths)?;
            (Some((roots, crls)), Some(ca_hash), crl_hash)
        };
        let client_cert = if cert.is_some() {
            Some(load_cert_and_key(cert, key)?)
        } else {
            None
        };
        let connector = build_client_connector(server_auth, client_cert)?;
        Ok(Self {
            connector,
            handshake_first,
            insecure,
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
                    || a.insecure != b.insecure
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
