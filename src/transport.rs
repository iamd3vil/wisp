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
}
impl TlsSettings {
    pub fn from_env() -> io::Result<Option<Self>> {
        let cert = std::env::var_os("WISP_TLS_CERT");
        let key = std::env::var_os("WISP_TLS_KEY");
        let ca = std::env::var_os("WISP_TLS_CLIENT_CA");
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
        let builder = if let Some(ca) = ca {
            let mut reader = BufReader::new(std::fs::File::open(ca)?);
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
        let timeout = match std::env::var("WISP_TLS_TIMEOUT_MS") {
            Ok(s) => s
                .parse::<u64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(invalid)?,
            Err(std::env::VarError::NotPresent) => 1000,
            Err(_) => return Err(invalid()),
        };
        Ok(Some(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
            verify,
            timeout: Duration::from_millis(timeout),
        }))
    }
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
