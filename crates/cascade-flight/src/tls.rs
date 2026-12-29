//! TLS for the Flight SQL server, from PEM files.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cascade_core::{CascadeError, Result};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::CryptoProvider;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::server::TlsStream;
use tokio_stream::wrappers::ReceiverStream;

/// How long a client may take for the handshake, and how many may be at it at once.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_HANDSHAKES: usize = 256;

/// The certificate chain and private key of a server, as PEM files.
#[derive(Clone, Debug)]
pub struct TlsFiles {
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// The loaded certificate and key of a server.
#[derive(Clone)]
pub struct ServerTls {
    acceptor: TlsAcceptor,
}

impl ServerTls {
    pub fn load(files: &TlsFiles) -> Result<Self> {
        let failed = |path: &Path, e: &dyn std::fmt::Display| {
            CascadeError::Stream(format!("cannot use {} for TLS: {e}", path.display()))
        };
        let certs = CertificateDer::pem_file_iter(&files.cert)
            .and_then(Iterator::collect::<std::result::Result<Vec<_>, _>>)
            .map_err(|e| failed(&files.cert, &e))?;
        if certs.is_empty() {
            return Err(failed(&files.cert, &"it has no certificate"));
        }
        let key = PrivateKeyDer::from_pem_file(&files.key).map_err(|e| failed(&files.key, &e))?;
        let mut config = ServerConfig::builder_with_provider(crypto_provider())
            .with_safe_default_protocol_versions()
            .map_err(|e| failed(&files.cert, &e))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| failed(&files.cert, &e))?;
        config.alpn_protocols.push(b"h2".to_vec());
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
        })
    }

    /// The connections of `listener` once their handshakes are done. Handshakes run side by side,
    /// and one that fails or takes too long only ends its own connection. Dropping the stream closes
    /// the listener and gives up the open handshakes; `held` is dropped after that.
    pub(crate) fn incoming(
        self,
        listener: TcpListener,
        held: impl Send + 'static,
    ) -> ReceiverStream<std::io::Result<TlsStream<TcpStream>>> {
        let (sender, receiver) = mpsc::channel(16);
        tokio::spawn(async move {
            let _held = held;
            let listener = listener;
            let mut handshakes = JoinSet::new();
            loop {
                tokio::select! {
                    () = sender.closed() => break,
                    Some(_) = handshakes.join_next() => {}
                    accepted = listener.accept(), if handshakes.len() < MAX_HANDSHAKES => {
                        let (stream, _) = match accepted {
                            Ok(accepted) => accepted,
                            Err(e) => {
                                if sender.send(Err(e)).await.is_err() {
                                    break;
                                }
                                continue;
                            }
                        };
                        let (sender, acceptor) = (sender.clone(), self.acceptor.clone());
                        handshakes.spawn(async move {
                            let handshake = acceptor.accept(stream);
                            let done = tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake).await;
                            if let Ok(Ok(stream)) = done {
                                let _ = sender.send(Ok(stream)).await;
                            }
                        });
                    }
                }
            }
            handshakes.shutdown().await;
        });
        ReceiverStream::new(receiver)
    }
}

/// The same as tonic 0.12 uses for clients. It is deprecated only because it has no post-quantum
/// key exchange; the provider that has it needs a C toolchain with more tools on each platform.
#[allow(deprecated)]
fn crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(tokio_rustls::rustls::crypto::ring::default_provider())
}
