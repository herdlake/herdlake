//! A TLS front for a PostgreSQL server that speaks only plain TCP: it
//! answers the client's SSLRequest, ends TLS with a certificate for
//! `localhost` signed by its own CA, and forwards the plain stream.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

const SSL_REQUEST: u32 = 80_877_103;
const GSSENC_REQUEST: u32 = 80_877_104;

/// See the module documentation.
pub struct TlsProxy {
    addr: SocketAddr,
    /// `user:password` of the upstream URL.
    credentials: String,
    db: String,
    dir: tempfile::TempDir,
    handshakes: Arc<AtomicU64>,
}

impl TlsProxy {
    /// `upstream` is `postgresql://user:password@host:port/db`.
    pub fn start(upstream: &str) -> Result<Self> {
        let rest = upstream
            .split_once("://")
            .map_or(upstream, |(_, r)| r)
            .to_owned();
        let (credentials, rest) = rest.split_once('@').context("a URL with credentials")?;
        let (target, db) = rest.split_once('/').context("a URL with a database")?;
        let db = db.split('?').next().unwrap_or(db).to_owned();
        let target = target.to_owned();

        let dir = tempfile::tempdir()?;
        let (ca_pem, chain, key) = issue()?;
        std::fs::write(dir.path().join("ca.pem"), ca_pem)?;
        let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(chain, key)?;
        let acceptor = TlsAcceptor::from(Arc::new(config));

        let std_listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        std_listener.set_nonblocking(true)?;
        let addr = std_listener.local_addr()?;
        let handshakes = Arc::new(AtomicU64::new(0));
        let counted = handshakes.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            rt.block_on(async move {
                let listener = TcpListener::from_std(std_listener).expect("a listener");
                while let Ok((client, _)) = listener.accept().await {
                    let (acceptor, target, counted) =
                        (acceptor.clone(), target.clone(), counted.clone());
                    tokio::spawn(async move {
                        let _ = relay(client, &target, acceptor, &counted).await;
                    });
                }
            });
        });
        Ok(Self {
            addr,
            credentials: credentials.to_owned(),
            db,
            dir,
            handshakes,
        })
    }

    /// A URL through the proxy. `host` is `localhost` (the name the
    /// certificate holds) or another name for this machine.
    pub fn url(&self, host: &str, sslmode: &str, root: Option<&Path>) -> String {
        let mut url = format!(
            "postgresql://{}@{host}:{}/{}?sslmode={sslmode}",
            self.credentials,
            self.addr.port(),
            self.db
        );
        if let Some(root) = root {
            url.push_str(&format!("&sslrootcert={}", root.display()));
        }
        url
    }

    /// The CA certificate (PEM) that signed the proxy's certificate.
    pub fn ca_path(&self) -> PathBuf {
        self.dir.path().join("ca.pem")
    }

    /// TLS handshakes completed so far.
    pub fn handshakes(&self) -> u64 {
        self.handshakes.load(Ordering::SeqCst)
    }
}

/// A CA certificate (PEM) of a CA that signed nothing the proxy uses,
/// written into `dir`.
pub fn unrelated_ca(dir: &Path) -> Result<PathBuf> {
    let (pem, _, _) = issue()?;
    let path = dir.join("other-ca.pem");
    std::fs::write(&path, pem)?;
    Ok(path)
}

/// A fresh CA (as PEM) and a `localhost` certificate chain and key signed
/// by it.
fn issue() -> Result<(String, Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
    let ca_key = KeyPair::generate()?;
    // Distinct names: OpenSSL (libpq) takes a leaf whose subject equals its
    // issuer for self-signed.
    let mut ca_params = CertificateParams::new(Vec::<String>::new())?;
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "herdlake test CA");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca_cert = ca_params.self_signed(&ca_key)?;
    let issuer = Issuer::new(ca_params, ca_key);
    let leaf_key = KeyPair::generate()?;
    let mut leaf_params = CertificateParams::new(vec!["localhost".to_owned()])?;
    leaf_params
        .distinguished_name
        .push(DnType::CommonName, "localhost");
    leaf_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let leaf = leaf_params.signed_by(&leaf_key, &issuer)?;
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der()));
    Ok((
        ca_cert.pem(),
        vec![leaf.der().clone(), ca_cert.der().clone()],
        key,
    ))
}

async fn relay(
    mut client: TcpStream,
    target: &str,
    acceptor: TlsAcceptor,
    handshakes: &AtomicU64,
) -> Result<()> {
    let _ = client.set_nodelay(true);
    loop {
        let mut head = [0u8; 8];
        client.read_exact(&mut head).await?;
        let code = u32::from_be_bytes([head[4], head[5], head[6], head[7]]);
        match code {
            GSSENC_REQUEST => {
                client.write_all(b"N").await?;
                continue;
            }
            SSL_REQUEST => {
                client.write_all(b"S").await?;
                let mut tls = acceptor.accept(client).await?;
                handshakes.fetch_add(1, Ordering::SeqCst);
                let mut server = upstream(target).await?;
                tokio::io::copy_bidirectional(&mut tls, &mut server).await?;
            }
            _ => {
                let mut server = upstream(target).await?;
                server.write_all(&head).await?;
                tokio::io::copy_bidirectional(&mut client, &mut server).await?;
            }
        }
        return Ok(());
    }
}

async fn upstream(target: &str) -> Result<TcpStream> {
    let server = TcpStream::connect(target).await?;
    let _ = server.set_nodelay(true);
    Ok(server)
}
