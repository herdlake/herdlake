//! Connections of this crate to the catalog PostgreSQL. `sslmode` and
//! `sslrootcert` mean what they mean to libpq, which DuckDB uses for the
//! same catalog, so one connection string works for both:
//!
//! - `disable`: plain TCP;
//! - `allow`, `prefer` (the default): TLS when the server offers it, plain
//!   TCP otherwise, the certificate unchecked;
//! - `require`: TLS, the certificate unchecked unless `sslrootcert` is
//!   given, then as `verify-ca`;
//! - `verify-ca`: TLS, the certificate chain checked against the root
//!   certificates;
//! - `verify-full`: as `verify-ca`, and the certificate must name the host.
//!
//! `sslrootcert` is a file of PEM certificates, or `system` for the
//! operating system's roots; without it `verify-*` use
//! `~/.postgresql/root.crt`, as libpq does.

use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use postgres::config::SslMode;
use postgres::{Client, Config, NoTls};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::open::{conninfo_pairs, kv_quote, pg_conninfo};

/// How the server certificate is checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Check {
    None,
    Chain,
    Full,
}

/// Connects to the catalog; see the module documentation for TLS.
pub fn connect(conninfo: &str) -> Result<Client> {
    prepare(conninfo)?.connect()
}

/// A parsed connection string, to adjust before connecting.
pub(crate) struct Prepared {
    pub(crate) config: Config,
    tls: Option<MakeRustlsConnect>,
}

impl Prepared {
    pub(crate) fn connect(self) -> Result<Client> {
        let connected = match self.tls {
            None => self.config.connect(NoTls),
            Some(tls) => self.config.connect(tls),
        };
        connected.map_err(|e| anyhow!("connecting to the catalog failed: {e}"))
    }
}

pub(crate) fn prepare(conninfo: &str) -> Result<Prepared> {
    let conninfo = pg_conninfo(conninfo);
    let mut pairs = conninfo_pairs(conninfo)
        .ok_or_else(|| anyhow!("the catalog connection string cannot be read"))?;
    // libpq takes the last setting of a keyword.
    let take = |pairs: &mut Vec<(String, String)>, key: &str| {
        let value = pairs
            .iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone());
        pairs.retain(|(k, _)| k != key);
        value
    };
    let mode = take(&mut pairs, "sslmode").unwrap_or_else(|| "prefer".to_owned());
    let root = take(&mut pairs, "sslrootcert");
    let rest = pairs
        .iter()
        .map(|(k, v)| format!("{k}={}", kv_quote(v)))
        .collect::<Vec<_>>()
        .join(" ");
    let mut config: Config = rest
        .parse()
        .map_err(|e| anyhow!("the catalog connection string is invalid: {e}"))?;
    let (ssl, check) = match mode.as_str() {
        "disable" => (SslMode::Disable, Check::None),
        "allow" | "prefer" => (SslMode::Prefer, Check::None),
        "require" if root.is_some() => (SslMode::Require, Check::Chain),
        "require" => (SslMode::Require, Check::None),
        "verify-ca" => (SslMode::Require, Check::Chain),
        "verify-full" => (SslMode::Require, Check::Full),
        other => bail!("unknown sslmode {other:?}"),
    };
    config.ssl_mode(ssl);
    let tls = if ssl == SslMode::Disable {
        None
    } else {
        Some(MakeRustlsConnect::new(client_config(
            check,
            root.as_deref(),
        )?))
    };
    Ok(Prepared { config, tls })
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn client_config(check: Check, root: Option<&str>) -> Result<ClientConfig> {
    let provider = provider();
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .context("setting up TLS")?;
    let verifier: Arc<dyn ServerCertVerifier> = match check {
        Check::None => Arc::new(Unchecked(provider)),
        Check::Chain | Check::Full => {
            let roots = Arc::new(roots(root)?);
            let webpki = WebPkiServerVerifier::builder_with_provider(roots, provider)
                .build()
                .context("setting up TLS")?;
            if check == Check::Full {
                webpki
            } else {
                Arc::new(AnyName(webpki))
            }
        }
    };
    Ok(builder
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth())
}

fn roots(root: Option<&str>) -> Result<RootCertStore> {
    let mut store = RootCertStore::empty();
    if root == Some("system") {
        let found = rustls_native_certs::load_native_certs();
        for cert in found.certs {
            let _ = store.add(cert);
        }
        if store.is_empty() {
            bail!("no system root certificates were found");
        }
        return Ok(store);
    }
    let path = match root {
        Some(p) => std::path::PathBuf::from(p),
        None => std::env::var_os("HOME")
            .map(|h| std::path::PathBuf::from(h).join(".postgresql/root.crt"))
            .ok_or_else(|| anyhow!("sslrootcert is needed to check the server certificate"))?,
    };
    let pem = std::fs::read(&path)
        .with_context(|| format!("reading the root certificates {}", path.display()))?;
    let certs: Vec<CertificateDer<'static>> =
        rustls::pki_types::pem::PemObject::pem_slice_iter(&pem)
            .collect::<Result<_, _>>()
            .with_context(|| format!("reading the root certificates {}", path.display()))?;
    for cert in certs {
        store
            .add(cert)
            .with_context(|| format!("reading the root certificates {}", path.display()))?;
    }
    if store.is_empty() {
        bail!("{} holds no certificate", path.display());
    }
    Ok(store)
}

/// Accepts any certificate (`prefer`, `require`), but still checks that
/// the server holds the key of the one it sent.
#[derive(Debug)]
struct Unchecked(Arc<CryptoProvider>);

impl ServerCertVerifier for Unchecked {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// `verify-ca`: the chain is checked, the host name is not.
#[derive(Debug)]
struct AnyName(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for AnyName {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp, now)
        {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}
