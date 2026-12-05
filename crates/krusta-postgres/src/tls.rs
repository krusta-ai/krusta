//! Connection settings and TLS for [`connect_pool`](crate::connect_pool), with libpq's
//! `sslmode` semantics on top of `tokio-postgres`, which only knows `disable`, `prefer` and
//! `require`.

use std::sync::Arc;

use krusta_core::{Error, Result};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::backend;

/// `sslmode` values that verify the server certificate. `tokio-postgres` rejects them, so
/// they are rewritten to `require` and verification is done by the TLS connector.
const VERIFYING_MODES: [&str; 2] = ["sslmode=verify-full", "sslmode=verify-ca"];

/// Parses `url` and builds its TLS connector. Blocking: may read the OS root store.
pub(crate) fn config(url: &str) -> Result<(tokio_postgres::Config, MakeRustlsConnect)> {
    let certificates = if VERIFYING_MODES.iter().any(|mode| url.contains(mode)) {
        Certificates::Verify
    } else {
        Certificates::AcceptAny
    };
    let url = VERIFYING_MODES.iter().fold(url.to_owned(), |url, mode| {
        url.replace(mode, "sslmode=require")
    });
    let config = url.parse().map_err(backend)?;
    Ok((config, MakeRustlsConnect::new(client_config(certificates)?)))
}

/// How the server certificate is checked.
#[derive(Debug, Clone, Copy)]
enum Certificates {
    /// Any certificate is accepted (libpq's `prefer` and `require`).
    AcceptAny,
    /// Verified against the OS root store, host name included (`verify-ca`, `verify-full`).
    Verify,
}

/// A rustls configuration with the ring provider.
fn client_config(certificates: Certificates) -> Result<ClientConfig> {
    // ring, like the workspace's other rustls users; rustls 0.23.48 deprecates it only for
    // lacking post-quantum key exchange, which aws-lc-rs (and its C build) would bring.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(backend)?;
    Ok(match certificates {
        Certificates::AcceptAny => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerification(provider)))
            .with_no_client_auth(),
        Certificates::Verify => builder
            .with_root_certificates(native_roots()?)
            .with_no_client_auth(),
    })
}

/// The OS root certificates; an error when none can be used.
fn native_roots() -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    let (added, _) = roots.add_parsable_certificates(native.certs);
    if added == 0 {
        return Err(Error::backend(format!(
            "no usable root certificates in the OS store ({} errors)",
            native.errors.len()
        )));
    }
    Ok(roots)
}

/// Accepts any server certificate but still checks handshake signatures, so the
/// connection is encrypted without proving who the server is (libpq's `require`).
#[derive(Debug)]
struct NoVerification(Arc<CryptoProvider>);

impl ServerCertVerifier for NoVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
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
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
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

#[cfg(test)]
mod tests {
    use tokio_postgres::config::SslMode;

    use super::*;

    #[test]
    fn verifying_modes_become_require() {
        for mode in ["verify-full", "verify-ca"] {
            let (parsed, _) = config(&format!("postgres://localhost/app?sslmode={mode}")).unwrap();
            assert_eq!(parsed.get_ssl_mode(), SslMode::Require);
        }
    }

    #[test]
    fn other_modes_pass_through() {
        let (disabled, _) = config("host=localhost sslmode=disable").unwrap();
        assert_eq!(disabled.get_ssl_mode(), SslMode::Disable);
        let (default, _) = config("postgres://localhost/app").unwrap();
        assert_eq!(default.get_ssl_mode(), SslMode::Prefer);
    }
}
