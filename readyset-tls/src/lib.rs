//! TLS configuration for Readyset's connections to and from MySQL and PostgreSQL.

use std::fmt;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use mysql_async::SslOpts;
use p12_keystore::KeyStore;
use pem::Pem;
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig,
    SignatureScheme,
    client::{
        WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        verify_server_name,
    },
    crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
    server::ParsedCertificate,
};
use rustls_native_certs::load_native_certs;
use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::Accept;
use tracing::warn;
use x509_cert::Certificate;
use x509_cert::der::Decode;
use x509_cert::der::oid::db::rfc4519::COMMON_NAME;
use x509_cert::der::oid::db::rfc5912::{
    ECDSA_WITH_SHA_224, ECDSA_WITH_SHA_256, ECDSA_WITH_SHA_384, ECDSA_WITH_SHA_512,
    MD_5_WITH_RSA_ENCRYPTION, SHA_1_WITH_RSA_ENCRYPTION, SHA_224_WITH_RSA_ENCRYPTION,
    SHA_256_WITH_RSA_ENCRYPTION, SHA_384_WITH_RSA_ENCRYPTION, SHA_512_WITH_RSA_ENCRYPTION,
};
use x509_cert::ext::pkix::SubjectAltName;
use x509_cert::ext::pkix::name::GeneralName;

/// The root certificates in the operating system's trust store.
static NATIVE_CERTS: LazyLock<Vec<CertificateDer<'static>>> = LazyLock::new(|| {
    let native_certs = load_native_certs();
    for error in &native_certs.errors {
        warn!(%error, "Failed to load native root certificates");
    }
    native_certs.certs
});

static NATIVE_ROOTS: LazyLock<RootCertStore> = LazyLock::new(|| {
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(NATIVE_CERTS.iter().cloned());
    roots
});

/// A verifier that accepts any server certificate, and checks handshake signatures with the
/// algorithms of the crypto provider.
#[derive(Debug)]
struct TlsWithoutServerCertVerification(Arc<CryptoProvider>);

impl ServerCertVerifier for TlsWithoutServerCertVerification {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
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

/// A verifier for upstream servers.  Beyond what `WebPkiServerVerifier` accepts, it accepts what
/// OpenSSL and libpq accept: a server certificate that is one of the custom certificates, even a
/// CA certificate, and a server name that is only in the subject common name of a certificate
/// without DNS names.
#[derive(Debug)]
struct UpstreamCertVerifier {
    custom_certs: Vec<CertificateDer<'static>>,
    verify_server_name: bool,
    verifier: Arc<WebPkiServerVerifier>,
}

impl UpstreamCertVerifier {
    /// Build a verifier that trusts `roots`, which hold the custom certificates of
    /// `verification`, and checks the server name if `verify_server_name`.
    fn new(
        roots: RootCertStore,
        verification: &ServerCertVerification,
        verify_server_name: bool,
        provider: &Arc<CryptoProvider>,
    ) -> Result<Self, rustls::Error> {
        let custom_certs = match verification {
            ServerCertVerification::CustomCertificate(certs) => certs
                .iter()
                .map(|cert| CertificateDer::from(cert.contents().to_vec()))
                .collect(),
            _ => Vec::new(),
        };
        let verifier =
            WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .build()
                .map_err(|error| rustls::Error::General(error.to_string()))?;
        Ok(Self {
            custom_certs,
            verify_server_name,
            verifier,
        })
    }
}

impl ServerCertVerifier for UpstreamCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let result = if self
            .custom_certs
            .iter()
            .any(|cert| cert.as_ref() == end_entity.as_ref())
        {
            verify_validity_period(end_entity, now).and_then(|()| {
                verify_server_name(&ParsedCertificate::try_from(end_entity)?, server_name)
            })
        } else {
            self.verifier
                .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
                .map(|_| ())
        };
        match result {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) if !self.verify_server_name || common_name_matches(end_entity, server_name) => {
                Ok(ServerCertVerified::assertion())
            }
            result => result.map(|()| ServerCertVerified::assertion()),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.verifier.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.verifier.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.verifier.supported_verify_schemes()
    }
}

/// Check that `now` is within the validity period of `cert`.
fn verify_validity_period(cert: &CertificateDer<'_>, now: UnixTime) -> Result<(), rustls::Error> {
    let cert = Certificate::from_der(cert).map_err(|_| CertificateError::BadEncoding)?;
    let validity = cert.tbs_certificate.validity;
    let now = Duration::from_secs(now.as_secs());
    if now < validity.not_before.to_unix_duration() {
        Err(CertificateError::NotValidYet.into())
    } else if now > validity.not_after.to_unix_duration() {
        Err(CertificateError::Expired.into())
    } else {
        Ok(())
    }
}

/// Return whether `server_name` is a subject common name of `cert`, for a certificate without DNS
/// names in its subjectAltName.
fn common_name_matches(cert: &CertificateDer<'_>, server_name: &ServerName<'_>) -> bool {
    let ServerName::DnsName(name) = server_name else {
        return false;
    };
    let Ok(cert) = Certificate::from_der(cert) else {
        return false;
    };
    let tbs = &cert.tbs_certificate;
    let has_dns_names = match tbs.get::<SubjectAltName>() {
        Ok(Some((_, SubjectAltName(names)))) => names
            .iter()
            .any(|name| matches!(name, GeneralName::DnsName(_))),
        Ok(None) => false,
        Err(_) => return false,
    };
    !has_dns_names
        && tbs
            .subject
            .0
            .iter()
            .flat_map(|rdn| rdn.0.iter())
            .any(|attribute| {
                attribute.oid == COMMON_NAME
                    && attribute
                        .value
                        .value()
                        .eq_ignore_ascii_case(name.as_ref().as_bytes())
            })
}

/// Specifies how to verify certs when establishing a TLS connection.
pub enum ServerCertVerification {
    /// Verify the server's cert like normal, using the system's root cert store.
    Default,
    /// Verify the server's cert by also using the specified root certs.
    CustomCertificate(Vec<Pem>),
    /// Do not verify the server's cert.
    None,
}

/// Return a config suitable for establishing a TLS connection to PostgreSQL. It requests the
/// `postgresql` ALPN protocol, which servers require for direct TLS negotiation.
pub fn get_tls_client_config(
    verification: &ServerCertVerification,
) -> Result<ClientConfig, rustls::Error> {
    let builder = ClientConfig::builder();
    let provider = builder.crypto_provider().clone();
    let mut config = match verification {
        ServerCertVerification::Default => builder
            .with_root_certificates(root_cert_store(verification, true)?)
            .with_no_client_auth(),
        ServerCertVerification::CustomCertificate(_) => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(UpstreamCertVerifier::new(
                root_cert_store(verification, true)?,
                verification,
                true,
                &provider,
            )?))
            .with_no_client_auth(),
        ServerCertVerification::None => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(TlsWithoutServerCertVerification(provider)))
            .with_no_client_auth(),
    };
    config.alpn_protocols = vec![b"postgresql".to_vec()];
    Ok(config)
}

/// Return the root certificates for verifying a server: the operating system's if `use_os_roots`,
/// plus any custom ones.
fn root_cert_store(
    verification: &ServerCertVerification,
    use_os_roots: bool,
) -> Result<RootCertStore, rustls::Error> {
    let mut roots = if use_os_roots {
        NATIVE_ROOTS.clone()
    } else {
        RootCertStore::empty()
    };
    if let ServerCertVerification::CustomCertificate(certs) = verification {
        for cert in certs {
            roots.add(CertificateDer::from(cert.contents()))?;
        }
    }
    Ok(roots)
}

/// Return the MySQL TLS options for a connection, starting from the TLS options in its URL, or
/// `None` for a connection without TLS.  Server certificates are verified against the operating
/// system's root certificates, plus any custom ones, as the URL's `verify_ca`, `verify_identity`
/// and `built_in_roots` options allow.
pub fn get_mysql_tls_config(
    url_ssl_opts: Option<&SslOpts>,
    verification: &ServerCertVerification,
) -> Result<Option<SslOpts>, rustls::Error> {
    let ssl_opts = match (url_ssl_opts, verification) {
        (None, ServerCertVerification::Default) => return Ok(None),
        (Some(ssl_opts), _) => ssl_opts.clone(),
        (None, _) => SslOpts::default(),
    };
    let builder = ClientConfig::builder();
    let provider = builder.crypto_provider().clone();
    let verifier: Arc<dyn ServerCertVerifier> = if ssl_opts.accept_invalid_certs()
        || matches!(verification, ServerCertVerification::None)
    {
        Arc::new(TlsWithoutServerCertVerification(provider))
    } else {
        Arc::new(UpstreamCertVerifier::new(
            root_cert_store(verification, !ssl_opts.disable_built_in_roots())?,
            verification,
            !ssl_opts.skip_domain_validation(),
            &provider,
        )?)
    };
    let config = builder
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    Ok(Some(
        ssl_opts.with_rustls_client_config(Some(Arc::new(config))),
    ))
}

/// A TLS acceptor for client connections, built from the server's certificate chain and private
/// key.
pub struct TlsAcceptor {
    acceptor: tokio_rustls::TlsAcceptor,
    tls_server_end_point: Option<Vec<u8>>,
}

impl fmt::Debug for TlsAcceptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsAcceptor").finish_non_exhaustive()
    }
}

impl TlsAcceptor {
    /// Build an acceptor from a PKCS#12 archive that holds the server's private key and
    /// certificate chain.  The acceptor selects the first of `alpn_protocols` that the client
    /// offers.
    pub fn from_pkcs12(
        archive: &[u8],
        password: &str,
        alpn_protocols: &[&str],
    ) -> Result<Self, rustls::Error> {
        let key_store = KeyStore::from_pkcs12(archive, password)
            .map_err(|e| rustls::Error::General(format!("Failed to read PKCS#12 archive: {e}")))?;
        let Some((_, chain)) = key_store.private_key_chain() else {
            return Err(rustls::Error::General(
                "PKCS#12 archive has no private key with a certificate".to_string(),
            ));
        };

        let certs: Vec<CertificateDer<'static>> = chain
            .chain()
            .iter()
            .map(|cert| CertificateDer::from(cert.as_der().to_vec()))
            .collect();
        let tls_server_end_point = certs.first().and_then(channel_binding_hash);
        let key = PrivateKeyDer::Pkcs8(chain.key().to_vec().into());
        let mut config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, key)?;
        config.alpn_protocols = alpn_protocols
            .iter()
            .map(|protocol| protocol.as_bytes().to_vec())
            .collect();

        Ok(Self {
            acceptor: tokio_rustls::TlsAcceptor::from(Arc::new(config)),
            tls_server_end_point,
        })
    }

    /// Perform the server side of a TLS handshake over `stream`.
    pub fn accept<IO>(&self, stream: IO) -> Accept<IO>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
    {
        self.acceptor.accept(stream)
    }

    /// Return the tls-server-end-point channel binding data (RFC 5929) for the server's
    /// certificate, or `None` when the certificate's signature algorithm has no single hash.
    pub fn tls_server_end_point(&self) -> Option<&[u8]> {
        self.tls_server_end_point.as_deref()
    }
}

/// Hash `cert` as RFC 5929 section 4.1 specifies for tls-server-end-point: with the hash of the
/// certificate's signature algorithm, using SHA-256 in place of MD5 and SHA-1.
fn channel_binding_hash(cert: &CertificateDer<'_>) -> Option<Vec<u8>> {
    let signature_algorithm = Certificate::from_der(cert).ok()?.signature_algorithm.oid;
    match signature_algorithm {
        MD_5_WITH_RSA_ENCRYPTION
        | SHA_1_WITH_RSA_ENCRYPTION
        | SHA_256_WITH_RSA_ENCRYPTION
        | ECDSA_WITH_SHA_256 => Some(Sha256::digest(cert).to_vec()),
        SHA_224_WITH_RSA_ENCRYPTION | ECDSA_WITH_SHA_224 => Some(Sha224::digest(cert).to_vec()),
        SHA_384_WITH_RSA_ENCRYPTION | ECDSA_WITH_SHA_384 => Some(Sha384::digest(cert).to_vec()),
        SHA_512_WITH_RSA_ENCRYPTION | ECDSA_WITH_SHA_512 => Some(Sha512::digest(cert).to_vec()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use rustls::{ClientConnection, ServerConnection};

    use super::*;

    /// The root certificates that `rustls-native-certs` loads from the operating system.
    fn os_certs() -> Vec<CertificateDer<'static>> {
        let certs = load_native_certs().certs;
        assert!(!certs.is_empty(), "the test host has no root certificates");
        certs
    }

    fn os_root_store() -> RootCertStore {
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(os_certs());
        roots
    }

    /// The trust anchors in `roots`, sorted, since the operating system lists them in no fixed
    /// order.
    fn sorted_anchors(roots: &RootCertStore) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut anchors: Vec<_> = roots
            .roots
            .iter()
            .map(|anchor| {
                let spki = anchor.subject_public_key_info.to_vec();
                (anchor.subject.to_vec(), spki)
            })
            .collect();
        anchors.sort();
        anchors
    }

    /// A self-signed certificate made as the PostgreSQL docs describe: a CA certificate with the
    /// name `localhost` only in its subject common name.
    fn custom_cert() -> Pem {
        pem::parse(include_str!("../tests/tls_certs/self-signed.crt")).unwrap()
    }

    /// Complete a TLS handshake with `config` against a server that presents `custom_cert()`.
    fn handshake(config: ClientConfig, server_name: &str) -> Result<(), rustls::Error> {
        let key = pem::parse(include_str!("../tests/tls_certs/self-signed.key")).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(custom_cert().contents().to_vec())],
                PrivateKeyDer::Pkcs8(key.contents().to_vec().into()),
            )
            .unwrap();
        let mut server = ServerConnection::new(Arc::new(server_config)).unwrap();
        let server_name = ServerName::try_from(server_name.to_owned()).unwrap();
        let mut client = ClientConnection::new(Arc::new(config), server_name).unwrap();

        let mut records = Vec::new();
        while client.is_handshaking() || server.is_handshaking() {
            records.clear();
            client.write_tls(&mut records).unwrap();
            server.read_tls(&mut records.as_slice()).unwrap();
            server.process_new_packets()?;
            records.clear();
            server.write_tls(&mut records).unwrap();
            client.read_tls(&mut records.as_slice()).unwrap();
            client.process_new_packets()?;
        }
        Ok(())
    }

    #[test]
    fn postgres_trusts_os_root_certs() {
        let roots = root_cert_store(&ServerCertVerification::Default, true).unwrap();
        assert_eq!(sorted_anchors(&roots), sorted_anchors(&os_root_store()));
    }

    #[test]
    fn postgres_trusts_custom_certs_and_os_root_certs() {
        let verification = ServerCertVerification::CustomCertificate(vec![custom_cert()]);
        let roots = root_cert_store(&verification, true).unwrap();

        let mut expected = os_root_store();
        expected
            .add(CertificateDer::from(custom_cert().contents()))
            .unwrap();
        assert_eq!(sorted_anchors(&roots), sorted_anchors(&expected));
    }

    #[test]
    fn postgres_trusts_a_self_signed_custom_cert() {
        let verification = ServerCertVerification::CustomCertificate(vec![custom_cert()]);
        let config = get_tls_client_config(&verification).unwrap();
        handshake(config, "localhost").unwrap();
    }

    #[test]
    fn postgres_checks_the_name_of_a_self_signed_custom_cert() {
        let verification = ServerCertVerification::CustomCertificate(vec![custom_cert()]);
        let config = get_tls_client_config(&verification).unwrap();
        handshake(config, "example.com").unwrap_err();
    }

    #[test]
    fn postgres_rejects_a_self_signed_cert_that_is_not_custom() {
        let config = get_tls_client_config(&ServerCertVerification::Default).unwrap();
        handshake(config, "localhost").unwrap_err();
    }

    #[test]
    fn postgres_accepts_any_cert_without_verification() {
        let config = get_tls_client_config(&ServerCertVerification::None).unwrap();
        handshake(config, "example.com").unwrap();
    }

    /// The rustls configuration of a MySQL connection.
    fn mysql_config(
        url_ssl_opts: Option<&SslOpts>,
        verification: &ServerCertVerification,
    ) -> ClientConfig {
        let ssl_opts = get_mysql_tls_config(url_ssl_opts, verification)
            .unwrap()
            .unwrap();
        ClientConfig::clone(ssl_opts.rustls_client_config().unwrap())
    }

    #[test]
    fn mysql_stays_plain_when_url_has_no_tls() {
        assert!(
            get_mysql_tls_config(None, &ServerCertVerification::Default)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn mysql_trusts_a_self_signed_custom_cert() {
        let verification = ServerCertVerification::CustomCertificate(vec![custom_cert()]);
        handshake(mysql_config(None, &verification), "localhost").unwrap();
    }

    #[test]
    fn mysql_checks_the_name_unless_the_url_turns_off_verify_identity() {
        let verification = ServerCertVerification::CustomCertificate(vec![custom_cert()]);
        handshake(mysql_config(None, &verification), "example.com").unwrap_err();

        let url_ssl_opts = SslOpts::default().with_danger_skip_domain_validation(true);
        handshake(
            mysql_config(Some(&url_ssl_opts), &verification),
            "example.com",
        )
        .unwrap();
    }

    #[test]
    fn mysql_rejects_a_self_signed_cert_that_is_not_custom() {
        let config = mysql_config(Some(&SslOpts::default()), &ServerCertVerification::Default);
        handshake(config, "localhost").unwrap_err();
    }

    #[test]
    fn mysql_accepts_any_cert_without_verification() {
        let config = mysql_config(None, &ServerCertVerification::None);
        handshake(config, "example.com").unwrap();

        let url_ssl_opts = SslOpts::default().with_danger_accept_invalid_certs(true);
        let config = mysql_config(Some(&url_ssl_opts), &ServerCertVerification::Default);
        handshake(config, "example.com").unwrap();
    }
}
