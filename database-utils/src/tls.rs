use mysql_async::SslOpts;
use native_tls::{Certificate, TlsConnector};
use pem::Pem;
use postgres_native_tls::set_postgresql_alpn;

use readyset_errors::ReadySetResult;

use crate::UpstreamConfig;
///
/// Specifies how to verify certs when establishing a TLS connection.
pub enum ServerCertVerification {
    /// Verify the server's cert like normal, using the system's root cert store.
    Default,
    /// Verify the server's cert by also using the specified root certs.
    CustomCertificate(Vec<Pem>),
    /// Do not verify the server's cert.
    None,
}

impl ServerCertVerification {
    pub async fn from(config: &UpstreamConfig) -> ReadySetResult<Self> {
        Ok(if config.disable_upstream_ssl_verification {
            Self::None
        } else if let Some(certs) = config.get_root_certs().await? {
            Self::CustomCertificate(certs)
        } else {
            Self::Default
        })
    }
}

/// Return a connector suitable for establishing a TLS connection to PostgreSQL. It requests the
/// `postgresql` ALPN protocol, which servers require for direct TLS negotiation.
pub fn get_tls_connector(
    verification: &ServerCertVerification,
) -> native_tls::Result<TlsConnector> {
    let mut builder = TlsConnector::builder();
    set_postgresql_alpn(&mut builder);

    match verification {
        ServerCertVerification::Default => {}
        ServerCertVerification::CustomCertificate(certs) => {
            for cert in certs {
                builder.add_root_certificate(Certificate::from_der(cert.contents())?);
            }
        }
        ServerCertVerification::None => {
            builder.danger_accept_invalid_certs(true);
        }
    };

    let connector = builder.build()?;
    Ok(connector)
}

/// Return MySQL options suitable for establishing a TLS connection.
pub fn get_mysql_tls_config(verification: &ServerCertVerification) -> Option<SslOpts> {
    match verification {
        ServerCertVerification::Default => None,
        ServerCertVerification::CustomCertificate(certs) => Some(
            SslOpts::default().with_root_certs(
                certs
                    .iter()
                    .map(pem::encode)
                    .map(String::into_bytes)
                    .map(Into::into)
                    .collect(),
            ),
        ),
        ServerCertVerification::None => {
            Some(SslOpts::default().with_danger_accept_invalid_certs(true))
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio_postgres::config::{SslMode, SslNegotiation};

    use super::*;
    use crate::DatabaseURL;

    #[tokio::test]
    async fn postgres_connector_requests_postgresql_alpn() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = tokio_postgres::Config::new();
        config
            .host("127.0.0.1")
            .port(listener.local_addr().unwrap().port())
            .ssl_mode(SslMode::Require)
            .ssl_negotiation(SslNegotiation::Direct);
        // The connection fails once the listener closes it.
        let client = tokio::spawn(async move {
            let _ = DatabaseURL::PostgreSQL(config)
                .connect(&ServerCertVerification::None)
                .await;
        });

        // Read the TLS record holding the ClientHello: a 5-byte header ending in its length.
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut header = [0; 5];
        socket.read_exact(&mut header).await.unwrap();
        let mut hello = vec![0; u16::from_be_bytes([header[3], header[4]]).into()];
        socket.read_exact(&mut hello).await.unwrap();
        drop(socket);
        client.await.unwrap();

        // ALPN protocol names are length-prefixed in the ClientHello.
        assert!(hello.windows(11).any(|w| w == b"\x0apostgresql"));
    }
}
