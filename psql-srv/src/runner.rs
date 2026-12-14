use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::{timeout_at, Instant};
use tokio_native_tls::TlsAcceptor;
use tracing::{debug, error, info, warn};

use database_utils::TlsMode;

use crate::channel::Channel;
use crate::error::Error;
use crate::message::FrontendMessage;
use crate::protocol::Protocol;
use crate::{PsqlBackend, ALPN_PROTOCOL};

/// The first byte of a TLS handshake record. A client using direct TLS negotiation sends one
/// first, where a startup message or SSLRequest would start with the high byte of its length.
const TLS_HANDSHAKE_RECORD: u8 = 0x16;

/// Whether the server can select an ALPN protocol, which direct TLS clients require. The macOS
/// TLS backend cannot.
const DIRECT_TLS_SUPPORTED: bool = !cfg!(target_vendor = "apple");

/// A helper struct that can be used to run a `Protocol` on a `Backend` and `Channel`.
pub struct Runner<B: PsqlBackend, C> {
    /// ReadySet `Backend` to handle routing queries to the upstream or Readyset
    backend: B,
    /// Read and write stream. Handles io, TLS and protocol decoding/encoding
    channel: Channel<C>,
    /// Handles Postgres protocol messages and maintains protocol state
    protocol: Protocol,
    /// Whether to log statements received from the client
    enable_statement_logging: bool,
}

/// Indicates whether the client is initiating a TLS connection, or the session has ended.
#[derive(Clone, Copy)]
enum MainLoopStatus {
    // The session has ended
    Terminate,
    // Restart the main loop after intiating a TLS connection
    RestartWithTls,
}

impl<B: PsqlBackend> Runner<B, tokio::net::TcpStream> {
    /// A simple run loop. For each `FrontendMessage` received on `channel`, use `protocol` to
    /// generate a response. Then send the response. If an error occurs, use `protocol` to generate
    /// an error response, then send the error response.
    pub async fn run(
        backend: B,
        byte_channel: tokio::net::TcpStream,
        enable_statement_logging: bool,
        tls_acceptor: Option<Arc<TlsAcceptor>>,
        tls_mode: TlsMode,
        connect_timeout: Duration,
    ) {
        let deadline = Instant::now() + connect_timeout;
        let peer = byte_channel.peer_addr().ok();
        // If the tls_acceptor is not set, force TlsMode to Disabled
        let tls_mode = if tls_acceptor.is_some() {
            tls_mode
        } else {
            TlsMode::Disabled
        };
        let protocol = Protocol::new(tls_mode);

        // A timeout or a closed socket here is handled by the main loop.
        let mut first_byte = [0; 1];
        let direct_tls = matches!(
            timeout_at(deadline, byte_channel.peek(&mut first_byte)).await,
            Ok(Ok(1..))
        ) && first_byte[0] == TLS_HANDSHAKE_RECORD;
        if direct_tls && (tls_mode == TlsMode::Disabled || !DIRECT_TLS_SUPPORTED) {
            warn!(
                ?peer,
                ?tls_mode,
                supported = DIRECT_TLS_SUPPORTED,
                "Rejecting direct TLS connection"
            );
            return;
        }

        let mut runner = Runner {
            backend,
            channel: Channel::new(byte_channel),
            protocol,
            enable_statement_logging,
        };

        // Connection has closed or is waiting for tls handshake
        let loop_status = if direct_tls {
            MainLoopStatus::RestartWithTls
        } else {
            runner.main_loop(deadline).await
        };

        if let (MainLoopStatus::RestartWithTls, Some(acceptor)) = (loop_status, &tls_acceptor) {
            let backend = runner.backend;
            let stream = runner.channel.into_inner();
            let mut protocol = runner.protocol;

            let Ok(stream) = timeout_at(deadline, acceptor.accept(stream)).await else {
                debug!("Client did not complete the TLS handshake in time");
                return;
            };

            match stream {
                Ok(stream) => {
                    debug!("Established TLS connection");
                    if direct_tls {
                        // As in PostgreSQL, a direct TLS client must negotiate our ALPN protocol.
                        match stream.get_ref().negotiated_alpn() {
                            Ok(Some(alpn)) if alpn == ALPN_PROTOCOL.as_bytes() => {}
                            alpn => {
                                warn!(?peer, ?alpn, "Rejecting direct TLS connection without ALPN");
                                return;
                            }
                        }
                    }
                    protocol.completed_ssl_handshake(
                        stream
                            .get_ref()
                            .tls_server_end_point()
                            .expect("Nothing we can do if getting the TLS server endpoint fails"),
                    );
                    let mut runner = Runner {
                        backend,
                        channel: Channel::new(stream),
                        protocol,
                        enable_statement_logging,
                    };
                    // Run loop again. Warn client if we get an unexpected RestartWithTls status.
                    if matches!(
                        runner.main_loop(deadline).await,
                        MainLoopStatus::RestartWithTls
                    ) {
                        let _ = runner
                            .handle_error(Error::UnexpectedMessage(
                                "Received second SSLRequest".to_string(),
                            ))
                            .await;
                    }
                }
                Err(error) => {
                    // The acceptor consumes the stream, so we can't respond with an error
                    error!(%error);
                }
            }
        } else if let (MainLoopStatus::RestartWithTls, None) = (loop_status, &tls_acceptor) {
            // Nothing to do, but warn client that ReadySet experienced an internal error.
            let _ = runner
                .handle_error(Error::InternalError(
                    "Attempted to complete TLS handshake with no TlsAcceptor".to_string(),
                ))
                .await;
        }
    }
}

impl<B: PsqlBackend, C: AsyncRead + AsyncWrite + Unpin> Runner<B, C> {
    async fn handle_request(&mut self, request: FrontendMessage) -> Result<(), Error> {
        if self.enable_statement_logging {
            match request {
                // The backend logs statements itself.
                FrontendMessage::Query { .. }
                | FrontendMessage::Parse { .. }
                | FrontendMessage::Bind { .. }
                | FrontendMessage::Execute { .. } => {}
                // Credentials: log only the message name.
                FrontendMessage::Authenticate { .. } | FrontendMessage::SaslResponse { .. } => {
                    info!(target: "client_statement", "conn={} {request}", self.backend.connection_id())
                }
                _ => {
                    info!(target: "client_statement", "conn={} {request:?}", self.backend.connection_id())
                }
            }
        }

        let requires_flush = request.requires_flush();
        let response = self
            .protocol
            .on_request(request, &mut self.backend, &mut self.channel)
            .await?;
        self.channel.send(response).await?;

        if requires_flush {
            self.channel.flush().await?;
        }

        Ok(())
    }

    async fn handle_error(&mut self, error: Error) -> Result<(), Error> {
        let in_transaction = self.backend.in_transaction();
        let response = self.protocol.on_error::<B>(error, in_transaction).await?;
        self.channel.send(response).await?;
        self.channel.flush().await?;
        Ok(())
    }

    /// Main loop for Protocol handling. When the client requests a TLS connection, we exit this
    /// loop so that we can construct a TLS capable `Channel` and restart. The connection is closed
    /// if the client has not authenticated by `deadline`.
    async fn main_loop(&mut self, deadline: Instant) -> MainLoopStatus {
        loop {
            let next = if self.protocol.is_authenticated() {
                self.channel.next().await
            } else {
                let Ok(next) = timeout_at(deadline, self.channel.next()).await else {
                    debug!("Client did not complete authentication in time");
                    return MainLoopStatus::Terminate;
                };
                next
            };
            let Some(message) = next else { break };
            let result = match message {
                // Terminate ends the session in every protocol state.
                Ok(FrontendMessage::Terminate) => break,
                Ok(msg) => self.handle_request(msg).await,
                Err(e) => Err(Error::from(e)),
            };

            if let Err(e) = result {
                let close = matches!(&e, Error::ConnectionClosed(_));
                self.handle_error(e)
                    .await
                    .unwrap_or_else(|e| eprintln!("{e}"));
                if close {
                    break;
                }
                continue;
            }

            if self.protocol.is_initiating_ssl_handshake() {
                return MainLoopStatus::RestartWithTls;
            }
        }
        MainLoopStatus::Terminate
    }
}
