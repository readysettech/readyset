use std::borrow::Borrow;
use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use database_utils::TlsMode;
use postgres::SimpleQueryMessage;
use postgres_protocol::Oid;
use postgres_types::{Kind, Type};
use readyset_adapter_types::{DeallocateId, PreparedStatementType};
use readyset_util::redacted::RedactedString;
use smallvec::smallvec;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_postgres::CommandCompleteContents;
use tracing::trace;

use crate::bytes::BytesStr;
use crate::channel::Channel;
use crate::codec::decoder;
use crate::error::Error;
use crate::message::BackendMessage::{self, *};
use crate::message::FrontendMessage::{self, *};
use crate::message::StatementName::{self, *};
use crate::message::TransferFormat::{self, *};
use crate::message::{
    CommandCompleteTag, DeallocationType, FieldDescription, SaslInitialResponse, TransactionState,
};
use crate::response::Response;
use crate::scram::{
    ClientChannelBindingSupport, ClientFinalMessage, ClientFirstMessage, ServerFirstMessage,
    SCRAM_SHA_256_AUTHENTICATION_METHOD, SCRAM_SHA_256_SSL_AUTHENTICATION_METHOD,
};
use crate::value::PsqlValue;
use crate::QueryResponse::*;
use crate::{Column, Credentials, PrepareResponse, PsqlBackend};

const TRANSFER_FORMAT_PLACEHOLDER: TransferFormat = TransferFormat::Text;
const TYPLEN_1: i16 = 1;
const TYPLEN_2: i16 = 2;
const TYPLEN_4: i16 = 4;
const TYPLEN_6: i16 = 6;
const TYPLEN_8: i16 = 8;
const TYPLEN_12: i16 = 12;
const TYPLEN_16: i16 = 16;
const TYPLEN_24: i16 = 24;
const TYPLEN_32: i16 = 32;
const TYPLEN_VARLENA: i16 = -1;
const TYPLEN_CSTRING: i16 = -2; // Null-terminated C string
const UNKNOWN_COLUMN: i16 = 0;
const UNKNOWN_TABLE: u32 = 0;

/// State machine for an ongoing SASL authentication flow
///
/// See [RFC5802](https://www.rfc-editor.org/rfc/rfc5802) for full documentation of the SCRAM
/// authentication protocol
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SaslState {
    /// The server has requested authentication from the client
    RequestedAuthentication { user: BytesStr },
    /// The client has sent its initial message, and the server has replied with a challenge
    ChallengeSent {
        user: BytesStr,
        salted_password: Vec<u8>,
        client_first_message_bare: String,
        server_first_message: String,
        channel_binding_used: bool,
    },
}

/// Enum representing the state machine of the request-response flow of a [`Protocol`]
///
/// The state transitions are:
///
/// * StartingUp -> SslHandshake
/// * SslHandshake -> StartingUp
/// * StartingUp -> Ready
/// * StartingUp -> AuthenticatingCleartext
/// * StartingUp -> AuthenticatingSasl
/// * AuthenticatingCleartext -> Ready
/// * AuthenticatingSasl -> AuthenticatingSasl
/// * AuthenticatingSasl -> Ready
/// * Ready -> Extended
/// * Extended -> Ready
/// * Extended -> Error
/// * Error -> Ready
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum State {
    /// The server is starting up
    StartingUp,

    /// The client is performing authentication using the cleartext password protocol
    AuthenticatingCleartext { user: BytesStr },

    /// The client is performing authentication using the SASL authentication protocol
    AuthenticatingSasl(SaslState),

    /// The server is ready to accept queries
    Ready,

    /// The client has requested SSL. If the client sends an SslRequest, it is done as the first
    /// message, and followed by a StartupMessage.
    SslHandshake,

    /// The server is currently processing an [extended query][0]
    ///
    /// [0]: https://www.postgresql.org/docs/13/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY
    Extended,

    /// The server has encountered an error while processing an [extended query][0], and should
    /// discard messages until the next [Sync request][1] from a client
    ///
    /// [0]: https://www.postgresql.org/docs/13/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY
    /// [1]: psql_srv::message::frontend::FrontendMessage::Sync
    Error,
}

/// A struct to maintain state for an implementation of the backend side of the PostgreSQL
/// frontend/backend protocol.
pub struct Protocol {
    /// The current state of the request-response flow
    state: State,

    /// A prepared statement allows a frontend to specify the general form of a SQL statement while
    /// leaving some values absent, but parameterized so that they can be provided later. This
    /// `HashMap` contains metadata about prepared statements that the frontend has requested,
    /// keyed by the prepared statement's name.
    prepared_statements: HashMap<String, PreparedStatementData>,

    /// A portal is a combination of a prepared statement and a list of values provided by the
    /// frontend for the prepared statement's parameters. This `HashMap` contains these parameter
    /// values as well as metadata about the portal, and is keyed by the portal's name.
    portals: HashMap<String, PortalData>,

    /// Stores a mapping of Oid -> type lengths, used for when ReadySet encounters an
    /// unsupported/custom type. On the first instance of such a type, the hashmap will be
    /// populated with the data from pg_catalog.pg_type.
    extended_types: HashMap<Oid, i16>,

    /// Whether to allow TLS connections.
    tls_mode: TlsMode,

    /// TLS server endpoint data for channel binding as specified by
    /// [RFC5929](https://www.rfc-editor.org/rfc/rfc5929)
    tls_server_end_point: Option<Vec<u8>>,

    /// Whether the client is connected using TLS
    is_tls: bool,

    /// The backend password for the current user
    backend_password: Option<RedactedString>,

    /// Whether the client has completed authentication
    authenticated: bool,
}

/// A prepared statement allows a frontend to specify the general form of a SQL statement while
/// leaving some values absent, but parameterized so that they can be provided later. This struct
/// contains metadata about a prepared statement that the frontend has requested.
#[derive(Debug, PartialEq)]
struct PreparedStatementData {
    prepared_statement_id: u32,
    param_schema: Vec<Type>,
    row_schema: Vec<Column>,
}

/// A portal is a combination of a prepared statement and a list of values provided by the frontend
/// for the prepared statement's parameters. This struct contains these parameter values as well as
/// metadata about the portal.
#[derive(Debug, PartialEq)]
struct PortalData {
    prepared_statement_id: u32,
    prepared_statement_name: String,
    params: Vec<PsqlValue>,
    result_transfer_formats: Arc<Vec<TransferFormat>>,
}

/// An implementation of the backend side of the PostgreSQL frontend/backend protocol. See
/// `on_request` for the primary entry point.
impl Protocol {
    pub fn new(tls_mode: TlsMode) -> Protocol {
        Protocol {
            state: State::StartingUp,
            prepared_statements: HashMap::new(),
            portals: HashMap::new(),
            extended_types: HashMap::new(),
            tls_mode,
            tls_server_end_point: None,
            is_tls: false,
            backend_password: None,
            authenticated: false,
        }
    }

    /// Whether the client has completed authentication and reached the normal message flow.
    pub fn is_authenticated(&self) -> bool {
        self.authenticated
    }

    fn finish_authentication(&mut self) {
        self.state = State::Ready;
        self.authenticated = true;
    }

    #[inline]
    fn get_ready_message(version: String) -> smallvec::SmallVec<[BackendMessage; 2]> {
        smallvec![
            AuthenticationOk,
            BackendMessage::ParameterStatus {
                parameter_name: "client_encoding".to_owned(),
                parameter_value: "UTF8".to_owned(),
            },
            BackendMessage::ParameterStatus {
                parameter_name: "DateStyle".to_owned(),
                parameter_value: "ISO".to_owned(),
            },
            BackendMessage::ParameterStatus {
                parameter_name: "TimeZone".to_owned(),
                parameter_value: "UTC".to_owned(),
            },
            BackendMessage::ParameterStatus {
                parameter_name: "standard_conforming_strings".to_owned(),
                parameter_value: "on".to_owned(),
            },
            BackendMessage::ParameterStatus {
                parameter_name: "integer_datetimes".to_owned(),
                parameter_value: "on".to_owned(),
            },
            BackendMessage::ParameterStatus {
                parameter_name: "server_version".to_owned(),
                parameter_value: version,
            },
            BackendMessage::ready_for_query(TransactionState::NotInTransaction),
        ]
    }

    /// The core implementation of the backend side of the PostgreSQL frontend/backend protocol.
    /// This implementation processes a message received from the frontend, forwards suitable
    /// requests to a `Backend`, and returns appropriate responses as a `Result`.
    ///
    /// * `message` - The message that has been received from the frontend.
    /// * `backend` - A `Backend` that handles the SQL statements supplied by the frontend. The
    ///   `Protocol`'s job is to extract SQL statements from frontend messages, supply these SQL
    ///   statements to the backend, and forward the backend's responses back to the frontend using
    ///   appropriate messages.
    /// * `channel` - A `Channel` representing a connection to the frontend. The channel is not read
    ///   from or written to within this function, but `channel` is provided so that its codec state
    ///   can be updated when the protocol state changes. (The codec state must be synchronized with
    ///   the frontend/backend protocol state in order to parse some types of frontend messages.)
    /// * returns - A `Response` representing a sequence of `BackendMessage`s to return to the
    ///   frontend, otherwise an `Error` if a failure occurs.
    pub async fn on_request<B: PsqlBackend, C: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        message: FrontendMessage,
        backend: &mut B,
        channel: &mut Channel<C>,
    ) -> Result<Response<B::Resultset>, Error> {
        trace!(?message, "protocol on_request");
        match self.state {
            State::StartingUp => match message {
                SSLRequest => Ok(Response::Message(self.on_ssl_request())),
                StartupMessage {
                    database,
                    user,
                    application_name,
                    ..
                } => {
                    if let Some(app) = application_name.as_ref() {
                        backend.on_application_name(app.borrow());
                    }
                    self.on_startup_message(backend, database, user, channel)
                        .await
                }
                m => {
                    println!("FAILED TO HANDLE MESSAGE: {m:?}");
                    Err(Error::UnsupportedMessage(m))
                }
            },
            State::AuthenticatingCleartext { ref user } => match message {
                Authenticate { mut body } => {
                    self.on_authenticate_cleartext(backend, user.clone(), &mut body)
                        .await
                }
                m => Err(Error::UnsupportedMessage(m)),
            },
            State::AuthenticatingSasl(SaslState::RequestedAuthentication { ref user }) => {
                let Authenticate { body } = message else {
                    return Err(Error::UnsupportedMessage(message));
                };
                self.on_sasl_requested_auth(backend, user.clone(), body)
                    .await
            }
            State::AuthenticatingSasl(SaslState::ChallengeSent {
                ref user,
                ref salted_password,
                ref client_first_message_bare,
                ref server_first_message,
                channel_binding_used,
            }) => {
                let Authenticate { body } = message else {
                    return Err(Error::UnsupportedMessage(message));
                };
                let user = user.clone();
                let salted_password = salted_password.clone();
                let client_first_message_bare = client_first_message_bare.clone();
                let server_first_message = server_first_message.clone();
                self.on_sasl_challenge_sent(
                    backend,
                    user,
                    &salted_password,
                    &client_first_message_bare,
                    &server_first_message,
                    channel_binding_used,
                    body,
                )
                .await
            }

            State::Error => match message {
                Sync => {
                    self.state = State::Ready;
                    Ok(Response::Message(BackendMessage::ready_for_query(
                        self.transaction_state(backend),
                    )))
                }
                _ => Ok(Response::Empty),
            },

            _ => match message {
                Bind {
                    prepared_statement_name,
                    portal_name,
                    params,
                    result_transfer_formats,
                } => {
                    self.on_bind::<B>(
                        &prepared_statement_name,
                        &portal_name,
                        params,
                        result_transfer_formats,
                    )
                    .await
                }
                Close { name } => self.on_close(backend, name, channel).await,
                Describe { name } => self.on_describe(backend, name).await,
                Execute { portal_name, .. } => {
                    self.on_execute(backend, portal_name.borrow() as &str).await
                }
                Query { query } => self.on_query(backend, query.borrow(), channel).await,
                Parse {
                    prepared_statement_name,
                    query,
                    parameter_data_types,
                } => {
                    self.on_parse(
                        backend,
                        prepared_statement_name.borrow() as &str,
                        query.borrow(),
                        parameter_data_types,
                        channel,
                    )
                    .await
                }

                // A request to synchronize state. Generally sent by the frontend after a query
                // sequence, or after an error has occurred.
                Sync => {
                    self.state = State::Ready;
                    Ok(Response::Message(BackendMessage::ready_for_query(
                        self.transaction_state(backend),
                    )))
                }

                Flush => Ok(Response::Empty),

                Terminate => Err(Error::InternalError("unexpected Terminate".into())),

                m => Err(Error::UnsupportedMessage(m)),
            },
        }
    }

    // A request for an SSL connection. This will come before a StartupMessage.
    #[inline]
    fn on_ssl_request(&mut self) -> BackendMessage {
        if self.tls_mode != TlsMode::Disabled {
            self.state = State::SslHandshake;
            BackendMessage::ssl_response_willing()
        } else {
            BackendMessage::ssl_response_unwilling()
        }
    }

    // A request to start up a connection, with some metadata provided.
    #[inline]
    async fn on_startup_message<B: PsqlBackend, C: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        backend: &mut B,
        database: Option<BytesStr>,
        user: Option<BytesStr>,
        channel: &mut Channel<C>,
    ) -> Result<Response<B::Resultset>, Error> {
        if self.tls_mode == TlsMode::Required && !self.is_tls {
            return Err(Error::InvalidAuthorizationSpecification(
                "Clients are only allowed to connect using TLS connections".to_string(),
            ));
        }

        // As in PostgreSQL, the database defaults to the user name.
        let database = database
            .or_else(|| user.clone())
            .ok_or(Error::NoUserSpecified)?;
        let response = match backend.on_init(database.borrow()).await? {
            crate::CredentialsNeeded::None => {
                // Establish the session even with authentication disabled, so
                // the per-connection context (RLS startup user, etc.) is set up
                // with the startup user, matching the authenticated path.
                if let Some(user) = user.as_ref() {
                    backend.set_auth_info(user, None).await?;
                }
                self.finish_authentication();
                Self::get_ready_message(backend.version())
            }
            crate::CredentialsNeeded::Cleartext => {
                self.state = State::AuthenticatingCleartext {
                    user: user.ok_or(Error::NoUserSpecified)?,
                };
                smallvec![AuthenticationCleartextPassword]
            }
            crate::CredentialsNeeded::ScramSha256 => {
                self.state = State::AuthenticatingSasl(SaslState::RequestedAuthentication {
                    user: user.ok_or(Error::NoUserSpecified)?,
                });
                smallvec![AuthenticationSasl {
                    allow_channel_binding: self.channel_binding_available()
                }]
            }
        };

        channel.set_start_up_complete();
        Ok(Response::Messages(response))
    }

    #[inline]
    async fn on_authenticate_cleartext<B: PsqlBackend>(
        &mut self,
        backend: &mut B,
        user: BytesStr,
        body: &mut Bytes,
    ) -> Result<Response<B::Resultset>, Error> {
        let password = decoder::decode_password_message_body(body)?;
        backend
            .credentials_for_user(&user)
            .filter(|c| match c {
                Credentials::Any => true,
                Credentials::CleartextPassword(expected_password) => {
                    &password == expected_password.as_str()
                }
            })
            .ok_or_else(|| Error::AuthenticationFailure {
                username: user.to_string(),
            })?;

        self.finish_authentication();

        // Set it here in case the backend gets closed and reconnect
        self.backend_password = Some(RedactedString::from(password.to_string()));
        backend
            .set_auth_info(&user, Some(RedactedString::from(password.to_string())))
            .await?;
        Ok(Response::Messages(Self::get_ready_message(
            backend.version(),
        )))
    }

    #[inline]
    async fn on_sasl_requested_auth<B: PsqlBackend>(
        &mut self,
        backend: &mut B,
        user: BytesStr,
        mut body: Bytes,
    ) -> Result<Response<B::Resultset>, Error> {
        let password = match backend.credentials_for_user(&user) {
            None => {
                return Err(Error::AuthenticationFailure {
                    username: user.to_string(),
                })
            }
            Some(Credentials::Any) => {
                self.finish_authentication();
                self.backend_password = None;
                return Ok(Response::Messages(Self::get_ready_message(
                    backend.version(),
                )));
            }
            Some(Credentials::CleartextPassword(pw)) => {
                self.backend_password = Some(RedactedString::from(pw.to_string()));
                pw
            }
        };

        let SaslInitialResponse {
            authentication_mechanism,
            scram_data,
        } = decoder::decode_sasl_initial_response_body(&mut body)?;
        let client_first_message = ClientFirstMessage::parse(&scram_data)?;

        // > If the flag is set to "y" and the server supports channel binding, the server
        // > MUST fail authentication.  This is because if the client sets the channel
        // > binding flag to "y", then the client must have believed that the server did not
        // > support channel binding -- if the server did in fact support channel binding,
        // > then this is an indication that there has been a downgrade attack (e.g., an
        // > attacker changed the server's mechanism list to exclude the -PLUS suffixed
        // > SCRAM mechanism name(s)).
        if self.channel_binding_available()
            && client_first_message
                .channel_binding_support()
                .is_supported_but_not_used()
        {
            return Err(Error::Unknown(
                "SCRAM supported but not used by client".into(),
            ));
        }

        if ![
            SCRAM_SHA_256_AUTHENTICATION_METHOD,
            SCRAM_SHA_256_SSL_AUTHENTICATION_METHOD,
        ]
        .contains(&authentication_mechanism.as_str())
        {
            return Err(Error::Unsupported(format!(
                "Authentication mechanism \"{authentication_mechanism}\""
            )));
        }

        // > If the channel binding flag was "p" and the server does not support the indicated
        // > channel binding type, then the server MUST fail authentication.
        if let ClientChannelBindingSupport::Required(channel_binding_type) =
            client_first_message.channel_binding_support()
        {
            if channel_binding_type != "tls-server-end-point" {
                return Err(Error::Unsupported(
                    "channel binding type other than tls-server-end-point".into(),
                ));
            }
            if !self.channel_binding_available() {
                return Err(Error::Unsupported(
                    "channel binding on this connection".into(),
                ));
            }
        }

        let client_first_message_bare = client_first_message.bare().to_owned();
        let channel_binding_used = client_first_message.channel_binding_support().is_required();

        let server_first_message =
            ServerFirstMessage::new(client_first_message, password.as_bytes())?;
        let sasl_data = server_first_message.to_string();

        self.state = State::AuthenticatingSasl(SaslState::ChallengeSent {
            user: user.clone(),
            salted_password: server_first_message.salted_password().to_owned(),
            client_first_message_bare,
            server_first_message: sasl_data.clone(),
            channel_binding_used,
        });

        Ok(Response::Message(
            BackendMessage::AuthenticationSaslContinue {
                sasl_data: sasl_data.into(),
            },
        ))
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    async fn on_sasl_challenge_sent<B: PsqlBackend>(
        &mut self,
        backend: &mut B,
        user: BytesStr,
        salted_password: &[u8],
        client_first_message_bare: &str,
        server_first_message: &str,
        channel_binding_used: bool,
        body: Bytes,
    ) -> Result<Response<B::Resultset>, Error> {
        let client_final_message = ClientFinalMessage::parse(&body)?;
        if let Some(server_final_message) = client_final_message.verify(
            salted_password,
            client_first_message_bare,
            server_first_message,
            channel_binding_used
                .then_some(self.tls_server_end_point.as_deref())
                .flatten(),
        )? {
            self.finish_authentication();
            let mut messages = vec![BackendMessage::AuthenticationSaslFinal {
                sasl_data: server_final_message.to_string().into(),
            }];
            messages.extend(Self::get_ready_message(backend.version()));
            backend
                .set_auth_info(&user, self.backend_password.clone())
                .await?;
            Ok(Response::Messages(messages.into()))
        } else {
            Err(Error::AuthenticationFailure {
                username: user.to_string(),
            })
        }
    }

    #[inline]
    async fn on_deallocate<B: PsqlBackend, C: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        backend: &mut B,
        channel: &mut Channel<C>,
        statement_id: DeallocateId,
    ) -> Result<CommandCompleteTag, Error> {
        if statement_id == DeallocateId::All {
            backend.on_close(statement_id.clone()).await?;
            channel.clear_all_statement_param_types();

            self.prepared_statements.clear();
            return Ok(CommandCompleteTag::Deallocate(DeallocationType::All));
        }

        let name = statement_id.to_string();
        if let Some(id) = self
            .prepared_statements
            .get(&name)
            .map(|d| d.prepared_statement_id)
        {
            backend.on_close(DeallocateId::Numeric(id)).await?;
            channel.clear_statement_param_types(&name);
            self.prepared_statements.remove(&name);
            // TODO Remove all portals referencing this prepared
            // statement.
        } else {
            // we don't know anything about this statement id, so just
            // pass it through to the upstream.
            backend.on_close(statement_id).await?;
        }

        Ok(CommandCompleteTag::Deallocate(DeallocationType::Single))
    }

    #[inline]
    // A request to directly execute a complete SQL statement, without creating a
    // prepared statement.
    async fn on_query<B: PsqlBackend, C: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        backend: &mut B,
        query: &str,
        channel: &mut Channel<C>,
    ) -> Result<Response<B::Resultset>, Error> {
        let response = backend.on_query(query).await?;
        if let Select { schema, resultset } = response {
            let mut field_descriptions = Vec::with_capacity(schema.len());
            for i in &*schema {
                field_descriptions.push(
                    make_field_description(i, Text, backend, &mut self.extended_types).await?,
                );
            }

            Ok(Response::Stream {
                header: Some(RowDescription { field_descriptions }),
                resultset,
                result_transfer_formats: None,
                trailer: Some(BackendMessage::ready_for_query(
                    self.transaction_state(backend),
                )),
            })
        } else if let Stream { resultset } = response {
            trace!("protocol response stream");
            Ok(Response::Stream {
                header: None,
                resultset,
                result_transfer_formats: None,
                trailer: Some(BackendMessage::ready_for_query(
                    self.transaction_state(backend),
                )),
            })
        } else if let SimpleQuery(resp) = response {
            let mut messages = smallvec![];
            let mut processing_select = false;
            for msg in resp {
                trace!(?msg, "building simplequery resp");
                match msg {
                    SimpleQueryMessage::Row(row) => {
                        if !processing_select {
                            // Create a message for the RowDescription. We use the
                            // PassThrough version since this message comes directly
                            // from tokio-postgres.
                            messages.push(BackendMessage::PassThroughRowDescription(
                                row.fields().to_vec(),
                            ));
                            processing_select = true;
                        }
                        // Create a message for each row
                        messages.push(BackendMessage::PassThroughSimpleRow(row))
                    }
                    SimpleQueryMessage::CommandComplete(CommandCompleteContents {
                        fields,
                        tag,
                        ..
                    }) => {
                        if let Some(f) = fields {
                            messages.push(BackendMessage::PassThroughRowDescription(f.to_vec()));
                        }
                        messages.push(BackendMessage::PassThroughCommandComplete(tag));
                        processing_select = false;
                    }
                    _ => {
                        return Err(Error::InternalError(
                            "Unexpected SimpleQuery message variant".to_string(),
                        ));
                    }
                }
            }
            messages.push(BackendMessage::ready_for_query(
                self.transaction_state(backend),
            ));
            Ok(Response::Messages(messages))
        } else {
            let command_complete = match response {
                Insert(n) => BackendMessage::CommandComplete {
                    tag: CommandCompleteTag::Insert(n),
                },
                Update(n) => BackendMessage::CommandComplete {
                    tag: CommandCompleteTag::Update(n),
                },
                Delete(n) => BackendMessage::CommandComplete {
                    tag: CommandCompleteTag::Delete(n),
                },
                Command(tag) => BackendMessage::PassThroughCommandComplete(tag.into()),
                Deallocate(statement_id) => BackendMessage::CommandComplete {
                    tag: self.on_deallocate(backend, channel, statement_id).await?,
                },
                // We have already handled these cases above, so they are unexpected
                #[allow(clippy::unreachable)]
                Select { .. } => {
                    return Err(Error::InternalError("Unexpected Select".to_string()));
                }
                SimpleQuery(_) => {
                    return Err(Error::InternalError("Unexpected SimpleQuery".to_string()));
                }
                Stream { .. } => {
                    return Err(Error::InternalError("Unexpected Stream".to_string()));
                }
            };
            Ok(Response::Messages(smallvec![
                command_complete,
                BackendMessage::ready_for_query(self.transaction_state(backend)),
            ]))
        }
    }

    // A request to create a prepared statement.
    #[inline]
    async fn on_parse<B: PsqlBackend, C: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        backend: &mut B,
        prepared_statement_name: &str,
        query: &str,
        parameter_data_types: Vec<Type>,
        channel: &mut Channel<C>,
    ) -> Result<Response<B::Resultset>, Error> {
        self.state = State::Extended;

        let statement_type = if prepared_statement_name.is_empty() {
            PreparedStatementType::Unnamed
        } else {
            PreparedStatementType::Named
        };

        let PrepareResponse {
            prepared_statement_id,
            param_schema,
            row_schema,
        } = backend
            .on_prepare(query, &parameter_data_types, statement_type)
            .await?;
        channel.set_statement_param_types(prepared_statement_name as &str, param_schema.clone());
        self.prepared_statements.insert(
            prepared_statement_name.to_string(),
            PreparedStatementData {
                prepared_statement_id,
                param_schema,
                row_schema,
            },
        );
        Ok(Response::Message(ParseComplete))
    }

    // A request to bind parameters to a prepared statement, creating a portal.
    #[inline]
    async fn on_bind<B: PsqlBackend>(
        &mut self,
        prepared_statement_name: &str,
        portal_name: &str,
        params: Vec<PsqlValue>,
        result_transfer_formats: Vec<TransferFormat>,
    ) -> Result<Response<B::Resultset>, Error> {
        let PreparedStatementData {
            prepared_statement_id,
            row_schema,
            ..
        } = self
            .prepared_statements
            .get(prepared_statement_name)
            .ok_or_else(|| Error::MissingPreparedStatement(prepared_statement_name.to_string()))?;
        let n_cols = row_schema.len();
        let result_transfer_formats = match result_transfer_formats[..] {
            // If no format codes are provided, use the default format (`Text`).
            [] => vec![Text; n_cols],
            // If only one format code is provided, apply it to all columns.
            [f] => vec![f; n_cols],
            // Otherwise use the format codes that have been provided, as is.
            _ => {
                if result_transfer_formats.len() == n_cols {
                    result_transfer_formats
                } else {
                    return Err(Error::IncorrectFormatCount(n_cols));
                }
            }
        };
        self.portals.insert(
            portal_name.to_string(),
            PortalData {
                prepared_statement_id: *prepared_statement_id,
                prepared_statement_name: prepared_statement_name.to_string(),
                params,
                result_transfer_formats: Arc::new(result_transfer_formats),
            },
        );
        Ok(Response::Message(BindComplete))
    }

    // A request to describe either a prepared statement or a portal.
    #[inline]
    async fn on_describe<B: PsqlBackend>(
        &mut self,
        backend: &mut B,
        name: StatementName,
    ) -> Result<Response<B::Resultset>, Error> {
        match name {
            Portal(name) => {
                let Protocol {
                    portals,
                    extended_types,
                    ..
                } = self;
                let PortalData {
                    prepared_statement_name,
                    result_transfer_formats,
                    ..
                } = portals
                    .get(name.borrow() as &str)
                    .ok_or_else(|| Error::MissingPortal(name.to_string()))?;
                let PreparedStatementData { row_schema, .. } = self
                    .prepared_statements
                    .get(prepared_statement_name)
                    .ok_or_else(|| {
                        Error::InternalError("missing prepared statement".to_string())
                    })?;
                debug_assert_eq!(row_schema.len(), result_transfer_formats.len());

                // row_schema defines the types of columns to be returned. if there's
                // no columns to be returned, then there's no rows returned and thus
                // `NoData`
                if row_schema.is_empty() {
                    Ok(Response::Message(NoData))
                } else {
                    let mut field_descriptions = Vec::with_capacity(row_schema.len());
                    for (i, f) in row_schema.iter().zip(result_transfer_formats.iter()) {
                        field_descriptions
                            .push(make_field_description(i, *f, backend, extended_types).await?);
                    }
                    Ok(Response::Message(RowDescription { field_descriptions }))
                }
            }
            PreparedStatement(name) => {
                let Protocol {
                    prepared_statements,
                    extended_types,
                    ..
                } = self;
                let PreparedStatementData {
                    param_schema,
                    row_schema,
                    ..
                } = prepared_statements
                    .get(name.borrow() as &str)
                    .ok_or_else(|| Error::MissingPreparedStatement(name.to_string()))?;

                // row_schema defines the types of columns to be returned. if there's
                // no columns to be returned, then there's no rows returned and thus
                // `NoData`
                let data_descriptor = if row_schema.is_empty() {
                    NoData
                } else {
                    let mut field_descriptions = Vec::with_capacity(row_schema.len());
                    for i in row_schema {
                        field_descriptions.push(
                            make_field_description(
                                i,
                                TRANSFER_FORMAT_PLACEHOLDER,
                                backend,
                                extended_types,
                            )
                            .await?,
                        );
                    }
                    RowDescription { field_descriptions }
                };

                Ok(Response::Messages(smallvec![
                    ParameterDescription {
                        parameter_data_types: param_schema.clone(),
                    },
                    data_descriptor,
                ]))
            }
        }
    }

    // A request to execute a portal (a combination of a prepared statement with
    // parameter values).
    #[inline]
    async fn on_execute<B: PsqlBackend>(
        &mut self,
        backend: &mut B,
        portal_name: &str,
    ) -> Result<Response<B::Resultset>, Error> {
        self.state = State::Extended;
        let PortalData {
            prepared_statement_id,
            params,
            result_transfer_formats,
            ..
        } = self
            .portals
            .get(portal_name as &str)
            .ok_or_else(|| Error::MissingPreparedStatement(portal_name.to_string()))?;
        let response = backend
            .on_execute(*prepared_statement_id, params, result_transfer_formats)
            .await?;
        if let Select { resultset, .. } = response {
            Ok(Response::Stream {
                header: None,
                resultset,
                result_transfer_formats: Some(result_transfer_formats.clone()),
                trailer: None,
            })
        } else {
            let command_complete = match response {
                Insert(n) => BackendMessage::CommandComplete {
                    tag: CommandCompleteTag::Insert(n),
                },
                Update(n) => BackendMessage::CommandComplete {
                    tag: CommandCompleteTag::Update(n),
                },
                Delete(n) => BackendMessage::CommandComplete {
                    tag: CommandCompleteTag::Delete(n),
                },
                Command(tag) => BackendMessage::PassThroughCommandComplete(tag.into()),
                #[allow(clippy::unreachable)]
                Select { .. } => {
                    return Err(Error::InternalError(
                        "Received Select response for Execute".to_string(),
                    ));
                }
                SimpleQuery(_) => {
                    return Err(Error::InternalError(
                        "Received SimpleQuery response for Execute".to_string(),
                    ));
                }
                Deallocate(..) => {
                    return Err(Error::InternalError(
                        "Received Deallocate command for Execute".to_string(),
                    ));
                }
                Stream { .. } => {
                    return Err(Error::InternalError(
                        "Received Stream response for Execute".to_string(),
                    ));
                }
            };
            Ok(Response::Message(command_complete))
        }
    }

    // A request to close (deallocate) either a prepared statement or a portal.
    #[inline]
    async fn on_close<B: PsqlBackend, C: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        backend: &mut B,
        name: StatementName,
        channel: &mut Channel<C>,
    ) -> Result<Response<B::Resultset>, Error> {
        match name {
            Portal(name) => {
                self.portals.remove(name.borrow() as &str);
            }

            PreparedStatement(name) => {
                if let Some(id) = self
                    .prepared_statements
                    .get(name.borrow() as &str)
                    .map(|d| d.prepared_statement_id)
                {
                    backend.on_close(DeallocateId::Numeric(id)).await?;
                    channel.clear_statement_param_types(name.borrow() as &str);
                    self.prepared_statements.remove(name.borrow() as &str);
                    // TODO Remove all portals referencing this prepared statement.
                } else {
                    // we don't know anything about this statement id, so just
                    // pass it through to the upstream. This is an unlikely path:
                    // receiving a command message for a statement we did not prepare.
                    // The only way it could happen is if the client issued a `PREPARE`
                    // SQL statement, and then "deallocated" via a Close message.
                    // :shrug:
                    backend
                        .on_close(DeallocateId::from(name.to_string()))
                        .await?;
                }
            }
        };
        Ok(Response::Message(CloseComplete))
    }

    /// An error handler producing an `ErrorResponse` message.
    ///
    /// * `error` - an `Error` that has occurred while communicating with the frontend or handling
    ///   one of the frontend's requests.
    /// * `in_transaction` - if the operation is within an open transaction.
    /// * returns - A `Response` containing an `ErrorResponse` message to send to the frontend.
    pub async fn on_error<B: PsqlBackend>(
        &mut self,
        error: Error,
        in_transaction: bool,
    ) -> Result<Response<B::Resultset>, Error> {
        match self.state {
            State::StartingUp | State::Extended => {
                self.state = State::Error;
                Ok(Response::Message(error.into()))
            }
            _ => {
                // A connection-closing error ends the session: skip the ReadyForQuery so the
                // client notices the disconnect on this statement instead of the next one.
                if matches!(error, Error::ConnectionClosed(_)) {
                    return Ok(Response::Message(error.into()));
                }

                let status = if in_transaction {
                    TransactionState::InTransactionError
                } else {
                    TransactionState::NotInTransaction
                };

                Ok(Response::Messages(smallvec![
                    error.into(),
                    BackendMessage::ready_for_query(status),
                ]))
            }
        }
    }

    /// Whether the `Protocol` has agreed to initate a TLS handshake, and is waiting for the
    /// handshake to complete.
    pub fn is_initiating_ssl_handshake(&self) -> bool {
        self.state == State::SslHandshake
    }

    /// Whether the connection supports SCRAM channel binding, which needs TLS and the
    /// tls-server-end-point data of the server's certificate.
    fn channel_binding_available(&self) -> bool {
        self.is_tls && self.tls_server_end_point.is_some()
    }

    /// Informs the `Protocol` that we have initiated a TLS connection with the client, storing the
    /// TLS server endpoint for optional use in channel binding later.
    pub fn completed_ssl_handshake(&mut self, server_end_point: Option<Vec<u8>>) {
        self.state = State::StartingUp;
        self.tls_server_end_point = server_end_point;
        self.is_tls = true;
    }

    fn transaction_state<B: PsqlBackend>(&self, backend: &B) -> TransactionState {
        if backend.in_transaction() {
            TransactionState::InTransactionOk
        } else {
            TransactionState::NotInTransaction
        }
    }
}

async fn make_field_description<B: PsqlBackend>(
    col: &Column,
    transfer_format: TransferFormat,
    backend: &mut B,
    extended_types: &mut HashMap<Oid, i16>,
) -> Result<FieldDescription, Error> {
    let data_type_size = data_type_size(col, backend, extended_types).await?;

    let field_name = match col {
        Column::Column { name, .. } => name.clone(),
        Column::OwnedField(o) => o.name().into(),
    };

    let table_id = match col {
        Column::Column { table_oid, .. } => table_oid.unwrap_or(UNKNOWN_TABLE),
        Column::OwnedField(o) => o.table_oid(),
    };

    let col_id = match col {
        Column::Column { attnum, .. } => attnum.unwrap_or(UNKNOWN_COLUMN),
        Column::OwnedField(o) => o.column_id(),
    };
    let data_type = match col {
        Column::Column { col_type, .. } => Some(col_type.clone()),
        Column::OwnedField(o) => Type::from_oid(o.type_oid()),
    }
    .ok_or_else(|| Error::InternalError("unrecognized type".to_string()))?;

    let type_modifier = match col {
        Column::Column { type_modifier, .. } => *type_modifier,
        Column::OwnedField(o) => o.type_modifier(),
    };

    Ok(FieldDescription {
        field_name,
        table_id,
        col_id,
        data_type,
        data_type_size,
        type_modifier,
        transfer_format,
    })
}

async fn data_type_size<B: PsqlBackend>(
    col: &Column,
    backend: &mut B,
    extended_types: &mut HashMap<Oid, i16>,
) -> Result<i16, Error> {
    Ok(match col {
        Column::OwnedField(o) => o.type_size(),
        Column::Column { col_type, .. } => match col_type.kind() {
            Kind::Array(_) => TYPLEN_VARLENA,
            // Postgres stores an enum value as a 4-byte OID.
            Kind::Enum(_) => TYPLEN_4,
            // An anonymous `record` is built with `Kind::Composite`, so it never compares equal to
            // the built-in `Type::RECORD` below; matching on the kind keeps it off the
            // extended-type lookup, which queries `pg_catalog.pg_type` upstream.
            Kind::Composite(_) => TYPLEN_VARLENA,
            _ => match *col_type {
                Type::BOOL => TYPLEN_1,
                Type::BYTEA => TYPLEN_VARLENA,
                Type::CHAR => TYPLEN_1,
                Type::NAME => TYPLEN_VARLENA,
                Type::INT8 => TYPLEN_8,
                Type::INT2 => TYPLEN_2,
                Type::INT2_VECTOR => TYPLEN_VARLENA,
                Type::INT4 => TYPLEN_4,
                Type::REGPROC => TYPLEN_4,
                Type::TEXT => TYPLEN_VARLENA,
                Type::OID => TYPLEN_4,
                Type::TID => TYPLEN_6,
                Type::XID => TYPLEN_4,
                Type::CID => TYPLEN_4,
                Type::OID_VECTOR => TYPLEN_VARLENA,
                Type::PG_DDL_COMMAND => TYPLEN_8,
                Type::JSON => TYPLEN_VARLENA,
                Type::XML => TYPLEN_VARLENA,
                Type::PG_NODE_TREE => TYPLEN_VARLENA,
                Type::TABLE_AM_HANDLER => TYPLEN_4,
                Type::INDEX_AM_HANDLER => TYPLEN_4,
                Type::POINT => TYPLEN_16,
                Type::LSEG => TYPLEN_32,
                Type::PATH => TYPLEN_VARLENA,
                Type::BOX => TYPLEN_32,
                Type::POLYGON => TYPLEN_VARLENA,
                Type::LINE => TYPLEN_24,
                Type::FLOAT4 => TYPLEN_4,
                Type::FLOAT8 => TYPLEN_8,
                Type::UNKNOWN => TYPLEN_CSTRING,
                Type::CIRCLE => TYPLEN_24,
                Type::MACADDR8 => TYPLEN_8,
                Type::MONEY => TYPLEN_8,
                Type::MACADDR => TYPLEN_6,
                Type::INET => TYPLEN_VARLENA,
                Type::CIDR => TYPLEN_VARLENA,
                Type::ACLITEM => TYPLEN_12,
                Type::BPCHAR => TYPLEN_VARLENA,
                Type::VARCHAR => TYPLEN_VARLENA,
                Type::DATE => TYPLEN_4,
                Type::TIME => TYPLEN_8,
                Type::TIMESTAMP => TYPLEN_8,
                Type::TIMESTAMPTZ => TYPLEN_8,
                Type::INTERVAL => TYPLEN_16,
                Type::TIMETZ => TYPLEN_12,
                Type::BIT => TYPLEN_VARLENA,
                Type::VARBIT => TYPLEN_VARLENA,
                Type::NUMERIC => TYPLEN_VARLENA,
                Type::REFCURSOR => TYPLEN_VARLENA,
                Type::REGPROCEDURE => TYPLEN_4,
                Type::REGOPER => TYPLEN_4,
                Type::REGOPERATOR => TYPLEN_4,
                Type::REGCLASS => TYPLEN_4,
                Type::REGTYPE => TYPLEN_4,
                Type::RECORD => TYPLEN_VARLENA,
                Type::CSTRING => TYPLEN_CSTRING,
                Type::ANY => TYPLEN_4,
                Type::VOID => TYPLEN_4,
                Type::TRIGGER => TYPLEN_4,
                Type::LANGUAGE_HANDLER => TYPLEN_4,
                Type::INTERNAL => TYPLEN_8,
                Type::ANYELEMENT => TYPLEN_4,
                Type::UUID => TYPLEN_16,
                Type::TXID_SNAPSHOT => TYPLEN_VARLENA,
                Type::FDW_HANDLER => TYPLEN_4,
                Type::PG_LSN => TYPLEN_8,
                Type::TSM_HANDLER => TYPLEN_4,
                Type::PG_NDISTINCT => TYPLEN_VARLENA,
                Type::PG_DEPENDENCIES => TYPLEN_VARLENA,
                Type::ANYENUM => TYPLEN_4,
                Type::TS_VECTOR => TYPLEN_VARLENA,
                Type::TSQUERY => TYPLEN_VARLENA,
                Type::GTS_VECTOR => TYPLEN_VARLENA,
                Type::REGCONFIG => TYPLEN_4,
                Type::REGDICTIONARY => TYPLEN_4,
                Type::JSONB => TYPLEN_VARLENA,
                Type::ANY_RANGE => TYPLEN_VARLENA,
                Type::EVENT_TRIGGER => TYPLEN_4,
                Type::INT4_RANGE => TYPLEN_VARLENA,
                Type::NUM_RANGE => TYPLEN_VARLENA,
                Type::TS_RANGE => TYPLEN_VARLENA,
                Type::TSTZ_RANGE => TYPLEN_VARLENA,
                Type::DATE_RANGE => TYPLEN_VARLENA,
                Type::INT8_RANGE => TYPLEN_VARLENA,
                Type::JSONPATH => TYPLEN_VARLENA,
                Type::REGNAMESPACE => TYPLEN_4,
                Type::REGROLE => TYPLEN_4,
                Type::REGCOLLATION => TYPLEN_4,
                Type::PG_MCV_LIST => TYPLEN_VARLENA,
                Type::PG_SNAPSHOT => TYPLEN_VARLENA,
                Type::XID8 => TYPLEN_8,
                Type::ANYCOMPATIBLE => TYPLEN_4,
                Type::ANYCOMPATIBLE_RANGE => TYPLEN_VARLENA,
                ref ty => {
                    if extended_types.is_empty() {
                        *extended_types = backend.load_extended_types().await?;
                    }
                    extended_types
                        .get(&ty.oid())
                        .cloned()
                        .ok_or_else(|| Error::UnsupportedType(col_type.clone()))?
                }
            },
        },
    })
}

#[cfg(test)]
mod tests {

    use std::convert::TryFrom;
    use std::pin::Pin;
    use std::task::Poll;
    use std::{assert_matches, io, vec};

    use bytes::BytesMut;
    use futures::task::Context;
    use futures::{stream, TryStreamExt};
    use postgres::error::SqlState;
    use readyset_adapter_types::{DeallocateId, PreparedStatementType};
    use tokio::io::ReadBuf;
    use tokio_test::block_on;

    use super::*;
    use crate::bytes::BytesStr;
    use crate::message::{ErrorSeverity, PsqlSrvRow, READY_FOR_QUERY_IDLE, READY_FOR_QUERY_TX};
    use crate::value::PsqlValue;
    use crate::{Credentials, CredentialsNeeded, PrepareResponse, QueryResponse, ATTTYPMOD_NONE};

    fn bytes_str(s: &str) -> BytesStr {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(s.as_bytes());
        BytesStr::try_from(buf.freeze()).unwrap()
    }

    // A dummy `Backend` that records the values passed to it and can return a few hard-coded
    // responses.
    struct Backend {
        is_query_err: bool,
        is_query_read: bool,

        is_prepare_err: bool,
        in_transaction: bool,
        database: Option<String>,
        last_query: Option<String>,
        last_prepare: Option<String>,
        last_close: Option<DeallocateId>,
        last_execute_id: Option<u32>,
        last_execute_params: Option<Vec<PsqlValue>>,
        last_transfer_formats: Option<Vec<TransferFormat>>,
        needed_credentials: Option<Credentials>,
        uses_scram: bool,
    }

    impl Backend {
        fn new() -> Backend {
            Backend {
                is_query_err: false,
                is_query_read: true,
                is_prepare_err: false,
                in_transaction: false,
                database: None,
                last_query: None,
                last_prepare: None,
                last_close: None,
                last_execute_id: None,
                last_execute_params: None,
                last_transfer_formats: None,
                needed_credentials: None,
                uses_scram: false,
            }
        }
    }

    impl PsqlBackend for Backend {
        type Resultset = stream::Iter<vec::IntoIter<Result<PsqlSrvRow, Error>>>;

        fn version(&self) -> String {
            "14.5 Readyset".to_string()
        }

        async fn set_auth_info(
            &mut self,
            _user: &str,
            _password: Option<RedactedString>,
        ) -> Result<(), Error> {
            Ok(())
        }

        async fn on_init(&mut self, database: &str) -> Result<CredentialsNeeded, Error> {
            self.database = Some(database.to_string());
            match &self.needed_credentials {
                Some(_) if self.uses_scram => Ok(CredentialsNeeded::ScramSha256),
                Some(_) => Ok(CredentialsNeeded::Cleartext),
                None => Ok(CredentialsNeeded::None),
            }
        }

        fn credentials_for_user(&self, _user: &str) -> Option<Credentials> {
            self.needed_credentials.clone()
        }

        async fn on_query(&mut self, query: &str) -> Result<QueryResponse<Self::Resultset>, Error> {
            self.last_query = Some(query.to_string());
            if self.is_query_err {
                Err(Error::InternalError("error requested".to_string()))
            } else if self.is_query_read {
                Ok(QueryResponse::Select {
                    schema: Arc::new(vec![
                        Column::Column {
                            name: "col1".into(),
                            table_oid: None,
                            attnum: None,
                            col_type: Type::INT4,
                            type_modifier: ATTTYPMOD_NONE,
                        },
                        Column::Column {
                            name: "col2".into(),
                            table_oid: None,
                            attnum: None,
                            col_type: Type::FLOAT8,
                            type_modifier: ATTTYPMOD_NONE,
                        },
                    ]),
                    resultset: stream::iter(vec![
                        Ok(vec![PsqlValue::Int(88), PsqlValue::Double(0.123)].into()),
                        Ok(vec![PsqlValue::Int(22), PsqlValue::Double(0.456)].into()),
                    ]),
                })
            } else {
                Ok(QueryResponse::Delete(5))
            }
        }

        async fn on_prepare(
            &mut self,
            query: &str,
            _parameter_data_types: &[Type],
            _statement_type: PreparedStatementType,
        ) -> Result<PrepareResponse, Error> {
            self.last_prepare = Some(query.to_string());
            if self.is_prepare_err {
                Err(Error::InternalError("error requested".to_string()))
            } else {
                Ok(PrepareResponse {
                    prepared_statement_id: 0,
                    param_schema: vec![Type::FLOAT8, Type::INT4],
                    row_schema: vec![
                        Column::Column {
                            name: "col1".into(),
                            table_oid: None,
                            attnum: None,
                            col_type: Type::INT4,
                            type_modifier: ATTTYPMOD_NONE,
                        },
                        Column::Column {
                            name: "col2".into(),
                            table_oid: None,
                            attnum: None,
                            col_type: Type::FLOAT8,
                            type_modifier: ATTTYPMOD_NONE,
                        },
                    ],
                })
            }
        }

        async fn on_execute(
            &mut self,
            statement_id: u32,
            params: &[PsqlValue],
            result_transfer_formats: &[TransferFormat],
        ) -> Result<QueryResponse<Self::Resultset>, Error> {
            self.last_execute_id = Some(statement_id);
            self.last_execute_params = Some(params.to_vec());
            self.last_transfer_formats = Some(result_transfer_formats.to_vec());
            if self.is_query_err {
                Err(Error::InternalError("error requested".to_string()))
            } else if self.is_query_read {
                Ok(QueryResponse::Select {
                    schema: Arc::new(vec![
                        Column::Column {
                            name: "col1".into(),
                            table_oid: None,
                            attnum: None,
                            col_type: Type::INT4,
                            type_modifier: ATTTYPMOD_NONE,
                        },
                        Column::Column {
                            name: "col2".into(),
                            table_oid: None,
                            attnum: None,
                            col_type: Type::FLOAT8,
                            type_modifier: ATTTYPMOD_NONE,
                        },
                    ]),
                    resultset: stream::iter(vec![
                        Ok(vec![PsqlValue::Int(88), PsqlValue::Double(0.123)].into()),
                        Ok(vec![PsqlValue::Int(22), PsqlValue::Double(0.456)].into()),
                    ]),
                })
            } else {
                Ok(QueryResponse::Delete(5))
            }
        }

        async fn on_close(&mut self, statement_id: DeallocateId) -> Result<(), Error> {
            self.last_close = Some(statement_id);
            Ok(())
        }

        fn in_transaction(&self) -> bool {
            self.in_transaction
        }

        async fn load_extended_types(&mut self) -> Result<HashMap<Oid, i16>, Error> {
            Ok(HashMap::default())
        }
    }

    impl Backend {
        fn set_in_transaction(&mut self, in_tx: bool) {
            self.in_transaction = in_tx;
        }
    }

    // A dummy `AsyncRead + AsyncWrite` that does not read or write any data.
    struct NullBytestream;

    impl AsyncRead for NullBytestream {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for NullBytestream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn ssl_request() {
        // Helper function to test SSLRequest for a given TlsMode
        fn test_ssl_request(tls_mode: TlsMode, expected_response: BackendMessage) {
            let mut protocol = Protocol::new(tls_mode);
            let request = FrontendMessage::SSLRequest;
            let mut backend = Backend::new();
            let mut channel = Channel::<NullBytestream>::new(NullBytestream);

            match block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap() {
                Response::Message(msg) => match (msg, expected_response) {
                    (
                        BackendMessage::SSLResponse { byte },
                        BackendMessage::SSLResponse {
                            byte: expected_byte,
                        },
                    ) => assert_eq!(byte, expected_byte),
                    _ => panic!(),
                },
                _ => panic!(),
            }

            // After the SSL handshake completes, we return to `State::StartingUp`
            protocol.completed_ssl_handshake(None);
            assert_eq!(
                protocol.state,
                State::StartingUp,
                "Protocol state should be StartingUp"
            );
        }

        // Test SSLRequest for each TlsMode
        test_ssl_request(TlsMode::Disabled, BackendMessage::ssl_response_unwilling());
        test_ssl_request(TlsMode::Optional, BackendMessage::ssl_response_willing());
        test_ssl_request(TlsMode::Required, BackendMessage::ssl_response_willing());
    }

    #[test]
    fn scram_offers_channel_binding_with_server_end_point() {
        for (server_end_point, mechanism, gs2_header, rejected) in [
            (None, "SCRAM-SHA-256", "y,,", false),
            (None, "SCRAM-SHA-256-PLUS", "p=tls-server-end-point,,", true),
            (Some(vec![0; 32]), "SCRAM-SHA-256", "y,,", true),
            (
                Some(vec![0; 32]),
                "SCRAM-SHA-256-PLUS",
                "p=tls-server-end-point,,",
                false,
            ),
        ] {
            let offered = server_end_point.is_some();
            let mut protocol = Protocol::new(TlsMode::Optional);
            protocol.completed_ssl_handshake(server_end_point);
            let mut backend = Backend::new();
            backend.needed_credentials = Some(Credentials::CleartextPassword("password".into()));
            backend.uses_scram = true;
            let mut channel = Channel::<NullBytestream>::new(NullBytestream);
            let request = FrontendMessage::StartupMessage {
                protocol_version: 12345,
                user: Some(bytes_str("user_name")),
                database: Some(bytes_str("database_name")),
                application_name: None,
            };
            match block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap() {
                Response::Messages(ms) => assert_matches!(
                    ms.as_ref(),
                    [BackendMessage::AuthenticationSasl { allow_channel_binding }]
                        if *allow_channel_binding == offered
                ),
                _ => panic!(),
            }

            // The "y" flag says that the client supports channel binding but the server did not
            // offer it, and the "p" flag says that the client uses channel binding. Each flag
            // fails authentication when it contradicts the offer.
            let data = format!("{gs2_header}n=user_name,r=nonce");
            let mut body = BytesMut::new();
            body.extend_from_slice(format!("{mechanism}\0").as_bytes());
            body.extend_from_slice(&i32::try_from(data.len()).unwrap().to_be_bytes());
            body.extend_from_slice(data.as_bytes());
            let request = FrontendMessage::Authenticate {
                body: body.freeze(),
            };
            let result = block_on(protocol.on_request(request, &mut backend, &mut channel));
            assert_eq!(result.is_err(), rejected);
        }
    }

    #[test]
    fn authentication_flow_successful() {
        let expected_username = bytes_str("user_name");
        let expected_password = "password";
        let mut protocol = Protocol::new(TlsMode::Disabled);
        assert_eq!(protocol.state, State::StartingUp);
        let request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(expected_username.clone()),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        let mut backend = Backend::new();
        backend.needed_credentials = Some(Credentials::CleartextPassword(
            expected_password.to_string(),
        ));
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);
        match block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap() {
            Response::Messages(ms) => assert!(matches!(
                ms.as_ref(),
                [BackendMessage::AuthenticationCleartextPassword]
            )),
            _ => panic!(),
        }
        assert_eq!(
            protocol.state,
            State::AuthenticatingCleartext {
                user: expected_username
            }
        );

        let auth_request = FrontendMessage::Authenticate {
            body: format!("{expected_password}\x00").into(),
        };

        match block_on(protocol.on_request(auth_request, &mut backend, &mut channel)).unwrap() {
            Response::Messages(ms) => assert!(matches!(
                ms.as_ref(),
                [
                    BackendMessage::AuthenticationOk,
                    BackendMessage::ParameterStatus { .. },
                    BackendMessage::ParameterStatus { .. },
                    BackendMessage::ParameterStatus { .. },
                    BackendMessage::ParameterStatus { .. },
                    BackendMessage::ParameterStatus { .. },
                    BackendMessage::ParameterStatus { .. },
                    BackendMessage::ReadyForQuery {
                        status: READY_FOR_QUERY_IDLE
                    }
                ]
            )),
            _ => panic!(),
        }
    }

    #[test]
    fn authentication_flow_failure() {
        let expected_username = bytes_str("user_name");
        let expected_password = "password";
        let provided_password = "incorrect password";
        let mut protocol = Protocol::new(TlsMode::Disabled);
        assert_eq!(protocol.state, State::StartingUp);
        let request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(expected_username.clone()),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        let mut backend = Backend::new();
        backend.needed_credentials = Some(Credentials::CleartextPassword(
            expected_password.to_string(),
        ));
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);
        match block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap() {
            Response::Messages(ms) => assert!(matches!(
                ms.as_ref(),
                [BackendMessage::AuthenticationCleartextPassword]
            )),
            _ => panic!(),
        }
        assert_eq!(
            protocol.state,
            State::AuthenticatingCleartext {
                user: expected_username.clone()
            }
        );

        let auth_request = FrontendMessage::Authenticate {
            body: format!("{provided_password}\x00").into(),
        };

        let output =
            block_on(protocol.on_request(auth_request, &mut backend, &mut channel)).unwrap_err();
        assert!(
            matches!(
                &output,
                Error::AuthenticationFailure { username }
                if *username == expected_username.to_string()
            ),
            "output = {output:?}"
        );
    }

    #[test]
    fn startup_message_without_database() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: None,
            application_name: None,
        };
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);
        block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap();
        assert_eq!(backend.database.as_deref(), Some("user_name"));
    }

    #[test]
    fn startup_message_without_database_or_user() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: None,
            database: None,
            application_name: None,
        };
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);
        let err = block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap_err();
        assert!(matches!(err, Error::NoUserSpecified), "err = {err:?}");
    }

    #[test]
    fn regular_mode_message_without_startup() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let request = FrontendMessage::Sync;
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);
        // A Sync message cannot be sent until after a StartupMessage has been sent.
        block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap_err();
    }

    #[test]
    fn startup_message_repeated() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        // StartupMessage cannot be handled after the connection has already started.
        let request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap_err();
    }

    #[test]
    fn sync() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        // A Sync message is accepted (after connection start up completes).
        let request = FrontendMessage::Sync;
        match block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap() {
            Response::Message(m) => assert!(matches!(
                m,
                BackendMessage::ReadyForQuery {
                    status: READY_FOR_QUERY_IDLE
                }
            )),
            _ => panic!(),
        }
    }

    #[tokio::test]
    async fn query_read() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        protocol
            .on_request(startup_request, &mut backend, &mut channel)
            .await
            .unwrap();

        // A read query is passed to the backend correctly and a suitable result is returned.
        let request = FrontendMessage::Query {
            query: bytes_str("SELECT * FROM test;"),
        };
        match protocol
            .on_request(request, &mut backend, &mut channel)
            .await
            .unwrap()
        {
            Response::Stream {
                header,
                resultset,
                result_transfer_formats,
                trailer,
            } => {
                assert!(matches!(
                header,
                Some(RowDescription { field_descriptions })
                if field_descriptions == vec![
                        FieldDescription {
                            field_name: "col1".into(),
                            table_id: UNKNOWN_TABLE,
                            col_id: UNKNOWN_COLUMN,
                            data_type: Type::INT4,
                            data_type_size: TYPLEN_4,
                            type_modifier: ATTTYPMOD_NONE,
                            transfer_format: TransferFormat::Text
                        },
                        FieldDescription {
                            field_name: "col2".into(),
                            table_id: UNKNOWN_TABLE,
                            col_id: UNKNOWN_COLUMN,
                            data_type: Type::FLOAT8,
                            data_type_size: TYPLEN_8,
                            type_modifier: ATTTYPMOD_NONE,
                            transfer_format: TransferFormat::Text
                        },
                    ],
                ));
                assert_eq!(result_transfer_formats, None);
                assert!(matches!(
                    trailer,
                    Some(BackendMessage::ReadyForQuery {
                        status: READY_FOR_QUERY_IDLE
                    })
                ));
                let results = resultset.try_collect::<Vec<_>>().await.unwrap();
                match &results[..] {
                    [PsqlSrvRow::ValueVec(first), PsqlSrvRow::ValueVec(second)] => {
                        assert_eq!(*first, vec![PsqlValue::Int(88), PsqlValue::Double(0.123)]);
                        assert_eq!(*second, vec![PsqlValue::Int(22), PsqlValue::Double(0.456)]);
                    }
                    _ => panic!(),
                }
            }
            _ => panic!(),
        }
        assert_eq!(backend.last_query.unwrap(), "SELECT * FROM test;");
    }

    #[test]
    fn query_error() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        backend.is_query_err = true;
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        // An `Error` is returned when the backend returns an error.
        let request = FrontendMessage::Query {
            query: bytes_str("SELECT * FROM test;"),
        };
        block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap_err();
    }

    #[test]
    fn query_write_non_tx() {
        query_write(false);
    }

    #[test]
    fn query_write_in_tx() {
        query_write(true);
    }

    fn query_write(in_transaction: bool) {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        backend.set_in_transaction(in_transaction);
        backend.is_query_read = false;
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,

            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        // A write query is passed to the backend correctly and a suitable result is returned.
        let request = FrontendMessage::Query {
            query: bytes_str("DELETE * FROM test;"),
        };
        let ready_for_query_status = if in_transaction {
            READY_FOR_QUERY_TX
        } else {
            READY_FOR_QUERY_IDLE
        };
        match block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap() {
            Response::Messages(ms) => assert!(matches!(
                ms.as_ref(),
                [
                    CommandComplete {
                        tag
                    },
                    BackendMessage::ReadyForQuery { status }
                ] if *tag == CommandCompleteTag::Delete(5) && *status == ready_for_query_status
            )),
            _ => panic!(),
        }
        assert_eq!(backend.last_query.unwrap(), "DELETE * FROM test;");
    }

    #[test]
    fn parse() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        // A parse message generates a correct prepared statement with the backend, correctly
        // updates Protocol prepared statement state, and produces a suitable response.
        let request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        assert!(matches!(
            block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap(),
            Response::Message(ParseComplete)
        ));
        assert_eq!(
            backend.last_prepare.unwrap(),
            "SELECT * FROM test WHERE x = $1 AND y = $2;"
        );
        assert_eq!(
            *protocol.prepared_statements.get("prepared1").unwrap(),
            PreparedStatementData {
                prepared_statement_id: 0,
                param_schema: vec![Type::FLOAT8, Type::INT4],
                row_schema: vec![
                    Column::Column {
                        name: "col1".into(),
                        table_oid: None,
                        attnum: None,
                        col_type: Type::INT4,
                        type_modifier: ATTTYPMOD_NONE,
                    },
                    Column::Column {
                        name: "col2".into(),
                        table_oid: None,
                        attnum: None,
                        col_type: Type::FLOAT8,
                        type_modifier: ATTTYPMOD_NONE,
                    },
                ],
            }
        );
    }

    #[test]
    fn parse_error() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        backend.is_prepare_err = true;
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        // An `Error` is returned when the backend returns an error.
        let request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![Type::FLOAT8, Type::INT4],
        };
        block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap_err();
    }

    #[test]
    fn bind() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();

        // A bind message generates correctly updates Protocol portal state and produces a suitable
        // response.
        let request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared1"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![TransferFormat::Text, TransferFormat::Binary],
        };
        assert!(matches!(
            block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap(),
            Response::Message(BindComplete)
        ));
        assert_eq!(
            *protocol.portals.get("portal1").unwrap(),
            PortalData {
                prepared_statement_id: 0,
                prepared_statement_name: "prepared1".to_string(),
                params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
                result_transfer_formats: Arc::new(vec![
                    TransferFormat::Text,
                    TransferFormat::Binary
                ])
            }
        );
    }

    #[test]
    fn bind_no_result_transfer_formats() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();

        // A bind message generates correctly updates Protocol portal state and produces a suitable
        // response.
        let request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared1"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![],
        };
        assert!(matches!(
            block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap(),
            Response::Message(BindComplete)
        ));
        assert_eq!(
            *protocol.portals.get("portal1").unwrap(),
            PortalData {
                prepared_statement_id: 0,
                prepared_statement_name: "prepared1".to_string(),
                params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
                // The transfer formats are set to the default value (Text).
                result_transfer_formats: Arc::new(vec![TransferFormat::Text, TransferFormat::Text])
            }
        );
    }

    #[test]
    fn bind_single_result_transfer_format() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();

        // A bind message generates correctly updates Protocol portal state and produces a suitable
        // response.
        let request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared1"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![TransferFormat::Binary],
        };
        assert!(matches!(
            block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap(),
            Response::Message(BindComplete)
        ));
        assert_eq!(
            *protocol.portals.get("portal1").unwrap(),
            PortalData {
                prepared_statement_id: 0,
                prepared_statement_name: "prepared1".to_string(),
                params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
                // The single transfer format is applied to both fields.
                result_transfer_formats: Arc::new(vec![
                    TransferFormat::Binary,
                    TransferFormat::Binary
                ])
            }
        );
    }

    #[test]
    fn bind_invalid_result_transfer_formats() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();

        // An unsupported number of data transfer formats triggers an error.
        let request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared1"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![
                TransferFormat::Binary,
                TransferFormat::Binary,
                TransferFormat::Binary,
            ],
        };
        block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap_err();
    }

    #[test]
    fn bind_missing_prepared_statement() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();

        // An attempt to bind a prepared statement that does not exist triggers an error.
        let request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared_invalid name"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![],
        };
        block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap_err();
    }

    #[test]
    fn close_prepared_statement() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();
        assert!(protocol.prepared_statements.contains_key("prepared1"));

        // A prepared statement close request calls close on the backend and removes Protocol state
        // for the prepared statement.
        let request = FrontendMessage::Close {
            name: PreparedStatement(bytes_str("prepared1")),
        };
        assert!(matches!(
            block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap(),
            Response::Message(CloseComplete)
        ));
        assert_eq!(backend.last_close.unwrap(), DeallocateId::Numeric(0));
        assert!(!protocol.prepared_statements.contains_key("prepared1"));
    }

    #[test]
    fn close_missing_prepared_statement() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let request = FrontendMessage::Close {
            name: PreparedStatement(bytes_str("prepared1")),
        };
        assert!(matches!(
            block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap(),
            Response::Message(CloseComplete)
        ));
    }

    #[test]
    fn close_portal() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();

        let bind_request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared1"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![TransferFormat::Text, TransferFormat::Binary],
        };
        assert!(matches!(
            block_on(protocol.on_request(bind_request, &mut backend, &mut channel)).unwrap(),
            Response::Message(BindComplete)
        ));
        assert!(protocol.portals.contains_key("portal1"));

        // A portal close request removes Protocol state for the portal.
        let request = FrontendMessage::Close {
            name: Portal(bytes_str("portal1")),
        };
        assert!(matches!(
            block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap(),
            Response::Message(CloseComplete)
        ));
        assert!(!protocol.portals.contains_key("protal1"));
    }

    #[test]
    fn close_missing_portal() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        // An attempt to close a missing portal triggers a normal response (no error).
        let request = FrontendMessage::Close {
            name: Portal(bytes_str("portal1")),
        };
        assert!(matches!(
            block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap(),
            Response::Message(CloseComplete)
        ));
    }

    #[test]
    fn describe_prepared_statement() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();
        assert!(protocol.prepared_statements.contains_key("prepared1"));

        // A prepared statement describe request generates a suitable description.
        let request = FrontendMessage::Describe {
            name: PreparedStatement(bytes_str("prepared1")),
        };
        match block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap() {
            Response::Messages(ms) => assert!(matches!(ms.as_ref(),
                [
                    ParameterDescription {
                        parameter_data_types
                    },
                    RowDescription {
                        field_descriptions
                    }
                ] if *parameter_data_types == vec![Type::FLOAT8, Type::INT4] &&
                    *field_descriptions == vec![
                        FieldDescription {
                            field_name: "col1".into(),
                            table_id: UNKNOWN_TABLE,
                            col_id: UNKNOWN_COLUMN,
                            data_type: Type::INT4,
                            data_type_size: TYPLEN_4,
                            type_modifier: ATTTYPMOD_NONE,
                            transfer_format: TransferFormat::Text
                        },
                        FieldDescription {
                            field_name: "col2".into(),
                            table_id: UNKNOWN_TABLE,
                            col_id: UNKNOWN_COLUMN,
                            data_type: Type::FLOAT8,
                            data_type_size: TYPLEN_8,
                            type_modifier: ATTTYPMOD_NONE,
                            transfer_format: TransferFormat::Text
                        },
                    ]
            )),
            _ => panic!(),
        }
    }

    #[test]
    fn describe_missing_prepared_statement() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        // An attempt to describe a missing prepared statement triggers an error.
        let request = FrontendMessage::Describe {
            name: PreparedStatement(bytes_str("prepared_name_does_not_exist")),
        };
        block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap_err();
    }

    #[test]
    fn describe_portal() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();
        assert!(protocol.prepared_statements.contains_key("prepared1"));

        let bind_request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared1"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![TransferFormat::Text, TransferFormat::Binary],
        };
        assert!(matches!(
            block_on(protocol.on_request(bind_request, &mut backend, &mut channel)).unwrap(),
            Response::Message(BindComplete)
        ));

        // A portal describe request generates a suitable description.
        let request = FrontendMessage::Describe {
            name: Portal(bytes_str("portal1")),
        };
        match block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap() {
            Response::Message(m) => assert!(matches!(
                m,
                RowDescription {
                    field_descriptions
                } if field_descriptions == vec![
                    FieldDescription {
                        field_name: "col1".into(),
                        table_id: UNKNOWN_TABLE,
                        col_id: UNKNOWN_COLUMN,
                        data_type: Type::INT4,
                        data_type_size: TYPLEN_4,
                        type_modifier: ATTTYPMOD_NONE,
                        transfer_format: TransferFormat::Text
                    },
                    FieldDescription {
                        field_name: "col2".into(),
                        table_id: UNKNOWN_TABLE,
                        col_id: UNKNOWN_COLUMN,
                        data_type: Type::FLOAT8,
                        data_type_size: TYPLEN_8,
                        type_modifier: ATTTYPMOD_NONE,
                        transfer_format: TransferFormat::Binary
                    },
                ],
            )),
            _ => panic!(),
        }
    }

    #[test]
    fn describe_missing_portal() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        // An attempt to describe a missing portal triggers an error.
        let request = FrontendMessage::Describe {
            name: Portal(bytes_str("portal_name_does_not_exist")),
        };
        block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap_err();
    }

    #[tokio::test]
    async fn execute_read() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        protocol
            .on_request(startup_request, &mut backend, &mut channel)
            .await
            .unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        protocol
            .on_request(parse_request, &mut backend, &mut channel)
            .await
            .unwrap();
        assert!(protocol.prepared_statements.contains_key("prepared1"));

        let bind_request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared1"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![TransferFormat::Text, TransferFormat::Binary],
        };
        assert!(matches!(
            protocol
                .on_request(bind_request, &mut backend, &mut channel)
                .await
                .unwrap(),
            Response::Message(BindComplete)
        ));

        // A portal execute request returns the correct results from the backend.
        let request = FrontendMessage::Execute {
            portal_name: bytes_str("portal1"),
            limit: 0,
        };
        match protocol
            .on_request(request, &mut backend, &mut channel)
            .await
            .unwrap()
        {
            Response::Stream {
                header,
                resultset,
                result_transfer_formats,
                trailer,
            } => {
                assert!(header.is_none());
                let results = resultset.try_collect::<Vec<_>>().await.unwrap();
                match &results[..] {
                    [PsqlSrvRow::ValueVec(first), PsqlSrvRow::ValueVec(second)] => {
                        assert_eq!(*first, vec![PsqlValue::Int(88), PsqlValue::Double(0.123)]);
                        assert_eq!(*second, vec![PsqlValue::Int(22), PsqlValue::Double(0.456)]);
                    }
                    _ => panic!(),
                }
                assert_eq!(
                    result_transfer_formats,
                    Some(Arc::new(vec![TransferFormat::Text, TransferFormat::Binary]))
                );
                assert!(trailer.is_none());
            }
            _ => panic!(),
        }
        assert_eq!(backend.last_execute_id.unwrap(), 0);
        assert_eq!(
            backend.last_execute_params.unwrap(),
            vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)]
        );
        assert_eq!(
            backend.last_transfer_formats.unwrap(),
            vec![TransferFormat::Text, TransferFormat::Binary]
        );
    }

    #[test]
    fn execute_error() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        backend.is_query_err = true;
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();
        assert!(protocol.prepared_statements.contains_key("prepared1"));

        let bind_request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared1"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![TransferFormat::Text, TransferFormat::Binary],
        };
        assert!(matches!(
            block_on(protocol.on_request(bind_request, &mut backend, &mut channel)).unwrap(),
            Response::Message(BindComplete)
        ));

        // An `Error` is returned when the backend returns an error.
        let request = FrontendMessage::Execute {
            portal_name: bytes_str("portal1"),
            limit: 0,
        };
        block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap_err();
    }

    #[test]
    fn execute_write() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        backend.is_query_read = false;
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        block_on(protocol.on_request(startup_request, &mut backend, &mut channel)).unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        block_on(protocol.on_request(parse_request, &mut backend, &mut channel)).unwrap();
        assert!(protocol.prepared_statements.contains_key("prepared1"));

        let bind_request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared1"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![TransferFormat::Text, TransferFormat::Binary],
        };
        assert!(matches!(
            block_on(protocol.on_request(bind_request, &mut backend, &mut channel)).unwrap(),
            Response::Message(BindComplete)
        ));

        // A write portal is passed to the backend correctly and a suitable result is returned.
        let request = FrontendMessage::Execute {
            portal_name: bytes_str("portal1"),
            limit: 0,
        };
        assert!(matches!(
            block_on(protocol.on_request(request, &mut backend, &mut channel)).unwrap(),
            Response::Message(CommandComplete {
                tag: CommandCompleteTag::Delete(5)
            })
        ));
        assert_eq!(backend.last_execute_id.unwrap(), 0);
        assert_eq!(
            backend.last_execute_params.unwrap(),
            vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)]
        );
        assert_eq!(
            backend.last_transfer_formats.unwrap(),
            vec![TransferFormat::Text, TransferFormat::Binary]
        );
    }

    #[test]
    fn on_error_starting_up() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        assert!(matches!(
            block_on(
                protocol.on_error::<Backend>(Error::InternalError("error requested".to_string()), false)
            )
            .unwrap(),
            Response::Message(ErrorResponse {
                severity: ErrorSeverity::Error,
                sqlstate: SqlState::INTERNAL_ERROR,
                message,
                ..
            }) if message == "internal error: error requested"
        ));
    }

    #[test]
    fn on_error_after_starting_up() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        protocol.state = State::Ready;
        match block_on(
            protocol
                .on_error::<Backend>(Error::InternalError("error requested".to_string()), false),
        )
        .unwrap()
        {
            Response::Messages(ms) => assert!(matches!(
                ms.as_ref(),
                [
                    ErrorResponse {
                        severity: ErrorSeverity::Error,
                        sqlstate: SqlState::INTERNAL_ERROR,
                        message: _,
                        detail: None,
                        hint: None,
                        position: None,
                        where_: None,
                        schema: None,
                        table: None,
                        column: None,
                        datatype: None,
                        constraint: None,
                        file: None,
                        line: None,
                        routine: None,
                    },
                    BackendMessage::ReadyForQuery {
                        status: READY_FOR_QUERY_IDLE,
                    }
                ]
            )),
            _ => panic!(),
        }
    }

    #[test]
    fn on_error_in_extended() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        protocol.state = State::Extended;
        assert!(matches!(
            block_on(
                protocol.on_error::<Backend>(Error::InternalError("error requested".to_string()), false)
            )
            .unwrap(),
            Response::Message(ErrorResponse {
                severity: ErrorSeverity::Error,
                sqlstate: SqlState::INTERNAL_ERROR,
                message,
                ..
            }) if message == "internal error: error requested"
        ));
        assert_eq!(protocol.state, State::Error);
    }

    // A row error surfaces after Execute has returned its stream. The protocol is still in the
    // extended sequence, so the error must leave it in the Error state.
    #[tokio::test]
    async fn on_error_after_execute_stream() {
        let mut protocol = Protocol::new(TlsMode::Disabled);
        let mut backend = Backend::new();
        let mut channel = Channel::<NullBytestream>::new(NullBytestream);

        let startup_request = FrontendMessage::StartupMessage {
            protocol_version: 12345,
            user: Some(bytes_str("user_name")),
            database: Some(bytes_str("database_name")),
            application_name: None,
        };
        protocol
            .on_request(startup_request, &mut backend, &mut channel)
            .await
            .unwrap();

        let parse_request = FrontendMessage::Parse {
            prepared_statement_name: bytes_str("prepared1"),
            query: bytes_str("SELECT * FROM test WHERE x = $1 AND y = $2;"),
            parameter_data_types: vec![],
        };
        protocol
            .on_request(parse_request, &mut backend, &mut channel)
            .await
            .unwrap();

        let bind_request = FrontendMessage::Bind {
            prepared_statement_name: bytes_str("prepared1"),
            portal_name: bytes_str("portal1"),
            params: vec![PsqlValue::Double(0.8887), PsqlValue::Int(45678)],
            result_transfer_formats: vec![TransferFormat::Text, TransferFormat::Binary],
        };
        protocol
            .on_request(bind_request, &mut backend, &mut channel)
            .await
            .unwrap();

        let request = FrontendMessage::Execute {
            portal_name: bytes_str("portal1"),
            limit: 0,
        };
        assert_matches!(
            protocol
                .on_request(request, &mut backend, &mut channel)
                .await
                .unwrap(),
            Response::Stream { .. }
        );

        assert_matches!(
            protocol
                .on_error::<Backend>(Error::InternalError("row failed".to_string()), false)
                .await
                .unwrap(),
            Response::Message(ErrorResponse { .. })
        );
        assert_eq!(protocol.state, State::Error);
    }
}
