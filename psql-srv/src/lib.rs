//! Bindings for emulating a PostgreSQL server.
//!
//! When developing new databases or caching layers, it can be immensely useful to test your system
//! using existing applications. However, this often requires significant work modifying
//! applications to use your database over the existing ones. This crate solves that problem by
//! acting as a PostgreSQL server, and delegating operations such as querying and query execution
//! to user-defined logic.
//!
//! To start, implement `Backend` for your backend, and call `run_backend` on an instance of your
//! backend along with a connection stream. The appropriate methods will be called on
//! your backend whenever a client sends a `QUERY`, `PARSE`, `DESCRIBE`, `BIND` or `EXECUTE`
//! message, and you will have a chance to respond appropriately. See `lib.rs` for information on
//! implementing a `Backend` and `ServeOneBackend`, in the `serve_one.rs` example, for a very basic
//! implementation.

mod bytes;
mod channel;
mod codec;
mod error;
mod message;
mod protocol;
mod response;
mod runner;
mod scram;
pub mod util;
mod value;

use std::collections::HashMap;
use std::mem::size_of;
use std::sync::Arc;
use std::time::Duration;

use database_utils::TlsMode;
use futures::Stream;
use postgres::SimpleQueryMessage;
use postgres_protocol::Oid;
use postgres_types::Type;
use protocol::Protocol;
use readyset_adapter_types::{DeallocateId, PreparedStatementType};
use readyset_sql::ast::SqlIdentifier;
use readyset_util::redacted::RedactedString;
use readyset_util::SizeOf;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_native_tls::TlsAcceptor;
use tokio_postgres::OwnedField;

pub use crate::bytes::BytesStr;
pub use crate::error::Error;
pub use crate::message::{PsqlSrvRow, TransferFormat};
pub use crate::value::PsqlValue;

/// The type modifier Postgres reports for a column whose type takes no modifier.
pub const ATTTYPMOD_NONE: i32 = -1;

pub enum CredentialsNeeded {
    None,
    Cleartext,
    ScramSha256,
}

/// Authentication credentials required for a given user
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Credentials {
    /// Any credentials are accepted for this user
    Any,
    CleartextPassword(String),
}

/// A trait for implementing a SQL backend that produces responses to SQL query statements. This
/// trait is the primary interface for the `psql-srv` crate.
// Only used internally
#[allow(async_fn_in_trait)]
pub trait PsqlBackend {
    /// An associated type representing a resultset returned by a SQL query, which can be iterated
    /// to produce `Self::Row`s.
    type Resultset: Stream<Item = Result<PsqlSrvRow, Error>> + Unpin;

    /// The postgresql server version number to send to the client on startup, along with ReadySet
    /// info
    ///
    /// Note that this should be in a format parseable by [the server_version handling code in
    /// libpq][libpq-server-version]
    ///
    /// [libpq-server-version]: https://github.com/postgres/postgres/blob/d22646922d66012705e0e2948cfb5b4a07092a29/src/interfaces/libpq/fe-exec.c#L1146-L1178
    fn version(&self) -> String;

    /// Called when the client authenticates, to inform which user we should use and to open the
    /// upstream connection for the session. Returning an error rejects the connection.
    async fn set_auth_info(
        &mut self,
        user: &str,
        password: Option<RedactedString>,
    ) -> Result<(), Error>;

    /// Optional hook invoked once at startup if the client provided application_name.
    /// Default implementation is a no-op.
    fn on_application_name(&mut self, _application_name: &str) {}

    /// Initializes the backend.
    ///
    /// * `database` - The name of the database that will be used for queries to this `Backend`
    ///   instance.
    async fn on_init(&mut self, database: &str) -> Result<CredentialsNeeded, Error>;

    /// Look up authentication credentials for the given user
    fn credentials_for_user(&self, user: &str) -> Option<Credentials>;

    /// Performs the specified SQL query.
    ///
    /// * `query` - The sql query to perform.
    /// * returns - A `QueryResponse` containing either the data retrieved (for a read query) or a
    ///   confirmation (for a write query), or else an `Error` if a failure occurs.
    async fn on_query(&mut self, query: &str) -> Result<QueryResponse<Self::Resultset>, Error>;

    /// Prepares the specified SQL query, creating a prepared statement.
    ///
    /// * `query` - The sql query to prepare.
    /// * returns - A `PrepareResponse` containing metadata about the new prepared statement, or an
    ///   `Error` if a failure occurs.
    async fn on_prepare(
        &mut self,
        query: &str,
        parameter_data_types: &[Type],
        statement_type: PreparedStatementType,
    ) -> Result<PrepareResponse, Error>;

    /// Executes a previously prepared SQL query using the provided parameters.
    ///
    /// * `statement_id` - The identifier of the previously created prepared statement.
    /// * `params` - The values to substitute for the prepared statement's parameter placeholders.
    /// * `result_transfer_formats` - The Postgres protocol formats requested for result columns in
    ///   the Bind message that preceded this Execute.
    /// * returns - A `QueryResponse` containing either the data retrieved (for a read query) or a
    ///   confirmation (for a write query), or else an `Error` if a failure occurs.
    async fn on_execute(
        &mut self,
        statement_id: u32,
        params: &[PsqlValue],
        result_transfer_formats: &[TransferFormat],
    ) -> Result<QueryResponse<Self::Resultset>, Error>;

    /// Closes (deallocates) a prepared statement.
    ///
    /// * `statement_id` - The identifier of the prepared statement to close.
    async fn on_close(&mut self, statement_id: DeallocateId) -> Result<(), Error>;

    /// Determine if the connection is in an open transaction.
    fn in_transaction(&self) -> bool;

    /// Id that tags this connection's lines in the statement log; 0 when the backend has none.
    fn connection_id(&self) -> u64 {
        0
    }

    /// Loads any extended types from the upstream postgres, returning a map of Oid to typelen
    async fn load_extended_types(&mut self) -> Result<HashMap<Oid, i16>, Error>;
}

// TODO: There are several representations of Column/Field, we can probably consolidate them.
/// A description of a column, either in the parameters to a query or in a resultset
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Column {
    Column {
        /// The name of the column
        name: SqlIdentifier,
        /// The OID of the column's table, if known
        table_oid: Option<u32>,
        /// The attribute number of the column, if known
        attnum: Option<i16>,
        /// The type of the column
        col_type: Type,
        /// The type modifier of the column, which Postgres calls `atttypmod`, or `ATTTYPMOD_NONE`.
        type_modifier: i32,
    },
    OwnedField(OwnedField),
}

impl From<OwnedField> for Column {
    fn from(owned_field: OwnedField) -> Self {
        Self::OwnedField(owned_field)
    }
}

/// A response produced by `Backend::on_prepare`, containing metadata about a newly created
/// prepared statement.
pub struct PrepareResponse {
    /// An identifier for the new prepared statement.
    pub prepared_statement_id: u32,
    /// The schema for parameters to be provided to the prepared statement.
    pub param_schema: Vec<Type>,
    /// The schema for rows to be returned when the prepared statement is executed.
    pub row_schema: Vec<Column>,
}

/// A response produced by `Backend::on_query` or `Backend::on_execute`, containing either data
/// that has been requested using a read statement or the confirmation of a write statement.
pub enum QueryResponse<R> {
    /// The response to a select statement.
    Select {
        /// The schema of the resultset produced by the select statement.
        schema: Arc<Vec<Column>>,
        /// The actual resultset produced by the select statement.
        resultset: R,
    },
    Stream {
        /// The actual resultset produced by the select statement.
        resultset: R,
    },
    /// The response to an insert statement, including the number of rows inserted.
    Insert(u64),
    /// The response to an update statement, including the number of rows updated.
    Update(u64),
    /// The response to a delete statement, including the number of rows deleted.
    Delete(u64),
    /// The response to a command statement such as "CREATE TABLE".
    Command(String),
    /// The response to a SimpleQuery statement. The statement may contain one or more SQL
    /// commands (e.g., SELECT, INSERT, DELETE, etc.). The SimpleQuery protocol is distinct from
    /// the prepare/execute protocol.
    SimpleQuery(Vec<SimpleQueryMessage>),
    Deallocate(DeallocateId),
}

/// How long a client gets to complete the TLS handshake and authenticate by default.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The ALPN protocol a PostgreSQL server selects during the TLS handshake. Clients that use direct
/// TLS negotiation (`sslnegotiation=direct`) require it.
pub const ALPN_PROTOCOL: &str = "postgresql";

/// Run a `Backend` on the provided bytestream until the frontend sends Terminate or closes the
/// bytestream.
///
/// * `backend` - A `Backend` object that emulates a PostgreSQL database as described above.
/// * `channel` - A bytestream channel connected to a PostgreSQL frontend. Requests sent by the
///   frontend on this channel will be forwarded to `backend`, and the `backend`'s responses will be
///   returned to the frontend. When the frontend sends Terminate or closes `channel`,
///   `run_backend` returns and `channel` is closed.
/// * `enable_statement_logging` - Whether to log statements received from the client.
/// * `tls_acceptor` - An object that performs a TLS handshake and creates a `TlsStream` or returns
///   an error. Clients may start TLS with an SSLRequest or, using direct TLS negotiation, with the
///   handshake itself; a direct client must negotiate [`ALPN_PROTOCOL`].
/// * `connect_timeout` - How long the client has to complete the TLS handshake and authenticate
///   before the connection is closed.
pub async fn run_backend<B: PsqlBackend>(
    backend: B,
    channel: tokio::net::TcpStream,
    enable_statement_logging: bool,
    tls_acceptor: Option<Arc<TlsAcceptor>>,
    tls_mode: TlsMode,
    connect_timeout: Duration,
) {
    runner::Runner::run(
        backend,
        channel,
        enable_statement_logging,
        tls_acceptor,
        tls_mode,
        connect_timeout,
    )
    .await
}

pub async fn send_immediate_err<B, C>(channel: C, error: Error) -> Result<(), Error>
where
    B: PsqlBackend,
    C: AsyncRead + AsyncWrite + Unpin,
{
    let packet = Protocol::new(TlsMode::Optional)
        .on_error::<B>(error, false)
        .await?;
    channel::Channel::new(channel).send(packet).await?;
    Ok(())
}

impl SizeOf for Column {
    fn deep_size_of(&self) -> usize {
        match self {
            Column::Column {
                name,
                table_oid,
                attnum,
                col_type,
                type_modifier,
            } => {
                size_of::<Self>()
                    + name.deep_size_of()
                    + table_oid.deep_size_of()
                    + attnum.deep_size_of()
                    + size_of_val(col_type)
                    + size_of_val(type_modifier)
            }
            Column::OwnedField(field) => {
                size_of::<Self>() + size_of_val(field) + field.name().len()
            }
        }
    }

    fn size_is_empty(&self) -> bool {
        false
    }
}
