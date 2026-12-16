use std::collections::{BTreeMap, HashMap};
use std::convert::TryInto;
use std::fmt;
use std::io::{self, ErrorKind};
use std::sync::Arc;

use async_trait::async_trait;
use itertools::Itertools;
use metrics::gauge;
use mysql_async::consts::{CapabilityFlags, Command, SessionStateType, StatusFlags};
use mysql_async::prelude::Queryable;
use mysql_async::{ChangeUserOpts, Column, Conn, OkPacket, Opts, OptsBuilder, Row, UrlError};
use mysql_srv::{MsqlSrvError, QueryResultWriter};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::runtime::RuntimeFlavor;
use tracing::{debug, error, info_span, warn, Instrument};

use database_utils::tls::{get_mysql_tls_config, ServerCertVerification};
use readyset_adapter::upstream_database::{
    fingerprint_rows, AclProbeOutcome, CommittedWrite, PendingFill, Refresh, UpstreamDestination,
    UpstreamStatementId,
};
use readyset_adapter::{UpstreamConfig, UpstreamDatabase, UpstreamPrepare};
use readyset_adapter_types::{DeallocateId, PreparedStatementType};
use readyset_client_metrics::QueryDestination;
use readyset_data::encoding::Encoding;
use readyset_data::upstream_system_props::{
    system_props, UpstreamCollation, UpstreamSystemProperties, DEFAULT_TIMEZONE_NAME,
};
use readyset_data::DfValue;
use readyset_errors::{internal, unsupported, ReadySetError, ReadySetResult};
use readyset_shallow::{CacheInsertGuard, ContentHash, MySqlMetadata, QueryMetadata, Warning};
use readyset_sql::ast::{CommitStatement, Literal, Relation, RollbackStatement, SqlIdentifier};
use readyset_sql::{Dialect, DialectDisplay};
use readyset_util::hash::hash;
use readyset_util::SizeOf;
use replication_offset::{GtidSet, WritePosition};

use crate::backend::write_query_results;
use crate::query_handler::{results_encoding, COLLATION_CONNECTION};
use crate::{handle_error, Error};

type StatementID = u32;

/// MySQL server error codes that signal a privilege denial at prepare time:
/// ER_DBACCESS_DENIED_ERROR, ER_TABLEACCESS_DENIED_ERROR,
/// ER_COLUMNACCESS_DENIED_ERROR, ER_SPECIFIC_ACCESS_DENIED_ERROR,
/// ER_PROCACCESS_DENIED_ERROR.
fn is_privilege_error(code: u16) -> bool {
    matches!(code, 1044 | 1142 | 1143 | 1227 | 1370)
}

const ER_UNKNOWN_CHARACTER_SET: u16 = 1115;
const ER_UNKNOWN_COLLATION: u16 = 1273;
const ER_BAD_DB_ERROR: u16 = 1049;

/// Extract the server error code from a raw mysql_async error, if it is a server error.
fn server_error_code(error: &mysql_async::Error) -> Option<u16> {
    match error {
        mysql_async::Error::Server(e) => Some(e.code),
        _ => None,
    }
}

fn trim_leading_sql_comments(mut query: &str) -> &str {
    loop {
        query = query.trim_start();

        if let Some(comment) = query.strip_prefix("--") {
            query = comment
                .split_once('\n')
                .map(|(_, rest)| rest)
                .unwrap_or_default();
        } else if let Some(comment) = query.strip_prefix('#') {
            query = comment
                .split_once('\n')
                .map(|(_, rest)| rest)
                .unwrap_or_default();
        } else if let Some(comment) = query.strip_prefix("/*") {
            query = comment
                .split_once("*/")
                .map(|(_, rest)| rest)
                .unwrap_or_default();
        } else {
            return query;
        }
    }
}

fn take_sql_keyword(query: &str) -> Option<(&str, &str)> {
    let end = query
        .char_indices()
        .find_map(|(idx, ch)| (!ch.is_ascii_alphabetic()).then_some(idx))
        .unwrap_or(query.len());

    (end > 0).then(|| query.split_at(end))
}

fn is_create_database_statement(query: &str) -> bool {
    let query = trim_leading_sql_comments(query);
    let Some((create, query)) = take_sql_keyword(query) else {
        return false;
    };

    if !create.eq_ignore_ascii_case("CREATE") {
        return false;
    }

    let query = trim_leading_sql_comments(query);
    let Some((object_type, _)) = take_sql_keyword(query) else {
        return false;
    };

    object_type.eq_ignore_ascii_case("DATABASE") || object_type.eq_ignore_ascii_case("SCHEMA")
}

/// Extract the granted roles from `SHOW GRANTS` output. Role grants are the
/// rows without an ON clause, e.g. ``GRANT `r1`@`%`,`r2`@`%` TO `u`@`h` ``.
fn granted_roles(grants: &[String]) -> Vec<String> {
    grants
        .iter()
        .filter(|g| !g.contains(" ON "))
        .filter_map(|g| {
            let rest = g.strip_prefix("GRANT ")?;
            let (roles, _) = rest.split_once(" TO ")?;
            Some(roles.split(',').map(|r| r.trim().to_string()))
        })
        .flatten()
        .collect()
}

/// One row of a shallow cache entry. Entries are keyed per results charset and filled from
/// results the upstream converted into that charset. Text values are stored as canonical UTF-8
/// [`DfValue`]s and encoded back into the key's charset when served.
#[derive(Debug)]
pub enum CacheEntry {
    Text(Vec<DfValue>),
    Binary(Vec<DfValue>),
}

impl SizeOf for CacheEntry {
    fn deep_size_of(&self) -> usize {
        std::mem::size_of::<Self>()
            + match self {
                Self::Text(values) | Self::Binary(values) => values.deep_size_of(),
            }
    }

    fn size_is_empty(&self) -> bool {
        match self {
            Self::Text(values) | Self::Binary(values) => values.is_empty(),
        }
    }
}

impl ContentHash for CacheEntry {
    fn content_hash(&self) -> u64 {
        match self {
            Self::Text(values) => hash(&(0u8, values)),
            Self::Binary(values) => hash(&(1u8, values)),
        }
    }
}

/// Indicates the minimum upstream server version that we currently support. Used to error out
/// during connection phase if the version for the upstream server is too low.
const MIN_UPSTREAM_MAJOR_VERSION: u16 = 5;
const MIN_UPSTREAM_MINOR_VERSION: u16 = 7;

fn dt_to_value_params(dt: &[DfValue]) -> ReadySetResult<Vec<mysql_async::Value>> {
    dt.iter().map(|v| v.try_into()).collect()
}

/// Convert an upstream wire value to the [`DfValue`] stored in a shallow cache entry. Values of
/// text columns are decoded from the column's charset to UTF-8, so entries store canonical text
/// regardless of the charset the upstream converted the result into. Values of binary columns
/// (charset 63) are kept as raw bytes.
fn cache_df_value(col: &mysql_async::Value, column_charset: u16) -> io::Result<DfValue> {
    if let mysql_async::Value::Bytes(bytes) = col {
        let encoding = Encoding::from_mysql_collation_id(column_charset);
        if !matches!(encoding, Encoding::Binary) {
            return encoding.decode(bytes).map(DfValue::from).map_err(|e| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("failed decoding {col:?} as {encoding}: {e}"),
                )
            });
        }
    }
    col.try_into().map_err(|_| {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("failed converting {col:?} to DfValue"),
        )
    })
}

/// The rows of an upstream read, streamed from the connection as they are consumed.
pub enum ReadResultStream<'a> {
    Text(mysql_async::QueryResult<'a, 'static, mysql_async::TextProtocol>),
    Binary(mysql_async::QueryResult<'a, 'static, mysql_async::BinaryProtocol>),
}

impl fmt::Debug for ReadResultStream<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            ReadResultStream::Text(_) => "Text",
            ReadResultStream::Binary(_) => "Binary",
        })
    }
}

impl<'a> From<mysql_async::QueryResult<'a, 'static, mysql_async::TextProtocol>>
    for ReadResultStream<'a>
{
    fn from(r: mysql_async::QueryResult<'a, 'static, mysql_async::TextProtocol>) -> Self {
        ReadResultStream::Text(r)
    }
}

impl<'a> From<mysql_async::QueryResult<'a, 'static, mysql_async::BinaryProtocol>>
    for ReadResultStream<'a>
{
    fn from(r: mysql_async::QueryResult<'a, 'static, mysql_async::BinaryProtocol>) -> Self {
        ReadResultStream::Binary(r)
    }
}

#[derive(Debug)]
pub enum QueryResult<'a> {
    WriteResult {
        num_rows_affected: u64,
        // This field refers to the auto-increment ID that was generated for the most recent
        // INSERT operation on a table with an auto-incrementing primary key.
        // If no auto-increment column was involved, this value will be 0.
        last_inserted_id: u64,
        status_flags: StatusFlags,
        warnings: u16,
        /// The OK packet's human readable trailer, such as the `Records: 3  Duplicates: 2
        /// Warnings: 2` summary of a multi-row INSERT.
        info: Box<[u8]>,
        /// The GTIDs the OK packet reports for the transaction the statement committed.
        session_gtids: Option<Box<[u8]>>,
    },
    ReadResult {
        stream: ReadResultStream<'a>,
        columns: Arc<[Column]>,
    },
    Command {
        status_flags: StatusFlags,
        warnings: u16,
        /// The GTIDs the OK packet reports for the transaction the command committed.
        session_gtids: Option<Box<[u8]>>,
    },
}

impl UpstreamDestination for QueryResult<'_> {
    fn destination(&self) -> QueryDestination {
        QueryDestination::Upstream
    }
}

impl<'a> QueryResult<'a> {
    /// Process the query result, writing it to the given writer and optionally caching it. A
    /// cache fill comes back still open, with the warning count the statement raised, so the
    /// caller can attach the warnings once this result no longer borrows the connection.
    ///
    /// `status_flags_override` replaces the flags mysql-async extracted from the upstream
    /// response packets, which can be garbage (e.g. due to PREPARE_Response mis-parsing). It
    /// should be the "base" flags; mysql-srv will OR in `SERVER_MORE_RESULTS_EXISTS` when
    /// appropriate. It is only `None` on the cache refresh path, which has no client writer.
    ///
    /// `results_encoding` is the results charset of the session (or, on a refresh, of the entry
    /// being refreshed), which the upstream connection's `character_set_results` mirrors. Shallow
    /// cache entries are keyed per results charset and filled from results the upstream converted
    /// into that charset. Cached copies of text values are decoded to UTF-8 and encoded back into
    /// the key's charset when served.
    pub async fn process<S>(
        self,
        writer: Option<QueryResultWriter<'_, S>>,
        mut cache: Option<CacheInsertGuard<readyset_adapter::shallow_key::ShallowKey, CacheEntry>>,
        status_flags_override: Option<StatusFlags>,
        results_encoding: Encoding,
    ) -> io::Result<Option<PendingFill<CacheEntry>>>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        match self {
            QueryResult::Command {
                status_flags,
                warnings,
                ..
            } => {
                let Some(writer) = writer else {
                    return Ok(None);
                };
                let flags = status_flags_override.unwrap_or(status_flags);
                let rw = writer.start(&[]).await?;
                rw.set_status_flags(flags)
                    .set_warnings(warnings)
                    .finish()
                    .await?;
                Ok(None)
            }
            QueryResult::WriteResult {
                num_rows_affected,
                last_inserted_id,
                status_flags,
                warnings,
                info,
                ..
            } => {
                let Some(writer) = writer else {
                    return Ok(None);
                };
                let flags = status_flags_override.unwrap_or(status_flags);
                write_query_results(
                    Ok((num_rows_affected, last_inserted_id)),
                    writer,
                    Some(flags),
                    warnings,
                    &info,
                )
                .await?;
                Ok(None)
            }
            QueryResult::ReadResult {
                mut stream,
                columns,
            } => {
                let is_binary = matches!(stream, ReadResultStream::Binary(_));

                // Cache entries store text values as UTF-8 DfValues, decoded from the charset
                // each column's metadata reports. Skip filling the cache when that isn't
                // possible: a `binary` results charset suppresses the upstream's conversion to
                // a known charset, and an unsupported column charset can't be decoded.
                if matches!(results_encoding, Encoding::Binary | Encoding::OtherMySql(_))
                    || columns.iter().any(|c| {
                        matches!(
                            Encoding::from_mysql_collation_id(c.character_set()),
                            Encoding::OtherMySql(_)
                        )
                    })
                {
                    cache = None;
                }

                let formatted_cols = columns
                    .iter()
                    .map(|c| mysql_srv::Column::from_mysql(c, results_encoding))
                    .collect::<Vec<_>>();
                let mut rw = if let Some(writer) = writer {
                    Some(writer.start(&formatted_cols).await?)
                } else {
                    None
                };

                loop {
                    let row = match stream.next().await {
                        Ok(Some(row)) => row,
                        Ok(None) => break,
                        Err(err) => {
                            if let Some(rw) = rw {
                                return handle_error!(Error::MySql(err), rw).map(|()| None);
                            } else {
                                return Err(io::Error::other(format!("MySQL error: {err:?}")));
                            }
                        }
                    };

                    let mut copy = cache
                        .as_ref()
                        .map(|_| Vec::with_capacity(row.columns_ref().len()));
                    for i in 0..row.columns_ref().len() {
                        let col = row.as_ref(i).expect("Must match column number");

                        if let Some(ref mut copy) = copy {
                            copy.push(cache_df_value(col, row.columns_ref()[i].character_set())?);
                        }

                        if let Some(ref mut rw) = rw {
                            rw.write_col(col)?;
                        }
                    }

                    if let Some(ref mut rw) = rw {
                        rw.end_row().await?;
                    }

                    if let (Some(cache), Some(copy)) = (cache.as_mut(), copy) {
                        let entry = if is_binary {
                            CacheEntry::Binary(copy)
                        } else {
                            CacheEntry::Text(copy)
                        };
                        cache.push(entry);
                    }
                }

                let warnings = stream.warnings();
                if let Some(mut rw) = rw {
                    if let Some(flags) = status_flags_override {
                        rw = rw.set_status_flags(flags);
                    }
                    rw.set_warnings(warnings).finish().await?;
                }

                Ok(cache.map(|mut cache| {
                    cache.set_metadata(QueryMetadata::MySql(MySqlMetadata {
                        columns: Arc::clone(&columns),
                        columns_encoding: results_encoding,
                    }));
                    PendingFill {
                        cache,
                        warnings,
                        encoding: results_encoding,
                    }
                }))
            }
        }
    }
}

#[async_trait]
impl Refresh for QueryResult<'_> {
    type Entry = CacheEntry;

    async fn refresh(
        self,
        cache: CacheInsertGuard<readyset_adapter::shallow_key::ShallowKey, Self::Entry>,
    ) -> io::Result<Option<PendingFill<CacheEntry>>> {
        let encoding = cache
            .key()
            .map(|k| results_encoding(&k.vars))
            .unwrap_or(Encoding::Utf8);
        self.process(
            None::<QueryResultWriter<'_, tokio::net::TcpStream>>,
            Some(cache),
            None, // No status flags override for cache refresh (no client writer)
            encoding,
        )
        .await
    }
}

/// A connector to an underlying mysql store. This is really just a wrapper for the mysql crate.
pub struct MySqlUpstream {
    conn: Conn,
    prepared_statements: HashMap<StatementID, mysql_async::Statement>,
    /// Whether the session has asked the upstream to report the GTIDs of its commits. A reset
    /// of the session undoes that.
    tracks_gtids: bool,
}

#[derive(Debug, Clone)]
pub struct StatementMeta {
    /// Metadata about the query parameters for this statement
    pub params: Vec<Column>,
    /// Metadata about the types of the columns in the rows returned by this statement
    pub schema: Vec<Column>,
}

impl ReadResultStream<'_> {
    async fn next(&mut self) -> mysql_async::Result<Option<Row>> {
        match self {
            ReadResultStream::Text(r) => r.next().await,
            ReadResultStream::Binary(r) => r.next().await,
        }
    }

    /// The warning count from the OK packet that terminates the rows, so meaningful once
    /// [`next`](Self::next) has returned `None`.
    fn warnings(&self) -> u16 {
        match self {
            ReadResultStream::Text(r) => r.warnings(),
            ReadResultStream::Binary(r) => r.warnings(),
        }
    }
}

macro_rules! handle_query_result {
    ($result:expr) => {{
        let columns = ($result).columns().ok_or_else(|| {
            ReadySetError::Internal("The mysql_async result was already consumed".to_string())
        })?;

        if columns.len() > 0 {
            Ok(QueryResult::ReadResult {
                stream: $result.into(),
                columns,
            })
        } else {
            // Kinda sad that can't get status from conn, since it is mutably borrowed above
            let resultset = $result.stream_and_drop::<Row>().await?.ok_or_else(|| {
                ReadySetError::Internal("The mysql_async result has no resultsets".to_string())
            })?;

            let ok_packet = resultset.ok_packet().ok_or_else(|| {
                ReadySetError::Internal("The mysql_async result has no ok packet".to_string())
            })?;
            Ok(QueryResult::WriteResult {
                num_rows_affected: ok_packet.affected_rows(),
                last_inserted_id: ok_packet.last_insert_id().unwrap_or(0),
                status_flags: ok_packet.status_flags(),
                warnings: ok_packet.warnings(),
                info: ok_packet.info_ref().unwrap_or_default().into(),
                session_gtids: session_gtids(ok_packet),
            })
        }
    }};
}

impl MySqlUpstream {
    async fn query_without_default_database<'a>(
        query: &'a str,
        opts: &Opts,
    ) -> Result<QueryResult<'a>, Error> {
        let mut conn =
            Conn::new(OptsBuilder::from_opts(opts.clone()).db_name(None::<String>)).await?;

        let result = conn.query_iter(query).await?;
        let columns = result.columns().ok_or_else(|| {
            ReadySetError::Internal("The mysql_async result was already consumed".to_string())
        })?;

        if columns.len() > 0 {
            internal!("CREATE DATABASE/SCHEMA returned an unexpected result set");
        }

        let resultset = result.stream_and_drop::<Row>().await?.ok_or_else(|| {
            ReadySetError::Internal("The mysql_async result has no resultsets".to_string())
        })?;

        Ok(QueryResult::WriteResult {
            num_rows_affected: resultset.affected_rows(),
            last_inserted_id: resultset.last_insert_id().unwrap_or(0),
            status_flags: resultset
                .ok_packet()
                .ok_or_else(|| {
                    ReadySetError::Internal("The mysql_async result has no ok packet".to_string())
                })?
                .status_flags(),
        })
    }

    async fn connect_inner(
        upstream_config: UpstreamConfig,
        database: Option<&str>,
        username: Option<String>,
        password: Option<String>,
        interactive: bool,
    ) -> Result<(Conn, HashMap<StatementID, mysql_async::Statement>), Error> {
        let server = upstream_config
            .preferred_upstream_server()
            .ok_or(ReadySetError::InvalidUpstreamDatabase)?;

        let mut builder = {
            let opts = Opts::from_url(server.raw_url())
                .map_err(|e: UrlError| Error::MySql(mysql_async::Error::Url(e)))?;
            OptsBuilder::from_opts(opts)
                .stmt_cache_size(0)
                .prefer_socket(false)
        };

        let ssl_opts = get_mysql_tls_config(&ServerCertVerification::from(&upstream_config).await?);
        if let Some(ssl_opts) = ssl_opts {
            builder = builder.ssl_opts(ssl_opts);
        }

        if let Some(database) = database {
            builder = builder.db_name(Some(database));
        }
        if let Some(username) = username {
            builder = builder.user(Some(username));
        }
        if let Some(password) = password {
            builder = builder.pass(Some(password));
        }
        if let Some(program_name) = upstream_config.program_name.as_deref() {
            builder = builder.connect_attributes(HashMap::from([(
                "_program_name".to_string(),
                program_name.to_string(),
            )]));
        }
        // Mirror the client's CLIENT_INTERACTIVE capability so the upstream session honors
        // interactive_timeout rather than wait_timeout when the client is interactive.
        if interactive {
            builder = builder.add_capability(CapabilityFlags::CLIENT_INTERACTIVE);
        }
        // Lets the upstream report the GTID of each transaction the session commits.
        builder = builder.add_capability(CapabilityFlags::CLIENT_SESSION_TRACK);
        builder = with_startup_settings(builder, system_props(), interactive);
        let opts: Opts = builder.into();
        let span = info_span!(
            "Connecting to MySQL upstream",
            host = %opts.ip_or_hostname(),
            port = %opts.tcp_port(),
            user = %opts.user().unwrap_or("<NO USER>"),
        );
        span.in_scope(|| debug!("Establishing connection"));
        let connect_timeout = upstream_config.upstream_connect_timeout;
        let conn = match tokio::time::timeout(
            connect_timeout,
            Conn::new(OptsBuilder::from_opts(opts.clone())).instrument(span.clone()),
        )
        .await
        {
            Ok(conn) => conn?,
            Err(_) => {
                return Err(Error::ReadySet(ReadySetError::UpstreamConnectionLost(
                    format!(
                        "connecting to {}:{} timed out after {}s",
                        opts.ip_or_hostname(),
                        opts.tcp_port(),
                        connect_timeout.as_secs_f64()
                    ),
                )));
            }
        };

        // Check that the server version is supported.
        let (major, minor, _) = conn.server_version();
        if major < MIN_UPSTREAM_MAJOR_VERSION
            || (major == MIN_UPSTREAM_MAJOR_VERSION && minor < MIN_UPSTREAM_MINOR_VERSION)
        {
            return Err(Error::ReadySet(ReadySetError::UnsupportedServerVersion {
                major,
                minor: minor.to_string(),
                min_major: MIN_UPSTREAM_MAJOR_VERSION,
                min_minor: MIN_UPSTREAM_MINOR_VERSION,
            }));
        }

        span.in_scope(|| debug!("Established connection to upstream"));
        gauge!(metric::CLIENT_UPSTREAM_CONNECTIONS).increment(1.0);
        let prepared_statements = HashMap::new();
        Ok((conn, prepared_statements))
    }

    /// Read a numeric global system variable from the upstream.
    async fn global_variable(&mut self, name: &str) -> Result<Option<usize>, Error> {
        let value: Option<u64> = self
            .conn
            .query_first(format!("SELECT @@GLOBAL.{name}"))
            .await?;
        Ok(value.map(|value| value as usize))
    }

    /// Look up the given session variable's collation in the upstream's
    /// information_schema.COLLATIONS.
    async fn collation_for(&mut self, variable: &str) -> Result<UpstreamCollation, Error> {
        let result: Option<(u16, String, String)> = self
            .conn
            .query_first(format!(
                "SELECT ID, CHARACTER_SET_NAME, COLLATION_NAME \
                 FROM information_schema.COLLATIONS \
                 WHERE COLLATION_NAME = @@{variable}"
            ))
            .await?;
        let Some((id, character_set_name, collation_name)) = result else {
            internal!("@@{variable} value is missing from information_schema.COLLATIONS")
        };
        if !valid_mysql_name(&character_set_name) || !valid_mysql_name(&collation_name) {
            internal!("upstream returned an invalid charset or collation name")
        }
        Ok(UpstreamCollation {
            id,
            character_set_name,
            collation_name,
        })
    }

    /// Run SET NAMES for the given charset and optional collation. Readyset decodes client
    /// bytes and sends UTF-8 statement text upstream, so the upstream's character_set_client
    /// must stay utf8mb4. SET options apply left to right, which lets a trailing assignment
    /// restore it within the same statement.
    async fn set_names(
        &mut self,
        charset: &str,
        collation: Option<&str>,
    ) -> Result<(), mysql_async::Error> {
        let names = match collation {
            Some(collation) => format!("'{charset}' COLLATE '{collation}'"),
            None => format!("'{charset}'"),
        };
        self.conn
            .query_drop(format!(
                "SET NAMES {names}, @@SESSION.character_set_client = 'utf8mb4'"
            ))
            .await
    }

    /// Set the session to the upstream's server default charset and collation and return
    /// what was applied.
    async fn set_server_default_charset(&mut self) -> Result<UpstreamCollation, Error> {
        let default = self.collation_for("collation_server").await?;
        self.set_names(&default.character_set_name, Some(&default.collation_name))
            .await?;
        Ok(default)
    }
}

#[async_trait]
impl UpstreamDatabase for MySqlUpstream {
    type QueryResult<'a> = QueryResult<'a>;
    type StatementMeta = StatementMeta;
    type PrepareData<'a> = ();
    type ExecMeta = ();
    type CacheEntry = CacheEntry;
    type ShallowExecMeta = ();
    type Error = Error;
    const DEFAULT_DB_VERSION: &'static str = "8.0.26-readyset\0";
    const SQL_DIALECT: readyset_sql::Dialect = readyset_sql::Dialect::MySQL;

    async fn connect(
        upstream_config: UpstreamConfig,
        database: Option<&str>,
        username: Option<String>,
        password: Option<String>,
        interactive: bool,
    ) -> Result<Self, Error> {
        let (conn, prepared_statements) =
            Self::connect_inner(upstream_config, database, username, password, interactive).await?;
        Ok(Self {
            conn,
            prepared_statements,
            tracks_gtids: false,
        })
    }

    fn database(&self) -> Option<&str> {
        self.conn.opts().db_name()
    }

    fn version(&self) -> String {
        // The server's version relayed back to the client as the current server version. Most
        // clients will interpret the version numbers and use that to dictate which dialect they
        // send us. Anything after the version can be any text we desire. Additionally, the version
        // string must be null terminated.
        let (major, minor, patch) = self.conn.server_version();
        format!("{major}.{minor}.{patch}-readyset\0")
    }

    async fn reset(&mut self) -> Result<(), Self::Error> {
        self.conn.reset().await?;
        self.tracks_gtids = false;
        Ok(())
    }

    async fn is_connected(&mut self) -> Result<bool, Self::Error> {
        Ok(self.conn.ping().await.is_ok())
    }

    async fn ping(&mut self) -> Result<(), Self::Error> {
        self.conn.ping().await.map_err(Error::MySql)?;
        Ok(())
    }

    async fn change_user(
        &mut self,
        user: &str,
        password: &str,
        database: &str,
    ) -> Result<(), Self::Error> {
        self.conn
            .change_user(
                ChangeUserOpts::default()
                    .with_user(Some(user.to_string()))
                    .with_pass(Some(password.to_string()))
                    .with_db_name(Some(database.to_string())),
            )
            .await
            .map_err(Error::MySql)?;
        self.tracks_gtids = false;
        Ok(())
    }

    async fn can_prepare<S>(&mut self, query: S) -> anyhow::Result<()>
    where
        S: AsRef<str> + Send + Sync,
    {
        self.conn.prep(query.as_ref()).await?;
        Ok(())
    }

    fn is_privilege_error(error: &Self::Error) -> bool {
        matches!(error, Error::MySql(mysql_async::Error::Server(e)) if is_privilege_error(e.code))
    }

    async fn acl_probe(
        &mut self,
        query: &str,
        _n_params: usize,
        as_role: Option<&str>,
    ) -> Result<AclProbeOutcome, Self::Error> {
        if as_role.is_some() {
            internal!("MySQL ACL probes do not support assuming a role");
        }
        // MySQL checks privileges at prepare time, so the prepare is the probe.
        match self.conn.prep(query).await {
            Ok(statement) => {
                self.conn.close(statement).await?;
                Ok(AclProbeOutcome::Authorized)
            }
            Err(mysql_async::Error::Server(ref e)) if is_privilege_error(e.code) => {
                Ok(AclProbeOutcome::Denied)
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn grant_fingerprint(
        &mut self,
        _relations: &[Relation],
        as_role: Option<&str>,
    ) -> Result<u64, Self::Error> {
        if as_role.is_some() {
            internal!("MySQL grant fingerprints do not support assuming a role");
        }
        // The engine reports the session's own effective grants; granted roles
        // are expanded with USING so a change to a role's own privileges flips
        // the hash.
        let mut rows: Vec<String> = self.conn.query("SHOW GRANTS").await?;
        let roles = granted_roles(&rows);
        if !roles.is_empty() {
            let using = roles.join(", ");
            let expanded: Vec<String> = self
                .conn
                .query(format!("SHOW GRANTS FOR CURRENT_USER() USING {using}"))
                .await?;
            rows.extend(expanded);
        }
        Ok(fingerprint_rows(rows))
    }

    async fn assumable_roles(&mut self) -> Result<Vec<String>, Self::Error> {
        // Sessions that issue SET ROLE route off-cache in Phase 1, so the
        // matrix never keys MySQL identities by an assumed role.
        Ok(Vec::new())
    }

    /// Prepares the given query using the mysql connection. Note, queries are prepared on a
    /// per connection basis. They are not universal.
    async fn prepare<'a, 'b, S>(
        &'a mut self,
        query: S,
        _: (),
        statement_type: PreparedStatementType,
    ) -> Result<UpstreamPrepare<Self>, Error>
    where
        S: AsRef<str> + Send + Sync + 'a,
    {
        if matches!(statement_type, PreparedStatementType::Unnamed) {
            unsupported!("MySQL does not support unnamed prepared statements");
        }

        let statement = self.conn.prep(query.as_ref()).await?;
        if let Some(old_stmt) = self
            .prepared_statements
            .insert(statement.id(), statement.clone())
        {
            self.conn.close(old_stmt).await?;
        }
        Ok(UpstreamPrepare {
            statement_id: statement.id(),
            meta: StatementMeta {
                params: statement.params().to_owned(),
                schema: statement.columns().to_vec(),
            },
        })
    }

    async fn execute<'a>(
        &'a mut self,
        id: &UpstreamStatementId,
        params: &[DfValue],
        _exec_meta: &Self::ExecMeta,
    ) -> Result<Self::QueryResult<'a>, Error> {
        let params = dt_to_value_params(params)?;

        let result = self
            .conn
            .exec_iter(
                self.prepared_statements.get(id).ok_or(Error::ReadySet(
                    ReadySetError::PreparedStatementMissing { statement_id: *id },
                ))?,
                params,
            )
            .await?;
        handle_query_result!(result)
    }

    async fn remove_statement(&mut self, statement_id: DeallocateId) -> Result<(), Self::Error> {
        match statement_id {
            DeallocateId::Numeric(id) => match self.prepared_statements.remove(&id) {
                Some(statement) => self.conn.close(statement).await?,
                None => {
                    // It's highly unlikely that a numeric statement id was _not_
                    // prepared via the mysql wire protocol (COM_STMT_PREPARE), but
                    // send it to the upstream for completeness and let mysql complain
                    // if the id is not found.
                    self.conn
                        .query_drop(format!("DEALLOCATE PREPARE {id}"))
                        .await?;
                }
            },
            DeallocateId::Named(name) => {
                self.conn
                    .query_drop(format!("DEALLOCATE PREPARE {name}"))
                    .await?
            }
            DeallocateId::All => {
                unsupported!("MySQL does not support a DEALLOCATE ALL behavior");
            }
        }

        Ok(())
    }

    async fn set_session_variables(
        &mut self,
        vars: &[(&str, Option<&Literal>)],
    ) -> Result<(), Self::Error> {
        if vars.is_empty() {
            return Ok(());
        }
        if vars.iter().any(|(name, _)| !valid_mysql_name(name)) {
            internal!("invalid MySQL session variable name")
        }
        let assignments = vars
            .iter()
            .map(|(name, value)| match value {
                Some(value) => format!("{name} = {}", value.display(Dialect::MySQL)),
                None => format!("{name} = DEFAULT"),
            })
            .join(", ");
        self.conn
            .query_drop(format!("SET SESSION {assignments}"))
            .await?;
        Ok(())
    }

    async fn set_connection_charset(
        &mut self,
        charset: &str,
        collation: &str,
    ) -> Result<Option<UpstreamCollation>, Self::Error> {
        if !valid_mysql_name(charset) || !valid_mysql_name(collation) {
            internal!("invalid MySQL charset or collation name")
        }
        match self.set_names(charset, Some(collation)).await {
            Ok(()) => return Ok(None),
            Err(e) if server_error_code(&e) == Some(ER_UNKNOWN_COLLATION) => {
                debug!(
                    charset,
                    collation, "upstream rejected collation, using charset default"
                );
                match self.set_names(charset, None).await {
                    Ok(()) => return Ok(Some(self.collation_for("collation_connection").await?)),
                    Err(e)
                        if matches!(
                            server_error_code(&e),
                            Some(ER_UNKNOWN_COLLATION | ER_UNKNOWN_CHARACTER_SET)
                        ) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            Err(e) if server_error_code(&e) == Some(ER_UNKNOWN_CHARACTER_SET) => {
                // Pre-8.0 upstreams know the utf8mb3 charset only by its legacy name, so retry
                // with that before giving up on the requested charset.
                if let Some((charset, collation)) = legacy_utf8mb3_names(charset, collation) {
                    debug!(
                        charset,
                        collation, "upstream rejected charset, retrying with legacy names"
                    );
                    match self.set_names(charset, Some(&collation)).await {
                        Ok(()) => {
                            return Ok(Some(self.collation_for("collation_connection").await?))
                        }
                        Err(e)
                            if matches!(
                                server_error_code(&e),
                                Some(ER_UNKNOWN_COLLATION | ER_UNKNOWN_CHARACTER_SET)
                            ) => {}
                        Err(e) => return Err(e.into()),
                    }
                }
            }
            Err(e) => return Err(e.into()),
        }
        debug!(charset, collation, "using server default charset");
        self.set_server_default_charset().await.map(Some)
    }

    async fn query<'a>(&'a mut self, query: &'a str) -> Result<Self::QueryResult<'a>, Error> {
        let has_default_database = self.database().is_some();
        let opts = self.conn.opts().clone();

        match self.conn.query_iter(query).await {
            Ok(result) => handle_query_result!(result),
            Err(e)
                if server_error_code(&e) == Some(ER_BAD_DB_ERROR)
                    && has_default_database
                    && is_create_database_statement(query) =>
            {
                debug!("retrying CREATE DATABASE/SCHEMA without a default database");
                Self::query_without_default_database(query, &opts).await
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn query_ext<'a>(
        &'a mut self,
        query: &'a str,
        _exec_meta: &Self::ExecMeta,
    ) -> Result<Self::QueryResult<'a>, Error> {
        self.query(query).await
    }

    // MySQL does not have a separation of Simple/Extended query protocols like Postgres does.
    async fn simple_query<'a>(
        &'a mut self,
        _query: &'a str,
    ) -> Result<Self::QueryResult<'a>, Error> {
        unsupported!("MySQL does not have a simple_query protocol");
    }

    async fn start_tx<'a>(&'a mut self, query: &'a str) -> Result<Self::QueryResult<'a>, Error> {
        self.conn.query_drop(query).await?;

        Ok(QueryResult::Command {
            status_flags: self.conn.status(),
            warnings: self.conn.get_warnings(),
            session_gtids: None,
        })
    }

    async fn commit<'a>(
        &'a mut self,
        stmt: &CommitStatement,
    ) -> Result<Self::QueryResult<'a>, Error> {
        let result = self.conn.query_iter(stmt.to_string()).await?;
        result.drop_result().await?;

        Ok(QueryResult::Command {
            status_flags: self.conn.status(),
            warnings: self.conn.get_warnings(),
            session_gtids: self.conn.last_ok_packet().and_then(session_gtids),
        })
    }

    async fn rollback<'a>(
        &'a mut self,
        stmt: &RollbackStatement,
    ) -> Result<Self::QueryResult<'a>, Error> {
        let query = stmt.display(Dialect::MySQL).to_string();
        let result = self.conn.query_iter(query).await?;
        result.drop_result().await?;

        Ok(QueryResult::Command {
            status_flags: self.conn.status(),
            warnings: self.conn.get_warnings(),
            session_gtids: None,
        })
    }

    async fn track_committed_writes(&mut self) {
        // The upstream takes the setting only outside a transaction, so a session that starts to
        // hold its writes inside one asks once that transaction has ended.
        let in_trx = (self.conn.status()).contains(StatusFlags::SERVER_STATUS_IN_TRANS);
        if !self.tracks_gtids && !in_trx {
            track_own_gtids(&mut self.conn).await;
            // An upstream that refuses is not asked again until the session is reset.
            self.tracks_gtids = true;
        }
    }

    fn committed_write(result: Option<&Self::QueryResult<'_>>) -> CommittedWrite {
        let session_gtids = match result {
            Some(QueryResult::WriteResult { session_gtids, .. })
            | Some(QueryResult::Command { session_gtids, .. }) => session_gtids,
            Some(QueryResult::ReadResult { .. }) | None => return CommittedWrite::NotTracked,
        };
        let Some(session_gtids) = session_gtids else {
            return CommittedWrite::NotTracked;
        };
        match GtidSet::parse_session_track(session_gtids) {
            Ok(gtids) => CommittedWrite::At(WritePosition::Gtids(gtids)),
            Err(error) => {
                warn!(%error, "Failed to read the GTIDs the upstream reported for a commit");
                CommittedWrite::NotTracked
            }
        }
    }

    async fn fetch_warnings(&mut self, encoding: Encoding) -> Result<Vec<Warning>, Error> {
        let rows: Vec<(Vec<u8>, u32, Vec<u8>)> = self.conn.query("SHOW WARNINGS").await?;
        rows.into_iter()
            .map(|(level, code, message)| {
                Ok(Warning {
                    level: encoding.decode(&level)?,
                    code,
                    message: encoding.decode(&message)?,
                })
            })
            .collect()
    }

    async fn schema_search_path(&mut self) -> Result<Vec<SqlIdentifier>, Self::Error> {
        Ok(self.database().into_iter().map(|s| s.into()).collect())
    }

    async fn set_schema_search_path(&mut self, path: &[SqlIdentifier]) -> Result<(), Self::Error> {
        let database = match path {
            [] => internal!("Cannot set empty schema search path in MySQL"),
            [_, _, ..] => internal!("MySQL only supports using a single database at a time"),
            [db] => db,
        };

        let query = format!("USE {}", Dialect::MySQL.quote_identifier(database));
        debug!(%query, "Setting database on upstream");
        self.conn.query_drop(&query).await?;
        Ok(())
    }

    async fn timezone_name(&mut self) -> Result<SqlIdentifier, Self::Error> {
        Ok(DEFAULT_TIMEZONE_NAME.into())
    }

    async fn lower_case_table_names(&mut self) -> Result<bool, Self::Error> {
        let Some(v) = self.global_variable("lower_case_table_names").await? else {
            internal!("upstream is missing lower_case_table_names system variable");
        };
        match v {
            0 => Ok(false),
            1 | 2 => Ok(true),
            v => {
                error!("lower_case_table_names value {} is unsupported", v);
                Ok(false)
            }
        }
    }

    async fn lower_case_database_names(&mut self) -> Result<bool, Self::Error> {
        self.lower_case_table_names().await
    }

    async fn group_concat_max_len(&mut self) -> Result<usize, Self::Error> {
        let Some(value) = self.global_variable("group_concat_max_len").await? else {
            internal!("upstream is missing group_concat_max_len system variable");
        };
        Ok(value)
    }

    async fn server_default_collation(&mut self) -> Result<Option<UpstreamCollation>, Self::Error> {
        Ok(Some(self.collation_for("collation_server").await?))
    }

    async fn max_allowed_packet(&mut self) -> Result<Option<usize>, Self::Error> {
        self.global_variable("max_allowed_packet").await
    }

    async fn wait_timeout(&mut self) -> Result<Option<usize>, Self::Error> {
        self.global_variable("wait_timeout").await
    }

    async fn interactive_timeout(&mut self) -> Result<Option<usize>, Self::Error> {
        self.global_variable("interactive_timeout").await
    }

    async fn initial_session_variables(
        &mut self,
    ) -> Result<BTreeMap<String, Literal>, Self::Error> {
        let collation = self.collation_for(COLLATION_CONNECTION).await?;
        Ok(BTreeMap::from([(
            COLLATION_CONNECTION.to_string(),
            Literal::from(collation.collation_name),
        )]))
    }

    async fn shallow_exec_meta(
        &mut self,
        _meta: &Self::ExecMeta,
    ) -> Result<Self::ShallowExecMeta, Self::Error> {
        Ok(())
    }

    fn is_meta_compatible(cache: &Self::CacheEntry) -> bool {
        matches!(cache, CacheEntry::Binary(_))
    }
}

fn valid_mysql_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// The GTIDs `ok` reports for the transaction it committed, if the session tracks them. Session
/// state that fails to parse carries none.
fn session_gtids(ok: &OkPacket<'_>) -> Option<Box<[u8]>> {
    ok.session_state_info()
        .ok()?
        .iter()
        .find(|state| state.data_type() == SessionStateType::SESSION_TRACK_GTIDS)
        .map(|state| state.data_ref().into())
}

/// Has the upstream report the GTID of each transaction the session commits, which a held write
/// waits for. A session whose upstream refuses keeps working, without its writes tracked.
async fn track_own_gtids(conn: &mut Conn) {
    if let Err(error) = conn
        .query_drop("SET SESSION session_track_gtids = OWN_GTID")
        .await
    {
        debug!(%error, "The upstream does not report the GTIDs of the session's commits");
    }
}

/// Apply settings read from the upstream at startup, so mysql_async does not query them again on
/// every connect. Interactive sessions get `interactive_timeout`, as the upstream assigns it.
fn with_startup_settings(
    mut builder: OptsBuilder,
    props: &UpstreamSystemProperties,
    interactive: bool,
) -> OptsBuilder {
    if props.max_allowed_packet.is_some() {
        builder = builder.max_allowed_packet(props.max_allowed_packet);
    }
    let wait_timeout = if interactive {
        props.interactive_timeout
    } else {
        props.wait_timeout
    };
    if wait_timeout.is_some() {
        builder = builder.wait_timeout(wait_timeout);
    }
    builder
}

/// Map the modern utf8mb3 charset and collation names to the legacy "utf8" names, which are
/// the only names pre-8.0 upstreams recognize. Return `None` for other charsets.
fn legacy_utf8mb3_names(charset: &str, collation: &str) -> Option<(&'static str, String)> {
    if charset != "utf8mb3" {
        return None;
    }
    let suffix = collation.strip_prefix("utf8mb3")?;
    Some(("utf8", format!("utf8{suffix}")))
}

impl Drop for MySqlUpstream {
    fn drop(&mut self) {
        gauge!(metric::CLIENT_UPSTREAM_CONNECTIONS).decrement(1.0);
        // Properly close the connection unless this is a test using a single-threaded runtime
        let rt = tokio::runtime::Handle::current();
        if rt.runtime_flavor() != RuntimeFlavor::CurrentThread {
            tokio::task::block_in_place(|| {
                let _ = rt.block_on(self.conn.write_command_data(Command::COM_QUIT, &[]));
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_entry_content_hash() {
        let a = CacheEntry::Text(vec![DfValue::from(1), DfValue::from("x")]);
        let b = CacheEntry::Text(vec![DfValue::from(1), DfValue::from("x")]);
        let c = CacheEntry::Text(vec![DfValue::from(2), DfValue::from("x")]);
        assert_eq!(a.content_hash(), b.content_hash());
        assert_ne!(a.content_hash(), c.content_hash());

        let text = CacheEntry::Text(vec![DfValue::from(1)]);
        let binary = CacheEntry::Binary(vec![DfValue::from(1)]);
        assert_ne!(text.content_hash(), binary.content_hash());
    }

    #[test]
    fn startup_settings_pick_timeout_by_interactive_flag() {
        let props = UpstreamSystemProperties {
            max_allowed_packet: Some(32 * 1024 * 1024),
            wait_timeout: Some(600),
            interactive_timeout: Some(7200),
            ..Default::default()
        };
        let opts: Opts = with_startup_settings(OptsBuilder::default(), &props, false).into();
        assert_eq!(opts.max_allowed_packet(), Some(32 * 1024 * 1024));
        assert_eq!(opts.wait_timeout(), Some(600));
        let opts: Opts = with_startup_settings(OptsBuilder::default(), &props, true).into();
        assert_eq!(opts.wait_timeout(), Some(7200));
    }

    #[test]
    fn granted_roles_skips_privilege_grants() {
        let grants = vec![
            "GRANT USAGE ON *.* TO `alice`@`%`".to_string(),
            "GRANT SELECT ON `db`.`t` TO `alice`@`%`".to_string(),
            "GRANT `r1`@`%`,`r2`@`%` TO `alice`@`%`".to_string(),
        ];
        assert_eq!(granted_roles(&grants), vec!["`r1`@`%`", "`r2`@`%`"]);
    }

    #[test]
    fn granted_roles_empty_without_role_grants() {
        let grants = vec!["GRANT SELECT ON `db`.`t` TO `alice`@`%`".to_string()];
        assert!(granted_roles(&grants).is_empty());
    }

    #[test]
    fn privilege_error_codes() {
        for code in [1044, 1142, 1143, 1227, 1370] {
            assert!(is_privilege_error(code));
        }
        // Connect-phase and transient errors are not privilege denials.
        for code in [1045, 1049, 1064, 2006] {
            assert!(!is_privilege_error(code));
        }
    }

    #[test]
    fn mysql_names_must_be_plain_identifiers() {
        assert!(valid_mysql_name("utf8mb4_0900_ai_ci"));
        assert!(!valid_mysql_name(""));
        assert!(!valid_mysql_name("utf8mb4'"));
        assert!(!valid_mysql_name("utf8mb4; SELECT 1"));
    }

    #[test]
    fn utf8mb3_names_map_to_legacy_utf8() {
        assert_eq!(
            legacy_utf8mb3_names("utf8mb3", "utf8mb3_general_ci"),
            Some(("utf8", "utf8_general_ci".to_string()))
        );
        assert_eq!(legacy_utf8mb3_names("utf8mb4", "utf8mb4_general_ci"), None);
        assert_eq!(legacy_utf8mb3_names("utf8mb3", "latin1_swedish_ci"), None);
    }
}
