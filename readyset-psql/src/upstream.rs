use std::collections::BTreeMap;
use std::fmt::Debug;
use std::mem::{size_of, size_of_val};
use std::ops::Range;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use fallible_iterator::FallibleIterator;
use futures::{StreamExt, TryStreamExt};
use metrics::gauge;
use postgres_native_tls::MakeTlsConnector;
use postgres_types::Kind;
use tokio::task::JoinHandle;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::Type;
use tokio_postgres::{
    Client, Config, GenericResult, ResultStream, Row, RowStream, SimpleQueryMessage,
    SimpleQueryStream, Statement,
};
use tokio_postgres::{OwnedField, SimpleColumn};
use tracing::{debug, info_span};
use tracing_futures::Instrument;

use database_utils::DEFAULT_POSTGRES_DB_NAME;
use database_utils::tls::{ServerCertVerification, get_tls_connector};
use psql_srv::{Column, TransferFormat};
use readyset_adapter::upstream_database::{
    AclProbeOutcome, PendingFill, Refresh, UpstreamDestination, UpstreamStatementId,
    fingerprint_rows,
};
use readyset_adapter::{UpstreamConfig, UpstreamDatabase, UpstreamPrepare};
use readyset_adapter_types::{DeallocateId, PreparedStatementType};
use readyset_data::DfValue;
use readyset_errors::{ReadySetError, ReadySetResult, internal_err, invariant_eq, unsupported};
use readyset_shallow::{CacheInsertGuard, ContentHash, PostgreSqlMetadata, QueryMetadata};
use readyset_sql::ast::{
    CommitStatement, Literal, PostgresParameterValue, PostgresParameterValueInner, Relation,
    RollbackStatement, SessionAuthorizationValue, SetPostgresParameter, SetPostgresParameterValue,
    SetSessionAuthorization, SetStatement, SqlIdentifier,
};
use readyset_sql::{Dialect, DialectDisplay};
use readyset_util::SizeOf;
use readyset_util::hash::hash;
use replication_offset::postgres::{Lsn, WRITE_MARKER_PREFIX};

use crate::Error;
use crate::resultset::{Resultset, copy_simple_query_message, postgres_metadata};

/// Indicates the minimum upstream server version that we currently support. Used to error out
/// during connection phase if the version for the upstream server is too low.
const MIN_UPSTREAM_MAJOR_VERSION: u16 = 13;
const MIN_UPSTREAM_MINOR_VERSION: u16 = 0;

/// The first major version whose logical replication stream carries logical decoding messages.
const MIN_WRITE_MARKER_MAJOR_VERSION: u16 = 14;
/// The first major version that can flush a logical decoding message as it emits it.
const MIN_FLUSHED_MESSAGE_MAJOR_VERSION: u16 = 17;

/// The statement that emits a write marker on an upstream of major version `major`, or `None`
/// when that version's replication stream does not carry such markers.
fn write_marker_query(major: u16) -> Option<String> {
    if major < MIN_WRITE_MARKER_MAJOR_VERSION {
        return None;
    }
    // An unflushed marker stays out of the replication stream until the next WAL flush. Before
    // the flush argument exists, a transactional marker gets its flush from a local commit.
    Some(if major >= MIN_FLUSHED_MESSAGE_MAJOR_VERSION {
        format!("SELECT pg_logical_emit_message(false, '{WRITE_MARKER_PREFIX}', '', true)")
    } else {
        format!(
            "SET synchronous_commit = local; \
             SELECT pg_logical_emit_message(true, '{WRITE_MARKER_PREFIX}', '')"
        )
    })
}

/// Session variables whose starting values the upstream reports when a connection opens, and
/// that change cached results.
const REPORTED_SESSION_VARIABLES: [&str; 3] =
    ["DateStyle", "IntervalStyle", "standard_conforming_strings"];

/// Whether an ACL probe error is the engine withholding the statement from this
/// identity. INSUFFICIENT_PRIVILEGE covers both the statement's permission check
/// and a SET ROLE the session may not assume (A7/A16). A name that does not
/// resolve counts too: without USAGE on a schema its objects are invisible
/// rather than forbidden, so an identity that cannot reach the cache's relations
/// arrives here. A genuinely dropped relation also reads as a denial, which
/// withholds the cache until the grant fingerprint flips it back.
fn probe_denies(code: &SqlState) -> bool {
    matches!(
        *code,
        SqlState::INSUFFICIENT_PRIVILEGE
            | SqlState::UNDEFINED_TABLE
            | SqlState::INVALID_SCHEMA_NAME
    )
}

/// Build the ACL probe script. Postgres defers privilege checks to executor
/// startup, so a bare PREPARE succeeds without any grant; EXPLAIN EXECUTE runs
/// executor startup -- where the permission check lives -- without executing
/// the plan. The transaction is rolled back so the assumed role never outlives
/// the probe, and the prepared statement -- a session object that survives
/// ROLLBACK -- is deallocated explicitly so back-to-back probes on one
/// connection cannot collide.
fn acl_probe_script(query: &str, n_params: usize, as_role: Option<&str>) -> String {
    let mut script = String::from("BEGIN; ");
    if let Some(role) = as_role {
        script.push_str("SET LOCAL ROLE ");
        script.push_str(&Dialect::PostgreSQL.quote_identifier(role).to_string());
        script.push_str("; ");
    }
    script.push_str("PREPARE __readyset_acl_probe AS ");
    script.push_str(query);
    script.push_str("; EXPLAIN EXECUTE __readyset_acl_probe");
    if n_params > 0 {
        script.push('(');
        script.push_str(&vec!["NULL"; n_params].join(", "));
        script.push(')');
    }
    script.push_str("; ROLLBACK; DEALLOCATE ALL;");
    script
}

enum PreparedStatementWrapper {
    // Wraps an actual, live statement that's been prepared on the upstream postgres.
    Named(Statement),
    // Contains the metadata required for executing an unnamed prepared statement
    // against the upstream postgres.
    Unnamed {
        query: String,
        param_types: Vec<Type>,
        metadata: PostgreSqlMetadata,
    },
}

fn statement_metadata(statement: &Statement) -> PostgreSqlMetadata {
    postgres_metadata(
        statement
            .columns()
            .iter()
            .map(|c| (c.name(), c.type_(), c.type_modifier())),
    )
}

/// A connector to an underlying PostgreSQL database
pub struct PostgreSqlUpstream {
    /// This is the underlying (regular) PostgreSQL client
    client: Client,
    /// A tokio task that handles the connection, required by `tokio_postgres` to operate
    _connection_handle: JoinHandle<Result<(), tokio_postgres::Error>>,
    /// Map from prepared statement IDs to prepared statements
    prepared_statements: Vec<Option<PreparedStatementWrapper>>,
    /// ID for the next prepared statement
    statement_id_counter: u32,
    /// The user used to connect to the upstream, if any
    user: Option<String>,

    /// ReadySet-wrapped Postgresql version string, to return to clients
    version: String,
    /// The statement that emits a write marker, on an upstream that supports them
    write_marker_query: Option<String>,
    /// The starting values of session variables that the upstream reported when the connection
    /// opened, by lowercased name.
    reported_session_variables: BTreeMap<String, String>,
}

pub enum QueryResult {
    /// A response to an empty query, i.e., a query with no statement.
    EmptyQueryResponse,
    /// A stream of rows from the upstream database; this is the type returned when executing a
    /// prepared statement.
    Stream {
        // Stashing the first row lets us send a RowDescription before sending data rows
        first_row: Row,
        stream: Pin<Box<ResultStream>>,
    },
    Write {
        num_rows_affected: u64,
    },
    Command {
        tag: String,
    },
    /// A query that returned no rows.  `metadata` is set for prepared statements.
    EmptyResultset {
        tag: String,
        metadata: Option<PostgreSqlMetadata>,
    },
    SimpleQuery(Vec<SimpleQueryMessage>),
    /// A stream of rows from the upstream database; this is the type returned when executing a
    /// simple text query with no parameters.
    SimpleQueryStream {
        // Stashing the first message lets us send a RowDescription before sending data rows
        first_message: SimpleQueryMessage,
        stream: Pin<Box<SimpleQueryStream>>,
    },
    /// A stream of rows from the upstream database; this is the type returned when executing an
    /// unnamed prepared statement (with parameters) over the extended query protocol.
    RowStream {
        // Stashing the first row lets us send a RowDescription before sending data rows
        first_row: Row,
        stream: Pin<Box<RowStream>>,
    },
}

#[derive(Debug)]
pub enum CacheEntry {
    Simple(SimpleQueryMessage),
    DfValue(Vec<DfValue>),
}

impl SizeOf for CacheEntry {
    fn deep_size_of(&self) -> usize {
        let size = match self {
            CacheEntry::Simple(SimpleQueryMessage::Row(row)) => {
                size_of_val(row.fields())
                    + row.body().buffer().len()
                    + size_of::<Option<Range<usize>>>()
                        * row.body().ranges().count().unwrap_or_default()
            }
            CacheEntry::Simple(SimpleQueryMessage::CommandComplete(row)) => {
                size_of::<OwnedField>() * row.fields.as_ref().map(|x| x.len()).unwrap_or_default()
                    + row.tag.len()
            }
            CacheEntry::Simple(SimpleQueryMessage::RowDescription(row)) => {
                size_of::<SimpleColumn>() * row.len()
            }
            CacheEntry::Simple(_) => 0,
            CacheEntry::DfValue(vec) => vec.deep_size_of(),
        };

        size + size_of::<Self>()
    }

    fn size_is_empty(&self) -> bool {
        false
    }
}

impl ContentHash for CacheEntry {
    fn content_hash(&self) -> u64 {
        match self {
            // Hash the raw wire bytes of the row; identical values produce identical bodies.
            CacheEntry::Simple(SimpleQueryMessage::Row(row)) => hash(&(0u8, row.body().buffer())),
            CacheEntry::Simple(SimpleQueryMessage::CommandComplete(cc)) => {
                hash(&(1u8, cc.rows, &cc.tag))
            }
            // Only Row and CommandComplete are ever stored in the cache; see
            // copy_simple_query_message.
            CacheEntry::Simple(_) => unimplemented!("variant is never cached"),
            CacheEntry::DfValue(values) => hash(&(2u8, values)),
        }
    }
}

impl Debug for QueryResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyQueryResponse => write!(f, "EmptyQueryResponse"),
            Self::Stream {
                first_row,
                stream: _,
            } => f
                .debug_struct("Stream")
                .field("first_row", first_row)
                .finish_non_exhaustive(),
            Self::Write { num_rows_affected } => f
                .debug_struct("Write")
                .field("num_rows_affected", num_rows_affected)
                .finish(),
            Self::Command { tag } => f.debug_struct("Command").field("tag", tag).finish(),
            Self::EmptyResultset { tag, metadata } => f
                .debug_struct("EmptyResultset")
                .field("tag", tag)
                .field("metadata", metadata)
                .finish(),
            Self::SimpleQuery(ms) => f.debug_tuple("SimpleQuery").field(ms).finish(),
            Self::SimpleQueryStream {
                first_message,
                stream: _,
            } => f
                .debug_struct("SimpleQueryStream")
                .field("first_message", first_message)
                .finish_non_exhaustive(),
            Self::RowStream {
                first_row,
                stream: _,
            } => f
                .debug_struct("RowStream")
                .field("first_row", first_row)
                .finish_non_exhaustive(),
        }
    }
}

impl UpstreamDestination for QueryResult {}

#[async_trait]
impl Refresh for QueryResult {
    type Entry = CacheEntry;

    async fn refresh(
        self,
        mut cache: CacheInsertGuard<readyset_adapter::shallow_key::ShallowKey, Self::Entry>,
    ) -> std::io::Result<Option<PendingFill<CacheEntry>>> {
        async fn drain_resultset(
            resultset: Resultset,
        ) -> std::io::Result<Option<PendingFill<CacheEntry>>> {
            // Run the stream to trigger cache population.
            resultset
                .try_for_each(|_| async { Ok(()) })
                .await
                .map_err(std::io::Error::other)?;
            Ok(None)
        }

        match self {
            QueryResult::Stream { first_row, stream } => {
                let field_types = first_row
                    .columns()
                    .iter()
                    .map(|c| c.type_().clone())
                    .collect();
                let resultset =
                    Resultset::from_stream(stream, first_row, field_types, Some(cache), None);
                drain_resultset(resultset).await
            }
            QueryResult::RowStream { first_row, stream } => {
                let field_types = first_row
                    .columns()
                    .iter()
                    .map(|c| c.type_().clone())
                    .collect();
                let resultset =
                    Resultset::from_row_stream(stream, first_row, field_types, Some(cache), None);
                drain_resultset(resultset).await
            }
            QueryResult::SimpleQueryStream {
                first_message,
                stream,
            } => {
                let resultset =
                    Resultset::from_simple_query_stream(stream, first_message, Some(cache));
                drain_resultset(resultset).await
            }
            QueryResult::SimpleQuery(ref messages) => {
                for msg in messages {
                    let copied = copy_simple_query_message(msg).map_err(std::io::Error::other)?;
                    cache.push(CacheEntry::Simple(copied));
                }
                cache.set_metadata(QueryMetadata::PostgreSql(Default::default()));
                drop(cache.filled());
                Ok(None)
            }
            QueryResult::EmptyResultset { .. } => {
                if cache.has_metadata() {
                    drop(cache.filled());
                }
                Ok(None)
            }
            x => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                format!("This QueryResult ({x:?}) does not support shallow cache refresh"),
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct StatementMeta {
    /// The types of the query parameters used for this statement
    pub params: Vec<Type>,
    /// Metadata about the types of the columns in the rows returned by this statement
    pub schema: Vec<Column>,
}

/// Convert the given list of parameters for a statement that's being proxied upstream to the format
/// that the upstream database expects, according to the given list of parameter types
///
/// # Invariants
///
/// * `params` and `types` must have the same length
fn convert_params_for_upstream(params: &[DfValue], types: &[Type]) -> ReadySetResult<Vec<DfValue>> {
    invariant_eq!(params.len(), types.len());

    params
        .iter()
        .zip(types)
        .map(|(val, t)| {
            let mut v = val.clone();
            // Convert arrays of enums, which we represent internally as 1-based variant
            // indices, to the representation postgres expects, which is variant labels.
            if let (DfValue::Array(arr), Kind::Array(member_type)) = (&mut v, t.kind()) {
                // Get a mutable reference to the array by ensuring there's only one reference
                // to the underlying array data
                let arr = match Arc::get_mut(arr) {
                    Some(arr) => arr, // there was already only one reference, so just use that
                    None => {
                        // There were other references - we have to clone the underlying array, then
                        // make a fresh Arc, then get a mutable reference to that underlying array
                        v = DfValue::Array(Arc::new((**arr).clone()));
                        match &mut v {
                            DfValue::Array(arr) => Arc::get_mut(arr).expect(
                                "We just made the Arc, so we know we have the only copy of it",
                            ),
                            _ => unreachable!("We just made this, we know it's an Array"),
                        }
                    }
                };

                if let Kind::Enum(variants) = member_type.kind() {
                    for array_elt in arr.values_mut() {
                        if let Some(idx) = array_elt.as_int() {
                            *array_elt = DfValue::from(
                                variants
                                    .get((idx - 1/* indexes are 1-based! */) as usize)
                                    .ok_or_else(|| {
                                        internal_err!(
                                            "Out-of-bounds index {idx} for enum with {} variants",
                                            variants.len()
                                        )
                                    })?
                                    .clone(),
                            )
                        }
                    }
                }
            }

            Ok(v)
        })
        .collect()
}

/// Parse a `search_path` value as the upstream reports it, replacing `$user` with `user`.
fn parse_search_path(raw_search_path: &str, user: Option<&str>) -> Vec<SqlIdentifier> {
    // FIXME This parser is clearly quite primitive.
    raw_search_path
        .split(", ")
        .map(|schema| schema.trim_matches('"'))
        .filter_map(|schema| {
            if schema == "$user" {
                user.map(Into::into)
            } else {
                Some(schema.into())
            }
        })
        .collect()
}

#[async_trait]
impl UpstreamDatabase for PostgreSqlUpstream {
    type StatementMeta = StatementMeta;
    type QueryResult<'a> = QueryResult;
    type PrepareData<'a> = &'a [Type];
    type ExecMeta = [TransferFormat];
    type CacheEntry = CacheEntry;
    type ShallowExecMeta = Vec<TransferFormat>;
    type Error = Error;
    const DEFAULT_DB_VERSION: &'static str = "13.4 (Readyset)";
    const SQL_DIALECT: readyset_sql::Dialect = readyset_sql::Dialect::PostgreSQL;

    async fn connect(
        upstream_config: UpstreamConfig,
        database: Option<&str>,
        username: Option<String>,
        password: Option<String>,
        _interactive: bool,
    ) -> Result<Self, Error> {
        let server = upstream_config
            .preferred_upstream_server()
            .ok_or(ReadySetError::InvalidUpstreamDatabase)?;

        let mut pg_config = Config::from_str(server.raw_url())?;
        match database {
            Some(database) => {
                pg_config.dbname(database);
            }
            // If the client provided no database name, the protocol layer already set the
            // database name to a default value (the username).
            //
            // Internal connections and sessions using the URL's database also come through
            // here.  They do not provide a database name and so use "postgres" as the default
            // database.  Otherwise tokio-postgres would use the username, which database might
            // not exist.
            None if pg_config.get_dbname().is_none() => {
                pg_config.dbname(DEFAULT_POSTGRES_DB_NAME);
            }
            None => {}
        }
        if let Some(username) = username {
            pg_config.user(username);
        }
        if let Some(password) = password {
            pg_config.password(password);
        }
        if let Some(program_name) = upstream_config.program_name.as_deref() {
            pg_config.application_name(program_name);
        }
        let user = pg_config.get_user().map(|s| s.to_owned());

        let verification = ServerCertVerification::from(&upstream_config).await?;
        let connector = get_tls_connector(&verification)?;
        let tls = MakeTlsConnector::new(connector);

        let span = info_span!(
            "Connecting to PostgreSQL upstream",
            host = ?pg_config.get_hosts(),
            port = ?pg_config.get_ports()
        );
        span.in_scope(|| debug!("Establishing connection"));
        let connect_timeout = upstream_config.upstream_connect_timeout;
        let (client, connection) = match tokio::time::timeout(
            connect_timeout,
            pg_config.connect(tls).instrument(span.clone()),
        )
        .await
        {
            Ok(connected) => connected?,
            Err(_) => {
                return Err(Error::ReadySet(ReadySetError::UpstreamConnectionLost(
                    format!(
                        "connecting to {:?}:{:?} timed out after {}s",
                        pg_config.get_hosts(),
                        pg_config.get_ports(),
                        connect_timeout.as_secs_f64()
                    ),
                )));
            }
        };
        let version = connection.parameter("server_version").ok_or_else(|| {
            ReadySetError::Internal("Upstream database failed to send server version".to_string())
        })?;
        let (major, minor) = version
            .split_once('.')
            .ok_or(Error::ReadySet(ReadySetError::UnparseableServerVersion))?;
        let major = major
            .parse()
            .map_err(|_| Error::ReadySet(ReadySetError::UnparseableServerVersion))?;
        let minor: u16 = minor
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect::<String>()
            .parse()
            .map_err(|_| Error::ReadySet(ReadySetError::UnparseableServerVersion))?;

        #[allow(clippy::absurd_extreme_comparisons)]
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
        let version = format!("{version} Readyset");
        let write_marker_query = write_marker_query(major);
        let reported_session_variables = REPORTED_SESSION_VARIABLES
            .iter()
            .filter_map(|&name| {
                let value = connection.parameter(name)?;
                Some((name.to_ascii_lowercase(), value.to_string()))
            })
            .collect();
        let _connection_handle = tokio::spawn(connection);
        span.in_scope(|| debug!("Established connection to upstream"));
        gauge!(metric::CLIENT_UPSTREAM_CONNECTIONS).increment(1.0);

        Ok(Self {
            client,
            _connection_handle,
            prepared_statements: Default::default(),
            statement_id_counter: 0,
            user,
            version,
            write_marker_query,
            reported_session_variables,
        })
    }

    async fn reset(&mut self) -> Result<(), Self::Error> {
        // `DISCARD ALL` drops session-state on this upstream so that a
        // sticky `SET LOCAL` from a previous client cannot leak into
        // the next fill. Required for the RLS shallow cache to remain
        // correct under transaction-mode pooling (Supavisor, PgBouncer):
        // a Postgres backend recycled to a different logical session
        // must not carry forward `request.jwt.claims` from the prior
        // tenant. See open-issues RLS-15.
        self.client.simple_query("DISCARD ALL").await?;
        Ok(())
    }

    async fn is_connected(&mut self) -> Result<bool, Self::Error> {
        Ok(!self.client.simple_query("select 1").await?.is_empty())
    }

    async fn ping(&mut self) -> Result<(), Self::Error> {
        self.client.simple_query("select 1").await?;
        Ok(())
    }

    async fn change_user(
        &mut self,
        _user: &str,
        _password: &str,
        _database: &str,
    ) -> Result<(), Self::Error> {
        unsupported!("Changing user not yet implemented for PostgreSQL")
    }

    // Returns the upstream server's version, with ReadySet's info appended, to indicate to clients
    // that they're going via ReadySet
    fn version(&self) -> String {
        self.version.clone()
    }

    fn reported_session_variables(&self) -> BTreeMap<String, String> {
        self.reported_session_variables.clone()
    }

    async fn can_prepare<S>(&mut self, query: S) -> anyhow::Result<()>
    where
        S: AsRef<str> + Send + Sync,
    {
        self.client.prepare(query.as_ref()).await?;
        Ok(())
    }

    fn is_privilege_error(error: &Self::Error) -> bool {
        matches!(error, Error::PostgreSql(e) if e.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE))
    }

    async fn acl_probe(
        &mut self,
        query: &str,
        n_params: usize,
        as_role: Option<&str>,
    ) -> Result<AclProbeOutcome, Self::Error> {
        let script = acl_probe_script(query, n_params, as_role);
        match self.client.simple_query(&script).await {
            Ok(_) => Ok(AclProbeOutcome::Authorized),
            Err(e) => {
                // End the aborted transaction and drop any prepared statement
                // that outlived it, so the connection stays usable.
                let _ = self.client.simple_query("ROLLBACK; DEALLOCATE ALL").await;
                if e.code().is_some_and(probe_denies) {
                    Ok(AclProbeOutcome::Denied)
                } else {
                    Err(e.into())
                }
            }
        }
    }

    async fn grant_fingerprint(
        &mut self,
        relations: &[Relation],
        as_role: Option<&str>,
    ) -> Result<u64, Self::Error> {
        // The engine evaluates its own grant model (roles, inheritance, PUBLIC)
        // via has_*_privilege, as the connected user or the explicit role.
        // Relations that no longer resolve drop out of the join; the resulting
        // flip costs one row of re-probes (A13 over-approximation).
        let names: Vec<String> = relations
            .iter()
            .map(|r| r.display(Dialect::PostgreSQL).to_string())
            .collect();
        let (schema_priv, table_priv, column_priv) = if as_role.is_some() {
            (
                "has_schema_privilege($2, ns.nspname, 'USAGE')",
                "has_table_privilege($2, c.oid, 'SELECT')",
                "has_column_privilege($2, c.oid, a.attnum, 'SELECT')",
            )
        } else {
            (
                "has_schema_privilege(ns.nspname, 'USAGE')",
                "has_table_privilege(c.oid, 'SELECT')",
                "has_column_privilege(c.oid, a.attnum, 'SELECT')",
            )
        };
        let sql = format!(
            "SELECT r.name, {schema_priv}, {table_priv}, a.attname::text, {column_priv} \
             FROM unnest($1::text[]) AS r(name) \
             JOIN pg_class c ON c.oid = to_regclass(r.name) \
             JOIN pg_namespace ns ON ns.oid = c.relnamespace \
             LEFT JOIN pg_attribute a \
               ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped"
        );
        let rows = match as_role {
            Some(role) => self.client.query(&sql, &[&names, &role]).await?,
            None => self.client.query(&sql, &[&names]).await?,
        };
        let rows = rows
            .iter()
            .map(|row| {
                format!(
                    "{}|{}|{}|{}|{}",
                    row.get::<_, String>(0),
                    row.get::<_, bool>(1),
                    row.get::<_, bool>(2),
                    row.get::<_, Option<String>>(3).unwrap_or_default(),
                    row.get::<_, Option<bool>>(4).unwrap_or_default(),
                )
            })
            .collect();
        Ok(fingerprint_rows(rows))
    }

    async fn assumable_roles(&mut self) -> Result<Vec<String>, Self::Error> {
        // MEMBER covers direct and inherited membership -- what SET ROLE
        // requires -- and over-approximates the PG16 SET attribute; a probe
        // through a member the engine refuses simply reads Denied.
        let rows = self
            .client
            .query(
                "SELECT rolname FROM pg_roles                  WHERE pg_has_role(oid, 'member')                    AND rolname <> current_user::text                    AND rolname NOT LIKE 'pg\\_%'",
                &[],
            )
            .await?;
        Ok(rows.iter().map(|row| row.get::<_, String>(0)).collect())
    }

    async fn prepare<'a, S>(
        &'a mut self,
        query: S,
        parameter_data_types: &[Type],
        statement_type: PreparedStatementType,
    ) -> Result<UpstreamPrepare<Self>, Error>
    where
        S: AsRef<str> + Send + Sync + 'a,
    {
        let query = query.as_ref();
        let statement = self
            .client
            .prepare_typed(query, parameter_data_types)
            .await?;

        let meta = StatementMeta {
            params: statement.params().to_vec(),
            schema: statement
                .columns()
                .iter()
                .map(|col| -> Result<_, Error> {
                    Ok(Column::Column {
                        name: col.name().into(),
                        col_type: col.type_().clone(),
                        table_oid: col.table_oid(),
                        attnum: col.column_id(),
                        type_modifier: col.type_modifier(),
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
        };

        let pstmt = match statement_type {
            PreparedStatementType::Unnamed => PreparedStatementWrapper::Unnamed {
                query: query.to_string(),
                param_types: statement.params().to_vec(),
                metadata: statement_metadata(&statement),
            },
            PreparedStatementType::Named => PreparedStatementWrapper::Named(statement),
        };

        self.statement_id_counter += 1;
        let statement_id = self.statement_id_counter;
        match self.prepared_statements.get_mut(statement_id as usize) {
            Some(existing) => {
                *existing = Some(pstmt);
            }
            None => {
                let diff = (statement_id as usize) - self.prepared_statements.len();
                self.prepared_statements.reserve(diff + 1);
                for _ in 0..diff {
                    self.prepared_statements.push(None);
                }
                self.prepared_statements.push(Some(pstmt));
            }
        }

        Ok(UpstreamPrepare { statement_id, meta })
    }

    async fn query<'a>(&'a mut self, query: &'a str) -> Result<Self::QueryResult<'a>, Error> {
        let mut stream = Box::pin(self.client.simple_query_raw(query).await?);

        match stream.next().await {
            None => Ok(QueryResult::EmptyQueryResponse),
            Some(Err(e)) => Err(e.into()),
            Some(Ok(first_message)) => Ok(QueryResult::SimpleQueryStream {
                first_message,
                stream,
            }),
        }
    }

    async fn query_ext<'a>(
        &'a mut self,
        query: &'a str,
        exec_meta: &Self::ExecMeta,
    ) -> Result<Self::QueryResult<'a>, Error> {
        let result_formats = exec_meta.iter().map(|tf| (*tf).into());
        let mut stream = Box::pin(
            self.client
                .query_typed_raw(query, Vec::<(&DfValue, Type)>::new(), result_formats)
                .await?,
        );

        match stream.next().await {
            None => Ok(QueryResult::EmptyQueryResponse),
            Some(Err(e)) => Err(e.into()),
            // For SELECT queries returning 0 rows, the extended query protocol RowStream we get
            // from tokio_postgres only gives us a GenericResult::Command(..) with a tag starting
            // with "SELECT".
            Some(Ok(GenericResult::Command(_, tag))) if tag.starts_with("SELECT") => {
                Ok(QueryResult::EmptyResultset {
                    tag,
                    metadata: None,
                })
            }
            Some(Ok(GenericResult::Command(_, tag))) => Ok(QueryResult::Command { tag }),
            Some(Ok(GenericResult::Row(first_row))) => {
                Ok(QueryResult::RowStream { first_row, stream })
            }
        }
    }

    async fn simple_query<'a>(
        &'a mut self,
        query: &'a str,
    ) -> Result<Self::QueryResult<'a>, Error> {
        let res = self.client.simple_query(query).await?;
        Ok(QueryResult::SimpleQuery(res))
    }

    async fn execute<'a>(
        &'a mut self,
        statement_id: &UpstreamStatementId,
        params: &[DfValue],
        exec_meta: &Self::ExecMeta,
    ) -> Result<Self::QueryResult<'a>, Error> {
        let result_formats = exec_meta.iter().map(|tf| (*tf).into());
        let pstmt = self.prepared_statements.get(*statement_id as usize);
        if pstmt.is_none() {
            return Err(ReadySetError::PreparedStatementMissing {
                statement_id: *statement_id,
            }
            .into());
        }

        match &pstmt.unwrap() {
            Some(PreparedStatementWrapper::Unnamed {
                query,
                param_types,
                metadata,
            }) => {
                if params.len() != param_types.len() {
                    // this should have been caught way earlier in the stack.
                    return Err(internal_err!(
                        "Invalid parameter count: expected {}, got {}",
                        param_types.len(),
                        params.len()
                    )
                    .into());
                }

                // we need to get the postgres type for each DfValue parameter, and stuff a tuple of
                // those into a Vec, which we can then pass to `query_typed_raw()`
                let mut typed_params = Vec::with_capacity(params.len());
                for (p, postgres_type) in params.iter().zip(param_types.iter()) {
                    typed_params.push((p, postgres_type.clone()));
                }

                let mut stream = Box::pin(
                    self.client
                        .query_typed_raw(query, typed_params, result_formats)
                        .await?,
                );
                match stream.next().await {
                    None => Ok(QueryResult::EmptyQueryResponse),
                    Some(Err(e)) => Err(e.into()),
                    Some(Ok(GenericResult::Command(_, tag))) if !metadata.schema.is_empty() => {
                        let metadata = Some(metadata.clone());
                        Ok(QueryResult::EmptyResultset { tag, metadata })
                    }
                    Some(Ok(GenericResult::Command(_, tag))) => Ok(QueryResult::Command { tag }),
                    Some(Ok(GenericResult::Row(first_row))) => {
                        Ok(QueryResult::RowStream { first_row, stream })
                    }
                }
            }
            Some(PreparedStatementWrapper::Named(statement)) => {
                let mut stream = Box::pin(
                    self.client
                        .generic_query_raw(
                            statement,
                            &convert_params_for_upstream(params, statement.params())?,
                            result_formats,
                        )
                        .await?,
                );

                match stream.next().await {
                    None => Ok(QueryResult::EmptyQueryResponse),
                    Some(Err(e)) => Err(e.into()),
                    Some(Ok(GenericResult::Command(_, tag))) if !statement.columns().is_empty() => {
                        let metadata = Some(statement_metadata(statement));
                        Ok(QueryResult::EmptyResultset { tag, metadata })
                    }
                    Some(Ok(GenericResult::Command(_, tag))) => Ok(QueryResult::Command { tag }),
                    Some(Ok(GenericResult::Row(first_row))) => {
                        Ok(QueryResult::Stream { first_row, stream })
                    }
                }
            }
            None => Err(ReadySetError::PreparedStatementMissing {
                statement_id: *statement_id,
            }
            .into()),
        }
    }

    async fn remove_statement(&mut self, statement_id: DeallocateId) -> Result<(), Self::Error> {
        match statement_id {
            DeallocateId::Numeric(id) => {
                if let Some(a) = self.prepared_statements.get_mut(id as usize) {
                    // Note: we don't need to explictly send a close/deallocate message to the
                    // upstream as that is handled by the Drop impl on the
                    // Statement object.
                    *a = None;
                } else {
                    self.client
                        .simple_query(format!("DEALLOCATE {id}").as_str())
                        .await?;
                }
            }
            DeallocateId::Named(name) => {
                self.client
                    .simple_query(format!("DEALLOCATE {name}").as_str())
                    .await?;
            }
            DeallocateId::All => {
                // Note: we don't need to explictly send a close/deallocate message to the
                // upstream as that is handled by the Drop impl on the
                // Statement object. Of course, in the DeallocateId::All case, that will require a
                // round-trip DEALLOCATE message for each statement object in the
                // map, sent serially. It is assumed this API is invoked _very_
                // infrequently.
                self.prepared_statements.clear();

                // Adding to the fun, clearing the `self.prepared_statements` only deallocates
                // the statements we have _explicitly_ handled and prepared. If a user ran a
                // `PREPARE` SQL statement, we don't handle that (and we will not have an entry in
                // `self.prepared_statements`). Thus, for completeness, we need to send a
                // `DEALLOCATE ALL` statement. Lastly, this needs to happen after the `clear()` as
                // that will send a Close message for each statement, with the id. If we deallocate
                // all, then trying closing by id, PG will return an error (statement not found).
                self.client.simple_query("DEALLOCATE ALL").await?;
            }
        }

        Ok(())
    }

    /// Handle starting a transaction with the upstream database.
    async fn start_tx<'a>(&'a mut self, query: &'a str) -> Result<Self::QueryResult<'a>, Error> {
        Ok(QueryResult::SimpleQuery(
            self.client.simple_query(query).await?,
        ))
    }

    /// Handle committing a transaction to the upstream database.
    async fn commit<'a>(
        &'a mut self,
        stmt: &CommitStatement,
    ) -> Result<Self::QueryResult<'a>, Error> {
        Ok(QueryResult::SimpleQuery(
            self.client.simple_query(&stmt.to_string()).await?,
        ))
    }

    async fn emit_write_marker(&mut self) -> Result<Option<Lsn>, Error> {
        let Some(query) = &self.write_marker_query else {
            return Ok(None);
        };
        let lsn = self
            .client
            .simple_query(query)
            .await?
            .iter()
            .find_map(|message| match message {
                SimpleQueryMessage::Row(row) => row.get(0).map(Lsn::from_str),
                _ => None,
            })
            .ok_or_else(|| internal_err!("Upstream returned no LSN for a write marker"))??;
        Ok(Some(lsn))
    }

    /// Handle rolling back the ongoing transaction for this connection to the upstream db.
    async fn rollback<'a>(
        &'a mut self,
        stmt: &RollbackStatement,
    ) -> Result<Self::QueryResult<'a>, Error> {
        let query = stmt.display(Dialect::PostgreSQL).to_string();
        Ok(QueryResult::SimpleQuery(
            self.client.simple_query(&query).await?,
        ))
    }

    fn commit_rolled_back(result: &Self::QueryResult<'_>) -> bool {
        // Postgres answers a COMMIT of a failed transaction with the tag `ROLLBACK`.
        match result {
            QueryResult::Command { tag } => tag == "ROLLBACK",
            QueryResult::SimpleQuery(messages) => messages.iter().any(|message| {
                matches!(message, SimpleQueryMessage::CommandComplete(complete)
                    if complete.tag.starts_with(b"ROLLBACK"))
            }),
            _ => false,
        }
    }

    async fn schema_search_path(&mut self) -> Result<Vec<SqlIdentifier>, Self::Error> {
        let raw_search_path = self
            .client
            .query_one("SHOW search_path", &[])
            .await?
            .get::<_, String>("search_path");
        debug!(%raw_search_path, "Loaded search path from upstream");
        Ok(parse_search_path(&raw_search_path, self.user.as_deref()))
    }

    async fn current_settings<I>(&mut self, names: I) -> Result<Vec<SetStatement>, Self::Error>
    where
        I: IntoIterator<Item = String> + Send,
    {
        let mut names: Vec<String> = names.into_iter().collect();
        // The effective role is determined by both the session authorization and the role.
        for (name, other) in [
            ("role", "session_authorization"),
            ("session_authorization", "role"),
        ] {
            if names.iter().any(|n| n == name) && !names.iter().any(|n| n == other) {
                names.push(other.to_owned());
            }
        }
        let rows = self
            .client
            .query(
                "SELECT name, current_setting(name, true) FROM unnest($1::text[]) AS name",
                &[&names],
            )
            .await?;

        let parameter = |name: &str, value| {
            SetStatement::PostgresParameter(SetPostgresParameter {
                scope: None,
                name: name.into(),
                value,
            })
        };
        let mut session_authorization = None;
        let mut role = None;
        let mut sets = Vec::with_capacity(rows.len());
        for row in rows {
            let name: String = row.get(0);
            let value: Option<String> = row.get(1);
            match (name.as_str(), value) {
                ("session_authorization", Some(user)) => {
                    session_authorization = Some(SetStatement::SessionAuthorization(
                        SetSessionAuthorization {
                            local: false,
                            value: SessionAuthorizationValue::User(user.into()),
                        },
                    ))
                }
                ("role", value) => role = value,
                ("search_path", Some(path)) => {
                    let schemas = parse_search_path(&path, self.user.as_deref())
                        .into_iter()
                        .map(PostgresParameterValueInner::Identifier)
                        .collect();
                    sets.push(parameter(
                        &name,
                        SetPostgresParameterValue::Value(PostgresParameterValue::List(schemas)),
                    ));
                }
                (_, Some(value)) => sets.push(parameter(
                    &name,
                    SetPostgresParameterValue::Value(PostgresParameterValue::Single(
                        PostgresParameterValueInner::Literal(Literal::String(value)),
                    )),
                )),
                (_, None) => sets.push(parameter(&name, SetPostgresParameterValue::Default)),
            }
        }
        // A role of `none` leaves the effective role at the session authorization.
        let role = role.filter(|role| role != "none").map(|role| {
            parameter(
                "role",
                SetPostgresParameterValue::Value(PostgresParameterValue::Single(
                    PostgresParameterValueInner::Identifier(role.into()),
                )),
            )
        });
        // The effective role is the role if one is set, and the session user otherwise. `SET SESSION
        // AUTHORIZATION` makes the session user the effective role, so it must come before `SET
        // ROLE`.
        Ok(session_authorization
            .into_iter()
            .chain(role)
            .chain(sets)
            .collect())
    }

    async fn set_schema_search_path(&mut self, path: &[SqlIdentifier]) -> Result<(), Self::Error> {
        let path = path
            .iter()
            .map(|schema| Dialect::PostgreSQL.quote_identifier(schema).to_string());
        let path = itertools::join(path, ", ");

        let query = format!("SET search_path TO {}", path);
        debug!(%query, "Setting search path on upstream");
        self.client.simple_query(&query).await?;
        Ok(())
    }

    async fn set_session_variables(
        &mut self,
        vars: &[(&str, Option<&Literal>)],
    ) -> Result<(), Self::Error> {
        if vars.is_empty() {
            return Ok(());
        }
        let statements = vars.iter().map(|(name, value)| {
            let name = Dialect::PostgreSQL.quote_identifier(name);
            match value {
                Some(value) => format!("SET {name} = {}", value.display(Dialect::PostgreSQL)),
                None => format!("SET {name} TO DEFAULT"),
            }
        });
        let query = itertools::join(statements, "; ");
        debug!(%query, "Setting session variables on upstream");
        self.client.simple_query(&query).await?;
        Ok(())
    }

    async fn timezone_name(&mut self) -> Result<SqlIdentifier, Self::Error> {
        let tz_name = self
            .client
            .query_one("SHOW timezone", &[])
            .await?
            .get::<_, String>("TimeZone");
        debug!(%tz_name, "Loaded system timezone from upstream");
        Ok(tz_name.into())
    }

    async fn lower_case_database_names(&mut self) -> Result<bool, Self::Error> {
        Ok(false)
    }

    async fn lower_case_table_names(&mut self) -> Result<bool, Self::Error> {
        Ok(false)
    }

    async fn shallow_exec_meta(
        &mut self,
        meta: &Self::ExecMeta,
    ) -> Result<Self::ShallowExecMeta, Self::Error> {
        Ok(vec![TransferFormat::Binary; meta.len()])
    }

    fn is_meta_compatible(cache: &Self::CacheEntry) -> bool {
        matches!(cache, CacheEntry::DfValue(_))
    }
}

impl Drop for PostgreSqlUpstream {
    fn drop(&mut self) {
        gauge!(metric::CLIENT_UPSTREAM_CONNECTIONS).decrement(1.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_postgres::CommandCompleteContents;

    #[test]
    fn write_marker_query_follows_the_upstream_version() {
        assert_eq!(write_marker_query(13), None);
        assert_eq!(
            write_marker_query(14).as_deref(),
            Some(
                "SET synchronous_commit = local; \
                 SELECT pg_logical_emit_message(true, 'readyset_rw', '')"
            )
        );
        assert_eq!(
            write_marker_query(17).as_deref(),
            Some("SELECT pg_logical_emit_message(false, 'readyset_rw', '', true)")
        );
    }

    #[test]
    fn cache_entry_content_hash() {
        let a = CacheEntry::DfValue(vec![DfValue::from(1), DfValue::from("x")]);
        let b = CacheEntry::DfValue(vec![DfValue::from(1), DfValue::from("x")]);
        let c = CacheEntry::DfValue(vec![DfValue::from(2), DfValue::from("x")]);
        assert_eq!(a.content_hash(), b.content_hash());
        assert_ne!(a.content_hash(), c.content_hash());

        let cc = |rows: u64, tag: &str| {
            CacheEntry::Simple(SimpleQueryMessage::CommandComplete(
                CommandCompleteContents {
                    fields: None,
                    rows,
                    tag: tag.as_bytes().to_vec().into(),
                },
            ))
        };
        assert_eq!(
            cc(1, "SELECT 1").content_hash(),
            cc(1, "SELECT 1").content_hash()
        );
        assert_ne!(
            cc(1, "SELECT 1").content_hash(),
            cc(2, "SELECT 2").content_hash()
        );
    }

    #[test]
    fn acl_probe_script_no_params() {
        assert_eq!(
            acl_probe_script("SELECT a FROM t", 0, None),
            "BEGIN; PREPARE __readyset_acl_probe AS SELECT a FROM t; \
             EXPLAIN EXECUTE __readyset_acl_probe; ROLLBACK; DEALLOCATE ALL;"
        );
    }

    #[test]
    fn acl_probe_script_params_and_role() {
        assert_eq!(
            acl_probe_script(
                "SELECT a FROM t WHERE b = $1 AND c = $2",
                2,
                Some("limited")
            ),
            "BEGIN; SET LOCAL ROLE \"limited\"; \
             PREPARE __readyset_acl_probe AS SELECT a FROM t WHERE b = $1 AND c = $2; \
             EXPLAIN EXECUTE __readyset_acl_probe(NULL, NULL); ROLLBACK; DEALLOCATE ALL;"
        );
    }

    #[test]
    fn probe_denies_unreachable_names_and_privileges() {
        for code in [
            SqlState::INSUFFICIENT_PRIVILEGE,
            SqlState::UNDEFINED_TABLE,
            SqlState::INVALID_SCHEMA_NAME,
        ] {
            assert!(probe_denies(&code), "{code:?} should deny");
        }
        // Anything the engine could answer differently on a retry stays
        // unresolved rather than recording a denial upstream never made.
        for code in [
            SqlState::CONNECTION_FAILURE,
            SqlState::ADMIN_SHUTDOWN,
            SqlState::SYNTAX_ERROR,
            SqlState::LOCK_NOT_AVAILABLE,
        ] {
            assert!(!probe_denies(&code), "{code:?} should not deny");
        }
    }
}
