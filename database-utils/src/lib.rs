use std::cmp::max;
use std::collections::HashMap;
use std::fmt::{self, Display};
use std::num::ParseIntError;
use std::path::PathBuf;
use std::str::{self, FromStr};
use std::time::Duration;

use clap::{Parser, ValueEnum};
use connection::DatabaseConnectionPoolBuilder;
use derive_more::From;
use error::DatabaseTypeParseError;
use mysql_async::OptsBuilder;
use pem::Pem;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use readyset_errors::{ReadySetError, ReadySetResult};
use readyset_sql::{Dialect, ast::SqlIdentifier};
use readyset_tls::{ServerCertVerification, get_mysql_tls_config, get_tls_connector};
use readyset_util::redacted::RedactedString;
use {mysql_async as mysql, tokio_postgres as pgsql};

use crate::error::DatabaseURLParseError;

mod connection;
pub mod error;
pub mod upstream_health;
pub mod upstream_registry;
pub mod upstream_servers;

pub use connection::{
    DatabaseConnection, DatabaseConnectionPool, DatabaseStatement, QueryResults,
    QueryableConnection, SimpleQueryResults, SimpleQueryResultsRow, Transaction,
};
pub use error::{DatabaseError, UpstreamFailure};
pub use upstream_health::{
    HEALTH_MONITOR_PROGRAM_NAME, ServerStatus, ServerSystemProperties, UpstreamHealthMonitor,
    VALIDATION_PROGRAM_NAME, ValidationError, ValidationReport, probe_server, validate_servers,
};
pub use upstream_registry::{
    PickedServer, SharedUpstreamRegistry, UpstreamConnectionGuard, UpstreamServerRegistry,
    UpstreamServerState,
};
pub use upstream_servers::{UpstreamServer, UpstreamServers};

const DEFAULT_TIMEZONE_NAME: &str = "Etc/UTC";

/// The database that Postgres connections use when the URL doesn't have one.
pub const DEFAULT_POSTGRES_DB_NAME: &str = "postgres";

/// Return `config`, with [`DEFAULT_POSTGRES_DB_NAME`] as its database if it doesn't have one.
fn with_default_db_name(mut config: pgsql::Config) -> pgsql::Config {
    if config.get_dbname().is_none() {
        config.dbname(DEFAULT_POSTGRES_DB_NAME);
    }
    config
}

#[allow(missing_docs)] // If we add docs they get added into --help binary text which is confusing
#[derive(Debug, Clone, Parser, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpstreamConfig {
    /// URL for the upstream database to connect to. Should include username and password if
    /// necessary. This is used to proxy queries to the upstream database.
    ///
    /// Repeat the flag or pass a comma-separated list for more than one server. Each URL takes
    /// an optional `|<weight>` suffix (1-100, default 50), for example `mysql://u:p@a/db|60`.
    /// Every server in a list must use the same database type, database name, user, and
    /// password. A comma inside a password must be percent-encoded.
    #[arg(long, env = "UPSTREAM_DB_URL", value_delimiter = ',')]
    #[serde(default, with = "upstream_servers::config_list")]
    pub upstream_db_url: Vec<UpstreamServer>,

    /// URL for the CDC database to connect to. Should include username and password if
    /// necessary. This is used for replication and snapshotting. Defaults to the same as
    /// `--upstream-db-url`. Accepts the same weighted list syntax as `--upstream-db-url`;
    /// replication uses the highest-weight server and fails over to the next-highest-weight
    /// server.
    #[arg(long, env = "CDC_DB_URL", value_delimiter = ',')]
    #[serde(default, with = "upstream_servers::config_list")]
    pub cdc_db_url: Vec<UpstreamServer>,

    /// Disable verification of SSL certificates supplied by the upstream database (postgres
    /// only, ignored for mysql). Ignored if `--upstream-db-url` is not passed.
    ///
    /// # Warning
    ///
    /// You should think very carefully before using this flag. If invalid certificates are
    /// trusted, any certificate for any site will be trusted for use, including expired
    /// certificates. This introduces significant vulnerabilities, and should only be used as a
    /// last resort.
    #[arg(long, env = "DISABLE_UPSTREAM_SSL_VERIFICATION")]
    #[serde(default)]
    pub disable_upstream_ssl_verification: bool,

    /// A path to a pem root certificate file that the upstream connection will trust.
    #[arg(long, env = "SSL_ROOT_CERT")]
    #[serde(default)]
    pub ssl_root_cert: Option<PathBuf>,

    /// Disable running DDL Streaming Replication Setup for PostgreSQL. If this flag is set the DDL
    /// Streaming Replication Setup SQL queries will need to be manually run on the primary server
    /// before streaming replication will start.
    #[arg(long, env = "DISABLE_SETUP_DDL_REPLICATION")]
    #[serde(default)]
    pub disable_setup_ddl_replication: bool,

    /// Disable running CREATE PUBLICATION query for PostgreSQL. If this flag is set a publication
    /// named readyset should be added for all tables manually on the primary server before
    /// streaming replication will start.
    #[arg(long, env = "DISABLE_CREATE_PUBLICATION")]
    #[serde(default)]
    pub disable_create_publication: bool,

    /// Whether replication and snapshotting are enabled. When false, the server will not attempt
    /// to connect to the upstream database for CDC replication or initial snapshotting.
    #[arg(skip = true)]
    #[serde(default = "default_replication_enabled")]
    pub replication_enabled: bool,

    /// Program/application name reported to the upstream database when this config opens a
    /// connection. Set internally for connections that should be identifiable on the upstream
    /// (e.g. the shallow cache refresher). Maps to the MySQL `_program_name` connect attribute
    /// and the PostgreSQL `application_name` runtime parameter.
    #[arg(skip)]
    #[serde(default)]
    pub program_name: Option<String>,

    /// Server ID to use when registering as a replication follower with the upstream db
    ///
    /// This can be used to differentiate different Readyset deployments connected to the same
    /// upstream DB.
    ///
    /// For Postgres, this ends up being a suffix of the replication slot or resnapshot replication
    /// slot, which have prefixes of 'readyset_' and 'resnapshot_readyset_', respectively. Since a
    /// replication slot is limited by postgres to a length of 63 bytes, that means this server id
    /// must be 43 bytes or fewer. With --replication-databases, the slots of those databases also
    /// end in an underscore and 8 characters, so the server id must be 34 bytes or fewer.
    ///
    /// For MySQL, this must be parseable as a u32 that is unique across the replication topology.
    #[arg(long, env = "REPLICATION_SERVER_ID", value_parser = parse_repl_server_id)]
    #[serde(default)]
    pub replication_server_id: Option<ReplicationServerId>,

    /// UUID to report when registering as a replica with the upstream database (MySQL only).
    /// If not set, a random UUID will be reported.
    #[arg(long, env = "REPLICATION_SERVER_UUID", value_parser = parse_repl_uuid)]
    #[serde(default)]
    pub replication_server_uuid: Option<Uuid>,

    /// Require GTID-based replication for MySQL. When set, Readyset uses GTID
    /// (Global Transaction Identifiers) instead of traditional binlog file/position
    /// tracking. Requires the upstream MySQL server to have gtid_mode=ON.
    /// If the server does not support GTID, replication will fail rather than
    /// falling back to binlog file/position.
    #[arg(long, env = "REQUIRE_GTID")]
    #[serde(default)]
    pub require_gtid: bool,

    /// Maximum number of row events to skip during GTID crash recovery. When
    /// Readyset restarts after a crash mid-transaction, it replays from the
    /// pending GTID and skips row events that were already applied within that
    /// transaction. If the pending event index exceeds this limit, replication
    /// fails assuming the persisted state is corrupt.
    #[arg(long, env = "MAX_GTID_ROWS_TO_SKIP", default_value = "10000")]
    #[serde(default = "default_max_gtid_rows_to_skip")]
    pub max_gtid_rows_to_skip: u64,

    /// Maximum number of row events to accumulate in memory before flushing a
    /// batch during replication. This bounds memory usage for large transactions.
    /// When a transaction contains more rows than this limit, intermediate
    /// batches are flushed with the current replication offset.
    #[arg(long, env = "REPLICATION_BATCH_SIZE", default_value = "50000",
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    #[serde(default = "default_replication_batch_size")]
    pub replication_batch_size: usize,

    /// Maximum number of committed transactions to coalesce into a single
    /// replication batch (group commit). After the first transaction commits,
    /// additional transactions arriving within the group commit window are
    /// batched together into a single RPC. Set to 1 to disable group commit.
    /// Default: 20.
    #[arg(long, env = "GROUP_COMMIT_MAX_TRX", default_value = "20",
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(0..))]
    #[serde(default = "default_group_commit_max_trx")]
    pub group_commit_max_trx: usize,

    /// Microsecond budget for group commit. After the first transaction in a
    /// group commits, we wait up to this duration for additional transactions
    /// before flushing the batch. Lower values reduce replication latency,
    /// higher values improve throughput under high write volume.
    /// Default: 500us (0.5ms).
    #[arg(long, env = "GROUP_COMMIT_WAIT_US", default_value = "500",
          value_parser = clap::builder::RangedU64ValueParser::<u64>::new().range(0..))]
    #[serde(default = "default_group_commit_wait_us")]
    pub group_commit_wait_us: u64,

    /// Hostname to report when registering as a replica with the upstream database (MySQL only).
    /// If not set, no hostname will be reported.
    #[arg(long = "report-host", env = "REPORT_HOST")]
    #[serde(default)]
    pub replica_report_host: Option<String>,

    /// Port to report when registering as a replica with the upstream database (MySQL only).
    /// If not set, no port will be reported.
    #[arg(long = "report-port", env = "REPORT_PORT")]
    #[serde(default)]
    pub replica_report_port: Option<u16>,

    /// Username to report when registering as a replica with the upstream database (MySQL only).
    /// If not set, no username will be reported.
    #[arg(long = "report-user", env = "REPORT_USER")]
    #[serde(default)]
    pub replica_report_user: Option<String>,

    /// Password to report when registering as a replica with the upstream database (MySQL only).
    /// If not set, no password will be reported.
    #[arg(long = "report-password", env = "REPORT_PASSWORD")]
    #[serde(default)]
    pub replica_report_password: Option<RedactedString>,

    /// The time to wait before restarting the replicator in seconds.
    #[arg(long, hide = true, default_value = "1", value_parser = duration_from_seconds)]
    #[serde(default = "default_replicator_restart_timeout")]
    pub replicator_restart_timeout: Duration,

    /// Seconds to wait for a connection to an upstream server before treating it as unreachable.
    #[arg(
        long,
        env = "UPSTREAM_CONNECT_TIMEOUT",
        default_value = "5",
        value_parser = duration_from_seconds
    )]
    #[serde(default = "default_upstream_connect_timeout")]
    pub upstream_connect_timeout: Duration,

    /// How many times replication retries a CDC server before moving to the next one in the
    /// --cdc-db-url list. A single server is retried forever.
    #[arg(long, env = "UPSTREAM_CONNECT_RETRIES", default_value = "3")]
    #[serde(default = "default_upstream_connect_retries")]
    pub upstream_connect_retries: u32,

    /// By default, ReadySet attempts to snapshot and replicate all tables in the database
    /// specified in --upstream-db-url. However, if the queries you want to cache in ReadySet
    /// access only a subset of tables in the database, you can use this option to limit the tables
    /// ReadySet snapshots and replicates. Filtering out tables that will not be used in caches
    /// will speed up the snapshotting process.
    ///
    /// This option accepts a comma-separated list of `<schema>.<table>` (specific table in a
    /// schema) or `<schema>.*` (all tables in a schema) for Postgres and `<database>.<table>`
    /// for MySQL. Only tables specified in the list will be eligible to be used by caches.
    #[arg(long, env = "REPLICATION_TABLES")]
    #[serde(default)]
    pub replication_tables: Option<String>,

    /// By default, ReadySet attempts to snapshot and replicate all tables in the database
    /// specified in --upstream-db-url. However, if you know the queries you want to cache in
    /// ReadySet won't access a subset of tables in the database, you can use this option to
    /// limit the tables ReadySet snapshots and replicates. Filtering out tables that will not be
    /// used in caches will speed up the snapshotting process.
    ///
    /// This option accepts a comma-separated list of `<schema>.<table>` (specific table in a
    /// schema) or `<schema>.*` (all tables in a schema) for Postgres and `<database>.<table>`
    /// for MySQL.
    ///
    /// You can also specify "*.*" to indicate that no tables should be replicated at all.
    ///
    /// Tables specified in the list will not be eligible to be used by caches.
    #[arg(long, env = "REPLICATION_TABLES_IGNORE")]
    #[serde(default)]
    pub replication_tables_ignore: Option<String>,

    /// Comma-separated list of PostgreSQL databases to replicate in addition to the database in
    /// --upstream-db-url (or --cdc-db-url). Every database must be on the same server. This
    /// option applies on the first startup only, and later startups use the stored list.
    #[arg(
        long = "replication-databases",
        env = "REPLICATION_DATABASES",
        value_delimiter = ','
    )]
    #[serde(default)]
    pub replication_catalogs: Vec<String>,

    /// Sets the time (in seconds) between reports of progress snapshotting the database. A value
    /// of 0 disables reporting.
    #[arg(long, default_value = "30", hide = true)]
    #[serde(default = "default_snapshot_report_interval_secs")]
    pub snapshot_report_interval_secs: u16,

    /// The maximum number of relations that will be snapshotted in parallel from the upstream. Defaults to the number of logical cores - 1.
    #[arg(long, env = "MAX_PARALLEL_SNAPSHOT_TABLES")]
    #[serde(default = "default_max_parallel_snapshot_tables")]
    pub max_parallel_snapshot_tables: Option<usize>,

    /// Sets the connection count for the pool that is used for replication and snapshotting.
    #[arg(long, default_value = "50", hide = true)]
    #[serde(default)]
    pub replication_pool_size: usize,

    /// Allow ReadySet to start even if the file descriptor limit (ulimit -n) is below our minimum
    /// requirement.
    ///
    /// If set, ReadySet still raises the soft limit to min(our requirement, hard limit). It just
    /// doesn't treat (our requirement > hard limit) as a fatal error.
    #[arg(long, env = "IGNORE_ULIMIT_CHECK", default_value = "true")]
    #[serde(default)]
    pub ignore_ulimit_check: bool,

    /// Sets the time (in seconds) between status updates sent to the upstream database. This
    /// setting also the controls the interval on which each base table will flush and sync the
    /// RocksDB WAL to disk. If set to 0, the base tables will flush and sync to disk with every
    /// write, which substantially worsens write latency.
    #[arg(
        long,
        default_value = "10",
        hide = true,
        env = "STATUS_UPDATE_INTERVAL_SECS"
    )]
    #[serde(default = "default_status_update_interval_secs")]
    pub status_update_interval_secs: u16,

    /// A string to be included as a comment in snapshot queries for MySQL.
    /// The provided value is automatically enclosed within the delimiters
    /// /* and */. The caller must supply only the raw comment text, without
    /// any comment markers.
    #[arg(long, env = "SNAPSHOT_QUERY_COMMENT", default_value = "")]
    #[serde(default)]
    pub snapshot_query_comment: Option<String>,

    /// Polling interval in seconds for the replication lag reporter. Controls how
    /// often ReadySet queries the upstream's replication position and (if heartbeat
    /// is enabled) writes a heartbeat timestamp.
    #[arg(
        long,
        env = "REPLICATION_LAG_INTERVAL",
        default_value = "1",
        value_parser = clap::value_parser!(u16).range(1..=30)
    )]
    #[serde(default = "default_replication_lag_interval")]
    pub replication_lag_interval: u16,

    /// Enable pt-heartbeat-style time-based replication lag measurement. When enabled,
    /// ReadySet writes a timestamp to a heartbeat table in the upstream database and
    /// measures the delay before seeing it through replication. Requires write access
    /// to the upstream.
    ///
    /// If the heartbeat table cannot be created (e.g. no write permission), a warning
    /// is logged and heartbeat is disabled — byte/transaction lag still works.
    #[arg(long, env = "REPLICATION_HEARTBEAT")]
    #[serde(default)]
    pub replication_heartbeat: bool,
}

impl UpstreamConfig {
    /// Read the root certificates.
    pub async fn get_root_certs(&self) -> ReadySetResult<Option<Vec<Pem>>> {
        let path = match &self.ssl_root_cert {
            Some(path) => path,
            None => return Ok(None),
        };
        let contents = tokio::fs::read(path).await?;
        let certs = pem::parse_many(&contents)?;
        Ok(Some(certs))
    }

    /// The verification of upstream server certificates that this configuration specifies.
    pub async fn server_cert_verification(&self) -> ReadySetResult<ServerCertVerification> {
        Ok(if self.disable_upstream_ssl_verification {
            ServerCertVerification::None
        } else if let Some(certs) = self.get_root_certs().await? {
            ServerCertVerification::CustomCertificate(certs)
        } else {
            ServerCertVerification::Default
        })
    }

    /// The `--upstream-db-url` servers, or `None` when it is unset. Errors if they do not form a
    /// valid list.
    pub fn upstream_servers(&self) -> ReadySetResult<Option<UpstreamServers>> {
        if self.upstream_db_url.is_empty() {
            return Ok(None);
        }
        server_list(&self.upstream_db_url).map(Some)
    }

    /// The `--cdc-db-url` servers, or `None` when it is unset. Errors if they do not form a valid
    /// list.
    pub fn cdc_list(&self) -> ReadySetResult<Option<UpstreamServers>> {
        if self.cdc_db_url.is_empty() {
            return Ok(None);
        }
        server_list(&self.cdc_db_url).map(Some)
    }

    /// The servers replication and snapshotting use: `--cdc-db-url` if set, otherwise
    /// `--upstream-db-url`. Errors if neither is set or they do not form a valid list.
    pub fn cdc_servers(&self) -> ReadySetResult<UpstreamServers> {
        let servers = if self.cdc_db_url.is_empty() {
            &self.upstream_db_url
        } else {
            &self.cdc_db_url
        };
        if servers.is_empty() {
            return Err(ReadySetError::UrlParseFailed(
                "Please provide --cdc-db-url or --upstream-db-url".to_string(),
            ));
        }
        server_list(servers)
    }

    /// The highest-weight CDC server's URL. See [`cdc_servers`](Self::cdc_servers).
    pub fn preferred_cdc_url(&self) -> ReadySetResult<DatabaseURL> {
        Ok(self.cdc_servers()?.preferred().url().clone())
    }

    /// The highest-weight `--upstream-db-url` server, or `None` when it is unset.
    pub fn preferred_upstream_server(&self) -> Option<&UpstreamServer> {
        upstream_servers::preferred(&self.upstream_db_url)
    }

    /// The highest-weight `--upstream-db-url` server's URL, or `None` when it is unset.
    pub fn preferred_upstream_url(&self) -> Option<&DatabaseURL> {
        self.preferred_upstream_server().map(UpstreamServer::url)
    }

    /// A copy of this config whose upstream and CDC lists hold only `server`.
    pub fn for_server(&self, server: &UpstreamServer) -> UpstreamConfig {
        UpstreamConfig {
            upstream_db_url: vec![server.clone()],
            cdc_db_url: vec![server.clone()],
            ..self.clone()
        }
    }

    /// A config whose upstream and CDC lists are both `url`.
    pub fn from_url<S: AsRef<str>>(
        url: S,
    ) -> Result<Self, upstream_servers::UpstreamServersParseError> {
        let servers = url.as_ref().parse::<UpstreamServers>()?.into_vec();
        Ok(UpstreamConfig {
            upstream_db_url: servers.clone(),
            cdc_db_url: servers,
            ..Default::default()
        })
    }

    pub fn max_parallel_snapshot_tables(&self) -> usize {
        self.max_parallel_snapshot_tables
            .unwrap_or_else(|| default_max_parallel_snapshot_tables().expect("always Some"))
    }

    pub fn default_schema_search_path(&self) -> Vec<SqlIdentifier> {
        match self.preferred_upstream_url() {
            Some(db_url) => db_url.default_schema_search_path(),
            None => vec![],
        }
    }

    pub fn default_timezone_name(&self) -> SqlIdentifier {
        match self.preferred_upstream_url() {
            Some(db_url) => db_url.default_timezone_name(),
            None => DEFAULT_TIMEZONE_NAME.into(),
        }
    }
}

#[derive(Debug, Eq, PartialEq, Clone, Serialize, Deserialize)]
pub struct ReplicationServerId(pub String);

fn parse_repl_uuid(s: &str) -> Result<Uuid, String> {
    Uuid::parse_str(s).map_err(|e| e.to_string())
}

impl Display for ReplicationServerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0[..])
    }
}

impl From<&std::ffi::OsStr> for ReplicationServerId {
    fn from(os_s: &std::ffi::OsStr) -> Self {
        let mut s = os_s.to_string_lossy().to_string();
        s.truncate(43);
        Self(s)
    }
}

fn parse_repl_server_id(s: &str) -> Result<ReplicationServerId, String> {
    let s = s.trim();
    // Postgres restricts identifiers to 63 bytes or fewer, and we add a prefix of at most 20 bytes
    // ("resnapshot_readyset_")
    if s.len() > 43 {
        return Err("Replication server id must be 43 characters or fewer".to_string());
    }

    // Replication slot names may only contain lower case letters, numbers, and the underscore
    // character.
    if s.chars()
        .any(|c| !(c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'))
    {
        return Err("Replication server id may only contain lower case letters, numbers, and the underscore character".to_string());
    }

    Ok(ReplicationServerId(s.to_string()))
}

fn default_replication_enabled() -> bool {
    true
}

fn default_replicator_restart_timeout() -> Duration {
    UpstreamConfig::default().replicator_restart_timeout
}

fn default_upstream_connect_timeout() -> Duration {
    UpstreamConfig::default().upstream_connect_timeout
}

fn default_upstream_connect_retries() -> u32 {
    UpstreamConfig::default().upstream_connect_retries
}

fn default_snapshot_report_interval_secs() -> u16 {
    UpstreamConfig::default().snapshot_report_interval_secs
}

fn default_max_parallel_snapshot_tables() -> Option<usize> {
    // Default to leaving one logical core free for background tasks, proxying, etc.
    Some(max(1, num_cpus::get() - 1))
}

fn default_status_update_interval_secs() -> u16 {
    UpstreamConfig::default().status_update_interval_secs
}

fn default_replication_lag_interval() -> u16 {
    UpstreamConfig::default().replication_lag_interval
}

fn default_max_gtid_rows_to_skip() -> u64 {
    10_000
}

fn default_replication_batch_size() -> usize {
    50_000
}

fn default_group_commit_max_trx() -> usize {
    20
}

fn default_group_commit_wait_us() -> u64 {
    500
}

fn server_list(servers: &[UpstreamServer]) -> ReadySetResult<UpstreamServers> {
    UpstreamServers::new(servers.to_vec()).map_err(|e| ReadySetError::UrlParseFailed(e.to_string()))
}

fn duration_from_seconds(i: &str) -> Result<Duration, ParseIntError> {
    i.parse::<u64>().map(Duration::from_secs)
}

impl Default for UpstreamConfig {
    fn default() -> Self {
        Self {
            upstream_db_url: Default::default(),
            cdc_db_url: Default::default(),
            disable_upstream_ssl_verification: false,
            disable_setup_ddl_replication: false,
            disable_create_publication: false,
            replication_enabled: true,
            program_name: None,
            replication_server_id: Default::default(),
            replication_server_uuid: Default::default(),
            require_gtid: false,
            max_gtid_rows_to_skip: default_max_gtid_rows_to_skip(),
            replication_batch_size: default_replication_batch_size(),
            group_commit_max_trx: default_group_commit_max_trx(),
            group_commit_wait_us: default_group_commit_wait_us(),
            replica_report_host: Default::default(),
            replica_report_port: Default::default(),
            replica_report_user: Default::default(),
            replica_report_password: Default::default(),
            replicator_restart_timeout: Duration::from_secs(1),
            upstream_connect_timeout: Duration::from_secs(5),
            upstream_connect_retries: 3,
            replication_tables: Default::default(),
            replication_tables_ignore: Default::default(),
            replication_catalogs: Default::default(),
            snapshot_report_interval_secs: 30,
            ssl_root_cert: None,
            replication_pool_size: 50,
            ignore_ulimit_check: false,
            status_update_interval_secs: 10,
            max_parallel_snapshot_tables: default_max_parallel_snapshot_tables(),
            snapshot_query_comment: Default::default(),
            replication_lag_interval: 1,
            replication_heartbeat: false,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
pub enum DatabaseType {
    #[value(name = "mysql")]
    MySQL,

    #[value(name = "postgresql")]
    #[default]
    PostgreSQL,
}

impl DatabaseType {
    /// Whether replication can fail over across a list of upstream servers.
    pub fn supports_failover(self) -> bool {
        match self {
            DatabaseType::MySQL => true,
            DatabaseType::PostgreSQL => false,
        }
    }
}

/// Parses the strings `"mysql"` and `"postgresql"`, case-insensitively
///
/// # Examples
///
/// ```rust
/// use database_utils::DatabaseType;
///
/// let pg: DatabaseType = "postgresql".parse().unwrap();
/// assert_eq!(pg, DatabaseType::PostgreSQL);
///
/// // "postgres" is supported as an alias for DatabaseType::PostgreSQL
/// let pg: DatabaseType = "postgres".parse().unwrap();
/// assert_eq!(pg, DatabaseType::PostgreSQL);
///
/// let my: DatabaseType = "mysql".parse().unwrap();
/// assert_eq!(my, DatabaseType::MySQL);
///
/// assert!("pgsql".parse::<DatabaseType>().is_err());
/// ```
impl FromStr for DatabaseType {
    type Err = DatabaseTypeParseError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "mysql" => Ok(Self::MySQL),
            "postgresql" | "postgres" => Ok(Self::PostgreSQL),
            _ => Err(DatabaseTypeParseError {
                value: s.to_owned(),
            }),
        }
    }
}

/// Displays as either `MySQL` or PostgreSQL
///
/// # Examples
///
/// ```
/// use database_utils::DatabaseType;
///
/// assert_eq!(DatabaseType::PostgreSQL.to_string(), "postgresql");
/// ```
impl Display for DatabaseType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DatabaseType::MySQL => f.write_str("mysql"),
            DatabaseType::PostgreSQL => f.write_str("postgresql"),
        }
    }
}

impl From<DatabaseType> for readyset_sql::Dialect {
    fn from(value: DatabaseType) -> Self {
        match value {
            DatabaseType::MySQL => Dialect::MySQL,
            DatabaseType::PostgreSQL => Dialect::PostgreSQL,
        }
    }
}

impl From<readyset_sql::Dialect> for DatabaseType {
    fn from(value: readyset_sql::Dialect) -> Self {
        match value {
            Dialect::MySQL => DatabaseType::MySQL,
            Dialect::PostgreSQL => DatabaseType::PostgreSQL,
        }
    }
}

/// URL for an upstream database.
///
/// [`DatabaseURL`]s can be constructed directly via the [`From`] implementations, or parsed from a
/// database URL using the [`FromStr`] implementation. A [`DatabaseConnection`] can be built from a
/// [`DatabaseURL`] via the [`connect` method](Self::connect).
#[derive(Eq, PartialEq, Debug, Clone, From)]
#[allow(clippy::large_enum_variant)]
pub enum DatabaseURL {
    MySQL(mysql_async::Opts),
    PostgreSQL(pgsql::Config),
}

/// Parses URLs starting with either `"mysql://"` or `"postgresql://"`.
///
/// # Examples
///
/// ```
/// use database_utils::{DatabaseType, DatabaseURL};
///
/// let mysql_url: DatabaseURL = "mysql://root:password@localhost:3306/mysql"
///     .parse()
///     .unwrap();
/// assert_eq!(mysql_url.database_type(), DatabaseType::MySQL);
/// ```
///
/// ```
/// use database_utils::{DatabaseType, DatabaseURL};
///
/// let pgsql_url: DatabaseURL = "postgresql://postgres:postgres@localhost:5432/postgres"
///     .parse()
///     .unwrap();
/// assert_eq!(pgsql_url.database_type(), DatabaseType::PostgreSQL);
/// ```
impl FromStr for DatabaseURL {
    type Err = DatabaseURLParseError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.starts_with("mysql://") {
            let builder = OptsBuilder::from_opts(mysql::Opts::from_url(s)?).prefer_socket(false);
            Ok(Self::MySQL(builder.into()))
        } else if s.starts_with("postgresql://") || s.starts_with("postgres://") {
            Ok(Self::PostgreSQL(pgsql::Config::from_str(s)?))
        } else {
            Err(DatabaseURLParseError::InvalidFormat)
        }
    }
}

impl From<mysql_async::OptsBuilder> for DatabaseURL {
    fn from(ob: mysql_async::OptsBuilder) -> Self {
        Self::MySQL(ob.into())
    }
}

impl DatabaseURL {
    /// Create a new [`DatabaseConnection`] by connecting to the database at this database URL.
    pub async fn connect(
        &self,
        verification: &ServerCertVerification,
    ) -> Result<DatabaseConnection, DatabaseError> {
        match self {
            DatabaseURL::MySQL(opts) => {
                let opts = if let Some(ssl_opts) = get_mysql_tls_config(verification) {
                    OptsBuilder::from_opts(opts.clone())
                        .ssl_opts(ssl_opts)
                        .into()
                } else {
                    opts.clone()
                };
                Ok(DatabaseConnection::MySQL(mysql::Conn::new(opts).await?))
            }
            DatabaseURL::PostgreSQL(config) => {
                let connector = get_tls_connector(verification)?;
                let tls = postgres_native_tls::MakeTlsConnector::new(connector);
                let (client, connection) =
                    with_default_db_name(config.clone()).connect(tls).await?;
                let connection_handle =
                    tokio::spawn(async move { connection.await.map_err(Into::into) });
                Ok(DatabaseConnection::PostgreSQL(client, connection_handle))
            }
        }
    }

    /// Like [`connect`](Self::connect), but fails with [`DatabaseError::ConnectTimeout`] after
    /// `timeout`.
    pub async fn connect_bounded(
        &self,
        verification: &ServerCertVerification,
        timeout: Duration,
    ) -> Result<DatabaseConnection, DatabaseError> {
        match tokio::time::timeout(timeout, self.connect(verification)).await {
            Ok(result) => result,
            Err(_) => Err(DatabaseError::ConnectTimeout(timeout)),
        }
    }

    /// Construct a new [`DatabaseConnectionPoolBuilder`] which can be used to build a connection
    /// pool for this database URL
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use readyset_tls::ServerCertVerification;
    /// # use database_utils::{DatabaseURL, DatabaseError, QueryableConnection};
    /// # use std::str::FromStr;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), DatabaseError> {
    /// let mut url = DatabaseURL::from_str("mysql://root:noria@localhost/test").unwrap();
    /// let pool = url.pool_builder(&ServerCertVerification::Default)?.max_connections(16).build()?;
    /// let mut conn = pool.get_conn().await?;
    /// conn.query_drop("SHOW TABLES").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn pool_builder(
        self,
        verification: &ServerCertVerification,
    ) -> Result<DatabaseConnectionPoolBuilder, DatabaseError> {
        match self {
            DatabaseURL::MySQL(opts) => {
                let mut builder = mysql_async::OptsBuilder::from_opts(opts);
                if let Some(ssl_opts) = get_mysql_tls_config(verification) {
                    builder = builder.ssl_opts(ssl_opts);
                }
                Ok(DatabaseConnectionPoolBuilder::MySQL(
                    builder,
                    mysql_async::PoolOpts::default(),
                ))
            }
            DatabaseURL::PostgreSQL(opts) => Ok(DatabaseConnectionPoolBuilder::PostgreSQL(
                deadpool_postgres::Pool::builder(deadpool_postgres::Manager::from_config(
                    with_default_db_name(opts),
                    postgres_native_tls::MakeTlsConnector::new(get_tls_connector(verification)?),
                    deadpool_postgres::ManagerConfig {
                        recycling_method: deadpool_postgres::RecyclingMethod::Fast,
                    },
                )),
            )),
        }
    }

    /// Returns the underlying database type, either [`DatabaseType::MySQL`] or
    /// [`DatabaseType::PostgreSQL].
    pub fn database_type(&self) -> DatabaseType {
        match self {
            DatabaseURL::MySQL(_) => DatabaseType::MySQL,
            DatabaseURL::PostgreSQL(_) => DatabaseType::PostgreSQL,
        }
    }

    /// Returns the username for this database URL.
    pub fn user(&self) -> Option<&str> {
        match self {
            DatabaseURL::MySQL(opts) => opts.user(),
            DatabaseURL::PostgreSQL(config) => config.get_user(),
        }
    }

    /// Sets the username for this database URL.
    pub fn set_user(&mut self, user: &str) {
        match self {
            DatabaseURL::MySQL(opts) => {
                *opts = OptsBuilder::from_opts(opts.clone()).user(Some(user)).into();
            }
            DatabaseURL::PostgreSQL(config) => {
                config.user(user);
            }
        }
    }

    /// Returns the password for this database URL.
    ///
    /// # Panics
    ///
    /// * Panics if a postgresql URL is configured with a non-utf8 password
    pub fn password(&self) -> Option<&str> {
        match self {
            DatabaseURL::MySQL(opts) => opts.pass(),
            DatabaseURL::PostgreSQL(opts) => opts.get_password().map(|p| -> &str {
                str::from_utf8(p).expect("PostgreSQL URL configured with non-utf8 password")
            }),
        }
    }

    /// Sets the password for this database URL.
    pub fn set_password(&mut self, pass: &str) {
        match self {
            DatabaseURL::MySQL(opts) => {
                *opts = OptsBuilder::from_opts(opts.clone()).pass(Some(pass)).into();
            }
            DatabaseURL::PostgreSQL(config) => {
                config.password(pass);
            }
        }
    }

    /// Returns the host name for this database URL, or `None` for a PostgreSQL URL with no host.
    ///
    /// # Panics
    ///
    /// * Panics if the hostname in the URL is not valid UTF8
    pub fn host(&self) -> Option<&str> {
        match self {
            DatabaseURL::MySQL(opts) => Some(opts.ip_or_hostname()),
            DatabaseURL::PostgreSQL(config) => config.get_hosts().first().map(|host| match host {
                pgsql::config::Host::Tcp(tcp) => tcp.as_str(),
                pgsql::config::Host::Unix(p) => p.to_str().expect("Invalid UTF-8 in host"),
            }),
        }
    }

    /// Returns the TCP port for this database URL, falling back to the dialect's default.
    pub fn port(&self) -> u16 {
        match self {
            DatabaseURL::MySQL(opts) => opts.tcp_port(),
            DatabaseURL::PostgreSQL(config) => config.get_ports().first().copied().unwrap_or(5432),
        }
    }

    /// Return the database portion of the URL.
    pub fn db_name(&self) -> Option<&str> {
        match self {
            DatabaseURL::MySQL(opts) => opts.db_name(),
            DatabaseURL::PostgreSQL(config) => config.get_dbname(),
        }
    }

    /// Return the database that connections to this URL use, or `None` if the dialect doesn't
    /// support connecting to a database different from the one in the URL.
    pub fn connection_db_name(&self) -> Option<&str> {
        match self {
            DatabaseURL::MySQL(_) => None,
            DatabaseURL::PostgreSQL(config) => {
                Some(config.get_dbname().unwrap_or(DEFAULT_POSTGRES_DB_NAME))
            }
        }
    }

    /// Set the underlying database name.
    pub fn set_db_name(&mut self, db_name: String) {
        match self {
            DatabaseURL::MySQL(opts) => {
                *opts = OptsBuilder::from_opts(opts.clone())
                    .db_name(Some(db_name))
                    .into();
            }
            DatabaseURL::PostgreSQL(config) => {
                config.dbname(&db_name);
            }
        }
    }

    /// Returns `true` if this url is a [`DatabaseURL::MySQL`] URL.
    #[must_use]
    pub fn is_mysql(&self) -> bool {
        matches!(self, Self::MySQL(..))
    }

    /// Returns `true` if this url is a [`DatabaseURL::PostgreSQL`] URL.
    #[must_use]
    pub fn is_postgres(&self) -> bool {
        matches!(self, Self::PostgreSQL(..))
    }

    /// Returns the SQL dialect for the URL.
    pub fn dialect(&self) -> Dialect {
        match self {
            Self::PostgreSQL(_) => Dialect::PostgreSQL,
            Self::MySQL(_) => Dialect::MySQL,
        }
    }

    pub fn default_schema_search_path(&self) -> Vec<SqlIdentifier> {
        let mut paths = vec![];

        match self {
            Self::MySQL(_) => {
                if let Some(db) = self.db_name() {
                    paths.push(SqlIdentifier::from(db));
                }
            }
            Self::PostgreSQL(_) => {
                if let Some(u) = self.user() {
                    paths.push(SqlIdentifier::from(u));
                }
                paths.push(SqlIdentifier::from("public"));
            }
        }

        paths
    }

    pub fn default_timezone_name(&self) -> SqlIdentifier {
        DEFAULT_TIMEZONE_NAME.into()
    }

    pub fn set_port(&mut self, port: u16) {
        match self {
            Self::MySQL(opts) => {
                *opts = OptsBuilder::from_opts(opts.clone()).tcp_port(port).into();
            }
            Self::PostgreSQL(config) => {
                config.port(port);
            }
        }
    }

    pub fn set_host(&mut self, host: String) {
        match self {
            Self::MySQL(opts) => {
                *opts = OptsBuilder::from_opts(opts.clone())
                    .ip_or_hostname(host.as_str())
                    .into();
            }
            Self::PostgreSQL(config) => {
                config.host(host);
            }
        }
    }

    pub fn set_program_or_application_name(&mut self, program_name: String) {
        match self {
            Self::MySQL(opts) => {
                let attrs: HashMap<String, String> =
                    vec![("_program_name".to_string(), program_name.clone())]
                        .into_iter()
                        .collect();
                *opts = OptsBuilder::from_opts(opts.clone())
                    .connect_attributes(attrs)
                    .into();
            }
            Self::PostgreSQL(config) => {
                config.application_name(program_name);
            }
        }
    }
}

/// Indicates which types of client connections are allowed
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum TlsMode {
    /// client can use either plain or TLS connections
    #[default]
    Optional,
    /// TLS connections are disabled
    Disabled,
    /// Only TLS connections are allowed
    Required,
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio_postgres::config::{SslMode, SslNegotiation};

    use super::*;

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

    #[test]
    fn postgres_url_without_database() {
        let url: DatabaseURL = "postgresql://u:p@host:5432".parse().unwrap(); // trufflehog:ignore
        assert_eq!(url.db_name(), None);
        assert_eq!(url.connection_db_name(), Some(DEFAULT_POSTGRES_DB_NAME));

        let url: DatabaseURL = "postgresql://u:p@host:5432/db".parse().unwrap(); // trufflehog:ignore
        assert_eq!(url.connection_db_name(), Some("db"));
    }

    #[test]
    fn mysql_url_connection_db_name() {
        let url: DatabaseURL = "mysql://u:p@host:3306/db".parse().unwrap(); // trufflehog:ignore
        assert_eq!(url.db_name(), Some("db"));
        assert_eq!(url.connection_db_name(), None);
    }
}
