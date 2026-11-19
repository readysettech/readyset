#![deny(macro_use_extern_crate)]

pub mod mysql;
pub mod psql;
pub mod verify;

use std::cell::OnceCell;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::fs::remove_dir_all;
use std::future::Future;
use std::io::Read;
use std::marker::Send;
use std::net::{AddrParseError, IpAddr, Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use std::{io, process};

use anyhow::{anyhow, bail, ensure};
use clap::builder::NonEmptyStringValueParser;
use clap::{ArgAction, Parser};
use crossbeam_skiplist::SkipSet;
use database_utils::tls::ServerCertVerification;
use database_utils::{
    DatabaseType, SharedUpstreamRegistry, TlsMode, UpstreamConfig, UpstreamHealthMonitor,
    UpstreamServer, UpstreamServers,
};
use failpoint_macros::set_failpoint;
use futures_util::future::FutureExt;
use futures_util::stream::{BoxStream, SelectAll, StreamExt};
use health_reporter::{HealthReporter as AdapterHealthReporter, State as AdapterState};
use metrics::{counter, gauge};
use tokio::net;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::{Notify, RwLock};
use tokio::time::sleep;
use tokio_native_tls::{native_tls, TlsAcceptor};
use tokio_stream::wrappers::TcpListenerStream;
use tracing::{debug, debug_span, error, info, span, warn, Level};
use tracing_futures::Instrument;

use readyset_adapter::backend::noria_connector::NoriaConnector;
use readyset_adapter::backend::{AllowedUsers, MigrationMode, UnsupportedSetMode, UsersSync};
use readyset_adapter::cache_acl::{AclHandle, AclMatrix, ACL_QUEUE_CAPACITY};
use readyset_adapter::cache_acl_worker::AclWorker;
use readyset_adapter::cache_grants_vrel::AclCacheGrants;
use readyset_adapter::http_router::NoriaAdapterHttpRouter;
use readyset_adapter::migration_handler::MigrationHandler;
use readyset_adapter::proxied_queries_reporter::ProxiedQueriesReporter;
use readyset_adapter::query_status_cache::{
    InlineLiteralRecovery, MigrationStyle, QscSchemaChangeAdapter, QueryStatusCache,
};
use readyset_adapter::rls_coordinator::{RlsCatalog, RlsCatalogs};
use readyset_adapter::shallow_refresh_pool::ShallowRefreshPool;
use readyset_adapter::views_synchronizer::ViewsSynchronizer;
use readyset_adapter::{
    Backend, BackendBuilder, ConnectionInfo, DeploymentMode, Hold, QueryHandler,
    ReadySetStatusReporter, SharedWriteAcks, UpstreamDatabase, WaitOn,
};
use readyset_alloc::{StdThreadBuildWrapper, ThreadBuildWrapper};
use readyset_alloc_metrics::report_allocator_metrics;
use readyset_client::consensus::{
    AllowedUsersMap, AuthorityControl, AuthorityType, CacheDDLRequest, PersistedUpstreamServers,
    UpstreamServerStore, UserCredentials, UserStore,
};
use readyset_client::{CacheMode, ReadySetHandle};
use readyset_client_metrics::QueryLogMode;
use readyset_common::host_info::collect_host_info;
use readyset_common::startup::init_early_common;
use readyset_data::upstream_system_props::{
    init_system_props, parse_upstream_timezone, system_props, UpstreamSystemProperties,
};
use readyset_dataflow::Readers;
use readyset_errors::{internal_err, ReadySetError};
use readyset_metrics::init_global_recorder;
use readyset_query_logger::QueryLogger;
use readyset_schema::ReadysetSchema;
use readyset_server::worker::readers::{retry_misses, BlockingRead, ReadRequestHandler, Reply};
use readyset_server::WorkerOptions;
use readyset_shallow::CacheManager;
use readyset_sql::ast::{Relation, ShallowCacheAllowlistKind, SqlIdentifier};
use readyset_sql_parsing::ParsingPreset;
use readyset_sql_passes::adapter_rewrites::AdapterRewriteParams;
use readyset_sql_passes::shallow::{
    ShallowCacheAllowlist, ShallowCacheAllowlists, ShallowCacheEligibility,
};
use readyset_telemetry_reporter::{TelemetryBuilder, TelemetryEvent, TelemetryInitializer};
use readyset_tracing::TracingGuard;
#[cfg(feature = "failure_injection")]
use readyset_util::failpoints;
use readyset_util::futures::abort_on_panic;
use readyset_util::redacted::RedactedString;
use readyset_util::retry_with_exponential_backoff;
use readyset_util::shared_cache::SharedCache;
use readyset_util::shutdown;
use readyset_version::*;
use replicators::verify_replication_catalogs;
use schema_catalog::SchemaCatalogSynchronizer;

// readyset_alloc initializes the global allocator
extern crate readyset_alloc;

/// Retry interval to use when attempting to connect to the upstream database
const UPSTREAM_CONNECTION_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Share of the memory limit given to the shallow cache when `--shallow-memory-percent` is not set
/// and deep caches can use the same memory.
const DEFAULT_SHALLOW_MEMORY_PERCENT_WITH_DEEP: f64 = 50.0;

pub trait ConnectionHandler {
    type UpstreamDatabase: UpstreamDatabase;
    type Handler: QueryHandler;

    fn process_connection(
        &mut self,
        stream: net::TcpStream,
        backend: Backend<Self::UpstreamDatabase, Self::Handler>,
    ) -> impl Future<Output = ()> + Send;

    /// Return an immediate error to a newly-established connection, then immediately disconnect
    fn immediate_error(
        self,
        stream: net::TcpStream,
        error_message: String,
    ) -> impl Future<Output = ()> + Send;

    /// Warm handler-specific caches from the configured users. Called once
    /// during adapter startup, after the user list has been resolved.
    fn warm_up(&mut self, _users: &AllowedUsersMap) {}

    /// Returns a hook for keeping handler-specific authentication state in sync with the shared
    /// allowed-users map when it is mutated at runtime (`ALTER READYSET ADD|MODIFY|DROP USER`).
    /// `None` (the default) means there is no fast-auth cache to refresh.
    fn users_sync(&self) -> Option<Arc<dyn readyset_adapter::backend::UsersSync>> {
        None
    }
}

/// One `--admin-address` value: a bind address or `disabled`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminAddress {
    Disabled,
    Addr(SocketAddr),
}

impl FromStr for AdminAddress {
    type Err = AddrParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("disabled") {
            Ok(Self::Disabled)
        } else {
            s.parse().map(Self::Addr)
        }
    }
}

/// [`UsersSync`] wrapper that merges the admin credentials into every fast-auth refresh, so
/// `ALTER READYSET ... USER` cannot evict the admin user. Admin credentials take precedence on
/// a username collision.
#[derive(Debug)]
struct AdminUsersSync {
    inner: Arc<dyn UsersSync>,
    admin: AllowedUsersMap,
}

impl UsersSync for AdminUsersSync {
    fn refresh(&self, users: &AllowedUsersMap) {
        let mut merged = users.clone();
        merged.extend(self.admin.iter().map(|(k, v)| (k.clone(), v.clone())));
        self.inner.refresh(&merged);
    }
}

/// A listener's accepted sockets, each tagged with whether the listener serves admin connections.
type TaggedListener = BoxStream<'static, io::Result<(bool, net::TcpStream)>>;

/// Tagged at bind time; an accepted socket's local_addr never matches a wildcard bind.
fn tag_listener(listener: net::TcpListener, is_admin: bool) -> TaggedListener {
    TcpListenerStream::new(listener)
        .map(move |s| s.map(|s| (is_admin, s)))
        .boxed()
}

/// Parse and normalize the given string as an [`IpAddr`]
pub fn resolve_addr(addr: &str) -> anyhow::Result<IpAddr> {
    Ok(format!("{addr}:0")
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| anyhow!("Could not resolve address: {}", addr))?
        .ip())
}

fn parse_percent(percent: &str) -> anyhow::Result<f64> {
    let percent: f64 = percent.parse()?;
    ensure!(
        (0.0..=100.0).contains(&percent),
        "Value must be within 0.0 - 100.0"
    );
    Ok(percent)
}

pub struct NoriaAdapter<H>
where
    H: ConnectionHandler,
{
    pub description: &'static str,
    /// Addresses used to listen for incoming connections when `--address` is
    /// not set.  A single adapter can bind multiple sockets (e.g. an IPv4 and
    /// an IPv6 loopback) so clients on either family reach the adapter by
    /// default.
    pub default_addresses: Vec<SocketAddr>,
    pub connection_handler: H,
    pub database_type: DatabaseType,
    /// SQL dialect to use when parsing queries
    pub parse_dialect: readyset_sql::Dialect,
    /// Expression evaluation dialect to pass to ReadySet for all migration requests
    pub expr_dialect: readyset_data::Dialect,
}

#[derive(Parser, Debug)]
#[command(version = VERSION_STR_PRETTY)]
#[group(skip)]
pub struct Options {
    /// IP:PORT to listen on.  May be specified multiple times or as a
    /// comma-separated list to bind several sockets (e.g. an IPv4 and an
    /// IPv6 interface).  If unset, the MySQL adapter listens on
    /// `[::]:3307` (dual-stack, all interfaces) and the PostgreSQL
    /// adapter listens on `127.0.0.1:5433` and `[::1]:5433` (dual-stack
    /// loopback).
    #[arg(long, short = 'a', env = "LISTEN_ADDRESS", value_delimiter = ',')]
    address: Vec<SocketAddr>,

    /// Maximum number of client connections waiting to be accepted on each listen address.
    /// The kernel caps it at `net.core.somaxconn`.
    #[arg(long, env = "LISTEN_BACKLOG", default_value = "4096")]
    listen_backlog: u32,

    /// ReadySet deployment ID. All nodes in a deployment must have the same deployment ID.
    #[arg(long, env = "DEPLOYMENT", default_value = "readyset.db", value_parser = NonEmptyStringValueParser::new(), hide = true)]
    pub deployment: String,

    /// Database engine protocol to emulate. If omitted, will be inferred from the
    /// `upstream-db-url` or `cdc-db-url`
    #[arg(
        long,
        env = "DATABASE_TYPE",
        value_enum,
        required_unless_present_any(["upstream_db_url", "cdc_db_url"]),
        hide = true
    )]
    pub database_type: Option<DatabaseType>,

    /// Run ReadySet in standalone mode (the default) or adapter mode.
    ///
    /// When running in standalone mode, this process will run an entire deployment of ReadySet
    /// (both adapter and server).
    ///
    /// When running in adapter mode, this process will run a ReadySet adapter with no locally
    /// cached data.
    #[arg(
        long,
        env = "DEPLOYMENT_MODE",
        default_value = "standalone",
        hide = true
    )]
    deployment_mode: DeploymentMode,

    /// The authority to use
    // NOTE: hidden because the value can be derived from `--deployment-mode standalone`
    #[arg(
        long,
        env = "AUTHORITY",
        default_value_if("deployment_mode", "standalone", Some("standalone")),
        default_value = "standalone",
        hide = true
    )]
    authority: AuthorityType,

    /// Authority uri
    // NOTE: `authority_address` should come after `authority` for clap to set default values
    // properly
    #[arg(
        long,
        env = "AUTHORITY_ADDRESS",
        default_value_if("authority", "standalone", Some(".")),
        required = false,
        hide = true
    )]
    authority_address: String,

    /// Log slow queries (> 5ms)
    #[arg(long, hide = true)]
    log_slow: bool,

    /// Don't require authentication for any client connections
    #[arg(long, env = "ALLOW_UNAUTHENTICATED_CONNECTIONS", hide = true)]
    allow_unauthenticated_connections: bool,

    /// Specify the migration mode for ReadySet to use. The default "explicit" mode is the only
    /// non-experimental mode.
    #[arg(
        long,
        env = "QUERY_CACHING",
        default_value = "explicit",
        hide = true,
        conflicts_with = "auto_cache"
    )]
    query_caching: MigrationStyle,

    /// Sets the maximum time in minutes that we will retry migrations for in the
    /// migration handler. If this time is reached, the query will be exclusively
    /// sent to the upstream database.
    ///
    /// Defaults to 15 minutes.
    #[arg(
        long,
        env = "MAX_PROCESSING_MINUTES",
        default_value = "15",
        hide = true
    )]
    max_processing_minutes: u64,

    /// Sets the migration handlers's loop interval in milliseconds.
    #[arg(
        long,
        env = "MIGRATION_TASK_INTERVAL",
        default_value = "20000",
        hide = true
    )]
    migration_task_interval: u64,

    /// IP:PORT to host endpoint for scraping metrics from the adapter.
    #[arg(long, env = "METRICS_ADDRESS", default_value = "0.0.0.0:6034")]
    metrics_address: SocketAddr,

    /// Enable the embedded MCP (Model Context Protocol) HTTP server.
    /// Allows AI assistants to interact with this Readyset instance.
    #[arg(long, env = "ENABLE_MCP", default_value = "false")]
    enable_mcp: bool,

    /// IP:PORT for the MCP HTTP server (only used when --enable-mcp is set).
    /// Defaults to the loopback interface; bind to a non-loopback address only
    /// behind a TLS-terminating proxy — the endpoint speaks plaintext HTTP.
    #[arg(long, env = "MCP_ADDRESS", default_value = "127.0.0.1:6035")]
    mcp_address: SocketAddr,

    /// IP:PORT list for the admin SQL port, which serves the Readyset schema without an
    /// upstream connection.  Pass `disabled` to turn the port off.
    #[arg(
        long,
        env = "ADMIN_ADDRESS",
        value_delimiter = ',',
        default_value = "127.0.0.1:6036"
    )]
    admin_address: Vec<AdminAddress>,

    /// <user>:<password> to authenticate connections to the admin SQL port with.
    #[arg(long, env = "ADMIN_CREDENTIALS", default_value = "admin:admin")]
    admin_credentials: RedactedString,

    /// Comma list of allowed usernames:passwords to authenticate database connections with.
    /// If not set, the username and password in --upstream-db-url will be used.
    /// If --allow-unauthenticated-connections is passed, this will be ignored.
    #[arg(long, long = "allowed-users", env = "ALLOWED_USERS")]
    allowed_users_arg: Option<RedactedString>,

    #[clap(skip)]
    allowed_users: OnceCell<anyhow::Result<AllowedUsersMap>>,

    /// Enable recording and exposing Prometheus metrics
    #[arg(long, env = "PROMETHEUS_METRICS", default_value = "true", hide = true)]
    prometheus_metrics: bool,

    /// Deprecated: noria metrics have been removed. This flag is accepted for backwards
    /// compatibility but has no effect and will be removed in a future release.
    #[arg(long, hide = true)]
    noria_metrics: bool,

    /// Enable logging queries and execution metrics. This creates a histogram per unique query.
    /// Enabled by default if prometheus-metrics is enabled.
    #[arg(
        long,
        env = "QUERY_LOG_MODE",
        requires = "prometheus_metrics",
        default_value = "enabled",
        default_value_if("prometheus_metrics", "true", Some("enabled")),
        hide = true
    )]
    query_log_mode: QueryLogMode,

    /// IP address to advertise to other ReadySet instances running in the same deployment.
    ///
    /// If not specified, defaults to the value of `address`
    #[arg(long, env = "EXTERNAL_ADDRESS", value_parser = resolve_addr, hide = true)]
    external_address: Option<IpAddr>,

    #[command(flatten)]
    pub tracing: readyset_tracing::Options,

    /// readyset-psql-specific options
    #[command(flatten)]
    pub psql_options: psql::Options,

    /// readyset-mysql-specific options
    #[command(flatten)]
    pub mysql_options: mysql::MySqlOptions,

    /// Configure how ReadySet behaves when receiving unsupported SET statements.
    ///
    /// The possible values are:
    ///
    /// * "error" - return an error to the client
    /// * "proxy" (default) - proxy all subsequent statements
    /// * "allow" - allow and ignore all unsupported set statements
    #[arg(
        long,
        env = "UNSUPPORTED_SET_MODE",
        default_value = "proxy",
        hide = true
    )]
    unsupported_set_mode: UnsupportedSetMode,

    // TODO(DAN): require explicit migrations
    /// Specifies the polling interval in seconds for requesting views from the Leader.
    #[arg(long, env = "VIEWS_POLLING_INTERVAL", default_value = "5", hide = true)]
    views_polling_interval: u64,

    /// The time to wait before canceling a migration request. Defaults to 0 (unlimited).
    #[arg(
        long,
        hide = true,
        env = "MIGRATION_REQUEST_TIMEOUT_MS",
        default_value = "0"
    )]
    migration_request_timeout_ms: u64,

    /// The time to wait before canceling a controller request. Defaults to 5 seconds (0 specifies
    /// unlimited).
    #[arg(
        long,
        hide = true,
        env = "CONTROLLER_REQUEST_TIMEOUT_MS",
        default_value = "5000"
    )]
    controller_request_timeout_ms: u64,

    /// Specifies the maximum continuous failure time for any given query, in seconds, before
    /// entering into a fallback recovery mode.
    #[arg(
        long,
        hide = true,
        env = "QUERY_MAX_FAILURE_SECONDS",
        default_value = "9223372036854775"
    )]
    query_max_failure_seconds: u64,

    /// Specifies the recovery period in seconds that we enter if a given query fails for the
    /// period of time designated by the query_max_failure_seconds flag.
    #[arg(
        long,
        hide = true,
        env = "FALLBACK_RECOVERY_SECONDS",
        default_value = "0"
    )]
    fallback_recovery_seconds: u64,

    /// Percentage of memory-limit to allocate for shallow cache (0.0-100.0).
    /// Only applies when memory-limit is not 0. If not specified, shallow cache gets the whole
    /// memory limit in `shallow` cache mode and half of it in the other modes.
    #[arg(
        long,
        env = "SHALLOW_MEMORY_PERCENT",
        value_parser = parse_percent
    )]
    shallow_memory_percent: Option<f64>,

    /// Maximum size in bytes of a single shallow cache entry's values. Result sets larger than
    /// this are served from upstream but not cached.  This parameter is only intended to be
    /// tuned in the event that cost-aware admission control is insufficient in a pathological
    /// situation.  (0 = unlimited)
    #[arg(long, env = "SHALLOW_MAX_ENTRY_BYTES", default_value = "1073741824")]
    shallow_max_entry_bytes: usize,

    /// Specifies how large the pool of shallow cache refresh workers should be.
    ///
    /// These workers are responsible for refreshing shallow caches by running queries on the
    /// upstream database.  When all workers are busy, expect this many additional connections to
    /// the upstream.
    #[arg(long, env = "SHALLOW_REFRESH_WORKERS", default_value = "40")]
    shallow_refresh_workers: usize,

    /// How often, in seconds, the cache-ACL freshness worker re-checks each user's grant
    /// fingerprint against the upstream. The interval bounds how long a user revoked upstream
    /// can keep being served cache hits. Applies only when authentication is enabled.
    #[arg(long, env = "CACHE_ACL_REFRESH_INTERVAL_SECS", default_value = "300")]
    cache_acl_refresh_interval_secs: u64,

    /// How often, in seconds, the adapter pings each upstream server and retries servers marked
    /// down. Holds one idle connection per server. 0 disables it.
    #[arg(long, env = "UPSTREAM_HEALTH_INTERVAL", default_value = "10")]
    upstream_health_interval_secs: u64,

    /// Maximum extra refresh load an adaptive shallow cache may send to the upstream, as a
    /// percentage of the load required to refresh every current entry at the cache's
    /// configured refresh period.
    #[arg(
        long,
        env = "SHALLOW_ADAPTIVE_MAX_EXTRA_LOAD_PERCENT",
        default_value = "100"
    )]
    shallow_adaptive_max_extra_load_percent: u64,

    /// Postgres Row Level Security awareness for shallow caching. On by
    /// default; refuses to start if the RLS catalog cannot be loaded.
    ///
    /// Setting this to `false` is DANGEROUS: the RLS catalog is not consulted
    /// and every shallow cache is created Plain. Only safe if no table has, or
    /// ever gains, RLS -- enabling RLS on a cached table afterwards would serve
    /// one tenant's rows to another. Intended for non-RLS Postgres deployments
    /// whose connection role cannot read the catalog.
    #[arg(
        long = "enable-rls",
        env = "RLS_ENABLED",
        default_value_t = true,
        action = clap::ArgAction::Set
    )]
    enabled_rls: bool,

    /// How often, in seconds, the RLS catalog poller rescans the upstream for policy and
    /// RLS-enablement changes. The interval bounds how long a scoped shallow cache can keep
    /// serving under a stale view of the policies. Clamped to `[1, 86400]`. Applies only to a
    /// Postgres upstream with RLS support enabled.
    #[arg(
        long,
        env = "RLS_POLL_INTERVAL_SECS",
        default_value_t = readyset_rls::RlsConfig::default().poll_interval.as_secs()
    )]
    rls_poll_interval_secs: u64,

    #[command(flatten)]
    pub server_worker_options: WorkerOptions,

    /// Whether to disable telemetry reporting. Defaults to false.
    #[arg(long, env = "DISABLE_TELEMETRY")]
    disable_telemetry: bool,

    /// Whether we should wait for a failpoint request to the adapters http router, which may
    /// impact startup.
    #[arg(long, hide = true)]
    wait_for_failpoint: bool,

    /// Whether to allow ReadySet to automatically create inlined caches when we receive a CREATE
    /// CACHE command for a query with unsupported placeholders.
    ///
    /// If set, we will create a cache with literals inlined in the unsupported placeholder
    /// positions every time the statement is executed with a new set of parameters.
    // XXX JCD keep features synchronized with readyset-features.json
    #[arg(
        long,
        env = "FEATURE_PLACEHOLDER_INLINING",
        default_value = "false",
        default_missing_value = "true",
        num_args = 0..=1,
        action = ArgAction::Set,
        hide = true
    )]
    feature_placeholder_inlining: bool,

    /// If supplied we will clean up assets for the supplied deployment. If an upstream url is
    /// supplied, we will also clean up various assets related to upstream (replication slot, etc.)
    #[arg(long)]
    cleanup: bool,

    /// In [`DeploymentMode::Standalone`] mode, the address (host:port) on which the internal
    /// ReadySet server will listen.
    /// Example: 0.0.0.0:6033
    #[arg(long, env = "CONTROLLER_ADDRESS", hide = true)]
    controller_address: Option<SocketAddr>,

    /// The number of queries that will be retained and eligible to be returned by `show caches`
    /// and `show proxied queries`.
    #[arg(
        long,
        env = "QUERY_STATUS_CAPACITY",
        default_value = "100000",
        hide = true
    )]
    query_status_capacity: usize,

    /// Which address to listen on and also allow cache DDL statements to be executed from.
    /// If not set, cache ddl statements can be executed from any address
    /// If set, `address` will reject cache ddl statements.
    #[arg(long, env = "CACHE_DDL_ADDRESS", hide = true)]
    cache_ddl_address: Option<SocketAddr>,

    /// The pkcs12 identity file (certificate and key) used by ReadySet for establishing TLS
    /// connections as the server.
    ///
    /// ReadySet will not accept TLS connections if there is no identity file specified.
    #[arg(long, env = "READYSET_IDENTITY_FILE")]
    readyset_identity_file: Option<String>,

    /// Password for the pkcs12 identity file used by ReadySet for establishing TLS connections as
    /// the server.
    ///
    /// If password is not provided, ReadySet will try using an empty string to unlock the identity
    /// file.
    #[arg(
        long,
        requires = "readyset_identity_file",
        env = "READYSET_IDENTITY_FILE_PASSWORD"
    )]
    readyset_identity_file_password: Option<RedactedString>,

    /// Specifies the types of client connections permitted to connect to Readyset.
    ///
    /// The available options are:
    ///
    /// * "optional" (default) - Clients can connect using either plain or TLS connections.
    /// * "disabled" - TLS connections are not allowed; only plain connections are permitted.
    /// * "required" - Only TLS connections are allowed; plain connections are rejected.
    #[arg(long, env = "TLS_MODE", default_value = "optional")]
    pub tls_mode: TlsMode,

    /// How long, in milliseconds, a client has to complete the connection handshake and
    /// authenticate before Readyset closes the connection.
    #[arg(long, env = "CLIENT_CONNECT_TIMEOUT_MS", default_value = "10000")]
    pub client_connect_timeout_ms: u64,

    /// Specifies the sample rate for the background query sampler. 0 means no sampling.
    #[arg(long, env = "SAMPLER_SAMPLE_RATE", default_value = "0.01")]
    pub sampler_sample_rate: f64,

    /// Specifies the maximum queue size for the background query sampler.
    /// Exceeding this size will cause the adaptor to not add new queries to the sampler queue.
    #[arg(long, env = "SAMPLER_QUEUE_CAPACITY", default_value = "1024")]
    sampler_queue_capacity: usize,

    /// Specifies the maximum number of retries for a mismatched query.
    #[arg(long, env = "SAMPLER_MAX_RETRIES", default_value = "6")]
    sampler_max_retries: u8,

    /// Specifies the delay between retries for a mismatched query.
    #[arg(long, env = "SAMPLER_RETRY_DELAY_MS", default_value = "10000")]
    sampler_retry_delay_ms: u64,

    /// Specifies the maximum number of queries to sample per second.
    #[arg(long, env = "SAMPLER_MAX_QUERIES_PER_SECOND", default_value = "100")]
    sampler_max_queries_per_second: u64,

    /// Specifies the timeout for sampler queries.
    #[arg(long, env = "SAMPLER_QUERY_TIMEOUT_MS", default_value = "1000")]
    sampler_query_timeout_ms: u64,

    /// If set, Readyset will only verify if the current configuration is valid and then exit.
    ///
    /// On success, the exit code will be zero with a message printed to stdout.  On failure, the
    /// exit code will be nonzero with a message printed to stderr.
    ///
    /// If this option is omitted, Readyset will still perform the verification steps, exiting if
    /// there is a failure, while outputting a message to the log.  If you want to force Readyset to
    /// continue to run even if there is a failure, pass --verify-skip.
    #[arg(long, env = "VERIFY", conflicts_with = "verify_skip")]
    pub verify: bool,

    /// If set, Readyset will skip the startup verification checks.
    #[arg(long, env = "VERIFY_SKIP", conflicts_with = "verify")]
    pub verify_skip: bool,

    /// If set, simulates a startup verification failure.
    #[arg(long, env = "VERIFY_FAIL", hide = true)]
    verify_fail: bool,

    /// How Readyset handles CREATE CACHE statements without explicit DEEP or SHALLOW modifiers.
    #[arg(
        long,
        env = "CACHE_MODE",
        default_value_t = CacheMode::default(),
        conflicts_with = "auto_cache"
    )]
    pub cache_mode: CacheMode,

    /// Allow shallow-caching queries that call non-deterministic functions
    /// (e.g. `now()`, `rand()`). System-schema and session-variable references
    /// remain ineligible for shallow caching. Off by default.
    #[arg(long, env = "SHALLOW_CACHE_ALLOW_NONDETERMINISTIC")]
    pub shallow_cache_allow_nondeterministic: bool,

    /// Allow shallow-caching queries that call user-defined functions. A UDF may
    /// have side effects or be non-deterministic, so this is off by default.
    #[arg(long, env = "SHALLOW_CACHE_ALLOW_UDF")]
    pub shallow_cache_allow_udf: bool,

    /// Allow shallow-caching queries that reference system schemas
    /// (`information_schema`, `pg_catalog`, `pg_*`, `mysql`,
    /// `performance_schema`, ...). Off by default.
    #[arg(long, env = "SHALLOW_CACHE_ALLOW_SYSTEM_SCHEMA")]
    pub shallow_cache_allow_system_schema: bool,

    /// Allow shallow-caching queries that reference session or user variables
    /// (`@var`, `@@var`). A session variable's value differs per connection, so
    /// caching such a query is incorrect across sessions; off by default.
    #[arg(long, env = "SHALLOW_CACHE_ALLOW_SESSION_SPECIFIC")]
    pub shallow_cache_allow_session_specific: bool,

    /// Allow shallow-caching queries that call any function, including
    /// user-defined, non-deterministic, and ones with side effects. This is
    /// the broad escape hatch: functions with side effects or that block
    /// (`nextval`, `set_config`, `pg_notify`, advisory locks, `dblink`,
    /// `sleep`, ...) have no narrower opt-in because caching one fires the
    /// effect once at fill and then never again. Non-function guards (system
    /// schema, session variables, unseeded `TABLESAMPLE`) still apply. Off by
    /// default.
    #[arg(long, env = "SHALLOW_CACHE_ALLOW_ALL_FUNCTIONS")]
    pub shallow_cache_allow_all_functions: bool,

    /// Enable every shallow-cache eligibility opt-in at once: shorthand for
    /// `--shallow-cache-allow-nondeterministic`, `--shallow-cache-allow-udf`,
    /// `--shallow-cache-allow-all-functions`, `--shallow-cache-allow-system-schema`,
    /// and `--shallow-cache-allow-session-specific`. This includes opt-ins that
    /// are incorrect rather than merely stale (session variables, side effects),
    /// so enable it only when that is acceptable. Off by default.
    #[arg(
        long,
        env = "SHALLOW_CACHE_ALLOW_ALL",
        conflicts_with_all = [
            "shallow_cache_allow_nondeterministic",
            "shallow_cache_allow_udf",
            "shallow_cache_allow_all_functions",
            "shallow_cache_allow_system_schema",
            "shallow_cache_allow_session_specific",
        ]
    )]
    pub shallow_cache_allow_all: bool,

    /// Enable Readyset's automatic shallow caching mode.
    ///
    /// Shorthand for `--cache-mode=shallow --query-caching=inrequestpath`: every
    /// previously-unseen SELECT becomes a candidate for an automatically-created
    /// shallow cache.  Mutually exclusive with `--cache-mode` and
    /// `--query-caching`; pass those explicitly only when you need finer-grained
    /// control than this flag provides.
    #[arg(long, env = "AUTO_CACHE")]
    pub auto_cache: bool,

    /// Specifies the default TTL for shallow caches when no TTL is specified.
    #[arg(long, env = "DEFAULT_TTL_MS", default_value = "10000")]
    default_ttl_ms: u64,

    /// Specifies the default coalesce interval for shallow caches when none is specified.
    ///
    /// A value of 0 will disable coalescing by default.
    #[arg(long, env = "DEFAULT_COALESCE_MS", default_value = "5000")]
    default_coalesce_ms: u64,

    /// Opportunistic read-your-writes window (ms). Applies only *outside* transactions:
    /// after any write on a session, reads on that same session bypass the cache and go
    /// to the upstream for this many milliseconds. In-transaction routing is governed by
    /// the per-cache `TrxCachePolicy` (`NEVER` / `ALWAYS` / `UNTIL WRITE`), not this
    /// window. The intent is to give upstream replication a chance to catch up before
    /// serving cached reads of just-written rows.
    ///
    /// This is opportunistic, not a consistency guarantee. Once the window elapses, reads
    /// resume from the cache, and the cache may still hold a pre-write value (e.g. a TTL
    /// that has not yet expired, or a row Readyset has not yet refreshed). Use only when
    /// occasional stale reads after the window are acceptable.
    ///
    /// Unset (the default) disables the window; a value of 0 also disables it.
    #[arg(long, env = "OPPORTUNISTIC_RYW_MS")]
    opportunistic_ryw_ms: Option<u64>,

    /// Hold the reply to each committed write until Readyset has replicated that write, for at
    /// most this many milliseconds. Once the reply arrives, Readyset's copy of the written
    /// tables holds the write, and so do the deep caches over them.
    ///
    /// A write whose wait reaches the limit is acknowledged anyway, since it has already
    /// committed upstream. Requires a PostgreSQL upstream of version 14 or later, or a MySQL
    /// upstream replicated by GTID (`--require-gtid`), without which Readyset does not start.
    ///
    /// Unset (the default) acknowledges writes at once; a value of 0 does the same. A session
    /// sets its own limit with `SET readyset.wait_on_write_ms`.
    #[arg(long, env = "WAIT_ON_WRITE_MS")]
    wait_on_write_ms: Option<u64>,

    /// After a session commits a write, have its next read from a deep cache wait until
    /// Readyset has replicated that write, for at most this many milliseconds. The write is
    /// acknowledged once Readyset knows where it is in the upstream's log, so only the session
    /// that wrote waits, and only when it reads.
    ///
    /// A read whose wait reaches the limit goes to the upstream, and so do the session's later
    /// reads until the read after another write finds that write replicated. Has the same
    /// requirements as `--wait-on-write-ms`, and cannot be used with it.
    ///
    /// Unset (the default) waits for nothing; a value of 0 does the same. A session sets its
    /// own limit with `SET readyset.wait_on_read_ms`, which replaces the session's
    /// `readyset.wait_on_write_ms`, and the other way round.
    #[arg(long, env = "WAIT_ON_READ_MS", conflicts_with = "wait_on_write_ms")]
    wait_on_read_ms: Option<u64>,

    /// Specifies the name for Readyset's virtual schema.
    ///
    /// Make sure this database/schema does not exist on your upstream.
    #[arg(long, env = "READYSET_SCHEMA", default_value = "readyset")]
    readyset_schema: String,

    /// Number of separate tokio runtimes to spread client connections across. 0 (the default) runs
    /// every connection on the main runtime.
    ///
    /// A tokio runtime has exactly one I/O driver, held under an exclusive lock, so readiness
    /// discovery for every connection on it is serialized through one thread at a time regardless
    /// of how many workers are idle. On read-heavy workloads that single driver saturates and
    /// becomes the throughput ceiling well before the CPU does. Tokio offers no way to add drivers
    /// to one runtime, so connections are spread over several runtimes instead, each one going to
    /// the runtime carrying the fewest live connections.
    ///
    /// Worth raising when reads are the bottleneck and the process is not CPU-bound. Each shard is
    /// an additional runtime with its own worker threads (see `--shard-worker-threads`), and work
    /// cannot be stolen across shards, so a shard that draws unusually expensive connections cannot
    /// borrow capacity from an idle one.
    #[arg(long, env = "RUNTIME_SHARDS", default_value = "0")]
    pub runtime_shards: usize,

    /// Worker threads per connection shard runtime.
    ///
    /// Defaults to the available parallelism divided by `--runtime-shards`, so that the shards
    /// together cover the machine rather than each sizing itself to every core. Has no effect
    /// unless `--runtime-shards` is set.
    #[arg(long, env = "SHARD_WORKER_THREADS")]
    pub shard_worker_threads: Option<usize>,
}

impl Options {
    /// How sessions wait for their committed writes unless they set their own wait. A MySQL
    /// upstream names a write by its GTID, which only a replicator that tracks GTIDs confirms.
    fn wait_on(&self, database_type: DatabaseType) -> anyhow::Result<Option<Hold>> {
        let wait_on = match (self.wait_on_write_ms, self.wait_on_read_ms) {
            (Some(millis), _) => Hold::from_millis(millis, WaitOn::Write),
            (None, Some(millis)) => Hold::from_millis(millis, WaitOn::Read),
            (None, None) => None,
        };
        let config = &self.server_worker_options.replicator_config;
        let tracks_gtids = config.require_gtid
            || config
                .cdc_servers()
                .is_ok_and(|servers| !servers.is_single());
        if wait_on.is_some() && database_type == DatabaseType::MySQL && !tracks_gtids {
            bail!("--wait-on-write-ms and --wait-on-read-ms require --require-gtid on MySQL");
        }
        Ok(wait_on)
    }

    /// Apply the `--auto-cache` shorthand: when set, force `cache_mode` to
    /// [`CacheMode::Shallow`] and `query_caching` to
    /// [`MigrationStyle::InRequestPath`].  Conflicts with the underlying flags
    /// are caught by clap at parse time, so this only ever overwrites the
    /// defaults.
    pub fn resolve_auto_cache(&mut self) {
        if self.auto_cache {
            self.cache_mode = CacheMode::Shallow;
            self.query_caching = MigrationStyle::InRequestPath;
        }
    }

    pub fn resolve_parsing_preset(&mut self) {
        if self.cache_mode.is_shallow() && self.server_worker_options.parsing_preset.is_none() {
            // We're never going to look at what nom-sql produces in shallow mode.
            self.server_worker_options.parsing_preset = Some(ParsingPreset::OnlySqlparser);
        }
    }

    /// Apply the `--shallow-cache-allow-all` shorthand: when set, enable every
    /// per-category shallow-cache eligibility opt-in so the rest of the code
    /// reads only the individual flags.
    pub fn resolve_shallow_cache_allow_all(&mut self) {
        if self.shallow_cache_allow_all {
            warn!(
                "--shallow-cache-allow-all enables every eligibility opt-in, \
                 including session/user variables and functions with side \
                 effects; caching those queries is incorrect, not merely stale"
            );
            self.shallow_cache_allow_nondeterministic = true;
            self.shallow_cache_allow_udf = true;
            self.shallow_cache_allow_all_functions = true;
            self.shallow_cache_allow_system_schema = true;
            self.shallow_cache_allow_session_specific = true;
        }
    }

    /// Build the shallow-cache eligibility opt-ins from the CLI flags. Call
    /// [`Self::resolve_shallow_cache_allow_all`] first so the `--allow-all`
    /// shorthand is already folded into the per-category flags.
    pub fn shallow_cache_eligibility(&self) -> ShallowCacheEligibility {
        ShallowCacheEligibility {
            allow_nondeterministic: self.shallow_cache_allow_nondeterministic,
            allow_udf: self.shallow_cache_allow_udf,
            allow_all_functions: self.shallow_cache_allow_all_functions,
            allow_system_schema: self.shallow_cache_allow_system_schema,
            allow_session_specific: self.shallow_cache_allow_session_specific,
        }
    }

    /// The address the Authority is reached at.
    fn authority_address(&self) -> String {
        match self.authority {
            AuthorityType::Standalone => self
                .server_worker_options
                .storage_dir(&self.deployment)
                .into_os_string()
                .into_string()
                .unwrap_or_else(|_| self.authority_address.clone()),
            _ => self.authority_address.clone(),
        }
    }

    /// Replace the `--upstream-db-url` and `--cdc-db-url` values with the lists stored in the
    /// Authority, if it holds any.
    pub async fn resolve_upstream_servers(&mut self) -> anyhow::Result<()> {
        let authority = self
            .authority
            .to_authority(&self.authority_address(), &self.deployment)?;
        let stored = authority
            .load_upstream_servers()
            .await
            .map_err(|e| anyhow!("Failed to load the upstream server list: {e}"))?;
        match stored {
            Some(stored) => self.apply_upstream_servers(stored),
            None => Ok(()),
        }
    }

    /// Return the databases replicated in addition to the URL's database: the list stored in the
    /// Authority, or `--replication-databases` if none is stored.
    async fn replication_catalogs(&self) -> anyhow::Result<Vec<String>> {
        let authority = self
            .authority
            .to_authority(&self.authority_address(), &self.deployment)?;
        let stored = authority
            .load_replication_catalogs()
            .await
            .map_err(|e| anyhow!("Failed to load the replicated databases: {e}"))?;
        let config = &self.server_worker_options.replicator_config;
        Ok(stored.unwrap_or_else(|| config.replication_catalogs.clone()))
    }

    /// Seed the Authority with this process's lists if it holds none yet, and adopt the stored
    /// ones. Runs after the preflight, so a failed start leaves the Authority untouched.
    pub async fn persist_upstream_servers(&mut self) -> anyhow::Result<()> {
        self.verify_db_names()?;
        let authority = self
            .authority
            .to_authority(&self.authority_address(), &self.deployment)?;
        let config = &self.server_worker_options.replicator_config;
        let bootstrap = PersistedUpstreamServers {
            upstream_db_url: config.upstream_servers()?.map(|s| s.raw_list()),
            cdc_db_url: config.cdc_list()?.map(|s| s.raw_list()),
        };
        let stored = authority
            .load_or_init_upstream_servers(bootstrap)
            .await
            .map_err(|e| anyhow!("Failed to store the upstream server list: {e}"))?;
        self.apply_upstream_servers(stored)
    }

    fn apply_upstream_servers(&mut self, stored: PersistedUpstreamServers) -> anyhow::Result<()> {
        let config = &mut self.server_worker_options.replicator_config;
        let stored_upstream = stored
            .upstream_db_url
            .as_deref()
            .map(|s| s.parse())
            .transpose()
            .map_err(|e| anyhow!("Invalid stored upstream server list: {e}"))?;
        let stored_cdc = stored
            .cdc_db_url
            .as_deref()
            .map(|s| s.parse())
            .transpose()
            .map_err(|e| anyhow!("Invalid stored CDC server list: {e}"))?;
        if stored_upstream != config.upstream_servers()? || stored_cdc != config.cdc_list()? {
            warn!(
                "Using the upstream server lists stored in the Authority; --upstream-db-url and \
                 --cdc-db-url on the command line are ignored after the first start. Change the \
                 lists with ALTER READYSET CHANGE UPSTREAM and ALTER READYSET CHANGE CDC."
            );
            config.upstream_db_url = stored_upstream
                .map(UpstreamServers::into_vec)
                .unwrap_or_default();
            config.cdc_db_url = stored_cdc
                .map(UpstreamServers::into_vec)
                .unwrap_or_default();
        }
        self.verify_db_names()
            .map_err(|e| anyhow!("Invalid stored upstream server lists: {e}"))
    }

    /// Infer the database type from the upstream and/or CDC URLs, validating each server list and
    /// that they agree if both are present. Returns `None` if neither URL is provided.
    fn infer_database_type_from_urls(&self) -> anyhow::Result<Option<DatabaseType>> {
        let config = &self.server_worker_options.replicator_config;
        match (config.upstream_servers()?, config.cdc_list()?) {
            (Some(servers), Some(cdc_servers)) => {
                let inferred = servers.database_type();
                let cdc_inferred = cdc_servers.database_type();
                if inferred != cdc_inferred {
                    bail!(
                        "Database type for --upstream-db-url ({}) does not match \
                         database type for --cdc-db-url ({})",
                        inferred,
                        cdc_inferred
                    );
                }
                Ok(Some(inferred))
            }
            (Some(servers), None) | (None, Some(servers)) => Ok(Some(servers.database_type())),
            (None, None) => Ok(None),
        }
    }

    /// Check that the user has provided a database type or a database URL (upstream or CDC).
    /// If both are provided, we verify they are consistent.
    pub fn database_type(&self) -> anyhow::Result<DatabaseType> {
        let inferred = self.infer_database_type_from_urls()?;
        match (self.database_type, inferred) {
            (None, None) => {
                bail!("One of --database-type, --upstream-db-url, or --cdc-db-url is required")
            }
            (None, Some(dt)) | (Some(dt), None) => Ok(dt),
            (Some(dt), Some(inferred)) => {
                if dt != inferred {
                    bail!(
                        "Provided --database-type {dt} does not match database type {inferred} \
                         inferred from database URL"
                    );
                }
                Ok(dt)
            }
        }
    }

    /// Builds the TLS acceptor for client connections, selecting the first of `alpn_protocols` that
    /// the client offers.
    pub fn tls_acceptor(
        &self,
        alpn_protocols: &[&str],
    ) -> anyhow::Result<Option<Arc<TlsAcceptor>>> {
        let Some(ref path) = self.readyset_identity_file else {
            return Ok(None);
        };

        let mut identity_file = std::fs::File::open(path)?;
        let mut identity = vec![];
        identity_file.read_to_end(&mut identity)?;

        let password = self
            .readyset_identity_file_password
            .as_deref()
            .map_or_default(String::as_str);

        let tls_identity = native_tls::Identity::from_pkcs12(&identity, password)?;

        let acceptor = native_tls::TlsAcceptor::builder(tls_identity)
            .accept_alpn(alpn_protocols)
            .build()?;
        Ok(Some(Arc::new(TlsAcceptor::from(acceptor))))
    }

    fn process_pair(&self, pair: &str) -> Result<(String, String), anyhow::Error> {
        let mut parts = pair.trim().splitn(2, ':');
        match (parts.next(), parts.next()) {
            (Some(user), Some(pass)) => {
                let user = user.trim();
                let pass = pass.trim();
                ensure!(
                    !user.is_empty() && !pass.is_empty(),
                    "Invalid user:password pair format. Expected format: user:password"
                );
                Ok((user.to_string(), pass.to_string()))
            }
            _ => bail!("Invalid user:password pair format. Expected format: user:password"),
        }
    }

    /// Add one `user:password` pair to `users`. A user's first occurrence sets their primary
    /// password and a second sets their retained one.
    fn add_allowed_pair(
        users: &mut AllowedUsersMap,
        user: String,
        password: String,
    ) -> anyhow::Result<()> {
        match users.entry(user) {
            Entry::Vacant(entry) => {
                entry.insert(UserCredentials::new(password));
            }
            Entry::Occupied(mut entry) => {
                ensure!(
                    entry.get().old.is_none(),
                    "user '{}' appears more than twice in --allowed-users",
                    entry.key()
                );
                entry.get_mut().old = Some(password.into());
            }
        }
        Ok(())
    }

    fn build_allowed_users(&self) -> anyhow::Result<AllowedUsersMap> {
        let upstream_url = self
            .server_worker_options
            .replicator_config
            .preferred_upstream_url();
        // Parse allowed users from comma-separated "user:pass" pairs
        let mut allowed_users = self
            .allowed_users_arg
            .as_ref()
            .map(|s| {
                let mut users = AllowedUsersMap::new();
                let mut current = String::new();
                let mut in_quotes = false;
                let mut quote_char = None;

                // Parse character by character
                for (i, c) in s.chars().enumerate() {
                    match c {
                        '\'' | '"' if !in_quotes => {
                            in_quotes = true;
                            quote_char = Some(c);
                        }
                        c if Some(c) == quote_char => {
                            if let Some(next_c) = s.chars().nth(i + 1) {
                                if next_c == c {
                                    // Handle escaped quote
                                    current.push(c);
                                    continue; // Skip next quote
                                }
                            }
                            in_quotes = false;
                            quote_char = None;
                        }
                        ',' if !in_quotes => {
                            if !current.is_empty() {
                                let (user, pass) = self.process_pair(&current)?;
                                Self::add_allowed_pair(&mut users, user, pass)?;
                                current.clear();
                            }
                        }
                        _ => current.push(c),
                    }
                }

                // Process the last pair if any
                if !current.is_empty() {
                    let (user, pass) = self.process_pair(&current)?;
                    Self::add_allowed_pair(&mut users, user, pass)?;
                }

                ensure!(!in_quotes, "Unclosed quote in input");

                Ok(users)
            })
            .transpose()?
            .unwrap_or_default();

        let retained = allowed_users
            .iter()
            .find(|(_, credentials)| credentials.old.is_some())
            .map(|(user, _)| user.clone());
        if let Some(user) = retained {
            let dialect: readyset_sql::Dialect = self.database_type()?.into();
            ensure!(
                dialect.supports_dual_passwords(),
                "duplicate user '{user}' in --allowed-users, but upstream does not support \
                 password rotation"
            );
        }

        match (
            upstream_url.as_ref().and_then(|url| url.user()),
            upstream_url.as_ref().and_then(|url| url.password()),
        ) {
            (Some(user), Some(pass)) => {
                if allowed_users.contains_key(user) {
                    bail!("Duplicate user found: {user}");
                }
                allowed_users.insert(user.to_owned(), UserCredentials::new(pass.to_owned()))
            }
            _ => None,
        };

        ensure!(
            !allowed_users.is_empty(),
            "At least one user must be allowed"
        );

        Ok(allowed_users)
    }

    /// Get credentials by username for the users allowed to connect to Readyset.
    fn get_allowed_users(&self, allow_all: bool) -> anyhow::Result<AllowedUsersMap> {
        if allow_all {
            return Ok(AllowedUsersMap::new());
        }
        match self
            .allowed_users
            .get_or_init(|| self.build_allowed_users())
        {
            Ok(users) => Ok(users.clone()),
            Err(e) => bail!(
                "Failed to build authentication map from --upstream-db-url or --allowed-users. \
                 Please ensure they are present and correctly formatted as follows: \
                 --upstream-db-url \
                 <protocol>://<username>:<password>@<address>[:<port>][/<database>] or \
                 --allowed-users <username:password>[,<username:password>...]: {e}"
            ),
        }
    }

    /// Admin-port bind addresses; empty when `--admin-address disabled` is passed.
    fn admin_addresses(&self) -> anyhow::Result<Vec<SocketAddr>> {
        let addresses: Vec<SocketAddr> = self
            .admin_address
            .iter()
            .filter_map(|address| match address {
                AdminAddress::Addr(addr) => Some(*addr),
                AdminAddress::Disabled => None,
            })
            .collect();
        ensure!(
            addresses.len() == self.admin_address.len() || addresses.is_empty(),
            "--admin-address 'disabled' cannot be combined with addresses"
        );
        Ok(addresses)
    }

    /// Check that Postgres URLs specify a database outside shallow cache mode.
    fn verify_db_names(&self) -> anyhow::Result<()> {
        let config = &self.server_worker_options.replicator_config;
        if !config.replication_catalogs.is_empty() {
            self.verify_replication_catalogs()?;
        }
        if self.cache_mode.is_shallow() {
            return Ok(());
        }
        for (arg, servers) in [
            ("--upstream-db-url", &config.upstream_db_url),
            ("--cdc-db-url", &config.cdc_db_url),
        ] {
            for url in servers.iter().map(UpstreamServer::url) {
                ensure!(
                    !url.is_postgres() || url.db_name().is_some(),
                    "When not in shallow cache only mode, {arg} must specify a database"
                );
            }
        }
        Ok(())
    }

    fn verify_replication_catalogs(&self) -> anyhow::Result<()> {
        let config = &self.server_worker_options.replicator_config;
        ensure!(
            !self.cache_mode.is_shallow(),
            "--replication-databases is not valid in shallow cache only mode"
        );
        verify_replication_catalogs(config)
            .map_err(|e| anyhow!("--replication-databases: {}", verify::check_message(e)))
    }

    /// The `(user, password)` from `--admin-credentials`.
    fn get_admin_credentials(&self) -> anyhow::Result<(String, String)> {
        self.process_pair(&self.admin_credentials)
            .map_err(|e| anyhow!("--admin-credentials: {e}"))
    }
}

async fn connect_upstream<U>(
    upstream_config: UpstreamConfig,
    upstream_registry: &SharedUpstreamRegistry,
) -> Result<Option<U>, U::Error>
where
    U: UpstreamDatabase,
{
    if let Some(registry) =
        readyset_adapter::upstream_servers::registry_for(Some(upstream_registry), &upstream_config)
    {
        set_failpoint!(failpoints::UPSTREAM);

        // Upstream services can start accepting connections slightly after the adapter/server
        // starts, so retry within a fixed retry count. Each connect is bounded by
        // --upstream-connect-timeout, and a server that times out is marked down and skipped.
        retry_with_exponential_backoff!(
            {
                match readyset_adapter::upstream_servers::connect_picked::<U>(
                    &registry,
                    &upstream_config,
                    None,
                    None,
                    None,
                    false,
                )
                .await
                {
                    Ok((conn, _picked)) => Ok(Some(conn)),
                    Err(e) => {
                        warn!(error = %e, "Upstream connection error, retrying");
                        Err(e)
                    }
                }
            },
            retries: 8,
            delay: 50,
            backoff: 2,
        )
    } else {
        Ok(None)
    }
}

/// Queries the upstream for its system properties (search path, timezone, casing, version),
/// retrying until the upstream is reachable. The adapter can't serve without these, so callers
/// block on this at startup.
async fn load_system_props<U>(
    upstream_config: UpstreamConfig,
    upstream_registry: Arc<SharedUpstreamRegistry>,
) -> UpstreamSystemProperties
where
    U: UpstreamDatabase,
{
    if upstream_config.upstream_db_url.is_empty() {
        return UpstreamSystemProperties {
            search_path: upstream_config.default_schema_search_path(),
            timezone: parse_upstream_timezone(&upstream_config.default_timezone_name()),
            ..Default::default()
        };
    }

    let try_load = move |upstream_config: UpstreamConfig,
                         upstream_registry: Arc<SharedUpstreamRegistry>| async move {
        let upstream = connect_upstream::<U>(upstream_config.clone(), &upstream_registry).await?;

        let Some(mut upstream) = upstream else {
            return Err(internal_err!(
                "connect_upstream returned None when upstream_db_url is set"
            )
            .into());
        };

        let search_path = upstream.schema_search_path().await?;
        let timezone_name = upstream.timezone_name().await?;
        let lower_case_database_names = upstream.lower_case_database_names().await?;
        let lower_case_table_names = upstream.lower_case_table_names().await?;
        let db_version = upstream.version();
        let group_concat_max_len = upstream.group_concat_max_len().await?;
        let server_default_collation = upstream.server_default_collation().await?;
        let max_allowed_packet = upstream.max_allowed_packet().await?;
        let wait_timeout = upstream.wait_timeout().await?;
        let interactive_timeout = upstream.interactive_timeout().await?;

        Ok::<_, U::Error>(UpstreamSystemProperties {
            search_path,
            timezone: parse_upstream_timezone(&timezone_name),
            lower_case_database_names,
            lower_case_table_names,
            db_version,
            group_concat_max_len,
            server_default_collation,
            max_allowed_packet,
            wait_timeout,
            interactive_timeout,
        })
    };

    let mut first_failure = true;
    loop {
        match try_load(upstream_config.clone(), Arc::clone(&upstream_registry)).await {
            Ok(props) => return props,
            Err(error) => {
                if first_failure {
                    warn!(%error, "Loading upstream system properties failed, retrying");
                    first_failure = false;
                } else {
                    debug!(%error, "Loading upstream system properties failed, retrying");
                }
                sleep(UPSTREAM_CONNECTION_RETRY_INTERVAL).await;
            }
        }
    }
}

/// Resolves the shallow cache capacity in bytes, or `None` for unbounded. A memory limit of 0 means
/// unlimited, so the shallow cache is unbounded too.
fn shallow_max_capacity(
    memory_limit: usize,
    percent: Option<f64>,
    cache_mode: CacheMode,
) -> Option<u64> {
    if memory_limit == 0 {
        return None;
    }
    let percent = percent.unwrap_or(match cache_mode {
        CacheMode::Shallow => 100.0,
        CacheMode::Deep | CacheMode::DeepThenShallow => DEFAULT_SHALLOW_MEMORY_PERCENT_WITH_DEEP,
    });
    Some((memory_limit as f64 * percent / 100.0) as u64)
}

/// Bind a listener that queues up to `backlog` connections waiting to be accepted.
fn bind_listener(addr: SocketAddr, backlog: u32) -> std::io::Result<net::TcpListener> {
    let socket = if addr.is_ipv4() {
        net::TcpSocket::new_v4()?
    } else {
        net::TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    socket.listen(backlog)
}

/// The backlog the kernel applies to a `listen` request: the requested value, capped by
/// `somaxconn` when it is known.
fn effective_backlog(requested: u32, somaxconn: Option<u32>) -> u32 {
    somaxconn.map_or(requested, |max| requested.min(max))
}

fn somaxconn() -> Option<u32> {
    std::fs::read_to_string("/proc/sys/net/core/somaxconn")
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// Resolves worker threads per connection shard, defaulting to `available_parallelism / shards` so
/// that the shards together cover the machine without each one sizing itself to every core.
fn shard_worker_threads(shards: usize, configured: Option<usize>) -> usize {
    if let Some(n) = configured.filter(|n| *n > 0) {
        return n;
    }
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    (cores / shards.max(1)).max(1)
}

fn build_adapter_runtime(
    thread_name: String,
    worker_threads: Option<usize>,
) -> anyhow::Result<tokio::runtime::Runtime> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .with_sys_hooks()
        .enable_all()
        .thread_name(thread_name);

    if let Some(worker_threads) = worker_threads {
        builder.worker_threads(worker_threads);
    }

    Ok(builder.build()?)
}

/// Builds the runtime that accepts connections and runs the adapter's background tasks.
pub fn init_adapter_runtime() -> anyhow::Result<tokio::runtime::Runtime> {
    build_adapter_runtime("Adapter Runtime".into(), None)
}

/// Builds the runtimes that client connections are spread across, per `--runtime-shards`, or an
/// empty `Vec` when sharding is disabled.
///
/// Only *client connection* tasks are moved onto these; the main runtime keeps the accept loop and
/// every background task. That split is deliberate -- anything spawned once per process (the query
/// logger, metrics reporters, replication, the schema catalog synchronizer) would become one copy
/// per shard if the shards were peers rather than connection pools.
fn init_connection_shard_runtimes(
    shards: usize,
    worker_threads: Option<usize>,
) -> anyhow::Result<Vec<tokio::runtime::Runtime>> {
    if shards == 0 {
        return Ok(Vec::new());
    }

    let worker_threads = shard_worker_threads(shards, worker_threads);
    (0..shards)
        .map(|i| build_adapter_runtime(format!("Conn Shard {i}"), Some(worker_threads)))
        .collect()
}

/// One connection shard: where its connections are spawned, and how many are live.
///
/// The [`Runtime`](tokio::runtime::Runtime) itself stays out of here because shutting one down
/// consumes it, and these are shared with every connection task for the life of the process.
struct ConnectionShard {
    handle: tokio::runtime::Handle,
    live: AtomicUsize,
}

/// The shards client connections are spread across, empty unless `--runtime-shards` is set.
///
/// Placement follows the live connection count, so clients that connect and disconnect without
/// staying -- health probes, authentication retries, a driver reconnecting on upstream errors --
/// leave the balance of the surviving connections untouched.
#[derive(Clone)]
struct ConnectionShards(Arc<[ConnectionShard]>);

impl ConnectionShards {
    fn new(runtimes: &[tokio::runtime::Runtime]) -> Self {
        ConnectionShards(
            runtimes
                .iter()
                .map(|rt| ConnectionShard {
                    handle: rt.handle().clone(),
                    live: AtomicUsize::new(0),
                })
                .collect(),
        )
    }

    /// Claims the least loaded shard, or `None` when sharding is off. The claim holds the shard
    /// until dropped.
    ///
    /// The counts are read one at a time, so the winner may be stale by the time it is claimed.
    /// That only ever costs a slightly uneven split, which the next claim corrects.
    fn claim(&self) -> Option<ShardClaim> {
        let shard = self
            .0
            .iter()
            .enumerate()
            .min_by_key(|(_, shard)| shard.live.load(Ordering::Relaxed))
            .map(|(shard, _)| shard)?;
        self.0[shard].live.fetch_add(1, Ordering::Relaxed);
        Some(ShardClaim {
            shards: self.clone(),
            shard,
        })
    }
}

/// One connection's hold on a shard, released however the connection ends.
struct ShardClaim {
    shards: ConnectionShards,
    shard: usize,
}

impl ShardClaim {
    fn handle(&self) -> &tokio::runtime::Handle {
        &self.shards.0[self.shard].handle
    }
}

impl Drop for ShardClaim {
    fn drop(&mut self) {
        self.shards.0[self.shard]
            .live
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// A freshly accepted client socket on its way to the task that will serve it.
///
/// A [`net::TcpStream`] is registered with the I/O driver of the runtime it was created in, and
/// moving the *task* to another runtime does not move that registration -- readiness for the socket
/// would still be discovered by the accepting runtime's driver, which is the exact serialization
/// sharding exists to break. So when a connection is handed to a shard, the socket crosses the
/// boundary unregistered and the shard registers it itself.
enum ClientSocket {
    /// Already registered with the runtime that will poll it.
    Registered(net::TcpStream),
    /// Deregistered, to be re-registered by the shard runtime that receives it.
    Unregistered(std::net::TcpStream),
}

impl ClientSocket {
    /// Registers the socket with the current runtime's I/O driver. Must be called from within the
    /// runtime that will poll it.
    fn register(self) -> io::Result<net::TcpStream> {
        match self {
            ClientSocket::Registered(stream) => Ok(stream),
            ClientSocket::Unregistered(stream) => net::TcpStream::from_std(stream),
        }
    }
}

pub fn init_adapter_tracing(
    rt: &tokio::runtime::Runtime,
    options: &Options,
) -> anyhow::Result<TracingGuard> {
    Ok(rt.block_on(async { options.tracing.init("adapter", options.deployment.as_ref()) })?)
}

impl<H> NoriaAdapter<H>
where
    H: ConnectionHandler + Clone + Send + Sync + 'static,
    H::UpstreamDatabase: Sync,
    <H::UpstreamDatabase as UpstreamDatabase>::StatementMeta: Sync,
{
    pub fn run(&mut self, rt: tokio::runtime::Runtime, mut options: Options) -> anyhow::Result<()> {
        rt.block_on(options.persist_upstream_servers())?;
        info!(?options, "Starting Readyset adapter");

        if options.deployment_mode.is_standalone() {
            init_early_common(&options.server_worker_options.replicator_config)?;
        }

        let deployment_dir = options
            .server_worker_options
            .storage_dir(&options.deployment);
        let upstream_config = options.server_worker_options.replicator_config.clone();
        let upstream_registry = Arc::new(SharedUpstreamRegistry::new(
            upstream_config.upstream_servers()?,
        ));

        if options.cleanup {
            info!(?options, "Cleaning up deployment");
            return rt.block_on(async {
                let upstream_config = UpstreamConfig {
                    replication_catalogs: options.replication_catalogs().await?,
                    ..upstream_config
                };
                self.cleanup(upstream_config, deployment_dir).await
            });
        }
        info!(version = %VERSION_STR_ONELINE);

        if matches!(options.unsupported_set_mode, UnsupportedSetMode::Allow) {
            warn!(
                "Running with --unsupported-set-mode allow can cause certain queries to return \
                 incorrect results"
            )
        }

        let listen_addresses: &[SocketAddr] = if options.address.is_empty() {
            &self.default_addresses
        } else {
            &options.address
        };
        ensure!(
            !listen_addresses.is_empty(),
            "No listen address configured; pass --address or set a default"
        );
        let admin_addresses = options.admin_addresses()?;
        let admin_credentials = (!admin_addresses.is_empty())
            .then(|| options.get_admin_credentials())
            .transpose()?;
        let backlog = options.listen_backlog;
        let effective = effective_backlog(backlog, somaxconn());
        if effective < backlog {
            warn!(
                requested = backlog,
                effective, "Listen backlog is capped by net.core.somaxconn"
            );
        }
        let mut all_listeners = SelectAll::new();
        for &listen_address in listen_addresses {
            let listener = rt
                .block_on(async { bind_listener(listen_address, backlog) })
                .map_err(|e| anyhow!("Failed to bind listener on {listen_address}: {e}"))?;
            all_listeners.push(tag_listener(listener, false));
            info!(%listen_address, backlog = effective, "Listening for new connections");
        }
        // Safe: ensured non-empty above.  Used as the address the query sampler
        // reconnects to the adapter on; for multi-listener setups the first
        // entry is representative.
        let listen_address = listen_addresses[0];

        if let Some(ref ddl_addr) = options.cache_ddl_address {
            info!(%ddl_addr, "Listening for cache ddl connections");
            let cache_ddl_listener = rt.block_on(async { bind_listener(*ddl_addr, backlog) })?;
            all_listeners.push(tag_listener(cache_ddl_listener, false));
        }

        for &admin_address in &admin_addresses {
            let listener = rt
                .block_on(async { bind_listener(admin_address, backlog) })
                .map_err(|e| anyhow!("Failed to bind admin listener on {admin_address}: {e}"))?;
            all_listeners.push(tag_listener(listener, true));
            info!(%admin_address, "Listening for admin connections");
        }

        let auto_increments: Arc<RwLock<HashMap<Relation, AtomicUsize>>> = Arc::default();
        let view_name_cache = SharedCache::new();
        let view_cache = SharedCache::new();
        let connections: Arc<SkipSet<ConnectionInfo>> = Arc::default();
        let write_acks = SharedWriteAcks::default();
        let wait_on = options.wait_on(self.database_type)?;
        let mut health_reporter = AdapterHealthReporter::new();

        let rs_connect = span!(Level::INFO, "Connecting to RS server");
        rs_connect.in_scope(|| info!(%options.authority_address, %options.deployment));

        let authority_type = options.authority.clone();
        let authority_address = options.authority_address();
        let deployment = options.deployment.clone();
        let adapter_authority =
            Arc::new(authority_type.to_authority(&authority_address, &deployment)?);

        // Resolve the allowed-users set now that the Authority exists. The `allowed_users` key is
        // the source of truth: on first start it is seeded from `--allowed-users` plus the
        // upstream URL, and from then on it is authoritative (later `--allowed-users` edits are
        // ignored; user changes go through `ALTER READYSET ... USER`). Unauthenticated mode has no
        // users to manage, so it keeps the (empty) bootstrap set without persisting it.
        let resolved_users = if options.allow_unauthenticated_connections {
            options.get_allowed_users(true)?
        } else {
            let bootstrap = options.get_allowed_users(false)?;
            rt.block_on(
                adapter_authority.load_or_init_allowed_users(self.database_type.into(), bootstrap),
            )?
        };
        let admin_users_map = admin_credentials.as_ref().map(|(user, password)| {
            HashMap::from([(user.clone(), UserCredentials::new(password.clone()))])
        });
        let users_sync = match (self.connection_handler.users_sync(), &admin_users_map) {
            (Some(inner), Some(admin_users_map)) => Some(Arc::new(AdminUsersSync {
                inner,
                admin: admin_users_map.clone(),
            }) as Arc<dyn UsersSync>),
            (users_sync, _) => users_sync,
        };
        let users = Arc::new(AllowedUsers::new(resolved_users, users_sync));
        self.connection_handler.warm_up(&users.read());

        let mut admin_users = None;
        if let Some(admin_users_map) = admin_users_map {
            self.connection_handler.warm_up(&admin_users_map);
            admin_users = Some(Arc::new(AllowedUsers::new(admin_users_map, None)));
        }

        let adapter_rewrite_params = AdapterRewriteParams {
            dialect: self.database_type.into(),
            server_supports_topk: options.server_worker_options.feature_topk,
            server_supports_pagination: options.server_worker_options.feature_topk
                && options.server_worker_options.feature_pagination,
            server_supports_mixed_comparisons: options
                .server_worker_options
                .feature_mixed_comparisons,
            autoparameterize: true,
            features: Default::default(),
        };

        let migration_request_timeout = if options.migration_request_timeout_ms > 0 {
            Some(Duration::from_millis(options.migration_request_timeout_ms))
        } else {
            None
        };
        let controller_request_timeout = if options.controller_request_timeout_ms > 0 {
            Some(Duration::from_millis(options.controller_request_timeout_ms))
        } else {
            None
        };
        let rh = rt.block_on(async {
            Ok::<ReadySetHandle, ReadySetError>(
                ReadySetHandle::with_timeouts(
                    adapter_authority.clone(),
                    controller_request_timeout,
                    migration_request_timeout,
                )
                .instrument(rs_connect.clone())
                .await,
            )
        })?;

        rs_connect.in_scope(|| info!("ReadysetHandle created"));

        let status_reporter = ReadySetStatusReporter::new(
            upstream_config.clone(),
            Some(Arc::clone(&upstream_registry)),
            Some(rh.clone()),
            connections.clone(),
            adapter_authority.clone(),
            options.server_worker_options.enabled_features(),
            &deployment_dir,
        );
        let shutdown_request = Arc::new(Notify::new());
        let ctrlc = tokio::signal::ctrl_c();
        let mut startup_sigterm = {
            let _guard = rt.enter();
            signal(SignalKind::terminate()).unwrap()
        };
        let mut sigterm = {
            let _guard = rt.enter();
            signal(SignalKind::terminate()).unwrap()
        };
        let mut listener = Box::pin(futures_util::stream::select(
            all_listeners,
            futures_util::stream::select(
                ctrlc
                    .map(|r| {
                        r?;
                        Err(io::Error::new(io::ErrorKind::Interrupted, "got ctrl-c"))
                    })
                    .into_stream(),
                futures_util::stream::select(
                    sigterm
                        .recv()
                        .map(futures_util::stream::iter)
                        .into_stream()
                        .flatten()
                        .map(|_| Err(io::Error::new(io::ErrorKind::Interrupted, "got SIGTERM"))),
                    futures_util::stream::once({
                        let shutdown_request = Arc::clone(&shutdown_request);
                        async move { shutdown_request.notified().await }
                    })
                    .map(|_| {
                        Err(io::Error::new(
                            io::ErrorKind::Interrupted,
                            "got ALTER READYSET SHUTDOWN",
                        ))
                    }),
                ),
            ),
        ));
        rs_connect.in_scope(|| info!("Now capturing ctrl-c and SIGTERM events"));

        let (shutdown_tx, shutdown_rx) = shutdown::channel();

        let migration_style = options.query_caching;
        rs_connect.in_scope(|| info!(?migration_style));

        let query_status_cache: &'static _ = Box::leak(Box::new(
            QueryStatusCache::with_capacity(options.query_status_capacity)
                .style(migration_style)
                .set_placeholder_inlining(options.feature_placeholder_inlining),
        ));

        rs_connect.in_scope(|| info!("Spawning schema catalog synchronizer task"));
        let parsing_preset = options
            .server_worker_options
            .parsing_preset
            .unwrap_or_else(ParsingPreset::for_prod);
        let url_database: Option<SqlIdentifier> = upstream_config
            .preferred_upstream_url()
            .and_then(|url| url.connection_db_name())
            .map(Into::into);
        let (schema_catalog_synchronizer, schema_catalog) =
            SchemaCatalogSynchronizer::new(rh.clone());
        let schema_catalog_synchronizer =
            schema_catalog_synchronizer.with_change_handler(Arc::new(
                QscSchemaChangeAdapter::new(query_status_cache).recovering_inline_literal_caches(
                    InlineLiteralRecovery {
                        schema_catalog: schema_catalog.clone(),
                        parsing_preset,
                        rewrite_params: adapter_rewrite_params,
                        url_database: url_database.clone(),
                    },
                ),
            ));
        rt.handle()
            .spawn(schema_catalog_synchronizer.run(shutdown_rx.clone()));

        if options.noria_metrics {
            warn!("--noria-metrics is deprecated and has no effect. It will be removed in a future release.");
        }

        if options.prometheus_metrics {
            let _guard = rt.enter();
            let database_label = match self.database_type {
                DatabaseType::MySQL => "mysql",
                DatabaseType::PostgreSQL => "psql",
            };
            init_global_recorder(&[
                ("upstream_db_type", database_label),
                ("deployment", &options.deployment),
            ]);
            rs_connect.in_scope(|| info!("PrometheusHandle created"));
        }

        gauge!(
            metric::READYSET_ADAPTER_VERSION,
            &[
                ("release_version", READYSET_VERSION.release_version),
                ("commit_id", READYSET_VERSION.commit_id),
                ("platform", READYSET_VERSION.platform),
                ("rustc_version", READYSET_VERSION.rustc_version),
                ("profile", READYSET_VERSION.profile),
                ("opt_level", READYSET_VERSION.opt_level),
            ]
        )
        .set(1.0);
        counter!(metric::READYSET_ADAPTER_STARTUPS).increment(1);
        let adapter_start_time = SystemTime::now();

        let host = collect_host_info(&deployment_dir);
        gauge!(metric::HOST_CPUS).set(host.cpus as f64);
        gauge!(metric::HOST_MEMORY_BYTES).set(host.memory_bytes as f64);
        gauge!(metric::HOST_DISK_BYTES).set(host.disk_bytes as f64);
        gauge!(metric::HOST_NUMA_NODES).set(host.numa_nodes as f64);
        gauge!(
            metric::HOST_INFO,
            "arch" => host.arch,
            "os" => host.os,
            "kernel" => host.kernel,
            "container" => host.container.to_string(),
        )
        .set(1.0);

        // if we're running in standalone mode, server will already
        // spawn it's own allocator metrics reporter.
        if options.prometheus_metrics && !options.deployment_mode.is_standalone() {
            let alloc_shutdown = shutdown_rx.clone();
            rt.handle().spawn(report_allocator_metrics(alloc_shutdown));
        }

        let telemetry_sender = rt.block_on(async {
            let proxied_queries_reporter =
                Arc::new(ProxiedQueriesReporter::new(query_status_cache));
            TelemetryInitializer::init(
                options.disable_telemetry,
                std::env::var("RS_API_KEY").ok(),
                vec![proxied_queries_reporter],
                options.deployment.clone(),
            )
            .await
        });

        let _ = telemetry_sender
            .send_event_with_payload(
                TelemetryEvent::AdapterStart,
                TelemetryBuilder::new()
                    .adapter_version(option_env!("CARGO_PKG_VERSION").unwrap_or_default())
                    .db_backend(format!("{:?}", self.database_type).to_lowercase())
                    .build(),
            )
            .map_err(|error| warn!(%error, "Failed to initialize telemetry sender"));

        let migration_mode = match migration_style {
            MigrationStyle::Async | MigrationStyle::Explicit => MigrationMode::OutOfBand,
            MigrationStyle::InRequestPath => MigrationMode::InRequestPath,
        };

        rs_connect.in_scope(|| info!(?migration_mode));

        // Spawn a task for handling this adapter's HTTP request server.
        // This step is done as the last thing before accepting connections because it is used as
        // the health check for the service.
        rs_connect.in_scope(|| info!("Spawning HTTP request server task"));
        let (tx, rx) = if options.wait_for_failpoint {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            (Some(Arc::new(tx)), Some(rx))
        } else {
            (None, None)
        };
        let http_server = NoriaAdapterHttpRouter {
            listen_addr: options.metrics_address,
            health_reporter: health_reporter.clone(),
            failpoint_channel: tx,
            metrics: Default::default(),
            status_reporter: status_reporter.clone(),
        };

        let router_shutdown_rx = shutdown_rx.clone();
        let metrics_addr = options.metrics_address;
        let fut = async move {
            let http_listener = http_server.create_listener().await.map_err(|e| {
                anyhow!("Failed to bind metrics HTTP listener on {metrics_addr}: {e}")
            })?;
            NoriaAdapterHttpRouter::route_requests(http_server, http_listener, router_shutdown_rx)
                .await
        };

        rt.handle().spawn(fut);

        // If we previously setup a failpoint channel because wait_for_failpoint was enabled,
        // then we should wait to hear from the http router that a failpoint request was
        // handled.
        if let Some(mut rx) = rx {
            let fut = async move {
                let _ = rx.recv().await;
            };
            rt.block_on(fut);
        }

        // Load system properties in retry loop before continuing with startup, bailing on SIGTERM.
        let Some(sys_props) = rt.block_on(async {
            tokio::select! {
                props = load_system_props::<H::UpstreamDatabase>(
                    upstream_config.clone(),
                    Arc::clone(&upstream_registry),
                ) => Some(props),
                _ = startup_sigterm.recv() => None,
            }
        }) else {
            info!("Received SIGTERM while waiting for upstream system properties");
            return Ok(());
        };
        init_system_props(&sys_props);
        self.expr_dialect = self.expr_dialect.with_version(&sys_props.db_version);

        if let MigrationMode::OutOfBand = migration_mode {
            set_failpoint!(failpoints::ADAPTER_OUT_OF_BAND);
            let rh = rh.clone();
            let auto_increments = auto_increments.clone();
            let view_name_cache = view_name_cache.clone();
            let view_cache = view_cache.clone();
            let shutdown_rx = shutdown_rx.clone();
            let loop_interval = options.migration_task_interval;
            let max_retry = options.max_processing_minutes;
            let dry_run = matches!(migration_style, MigrationStyle::Explicit);
            let expr_dialect = self.expr_dialect;
            let parse_dialect = self.parse_dialect;
            let schema_catalog = schema_catalog.clone();
            rs_connect.in_scope(|| info!("Spawning migration handler task"));
            let fut = async move {
                let connection = span!(Level::INFO, "migration task upstream database connection");

                let noria =
                    NoriaConnector::new(
                        rh.clone(),
                        auto_increments,
                        view_name_cache.new_local(),
                        view_cache.new_local(),
                        expr_dialect,
                        parse_dialect,
                        system_props().search_path.clone(),
                        adapter_rewrite_params,
                    )
                    .instrument(connection.in_scope(|| {
                        span!(Level::DEBUG, "Building migration task noria connector")
                    }))
                    .await;

                let controller_handle = dry_run.then(|| rh.clone());
                let mut migration_handler = MigrationHandler::new(
                    noria,
                    controller_handle,
                    expr_dialect,
                    query_status_cache,
                    schema_catalog,
                    std::time::Duration::from_millis(loop_interval),
                    std::time::Duration::from_secs(max_retry * 60),
                    shutdown_rx.clone(),
                );

                migration_handler.run().await.map_err(move |e| {
                    error!(error = %e, "Migration Handler failed, aborting the process due to service entering a degraded state");
                    process::abort()
                })
            };

            rt.handle().spawn(abort_on_panic(fut));
        }

        // Gate query log code path on the log flag existing.
        let qlog_sender = if options.query_log_mode.is_enabled() {
            rs_connect.in_scope(|| info!("Query logs are enabled. Spawning query logger"));
            let (qlog_sender, qlog_receiver) = readyset_query_logger::channel();

            // Deliberately built without io/time drivers: the logger only awaits channels
            // and locks, so none are needed, and a driverless runtime parks on a condvar,
            // making the per-event wakeup from log_query a cheap futex wake.
            let runtime = tokio::runtime::Builder::new_current_thread()
                .max_blocking_threads(1)
                .build()
                .unwrap();

            let shutdown_rx = shutdown_rx.clone();
            // Spawn the actual thread to run the logger
            let query_log_mode = options.query_log_mode;
            let rewrite_params = adapter_rewrite_params;
            let dialect = self.parse_dialect;
            let schema_catalog_handle = schema_catalog.clone();
            let url_database = url_database.clone();
            std::thread::Builder::new()
                .name("Query logger".to_string())
                .stack_size(2 * 1024 * 1024) // Use the same value tokio is using
                .spawn_wrapper(move || {
                    let mut logger = QueryLogger::new(
                        query_log_mode,
                        rewrite_params,
                        dialect,
                        system_props().search_path.clone(),
                        schema_catalog_handle,
                        url_database,
                    );
                    runtime.block_on(logger.run(qlog_receiver, shutdown_rx));
                    runtime.shutdown_background();
                })?;

            Some(qlog_sender)
        } else {
            rs_connect.in_scope(|| info!("Query logs are disabled"));
            None
        };

        if matches!(migration_style, MigrationStyle::Explicit) {
            rs_connect.in_scope(|| info!("Spawning explicit migrations task"));
            let rh = rh.clone();
            let loop_interval = options.views_polling_interval;
            let expr_dialect = self.expr_dialect;
            let shutdown_rx = shutdown_rx.clone();
            let view_name_cache = view_name_cache.clone();
            let fut = async move {
                let mut views_synchronizer = ViewsSynchronizer::new(
                    rh,
                    query_status_cache,
                    std::time::Duration::from_secs(loop_interval),
                    expr_dialect,
                    view_name_cache.new_local(),
                );
                views_synchronizer.run(shutdown_rx).await
            };
            rt.handle().spawn(abort_on_panic(fut));
        }

        // Create a set of readers on this adapter. This will allow servicing queries directly
        // from readers on the adapter rather than across a network hop.
        let readers: Readers = Arc::new(Mutex::new(Default::default()));

        let memory_limit = options.server_worker_options.effective_memory_limit();
        options.server_worker_options.memory_limit = Some(memory_limit);

        // Built from the CLI flags before `server_worker_options` is moved into
        // the server builder below.
        let shallow_cache_eligibility = options.shallow_cache_eligibility();

        // Extract upstream-db-url credentials for the MCP loopback connection
        // before `server_worker_options` is moved into the server builder.
        // These are guaranteed to be in the adapter's `allowed_users` (they're
        // merged in by `build_allowed_users`) and valid on upstream.
        //
        // When `--enable-mcp` is set we require the credentials to be present;
        // silently starting without the MCP endpoint would hide a
        // configuration error from the operator.
        let mcp_sql_creds: Option<(String, String)> = if options.enable_mcp {
            let parsed = options
                .server_worker_options
                .replicator_config
                .preferred_upstream_url()
                .and_then(|url| match (url.user(), url.password()) {
                    (Some(u), Some(p)) => Some((u.to_string(), p.to_string())),
                    _ => None,
                });
            if parsed.is_none() {
                error!(
                    "--enable-mcp requires --upstream-db-url to include a \
                     username and password; the MCP endpoint authenticates \
                     its loopback SQL connection with them"
                );
                process::exit(1);
            }
            parsed
        } else {
            None
        };

        let upquery_timeout =
            Duration::from_millis(options.server_worker_options.upquery_timeout_ms);

        // Run a readyset-server instance within this adapter.
        let internal_server_handle = if options.deployment_mode.is_standalone() {
            let authority = options.authority.clone();
            let deployment = options.deployment.clone();

            let mut builder = match readyset_server::Builder::from_worker_options(
                options.server_worker_options,
                &options.deployment,
                deployment_dir.clone(),
            ) {
                Ok(builder) => builder,
                Err(error) => {
                    error!(%error, "Failed to initialize server");
                    process::exit(1);
                }
            };
            let persistence = builder.get_persistence();
            dataflow_state::clean_working_dir(persistence)?;

            let r = readers.clone();

            builder.set_replicator_statement_logging(options.tracing.statement_logging);
            builder.set_dialect(self.expr_dialect);

            builder.set_telemetry_sender(telemetry_sender.clone());

            if let Some(addr) = options.controller_address {
                builder.set_listen_addr(addr.ip());
                // Use external_address IP if set, otherwise use controller_address IP
                let external_ip = options.external_address.unwrap_or(addr.ip());
                builder.set_external_addr(SocketAddr::new(external_ip, addr.port()));
            } else if let Some(external_addr) = options.external_address {
                builder.set_external_addr(SocketAddr::new(external_addr, 0));
            }

            let server_handle = rt.block_on(async move {
                let authority = Arc::new(authority.to_authority(&authority_address, &deployment)?);

                builder
                    .start_with_readers(
                        authority,
                        r,
                        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 4000),
                    )
                    .await
            })?;

            Some(server_handle)
        } else {
            None
        };

        health_reporter.set_state(AdapterState::Healthy);

        rs_connect
            .in_scope(|| info!(supported = %adapter_rewrite_params.server_supports_pagination));

        let expr_dialect = self.expr_dialect;
        let parse_dialect = self.parse_dialect;

        let (sampler, global_sampler_tx) = rt.block_on(readyset_adapter::sampler::sampler_builder(
            readyset_adapter::sampler::SamplerConfig {
                sample_rate: options.sampler_sample_rate,
                queue_capacity: options.sampler_queue_capacity,
                upstream_timeout: Duration::from_millis(options.sampler_query_timeout_ms),
                max_retry_attempts: options.sampler_max_retries,
                retry_delay: Duration::from_millis(options.sampler_retry_delay_ms),
                max_qps: options.sampler_max_queries_per_second,
            },
            upstream_config.clone(),
            Arc::clone(&upstream_registry),
            shutdown_rx.clone(),
            listen_address,
        ));

        if let Some(mut sampler) = sampler {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(1)
                .build()
                .unwrap();
            std::thread::Builder::new()
                .name("Query Sampler".to_string())
                .stack_size(2 * 1024 * 1024) // Use the same value tokio is using
                .spawn_wrapper(move || {
                    runtime.block_on(sampler.run_sampler());
                    runtime.shutdown_background();
                })?;
        }
        let shallow_max_capacity = shallow_max_capacity(
            memory_limit,
            options.shallow_memory_percent,
            options.cache_mode,
        );
        info!("Total Shallow memory: {:?}", shallow_max_capacity);
        let shallow_max_entry_bytes =
            (options.shallow_max_entry_bytes > 0).then_some(options.shallow_max_entry_bytes);
        let mut shallow =
            CacheManager::<_, <H::UpstreamDatabase as UpstreamDatabase>::CacheEntry>::new(
                shallow_max_capacity,
                shallow_max_entry_bytes,
            );
        shallow
            .set_adaptive_max_extra_load_percent(options.shallow_adaptive_max_extra_load_percent);
        let shallow = Arc::new(shallow);
        rt.handle()
            .spawn(Arc::clone(&shallow).report_metrics(shutdown_rx.clone()));

        let upstream_config = Arc::new(RwLock::new(upstream_config));

        // Load the RLS catalog of a Postgres upstream. Non-Postgres upstreams yield `None` and
        // run RLS-disabled (every shallow cache stays plain).
        let rls_catalogs = {
            let config = rt.block_on(upstream_config.read());
            let upstream_url = config
                .preferred_upstream_server()
                .map(|server| server.raw_url().0.clone());
            let rls_config = readyset_rls::RlsConfig::default()
                .with_poll_interval(Duration::from_secs(options.rls_poll_interval_secs));
            if !options.enabled_rls {
                // Explicit operator opt-out: skip the catalog bootstrap
                // entirely and run RLS-disabled. Loud because it is unsafe
                // if any table has or gains RLS.
                warn!(
                    "RLS support disabled via --enable-rls=false; every shallow cache will \
                     be Plain. This is unsafe if any table has or gains RLS -- cached reads \
                     would then serve one tenant's rows to another."
                );
                None
            } else {
                upstream_url.as_deref().and_then(|url| {
                    let verification = match rt.block_on(ServerCertVerification::from(&config)) {
                        Ok(verification) => verification,
                        Err(e) => {
                            error!(
                                error = %e,
                                "Failed to load the upstream TLS settings for the RLS \
                                 bootstrap; refusing to start. Check --ssl-root-cert."
                            );
                            process::exit(1);
                        }
                    };
                    match rt.block_on(RlsCatalog::load(
                        url,
                        None,
                        verification,
                        rls_config,
                        shallow.clone(),
                        query_status_cache,
                    )) {
                        Ok(catalog) => catalog.map(|catalog| {
                            Arc::new(RlsCatalogs::new(
                                catalog,
                                Arc::clone(&upstream_config),
                                rls_config,
                            ))
                        }),
                        Err(e) => {
                            // A bootstrap error means a Postgres upstream whose RLS
                            // catalog could not be loaded -- unreachable upstream, TLS
                            // failure, or the connection role lacking SELECT on the
                            // pg_catalog relations the snapshot reads. Continuing
                            // RLS-disabled would cache RLS-protected tables as Plain
                            // and serve one tenant's rows to another, with no later
                            // correction (the poller never started). Fail closed:
                            // refuse to start rather than serve a silent cross-tenant
                            // leak. Non-Postgres upstreams return Ok(None) and never
                            // reach this arm.
                            error!(
                                error = %e,
                                "RLS bootstrap failed for a Postgres upstream; refusing to \
                                 start to avoid caching RLS-protected tables without \
                                 per-tenant partitioning. Ensure the upstream is reachable \
                                 and the connection role can SELECT the pg_catalog relations \
                                 named in the error (and call pg_get_expr)."
                            );
                            process::exit(1);
                        }
                    }
                })
            }
        };

        if let Ok(shallow_ddl_requests) =
            rt.block_on(adapter_authority.shallow_cache_ddl_requests())
        {
            info!("Recreating {} shallow caches", shallow_ddl_requests.len());
            if let Err(e) = rt.block_on(readyset_adapter::recreate_shallow_caches(
                shallow.clone(),
                query_status_cache,
                shallow_ddl_requests,
                parsing_preset,
                adapter_rewrite_params,
                options.default_ttl_ms,
                options.default_coalesce_ms,
                options.cache_mode,
                rls_catalogs.clone(),
            )) {
                error!("Failed to recreate shallow caches: {}", e);
            }
        }
        // A cache that keeps its author's literals inline takes a form no read produces, so it
        // is registered here from the same persisted DDL the controller replays, using the current
        // upstream version.
        if let Ok(cache_ddl_requests) = rt.block_on(adapter_authority.cache_ddl_requests()) {
            let dialect = self.expr_dialect;
            let cache_ddl_requests = cache_ddl_requests
                .into_iter()
                .map(|req| CacheDDLRequest { dialect, ..req })
                .collect();
            if let Err(e) = rt.block_on(readyset_adapter::recreate_inline_literal_caches(
                query_status_cache,
                schema_catalog.clone(),
                cache_ddl_requests,
                parsing_preset,
                adapter_rewrite_params,
                url_database,
            )) {
                error!("Failed to recover inline-literal caches: {}", e);
            }
        }
        // Seed the three shallow-cache allowlists (function, variable, schema)
        // from the authority so any `ALTER READYSET ... SHALLOW CACHE ALLOWED
        // ...` persisted by an earlier run survives this restart. The handles are
        // shared (cloned) into every connection's backend below.
        let seed_allowlist = |kind: ShallowCacheAllowlistKind| {
            ShallowCacheAllowlist::new(
                rt.block_on(adapter_authority.shallow_cache_allowlist(kind))
                    .unwrap_or_else(|e| {
                        warn!(
                            "Failed to load shallow-cache {} allowlist from authority: {e}",
                            kind.singular_keyword()
                        );
                        Vec::new()
                    }),
            )
        };
        let shallow_cache_allowlists = ShallowCacheAllowlists {
            functions: seed_allowlist(ShallowCacheAllowlistKind::Function),
            variables: seed_allowlist(ShallowCacheAllowlistKind::Variable),
            schemas: seed_allowlist(ShallowCacheAllowlistKind::Schema),
        };
        let shallow_refresh_pool = ShallowRefreshPool::<H::UpstreamDatabase>::new(
            rt.handle(),
            Arc::clone(&upstream_config),
            Arc::clone(&upstream_registry),
            options.shallow_refresh_workers,
        );

        if options.upstream_health_interval_secs > 0 {
            rt.spawn(
                UpstreamHealthMonitor::new(
                    Arc::clone(&upstream_config),
                    Arc::clone(&upstream_registry),
                    Duration::from_secs(options.upstream_health_interval_secs),
                    shutdown_rx.clone(),
                    H::Handler::session_defaults_query(),
                )
                .run(),
            );
        }

        // The cache ACL applies only with authentication on: without user identities the
        // enforcement seams are inert and no worker runs.
        let cache_acl = if options.allow_unauthenticated_connections {
            AclHandle::disabled()
        } else {
            let matrix = Arc::new(AclMatrix::default());
            let (lifecycle_tx, lifecycle_rx) = tokio::sync::mpsc::unbounded_channel();
            let (demand_tx, demand_rx) = tokio::sync::mpsc::channel(ACL_QUEUE_CAPACITY);
            rt.handle().spawn(
                AclWorker::<H::UpstreamDatabase>::new(
                    Arc::clone(&matrix),
                    lifecycle_rx,
                    demand_rx,
                    users.clone(),
                    Arc::clone(&upstream_config),
                    Arc::clone(&shallow),
                    Duration::from_secs(options.cache_acl_refresh_interval_secs),
                )
                .run(),
            );
            AclHandle::new(matrix, lifecycle_tx, demand_tx)
        };

        let controller = rh.clone();
        let readyset_schema = ReadysetSchema::init(
            &options.readyset_schema,
            self.parse_dialect,
            &shallow,
            controller,
            query_status_cache,
            users.clone(),
            Arc::new(AclCacheGrants {
                acl: cache_acl.clone(),
                users: users.clone(),
                shallow: Arc::clone(&shallow) as _,
            }),
            Arc::new(readyset_adapter::AdapterUpstreamServers {
                config: Arc::clone(&upstream_config),
                registry: Arc::clone(&upstream_registry),
            }),
        )?;

        // MCP tool calls dispatch via a loopback SQL connection to the
        // adapter's own SQL listener — so they reuse the full per-client
        // Backend pipeline (parsing, rewriting, upstream fallback) instead
        // of a parallel Backend. The loopback connection authenticates as
        // the upstream-db-url user (guaranteed to be in allowed_users and
        // valid on upstream); the bearer token gates HTTP access and tool
        // scope. All bearers share this single upstream identity.
        let _mcp_handle: Option<tokio::task::JoinHandle<()>> =
            if let (true, Some((mcp_user, mcp_password))) = (options.enable_mcp, mcp_sql_creds) {
                let mcp_authority = adapter_authority.clone();
                let mcp_http_addr = options.mcp_address;
                // Resolve a loopback target reachable by one of the bound
                // listeners. Prefer a literal loopback address (127.0.0.1 or
                // ::1) if the adapter already binds one; otherwise derive a
                // family-matched loopback from the first bound address
                // (0.0.0.0 -> 127.0.0.1, :: -> ::1) so we still reach the
                // listener on v6-only systems and on macOS where [::] does
                // not accept v4-mapped clients.
                let (mcp_sql_host, mcp_sql_port) = listen_addresses
                    .iter()
                    .find(|a| a.ip().is_loopback())
                    .map(|a| (a.ip().to_string(), a.port()))
                    .unwrap_or_else(|| {
                        let a = listen_addresses[0];
                        let host = match a.ip() {
                            IpAddr::V4(ip) if ip.is_unspecified() => "127.0.0.1".to_string(),
                            IpAddr::V6(ip) if ip.is_unspecified() => "::1".to_string(),
                            other => other.to_string(),
                        };
                        (host, a.port())
                    });
                let mcp_dialect = self.parse_dialect;
                // If the adapter's SQL listener requires TLS, the loopback
                // connection from MCP must negotiate TLS too. Verification is
                // skipped because the adapter's cert is unlikely to be valid
                // for 127.0.0.1 / ::1, and there is no MITM threat on a
                // connection from the same process to itself.
                let mcp_require_tls = matches!(options.tls_mode, TlsMode::Required);
                let mut mcp_shutdown = shutdown_rx.clone();

                Some(rt.handle().spawn(async move {
                    let db_type = match mcp_dialect {
                        readyset_sql::Dialect::MySQL => readyset_mcp::connection::DbType::Mysql,
                        readyset_sql::Dialect::PostgreSQL => {
                            readyset_mcp::connection::DbType::Postgres
                        }
                    };
                    let (mcp_tls_mode, mcp_tls_disable_verification) = if mcp_require_tls {
                        (readyset_mcp::connection::TlsMode::Require, true)
                    } else {
                        (readyset_mcp::connection::TlsMode::Disable, false)
                    };
                    let config = readyset_mcp::connection::ConnectionConfig {
                        host: mcp_sql_host,
                        port: mcp_sql_port,
                        user: mcp_user,
                        password: mcp_password,
                        database: None,
                        db_type,
                        tls_mode: mcp_tls_mode,
                        tls_root_cert: None,
                        tls_disable_verification: mcp_tls_disable_verification,
                    };

                    let conn =
                        match readyset_mcp::connection::ReadysetConnection::new(&config).await {
                            Ok(c) => c,
                            Err(e) => {
                                tracing::error!(
                                    error = %e,
                                    "failed to open loopback SQL connection for MCP"
                                );
                                return;
                            }
                        };
                    let mcp_server = readyset_mcp::server::ReadysetMcpServer::new(conn);

                    let cancel = tokio_util::sync::CancellationToken::new();
                    let cancel_for_shutdown = cancel.clone();
                    tokio::spawn(async move {
                        mcp_shutdown.recv().await;
                        cancel_for_shutdown.cancel();
                    });

                    let mcp_config = readyset_adapter::mcp_http::McpHttpConfig {
                        listen_addr: mcp_http_addr,
                    };

                    if let Err(e) = readyset_adapter::mcp_http::serve(
                        mcp_authority,
                        mcp_server,
                        mcp_config,
                        cancel,
                    )
                    .await
                    {
                        tracing::error!(error = %e, "MCP HTTP server exited with error");
                    }
                }))
            } else {
                None
            };

        // Runtimes that client connections are spread across, so that readiness discovery is not
        // serialized through a single I/O driver. Empty unless `--runtime-shards` is set.
        let shard_runtimes =
            init_connection_shard_runtimes(options.runtime_shards, options.shard_worker_threads)?;
        if let Some(first) = shard_runtimes.first() {
            rs_connect.in_scope(|| {
                info!(
                    shards = shard_runtimes.len(),
                    worker_threads_per_shard = first.metrics().num_workers(),
                    "Spreading client connections across dedicated runtimes"
                )
            });
        }
        let connection_shards = ConnectionShards::new(&shard_runtimes);

        while let Some(Ok((is_admin, s))) = rt.block_on(listener.next()) {
            let client_addr = s.peer_addr()?;
            let connection = debug_span!("connection", addr = %client_addr);
            connection.in_scope(|| debug!("Accepted new connection"));
            s.set_nodelay(true)?;

            // These connections are long-lived, so placement tracks live connection count: a
            // shard that draws more than its share stays skewed for the life of the process.
            let shard_claim = connection_shards.claim();
            let connection_handle = match &shard_claim {
                None => rt.handle().clone(),
                Some(claim) => claim.handle().clone(),
            };

            // bunch of stuff to move into the async block below
            let rh = rh.clone();
            let adapter_authority = adapter_authority.clone();
            let auto_increments = auto_increments.clone();
            let view_name_cache = view_name_cache.clone();
            let view_cache = view_cache.clone();
            let mut connection_handler = self.connection_handler.clone();
            let shallow = shallow.clone();
            let shallow_cache_allowlists = shallow_cache_allowlists.clone();
            let rls_catalogs = rls_catalogs.clone();
            let shallow_refresh_pool = shallow_refresh_pool.clone();
            let cache_acl = cache_acl.clone();
            let local_addr = s.local_addr()?;
            // Last use of the registered stream: hand the socket to its shard unregistered so the
            // shard's own I/O driver takes over readiness for it. See [`ClientSocket`].
            let s = match &shard_claim {
                None => ClientSocket::Registered(s),
                Some(_) => ClientSocket::Unregistered(s.into_std()?),
            };
            // Unset cache_ddl_address allows cache ddl everywhere; admin sessions always allow it.
            let allow_cache_ddl = is_admin
                || options
                    .cache_ddl_address
                    .as_ref()
                    .map(|cache_ddl_addr| local_addr == *cache_ddl_addr)
                    .unwrap_or(true);
            let users = if is_admin {
                admin_users
                    .clone()
                    .expect("admin listener accepted a connection without admin credentials")
            } else {
                users.clone()
            };
            let backend_builder = BackendBuilder::new()
                .client_addr(client_addr)
                .slowlog(options.log_slow)
                .statement_logging(options.tracing.statement_logging)
                .users(users)
                .cache_acl(cache_acl.clone())
                .allow_cache_ddl(allow_cache_ddl)
                .admin(is_admin)
                .require_authentication(is_admin || !options.allow_unauthenticated_connections)
                .storage_dir(Some(deployment_dir.clone()))
                .shutdown_request(Some(Arc::clone(&shutdown_request)))
                .dialect(self.parse_dialect)
                .parsing_preset(parsing_preset)
                .query_log_sender(qlog_sender.clone())
                .query_log_mode(Some(options.query_log_mode))
                .unsupported_set_mode(options.unsupported_set_mode)
                .migration_mode(migration_mode)
                .cache_mode(options.cache_mode)
                .default_ttl_ms(options.default_ttl_ms)
                .default_coalesce_ms(options.default_coalesce_ms)
                .opportunistic_ryw_ms(options.opportunistic_ryw_ms)
                .wait_on(wait_on)
                .write_acks(write_acks.clone())
                .query_max_failure_seconds(options.query_max_failure_seconds)
                .telemetry_sender(telemetry_sender.clone())
                .fallback_recovery_seconds(options.fallback_recovery_seconds)
                .set_placeholder_inlining(options.feature_placeholder_inlining)
                .connections(connections.clone())
                .sampler_tx(global_sampler_tx.clone())
                .upstream_config(Some(Arc::clone(&upstream_config)))
                .upstream_registry(Some(Arc::clone(&upstream_registry)))
                .readyset_schema(Arc::clone(&readyset_schema))
                .shallow_cache_eligibility(shallow_cache_eligibility)
                .shallow_cache_allowlists(shallow_cache_allowlists);

            // Initialize the reader layer for the adapter.
            let r = options.deployment_mode.is_standalone().then(|| {
                let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<(
                    BlockingRead,
                    tokio::sync::oneshot::Sender<Reply>,
                )>();
                connection_handle.spawn(retry_misses(rx));
                ReadRequestHandler::new(readers.clone(), tx, upquery_timeout)
            });

            let status_reporter_clone = status_reporter.clone();
            let schema_catalog_clone = schema_catalog.clone();
            let fut = async move {
                // Held for as long as the connection runs, so the shard's count falls however
                // this ends.
                let _shard_claim = shard_claim;

                // Runs on the runtime that will poll this connection, which is what makes the
                // socket register with *that* runtime's I/O driver.
                let s = match s.register() {
                    Ok(s) => s,
                    Err(error) => {
                        error!(
                            %error,
                            addr = %client_addr,
                            "Failed to register client socket with its runtime"
                        );
                        return;
                    }
                };

                let sys_props = system_props();
                let noria = NoriaConnector::new_with_local_reads(
                    rh.clone(),
                    auto_increments,
                    view_name_cache.new_local(),
                    view_cache.new_local(),
                    r,
                    expr_dialect,
                    parse_dialect,
                    sys_props.search_path.clone(),
                    adapter_rewrite_params,
                )
                .instrument(debug_span!("Building noria connector"))
                .await;

                let mut builder = backend_builder.clone();
                if !sys_props.db_version.is_empty() {
                    builder = builder.db_version(sys_props.db_version.clone());
                }
                let backend = builder
                    .build(
                        noria,
                        adapter_authority.clone(),
                        query_status_cache,
                        schema_catalog_clone,
                        status_reporter_clone,
                        adapter_start_time,
                        shallow,
                        rls_catalogs,
                        Some(shallow_refresh_pool),
                    )
                    .await;
                connection_handler.process_connection(s, backend).await;

                debug!("disconnected");
            }
            .instrument(connection);

            connection_handle.spawn(fut);
        }

        let rs_shutdown = span!(Level::INFO, "RS server Shutting down");
        health_reporter.set_state(AdapterState::ShuttingDown);

        // Signal the RLS catalog poller to stop before we tear down the runtime.
        // Sending `true` lets its current tick drain any in-flight upstream query
        // and return cleanly, rather than being aborted mid-request.
        if let Some(rls_catalogs) = &rls_catalogs {
            rls_catalogs.shutdown();
        }

        // We need to drop the last remaining `ShutdownReceiver` before sending the shutdown
        // signal. If we didn't, `ShutdownSender::shutdown` would hang forever, since it
        // specifically waits for every associated `ShutdownReceiver` to be dropped.
        drop(shutdown_rx);

        // Shut down all of our background tasks
        rs_shutdown.in_scope(|| {
            info!("Waiting up to 20 seconds for all background tasks to shut down");
        });
        rt.block_on(shutdown_tx.shutdown_timeout(Duration::from_secs(20)));

        if let Some((_, server_shutdown_tx)) = internal_server_handle {
            rs_shutdown.in_scope(|| info!("Shutting down embedded server task"));
            rt.block_on(server_shutdown_tx.shutdown_timeout(Duration::from_secs(20)));

            // Send server shutdown telemetry event
            let _ = telemetry_sender.send_event(TelemetryEvent::ServerStop);
        }

        // Send adapter shutdown telemetry event
        let _ = telemetry_sender.send_event(TelemetryEvent::AdapterStop);
        rs_shutdown.in_scope(|| {
            info!("Waiting up to 5s for telemetry reporter to drain in-flight metrics")
        });
        rt.block_on(async move {
            match telemetry_sender
                .shutdown(std::time::Duration::from_secs(5))
                .await
            {
                Ok(_) => info!("TelemetrySender shutdown gracefully"),
                Err(e) => info!(error=%e, "TelemetrySender did not shut down gracefully"),
            }
        });

        // Client connection tasks live on the shard runtimes when sharding is enabled, so they need
        // draining too. This sits here, on the main thread, because `shutdown_timeout` panics if
        // called from within a runtime.
        //
        // The shards drain concurrently, on a thread each: shutdown then costs one timeout rather
        // than one per shard, and no shard outlives another still holding RPC workers they share.
        if !shard_runtimes.is_empty() {
            rs_shutdown.in_scope(|| {
                info!(
                    shards = shard_runtimes.len(),
                    "Waiting up to 5s for connection runtimes to shut down"
                )
            });
            let drains: Vec<_> = shard_runtimes
                .into_iter()
                .map(|shard| {
                    std::thread::spawn(move || shard.shutdown_timeout(Duration::from_secs(5)))
                })
                .collect();
            for drain in drains {
                let _ = drain.join();
            }
        }

        // We use `shutdown_timeout` instead of `shutdown_background` in case any
        // blocking IO is ongoing.
        rs_shutdown.in_scope(|| info!("Waiting up to 20s for tasks to complete shutdown"));
        rt.shutdown_timeout(std::time::Duration::from_secs(20));
        rs_shutdown.in_scope(|| info!("Shutdown completed successfully"));

        Ok(())
    }

    // TODO: Figure out a way to not require as many flags when --cleanup flag is supplied.
    /// Cleans up the provided deployment, and if an upstream url was provided, will clean up
    /// replication slot and other deployment related assets in the upstream.
    async fn cleanup(
        &mut self,
        upstream_config: UpstreamConfig,
        deployment_dir: PathBuf,
    ) -> anyhow::Result<()> {
        replicators::cleanup(upstream_config).await?;

        if deployment_dir.exists() {
            remove_dir_all(deployment_dir)?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use database_utils::{DatabaseURL, UpstreamServer};
    use readyset_client::consensus::UpstreamServerStore;

    use super::*;

    /// Options for a standalone deployment rooted at `dir`, with `url` as the upstream list.
    /// `dir` and `deployment` must be unique to the test.
    fn options_at(dir: &temp_dir::TempDir, deployment: &str, url: &str) -> Options {
        Options::try_parse_from([
            "readyset",
            "--deployment",
            deployment,
            "--authority",
            "standalone",
            "--storage-dir",
            dir.path().to_str().unwrap(),
            "--upstream-db-url",
            url,
        ])
        .unwrap()
    }

    /// Resolving leaves the Authority untouched; persisting seeds it, and then the stored list
    /// wins.
    #[tokio::test]
    async fn only_persisting_seeds_the_authority() {
        let dir = temp_dir::TempDir::new().unwrap();
        let deployment = "only_persisting_seeds_the_authority";
        let stored = |options: &Options| {
            let authority = options
                .authority
                .to_authority(&options.authority_address(), &options.deployment)
                .unwrap();
            async move { authority.load_upstream_servers().await.unwrap() }
        };

        let mut rejected = options_at(&dir, deployment, "mysql://bad:bad@a:3306/db");
        rejected.resolve_upstream_servers().await.unwrap();
        assert_eq!(stored(&rejected).await, None, "resolving must not seed");

        let mut good = options_at(&dir, deployment, "mysql://u:p@b:3306/db");
        good.resolve_upstream_servers().await.unwrap();
        good.persist_upstream_servers().await.unwrap();
        let seeded = stored(&good).await.expect("persisting seeds");
        assert_eq!(
            seeded.upstream_db_url.as_deref().map(String::as_str),
            Some("mysql://u:p@b:3306/db|50")
        );

        let mut later = options_at(&dir, deployment, "mysql://u:p@c:3306/db");
        later.resolve_upstream_servers().await.unwrap();
        assert_eq!(
            later
                .server_worker_options
                .replicator_config
                .upstream_db_url
                .iter()
                .map(|s| s.display())
                .collect::<Vec<_>>(),
            vec!["b:3306"]
        );
    }

    /// A URL that fails verification is not stored, so a corrected URL seeds the Authority.
    #[tokio::test]
    async fn rejected_db_names_leave_the_authority_untouched() {
        let dir = temp_dir::TempDir::new().unwrap();
        let deployment = "rejected_db_names_leave_the_authority_untouched";
        let no_db = "postgresql://u:p@a:5432"; // trufflehog:ignore
        let db = "postgresql://u:p@a:5432/db"; // trufflehog:ignore

        let mut rejected = options_at(&dir, deployment, no_db);
        rejected.cache_mode = CacheMode::Deep;
        rejected.persist_upstream_servers().await.unwrap_err();

        let mut good = options_at(&dir, deployment, db);
        good.cache_mode = CacheMode::Deep;
        good.persist_upstream_servers().await.unwrap();
        let servers = good
            .server_worker_options
            .replicator_config
            .upstream_servers()
            .unwrap()
            .unwrap();
        assert_eq!(servers.db_name(), Some("db"));
    }

    /// A list stored by a shallow mode start is rejected when a later start isn't shallow.
    #[tokio::test]
    async fn stored_db_names_are_verified() {
        let dir = temp_dir::TempDir::new().unwrap();
        let deployment = "stored_db_names_are_verified";
        let no_db = "postgresql://u:p@a:5432"; // trufflehog:ignore
        let db = "postgresql://u:p@a:5432/db"; // trufflehog:ignore

        let mut shallow = options_at(&dir, deployment, no_db);
        shallow.cache_mode = CacheMode::Shallow;
        shallow.persist_upstream_servers().await.unwrap();

        let deep = || {
            let mut options = options_at(&dir, deployment, db);
            options.cache_mode = CacheMode::Deep;
            options
        };
        let err = deep().resolve_upstream_servers().await.unwrap_err();
        assert!(err.to_string().contains("Invalid stored"), "{err}");
        let err = deep().persist_upstream_servers().await.unwrap_err();
        assert!(err.to_string().contains("Invalid stored"), "{err}");
    }

    #[test]
    fn effective_backlog_is_capped_by_somaxconn() {
        assert_eq!(effective_backlog(4096, Some(1024)), 1024);
        assert_eq!(effective_backlog(512, Some(4096)), 512);
        assert_eq!(effective_backlog(4096, None), 4096);
    }

    #[tokio::test]
    async fn bound_listener_accepts_connections() {
        for addr in ["127.0.0.1:0", "[::1]:0"] {
            let listener = match bind_listener(addr.parse().unwrap(), 4096) {
                Ok(listener) => listener,
                // Hosts without an IPv6 loopback, such as CI containers, cannot bind `::1`.
                Err(e) if e.kind() == std::io::ErrorKind::AddrNotAvailable => continue,
                Err(e) => panic!("binding {addr}: {e}"),
            };
            let local = listener.local_addr().unwrap();
            let (client, accepted) =
                tokio::join!(net::TcpStream::connect(local), listener.accept());
            client.unwrap();
            accepted.unwrap();
        }
    }

    /// Builds shards without runtimes behind them: placement only reads the live counts.
    fn shards(n: usize) -> ConnectionShards {
        ConnectionShards(
            (0..n)
                .map(|_| ConnectionShard {
                    handle: tokio::runtime::Handle::current(),
                    live: AtomicUsize::new(0),
                })
                .collect(),
        )
    }

    fn live(shards: &ConnectionShards) -> Vec<usize> {
        shards
            .0
            .iter()
            .map(|shard| shard.live.load(Ordering::Relaxed))
            .collect()
    }

    #[tokio::test]
    async fn claims_spread_across_shards() {
        let shards = shards(3);
        let _claims: Vec<_> = (0..6).map(|_| shards.claim().unwrap()).collect();
        assert_eq!(live(&shards), vec![2, 2, 2]);
    }

    /// A released claim frees its slot, so connections that come and go leave the next claim
    /// balanced.
    #[tokio::test]
    async fn released_shards_are_reused() {
        let shards = shards(2);
        let held = shards.claim().unwrap();
        for _ in 0..10 {
            drop(shards.claim().unwrap());
        }
        let next = shards.claim().unwrap();
        assert_ne!(next.shard, held.shard);
        assert_eq!(live(&shards), vec![1, 1]);
    }

    #[tokio::test]
    async fn claim_without_shards_is_none() {
        assert!(shards(0).claim().is_none());
    }

    // Certain clap things, like `requires`, only ever throw an error at runtime, not at
    // compile-time - this tests that none of those happen
    #[test]
    fn shallow_capacity_unbounded_without_memory_limit() {
        for mode in [
            CacheMode::Shallow,
            CacheMode::Deep,
            CacheMode::DeepThenShallow,
        ] {
            assert_eq!(shallow_max_capacity(0, None, mode), None);
            assert_eq!(shallow_max_capacity(0, Some(25.0), mode), None);
        }
    }

    #[test]
    fn shallow_capacity_defaults_by_cache_mode() {
        assert_eq!(
            shallow_max_capacity(1000, None, CacheMode::Shallow),
            Some(1000)
        );
        assert_eq!(shallow_max_capacity(1000, None, CacheMode::Deep), Some(500));
        assert_eq!(
            shallow_max_capacity(1000, None, CacheMode::DeepThenShallow),
            Some(500)
        );
    }

    #[test]
    fn shallow_capacity_uses_explicit_percent() {
        for mode in [
            CacheMode::Shallow,
            CacheMode::Deep,
            CacheMode::DeepThenShallow,
        ] {
            assert_eq!(shallow_max_capacity(1000, Some(25.0), mode), Some(250));
        }
    }

    #[test]
    fn arg_parsing_noria_standalone() {
        let opts = Options::parse_from(vec![
            "readyset",
            "--database-type",
            "mysql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
        ]);

        assert_eq!(opts.deployment, "test");
    }

    #[test]
    fn arg_parsing_with_upstream() {
        let opts = Options::parse_from(vec![
            "readyset",
            "--database-type",
            "mysql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
            "--upstream-db-url",
            "mysql://root:password@mysql:3306/readyset",
        ]);

        assert_eq!(opts.deployment, "test");
    }

    #[test]
    fn async_migrations_param_defaults() {
        let opts = Options::parse_from(vec![
            "readyset",
            "--database-type",
            "mysql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
            "--upstream-db-url",
            "mysql://root:password@mysql:3306/readyset",
            "--query-caching=async",
        ]);

        assert_eq!(opts.max_processing_minutes, 15);
        assert_eq!(opts.migration_task_interval, 20000);
    }

    #[test]
    fn rls_poll_interval_defaults_and_parses() {
        let base = vec![
            "readyset",
            "--database-type",
            "postgresql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:5432",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
        ];
        assert_eq!(
            Options::parse_from(base.clone()).rls_poll_interval_secs,
            readyset_rls::RlsConfig::default().poll_interval.as_secs(),
            "default must match RlsConfig::default"
        );

        let mut with_flag = base;
        with_flag.push("--rls-poll-interval-secs=5");
        assert_eq!(Options::parse_from(with_flag).rls_poll_interval_secs, 5);
    }

    #[test]
    fn wait_on_write_and_wait_on_read_exclude_each_other() {
        let opts = |args: &[&str]| {
            let base = [
                "readyset",
                "--database-type",
                "postgresql",
                "--deployment",
                "test",
            ];
            Options::try_parse_from(base.iter().chain(args))
        };
        assert!(opts(&["--wait-on-write-ms", "100", "--wait-on-read-ms", "100"]).is_err());
        let read = opts(&["--wait-on-read-ms", "100"]).unwrap();
        let wait_on = read.wait_on(DatabaseType::PostgreSQL).unwrap();
        assert_eq!(wait_on, Hold::from_millis(100, WaitOn::Read));
    }

    #[test]
    fn waiting_on_mysql_requires_gtid_replication() {
        let opts = |args: &[&str]| {
            let base = [
                "readyset",
                "--database-type",
                "mysql",
                "--deployment",
                "test",
            ];
            Options::try_parse_from(base.iter().chain(args)).unwrap()
        };
        for wait in ["--wait-on-write-ms", "--wait-on-read-ms"] {
            opts(&[wait, "100"])
                .wait_on(DatabaseType::MySQL)
                .unwrap_err();
            let gtid = opts(&[wait, "100", "--require-gtid"]).wait_on(DatabaseType::MySQL);
            assert!(gtid.unwrap().is_some());
        }
        let off = opts(&["--wait-on-read-ms", "0"]).wait_on(DatabaseType::MySQL);
        assert_eq!(off.unwrap(), None);
    }

    #[test]
    fn auto_cache_resolves_to_shallow_inrequestpath() {
        let mut opts = Options::parse_from(vec![
            "readyset",
            "--database-type",
            "mysql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
            "--auto-cache",
        ]);
        opts.resolve_auto_cache();
        assert_eq!(opts.cache_mode, CacheMode::Shallow);
        assert!(matches!(opts.query_caching, MigrationStyle::InRequestPath));
    }

    fn options_with_urls(cache_mode: &str, upstream: &str, cdc: Option<&str>) -> Options {
        let mut args = vec![
            "readyset",
            "--deployment",
            "test",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
            "--cache-mode",
            cache_mode,
            "--upstream-db-url",
            upstream,
        ];
        if let Some(cdc) = cdc {
            args.extend(["--cdc-db-url", cdc]);
        }
        Options::parse_from(args)
    }

    #[test]
    fn postgres_urls_without_database_need_shallow_mode() {
        let no_db = "postgresql://u:p@host:5432"; // trufflehog:ignore
        let db = "postgresql://u:p@host:5432/db"; // trufflehog:ignore
        assert!(options_with_urls("shallow", no_db, None)
            .verify_db_names()
            .is_ok());
        assert!(options_with_urls("shallow", no_db, Some(no_db))
            .verify_db_names()
            .is_ok());
        assert!(options_with_urls("deep", db, None)
            .verify_db_names()
            .is_ok());

        let err = options_with_urls("deep", no_db, None)
            .verify_db_names()
            .unwrap_err();
        assert!(err.to_string().contains("--upstream-db-url"), "{err}");
        let err = options_with_urls("deep", db, Some(no_db))
            .verify_db_names()
            .unwrap_err();
        assert!(err.to_string().contains("--cdc-db-url"), "{err}");
        let err = options_with_urls("deep", no_db, Some(no_db))
            .verify_db_names()
            .unwrap_err();
        assert!(err.to_string().contains("--upstream-db-url"), "{err}");
    }

    fn options_with_catalogs(
        cache_mode: &str,
        upstream: &str,
        catalogs: &str,
        server_id: Option<&str>,
    ) -> Options {
        let mut args = vec![
            "readyset",
            "--deployment",
            "test",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
            "--cache-mode",
            cache_mode,
            "--upstream-db-url",
            upstream,
            "--replication-databases",
            catalogs,
        ];
        if let Some(server_id) = server_id {
            args.extend(["--replication-server-id", server_id]);
        }
        Options::parse_from(args)
    }

    #[test]
    fn replication_catalogs_checks() {
        let pg = "postgresql://u:p@host:5432/db1"; // trufflehog:ignore
        let mysql = "mysql://u:p@host:3306/db1"; // trufflehog:ignore
        let id_34 = "a".repeat(34);
        let id_35 = "a".repeat(35);
        for mode in ["deep", "deep-then-shallow"] {
            options_with_catalogs(mode, pg, "db2,db3", Some(&id_34))
                .verify_db_names()
                .unwrap();
        }

        for (opts, message) in [
            (options_with_catalogs("shallow", pg, "db2", None), "shallow"),
            (
                options_with_catalogs("deep", mysql, "db2", None),
                "PostgreSQL",
            ),
            (options_with_catalogs("deep", pg, "db2,", None), "empty"),
            (options_with_catalogs("deep", pg, "db1", None), "db1"),
            (
                options_with_catalogs("deep", pg, "db2,db2", None),
                "more than once",
            ),
            (
                options_with_catalogs("deep", pg, "db2", Some(&id_35)),
                "--replication-server-id",
            ),
        ] {
            let err = opts.verify_db_names().unwrap_err();
            assert!(err.to_string().contains(message), "{err}");
        }
    }

    #[test]
    fn mysql_urls_without_database_allowed_in_any_mode() {
        let no_db = "mysql://u:p@host:3306"; // trufflehog:ignore
        assert!(options_with_urls("deep", no_db, None)
            .verify_db_names()
            .is_ok());
        assert!(options_with_urls("shallow", no_db, None)
            .verify_db_names()
            .is_ok());
    }

    #[test]
    fn shallow_cache_allow_all_enables_every_opt_in() {
        let mut opts = Options::parse_from(vec![
            "readyset",
            "--database-type",
            "mysql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
            "--shallow-cache-allow-all",
        ]);
        opts.resolve_shallow_cache_allow_all();
        assert!(opts.shallow_cache_allow_nondeterministic);
        assert!(opts.shallow_cache_allow_udf);
        assert!(opts.shallow_cache_allow_system_schema);
        assert!(opts.shallow_cache_allow_session_specific);
        assert!(opts.shallow_cache_allow_all_functions);
    }

    #[test]
    fn shallow_cache_allow_all_absent_leaves_opt_ins_off() {
        let mut opts = Options::parse_from(vec![
            "readyset",
            "--database-type",
            "mysql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
        ]);
        opts.resolve_shallow_cache_allow_all();
        assert!(!opts.shallow_cache_allow_nondeterministic);
        assert!(!opts.shallow_cache_allow_udf);
        assert!(!opts.shallow_cache_allow_system_schema);
        assert!(!opts.shallow_cache_allow_session_specific);
        assert!(!opts.shallow_cache_allow_all_functions);
    }

    #[test]
    fn shallow_cache_allow_all_conflicts_with_individual_opt_ins() {
        // `--shallow-cache-allow-all` is a shorthand for the per-category flags,
        // so combining it with one of them is redundant and clap rejects it.
        let res = Options::try_parse_from(vec![
            "readyset",
            "--database-type",
            "mysql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
            "--shallow-cache-allow-all",
            "--shallow-cache-allow-udf",
        ]);
        assert!(res.is_err(), "expected clap conflict error, got {res:?}");
    }

    /// Each individual `--shallow-cache-allow-*` flag must set exactly one
    /// [`ShallowCacheEligibility`] opt-in and leave the others off. This exercises
    /// the same `Options::shallow_cache_eligibility` mapping the server startup
    /// path uses, so a copy-paste swap in that mapping (a flag wired to the wrong
    /// field) fails here rather than passing the whole suite unnoticed.
    #[test]
    fn each_shallow_cache_flag_maps_to_its_own_eligibility_field() {
        // (flag, [nondeterministic, udf, all_functions, system_schema, session_specific])
        let cases: [(&str, [bool; 5]); 5] = [
            (
                "--shallow-cache-allow-nondeterministic",
                [true, false, false, false, false],
            ),
            (
                "--shallow-cache-allow-udf",
                [false, true, false, false, false],
            ),
            (
                "--shallow-cache-allow-all-functions",
                [false, false, true, false, false],
            ),
            (
                "--shallow-cache-allow-system-schema",
                [false, false, false, true, false],
            ),
            (
                "--shallow-cache-allow-session-specific",
                [false, false, false, false, true],
            ),
        ];
        for (flag, expected) in cases {
            let mut opts = Options::parse_from(vec![
                "readyset",
                "--database-type",
                "mysql",
                "--deployment",
                "test",
                "--address",
                "0.0.0.0:3306",
                "--authority-address",
                ".",
                "--allow-unauthenticated-connections",
                flag,
            ]);
            opts.resolve_shallow_cache_allow_all();
            let e = opts.shallow_cache_eligibility();
            let got = [
                e.allow_nondeterministic,
                e.allow_udf,
                e.allow_all_functions,
                e.allow_system_schema,
                e.allow_session_specific,
            ];
            assert_eq!(
                got, expected,
                "{flag} mapped to the wrong eligibility field(s)"
            );
        }
    }

    #[test]
    fn auto_cache_conflicts_with_cache_mode() {
        let res = Options::try_parse_from(vec![
            "readyset",
            "--database-type",
            "mysql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
            "--auto-cache",
            "--cache-mode",
            "deep",
        ]);
        assert!(res.is_err(), "expected clap conflict error, got {res:?}");
    }

    #[test]
    fn auto_cache_conflicts_with_query_caching() {
        let res = Options::try_parse_from(vec![
            "readyset",
            "--database-type",
            "mysql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
            "--auto-cache",
            "--query-caching=inrequestpath",
        ]);
        assert!(res.is_err(), "expected clap conflict error, got {res:?}");
    }

    /// Base args for exercising `resolve_parsing_preset`; append cache/parsing flags.
    fn parsing_preset_opts(extra: &[&str]) -> Options {
        let mut argv = vec![
            "readyset",
            "--database-type",
            "mysql",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--authority-address",
            ".",
            "--allow-unauthenticated-connections",
        ];
        argv.extend_from_slice(extra);
        Options::parse_from(argv)
    }

    #[test]
    fn shallow_resolves_unset_preset_to_only_sqlparser() {
        let mut opts = parsing_preset_opts(&["--cache-mode", "shallow"]);
        assert_eq!(opts.server_worker_options.parsing_preset, None);
        opts.resolve_parsing_preset();
        assert_eq!(
            opts.server_worker_options.parsing_preset,
            Some(ParsingPreset::OnlySqlparser)
        );
    }

    #[test]
    fn auto_cache_resolves_unset_preset_to_only_sqlparser() {
        let mut opts = parsing_preset_opts(&["--auto-cache"]);
        opts.resolve_auto_cache();
        opts.resolve_parsing_preset();
        assert_eq!(
            opts.server_worker_options.parsing_preset,
            Some(ParsingPreset::OnlySqlparser)
        );
    }

    #[test]
    fn parsing_preset_deep_leaves_preset_unset() {
        let mut opts = parsing_preset_opts(&["--cache-mode", "deep"]);
        assert_eq!(opts.cache_mode, CacheMode::Deep);
        opts.resolve_parsing_preset();
        assert_eq!(opts.server_worker_options.parsing_preset, None);
    }

    #[test]
    fn parsing_preset_deep_then_shallow_leaves_preset_unset() {
        let mut opts = parsing_preset_opts(&["--cache-mode", "deep-then-shallow"]);
        assert_eq!(opts.cache_mode, CacheMode::DeepThenShallow);
        opts.resolve_parsing_preset();
        assert_eq!(opts.server_worker_options.parsing_preset, None);
    }

    #[test]
    fn parsing_preset_respects_explicit_parity_preset() {
        let mut opts = parsing_preset_opts(&[
            "--cache-mode",
            "shallow",
            "--parsing-preset",
            "both-panic-on-mismatch",
        ]);
        opts.resolve_parsing_preset();
        assert_eq!(
            opts.server_worker_options.parsing_preset,
            Some(ParsingPreset::BothPanicOnMismatch)
        );
    }

    #[test]
    fn parsing_preset_respects_explicit_default_preset() {
        let mut opts = parsing_preset_opts(&[
            "--cache-mode",
            "shallow",
            "--parsing-preset",
            "both-prefer-sqlparser",
        ]);
        opts.resolve_parsing_preset();
        assert_eq!(
            opts.server_worker_options.parsing_preset,
            Some(ParsingPreset::BothPreferSqlparser)
        );
    }

    #[test]
    fn infer_database_type() {
        let opts = Options::parse_from(vec![
            "readyset",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--upstream-db-url",
            "mysql://root:password@mysql:3306/readyset",
        ]);
        assert_eq!(opts.database_type().unwrap(), DatabaseType::MySQL);

        let opts = Options::parse_from(vec![
            "readyset",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--upstream-db-url",
            "postgresql://root:password@db/readyset",
        ]);
        assert_eq!(opts.database_type().unwrap(), DatabaseType::PostgreSQL);

        let opts = Options::parse_from(vec![
            "readyset",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--upstream-db-url",
            "postgresql://root:password@db/readyset",
            "--database-type",
            "postgresql",
        ]);
        assert_eq!(opts.database_type().unwrap(), DatabaseType::PostgreSQL);

        let opts = Options::parse_from(vec![
            "readyset",
            "--deployment",
            "test",
            "--address",
            "0.0.0.0:3306",
            "--upstream-db-url",
            "postgresql://root:password@db/readyset",
            "--database-type",
            "mysql",
        ]);
        opts.database_type().unwrap_err();
    }

    #[test]
    fn upstream_and_cdc_urls() {
        let opts = Options::parse_from(vec![
            "readyset",
            "--upstream-db-url",
            "mysql://root:password@mysql:3306/readyset",
        ]);
        assert_eq!(
            opts.server_worker_options
                .replicator_config
                .preferred_upstream_url()
                .unwrap(),
            &opts
                .server_worker_options
                .replicator_config
                .preferred_cdc_url()
                .unwrap()
        );

        let opts = Options::parse_from(vec![
            "readyset",
            "--upstream-db-url",
            "mysql://app_user:app_password@mysql:3306/my_app",
            "--cdc-db-url",
            "mysql://replication:rpl_pwd@mysql:3306/my_app",
        ]);

        let upstream = &opts.server_worker_options.replicator_config.upstream_db_url;
        let cdc = opts
            .server_worker_options
            .replicator_config
            .preferred_cdc_url()
            .unwrap();

        let r_upstream: UpstreamServer = "mysql://app_user:app_password@mysql:3306/my_app"
            .parse()
            .unwrap();
        let r_cdc: DatabaseURL = "mysql://replication:rpl_pwd@mysql:3306/my_app"
            .parse()
            .unwrap();
        assert_eq!(*upstream, vec![r_upstream]);
        assert_eq!(cdc, r_cdc);

        let opts = Options::parse_from(vec![
            "readyset",
            "--upstream-db-url",
            "mysql://app_user:app_password@mysql:3306/my_app",
            "--cdc-db-url",
            "postgresql://replication:rpl_pwd@mysql:3306/my_app",
        ]);
        opts.database_type().unwrap_err();
    }

    #[test]
    fn options_debug_redacts_passwords() {
        let opts = Options::parse_from(vec![
            "readyset",
            "--upstream-db-url",
            "mysql://root:upstream_pw@mysql:3306/readyset",
            "--cdc-db-url",
            "mysql://replication:cdc_pw@mysql:3306/readyset",
            "--allowed-users",
            "alice:alice_pw",
            "--readyset-identity-file",
            "identity.p12",
            "--readyset-identity-file-password",
            "identity_pw",
        ]);
        opts.get_allowed_users(false).unwrap();
        let debug = format!("{opts:?}");
        for password in ["upstream_pw", "cdc_pw", "alice_pw", "identity_pw"] {
            assert!(!debug.contains(password), "{password} leaked into {debug}");
        }
        assert!(debug.contains("<redacted>"));
    }

    #[test]
    fn infer_deployment_mode() {
        // test --deployment-mode flag
        let opts = Options::parse_from(vec![
            "readyset",
            "--deployment-mode",
            "adapter",
            "--upstream-db-url",
            "postgresql://root:password@db/readyset",
        ]);
        assert_eq!(DeploymentMode::Adapter, opts.deployment_mode);

        // test default
        let opts = Options::parse_from(vec![
            "readyset",
            "--upstream-db-url",
            "postgresql://root:password@db/readyset",
        ]);
        assert_eq!(DeploymentMode::Standalone, opts.deployment_mode);
    }

    #[test]
    fn allowed_users() {
        // test allowed-users with comma and colon in password
        let opts = Options::parse_from(vec![
            "readyset",
            "--allowed-users",
            "user1:pass1,u:\'pwd,\',u2:\'pwd,:,\'",
            "--upstream-db-url",
            "mysql://root:password@mysql:3306/readyset",
        ]);
        let user_list = opts.get_allowed_users(false).unwrap();
        assert_eq!(user_list.len(), 4);
        assert_eq!(
            user_list["user1"],
            UserCredentials::new("pass1".to_string())
        );
        assert_eq!(user_list["u"], UserCredentials::new("pwd,".to_string()));
        assert_eq!(user_list["u2"], UserCredentials::new("pwd,:,".to_string()));
        assert_eq!(
            user_list["root"],
            UserCredentials::new("password".to_string())
        );

        // allow everyone
        let users = opts.get_allowed_users(true).unwrap();
        assert!(users.is_empty(), "Unexpected --allowed-users: {users:?}");

        // duplicate user between allowed-users and upstream-db-url
        let opts = Options::parse_from(vec![
            "readyset",
            "--allowed-users",
            "user1:pass1,user2:pass2",
            "--upstream-db-url",
            "mysql://user1:pass1@mysql:3306/readyset",
        ]);
        opts.get_allowed_users(false).unwrap_err();
    }

    #[test]
    fn allowed_users_duplicate_sets_old_password() {
        let opts = Options::parse_from(vec![
            "readyset",
            "--allowed-users",
            "user1:new,user1:old,user2:pass2",
            "--upstream-db-url",
            "mysql://root:password@mysql:3306/readyset",
        ]);
        let user_list = opts.get_allowed_users(false).unwrap();
        assert_eq!(
            user_list["user1"],
            UserCredentials {
                current: "new".to_string().into(),
                old: Some("old".to_string().into()),
            }
        );
        assert_eq!(
            user_list["user2"],
            UserCredentials::new("pass2".to_string())
        );
    }

    #[test]
    fn allowed_users_triple_errors() {
        let opts = Options::parse_from(vec![
            "readyset",
            "--allowed-users",
            "user1:a,user1:b,user1:c",
            "--upstream-db-url",
            "mysql://root:password@mysql:3306/readyset",
        ]);
        let err = opts.get_allowed_users(false).unwrap_err();
        assert!(
            err.to_string().contains("more than twice"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn allowed_users_duplicate_requires_rotating_upstream() {
        let opts = Options::parse_from(vec![
            "readyset",
            "--allowed-users",
            "user1:new,user1:old",
            "--upstream-db-url",
            "postgresql://root:password@pg:5432/readyset", // trufflehog:ignore
        ]);
        let err = opts.get_allowed_users(false).unwrap_err();
        assert!(
            err.to_string()
                .contains("does not support password rotation"),
            "unexpected error: {err}"
        );
    }

    /// Parse [`Options`] from `args` plus the required upstream URL.
    fn opts(args: &[&str]) -> Options {
        let mut argv = vec![
            "readyset",
            "--upstream-db-url",
            "mysql://root:password@mysql:3306/readyset",
        ];
        argv.extend(args);
        Options::parse_from(argv)
    }

    #[test]
    fn admin_addresses() {
        assert_eq!(
            opts(&[]).admin_addresses().unwrap(),
            vec!["127.0.0.1:6036".parse::<SocketAddr>().unwrap()]
        );
        assert_eq!(
            opts(&["--admin-address", "0.0.0.0:6036,[::1]:7000"])
                .admin_addresses()
                .unwrap(),
            vec![
                "0.0.0.0:6036".parse::<SocketAddr>().unwrap(),
                "[::1]:7000".parse().unwrap()
            ]
        );
        assert_eq!(
            opts(&["--admin-address", "Disabled"])
                .admin_addresses()
                .unwrap(),
            vec![]
        );
        opts(&["--admin-address", "disabled,127.0.0.1:6036"])
            .admin_addresses()
            .unwrap_err();
    }
}
