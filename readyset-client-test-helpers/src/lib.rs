//! Helpers for writing integration tests against adapters that use noria-client

use std::assert_matches;
use std::collections::HashMap;
use std::env;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use crossbeam_skiplist::SkipSet;
use database_utils::tls::ServerCertVerification;
use database_utils::{
    DatabaseConnection, QueryableConnection, ReplicationServerId, SharedUpstreamRegistry,
    UpstreamHealthMonitor, UpstreamServers,
};
use mysql_srv::{AuthCache, AuthPlugin};
use readyset_adapter::backend::noria_connector::NoriaConnector;
use readyset_adapter::backend::{
    BackendBuilder, MigrationMode, QueryDestination, QueryInfo, UnsupportedSetMode, UsersSync,
};
use readyset_adapter::cache_acl::{AclHandle, AclMatrix, ACL_QUEUE_CAPACITY};
use readyset_adapter::cache_acl_worker::AclWorker;
use readyset_adapter::cache_grants_vrel::AclCacheGrants;
use readyset_adapter::query_status_cache::{
    InlineLiteralRecovery, MigrationStyle, QscSchemaChangeAdapter, QueryStatusCache,
};
use readyset_adapter::rls_coordinator::{RlsCatalog, RlsCatalogs};
use readyset_adapter::shallow_refresh_pool::ShallowRefreshPool;
use readyset_adapter::{
    recreate_inline_literal_caches, recreate_shallow_caches, Backend, ConnectionInfo, QueryHandler,
    ReadySetStatusReporter, UpstreamConfig, UpstreamDatabase, ViewsSynchronizer,
};
use readyset_client::consensus::{
    Authority, AuthorityControl, CacheDDLRequest, LocalAuthorityStore, UpstreamServerStore,
};
use readyset_client::status::CurrentStatus;
use readyset_client_metrics::QueryLogMode;
use readyset_data::upstream_system_props::{
    init_system_props, parse_upstream_timezone, UpstreamSystemProperties,
};
use readyset_data::Dialect;
use readyset_errors::ReadySetError;
use readyset_metrics::init_global_recorder;
use readyset_query_logger::QueryLogger;
use readyset_schema::ReadysetSchema;
use readyset_server::{Builder, DurabilityMode, Handle, LocalAuthority, ReadySetHandle};
use readyset_shallow::CacheManager;
use readyset_sql::ast::{Relation, SqlIdentifier};
use readyset_sql_parsing::ParsingPreset;
use readyset_sql_passes::adapter_rewrites;
use readyset_util::redacted::RedactedString;
use readyset_util::shared_cache::SharedCache;
use readyset_util::shutdown::{ShutdownReceiver, ShutdownSender};
use readyset_util::{eventually, scheduler_yield};
use schema_catalog::{SchemaCatalogHandle, SchemaCatalogSynchronizer, SchemaGeneration};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

pub mod mysql_helpers;
pub mod psql_helpers;

pub use readyset_server::sleep;

const MAX_DATABASE_NAME_LEN: usize = 63;

static UNIQUE_SERVER_ID_COUNTER: AtomicU32 = AtomicU32::new(0);

fn is_leader_not_ready(err: &ReadySetError) -> bool {
    match err {
        ReadySetError::LeaderNotReady => true,
        ReadySetError::RpcFailed { source, .. } => is_leader_not_ready(source),
        ReadySetError::Context { error, .. } => is_leader_not_ready(error),
        _ => false,
    }
}

/// Wait for the schema generation to change, and for the leader to report it is ready.
///
/// This is a common synchronization point for tests that trigger schema changes via DDL on the
/// upstream database. The server needs time to replicate and apply these changes before tests can
/// proceed with operations that depend on the updated schema.
pub async fn wait_for_schema_generation_change(
    handle: &mut ReadySetHandle,
    start_generation: SchemaGeneration,
) {
    eventually!(sleep: Duration::from_millis(100), message: format!(
        "schema generation did not advance past {start_generation}"
    ), {
        match handle.schema_catalog().await {
            Ok(catalog) => catalog.generation != start_generation,
            Err(err) if is_leader_not_ready(&err) => false,
            Err(err) => panic!("Failed to fetch schema catalog: {err}"),
        }
    });

    eventually!(sleep: Duration::from_millis(100), message: "leader did not become ready".to_string(), {
        handle.leader_ready().await.unwrap()
    });
}

pub fn derive_test_name() -> String {
    std::thread::current()
        .name()
        .unwrap()
        .split("::")
        .take(2)
        .collect::<Vec<_>>()
        .join("_")
        .chars()
        .take(MAX_DATABASE_NAME_LEN)
        .collect()
}

/// Wait for a table to be rebuilt (as indicated by a change in its dataflow node id), and for the
/// leader to report it is ready.
///
/// This is used for operations like resnapshot that don't change the schema generation but do
/// rebuild the table in the dataflow graph.
pub async fn wait_for_table_id_change_and_leader_ready(
    handle: &mut ReadySetHandle,
    table: &Relation,
    old_table_id: usize,
) -> usize {
    let poll_interval = Duration::from_millis(100);

    let new_table_id = eventually!(
        sleep: poll_interval,
        run_test: {
            handle
                .tables()
                .await
                .unwrap()
                .get(table)
                .map(|id| id.index())
        },
        then_assert: |result| {
            let table_id = result.expect("table should exist");
            assert_ne!(table_id, old_table_id, "table id should have changed");
            table_id
        }
    );

    eventually!(sleep: poll_interval, message: "leader did not become ready".to_string(), {
        handle.leader_ready().await.unwrap()
    });

    new_table_id
}

/// Generate a unique server ID for this replica to connect to the upstream with. It should be
/// "unique" in the sense that running tests in parallel will not cause conflicts.
///
/// For MySQL, the server ID must be parseable as a u32, and should be unique across all servers
/// in the replication topology. Luckily, 32 bits should be enough to ensure uniqueness in a
/// reasonable test run, exploiting a few facts:
///
/// 1. The theoretical max process ID on Linux is 22 bits.
/// 2. `cargo nextest` runs each test in a separate process.
///
/// Based on (2), we can pretty much just use the PID as the server ID. But to support running
/// under `cargo test`, which runs tests from a given test binary (i.e. crate or test module
/// within a crate) in parallel within a single process.
///
/// 3. We are probably okay with running no more than 2^(32-22)=1024 concurrent tests within a
///    single crate/test module.
///
/// So to give `cargo test` runs a good chance, we set the high bits to the current PID, and
/// have an in-process atomic counter which wraps at 1024 to fill in the low bits.
///
/// For Postgres, we have 43 bytes to play with, but given this scheme, I don't think we need it.
fn unique_server_id() -> ReplicationServerId {
    let pid = std::process::id();
    let counter = UNIQUE_SERVER_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let server_id = (pid << 10) | (counter & 0x3FF);
    ReplicationServerId(server_id.to_string())
}

#[async_trait]
pub trait Adapter: Send {
    type ConnectionOpts;
    type Upstream: UpstreamDatabase;
    type Handler: QueryHandler;

    const DIALECT: readyset_sql::Dialect;

    const EXPR_DIALECT: readyset_data::Dialect;

    fn connection_opts_with_port(db_name: Option<&str>, port: u16) -> Self::ConnectionOpts;

    /// Return the URL for connecting to the upstream database for this adapter with the given DB
    /// name.
    fn upstream_url(_db_name: &str) -> String;

    /// Connect to the upstream at `addr`, returning `None` when it is unreachable.
    async fn make_upstream(addr: String) -> Option<Self::Upstream> {
        Self::Upstream::connect(
            UpstreamConfig::from_url(addr).expect("valid upstream URL"),
            None,
            None,
            None,
            false,
        )
        .await
        .inspect_err(|error| tracing::warn!(%error, "Failed to connect to upstream"))
        .ok()
    }

    async fn recreate_database(db_name: &str);

    async fn run_backend(
        backend: Backend<Self::Upstream, Self::Handler>,
        s: TcpStream,
        auth_plugin: AuthPlugin,
        auth_cache: Arc<AuthCache>,
    );

    /// Return a [`UsersSync`] hook that keeps a protocol-level fast-auth cache in step with runtime
    /// `ALTER READYSET ... USER` mutations, mirroring how the adapter binary wires its cache. The
    /// default has no cache to sync; MySQL overrides it to sync the `caching_sha2_password`
    /// [`AuthCache`].
    fn users_sync(_auth_cache: &Arc<AuthCache>) -> Option<Arc<dyn UsersSync>> {
        None
    }
}

#[derive(Debug, Clone, Default)]
enum ReplicationBehavior {
    None,
    Url(String),
    DB(String),
    #[default]
    DefaultURL,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum FallbackBehavior {
    #[default]
    NoFallback,
    UseReplicationUpstream,
    UpstreamWithoutReplication,
}

/// A builder for an adapter integration test case.
///
/// Use this struct to configure the creation of an in-process readyset-server instance and (either
/// MySQL or PostgreSQL) adapter for use in integration tests.
#[derive(Clone)]
pub struct TestBuilder {
    backend_builder: BackendBuilder,
    replicate: ReplicationBehavior,
    fallback: FallbackBehavior,
    partial: bool,
    wait_for_backend: bool,
    upquery_timeout: Duration,
    migration_mode: MigrationMode,
    migration_style: MigrationStyle,
    recreate_database: bool,
    query_status_cache: Option<&'static QueryStatusCache>,
    durability_mode: DurabilityMode,
    storage_dir_path: Option<PathBuf>,
    authority: Option<Arc<Authority>>,
    replication_server_id: Option<ReplicationServerId>,
    mixed_comparisons: bool,
    topk: bool,
    straddled_joins: bool,
    parsing_preset: ParsingPreset,
    replication_tables: Option<String>,
    replication_catalogs: Vec<String>,
    require_gtid: bool,
    replication_lag_interval: Option<u16>,
    replication_heartbeat: bool,
    group_commit_wait: Option<Duration>,
    auth_plugin: AuthPlugin,
    upstream_only_db: Option<String>,
    rls: bool,
    rls_poll_interval: Option<Duration>,
    shallow_adaptive_max_extra_load_percent: Option<u64>,
    cache_acl_refresh_interval: Option<Duration>,
    upstream_health_interval: Option<Duration>,
    cdc_db_url: bool,
    load_stored_upstream_servers: bool,
    external_addr: Option<SocketAddr>,
}

impl Default for TestBuilder {
    fn default() -> Self {
        Self::new(BackendBuilder::default().require_authentication(false))
    }
}

impl TestBuilder {
    pub fn new(backend_builder: BackendBuilder) -> Self {
        init_global_recorder(&[]);
        Self {
            backend_builder,
            replicate: Default::default(),
            fallback: Default::default(),
            partial: true,
            wait_for_backend: true,
            upquery_timeout: Duration::from_secs(5),
            migration_mode: MigrationMode::InRequestPath,
            migration_style: MigrationStyle::InRequestPath,
            recreate_database: true,
            query_status_cache: None,
            durability_mode: DurabilityMode::Permanent,
            storage_dir_path: None,
            authority: None,
            replication_server_id: None,
            mixed_comparisons: true,
            topk: false,
            straddled_joins: false,
            parsing_preset: ParsingPreset::for_tests(),
            replication_tables: None,
            replication_catalogs: Vec::new(),
            require_gtid: false,
            replication_lag_interval: None,
            replication_heartbeat: false,
            group_commit_wait: None,
            auth_plugin: AuthPlugin::default(),
            upstream_only_db: None,
            rls: false,
            rls_poll_interval: None,
            shallow_adaptive_max_extra_load_percent: None,
            cache_acl_refresh_interval: None,
            upstream_health_interval: None,
            cdc_db_url: true,
            load_stored_upstream_servers: false,
            external_addr: None,
        }
    }

    /// Pass the replication URL as `--upstream-db-url` alone, leaving `--cdc-db-url` unset.
    pub fn cdc_db_url(mut self, cdc_db_url: bool) -> Self {
        self.cdc_db_url = cdc_db_url;
        self
    }

    /// Adopt the server lists stored in the Authority at build time and share one upstream config
    /// across connections, as the adapter binary does. Off by default, so the test's own URLs stay
    /// in place.
    pub fn load_stored_upstream_servers(mut self, load: bool) -> Self {
        self.load_stored_upstream_servers = load;
        self
    }

    /// Run the upstream health monitor at `interval`, as the adapter binary does. Off by default.
    pub fn upstream_health_interval(mut self, interval: Duration) -> Self {
        self.upstream_health_interval = Some(interval);
        self
    }

    /// Bootstrap the RLS policy registry from the (Postgres) upstream and wire
    /// an [`RlsCoordinator`] into the backend, so shallow caches over
    /// RLS-active tables partition per session. Mirrors the adapter binary's
    /// bootstrap. No-op for non-Postgres upstreams.
    pub fn rls(mut self, rls: bool) -> Self {
        self.rls = rls;
        self
    }

    /// Override the RLS catalog poll interval (default 60s). Tests that exercise
    /// policy-change invalidation set this low (e.g. 1s) so the poller detects
    /// the change within the test's timeout. Clamped to `[1s, 24h]`.
    pub fn rls_poll_interval(mut self, interval: Duration) -> Self {
        self.rls_poll_interval = Some(interval);
        self
    }

    /// Set the cache mode (default `Deep`). RLS tests use `Shallow` to match the
    /// `--auto-cache` deployment, where InRequestPath auto-migration creates
    /// RLS-aware shallow scoped caches.
    pub fn cache_mode(mut self, cache_mode: readyset_client::CacheMode) -> Self {
        self.backend_builder = self.backend_builder.cache_mode(cache_mode);
        self
    }

    /// Set the MySQL authentication plugin used by the adapter for client
    /// handshakes. Only meaningful for MySQL adapters; PostgreSQL tests
    /// ignore this value.
    pub fn auth_plugin(mut self, auth_plugin: AuthPlugin) -> Self {
        self.auth_plugin = auth_plugin;
        self
    }

    pub fn replicate(mut self, default: bool) -> Self {
        self.replicate = if default {
            ReplicationBehavior::DefaultURL
        } else {
            ReplicationBehavior::None
        };
        self
    }

    pub fn replicate_url(mut self, fallback_url: &str) -> Self {
        self.replicate = ReplicationBehavior::Url(fallback_url.to_string());
        self
    }

    pub fn replicate_db(mut self, db_name: &str) -> Self {
        self.replicate = ReplicationBehavior::DB(db_name.to_string());
        self
    }

    pub fn fallback(mut self, fallback: bool) -> Self {
        self.fallback = if fallback {
            FallbackBehavior::UseReplicationUpstream
        } else {
            FallbackBehavior::NoFallback
        };
        self
    }

    /// Configure the adapter to proxy to an upstream without the server replicating from it.
    pub fn fallback_without_replication(mut self, db_name: &str) -> Self {
        self.fallback = FallbackBehavior::UpstreamWithoutReplication;
        self.upstream_only_db = Some(db_name.to_string());
        self
    }

    /// Configure the adapter to proxy to an upstream URL that doesn't have a database, without
    /// the server replicating from it.
    pub fn fallback_without_database(self) -> Self {
        self.recreate_database(false)
            .fallback_without_replication("")
    }

    pub fn unsupported_set_mode(mut self, mode: UnsupportedSetMode) -> Self {
        self.backend_builder = self.backend_builder.unsupported_set_mode(mode);
        self
    }

    pub fn partial(mut self, partial: bool) -> Self {
        self.partial = partial;
        self
    }

    pub fn durability_mode(mut self, mode: DurabilityMode) -> Self {
        self.durability_mode = mode;
        self
    }

    pub fn storage_dir_path(mut self, path: PathBuf) -> Self {
        self.storage_dir_path = Some(path);
        self
    }

    /// Set how long the server-side wait channel will wait for an upquery to complete before
    /// returning `UpqueryTimeout`. Zero models the legacy non-blocking-reads behavior (immediate
    /// fall-through on miss).
    pub fn upquery_timeout(mut self, upquery_timeout: Duration) -> Self {
        self.upquery_timeout = upquery_timeout;
        self
    }

    pub fn migration_mode(mut self, migration_mode: MigrationMode) -> Self {
        self.migration_mode = migration_mode;
        self
    }

    pub fn migration_style(mut self, migration_style: MigrationStyle) -> Self {
        self.migration_style = migration_style;
        self
    }

    pub fn recreate_database(mut self, recreate_database: bool) -> Self {
        self.recreate_database = recreate_database;
        self
    }

    pub fn query_status_cache(mut self, query_status_cache: &'static QueryStatusCache) -> Self {
        self.query_status_cache = Some(query_status_cache);
        self
    }

    pub fn authority(mut self, authority: Arc<Authority>) -> Self {
        self.authority = Some(authority);
        self
    }

    /// The address of the deployment's worker.
    pub fn external_addr(mut self, external_addr: SocketAddr) -> Self {
        self.external_addr = Some(external_addr);
        self
    }

    pub fn replication_server_id(mut self, replication_server_id: String) -> Self {
        self.replication_server_id = Some(ReplicationServerId(replication_server_id));
        self
    }

    pub fn set_mixed_comparisons(mut self, mixed_comparisons: bool) -> Self {
        self.mixed_comparisons = mixed_comparisons;
        self
    }

    pub fn set_topk(mut self, topk: bool) -> Self {
        self.topk = topk;
        self
    }

    pub fn set_straddled_joins(mut self, straddled_joins: bool) -> Self {
        self.straddled_joins = straddled_joins;
        self
    }

    pub fn parsing_preset(mut self, parsing_preset: ParsingPreset) -> Self {
        self.parsing_preset = parsing_preset;
        self
    }

    /// Set the replication tables allowlist filter. Only tables matching the given
    /// comma-separated `schema.table` patterns will be replicated; all others are
    /// marked as non-replicated.
    pub fn replication_tables(mut self, tables: String) -> Self {
        self.replication_tables = Some(tables);
        self
    }

    /// Replicate `catalogs` in addition to the URL's catalog.
    pub fn replication_catalogs(mut self, catalogs: Vec<String>) -> Self {
        self.replication_catalogs = catalogs;
        self
    }

    pub fn require_gtid(mut self, require: bool) -> Self {
        self.require_gtid = require;
        self
    }

    pub fn replication_lag_interval(mut self, seconds: u16) -> Self {
        self.replication_lag_interval = Some(seconds);
        self
    }

    pub fn replication_heartbeat(mut self, heartbeat: bool) -> Self {
        self.replication_heartbeat = heartbeat;
        self
    }

    /// Set how long the replicator waits for more commits to apply in one batch.
    pub fn group_commit_wait(mut self, wait: Duration) -> Self {
        self.group_commit_wait = Some(wait);
        self
    }

    /// Set the maximum extra upstream load adaptive shallow caches may add, as a
    /// percentage of their baseline refresh load. Mirrors the server's
    /// `--shallow-adaptive-max-extra-load-percent` flag.
    pub fn shallow_adaptive_max_extra_load_percent(mut self, percent: u64) -> Self {
        self.shallow_adaptive_max_extra_load_percent = Some(percent);
        self
    }

    /// Set the cache-ACL freshness interval. Mirrors the adapter's
    /// `--cache-acl-refresh-interval-secs` flag; convergence tests set it short.
    pub fn cache_acl_refresh_interval(mut self, interval: Duration) -> Self {
        self.cache_acl_refresh_interval = Some(interval);
        self
    }

    pub async fn build<A>(mut self) -> (A::ConnectionOpts, Handle, TestShutdownSender<A>)
    where
        A: Adapter + 'static,
    {
        let storage_dir = (matches!(self.durability_mode, DurabilityMode::Permanent)
            && self.storage_dir_path.is_none())
        .then(|| {
            let dir = TempDir::new().unwrap();
            self.storage_dir_path = Some(dir.path().to_path_buf());
            dir
        });

        let (authority, store) = match &self.authority {
            Some(authority) => (Arc::clone(authority), None),
            None => {
                let store = Arc::new(LocalAuthorityStore::new());
                let authority = new_local_authority(&store);
                self.authority = Some(Arc::clone(&authority));
                (authority, Some(store))
            }
        };

        let mut builder = self.clone();
        builder.recreate_database = false;
        builder.authority = None;

        let (opts, handle, shutdown_tx) = self.build_inner::<A>().await;
        let sender = TestShutdownSender {
            shutdown_tx,
            authority,
            store,
            storage_dir,
            builder,
            adapter: PhantomData,
        };
        (opts, handle, sender)
    }

    async fn build_inner<A>(mut self) -> (A::ConnectionOpts, Handle, ShutdownSender)
    where
        A: Adapter + 'static,
    {
        // Run with VERBOSE=1 for log output.
        if env::var("VERBOSE").is_ok() {
            readyset_tracing::init_test_logging();
        }

        let (query_log_tx, mut query_log_rx) = readyset_query_logger::channel();
        tokio::spawn(async move {
            let mut logger = QueryLogger::new(
                QueryLogMode::Enabled,
                adapter_rewrites::AdapterRewriteParams::new(A::DIALECT),
                A::DIALECT,
                vec![],
                SchemaCatalogHandle::new(),
                None,
            );
            while let Some(event) = query_log_rx.recv().await {
                logger.handle_event(&event).await;
            }
        });
        self.backend_builder = self
            .backend_builder
            .query_log_sender(Some(query_log_tx))
            .query_log_mode(Some(QueryLogMode::Enabled));

        let cdc_url_and_db_name = match self.replicate {
            ReplicationBehavior::None => None,
            ReplicationBehavior::Url(url) => {
                let db_name = UpstreamServers::from_str(&url)
                    .unwrap()
                    .db_name()
                    .unwrap()
                    .to_owned();
                Some((url, db_name))
            }
            ReplicationBehavior::DB(db) => Some((A::upstream_url(&db), db.to_owned())),
            ReplicationBehavior::DefaultURL => {
                let db_name = "noria";
                Some((A::upstream_url(db_name), db_name.to_owned()))
            }
        };

        // Adapter upstream without server replication: derive an upstream URL but do not configure
        // CDC, so the adapter can fall through to upstream (and serve shallow caches) while the
        // server does not snapshot or stream.
        let upstream_only_db = (self.fallback == FallbackBehavior::UpstreamWithoutReplication)
            .then(|| {
                self.upstream_only_db
                    .as_deref()
                    .unwrap_or("noria")
                    .to_owned()
            });
        let upstream_only_url = upstream_only_db.as_deref().map(A::upstream_url);

        if self.recreate_database {
            if let Some((_, db_name)) = &cdc_url_and_db_name {
                A::recreate_database(db_name).await;
            } else if let Some(db_name) = &upstream_only_db {
                A::recreate_database(db_name).await;
            }
        }

        let expr_dialect = match &cdc_url_and_db_name {
            Some((url, _)) => A::make_upstream(url.clone())
                .await
                .map_or(A::EXPR_DIALECT, |upstream| {
                    A::EXPR_DIALECT.with_version(&upstream.version())
                }),
            None => A::EXPR_DIALECT,
        };

        let authority = self.authority.unwrap_or_else(|| {
            Arc::new(Authority::from(LocalAuthority::new_with_store(Arc::new(
                LocalAuthorityStore::new(),
            ))))
        });

        let mut builder = Builder::for_tests();
        let persistence = readyset_server::PersistenceParameters {
            mode: self.durability_mode,
            storage_dir: self.storage_dir_path,
            ..Default::default()
        };
        builder.set_persistence(persistence);
        builder.set_topk(self.topk);
        builder.set_straddled_joins(self.straddled_joins);
        builder.set_pagination(false);
        builder.set_mixed_comparisons(self.mixed_comparisons);
        builder.set_parsing_preset(self.parsing_preset);
        builder.set_dialect(expr_dialect);
        builder.set_upquery_timeout(self.upquery_timeout);
        if let Some(external_addr) = self.external_addr {
            builder.set_external_addr(external_addr);
        }

        if !self.partial {
            builder.disable_partial();
        }

        if let Some((url, _)) = &cdc_url_and_db_name {
            if self.cdc_db_url {
                builder.set_cdc_db_url(url);
            }
            if !self.cdc_db_url || self.fallback == FallbackBehavior::UseReplicationUpstream {
                builder.set_upstream_db_url(url);
            }
        } else if self.fallback == FallbackBehavior::UseReplicationUpstream {
            panic!("Replication must be configured when using fallback");
        }

        if let Some(id) = self.replication_server_id {
            builder.set_replicator_server_id(id);
        } else {
            builder.set_replicator_server_id(unique_server_id());
        }

        builder.set_replication_tables(self.replication_tables);
        builder.set_replication_catalogs(self.replication_catalogs);
        builder.set_require_gtid(self.require_gtid);
        if let Some(interval) = self.replication_lag_interval {
            builder.set_replication_lag_interval(interval);
        }
        builder.set_replication_heartbeat(self.replication_heartbeat);
        if let Some(wait) = self.group_commit_wait {
            builder.set_group_commit_wait(wait);
        }

        let (mut handle, shutdown_tx) = builder.start(authority.clone()).await.unwrap();
        if self.wait_for_backend {
            handle.backend_ready().await;
        }

        let query_status_cache = self.query_status_cache.unwrap_or_else(|| {
            Box::leak(Box::new(
                QueryStatusCache::new().style(self.migration_style),
            ))
        });

        let rewrite_params = handle.adapter_rewrite_params().await.unwrap();
        let url_database: Option<SqlIdentifier> = cdc_url_and_db_name
            .as_ref()
            .map(|(url, _)| url)
            .or(upstream_only_url.as_ref())
            .and_then(|url| UpstreamConfig::from_url(url).ok())
            .and_then(|config| {
                Some(
                    config
                        .preferred_upstream_url()?
                        .connection_db_name()?
                        .into(),
                )
            });
        let (schema_catalog_synchronizer, schema_catalog) =
            SchemaCatalogSynchronizer::new(handle.clone());
        let schema_catalog_synchronizer =
            schema_catalog_synchronizer.with_change_handler(Arc::new(
                QscSchemaChangeAdapter::new(query_status_cache).recovering_inline_literal_caches(
                    InlineLiteralRecovery {
                        schema_catalog: schema_catalog.clone(),
                        parsing_preset: self.parsing_preset,
                        rewrite_params,
                        url_database: url_database.clone(),
                    },
                ),
            ));
        tokio::spawn(schema_catalog_synchronizer.run(shutdown_tx.subscribe()));
        // Give the synchronizer a chance to subscribe to controller events before tests start
        // issuing DDL/DML against the upstream, otherwise early schema updates can be missed.
        scheduler_yield!();

        let auto_increments: Arc<RwLock<HashMap<Relation, AtomicUsize>>> = Arc::default();
        let view_name_cache = SharedCache::new();
        let view_cache = SharedCache::new();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        if matches!(self.migration_style, MigrationStyle::Explicit) {
            let rh = handle.clone();
            let expr_dialect = Dialect::DEFAULT_POSTGRESQL;
            let shutdown_rx = shutdown_tx.subscribe();
            let view_name_cache = view_name_cache.clone();
            tokio::spawn(async move {
                let mut views_synchronizer = ViewsSynchronizer::new(
                    rh,
                    query_status_cache,
                    std::time::Duration::from_secs(1),
                    expr_dialect,
                    view_name_cache.new_local(),
                );
                views_synchronizer.run(shutdown_rx).await
            });
        }

        let adapter_start_time = SystemTime::now();

        let mut backend_shutdown_rx = shutdown_tx.subscribe();

        // backend either has upstream or noria writer
        let cdc_url = cdc_url_and_db_name.as_ref().map(|(f, _)| f.clone());
        let mut cdc_upstream_config = if let Some(f) = &cdc_url {
            UpstreamConfig::from_url(f).expect("valid upstream URL")
        } else if let Some(url) = &upstream_only_url {
            UpstreamConfig::from_url(url).expect("valid upstream URL")
        } else {
            UpstreamConfig::default()
        };
        cdc_upstream_config.replication_heartbeat = self.replication_heartbeat;
        let mut shallow = CacheManager::new(None, None);
        if let Some(percent) = self.shallow_adaptive_max_extra_load_percent {
            shallow.set_adaptive_max_extra_load_percent(percent);
        }
        let shallow = Arc::new(shallow);

        // Replay any persisted caches that keep their literals inline with the current upstream
        // version, mirroring the production adapter startup.
        let cache_ddl = authority
            .cache_ddl_requests()
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|req| CacheDDLRequest {
                dialect: expr_dialect,
                ..req
            })
            .collect();
        recreate_inline_literal_caches(
            query_status_cache,
            schema_catalog.clone(),
            cache_ddl,
            self.parsing_preset,
            rewrite_params,
            url_database,
        )
        .await
        .unwrap();

        let shared_upstream_config = self
            .backend_builder
            .get_upstream_config()
            .cloned()
            .unwrap_or_else(|| Arc::new(RwLock::new(cdc_upstream_config.clone())));
        let shared_upstream_registry = match self.backend_builder.get_upstream_registry() {
            Some(registry) => Arc::clone(registry),
            None => Arc::new(SharedUpstreamRegistry::new(
                shared_upstream_config
                    .read()
                    .await
                    .upstream_servers()
                    .expect("valid upstream list"),
            )),
        };
        self.backend_builder = self
            .backend_builder
            .upstream_registry(Some(Arc::clone(&shared_upstream_registry)));
        let shallow_refresh_pool = if cdc_url.is_some() || upstream_only_url.is_some() {
            Some(ShallowRefreshPool::<A::Upstream>::new(
                &tokio::runtime::Handle::current(),
                Arc::clone(&shared_upstream_config),
                Arc::clone(&shared_upstream_registry),
                100,
            ))
        } else {
            None
        };
        let schema_catalog_clone = schema_catalog.clone();

        // Load the RLS catalog from the upstream when requested, mirroring the adapter binary.
        // Loading synchronously reads the catalog snapshot, so the registry is seeded (and
        // `CREATE CACHE` will see policies) before any connection is served. No-op for
        // non-Postgres upstreams.
        //
        // The catalog owns the poller's shutdown sender; dropping it stops the poller, so it is
        // held alive for the adapter's lifetime (moved into the server task below) to keep
        // catalog polling running.
        let rls_catalogs = match cdc_url.as_deref() {
            Some(url) if self.rls => {
                let rls_config = match self.rls_poll_interval {
                    Some(interval) => {
                        readyset_rls::RlsConfig::default().with_poll_interval(interval)
                    }
                    None => readyset_rls::RlsConfig::default(),
                };
                let verification = ServerCertVerification::from(&cdc_upstream_config)
                    .await
                    .expect("RLS bootstrap TLS config");
                RlsCatalog::load(
                    url,
                    None,
                    verification,
                    rls_config,
                    Arc::clone(&shallow),
                    query_status_cache,
                )
                .await
                .unwrap_or_else(|e| panic!("RLS bootstrap failed in test harness: {e}"))
                .map(|catalog| {
                    Arc::new(RlsCatalogs::new(
                        catalog,
                        Arc::clone(&shared_upstream_config),
                        rls_config,
                    ))
                })
            }
            _ => None,
        };

        // Replay any persisted shallow caches, mirroring the production adapter startup.
        let shallow_ddl = authority
            .shallow_cache_ddl_requests()
            .await
            .unwrap_or_default();
        recreate_shallow_caches(
            shallow.clone(),
            query_status_cache,
            shallow_ddl,
            self.parsing_preset,
            rewrite_params,
            self.backend_builder.get_default_ttl_ms(),
            self.backend_builder.get_default_coalesce_ms(),
            self.backend_builder.get_cache_mode(),
            rls_catalogs.clone(),
        )
        .await
        .unwrap();

        let shallow_for_schema = Arc::clone(&shallow);

        let auth_cache = AuthCache::new();
        auth_cache.populate(
            &self
                .backend_builder
                .get_users()
                .read()
                .iter()
                .map(|(user, credentials)| {
                    (
                        user.clone(),
                        readyset_mysql::user_passwords(credentials.clone()),
                    )
                })
                .collect(),
        );
        // Wire the fast-auth cache to the allowed-users handle so runtime `ALTER READYSET ... USER`
        // mutations refresh it, mirroring the adapter binary. The handle is shared, so this is the
        // same map the backend authenticates against and the `readyset.users` vrel reads.
        if let Some(sync) = A::users_sync(&auth_cache) {
            self.backend_builder.get_users().set_users_sync(sync);
        }
        let users_for_schema = Arc::clone(self.backend_builder.get_users());

        // Mirror the adapter binary's cache-ACL wiring: with authentication on and an
        // upstream to probe, spawn the freshness worker beside the refresh pool.
        let cache_acl = if self.backend_builder.get_require_authentication()
            && (cdc_url.is_some() || upstream_only_url.is_some())
        {
            let matrix = Arc::new(AclMatrix::default());
            let (lifecycle_tx, lifecycle_rx) = tokio::sync::mpsc::unbounded_channel();
            let (demand_tx, demand_rx) = tokio::sync::mpsc::channel(ACL_QUEUE_CAPACITY);
            tokio::spawn(
                AclWorker::<A::Upstream>::new(
                    Arc::clone(&matrix),
                    lifecycle_rx,
                    demand_rx,
                    Arc::clone(self.backend_builder.get_users()),
                    Arc::clone(&shared_upstream_config),
                    Arc::clone(&shallow),
                    self.cache_acl_refresh_interval
                        .unwrap_or(Duration::from_secs(300)),
                )
                .run(),
            );
            AclHandle::new(matrix, lifecycle_tx, demand_tx)
        } else {
            AclHandle::disabled()
        };

        let stored = if self.load_stored_upstream_servers {
            authority
                .load_upstream_servers()
                .await
                .expect("Authority is readable")
        } else {
            None
        };
        if let Some(stored) = stored {
            let parse = |list: Option<RedactedString>| {
                list.map(|list| list.parse::<UpstreamServers>().expect("stored list parses"))
            };
            let upstream = parse(stored.upstream_db_url);
            let mut config = shared_upstream_config.write().await;
            config.upstream_db_url = upstream
                .clone()
                .map(UpstreamServers::into_vec)
                .unwrap_or_default();
            config.cdc_db_url = parse(stored.cdc_db_url)
                .map(UpstreamServers::into_vec)
                .unwrap_or_default();
            shared_upstream_registry.replace(upstream);
        }

        if let Some(interval) = self.upstream_health_interval {
            tokio::spawn(
                UpstreamHealthMonitor::new(
                    Arc::clone(&shared_upstream_config),
                    Arc::clone(&shared_upstream_registry),
                    interval,
                    shutdown_tx.subscribe(),
                    A::Handler::session_defaults_query(),
                )
                .run(),
            );
        }

        tokio::spawn(async move {
            // Keep the RLS catalogs alive for the server's lifetime: they
            // own the pollers' shutdown senders, so dropping them would stop catalog
            // polling. They are released (pollers stop) when this task ends.
            let _rls_catalogs = rls_catalogs.clone();
            let controller = ReadySetHandle::new(authority.clone()).await;
            let readyset_schema = ReadysetSchema::init(
                "readyset",
                A::DIALECT,
                &shallow_for_schema,
                controller,
                &(),
                users_for_schema.clone(),
                Arc::new(AclCacheGrants {
                    acl: cache_acl.clone(),
                    users: users_for_schema,
                    shallow: Arc::clone(&shallow_for_schema) as _,
                }),
                Arc::new(readyset_adapter::AdapterUpstreamServers {
                    config: Arc::clone(&shared_upstream_config),
                    registry: Arc::clone(&shared_upstream_registry),
                }),
            )
            .unwrap();
            let backend_shutdown_rx_connection = backend_shutdown_rx.clone();
            let connection_tracking: Arc<SkipSet<ConnectionInfo>> = Arc::default();
            let connection_fut = async move {
                loop {
                    let (s, _) = listener.accept().await.unwrap();
                    let backend_builder = self.backend_builder.clone();
                    let auto_increments = auto_increments.clone();

                    let upstream_url = match shared_upstream_config
                        .read()
                        .await
                        .preferred_upstream_server()
                    {
                        Some(server) => Some(server.raw_url().0.clone()),
                        None => cdc_url.clone(),
                    };
                    // Probe the upstream for system properties; an unreachable upstream falls
                    // back to the defaults below.
                    let mut cdc_upstream = match &upstream_url {
                        Some(url) => A::make_upstream(url.clone()).await,
                        None => None,
                    };
                    let sys_props = if let Some(cdc_upstream) = &mut cdc_upstream {
                        UpstreamSystemProperties {
                            search_path: cdc_upstream.schema_search_path().await.unwrap(),
                            timezone: parse_upstream_timezone(
                                &cdc_upstream.timezone_name().await.unwrap(),
                            ),
                            lower_case_database_names: cdc_upstream
                                .lower_case_database_names()
                                .await
                                .unwrap(),
                            lower_case_table_names: cdc_upstream
                                .lower_case_table_names()
                                .await
                                .unwrap(),
                            db_version: cdc_upstream.version(),
                            group_concat_max_len: cdc_upstream
                                .group_concat_max_len()
                                .await
                                .unwrap(),
                            server_default_collation: cdc_upstream
                                .server_default_collation()
                                .await
                                .unwrap(),
                            max_allowed_packet: cdc_upstream.max_allowed_packet().await.unwrap(),
                            wait_timeout: cdc_upstream.wait_timeout().await.unwrap(),
                            interactive_timeout: cdc_upstream.interactive_timeout().await.unwrap(),
                        }
                    } else {
                        UpstreamSystemProperties {
                            search_path: UpstreamConfig::default().default_schema_search_path(),
                            timezone: parse_upstream_timezone(
                                &UpstreamConfig::default().default_timezone_name(),
                            ),
                            ..Default::default()
                        }
                    };

                    let enable_fallback = upstream_url.is_some()
                        && !matches!(self.fallback, FallbackBehavior::NoFallback);
                    drop(cdc_upstream);

                    init_system_props(&sys_props);

                    let mut rh = ReadySetHandle::new(authority.clone()).await;
                    let adapter_rewrite_params = rh.adapter_rewrite_params().await.unwrap();
                    let noria = NoriaConnector::new(
                        rh.clone(),
                        auto_increments,
                        view_name_cache.new_local(),
                        view_cache.new_local(),
                        expr_dialect,
                        A::DIALECT,
                        sys_props.search_path,
                        adapter_rewrite_params,
                    )
                    .await;

                    let status_reporter = ReadySetStatusReporter::new(
                        cdc_upstream_config.clone(),
                        Some(Arc::clone(&shared_upstream_registry)),
                        Some(rh),
                        Default::default(),
                        authority.clone(),
                        Vec::new(),
                        std::path::Path::new("/"),
                    );
                    let mut backend_builder = backend_builder
                        .dialect(A::DIALECT)
                        .migration_mode(self.migration_mode)
                        .parsing_preset(self.parsing_preset)
                        .cache_acl(cache_acl.clone())
                        .connections(Arc::clone(&connection_tracking))
                        .client_addr(s.peer_addr().unwrap())
                        .readyset_schema(Arc::clone(&readyset_schema));
                    if enable_fallback && backend_builder.get_upstream_config().is_none() {
                        // Lists from the Authority are shared, as in the adapter binary, so an
                        // edit on one connection shows on every connection.
                        if self.load_stored_upstream_servers {
                            backend_builder = backend_builder
                                .upstream_config(Some(Arc::clone(&shared_upstream_config)));
                        } else if let Some(url) = &upstream_url {
                            backend_builder =
                                backend_builder.upstream_config(Some(Arc::new(RwLock::new(
                                    UpstreamConfig::from_url(url).expect("valid upstream URL"),
                                ))));
                        }
                    }
                    let backend = backend_builder
                        .build(
                            noria,
                            authority.clone(),
                            query_status_cache,
                            schema_catalog_clone.clone(),
                            status_reporter,
                            adapter_start_time,
                            shallow.clone(),
                            rls_catalogs.clone(),
                            shallow_refresh_pool.clone(),
                        )
                        .await;

                    let auth_plugin = self.auth_plugin;
                    let auth_cache = auth_cache.clone();
                    let mut backend_shutdown_rx_clone = backend_shutdown_rx_connection.clone();
                    tokio::spawn(async move {
                        tokio::select! {
                            biased;
                            _ = backend_shutdown_rx_clone.recv() => {},
                            _ = A::run_backend(backend, s, auth_plugin, auth_cache) => {},
                        }
                    });
                }
            };

            tokio::select! {
                biased;
                _ = backend_shutdown_rx.recv() => {},
                _ = connection_fut => {},
            }
        });

        (
            A::connection_opts_with_port(
                cdc_url_and_db_name
                    .as_ref()
                    .map(|(_, db)| db.as_str())
                    .or(upstream_only_db.as_deref()),
                addr.port(),
            ),
            handle,
            shutdown_tx,
        )
    }
}

fn new_local_authority(store: &Arc<LocalAuthorityStore>) -> Arc<Authority> {
    Arc::new(Authority::from(LocalAuthority::new_with_store(Arc::clone(
        store,
    ))))
}

pub struct TestShutdownSender<A> {
    shutdown_tx: ShutdownSender,
    authority: Arc<Authority>,
    store: Option<Arc<LocalAuthorityStore>>,
    storage_dir: Option<TempDir>,
    builder: TestBuilder,
    adapter: PhantomData<A>,
}

impl<A> TestShutdownSender<A>
where
    A: Adapter + 'static,
{
    pub async fn shutdown(self) {
        self.shutdown_tx.shutdown().await;
    }

    pub fn subscribe(&self) -> ShutdownReceiver {
        self.shutdown_tx.subscribe()
    }

    /// The builder that a restart uses.
    pub fn builder_mut(&mut self) -> &mut TestBuilder {
        &mut self.builder
    }

    /// Restart using the same storage directory to simulate a restart with recovery.
    ///
    /// Block until all references to the authority are dropped and the next Readyset instance is
    /// online.
    pub async fn restart(self, handle: Handle) -> (A::ConnectionOpts, Handle, Self) {
        self.restart_inner(handle, false).await
    }

    /// Restart using a new storage directory to simulate a format and restart.
    ///
    /// Block until all references to the authority are dropped and the next Readyset instance is
    /// online.
    pub async fn restart_clean(self, handle: Handle) -> (A::ConnectionOpts, Handle, Self) {
        self.restart_inner(handle, true).await
    }

    async fn restart_inner(
        mut self,
        handle: Handle,
        clean: bool,
    ) -> (A::ConnectionOpts, Handle, Self) {
        let store = self.store.take().expect(
            "restart requires the builder-managed authority; drop the explicit `.authority(..)`",
        );
        assert_matches!(
            self.builder.durability_mode,
            DurabilityMode::Permanent,
            "restart requires `DurabilityMode::Permanent` to keep base tables across boots"
        );
        assert!(
            !clean || self.storage_dir.is_some(),
            "restart_clean requires the builder-managed storage dir; drop the explicit \
             `.storage_dir_path(..)`"
        );

        self.shutdown_tx.shutdown().await;
        drop(handle);

        eventually! {
            message: "authority still referenced; drop clones of it before restarting".to_string(),
            { Arc::strong_count(&self.authority) == 1 }
        };
        drop(self.authority);

        let (store, storage_dir) = if clean {
            let dir = TempDir::new().unwrap();
            (Arc::new(LocalAuthorityStore::new()), Some(dir))
        } else {
            (store, self.storage_dir)
        };

        let authority = new_local_authority(&store);
        let mut builder = self.builder.clone();
        builder.authority = Some(Arc::clone(&authority));
        if let Some(dir) = &storage_dir {
            builder.storage_dir_path = Some(dir.path().to_path_buf());
        }

        let (opts, mut handle, shutdown_tx) = builder.build_inner::<A>().await;
        if !matches!(self.builder.replicate, ReplicationBehavior::None) {
            eventually! {
                let status = handle.status().await;
                status.is_ok_and(|status| status.current_status == CurrentStatus::Online)
            }
        }

        let sender = TestShutdownSender {
            shutdown_tx,
            authority,
            store: Some(store),
            storage_dir,
            builder: self.builder,
            adapter: self.adapter,
        };
        (opts, handle, sender)
    }
}

#[derive(Debug)]
pub struct ExplainCreateCacheResult {
    pub rewritten_query: String,
    pub supported: String,
}

pub async fn explain_create_cache(
    query: &str,
    conn: &mut DatabaseConnection,
) -> ExplainCreateCacheResult {
    let row = conn
        .simple_query(&format!("EXPLAIN CREATE CACHE FROM {query}"))
        .await
        .unwrap()
        .into_iter()
        .get_single_row()
        .unwrap();

    ExplainCreateCacheResult {
        rewritten_query: row.get(1).unwrap(),
        supported: row.get(2).unwrap(),
    }
}

/// Retrieves where the query executed by parsing the row returned by EXPLAIN LAST STATEMENT.
pub async fn explain_last_statement(conn: &mut DatabaseConnection) -> QueryInfo {
    let row = conn
        .simple_query("EXPLAIN LAST STATEMENT")
        .await
        .unwrap()
        .into_iter()
        .get_single_row()
        .unwrap();

    let destination = row.get(0).unwrap().parse::<QueryDestination>().unwrap();

    QueryInfo {
        destination,
        reason: row.get(1).unwrap(),
    }
}
