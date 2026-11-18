use std::env;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use database_utils::{DatabaseURL, ReplicationServerId, UpstreamConfig as Config};
#[cfg(feature = "failure_injection")]
use fail::FailScenario;
use futures::FutureExt;
use itertools::Itertools;
use mysql_async::prelude::Queryable;
use mysql_time::MySqlTime;
use rand::distr::Alphanumeric;
use rand::{RngExt, SeedableRng};
use readyset_client::consensus::{Authority, LocalAuthority, LocalAuthorityStore};
use readyset_client::recipe::changelist::{Change, ChangeList, CreateCache};
use readyset_client::ReadySetHandle;
#[cfg(feature = "failure_injection")]
use readyset_client::TableStatus;
use readyset_data::{Collation, DfValue, Dialect, TimestampTz, TinyText};
use readyset_errors::{internal, internal_err, ReadySetError, ReadySetResult};
use readyset_server::Builder;
use readyset_server::NodeIndex;
use readyset_sql::ast::{
    ColumnConstraint, NonReplicatedRelation, NotReplicatedReason, Relation, SqlIdentifier,
    TableExprInner,
};
use readyset_sql_parsing::{parse_select, ParsingPreset};
use readyset_telemetry_reporter::{TelemetryEvent, TelemetryInitializer, TelemetrySender};
#[cfg(feature = "failure_injection")]
use readyset_util::failpoints;
use readyset_util::shutdown::ShutdownSender;
use readyset_util::{eventually, retry_with_exponential_backoff};
use replication_offset::postgres::{Lsn, PostgresPosition, WRITE_MARKER_PREFIX};
use replication_offset::{WritePosition, WriteWait};
use replicators::table_filter::TableFilter;
use replicators::write_watermark::WriteWatermark;
use replicators::{
    replication_slot_name, ControllerMessage, ControllerMessageDiscriminants, NoriaAdapter,
    ReplicatorMessage,
};
use test_utils::{tags, upstream};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tokio_postgres::error::SqlState;
#[cfg(feature = "failure_injection")]
use tracing::info;
use tracing::{debug, error, trace};

// Postgres does not accept MySQL escapes, so rename the table before the query
const PGSQL_RENAME: (&str, &str) = ("`groups`", "groups");

const CREATE_SCHEMA: &str = "
    DROP TABLE IF EXISTS `groups` CASCADE;
    DROP VIEW IF EXISTS noria_view;
    CREATE TABLE `groups` (
        id int NOT NULL PRIMARY KEY,
        string varchar(20),
        bignum int
    );
    CREATE VIEW noria_view AS SELECT id,string,bignum FROM `groups` ORDER BY id ASC";

const POPULATE_SCHEMA: &str =
    "INSERT INTO `groups` VALUES (1, 'abc', 2), (2, 'bcd', 3), (3, NULL, NULL), (40, 'xyz', 4)";

/// A convenience init to convert 3 character byte slice to TinyText noria type
const fn tiny<const N: usize>(text: &[u8; N]) -> DfValue {
    DfValue::TinyText(TinyText::from_arr(text))
}

const SNAPSHOT_RESULT: &[&[DfValue]] = &[
    &[DfValue::Int(1), tiny(b"abc"), DfValue::Int(2)],
    &[DfValue::Int(2), tiny(b"bcd"), DfValue::Int(3)],
    &[DfValue::Int(3), DfValue::None, DfValue::None],
    &[DfValue::Int(40), tiny(b"xyz"), DfValue::Int(4)],
];

const TESTS: &[(&str, &str, &[&[DfValue]])] = &[
    (
        "Test UPDATE key column replication",
        "UPDATE `groups` SET id=id+10",
        &[
            &[DfValue::Int(11), tiny(b"abc"), DfValue::Int(2)],
            &[DfValue::Int(12), tiny(b"bcd"), DfValue::Int(3)],
            &[DfValue::Int(13), DfValue::None, DfValue::None],
            &[DfValue::Int(50), tiny(b"xyz"), DfValue::Int(4)],
        ],
    ),
    (
        "Test DELETE replication",
        "DELETE FROM `groups` WHERE string='bcd'",
        &[
            &[DfValue::Int(11), tiny(b"abc"), DfValue::Int(2)],
            &[DfValue::Int(13), DfValue::None, DfValue::None],
            &[DfValue::Int(50), tiny(b"xyz"), DfValue::Int(4)],
        ],
    ),
    (
        "Test INSERT replication",
        "INSERT INTO `groups` VALUES (1, 'abc', 2), (2, 'bcd', 3), (40, 'xyz', 4)",
        &[
            &[DfValue::Int(1), tiny(b"abc"), DfValue::Int(2)],
            &[DfValue::Int(2), tiny(b"bcd"), DfValue::Int(3)],
            &[DfValue::Int(11), tiny(b"abc"), DfValue::Int(2)],
            &[DfValue::Int(13), DfValue::None, DfValue::None],
            &[DfValue::Int(40), tiny(b"xyz"), DfValue::Int(4)],
            &[DfValue::Int(50), tiny(b"xyz"), DfValue::Int(4)],
        ],
    ),
    (
        "Test UPDATE non-key column replication",
        "UPDATE `groups` SET bignum=id+10",
        &[
            &[DfValue::Int(1), tiny(b"abc"), DfValue::Int(11)],
            &[DfValue::Int(2), tiny(b"bcd"), DfValue::Int(12)],
            &[DfValue::Int(11), tiny(b"abc"), DfValue::Int(21)],
            &[DfValue::Int(13), DfValue::None, DfValue::Int(23)],
            &[DfValue::Int(40), tiny(b"xyz"), DfValue::Int(50)],
            &[DfValue::Int(50), tiny(b"xyz"), DfValue::Int(60)],
        ],
    ),
];

/// Test query we issue after replicator disconnect
const DISCONNECT_QUERY: &str = "INSERT INTO `groups` VALUES (3, 'abc', 2), (5, 'xyz', 4)";
/// Test result after replicator reconnects and catches up
const RECONNECT_RESULT: &[&[DfValue]] = &[
    &[DfValue::Int(1), tiny(b"abc"), DfValue::Int(11)],
    &[DfValue::Int(2), tiny(b"bcd"), DfValue::Int(12)],
    &[DfValue::Int(3), tiny(b"abc"), DfValue::Int(2)],
    &[DfValue::Int(5), tiny(b"xyz"), DfValue::Int(4)],
    &[DfValue::Int(11), tiny(b"abc"), DfValue::Int(21)],
    &[DfValue::Int(13), DfValue::None, DfValue::Int(23)],
    &[DfValue::Int(40), tiny(b"xyz"), DfValue::Int(50)],
    &[DfValue::Int(50), tiny(b"xyz"), DfValue::Int(60)],
];

/// Channel used to receive notifications from the replicator. Contains the receiver since the
/// replicator takes a reference to the sender.
struct TestChannel(UnboundedReceiver<ControllerMessage>);

impl TestChannel {
    /// Creates a new mock controller channel. Also returns a static reference to the sender so
    /// that it can be moved into tokio::spawn.
    pub fn new() -> (&'static mut UnboundedSender<ControllerMessage>, Self) {
        let (controller_tx, controller_rx) = tokio::sync::mpsc::unbounded_channel();
        let controller_tx = Box::leak(Box::new(controller_tx));
        (controller_tx, Self(controller_rx))
    }

    /// Returns after receiving `ControllerMessage::SnapshotDone`. Errors on receiving any other
    /// message, which should not happen if this is called when waiting for snapshotting to
    /// complete. Will timeout after the duration specified by the SNAPSHOT_TIMEOUT_MS
    /// environment variable (defaults to 60 seconds).
    async fn snapshot_completed(&mut self) -> ReadySetResult<()> {
        self.wait_for_controller_messages(
            &[ControllerMessageDiscriminants::SnapshotDone],
            &[ControllerMessageDiscriminants::SnapshotStarting],
        )
        .await
    }

    /// Wait for one of an arbitrary set of controller messages, ignore another arbitrary set, and
    /// error on any others.
    async fn wait_for_controller_messages(
        &mut self,
        wait_for: &[ControllerMessageDiscriminants],
        ignore: &[ControllerMessageDiscriminants],
    ) -> ReadySetResult<()> {
        let timeout_ms = std::env::var("SNAPSHOT_TIMEOUT_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(120000);

        loop {
            let msg =
                tokio::time::timeout(std::time::Duration::from_millis(timeout_ms), self.0.recv())
                    .await
                    .map_err(|_| {
                        internal_err!(
                    "Exceeded timeout of SNAPSHOT_TIMEOUT_MS={} waiting for snapshot to complete",
                    timeout_ms
                )
                    })?
                    .ok_or_else(|| internal_err!("Did not receive snapshot controller message"))?;

            let discriminant: ControllerMessageDiscriminants = (&msg).into();
            if wait_for.contains(&discriminant) {
                return Ok(());
            }
            if ignore.contains(&discriminant) {
                continue;
            }
            if let ControllerMessage::UnrecoverableError(e) = msg {
                return Err(e);
            }
            internal!("Unexpected controller message while waiting for snapshot: {msg:?}")
        }
    }
}

struct TestHandle {
    url: String,
    dialect: Dialect,
    noria: readyset_server::Handle,
    authority: Arc<Authority>,
    // We spin a whole runtime for the replication task because the tokio postgres
    // connection spawns a background task we can only terminate by dropping the runtime
    replication_rt: Option<tokio::runtime::Runtime>,
    controller_rx: Option<TestChannel>,
    replicator_tx: Option<UnboundedSender<ReplicatorMessage>>,
    write_watermark: WriteWatermark,
}

impl Drop for TestHandle {
    fn drop(&mut self) {
        if let Some(rt) = self.replication_rt.take() {
            rt.shutdown_background();
        }
    }
}

/// A replicator of a catalog other than the URL's, which stops when dropped.
struct CatalogReplicator {
    rt: Option<tokio::runtime::Runtime>,
    controller_rx: TestChannel,
    _replicator_tx: UnboundedSender<ReplicatorMessage>,
}

impl Drop for CatalogReplicator {
    fn drop(&mut self) {
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }
}

enum DbConnection {
    MySQL(mysql_async::Conn),
    PostgreSQL(
        tokio_postgres::Client,
        tokio::task::JoinHandle<ReadySetResult<()>>,
    ),
}

impl DbConnection {
    async fn connect(url: &str) -> ReadySetResult<Self> {
        if url.starts_with("mysql") {
            let opts: mysql_async::Opts = url.parse().unwrap();
            let test_db_name = opts.db_name().unwrap();
            let no_db_opts = mysql_async::OptsBuilder::from_opts(opts.clone())
                .db_name::<String>(None)
                .prefer_socket(false);

            // First, connect without a db
            let mut client = retry_with_exponential_backoff!(
                { mysql_async::Conn::new(no_db_opts.clone()).await },
                retries: 10,
                delay: 100,
                backoff: 2,
            )
            .unwrap();

            // Then drop and recreate the test db
            client
                .query_drop(format!("DROP SCHEMA IF EXISTS {test_db_name};"))
                .await?;
            client
                .query_drop(format!("CREATE SCHEMA {test_db_name};"))
                .await?;

            // Then switch to the test db
            client.query_drop(format!("USE {test_db_name};")).await?;

            Ok(DbConnection::MySQL(client))
        } else if url.starts_with("postgresql") {
            let opts = tokio_postgres::Config::from_str(url)?;

            // Drop and recreate the test db
            {
                let test_db_name = opts.get_dbname().unwrap();
                let mut no_db_opts = opts.clone();
                no_db_opts.dbname("postgres");
                let (no_db_client, conn) = no_db_opts.connect(tokio_postgres::NoTls).await?;
                tokio::spawn(conn);

                loop {
                    match no_db_client
                        .simple_query(&format!("DROP DATABASE IF EXISTS {test_db_name}"))
                        .await
                    {
                        Ok(_) => break,
                        Err(e) => {
                            if let Some(db_err) = e.as_db_error() {
                                if *db_err.code() == SqlState::OBJECT_IN_USE {
                                    debug!(
                                        "Waiting for database \"{test_db_name}\" to not be in use"
                                    );
                                    sleep(Duration::from_millis(100)).await;
                                    continue;
                                }
                            }
                            return Err(e.into());
                        }
                    };
                }
                no_db_client
                    .simple_query(&format!("CREATE DATABASE {test_db_name}"))
                    .await?;
            }

            let (client, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls)
                .await
                .unwrap();
            let connection_handle = tokio::spawn(async move { conn.await.map_err(Into::into) });
            client
                .simple_query(&format!(
                    "CREATE SCHEMA IF NOT EXISTS {}",
                    opts.get_dbname().unwrap()
                ))
                .await?;
            Ok(DbConnection::PostgreSQL(client, connection_handle))
        } else {
            unimplemented!()
        }
    }

    async fn query(&mut self, query: &str) -> ReadySetResult<()> {
        match self {
            DbConnection::MySQL(c) => {
                c.query_drop(query).await?;
            }
            DbConnection::PostgreSQL(c, _) => {
                let query = query.replace(PGSQL_RENAME.0, PGSQL_RENAME.1);
                c.simple_query(query.as_str()).await?;
            }
        }
        Ok(())
    }

    async fn stop(self) {
        match self {
            DbConnection::MySQL(_) => {}
            DbConnection::PostgreSQL(_, h) => {
                h.abort();
                let _ = h.await;
            }
        }
    }
}

fn sql_dialect_from_url(url: &str) -> readyset_sql::Dialect {
    DatabaseURL::from_str(url).unwrap().database_type().into()
}

fn data_dialect_from_url(url: &str) -> Dialect {
    match sql_dialect_from_url(url) {
        readyset_sql::Dialect::PostgreSQL => Dialect::DEFAULT_POSTGRESQL,
        readyset_sql::Dialect::MySQL => Dialect::DEFAULT_MYSQL,
    }
}

impl TestHandle {
    async fn start_noria(
        url: String,
        config: Option<Config>,
    ) -> ReadySetResult<(TestHandle, ShutdownSender)> {
        let mut builder = Builder::for_tests();
        builder.set_dialect(sql_dialect_from_url(&url));
        Self::start_noria_with_builder(url, config, builder).await
    }

    async fn start_noria_with_builder(
        url: String,
        config: Option<Config>,
        builder: Builder,
    ) -> ReadySetResult<(TestHandle, ShutdownSender)> {
        let authority_store = Arc::new(LocalAuthorityStore::new());
        let authority = Arc::new(Authority::from(LocalAuthority::new_with_store(
            authority_store,
        )));
        TestHandle::start_with_authority(url, authority, config, builder).await
    }

    async fn start_with_authority(
        url: String,
        authority: Arc<Authority>,
        config: Option<Config>,
        mut builder: Builder,
    ) -> ReadySetResult<(TestHandle, ShutdownSender)> {
        readyset_tracing::init_test_logging();

        let persistence = readyset_server::PersistenceParameters {
            mode: readyset_server::DurabilityMode::DeleteOnExit,
            ..Default::default()
        };
        builder.set_persistence(persistence);

        let parsing_preset = builder.parsing_preset;
        let telemetry_sender = builder.telemetry.clone();
        let (noria, shutdown_tx) = builder.start(Arc::clone(&authority)).await.unwrap();

        let dialect = data_dialect_from_url(&url);
        let mut handle = TestHandle {
            url,
            dialect,
            noria,
            authority,
            replication_rt: None,
            controller_rx: None,
            replicator_tx: None,
            write_watermark: WriteWatermark::default(),
        };
        handle.replicator_tx = Some(
            handle
                .start_repl(config, telemetry_sender, true, parsing_preset)
                .await?,
        );

        Ok((handle, shutdown_tx))
    }

    async fn controller(&self) -> ReadySetHandle {
        ReadySetHandle::new(Arc::clone(&self.authority)).await
    }

    async fn stop(mut self) {
        self.stop_repl().await;
    }

    async fn stop_repl(&mut self) {
        if let Some(rt) = self.replication_rt.take() {
            rt.shutdown_background();
        }
    }

    async fn start_repl(
        &mut self,
        config: Option<Config>,
        telemetry_sender: TelemetrySender,
        server_startup: bool,
        parsing_preset: ParsingPreset,
    ) -> ReadySetResult<tokio::sync::mpsc::UnboundedSender<ReplicatorMessage>> {
        let url = self.url.clone();
        let (runtime, controller_rx, replicator_tx) = self
            .spawn_repl(
                &url,
                None,
                config,
                telemetry_sender,
                server_startup,
                parsing_preset,
            )
            .await?;
        self.controller_rx = Some(controller_rx);
        if let Some(rt) = self.replication_rt.replace(runtime) {
            rt.shutdown_background();
        }
        Ok(replicator_tx)
    }

    /// Start a replicator from `url` that puts relations in `catalog`.
    async fn start_catalog_repl(
        &self,
        url: &str,
        catalog: &str,
        config: Option<Config>,
        server_startup: bool,
    ) -> ReadySetResult<CatalogReplicator> {
        let (runtime, controller_rx, replicator_tx) = self
            .spawn_repl(
                url,
                Some(catalog.into()),
                config,
                TelemetrySender::new_no_op(),
                server_startup,
                ParsingPreset::for_tests(),
            )
            .await?;
        Ok(CatalogReplicator {
            rt: Some(runtime),
            controller_rx,
            _replicator_tx: replicator_tx,
        })
    }

    /// Start a replicator from `url` that puts relations in `catalog`, on a new runtime.
    async fn spawn_repl(
        &self,
        url: &str,
        catalog: Option<SqlIdentifier>,
        config: Option<Config>,
        telemetry_sender: TelemetrySender,
        server_startup: bool,
        parsing_preset: ParsingPreset,
    ) -> ReadySetResult<(
        tokio::runtime::Runtime,
        TestChannel,
        UnboundedSender<ReplicatorMessage>,
    )> {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let controller = ReadySetHandle::new(Arc::clone(&self.authority)).await;

        let (controller_tx, controller_rx) = TestChannel::new();
        let (replicator_tx, mut replicator_rx): (
            UnboundedSender<ReplicatorMessage>,
            UnboundedReceiver<ReplicatorMessage>,
        ) = tokio::sync::mpsc::unbounded_channel();
        let (replication_tables, replication_tables_ignore) = if let Some(config) = &config {
            (
                config.replication_tables.as_deref(),
                config.replication_tables_ignore.as_deref(),
            )
        } else {
            (None, None)
        };
        let upstream_db_url = vec![url.parse().unwrap()];
        let cdc_db_url = vec![url.parse().unwrap()];
        let url: DatabaseURL = url.parse().unwrap();
        let mut table_filter = TableFilter::try_new(
            url.dialect(),
            replication_tables,
            replication_tables_ignore,
            match url.dialect() {
                readyset_sql::Dialect::MySQL => url.db_name(),
                readyset_sql::Dialect::PostgreSQL => None,
            },
        )?;
        let config = Config {
            upstream_db_url,
            cdc_db_url,
            ..config.unwrap_or_default()
        };
        let snapshot_permits = Arc::new(Semaphore::new(config.max_parallel_snapshot_tables()));
        let write_watermark = self.write_watermark.clone();
        runtime.spawn(async move {
            let Err(error) = NoriaAdapter::start(
                controller,
                &config,
                &url,
                catalog,
                &mut table_filter,
                controller_tx,
                &mut replicator_rx,
                telemetry_sender,
                server_startup,
                false, // disable statement logging in tests
                parsing_preset,
                tokio::sync::mpsc::unbounded_channel().0, // sink; we don't care
                Arc::new(RwLock::new(None)),
                write_watermark,
                &std::sync::atomic::AtomicBool::new(false),
                &snapshot_permits,
            )
            .await;
            error!(%error, "Error in replicator");
            let _ = controller_tx.send(ControllerMessage::UnrecoverableError(error));
        });

        // keep at least one sender open
        let replicator_tx_clone = replicator_tx.clone();
        runtime.spawn(async move {
            loop {
                sleep(Duration::from_secs(1)).await;
                if replicator_tx_clone.is_closed() {
                    break;
                }
            }
        });

        Ok((runtime, controller_rx, replicator_tx))
    }

    async fn get_results(
        &mut self,
        view_name: &str,
        expected_results: &[&[DfValue]],
    ) -> ReadySetResult<Vec<Vec<DfValue>>> {
        self.get_catalog_results(None, view_name, expected_results)
            .await
    }

    /// Wait for the rows of `public.<view_name>` in `catalog` to be `expected_results`.
    async fn get_catalog_results(
        &mut self,
        catalog: Option<&str>,
        view_name: &str,
        expected_results: &[&[DfValue]],
    ) -> ReadySetResult<Vec<Vec<DfValue>>> {
        eventually! {
            attempts: 40,
            sleep: Duration::from_millis(500),
            run_test: {
                self.get_results_inner(catalog, view_name).await
            },
            then_assert: |res| {
                let res = res.unwrap();
                assert_eq!(res, expected_results);
                Ok(res)
            }
        }
    }

    async fn get_results_inner(
        &mut self,
        catalog: Option<&str>,
        view_name: &str,
    ) -> ReadySetResult<Vec<Vec<DfValue>>> {
        let query_name = match catalog {
            Some(catalog) => format!("q_{catalog}_{view_name}"),
            None => format!("q_{view_name}"),
        };
        let select_stmt = format!("SELECT * FROM public.{view_name}");
        let mut statement = parse_select(readyset_sql::Dialect::MySQL, select_stmt).unwrap();
        if let TableExprInner::Table(table) = &mut statement.tables[0].inner {
            table.catalog = catalog.map(Into::into);
        }
        self.controller()
            .await
            .extend_recipe(ChangeList::from_changes(
                vec![
                    Change::Drop {
                        name: Relation::new(Some("public".into()), query_name.clone().into()),
                        if_exists: true,
                    },
                    Change::CreateCache(CreateCache {
                        name: Some(Relation::new(
                            Some("public".into()),
                            query_name.clone().into(),
                        )),
                        statement: Box::new(statement),
                        trx_cache_policy: readyset_sql::ast::TrxCachePolicy::Never,
                        schema_generation_used: None,
                        topk_buffer_multiplier: None,
                    }),
                ],
                self.dialect,
            ))
            .await?;
        let mut getter = self
            .controller()
            .await
            .view(Relation::new(Some("public".into()), query_name.into()))
            .await?
            .into_reader_handle()
            .unwrap();
        let results = getter.lookup(&[0.into()], Dialect::DEFAULT_MYSQL).await?;
        let mut results = results.into_vec();
        results.sort(); // Simple `lookup` does not sort the results, so we just sort them ourselves
        Ok(results)
    }

    async fn assert_table_exists(&mut self, schema: &str, name: &str) {
        self.noria
            .table(Relation::new(Some(schema.into()), name.into()))
            .await
            .unwrap();
    }

    async fn assert_table_missing(&mut self, schema: &str, name: &str) {
        self.noria
            .table(Relation::new(Some(schema.into()), name.into()))
            .await
            .unwrap_err();
    }
}

macro_rules! check_results {
    ($ctx:ident, $view:expr, $test_name:expr, $expected_results:expr $(,)?) => {
        let expected_results: &[&[DfValue]] = $expected_results;
        let result = $ctx.get_results($view, expected_results).await.unwrap();
        let result_slices = result
            .iter()
            .map(|row| row.as_slice())
            .collect::<Vec<&[DfValue]>>();
        pretty_assertions::assert_eq!(
            expected_results,
            result_slices.as_slice(),
            "test {} failed",
            $test_name
        );
    };
}

/// Tests that we can have multiple ReadySet instances connected to the same postgres upstream
/// without replication slot issues.
async fn replication_test_multiple(url: &str) -> ReadySetResult<()> {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await?;
    client.query(CREATE_SCHEMA).await?;
    client.query(POPULATE_SCHEMA).await?;

    let config_one = Config {
        replication_server_id: Some(ReplicationServerId("1".into())),
        ..Default::default()
    };
    let config_two = Config {
        replication_server_id: Some(ReplicationServerId("2".into())),
        ..Default::default()
    };
    let (mut ctx_one, shutdown_tx_one) =
        TestHandle::start_noria(url.to_string(), Some(config_one)).await?;
    let (mut ctx_two, shutdown_tx_two) =
        TestHandle::start_noria(url.to_string(), Some(config_two)).await?;

    for ctx in [&mut ctx_one, &mut ctx_two] {
        ctx.controller_rx
            .as_mut()
            .unwrap()
            .snapshot_completed()
            .await
            .unwrap();

        check_results!(ctx, "noria_view", "Snapshot", SNAPSHOT_RESULT);
    }

    client.stop().await;
    tokio::join!(shutdown_tx_one.shutdown(), shutdown_tx_two.shutdown());

    Ok(())
}

async fn replication_test_inner(url: &str) {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await.unwrap();
    client.query(CREATE_SCHEMA).await.unwrap();
    client.query(POPULATE_SCHEMA).await.unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(ctx, "noria_view", "Snapshot", SNAPSHOT_RESULT);

    for (test_name, test_query, test_results) in TESTS {
        client.query(test_query).await.unwrap();
        check_results!(ctx, "noria_view", test_name, test_results);
    }

    // Stop the replication task, issue some queries then check they are picked up after reconnect
    ctx.stop_repl().await;
    client.query(DISCONNECT_QUERY).await.unwrap();

    // Make sure no replication takes place for real
    check_results!(ctx, "noria_view", "Disconnected", TESTS[TESTS.len() - 1].2);

    // Resume replication
    ctx.start_repl(
        None,
        TelemetrySender::new_no_op(),
        false,
        // TODO(mvzink): Does this need to be configurable by (these) tests?
        ParsingPreset::BothPanicOnMismatch,
    )
    .await
    .unwrap();
    check_results!(ctx, "noria_view", "Reconnect", RECONNECT_RESULT);

    client.stop().await;
    ctx.stop().await;

    shutdown_tx.shutdown().await;
}

fn pgsql_url() -> String {
    pgsql_db_url("noria")
}

/// The catalog that multi-catalog tests replicate in addition to [`pgsql_url`]'s.
const OTHER_CATALOG: &str = "noria_other";

fn pgsql_db_url(db: &str) -> String {
    format!(
        "postgresql://postgres:noria@{}:{}/{db}",
        env::var("PGHOST").unwrap_or_else(|_| "127.0.0.1".into()),
        env::var("PGPORT").unwrap_or_else(|_| "5432".into()),
    )
}

fn mysql_url() -> String {
    format!(
        "mysql://root:noria@{}:{}/public",
        env::var("MYSQL_HOST").unwrap_or_else(|_| "127.0.0.1".into()),
        env::var("MYSQL_TCP_PORT").unwrap_or_else(|_| "3306".into()),
    )
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn pgsql_replication() {
    replication_test_inner(&pgsql_url()).await
}

/// Connect to the URL's database and to [`OTHER_CATALOG`], recreating both, and run `ddl` in each.
async fn connect_two_catalogs(ddl: &str) -> (DbConnection, DbConnection) {
    let mut client = DbConnection::connect(&pgsql_url()).await.unwrap();
    let mut other_client = DbConnection::connect(&pgsql_db_url(OTHER_CATALOG))
        .await
        .unwrap();
    client.query(ddl).await.unwrap();
    other_client.query(ddl).await.unwrap();
    (client, other_client)
}

/// Start replicating the URL's database and [`OTHER_CATALOG`], and wait for both snapshots.
async fn start_two_catalogs(
    config: Option<Config>,
) -> (TestHandle, ShutdownSender, CatalogReplicator) {
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(pgsql_url(), config.clone())
        .await
        .unwrap();
    let other = start_other_catalog(&ctx, config, true).await;
    let controller_rx = ctx.controller_rx.as_mut().unwrap();
    controller_rx.snapshot_completed().await.unwrap();
    (ctx, shutdown_tx, other)
}

/// Start replicating [`OTHER_CATALOG`] and wait for its snapshot.
async fn start_other_catalog(
    ctx: &TestHandle,
    config: Option<Config>,
    server_startup: bool,
) -> CatalogReplicator {
    let url = pgsql_db_url(OTHER_CATALOG);
    let mut other = ctx
        .start_catalog_repl(&url, OTHER_CATALOG, config, server_startup)
        .await
        .unwrap();
    other.controller_rx.snapshot_completed().await.unwrap();
    other
}

/// Restart the replicator of the URL's database and wait for its snapshot.
async fn restart_url_catalog(ctx: &mut TestHandle, server_startup: bool) {
    ctx.stop_repl().await;
    let telemetry_sender = TelemetrySender::new_no_op();
    let parsing_preset = ParsingPreset::for_tests();
    let replicator_tx = ctx
        .start_repl(None, telemetry_sender, server_startup, parsing_preset)
        .await
        .unwrap();
    ctx.replicator_tx = Some(replicator_tx);
    let controller_rx = ctx.controller_rx.as_mut().unwrap();
    controller_rx.snapshot_completed().await.unwrap();
}

async fn stop_two_catalogs(
    clients: (DbConnection, DbConnection),
    ctx: TestHandle,
    shutdown_tx: ShutdownSender,
    other: CatalogReplicator,
) {
    drop(other);
    clients.0.stop().await;
    clients.1.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

/// Same-named tables in two databases replicate into separate catalogs.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_replication_two_catalogs() {
    readyset_tracing::init_test_logging();
    let (mut client, mut other_client) =
        connect_two_catalogs("CREATE TABLE t (a INT PRIMARY KEY)").await;
    client.query("INSERT INTO t VALUES (1)").await.unwrap();
    other_client
        .query("INSERT INTO t VALUES (2)")
        .await
        .unwrap();

    let (mut ctx, shutdown_tx, other) = start_two_catalogs(None).await;
    ctx.get_results("t", &[&[DfValue::Int(1)]]).await.unwrap();
    ctx.get_catalog_results(Some(OTHER_CATALOG), "t", &[&[DfValue::Int(2)]])
        .await
        .unwrap();

    client.query("INSERT INTO t VALUES (10)").await.unwrap();
    other_client
        .query("INSERT INTO t VALUES (20)")
        .await
        .unwrap();
    ctx.get_results("t", &[&[DfValue::Int(1)], &[DfValue::Int(10)]])
        .await
        .unwrap();
    ctx.get_catalog_results(
        Some(OTHER_CATALOG),
        "t",
        &[&[DfValue::Int(2)], &[DfValue::Int(20)]],
    )
    .await
    .unwrap();

    stop_two_catalogs((client, other_client), ctx, shutdown_tx, other).await;
}

/// DDL at a lower LSN than another catalog's schema replication offset applies.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_replication_two_catalogs_interleaved_ddl() {
    readyset_tracing::init_test_logging();
    let (mut client, mut other_client) =
        connect_two_catalogs("CREATE TABLE t (a INT PRIMARY KEY)").await;
    let (mut ctx, shutdown_tx, other) = start_two_catalogs(None).await;

    drop(other);
    let ddl = "CREATE TABLE t2 (a INT PRIMARY KEY); INSERT INTO t2 VALUES";
    other_client.query(&format!("{ddl} (2)")).await.unwrap();
    client.query(&format!("{ddl} (1)")).await.unwrap();
    ctx.get_results("t2", &[&[DfValue::Int(1)]]).await.unwrap();

    let other = start_other_catalog(&ctx, None, false).await;
    ctx.get_catalog_results(Some(OTHER_CATALOG), "t2", &[&[DfValue::Int(2)]])
        .await
        .unwrap();

    stop_two_catalogs((client, other_client), ctx, shutdown_tx, other).await;
}

/// Restarting without a resnapshot resumes each catalog from its own offsets.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_replication_two_catalogs_restart() {
    readyset_tracing::init_test_logging();
    let (mut client, mut other_client) =
        connect_two_catalogs("CREATE TABLE t (a INT PRIMARY KEY)").await;
    client.query("INSERT INTO t VALUES (1)").await.unwrap();
    other_client
        .query("INSERT INTO t VALUES (2)")
        .await
        .unwrap();
    let (mut ctx, shutdown_tx, other) = start_two_catalogs(None).await;
    ctx.get_results("t", &[&[DfValue::Int(1)]]).await.unwrap();
    ctx.get_catalog_results(Some(OTHER_CATALOG), "t", &[&[DfValue::Int(2)]])
        .await
        .unwrap();

    ctx.stop_repl().await;
    drop(other);
    client.query("INSERT INTO t VALUES (10)").await.unwrap();
    other_client
        .query("INSERT INTO t VALUES (20)")
        .await
        .unwrap();
    restart_url_catalog(&mut ctx, false).await;
    let other = start_other_catalog(&ctx, None, false).await;

    ctx.get_results("t", &[&[DfValue::Int(1)], &[DfValue::Int(10)]])
        .await
        .unwrap();
    ctx.get_catalog_results(
        Some(OTHER_CATALOG),
        "t",
        &[&[DfValue::Int(2)], &[DfValue::Int(20)]],
    )
    .await
    .unwrap();

    stop_two_catalogs((client, other_client), ctx, shutdown_tx, other).await;
}

/// A snapshot drops leftover tables in its own catalog only.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_replication_two_catalogs_leftover_tables() {
    readyset_tracing::init_test_logging();
    let (mut client, mut other_client) = connect_two_catalogs("").await;
    let ddl = "CREATE TABLE t (a INT PRIMARY KEY); INSERT INTO t VALUES";
    client.query(&format!("{ddl} (1)")).await.unwrap();
    let ddl = "CREATE TABLE t2 (a INT PRIMARY KEY); INSERT INTO t2 VALUES";
    other_client.query(&format!("{ddl} (2)")).await.unwrap();
    let (mut ctx, shutdown_tx, other) = start_two_catalogs(None).await;

    drop(other);
    let other = start_other_catalog(&ctx, None, true).await;
    ctx.get_results("t", &[&[DfValue::Int(1)]]).await.unwrap();

    restart_url_catalog(&mut ctx, true).await;
    ctx.get_catalog_results(Some(OTHER_CATALOG), "t2", &[&[DfValue::Int(2)]])
        .await
        .unwrap();

    stop_two_catalogs((client, other_client), ctx, shutdown_tx, other).await;
}

/// `ALTER TYPE` changes the type in its own catalog only.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_replication_two_catalogs_alter_type() {
    readyset_tracing::init_test_logging();
    let (mut client, mut other_client) = connect_two_catalogs(
        "CREATE TYPE e AS ENUM ('a', 'b');
         CREATE TABLE t (k INT PRIMARY KEY, x e);
         INSERT INTO t VALUES (1, 'b')",
    )
    .await;
    let (mut ctx, shutdown_tx, other) = start_two_catalogs(None).await;
    let b = &[DfValue::Int(1), DfValue::from(2)];
    ctx.get_results("t", &[b]).await.unwrap();
    ctx.get_catalog_results(Some(OTHER_CATALOG), "t", &[b])
        .await
        .unwrap();

    // Adding a value before 'b' moves 'b' to the third position.
    other_client
        .query("ALTER TYPE e ADD VALUE 'c' BEFORE 'a'")
        .await
        .unwrap();
    other_client
        .query("INSERT INTO t VALUES (2, 'c')")
        .await
        .unwrap();
    client.query("INSERT INTO t VALUES (2, 'a')").await.unwrap();
    ctx.get_catalog_results(
        Some(OTHER_CATALOG),
        "t",
        &[
            &[DfValue::Int(1), DfValue::from(3)],
            &[DfValue::Int(2), DfValue::from(1)],
        ],
    )
    .await
    .unwrap();
    ctx.get_results("t", &[b, &[DfValue::Int(2), DfValue::from(1)]])
        .await
        .unwrap();

    stop_two_catalogs((client, other_client), ctx, shutdown_tx, other).await;
}

/// With heartbeats, the slot of a database without writes advances while another database has
/// writes.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_replication_two_catalogs_idle_slot_advances() {
    readyset_tracing::init_test_logging();
    let (mut client, other_client) =
        connect_two_catalogs("CREATE TABLE t (a INT PRIMARY KEY)").await;
    let config = Config {
        status_update_interval_secs: 1,
        replication_heartbeat: true,
        ..Default::default()
    };
    let (ctx, shutdown_tx, other) = start_two_catalogs(Some(config.clone())).await;

    let (upstream, connection) = tokio_postgres::connect(&pgsql_url(), tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    let slot = replication_slot_name(&config, Some(&OTHER_CATALOG.into()));
    let flushed_lsn = "SELECT confirmed_flush_lsn::text FROM pg_replication_slots \
                       WHERE slot_name = $1";
    let start: String = upstream
        .query_one(flushed_lsn, &[&slot])
        .await
        .unwrap()
        .get(0);
    let advanced = "SELECT confirmed_flush_lsn > $2::text::pg_lsn FROM pg_replication_slots \
                    WHERE slot_name = $1";
    let mut row = 0;
    eventually!(attempts: 40, sleep: Duration::from_millis(500), {
        row += 1;
        client
            .query(&format!("INSERT INTO t VALUES ({row})"))
            .await
            .unwrap();
        upstream
            .query_one(advanced, &[&slot, &start])
            .await
            .unwrap()
            .get::<_, bool>(0)
    });

    stop_two_catalogs((client, other_client), ctx, shutdown_tx, other).await;
}

/// Tests multiple readyset instances pointed at the same postgres upstream to verify that multiple
/// readyset instances can replicate off the same upstream.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
#[ignore = "Flaky test (REA-3061)"]
async fn pgsql_replication_multiple() {
    replication_test_multiple(&pgsql_url()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_replication_multiple() {
    replication_test_multiple(&mysql_url()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_replication() {
    replication_test_inner(&mysql_url()).await
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, very_slow)]
#[upstream(postgres)]
async fn pgsql_replication_catch_up() {
    replication_catch_up_inner(&pgsql_url()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, very_slow)]
#[upstream(mysql)]
async fn mysql_replication_catch_up() {
    replication_catch_up_inner(&mysql_url()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, very_slow)]
#[upstream(postgres)]
async fn pgsql_replication_many_tables() {
    replication_many_tables_inner(&pgsql_url()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, very_slow)]
#[upstream(mysql)]
async fn mysql_replication_many_tables() {
    replication_many_tables_inner(&mysql_url()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, very_slow)]
#[upstream(postgres)]
async fn pgsql_replication_big_tables() {
    replication_big_tables_inner(&pgsql_url()).await.unwrap()
}

#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn pgsql_snapshot_compaction_timeout_marks_table_not_replicated() {
    pgsql_snapshot_compaction_timeout_inner("table-timeout", 5).await;
}

#[cfg(feature = "failure_injection")]
async fn pgsql_snapshot_compaction_timeout_inner(label: &str, table_timeout_secs: u64) {
    readyset_tracing::init_test_logging();
    let _fail_scenario = FailScenario::setup();
    let url = pgsql_url();

    info!(
        %label,
        table_timeout_secs,
        "Starting compaction timeout scenario"
    );

    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "
            DROP TABLE IF EXISTS compaction_timeout CASCADE;
            CREATE TABLE compaction_timeout (
                id INT PRIMARY KEY,
                val INT
            );
            INSERT INTO compaction_timeout VALUES (1, 10), (2, 20), (3, 30);
        ",
        )
        .await
        .unwrap();

    fail::cfg(failpoints::PERSISTENT_STATE_COMPACTION, "sleep(10000)").unwrap();

    let mut builder = Builder::for_tests();
    builder.set_dialect(sql_dialect_from_url(&url));
    builder.set_table_request_timeout(Duration::from_secs(table_timeout_secs));

    let (mut ctx, shutdown_tx) =
        TestHandle::start_noria_with_builder(url.to_string(), None, builder)
            .await
            .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let relation = Relation::new(Some("public".into()), "compaction_timeout".into());

    let mut controller = ctx.controller().await;
    let statuses = controller.table_statuses(true).await.unwrap();
    match statuses.get(&relation) {
        Some(TableStatus::Online) => {
            info!(%label, "Table stayed online despite compaction delay");
        }
        Some(other) => panic!("expected Online, got {other:?}"),
        None => panic!("table status missing"),
    }

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, very_slow)]
#[upstream(mysql)]
async fn mysql_replication_big_tables() {
    replication_big_tables_inner(&mysql_url()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_datetime_replication() {
    mysql_datetime_replication_inner().await.unwrap();
}

async fn mysql_binary_collation_padding_inner() {
    let url = &mysql_url();
    let mut client = DbConnection::connect(url).await.unwrap();
    client
        .query(
            "
            DROP TABLE IF EXISTS `col_bin_pad` CASCADE;
            CREATE TABLE `col_bin_pad` (
                id int NOT NULL PRIMARY KEY,
                c BINARY(3)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            INSERT INTO `col_bin_pad` VALUES (1, 'ࠈ');
            INSERT INTO `col_bin_pad` VALUES (2, 'A');
            INSERT INTO `col_bin_pad` VALUES (3, 'AAA');
            INSERT INTO `col_bin_pad` VALUES (4, '¥');",
        )
        .await
        .unwrap();
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    check_results!(
        ctx,
        "col_bin_pad",
        "Snapshot",
        &[
            &[
                DfValue::Int(1),
                // 'ࠈ' is the UTF-8 encoding of U+E0A088
                DfValue::ByteArray(vec![0xE0, 0xA0, 0x88].into()),
            ],
            &[
                DfValue::Int(2),
                DfValue::ByteArray(vec![0x41, 0x0, 0x0].into()),
            ],
            &[
                DfValue::Int(3),
                DfValue::ByteArray(vec![0x41, 0x41, 0x41].into()),
            ],
            &[
                DfValue::Int(4),
                // '¥' is the UTF-8 encoding of U+C2A5
                DfValue::ByteArray(vec![0xC2, 0xA5, 0x0].into()),
            ],
        ],
    );

    // Replication and mix of characters from 1st and 2rd byte on the same row
    client
        .query(
            "
        INSERT INTO `col_bin_pad` VALUES (5, 'B¥');
        INSERT INTO `col_bin_pad` VALUES (6, 'B');
        INSERT INTO `col_bin_pad` VALUES (7, 'BBB');
        INSERT INTO `col_bin_pad` VALUES (8, '¥');
        ",
        )
        .await
        .unwrap();
    check_results!(
        ctx,
        "col_bin_pad",
        "Replication",
        &[
            &[
                DfValue::Int(1),
                // 'ࠈ' is the UTF-8 encoding of U+E0A088
                DfValue::ByteArray(vec![0xE0, 0xA0, 0x88].into()),
            ],
            &[
                DfValue::Int(2),
                DfValue::ByteArray(vec![0x41, 0x0, 0x0].into()),
            ],
            &[
                DfValue::Int(3),
                DfValue::ByteArray(vec![0x41, 0x41, 0x41].into()),
            ],
            &[
                DfValue::Int(4),
                // '¥' is the UTF-8 encoding of U+C2A5
                DfValue::ByteArray(vec![0xC2, 0xA5, 0x0].into()),
            ],
            &[
                DfValue::Int(5),
                // '¥' is the UTF-8 encoding of U+C2A5
                DfValue::ByteArray(vec![0x42, 0xC2, 0xA5].into()),
            ],
            &[
                DfValue::Int(6),
                DfValue::ByteArray(vec![0x42, 0x0, 0x0].into()),
            ],
            &[
                DfValue::Int(7),
                DfValue::ByteArray(vec![0x42, 0x42, 0x42].into()),
            ],
            &[
                DfValue::Int(8),
                // '¥' is the UTF-8 encoding of U+C2A5
                DfValue::ByteArray(vec![0xC2, 0xA5, 0x0].into()),
            ],
        ],
    );

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

async fn mysql_char_collation_padding_inner() {
    let url = &mysql_url();
    let mut client = DbConnection::connect(url).await.unwrap();
    client
        .query(
            "
            DROP TABLE IF EXISTS `col_pad` CASCADE;
            CREATE TABLE `col_pad` (
                id int NOT NULL PRIMARY KEY,
                c CHAR(3)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            INSERT INTO `col_pad` VALUES (1, 'ࠈࠈ');
            INSERT INTO `col_pad` VALUES (2, 'A');
            INSERT INTO `col_pad` VALUES (3, 'AAA');
            INSERT INTO `col_pad` (id) VALUES (4);",
        )
        .await
        .unwrap();
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    check_results!(
        ctx,
        "col_pad",
        "Snapshot",
        &[
            &[
                DfValue::Int(1),
                // 'ࠈࠈ ' is the UTF-8 encoding of U+E0A088 U+E0A088 U+20
                DfValue::TinyText(
                    TinyText::from_slice(
                        vec![0xE0, 0xA0, 0x88, 0xE0, 0xA0, 0x88, 0x20].as_slice(),
                        Collation::Utf8
                    )
                    .unwrap_or_else(|_| TinyText::from_arr(b"")),
                ),
            ],
            &[
                DfValue::Int(2),
                DfValue::TinyText(TinyText::from_arr(b"A  ")),
            ],
            &[
                DfValue::Int(3),
                DfValue::TinyText(TinyText::from_arr(b"AAA")),
            ],
            &[DfValue::Int(4), DfValue::None],
        ],
    );

    // Replication and mix of characters from 1st and 3rd byte on the same row
    client
        .query(
            "
        INSERT INTO `col_pad` VALUES (5, 'Bࠉ');
        INSERT INTO `col_pad` VALUES (6, 'B');
        INSERT INTO `col_pad` VALUES (7, 'BBB');
        INSERT INTO `col_pad` (id) VALUES (8);
        ",
        )
        .await
        .unwrap();
    check_results!(
        ctx,
        "col_pad",
        "Replication",
        &[
            &[
                DfValue::Int(1),
                // 'ࠈࠈ ' is the UTF-8 encoding of U+E0A088 U+E0A088 U+20
                DfValue::TinyText(
                    TinyText::from_slice(
                        vec![0xE0, 0xA0, 0x88, 0xE0, 0xA0, 0x88, 0x20].as_slice(),
                        Collation::Utf8
                    )
                    .unwrap_or_else(|_| TinyText::from_arr(b"")),
                ),
            ],
            &[
                DfValue::Int(2),
                DfValue::TinyText(TinyText::from_arr(b"A  ")),
            ],
            &[
                DfValue::Int(3),
                DfValue::TinyText(TinyText::from_arr(b"AAA")),
            ],
            &[DfValue::Int(4), DfValue::None],
            &[
                DfValue::Int(5),
                // 'Bࠉ ' is the UTF-8 encoding of U+E42 U+E0A089 U+20
                DfValue::TinyText(
                    TinyText::from_slice(
                        vec![0x42, 0xE0, 0xA0, 0x89, 0x20].as_slice(),
                        Collation::Utf8
                    )
                    .unwrap_or_else(|_| TinyText::from_arr(b"")),
                ),
            ],
            &[
                DfValue::Int(6),
                DfValue::TinyText(TinyText::from_arr(b"B  ")),
            ],
            &[
                DfValue::Int(7),
                DfValue::TinyText(TinyText::from_arr(b"BBB")),
            ],
            &[DfValue::Int(8), DfValue::None],
        ],
    );

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_binary_collation_padding() {
    mysql_binary_collation_padding_inner().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_char_collation_padding() {
    mysql_char_collation_padding_inner().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn pgsql_replication_filter() {
    replication_filter_inner(&pgsql_url()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_replication_filter() {
    replication_filter_inner(&mysql_url()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn pgsql_replication_all_schemas() {
    replication_all_schemas_inner(&pgsql_url()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_replication_all_schemas() {
    replication_all_schemas_inner(&mysql_url()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn pgsql_replication_resnapshot() {
    resnapshot_inner(&pgsql_url()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_rename_swap_with_ignore() {
    readyset_tracing::init_test_logging();
    let url = &mysql_url();
    let mut client = DbConnection::connect(url).await.unwrap();

    // Create the tables
    client
        .query(
            "
            DROP TABLE IF EXISTS foo CASCADE;
            DROP TABLE IF EXISTS foo_tmp CASCADE;
            DROP TABLE IF EXISTS foo_old CASCADE;
            CREATE TABLE foo (x INT PRIMARY KEY);
            CREATE TABLE foo_tmp (x INT PRIMARY KEY);
            INSERT INTO foo VALUES (1), (2);
            INSERT INTO foo_tmp VALUES (42);
            ",
        )
        .await
        .unwrap();

    // Start replication with foo_tmp ignored
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(
        url.to_string(),
        Some(Config {
            replication_tables_ignore: Some("foo_tmp".to_string()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Verify that only foo is replicated
    check_results!(
        ctx,
        "foo",
        "rename_before_swap",
        &[&[DfValue::Int(1)], &[DfValue::Int(2)]]
    );

    // Ensure foo_tmp is not replicated
    ctx.assert_table_exists("public", "foo").await;
    ctx.assert_table_missing("public", "foo_tmp").await;

    // Perform the rename operation (swap)
    client
        .query("RENAME TABLE foo TO foo_old, foo_tmp TO foo")
        .await
        .unwrap();

    // RENAME will cause resnapshot, wait for it to complete
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .wait_for_controller_messages(
            &[ControllerMessageDiscriminants::SnapshotDone],
            &[
                ControllerMessageDiscriminants::ReplicationStarted,
                ControllerMessageDiscriminants::SnapshotStarting,
            ],
        )
        .await
        .unwrap();

    // Verify that foo now has the data from the original foo_tmp
    check_results!(ctx, "foo", "rename_after_swap", &[&[DfValue::Int(42)]]);

    ctx.stop().await;
    client.stop().await;
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_create_table_like_with_ignored() {
    readyset_tracing::init_test_logging();
    let url = &mysql_url();
    let mut client = DbConnection::connect(url).await.unwrap();

    // Create the initial table and populate it
    client
        .query(
            "
            DROP TABLE IF EXISTS original_table CASCADE;
            DROP TABLE IF EXISTS like_table CASCADE;
            CREATE TABLE original_table (id INT PRIMARY KEY, name VARCHAR(50));
            INSERT INTO original_table VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie');
            ",
        )
        .await
        .unwrap();

    // Start replication to snapshot the original table
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(
        url.to_string(),
        None, // No special config - replicate all tables
    )
    .await
    .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Verify that original_table is replicated
    check_results!(
        ctx,
        "original_table",
        "create_table_like_before",
        &[
            &[DfValue::Int(1), tiny(b"Alice")],
            &[DfValue::Int(2), tiny(b"Bob")],
            &[DfValue::Int(3), tiny(b"Charlie")]
        ]
    );

    // Create a new table using CREATE TABLE ... LIKE
    client
        .query("CREATE TABLE like_table LIKE original_table")
        .await
        .unwrap();

    // Give the replicator a moment to process the DDL change
    sleep(Duration::from_secs(2)).await;

    // Verify that like_table is NOT replicated (added to ignored tables)
    ctx.assert_table_missing("public", "like_table").await;

    // Verify that original_table is still replicated and working
    check_results!(
        ctx,
        "original_table",
        "create_table_like_after",
        &[
            &[DfValue::Int(1), tiny(b"Alice")],
            &[DfValue::Int(2), tiny(b"Bob")],
            &[DfValue::Int(3), tiny(b"Charlie")]
        ]
    );

    assert!(!ctx
        .noria
        .tables()
        .await
        .unwrap()
        .contains_key(&Relation::new(Some("public".into()), "like_table".into(),)));

    let non_replicated_rels = ctx.noria.non_replicated_relations().await.unwrap();
    let relation = Relation::new(Some("public".into()), "like_table".into());
    assert!(non_replicated_rels.contains(&NonReplicatedRelation::new(relation.clone()),));

    ctx.stop().await;
    client.stop().await;
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_replication_resnapshot() {
    resnapshot_inner(&mysql_url()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn psql_ddl_replicate_drop_table() {
    postgresql_ddl_replicate_drop_table_internal(&pgsql_url()).await
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn psql_ddl_replicate_create_table() {
    postgresql_ddl_replicate_create_table_internal(&pgsql_url()).await
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn psql_ddl_replicate_drop_view() {
    postgresql_ddl_replicate_drop_view_internal(&pgsql_url()).await
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn psql_ddl_replicate_create_view() {
    postgresql_ddl_replicate_create_view_internal(&pgsql_url()).await
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn psql_snapshot_has_column_collation() {
    postgresql_snapshot_has_column_collation_internal(&pgsql_url()).await
}

/// This test checks that when writes and replication happen in parallel
/// noria correctly catches up from binlog
/// NOTE: If this test flakes, please notify Vlad
async fn replication_catch_up_inner(url: &str) -> ReadySetResult<()> {
    const TOTAL_INSERTS: usize = 5000;
    static INSERTS_DONE: AtomicUsize = AtomicUsize::new(0);

    let mut client = DbConnection::connect(url).await?;
    client
        .query(
            "
            DROP TABLE IF EXISTS catch_up CASCADE;
            DROP TABLE IF EXISTS catch_up_pk CASCADE;
            DROP VIEW IF EXISTS catch_up_view;
            DROP VIEW IF EXISTS catch_up_pk_view;
            CREATE TABLE catch_up (
                id int,
                val varchar(255)
            );
            CREATE TABLE catch_up_pk (
                id int PRIMARY KEY,
                val varchar(255)
            );
            CREATE VIEW catch_up_view AS SELECT * FROM catch_up;
            CREATE VIEW catch_up_pk_view AS SELECT * FROM catch_up_pk;",
        )
        .await?;

    // Begin the inserter task before we begin replication. It should have sufficient
    // inserts to perform to last past the replication process. We use a keyless table
    // to make sure we not only get all of the inserts, but also all of the inserts are
    // processed exactly once
    let inserter: tokio::task::JoinHandle<ReadySetResult<DbConnection>> =
        tokio::spawn(async move {
            for idx in 0..TOTAL_INSERTS {
                client
                    .query("INSERT INTO catch_up VALUES (100, 'I am a teapot')")
                    .await?;

                client
                    .query(&format!(
                        "INSERT INTO catch_up_pk VALUES ({idx}, 'I am a teapot')"
                    ))
                    .await?;

                INSERTS_DONE.fetch_add(1, Ordering::Relaxed);
            }

            Ok(client)
        });

    while INSERTS_DONE.load(Ordering::Relaxed) < TOTAL_INSERTS / 5 {
        // Sleep a bit to let some writes happen first
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None).await?;
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    let mut client = inserter.await.unwrap()?;

    let rs: Vec<_> = std::iter::repeat_n(
        [DfValue::from(100), DfValue::from("I am a teapot")],
        TOTAL_INSERTS,
    )
    .collect();
    let rs: Vec<&[DfValue]> = rs.iter().map(|r| r.as_slice()).collect();
    check_results!(ctx, "catch_up_view", "Catch up", rs.as_slice());

    let rs: Vec<_> = (0..TOTAL_INSERTS)
        .map(|i| [DfValue::from(i as i32), DfValue::from("I am a teapot")])
        .collect();
    let rs: Vec<&[DfValue]> = rs.iter().map(|r| r.as_slice()).collect();
    check_results!(ctx, "catch_up_pk_view", "Catch up with pk", rs.as_slice());

    ctx.stop().await;

    client
        .query(
            "
        DROP TABLE IF EXISTS catch_up CASCADE;
        DROP TABLE IF EXISTS catch_up_pk CASCADE;
        DROP VIEW IF EXISTS catch_up_view;
        DROP VIEW IF EXISTS catch_up_pk_view;",
        )
        .await?;

    client.stop().await;

    shutdown_tx.shutdown().await;

    Ok(())
}

async fn replication_many_tables_inner(url: &str) -> ReadySetResult<()> {
    const TOTAL_TABLES: usize = 300;
    let mut client = DbConnection::connect(url).await?;

    for t in 0..TOTAL_TABLES {
        let tbl_name = format!("t{t}");
        client
            .query(&format!(
                "DROP TABLE IF EXISTS {tbl_name} CASCADE; CREATE TABLE {tbl_name} (id int); INSERT INTO {tbl_name} VALUES (1);"
            ))
            .await?;
    }

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None).await?;
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    for t in 0..TOTAL_TABLES {
        // Just check that all of the tables are really there
        ctx.controller()
            .await
            .table(Relation::new(Some("public".into()), format!("t{t}").into()))
            .await
            .unwrap();
    }

    ctx.stop().await;

    for t in 0..TOTAL_TABLES {
        client
            .query(&format!("DROP TABLE IF EXISTS t{t} CASCADE;"))
            .await?;
    }

    client.stop().await;

    shutdown_tx.shutdown().await;

    Ok(())
}

// This test will definitely trigger the global timeout if a session one is not set
async fn replication_big_tables_inner(url: &str) -> ReadySetResult<()> {
    const TOTAL_TABLES: usize = 2;
    const TOTAL_ROWS: usize = 10_000;

    let mut client = DbConnection::connect(url).await?;

    for t in 0..TOTAL_TABLES {
        let tbl_name = format!("t{t}");
        client
            .query(&format!(
                "DROP TABLE IF EXISTS {tbl_name} CASCADE; CREATE TABLE {tbl_name} (id int);",
            ))
            .await?;
        for r in 0..TOTAL_ROWS {
            client
                .query(&format!("INSERT INTO {tbl_name} VALUES ({r})"))
                .await?;
        }
    }

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None).await?;
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    for t in 0..TOTAL_TABLES {
        // Just check that all of the tables are really there
        ctx.controller()
            .await
            .table(Relation::new(Some("public".into()), format!("t{t}").into()))
            .await
            .unwrap();
    }

    ctx.stop().await;

    for t in 0..TOTAL_TABLES {
        client
            .query(&format!("DROP TABLE IF EXISTS t{t} CASCADE;"))
            .await?;
    }

    client.stop().await;

    shutdown_tx.shutdown().await;

    Ok(())
}

async fn mysql_datetime_replication_inner() -> ReadySetResult<()> {
    let url = &mysql_url();
    let mut client = DbConnection::connect(url).await?;
    client
        .query(
            "
            DROP TABLE IF EXISTS `dt_test` CASCADE;
            DROP VIEW IF EXISTS dt_test_view;
            CREATE TABLE `dt_test` (
                id int NOT NULL PRIMARY KEY,
                dt datetime,
                ts timestamp,
                d date,
                t time
            );
            CREATE VIEW dt_test_view AS SELECT * FROM `dt_test` ORDER BY id ASC",
        )
        .await?;

    // Allow invalid values for dates
    client.query("SET @@sql_mode := ''").await?;
    client
        .query(
            "INSERT INTO `dt_test` VALUES
                (0, '0000-00-00', '0000-00-00', '0000-00-00', '25:27:89'),
                (1, '0002-00-00', '0020-00-00', '0200-00-00', '14:27:89')",
        )
        .await?;

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None).await?;
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // TODO: Those are obviously not the right answers, but at least we don't panic
    check_results!(
        ctx,
        "dt_test_view",
        "Snapshot",
        &[
            &[
                DfValue::Int(0),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::Time(MySqlTime::from_hmsus(false, 0, 0, 0, 0)),
            ],
            &[
                DfValue::Int(1),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::Time(MySqlTime::from_hmsus(false, 0, 0, 0, 0)),
            ],
        ],
    );

    // Repeat, but this time using binlog replication
    client
        .query(
            "INSERT INTO `dt_test` VALUES
                (2, '0000-00-00', '0000-00-00', '0000-00-00', '25:27:89'),
                (3, '0002-00-00', '0020-00-00', '0200-00-00', '14:27:89')",
        )
        .await?;

    check_results!(
        ctx,
        "dt_test_view",
        "Replication",
        &[
            &[
                DfValue::Int(0),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::Time(MySqlTime::from_hmsus(false, 0, 0, 0, 0)),
            ],
            &[
                DfValue::Int(1),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::Time(MySqlTime::from_hmsus(false, 0, 0, 0, 0)),
            ],
            &[
                DfValue::Int(2),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::Time(MySqlTime::from_hmsus(false, 0, 0, 0, 0)),
            ],
            &[
                DfValue::Int(3),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::TimestampTz(TimestampTz::zero()),
                DfValue::Time(MySqlTime::from_hmsus(false, 0, 0, 0, 0)),
            ],
        ],
    );

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;

    Ok(())
}

async fn replication_filter_inner(url: &str) -> ReadySetResult<()> {
    readyset_tracing::init_test_logging();

    let mut client = DbConnection::connect(url).await?;

    let cascade = if url.starts_with("postgresql") {
        "CASCADE"
    } else {
        ""
    };

    let query = format!(
        "
    DROP TABLE IF EXISTS t1 CASCADE; CREATE TABLE t1 (id int);
    DROP TABLE IF EXISTS t2 CASCADE; CREATE TABLE t2 (id int);
    DROP TABLE IF EXISTS t3 CASCADE; CREATE TABLE t3 (id int);
    DROP SCHEMA IF EXISTS noria2 {cascade}; CREATE SCHEMA noria2; CREATE TABLE noria2.t4 (id int);
    DROP SCHEMA IF EXISTS noria3 {cascade}; CREATE SCHEMA noria3;
    DROP VIEW IF EXISTS t1_view; CREATE VIEW t1_view AS SELECT * FROM t1;
    DROP VIEW IF EXISTS t2_view; CREATE VIEW t2_view AS SELECT * FROM t2;
    DROP VIEW IF EXISTS t3_view; CREATE VIEW t3_view AS SELECT * FROM t3;
    "
    );

    client.query(&query).await?;

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(
        url.to_string(),
        Some(Config {
            replication_tables: Some("public.t3, public.t1, noria3.*, noria2.t4".to_string()),
            ..Default::default()
        }),
    )
    .await?;

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    ctx.assert_table_exists("public", "t1").await;
    ctx.assert_table_missing("public", "t2").await;
    ctx.assert_table_exists("public", "t3").await;
    ctx.assert_table_exists("noria2", "t4").await;

    let non_replicated_rels = ctx.noria.non_replicated_relations().await.unwrap();
    let relation = Relation::new(Some("public".into()), "t2".into());
    assert!(non_replicated_rels.contains(&NonReplicatedRelation::new(relation.clone()),));

    client
        .query(
            "
            CREATE TABLE noria2.t5 (id int);
            CREATE TABLE noria3.t6 (id int);
            INSERT INTO t1 VALUES (1),(2),(3);
            INSERT INTO t2 VALUES (1),(2),(3);
            INSERT INTO t3 VALUES (1),(2),(3);
            INSERT INTO noria2.t4 VALUES (1),(2),(3);
            ",
        )
        .await?;

    eventually! {
        let non_replicated_rels = ctx.noria.non_replicated_relations().await.unwrap();
        let relation =  Relation::new(Some("noria2".into()), "t5".into());
        non_replicated_rels.contains(&NonReplicatedRelation::new( relation))
    }

    eventually! {
        ctx.noria
            .extend_recipe(
                ChangeList::from_strings(
                    vec!["CREATE VIEW public.t4_view AS SELECT * FROM noria2.t4;"],
                    Dialect::DEFAULT_MYSQL,
                )
                .unwrap(),
            )
            .await
            .is_ok()
    };

    for view in ["t1_view", "t3_view", "t4_view"] {
        check_results!(
            ctx,
            view,
            "replication_filter",
            &[&[DfValue::Int(1)], &[DfValue::Int(2)], &[DfValue::Int(3)]],
        );
    }

    ctx.noria
        .view("t2")
        .await
        .expect_err("View should not exist, since viewed table does not exist");

    ctx.assert_table_missing("public", "t5").await;
    ctx.assert_table_exists("noria3", "t6").await;

    ctx.stop().await;
    client.stop().await;

    shutdown_tx.shutdown().await;

    Ok(())
}

async fn replication_all_schemas_inner(url: &str) -> ReadySetResult<()> {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await?;

    let cascade = if url.starts_with("postgresql") {
        "CASCADE"
    } else {
        ""
    };

    let query = format!(
        "
    DROP TABLE IF EXISTS t1 CASCADE; CREATE TABLE t1 (id int);
    DROP TABLE IF EXISTS t2 CASCADE; CREATE TABLE t2 (id int);
    DROP TABLE IF EXISTS t3 CASCADE; CREATE TABLE t3 (id int);
    DROP SCHEMA IF EXISTS noria2 {cascade}; CREATE SCHEMA noria2; CREATE TABLE noria2.t4 (id int);
    DROP SCHEMA IF EXISTS noria3 {cascade}; CREATE SCHEMA noria3;
    "
    );

    client.query(&query).await?;

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(
        url.to_string(),
        Some(Config {
            replication_tables: Some("*.*".to_string()),
            ..Default::default()
        }),
    )
    .await?;

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    ctx.assert_table_exists("public", "t1").await;
    ctx.assert_table_exists("public", "t2").await;
    ctx.assert_table_exists("public", "t3").await;
    ctx.assert_table_exists("noria2", "t4").await;

    client
        .query(
            "
            CREATE TABLE noria2.t5 (id int);
            CREATE TABLE noria3.t6 (id int);
            INSERT INTO t1 VALUES (1),(2),(3);
            INSERT INTO t2 VALUES (1),(2),(3);
            INSERT INTO t3 VALUES (1),(2),(3);
            INSERT INTO noria2.t4 VALUES (1),(2),(3);
            ",
        )
        .await?;

    eventually! {
        ctx.noria
            .extend_recipe(
                ChangeList::from_strings(
                    vec!["CREATE VIEW public.t4_view AS SELECT * FROM noria2.t4;"],
                    Dialect::DEFAULT_MYSQL,
                )
                .unwrap(),
            )
            .await
            .is_ok()
    };

    check_results!(
        ctx,
        "t4_view",
        "replication_filter",
        &[&[DfValue::Int(1)], &[DfValue::Int(2)], &[DfValue::Int(3)]],
    );

    ctx.assert_table_missing("public", "t5").await;
    ctx.assert_table_exists("noria3", "t6").await;

    ctx.stop().await;
    client.stop().await;

    shutdown_tx.shutdown().await;

    Ok(())
}

/// Tests that on encountering an ALTER TABLE statement the replicator does a proper resnapshot that
/// results in the proper schema being present.
async fn resnapshot_inner(url: &str) -> ReadySetResult<()> {
    let mut client = DbConnection::connect(url).await?;
    client
        .query(
            "
            DROP TABLE IF EXISTS repl1 CASCADE;
            DROP TABLE IF EXISTS repl2 CASCADE;
            DROP VIEW IF EXISTS repl1_view;
            DROP VIEW IF EXISTS repl2_view;
            CREATE TABLE repl1 (
                id int,
                val varchar(255)
            );
            CREATE TABLE repl2 (
                id int,
                val varchar(255)
            );
            CREATE VIEW repl1_view AS SELECT * FROM repl1;
            CREATE VIEW repl2_view AS SELECT * FROM repl2;",
        )
        .await?;

    const ROWS: usize = 20;

    // Populate both tables
    for i in 0..ROWS {
        client
            .query(&format!("INSERT INTO repl1 VALUES ({i}, 'I am a teapot')"))
            .await?;
        client
            .query(&format!("INSERT INTO repl2 VALUES ({i}, 'I am a teapot')"))
            .await?;
    }

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None).await?;
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    // Initial snapshot is done
    let rs: Vec<_> = (0..ROWS)
        .map(|i| [DfValue::from(i as i32), DfValue::from("I am a teapot")])
        .collect();
    let rs: Vec<&[DfValue]> = rs.iter().map(|r| r.as_slice()).collect();
    check_results!(ctx, "repl1_view", "Resnapshot initial", rs.as_slice());
    check_results!(ctx, "repl2_view", "Resnapshot initial", rs.as_slice());

    // Issue a few ALTER TABLE statements
    client.query("ALTER TABLE repl2 ADD COLUMN x int").await?;
    client.query("ALTER TABLE repl2 ADD COLUMN y int").await?;
    // Add some more rows in between
    for i in 0..ROWS {
        client
            .query(&format!("INSERT INTO repl1 VALUES ({i}, 'I am a teapot')"))
            .await?;
        client
            .query(&format!(
                "INSERT INTO repl2 VALUES ({i}, 'I am a teapot', {i}, {i})"
            ))
            .await?;
    }
    client.query("ALTER TABLE repl2 DROP COLUMN x").await?;

    // Check everything adds up for both the altered and unaltered tables
    let rs: Vec<_> = (0..ROWS)
        .flat_map(|i| {
            [
                [DfValue::from(i as i32), DfValue::from("I am a teapot")],
                [DfValue::from(i as i32), DfValue::from("I am a teapot")],
            ]
        })
        .collect();
    let rs: Vec<&[DfValue]> = rs.iter().map(|r| r.as_slice()).collect();
    check_results!(ctx, "repl1_view", "Resnapshot repl1", rs.as_slice());

    // TODO(fran): In theory the view should have been recreated properly, and this step should be
    // redundant
    client.query("DROP VIEW repl2_view").await?;
    client
        .query("CREATE VIEW repl2_view AS SELECT * FROM repl2")
        .await?;

    let rs: Vec<_> = (0..ROWS)
        .flat_map(|i| {
            [
                [
                    DfValue::from(i as i32),
                    DfValue::from("I am a teapot"),
                    DfValue::None,
                ],
                [
                    DfValue::from(i as i32),
                    DfValue::from("I am a teapot"),
                    DfValue::from(i as i32),
                ],
            ]
        })
        .collect();
    let rs: Vec<&[DfValue]> = rs.iter().map(|r| r.as_slice()).collect();

    // TODO(REA-3284): There appears to be an issue causing a view to remain stale even after being
    // dropped and recreated, which causes the below call to `check_results()` to fail due to
    // `repl2_view` missing a column. This sleep prevents the issue from happening.
    tokio::time::sleep(Duration::from_secs(1)).await;
    check_results!(ctx, "repl2_view", "Resnapshot repl2", rs.as_slice());

    ctx.stop().await;

    client
        .query(
            "DROP TABLE IF EXISTS repl1 CASCADE;
             DROP TABLE IF EXISTS repl2 CASCADE;
             DROP VIEW IF EXISTS repl1_view;
             DROP VIEW IF EXISTS repl2_view;",
        )
        .await?;

    client.stop().await;

    shutdown_tx.shutdown().await;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_enum_replication() {
    readyset_tracing::init_test_logging();
    let url = &mysql_url();
    let mut client = DbConnection::connect(url).await.unwrap();
    client
        .query(
            "
            DROP TABLE IF EXISTS `enum_test` CASCADE;
            DROP VIEW IF EXISTS enum_test_view;
            CREATE TABLE `enum_test` (
                id int NOT NULL PRIMARY KEY,
                e enum('red', 'yellow', 'green')
            );
            CREATE VIEW enum_test_view AS SELECT * FROM `enum_test` ORDER BY id ASC",
        )
        .await
        .unwrap();

    // Allow invalid values for enums
    client.query("SET @@sql_mode := ''").await.unwrap();
    client
        .query(
            "
            INSERT INTO enum_test VALUES
                (0, 'green'),
                (1, 'yellow'),
                (2, 'purple')",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "enum_test_view",
        "Snapshot",
        &[
            &[DfValue::Int(0), DfValue::Int(3)],
            &[DfValue::Int(1), DfValue::Int(2)],
            &[DfValue::Int(2), DfValue::Int(0)],
        ],
    );

    // Repeat, but this time using binlog replication
    client
        .query(
            "
            INSERT INTO enum_test VALUES
                (3, 'red'),
                (4, 'yellow')",
        )
        .await
        .unwrap();

    check_results!(
        ctx,
        "enum_test_view",
        "Replication",
        &[
            &[DfValue::Int(0), DfValue::Int(3)],
            &[DfValue::Int(1), DfValue::Int(2)],
            &[DfValue::Int(2), DfValue::Int(0)],
            &[DfValue::Int(3), DfValue::Int(1)],
            &[DfValue::Int(4), DfValue::Int(2)],
        ],
    );

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql, modern)]
async fn mysql_binlog_transaction_compression() {
    readyset_tracing::init_test_logging();
    let url = &mysql_url();
    let mut client = DbConnection::connect(url).await.unwrap();
    client
        .query("SET binlog_transaction_compression = 'ON'")
        .await
        .unwrap();
    client
        .query(
            "
            DROP TABLE IF EXISTS `binlog_compression_test`;
            CREATE TABLE `binlog_compression_test` (
                id int NOT NULL PRIMARY KEY,
                val varchar(255)
            );
            INSERT INTO binlog_compression_test VALUES (1, 'I am a teapot');
            INSERT INTO binlog_compression_test VALUES (2, 'I am not a teapot');
            DROP TABLE IF EXISTS `binlog_compression_test2`;
            CREATE TABLE `binlog_compression_test2` (
                id int NOT NULL PRIMARY KEY,
                val varchar(255)
            );
            INSERT INTO binlog_compression_test2 VALUES (1, 'I am a teapot');
            INSERT INTO binlog_compression_test2 VALUES (2, 'I am not a teapot');
            ",
        )
        .await
        .unwrap();
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    client
        .query(
            "START TRANSACTION;
        INSERT INTO binlog_compression_test VALUES (3, 'I am a big teapot');
        INSERT INTO binlog_compression_test2 VALUES (3, 'I am a big teapot');
        DELETE FROM binlog_compression_test WHERE id = 2;
        DELETE FROM binlog_compression_test2 WHERE id = 2;
        UPDATE binlog_compression_test SET val = 'I am a small teapot' WHERE id = 1;
        UPDATE binlog_compression_test2 SET val = 'I am a small teapot' WHERE id = 1;
        INSERT INTO binlog_compression_test2 VALUES (4, 'I am a tiny teapot');
        INSERT INTO binlog_compression_test VALUES (4, 'I am a tiny teapot');


        COMMIT;",
        )
        .await
        .unwrap();
    let teapot = |s: &str| DfValue::from_str_and_collation(s, Collation::Utf8AiCi);
    check_results!(
        ctx,
        "binlog_compression_test",
        "mysql_binlog_transaction_compression",
        &[
            &[DfValue::Int(1), teapot("I am a small teapot")],
            &[DfValue::Int(3), teapot("I am a big teapot")],
            &[DfValue::Int(4), teapot("I am a tiny teapot")],
        ],
    );
    check_results!(
        ctx,
        "binlog_compression_test2",
        "mysql_binlog_transaction_compression2",
        &[
            &[DfValue::Int(1), teapot("I am a small teapot")],
            &[DfValue::Int(3), teapot("I am a big teapot")],
            &[DfValue::Int(4), teapot("I am a tiny teapot")],
        ],
    );

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

async fn postgresql_snapshot_has_column_collation_internal(url: &str) {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS coll_t CASCADE;
             CREATE TABLE coll_t (
                id          int PRIMARY KEY,
                s_c         text COLLATE \"C\",
                s_posix     text COLLATE \"POSIX\",
                s_default   text
             );",
        )
        .await
        .unwrap();
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let table = ctx
        .noria
        .table(Relation::new(Some("public".into()), "coll_t".into()))
        .await
        .unwrap();
    let body = table
        .schema()
        .expect("table should have a schema after snapshot");

    let collation_for = |col_name: &str| -> Option<String> {
        let field = body
            .fields
            .iter()
            .find(|f| f.column.name == col_name)
            .unwrap_or_else(|| panic!("column {col_name} missing from snapshotted schema"));
        field.constraints.iter().find_map(|c| match c {
            ColumnConstraint::Collation(name) => Some(name.name.to_string()),
            _ => None,
        })
    };

    assert_eq!(collation_for("s_c").as_deref(), Some("C"));
    assert_eq!(collation_for("s_posix").as_deref(), Some("POSIX"));
    // Plain `text` columns inherit the database collation, which comes from the libc provider
    // in the test databases.
    let DbConnection::PostgreSQL(pg, _) = &client else {
        unreachable!("test runs against PostgreSQL")
    };
    let datcollate: String = pg
        .query_one(
            "SELECT datcollate FROM pg_database WHERE datname = current_database()",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(collation_for("s_default"), Some(datcollate));
    // Non-collatable columns (`attcollation = 0`) have no constraint.
    assert_eq!(collation_for("id"), None);

    client.query("DROP TABLE coll_t CASCADE;").await.unwrap();
    shutdown_tx.shutdown().await;
}

async fn postgresql_ddl_replicate_drop_table_internal(url: &str) {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await.unwrap();
    client
        .query("DROP TABLE IF EXISTS t1 CASCADE; CREATE TABLE t1 (id int);")
        .await
        .unwrap();
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    ctx.noria
        .table(Relation::new(Some("public".into()), "t1".into()))
        .await
        .unwrap();

    trace!("Dropping table");
    client.query("DROP TABLE t1 CASCADE;").await.unwrap();

    eventually! {
        let res = ctx
            .noria
            .table(Relation::new(Some("public".into()), "t1".into()))
            .await;
        matches!(
            res.err(),
            Some(ReadySetError::RpcFailed { source, .. })
                if matches!(&*source, ReadySetError::TableNotFound{
                    name,
                    schema: Some(schema)
                } if name == "t1" && schema == "public")
        )
    }

    shutdown_tx.shutdown().await;
}

async fn postgresql_ddl_replicate_create_table_internal(url: &str) {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await.unwrap();
    client
        .query("DROP TABLE IF EXISTS t2 CASCADE")
        .await
        .unwrap();
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    trace!("Creating table");
    client.query("CREATE TABLE t2 (id int);").await.unwrap();

    eventually!(ctx
        .noria
        .table(Relation::new(Some("public".into()), "t2".into()))
        .await
        .is_ok());

    shutdown_tx.shutdown().await;
}

async fn postgresql_ddl_replicate_drop_view_internal(url: &str) {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS t2 CASCADE; CREATE TABLE t2 (id int);
             DROP VIEW IF EXISTS t2_view; CREATE VIEW t2_view AS SELECT * FROM t2;",
        )
        .await
        .unwrap();
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    ctx.noria
        .table(Relation::new(Some("public".into()), "t2".into()))
        .await
        .unwrap();

    // Create a cache that reads from the view to test the view exists
    let create_cache_change = Change::CreateCache(CreateCache {
        name: Some(Relation::new(Some("public".into()), "t2_view_q".into())),
        statement: Box::new(
            parse_select(
                readyset_sql::Dialect::PostgreSQL,
                "SELECT * FROM public.t2_view;",
            )
            .unwrap(),
        ),
        trx_cache_policy: readyset_sql::ast::TrxCachePolicy::Never,
        schema_generation_used: None,
        topk_buffer_multiplier: None,
    });
    eventually! {
        ctx.noria
            .extend_recipe(ChangeList::from_change(
                create_cache_change.clone(),
                Dialect::DEFAULT_POSTGRESQL,
            ))
            .await
            .is_ok()
    };

    trace!("Dropping view");
    client.query("DROP VIEW t2_view;").await.unwrap();

    eventually! {
        let res = ctx
            .noria
            .extend_recipe(ChangeList::from_change(
                create_cache_change.clone(),
                Dialect::DEFAULT_POSTGRESQL,
            ))
            .await;

        res.err()
           .as_ref()
           .and_then(|e| e.table_not_found_cause())
           .iter()
           .any(|(table, _)| *table == "t2_view")
    };

    shutdown_tx.shutdown().await;
}

async fn postgresql_ddl_replicate_create_view_internal(url: &str) {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS t2 CASCADE; CREATE TABLE t2 (id int);
            DROP VIEW IF EXISTS t2_view",
        )
        .await
        .unwrap();
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    ctx.noria
        .table(Relation::new(Some("public".into()), "t2".into()))
        .await
        .unwrap();

    trace!("CREATING view");
    client
        .query("CREATE VIEW t2_view AS SELECT * FROM t2;")
        .await
        .unwrap();

    // Create a cache that reads from the view to test the view exists
    eventually!(ctx
        .noria
        .extend_recipe(ChangeList::from_change(
            Change::CreateCache(CreateCache {
                name: Some(Relation::new(Some("public".into()), "t2_view_q".into())),
                statement: Box::new(
                    parse_select(
                        readyset_sql::Dialect::PostgreSQL,
                        "SELECT * FROM public.t2_view;"
                    )
                    .unwrap(),
                ),
                trx_cache_policy: readyset_sql::ast::TrxCachePolicy::Always,
                schema_generation_used: None,
                topk_buffer_multiplier: None,
            }),
            Dialect::DEFAULT_POSTGRESQL
        ))
        .await
        .is_ok());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn snapshot_telemetry_mysql() {
    snapshot_telemetry_inner(readyset_sql::Dialect::MySQL, &mysql_url()).await
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn snapshot_telemetry_postgresql() {
    snapshot_telemetry_inner(readyset_sql::Dialect::PostgreSQL, &pgsql_url()).await
}

async fn snapshot_telemetry_inner(dialect: readyset_sql::Dialect, url: &String) {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await.unwrap();
    client.query(CREATE_SCHEMA).await.unwrap();
    client.query(POPULATE_SCHEMA).await.unwrap();

    let (sender, mut reporter) = TelemetryInitializer::test_init();
    let mut builder = Builder::for_tests();
    builder.set_telemetry_sender(sender);
    builder.set_dialect(dialect);
    let (mut ctx, shutdown_tx) =
        TestHandle::start_noria_with_builder(url.to_string(), None, builder)
            .await
            .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(ctx, "noria_view", "Snapshot", SNAPSHOT_RESULT);

    reporter.run_timeout(Duration::from_millis(20)).await;

    assert_eq!(
        1,
        reporter
            .check_event(TelemetryEvent::SnapshotComplete)
            .await
            .len()
    );

    let schemas = reporter
        .check_event(TelemetryEvent::Schema)
        .await
        .into_iter()
        .map(|t| t.schema.expect("should be some"))
        .collect::<Vec<_>>();
    let schema_str = format!("{schemas:?}");

    // MySQL has 1 create table and 1 create view -- postgres has 2 of each. Just assert that we
    // see at least one of each create type:

    assert!(schema_str.contains("CREATE TABLE"));
    assert!(schema_str.contains("CREATE VIEW"));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn replication_tables_updates_mysql() {
    applies_replication_table_updates_on_restart(&mysql_url()).await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn replication_tables_updates_postgresql() {
    applies_replication_table_updates_on_restart(&pgsql_url()).await;
}

async fn applies_replication_table_updates_on_restart(url: &str) {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await.unwrap();

    // NOTE: We'll need to change this when we support domains; unfortunately failpoints don't work
    // before a controller starts
    client
        .query(
            "DROP TABLE IF EXISTS t1 CASCADE; CREATE TABLE t1(a INT);
            DROP TABLE IF EXISTS t2 CASCADE; CREATE TABLE t2 (a INT);",
        )
        .await
        .unwrap();

    let config = Config {
        replication_tables: Some(String::from("public.t1")),
        ..Default::default()
    };

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let non_replicated_rels = ctx.noria.non_replicated_relations().await.unwrap();
    let relation = Relation::new(Some("public".into()), "t2".into());
    assert!(
        non_replicated_rels.contains(&NonReplicatedRelation::new(relation)),
        "non_replicated_rels = {non_replicated_rels:?}"
    );

    ctx.stop_repl().await;

    // Create a new test handle with different replication_tables config
    let config = Config {
        replication_tables: Some(String::from("public.t1, public.t2")),
        ..Default::default()
    };

    shutdown_tx.shutdown().await;

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let non_replicated_rels = ctx.noria.non_replicated_relations().await.unwrap();
    let relation = Relation::new(Some("public".into()), "t2".into());
    assert!(
        !non_replicated_rels.contains(&NonReplicatedRelation::new(relation)),
        "non_replicated_rels = {non_replicated_rels:?}"
    );

    client
        .query(
            "DROP TABLE IF EXISTS t1 CASCADE;
            DROP TABLE IF EXISTS t2 CASCADE;",
        )
        .await
        .unwrap();

    client.stop().await;
    ctx.stop().await;

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_replicate_copy_from() {
    // Replication of data inserted via COPY is tricky due to it triggering the creation of
    // multiple replication events with the same LSN. This test was written to reproduce the
    // failure described in ENG-2100, where we could end up dropping rows due to multiple batches
    // of events ending with the same LSN and being erroneously skipped.
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS copy_from_t CASCADE;
             CREATE TABLE copy_from_t(v varchar(16));
             ALTER TABLE copy_from_t REPLICA IDENTITY FULL;
             CREATE VIEW copy_from_v AS SELECT v FROM copy_from_t;
             INSERT INTO copy_from_t VALUES ('snapshot check')",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "copy_from_v",
        "Snapshot",
        &[&[DfValue::from("snapshot check")]],
    );

    client
        .query(
            "DELETE FROM copy_from_t;
             COPY copy_from_t FROM PROGRAM 'seq 0 299';",
        )
        .await
        .unwrap();

    let expected_vals = (0..300)
        .map(|i| vec![DfValue::from(i.to_string())])
        .sorted()
        .collect::<Vec<_>>();
    let expected_slices = expected_vals
        .iter()
        .map(|v| v.as_slice())
        .collect::<Vec<_>>();
    check_results!(
        ctx,
        "copy_from_v",
        "Replication",
        expected_slices.as_slice()
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_non_base_offsets() {
    // This test reproduces the panic described in ENG-2204.
    // It is not clear to my why a JOIN is necessary to reproduce the problem, but a view that
    // queries from a single table does not seem to cause the same issue, so this was the minimal
    // failing case I was able to come up with.
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS t1 CASCADE;
             DROP TABLE IF EXISTS t2 CASCADE;
             CREATE TABLE t1(i integer);
             CREATE TABLE t2(j integer);
             CREATE OR REPLACE VIEW v1 AS SELECT i FROM t1 JOIN t2 ON i = j;
             INSERT INTO t1 VALUES (0);
             INSERT INTO t2 VALUES (0);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(ctx, "v1", "Snapshot", &[&[0.into()]]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_orphaned_nodes() {
    // This test checks for the error described in ENG-2190.
    // The bug would be triggered when a view would fail to be added due to certain types of
    // errors, because we would still call `commit` on the migration after the error occurred,
    // resulting in nodes being created in the domain without being added to the controller.
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    // The important thing about creating RS_FAKE_TEST_FUN is that it's not a builtin function, so
    // we will get a ReadySetError::NoSuchFunction during lowering and view creation will fail.
    client
        .query(
            "CREATE OR REPLACE FUNCTION RS_FAKE_TEST_FUN(bigint) RETURNS bigint
                 AS 'select $1' LANGUAGE SQL;
             DROP TABLE IF EXISTS t1 CASCADE;
             CREATE TABLE t1(i INTEGER);
             CREATE OR REPLACE VIEW v1 AS
                SELECT RS_FAKE_TEST_FUN(subq.my_count) FROM
                    (SELECT count(*) AS my_count FROM t1 GROUP BY i) subq;
             CREATE OR REPLACE VIEW check_t1 AS SELECT * FROM t1;
             INSERT INTO t1 VALUES(99);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(ctx, "check_t1", "Snapshot", &[&[99.into()]]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_replicate_citext() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS citext_t CASCADE;\
             CREATE EXTENSION IF NOT EXISTS citext;
             CREATE TABLE citext_t (t citext); \
             CREATE VIEW citext_v AS SELECT t FROM citext_t;",
        )
        .await
        .unwrap();
    client
        .query("INSERT INTO citext_t (t) VALUES ('abc'), ('AbC')")
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "citext_v",
        "Snapshot",
        &[
            &[DfValue::from_str_and_collation("AbC", Collation::Utf8Ci)],
            &[DfValue::from_str_and_collation("abc", Collation::Utf8Ci)],
        ],
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_replicate_citext_array() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS citext_t CASCADE;\
             CREATE EXTENSION IF NOT EXISTS citext;
             CREATE TABLE citext_t (t citext[]); \
             CREATE VIEW citext_v AS SELECT t FROM citext_t;",
        )
        .await
        .unwrap();
    client
        .query("INSERT INTO citext_t (t) VALUES ('{abc,DeF}'), ('{AbC,def}')")
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "citext_v",
        "Snapshot",
        &[
            &[DfValue::from(vec![
                DfValue::from_str_and_collation("abc", Collation::Utf8Ci),
                DfValue::from_str_and_collation("DeF", Collation::Utf8Ci),
            ])],
            &[DfValue::from(vec![
                DfValue::from_str_and_collation("AbC", Collation::Utf8Ci),
                DfValue::from_str_and_collation("def", Collation::Utf8Ci),
            ])],
        ],
    );

    shutdown_tx.shutdown().await;
}

/// Streams an insert and an update of a `citext[]` column with FULL replica identity, whose
/// update matches the old row by its array, and checks the base-table view sees both.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_replicate_citext_array_update() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS citext_t CASCADE;\
             CREATE EXTENSION IF NOT EXISTS citext;
             CREATE TABLE citext_t (id int PRIMARY KEY, t citext[]); \
             ALTER TABLE citext_t REPLICA IDENTITY FULL; \
             CREATE VIEW citext_v AS SELECT id, t FROM citext_t;",
        )
        .await
        .unwrap();
    client
        .query("INSERT INTO citext_t VALUES (1, '{abc,DeF}')")
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let ci = |s| DfValue::from_str_and_collation(s, Collation::Utf8Ci);
    client
        .query("INSERT INTO citext_t VALUES (2, '{x,Y}')")
        .await
        .unwrap();
    client
        .query("UPDATE citext_t SET t = '{ABC,z}' WHERE id = 1")
        .await
        .unwrap();

    check_results!(
        ctx,
        "citext_v",
        "Streaming",
        &[
            &[1.into(), DfValue::from(vec![ci("ABC"), ci("z")])],
            &[2.into(), DfValue::from(vec![ci("x"), ci("Y")])],
        ],
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_replicate_custom_type() {
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS enum_table CASCADE;
             DROP TYPE IF EXISTS custom_enum;
             CREATE TYPE custom_enum AS ENUM ('a', 'b');
             CREATE TABLE enum_table (x custom_enum, xs custom_enum[]);
             CREATE VIEW enum_table_v AS SELECT x, xs FROM enum_table;",
        )
        .await
        .unwrap();

    client
        .query("INSERT INTO enum_table (x, xs) VALUES ('a', '{a, b}'), ('b', '{b, a}')")
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "enum_table_v",
        "Snapshot",
        &[
            &[
                DfValue::from(1),
                DfValue::from(vec![DfValue::from(1), DfValue::from(2)]),
            ],
            &[
                DfValue::from(2),
                DfValue::from(vec![DfValue::from(2), DfValue::from(1)]),
            ],
        ],
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_replicate_truncate() {
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS t CASCADE;
             CREATE TABLE t (x int PRIMARY KEY);
             CREATE VIEW v AS SELECT x FROM t;
             INSERT INTO t (x) values (1), (2), (3);

             DROP TABLE IF EXISTS t2 CASCADE;
             CREATE TABLE t2 (y int PRIMARY KEY);
             CREATE VIEW v2 AS SELECT y FROM t2;
             INSERT INTO t2 (y) values (1), (2), (3);
            ",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "v",
        "pre-truncate",
        &[
            &[DfValue::from(1)],
            &[DfValue::from(2)],
            &[DfValue::from(3)],
        ],
    );

    check_results!(
        ctx,
        "v2",
        "pre-truncate",
        &[
            &[DfValue::from(1)],
            &[DfValue::from(2)],
            &[DfValue::from(3)],
        ],
    );

    client.query("TRUNCATE t, t2").await.unwrap();

    check_results!(ctx, "v", "post-truncate", &[]);
    check_results!(ctx, "v2", "post-truncate", &[]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_snapshot_same_view_name_in_two_schemas() {
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "CREATE SCHEMA view_schema_a;
             CREATE TABLE view_schema_a.t (x int PRIMARY KEY);
             INSERT INTO view_schema_a.t (x) VALUES (1), (2);
             CREATE VIEW view_schema_a.v AS SELECT x FROM view_schema_a.t;

             CREATE SCHEMA view_schema_b;
             CREATE TABLE view_schema_b.t (x int PRIMARY KEY);
             INSERT INTO view_schema_b.t (x) VALUES (3);
             CREATE VIEW view_schema_b.v AS SELECT x + 10 AS x FROM view_schema_b.t;",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    get_results_for_query(
        &mut ctx,
        "q_view_schema_a",
        "SELECT * FROM view_schema_a.v",
        &[&[DfValue::from(1)], &[DfValue::from(2)]],
    )
    .await;
    get_results_for_query(
        &mut ctx,
        "q_view_schema_b",
        "SELECT * FROM view_schema_b.v",
        &[&[DfValue::from(13)]],
    )
    .await;

    shutdown_tx.shutdown().await;
    client.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_drop_nonexistent_replication_slot() {
    let connector = native_tls::TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    let tls_connector = postgres_native_tls::MakeTlsConnector::new(connector);
    let (client, conn) = tokio_postgres::Config::from_str(&pgsql_url())
        .unwrap()
        .set_replication_database()
        .connect(tls_connector)
        .await
        .unwrap();

    let _conn = tokio::spawn(async move { conn.await.unwrap() });

    // Dropping a non-existent slot should produce UNDEFINED_OBJECT
    let err = client
        .simple_query("DROP_REPLICATION_SLOT doesnotexist")
        .await
        .unwrap_err();
    assert_eq!(
        err.as_db_error().map(|db| db.code().clone()),
        Some(SqlState::UNDEFINED_OBJECT),
        "expected UNDEFINED_OBJECT for non-existent slot, got: {err}"
    );

    // Verify postgres_err delegates to as_db_error() for DB errors
    assert_eq!(
        readyset_errors::postgres_err(&err),
        err.as_db_error().unwrap().to_string(),
        "postgres_err should return DbError::Display for DB errors"
    );

    // A syntax error should NOT produce UNDEFINED_OBJECT
    let err = client
        .simple_query("DROP_REPLICATION_SLOT invalid syntax")
        .await
        .unwrap_err();
    assert_ne!(
        err.as_db_error().map(|db| db.code().clone()),
        Some(SqlState::UNDEFINED_OBJECT),
        "syntax error should not be UNDEFINED_OBJECT"
    );
}

async fn postgresql_publication_exists(client: &tokio_postgres::Client, name: &str) -> bool {
    client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)",
            &[&name],
        )
        .await
        .unwrap()
        .get(0)
}

/// Return whether the slot exists, and whether it is active.
async fn postgresql_slot_state(client: &tokio_postgres::Client, name: &str) -> Option<bool> {
    client
        .query_opt(
            "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
            &[&name],
        )
        .await
        .unwrap()
        .map(|row| row.get(0))
}

/// Tests that `cleanup` with a replication server id keeps the publication while another Readyset
/// replication slot exists, and drops it once none remain.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn postgresql_cleanup_publication_with_server_id() {
    let url = pgsql_url();
    let mut db = DbConnection::connect(&url).await.unwrap();
    db.query(CREATE_SCHEMA).await.unwrap();
    db.query(POPULATE_SCHEMA).await.unwrap();
    let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    let _conn = tokio::spawn(conn);

    let config = Config {
        replication_server_id: Some(ReplicationServerId("cleanup".into())),
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.clone(), Some(config.clone()))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    assert!(postgresql_publication_exists(&client, "readyset").await);
    assert!(postgresql_slot_state(&client, "readyset_cleanup")
        .await
        .is_some());

    ctx.stop().await;
    shutdown_tx.shutdown().await;
    eventually! {
        postgresql_slot_state(&client, "readyset_cleanup").await == Some(false)
    }

    client
        .simple_query("SELECT pg_create_logical_replication_slot('readyset_other', 'pgoutput')")
        .await
        .unwrap();
    let cleanup_config = Config {
        upstream_db_url: vec![url.parse().unwrap()],
        cdc_db_url: vec![url.parse().unwrap()],
        ..config
    };
    replicators::cleanup(cleanup_config.clone()).await.unwrap();

    assert!(postgresql_publication_exists(&client, "readyset").await);
    assert_eq!(
        postgresql_slot_state(&client, "readyset_cleanup").await,
        None
    );

    client
        .simple_query("SELECT pg_drop_replication_slot('readyset_other')")
        .await
        .unwrap();
    replicators::cleanup(cleanup_config).await.unwrap();

    assert!(!postgresql_publication_exists(&client, "readyset").await);

    db.stop().await;
}

/// Return whether the `readyset` schema exists.
async fn postgresql_readyset_schema_exists(client: &tokio_postgres::Client) -> bool {
    client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'readyset')",
            &[],
        )
        .await
        .unwrap()
        .get(0)
}

/// Tests that `cleanup` drops the slots, publication and `readyset` schema of each replicated
/// database.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_cleanup_two_catalogs() {
    readyset_tracing::init_test_logging();
    let clients = connect_two_catalogs("CREATE TABLE t (a INT PRIMARY KEY)").await;
    let config = Config {
        replication_server_id: Some(ReplicationServerId("cleanup".into())),
        ..Default::default()
    };
    let (ctx, shutdown_tx, other) = start_two_catalogs(Some(config.clone())).await;

    let mut upstreams = Vec::new();
    for url in [pgsql_url(), pgsql_db_url(OTHER_CATALOG)] {
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(conn);
        upstreams.push(client);
    }
    let slots = [
        replication_slot_name(&config, None),
        replication_slot_name(&config, Some(&OTHER_CATALOG.into())),
    ];
    for (client, slot) in upstreams.iter().zip(&slots) {
        assert!(postgresql_slot_state(client, slot).await.is_some());
        assert!(postgresql_publication_exists(client, "readyset").await);
        assert!(postgresql_readyset_schema_exists(client).await);
    }

    stop_two_catalogs(clients, ctx, shutdown_tx, other).await;
    for slot in &slots {
        eventually! {
            postgresql_slot_state(&upstreams[0], slot).await == Some(false)
        }
    }

    let url = pgsql_url();
    replicators::cleanup(Config {
        upstream_db_url: vec![url.parse().unwrap()],
        cdc_db_url: vec![url.parse().unwrap()],
        replication_catalogs: vec![OTHER_CATALOG.into()],
        ..config
    })
    .await
    .unwrap();

    for (client, slot) in upstreams.iter().zip(&slots) {
        assert_eq!(postgresql_slot_state(client, slot).await, None);
        let resnapshot_slot = format!("resnapshot_{slot}");
        assert_eq!(postgresql_slot_state(client, &resnapshot_slot).await, None);
        assert!(!postgresql_publication_exists(client, "readyset").await);
        assert!(!postgresql_readyset_schema_exists(client).await);
    }
}

/// Given a table, check that it has an associated TOAST table
async fn postgresql_is_toasty(client: &tokio_postgres::client::Client, table: &str) -> bool {
    let res = client
        .query(
            "SELECT pg_table_size(c.reltoastrelid) AS toast_size
         FROM pg_catalog.pg_class c
         WHERE c.relname = $1 AND c.reltoastrelid > 0",
            &[&table],
        )
        .await
        .unwrap();
    res.len() == 1
}

/// An UPDATE to a TOAST-containing row, where one or more TOAST values are unmodified, should
/// replicate correctly.
/// Case 1: The table is unkeyed.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_toast_update_unkeyed() {
    readyset_tracing::init_test_logging();

    let connector = native_tls::TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    let tls_connector = postgres_native_tls::MakeTlsConnector::new(connector);
    let url = pgsql_url();
    let (client, conn) = tokio_postgres::Config::from_str(&url)
        .unwrap()
        .connect(tls_connector)
        .await
        .unwrap();
    let _conn = tokio::spawn(async move { conn.await.unwrap() });

    // Make the TOAST random so it doesn't get compressed below the TOAST threshold
    let toast = rand::rngs::StdRng::seed_from_u64(0)
        .sample_iter(&Alphanumeric)
        .take(9001)
        .map(char::from)
        .collect::<String>();

    // Create a TOAST-able table (one with potentially large columns)
    // Set REPLICA IDENTITY FULL to allow updates to an unkeyed table
    // Create a view so we can check it in ReadySet later
    // Insert some TOAST
    client
        .simple_query(&format!(
            "DROP TABLE IF EXISTS t CASCADE;
             CREATE TABLE t (col1 INT, col2 TEXT);
             ALTER TABLE t REPLICA IDENTITY FULL;
             CREATE VIEW v AS SELECT * FROM t;
             INSERT INTO t VALUES (0, '{}');",
            toast
        ))
        .await
        .unwrap();

    // Check that the table contains TOAST
    assert!(postgresql_is_toasty(&client, "t").await);

    // Snapshot the table
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Update the row, leaving the TOAST unchanged
    client
        .simple_query("UPDATE t SET col1 = 1 where col1 = 0")
        .await
        .unwrap();

    // Check that ReadySet replicated the update
    check_results!(
        ctx,
        "v",
        "toast_update_unkeyed",
        &[&[DfValue::from(1), DfValue::from(toast)]],
    );

    shutdown_tx.shutdown().await;
}

/// An UPDATE to a TOAST-containing row, where one or more TOAST values are unmodified, should
/// replicate correctly.
/// Case 2: The table is keyed, and one or more key columns is modified.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_toast_update_key() {
    readyset_tracing::init_test_logging();

    let connector = native_tls::TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    let tls_connector = postgres_native_tls::MakeTlsConnector::new(connector);
    let url = pgsql_url();
    let (client, conn) = tokio_postgres::Config::from_str(&url)
        .unwrap()
        .connect(tls_connector)
        .await
        .unwrap();
    let _conn = tokio::spawn(async move { conn.await.unwrap() });

    let toast = rand::rngs::StdRng::seed_from_u64(0)
        .sample_iter(&Alphanumeric)
        .take(9001)
        .map(char::from)
        .collect::<String>()
        .into();

    // Create a TOAST-able table (one with potentially large columns)
    // Create a view so we can check it in ReadySet later
    // Insert some TOAST
    client
        .simple_query(&format!(
            "DROP TABLE IF EXISTS t CASCADE;
             CREATE TABLE t (col1 INT PRIMARY KEY, col2 TEXT);
             CREATE VIEW v AS SELECT * FROM t;
             INSERT INTO t VALUES (0, '{toast}');"
        ))
        .await
        .unwrap();

    // Check that the table contains TOAST
    assert!(postgresql_is_toasty(&client, "t").await);

    // Snapshot the table
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Update the row, leaving the TOAST unchanged
    client
        .simple_query("UPDATE t SET col1 = 1 where col1 = 0")
        .await
        .unwrap();

    // Check that ReadySet replicated the update
    check_results!(ctx, "v", "toast_update_key", &[&[DfValue::from(1), toast]],);

    shutdown_tx.shutdown().await;
}

/// An UPDATE to a TOAST-containing row, where one or more TOAST values are unmodified, should
/// replicate correctly.
/// Case 3: The table is keyed, but no key columns are modified.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgresql_toast_update_not_key() {
    readyset_tracing::init_test_logging();

    let connector = native_tls::TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    let tls_connector = postgres_native_tls::MakeTlsConnector::new(connector);
    let url = pgsql_url();
    let (client, conn) = tokio_postgres::Config::from_str(&url)
        .unwrap()
        .connect(tls_connector)
        .await
        .unwrap();
    let _conn = tokio::spawn(async move { conn.await.unwrap() });

    let toast = rand::rngs::StdRng::seed_from_u64(0)
        .sample_iter(&Alphanumeric)
        .take(9001)
        .map(char::from)
        .collect::<String>();

    // Create a TOAST-able table (one with potentially large columns)
    // Create a view so we can check it in ReadySet later
    // Insert some TOAST
    client
        .simple_query(&format!(
            "DROP TABLE IF EXISTS t CASCADE;
             CREATE TABLE t (col1 INT PRIMARY KEY, col2 INT, col3 TEXT);
             CREATE VIEW v AS SELECT * FROM t;
             INSERT INTO t VALUES (0, 0, '{toast}');"
        ))
        .await
        .unwrap();

    // Check that the table contains TOAST
    assert!(postgresql_is_toasty(&client, "t").await);

    // Snapshot the table
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Update the row, leaving the TOAST unchanged
    // Changing col2 here because its not the key
    client
        .simple_query("UPDATE t SET col2 = 1 where col2 = 0")
        .await
        .unwrap();

    // Check that ReadySet replicated the update
    check_results!(
        ctx,
        "v",
        "toast_update_not_key",
        &[&[DfValue::from(0), DfValue::from(1), DfValue::from(toast)]],
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn pgsql_unsupported() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    // NOTE: We'll need to change this when we support domains; unfortunately failpoints don't work
    // before a controller starts
    client
        .query(
            "DROP DOMAIN IF EXISTS x CASCADE; CREATE DOMAIN x AS INTEGER;
            DROP TABLE IF EXISTS t2 CASCADE;
            DROP TABLE IF EXISTS t CASCADE; CREATE TABLE t (x x);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let non_replicated_rels = ctx.noria.non_replicated_relations().await.unwrap();
    let relation = Relation::new(Some("public".into()), "t".into());
    assert!(non_replicated_rels.contains(&NonReplicatedRelation::new(relation)));

    // Replicate a new unsupported table
    client.query("CREATE TABLE t2 (x x);").await.unwrap();

    eventually! {
        let non_replicated_rels = ctx.noria.non_replicated_relations().await.unwrap();
        let relation = Relation::new(Some("public".into()), "t2".into());
        non_replicated_rels.contains(&NonReplicatedRelation::new(relation)

        )
    }

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn pgsql_delete_from_table_without_pk() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS t2 CASCADE;
             DROP TABLE IF EXISTS t CASCADE; CREATE TABLE t (x int);
             INSERT INTO t (x) VALUES (1), (2);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "t",
        "pgsql_delete_from_table_without_pk",
        &[&[DfValue::from(1)], &[DfValue::from(2)]],
    );

    client.query("DELETE FROM t WHERE x = 1").await.unwrap();

    check_results!(
        ctx,
        "t",
        "pgsql_delete_from_table_without_pk",
        &[&[DfValue::from(2)]],
    );

    // Also check newly replicated tables

    client
        .query(
            "CREATE TABLE t2 (y int);
             INSERT INTO t2 (y) VALUES (1), (2);",
        )
        .await
        .unwrap();

    check_results!(
        ctx,
        "t2",
        "pgsql_delete_from_table_without_pk",
        &[&[DfValue::from(1)], &[DfValue::from(2)]],
    );

    client.query("DELETE FROM t2 WHERE y = 1").await.unwrap();

    check_results!(
        ctx,
        "t2",
        "pgsql_delete_from_table_without_pk",
        &[&[DfValue::from(2)]],
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_dont_replicate_partitioned_table() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS t CASCADE;
             DROP TABLE IF EXISTS t_true CASCADE;
             DROP TABLE IF EXISTS t_false CASCADE;

             CREATE TABLE t (key bool not null, val int) PARTITION BY LIST (key);
             CREATE TABLE t_true PARTITION OF t FOR VALUES IN (true);
             CREATE TABLE t_false PARTITION OF t FOR VALUES IN (false);

             INSERT INTO t (key, val) VALUES
             (true, 1),
             (true, 2),
             (false, 10),
             (false, 20);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    ctx.noria.table("t").await.unwrap_err();
    let relation = Relation::new(Some("public".into()), "t".into());

    assert!(ctx
        .noria
        .non_replicated_relations()
        .await
        .unwrap()
        .contains(&NonReplicatedRelation::new(relation.clone())));

    ctx.noria
        .table(Relation::new(Some("public".into()), "t_true".into()))
        .await
        .unwrap();
    ctx.noria
        .table(Relation::new(Some("public".into()), "t_false".into()))
        .await
        .unwrap();

    check_results!(
        ctx,
        "t_true",
        "pgsql_dont_replicate_partitioned_table",
        &[
            &[DfValue::from(true), DfValue::from(1)],
            &[DfValue::from(true), DfValue::from(2)],
        ],
    );
    check_results!(
        ctx,
        "t_false",
        "pgsql_dont_replicate_partitioned_table",
        &[
            &[DfValue::from(false), DfValue::from(10)],
            &[DfValue::from(false), DfValue::from(20)],
        ],
    );

    client
        .query("CREATE TABLE t2 (key int, val int) PARTITION BY RANGE (key)")
        .await
        .unwrap();
    let relation = Relation::new(Some("public".into()), "t2".into());
    eventually! {
        ctx
            .noria
            .non_replicated_relations()
            .await
            .unwrap()
            .contains(&NonReplicatedRelation::new(relation.clone()))
    }

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_dont_replicate_generated_columns() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS t_snapshot CASCADE;
             DROP TABLE IF EXISTS t_streaming CASCADE;
             DROP TABLE IF EXISTS t_plain CASCADE;

             CREATE TABLE t_snapshot (
                 cm double precision,
                 inches double precision GENERATED ALWAYS AS (cm / 2.54) STORED
             );
             CREATE TABLE t_plain (x int);

             INSERT INTO t_snapshot (cm) VALUES (20);
             INSERT INTO t_plain (x) VALUES (1);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let snapshot_rel = Relation::new(Some("public".into()), "t_snapshot".into());
    ctx.noria.table(snapshot_rel.clone()).await.unwrap_err();
    assert_eq!(
        ctx.noria
            .non_replicated_relations()
            .await
            .unwrap()
            .get(&NonReplicatedRelation::new(snapshot_rel))
            .map(|rel| rel.reason.clone()),
        Some(NotReplicatedReason::GeneratedColumn)
    );

    client
        .query(
            "CREATE TABLE t_streaming (
                 cm double precision,
                 inches double precision GENERATED ALWAYS AS (cm / 2.54) STORED
             )",
        )
        .await
        .unwrap();

    let streaming_rel = Relation::new(Some("public".into()), "t_streaming".into());
    eventually! {
        ctx.noria
            .non_replicated_relations()
            .await
            .unwrap()
            .contains(&NonReplicatedRelation::new(streaming_rel.clone()))
    }
    assert_eq!(
        ctx.noria
            .non_replicated_relations()
            .await
            .unwrap()
            .get(&NonReplicatedRelation::new(streaming_rel.clone()))
            .map(|rel| rel.reason.clone()),
        Some(NotReplicatedReason::GeneratedColumn)
    );
    ctx.noria.table(streaming_rel).await.unwrap_err();

    // Writes to the refused table are discarded rather than stopping replication.
    client
        .query(
            "INSERT INTO t_streaming (cm) VALUES (20);
             INSERT INTO t_plain (x) VALUES (2);",
        )
        .await
        .unwrap();

    check_results!(
        ctx,
        "t_plain",
        "pgsql_dont_replicate_generated_columns",
        &[&[DfValue::from(1)], &[DfValue::from(2)]],
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql)]
async fn mysql_dont_replicate_unsupported_storage_engine() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS t CASCADE;
             CREATE TABLE t (x int) ENGINE=MEMORY;",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    ctx.noria.table("t").await.unwrap_err();
    let relation = Relation::new(Some("public".into()), "t".into());

    assert!(ctx
        .noria
        .non_replicated_relations()
        .await
        .unwrap()
        .contains(&NonReplicatedRelation::new(relation.clone())));

    client
        .query(
            "DROP TABLE IF EXISTS t2 CASCADE;
            CREATE TABLE t2 (y int) ENGINE=MEMORY",
        )
        .await
        .unwrap();
    let relation = Relation::new(Some("public".into()), "t2".into());
    eventually! {
        let nrr = ctx
            .noria
            .non_replicated_relations()
            .await
            .unwrap();
        debug!(?nrr);
        nrr.contains(&NonReplicatedRelation::new(relation.clone()))
    }

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_dont_enforce_fk_replication() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS t_parent CASCADE;
             DROP TABLE IF EXISTS t_child CASCADE;
             DROP TABLE IF EXISTS t_child2 CASCADE;
             CREATE TABLE t_parent (x INT PRIMARY KEY);
             CREATE TABLE t_child (y INT, FOREIGN KEY (y) REFERENCES t_parent(x));",
        )
        .await
        .unwrap();

    let config = Config {
        replication_tables: Some(String::from("public.t_child, public.t_child2")),
        ..Default::default()
    };

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let t_parent = Relation::new(Some("public".into()), "t_parent".into());

    let t_child = Relation::new(Some("public".into()), "t_child".into());
    assert!(ctx
        .noria
        .non_replicated_relations()
        .await
        .unwrap()
        .contains(&NonReplicatedRelation::new(t_parent.clone())));

    assert!(ctx.noria.tables().await.unwrap().contains_key(&t_child));

    client
        .query("CREATE TABLE t_child2 (y INT, FOREIGN KEY (y) REFERENCES t_parent(x));")
        .await
        .unwrap();
    let t_child2 = Relation::new(Some("public".into()), "t_child2".into());
    eventually! {
        ctx.noria.tables().await.unwrap().contains_key(&t_child2)
    }
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_generated_columns() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    // Test Generated Columns during Snapshot
    client
        .query(
            "DROP TABLE IF EXISTS t_generated CASCADE;
             CREATE TABLE t_generated (x INT PRIMARY KEY, col1 INT AS (x + 1) VIRTUAL, col2 INT AS (x + 2), col3 INT AS (x + 3) STORED);
             INSERT INTO t_generated (x) VALUES (1);
             INSERT INTO t_generated (x) VALUES (2);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "t_generated",
        "test_snapshot",
        &[
            &[
                DfValue::from(1),
                DfValue::from(2),
                DfValue::from(3),
                DfValue::from(4),
            ],
            &[
                DfValue::from(2),
                DfValue::from(3),
                DfValue::from(4),
                DfValue::from(5),
            ],
        ],
    );

    // Test Generated Columns during Replication including updating a record and checking the
    // generated columns reflect the update and deleting a record.
    client
        .query(
            "INSERT INTO t_generated (x) VALUES (10);
             UPDATE t_generated SET x = 5 WHERE x = 1;
             DELETE FROM t_generated WHERE x = 2;",
        )
        .await
        .unwrap();
    check_results!(
        ctx,
        "t_generated",
        "test_snapshot",
        &[
            &[
                DfValue::from(5),
                DfValue::from(6),
                DfValue::from(7),
                DfValue::from(8),
            ],
            &[
                DfValue::from(10),
                DfValue::from(11),
                DfValue::from(12),
                DfValue::from(13),
            ],
        ],
    );
    shutdown_tx.shutdown().await;
}

/// Tests that on encountering an ALTER TABLE statement the replicator does not resnapshot tables
/// with foreign keys.
async fn fk_resnapshot_inner(url: &str) -> ReadySetResult<()> {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS fk_table1 CASCADE;
             CREATE TABLE fk_table1 (x INT PRIMARY KEY, p_id INT, CONSTRAINT fk_table1_id FOREIGN KEY (p_id) REFERENCES fk_table1 (x));
             INSERT INTO fk_table1 (x, p_id) VALUES (1, 1);
             CREATE TABLE dummy (ID INT PRIMARY KEY);
             INSERT INTO dummy (ID) VALUES (1);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "fk_table1",
        "Snapshot1",
        &[&[DfValue::Int(1), DfValue::Int(1)]],
    );
    let fk_relation = Relation::new(Some("public".into()), "fk_table1".into());
    let tables = ctx.noria.tables().await.unwrap();
    let table_index_first_snapshot = tables.get(&fk_relation).unwrap();

    // triggers resnapshot
    client
        .query(
            "ALTER TABLE dummy ADD COLUMN a INT;
            INSERT INTO fk_table1 (x, p_id) VALUES (2, 1);",
        )
        .await
        .unwrap();

    check_results!(
        ctx,
        "fk_table1",
        "Snapshot2",
        &[
            &[DfValue::Int(1), DfValue::Int(1)],
            &[DfValue::Int(2), DfValue::Int(1)],
        ],
    );

    let tables = ctx.noria.tables().await.unwrap();
    let table_index_second_snapshot = tables.get(&fk_relation).unwrap();

    // Ensure we did not resnapshot the table by checking the domain index
    assert_eq!(table_index_first_snapshot, table_index_second_snapshot);

    shutdown_tx.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_fk_tables_resnapshot() {
    fk_resnapshot_inner(&mysql_url()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn postgres_fk_tables_resnapshot() {
    fk_resnapshot_inner(&pgsql_url()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_handle_dml_in_statement_events() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS stmt_table CASCADE;
             CREATE TABLE stmt_table (x INT PRIMARY KEY);
             INSERT INTO stmt_table (x) VALUES (1);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(ctx, "stmt_table", "Snapshot1", &[&[DfValue::Int(1)]]);

    // Ensure that:
    // 1. The base table exists
    // 2. There is a cache created on previous step
    let tables = ctx.noria.tables().await.unwrap();
    let caches = ctx.noria.views().await.unwrap();
    let relation = Relation::new(Some("public".into()), "stmt_table".into());
    assert!(tables.contains_key(&relation));
    assert_eq!(caches.len(), 1);

    client
        .query("SET binlog_format=STATEMENT; INSERT INTO stmt_table (x) VALUES (2);")
        .await
        .unwrap();

    // Wait for the replicator to process the STATEMENT binlog event, which should
    // cause it to drop the base table and mark it as non-replicated.
    eventually! {
        run_test: {
            let tables = ctx.noria.tables().await.unwrap();
            let non_replicated_tables = ctx.noria.non_replicated_relations().await.unwrap();
            let caches = ctx.noria.views().await.unwrap();
            (tables, non_replicated_tables, caches)
        },
        then_assert: |(tables, non_replicated_tables, caches)| {
            assert!(tables.is_empty());
            assert!(non_replicated_tables.contains(&NonReplicatedRelation::new(relation.clone())));
            assert_eq!(caches.len(), 0);
        }
    }
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_replicate_json_field() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS j_table;
            CREATE TABLE j_table (id INT PRIMARY KEY, data JSON, c CHAR(1));
            INSERT INTO j_table (id, data, c) VALUES (1, '{\"age\": 30, \"car\": [\"Ford\", \"BMW\", \"Fiat\"], \"name\": \"John\"}', 'A');
            INSERT INTO j_table (id, data, c) VALUES (2, '{\"car\": [\"Ford\", \"BMW\", \"Fiat\"], \"name\": \"John\", \"age\":30}', 'A');
            INSERT INTO j_table (id, data, c) VALUES (3, '{\"amount\": {\"amount\": \"0.0\", \"currency\": \"USD\"}, \"is_custom\": false, \"description\": \"My Description\", \"amount_formatted\": \"$0.00\"}', 'A');
            INSERT INTO j_table (id, data, c) VALUES (4, NULL, 'A');
            INSERT INTO j_table (id, data, c) VALUES (5, '{\"zeta\":1,\"alpha\":2,\"middle\":{\"z\":1,\"a\":2,\"m\":3}}', 'A');
            INSERT INTO j_table (id, data, c) VALUES (6, '{\"10\":\"ten\",\"2\":\"two\",\"1\":\"one\",\"20\":\"twenty\"}', 'A');
            INSERT INTO j_table (id, data, c) VALUES (7, JSON_ARRAY(CAST('2024-01-01' AS DATE), CAST('2024-01-01 00:00:00' AS DATETIME)), 'A');
            INSERT INTO j_table (id, data, c) VALUES (9, JSON_ARRAY(1e15, 1e-7, 1e30, 1.5e0, 100e0, CAST(1.50 AS DECIMAL(4,2))), 'A');",
        )
        .await
        .unwrap();

    // How doubles print inside JSON depends on the MySQL version, so expect what the server prints.
    let DbConnection::MySQL(conn) = &mut client else {
        unreachable!("mysql_replicate_json_field runs against MySQL")
    };
    let doubles: String = conn
        .query_first("SELECT data FROM j_table WHERE id = 9")
        .await
        .unwrap()
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Check that the row is replicated correctly
    check_results!(ctx, "j_table",
    "Snapshot1",
    &[
        &[
            DfValue::Int(1),
            DfValue::Text(
                "{\"age\": 30, \"car\": [\"Ford\", \"BMW\", \"Fiat\"], \"name\": \"John\"}"
                    .into(),
            ),
            DfValue::Text("A".into()),
        ],
        &[
            DfValue::Int(2),
            DfValue::Text(
                "{\"age\": 30, \"car\": [\"Ford\", \"BMW\", \"Fiat\"], \"name\": \"John\"}"
                    .into(),
            ),
            DfValue::Text("A".into()),
        ],
        &[
            DfValue::Int(3),
            DfValue::Text(
                "{\"amount\": {\"amount\": \"0.0\", \"currency\": \"USD\"}, \"is_custom\": false, \"description\": \"My Description\", \"amount_formatted\": \"$0.00\"}"
                    .into(),
            ),
            DfValue::Text("A".into()),
        ],
        &[DfValue::Int(4), DfValue::None, DfValue::Text("A".into())],
        &[
            DfValue::Int(5),
            DfValue::Text(
                "{\"zeta\": 1, \"alpha\": 2, \"middle\": {\"a\": 2, \"m\": 3, \"z\": 1}}"
                    .into(),
            ),
            DfValue::Text("A".into()),
        ],
        &[
            DfValue::Int(6),
            DfValue::Text(
                "{\"1\": \"one\", \"2\": \"two\", \"10\": \"ten\", \"20\": \"twenty\"}"
                    .into(),
            ),
            DfValue::Text("A".into()),
        ],
        &[
            DfValue::Int(7),
            DfValue::Text("[\"2024-01-01\", \"2024-01-01 00:00:00.000000\"]".into()),
            DfValue::Text("A".into()),
        ],
        &[
            DfValue::Int(9),
            DfValue::Text(doubles.as_str().into()),
            DfValue::Text("A".into()),
        ],
    ],);

    // Update the JSON data
    client
        .query("UPDATE j_table SET c = 'B' WHERE id IN (1, 2, 3, 4, 5, 6, 7, 9); INSERT INTO j_table (id, data, c) VALUES (8, JSON_ARRAY(CAST('2024-01-01' AS DATE), CAST('2024-01-01 00:00:00' AS DATETIME)), 'B');")
        .await
        .unwrap();

    // Check that the update is replicated correctly
    check_results!(ctx, "j_table",
    "Replication",
    &[
        &[
            DfValue::Int(1),
            DfValue::Text(
                "{\"age\": 30, \"car\": [\"Ford\", \"BMW\", \"Fiat\"], \"name\": \"John\"}"
                    .into(),
            ),
            DfValue::Text("B".into()),
        ],
        &[
            DfValue::Int(2),
            DfValue::Text(
                "{\"age\": 30, \"car\": [\"Ford\", \"BMW\", \"Fiat\"], \"name\": \"John\"}"
                    .into(),
            ),
            DfValue::Text("B".into()),
        ],
        &[
            DfValue::Int(3),
            DfValue::Text(
                "{\"amount\": {\"amount\": \"0.0\", \"currency\": \"USD\"}, \"is_custom\": false, \"description\": \"My Description\", \"amount_formatted\": \"$0.00\"}"
                    .into(),
            ),
            DfValue::Text("B".into()),
        ],
        &[DfValue::Int(4), DfValue::None, DfValue::Text("B".into())],
        &[
            DfValue::Int(5),
            DfValue::Text(
                "{\"zeta\": 1, \"alpha\": 2, \"middle\": {\"a\": 2, \"m\": 3, \"z\": 1}}"
                    .into(),
            ),
            DfValue::Text("B".into()),
        ],
        &[
            DfValue::Int(6),
            DfValue::Text(
                "{\"1\": \"one\", \"2\": \"two\", \"10\": \"ten\", \"20\": \"twenty\"}"
                    .into(),
            ),
            DfValue::Text("B".into()),
        ],
        &[
            DfValue::Int(7),
            DfValue::Text("[\"2024-01-01\", \"2024-01-01 00:00:00.000000\"]".into()),
            DfValue::Text("B".into()),
        ],
        &[
            DfValue::Int(8),
            DfValue::Text("[\"2024-01-01\", \"2024-01-01 00:00:00.000000\"]".into()),
            DfValue::Text("B".into()),
        ],
        &[
            DfValue::Int(9),
            DfValue::Text(doubles.as_str().into()),
            DfValue::Text("B".into()),
        ],
    ],);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn alter_readyset_add_table_replication_tables() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    let query = "
    DROP TABLE IF EXISTS filter_t1; CREATE TABLE filter_t1 (id int);
    DROP TABLE IF EXISTS filter_t2; CREATE TABLE filter_t2 (id int);
    DROP SCHEMA IF EXISTS noria2; CREATE SCHEMA noria2; CREATE TABLE noria2.filter_t3 (id int);
    CREATE TABLE noria2.filter_t4 (id int);
    "
    .to_string();

    client.query(&query).await.unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(
        url.to_string(),
        Some(Config {
            replication_tables: Some("public.filter_t1,noria2.filter_t3".to_string()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    ctx.assert_table_exists("public", "filter_t1").await;
    ctx.assert_table_exists("noria2", "filter_t3").await;
    ctx.assert_table_missing("public", "filter_t2").await;
    ctx.assert_table_missing("noria2", "filter_t4").await;

    let table_2 = Relation::new(Some("public".into()), "filter_t2".into());
    let table_4 = Relation::new(Some("noria2".into()), "filter_t4".into());
    ctx.replicator_tx
        .as_ref()
        .unwrap()
        .send(ReplicatorMessage::AddTables {
            tables: vec![table_2.clone(), table_4.clone()],
        })
        .unwrap();

    sleep(Duration::from_secs(4)).await;

    eventually! {
        ctx.noria.tables().await.unwrap().contains_key(
            &table_2
        ) && ctx.noria.tables().await.unwrap().contains_key(
            &table_4
        )
    }
    let query = "INSERT INTO filter_t1 (id) VALUES (1);
        INSERT INTO filter_t2 (id) VALUES (2);"
        .to_string();
    client.query(&query).await.unwrap();
    check_results!(ctx, "filter_t1", "filter_t1", &[&[DfValue::from(1)]]);
    check_results!(ctx, "filter_t2", "filter_t2", &[&[DfValue::from(2)]]);

    ctx.stop().await;
    client.stop().await;

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn alter_readyset_add_table_replication_tables_ignore() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    let query = "DROP TABLE IF EXISTS filter_t1; CREATE TABLE filter_t1 (id int);
    DROP TABLE IF EXISTS filter_t2; CREATE TABLE filter_t2 (id int);
    DROP SCHEMA IF EXISTS noria2; CREATE SCHEMA noria2; CREATE TABLE noria2.filter_t3 (id int);
    CREATE TABLE noria2.filter_t4 (id int);
    "
    .to_string();

    client.query(&query).await.unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(
        url.to_string(),
        Some(Config {
            replication_tables_ignore: Some("public.*,noria2.filter_t3".to_string()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    ctx.assert_table_missing("public", "filter_t1").await;
    ctx.assert_table_missing("public", "filter_t2").await;
    ctx.assert_table_missing("noria2", "filter_t3").await;
    ctx.assert_table_exists("noria2", "filter_t4").await;

    let table_1 = Relation::new(Some("public".into()), "filter_t1".into());
    let table_2 = Relation::new(Some("public".into()), "filter_t2".into());
    let table_3 = Relation::new(Some("noria2".into()), "filter_t3".into());
    ctx.replicator_tx
        .as_ref()
        .unwrap()
        .send(ReplicatorMessage::AddTables {
            tables: vec![table_1.clone(), table_2.clone(), table_3.clone()],
        })
        .unwrap();

    sleep(Duration::from_secs(4)).await;

    eventually! {
        ctx.noria.tables().await.unwrap().contains_key(
            &table_1
        ) && ctx.noria.tables().await.unwrap().contains_key(
            &table_2
        ) && ctx.noria.tables().await.unwrap().contains_key(
            &table_3
        )
    }
    let query = "INSERT INTO filter_t1 (id) VALUES (1);
        INSERT INTO filter_t2 (id) VALUES (2);"
        .to_string();
    client.query(&query).await.unwrap();
    check_results!(ctx, "filter_t1", "filter_t1", &[&[DfValue::from(1)]]);
    check_results!(ctx, "filter_t2", "filter_t2", &[&[DfValue::from(2)]]);

    ctx.stop().await;
    client.stop().await;

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_minimal_row_based_replication() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client.query("DROP TABLE IF EXISTS t; CREATE TABLE no_pk (x int, b char(1) default 'a', c int default null, d int default 1);").await.unwrap();
    client.query("DROP TABLE IF EXISTS t; CREATE TABLE no_pk_with_uk (x int, b char(1) default 'a', c int default null, d int default 1, unique key (b));").await.unwrap();
    client.query("DROP TABLE IF EXISTS t; CREATE TABLE pk (x int primary key, b char(1) default 'a', c int default null, d int default 1);").await.unwrap();
    client
        .query("SET binlog_row_image = minimal;")
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Insert some data
    client
        .query("INSERT INTO no_pk (x) VALUES (1);")
        .await
        .unwrap();
    client
        .query("INSERT INTO no_pk_with_uk (x) VALUES (1);")
        .await
        .unwrap();
    client
        .query("INSERT INTO pk (x) VALUES (1);")
        .await
        .unwrap();

    // Check that the data is replicated
    let row = [
        DfValue::Int(1),
        DfValue::from_str_and_collation("a", Collation::Utf8Ci),
        DfValue::None,
        DfValue::Int(1),
    ];
    check_results!(ctx, "no_pk", "no_pk_insert", &[&row]);
    check_results!(ctx, "no_pk_with_uk", "no_pk_with_uk_insert", &[&row]);
    check_results!(ctx, "pk", "pk_insert", &[&row]);

    // update some of the columns
    client
        .query("UPDATE no_pk SET b = 'b' where x = 1;")
        .await
        .unwrap();
    client
        .query("UPDATE no_pk_with_uk SET b = 'b' where x = 1;")
        .await
        .unwrap();
    client
        .query("UPDATE pk SET b = 'b' where x = 1;")
        .await
        .unwrap();

    // Check that the data is replicated
    let row = [
        DfValue::Int(1),
        DfValue::from_str_and_collation("b", Collation::Utf8Ci),
        DfValue::None,
        DfValue::Int(1),
    ];
    check_results!(ctx, "no_pk", "no_pk_update", &[&row]);
    check_results!(ctx, "no_pk_with_uk", "no_pk_with_uk_update", &[&row]);
    check_results!(ctx, "pk", "pk_update", &[&row]);

    // delete the data
    client
        .query("DELETE FROM no_pk where x = 1;")
        .await
        .unwrap();
    client
        .query("DELETE FROM no_pk_with_uk where x = 1;")
        .await
        .unwrap();
    client.query("DELETE FROM pk where x = 1;").await.unwrap();

    // Check that the data is deleted
    check_results!(ctx, "no_pk", "no_pk_delete", &[]);
    check_results!(ctx, "no_pk_with_uk", "no_pk_with_uk_delete", &[]);
    check_results!(ctx, "pk", "pk_delete", &[]);

    shutdown_tx.shutdown().await;
}

/// Replicated updates and deletes must find rows by key when the primary key lists its columns in a
/// different order than the table, including when the key read in table order matches another row.
async fn key_order_replication_inner(url: &str, session_setup: &str, text: fn(&str) -> DfValue) {
    readyset_tracing::init_test_logging();
    let mut client = DbConnection::connect(url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS key_order_ba;
            CREATE TABLE key_order_ba (a int, b int, c int, PRIMARY KEY (b, a));
            INSERT INTO key_order_ba VALUES (1, 2, 0), (2, 1, 0), (3, 4, 0), (4, 3, 0), (5, 6, 0);
            DROP TABLE IF EXISTS key_order_ca;
            CREATE TABLE key_order_ca (a int, b int, c varchar(10), PRIMARY KEY (c, a));
            INSERT INTO key_order_ca VALUES (1, 0, 'x'), (2, 0, 'y'), (3, 0, 'z');",
        )
        .await
        .unwrap();
    if !session_setup.is_empty() {
        client.query(session_setup).await.unwrap();
    }

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    client
        .query(
            "UPDATE key_order_ba SET c = 1 WHERE a = 3 AND b = 4;
            DELETE FROM key_order_ba WHERE a = 1 AND b = 2;
            DELETE FROM key_order_ba WHERE a = 5 AND b = 6;
            UPDATE key_order_ca SET b = 1 WHERE a = 1;
            DELETE FROM key_order_ca WHERE a = 2;",
        )
        .await
        .unwrap();

    let int = DfValue::from;
    check_results!(
        ctx,
        "key_order_ba",
        "key_order_ba",
        &[
            &[int(2), int(1), int(0)],
            &[int(3), int(4), int(1)],
            &[int(4), int(3), int(0)],
        ],
    );
    check_results!(
        ctx,
        "key_order_ca",
        "key_order_ca",
        &[&[int(1), int(1), text("x")], &[int(3), int(0), text("z")]],
    );

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn pgsql_key_order_replication() {
    key_order_replication_inner(&pgsql_url(), "", |s| DfValue::from(s)).await
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_minimal_row_key_order_replication() {
    key_order_replication_inner(&mysql_url(), "SET binlog_row_image = minimal;", |s| {
        DfValue::from_str_and_collation(s, Collation::Utf8AiCi)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_minimal_row_based_replication_empty_row() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query("DROP TABLE IF EXISTS mrbr_empty_row")
        .await
        .unwrap();
    client
        .query("CREATE TABLE mrbr_empty_row(b int default 1)")
        .await
        .unwrap();
    client
        .query("SET binlog_row_image = minimal;")
        .await
        .unwrap();
    client.query("SET sql_mode = '';").await.unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    client
        .query("INSERT INTO mrbr_empty_row () VALUES ();")
        .await
        .unwrap();

    check_results!(
        ctx,
        "mrbr_empty_row",
        "mrbr_empty_row_insert",
        &[&[DfValue::Int(1)]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_minimal_row_based_collation_and_signedness() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query("SET binlog_row_image = minimal;")
        .await
        .unwrap();
    client
        .query("DROP TABLE IF EXISTS mrbr_collation_and_signedness;")
        .await
        .unwrap();
    client.query("CREATE TABLE `mrbr_collation_and_signedness` (`col_1` int NOT NULL, `col_2` blob, `col_3` char(2) DEFAULT NULL, PRIMARY KEY (`col_1`));").await.unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    client
        .query("INSERT INTO `mrbr_collation_and_signedness` (`col_1`, `col_3`) VALUES (0, 'a');")
        .await
        .unwrap();

    check_results!(
        ctx,
        "mrbr_collation_and_signedness",
        "mrbr_collation_and_signedness_insert",
        &[&[
            DfValue::Int(0),
            DfValue::None,
            DfValue::from_str_and_collation("a ", Collation::Utf8Ci)
        ]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_minimal_row_based_char_padding() {
    // REA-5699
    // This test will create a table without PK. The insert will ommit column n, since we are using MRBR it will be deferred to Readyset to fill in the default value.
    // Then we will update the column and ensure that the update is replicated correctly. Because the table has no PK, this will be a full row delete followed by an insert.
    // If we did not chose the right default value, the delete will fail.
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query("SET binlog_row_image = minimal;")
        .await
        .unwrap();
    client.query("SET sql_mode = '';").await.unwrap();
    client
        .query("DROP TABLE IF EXISTS mrbr_char_padding;")
        .await
        .unwrap();
    client
        .query("CREATE TABLE `mrbr_char_padding` (ID INT, n CHAR(10) NOT NULL);")
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    client
        .query("INSERT INTO `mrbr_char_padding` (ID) VALUES (0);")
        .await
        .unwrap();
    client
        .query("UPDATE `mrbr_char_padding` SET n = 'a' WHERE ID = 0;")
        .await
        .unwrap();

    check_results!(
        ctx,
        "mrbr_char_padding",
        "mrbr_char_padding_insert",
        &[&[
            DfValue::Int(0),
            DfValue::from_str_and_collation("a         ", Collation::Utf8Ci),
        ]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_minimal_row_based_binary() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query("SET binlog_row_image = minimal;")
        .await
        .unwrap();
    client.query("SET sql_mode = '';").await.unwrap();
    client
        .query("DROP TABLE IF EXISTS mrbr_binary;")
        .await
        .unwrap();
    client
        .query(
            "CREATE TABLE mrbr_binary (id INT, b BINARY(10) NOT NULL, vb VARBINARY(10) NOT NULL);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    client
        .query("INSERT INTO mrbr_binary (id) VALUES (0);")
        .await
        .unwrap();

    check_results!(
        ctx,
        "mrbr_binary",
        "mrbr_binary_insert",
        &[&[
            DfValue::Int(0),
            DfValue::ByteArray(vec![0; 10].into()),
            DfValue::ByteArray(vec![0; 0].into())
        ]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn mysql_minimal_row_based_blob() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query("SET binlog_row_image = minimal;")
        .await
        .unwrap();
    client.query("SET sql_mode = '';").await.unwrap();
    client
        .query("DROP TABLE IF EXISTS mrbr_blob;")
        .await
        .unwrap();
    client
        .query("CREATE TABLE mrbr_blob (id INT, b BLOB NOT NULL);")
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    client
        .query("INSERT INTO mrbr_blob (id) VALUES (0);")
        .await
        .unwrap();

    check_results!(
        ctx,
        "mrbr_blob",
        "mrbr_blob_insert",
        &[&[DfValue::Int(0), DfValue::ByteArray(vec![].into())]]
    );

    shutdown_tx.shutdown().await;
}

/// Row events replicate into the right columns under `binlog_row_metadata = FULL`, which names
/// row columns after the table's columns. `brm_names` has column names that look like the
/// positional names `MINIMAL` metadata yields, in the opposite order.
async fn mysql_binlog_row_metadata_full_inner(row_image: &str) {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(&format!("SET binlog_row_image = {row_image}"))
        .await
        .unwrap();
    client
        .query(
            "CREATE TABLE brm (
                id INT PRIMARY KEY, name VARCHAR(10), qty INT UNSIGNED,
                kind ENUM('x', 'y') DEFAULT 'x'
            );
            CREATE TABLE brm_names (`@1` INT, `@0` VARCHAR(10), b INT);
            INSERT INTO brm VALUES (1, 'one', 10, 'y');
            INSERT INTO brm_names VALUES (1, 'a', NULL);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let text = |s: &str| DfValue::from_str_and_collation(s, Collation::Utf8AiCi);
    let int = DfValue::Int;
    let uint = DfValue::UnsignedInt;
    let null = DfValue::None;

    client
        .query(
            "INSERT INTO brm (id, name, qty) VALUES (2, NULL, 20), (3, 'three', NULL);
            INSERT INTO brm_names (`@1`, b) VALUES (2, 5);",
        )
        .await
        .unwrap();
    check_results!(
        ctx,
        "brm",
        "brm insert",
        &[
            &[int(1), text("one"), uint(10), int(2)],
            &[int(2), null.clone(), uint(20), int(1)],
            &[int(3), text("three"), null.clone(), int(1)],
        ]
    );
    check_results!(
        ctx,
        "brm_names",
        "brm_names insert",
        &[
            &[int(1), text("a"), null.clone()],
            &[int(2), null.clone(), int(5)],
        ]
    );

    client
        .query(
            "UPDATE brm SET qty = 11 WHERE id = 1;
            UPDATE brm SET name = NULL, kind = 'y' WHERE id = 3;
            UPDATE brm SET name = 'two' WHERE id = 2;
            UPDATE brm_names SET b = 7 WHERE `@1` = 1;
            UPDATE brm_names SET `@0` = 'c' WHERE `@1` = 2;",
        )
        .await
        .unwrap();
    check_results!(
        ctx,
        "brm",
        "brm update",
        &[
            &[int(1), text("one"), uint(11), int(2)],
            &[int(2), text("two"), uint(20), int(1)],
            &[int(3), null.clone(), null.clone(), int(2)],
        ]
    );
    check_results!(
        ctx,
        "brm_names",
        "brm_names update",
        &[&[int(1), text("a"), int(7)], &[int(2), text("c"), int(5)]]
    );

    client
        .query("DELETE FROM brm WHERE id = 2; DELETE FROM brm_names WHERE `@1` = 1;")
        .await
        .unwrap();
    check_results!(
        ctx,
        "brm",
        "brm delete",
        &[
            &[int(1), text("one"), uint(11), int(2)],
            &[int(3), null.clone(), null.clone(), int(2)],
        ]
    );
    check_results!(
        ctx,
        "brm_names",
        "brm_names delete",
        &[&[int(2), text("c"), int(5)]]
    );

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

/// Runs `test` with the upstream's `binlog_row_metadata` set to `FULL`, then restores the original
/// value, even if `test` panics.
async fn with_full_binlog_row_metadata(test: impl Future<Output = ()>) {
    let opts = mysql_async::Opts::from_url(&mysql_url()).unwrap();
    let opts = mysql_async::OptsBuilder::from_opts(opts).db_name(None::<String>);
    let mut upstream = mysql_async::Conn::new(opts).await.unwrap();
    let original: String = upstream
        .query_first("SELECT @@GLOBAL.binlog_row_metadata")
        .await
        .unwrap()
        .unwrap();
    upstream
        .query_drop("SET GLOBAL binlog_row_metadata = FULL")
        .await
        .unwrap();
    let result = AssertUnwindSafe(test).catch_unwind().await;
    upstream
        .exec_drop("SET GLOBAL binlog_row_metadata = ?", (original,))
        .await
        .unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql, modern)]
async fn mysql_binlog_row_metadata_full() {
    with_full_binlog_row_metadata(mysql_binlog_row_metadata_full_inner("FULL")).await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql, modern)]
async fn mysql_binlog_row_metadata_full_with_minimal_row_image() {
    with_full_binlog_row_metadata(mysql_binlog_row_metadata_full_inner("MINIMAL")).await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn alter_table_add_key_mysql() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS test_alter_table_add_key;
            DROP TABLE IF EXISTS test_alter_table_add_key2;
            DROP TABLE IF EXISTS test_alter_table_add_key_bogus;
        CREATE TABLE test_alter_table_add_key (id INT PRIMARY KEY, c INT NOT NULL, d VARCHAR(10));
        CREATE TABLE test_alter_table_add_key2 (id INT PRIMARY KEY);
        CREATE TABLE test_alter_table_add_key_bogus (id INT PRIMARY KEY);
        INSERT INTO test_alter_table_add_key (id, c, d) VALUES (1, 2, 'a');
        INSERT INTO test_alter_table_add_key2 (id) VALUES (2);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "test_alter_table_add_key",
        "Snapshot1",
        &[&[
            DfValue::Int(1),
            DfValue::Int(2),
            DfValue::from_str_and_collation("a", Collation::Utf8Ci)
        ]]
    );

    // Ensure that:
    // 1. The base table exists
    // 2. There is a cache created on previous step
    let tables = ctx.noria.tables().await.unwrap();
    let caches = ctx.noria.views().await.unwrap();
    let relation = Relation::new(Some("public".into()), "test_alter_table_add_key".into());
    assert!(tables.contains_key(&relation));
    assert_eq!(caches.len(), 1);
    let table_id = tables.get(&relation).unwrap();
    let bogus_table = Relation::new(
        Some("public".into()),
        "test_alter_table_add_key_bogus".into(),
    );
    let bogus_table_id = tables.get(&bogus_table).unwrap();

    let verify_tables_and_caches =
        async move |ctx: &mut TestHandle, expected_table_id: &NodeIndex| -> ReadySetResult<()> {
            let tables = ctx.noria.tables().await.unwrap();
            let caches = ctx.noria.views().await.unwrap();
            assert_eq!(tables.len(), 3, "tables.len() = {}", tables.len());
            assert_eq!(caches.len(), 1, "caches.len() = {}", caches.len());
            let table_id_after = tables.get(&relation).unwrap();
            assert_eq!(
                table_id_after, expected_table_id,
                "table_id_after = {:?}, expected_table_id = {:?}",
                table_id_after, expected_table_id
            );
            Ok(())
        };

    // Add a new key
    client
        .query("ALTER TABLE test_alter_table_add_key ADD KEY (c), ADD FOREIGN KEY (c) REFERENCES test_alter_table_add_key2 (id), ADD KEY (c), ADD FULLTEXT KEY (d);")
        .await
        .unwrap();

    // Wait in case of resnapshot for the snapshot to complete
    eventually!(verify_tables_and_caches(&mut ctx, table_id).await.is_ok());

    // trigger resnapshot

    ctx.replicator_tx
        .as_ref()
        .unwrap()
        .send(ReplicatorMessage::ResnapshotTable {
            table: bogus_table.clone(),
        })
        .unwrap();

    eventually!(
            let tables = ctx.noria.tables().await.unwrap();
            let new_bogus_table_id = tables.get(&bogus_table);
            new_bogus_table_id.is_some() && new_bogus_table_id.unwrap() != bogus_table_id
    );

    // Verify again after resnapshot
    verify_tables_and_caches(&mut ctx, table_id).await.unwrap();

    shutdown_tx.shutdown().await;
}

/// Test that transaction batching with intermediate flushes persists the correct
/// replication offset, and that crash recovery correctly skips already-applied
/// rows without re-snapshotting.
///
/// With `replication_batch_size = 3`:
/// 1. Creates table, inserts snapshot row
/// 2. Starts replicator with small batch size
/// 3. Inserts 7 rows in a single transaction
///    - Rows 1-3: accumulated, batch full → flushed via 1 RPC (persisted)
///    - Rows 4-5: accumulated in memory (second batch, not yet full)
///    - Failpoint: crash after 5th row event
/// 4. Verifies partial state: snapshot + rows 1-3 only. Rows 4-5 were in
///    the in-memory accumulator and never reached storage — this confirms
///    only 1 RPC call was made (the first batch).
/// 5. Arms a snapshot failpoint that panics if any table is snapshotted
/// 6. Restarts replicator — crash recovery skips rows 1-3, applies 4-7
/// 7. Verifies all 7 rows present (no re-snapshot panic means recovery
///    used replication)
#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn mysql_transaction_batch_crash_recovery() {
    readyset_tracing::init_test_logging();
    let _fail_scenario = FailScenario::setup();
    let url = mysql_url();

    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "CREATE TABLE batch_crash (id INT PRIMARY KEY, val INT);
             INSERT INTO batch_crash VALUES (0, 100);",
        )
        .await
        .unwrap();

    // Start Readyset with a small batch size to trigger intermediate flushes
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(
        url.to_string(),
        Some(Config {
            replication_batch_size: 3,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Verify snapshot
    ctx.get_results("batch_crash", &[&[DfValue::Int(0), DfValue::Int(100)]])
        .await
        .unwrap();

    // Crash after the 5th row event. With batch_size=3, the first batch
    // (rows 1-3) will have been flushed and persisted via a single RPC.
    // Rows 4-5 are accumulated in the second batch but never flushed.
    static ROW_EVENT_COUNT: AtomicUsize = AtomicUsize::new(0);
    ROW_EVENT_COUNT.store(0, Ordering::SeqCst);

    fail::cfg_callback(failpoints::MYSQL_GTID_ROW_EVENT, move || {
        let count = ROW_EVENT_COUNT.fetch_add(1, Ordering::SeqCst);
        info!(
            "FAILPOINT: mysql-gtid-row-event triggered, count={}",
            count + 1
        );
        if count >= 5 {
            panic!("Injected crash after {} row events", count + 1);
        }
    })
    .unwrap();

    // Insert 7 rows in a single transaction
    client.query("START TRANSACTION;").await.unwrap();
    for i in 1..=7 {
        client
            .query(&format!("INSERT INTO batch_crash VALUES ({}, {});", i, i))
            .await
            .unwrap();
    }
    client.query("COMMIT;").await.unwrap();

    // Let the replicator process events and crash
    sleep(Duration::from_secs(2)).await;
    ctx.stop_repl().await;

    // Verify partial state: snapshot + first batch (rows 1-3) only.
    // Rows 4-5 were in the in-memory accumulator and never persisted.
    // This proves only 1 RPC call was made (the first batch of 3 rows).
    ctx.get_results(
        "batch_crash",
        &[
            &[DfValue::Int(0), DfValue::Int(100)],
            &[DfValue::Int(1), DfValue::Int(1)],
            &[DfValue::Int(2), DfValue::Int(2)],
            &[DfValue::Int(3), DfValue::Int(3)],
        ],
    )
    .await
    .unwrap();

    // Clear crash failpoint and arm the snapshot failpoint: if the
    // replicator attempts to re-snapshot any table, this will panic,
    // proving that recovery must use replication instead.
    fail::cfg(failpoints::MYSQL_GTID_ROW_EVENT, "off").unwrap();
    fail::cfg(
        failpoints::MYSQL_SNAPSHOT_TABLE,
        "panic(re-snapshot should not happen during recovery)",
    )
    .unwrap();

    let telemetry_sender = TelemetrySender::new_no_op();
    ctx.replicator_tx = Some(
        ctx.start_repl(
            Some(Config {
                replication_batch_size: 3,
                ..Default::default()
            }),
            telemetry_sender,
            false,
            ParsingPreset::for_tests(),
        )
        .await
        .unwrap(),
    );
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Verify all rows present after recovery.
    // The replicator should have:
    // - Loaded the persisted offset with event_index=3 (from the first batch)
    // - Skipped rows 1-3 (already applied)
    // - Applied rows 4-7 (remaining in the transaction)
    ctx.get_results(
        "batch_crash",
        &[
            &[DfValue::Int(0), DfValue::Int(100)],
            &[DfValue::Int(1), DfValue::Int(1)],
            &[DfValue::Int(2), DfValue::Int(2)],
            &[DfValue::Int(3), DfValue::Int(3)],
            &[DfValue::Int(4), DfValue::Int(4)],
            &[DfValue::Int(5), DfValue::Int(5)],
            &[DfValue::Int(6), DfValue::Int(6)],
            &[DfValue::Int(7), DfValue::Int(7)],
        ],
    )
    .await
    .unwrap();

    fail::cfg(failpoints::MYSQL_SNAPSHOT_TABLE, "off").unwrap();

    shutdown_tx.shutdown().await;
}

/// Test that transaction batching correctly handles normal replication followed
/// by a crash mid-transaction, and that crash recovery replays the lost rows.
///
/// With `replication_batch_size = 10`:
/// 1. Creates table, inserts snapshot row
/// 2. Inserts 5 rows in transaction A — committed and fully replicated
/// 3. Inserts 5 rows in transaction B — crash after 3rd row event
/// 4. Verifies transaction A data is present but transaction B is not
///    (the batch was never flushed before the panic)
/// 5. Restarts replicator, crash recovery replays transaction B
/// 6. Verifies all data from both transactions is present
#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn mysql_batch_replication_then_crash_recovery() {
    readyset_tracing::init_test_logging();
    let _fail_scenario = FailScenario::setup();
    let url = mysql_url();

    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "CREATE TABLE batch_then_crash (id INT PRIMARY KEY, val INT);
             INSERT INTO batch_then_crash VALUES (0, 100);",
        )
        .await
        .unwrap();

    // Batch size 10 means all 5 rows in a transaction fit in one batch.
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(
        url.to_string(),
        Some(Config {
            replication_batch_size: 10,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Verify snapshot
    ctx.get_results("batch_then_crash", &[&[DfValue::Int(0), DfValue::Int(100)]])
        .await
        .unwrap();

    // Transaction A: 5 rows, committed normally (no failpoint yet)
    client.query("START TRANSACTION;").await.unwrap();
    for i in 1..=5 {
        client
            .query(&format!("INSERT INTO batch_then_crash VALUES ({i}, {i});"))
            .await
            .unwrap();
    }
    client.query("COMMIT;").await.unwrap();

    // Wait for transaction A to be fully replicated
    ctx.get_results(
        "batch_then_crash",
        &[
            &[DfValue::Int(0), DfValue::Int(100)],
            &[DfValue::Int(1), DfValue::Int(1)],
            &[DfValue::Int(2), DfValue::Int(2)],
            &[DfValue::Int(3), DfValue::Int(3)],
            &[DfValue::Int(4), DfValue::Int(4)],
            &[DfValue::Int(5), DfValue::Int(5)],
        ],
    )
    .await
    .unwrap();

    // Now install failpoint: crash after 3rd row event of the NEXT
    // transaction (transaction B). The counter starts at 0 since we
    // install it after transaction A is already replicated.
    static BATCH_ROW_EVENT_COUNT: AtomicUsize = AtomicUsize::new(0);
    BATCH_ROW_EVENT_COUNT.store(0, Ordering::SeqCst);

    fail::cfg_callback(failpoints::MYSQL_GTID_ROW_EVENT, move || {
        let count = BATCH_ROW_EVENT_COUNT.fetch_add(1, Ordering::SeqCst);
        info!("FAILPOINT: batch-then-crash row event, count={}", count + 1);
        if count >= 3 {
            panic!("Injected crash after {} row events", count + 1);
        }
    })
    .unwrap();

    // Transaction B: 5 rows, will crash after 3rd row event.
    // With batch_size=10, none of these rows are flushed before the
    // crash because the batch threshold isn't reached.
    client.query("START TRANSACTION;").await.unwrap();
    for i in 6..=10 {
        client
            .query(&format!("INSERT INTO batch_then_crash VALUES ({i}, {i});"))
            .await
            .unwrap();
    }
    client.query("COMMIT;").await.unwrap();

    // Let the replicator hit the failpoint
    sleep(Duration::from_secs(2)).await;
    ctx.stop_repl().await;

    // Transaction A data should be present, transaction B should NOT
    // (batch was never flushed before the panic)
    ctx.get_results(
        "batch_then_crash",
        &[
            &[DfValue::Int(0), DfValue::Int(100)],
            &[DfValue::Int(1), DfValue::Int(1)],
            &[DfValue::Int(2), DfValue::Int(2)],
            &[DfValue::Int(3), DfValue::Int(3)],
            &[DfValue::Int(4), DfValue::Int(4)],
            &[DfValue::Int(5), DfValue::Int(5)],
        ],
    )
    .await
    .unwrap();

    // Clear failpoint and restart
    fail::cfg(failpoints::MYSQL_GTID_ROW_EVENT, "off").unwrap();

    let telemetry_sender = TelemetrySender::new_no_op();
    ctx.replicator_tx = Some(
        ctx.start_repl(
            Some(Config {
                replication_batch_size: 10,
                ..Default::default()
            }),
            telemetry_sender,
            false,
            ParsingPreset::for_tests(),
        )
        .await
        .unwrap(),
    );
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // After recovery: all data from both transactions should be present
    ctx.get_results(
        "batch_then_crash",
        &[
            &[DfValue::Int(0), DfValue::Int(100)],
            &[DfValue::Int(1), DfValue::Int(1)],
            &[DfValue::Int(2), DfValue::Int(2)],
            &[DfValue::Int(3), DfValue::Int(3)],
            &[DfValue::Int(4), DfValue::Int(4)],
            &[DfValue::Int(5), DfValue::Int(5)],
            &[DfValue::Int(6), DfValue::Int(6)],
            &[DfValue::Int(7), DfValue::Int(7)],
            &[DfValue::Int(8), DfValue::Int(8)],
            &[DfValue::Int(9), DfValue::Int(9)],
            &[DfValue::Int(10), DfValue::Int(10)],
        ],
    )
    .await
    .unwrap();

    shutdown_tx.shutdown().await;
}

/// Test that group commit coalesces multiple transactions and that crash
/// recovery works correctly when a crash occurs mid-group.
///
/// With `group_commit_wait_us = 30_000_000` (30s) and `group_commit_max_trx = 3`:
/// 1. Creates table, inserts snapshot row
/// 2. Runs 3 autocommit transactions — reaches max_trx, group flushes
/// 3. Verifies all 3 transactions replicated
/// 4. Installs failpoint: crash after 3rd row event
/// 5. Runs 2 more transactions (1-row + 5-row), crash during 2nd
///    transaction's 2nd row. The group has NOT been flushed yet (only
///    2 transactions, below the max_trx=3 threshold, and the 30s
///    timeout hasn't expired), so none of these rows reach storage.
/// 6. Verifies only the first 3 transactions' data is present
/// 7. Restarts with short group_commit_wait_us, verifies recovery
///    replays the 2 lost transactions
#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn mysql_group_commit_crash_recovery() {
    readyset_tracing::init_test_logging();
    let _fail_scenario = FailScenario::setup();
    let url = mysql_url();

    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "CREATE TABLE gc_crash (id INT PRIMARY KEY, val INT);
             INSERT INTO gc_crash VALUES (0, 100);",
        )
        .await
        .unwrap();

    // Long wait (300s) ensures the group only flushes when max_trx is
    // reached, giving us precise control over when the flush happens.
    // This needs to be very large because CI machines under load can
    // take >30s to run through the test, which would cause the timeout
    // to expire and flush the group prematurely.
    let config = Config {
        group_commit_max_trx: 3,
        group_commit_wait_us: 300_000_000,
        replication_batch_size: 50_000,
        ..Default::default()
    };

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Verify snapshot
    ctx.get_results("gc_crash", &[&[DfValue::Int(0), DfValue::Int(100)]])
        .await
        .unwrap();

    // Phase 1: Run exactly 3 autocommit transactions.
    // With max_trx=3, the group will flush after the 3rd commit.
    client
        .query("INSERT INTO gc_crash VALUES (1, 1);")
        .await
        .unwrap();
    client
        .query("INSERT INTO gc_crash VALUES (2, 2);")
        .await
        .unwrap();
    client
        .query("INSERT INTO gc_crash VALUES (3, 3);")
        .await
        .unwrap();

    // Wait for group to flush and verify
    ctx.get_results(
        "gc_crash",
        &[
            &[DfValue::Int(0), DfValue::Int(100)],
            &[DfValue::Int(1), DfValue::Int(1)],
            &[DfValue::Int(2), DfValue::Int(2)],
            &[DfValue::Int(3), DfValue::Int(3)],
        ],
    )
    .await
    .unwrap();

    // Phase 2: Install failpoint and run 2 more transactions.
    // Transaction C: 1 row (autocommit)
    // Transaction D: 5 rows (explicit transaction), crash during 2nd row
    //
    // The failpoint fires per row event. Transaction C has 1 row event,
    // transaction D starts with its rows. Crash after 3 total row events
    // (= C's 1 row + D's first 2 rows).
    //
    // With max_trx=3 and only 2 transactions committed before crash,
    // the group hasn't reached the flush threshold and the 30s timeout
    // hasn't expired, so NO rows from this group reach storage.
    static GC_ROW_EVENT_COUNT: AtomicUsize = AtomicUsize::new(0);
    GC_ROW_EVENT_COUNT.store(0, Ordering::SeqCst);

    fail::cfg_callback(failpoints::MYSQL_GTID_ROW_EVENT, move || {
        let count = GC_ROW_EVENT_COUNT.fetch_add(1, Ordering::SeqCst);
        info!("FAILPOINT: gc-crash row event, count={}", count + 1);
        if count >= 3 {
            panic!("Injected crash after {} row events", count + 1);
        }
    })
    .unwrap();

    // Transaction C: single autocommit row
    client
        .query("INSERT INTO gc_crash VALUES (4, 4);")
        .await
        .unwrap();

    // Transaction D: 5 rows, crash will happen during 2nd row
    client.query("START TRANSACTION;").await.unwrap();
    for i in 5..=9 {
        client
            .query(&format!("INSERT INTO gc_crash VALUES ({i}, {i});"))
            .await
            .unwrap();
    }
    client.query("COMMIT;").await.unwrap();

    // Let the replicator hit the failpoint
    sleep(Duration::from_secs(2)).await;
    ctx.stop_repl().await;

    // Only phase 1 data should be present. The group from phase 2
    // was never flushed (below max_trx threshold, timeout not expired).
    ctx.get_results(
        "gc_crash",
        &[
            &[DfValue::Int(0), DfValue::Int(100)],
            &[DfValue::Int(1), DfValue::Int(1)],
            &[DfValue::Int(2), DfValue::Int(2)],
            &[DfValue::Int(3), DfValue::Int(3)],
        ],
    )
    .await
    .unwrap();

    // Clear failpoint and restart with a short group commit window
    // so recovery flushes promptly.
    fail::cfg(failpoints::MYSQL_GTID_ROW_EVENT, "off").unwrap();

    let telemetry_sender = TelemetrySender::new_no_op();
    ctx.replicator_tx = Some(
        ctx.start_repl(
            Some(Config {
                group_commit_max_trx: 3,
                group_commit_wait_us: 500,
                replication_batch_size: 50_000,
                ..Default::default()
            }),
            telemetry_sender,
            false,
            ParsingPreset::for_tests(),
        )
        .await
        .unwrap(),
    );
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // After recovery: all data should be present, including both
    // transactions C and D from the lost group.
    ctx.get_results(
        "gc_crash",
        &[
            &[DfValue::Int(0), DfValue::Int(100)],
            &[DfValue::Int(1), DfValue::Int(1)],
            &[DfValue::Int(2), DfValue::Int(2)],
            &[DfValue::Int(3), DfValue::Int(3)],
            &[DfValue::Int(4), DfValue::Int(4)],
            &[DfValue::Int(5), DfValue::Int(5)],
            &[DfValue::Int(6), DfValue::Int(6)],
            &[DfValue::Int(7), DfValue::Int(7)],
            &[DfValue::Int(8), DfValue::Int(8)],
            &[DfValue::Int(9), DfValue::Int(9)],
        ],
    )
    .await
    .unwrap();

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn alter_table_add_key_postgres() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS test_alter_table_add_key;
            DROP TABLE IF EXISTS test_alter_table_add_key2;
            DROP TABLE IF EXISTS test_alter_table_add_key_bogus;
        CREATE TABLE test_alter_table_add_key (id INT PRIMARY KEY, c INT NOT NULL, d VARCHAR(10));
        CREATE TABLE test_alter_table_add_key2 (id INT PRIMARY KEY);
        CREATE TABLE test_alter_table_add_key_bogus (id INT PRIMARY KEY);
        INSERT INTO test_alter_table_add_key (id, c, d) VALUES (1, 2, 'a');
        INSERT INTO test_alter_table_add_key2 (id) VALUES (2);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();

    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "test_alter_table_add_key",
        "Snapshot1",
        &[&[
            DfValue::Int(1),
            DfValue::Int(2),
            DfValue::from_str_and_collation("a", Collation::Utf8Ci)
        ]]
    );

    // Ensure that:
    // 1. The base table exists
    // 2. There is a cache created on previous step
    let tables = ctx.noria.tables().await.unwrap();
    let caches = ctx.noria.views().await.unwrap();
    let relation = Relation::new(Some("public".into()), "test_alter_table_add_key".into());
    assert!(tables.contains_key(&relation));
    assert_eq!(caches.len(), 1);
    let table_id = tables.get(&relation).unwrap();
    let bogus_table = Relation::new(
        Some("public".into()),
        "test_alter_table_add_key_bogus".into(),
    );
    let bogus_table_id = tables.get(&bogus_table).unwrap();

    let verify_tables_and_caches =
        async move |ctx: &mut TestHandle, expected_table_id: &NodeIndex| -> ReadySetResult<()> {
            let tables = ctx.noria.tables().await.unwrap();
            let caches = ctx.noria.views().await.unwrap();
            assert_eq!(tables.len(), 3, "tables.len() = {}", tables.len());
            assert_eq!(caches.len(), 1, "caches.len() = {}", caches.len());
            let table_id_after = tables.get(&relation).unwrap();
            assert_eq!(
                table_id_after, expected_table_id,
                "table_id_after = {:?}, expected_table_id = {:?}",
                table_id_after, expected_table_id
            );
            Ok(())
        };

    // Add a new key
    client
        .query("CREATE INDEX ON test_alter_table_add_key (c);")
        .await
        .unwrap();

    client
        .query("CREATE INDEX test_alter_table_add_key_c_idx2 ON test_alter_table_add_key (c);")
        .await
        .unwrap();

    client
        .query("CREATE INDEX ON test_alter_table_add_key (c);")
        .await
        .unwrap();
    client
        .query(
            "ALTER TABLE test_alter_table_add_key
  ADD CONSTRAINT myfk
  FOREIGN KEY (c) REFERENCES test_alter_table_add_key2 (id);",
        )
        .await
        .unwrap();

    eventually!(verify_tables_and_caches(&mut ctx, table_id).await.is_ok());

    // trigger resnapshot

    ctx.replicator_tx
        .as_ref()
        .unwrap()
        .send(ReplicatorMessage::ResnapshotTable {
            table: bogus_table.clone(),
        })
        .unwrap();

    eventually!(
            let tables = ctx.noria.tables().await.unwrap();
            let new_bogus_table_id = tables.get(&bogus_table);
            new_bogus_table_id.is_some() && new_bogus_table_id.unwrap() != bogus_table_id
    );

    // Verify again after resnapshot
    verify_tables_and_caches(&mut ctx, table_id).await.unwrap();

    shutdown_tx.shutdown().await;
}

/// Test that `INSERT INTO ... SELECT FROM ...` executed via binlog replication
/// correctly replicates rows into a table that was created during replication
/// (not during snapshot). This exercises the interaction between group commit
/// batching and DDL processing: the CREATE TABLE for the destination table and
/// the subsequent INSERT rows must not be bundled into the same replication
/// batch, because that causes the just-created table's mutator lookup to fail
/// and be negatively cached — silently discarding the rows.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql)]
async fn mysql_insert_select_after_create_table() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    // Create the source table (schema only) during snapshot.
    client
        .query(
            "DROP TABLE IF EXISTS insert_select_src CASCADE;
             DROP TABLE IF EXISTS insert_select_dst CASCADE;
             CREATE TABLE insert_select_src (id INT PRIMARY KEY, val INT);",
        )
        .await
        .unwrap();

    // Use a large group commit window so the INSERT rows are guaranteed to
    // still be pending when the CREATE TABLE DDL arrives from the binlog.
    let config = Config {
        group_commit_wait_us: 10_000_000, // 10 seconds
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Insert rows into the source table AFTER snapshot — these arrive via
    // binlog replication and sit in the group commit pending buffer. When
    // the following CREATE TABLE DDL arrives, the connector flushes them
    // together with the DDL in the same batch, which triggers the bug:
    // the just-created destination table's mutator lookup fails, gets
    // negatively cached, and subsequent row actions are discarded.
    client
        .query(
            "INSERT INTO insert_select_src (id, val) VALUES (1, 10), (2, 20), (3, 30);
             CREATE TABLE insert_select_dst (id INT PRIMARY KEY, val INT);
             INSERT INTO insert_select_dst (id, val) SELECT id, val FROM insert_select_src;",
        )
        .await
        .unwrap();

    // The source table should have all three rows via replication.
    check_results!(
        ctx,
        "insert_select_src",
        "Source",
        &[
            &[DfValue::Int(1), DfValue::Int(10)],
            &[DfValue::Int(2), DfValue::Int(20)],
            &[DfValue::Int(3), DfValue::Int(30)],
        ]
    );

    // The destination table should also have all three rows.
    check_results!(
        ctx,
        "insert_select_dst",
        "InsertSelect",
        &[
            &[DfValue::Int(1), DfValue::Int(10)],
            &[DfValue::Int(2), DfValue::Int(20)],
            &[DfValue::Int(3), DfValue::Int(30)],
        ]
    );

    shutdown_tx.shutdown().await;
}

/// Test that compressed transactions (TRANSACTION_PAYLOAD_EVENT) participate
/// in group commit alongside uncompressed transactions.
///
/// With `group_commit_max_trx = 3` and a 30-second wait window:
/// 1. Uncompressed INSERT (trx 1) — coalesces, group not full
/// 2. Compressed INSERT  (trx 2) — coalesces, group not full
///    → Verify data is NOT yet visible (still in pending buffer)
/// 3. Compressed INSERT  (trx 3) — group reaches max_trx → flush
///    → Verify all three rows appear promptly
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn mysql_compressed_transaction_flushes_group_commit() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    // Set up table during snapshot (compression OFF for snapshot data).
    client
        .query(
            "DROP TABLE IF EXISTS gc_compress_test CASCADE;
             CREATE TABLE gc_compress_test (id INT PRIMARY KEY, val INT);",
        )
        .await
        .unwrap();

    // Long wait window so the timeout never fires during the test.
    // max_trx = 3 so the group flushes after exactly 3 committed
    // transactions regardless of how they are encoded.
    let config = Config {
        group_commit_wait_us: 30_000_000, // 30 seconds
        group_commit_max_trx: 3,
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Trx 1: uncompressed INSERT — coalesces in group commit.
    client
        .query("INSERT INTO gc_compress_test VALUES (1, 10)")
        .await
        .unwrap();

    // Trx 2: compressed INSERT — coalesces (2 < 3).
    client
        .query("SET binlog_transaction_compression = 'ON'")
        .await
        .unwrap();
    client
        .query("INSERT INTO gc_compress_test VALUES (2, 20)")
        .await
        .unwrap();

    // Data should NOT be visible yet — the group has 2 transactions,
    // below the max_trx threshold of 3.
    sleep(Duration::from_secs(2)).await;
    let result = ctx.get_results_inner(None, "gc_compress_test").await;
    assert!(
        result.is_err() || result.unwrap().is_empty(),
        "expected no rows before group commit flush"
    );

    // Trx 3: compressed INSERT — reaches max_trx, triggers flush.
    client
        .query("INSERT INTO gc_compress_test VALUES (3, 30)")
        .await
        .unwrap();
    client
        .query("SET binlog_transaction_compression = 'OFF'")
        .await
        .unwrap();

    // All three rows should appear promptly.
    check_results!(
        ctx,
        "gc_compress_test",
        "CompressedFlush",
        &[
            &[DfValue::Int(1), DfValue::Int(10)],
            &[DfValue::Int(2), DfValue::Int(20)],
            &[DfValue::Int(3), DfValue::Int(30)],
        ]
    );

    shutdown_tx.shutdown().await;
}

/// Test that TRUNCATE arriving during group commit is deferred and processed
/// separately from the pending row actions. Uses two tables: an INSERT into
/// table A sits in the group commit buffer, then a TRUNCATE on table B
/// arrives. The TRUNCATE must not be bundled with the flushed INSERT — they
/// share the same offset, and the storage layer would drop the second
/// TableAction as "already processed".
/// placeholder to trigger build
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql)]
async fn mysql_truncate_during_group_commit() {
    readyset_tracing::init_test_logging();
    let url = mysql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    // Snapshot: two tables, one row each.
    client
        .query(
            "DROP TABLE IF EXISTS gc_trunc_a CASCADE;
             DROP TABLE IF EXISTS gc_trunc_b CASCADE;
             CREATE TABLE gc_trunc_a (id INT PRIMARY KEY, val INT);
             CREATE TABLE gc_trunc_b (id INT PRIMARY KEY, val INT);
             INSERT INTO gc_trunc_a VALUES (1, 10);
             INSERT INTO gc_trunc_b VALUES (1, 100);",
        )
        .await
        .unwrap();

    let config = Config {
        group_commit_wait_us: 10_000_000, // 10 seconds
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Verify snapshot.
    check_results!(
        ctx,
        "gc_trunc_a",
        "SnapshotA",
        &[&[DfValue::Int(1), DfValue::Int(10)]]
    );
    check_results!(
        ctx,
        "gc_trunc_b",
        "SnapshotB",
        &[&[DfValue::Int(1), DfValue::Int(100)]]
    );

    // INSERT into table A (sits in group commit), then TRUNCATE table B.
    client
        .query(
            "INSERT INTO gc_trunc_a VALUES (2, 20);
             TRUNCATE TABLE gc_trunc_b;",
        )
        .await
        .unwrap();

    // Table A should have both rows (original + new insert).
    check_results!(
        ctx,
        "gc_trunc_a",
        "AfterInsert",
        &[
            &[DfValue::Int(1), DfValue::Int(10)],
            &[DfValue::Int(2), DfValue::Int(20)],
        ]
    );

    // Table B should be empty after truncate.
    check_results!(ctx, "gc_trunc_b", "AfterTruncate", &[]);

    shutdown_tx.shutdown().await;
}

/// Helper to create a cache for a given SELECT statement and read the results.
async fn get_results_for_query(
    ctx: &mut TestHandle,
    cache_name: &str,
    select_stmt: &str,
    expected_results: &[&[DfValue]],
) {
    let cache_name = cache_name.to_string();
    let select_stmt = select_stmt.to_string();
    let _: ReadySetResult<Vec<Vec<DfValue>>> = eventually! {
        attempts: 40,
        sleep: Duration::from_millis(500),
        run_test: {
            get_results_for_query_inner(ctx, &cache_name, &select_stmt).await
        },
        then_assert: |res| {
            let res = res.unwrap();
            assert_eq!(res, expected_results);
            Ok(res)
        }
    };
}

async fn get_results_for_query_inner(
    ctx: &mut TestHandle,
    cache_name: &str,
    select_stmt: &str,
) -> ReadySetResult<Vec<Vec<DfValue>>> {
    ctx.controller()
        .await
        .extend_recipe(ChangeList::from_changes(
            vec![
                Change::Drop {
                    name: Relation::new(Some("public".into()), cache_name.into()),
                    if_exists: true,
                },
                Change::CreateCache(CreateCache {
                    name: Some(Relation::new(Some("public".into()), cache_name.into())),
                    statement: Box::new(
                        parse_select(readyset_sql::Dialect::MySQL, select_stmt).unwrap(),
                    ),
                    trx_cache_policy: readyset_sql::ast::TrxCachePolicy::Never,
                    schema_generation_used: None,
                    topk_buffer_multiplier: None,
                }),
            ],
            Dialect::DEFAULT_MYSQL,
        ))
        .await?;
    let mut getter = ctx
        .controller()
        .await
        .view(Relation::new(Some("public".into()), cache_name.into()))
        .await?
        .into_reader_handle()
        .unwrap();
    let results = getter.lookup(&[0.into()], Dialect::DEFAULT_MYSQL).await?;
    let mut results = results.into_vec();
    results.sort();
    Ok(results)
}

/// Tests MySQL INVISIBLE column support end-to-end:
/// 1. Snapshot: table with invisible column is snapshotted with all data
/// 2. Caches: SELECT * excludes invisible column; explicit columns include it
/// 3. Replication: INSERT via binlog reflects in both caches
/// 4. DDL replication: a new table created after snapshot also works
async fn mysql_invisible_column_inner() {
    let url = &mysql_url();
    let mut client = DbConnection::connect(url).await.unwrap();

    // Set up initial table before starting replication
    client
        .query(
            "
            DROP TABLE IF EXISTS `invisible_col` CASCADE;
            DROP TABLE IF EXISTS `invisible_col2` CASCADE;
            CREATE TABLE `invisible_col` (
                id int NOT NULL PRIMARY KEY,
                visible_col int DEFAULT NULL,
                hidden_col int DEFAULT NULL INVISIBLE
            );
            INSERT INTO `invisible_col` (id, visible_col, hidden_col) VALUES (1, 10, 100);
            INSERT INTO `invisible_col` (id, visible_col, hidden_col) VALUES (2, 20, 200);",
        )
        .await
        .unwrap();

    // Use OnlySqlparser because nom-sql does not yet parse the INVISIBLE keyword
    let mut builder = Builder::for_tests();
    builder.set_dialect(sql_dialect_from_url(url));
    builder.set_parsing_preset(ParsingPreset::OnlySqlparser);
    let (mut ctx, shutdown_tx) =
        TestHandle::start_noria_with_builder(url.to_string(), None, builder)
            .await
            .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // 1) Snapshot: SELECT * via check_results! excludes the invisible column
    check_results!(
        ctx,
        "invisible_col",
        "Snapshot",
        &[
            &[DfValue::Int(1), DfValue::Int(10)],
            &[DfValue::Int(2), DfValue::Int(20)],
        ]
    );

    // 2a) Cache with SELECT * should exclude the invisible column
    get_results_for_query(
        &mut ctx,
        "q_invisible_star",
        "SELECT * FROM `public`.`invisible_col`",
        &[
            &[DfValue::Int(1), DfValue::Int(10)],
            &[DfValue::Int(2), DfValue::Int(20)],
        ],
    )
    .await;

    // 2b) Cache with explicit columns should include the invisible column
    get_results_for_query(
        &mut ctx,
        "q_invisible_all",
        "SELECT `id`, `visible_col`, `hidden_col` FROM `public`.`invisible_col`",
        &[
            &[DfValue::Int(1), DfValue::Int(10), DfValue::Int(100)],
            &[DfValue::Int(2), DfValue::Int(20), DfValue::Int(200)],
        ],
    )
    .await;

    // 3) Replication: insert a new row via binlog and verify both caches update
    client
        .query("INSERT INTO `invisible_col` (id, visible_col, hidden_col) VALUES (3, 30, 300);")
        .await
        .unwrap();

    get_results_for_query(
        &mut ctx,
        "q_invisible_star",
        "SELECT * FROM `public`.`invisible_col`",
        &[
            &[DfValue::Int(1), DfValue::Int(10)],
            &[DfValue::Int(2), DfValue::Int(20)],
            &[DfValue::Int(3), DfValue::Int(30)],
        ],
    )
    .await;

    get_results_for_query(
        &mut ctx,
        "q_invisible_all",
        "SELECT `id`, `visible_col`, `hidden_col` FROM `public`.`invisible_col`",
        &[
            &[DfValue::Int(1), DfValue::Int(10), DfValue::Int(100)],
            &[DfValue::Int(2), DfValue::Int(20), DfValue::Int(200)],
            &[DfValue::Int(3), DfValue::Int(30), DfValue::Int(300)],
        ],
    )
    .await;

    // 4) DDL replication: create a new table with invisible column after snapshot
    client
        .query(
            "
            CREATE TABLE `invisible_col2` (
                id int NOT NULL PRIMARY KEY,
                a int DEFAULT NULL,
                b int DEFAULT NULL INVISIBLE
            );
            INSERT INTO `invisible_col2` (id, a, b) VALUES (1, 11, 111);",
        )
        .await
        .unwrap();

    // Verify the replicated table's SELECT * excludes invisible column
    get_results_for_query(
        &mut ctx,
        "q_invisible2_star",
        "SELECT * FROM `public`.`invisible_col2`",
        &[&[DfValue::Int(1), DfValue::Int(11)]],
    )
    .await;

    // Verify explicit columns include invisible column
    get_results_for_query(
        &mut ctx,
        "q_invisible2_all",
        "SELECT `id`, `a`, `b` FROM `public`.`invisible_col2`",
        &[&[DfValue::Int(1), DfValue::Int(11), DfValue::Int(111)]],
    )
    .await;

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql, modern)]
async fn mysql_invisible_column() {
    mysql_invisible_column_inner().await;
}
/// Test that group commit coalesces multiple transactions into a single
/// batch. With `group_commit_max_trx = 3` and a long wait window, three
/// autocommit INSERTs should all arrive together after the third commit
/// triggers the group flush.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_group_commit_coalesces_transactions() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS gc_coal_test CASCADE;
             CREATE TABLE gc_coal_test (id INT PRIMARY KEY, val INT);
             INSERT INTO gc_coal_test VALUES (0, 0);",
        )
        .await
        .unwrap();

    // Long wait window so the timeout never fires during the test.
    // max_trx = 3 so the group flushes after exactly 3 committed
    // transactions.
    let config = Config {
        group_commit_wait_us: 30_000_000, // 30 seconds
        group_commit_max_trx: 3,
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Verify snapshot row
    check_results!(
        ctx,
        "gc_coal_test",
        "Snapshot",
        &[&[DfValue::Int(0), DfValue::Int(0)]]
    );

    // Trx 1: autocommit INSERT — coalesces, group not full.
    client
        .query("INSERT INTO gc_coal_test VALUES (1, 10)")
        .await
        .unwrap();

    // Trx 2: autocommit INSERT — coalesces, group not full.
    client
        .query("INSERT INTO gc_coal_test VALUES (2, 20)")
        .await
        .unwrap();

    // Verify data is NOT visible during the group commit window. Poll
    // repeatedly so we actively assert the snapshot count stays stable —
    // if any new row appears, group commit is not coalescing as expected.
    // The poll window is well below `group_commit_wait_us` (30s) so the
    // timeout cannot fire and confound the test.
    let poll_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < poll_deadline {
        if let Ok(rows) = ctx.get_results_inner(None, "gc_coal_test").await {
            assert_eq!(
                rows.len(),
                1,
                "expected only snapshot row before group commit flush, got: {rows:?}"
            );
        }
        sleep(Duration::from_millis(100)).await;
    }

    // Trx 3: autocommit INSERT — reaches max_trx, triggers flush.
    client
        .query("INSERT INTO gc_coal_test VALUES (3, 30)")
        .await
        .unwrap();

    // All three should appear together.
    check_results!(
        ctx,
        "gc_coal_test",
        "AfterFlush",
        &[
            &[DfValue::Int(0), DfValue::Int(0)],
            &[DfValue::Int(1), DfValue::Int(10)],
            &[DfValue::Int(2), DfValue::Int(20)],
            &[DfValue::Int(3), DfValue::Int(30)],
        ]
    );

    shutdown_tx.shutdown().await;
}

/// A write to one table also advances the replication offset recorded for the tables it leaves
/// alone, so that every table restarts from a recent position.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn pgsql_write_advances_offset_of_idle_tables() {
    async fn offset_of(
        ctx: &TestHandle,
        table: &Relation,
    ) -> replication_offset::ReplicationOffset {
        let offsets = ctx
            .controller()
            .await
            .replication_offsets(None)
            .await
            .unwrap();
        offsets.tables.get(table).unwrap().clone().unwrap()
    }

    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS offset_hot CASCADE;
             DROP TABLE IF EXISTS offset_idle CASCADE;
             CREATE TABLE offset_hot (id INT PRIMARY KEY);
             CREATE TABLE offset_idle (id INT PRIMARY KEY);",
        )
        .await
        .unwrap();
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let idle = Relation::new(Some("public".into()), "offset_idle".into());
    let before = offset_of(&ctx, &idle).await;
    client
        .query("INSERT INTO offset_hot VALUES (1)")
        .await
        .unwrap();
    eventually!(attempts: 40, sleep: Duration::from_millis(250), {
        offset_of(&ctx, &idle).await > before
    });

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

async fn table_offset(ctx: &TestHandle, table: &str) -> replication_offset::ReplicationOffset {
    let offsets = ctx
        .controller()
        .await
        .replication_offsets(None)
        .await
        .unwrap();
    let table = Relation::new(Some("public".into()), table.into());
    offsets.tables.get(&table).unwrap().clone().unwrap()
}

/// Replicates the tables `offset_hot` and `offset_idle`, flushing each commit on its own, with a
/// log position due every `status_update_interval_secs`.
async fn replicate_hot_and_idle_tables(
    status_update_interval_secs: u16,
) -> (TestHandle, ShutdownSender, DbConnection) {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS offset_hot CASCADE;
             DROP TABLE IF EXISTS offset_idle CASCADE;
             CREATE TABLE offset_hot (id INT PRIMARY KEY);
             CREATE TABLE offset_idle (id INT PRIMARY KEY);",
        )
        .await
        .unwrap();
    let config = Config {
        status_update_interval_secs,
        group_commit_max_trx: 1,
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url, Some(config)).await.unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();
    (ctx, shutdown_tx, client)
}

/// Inserts `id` into `offset_hot` and waits for Readyset to apply it.
async fn write_to_hot_table(ctx: &TestHandle, client: &mut DbConnection, id: i32) {
    use replication_offset::postgres::{Lsn, PostgresPosition};

    let DbConnection::PostgreSQL(pg, _) = &*client else {
        unreachable!("connected to Postgres")
    };
    let wal_before: Lsn = pg
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await
        .unwrap()
        .get::<_, String>(0)
        .parse()
        .unwrap();
    client
        .query(&format!("INSERT INTO offset_hot VALUES ({id})"))
        .await
        .unwrap();
    // The table is past the INSERT once its offset is of a commit logged after `wal_before`.
    eventually!(attempts: 40, sleep: Duration::from_millis(250), {
        let hot = table_offset(ctx, "offset_hot").await;
        PostgresPosition::try_from(&hot).unwrap().commit_lsn.as_i64() > wal_before.as_i64()
    });
}

/// Waits for `offset_idle` to be recorded at the replication offset of `offset_hot`, which is
/// where a log position that came with the last write puts it.
async fn idle_table_catches_up(ctx: &TestHandle) {
    eventually!(attempts: 40, sleep: Duration::from_millis(250), {
        table_offset(ctx, "offset_idle").await == table_offset(ctx, "offset_hot").await
    });
}

/// A commit only carries a log position once per status update interval, so within the interval
/// a write leaves the replication offset of an idle table alone.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn pgsql_idle_table_offset_waits_for_the_interval() {
    let (ctx, shutdown_tx, mut client) = replicate_hot_and_idle_tables(60).await;

    // The first commit carries a log position.
    write_to_hot_table(&ctx, &mut client, 1).await;
    idle_table_catches_up(&ctx).await;

    let recorded = table_offset(&ctx, "offset_idle").await;
    write_to_hot_table(&ctx, &mut client, 2).await;
    // Long enough for a log position that came with the write to have been recorded.
    sleep(Duration::from_millis(500)).await;
    assert_eq!(table_offset(&ctx, "offset_idle").await, recorded);

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

/// A log position that a commit did not carry is reported once the stream goes idle, so an idle
/// table does not stay behind.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres)]
async fn pgsql_idle_table_offset_follows_once_the_stream_is_idle() {
    let (ctx, shutdown_tx, mut client) = replicate_hot_and_idle_tables(1).await;

    write_to_hot_table(&ctx, &mut client, 1).await;
    idle_table_catches_up(&ctx).await;

    write_to_hot_table(&ctx, &mut client, 2).await;
    idle_table_catches_up(&ctx).await;

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

/// Test that a single transaction is flushed after the group commit
/// timeout expires, even if max_trx is not reached.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_group_commit_timeout_flush() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS gc_timeout_test CASCADE;
             CREATE TABLE gc_timeout_test (id INT PRIMARY KEY, val INT);
             INSERT INTO gc_timeout_test VALUES (0, 0);",
        )
        .await
        .unwrap();

    // Short timeout, high max_trx so the timeout fires before max_trx.
    // 50ms is short enough to keep the test fast but long enough that the
    // WAL event reliably arrives and the COMMIT is processed before the
    // group commit deadline expires — otherwise the timeout would fire
    // with nothing pending and the test wouldn't actually exercise the
    // timeout-based flush path.
    let config = Config {
        group_commit_wait_us: 50_000, // 50ms
        group_commit_max_trx: 10_000, // effectively never by count
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "gc_timeout_test",
        "Snapshot",
        &[&[DfValue::Int(0), DfValue::Int(0)]]
    );

    // Single INSERT — should appear after timeout flush.
    client
        .query("INSERT INTO gc_timeout_test VALUES (1, 10)")
        .await
        .unwrap();

    check_results!(
        ctx,
        "gc_timeout_test",
        "AfterTimeout",
        &[
            &[DfValue::Int(0), DfValue::Int(0)],
            &[DfValue::Int(1), DfValue::Int(10)],
        ]
    );

    shutdown_tx.shutdown().await;
}

/// Test that TRUNCATE arriving during group commit is deferred and
/// processed separately from the pending row actions. An INSERT into
/// table A sits in the group commit buffer, then a TRUNCATE on table B
/// arrives. Both must be applied correctly.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_truncate_during_group_commit() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    // Snapshot: two tables, one row each.
    client
        .query(
            "DROP TABLE IF EXISTS gc_trunc_a CASCADE;
             DROP TABLE IF EXISTS gc_trunc_b CASCADE;
             CREATE TABLE gc_trunc_a (id INT PRIMARY KEY, val INT);
             CREATE TABLE gc_trunc_b (id INT PRIMARY KEY, val INT);
             INSERT INTO gc_trunc_a VALUES (1, 10);
             INSERT INTO gc_trunc_b VALUES (1, 100);",
        )
        .await
        .unwrap();

    let config = Config {
        group_commit_wait_us: 10_000_000, // 10 seconds
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Verify snapshot.
    check_results!(
        ctx,
        "gc_trunc_a",
        "SnapshotA",
        &[&[DfValue::Int(1), DfValue::Int(10)]]
    );
    check_results!(
        ctx,
        "gc_trunc_b",
        "SnapshotB",
        &[&[DfValue::Int(1), DfValue::Int(100)]]
    );

    // INSERT into table A (sits in group commit), then TRUNCATE table B.
    client
        .query("INSERT INTO gc_trunc_a VALUES (2, 20)")
        .await
        .unwrap();
    client.query("TRUNCATE TABLE gc_trunc_b").await.unwrap();

    // Table A should have both rows (original + new insert).
    check_results!(
        ctx,
        "gc_trunc_a",
        "AfterInsert",
        &[
            &[DfValue::Int(1), DfValue::Int(10)],
            &[DfValue::Int(2), DfValue::Int(20)],
        ]
    );

    // Table B should be empty after truncate.
    check_results!(ctx, "gc_trunc_b", "AfterTruncate", &[]);

    shutdown_tx.shutdown().await;
}

/// Test that a CREATE TABLE (DDL) arriving during group commit is deferred
/// and processed separately. Pending row actions are flushed first, then
/// the DDL is applied.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_ddl_during_group_commit() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    client
        .query(
            "DROP TABLE IF EXISTS gc_ddl_src CASCADE;
             DROP TABLE IF EXISTS gc_ddl_new CASCADE;
             CREATE TABLE gc_ddl_src (id INT PRIMARY KEY, val INT);
             INSERT INTO gc_ddl_src VALUES (1, 10);",
        )
        .await
        .unwrap();

    // Use a large group commit window so the INSERT rows are guaranteed to
    // still be pending when the CREATE TABLE DDL arrives.
    let config = Config {
        group_commit_wait_us: 10_000_000, // 10 seconds
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    check_results!(
        ctx,
        "gc_ddl_src",
        "Snapshot",
        &[&[DfValue::Int(1), DfValue::Int(10)]]
    );

    // INSERT into source table (sits in group commit buffer), then DDL.
    client
        .query("INSERT INTO gc_ddl_src VALUES (2, 20)")
        .await
        .unwrap();
    client
        .query("CREATE TABLE gc_ddl_new (id INT PRIMARY KEY, val INT)")
        .await
        .unwrap();

    // Source table should have both rows.
    check_results!(
        ctx,
        "gc_ddl_src",
        "AfterDDL",
        &[
            &[DfValue::Int(1), DfValue::Int(10)],
            &[DfValue::Int(2), DfValue::Int(20)],
        ]
    );

    // Insert into the new table and verify it's replicated.
    client
        .query("INSERT INTO gc_ddl_new VALUES (1, 100)")
        .await
        .unwrap();

    check_results!(
        ctx,
        "gc_ddl_new",
        "NewTableAfterDDL",
        &[&[DfValue::Int(1), DfValue::Int(100)]]
    );

    shutdown_tx.shutdown().await;
}

/// Regression test for a position-tracking bug in the PG group commit state
/// machine. When a row-producing transaction is coalesced (`should_flush_group`
/// returns false, `next_action` keeps looping without flushing), and the next
/// transaction begins with `WalEvent::Begin`, `cur_pos` is clobbered to
/// `(T_next.final_lsn, 0)` by `PostgresPosition::commit_start`. If that next
/// transaction is a `TRUNCATE` on a *different* table, the `WalEvent::Truncate`
/// arm of `next_action` flushes the pending row actions and returns them
/// tagged with the clobbered `cur_pos` — leaving the base table holding
/// those rows with a replication offset whose `lsn` component is the `0`
/// sentinel.
///
/// The correct behavior is for the flushed rows to carry the position of the
/// last fully-processed COMMIT (non-zero `lsn`), not the sentinel start
/// position of an in-progress transaction. A non-zero `lsn` is what the
/// connector subsequently propagates into standby status updates, so the bug
/// can cause `Lsn(0)` to be ACKed to the upstream WAL slot.
///
/// A plain end-to-end check doesn't catch the bug because the buggy offset
/// is transient: T_trunc's subsequent COMMIT returns a `LogPosition` action,
/// and `handle_log_position` advances *every* table whose offset is behind
/// the COMMIT's position — including `gc_pos_a` with its bogus
/// `(T_trunc.final_lsn, 0)` — masking the violation before it can be
/// observed. This test uses a failpoint at `POSTGRES_NEXT_WAL_EVENT` to
/// crash the replicator after the Truncate event has been processed but
/// before the COMMIT of the truncate transaction arrives, preserving the
/// buggy offset for inspection.
#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn pgsql_group_commit_truncate_preserves_pending_position() {
    readyset_tracing::init_test_logging();
    let _fail_scenario = FailScenario::setup();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();

    // Snapshot phase: both tables start with one row.
    client
        .query(
            "DROP TABLE IF EXISTS gc_pos_a CASCADE;
             DROP TABLE IF EXISTS gc_pos_b CASCADE;
             CREATE TABLE gc_pos_a (id INT PRIMARY KEY, val INT);
             CREATE TABLE gc_pos_b (id INT PRIMARY KEY, val INT);
             INSERT INTO gc_pos_a VALUES (1, 10);
             INSERT INTO gc_pos_b VALUES (1, 100);",
        )
        .await
        .unwrap();

    // Long wait window: the INSERT into gc_pos_a must stay in the group
    // commit buffer until the TRUNCATE on gc_pos_b arrives, so we actually
    // reach the Truncate-with-pending-rows branch in `next_action` rather
    // than flushing at the earlier COMMIT.
    let config = Config {
        group_commit_wait_us: 10_000_000, // 10 seconds
        group_commit_max_trx: 20,
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    // Sanity-check the snapshot landed.
    check_results!(
        ctx,
        "gc_pos_a",
        "SnapshotA",
        &[&[DfValue::Int(1), DfValue::Int(10)]]
    );
    check_results!(
        ctx,
        "gc_pos_b",
        "SnapshotB",
        &[&[DfValue::Int(1), DfValue::Int(100)]]
    );

    // Capture the snapshot offset for gc_pos_a so we can verify later
    // that the test actually exercised the post-INSERT flush path (i.e.
    // that the offset advanced beyond the snapshot state).
    let table_a = Relation::new(Some("public".into()), "gc_pos_a".into());
    let snapshot_a_pos = {
        let offsets = ctx
            .controller()
            .await
            .replication_offsets(None)
            .await
            .expect("replication_offsets RPC");
        let a_offset = offsets
            .tables
            .get(&table_a)
            .and_then(|o| o.as_ref())
            .cloned()
            .expect("gc_pos_a has a snapshot offset");
        replication_offset::postgres::PostgresPosition::try_from(&a_offset)
            .expect("gc_pos_a snapshot offset is a postgres position")
    };

    // Install a failpoint on WAL event fetch that panics after 4 events
    // have been fetched post-install. The replicator has already consumed
    // an empty startup transaction (the readyset_snapshot_done marker) and
    // the `BEGIN` of our INSERT transaction by the time the failpoint is
    // armed, so the 4 events we actually count are:
    //   1. Insert row for gc_pos_a
    //   2. COMMIT of the INSERT transaction (coalesced, not flushed)
    //   3. BEGIN of the TRUNCATE transaction (clobbers cur_pos.lsn to 0)
    //   4. Truncate event (pending > 0 → flush, return bogus position
    //      `(T2.final_lsn, 0)`; the Truncate is stashed in `peek` and
    //      processed on the next `next_action` call, which updates
    //      gc_pos_b's offset separately)
    //
    // Panicking on the 5th callback (before the COMMIT of the TRUNCATE
    // transaction is fetched) prevents the Commit arm from returning a
    // `LogPosition` action that would otherwise mask the bug by advancing
    // gc_pos_a's offset to the COMMIT position.
    static WAL_EVENT_COUNT: AtomicUsize = AtomicUsize::new(0);
    WAL_EVENT_COUNT.store(0, Ordering::SeqCst);
    fail::cfg_callback(failpoints::POSTGRES_NEXT_WAL_EVENT, move || {
        let count = WAL_EVENT_COUNT.fetch_add(1, Ordering::SeqCst);
        info!(
            "FAILPOINT: pgsql_group_commit_truncate wal event, count={}",
            count + 1,
        );
        if count >= 4 {
            panic!(
                "Injected crash after {} wal events (preventing the \
                 truncate-transaction COMMIT's LogPosition from masking \
                 gc_pos_a's buggy offset)",
                count + 1,
            );
        }
    })
    .unwrap();

    // Trx 1: INSERT into gc_pos_a — coalesced in the group commit buffer
    // because max_trx=20 and wait=10s are both far from being reached.
    client
        .query("INSERT INTO gc_pos_a VALUES (2, 20)")
        .await
        .unwrap();

    // Trx 2: TRUNCATE gc_pos_b — this forces the Truncate arm of
    // `next_action` to flush gc_pos_a's pending row before processing the
    // TRUNCATE. The flush is the critical code path exercised by this
    // test: BEGIN of this transaction clobbers `cur_pos` to
    // `(T2.final_lsn, 0)` before the Truncate arm is reached.
    client.query("TRUNCATE TABLE gc_pos_b").await.unwrap();

    // Wait for the replicator to hit the failpoint and panic, then stop
    // the replicator task so we can inspect the controller state without
    // further mutations.
    sleep(Duration::from_secs(2)).await;
    ctx.stop_repl().await;

    // Clear the failpoint so we don't leak it to other tests.
    fail::cfg(failpoints::POSTGRES_NEXT_WAL_EVENT, "off").unwrap();

    // Assert the invariant: gc_pos_a's replication offset must have
    // advanced past the snapshot (i.e. the INSERT was actually flushed,
    // so this test did exercise the bug path) AND the offset's `lsn`
    // component must not be the `0` sentinel. With the bug present, the
    // INSERT flush returned a position whose `lsn` is `0` from
    // `PostgresPosition::commit_start(T_trunc.final_lsn)`, and this
    // assertion fails.
    let offsets = ctx
        .controller()
        .await
        .replication_offsets(None)
        .await
        .expect("replication_offsets RPC");
    let a_offset = offsets
        .tables
        .get(&table_a)
        .expect("gc_pos_a is present in the offsets map")
        .as_ref()
        .expect("gc_pos_a has a non-None offset after INSERT applied");
    let a_pos = replication_offset::postgres::PostgresPosition::try_from(a_offset)
        .expect("gc_pos_a offset is a postgres position");
    assert!(
        a_pos > snapshot_a_pos,
        "gc_pos_a offset did not advance past the snapshot \
         ({snapshot_a_pos:?}); the test did not actually exercise the \
         group commit flush path. Got {a_pos:?}.",
    );
    assert_ne!(
        a_pos.lsn,
        replication_offset::postgres::Lsn::default(),
        "gc_pos_a replication offset has lsn=0 after INSERT-then-TRUNCATE; \
         the group commit Truncate-flush path returned a `cur_pos` that \
         was clobbered by BEGIN of the truncate transaction. Expected a \
         non-zero lsn from the last fully-processed COMMIT, got {a_pos:?}",
    );

    shutdown_tx.shutdown().await;
}

async fn query_lsn(pg: &tokio_postgres::Client, expr: &str) -> Lsn {
    let row = pg
        .query_one(&format!("SELECT ({expr})::text"), &[])
        .await
        .unwrap();
    row.get::<_, String>(0).parse().unwrap()
}

async fn emit_write_marker(pg: &tokio_postgres::Client, transactional: bool) -> Lsn {
    let emit = format!("pg_logical_emit_message({transactional}, '{WRITE_MARKER_PREFIX}', '')");
    query_lsn(pg, &emit).await
}

/// A write marker's LSN is published only once the commits logged before it are applied, even
/// when those commits are still waiting in the group commit window.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn pgsql_write_marker_follows_pending_commits() {
    write_marker_follows_pending_commits(false).await;
}

/// A transactional write marker is published once its own transaction commits.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn pgsql_transactional_write_marker_follows_pending_commits() {
    write_marker_follows_pending_commits(true).await;
}

/// The transaction of a transactional write marker carries a log position once per status update
/// interval, so within the interval a marker leaves the replication offset of an idle table alone.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn pgsql_transactional_write_marker_waits_for_the_interval() {
    let (ctx, shutdown_tx, mut client) = replicate_hot_and_idle_tables(60).await;

    // The first commit carries a log position.
    write_to_hot_table(&ctx, &mut client, 1).await;
    idle_table_catches_up(&ctx).await;

    let recorded = table_offset(&ctx, "offset_idle").await;
    let DbConnection::PostgreSQL(pg, _) = &client else {
        unreachable!("connected to Postgres")
    };
    let marker_lsn = emit_write_marker(pg, true).await;
    assert_eq!(
        ctx.write_watermark
            .wait_for(&WritePosition::Lsn(marker_lsn), Duration::from_secs(30))
            .await,
        WriteWait::Applied
    );
    assert_eq!(table_offset(&ctx, "offset_idle").await, recorded);

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

async fn write_marker_follows_pending_commits(transactional: bool) {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS write_marker_t CASCADE;
             CREATE TABLE write_marker_t (id INT PRIMARY KEY, val INT);
             INSERT INTO write_marker_t VALUES (1, 10);",
        )
        .await
        .unwrap();

    // A window far longer than the test keeps the INSERT below pending until the marker forces
    // it out.
    let config = Config {
        group_commit_wait_us: 300_000_000,
        ..Default::default()
    };
    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), Some(config))
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let DbConnection::PostgreSQL(pg, _) = &client else {
        unreachable!("connected to Postgres")
    };
    let before_insert = query_lsn(pg, "pg_current_wal_lsn()").await;
    pg.simple_query("INSERT INTO write_marker_t VALUES (2, 20)")
        .await
        .unwrap();
    let marker_lsn = emit_write_marker(pg, transactional).await;

    assert_eq!(
        ctx.write_watermark
            .wait_for(&WritePosition::Lsn(marker_lsn), Duration::from_secs(30))
            .await,
        WriteWait::Applied
    );
    // The stream carries the marker at the LSN Postgres returned to the writer.
    assert_eq!(ctx.write_watermark.current_lsn(), Some(marker_lsn));

    let offsets = ctx
        .controller()
        .await
        .replication_offsets(None)
        .await
        .unwrap();
    let table = Relation::new(Some("public".into()), "write_marker_t".into());
    let table_pos =
        PostgresPosition::try_from(offsets.tables.get(&table).unwrap().as_ref().unwrap()).unwrap();
    assert!(
        table_pos.commit_lsn.as_i64() > before_insert.as_i64(),
        "the INSERT must be applied before its marker is published; table is at {table_pos}, \
         INSERT was logged after {before_insert}"
    );

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}

/// A write marker is published once the caches over the written table hold the write, even when
/// the write takes long to reach them.
#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn pgsql_write_marker_waits_for_caches() {
    readyset_tracing::init_test_logging();
    let url = pgsql_url();
    let mut client = DbConnection::connect(&url).await.unwrap();
    client
        .query(
            "DROP TABLE IF EXISTS marker_cache_t CASCADE;
             CREATE TABLE marker_cache_t (id INT PRIMARY KEY, val INT);
             INSERT INTO marker_cache_t VALUES (1, 10);",
        )
        .await
        .unwrap();

    let (mut ctx, shutdown_tx) = TestHandle::start_noria(url.to_string(), None)
        .await
        .unwrap();
    ctx.controller_rx
        .as_mut()
        .unwrap()
        .snapshot_completed()
        .await
        .unwrap();

    let cache = "CREATE CACHE marker_cache_q FROM SELECT id FROM public.marker_cache_t";
    let mut controller = ctx.controller().await;
    controller
        .extend_recipe(ChangeList::from_strings(vec![cache], Dialect::DEFAULT_POSTGRESQL).unwrap())
        .await
        .unwrap();
    let mut getter = controller
        .view("marker_cache_q")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    let DbConnection::PostgreSQL(pg, _) = &client else {
        unreachable!("connected to Postgres")
    };
    // The delay outlasts the time an idle Postgres takes to flush a marker to the stream.
    fail::cfg(failpoints::READER_HANDLE_PACKET, "sleep(500)").unwrap();
    for id in 2..=4 {
        pg.simple_query(&format!("INSERT INTO marker_cache_t VALUES ({id}, 0)"))
            .await
            .unwrap();
        let marker_lsn = emit_write_marker(pg, false).await;
        assert_eq!(
            ctx.write_watermark
                .wait_for(&WritePosition::Lsn(marker_lsn), Duration::from_secs(30))
                .await,
            WriteWait::Applied
        );
        let rows = getter
            .lookup(&[0.into()], Dialect::DEFAULT_POSTGRESQL)
            .await
            .unwrap()
            .into_vec();
        assert_eq!(rows.len(), id, "the cache is behind its write marker");
    }
    fail::cfg(failpoints::READER_HANDLE_PACKET, "off").unwrap();

    client.stop().await;
    ctx.stop().await;
    shutdown_tx.shutdown().await;
}
