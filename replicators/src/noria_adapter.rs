use std::collections::{hash_map, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use std::{iter, mem};

use async_trait::async_trait;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::FutureExt;
use metrics::{counter, histogram};
use mysql::prelude::Queryable;
use mysql::{OptsBuilder, PoolConstraints, PoolOpts};
use native_tls::Certificate;
use postgres_native_tls::MakeTlsConnector;
use postgres_protocol::escape::escape_literal;
use sha2::{Digest, Sha256};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::Semaphore;
use tokio_postgres::error::SqlState;
use tracing::{debug, error, info, info_span, trace, warn, Instrument};
use {mysql_async as mysql, tokio_postgres as pgsql};

use database_utils::tls::{get_mysql_tls_config, get_tls_connector, ServerCertVerification};
use database_utils::{DatabaseURL, UpstreamConfig};
use failpoint_macros::set_failpoint;
use metric::SnapshotStatusTag;
use readyset_client::recipe::changelist::{Change, ChangeList};
use readyset_client::{Modification, ReadySetHandle, Table, TableOperation, TableStatus};
use readyset_data::{DfValue, Dialect, SqlEngine};
use readyset_errors::{internal_err, set_failpoint_return_err, ReadySetError, ReadySetResult};
use readyset_sql::ast::{NonReplicatedRelation, NotReplicatedReason, Relation, SqlIdentifier};
use readyset_sql::DialectDisplay;
use readyset_sql_parsing::ParsingPreset;
use readyset_telemetry_reporter::{TelemetryBuilder, TelemetryEvent, TelemetrySender};
#[cfg(feature = "failure_injection")]
use readyset_util::failpoints;
use readyset_util::{retry_with_exponential_backoff, select};
use replication_offset::postgres::Lsn;
use replication_offset::{ReplicationOffset, ReplicationOffsets, WritePosition};

use crate::db_util::{CreateSchema, DatabaseSchemas};
use crate::mysql_connector::{is_gtid_mode_enabled, MySqlBinlogConnector, MySqlReplicator};
use crate::postgres_connector::{
    drop_publication, drop_readyset_schema, drop_replication_slot,
    readyset_replication_slot_exists, PostgresReplicator, PostgresWalConnector, PUBLICATION_NAME,
    REPLICATION_SLOT,
};
use crate::replication_lag_reporter::{
    spawn_lag_reporter, SharedLagStatus, SharedReplicatorProgress, UpstreamLagConfig,
    MYSQL_HEARTBEAT_TABLE, PG_HEARTBEAT_SCHEMA, PG_HEARTBEAT_TABLE_NAME,
};
use crate::table_filter::TableFilter;
use crate::write_watermark::{WriteWatermark, WriteWatermarkPublisher};
use crate::{ControllerMessage, ReplicatorMessage};
use tokio_util::sync::CancellationToken;

/// Time to wait for requests to coalesce between snapshotting. Useful for preventing a series of
/// DDL changes from thrashing snapshotting
const WAIT_BEFORE_RESNAPSHOT: Duration = Duration::from_secs(3);

const RESNAPSHOT_SLOT: &str = "resnapshot";

/// How many tables have their replication offset set at the same time.
const OFFSET_UPDATE_CONCURRENCY: usize = 64;

#[derive(Debug)]
pub(crate) enum ReplicationAction {
    TableAction {
        table: Relation,
        /// Each row operation paired with the upstream replication offset
        /// at which it was logged. Pairing in a single Vec (rather than two
        /// parallel Vecs) keeps the operation and its position locked
        /// together under any reordering, filtering, or merge — the shape
        /// itself prevents desync.
        ///
        /// The per-op position lets `handle_table_actions` filter
        /// already-applied events inside a coalesced batch where the
        /// batch's own position alone is insufficient. See REA-6582.
        actions: Vec<(TableOperation, ReplicationOffset)>,
    },
    DdlChange {
        schema: String,
        changes: Vec<Change>,
    },
    LogPosition,
    /// A write marker was reached; every action before it has been returned.
    WriteMarker {
        lsn: Lsn,
    },
    Empty,
}

#[async_trait]
pub(crate) trait Connector {
    /// Process logical replication events until an actionable event occurs, returning
    /// the corresponding action.
    ///
    /// # Arguments
    ///
    /// * `last_pos` - the last processed position to. This is used only by Postgres to
    /// advance the replication slot position on the server.
    ///
    /// * `until` - an optional position in the binlog to stop at, even if no actionable
    /// occurred. In that case the action [`ReplicationAction::LogPosition`] is returned.
    /// Currently this is only used by MySQL replicator while catching up on replication.
    async fn next_action(
        &mut self,
        last_pos: &ReplicationOffset,
        until: Option<&ReplicationOffset>,
    ) -> ReadySetResult<(Vec<ReplicationAction>, ReplicationOffset)>;

    /// Stop processing events for the given table. Call this when denying replication for
    /// a table to keep the connector's table filter in sync with the adapter's.
    fn deny_replication(&mut self, schema: &str, table: &str);
}

/// Cleans up replication related assets on the upstream database as supplied by the
/// UpstreamConfig, in the URL's database and in each database in `replication_catalogs`.
pub async fn cleanup(config: UpstreamConfig) -> ReadySetResult<()> {
    let url = config.preferred_cdc_url()?;
    if let DatabaseURL::PostgreSQL(options) = &url {
        if options.get_dbname().is_none() {
            return Err(ReadySetError::ReplicationFailed(
                "No database specified for replication".to_string(),
            ));
        }

        let mut result = Ok(());
        let catalogs = config.replication_catalogs.iter();
        for catalog in iter::once(None).chain(catalogs.map(|c| Some(c.as_str().into()))) {
            if let Err(error) = cleanup_catalog(&config, &url, catalog.clone()).await {
                error!(%error, ?catalog, "Failed to clean up replication assets");
                result = result.and(Err(error));
            }
        }
        return result;
    }

    Ok(())
}

/// Drop the replication slots, publication and `readyset` schema of `catalog` on the server at
/// `url`. This is a no-op for upstreams without replication slots.
pub async fn cleanup_catalog(
    config: &UpstreamConfig,
    url: &DatabaseURL,
    catalog: Option<SqlIdentifier>,
) -> ReadySetResult<()> {
    let DatabaseURL::PostgreSQL(options) = url else {
        return Ok(());
    };
    let mut options = options.clone();
    let repl_slot_name = replication_slot_name(config, catalog.as_ref());
    let resnapshot_slot_name = resnapshot_slot_name(&repl_slot_name);

    if let Some(catalog) = &catalog {
        options.dbname(catalog.as_str());
    }
    options.set_replication_database();

    let verification = ServerCertVerification::from(config).await?;
    let tls = MakeTlsConnector::new(get_tls_connector(&verification)?);

    let (mut client, connection) = match options.connect(tls).await {
        Ok(connected) => connected,
        // A database that does not exist upstream has nothing to clean up.
        Err(error) if error.code() == Some(&SqlState::INVALID_CATALOG_NAME) => {
            info!(?catalog, "Skipping cleanup of database missing upstream");
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };
    let _connection_handle = tokio::spawn(connection);

    // Drop primary replication slot
    drop_replication_slot(&mut client, &repl_slot_name).await?;
    // Drop resnapshot replication slot (if exists, if does not we output debug message)
    drop_replication_slot(&mut client, &resnapshot_slot_name).await?;
    // Other Readyset deployments replicating from this database share the publication.
    if readyset_replication_slot_exists(&client).await? {
        info!(
            publication = PUBLICATION_NAME,
            "Keeping publication used by other Readyset replication slots"
        );
    } else {
        drop_publication(&mut client, PUBLICATION_NAME).await?;
    }
    // Drop schema
    drop_readyset_schema(&mut client).await?;

    Ok(())
}

pub fn resnapshot_slot_name(repl_slot_name: &String) -> String {
    format!("{RESNAPSHOT_SLOT}_{repl_slot_name}")
}

/// Name of the primary logical replication slot Readyset creates on the upstream Postgres
/// database. Incorporates the configured replication server id so that multiple Readyset
/// deployments replicating from the same upstream cluster do not collide on slot names.
///
/// Slot names are unique across the server, so the slot for `catalog` ends in a hash of its name.
pub fn replication_slot_name(config: &UpstreamConfig, catalog: Option<&SqlIdentifier>) -> String {
    let mut name = match &config.replication_server_id {
        Some(server_id) => format!("{REPLICATION_SLOT}_{server_id}"),
        None => REPLICATION_SLOT.to_string(),
    };
    if let Some(catalog) = catalog {
        // Slot names allow only lower case letters, digits and underscores.
        let hash = hex::encode(Sha256::digest(catalog.as_bytes()));
        name.push('_');
        name.push_str(&hash[..8]);
    }
    name
}

/// An adapter that converts database events into ReadySet API calls
pub struct NoriaAdapter<'a> {
    /// The ReadySet API handle
    noria: ReadySetHandle,
    /// The catalog of the replicated relations
    catalog: Option<SqlIdentifier>,
    /// The binlog reader
    connector: Box<dyn Connector + Send + Sync>,
    /// The SQL dialect to pass to ReadySet when applying DDL changes
    dialect: Dialect,
    /// A map of cached table mutators
    mutator_map: HashMap<Relation, Option<Table>>,
    /// A HashSet of tables we've already warned about not existing
    warned_missing_tables: HashSet<Relation>,
    /// The set of replication offsets for the schema and the tables, obtained from the controller
    /// at startup and maintained during replication.
    ///
    /// Since some tables may have lagged behind others due to failed snapshotting, we start
    /// replication at the *minimum* replication offset, but ignore any replication events that
    /// come before the offset for that table
    replication_offsets: ReplicationOffsets,
    /// Filters out changes we are not interested in
    table_filter: &'a mut TableFilter,
    /// If the connector can partially resnapshot a database
    supports_resnapshot: bool,
    /// Any TableStatus updates sent here will update this controller's state machine.
    table_status_tx: UnboundedSender<(Relation, TableStatus)>,
    /// Shared replicator-progress snapshot (stream position + last heartbeat timestamp),
    /// updated by the main replication loop and `handle_action`, read by the lag reporter.
    progress: SharedReplicatorProgress,
    /// Whether heartbeat-based staleness measurement is enabled.
    heartbeat_enabled: bool,
    /// Instance ID for heartbeat row filtering (UUID, identifies this ReadySet instance).
    heartbeat_instance_id: String,
    /// Cancellation token for the lag reporter background task.
    lag_reporter_cancel: CancellationToken,
    /// Told of each write position reached with everything before it applied.
    write_watermark: WriteWatermarkPublisher,
    /// The tables written since the last write position reached.
    written_tables: HashSet<Relation>,
}

impl Drop for NoriaAdapter<'_> {
    fn drop(&mut self) {
        self.lag_reporter_cancel.cancel();
    }
}

impl<'a> NoriaAdapter<'a> {
    /// Replicate from `url` until an error, putting Postgres relations in `catalog`. Sets
    /// `stream_started` once the upstream accepts the binlog request.
    #[allow(clippy::too_many_arguments)]
    pub async fn start(
        noria: ReadySetHandle,
        config: &UpstreamConfig,
        url: &DatabaseURL,
        catalog: Option<SqlIdentifier>,
        table_filter: &mut TableFilter,
        controller_tx: &UnboundedSender<ControllerMessage>,
        replicator_rx: &mut UnboundedReceiver<ReplicatorMessage>,
        telemetry_sender: TelemetrySender,
        server_startup: bool,
        enable_statement_logging: bool,
        parsing_preset: ParsingPreset,
        table_status_tx: UnboundedSender<(Relation, TableStatus)>,
        lag_status: SharedLagStatus,
        write_watermark: WriteWatermark,
        stream_started: &AtomicBool,
        snapshot_permits: &Arc<Semaphore>,
    ) -> ReadySetResult<!> {
        // Resnapshot when restarting the server to apply changes that may have been made to the
        // replication-tables config parameter.
        let mut resnapshot = server_startup;
        let mut full_snapshot = false;
        loop {
            let Err(err) = match url.clone() {
                DatabaseURL::MySQL(options) => {
                    let noria = noria.clone();
                    // Notify controller that we are about to start a snapshot if we are
                    // restarting to resnapshot.
                    if resnapshot {
                        let _ = controller_tx.send(ControllerMessage::SnapshotStarting {
                            catalog: catalog.clone(),
                        });
                    }
                    NoriaAdapter::start_inner_mysql(
                        options,
                        noria,
                        config,
                        controller_tx,
                        replicator_rx,
                        resnapshot,
                        &telemetry_sender,
                        enable_statement_logging,
                        full_snapshot,
                        table_filter,
                        parsing_preset,
                        table_status_tx.clone(),
                        lag_status.clone(),
                        write_watermark.clone(),
                        stream_started,
                    )
                    .await
                }
                DatabaseURL::PostgreSQL(options) => {
                    let noria = noria.clone();
                    let connector = {
                        let mut builder = native_tls::TlsConnector::builder();
                        postgres_native_tls::set_postgresql_alpn(&mut builder);
                        if config.disable_upstream_ssl_verification {
                            builder.danger_accept_invalid_certs(true);
                        }
                        if let Some(certs) = config.get_root_certs().await? {
                            for cert in &certs {
                                builder
                                    .add_root_certificate(Certificate::from_der(cert.contents())?);
                            }
                        }
                        builder.build().unwrap() // Never returns an error
                    };
                    let tls_connector = postgres_native_tls::MakeTlsConnector::new(connector);
                    let pool = pg_pool(
                        options.clone(),
                        config.replication_pool_size,
                        tls_connector.clone(),
                    )
                    .await?;

                    let repl_slot_name = replication_slot_name(config, catalog.as_ref());

                    // Notify controller that we are about to start a snapshot if we are
                    // restarting to resnapshot.
                    if resnapshot || full_snapshot {
                        let _ = controller_tx.send(ControllerMessage::SnapshotStarting {
                            catalog: catalog.clone(),
                        });
                    }
                    NoriaAdapter::start_inner_postgres(
                        options,
                        catalog.clone(),
                        noria,
                        config,
                        controller_tx,
                        replicator_rx,
                        resnapshot,
                        full_snapshot,
                        &telemetry_sender,
                        tls_connector,
                        pool,
                        repl_slot_name,
                        enable_statement_logging,
                        table_filter,
                        parsing_preset,
                        table_status_tx.clone(),
                        lag_status.clone(),
                        snapshot_permits,
                        write_watermark.clone(),
                    )
                    .await
                }
            };

            if matches!(
                err,
                ReadySetError::ResnapshotNeeded | ReadySetError::FullResnapshotNeeded
            ) {
                // The resnapshot re-creates changed tables, which removes the caches over them, so
                // tell the leader at the decision, before the wait; it then refuses new caches
                // until the resnapshot ends.
                let _ = controller_tx.send(ControllerMessage::SnapshotStarting {
                    catalog: catalog.clone(),
                });
                antithesis_sdk::assert_reachable!(
                    "replicator marks the leader not ready before the wait for a resnapshot"
                );
            }
            match err {
                ReadySetError::ResnapshotNeeded => {
                    set_failpoint!(failpoints::POSTGRES_PARTIAL_RESNAPSHOT);
                    tokio::time::sleep(WAIT_BEFORE_RESNAPSHOT).await;
                    resnapshot = true;
                    full_snapshot = false;
                }
                ReadySetError::FullResnapshotNeeded => {
                    set_failpoint!(failpoints::POSTGRES_FULL_RESNAPSHOT);
                    tokio::time::sleep(WAIT_BEFORE_RESNAPSHOT).await;
                    resnapshot = true;
                    full_snapshot = true;
                    warn!(error=%err, "Restarting adapter after error encountered. Full resnapshot will be performed");
                }
                err if err.caused_by_controller_recovering() => {
                    // Just continue the loop, no need to return error
                    debug!("Controller is still recovering, retrying adapter start");
                    tokio::time::sleep(WAIT_BEFORE_RESNAPSHOT).await;
                }

                err => {
                    warn!(error=%err, "Restarting adapter after error encountered");
                    return Err(err);
                }
            }
        }
    }

    /// Finish the build and begin monitoring the binlog for changes
    /// If noria has no replication offset information, it will replicate the target database in its
    /// entirety to ReadySet before listening on the binlog
    /// The replication happens in stages:
    /// * READ LOCK is acquired on the database
    /// * Next binlog position is read
    /// * The recipe (schema) DDL is replicated and installed in ReadySet (replacing current recipe)
    /// * Each table is individually replicated into ReadySet
    /// * READ LOCK is released
    /// * Adapter keeps reading binlog from the next position keeping ReadySet up to date
    #[allow(clippy::too_many_arguments)]
    async fn start_inner_mysql(
        mysql_options: mysql::Opts,
        mut noria: ReadySetHandle,
        config: &UpstreamConfig,
        controller_tx: &UnboundedSender<ControllerMessage>,
        replicator_rx: &mut UnboundedReceiver<ReplicatorMessage>,
        resnapshot: bool,
        telemetry_sender: &TelemetrySender,
        enable_statement_logging: bool,
        full_snapshot: bool,
        table_filter: &'a mut TableFilter,
        parsing_preset: ParsingPreset,
        table_status_tx: UnboundedSender<(Relation, TableStatus)>,
        lag_status: SharedLagStatus,
        write_watermark: WriteWatermark,
        stream_started: &AtomicBool,
    ) -> ReadySetResult<!> {
        let server = format!(
            "{}:{}",
            mysql_options.ip_or_hostname(),
            mysql_options.tcp_port()
        );
        let mut mysql_opts_builder = OptsBuilder::from_opts(mysql_options).prefer_socket(false);

        let ssl_opts = get_mysql_tls_config(&ServerCertVerification::from(config).await?);
        if let Some(ssl_opts) = ssl_opts {
            mysql_opts_builder = mysql_opts_builder.ssl_opts(ssl_opts);
        }

        // Load the replication offset for all tables and the schema from ReadySet
        // Retry a few times to give domains a chance to spin up--if we fail at all attempts, we
        // will start the loop over and there will be an error logged
        let mut replication_offsets = retry_with_exponential_backoff!(
            {
                let mut noria = noria.clone();
                noria.replication_offsets(None).await
            },
            retries: 5,
            delay: 250,
            backoff: 2,
        )?;

        let multi_server_cdc = config
            .cdc_servers()
            .is_ok_and(|servers| !servers.is_single());

        // Determine GTID mode: infer from stored offset type when available,
        // fall back to --require-gtid flag for fresh starts.
        let gtid_mode = match replication_offsets.min_present_offset()? {
            Some(offset) if offset.is_gtid() => {
                // Stored offset is GTID-based — verify server supports it
                let mut conn = mysql::Conn::new(mysql_opts_builder.clone()).await?;
                let server_gtid = is_gtid_mode_enabled(&mut conn).await?;
                if !server_gtid {
                    return Err(ReadySetError::ReplicationFailed(
                        "Stored replication offset is GTID-based but the upstream MySQL \
                         server does not have gtid_mode=ON"
                            .to_string(),
                    ));
                }
                info!("GTID mode inferred from stored replication offset");
                true
            }
            Some(_) if multi_server_cdc => {
                return Err(ReadySetError::ReplicationFailed(
                    "The stored replication offset is a binlog file and position, which is \
                     local to the server that wrote it and cannot fail over across a \
                     multi-server --cdc-db-url list. Resnapshot to store GTID offsets, or \
                     configure a single CDC server"
                        .to_string(),
                ));
            }
            Some(_) => {
                // Stored offset is binlog file+pos — use file-based replication
                false
            }
            None => {
                if config.require_gtid || multi_server_cdc {
                    let mut conn = mysql::Conn::new(mysql_opts_builder.clone()).await?;
                    let server_gtid = is_gtid_mode_enabled(&mut conn).await?;
                    if !server_gtid {
                        return Err(ReadySetError::ReplicationFailed(
                            "--require-gtid is set or --cdc-db-url names more than one \
                             server, but the upstream MySQL server does not have \
                             gtid_mode=ON. Enable GTID mode on the server, or use a single \
                             CDC server without --require-gtid"
                                .to_string(),
                        ));
                    }
                    if config.require_gtid {
                        info!(
                            "GTID mode enabled via --require-gtid, \
                             server confirms gtid_mode=ON"
                        );
                    } else {
                        info!(
                            "GTID mode enabled for the multi-server CDC list, \
                             server confirms gtid_mode=ON"
                        );
                    }
                    true
                } else {
                    false
                }
            }
        };

        let pos = match (replication_offsets.min_present_offset()?, resnapshot) {
            (None, _) | (_, true) => {
                let span = info_span!("taking database snapshot");

                let mut db_schemas = DatabaseSchemas::new(parsing_preset);

                // The default min is already 10, so we keep that the same to reduce complexity
                // overhead of too many flags.
                // The only way PoolConstraints::new() can panic on unwrap is if min is not less
                // than or equal to max, so we naively reset min if max is below 10.
                let constraints = if config.replication_pool_size <= 10 {
                    PoolConstraints::new(config.replication_pool_size, config.replication_pool_size)
                        .unwrap()
                } else {
                    PoolConstraints::new(10, config.replication_pool_size).unwrap()
                };
                let pool_opts = PoolOpts::default().with_constraints(constraints);
                let replicator_opts: mysql_async::Opts =
                    mysql_opts_builder.clone()
                        .pool_opts(pool_opts)
                        .setup(vec![
                            "SET SESSION sql_mode='ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'",
                            "SET SESSION character_set_results=utf8mb4",
                        ])
                        .into();
                let pool = mysql::Pool::new(replicator_opts);

                // Query mysql server version
                let db_version = pool
                    .get_conn()
                    .await?
                    .query_first("SELECT @@version")
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| "unknown".to_owned());

                let replicator = MySqlReplicator {
                    pool,
                    table_filter,
                    parsing_preset,
                    snapshot_query_comment: config.snapshot_query_comment.clone(),
                    table_status_tx: table_status_tx.clone(),
                    gtid_mode,
                };

                let snapshot_start = Instant::now();
                counter!(
                    metric::REPLICATOR_SNAPSHOT_STATUS,
                    "status" => SnapshotStatusTag::Started.value(),
                )
                .increment(1u64);

                span.in_scope(|| info!(server = %server, "Starting snapshot"));
                let snapshot_result = replicator
                    .snapshot_to_noria(
                        &mut noria,
                        &mut db_schemas,
                        config.snapshot_report_interval_secs,
                        full_snapshot,
                        config.max_parallel_snapshot_tables(),
                    )
                    .instrument(span.clone())
                    .await;

                let status = if snapshot_result.is_err() {
                    SnapshotStatusTag::Failed.value()
                } else {
                    SnapshotStatusTag::Successful.value()
                };

                counter!(
                    metric::REPLICATOR_SNAPSHOT_STATUS,
                    "status" => status
                )
                .increment(1u64);

                snapshot_result?;

                // Get updated offsets, after potential replication happened
                replication_offsets = noria.replication_offsets(None).await?;

                // If we have some offsets in `replication_offsets`, that means some tables were
                // already snapshot before we started up. But if we're in this block
                // (`max_offsets()` returned `None`), that means not *all* tables were already
                // snapshot before we started up. So we've got some tables at an old offset that
                // need to catch up to the just-snapshotted tables. We discard
                // replication events for offsets < the replication offset of that table, so we
                // can do this "catching up" by just starting replication at
                // the old offset. Note that at the very least we will
                // always have the schema offset for the minimum.
                let pos: ReplicationOffset = replication_offsets
                    .min_present_offset()?
                    .expect("Minimal offset must be present after snapshot")
                    .clone();

                span.in_scope(|| info!("Snapshot finished"));
                histogram!(metric::REPLICATOR_SNAPSHOT_DURATION)
                    .record(snapshot_start.elapsed().as_micros() as f64);

                // Send snapshot complete and redacted schemas telemetry events
                let _ = telemetry_sender.send_event_with_payload(
                    TelemetryEvent::SnapshotComplete,
                    TelemetryBuilder::new()
                        .db_backend("mysql")
                        .db_version(db_version)
                        .build(),
                );
                db_schemas.send_schemas(telemetry_sender).await;

                pos
            }
            (Some(pos), _) => pos.clone(),
        };

        let lag_opts: mysql_async::Opts = mysql_opts_builder.clone().into();

        let connector = Box::new(
            MySqlBinlogConnector::connect(
                noria.clone(),
                mysql_opts_builder,
                pos.clone(),
                enable_statement_logging,
                table_filter.clone(),
                parsing_preset,
                config,
            )
            .await?,
        );
        stream_started.store(true, Ordering::Relaxed);
        let heartbeat = config.replication_heartbeat;
        // Allow the heartbeat table through the binlog connector's table filter
        // so events reach handle_action where we intercept them.
        if heartbeat {
            if let Some(db) = lag_opts.db_name() {
                table_filter.allow_replication(db, MYSQL_HEARTBEAT_TABLE);
            }
        }
        let upstream_lag_config = if gtid_mode {
            UpstreamLagConfig::MysqlGtid {
                opts: lag_opts,
                heartbeat,
            }
        } else {
            UpstreamLagConfig::MysqlFile {
                opts: lag_opts,
                heartbeat,
            }
        };

        let cancel = CancellationToken::new();
        let poll_interval = Duration::from_secs(config.replication_lag_interval as u64);
        let (progress, instance_id) = spawn_lag_reporter(
            upstream_lag_config,
            cancel.clone(),
            lag_status,
            poll_interval,
            config.replication_server_uuid,
            None,
        );

        // A watermark left by an earlier stream may come from a different upstream.
        write_watermark.reset();
        if gtid_mode {
            write_watermark.track_gtids();
        }

        let mut adapter = NoriaAdapter {
            noria: noria.clone(),
            catalog: None,
            connector,
            replication_offsets,
            mutator_map: HashMap::new(),
            warned_missing_tables: HashSet::new(),
            table_filter,
            supports_resnapshot: true,
            dialect: Dialect::DEFAULT_MYSQL,
            table_status_tx,
            progress,
            heartbeat_enabled: heartbeat,
            heartbeat_instance_id: instance_id,
            lag_reporter_cancel: cancel,
            write_watermark: WriteWatermarkPublisher::new(noria.clone(), write_watermark),
            written_tables: HashSet::new(),
        };

        let mut current_pos: ReplicationOffset = pos;

        // Seed the shared progress snapshot so the lag reporter can start reporting
        // immediately, even on a quiescent database with no replication events.
        adapter.publish_progress_after_apply(current_pos.clone());

        // At this point it is possible that we just finished replication, but
        // our schema and our tables are taken at different position in the binlog.
        // Until our database has a consistent view of the database at a single point
        // in time, it is not safe to issue any queries. We therefore advance the binlog
        // to the position of the most recent table we have, applying changes as needed.
        // Only once binlog advanced to that point, can we send a ready signal to
        // ReadySet.
        match adapter.replication_offsets.max_offset()? {
            Some(max) if max.try_partial_cmp(&current_pos)?.is_gt() => {
                info!(start = %current_pos, end = %max, "Catching up");
                let max = max.clone();
                if let Err(err) = adapter
                    .main_loop(&mut current_pos, Some(max), controller_tx, replicator_rx)
                    .await
                {
                    warn!(position = %current_pos, "Replicator stopped during catch-up phase");
                    return Err(err);
                }
            }
            _ => {}
        }

        // Let Controller know that the initial snapshotting is complete. Ignores the error, which
        // will not occur unless the Controller dropped the rx half of this channel.
        let _ = controller_tx.send(ControllerMessage::SnapshotDone { catalog: None });

        info!(position = %current_pos, "Streaming replication started");
        if let Err(err) = adapter
            .main_loop(&mut current_pos, None, controller_tx, replicator_rx)
            .await
        {
            warn!(position = %current_pos, "Replicator stopped during streaming replication");
            return Err(err);
        }

        unreachable!("`main_loop` will never stop with an Ok status if `until = None`");
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_inner_postgres(
        pgsql_opts: pgsql::Config,
        catalog: Option<SqlIdentifier>,
        mut noria: ReadySetHandle,
        config: &UpstreamConfig,
        controller_tx: &UnboundedSender<ControllerMessage>,
        replicator_rx: &mut UnboundedReceiver<ReplicatorMessage>,
        resnapshot: bool,
        mut full_resnapshot: bool,
        telemetry_sender: &TelemetrySender,
        tls_connector: MakeTlsConnector,
        pool: deadpool_postgres::Pool,
        repl_slot_name: String,
        enable_statement_logging: bool,
        table_filter: &'a mut TableFilter,
        parsing_preset: ParsingPreset,
        table_status_tx: UnboundedSender<(Relation, TableStatus)>,
        lag_status: SharedLagStatus,
        snapshot_permits: &Arc<Semaphore>,
        write_watermark: WriteWatermark,
    ) -> ReadySetResult<!> {
        set_failpoint_return_err!(failpoints::START_INNER_POSTGRES);

        let dbname = pgsql_opts.get_dbname().ok_or_else(|| {
            ReadySetError::ReplicationFailed("No database specified for replication".to_string())
        })?;

        // Attempt to retrieve the latest replication offset from ReadySet-server, if none is
        // present begin the snapshot process
        // Retry a few times to give domains a chance to spin up--if we fail at all attempts, we
        // will start the loop over and there will be an error logged
        let replication_offsets = retry_with_exponential_backoff!(
            {
                let mut noria = noria.clone();
                noria.replication_offsets(catalog.clone()).await
            },
            retries: 5,
            delay: 250,
            backoff: 2,
        )?;

        let pos = replication_offsets
            .min_present_offset()?
            .map(TryInto::try_into)
            .transpose()?;
        let snapshot_report_interval_secs = config.snapshot_report_interval_secs;

        let (mut client, connection) = pgsql_opts.connect(tls_connector.clone()).await?;
        let _connection_handle = tokio::spawn(connection);

        // For Postgres 13, once we setup ddl replication, the following query can be rejected, so
        // run it ahead of time.
        let version_num: u32 = client
            .query_one("SHOW server_version_num", &[])
            .await
            .and_then(|row| row.try_get::<_, String>(0))
            .map_err(|e| {
                ReadySetError::Internal(format!("Unable to determine postgres version: {e}"))
            })?
            .parse()
            .map_err(|e| {
                ReadySetError::Internal(format!("Unable to parse postgres version: {e}"))
            })?;

        // Allow the heartbeat table through the table filter so the WAL reader
        // doesn't drop heartbeat events before they reach handle_action.
        // This must happen before the connector is created, because the connector
        // clones the table_filter and later passes that clone to the WalReader.
        if config.replication_heartbeat {
            table_filter.allow_replication(PG_HEARTBEAT_SCHEMA, PG_HEARTBEAT_TABLE_NAME);
        }

        let mut connector = Box::new(
            PostgresWalConnector::connect(
                pgsql_opts.clone(),
                dbname,
                catalog.clone(),
                config,
                pos,
                tls_connector.clone(),
                &repl_slot_name,
                enable_statement_logging,
                full_resnapshot,
                noria.clone(),
                table_filter.clone(),
                parsing_preset,
            )
            .await?,
        );

        info!("Connected to PostgreSQL");

        let resnapshot_slot_name = resnapshot_slot_name(&repl_slot_name);
        let replication_slot = if let Some(slot) = &connector.replication_slot {
            Some(slot.clone())
        } else {
            let escaped_slot_name = escape_literal(&repl_slot_name);
            let readyset_slot_exists = client
                .query_one(
                    &format!("SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name={escaped_slot_name})"),
                    &[],
                )
                .await
                .and_then(|row| row.try_get::<_, bool>(0))
                .map_err(|e| {
                    ReadySetError::Internal(format!(
                        "Unable to read replication slot from upstream database: {e}"
                    ))
                })?;

            if readyset_slot_exists {
                info!(%full_resnapshot, %resnapshot, pos=?pos, "readyset_slot_exists");
                if full_resnapshot || resnapshot || pos.is_none() {
                    // This is not an initial connection but we need to resnapshot the latest
                    // schema, therefore we create a new replication slot, just
                    // so we can get a consistent snapshot with a WAL position
                    // attached. This is more robust than locking and allows us to reuse
                    // the existing snapshotting code.
                    info!(
                        slot = resnapshot_slot_name,
                        "Recreating replication slot to resnapshot with the latest schema"
                    );
                    connector
                        .drop_replication_slot(&resnapshot_slot_name)
                        .await?;
                    Some(
                        connector
                            .create_replication_slot(&resnapshot_slot_name, true)
                            .await?,
                    )
                } else {
                    None
                }
            } else {
                // If our primary replication slot doesn't already exist, we need to create one,
                // which will require us to do a full resnapshot, since we'd have no way of
                // replaying events between our current max offset and the consistent point of the
                // new slot.
                full_resnapshot = true;

                Some(
                    connector
                        .create_replication_slot(&repl_slot_name, true)
                        .await?,
                )
            }
        };

        let mut create_schema = CreateSchema::new(
            dbname.to_string(),
            parsing_preset,
            readyset_sql::Dialect::PostgreSQL,
        );

        if let Some(replication_slot) = replication_slot {
            set_failpoint!(failpoints::POSTGRES_SNAPSHOT_START);

            let snapshot_start = Instant::now();

            let db_version = client
                .query_one("SELECT version()", &[])
                .await
                .and_then(|row| row.try_get::<_, String>(0))
                .unwrap_or_else(|_| "unknown".to_owned());

            let mut replicator = PostgresReplicator::new(
                &mut client,
                pool,
                &mut noria,
                catalog.clone(),
                table_filter,
                parsing_preset,
                table_status_tx.clone(),
            )
            .await?;

            let snapshot_result = replicator
                .snapshot_to_noria(
                    &replication_slot,
                    &mut create_schema,
                    snapshot_report_interval_secs,
                    // If we don't have a consistent replication offset from ReadySet, that might
                    // be because only *some* tables are missing a replication offset - in that
                    // in that case we need to resnapshot *all* tables, because we just dropped the
                    // replication slot above, which prevents us from replicating any writes to
                    //  tables we do have a replication offset for that happened while we weren't
                    //  running.
                    pos.is_none() || full_resnapshot,
                    snapshot_permits,
                )
                .await;

            let status = if snapshot_result.is_err() {
                SnapshotStatusTag::Failed.value()
            } else {
                SnapshotStatusTag::Successful.value()
            };

            counter!(
                metric::REPLICATOR_SNAPSHOT_STATUS,
                "status" => status
            )
            .increment(1u64);

            snapshot_result?;

            info!("Snapshot finished");
            histogram!(metric::REPLICATOR_SNAPSHOT_DURATION)
                .record(snapshot_start.elapsed().as_micros() as f64);

            if replication_slot.slot_name == resnapshot_slot_name {
                connector
                    .drop_replication_slot(&resnapshot_slot_name)
                    .await?;
            }

            let _ = telemetry_sender.send_event_with_payload(
                TelemetryEvent::SnapshotComplete,
                TelemetryBuilder::new()
                    .db_backend("psql")
                    .db_version(db_version)
                    .build(),
            );
            create_schema.send_schemas(telemetry_sender).await;
        }

        connector
            .start_replication(&repl_slot_name, PUBLICATION_NAME, version_num)
            .await?;

        let replication_offsets = noria.replication_offsets(catalog.clone()).await?;
        trace!(?replication_offsets, "Loaded replication offsets");
        let (mut min_pos, max_pos) = match (
            replication_offsets.min_present_offset()?,
            replication_offsets.max_offset()?,
        ) {
            (Some(min), Some(max)) => (min.clone(), max.clone()),
            _ => {
                // Some tables don't have replication offsets, so we need to resnapshot.
                // This can happen if the adapter restarted after a DDL change created
                // tables but before they were fully snapshotted and replication offsets
                // were set.
                warn!("Some tables missing replication offsets, triggering resnapshot");
                return Err(ReadySetError::ResnapshotNeeded);
            }
        };

        let cancel = CancellationToken::new();
        let poll_interval = Duration::from_secs(config.replication_lag_interval as u64);
        let (progress, instance_id) = spawn_lag_reporter(
            UpstreamLagConfig::Postgres {
                config: Box::new(pgsql_opts.clone()),
                tls: tls_connector.clone(),
                heartbeat: config.replication_heartbeat,
            },
            cancel.clone(),
            lag_status,
            poll_interval,
            config.replication_server_uuid,
            pgsql_opts.get_dbname().map(String::from),
        );

        // A watermark left by an earlier stream may come from a different upstream.
        write_watermark.reset();
        let write_watermark = WriteWatermarkPublisher::new(noria.clone(), write_watermark);

        let mut adapter = NoriaAdapter {
            noria,
            catalog,
            connector,
            replication_offsets,
            mutator_map: HashMap::new(),
            warned_missing_tables: HashSet::new(),
            table_filter,
            supports_resnapshot: true,
            dialect: Dialect::DEFAULT_POSTGRESQL,
            table_status_tx,
            progress,
            heartbeat_enabled: config.replication_heartbeat,
            heartbeat_instance_id: instance_id,
            lag_reporter_cancel: cancel,
            write_watermark,
            written_tables: HashSet::new(),
        };

        // Seed the shared progress snapshot so the lag reporter can start reporting
        // immediately, even on a quiescent database with no replication events.
        adapter.publish_progress_after_apply(min_pos.clone());

        if min_pos != max_pos {
            info!(start = %min_pos, end = %max_pos, "Catching up");
            if let Err(err) = adapter
                .main_loop(&mut min_pos, Some(max_pos), controller_tx, replicator_rx)
                .await
            {
                warn!(position = %min_pos, "Replicator stopped during catch-up phase");
                return Err(err);
            }
        }

        // Let Controller know that the initial snapshotting is complete. Ignores the error, which
        // will not occur unless the Controller dropped the rx half of this channel.
        let _ = controller_tx.send(ControllerMessage::SnapshotDone {
            catalog: adapter.catalog.clone(),
        });

        info!(position = %min_pos, "Streaming replication started");
        if let Err(err) = adapter
            .main_loop(&mut min_pos, None, controller_tx, replicator_rx)
            .await
        {
            warn!(position = %min_pos, "Replicator stopped during streaming replication");
            return Err(err);
        }

        unreachable!("`main_loop` will never stop with an Ok status if `until = None`");
    }

    /// Apply a DDL string to noria with the current log position
    async fn handle_ddl_change(
        &mut self,
        schema: String,
        changes: Vec<Change>,
        pos: &ReplicationOffset,
    ) -> ReadySetResult<()> {
        let mut changelist = ChangeList::from_changes(changes, self.dialect);

        // Remove DDL changes outside the filtered scope
        let mut non_replicated_tables = vec![];
        changelist.changes_mut().retain(|change| match change {
            Change::CreateTable { statement, .. } => {
                let keep = self
                    .table_filter
                    .should_be_processed(schema.as_str(), statement.table.name.as_str())
                    && statement.body.is_ok()
                    && statement.like.is_none();
                if !keep {
                    non_replicated_tables.push(
                        Relation::new(Some(schema.clone().into()), statement.table.name.clone())
                            .with_catalog(statement.table.catalog.clone()),
                    );
                }
                keep
            }
            Change::AlterTable(stmt) => {
                // If this alter table is a rename, we also check whether the new name is filtered
                // out. Only if both are ignored will this return false and this event get skipped.
                self.table_filter
                    .should_be_processed(schema.as_str(), stmt.table.name.as_str())
                    || if let Ok(defs) = &stmt.definitions {
                        defs.iter().any(|def| {
                            if let readyset_sql::ast::AlterTableDefinition::RenameTable {
                                new_name,
                            } = def
                            {
                                self.table_filter
                                    .should_be_processed(schema.as_str(), new_name.name.as_str())
                            } else {
                                false
                            }
                        })
                    } else {
                        false
                    }
            }
            _ => true,
        });

        // Mark all tables that were filtered as non-replicated, too
        for relation in non_replicated_tables {
            if let Some(schema) = &relation.schema {
                self.table_filter
                    .deny_replication(schema, relation.name.as_str());
            }
            changelist
                .changes_mut()
                .push(Change::AddNonReplicatedRelation(NonReplicatedRelation {
                    name: relation,
                    reason: NotReplicatedReason::Configuration,
                }));
        }

        // Resolve schemas and drop renamed tables; the new names will get snapshotted when we
        // return `ResnapshotNeeded` in the next `if` block
        for change in changelist.changes_mut() {
            if let Change::AlterTable(stmt) = change {
                if stmt.table.schema.is_none() {
                    stmt.table.schema = Some(schema.clone().into());
                }

                if let Ok(definitions) = &mut stmt.definitions {
                    for def in definitions.iter_mut() {
                        if let readyset_sql::ast::AlterTableDefinition::RenameTable { new_name } =
                            def
                        {
                            if new_name.schema.is_none() {
                                new_name.schema = Some(schema.clone().into());
                            }

                            info!(
                                old_table = %stmt.table.display_unquoted(),
                                new_table = %new_name.display_unquoted(),
                                "Table rename detected, triggering resnapshot for table"
                            );
                            self.drop_table_for_resnapshot(stmt.table.clone()).await?;
                        }
                    }
                }
            }
        }

        if self.supports_resnapshot && changelist.changes().any(Change::requires_resnapshot) {
            // In case we detect a DDL change that requires a full schema resnapshot exit the loop
            // with the proper status
            if let Some(pos) = self.replication_offsets.max_offset()?.cloned() {
                // Forward all positions to the maximum position (the one prior to this statement)
                // to avoid needless replay later
                self.handle_log_position(&pos).await?;
            }
            return Err(ReadySetError::ResnapshotNeeded);
        }

        changelist = changelist.with_schema_search_path(vec![schema.clone().into()]);

        // Collect a list of all tables we're creating for later
        let mut added_tables = HashSet::new();
        for change in changelist.changes() {
            let mut table = match change {
                Change::CreateTable { statement, .. } => statement.table.clone(),
                Change::AddNonReplicatedRelation(table) => table.name.clone(),
                _ => continue,
            };
            table.schema.get_or_insert_with(|| (&schema).into());
            if matches!(change, Change::CreateTable { .. }) {
                added_tables.insert(table);
            } else {
                added_tables.remove(&table);
            }
        }

        match self
            .noria
            .extend_recipe_with_offset(changelist.clone(), self.catalog.clone(), pos, false)
            .await
        {
            // ReadySet likely entered an invalid state, fail the replicator.
            Err(e) if e.caused_by_recipe_invariant_violation() => return Err(e),
            Err(error) => {
                warn!(%error, "Error extending recipe, DDL statement will not be used");
                counter!(metric::REPLICATOR_FAILURE).increment(1u64);

                let changes = mem::take(changelist.changes_mut());
                // If something went wrong, mark all the tables and views that we just tried to
                // create as non-replicated
                added_tables.clear();
                changelist
                    .changes_mut()
                    .extend(changes.into_iter().filter_map(|change| {
                        Some(Change::AddNonReplicatedRelation(NonReplicatedRelation {
                            name: match change {
                                Change::CreateTable { statement, .. } => statement.table,
                                Change::CreateView(stmt) => stmt.name,
                                Change::AddNonReplicatedRelation(rel) => rel.name,
                                _ => return None,
                            },
                            reason: NotReplicatedReason::from_string(&error.to_string()),
                        }))
                    }));
                for change in changelist.changes_mut() {
                    match change {
                        Change::AddNonReplicatedRelation(NonReplicatedRelation {
                            ref mut name,
                            ..
                        }) if name.schema.is_none() => name.schema = Some((&schema).into()),
                        _ => (),
                    }
                }
                self.noria.extend_recipe(changelist).await?;
            }
            Ok(_) => forget_dropped_tables(
                &mut self.replication_offsets.tables,
                changelist.changes(),
                &schema,
            ),
        }

        self.replication_offsets.schema = Some(pos.clone());
        self.clear_mutator_cache();

        // Seed each newly-created table's replication offset to the
        // *start* of the current transaction rather than the DDL's own
        // position. PostgreSQL permits transactional DDL — a single
        // upstream transaction can contain `CREATE TABLE` followed by
        // `INSERT` row events for that table — and the DDL's batch
        // position is mid-transaction under the
        // `(commit_lsn, lsn)` ordering of `PostgresPosition`. Using it
        // as the per-table seed would let row events from the same
        // transaction compare equal-or-less and be wrongly dropped by
        // the per-op already-applied filter in `handle_table_actions`.
        // `transaction_start` returns `(commit_lsn, 0)` for PostgreSQL
        // (a strict lower bound for any event in the same commit) and
        // returns the position unchanged for MySQL (where DDL is
        // implicitly committed and cannot share a transaction with row
        // events). Persisting this seed keeps `max_offset()` populated
        // and avoids triggering a spurious full resnapshot on next
        // restart. See REA-6582.
        let init_offset = pos.transaction_start();
        for table in &added_tables {
            self.replication_offsets
                .tables
                .insert(table.clone(), Some(init_offset.clone()));
            if let Some(mutator) = self.mutator_for_table(table).await? {
                mutator.set_replication_offset(init_offset.clone()).await?;
            } else {
                warn!(
                    table = %table.display_unquoted(),
                    "Just-created table missing replication offset"
                )
            }

            // Online freshly-created table.
            if let Err(err) = self
                .table_status_tx
                .send((table.clone(), TableStatus::Online))
            {
                error!(
                    error = %err,
                    table = %table.display_unquoted(),
                    "Failed to notify controller of freshly-created table",
                );
            }
        }

        Ok(())
    }

    /// Update the log position of the schema and the tables
    async fn handle_log_position(&mut self, pos: &ReplicationOffset) -> ReadySetResult<()> {
        // Update the log position for the schema
        debug!(%pos, "Setting schema replication offset");
        self.noria
            .set_schema_replication_offset(self.catalog.clone(), Some(pos))
            .await?;

        // Update the log position for the tables that are behind this offset
        let tables = self
            .replication_offsets
            .tables
            .iter()
            .filter_map(|(k, v)| match v {
                None => Some(k),
                Some(cur_offset) if *cur_offset < *pos => Some(k),
                Some(_) => None,
            })
            .cloned()
            .collect::<Vec<_>>();

        // Open a mutator for each of them first, so that all can be borrowed at once.
        for table in &tables {
            self.mutator_for_table(table).await?;
        }
        let tables: HashSet<&Relation> = tables.iter().collect();
        let updates = self
            .mutator_map
            .iter_mut()
            .filter(|(table, _)| tables.contains(table))
            .filter_map(|(_, mutator)| mutator.as_mut())
            .map(|mutator| mutator.set_replication_offset(pos.clone()));
        stream::iter(updates)
            .map(Ok)
            .try_for_each_concurrent(OFFSET_UPDATE_CONCURRENCY, |update| update)
            .await?;

        self.replication_offsets.advance_offset(pos.clone())?;

        Ok(())
    }

    /// Send table actions to noria tables, and update the binlog position for the table
    async fn handle_table_actions(
        &mut self,
        table: Relation,
        actions: Vec<(TableOperation, ReplicationOffset)>,
        pos: &ReplicationOffset,
    ) -> ReadySetResult<()> {
        // Per-op already-applied filter. The caller (handle_action) already
        // guarantees `pos > table_offset` at the batch level; this strains
        // out individual operations whose own logged position is <= the
        // table's persisted offset. That can happen inside coalesced
        // batches (e.g. MySQL group commit's merge_table_actions) where
        // the batch-level position alone cannot distinguish stale events
        // from fresh ones. See REA-6582.
        //
        // Snapshot the table offset before acquiring `table_mutator` (which
        // borrows `self` mutably) so we can read both in the same scope.
        let table_offset = self
            .replication_offsets
            .tables
            .get(&table)
            .and_then(Option::as_ref)
            .cloned();
        let total = actions.len();
        let (kept, skipped) = filter_already_applied_ops(actions, table_offset.as_ref())?;
        if skipped > 0 {
            trace!(
                table = %table.display_unquoted(),
                skipped,
                total,
                %pos,
                "filtered already-applied row events inside coalesced batch"
            );
        }
        let mut kept = kept;

        // Send the rows as are
        let table_mutator = if let Some(table) = self.mutator_for_table(&table).await? {
            table
        } else {
            // The only error we are semi "ok" to ignore for table actions is when a table is not
            // found. Failing to execute an action for an existing table may very well get noria
            // into an inconsistent state. This may happen if eg. a worker fails.
            // This is Ok, since replicator task will reconnect again and retry the action as many
            // times as needed for it to succeed, but it is not safe to continue past this point on
            // a failure.
            if self.warned_missing_tables.insert(table.clone()) {
                warn!(
                    table_name = %table.display(readyset_sql::Dialect::PostgreSQL),
                    num_actions = total,
                    position = %pos,
                    "Could not find table, discarding actions"
                );
            }
            return Ok(());
        };

        // If everything was filtered, still advance the persisted offset to
        // `pos`. Otherwise the in-memory `replication_offsets.tables` entry
        // (which we update below) and the on-disk offset would diverge, and
        // a restart would re-stream these same events and re-enter this
        // filter every time.
        if kept.is_empty() {
            table_mutator.set_replication_offset(pos.clone()).await?;
            self.replication_offsets
                .tables
                .insert(table, Some(pos.clone()));
            return Ok(());
        }

        for op in &mut kept {
            if let TableOperation::Update { key, .. } | TableOperation::DeleteByKey { key } = op {
                *key = table_mutator.key_from_column_order(std::mem::take(key))?;
            }
        }

        let batch_size = kept.len();
        kept.push(TableOperation::SetReplicationOffset(pos.clone()));
        let start = std::time::Instant::now();
        table_mutator.perform_all(kept).await?;
        let duration = start.elapsed();
        histogram!(metric::REPLICATOR_BATCH_SIZE).record(batch_size as f64);
        counter!(metric::REPLICATOR_PERFORM_ALL_CALLS).increment(1);
        histogram!(metric::REPLICATOR_PERFORM_ALL_DURATION).record(duration.as_micros() as f64);

        self.replication_offsets
            .tables
            .insert(table, Some(pos.clone()));

        Ok(())
    }

    /// Handle a vector of ReplicationAction by calling the proper ReadySet RPC. If `catchup` is
    /// set, we will not log warnings for skipping entries, as we may iterate over many entries
    /// tables have already seen when catching each table up to the current binlog offset.
    async fn handle_action(
        &mut self,
        actions: Vec<ReplicationAction>,
        pos: ReplicationOffset,
        catchup: bool,
    ) -> ReadySetResult<()> {
        set_failpoint_return_err!(failpoints::REPLICATION_HANDLE_ACTION);
        // First check if we should skip this action due to insufficient log position or lack of
        // interest
        let mut actionables: Vec<ReplicationAction> = Vec::new();
        let mut had_heartbeat = false;
        let mut had_real_table_action = false;
        for action in actions {
            match action {
                ReplicationAction::DdlChange { .. } | ReplicationAction::LogPosition => {
                    let already_applied = match &self.replication_offsets.schema {
                        Some(cur) => pos.try_partial_cmp(cur)?.is_le(),
                        None => false,
                    };
                    if already_applied {
                        if !catchup {
                            warn!(%pos, cur = %self.replication_offsets.schema.as_ref().expect("checked above"),
                                  "Skipping schema update for earlier entry");
                        }
                    } else {
                        actionables.push(action);
                    }
                }
                ReplicationAction::TableAction { table, actions } => {
                    // Intercept heartbeat table writes: extract the timestamp
                    // and drop the event so it never reaches the dataflow.
                    // We extract the timestamp even during catch-up because the lag
                    // reporter is writing fresh heartbeats concurrently — the 2-poll
                    // startup guard in the lag reporter handles stale data from
                    // previous sessions.
                    if self.heartbeat_enabled && self.is_heartbeat_table(&table) {
                        self.extract_heartbeat_timestamp(&actions).await;
                        had_heartbeat = true;
                        continue;
                    }

                    let already_applied = match self.replication_offsets.tables.get(&table) {
                        Some(Some(cur)) => {
                            let ord = pos.try_partial_cmp(cur)?;
                            if ord.is_gt() {
                                trace!(table = %table.display_unquoted(), %cur);
                            }
                            ord.is_le()
                        }
                        _ => {
                            trace!(
                                table = %table.display_unquoted(),
                                "no replication offset for table"
                            );
                            false
                        }
                    };
                    if already_applied {
                        if !catchup {
                            warn!(
                                table = %table.display_unquoted(),
                                %pos,
                                cur = %self.replication_offsets.tables.get(&table)
                                    .expect("checked above").as_ref().expect("checked above"),
                                "Skipping table action for earlier entry"
                            );
                        }
                        continue;
                    }
                    if self.table_filter.should_be_processed(
                        table.schema.as_deref().ok_or_else(|| {
                            internal_err!("All tables should have a schema in the replicator")
                        })?,
                        &table.name,
                    ) {
                        actionables.push(ReplicationAction::TableAction { table, actions });
                        had_real_table_action = true;
                    }
                }
                ReplicationAction::WriteMarker { .. } => actionables.push(action),
                ReplicationAction::Empty => {}
            }
        }

        // If the only table actions in this batch were heartbeats (all intercepted),
        // skip any LogPosition so the persisted offset reflects real dataflow state,
        // not heartbeat bookkeeping. This matters for MySQL, whose connector emits
        // LogPosition alongside table actions; the Postgres connector doesn't emit
        // LogPosition for table-action-only batches so this is a no-op there.
        let skip_log_position = had_heartbeat && !had_real_table_action;

        for action in actionables {
            match action {
                ReplicationAction::DdlChange { schema, changes } => {
                    self.handle_ddl_change(schema, changes, &pos).await?
                }
                ReplicationAction::TableAction { table, actions } => {
                    if !self.written_tables.contains(&table) {
                        self.written_tables.insert(table.clone());
                    }
                    self.handle_table_actions(table, actions, &pos).await?
                }
                ReplicationAction::LogPosition => {
                    if !skip_log_position {
                        self.handle_log_position(&pos).await?;
                    }
                }
                ReplicationAction::WriteMarker { lsn } => (self.write_watermark)
                    .reached(WritePosition::Lsn(lsn), self.written_tables.drain()),
                ReplicationAction::Empty => unreachable!("Should not have an empty action"),
            }
        }
        // A MySQL stream that tracks GTIDs has applied every transaction in its offset.
        if let ReplicationOffset::Gtid(gtids) = &pos {
            let applied = WritePosition::Gtids(gtids.clone());
            self.write_watermark
                .reached(applied, self.written_tables.drain());
        }
        Ok(())
    }

    /// Loop over the actions. `until` may be passed to set a replication offset to stop
    /// replicating at.
    async fn main_loop(
        &mut self,
        position: &mut ReplicationOffset,
        until: Option<ReplicationOffset>,
        controller_tx: &UnboundedSender<ControllerMessage>,
        replicator_rx: &mut UnboundedReceiver<ReplicatorMessage>,
    ) -> ReadySetResult<()> {
        // Notify the controller that we've started replication if we've entered the main (not
        // catchup) replication loop.
        if until.is_none() {
            // Will not error unless the Controller has dropped the rx half of the channel
            let _ = controller_tx.send(ControllerMessage::ReplicationStarted {
                catalog: self.catalog.clone(),
            });
        }

        loop {
            set_failpoint!(failpoints::UPSTREAM, |_| ReadySetResult::Err(
                ReadySetError::ReplicationFailed(
                    "replication-upstream failpoint injected".to_string()
                )
            ));

            if let Some(u) = until.as_ref() {
                if position.try_partial_cmp(u)?.is_ge() {
                    return Ok(());
                }
            }

            select! {
                biased;
                next_actions = self.connector.next_action(position, until.as_ref()).fuse() => match next_actions {
                    Ok((actions, pos)) => {
                        *position = pos.clone();
                        debug!(%position, "Received replication action");

                        trace!(?actions);
                        if let Err(err) = self.handle_action(actions, pos.clone(), until.is_some()).await {
                            if matches!(err, ReadySetError::ResnapshotNeeded) {
                                info!("Change in DDL requires partial resnapshot");
                            } else {
                                error!(error = %err, "Aborting replication task on error");
                                counter!(metric::REPLICATOR_FAILURE).increment(1u64);
                            }
                            // In some cases, we may fail to replicate because of unsupported operations, stop
                            // replicating a table if we encounter this type of error.
                            if let ReadySetError::TableError { table, source } = err {
                                self.deny_replication_for_table(table, source).await?;
                                continue;
                            }
                            return Err(err);
                        };
                        counter!(metric::REPLICATOR_SUCCESS).increment(1u64);
                        // Publish both the stream position and persist frontier now that
                        // the action has been applied. Writing these together after apply
                        // keeps `persisted_offset <= stream_position` visible to the lag
                        // reporter; a pre-apply write of `stream_position` would expose a
                        // window where `persist_lag > consume_lag` purely as a write-ordering
                        // artifact.
                        self.publish_progress_after_apply(pos);
                        debug!(%position, "Successfully applied replication action");
                    }
                    Err(ReadySetError::TableError { table, source }) => {
                        if source.is_networking_related() {
                            // Don't deny replication of the error is caused by networking
                            return Err(ReadySetError::TableError { table, source });
                        }
                        self.deny_replication_for_table(table, source).await?;
                        continue;
                    }
                    Err(e) => return Err(e),
                },
                replicator_message = replicator_rx.recv() => match replicator_message {
                    Some(ReplicatorMessage::ResnapshotTable { table }) => {
                        self.drop_table_for_resnapshot(table).await?;
                        return Err(ReadySetError::ResnapshotNeeded);
                    }
                    Some(ReplicatorMessage::AddTables { tables }) => {
                        for table in tables {
                            if !self.table_filter.should_be_processed(table.schema.as_deref().unwrap(), &table.name) {
                                self.table_filter.allow_replication(table.schema.as_deref().unwrap(), &table.name);
                            }
                        }
                        return Err(ReadySetError::ResnapshotNeeded);
                    }
                    None => {}
                }
            }
        }
    }

    /// When schema changes there is a risk the cached mutators will no longer be in sync
    /// and we need to drop them all
    fn clear_mutator_cache(&mut self) {
        self.mutator_map.clear()
    }

    /// Publish the replicator's progress — the stream position just applied and the
    /// current max-persisted offset — to the shared snapshot read by the lag reporter.
    /// Called after each successfully applied action and from adapter startup so the
    /// reporter has something to compare against on a quiescent database.
    ///
    /// On the error path from `max_present_offset` (e.g. mixed-log-name tables across
    /// a binlog rotation), we publish `None` for the persist frontier so the reporter
    /// falls back to the stream position rather than continuing to surface a stale,
    /// frozen offset.
    fn publish_progress_after_apply(&self, stream_position: ReplicationOffset) {
        let persisted = match self.replication_offsets.max_present_offset() {
            Ok(off) => off.cloned(),
            Err(e) => {
                warn!(error = %e, "Failed to compute max persisted offset");
                None
            }
        };
        self.progress
            .publish_after_apply(stream_position, persisted);
    }

    /// Check if the given table is the heartbeat table.
    fn is_heartbeat_table(&self, table: &Relation) -> bool {
        match self.dialect.engine() {
            SqlEngine::PostgreSQL => {
                table.catalog == self.catalog
                    && table.schema.as_deref() == Some(PG_HEARTBEAT_SCHEMA)
                    && table.name == PG_HEARTBEAT_TABLE_NAME
            }
            // MySQL doesn't use a separate schema for the heartbeat table — it lives
            // in the replicated database. Match on name only; the _readyset_ prefix
            // avoids collisions with user tables.
            SqlEngine::MySQL => table.name == MYSQL_HEARTBEAT_TABLE,
        }
    }

    /// Extract the heartbeat timestamp from a set of table operations and store it
    /// in the shared heartbeat timestamp. Only processes rows matching this instance's
    /// UUID to avoid reading another ReadySet instance's heartbeat.
    async fn extract_heartbeat_timestamp(&self, actions: &[(TableOperation, ReplicationOffset)]) {
        for (action, _) in actions {
            // The heartbeat table has columns (id TEXT, ts TIMESTAMPTZ).
            // Extract both: id at index 0, ts at index 1.
            let (id_value, ts_value): (Option<&DfValue>, Option<&DfValue>) = match action {
                TableOperation::Insert(row) => (row.first(), row.get(1)),
                TableOperation::InsertOrUpdate { row, .. } => (row.first(), row.get(1)),
                TableOperation::Update { key, update } => {
                    // Postgres ON CONFLICT DO UPDATE delivers subsequent heartbeat
                    // writes as WAL UPDATE records. The id is in the key (primary
                    // key) and the ts is in the update modifications (column index 1).
                    let ts = match update.get(1) {
                        Some(Modification::Set(v)) => Some(v),
                        _ => None,
                    };
                    (key.first(), ts)
                }
                _ => continue,
            };

            // Filter: only process rows matching this instance's UUID.
            let matches = match id_value {
                Some(DfValue::Text(id)) => id.as_str() == self.heartbeat_instance_id,
                Some(DfValue::TinyText(id)) => id.as_str() == self.heartbeat_instance_id,
                _ => false,
            };
            if !matches {
                continue;
            }

            let Some(ts_value) = ts_value else {
                continue;
            };

            let system_time: Option<SystemTime> = match ts_value {
                DfValue::TimestampTz(ts) => match ts.to_chrono() {
                    Ok(dt) => Some(dt.into()),
                    Err(error) => {
                        warn!(?ts_value, %error, "Invalid heartbeat timestamp");
                        None
                    }
                },
                _ => {
                    warn!(?ts_value, "Unexpected heartbeat timestamp type");
                    None
                }
            };
            if let Some(st) = system_time {
                self.progress.set_heartbeat_ts(st);
            }
        }
    }

    /// Get a mutator for a noria table from the cache if available, or fetch a new one
    /// from the controller and cache it. Returns None if the table doesn't exist in noria.
    async fn mutator_for_table(&mut self, name: &Relation) -> ReadySetResult<Option<&mut Table>> {
        match self.mutator_map.entry(name.clone()) {
            hash_map::Entry::Occupied(o) => Ok(o.into_mut().as_mut()),
            hash_map::Entry::Vacant(v) => match self.noria.table(name.clone()).await {
                Ok(table) => Ok(v.insert(Some(table)).as_mut()),
                Err(e) if e.caused_by_table_not_found() => {
                    // Cache the not found result as well as the found result
                    Ok(v.insert(None).as_mut())
                }
                Err(e) => Err(e),
            },
        }
    }

    /// Drop one base table if it exists in ReadySet. This is used to clean up the base table
    /// and restart replication to trigger a new snapshot.
    ///
    /// # Arguments
    ///
    /// * `table` - The table to drop
    ///
    /// # Returns
    ///
    /// A `ReadySetResult` indicating success or failure.
    async fn drop_table_for_resnapshot(&mut self, table: Relation) -> ReadySetResult<()> {
        self.replication_offsets.tables.remove(&table);
        let changelist = ChangeList::from_change(
            Change::Drop {
                name: table.clone(),
                if_exists: true,
            },
            self.dialect,
        );
        self.noria.extend_recipe(changelist).await?;
        Ok(())
    }

    /// Remove the table referenced by the provided schema and table name from our base table and
    /// dataflow state (if any).
    async fn remove_table_from_readyset(&mut self, table: Relation) -> ReadySetResult<()> {
        info!(
            table = %table.display(readyset_sql::Dialect::PostgreSQL),
            "Removing table state from readyset"
        );

        // In case of a domain failure, we might be replacing the failed domain.
        // and at the same time attempting to remove a table from readyset.
        // We need to wait for the new domain to be ready before removing the table.
        retry_with_exponential_backoff!(
            || async {
                let mut noria = self.noria.clone();
                noria.replication_offsets(self.catalog.clone()).await
            },
            retries: 5,
            delay: 250,
            backoff: 2,
        )?;

        self.replication_offsets.tables.remove(&table);
        self.mutator_map.remove(&table);
        // Dropping the table cleans up any dataflow state that may have been made as well as
        // cleaning up the base table on disk.
        let changelist = ChangeList::from_changes(
            vec![
                Change::Drop {
                    name: table.clone(),
                    if_exists: true,
                },
                Change::AddNonReplicatedRelation(NonReplicatedRelation {
                    // assuming NonReplicatedRelation has fields `relation` and `reason`
                    name: table,
                    reason: NotReplicatedReason::TableDropped,
                }),
            ],
            self.dialect,
        );

        self.noria.extend_recipe(changelist).await?;
        Ok(())
    }

    /// Stops replicating the given table. This is used to abandon replication for a single table
    /// in the event of an error that won't prevent other tables from successfully replicating.
    async fn deny_replication_for_table(
        &mut self,
        table: Relation,
        source: Box<ReadySetError>,
    ) -> ReadySetResult<()> {
        // This is an error log because we don't know of any operations that will cause
        // this currently--if we see this, we should investigate and fix the issue
        // causing a table to not be supported by our replication
        error!(
            table = %table.display(readyset_sql::Dialect::PostgreSQL),
            error = %source,
            "Will stop replicating a table due to table error"
        );

        let schema = table.schema.clone().ok_or_else(|| {
            // Tables should have a schema defined at this point, or something has gone wrong
            // somewhere. If we don't have a schema at this point, we don't know which
            // table encountered an error, so we fall back to resnapshotting.
            error!(
                table = %table.display(readyset_sql::Dialect::PostgreSQL),
                "Unable to deny replication for table without schema. Will Re-snapshot"
            );
            ReadySetError::ResnapshotNeeded
        })?;
        let name = table.name.clone();

        // Remove the table and any domain state associated with it, so that it is
        // like we never replicated it in the first place
        // If this fails, fall back to resnapshotting to avoid getting in an
        // inconsistent state. Resnapshotting will end up in this block again since
        // there is an action we can't handle--but we cannot stop replicating without
        // successfully removing the table from readyset--that would lead to permanently
        // stale results.
        set_failpoint_return_err!(failpoints::IGNORE_TABLE_FAIL_DROPPING_TABLE);
        self.remove_table_from_readyset(table.clone()).await.map_err(|error| {
            error!(%error, "failed to remove ignored table from readyset, will need to resnapshot it to continue");
            ReadySetError::ResnapshotNeeded
        })?;

        self.table_filter
            .deny_replication(schema.as_str(), name.as_str());
        self.connector
            .deny_replication(schema.as_str(), name.as_str());

        antithesis_sdk::assert_reachable!(
            "Replication denied for a single table and continued",
            &serde_json::json!({
                "schema": schema.as_str(),
                "table": name.as_str(),
                "error": source.to_string(),
            })
        );

        Ok(())
    }
}

pub async fn pg_pool(
    config: pgsql::Config,
    pool_size: usize,
    tls: MakeTlsConnector,
) -> Result<deadpool_postgres::Pool, deadpool_postgres::BuildError> {
    let mgr_config = ManagerConfig {
        recycling_method: RecyclingMethod::Verified,
    };
    let mgr = Manager::from_config(config, tls, mgr_config);
    Pool::builder(mgr).max_size(pool_size).build()
}

/// Drop operations whose paired position is at or below `table_offset`,
/// returning the kept operations and the number of operations skipped.
///
/// `table_offset = None` means the table has no persisted offset yet
/// (first delivery), in which case nothing is filtered.
fn filter_already_applied_ops(
    actions: Vec<(TableOperation, ReplicationOffset)>,
    table_offset: Option<&ReplicationOffset>,
) -> ReadySetResult<(Vec<TableOperation>, usize)> {
    let total = actions.len();
    let mut kept: Vec<TableOperation> = Vec::with_capacity(total);
    for (op, op_pos) in actions {
        let already_applied = match table_offset {
            Some(cur) => op_pos.try_partial_cmp(cur)?.is_le(),
            None => false,
        };
        if !already_applied {
            kept.push(op);
        }
    }
    let skipped = total - kept.len();
    Ok((kept, skipped))
}

fn forget_dropped_tables<'a>(
    offsets: &mut HashMap<Relation, Option<ReplicationOffset>>,
    changes: impl IntoIterator<Item = &'a Change>,
    schema: &str,
) {
    let before = offsets.len();
    for change in changes {
        match change {
            Change::Drop { name, .. } => {
                let mut name = name.clone();
                name.schema.get_or_insert_with(|| schema.into());
                offsets.remove(&name);
            }
            Change::DropSchema(dropped) => {
                offsets.retain(|table, _| table.schema.as_ref() != Some(dropped))
            }
            _ => {}
        }
    }
    antithesis_sdk::assert_sometimes!(
        offsets.len() < before,
        "Replicator forgot offsets of dropped tables",
        &serde_json::json!({})
    );
}

#[cfg(test)]
mod tests {
    use database_utils::ReplicationServerId;
    use replication_offset::mysql::MySqlPosition;

    use super::*;

    fn slot_name(server_id: Option<&str>, catalog: Option<&str>) -> String {
        let config = UpstreamConfig {
            replication_server_id: server_id.map(|id| ReplicationServerId(id.to_owned())),
            ..UpstreamConfig::default()
        };
        replication_slot_name(&config, catalog.map(SqlIdentifier::from).as_ref())
    }

    #[test]
    fn slot_names_fit_postgres_identifier_limit() {
        // The longest replication server id that the configuration accepts.
        let repl_slot_name = slot_name(Some(&"a".repeat(43)), None);
        assert!(repl_slot_name.len() <= 63);
        assert!(resnapshot_slot_name(&repl_slot_name).len() <= 63);

        // The longest replication server id that leaves room for a catalog's hash.
        let repl_slot_name = slot_name(Some(&"a".repeat(34)), Some(&"a".repeat(63)));
        assert_eq!(resnapshot_slot_name(&repl_slot_name).len(), 63);
    }

    #[test]
    fn slot_names_are_stable() {
        assert_eq!(slot_name(None, None), "readyset");
        assert_eq!(slot_name(Some("x"), None), "readyset_x");
        assert_eq!(slot_name(None, Some("db2")), "readyset_00213a71");
        assert_eq!(slot_name(Some("x"), Some("db2")), "readyset_x_00213a71");
    }

    fn pos(p: u64) -> ReplicationOffset {
        ReplicationOffset::MySql(
            MySqlPosition::from_file_name_and_position("binlog.000001".to_string(), p)
                .expect("valid"),
        )
    }

    fn ins(v: i64) -> TableOperation {
        TableOperation::Insert(vec![DfValue::from(v)])
    }

    #[test]
    fn filter_keeps_all_when_no_table_offset() {
        let actions = vec![(ins(1), pos(10)), (ins(2), pos(20))];
        let (kept, skipped) = filter_already_applied_ops(actions, None).unwrap();
        assert_eq!(kept.len(), 2);
        assert_eq!(skipped, 0);
    }

    #[test]
    fn filter_drops_ops_at_or_below_table_offset() {
        // table_offset = 15: ops at <=15 are stale; ops at >15 are fresh.
        let actions = vec![
            (ins(1), pos(10)), // stale
            (ins(2), pos(15)), // stale (== table_offset)
            (ins(3), pos(20)), // fresh
            (ins(4), pos(30)), // fresh
        ];
        let off = pos(15);
        let (kept, skipped) = filter_already_applied_ops(actions, Some(&off)).unwrap();
        assert_eq!(skipped, 2);
        assert_eq!(kept.len(), 2);
        // Verify the kept ops are the ones with values 3 and 4.
        let values: Vec<_> = kept
            .iter()
            .filter_map(|op| match op {
                TableOperation::Insert(row) => Some(row[0].clone()),
                _ => None,
            })
            .collect();
        assert_eq!(values, vec![DfValue::from(3), DfValue::from(4)]);
    }

    #[test]
    fn filter_drops_everything_when_all_stale() {
        let actions = vec![(ins(1), pos(5)), (ins(2), pos(10))];
        let off = pos(20);
        let (kept, skipped) = filter_already_applied_ops(actions, Some(&off)).unwrap();
        assert_eq!(skipped, 2);
        assert!(kept.is_empty());
    }

    #[test]
    fn filter_keeps_everything_when_all_fresh() {
        let actions = vec![(ins(1), pos(50)), (ins(2), pos(60))];
        let off = pos(20);
        let (kept, skipped) = filter_already_applied_ops(actions, Some(&off)).unwrap();
        assert_eq!(skipped, 0);
        assert_eq!(kept.len(), 2);
    }

    #[test]
    fn filter_handles_empty_input() {
        let (kept, skipped) = filter_already_applied_ops(vec![], None).unwrap();
        assert!(kept.is_empty());
        assert_eq!(skipped, 0);
    }

    #[test]
    fn forgets_only_dropped_tables() {
        let t = |schema: &str| Relation::new(Some(schema.into()), "t".into());
        let drop_table = |name| Change::Drop {
            name,
            if_exists: false,
        };
        let mut offsets = HashMap::from(["db", "a", "b", "c"].map(|s| (t(s), None)));
        let changes = [
            drop_table("t".into()),
            drop_table(t("a")),
            Change::DropSchema("b".into()),
        ];
        forget_dropped_tables(&mut offsets, &changes, "db");
        assert_eq!(offsets.into_keys().collect::<Vec<_>>(), [t("c")]);
    }
}
