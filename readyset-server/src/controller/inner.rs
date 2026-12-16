#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unimplemented,
    clippy::unreachable
)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::iter;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use database_utils::tls::ServerCertVerification;
use database_utils::{UpstreamConfig, UpstreamFailure, UpstreamServer, UpstreamServers};
use dataflow::DomainIndex;
use failpoint_macros::{failpoint, set_failpoint};
use futures::future::Fuse;
use futures::{Future, FutureExt};
use http::Method;
use metric::{UPSTREAM_CONNECT_RETRIES_TOTAL, UPSTREAM_FAILOVER_TOTAL};
use metrics::{counter, gauge};
use readyset_client::consensus::{Authority, AuthorityControl};
use readyset_client::debug::stats::PersistentStats;
use readyset_client::query::QueryId;
use readyset_client::recipe::changelist::Change;
use readyset_client::recipe::{ChangeList, ExtendRecipeResult, ExtendRecipeSpec, MigrationStatus};
use readyset_client::replay_path::ReplayPathInfo;
use readyset_client::status::{
    CurrentStatus, ReadySetControllerStatus, ReplicationChannelStatus, ReplicationStatus,
};
use readyset_client::{GraphvizOptions, TableStatus, ViewCreateRequest, WorkerDescriptor};
use readyset_errors::{internal_err, ReadySetError, ReadySetResult};
use readyset_sql::ast::{Relation, SqlIdentifier};
use readyset_sql::Dialect;
use readyset_sql_parsing::ParsingPreset;
use readyset_telemetry_reporter::TelemetrySender;
#[cfg(feature = "failure_injection")]
use readyset_util::failpoints;
use readyset_util::futures::abort_on_panic;
use readyset_util::shutdown::ShutdownReceiver;
use readyset_util::time_scope;
use readyset_version::RELEASE_VERSION;
use replication_offset::ReplicationOffset;
use replicators::replication_lag_reporter::SharedLagStatus;
use replicators::table_filter::TableFilter;
use replicators::write_watermark::WriteWatermark;
use replicators::{ControllerMessage, ReplicatorMessage};
use reqwest::Url;
use slotmap::{DefaultKey, Key, KeyData, SlotMap};
use tokio::select;
use tokio::sync::mpsc::{self, UnboundedSender};
use tokio::sync::{watch, Mutex, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tracing::{debug, error, info, info_span, warn, Instrument};

use crate::controller::events::EventsHandle;
use crate::controller::state::{DfState, DfStateHandle};
use crate::controller::{ControllerState, Worker, WorkerIdentifier};
use crate::worker::WorkerRequest;

use super::cdc_selector::CdcServerSelector;
use super::table_status::TableStatusState;

/// Maximum amount of time to wait for an `extend_recipe` request to run synchronously, before we
/// let it run in the background and return [`ExtendRecipeResult::Pending`].
const EXTEND_RECIPE_MAX_SYNC_TIME: Duration = Duration::from_secs(5);

/// Timeout for logging slow `external_request` handling
const SLOW_REQUEST_THRESHOLD: Duration = Duration::from_secs(1);

/// Domain recovery gives up after this many failed attempts, which fails the controller.
const MAX_DOMAIN_RECOVERY_ATTEMPTS: u32 = 15;
/// The wait before the first retry of domain recovery. It doubles with each retry, up to
/// [`DOMAIN_RECOVERY_MAX_RETRY_DELAY`].
const DOMAIN_RECOVERY_RETRY_DELAY: Duration = Duration::from_millis(100);
/// The longest wait between two attempts.
const DOMAIN_RECOVERY_MAX_RETRY_DELAY: Duration = Duration::from_secs(5);

/// A handle to a migration running in the background. Used as part of
/// [`Leader::running_migrations`].
type RunningMigration = Fuse<JoinHandle<ReadySetResult<()>>>;

/// The ReadySet leader, responsible for making control-plane decisions for the whole of a ReadySet
/// cluster.
///
/// This runs inside a `Controller` when it is elected as leader.
///
/// It keeps track of the structure of the underlying data flow graph and its domains. `Controller`
/// does not allow direct manipulation of the graph. Instead, changes must be instigated through a
/// `Migration`, which can be performed using `Leader::migrate`. Only one `Migration` can
/// occur at any given point in time.
pub struct Leader {
    pub(super) dataflow_state_handle: Arc<DfStateHandle>,
    controller_uri: Url,
    /// Sender end of the worker's request channel; cloned into the
    /// `controller::Worker` we construct from a `WorkerDescriptor`.
    worker_tx: tokio::sync::mpsc::Sender<WorkerRequest>,
    /// Interval on which to automatically run recovery as long as there are unscheduled domains
    background_recovery_interval: Duration,
    /// Are we currently trying to run recovery in the background?
    background_recovery_running: Arc<AtomicBool>,
    /// Whether to log statements received by the replicators
    replicator_statement_logging: bool,
    /// Configuration for the replicator
    pub(super) replicator_config: UpstreamConfig,
    /// A client to the current authority.
    pub(super) authority: Arc<Authority>,
    /// Parsing mode for the controller (used in extend_recipe and the replicator)
    parsing_preset: ParsingPreset,
    /// A map of currently running migrations.
    ///
    /// Requests to `/extend_recipe` run for at least [`EXTEND_RECIPE_MAX_SYNC_TIME`], after which
    /// a handle to the running migration is placed here, where it can be queried via an rpc to
    /// `/migration_status`.
    running_migrations: Mutex<SlotMap<DefaultKey, RunningMigration>>,
    /// A channel that will be notified if a background task for the controller fails
    pub(super) background_task_failed: mpsc::Sender<ReadySetError>,
    pub(super) running_recovery: Option<watch::Receiver<ReadySetResult<()>>>,
    /// This channel is for sending events to the controller.
    pub(super) controller_tx: UnboundedSender<ControllerMessage>,
    /// The currently known state for all tables.
    table_statuses: TableStatusState,
    /// Any TableStatus updates sent here will update this controller's state machine.
    pub(super) table_status_tx: UnboundedSender<(Relation, TableStatus)>,
    /// The running replication task of each replicated catalog. Empty while replication is
    /// stopped or disabled.
    pub(super) replication_channels: BTreeMap<Option<SqlIdentifier>, ReplicationChannel>,
    /// The CDC server list the replication task walks. Replaced in place by CHANGE CDC so a
    /// running task sees the new failover candidates.
    pub(super) cdc_server_list: Arc<RwLock<Option<UpstreamServers>>>,
    /// The permits to snapshot a table, which all replication tasks share.
    snapshot_permits: Arc<Semaphore>,
    /// Advanced by the replicator as it applies the writes that writers wait for.
    write_watermark: WriteWatermark,
}

/// A running replication task and the state it shares with the leader.
#[derive(Debug)]
pub(super) struct ReplicationChannel {
    /// This channel is for sending events to the replicator.
    tx: UnboundedSender<ReplicatorMessage>,
    /// Handle to the running replicator task, used to stop it for failover.
    handle: JoinHandle<()>,
    /// Dedicated stop signal for the replicator task (separate from process shutdown).
    stop_tx: watch::Sender<bool>,
    /// Shared replication lag status, written by the replicator's background task.
    lag_status: SharedLagStatus,
    /// The `host:port` of the CDC server replication is currently using.
    task_active_cdc_server: Arc<RwLock<Option<String>>>,
}

impl ReplicationChannel {
    /// Return the `host:port` of the CDC server replication is currently using.
    pub(super) fn active_cdc_server(&self) -> Option<String> {
        self.task_active_cdc_server
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Signal the task to stop and wait up to `timeout` for it to finish. Abort the task if it
    /// is still running after `timeout`.
    pub(super) async fn stop(self, timeout: Duration) -> ReadySetResult<()> {
        let _ = self.stop_tx.send(true);

        let abort = self.handle.abort_handle();
        match tokio::time::timeout(timeout, self.handle).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                error!(%e, "Replicator task panicked during shutdown");
                Err(ReadySetError::Internal(format!(
                    "replicator panicked during shutdown: {e}"
                )))
            }
            Err(_) => {
                abort.abort();
                Err(ReadySetError::Internal(
                    "replicator did not stop within timeout; aborted".into(),
                ))
            }
        }
    }
}

impl Leader {
    /// Run all tasks required to be the leader. This may spawn tasks that may become ready
    /// asynchronously. controller_tx is used to notify the Controller of events.
    pub(super) async fn start(
        &mut self,
        controller_tx: UnboundedSender<ControllerMessage>,
        telemetry_sender: TelemetrySender,
        shutdown_rx: ShutdownReceiver,
    ) {
        // Log the Controller startup
        #[allow(clippy::unwrap_used)] // won't panic if UNIX_EPOCH is used
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        if let Err(error) = self
            .authority
            .update_persistent_stats(|stats: Option<PersistentStats>| {
                let mut stats = stats.unwrap_or_default();
                stats.last_controller_startup = Some(now);
                Ok(stats)
            })
            .await
        {
            warn!(%error, "Failed to persist stats in the Authority");
        }

        // When the controller becomes the leader, we need to read updates
        // from the binlog.
        for catalog in self.replicated_catalogs().collect::<Vec<_>>() {
            if let Some(channel) = self
                .spawn_replicator(
                    catalog.clone(),
                    controller_tx.clone(),
                    telemetry_sender.clone(),
                    shutdown_rx.clone(),
                    true, // server_startup: resnapshot to capture config changes
                )
                .await
            {
                self.replication_channels.insert(catalog, channel);
            }
        }
    }

    /// Return the replicated catalogs: `None` for the URL's catalog, then the others.
    pub(super) fn replicated_catalogs(&self) -> impl Iterator<Item = Option<SqlIdentifier>> + '_ {
        let others = self.replicator_config.replication_catalogs.iter();
        iter::once(None).chain(others.map(|catalog| Some(catalog.as_str().into())))
    }

    /// Return the catalog of the replication channel `channel`. The URL's catalog is channel
    /// `''`, and its name also refers to it.
    pub(super) fn channel_catalog(&self, channel: &str) -> ReadySetResult<Option<SqlIdentifier>> {
        if channel.is_empty() || self.replicator_config.cdc_servers()?.db_name() == Some(channel) {
            return Ok(None);
        }
        if self
            .replicator_config
            .replication_catalogs
            .iter()
            .any(|c| c == channel)
        {
            return Ok(Some(channel.into()));
        }
        Err(ReadySetError::BadRequest(format!(
            "unknown replication channel '{channel}'"
        )))
    }

    /// Return the catalog for the database in the name of `table`.
    pub(super) fn table_catalog(&self, table: &Relation) -> ReadySetResult<Option<SqlIdentifier>> {
        match &table.catalog {
            Some(database) => self.channel_catalog(database).map_err(|error| match error {
                ReadySetError::BadRequest(_) => {
                    ReadySetError::BadRequest(format!("database {database} is not replicated"))
                }
                error => error,
            }),
            None => Ok(None),
        }
    }

    /// Return the catalog of the replication channel `channel`, or all replicated catalogs if
    /// `channel` is `None`.
    pub(super) fn channel_catalogs(
        &self,
        channel: Option<&str>,
    ) -> ReadySetResult<Vec<Option<SqlIdentifier>>> {
        match channel {
            Some(channel) => Ok(vec![self.channel_catalog(channel)?]),
            None => Ok(self.replicated_catalogs().collect()),
        }
    }

    /// Return whether replication is enabled and `catalog` has no running replication channel.
    pub(super) fn channel_stopped(&self, catalog: &Option<SqlIdentifier>) -> bool {
        self.replicator_config.replication_enabled
            && !self.replication_channels.contains_key(catalog)
    }

    /// Return the status of the replication channel of `catalog`.
    async fn replication_channel_status(
        &self,
        ds: &DfState,
        catalog: Option<SqlIdentifier>,
    ) -> ReadySetResult<ReplicationChannelStatus> {
        let replication_offsets = if ds.all_domains_placed() {
            Some(ds.published_replication_offsets(catalog.as_ref()).await?)
        } else {
            None
        };

        Ok(ReplicationChannelStatus {
            replication_status: if !self.replicator_config.replication_enabled {
                ReplicationStatus::Disabled
            } else if self.channel_stopped(&catalog) {
                ReplicationStatus::Stopped
            } else {
                ReplicationStatus::Running
            },

            cdc_server: self
                .replication_channels
                .get(&catalog)
                .and_then(ReplicationChannel::active_cdc_server),

            max_replication_offset: replication_offsets
                .as_ref()
                .and_then(|offs| offs.max_offset().ok().flatten().cloned()),
            min_replication_offset: replication_offsets
                .as_ref()
                .and_then(|offs| offs.min_present_offset().ok().flatten().cloned()),
            catalog: catalog.map(|catalog| catalog.to_string()),
        })
    }

    /// Start replication/binlog synchronization in an infinite loop
    /// on any error the task will retry again and again, because in case
    /// a connection to the primary was lost for any reason, all we want is to
    /// connect again, and catch up from the binlog
    ///
    /// TODO: how to handle the case where we need a full new replica
    /// Return the spawned replication task of `catalog`, or `None` if replication was skipped
    /// due to configuration (disabled, no URL, etc.).
    pub(super) async fn spawn_replicator(
        &self,
        catalog: Option<SqlIdentifier>,
        controller_tx: UnboundedSender<ControllerMessage>,
        telemetry_sender: TelemetrySender,
        mut shutdown_rx: ShutdownReceiver,
        server_startup: bool,
    ) -> Option<ReplicationChannel> {
        if !self.replicator_config.replication_enabled {
            let _ = controller_tx.send(ControllerMessage::SnapshotDone { catalog });
            info!("Replication disabled; skipping snapshotting and replication");
            return None;
        }

        if self.replicator_config.cdc_db_url.is_empty()
            && self.replicator_config.upstream_db_url.is_empty()
        {
            // Controller must be notified that snapshot is completed even though we don't have an
            // upstream db. This is only relevant for tests as users will not run without an
            // upstream.
            // Ignore the result since we will not error unless we have somehow dropped the rx half
            // of the channel
            let _ = controller_tx.send(ControllerMessage::SnapshotDone { catalog });
            info!("No primary instance specified");
            return None;
        }
        let servers = match self.replicator_config.cdc_servers() {
            Ok(servers) => servers,
            Err(e) => {
                error!("Error in replication config: {e}");
                if let Err(e) = controller_tx.send(ControllerMessage::UnrecoverableError(e)) {
                    error!("Failed to notify controller of replication config error: {e}");
                }
                return None;
            }
        };
        let dialect: Dialect = servers.database_type().into();
        let mut table_filter = match TableFilter::try_new(
            dialect,
            self.replicator_config.replication_tables.as_deref(),
            self.replicator_config.replication_tables_ignore.as_deref(),
            match dialect {
                Dialect::MySQL => servers.db_name(),
                Dialect::PostgreSQL => None,
            },
        ) {
            Ok(table_filter) => table_filter,
            Err(e) => {
                error!("Error in replication filter config: {e}");
                if let Err(e) = controller_tx.send(ControllerMessage::UnrecoverableError(e)) {
                    error!("Failed to notify controller of replication filter config error: {e}");
                }
                return None;
            }
        };

        let controller_uri = self.controller_uri.clone();
        let replicator_restart_timeout = self.replicator_config.replicator_restart_timeout;
        let config = self.replicator_config.clone();
        let replicator_statement_logging = self.replicator_statement_logging;
        let parsing_preset = self.parsing_preset;
        let table_status_tx = self.table_status_tx.clone();
        let snapshot_permits = self.snapshot_permits.clone();
        let lag_status = SharedLagStatus::default();
        let replication_lag_status = lag_status.clone();
        let write_watermark = self.write_watermark.clone();
        *self
            .cdc_server_list
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(servers);
        let cdc_server_list = self.cdc_server_list.clone();
        let active_cdc_server = Arc::new(RwLock::new(None));
        let task_active_cdc_server = active_cdc_server.clone();

        let span = info_span!("replicator", catalog = catalog.as_ref().map(|c| c.as_str()));

        let (tx, mut replicator_rx) = mpsc::unbounded_channel();
        let (stop_tx, mut stop_rx) = watch::channel(false);

        // The replication task ideally won't panic, but if it does and we arent replicating, that
        // will mean the data we return, will be more and more stale, and the transaction logs on
        // the upstream will be filling up disk
        // So, we abort on any panic of the replicator task.
        let handle = tokio::spawn(abort_on_panic(async move {
            let stopped_cdc_server = active_cdc_server.clone();
            let replication_future = async move {
                // The replicator wants to know if we're restarting the server so that it can
                // resnapshot to capture changes made to replication-tables.
                let mut server_startup = server_startup;
                let mut selector = CdcServerSelector::new(config.upstream_connect_retries);
                let verification = match ServerCertVerification::from(&config).await {
                    Ok(verification) => verification,
                    Err(error) => {
                        error!(%error, "Invalid TLS configuration for the CDC connection");
                        ServerCertVerification::Default
                    }
                };
                loop {
                    let servers = cdc_server_list
                        .read()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone();
                    let Some(servers) = servers else {
                        error!("No CDC servers configured");
                        tokio::time::sleep(replicator_restart_timeout).await;
                        continue;
                    };
                    let server = selector.current(&servers).clone();
                    *active_cdc_server.write().unwrap_or_else(|e| e.into_inner()) = None;
                    let mut url = server.url().clone();
                    if let Some(catalog) = &catalog {
                        url.set_db_name(catalog.to_string());
                    }

                    if let Err(error) = url
                        .connect_bounded(&verification, config.upstream_connect_timeout)
                        .await
                    {
                        let failure = error.upstream_failure();
                        if failure == UpstreamFailure::Down {
                            counter!(
                                UPSTREAM_CONNECT_RETRIES_TOTAL,
                                "server" => server.display().to_string()
                            )
                            .increment(1);
                            if record_cdc_failure(&mut selector, &servers, &server, &error) {
                                continue;
                            }
                        }
                        error!(
                            target: "replicators",
                            server = %server.display(),
                            %error,
                            timeout_sec = replicator_restart_timeout.as_secs(),
                            "Could not connect to the CDC server, will retry after timeout"
                        );
                        let _ = controller_tx.send(ControllerMessage::RecoverableError {
                            catalog: catalog.clone(),
                            error: ReadySetError::ReplicationFailed(format!(
                                "could not connect to CDC server {}: {error}",
                                server.display()
                            )),
                        });
                        tokio::time::sleep(replicator_restart_timeout).await;
                        continue;
                    }
                    *active_cdc_server.write().unwrap_or_else(|e| e.into_inner()) =
                        Some(server.display().to_string());
                    info!(
                        target: "replicators",
                        server = %server.display(),
                        "Connecting the replicator to the CDC server"
                    );
                    // The list this iteration selected from, including edits made while running.
                    let config = UpstreamConfig {
                        cdc_db_url: servers.clone().into_vec(),
                        ..config.clone()
                    };
                    let stream_started = AtomicBool::new(false);

                    let noria: readyset_client::ReadySetHandle =
                        readyset_client::ReadySetHandle::make_raw(
                            controller_uri.clone(),
                            None,
                            None,
                        );

                    match replicators::NoriaAdapter::start(
                        noria,
                        &config,
                        &url,
                        catalog.clone(),
                        &mut table_filter,
                        &controller_tx,
                        &mut replicator_rx,
                        telemetry_sender.clone(),
                        server_startup,
                        replicator_statement_logging,
                        parsing_preset,
                        table_status_tx.clone(),
                        replication_lag_status.clone(),
                        write_watermark.clone(),
                        &stream_started,
                        &snapshot_permits,
                    )
                    .await
                    {
                        // Unrecoverable errors, propagate the error the controller and kill the
                        // loop.
                        Err(err) if err.caused_by_recipe_invariant_violation() => {
                            if let Err(e) =
                                controller_tx.send(ControllerMessage::UnrecoverableError(err))
                            {
                                error!(error = %e, "Could not notify controller of critical error. The system may be in an invalid state");
                            }
                            break;
                        }
                        Err(error) => {
                            // On each replication error we wait for `replicator_restart_timeout`
                            // then try again
                            error!(
                                target: "replicators",
                                %error,
                                timeout_sec=replicator_restart_timeout.as_secs(),
                                "Error in replication, will retry after timeout"
                            );
                            // Only a server that never streamed spends its retries.
                            let failover = if stream_started.load(Ordering::Relaxed) {
                                selector.record_success();
                                false
                            } else {
                                record_cdc_failure(&mut selector, &servers, &server, &error)
                            };
                            // Send the error to the controller so that we can update the replicator
                            // status
                            let _ = controller_tx.send(ControllerMessage::RecoverableError {
                                catalog: catalog.clone(),
                                error,
                            });
                            if !failover {
                                tokio::time::sleep(replicator_restart_timeout).await;
                            }
                        }
                    }
                    server_startup = false;
                }
            };

            tokio::select! {
                _ = replication_future => {},
                _ = shutdown_rx.recv() => {},
                _ = stop_rx.wait_for(|v| *v) => {},
            }
            *stopped_cdc_server
                .write()
                .unwrap_or_else(|e| e.into_inner()) = None;
        }
        .instrument(span)));

        Some(ReplicationChannel {
            tx,
            handle,
            stop_tx,
            lag_status,
            task_active_cdc_server,
        })
    }

    fn log_incoming_create_cache_stmts(&self, changelist: &ChangeList) {
        changelist.changes().for_each(|c| {
            if let Change::CreateCache(cc) = c {
                let query_id = QueryId::from_select(
                    &cc.statement,
                    &changelist.schema_search_path,
                    changelist.catalog.as_ref(),
                );
                info!(
                    query_id = %query_id,
                    name = cc.name.as_ref().map(|n| n.display_unquoted().to_string()),
                    trx_cache_policy = ?cc.trx_cache_policy,
                    "creating cache"
                );
            }
        });
    }

    #[failpoint(failpoints::CONTROLLER_REQUEST)]
    #[allow(clippy::let_unit_value)]
    pub(super) async fn external_request(
        &self,
        method: Method,
        path: &str,
        query: Option<String>,
        body: Bytes,
        authority: &Arc<Authority>,
        leader_ready: bool,
        maintenance_mode: bool,
    ) -> ReadySetResult<Vec<u8>> {
        macro_rules! return_serialized {
            ($expr:expr) => {{
                debug!(%method, %path, "successfully handled HTTP request");
                return Ok(::bincode::serialize(&$expr)?);
            }};
        }

        let span =
            info_span!("readyset_server::controller::inner::external_request", %method, %path);
        let _time = time_scope(span, SLOW_REQUEST_THRESHOLD);

        debug!(%method, %path, "received external HTTP request");

        let require_leader_ready = move || -> ReadySetResult<()> {
            if !leader_ready {
                Err(ReadySetError::LeaderNotReady)
            } else {
                Ok(())
            }
        };

        match (&method, path) {
            (&Method::GET, "/graph") => {
                let ds = self.dataflow_state_handle.read().await;
                let node_sizes = ds.node_sizes().await?;
                Ok(ds.graphviz(Some(node_sizes)).into_bytes())
            }
            (&Method::GET, path) if path.starts_with("/graph/") => {
                #[allow(clippy::unwrap_used)]
                let query_name = Relation::new(None, path.get("/graph/".len()..).unwrap().into());
                let ds = self.dataflow_state_handle.read().await;
                let node_sizes = ds.node_sizes().await?;
                Ok(ds
                    .graphviz_for_query(&query_name, Some(node_sizes))?
                    .into_bytes())
            }
            (&Method::POST, "/graphviz") => {
                let opts: GraphvizOptions = bincode::deserialize(&body)?;
                let ds = self.dataflow_state_handle.read().await;
                let node_sizes = ds.node_sizes().await?;
                return_serialized!(if let Some(query) = &opts.for_query {
                    ds.graphviz_for_query(query, Some(node_sizes))?
                } else {
                    ds.graphviz(Some(node_sizes))
                });
            }
            (&Method::GET | &Method::POST, "/get_statistics") => {
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.get_statistics().await?);
            }
            (&Method::GET | &Method::POST, "/instances") => {
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.get_instances());
            }
            (&Method::GET | &Method::POST, "/controller_uri") => {
                return_serialized!(self.controller_uri);
            }
            (&Method::GET, "/workers") | (&Method::POST, "/workers") => {
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(&ds.workers.keys().collect::<Vec<_>>())
            }
            (&Method::GET, "/healthy_workers") | (&Method::POST, "/healthy_workers") => {
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(&ds
                    .workers
                    .iter()
                    .filter(|w| w.1.healthy)
                    .map(|w| w.0)
                    .collect::<Vec<_>>());
            }
            (&Method::GET | &Method::POST, "/domains") => {
                let ds = self.dataflow_state_handle.read().await;
                let res: HashMap<DomainIndex, Option<WorkerIdentifier>> = ds
                    .domains
                    .iter()
                    .map(|(di, dh)| (*di, dh.worker().cloned()))
                    .collect();
                return_serialized!(res)
            }
            (&Method::GET | &Method::POST, "/materialization_info") => {
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.materialization_info().await?);
            }
            (&Method::POST, "/materialization_info_for_cache") => {
                let cache: Relation = bincode::deserialize(&body)?;
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.materialization_info_for_cache(&cache).await?);
            }
            (&Method::GET, "/allocated_bytes") => {
                let alloc_bytes = tikv_jemalloc_ctl::epoch::mib()
                    .and_then(|m| m.advance())
                    .and_then(|_| tikv_jemalloc_ctl::stats::allocated::mib())
                    .and_then(|m| m.read())
                    .ok();
                return_serialized!(alloc_bytes);
            }
            (&Method::POST, "/set_memory_limit") => {
                let (period, limit) = bincode::deserialize(&body)?;
                let res: Result<(), ReadySetError> = {
                    let ds = self.dataflow_state_handle.read().await;
                    for worker in ds.workers.values() {
                        worker.set_memory_limit(period, limit).await?;
                    }
                    Ok(())
                };
                return_serialized!(res);
            }
            (&Method::GET | &Method::POST, "/version") => {
                return_serialized!(RELEASE_VERSION);
            }
            (&Method::GET | &Method::POST, "/enter_maintenance_mode") => {
                let _ = self
                    .controller_tx
                    .send(ControllerMessage::EnterMaintenanceMode);
                warn!("Entering maintenance mode");
                return_serialized!(());
            }
            (&Method::GET | &Method::POST, "/exit_maintenance_mode") => {
                let _ = self
                    .controller_tx
                    .send(ControllerMessage::ExitMaintenanceMode);
                warn!("Exiting maintenance mode");
                return_serialized!(());
            }
            (&Method::POST, "/tables") => {
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.tables())
            }
            (&Method::POST, "/table_statuses") => {
                let all: bool = bincode::deserialize(&body)?;
                let table_statuses = self.table_statuses.get(all).await;
                return_serialized!(table_statuses)
            }
            (&Method::POST, "/set_table_status") => {
                let statuses: HashMap<Relation, TableStatus> = bincode::deserialize(&body)?;
                self.table_statuses.set(statuses).await?;
                return_serialized!(())
            }
            (&Method::POST, "/resnapshot_table") => {
                let mut table: Relation = bincode::deserialize(&body)?;
                table.catalog = self.table_catalog(&table)?;
                if !self.dataflow_state_handle.read().await.has_table(&table) {
                    return Err(ReadySetError::TableNotFound {
                        name: table.name.into(),
                        schema: table.schema.map(Into::into),
                    });
                }
                if let Some(channel) = self.replication_channels.get(&table.catalog) {
                    let _ = channel
                        .tx
                        .send(ReplicatorMessage::ResnapshotTable { table });
                }
                return_serialized!(());
            }
            (&Method::POST, "/add_filter_tables") => {
                let mut tables: Vec<Relation> = bincode::deserialize(&body)?;
                for table in &mut tables {
                    table.catalog = self.table_catalog(table)?;
                }
                let ds = self.dataflow_state_handle.read().await;
                if let Some(table) = tables.iter().find(|table| ds.has_table(table)) {
                    return Err(ReadySetError::TableAlreadyExists {
                        name: table.name.to_string(),
                        schema: table.schema.clone().map(Into::into),
                    });
                }
                let mut tables_by_catalog: HashMap<Option<SqlIdentifier>, Vec<Relation>> =
                    HashMap::new();
                for table in tables {
                    tables_by_catalog
                        .entry(table.catalog.clone())
                        .or_default()
                        .push(table);
                }
                for (catalog, tables) in tables_by_catalog {
                    if let Some(channel) = self.replication_channels.get(&catalog) {
                        let _ = channel.tx.send(ReplicatorMessage::AddTables { tables });
                    }
                }
                return_serialized!(());
            }
            (&Method::POST, "/non_replicated_relations") => {
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.non_replicated_relations())
            }
            (&Method::POST, "/views") => {
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.views())
            }
            (&Method::POST, "/verbose_views") => {
                let (query_id, name): (Option<QueryId>, Option<Relation>) =
                    bincode::deserialize(&body)?;
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.verbose_views(query_id, name.as_ref()))
            }
            (&Method::POST, "/views_info") => {
                let (queries, dialect): (Vec<ViewCreateRequest>, _) = bincode::deserialize(&body)?;
                gauge!(metric::CONTROLLER_RPC_VIEWS_INFO_NUM_QUERIES,).set(queries.len() as f64);
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.views_info(queries, dialect))
            }
            (&Method::GET, "/nodes") => {
                let ds = self.dataflow_state_handle.read().await;
                let nodes = if let Some(query) = &query {
                    let pairs = querystring::querify(query);
                    if let Some((_, worker)) = &pairs.into_iter().find(|(k, _)| *k == "w") {
                        ds.nodes_on_worker(Some(&worker.parse()?))
                            .into_values()
                            .flatten()
                            .collect::<Vec<_>>()
                    } else {
                        ds.nodes_on_worker(None)
                            .into_values()
                            .flatten()
                            .collect::<Vec<_>>()
                    }
                } else {
                    // all data-flow nodes
                    ds.nodes_on_worker(None)
                        .into_values()
                        .flatten()
                        .collect::<Vec<_>>()
                };
                return_serialized!(&nodes
                    .into_iter()
                    .filter_map(|ni| {
                        let n = &ds.ingredients[ni];
                        if n.is_internal() {
                            Some((ni, n.name(), n.description()))
                        } else if n.is_base() {
                            Some((ni, n.name(), "Base table".to_owned()))
                        } else if n.is_reader() {
                            Some((ni, n.name(), "Leaf view".to_owned()))
                        } else {
                            None
                        }
                    })
                    .collect::<Vec<_>>())
            }
            (&Method::POST, "/table_builder") => {
                // NOTE(eta): there is DELIBERATELY no `?` after the `table_builder` call,
                // because the receiving end expects a `ReadySetResult` to be serialized.
                let body = bincode::deserialize(&body)?;
                let ds = self.dataflow_state_handle.read().await;
                let ret = ds.table_builder(&body);
                return_serialized!(ret);
            }
            (&Method::POST, "/table_builder_by_index") => {
                // NOTE(eta): there is DELIBERATELY no `?` after the `table_builder` call,
                // because the receiving end expects a `ReadySetResult` to be serialized.
                let body = bincode::deserialize(&body)?;
                let ds = self.dataflow_state_handle.read().await;
                let ret = ds.table_builder_by_index(body);
                return_serialized!(ret);
            }
            (&Method::POST, "/view_builder") => {
                // NOTE(eta): same as above applies
                require_leader_ready()?;
                let body = bincode::deserialize(&body)?;
                let ds = self.dataflow_state_handle.read().await;
                let ret = ds.view_builder(body);
                return_serialized!(ret);
            }
            (&Method::POST, "/get_info") => {
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.get_info()?)
            }
            (&Method::POST, "/min_persisted_replication_offset") => {
                let catalog: Option<SqlIdentifier> = bincode::deserialize(&body)?;
                let res = {
                    let ds = self.dataflow_state_handle.read().await;
                    ds.min_persisted_replication_offset(catalog.as_ref()).await
                }?;
                return_serialized!(res);
            }
            (&Method::POST, "/replication_server") => {
                let server = self
                    .replication_channels
                    .get(&None)
                    .and_then(ReplicationChannel::active_cdc_server);
                return_serialized!(server);
            }
            (&Method::POST, "/replication_catalogs") => {
                return_serialized!(&self.replicator_config.replication_catalogs);
            }
            (&Method::POST, "/replication_lag_status") => {
                let mut statuses = Vec::new();
                for (catalog, channel) in &self.replication_channels {
                    let status = channel
                        .lag_status
                        .read()
                        .map_err(|e| {
                            ReadySetError::Internal(format!(
                                "Failed to read replication lag status: {e}"
                            ))
                        })?
                        .clone();
                    if let Some(status) = status {
                        statuses.push((catalog.clone(), status));
                    }
                }
                return_serialized!(statuses);
            }
            (&Method::POST, "/replication_offsets") => {
                // During recovery, domains are not yet placed so we can't query replication
                // offsets. Return a retryable error instead of a confusing NoSuchReplica error.
                if self.running_recovery.is_some() {
                    return Err(ReadySetError::ControllerRecovering);
                }
                let catalog: Option<SqlIdentifier> = bincode::deserialize(&body)?;
                let res = {
                    let ds = self.dataflow_state_handle.read().await;
                    ds.replication_offsets(catalog.as_ref()).await
                }?;
                return_serialized!(res);
            }
            (&Method::POST, "/snapshotting_tables") => {
                let res = {
                    let ds = self.dataflow_state_handle.read().await;
                    ds.snapshotting_tables().await
                }?;
                return_serialized!(res);
            }
            (&Method::POST, "/all_tables_compacted") => {
                let res = {
                    let ds = self.dataflow_state_handle.read().await;
                    ds.all_tables_compacted().await
                }?;
                return_serialized!(res);
            }
            (&Method::POST, "/node_sizes") => {
                let res = {
                    let ds = self.dataflow_state_handle.read().await;
                    ds.node_sizes().await
                }?;
                return_serialized!(res);
            }
            (&Method::POST, "/leader_ready") => {
                return_serialized!(leader_ready);
            }
            (&Method::POST, "/status") => {
                let ds = self.dataflow_state_handle.read().await;
                let mut channels = Vec::new();
                // Report each replicated catalog, whether or not its channel is running.
                for catalog in self.replicated_catalogs() {
                    channels.push(self.replication_channel_status(&ds, catalog).await?);
                }

                // Use whether the leader is ready or not as a proxy for if we have
                // completed snapshotting.
                let current_status = if leader_ready {
                    if maintenance_mode {
                        CurrentStatus::MaintenanceMode
                    } else {
                        CurrentStatus::Online
                    }
                } else {
                    CurrentStatus::SnapshotInProgress
                };
                return_serialized!(ReadySetControllerStatus::new(current_status, channels));
            }
            (&Method::POST, "/dry_run") => {
                let body: ExtendRecipeSpec = bincode::deserialize(&body)?;
                if body.require_leader_ready {
                    require_leader_ready()?;
                }
                let mut state_copy: DfState = {
                    let reader = self.dataflow_state_handle.read().await;
                    reader.clone()
                };
                state_copy.extend_recipe(body, true, None).await?;
                return_serialized!(ExtendRecipeResult::Done);
            }
            (&Method::GET | &Method::POST, "/adapter_rewrite_params") => {
                let ds = self.dataflow_state_handle.read().await;
                let supports = ds.recipe.adapter_rewrite_params();
                return_serialized!(supports)
            }
            (&Method::GET | &Method::POST, "/schema_catalog") => {
                require_leader_ready()?;
                let ds = self.dataflow_state_handle.read().await;
                let schema = ds.recipe.schema_catalog(ds.schema_generation());
                return_serialized!(schema)
            }
            (&Method::GET | &Method::POST, "/replay_paths") => {
                let ds = self.dataflow_state_handle.read().await;
                let replay_paths = ds.replay_paths().await?;

                // Flatten replay paths into ReplayPathInfo structs
                let mut result: Vec<ReplayPathInfo> = Vec::new();
                for (domain_idx, paths) in replay_paths {
                    if let Some(paths_map) = paths {
                        for (tag, path) in paths_map {
                            result.push(
                                dataflow::ReplayPathWithContext {
                                    domain_idx,
                                    tag,
                                    path,
                                }
                                .into(),
                            );
                        }
                    }
                }

                // Sort by domain, then tag
                result.sort_by_key(|info| (info.domain, info.tag));

                return_serialized!(result)
            }
            (&Method::POST, "/evict_single") => {
                let body = if body.is_empty() || body.as_ref() == [0] {
                    None
                } else {
                    bincode::deserialize(&body)?
                };
                let ds = self.dataflow_state_handle.read().await;
                let key = ds.evict_single(body).await?;
                return_serialized!(key);
            }
            (&Method::POST, "/evict_key") => {
                let (node, key) = bincode::deserialize(&body)?;
                let ds = self.dataflow_state_handle.read().await;
                return_serialized!(ds.evict_key(node, key).await?);
            }
            (&Method::POST, "/flush_partial") => {
                let ret = {
                    let mut writer = self.dataflow_state_handle.write().await;
                    let r = writer.as_mut().flush_partial().await?;
                    self.dataflow_state_handle.commit(writer, authority).await?;
                    r
                };
                return_serialized!(ret);
            }
            (&Method::POST, "/extend_recipe") => {
                let body: ExtendRecipeSpec = bincode::deserialize(&body)?;
                if body.require_leader_ready {
                    require_leader_ready()?;
                }
                self.log_incoming_create_cache_stmts(&body.changes);
                let concurrently = body.concurrently;
                let ret = {
                    // Start the migration running in the background
                    let dataflow_state_handle = Arc::clone(&self.dataflow_state_handle);
                    let authority = Arc::clone(authority);
                    let table_status_tx = self.table_status_tx.clone();
                    let mut migration = tokio::spawn(async move {
                        let mut writer = dataflow_state_handle.write().await;
                        let mut table_statuses = HashMap::new();
                        writer
                            .as_mut()
                            .extend_recipe(body, false, Some(&mut table_statuses))
                            .await?;
                        dataflow_state_handle.commit(writer, &authority).await?;
                        // We've committed.  Send the collected table statuses to the controller.
                        for (table, status) in table_statuses {
                            if let Err(err) = table_status_tx.send((table.clone(), status.clone()))
                            {
                                error!(
                                    error = %err,
                                    table = %table.display_unquoted(),
                                    "Failed to notify controller of {status} status",
                                );
                            }
                        }
                        Ok(())
                    })
                    .fuse();

                    // If a non-blocking migration is requested, return immediately. We do not want
                    // to handle this case inside the select!, with a timeout of 0, in the (very
                    // unlikely) event that the migration task yields first.
                    if concurrently {
                        let mut running_migrations = self.running_migrations.lock().await;
                        let migration_id = running_migrations.insert(migration);
                        Ok(ExtendRecipeResult::Pending(migration_id.data().as_ffi()))
                    } else {
                        // Either the migration completes synchronously (under
                        // EXTEND_RECIPE_MAX_SYNC_TIME), or we place it in `self.running_migrations`
                        // and return a `Pending` result.
                        select! {
                            res = &mut migration => {
                                res.map_err(|e| internal_err!("{e}"))?.map(|_| ExtendRecipeResult::Done)
                            }
                            _ = sleep(EXTEND_RECIPE_MAX_SYNC_TIME) => {
                                let mut running_migrations = self.running_migrations.lock().await;
                                let migration_id = running_migrations.insert(migration);
                                Ok(ExtendRecipeResult::Pending(migration_id.data().as_ffi()))
                            }
                        }
                    }
                }?;
                return_serialized!(ret);
            }
            (&Method::POST, "/migration_status") => {
                let migration_id: u64 = bincode::deserialize(&body)?;
                let migration_key = DefaultKey::from(KeyData::from_ffi(migration_id));
                let ret = {
                    let mut running_migrations = self.running_migrations.lock().await;
                    let mut migration: &mut RunningMigration = running_migrations
                        .get_mut(migration_key)
                        .ok_or_else(|| ReadySetError::UnknownMigration(migration_id))?;

                    match (&mut migration).now_or_never() {
                        None => MigrationStatus::Pending,
                        Some(res) => {
                            // Migration is done, remove it from the map
                            // Note that this means that only one thread can poll on the status of a
                            // particular migration!
                            running_migrations.remove(migration_key);
                            match res.map_err(|e| internal_err!("{e}"))? {
                                Ok(_) => MigrationStatus::Done,
                                Err(e) => MigrationStatus::Failed(e),
                            }
                        }
                    }
                };
                return_serialized!(ret)
            }
            (&Method::POST, "/remove_query") => {
                require_leader_ready()?;
                let query_name: Relation = bincode::deserialize(&body)?;
                info!("removing cache {}", &query_name.display_unquoted());
                let mut writer = self.dataflow_state_handle.write().await;
                let result = writer.as_mut().remove_query(&query_name).await?;
                self.dataflow_state_handle.commit(writer, authority).await?;
                return_serialized!(result);
            }
            (&Method::POST, "/remove_all_queries") => {
                info!("removing all caches");
                require_leader_ready()?;
                let mut writer = self.dataflow_state_handle.write().await;
                writer.as_mut().remove_all_queries().await?;
                self.dataflow_state_handle.commit(writer, authority).await?;
                return_serialized!(ReadySetResult::Ok(()));
            }
            (&Method::POST, "/set_schema_replication_offset") => {
                let (catalog, offset): (Option<SqlIdentifier>, Option<ReplicationOffset>) =
                    bincode::deserialize(&body)?;
                let mut writer = self.dataflow_state_handle.write().await;
                writer
                    .as_mut()
                    .set_schema_replication_offset(catalog, offset);
                self.dataflow_state_handle.commit(writer, authority).await?;
                return_serialized!(ReadySetResult::Ok(()));
            }
            (&Method::POST, "/remove_node") => {
                require_leader_ready()?;
                let body = bincode::deserialize(&body)?;
                let mut writer = self.dataflow_state_handle.write().await;
                writer.as_mut().remove_nodes(vec![body].as_slice()).await?;
                self.dataflow_state_handle.commit(writer, authority).await?;
                return_serialized!(());
            }
            _ => Err(ReadySetError::UnknownEndpoint),
        }
    }

    pub(super) async fn handle_register_from_authority(
        &mut self,
        workers: Vec<WorkerDescriptor>,
    ) -> ReadySetResult<()> {
        let mut writer = self.dataflow_state_handle.write().await;
        let ds = writer.as_mut();

        for desc in workers {
            let WorkerDescriptor {
                worker_uri,
                reader_addr,
                ..
            } = desc;

            info!(%worker_uri, %reader_addr, "received registration payload from worker");

            if ds.workers.contains_key(&worker_uri) {
                return Err(internal_err!("worker {worker_uri} already registered"));
            }

            let ws = Worker::new(worker_uri.clone(), self.worker_tx.clone());

            // Clean up any potential stale domains that may have been running on that worker
            if let Err(e) = ws.clear_domains().await {
                error!(
                    %worker_uri,
                    %e,
                    "Worker could not be reached to clear its domain.",
                );
            }

            ds.workers.insert(worker_uri.clone(), ws);
            ds.read_addrs.insert(worker_uri, reader_addr);

            info!("registered worker; now have {}", ds.workers.len());
        }

        let dmp = if !ds.workers.is_empty() && !ds.all_domains_placed() {
            let domain_nodes = ds.unplaced_domain_nodes();
            debug!(
                num_unplaced_domains = domain_nodes.len(),
                "Attempting to place unplaced domains"
            );
            let dmp = ds.plan_recovery(&domain_nodes).await?;

            if dmp.failed_placement().is_empty() {
                info!("Finished planning recovery with all domains placed");
            } else {
                info!(
                    num_unplaced_domains = dmp.failed_placement().len(),
                    "Finished planning recovery with some domains unplaced"
                );
            }
            Some(dmp)
        } else {
            None
        };

        self.dataflow_state_handle
            .commit(writer, &self.authority)
            .await?;

        if let Some(dmp) = dmp {
            let dataflow_state_handle = Arc::clone(&self.dataflow_state_handle);
            let authority = Arc::clone(&self.authority);
            let (tx, rx) = watch::channel(Ok(()));
            let apply_handle = tokio::spawn(async move {
                debug!("Waiting for dataflow state write handle to apply dmp");
                let mut writer = dataflow_state_handle.write().await;
                if let Err(error) = dmp.apply(writer.as_mut()).await {
                    error!(%error, "Error applying domain migration plan");
                    Err(error)
                } else {
                    dataflow_state_handle.commit(writer, &authority).await?;
                    Ok(())
                }
            });
            tokio::spawn(abort_on_panic(async move {
                let res = apply_handle
                    .await
                    .map_err(|e| internal_err!("Error during recovery: {e}"))
                    .and_then(std::convert::identity);
                debug!(?res, "Recovery finished");
                let _ = tx.send_replace(res);
            }));
            self.running_recovery = Some(rx);
        }

        Ok(())
    }

    pub(super) async fn handle_failed_workers(
        &mut self,
        failed: Vec<WorkerIdentifier>,
    ) -> ReadySetResult<()> {
        let mut writer = self.dataflow_state_handle.write().await;
        let ds = writer.as_mut();

        // Remove references to the worker from any internal state, collecting downstream domains to
        // kill
        let mut downstream_domains = HashSet::new();
        for wi in failed {
            warn!(worker = %wi, "handling failure of worker");
            for di in ds.remove_worker(&wi) {
                downstream_domains.extend(ds.downstream_domains(di)?);
            }
        }

        if !downstream_domains.is_empty() {
            info!(
                num_downstream_domains = downstream_domains.len(),
                "Killing domains downstream of failed worker"
            );
            ds.kill_domains(downstream_domains).await?;
        }

        if !ds.all_domains_placed()
            && !self
                .background_recovery_running
                .swap(true, Ordering::AcqRel)
        {
            // It might be the case that the following events occur, in the following order:
            //
            // 1. A worker dies
            // 2. A new worker shows up to replace it
            // 3. We are notified by the authority about the worker's death
            //
            // But it also might be the case that events occur in the following order:
            //
            // 1. A worker dies
            // 2. We are notified by the authority about the worker's death
            // 3. A new worker shows up to replace it
            //
            // We want to make sure that the domains running on the worker get re-scheduled in the
            // first case, but don't want to schedule all domains onto the same worker in the second
            // case. So as a compromise, we always run recovery when workers re-register
            // (`handle_register_from_authority`), but in the case that a worker *dies*, we wait (a
            // configurable) 20 seconds before re-running recovery (and then keep re-running
            // recovery as long as domains are unplaced).

            info!(
                sleeping_for_seconds = self.background_recovery_interval.as_secs(),
                "Handled worker failure that resulted in some unplaced domains, scheduling recovery"
            );
            let dataflow_state_handle = Arc::clone(&self.dataflow_state_handle);
            let authority = Arc::clone(&self.authority);
            let background_recovery_running = Arc::clone(&self.background_recovery_running);
            let background_recovery_interval = self.background_recovery_interval;
            self.spawn_background_task(async move {
                loop {
                    sleep(background_recovery_interval).await;
                    let mut writer = dataflow_state_handle.write().await;
                    let ds = writer.as_mut();
                    let domain_nodes = ds.unplaced_domain_nodes();
                    if domain_nodes.is_empty() {
                        // All replicas placed! Stop trying to recover
                        break;
                    }

                    info!(
                        slept_for_seconds = background_recovery_interval.as_secs(),
                        "Running automatic recovery after sleeping",
                    );
                    ds.plan_recovery(&domain_nodes).await?.apply(ds).await?;

                    dataflow_state_handle.commit(writer, &authority).await?;
                }

                background_recovery_running.store(false, Ordering::Release);
                Ok(())
            })
            .await;
        }

        self.dataflow_state_handle
            .commit(writer, &self.authority)
            .await
    }

    pub(super) async fn handle_failed_domain(&self, addr: DomainIndex) -> ReadySetResult<()> {
        let dataflow_state_handle = Arc::clone(&self.dataflow_state_handle);
        let authority = Arc::clone(&self.authority);
        self.spawn_background_task(async move {
            warn!(domain = %addr, "Handling failure of domain");
            let mut writer = dataflow_state_handle.write().await;
            let ds = writer.as_mut();

            // 1. Remove the domain from our internal state
            let Some(dh) = ds.domains.get_mut(&addr) else {
                warn!(domain = %addr, "Notified about failure of unknown domain");
                return Ok(());
            };
            dh.clear_assignment();

            // 2. Recover it and the domains downstream of it. Recovery holds the lock from the
            // failure through the first attempt, so a migration can't change the graph under a
            // plan or see the domains unplaced. A failed attempt commits the domains as unplaced
            // and releases the lock before the next one.
            let mut domains_to_recover = HashSet::from([addr]);
            let mut attempt = 1;
            loop {
                set_failpoint!(failpoints::DOMAIN_RECOVERY_PLAN);
                let ds = writer.as_mut();
                // Skip domains that were placed or removed since they failed.
                domains_to_recover.retain(|d| {
                    ds.domains.get(d).is_some_and(|dh| !dh.is_placed())
                        && ds.domain_nodes.contains_key(d)
                });

                // Kill the domains downstream, so they are rebuilt and connected with the ones
                // they read from. A migration between attempts can place new ones.
                let mut downstream = HashSet::new();
                for &domain in &domains_to_recover {
                    downstream.extend(ds.downstream_domains(domain)?);
                }
                downstream.retain(|d| ds.domains.get(d).is_some_and(|dh| dh.is_placed()));
                if !downstream.is_empty() {
                    info!(
                        num_downstream_domains = downstream.len(),
                        "Killing domains downstream of failed domain"
                    );
                    domains_to_recover.extend(&downstream);
                    ds.kill_domains(downstream).await?;
                }

                info!(?domains_to_recover, "Recovering domains");
                let unplaced = writer.as_ref().clone();
                let result = if domains_to_recover.is_empty() {
                    Ok(())
                } else {
                    recover_domains(writer.as_mut(), &domains_to_recover).await
                };

                match result {
                    Ok(()) => return dataflow_state_handle.commit(writer, &authority).await,
                    Err(error) if attempt == MAX_DOMAIN_RECOVERY_ATTEMPTS => {
                        error!(%error, attempts = attempt, "Domain recovery exhausted retries");
                        return Err(ReadySetError::Context {
                            context: format!("domain recovery failed after {attempt} attempts"),
                            error: Box::new(error),
                        });
                    }
                    Err(error) => {
                        antithesis_sdk::assert_reachable!(
                            "domain recovery retried after a failed attempt"
                        );
                        warn!(%error, attempt, "Domain recovery failed, retrying");
                    }
                }

                *writer.as_mut() = unplaced;
                dataflow_state_handle.commit(writer, &authority).await?;
                let delay = DOMAIN_RECOVERY_RETRY_DELAY * 2u32.pow(attempt - 1);
                sleep(delay.min(DOMAIN_RECOVERY_MAX_RETRY_DELAY)).await;
                writer = dataflow_state_handle.write().await;
                attempt += 1;
            }
        })
        .await;
        Ok(())
    }

    /// Spawn a background task which notifies the controller if it fails or panics
    async fn spawn_background_task<F>(&self, fut: F)
    where
        F: Future<Output = ReadySetResult<()>> + Send + 'static,
    {
        let task = tokio::spawn(fut);

        let failed_tx = self.background_task_failed.clone();
        tokio::spawn(async move {
            let send_res = match task.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => failed_tx.send(e).await,
                Err(e) => failed_tx.send(internal_err!("{e}")).await,
            };

            if let Err(mpsc::error::SendError(error)) = send_res {
                error!(
                    %error,
                    "Controller background task failed, but could not notify controller of error"
                );
            }
        });
    }

    /// Construct a new `Leader`
    pub(super) fn new(
        state: ControllerState,
        controller_uri: Url,
        authority: Arc<Authority>,
        background_task_failed: mpsc::Sender<ReadySetError>,
        replicator_statement_logging: bool,
        replicator_config: UpstreamConfig,
        worker_tx: mpsc::Sender<crate::worker::WorkerRequest>,
        background_recovery_interval: Duration,
        parsing_preset: ParsingPreset,
        controller_tx: UnboundedSender<ControllerMessage>,
        table_statuses: TableStatusState,
        table_status_tx: UnboundedSender<(Relation, TableStatus)>,
        events_handle: EventsHandle,
        write_watermark: WriteWatermark,
    ) -> Self {
        let dataflow_state_handle = Arc::new(DfStateHandle::new(
            state.dataflow_state,
            Some(events_handle),
        ));
        let max_parallel_snapshot_tables = replicator_config.max_parallel_snapshot_tables().max(1);

        Leader {
            dataflow_state_handle,
            controller_uri,
            replicator_statement_logging,
            replicator_config,
            authority,
            worker_tx,
            background_recovery_interval,
            background_recovery_running: Arc::new(AtomicBool::new(false)),
            parsing_preset,
            running_migrations: Default::default(),
            background_task_failed,
            running_recovery: None,
            controller_tx,
            table_statuses,
            table_status_tx,
            replication_channels: BTreeMap::new(),
            cdc_server_list: Arc::new(RwLock::new(None)),
            snapshot_permits: Arc::new(Semaphore::new(max_parallel_snapshot_tables)),
            write_watermark,
        }
    }
}

/// Plan and apply the recovery of `domains`. If a request fails, stop the domains the plan placed,
/// so that the caller can retry from the state before the plan.
async fn recover_domains(ds: &mut DfState, domains: &HashSet<DomainIndex>) -> ReadySetResult<()> {
    let domain_nodes: HashMap<_, HashSet<_>> = domains
        .iter()
        .filter_map(|d| {
            ds.domain_nodes
                .get(d)
                .map(|nm| (*d, nm.values().copied().collect()))
        })
        .collect();
    let dmp = ds.plan_recovery(&domain_nodes).await?;
    if dmp.failed_placement().is_empty() {
        info!("Finished planning recovery with all domains placed");
    } else {
        info!(
            num_unplaced_domains = dmp.failed_placement().len(),
            "Finished planning recovery with some domains unplaced"
        );
    }

    let placed_before = placed_domains(ds);
    let Err(error) = dmp.apply(ds).await else {
        return Ok(());
    };

    warn!(%error, "Recovery plan failed, stopping the domains it placed");
    let placed = placed_domains(ds);
    for &domain in placed.difference(&placed_before) {
        if let Err(kill_error) = ds.kill_domains([domain]).await {
            warn!(%kill_error, %domain, "Could not stop a domain placed by a failed recovery plan");
        }
    }
    Err(error)
}

fn placed_domains(ds: &DfState) -> HashSet<DomainIndex> {
    ds.domains
        .iter()
        .filter(|(_, dh)| dh.is_placed())
        .map(|(di, _)| *di)
        .collect()
}

/// Count a failed attempt against `server`. When that moves replication to the next server, log
/// and count the failover and return `true`.
fn record_cdc_failure(
    selector: &mut CdcServerSelector,
    servers: &UpstreamServers,
    server: &UpstreamServer,
    error: &dyn std::fmt::Display,
) -> bool {
    let Some(next) = selector.record_failure(servers) else {
        return false;
    };
    warn!(
        from = %server.display(),
        to = %next.display(),
        %error,
        "CDC server failed; failing replication over"
    );
    counter!(
        UPSTREAM_FAILOVER_TOTAL,
        "from" => server.display().to_string(),
        "to" => next.display().to_string()
    )
    .increment(1);
    true
}
