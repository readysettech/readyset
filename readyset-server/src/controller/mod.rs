use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{Debug, Formatter};
use std::future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{format_err, Context};
use bytes::Bytes;
use database_utils::tls::ServerCertVerification;
use database_utils::{validate_servers, UpstreamConfig, UpstreamServer};
use dataflow::node::{self, Column};
use dataflow::prelude::ChannelCoordinator;
use dataflow::{DomainBuilder, DomainRequest};
use futures::future::{join_all, Either};
use http::{Method, StatusCode};
use metrics::{counter, gauge, histogram};
use readyset_client::consensus::{
    Authority, AuthorityControl, AuthorityWorkerHeartbeatResponse, CacheDDLRequest,
    GetLeaderResult, PersistedUpstreamServers, SchemaCatalogEntry, UpstreamServerStore,
    WorkerDescriptor, WorkerId,
};
use readyset_client::internal::{DomainIndex, LocalNodeIndex};
use readyset_client::recipe::changelist::Change;
use readyset_client::recipe::ChangeList;
use readyset_client::{ControllerConnectionPool, ControllerDescriptor, TableStatus};
use readyset_data::Dialect;
use readyset_errors::{internal, internal_err, ReadySetError, ReadySetResult};
use readyset_sql::ast::{Relation, SqlIdentifier};
use readyset_sql_parsing::ParsingPreset;
use readyset_sql_passes::SetCatalog;
use readyset_telemetry_reporter::TelemetrySender;
use readyset_util::redacted::RedactedString;
use readyset_util::retry_with_exponential_backoff;
use readyset_util::select;
use readyset_util::shutdown::ShutdownReceiver;
use replication_offset::{ReplicationOffset, WritePosition};
use replicators::write_watermark::WriteWatermark;
use replicators::{
    cleanup_catalog, verify_replication_catalogs, verify_replication_limits,
    verify_replication_slot, ControllerMessage,
};
use table_status::TableStatusState;
use tokio::sync::mpsc::{self, Receiver, Sender, UnboundedReceiver, UnboundedSender};
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use tracing::{debug, error, info, info_span, warn};
use tracing_futures::Instrument;
use url::Url;
use vec1::Vec1;

use crate::controller::events::EventsHandle;
use crate::controller::inner::Leader;
use crate::controller::migrate::Migration;
use crate::controller::sql::Recipe;
use crate::controller::state::DfState;
use crate::materialization::Materializations;
use crate::worker::WorkerRequest;
use crate::Config;

mod cdc_selector;
mod domain_handle;
pub(crate) mod events;
mod inner;
mod keys;
pub(crate) mod migrate;
mod mir_to_flow;
pub(crate) mod schema;
pub(crate) mod sql;
mod state;
pub(crate) mod table_status;

/// Time between leader state change checks without thread parking.
const LEADER_STATE_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// Timeout for HTTP requests made to the controller.
const CONTROLLER_REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

/// Maximum time to wait for the replicator task to stop gracefully before aborting it.
const REPLICATOR_STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// Timeout for failover command responses from the controller event loop.
const FAILOVER_RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);

/// The full (metadata) state of a running ReadySet cluster: the user-provided configuration
/// plus the dataflow engine state. Held only in memory; rebuilt from individual Authority
/// keys at leader election.
#[derive(Clone)]
pub(crate) struct ControllerState {
    /// The user-provided configuration for the cluster
    pub(crate) config: Config,
    /// The full state of the dataflow engine
    pub(crate) dataflow_state: DfState,
}

// We implement [`Debug`] manually so that we can skip the [`DfState`] field.
// In the future, we might want to implement [`Debug`] for [`DfState`] as well and just derive
// it from [`Debug`] for [`ControllerState`].
impl Debug for ControllerState {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControllerState")
            .field("config", &self.config)
            .field(
                "schema_replication_offset",
                &self.dataflow_state.schema_replication_offset(None),
            )
            .finish()
    }
}

impl ControllerState {
    /// Initialize a new, empty [`ControllerState`] with the given configuration, and with the given
    /// value for the `permissive_writes` setting
    fn new(config: Config, permissive_writes: bool, dialect: Option<Dialect>) -> Self {
        let mut g = petgraph::Graph::new();
        // Create the root node in the graph.
        let source = g.add_node(node::Node::new::<_, _, Vec<Column>, _>(
            "source",
            Vec::new(),
            node::special::Source,
        ));

        let mut materializations = Materializations::new();
        materializations.set_config(config.materialization_config.clone());

        // The `Arc<ChannelCoordinator>` here is a placeholder; the shared coord owned by
        // `Controller` is injected into `state.dataflow_state.channel_coordinator` inside
        // `handle_authority_update` before the state is handed to `Leader::new`. Constructing
        // a fresh one is harmless because nothing reads through this field until then.
        let channel_coordinator = Arc::new(ChannelCoordinator::new());

        let dialect = dialect.unwrap_or_else(|| {
            readyset_sql::Dialect::from(
                config
                    .replicator_config
                    .preferred_cdc_url()
                    .expect("Failed to get CDC database URL; provide URL or explicit dialect")
                    .database_type(),
            )
            .into()
        });

        let recipe = Recipe::with_config(
            dialect,
            crate::sql::Config {
                reuse_type: config.reuse,
                ..Default::default()
            },
            config.mir_config.clone(),
            permissive_writes,
        );

        let dataflow_state = DfState::new(
            g,
            source,
            0,
            config.domain_config.clone(),
            config.persistence.clone(),
            materializations,
            recipe,
            Default::default(),
            channel_coordinator,
        );

        Self {
            config,
            dataflow_state,
        }
    }
}

#[derive(Clone)]
pub struct Worker {
    healthy: bool,
    uri: Url,
    /// Channel into the in-process `crate::worker::Worker` task. Each variant of
    /// [`WorkerRequest`] carries its own typed `oneshot` for the response.
    worker_tx: Sender<WorkerRequest>,
}

impl Worker {
    pub fn new(instance_uri: Url, worker_tx: Sender<WorkerRequest>) -> Self {
        Worker {
            healthy: true,
            uri: instance_uri,
            worker_tx,
        }
    }

    async fn send(&self, req: WorkerRequest) -> ReadySetResult<()> {
        self.worker_tx
            .send(req)
            .await
            .map_err(|_| internal_err!("worker request channel closed"))
    }

    pub async fn run_domain(&self, builder: DomainBuilder) -> ReadySetResult<()> {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        self.send(WorkerRequest::RunDomain { builder, done_tx })
            .await?;
        done_rx
            .await
            .map_err(|_| internal_err!("worker dropped RunDomain done_tx"))?
    }

    pub async fn clear_domains(&self) -> ReadySetResult<()> {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        self.send(WorkerRequest::ClearDomains { done_tx }).await?;
        done_rx
            .await
            .map_err(|_| internal_err!("worker dropped ClearDomains done_tx"))?
    }

    pub async fn kill_domains(&self, domains: Vec1<DomainIndex>) -> ReadySetResult<()> {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        self.send(WorkerRequest::KillDomains { domains, done_tx })
            .await?;
        done_rx
            .await
            .map_err(|_| internal_err!("worker dropped KillDomains done_tx"))?
    }

    pub async fn domain_request(
        &self,
        domain_index: DomainIndex,
        request: Box<DomainRequest>,
    ) -> ReadySetResult<Vec<u8>> {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        self.send(WorkerRequest::DomainRequest {
            domain_index,
            request,
            done_tx,
        })
        .await?;
        done_rx
            .await
            .map_err(|_| internal_err!("worker dropped DomainRequest done_tx"))?
    }

    pub async fn set_memory_limit(
        &self,
        period: Option<Duration>,
        limit: Option<usize>,
    ) -> ReadySetResult<()> {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        self.send(WorkerRequest::SetMemoryLimit {
            period,
            limit,
            done_tx,
        })
        .await?;
        done_rx
            .await
            .map_err(|_| internal_err!("worker dropped SetMemoryLimit done_tx"))?
    }

    pub async fn write_barrier(
        &self,
        nodes: Vec<(DomainIndex, LocalNodeIndex)>,
    ) -> ReadySetResult<()> {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        self.send(WorkerRequest::WriteBarrier { nodes, done_tx })
            .await?;
        done_rx
            .await
            .map_err(|_| internal_err!("worker dropped WriteBarrier done_tx"))?
    }
}

/// Type alias for "a worker's URI" (as reported in a `RegisterPayload`).
type WorkerIdentifier = Url;

/// Channel for replicator → controller notifications (snapshot progress, errors, etc.).
pub struct ControllerChannel {
    sender: UnboundedSender<ControllerMessage>,
    receiver: UnboundedReceiver<ControllerMessage>,
}

impl ControllerChannel {
    fn new() -> Self {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        Self { sender, receiver }
    }

    fn sender(&self) -> UnboundedSender<ControllerMessage> {
        self.sender.clone()
    }
}

/// Admin command sent from the HTTP handler to the controller event loop.
///
/// Unlike [`ControllerMessage`] (replicator notifications), these are request/response
/// commands that carry a oneshot channel for the caller to await the result.
#[derive(Debug)]
pub(crate) enum AdminCommand {
    StopReplication {
        channel: Option<String>,
        response: tokio::sync::oneshot::Sender<ReadySetResult<()>>,
    },
    StartReplication {
        channel: Option<String>,
        response: tokio::sync::oneshot::Sender<ReadySetResult<()>>,
    },
    SetReplicationPosition {
        position: String,
        channel: Option<String>,
        response: tokio::sync::oneshot::Sender<ReadySetResult<()>>,
    },
    ChangeCdcUrl {
        url: String,
        response: tokio::sync::oneshot::Sender<ReadySetResult<()>>,
    },
    ReloadUpstreamServers(tokio::sync::oneshot::Sender<ReadySetResult<()>>),
    AddReplicationCatalogs {
        catalogs: Vec<String>,
        response: tokio::sync::oneshot::Sender<ReadySetResult<()>>,
    },
    DropReplicationCatalogs {
        catalogs: Vec<String>,
        response: tokio::sync::oneshot::Sender<ReadySetResult<()>>,
    },
}

/// Channel for adapter/HTTP → controller commands (failover, admin operations).
pub(crate) struct AdapterControllerChannel {
    sender: UnboundedSender<AdminCommand>,
    receiver: UnboundedReceiver<AdminCommand>,
}

impl AdapterControllerChannel {
    fn new() -> Self {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        Self { sender, receiver }
    }

    fn sender(&self) -> UnboundedSender<AdminCommand> {
        self.sender.clone()
    }
}

/// Information that we as the new leader need to act upon
#[derive(Debug)]
pub(crate) struct LeaderElectionResults {
    /// The controller state that we are starting with as the new leader
    controller_state: ControllerState,
    /// If we were unable to deserialize the caches from the previous controller state, we need to
    /// remake the caches for it, which will be contained in this Vec.
    cache_ddl: Option<Vec<CacheDDLRequest>>,
    /// The catalogs replicated in addition to the URL's catalog.
    replication_catalogs: Vec<String>,
}

/// An update on the leader election and failure detection.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum AuthorityUpdate {
    /// The current leader has changed. The King is dead; long live the King!
    LeaderChange(ControllerDescriptor),
    /// We are now the new leader.
    WonLeaderElection(LeaderElectionResults),
    /// New worker detected
    NewWorkers(Vec<WorkerDescriptor>),
    /// Worker failed.
    FailedWorkers(Vec<WorkerDescriptor>),
    /// An error occurred in the authority thread, which won't be restarted.
    AuthorityError(anyhow::Error),
}

/// An HTTP request made to a controller.
pub struct ControllerRequest {
    /// The HTTP method used.
    pub method: Method,
    /// The path of the request.
    pub path: String,
    /// The request's query string.
    pub query: Option<String>,
    /// The request body.
    pub body: Bytes,
    /// Sender to send the response down.
    pub reply_tx: tokio::sync::oneshot::Sender<Result<Result<Vec<u8>, Vec<u8>>, StatusCode>>,
}

/// A request made from a `Handle` to a controller.
pub enum HandleRequest {
    /// Inquires whether the controller is ready to accept requests (but see below for caveats).
    ///
    /// This is primarily used in tests; in this context, "ready" means "controller is the leader,
    /// with at least 1 worker attached". The result gets sent down the provided sender.
    #[allow(dead_code)]
    QueryReadiness(tokio::sync::oneshot::Sender<bool>),
    /// Performs a manual migration.
    PerformMigration {
        /// The migration function to perform.
        func: Box<
            dyn FnOnce(&mut crate::controller::migrate::Migration<'_>) -> ReadySetResult<()>
                + Send
                + 'static,
        >,
        /// The SQL dialect to use for all migrated queries and types
        dialect: Dialect,
        /// The result of the migration gets sent down here.
        done_tx: tokio::sync::oneshot::Sender<ReadySetResult<()>>,
    },
    /// Set a failpoint
    #[cfg(feature = "failure_injection")]
    Failpoint {
        name: String,
        action: String,
        done_tx: tokio::sync::oneshot::Sender<()>,
    },
}

/// A structure to hold and manage access to the [`Leader`].
/// The main purpose of this structure is to implement the interior mutability pattern,
/// allowing for multiple threads to have an [`Arc`] reference to it, and to read/write/replace
/// the inner [`Leader`] without having to worry about synchronization.
struct LeaderHandle {
    leader: RwLock<Option<Leader>>,
}

impl LeaderHandle {
    /// Creates a new, empty [`LeaderHandle`].
    fn new() -> Self {
        LeaderHandle {
            leader: RwLock::new(None),
        }
    }

    /// Replaces the current [`Leader`] with a new one.
    /// This method will block if there's a thread currently waiting to acquire or holding
    /// the [`Leader`] write lock.
    async fn replace(&self, leader: Leader) {
        let mut guard = self.leader.write().await;
        *guard = Some(leader);
    }

    /// Acquires a read lock on the [`Leader`].
    /// This method will block if there's a thread currently waiting to acquire or holding
    /// the [`Leader`] write lock.
    async fn read(&self) -> RwLockReadGuard<'_, Option<Leader>> {
        self.leader.read().await
    }

    /// Acquires a write lock on the [`Leader`].
    /// This method will block if there's a thread currently waiting to acquire or holding
    /// the [`Leader`] write lock.
    async fn write(&self) -> RwLockWriteGuard<'_, Option<Leader>> {
        self.leader.write().await
    }
}

/// A wrapper for the control plane of the server instance that handles: leader election,
/// control rpcs, and requests originated from this server's instance's `Handle`.
pub struct Controller {
    /// If we are the leader, the leader object to use for performing leader operations.
    inner: Arc<LeaderHandle>,
    /// The `Authority` structure used for leadership elections & such state.
    authority: Arc<Authority>,
    /// Channel coordinator shared with the in-process Worker. Re-injected into every
    /// `DfState` we hand to a freshly elected `Leader`, because `DfState.channel_coordinator`
    /// is `#[serde(skip)]` and arrives from the Authority as a disconnected default.
    channel_coordinator: Arc<ChannelCoordinator>,
    /// Sender end of the worker's request channel. Cloned into every
    /// `controller::Worker` we construct from a `WorkerDescriptor`, so the
    /// `WorkerRequest`s flow straight to the in-process worker task without an
    /// HTTP loopback.
    worker_tx: Sender<WorkerRequest>,
    /// Receives external HTTP requests.
    http_rx: Receiver<ControllerRequest>,
    /// Receives requests from the controller's `Handle`.
    handle_rx: Receiver<HandleRequest>,
    /// Receives notifications that background tasks have failed
    background_task_failed_rx: Receiver<ReadySetError>,
    /// Clone to send notifications that background tasks have failed
    background_task_failed_tx: Sender<ReadySetError>,
    /// A `ControllerDescriptor` that describes this server instance.
    our_descriptor: ControllerDescriptor,
    /// The descriptor of the worker this controller's server is running.
    worker_descriptor: WorkerDescriptor,
    /// The config associated with this controller's server.
    config: Config,
    /// Whether we are the leader and ready to handle requests.
    leader_ready: Arc<AtomicBool>,
    /// The catalogs whose replicator has not finished its snapshot. The leader is ready once this
    /// is empty.
    snapshots_pending: BTreeSet<Option<SqlIdentifier>>,
    /// Parsing mode for the controller, used in extend_recipe. Not part of the serialized
    /// [`Config`] so it can be changed on restart.
    parsing_preset: ParsingPreset,
    /// Whether we are in maintenance mode
    maintenance_mode: Arc<AtomicBool>,
    /// Serializes failover operations (stop/start replication, set position, change CDC URL)
    /// so that only one runs at a time, preventing race conditions between them.
    failover_mutex: Arc<tokio::sync::Mutex<()>>,
    /// Cache ddl statements to re-run after a backwards incompatible upgrade, if relevant
    cache_ddl: Option<Vec<CacheDDLRequest>>,
    /// Connection pool to whichever controller is presently leader.
    controller_http: ControllerConnectionPool,
    /// Replicator → controller notifications.
    controller_channel: ControllerChannel,
    /// Adapter/HTTP → controller commands.
    adapter_controller_channel: AdapterControllerChannel,
    /// Provides the ability to report metrics to Segment
    telemetry_sender: TelemetrySender,
    /// Whether or not to consider failed writes to base tables as no-ops
    permissive_writes: bool,
    /// Explicit dialect to use when creating ControllerState
    dialect: Option<Dialect>,
    /// The currently known state for all tables (if we're the leader).
    table_statuses: TableStatusState,
    /// Any TableStatus updates sent here will be sent to the leading controller.
    table_status_tx: UnboundedSender<(Relation, TableStatus)>,
    /// If we are the leader, this broadcast channel will be used to notify connected adapters of
    /// schema changes.
    events_handle: EventsHandle,
    /// Handle used to receive a shutdown signal
    shutdown_rx: ShutdownReceiver,
    /// Advanced by the replicator of whichever `Leader` this controller runs, and waited on by
    /// requests without the Leader lock.
    write_watermark: WriteWatermark,
}

impl Controller {
    pub(crate) fn new(
        authority: Arc<Authority>,
        controller_http: ControllerConnectionPool,
        controller_rx: Receiver<ControllerRequest>,
        handle_rx: Receiver<HandleRequest>,
        domain_exited_rx: UnboundedReceiver<DomainIndex>,
        channel_coordinator: Arc<ChannelCoordinator>,
        worker_tx: Sender<WorkerRequest>,
        our_descriptor: ControllerDescriptor,
        worker_descriptor: WorkerDescriptor,
        telemetry_sender: TelemetrySender,
        config: Config,
        parsing_preset: ParsingPreset,
        dialect: Option<Dialect>,
        table_status_tx: UnboundedSender<(Relation, TableStatus)>,
        table_status_rx: UnboundedReceiver<(Relation, TableStatus)>,
        events_handle: EventsHandle,
        shutdown_rx: ShutdownReceiver,
    ) -> Self {
        // If we don't have an upstream, we allow permissive writes to base tables.
        let permissive_writes = config.replicator_config.upstream_db_url.is_empty();
        let (background_task_failed_tx, background_task_failed_rx) = mpsc::channel(1);
        let table_statuses = TableStatusState::new(
            authority.is_single_process(),
            controller_http.clone(),
            table_status_rx,
            shutdown_rx.clone(),
        );

        // Drain worker-reported domain exits in a dedicated task. Keeping this off the main
        // `select!` loop is what prevents the worker from blocking on a controller-loopback
        // call when the loop is busy in `controller_channel` work like `maybe_recreate_caches`.
        // Supervised via `background_task_failed_tx` so a panic doesn't silently lose future
        // notifications.
        let inner = Arc::new(LeaderHandle::new());
        let consumer = tokio::spawn(
            domain_exited_consumer(domain_exited_rx, Arc::clone(&inner), shutdown_rx.clone())
                .instrument(info_span!("domain_exited_consumer")),
        );
        {
            let supervisor = background_task_failed_tx.clone();
            tokio::spawn(async move {
                if let Err(e) = consumer.await {
                    let _ = supervisor
                        .send(internal_err!("domain_exited_consumer task died: {e}"))
                        .await;
                }
            });
        }

        Self {
            inner,
            authority,
            channel_coordinator,
            worker_tx,
            http_rx: controller_rx,
            handle_rx,
            background_task_failed_rx,
            background_task_failed_tx,
            our_descriptor,
            worker_descriptor,
            config,
            parsing_preset,
            leader_ready: Arc::new(AtomicBool::new(false)),
            snapshots_pending: BTreeSet::new(),
            maintenance_mode: Arc::new(AtomicBool::new(false)),
            failover_mutex: Arc::new(tokio::sync::Mutex::new(())),
            cache_ddl: None,
            controller_http,
            controller_channel: ControllerChannel::new(),
            adapter_controller_channel: AdapterControllerChannel::new(),
            telemetry_sender,
            permissive_writes,
            dialect,
            table_statuses,
            table_status_tx,
            events_handle,
            shutdown_rx,
            write_watermark: WriteWatermark::default(),
        }
    }

    async fn handle_handle_request(&self, req: HandleRequest) -> ReadySetResult<()> {
        match req {
            HandleRequest::QueryReadiness(tx) => {
                let guard = self.inner.read().await;
                let leader_ready = self.leader_ready.load(Ordering::Acquire);
                let done = leader_ready
                    && match guard.as_ref() {
                        Some(leader) => {
                            leader.running_recovery.is_none() && {
                                let ds = leader.dataflow_state_handle.read().await;
                                !ds.workers.is_empty()
                            }
                        }
                        None => false,
                    };
                if tx.send(done).is_err() {
                    warn!("readiness query sender hung up!");
                }
            }
            HandleRequest::PerformMigration {
                func,
                dialect,
                done_tx,
            } => {
                let mut guard = self.inner.write().await;
                if let Some(ref mut inner) = *guard {
                    let mut writer = inner.dataflow_state_handle.write().await;
                    let ds = writer.as_mut();
                    let res = ds.migrate(false, dialect, move |m| func(m)).await;
                    if res.is_ok() {
                        inner
                            .dataflow_state_handle
                            .commit(writer, &self.authority)
                            .await?;
                    }

                    if done_tx.send(res).is_err() {
                        warn!("handle-based migration sender hung up!");
                    }
                } else {
                    return Err(ReadySetError::NotLeader);
                }
            }
            #[cfg(feature = "failure_injection")]
            HandleRequest::Failpoint {
                name,
                action,
                done_tx,
            } => {
                info!(%name, %action, "handling failpoint request");
                fail::cfg(name, action.as_str()).expect("failed to set failpoint");
                if done_tx.send(()).is_err() {
                    warn!("handle-based failpoint sender hung up!");
                }
            }
        }
        Ok(())
    }

    async fn handle_authority_update(&mut self, msg: AuthorityUpdate) -> ReadySetResult<()> {
        match msg {
            AuthorityUpdate::LeaderChange(descriptor) => {
                gauge!(metric::CONTROLLER_IS_LEADER).set(0f64);
                self.events_handle.stop();
                self.controller_http
                    .set(descriptor.controller_uri, CONTROLLER_REQUEST_TIMEOUT)
                    .await?;
            }
            AuthorityUpdate::WonLeaderElection(LeaderElectionResults {
                controller_state: mut state,
                cache_ddl,
                replication_catalogs,
            }) => {
                info!("won leader election, creating Leader");
                gauge!(metric::CONTROLLER_IS_LEADER).set(1f64);
                self.resolve_upstream_servers().await;

                // `DfState.channel_coordinator` is `#[serde(skip)]`, so the state we got from
                // the Authority (or from a freshly-constructed `ControllerState::new`) carries
                // a disconnected default `Arc`. Replace it with the coord shared with the
                // in-process Worker so `coord.get_addr` / `builder_for` resolve correctly.
                state.dataflow_state.channel_coordinator = self.channel_coordinator.clone();

                // If replication is disabled (shallow-only mode), clean up any deep
                // state left over from a previous replication-enabled run.  Disk
                // cleanup is unconditional because stale RocksDB files may exist
                // even when the authority state has no tables (e.g. fresh authority
                // or deserialization failure).  This must happen before Leader::new
                // so that worker recovery never sees stale domains.
                if !self.config.replicator_config.replication_enabled {
                    info!(
                        "Removing all dataflow state and persistent storage for shallow-only mode"
                    );
                    state.dataflow_state.remove_persistent_state().await;
                    state.dataflow_state.remove_all_tables();
                    if let Err(error) = self.authority.overwrite_schema_catalog(vec![]).await {
                        error!(%error, "Failed to clear persisted schema catalog");
                    }
                    if let Err(error) = self.authority.overwrite_custom_types(vec![]).await {
                        error!(%error, "Failed to clear persisted custom types");
                    }
                    if let Err(error) = self
                        .authority
                        .overwrite_non_replicated_relations(vec![])
                        .await
                    {
                        error!(%error, "Failed to clear persisted non-replicated relations");
                    }
                    if let Err(error) = self.authority.remove_all_cache_ddl_requests().await {
                        error!(%error, "Failed to clear persisted cache DDL requests");
                    }
                }

                let background_task_failed_tx = self.background_task_failed_tx.clone();
                self.table_statuses.init(&state.dataflow_state).await;
                // Extract the initial catalog before `state` is moved into
                // `Leader::new()`. Although `leader.start()` spawns the replicator
                // (which may detect DDL), no migrations are processed until this
                // function returns and the event loop resumes, so the catalog
                // cannot advance before `events_handle.start()` installs it.
                let initial_catalog = state
                    .dataflow_state
                    .recipe
                    .schema_catalog(state.dataflow_state.schema_generation());
                let replicator_config = UpstreamConfig {
                    replication_catalogs,
                    ..self.config.replicator_config.clone()
                };
                let mut leader = Leader::new(
                    state,
                    self.our_descriptor.controller_uri.clone(),
                    self.authority.clone(),
                    background_task_failed_tx,
                    self.config.replicator_statement_logging,
                    replicator_config,
                    self.worker_tx.clone(),
                    self.config.background_recovery_interval,
                    self.parsing_preset,
                    self.controller_channel.sender(),
                    self.table_statuses.clone(),
                    self.table_status_tx.clone(),
                    self.events_handle.clone(),
                    self.write_watermark.clone(),
                );
                self.leader_ready.store(false, Ordering::Release);
                self.snapshots_pending = leader.replicated_catalogs().collect();

                leader
                    .start(
                        self.controller_channel.sender(),
                        self.telemetry_sender.clone(),
                        self.shutdown_rx.clone(),
                    )
                    .await;

                self.inner.replace(leader).await;
                self.controller_http
                    .set(
                        self.our_descriptor.controller_uri.clone(),
                        CONTROLLER_REQUEST_TIMEOUT,
                    )
                    .await?;
                self.cache_ddl = if self.config.replicator_config.replication_enabled {
                    cache_ddl
                } else {
                    None
                };

                self.events_handle.start(initial_catalog);
            }
            AuthorityUpdate::NewWorkers(w) => {
                let mut guard = self.inner.write().await;
                if let Some(ref mut inner) = *guard {
                    inner.handle_register_from_authority(w).await?;
                } else {
                    return Err(ReadySetError::NotLeader);
                }
            }
            AuthorityUpdate::FailedWorkers(w) => {
                let mut guard = self.inner.write().await;
                if let Some(ref mut inner) = *guard {
                    inner
                        .handle_failed_workers(w.into_iter().map(|desc| desc.worker_uri).collect())
                        .await?;
                } else {
                    return Err(ReadySetError::NotLeader);
                }
            }
            AuthorityUpdate::AuthorityError(e) => {
                // the authority won't be restarted, so the controller should hard-exit
                internal!("controller's authority thread failed: {:#}", e);
            }
        }
        Ok(())
    }

    /// Run the controller wrapper continuously, processing leadership updates and external
    /// requests (if it gets elected).
    /// This function returns if the wrapper fails, or the controller request sender is dropped.
    pub async fn run(mut self) -> ReadySetResult<()> {
        // Start the authority thread responsible for leader election and liveness updates.
        let (authority_tx, mut authority_rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(
            crate::controller::authority_runner(
                authority_tx,
                self.authority.clone(),
                self.our_descriptor.clone(),
                self.worker_descriptor.clone(),
                self.config.clone(),
                self.permissive_writes,
                self.dialect,
                self.shutdown_rx.clone(),
            )
            .instrument(info_span!("authority")),
        );

        let leader_ready = self.leader_ready.clone();
        let maintenance_mode = self.maintenance_mode.clone();
        loop {
            // There is either...
            let running_recovery = self
                .inner
                .read()
                .await
                .as_ref()
                .and_then(|leader| {
                    leader.running_recovery.clone().map(|mut rx| {
                        // a. A currently running recovery, which when it's done will place its
                        //    result in a `tokio::sync::watch`. ...
                        let inner = Arc::clone(&self.inner);
                        Either::Left(async move {
                            // ... We wait until that recovery is done...
                            let _ = rx.changed().await;
                            // ... then yield the result of the recovery.
                            inner
                                .read()
                                .await
                                .as_ref()
                                .and_then(|leader| leader.running_recovery.as_ref())
                                .map(|rx| (*rx.borrow()).clone())
                                .unwrap_or(Ok(()))
                        })
                    })
                })
                // b. No currently running recovery, in which case we don't need to wait for
                //    anything (but we make a `pending()` future so that we can have a single value
                //    to await on in the `select`)
                .unwrap_or_else(|| Either::Right(future::pending::<ReadySetResult<()>>()));

            select! {
                req = self.handle_rx.recv() => {
                    if let Some(req) = req {
                        self.handle_handle_request(req).await?;
                    }
                    else {
                        info!("Controller shutting down after request handle dropped");
                        break;
                    }
                }
                req = self.http_rx.recv() => {
                    if let Some(req) = req {
                        let leader_ready = leader_ready.load(Ordering::Acquire);
                        let maintenance_mode = maintenance_mode.load(Ordering::Acquire);
                        tokio::spawn(handle_controller_request(
                            req,
                            self.authority.clone(),
                            self.inner.clone(),
                            self.adapter_controller_channel.sender(),
                            self.write_watermark.clone(),
                            leader_ready,
                            maintenance_mode,
                        ));
                    }
                    else {
                        info!("Controller shutting down after HTTP handle dropped");
                        break;
                    }
                }
                req = authority_rx.recv() => {
                    match req {
                        Some(req) => match self.handle_authority_update(req).await {
                            Ok(()) => {},
                            Err(_) if self.shutdown_rx.signal_received() => {
                                // If we've encountered an error but the shutdown signal has been received, the
                                // error probably occurred because the server is shutting down
                                info!("Controller shutting down after shutdown signal received");
                                break;
                            }
                            Err(e) => return Err(e),
                        }
                        None => {
                            if self.shutdown_rx.signal_received() {
                                // If we've encountered an error but the shutdown signal has been received, the
                                // error probably occurred because the server is shutting down
                                info!("Controller shutting down after shutdown signal received");
                                break;
                            } else {
                                // this shouldn't ever happen: if the leadership campaign thread fails,
                                // it should send a `CampaignError` in `handle_authority_update`.
                                internal!("leadership thread has unexpectedly failed.")
                            }
                        }
                    }
                }
                req = self.controller_channel.receiver.recv() => {
                    fn now() -> u64 {
                        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
                    }

                    match req {
                        Some(msg) => match msg {
                            ControllerMessage::UnrecoverableError(e) => return Err(e),
                            ControllerMessage::EnterMaintenanceMode => {
                                self.maintenance_mode.store(true, Ordering::Release);
                            }
                            ControllerMessage::ExitMaintenanceMode => {
                                self.maintenance_mode.store(false, Ordering::Release);
                            }
                            ControllerMessage::SnapshotStarting { catalog } => {
                                self.snapshots_pending.insert(catalog);
                                self.leader_ready.store(false, Ordering::Release);
                            },
                            ControllerMessage::SnapshotDone { catalog } => {
                                self.snapshots_pending.remove(&catalog);
                                if self.snapshots_pending.is_empty() {
                                    self.leader_ready.store(true, Ordering::Release);
                                    self.maybe_recreate_caches().await?;
                                }
                                let now = now();
                                if let Err(error) = self.authority.update_persistent_stats(|stats| {
                                    let mut stats = stats.unwrap_or_default();
                                    stats.last_completed_snapshot = Some(now);
                                    Ok(stats)
                                }).await {
                                    error!(%error, "Failed to persist stats in the Authority");
                                }
                            },
                            ControllerMessage::ReplicationStarted { catalog } => {
                                let now = now();
                                if let Err(error) = self.authority.update_persistent_stats(|stats| {
                                    let mut stats = stats.unwrap_or_default();
                                    stats.last_started_replication = Some(now);
                                    // Clear the last replicator error if we have started the main loop.
                                    stats.set_replicator_error(catalog.clone(), None);
                                    Ok(stats)
                                }).await {
                                    error!(%error, "Failed to persist stats in the Authority");
                                }
                            },
                            ControllerMessage::RecoverableError { catalog, error: e } => {
                                if let Err(error) = self.authority.update_persistent_stats(|stats| {
                                    let mut stats = stats.unwrap_or_default();
                                    let error = if let ReadySetError::ReplicationFailed(msg) = &e {
                                        // If we have `ReplicationFailed` we can just show the error message
                                        msg.to_string()
                                    } else {
                                        e.to_string()
                                    };
                                    stats.set_replicator_error(catalog.clone(), Some(error));
                                    Ok(stats)
                                }).await {
                                    error!(%error, "Failed to persist stats in the Authority");
                                }
                            },
                            ControllerMessage::CatalogDropped { catalog } => {
                                if let Some(cache_ddl) = &mut self.cache_ddl {
                                    cache_ddl.retain(|req| req.catalog.as_ref() != Some(&catalog));
                                }
                                let catalog = Some(catalog);
                                if self.snapshots_pending.remove(&catalog)
                                    && self.snapshots_pending.is_empty()
                                {
                                    self.leader_ready.store(true, Ordering::Release);
                                    self.maybe_recreate_caches().await?;
                                }
                                if let Err(error) = self.authority.update_persistent_stats(|stats| {
                                    let mut stats = stats.unwrap_or_default();
                                    stats.set_replicator_error(catalog.clone(), None);
                                    Ok(stats)
                                }).await {
                                    error!(%error, "Failed to persist stats in the Authority");
                                }
                            },
                        },
                        _ => {
                            if self.shutdown_rx.signal_received() {
                                // If we've encountered an error but the shutdown signal has been received, the
                                // error probably occurred because the server is shutting down
                                info!("Controller shutting down after shutdown signal received");
                                break;
                            } else {
                                internal!("leader status invalid or channel dropped, leader failed")
                            }
                        }
                    }

                }
                cmd = self.adapter_controller_channel.receiver.recv() => {
                    if let Some(cmd) = cmd {
                        // All failover handlers are spawned as separate tasks
                        // so the select loop stays free to process HTTP
                        // requests (avoids deadlock). The failover_mutex
                        // serializes them to prevent race conditions.
                        let inner = self.inner.clone();
                        let mutex = self.failover_mutex.clone();
                        match cmd {
                            AdminCommand::StopReplication { channel, response } => {
                                Self::spawn_failover_handler(mutex, response, async move {
                                    Self::handle_stop_replication(inner, channel).await
                                });
                            },
                            AdminCommand::StartReplication { channel, response } => {
                                let controller_tx = self.controller_channel.sender();
                                let telemetry_sender = self.telemetry_sender.clone();
                                let shutdown_rx = self.shutdown_rx.clone();
                                Self::spawn_failover_handler(mutex, response, async move {
                                    Self::handle_start_replication(
                                        inner,
                                        channel,
                                        controller_tx,
                                        telemetry_sender,
                                        shutdown_rx,
                                    )
                                    .await
                                });
                            },
                            AdminCommand::SetReplicationPosition { position, channel, response } => {
                                let authority = self.authority.clone();
                                Self::spawn_failover_handler(mutex, response, async move {
                                    Self::handle_set_replication_position(
                                        inner, authority, position, channel,
                                    )
                                    .await
                                });
                            },
                            AdminCommand::ChangeCdcUrl { url, response } => {
                                let controller_tx = self.controller_channel.sender();
                                let telemetry_sender = self.telemetry_sender.clone();
                                let shutdown_rx = self.shutdown_rx.clone();
                                Self::spawn_failover_handler(mutex, response, async move {
                                    Self::handle_change_cdc_url(
                                        inner,
                                        url,
                                        controller_tx,
                                        telemetry_sender,
                                        shutdown_rx,
                                    )
                                    .await
                                });
                            },
                            AdminCommand::ReloadUpstreamServers(response) => {
                                let controller_tx = self.controller_channel.sender();
                                let telemetry_sender = self.telemetry_sender.clone();
                                let shutdown_rx = self.shutdown_rx.clone();
                                Self::spawn_failover_handler(mutex, response, async move {
                                    Self::handle_reload_upstream_servers(
                                        inner,
                                        controller_tx,
                                        telemetry_sender,
                                        shutdown_rx,
                                    )
                                    .await
                                });
                            },
                            AdminCommand::AddReplicationCatalogs { catalogs, response } => {
                                let controller_tx = self.controller_channel.sender();
                                let telemetry_sender = self.telemetry_sender.clone();
                                let shutdown_rx = self.shutdown_rx.clone();
                                Self::spawn_failover_handler(mutex, response, async move {
                                    Self::handle_add_replication_catalogs(
                                        inner,
                                        catalogs,
                                        controller_tx,
                                        telemetry_sender,
                                        shutdown_rx,
                                    )
                                    .await
                                });
                            },
                            AdminCommand::DropReplicationCatalogs { catalogs, response } => {
                                let controller_tx = self.controller_channel.sender();
                                Self::spawn_failover_handler(mutex, response, async move {
                                    Self::handle_drop_replication_catalogs(
                                        inner,
                                        catalogs,
                                        controller_tx,
                                    )
                                    .await
                                });
                            },
                        }
                    }
                }
                res = running_recovery => {
                    res?; // If recovery fails, fail the whole controller (there's not much else we
                          // can do!)
                    if let Some(leader) = self.inner.write().await.as_mut() {
                        // Recovery is done, so we can write back None (and avoid the whole
                        // rigamarole with .await'ing it)
                        leader.running_recovery = None;
                    }
                }
                err = self.background_task_failed_rx.recv() => {
                    if let Some(err) = err {
                        return Err(err)
                    }
                }
                _ = self.shutdown_rx.recv() => {
                    info!("Controller shutting down after shutdown signal received");
                    self.events_handle.stop();
                    break;
                }
            }
        }

        // Only surrender leadership if we are the leader
        if self.inner.read().await.is_some() {
            if let Err(error) = self.authority.surrender_leadership().await {
                error!(%error, "failed to surrender leadership");
                internal!("failed to surrender leadership: {}", error)
            }
        }
        Ok(())
    }

    /// Spawn a failover handler as a separate tokio task, serialized by the failover mutex.
    fn spawn_failover_handler<F>(
        mutex: Arc<tokio::sync::Mutex<()>>,
        response_tx: tokio::sync::oneshot::Sender<ReadySetResult<()>>,
        handler: F,
    ) where
        F: std::future::Future<Output = ReadySetResult<()>> + Send + 'static,
    {
        tokio::spawn(async move {
            let _guard = mutex.lock().await;
            let result = handler.await;
            if response_tx.send(result).is_err() {
                warn!("Failover response receiver dropped");
            }
        });
    }

    /// Handle STOP REPLICATION: stop the replication channel `channel`, or all running channels
    /// if `channel` is `None`.
    ///
    /// This is a standalone associated function (not `&mut self`) so it can be spawned as a
    /// separate tokio task from the controller event loop without blocking it.
    async fn handle_stop_replication(
        inner: Arc<LeaderHandle>,
        channel: Option<String>,
    ) -> ReadySetResult<()> {
        let catalogs: Vec<_> = {
            let guard = inner.read().await;
            let Some(leader) = guard.as_ref() else {
                return Err(ReadySetError::NotLeader);
            };
            leader
                .channel_catalogs(channel.as_deref())?
                .into_iter()
                .filter(|catalog| leader.replication_channels.contains_key(catalog))
                .collect()
        };
        if catalogs.is_empty() {
            match channel {
                Some(channel) => internal!("replication channel '{channel}' is already stopped"),
                None => internal!("replication is already stopped"),
            }
        }
        Self::stop_channels(inner, catalogs).await
    }

    /// Stop the running replication channels of `catalogs` and await their tasks.
    ///
    /// The write lock on LeaderHandle is held only briefly to take the channels. The tasks are
    /// awaited without any lock held to avoid blocking all controller HTTP operations.
    async fn stop_channels(
        inner: Arc<LeaderHandle>,
        catalogs: Vec<Option<SqlIdentifier>>,
    ) -> ReadySetResult<()> {
        let (catalogs, channels): (Vec<_>, Vec<_>) = {
            let mut guard = inner.write().await;
            let Some(leader) = guard.as_mut() else {
                return Err(ReadySetError::NotLeader);
            };
            catalogs
                .into_iter()
                .filter_map(|catalog| {
                    let channel = leader.replication_channels.remove(&catalog)?;
                    Some((catalog, channel))
                })
                .unzip()
        };

        let results = join_all(
            channels
                .into_iter()
                .map(|channel| channel.stop(REPLICATOR_STOP_TIMEOUT)),
        )
        .await;
        results.into_iter().collect::<ReadySetResult<()>>()?;

        // Log the positions (re-acquire read lock briefly)
        let guard = inner.read().await;
        if let Some(ref leader) = *guard {
            let ds = leader.dataflow_state_handle.read().await;
            for catalog in &catalogs {
                let position = ds
                    .replication_offsets(catalog.as_ref())
                    .await
                    .ok()
                    .and_then(|offsets| offsets.min_present_offset().ok().flatten().cloned());
                let catalog = catalog.as_ref().map(|c| c.as_str());
                match position {
                    Some(pos) => info!(%pos, catalog, "Replication stopped"),
                    None => info!(catalog, "Replication stopped"),
                }
            }
        }
        Ok(())
    }

    /// Handle START REPLICATION: start the replication channel `channel`, or all stopped channels
    /// if `channel` is `None`.
    ///
    /// Spawned as a separate tokio task to avoid blocking the controller event loop.
    async fn handle_start_replication(
        inner: Arc<LeaderHandle>,
        channel: Option<String>,
        controller_tx: UnboundedSender<ControllerMessage>,
        telemetry_sender: TelemetrySender,
        shutdown_rx: ShutdownReceiver,
    ) -> ReadySetResult<()> {
        let catalogs: Vec<_> = {
            let guard = inner.read().await;
            let Some(leader) = guard.as_ref() else {
                return Err(ReadySetError::NotLeader);
            };
            leader
                .channel_catalogs(channel.as_deref())?
                .into_iter()
                .filter(|catalog| leader.channel_stopped(catalog))
                .collect()
        };
        if catalogs.is_empty() {
            match channel {
                Some(channel) => internal!("replication channel '{channel}' is not stopped"),
                None => internal!("replication is not stopped"),
            }
        }
        Self::start_channels(
            inner,
            catalogs,
            controller_tx,
            telemetry_sender,
            shutdown_rx,
        )
        .await
    }

    /// Spawn the replication channels of `catalogs` with the current config.
    async fn start_channels(
        inner: Arc<LeaderHandle>,
        catalogs: Vec<Option<SqlIdentifier>>,
        controller_tx: UnboundedSender<ControllerMessage>,
        telemetry_sender: TelemetrySender,
        shutdown_rx: ShutdownReceiver,
    ) -> ReadySetResult<()> {
        let mut guard = inner.write().await;
        let Some(leader) = guard.as_mut() else {
            return Err(ReadySetError::NotLeader);
        };
        for catalog in catalogs {
            let Some(channel) = leader
                .spawn_replicator(
                    catalog.clone(),
                    controller_tx.clone(),
                    telemetry_sender.clone(),
                    shutdown_rx.clone(),
                    false, // not server_startup: skip resnapshot, resume from current position
                )
                .await
            else {
                internal!("replication could not be started; check server configuration");
            };
            info!(
                catalog = catalog.as_ref().map(|c| c.as_str()),
                "Replication started"
            );
            leader.replication_channels.insert(catalog, channel);
        }
        Ok(())
    }

    /// Handle ADD DATABASES: check the new catalogs without a lock, add them to the list in the
    /// Authority, then start their replication channels, which snapshot them.
    ///
    /// Spawned as a separate tokio task to avoid blocking the controller event loop.
    async fn handle_add_replication_catalogs(
        inner: Arc<LeaderHandle>,
        catalogs: Vec<String>,
        controller_tx: UnboundedSender<ControllerMessage>,
        telemetry_sender: TelemetrySender,
        shutdown_rx: ShutdownReceiver,
    ) -> ReadySetResult<()> {
        let guard = inner.read().await;
        let Some(leader) = guard.as_ref() else {
            return Err(ReadySetError::NotLeader);
        };
        let mut config = leader.replicator_config.clone();
        let url_channel = leader.replication_channels.get(&None);
        let active = url_channel.and_then(|channel| channel.active_cdc_server());
        let authority = Arc::clone(&leader.authority);
        drop(guard);

        if !config.replication_enabled {
            return Err(ReadySetError::BadRequest("replication is disabled".into()));
        }
        let expected = config.replication_catalogs.clone();
        if let Some(catalog) = catalogs.iter().find(|catalog| expected.contains(catalog)) {
            return Err(ReadySetError::BadRequest(format!(
                "database {catalog} is already replicated"
            )));
        }
        config.replication_catalogs.extend(catalogs.iter().cloned());
        verify_replication_catalogs(&config)?;

        // Connect to the server from which the URL database's channel replicates.
        let servers = config.cdc_servers()?;
        let server = active
            .and_then(|active| servers.position(&active))
            .and_then(|position| servers.get(position))
            .unwrap_or_else(|| servers.preferred());
        let verification = ServerCertVerification::from(&config).await?;
        for (i, catalog) in catalogs.iter().enumerate() {
            let mut url = server.url().clone();
            url.set_db_name(catalog.clone());
            let mut conn = url
                .connect_bounded(&verification, config.upstream_connect_timeout)
                .await
                .map_err(|e| {
                    ReadySetError::BadRequest(format!("cannot connect to database {catalog}: {e}"))
                })?;
            let catalog = SqlIdentifier::from(catalog.as_str());
            verify_replication_slot(&mut conn, &config, Some(&catalog)).await?;
            if i == 0 {
                verify_replication_limits(&mut conn, &config, &config.replication_catalogs).await?;
            }
        }

        authority
            .add_replication_catalogs(expected, catalogs.clone())
            .await?;
        let mut guard = inner.write().await;
        let Some(leader) = guard.as_mut() else {
            return Err(ReadySetError::NotLeader);
        };
        let replicated = &mut leader.replicator_config.replication_catalogs;
        replicated.extend(catalogs.iter().cloned());
        drop(guard);
        info!(?catalogs, "Replicated databases added");

        let catalogs: Vec<Option<SqlIdentifier>> =
            catalogs.iter().map(|c| Some(c.as_str().into())).collect();
        // The leader refuses new caches until the snapshots of the new catalogs end.
        for catalog in &catalogs {
            let catalog = catalog.clone();
            let _ = controller_tx.send(ControllerMessage::SnapshotStarting { catalog });
        }
        Self::start_channels(
            inner,
            catalogs,
            controller_tx,
            telemetry_sender,
            shutdown_rx,
        )
        .await
    }

    /// Handle DROP DATABASES: stop the replication channels of `catalogs`, drop their relations
    /// and caches, clean up their upstream databases, then remove them from the list in the
    /// Authority. The list is updated last, so the statement can be run again after a failure.
    ///
    /// Spawned as a separate tokio task to avoid blocking the controller event loop.
    async fn handle_drop_replication_catalogs(
        inner: Arc<LeaderHandle>,
        catalogs: Vec<String>,
        controller_tx: UnboundedSender<ControllerMessage>,
    ) -> ReadySetResult<()> {
        let guard = inner.read().await;
        let Some(leader) = guard.as_ref() else {
            return Err(ReadySetError::NotLeader);
        };
        let config = leader.replicator_config.clone();
        let url_channel = leader.replication_channels.get(&None);
        let active = url_channel.and_then(|channel| channel.active_cdc_server());
        let authority = Arc::clone(&leader.authority);
        drop(guard);

        if !config.replication_enabled {
            return Err(ReadySetError::BadRequest("replication is disabled".into()));
        }
        let servers = config.cdc_servers()?;
        for (i, catalog) in catalogs.iter().enumerate() {
            if Some(catalog.as_str()) == servers.db_name() {
                return Err(ReadySetError::BadRequest(format!(
                    "{catalog} is the CDC URL's database"
                )));
            }
            if !config.replication_catalogs.contains(catalog) {
                return Err(ReadySetError::BadRequest(format!(
                    "database {catalog} is not replicated"
                )));
            }
            if catalogs[..i].contains(catalog) {
                return Err(ReadySetError::BadRequest(format!(
                    "database {catalog} listed more than once"
                )));
            }
        }
        let dropped: Vec<SqlIdentifier> = catalogs.iter().map(|c| c.as_str().into()).collect();

        let channels = dropped.iter().cloned().map(Some).collect();
        Self::stop_channels(Arc::clone(&inner), channels).await?;

        let guard = inner.read().await;
        let Some(leader) = guard.as_ref() else {
            return Err(ReadySetError::NotLeader);
        };
        let mut writer = leader.dataflow_state_handle.write().await;
        let mut table_statuses = HashMap::new();
        for catalog in &dropped {
            let writer = writer.as_mut();
            writer.remove_catalog(catalog, &mut table_statuses).await?;
        }
        leader
            .dataflow_state_handle
            .commit(writer, &authority)
            .await?;
        for status in table_statuses {
            if let Err(error) = leader.table_status_tx.send(status) {
                warn!(%error, "Failed to notify controller of dropped table");
            }
        }
        drop(guard);

        // Connect to the server from which the URL database's channel replicates.
        let server = active
            .and_then(|active| servers.position(&active))
            .and_then(|position| servers.get(position))
            .unwrap_or_else(|| servers.preferred());
        for catalog in &dropped {
            authority
                .remove_cache_ddl_requests_for_catalog(catalog)
                .await?;
            cleanup_catalog(&config, server.url(), Some(catalog.clone())).await?;
        }

        authority
            .remove_replication_catalogs(catalogs.clone())
            .await?;
        let mut guard = inner.write().await;
        let Some(leader) = guard.as_mut() else {
            return Err(ReadySetError::NotLeader);
        };
        let replicated = &mut leader.replicator_config.replication_catalogs;
        replicated.retain(|catalog| !catalogs.contains(catalog));
        drop(guard);
        info!(?catalogs, "Replicated databases dropped");

        for catalog in dropped {
            if let Err(error) = controller_tx.send(ControllerMessage::CatalogDropped { catalog }) {
                warn!(%error, "Failed to notify controller of dropped database");
            }
        }
        Ok(())
    }

    /// Handle SET REPLICATION POSITION: update the replication offsets of the tables of the
    /// replication channel `channel`. Without a channel, there must be a single channel.
    ///
    /// Spawned as a separate tokio task because it makes RPC calls (via ReadySetHandle)
    /// that route back through the controller's HTTP handler. Running this inline in the
    /// select loop would deadlock since the loop couldn't process those RPCs.
    async fn handle_set_replication_position(
        inner: Arc<LeaderHandle>,
        authority: Arc<Authority>,
        position: String,
        channel: Option<String>,
    ) -> ReadySetResult<()> {
        let channel = channel.as_deref();
        let (catalog, tables, offset) = {
            let guard = inner.read().await;
            if let Some(ref leader) = *guard {
                let catalog = match leader.channel_catalogs(channel)?.as_slice() {
                    [catalog] => catalog.clone(),
                    _ => {
                        return Err(ReadySetError::BadRequest(
                            "SET REPLICATION POSITION requires FOR CHANNEL with multiple \
                             replication channels"
                                .into(),
                        ));
                    }
                };
                let channel = channel.unwrap_or_default();
                if !leader.channel_stopped(&catalog) {
                    internal!(
                        "replication channel '{channel}' must be stopped before setting position"
                    );
                }
                let ds = leader.dataflow_state_handle.read().await;
                let offset: ReplicationOffset = position.parse()?;

                let replication_offsets = ds.replication_offsets(catalog.as_ref()).await?;

                // Block cross-dialect position changes (e.g. MySQL -> PostgreSQL)
                // but allow switching between MySQL offset types (file+pos <-> GTID).
                if let Some(current) = replication_offsets.max_offset()? {
                    if current.dialect() != offset.dialect() {
                        internal!(
                            "cannot change replication position from {} to {}",
                            current.dialect(),
                            offset.dialect(),
                        );
                    }
                }

                let tables: Vec<Relation> = replication_offsets.tables.keys().cloned().collect();
                (catalog, tables, offset)
            } else {
                return Err(ReadySetError::NotLeader);
            }
        };

        // RPCs go through HTTP back to the controller, which is why this
        // handler must run in a spawned task (not inline in the select loop).
        let mut noria = readyset_client::ReadySetHandle::new(authority).await;
        for table in &tables {
            let mut table_handle = noria.table(table.clone()).await?;
            table_handle.set_replication_offset(offset.clone()).await?;
        }

        noria
            .set_schema_replication_offset(catalog, Some(&offset))
            .await?;

        info!(%position, ?channel, "Replication position updated");
        Ok(())
    }

    /// Replace the configured upstream and CDC lists with the ones stored in the Authority,
    /// seeding it from this server's configuration when it holds none yet.
    async fn resolve_upstream_servers(&mut self) {
        let config = &mut self.config.replicator_config;
        let bootstrap = match (config.upstream_servers(), config.cdc_list()) {
            (Ok(upstream), Ok(cdc)) => PersistedUpstreamServers {
                upstream_db_url: upstream.map(|s| s.raw_list()),
                cdc_db_url: cdc.map(|s| s.raw_list()),
            },
            (Err(error), _) | (_, Err(error)) => {
                error!(%error, "Invalid configured upstream server list");
                return;
            }
        };
        let stored = match self
            .authority
            .load_or_init_upstream_servers(bootstrap.clone())
            .await
        {
            Ok(stored) => stored,
            Err(error) => {
                error!(%error, "Failed to load the upstream server list from the Authority");
                return;
            }
        };
        let upstream = stored
            .upstream_db_url
            .as_deref()
            .map(|s| s.parse::<database_utils::UpstreamServers>())
            .transpose();
        let cdc = stored
            .cdc_db_url
            .as_deref()
            .map(|s| s.parse::<database_utils::UpstreamServers>())
            .transpose();
        match (upstream, cdc) {
            (Ok(upstream), Ok(cdc)) => {
                if stored != bootstrap {
                    warn!(
                        "Using the upstream server lists stored in the Authority; the configured \
                         --upstream-db-url and --cdc-db-url are ignored after the first start"
                    );
                    config.upstream_db_url = upstream
                        .map(database_utils::UpstreamServers::into_vec)
                        .unwrap_or_default();
                    config.cdc_db_url = cdc
                        .map(database_utils::UpstreamServers::into_vec)
                        .unwrap_or_default();
                }
            }
            (Err(error), _) | (_, Err(error)) => {
                error!(%error, "Invalid upstream server list stored in the Authority");
            }
        }
    }

    /// Handle CHANGE CDC: validate the new servers without a lock, persist the list to the
    /// Authority, then apply it.
    ///
    /// Spawned as a separate tokio task to avoid blocking the controller event loop
    /// while waiting on the LeaderHandle write lock.
    async fn handle_change_cdc_url(
        inner: Arc<LeaderHandle>,
        url: String,
        controller_tx: UnboundedSender<ControllerMessage>,
        telemetry_sender: TelemetrySender,
        shutdown_rx: ShutdownReceiver,
    ) -> ReadySetResult<()> {
        // Avoid including the parse error in the message as it may contain credentials.
        let servers: database_utils::UpstreamServers =
            url.parse().map_err(|_| internal_err!("invalid CDC URL"))?;

        let (config, current, authority) = {
            let guard = inner.read().await;
            let Some(leader) = guard.as_ref() else {
                return Err(ReadySetError::NotLeader);
            };
            let ds = leader.dataflow_state_handle.read().await;
            let expected_dialect: readyset_sql::Dialect = ds.recipe.dialect().into();
            let dialect = readyset_sql::Dialect::from(servers.database_type());
            if dialect != expected_dialect {
                internal!(
                    "CDC URL dialect mismatch: expected {expected_dialect:?}, got {dialect:?}"
                );
            }
            drop(ds);
            let current = leader
                .cdc_server_list
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            (
                leader.replicator_config.clone(),
                current,
                Arc::clone(&leader.authority),
            )
        };

        let verification = ServerCertVerification::from(&config).await?;
        let outcome = validate_servers(
            current.as_ref(),
            &servers,
            &verification,
            config.upstream_connect_timeout,
        )
        .await
        .map_err(|e| ReadySetError::BadRequest(format!("CDC {e}")))?;
        for (server, error) in &outcome.unreachable {
            warn!(%server, %error, "New CDC server is unreachable; accepted anyway");
        }
        for (server, warning) in &outcome.warnings {
            warn!(%server, %warning, "New CDC server differs from the list");
        }

        // Persist first, so a failed write changes nothing. `previous` holds the lists this
        // controller last saw; the write fails if the Authority holds something else.
        let previous = PersistedUpstreamServers {
            upstream_db_url: config.upstream_servers()?.map(|s| s.raw_list()),
            cdc_db_url: config.cdc_list()?.map(|s| s.raw_list()),
        };
        authority
            .set_cdc_db_url(previous, servers.raw_list())
            .await?;

        Self::apply_cdc_servers(
            inner,
            |config| config.cdc_db_url = servers.into_vec(),
            controller_tx,
            telemetry_sender,
            shutdown_rx,
        )
        .await
    }

    /// Handle an adapter's CHANGE UPSTREAM: load both lists from the Authority, where the adapter
    /// already validated and stored them. With `--cdc-db-url` unset, this changes the CDC list.
    async fn handle_reload_upstream_servers(
        inner: Arc<LeaderHandle>,
        controller_tx: UnboundedSender<ControllerMessage>,
        telemetry_sender: TelemetrySender,
        shutdown_rx: ShutdownReceiver,
    ) -> ReadySetResult<()> {
        let authority = {
            let guard = inner.read().await;
            let Some(leader) = guard.as_ref() else {
                return Err(ReadySetError::NotLeader);
            };
            Arc::clone(&leader.authority)
        };
        let Some(stored) = authority.load_upstream_servers().await? else {
            return Ok(());
        };
        let parse = |list: Option<RedactedString>| -> ReadySetResult<Vec<UpstreamServer>> {
            // Avoid including the parse error in the message as it may contain credentials.
            Ok(list
                .map(|list| list.parse::<database_utils::UpstreamServers>())
                .transpose()
                .map_err(|_| internal_err!("invalid upstream server list in the Authority"))?
                .map(database_utils::UpstreamServers::into_vec)
                .unwrap_or_default())
        };
        let upstream = parse(stored.upstream_db_url)?;
        let cdc = parse(stored.cdc_db_url)?;

        Self::apply_cdc_servers(
            inner,
            |config| {
                config.upstream_db_url = upstream;
                config.cdc_db_url = cdc;
            },
            controller_tx,
            telemetry_sender,
            shutdown_rx,
        )
        .await
    }

    /// Apply `update` to the leader's replicator config and point replication at the resulting
    /// CDC list. A replication channel restarts only if its current server left the list.
    async fn apply_cdc_servers(
        inner: Arc<LeaderHandle>,
        update: impl FnOnce(&mut UpstreamConfig),
        controller_tx: UnboundedSender<ControllerMessage>,
        telemetry_sender: TelemetrySender,
        shutdown_rx: ShutdownReceiver,
    ) -> ReadySetResult<()> {
        // Re-read the active servers under the lock, in case a failover ran meanwhile.
        let restart: Vec<_> = {
            let mut guard = inner.write().await;
            let Some(leader) = guard.as_mut() else {
                return Err(ReadySetError::NotLeader);
            };
            update(&mut leader.replicator_config);
            let Ok(servers) = leader.replicator_config.cdc_servers() else {
                // No upstream configured; there is nothing to replicate from.
                return Ok(());
            };
            info!(servers = %servers.displays().join(", "), "CDC server list changed");
            let restart = leader
                .replication_channels
                .iter()
                .filter(|(_, channel)| {
                    channel
                        .active_cdc_server()
                        .is_some_and(|active| servers.position(&active).is_none())
                })
                .map(|(catalog, _)| catalog.clone())
                .collect();
            *leader
                .cdc_server_list
                .write()
                .unwrap_or_else(|e| e.into_inner()) = Some(servers);
            restart
        };

        if !restart.is_empty() {
            info!("The active CDC server left the list; restarting replication on the new list");
            Self::stop_channels(Arc::clone(&inner), restart.clone()).await?;
            Self::start_channels(inner, restart, controller_tx, telemetry_sender, shutdown_rx)
                .await?;
        }
        Ok(())
    }

    async fn maybe_recreate_caches(&mut self) -> ReadySetResult<()> {
        if let Some(ref caches) = self.cache_ddl {
            if caches.is_empty() {
                debug!("No caches to create");
                return Ok(());
            }

            let mut restored = 0;
            for changelist in self.cache_ddl_changelists(caches.clone()).await? {
                let mut guard = self.inner.write().await;
                if let Some(ref mut inner) = *guard {
                    let restore = || async {
                        let mut changelist = changelist.clone();
                        let mut writer = inner.dataflow_state_handle.write().await;
                        let ds = writer.as_mut();
                        changelist = changelist.with_schema_generation(ds.schema_generation());
                        ds.extend_recipe(changelist.into(), false, None).await?;
                        ReadySetResult::Ok(writer)
                    };
                    let result = match restore().await {
                        Err(error) if error.is_transient() => retry_with_exponential_backoff!(
                            restore,
                            retries: 5,
                            delay: 250,
                            backoff: 2,
                        ),
                        result => result,
                    };
                    match result {
                        Ok(writer) => {
                            inner
                                .dataflow_state_handle
                                .commit(writer, &self.authority)
                                .await?;
                            restored += 1;
                        }
                        Err(error) => error!(%error, "Failed to restore a cache!"),
                    }
                } else {
                    return Err(ReadySetError::NotLeader);
                }
            }
            info!("Successfully restored {restored} caches");

            self.cache_ddl = None;
        }
        Ok(())
    }

    /// Converts persisted cache DDL requests, in order, into a [`ChangeList`] each. A request that
    /// no longer parses is logged and skipped.
    async fn cache_ddl_changelists(
        &self,
        ddl_reqs: Vec<CacheDDLRequest>,
    ) -> ReadySetResult<Vec<ChangeList>> {
        let (adapter_rewrite_params, schema_catalog, dialect) =
            if let Some(ref inner) = *self.inner.read().await {
                let ds = inner.dataflow_state_handle.read().await;
                (
                    ds.recipe.adapter_rewrite_params(),
                    Arc::new(ds.recipe.schema_catalog(ds.schema_generation())),
                    ds.recipe.dialect(),
                )
            } else {
                return Err(ReadySetError::NotLeader);
            };
        let url_database: Option<SqlIdentifier> = self
            .config
            .replicator_config
            .preferred_cdc_url()
            .ok()
            .and_then(|url| url.connection_db_name().map(Into::into));

        Ok(ddl_reqs
            .into_iter()
            .filter_map(|ddl_req| {
                // The upstream may have been upgraded since the request was saved, so the cache
                // uses its current version.
                let ddl_req = CacheDDLRequest { dialect, ..ddl_req };
                let rewrite_context = schema_catalog::RewriteContext::new(
                    ddl_req.dialect,
                    schema_catalog.clone(),
                    ddl_req.schema_search_path.clone(),
                    ddl_req.catalog.clone(),
                )
                .with_url_database(url_database.clone());
                match Change::from_cache_ddl_request(
                    &ddl_req,
                    adapter_rewrite_params,
                    &rewrite_context,
                    self.parsing_preset,
                    Some(rewrite_context.schema_generation()),
                ) {
                    Ok(change) => Some(ChangeList {
                        changes: vec![change],
                        schema_search_path: ddl_req.schema_search_path,
                        catalog: ddl_req.catalog,
                        dialect: ddl_req.dialect,
                    }),
                    Err(error) => {
                        error!(%error, "Failed to re-parse change");
                        None
                    }
                }
            })
            .collect())
    }
}

/// Drains worker-reported domain-exit notifications and forwards each one to
/// [`Leader::handle_failed_domain`]. Workers report only exits of the domain instances they still
/// run, so a domain the controller killed or replaced never reaches it.
///
/// Runs in its own task so it is never starved by long-running work in the controller's main
/// `select!` loop (notably `maybe_recreate_caches`, which performs multiple migrations
/// back-to-back). [`Leader::handle_failed_domain`] internally `tokio::spawn`s its body and
/// returns near-instantly, so each iteration is O(1) work plus the spawn.
///
/// `LeaderHandle::read()` is held across `handle_failed_domain(...).await` for the duration
/// of that synchronous prefix. The codebase's leader-election write (`LeaderHandle::replace`)
/// blocks if a reader is active; readers here drop their guard within one iteration so
/// writer starvation is bounded by per-iteration cost.
///
/// Exits cleanly on shutdown, or when all senders are dropped (process tear-down).
async fn domain_exited_consumer(
    mut rx: UnboundedReceiver<DomainIndex>,
    leader: Arc<LeaderHandle>,
    mut shutdown_rx: ShutdownReceiver,
) {
    loop {
        select! {
            _ = shutdown_rx.recv() => {
                debug!("domain_exited_consumer shutting down");
                return;
            }
            msg = rx.recv() => {
                let Some(addr) = msg else {
                    debug!("domain_exited_consumer exiting: all senders dropped");
                    return;
                };
                let guard = leader.read().await;
                let Some(leader) = guard.as_ref() else {
                    warn!(%addr, "Dropping domain-exit notification: no leader");
                    continue;
                };
                // `handle_failed_domain` spawns its body and returns near-instantly. The
                // `Err` arm is currently unreachable (the synchronous prefix can't fail)
                // but is kept defensive — errors from the spawned body flow through
                // `background_task_failed` independently.
                if let Err(error) = leader.handle_failed_domain(addr).await {
                    error!(%error, %addr, "Failed to dispatch domain-exit handler");
                }
            }
        }
    }
}

/// Parse a persisted schema catalog entry into changes that put its table or view in the entry's
/// catalog. A view's definition is left as it was persisted.
fn schema_catalog_entry_changes(
    entry: SchemaCatalogEntry,
    dialect: Dialect,
) -> ReadySetResult<Vec<Change>> {
    let mut changes = ChangeList::from_strings(vec![entry.unparsed_stmt], dialect)?.changes;
    if let Some(catalog) = &entry.catalog {
        for change in &mut changes {
            match change {
                Change::CreateTable { statement, .. } => {
                    statement.set_catalog(catalog);
                }
                Change::CreateView(stmt) => stmt.name.catalog = Some(catalog.clone()),
                _ => internal!("Schema catalog entry is not CREATE TABLE or CREATE VIEW"),
            }
        }
    }
    Ok(changes)
}

/// Manages this authority's leader election state and sends update
/// along `event_tx` when the state changes.
struct AuthorityLeaderElectionState {
    event_tx: Sender<AuthorityUpdate>,
    authority: Arc<Authority>,
    descriptor: ControllerDescriptor,
    config: Config,
    /// True if we are eligible to become the leader.
    leader_eligible: bool,
    /// True if we are the current leader.
    is_leader: bool,
    /// Whether or not to treat failed writes to base nodes as no-ops
    permissive_writes: bool,
    /// Explicit dialect to use when creating ControllerState
    dialect: Option<Dialect>,
}

impl AuthorityLeaderElectionState {
    fn new(
        event_tx: Sender<AuthorityUpdate>,
        authority: Arc<Authority>,
        descriptor: ControllerDescriptor,
        permissive_writes: bool,
        config: Config,
        leader_eligible: bool,
        dialect: Option<Dialect>,
    ) -> Self {
        Self {
            event_tx,
            authority,
            descriptor,
            config,
            leader_eligible,
            is_leader: false,
            permissive_writes,
            dialect,
        }
    }

    fn is_leader(&self) -> bool {
        self.is_leader
    }

    /// Replays the persisted schema catalog into a freshly-created `ControllerState` so the
    /// recipe has tables and views by the time cache regeneration runs at `SnapshotDone`.
    /// Without this, a controller-state wipe leaves the recipe empty and cache compilation
    /// fails unless an upstream resnapshot redelivers the schema.
    ///
    /// Returns an error if the catalog cannot be read, parsed, or applied. The caller should
    /// react by forcing a fresh upstream resnapshot.
    async fn replay_persisted_schema_catalog(
        authority: &Arc<Authority>,
        state: &mut ControllerState,
    ) -> ReadySetResult<()> {
        let custom_types = authority.custom_types().await?;
        let non_replicated = authority.non_replicated_relations().await?;
        let ddl_entries = authority.schema_catalog_entries().await?;
        if custom_types.is_empty() && non_replicated.is_empty() && ddl_entries.is_empty() {
            return Ok(());
        }

        let dialect = state.dataflow_state.recipe.dialect();
        // Changes grouped by the search path they are applied with. Tables have an empty search
        // path, so they are applied before views.
        let mut changes: BTreeMap<Vec<SqlIdentifier>, Vec<Change>> = BTreeMap::new();
        let unqualified = changes.entry(Vec::new()).or_default();

        // Custom types first; table DDL may reference them.
        for entry in custom_types {
            unqualified.push(Change::CreateType {
                name: entry.name,
                ty: entry.ty,
            });
        }
        for relation in non_replicated {
            unqualified.push(Change::AddNonReplicatedRelation(relation));
        }
        for entry in ddl_entries {
            let schema_search_path = entry.schema_search_path.clone();
            changes
                .entry(schema_search_path)
                .or_default()
                .extend(schema_catalog_entry_changes(entry, dialect)?);
        }

        let mut n_changes = 0;
        for (schema_search_path, changes) in changes {
            n_changes += changes.len();
            let changelist = ChangeList::from_changes(changes, dialect)
                .with_schema_search_path(schema_search_path);
            state
                .dataflow_state
                .extend_recipe(changelist.into(), false, None)
                .await?;
        }
        info!(n_changes, "Replayed persisted schema catalog");
        Ok(())
    }

    /// Return the stored catalogs replicated in addition to the URL's catalog, storing
    /// `--replication-databases` if none are stored yet. Without replication, return none and
    /// leave the stored value alone.
    async fn replication_catalogs(&self) -> ReadySetResult<Vec<String>> {
        let config = &self.config.replicator_config;
        if !config.replication_enabled {
            return Ok(Vec::new());
        }
        let stored = self
            .authority
            .load_or_init_replication_catalogs(config.replication_catalogs.clone())
            .await?;
        if BTreeSet::from_iter(&stored) != BTreeSet::from_iter(&config.replication_catalogs) {
            warn!(
                ?stored,
                "Using the replicated databases stored in the Authority; \
                 --replication-databases is ignored after the first start"
            );
        }
        Ok(stored)
    }

    async fn update_leader_state(&mut self) -> ReadySetResult<()> {
        let mut should_attempt_leader_election = false;
        match self.authority.try_get_leader().await? {
            // The leader has changed, inform the worker.
            GetLeaderResult::NewLeader(payload) => {
                self.is_leader = false;
                let authority_update = AuthorityUpdate::LeaderChange(payload);
                self.event_tx
                    .send(authority_update)
                    .await
                    .map_err(|_| internal_err!("send failed"))?;
            }

            GetLeaderResult::NoLeader if self.leader_eligible => {
                should_attempt_leader_election = true;
            }
            _ => {}
        }

        if should_attempt_leader_election {
            // If we fail to become the leader restart, go back to checking for a new leader.
            if self
                .authority
                .become_leader(self.descriptor.clone())
                .await?
                .is_none()
            {
                return Ok(());
            }

            // Build a fresh ControllerState from authority-persisted inputs. The previously
            // persisted ControllerState is intentionally not consulted: the inputs needed at
            // startup are config (from CLI), schema replication offsets, schema catalog
            // (tables, views, custom types, non-replicated markers), and cache DDL. The
            // dataflow graph is regenerated from these on every leader election.
            let schema_replication_offset = self
                .authority
                .schema_replication_offset()
                .await
                .unwrap_or_default();
            let catalog_schema_replication_offsets = self
                .authority
                .catalog_schema_replication_offsets()
                .await
                .unwrap_or_default();
            let mut state =
                ControllerState::new(self.config.clone(), self.permissive_writes, self.dialect);
            state
                .dataflow_state
                .set_schema_replication_offset(None, schema_replication_offset);
            for (catalog, offset) in catalog_schema_replication_offsets {
                state
                    .dataflow_state
                    .set_schema_replication_offset(Some(catalog), Some(offset));
            }
            if let Err(error) =
                Self::replay_persisted_schema_catalog(&self.authority, &mut state).await
            {
                warn!(
                    %error,
                    "Schema catalog replay failed; forcing upstream resnapshot"
                );
                state.dataflow_state.clear_schema_replication_offsets();
            }
            let cache_ddl = match self.authority.cache_ddl_requests().await? {
                res if res.is_empty() => None,
                res => Some(res),
            };
            let replication_catalogs = self.replication_catalogs().await?;

            // Notify our worker that we have won the leader election.
            self.event_tx
                .send(AuthorityUpdate::WonLeaderElection(LeaderElectionResults {
                    controller_state: state,
                    cache_ddl,
                    replication_catalogs,
                }))
                .await
                .map_err(|_| internal_err!("failed to announce who won leader election"))?;

            self.is_leader = true;
        }

        Ok(())
    }
}

/// Manages this authority's leader worker state and sends update
/// along `event_tx` when the state changes.
struct AuthorityWorkerState {
    event_tx: Sender<AuthorityUpdate>,
    authority: Arc<Authority>,
    descriptor: WorkerDescriptor,
    worker_id: Option<WorkerId>,
    active_workers: HashMap<WorkerId, WorkerDescriptor>,
}

impl AuthorityWorkerState {
    fn new(
        event_tx: Sender<AuthorityUpdate>,
        authority: Arc<Authority>,
        descriptor: WorkerDescriptor,
    ) -> Self {
        Self {
            event_tx,
            authority,
            descriptor,
            worker_id: None,
            active_workers: HashMap::new(),
        }
    }

    async fn register(&mut self) -> ReadySetResult<()> {
        self.worker_id = self
            .authority
            .register_worker(self.descriptor.clone())
            .await?;
        Ok(())
    }

    async fn heartbeat(&self) -> ReadySetResult<AuthorityWorkerHeartbeatResponse> {
        if let Some(id) = &self.worker_id {
            return self.authority.worker_heartbeat(id.clone()).await;
        }

        Ok(AuthorityWorkerHeartbeatResponse::Failed)
    }

    fn clear_active_workers(&mut self) {
        self.active_workers.clear();
    }

    async fn update_worker_state(&mut self) -> anyhow::Result<()> {
        // Retrieve the worker ids of current workers.
        let workers = self.authority.get_workers().await?;

        let failed_workers: Vec<_> = self
            .active_workers
            .keys()
            .filter_map(|w| {
                if !workers.contains(w) {
                    Some(w.clone())
                } else {
                    None
                }
            })
            .collect();

        // Get the descriptors of the failed workers, removing them
        // from the active worker set.
        let failed_descriptors: Vec<_> = failed_workers
            .iter()
            .map(|w| {
                // The key was just pulled from the map above.
                #[allow(clippy::unwrap_used)]
                self.active_workers.remove(w).unwrap()
            })
            .collect();

        if !failed_descriptors.is_empty() {
            self.event_tx
                .send(AuthorityUpdate::FailedWorkers(failed_descriptors))
                .await
                .map_err(|_| format_err!("failed to announce failed workers"))?;
        }

        let new_workers = workers
            .into_iter()
            .filter(|w| !self.active_workers.contains_key(w))
            .collect();

        // Get the descriptors of the new workers, adding them to the
        // active workers set.
        let new_descriptor_map = self.authority.worker_data(new_workers).await?;
        let new_descriptors: Vec<WorkerDescriptor> = new_descriptor_map.values().cloned().collect();
        self.active_workers.extend(new_descriptor_map);

        if !new_descriptors.is_empty() {
            self.event_tx
                .send(AuthorityUpdate::NewWorkers(new_descriptors))
                .await
                .map_err(|_| format_err!("failed to announce new workers"))?;
        }

        Ok(())
    }
}

async fn authority_inner(
    event_tx: Sender<AuthorityUpdate>,
    authority: Arc<Authority>,
    descriptor: ControllerDescriptor,
    worker_descriptor: WorkerDescriptor,
    config: Config,
    permissive_writes: bool,
    dialect: Option<Dialect>,
) -> anyhow::Result<()> {
    authority.init().await?;

    let mut leader_election_state = AuthorityLeaderElectionState::new(
        event_tx.clone(),
        authority.clone(),
        descriptor,
        permissive_writes,
        config,
        worker_descriptor.leader_eligible,
        dialect,
    );

    let mut worker_state =
        AuthorityWorkerState::new(event_tx, authority.clone(), worker_descriptor);

    // Register the current server as a worker in the system.
    worker_state
        .register()
        .await
        .context("Registering worker")?;

    let mut last_leader_state = false;
    loop {
        leader_election_state
            .update_leader_state()
            .await
            .context("Updating leader state")?;
        if let AuthorityWorkerHeartbeatResponse::Failed = worker_state.heartbeat().await? {
            anyhow::bail!("This node is considered failed");
        }

        let is_leader = leader_election_state.is_leader();
        let became_leader = !last_leader_state && is_leader;
        last_leader_state = is_leader;

        // Reset the set of workers in the worker state, as we want to propagate
        // all the workers to a new leader. Technically, since we only update
        // worker state when we are the leader, the active workers list will
        // be empty. However, this guards against an insidious bug in a future
        // where a node can become the leader, lose leadership, and then regain
        // it.
        if became_leader {
            worker_state.clear_active_workers();
        }

        if is_leader {
            worker_state
                .update_worker_state()
                .await
                .context("Updating worker state")?;
        }

        tokio::time::sleep(LEADER_STATE_CHECK_INTERVAL).await;
    }
}

pub(crate) async fn authority_runner(
    event_tx: Sender<AuthorityUpdate>,
    authority: Arc<Authority>,
    descriptor: ControllerDescriptor,
    worker_descriptor: WorkerDescriptor,
    config: Config,
    permissive_writes: bool,
    dialect: Option<Dialect>,
    mut shutdown_rx: ShutdownReceiver,
) -> anyhow::Result<()> {
    tokio::select! {
        result = authority_inner(
            event_tx.clone(),
            authority,
            descriptor,
            worker_descriptor,
            config,
            permissive_writes,
            dialect,
        ) => if let Err(e) = result
        {
            if shutdown_rx.signal_received() {
                // If we've encountered an error but the shutdown signal has been received, the
                // error probably occurred because the server is shutting down
                info!("Authority runner shutting down after shutdown signal received");
            } else {
                let _ = event_tx.send(AuthorityUpdate::AuthorityError(e)).await;
                anyhow::bail!("Authority runner failed");
            }
        },
        _ = shutdown_rx.recv() => {
            info!("Authority runner shutting down after shutdown signal received");
        }
    }
    Ok(())
}

/// Handle failover-related requests that must be processed WITHOUT holding the Leader read lock.
///
/// These requests send a [`AdminCommand`] via the command channel and await the result.
/// The controller event loop handlers need a write lock on Leader to manage the replicator task,
/// so we must not hold any read lock while waiting for the response.
///
/// Returns `Some(result)` if the request was handled, `None` if it's not a failover request.
async fn handle_failover_request(
    method: &Method,
    path: &str,
    body: &Bytes,
    command_tx: &UnboundedSender<AdminCommand>,
) -> Option<ReadySetResult<Vec<u8>>> {
    if *method != Method::POST {
        return None;
    }
    let (response, rx) = tokio::sync::oneshot::channel();
    let command = match path {
        "/stop_replication" => bincode::deserialize(body)
            .map(|channel| AdminCommand::StopReplication { channel, response }),
        "/start_replication" => bincode::deserialize(body)
            .map(|channel| AdminCommand::StartReplication { channel, response }),
        "/set_replication_position" => bincode::deserialize(body).map(|(position, channel)| {
            AdminCommand::SetReplicationPosition {
                position,
                channel,
                response,
            }
        }),
        "/reload_upstream_servers" => Ok(AdminCommand::ReloadUpstreamServers(response)),
        "/change_cdc_url" => {
            bincode::deserialize(body).map(|url| AdminCommand::ChangeCdcUrl { url, response })
        }
        "/add_replication_catalogs" => bincode::deserialize(body)
            .map(|catalogs| AdminCommand::AddReplicationCatalogs { catalogs, response }),
        "/drop_replication_catalogs" => bincode::deserialize(body)
            .map(|catalogs| AdminCommand::DropReplicationCatalogs { catalogs, response }),
        _ => return None,
    };

    Some(match command {
        Ok(command) => send_admin_command(command_tx, command, rx).await,
        Err(error) => Err(error.into()),
    })
}

/// Send `command` to the controller event loop and await its response on `rx`.
async fn send_admin_command(
    command_tx: &UnboundedSender<AdminCommand>,
    command: AdminCommand,
    rx: tokio::sync::oneshot::Receiver<ReadySetResult<()>>,
) -> ReadySetResult<Vec<u8>> {
    command_tx
        .send(command)
        .map_err(|_| internal_err!("controller channel closed"))?;
    tokio::time::timeout(FAILOVER_RESPONSE_TIMEOUT, rx)
        .await
        .map_err(|_| internal_err!("failover command timed out"))?
        .map_err(|_| internal_err!("controller dropped"))??;
    Ok(bincode::serialize(&())?)
}

/// Waits for the replicator to apply the writes named in `body`, a serialized
/// `(WritePosition, Duration)` of the writes and the longest time to wait. Answers with the
/// `WriteWait` that ended the wait.
async fn wait_for_write(body: &Bytes, write_watermark: &WriteWatermark) -> ReadySetResult<Vec<u8>> {
    let (position, timeout): (WritePosition, Duration) = bincode::deserialize(body)?;
    Ok(bincode::serialize(
        &write_watermark.wait_for(&position, timeout).await,
    )?)
}

/// Waits until every cache over the tables named in `body`, a serialized `Vec<Relation>`, has
/// applied the writes those tables have acknowledged. The Leader and the dataflow state are
/// locked only while the barrier starts, so a slow domain holds up no migration.
async fn write_barrier(
    body: &Bytes,
    leader_handle: &LeaderHandle,
) -> Result<ReadySetResult<Vec<u8>>, ReadySetError> {
    let tables: Vec<Relation> = match bincode::deserialize(body) {
        Ok(tables) => tables,
        Err(error) => return Ok(Err(error.into())),
    };
    let barrier = {
        let leader = leader_handle.read().await;
        let leader = leader.as_ref().ok_or(ReadySetError::NotLeader)?;
        let barrier = (leader.dataflow_state_handle.read().await).write_barrier(&tables);
        barrier
    };
    Ok(async { Ok(bincode::serialize(&barrier?.await?)?) }.await)
}

async fn handle_controller_request(
    req: ControllerRequest,
    authority: Arc<Authority>,
    leader_handle: Arc<LeaderHandle>,
    command_tx: UnboundedSender<AdminCommand>,
    write_watermark: WriteWatermark,
    leader_ready: bool,
    maintenance_mode: bool,
) {
    let ControllerRequest {
        method,
        path,
        query,
        body,
        reply_tx,
    } = req;

    let request_start = Instant::now();
    let ret: Result<Result<Vec<u8>, Vec<u8>>, StatusCode> = {
        // Failover commands must be handled WITHOUT holding the Leader read lock,
        // because the controller event loop handlers need a write lock on Leader.
        // Holding the read lock here while awaiting the oneshot would deadlock.
        let resp = if let Some(result) =
            handle_failover_request(&method, &path, &body, &command_tx).await
        {
            Ok(result)
        } else if (&method, path.as_str()) == (&Method::POST, "/wait_for_write") {
            // Check leadership under the Leader read lock, then release it: the wait can last as
            // long as the caller's timeout.
            let is_leader = leader_handle.read().await.is_some();
            if is_leader {
                Ok(wait_for_write(&body, &write_watermark).await)
            } else {
                Err(ReadySetError::NotLeader)
            }
        } else if (&method, path.as_str()) == (&Method::POST, "/write_barrier") {
            write_barrier(&body, &leader_handle).await
        } else {
            let guard = leader_handle.read().await;
            if let Some(ref ci) = *guard {
                Ok(ci
                    .external_request(
                        method.clone(),
                        path.as_ref(),
                        query,
                        body,
                        &authority,
                        leader_ready,
                        maintenance_mode,
                    )
                    .await)
            } else {
                Err(ReadySetError::NotLeader)
            }
        };

        match resp {
            Ok(Ok(r)) => Ok(Ok(r)),
            Ok(Err(ReadySetError::UnknownEndpoint)) => Err(StatusCode::NOT_FOUND),
            // something else failed:
            Err(ReadySetError::NotLeader) => Err(StatusCode::SERVICE_UNAVAILABLE),
            Ok(Err(e)) | Err(e) => Ok(Err(bincode::serialize(&e)
                .expect("Bincode serialization of ReadySetError should not fail"))),
        }
    };

    counter!(
        metric::CONTROLLER_RPC_OVERALL_TIME,
        "path" => path.clone()
    )
    .increment(request_start.elapsed().as_micros() as u64);

    histogram!(
        metric::CONTROLLER_RPC_REQUEST_TIME,
        "path" => path.clone()
    )
    .record(request_start.elapsed().as_micros() as f64);

    if reply_tx.send(ret).is_err() {
        warn!(%method, %path, "client hung up");
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::{HashMap, HashSet};
    use std::time::Duration;

    use petgraph::visit::IntoNodeReferences;

    use dataflow::DomainIndex;
    use readyset_client::consensus::SchemaCatalogEntry;
    use readyset_client::debug::info::KeyCount;
    use readyset_client::recipe::changelist::{Change, ChangeList};
    use readyset_client::{PersistencePoint, TableOperation, TableStatus, ViewCreateRequest};
    use readyset_data::Dialect as DataDialect;
    use readyset_sql::ast::{NonReplicatedRelation, NotReplicatedReason, Relation};
    use readyset_sql::Dialect;
    use readyset_sql_parsing::parse_create_table;
    use readyset_sql_parsing::parse_select;
    use readyset_util::eventually;
    use replication_offset::postgres::{Lsn, PostgresPosition};
    use replication_offset::{ReplicationOffset, WritePosition, WriteWait};
    use replicators::write_watermark::WriteWatermark;
    use replicators::MySqlPosition;

    use super::{schema_catalog_entry_changes, wait_for_write};
    use crate::integration_utils::{get_persistence_params, start_simple};
    use crate::Builder;

    #[tokio::test(flavor = "multi_thread")]
    async fn remove_query() {
        let (mut noria, shutdown_tx) = start_simple("remove_query").await;
        eventually! {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec![
                            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);",
                            "CREATE CACHE test_query FROM SELECT * FROM users;",
                        ],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap(),
                )
                .await
                .is_ok()
        }

        let queries = noria.views().await.unwrap();
        assert!(queries.contains_key(&"test_query".into()));

        noria.remove_query(&"test_query".into()).await.unwrap();

        let queries = noria.views().await.unwrap();
        assert!(!queries.contains_key(&"test_query".into()));

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn remove_all_queries() {
        let (mut noria, shutdown_tx) = start_simple("remove_all_queries").await;
        eventually! {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec![
                            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);",
                            "CREATE CACHE q1 FROM SELECT id FROM users;",
                            "CREATE CACHE q2 FROM SELECT name FROM users where id = ?;",
                        ],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap(),
                )
                .await
                .is_ok()
        }

        let queries = noria.views().await.unwrap();
        assert!(queries.contains_key(&"q1".into()));
        assert!(queries.contains_key(&"q2".into()));

        noria.remove_all_queries().await.unwrap();

        let queries = noria.views().await.unwrap();
        assert!(queries.is_empty());

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn replication_offsets() {
        let (mut noria, shutdown_tx) = start_simple("all_tables").await;

        let offset = ReplicationOffset::MySql(
            MySqlPosition::from_file_name_and_position("binlog.00001".to_owned(), 1).unwrap(),
        );

        noria
            .set_schema_replication_offset(None, Some(&offset))
            .await
            .unwrap();
        eventually! {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec![
                            "CREATE TABLE t1 (id int);",
                            "CREATE TABLE t2 (id int);",
                            "CREATE TABLE t3 (id int);",
                        ],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap(),
                )
                .await
                .is_ok()
        }

        let mut t1 = noria.table("t1").await.unwrap();
        let mut t2 = noria.table("t2").await.unwrap();

        t1.set_replication_offset(ReplicationOffset::MySql(
            MySqlPosition::from_file_name_and_position("binlog.00001".to_owned(), 2).unwrap(),
        ))
        .await
        .unwrap();

        t2.set_replication_offset(ReplicationOffset::MySql(
            MySqlPosition::from_file_name_and_position("binlog.00001".to_owned(), 3).unwrap(),
        ))
        .await
        .unwrap();

        let offsets = noria.replication_offsets(None).await.unwrap();

        let mysql_pos: MySqlPosition = offsets.schema.unwrap().try_into().unwrap();
        assert_eq!(mysql_pos.position, 1);

        let mysql_pos: MySqlPosition = offsets.tables[&"t1".into()]
            .as_ref()
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(mysql_pos.position, 2);

        let mysql_pos: MySqlPosition = offsets.tables[&"t2".into()]
            .as_ref()
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(mysql_pos.position, 3);

        assert_eq!(offsets.tables[&"t3".into()], None);

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn replication_offsets_by_catalog() {
        readyset_tracing::init_test_logging();
        let mut builder = Builder::for_tests();
        builder.set_dialect(Dialect::PostgreSQL);
        builder.set_persistence(get_persistence_params("replication_offsets_by_catalog"));
        let (mut noria, shutdown_tx) = builder.start_local().await.unwrap();

        let t1 =
            parse_create_table(Dialect::PostgreSQL, "CREATE TABLE public.t1 (id int);").unwrap();
        let mut t2 =
            parse_create_table(Dialect::PostgreSQL, "CREATE TABLE public.t2 (id int);").unwrap();
        t2.table.catalog = Some("db2".into());
        let (t1_name, t2_name) = (t1.table.clone(), t2.table.clone());
        let t1_offset = ReplicationOffset::from(PostgresPosition::commit_start(0x200.into()));
        let t2_offset = ReplicationOffset::from(PostgresPosition::commit_start(0x100.into()));
        eventually! {
            noria
                .extend_recipe_with_offset(
                    ChangeList::from_changes(
                        vec![Change::CreateTable { statement: t1.clone(), pg_meta: None }],
                        DataDialect::DEFAULT_POSTGRESQL,
                    ),
                    None,
                    &t1_offset,
                    false,
                )
                .await
                .is_ok()
        }
        // db2's DDL is applied even though its offset is below db1's.
        noria
            .extend_recipe_with_offset(
                ChangeList::from_changes(
                    vec![Change::CreateTable {
                        statement: t2,
                        pg_meta: None,
                    }],
                    DataDialect::DEFAULT_POSTGRESQL,
                ),
                Some("db2".into()),
                &t2_offset,
                false,
            )
            .await
            .unwrap();

        let mut table = noria.table(t1_name.clone()).await.unwrap();
        table
            .set_replication_offset(t1_offset.clone())
            .await
            .unwrap();
        let mut table = noria.table(t2_name.clone()).await.unwrap();
        table
            .set_replication_offset(t2_offset.clone())
            .await
            .unwrap();

        let offsets = noria.replication_offsets(None).await.unwrap();
        assert_eq!(offsets.schema.as_ref(), Some(&t1_offset));
        assert_eq!(offsets.tables, HashMap::from([(t1_name, Some(t1_offset))]));
        let offsets = noria.replication_offsets(Some("db2".into())).await.unwrap();
        assert_eq!(offsets.schema.as_ref(), Some(&t2_offset));
        assert_eq!(offsets.tables, HashMap::from([(t2_name, Some(t2_offset))]));

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn replication_catalogs() {
        let mut builder = Builder::for_tests();
        builder.set_dialect(Dialect::PostgreSQL);
        builder.set_replication_catalogs(vec!["db2".into()]);
        let (mut noria, shutdown_tx) = builder.start_local().await.unwrap();

        eventually!(noria.replication_catalogs().await.ok() == Some(vec!["db2".to_owned()]));

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn key_count_rpc() {
        let (mut noria, shutdown_tx) = start_simple("all_tables").await;

        eventually! {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec![
                            "CREATE TABLE key_count_test (id INT PRIMARY KEY, stuff TEXT);",
                            "CREATE CACHE q1 FROM SELECT * FROM key_count_test;",
                        ],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap(),
                )
                .await
                .is_ok()
        }

        let mut table = noria.table("key_count_test").await.unwrap();
        // The table only contains the local index, so we use `tables()` to get the global index
        let table_idx = noria.tables().await.unwrap()[&"key_count_test".into()];
        let view_idx = *noria
            .view("q1")
            .await
            .unwrap()
            .into_reader_handle()
            .unwrap()
            .node();

        let key_counts = noria.node_sizes().await.unwrap();

        assert_eq!(
            key_counts[&table_idx].key_count,
            KeyCount::EstimatedRowCount(0)
        );
        assert_eq!(key_counts[&view_idx].key_count, KeyCount::ExactKeyCount(0));

        table.insert(vec![1.into(), "abc".into()]).await.unwrap();

        eventually!(run_test: {
            noria.node_sizes().await
        },
        then_assert: |key_counts| {
            let key_counts = key_counts.unwrap();
            assert_eq!(key_counts[&table_idx].key_count, KeyCount::EstimatedRowCount(1));
            assert_eq!(key_counts[&view_idx].key_count, KeyCount::ExactKeyCount(1));
        });

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn views_info() {
        let (mut noria, shutdown_tx) = start_simple("views_info").await;

        let query1 = parse_select(Dialect::MySQL, "SELECT * FROM t1").unwrap();
        let query2 = parse_select(Dialect::MySQL, "SELECT * FROM t2").unwrap();

        let schema_search_path = vec!["s1".into()];

        let res1 = noria
            .views_info(
                vec![
                    ViewCreateRequest::new(query1.clone(), schema_search_path.clone()),
                    ViewCreateRequest::new(query2.clone(), schema_search_path.clone()),
                ],
                DataDialect::DEFAULT_MYSQL,
            )
            .await
            .unwrap();
        assert_eq!(res1, vec![None, None]);

        eventually! {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec![
                            "CREATE TABLE t1 (x int);",
                            "CREATE CACHE FROM SELECT * FROM t1;",
                        ],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap()
                    .with_schema_search_path(schema_search_path.clone()),
                )
                .await
                .is_ok()
        }

        let res2 = noria
            .views_info(
                vec![
                    ViewCreateRequest::new(query1.clone(), schema_search_path.clone()),
                    ViewCreateRequest::new(query2.clone(), schema_search_path.clone()),
                ],
                DataDialect::DEFAULT_MYSQL,
            )
            .await
            .unwrap();
        assert!(matches!(&res2[..], [Some(_), None]));

        // A syntactically distinct, but semantically equivalent query
        let query1_equivalent = parse_select(Dialect::MySQL, "SELECT x FROM t1").unwrap();
        let res3 = noria
            .views_info(
                vec![ViewCreateRequest::new(
                    query1_equivalent,
                    schema_search_path.clone(),
                )],
                DataDialect::DEFAULT_MYSQL,
            )
            .await
            .unwrap();
        assert!(matches!(&res3[..], &[Some(_)]));

        // A change in schema_search_path that doesn't change the semantics
        let query1_equivalent = parse_select(Dialect::MySQL, "SELECT x FROM t1").unwrap();
        let res3 = noria
            .views_info(
                vec![ViewCreateRequest::new(
                    query1_equivalent,
                    vec!["s2".into(), "s1".into()],
                )],
                DataDialect::DEFAULT_MYSQL,
            )
            .await
            .unwrap();
        assert!(matches!(&res3[..], &[Some(_)]));

        // A change in schema_search_path that *does* change the semantics
        eventually! {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec!["CREATE TABLE s2.t1 (x int)"],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap(),
                )
                .await
                .is_ok()
        }

        let query1_equivalent = parse_select(Dialect::MySQL, "SELECT x FROM t1").unwrap();
        let res3 = noria
            .views_info(
                vec![ViewCreateRequest::new(
                    query1_equivalent,
                    vec!["s2".into(), "s1".into()],
                )],
                DataDialect::DEFAULT_MYSQL,
            )
            .await
            .unwrap();
        assert_eq!(res3, vec![None]);

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn non_replicated_relations() {
        let (mut noria, shutdown_tx) = start_simple("non_replicated_tables").await;
        eventually! {
            noria
                .extend_recipe(ChangeList::from_changes(
                    vec![
                        Change::AddNonReplicatedRelation(NonReplicatedRelation {
                            name: Relation::new(Some("s1".into()), "t".into()),
                            reason: NotReplicatedReason::Default,
                        }),
                        Change::AddNonReplicatedRelation(NonReplicatedRelation {
                            name: Relation::new(Some("s2".into()), "t".into()),
                            reason: NotReplicatedReason::Default,
                        }),
                    ],
                    DataDialect::DEFAULT_MYSQL,
                ))
                .await
                .is_ok()
        }

        let rels = noria.non_replicated_relations().await.unwrap();

        let expected = vec![
            (NonReplicatedRelation {
                name: Relation::new(Some("s1".into()), "t".into()),
                reason: NotReplicatedReason::Default,
            }),
            (NonReplicatedRelation {
                name: Relation::new(Some("s2".into()), "t".into()),
                reason: NotReplicatedReason::Default,
            }),
        ]
        .into_iter()
        .collect();
        assert_eq!(rels, expected);

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn table_statuses() {
        let (mut noria, shutdown_tx) = start_simple("table_status").await;
        eventually! {
            noria
                .extend_recipe(ChangeList::from_changes(
                    vec![
                        Change::AddNonReplicatedRelation(NonReplicatedRelation {
                            name: Relation::new(Some("s1".into()), "t".into()),
                            reason: NotReplicatedReason::Configuration,
                        }),
                        Change::CreateTable {
                            statement: parse_create_table(
                                Dialect::MySQL,
                                "CREATE TABLE s2.snapshotting_t (x int);",
                            )
                            .unwrap(),
                            pg_meta: None,
                        },
                        Change::CreateTable {
                            statement: parse_create_table(
                                Dialect::MySQL,
                                "CREATE TABLE s2.snapshotted_t (x int);",
                            )
                            .unwrap(),
                            pg_meta: None,
                        },
                    ],
                    DataDialect::DEFAULT_MYSQL,
                ))
                .await
                .is_ok()
        }

        noria
            .table(Relation::new(Some("s2".into()), "snapshotting_t".into()))
            .await
            .unwrap()
            .set_snapshot_mode(true)
            .await
            .unwrap();

        let mut snapshotted = noria
            .table(Relation::new(Some("s2".into()), "snapshotted_t".into()))
            .await
            .unwrap();
        snapshotted.set_snapshot_mode(false).await.unwrap();
        snapshotted
            .set_replication_offset(ReplicationOffset::MySql(
                MySqlPosition::from_file_name_and_position("log.00001".into(), 1).unwrap(),
            ))
            .await
            .unwrap();

        let res = noria.table_statuses(false).await.unwrap();
        assert_matches!(
            res.get(&Relation::new(Some("s2".into()), "snapshotting_t".into())),
            Some(TableStatus::Snapshotting(..))
        );
        assert_matches!(
            res.get(&Relation::new(Some("s2".into()), "snapshotted_t".into())),
            Some(TableStatus::Online | TableStatus::Compacting(..))
        );

        let res = noria.table_statuses(true).await.unwrap();
        assert_matches!(
            res.get(&Relation::new(Some("s1".into()), "t".into())),
            Some(TableStatus::NotReplicated(
                NotReplicatedReason::Configuration
            ))
        );
        assert_matches!(
            res.get(&Relation::new(Some("s2".into()), "snapshotting_t".into())),
            Some(TableStatus::Snapshotting(..))
        );
        assert_matches!(
            res.get(&Relation::new(Some("s2".into()), "snapshotted_t".into())),
            Some(TableStatus::Online | TableStatus::Compacting(..))
        );

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn domains() {
        let (mut noria, shutdown_tx) = start_simple("domains").await;
        eventually! {
            noria
                .extend_recipe(ChangeList::from_change(
                    Change::CreateTable {
                        statement: parse_create_table(Dialect::MySQL, "CREATE TABLE t1 (x int);")
                            .unwrap(),
                        pg_meta: None,
                    },
                    DataDialect::DEFAULT_MYSQL,
                ))
                .await
                .is_ok()
        }

        let res = noria.domains().await.unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(
            res.keys().copied().collect::<Vec<_>>(),
            vec![DomainIndex::from(0)]
        );

        shutdown_tx.shutdown().await;
    }

    async fn apply_sql(noria: &mut crate::Handle, sqls: Vec<&str>) {
        noria
            .extend_recipe(ChangeList::from_strings(sqls, DataDialect::DEFAULT_MYSQL).unwrap())
            .await
            .unwrap();
    }

    async fn domain_set(noria: &mut crate::Handle) -> HashSet<DomainIndex> {
        noria.domains().await.unwrap().keys().copied().collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn drop_cache_reclaims_reader_domain() {
        let (mut noria, shutdown_tx) = start_simple("drop_cache_reclaims_reader_domain").await;
        eventually! {
            apply_sql(&mut noria, vec!["CREATE TABLE t (id INT PRIMARY KEY, x INT);"]).await;
            true
        }
        let baseline = domain_set(&mut noria).await;
        assert_eq!(baseline.len(), 1, "table-only baseline = 1 domain");

        apply_sql(
            &mut noria,
            vec!["CREATE CACHE q FROM SELECT * FROM t WHERE id = ?;"],
        )
        .await;
        let with_cache = domain_set(&mut noria).await;
        assert_eq!(
            with_cache.len(),
            baseline.len() + 1,
            "expected exactly one new domain for the cache's reader \
             (baseline={baseline:?}, with_cache={with_cache:?})",
        );
        assert!(baseline.is_subset(&with_cache));

        noria.remove_query(&"q".into()).await.unwrap();

        let after = domain_set(&mut noria).await;
        assert_eq!(
            after, baseline,
            "expected exact baseline domain set restored after dropping the cache \
             (baseline={baseline:?}, after={after:?})",
        );

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn drop_cache_reclaims_join_domains() {
        let (mut noria, shutdown_tx) = start_simple("drop_cache_reclaims_join_domains").await;
        eventually! {
            apply_sql(&mut noria, vec![
                "CREATE TABLE a (id INT PRIMARY KEY, b_id INT);",
                "CREATE TABLE b (id INT PRIMARY KEY, val INT);",
            ]).await;
            true
        }
        let baseline = domain_set(&mut noria).await;
        assert_eq!(baseline.len(), 2, "two-table baseline = 2 domains");

        apply_sql(
            &mut noria,
            vec![
                "CREATE CACHE qj FROM \
                 SELECT a.id, b.val FROM a JOIN b ON a.b_id = b.id WHERE a.id = ?;",
            ],
        )
        .await;
        let with_cache = domain_set(&mut noria).await;
        // A JOIN cache adds at least one new domain (the reader).
        assert!(
            with_cache.len() > baseline.len(),
            "expected JOIN cache to add at least 1 domain \
             (baseline={baseline:?}, with_cache={with_cache:?})",
        );
        assert!(baseline.is_subset(&with_cache));

        noria.remove_query(&"qj".into()).await.unwrap();

        let after = domain_set(&mut noria).await;
        assert_eq!(
            after, baseline,
            "expected exact baseline domain set restored after dropping the JOIN cache \
             (baseline={baseline:?}, after={after:?})",
        );

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn repeated_create_drop_cache_does_not_leak_domains() {
        let (mut noria, shutdown_tx) =
            start_simple("repeated_create_drop_cache_does_not_leak_domains").await;
        eventually! {
            apply_sql(&mut noria, vec!["CREATE TABLE t (id INT PRIMARY KEY, x INT);"]).await;
            true
        }
        let baseline = domain_set(&mut noria).await;

        for _ in 0..5 {
            apply_sql(
                &mut noria,
                vec!["CREATE CACHE q FROM SELECT * FROM t WHERE id = ?;"],
            )
            .await;
            noria.remove_query(&"q".into()).await.unwrap();
        }

        let after = domain_set(&mut noria).await;
        assert_eq!(
            after, baseline,
            "expected exact baseline domain set restored across 5 create+drop cycles \
             (baseline={baseline:?}, after={after:?})",
        );

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn drop_table_reclaims_base_domain() {
        let (mut noria, shutdown_tx) = start_simple("drop_table_reclaims_base_domain").await;
        eventually! {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec![
                            "CREATE TABLE keep (id INT PRIMARY KEY);",
                            "CREATE TABLE gone (id INT PRIMARY KEY);",
                        ],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap(),
                )
                .await
                .is_ok()
        }
        let before: HashSet<DomainIndex> = noria.domains().await.unwrap().keys().copied().collect();
        assert_eq!(before.len(), 2);

        noria
            .extend_recipe(
                ChangeList::from_strings(vec!["DROP TABLE gone;"], DataDialect::DEFAULT_MYSQL)
                    .unwrap(),
            )
            .await
            .unwrap();

        let after: HashSet<DomainIndex> = noria.domains().await.unwrap().keys().copied().collect();
        assert_eq!(
            after.len(),
            1,
            "expected the dropped table's base domain to be reclaimed \
             (before={before:?}, after={after:?})"
        );
        // The remaining domain must be a subset of the original — the surviving table's
        // domain identity is preserved, no fresh domain was conjured.
        assert!(
            after.is_subset(&before),
            "expected the surviving table's DomainIndex to be one of the originals \
             (before={before:?}, after={after:?})"
        );

        shutdown_tx.shutdown().await;
    }

    /// Drop a CACHE backed by a VALUES clause and verify that:
    ///   - the Constant node's domain IS reclaimed (Constants are per-query inline data with no
    ///     replication cost; they should be reaped alongside their owning query, the same way
    ///     Readers are — only Bases anchor reachability beyond their consumers, since reclaiming
    ///     a Base would force a full re-replication of its table from upstream); and
    ///   - no orphan non-dropped graph node is left behind pointing at the reclaimed domain.
    ///
    /// This test would fail if the seed set were widened to include Constants (e.g. `is_source()`
    /// instead of `is_base()`), which would keep the Constant's domain alive forever.
    #[tokio::test(flavor = "multi_thread")]
    async fn drop_cache_with_values_reclaims_constant_domain() {
        let (mut noria, shutdown_tx) =
            start_simple("drop_cache_with_values_reclaims_constant_domain").await;
        eventually! {
            apply_sql(&mut noria, vec!["CREATE TABLE t (id INT PRIMARY KEY);"]).await;
            true
        }
        let baseline = domain_set(&mut noria).await;
        assert_eq!(baseline.len(), 1, "table-only baseline = 1 domain");

        // VALUES is supported only when JOINed (standalone VALUES is rejected).
        apply_sql(
            &mut noria,
            vec![
                "CREATE CACHE qv FROM \
                 SELECT t.id FROM t \
                 JOIN (VALUES (1), (2), (3)) AS v(x) ON t.id = v.x \
                 WHERE t.id = ?;",
            ],
        )
        .await;
        let with_cache = domain_set(&mut noria).await;
        // Post-REA-6613, the only new domain is the Reader's: the Constant co-locates with
        // the Join (which itself inherits the Base's domain). Pre-change this delta was 2
        // (the Constant got its own dedicated domain). Tightening this assertion is what
        // ground-truth-tests REA-6613 end-to-end.
        assert_eq!(
            with_cache.len() - baseline.len(),
            1,
            "VALUES JOIN should add exactly one domain (the Reader); the Constant must \
             co-locate with the Join, not get its own \
             (baseline={baseline:?}, with_cache={with_cache:?})",
        );

        noria.remove_query(&"qv".into()).await.unwrap();

        // 1) The Constant's domain must be reclaimed alongside the Reader's, returning the
        //    domain set to baseline. If Constants ever get added to the seed set in
        //    `find_orphaned_domains`, this assertion will catch it.
        let after = domain_set(&mut noria).await;
        assert_eq!(
            after, baseline,
            "expected exact baseline domain set restored after dropping the VALUES cache \
             (baseline={baseline:?}, after={after:?})",
        );

        // 2) No node may remain in the graph un-flagged while pointing at a reclaimed domain.
        //    `process_removal` only walks downstream from MIR seeds, so the Constant and the
        //    Ingress feeding it are not flagged dropped by the drop path; the reclaim must.
        let orphans = noria
            .migrate(|m| {
                let ds = &m.dataflow_state;
                ds.ingredients
                    .node_references()
                    .filter_map(|(ni, n)| {
                        if n.is_dropped() || n.is_graph_root() || !n.has_domain() {
                            return None;
                        }
                        let di = n.domain();
                        if ds.domains.contains_key(&di) {
                            None
                        } else {
                            Some((ni, n.description(), di))
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .await;
        assert!(
            orphans.is_empty(),
            "expected no orphan non-dropped nodes pointing at reclaimed domains, got {orphans:?}",
        );

        shutdown_tx.shutdown().await;
    }

    /// `Materializations.paths`, `Materializations.redundant_partial`, and
    /// `domain_node_index_pairs` are all keyed by `NodeIndex` / `DomainIndex` and grow
    /// monotonically as caches are added. They MUST be cleaned by the reclaim path or we'd
    /// substitute one leak for another.
    #[tokio::test(flavor = "multi_thread")]
    async fn drop_cache_does_not_leak_internal_maps() {
        let (mut noria, shutdown_tx) = start_simple("drop_cache_does_not_leak_internal_maps").await;
        eventually! {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec!["CREATE TABLE t (id INT PRIMARY KEY, x INT);"],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap(),
                )
                .await
                .is_ok()
        }

        async fn snapshot(noria: &mut crate::Handle) -> (usize, usize, usize, usize) {
            noria
                .migrate(|m| {
                    let ds = &m.dataflow_state;
                    (
                        ds.materializations.paths.len(),
                        ds.materializations.redundant_partial.len(),
                        ds.domain_node_index_pairs.len(),
                        ds.domain_nodes.len(),
                    )
                })
                .await
        }

        let baseline = snapshot(&mut noria).await;

        for _ in 0..5 {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec!["CREATE CACHE q FROM SELECT * FROM t WHERE id = ?;"],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            noria.remove_query(&"q".into()).await.unwrap();
        }

        let after = snapshot(&mut noria).await;
        // (paths, redundant_partial, domain_node_index_pairs, domain_nodes)
        assert_eq!(
            after, baseline,
            "expected internal maps to be stable across create+drop cycles \
             (baseline={baseline:?}, after={after:?})",
        );
        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn drop_all_caches_preserves_base_table_domain() {
        let (mut noria, shutdown_tx) =
            start_simple("drop_all_caches_preserves_base_table_domain").await;
        eventually! {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec!["CREATE TABLE t (id INT PRIMARY KEY, x INT);"],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap(),
                )
                .await
                .is_ok()
        }
        // Capture the base table's domain identity from the table-only state, so that we can
        // assert the *exact same* DomainIndex is still present after dropping all caches.
        // Replication writes into this domain; reclaiming it would break ongoing ingest.
        let base_domains: HashSet<DomainIndex> =
            noria.domains().await.unwrap().keys().copied().collect();
        assert_eq!(base_domains.len(), 1);

        noria
            .extend_recipe(
                ChangeList::from_strings(
                    vec![
                        "CREATE CACHE q1 FROM SELECT * FROM t WHERE id = ?;",
                        "CREATE CACHE q2 FROM SELECT x FROM t WHERE id = ?;",
                    ],
                    DataDialect::DEFAULT_MYSQL,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        noria.remove_all_queries().await.unwrap();

        let after: HashSet<DomainIndex> = noria.domains().await.unwrap().keys().copied().collect();
        assert_eq!(
            after, base_domains,
            "expected the base table's domain to be preserved across DROP ALL CACHES \
             (before={base_domains:?}, after={after:?})"
        );

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn materialization_info() {
        let (mut noria, shutdown_tx) = start_simple("materialization_info").await;
        eventually! {
            noria
                .extend_recipe(ChangeList::from_change(
                    Change::CreateTable {
                        statement: parse_create_table(
                            Dialect::MySQL,
                            "CREATE TABLE t1 (x int primary key);",
                        )
                        .unwrap(),
                        pg_meta: None,
                    },
                    DataDialect::DEFAULT_MYSQL,
                ))
                .await
                .is_ok()
        }

        let res = noria.materialization_info().await.unwrap();
        assert_eq!(res.len(), 1);
        let mat = res.into_iter().next().unwrap();
        assert!(!mat.partial);
        assert_eq!(mat.node_description, "B");

        shutdown_tx.shutdown().await;
    }

    /// The client's statistics request reaches the controller's endpoint and answers in bounded
    /// time, with an entry for every domain.
    #[tokio::test(flavor = "multi_thread")]
    async fn statistics_answers_with_the_domains() {
        let (mut noria, shutdown_tx) = start_simple("statistics_answers_with_the_domains").await;
        eventually! {
            noria
                .extend_recipe(ChangeList::from_change(
                    Change::CreateTable {
                        statement: parse_create_table(
                            Dialect::MySQL,
                            "CREATE TABLE t1 (x int primary key);",
                        )
                        .unwrap(),
                        pg_meta: None,
                    },
                    DataDialect::DEFAULT_MYSQL,
                ))
                .await
                .is_ok()
        }

        let stats = tokio::time::timeout(Duration::from_secs(10), noria.get_statistics())
            .await
            .expect("statistics() did not answer within 10 s")
            .unwrap();
        let domains: HashSet<DomainIndex> =
            noria.domains().await.unwrap().keys().copied().collect();
        assert_eq!(
            stats.domains.keys().copied().collect::<HashSet<_>>(),
            domains
        );

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn materialization_info_for_cache_filters_to_cache_subgraph() {
        let (mut noria, shutdown_tx) =
            start_simple("materialization_info_for_cache_filters_to_cache_subgraph").await;

        // Two caches on the same table — the filtered call should return only the
        // nodes that belong to the requested cache, not those of the other cache.
        noria
            .extend_recipe(
                ChangeList::from_strings(
                    vec![
                        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);",
                        "CREATE CACHE cache_a FROM SELECT id FROM users WHERE id = ?;",
                        "CREATE CACHE cache_b FROM SELECT name FROM users WHERE name = ?;",
                    ],
                    DataDialect::DEFAULT_MYSQL,
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let all = noria.materialization_info().await.unwrap();
        let for_a = noria
            .materialization_info_for_cache("cache_a".into())
            .await
            .unwrap();
        let for_b = noria
            .materialization_info_for_cache("cache_b".into())
            .await
            .unwrap();

        // Each per-cache result must be a strict subset of all materializations.
        assert!(!for_a.is_empty());
        assert!(!for_b.is_empty());
        assert!(for_a.len() <= all.len());
        assert!(for_b.len() <= all.len());

        let all_indices: std::collections::HashSet<_> =
            all.iter().map(|mi| mi.node_index).collect();
        let a_indices: std::collections::HashSet<_> =
            for_a.iter().map(|mi| mi.node_index).collect();
        let b_indices: std::collections::HashSet<_> =
            for_b.iter().map(|mi| mi.node_index).collect();

        // All nodes in the per-cache results must appear in the global list.
        assert!(a_indices.is_subset(&all_indices));
        assert!(b_indices.is_subset(&all_indices));

        // The reader nodes for each cache must appear in their respective results.
        assert!(for_a.iter().any(|mi| mi.node_name == "cache_a".into()));
        assert!(for_b.iter().any(|mi| mi.node_name == "cache_b".into()));

        // Each cache's reader must not appear in the other cache's result.
        assert!(!for_a.iter().any(|mi| mi.node_name == "cache_b".into()));
        assert!(!for_b.iter().any(|mi| mi.node_name == "cache_a".into()));

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn min_persisted_replication_offset() {
        let (mut noria, shutdown_tx) = start_simple("min_persisted_replication_offset").await;
        eventually! {
            noria
                .extend_recipe(
                    ChangeList::from_strings(
                        vec![
                            "CREATE TABLE persisted_offset_test1 (id INT PRIMARY KEY, stuff TEXT)",
                            "CREATE TABLE persisted_offset_test2 (id INT PRIMARY KEY, stuff TEXT)",
                        ],
                        DataDialect::DEFAULT_MYSQL,
                    )
                    .unwrap(),
                )
                .await
                .is_ok()
        }

        let min_persisted_offset = noria.min_persisted_replication_offset(None).await.unwrap();

        assert_eq!(min_persisted_offset, PersistencePoint::Persisted);

        let offset1: ReplicationOffset =
            MySqlPosition::from_file_name_and_position("binlog.00001".to_owned(), 1)
                .unwrap()
                .into();
        noria
            .table("persisted_offset_test1")
            .await
            .unwrap()
            .perform_all([
                TableOperation::Insert(vec![1.into(), "abc".into()]),
                TableOperation::SetReplicationOffset(offset1.clone()),
            ])
            .await
            .unwrap();

        let offset2 = MySqlPosition::from_file_name_and_position("binlog.00001".to_owned(), 1)
            .unwrap()
            .into();
        noria
            .table("persisted_offset_test2")
            .await
            .unwrap()
            .perform_all([
                TableOperation::Insert(vec![2.into(), "def".into()]),
                TableOperation::SetReplicationOffset(offset2),
            ])
            .await
            .unwrap();

        let min_persisted_offset = noria.min_persisted_replication_offset(None).await.unwrap();

        assert_eq!(min_persisted_offset, PersistencePoint::UpTo(offset1));

        shutdown_tx.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn min_persisted_replication_offset_by_catalog() {
        let mut builder = Builder::for_tests();
        builder.set_dialect(Dialect::PostgreSQL);
        builder.set_persistence(get_persistence_params("min_persisted_by_catalog"));
        let (mut noria, shutdown_tx) = builder.start_local().await.unwrap();

        let t1 =
            parse_create_table(Dialect::PostgreSQL, "CREATE TABLE public.t1 (id int)").unwrap();
        let mut t2 =
            parse_create_table(Dialect::PostgreSQL, "CREATE TABLE public.t2 (id int)").unwrap();
        t2.table.catalog = Some("db2".into());
        let (t1_name, t2_name) = (t1.table.clone(), t2.table.clone());
        eventually! {
            noria
                .extend_recipe(ChangeList::from_changes(
                    vec![
                        Change::CreateTable { statement: t1.clone(), pg_meta: None },
                        Change::CreateTable { statement: t2.clone(), pg_meta: None },
                    ],
                    DataDialect::DEFAULT_POSTGRESQL,
                ))
                .await
                .is_ok()
        }

        // t1 lags behind t2, and holds back only its own catalog's minimum.
        let t1_offset = ReplicationOffset::from(PostgresPosition::commit_start(0x100.into()));
        let t2_offset = ReplicationOffset::from(PostgresPosition::commit_start(0x200.into()));
        for (name, offset) in [(t1_name, &t1_offset), (t2_name, &t2_offset)] {
            let mut table = noria.table(name).await.unwrap();
            table
                .perform_all([
                    TableOperation::Insert(vec![1.into()]),
                    TableOperation::SetReplicationOffset(offset.clone()),
                ])
                .await
                .unwrap();
        }

        let min = noria.min_persisted_replication_offset(None).await.unwrap();
        assert_eq!(min, PersistencePoint::UpTo(t1_offset));
        let min = noria
            .min_persisted_replication_offset(Some("db2".into()))
            .await
            .unwrap();
        assert_eq!(min, PersistencePoint::UpTo(t2_offset));

        shutdown_tx.shutdown().await;
    }

    fn entry_changes(unparsed_stmt: &str, catalog: Option<&str>) -> Vec<Change> {
        let entry = SchemaCatalogEntry {
            unparsed_stmt: unparsed_stmt.into(),
            schema_search_path: vec![],
            dialect: DataDialect::DEFAULT_POSTGRESQL,
            catalog: catalog.map(Into::into),
        };
        schema_catalog_entry_changes(entry, DataDialect::DEFAULT_POSTGRESQL).unwrap()
    }

    #[test]
    fn schema_catalog_entry_changes_set_catalog() {
        let table = r#"CREATE TABLE "public"."t" ("id" INT)"#;
        let [Change::CreateTable { statement, .. }] = &entry_changes(table, None)[..] else {
            panic!("expected CREATE TABLE");
        };
        assert_eq!(statement.table.catalog, None);
        let [Change::CreateTable { statement, .. }] = &entry_changes(table, Some("db2"))[..] else {
            panic!("expected CREATE TABLE");
        };
        assert_eq!(statement.table.catalog, Some("db2".into()));

        let view = r#"CREATE VIEW "public"."v" AS SELECT "id" FROM "public"."t""#;
        let [Change::CreateView(url_view)] = &entry_changes(view, None)[..] else {
            panic!("expected CREATE VIEW");
        };
        let [Change::CreateView(db2_view)] = &entry_changes(view, Some("db2"))[..] else {
            panic!("expected CREATE VIEW");
        };
        assert_eq!(url_view.name.catalog, None);
        assert_eq!(db2_view.name.catalog, Some("db2".into()));
        assert_eq!(db2_view.definition, url_view.definition);
    }

    async fn marker_applied(write_watermark: &WriteWatermark, lsn: i64) -> bool {
        let position = WritePosition::Lsn(Lsn::from(lsn));
        let body = bincode::serialize(&(position, Duration::from_millis(10)))
            .unwrap()
            .into();
        let reply = wait_for_write(&body, write_watermark).await.unwrap();
        bincode::deserialize::<WriteWait>(&reply).unwrap() == WriteWait::Applied
    }

    #[tokio::test]
    async fn wait_for_write_answers_whether_the_marker_was_applied() {
        let write_watermark = WriteWatermark::default();
        write_watermark.advance(&WritePosition::Lsn(Lsn::from(10)));
        assert!(marker_applied(&write_watermark, 10).await);
        assert!(!marker_applied(&write_watermark, 11).await);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn wait_for_write_rpc_gives_up_without_a_marker() {
        let (mut noria, shutdown_tx) = start_simple("wait_for_write_rpc").await;
        noria.backend_ready().await;
        let wait = noria
            .wait_for_write(WritePosition::Lsn(Lsn::from(1)), Duration::from_millis(10))
            .await
            .unwrap();
        assert_eq!(wait, WriteWait::TimedOut);
        shutdown_tx.shutdown().await;
    }
}
