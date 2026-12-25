use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use deadpool::managed::{Manager, Metrics, Object, Pool, RecycleResult};
use futures_util::future;
use petgraph::graph::NodeIndex;
use readyset_data::DfValue;
use readyset_errors::{
    internal, internal_err, rpc_err, rpc_err_no_downcast, ReadySetError, ReadySetResult,
};
use readyset_sql::ast::{NonReplicatedRelation, Relation, SqlIdentifier};
use readyset_sql_passes::adapter_rewrites::AdapterRewriteParams;
use replication_offset::ReplicationOffsets;
use replication_offset::{WritePosition, WriteWait};
use reqwest::StatusCode;
use schema_catalog::SchemaCatalog;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, Mutex, RwLock};
use tower::ServiceExt;
use tower_service::Service;
use tracing::{debug, trace};
use url::Url;

use crate::consensus::{Authority, AuthorityControl};
use crate::debug::info::{GraphInfo, MaterializationInfo, NodeSize};
use crate::debug::stats;
use crate::events::{ControllerEvent, ControllerEventsClient};
use crate::internal::DomainIndex;
use crate::query::QueryId;
use crate::recipe::changelist::ChangeList;
use crate::recipe::{CacheExpr, ExprInfo, ExtendRecipeResult, ExtendRecipeSpec, MigrationStatus};
use crate::status::{ReadySetControllerStatus, ReplicationLagStatus};
use crate::table::{PersistencePoint, Table, TableBuilder, TableRpc};
use crate::view::{View, ViewBuilder, ViewRpc};
use crate::{
    ReplicationOffset, SingleKeyEviction, TableStatus, ViewCreateRequest, ViewFilter, ViewRequest,
};

mod rpc;

const EXTEND_RECIPE_POLL_INTERVAL: Duration = Duration::from_secs(1);
// This is used while waiting for background compactions to complete after snapshotting.
// A shorter initial poll interval prevents an unconditional ~5s delay in the common case
// where compactions finish just after we poll.
const WAIT_FOR_ALL_TABLES_TO_COMPACT_MIN_POLL_INTERVAL: Duration = Duration::from_millis(25);
const WAIT_FOR_ALL_TABLES_TO_COMPACT_MAX_POLL_INTERVAL: Duration = Duration::from_secs(5);
/// Time a `wait_for_write` request is given on top of the wait it asks for.
const WRITE_WAIT_RPC_MARGIN: Duration = Duration::from_secs(1);

/// Describes a running controller instance.
///
/// A serialized version of this struct is stored in the Authority so that clients can reach the
/// currently active controller.
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct ControllerDescriptor {
    pub controller_uri: Url,
    pub nonce: u64,
}

fn make_http_client(timeout: Option<Duration>) -> reqwest::Client {
    let mut builder = reqwest::Client::builder()
        .http2_prior_knowledge()
        // Sets to the keep alive default if request_timeout is not specified.
        .http2_keep_alive_timeout(timeout.unwrap_or(Duration::from_secs(20)));
    if let Some(t) = timeout {
        builder = builder.connect_timeout(t);
    }
    builder.build().expect("failed to build reqwest client")
}

/// Errors that can occur when making a request to a controller
struct ControllerRequestError {
    /// The error itself
    error: ReadySetError,
    /// Does this error mean that the controller URL used to make the request is invalid, and a new
    /// URL should be retrieved from the authority
    invalidate_url: bool,
    /// Is this error permanent, meaning the request should not be retried?
    permanent: bool,
}

impl<E> From<E> for ControllerRequestError
where
    ReadySetError: From<E>,
{
    fn from(error: E) -> Self {
        Self {
            error: error.into(),
            invalidate_url: false,
            permanent: true,
        }
    }
}

#[allow(clippy::result_large_err)]
async fn controller_request(
    url: &Url,
    client: &reqwest::Client,
    req: ControllerRequest,
    timeout: Duration,
) -> Result<Bytes, ControllerRequestError> {
    let request_url = url.join(req.path)?;

    let send = client.post(request_url).body(req.request.clone()).send();
    let res = match tokio::time::timeout(timeout, send).await {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => {
            return Err(ControllerRequestError {
                error: e.into(),
                invalidate_url: true,
                permanent: false,
            })
        }
        Err(_) => {
            return Err(ReadySetError::RequestTimeout.into());
        }
    };

    let status = res.status();
    let body = res
        .bytes()
        .await
        .map_err(|he| internal_err!("reqwest response failed: {}", he))?;

    match status {
        StatusCode::OK => Ok(body),
        StatusCode::INTERNAL_SERVER_ERROR => {
            let err: ReadySetError = bincode::deserialize(&body)?;
            Err(err.into())
        }
        // The server responds with 404 only for an unknown path, which is not retryable.
        StatusCode::NOT_FOUND => Err(ReadySetError::UnknownEndpoint.into()),
        s => Err(ControllerRequestError {
            error: internal_err!("HTTP status {s}"),
            invalidate_url: s == StatusCode::SERVICE_UNAVAILABLE,
            permanent: false,
        }),
    }
}

/// A direct handle to a controller instance running at a known URL, without access to an authority
#[derive(Clone)]
struct RawController {
    url: Url,
    client: reqwest::Client,
    request_timeout: Option<Duration>,
}

impl RawController {
    /// Create a new handle to a controller instance with a known URL, optionally configured to use
    /// the given timeout for requests
    fn new(url: Url, request_timeout: Option<Duration>) -> Self {
        Self {
            url,
            client: make_http_client(request_timeout),
            request_timeout,
        }
    }
}

impl Service<ControllerRequest> for RawController {
    type Response = Bytes;
    type Error = ReadySetError;

    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: ControllerRequest) -> Self::Future {
        trace!(?req, "Issuing controller RPC");
        let url = self.url.clone();
        let client = self.client.clone();
        let request_timeout = self.request_timeout.unwrap_or(Duration::MAX);
        Box::pin(async move {
            controller_request(&url, &client, req, request_timeout)
                .await
                .map_err(|e| e.error)
        })
    }
}

#[derive(Clone)]
struct Controller {
    authority: Arc<Authority>,
    client: reqwest::Client,
    /// The last valid leader URL seen by this service. Used to circumvent requests to Consul in
    /// the happy-path.
    leader_url: Arc<parking_lot::RwLock<Option<Url>>>,
}

impl Controller {
    fn authority(&self) -> Arc<Authority> {
        self.authority.clone()
    }
}

#[derive(Debug, Clone)]
struct ControllerRequest {
    path: &'static str,
    request: Vec<u8>,
    timeout: Option<Duration>,
}

impl ControllerRequest {
    fn new<Q: Serialize>(
        path: &'static str,
        r: Q,
        timeout: Option<Duration>,
    ) -> ReadySetResult<Self> {
        Ok(ControllerRequest {
            path,
            request: bincode::serialize(&r)?,
            timeout,
        })
    }
}

impl Service<ControllerRequest> for Controller {
    type Response = Bytes;
    type Error = ReadySetError;

    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: ControllerRequest) -> Self::Future {
        trace!(?req, "Issuing controller RPC");
        let client = self.client.clone();
        let auth = self.authority.clone();
        let leader_url = self.leader_url.clone();
        let request_timeout = req.timeout.unwrap_or(Duration::MAX);
        let start = Instant::now();
        let mut last_error_desc: Option<String> = None;

        Box::pin(async move {
            let original_url = leader_url.read().clone();
            let mut url = original_url.clone();

            loop {
                let elapsed = Instant::now().duration_since(start);
                if elapsed >= request_timeout {
                    if let Some(err) = last_error_desc {
                        let msg = format!("Last error was: {err}");
                        return Err(ReadySetError::RequestTimeoutWithContext(msg));
                    } else {
                        return Err(ReadySetError::RequestTimeout);
                    }
                }

                let url_ = match &url {
                    Some(u) => u,
                    None => {
                        let descriptor = match tokio::time::timeout(
                            request_timeout - elapsed,
                            auth.get_leader(),
                        )
                        .await
                        {
                            Ok(Ok(url)) => url,
                            Ok(Err(_)) | Err(_) => {
                                return Err(ReadySetError::ControllerUnavailable);
                            }
                        };

                        url.insert(descriptor.controller_uri)
                    }
                };

                match controller_request(url_, &client, req.clone(), request_timeout - elapsed)
                    .await
                {
                    Ok(res) => {
                        if url != original_url {
                            *leader_url.write() = url;
                        }
                        return Ok(res);
                    }
                    Err(ControllerRequestError {
                        error,
                        invalidate_url,
                        permanent,
                    }) => {
                        if permanent {
                            return Err(error);
                        }

                        last_error_desc = Some(error.to_string());
                        if invalidate_url {
                            url = None
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        })
    }
}

/// Options for generating graphviz [dot][] visualizations of the ReadySet dataflow graph.
///
/// Used as the argument to [`ReadySetHandle::graphviz`].
///
/// [dot]: https://graphviz.org/doc/info/lang.html
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct GraphvizOptions {
    /// Limit to only visualizing the graph for a single query by name
    pub for_query: Option<Relation>,
}

/// Handles the creation/destruction of controller connections in the connection pool.
pub struct ControllerConnection {
    url: Url,
    timeout: Duration,
}

impl Manager for ControllerConnection {
    type Type = ReadySetHandle;
    type Error = ReadySetError;

    async fn create(&self) -> std::result::Result<ReadySetHandle, ReadySetError> {
        Ok(ReadySetHandle::make_raw(
            self.url.clone(),
            Some(self.timeout),
            None,
        ))
    }

    async fn recycle(&self, _: &mut ReadySetHandle, _: &Metrics) -> RecycleResult<ReadySetError> {
        Ok(())
    }
}

/// Provides access to the current controller via a pool of connections.
#[derive(Clone)]
pub struct ControllerConnectionPool {
    pool: Arc<RwLock<Option<Pool<ControllerConnection>>>>,
}

impl ControllerConnectionPool {
    fn new() -> Self {
        Self {
            pool: Arc::new(RwLock::new(None)),
        }
    }

    /// Set the current controller URL.
    pub async fn set(&self, url: Url, timeout: Duration) -> ReadySetResult<()> {
        let mut pool = self.pool.write().await;
        *pool = Some(
            Pool::builder(ControllerConnection { url, timeout })
                .max_size(16)
                .build()?,
        );
        Ok(())
    }

    /// Pop a connection out of the pool.
    pub async fn use_connection(&mut self) -> ReadySetResult<Object<ControllerConnection>> {
        let pool = self.pool.read().await;
        let pool = match pool.as_ref() {
            Some(pool) => pool.clone(),
            None => internal!("Worker controller connection pool not initialized."),
        };
        let controller = match pool.get().await {
            Ok(controller) => controller,
            Err(err) => internal!("Failed to acquire controller connection: {err}"),
        };
        Ok(controller)
    }
}

/// A handle to a ReadySet controller.
///
/// This handle is the primary mechanism for interacting with a running ReadySet instance, and lets
/// you add and remove queries, retrieve handles for inserting or querying the underlying data, and
/// to perform meta-operations such as fetching the dataflow's GraphViz visualization.
///
/// To establish a new connection to ReadySet, use `ReadySetHandle::new`, and pass in the
/// appropriate `Authority`.
///
/// Note that whatever Tokio Runtime you use to execute the `Future` that resolves into the
/// `ReadySetHandle` will also be the one that executes all your reads and writes through `View`
/// and `Table`. Make sure that that `Runtime` stays alive, and continues to be driven, otherwise
/// none of your operations will ever complete! Furthermore, you *must* use the `Runtime` to
/// execute any futures returned from `ReadySetHandle` (that is, you cannot just call `.wait()`
/// on them).
#[derive(Clone)]
pub struct ReadySetHandle {
    handle: tower::util::Either<Controller, RawController>,
    domains: Arc<Mutex<HashMap<(SocketAddr, usize), TableRpc>>>,
    views: Arc<Mutex<HashMap<(SocketAddr, usize), ViewRpc>>>,
    request_timeout: Option<Duration>,
    migration_timeout: Option<Duration>,
    /// An SSE-based client for receiving events from the controller. Since not every client is
    /// interested in events, this is [`None`] until started on demand in
    /// [`ReadySetHandle::subscribe_to_events`], which starts the client if it doesn't exist, and
    /// then subscribes to the events channel.
    controller_events_client: Option<ControllerEventsClient>,
}

/// Define a simple RPC request wrapper for the controller, which queries the same RPC endpoint as
/// the name of the function.
///
/// This is a common enough pattern that it's worth defining a macro for, but anything more complex
/// than this is worth defining as a regular function
macro_rules! simple_request {
    ($(#[$($attrss:tt)*])* $name: ident()) => { simple_request!($name() -> ()); };
    ($(#[$($attrss:tt)*])* $name: ident() -> $ret: ty) => {
        $(#[$($attrss)*])*
        pub fn $name(&mut self) -> impl Future<Output = ReadySetResult<$ret>> + '_ {
            self.rpc(stringify!($name), (), self.request_timeout)
        }
    };
    ($(#[$($attrss:tt)*])* $name: ident($arg: ident : $ty: ty) -> $ret: ty) => {
        $(#[$($attrss)*])*
        pub fn $name(&mut self, $arg : $ty) -> impl Future<Output = ReadySetResult<$ret>> + '_ {
            self.rpc(stringify!($name), $arg, self.request_timeout)
        }
    };
    ($(#[$($attrss:tt)*])* $name: ident($($arg: ident : $ty: ty,)+) -> $ret: ty) => {
        $(#[$($attrss)*])*
        pub fn $name(&mut self, $($arg : $ty,)+) -> impl Future<Output = ReadySetResult<$ret>> + '_ {
            self.rpc(stringify!($name), ($($arg,)+), self.request_timeout)
        }
    };
}

impl ReadySetHandle {
    pub fn make(
        authority: Arc<Authority>,
        request_timeout: Option<Duration>,
        migration_timeout: Option<Duration>,
    ) -> Self {
        ReadySetHandle {
            views: Default::default(),
            domains: Default::default(),
            handle: tower::util::Either::Left(Controller {
                authority,
                client: make_http_client(request_timeout),
                leader_url: Arc::new(parking_lot::RwLock::new(None)),
            }),
            request_timeout,
            migration_timeout,
            controller_events_client: None,
        }
    }

    /// Make a new controller handle for connecting directly to a controller running at the given
    /// URL, without access to an authority
    pub fn make_raw(
        url: Url,
        request_timeout: Option<Duration>,
        migration_timeout: Option<Duration>,
    ) -> Self {
        ReadySetHandle {
            views: Default::default(),
            domains: Default::default(),
            handle: tower::util::Either::Right(RawController::new(url, request_timeout)),
            request_timeout,
            migration_timeout,
            controller_events_client: None,
        }
    }

    /// Make a pool of controller handles for connecting directly to a controller.
    pub fn make_pool() -> ControllerConnectionPool {
        ControllerConnectionPool::new()
    }

    /// Check that the `ReadySetHandle` can accept another request.
    ///
    /// Note that this method _must_ return `Poll::Ready` before any other methods that return
    /// a `Future` on `ReadySetHandle` can be called.
    pub fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<ReadySetResult<()>> {
        self.handle
            .poll_ready(cx)
            .map_err(rpc_err!("ReadySetHandle::poll_ready"))
    }

    /// A future that resolves when the controller can accept more messages.
    ///
    /// When this future resolves, you it is safe to call any methods that require `poll_ready` to
    /// have returned `Poll::Ready`.
    pub async fn ready(&mut self) -> ReadySetResult<()> {
        future::poll_fn(move |cx| self.poll_ready(cx)).await
    }

    /// Create a [`ReadySetHandle`] that bootstraps a connection to ReadySet via the configuration
    /// stored in the given `authority`. Assigns the authority no timeouts for requests and
    /// migrations.
    pub async fn new<I: Into<Arc<Authority>>>(authority: I) -> Self {
        Self::make(authority.into(), None, None)
    }

    /// Create a [`ReadySetHandle`] that bootstraps a connection to ReadySet via the configuration
    /// stored in the given `authority`. Assigns a timeout to requests to ReadySet, `timeout`.
    pub async fn with_timeouts<I: Into<Arc<Authority>>>(
        authority: I,
        request_timeout: Option<Duration>,
        migration_timeout: Option<Duration>,
    ) -> Self {
        Self::make(authority.into(), request_timeout, migration_timeout)
    }

    fn make_events_client(&self) -> ControllerEventsClient {
        match &self.handle {
            tower::util::Either::Left(controller) => ControllerEventsClient::with_dynamic_leader(
                controller.authority(),
                controller.leader_url.clone(),
            ),
            tower::util::Either::Right(raw_controller) => {
                ControllerEventsClient::with_fixed_leader(raw_controller.url.clone())
            }
        }
    }

    pub fn subscribe_to_events(&mut self) -> broadcast::Receiver<ControllerEvent> {
        if let Some(client) = &self.controller_events_client {
            return client.subscribe();
        }
        let client = self.make_events_client();
        let receiver = client.subscribe_and_start();
        self.controller_events_client = Some(client);
        receiver
    }

    /// Issues a POST request to the given path with no body.
    async fn simple_post_request<R>(&mut self, path: &'static str) -> ReadySetResult<R>
    where
        R: DeserializeOwned,
    {
        let body: Bytes = self
            .handle
            .ready()
            .await
            .map_err(rpc_err!(format_args!("ReadySetHandle::{}", path)))?
            .call(ControllerRequest::new(path, (), self.request_timeout)?)
            .await
            .map_err(rpc_err!(format_args!("ReadySetHandle::{}", path)))?;

        bincode::deserialize(&body)
            .map_err(ReadySetError::from)
            .map_err(Box::new)
            .map_err(rpc_err!(format_args!("ReadySetHandle::{}", path)))
    }

    /// Enumerate all known base tables.
    ///
    /// These have all been created in response to a `CREATE TABLE` statement in a recipe.
    pub async fn tables(&mut self) -> ReadySetResult<BTreeMap<Relation, NodeIndex>> {
        self.simple_post_request("tables").await
    }

    simple_request!(
        /// Query the status of all known tables, including those not replicated by Readyset if
        /// the `all` parameter is set to `true`.
        table_statuses(all: bool) -> BTreeMap<Relation, TableStatus>
    );

    simple_request!(
        /// Update the statuses for multiple tables.
        // XXX JCD Avoid calling this when running in standalone, single-process mode, as there is
        // no ordering guarantee for updates rapidly sent via this endpoint due to the requests
        // being dispatched asynchronously in the controller.
        set_table_status(statuses: &HashMap<Relation, TableStatus>) -> ()
    );

    simple_request!(
        /// Send a resnapshot message to replicators for the given table.
        resnapshot_table(table: &Relation) -> ()
    );

    simple_request!(
        /// Add new replication tables
        add_filter_tables(tables: Vec<&Relation>) -> ()
    );

    simple_request!(
        /// Enter maintenance mode
        enter_maintenance_mode() -> ()
    );

    simple_request!(
        /// Exit maintenance mode
        exit_maintenance_mode() -> ()
    );

    simple_request!(
        /// Stop replication on `channel`, or on all channels if `channel` is `None`
        stop_replication(channel: Option<String>) -> ()
    );

    simple_request!(
        /// Start replication on `channel`, or on all channels if `channel` is `None`
        start_replication(channel: Option<String>) -> ()
    );

    /// Waits until the replicator has applied the writes at `position`, for at most `timeout`.
    pub fn wait_for_write(
        &mut self,
        position: WritePosition,
        timeout: Duration,
    ) -> impl Future<Output = ReadySetResult<WriteWait>> + '_ {
        // The controller answers within `timeout`; the margin leaves room for the round trip.
        let request_timeout = timeout.saturating_add(WRITE_WAIT_RPC_MARGIN);
        self.rpc("wait_for_write", (position, timeout), Some(request_timeout))
    }

    simple_request!(
        /// Waits until every cache over `tables` has applied the writes those tables have
        /// acknowledged.
        write_barrier(tables: Vec<Relation>) -> ()
    );

    simple_request!(
        /// Set the replication position for the tables of `channel`, or of the only channel if
        /// `channel` is `None`
        set_replication_position(position: String, channel: Option<String>,) -> ()
    );

    simple_request!(
        /// Change the CDC URL used for replication
        change_cdc_url(url: String) -> ()
    );

    simple_request!(
        /// Start replicating `catalogs` in addition to the catalogs already replicated
        add_replication_catalogs(catalogs: Vec<String>) -> ()
    );

    simple_request!(
        /// Stop replicating `catalogs` and drop all that Readyset holds for them
        drop_replication_catalogs(catalogs: Vec<String>) -> ()
    );

    simple_request!(
        /// Reload the upstream and CDC server lists from the Authority after an adapter changed
        /// them
        reload_upstream_servers() -> ()
    );

    simple_request!(
        /// The `host:port` of the CDC server replication is currently using, or `None` when
        /// replication has not started.
        replication_server() -> Option<String>
    );

    simple_request!(
        /// Return the databases that the controller replicates besides the database in the
        /// upstream URL. The controller answers from its configuration.
        replication_catalogs() -> Vec<String>
    );

    /// Return a list of all relations (tables or views) which are known to exist in the upstream
    /// database that we are replicating from, but are not being replicated to ReadySet (which are
    /// recorded via [`Change::AddNonReplicatedRelation`]).
    ///
    /// [`Change::AddNonReplicatedRelation`]: readyset_client::recipe::changelist::Change::AddNonReplicatedRelation
    pub async fn non_replicated_relations(
        &mut self,
    ) -> ReadySetResult<HashSet<NonReplicatedRelation>> {
        self.simple_post_request("non_replicated_relations").await
    }

    /// Enumerate all known external views.
    ///
    /// These have all been created in response to a `CREATE CACHE` or `CREATE VIEW` statement in a
    /// recipe.
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub async fn views(&mut self) -> ReadySetResult<BTreeMap<Relation, NodeIndex>> {
        self.simple_post_request("views").await
    }

    simple_request!(
        /// Enumerate all known external views. Includes the SqlQuery that created
        /// the view and the fallback behavior.
        ///
        /// Optionally, query_id and name can be passed to filter the results. Passing both will
        /// include only results that match at least one.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call
        /// this method.
        verbose_views(
            query_id: Option<QueryId>,
            name: Option<&Relation>,
        ) -> Vec<CacheExpr>
    );

    simple_request!(
        /// For each of the given list of queries, determine whether that query (or a semantically
        /// equivalent query) has been created as a `View`.
        ///
        /// To save on data, this returns a list of `Option<Relation>` corresponding to the provided
        /// list of queries, where each option is `Some(<query name>)` if the query at the same
        /// position in the argument list has been installed as a view.
        views_info(
            queries: Vec<ViewCreateRequest>,
            dialect: dataflow_expression::Dialect,
        ) -> Vec<Option<ExprInfo>>
    );

    /// Obtain a `View` that allows you to query the given external view.
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub fn view<I: Into<Relation>>(
        &mut self,
        name: I,
    ) -> impl Future<Output = ReadySetResult<View>> + '_ {
        let request = ViewRequest {
            name: name.into(),
            filter: None,
        };
        self.request_view(request)
    }

    /// Obtain a `View` from the given pool of workers, that allows you to query the given external
    /// view.
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub fn view_from_workers<I: Into<Relation>>(
        &mut self,
        name: I,
        workers: Vec<Url>,
    ) -> impl Future<Output = ReadySetResult<View>> + '_ {
        let request = ViewRequest {
            name: name.into(),
            filter: Some(ViewFilter::Workers(workers)),
        };
        self.request_view(request)
    }

    /// Obtain a 'ViewBuilder' for a specific view that allows you to build a view.
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    /// This is made public for inspection in integration tests and is not meant to be
    /// used to construct views, instead use `view`, which calls this method.
    pub async fn view_builder(&mut self, view_request: ViewRequest) -> ReadySetResult<ViewBuilder> {
        let body: Bytes = self
            .handle
            .ready()
            .await
            .map_err(rpc_err!("ReadySetHandle::view_builder"))?
            .call(ControllerRequest::new(
                "view_builder",
                &view_request,
                self.request_timeout,
            )?)
            .await
            .map_err(rpc_err!("ReadySetHandle::view_builder"))?;

        match bincode::deserialize::<ReadySetResult<Option<ViewBuilder>>>(&body)?
            .map_err(|e| rpc_err_no_downcast("ReadySetHandle::view_builder", e))?
        {
            Some(vb) => Ok(vb),
            None => match view_request.filter {
                Some(ViewFilter::Workers(w)) => Err(ReadySetError::ViewNotFoundInWorkers {
                    name: view_request.name.display_unquoted().to_string(),
                    workers: w,
                }),
                _ => Err(ReadySetError::ViewNotFound(
                    view_request.name.display_unquoted().to_string(),
                )),
            },
        }
    }

    fn request_view(
        &mut self,
        view_request: ViewRequest,
    ) -> impl Future<Output = ReadySetResult<View>> + '_ {
        let views = self.views.clone();
        async move {
            let view_builder = self.view_builder(view_request).await?;
            view_builder.build(views).await
        }
    }

    /// Obtain a `Table` that allows you to perform writes, deletes, and other operations on the
    /// given base table, looking up the table by its name
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub fn table<N>(&mut self, name: N) -> impl Future<Output = ReadySetResult<Table>> + '_
    where
        N: Into<Relation>,
    {
        let name = name.into();
        async move {
            self.request_table(ControllerRequest::new(
                "table_builder",
                &name,
                self.request_timeout,
            )?)
            .await?
            .ok_or_else(|| ReadySetError::TableNotFound {
                name: name.name.clone().into(),
                schema: name.schema.clone().map(Into::into),
            })
        }
    }

    /// Obtain a `Table` that allows you to perform writes, deletes, and other operations on the
    /// given base table, looking up the table by its node index
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub async fn table_by_index(&mut self, ni: NodeIndex) -> ReadySetResult<Table> {
        self.request_table(ControllerRequest::new(
            "table_builder_by_index",
            ni,
            self.request_timeout,
        )?)
        .await?
        .ok_or_else(|| ReadySetError::NoSuchNode(ni.index()))
    }

    fn request_table(
        &mut self,
        req: ControllerRequest,
    ) -> impl Future<Output = ReadySetResult<Option<Table>>> + '_ {
        let domains = self.domains.clone();
        async move {
            let body: Bytes = self
                .handle
                .ready()
                .await
                .map_err(rpc_err!("ReadySetHandle::table"))?
                .call(req)
                .await
                .map_err(rpc_err!("ReadySetHandle::table"))?;

            match bincode::deserialize::<ReadySetResult<Option<TableBuilder>>>(&body)?
                .map_err(|e| rpc_err_no_downcast("ReadySetHandle::table", e))?
            {
                Some(tb) => Ok(Some(tb.build(domains).await)),
                None => Ok(None),
            }
        }
    }

    simple_request!(
        /// Get statistics about the time spent processing different parts of the graph.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        get_statistics() -> stats::GraphStats
    );

    simple_request!(
        /// Flush all partial state, evicting all rows present.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        flush_partial()
    );

    /// Performs a dry-run migration with the given set of queries.
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub async fn dry_run(&mut self, changes: ChangeList) -> ReadySetResult<ExtendRecipeResult> {
        let request = ExtendRecipeSpec::from(changes);

        self.rpc("dry_run", request, self.migration_timeout).await
    }

    /// Extend the existing recipe with the given set of queries.
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub async fn extend_recipe(&mut self, changes: ChangeList) -> ReadySetResult<()> {
        self.extend_recipe_and_wait(changes.into()).await
    }

    /// Send `spec`, and wait for its migration if the controller finishes it in the background.
    async fn extend_recipe_and_wait(&mut self, spec: ExtendRecipeSpec<'_>) -> ReadySetResult<()> {
        match self
            .rpc("extend_recipe", spec, self.migration_timeout)
            .await?
        {
            ExtendRecipeResult::Done => Ok(()),
            ExtendRecipeResult::Pending(migration_id) => {
                antithesis_sdk::assert_reachable!("extend_recipe waited for a pending migration");
                loop {
                    match self.migration_status(migration_id).await? {
                        MigrationStatus::Pending => {
                            tokio::time::sleep(EXTEND_RECIPE_POLL_INTERVAL).await
                        }
                        MigrationStatus::Done => return Ok(()),
                        MigrationStatus::Failed(e) => {
                            antithesis_sdk::assert_reachable!(
                                "extend_recipe reported a pending migration that failed"
                            );
                            return Err(e);
                        }
                    }
                }
            }
        }
    }

    /// Query the status of a pending migration identified by the given `migration_id`.
    pub fn migration_status(
        &mut self,
        migration_id: u64,
    ) -> impl Future<Output = ReadySetResult<MigrationStatus>> + '_ {
        self.rpc::<_, MigrationStatus>("migration_status", migration_id, self.request_timeout)
    }

    /// Asynchronous version of extend_recipe(). The Controller should immediately return an ID that
    /// can be used to query the migration status.
    pub async fn extend_recipe_async(&mut self, changes: ChangeList) -> ReadySetResult<u64> {
        let request = ExtendRecipeSpec::from(changes).concurrently();

        match self
            .rpc("extend_recipe", request, self.migration_timeout)
            .await?
        {
            ExtendRecipeResult::Pending(migration_id) => Ok(migration_id),
            ExtendRecipeResult::Done => {
                internal!("CREATE CACHE CONCURRENTLY did not return migration id")
            }
        }
    }

    /// Extend the existing recipe with the given set of queries and don't require leader ready.
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub async fn extend_recipe_no_leader_ready(
        &mut self,
        changes: ChangeList,
    ) -> ReadySetResult<()> {
        let request = ExtendRecipeSpec {
            require_leader_ready: false,
            ..changes.into()
        };

        self.extend_recipe_and_wait(request).await
    }

    /// Extend the existing recipe with the given set of queries and the schema replication offset
    /// for `catalog`
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub async fn extend_recipe_with_offset<'a>(
        &'a mut self,
        changes: ChangeList,
        catalog: Option<SqlIdentifier>,
        replication_offset: &'a ReplicationOffset,
        require_leader_ready: bool,
    ) -> ReadySetResult<()> {
        let replication_offset = replication_offset.clone();

        let request = ExtendRecipeSpec {
            changes,
            replication_offset: Some(Cow::Owned(replication_offset)),
            catalog,
            require_leader_ready,
            concurrently: false,
        };

        self.extend_recipe_and_wait(request).await
    }

    /// Remove all nodes related to the query with the given name.
    ///
    /// The removal waits behind any running migration and applies once it gets its turn, so the
    /// request is bounded by the migration timeout, as creating a cache is.
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub fn remove_query(
        &mut self,
        name: &Relation,
    ) -> impl Future<Output = ReadySetResult<u64>> + '_ {
        self.rpc("remove_query", name, self.migration_timeout)
    }

    /// Remove all non-base nodes from the graph.
    ///
    /// Bounded by the migration timeout, as [`Self::remove_query`] is.
    ///
    /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
    pub fn remove_all_queries(&mut self) -> impl Future<Output = ReadySetResult<()>> + '_ {
        self.rpc("remove_all_queries", (), self.migration_timeout)
    }

    simple_request!(
        /// Set the schema replication offset for `catalog`, which is stored with the recipe.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        set_schema_replication_offset(
            catalog: Option<SqlIdentifier>,
            replication_offset: Option<&ReplicationOffset>,
        ) -> ()
    );

    simple_request!(
        /// Extract the current schema state as a serializable `SchemaCatalog`.
        ///
        /// This returns a snapshot of the schema information that includes base table schemas,
        /// uncompiled views, custom types, etc. (schema info will be added as needed).
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        schema_catalog() -> SchemaCatalog
    );

    simple_request!(
        /// Fetch a graphviz description of the dataflow graph.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        graphviz(options: GraphvizOptions) -> String
    );

    simple_request!(
        /// Fetch a simplified graphviz description of the dataflow graph.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        simple_graphviz() -> String
    );

    simple_request!(
        /// Replicate the readers associated with the list of queries to the given worker.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        get_instances() -> Vec<(Url, bool)>
    );

    simple_request!(
        /// Query the controller for information about the graph.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        get_info() -> GraphInfo
    );

    simple_request!(
        /// Remove the given external view from the graph.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        remove_node(
            // TODO: this should likely take a view name, and we should verify that it's a Reader.
            view: NodeIndex,
        ) -> ()
    );

    simple_request!(
        /// Get a list of all registered worker URIs.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        workers() -> Vec<Url>
    );

    simple_request!(
        /// Get a list of all registered worker URIs that are currently healthy.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        healthy_workers() -> Vec<Url>
    );

    simple_request!(
        /// Get a map from domain index to the worker running that domain (if any).
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        domains() -> HashMap<DomainIndex, Option<Url>>
    );

    simple_request!(
        /// Get information about all materializations (stateful nodes) within the graph
        materialization_info() -> Vec<MaterializationInfo>
    );

    simple_request!(
        /// Get information about materializations for nodes in a specific cache's subgraph
        materialization_info_for_cache(cache: Relation) -> Vec<MaterializationInfo>
    );

    simple_request!(
        /// Get the url of the current noria controller.
        ///
        /// `Self::poll_ready` must have returned `Async::Ready` before you call this method.
        controller_uri() -> Url
    );

    simple_request!(
        /// Get the replication offset of the schema and of the base tables in `catalog`.
        ///
        /// See [the documentation for
        /// PersistentState](::readyset_dataflow::state::persistent_state) for more information
        /// about replication offsets.
        replication_offsets(catalog: Option<SqlIdentifier>) -> ReplicationOffsets
    );

    simple_request!(
        /// Each base table has an offset up to which data has been persisted to disk, and this
        /// method returns the minimum of those offsets over the base tables in `catalog`. If none
        /// of those tables have unpersisted data, this method returns
        /// `PersistencePoint::Persisted`.
        ///
        /// See [the documentation for PersistentState](::readyset_dataflow::state::persistent_state)
        /// for more information about replication offsets.
        min_persisted_replication_offset(catalog: Option<SqlIdentifier>) -> PersistencePoint
    );

    simple_request!(
        /// Returns the current replication lag status of each catalog's replication channel.
        ///
        /// The lag reporter runs as a background task in the replicator and periodically
        /// updates the status. A channel whose lag reporter has not yet produced a result (e.g.
        /// replication hasn't started) is omitted.
        replication_lag_status() -> Vec<(Option<SqlIdentifier>, ReplicationLagStatus)>
    );

    /// Poll in a loop to wait for all tables to finish compacting
    pub async fn wait_for_all_tables_to_compact(&mut self) -> ReadySetResult<()> {
        let mut poll_interval = WAIT_FOR_ALL_TABLES_TO_COMPACT_MIN_POLL_INTERVAL;
        while !self
            .rpc("all_tables_compacted", (), self.request_timeout)
            .await?
        {
            debug!(
                "Waiting for all tables to compact (sleeping {:?})",
                poll_interval
            );
            tokio::time::sleep(poll_interval).await;
            poll_interval = std::cmp::min(
                poll_interval.saturating_mul(2),
                WAIT_FOR_ALL_TABLES_TO_COMPACT_MAX_POLL_INTERVAL,
            );
        }

        Ok(())
    }

    simple_request!(
        /// Return a map of node indices to key counts.
        node_sizes() -> HashMap<NodeIndex, NodeSize>
    );

    simple_request!(
        /// Return whether the leader is ready or not.
        leader_ready() -> bool
    );

    simple_request!(
        /// Returns the ReadySetControllerStatus struct returned by the leader.
        status() -> ReadySetControllerStatus
    );

    simple_request!(
        /// Returns the params to use when performing adapter rewrites.
        adapter_rewrite_params() -> AdapterRewriteParams
    );

    simple_request!(
        /// Returns the server's release version
        version() -> String
    );

    simple_request!(
        /// Returns the amount of actually allocated memory
        allocated_bytes() -> Option<usize>
    );

    simple_request!(
        /// Set memory limit parameters
        set_memory_limit(
            period: Option<Duration>,
            limit: Option<usize>,
        ) -> ()
    );

    simple_request!(
        /// Evict a single key from a partial index. If no `eviction_request` is provided, a random
        /// key and partial index will be selected. Returns a [`SingleKeyEviction`] if an eviction
        /// occurred.
        evict_single(eviction_request: Option<SingleKeyEviction>) -> Option<SingleKeyEviction>
    );

    simple_request!(
        /// *Test only API*
        /// Evict `key` from the partial index of `node` and propagate the eviction downstream, as
        /// memory pressure can. Returns whether the eviction freed anything.
        evict_key(node: NodeIndex, key: Vec<DfValue>,) -> bool
    );

    simple_request!(
        /// List all replay paths in the graph
        ///
        /// Returns a flattened vector of replay path information suitable for display
        replay_paths() -> Vec<crate::replay_path::ReplayPathInfo>
    );

    #[cfg(feature = "failure_injection")]
    simple_request!(
        /// Set a failpoint with provided name and action
        failpoint(name: String, action: String,) -> ()
    );
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{routing::post, Router};
    use readyset_data::Dialect;

    use super::*;
    use crate::consensus::LocalAuthority;

    /// A handle whose authority names a stub controller that answers every request with 404, and
    /// the number of requests the stub received.
    async fn handle_over_404_stub() -> (ReadySetHandle, Arc<AtomicUsize>) {
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&requests);
        let app = Router::new().fallback(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            async { StatusCode::NOT_FOUND }
        });
        (handle_over_stub(app).await, requests)
    }

    async fn handle_over_stub(app: Router) -> ReadySetHandle {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let authority = Arc::new(Authority::from(LocalAuthority::new()));
        let leader = ControllerDescriptor {
            controller_uri: Url::parse(&format!("http://{addr}")).unwrap(),
            nonce: 1,
        };
        authority.become_leader(leader).await.unwrap();
        ReadySetHandle::make(authority, None, None)
    }

    /// The controller answers a path it does not serve with 404, which no retry changes.
    #[tokio::test]
    async fn an_unknown_endpoint_fails_without_retrying() {
        let (mut handle, requests) = handle_over_404_stub().await;
        let result = tokio::time::timeout(Duration::from_secs(5), handle.flush_partial())
            .await
            .expect("a request to an unknown endpoint did not end within 5 s");
        let error = result.expect_err("a 404 is an error");
        assert!(
            error.any_cause(|e| matches!(e, ReadySetError::UnknownEndpoint)),
            "{error:?}"
        );
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn extend_recipe_preserves_the_migration_failure() {
        let migration_id = 42u64;
        let expected = ReadySetError::RecipeInvariantViolated("scripted failure".into());
        for background in [false, true] {
            let (status, body) = if background {
                (
                    StatusCode::OK,
                    bincode::serialize(&ExtendRecipeResult::Pending(migration_id)).unwrap(),
                )
            } else {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    bincode::serialize(&expected).unwrap(),
                )
            };
            let poll_body = bincode::serialize(&MigrationStatus::Failed(expected.clone())).unwrap();
            let (polled_id, mut polls) = tokio::sync::mpsc::unbounded_channel();
            let app = Router::new()
                .route(
                    "/extend_recipe",
                    post(move || async move { (status, body) }),
                )
                .route(
                    "/migration_status",
                    post(move |body: Bytes| async move {
                        polled_id
                            .send(bincode::deserialize::<u64>(&body).unwrap())
                            .unwrap();
                        poll_body
                    }),
                );
            let mut handle = handle_over_stub(app).await;
            let changes =
                ChangeList::from_strings(vec!["CREATE TABLE t (id INT)"], Dialect::DEFAULT_MYSQL)
                    .unwrap();
            let result =
                tokio::time::timeout(Duration::from_secs(5), handle.extend_recipe(changes))
                    .await
                    .expect("extend_recipe did not finish");
            let error = result.expect_err("the migration failed");
            assert!(error.caused_by_recipe_invariant_violation(), "{error:?}");
            if background {
                assert_eq!(polls.try_recv(), Ok(migration_id));
                assert_eq!(error, expected);
            } else {
                assert!(polls.try_recv().is_err());
                assert!(error.any_cause(|cause| cause == &expected), "{error:?}");
            }
        }
    }
}
