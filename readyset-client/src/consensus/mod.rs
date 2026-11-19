//! Trait for interacting with an consensus system to determine
//! which ReadySet worker acts as the controller, which ReadySet workers exist, detecting failed
//! workers which necessitate changes, and storing cluster wide global state.

use std::collections::{HashMap, HashSet};
use std::fmt::{self, Debug, Display};
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::anyhow;
use async_trait::async_trait;
use clap::ValueEnum;
use enum_dispatch::enum_dispatch;
use readyset_data::{DfType, Dialect};
use readyset_errors::{ReadySetError, ReadySetResult};
use readyset_sql::ast::{
    NonReplicatedRelation, Relation, ShallowCacheAllowlistKind, SqlIdentifier,
};
use replication_offset::ReplicationOffset;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tracing::error;
use url::Url;

pub mod allowed_users;
mod local;
pub mod mcp_tokens;
mod standalone;
pub mod upstream_servers;

pub use self::allowed_users::{AllowedUsersMap, PasswordChange, UserCredentials, UserStore};
pub use self::local::{LocalAuthority, LocalAuthorityStore};
pub use self::mcp_tokens::{McpToken, McpTokenScope, McpTokenStore};
pub use self::standalone::StandaloneAuthority;
pub use self::upstream_servers::{PersistedUpstreamServers, UpstreamServerStore};
use crate::debug::stats::PersistentStats;
use crate::ControllerDescriptor;

// This should be an associated type on Authority but since Authority will only have one possible
// type inside of ReadySet, we are using a type alias here instead.
// If Authority ever moves out of ReadySet, it should become an associated type.
// LeaderPayload must be Serialize + DeserializeOwned + PartialEq
type LeaderPayload = ControllerDescriptor;

pub type WorkerId = String;

const CACHE_DDL_REQUESTS_PATH: &str = "cache_ddl_requests";
const SHALLOW_CACHE_DDL_REQUESTS_PATH: &str = "shallow_cache_ddl_requests";
const SHALLOW_CACHE_ALLOWLIST_PATH: &str = "shallow_cache_allowlist";
const SHALLOW_CACHE_VARIABLES_ALLOWLIST_PATH: &str = "shallow_cache_variables_allowlist";
const SHALLOW_CACHE_SCHEMAS_ALLOWLIST_PATH: &str = "shallow_cache_schemas_allowlist";
const PERSISTENT_STATS_PATH: &str = "persistent_stats";
const SCHEMA_REPLICATION_OFFSET_PATH: &str = "schema_replication_offset";
const CATALOG_SCHEMA_REPLICATION_OFFSETS_PATH: &str = "catalog_schema_replication_offsets";
const REPLICATION_CATALOGS_PATH: &str = "replication_catalogs";
const SCHEMA_CATALOG_PATH: &str = "schema_catalog";
const CUSTOM_TYPES_PATH: &str = "custom_types";
const NON_REPLICATED_RELATIONS_PATH: &str = "non_replicated_relations";

#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct CacheDDLRequest {
    pub unparsed_stmt: String,
    pub schema_search_path: Vec<SqlIdentifier>,
    /// The catalog the cache uses, if different from that of the upstream URL. Earlier versions
    /// stored this key as `database`.
    #[serde(alias = "database")]
    pub catalog: Option<SqlIdentifier>,
    pub dialect: Dialect,
    #[serde(default)]
    pub cache_name: Option<Relation>,
}

/// One entry in the persisted schema catalog: canonical DDL text for a table or view that
/// Readyset has accepted from upstream.
///
/// At controller startup, each entry is re-parsed and replayed through `apply_changelist`
/// to rebuild the table and view portions of the in-memory schema registry.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct SchemaCatalogEntry {
    /// Canonical SQL text (e.g. `CREATE TABLE "schema"."name" (...)`). Schema-qualified.
    pub unparsed_stmt: String,
    /// Schema search path under which `unparsed_stmt` should be re-parsed and resolved on replay.
    pub schema_search_path: Vec<SqlIdentifier>,
    /// Dialect under which `unparsed_stmt` should be re-parsed on replay.
    pub dialect: Dialect,
    /// The catalog of the table or view, which `unparsed_stmt` omits.
    #[serde(default)]
    pub catalog: Option<SqlIdentifier>,
}

/// A user-defined custom type persisted for replay at controller startup.  (`CREATE TYPE` is
/// not handled by the parser.)
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedCustomType {
    pub name: Relation,
    pub ty: DfType,
}

/// A response to a `worker_heartbeat`, to inform the worker of its
/// status within the system.
#[derive(Debug, PartialEq, Eq)]
pub enum AuthorityWorkerHeartbeatResponse {
    Alive,
    Failed,
}

/// The set of possible results to retrieving the new leader.
#[derive(Debug, PartialEq, Eq)]
pub enum GetLeaderResult {
    NewLeader(LeaderPayload),
    Unchanged,
    NoLeader,
}

/// Initial registration request body, sent from workers to controllers.
/// ///
/// (used for the `/worker_rx/register` route)
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct WorkerDescriptor {
    /// URI at which the worker can be reached.
    pub worker_uri: Url,
    /// Socket address the worker listens on for data-plane read queries.
    pub reader_addr: SocketAddr,
    /// True if this worker may become a leader
    pub leader_eligible: bool,
}

pub trait UpdateInPlace<E, F, P>: Send + Sync
where
    F: FnMut(Option<&mut P>) -> Result<(), E>,
{
    /// An optimized method to update the controller state in place, the update is performed with
    /// the provided `f` closure.
    fn update_controller_in_place(&self, f: F) -> Result<(), E>;
}

#[async_trait]
#[enum_dispatch]
pub trait AuthorityControl: Send + Sync {
    /// If this [`AuthorityControl`] also implements the optimized [`UpdateInPlace`] trait, returns
    /// self as [`UpdateInPlace`], so caller can use optimized method instead.
    fn as_local<E, F, P>(&self) -> Option<&dyn UpdateInPlace<E, F, P>>
    where
        P: 'static,
        F: FnMut(Option<&mut P>) -> Result<(), E>,
    {
        None
    }

    /// Initializes the authority. This performs any initialization that the authority client
    /// needs to perform with the backend. This should be performed before any other
    /// calls are made to AuthorityControl functions.
    /// TODO(justin): Existing authorities should guarantee authority usage adheres to calling
    /// init() before other functionality.
    async fn init(&self) -> ReadySetResult<()>;

    /// Attempt to become leader with a specific payload. The payload should be something that can
    /// be deserialized to get the information on how to connect to the leader. If it is successful
    /// the this will return Some(payload), otherwise None and another instance has become leader.
    async fn become_leader(&self, payload: LeaderPayload) -> ReadySetResult<Option<LeaderPayload>>;

    /// Voluntarily give up leadership, allowing another node to become leader. It is extremely
    /// important that the node calling this function is actually the leader.
    async fn surrender_leadership(&self) -> ReadySetResult<()>;

    /// Returns the payload for the current leader, blocking if there is not currently a leader.
    /// This method is intended for clients to determine the current leader.
    async fn get_leader(&self) -> ReadySetResult<LeaderPayload>;

    /// Non-blocking call to retrieve a change in the authorities leader state.
    async fn try_get_leader(&self) -> ReadySetResult<GetLeaderResult>;

    /// Do a non-blocking read at the indicated key.
    async fn try_read<P>(&self, path: &str) -> ReadySetResult<Option<P>>
    where
        P: DeserializeOwned;

    // Temporarily here to support arbitrary introspection into the authority. Will replace with
    // better functions later.
    async fn try_read_raw(&self, path: &str) -> ReadySetResult<Option<Vec<u8>>>;

    /// Repeatedly attempts to do a read modify write operation. Each attempt consists of a read of
    /// the indicated node, a call to `f` with the data read (or None if the node did not exist),
    /// and finally a write back to the node if it hasn't changed from when it was originally
    /// written. The process aborts when a write succeeds or a call to `f` returns `Err`. In either
    /// case, returns the last value produced by `f`.
    async fn read_modify_write<F, P, E>(&self, path: &str, f: F) -> ReadySetResult<Result<P, E>>
    where
        F: Send + FnMut(Option<P>) -> Result<P, E>,
        P: Send + Serialize + DeserializeOwned,
        E: Send;

    /// Register a worker with their descriptor. Returns a unique identifier that represents this
    /// worker if successful.
    async fn register_worker(&self, payload: WorkerDescriptor) -> ReadySetResult<Option<WorkerId>>
    where
        WorkerDescriptor: Serialize;

    /// Workers run this function on a regular cadence to confirm current state. Returns a response
    /// for next actions for this particular worker or if it should continue being a worker.
    async fn worker_heartbeat(
        &self,
        id: WorkerId,
    ) -> ReadySetResult<AuthorityWorkerHeartbeatResponse>;

    /// Retrieves the current set of workers from the authority.
    async fn get_workers(&self) -> ReadySetResult<HashSet<WorkerId>>;

    /// Retrieves the worker data for a set of workers.
    async fn worker_data(
        &self,
        worker_ids: Vec<WorkerId>,
    ) -> ReadySetResult<HashMap<WorkerId, WorkerDescriptor>>;

    /// Repeatedly attempts to update the controller state. Each attempt consists of a read of
    /// the indicated node, a call to `f` with the data read (or None if the node did not exist),
    /// and finally a write back to the node if it hasn't changed from when it was originally
    /// written. The process aborts when a write succeeds or a call to `f` returns `Err`. In either
    /// case, returns the last value produced by `f`.
    /// In addition some implementors of the trait may apply the method `u` to the stored copy of
    /// the value only.
    /// `s` provides a mapping of the controller state to its schema replication offset--opaque at
    /// this level due to there being a cyclic dependency.
    async fn update_controller_state<F, S, U, P: 'static, R, E>(
        &self,
        f: F,
        s: S,
        u: U,
    ) -> ReadySetResult<Result<P, E>>
    where
        F: Send + FnMut(Option<P>) -> Result<P, E>, // How to change the ControllerState
        S: Send + Fn(&P) -> Option<R>,              // Extract ReplicationOffset
        U: Send + FnMut(&mut P),                    // Apply to the copy of ControllerState only
        P: Send + Serialize + DeserializeOwned + Clone, // opaque ControllerState
        R: Send + Serialize + DeserializeOwned + Clone, // opaque ReplicationOffset
        E: Send;

    /// Overwrite the controller state with the given value, without regard for what was stored
    /// there before.
    async fn overwrite_controller_state<P>(&self, state: P) -> ReadySetResult<()>
    where
        P: Send + Serialize + 'static;

    /// Return the list of cache ddl requests (CREATE CACHE or DROP CACHE) statements that have been
    /// run against this ReadySet deployment.
    ///
    /// This is stored separately from the controller state so that it's always available, using
    /// backwards-compatible serialization, for if the controller state can't be deserialized
    async fn cache_ddl_requests(&self) -> ReadySetResult<Vec<CacheDDLRequest>> {
        self.ddl_requests(CACHE_DDL_REQUESTS_PATH).await
    }

    async fn shallow_cache_ddl_requests(&self) -> ReadySetResult<Vec<CacheDDLRequest>> {
        self.ddl_requests(SHALLOW_CACHE_DDL_REQUESTS_PATH).await
    }

    async fn ddl_requests(&self, path: &str) -> ReadySetResult<Vec<CacheDDLRequest>> {
        Ok(self.try_read::<Vec<String>>(path)
            .await?
            .unwrap_or_default()
            .into_iter()
            .filter_map(|v| match serde_json::from_slice(v.as_bytes()) {
                Ok(val) => Some(val),
                Err(err) => {
                    error!(%err, "Failed to deserialize CacheDDLRequest. Cache will not be re-created");
                    None
                }
            }).collect())
    }

    /// Insert a new cache ddl request that has been run
    /// against this ReadySet deployment
    ///
    /// These are stored separately from the controller state so that it's always available, using
    /// backwards-compatible serialization, for if the controller state can't be deserialized
    async fn add_cache_ddl_request(&self, cache_ddl_req: CacheDDLRequest) -> ReadySetResult<()> {
        let name = cache_ddl_req.cache_name.clone();
        let cache_ddl_req = serde_json::ser::to_string(&cache_ddl_req)?;
        modify_cache_ddl_requests(self, move |stmts| {
            if let Some(name) = &name {
                stmts.retain(|stmt| cache_ddl_request_name(stmt).as_ref() != Some(name));
            }
            stmts.push(cache_ddl_req.clone());
        })
        .await
    }

    async fn add_shallow_cache_ddl_request(
        &self,
        cache_ddl_req: CacheDDLRequest,
    ) -> ReadySetResult<()> {
        let name = cache_ddl_req.cache_name.clone();
        let cache_ddl_req = serde_json::ser::to_string(&cache_ddl_req)?;
        modify_shallow_cache_ddl_requests(self, move |stmts| {
            if let Some(name) = &name {
                stmts.retain(|stmt| cache_ddl_request_name(stmt).as_ref() != Some(name));
            }
            stmts.push(cache_ddl_req.clone());
        })
        .await
    }

    /// Removes the provided statement from the store.
    async fn remove_cache_ddl_request(&self, cache_ddl_req: CacheDDLRequest) -> ReadySetResult<()> {
        modify_cache_ddl_requests(self, move |stmts| {
            stmts.retain(|stmt| !cache_ddl_request_matches(stmt, &cache_ddl_req));
        })
        .await
    }

    async fn remove_shallow_cache_ddl_request(
        &self,
        cache_ddl_req: CacheDDLRequest,
    ) -> ReadySetResult<()> {
        modify_shallow_cache_ddl_requests(self, move |stmts| {
            stmts.retain(|stmt| !cache_ddl_request_matches(stmt, &cache_ddl_req));
        })
        .await
    }

    /// Removes `CREATE CACHE` request for `name`, returning whether any entry matched.
    async fn remove_cache_ddl_requests_named(&self, name: &Relation) -> ReadySetResult<bool> {
        let removed = Arc::new(AtomicBool::new(false));
        let flag = removed.clone();
        let name = name.clone();
        modify_cache_ddl_requests(self, move |stmts| {
            let before = stmts.len();
            stmts.retain(|stmt| cache_ddl_request_name(stmt).as_ref() != Some(&name));
            flag.store(stmts.len() != before, Ordering::Relaxed);
        })
        .await?;
        Ok(removed.load(Ordering::Relaxed))
    }

    /// Shallow counterpart to [`AuthorityControl::remove_cache_ddl_requests_named`].
    async fn remove_shallow_cache_ddl_requests_named(
        &self,
        name: &Relation,
    ) -> ReadySetResult<bool> {
        let removed = Arc::new(AtomicBool::new(false));
        let flag = removed.clone();
        let name = name.clone();
        modify_shallow_cache_ddl_requests(self, move |stmts| {
            let before = stmts.len();
            stmts.retain(|stmt| cache_ddl_request_name(stmt).as_ref() != Some(&name));
            flag.store(stmts.len() != before, Ordering::Relaxed);
        })
        .await?;
        Ok(removed.load(Ordering::Relaxed))
    }

    /// Remove the stored cache ddl requests in `catalog`.
    async fn remove_cache_ddl_requests_for_catalog(
        &self,
        catalog: &SqlIdentifier,
    ) -> ReadySetResult<()> {
        let catalog = Some(catalog.clone());
        modify_cache_ddl_requests(self, move |stmts| {
            stmts.retain(|stmt| {
                !serde_json::from_str::<CacheDDLRequest>(stmt)
                    .is_ok_and(|req| req.catalog == catalog)
            });
        })
        .await
    }

    /// Removes all stored cache ddl requests
    async fn remove_all_cache_ddl_requests(&self) -> ReadySetResult<()> {
        modify_cache_ddl_requests(self, move |stmts| {
            stmts.clear();
        })
        .await
    }

    async fn remove_all_shallow_cache_ddl_requests(&self) -> ReadySetResult<()> {
        modify_shallow_cache_ddl_requests(self, move |stmts| {
            stmts.clear();
        })
        .await
    }

    /// Returns one of the operator-managed shallow-cache allowlists (selected by
    /// `kind`): names that are eligible for shallow-cache auto-creation even
    /// though they would otherwise be denied (a builtin on a deny-list, a
    /// session/user variable, or a system schema).
    ///
    /// Stored separately from the controller state, like the cache ddl requests
    /// above, so it is always available even if the controller state can't be
    /// deserialized.
    async fn shallow_cache_allowlist(
        &self,
        kind: ShallowCacheAllowlistKind,
    ) -> ReadySetResult<Vec<String>> {
        Ok(self
            .try_read::<Vec<String>>(shallow_cache_allowlist_path(kind))
            .await?
            .unwrap_or_default())
    }

    /// Add a name to the given shallow-cache allowlist. Idempotent.
    async fn add_shallow_cache_allowed(
        &self,
        kind: ShallowCacheAllowlistKind,
        name: String,
    ) -> ReadySetResult<()> {
        modify_ddl_requests(self, shallow_cache_allowlist_path(kind), move |names| {
            if !names.contains(&name) {
                names.push(name.clone());
            }
        })
        .await
    }

    /// Remove a name from the given shallow-cache allowlist.
    async fn remove_shallow_cache_allowed(
        &self,
        kind: ShallowCacheAllowlistKind,
        name: String,
    ) -> ReadySetResult<()> {
        modify_ddl_requests(self, shallow_cache_allowlist_path(kind), move |names| {
            names.retain(|n| *n != name);
        })
        .await
    }

    /// Add or remove several names in a single authority round-trip, so a
    /// multi-name `ALTER READYSET ... SHALLOW CACHE ALLOWED <kind> a, b, c` is
    /// atomic: it either persists every change or none, rather than leaving a
    /// prefix applied if a later write fails. `add` chooses the direction; adds
    /// are idempotent and removes tolerate absent names.
    async fn modify_shallow_cache_allowlist(
        &self,
        kind: ShallowCacheAllowlistKind,
        add: bool,
        names: Vec<String>,
    ) -> ReadySetResult<()> {
        modify_ddl_requests(self, shallow_cache_allowlist_path(kind), move |current| {
            for name in &names {
                if add {
                    if !current.contains(name) {
                        current.push(name.clone());
                    }
                } else {
                    current.retain(|n| n != name);
                }
            }
        })
        .await
    }

    /// Returns stats persisted in the authority. Wrapper around `Self::try_read`.
    async fn persistent_stats(&self) -> ReadySetResult<Option<PersistentStats>> {
        self.try_read(PERSISTENT_STATS_PATH).await
    }

    /// Update the stats persisted in the authority. Wrapper around `read_modify_write`.
    async fn update_persistent_stats<F>(&self, f: F) -> ReadySetResult<PersistentStats>
    where
        F: Send + FnMut(Option<PersistentStats>) -> ReadySetResult<PersistentStats>,
    {
        self.read_modify_write(PERSISTENT_STATS_PATH, f)
            .await
            .and_then(std::convert::identity)
    }

    /// Returns the stored schema [`ReplicationOffset`], if present. Wrapper around Self::try_read
    async fn schema_replication_offset(&self) -> ReadySetResult<Option<ReplicationOffset>> {
        self.try_read(SCHEMA_REPLICATION_OFFSET_PATH).await
    }

    /// Persists the schema [`ReplicationOffset`] to its own Authority key so it survives a
    /// controller restart and graph regeneration independently of any other state.
    async fn overwrite_schema_replication_offset(
        &self,
        offset: ReplicationOffset,
    ) -> ReadySetResult<()> {
        self.read_modify_write::<_, ReplicationOffset, ReadySetError>(
            SCHEMA_REPLICATION_OFFSET_PATH,
            move |_| Ok(offset.clone()),
        )
        .await??;
        Ok(())
    }

    /// Return the stored schema [`ReplicationOffset`] for each `Some` catalog.
    async fn catalog_schema_replication_offsets(
        &self,
    ) -> ReadySetResult<HashMap<SqlIdentifier, ReplicationOffset>> {
        Ok(self
            .try_read::<Vec<(SqlIdentifier, ReplicationOffset)>>(
                CATALOG_SCHEMA_REPLICATION_OFFSETS_PATH,
            )
            .await?
            .unwrap_or_default()
            .into_iter()
            .collect())
    }

    /// Persist the schema [`ReplicationOffset`] for each `Some` catalog. The offsets are stored
    /// as a list of pairs because JSON map keys must be strings, and [`SqlIdentifier`] serializes
    /// as bytes.
    async fn overwrite_catalog_schema_replication_offsets(
        &self,
        offsets: HashMap<SqlIdentifier, ReplicationOffset>,
    ) -> ReadySetResult<()> {
        let offsets: Vec<_> = offsets.into_iter().collect();
        self.read_modify_write::<_, Vec<(SqlIdentifier, ReplicationOffset)>, ReadySetError>(
            CATALOG_SCHEMA_REPLICATION_OFFSETS_PATH,
            move |_| Ok(offsets.clone()),
        )
        .await??;
        Ok(())
    }

    /// Return the catalogs replicated in addition to the URL's catalog, or `None` if the key has
    /// never been written.
    async fn load_replication_catalogs(&self) -> ReadySetResult<Option<Vec<String>>> {
        self.try_read(REPLICATION_CATALOGS_PATH).await
    }

    /// Return the catalogs replicated in addition to the URL's catalog, initializing them from
    /// `bootstrap` if the key does not exist yet. Atomic: the first writer wins.
    async fn load_or_init_replication_catalogs(
        &self,
        bootstrap: Vec<String>,
    ) -> ReadySetResult<Vec<String>> {
        self.read_modify_write::<_, Vec<String>, ReadySetError>(
            REPLICATION_CATALOGS_PATH,
            move |stored| Ok(stored.unwrap_or_else(|| bootstrap.clone())),
        )
        .await?
    }

    /// Add `catalogs` to the catalogs replicated in addition to the URL's catalog, returning the
    /// new list. The stored list must still match `expected`, which also seeds the key when it is
    /// absent.
    async fn add_replication_catalogs(
        &self,
        expected: Vec<String>,
        catalogs: Vec<String>,
    ) -> ReadySetResult<Vec<String>> {
        self.read_modify_write::<_, Vec<String>, ReadySetError>(
            REPLICATION_CATALOGS_PATH,
            move |stored| {
                let mut list = stored.unwrap_or_else(|| expected.clone());
                if list != expected {
                    return Err(ReadySetError::BadRequest(
                        "replicated database list changed while this statement was validating; \
                         retry the statement"
                            .into(),
                    ));
                }
                list.extend(catalogs.iter().cloned());
                Ok(list)
            },
        )
        .await?
    }

    /// Remove `catalogs` from the catalogs replicated in addition to the URL's catalog, returning
    /// the new list.
    async fn remove_replication_catalogs(
        &self,
        catalogs: Vec<String>,
    ) -> ReadySetResult<Vec<String>> {
        self.read_modify_write::<_, Vec<String>, ReadySetError>(
            REPLICATION_CATALOGS_PATH,
            move |stored| {
                let mut list = stored.unwrap_or_default();
                list.retain(|catalog| !catalogs.contains(catalog));
                Ok(list)
            },
        )
        .await?
    }

    /// Returns the persisted schema catalog: one entry per relation or type Readyset has
    /// accepted from upstream. At controller startup, these are re-parsed and replayed to
    /// rebuild the in-memory schema registry.
    ///
    /// Stored separately from the controller state so that an unreadable controller blob does
    /// not lose the schema; an individual unparseable entry is logged and skipped without
    /// blocking the rest of the catalog.
    async fn schema_catalog_entries(&self) -> ReadySetResult<Vec<SchemaCatalogEntry>> {
        Ok(self
            .try_read::<Vec<String>>(SCHEMA_CATALOG_PATH)
            .await?
            .unwrap_or_default()
            .into_iter()
            .filter_map(|v| match serde_json::from_slice(v.as_bytes()) {
                Ok(val) => Some(val),
                Err(err) => {
                    error!(%err, "Failed to deserialize SchemaCatalogEntry; entry will not be replayed");
                    None
                }
            })
            .collect())
    }

    /// Replaces the persisted schema catalog with the given list.
    ///
    /// The catalog is rebuilt from the in-memory registry on every schema-mutating commit, so
    /// this is a wholesale overwrite rather than an append/remove pair.
    async fn overwrite_schema_catalog(
        &self,
        entries: Vec<SchemaCatalogEntry>,
    ) -> ReadySetResult<()> {
        let encoded: Vec<String> = entries
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<_, _>>()?;
        self.read_modify_write::<_, Vec<String>, ReadySetError>(SCHEMA_CATALOG_PATH, move |_| {
            Ok(encoded.clone())
        })
        .await??;
        Ok(())
    }

    /// Returns the persisted custom types Readyset has accepted from upstream.
    async fn custom_types(&self) -> ReadySetResult<Vec<PersistedCustomType>> {
        Ok(self
            .try_read::<Vec<String>>(CUSTOM_TYPES_PATH)
            .await?
            .unwrap_or_default()
            .into_iter()
            .filter_map(|v| match serde_json::from_slice(v.as_bytes()) {
                Ok(val) => Some(val),
                Err(err) => {
                    error!(%err, "Failed to deserialize PersistedCustomType; entry will not be replayed");
                    None
                }
            })
            .collect())
    }

    /// Replaces the persisted custom types list.
    async fn overwrite_custom_types(
        &self,
        entries: Vec<PersistedCustomType>,
    ) -> ReadySetResult<()> {
        let encoded: Vec<String> = entries
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<_, _>>()?;
        self.read_modify_write::<_, Vec<String>, ReadySetError>(CUSTOM_TYPES_PATH, move |_| {
            Ok(encoded.clone())
        })
        .await??;
        Ok(())
    }

    /// Returns the persisted non-replicated relation markers: upstream relations Readyset knows
    /// about but does not replicate (excluded by configuration, partitioned, unsupported type,
    /// etc.). Persisted separately because these markers have no SQL DDL form.
    async fn non_replicated_relations(&self) -> ReadySetResult<Vec<NonReplicatedRelation>> {
        Ok(self
            .try_read::<Vec<String>>(NON_REPLICATED_RELATIONS_PATH)
            .await?
            .unwrap_or_default()
            .into_iter()
            .filter_map(|v| match serde_json::from_slice(v.as_bytes()) {
                Ok(val) => Some(val),
                Err(err) => {
                    error!(%err, "Failed to deserialize NonReplicatedRelation; entry will not be replayed");
                    None
                }
            })
            .collect())
    }

    /// Replaces the persisted non-replicated relations list.
    async fn overwrite_non_replicated_relations(
        &self,
        entries: Vec<NonReplicatedRelation>,
    ) -> ReadySetResult<()> {
        let encoded: Vec<String> = entries
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<_, _>>()?;
        self.read_modify_write::<_, Vec<String>, ReadySetError>(
            NON_REPLICATED_RELATIONS_PATH,
            move |_| Ok(encoded.clone()),
        )
        .await??;
        Ok(())
    }
}

fn cache_ddl_request_name(raw: &str) -> Option<Relation> {
    serde_json::from_str::<CacheDDLRequest>(raw)
        .ok()
        .and_then(|req| req.cache_name)
}

/// Return whether the stored entry `stored` holds `req`.
fn cache_ddl_request_matches(stored: &str, req: &CacheDDLRequest) -> bool {
    serde_json::from_str::<CacheDDLRequest>(stored).is_ok_and(|stored| stored == *req)
}

async fn modify_ddl_requests<A, F>(authority: &A, path: &str, mut f: F) -> ReadySetResult<()>
where
    A: AuthorityControl + ?Sized,
    F: FnMut(&mut Vec<String>) + Send,
{
    authority
        .read_modify_write::<_, Vec<String>, ReadySetError>(path, move |stmts| {
            let mut stmts = stmts.unwrap_or_default();
            f(&mut stmts);
            Ok(stmts)
        })
        .await??;

    Ok(())
}

async fn modify_cache_ddl_requests<A, F>(authority: &A, f: F) -> ReadySetResult<()>
where
    A: AuthorityControl + ?Sized,
    F: FnMut(&mut Vec<String>) + Send,
{
    modify_ddl_requests(authority, CACHE_DDL_REQUESTS_PATH, f).await
}

async fn modify_shallow_cache_ddl_requests<A, F>(authority: &A, f: F) -> ReadySetResult<()>
where
    A: AuthorityControl + ?Sized,
    F: FnMut(&mut Vec<String>) + Send,
{
    modify_ddl_requests(authority, SHALLOW_CACHE_DDL_REQUESTS_PATH, f).await
}

/// The authority key backing the shallow-cache allowlist for `kind`. Each kind
/// is stored under its own key so their `ALTER`s stay independent and atomic.
const fn shallow_cache_allowlist_path(kind: ShallowCacheAllowlistKind) -> &'static str {
    match kind {
        ShallowCacheAllowlistKind::Function => SHALLOW_CACHE_ALLOWLIST_PATH,
        ShallowCacheAllowlistKind::Variable => SHALLOW_CACHE_VARIABLES_ALLOWLIST_PATH,
        ShallowCacheAllowlistKind::Schema => SHALLOW_CACHE_SCHEMAS_ALLOWLIST_PATH,
    }
}

/// Enum that dispatches calls to the `AuthorityControl` trait to
/// the respective variant.
#[allow(clippy::large_enum_variant)]
#[enum_dispatch(AuthorityControl)]
pub enum Authority {
    LocalAuthority,
    StandaloneAuthority,
}

impl Debug for Authority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Authority::LocalAuthority(_) => f.write_str("LocalAuthority"),
            Authority::StandaloneAuthority(_) => f.write_str("StandaloneAuthority"),
        }
    }
}

impl Authority {
    pub fn is_single_process(&self) -> bool {
        matches!(
            self,
            Self::LocalAuthority(..) | Self::StandaloneAuthority(..)
        )
    }
}

/// Enum that mirrors Authority that parses command line arguments.
#[derive(Clone, Debug, Eq, PartialEq, ValueEnum)]
pub enum AuthorityType {
    Local,
    Standalone,
}

impl FromStr for AuthorityType {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "local" => Ok(AuthorityType::Local),
            "standalone" => Ok(AuthorityType::Standalone),
            other => Err(anyhow!("Invalid authority type: {}", other)),
        }
    }
}

impl Display for AuthorityType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self {
            AuthorityType::Local => write!(f, "local"),
            AuthorityType::Standalone => write!(f, "standalone"),
        }
    }
}

impl AuthorityType {
    pub fn to_authority(&self, addr: &str, deployment: &str) -> ReadySetResult<Authority> {
        match self {
            AuthorityType::Local => Ok(Authority::from(LocalAuthority::new())),
            AuthorityType::Standalone => Ok(Authority::from(
                StandaloneAuthority::new(addr, deployment).map_err(|e| {
                    ReadySetError::Internal(format!(
                        "failed to create standalone authority at '{}' for deployment '{}': {}",
                        addr, deployment, e
                    ))
                })?,
            )),
        }
    }
}

#[cfg(test)]
mod cache_ddl_tests {
    use super::*;

    fn req(stmt: &str, name: Option<&str>) -> CacheDDLRequest {
        CacheDDLRequest {
            unparsed_stmt: stmt.to_string(),
            schema_search_path: vec![],
            catalog: None,
            dialect: Dialect::DEFAULT_POSTGRESQL,
            cache_name: name.map(Relation::from),
        }
    }

    /// Serialize `req` without some of the newer keys.
    fn legacy_entry(req: &CacheDDLRequest) -> String {
        let mut value = serde_json::to_value(req).unwrap();
        let map = value.as_object_mut().unwrap();
        map.remove("catalog");
        map.remove("cache_name");
        value.to_string()
    }

    #[tokio::test]
    async fn remove_cache_ddl_request_removes_legacy_entry() {
        let authority = LocalAuthority::new();
        let entry = legacy_entry(&req("CREATE CACHE FROM SELECT 1", None));
        modify_cache_ddl_requests(&authority, move |stmts| stmts.push(entry.clone()))
            .await
            .unwrap();
        let recovered = authority.cache_ddl_requests().await.unwrap();
        assert_eq!(recovered.len(), 1);
        authority
            .remove_cache_ddl_request(recovered[0].clone())
            .await
            .unwrap();
        assert!(authority.cache_ddl_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn remove_shallow_cache_ddl_request_removes_legacy_entry() {
        let authority = LocalAuthority::new();
        let entry = legacy_entry(&req("CREATE SHALLOW CACHE FROM SELECT 1", None));
        modify_shallow_cache_ddl_requests(&authority, move |stmts| stmts.push(entry.clone()))
            .await
            .unwrap();
        let recovered = authority.shallow_cache_ddl_requests().await.unwrap();
        assert_eq!(recovered.len(), 1);
        authority
            .remove_shallow_cache_ddl_request(recovered[0].clone())
            .await
            .unwrap();
        assert!(authority
            .shallow_cache_ddl_requests()
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn remove_shallow_cache_ddl_request_keeps_other_catalog() {
        let authority = LocalAuthority::new();
        let url_catalog = req("CREATE SHALLOW CACHE FROM SELECT 1", None);
        let other_catalog = CacheDDLRequest {
            catalog: Some("db2".into()),
            ..url_catalog.clone()
        };
        authority
            .add_shallow_cache_ddl_request(url_catalog.clone())
            .await
            .unwrap();
        authority
            .add_shallow_cache_ddl_request(other_catalog.clone())
            .await
            .unwrap();
        authority
            .remove_shallow_cache_ddl_request(url_catalog)
            .await
            .unwrap();
        assert_eq!(
            authority.shallow_cache_ddl_requests().await.unwrap(),
            vec![other_catalog]
        );
    }

    #[tokio::test]
    async fn add_cache_ddl_request_is_idempotent_by_name() {
        let authority = LocalAuthority::new();
        authority
            .add_cache_ddl_request(req("CREATE CACHE foo FROM SELECT 1", Some("foo")))
            .await
            .unwrap();
        authority
            .add_cache_ddl_request(req("CREATE CACHE foo FROM SELECT 1", Some("foo")))
            .await
            .unwrap();
        assert_eq!(authority.cache_ddl_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn remove_cache_ddl_requests_named_removes_match() {
        let authority = LocalAuthority::new();
        authority
            .add_cache_ddl_request(req("CREATE CACHE foo FROM SELECT 1", Some("foo")))
            .await
            .unwrap();
        let removed = authority
            .remove_cache_ddl_requests_named(&"foo".into())
            .await
            .unwrap();
        assert!(removed);
        assert!(authority.cache_ddl_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn remove_cache_ddl_requests_for_catalog_keeps_other_catalogs() {
        let authority = LocalAuthority::new();
        let url_catalog = req("CREATE CACHE foo FROM SELECT 1", Some("foo"));
        let mut kept = req("CREATE CACHE bar FROM SELECT 1", Some("bar"));
        kept.catalog = Some("db2".into());
        let mut dropped = req("CREATE CACHE baz FROM SELECT 1", Some("baz"));
        dropped.catalog = Some("db3".into());
        for request in [&url_catalog, &kept, &dropped] {
            authority
                .add_cache_ddl_request(request.clone())
                .await
                .unwrap();
        }
        authority
            .remove_cache_ddl_requests_for_catalog(&"db3".into())
            .await
            .unwrap();
        assert_eq!(
            authority.cache_ddl_requests().await.unwrap(),
            vec![url_catalog, kept]
        );
    }

    #[tokio::test]
    async fn remove_cache_ddl_requests_named_reports_no_match() {
        let authority = LocalAuthority::new();
        authority
            .add_cache_ddl_request(req("CREATE CACHE foo FROM SELECT 1", Some("foo")))
            .await
            .unwrap();
        let removed = authority
            .remove_cache_ddl_requests_named(&"bar".into())
            .await
            .unwrap();
        assert!(!removed);
        assert_eq!(authority.cache_ddl_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn shallow_remove_named_is_independent() {
        let authority = LocalAuthority::new();
        authority
            .add_shallow_cache_ddl_request(req("CREATE CACHE foo FROM SELECT 1", Some("foo")))
            .await
            .unwrap();
        authority
            .add_shallow_cache_ddl_request(req("CREATE CACHE foo FROM SELECT 1", Some("foo")))
            .await
            .unwrap();
        assert_eq!(
            authority.shallow_cache_ddl_requests().await.unwrap().len(),
            1
        );
        let removed = authority
            .remove_shallow_cache_ddl_requests_named(&"foo".into())
            .await
            .unwrap();
        assert!(removed);
        assert!(authority
            .shallow_cache_ddl_requests()
            .await
            .unwrap()
            .is_empty());
    }
}
