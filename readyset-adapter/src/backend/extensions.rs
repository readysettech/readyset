//! Readyset's SQL extensions: `CREATE CACHE`, `DROP CACHE`, `EXPLAIN ...`, `SHOW ...` and
//! `ALTER READYSET ...`, along with the MCP-token and user-management statements that share
//! their dispatch.
//!
//! [`Backend::query_readyset_extensions`] is the entry point; every other function here serves
//! it. These statements are answered by the adapter itself rather than being planned as reads
//! or proxied upstream, so they share nothing with the query path but the session state they
//! report on.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use database_utils::tls::ServerCertVerification;
use database_utils::{UpstreamServers, validate_servers};
use itertools::Itertools;
use readyset_client::consensus::mcp_tokens::McpTokenStore;
use readyset_client::consensus::mcp_tokens::{McpToken, McpTokenScope as AuthorityMcpTokenScope};
use readyset_client::consensus::{
    AllowedUsersMap, Authority, AuthorityControl, CacheDDLRequest, PasswordChange,
    PersistedUpstreamServers, UpstreamServerStore, UserStore,
};
use readyset_client::post_processing::Results;
use readyset_client::recipe::CacheExpr;
use readyset_client::schema::{ColumnSchema, SelectSchema};
use readyset_client::status::CacheProperties;
use readyset_client::{CacheMode, PlaceholderIdx, ShallowViewRequest, ViewCreateRequest, query::*};
use readyset_client_metrics::{
    QueryDestination, QueryExecutionEvent, ReadysetExecutionEvent, SqlQueryType,
};
use readyset_data::{DfType, DfValue};
use readyset_errors::{ReadySetError, ReadySetResult, internal, internal_err, unsupported};
use readyset_metrics::metrics_handle;
use readyset_server::STORAGE_RESET_MARKER;
use readyset_shallow::CacheInfo;
use readyset_sql::ast::{
    self, AddUserStatement, AlterMcpTokenStatement, AlterReadysetStatement, CacheInner, CacheType,
    ChangeCdcStatement, ChangeUpstreamStatement, CreateCacheOptions, CreateCacheStatement,
    CreateMcpTokenStatement, DropAllCachesStatement, DropMcpTokenStatement, DropUserStatement,
    ExplainStatement, FlushCacheStatement, McpTokenExpiresChange,
    McpTokenScope as ParserMcpTokenScope, ModifyUserAction, ModifyUserStatement,
    ProxiedQueriesOptions, Relation, SetReplicationPositionStatement, ShallowCacheAllowlistChange,
    ShallowCacheAllowlistKind, ShowStatement, SqlIdentifier, SqlQuery, TrxCachePolicy,
};
use readyset_sql::{Dialect, DialectDisplay};
use readyset_sql_passes::DetectBucketFunctions;
use readyset_sql_passes::shallow::rewrite_shallow;
use readyset_telemetry_reporter::TelemetryEvent;
use readyset_util::SizeOf;
use readyset_util::redacted::Sensitive;
use readyset_util::retry_with_exponential_backoff;
use schema_catalog::SchemaGeneration;
use tracing::{error, info, trace, warn};
use vec1::Vec1;

use super::noria_connector::{self, MetaVariable, NoriaConnector};
use super::{
    Backend, BackendConnectors, BackendSettings, BackendState, CACHE_CREATE_IN_READYSET_SCHEMA_MSG,
    UNSUPPORTED_CACHE_DDL_MSG, acl_creator, create_cache_statement, readyset_version,
    resolve_coalesce, resolve_eviction_policy,
};
use crate::cache_acl::{AclMessage, CacheCreator, PassTrigger};
use crate::utils::create_dummy_column;
use crate::{QueryHandler, UpstreamDatabase, create_dummy_schema};

impl<DB, Handler> Backend<DB, Handler>
where
    DB: 'static + UpstreamDatabase,
    DB::CacheEntry: SizeOf,
    Handler: 'static + QueryHandler,
{
    pub(super) fn resolve_id_and_name(
        name: Option<Relation>,
        query_id: QueryId,
    ) -> (QueryId, Relation) {
        let name = name.unwrap_or_else(|| query_id.into());
        (query_id, name)
    }

    /// Forwards a `CREATE CACHE` request to ReadySet
    #[allow(clippy::too_many_arguments)]
    async fn create_cached_query(
        connectors: &mut BackendConnectors<DB>,
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
        name: Relation,
        query_id: QueryId,
        deep: ViewCreateRequest,
        shallow: ReadySetResult<ShallowViewRequest>,
        trx_cache_policy: TrxCachePolicy,
        concurrently: bool,
        topk_buffer_multiplier: Option<usize>,
        schema_generation: SchemaGeneration,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        // If we have existing caches with the same query_id or name, drop them first.
        Self::drop_caches_on_collision(connectors, settings, state, Some(query_id), Some(&name))
            .await?;
        if let Ok(shallow) = shallow {
            Self::drop_caches_on_collision(
                connectors,
                settings,
                state,
                Some(QueryId::from(&shallow)),
                None,
            )
            .await?;
        }

        // Now migrate the new query
        let migration_state = match connectors
            .noria
            .handle_create_cached_query(
                Some(&name),
                deep.clone(),
                trx_cache_policy,
                concurrently,
                topk_buffer_multiplier,
                schema_generation,
            )
            .await
        {
            Ok(None) => MigrationState::Successful(CacheType::Deep),
            Ok(Some(id)) => {
                return Ok(noria_connector::QueryResult::Meta(vec![
                    ("Migration Id".to_string(), id.to_string()).into(),
                ]));
            }
            // If the query fails because it contains unsupported placeholders, then mark it as an
            // inlined query in the query status cache.
            Err(e) => {
                if let Some(placeholders) = e.unsupported_placeholders_cause() {
                    let placeholders = Vec1::try_from(
                        placeholders
                            .into_iter()
                            .map(|p| p as PlaceholderIdx)
                            .collect::<Vec<_>>(),
                    )
                    .unwrap();
                    if settings.placeholder_inlining {
                        MigrationState::Inlined(InlinedState::from_placeholders(placeholders))
                    } else {
                        return Err(e);
                    }
                } else {
                    return Err(e);
                }
            }
        };
        state.query_status_cache.update_query_migration_state(
            &deep,
            migration_state,
            Some(trx_cache_policy),
        );
        let query = Self::format_query_text(deep.statement.display(DB::SQL_DIALECT).to_string());
        Ok(Self::create_cache_result(
            query_id,
            &name,
            query,
            CacheType::Deep,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_deep_cache(
        connectors: &mut BackendConnectors<DB>,
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
        name: Option<Relation>,
        deep: ReadySetResult<ViewCreateRequest>,
        shallow: ReadySetResult<ShallowViewRequest>,
        trx_cache_policy: TrxCachePolicy,
        concurrently: bool,
        topk_buffer_multiplier: Option<usize>,
        schema_generation: SchemaGeneration,
        mut ddl_req: Option<CacheDDLRequest>,
        quiet: bool,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        let deep = deep?;
        let (query_id, name) = Self::resolve_id_and_name(name, QueryId::from(&deep));

        if let Some(req) = &mut ddl_req {
            req.cache_name = Some(name.clone());
        }
        if let Some(ref ddl_req) = ddl_req {
            state
                .authority
                .add_cache_ddl_request(ddl_req.clone())
                .await?;
        }

        let res = Self::create_cached_query(
            connectors,
            settings,
            state,
            name.clone(),
            query_id,
            deep,
            shallow,
            trx_cache_policy,
            concurrently,
            topk_buffer_multiplier,
            schema_generation,
        )
        .await;

        remove_ddl_on_error(
            &res,
            &state.authority,
            ddl_req,
            Some(name),
            "deep",
            |auth, req| async move { auth.remove_cache_ddl_request(req).await },
            quiet,
        )
        .await;

        res
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_shallow_cache(
        connectors: &mut BackendConnectors<DB>,
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
        name: Option<Relation>,
        deep: ReadySetResult<ViewCreateRequest>,
        shallow: ReadySetResult<ShallowViewRequest>,
        policy: Option<ast::EvictionPolicy>,
        ddl_req: Option<CacheDDLRequest>,
        trx_cache_policy: TrxCachePolicy,
        coalesce_ms: Option<Duration>,
        adaptive: bool,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        let ddl_req =
            ddl_req.ok_or_else(|| internal_err!("No statement supplied to shallow cache"))?;

        let shallow = shallow?;
        if let Err(e) = connectors.upstream_supports(&shallow).await {
            return Err(ReadySetError::CreateCacheError(e.to_string()));
        }

        // DDL-specific: drop collisions before creating.
        let (query_id, name) = Self::resolve_id_and_name(name, QueryId::from(&shallow));
        Self::drop_caches_on_collision(connectors, settings, state, Some(query_id), Some(&name))
            .await?;
        if let Ok(deep) = deep {
            Self::drop_caches_on_collision(
                connectors,
                settings,
                state,
                Some(QueryId::from(&deep)),
                None,
            )
            .await?;
        }

        // Propagate upstream-validation and DDL-persistence errors to the
        // caller. ViewAlreadyExists from a concurrent race is not a real
        // failure — treat it the same as success.
        match Self::create_shallow_cache_core(
            settings,
            state,
            query_id,
            name.clone(),
            &shallow,
            policy,
            trx_cache_policy,
            coalesce_ms,
            adaptive,
            ddl_req,
            false,
            acl_creator(connectors.session.as_ref(), state.client_identity.as_ref()),
        )
        .await
        {
            Ok(()) | Err(ReadySetError::ViewAlreadyExists(_)) => {
                let query =
                    Self::format_query_text(shallow.query.display(DB::SQL_DIALECT).to_string());
                Ok(Self::create_cache_result(
                    query_id,
                    &name,
                    query,
                    CacheType::Shallow,
                ))
            }
            Err(e) => Err(e),
        }
    }

    /// Shared creation logic for shallow caches: DDL persistence,
    /// `shallow.create_cache()`, status updates, and error cleanup.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn create_shallow_cache_core(
        settings: &BackendSettings,
        state: &BackendState<DB>,
        query_id: QueryId,
        name: Relation,
        shallow: &ShallowViewRequest,
        policy: Option<ast::EvictionPolicy>,
        trx_cache_policy: TrxCachePolicy,
        coalesce_ms: Option<Duration>,
        adaptive: bool,
        mut ddl_req: CacheDDLRequest,
        quiet: bool,
        creator: Option<CacheCreator>,
    ) -> ReadySetResult<()> {
        ddl_req.cache_name = Some(name.clone());

        // RLS analyzer gate, active only when a policy registry is
        // wired (RLS enabled). Resolves the cacheability verdict
        // against the registry; a `Refuse` returns the typed reason so
        // EXPLAIN CACHE SUPPORT can surface it. An unresolved relation
        // is fail-closed: the analyzer cannot decide RLS status against
        // a table the registry has not yet observed, so we refuse the
        // cache rather than fall through to a `Plain` backing. With
        // RLS disabled every cache is created Plain.
        // The query's relations, the relations to register with the
        // coordinator, and the RLS analysis, for use after the cache is
        // created. `None` means RLS is disabled (no registry); the cache is
        // plain and not coordinator-tracked.
        let mut rls_registration: Option<(
            Vec<readyset_rls::Oid>,
            Vec<readyset_rls::Oid>,
            readyset_rls::CacheSessionDeps,
        )> = None;
        let rls_catalog = match &state.rls_catalogs {
            Some(rls_catalogs) => Some(rls_catalogs.get(shallow.database.as_deref()).await?),
            None => None,
        };
        if let Some(rls_catalog) = &rls_catalog {
            let registry = &rls_catalog.registry();
            let referenced_relations = match crate::rls_relations::extract_referenced_relation_oids(
                &shallow.query,
                registry,
                &shallow.schema_search_path,
            ) {
                Ok(oids) => oids,
                Err(unknown) => {
                    let joined: Vec<String> = unknown.iter().map(|u| u.qualified()).collect();
                    return Err(ReadySetError::Internal(format!(
                        "rls_uncacheable[code=unknown_relation, relations={}]",
                        joined.join(",")
                    )));
                }
            };
            let analysis = readyset_rls::analyze_cache(registry, &referenced_relations);
            if let readyset_rls::Cacheability::Refuse(reason) = &analysis.cacheability {
                // Structured form (RLS-20): downstream EXPLAIN CACHE
                // SUPPORT / MCP tooling switches on `reason.code()`
                // rather than parsing the human-readable text.
                return Err(ReadySetError::Internal(reason.structured_display()));
            }
            // Track every relation the analyzer reached, not only the
            // currently RLS-active ones, so RLS-6 lifecycle catches a
            // Plain cache when relrowsecurity later flips true on a
            // table the cache references. For a view query that includes
            // every view beneath it and every base table, so a change to
            // any of them (a redefined view, a policy, an RLS flag)
            // reaches the cache.
            let mut relations: Vec<readyset_rls::Oid> = referenced_relations.clone();
            for &t in analysis.visited_relations.iter() {
                if !relations.contains(&t) {
                    relations.push(t);
                }
            }
            rls_registration = Some((referenced_relations, relations, analysis));
        }

        state
            .authority
            .add_shallow_cache_ddl_request(ddl_req.clone())
            .await?;

        let res = state.shallow.create_cache(
            Some(name.clone()),
            query_id,
            shallow.clone(),
            resolve_eviction_policy(policy, settings.default_ttl_ms),
            ddl_req.clone(),
            trx_cache_policy,
            resolve_coalesce(coalesce_ms, settings.default_coalesce_ms),
            adaptive,
        );

        match &res {
            Ok(()) | Err(ReadySetError::ViewAlreadyExists(_)) => {
                // Success or concurrent creation race — update status cache
                // either way. ViewAlreadyExists is not a real failure: the
                // cache exists, so we must NOT remove the DDL.

                // Register the freshly-created cache with the coordinator.
                // An RLS-active analysis registers a scoped descriptor; a
                // plain cache that still references RLS-eligible relations
                // registers relation-only so `on_rls_flag_enabled` can find
                // it when its relation later turns RLS-active.
                if matches!(res, Ok(()))
                    && let Some(rls_catalog) = &rls_catalog
                    && let Some((referenced_relations, relations, analysis)) = &rls_registration
                {
                    let coordinator = rls_catalog.coordinator();
                    // Functions register in their own index, so a redefined function at any
                    // depth reaches the cache.
                    let functions = analysis.visited_functions.to_vec();
                    if analysis.rls_active_for_tables.is_empty()
                        && analysis.session_rls_inputs.is_empty()
                    {
                        coordinator.register_relations(query_id, relations.clone(), functions);
                    } else {
                        coordinator.register_scoped(
                            query_id,
                            analysis.session_rls_inputs.clone(),
                            relations.clone(),
                            functions,
                        );
                    }

                    // Close the analyze->register race: a catalog poll can
                    // bump the generation and run its invalidation pass before
                    // this cache entered the reverse index, skipping it. If the
                    // generation advanced, re-analyze once against the current
                    // registry now that the cache is registered. A matching
                    // result means nothing the cache depends on changed,
                    // whatever else the poll touched. A different one means a
                    // view beneath it was redefined or a relation's RLS state
                    // changed: drop the cache, remove its DDL, and fail the
                    // CREATE CACHE so the caller retries against the new state.
                    let registry = rls_catalog.registry();
                    if registry.generation() != analysis.snapshot_generation
                        && !readyset_rls::analyze_cache(&registry, referenced_relations)
                            .same_dependencies(analysis)
                    {
                        coordinator.drop_registered(&query_id);
                        let err = Err(ReadySetError::Internal(
                            "rls_uncacheable[code=dependencies_changed]".into(),
                        ));
                        remove_ddl_on_error(
                            &err,
                            &state.authority,
                            Some(ddl_req),
                            Some(name),
                            "shallow",
                            |auth, req| async move { auth.remove_shallow_cache_ddl_request(req).await },
                            quiet,
                        )
                        .await;
                        return err;
                    }
                }

                state.query_status_cache.update_query_migration_state(
                    shallow,
                    MigrationState::Successful(CacheType::Shallow),
                    Some(trx_cache_policy),
                );

                // Hand the column to the freshness worker, which probes the creator first so
                // the identity most likely to read the new cache resolves before the rest.
                // Creating a cache authorizes nobody: creation validates the statement with a
                // prepare, which upstream answers without checking table privileges, so the
                // creator is served only once their own probe comes back Allowed.
                state.acl.send_lifecycle(AclMessage::CacheCreated {
                    cache: query_id,
                    creator,
                });
            }
            Err(_) => {
                remove_ddl_on_error(
                    &res,
                    &state.authority,
                    Some(ddl_req),
                    Some(name),
                    "shallow",
                    |auth, req| async move { auth.remove_shallow_cache_ddl_request(req).await },
                    quiet,
                )
                .await;
            }
        }

        res
    }

    /// Extract any requested cache type from the EXPLAIN statement.
    fn requested_cache_type(explain: &ExplainStatement) -> ReadySetResult<Option<CacheType>> {
        let ExplainStatement::CreateCache { cache_type, .. } = explain else {
            internal!("Unexpected EXPLAIN: {explain:?}");
        };
        Ok(*cache_type)
    }

    /// Extract the deep and shallow representations of the query.
    #[allow(clippy::type_complexity)]
    async fn query_from_cache_inner(
        connectors: &BackendConnectors<DB>,
        settings: &BackendSettings,
        state: &BackendState<DB>,
        inner: &CacheInner,
        autoparam: ast::AutoparamControl,
    ) -> ReadySetResult<(
        ReadySetResult<ViewCreateRequest>,
        ReadySetResult<ShallowViewRequest>,
        SchemaGeneration,
        Option<crate::query_status_cache::InlineLiteralRegistration>,
    )> {
        match inner {
            CacheInner::Statement { deep, shallow } => {
                let deep = deep.clone();
                let shallow = shallow.clone();
                let mut registration = None;

                // Rewrite for deep.
                let rewrite_context = Self::rewrite_context(connectors, state, None).await?;
                let schema_generation = rewrite_context.schema_generation();
                let deep = if settings.cache_mode.is_shallow() {
                    Err(ReadySetError::Unsupported("shallow-only mode".into()))
                } else {
                    // The option decides the form the cache takes: `OFF` builds it with exactly
                    // the placeholders its author wrote.
                    let mut rewrite_params = connectors.noria.rewrite_params();
                    // A scoped exclusion cannot be honored: a read has no way to name the scope
                    // its literals came from, so it could never reach such a cache.
                    if autoparam.has_exclusions() {
                        return Err(ReadySetError::Unsupported(
                            "AUTOPARAM exclusion scopes".into(),
                        ));
                    }
                    rewrite_params.autoparameterize = autoparam.autoparameterize();
                    match deep {
                        // Creating a cache and recovering one after a restart derive its form and
                        // its registration the same way, so a recovered cache is reachable by the
                        // reads the created one was.
                        Ok(deep) => match super::inline_literal_cache_form(
                            &deep,
                            rewrite_params,
                            &rewrite_context,
                            rewrite_context.search_path().to_owned(),
                        ) {
                            Ok((request, inline)) => {
                                registration = inline;
                                Ok(request)
                            }
                            Err(e) => Err(e),
                        },
                        Err(e) => Err(ReadySetError::UnparseableQuery(e)),
                    }
                };

                let shallow = match shallow.map(|query| *query) {
                    Ok(mut query) => {
                        let query_orig = query.clone();
                        rewrite_shallow(&mut query, connectors.noria.rewrite_params())?;
                        Ok(ShallowViewRequest::new(
                            query,
                            connectors.noria.schema_search_path().to_owned(),
                            query_orig,
                        )
                        .with_database(connectors.noria.upstream_database().cloned()))
                    }
                    Err(e) => Err(ReadySetError::UnparseableQuery(e)),
                };

                Ok((deep, shallow, schema_generation, registration))
            }
            CacheInner::Id(id) => {
                // A query reaches the status cache already rewritten, so by the time it has an id
                // the literals to keep are gone. `ON` is what that form already is; anything
                // asking for less is refused rather than built as a cache that ignores it.
                if !autoparam.autoparameterize() || autoparam.has_exclusions() {
                    return Err(ReadySetError::Unsupported(
                        "AUTOPARAM with a query id: give the statement instead".into(),
                    ));
                }
                match state
                    .query_status_cache
                    .query_with_schema_generation(id.as_str())
                {
                    Some((q, schema_gen)) => match q {
                        Query::Parsed(deep) => {
                            // Deep queries must have a stored generation from rewrite time;
                            // missing generation here is a programming error since all deep
                            // queries go through query_migration_state during prepare.
                            let Some(generation) = schema_gen else {
                                internal!("deep query {id} in QSC without schema_generation")
                            };
                            Ok((
                                Ok((*deep).clone()),
                                Err(ReadySetError::NoQueryForId { id: id.to_string() }),
                                generation,
                                None,
                            ))
                        }
                        Query::ShallowParsed(shallow) => {
                            // Shallow queries are schema-insensitive; generation is unused
                            // by the shallow path but we need to return something. Use
                            // INITIAL since the shallow create_cache path ignores it.
                            let generation = schema_gen.unwrap_or(SchemaGeneration::INITIAL);
                            Ok((
                                Err(ReadySetError::NoQueryForId { id: id.to_string() }),
                                Ok((*shallow).clone()),
                                generation,
                                None,
                            ))
                        }
                        Query::ParseFailed(_, e) => Err(ReadySetError::UnparseableQuery(e)),
                    },
                    None => Err(ReadySetError::NoQueryForId { id: id.to_string() }),
                }
            }
        }
    }

    /// Extract the deep and shallow representations of the query from the EXPLAIN.
    async fn query_from_explain(
        connectors: &BackendConnectors<DB>,
        settings: &BackendSettings,
        state: &BackendState<DB>,
        explain: &ExplainStatement,
    ) -> ReadySetResult<(
        ReadySetResult<ViewCreateRequest>,
        ReadySetResult<ShallowViewRequest>,
        SchemaGeneration,
    )> {
        let ExplainStatement::CreateCache { inner, .. } = explain else {
            internal!("Unexpected EXPLAIN: {explain:?}");
        };

        let (deep, shallow, schema_generation, _) =
            Self::query_from_cache_inner(connectors, settings, state, inner, Default::default())
                .await?;
        Ok((deep, shallow, schema_generation))
    }

    // Determine the migration state of the deep representation, performing a dry run if necessary.
    async fn explain_migration_state(
        connectors: &mut BackendConnectors<DB>,
        state: &BackendState<DB>,
        deep: &ReadySetResult<ViewCreateRequest>,
        cache_mode: CacheMode,
        cache_type: Option<CacheType>,
        schema_generation: SchemaGeneration,
    ) -> MigrationState {
        let deep = match deep {
            Ok(deep) => deep,
            Err(e) => {
                return MigrationState::Unsupported(e.to_string());
            }
        };

        // Check if we already know the migration state for this query.
        let (id, migration_state) = state.query_status_cache.try_query_migration_state(deep);

        // Alternatively ask the controller if it knows about this query.
        let migration_state = match migration_state {
            Some(migration_state) => migration_state,
            None => {
                if connectors
                    .noria
                    .get_view_name(deep.clone())
                    .await
                    .is_ok_and(|r| r.is_some())
                {
                    MigrationState::Successful(CacheType::Deep)
                } else {
                    MigrationState::Pending
                }
            }
        };

        // If we already know the migration state, return it.
        if migration_state != MigrationState::Pending {
            return migration_state;
        }

        // If a shallow cache was explicitly requested, just return the migration state we have.
        if cache_type == Some(CacheType::Shallow) {
            return migration_state;
        }

        // The default cache mode won't consider deep, and no one asked for deep.
        if cache_mode == CacheMode::Shallow && cache_type != Some(CacheType::Deep) {
            return migration_state;
        }

        // We don't yet know the migration state and are considering a deep cache.
        match connectors
            .noria
            .handle_dry_run(id, deep, schema_generation)
            .await
        {
            Ok(()) => MigrationState::Supported,
            Err(e) if e.is_transient() => MigrationState::Pending,
            Err(e) => {
                MigrationState::Unsupported(e.unsupported_cause().unwrap_or_else(|| e.to_string()))
            }
        }
    }

    fn output_explain_create_cache(
        query_id: QueryId,
        query: String,
        supported: &str,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        Ok(noria_connector::QueryResult::Meta(vec![
            MetaVariable {
                name: "query_id".into(),
                value: query_id.to_string(),
            },
            MetaVariable {
                name: "query".into(),
                value: query,
            },
            MetaVariable {
                name: "readyset_supported".into(),
                value: supported.into(),
            },
        ]))
    }

    /// Process an EXPLAIN CREATE CACHE request.
    ///
    /// If necessary, first perform a dry run migration.  If the migration state is inlined, allow
    /// the migration handler to advance the query's processing in the background.  A result of
    /// pending indicates that the caller should try again later.
    async fn explain_create_cache(
        connectors: &mut BackendConnectors<DB>,
        settings: &BackendSettings,
        state: &BackendState<DB>,
        explain: &ExplainStatement,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        let cache_mode = settings.cache_mode;
        let cache_type = Self::requested_cache_type(explain)?;

        // Get the deep and shallow representations of the query.
        let (deep, shallow, schema_generation) =
            Self::query_from_explain(connectors, settings, state, explain).await?;

        // The only time we care about the migration state of a shallow representation is if we've
        // marked one as cached in the query status cache.
        if let Ok(shallow) = &shallow
            && let (query_id, Some(MigrationState::Successful(CacheType::Shallow))) =
                state.query_status_cache.try_query_migration_state(shallow)
        {
            let query = shallow.query.display(settings.dialect).to_string();
            return Self::output_explain_create_cache(query_id, query, "cached");
        }

        // Determine support.
        let migration_state = Self::explain_migration_state(
            connectors,
            state,
            &deep,
            cache_mode,
            cache_type,
            schema_generation,
        )
        .await;
        match cache_type {
            Some(CacheType::Deep) => {
                let deep = deep?;
                let supported = match migration_state {
                    MigrationState::Successful(..) => "cached",
                    MigrationState::Supported => "yes",
                    MigrationState::Unsupported(ref e) => &format!("no: {e}"),
                    MigrationState::Inlined(..) | MigrationState::Pending => "pending",
                };

                let query = deep.statement.display(settings.dialect).to_string();
                Self::output_explain_create_cache(QueryId::from(&deep), query, supported)
            }
            Some(CacheType::Shallow) => {
                let shallow = shallow?;
                let supported = if let Err(e) = connectors.upstream_supports(&shallow).await {
                    &format!("no: {e}")
                } else {
                    "yes"
                };

                let query = shallow.query.display(settings.dialect).to_string();
                Self::output_explain_create_cache(QueryId::from(&shallow), query, supported)
            }
            None => {
                let defaults_deep = cache_mode.defaults_deep();
                let (deep, shallow, supported): (_, _, &str) = match migration_state {
                    MigrationState::Successful(..) => (Some(deep?), None, "cached"),
                    MigrationState::Inlined(..) | MigrationState::Pending if defaults_deep => {
                        (Some(deep?), None, "pending")
                    }
                    MigrationState::Supported if defaults_deep => (Some(deep?), None, "yes"),
                    MigrationState::Unsupported(ref e) if cache_mode.is_deep() => {
                        (Some(deep?), None, &format!("no: {e}"))
                    }
                    MigrationState::Inlined(..)
                    | MigrationState::Pending
                    | MigrationState::Supported
                    | MigrationState::Unsupported(..) => {
                        let shallow = shallow?;
                        if let Err(e) = connectors.upstream_supports(&shallow).await {
                            (None, Some(shallow), &format!("no: {e}"))
                        } else {
                            (None, Some(shallow), "yes")
                        }
                    }
                };

                let (query_id, query) = match (deep, shallow) {
                    (Some(deep), None) => (
                        QueryId::from(&deep),
                        deep.statement.display(settings.dialect).to_string(),
                    ),
                    (None, Some(shallow)) => (
                        QueryId::from(&shallow),
                        shallow.query.display(settings.dialect).to_string(),
                    ),
                    _ => internal!("Expected either deep or shallow AST"),
                };

                Self::output_explain_create_cache(query_id, query, supported)
            }
        }
    }

    /// Forwards a `DROP CACHE` request to noria
    async fn drop_cached_query(
        connectors: &mut BackendConnectors<DB>,
        state: &mut BackendState<DB>,
        name: &Relation,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        let maybe_view_request = connectors.noria.view_create_request_from_name(name).await;
        let result = connectors.noria.drop_view(name).await?;
        if let Some(view_request) = maybe_view_request {
            state.drop_view_request(&view_request);
        }
        // A cache reached through what a read carries has to stop being reached once its view is
        // gone, whether the drop came from DROP CACHE or from a new cache taking its name.
        state
            .query_status_cache
            .remove_inline_literal_cache_by_name(name);
        Ok(noria_connector::QueryResult::Delete {
            num_rows_deleted: result,
        })
    }

    /// Flush all shallow caches: clears cached data but preserves cache definitions,
    /// schedulers, query_id mappings, and all metadata. Deep caches, query status,
    /// and prepared statements are not affected.
    async fn flush_all_shallow_caches(
        state: &mut BackendState<DB>,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        state.shallow.flush_all_caches().await;
        if let Some(ref telemetry_sender) = state.telemetry_sender
            && let Err(e) = telemetry_sender.send_event(TelemetryEvent::FlushAllShallowCaches)
        {
            warn!(error = %e, "Failed to send FLUSH ALL SHALLOW CACHES telemetry");
        }
        Ok(noria_connector::QueryResult::Empty)
    }

    /// Flush a single shallow cache by name.
    async fn flush_shallow_cache(
        state: &mut BackendState<DB>,
        stmt: &FlushCacheStatement,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        state.shallow.flush_cache(Some(&stmt.name), None).await?;
        Ok(noria_connector::QueryResult::Empty)
    }

    /// Forwards a `DROP ALL CACHES` request to noria
    async fn drop_all_caches(
        connectors: &mut BackendConnectors<DB>,
        state: &mut BackendState<DB>,
        cache_type: Option<CacheType>,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        if matches!(cache_type, Some(CacheType::Deep) | None) {
            state.authority.remove_all_cache_ddl_requests().await?;
            connectors.noria.drop_all_caches().await?;
            state.query_status_cache.clear_inline_literal_caches();
        }
        if matches!(cache_type, Some(CacheType::Shallow) | None) {
            state
                .authority
                .remove_all_shallow_cache_ddl_requests()
                .await?;
            state.shallow.drop_all_caches();
            if let Some(rls_catalogs) = &state.rls_catalogs {
                rls_catalogs.clear();
            }
            state.acl.matrix().clear();
        }
        state.query_status_cache.clear(cache_type);
        state.prepared.invalidate_all(cache_type);
        Ok(noria_connector::QueryResult::Empty)
    }

    /// Drop caches with matching query_id or name.
    async fn drop_caches_on_collision(
        connectors: &mut BackendConnectors<DB>,
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
        query_id: Option<QueryId>,
        name: Option<&Relation>,
    ) -> ReadySetResult<()> {
        if query_id.is_none() && name.is_none() {
            return Ok(());
        }

        for CacheExpr {
            name,
            statement,
            query_id,
            ..
        } in connectors.noria.verbose_views(query_id, name).await?
        {
            warn!(
                %query_id,
                name = %name.display(DB::SQL_DIALECT),
                statement = %Sensitive(&statement.display(settings.dialect)),
                "Dropping previously cached query",
            );
            Self::drop_cached_query(connectors, state, &name).await?;
        }
        for CacheInfo {
            name,
            query_id,
            request,
            ..
        } in state.shallow.list_caches(query_id, name)
        {
            let none = || "None".to_string();
            warn!(
                %query_id,
                name = %name
                    .as_ref()
                    .map_or_else(none, |name| name.display(DB::SQL_DIALECT).to_string()),
                statement = %Sensitive(&request.query.display(settings.dialect)),
                "Dropping previously shallow-cached query",
            );
            state
                .drop_shallow_cached_query(name.as_ref(), Some(query_id))
                .await?;
        }
        Ok(())
    }

    /// Responds to a `SHOW PROXIED QUERIES` query
    async fn show_proxied_queries(
        state: &mut BackendState<DB>,
        settings: &BackendSettings,
        query_id: &Option<String>,
        only_supported: bool,
        limit: Option<u64>,
        cache_type: Option<CacheType>,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        let cache_type = cache_type.unwrap_or(match settings.cache_mode {
            CacheMode::Deep | CacheMode::DeepThenShallow => CacheType::Deep,
            CacheMode::Shallow => CacheType::Shallow,
        });
        let mut queries = state.query_status_cache.proxied_list(cache_type);
        if let Some(q_id) = query_id {
            queries.retain(|q| &q.id.to_string() == q_id);
        }

        if only_supported {
            queries.retain(|q| q.status.migration_state.is_supported());
        }

        let exec_counts = metrics_handle().map(|h| {
            let [counts] = h.counters_by_label(
                [metric::QUERY_LOG_EXECUTION_COUNT],
                "query_id",
                [("database_type", "upstream")],
            );
            counts
        });

        let select_schema = if exec_counts.is_some() {
            let mut select_schema = create_dummy_schema!("query_id", "query", "readyset_supported");

            // Add count separately with a different type (UnsignedInt)
            let count_schema = ColumnSchema {
                column: ast::Column {
                    name: "count".into(),
                    table: None,
                },
                column_type: DfType::UnsignedInt,
                nullable: true,
                base: None,
                zerofill: false,
                display_width: None,
            };
            select_schema.schema.to_mut().push(count_schema);
            select_schema.columns.to_mut().push("count".into());

            select_schema
        } else {
            create_dummy_schema!("query_id", "query", "readyset_supported")
        };

        let query_status_cache = &state.query_status_cache;
        let mut data = queries
            .into_iter()
            .map(|ProxiedQuery { id, query, status }| {
                let s = match status.migration_state {
                    MigrationState::Successful(_) => "yes".to_string(),
                    MigrationState::Supported => {
                        match query_status_cache.shallow_auto_create_skip_reason(id) {
                            Some(reason) => format!("skipped: {reason}"),
                            None => "yes".to_string(),
                        }
                    }
                    MigrationState::Pending | MigrationState::Inlined(_) => "pending".to_string(),
                    MigrationState::Unsupported(reason) if reason.is_empty() => {
                        "unsupported: unknown reason".to_string()
                    }
                    MigrationState::Unsupported(reason) => format!("unsupported: {reason}"),
                };

                let mut row = vec![
                    DfValue::from(id.to_string()),
                    DfValue::from(Self::format_query_text(
                        query.display(DB::SQL_DIALECT).to_string(),
                    )),
                    DfValue::from(s),
                ];

                if let Some(exec_counts) = &exec_counts {
                    row.push(DfValue::UnsignedInt(exec_counts.get(&id.to_string())));
                }

                row
            })
            .collect::<Vec<_>>();

        data.sort_by(|a, b| {
            let status_order = |s: &str| match s {
                "yes" => 0,
                // we sometimes provide the reason for unsupported queries
                // like so "unsupported: xyz"
                unsupported if unsupported.starts_with("unsupported") => 1,
                // and the reason we declined to cache one automatically
                skipped if skipped.starts_with("skipped") => 2,
                "pending" => 3,
                _ => 4,
            };

            let a_status = status_order(&a[2].to_string());
            let b_status = status_order(&b[2].to_string());

            // If we don't have counts from metrics, give them all the same count for sorting
            // purposes
            let a_count = match a.get(3) {
                Some(DfValue::UnsignedInt(val)) => *val,
                _ => 0,
            };

            let b_count = match b.get(3) {
                Some(DfValue::UnsignedInt(val)) => *val,
                _ => 0,
            };

            // Reverse for descending order
            match a_status.cmp(&b_status) {
                std::cmp::Ordering::Equal => b_count.cmp(&a_count),
                other => other,
            }
        });

        if let Some(limit) = limit {
            data.truncate(limit as usize);
        }

        Ok(noria_connector::QueryResult::from_owned(
            select_schema,
            vec![Results::new(data)],
        ))
    }

    /// Responds to a `SHOW CACHES` query
    async fn show_caches(
        connectors: &mut BackendConnectors<DB>,
        state: &mut BackendState<DB>,
        cache_type: Option<CacheType>,
        query_id: Option<&str>,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        let query_id = match query_id {
            // Bail if query_id is specified and invalid.
            Some(query_id) => Some(query_id.parse()?),
            None => None,
        };

        let exec_counts = metrics_handle().map(|h| {
            let [counts] = h.counters_by_label(
                [metric::QUERY_LOG_EXECUTION_COUNT],
                "query_id",
                [("database_type", "readyset")],
            );
            counts
        });

        let select_schema = if exec_counts.is_some() {
            create_dummy_schema!(
                "query_id",
                "name",
                "query",
                "properties",
                "count",
                "database"
            )
        } else {
            create_dummy_schema!("query_id", "name", "query", "properties", "database")
        };

        let url_database = Self::url_database(state).await;
        let mut rows = vec![];
        let mut push_row = |query_id, name, query, properties, count, database: Option<&str>| {
            let database = database.unwrap_or_default().into();
            let row = if let Some(count) = count {
                vec![query_id, name, query, properties, count, database]
            } else {
                vec![query_id, name, query, properties, database]
            };
            rows.push(row);
        };

        if matches!(cache_type, Some(CacheType::Deep) | None) {
            for view in connectors.noria.verbose_views(query_id, None).await? {
                let query_id = view.query_id.to_string();
                let name = view.name.display_unquoted().to_string().into();
                let query =
                    Self::format_query_text(view.statement.display(DB::SQL_DIALECT).to_string())
                        .into();
                let properties = {
                    let mut properties = CacheProperties::new(CacheType::Deep);
                    properties.set_trx_cache_policy(view.trx_cache_policy);
                    if let Some(m) = view.topk_buffer_multiplier {
                        properties.set_topk_buffer_multiplier(m);
                    }
                    properties.set_keeps_literals_inline(
                        state.query_status_cache.keeps_literals_inline(&view.name),
                    );
                    properties.to_string().into()
                };
                let count = exec_counts
                    .as_ref()
                    .map(|c| c.get(&query_id).to_string().into());
                let query_id = query_id.into();

                push_row(
                    query_id,
                    name,
                    query,
                    properties,
                    count,
                    url_database.as_deref(),
                );
            }
        }
        if matches!(cache_type, Some(CacheType::Shallow) | None) {
            for CacheInfo {
                name,
                query_id,
                request,
                ttl_ms,
                refresh_ms,
                coalesce_ms,
                trx_cache_policy,
                schedule,
                adaptive,
                ..
            } in state.shallow.list_caches(query_id, None)
            {
                let query_id = query_id.to_string();
                let name = name
                    .map(|n| n.display_unquoted().to_string().into())
                    .unwrap_or("".into());
                let query = request.query.display(DB::SQL_DIALECT).to_string().into();
                let properties = {
                    let mut properties = CacheProperties::new(CacheType::Shallow);
                    if let Some(ttl_ms) = ttl_ms {
                        properties.set_ttl_ms(ttl_ms);
                    }
                    if let Some(refresh_ms) = refresh_ms {
                        properties.set_refresh_ms(refresh_ms);
                    }
                    if let Some(coalesce_ms) = coalesce_ms {
                        properties.set_coalesce_ms(coalesce_ms);
                    }
                    properties.set_trx_cache_policy(trx_cache_policy);
                    properties.set_schedule(schedule);
                    properties.set_adaptive(adaptive);
                    properties.to_string().into()
                };
                let count = exec_counts
                    .as_ref()
                    .map(|c| c.get(&query_id).to_string().into());
                let query_id = query_id.into();
                let database = request.database.as_deref().or(url_database.as_deref());

                push_row(query_id, name, query, properties, count, database);
            }
        }

        Ok(noria_connector::QueryResult::from_owned(
            select_schema,
            vec![Results::new(rows)],
        ))
    }

    /// Parse an RFC 3339 EXPIRES timestamp and normalize it to UTC.
    fn parse_expires_rfc3339(s: &str) -> ReadySetResult<chrono::DateTime<chrono::Utc>> {
        chrono::DateTime::parse_from_rfc3339(s)
            .map(|dt| dt.with_timezone(&chrono::Utc))
            .map_err(|e| internal_err!("invalid EXPIRES timestamp: {e}"))
    }

    /// Handle `CREATE MCP TOKEN '<name>' [WITH SCOPE <scope>] [EXPIRES '<datetime>']`.
    ///
    /// Generates a fresh random token value, stores its hash in the Authority,
    /// and returns the raw value in a single-row result. This is the only time the
    /// raw value is exposed.
    async fn create_mcp_token(
        state: &mut BackendState<DB>,
        stmt: &CreateMcpTokenStatement,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        use rand::RngExt;
        use rand::distr::Alphanumeric;

        let scope = match stmt.scope.as_ref() {
            None | Some(ParserMcpTokenScope::ReadOnly) => AuthorityMcpTokenScope::ReadOnly,
            Some(ParserMcpTokenScope::CacheAdmin) => AuthorityMcpTokenScope::CacheAdmin,
            Some(ParserMcpTokenScope::Full) => AuthorityMcpTokenScope::Full,
        };

        let expires_at = stmt
            .expires
            .as_deref()
            .map(Self::parse_expires_rfc3339)
            .transpose()?;

        let secret: String = rand::rng()
            .sample_iter(&Alphanumeric)
            .take(32)
            .map(char::from)
            .collect();
        let value = format!("rs_mcp_{secret}");

        let token = McpToken {
            name: stmt.name.clone(),
            hash: McpToken::hash_value(&value),
            scope,
            created_at: chrono::Utc::now(),
            expires_at,
        };
        state.authority.add_mcp_token(token).await?;

        let schema = SelectSchema {
            schema: Cow::Owned(vec![ColumnSchema {
                column: ast::Column {
                    name: "token".into(),
                    table: None,
                },
                column_type: DfType::DEFAULT_TEXT,
                nullable: true,
                base: None,
                zerofill: false,
                display_width: None,
            }]),
            columns: Cow::Owned(vec!["token".into()]),
        };
        let rows = vec![vec![DfValue::from(value)]];
        Ok(noria_connector::QueryResult::from_owned(
            schema,
            vec![Results::new(rows)],
        ))
    }

    /// Handle `DROP MCP TOKEN '<name>'`.
    async fn drop_mcp_token(
        state: &mut BackendState<DB>,
        stmt: &DropMcpTokenStatement,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        state.authority.remove_mcp_token(&stmt.name).await?;
        Ok(noria_connector::QueryResult::Delete {
            num_rows_deleted: 1,
        })
    }

    /// Handle `ALTER MCP TOKEN '<name>' SET (EXPIRES '<datetime>' | NEVER EXPIRES)`.
    async fn alter_mcp_token(
        state: &mut BackendState<DB>,
        stmt: &AlterMcpTokenStatement,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        let expires_at = match &stmt.expires {
            McpTokenExpiresChange::Never => None,
            McpTokenExpiresChange::At(s) => Some(Self::parse_expires_rfc3339(s)?),
        };
        state
            .authority
            .set_mcp_token_expires_at(&stmt.name, expires_at)
            .await?;
        Ok(noria_connector::QueryResult::Empty)
    }

    /// `ALTER READYSET CHANGE UPSTREAM TO '<list>'`: validate and replace the proxy server list.
    /// Sessions whose server stays in the list keep running. The leader reloads the list too, as
    /// replication uses it when `--cdc-db-url` is unset.
    async fn change_upstream(
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
        noria: &mut NoriaConnector,
        url: &str,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        // The parse error may hold credentials.
        let servers: UpstreamServers = url
            .parse()
            .map_err(|_| internal_err!("invalid upstream URL"))?;
        let dialect = Dialect::from(servers.database_type());
        if dialect != settings.dialect {
            internal!("wrong database type for upstream");
        }
        if dialect == Dialect::PostgreSQL
            && servers.db_name().is_none()
            && !settings.cache_mode.is_shallow()
        {
            unsupported!(
                "When not in shallow cache only mode, an upstream URL must specify a database"
            );
        }
        let shared = state
            .upstream_config
            .as_ref()
            .ok_or_else(|| internal_err!("upstream config is not configured"))?;
        let config = shared.read().await.clone();
        let current = config.upstream_servers()?;
        if let Some(current) = &current
            && current.db_name().is_some() != servers.db_name().is_some()
        {
            unsupported!("Cannot add or remove database in upstream URL");
        }
        let verification = ServerCertVerification::from(&config).await?;
        let outcome = validate_servers(
            current.as_ref(),
            &servers,
            &verification,
            config.upstream_connect_timeout,
        )
        .await
        .map_err(|e| ReadySetError::BadRequest(format!("upstream {e}")))?;

        // Persist first, so a failed write changes nothing. `previous` holds the lists this adapter
        // last saw; the write fails if the Authority holds something else.
        let previous = PersistedUpstreamServers {
            upstream_db_url: current.map(|s| s.raw_list()),
            cdc_db_url: config.cdc_list()?.map(|s| s.raw_list()),
        };
        state
            .authority
            .set_upstream_db_url(previous, servers.raw_list())
            .await?;

        let displays = servers.displays().join(",");
        let mut config = shared.write().await;
        config.upstream_db_url = servers.clone().into_vec();
        if let Some(registry) = &state.upstream_registry
            && let Some(next) = registry.replace(Some(servers))
        {
            for (display, error) in &outcome.unreachable {
                if let Some(idx) = next.servers().position(display) {
                    next.mark_down(idx, error);
                }
            }
        }
        drop(config);
        info!(url = %displays, "Changed upstream configuration");
        noria.reload_upstream_servers().await?;

        let mut rows: Vec<MetaVariable> = Vec::new();
        for server in &outcome.unchanged {
            rows.push((server.display().to_string(), "unchanged".to_string()).into());
        }
        for server in &outcome.verified {
            rows.push((server.display().to_string(), "verified".to_string()).into());
        }
        for (server, error) in &outcome.unreachable {
            rows.push((server.clone(), format!("unreachable, marked down: {error}")).into());
        }
        for (server, warning) in &outcome.warnings {
            rows.push((server.clone(), format!("warning: {warning}")).into());
        }
        Ok(noria_connector::QueryResult::MetaVariables(rows))
    }

    /// Returns whether `user` is the user implied by `--upstream-db-url`. Dropping or rotating
    /// that user would break MCP loopback auth and upstream-credential login, and the original
    /// password could not be re-derived, so those mutations are rejected.
    async fn is_upstream_url_user(state: &BackendState<DB>, user: &str) -> bool {
        if let Some(cfg) = state.upstream_config.as_ref() {
            let config = cfg.read().await;
            if let Some(url) = config.preferred_upstream_url() {
                return url.user() == Some(user);
            }
        }
        false
    }

    /// Return the database that connections to the upstream URL use.
    async fn url_database(state: &BackendState<DB>) -> Option<String> {
        let config = state.upstream_config.as_ref()?.read().await;
        config
            .preferred_upstream_url()?
            .connection_db_name()
            .map(str::to_owned)
    }

    /// Persist a mutated allowed-users map to the Authority and swap it into the in-memory handle.
    /// The mutation guard is held across the whole snapshot -> persist -> replace sequence so
    /// concurrent `ALTER READYSET ... USER` statements cannot leave the map and the Authority (or
    /// the MySQL `AuthCache`) disagreeing.
    async fn persist_user_mutation<F, Fut>(
        state: &mut BackendState<DB>,
        mutate: F,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>>
    where
        F: FnOnce(Arc<Authority>, AllowedUsersMap) -> Fut,
        Fut: std::future::Future<Output = ReadySetResult<AllowedUsersMap>>,
    {
        let _guard = state.users.lock_mutations().await;
        let seed = state.users.snapshot();
        let new_map = mutate(Arc::clone(&state.authority), seed).await?;
        state.users.replace(new_map);
        Ok(noria_connector::QueryResult::Empty)
    }

    /// Handle `ALTER READYSET ADD USER '<user>' PASSWORD '<password>'`.
    async fn add_user(
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
        stmt: &AddUserStatement,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        if !settings.require_authentication {
            unsupported!("ALTER READYSET ADD USER requires authentication to be enabled");
        }
        let user = stmt.user.to_string();
        let password = stmt.password.0.clone();
        let result = Self::persist_user_mutation(state, |authority, seed| async move {
            authority
                .add_allowed_user(seed, user.clone(), password)
                .await
        })
        .await;
        if result.is_ok() {
            info!(user = %stmt.user, "ALTER READYSET ADD USER");
            state.acl.send_lifecycle(AclMessage::UserAltered {
                user: stmt.user.clone(),
            });
        }
        result
    }

    /// Handle `ALTER READYSET MODIFY USER '<user>' SET PASSWORD '<password>'`.
    async fn modify_user(
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
        stmt: &ModifyUserStatement,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        if !settings.require_authentication {
            unsupported!("ALTER READYSET MODIFY USER requires authentication to be enabled");
        }
        let user = stmt.user.to_string();
        if Self::is_upstream_url_user(state, &user).await {
            unsupported!("cannot MODIFY the user from --upstream-db-url");
        }
        let change = match &stmt.action {
            ModifyUserAction::SetPassword {
                password,
                retain_current,
            } => PasswordChange::Set {
                password: password.clone(),
                retain_current: *retain_current,
            },
            ModifyUserAction::DiscardOldPassword => PasswordChange::DiscardOld,
        };
        let result = Self::persist_user_mutation(state, |authority, seed| async move {
            authority
                .modify_allowed_user(DB::SQL_DIALECT, seed, user.clone(), change)
                .await
        })
        .await;
        if result.is_ok() {
            info!(user = %stmt.user, "ALTER READYSET MODIFY USER");
            state.acl.send_lifecycle(AclMessage::UserAltered {
                user: stmt.user.clone(),
            });
        }
        result
    }

    /// Handle `ALTER READYSET DROP USER '<user>'`.
    async fn drop_user(
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
        stmt: &DropUserStatement,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        if !settings.require_authentication {
            unsupported!("ALTER READYSET DROP USER requires authentication to be enabled");
        }
        let user = stmt.user.to_string();
        if Self::is_upstream_url_user(state, &user).await {
            unsupported!("cannot DROP the user from --upstream-db-url");
        }
        let result = Self::persist_user_mutation(state, |authority, seed| async move {
            authority.drop_allowed_user(seed, user.clone()).await
        })
        .await;
        if result.is_ok() {
            info!(user = %stmt.user, "ALTER READYSET DROP USER");
            state.acl.send_lifecycle(AclMessage::UserDropped {
                user: stmt.user.clone(),
            });
        }
        result
    }

    /// Handle `SHOW MCP TOKENS`.
    async fn show_mcp_tokens(
        state: &BackendState<DB>,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        let tokens = state.authority.mcp_tokens().await?;

        let col = |name: &str| ColumnSchema {
            column: ast::Column {
                name: name.into(),
                table: None,
            },
            column_type: DfType::DEFAULT_TEXT,
            nullable: true,
            base: None,
            zerofill: false,
            display_width: None,
        };
        let schema = SelectSchema {
            schema: Cow::Owned(vec![
                col("name"),
                col("scope"),
                col("created_at"),
                col("expires_at"),
            ]),
            columns: Cow::Owned(vec![
                "name".into(),
                "scope".into(),
                "created_at".into(),
                "expires_at".into(),
            ]),
        };

        let rows: Vec<Vec<DfValue>> = tokens
            .into_iter()
            .map(|t| {
                vec![
                    DfValue::from(t.name),
                    DfValue::from(t.scope.to_string()),
                    DfValue::from(t.created_at.to_rfc3339()),
                    t.expires_at
                        .map(|e| DfValue::from(e.to_rfc3339()))
                        .unwrap_or(DfValue::None),
                ]
            })
            .collect();

        Ok(noria_connector::QueryResult::from_owned(
            schema,
            vec![Results::new(rows)],
        ))
    }

    /// Handle `ALTER READYSET {ADD|DROP} SHALLOW CACHE ALLOWED
    /// {FUNCTION|VARIABLE|SCHEMA} <name>[, ...]`.
    ///
    /// Persists the change to the authority first (so it survives a restart),
    /// then updates the in-memory allowlist shared by every connection. On
    /// `ADD` it also clears the auto-create skip set, so a query previously
    /// rejected for a now-allowed name is re-evaluated on its next execution
    /// rather than staying skipped until the next restart.
    async fn alter_shallow_cache_allowlist(
        state: &mut BackendState<DB>,
        stmt: &ShallowCacheAllowlistChange,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        let names: Vec<String> = stmt
            .names
            .iter()
            .map(|f| f.to_string().to_ascii_lowercase())
            .collect();
        // The targeted allowlist mutates a shared set through interior mutability
        // (insert/remove/lock all take &self), so a borrow suffices and the
        // mutations below are visible to every connection.
        let allowlist = state.shallow_cache_allowlists.for_kind(stmt.kind);
        // Serialize concurrent allowlist updates so the authority write and the
        // in-memory mirror below stay in the same order: without this, a
        // concurrent add and drop of the same name could apply to the authority
        // and the shared set in opposite orders, leaving them disagreeing.
        let _update_guard = allowlist.lock_for_update().await;
        // Persist every name in one authority round-trip so the change is
        // atomic (all or nothing on failure), then mirror it into the in-memory
        // set shared by every connection.
        state
            .authority
            .modify_shallow_cache_allowlist(stmt.kind, stmt.add, names.clone())
            .await?;
        for name in &names {
            if stmt.add {
                allowlist.insert(name);
            } else {
                allowlist.remove(name);
            }
        }
        if stmt.add {
            state.query_status_cache.clear_shallow_auto_create_skips();
        }
        info!(
            kind = stmt.kind.singular_keyword(),
            names = %names.join(", "),
            action = if stmt.add { "add" } else { "drop" },
            "Updated shallow-cache allowlist"
        );
        Ok(noria_connector::QueryResult::Empty)
    }

    /// Handle `SHOW SHALLOW CACHE ALLOWED {FUNCTIONS|VARIABLES|SCHEMAS}`.
    ///
    /// Returns only the runtime allowlist for `kind`: the names added with
    /// `ALTER READYSET ADD SHALLOW CACHE ALLOWED ...`. This is not the full set
    /// of names eligible for shallow caching. The IMMUTABLE builtins, and any
    /// category opened by a `--shallow-cache-allow-*` flag, are cacheable without
    /// appearing here.
    async fn show_shallow_cache_allowlist(
        state: &BackendState<DB>,
        kind: ShallowCacheAllowlistKind,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        let column = kind.singular_keyword().to_ascii_lowercase();
        let schema = SelectSchema {
            schema: Cow::Owned(vec![ColumnSchema {
                column: ast::Column {
                    name: column.clone().into(),
                    table: None,
                },
                column_type: DfType::DEFAULT_TEXT,
                nullable: true,
                base: None,
                zerofill: false,
                display_width: None,
            }]),
            columns: Cow::Owned(vec![column.into()]),
        };
        let rows: Vec<Vec<DfValue>> = state
            .shallow_cache_allowlists
            .for_kind(kind)
            .snapshot()
            .into_iter()
            .map(|name| vec![DfValue::from(name)])
            .collect();
        Ok(noria_connector::QueryResult::from_owned(
            schema,
            vec![Results::new(rows)],
        ))
    }

    /// Construct a [`CacheDDLRequest`] from this [`CreateCacheStatement`].
    fn cache_ddl_request(
        connectors: &BackendConnectors<DB>,
        create: &CreateCacheStatement,
        deep: &ReadySetResult<ViewCreateRequest>,
        shallow: &ReadySetResult<ShallowViewRequest>,
    ) -> Option<CacheDDLRequest> {
        let (unparsed_stmt, schema_search_path, catalog) = match (&create.inner, deep, shallow) {
            (CacheInner::Id(..), Ok(deep), _) => (
                create_cache_statement(
                    DB::SQL_DIALECT,
                    &CreateCacheOptions {
                        cache_type: Some(CacheType::Deep),
                        ..create.options()
                    },
                    &deep.statement.display(DB::SQL_DIALECT).to_string(),
                ),
                deep.schema_search_path.clone(),
                deep.catalog.clone(),
            ),
            (CacheInner::Id(..), _, Ok(shallow)) => (
                create_cache_statement(
                    DB::SQL_DIALECT,
                    &CreateCacheOptions {
                        cache_type: Some(CacheType::Shallow),
                        ..create.options()
                    },
                    &shallow.query_orig.to_string(),
                ),
                shallow.schema_search_path.clone(),
                shallow.database.clone(),
            ),
            _ => (
                create.unparsed_create_cache_statement.clone()?,
                connectors.noria.schema_search_path().to_owned(),
                connectors.noria.upstream_database().cloned(),
            ),
        };
        Some(CacheDDLRequest {
            unparsed_stmt,
            schema_search_path,
            catalog,
            dialect: connectors.noria.dialect(),
            cache_name: None,
        })
    }

    pub(super) async fn query_readyset_extensions<'a>(
        connectors: &'a mut BackendConnectors<DB>,
        settings: &'a BackendSettings,
        state: &'a mut BackendState<DB>,
        query: &'a SqlQuery,
        event: &mut QueryExecutionEvent,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        event.sql_type = SqlQueryType::Other;
        event.destination = Some(QueryDestination::Readyset(None));

        let start = Instant::now();

        let res = match query {
            SqlQuery::Explain(ExplainStatement::LastStatement) => {
                state.preserve_last_query = true;
                state.explain_last_statement()
            }
            SqlQuery::Explain(ExplainStatement::Graphviz {
                simplified: _,
                for_cache,
            }) => connectors.noria.graphviz(for_cache.clone()).await,
            SqlQuery::Explain(ExplainStatement::Domains) => {
                connectors.noria.explain_domains().await
            }
            SqlQuery::Explain(ExplainStatement::Caches { all }) => {
                Self::explain_caches(connectors, state, *all).await
            }
            SqlQuery::Explain(ExplainStatement::Materializations { for_cache }) => {
                connectors
                    .noria
                    .explain_materializations(for_cache.clone())
                    .await
            }
            SqlQuery::Explain(explain @ ExplainStatement::CreateCache { .. }) => {
                if state.readyset_schema_route_all {
                    unsupported!("{CACHE_CREATE_IN_READYSET_SCHEMA_MSG}");
                }
                Self::explain_create_cache(connectors, settings, state, explain).await
            }
            SqlQuery::CreateCache(create_cache_stmt) => {
                if !settings.allow_cache_ddl {
                    unsupported!("{UNSUPPORTED_CACHE_DDL_MSG}");
                }
                if state.readyset_schema_route_all {
                    unsupported!("{CACHE_CREATE_IN_READYSET_SCHEMA_MSG}");
                }

                create_cache_stmt.detect_and_validate_bucket_always()?;

                let CreateCacheStatement {
                    name,
                    cache_type,
                    policy,
                    coalesce_ms,
                    adaptive,
                    inner,
                    trx_cache_policy,
                    concurrently,
                    unparsed_create_cache_statement: _,
                    topk_buffer_multiplier,
                    autoparam,
                } = create_cache_stmt;

                let cache_mode = settings.cache_mode;
                let deep_requested = *cache_type == Some(CacheType::Deep);
                let shallow_requested = *cache_type == Some(CacheType::Shallow);

                // AUTOPARAM decides the form a deep cache takes, and a shallow cache holds its
                // query with the literals its author wrote, so there is nothing for the clause to
                // apply to. Refuse it the way a shallow-only option is refused on a deep cache.
                if !autoparam.is_default()
                    && (shallow_requested || (cache_mode.is_shallow() && !deep_requested))
                {
                    unsupported!("AUTOPARAM is not supported for SHALLOW caches");
                }

                let (deep, shallow, schema_generation, registration) =
                    Self::query_from_cache_inner(connectors, settings, state, inner, *autoparam)
                        .await?;

                // Log a telemetry event
                if let Some(ref telemetry_sender) = state.telemetry_sender {
                    if let Err(e) = telemetry_sender.send_event(TelemetryEvent::CreateCache) {
                        warn!(error = %e, "Failed to send CREATE CACHE metric");
                    }
                } else {
                    trace!("No telemetry sender. not sending metric for CREATE CACHE");
                }

                let ddl_req =
                    Self::cache_ddl_request(connectors, create_cache_stmt, &deep, &shallow);
                let registration_ddl = ddl_req.clone();

                // Set by whichever branch builds a deep cache, so the registration below runs
                // once for all of them.
                let mut built_deep_cache = false;

                let created_cache =
                    if deep_requested || (cache_mode.is_deep() && !shallow_requested) {
                        let created = Self::create_deep_cache(
                            connectors,
                            settings,
                            state,
                            name.clone(),
                            deep,
                            shallow,
                            *trx_cache_policy,
                            *concurrently,
                            *topk_buffer_multiplier,
                            schema_generation,
                            ddl_req,
                            false,
                        )
                        .await;
                        built_deep_cache = created.is_ok();
                        created
                    } else if shallow_requested || (cache_mode.is_shallow() && !deep_requested) {
                        Self::create_shallow_cache(
                            connectors,
                            settings,
                            state,
                            name.clone(),
                            deep,
                            shallow,
                            *policy,
                            ddl_req,
                            *trx_cache_policy,
                            *coalesce_ms,
                            *adaptive,
                        )
                        .await
                    } else {
                        let res = Self::create_deep_cache(
                            connectors,
                            settings,
                            state,
                            name.clone(),
                            deep.clone(),
                            shallow.clone(),
                            *trx_cache_policy,
                            *concurrently,
                            *topk_buffer_multiplier,
                            schema_generation,
                            ddl_req.clone(),
                            true,
                        )
                        .await;
                        built_deep_cache = res.is_ok();
                        match res {
                            Ok(res) => Ok(res),
                            Err(error) if error.is_transient() => {
                                info!(%error, "Skipping CREATE CACHE due to transient error");
                                Err(ReadySetError::CreateCacheError(format!(
                                    "Please retry due to transient error: {error}"
                                )))
                            }
                            Err(error) => {
                                info!(
                                    %error,
                                    "Deep cache creation failed; falling back to shallow cache"
                                );
                                Self::create_shallow_cache(
                                    connectors,
                                    settings,
                                    state,
                                    name.clone(),
                                    deep,
                                    shallow,
                                    *policy,
                                    ddl_req,
                                    *trx_cache_policy,
                                    *coalesce_ms,
                                    *adaptive,
                                )
                                .await
                            }
                        }
                    };

                // A cache that keeps literals inline is reachable only through what a read
                // carries, so register that once the cache itself exists. Both branches that
                // build a deep cache reach here.
                if built_deep_cache && let Some(registration) = registration {
                    let name = name
                        .clone()
                        .unwrap_or_else(|| QueryId::from(&registration.request).into());
                    state.query_status_cache.register_inline_literal_cache(
                        registration,
                        name.clone(),
                        *trx_cache_policy,
                        registration_ddl.map(|mut ddl| {
                            ddl.cache_name = Some(name);
                            ddl
                        }),
                    )?;
                }
                created_cache
            }
            SqlQuery::DropCache(drop_cache) => {
                if !settings.allow_cache_ddl {
                    unsupported!("{}", UNSUPPORTED_CACHE_DDL_MSG)
                }
                let name = &drop_cache.name;

                // Try shallow first: a shallow cache also removes its persisted entry, matched by
                // the cache's own stored request.
                if state
                    .drop_shallow_cached_query(Some(name), None)
                    .await
                    .is_ok()
                {
                    Ok(noria_connector::QueryResult::Delete {
                        num_rows_deleted: 1,
                    })
                } else {
                    let res = Self::drop_cached_query(connectors, state, name).await;
                    // `drop_cached_query` can report Ok with zero rows deleted, in which case
                    // nothing was cached and there is no persisted entry to remove.
                    let dropped = matches!(
                        res,
                        Ok(noria_connector::QueryResult::Delete { num_rows_deleted }) if num_rows_deleted >= 1
                    );
                    if dropped {
                        let matched = retry_with_exponential_backoff!(
                            || async {
                                state.authority.remove_cache_ddl_requests_named(name).await
                            },
                            retries: 5,
                            delay: 1,
                            backoff: 2,
                        )
                        .unwrap_or(false);
                        // Entries written before `cache_name` existed can't be matched by name.
                        // Store a DROP marker so the controller still cancels them on replay.
                        if !matched {
                            let marker = CacheDDLRequest {
                                unparsed_stmt: drop_cache.display_unquoted().to_string(),
                                schema_search_path: vec![],
                                catalog: None,
                                dialect: settings.dialect.into(),
                                cache_name: None,
                            };
                            if let Err(e) = state.authority.add_cache_ddl_request(marker).await {
                                error!(error = %e, "Failed to store 'drop cache' fallback request");
                            }
                        }
                    }
                    res
                }
            }
            SqlQuery::DropAllCaches(DropAllCachesStatement { cache_type }) => {
                if !settings.allow_cache_ddl {
                    unsupported!("{}", UNSUPPORTED_CACHE_DDL_MSG);
                }
                Self::drop_all_caches(connectors, state, *cache_type).await
            }
            SqlQuery::FlushAllShallowCaches(_) => {
                if !settings.allow_cache_ddl {
                    unsupported!("{}", UNSUPPORTED_CACHE_DDL_MSG);
                }
                Self::flush_all_shallow_caches(state).await
            }
            SqlQuery::FlushCache(stmt) => {
                if !settings.allow_cache_ddl {
                    unsupported!("{}", UNSUPPORTED_CACHE_DDL_MSG);
                }
                Self::flush_shallow_cache(state, stmt).await
            }
            SqlQuery::DropAllProxiedQueries(_) => {
                if !settings.allow_cache_ddl {
                    unsupported!("{}", UNSUPPORTED_CACHE_DDL_MSG);
                }
                state.drop_all_proxied_queries().await
            }
            SqlQuery::Show(ShowStatement::CachedQueries(cache_type, query_id)) => {
                // Log a telemetry event
                if let Some(ref telemetry_sender) = state.telemetry_sender {
                    if let Err(e) = telemetry_sender.send_event(TelemetryEvent::ShowCaches) {
                        warn!(error = %e, "Failed to send SHOW CACHES metric");
                    }
                } else {
                    trace!("No telemetry sender. not sending metric for SHOW CACHES");
                }

                Self::show_caches(connectors, state, *cache_type, query_id.as_deref()).await
            }
            SqlQuery::Show(ShowStatement::ShallowCacheEntries { query_id, limit }) => {
                state
                    .show_shallow_entries(query_id.as_deref(), *limit)
                    .await
            }
            SqlQuery::Show(ShowStatement::ReadySetStatus) => Ok(state
                .status_reporter
                .report_status()
                .await
                .into_query_result()),
            SqlQuery::Show(ShowStatement::ReadySetStatusAdapter) => state.readyset_adapter_status(),
            SqlQuery::Show(ShowStatement::ReadySetMigrationStatus(id)) => {
                connectors.noria.migration_status(*id).await
            }
            SqlQuery::Show(ShowStatement::ReadySetVersion) => readyset_version(),
            SqlQuery::Show(ShowStatement::ReadySetTables(options)) => {
                connectors.noria.table_statuses(options.all).await
            }
            SqlQuery::Show(ShowStatement::Connections) => state.show_connections(),
            SqlQuery::Show(ShowStatement::ProxiedQueries(ProxiedQueriesOptions {
                query_id,
                only_supported,
                limit,
                cache_type,
            })) => {
                // Log a telemetry event
                if let Some(ref telemetry_sender) = state.telemetry_sender {
                    if let Err(e) = telemetry_sender.send_event(TelemetryEvent::ShowProxiedQueries)
                    {
                        warn!(error = %e, "Failed to send SHOW PROXIED QUERIES metric");
                    }
                } else {
                    trace!("No telemetry sender. not sending metric for SHOW PROXIED QUERIES");
                }

                Self::show_proxied_queries(
                    state,
                    settings,
                    query_id,
                    *only_supported,
                    *limit,
                    *cache_type,
                )
                .await
            }
            SqlQuery::Show(ShowStatement::ReplayPaths) => connectors.show_replay_paths().await,
            SqlQuery::Show(ShowStatement::Rls(_maybe_table)) => {
                unsupported!("SHOW RLS statement is not yet supported")
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::ResnapshotTable(stmt)) => {
                let mut table = stmt.table.clone();
                connectors.noria.resnapshot_table(&mut table).await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::AddTables(stmt)) => {
                let mut tables = stmt.tables.clone();
                connectors.noria.add_filter_tables(&mut tables).await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::AddDatabases(stmt)) => {
                let databases = &stmt.databases;
                connectors.noria.add_replication_catalogs(databases).await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::DropDatabases(stmt)) => {
                let databases = &stmt.databases;
                connectors.noria.drop_replication_catalogs(databases).await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::EnterMaintenanceMode) => {
                connectors.noria.enter_maintenance_mode().await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::ExitMaintenanceMode) => {
                connectors.noria.exit_maintenance_mode().await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::Shutdown(stmt)) => {
                if !settings.admin {
                    unsupported!("ALTER READYSET SHUTDOWN is only available on the admin port");
                }
                let shutdown = settings
                    .shutdown_request
                    .as_ref()
                    .ok_or_else(|| internal_err!("This deployment cannot be shut down over SQL"))?;
                if stmt.reset {
                    let dir = settings.storage_dir.as_ref().ok_or_else(|| {
                        internal_err!("This deployment has no storage directory to reset")
                    })?;
                    tokio::fs::write(dir.join(STORAGE_RESET_MARKER), b"")
                        .await
                        .map_err(|e| internal_err!("Failed to request a reset: {e}"))?;
                }
                info!(reset = stmt.reset, "Shutting down on request");
                shutdown.notify_one();
                Ok(noria_connector::QueryResult::Empty)
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::SetLogLevel(directives)) => {
                match readyset_tracing::set_log_level(directives) {
                    Ok(()) => Ok(noria_connector::QueryResult::Empty),
                    Err(e) => Err(internal_err!("Failed to set log level: {e}")),
                }
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::SetEviction(stmt)) => {
                use std::time::Duration;

                let period = stmt.period.map(Duration::from_millis);
                let limit = stmt.limit.map(|l| l as usize);

                info!(
                    limit_bytes = ?limit,
                    period_ms = ?period,
                    "Setting eviction configuration"
                );

                connectors.noria.set_eviction(period, limit).await?;
                Ok(noria_connector::QueryResult::Empty)
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::ChangeUpstream(
                ChangeUpstreamStatement { url },
            )) => Self::change_upstream(settings, state, &mut connectors.noria, url).await,
            SqlQuery::AlterReadySet(AlterReadysetStatement::StopReplication { channel }) => {
                connectors.noria.stop_replication(channel.clone()).await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::StartReplication { channel }) => {
                connectors.noria.start_replication(channel.clone()).await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::SetReplicationPosition(
                SetReplicationPositionStatement { position, channel },
            )) => {
                connectors
                    .noria
                    .set_replication_position(position, channel.clone())
                    .await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::ChangeCdc(ChangeCdcStatement {
                url,
            })) => {
                // The parse error may hold credentials.
                let servers = url
                    .parse::<UpstreamServers>()
                    .map_err(|_| internal_err!("invalid CDC URL"))?;
                if Dialect::from(servers.database_type()) == Dialect::PostgreSQL
                    && servers.db_name().is_none()
                    && !settings.cache_mode.is_shallow()
                {
                    unsupported!(
                        "When not in shallow cache only mode, a CDC URL must specify a database"
                    );
                }
                let result = connectors.noria.change_cdc_url(url).await?;
                // The controller stored the new list; keep this adapter's copy in step.
                if let Some(config) = &state.upstream_config {
                    config.write().await.cdc_db_url = servers.into_vec();
                }
                Ok(result)
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::ShallowCacheAllowlistChange(stmt)) => {
                // Mutating an allowlist steers what auto-caches and persists to
                // the authority, so it belongs to the cache-DDL family and is
                // gated the same way (read-only SHOW is not).
                if settings.allow_cache_ddl {
                    Self::alter_shallow_cache_allowlist(state, stmt).await
                } else {
                    unsupported!(
                        "ALTER READYSET SHALLOW CACHE ALLOWED requires cache DDL to be enabled"
                    )
                }
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::AddUser(stmt)) => {
                Self::add_user(settings, state, stmt).await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::ModifyUser(stmt)) => {
                Self::modify_user(settings, state, stmt).await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::DropUser(stmt)) => {
                Self::drop_user(settings, state, stmt).await
            }
            SqlQuery::AlterReadySet(AlterReadysetStatement::FlushPrivileges) => {
                // Any authenticated user may request re-validation: deny-means-proxy caps the
                // blast radius at one pass of probe load, never a wrong answer.
                state.acl.send_lifecycle(AclMessage::FullPass {
                    trigger: PassTrigger::FlushPrivileges,
                });
                Ok(noria_connector::QueryResult::Empty)
            }
            SqlQuery::CreateRls(_create_rls) => {
                unsupported!("CREATE RLS statement is not yet supported")
            }
            SqlQuery::DropRls(_drop_rls) => {
                unsupported!("DROP RLS statement is not yet supported")
            }
            SqlQuery::CreateMcpToken(stmt) => Self::create_mcp_token(state, stmt).await,
            SqlQuery::DropMcpToken(stmt) => Self::drop_mcp_token(state, stmt).await,
            SqlQuery::AlterMcpToken(stmt) => Self::alter_mcp_token(state, stmt).await,
            SqlQuery::Show(ShowStatement::McpTokens) => Self::show_mcp_tokens(state).await,
            SqlQuery::Show(ShowStatement::ShallowCacheAllowlist(kind)) => {
                Self::show_shallow_cache_allowlist(state, *kind).await
            }
            _ => Err(internal_err!("Provided query is not a Readyset extension")),
        };

        event.readyset_event = Some(ReadysetExecutionEvent::Other {
            duration: start.elapsed(),
        });

        res
    }

    /// Gets a list of all `CREATE CACHE ...` statements, with each cache's database if `all`
    async fn explain_caches(
        connectors: &mut BackendConnectors<DB>,
        state: &BackendState<DB>,
        all: bool,
    ) -> ReadySetResult<noria_connector::QueryResult<'static>> {
        // Without ALL, list only the session's database's caches.
        let database = connectors.noria.upstream_database().cloned();
        let views = if all || database.is_none() {
            connectors.noria.verbose_views(None, None).await?
        } else {
            vec![]
        };
        let mut results: Vec<(Option<SqlIdentifier>, String)> = views
            .into_iter()
            .map(|view| {
                let off = state.query_status_cache.keeps_literals_inline(&view.name);
                let mut create = CreateCacheStatement::from(view);
                create.autoparam.off = off;
                // Deep caches use the upstream URL's database.
                (None, create.display(DB::SQL_DIALECT).to_string())
            })
            .collect();
        results.extend(
            state
                .shallow
                .list_caches(None, None)
                .into_iter()
                .filter(|info| all || info.request.database == database)
                .map(|info| {
                    let database = info.request.database.clone();
                    let quote = |id| DB::SQL_DIALECT.quote_identifier(id).to_string();
                    let prefix = match (DB::SQL_DIALECT, &info.request.schema_search_path[..]) {
                        (_, []) => String::new(),
                        (Dialect::MySQL, [db, ..]) => format!("USE {}; ", quote(db)),
                        (Dialect::PostgreSQL, path) => format!(
                            "SET search_path = {}; ",
                            path.iter().map(quote).collect::<Vec<_>>().join(", ")
                        ),
                    };
                    let create = CreateCacheStatement::from(info)
                        .display(DB::SQL_DIALECT)
                        .to_string();
                    (database, prefix, create)
                })
                .sorted()
                .map(|(database, prefix, create)| (database, format!("{prefix}{create}"))),
        );

        let url_database = Self::url_database(state).await;
        let rows = results
            .into_iter()
            .map(|(database, query)| {
                let mut row = vec![DfValue::from(query)];
                if all {
                    let database = database.as_deref().or(url_database.as_deref());
                    row.push(database.unwrap_or_default().into());
                }
                row
            })
            .collect();
        let select_schema = if all {
            create_dummy_schema!("query", "database")
        } else {
            create_dummy_schema!("query")
        };

        Ok(noria_connector::QueryResult::from_owned(
            select_schema,
            vec![Results::new(rows)],
        ))
    }
}

/// Remove a DDL request from authority when cache creation fails.
///
/// The extend_recipe may have failed, in which case we should remove our intention
/// to create this cache. Extend recipe waits a bit and then returns an
/// Ok(ExtendRecipeResult::Pending) if it is still creating a cache in the
/// background, so we don't remove the ddl request for timeouts.
async fn remove_ddl_on_error<T, F, Fut>(
    res: &Result<T, ReadySetError>,
    authority: &Arc<Authority>,
    ddl_req: Option<CacheDDLRequest>,
    name: Option<Relation>,
    cache_type: &str,
    remove: F,
    quiet: bool,
) where
    F: Fn(Arc<Authority>, CacheDDLRequest) -> Fut,
    Fut: Future<Output = ReadySetResult<()>>,
{
    if res.is_ok() {
        return;
    }

    let Some(ddl_req) = ddl_req else {
        return;
    };

    let remove = retry_with_exponential_backoff!(
        || async {
            let ddl_req = ddl_req.clone();
            remove(authority.clone(), ddl_req).await
        },
        retries: 5,
        delay: 1,
        backoff: 2,
    );
    if remove.is_err() {
        error!(
            "Failed to remove stored 'create {cache_type} cache' request. \
             It will be re-run if there is a backwards incompatible upgrade.",
        );
    }

    if let Err(e) = res
        && !quiet
    {
        error!(
            name = %name.unwrap_or("".into()).display_unquoted(),
            "Failed to create {cache_type} cache: {e}",
        );
    }
}
