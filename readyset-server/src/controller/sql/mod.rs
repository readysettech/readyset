use std::cell::{RefCell, RefMut};
use std::collections::{HashMap, HashSet};
use std::ops::DerefMut;
use std::str;
use std::vec::Vec;

use ::mir::visualize::GraphViz;
use ::mir::DfNodeIndex;
use itertools::Itertools;
use petgraph::graph::NodeIndex;
use readyset_client::consensus::{PersistedCustomType, SchemaCatalogEntry};
use readyset_client::query::QueryId;
use readyset_client::recipe::changelist::{AlterTypeChange, Change, PostgresTableMetadata};
use readyset_client::recipe::ChangeList;
use readyset_client::TableStatus;
use readyset_data::dialect::SqlEngine;
use readyset_data::{DfType, Dialect, PgEnumMetadata};
use readyset_errors::{
    internal, internal_err, invalid_query_err, invariant, unsupported, ReadySetError,
    ReadySetResult,
};
use readyset_sql::ast::{
    self, AlterTableDefinition, CacheType, CompoundSelectStatement, CreateTableBody,
    CreateTableOption, CreateTableStatement, CreateViewStatement, Expr, FieldDefinitionExpr,
    NonReplicatedRelation, Relation, SelectSpecification, SelectStatement, SqlIdentifier, SqlType,
    TableExpr, TableKey, TrxCachePolicy,
};
use readyset_sql::DialectDisplay;
use readyset_sql_passes::adapter_rewrites::AdapterRewriteContext;
use readyset_sql_passes::alias_removal::TableAliasRewrite;
use readyset_sql_passes::{
    BaseSchemasContext, CanQuery, DetectUnsupportedPlaceholders, ImpliedTablesContext,
    ResolveSchemasContext, Rewrite, RewriteContext, RewriteDialectContext, StarExpansionContext,
};
use readyset_util::redacted::Sensitive;
use schema_catalog::{SchemaCatalog, SchemaGeneration};
use tracing::{debug, error, info, trace, warn};
use vec1::Vec1;

use self::mir::{LeafBehavior, NodeIndex as MirNodeIndex, SqlToMirConverter};
use self::query_graph::to_query_graph;
pub(crate) use self::recipe::{ExprId, Recipe, Schema};
use self::registry::ExprRegistry;
use crate::controller::mir_to_flow::{mir_node_to_flow_parts, mir_query_to_flow_parts};
pub(crate) use crate::controller::sql::registry::RecipeExpr;
use crate::controller::Migration;
use crate::sql::mir::MirRemovalResult;
use crate::ReuseConfigType;

pub(crate) mod mir;
mod query_graph;
mod query_signature;
mod recipe;
mod registry;

/// Configuration for converting SQL to dataflow
#[derive(Clone, Debug)]
#[non_exhaustive]
pub(crate) struct Config {
    pub(crate) reuse_type: Option<ReuseConfigType>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            reuse_type: Some(ReuseConfigType::Finkelstein),
        }
    }
}

/// Information about a SQL `VIEW` that has been registered with Readyset. Holds the view's
/// definition as originally created, used both to compile the view to dataflow when a query
/// first selects FROM it and to emit the view's DDL into the persisted schema catalog. Used as
/// the value in [`SqlIncorporator::views`].
#[derive(Clone, Debug)]
struct RegisteredView {
    /// The name of the view.
    ///
    /// This exists here in addition to as the key in `SqlIncorporator.views` because it
    /// makes it easier to make sure view names are always schema-qualified
    name: Relation,

    /// The definition of the view itself
    definition: SelectSpecification,

    /// The schema of the view
    schema: Vec<SqlIdentifier>,

    /// The schema search path that the view was created with
    schema_search_path: Vec<SqlIdentifier>,

    /// Whether the view has been compiled to dataflow. Set when a query first selects FROM the
    /// view; cleared if the view's dataflow is removed (e.g. because a relation it depends on
    /// was dropped), so the view can be compiled again on its next reference.
    compiled: bool,
}

/// Schema for a SQL base node
#[derive(Clone, Debug)]
pub(crate) struct BaseSchema {
    /// The body of the original `CREATE TABLE` statement for the table
    pub statement: CreateTableBody,
    /// Metadata about the table from PostgreSQL, if any
    pub pg_meta: Option<PostgresTableMetadata>,
}

/// Long-lived struct that holds information about the SQL queries (tables, views, and caches) that
/// have been incorporated into the dataflow graph.
///
/// The incorporator shares the lifetime of the dataflow graph it is associated with.
///
/// The entrypoints for adding queries to the `SqlIncorporator` are:
///
/// * [`add_table`][Self::add_table], to add a new `TABLE`
/// * [`add_view`][Self::add_view], to add a new `VIEW`
/// * [`add_query`][Self::add_query], to add a new cached query
#[derive(Clone, Debug)]
pub(crate) struct SqlIncorporator {
    mir_converter: SqlToMirConverter,
    leaf_addresses: HashMap<Relation, NodeIndex>,

    num_queries: usize,

    /// All SQL VIEWs which have been added to Readyset, represented as a map from the
    /// (schema-qualified!) name of the view to the view's original definition. Views are
    /// compiled to dataflow lazily, when a query first selects FROM them; each entry tracks
    /// whether that has happened yet.
    views: HashMap<Relation, RegisteredView>,

    base_schemas: HashMap<Relation, BaseSchema>,
    view_schemas: HashMap<Relation, Vec<SqlIdentifier>>,

    /// User-defined custom types, indexed by (schema-qualified) name.
    ///
    /// Internally, we just represent custom types as named aliases for a [`DfType`].
    custom_types: HashMap<Relation, DfType>,

    /// Map from the catalog and postgresql `oid` of custom types to the names of those custom
    /// types. An `oid` is unique only within its catalog.
    ///
    /// # Invariants
    ///
    /// All values in this map will also be keys in `self.custom_types`.
    custom_types_by_oid: HashMap<(Option<SqlIdentifier>, u32), Relation>,

    pub(crate) config: Config,

    /// SQL dialect affecting interpretation of AST nodes and some semantics
    pub(crate) dialect: Dialect,

    /// A structure which keeps track of all the raw AST expressions in the schema, and their
    /// dependencies on each other
    registry: ExprRegistry,

    /// Whether or to treat failed writes to base tables as no-ops
    permissive_writes: bool,
}

impl SqlIncorporator {
    /// Creates a new `SqlIncorporator` for an empty flow graph.
    pub fn new(dialect: Dialect) -> Self {
        Self {
            mir_converter: SqlToMirConverter::new(dialect),
            leaf_addresses: Default::default(),
            num_queries: Default::default(),
            views: Default::default(),
            base_schemas: Default::default(),
            view_schemas: Default::default(),
            custom_types: Default::default(),
            custom_types_by_oid: Default::default(),
            config: Default::default(),
            dialect,
            registry: Default::default(),
            permissive_writes: Default::default(),
        }
    }

    /// Set the MIR configuration for future migrations
    pub(crate) fn set_mir_config(&mut self, mir_config: mir::Config) {
        self.mir_converter.set_config(mir_config);
    }

    /// Set the permissive write behavior for base tables
    pub(crate) fn set_permissive_writes(&mut self, permissive_writes: bool) {
        self.permissive_writes = permissive_writes;
    }

    pub(crate) fn mir_config(&self) -> &mir::Config {
        self.mir_converter.config()
    }

    /// Disable node reuse for future migrations.
    #[allow(unused)]
    pub(crate) fn disable_reuse(&mut self) {
        self.config.reuse_type = None;
    }

    /// Disable node reuse for future migrations.
    #[allow(unused)]
    pub(crate) fn enable_reuse(&mut self, reuse_type: ReuseConfigType) {
        self.config.reuse_type = Some(reuse_type);
    }

    /// Rewrite the given SQL statement to normalize, validate, and desugar it, based on the stored
    /// relations in `self`.
    ///
    /// Can optionally provide a mutable reference to a list of names of non-existent tables which,
    /// if created, should invalidate the query
    ///
    /// Tables and custom types resolve in `catalog`.
    // TODO(aspen): This should really be happening as part of the `add_<whatever>` methods (it was,
    // before this was made pub(crate)) but since the recipe expression registry stores expressions
    // we need it happening earlier. We should move it back to its rightful place once we can get
    // rid of that.
    pub(crate) fn rewrite<S>(
        &self,
        mut stmt: S,
        catalog: Option<&SqlIdentifier>,
        query_name: Option<&str>,
        search_path: &[SqlIdentifier],
        dialect: Dialect,
        invalidating_tables: Option<&RefCell<Vec<Relation>>>,
        table_alias_rewrites: Option<&RefCell<Vec<TableAliasRewrite>>>,
    ) -> ReadySetResult<S>
    where
        S: Rewrite,
    {
        stmt.rewrite(&SqlIncorporatorRewriteContext {
            this: self,
            base_schemas: self
                .base_schemas
                .iter()
                .map(|(k, BaseSchema { statement, .. })| (k, statement))
                .collect(),
            uncompiled_views: self
                .views
                .iter()
                .filter(|(_, view)| !view.compiled)
                .map(|(name, _)| name)
                .collect::<Vec<_>>(),
            custom_types: self
                .custom_types
                .keys()
                .filter(|t| t.catalog.as_ref() == catalog)
                .filter_map(|t| Some((t.schema.as_ref()?, &t.name)))
                .fold(HashMap::new(), |mut acc, (schema, name)| {
                    acc.entry(schema).or_default().insert(name);
                    acc
                }),
            search_path,
            catalog,
            dialect,
            invalidating_tables,
            table_alias_rewrites,
            query_name,
        })?;
        Ok(stmt)
    }

    /// Apply the change list to the current migration.
    ///
    /// Collects any table status changes in the table_statuses map, if provided.
    pub(crate) fn apply_changelist(
        &mut self,
        changelist: ChangeList,
        mig: &mut Migration<'_>,
        mut table_statuses: Option<&mut HashMap<Relation, TableStatus>>,
    ) -> ReadySetResult<()> {
        debug!(
            num_queries = self.registry.len(),
            named_queries = self.registry.num_aliases(),
        );

        let ChangeList {
            changes,
            schema_search_path,
            catalog,
            dialect,
        } = changelist;

        for change in changes {
            match change {
                Change::CreateTable {
                    statement: mut cts,
                    pg_meta,
                } => {
                    cts =
                        self.rewrite(cts, None, None, &schema_search_path, dialect, None, None)?;

                    if cts.if_not_exists
                        && matches!(
                            self.registry.get(&cts.table),
                            Some(RecipeExpr::Table { .. })
                        )
                    {
                        antithesis_sdk::assert_reachable!(
                            "Ignored replayed CREATE TABLE IF NOT EXISTS for an existing table",
                            &serde_json::json!({
                                "table": cts.table.display_unquoted().to_string()
                            })
                        );
                        continue;
                    }

                    let body = match cts.body {
                        Ok(body) => body,
                        Err(unparsed) => unsupported!(
                            "CREATE TABLE {} body failed to parse: {}",
                            cts.table.display_unquoted(),
                            Sensitive(&unparsed)
                        ),
                    };
                    if dialect.engine() == SqlEngine::MySQL {
                        let options = match cts.options {
                            Ok(options) => options,
                            Err(unparsed) => unsupported!(
                                "CREATE TABLE {} options failed to parse: {}",
                                cts.table.display_unquoted(),
                                Sensitive(&unparsed)
                            ),
                        };
                        if let Some(CreateTableOption::Engine(Some(storage_engine))) = options
                            .iter()
                            .find(|option| matches!(option, CreateTableOption::Engine(Some(_))))
                        {
                            if !dialect.storage_engine_is_supported(storage_engine) {
                                unsupported!(
                                    "CREATE TABLE {} specifies unsupported storage engine: {}",
                                    cts.table.display_unquoted(),
                                    storage_engine
                                )
                            }
                        }
                    }
                    if body.fields.is_empty() {
                        return Err(ReadySetError::TableError {
                            table: cts.table.clone(),
                            source: Box::new(ReadySetError::Unsupported(
                                "tables must have at least one column".to_string(),
                            )),
                        });
                    }
                    match self.registry.get(&cts.table) {
                        Some(RecipeExpr::Table {
                            body: current_body, ..
                        }) => {
                            // Table already exists, so check if it has been changed.
                            if current_body != &body {
                                // Table has changed. Drop and recreate.
                                info!(
                                    table = %cts.table.display_unquoted(),
                                    "table exists and has changed. Dropping and recreating..."
                                );
                                self.drop_and_recreate_table(
                                    &cts.table.clone(),
                                    body,
                                    pg_meta,
                                    mig,
                                )?;
                                if let Some(table_statuses) = table_statuses.as_mut() {
                                    table_statuses
                                        .insert(cts.table.clone(), TableStatus::Initializing);
                                }
                                continue;
                            }
                            if let Some(table_statuses) = table_statuses.as_mut() {
                                table_statuses.insert(cts.table.clone(), TableStatus::Online);
                            }
                            trace!(
                                name = %cts.table.name,
                                "table exists, but hasn't changed. Ignoring..."
                            );
                        }
                        Some(RecipeExpr::View { .. }) => {
                            return Err(ReadySetError::ViewAlreadyExists(
                                cts.table.name.clone().into(),
                            ))
                        }
                        _ => {
                            self.invalidate_queries_for_added_relation(&cts.table, mig)?;
                            self.add_table(cts.table.clone(), body.clone(), pg_meta.clone(), mig)?;
                            if let Some(table_statuses) = table_statuses.as_mut() {
                                table_statuses.insert(cts.table.clone(), TableStatus::Initializing);
                            }
                            self.registry.add_query(RecipeExpr::Table {
                                name: cts.table,
                                body,
                                pg_meta,
                            })?;
                        }
                    }
                }
                Change::AddNonReplicatedRelation(table) => {
                    if let Some(table_statuses) = table_statuses.as_mut() {
                        table_statuses.insert(
                            table.name.clone(),
                            TableStatus::NotReplicated(table.reason.clone()),
                        );
                    }
                    self.add_non_replicated_relation(table);
                }
                Change::CreateView(mut stmt) => {
                    if let Some(first_schema) = schema_search_path.first() {
                        if stmt.name.schema.is_none() {
                            stmt.name.schema = Some(first_schema.clone())
                        }
                    }

                    let definition = match stmt.definition {
                        Ok(definition) => *definition,
                        Err(unparsed) => unsupported!(
                            "CREATE VIEW {} body failed to parse: {}",
                            stmt.name.display_unquoted(),
                            Sensitive(&unparsed)
                        ),
                    };

                    self.invalidate_queries_for_added_relation(&stmt.name, mig)?;
                    self.add_view(stmt.name, definition, schema_search_path.clone())?;
                }
                Change::CreateCache(cc) => {
                    self.add_query(
                        cc.name,
                        *cc.statement,
                        cc.trx_cache_policy,
                        cc.topk_buffer_multiplier,
                        &schema_search_path,
                        catalog.clone(),
                        mig,
                    )?;
                }
                ref change @ Change::AlterTable(ref alter_table_body) => {
                    // for PG we don't replicate create index. Also Foreign key is not retrieved
                    // as part of SHOW CREATE TABLE so we don't need to modify the base schema
                    if dialect.engine() == SqlEngine::MySQL {
                        let mut table = alter_table_body.table.clone();
                        self.modify_base_schema(&mut table, &schema_search_path, change)?;
                    }
                }
                Change::CreateType { mut name, ty } => {
                    if let Some(first_schema) = schema_search_path.first() {
                        if name.schema.is_none() {
                            name.schema = Some(first_schema.clone())
                        }
                    }
                    // Custom types must be schema-qualified by the time they reach the server.
                    if name.schema.is_none() {
                        return Err(invalid_query_err!(
                            "Custom type {} must be schema-qualified",
                            name.display_unquoted()
                        ));
                    }
                    let needs_resnapshot = if let Some(existing_ty) = self.get_custom_type(&name) {
                        invariant!(self.registry.contains_custom_type(&name));
                        // Type already exists, so check if it has been changed in a way that
                        // requires dropping and recreating dependent tables
                        match (existing_ty, &ty) {
                            (
                                DfType::Enum {
                                    variants: original_variants,
                                    ..
                                },
                                DfType::Enum {
                                    variants: new_variants,
                                    ..
                                },
                            ) => {
                                new_variants.len() > original_variants.len()
                                    && new_variants[..original_variants.len()]
                                        != **original_variants
                            }
                            _ => true,
                        }
                    } else {
                        false
                    };

                    self.registry.add_custom_type(name.clone());
                    self.add_custom_type(name.clone(), ty);
                    if needs_resnapshot {
                        debug!(
                            name = %name.display_unquoted(),
                            "Replacing existing custom type"
                        );
                        for expr in self
                            .registry
                            .expressions_referencing_custom_type(&name)
                            .cloned()
                            .collect::<Vec<_>>()
                        {
                            match expr {
                                RecipeExpr::Table {
                                    name,
                                    body,
                                    pg_meta,
                                } => {
                                    if let Some(table_statuses) = table_statuses.as_mut() {
                                        table_statuses
                                            .insert(name.clone(), TableStatus::Initializing);
                                    }
                                    self.drop_and_recreate_table(&name, body, pg_meta, mig)?;
                                }
                                RecipeExpr::View { name, .. } | RecipeExpr::Cache { name, .. } => {
                                    self.remove_expression(&name, mig)?;
                                }
                            }
                        }
                    }
                }
                Change::Drop {
                    mut name,
                    if_exists,
                } => {
                    if name.schema.is_none() {
                        if let Some(first_schema) = schema_search_path.first() {
                            name.schema = Some(first_schema.clone());
                        }
                    }
                    self.drop_relation(name, if_exists, table_statuses.as_deref_mut(), mig)?;
                }
                Change::DropSchema(schema) => {
                    let relations = self.relations_in_schema(&schema);
                    info!(schema = %schema, relations = relations.len(), "dropping schema");
                    antithesis_sdk::assert_sometimes!(
                        !relations.is_empty(),
                        "Replicated schema drop removed its relations",
                        &serde_json::json!({ "schema": schema.to_string() })
                    );
                    // `if_exists = true` because dropping a table takes its dependent views with
                    // it, so a later name may already be gone.
                    for name in relations {
                        self.drop_relation(name, true, table_statuses.as_deref_mut(), mig)?;
                    }
                }
                Change::AlterType { oid, name, change } => {
                    let (ty, _old_name) =
                        self.alter_custom_type(oid, &name, change).map_err(|e| {
                            e.context(format!(
                                "while altering custom type {}",
                                name.display_unquoted()
                            ))
                        })?;
                    let ty = ty.clone();

                    let mut table_names = vec![];
                    let mut queries_to_remove = vec![];
                    for expr in self
                        .registry
                        .expressions_referencing_custom_type(&name)
                        // TODO: this cloned+collect can go away once this happens inside
                        // SqlIncorporator
                        .cloned()
                        .collect::<Vec<_>>()
                    {
                        match expr {
                            RecipeExpr::Table {
                                name: table_name,
                                body,
                                pg_meta: _,
                            } => {
                                for field in body.fields.iter() {
                                    if matches!(&field.sql_type, SqlType::Other(t) if t == &name) {
                                        self.set_base_column_type(
                                            &table_name,
                                            &field.column,
                                            ty.clone(),
                                            mig,
                                        )?;
                                    }
                                }

                                table_names.push(table_name);
                            }

                            RecipeExpr::View { name, .. } | RecipeExpr::Cache { name, .. } => {
                                queries_to_remove.push(name.clone());
                            }
                        }
                    }

                    for table_name in table_names {
                        self.remove_dependent_queries(&table_name, mig)?;
                    }

                    for name in queries_to_remove {
                        self.remove_expression(&name, mig)?;
                    }
                }
            }
        }

        Ok(())
    }

    fn invalidate_queries_for_added_relation(
        &mut self,
        relation: &Relation,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<()> {
        let invalidate_queries = self
            .registry
            .queries_to_invalidate_for_table(relation)
            .cloned()
            .collect::<Vec<_>>();

        for invalidate_query in invalidate_queries {
            info!(
                table = %relation.display_unquoted(),
                query = %invalidate_query.display_unquoted(),
                "Created relation invalidates previously-created query due to schema resolution; \
                 dropping query"
            );
            self.remove_expression(&invalidate_query, mig)?;
        }

        Ok(())
    }

    /// Add a new table, specified by the given `CREATE TABLE` statement, to the graph, using the
    /// given `mig` to track changes.
    pub(crate) fn add_table(
        &mut self,
        name: Relation,
        body: CreateTableBody,
        pg_meta: Option<PostgresTableMetadata>,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<()> {
        let (name, dataflow_idx) = self.add_base_via_mir(name, body, pg_meta, mig)?;
        self.remove_non_replicated_relation(&NonReplicatedRelation::new(name.clone()));
        self.leaf_addresses.insert(name, dataflow_idx);
        Ok(())
    }

    /// Add a new SQL VIEW, specified by the given `CREATE VIEW` statement, to the db
    fn add_view(
        &mut self,
        name: Relation,
        definition: SelectSpecification,
        schema_search_path: Vec<SqlIdentifier>,
    ) -> ReadySetResult<()> {
        trace!(name = %name.display_unquoted(), "Adding uncompiled view");
        self.remove_non_replicated_relation(&NonReplicatedRelation::new(name.clone()));

        let rewritten_definition = self.rewrite(
            definition.clone(),
            name.catalog.as_ref(),
            Some(&name.name),
            &schema_search_path,
            self.dialect,
            None,
            None,
        )?;

        let schema = Self::schema_from_select_spec(&rewritten_definition)?;

        self.views.insert(
            name.clone(),
            RegisteredView {
                name,
                definition,
                schema,
                schema_search_path,
                compiled: false,
            },
        );
        Ok(())
    }

    fn schema_from_select_spec(spec: &SelectSpecification) -> ReadySetResult<Vec<SqlIdentifier>> {
        let fields = match spec {
            SelectSpecification::Simple(select) => &select.fields,
            SelectSpecification::Compound(select) => {
                if let Some((_, first_select)) = select.selects.first() {
                    &first_select.fields
                } else {
                    return Ok(Vec::new());
                }
            }
        };

        fields
            .iter()
            .map(|field| match field {
                FieldDefinitionExpr::Expr { alias: Some(alias), .. } => Ok(alias.clone()),
                FieldDefinitionExpr::Expr { expr: Expr::Column(column), .. } => Ok(column.name.clone()),
                _ => internal!(
                    "Star expansion should have already happened during rewrite, got non-alias {field:?}"
                ),
            })
            .try_collect()
    }

    /// Add a new query to the graph, using the given `mig` to track changes.
    ///
    /// If `name` is provided, will use that as the name for the query to add, otherwise a unique
    /// name will be generated from the query. In either case, returns the name of the added query.
    ///
    /// The query's relations resolve in `catalog`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn add_query(
        &mut self,
        name: Option<Relation>,
        mut stmt: SelectStatement,
        trx_cache_policy: TrxCachePolicy,
        topk_buffer_multiplier: Option<usize>,
        schema_search_path: &[SqlIdentifier],
        catalog: Option<SqlIdentifier>,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<Relation> {
        let name = name.unwrap_or_else(|| format!("q_{}", self.num_queries).into());
        // TOPK_BUFFER_MULTIPLIER only affects queries that lower to a TopK dataflow node. A
        // TopK is produced when the SELECT has a `LIMIT` with no `OFFSET` (a non-zero offset
        // makes it a Paginate node, which doesn't honor the multiplier). Reject early so the
        // user gets a clear error instead of a silently-ignored knob.
        if topk_buffer_multiplier.is_some() {
            let limit = stmt.limit_clause.limit();
            let offset = stmt.limit_clause.offset();
            let has_topk = limit.is_some() && offset.is_none();
            if !has_topk {
                unsupported!("TOPK_BUFFER_MULTIPLIER requires a query with LIMIT and no OFFSET");
            }
        }
        let query_id = QueryId::from_select(&stmt, schema_search_path, catalog.as_ref());

        // Make a copy of our current state, and first perform modifications on it.  If the cache
        // is successfully created, we update our own state with this working copy.  If instead we
        // find the cache already exists, drop the modified copy on the floor, as it may have been
        // modified to contain references to nodes we won't actually add to the dataflow graph.
        let mut next = self.clone();

        let invalidating_tables = RefCell::new(Vec::new());
        let detect_placeholders_config =
            readyset_sql_passes::detect_unsupported_placeholders::Config {
                allow_mixed_comparisons: next.mir_converter.config.allow_mixed_comparisons,
            };
        let mir_query = match stmt
            .detect_unsupported_placeholders(detect_placeholders_config)
            .and_then(|_| {
                next.select_query_to_mir(
                    name.clone(),
                    catalog.as_ref(),
                    &mut stmt,
                    schema_search_path,
                    Some(invalidating_tables.borrow_mut().deref_mut()),
                    LeafBehavior::Leaf,
                    topk_buffer_multiplier,
                    mig,
                )
            }) {
            // Placeholders were supported and we successfully added a query
            Ok(mir_query) => Ok(Some(mir_query)),
            // Placeholder positions were not supported in the query, see if we can reuse an
            // existing cached query.
            Err(err @ ReadySetError::UnsupportedPlaceholders { .. }) => {
                // We must rewrite before looking for a query we can reuse.
                invalidating_tables.borrow_mut().clear();
                let rewritten_stmt = next.rewrite(
                    stmt.clone(),
                    catalog.as_ref(),
                    Some(&name.name),
                    schema_search_path,
                    mig.dialect,
                    Some(&invalidating_tables),
                    None,
                )?;
                let caches = next.registry.caches_for_query(rewritten_stmt)?;
                if caches.is_empty() {
                    // Can't reuse anything. Return the error.
                    return Err(err);
                } else {
                    #[allow(clippy::unwrap_used)]
                    // we checked that caches is not empty
                    next.registry
                        .add_reused_caches(name.clone(), Vec1::try_from(caches).unwrap());
                    warn!(%err, "Migration failed");
                    info!(
                        "Found compatible view for {}. View may not satisfy all possible \
                         placeholder values",
                        name.display_unquoted()
                    );
                    // We have nothing to add to the graph so we return None. However, we can't exit
                    // here, because we need to add the query to registry.
                    Ok(None)
                }
            }
            // We did not detect unsupported placeholders, but we failed to migrate the query.
            // Unlikely that we could reuse a cache, so we don't attempt to do so.
            Err(err) => Err(err),
        }?;

        let expression = RecipeExpr::Cache {
            name: name.clone(),
            catalog,
            statement: stmt,
            trx_cache_policy,
            cache_type: Some(CacheType::Deep),
            policy: None,
            query_id,
            topk_buffer_multiplier,
        };

        let exists = next.registry.contains_expression(&expression);
        if !exists {
            // We are creating the cache for the first time; incorporate it into our state.
            *self = next;
        }

        self.registry.add_query(expression)?;
        self.registry
            .insert_invalidating_tables(name.clone(), invalidating_tables.into_inner())?;

        if exists {
            return Ok(name);
        }

        // We don't add a leaf if we're reusing a query
        if let Some(mir_query) = mir_query {
            let leaf = self.mir_to_dataflow(name.clone(), mir_query, mig)?;
            self.leaf_addresses.insert(name.clone(), leaf);
        }

        Ok(name)
    }

    /// Add a new user-defined custom type (represented internally as a named alias for a
    /// [`DfType`]). Will return an error if a type already exists with the same name
    pub(crate) fn add_custom_type(&mut self, name: Relation, ty: DfType) {
        if let DfType::Enum {
            metadata: Some(PgEnumMetadata { oid, .. }),
            ..
        } = ty
        {
            self.custom_types_by_oid
                .insert((name.catalog.clone(), oid), name.clone());
        }
        self.custom_types.insert(name, ty);
    }

    /// Alter the definition of the given custom type according to the given `change`, and ensuring
    /// that the type with the given `oid` has the given `name`.
    ///
    /// Returns the updated type, and the old name of the type if it was renamed.
    pub(crate) fn alter_custom_type(
        &mut self,
        oid: u32,
        name: &Relation,
        change: AlterTypeChange,
    ) -> ReadySetResult<(&DfType, Option<Relation>)> {
        let old_name = if !self.custom_types.contains_key(name) {
            let key = (name.catalog.clone(), oid);
            let Some(old_name) = self.custom_types_by_oid.remove(&key) else {
                return Err(invalid_query_err!(
                    "Could not find custom type with oid {oid}"
                ));
            };
            self.custom_types_by_oid.insert(key, name.clone());
            let ty = self
                .custom_types
                .remove(&old_name)
                .expect("custom_types_by_oid must point at types in custom_types");
            self.custom_types.insert(name.clone(), ty);
            self.registry.rename_custom_type(&old_name, name);
            trace!(
                old_name = %old_name.display_unquoted(),
                new_name = %name.display_unquoted(),
                %oid,
                "Renaming custom type"
            );
            Some(old_name)
        } else {
            None
        };

        let ty = self
            .custom_types
            .get_mut(name)
            .expect("just ensured the key was present");

        match change {
            AlterTypeChange::SetVariants { new_variants, .. } => {
                let metadata = match ty {
                    DfType::Enum { variants, metadata } => {
                        if new_variants.len() > variants.len()
                            && new_variants[..variants.len()] != **variants
                        {
                            return Err(invalid_query_err!(
                                "Cannot drop variants or add new variants unless they're at the \
                                 end"
                            ));
                        }
                        if old_name.is_some() {
                            if let Some(metadata) = metadata {
                                metadata.name = name.name.clone();
                                if let Some(schema) = &name.schema {
                                    metadata.schema = schema.clone()
                                }
                            }
                        }
                        metadata.take()
                    }
                    _ => {
                        return Err(invalid_query_err!(
                            "Custom type {} is not an enum",
                            name.display_unquoted()
                        ))
                    }
                };

                *ty = DfType::from_enum_variants(new_variants, metadata);
            }
        }

        Ok((ty, old_name))
    }

    pub(crate) fn drop_custom_type(&mut self, name: &Relation) -> Option<DfType> {
        let ty = self.custom_types.remove(name)?;
        if let DfType::Enum {
            metadata: Some(PgEnumMetadata { oid, .. }),
            ..
        } = ty
        {
            self.custom_types_by_oid
                .remove(&(name.catalog.clone(), oid));
        }
        Some(ty)
    }

    pub(crate) fn get_custom_type(&self, name: &Relation) -> Option<&DfType> {
        self.custom_types.get(name)
    }

    /// Every table, view and non-replicated relation recorded in `schema`.
    fn relations_in_schema(&self, schema: &SqlIdentifier) -> HashSet<Relation> {
        self.registry
            .table_names()
            .chain(self.views.keys())
            .chain(
                self.non_replicated_relations()
                    .iter()
                    .map(|relation| &relation.name),
            )
            .filter(|name| name.schema.as_ref() == Some(schema))
            .cloned()
            .collect()
    }

    /// Return the caches, views, tables, non-replicated relations and custom types recorded in
    /// `catalog`, with dependents before the relations they depend on.
    fn relations_in_catalog(&self, catalog: &SqlIdentifier) -> Vec<Relation> {
        let non_replicated = self.non_replicated_relations().iter();
        let relations = self
            .views
            .keys()
            .chain(self.registry.table_names())
            .chain(non_replicated.map(|relation| &relation.name))
            .chain(self.custom_types.keys())
            .filter(|name| name.catalog.as_ref() == Some(catalog));
        self.registry
            .cache_names_in_catalog(catalog)
            .chain(relations)
            .cloned()
            .collect()
    }

    /// Return a set of all relations (tables or views) which are known to exist in the upstream
    /// database that we are replicating from, but are not being replicated to ReadySet
    pub(crate) fn non_replicated_relations(&self) -> &HashSet<NonReplicatedRelation> {
        &self.mir_converter.non_replicated_relations
    }

    /// Record that a relation (a table or view) with the given `name` exists in the upstream
    /// database, but is not being replicated
    pub(crate) fn add_non_replicated_relation(&mut self, name: NonReplicatedRelation) {
        self.mir_converter.non_replicated_relations.insert(name);
    }

    /// Remove the given `name` from the set of tables that are known to exist in the upstream
    /// database, but are not being replicated. Returns whether the table was in the set.
    pub(crate) fn remove_non_replicated_relation(&mut self, name: &NonReplicatedRelation) -> bool {
        self.mir_converter.non_replicated_relations.remove(name)
    }

    pub(super) fn set_base_column_type(
        &mut self,
        table: &Relation,
        column: &ast::Column,
        new_ty: DfType,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<()> {
        let not_found_err = || self.mir_converter.table_not_found_err(table);

        let addr = self.leaf_addresses.get(table).ok_or_else(not_found_err)?;
        let idx = self
            .get_base_schema(table)
            .ok_or_else(not_found_err)?
            .statement
            .fields
            .iter()
            .position(|f| f.column == *column)
            .ok_or_else(|| ReadySetError::NoSuchColumn(column.name.clone().into()))?;
        mig.set_column_type(*addr, idx, new_ty)?;

        Ok(())
    }

    /// Remove the expression with the given name or alias, from the recipe.
    /// Returns the node indices that were removed due to the removal of the expression.
    /// Returns `Ok(None)` if the expression was not found.
    ///
    /// # Errors
    /// This method will return an error whenever there's an inconsistence between the
    /// [`ExprRegistry`] and the [`SqlIncorporator`], i.e, an expression exists in one but not
    /// in the other.
    pub(super) fn remove_expression(
        &mut self,
        name_or_alias: &Relation,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<Option<HashSet<DfNodeIndex>>> {
        let expression = match self.registry.remove_expression(name_or_alias) {
            Some(expression) => expression,
            None => {
                // Compiled views always have a registry entry, so a view that only exists in
                // the views map is uncompiled and has no dataflow state to clean up.
                if self
                    .views
                    .get(name_or_alias)
                    .is_some_and(|view| !view.compiled)
                {
                    self.views.remove(name_or_alias);
                    return Ok(Some(Default::default()));
                }

                return Ok(None);
            }
        };
        let name = expression.name();
        let removal_result = match expression {
            RecipeExpr::Table { .. } => {
                // a base may have many dependent queries, including ones that also lost
                // nodes; the code handling `removed_leaves` therefore needs to take care
                // not to remove bases while they still have children, or to try removing
                // them twice.
                match self.remove_base(name, mig) {
                    Ok(ni) => ni,
                    Err(e) => {
                        error!(
                            err = %e,
                            name = %name.display_unquoted(),
                            "failed to remove base whose address could not be resolved",
                        );

                        return Err(e.context(format!(
                            "failed to remove base {} whose address could not be resolved",
                            name.display_unquoted()
                        )));
                    }
                }
            }
            _ => self.remove_query(name, mig)?,
        };
        Ok(Some(removal_result.dataflow_nodes_to_remove))
    }

    /// Drops the table, view, custom type or non-replicated relation `name` refers to, along
    /// with everything depending on it. `name` must already be schema-qualified. Without
    /// `if_exists`, a name nothing is recorded under is an error.
    fn drop_relation(
        &mut self,
        name: Relation,
        if_exists: bool,
        mut table_statuses: Option<&mut HashMap<Relation, TableStatus>>,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<()> {
        // A relation recorded as non-replicated can also still have a base,
        // so remove the record regardless of what the rest of the drop finds.
        let was_non_replicated =
            self.remove_non_replicated_relation(&NonReplicatedRelation::new(name.clone()));
        let removed = if self.registry.remove_custom_type(&name) {
            for expr in self
                .registry
                .expressions_referencing_custom_type(&name)
                .cloned()
                .collect::<Vec<_>>()
            {
                match &expr {
                    // Technically postgres doesn't allow removing custom types
                    // before removing tables and views referencing those custom types -
                    // but we might as well be more
                    // permissive here
                    RecipeExpr::Table { name, .. }
                    | RecipeExpr::View { name, .. }
                    | RecipeExpr::Cache { name, .. } => {
                        self.remove_expression(name, mig)?;
                    }
                }
                if let RecipeExpr::Table { name, .. } = expr {
                    if let Some(table_statuses) = table_statuses.as_mut() {
                        table_statuses.insert(name, TableStatus::Dropped);
                    }
                }
            }

            self.drop_custom_type(&name).is_some()
        } else {
            let removed = self.remove_expression(&name, mig)?.is_some();
            // An explicit drop is the one removal that forgets a view's
            // definition; every other removal path keeps it so the view can be
            // compiled again when next referenced.
            self.views.remove(&name);
            if let Some(table_statuses) = table_statuses.as_mut() {
                table_statuses.insert(name.clone(), TableStatus::Dropped);
            }
            removed
        };

        if !removed && !was_non_replicated && !if_exists {
            error!(
                name = %name.display_unquoted(),
                "attempted to drop relation, but relation does not exist"
            );
            internal!(
                "attempted to drop relation, but relation {} does not exist",
                name.display_unquoted()
            );
        }
        Ok(())
    }

    fn drop_and_recreate_table(
        &mut self,
        table: &Relation,
        body: CreateTableBody,
        pg_meta: Option<PostgresTableMetadata>,
        mig: &mut Migration,
    ) -> ReadySetResult<()> {
        let removed_node_indices = self.remove_expression(table, mig)?;
        if removed_node_indices.is_none() {
            error!(
                table = %table.display_unquoted(),
                "attempted to issue ALTER TABLE, but table does not exist"
            );
            return Err(ReadySetError::TableNotFound {
                name: table.name.clone().into(),
                schema: table.schema.clone().map(Into::into),
            });
        };
        self.add_table(table.clone(), body.clone(), pg_meta.clone(), mig)?;
        self.registry.add_query(RecipeExpr::Table {
            name: table.clone(),
            body,
            pg_meta,
        })?;
        Ok(())
    }

    pub(super) fn get_base_schema<'a>(&'a self, table: &Relation) -> Option<&'a BaseSchema> {
        self.base_schemas.get(table)
    }

    pub(super) fn get_view_schema<'a>(&'a self, name: &Relation) -> Option<&'a [SqlIdentifier]> {
        self.view_schemas.get(name).as_ref().map(|v| v.as_slice())
    }

    /// Retrieves the flow node associated with a given query's leaf view.
    pub(super) fn get_query_address(&self, name: &Relation) -> Option<NodeIndex> {
        match self.leaf_addresses.get(name) {
            None => self
                .mir_converter
                .get_flow_node_address(name)
                .map(|na| na.address()),
            Some(na) => Some(*na),
        }
    }

    pub(super) fn propagate_default_search_path(
        &self,
        name: &mut Relation,
        schema_search_path: &[SqlIdentifier],
    ) -> ReadySetResult<()> {
        if name.schema.is_none() {
            let Some(first_schema) = schema_search_path.first() else {
                return Err(invalid_query_err!("No schema search path provided"));
            };
            name.schema = Some(first_schema.clone());
        }
        Ok(())
    }

    /// Modify the base schema of a table. This needs to be aligned with [`Change::requires_resnapshot`]
    /// This will update the base_schemas and the registry.
    pub(super) fn modify_base_schema(
        &mut self,
        name: &mut Relation,
        schema_search_path: &[SqlIdentifier],
        change: &Change,
    ) -> ReadySetResult<()> {
        self.propagate_default_search_path(name, schema_search_path)?;
        if change.requires_resnapshot() {
            return Err(invalid_query_err!("Unsupported alter table type"));
        }
        let base_schema = self
            .base_schemas
            .get_mut(name)
            .ok_or_else(|| invalid_query_err!("Table not found"))?;

        if let Change::AlterTable(alter_table_statement) = change {
            alter_table_statement
                .definitions
                .iter()
                .try_for_each(|definition| {
                    definition.iter().try_for_each(|alter_table_body| {
                        match *alter_table_body {
                            // Extensive list of operations to adjust the base schema.
                            AlterTableDefinition::AddKey(ref key @ TableKey::Key { .. })
                            | AlterTableDefinition::AddKey(ref key @ TableKey::ForeignKey { .. })
                            | AlterTableDefinition::AddKey(
                                ref key @ TableKey::CheckConstraint { .. },
                            )
                            | AlterTableDefinition::AddKey(
                                ref key @ TableKey::FulltextKey { .. },
                            ) => {
                                let mut key = key.clone();
                                // propagate default search path to the new key. Otherwise we might get different table body on restarts.
                                key.get_columns_mut()
                                    .iter_mut()
                                    .filter(|col| col.table.is_none())
                                    .for_each(|col| col.table = Some(name.clone()));
                                base_schema
                                    .statement
                                    .add_key_with_name_mysql(key.clone(), name.clone());

                                if let Some(RecipeExpr::Table { ref body, .. }) =
                                    self.registry.get(name)
                                {
                                    let mut new_body = body.clone();
                                    new_body.add_key_with_name_mysql(key.clone(), name.clone());
                                    let _ = self.registry.update_query(
                                        name,
                                        RecipeExpr::Table {
                                            name: name.clone(),
                                            body: new_body,
                                            pg_meta: base_schema.pg_meta.clone(),
                                        },
                                    );
                                }
                                Ok(())
                            }
                            // These operations are no-ops
                            AlterTableDefinition::Algorithm { .. }
                            | AlterTableDefinition::Lock { .. } => Ok(()),
                            // These operations will change the underlying table, and should have been caught earlier
                            AlterTableDefinition::AddColumn { .. }
                            | AlterTableDefinition::AddKey(TableKey::PrimaryKey { .. })
                            | AlterTableDefinition::AddKey(TableKey::UniqueKey { .. })
                            | AlterTableDefinition::AlterColumn { .. }
                            | AlterTableDefinition::DropColumn { .. }
                            | AlterTableDefinition::ChangeColumn { .. }
                            | AlterTableDefinition::RenameColumn { .. }
                            | AlterTableDefinition::RenameTable { .. }
                            | AlterTableDefinition::DropConstraint { .. }
                            | AlterTableDefinition::ReplicaIdentity(_)
                            | AlterTableDefinition::DropForeignKey { .. } => {
                                Err(invalid_query_err!("Unsupported ALTER TABLE type"))
                            }
                        }
                    })
                })?;
        }

        Ok(())
    }

    fn add_base_via_mir(
        &mut self,
        name: Relation,
        statement: CreateTableBody,
        pg_meta: Option<PostgresTableMetadata>,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<(Relation, NodeIndex)> {
        let replica_identity_key = pg_meta
            .as_ref()
            .and_then(|m| m.replica_identity_key.as_deref());

        // first, compute the MIR representation of the SQL query
        let mir =
            self.mir_converter
                .named_base_to_mir(name.clone(), &statement, replica_identity_key)?;

        trace!(base_node_mir = ?mir);

        // no optimization, because standalone base nodes can't be optimized
        let dataflow_node =
            mir_node_to_flow_parts(mir.graph, mir.mir_node, &self.custom_types, mig)?
                .ok_or_else(|| internal_err!("Base MIR nodes must have a Dataflow node assigned"))?
                .address();

        self.base_schemas
            .insert(name.clone(), BaseSchema { statement, pg_meta });

        let fields = mir.fields;
        self.register_query(name.clone(), fields);

        Ok((name, dataflow_node))
    }

    fn add_compound_query(
        &mut self,
        query_name: Relation,
        query: &mut CompoundSelectStatement,
        search_path: &[SqlIdentifier],
        mut invalidating_tables: Option<&mut Vec<Relation>>,
        leaf_behavior: LeafBehavior,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<MirNodeIndex> {
        let mut subqueries = Vec::with_capacity(query.selects.len());
        let mut final_op = None;
        for (op, stmt) in &mut query.selects {
            let mut tables = invalidating_tables.is_some().then(Vec::new);
            subqueries.push(self.select_query_to_mir(
                query_name.clone(),
                query_name.catalog.as_ref(),
                stmt,
                search_path,
                tables.as_mut(),
                LeafBehavior::Anonymous,
                /* topk_buffer_multiplier */ None,
                mig,
            )?);
            if let Some(ts) = tables {
                if let Some(its) = invalidating_tables.as_mut() {
                    its.extend(ts);
                }
            }

            if let Some(op) = op {
                match final_op.as_mut() {
                    Some(final_op) => {
                        if *final_op != *op {
                            unsupported!(
                                "non-uniform set operators in compound select: {final_op} != {op}"
                            );
                        }
                    }
                    None => {
                        final_op = Some(op.clone());
                    }
                }
            }
        }

        let final_op = if let Some(op) = final_op {
            op
        } else {
            unsupported!("compound select without operator");
        };

        self.mir_converter.compound_query_to_mir(
            &query_name,
            subqueries,
            final_op,
            &query.order,
            &query.limit_clause,
            leaf_behavior,
        )
    }

    /// Add a new SelectStatement to the given migration, returning the index of the leaf MIR node
    /// that was added
    ///
    /// The statement's relations resolve in `catalog`.
    #[allow(clippy::too_many_arguments)]
    fn select_query_to_mir(
        &mut self,
        query_name: Relation,
        catalog: Option<&SqlIdentifier>,
        stmt: &mut SelectStatement,
        search_path: &[SqlIdentifier],
        mut invalidating_tables: Option<&mut Vec<Relation>>,
        leaf_behavior: LeafBehavior,
        topk_buffer_multiplier: Option<usize>,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<MirNodeIndex> {
        let on_err = |e| ReadySetError::SelectQueryCreationFailed {
            qname: query_name.display_unquoted().to_string(),
            source: Box::new(e),
        };

        // Keep attempting to compile the query to MIR, but every time we run into a TableNotFound
        // error for a view we've yet to migrate, migrate that view then retry
        //
        // TODO(aspen): This is a janky and inefficient way of making this happen. Someday, when
        // SqlIncorporator and SqlToMirConverter are merged into one, this ought to not be
        // necesssary - instead, we can just migrate the view as part of the `get_relation` method
        let tables = RefCell::new(vec![]);
        loop {
            let compile_res = self.select_query_to_mir_inner(
                &query_name,
                catalog,
                stmt,
                search_path,
                invalidating_tables.is_some().then_some(&tables),
                leaf_behavior,
                topk_buffer_multiplier,
                mig,
            );
            match compile_res {
                Ok(mir_leaf) => {
                    if let Some(its) = invalidating_tables.as_mut() {
                        its.extend(tables.into_inner());
                    }
                    return Ok(mir_leaf);
                }
                Err(e) => {
                    if let Some(view) = e
                        .table_not_found_cause()
                        .map(|(name, schema)| {
                            Relation::new(schema.map(Into::into), name.into())
                                .with_catalog(catalog.cloned())
                        })
                        .and_then(|rel| self.views.get(&rel))
                        .filter(|view| !view.compiled)
                        .cloned()
                    {
                        trace!(
                            name = %view.name.display_unquoted(),
                            "Query referenced uncompiled view; compiling"
                        );
                        if let Err(e) = self.compile_view(view, mig) {
                            trace!(%e, "Compiling view failed");
                            return Err(on_err(e));
                        }
                    } else {
                        return Err(on_err(e));
                    }
                }
            }
        }
    }

    /// Compile a select statement to MIR within the context of the given migration, but *not*
    /// handling errors caused by referencing uncompiled views.
    ///
    /// Do not call this method directly - call `select_query_to_mir` instead.
    #[allow(clippy::too_many_arguments)]
    fn select_query_to_mir_inner(
        &mut self,
        query_name: &Relation,
        catalog: Option<&SqlIdentifier>,
        stmt: &mut SelectStatement,
        search_path: &[SqlIdentifier],
        invalidating_tables: Option<&RefCell<Vec<Relation>>>,
        leaf_behavior: LeafBehavior,
        topk_buffer_multiplier: Option<usize>,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<MirNodeIndex> {
        trace!(stmt = %stmt.display(mig.dialect.into()), "Adding select query");
        let table_alias_rewrites = RefCell::new(Vec::new());
        *stmt = self.rewrite(
            stmt.clone(),
            catalog,
            Some(&query_name.name),
            search_path,
            mig.dialect,
            invalidating_tables,
            Some(&table_alias_rewrites),
        )?;

        self.num_queries += 1;

        // Create named views in cases where the alias must be replaced with a view rather than
        // the table itself in order to prevent ambiguity. (This may occur when a single table
        // is referenced using more than one alias).
        let mut anon_queries = HashMap::new();
        for r in table_alias_rewrites.into_inner() {
            match r {
                TableAliasRewrite::View {
                    to_view, for_table, ..
                } => {
                    let mut query = SelectStatement {
                        tables: vec![TableExpr::from(for_table)],
                        fields: vec![FieldDefinitionExpr::All],
                        ..Default::default()
                    };
                    let subquery_leaf = self.select_query_to_mir(
                        query_name.clone(),
                        catalog,
                        &mut query,
                        &[], /* Don't need a schema search path since we're only resolving
                              * one (already qualified) table */
                        None,
                        LeafBehavior::Anonymous,
                        /* topk_buffer_multiplier */ None,
                        mig,
                    )?;
                    anon_queries.insert(to_view, subquery_leaf);
                }
                TableAliasRewrite::Table { .. } => {}
            }
        }

        trace!(rewritten_query = %stmt.display(mig.dialect.into()));
        trace!("SelectStatement: {:?}", &stmt);

        let query_graph = to_query_graph(stmt.clone(), mig.dialect)?;
        trace!("QueryGraph: {:?}", &query_graph);

        self.mir_converter.named_query_to_mir(
            query_name,
            &query_graph,
            &anon_queries,
            leaf_behavior,
            topk_buffer_multiplier,
        )
    }

    /// Compile the given view all the way to dataflow, marking it as compiled on success
    fn compile_view(
        &mut self,
        view: RegisteredView,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<()> {
        let RegisteredView {
            name,
            mut definition,
            schema_search_path,
            ..
        } = view;

        let mir_leaf = match &mut definition {
            SelectSpecification::Compound(stmt) => self.add_compound_query(
                name.clone(),
                stmt,
                &schema_search_path,
                None,
                LeafBehavior::NamedWithoutLeaf,
                mig,
            )?,
            SelectSpecification::Simple(stmt) => self.select_query_to_mir(
                name.clone(),
                name.catalog.as_ref(),
                stmt,
                &schema_search_path,
                None,
                LeafBehavior::NamedWithoutLeaf,
                /* topk_buffer_multiplier */ None,
                mig,
            )?,
        };

        if self.registry.add_query(RecipeExpr::View {
            name: name.clone(),
            definition,
        })? {
            self.mir_to_dataflow(name.clone(), mir_leaf, mig)?;
        }
        // else: the expression is already present, and we successfully added a new alias for it.

        if let Some(view) = self.views.get_mut(&name) {
            view.compiled = true;
        }

        Ok(())
    }

    fn mir_to_dataflow(
        &mut self,
        query_name: Relation,
        mir_leaf: MirNodeIndex,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<NodeIndex> {
        let on_err = |e| ReadySetError::SelectQueryCreationFailed {
            qname: query_name.display_unquoted().to_string(),
            source: Box::new(e),
        };
        let dialect = self.mir_converter.dialect.into();
        let mir_query = self
            .mir_converter
            .make_mir_query(query_name.clone(), mir_leaf);

        trace!(pre_opt_mir = %mir_query.to_graphviz());
        let mut opt_mir = mir_query.rewrite(dialect).map_err(on_err)?;
        trace!(post_opt_mir = %opt_mir.to_graphviz());

        let df_leaf =
            mir_query_to_flow_parts(&mut opt_mir, &self.custom_types, mig).map_err(on_err)?;
        let fields = opt_mir.fields();

        self.register_query(query_name, fields);

        Ok(df_leaf.address())
    }

    pub(super) fn remove_query(
        &mut self,
        query_name: &Relation,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<MirRemovalResult> {
        trace!(query_name = %query_name.display_unquoted(), "removing query");
        if self
            .views
            .get(query_name)
            .is_some_and(|view| !view.compiled)
        {
            self.views.remove(query_name);
            trace!(query_name = %query_name.display_unquoted(), "Removed uncompiled view");
            return Ok(Default::default());
        }
        let mut mir_removal_result = self.mir_converter.remove_query(query_name)?;
        self.process_removal(&mut mir_removal_result, mig);
        self.view_schemas.remove(query_name);
        Ok(mir_removal_result)
    }

    pub(super) fn remove_base(
        &mut self,
        table_name: &Relation,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<MirRemovalResult> {
        trace!(table_name = %table_name.display_unquoted(), "removing base table");
        let mut mir_removal_result = self.mir_converter.remove_base(table_name)?;
        self.process_removal(&mut mir_removal_result, mig);

        // Keep schema state in sync with MIR/dataflow removal; otherwise schema catalog updates
        // will continue to advertise dropped bases as queryable.
        self.base_schemas.remove(table_name);
        Ok(mir_removal_result)
    }

    pub(super) fn remove_dependent_queries(
        &mut self,
        table_name: &Relation,
        mig: &mut Migration<'_>,
    ) -> ReadySetResult<MirRemovalResult> {
        trace!(table_name = %table_name.display_unquoted(), "removing base table dependencies");
        let mut mir_removal_result = self.mir_converter.remove_dependent_queries(table_name)?;
        self.process_removal(&mut mir_removal_result, mig);
        Ok(mir_removal_result)
    }

    fn process_removal(&mut self, removal_result: &mut MirRemovalResult, mig: &mut Migration<'_>) {
        for query in removal_result.relations_removed.iter() {
            self.leaf_addresses.remove(query);
            self.registry.remove_expression(query);
            self.view_schemas.remove(query);
            // A view removed here (e.g. as a dependent of a dropped relation) still exists
            // upstream: keep its definition so it stays in the persisted schema catalog and
            // compiles again on its next reference.
            if let Some(view) = self.views.get_mut(query) {
                view.compiled = false;
            }
        }
        // Sadly, we don't use `DfNodeIndex` for migrations/df state, so we need to map them
        // to `NodeIndex`.
        // TODO(fran): Replace all occurrences of Dataflow node indices for `DfNodeIndex`.
        mig.changes.drop_nodes(
            &removal_result
                .dataflow_nodes_to_remove
                .iter()
                .map(|df_node_idx| df_node_idx.address())
                .collect(),
        );

        // Look for and remove ingress, egress and reader nodes, which are not present in MIR.
        let next_for = |ni: DfNodeIndex| {
            mig.dataflow_state
                .ingredients
                .neighbors_directed(ni.address(), petgraph::EdgeDirection::Outgoing)
                .filter(|ni| !mig.dataflow_state.ingredients[*ni].is_dropped())
                .map(|ni| DfNodeIndex::new(ni))
        };
        let mut removed = Vec::new();
        for node in removal_result.dataflow_nodes_to_remove.iter() {
            let mut stack = next_for(*node).collect::<Vec<_>>();
            while let Some(node) = stack.pop() {
                removed.push(node);
                mig.changes.drop_node(node.address());
                stack.extend(next_for(node));
            }
        }

        // When a query owns no DF nodes (e.g. all intermediate MIR nodes were
        // optimized away, leaving only AliasTable/Leaf which produce no DF
        // nodes), the traversal above has no starting points and misses the
        // reader.  Find orphaned readers by scanning external nodes for readers
        // whose name matches a removed relation.
        if removal_result.dataflow_nodes_to_remove.is_empty() {
            for ni in mig
                .dataflow_state
                .ingredients
                .externals(petgraph::EdgeDirection::Outgoing)
            {
                if mig.dataflow_state.ingredients[ni].is_dropped() {
                    continue;
                }
                if !mig.dataflow_state.ingredients[ni].is_reader() {
                    continue;
                }
                let name = mig.dataflow_state.ingredients[ni].name();
                if removal_result.relations_removed.contains(name) {
                    let df = DfNodeIndex::new(ni);
                    removed.push(df);
                    mig.changes.drop_node(ni);
                }
            }
        }

        removal_result.dataflow_nodes_to_remove.extend(removed);
    }

    fn register_query(&mut self, query_name: Relation, fields: Vec<SqlIdentifier>) {
        debug!(query_name = %query_name.display_unquoted(), "registering query");
        self.view_schemas.insert(query_name, fields);
    }

    /// Extracts the current schema state as a serializable `SchemaCatalog`.
    ///
    /// XXX(mvzink): We might wish to deduplicate with [`SqlIncorporatorRewriteContext`], but at the
    /// moment that doesn't seem worth the lift. That context implementation uses borrows and
    /// minimizes cloning (but there's still some), whereas the [`SchemaCatalog`] is aimed at easy
    /// serialization/synchronization with the adapter and doesn't need (and likely can't safely
    /// duplicate) the complete picture that `SqlIncorporator` has.
    pub(crate) fn schema_catalog(&self, generation: SchemaGeneration) -> SchemaCatalog {
        let base_schemas = self
            .base_schemas
            .iter()
            .map(|(relation, base_schema)| (relation.clone(), base_schema.statement.clone()))
            .collect();

        let uncompiled_views = self
            .views
            .iter()
            .filter(|(_, view)| !view.compiled)
            .map(|(relation, view)| (relation.clone(), view.schema.clone()))
            .collect();

        // Custom types without a schema are filtered out here because the SchemaCatalog indexes
        // custom types by catalog and schema. Schema-less types shouldn't occur in practice (they
        // always come from DDL which sets the schema), but we silently skip them.
        let custom_types = self
            .custom_types
            .keys()
            .filter_map(|t| Some(((t.catalog.clone(), t.schema.clone()?), &t.name)))
            .fold(HashMap::<_, HashSet<_>>::new(), |mut acc, (key, name)| {
                acc.entry(key).or_default().insert(name.clone());
                acc
            });

        SchemaCatalog {
            base_schemas,
            uncompiled_views,
            custom_types,
            view_schemas: self.view_schemas.clone(),
            non_replicated_relations: self.non_replicated_relations().clone(),
            generation,
        }
    }

    /// Emits the persistent custom-type list.
    pub(crate) fn to_persisted_custom_types(&self) -> Vec<PersistedCustomType> {
        self.custom_types
            .iter()
            .map(|(name, ty)| PersistedCustomType {
                name: name.clone(),
                ty: ty.clone(),
            })
            .collect()
    }

    /// Emits the persisted non-replicated relation markers.
    pub(crate) fn to_persisted_non_replicated_relations(&self) -> Vec<NonReplicatedRelation> {
        self.non_replicated_relations().iter().cloned().collect()
    }

    /// Emits the persistent schema catalog of tables and views as canonical DDL text.
    pub(crate) fn to_schema_catalog_entries(&self) -> Vec<SchemaCatalogEntry> {
        let sql_dialect: readyset_sql::Dialect = self.dialect.into();
        let mut entries = Vec::with_capacity(self.base_schemas.len() + self.views.len());

        for (relation, base) in &self.base_schemas {
            let stmt = CreateTableStatement {
                if_not_exists: false,
                table: relation.clone(),
                body: Ok(base.statement.clone()),
                like: None,
                options: Ok(Vec::new()),
            };
            entries.push(SchemaCatalogEntry {
                unparsed_stmt: stmt.display(sql_dialect).to_string(),
                schema_search_path: Vec::new(),
                dialect: self.dialect,
                catalog: relation.catalog.clone(),
            });
        }

        for view in self.views.values() {
            let stmt = CreateViewStatement {
                name: view.name.clone(),
                or_replace: false,
                fields: Vec::new(),
                definition: Ok(Box::new(view.definition.clone())),
            };
            entries.push(SchemaCatalogEntry {
                unparsed_stmt: stmt.display(sql_dialect).to_string(),
                schema_search_path: view.schema_search_path.clone(),
                dialect: self.dialect,
                catalog: view.name.catalog.clone(),
            });
        }

        entries
    }
}

struct SqlIncorporatorRewriteContext<'a> {
    this: &'a SqlIncorporator,
    base_schemas: HashMap<&'a Relation, &'a CreateTableBody>,
    uncompiled_views: Vec<&'a Relation>,
    custom_types: HashMap<&'a SqlIdentifier, HashSet<&'a SqlIdentifier>>,
    search_path: &'a [SqlIdentifier],
    catalog: Option<&'a SqlIdentifier>,
    dialect: Dialect,
    invalidating_tables: Option<&'a RefCell<Vec<Relation>>>,
    table_alias_rewrites: Option<&'a RefCell<Vec<TableAliasRewrite>>>,
    query_name: Option<&'a str>,
}

impl BaseSchemasContext for SqlIncorporatorRewriteContext<'_> {
    fn base_schemas(&self) -> Box<dyn Iterator<Item = (&Relation, &CreateTableBody)> + '_> {
        Box::new(
            self.base_schemas
                .iter()
                .map(|(relation, body)| (*relation, *body)),
        )
    }

    fn base_schema(&self, relation: &Relation) -> Option<&CreateTableBody> {
        self.base_schemas.get(relation).copied()
    }
}

impl RewriteContext for SqlIncorporatorRewriteContext<'_> {
    fn view_schemas(&self) -> &HashMap<Relation, Vec<SqlIdentifier>> {
        &self.this.view_schemas
    }

    fn uncompiled_views(&self) -> &[&Relation] {
        &self.uncompiled_views
    }

    fn non_replicated_relations(&self) -> &HashSet<NonReplicatedRelation> {
        &self.this.mir_converter.non_replicated_relations
    }

    fn table_alias_rewrites(&self) -> Option<RefMut<'_, Vec<TableAliasRewrite>>> {
        self.table_alias_rewrites.map(|cell| cell.borrow_mut())
    }

    fn query_name(&self) -> Option<&str> {
        self.query_name
    }
}

impl AdapterRewriteContext for SqlIncorporatorRewriteContext<'_> {}

impl ResolveSchemasContext for SqlIncorporatorRewriteContext<'_> {
    fn add_invalidating_table(&self, table: Relation) {
        if let Some(cell) = self.invalidating_tables {
            cell.borrow_mut().push(table)
        }
    }

    fn can_query_table(&self, schema: &SqlIdentifier, table: &SqlIdentifier) -> Option<CanQuery> {
        let relation =
            Relation::new(Some(schema.clone()), table.clone()).with_catalog(self.catalog.cloned());

        if self.view_schemas().contains_key(&relation)
            || self.base_schema(&relation).is_some()
            || self.uncompiled_views().contains(&&relation)
        {
            Some(CanQuery::Yes)
        } else if self
            .non_replicated_relations()
            .contains(&NonReplicatedRelation::new(relation))
        {
            Some(CanQuery::No)
        } else {
            None
        }
    }

    fn search_path(&self) -> &[SqlIdentifier] {
        self.search_path
    }

    fn schema_contains_custom_type(
        &self,
        schema: &SqlIdentifier,
        custom_type: &SqlIdentifier,
    ) -> bool {
        self.custom_types
            .get(schema)
            .is_some_and(|tys| tys.contains(custom_type))
    }

    fn catalog(&self) -> Option<&SqlIdentifier> {
        self.catalog
    }
}

impl StarExpansionContext for SqlIncorporatorRewriteContext<'_> {
    fn schema_for_relation(
        &self,
        relation: &Relation,
    ) -> Option<impl IntoIterator<Item = SqlIdentifier>> {
        self.this
            .view_schemas
            .get(relation)
            .cloned()
            .map(|cols| {
                // Filter out invisible columns for base tables during SELECT * expansion.
                // Views cannot have invisible columns, so only base tables need filtering.
                if let Some(body) = self.base_schemas.get(relation) {
                    cols.into_iter()
                        .zip(body.fields.iter())
                        .filter(|(_, spec)| !spec.invisible)
                        .map(|(name, _)| name)
                        .collect::<Vec<_>>()
                } else {
                    cols
                }
            })
            .or_else(|| {
                self.this
                    .views
                    .get(relation)
                    .map(|view| view.schema.clone())
            })
    }

    fn is_relation_non_replicated(&self, relation: &Relation) -> bool {
        self.this
            .non_replicated_relations()
            .contains(&NonReplicatedRelation::new(relation.clone()))
    }
}

impl ImpliedTablesContext for SqlIncorporatorRewriteContext<'_> {
    fn all_schemas(&self) -> impl IntoIterator<Item = (Relation, Vec<SqlIdentifier>)> {
        // Mirror `schema_catalog::RewriteContext::all_schemas`: include both
        // compiled and uncompiled views so column resolution sees the full
        // schema universe.  `view_schemas` wins when a relation appears in
        // both buckets.
        let mut combined = self.this.view_schemas.clone();
        for (rel, view) in &self.this.views {
            combined
                .entry(rel.clone())
                .or_insert_with(|| view.schema.clone());
        }
        combined
    }
}

impl RewriteDialectContext for SqlIncorporatorRewriteContext<'_> {
    fn dialect(&self) -> Dialect {
        self.dialect
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enum_type(oid: u32, variants: &[&str]) -> DfType {
        let metadata = PgEnumMetadata {
            name: "e".into(),
            schema: "public".into(),
            oid,
            array_oid: oid + 1,
        };
        DfType::from_enum_variants(variants.iter().map(|v| v.to_string()), Some(metadata))
    }

    fn enum_variants(ty: &DfType) -> Vec<String> {
        match ty {
            DfType::Enum { variants, .. } => variants.iter().cloned().collect(),
            _ => panic!("not an enum: {ty:?}"),
        }
    }

    #[test]
    fn custom_types_by_oid_per_catalog() {
        let mut inc = SqlIncorporator::new(Dialect::DEFAULT_POSTGRESQL);
        let e = Relation::new(Some("public".into()), "e".into());
        let e2 = Relation::new(Some("public".into()), "e2".into());
        let mut db2_e = e.clone();
        db2_e.catalog = Some("db2".into());
        let mut db2_e2 = e2.clone();
        db2_e2.catalog = Some("db2".into());

        inc.add_custom_type(e.clone(), enum_type(100, &["a"]));
        inc.add_custom_type(db2_e.clone(), enum_type(100, &["x"]));

        let change = AlterTypeChange::SetVariants {
            new_variants: vec!["a".into(), "b".into()],
            original_variants: None,
        };
        let (_, old_name) = inc.alter_custom_type(100, &e2, change).unwrap();
        assert_eq!(old_name, Some(e.clone()));

        assert!(inc.get_custom_type(&e).is_none());
        assert_eq!(enum_variants(inc.get_custom_type(&e2).unwrap()), ["a", "b"]);
        assert_eq!(enum_variants(inc.get_custom_type(&db2_e).unwrap()), ["x"]);
        assert!(inc.get_custom_type(&db2_e2).is_none());
    }

    #[test]
    fn drop_custom_type_forgets_oid() {
        let mut inc = SqlIncorporator::new(Dialect::DEFAULT_POSTGRESQL);
        let e = Relation::new(Some("public".into()), "e".into());
        let e2 = Relation::new(Some("public".into()), "e2".into());

        inc.add_custom_type(e.clone(), enum_type(100, &["a"]));
        assert!(inc.drop_custom_type(&e).is_some());

        let change = AlterTypeChange::SetVariants {
            new_variants: vec!["a".into()],
            original_variants: None,
        };
        let err = inc.alter_custom_type(100, &e2, change).unwrap_err();
        assert!(err
            .to_string()
            .contains("Could not find custom type with oid 100"));
    }
}
