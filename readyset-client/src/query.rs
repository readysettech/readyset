//! Query
//!
//! ReadySet attempts to parse queries it is provided, which may succeed or fail.
//! ReadySet tracks state about each query related to whether it is supported or not, whether it is
//! in the process of being migrated, or whether the migration succeeded or failed
//! This module contains the types that handle that tracking.

use std::fmt::{self, Display, Write as _};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::ser::{SerializeSeq, SerializeTuple};
use serde::{Deserialize, Serialize, Serializer};
use vec1::Vec1;

use readyset_data::DfValue;
use readyset_errors::ReadySetError;
use readyset_sql::ast::{
    CacheType, Relation, SelectStatement, ShallowCacheQuery, SqlIdentifier, TrxCachePolicy,
};
use readyset_sql::DialectDisplay;
use readyset_sql_passes::anonymize::{Anonymize, Anonymizer};
use readyset_sql_passes::shallow::anonymize_shallow_query;
use readyset_util::fmt::fmt_with;
use readyset_util::hash::hash;

use schema_catalog::SchemaGeneration;

use crate::{PlaceholderIdx, ShallowViewRequest, ViewCreateRequest};

/// Uniquely identifies a SELECT statement that is in a particular form. In other words,
/// `s1_query_id == s2_query_id` **only if** `s1 == s2`. This means that the unparsed,
/// pre-adapter-rewrite version of a SELECT statement will not have the same `QueryId` as the
/// parsed, rewritten version of the same SELECT statement.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct QueryId(u64);

impl QueryId {
    /// Return the id of `stmt`, which equals that of a [`ViewCreateRequest`] with the same
    /// statement, search path and catalog.
    pub fn from_select(
        stmt: &SelectStatement,
        schema_search_path: &[SqlIdentifier],
        catalog: Option<&SqlIdentifier>,
    ) -> Self {
        match catalog {
            Some(catalog) => QueryId(hash(&(stmt, schema_search_path, catalog))),
            None => QueryId(hash(&(stmt, schema_search_path))),
        }
    }

    pub fn from_unparsed_select<T>(unparsed_select: T) -> Self
    where
        T: AsRef<str>,
    {
        QueryId(hash(&unparsed_select.as_ref()))
    }

    pub fn from_shallow_query(
        query: &ShallowCacheQuery,
        schema_search_path: &[SqlIdentifier],
        database: Option<&SqlIdentifier>,
    ) -> Self {
        struct HashWriter<'a>(&'a mut DefaultHasher);

        impl fmt::Write for HashWriter<'_> {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                self.0.write(s.as_bytes());
                Ok(())
            }
        }

        // Same id as `hash(&(query, schema_search_path))`, or `hash(&(query, schema_search_path,
        // database))` with a database, which hashes the rendered query as a `str`: its bytes, then
        // 0xff.
        let mut hasher = DefaultHasher::new();
        write!(HashWriter(&mut hasher), "{query}").expect("rendering a query never fails");
        hasher.write_u8(0xff);
        schema_search_path.hash(&mut hasher);
        if let Some(database) = database {
            database.hash(&mut hasher);
        }
        QueryId(hasher.finish())
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn random() -> Self {
        QueryId(rand::random())
    }
}

impl From<&ViewCreateRequest> for QueryId {
    fn from(value: &ViewCreateRequest) -> Self {
        QueryId(hash(value))
    }
}

impl From<&ShallowViewRequest> for QueryId {
    fn from(value: &ShallowViewRequest) -> Self {
        value.query_id()
    }
}

impl From<&Query> for QueryId {
    fn from(value: &Query) -> Self {
        match value {
            Query::ShallowParsed(request) => request.query_id(),
            _ => QueryId(hash(value)),
        }
    }
}

impl FromStr for QueryId {
    type Err = ReadySetError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mk_err = || ReadySetError::InvalidQueryId(s.into());

        Ok(QueryId(
            u64::from_str_radix(s.strip_prefix("q_").ok_or_else(mk_err)?, 16)
                .map_err(|_| mk_err())?,
        ))
    }
}

impl Display for QueryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "q_{:x}", self.0)
    }
}

impl From<QueryId> for Relation {
    fn from(value: QueryId) -> Self {
        value.to_string().into()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Eq)]
/// A Query that was made against readyset, which could have either been parsed successfully or
/// failed to parse.
pub enum Query {
    /// A Query that was successfully parsed by ReadySet
    Parsed(Arc<ViewCreateRequest>),
    /// A Query that was successfully parsed for shallow caching (using sqlparser AST)
    ShallowParsed(Arc<ShallowViewRequest>),
    /// A Query that ReadySet failed to parse, but Upstream was able to parse.
    /// The first element is the unparsed query, the second is the error message
    ParseFailed(Arc<String>, String),
}

impl From<Arc<ViewCreateRequest>> for Query {
    fn from(vcr: Arc<ViewCreateRequest>) -> Self {
        Self::Parsed(vcr)
    }
}

impl From<ViewCreateRequest> for Query {
    fn from(stmt: ViewCreateRequest) -> Self {
        Self::Parsed(Arc::new(stmt))
    }
}

impl From<Arc<ShallowViewRequest>> for Query {
    fn from(svr: Arc<ShallowViewRequest>) -> Self {
        Self::ShallowParsed(svr)
    }
}

impl From<ShallowViewRequest> for Query {
    fn from(svr: ShallowViewRequest) -> Self {
        Self::ShallowParsed(Arc::new(svr))
    }
}

impl From<String> for Query {
    fn from(s: String) -> Self {
        Self::ParseFailed(Arc::new(s), "".to_string())
    }
}

impl PartialEq for Query {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Parsed(l0), Self::Parsed(r0)) => l0 == r0,
            (Self::ShallowParsed(l0), Self::ShallowParsed(r0)) => l0 == r0,
            (Self::ParseFailed(l0, _), Self::ParseFailed(r0, _)) => l0 == r0,
            _ => false,
        }
    }
}

impl Hash for Query {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Query::Parsed(stmt) => stmt.hash(state),
            Query::ShallowParsed(stmt) => stmt.hash(state),
            Query::ParseFailed(str, _) => str.hash(state),
        }
    }
}
impl DialectDisplay for Query {
    /// Displays the query using appropriate formatting for the given dialect.
    fn display(&self, dialect: readyset_sql::Dialect) -> impl Display + '_ {
        fmt_with(move |f| match self {
            Query::Parsed(q) => write!(f, "{}", q.statement.display(dialect)),
            Query::ShallowParsed(q) => write!(f, "{}", q.query.display(dialect)),
            Query::ParseFailed(s, _) => write!(f, "{s}"),
        })
    }
}

impl Query {
    /// Clones the inner query into a String and anonymizes the literals in it if it is a parsed
    /// SelectStatement. If the query failed to parse, the query is fully anonymized
    pub fn to_anonymized_string(&self, anonymizer: &mut Anonymizer) -> String {
        match self {
            Query::Parsed(q) => {
                let mut statement = q.statement.clone();
                statement.anonymize(anonymizer);
                // NOTE: Without `return`, there is a compile error that `statement` does not live
                // long enough.
                // FIXME: Use correct dialect.
                return statement.display(readyset_sql::Dialect::MySQL).to_string();
            }
            Query::ShallowParsed(q) => {
                let mut query = q.query.clone();
                anonymize_shallow_query(&mut query, anonymizer);
                format!("{query}")
            }
            Query::ParseFailed(..) => "<redacted: parsing failed>".to_string(),
        }
    }

    /// If this query was successfully parsed, returns the inner [`Arc<ViewCreateRequest>`],
    /// otherwise returns [`None`]
    pub fn into_parsed(self) -> Option<Arc<ViewCreateRequest>> {
        match self {
            Query::Parsed(vcr) => Some(vcr),
            Query::ShallowParsed(_) | Query::ParseFailed(..) => None,
        }
    }

    /// If this query was successfully parsed for shallow caching, returns the inner [`Arc<ShallowViewRequest>`],
    /// otherwise returns [`None`]
    pub fn into_shallow_parsed(self) -> Option<Arc<ShallowViewRequest>> {
        match self {
            Query::ShallowParsed(vcr) => Some(vcr),
            Query::Parsed(_) | Query::ParseFailed(..) => None,
        }
    }
}

/// A query proxied through Readyset (not cached).
#[derive(Debug, Clone)]
pub struct ProxiedQuery {
    /// The query id
    pub id: QueryId,
    /// The query
    pub query: Query,
    /// The query status
    pub status: QueryStatus,
}

impl Serialize for ProxiedQuery {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut ser = serializer.serialize_tuple(2)?;
        let mut anonymizer = Anonymizer::new();
        ser.serialize_element(&self.id)?;
        ser.serialize_element(self.query.to_anonymized_string(&mut anonymizer).as_str())?;
        // We intentionally do not serialize the QueryStatus
        ser.end()
    }
}

/// The status of the query, which we use to determine if the query should be cached or not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryStatus {
    /// The migration state of the query
    pub migration_state: MigrationState,
    /// The execution info of the query, if any
    pub execution_info: Option<ExecutionInfo>,
    /// Controls whether the cached query is served when the connection is inside a
    /// transaction. See [`TrxCachePolicy`].
    pub trx_cache_policy: TrxCachePolicy,
    /// Schema generation active when this query was last rewritten by the adapter.
    /// `None` for shallow queries (which are schema-insensitive) or queries that entered
    /// the cache before this field was added.
    pub schema_generation: Option<SchemaGeneration>,
}

impl QueryStatus {
    /// Constructs a QueryStatus with the default migration state for the query, no
    /// migration state, and the default transaction cache policy ([`TrxCachePolicy::Never`]).
    pub fn default_for_query(query: &Query) -> Self {
        Self {
            migration_state: MigrationState::default_for_query(query),
            execution_info: None,
            trx_cache_policy: TrxCachePolicy::default(),
            schema_generation: None,
        }
    }

    /// Constructs a QueryStatus with the provided migration_state
    pub fn with_migration_state(migration_state: MigrationState) -> Self {
        Self {
            migration_state,
            execution_info: None,
            trx_cache_policy: TrxCachePolicy::default(),
            schema_generation: None,
        }
    }

    /// Returns true if the query is inlined.
    #[must_use]
    pub fn is_inlined(&self) -> bool {
        self.migration_state.is_inlined()
    }

    /// Returns true if we don't yet know if this query is supported.
    #[must_use]
    pub fn is_pending(&self) -> bool {
        self.migration_state.is_pending()
    }

    /// Returns true if the query is supported.
    #[must_use]
    pub fn is_supported(&self) -> bool {
        self.migration_state.is_supported()
    }

    /// Returns true if this query is unsupported.
    #[must_use]
    pub fn is_unsupported(&self) -> bool {
        self.migration_state.is_unsupported()
    }

    /// Returns true if this query is proxied.
    #[must_use]
    pub fn is_proxied(&self) -> bool {
        self.migration_state.is_proxied()
    }

    /// Returns true if this query is cached.
    #[must_use]
    pub fn is_cached(&self, cache_type: Option<CacheType>) -> bool {
        self.migration_state.is_cached(cache_type)
    }
}

/// All the information required to cache a query with inlined placeholders. May contain
/// multiple sets of parameters to use for inlining.
#[derive(Debug)]
pub struct QueryInliningInstructions {
    /// The query to cache.
    query: ViewCreateRequest,
    /// The placeholders that require inlining.
    placeholders: Vec1<PlaceholderIdx>,
    /// The sets of literals to use for inlining.
    literals: Vec<Vec<DfValue>>,
}

impl QueryInliningInstructions {
    /// Creates a new set of instructions to create an inlined cache for a query.
    pub fn new(
        query: ViewCreateRequest,
        placeholders: Vec1<PlaceholderIdx>,
        literals: Vec<Vec<DfValue>>,
    ) -> Self {
        Self {
            query,
            placeholders,
            literals,
        }
    }

    /// Returns the [`ViewCreateRequest`] for this query.
    pub fn query(&self) -> &ViewCreateRequest {
        &self.query
    }

    /// Returns the placeholder numbers that require inlining.
    pub fn placeholders(&self) -> &[PlaceholderIdx] {
        &self.placeholders
    }

    /// Returns the literals to be used for inlining.
    pub fn literals(&self) -> &[Vec<DfValue>] {
        &self.literals
    }
}

/// Contains information on which parameters in a query are inlined and the number of times the
/// query state has changed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InlinedState {
    /// The placeholder numbers that require inlining to support this query in ReadySet.
    pub inlined_placeholders: Vec1<PlaceholderIdx>,
    /// Incremented every time a set of inlined migrations are created for this query by the
    /// `MigrationHandler` to convey that the query state has changed.
    pub epoch: u64,
}

impl InlinedState {
    /// Create a new `InlinedState` from the set of placeholders that require inlining.
    pub fn from_placeholders(inlined_placeholders: Vec1<PlaceholderIdx>) -> Self {
        Self {
            inlined_placeholders,
            epoch: 0,
        }
    }
}

/// Represents the current migration state of a given query. This state should be updated any time
/// a migration is performed, or we learn that the migration state has changed, i.e. we receive a
/// ViewNotFound error indicating a query is not migrated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MigrationState {
    /// A migration has not been completed for this query. There may be one in progress depending
    /// on the adapters MigrationMode.
    Pending,
    /// This query has been migrated and a view exists.
    Successful(CacheType),
    /// This query cannot be cached by ReadySet, but we may be able to reuse an existing cache for
    /// some set of parameters passed on execution.
    Inlined(InlinedState),
    /// This query is not supported and should not be tried against ReadySet.
    Unsupported(String),
    /// For deep caches, indicates that a dry run of the query has succeeded.  It's very likely but
    /// not guaranteed that migration of the query will succeed if it's attempted.  For shallow
    /// caches, indicates that we successfully ran/prepared this query on the upstream.
    Supported,
}

impl MigrationState {
    /// Returns the default migration state for the provided query.
    ///
    /// Parsed queries have a default migration state of Pending
    /// ParseFailed queries have a default migration state of Unsupported
    pub fn default_for_query(query: &Query) -> Self {
        match query {
            Query::Parsed { .. } => Self::Pending,
            Query::ShallowParsed { .. } => Self::Pending,
            Query::ParseFailed(_, reason) => Self::Unsupported(reason.clone()),
        }
    }

    /// Returns true if this query is inlined.
    #[must_use]
    pub fn is_inlined(&self) -> bool {
        matches!(self, MigrationState::Inlined(..))
    }

    /// Returns true if we don't yet know if this query is supported.
    #[must_use]
    pub fn is_pending(&self) -> bool {
        matches!(self, MigrationState::Pending)
    }

    /// Returns true if the query is supported.
    #[must_use]
    pub fn is_supported(&self) -> bool {
        matches!(self, MigrationState::Supported)
    }

    /// Returns true if this query is unsupported.
    #[must_use]
    pub fn is_unsupported(&self) -> bool {
        matches!(self, MigrationState::Unsupported(..))
    }

    /// Returns true if this query is proxied.
    #[must_use]
    pub fn is_proxied(&self) -> bool {
        self.is_pending() || self.is_supported() || self.is_unsupported()
    }

    /// Returns true if this query is cached.
    #[must_use]
    pub fn is_cached(&self, cache_type: Option<CacheType>) -> bool {
        matches!(self,
            MigrationState::Successful(t) if cache_type == Some(*t) || cache_type.is_none())
    }
}

impl Display for MigrationState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MigrationState::Pending => write!(f, "pending"),
            MigrationState::Successful(cache_type) => write!(f, "successful ({})", cache_type),
            MigrationState::Unsupported(reason) if reason.is_empty() => {
                write!(f, "unsupported: reason unknown")
            }
            MigrationState::Unsupported(reason) => write!(f, "unsupported: {reason}"),
            MigrationState::Supported => write!(f, "supported"),
            MigrationState::Inlined(InlinedState { epoch, .. }) => match epoch {
                0u64 => write!(f, "pending inlining"),
                _ => write!(f, "successfully inlined"),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// ExecutionInfo contains the current ExecutionState of the query along with the last time the
/// state was transitioned.
pub struct ExecutionInfo {
    /// The current execution state of the query
    pub state: ExecutionState,
    /// The last time the state was transitioned
    pub last_transition_time: Instant,
}

impl ExecutionInfo {
    /// Used to update the inner state type, if our current state is something different, and
    /// update the last transition time accordingly.
    fn update_inner(&mut self, state: ExecutionState) {
        self.last_transition_time = Instant::now();
        self.state = state;
    }

    /// Update ExecutionInfo to indicate that a recent execute succeeded.
    pub fn execute_succeeded(&mut self) {
        if matches!(self.state, ExecutionState::Successful) {
            return;
        }

        self.update_inner(ExecutionState::Successful)
    }

    /// Update ExecutionInfo to indicate that a recent execute failed due to a networking error.
    pub fn execute_network_failure(&mut self) {
        if matches!(self.state, ExecutionState::NetworkFailure) {
            return;
        }

        self.update_inner(ExecutionState::NetworkFailure)
    }

    /// Update ExecutionInfo to indicate that a recent execute failed due to some reason other than
    /// a networking error.
    pub fn execute_failed(&mut self) {
        if matches!(self.state, ExecutionState::Failed) {
            return;
        }

        self.update_inner(ExecutionState::Failed)
    }

    /// Update ExecutionInfo to indicate that a recent execute failed due to some reason other than
    /// a networking error.
    pub fn execute_unsupported(&mut self) {
        if matches!(self.state, ExecutionState::Unsupported) {
            return;
        }

        self.update_inner(ExecutionState::Unsupported)
    }

    /// Update ExecutionInfo to indicate that a recent execute failed due to the view being dropped
    pub fn execute_dropped(&mut self) {
        if matches!(self.state, ExecutionState::Dropped) {
            return;
        }

        self.update_inner(ExecutionState::Dropped)
    }

    /// Resets the internal transition time to now. This should be used with extreme caution.
    pub fn reset_transition_time(&mut self) {
        self.last_transition_time = Instant::now();
    }

    /// Resets the transition time for the query if we have exceeded the recovery window.
    /// Returns true if data was mutated and false if not.
    pub fn reset_if_exceeded_recovery(
        &mut self,
        query_max_failure_duration: Duration,
        fallback_recovery_duration: Duration,
    ) -> bool {
        if self.execute_network_failure_exceeded(
            query_max_failure_duration + fallback_recovery_duration,
        ) {
            // We've exceeded the window, so we'll reset the transition time. This should
            // ensure it gets tried again the next time. If it fails again due to a networking
            // error, it will get automatically set to the NetworkFailure state with an updated
            // transition time, which will eventually retrigger the fallback
            // recovery window.
            self.reset_transition_time();
            true
        } else {
            false
        }
    }

    /// If the current ExecutionState is ExecutionState::NetworkFailure, then this method will
    /// return true if that state has persisted for longer than the supplied duration, otherwise,
    /// it will return false.
    pub fn execute_network_failure_exceeded(&self, duration: Duration) -> bool {
        if let ExecutionState::NetworkFailure = self.state {
            return self.last_transition_time.elapsed() > duration;
        }

        false
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
/// The execution state of a query
pub enum ExecutionState {
    /// The query was executed successfully
    Successful,
    /// The query was executed unsuccessfully due to a network failure
    NetworkFailure,
    /// The query was executed unsuccessfully for no specified reason
    Failed,
    /// The query is unsupported by ReadySet
    Unsupported,
    /// The query was dropped
    Dropped,
}

#[derive(Debug, PartialEq, Eq)]
/// A collection of queries and their associated statuses
pub struct QueryList {
    queries: Vec<(Query, QueryStatus)>,
}

impl QueryList {
    /// The length of the QueryList
    pub fn len(&self) -> usize {
        self.queries.len()
    }

    /// Returns true if the QueryList is empty, otherwise returns false
    pub fn is_empty(&self) -> bool {
        self.queries.is_empty()
    }
}

impl From<Vec<(Query, QueryStatus)>> for QueryList {
    fn from(queries: Vec<(Query, QueryStatus)>) -> Self {
        QueryList { queries }
    }
}

impl IntoIterator for QueryList {
    type Item = (Query, QueryStatus);
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.queries.into_iter()
    }
}

impl Serialize for QueryList {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut seq = serializer.serialize_seq(Some(self.queries.len()))?;

        let mut anonymizer = Anonymizer::new();

        for q in &self.queries {
            seq.serialize_element(&q.0.to_anonymized_string(&mut anonymizer))?;
        }
        seq.end()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use proptest::arbitrary::Arbitrary;
    use proptest::strategy::Strategy;
    use readyset_data::Dialect;
    use readyset_sql_passes::ResolveSchemas;
    use readyset_util::hash_laws;
    use schema_catalog::{RewriteContext, SchemaCatalog};

    use super::*;

    impl Arbitrary for Query {
        type Parameters = ();
        type Strategy = proptest::strategy::BoxedStrategy<Query>;

        fn arbitrary_with(_args: Self::Parameters) -> Self::Strategy {
            use proptest::arbitrary::any;

            any::<String>().prop_map(Into::into).boxed()
        }
    }

    hash_laws!(Query);

    #[test]
    fn shallow_query_id_matches_hashing_the_query() {
        let long = format!(
            "SELECT * FROM t WHERE x IN ({})",
            ["'caf\u{e9}'"; 1000].join(", ")
        );
        let path: [SqlIdentifier; 2] = ["public".into(), "sch\u{e9}ma".into()];
        let db: SqlIdentifier = "db".into();
        for sql in [
            "SELECT 1",
            "SELECT \"\u{e9}\" FROM t WHERE x = '\u{1f600}'",
            &long,
        ] {
            let (query, _) =
                readyset_sql_parsing::parse_shallow_query(readyset_sql::Dialect::PostgreSQL, sql)
                    .unwrap();
            for path in [&path[..], &[]] {
                for database in [None, Some(&db)] {
                    let expected = match database {
                        Some(database) => QueryId(hash(&(&query, path, database))),
                        None => QueryId(hash(&(&query, path))),
                    };
                    assert_eq!(
                        QueryId::from_shallow_query(&query, path, database),
                        expected,
                        "{sql}"
                    );
                    let request =
                        ShallowViewRequest::new(query.clone(), path.to_vec(), query.clone())
                            .with_database(database.cloned());
                    assert_eq!(QueryId::from(&Query::from(request)), expected, "{sql}");
                }
            }
        }
    }

    /// A shallow request's `QueryId` agrees with the hash of the `Query` wrapping it, which keys the
    /// query status cache, with and without a database.
    #[test]
    fn shallow_query_id_matches_query_hash() {
        let query = ShallowCacheQuery::default();
        let request = ShallowViewRequest::new(query.clone(), vec!["public".into()], query);
        let with_database = request.clone().with_database(Some("db".into()));
        for request in [&request, &with_database] {
            assert_eq!(
                QueryId::from(&Query::from(request.clone())),
                request.query_id()
            );
        }
        assert_ne!(request.query_id(), with_database.query_id());
    }

    /// Caches are identified by their `QueryId`, so these values must not change.
    #[test]
    fn deep_query_id_golden() {
        let cases: [(&str, &[&str], &str); 4] = [
            ("SELECT a FROM t WHERE b = $1", &[], "q_f5d775023dfb82b2"),
            (
                "SELECT a FROM public.t WHERE b = $1",
                &["public"],
                "q_c99e73e2d8974946",
            ),
            (
                "SELECT CAST(a AS public.mood) FROM public.t",
                &["public"],
                "q_520296c29f16f9f8",
            ),
            (
                "SELECT a FROM public.t WHERE b = $1",
                &["s1", "public"],
                "q_5889ad8d6f4415ff",
            ),
        ];
        for (sql, path, expected) in cases {
            let stmt =
                readyset_sql_parsing::parse_select(readyset_sql::Dialect::PostgreSQL, sql).unwrap();
            let path: Vec<SqlIdentifier> = path.iter().map(|&s| s.into()).collect();
            assert_eq!(
                QueryId::from_select(&stmt, &path, None).to_string(),
                expected,
                "{sql}"
            );
            let request = ViewCreateRequest::new(stmt, path);
            assert_eq!(QueryId::from(&request).to_string(), expected, "{sql}");
        }
    }

    /// A request in another catalog gets its own `QueryId`, which `from_select` also gives.
    #[test]
    fn deep_query_id_includes_catalog() {
        let stmt = readyset_sql_parsing::parse_select(
            readyset_sql::Dialect::PostgreSQL,
            "SELECT a FROM public.t WHERE b = $1",
        )
        .unwrap();
        let path: Vec<SqlIdentifier> = vec!["public".into()];
        let catalog: SqlIdentifier = "db2".into();
        let request = ViewCreateRequest::new(stmt.clone(), path.clone());
        let in_db2 = request.clone().with_catalog(Some(catalog.clone()));

        assert_ne!(request, in_db2);
        assert_ne!(QueryId::from(&request), QueryId::from(&in_db2));
        assert_eq!(
            QueryId::from(&in_db2),
            QueryId::from_select(&stmt, &path, Some(&catalog))
        );
    }

    /// The same statement resolved in two catalogs gets two `QueryId`s.
    #[test]
    fn deep_query_id_differs_by_catalog() {
        let path: Vec<SqlIdentifier> = vec!["public".into()];
        let schema_catalog = Arc::new(SchemaCatalog::new());
        let [url_db, db2] = [None, Some("db2".into())].map(|catalog| {
            let mut stmt = readyset_sql_parsing::parse_select(
                readyset_sql::Dialect::PostgreSQL,
                "SELECT a FROM public.t WHERE b = $1",
            )
            .unwrap();
            stmt.resolve_schemas(RewriteContext::new(
                Dialect::DEFAULT_POSTGRESQL,
                schema_catalog.clone(),
                path.clone(),
                catalog,
            ))
            .unwrap();
            stmt
        });

        assert_ne!(
            QueryId::from_select(&url_db, &path, None),
            QueryId::from_select(&db2, &path, None)
        );
        assert_ne!(
            QueryId::from(&ViewCreateRequest::new(url_db, path.clone())),
            QueryId::from(&ViewCreateRequest::new(db2, path))
        );
    }
}
