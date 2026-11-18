use std::convert::TryFrom;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::ValueEnum;
use metrics::SharedString;
use readyset_client::query::QueryId;
use readyset_errors::{ReadySetError, internal};
use readyset_sql::ast::{Relation, SqlIdentifier, SqlQuery};
use serde::Serialize;

/// Similar to logging levels, this enum allows control over how much data is
/// recorded about queries for reporting into metrics systems. Each enum value,
/// starting at `Disabled`, includes all of the preceeding (lower) level's metric
/// details. This gradation attempts to make a reasonable tradeoff of metrics
/// payload size vs. verbosity/debugability.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum QueryLogMode {
    /// Do not capture query metrics at all.
    Disabled,
    /// Record query metrics for all queries, including ad-hoc (simple) queries
    /// as well as prepared statements.
    Enabled,
    /// Expert-mode. Captures the full suite of developer-level query metrics.
    /// Not advisable for a production environment, since it includes metric
    /// labels that may have very high cardinality.
    Verbose,
}

impl QueryLogMode {
    pub fn is_enabled(&self) -> bool {
        !matches!(self, QueryLogMode::Disabled)
    }

    pub fn is_verbose(&self) -> bool {
        matches!(self, QueryLogMode::Verbose)
    }
}

#[derive(Debug, Clone)]
/// Event logging for the execution of a single query in the adapter. Durations
/// logged should be mirrored by an update to `QueryExecutionTimerHandle`.
pub struct QueryExecutionEvent {
    pub event: EventType,
    pub sql_type: SqlQueryType,

    /// SqlQuery associated with this execution event.
    pub query: Option<Arc<SqlQuery>>,

    /// The database that `query` runs on, or `None` for the database in the upstream URL.
    pub catalog: Option<SqlIdentifier>,

    /// If query has an assigned readyset id
    pub query_id: Option<QueryId>,

    /// How long the request spent in parsing.
    pub parse_duration: Option<Duration>,

    /// How long the execute request took to run on the upstream database
    pub upstream_duration: Option<Duration>,

    pub readyset_event: Option<ReadysetExecutionEvent>,

    /// Error returned by noria, if any.
    pub noria_error: Option<ReadySetError>,

    /// Why the query landed on the destination it did, when the destination alone does
    /// not say. A `ReadysetThenUpstream` shallow-cache miss sets this; an error path
    /// leaves it unset, since `noria_error` is the better answer.
    pub reason: Option<String>,

    /// Where the query ended up executing
    pub destination: Option<QueryDestination>,

    /// Whether anything downstream consumes this event: the query logger is running or the
    /// slow-query log is enabled. When false, execution paths skip the timing calls and clones
    /// that exist only to fill the event in.
    pub recording: bool,
}

#[derive(Debug, Clone)]
pub enum ReadysetExecutionEvent {
    CacheRead {
        /// If query has a cache, the name of the cache
        cache_name: Relation,

        /// The number of keys that were read
        num_keys: u64,

        /// Number of cache misses which occurred as part of a query
        cache_misses: u64,

        /// How long the execute request took to run on ReadySet
        duration: Duration,
    },
    /// A SQL extension, prepare, write
    Other {
        /// How long the execute request took to run on ReadySet
        duration: Duration,
    },
}

impl ReadysetExecutionEvent {
    pub fn duration(&self) -> Duration {
        match self {
            Self::CacheRead { duration, .. } => *duration,
            Self::Other { duration, .. } => *duration,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Clone)]
pub enum QueryDestination {
    Readyset(Option<Relation>),
    ReadysetShallow(Option<Relation>),
    /// Readyset had a go at the query and upstream finished it: a shallow-cache miss
    /// that upstream fills, or a cache Readyset started serving and fell back on. The
    /// name, where there is one, is the cache involved; `QueryExecutionEvent::reason`
    /// says which of the two happened.
    ReadysetThenUpstream(Option<Relation>),
    Upstream,
    Both,
}

impl Default for QueryDestination {
    fn default() -> Self {
        QueryDestination::Readyset(None)
    }
}

impl FromStr for QueryDestination {
    type Err = ReadySetError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if let Some(name) = value
            .strip_prefix("readyset(")
            .and_then(|s| s.strip_suffix(')'))
        {
            return Ok(QueryDestination::Readyset(Some(name.into())));
        };

        if let Some(name) = value
            .strip_prefix("readyset_shallow(")
            .and_then(|s| s.strip_suffix(')'))
        {
            return Ok(QueryDestination::ReadysetShallow(Some(name.into())));
        };

        if let Some(name) = value
            .strip_prefix("readyset_then_upstream(")
            .and_then(|s| s.strip_suffix(')'))
        {
            return Ok(QueryDestination::ReadysetThenUpstream(Some(name.into())));
        };

        match value {
            "readyset" => Ok(QueryDestination::Readyset(None)),
            "readyset_shallow" => Ok(QueryDestination::ReadysetShallow(None)),
            "readyset_then_upstream" => Ok(QueryDestination::ReadysetThenUpstream(None)),
            "upstream" => Ok(QueryDestination::Upstream),
            "both" => Ok(QueryDestination::Both),
            _ => internal!("Invalid query destination: {value}"),
        }
    }
}

impl TryFrom<String> for QueryDestination {
    type Error = ReadySetError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl fmt::Display for QueryDestination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueryDestination::Readyset(Some(name)) => {
                write!(f, "readyset({})", name.display_unquoted())
            }
            QueryDestination::Readyset(None) => write!(f, "readyset"),
            QueryDestination::ReadysetShallow(Some(name)) => {
                write!(f, "readyset_shallow({})", name.display_unquoted())
            }
            QueryDestination::ReadysetShallow(None) => write!(f, "readyset_shallow"),
            QueryDestination::ReadysetThenUpstream(Some(name)) => {
                write!(f, "readyset_then_upstream({})", name.display_unquoted())
            }
            QueryDestination::ReadysetThenUpstream(None) => write!(f, "readyset_then_upstream"),
            QueryDestination::Upstream => write!(f, "upstream"),
            QueryDestination::Both => write!(f, "both"),
        }
    }
}

#[derive(Copy, Debug, Serialize, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum EventType {
    Prepare,
    Execute,
    Query,
}

impl From<EventType> for SharedString {
    fn from(event: EventType) -> Self {
        match event {
            EventType::Prepare => SharedString::const_str("prepare"),
            EventType::Execute => SharedString::const_str("execute"),
            EventType::Query => SharedString::const_str("query"),
        }
    }
}

/// The type of a SQL query.
#[derive(Copy, Serialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SqlQueryType {
    Read,
    Write,
    Other,
}

// Implementing this so it can be used directly as a metric label.
impl From<SqlQueryType> for SharedString {
    fn from(query_type: SqlQueryType) -> Self {
        match query_type {
            SqlQueryType::Read => SharedString::const_str("read"),
            SqlQueryType::Write => SharedString::const_str("write"),
            SqlQueryType::Other => SharedString::const_str("other"),
        }
    }
}

/// Identifies the database that this metric corresponds to.
#[derive(Debug)]
pub enum DatabaseType {
    Upstream,
    ReadySet,
}

impl From<DatabaseType> for SharedString {
    fn from(database_type: DatabaseType) -> Self {
        match database_type {
            DatabaseType::Upstream => SharedString::const_str("upstream"),
            DatabaseType::ReadySet => SharedString::const_str("readyset"),
        }
    }
}

impl From<DatabaseType> for String {
    fn from(database_type: DatabaseType) -> Self {
        SharedString::from(database_type).into_owned()
    }
}

impl QueryExecutionEvent {
    pub fn new(t: EventType) -> Self {
        Self {
            event: t,
            sql_type: SqlQueryType::Other,
            query: None,
            catalog: None,
            query_id: None,
            parse_duration: None,
            upstream_duration: None,
            readyset_event: None,
            noria_error: None,
            reason: None,
            destination: None,
            recording: true,
        }
    }

    pub fn start_upstream_timer(&mut self) -> QueryExecutionTimerHandle<'_> {
        QueryExecutionTimerHandle::new(&mut self.upstream_duration)
    }

    pub fn start_parse_timer(&mut self) -> QueryExecutionTimerHandle<'_> {
        QueryExecutionTimerHandle::new(&mut self.parse_duration)
    }

    pub fn set_noria_error(&mut self, error: &ReadySetError) {
        self.noria_error = Some(error.clone());
    }
}

/// A handle to updating the durations in a `QueryExecutionEvent`. Once dropped,
/// adds the elapsed time to the relevant timer, accumulating across multiple
/// timed sections within one event.
pub struct QueryExecutionTimerHandle<'a> {
    duration: &'a mut Option<Duration>,
    start: Instant,
}

impl<'a> QueryExecutionTimerHandle<'a> {
    pub fn new(duration: &'a mut Option<Duration>) -> QueryExecutionTimerHandle<'a> {
        QueryExecutionTimerHandle {
            duration,
            start: Instant::now(),
        }
    }
}

impl Drop for QueryExecutionTimerHandle<'_> {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        *self.duration = Some(self.duration.map_or(elapsed, |d| d + elapsed));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `EXPLAIN LAST STATEMENT` prints a destination and its readers parse it back, so a
    /// variant whose name payload only one side knows about silently reads as a different
    /// destination.
    #[test]
    fn query_destination_round_trips_through_display() {
        for dest in [
            QueryDestination::Readyset(None),
            QueryDestination::Readyset(Some("q_abc".into())),
            QueryDestination::ReadysetShallow(None),
            QueryDestination::ReadysetShallow(Some("shallow_cache".into())),
            QueryDestination::ReadysetThenUpstream(None),
            QueryDestination::ReadysetThenUpstream(Some("shallow_cache".into())),
            QueryDestination::Upstream,
            QueryDestination::Both,
        ] {
            let printed = dest.to_string();
            assert_eq!(
                printed.parse::<QueryDestination>().unwrap(),
                dest,
                "{printed} did not parse back to {dest:?}"
            );
        }
    }
}
