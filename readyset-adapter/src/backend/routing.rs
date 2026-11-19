//! Routing policy for deep SELECTs: whether a read is served from Readyset or proxied
//! upstream, plus the per-session state that decision reads.
//!
//! [`SelectRouter`] is the entry point. It borrows only what the decision needs -- the
//! session's [`ProxyState`] and [`SessionWriteTracker`], the query status cache, and the
//! connector's rewrite parameters -- so the routing rules stay independent of the upstream
//! database type.

use std::mem;
use std::sync::Arc;
use std::time::{Duration, Instant};

use metrics::counter;
use readyset_client::ViewCreateRequest;
use readyset_client::query::{MigrationState, QueryId, QueryStatus};
use readyset_errors::{ReadySetError, ReadySetResult};
use readyset_sql::ast::{CacheType, SelectStatement, TrxCachePolicy};
use readyset_sql::{Dialect, DialectDisplay};
use readyset_sql_passes::adapter_rewrites::{
    self, AdapterRewriteParams, DfQueryParameters, QueryParameters,
};
use readyset_util::redacted::Sensitive;
use replication_offset::WritePosition;
use schema_catalog::SchemaGeneration;
use tracing::{trace, warn};

use crate::query_status_cache::QueryStatusCache;
use crate::write_ack::{WriteAck, WriteAcks};

/// A state machine representing how statements are proxied upstream for a particular instance of a
/// backend.
///
/// The possible transitions of the state machine are modeled by the following graph:
///
/// ```dot
/// digraph ProxyState {
///     Never -> Never;
///
///     Fallback -> InTransaction   [label="BEGIN"];
///     InTransaction -> Fallback   [label="COMMIT/ROLLBACK"];
///     InTransaction -> Fallback   [label="SET autocommit=1"];
///
///     Fallback -> AutocommitOff   [label="SET autocommit=0"];
///     InTransaction -> AutocommitOff [label="SET autocommit=0"];
///     AutocommitOff -> Fallback   [label="SET autocommit=1"];
///     AutocommitOff -> AutocommitOff [label="COMMIT/ROLLBACK"];
///
///     Fallback -> ProxyAlways     [label="unsupported SET (Proxy mode)"];
///     InTransaction -> ProxyAlways [label="unsupported SET (Proxy mode)"];
///     AutocommitOff -> ProxyAlways [label="unsupported SET (Proxy mode)"];
/// }
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProxyState {
    /// Never proxy statements upstream. This is the behavior used when no upstream database is
    /// configured for a backend
    Never,

    /// Proxy writes upstream, and proxy reads upstream only after they fail when executed against
    /// ReadySet.
    ///
    /// This is the initial behavior used when an upstream database is configured for a backend
    Fallback,

    /// We are inside an explicit transaction (received a BEGIN or START TRANSACTION packet), so
    /// proxy all statements upstream, but return to [`ProxyState::Fallback`] when the transaction
    /// is finished. This state does not apply to transactions formed by `SET autocommit=0`.
    InTransaction,

    /// We are inside of an implicit transaction due to autocommit being turned off. This means
    /// that every time we get COMMIT or ROLLBACK, we instantly start a new transaction. All
    /// statements are proxied upstream unless we receive a `SET autocommit=1` statement, which
    /// would turn autocommit back on.
    AutocommitOff,

    /// Unconditionally proxy all statements upstream, and do not leave this state when leaving
    /// transactions. The backend enters this state when it receives an unsupported SQL `SET`
    /// statement and the [`unsupported_set_mode`] is set to [`Proxy`]
    ///
    /// [`unsupported_set_mode`]: Backend::unsupported_set_mode
    /// [`Proxy`]: UnsupportedSetMode::Proxy
    ProxyAlways,
}

impl ProxyState {
    /// Returns true if a query should be proxied upstream in most cases per this [`ProxyState`].
    /// The case in which we should not proxy a query upstream, is if the query in question has
    /// been manually migrated with the optional `ALWAYS` flag, such as `CREATE CACHE ALWAYS`.
    pub(super) fn should_proxy(&self) -> bool {
        matches!(
            self,
            Self::AutocommitOff | Self::InTransaction | Self::ProxyAlways
        )
    }

    /// Perform the appropriate state transition for this proxy state to begin a new transaction.
    pub(super) fn start_transaction(&mut self) {
        if self.is_fallback() {
            *self = ProxyState::InTransaction;
        }
    }

    /// Perform the appropriate state transition for this proxy state to end a transaction.
    /// Explicit `InTransaction` returns to `Fallback`; under `AutocommitOff`, COMMIT/ROLLBACK
    /// just begins a fresh implicit transaction and the state stays `AutocommitOff`.
    pub(super) fn end_transaction(&mut self) {
        if !matches!(self, Self::Never | Self::ProxyAlways | Self::AutocommitOff) {
            *self = ProxyState::Fallback;
        }
    }

    pub(super) fn in_transaction(&self) -> bool {
        *self == ProxyState::InTransaction
    }

    /// Returns true when autocommit is effectively on.
    /// True for all states except `AutocommitOff`.
    pub fn is_autocommit(&self) -> bool {
        !matches!(self, ProxyState::AutocommitOff)
    }

    /// Returns true when inside any transaction -- explicit (`BEGIN`) or
    /// implicit (`autocommit=0`).
    pub fn in_transaction_or_implicit(&self) -> bool {
        matches!(self, ProxyState::InTransaction | ProxyState::AutocommitOff)
    }

    /// Returns true when the proxy state is set to always proxy upstream,
    /// typically due to an unsupported SET statement.
    pub(super) fn is_proxy_always(&self) -> bool {
        *self == ProxyState::ProxyAlways
    }

    /// Returns true when a cache hit must be skipped given the cache's transaction policy,
    /// whether a write has been observed in the current transaction, and whether the
    /// session-level opportunistic read-your-writes window is active.
    ///
    /// Two regimes, decided by whether the session is inside a transaction:
    ///
    /// 1. Inside a transaction (or implicit transaction under `autocommit=0`):
    ///    only the per-cache [`TrxCachePolicy`] matters — `Never` always skips,
    ///    `UntilWrite` skips only after the first write (`had_write_in_txn`), and
    ///    `Always` never skips. The opportunistic window does not apply here, and
    ///    `opportunistic_ryw_active` is `false` by construction (cleared on `BEGIN`).
    ///
    /// 2. Outside any transaction: `opportunistic_ryw_active` overrides every per-cache
    ///    policy (including `Always`) because the window's whole purpose is to route
    ///    post-write reads upstream. The guarantee is opportunistic, not absolute: once
    ///    the window elapses the cache may still hold a pre-write value (e.g. a TTL that
    ///    has not expired, or a row Readyset has not yet refreshed), and reads can flip
    ///    back to a stale cached result. With the window inactive, only `ProxyAlways`
    ///    forces a skip.
    fn should_skip_cache_for(
        &self,
        trx_cache_policy: TrxCachePolicy,
        had_write_in_txn: bool,
        opportunistic_ryw_active: bool,
    ) -> bool {
        if opportunistic_ryw_active {
            return true;
        }
        if matches!(trx_cache_policy, TrxCachePolicy::Always) {
            return false;
        }
        match self {
            ProxyState::Never | ProxyState::Fallback => false,
            ProxyState::ProxyAlways => true,
            ProxyState::InTransaction | ProxyState::AutocommitOff => match trx_cache_policy {
                TrxCachePolicy::Never => true,
                TrxCachePolicy::UntilWrite => had_write_in_txn,
                TrxCachePolicy::Always => false,
            },
        }
    }

    /// Reason tag matched to [`Self::should_skip_cache_for`]. Used by `record_skip_cache`
    /// so dashboards distinguish `"trx"` (default per-cache rule), `"trx_after_write"`
    /// (`UntilWrite` cache that observed a write earlier in the transaction), and
    /// `"opportunistic_ryw"` (opportunistic read-your-writes window active outside any
    /// transaction).
    fn skip_reason_for(
        &self,
        trx_cache_policy: TrxCachePolicy,
        had_write_in_txn: bool,
        opportunistic_ryw_active: bool,
    ) -> &'static str {
        if opportunistic_ryw_active {
            return "opportunistic_ryw";
        }
        if self.is_proxy_always() {
            return "unsupported_set";
        }
        match (self, trx_cache_policy, had_write_in_txn) {
            (
                ProxyState::InTransaction | ProxyState::AutocommitOff,
                TrxCachePolicy::UntilWrite,
                true,
            ) => "trx_after_write",
            (ProxyState::InTransaction | ProxyState::AutocommitOff, _, _) => "trx",
            _ => "unknown",
        }
    }

    /// Sets the autocommit state accordingly. If turning autocommit on, will set ProxyState to
    /// Fallback as long as current state is AutocommitOff or InTransaction (the latter models
    /// MySQL's implicit COMMIT on `SET autocommit=1` during an active transaction).
    ///
    /// If turning autocommit off, will set state to AutocommitOff as long as state is not
    /// currently ProxyAlways or Never, as these states should not be overwritten.
    pub(super) fn set_autocommit(&mut self, on: bool) {
        if on {
            if matches!(self, Self::AutocommitOff | Self::InTransaction) {
                *self = ProxyState::Fallback;
            }
        } else if !matches!(self, Self::ProxyAlways | Self::Never) {
            *self = ProxyState::AutocommitOff;
        }
    }

    /// Returns `true` if the proxy state is [`Fallback`].
    ///
    /// [`Fallback`]: ProxyState::Fallback
    #[must_use]
    fn is_fallback(&self) -> bool {
        matches!(self, Self::Fallback)
    }
}

/// What the session's reads wait for after its committed writes.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
enum WriteState {
    /// Nothing: the caches hold every write the session was told had committed, as far as it
    /// knows.
    #[default]
    Applied,
    /// The next read from a deep cache waits, at most this long, for the replicator to apply the
    /// writes up to this position.
    Fence(WritePosition, Duration),
    /// A write was released before the replicator confirmed it. Every read skips the caches
    /// until a later write is confirmed.
    Unconfirmed,
}

/// Session-level write tracking. Drives two separate rules from a single source of
/// truth (the wall-clock time of the most recent write the session has issued):
///
///   - In-transaction read-your-writes: governed entirely by the per-cache
///     [`TrxCachePolicy`]. `had_write_in_txn` is the input the policy consumes.
///   - Outside any transaction: the opportunistic read-your-writes window suppresses
///     the cache for the configured duration after a write.
///
/// The two regimes do not overlap. The opportunistic window is *only* consulted
/// outside transactions; inside a transaction, `TrxCachePolicy` decides routing and
/// the window is dormant (the deadline is cleared on `BEGIN`).
///
/// The window is opportunistic, not a consistency guarantee. It only suppresses the
/// cache for the configured duration; once it elapses, reads resume from the cache and
/// can serve a pre-write value if the cache has not refreshed yet.
///
/// State machine for `last_write_at`:
///
///   - `mark_write()` sets `last_write_at = Some(Instant::now())` and, if a window is
///     configured, precomputes `opportunistic_ryw_deadline = Some(now + window)`.
///   - `on_start_transaction()` (BEGIN / START TRANSACTION) clears both fields. Pre-txn
///     write history is intentionally dropped; once a transaction begins, only in-txn
///     writes are tracked, and the opportunistic window does not apply inside a
///     transaction (per-cache `TrxCachePolicy` governs in-txn read-your-writes).
///   - `on_commit()` (explicit COMMIT or implicit COMMIT under autocommit=0) refreshes
///     both fields if `last_write_at` was already `Some` (the txn's writes just landed
///     in the upstream, so the window must fire from now). If the field was `None`,
///     COMMIT leaves both fields `None`.
///   - `on_rollback()` always clears both fields. Rolled-back writes never landed.
///
/// `had_write_in_txn(state)` checks whether the session wrote since the last BEGIN, COMMIT or
/// ROLLBACK. `opportunistic_ryw_active()` checks the precomputed deadline (with
/// lazy-clear when stale), giving the read path a near-zero check once the window has
/// elapsed.
#[derive(Debug, Default, Clone)]
pub(super) struct SessionWriteTracker {
    /// Configured opportunistic read-your-writes window. `None` disables the feature;
    /// the read path then never pays the `Instant::now()` comparison.
    opportunistic_ryw_window: Option<Duration>,
    /// Wall-clock time of the most recent write on this session, or `None` if no write
    /// has happened (or the most recent write was rolled back / cleared by `BEGIN`).
    pub last_write_at: Option<Instant>,
    /// Precomputed deadline `last_write_at + opportunistic_ryw_window`. Set in `mark_write()` so the
    /// read path does a single `Instant::now()` comparison and lazy-clears once stale.
    /// `None` either means there is no recent write or the configured window is `None`.
    opportunistic_ryw_deadline: Option<Instant>,
    /// Whether the session wrote since the last BEGIN, COMMIT or ROLLBACK.
    wrote_in_txn: bool,
    /// Whether the session made a write that has not yet committed or rolled back.
    unacked_write: bool,
    /// Whether a write committed since [`Self::take_committed_write`] last ran.
    committed_write: bool,
    /// Whether a transaction that a BEGIN started is open. The tracker follows it because a
    /// session in [`ProxyState::ProxyAlways`] stays there in and out of a transaction.
    in_trx: bool,
    /// Whether autocommit is off, so that every write waits for a COMMIT.
    autocommit_off: bool,
    /// What the session's reads wait for after its committed writes, as the outcome of each of
    /// them leaves it.
    write_state: WriteState,
}

impl SessionWriteTracker {
    /// Construct a tracker with the configured opportunistic read-your-writes window.
    /// `None` disables the feature.
    pub(super) fn new(opportunistic_ryw_window: Option<Duration>) -> Self {
        Self {
            opportunistic_ryw_window,
            last_write_at: None,
            opportunistic_ryw_deadline: None,
            wrote_in_txn: false,
            unacked_write: false,
            committed_write: false,
            in_trx: false,
            autocommit_off: false,
            write_state: WriteState::Applied,
        }
    }

    pub(super) fn mark_write(&mut self) {
        let now = Instant::now();
        self.last_write_at = Some(now);
        self.opportunistic_ryw_deadline = self.opportunistic_ryw_window.map(|w| now + w);
        self.wrote_in_txn = true;
        self.unacked_write = true;
    }

    /// Notes a statement Readyset could not parse, which may have written. Its commit is held
    /// as a write's is, and reads keep their routing.
    pub(super) fn mark_possible_write(&mut self) {
        self.unacked_write = true;
    }

    pub(super) fn on_start_transaction(&mut self) {
        self.last_write_at = None;
        self.opportunistic_ryw_deadline = None;
        self.wrote_in_txn = false;
        self.in_trx = true;
    }

    pub(super) fn on_commit(&mut self) {
        if self.last_write_at.is_some() {
            let now = Instant::now();
            self.last_write_at = Some(now);
            self.opportunistic_ryw_deadline = self.opportunistic_ryw_window.map(|w| now + w);
        }
        self.wrote_in_txn = false;
        self.committed_write |= mem::take(&mut self.unacked_write);
        self.in_trx = false;
    }

    pub(super) fn on_rollback(&mut self) {
        self.last_write_at = None;
        self.opportunistic_ryw_deadline = None;
        self.wrote_in_txn = false;
        self.unacked_write = false;
        self.in_trx = false;
    }

    /// Records a `SET autocommit`. Turning autocommit back on commits the open transaction.
    pub(super) fn on_set_autocommit(&mut self, on: bool) {
        if on && self.autocommit_off {
            self.in_trx = false;
        }
        self.autocommit_off = !on;
    }

    /// The session was reset, which rolled back its open transaction and turned autocommit on.
    pub(super) fn on_session_reset(&mut self) {
        self.unacked_write = false;
        self.in_trx = false;
        self.autocommit_off = false;
    }

    /// Returns `true` once for each commit that carried a write: an explicit COMMIT, or the end
    /// of a statement that wrote outside any transaction. Call it after every statement.
    pub(super) fn take_committed_write(&mut self, proxy_state: ProxyState) -> bool {
        // A transaction is open when `proxy_state` says so or the tracker saw it start.
        let in_trx = self.in_trx || self.autocommit_off || proxy_state.in_transaction_or_implicit();
        if !in_trx {
            self.committed_write |= mem::take(&mut self.unacked_write);
        }
        mem::take(&mut self.committed_write)
    }

    /// Records how a held write was answered. A confirmed write also confirms every write the
    /// session committed before it.
    pub(super) fn on_write_ack(&mut self, ack: WriteAck) {
        match ack {
            WriteAck::Applied => self.write_state = WriteState::Applied,
            WriteAck::Unconfirmed => self.write_state = WriteState::Unconfirmed,
            WriteAck::NotHeld => {}
        }
    }

    /// Lets reads use the caches again after an unconfirmed write, once the session no longer
    /// waits for its writes. A read fence stays, as the writes behind it were acknowledged
    /// before they were applied.
    pub(super) fn forget_unconfirmed_write(&mut self) {
        if self.write_state == WriteState::Unconfirmed {
            self.write_state = WriteState::Applied;
        }
    }

    /// Has the session's next read from a deep cache wait up to `limit` for the replicator to
    /// apply the write at `position`, and the writes of an earlier fence. A replica can apply
    /// GTIDs out of order, so a fence keeps each of them. One that grows too large has the
    /// session's reads skip the caches instead.
    pub(super) fn set_read_fence(&mut self, position: WritePosition, limit: Duration) {
        self.write_state = match mem::take(&mut self.write_state) {
            WriteState::Fence(mut fence, _) => {
                if let Err(error) = fence.union_with(&position) {
                    warn!(%error, "Failed to extend a read fence");
                    WriteState::Unconfirmed
                } else if fence_ranges(&fence) > MAX_FENCE_RANGES {
                    WriteState::Unconfirmed
                } else {
                    WriteState::Fence(fence, limit)
                }
            }
            WriteState::Applied | WriteState::Unconfirmed => WriteState::Fence(position, limit),
        };
    }

    /// Waits, before a read from a deep cache, until the replicator has applied the writes up to
    /// the session's fence. Returns why the read may not use the cache, if the wait reached its
    /// limit, and records the skip-cache metric with it.
    pub(super) async fn wait_for_read_fence(
        &mut self,
        write_acks: Option<&WriteAcks>,
        query_id: impl FnOnce() -> String,
    ) -> Option<&'static str> {
        let (position, limit) = match mem::take(&mut self.write_state) {
            WriteState::Fence(position, limit) => (position, limit),
            state => {
                self.write_state = state;
                return None;
            }
        };
        let ack = write_acks?.wait_applied(limit, Some(position)).await;
        self.on_write_ack(ack);
        (ack == WriteAck::Unconfirmed).then(|| {
            record_skip_cache(query_id(), "deep", "unconfirmed_write");
            "unconfirmed_write"
        })
    }

    /// Returns `true` when a write has been observed since the current transaction began.
    /// Always `false` outside any transaction.
    pub(super) fn had_write_in_txn(&self, proxy_state: ProxyState) -> bool {
        proxy_state.in_transaction_or_implicit() && self.wrote_in_txn
    }

    /// Returns `true` when the opportunistic read-your-writes window is currently active
    /// for this session, i.e. a write has been observed within the last configured window
    /// and we are not inside a transaction. The deadline is lazy-cleared when stale, so
    /// steady-state reads (no recent write) collapse back to a single branch on the read
    /// path.
    ///
    /// This is consulted only outside transactions. `BEGIN` clears the deadline, so the
    /// return value is `false` inside any transaction by construction; in-transaction
    /// read-your-writes is governed by the per-cache [`TrxCachePolicy`] via
    /// [`Self::had_write_in_txn`] instead.
    pub(super) fn opportunistic_ryw_active(&mut self) -> bool {
        match self.opportunistic_ryw_deadline {
            Some(d) if Instant::now() < d => true,
            Some(_) => {
                // Window elapsed; collapse back to the cheap path so subsequent reads
                // skip the clock check entirely. `last_write_at` is left intact for
                // diagnostics and is overwritten by the next `mark_write()`.
                self.opportunistic_ryw_deadline = None;
                false
            }
            None => false,
        }
    }
}

/// The most GTID ranges a read fence keeps. A session whose writes interleave with others' adds a
/// range for each of them.
const MAX_FENCE_RANGES: usize = 64;

/// How many ranges `position` holds.
fn fence_ranges(position: &WritePosition) -> usize {
    match position {
        WritePosition::Lsn(_) => 1,
        WritePosition::Gtids(gtids) => gtids.iter().map(|(_, ranges)| ranges.len()).sum(),
    }
}

/// Records a skip-cache metric for a query that bypassed a cache.
pub(super) fn record_skip_cache(query_id: String, cache_type: &'static str, reason: &'static str) {
    counter!(
        metric::QUERY_LOG_TOTAL_SKIP_CACHE,
        "query_id" => query_id,
        "type" => cache_type,
        "reason" => reason
    )
    .increment(1);
}

/// The determination of whether we should attempt to select from ReadySet.
pub(super) enum ShouldTrySelect {
    /// We should attempt to select from ReadySet, with the given status and params.
    Yes {
        status: QueryStatus,
        params: DfQueryParameters,
        schema_generation: SchemaGeneration,
    },
    /// We should not attempt to select from ReadySet, and should proxy if there is an upstream. If
    /// there is no upstream, we should return an error. If there is no error, it is because we are
    /// in a proxying state (e.g. in transaction) and the cache was not marked `ALWAYS`.
    No {
        error: Option<ReadySetError>,
        /// Why an existing cache was bypassed, for `EXPLAIN LAST STATEMENT`.
        skip_reason: Option<&'static str>,
    },
}

/// Decides whether a deep SELECT is served from Readyset or proxied upstream, rewriting the
/// statement in the process and recording the skip-cache metric when a cache is bypassed.
///
/// Construct one per decision: it holds a mutable borrow of the session's write tracker, and
/// [`Self::route`] returns an owned verdict so that borrow ends as soon as the call does.
pub(super) struct SelectRouter<'session> {
    /// Dialect used to render statements in diagnostics.
    dialect: Dialect,
    /// Rewrite parameters as the connector reports them. A TopK retry clears
    /// `server_supports_topk` on its own copy, so this stays the starting point rather than
    /// the value used for every attempt.
    rewrite_params: AdapterRewriteParams,
    query_status_cache: &'static QueryStatusCache,
    proxy_state: ProxyState,
    write_tracker: &'session mut SessionWriteTracker,
}

impl<'session> SelectRouter<'session> {
    pub(super) fn new(
        dialect: Dialect,
        rewrite_params: AdapterRewriteParams,
        query_status_cache: &'static QueryStatusCache,
        proxy_state: ProxyState,
        write_tracker: &'session mut SessionWriteTracker,
    ) -> Self {
        Self {
            dialect,
            rewrite_params,
            query_status_cache,
            proxy_state,
            write_tracker,
        }
    }

    /// Checks if noria should try to execute a given select, rewriting it into the form whose
    /// cache serves it as [`rewrite_for_cache`] picks it.
    ///
    /// Returns whether noria should try the select, along with that form's query status.
    pub(super) fn route(
        &mut self,
        q: &mut ViewCreateRequest,
        params: QueryParameters,
        schema_generation: SchemaGeneration,
        is_skip_cache: bool,
    ) -> ShouldTrySelect {
        let (status, params) = match rewrite_for_cache(
            q,
            self.rewrite_params,
            params,
            self.query_status_cache,
            schema_generation,
            ReadKind::AdHoc,
        ) {
            Ok(form) => form,
            Err(error) => {
                warn!(
                    statement = %Sensitive(&q.statement.display(self.dialect)),
                    %error,
                    "This statement could not be rewritten by Readyset",
                );
                return ShouldTrySelect::No {
                    error: Some(error),
                    skip_reason: None,
                };
            }
        };
        let has_deep_cache = matches!(
            status.migration_state,
            MigrationState::Successful(CacheType::Deep)
        );
        let skip_reason = if is_skip_cache {
            if has_deep_cache {
                record_skip_cache(QueryId::from(&*q).to_string(), "deep", "hint");
            }
            Some("hint")
        } else {
            Self::cache_skip_reason(
                self.proxy_state,
                self.write_tracker,
                status.trx_cache_policy,
                "deep",
                has_deep_cache,
                || QueryId::from(&*q).to_string(),
            )
        };
        match skip_reason {
            None => ShouldTrySelect::Yes {
                status,
                params,
                schema_generation,
            },
            Some(reason) => ShouldTrySelect::No {
                error: None,
                skip_reason: has_deep_cache.then_some(reason),
            },
        }
    }

    /// Why this session may not serve a read from a cache with the given transaction policy, or
    /// `None` when it may. Records the skip-cache metric under `cache_type` alongside the reason
    /// it returns.
    ///
    /// The rule is a property of the session -- its [`ProxyState`] and write history -- not of
    /// how a cache stores rows, so deep and shallow reads answer it the same way. Pairing the
    /// decision with the metric here keeps `should_skip_cache_for` and `skip_reason_for` from
    /// ever being asked about different inputs.
    ///
    /// `record_skip` says whether there is a cache here to bypass; `query_id` is only called
    /// when the metric is actually recorded.
    pub(super) fn cache_skip_reason(
        proxy_state: ProxyState,
        write_tracker: &mut SessionWriteTracker,
        trx_cache_policy: TrxCachePolicy,
        cache_type: &'static str,
        record_skip: bool,
        query_id: impl FnOnce() -> String,
    ) -> Option<&'static str> {
        // The caches may lack a write the session was told had committed.
        if write_tracker.write_state == WriteState::Unconfirmed {
            if record_skip {
                record_skip_cache(query_id(), cache_type, "unconfirmed_write");
            }
            return Some("unconfirmed_write");
        }
        let had_write_in_txn = write_tracker.had_write_in_txn(proxy_state);
        let opportunistic_ryw_active = write_tracker.opportunistic_ryw_active();
        if !proxy_state.should_skip_cache_for(
            trx_cache_policy,
            had_write_in_txn,
            opportunistic_ryw_active,
        ) {
            return None;
        }
        let reason = proxy_state.skip_reason_for(
            trx_cache_policy,
            had_write_in_txn,
            opportunistic_ryw_active,
        );
        if record_skip {
            record_skip_cache(query_id(), cache_type, reason);
        }
        Some(reason)
    }
}

/// How a read arrives, which decides how [`rewrite_for_cache`] treats it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReadKind {
    /// An ad-hoc query.
    AdHoc,
    /// An execute of a prepared statement.
    Prepared,
}

/// Rewrites `q` for Readyset into the form whose cache serves it. Returns that form's status and
/// the parameters a read of it takes.
///
/// A query with a literal LIMIT has two forms. The first keeps the LIMIT, and a cache created with
/// that same LIMIT serves it. The second drops the LIMIT, and a cache created with `LIMIT ?`
/// serves it, with the adapter applying the query's own LIMIT to the rows. The first form whose
/// cache exists is used. Both forms are recorded, which is how the views synchronizer finds
/// either cache.
///
/// `kind` picks the form when neither has a cache yet. A prepared statement keeps the LIMIT, since
/// its LIMIT never changes. An ad-hoc read drops it, since the same query arrives with different
/// LIMITs and a cache without the LIMIT serves them all. An ad-hoc read also matches each form
/// against the caches keeping their literals inline.
pub(super) fn rewrite_for_cache(
    q: &mut ViewCreateRequest,
    mut rewrite_params: AdapterRewriteParams,
    params: QueryParameters,
    query_status_cache: &QueryStatusCache,
    schema_generation: SchemaGeneration,
    kind: ReadKind,
) -> ReadySetResult<(QueryStatus, DfQueryParameters)> {
    // The finished form is the shape a cache keeping its literals inline is filed under. On a hit
    // the cache's own form, already finished, takes the read's place.
    let with_inline_literal_cache =
        |q: &mut ViewCreateRequest, params: DfQueryParameters| match (kind == ReadKind::AdHoc)
            .then(|| inline_literal_cache_for(query_status_cache, q, &params))
            .flatten()
        {
            Some((request, params)) => {
                *q = request;
                params
            }
            None => params,
        };
    let served = |status: &QueryStatus| {
        matches!(
            status.migration_state,
            MigrationState::Successful(_) | MigrationState::Inlined(_)
        )
    };

    let mut topk_form = None;
    if rewrite_params.server_supports_topk && has_topk_literal_limit(&q.statement) {
        let mut topk = q.clone();
        match adapter_rewrites::rewrite_for_readyset(
            &mut topk.statement,
            rewrite_params,
            params.clone(),
        ) {
            Ok(params) => {
                let params = with_inline_literal_cache(&mut topk, params);
                let status = query_status_cache.query_status(&topk, schema_generation);
                if served(&status) {
                    *q = topk;
                    return Ok((status, params));
                }
                topk_form = Some((topk, status, params));
            }
            Err(error) => warn!(
                statement = %Sensitive(&q.statement.display(rewrite_params.dialect)),
                %error,
                "This statement could not be rewritten by Readyset",
            ),
        }
        trace!("No TopK cache for query, trying parameterized cache");
        rewrite_params.server_supports_topk = false;
    }

    let params = adapter_rewrites::rewrite_for_readyset(&mut q.statement, rewrite_params, params)?;
    let params = with_inline_literal_cache(q, params);
    let status = query_status_cache.query_status(q, schema_generation);
    match topk_form {
        Some((topk, topk_status, topk_params))
            if kind == ReadKind::Prepared && !served(&status) =>
        {
            *q = topk;
            Ok((topk_status, topk_params))
        }
        _ => Ok((status, params)),
    }
}

/// Helper function to check if a query has literal LIMIT values that could be TopK candidates
pub(super) fn has_topk_literal_limit(statement: &SelectStatement) -> bool {
    statement.limit_clause.is_topk()
        && matches!(
            statement.limit_clause.limit(),
            Some(
                readyset_sql::ast::Literal::Integer(_)
                    | readyset_sql::ast::Literal::UnsignedInteger(_)
            )
        )
}

/// The cache keeping its author's literals inline that a finished read belongs to, if any, and
/// that cache's parameters carrying the read's own values.
///
/// A position a cache holds rejects a read that binds one, so a read spelling nothing out can
/// match nothing.
fn inline_literal_cache_for(
    query_status_cache: &QueryStatusCache,
    shape: &ViewCreateRequest,
    read_params: &DfQueryParameters,
) -> Option<(ViewCreateRequest, DfQueryParameters)> {
    if read_params.slots().inline_positions() == 0
        || !query_status_cache.may_have_inline_literal_caches()
    {
        return None;
    }
    query_status_cache
        .match_inline_literal_cache(&QueryId::from(shape), read_params.slots())
        .map(|(request, cache_params, lookup)| {
            (
                Arc::unwrap_or_clone(request),
                Arc::unwrap_or_clone(cache_params).for_read(read_params, lookup),
            )
        })
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use replication_offset::GtidSet;

    use super::*;

    /// The verdict tracks [`ProxyState::should_skip_cache_for`], the reason tracks
    /// [`ProxyState::skip_reason_for`], and `query_id` is built only when there is a bypassed
    /// cache to report.
    /// After an unconfirmed write every read skips the caches, under any policy, until a later
    /// write is confirmed.
    #[test]
    fn unconfirmed_write_skips_the_caches_until_a_write_is_confirmed() {
        let mut tracker = SessionWriteTracker::new(None);
        let skip = |tracker: &mut SessionWriteTracker, state| {
            SelectRouter::cache_skip_reason(
                state,
                tracker,
                TrxCachePolicy::Always,
                "deep",
                true,
                || "q1".to_string(),
            )
        };

        tracker.on_write_ack(WriteAck::Unconfirmed);
        assert_eq!(
            skip(&mut tracker, ProxyState::Fallback),
            Some("unconfirmed_write")
        );
        tracker.on_start_transaction();
        assert_eq!(
            skip(&mut tracker, ProxyState::InTransaction),
            Some("unconfirmed_write")
        );
        tracker.on_rollback();
        tracker.on_write_ack(WriteAck::NotHeld);
        assert_eq!(
            skip(&mut tracker, ProxyState::Fallback),
            Some("unconfirmed_write")
        );

        tracker.on_write_ack(WriteAck::Applied);
        assert_eq!(skip(&mut tracker, ProxyState::Fallback), None);

        tracker.on_write_ack(WriteAck::Unconfirmed);
        tracker.forget_unconfirmed_write();
        assert_eq!(skip(&mut tracker, ProxyState::Fallback), None);
    }

    /// A write that is not confirmed replaces the read fence of the writes before it.
    #[test]
    fn the_latest_write_decides_the_read_fence() {
        let mut tracker = SessionWriteTracker::new(None);
        let skip = |tracker: &mut SessionWriteTracker, cache_type| {
            SelectRouter::cache_skip_reason(
                ProxyState::Fallback,
                tracker,
                TrxCachePolicy::Always,
                cache_type,
                true,
                || "q1".to_string(),
            )
        };
        let fence = |lsn: i64| WriteState::Fence(WritePosition::Lsn(lsn.into()), LIMIT);
        const LIMIT: Duration = Duration::from_millis(100);

        // A later write that is not confirmed outlasts the fence of an earlier one.
        tracker.set_read_fence(WritePosition::Lsn(0x100.into()), LIMIT);
        tracker.on_write_ack(WriteAck::Unconfirmed);
        assert_eq!(skip(&mut tracker, "deep"), Some("unconfirmed_write"));

        // The fence of a later write has the next deep cache read wait for it instead.
        tracker.set_read_fence(WritePosition::Lsn(0x200.into()), LIMIT);
        assert_eq!(skip(&mut tracker, "deep"), None);
        assert_eq!(tracker.write_state, fence(0x200));

        // A session that stops waiting still has its next read wait for the writes before.
        tracker.forget_unconfirmed_write();
        assert_eq!(tracker.write_state, fence(0x200));
        tracker.on_write_ack(WriteAck::Applied);
        assert_eq!(tracker.write_state, WriteState::Applied);
    }

    /// A fence of GTIDs keeps every write, as a replica can apply them out of order, and one that
    /// grows too large sends reads upstream.
    #[test]
    fn a_read_fence_of_gtids_keeps_every_write() {
        let mut tracker = SessionWriteTracker::new(None);
        let limit = Duration::from_millis(100);
        let gtid = |n: u64| {
            let gtids = GtidSet::parse(&format!("3e11fa47-71ca-11e1-9e33-c80aa9429562:{n}"));
            WritePosition::Gtids(gtids.unwrap())
        };

        // Each write of the session skips one of another session's.
        for n in 0..MAX_FENCE_RANGES as u64 {
            tracker.set_read_fence(gtid(2 * n + 1), limit);
        }
        let WriteState::Fence(fence, _) = &tracker.write_state else {
            panic!("{:?} is not a fence", tracker.write_state);
        };
        assert!(fence.covers(&gtid(1)));
        assert_eq!(fence_ranges(fence), MAX_FENCE_RANGES);

        tracker.set_read_fence(gtid(2 * MAX_FENCE_RANGES as u64 + 1), limit);
        assert_eq!(tracker.write_state, WriteState::Unconfirmed);
    }

    #[test]
    fn cache_skip_reason_reports_the_skip_decision() {
        let mut tracker = SessionWriteTracker::new(None);
        let ids_built = Cell::new(0usize);
        let query_id = || {
            ids_built.set(ids_built.get() + 1);
            "q1".to_string()
        };

        // Fallback outside a transaction serves from the cache under any policy.
        assert_eq!(
            SelectRouter::cache_skip_reason(
                ProxyState::Fallback,
                &mut tracker,
                TrxCachePolicy::Never,
                "deep",
                true,
                query_id,
            ),
            None
        );
        assert_eq!(ids_built.get(), 0, "no metric on the hit path");

        // ProxyAlways skips unless the cache is marked ALWAYS, and reports the skip.
        assert_eq!(
            SelectRouter::cache_skip_reason(
                ProxyState::ProxyAlways,
                &mut tracker,
                TrxCachePolicy::Never,
                "deep",
                true,
                query_id,
            ),
            Some("unsupported_set")
        );
        assert_eq!(ids_built.get(), 1);

        assert_eq!(
            SelectRouter::cache_skip_reason(
                ProxyState::ProxyAlways,
                &mut tracker,
                TrxCachePolicy::Always,
                "deep",
                true,
                query_id,
            ),
            None
        );
        assert_eq!(ids_built.get(), 1);

        // Nothing to bypass: the read is routed upstream, but no metric is recorded.
        assert_eq!(
            SelectRouter::cache_skip_reason(
                ProxyState::ProxyAlways,
                &mut tracker,
                TrxCachePolicy::Never,
                "deep",
                false,
                query_id,
            ),
            Some("unsupported_set")
        );
        assert_eq!(
            ids_built.get(),
            1,
            "record_skip=false must not build the id"
        );
    }

    #[test]
    fn is_autocommit_by_proxy_state() {
        assert!(ProxyState::Never.is_autocommit());
        assert!(ProxyState::Fallback.is_autocommit());
        assert!(ProxyState::InTransaction.is_autocommit());
        assert!(!ProxyState::AutocommitOff.is_autocommit());
        assert!(ProxyState::ProxyAlways.is_autocommit());
    }

    #[test]
    fn in_transaction_or_implicit_by_proxy_state() {
        assert!(!ProxyState::Never.in_transaction_or_implicit());
        assert!(!ProxyState::Fallback.in_transaction_or_implicit());
        assert!(ProxyState::InTransaction.in_transaction_or_implicit());
        assert!(ProxyState::AutocommitOff.in_transaction_or_implicit());
        assert!(!ProxyState::ProxyAlways.in_transaction_or_implicit());
    }

    /// Verify that existing in_transaction() is NOT affected -- it only covers
    /// explicit transactions, not AutocommitOff.
    #[test]
    fn in_transaction_only_covers_explicit() {
        assert!(!ProxyState::Never.in_transaction());
        assert!(!ProxyState::Fallback.in_transaction());
        assert!(ProxyState::InTransaction.in_transaction());
        assert!(!ProxyState::AutocommitOff.in_transaction());
        assert!(!ProxyState::ProxyAlways.in_transaction());
    }

    #[test]
    fn last_write_at_lifecycle() {
        // mark_write() bumps the timestamp; nothing else does.
        let mut tracker = SessionWriteTracker::default();
        assert!(tracker.last_write_at.is_none());
        tracker.mark_write();
        let first = tracker.last_write_at.expect("mark_write must set it");

        // Idempotent in the sense that mark_write() always produces a fresh `Some`.
        std::thread::sleep(Duration::from_millis(2));
        tracker.mark_write();
        let second = tracker.last_write_at.expect("still set");
        assert!(
            second >= first,
            "mark_write must produce a non-decreasing instant"
        );
    }

    #[test]
    fn begin_clears_last_write_at() {
        // INSERT (outside txn); BEGIN; -> field cleared.
        let mut tracker = SessionWriteTracker::default();
        tracker.mark_write();
        assert!(tracker.last_write_at.is_some());
        tracker.on_start_transaction();
        assert!(
            tracker.last_write_at.is_none(),
            "BEGIN must clear pre-txn writes per the design"
        );
    }

    #[test]
    fn commit_refreshes_when_txn_had_writes() {
        // BEGIN; INSERT; COMMIT; -> field refreshed (RYW window applies post-commit).
        let mut tracker = SessionWriteTracker::default();
        tracker.on_start_transaction();
        tracker.mark_write();
        let in_txn = tracker.last_write_at.expect("write inside txn");
        std::thread::sleep(Duration::from_millis(2));
        tracker.on_commit();
        let post_commit = tracker
            .last_write_at
            .expect("COMMIT must keep last_write_at when txn had writes");
        assert!(
            post_commit > in_txn,
            "COMMIT must refresh the timestamp so RYW fires from now"
        );

        // BEGIN; SELECT; COMMIT (no writes); -> field stays None.
        let mut tracker = SessionWriteTracker::default();
        tracker.on_start_transaction();
        tracker.on_commit();
        assert!(
            tracker.last_write_at.is_none(),
            "COMMIT with no writes must leave the field unset"
        );
    }

    #[test]
    fn rollback_always_clears() {
        // BEGIN; INSERT; ROLLBACK; -> field cleared (writes never landed).
        let mut tracker = SessionWriteTracker::default();
        tracker.on_start_transaction();
        tracker.mark_write();
        tracker.on_rollback();
        assert!(tracker.last_write_at.is_none());

        // ROLLBACK without an active txn is a no-op.
        let mut tracker = SessionWriteTracker::default();
        tracker.on_rollback();
        assert!(tracker.last_write_at.is_none());
    }

    #[test]
    fn had_write_in_txn_reflects_writes_since_boundary() {
        // Inside a txn, had_write_in_txn() returns true iff the session wrote since BEGIN.
        let mut tracker = SessionWriteTracker::default();
        tracker.on_start_transaction();
        assert!(!tracker.had_write_in_txn(ProxyState::InTransaction));
        tracker.mark_write();
        assert!(tracker.had_write_in_txn(ProxyState::InTransaction));

        // With autocommit off, COMMIT starts a new transaction with no write.
        tracker.on_commit();
        assert!(!tracker.had_write_in_txn(ProxyState::AutocommitOff));

        // Outside a txn, never true regardless of last_write_at.
        let mut tracker = SessionWriteTracker::default();
        tracker.mark_write();
        assert!(!tracker.had_write_in_txn(ProxyState::Fallback));
        assert!(!tracker.had_write_in_txn(ProxyState::ProxyAlways));
        assert!(!tracker.had_write_in_txn(ProxyState::Never));
    }

    #[test]
    fn take_committed_write_reports_each_commit_once() {
        // Outside a transaction a write commits with its statement.
        let mut tracker = SessionWriteTracker::default();
        assert!(!tracker.take_committed_write(ProxyState::Fallback));
        tracker.mark_write();
        assert!(tracker.take_committed_write(ProxyState::Fallback));
        assert!(!tracker.take_committed_write(ProxyState::Fallback));

        // Inside a transaction a write waits for COMMIT.
        tracker.on_start_transaction();
        tracker.mark_write();
        assert!(!tracker.take_committed_write(ProxyState::InTransaction));
        tracker.on_commit();
        assert!(tracker.take_committed_write(ProxyState::Fallback));
        assert!(!tracker.take_committed_write(ProxyState::Fallback));

        // COMMIT AND CHAIN reports the commit although a new transaction is open.
        tracker.on_start_transaction();
        tracker.mark_write();
        tracker.on_commit();
        tracker.on_start_transaction();
        assert!(tracker.take_committed_write(ProxyState::InTransaction));
    }

    #[test]
    fn take_committed_write_ignores_commits_without_a_write() {
        let mut tracker = SessionWriteTracker::default();
        tracker.on_start_transaction();
        tracker.on_commit();
        assert!(!tracker.take_committed_write(ProxyState::Fallback));

        // A rolled-back write never commits.
        tracker.on_start_transaction();
        tracker.mark_write();
        tracker.on_rollback();
        assert!(!tracker.take_committed_write(ProxyState::Fallback));
    }

    #[test]
    fn possible_write_is_held_and_leaves_reads_alone() {
        let mut tracker = SessionWriteTracker::new(Some(Duration::from_secs(60)));
        tracker.mark_possible_write();
        assert!(!tracker.opportunistic_ryw_active());
        assert!(tracker.take_committed_write(ProxyState::Fallback));

        // Inside a transaction it waits for COMMIT, and a rollback drops it.
        tracker.on_start_transaction();
        tracker.mark_possible_write();
        assert!(!tracker.had_write_in_txn(ProxyState::InTransaction));
        assert!(!tracker.take_committed_write(ProxyState::InTransaction));
        tracker.on_commit();
        assert!(tracker.take_committed_write(ProxyState::Fallback));
        tracker.on_start_transaction();
        tracker.mark_possible_write();
        tracker.on_rollback();
        assert!(!tracker.take_committed_write(ProxyState::Fallback));
    }

    /// A session that proxies every statement stays in `ProxyAlways` across its transactions.
    #[test]
    fn take_committed_write_follows_the_transactions_of_a_proxy_always_session() {
        let state = ProxyState::ProxyAlways;
        let mut tracker = SessionWriteTracker::default();

        // A write after BEGIN waits for COMMIT.
        tracker.on_start_transaction();
        tracker.mark_write();
        assert!(!tracker.take_committed_write(state));
        tracker.on_commit();
        assert!(tracker.take_committed_write(state));

        // With autocommit off, each write waits for the next COMMIT.
        tracker.on_set_autocommit(false);
        for _ in 0..2 {
            tracker.mark_write();
            assert!(!tracker.take_committed_write(state));
            tracker.on_commit();
            assert!(tracker.take_committed_write(state));
        }

        // Turning autocommit back on commits the open transaction.
        tracker.on_start_transaction();
        tracker.mark_write();
        tracker.on_set_autocommit(true);
        assert!(tracker.take_committed_write(state));
        tracker.mark_write();
        assert!(tracker.take_committed_write(state));
    }

    #[test]
    fn session_reset_ends_the_open_transaction() {
        let state = ProxyState::ProxyAlways;
        let mut tracker = SessionWriteTracker::default();
        tracker.on_set_autocommit(false);
        tracker.on_start_transaction();
        tracker.mark_write();
        tracker.on_session_reset();
        // The write was rolled back, and the next one commits with its statement.
        assert!(!tracker.take_committed_write(state));
        tracker.mark_write();
        assert!(tracker.take_committed_write(state));
    }

    #[test]
    fn opportunistic_ryw_disabled_by_default() {
        // No window configured: opportunistic_ryw_active() is always false, even after a write.
        let mut tracker = SessionWriteTracker::default();
        assert!(!tracker.opportunistic_ryw_active());
        tracker.mark_write();
        assert!(!tracker.opportunistic_ryw_active());
    }

    #[test]
    fn opportunistic_ryw_active_within_window() {
        // 1s window: a fresh write keeps opportunistic_ryw_active() true until the deadline elapses.
        let mut tracker = SessionWriteTracker::new(Some(Duration::from_secs(1)));
        assert!(!tracker.opportunistic_ryw_active());
        tracker.mark_write();
        assert!(tracker.opportunistic_ryw_active());
        // Idempotent on the read path: still active a moment later.
        assert!(tracker.opportunistic_ryw_active());
    }

    #[test]
    fn opportunistic_ryw_lazy_clears_when_stale() {
        // Tiny window so we can let it elapse in the test.
        let mut tracker = SessionWriteTracker::new(Some(Duration::from_millis(5)));
        tracker.mark_write();
        assert!(tracker.opportunistic_ryw_active());
        std::thread::sleep(Duration::from_millis(15));
        // First call after expiry returns false and clears the deadline.
        assert!(!tracker.opportunistic_ryw_active());
        // Subsequent calls take the cheap path (no clock read needed semantically).
        assert!(!tracker.opportunistic_ryw_active());
    }

    #[test]
    fn opportunistic_ryw_cleared_on_begin() {
        let mut tracker = SessionWriteTracker::new(Some(Duration::from_secs(60)));
        tracker.mark_write();
        assert!(tracker.opportunistic_ryw_active());
        tracker.on_start_transaction();
        assert!(
            !tracker.opportunistic_ryw_active(),
            "BEGIN must clear RYW so the in-txn rule takes over"
        );
    }

    #[test]
    fn opportunistic_ryw_refreshed_on_commit_when_txn_had_writes() {
        // BEGIN; INSERT; COMMIT -> RYW window fires from the commit.
        let mut tracker = SessionWriteTracker::new(Some(Duration::from_secs(60)));
        tracker.on_start_transaction();
        tracker.mark_write();
        // Inside the txn, RYW is suppressed (BEGIN cleared the deadline; mark_write
        // re-armed it, but in-txn the routing layer ignores it). Verify the deadline
        // is in fact set so on_commit() refreshes rather than clears.
        assert!(tracker.last_write_at.is_some());
        std::thread::sleep(Duration::from_millis(2));
        tracker.on_commit();
        assert!(
            tracker.opportunistic_ryw_active(),
            "COMMIT must keep RYW armed so post-COMMIT reads see their own writes"
        );
    }

    #[test]
    fn opportunistic_ryw_cleared_on_rollback() {
        let mut tracker = SessionWriteTracker::new(Some(Duration::from_secs(60)));
        tracker.on_start_transaction();
        tracker.mark_write();
        tracker.on_rollback();
        assert!(
            !tracker.opportunistic_ryw_active(),
            "ROLLBACK must drop RYW since the writes never landed"
        );
    }

    #[test]
    fn set_autocommit_state_transitions_only() {
        // The state-machine helper handles ProxyState transitions; the timestamp lives
        // separately and is unaffected by autocommit toggles.
        let mut s = ProxyState::InTransaction;
        s.set_autocommit(false);
        assert_eq!(s, ProxyState::AutocommitOff);

        let mut s = ProxyState::AutocommitOff;
        s.set_autocommit(true);
        assert_eq!(s, ProxyState::Fallback);

        let mut s = ProxyState::ProxyAlways;
        s.set_autocommit(false);
        assert_eq!(s, ProxyState::ProxyAlways);

        let mut s = ProxyState::Never;
        s.set_autocommit(false);
        assert_eq!(s, ProxyState::Never);
    }

    #[test]
    fn end_transaction_state_transitions_only() {
        let mut s = ProxyState::InTransaction;
        s.end_transaction();
        assert_eq!(s, ProxyState::Fallback);

        // AutocommitOff stays AutocommitOff (a fresh implicit txn).
        let mut s = ProxyState::AutocommitOff;
        s.end_transaction();
        assert_eq!(s, ProxyState::AutocommitOff);

        let mut s = ProxyState::ProxyAlways;
        s.end_transaction();
        assert_eq!(s, ProxyState::ProxyAlways);
    }

    #[test]
    fn should_skip_cache_for_always_never_skips() {
        for state in [
            ProxyState::Never,
            ProxyState::Fallback,
            ProxyState::ProxyAlways,
            ProxyState::InTransaction,
            ProxyState::AutocommitOff,
        ] {
            for had_write in [false, true] {
                assert!(
                    !state.should_skip_cache_for(TrxCachePolicy::Always, had_write, false),
                    "Always must never be skipped without RYW (state={state:?}, had_write={had_write})"
                );
            }
        }
    }

    #[test]
    fn should_skip_cache_for_outside_transaction() {
        // Fallback is the normal "no transaction" state. Cache should always serve.
        let state = ProxyState::Fallback;
        for had_write in [false, true] {
            assert!(!state.should_skip_cache_for(TrxCachePolicy::Never, had_write, false));
            assert!(!state.should_skip_cache_for(TrxCachePolicy::UntilWrite, had_write, false));
            assert!(!state.should_skip_cache_for(TrxCachePolicy::Always, had_write, false));
        }
    }

    #[test]
    fn should_skip_cache_for_proxy_always_skips_unless_always_policy() {
        let state = ProxyState::ProxyAlways;
        assert!(state.should_skip_cache_for(TrxCachePolicy::Never, false, false));
        assert!(state.should_skip_cache_for(TrxCachePolicy::UntilWrite, false, false));
        assert!(!state.should_skip_cache_for(TrxCachePolicy::Always, false, false));
    }

    #[test]
    fn should_skip_cache_for_in_transaction_until_write() {
        let state = ProxyState::InTransaction;
        // Read-only-so-far transaction: UntilWrite serves from cache, Never skips.
        assert!(state.should_skip_cache_for(TrxCachePolicy::Never, false, false));
        assert!(!state.should_skip_cache_for(TrxCachePolicy::UntilWrite, false, false));
        assert!(!state.should_skip_cache_for(TrxCachePolicy::Always, false, false));

        // After a write: UntilWrite reverts to upstream-only, like Never.
        assert!(state.should_skip_cache_for(TrxCachePolicy::Never, true, false));
        assert!(state.should_skip_cache_for(TrxCachePolicy::UntilWrite, true, false));
        assert!(!state.should_skip_cache_for(TrxCachePolicy::Always, true, false));
    }

    #[test]
    fn should_skip_cache_for_autocommit_off_until_write() {
        let state = ProxyState::AutocommitOff;
        // Implicit transaction with no write yet: UntilWrite serves from cache.
        assert!(state.should_skip_cache_for(TrxCachePolicy::Never, false, false));
        assert!(!state.should_skip_cache_for(TrxCachePolicy::UntilWrite, false, false));
        assert!(!state.should_skip_cache_for(TrxCachePolicy::Always, false, false));

        // After a write in the implicit transaction: skip.
        assert!(state.should_skip_cache_for(TrxCachePolicy::Never, true, false));
        assert!(state.should_skip_cache_for(TrxCachePolicy::UntilWrite, true, false));
        assert!(!state.should_skip_cache_for(TrxCachePolicy::Always, true, false));
    }

    #[test]
    fn should_skip_cache_for_opportunistic_ryw_overrides_every_policy() {
        // RYW is a correctness property; it overrides every per-cache policy when active.
        // BEGIN clears the deadline, so by construction `opportunistic_ryw_active=true` only happens
        // outside any transaction.
        for state in [
            ProxyState::Never,
            ProxyState::Fallback,
            ProxyState::ProxyAlways,
        ] {
            for policy in [
                TrxCachePolicy::Never,
                TrxCachePolicy::UntilWrite,
                TrxCachePolicy::Always,
            ] {
                assert!(
                    state.should_skip_cache_for(policy, false, true),
                    "RYW must override {policy:?} in {state:?}"
                );
            }
        }
    }

    #[test]
    fn skip_reason_for_distinguishes_until_write_after_write() {
        // UntilWrite + had_write: dashboards see "trx_after_write" so the rollout impact on
        // the auto-cache configuration is observable.
        for state in [ProxyState::InTransaction, ProxyState::AutocommitOff] {
            assert_eq!(
                state.skip_reason_for(TrxCachePolicy::UntilWrite, true, false),
                "trx_after_write"
            );
            // No write yet: still "trx" (though this path doesn't actually skip the cache).
            assert_eq!(
                state.skip_reason_for(TrxCachePolicy::UntilWrite, false, false),
                "trx"
            );
            // Never-policy in any txn state stays "trx".
            assert_eq!(
                state.skip_reason_for(TrxCachePolicy::Never, false, false),
                "trx"
            );
            assert_eq!(
                state.skip_reason_for(TrxCachePolicy::Never, true, false),
                "trx"
            );
        }

        // ProxyAlways always wins (over both "trx*" tags).
        assert_eq!(
            ProxyState::ProxyAlways.skip_reason_for(TrxCachePolicy::Never, false, false),
            "unsupported_set"
        );
        assert_eq!(
            ProxyState::ProxyAlways.skip_reason_for(TrxCachePolicy::UntilWrite, false, false),
            "unsupported_set"
        );

        // RYW takes precedence over ProxyAlways and the trx tags.
        assert_eq!(
            ProxyState::Fallback.skip_reason_for(TrxCachePolicy::Always, false, true),
            "opportunistic_ryw"
        );
        assert_eq!(
            ProxyState::ProxyAlways.skip_reason_for(TrxCachePolicy::Never, false, true),
            "opportunistic_ryw"
        );
    }
}
