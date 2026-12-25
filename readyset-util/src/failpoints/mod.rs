//! Failpoints
//!
//! Failpoint name constants for use with the `fail` crate. The constants are always available so
//! that external test binaries (e.g. `ddl-stress`) can reference them when activating failpoints
//! over HTTP. The actual `set_failpoint!` / `fail::fail_point!` instrumentation is gated behind
//! the `failure_injection` feature at each call site.
//!
//! See **[Failure Injection](../docs/src/failure_injection.md)** for much more details.

/// Injects an error in crate::worker::readers::listen()
pub const READ_QUERY: &str = "read-query";
/// Imitates traffic being dropped from upstream
pub const UPSTREAM: &str = "upstream";
/// Imitates a failure during the `handle_action` in replication
pub const REPLICATION_HANDLE_ACTION: &str = "replication-handle-action";
/// Imitates a failure during `PostgresWalConnector::next_action` in replication
pub const POSTGRES_REPLICATION_NEXT_ACTION: &str = "postgres-replication-next-action";
/// Imitates a failure right before we begin snapshotting against a Postgres upstream
pub const POSTGRES_SNAPSHOT_START: &str = "postgres-snapshot-start";
/// Imitates a failure encountered while performing a full resnapshot
pub const POSTGRES_FULL_RESNAPSHOT: &str = "postgres-full-resnapshot";
/// Imitates a failure encountered while performing a partial resnapshot
pub const POSTGRES_PARTIAL_RESNAPSHOT: &str = "postgres-partial-resnapshot";
/// Imitates a failure encountered while snapshotting a table
pub const POSTGRES_SNAPSHOT_TABLE: &str = "postgres-snapshot-table";
/// Imitates a failure right before we invoke `START_REPLICATION` during Postgres replication
pub const POSTGRES_START_REPLICATION: &str = "postgres-start-replication";
/// Imitates a MySQL server refusing the binlog request. The payload names the `host:port` that
/// refuses; other servers are unaffected.
pub const MYSQL_REQUEST_BINLOG: &str = "mysql-request-binlog";
/// Imitates a failure when we go to pull the next event from the WAL during Postgres replication
pub const POSTGRES_NEXT_WAL_EVENT: &str = "postgres-next-wal-event";
/// Imitates a failure in the `NoriaAdapter::start_inner_postgres()` function that happens before we
/// interact with the upstream database
pub const START_INNER_POSTGRES: &str = "start-inner-postgres";
/// Imitate a backwards incompatible deserialization from controller state
pub const LOAD_CONTROLLER_STATE: &str = "load-controller-state";
/// Injects a failpoint at the beginning of DfState::extend_recipe
pub const EXTEND_RECIPE: &str = "extend-recipe";
/// A failpoint at the beginning of the controller's request handling
pub const CONTROLLER_REQUEST: &str = "controller-request";
/// A failpoint at the beginning of the domain's packet handling
pub const HANDLE_PACKET: &str = "handle-packet";
/// A failpoint at the beginning of the reader's packet handling
pub const READER_HANDLE_PACKET: &str = "reader-handle-packet";
/// A failpoint at the beginning of manual compaction for persistent state
pub const PERSISTENT_STATE_COMPACTION: &str = "persistent-state-compaction";
/// A failpoint that opens base tables as if JSON storage had changed since their data was stored
pub const PERSISTENT_STATE_JSON_CHANGE: &str = "persistent-state-json-change";
/// A failpoint at the beginning of starting the controller
pub const START_CONTROLLER: &str = "start-controller";
/// A failpoint at the beginning of starting the worker
pub const START_WORKER: &str = "start-worker";
/// A failpoint at the beginning of the adapter's out-of-band migration handling
pub const ADAPTER_OUT_OF_BAND: &str = "adapter-out-of-band";
/// A failpoint at the beginning of nom-sql's type identifier parsing
pub const PARSE_SQL_TYPE: &str = "parse-sql-type";
/// A failpoint just before dropping tables due to replication errors
pub const IGNORE_TABLE_FAIL_DROPPING_TABLE: &str = "ignore-table-fail-dropping-table";
/// A failpoint just before waiting on a blocking read in the reader
pub const READER_BEFORE_BLOCKING: &str = "reader-before-blocking";
/// A failpoint at the beginning of handling a RequestReaderReplay packet
pub const UPQUERY_START: &str = "upquery-start";
/// Delay application of the next schema catalog update in the adapter's synchronizer
pub const SCHEMA_CATALOG_SYNCHRONIZER_DELAY: &str = "schema-catalog-synchronizer-delay";
/// Injects a failure when the adapter sets the active database (e.g. during MySQL handshake)
pub const SET_DATABASE: &str = "set-database";
/// Force-disconnect the controller events SSE stream mid-session, causing the client to
/// reconnect. The reconnection delivers a snapshot with the latest schema catalog.
pub const CONTROLLER_EVENTS_SSE_DISCONNECT: &str = "controller-events-sse-disconnect";
/// Delay the SSE client before its connection attempt (client side). Uses `fail::eval` with
/// `return(delay_ms)` to extract the delay value and performs a `tokio::time::sleep`. Configure
/// with e.g. `"1*return(15000)"` to delay one connection attempt by 15 seconds.
pub const CONTROLLER_EVENTS_SSE_CONNECT_DELAY: &str = "controller-events-sse-connect-delay";
/// Delay event broadcast on the server side. Uses `fail::eval` with `return(delay_ms)` to
/// extract the delay value and performs a `std::thread::sleep` outside the lock scope. Configure
/// with e.g. `"1*return(3000)"` to delay one broadcast by 3 seconds.
pub const CONTROLLER_EVENTS_SSE_SEND_DELAY: &str = "controller-events-sse-send-delay";
/// Between subscribe and snapshot read in `EventsHandle::subscribe_with_snapshot`.
pub const CONTROLLER_EVENTS_SUBSCRIBE_WINDOW: &str = "controller-events-subscribe-window";
/// A failpoint after processing a row event in MySQL GTID replication.
/// Use with "Nx*off->panic" to crash after N events within a transaction.
pub const MYSQL_GTID_ROW_EVENT: &str = "mysql-gtid-row-event";
/// A failpoint before snapshotting each individual table in MySQL.
pub const MYSQL_SNAPSHOT_TABLE: &str = "mysql-snapshot-table";

/// Failpoint: triggers after OIB snapshot scan completes but before WAL catch-up.
/// Used to test behavior when WAL catch-up fails after a successful scan.
pub const ONLINE_INDEX_BUILD_POST_SCAN: &str = "online-index-build-post-scan";

/// Failpoint: triggers after sidekick->primary transfer but before index activation.
/// Used to test cleanup when activation fails.
pub const ONLINE_INDEX_BUILD_PRE_ACTIVATE: &str = "online-index-build-pre-activate";

/// Failpoint: triggers at the start of build_indices, before any work begins.
/// Used to test immediate failure and cleanup.
pub const ONLINE_INDEX_BUILD_START: &str = "online-index-build-start";

/// Triggers inside the `caching_sha2_password` fast-auth branch, just before
/// the server sends `FAST_AUTH_SUCCESS`. Used to assert that the fast-auth
/// path was (or was not) taken for a given connection.
pub const CACHING_SHA2_FAST_AUTH_SUCCESS: &str = "caching-sha2-fast-auth-success";

/// Triggers at the top of `caching_sha2_password`'s full-auth exchange,
/// before any packet is sent. Used to assert that the full-auth path was
/// (or was not) taken for a given connection.
pub const CACHING_SHA2_FULL_AUTH_BEGIN: &str = "caching-sha2-full-auth-begin";

/// Injects an async sleep into the replication lag reporter's MySQL upstream
/// connect. Uses `fail::eval` with `return(delay_ms)`, e.g. `"1*return(10000)"`
/// to simulate a wedged handshake on the next connect attempt. Used by tests of
/// the connect-timeout bound around `setup_heartbeat_table` and the per-poll
/// MySQL connects in `replicators::replication_lag_reporter`.
pub const REPLICATION_LAG_CONNECT: &str = "replication-lag-connect";

/// Injects an `Err` return from the controller-level
/// `min_persisted_replication_offset` RPC the Postgres replicator uses when
/// computing the next standby status update. With `set_failpoint_return_err!`
/// semantics, the wrapper returns `Err` without ever calling the controller,
/// driving the cache-fallback path in `select_ack_lsn` so end-to-end tests
/// can verify the replicator stays alive across RPC failures.
pub const POSTGRES_MIN_PERSISTED_RPC: &str = "postgres-min-persisted-rpc";

/// Source-domain full-replay chunker, after the snapshot is taken but before any ReplayPiece is
/// sent. Tests hold a reader-migration replay open here so a racing write lands mid-window
/// (REA-6688).
pub const FULL_REPLAY_POST_SNAPSHOT: &str = "full-replay-post-snapshot";

/// Controller domain recovery, before it plans an attempt, while it holds the dataflow state
/// lock. Tests hold recovery here so that a migration waits for it.
pub const DOMAIN_RECOVERY_PLAN: &str = "domain-recovery-plan";

/// Recovery plan application, after placing its domains and before sending their requests.
pub const RECOVERY_PLAN_APPLY: &str = "recovery-plan-apply";
