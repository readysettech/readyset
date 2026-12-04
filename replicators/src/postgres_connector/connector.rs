use std::collections::HashMap;
use std::error::Error;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use database_utils::UpstreamConfig;
#[cfg(feature = "failure_injection")]
use failpoint_macros::set_failpoint;
use futures::FutureExt;
use metrics::histogram;
use pgsql::SimpleQueryMessage;
use postgres_protocol::escape::escape_literal;
use readyset_client::{PersistencePoint, ReadySetHandle, TableOperation};
use readyset_errors::{
    invariant, invariant_eq, set_failpoint_return_err, ReadySetError, ReadySetResult,
};
use readyset_sql::ast::{Relation, SqlIdentifier};
use readyset_sql_parsing::{ParsingConfig, ParsingPreset};
#[cfg(feature = "failure_injection")]
use readyset_util::failpoints;
use readyset_util::select;
use replication_offset::postgres::{CommitLsn, Lsn, PostgresPosition};
use replication_offset::ReplicationOffset;
use tokio_postgres as pgsql;
use tokio_postgres::error::{DbError, SqlState};
use tokio_postgres_rustls::MakeRustlsConnect;
use tracing::{debug, error, info, trace, warn};

use super::ddl_replication::setup_ddl_replication;
use super::wal_reader::{WalEvent, WalReader};
use super::{PUBLICATION_NAME, REPLICATION_SLOT};
use crate::noria_adapter::{Connector, ReplicationAction};
use crate::table_filter::TableFilter;

/// Cap on how long the standby status update will wait for the controller's
/// `min_persisted_replication_offset` RPC.
const MIN_PERSISTED_RPC_TIMEOUT: Duration = Duration::from_secs(5);

/// Returns true if `err` is the PostgreSQL error reported when dropping
/// a replication slot that does not exist on the server.
fn error_is_slot_not_found(err: &ReadySetError, slot_name: &str) -> bool {
    err.to_string()
        .ends_with(&format!("replication slot \"{slot_name}\" does not exist"))
}

/// Per-connector group commit state. Encapsulates the accumulated pending
/// row actions and the window-tracking fields that decide when to flush.
#[derive(Debug)]
struct GroupCommitState {
    /// Maximum number of row events to accumulate in memory before
    /// flushing a batch. Bounds memory usage for large transactions.
    replication_batch_size: usize,
    /// Accumulated row operations for the current batch being built,
    /// keyed by table relation so operations for the same table coalesce
    /// into a single `ReplicationAction::TableAction` at flush time.
    /// Each operation is paired with the upstream replication offset at
    /// which it was logged, so that `handle_table_actions` can filter
    /// already-applied events inside a coalesced batch where the batch's
    /// own position alone is insufficient. See REA-6582.
    pending_actions: HashMap<Relation, Vec<(TableOperation, ReplicationOffset)>>,
    /// Number of row events accumulated in `pending_actions`.
    pending_row_count: usize,
    /// Maximum transactions per group commit batch.
    max_trx: usize,
    /// Duration budget for the group commit window.
    wait: Duration,
    /// Deadline for current group commit window. Set when the first
    /// transaction in a group commits (the "leader").
    deadline: Option<Instant>,
    /// Instant at which the leader transaction of the current group
    /// committed. Stored separately from `deadline` so the metric path
    /// reads it directly instead of computing `deadline - wait`, which
    /// would panic on `Instant - Duration` underflow.
    leader: Option<Instant>,
    /// Number of committed transactions in the current group.
    trx_count: usize,
}

impl GroupCommitState {
    fn new(batch_size: usize, max_trx: usize, wait: Duration) -> Self {
        Self {
            replication_batch_size: batch_size,
            pending_actions: HashMap::new(),
            pending_row_count: 0,
            max_trx,
            wait,
            deadline: None,
            leader: None,
            trx_count: 0,
        }
    }

    /// Accumulate one or more row operations (each paired with the
    /// upstream replication offset where it was logged) into the
    /// pending batch for the given table. Operations for the same table
    /// are appended to the same per-table `Vec`, preserving the order
    /// in which they arrived.
    ///
    /// Returns `true` if the batch has reached `replication_batch_size`
    /// and should be flushed.
    fn accumulate_row(
        &mut self,
        relation: Relation,
        ops: impl IntoIterator<Item = (TableOperation, ReplicationOffset)>,
    ) -> bool {
        let entry = self.pending_actions.entry(relation).or_default();
        let before = entry.len();
        entry.extend(ops);
        self.pending_row_count += entry.len() - before;
        self.pending_row_count >= self.replication_batch_size
    }

    /// Drain the pending action accumulator and return the batch,
    /// constructing one `ReplicationAction::TableAction` per table.
    /// Also emits group commit metrics and resets the window state.
    fn flush(&mut self) -> Vec<ReplicationAction> {
        self.emit_metrics();
        self.pending_row_count = 0;
        self.reset_window();
        self.pending_actions
            .drain()
            .map(|(table, actions)| ReplicationAction::TableAction { table, actions })
            .collect()
    }

    /// Advance group commit state for a newly committed transaction.
    ///
    /// Starts the group commit deadline on the first commit (the
    /// "leader") and increments the transaction counter. Only takes
    /// effect when there are pending row actions to flush.
    fn advance(&mut self) {
        if self.pending_row_count > 0 {
            if self.deadline.is_none() {
                let now = Instant::now();
                self.leader = Some(now);
                self.deadline = Some(now + self.wait);
            }
            self.trx_count += 1;
        }
    }

    /// Check if the group commit batch should be flushed now.
    fn should_flush(&self) -> bool {
        self.wait.is_zero()
            || self.trx_count >= self.max_trx
            || self.pending_row_count >= self.replication_batch_size
    }

    /// Reset the group commit window tracking fields after a flush.
    fn reset_window(&mut self) {
        self.deadline = None;
        self.leader = None;
        self.trx_count = 0;
    }

    /// Emit group commit metrics before flushing.
    fn emit_metrics(&self) {
        if self.trx_count > 0 {
            histogram!(metric::REPLICATOR_GROUP_COMMIT_TXNS).record(self.trx_count as f64);
            if let Some(leader) = self.leader {
                histogram!(metric::REPLICATOR_GROUP_COMMIT_DURATION)
                    .record(leader.elapsed().as_micros() as f64);
            }
        }
    }
}

/// A connector that connects to a PostgreSQL server and starts reading WAL from the "noria"
/// replication slot with the "noria" publication.
///
/// The server must be configured with `wal_level` set to `logical`.
///
/// The connector user must have the following permissions:
/// `REPLICATION` - to be able to create a replication slot.
/// `SELECT` - In order to be able to copy the initial table data, the role used for the replication
/// connection must have the `SELECT` privilege on the published tables (or be a superuser).
/// `CREATE` - To create a publication, the user must have the CREATE privilege in the database. To
/// add tables to a publication, the user must have ownership rights on the table. To create a
/// publication that publishes all tables automatically, the user must be a superuser.
pub struct PostgresWalConnector {
    /// This is the underlying (regular) PostgreSQL client
    client: pgsql::Client,
    /// A tokio task that handles the connection, required by `tokio_postgres` to operate
    connection_handle: tokio::task::JoinHandle<Result<(), pgsql::Error>>,
    /// Reader is a decoder for binlog events
    reader: Option<WalReader>,
    /// Stores an event or error that was read but not handled
    peek: Option<ReadySetResult<WalEvent>>,
    /// If we just want to continue reading the log from a previous point
    next_position: Option<Lsn>,
    /// The replication slot if was created for this connector
    pub(crate) replication_slot: Option<CreatedSlot>,
    /// Whether to log statements received by the connector
    enable_statement_logging: bool,
    /// The time at which we last sent a status update to the upstream database reporting our
    /// current WAL position
    time_last_position_reported: Instant,
    /// When a flush last carried a log position, for the caller to record the replication offset
    /// of the schema and of the tables the flush left alone. `None` until the first one.
    time_last_log_position: Option<Instant>,
    /// Whether committed transactions were flushed since then without a log position.
    log_position_owed: bool,
    /// Whether we are currently in the middle of processing a transaction
    in_transaction: bool,
    /// A handle to the controller
    controller: ReadySetHandle,
    /// The catalog of the replicated relations
    catalog: Option<SqlIdentifier>,
    /// The most recent min-persisted LSN we successfully fetched from the controller. We
    /// re-ack this if a later RPC fails, so a busy base-table domain can't push the
    /// replicator into restart territory just by failing to answer the persistence query.
    last_successful_min_persisted_lsn: Option<Lsn>,
    /// The interval on which we should send status updates to the upstream Postgres instance
    status_update_interval: Duration,
    /// Whether or not we just processed a table error and need to allow mismatched lsns for the
    /// next commit
    had_table_error: bool,
    /// Table Filter
    table_filter: TableFilter,
    /// Parsing mode that determines which parser(s) to use and how to handle conflicts
    parsing_config: ParsingConfig,
    /// The collation that columns with the `default` collation use
    database_collation: String,
    /// Group commit state: accumulated pending row actions plus the
    /// window-tracking fields that decide when to flush.
    group_commit: GroupCommitState,
    /// Position of the last fully-processed COMMIT. Used when flushing
    /// pending row actions from a path where `cur_pos` has been clobbered
    /// to `(T_next.final_lsn, 0)` by the BEGIN of a subsequent transaction
    /// (specifically the `WalEvent::Truncate` and `WalEvent::DdlEvent`
    /// flush-pending-first branches), so the flushed rows carry the
    /// position of the last real COMMIT instead of the sentinel.
    last_committed_pos: Option<PostgresPosition>,
    /// Saved `cur_pos` to restore when the next `next_action` call pops
    /// `peek`. Set whenever we stash an event in `peek` *after* the
    /// in-progress transaction's BEGIN has already clobbered `cur_pos`,
    /// so the next iteration's `cur_pos` reflects the new transaction's
    /// `commit_lsn` rather than the (stale) returned flush position.
    peek_cur_pos: Option<PostgresPosition>,
}

/// The decoded response to `IDENTIFY_SYSTEM`
#[derive(Debug)]
#[allow(dead_code)]
pub(crate) struct ServerIdentity {
    /// The unique system identifier identifying the cluster. This can be used to check that the
    /// base backup used to initialize the standby came from the same cluster.
    pub(crate) id: String,
    /// Current timeline ID. Also useful to check that the standby is consistent with the master.
    pub(crate) timeline: u32,
    /// Current WAL flush location. Useful to get a known location in the write-ahead log where
    /// streaming can start.
    pub(crate) xlogpos: Lsn,
    /// Database connected to or null.
    pub(crate) dbname: String,
}

/// The decoded response to `CREATE_REPLICATION_SLOT`
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct CreatedSlot {
    /// The name of the newly-created replication slot
    pub(crate) slot_name: String,
    /// The WAL location at which the slot became consistent. This is the earliest location
    /// from which streaming can start on this replication slot.
    pub(crate) consistent_point: CommitLsn,
    /// The identifier of the snapshot exported by the command. The snapshot is valid until a
    /// new command is executed on this connection or the replication connection is closed.
    /// Null if the created slot is physical.
    pub(crate) snapshot_name: String,
    /// The name of the output plugin used by the newly-created replication slot.
    /// Null if the created slot is physical.
    pub(crate) output_plugin: String,
}

impl PostgresWalConnector {
    /// Connects to postgres and if needed creates a new replication slot for itself with an
    /// exported snapshot.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn connect<S: AsRef<str>>(
        mut pg_config: pgsql::Config,
        dbname: S,
        catalog: Option<SqlIdentifier>,
        config: &UpstreamConfig,
        next_position: Option<Lsn>,
        tls_connector: MakeRustlsConnect,
        repl_slot_name: &str,
        enable_statement_logging: bool,
        full_resnapshot: bool,
        controller: ReadySetHandle,
        table_filter: TableFilter,
        parsing_preset: ParsingPreset,
    ) -> ReadySetResult<Self> {
        if !config.disable_setup_ddl_replication {
            setup_ddl_replication(pg_config.clone(), tls_connector.clone()).await?;
        }
        pg_config.dbname(dbname.as_ref()).set_replication_database();

        let (client, connection) = pg_config.connect(tls_connector).await.map_err(|e| {
            if let Some(e) = e.source().and_then(|e| e.downcast_ref::<DbError>()) {
                if e.code() == &SqlState::INVALID_AUTHORIZATION_SPECIFICATION {
                    // Can be caused by rds.logical_replication = 0 on RDS.
                    return ReadySetError::ReplicationFailed(format!(
                        "Failed to connect (remember to enable logical replication): {e}"
                    ));
                }
            }
            ReadySetError::ReplicationFailed(format!("Failed to connect: {e}"))
        })?;
        let connection_handle = tokio::spawn(connection);
        let database_collation = super::database_collation(&client).await?;
        let status_update_interval = Duration::from_secs(config.status_update_interval_secs as u64);

        let mut connector = PostgresWalConnector {
            client,
            connection_handle,
            reader: None,
            peek: None,
            next_position,
            replication_slot: None,
            enable_statement_logging,
            // We initialize `time_last_position_reported` to be more than
            // `Self.status_update_interval` seconds ago to ensure that we report our position in
            // the logs the next time we have an opportunity to
            time_last_position_reported: Instant::now()
                - status_update_interval
                - Duration::from_secs(1),
            time_last_log_position: None,
            log_position_owed: false,
            // We'll never start replicating in the middle of a transaction, since Postgres's
            // logical replication protocol only streams whole transactions to us at a time. This
            // means we know that when we first initiate a replication connection to the upstream
            // database, we'll always start replicating outside of a transaction
            in_transaction: false,
            controller,
            catalog,
            last_successful_min_persisted_lsn: None,
            status_update_interval,
            had_table_error: false,
            table_filter,
            parsing_config: parsing_preset.into_config().rate_limit_logging(false),
            database_collation,
            group_commit: GroupCommitState::new(
                config.replication_batch_size,
                config.group_commit_max_trx,
                Duration::from_micros(config.group_commit_wait_us),
            ),
            last_committed_pos: None,
            peek_cur_pos: None,
        };

        if full_resnapshot || next_position.is_none() {
            // If we don't have a consistent replication offset to start replicating from or if we
            // need to perform a full resnapshot, drop and recreate our replication slot.
            //
            // Note that later on, this means we'll need to make sure we resnapshot *all* tables!
            connector
                .create_publication_and_slot(repl_slot_name, config)
                .await?;
        }

        Ok(connector)
    }

    async fn create_publication_and_slot(
        &mut self,
        repl_slot_name: &str,
        config: &UpstreamConfig,
    ) -> ReadySetResult<()> {
        let system = self.identify_system().await?;
        debug!(
            id = %system.id,
            timeline = %system.timeline,
            xlogpos = %system.xlogpos,
            dbname = ?system.dbname
        );

        if !config.disable_create_publication {
            match self.create_publication(PUBLICATION_NAME).await {
                Ok(()) => {
                    // Created a new publication, everything is good
                }
                Err(err)
                    if err.to_string().contains("publication")
                        && err.to_string().contains("already exists") =>
                {
                    // This is an existing publication we are going to use
                }
                Err(err) if err.to_string().contains("permission denied") => {
                    error!("Insufficient permissions to create publication FOR ALL TABLES");
                }
                Err(err) => return Err(err),
            }
        }

        // Drop the existing slot if any
        self.drop_replication_slot(repl_slot_name).await?;

        match self.create_replication_slot(repl_slot_name, false).await {
            Ok(slot) => self.replication_slot = Some(slot), /* Created a new slot, */
            // everything is good
            Err(err)
                if err.to_string().contains("replication slot")
                    && err.to_string().contains("already exists") =>
            {
                // This is an existing slot we will be using
            }
            Err(err) => return Err(err),
        };

        Ok(())
    }

    /// Waits and returns the next WAL event, while monitoring the connection
    /// handle for errors.
    async fn next_event(&mut self) -> ReadySetResult<WalEvent> {
        set_failpoint_return_err!(failpoints::POSTGRES_NEXT_WAL_EVENT);

        let PostgresWalConnector {
            reader,
            connection_handle,
            ..
        } = self;

        if let Some(reader) = reader.as_mut() {
            select! {
                ev = reader.next_event().fuse() => ev,
                err = connection_handle.fuse() => match err {
                    Err(e) => Err(ReadySetError::UpstreamConnectionLost(e.to_string())),
                    Ok(Ok(_)) => unreachable!(), // Unreachable because it runs in infinite loop unless errors
                    Ok(Err(err)) => Err(err.into()),
                }
            }
        } else {
            Err(ReadySetError::ReplicationFailed("Not started".to_string()))
        }
    }

    /// Waits for the next WAL event with a timeout. Returns `Ok(None)` if the
    /// timeout expires before an event arrives.
    async fn next_event_with_timeout(
        &mut self,
        read_timeout: Duration,
    ) -> ReadySetResult<Option<WalEvent>> {
        match tokio::time::timeout(read_timeout, self.next_event()).await {
            Ok(result) => result.map(Some),
            Err(_) => Ok(None),
        }
    }

    /// Thin wrapper around [`GroupCommitState::accumulate_row`] that
    /// assembles the `Relation` in `self.catalog` from the WAL event's schema/table fields
    /// and pairs each operation with `event_pos` (the position of the
    /// WAL event that produced these operations).
    fn accumulate_row(
        &mut self,
        schema: SqlIdentifier,
        table: SqlIdentifier,
        ops: impl IntoIterator<Item = TableOperation>,
        event_pos: ReplicationOffset,
    ) -> bool {
        let relation = Relation::new(Some(schema), table).with_catalog(self.catalog.clone());
        self.group_commit
            .accumulate_row(relation, ops.into_iter().map(|op| (op, event_pos.clone())))
    }

    /// Drain pending row actions. A [`ReplicationAction::LogPosition`] goes with them, for the
    /// caller to persist the replication offset, when `force_log_position` is set and otherwise
    /// once per status update interval, which is as often as a restart or the upstream's WAL
    /// retention needs it.
    fn flush_pending_actions(&mut self, force_log_position: bool) -> Vec<ReplicationAction> {
        let mut actions = self.group_commit.flush();
        let due = self
            .time_last_log_position
            .is_none_or(|at| at.elapsed() > self.status_update_interval);
        if force_log_position || due {
            actions.push(ReplicationAction::LogPosition);
            self.time_last_log_position = Some(Instant::now());
            self.log_position_owed = false;
        } else {
            self.log_position_owed = true;
        }
        actions
    }

    /// Whether the transaction that just committed carried a write marker.
    fn committed_write_marker(&self) -> bool {
        (self.reader.as_ref()).is_some_and(WalReader::has_committed_marker)
    }

    /// Requests the server to identify itself. Server replies with a result set of a single row,
    /// containing four fields:
    ///
    /// * `systemid` (text) - The unique system identifier identifying the cluster. This can be used
    ///   to check that the base backup used to initialize the standby came from the same cluster.
    /// * `timeline` (int4) - Current timeline ID. Also useful to check that the standby is
    ///   consistent with the master.
    /// * `xlogpos` (text) - Current WAL flush location. Useful to get a known location in the
    ///   write-ahead log where streaming can start.
    /// * dbname (text) - Database connected to or null.
    async fn identify_system(&mut self) -> ReadySetResult<ServerIdentity> {
        let [id, timeline_str, xlogpos_str, dbname] =
            self.one_row_query::<4>("IDENTIFY_SYSTEM").await?;

        let timeline: u32 = timeline_str.parse().map_err(|_| {
            ReadySetError::ReplicationFailed("Unable to parse identify system".into())
        })?;
        let xlogpos = xlogpos_str.parse()?;

        Ok(ServerIdentity {
            id,
            timeline,
            xlogpos,
            dbname,
        })
    }

    /// Creates a new `PUBLICATION name FOR ALL TABLES`, to be able to receive WAL on that slot.
    /// The user must have superuser privileges for that to work.
    async fn create_publication(&mut self, name: &str) -> ReadySetResult<()> {
        let query = format!("CREATE PUBLICATION {name} FOR ALL TABLES");
        self.simple_query(&query).await.map_err(|e| {
            ReadySetError::ReplicationFailed(format!("Failed to create publication: {e}"))
        })?;
        Ok(())
    }

    /// Creates a new replication slot on the primary.
    /// The command format for PostgreSQL is as follows:
    ///
    /// `CREATE_REPLICATION_SLOT slot_name [ TEMPORARY ] { PHYSICAL [ RESERVE_WAL ] | LOGICAL
    /// output_plugin [ EXPORT_SNAPSHOT | NOEXPORT_SNAPSHOT | USE_SNAPSHOT ] }`
    ///
    /// We use the following options:
    /// `TEMPORARY` - we only use it for a resnapshotting slot, otherwise we want the slot to
    /// persist when connection to primary is down
    /// `LOGICAL` - we are using logical streaming replication
    /// `pgoutput` - the plugin to use for logical decoding, always available from PG > 10
    /// `EXPORT_SNAPSHOT` -  we want the operation to export a snapshot that can be then used for
    /// snapshotting
    pub(crate) async fn create_replication_slot(
        &mut self,
        name: &str,
        temporary: bool,
    ) -> ReadySetResult<CreatedSlot> {
        info!(slot = name, temporary, "Creating replication slot");
        let query = format!(
            "CREATE_REPLICATION_SLOT {name} {} LOGICAL pgoutput EXPORT_SNAPSHOT",
            if temporary { "TEMPORARY" } else { "" }
        );

        let [slot_name, consistent_point_str, snapshot_name, output_plugin] =
            self.one_row_query::<4>(&query).await.map_err(|e| {
                ReadySetError::ReplicationFailed(format!("Failed to create replication slot: {e}"))
            })?;
        let consistent_point = consistent_point_str.parse()?;

        debug!(
            slot_name,
            %consistent_point, snapshot_name, output_plugin, "Created replication slot"
        );

        Ok(CreatedSlot {
            slot_name,
            consistent_point,
            snapshot_name,
            output_plugin,
        })
    }

    /// Begin replication on the `slot` and `publication`. The `publication` must be present on
    /// the server, and can be created using: `CREATE PUBLICATION publication FOR ALL TABLES;`
    pub(crate) async fn start_replication(
        &mut self,
        slot: &str,
        publication: &str,
        version: u32,
    ) -> ReadySetResult<()> {
        set_failpoint_return_err!(failpoints::POSTGRES_START_REPLICATION);

        // Load the confirmed flush LSN for this replication slot so we can log it before starting
        // replication, and get the WAL status so we can make sure our replication slot is healthy
        let [confirmed_flush_lsn, wal_status] = self
                .one_row_query::<2>(&format!(
                    "SELECT confirmed_flush_lsn, wal_status FROM pg_replication_slots WHERE slot_name = {}",
                    escape_literal(slot),
                ))
                .await?;

        tracing::info!(?confirmed_flush_lsn, ?wal_status);

        if wal_status == "unreserved" {
            // If the WAL status is "unreserved," it means Postgres has marked WAL files we need as
            // being ready for deletion. This happens when the number of WAL files exceeds the
            // `max_slot_wal_keep_size` setting on the upstream database.
            warn!(
                "The upstream database has marked WAL files we need as being ready for deletion. \
                   This usually means we aren't able to replicate changes as fast as they are \
                   occurring. If we don't catch up by the next checkpoint on the Postgres server, \
                   we'll be forced to perform a full resnapshot"
            );
        } else if wal_status == "lost" {
            // If the WAL status is "lost," it means Postgres had to purge WAL entries such that it
            // can no longer replay the events we need based on the last log position we
            // reported
            error!(
                "Our replication slot has become invalidated, so a full resnapshot is necessary"
            );

            return Err(ReadySetError::FullResnapshotNeeded);
        }

        let inner_client = self.client.inner();
        let wal_position = self.next_position.unwrap_or_default();
        let messages_support = if version >= 140000 {
            ", \"messages\" 'true'"
        } else {
            ""
        };

        debug!(%wal_position, %slot, postgres_version = %version, %confirmed_flush_lsn, "Starting replication");

        let query = format!(
            "START_REPLICATION SLOT {slot} LOGICAL {wal_position} (
                \"proto_version\" '1',
                \"publication_names\" '{publication}'
                {messages_support}
            )",
        );

        let query = pgsql::simple_query::encode(inner_client, &query).unwrap();

        let mut wal = inner_client.send(pgsql::connection::RequestMessages::Single(
            pgsql::codec::FrontendMessage::Raw(query),
        ))?;

        // On success, server responds with a CopyBothResponse message, and then starts to stream
        // WAL to the frontend. The messages inside the CopyBothResponse messages are of the
        // same format documented for START_REPLICATION ... PHYSICAL, including two
        // CommandComplete messages. The output plugin associated with the selected slot is
        // used to process the output for streaming.
        match wal.next().await? {
            pgsql::Message::CopyBothResponse(_) => {}
            _ => {
                return Err(ReadySetError::ReplicationFailed(
                    "Unexpected result for replication".into(),
                ))
            }
        }

        self.reader = Some(WalReader::new(wal, self.table_filter.clone()));

        Ok(())
    }

    /// Send a status update to the upstream database, reporting our position in
    /// the WAL as the minimum offset across all the base tables up to which data has been
    /// persisted. If none of the base tables contain unpersisted data, we report the position
    /// passed into this method.
    ///
    /// Sending a standby status update to the upstream database involves "ACKing"
    /// the point in the WAL up to which we've successfully persisted data. This lets
    /// the upstream database know that it can remove all the WAL entries up to this
    /// point.
    ///
    /// The LSNs of events sent to us from Postgres do not monotonically increase
    /// with each event (only the LSNs of COMMITs monotonically increase), so it may seem like a bad
    /// idea to report our position in the WAL as the LSN of an arbitrary event we persisted to a
    /// base table. However, because Postgres's logical replication stream reorders events such that
    /// we receive entire transactions at a time, Postgres will know that when we ack a given LSN,
    /// it just means that we've applied all of the COMMITS up until this point and all of the
    /// events in the current transaction up until this point.
    async fn send_standby_status_update(&mut self, cur_pos: Lsn) -> ReadySetResult<()> {
        use bytes::{BufMut, BytesMut};

        // The difference between UNIX and Postgres epoch
        const J2000_EPOCH_GAP: i64 = 946_684_800_000_000;

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64
            - J2000_EPOCH_GAP;

        // Fetch the controller's view of the min-persisted offset. The controller has to
        // ask each base-table domain, and that request rides the domain's main message
        // queue — so a busy domain (replay, large join) can stall or fail it. That is
        // not a reason to tear down the replicator; if we have a cached value from a
        // prior successful fetch, re-ack it so Postgres doesn't grow WAL retention any
        // more than it already would, and otherwise skip this status update entirely.
        let rpc_result =
            fetch_min_persisted_replication_offset(&mut self.controller, self.catalog.clone())
                .await;
        let (lsn_to_ack, new_cache) =
            select_ack_lsn(rpc_result, cur_pos, self.last_successful_min_persisted_lsn)?;
        self.last_successful_min_persisted_lsn = new_cache;
        let Some(lsn_to_ack) = lsn_to_ack else {
            return Ok(());
        };

        debug!(%lsn_to_ack, "sending status update");

        // Can reply with StandbyStatusUpdate or HotStandbyFeedback
        let mut b = BytesMut::with_capacity(39);
        b.put_u8(b'd'); // Copy data
        b.put_i32(38); // Message length (including this field)
        b.put_u8(b'r'); // Status update

        // LSN of the last event written to disk - we report our current position here because our
        // current position is associated with the last event we wrote to a base table
        cur_pos.put_into(&mut b);

        // LSN of the last event *flushed* to disk - this tells the server that it can remove prior
        // WAL entries for this slot. Each base table has an offset up to which data has been
        // persisted to disk, and we report the minimum of those, since this is the maximum position
        // we can report upstream such that Postgres won't purge WAL files with data we haven't yet
        // persisted
        lsn_to_ack.put_into(&mut b);

        // LSN of the last event applied. In our case, an event that has been flushed has
        // necessarily also been applied (since flushing an event happens *after* applying the
        // event to a base table), so the "flush LSN" and the "apply LSN" will always be the same
        lsn_to_ack.put_into(&mut b);

        b.put_i64(now);
        b.put_u8(0);
        self.client
            .inner()
            .send(pgsql::connection::RequestMessages::Single(
                pgsql::codec::FrontendMessage::Raw(b.freeze()),
            ))?;

        Ok(())
    }

    /// Drops a replication slot, freeing any reserved server-side resources.
    /// If the slot is a logical slot that was created in a database other than the database
    /// the walsender is connected to, this command fails.
    /// Not really needed when `TEMPORARY` slot is Used
    pub(crate) async fn drop_replication_slot(&mut self, name: &str) -> ReadySetResult<()> {
        drop_replication_slot(&mut self.client, name).await?;

        Ok(())
    }

    /// Perform a simple query that expects a singe row in response, check that the response is
    /// indeed one row, and contains exactly `n_cols` columns, then return that row
    async fn one_row_query<const N: usize>(&mut self, query: &str) -> ReadySetResult<[String; N]> {
        let mut rows = self.simple_query(query).await?;

        if rows.len() != 2 {
            return Err(ReadySetError::ReplicationFailed(format!(
                "Incorrect response to query {:?} expected 2 rows, got {}",
                query,
                rows.len()
            )));
        }

        match (rows.remove(0), rows.remove(0)) {
            (SimpleQueryMessage::Row(row), SimpleQueryMessage::CommandComplete(_))
                if row.len() == N =>
            {
                Ok(std::array::from_fn(|i| row.get(i).unwrap().into()))
            }
            _ => Err(ReadySetError::ReplicationFailed(format!(
                "Incorrect response to query {query:?}"
            ))),
        }
    }

    /// Perform a simple query and return the resulting rows
    async fn simple_query(&mut self, query: &str) -> ReadySetResult<Vec<SimpleQueryMessage>> {
        Ok(self.client.simple_query(query).await?)
    }
}

/// Wraps the controller-level `min_persisted_replication_offset` RPC for `catalog` with
/// an explicit timeout so a hung call can't block the replicator.
///
/// Also hosts the [`failpoints::POSTGRES_MIN_PERSISTED_RPC`] failpoint so
/// e2e tests can drive `select_ack_lsn`'s cache-fallback branch without
/// needing an actual controller failure.
async fn fetch_min_persisted_replication_offset(
    controller: &mut ReadySetHandle,
    catalog: Option<SqlIdentifier>,
) -> ReadySetResult<PersistencePoint> {
    set_failpoint_return_err!(failpoints::POSTGRES_MIN_PERSISTED_RPC);
    match tokio::time::timeout(
        MIN_PERSISTED_RPC_TIMEOUT,
        controller.min_persisted_replication_offset(catalog),
    )
    .await
    {
        Ok(result) => result,
        Err(_elapsed) => Err(ReadySetError::RequestTimeoutWithContext(
            "min_persisted_replication_offset".to_string(),
        )),
    }
}

/// Decide what LSN to ack given the controller's `min_persisted_replication_offset`
/// response and the current cached value. Returns `(lsn_to_ack, new_cache)`:
/// `lsn_to_ack == None` means skip the status update entirely.
///
/// Extracted from `send_standby_status_update` so the controller-RPC-vs-cache
/// handshake is testable without a real Postgres connection or controller.
fn select_ack_lsn(
    rpc_result: ReadySetResult<PersistencePoint>,
    cur_pos: Lsn,
    cached: Option<Lsn>,
) -> ReadySetResult<(Option<Lsn>, Option<Lsn>)> {
    match rpc_result {
        Ok(PersistencePoint::Persisted) => Ok((Some(cur_pos), Some(cur_pos))),
        Ok(PersistencePoint::UpTo(offset)) => {
            let lsn = Lsn::try_from(&offset)?;
            Ok((Some(lsn), Some(lsn)))
        }
        Err(e) => {
            // Acking an LSN promises Postgres it may purge WAL up to that point, so a
            // failed RPC must never advance the ack: re-ack the last confirmed frontier
            // if we have one, otherwise skip the update entirely.
            let (lsn_to_ack, new_cache) = match cached {
                Some(cached_lsn) => {
                    warn!(
                        error = %e,
                        cached = %cached_lsn,
                        "min_persisted_replication_offset RPC failed; re-acking last \
                         successful LSN",
                    );
                    (Some(cached_lsn), Some(cached_lsn))
                }
                None => {
                    warn!(
                        error = %e,
                        "min_persisted_replication_offset RPC failed and no cached LSN \
                         is available; skipping standby status update",
                    );
                    (None, None)
                }
            };
            antithesis_sdk::assert_always!(
                lsn_to_ack == cached,
                "min_persisted RPC failure never advances the acked LSN past the \
                 last confirmed frontier",
                &serde_json::json!({
                    "cached": cached.map(|c| c.to_string()),
                    "acked": lsn_to_ack.map(|l| l.to_string()),
                })
            );
            Ok((lsn_to_ack, new_cache))
        }
    }
}

/// Drops a replication slot, freeing any reserved server-side resources.
/// If the slot is a logical slot that was created in a database other than the database
/// the walsender is connected to, this command fails.
/// Not really needed when `TEMPORARY` slot is Used
pub async fn drop_replication_slot(client: &mut pgsql::Client, name: &str) -> ReadySetResult<()> {
    info!(slot = name, "Dropping replication slot if exists");
    // SQL command to drop the replication slot over replication connection
    let formatted_command = format!("DROP_REPLICATION_SLOT {name}");

    let res: ReadySetResult<Vec<pgsql::SimpleQueryMessage>> = client
        .simple_query(&formatted_command)
        .await
        .map_err(ReadySetError::from);

    match res {
        Ok(_) => Ok(()),
        Err(err) if error_is_slot_not_found(&err, name) => {
            debug!(
                slot = name,
                "Replication slot to-drop already doesn't exist"
            );
            Ok(())
        }
        Err(err) => Err(err),
    }
}

/// Return whether a Readyset replication slot exists in the current database.
pub async fn readyset_replication_slot_exists(client: &pgsql::Client) -> ReadySetResult<bool> {
    let messages = client
        .simple_query(&format!(
            "SELECT 1 FROM pg_replication_slots \
             WHERE database = current_database() AND slot_name LIKE '{REPLICATION_SLOT}%'"
        ))
        .await?;
    Ok(messages
        .iter()
        .any(|m| matches!(m, SimpleQueryMessage::Row(_))))
}

pub async fn drop_publication(client: &mut pgsql::Client, name: &str) -> ReadySetResult<()> {
    info!(publication = name, "Dropping publication if exists");
    client
        .simple_query(&format!("DROP PUBLICATION IF EXISTS {name}"))
        .await
        .map_err(ReadySetError::from)
        .map(|_| ())
}

pub async fn drop_readyset_schema(client: &mut pgsql::Client) -> ReadySetResult<()> {
    info!("Dropping readyset schema if exists");
    client
        .simple_query("DROP SCHEMA IF EXISTS readyset CASCADE")
        .await
        .map_err(ReadySetError::from)
        .map(|_| ())
}

impl Drop for PostgresWalConnector {
    fn drop(&mut self) {
        self.connection_handle.abort();
    }
}

/// Whether a group-commit deadline flush should fire now.
///
/// Flushes only at a transaction boundary. Flushing pending (already-committed)
/// rows while a later transaction is open would tag them with that
/// transaction's BEGIN position: its BEGIN clobbers `cur_pos` to
/// `(T_open.final_lsn, 0)`, so the flush records a non-monotonic offset that
/// collides with `T_open`'s real commit position and silently drops the
/// trailing row downstream. Deferring until the open transaction completes
/// flushes at the correct committed position (`cur_pos == last_committed_pos`).
/// See REA-6675.
fn should_deadline_flush(
    deadline_expired: bool,
    pending_row_count: usize,
    in_transaction: bool,
) -> bool {
    deadline_expired && pending_row_count > 0 && !in_transaction
}

/// How long to wait for the next event while nothing is pending: the status update interval, so
/// that an idle stream reports the log position it owes, kept between one second and 30. The
/// lower bound lets a stream idle under an interval of zero.
fn idle_read_timeout(status_update_interval: Duration) -> Duration {
    status_update_interval.clamp(Duration::from_secs(1), Duration::from_secs(30))
}

#[async_trait]
impl Connector for PostgresWalConnector {
    /// Process WAL events and batch them into actions.
    ///
    /// Uses group commit to coalesce multiple consecutive committed
    /// transactions into a single batch, reducing RPC overhead. After the
    /// first transaction in a group commits, a time window is opened to
    /// collect additional committed transactions before flushing.
    async fn next_action(
        &mut self,
        last_pos: &ReplicationOffset,
        until: Option<&ReplicationOffset>,
    ) -> ReadySetResult<(Vec<ReplicationAction>, ReplicationOffset)> {
        set_failpoint_return_err!(failpoints::POSTGRES_REPLICATION_NEXT_ACTION);

        let mut cur_pos = PostgresPosition::try_from(last_pos.clone())?;

        loop {
            // If we have no pending actions, an `until` was passed, and we
            // have reached it, report the log position.
            if self.group_commit.pending_row_count == 0
                && matches!(until, Some(until) if &ReplicationOffset::from(cur_pos) >= until)
            {
                return Ok((vec![ReplicationAction::LogPosition], cur_pos.into()));
            }

            // When a group commit window is active, the deadline drives the
            // read timeout so we flush promptly when no more transactions
            // arrive.
            let read_timeout = match self.group_commit.deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if should_deadline_flush(
                        remaining.is_zero(),
                        self.group_commit.pending_row_count,
                        self.in_transaction,
                    ) {
                        let actions = self.flush_pending_actions(false);
                        return Ok((actions, cur_pos.into()));
                    }
                    // While a later transaction is open we defer the flush, so
                    // an already-expired deadline must not drive a zero read
                    // timeout (which would busy-loop). Wait for the open
                    // transaction's events instead.
                    if self.in_transaction {
                        Duration::from_secs(30)
                    } else {
                        remaining
                    }
                }
                None => idle_read_timeout(self.status_update_interval),
            };

            // Send a status update to the upstream database if the interval
            // has elapsed, reporting the last successfully applied position.
            // Status updates are best-effort: if anything fails, log and move
            // on. We always advance `time_last_position_reported` so we wait
            // the full interval before retrying rather than tight-looping on
            // a transient failure.
            if self.time_last_position_reported.elapsed() > self.status_update_interval {
                match Lsn::try_from(last_pos) {
                    Ok(lsn) => {
                        if let Err(e) = self.send_standby_status_update(lsn).await {
                            warn!(error = %e, "failed to send standby status update");
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "failed to compute LSN for standby status update");
                    }
                }
                self.time_last_position_reported = Instant::now();
            }

            // Get the next buffered event, or read a new one with timeout.
            let mut event = match self.peek.take() {
                Some(buffered) => {
                    // If the peek was stashed from a flush-pending-first
                    // branch (DDL or Truncate that arrived after BEGIN had
                    // already clobbered `cur_pos`), restore the saved
                    // in-transaction `cur_pos` so the peek'd event is
                    // processed in the correct transaction context.
                    if let Some(saved) = self.peek_cur_pos.take() {
                        cur_pos = saved;
                    }
                    buffered
                }
                None => match self.next_event_with_timeout(read_timeout).await {
                    Ok(Some(ev)) => Ok(ev),
                    Ok(None) => {
                        // Timeout expired (treated as a due deadline). Flush only
                        // at a transaction boundary; see `should_deadline_flush`.
                        if should_deadline_flush(
                            true,
                            self.group_commit.pending_row_count,
                            self.in_transaction,
                        ) {
                            let actions = self.flush_pending_actions(false);
                            return Ok((actions, cur_pos.into()));
                        }
                        // The stream went idle after a flush that carried no log position.
                        // Report it now, so that idle tables do not stay behind.
                        if self.log_position_owed
                            && !self.in_transaction
                            && self.group_commit.pending_row_count == 0
                        {
                            let actions = self.flush_pending_actions(true);
                            return Ok((actions, cur_pos.into()));
                        }
                        continue;
                    }
                    Err(e) => Err(e),
                },
            };

            // If the next event is an error but we have pending actions,
            // flush the pending actions before propagating the error.
            // We use `cur_pos` rather than `last_committed_pos` because
            // pending rows may belong to the *current* uncommitted
            // transaction (e.g. when two statements share an implicit
            // transaction via simple_query).  In that case
            // `last_committed_pos` still points at a *prior* transaction
            // whose position has already been recorded by the adapter via
            // `handle_log_position`, so flushing at that position would
            // cause the adapter to skip the data as "already applied".
            // `cur_pos` is always at or after the last accumulated row's
            // LSN, so the data will not be skipped.
            if event.is_err() && self.group_commit.pending_row_count > 0 {
                self.peek = Some(event);
                self.peek_cur_pos = Some(cur_pos);
                let actions = self.flush_pending_actions(true);
                return Ok((actions, cur_pos.into()));
            }

            trace!(?event);
            if self.enable_statement_logging {
                info!(target: "replicator_statement", "{:?}", event);
            }

            // The WAL reader builds the failing table's relation without a catalog.
            if let Err(ReadySetError::TableError { table, .. }) = &mut event {
                table.catalog = self.catalog.clone();
                self.had_table_error = true;
            }

            let event = event?;

            match event {
                WalEvent::DdlEvent { ddl_event, lsn } => {
                    if self.group_commit.pending_row_count > 0 {
                        // Flush pending rows first; the DDL is stashed in
                        // peek and processed on the next call. Return
                        // `last_committed_pos` as the flush position —
                        // `cur_pos` has been clobbered to
                        // `(T_ddl.final_lsn, 0)` by the BEGIN of this DDL
                        // transaction, so using it here would tag the
                        // flushed rows with `lsn = 0`. Stash `cur_pos` so
                        // the peek-pop on the next call can restore the
                        // correct in-transaction state before processing
                        // the DDL event.
                        let flush_pos = self
                            .last_committed_pos
                            .expect("pending rows imply at least one prior COMMIT");
                        self.peek = Some(Ok(WalEvent::DdlEvent { ddl_event, lsn }));
                        self.peek_cur_pos = Some(cur_pos);
                        let actions = self.group_commit.flush();
                        return Ok((actions, flush_pos.into()));
                    }
                    return Ok((
                        vec![ReplicationAction::DdlChange {
                            schema: ddl_event.schema().to_string(),
                            changes: vec![ddl_event.try_into_change(
                                self.parsing_config,
                                &self.database_collation,
                                self.catalog.clone(),
                            )?],
                        }],
                        cur_pos.with_lsn(lsn).into(),
                    ));
                }

                WalEvent::WriteMarker { lsn } => {
                    // A marker vouches for every commit before it, so pending rows go out
                    // first; the marker is stashed in peek and surfaced on the next call.
                    if self.group_commit.pending_row_count > 0 {
                        self.peek = Some(Ok(WalEvent::WriteMarker { lsn }));
                        let actions = self.flush_pending_actions(false);
                        return Ok((actions, cur_pos.into()));
                    }
                    return Ok((vec![ReplicationAction::WriteMarker { lsn }], cur_pos.into()));
                }

                WalEvent::WantsKeepaliveResponse { end } => {
                    // Status updates are best-effort here too — see the
                    // timer-driven path above for the rationale.
                    let lsn = if !self.in_transaction && self.group_commit.pending_row_count == 0 {
                        // No buffered or in-flight actions — safe to report
                        // the keepalive's end LSN as our current position.
                        Ok(end)
                    } else {
                        // We have uncommitted or unflushed actions — report
                        // the last position we actually persisted.
                        Lsn::try_from(last_pos)
                    };
                    match lsn {
                        Ok(lsn) => {
                            if let Err(e) = self.send_standby_status_update(lsn).await {
                                warn!(error = %e, "failed to send keepalive status update");
                            }
                        }
                        Err(e) => {
                            warn!(error = %e, "failed to compute LSN for keepalive status update");
                        }
                    }
                    self.time_last_position_reported = Instant::now();
                }

                WalEvent::Begin { final_lsn } => {
                    invariant!(!self.in_transaction);
                    self.in_transaction = true;
                    cur_pos = PostgresPosition::commit_start(final_lsn);
                }

                WalEvent::Commit { lsn, end_lsn } => {
                    if !self.had_table_error {
                        invariant_eq!(lsn, cur_pos.commit_lsn);
                    }
                    self.had_table_error = false;
                    invariant!(self.in_transaction);
                    self.in_transaction = false;

                    cur_pos = cur_pos.with_lsn(end_lsn);
                    // Record this committed position. The DDL and Truncate
                    // flush-pending-first paths return it as their flush
                    // position, because by that point `cur_pos` has been
                    // clobbered to `(T_next.final_lsn, 0)` by the BEGIN
                    // of the next transaction.
                    self.last_committed_pos = Some(cur_pos);

                    // Group commit: decide whether to flush or coalesce.
                    self.group_commit.advance();

                    // During catchup (until is Some), flush on every commit
                    // to stop precisely at the target position.
                    if until.is_some() || self.group_commit.should_flush() {
                        let last = matches!(until, Some(until) if &ReplicationOffset::from(cur_pos) >= until);
                        let actions = self.flush_pending_actions(last);
                        return Ok((actions, cur_pos.into()));
                    }

                    // Not flushing yet — coalesce with next transaction.
                    debug!(
                        group_commit_trx_count = self.group_commit.trx_count,
                        pending_row_count = self.group_commit.pending_row_count,
                        "group commit: coalescing COMMIT"
                    );
                    if self.group_commit.pending_row_count == 0 {
                        // An empty transaction just reports its position. That of a write
                        // marker reports it as often as a transaction with rows does.
                        let actions = if self.committed_write_marker() {
                            self.flush_pending_actions(false)
                        } else {
                            vec![ReplicationAction::LogPosition]
                        };
                        if !actions.is_empty() {
                            return Ok((actions, cur_pos.into()));
                        }
                    }
                }

                WalEvent::Truncate { mut tables, lsn } => {
                    // Truncate needs its own batch per table so the base
                    // node can see all rows when deleting them. If we have
                    // pending row actions, flush them first. Return
                    // `last_committed_pos` as the flush position —
                    // `cur_pos` has been clobbered to
                    // `(T_trunc.final_lsn, 0)` by the BEGIN of this
                    // truncate transaction, so using it here would tag
                    // the flushed rows with `lsn = 0`. Stash `cur_pos` so
                    // the peek-pop on the next call can restore the
                    // correct in-transaction state before processing the
                    // Truncate event.
                    if self.group_commit.pending_row_count > 0 {
                        let flush_pos = self
                            .last_committed_pos
                            .expect("pending rows imply at least one prior COMMIT");
                        self.peek = Some(Ok(WalEvent::Truncate { tables, lsn }));
                        self.peek_cur_pos = Some(cur_pos);
                        let actions = self.group_commit.flush();
                        return Ok((actions, flush_pos.into()));
                    }

                    let Some((schema, name)) = tables.pop() else {
                        continue;
                    };

                    // Stash remaining tables for the next call
                    if !tables.is_empty() {
                        self.peek = Some(Ok(WalEvent::Truncate { tables, lsn }));
                    }

                    let table = Relation::new(Some(schema.into()), name.into())
                        .with_catalog(self.catalog.clone());
                    cur_pos = cur_pos.with_lsn(lsn);
                    let event_pos: ReplicationOffset = cur_pos.into();
                    return Ok((
                        vec![ReplicationAction::TableAction {
                            table,
                            actions: vec![(TableOperation::Truncate, event_pos.clone())],
                        }],
                        event_pos,
                    ));
                }

                WalEvent::Insert {
                    schema,
                    table,
                    tuple,
                    lsn,
                } => {
                    cur_pos = cur_pos.with_lsn(lsn);
                    let event_pos: ReplicationOffset = cur_pos.into();
                    if self.accumulate_row(
                        schema.into(),
                        table.into(),
                        [TableOperation::Insert(tuple)],
                        event_pos.clone(),
                    ) {
                        let actions = self.group_commit.flush();
                        return Ok((actions, event_pos));
                    }
                }

                WalEvent::DeleteRow {
                    schema,
                    table,
                    tuple,
                    lsn,
                } => {
                    cur_pos = cur_pos.with_lsn(lsn);
                    let event_pos: ReplicationOffset = cur_pos.into();
                    if self.accumulate_row(
                        schema.into(),
                        table.into(),
                        [TableOperation::DeleteRow { row: tuple }],
                        event_pos.clone(),
                    ) {
                        let actions = self.group_commit.flush();
                        return Ok((actions, event_pos));
                    }
                }

                WalEvent::DeleteByKey {
                    schema,
                    table,
                    key,
                    lsn,
                } => {
                    cur_pos = cur_pos.with_lsn(lsn);
                    let event_pos: ReplicationOffset = cur_pos.into();
                    if self.accumulate_row(
                        schema.into(),
                        table.into(),
                        [TableOperation::DeleteByKey { key }],
                        event_pos.clone(),
                    ) {
                        let actions = self.group_commit.flush();
                        return Ok((actions, event_pos));
                    }
                }

                WalEvent::UpdateRow {
                    schema,
                    table,
                    old_tuple,
                    new_tuple,
                    lsn,
                } => {
                    cur_pos = cur_pos.with_lsn(lsn);
                    let event_pos: ReplicationOffset = cur_pos.into();
                    if self.accumulate_row(
                        schema.into(),
                        table.into(),
                        [
                            TableOperation::DeleteRow { row: old_tuple },
                            TableOperation::Insert(new_tuple),
                        ],
                        event_pos.clone(),
                    ) {
                        let actions = self.group_commit.flush();
                        return Ok((actions, event_pos));
                    }
                }

                WalEvent::UpdateByKey {
                    schema,
                    table,
                    key,
                    set,
                    lsn,
                } => {
                    cur_pos = cur_pos.with_lsn(lsn);
                    let event_pos: ReplicationOffset = cur_pos.into();
                    if self.accumulate_row(
                        schema.into(),
                        table.into(),
                        [TableOperation::Update { key, update: set }],
                        event_pos.clone(),
                    ) {
                        let actions = self.group_commit.flush();
                        return Ok((actions, event_pos));
                    }
                }
            }
        }
    }

    fn deny_replication(&mut self, schema: &str, table: &str) {
        self.table_filter.deny_replication(schema, table);
        if let Some(reader) = self.reader.as_mut() {
            reader.deny_replication(schema, table);
        }
    }
}

#[cfg(test)]
mod tests {
    use readyset_data::DfValue;
    use replication_offset::postgres::{CommitLsn, PostgresPosition};

    use super::*;

    fn lsn(n: i64) -> Lsn {
        Lsn::from(n)
    }

    #[test]
    fn idle_read_timeout_follows_the_status_update_interval() {
        let secs = Duration::from_secs;
        assert_eq!(idle_read_timeout(secs(10)), secs(10));
        assert_eq!(idle_read_timeout(secs(60)), secs(30));
        // An interval of zero still has an idle stream wait.
        assert_eq!(idle_read_timeout(Duration::ZERO), secs(1));
    }

    fn offset_at(commit: i64, lsn: i64) -> ReplicationOffset {
        PostgresPosition {
            commit_lsn: CommitLsn::from(commit),
            lsn: Lsn::from(lsn),
        }
        .into()
    }

    fn err() -> ReadySetError {
        ReadySetError::ReplicationFailed("simulated controller RPC failure".into())
    }

    #[test]
    fn ack_lsn_persisted_uses_cur_pos_and_caches_it() {
        let (ack, cache) = select_ack_lsn(Ok(PersistencePoint::Persisted), lsn(42), None).unwrap();
        assert_eq!(ack, Some(lsn(42)));
        assert_eq!(cache, Some(lsn(42)));
    }

    #[test]
    fn ack_lsn_upto_uses_offset_lsn_and_caches_it() {
        let offset = offset_at(100, 75);
        let (ack, cache) =
            select_ack_lsn(Ok(PersistencePoint::UpTo(offset)), lsn(99), None).unwrap();
        assert_eq!(ack, Some(lsn(75)));
        assert_eq!(cache, Some(lsn(75)));
    }

    #[test]
    fn ack_lsn_rpc_error_with_cache_re_acks_cached() {
        let (ack, cache) = select_ack_lsn(Err(err()), lsn(99), Some(lsn(42))).unwrap();
        assert_eq!(ack, Some(lsn(42)));
        assert_eq!(cache, Some(lsn(42)));
    }

    #[test]
    fn ack_lsn_rpc_error_without_cache_skips() {
        let (ack, cache) = select_ack_lsn(Err(err()), lsn(99), None).unwrap();
        assert_eq!(ack, None);
        assert_eq!(cache, None);
    }

    #[test]
    fn ack_lsn_subsequent_success_overwrites_cache() {
        // Simulate: had a cached value from a prior success, now a fresh successful RPC
        // should advance the cache to the newer value.
        let (ack, cache) =
            select_ack_lsn(Ok(PersistencePoint::Persisted), lsn(200), Some(lsn(42))).unwrap();
        assert_eq!(ack, Some(lsn(200)));
        assert_eq!(cache, Some(lsn(200)));
    }

    #[test]
    fn ack_lsn_upto_overwrites_upto_cache() {
        // Realistic timeline: a prior UpTo response cached `offset_a`, the next RPC
        // fails (cache holds), then a fresh UpTo response cached `offset_b` advances
        // past it. This locks the cache-monotonicity assumption that successful
        // responses always replace the cached value rather than min-ing with it.
        let cached = Some(lsn(50));
        let new_offset = offset_at(200, 150);
        let (ack, cache) =
            select_ack_lsn(Ok(PersistencePoint::UpTo(new_offset)), lsn(999), cached).unwrap();
        assert_eq!(ack, Some(lsn(150)));
        assert_eq!(cache, Some(lsn(150)));
    }

    fn relation(name: &str) -> Relation {
        Relation::new(Some("public".into()), SqlIdentifier::from(name))
    }

    /// A plain `TableOperation::Insert` of a single integer paired with
    /// a placeholder replication offset, used so the unit tests don't
    /// have to care about column types or per-event positions.
    fn int_insert(v: i32) -> (TableOperation, ReplicationOffset) {
        let pos: ReplicationOffset =
            replication_offset::postgres::PostgresPosition::default().into();
        (TableOperation::Insert(vec![DfValue::from(v)]), pos)
    }

    /// Extract the inserted integer values from the first `TableAction`
    /// in the given Vec that targets the given table.
    fn insert_values(actions: &[ReplicationAction], table: &Relation) -> Vec<i32> {
        actions
            .iter()
            .find_map(|a| match a {
                ReplicationAction::TableAction { table: t, actions } if t == table => Some(
                    actions
                        .iter()
                        .filter_map(|(op, _)| match op {
                            TableOperation::Insert(row) => i32::try_from(row[0].clone()).ok(),
                            _ => None,
                        })
                        .collect(),
                ),
                _ => None,
            })
            .unwrap_or_default()
    }

    /// Construct a `GroupCommitState` with the given limits and default
    /// empty accumulator. The wait duration is large enough that tests
    /// can treat the time-based flush path as "never fires on its own".
    fn new_state(batch_size: usize, max_trx: usize) -> GroupCommitState {
        GroupCommitState::new(batch_size, max_trx, Duration::from_secs(3600))
    }

    // ── accumulate_row ──────────────────────────────────────────────

    #[test]
    fn accumulate_row_creates_new_entry() {
        let mut state = new_state(100, 20);
        let should_flush = state.accumulate_row(relation("users"), [int_insert(1), int_insert(2)]);

        assert!(!should_flush);
        assert_eq!(state.pending_row_count, 2);
        assert_eq!(state.pending_actions.len(), 1);
        assert_eq!(state.pending_actions[&relation("users")].len(), 2);
    }

    #[test]
    fn accumulate_row_appends_to_existing_table() {
        let mut state = new_state(100, 20);
        state.accumulate_row(relation("users"), [int_insert(1), int_insert(2)]);
        state.accumulate_row(relation("users"), [int_insert(3)]);

        assert_eq!(state.pending_row_count, 3);
        assert_eq!(state.pending_actions.len(), 1);
        assert_eq!(state.pending_actions[&relation("users")].len(), 3);
    }

    #[test]
    fn accumulate_row_separate_tables() {
        let mut state = new_state(100, 20);
        state.accumulate_row(relation("users"), [int_insert(1)]);
        state.accumulate_row(relation("posts"), [int_insert(2)]);

        assert_eq!(state.pending_row_count, 2);
        assert_eq!(state.pending_actions.len(), 2);
    }

    #[test]
    fn accumulate_row_preserves_order_within_table() {
        let mut state = new_state(100, 20);
        state.accumulate_row(relation("users"), [int_insert(10), int_insert(20)]);
        state.accumulate_row(relation("users"), [int_insert(30), int_insert(40)]);

        let actions = state.flush();
        assert_eq!(
            insert_values(&actions, &relation("users")),
            vec![10, 20, 30, 40]
        );
    }

    #[test]
    fn accumulate_row_returns_true_at_exact_batch_size() {
        let mut state = new_state(2, 20);
        // 1 row — under the limit
        assert!(!state.accumulate_row(relation("users"), [int_insert(1)]));
        // 2 rows — exactly at the limit, should signal flush
        assert!(state.accumulate_row(relation("users"), [int_insert(2)]));
    }

    #[test]
    fn accumulate_row_returns_true_past_batch_size() {
        let mut state = new_state(2, 20);
        // Inserting 3 in one shot crosses the limit in a single call
        assert!(state.accumulate_row(
            relation("users"),
            [int_insert(1), int_insert(2), int_insert(3)],
        ));
    }

    // ── flush ───────────────────────────────────────────────────────

    #[test]
    fn flush_drains_and_resets_counters() {
        let mut state = new_state(100, 20);
        state.accumulate_row(relation("users"), [int_insert(1)]);
        state.accumulate_row(relation("posts"), [int_insert(2)]);
        state.advance();

        let actions = state.flush();

        assert_eq!(actions.len(), 2);
        assert_eq!(state.pending_row_count, 0);
        assert!(state.pending_actions.is_empty());
        assert_eq!(state.trx_count, 0);
        assert!(state.deadline.is_none());
        assert!(state.leader.is_none());
    }

    #[test]
    fn flush_with_no_pending_returns_empty() {
        let mut state = new_state(100, 20);
        let actions = state.flush();
        assert!(actions.is_empty());
    }

    #[test]
    fn flush_emits_one_table_action_per_relation() {
        let mut state = new_state(100, 20);
        state.accumulate_row(relation("a"), [int_insert(1), int_insert(2)]);
        state.accumulate_row(relation("b"), [int_insert(3)]);
        state.accumulate_row(relation("a"), [int_insert(4)]);

        let mut actions = state.flush();
        // Order across tables isn't guaranteed by HashMap drain; sort for
        // deterministic comparison.
        actions.sort_by(|x, y| match (x, y) {
            (
                ReplicationAction::TableAction { table: t1, .. },
                ReplicationAction::TableAction { table: t2, .. },
            ) => t1.name.cmp(&t2.name),
            _ => std::cmp::Ordering::Equal,
        });

        assert_eq!(actions.len(), 2);
        assert_eq!(insert_values(&actions, &relation("a")), vec![1, 2, 4]);
        assert_eq!(insert_values(&actions, &relation("b")), vec![3]);
    }

    // ── advance / should_flush / reset_window ──────────────────────

    #[test]
    fn advance_noop_when_no_pending_rows() {
        let mut state = new_state(100, 20);
        state.advance();

        assert_eq!(state.trx_count, 0);
        assert!(state.deadline.is_none());
        assert!(state.leader.is_none());
    }

    #[test]
    fn advance_sets_deadline_on_first_commit() {
        let mut state = new_state(100, 20);
        state.accumulate_row(relation("users"), [int_insert(1)]);
        state.advance();

        assert_eq!(state.trx_count, 1);
        assert!(state.deadline.is_some());
        assert!(state.leader.is_some());
    }

    #[test]
    fn advance_preserves_deadline_on_subsequent_commits() {
        let mut state = new_state(100, 20);
        state.accumulate_row(relation("users"), [int_insert(1)]);
        state.advance();
        let deadline_after_first = state.deadline;
        let leader_after_first = state.leader;

        state.accumulate_row(relation("users"), [int_insert(2)]);
        state.advance();

        assert_eq!(state.trx_count, 2);
        assert_eq!(state.deadline, deadline_after_first);
        assert_eq!(state.leader, leader_after_first);
    }

    #[test]
    fn should_flush_false_when_below_all_limits() {
        let mut state = new_state(100, 20);
        state.accumulate_row(relation("users"), [int_insert(1)]);
        state.advance();
        assert!(!state.should_flush());
    }

    #[test]
    fn should_flush_true_when_trx_count_reaches_max() {
        let mut state = new_state(100, 3);
        for i in 0..3 {
            state.accumulate_row(relation("users"), [int_insert(i)]);
            state.advance();
        }
        assert!(state.should_flush());
    }

    #[test]
    fn should_flush_true_when_row_count_reaches_batch_size() {
        let mut state = new_state(2, 20);
        state.accumulate_row(relation("users"), [int_insert(1), int_insert(2)]);
        state.advance();
        assert!(state.should_flush());
    }

    #[test]
    fn should_flush_true_when_wait_is_zero() {
        let mut state = GroupCommitState::new(100, 20, Duration::ZERO);
        state.accumulate_row(relation("users"), [int_insert(1)]);
        state.advance();
        assert!(state.should_flush());
    }

    #[test]
    fn reset_window_clears_deadline_leader_and_trx_count() {
        let mut state = new_state(100, 20);
        state.accumulate_row(relation("users"), [int_insert(1)]);
        state.advance();
        // Sanity check — advance set everything
        assert!(state.deadline.is_some());
        assert!(state.leader.is_some());
        assert_eq!(state.trx_count, 1);

        state.reset_window();

        assert!(state.deadline.is_none());
        assert!(state.leader.is_none());
        assert_eq!(state.trx_count, 0);
        // `reset_window` is intentionally *not* supposed to clear the
        // accumulated rows — those are only drained by `flush`.
        assert_eq!(state.pending_row_count, 1);
    }
}
