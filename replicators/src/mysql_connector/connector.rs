use core::str;
use std::collections::HashMap;
use std::convert::{TryFrom, TryInto};
use std::fmt::Write as _;
use std::str::FromStr as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use binlog::consts::{BinlogChecksumAlg, EventType};
use failpoint_macros::set_failpoint;
use metrics::{counter, histogram};
use mysql::prelude::Queryable;
use mysql_async as mysql;
use mysql_common::binlog::events::{OptionalMetaExtractor, StatusVarVal, TableMapEvent};
use mysql_common::binlog::jsonb;
use mysql_common::binlog::jsonb::{
    Array, ComplexValue, Large, Object, OpaqueValue, Small, StorageFormat,
};
use mysql_common::binlog::row::BinlogRow;
use mysql_common::binlog::value::BinlogValue;
use mysql_common::collations::{Collation, CollationId};
use mysql_common::constants::ColumnType;
use mysql_common::packets::{
    BinlogDumpFlags, ComBinlogDump, ComBinlogDumpGtid, GnoInterval, Sid, Tag,
};
use mysql_common::{binlog, Value};
use mysql_srv::ColumnFlags;
use readyset_data::encoding::{mysql_character_set_name_to_collation_id, Encoding};
use readyset_decimal::Decimal;
use readyset_sql_parsing::{parse_query_with_config, ParsingConfig, ParsingPreset};
#[cfg(feature = "failure_injection")]
use readyset_util::failpoints;
use tokio::time::timeout;
use tracing::{debug, error, info, trace, warn};

use database_utils::UpstreamConfig;
use readyset_client::recipe::changelist::{Change, IntoChanges as _};
use readyset_client::recipe::ChangeList;
use readyset_client::{Modification, ReadySetHandle, TableOperation};
use readyset_data::{Collation as RsCollation, DfValue, Dialect, TimestampTz};
use readyset_errors::{
    internal, internal_err, replication_failed, replication_failed_err, unsupported_err,
    ReadySetError, ReadySetResult,
};
use readyset_sql::ast::{
    AlterTableStatement, CollationName, ColumnSpecification, CreateTableBody, CreateTableOption,
    CreateTableStatement, NonReplicatedRelation, NotReplicatedReason, Relation, SqlIdentifier,
    SqlQuery, SqlType,
};
use replication_offset::mysql::MySqlPosition;
use replication_offset::{GtidEvent, GtidSet, GtidSource, ReplicationOffset};
use uuid::Uuid;

use crate::mysql_connector::utils::{
    mysql_pad_binary_column, mysql_pad_char_column, write_mysql_json_double,
    write_mysql_json_string,
};
use crate::noria_adapter::{Connector, ReplicationAction};
use crate::table_filter::TableFilter;

use super::utils::get_mysql_version;

const DEFAULT_SERVER_ID: u32 = u32::MAX - 55;
const MAX_POSITION_TIME: u64 = 10;

macro_rules! binlog_err {
    ($connector:expr, $inner:expr) => {
        binlog_err!($connector, None::<&TableMapEvent>, $inner)
    };
    ($connector:expr, $table:expr, $inner:expr) => {{
        let table: Option<&TableMapEvent> = $table;
        let (table_name_msg, tme_msg) = if let Some(tme) = table {
            (
                format!(" for table {}.{}", tme.database_name(), tme.table_name()),
                format!("; {tme:?}"),
            )
        } else {
            ("".to_string(), "".to_string())
        };
        let (gtid_message, offset_str) = match &$connector.replication_offset {
            ReplicationOffset::MySql(pos) => ("".to_string(), format!("{}", pos)),
            ReplicationOffset::Gtid(set) => {
                let pending_msg = if let Some(pending) = set.pending() {
                    format!(" at pending GTID {}", pending)
                } else {
                    "".to_string()
                };
                (pending_msg, format!("GTID:{}", set))
            }
            _ => unreachable!("MySQL connector only uses MySQL offsets"),
        };
        ReadySetError::ReplicationFailed(format!(
            "Binlog error before position {}{}{} at {}:{}:{}: {}{}",
            offset_str,
            gtid_message,
            table_name_msg,
            std::file!(),
            std::line!(),
            std::column!(),
            $inner,
            tme_msg
        ))
    }};
}

/// Wraps the provided operation with error handling using `binlog_err!` macro.
///
/// This convenience macro executes an operation and wraps any generated error with context
/// information about the current binlog position, and returns the error. It should replace usage of
/// the `?` operator in this file.
macro_rules! handle_err {
    ($connector:expr, $op:expr) => {
        match $op {
            Ok(val) => val,
            Err(e) => return Err(binlog_err!($connector, None, e)),
        }
    };
    ($connector:expr, $table:expr, $op:expr) => {
        match $op {
            Ok(val) => val,
            Err(e) => return Err(binlog_err!($connector, Some($table), e)),
        }
    };
}

/// Like `handle_err!`, but wraps the contextualized error as a `TableError` for the event's
/// table, so the caller denies replication for just that table instead of failing replication
/// entirely. Use for errors scoped to one table's data, e.g. row conversion failures.
macro_rules! handle_table_err {
    ($connector:expr, $tme:expr, $op:expr) => {
        match $op {
            Ok(val) => val,
            Err(e) => {
                let tme = $tme;
                let source = Box::new(binlog_err!($connector, Some(tme), e));
                note_table_error_scoped(tme, &source);
                return Err(ReadySetError::TableError {
                    table: Relation::new(Some(tme.database_name().into()), tme.table_name().into()),
                    source,
                });
            }
        }
    };
}

/// Marks for Antithesis coverage that a binlog row error was scoped to a single table's
/// `TableError`. A helper rather than an expansion inside `handle_table_err!` so the assertion
/// has exactly one callsite.
fn note_table_error_scoped(tme: &binlog::events::TableMapEvent<'_>, source: &ReadySetError) {
    antithesis_sdk::assert_reachable!(
        "MySQL binlog row conversion error isolated to a table error",
        &serde_json::json!({
            "schema": tme.database_name(),
            "table": tme.table_name(),
            "error": source.to_string(),
        })
    );
}

type TableMetadata = (Vec<Option<u16>>, Vec<Option<bool>>);

/// A connector that connects to a MySQL server and starts reading binlogs from a given position.
///
/// The server must be configured with `binlog_format` set to `row` and `binlog_row_image` set to
/// `full`.
///
/// The connector user may optionally have the following permissions:
/// * `BACKUP_ADMIN` - (optional) to perform LOCK INSTANCE FOR BACKUP, not available on RDS
/// * `SELECT` - to be able to perform a snapshot
/// * `LOCK TABLES` - this permission is required for table level locks
/// * `SHOW DATABASES` - to see databases for a snapshot
/// * `REPLICATION SLAVE` - to be able to connect and read the binlog
/// * `REPLICATION CLIENT` - to use SHOW MASTER STATUS, SHOW SLAVE STATUS, and SHOW BINARY LOGS;
///
/// The connector must also be assigned a unique `server_id` value
pub(crate) struct MySqlBinlogConnector {
    /// A handle to the Readyset instance; used for retrieving schemas in MySQL 5.7.
    /// See [`MySqlBinlogConnector::table_schemas`].
    noria: ReadySetHandle,
    /// This is the underlying (regular) MySQL connection
    connection: mysql::Conn,
    /// Reader is a decoder for binlog events
    reader: binlog::EventStreamReader,
    /// The binlog "slave" must be assigned a unique `server_id` in the replica topology
    /// if one is not assigned we will use (u32::MAX - 55)
    server_id: Option<u32>,
    /// The binlog "slave" must be assigned a unique `server_uuid` in the replica topology
    /// if one is not assigned we will use a random UUID
    server_uuid: Option<Uuid>,
    /// Tracks the replication offset that Readyset has persisted.
    /// For GTID mode, this contains the GTID set with pending transaction tracking.
    replication_offset: ReplicationOffset,
    /// Whether to log statements received by the connector
    enable_statement_logging: bool,
    /// Timestamp of the last reported position. This is use to ensure we keep the distance
    /// between min/max position as short as possible.
    last_reported_pos_ts: Instant,
    /// Table filter
    table_filter: TableFilter,
    /// `CREATE TABLE` bodies keyed by schema-qualified name, consulted when a table map event
    /// carries no charset for a text column (MySQL 5.7).
    table_schemas: HashMap<Relation, CreateTableBody>,
    /// Parsing mode that determines which parser(s) to use and how to handle conflicts
    parsing_config: ParsingConfig,
    /// Number of row events to skip during crash recovery.
    ///
    /// When resuming from a persisted GTID set with a pending transaction, we need to
    /// skip the row events that were already applied before the crash. This counter is
    /// initialized from the pending GTID's event_index and decremented for each row event
    /// until it reaches 0.
    events_to_skip: u64,
    /// Maximum number of row events to skip during GTID crash recovery within a
    /// single transaction. If the pending event index exceeds this limit,
    /// replication fails assuming corrupt state.
    max_gtid_rows_to_skip: u64,
    /// Maximum number of row events to accumulate in memory before flushing a
    /// batch. This bounds memory usage for large transactions.
    replication_batch_size: usize,
    /// Accumulated row actions for the current transaction being batched.
    /// Keyed by table relation to merge actions for the same table.
    pending_actions: HashMap<Relation, ReplicationAction>,
    /// Number of row events accumulated in `pending_actions`.
    pending_row_count: usize,
    /// Maximum transactions per group commit batch.
    group_commit_max_trx: usize,
    /// Duration budget for the group commit window.
    group_commit_wait: Duration,
    /// Deadline for current group commit window. Set when the first
    /// transaction in a group commits (the "leader").
    group_commit_deadline: Option<Instant>,
    /// Number of committed transactions in the current group.
    group_commit_trx_count: usize,
    /// Action deferred because it arrived while the group commit batch had
    /// pending rows. The pending rows are flushed first and this action is
    /// returned on the next call to `next_action_inner`.
    deferred_action: Option<ReplicationAction>,
    /// Whether the stream is inside a transaction that a BEGIN opened. A statement outside one
    /// is a transaction of its own.
    in_trx: bool,
    /// Whether the upstream appends `.0` to JSON doubles that print as integers (MySQL 8.0+).
    json_double_dot_zero: bool,
}

impl MySqlBinlogConnector {
    /// The binlog replica must be assigned a unique `server_id` in the replica topology
    /// if one is not assigned we will use (u32::MAX - 55)
    fn server_id(&self) -> u32 {
        self.server_id.unwrap_or(DEFAULT_SERVER_ID)
    }

    /// The binlog replica must be assigned a unique `server_uuid` in the replica topology
    /// if one is not assigned we will use a random UUID
    fn server_uuid(&self) -> Uuid {
        self.server_uuid.unwrap_or_else(Uuid::new_v4)
    }

    async fn set_parameters(&mut self) -> mysql::Result<()> {
        // Enabling source to replica heartbeat packets requires manipulation of a knob that is
        // totally undocumented.  Yes, this really is a user variable, not a session variable.
        // The two different ones are for different MySQL versions, but we can set both because
        // setting a non-existent user variable isn't an error.  The timeout is in nanoseconds.
        self.connection
            .query_drop(
                "set @master_heartbeat_period = 1000000000, @source_heartbeat_period = 1000000000",
            )
            .await?;
        Ok(())
    }

    /// In order to request a binlog, we must first register as a replica, and let the primary
    /// know what type of checksum we support (NONE and CRC32 are the options), NONE seems to work
    /// but others use CRC32 🤷‍♂️
    async fn register_as_replica(
        &mut self,
        hostname: Option<String>,
        port: Option<u16>,
        username: Option<String>,
        password: Option<String>,
    ) -> mysql::Result<()> {
        let query = match get_mysql_version(&mut self.connection).await {
            Ok(version) => {
                if version >= 80400 {
                    // MySQL 8.4.0 and above
                    format!(
                        "SET @source_binlog_checksum='CRC32', @replica_uuid='{}'",
                        self.server_uuid()
                    )
                } else {
                    // MySQL 8.3.0 and below
                    format!(
                        "SET @master_binlog_checksum='CRC32', @slave_uuid='{}'",
                        self.server_uuid()
                    )
                }
            }
            Err(err) => {
                return Err(err);
            }
        };
        self.connection.query_drop(query).await?;

        let mut cmd = mysql_common::packets::ComRegisterSlave::new(self.server_id());

        if let Some(ref host) = hostname {
            cmd = cmd.with_hostname(host.as_bytes());
        }

        if let Some(port) = port {
            cmd = cmd.with_port(port);
        }

        if let Some(ref user) = username {
            cmd = cmd.with_user(user.as_bytes());
        }

        if let Some(ref pass) = password {
            cmd = cmd.with_password(pass.as_bytes());
        }

        self.connection.write_command(&cmd).await?;
        // Server will respond with OK.
        self.connection.read_packet().await?;
        Ok(())
    }

    /// After we have registered as a replica, we can request the binlog
    async fn request_binlog(&mut self) -> mysql::Result<()> {
        let server = format!(
            "{}:{}",
            self.connection.opts().ip_or_hostname(),
            self.connection.opts().tcp_port()
        );
        info!(%server, offset = %self.replication_offset, "Starting binlog replication");

        match &self.replication_offset {
            ReplicationOffset::MySql(pos) => {
                if pos.position > u64::from(u32::MAX) {
                    Err(mysql_async::Error::Other(Box::new(
                        ReadySetError::FullResnapshotNeeded,
                    )))?;
                }
                let filename = pos.binlog_file_name().to_string();
                let cmd = ComBinlogDump::new(self.server_id())
                    .with_pos(
                        pos.position
                            .try_into()
                            .expect("Impossible binlog start position. Please re-snapshot."),
                    )
                    .with_filename(filename.as_bytes());

                self.connection.write_command(&cmd).await?;
                self.connection.read_packet().await?;
            }
            ReplicationOffset::Gtid(ref set) => {
                let sids = Self::gtid_set_to_sids(set)
                    .map_err(|e| mysql_async::Error::Other(Box::new(e)))?;
                let cmd = ComBinlogDumpGtid::new(self.server_id())
                    .with_pos(4)
                    .with_sids(sids)
                    .with_flags(BinlogDumpFlags::BINLOG_THROUGH_GTID);

                self.connection.write_command(&cmd).await?;
                self.connection.read_packet().await?;
            }
            _ => unreachable!("MySQL connector only uses MySQL offsets"),
        }
        Ok(())
    }

    /// Mark the current GTID as completed and update the replication offset.
    ///
    /// Called when XID_EVENT (InnoDB commit) or COMMIT is received to finalize the
    /// pending GTID, adding its sequence number to the committed set.
    fn finalize_current_gtid(&mut self) {
        if let Some(set) = self.replication_offset.gtid_set_mut() {
            set.finalize_pending();
        }
        self.in_trx = false;
    }

    /// Clear the pending GTID without finalizing (e.g., on ROLLBACK).
    fn clear_current_gtid(&mut self) {
        if let Some(set) = self.replication_offset.gtid_set_mut() {
            set.clear_pending();
        }
        self.in_trx = false;
    }

    /// Advance the event index of the current GTID (called after each row event).
    ///
    /// This tracks how many row events have been processed within the current transaction.
    /// Used for crash recovery to skip already-applied events on reconnect.
    fn advance_current_gtid_event(&mut self) {
        if let Some(set) = self.replication_offset.gtid_set_mut() {
            if let Some(pending) = set.pending_mut() {
                pending.advance_event();
            }
        }
    }

    /// Set the pending GTID (called when GTID_EVENT is received).
    fn set_current_gtid(&mut self, gtid: GtidEvent) {
        if let Some(set) = self.replication_offset.gtid_set_mut() {
            set.set_pending(gtid);
        }
    }

    /// Check if we should skip the current row event during crash recovery.
    ///
    /// Returns `true` if the event should be skipped (already applied before crash),
    /// `false` if the event should be processed normally.
    fn should_skip_row_event(&mut self) -> bool {
        if self.events_to_skip > 0 {
            self.events_to_skip -= 1;
            trace!(
                remaining = self.events_to_skip,
                "Crash recovery: skipping already-applied row event"
            );
            true
        } else {
            false
        }
    }

    /// Convert a GtidSet into the SID format required by ComBinlogDumpGtid.
    fn gtid_set_to_sids(set: &GtidSet) -> ReadySetResult<Vec<Sid<'_>>> {
        let mut result = Vec::new();

        for (key, ranges) in set.iter() {
            let intervals: Vec<GnoInterval> = ranges
                .iter()
                .map(|range| GnoInterval::new(range.start, range.end + 1))
                .collect();

            let mut sid = Sid::new(*key.server_uuid.as_bytes()).with_intervals(intervals);
            if let Some(ref tag) = key.tag {
                let tag = Tag::new(tag)
                    .map_err(|e| replication_failed_err!("Invalid GTID tag '{}': {}", tag, e))?;
                sid = sid.with_tag(tag);
            }
            result.push(sid);
        }

        Ok(result)
    }

    /// Compute the checksum of the event and compare to the supplied checksum
    fn validate_event_checksum(event: &binlog::events::Event) -> bool {
        if let Ok(Some(BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32)) =
            event.footer().get_checksum_alg()
        {
            if let Some(checksum) = event.checksum() {
                return u32::from_le_bytes(checksum)
                    == event.calc_checksum(BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32);
            }
            return false;
        }

        true
    }

    /// Connect to a given MySQL database and subscribe to the binlog
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn connect<O: Into<mysql::Opts>>(
        noria: ReadySetHandle,
        mysql_opts: O,
        start_offset: ReplicationOffset,
        enable_statement_logging: bool,
        table_filter: TableFilter,
        parsing_preset: ParsingPreset,
        config: &UpstreamConfig,
    ) -> ReadySetResult<Self> {
        let server_id = config
            .replication_server_id
            .as_ref()
            .map(|id| id.0.parse::<u32>())
            .transpose()
            .map_err(|_| {
                replication_failed_err!(
                    "{} is an invalid server id--it must be a valid u32.",
                    config.replication_server_id.clone().unwrap()
                )
            })?;

        if matches!(start_offset, ReplicationOffset::Postgres(_)) {
            replication_failed!("Unsupported replication offset for MySQL: {start_offset:?}");
        }

        let mut connection = mysql::Conn::new(mysql_opts).await?;
        let json_double_dot_zero = get_mysql_version(&mut connection).await? >= 80000;
        let mut connector = MySqlBinlogConnector {
            noria,
            connection,
            reader: binlog::EventStreamReader::new(binlog::consts::BinlogVersion::Version4),
            server_id,
            server_uuid: config.replication_server_uuid,
            replication_offset: start_offset,
            enable_statement_logging,
            last_reported_pos_ts: Instant::now() - Duration::from_secs(MAX_POSITION_TIME),
            table_filter,
            table_schemas: Default::default(),
            parsing_config: parsing_preset.into_config().rate_limit_logging(false),
            events_to_skip: 0,
            max_gtid_rows_to_skip: config.max_gtid_rows_to_skip,
            replication_batch_size: config.replication_batch_size,
            pending_actions: HashMap::new(),
            pending_row_count: 0,
            group_commit_max_trx: config.group_commit_max_trx,
            group_commit_wait: Duration::from_micros(config.group_commit_wait_us),
            group_commit_deadline: None,
            group_commit_trx_count: 0,
            deferred_action: None,
            in_trx: false,
            json_double_dot_zero,
        };

        // Crash recovery: if we have a pending GTID, skip the events that were
        // already applied before the crash.
        if let ReplicationOffset::Gtid(set) = &connector.replication_offset {
            if let Some(pending) = set.pending() {
                if pending.event_index() > connector.max_gtid_rows_to_skip {
                    replication_failed!(
                        "Pending GTID {} has unreasonable event_index {} \
                         (max {}). Increase --max-gtid-rows-to-skip if the \
                         upstream transaction legitimately has more row events, \
                         otherwise the persisted state may be corrupt",
                        pending,
                        pending.event_index(),
                        connector.max_gtid_rows_to_skip,
                    );
                }
                info!(
                    pending_gtid = %pending,
                    events_to_skip = pending.event_index(),
                    "Crash recovery: will skip already-applied events"
                );
                connector.events_to_skip = pending.event_index();
            }
        }

        connector.set_parameters().await?;

        connector
            .register_as_replica(
                config.replica_report_host.clone(),
                config.replica_report_port,
                config.replica_report_user.clone(),
                config.replica_report_password.as_ref().map(|p| p.0.clone()),
            )
            .await?;
        #[cfg(feature = "failure_injection")]
        {
            let opts = connector.connection.opts();
            let server = format!("{}:{}", opts.ip_or_hostname(), opts.tcp_port());
            if fail::eval(failpoints::MYSQL_REQUEST_BINLOG, |refusing| refusing)
                .flatten()
                .is_some_and(|refusing| refusing == server)
            {
                return Err(ReadySetError::ReplicationFailed(format!(
                    "{server} refused the binlog request"
                )));
            }
        }
        let binlog_request = connector.request_binlog().await;
        match binlog_request {
            Ok(()) => (),
            Err(mysql_async::Error::Server(ref err))
                if mysql_srv::ErrorKind::from(err.code)
                    == mysql_srv::ErrorKind::ER_MASTER_FATAL_ERROR_READING_BINLOG =>
            {
                // Requested binlog is not available, we need to re-snapshot
                error!(error = %err, "Failed to request binlog");
                return Err(ReadySetError::FullResnapshotNeeded);
            }
            Err(mysql_async::Error::Other(ref err))
                if err.downcast_ref::<ReadySetError>()
                    == Some(&ReadySetError::FullResnapshotNeeded) =>
            {
                error!(error = %err, "Failed to request binlog");
                return Err(ReadySetError::FullResnapshotNeeded);
            }
            Err(err) => {
                internal!("Failed to request binlog: {err}")
            }
        }
        Ok(connector)
    }

    /// Get the next raw binlog event
    async fn next_event(&mut self) -> ReadySetResult<binlog::events::Event> {
        let packet = handle_err!(self, self.connection.read_packet().await);
        if let Some(first_byte) = packet.first() {
            // We should only see EOF/(254) if the mysql upstream has gone away or the
            // NON_BLOCKING SQL flag is set,
            // otherwise the first byte should always be 0
            if *first_byte != 0 && *first_byte != 254 {
                return Err(binlog_err!(
                    self,
                    None,
                    format!("Received invalid first byte ({first_byte}) from MySQL server")
                ));
            } else if *first_byte == 254 {
                return Err(binlog_err!(
                    self,
                    None,
                    format!("Received EOF ({first_byte}) from MySQL server")
                ));
            }
        }
        let event = handle_err!(self, self.reader.read(&packet[1..])).unwrap();
        // TODO: definitely should never fail a CRC check, but what to do if we do?
        assert!(Self::validate_event_checksum(&event));
        Ok(event)
    }

    /// Maps partial binlog row values to their correct positions in a full row vector.
    ///
    /// When binlog row is partial (minimal row), we receive a binlog row with only
    /// the columns that have been set, like `(col1, col2, col3, col4)`, might come as
    /// `col[2,4] / val [x, y]`. This function maps the values to their correct positions
    /// in the row and leave a [`DfValue::Default`] for the rest. The replacement of the
    /// default values is done at [`DfValue::maybe_apply_default`].
    ///
    /// # Arguments
    /// * `row_data` - The binlog row data containing partial column information
    /// * `columns` - Table map column index of each value in `row_data`, in image order
    /// * `tme` - Table map event containing table metadata
    ///
    /// # Returns
    /// A vector of DfValues with values mapped to their correct positions and defaults elsewhere
    fn map_partial_binlog_row_insert(
        &self,
        row_data: &BinlogRow,
        columns: &[usize],
        tme: &binlog::events::TableMapEvent<'static>,
        collation_vec: &[Option<u16>],
        signedness_vec: &[Option<bool>],
    ) -> ReadySetResult<Vec<DfValue>> {
        let values = handle_table_err!(
            self,
            tme,
            binlog_row_to_noria_row(
                row_data,
                columns,
                tme,
                collation_vec,
                signedness_vec,
                self.json_double_dot_zero,
            )
        );
        let mut row = vec![DfValue::Default; tme.columns_count() as usize];
        for (&idx, value) in columns.iter().zip(values) {
            row[idx] = value;
        }
        Ok(row)
    }

    /// Process a single binlog `ROTATE_EVENT`.
    /// This occurs when someone issues a `FLUSH LOGS` statement or the current binary
    /// log file becomes too large. The maximum size is
    /// determined by `max_binlog_size`.
    /// # Arguments
    ///
    /// * `rotate_event` - the rotate event to process
    async fn process_event_rotate(
        &mut self,
        rotate_event: binlog::events::RotateEvent<'_>,
    ) -> ReadySetResult<ReplicationAction> {
        if self.enable_statement_logging {
            info!(target: "replicator_statement", "{:?}", rotate_event);
        }

        // In GTID mode, position tracking is handled by GTIDs, not file offsets.
        // Rotate events still fire but are irrelevant for our position tracking.
        if self.replication_offset.is_gtid() {
            return Ok(ReplicationAction::Empty);
        }

        let rotate_position = handle_err!(
            self,
            MySqlPosition::from_file_name_and_position(
                rotate_event.name().to_string(),
                rotate_event.position(),
            )
        );

        // We are on this binlog already, no need to do anything
        let current_pos = self.replication_offset.mysql_position()?;
        if current_pos.binlog_file_suffix == rotate_position.binlog_file_suffix
            && current_pos.position == 0
        {
            return Ok(ReplicationAction::Empty);
        }

        self.replication_offset = ReplicationOffset::MySql(rotate_position);

        Ok(ReplicationAction::LogPosition)
    }

    /// Process a single binlog WRITE_ROWS_EVENT.
    /// This occurs when someone issues a INSERT INTO statement.
    ///
    /// # Arguments
    ///
    /// * `wr_event` - the write rows event to process
    async fn process_event_write_rows(
        &mut self,
        wr_event: binlog::events::WriteRowsEvent<'_>,
    ) -> ReadySetResult<ReplicationAction> {
        if self.enable_statement_logging {
            info!(target: "replicator_statement", "{:?}", wr_event);
        }
        // Retrieve the corresponding TABLE_MAP_EVENT, charset and signedness metadata
        let table_id = wr_event.table_id();
        let tme = handle_err!(
            self,
            self.reader
                .get_tme(table_id)
                .ok_or_else(|| format!("TME not found for table ID {table_id}"))
        );

        if !self
            .table_filter
            .should_be_processed(tme.database_name().as_ref(), tme.table_name().as_ref())
        {
            return Ok(ReplicationAction::Empty);
        }

        let (collation_vec, signedness_vec) = handle_err!(
            self,
            Self::get_table_metadata(&mut self.noria, &mut self.table_schemas, tme).await
        );

        let columns: Vec<usize> = wr_event.columns_after_image().iter_ones().collect();
        let mut inserted_rows = Vec::new();
        for row in wr_event.rows(tme) {
            let row = handle_err!(self, tme, &row);
            let row_data = handle_err!(
                self,
                tme,
                row.1.as_ref().ok_or("Missing data in WRITE_ROWS_EVENT")
            );
            inserted_rows.push(TableOperation::Insert(self.map_partial_binlog_row_insert(
                row_data,
                &columns,
                tme,
                &collation_vec,
                &signedness_vec,
            )?));
        }

        if inserted_rows.is_empty() {
            inserted_rows.push(TableOperation::Insert(vec![
                DfValue::Default;
                tme.columns_count() as usize
            ]));
        }

        let table = Relation::new(Some(tme.database_name().into()), tme.table_name().into());

        // All rows in a single WRITE_ROWS_EVENT share the outer binlog
        // event's position. We tag with the *post-event* offset so the
        // per-op already-applied filter correctly compares row N's
        // position against the table offset — see `post_event_offset`.
        let event_pos = self.post_event_offset();
        Ok(ReplicationAction::TableAction {
            table,
            actions: inserted_rows
                .into_iter()
                .map(|op| (op, event_pos.clone()))
                .collect(),
        })
    }

    /// Process a single row update, handling both full and partial row updates
    ///
    /// # Arguments
    /// * `tme` - Table map event containing table metadata and column information
    /// * `row` - A tuple containing optional before and after row images
    /// * `columns` - Table map column indices of the before and after images' values
    ///
    /// # Returns
    /// * `mysql::Result<Vec<TableOperation>>` - A vector of table operations (Delete+Insert for full updates, Update for partial)
    fn process_update_row(
        &self,
        tme: &binlog::events::TableMapEvent<'static>,
        row: &(Option<BinlogRow>, Option<BinlogRow>),
        columns: (&[usize], &[usize]),
        collation_vec: &[Option<u16>],
        signedness_vec: &[Option<bool>],
    ) -> ReadySetResult<Vec<TableOperation>> {
        let (before_image, after_image) =
            self.get_before_after_images(tme, row, columns, collation_vec, signedness_vec)?;
        let (_, after_columns) = columns;

        if before_image.len() == tme.columns_count() as usize {
            let after_image = if after_image.len() == tme.columns_count() as usize {
                after_image
            } else {
                let update = self.create_partial_update(tme, after_columns, after_image);
                // iterate over update, each row that has a modification::set, replace the value in the before_image with the new value
                before_image
                    .iter()
                    .zip(update.iter())
                    .map(|(before, update)| {
                        if let Modification::Set(value) = update {
                            value
                        } else {
                            before
                        }
                    })
                    .cloned()
                    .collect()
            };
            // Full row update - convert to delete + insert
            Ok(vec![
                TableOperation::DeleteRow { row: before_image },
                TableOperation::Insert(after_image),
            ])
        } else {
            // Partial row update
            let update = self.create_partial_update(tme, after_columns, after_image);
            Ok(vec![TableOperation::Update {
                key: before_image,
                update,
            }])
        }
    }

    /// Extract before and after images from a row update
    ///
    /// # Arguments
    /// * `tme` - Table map event containing table metadata
    /// * `row` - A tuple containing optional before and after row images
    /// * `columns` - Table map column indices of the before and after images' values
    ///
    /// # Returns
    /// * `mysql::Result<(Vec<DfValue>, Vec<DfValue>)>` - A tuple of (before_image, after_image) as DfValue vectors
    ///
    /// # Errors
    /// Returns an error if either the before or after image is missing or cannot be converted
    fn get_before_after_images(
        &self,
        tme: &binlog::events::TableMapEvent<'static>,
        row: &(Option<BinlogRow>, Option<BinlogRow>),
        (before_columns, after_columns): (&[usize], &[usize]),
        collation_vec: &[Option<u16>],
        signedness_vec: &[Option<bool>],
    ) -> ReadySetResult<(Vec<DfValue>, Vec<DfValue>)> {
        let before_row = handle_err!(
            self,
            tme,
            row.0
                .as_ref()
                .ok_or("Missing UPDATE_ROWS_EVENT before image")
        );
        let before_image = handle_table_err!(
            self,
            tme,
            binlog_row_to_noria_row(
                before_row,
                before_columns,
                tme,
                collation_vec,
                signedness_vec,
                self.json_double_dot_zero,
            )
        );

        let after_row = handle_err!(
            self,
            tme,
            row.1
                .as_ref()
                .ok_or("Missing UPDATE_ROWS_EVENT after image")
        );
        let after_image = handle_table_err!(
            self,
            tme,
            binlog_row_to_noria_row(
                after_row,
                after_columns,
                tme,
                collation_vec,
                signedness_vec,
                self.json_double_dot_zero,
            )
        );

        Ok((before_image, after_image))
    }

    /// Create a partial update modification vector
    ///
    /// # Arguments
    /// * `tme` - Table map event containing table metadata
    /// * `after_columns` - Table map column index of each value in `after_image`
    /// * `after_image` - Vector of DfValues representing the new values
    ///
    /// # Returns
    /// * `Vec<Modification>` - A vector of modifications to be applied
    fn create_partial_update(
        &self,
        tme: &binlog::events::TableMapEvent<'static>,
        after_columns: &[usize],
        after_image: Vec<DfValue>,
    ) -> Vec<Modification> {
        let mut update = vec![Modification::None; tme.columns_count() as usize];
        for (&idx, value) in after_columns.iter().zip(after_image) {
            update[idx] = Modification::Set(value);
        }
        update
    }

    /// Process a single binlog UPDATE_ROWS_EVENT
    ///
    /// # Arguments
    /// * `ur_event` - The update rows event to process
    ///
    /// # Returns
    /// * `mysql::Result<ReplicationAction>` - The resulting replication action
    ///   - `ReplicationAction::Empty` if the table should not be processed
    ///   - `ReplicationAction::TableAction` containing the table operations otherwise
    ///
    /// # Errors
    /// Returns an error if:
    /// - The table map event is not found
    /// - Row processing fails
    /// - Data conversion fails
    async fn process_event_update_rows(
        &mut self,
        ur_event: binlog::events::UpdateRowsEvent<'_>,
    ) -> ReadySetResult<ReplicationAction> {
        if self.enable_statement_logging {
            info!(target: "replicator_statement", "{:?}", ur_event);
        }

        // Retrieve the corresponding TABLE_MAP_EVENT, charset and signedness metadata
        let table_id = ur_event.table_id();
        let tme = handle_err!(
            self,
            self.reader
                .get_tme(table_id)
                .ok_or_else(|| format!("TME not found for table ID {table_id}"))
        );

        if !self
            .table_filter
            .should_be_processed(tme.database_name().as_ref(), tme.table_name().as_ref())
        {
            return Ok(ReplicationAction::Empty);
        }

        let (collation_vec, signedness_vec) = handle_err!(
            self,
            Self::get_table_metadata(&mut self.noria, &mut self.table_schemas, tme).await
        );

        let before_columns: Vec<usize> = ur_event.columns_before_image().iter_ones().collect();
        let after_columns: Vec<usize> = ur_event.columns_after_image().iter_ones().collect();
        let mut updated_rows = Vec::with_capacity(ur_event.rows(tme).count());
        // Process each row update
        for row in ur_event.rows(tme) {
            let row = handle_err!(self, tme, &row);
            let row_ops = self.process_update_row(
                tme,
                row,
                (&before_columns, &after_columns),
                &collation_vec,
                &signedness_vec,
            )?;
            updated_rows.extend(row_ops);
        }

        let table = Relation::new(Some(tme.database_name().into()), tme.table_name().into());

        // All rows in a single UPDATE_ROWS_EVENT share the outer binlog
        // event's position. See `post_event_offset` for why we use the
        // post-event variant rather than `current_offset`.
        let event_pos = self.post_event_offset();
        Ok(ReplicationAction::TableAction {
            table,
            actions: updated_rows
                .into_iter()
                .map(|op| (op, event_pos.clone()))
                .collect(),
        })
    }

    /// Process a single binlog DELETE_ROWS_EVENT.
    /// This occurs when someone issues a `DELETE` statement.
    ///
    /// # Arguments
    ///
    /// * `dr_event` - the delete rows event to process
    async fn process_event_delete_rows(
        &mut self,
        dr_event: binlog::events::DeleteRowsEvent<'_>,
    ) -> ReadySetResult<ReplicationAction> {
        if self.enable_statement_logging {
            info!(target: "replicator_statement", "{:?}", dr_event);
        }
        // Retrieve the corresponding TABLE_MAP_EVENT, charset and signedness metadata
        let table_id = dr_event.table_id();
        let tme = handle_err!(
            self,
            self.reader
                .get_tme(table_id)
                .ok_or_else(|| format!("TME not found for table ID {table_id}"))
        );

        if !self
            .table_filter
            .should_be_processed(tme.database_name().as_ref(), tme.table_name().as_ref())
        {
            return Ok(ReplicationAction::Empty);
        }

        let (collation_vec, signedness_vec) = handle_err!(
            self,
            Self::get_table_metadata(&mut self.noria, &mut self.table_schemas, tme).await
        );

        let columns: Vec<usize> = dr_event.columns_before_image().iter_ones().collect();
        let mut deleted_rows = Vec::new();
        for row in dr_event.rows(tme) {
            // For each row in the event we produce a vector of ReadySet types that
            // represent that row
            let row = handle_err!(self, tme, row);
            let before_row =
                handle_err!(self, tme, row.0.ok_or("Missing data in DELETE_ROWS_EVENT"));
            let before_row_image = handle_table_err!(
                self,
                tme,
                binlog_row_to_noria_row(
                    &before_row,
                    &columns,
                    tme,
                    &collation_vec,
                    &signedness_vec,
                    self.json_double_dot_zero,
                )
            );

            // Partial Row, Before row image is the PKE
            if tme.columns_count() != before_row_image.len() as u64 {
                deleted_rows.push(TableOperation::DeleteByKey {
                    key: before_row_image,
                });
            } else {
                deleted_rows.push(TableOperation::DeleteRow {
                    row: before_row_image,
                });
            }
        }

        let table = Relation::new(Some(tme.database_name().into()), tme.table_name().into());

        // All rows in a single DELETE_ROWS_EVENT share the outer binlog
        // event's position. See `post_event_offset` for why we use the
        // post-event variant rather than `current_offset`.
        let event_pos = self.post_event_offset();
        Ok(ReplicationAction::TableAction {
            table,
            actions: deleted_rows
                .into_iter()
                .map(|op| (op, event_pos.clone()))
                .collect(),
        })
    }

    /// Add a table to the non-replicated list
    /// # Arguments
    /// * `table` - the table to add to the non-replicated list
    /// * `current_schema` - the current schema from the binlog
    ///
    /// # Returns
    /// This function returns a vector of changes to be applied to the schema.
    async fn drop_and_add_non_replicated_table(
        &mut self,
        mut table: Relation,
        current_schema: &String,
    ) -> ReadySetResult<Vec<Change>> {
        if table.schema.is_none() {
            table.schema = Some(SqlIdentifier::from(current_schema));
        }
        let reason = if self.replication_offset.is_gtid() {
            format!(
                "Event received as binlog_format=STATEMENT. Position: {}",
                self.replication_offset
            )
        } else {
            let pos = self.replication_offset.mysql_position()?;
            format!(
                "Event received as binlog_format=STATEMENT. File: {} - Pos: {}",
                pos.binlog_file_name(),
                pos.position
            )
        };
        Ok(vec![
            Change::Drop {
                name: table.clone(),
                if_exists: true,
            },
            Change::AddNonReplicatedRelation(NonReplicatedRelation {
                name: table,
                reason: NotReplicatedReason::OtherError(reason),
            }),
        ])
    }
    /// Process a single binlog QUERY_EVENT.
    /// This occurs when someone issues a DDL statement or Query using binlog_format = STATEMENT.
    ///
    /// # Arguments
    ///
    /// * `q_event` - the query event to process.
    /// * `is_last` - a boolean indicating if this is the last event during catchup.
    ///
    /// # Returns
    /// This function might return an error of type `ReadySetError::SkipEvent` if the query does not
    /// affect the schema. This event should be skipped in the parent function.
    async fn process_event_query(
        &mut self,
        q_event: binlog::events::QueryEvent<'_>,
        is_last: bool,
    ) -> ReadySetResult<ReplicationAction> {
        // Written when an updating statement is done.
        if self.enable_statement_logging {
            info!(target: "replicator_statement", "{:?}", q_event);
        }

        let (expect_ddl, schema) = match q_event
            .status_vars()
            .get_status_var(binlog::consts::StatusVarKey::UpdatedDbNames)
            .as_ref()
            .and_then(|v| v.get_value().ok())
        {
            Some(StatusVarVal::UpdatedDbNames(names)) if !names.is_empty() => {
                // IMPORTANT: For some statements there can be more than one update db,
                // for example `DROP TABLE db1.tbl, db2.table;` Will have `db1` and
                // `db2` listed, however we only need the schema to filter out
                // `CREATE TABLE` and `ALTER TABLE` and those always change only one DB.
                (true, names.first().unwrap().as_str().to_string())
            }
            // If MySQL couldn't determine affected schemas at binlogging time, default to the
            // effective `USE`d schema. The event still might require handling, but we shouldn't error if it's not DDL.
            _ => (false, q_event.schema().to_string()),
        };

        match parse_query_with_config(
            self.parsing_config,
            Dialect::DEFAULT_MYSQL.into(),
            q_event.query(),
        ) {
            Ok(SqlQuery::StartTransaction(_)) => {
                self.in_trx = true;
                Err(ReadySetError::SkipEvent)
            }
            Ok(SqlQuery::Commit(_)) if self.report_position_elapsed() || is_last => {
                self.finalize_current_gtid();
                Ok(ReplicationAction::LogPosition)
            }
            Ok(SqlQuery::Commit(_)) if self.pending_row_count > 0 => {
                // Pending actions need to be flushed, but no position report
                // is due. Return Empty to signal the caller to flush without
                // triggering the expensive advance_offset path.
                self.finalize_current_gtid();
                Ok(ReplicationAction::Empty)
            }
            Ok(SqlQuery::Commit(_)) => {
                self.finalize_current_gtid();
                Ok(ReplicationAction::Empty)
            }
            Ok(SqlQuery::Rollback(stmt)) if stmt.ends_transaction() => {
                self.clear_current_gtid();
                self.discard_pending_actions();
                Err(ReadySetError::SkipEvent)
            }
            Ok(SqlQuery::Truncate(truncate)) if truncate.tables.len() == 1 => {
                // MySQL only allows one table in the statement, or we would be in trouble.
                let mut relation = truncate.tables[0].relation.clone();
                if relation.schema.is_none() {
                    relation.schema = Some(q_event.schema().into())
                }
                Ok(ReplicationAction::TableAction {
                    table: relation,
                    actions: vec![(TableOperation::Truncate, self.current_offset())],
                })
            }
            Ok(SqlQuery::CreateTable(mut create)) if create.like.is_some() => {
                if let Some(like) = &mut create.like {
                    let relation = like.as_relation_mut();
                    if relation.schema.is_none() {
                        relation.schema = Some(q_event.schema().into())
                    }
                }
                if create.table.schema.is_none() {
                    create.table.schema = Some(q_event.schema().into())
                }
                Ok(ReplicationAction::DdlChange {
                    schema: q_event.schema().into(),
                    changes: create.into_changes(),
                })
            }
            Ok(SqlQuery::Insert(insert)) => {
                let changes = self
                    .drop_and_add_non_replicated_table(insert.table, &schema)
                    .await?;
                Ok(ReplicationAction::DdlChange { schema, changes })
            }
            Ok(SqlQuery::Update(update)) => {
                let changes = self
                    .drop_and_add_non_replicated_table(update.table, &schema)
                    .await?;
                Ok(ReplicationAction::DdlChange { schema, changes })
            }
            Ok(SqlQuery::Delete(delete)) => {
                let changes = self
                    .drop_and_add_non_replicated_table(delete.table, &schema)
                    .await?;
                Ok(ReplicationAction::DdlChange { schema, changes })
            }
            Ok(query) => {
                match ChangeList::from_queries(vec![query], Dialect::DEFAULT_MYSQL) {
                    Ok(mut changelist) => {
                        // During replication of DDL, we don't necessarily have the default charset/collation as part of the
                        // query event.
                        let charset = q_event
                            .status_vars()
                            .get_status_var(binlog::consts::StatusVarKey::Charset);

                        let default_server_charset =
                            match charset.as_ref().map(|var| var.get_value()) {
                                Some(Ok(StatusVarVal::Charset {
                                    collation_server, ..
                                })) => Some(collation_server),
                                Some(unreadable) => {
                                    warn!(
                                        ?unreadable,
                                        "Charset status var did not read as a server collation, \
                                         falling back to Readyset's default collation"
                                    );
                                    None
                                }
                                None => None,
                            };
                        Self::apply_ddl_to_table_schemas(
                            &mut self.table_schemas,
                            changelist.changes_mut(),
                            default_server_charset,
                            &schema,
                        );
                        Ok(ReplicationAction::DdlChange {
                            schema,
                            changes: changelist.changes,
                        })
                    }
                    Err(error) if expect_ddl => {
                        warn!(%error, "Error extending recipe, DDL statement will not be used");
                        counter!(metric::REPLICATOR_FAILURE).increment(1u64);
                        Err(ReadySetError::SkipEvent)
                    }
                    Err(error) => {
                        debug!(%error, "Skipping ChangeList error when not expecting DDL");
                        Err(ReadySetError::SkipEvent)
                    }
                }
            }
            Err(err) => {
                debug!(%err, raw_query = %q_event.query(), "Unable to parse statement event");
                Err(ReadySetError::SkipEvent)
            }
        }
    }

    /// Applies replicated DDL to [`Self::table_schemas`]. Charset propagation, binary-collation
    /// rewriting, and caching run for every replicated `CREATE TABLE`; only the injected default
    /// collation depends on the event carrying a server charset.
    fn apply_ddl_to_table_schemas(
        table_schemas: &mut HashMap<Relation, CreateTableBody>,
        changes: &mut [Change],
        default_server_charset: Option<u16>,
        schema: &str,
    ) {
        for change in changes {
            match change {
                Change::CreateTable { statement, .. } => {
                    if let Some(default_server_charset) = default_server_charset {
                        if statement.get_collation().is_none() {
                            if let Ok(options) = statement.options.as_mut() {
                                let collation =
                                    Collation::resolve(CollationId::from(default_server_charset));
                                options.push(CreateTableOption::Collate(CollationName {
                                    name: SqlIdentifier::from(collation.collation()),
                                    quote_style: None,
                                }));
                            }
                        }
                    }
                    statement.propagate_default_charset(readyset_sql::Dialect::MySQL);
                    statement.rewrite_binary_collation_columns();
                    Self::cache_created_table(table_schemas, statement, schema);
                }
                Change::Drop { name, .. } => {
                    table_schemas.remove(&Self::table_schemas_key(name, schema));
                }
                Change::DropSchema(dropped) => {
                    table_schemas.retain(|table, _| table.schema.as_ref() != Some(&*dropped));
                }
                Change::AlterTable(AlterTableStatement { table, .. }) => {
                    table_schemas.remove(&Self::table_schemas_key(table, schema));
                }
                _ => {}
            }
        }
    }

    /// Qualifies `table` with the effective schema; reads look entries up by qualified name.
    fn table_schemas_key(table: &Relation, schema: &str) -> Relation {
        let mut table = table.clone();
        table.schema.get_or_insert_with(|| schema.into());
        table
    }

    /// Records a `CREATE TABLE` body in [`Self::table_schemas`]; `IF NOT EXISTS` and unparseable
    /// bodies evict instead, deferring to the controller.
    fn cache_created_table(
        table_schemas: &mut HashMap<Relation, CreateTableBody>,
        statement: &CreateTableStatement,
        schema: &str,
    ) {
        let key = Self::table_schemas_key(&statement.table, schema);
        match &statement.body {
            Ok(body) if !statement.if_not_exists => {
                table_schemas.insert(key, body.clone());
            }
            _ => {
                table_schemas.remove(&key);
            }
        }
    }

    /// Merge a replication action into a hashmap of accumulated actions.
    ///
    /// If the table already exists in the hashmap, the row operations are
    /// appended (preserving order). Otherwise a new entry is created.
    fn merge_table_actions(
        map: &mut HashMap<Relation, ReplicationAction>,
        action: ReplicationAction,
    ) {
        match action {
            ReplicationAction::TableAction {
                table,
                actions: incoming_actions,
            } => match map.entry(table) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    if let ReplicationAction::TableAction { actions, .. } = entry.get_mut() {
                        actions.extend(incoming_actions);
                    }
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let table = entry.key().clone();
                    entry.insert(ReplicationAction::TableAction {
                        table,
                        actions: incoming_actions,
                    });
                }
            },
            ReplicationAction::Empty => {}
            ReplicationAction::DdlChange { .. }
            | ReplicationAction::LogPosition
            | ReplicationAction::WriteMarker { .. } => {
                warn!("Unexpected action in merge_table_actions: {:?}", action);
            }
        }
    }

    /// Decompress and accumulate a compressed transaction payload into
    /// `self.pending_actions`, merging row operations with any already-pending
    /// rows for the same tables. Group commit state is updated via the inner
    /// XID_EVENT handler.
    async fn process_event_transaction_payload(
        &mut self,
        payload_event: binlog::events::TransactionPayloadEvent<'_>,
        is_last: bool,
    ) -> ReadySetResult<()> {
        if self.enable_statement_logging {
            info!(target: "replicator_statement", "{:?}", payload_event);
        }
        let mut buff = handle_err!(self, payload_event.decompressed());
        while let Some(binlog_ev) = handle_err!(self, self.reader.read_decompressed(&mut buff)) {
            match handle_err!(self, binlog_ev.header().event_type()) {
                EventType::QUERY_EVENT => {
                    // We only accept query events in the transaction payload that do not affect the
                    // schema. Those are `BEGIN` and `COMMIT`. `BEGIN` will return a
                    // `ReadySetError::SkipEvent` and `COMMIT` will return a
                    // `ReplicationAction::LogPosition` if necessary. We skip
                    // `ReplicationAction::LogPosition` here because we will report the position
                    // only once at the end.
                    let event = handle_err!(self, binlog_ev.read_event());
                    match self.process_event_query(event, is_last).await {
                        Err(ReadySetError::SkipEvent) => {
                            continue;
                        }
                        Err(err) => {
                            return Err(binlog_err!(
                                self,
                                format!("Could not process query inside transaction: {err}")
                            ));
                        }
                        Ok(action) => match action {
                            ReplicationAction::LogPosition | ReplicationAction::Empty => {
                                continue;
                            }
                            _ => {
                                return Err(binlog_err!(
                                    self,
                                    format!(
                                        "Unexpected query event in transaction payload {:?}",
                                        action
                                    )
                                ));
                            }
                        },
                    };
                }
                EventType::WRITE_ROWS_EVENT => {
                    if self.should_skip_row_event() {
                        continue;
                    }
                    let event = handle_err!(self, binlog_ev.read_event());
                    let action = handle_err!(self, self.process_event_write_rows(event).await);
                    self.advance_current_gtid_event();
                    set_failpoint!(failpoints::MYSQL_GTID_ROW_EVENT);
                    self.accumulate_action(action);
                }

                EventType::UPDATE_ROWS_EVENT => {
                    if self.should_skip_row_event() {
                        continue;
                    }
                    let event = handle_err!(self, binlog_ev.read_event());
                    let action = handle_err!(self, self.process_event_update_rows(event).await);
                    self.advance_current_gtid_event();
                    set_failpoint!(failpoints::MYSQL_GTID_ROW_EVENT);
                    self.accumulate_action(action);
                }

                EventType::DELETE_ROWS_EVENT => {
                    if self.should_skip_row_event() {
                        continue;
                    }
                    let event = handle_err!(self, binlog_ev.read_event());
                    let action = handle_err!(self, self.process_event_delete_rows(event).await);
                    self.advance_current_gtid_event();
                    set_failpoint!(failpoints::MYSQL_GTID_ROW_EVENT);
                    self.accumulate_action(action);
                }
                EventType::XID_EVENT => {
                    // InnoDB commit inside compressed transaction payload.
                    self.finalize_current_gtid();
                    // Track group commit so compressed transactions coalesce
                    // with uncompressed ones under the same window.
                    self.advance_group_commit();
                }
                ev => {
                    if self.enable_statement_logging {
                        info!(target: "replicator_statement", "unhandled event: {:?}", ev);
                    }
                }
            }
        }
        Ok(())
    }

    /// Process metadata from ROW V1 events. At the moment, we only check if the event affects the current tables.
    ///
    /// # Arguments
    /// * `table_id` - the table id of the event
    ///
    /// # Returns
    /// This function returns a [`ReplicationAction`] indicating if the event does not affect the current tables or panics if it does.
    async fn process_row_v1_metadata(
        &mut self,
        table_id: u64,
    ) -> ReadySetResult<ReplicationAction> {
        // Retrieve the corresponding TABLE_MAP_EVENT, charset and signedness metadata
        let tme = handle_err!(
            self,
            self.reader
                .get_tme(table_id)
                .ok_or_else(|| format!("TME not found for table ID {table_id}"))
        );

        if !self
            .table_filter
            .should_be_processed(tme.database_name().as_ref(), tme.table_name().as_ref())
        {
            return Ok(ReplicationAction::Empty);
        }
        unimplemented!(
            "Row V1 event that will affect current tables: {:?}",
            self.replication_offset
        );
    }

    /// Accumulate a row action into the pending batch.
    ///
    /// Returns `true` if the batch has reached `replication_batch_size` and
    /// should be flushed.
    fn accumulate_action(&mut self, action: ReplicationAction) -> bool {
        let row_count = match &action {
            ReplicationAction::TableAction { actions, .. } => actions.len(),
            _ => 0,
        };
        Self::merge_table_actions(&mut self.pending_actions, action);
        self.pending_row_count += row_count;
        self.pending_row_count >= self.replication_batch_size
    }

    /// Drain the pending action accumulator and return the batch.
    fn flush_pending_actions(&mut self) -> Vec<ReplicationAction> {
        self.emit_group_commit_metrics();
        self.pending_row_count = 0;
        self.reset_group_commit();
        std::mem::take(&mut self.pending_actions)
            .into_values()
            .collect()
    }

    /// Discard accumulated actions (e.g. on ROLLBACK).
    fn discard_pending_actions(&mut self) {
        self.pending_actions.clear();
        self.pending_row_count = 0;
        self.reset_group_commit();
    }

    /// Advance group commit state for a newly committed transaction.
    ///
    /// Starts the group commit deadline on the first commit (the "leader")
    /// and increments the transaction counter. Only takes effect when there
    /// are pending row actions to flush.
    fn advance_group_commit(&mut self) {
        if self.pending_row_count > 0 {
            if self.group_commit_deadline.is_none() {
                self.group_commit_deadline = Some(Instant::now() + self.group_commit_wait);
            }
            self.group_commit_trx_count += 1;
        }
    }

    /// Check if the group commit batch should be flushed now.
    fn should_flush_group(&self) -> bool {
        self.group_commit_wait.is_zero()
            || self.group_commit_trx_count >= self.group_commit_max_trx
            || self.pending_row_count >= self.replication_batch_size
    }

    /// Whether a transaction just committed in GTID mode with no row actions left to apply,
    /// as when it wrote only tables Readyset does not replicate. Returning its offset at once
    /// lets the adapter publish the transaction as applied.
    fn committed_with_nothing_pending(&self) -> bool {
        self.replication_offset.is_gtid() && self.pending_row_count == 0
    }

    /// Reset group commit state after a flush.
    fn reset_group_commit(&mut self) {
        self.group_commit_deadline = None;
        self.group_commit_trx_count = 0;
    }

    /// Emit group commit metrics before flushing.
    fn emit_group_commit_metrics(&self) {
        if self.group_commit_trx_count > 0 {
            histogram!(metric::REPLICATOR_GROUP_COMMIT_TXNS)
                .record(self.group_commit_trx_count as f64);
            if let Some(deadline) = self.group_commit_deadline {
                // deadline = start + group_commit_wait, so start = deadline - wait
                let start = deadline - self.group_commit_wait;
                histogram!(metric::REPLICATOR_GROUP_COMMIT_DURATION)
                    .record(start.elapsed().as_micros() as f64);
            }
        }
    }

    /// Check whatever we need to report the current position
    /// If last_reported_pos_ts has elapsed, update it with the current timestamp.
    ///
    /// # Returns
    /// This function returns a boolean indicating if we need to report the current position
    fn report_position_elapsed(&mut self) -> bool {
        if self.last_reported_pos_ts.elapsed().as_secs() > MAX_POSITION_TIME {
            self.last_reported_pos_ts = Instant::now();
            return true;
        }
        false
    }

    /// Get the current replication offset.
    fn current_offset(&self) -> ReplicationOffset {
        self.replication_offset.clone()
    }

    /// Returns the replication offset that represents the state immediately
    /// after the *current* binlog row event is applied.
    ///
    /// In file-based mode, the outer loop already advances
    /// `replication_offset.position` to the current event's `log_pos`
    /// before processing it (so `current_offset()` already reflects the
    /// post-event state). In GTID mode, `advance_current_gtid_event()`
    /// runs *after* `process_event_*_rows`, so calling
    /// `current_offset()` from inside those functions captures the
    /// pre-event state — equal to the previous event's post-state, and
    /// equal to whatever was just persisted to the table. The per-op
    /// already-applied filter would then incorrectly drop legitimate
    /// row N because `op_pos == table_offset`. Advancing the cloned
    /// pending GTID's `event_index` here gives every row in this binlog
    /// event the post-event position it deserves.
    fn post_event_offset(&self) -> ReplicationOffset {
        let mut offset = self.replication_offset.clone();
        if let Some(set) = offset.gtid_set_mut() {
            if let Some(pending) = set.pending_mut() {
                pending.advance_event();
            }
        }
        offset
    }

    /// Process binlog events until an actionable event occurs.
    ///
    /// # Arguments
    /// * `until` - an optional position in the binlog to stop at, even if no actionable
    ///
    /// occurred. In that case the action [`ReplicationAction::LogPosition`] is returned.
    pub(crate) async fn next_action_inner(
        &mut self,
        until: Option<&ReplicationOffset>,
    ) -> ReadySetResult<(Vec<ReplicationAction>, ReplicationOffset)> {
        use mysql_common::binlog::events;

        loop {
            // Return deferred action from a previous iteration (e.g. a DDL
            // that arrived while group commit had pending rows).
            if let Some(action) = self.deferred_action.take() {
                self.finalize_current_gtid();
                return Ok((vec![action], self.current_offset()));
            }

            // When a group commit window is active, use it as the read timeout
            // so we flush promptly when no more transactions arrive.
            let read_timeout = if let Some(deadline) = self.group_commit_deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    // Group commit deadline expired — flush immediately
                    let mut actions = self.flush_pending_actions();
                    actions.push(ReplicationAction::LogPosition);
                    return Ok((actions, self.current_offset()));
                }
                remaining.min(Duration::from_secs(5))
            } else {
                Duration::from_secs(5)
            };

            let res = timeout(read_timeout, self.next_event()).await;
            let binlog_event = match res {
                Ok(inner) => handle_err!(self, inner),
                Err(_) if self.pending_row_count > 0 => {
                    // Timeout with pending actions — flush the group
                    let mut actions = self.flush_pending_actions();
                    actions.push(ReplicationAction::LogPosition);
                    return Ok((actions, self.current_offset()));
                }
                Err(_) => {
                    // Normal idle timeout with nothing pending — continue
                    continue;
                }
            };

            // Update file position for file-based replication mode.
            // In GTID mode, position tracking is done via the GTID set instead.
            if let Ok(pos) = self.replication_offset.mysql_position_mut() {
                if u64::from(binlog_event.header().log_pos()) < pos.position
                    && pos.position + u64::from(binlog_event.header().event_size())
                        > u64::from(u32::MAX)
                {
                    pos.position =
                        u64::from(u32::MAX) + 1 + u64::from(binlog_event.header().log_pos());
                } else {
                    pos.position = u64::from(binlog_event.header().log_pos());
                }
            }

            // Check if we've reached the replication limit.
            // For file-based mode, compare binlog positions.
            // For GTID mode, compare GTID sets.
            let is_last = match (&self.replication_offset, until) {
                (ReplicationOffset::MySql(pos), Some(limit)) => {
                    let limit = MySqlPosition::try_from(limit).expect("Valid binlog limit");
                    *pos >= limit
                }
                (ReplicationOffset::Gtid(current), Some(ReplicationOffset::Gtid(target))) => {
                    // We've caught up when our current GTID set includes all GTIDs in the target.
                    // Note: We compare completed GTIDs only. If we have a pending GTID that's
                    // beyond the target, we're still caught up for the completed transactions.
                    current.try_partial_cmp(target)?.is_ge()
                }
                _ => false,
            };
            let event_type = handle_err!(self, binlog_event.header().event_type());
            debug!(
                ?event_type,
                pending_row_count = self.pending_row_count,
                group_commit_trx_count = self.group_commit_trx_count,
                "binlog event received"
            );
            match event_type {
                EventType::ROTATE_EVENT => {
                    // ROTATE updates replication_offset to the new binlog file.
                    let event = handle_err!(self, binlog_event.read_event());
                    let action = handle_err!(self, self.process_event_rotate(event).await);
                    if self.pending_row_count > 0 {
                        self.deferred_action = Some(action);
                        let actions = self.flush_pending_actions();
                        return Ok((actions, self.current_offset()));
                    }
                    return Ok((vec![action], self.current_offset()));
                }

                EventType::QUERY_EVENT => {
                    let event = handle_err!(self, binlog_event.read_event());
                    let action = match self.process_event_query(event, is_last).await {
                        Ok(action) => action,
                        Err(ReadySetError::SkipEvent) => {
                            // SkipEvent is returned for BEGIN (no-op). ROLLBACK
                            // discards pending actions inside process_event_query.
                            // COMMIT returns LogPosition or Empty.
                            //
                            // A skipped statement outside BEGIN .. COMMIT, such as a
                            // DDL Readyset has no use for, is a transaction of its
                            // own, which ends here.
                            if !self.in_trx {
                                self.finalize_current_gtid();
                                if self.committed_with_nothing_pending() {
                                    return Ok((Vec::new(), self.current_offset()));
                                }
                            }
                            continue;
                        }
                        Err(err) => return Err(binlog_err!(self, None, err)),
                    };

                    match &action {
                        ReplicationAction::DdlChange { .. } => {
                            // DDL statements are implicitly committed by MySQL —
                            // there is no XID_EVENT following them.
                            if self.pending_row_count > 0 {
                                // Flush the group commit batch first. The DDL
                                // is returned on the next call so that
                                // handle_action processes them separately.
                                self.deferred_action = Some(action);
                                let actions = self.flush_pending_actions();
                                return Ok((actions, self.current_offset()));
                            }
                            self.finalize_current_gtid();
                            return Ok((vec![action], self.current_offset()));
                        }
                        ReplicationAction::LogPosition => {
                            // COMMIT query — apply group commit logic
                            self.advance_group_commit();

                            if is_last || self.should_flush_group() {
                                let mut actions = self.flush_pending_actions();
                                actions.push(action);
                                return Ok((actions, self.current_offset()));
                            }
                            if self.committed_with_nothing_pending() {
                                return Ok((vec![action], self.current_offset()));
                            }
                            // Continue — coalesce with next transaction
                            debug!(
                                group_commit_trx_count = self.group_commit_trx_count,
                                pending_row_count = self.pending_row_count,
                                "group commit: coalescing QUERY COMMIT"
                            );
                            continue;
                        }
                        ReplicationAction::Empty => {
                            // COMMIT with no position report due — apply group
                            // commit logic (same as LogPosition path above, but
                            // without appending LogPosition).
                            self.advance_group_commit();

                            if is_last || self.should_flush_group() {
                                let actions = self.flush_pending_actions();
                                if !actions.is_empty() {
                                    return Ok((actions, self.current_offset()));
                                }
                            }
                            if self.committed_with_nothing_pending() {
                                return Ok((Vec::new(), self.current_offset()));
                            }
                            continue;
                        }
                        _ => {
                            // E.g. TRUNCATE — flush pending separately.
                            if self.pending_row_count > 0 {
                                self.deferred_action = Some(action);
                                let actions = self.flush_pending_actions();
                                return Ok((actions, self.current_offset()));
                            }
                            return Ok((vec![action], self.current_offset()));
                        }
                    }
                }
                ev @ EventType::TABLE_MAP_EVENT => {
                    // Used for row-based binary logging. This event precedes each row operation
                    // event. It maps a table definition to a number, where the
                    // table definition consists of database and table names and
                    // column definitions. The purpose of this event is to
                    // enable replication when a table has different definitions on the master and
                    // slave. Row operation events that belong to the same
                    // transaction may be grouped into sequences, in which case
                    // each such sequence of events begins with a sequence of
                    // TABLE_MAP_EVENT events: one per table used by events in the sequence.
                    // Those events are implicitly handled by our lord and saviour
                    // `binlog::EventStreamReader`
                    if self.enable_statement_logging {
                        info!(target: "replicator_statement", "unhandled event: {:?}", ev);
                    }
                }

                EventType::WRITE_ROWS_EVENT => {
                    if self.should_skip_row_event() {
                        continue;
                    }
                    let event = handle_err!(self, binlog_event.read_event());
                    let action = self.process_event_write_rows(event).await?;
                    self.advance_current_gtid_event();
                    set_failpoint!(failpoints::MYSQL_GTID_ROW_EVENT);
                    if self.accumulate_action(action) {
                        let actions = self.flush_pending_actions();
                        return Ok((actions, self.current_offset()));
                    }
                }

                EventType::UPDATE_ROWS_EVENT => {
                    if self.should_skip_row_event() {
                        continue;
                    }
                    let event = handle_err!(self, binlog_event.read_event());
                    let action = self.process_event_update_rows(event).await?;
                    self.advance_current_gtid_event();
                    set_failpoint!(failpoints::MYSQL_GTID_ROW_EVENT);
                    if self.accumulate_action(action) {
                        let actions = self.flush_pending_actions();
                        return Ok((actions, self.current_offset()));
                    }
                }

                EventType::DELETE_ROWS_EVENT => {
                    if self.should_skip_row_event() {
                        continue;
                    }
                    let event = handle_err!(self, binlog_event.read_event());
                    let action = self.process_event_delete_rows(event).await?;
                    self.advance_current_gtid_event();
                    set_failpoint!(failpoints::MYSQL_GTID_ROW_EVENT);
                    if self.accumulate_action(action) {
                        let actions = self.flush_pending_actions();
                        return Ok((actions, self.current_offset()));
                    }
                }

                EventType::TRANSACTION_PAYLOAD_EVENT => {
                    // Accumulate the payload's row actions into
                    // pending_actions, merging with any already-pending rows
                    // for the same tables. The payload's internal XID updates
                    // group commit state, so we apply the same flush-or-
                    // coalesce logic as regular XID_EVENT.
                    let event = handle_err!(self, binlog_event.read_event());
                    handle_err!(
                        self,
                        self.process_event_transaction_payload(event, is_last).await
                    );
                    if is_last || self.should_flush_group() {
                        let report_pos = self.report_position_elapsed() || is_last;
                        let mut actions = self.flush_pending_actions();
                        if report_pos {
                            actions.push(ReplicationAction::LogPosition);
                        }
                        return Ok((actions, self.current_offset()));
                    }
                    if self.committed_with_nothing_pending() {
                        return Ok((Vec::new(), self.current_offset()));
                    }
                    continue;
                }

                EventType::XID_EVENT => {
                    // Generated for a commit of a transaction that modifies one or
                    // more tables of an XA-capable storage engine (InnoDB).
                    self.finalize_current_gtid();

                    self.advance_group_commit();

                    // Flush when the group commit window is satisfied. Position
                    // reporting (`report_pos`) piggybacks on the flush but must
                    // not force one — otherwise a stale position timer can break
                    // the group commit window and flush a partial group early.
                    if is_last || self.should_flush_group() {
                        let report_pos = self.report_position_elapsed() || is_last;
                        let mut actions = self.flush_pending_actions();
                        if report_pos {
                            actions.push(ReplicationAction::LogPosition);
                        }
                        return Ok((actions, self.current_offset()));
                    }
                    if self.committed_with_nothing_pending() {
                        return Ok((Vec::new(), self.current_offset()));
                    }
                    // Otherwise continue — coalesce with next transaction
                    continue;
                }

                /* The V1 event numbers are used from 5.1.16 until OR MariaDB */
                EventType::WRITE_ROWS_EVENT_V1 => {
                    let mut actions = self.flush_pending_actions();
                    let event: binlog::events::WriteRowsEventV1<'_> =
                        handle_err!(self, binlog_event.read_event());
                    let action = self.process_row_v1_metadata(event.table_id()).await?;
                    actions.push(action);
                    return Ok((actions, self.current_offset()));
                }

                EventType::UPDATE_ROWS_EVENT_V1 => {
                    let mut actions = self.flush_pending_actions();
                    let event: binlog::events::UpdateRowsEventV1<'_> =
                        handle_err!(self, binlog_event.read_event());
                    let action = self.process_row_v1_metadata(event.table_id()).await?;
                    actions.push(action);
                    return Ok((actions, self.current_offset()));
                }

                EventType::DELETE_ROWS_EVENT_V1 => {
                    let mut actions = self.flush_pending_actions();
                    let event: binlog::events::DeleteRowsEventV1<'_> =
                        handle_err!(self, binlog_event.read_event());
                    let action = self.process_row_v1_metadata(event.table_id()).await?;
                    actions.push(action);
                    return Ok((actions, self.current_offset()));
                }
                EventType::GTID_EVENT | EventType::GTID_TAGGED_LOG_EVENT => {
                    // GTID stands for Global Transaction Identifier It is composed of two parts:
                    // SID for Source Identifier, and GNO for Group Number. The basic idea is to
                    // Associate an identifier, the Global Transaction Identifier or GTID, to every
                    // transaction. When a transaction is copied to a slave,
                    // re-executed on the slave, and written to the
                    // slave's binary log, the GTID is preserved.  When a slave connects to a
                    // master, the slave uses GTIDs instead of (file, offset)
                    // See also https://dev.mysql.com/doc/refman/8.0/en/replication-mode-change-online-concepts.html
                    let ev: events::GtidEvent = handle_err!(self, binlog_event.read_event());
                    if self.enable_statement_logging {
                        info!(target: "replicator_statement", "{:?}", ev);
                    }
                    // Create GtidEvent from the GTID event
                    let server_uuid = Uuid::from_bytes(ev.sid());
                    let tag = ev.tag().map(|t| t.as_str().to_string());
                    let incoming_gtid = GtidEvent::new(GtidSource { server_uuid, tag }, ev.gno());

                    // Check if this GTID matches the existing pending GTID from crash recovery.
                    // If so, keep the existing pending with its event_index intact — this allows
                    // us to correctly skip already-applied events.
                    let should_set_pending =
                        if let Some(set) = self.replication_offset.gtid_set_mut() {
                            if let Some(pending) = set.pending() {
                                // Only set new pending if it's a different GTID
                                pending.source() != incoming_gtid.source()
                                    || pending.sequence_number() != incoming_gtid.sequence_number()
                            } else {
                                true
                            }
                        } else {
                            false
                        };

                    if should_set_pending {
                        // Safety net: finalize any unfinalized pending GTID and
                        // flush accumulated actions before starting a new
                        // transaction. This shouldn't happen in normal operation
                        // (XID_EVENT/COMMIT handles this), but protects against
                        // edge cases.
                        if self
                            .replication_offset
                            .gtid_set_mut()
                            .is_some_and(|s| s.pending().is_some())
                        {
                            warn!(
                                incoming_gtid = %incoming_gtid,
                                "Auto-finalizing implicitly-committed GTID \
                                 before starting new transaction"
                            );
                            self.finalize_current_gtid();
                        }
                        if self.pending_row_count > 0 && self.group_commit_deadline.is_none() {
                            // Orphaned pending actions outside group commit —
                            // flush them. Record the incoming GTID first so it
                            // is not lost (the event was already consumed from
                            // the binlog stream).
                            warn!(
                                pending_row_count = self.pending_row_count,
                                incoming_gtid = %incoming_gtid,
                                "Flushing orphaned pending actions before new GTID"
                            );
                            self.set_current_gtid(incoming_gtid);
                            let mut actions = self.flush_pending_actions();
                            if self.report_position_elapsed() {
                                actions.push(ReplicationAction::LogPosition);
                            }
                            return Ok((actions, self.current_offset()));
                        }
                        // Reset skip counter: the persisted pending GTID did not
                        // match the first GTID we received after reconnect.
                        if self.events_to_skip > 0 {
                            warn!(
                                events_to_skip = self.events_to_skip,
                                incoming_gtid = %incoming_gtid,
                                "Crash recovery: incoming GTID differs from persisted \
                                 pending; resetting skip counter to avoid dropping rows"
                            );
                            self.events_to_skip = 0;
                        }
                        self.set_current_gtid(incoming_gtid);
                    }
                }

                EventType::HEARTBEAT_EVENT => {}

                /*

                EventType::ANONYMOUS_GTID_EVENT => {}

                EventType::XID_EVENT => {
                    // Generated for a commit of a transaction that modifies one or more tables of an XA-capable
                    // storage engine. Normal transactions are implemented by sending a QUERY_EVENT containing a
                    // BEGIN statement and a QUERY_EVENT containing a COMMIT statement
                    // (or a ROLLBACK statement if the transaction is rolled back).
                }

                EventType::START_EVENT_V3 // Old version of FORMAT_DESCRIPTION_EVENT
                | EventType::FORMAT_DESCRIPTION_EVENT // A descriptor event that is written to the beginning of each binary log file. This event is used as of MySQL 5.0; it supersedes START_EVENT_V3.
                | EventType::STOP_EVENT // Written when mysqld stops
                | EventType::INCIDENT_EVENT // The event is used to inform the slave that something out of the ordinary happened on the master that might cause the database to be in an inconsistent state.

                EventType::UNKNOWN_EVENT | EventType::SLAVE_EVENT => {} // Ignored events

                EventType::INTVAR_EVENT => {} // Written every time a statement uses an AUTO_INCREMENT column or the LAST_INSERT_ID() function; precedes other events for the statement. This is written only before a QUERY_EVENT and is not used with row-based logging.
                EventType::LOAD_EVENT => {} // Used for LOAD DATA INFILE statements in MySQL 3.23.
                EventType::CREATE_FILE_EVENT => {} // Used for LOAD DATA INFILE statements in MySQL 4.0 and 4.1.
                EventType::APPEND_BLOCK_EVENT => {} // Used for LOAD DATA INFILE statements as of MySQL 4.0.
                EventType::EXEC_LOAD_EVENT => {} // Used for LOAD DATA INFILE statements in 4.0 and 4.1.
                EventType::DELETE_FILE_EVENT => {} // Used for LOAD DATA INFILE statements as of MySQL 4.0.
                EventType::NEW_LOAD_EVENT => {} // Used for LOAD DATA INFILE statements in MySQL 4.0 and 4.1.
                EventType::RAND_EVENT => {} // Written every time a statement uses the RAND() function; precedes other events for the statement. Indicates the seed values to use for generating a random number with RAND() in the next statement. This is written only before a QUERY_EVENT and is not used with row-based logging.
                EventType::USER_VAR_EVENT => {} // Written every time a statement uses a user variable; precedes other events for the statement. Indicates the value to use for the user variable in the next statement. This is written only before a QUERY_EVENT and is not used with row-based logging.

                EventType::BEGIN_LOAD_QUERY_EVENT => {} // Used for LOAD DATA INFILE statements as of MySQL 5.0.
                EventType::EXECUTE_LOAD_QUERY_EVENT => {} // Used for LOAD DATA INFILE statements as of MySQL 5.0.

                EventType::PRE_GA_WRITE_ROWS_EVENT => {} // Obsolete version of WRITE_ROWS_EVENT.
                EventType::PRE_GA_UPDATE_ROWS_EVENT => {} // Obsolete version of UPDATE_ROWS_EVENT.
                EventType::PRE_GA_DELETE_ROWS_EVENT => {} // Obsolete version of DELETE_ROWS_EVENT.

                EventType::IGNORABLE_EVENT => {} // In some situations, it is necessary to send over ignorable data to the slave: data that a slave can handle in case there is code for handling it, but which can be ignored if it is not recognized.
                EventType::ROWS_QUERY_EVENT => {} // Query that caused the following ROWS_EVENT

                EventType::PREVIOUS_GTIDS_EVENT => {}
                EventType::TRANSACTION_CONTEXT_EVENT => {}
                EventType::VIEW_CHANGE_EVENT => {}
                EventType::XA_PREPARE_LOG_EVENT => {}
                EventType::PARTIAL_UPDATE_ROWS_EVENT => {}
                EventType::ENUM_END_EVENT => {}
                */
                ev => {
                    if self.enable_statement_logging {
                        info!(target: "replicator_statement", "unhandled event: {:?}", ev);
                    }
                }
            }

            // We didn't get an actionable event, but we still need to check that we haven't reached
            // the until limit
            if is_last {
                let mut actions = self.flush_pending_actions();
                actions.push(ReplicationAction::LogPosition);
                return Ok((actions, self.current_offset()));
            }
        }
    }

    /// Get the table map event, charset and signedness metadata for a table map event.
    ///
    /// If there is no charset metadata for a text column, we attempt to retrieve it from DDL we have seen via
    /// [`MySqlBinlogConnector::get_table_schema`].
    ///
    /// Note that this is a static method on the type because we otherwise can't partially borrow
    /// these fields as mutable in calling methods which are also borrowing `self` as immutable.
    async fn get_table_metadata(
        noria: &mut ReadySetHandle,
        table_schemas: &mut HashMap<Relation, CreateTableBody>,
        tme: &TableMapEvent<'static>,
    ) -> ReadySetResult<TableMetadata> {
        /*
         * TME iterators are only populated for the types that make sense.
         * For example, for a table with col1 CHAR(1) collate utf8mb4_0900_ai_ci, col2 int, col3 unsigned int, col4 char(1) collate binary
         * the iterators will be:
         * charset_iter: [255, 63]
         * enum_and_set_charset_iter: []
         * signedness_iter: [true, false]
         *
         * For MRBR - where we receive the row event with only the list of columns that are set
         * we need to advance the iterators even for columns that are not present in the event. In the event above, if we do an UPDATE table SET col4 = 'A'
         * the row event will come as {@3: Value(Bytes("A"))}, making it difficult to retrive the charset 63 for col4.
         */
        let opt_meta_extractor = OptionalMetaExtractor::new(tme.iter_optional_meta()).unwrap();

        let mut missing_col_charsets = vec![];
        let mut missing_col_signedness = vec![];
        let mut collation_vec = vec![None; tme.columns_count() as usize];
        let mut signedness_vec = vec![None; tme.columns_count() as usize];
        {
            // This is in a block to capture these iterators, which are not `Send`, so that we can
            // `.await` later and not get a "this value may be used later" error.
            let mut charset_iter = opt_meta_extractor.iter_charset();
            let mut enum_and_set_charset_iter = opt_meta_extractor.iter_enum_and_set_charset();
            let mut signedness_iter = opt_meta_extractor.iter_signedness();
            for id in 0..tme.columns_count() as usize {
                let kind = tme
                    .get_column_type(id)
                    .map_err(|e| {
                        mysql_async::Error::Other(Box::new(internal_err!(
                            "Unable to get column type {}",
                            e
                        )))
                    })?
                    .unwrap();
                if kind.is_character_type() {
                    collation_vec[id] = match charset_iter.next().transpose()? {
                        None => {
                            missing_col_charsets.push(id);
                            None
                        }
                        charset => charset,
                    };
                } else if kind.is_enum_or_set_type() {
                    collation_vec[id] = Some(
                        enum_and_set_charset_iter
                            .next()
                            .transpose()?
                            .unwrap_or_default(),
                    );
                } else if kind.is_numeric_type() {
                    signedness_vec[id] = signedness_iter.next();
                    if signedness_vec[id].is_none() {
                        missing_col_signedness.push(id);
                    }
                }
            }
        }

        // These character column did not have a charset available in the column metadata,
        // presumably because this is coming from MySQL 5.7 which does not send charsets with table
        // map events; so we need to fallback to the table schema definition.
        for col_id in missing_col_charsets {
            collation_vec[col_id] =
                Self::get_charset_for_column(noria, table_schemas, tme, col_id).await?;
        }
        // MySQL 5.7 doesn't send signedness either, so an unsigned column would read as signed.
        for col_id in missing_col_signedness {
            let column = Self::schema_column(noria, table_schemas, tme, col_id).await?;
            signedness_vec[col_id] = Some(column.is_some_and(|column| {
                matches!(
                    column.sql_type,
                    SqlType::TinyIntUnsigned(_)
                        | SqlType::SmallIntUnsigned(_)
                        | SqlType::MediumIntUnsigned(_)
                        | SqlType::IntUnsigned(_)
                        | SqlType::BigIntUnsigned(_)
                )
            }));
        }

        Ok((collation_vec, signedness_vec))
    }

    /// Returns the column `column_id` of the table `tme` names, from the DDL we've seen, or else
    /// from the controller.
    async fn schema_column<'a>(
        noria: &mut ReadySetHandle,
        table_schemas: &'a mut HashMap<Relation, CreateTableBody>,
        tme: &TableMapEvent<'static>,
        column_id: usize,
    ) -> ReadySetResult<Option<&'a ColumnSpecification>> {
        let table = Relation::new(Some(tme.database_name().into()), tme.table_name().into());
        if !table_schemas.contains_key(&table) {
            if let Some(schema) = noria.table(table.clone()).await?.schema().cloned() {
                table_schemas.insert(table.clone(), schema);
            }
        }
        Ok(table_schemas
            .get(&table)
            .and_then(|schema| schema.fields.get(column_id)))
    }

    /// Retrieves the charset for the given column based on the DDL schema of the table.
    ///
    /// A table created during replication is cached by [`Self::cache_created_table`]; on a miss
    /// we fetch the schema from the controller and retain it until invalidated in
    /// [`MySqlBinlogConnector::process_event_query`].
    ///
    /// Note that this relies on already having called
    /// [`readyset_sql::ast::CreateTableStatement::propagate_default_charset`] on the table when it
    /// was snapshotted or replicated.
    async fn get_charset_for_column(
        noria: &mut ReadySetHandle,
        table_schemas: &mut HashMap<Relation, CreateTableBody>,
        tme: &TableMapEvent<'static>,
        column_id: usize,
    ) -> ReadySetResult<Option<u16>> {
        if let Some(column) = Self::schema_column(noria, table_schemas, tme, column_id).await? {
            if let Some(charset) = column.get_charset() {
                Ok(Some(mysql_character_set_name_to_collation_id(charset)))
            } else if let Some(collation) = column.get_collation() {
                Ok(Some(CollationId::from(collation) as u16))
            } else if column.sql_type.is_any_binary() {
                Ok(Some(CollationId::BINARY as u16))
            } else {
                Ok(None)
            }
        } else {
            Ok(None)
        }
    }
}

fn binlog_val_to_noria_val(
    val: &Value,
    col_kind: ColumnType,
    meta: &[u8],
    collation: u16,
    unsigned: bool,
    binary: bool,
) -> ReadySetResult<DfValue> {
    // Not all values are coerced to the value expected by ReadySet directly

    use mysql_common::constants::ColumnType;
    if let Value::NULL = val {
        return Ok(DfValue::None);
    }
    match (col_kind, meta) {
        (ColumnType::MYSQL_TYPE_TIMESTAMP2, &[0]) => {
            let buf = match val {
                Value::Bytes(b) => b,
                _ => internal!("Expected a byte array for timestamp"),
            };
            // https://github.com/blackbeam/rust_mysql_common/blob/408effed435c059d80a9e708bcfa5d974527f476/src/binlog/value.rs#L144
            // When meta is 0, `mysql_common` encodes this value as number of seconds (since UNIX
            // EPOCH)
            let epoch = String::from_utf8_lossy(buf).parse::<i64>().unwrap(); // Can unwrap because we know the format is integer
            if epoch == 0 {
                // The 0 epoch is reserved for the '0000-00-00 00:00:00' timestamp
                return Ok(DfValue::TimestampTz(TimestampTz::zero()));
            }
            let time = chrono::DateTime::from_timestamp(epoch, 0)
                .unwrap()
                .naive_utc();
            // Can unwrap because we know it maps directly to [`DfValue`]
            Ok(time.into())
        }
        (ColumnType::MYSQL_TYPE_TIMESTAMP2, meta) => {
            let buf = match val {
                Value::Bytes(b) => b,
                _ => internal!("Expected a byte array for timestamp"),
            };
            // When meta is anything else, `mysql_common` encodes this value as number of
            // seconds.microseconds (since UNIX EPOCH)
            let s = String::from_utf8_lossy(buf);
            let (secs, usecs) = s.split_once('.').unwrap_or((&s, "0"));
            let secs = secs.parse::<i64>().unwrap();
            let usecs = usecs.parse::<u32>().unwrap();
            let time = chrono::DateTime::from_timestamp(secs, usecs * 1000)
                .unwrap()
                .naive_utc();
            let mut ts: TimestampTz = time.into();
            // The meta[0] is the fractional seconds precision
            ts.set_subsecond_digits(meta[0]);
            Ok(DfValue::TimestampTz(ts))
        }
        (ColumnType::MYSQL_TYPE_DATETIME2, meta) => {
            //meta[0] is the fractional seconds precision
            val.try_into().and_then(|val| match val {
                DfValue::TimestampTz(mut ts) => {
                    ts.set_subsecond_digits(meta[0]);
                    Ok(DfValue::TimestampTz(ts))
                }
                DfValue::None => Ok(DfValue::None), // NULL
                _ => internal!("Expected a timestamp"),
            })
        }
        (ColumnType::MYSQL_TYPE_DATE, _) | (ColumnType::MYSQL_TYPE_NEWDATE, _) => {
            let df_val: DfValue = val.try_into().and_then(|val| match val {
                DfValue::TimestampTz(mut ts) => {
                    ts.set_date_only();
                    Ok(DfValue::TimestampTz(ts))
                }
                DfValue::None => Ok(DfValue::None), // NULL
                _ => internal!("Expected a timestamp"),
            })?;
            Ok(df_val)
        }
        (ColumnType::MYSQL_TYPE_STRING, meta) => {
            let buf = match val {
                Value::Bytes(b) => b,
                _ => internal!("Expected a byte array for string"),
            };
            // Check for special encoding when length is greater than 255 (as happens with multibyte
            // encodings such as utf8mb4). cf https://bugs.mysql.com/bug.php?id=37426
            let length = if meta[0] & 0x30 != 0x30 {
                meta[1] as usize | (((meta[0] as usize & 0x30) ^ 0x30) << 4)
            } else {
                meta[1] as usize
            };
            if binary {
                mysql_pad_binary_column(buf.to_owned(), length)
            } else {
                mysql_pad_char_column(buf, collation, length, false)
            }
        }
        (ColumnType::MYSQL_TYPE_BLOB, _)
        | (ColumnType::MYSQL_TYPE_TINY_BLOB, _)
        | (ColumnType::MYSQL_TYPE_MEDIUM_BLOB, _)
        | (ColumnType::MYSQL_TYPE_LONG_BLOB, _)
        | (ColumnType::MYSQL_TYPE_VAR_STRING, _)
        | (ColumnType::MYSQL_TYPE_VARCHAR, _)
            if binary =>
        {
            let bytes = match val {
                Value::Bytes(b) => b.to_vec(),
                _ => internal!("Expected a byte array for blob or binary string column"),
            };
            Ok(DfValue::from(bytes))
        }
        (ColumnType::MYSQL_TYPE_BLOB, _)
        | (ColumnType::MYSQL_TYPE_TINY_BLOB, _)
        | (ColumnType::MYSQL_TYPE_MEDIUM_BLOB, _)
        | (ColumnType::MYSQL_TYPE_LONG_BLOB, _)
        | (ColumnType::MYSQL_TYPE_VAR_STRING, _)
        | (ColumnType::MYSQL_TYPE_VARCHAR, _)
            if !binary =>
        {
            let bytes = match val {
                Value::Bytes(b) => b.as_ref(),
                _ => internal!("Expected a byte array for string"),
            };

            let encoding = Encoding::from_mysql_collation_id(collation);

            let utf8_string = encoding.decode(bytes)?;

            let my_collation = Collation::resolve(CollationId::from(collation));
            let rs_collation =
                RsCollation::get_or_default(Dialect::DEFAULT_MYSQL, my_collation.collation());
            Ok(DfValue::from_str_and_collation(&utf8_string, rs_collation))
        }
        (ColumnType::MYSQL_TYPE_DECIMAL, _) | (ColumnType::MYSQL_TYPE_NEWDECIMAL, _) => {
            if let Value::Bytes(b) = val {
                str::from_utf8(b)
                    .map_err(Into::into)
                    .and_then(|s| Decimal::from_str(s).map_err(Into::into))
                    .map(|d| DfValue::Numeric(Arc::new(d)))
            } else {
                internal!("Expected a bytes value for decimal column")
            }
        }
        // A binlog without signedness, as MySQL 5.7 writes, gives an unsigned column's value as a
        // signed number of the column's width.
        (
            ColumnType::MYSQL_TYPE_TINY
            | ColumnType::MYSQL_TYPE_SHORT
            | ColumnType::MYSQL_TYPE_LONG
            | ColumnType::MYSQL_TYPE_LONGLONG,
            _,
        ) if unsigned => match val {
            Value::Int(x) => Ok(DfValue::UnsignedInt(match col_kind {
                ColumnType::MYSQL_TYPE_TINY => u64::from(*x as u8),
                ColumnType::MYSQL_TYPE_SHORT => u64::from(*x as u16),
                ColumnType::MYSQL_TYPE_LONG => u64::from(*x as u32),
                _ => *x as u64,
            })),
            _ => Ok(val.try_into()?),
        },
        (ColumnType::MYSQL_TYPE_INT24, _) => {
            match val {
                Value::Int(x) => {
                    // MySQL can send signed int values even for unsigned columns, so we have to
                    // check whether it's actually signed; if so, we need to sign-extend from 24
                    // bits to 64 bits.
                    if unsigned {
                        Ok(DfValue::UnsignedInt(*x as u64 & 0xFF_FFFF))
                    } else {
                        let missing = size_of::<i64>() as u32 * 8 - 24;
                        Ok(DfValue::Int(x.wrapping_shl(missing).wrapping_shr(missing)))
                    }
                }
                Value::UInt(x) => Ok(DfValue::UnsignedInt(*x)),
                _ => internal!("Expected an integer value for mediumint column"),
            }
        }
        (ColumnType::MYSQL_TYPE_GEOMETRY, _) => match val {
            Value::Bytes(b) => Ok(DfValue::ByteArray(Arc::new(b.to_vec()))),
            _ => internal!("Expected a byte array for geometry column"),
        },
        (_, _) => Ok(val.try_into()?),
    }
}

fn write_binlog_json_object<T>(
    out: &mut String,
    v: &ComplexValue<T, Object>,
    dot_zero: bool,
) -> ReadySetResult<()>
where
    T: StorageFormat,
{
    // Binary JSON keeps keys sorted the way MySQL prints them (by length, then bytewise), since
    // MySQL binary-searches them, so iteration order is already the output order.
    out.push('{');
    for (i, e) in v.iter().enumerate() {
        let (key, val) = e?;
        let key = str::from_utf8(key.value_raw())
            .map_err(|e| internal_err!("Invalid UTF-8 in JSON key: {e}"))?;
        if i != 0 {
            out.push_str(", ");
        }
        write_mysql_json_string(out, key);
        out.push_str(": ");
        write_binlog_json(out, &val, dot_zero)?;
    }
    out.push('}');
    Ok(())
}

fn write_binlog_json_array<T>(
    out: &mut String,
    v: &ComplexValue<T, Array>,
    dot_zero: bool,
) -> ReadySetResult<()>
where
    T: StorageFormat,
{
    out.push('[');
    for (i, e) in v.iter().enumerate() {
        if i != 0 {
            out.push_str(", ");
        }
        write_binlog_json(out, &e?, dot_zero)?;
    }
    out.push(']');
    Ok(())
}

fn slice_to_8bytes_array(data: &[u8]) -> [u8; 8] {
    let len = data.len();
    if len == 8 {
        data.try_into().unwrap()
    } else {
        let mut bytes = [0u8; 8];
        bytes[..len].copy_from_slice(&data[..len]);
        bytes
    }
}

/*
 *  This method reads binary opaque value of a temporal type into a packed i64,
 *  which should be unpacked with appropriate binlog::misc::* function into
 *  Value::{Date, Time}.
 *
 *  Note, even there are functions: binlog::misc::{
 *      my_datetime_packed_from_binary,
 *      my_timestamp_from_binary,
 *      my_time_packed_from_binary
 *  }, we can not use them, b/c actual MySQL code which reads binary
 *  opaque values for temporal types, DOES NOT MATCH the above functions implementation.
 *
 *  The binlog::mics::* functions ALWAYS read the input as BigEndian, no matter what platform is,
 *  as two blocks of 5 bytes and the residual upto 3 bytes respectively,
 *  combining the result into i64 value.
 *
 *  The MySQL implementation, ALWAYS reads 8 bytes, based on the platform endianness, without
 *  any post-read modifications. MySQL reads it equally for all temporal data types.
 *
 *  TO BE INVESTIGATED:
 *  Logically, the opaque bytes must be read with the same endianness it were written with,
 *  and not just according to the reading platform endianness. Though, the MySQL source code
 *  seems to read it just according to the run-time platform's endianness.
 *
 *  MySQL source code github references:
 *
 *  Main function "json_binary_to_dom_template", #689:
 *  https://github.com/mysql/mysql-server/blob/mysql-8.0.39/sql-common/json_dom.cc#L712
 *
 *  Function, which reads from binary for all temporal types, #1242:
 *  https://github.com/mysql/mysql-server/blob/mysql-8.0.39/sql-common/json_dom.cc#L1242
 *
 *  void Json_datetime::from_packed(const char *from, enum_field_types ft, MYSQL_TIME *to) {
 *       TIME_from_longlong_packed(to, ft, sint8korr(from));
 *  }
 *
 *  This function is called for all temporal types, and it always reads full 8 bytes via
 *  "sint8korr" function.  The further browsing shows, the "sint8korr" function calls either
 *  BigEndian, or  LittleEndian implementation, based  on the platform config:
 *  https://github.com/mysql/mysql-server/blob/596f0d238489a9cf9f43ce1ff905984f58d227b6/include/my_byteorder.h#L167
 */
fn temporal_packed_from_binary(data: &[u8]) -> i64 {
    if cfg!(target_endian = "little") {
        u64::from_le_bytes(slice_to_8bytes_array(data)) as i64
    } else if cfg!(target_endian = "big") {
        u64::from_be_bytes(slice_to_8bytes_array(data)) as i64
    } else {
        panic!("Unknown endianness.");
    }
}

fn mysql_common_value_to_json_string(val: &Value, kind: ColumnType) -> String {
    match *val {
        Value::Date(y, m, d, ..) if kind == ColumnType::MYSQL_TYPE_DATE => {
            format!("\"{y:04}-{m:02}-{d:02}\"")
        }
        Value::Date(year, month, day, hour, minute, second, micros) => format!(
            "\"{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{micros:06}\""
        ),
        Value::Time(neg, d, h, i, s, u) => {
            assert_eq!(d, 0);
            if neg {
                format!("\"-{:02}:{:02}:{:02}.{:06}\"", u32::from(h), i, s, u)
            } else {
                format!("\"{:02}:{:02}:{:02}.{:06}\"", u32::from(h), i, s, u)
            }
        }
        _ => val.as_sql(true),
    }
}

fn binary_temporal_to_json_string(
    data: &[u8],
    kind: ColumnType,
    temporal_from_packed_func: fn(i64) -> Value,
) -> String {
    let packed = temporal_packed_from_binary(data);
    let val = temporal_from_packed_func(packed);
    mysql_common_value_to_json_string(&val, kind)
}

fn write_binlog_json_opaque(out: &mut String, v: &OpaqueValue) -> ReadySetResult<()> {
    match v.value_type() {
        ColumnType::MYSQL_TYPE_NEWDECIMAL => {
            let data = v.data_raw();
            let decimal = binlog::decimal::Decimal::read_bin(
                &data[2..],
                data[0] as usize,
                data[1] as usize,
                false,
            )?;
            write!(out, "{decimal}").map_err(|e| internal_err!("{e}"))?;
        }

        ColumnType::MYSQL_TYPE_TIME => out.push_str(&binary_temporal_to_json_string(
            v.data_raw(),
            v.value_type(),
            binlog::misc::time_from_packed,
        )),

        ColumnType::MYSQL_TYPE_DATETIME
        | ColumnType::MYSQL_TYPE_TIMESTAMP
        | ColumnType::MYSQL_TYPE_DATE => out.push_str(&binary_temporal_to_json_string(
            v.data_raw(),
            v.value_type(),
            binlog::misc::datetime_from_packed,
        )),

        _ => {
            return Err(unsupported_err!(
                "Can not handle opaque value for column type {:?}",
                v.value_type()
            ));
        }
    }
    Ok(())
}

/// Convert a binlog JSON value into the text MySQL returns for it. `dot_zero` is passed to
/// [`write_mysql_json_double`].
pub(crate) fn binlog_json_to_df_value(
    val: &jsonb::Value,
    dot_zero: bool,
) -> ReadySetResult<DfValue> {
    let mut out = String::with_capacity(64);
    write_binlog_json(&mut out, val, dot_zero)?;
    Ok(DfValue::from(out))
}

fn push_int(out: &mut String, x: impl itoa::Integer) {
    out.push_str(itoa::Buffer::new().format(x));
}

fn write_binlog_json(out: &mut String, val: &jsonb::Value, dot_zero: bool) -> ReadySetResult<()> {
    match val {
        jsonb::Value::Null => out.push_str("null"),
        jsonb::Value::Bool(x) => out.push_str(if *x { "true" } else { "false" }),
        jsonb::Value::I16(x) => push_int(out, *x),
        jsonb::Value::U16(x) => push_int(out, *x),
        jsonb::Value::I32(x) => push_int(out, *x),
        jsonb::Value::U32(x) => push_int(out, *x),
        jsonb::Value::I64(x) => push_int(out, *x),
        jsonb::Value::U64(x) => push_int(out, *x),
        jsonb::Value::F64(x) => write_mysql_json_double(out, *x, dot_zero),
        jsonb::Value::String(x) => write_mysql_json_string(
            out,
            str::from_utf8(x.str_raw())
                .map_err(|e| internal_err!("Invalid UTF-8 in JSON value: {e}"))?,
        ),
        jsonb::Value::SmallArray(x) => write_binlog_json_array::<Small>(out, x, dot_zero)?,
        jsonb::Value::LargeArray(x) => write_binlog_json_array::<Large>(out, x, dot_zero)?,
        jsonb::Value::SmallObject(x) => write_binlog_json_object::<Small>(out, x, dot_zero)?,
        jsonb::Value::LargeObject(x) => write_binlog_json_object::<Large>(out, x, dot_zero)?,
        jsonb::Value::Opaque(x) => write_binlog_json_opaque(out, x)?,
    }
    Ok(())
}

/// Converts the values of a row image. `columns` holds the table map column index of each value,
/// in image order: the set bits of the rows event's column bitmap for that image. Column names
/// depend on `binlog_row_metadata`, so they do not identify columns.
fn binlog_row_to_noria_row(
    binlog_row: &BinlogRow,
    columns: &[usize],
    tme: &binlog::events::TableMapEvent<'static>,
    collation_vec: &[Option<u16>],
    signedness_vec: &[Option<bool>],
    json_double_dot_zero: bool,
) -> ReadySetResult<Vec<DfValue>> {
    if binlog_row.len() != columns.len() {
        return Err(internal_err!(
            "Row image has {} values but its column bitmap has {} columns",
            binlog_row.len(),
            columns.len()
        ));
    }
    binlog_row
        .columns()
        .iter()
        .zip(columns)
        .enumerate()
        .map(|(idx, (col, &tme_idx))| {
            match binlog_row.as_ref(idx).unwrap() {
                BinlogValue::Value(val) => {
                    let (kind, meta) = (
                        tme.get_column_type(tme_idx)
                            .map_err(|e| internal_err!("Unable to get column type {}", e))?
                            .unwrap(),
                        tme.get_column_metadata(tme_idx).unwrap(),
                    );
                    debug_assert!(
                        !kind.is_character_type() || collation_vec[tme_idx].is_some(),
                        "Unexpected column type {kind:?} has no collation; val={val:?}, meta={meta:?}, col={col:?}",
                    );
                    let collation = collation_vec[tme_idx].unwrap_or(0);
                    let unsigned = signedness_vec[tme_idx].unwrap_or(false);
                    // `BLOB` columns have `BINARY_FLAG` set in snapshot, but not here. However, the
                    // collation should be correctly set to binary here, though it's not over there.
                    let binary = col.flags().contains(ColumnFlags::BINARY_FLAG)
                        || collation == CollationId::BINARY as u16
                        || col.character_set() == CollationId::BINARY as u16;
                    binlog_val_to_noria_val(val, kind, meta, collation, unsigned, binary)
                }
                BinlogValue::Jsonb(val) => binlog_json_to_df_value(val, json_double_dot_zero),
                _ => Err(internal_err!("Expected a value in WRITE_ROWS_EVENT")),
            }
        })
        .collect()
}

#[async_trait]
impl Connector for MySqlBinlogConnector {
    async fn next_action(
        &mut self,
        _: &ReplicationOffset,
        until: Option<&ReplicationOffset>,
    ) -> ReadySetResult<(Vec<ReplicationAction>, ReplicationOffset)> {
        self.next_action_inner(until).await
    }

    fn deny_replication(&mut self, schema: &str, table: &str) {
        self.table_filter.deny_replication(schema, table);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use readyset_client::TableOperation;

    #[test]
    fn unsigned_columns_read_from_a_binlog_without_signedness() {
        // MySQL 5.7 writes no signedness, so the largest value of each unsigned type comes as -1.
        let read = |kind, unsigned| {
            binlog_val_to_noria_val(&Value::Int(-1), kind, &[], 0, unsigned, false).unwrap()
        };
        for (kind, max) in [
            (ColumnType::MYSQL_TYPE_TINY, u64::from(u8::MAX)),
            (ColumnType::MYSQL_TYPE_SHORT, u64::from(u16::MAX)),
            (ColumnType::MYSQL_TYPE_INT24, 0xFF_FFFF),
            (ColumnType::MYSQL_TYPE_LONG, u64::from(u32::MAX)),
            (ColumnType::MYSQL_TYPE_LONGLONG, u64::MAX),
        ] {
            assert_eq!(read(kind, true), DfValue::UnsignedInt(max), "{kind:?}");
            assert_eq!(read(kind, false), DfValue::Int(-1), "{kind:?}");
        }
    }

    fn make_relation(name: &str) -> Relation {
        Relation::new(Some("test_db".into()), SqlIdentifier::from(name))
    }

    fn make_position(pos: u64) -> ReplicationOffset {
        ReplicationOffset::MySql(
            MySqlPosition::from_file_name_and_position("binlog.000001".to_string(), pos)
                .expect("valid position"),
        )
    }

    fn make_table_action(table_name: &str, row_values: Vec<i32>) -> ReplicationAction {
        ReplicationAction::TableAction {
            table: make_relation(table_name),
            actions: row_values
                .into_iter()
                .enumerate()
                .map(|(i, v)| {
                    (
                        TableOperation::Insert(vec![DfValue::from(v)]),
                        make_position(100 + i as u64),
                    )
                })
                .collect(),
        }
    }

    fn parse_create_table(sql: &str) -> CreateTableStatement {
        readyset_sql_parsing::parse_create_table(readyset_sql::Dialect::MySQL, sql).expect("parses")
    }

    #[test]
    fn table_schemas_key_is_always_qualified() {
        assert_eq!(
            MySqlBinlogConnector::table_schemas_key(&Relation::from("users"), "test_db"),
            make_relation("users")
        );
        assert_eq!(
            MySqlBinlogConnector::table_schemas_key(&make_relation("users"), "other_db"),
            make_relation("users")
        );
    }

    #[test]
    fn cache_created_table_qualifies_key() {
        let mut cache = HashMap::new();
        let statement = parse_create_table("CREATE TABLE users (id INT, name VARCHAR(8))");
        MySqlBinlogConnector::cache_created_table(&mut cache, &statement, "test_db");

        assert!(cache.contains_key(&make_relation("users")));
        assert!(!cache.contains_key(&Relation::from("users")));
    }

    #[test]
    fn apply_ddl_drop_schema_evicts_only_that_schema() {
        let body = parse_create_table("CREATE TABLE t (id INT)")
            .body
            .expect("parses");
        let kept = Relation::new(Some("other_db".into()), SqlIdentifier::from("t"));
        let mut cache = HashMap::from([
            (make_relation("users"), body.clone()),
            (make_relation("orders"), body.clone()),
            (kept.clone(), body),
        ]);
        let mut changes = vec![Change::DropSchema("test_db".into())];
        MySqlBinlogConnector::apply_ddl_to_table_schemas(&mut cache, &mut changes, None, "test_db");

        assert_eq!(cache.into_keys().collect::<Vec<_>>(), [kept]);
    }

    #[test]
    fn apply_ddl_without_server_charset_still_rewrites_binary_collation() {
        let mut cache = HashMap::new();
        let statement =
            parse_create_table("CREATE TABLE users (id INT, name CHAR(10) COLLATE binary)");
        let mut changes = vec![Change::CreateTable {
            statement,
            pg_meta: None,
        }];
        MySqlBinlogConnector::apply_ddl_to_table_schemas(&mut cache, &mut changes, None, "test_db");

        let body = cache.get(&make_relation("users")).expect("table cached");
        let name = body
            .fields
            .iter()
            .find(|field| field.column.name == "name")
            .expect("name column exists");
        assert_eq!(name.sql_type, SqlType::Binary(Some(10)));
    }

    #[test]
    fn apply_ddl_without_server_charset_still_propagates_explicit_charset() {
        let mut cache = HashMap::new();
        let statement =
            parse_create_table("CREATE TABLE users (id INT, name VARCHAR(8)) CHARACTER SET latin1");
        let mut changes = vec![Change::CreateTable {
            statement,
            pg_meta: None,
        }];
        MySqlBinlogConnector::apply_ddl_to_table_schemas(&mut cache, &mut changes, None, "test_db");

        let body = cache.get(&make_relation("users")).expect("table cached");
        let name = body
            .fields
            .iter()
            .find(|field| field.column.name == "name")
            .expect("name column exists");
        assert!(name.get_charset().is_some());
    }

    #[test]
    fn cache_created_table_if_not_exists_evicts() {
        let existing =
            parse_create_table("CREATE TABLE users (id INT, name VARCHAR(8) CHARACTER SET latin1)");
        let mut cache =
            HashMap::from([(make_relation("users"), existing.body.expect("body parses"))]);

        let replayed = parse_create_table(
            "CREATE TABLE IF NOT EXISTS test_db.users \
             (id INT, name VARCHAR(8) CHARACTER SET utf8mb4)",
        );
        MySqlBinlogConnector::cache_created_table(&mut cache, &replayed, "test_db");

        assert!(!cache.contains_key(&make_relation("users")));
    }

    #[test]
    fn cache_created_table_without_a_body_evicts() {
        let existing =
            parse_create_table("CREATE TABLE users (id INT, name VARCHAR(8) CHARACTER SET latin1)");
        let mut cache =
            HashMap::from([(make_relation("users"), existing.body.expect("body parses"))]);

        let unparsed = parse_create_table("CREATE TABLE users LIKE other_users");
        assert!(unparsed.body.is_err(), "expected a statement with no body");
        MySqlBinlogConnector::cache_created_table(&mut cache, &unparsed, "test_db");

        assert!(!cache.contains_key(&make_relation("users")));
    }

    #[test]
    fn ddl_without_a_server_charset_still_invalidates() {
        let existing =
            parse_create_table("CREATE TABLE users (id INT, name VARCHAR(8) CHARACTER SET latin1)");
        let mut cache =
            HashMap::from([(make_relation("users"), existing.body.expect("body parses"))]);

        let mut changes = vec![Change::Drop {
            name: Relation::from("users"),
            if_exists: false,
        }];
        MySqlBinlogConnector::apply_ddl_to_table_schemas(&mut cache, &mut changes, None, "test_db");

        assert!(!cache.contains_key(&make_relation("users")));
    }

    #[test]
    fn merge_table_actions_creates_new_entry() {
        let mut map = HashMap::new();
        let action = make_table_action("users", vec![1, 2, 3]);
        MySqlBinlogConnector::merge_table_actions(&mut map, action);

        assert_eq!(map.len(), 1);
        let entry = map.get(&make_relation("users")).expect("entry exists");
        if let ReplicationAction::TableAction { actions, .. } = entry {
            assert_eq!(actions.len(), 3);
        } else {
            panic!("expected TableAction");
        }
    }

    #[test]
    fn merge_table_actions_extends_existing() {
        let mut map = HashMap::new();
        let action1 = make_table_action("users", vec![1, 2]);
        let action2 = make_table_action("users", vec![3, 4]);
        MySqlBinlogConnector::merge_table_actions(&mut map, action1);
        MySqlBinlogConnector::merge_table_actions(&mut map, action2);

        assert_eq!(map.len(), 1);
        let entry = map.get(&make_relation("users")).expect("entry exists");
        if let ReplicationAction::TableAction { actions, .. } = entry {
            assert_eq!(actions.len(), 4);
        } else {
            panic!("expected TableAction");
        }
    }

    #[test]
    fn merge_table_actions_separate_tables() {
        let mut map = HashMap::new();
        let action1 = make_table_action("users", vec![1]);
        let action2 = make_table_action("posts", vec![2]);
        MySqlBinlogConnector::merge_table_actions(&mut map, action1);
        MySqlBinlogConnector::merge_table_actions(&mut map, action2);

        assert_eq!(map.len(), 2);
        assert!(map.contains_key(&make_relation("users")));
        assert!(map.contains_key(&make_relation("posts")));
    }

    #[test]
    fn merge_table_actions_ignores_empty() {
        let mut map = HashMap::new();
        MySqlBinlogConnector::merge_table_actions(&mut map, ReplicationAction::Empty);
        assert!(map.is_empty());
    }

    #[test]
    fn merge_table_actions_preserves_order() {
        let mut map = HashMap::new();
        let action1 = make_table_action("users", vec![10, 20]);
        let action2 = make_table_action("users", vec![30, 40]);
        MySqlBinlogConnector::merge_table_actions(&mut map, action1);
        MySqlBinlogConnector::merge_table_actions(&mut map, action2);

        let entry = map.get(&make_relation("users")).expect("entry exists");
        if let ReplicationAction::TableAction { actions, .. } = entry {
            // Verify ordering: 10, 20, 30, 40
            let values: Vec<_> = actions
                .iter()
                .filter_map(|(op, _)| match op {
                    TableOperation::Insert(row) => Some(row[0].clone()),
                    _ => None,
                })
                .collect();
            assert_eq!(
                values,
                vec![
                    DfValue::from(10),
                    DfValue::from(20),
                    DfValue::from(30),
                    DfValue::from(40)
                ]
            );
        } else {
            panic!("expected TableAction");
        }
    }
}
