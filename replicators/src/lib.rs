pub mod db_util;
pub(crate) mod mysql_connector;
pub(crate) mod noria_adapter;
pub(crate) mod postgres_connector;
pub mod replication_lag_reporter;
pub(crate) mod row_diagnostics;
pub mod table_filter;
mod verify;
pub mod write_watermark;

use std::time::{Duration, Instant};

use metrics::{gauge, Gauge};
pub use mysql_connector::{is_gtid_mode_enabled, MYSQL_INTERNAL_DBS};
pub use noria_adapter::{
    cleanup, cleanup_catalog, replication_slot_name, resnapshot_slot_name, NoriaAdapter,
};
use readyset_client::{TableStatus, TABLE_STATUS_REPORT_INTERVAL};
use readyset_errors::ReadySetError;
use readyset_sql::ast::{Relation, SqlIdentifier};
pub use replication_offset::mysql::MySqlPosition;
pub use replication_offset::postgres::PostgresPosition;
use strum::EnumDiscriminants;
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, info};
pub use verify::{verify_replication_catalogs, verify_replication_limits, verify_replication_slot};

/// Event notification sent from the replicator to the controller.
/// Convert a binlog JSON value the way MySQL replication does. Exposed for benchmarks only.
#[cfg(feature = "bench")]
#[doc(hidden)]
pub fn bench_binlog_json_to_df_value(
    val: &mysql_common::binlog::jsonb::Value,
) -> readyset_errors::ReadySetResult<readyset_data::DfValue> {
    mysql_connector::binlog_json_to_df_value(val, true)
}

#[derive(Debug, EnumDiscriminants)]
pub enum ControllerMessage {
    /// The replicator of `catalog` is about to begin a snapshot (initial or re-snapshot)
    SnapshotStarting { catalog: Option<SqlIdentifier> },
    /// The replicator of `catalog` finished an initial base table snapshot
    SnapshotDone { catalog: Option<SqlIdentifier> },
    /// The replicator of `catalog` finished startup and entered the main replication loop
    ReplicationStarted { catalog: Option<SqlIdentifier> },
    /// The replicator encountered an unrecoverable error
    UnrecoverableError(ReadySetError),
    /// The replicator of `catalog` encountered an error that caused it to restart, but the error
    /// could be recoverable. The controller is notified so that it can update status for the user.
    RecoverableError {
        catalog: Option<SqlIdentifier>,
        error: ReadySetError,
    },
    /// The controller requested that the replicator enter maintenance mode
    EnterMaintenanceMode,
    /// The controller requested that the replicator exit maintenance mode
    ExitMaintenanceMode,
    /// The controller stopped replicating `catalog` and dropped its relations
    CatalogDropped { catalog: SqlIdentifier },
}

/// Event notification sent to the replicator.
pub enum ReplicatorMessage {
    /// Drop the specified table and require a new partial snapshot
    ResnapshotTable { table: Relation },
    /// Add new tables to the replicator filter
    AddTables { tables: Vec<Relation> },
}

/// A handle to the metric we use to track the number of tables currently snapshotting. To use this
/// handle, just keep it in scope while the table is snapshotting; once the handle is dropped, the
/// gauge will be decremented. The type is designed to ensure that we *always* 1) increment the
/// gauge when the handle is created and 2) decrement the gauge when the handle is dropped.
struct TablesSnapshottingGaugeGuard(Gauge);

impl TablesSnapshottingGaugeGuard {
    /// Creates a new handle and increments the gauge by 1. The gauge is automatically decremented
    /// when the handle is dropped.
    fn new() -> Self {
        let gauge = gauge!(metric::REPLICATOR_TABLES_SNAPSHOTTING);
        gauge.increment(1.0);
        Self(gauge)
    }
}

impl Drop for TablesSnapshottingGaugeGuard {
    fn drop(&mut self) {
        self.0.decrement(1.0);
    }
}

/// Provide a simplistic human-readable estimate for how much time remains to complete an operation
fn estimate_remaining_time(elapsed: Duration, progress: usize, total: usize) -> String {
    // If we have progress greater than total (inaccurate estimate for total)
    if progress > total {
        return format!("{:02}:{:02}:{:02}", 0, 0, 0);
    }
    // Do normal calculation
    let estimated_length = elapsed.div_f64(progress as f64).mul_f64(total as f64);
    let remaining = estimated_length.saturating_sub(elapsed);
    let seconds = remaining.as_secs() % 60;
    let minutes = (remaining.as_secs() / 60) % 60;
    let hours = (remaining.as_secs() / 60) / 60;
    format!("{hours:02}:{minutes:02}:{seconds:02}")
}

/// Report snapshot progress if the report interval has elapsed.
#[allow(clippy::too_many_arguments)]
pub(crate) fn report_snapshot_progress(
    table: &Relation,
    start: Instant,
    progress: usize,
    total: usize,
    log_interval_s: u16,
    last_log: &mut Instant,
    last_status: &mut Instant,
    table_status_tx: &UnboundedSender<(Relation, TableStatus)>,
) {
    fn percent(progress: usize, total: usize) -> f64 {
        let percent = progress as f64 / total as f64 * 100.0;
        percent.clamp(0.0, 99.99)
    }

    if last_status.elapsed() >= TABLE_STATUS_REPORT_INTERVAL {
        let percent = percent(progress, total);
        if let Err(err) =
            table_status_tx.send((table.clone(), TableStatus::Snapshotting(Some(percent))))
        {
            debug!(
                error = %err,
                table = %table.display_unquoted(),
                "Failed to notify controller of snapshotting progress",
            );
        }
        *last_status = Instant::now();
    }
    if log_interval_s == 0 || last_log.elapsed().as_secs() < log_interval_s as u64 {
        return;
    }
    if total <= 1 {
        info!(rows_replicated = %progress, "Snapshotting progress");
        *last_log = Instant::now();
        return;
    }

    let percent = format!("{:.2}%", percent(progress, total));
    let estimate = estimate_remaining_time(start.elapsed(), progress, total);
    info!(
        rows_replicated = %progress,
        rows_estimated = %total,
        progress = %percent,
        %estimate,
        "Snapshotting progress"
    );
    *last_log = Instant::now();
}
