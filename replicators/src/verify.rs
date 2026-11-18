//! Checks of the upstream that run before Readyset replicates a database.

use std::collections::HashSet;
use std::iter;

use database_utils::{
    DatabaseConnection, DatabaseError, DatabaseType, QueryableConnection, UpstreamConfig,
};
use readyset_errors::{ReadySetError, ReadySetResult};
use readyset_sql::ast::SqlIdentifier;
use readyset_sql::Dialect;
use tracing::info;

use crate::{replication_slot_name, resnapshot_slot_name};

fn bad_request(message: String) -> ReadySetError {
    ReadySetError::BadRequest(message)
}

/// Check that `config.replication_catalogs` is a valid set of databases to replicate in addition
/// to the CDC URL's database.
pub fn verify_replication_catalogs(config: &UpstreamConfig) -> ReadySetResult<()> {
    let servers = config.cdc_servers()?;
    if servers.database_type() != DatabaseType::PostgreSQL {
        return Err(bad_request(
            "replicating multiple databases requires a PostgreSQL upstream".into(),
        ));
    }
    let mut catalogs = HashSet::new();
    for catalog in &config.replication_catalogs {
        if catalog.is_empty() {
            return Err(bad_request("replicated database name is empty".into()));
        }
        if Some(catalog.as_str()) == servers.db_name() {
            return Err(bad_request(format!("{catalog} is the CDC URL's database")));
        }
        if !catalogs.insert(catalog) {
            return Err(bad_request(format!(
                "database {catalog} listed more than once"
            )));
        }
    }
    // The slots of these databases end in an underscore and an 8 character hash.
    if let Some(server_id) = &config.replication_server_id {
        if server_id.0.len() > 34 {
            return Err(bad_request(
                "--replication-server-id must be 34 characters or fewer to replicate multiple \
                 databases"
                    .into(),
            ));
        }
    }
    Ok(())
}

/// A Postgres logical replication slot is bound to the database it was created in, but slot names
/// are unique across the whole cluster. If a slot with the name Readyset would use already exists
/// for a different database, Readyset cannot use it and the replicator would otherwise crash-loop
/// on `START_REPLICATION`. Fail fast here with an actionable message instead.
///
/// `conn` must be connected to `catalog`.
pub async fn verify_replication_slot(
    conn: &mut DatabaseConnection,
    config: &UpstreamConfig,
    catalog: Option<&SqlIdentifier>,
) -> ReadySetResult<()> {
    match conn.dialect() {
        Dialect::PostgreSQL => {}
        Dialect::MySQL => return Ok(()),
    }

    let slot_name = replication_slot_name(config, catalog);
    let query_failed = |e: DatabaseError| {
        ReadySetError::ReplicationFailed(format!("Failed to query replication slots: {e}"))
    };
    let row = conn
        .query(&format!(
            "SELECT database, current_database() FROM pg_replication_slots \
             WHERE slot_name = '{slot_name}'"
        ))
        .await
        .map_err(query_failed)?
        .into_iter()
        .next();

    if let Some(row) = row {
        let owning_db: String = row.get(0).map_err(query_failed)?;
        let current_db: String = row.get(1).map_err(query_failed)?;
        if owning_db != current_db {
            return Err(bad_request(format!(
                "Replication slot \"{slot_name}\" already exists for database \"{owning_db}\", \
                 but this instance replicates \"{current_db}\". Use a distinct \
                 --replication-server-id per Readyset deployment connected to the same upstream \
                 cluster, or drop the stale slot."
            )));
        }
    }

    info!(slot = slot_name, "Verified replication slot");
    Ok(())
}

/// Check that the upstream has enough replication slots and wal senders for the URL's database and
/// each of `catalogs`. Each database uses one wal sender and up to two slots, for replication and
/// resnapshot. Slots and active wal senders that belong to anyone else count against the limits.
pub async fn verify_replication_limits(
    conn: &mut DatabaseConnection,
    config: &UpstreamConfig,
    catalogs: &[String],
) -> ReadySetResult<()> {
    match conn.dialect() {
        Dialect::PostgreSQL => {}
        Dialect::MySQL => return Ok(()),
    }

    let catalogs: Vec<SqlIdentifier> = catalogs.iter().map(|c| c.as_str().into()).collect();
    let own_slots = iter::once(None)
        .chain(catalogs.iter().map(Some))
        .flat_map(|catalog| {
            let slot = replication_slot_name(config, catalog);
            [resnapshot_slot_name(&slot), slot]
        })
        .map(|slot| format!("'{slot}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let query_failed = |e: DatabaseError| {
        ReadySetError::ReplicationFailed(format!("Failed to query replication limits: {e}"))
    };
    let row = conn
        .query(&format!(
            "SELECT current_setting('max_replication_slots')::int, \
             current_setting('max_wal_senders')::int, \
             (SELECT count(*)::int FROM pg_replication_slots WHERE slot_name NOT IN ({own_slots})), \
             (SELECT count(*)::int FROM pg_stat_replication r WHERE NOT EXISTS \
              (SELECT 1 FROM pg_replication_slots s \
               WHERE s.active_pid = r.pid AND s.slot_name IN ({own_slots})))"
        ))
        .await
        .and_then(|rows| rows.into_iter().get_single_row())
        .map_err(query_failed)?;
    let max_slots: i32 = row.get(0).map_err(query_failed)?;
    let max_senders: i32 = row.get(1).map_err(query_failed)?;
    let other_slots: i32 = row.get(2).map_err(query_failed)?;
    let other_senders: i32 = row.get(3).map_err(query_failed)?;

    // The URL's database is not in `catalogs`.
    let databases = catalogs.len() as i32 + 1;
    let needed = 2 * databases;
    if max_slots - other_slots < needed {
        return Err(bad_request(format!(
            "Upstream max_replication_slots is {max_slots} with {other_slots} slots used by \
             others, but Readyset needs {needed}"
        )));
    }
    if max_senders - other_senders < databases {
        return Err(bad_request(format!(
            "Upstream max_wal_senders is {max_senders} with {other_senders} used by others, but \
             Readyset needs {databases}"
        )));
    }

    info!("Verified replication limits");
    Ok(())
}
