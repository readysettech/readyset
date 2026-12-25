//! MySQL tables whose snapshot fails.
//!
//! The snapshot takes `LOCK TABLES ... READ` on each table to pin its binlog position. A table
//! whose snapshot cannot start, such as one the replication user may not lock, is marked not
//! replicated, so queries against it go to the upstream, while every other table is snapshotted
//! and cached as usual.

use mysql_async::Conn;
use mysql_async::prelude::Queryable;
use readyset_adapter::backend::MigrationMode;
use readyset_adapter::query_status_cache::MigrationStyle;
use readyset_client_metrics::QueryDestination;
use readyset_client_test_helpers::mysql_helpers::{self, MySQLAdapter, last_query_info};
use readyset_client_test_helpers::{TestBuilder, TestShutdownSender};
use readyset_server::Handle;
use readyset_util::eventually;
use test_utils::{tags, upstream};

const USER: &str = "rs_lock_denied";
const PASSWORD: &str = "rs_lock_denied_pw";
/// The replication user may read this database but not lock its tables.
const DENIED_DB: &str = "lock_denied_a";
/// The replication user may read and lock this database.
const ALLOWED_DB: &str = "lock_denied_b";

/// Creates `DENIED_DB.big` with 5 rows, `ALLOWED_DB.small` with 3 rows, and the replication user.
/// Returns a root connection to the upstream.
async fn setup_upstream() -> Conn {
    mysql_helpers::recreate_database(DENIED_DB).await;
    mysql_helpers::recreate_database(ALLOWED_DB).await;
    let mut upstream = Conn::new(mysql_helpers::upstream_config()).await.unwrap();
    for stmt in [
        format!("CREATE TABLE {DENIED_DB}.big (id INT PRIMARY KEY, a INT)"),
        format!("INSERT INTO {DENIED_DB}.big VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)"),
        format!("CREATE TABLE {ALLOWED_DB}.small (id INT PRIMARY KEY, v INT)"),
        format!("INSERT INTO {ALLOWED_DB}.small VALUES (1, 1), (2, 2), (3, 3)"),
        format!("DROP USER IF EXISTS '{USER}'@'%'"),
        format!("CREATE USER '{USER}'@'%' IDENTIFIED BY '{PASSWORD}'"),
        format!("GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD ON *.* TO '{USER}'@'%'"),
        format!("GRANT SELECT, SHOW VIEW ON {DENIED_DB}.* TO '{USER}'@'%'"),
        format!("GRANT SELECT, SHOW VIEW, LOCK TABLES ON {ALLOWED_DB}.* TO '{USER}'@'%'"),
    ] {
        upstream.query_drop(stmt).await.unwrap();
    }
    upstream
}

/// Starts Readyset replicating both tables as the replication user, and waits until `big` has
/// been marked not replicated and the snapshot has finished.
async fn start_readyset() -> (Conn, Handle, TestShutdownSender<MySQLAdapter>) {
    let url: database_utils::DatabaseURL = MySQLAdapter::url_with_db(ALLOWED_DB).parse().unwrap();
    let replication_url = format!(
        "mysql://{USER}:{PASSWORD}@{}:{}/{ALLOWED_DB}",
        url.host().unwrap(),
        url.port()
    );
    let (opts, mut handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_url(&replication_url)
        .replication_tables(format!("{DENIED_DB}.big,{ALLOWED_DB}.small"))
        .fallback(true)
        .migration_mode(MigrationMode::OutOfBand)
        .migration_style(MigrationStyle::Explicit)
        .build::<MySQLAdapter>()
        .await;

    eventually!(run_test: {
        big_not_replicated_reason(&mut handle).await
    }, then_assert: |reason| {
        let reason = reason.expect("big is still replicated");
        assert!(reason.contains("Access denied"), "{reason}");
    });
    handle.backend_ready().await;

    (Conn::new(opts).await.unwrap(), handle, shutdown_tx)
}

/// Why `DENIED_DB.big` is not replicated, or `None` while it is replicated.
async fn big_not_replicated_reason(handle: &mut Handle) -> Option<String> {
    handle
        .non_replicated_relations()
        .await
        .unwrap()
        .into_iter()
        .find(|r| {
            r.name.schema.as_ref().map(|s| s.as_str()) == Some(DENIED_DB)
                && r.name.name.as_str() == "big"
        })
        .map(|r| format!("{:?}", r.reason))
}

/// Runs `SELECT count(*)` over `table` and returns the count and where it was served from.
async fn count(rs: &mut Conn, table: &str) -> (i64, QueryDestination) {
    let (count,): (i64,) = rs
        .query_first(format!("SELECT count(*) FROM {table}"))
        .await
        .unwrap()
        .unwrap();
    (count, last_query_info(rs).await.destination)
}

async fn teardown(mut upstream: Conn, shutdown_tx: TestShutdownSender<MySQLAdapter>) {
    shutdown_tx.shutdown().await;
    for stmt in [
        format!("DROP DATABASE {DENIED_DB}"),
        format!("DROP DATABASE {ALLOWED_DB}"),
        format!("DROP USER IF EXISTS '{USER}'@'%'"),
    ] {
        upstream.query_drop(stmt).await.unwrap();
    }
}

/// A table that cannot be locked is served by the upstream and refuses a deep cache; the table
/// that can be locked is snapshotted and cached. Once the replication user may lock the table,
/// `ALTER READYSET ADD TABLES` snapshots it without resetting the rest of the deployment.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn lock_denied_table_is_proxied_until_granted_and_added() {
    readyset_tracing::init_test_logging();
    let mut upstream = setup_upstream().await;
    let (mut rs, mut handle, shutdown_tx) = start_readyset().await;

    let (big, destination) = count(&mut rs, &format!("{DENIED_DB}.big")).await;
    assert_eq!(big, 5);
    assert!(
        matches!(destination, QueryDestination::Upstream),
        "{destination:?}"
    );
    assert!(
        rs.query_drop(format!(
            "CREATE DEEP CACHE FROM SELECT count(*) FROM {DENIED_DB}.big"
        ))
        .await
        .is_err(),
        "a deep cache over a table that was never snapshotted was accepted"
    );

    rs.query_drop(format!(
        "CREATE DEEP CACHE FROM SELECT count(*) FROM {ALLOWED_DB}.small"
    ))
    .await
    .unwrap();
    eventually!(run_test: {
        count(&mut rs, &format!("{ALLOWED_DB}.small")).await
    }, then_assert: |(small, destination)| {
        assert_eq!(small, 3);
        assert!(
            matches!(destination, QueryDestination::Readyset(_)),
            "{destination:?}"
        );
    });

    // Once the replication user may lock big, ALTER READYSET ADD TABLES snapshots and caches it.
    upstream
        .query_drop(format!(
            "GRANT LOCK TABLES ON {DENIED_DB}.* TO '{USER}'@'%'"
        ))
        .await
        .unwrap();
    rs.query_drop(format!("ALTER READYSET ADD TABLES {DENIED_DB}.big"))
        .await
        .unwrap();
    eventually!(run_test: {
        big_not_replicated_reason(&mut handle).await
    }, then_assert: |reason| {
        assert_eq!(reason, None, "big is still not replicated");
    });
    handle.backend_ready().await;

    rs.query_drop(format!(
        "CREATE DEEP CACHE FROM SELECT count(*) FROM {DENIED_DB}.big"
    ))
    .await
    .unwrap();
    eventually!(run_test: {
        count(&mut rs, &format!("{DENIED_DB}.big")).await
    }, then_assert: |(big, destination)| {
        assert_eq!(big, 5);
        assert!(
            matches!(destination, QueryDestination::Readyset(_)),
            "{destination:?}"
        );
    });

    teardown(upstream, shutdown_tx).await;
}
