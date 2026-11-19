//! Verifies that schema and caches survive a controller restart against the same consensus
//! store and base-table storage. Exercises the schema_catalog write-on-commit and the recovery
//! replay in `update_leader_state` end-to-end.

use std::assert_matches;

use mysql_async::Row;
use mysql_async::prelude::Queryable;
use readyset_adapter::backend::MigrationMode;
use readyset_adapter::query_status_cache::MigrationStyle;
use readyset_client::consensus::{AuthorityControl, CacheDDLRequest};
use readyset_client_metrics::QueryDestination;
use readyset_client_test_helpers::mysql_helpers::{self, MySQLAdapter, last_query_info};
use readyset_client_test_helpers::psql_helpers::PostgreSQLAdapter;
use readyset_client_test_helpers::{Adapter, TestBuilder, derive_test_name};
use readyset_data::Dialect;
use readyset_util::eventually;
use replication_offset::ReplicationOffset;
use replication_offset::postgres::PostgresPosition;
use test_utils::{tags, upstream};

async fn readyset_status(conn: &mut mysql_async::Conn) -> String {
    let rows: Vec<Row> = conn.query("SHOW READYSET STATUS").await.unwrap();
    rows.iter()
        .find(|r| r.get::<String, _>(0).unwrap() == "Status")
        .expect("Status row not found")
        .get::<String, _>(1)
        .unwrap()
}

async fn cache_names(conn: &mut mysql_async::Conn) -> Vec<String> {
    let caches: Vec<Row> = conn.query("SHOW CACHES").await.unwrap();
    let mut names: Vec<String> = caches.iter().map(|r| r.get(1).unwrap()).collect();
    names.sort();
    names
}

fn cache_id_and_name(rows: &[Row]) -> (String, String) {
    let row = rows.first().expect("no caches");
    (
        row.get::<String, _>(0).unwrap(),
        row.get::<String, _>(1).unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn cache_and_schema_survive_controller_restart() {
    readyset_tracing::init_test_logging();
    let db_name = "controller_restart_recovery";
    mysql_helpers::recreate_database(db_name).await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    upstream_conn
        .query_drop("CREATE TABLE t (id INT PRIMARY KEY, val INT)")
        .await
        .unwrap();
    upstream_conn
        .query_drop("INSERT INTO t VALUES (1, 10), (2, 20)")
        .await
        .unwrap();

    // First boot: declare a cache, confirm it lands.
    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(db_name)
        .fallback(true)
        .build::<MySQLAdapter>()
        .await;

    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();

    eventually!(run_test: {
        readyset_status(&mut rs_conn).await
    }, then_assert: |status| {
        assert_eq!(status, "Online");
    });

    rs_conn
        .query_drop("CREATE CACHE FROM SELECT val FROM t WHERE id = ?")
        .await
        .unwrap();

    let caches: Vec<Row> = rs_conn.query("SHOW CACHES").await.unwrap();
    let created_cache = cache_id_and_name(&caches);
    // The cache was created without a name, so its implicit name is its query id.
    assert_eq!(created_cache.1, created_cache.0);

    drop(rs_conn);

    // Second boot: same store and storage dir. Schema and cache come back from the persisted
    // authority keys without re-issuing any DDL through the adapter.
    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;

    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();

    eventually! {
        let caches: Vec<Row> = rs_conn.query("SHOW CACHES").await.unwrap();
        !caches.is_empty()
    }

    // The replayed cache must keep the identity it had on the first boot, including the
    // implicit name derived from the query id at create time.
    let caches: Vec<Row> = rs_conn.query("SHOW CACHES").await.unwrap();
    assert_eq!(cache_id_and_name(&caches), created_cache);

    shutdown_tx.shutdown().await;
}

/// A view's DDL must stay in the persisted schema catalog after the view is compiled to
/// dataflow. The unrelated CREATE TABLE after the cache is created makes the controller
/// rewrite the persisted catalog at a point where the view is compiled; on restart, the view
/// must come back from the catalog so the cache over it can be recreated.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn view_cache_survives_controller_restart_after_unrelated_ddl() {
    readyset_tracing::init_test_logging();
    let db_name = "controller_restart_view_recovery";
    mysql_helpers::recreate_database(db_name).await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    upstream_conn
        .query_drop("CREATE TABLE t (id INT PRIMARY KEY, val INT)")
        .await
        .unwrap();
    upstream_conn
        .query_drop("INSERT INTO t VALUES (1, 10), (2, 20)")
        .await
        .unwrap();
    upstream_conn
        .query_drop("CREATE VIEW v AS SELECT id, val FROM t")
        .await
        .unwrap();

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(db_name)
        .fallback(true)
        .build::<MySQLAdapter>()
        .await;

    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();

    eventually!(run_test: {
        readyset_status(&mut rs_conn).await
    }, then_assert: |status| {
        assert_eq!(status, "Online");
    });

    // Compile the view to dataflow by caching a query over it.
    rs_conn
        .query_drop("CREATE CACHE FROM SELECT id, val FROM v WHERE id = ?")
        .await
        .unwrap();

    // Replicate an unrelated DDL change so the controller rewrites the persisted schema
    // catalog. The second cache doubles as the signal that the table has replicated.
    upstream_conn
        .query_drop("CREATE TABLE unrelated (id INT PRIMARY KEY)")
        .await
        .unwrap();
    eventually! {
        rs_conn
            .query_drop("CREATE CACHE FROM SELECT id FROM unrelated WHERE id = ?")
            .await
            .is_ok()
    }

    // The catalog rewrite triggered by the unrelated CREATE TABLE must still have the
    // view's DDL even though the view is compiled by this point.
    let entries = handle.authority().schema_catalog_entries().await.unwrap();
    assert!(
        entries.iter().any(|e| e
            .unparsed_stmt
            .contains(&format!("CREATE VIEW `{db_name}`.`v`"))),
        "view DDL missing from persisted schema catalog: {entries:?}"
    );

    drop(rs_conn);

    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;

    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();

    eventually! {
        let caches: Vec<Row> = rs_conn.query("SHOW CACHES").await.unwrap();
        caches.len() == 2
    }

    let val: Option<i32> = rs_conn
        .exec_first("SELECT val FROM v WHERE id = ?", (1,))
        .await
        .unwrap();
    assert_eq!(val, Some(10));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn a_cache_on_a_dropped_table_leaves_the_others_restored() {
    readyset_tracing::init_test_logging();
    let db_name = derive_test_name();
    mysql_helpers::recreate_database(&db_name).await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(&db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    upstream_conn
        .query_drop("CREATE TABLE t (id INT PRIMARY KEY, val INT)")
        .await
        .unwrap();
    upstream_conn
        .query_drop("CREATE TABLE dropped (id INT PRIMARY KEY, val INT)")
        .await
        .unwrap();

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&db_name)
        .fallback(true)
        .build::<MySQLAdapter>()
        .await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(run_test: {
        readyset_status(&mut rs_conn).await
    }, then_assert: |status| {
        assert_eq!(status, "Online");
    });

    // Dropping the middle cache's table upstream leaves its CREATE CACHE persisted, so the restart
    // refuses it.
    for create in [
        "CREATE CACHE first FROM SELECT val FROM t WHERE id = ?",
        "CREATE CACHE middle FROM SELECT val FROM dropped WHERE id = ?",
        "CREATE CACHE last FROM SELECT id FROM t WHERE val = ?",
    ] {
        rs_conn.query_drop(create).await.unwrap();
    }
    upstream_conn
        .query_drop("DROP TABLE dropped")
        .await
        .unwrap();
    eventually!(run_test: {
        cache_names(&mut rs_conn).await
    }, then_assert: |names| {
        assert_eq!(names, ["first", "last"]);
    });
    drop(rs_conn);

    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(run_test: {
        cache_names(&mut rs_conn).await
    }, then_assert: |names| {
        assert_eq!(names, ["first", "last"]);
    });

    shutdown_tx.shutdown().await;
}

/// Execute `query` as a prepared statement and return where it was served from.
async fn exec_destination(
    conn: &mut mysql_async::Conn,
    query: &str,
    param: i32,
) -> QueryDestination {
    let _: Option<i32> = conn.exec_first(query, (param,)).await.unwrap();
    last_query_info(conn).await.destination
}

/// A cache keeps its `UNTIL WRITE` or `ALWAYS` policy across a restart.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn transaction_policy_survives_restart() {
    readyset_tracing::init_test_logging();
    let db_name = derive_test_name();
    mysql_helpers::recreate_database(&db_name).await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(&db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    upstream_conn
        .query_drop("CREATE TABLE t (id INT PRIMARY KEY, val INT)")
        .await
        .unwrap();
    upstream_conn
        .query_drop("INSERT INTO t VALUES (1, 10), (2, 20)")
        .await
        .unwrap();

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&db_name)
        .migration_mode(MigrationMode::OutOfBand)
        .migration_style(MigrationStyle::Explicit)
        .fallback(true)
        .build::<MySQLAdapter>()
        .await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(run_test: {
        readyset_status(&mut rs_conn).await
    }, then_assert: |status| {
        assert_eq!(status, "Online");
    });

    let until_write = "SELECT val FROM t WHERE id = ?";
    let always = "SELECT id FROM t WHERE val = ?";
    for (policy, query) in [("UNTIL WRITE", until_write), ("ALWAYS", always)] {
        rs_conn
            .query_drop(format!("CREATE CACHE {policy} FROM {query}"))
            .await
            .unwrap();
    }
    drop(rs_conn);

    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually! {
        let caches: Vec<Row> = rs_conn.query("SHOW CACHES").await.unwrap();
        caches.len() == 2
    }

    // A prepare outside a transaction finds the restored cache before its policy is loaded.
    for (query, param) in [(until_write, 1), (always, 20)] {
        eventually!(run_test: {
            exec_destination(&mut rs_conn, query, param).await
        }, then_assert: |destination| {
            assert_matches!(destination, QueryDestination::Readyset(_));
        });
    }

    rs_conn.query_drop("BEGIN").await.unwrap();
    for (query, param) in [(until_write, 1), (always, 20)] {
        eventually!(run_test: {
            exec_destination(&mut rs_conn, query, param).await
        }, then_assert: |destination| {
            assert_matches!(destination, QueryDestination::Readyset(_));
        });
    }

    rs_conn
        .query_drop("UPDATE t SET val = 11 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(
        exec_destination(&mut rs_conn, until_write, 1).await,
        QueryDestination::Upstream
    );
    assert_matches!(
        exec_destination(&mut rs_conn, always, 20).await,
        QueryDestination::Readyset(_)
    );
    rs_conn.query_drop("ROLLBACK").await.unwrap();

    shutdown_tx.shutdown().await;
}

/// The first read after a restart finds a restored cache, even inside a transaction.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn first_read_in_transaction_after_restart_uses_cache() {
    readyset_tracing::init_test_logging();
    let db_name = derive_test_name();
    mysql_helpers::recreate_database(&db_name).await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(&db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    upstream_conn
        .query_drop("CREATE TABLE t (id INT PRIMARY KEY, val INT)")
        .await
        .unwrap();
    upstream_conn
        .query_drop("INSERT INTO t VALUES (1, 10), (2, 20)")
        .await
        .unwrap();

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&db_name)
        .migration_mode(MigrationMode::OutOfBand)
        .migration_style(MigrationStyle::Explicit)
        .fallback(true)
        .build::<MySQLAdapter>()
        .await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(run_test: {
        readyset_status(&mut rs_conn).await
    }, then_assert: |status| {
        assert_eq!(status, "Online");
    });
    rs_conn
        .query_drop("CREATE CACHE UNTIL WRITE FROM SELECT val FROM t WHERE id = ?")
        .await
        .unwrap();
    drop(rs_conn);

    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually! {
        cache_names(&mut rs_conn).await.len() == 1
    }
    // Leave the views synchronizer, which polls once a second here, the time for a poll.
    tokio::time::sleep(std::time::Duration::from_millis(2500)).await;

    rs_conn.query_drop("BEGIN").await.unwrap();
    let val: Option<i32> = rs_conn
        .query_first("SELECT val FROM t WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(val, Some(10));
    assert_matches!(
        last_query_info(&mut rs_conn).await.destination,
        QueryDestination::Readyset(_)
    );
    rs_conn.query_drop("ROLLBACK").await.unwrap();

    shutdown_tx.shutdown().await;
}

/// A cache keeps its `UNTIL WRITE` policy when a schema change drops the status of its query and a
/// prepare is the first to find the cache again.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn transaction_policy_survives_schema_change() {
    readyset_tracing::init_test_logging();
    let db_name = derive_test_name();
    mysql_helpers::recreate_database(&db_name).await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(&db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    upstream_conn
        .query_drop("CREATE TABLE t (id INT PRIMARY KEY, val INT)")
        .await
        .unwrap();
    upstream_conn
        .query_drop("INSERT INTO t VALUES (1, 10), (2, 20)")
        .await
        .unwrap();

    let (rs_opts, mut handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&db_name)
        .migration_mode(MigrationMode::OutOfBand)
        .migration_style(MigrationStyle::Explicit)
        .fallback(true)
        .build::<MySQLAdapter>()
        .await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(run_test: {
        readyset_status(&mut rs_conn).await
    }, then_assert: |status| {
        assert_eq!(status, "Online");
    });

    let query = "SELECT val FROM t WHERE id = ?";
    rs_conn
        .query_drop(format!("CREATE CACHE UNTIL WRITE FROM {query}"))
        .await
        .unwrap();

    // The views synchronizer polls once a second here. Let it see the cached query first.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    let generation = handle.schema_catalog().await.unwrap().generation;
    upstream_conn
        .query_drop("ALTER TABLE t ADD INDEX val_idx (val)")
        .await
        .unwrap();
    eventually!(handle.schema_catalog().await.unwrap().generation > generation);

    // Prepare anew until the views synchronizer has polled, so that a prepare comes first.
    let start = std::time::Instant::now();
    while start.elapsed() < std::time::Duration::from_secs(2) {
        let stmt = rs_conn.prep(query).await.unwrap();
        let _: Option<i32> = rs_conn.exec_first(&stmt, (1,)).await.unwrap();
        rs_conn.close(stmt).await.unwrap();
    }

    rs_conn.query_drop("BEGIN").await.unwrap();
    eventually!(run_test: {
        exec_destination(&mut rs_conn, query, 1).await
    }, then_assert: |destination| {
        assert_matches!(destination, QueryDestination::Readyset(_));
    });
    rs_conn.query_drop("ROLLBACK").await.unwrap();

    shutdown_tx.shutdown().await;
}

/// The schema replication offset for a `Some` catalog survives a controller restart.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn catalog_schema_replication_offsets_survive_controller_restart() {
    readyset_tracing::init_test_logging();
    let db_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&db_name).await;

    let (_rs_opts, mut handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&db_name)
        .build::<PostgreSQLAdapter>()
        .await;

    let offset = ReplicationOffset::from(PostgresPosition::commit_start(0x100.into()));
    eventually! {
        handle
            .set_schema_replication_offset(Some("db2".into()), Some(&offset))
            .await
            .is_ok()
    }

    let (_rs_opts, mut handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    eventually!(run_test: {
        handle.replication_offsets(Some("db2".into())).await.ok().and_then(|o| o.schema)
    }, then_assert: |schema| {
        assert_eq!(schema, Some(offset.clone()));
    });

    shutdown_tx.shutdown().await;
}

/// Saves a cache with `saved` as its dialect, restarts Readyset, and checks that the cache uses the
/// upstream's current version. The upstream must round a quotient, as MySQL 9.3 and later do, and
/// `saved` must not.
async fn a_restart_gives_a_saved_cache_the_upstream_version(saved: Dialect) {
    readyset_tracing::init_test_logging();
    let db_name = derive_test_name();
    mysql_helpers::recreate_database(&db_name).await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(&db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    upstream_conn
        .query_drop("CREATE TABLE t (id INT PRIMARY KEY, i INT)")
        .await
        .unwrap();
    upstream_conn
        .query_drop("INSERT INTO t VALUES (1, 1000000)")
        .await
        .unwrap();
    let query = "SELECT i * (1 / 3) FROM t WHERE id = ?";
    let expected: Option<String> = upstream_conn.exec_first(query, (1,)).await.unwrap();

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&db_name)
        .fallback(true)
        .build::<MySQLAdapter>()
        .await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(run_test: {
        readyset_status(&mut rs_conn).await
    }, then_assert: |status| {
        assert_eq!(status, "Online");
    });
    rs_conn
        .query_drop(format!("CREATE CACHE FROM {query}"))
        .await
        .unwrap();
    drop(rs_conn);
    let authority = handle.authority();
    for req in authority.cache_ddl_requests().await.unwrap() {
        let req = CacheDDLRequest {
            dialect: saved,
            ..req
        };
        authority.add_cache_ddl_request(req).await.unwrap();
    }

    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(run_test: {
        let actual: Option<String> = rs_conn.exec_first(query, (1,)).await.unwrap();
        (actual, last_query_info(&mut rs_conn).await.destination)
    }, then_assert: |(actual, destination)| {
        assert_matches!(destination, QueryDestination::Readyset(_));
        assert_eq!(actual, expected);
    });

    shutdown_tx.shutdown().await;
}

// A Readyset from before the version existed saved caches without one, which reads as MySQL 8.4.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, [97])]
async fn a_cache_saved_without_the_upstream_version_gets_it_on_restart() {
    a_restart_gives_a_saved_cache_the_upstream_version(Dialect::DEFAULT_MYSQL).await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, [97])]
async fn a_cache_saved_before_an_upstream_upgrade_gets_the_new_version_on_restart() {
    let saved = Dialect::DEFAULT_MYSQL.with_version("9.2.0");
    a_restart_gives_a_saved_cache_the_upstream_version(saved).await;
}

// Tables are rebuilt from the saved schema on restart, with the upstream's version in the dialect.
// A minimal row image leaves out the columns an insert didn't set, and Readyset fills them with
// their defaults, which for a NOT NULL column without one is MySQL's implicit default.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn a_restart_keeps_implicit_defaults_for_minimal_row_images() {
    readyset_tracing::init_test_logging();
    let db_name = derive_test_name();
    mysql_helpers::recreate_database(&db_name).await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(&db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    upstream_conn
        .query_drop("CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(10) NOT NULL)")
        .await
        .unwrap();

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&db_name)
        .fallback(true)
        .build::<MySQLAdapter>()
        .await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(run_test: {
        readyset_status(&mut rs_conn).await
    }, then_assert: |status| {
        assert_eq!(status, "Online");
    });
    drop(rs_conn);

    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(run_test: {
        readyset_status(&mut rs_conn).await
    }, then_assert: |status| {
        assert_eq!(status, "Online");
    });

    upstream_conn
        .query_drop("SET SESSION binlog_row_image = 'MINIMAL', SESSION sql_mode = ''")
        .await
        .unwrap();
    upstream_conn
        .query_drop("INSERT INTO t (id) VALUES (1)")
        .await
        .unwrap();
    let query = "SELECT s FROM t WHERE id = ?";
    rs_conn
        .query_drop(format!("CREATE CACHE FROM {query}"))
        .await
        .unwrap();
    eventually!(run_test: {
        let actual: Option<Option<String>> = rs_conn.exec_first(query, (1,)).await.unwrap();
        (actual, last_query_info(&mut rs_conn).await.destination)
    }, then_assert: |(actual, destination)| {
        assert_matches!(destination, QueryDestination::Readyset(_));
        assert_eq!(actual, Some(Some(String::new())));
    });

    shutdown_tx.shutdown().await;
}

#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn a_format_change_resnapshots_only_the_affected_tables() {
    readyset_tracing::init_test_logging();
    let db_name = derive_test_name();
    mysql_helpers::recreate_database(&db_name).await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(&db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    for stmt in [
        "CREATE TABLE plain (id INT PRIMARY KEY, v INT)",
        "CREATE TABLE doc (id INT PRIMARY KEY, v JSON)",
        "INSERT INTO plain VALUES (1, 10)",
        "INSERT INTO doc VALUES (1, '[1]')",
    ] {
        upstream_conn.query_drop(stmt).await.unwrap();
    }

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&db_name)
        .fallback(true)
        .build::<MySQLAdapter>()
        .await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(run_test: {
        readyset_status(&mut rs_conn).await
    }, then_assert: |status| {
        assert_eq!(status, "Online");
    });
    drop(rs_conn);

    // Without a binlog event, these rows can reach Readyset only through a snapshot.
    for stmt in [
        "SET SESSION sql_log_bin = 0",
        "INSERT INTO plain VALUES (2, 20)",
        "INSERT INTO doc VALUES (2, '[2]')",
        "SET SESSION sql_log_bin = 1",
    ] {
        upstream_conn.query_drop(stmt).await.unwrap();
    }

    fail::cfg(
        readyset_util::failpoints::PERSISTENT_STATE_JSON_CHANGE,
        "return",
    )
    .unwrap();
    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();

    // These rows show that both tables still replicate after the restart.
    for stmt in [
        "INSERT INTO plain VALUES (3, 30)",
        "INSERT INTO doc VALUES (3, '[3]')",
    ] {
        upstream_conn.query_drop(stmt).await.unwrap();
    }

    for (table, expected) in [
        ("plain", [Some(1), None, Some(3)]),
        ("doc", [Some(1), Some(2), Some(3)]),
    ] {
        let query = format!("SELECT id FROM {table} WHERE id = ?");
        eventually! {
            rs_conn
                .query_drop(format!("CREATE CACHE FROM {query}"))
                .await
                .is_ok()
        }
        eventually!(run_test: {
            let mut ids = [None; 3];
            let mut destinations = Vec::new();
            for (id, got) in (1..).zip(&mut ids) {
                *got = rs_conn.exec_first::<i32, _, _>(&query, (id,)).await.unwrap();
                destinations.push(last_query_info(&mut rs_conn).await.destination);
            }
            (ids, destinations)
        }, then_assert: |(ids, destinations)| {
            for destination in destinations {
                assert_matches!(destination, QueryDestination::Readyset(_));
            }
            assert_eq!(ids, expected, "{table}");
        });
    }

    shutdown_tx.shutdown().await;
}
