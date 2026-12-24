use std::assert_matches;
use std::panic::AssertUnwindSafe;

use mysql_async::consts::ColumnFlags;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Row};
use readyset_adapter::backend::{MigrationMode, QueryInfo};
use readyset_adapter::query_status_cache::MigrationStyle;
use readyset_client_metrics::QueryDestination;
use readyset_client_test_helpers::mysql_helpers::{self, MySQLAdapter, last_query_info};
use readyset_client_test_helpers::{TestBuilder, derive_test_name, sleep};
use readyset_sql_parsing::ParsingPreset;
use readyset_util::eventually;
use test_utils::{tags, upstream};

/// Helper that fires an `EXPLAIN LAST STATEMENT` and asserts that the last
/// target/QueryDestination was `expected`.
async fn assert_last_target_was(rs_conn: &mut Conn, expected: QueryDestination) {
    let destination: QueryInfo = rs_conn
        .query_first("EXPLAIN LAST STATEMENT")
        .await
        .unwrap()
        .unwrap();
    let msg = destination.reason;
    assert_eq!(destination.destination, expected, "{msg}");
}

/// Tests TopK functionality with dual lookup patterns.
/// This test verifies that:
/// 1. A specific LIMIT value (1) can be cached and served from ReadySet
/// 2. A different LIMIT value (2) falls back to upstream when no cache exists
/// 3. A parameterized LIMIT cache can handle different values including the fallback case
#[tokio::test]
#[tags(serial)]
#[upstream(mysql)]
async fn test_topk_dual_lookup() {
    readyset_tracing::init_test_logging();
    let db_name = "topk_dual_lookup_test";
    mysql_helpers::recreate_database(db_name).await;

    let (rs_opts, _handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        // prevent plain SELECTs from creating caches.
        // Queries with no caches will fail if no fallback exists
        .migration_mode(MigrationMode::OutOfBand)
        // TODO: This should work in sqlparser after fixing REA-6179
        .parsing_preset(ParsingPreset::OnlyNom)
        .fallback(true)
        .set_topk(true)
        .replicate_db(db_name)
        .build::<MySQLAdapter>()
        .await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();

    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();

    upstream_conn
        .query_drop("CREATE TABLE test (x int, y int); INSERT INTO test (x, y) VALUES (4, 2);")
        .await
        .unwrap();

    sleep().await;

    rs_conn
        .query_drop("CREATE CACHE top_1 FROM SELECT * FROM test ORDER BY x LIMIT 1")
        .await
        .unwrap();

    sleep().await;

    let result: Vec<(i32, i32)> = rs_conn
        .query("SELECT * FROM test ORDER BY x LIMIT 1")
        .await
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0], (4, 2));

    assert_last_target_was(
        &mut rs_conn,
        QueryDestination::Readyset(Some("top_1".into())),
    )
    .await;

    let result: Vec<(i32, i32)> = rs_conn
        .query("SELECT * FROM test ORDER BY x LIMIT 2")
        .await
        .unwrap();
    assert_eq!(result.len(), 1);

    assert_last_target_was(&mut rs_conn, QueryDestination::Upstream).await;

    rs_conn
        .query_drop("CREATE CACHE parameterized_cache FROM SELECT * FROM test ORDER BY x LIMIT ?")
        .await
        .unwrap();

    sleep().await;

    let result: Vec<(i32, i32)> = rs_conn
        .query("SELECT * FROM test ORDER BY x LIMIT 2")
        .await
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0], (4, 2));

    assert_last_target_was(
        &mut rs_conn,
        QueryDestination::Readyset(Some("parameterized_cache".into())),
    )
    .await;

    // Still hits the first cache even though the parameterized cache exists.
    let result: Vec<(i32, i32)> = rs_conn
        .query("SELECT * FROM test ORDER BY x LIMIT 1")
        .await
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0], (4, 2));

    assert_last_target_was(
        &mut rs_conn,
        QueryDestination::Readyset(Some("top_1".into())),
    )
    .await;

    rs_conn
        .query_drop(
            "CREATE CACHE with_predicate FROM SELECT * FROM test WHERE x > 3 ORDER BY x LIMIT 1",
        )
        .await
        .unwrap();

    sleep().await;

    let result: Vec<(i32, i32)> = rs_conn
        .query("SELECT * FROM test WHERE x > 3 ORDER BY x LIMIT 1")
        .await
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0], (4, 2));

    assert_last_target_was(
        &mut rs_conn,
        QueryDestination::Readyset(Some("with_predicate".into())),
    )
    .await;

    let result: Vec<(i32, i32)> = rs_conn
        .query("SELECT * FROM test WHERE x > 2 ORDER BY x LIMIT 1")
        .await
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0], (4, 2));

    assert_last_target_was(
        &mut rs_conn,
        QueryDestination::Readyset(Some("with_predicate".into())),
    )
    .await;

    shutdown_tx.shutdown().await;

    upstream_conn
        .query_drop(format!("DROP DATABASE {db_name}"))
        .await
        .unwrap();
}

#[tokio::test]
#[tags(serial)]
#[upstream(mysql)]
async fn test_topk_dual_lookup_prepared() {
    readyset_tracing::init_test_logging();
    let db_name = derive_test_name();
    mysql_helpers::recreate_database(&db_name).await;

    let (rs_opts, _handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .migration_mode(MigrationMode::OutOfBand)
        .parsing_preset(ParsingPreset::OnlyNom)
        .fallback(true)
        .set_topk(true)
        .replicate_db(&db_name)
        .build::<MySQLAdapter>()
        .await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(&db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();

    upstream_conn
        .query_drop(
            "CREATE TABLE test (x int, y int); INSERT INTO test (x, y) VALUES (1, 1), (2, 2), (3, 3);",
        )
        .await
        .unwrap();
    sleep().await;

    // Prepared while no cache exists, so the statement proxies.
    let read = "SELECT * FROM test ORDER BY x LIMIT 2";
    let rows: Vec<(i32, i32)> = rs_conn.exec(read, ()).await.unwrap();
    assert_eq!(rows, vec![(1, 1), (2, 2)]);
    assert_last_target_was(&mut rs_conn, QueryDestination::Upstream).await;

    rs_conn
        .query_drop(
            "CREATE CACHE ALWAYS parameterized_cache FROM SELECT * FROM test ORDER BY x LIMIT ?",
        )
        .await
        .unwrap();

    let served = QueryDestination::Readyset(Some("parameterized_cache".into()));
    eventually!(run_test: {
        let rows: Vec<(i32, i32)> = rs_conn.exec(read, ()).await.unwrap();
        (rows, last_query_info(&mut rs_conn).await.destination)
    }, then_assert: |(rows, destination)| {
        assert_eq!(rows, vec![(1, 1), (2, 2)]);
        assert_eq!(destination, served);
    });

    // The statement has the policy of the cache it now reads from.
    rs_conn.query_drop("BEGIN").await.unwrap();
    let rows: Vec<(i32, i32)> = rs_conn.exec(read, ()).await.unwrap();
    assert_eq!(rows, vec![(1, 1), (2, 2)]);
    assert_last_target_was(&mut rs_conn, served.clone()).await;
    rs_conn.query_drop("ROLLBACK").await.unwrap();

    // Prepared once the cache exists, a statement reaches it from its first execute.
    let rows: Vec<(i32, i32)> = rs_conn
        .exec("SELECT * FROM test ORDER BY x LIMIT 1", ())
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 1)]);
    assert_last_target_was(&mut rs_conn, served).await;

    // Dropping the cache takes the statement upstream.
    rs_conn
        .query_drop("DROP CACHE parameterized_cache")
        .await
        .unwrap();
    let rows: Vec<(i32, i32)> = rs_conn.exec(read, ()).await.unwrap();
    assert_eq!(rows, vec![(1, 1), (2, 2)]);
    assert_last_target_was(&mut rs_conn, QueryDestination::Upstream).await;

    // Prepared while no cache exists, a statement also picks up a cache created with its own
    // LIMIT.
    let read = "SELECT * FROM test ORDER BY x LIMIT 3";
    let rows: Vec<(i32, i32)> = rs_conn.exec(read, ()).await.unwrap();
    assert_eq!(rows, vec![(1, 1), (2, 2), (3, 3)]);
    assert_last_target_was(&mut rs_conn, QueryDestination::Upstream).await;

    rs_conn
        .query_drop("CREATE CACHE top_3 FROM SELECT * FROM test ORDER BY x LIMIT 3")
        .await
        .unwrap();

    let served = QueryDestination::Readyset(Some("top_3".into()));
    eventually!(run_test: {
        let rows: Vec<(i32, i32)> = rs_conn.exec(read, ()).await.unwrap();
        (rows, last_query_info(&mut rs_conn).await.destination)
    }, then_assert: |(rows, destination)| {
        assert_eq!(rows, vec![(1, 1), (2, 2), (3, 3)]);
        assert_eq!(destination, served);
    });

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn test_topk_dual_lookup_prepared_after_restart() {
    readyset_tracing::init_test_logging();
    let db_name = derive_test_name();
    mysql_helpers::recreate_database(&db_name).await;
    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(&db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    upstream_conn
        .query_drop(
            "CREATE TABLE test (x int, y int); INSERT INTO test (x, y) VALUES (1, 1), (2, 2), (3, 3);",
        )
        .await
        .unwrap();

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .migration_mode(MigrationMode::OutOfBand)
        .migration_style(MigrationStyle::Explicit)
        .parsing_preset(ParsingPreset::OnlyNom)
        .fallback(true)
        .set_topk(true)
        .replicate_db(&db_name)
        .build::<MySQLAdapter>()
        .await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually! {
        let rows: Vec<Row> = rs_conn.query("SHOW READYSET STATUS").await.unwrap();
        rows.iter().any(|r| r.get::<String, _>(1).as_deref() == Some("Online"))
    }
    rs_conn
        .query_drop("CREATE CACHE parameterized_cache FROM SELECT * FROM test ORDER BY x LIMIT ?")
        .await
        .unwrap();
    drop(rs_conn);

    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();
    let served = QueryDestination::Readyset(Some("parameterized_cache".into()));
    eventually!(run_test: {
        let rows: Vec<(i32, i32)> = rs_conn
            .exec("SELECT * FROM test ORDER BY x LIMIT 2", ())
            .await
            .unwrap();
        (rows, last_query_info(&mut rs_conn).await.destination)
    }, then_assert: |(rows, destination)| {
        assert_eq!(rows, vec![(1, 1), (2, 2)]);
        assert_eq!(destination, served);
    });

    shutdown_tx.shutdown().await;
}

/// A literal LIMIT with no ORDER BY is kept on the query and lowered to a TopK node (feature-topk
/// on), so the nested-loop-limit collapse can detect it. It is no longer stripped to act as a
/// catch-all, so each distinct LIMIT value is its own cached query.
#[tokio::test]
#[tags(serial)]
#[upstream(mysql)]
async fn test_topk_literal_limit_per_value() {
    readyset_tracing::init_test_logging();
    let db_name = "plain_literal_limit_test";
    mysql_helpers::recreate_database(db_name).await;

    let (rs_opts, _handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .migration_mode(MigrationMode::OutOfBand)
        .set_topk(true)
        .replicate_db(db_name)
        .build::<MySQLAdapter>()
        .await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();

    upstream_conn
        .query_drop(
            "CREATE TABLE test (id int, value int);
             INSERT INTO test (id, value) VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50);",
        )
        .await
        .unwrap();

    sleep().await;

    // A literal LIMIT is kept on the query (lowered to a TopK), so the cache is specific to that
    // LIMIT value rather than a catch-all that strips the cap.
    rs_conn
        .query_drop("CREATE CACHE lim1 FROM SELECT * FROM test LIMIT 1")
        .await
        .unwrap();

    sleep().await;

    let result: Vec<(i32, i32)> = rs_conn.query("SELECT * FROM test LIMIT 1").await.unwrap();
    assert_eq!(result.len(), 1);

    assert_last_target_was(
        &mut rs_conn,
        QueryDestination::Readyset(Some("lim1".into())),
    )
    .await;

    // A different LIMIT value is a distinct query with its own TopK cache.
    rs_conn
        .query_drop("CREATE CACHE lim2 FROM SELECT * FROM test LIMIT 2")
        .await
        .unwrap();

    sleep().await;

    let result: Vec<(i32, i32)> = rs_conn.query("SELECT * FROM test LIMIT 2").await.unwrap();
    assert_eq!(result.len(), 2);

    assert_last_target_was(
        &mut rs_conn,
        QueryDestination::Readyset(Some("lim2".into())),
    )
    .await;

    shutdown_tx.shutdown().await;

    upstream_conn
        .query_drop(format!("DROP DATABASE {db_name}"))
        .await
        .unwrap();
}

// TopK is one of the few nodes that require the on_eviction hook
// This is here to make sure that the hook gets called correctly
// and that the hook evicts as expected
#[tokio::test]
#[tags(serial)]
#[upstream(mysql)]
async fn test_topk_eviction_aux_cleanup() {
    readyset_tracing::init_test_logging();
    let db_name = "topk_eviction_aux_cleanup";
    mysql_helpers::recreate_database(db_name).await;

    let (rs_opts, mut handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .fallback(false)
        .set_topk(true)
        .replicate_db(db_name)
        .build::<MySQLAdapter>()
        .await;

    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(db_name));
    let mut upstream_conn = mysql_async::Conn::new(upstream_opts).await.unwrap();
    let mut rs_conn = mysql_async::Conn::new(rs_opts).await.unwrap();

    upstream_conn
        .query_drop("CREATE TABLE posts (id int PRIMARY KEY, author_id int, score int);")
        .await
        .unwrap();
    upstream_conn
        .query_drop("INSERT INTO posts (id, author_id, score) VALUES (1, 1, 200), (2, 1, 190), (3, 1, 180);")
        .await
        .unwrap();

    sleep().await;

    rs_conn
        .query_drop("CREATE CACHE topk_posts FROM SELECT id, score FROM posts WHERE author_id = ? ORDER BY score DESC LIMIT 3")
        .await
        .unwrap();

    sleep().await;

    let initial: Vec<(i32, i32)> = rs_conn
        .exec(
            "SELECT id, score FROM posts WHERE author_id = ? ORDER BY score DESC LIMIT 3",
            (1,),
        )
        .await
        .unwrap();
    assert_eq!(initial, vec![(1, 200), (2, 190), (3, 180)]);

    upstream_conn
        .query_drop("INSERT INTO posts (id, author_id, score) VALUES (4, 1, 200);")
        .await
        .unwrap();

    // Evict the only group (author_id = 1) to drop Readyset's local state for this key.
    // If the hook doesn't get called, the aux state will have stale data and will give the
    // main state duplicates.
    //
    // Use flush_partial (which uses Eviction::Bytes internally, same as production)
    handle.flush_partial().await.unwrap();
    sleep().await;

    let rows_after: Vec<(i32, i32)> = rs_conn
        .exec(
            "SELECT id, score FROM posts WHERE author_id = ? ORDER BY score DESC LIMIT 3",
            (1,),
        )
        .await
        .unwrap();
    assert_eq!(
        rows_after,
        vec![(1, 200), (4, 200), (2, 190)],
        "on_eviction hook didn't get called. Either the debug_assert in topk.rs failed or \
        state panicked because it received a stale negative"
    );

    shutdown_tx.shutdown().await;
    upstream_conn
        .query_drop(format!("DROP DATABASE {db_name}"))
        .await
        .unwrap();
}

#[tokio::test]
#[tags(serial)]
#[upstream(mysql)]
async fn topk_keeps_table_column_metadata() {
    readyset_tracing::init_test_logging();
    let test_name = derive_test_name();
    mysql_helpers::recreate_database(&test_name).await;

    let mut upstream = Conn::new(mysql_helpers::upstream_config().db_name(Some(&test_name)))
        .await
        .unwrap();
    upstream
        .query_drop(
            "CREATE TABLE t (
                 id int NOT NULL PRIMARY KEY AUTO_INCREMENT, grp int, name varchar(10) NOT NULL
             );
             INSERT INTO t VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 1, 'c')",
        )
        .await
        .unwrap();
    let (opts, _handle, shutdown_tx) = TestBuilder::default()
        .replicate_db(&test_name)
        .recreate_database(false)
        .fallback(true)
        .set_topk(true)
        .build::<MySQLAdapter>()
        .await;

    let mut rs = Conn::new(opts).await.unwrap();
    rs.query_drop(format!("USE {test_name}")).await.unwrap();

    let query = "SELECT id, name FROM t WHERE grp = ? ORDER BY id LIMIT 2";
    let text_query = "SELECT id, name FROM t WHERE grp = 1 ORDER BY id LIMIT 2";

    eventually!(run_test: {
        rs.query_drop(format!("CREATE CACHE FROM {query}")).await.map_err(|e| e.to_string())
    }, then_assert: |result| result.unwrap());

    let flags = |rows: &[Row]| {
        let flags = ColumnFlags::NOT_NULL_FLAG
            | ColumnFlags::AUTO_INCREMENT_FLAG
            | ColumnFlags::NO_DEFAULT_VALUE_FLAG;
        rows[0]
            .columns_ref()
            .iter()
            .map(|column| column.flags() & flags)
            .collect::<Vec<_>>()
    };
    let expected: Vec<Row> = upstream.exec(query, (1,)).await.unwrap();
    let expected_text: Vec<Row> = upstream.query(text_query).await.unwrap();

    eventually!(run_test: {
        let actual: Vec<Row> = rs.exec(query, (1,)).await.unwrap();
        let info = last_query_info(&mut rs).await;
        let actual_text: Vec<Row> = rs.query(text_query).await.unwrap();
        let text_info = last_query_info(&mut rs).await;
        AssertUnwindSafe(move || (actual, info, actual_text, text_info))
    }, then_assert: |result| {
        let (actual, info, actual_text, text_info) = result();
        assert_matches!(info.destination, QueryDestination::Readyset(..), "{info:?}");
        assert_matches!(text_info.destination, QueryDestination::Readyset(..), "{text_info:?}");
        assert_eq!(expected.len(), actual.len());
        assert_eq!(flags(&expected), flags(&actual));
        assert_eq!(flags(&expected_text), flags(&actual_text));
    });

    shutdown_tx.shutdown().await;
}
