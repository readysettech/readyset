use std::time::Duration;

use readyset_adapter::backend::MigrationMode;
use readyset_adapter::query_status_cache::MigrationStyle;
use readyset_client_metrics::QueryDestination;
use readyset_client_test_helpers::psql_helpers::{self, PostgreSQLAdapter};
use readyset_client_test_helpers::{Adapter, TestBuilder, TestShutdownSender, sleep};
use readyset_server::Handle;
use test_utils::{tags, upstream};
use tokio_postgres::{Client, SimpleQueryMessage};

/// The destination the adapter reports for the previous statement, with its reason.
async fn last_target(client: &Client) -> (QueryDestination, String) {
    let rows = client.simple_query("EXPLAIN LAST STATEMENT").await.unwrap();
    let row = rows
        .iter()
        .find_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(r),
            _ => None,
        })
        .expect("EXPLAIN LAST STATEMENT row");
    let destination = row
        .get(0)
        .expect("destination")
        .parse::<QueryDestination>()
        .unwrap();
    (destination, row.get(1).unwrap_or_default().to_owned())
}

/// The values of the first column of a simple-query response.
fn simple_values(messages: &[SimpleQueryMessage]) -> Vec<i32> {
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap().parse().unwrap()),
            _ => None,
        })
        .collect()
}

/// Starts an adapter over a database holding `t` with the row `(1, 111, 222)`, and returns a
/// reader and an admin connection to it.
async fn setup(
    db_name: &str,
) -> (
    Client,
    Client,
    Handle,
    TestShutdownSender<PostgreSQLAdapter>,
) {
    PostgreSQLAdapter::recreate_database(db_name).await;
    let mut upstream_config = psql_helpers::upstream_config();
    upstream_config.dbname(db_name);
    let upstream = psql_helpers::connect(upstream_config).await;
    upstream
        .simple_query("CREATE TABLE t (id INT PRIMARY KEY, v INT, w INT)")
        .await
        .unwrap();
    upstream
        .simple_query("INSERT INTO t VALUES (1, 111, 222)")
        .await
        .unwrap();

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .migration_style(MigrationStyle::Explicit)
        .migration_mode(MigrationMode::OutOfBand)
        .fallback(true)
        .replicate_db(db_name)
        .build::<PostgreSQLAdapter>()
        .await;
    sleep().await;

    let reader = psql_helpers::connect(rs_opts.clone()).await;
    let admin = psql_helpers::connect(rs_opts).await;
    (reader, admin, handle, shutdown_tx)
}

/// A statement prepared against a cache must stop reading it once another connection drops the
/// cache and re-creates its name for a different query.
#[tokio::test]
#[tags(serial)]
#[upstream(postgres)]
async fn prepared_statement_does_not_follow_rebound_cache_name() {
    readyset_tracing::init_test_logging();
    let (reader, admin, _handle, shutdown_tx) = setup("cache_name_rebind_prepared").await;

    let served_by_n1 = QueryDestination::Readyset(Some("n1".into()));

    admin
        .simple_query("CREATE CACHE n1 FROM SELECT v FROM t WHERE id = $1")
        .await
        .unwrap();
    let q1 = reader
        .prepare("SELECT v FROM t WHERE id = $1")
        .await
        .unwrap();
    let mut served = None;
    for _ in 0..40 {
        let rows = reader.query(&q1, &[&1i32]).await.unwrap();
        if last_target(&reader).await.0 == served_by_n1 {
            served = Some(rows.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>());
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(served, Some(vec![111]), "Q1 never served from n1");

    admin.simple_query("DROP CACHE n1").await.unwrap();
    admin
        .simple_query("CREATE CACHE n1 FROM SELECT w FROM t WHERE id = $1")
        .await
        .unwrap();
    sleep().await;

    for i in 0..5 {
        let rows: Vec<i32> = reader
            .query(&q1, &[&1i32])
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        let (destination, reason) = last_target(&reader).await;
        assert_eq!(
            rows,
            vec![111],
            "read {i} went to {destination:?}: {reason}"
        );
        assert_ne!(
            destination, served_by_n1,
            "read {i} served by Q2's cache: {reason}"
        );
    }

    shutdown_tx.shutdown().await;
}

/// Once the statement's cache is dropped, its name given to another query, and its query cached
/// again under another name, the statement reads the new cache rather than the reused name.
#[tokio::test]
#[tags(serial)]
#[upstream(postgres)]
async fn prepared_statement_moves_to_query_new_cache_name() {
    readyset_tracing::init_test_logging();
    let (reader, admin, _handle, shutdown_tx) = setup("cache_name_rebind_new_name").await;
    let served_by_n1 = QueryDestination::Readyset(Some("n1".into()));
    let served_by_n2 = QueryDestination::Readyset(Some("n2".into()));

    admin
        .simple_query("CREATE CACHE n1 FROM SELECT v FROM t WHERE id = $1")
        .await
        .unwrap();
    let q1 = reader
        .prepare("SELECT v FROM t WHERE id = $1")
        .await
        .unwrap();
    let mut served = false;
    for _ in 0..40 {
        reader.query(&q1, &[&1i32]).await.unwrap();
        if last_target(&reader).await.0 == served_by_n1 {
            served = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(served, "Q1 never served from n1");

    admin.simple_query("DROP CACHE n1").await.unwrap();
    admin
        .simple_query("CREATE CACHE n1 FROM SELECT w FROM t WHERE id = $1")
        .await
        .unwrap();
    admin
        .simple_query("CREATE CACHE n2 FROM SELECT v FROM t WHERE id = $1")
        .await
        .unwrap();
    sleep().await;

    let mut served_by_n2_at = None;
    for i in 0..40 {
        let rows: Vec<i32> = reader
            .query(&q1, &[&1i32])
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        let (destination, reason) = last_target(&reader).await;
        assert_eq!(
            rows,
            vec![111],
            "read {i} went to {destination:?}: {reason}"
        );
        assert_ne!(
            destination, served_by_n1,
            "read {i} served by Q2's cache: {reason}"
        );
        if destination == served_by_n2 {
            served_by_n2_at = Some(i);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(served_by_n2_at.is_some(), "Q1 never served from n2");

    shutdown_tx.shutdown().await;
}

/// Ad-hoc reads of the statement's query, interleaved with its executes, must not lead either to
/// the cache that took over the name.
#[tokio::test]
#[tags(serial)]
#[upstream(postgres)]
async fn adhoc_and_prepared_do_not_follow_rebound_cache_name() {
    readyset_tracing::init_test_logging();
    let (reader, admin, _handle, shutdown_tx) = setup("cache_name_rebind_adhoc").await;
    let served_by_n1 = QueryDestination::Readyset(Some("n1".into()));
    let adhoc = "SELECT v FROM t WHERE id = 1";

    admin
        .simple_query("CREATE CACHE n1 FROM SELECT v FROM t WHERE id = $1")
        .await
        .unwrap();
    let q1 = reader
        .prepare("SELECT v FROM t WHERE id = $1")
        .await
        .unwrap();
    let mut served = (false, false);
    for _ in 0..40 {
        reader.simple_query(adhoc).await.unwrap();
        served.0 |= last_target(&reader).await.0 == served_by_n1;
        reader.query(&q1, &[&1i32]).await.unwrap();
        served.1 |= last_target(&reader).await.0 == served_by_n1;
        if served == (true, true) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        served,
        (true, true),
        "Q1 (ad-hoc, prepared) never both served from n1"
    );

    admin.simple_query("DROP CACHE n1").await.unwrap();
    admin
        .simple_query("CREATE CACHE n1 FROM SELECT w FROM t WHERE id = $1")
        .await
        .unwrap();
    sleep().await;

    for i in 0..5 {
        let rows = simple_values(&reader.simple_query(adhoc).await.unwrap());
        let (destination, reason) = last_target(&reader).await;
        assert_eq!(
            rows,
            vec![111],
            "ad-hoc read {i} went to {destination:?}: {reason}"
        );
        assert_ne!(
            destination, served_by_n1,
            "ad-hoc read {i} served by Q2's cache: {reason}"
        );

        let rows: Vec<i32> = reader
            .query(&q1, &[&1i32])
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        let (destination, reason) = last_target(&reader).await;
        assert_eq!(
            rows,
            vec![111],
            "prepared read {i} went to {destination:?}: {reason}"
        );
        assert_ne!(
            destination, served_by_n1,
            "prepared read {i} served by Q2's cache: {reason}"
        );
    }

    shutdown_tx.shutdown().await;
}

/// Re-creating a name in place, and reading the new cache ad hoc on the statement's own
/// connection, must not lead the statement to the new cache.
#[tokio::test]
#[tags(serial)]
#[upstream(postgres)]
async fn prepared_statement_after_adhoc_read_of_rebound_cache_name() {
    readyset_tracing::init_test_logging();
    let (reader, admin, _handle, shutdown_tx) = setup("cache_name_rebind_after_adhoc").await;
    let served_by_n1 = QueryDestination::Readyset(Some("n1".into()));

    admin
        .simple_query("CREATE CACHE n1 FROM SELECT v FROM t WHERE id = $1")
        .await
        .unwrap();
    let q1 = reader
        .prepare("SELECT v FROM t WHERE id = $1")
        .await
        .unwrap();
    let mut served = false;
    for _ in 0..40 {
        reader.query(&q1, &[&1i32]).await.unwrap();
        if last_target(&reader).await.0 == served_by_n1 {
            served = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(served, "Q1 never served from n1");

    admin
        .simple_query("CREATE CACHE n1 FROM SELECT w FROM t WHERE id = $1")
        .await
        .unwrap();
    sleep().await;

    let rows = simple_values(
        &reader
            .simple_query("SELECT w FROM t WHERE id = 1")
            .await
            .unwrap(),
    );
    assert_eq!(rows, vec![222]);

    for i in 0..5 {
        let rows: Vec<i32> = reader
            .query(&q1, &[&1i32])
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        let (destination, reason) = last_target(&reader).await;
        assert_eq!(
            rows,
            vec![111],
            "read {i} went to {destination:?}: {reason}"
        );
        assert_ne!(
            destination, served_by_n1,
            "read {i} served by Q2's cache: {reason}"
        );
    }

    shutdown_tx.shutdown().await;
}
