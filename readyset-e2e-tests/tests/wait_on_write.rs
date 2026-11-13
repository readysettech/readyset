//! E2E tests for `--wait-on-write-ms` and the `readyset.wait_on_write_ms` session setting: the
//! reply to a committed write is held until the replicator has applied that write.
use std::time::{Duration, Instant};

use readyset_adapter::backend::{BackendBuilder, UnsupportedSetMode};
use readyset_client_metrics::QueryDestination;
use readyset_client_test_helpers::psql_helpers::{self, PostgreSQLAdapter};
use readyset_client_test_helpers::{Adapter, TestBuilder, TestShutdownSender};
use readyset_server::Handle;
use readyset_sql::ast::Relation;
use readyset_sql_parsing::ParsingPreset;
use readyset_util::eventually;
use replication_offset::postgres::{Lsn, PostgresPosition};
use test_utils::{tags, upstream};
use tokio_postgres::{Client, SimpleQueryMessage};

/// A group commit window far longer than a test. A write the replicator has received then
/// stays unapplied until its write marker forces it out.
const GROUP_COMMIT_WAIT: Duration = Duration::from_secs(300);

struct Setup {
    upstream: Client,
    readyset: Client,
    handle: Handle,
    shutdown_tx: TestShutdownSender<PostgreSQLAdapter>,
}

/// Starts Readyset over a database `db` that holds a replicated table `t`.
async fn setup(db: &str, wait_on_write_ms: Option<u64>) -> Setup {
    readyset_tracing::init_test_logging();
    PostgreSQLAdapter::recreate_database(db).await;
    let mut upstream_config = psql_helpers::upstream_config();
    upstream_config.dbname(db);
    let upstream = psql_helpers::connect(upstream_config).await;
    upstream
        .simple_query("CREATE TABLE t (id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 10);")
        .await
        .unwrap();

    let backend = BackendBuilder::default()
        .require_authentication(false)
        // As in a deployment, an unsupported SET has the session proxy every statement.
        .unsupported_set_mode(UnsupportedSetMode::Proxy)
        .wait_on_write_ms(wait_on_write_ms);
    let (rs_opts, handle, shutdown_tx) = TestBuilder::new(backend)
        .recreate_database(false)
        .replicate_db(db)
        .fallback(true)
        // Only the production preset parses a dotted setting name.
        .parsing_preset(ParsingPreset::for_prod())
        .group_commit_wait(GROUP_COMMIT_WAIT)
        .build::<PostgreSQLAdapter>()
        .await;
    let mut rs_config = rs_opts.clone();
    rs_config.dbname(db);
    let readyset = psql_helpers::connect(rs_config).await;
    eventually!(
        readyset
            .simple_query("CREATE CACHE FROM SELECT v FROM t")
            .await
            .is_ok()
    );
    Setup {
        upstream,
        readyset,
        handle,
        shutdown_tx,
    }
}

/// The upstream's current position in its WAL.
async fn upstream_lsn(upstream: &Client) -> Lsn {
    let row = upstream
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await
        .unwrap();
    row.get::<_, String>(0).parse().unwrap()
}

/// The WAL position up to which Readyset has applied changes to `t`.
async fn applied_position(handle: &mut Handle) -> PostgresPosition {
    let offsets = handle.replication_offsets(None).await.unwrap();
    let table = Relation::new(Some("public".into()), "t".into());
    PostgresPosition::try_from(offsets.tables.get(&table).unwrap().as_ref().unwrap()).unwrap()
}

/// Asserts that Readyset has applied a commit the upstream logged after `lsn`.
async fn assert_applied_past(handle: &mut Handle, lsn: Lsn) {
    let applied = applied_position(handle).await;
    assert!(
        applied.commit_lsn.as_i64() > lsn.as_i64(),
        "the write was acknowledged before Readyset applied it; t is at {applied}, the write \
         was logged after {lsn}"
    );
}

/// Asserts that Readyset has yet to apply anything the upstream logged after `lsn`: with
/// [`GROUP_COMMIT_WAIT`], a write that was not held is still in the replicator's window.
async fn assert_not_applied_past(handle: &mut Handle, lsn: Lsn) {
    let applied = applied_position(handle).await;
    assert!(
        applied.commit_lsn.as_i64() <= lsn.as_i64(),
        "the write was held although the session holds none; t is at {applied}, the write was \
         logged after {lsn}"
    );
}

/// Where `client`'s previous statement went, and why.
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

/// Runs `statements` in order on `readyset`, and returns the upstream's WAL position from before
/// the first of them.
async fn run(s: &Setup, statements: &[&str]) -> Lsn {
    let before = upstream_lsn(&s.upstream).await;
    for statement in statements {
        s.readyset.simple_query(statement).await.unwrap();
    }
    before
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn committed_writes_are_applied_before_they_are_acknowledged() {
    let mut s = setup("wait_on_write_held", Some(30_000)).await;

    // An autocommit write over the simple query protocol.
    let before = upstream_lsn(&s.upstream).await;
    s.readyset
        .simple_query("INSERT INTO t VALUES (2, 20)")
        .await
        .unwrap();
    assert_applied_past(&mut s.handle, before).await;

    // An autocommit write over the extended query protocol.
    let before = upstream_lsn(&s.upstream).await;
    s.readyset
        .execute("UPDATE t SET v = $1 WHERE id = $2", &[&21, &2])
        .await
        .unwrap();
    assert_applied_past(&mut s.handle, before).await;

    // A write in a transaction is applied by the time its COMMIT is acknowledged.
    let before = upstream_lsn(&s.upstream).await;
    for statement in ["BEGIN", "INSERT INTO t VALUES (3, 30)", "COMMIT"] {
        s.readyset.simple_query(statement).await.unwrap();
    }
    assert_applied_past(&mut s.handle, before).await;

    // A write Readyset cannot parse, over each protocol.
    let before = upstream_lsn(&s.upstream).await;
    s.readyset
        .simple_query("INSERT INTO t SELECT 4, 40")
        .await
        .unwrap();
    assert_applied_past(&mut s.handle, before).await;
    let before = upstream_lsn(&s.upstream).await;
    s.readyset
        .execute("INSERT INTO t SELECT $1::int, $2::int", &[&5, &50])
        .await
        .unwrap();
    assert_applied_past(&mut s.handle, before).await;

    s.shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn a_session_that_proxies_every_statement_is_held_at_its_commit() {
    let mut s = setup("wait_on_write_proxy_always", Some(30_000)).await;

    // Readyset does not support this time zone, so the session proxies every statement.
    for statement in [
        "SET timezone = 'America/New_York'",
        "BEGIN",
        "INSERT INTO t VALUES (2, 20)",
    ] {
        s.readyset.simple_query(statement).await.unwrap();
    }
    // The INSERT is logged by now, which leaves the COMMIT to log at or after this position.
    let before = upstream_lsn(&s.upstream).await;
    s.readyset.simple_query("COMMIT").await.unwrap();
    let applied = applied_position(&mut s.handle).await;
    assert!(
        applied.commit_lsn.as_i64() >= before.as_i64(),
        "the COMMIT was acknowledged before Readyset applied it; t is at {applied}, the COMMIT \
         was logged at or after {before}"
    );

    s.shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn writes_are_acknowledged_at_once_by_default() {
    let mut s = setup("wait_on_write_default", None).await;

    let before = upstream_lsn(&s.upstream).await;
    s.readyset
        .simple_query("INSERT INTO t VALUES (2, 20)")
        .await
        .unwrap();
    // The replicator keeps the INSERT in its group commit window.
    let applied = applied_position(&mut s.handle).await;
    assert!(applied.commit_lsn.as_i64() <= before.as_i64());

    s.shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn a_write_is_acknowledged_once_its_wait_reaches_the_limit() {
    let limit = Duration::from_millis(300);
    let mut s = setup("wait_on_write_limit", Some(300)).await;
    s.handle.stop_replication(None).await.unwrap();

    let start = Instant::now();
    s.readyset
        .simple_query("INSERT INTO t VALUES (2, 20)")
        .await
        .unwrap();
    assert!(start.elapsed() >= limit);

    s.shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn a_session_sets_its_own_limit() {
    let mut s = setup("wait_on_write_session", None).await;

    let before = run(
        &s,
        &[
            "SET readyset.wait_on_write_ms = 30000",
            "INSERT INTO t VALUES (2, 20)",
        ],
    )
    .await;
    assert_applied_past(&mut s.handle, before).await;

    let before = run(
        &s,
        &[
            "SET readyset.wait_on_write_ms = 0",
            "INSERT INTO t VALUES (3, 30)",
        ],
    )
    .await;
    assert_not_applied_past(&mut s.handle, before).await;

    // A transaction-local limit holds that transaction's commit, and no later write.
    let before = run(
        &s,
        &[
            "BEGIN",
            "SET LOCAL readyset.wait_on_write_ms = 30000",
            "INSERT INTO t VALUES (4, 40)",
            "COMMIT",
        ],
    )
    .await;
    assert_applied_past(&mut s.handle, before).await;
    let before = run(&s, &["INSERT INTO t VALUES (5, 50)"]).await;
    assert_not_applied_past(&mut s.handle, before).await;

    // A limit set in a transaction that rolls back is gone with it.
    let before = run(
        &s,
        &[
            "BEGIN",
            "SET readyset.wait_on_write_ms = 30000",
            "ROLLBACK",
            "INSERT INTO t VALUES (6, 60)",
        ],
    )
    .await;
    assert_not_applied_past(&mut s.handle, before).await;

    s.shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn a_session_returns_to_the_default_limit() {
    let mut s = setup("wait_on_write_session_default", Some(30_000)).await;

    let before = run(
        &s,
        &[
            "SET readyset.wait_on_write_ms = 0",
            "INSERT INTO t VALUES (2, 20)",
        ],
    )
    .await;
    assert_not_applied_past(&mut s.handle, before).await;

    let before = run(
        &s,
        &[
            "SET readyset.wait_on_write_ms TO DEFAULT",
            "INSERT INTO t VALUES (3, 30)",
        ],
    )
    .await;
    assert_applied_past(&mut s.handle, before).await;

    let before = run(
        &s,
        &[
            "SET readyset.wait_on_write_ms = 0",
            "RESET ALL",
            "INSERT INTO t VALUES (4, 40)",
        ],
    )
    .await;
    assert_applied_past(&mut s.handle, before).await;

    s.shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn reads_skip_the_caches_until_a_write_is_confirmed() {
    // Reads go through the extended protocol, whose EXPLAIN LAST STATEMENT reports why a read
    // skipped a cache.
    let mut s = setup("wait_on_write_unconfirmed", Some(300)).await;
    eventually! {
        s.readyset.query("SELECT v FROM t", &[]).await.unwrap();
        matches!(last_target(&s.readyset).await.0, QueryDestination::Readyset(_))
    }

    s.handle.stop_replication(None).await.unwrap();
    s.readyset
        .simple_query("INSERT INTO t VALUES (2, 20)")
        .await
        .unwrap();
    s.readyset.query("SELECT v FROM t", &[]).await.unwrap();
    assert_eq!(
        last_target(&s.readyset).await,
        (QueryDestination::Upstream, "unconfirmed_write".to_owned())
    );

    s.handle.start_replication(None).await.unwrap();
    run(
        &s,
        &[
            "SET readyset.wait_on_write_ms = 30000",
            "INSERT INTO t VALUES (3, 30)",
        ],
    )
    .await;
    s.readyset.query("SELECT v FROM t", &[]).await.unwrap();
    let (destination, reason) = last_target(&s.readyset).await;
    assert!(
        matches!(destination, QueryDestination::Readyset(_)),
        "{destination:?}: {reason}"
    );

    // A session that stops holding its writes reads from the caches again.
    s.handle.stop_replication(None).await.unwrap();
    run(
        &s,
        &[
            "SET readyset.wait_on_write_ms = 300",
            "INSERT INTO t VALUES (4, 40)",
        ],
    )
    .await;
    s.readyset.query("SELECT v FROM t", &[]).await.unwrap();
    assert_eq!(last_target(&s.readyset).await.0, QueryDestination::Upstream);
    s.readyset
        .simple_query("SET readyset.wait_on_write_ms = 0")
        .await
        .unwrap();
    s.readyset.query("SELECT v FROM t", &[]).await.unwrap();
    let (destination, reason) = last_target(&s.readyset).await;
    assert!(
        matches!(destination, QueryDestination::Readyset(_)),
        "{destination:?}: {reason}"
    );

    s.shutdown_tx.shutdown().await;
}
