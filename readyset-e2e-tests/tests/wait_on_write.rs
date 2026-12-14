//! E2E tests for `--wait-on-write-ms` and the `readyset.wait_on_write_ms` session setting: the
//! reply to a committed write is held until the replicator has applied that write. Postgres
//! writes wait on a write marker, and MySQL writes on their own transaction's GTID.
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use readyset_adapter::backend::{BackendBuilder, QueryInfo, UnsupportedSetMode};
use readyset_client_metrics::QueryDestination;
use readyset_client_test_helpers::mysql_helpers::{self, MySQLAdapter};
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

/// Asserts that a read on `client` is served from a cache.
async fn assert_reads_cache(client: &Client) {
    client.query("SELECT v FROM t", &[]).await.unwrap();
    let (destination, reason) = last_target(client).await;
    assert!(
        matches!(destination, QueryDestination::Readyset(_)),
        "{destination:?}: {reason}"
    );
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

    // A value Readyset cannot use is an error, and the session goes on reading from its caches.
    let set = "SET readyset.wait_on_write_ms = '1s'";
    assert!(s.readyset.simple_query(set).await.is_err());
    eventually! {
        s.readyset.query("SELECT v FROM t", &[]).await.unwrap();
        matches!(last_target(&s.readyset).await.0, QueryDestination::Readyset(_))
    }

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
    assert_reads_cache(&s.readyset).await;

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
    assert_reads_cache(&s.readyset).await;

    // So does one that held a single transaction, once that transaction has ended.
    let statements = [
        "BEGIN",
        "SET LOCAL readyset.wait_on_write_ms = 300",
        "INSERT INTO t VALUES (5, 50)",
        "COMMIT",
    ];
    run(&s, &statements).await;
    assert_reads_cache(&s.readyset).await;

    s.shutdown_tx.shutdown().await;
}

/// A cache read in every transaction is skipped too after an unconfirmed write.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(postgres, 15)]
async fn an_always_cache_is_skipped_after_an_unconfirmed_write() {
    let mut s = setup("wait_on_write_always", Some(300)).await;
    let read = "SELECT v FROM t WHERE id = $1";
    s.readyset
        .simple_query(&format!("CREATE CACHE ALWAYS FROM {read}"))
        .await
        .unwrap();
    eventually! {
        s.readyset.query(read, &[&1]).await.unwrap();
        matches!(last_target(&s.readyset).await.0, QueryDestination::Readyset(_))
    }
    s.handle.stop_replication(None).await.unwrap();

    run(&s, &["UPDATE t SET v = 11 WHERE id = 1"]).await;
    for _ in 0..2 {
        let rows = s.readyset.query(read, &[&1]).await.unwrap();
        assert_eq!(rows[0].get::<_, i32>(0), 11);
        assert_eq!(
            last_target(&s.readyset).await,
            (QueryDestination::Upstream, "unconfirmed_write".to_owned())
        );
    }

    s.shutdown_tx.shutdown().await;
}
struct MySqlSetup {
    readyset: mysql_async::Conn,
    handle: Handle,
    shutdown_tx: TestShutdownSender<MySQLAdapter>,
}

/// Starts Readyset over a MySQL database `db` that holds a replicated table `t`, with a cache
/// that serves `SELECT v FROM t WHERE id = ?`.
async fn mysql_setup(db: &str, wait_on_write_ms: u64, require_gtid: bool) -> MySqlSetup {
    readyset_tracing::init_test_logging();
    mysql_helpers::recreate_database(db).await;
    let upstream_opts = mysql_helpers::upstream_config().db_name(Some(db));
    let mut upstream = mysql_async::Conn::new(upstream_opts).await.unwrap();
    upstream
        .query_drop("CREATE TABLE t (id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 10);")
        .await
        .unwrap();

    let backend = BackendBuilder::default()
        .require_authentication(false)
        .wait_on_write_ms(Some(wait_on_write_ms));
    let (rs_opts, handle, shutdown_tx) = TestBuilder::new(backend)
        .recreate_database(false)
        .replicate_db(db)
        .fallback(true)
        // Only the production preset parses a dotted setting name.
        .parsing_preset(ParsingPreset::for_prod())
        .require_gtid(require_gtid)
        .build::<MySQLAdapter>()
        .await;
    let mut readyset = mysql_async::Conn::new(rs_opts).await.unwrap();
    eventually!(
        readyset
            .query_drop("CREATE CACHE FROM SELECT v FROM t WHERE id = ?")
            .await
            .is_ok()
    );
    eventually! {
        mysql_read(&mut readyset, 1).await.0 == Some(10)
    }
    MySqlSetup {
        readyset,
        handle,
        shutdown_tx,
    }
}

/// Reads `v` of row `id`, and where the read went.
async fn mysql_read(readyset: &mut mysql_async::Conn, id: i32) -> (Option<i32>, QueryInfo) {
    let v = readyset
        .exec_first("SELECT v FROM t WHERE id = ?", (id,))
        .await
        .unwrap();
    let info = readyset
        .query_first("EXPLAIN LAST STATEMENT")
        .await
        .unwrap()
        .unwrap();
    (v, info)
}

/// Asserts that the cache serves row `id` with `v`.
async fn assert_cached(readyset: &mut mysql_async::Conn, id: i32, v: i32) {
    let (read, info) = mysql_read(readyset, id).await;
    assert!(
        matches!(info.destination, QueryDestination::Readyset(_)),
        "{:?}: {}",
        info.destination,
        info.reason
    );
    assert_eq!(read, Some(v));
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql, modern, gtid)]
async fn mysql_committed_writes_are_cached_before_they_are_acknowledged() {
    let mut s = mysql_setup("wait_on_write_mysql_held", 30_000, true).await;

    // An autocommit write over the text protocol.
    s.readyset
        .query_drop("INSERT INTO t VALUES (2, 20)")
        .await
        .unwrap();
    assert_cached(&mut s.readyset, 2, 20).await;

    // An autocommit write over the binary protocol.
    s.readyset
        .exec_drop("UPDATE t SET v = ? WHERE id = ?", (21, 2))
        .await
        .unwrap();
    assert_cached(&mut s.readyset, 2, 21).await;

    // A write in a transaction is cached by the time its COMMIT is acknowledged.
    for statement in ["BEGIN", "INSERT INTO t VALUES (3, 30)", "COMMIT"] {
        s.readyset.query_drop(statement).await.unwrap();
    }
    assert_cached(&mut s.readyset, 3, 30).await;

    s.shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql, modern, gtid)]
async fn mysql_a_write_is_acknowledged_once_its_wait_reaches_the_limit() {
    let limit = Duration::from_millis(300);
    let mut s = mysql_setup("wait_on_write_mysql_limit", 300, true).await;
    s.handle.stop_replication(None).await.unwrap();

    let start = Instant::now();
    s.readyset
        .query_drop("INSERT INTO t VALUES (2, 20)")
        .await
        .unwrap();
    assert!(start.elapsed() >= limit);
    let (_, info) = mysql_read(&mut s.readyset, 1).await;
    assert_eq!(
        (info.destination, info.reason.as_str()),
        (QueryDestination::Upstream, "unconfirmed_write")
    );

    s.shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql, modern, gtid)]
async fn mysql_a_statement_that_commits_implicitly_is_held() {
    let limit = Duration::from_millis(300);
    let mut s = mysql_setup("wait_on_write_mysql_implicit", 300, true).await;
    // With replication stopped, a held statement waits for the whole limit.
    s.handle.stop_replication(None).await.unwrap();

    // A second BEGIN and a DDL each commit the transaction open before them, and the DDL leaves
    // none open for the INSERT that follows it.
    let statements = [
        ("BEGIN", false),
        ("INSERT INTO t VALUES (2, 20)", false),
        ("BEGIN", true),
        ("INSERT INTO t VALUES (3, 30)", false),
        ("CREATE TABLE u (id INT PRIMARY KEY)", true),
        ("INSERT INTO t VALUES (4, 40)", true),
    ];
    for (statement, commits) in statements {
        let start = Instant::now();
        s.readyset.query_drop(statement).await.unwrap();
        assert!(
            !commits || start.elapsed() >= limit,
            "{statement} was not held"
        );
    }

    s.shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql, modern, gtid)]
async fn mysql_writes_are_not_held_without_gtid_replication() {
    let mut s = mysql_setup("wait_on_write_mysql_file", 30_000, false).await;
    s.handle.stop_replication(None).await.unwrap();

    let start = Instant::now();
    s.readyset
        .query_drop("INSERT INTO t VALUES (2, 20)")
        .await
        .unwrap();
    assert!(start.elapsed() < Duration::from_secs(10));
    assert_cached(&mut s.readyset, 1, 10).await;

    s.shutdown_tx.shutdown().await;
}

/// Runs `statements` in order on `readyset`, and returns whether the last of them was held for
/// at least `limit`.
async fn mysql_held(
    readyset: &mut mysql_async::Conn,
    statements: &[&str],
    limit: Duration,
) -> bool {
    let (last, rest) = statements.split_last().expect("a statement");
    for statement in rest {
        readyset.query_drop(*statement).await.unwrap();
    }
    let start = Instant::now();
    readyset.query_drop(*last).await.unwrap();
    start.elapsed() >= limit
}

#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql, modern, gtid)]
async fn mysql_a_session_sets_its_own_limit() {
    let limit = Duration::from_millis(1000);
    let mut s = mysql_setup("wait_on_write_mysql_session", 0, true).await;
    // With replication stopped, a held write waits for the whole limit.
    s.handle.stop_replication(None).await.unwrap();
    let rs = &mut s.readyset;

    let set = "SET readyset.wait_on_write_ms = 1000";
    assert!(mysql_held(rs, &[set, "INSERT INTO t VALUES (2, 20)"], limit).await);
    let set = "SET readyset.wait_on_write_ms = 0";
    assert!(!mysql_held(rs, &[set, "INSERT INTO t VALUES (3, 30)"], limit).await);

    // A limit set in a transaction that rolls back is gone with it.
    let statements = [
        "BEGIN",
        "SET readyset.wait_on_write_ms = 1000",
        "ROLLBACK",
        "INSERT INTO t VALUES (4, 40)",
    ];
    assert!(!mysql_held(rs, &statements, limit).await);

    // The setting can share a SET with upstream variables.
    let set = "SET autocommit = 1, readyset.wait_on_write_ms = 1000";
    assert!(mysql_held(rs, &[set, "INSERT INTO t VALUES (5, 50)"], limit).await);
    let set = "SET readyset.wait_on_write_ms = DEFAULT";
    assert!(!mysql_held(rs, &[set, "INSERT INTO t VALUES (6, 60)"], limit).await);

    s.shutdown_tx.shutdown().await;
}
