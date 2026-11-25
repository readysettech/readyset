use std::time::Duration;
use std::{assert_matches, mem};

use readyset_adapter::backend::MigrationMode;
use readyset_adapter::query_status_cache::MigrationStyle;
use readyset_client_metrics::QueryDestination;
use readyset_client_test_helpers::psql_helpers::{self, PostgreSQLAdapter};
use readyset_client_test_helpers::{Adapter, TestBuilder, derive_test_name};
use readyset_server::Handle;
use readyset_sql_parsing::ParsingPreset;
use readyset_util::eventually;
use test_utils::{tags, upstream};
use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage};

/// Create table `t` in `db` on the upstream.
async fn create_table(db: &str) {
    let mut config = psql_helpers::upstream_config();
    config.dbname(db);
    let upstream = psql_helpers::connect(config).await;
    upstream
        .simple_query("CREATE TABLE t (a INT PRIMARY KEY, b INT); INSERT INTO t VALUES (1, 1)")
        .await
        .unwrap();
}

/// Recreate the test's two databases with table `t` in each, and return their names.
async fn create_databases() -> (String, String) {
    let url_db = derive_test_name();
    let other_db = format!("{url_db}_other");
    for db in [&url_db, &other_db] {
        PostgreSQLAdapter::recreate_database(db).await;
        create_table(db).await;
    }
    (url_db, other_db)
}

/// Connect to `db` on Readyset.
async fn connect(rs_opts: &Config, db: &str) -> Client {
    let mut config = rs_opts.clone();
    config.dbname(db);
    psql_helpers::connect(config).await
}

/// The catalogs of the controller's replication channels.
async fn channel_catalogs(handle: &mut Handle) -> Vec<Option<String>> {
    let status = handle.status().await.unwrap();
    status.channels.into_iter().map(|c| c.catalog).collect()
}

/// The databases with a Readyset replication slot, out of `databases`.
async fn databases_with_slots(databases: &[&str]) -> Vec<String> {
    let upstream = psql_helpers::connect(psql_helpers::upstream_config()).await;
    let mut found: Vec<String> = upstream
        .query(
            "SELECT database::text FROM pg_replication_slots \
             WHERE slot_name LIKE 'readyset%' AND database = ANY($1)",
            &[&databases],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    found.sort();
    found
}

/// `--replication-databases` replicates each database with its own slot, and the stored list
/// outlives the flag.
#[tokio::test]
#[tags(serial)]
#[upstream(postgres)]
async fn replicates_each_database() {
    readyset_tracing::init_test_logging();

    let (url_db, other_db) = create_databases().await;

    let (_rs_opts, mut handle, mut shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&url_db)
        .fallback(true)
        .replication_catalogs(vec![other_db.clone()])
        .build::<PostgreSQLAdapter>()
        .await;

    let expected = vec![None, Some(other_db.clone())];
    assert_eq!(channel_catalogs(&mut handle).await, expected);
    let mut databases = [url_db.as_str(), other_db.as_str()];
    databases.sort();
    assert_eq!(databases_with_slots(&databases).await, databases);

    // The stored list wins over the flag.
    let builder = shutdown_tx.builder_mut();
    *builder = mem::take(builder).replication_catalogs(Vec::new());
    let (_rs_opts, mut handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    assert_eq!(channel_catalogs(&mut handle).await, expected);

    shutdown_tx.shutdown().await;
}

/// Wait until `query` on `conn` reads `expected` from a destination that `destination` accepts.
async fn wait_for_read(
    conn: &Client,
    query: &str,
    expected: &str,
    destination: fn(&QueryDestination) -> bool,
) {
    eventually!(attempts: 60, sleep: Duration::from_millis(500), run_test: {
        let value = match conn.simple_query(query).await.unwrap().into_iter().next() {
            Some(SimpleQueryMessage::Row(row)) => row.get(0).map(String::from),
            _ => None,
        };
        (value, psql_helpers::last_query_info(conn).await)
    }, then_assert: |(value, info)| {
        assert!(destination(&info.destination), "{info:?}");
        assert_eq!(value.as_deref(), Some(expected));
    });
}

/// Wait until `query` on `conn` reads `expected` from a deep cache.
async fn wait_for_cache_read(conn: &Client, query: &str, expected: &str) {
    wait_for_read(conn, query, expected, |destination| {
        matches!(destination, QueryDestination::Readyset(_))
    })
    .await
}

/// Return whether Readyset rejects a new session on `db`.
async fn session_rejected(rs_opts: &Config, db: &str) -> bool {
    let mut config = rs_opts.clone();
    config.dbname(db);
    config.connect(NoTls).await.is_err()
}

/// A name with the session's database resolves like a name without it, and a name with another
/// database is an error.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn three_part_name_on_url_database() {
    readyset_tracing::init_test_logging();

    let url_db = derive_test_name();
    PostgreSQLAdapter::recreate_database(&url_db).await;
    create_table(&url_db).await;

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&url_db)
        .fallback(true)
        .migration_style(MigrationStyle::Explicit)
        // Only sqlparser parses three-part names.
        .parsing_preset(ParsingPreset::for_prod())
        .build::<PostgreSQLAdapter>()
        .await;
    let rs = connect(&rs_opts, &url_db).await;

    let create = format!("CREATE CACHE FROM SELECT b FROM {url_db}.public.t WHERE a = $1");
    eventually!(rs.simple_query(&create).await.is_ok());
    let three_part = format!("SELECT b FROM {url_db}.public.t WHERE a = 1");
    wait_for_cache_read(&rs, &three_part, "1").await;
    wait_for_cache_read(&rs, "SELECT b FROM public.t WHERE a = 1", "1").await;

    let other_db = format!("{url_db}_other");
    let create = format!("CREATE CACHE FROM SELECT b FROM {other_db}.public.t WHERE a = $1");
    let select = format!("SELECT b FROM {other_db}.public.t WHERE a = 1");
    for statement in [create, select] {
        let error = rs.simple_query(&statement).await.unwrap_err();
        let message = error.as_db_error().map(|e| e.message());
        assert!(
            message.is_some_and(|m| m.contains("cross-database")),
            "{statement}: {error:?}"
        );
    }

    // `t` is already replicated, and the other database is not replicated.
    for statement in [
        format!("ALTER READYSET ADD TABLES {url_db}.public.t"),
        format!("ALTER READYSET ADD TABLES {other_db}.public.t"),
        format!("ALTER READYSET RESNAPSHOT TABLE {other_db}.public.t"),
    ] {
        assert!(rs.simple_query(&statement).await.is_err(), "{statement}");
    }

    // The controller recreates the cache from its statement, which has the three-part name.
    drop(rs);
    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    let rs = connect(&rs_opts, &url_db).await;
    wait_for_cache_read(&rs, &three_part, "1").await;

    shutdown_tx.shutdown().await;
}

/// Run `statements` in `db` on the upstream.
async fn run_upstream(db: &str, statements: &str) {
    let mut config = psql_helpers::upstream_config();
    config.dbname(db);
    let upstream = psql_helpers::connect(config).await;
    upstream.simple_query(statements).await.unwrap();
}

const QUERY: &str = "SELECT b FROM t WHERE a = 1";

/// The `database` column of the caches with `name` in `SHOW CACHES`.
async fn cache_databases(conn: &Client, name: &str) -> Vec<String> {
    conn.simple_query("SHOW CACHES")
        .await
        .unwrap()
        .into_iter()
        .filter_map(|msg| match msg {
            SimpleQueryMessage::Row(row) if row.get("name") == Some(name) => {
                row.get("database").map(String::from)
            }
            _ => None,
        })
        .collect()
}

/// The sorted `query` and `database` columns of the `EXPLAIN CACHES` statement `explain`.
async fn explained_caches(conn: &Client, explain: &str) -> Vec<(String, Option<String>)> {
    let mut caches: Vec<_> = conn
        .simple_query(explain)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|msg| match msg {
            SimpleQueryMessage::Row(row) => {
                let database = row.try_get("database").ok().flatten().map(String::from);
                row.get("query").map(|query| (query.to_string(), database))
            }
            _ => None,
        })
        .collect();
    caches.sort();
    caches
}

/// The sorted `table` column of `SHOW READYSET TABLES`.
async fn shown_tables(conn: &Client) -> Vec<String> {
    let mut tables: Vec<String> = conn
        .simple_query("SHOW READYSET TABLES")
        .await
        .unwrap()
        .into_iter()
        .filter_map(|msg| match msg {
            SimpleQueryMessage::Row(row) => row.get("table").map(String::from),
            _ => None,
        })
        .collect();
    tables.sort();
    tables
}

/// A session on a replicated database reads that database's rows from its own deep caches.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn caches_each_database() {
    readyset_tracing::init_test_logging();

    let (url_db, other_db) = create_databases().await;
    run_upstream(
        &other_db,
        "UPDATE t SET b = 2; CREATE VIEW v AS SELECT a, b FROM t; \
         CREATE TABLE w (a INT PRIMARY KEY)",
    )
    .await;
    run_upstream(&url_db, "CREATE TABLE u (a INT PRIMARY KEY)").await;

    let (rs_opts, _handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&url_db)
        .fallback(true)
        .replication_catalogs(vec![other_db.clone()])
        .migration_mode(MigrationMode::OutOfBand)
        .migration_style(MigrationStyle::Explicit)
        // Only sqlparser parses three-part names.
        .parsing_preset(ParsingPreset::for_prod())
        .build::<PostgreSQLAdapter>()
        .await;
    let url_rs = connect(&rs_opts, &url_db).await;
    let other_rs = connect(&rs_opts, &other_db).await;

    let create = "CREATE CACHE FROM SELECT b FROM t WHERE a = $1";
    eventually!(url_rs.simple_query(create).await.is_ok());
    eventually!(other_rs.simple_query(create).await.is_ok());
    wait_for_cache_read(&url_rs, QUERY, "1").await;
    wait_for_cache_read(&other_rs, QUERY, "2").await;

    // A session lists the tables in its own database.
    let expected = [r#""public"."t""#, r#""public"."u""#];
    assert_eq!(shown_tables(&url_rs).await, expected);
    let expected = [r#""public"."t""#, r#""public"."w""#];
    assert_eq!(shown_tables(&other_rs).await, expected);

    // A write reaches only the cache on its own database.
    run_upstream(&other_db, "UPDATE t SET b = 20").await;
    wait_for_cache_read(&other_rs, QUERY, "20").await;
    wait_for_cache_read(&url_rs, QUERY, "1").await;
    run_upstream(&url_db, "UPDATE t SET b = 10").await;
    wait_for_cache_read(&url_rs, QUERY, "10").await;
    wait_for_cache_read(&other_rs, QUERY, "20").await;

    // Names with a schema or the session's database read the same cache.
    wait_for_cache_read(&other_rs, "SELECT b FROM public.t WHERE a = 1", "20").await;
    let three_part = format!("SELECT b FROM {other_db}.public.t WHERE a = 1");
    wait_for_cache_read(&other_rs, &three_part, "20").await;

    // A view resolves its tables in its own database.
    let create = "CREATE CACHE FROM SELECT b FROM v WHERE a = $1";
    eventually!(other_rs.simple_query(create).await.is_ok());
    wait_for_cache_read(&other_rs, "SELECT b FROM v WHERE a = 1", "20").await;

    // Dropping a cache by name leaves the other database's cache of the same statement.
    let named = "SELECT a FROM t WHERE b = $1";
    let create = format!("CREATE CACHE q FROM {named}");
    eventually!(url_rs.simple_query(&create).await.is_ok());
    let create = format!("CREATE CACHE q_other FROM {named}");
    eventually!(other_rs.simple_query(&create).await.is_ok());
    wait_for_cache_read(&url_rs, "SELECT a FROM t WHERE b = 10", "1").await;
    wait_for_cache_read(&other_rs, "SELECT a FROM t WHERE b = 20", "1").await;
    assert_eq!(cache_databases(&url_rs, "q").await, [url_db.as_str()]);
    let shown = cache_databases(&url_rs, "q_other").await;
    assert_eq!(shown, [other_db.as_str()]);
    // Without ALL, a session explains the caches in its own database.
    let all = explained_caches(&url_rs, "EXPLAIN ALL CACHES").await;
    for (conn, database, has_q_other) in [(&url_rs, &url_db, false), (&other_rs, &other_db, true)] {
        let expected: Vec<_> = all
            .iter()
            .filter(|(_, shown)| shown.as_ref() == Some(database))
            .map(|(query, _)| (query.clone(), None))
            .collect();
        assert!(!expected.is_empty());
        assert_eq!(explained_caches(conn, "EXPLAIN CACHES").await, expected);
        let q_other = expected.iter().any(|(query, _)| query.contains("q_other"));
        assert_eq!(q_other, has_q_other);
    }
    other_rs.simple_query("DROP CACHE q_other").await.unwrap();
    other_rs
        .simple_query("SELECT a FROM t WHERE b = 20")
        .await
        .unwrap();
    let info = psql_helpers::last_query_info(&other_rs).await;
    assert_matches!(info.destination, QueryDestination::Upstream, "{info:?}");
    wait_for_cache_read(&url_rs, "SELECT a FROM t WHERE b = 10", "1").await;

    // A cache that keeps its literals inline serves and is dropped on its own database.
    let kept = "SELECT b FROM t WHERE a = 1 AND a < 5";
    let prepared = "SELECT b FROM t WHERE a = $1 AND a < 5";
    for (conn, name, expected) in [(&url_rs, "kept", 10), (&other_rs, "kept_other", 20)] {
        let create = format!("CREATE CACHE {name} WITH (AUTOPARAM OFF) FROM {prepared}");
        eventually!(conn.simple_query(&create).await.is_ok());
        wait_for_cache_read(conn, kept, &expected.to_string()).await;
        let rows = conn.query(prepared, &[&1i32]).await.unwrap();
        assert_eq!(rows[0].get::<_, i32>(0), expected);
        let info = psql_helpers::last_query_info(conn).await;
        assert_matches!(info.destination, QueryDestination::Readyset(_), "{info:?}");
    }
    other_rs
        .simple_query("DROP CACHE kept_other")
        .await
        .unwrap();
    other_rs.simple_query(kept).await.unwrap();
    let info = psql_helpers::last_query_info(&other_rs).await;
    assert_matches!(info.destination, QueryDestination::Upstream, "{info:?}");
    wait_for_cache_read(&url_rs, kept, "10").await;

    // Resnapshotting a table drops the caches over the table in the session's database.
    other_rs
        .simple_query("ALTER READYSET RESNAPSHOT TABLE public.t")
        .await
        .unwrap();
    eventually!(run_test: {
        other_rs.simple_query(QUERY).await.unwrap();
        psql_helpers::last_query_info(&other_rs).await
    }, then_assert: |info| {
        assert_matches!(info.destination, QueryDestination::Upstream, "{info:?}");
    });
    wait_for_cache_read(&url_rs, QUERY, "10").await;
    wait_for_cache_read(&url_rs, "SELECT a FROM t WHERE b = 10", "1").await;
    let create = "CREATE CACHE FROM SELECT b FROM t WHERE a = $1";
    eventually!(other_rs.simple_query(create).await.is_ok());
    wait_for_cache_read(&other_rs, QUERY, "20").await;

    // `u` is replicated in the URL's database, and the other database has no such table.
    let add = "ALTER READYSET ADD TABLES public.u";
    other_rs.simple_query(add).await.unwrap();
    assert!(url_rs.simple_query(add).await.is_err());

    shutdown_tx.shutdown().await;
}

/// The id in `SHOW PROXIED QUERIES` of the query whose text contains `fragment`.
async fn proxied_query_id(conn: &Client, fragment: &str) -> String {
    conn.simple_query("SHOW PROXIED QUERIES")
        .await
        .unwrap()
        .into_iter()
        .find_map(|msg| match msg {
            SimpleQueryMessage::Row(row) if row.get(1).is_some_and(|q| q.contains(fragment)) => {
                row.get(0).map(String::from)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no proxied query with '{fragment}'"))
}

/// After a restart, each database's deep caches read that database's rows.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn recovers_caches_on_each_database() {
    readyset_tracing::init_test_logging();

    let (url_db, other_db) = create_databases().await;
    run_upstream(&other_db, "UPDATE t SET b = 2").await;

    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&url_db)
        .fallback(true)
        .replication_catalogs(vec![other_db.clone()])
        .migration_mode(MigrationMode::OutOfBand)
        .migration_style(MigrationStyle::Explicit)
        .build::<PostgreSQLAdapter>()
        .await;
    let url_rs = connect(&rs_opts, &url_db).await;
    let other_rs = connect(&rs_opts, &other_db).await;

    let named = "SELECT a FROM t WHERE b = $1";
    let kept = "SELECT b FROM t WHERE a = $1 AND a < 5";
    for (conn, suffix) in [(&url_rs, ""), (&other_rs, "_other")] {
        for create in [
            "CREATE CACHE FROM SELECT b FROM t WHERE a = $1",
            &format!("CREATE CACHE q{suffix} FROM {named}"),
            &format!("CREATE CACHE kept{suffix} WITH (AUTOPARAM OFF) FROM {kept}"),
        ] {
            eventually!(conn.simple_query(create).await.is_ok());
        }
    }

    // A cache created from a query id is on the database of the session that ran the query.
    let by_id = "SELECT a + b FROM t WHERE a = 1";
    other_rs.simple_query(by_id).await.unwrap();
    let id = proxied_query_id(&url_rs, "+").await;
    let create = format!("CREATE CACHE FROM {id}");
    eventually!(url_rs.simple_query(&create).await.is_ok());

    drop((url_rs, other_rs));
    let (rs_opts, _handle, shutdown_tx) = shutdown_tx.restart(handle).await;

    for (db, b) in [(&url_db, 1), (&other_db, 2)] {
        let conn = connect(&rs_opts, db).await;
        wait_for_cache_read(&conn, QUERY, &b.to_string()).await;
        for (query, param, expected) in [(named, b, 1), (kept, 1, b)] {
            let rows = conn.query(query, &[&param]).await.unwrap();
            assert_eq!(rows[0].get::<_, i32>(0), expected, "{query}");
            let info = psql_helpers::last_query_info(&conn).await;
            assert_matches!(info.destination, QueryDestination::Readyset(_), "{info:?}");
        }
    }
    let other_rs = connect(&rs_opts, &other_db).await;
    wait_for_cache_read(&other_rs, by_id, "3").await;

    shutdown_tx.shutdown().await;
}

/// The value of the variable `name` in `SHOW READYSET STATUS`.
async fn status_value(conn: &Client, name: &str) -> Option<String> {
    conn.simple_query("SHOW READYSET STATUS")
        .await
        .unwrap()
        .into_iter()
        .find_map(|msg| match msg {
            SimpleQueryMessage::Row(row) if row.get(0) == Some(name) => {
                row.get(1).map(String::from)
            }
            _ => None,
        })
}

/// The replication status of `channel` in `SHOW READYSET STATUS`.
async fn channel_status(conn: &Client, channel: &str) -> String {
    status_value(conn, &format!("Replication Status (channel '{channel}')"))
        .await
        .unwrap_or_else(|| panic!("no replication status for channel '{channel}'"))
}

/// Whether the Readyset replication slot in `db` is active.
async fn slot_active(db: &str) -> bool {
    let upstream = psql_helpers::connect(psql_helpers::upstream_config()).await;
    let row = upstream
        .query_one(
            "SELECT active FROM pg_replication_slots \
             WHERE slot_name LIKE 'readyset%' AND database = $1",
            &[&db],
        )
        .await
        .unwrap();
    row.get(0)
}

/// The upstream's current WAL write position.
async fn wal_position() -> String {
    let upstream = psql_helpers::connect(psql_helpers::upstream_config()).await;
    let row = upstream
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await
        .unwrap();
    row.get(0)
}

/// Wait until the Readyset replication slot in `db` is `active`.
async fn wait_for_slot(db: &str, active: bool) {
    eventually!(attempts: 60, sleep: Duration::from_millis(500), run_test: {
        slot_active(db).await
    }, then_assert: |is_active| {
        assert_eq!(is_active, active, "slot in {db}");
    });
}

/// `FOR CHANNEL` stops, starts and positions one database's replication channel, and the
/// statements without it act on all channels.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn stops_and_starts_each_channel() {
    readyset_tracing::init_test_logging();

    let (url_db, other_db) = create_databases().await;

    let (rs_opts, _handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&url_db)
        .fallback(true)
        .replication_catalogs(vec![other_db.clone()])
        .replication_lag_interval(1)
        // Only sqlparser parses `FOR CHANNEL`.
        .parsing_preset(ParsingPreset::for_prod())
        .build::<PostgreSQLAdapter>()
        .await;
    let rs = connect(&rs_opts, &url_db).await;

    eventually!(run_test: { status_value(&rs, "Status").await }, then_assert: |status| {
        assert_eq!(status.as_deref(), Some("Online"));
    });
    assert_eq!(channel_status(&rs, "").await, "Running");
    assert_eq!(channel_status(&rs, &other_db).await, "Running");

    // The lag view has one row per running channel.
    eventually!(run_test: {
        let mut channels: Vec<String> = rs
            .simple_query("SELECT channel FROM readyset.replication_status")
            .await
            .unwrap()
            .into_iter()
            .filter_map(|msg| match msg {
                SimpleQueryMessage::Row(row) => row.get(0).map(String::from),
                _ => None,
            })
            .collect();
        channels.sort();
        channels
    }, then_assert: |channels| {
        assert_eq!(channels, vec![String::new(), other_db.clone()]);
    });

    let other_rs = connect(&rs_opts, &other_db).await;
    wait_for_cache_read(&rs, QUERY, "1").await;
    wait_for_cache_read(&other_rs, QUERY, "1").await;

    let other = format!("FOR CHANNEL '{other_db}'");
    rs.simple_query(&format!("ALTER READYSET STOP REPLICATION {other}"))
        .await
        .unwrap();
    assert_eq!(channel_status(&rs, &other_db).await, "Stopped");
    assert_eq!(channel_status(&rs, "").await, "Running");
    wait_for_slot(&other_db, false).await;
    wait_for_slot(&url_db, true).await;
    let position = wal_position().await;

    // The stopped channel's caches keep their rows while the other channel replicates.
    run_upstream(&url_db, "UPDATE t SET b = 2").await;
    run_upstream(&other_db, "UPDATE t SET b = 2").await;
    wait_for_cache_read(&rs, QUERY, "2").await;
    wait_for_cache_read(&other_rs, QUERY, "1").await;

    for statement in [
        format!("ALTER READYSET STOP REPLICATION {other}"),
        "ALTER READYSET START REPLICATION FOR CHANNEL ''".into(),
        "ALTER READYSET STOP REPLICATION FOR CHANNEL 'nope'".into(),
        format!("ALTER READYSET SET REPLICATION POSITION '0/1' FOR CHANNEL '{url_db}'"),
    ] {
        assert!(rs.simple_query(&statement).await.is_err(), "{statement}");
    }

    rs.simple_query(&format!(
        "ALTER READYSET SET REPLICATION POSITION '{position}' {other}"
    ))
    .await
    .unwrap();
    for bound in ["Minimum", "Maximum"] {
        let name = format!("{bound} Replication Offset (channel '{other_db}')");
        let offset = status_value(&rs, &name).await;
        assert_eq!(offset, Some(format!("({position}, {position})")), "{name}");
    }

    rs.simple_query(&format!("ALTER READYSET START REPLICATION {other}"))
        .await
        .unwrap();
    assert_eq!(channel_status(&rs, &other_db).await, "Running");
    wait_for_slot(&other_db, true).await;
    wait_for_cache_read(&other_rs, QUERY, "2").await;

    // The URL database's channel is '', and its name also refers to it.
    for channel in ["", url_db.as_str()] {
        rs.simple_query(&format!(
            "ALTER READYSET STOP REPLICATION FOR CHANNEL '{channel}'"
        ))
        .await
        .unwrap();
        assert_eq!(channel_status(&rs, "").await, "Stopped");
        assert_eq!(channel_status(&rs, &other_db).await, "Running");
        rs.simple_query(&format!(
            "ALTER READYSET START REPLICATION FOR CHANNEL '{channel}'"
        ))
        .await
        .unwrap();
        assert_eq!(channel_status(&rs, "").await, "Running");
    }

    // Without a channel, the statements act on all channels.
    rs.simple_query("ALTER READYSET STOP REPLICATION")
        .await
        .unwrap();
    assert_eq!(channel_status(&rs, "").await, "Stopped");
    assert_eq!(channel_status(&rs, &other_db).await, "Stopped");
    // With more than one channel, SET REPLICATION POSITION needs a channel.
    let err = rs
        .simple_query(&format!(
            "ALTER READYSET SET REPLICATION POSITION '{position}'"
        ))
        .await
        .unwrap_err();
    let message = err.as_db_error().unwrap().message();
    assert!(message.contains("requires FOR CHANNEL"), "{message}");

    // A replicator error has its channel in the variable name.
    let upstream = psql_helpers::connect(psql_helpers::upstream_config()).await;
    let allow_connections = format!("ALTER DATABASE {url_db} ALLOW_CONNECTIONS");
    upstream
        .simple_query(&format!("{allow_connections} false"))
        .await
        .unwrap();
    rs.simple_query("ALTER READYSET START REPLICATION")
        .await
        .unwrap();
    eventually!(run_test: {
        status_value(&rs, "Last replicator error (channel '')").await
    }, then_assert: |error| {
        assert!(error.is_some());
    });
    upstream
        .simple_query(&format!("{allow_connections} true"))
        .await
        .unwrap();
    assert_eq!(channel_status(&rs, "").await, "Running");
    assert_eq!(channel_status(&rs, &other_db).await, "Running");
    wait_for_slot(&url_db, true).await;
    wait_for_slot(&other_db, true).await;

    shutdown_tx.shutdown().await;
}

/// `ALTER READYSET ADD DATABASES` starts replicating a database, and the database is still
/// replicated after a restart.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn adds_database_at_runtime() {
    readyset_tracing::init_test_logging();

    let (url_db, other_db) = create_databases().await;
    run_upstream(&other_db, "UPDATE t SET b = 2").await;

    let (rs_opts, mut handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&url_db)
        .fallback(true)
        .migration_mode(MigrationMode::OutOfBand)
        .migration_style(MigrationStyle::Explicit)
        // Only sqlparser parses `ADD DATABASES`.
        .parsing_preset(ParsingPreset::for_prod())
        .build::<PostgreSQLAdapter>()
        .await;
    let url_rs = connect(&rs_opts, &url_db).await;

    // Sessions on the other database are rejected until it is replicated.
    assert!(session_rejected(&rs_opts, &other_db).await);

    // The URL's database is already replicated, and the last database does not exist.
    for database in [url_db.clone(), format!("{url_db}_missing")] {
        let add = format!("ALTER READYSET ADD DATABASES {database}");
        assert!(url_rs.simple_query(&add).await.is_err(), "{add}");
    }
    assert_eq!(channel_catalogs(&mut handle).await, vec![None]);

    let add = format!("ALTER READYSET ADD DATABASES {other_db}");
    url_rs.simple_query(&add).await.unwrap();
    let expected = vec![None, Some(other_db.clone())];
    assert_eq!(channel_catalogs(&mut handle).await, expected);
    assert!(url_rs.simple_query(&add).await.is_err());

    let other_rs = connect(&rs_opts, &other_db).await;
    let create = "CREATE CACHE FROM SELECT b FROM t WHERE a = $1";
    eventually!(url_rs.simple_query(create).await.is_ok());
    eventually!(attempts: 60, sleep: Duration::from_millis(500), {
        other_rs.simple_query(create).await.is_ok()
    });
    wait_for_cache_read(&url_rs, QUERY, "1").await;
    wait_for_cache_read(&other_rs, QUERY, "2").await;
    run_upstream(&other_db, "UPDATE t SET b = 20").await;
    wait_for_cache_read(&other_rs, QUERY, "20").await;
    let mut databases = [url_db.as_str(), other_db.as_str()];
    databases.sort();
    assert_eq!(databases_with_slots(&databases).await, databases);

    drop((url_rs, other_rs));
    let (rs_opts, mut handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    assert_eq!(channel_catalogs(&mut handle).await, expected);
    let other_rs = connect(&rs_opts, &other_db).await;
    wait_for_cache_read(&other_rs, QUERY, "20").await;
    run_upstream(&other_db, "UPDATE t SET b = 30").await;
    wait_for_cache_read(&other_rs, QUERY, "30").await;

    shutdown_tx.shutdown().await;
}

/// Wait until `query` on `conn` is sent to the upstream.
async fn wait_for_upstream(conn: &Client, query: &str) {
    eventually!(run_test: {
        conn.simple_query(query).await.unwrap();
        psql_helpers::last_query_info(conn).await
    }, then_assert: |info| {
        assert_matches!(info.destination, QueryDestination::Upstream, "{info:?}");
    });
}

/// `ALTER READYSET ADD TABLES` and `RESNAPSHOT TABLE` accept a table with its database, and use
/// the session's database for a table without one.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn adds_tables_with_database() {
    readyset_tracing::init_test_logging();

    let (url_db, other_db) = create_databases().await;
    let create_u = "CREATE TABLE u (a INT PRIMARY KEY, b INT); INSERT INTO u VALUES (1, 1)";
    let create_w = "CREATE TABLE w (a INT PRIMARY KEY, b INT); INSERT INTO w VALUES (1, 3)";
    run_upstream(&url_db, &format!("{create_u}; {create_w}")).await;
    run_upstream(&other_db, &format!("{create_u}; UPDATE u SET b = 2")).await;

    let (rs_opts, _handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&url_db)
        .fallback(true)
        .replication_tables("public.t".into())
        .migration_mode(MigrationMode::OutOfBand)
        .migration_style(MigrationStyle::Explicit)
        // Only sqlparser parses three-part names and `ADD DATABASES`.
        .parsing_preset(ParsingPreset::for_prod())
        .build::<PostgreSQLAdapter>()
        .await;
    let url_rs = connect(&rs_opts, &url_db).await;
    let create_u = "CREATE CACHE FROM SELECT b FROM u WHERE a = $1";
    let create_w = "CREATE CACHE FROM SELECT b FROM w WHERE a = $1";
    let query_u = "SELECT b FROM u WHERE a = 1";
    let query_w = "SELECT b FROM w WHERE a = 1";

    // A table without a database is in the session's database.
    let add = "ALTER READYSET ADD TABLES public.u";
    url_rs.simple_query(add).await.unwrap();
    eventually!(url_rs.simple_query(create_u).await.is_ok());
    wait_for_cache_read(&url_rs, query_u, "1").await;

    let add_database = format!("ALTER READYSET ADD DATABASES {other_db}");
    url_rs.simple_query(&add_database).await.unwrap();
    let missing = format!("ALTER READYSET ADD TABLES {url_db}_missing.public.w");
    assert!(url_rs.simple_query(&missing).await.is_err());

    let other_rs = connect(&rs_opts, &other_db).await;
    other_rs.simple_query(add).await.unwrap();
    let add = format!("ALTER READYSET ADD TABLES {url_db}.public.w");
    other_rs.simple_query(&add).await.unwrap();
    eventually!(url_rs.simple_query(create_w).await.is_ok());
    eventually!(attempts: 60, sleep: Duration::from_millis(500), {
        other_rs.simple_query(create_u).await.is_ok()
    });
    wait_for_cache_read(&url_rs, query_w, "3").await;
    wait_for_cache_read(&other_rs, query_u, "2").await;
    wait_for_cache_read(&url_rs, query_u, "1").await;

    // Resnapshotting a table drops the caches over the table in its database.
    let resnapshot = format!("ALTER READYSET RESNAPSHOT TABLE {other_db}.public.u");
    for (conn, resnapshot) in [
        (&url_rs, resnapshot.as_str()),
        (&other_rs, "ALTER READYSET RESNAPSHOT TABLE public.u"),
    ] {
        conn.simple_query(resnapshot).await.unwrap();
        wait_for_upstream(&other_rs, query_u).await;
        wait_for_cache_read(&url_rs, query_u, "1").await;
        eventually!(attempts: 60, sleep: Duration::from_millis(500), {
            other_rs.simple_query(create_u).await.is_ok()
        });
        wait_for_cache_read(&other_rs, query_u, "2").await;
    }
    let resnapshot = format!("ALTER READYSET RESNAPSHOT TABLE {url_db}.public.w");
    other_rs.simple_query(&resnapshot).await.unwrap();
    wait_for_upstream(&url_rs, query_w).await;
    wait_for_cache_read(&url_rs, query_u, "1").await;

    shutdown_tx.shutdown().await;
}

/// Return whether the controller has no table or schema replication offsets in `catalog`.
async fn no_replication_offsets(handle: &mut Handle, catalog: &str) -> bool {
    let offsets = handle.replication_offsets(Some(catalog.into())).await;
    let offsets = offsets.unwrap();
    offsets.schema.is_none() && offsets.tables.is_empty()
}

/// Return whether the controller has no table statuses in `catalog`.
async fn no_table_statuses(handle: &mut Handle, catalog: &str) -> bool {
    let statuses = handle.table_statuses(true).await.unwrap();
    !statuses
        .keys()
        .any(|table| table.catalog.as_deref() == Some(catalog))
}

/// `ALTER READYSET DROP DATABASES` stops replicating a database and drops what Readyset holds for
/// it, and the database is still dropped after a restart.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn drops_database_at_runtime() {
    readyset_tracing::init_test_logging();

    let (url_db, other_db) = create_databases().await;
    run_upstream(&other_db, "UPDATE t SET b = 2").await;

    let (rs_opts, mut handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&url_db)
        .fallback(true)
        .replication_catalogs(vec![other_db.clone()])
        .migration_mode(MigrationMode::OutOfBand)
        .migration_style(MigrationStyle::Explicit)
        // Only sqlparser parses `DROP DATABASES`.
        .parsing_preset(ParsingPreset::for_prod())
        .build::<PostgreSQLAdapter>()
        .await;
    let url_rs = connect(&rs_opts, &url_db).await;
    let other_rs = connect(&rs_opts, &other_db).await;

    let create = "CREATE CACHE FROM SELECT b FROM t WHERE a = $1";
    eventually!(url_rs.simple_query(create).await.is_ok());
    eventually!(other_rs.simple_query(create).await.is_ok());
    wait_for_cache_read(&url_rs, QUERY, "1").await;
    wait_for_cache_read(&other_rs, QUERY, "2").await;

    // The URL's database cannot be dropped, and the last database is not replicated.
    for database in [url_db.clone(), format!("{url_db}_missing")] {
        let drop = format!("ALTER READYSET DROP DATABASES {database}");
        assert!(url_rs.simple_query(&drop).await.is_err(), "{drop}");
    }
    let both = vec![None, Some(other_db.clone())];
    assert_eq!(channel_catalogs(&mut handle).await, both);
    assert!(!no_replication_offsets(&mut handle, &other_db).await);
    assert!(!no_table_statuses(&mut handle, &other_db).await);

    let drop_other = format!("ALTER READYSET DROP DATABASES {other_db}");
    url_rs.simple_query(&drop_other).await.unwrap();
    assert_eq!(channel_catalogs(&mut handle).await, vec![None]);
    let databases = [url_db.as_str(), other_db.as_str()];
    assert_eq!(databases_with_slots(&databases).await, [url_db.as_str()]);
    assert!(no_replication_offsets(&mut handle, &other_db).await);
    eventually!(no_table_statuses(&mut handle, &other_db).await);

    // The open session on the dropped database reads from the upstream, and new sessions on it
    // are rejected.
    run_upstream(&other_db, "UPDATE t SET b = 20").await;
    wait_for_read(&other_rs, QUERY, "20", |destination| {
        matches!(destination, QueryDestination::Upstream)
    })
    .await;
    assert!(session_rejected(&rs_opts, &other_db).await);

    // The cache on the URL's database still replicates.
    run_upstream(&url_db, "UPDATE t SET b = 10").await;
    wait_for_cache_read(&url_rs, QUERY, "10").await;

    drop((url_rs, other_rs));
    let (rs_opts, mut handle, shutdown_tx) = shutdown_tx.restart(handle).await;
    assert_eq!(channel_catalogs(&mut handle).await, vec![None]);
    assert!(no_replication_offsets(&mut handle, &other_db).await);
    assert!(session_rejected(&rs_opts, &other_db).await);
    let url_rs = connect(&rs_opts, &url_db).await;
    wait_for_cache_read(&url_rs, QUERY, "10").await;

    // The dropped database can be added again.
    let add = format!("ALTER READYSET ADD DATABASES {other_db}");
    url_rs.simple_query(&add).await.unwrap();
    let other_rs = connect(&rs_opts, &other_db).await;
    eventually!(attempts: 60, sleep: Duration::from_millis(500), {
        other_rs.simple_query(create).await.is_ok()
    });
    wait_for_cache_read(&other_rs, QUERY, "20").await;

    shutdown_tx.shutdown().await;
}

/// `ALTER READYSET DROP DATABASES` drops a database that no longer exists on the upstream.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres)]
async fn drops_database_missing_upstream() {
    readyset_tracing::init_test_logging();

    let (url_db, other_db) = create_databases().await;

    let (rs_opts, mut handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(&url_db)
        .fallback(true)
        .replication_catalogs(vec![other_db.clone()])
        // Only sqlparser parses `FOR CHANNEL` and `DROP DATABASES`.
        .parsing_preset(ParsingPreset::for_prod())
        .build::<PostgreSQLAdapter>()
        .await;
    let rs = connect(&rs_opts, &url_db).await;
    eventually!(run_test: { status_value(&rs, "Status").await }, then_assert: |status| {
        assert_eq!(status.as_deref(), Some("Online"));
    });

    // The upstream drops a database only when its replication slot is inactive.
    let stop = format!("ALTER READYSET STOP REPLICATION FOR CHANNEL '{other_db}'");
    rs.simple_query(&stop).await.unwrap();
    wait_for_slot(&other_db, false).await;
    run_upstream(&url_db, &format!("DROP DATABASE {other_db} WITH (FORCE)")).await;

    let drop_other = format!("ALTER READYSET DROP DATABASES {other_db}");
    rs.simple_query(&drop_other).await.unwrap();
    assert_eq!(channel_catalogs(&mut handle).await, vec![None]);
    assert!(session_rejected(&rs_opts, &other_db).await);
    wait_for_cache_read(&rs, QUERY, "1").await;

    shutdown_tx.shutdown().await;
}
