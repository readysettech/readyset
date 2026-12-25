//! Tests that drive [`MySqlUpstream`] directly as a library against a live upstream.

use mysql_async::prelude::Queryable;
use readyset_adapter::upstream_database::CommittedWrite;
use readyset_adapter::{UpstreamConfig, UpstreamDatabase};
use readyset_client_test_helpers::mysql_helpers;
use readyset_data::upstream_system_props::{
    init_system_props, system_props, UpstreamSystemProperties,
};
use readyset_mysql::{MySqlUpstream, QueryResult, ReadResultStream};
use readyset_sql::ast::CommitStatement;
use replication_offset::WritePosition;
use test_utils::{tags, upstream};

fn upstream_url_config() -> UpstreamConfig {
    let opts = mysql_async::Opts::from(mysql_helpers::upstream_config());
    let url = format!(
        "mysql://{}:{}@{}:{}",
        opts.user().unwrap(),
        opts.pass().unwrap(),
        opts.ip_or_hostname(),
        opts.tcp_port(),
    );
    UpstreamConfig::from_url(url).expect("valid upstream URL")
}

async fn connect() -> MySqlUpstream {
    readyset_tracing::init_test_logging();
    MySqlUpstream::connect(upstream_url_config(), None, None, None, false)
        .await
        .unwrap()
}

/// A collation the upstream supports applies verbatim.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn supported_collation_applies_verbatim() {
    let mut upstream = connect().await;
    let applied = upstream
        .set_connection_charset("utf8mb4", "utf8mb4_bin")
        .await
        .unwrap();
    assert_eq!(applied, None);
}

/// A collation the upstream rejects falls back to the upstream's default collation for the
/// requested charset, and the applied collation is reported back.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn unknown_collation_falls_back_to_charset_default() {
    let mut upstream = connect().await;
    let applied = upstream
        .set_connection_charset("utf8mb4", "utf8mb4_nonexistent_ci")
        .await
        .unwrap()
        .expect("fallback should report the applied collation");
    assert_eq!(applied.character_set_name, "utf8mb4");

    let mut conn = mysql_async::Conn::new(mysql_helpers::upstream_config())
        .await
        .unwrap();
    let expected: String = conn
        .query_first(
            "SELECT COLLATION_NAME FROM information_schema.COLLATIONS \
             WHERE CHARACTER_SET_NAME = 'utf8mb4' AND IS_DEFAULT = 'Yes'",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(applied.collation_name, expected);
}

/// The modern utf8mb3 names apply either verbatim or through the legacy "utf8" alias,
/// depending on the upstream version. Either way the session keeps a UTF-8 charset instead
/// of dropping to the server default.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn utf8mb3_keeps_utf8_charset() {
    let mut upstream = connect().await;
    let applied = upstream
        .set_connection_charset("utf8mb3", "utf8mb3_general_ci")
        .await
        .unwrap();
    if let Some(applied) = applied {
        assert!(["utf8", "utf8mb3"].contains(&applied.character_set_name.as_str()));
    }
}

/// A utf8mb3 collation the upstream lacks falls back to the upstream's default collation for
/// the utf8mb3 charset. An upstream that has the collation applies it.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn utf8mb3_unknown_collation_falls_back_to_charset_default() {
    let mut conn = mysql_async::Conn::new(mysql_helpers::upstream_config())
        .await
        .unwrap();
    let supported: Option<String> = conn
        .query_first(
            "SELECT COLLATION_NAME FROM information_schema.COLLATIONS \
             WHERE COLLATION_NAME IN ('utf8mb3_tolower_ci', 'utf8_tolower_ci')",
        )
        .await
        .unwrap();
    let charset_default: String = conn
        .query_first(
            "SELECT COLLATION_NAME FROM information_schema.COLLATIONS \
             WHERE CHARACTER_SET_NAME IN ('utf8', 'utf8mb3') AND IS_DEFAULT = 'Yes'",
        )
        .await
        .unwrap()
        .unwrap();

    let mut upstream = connect().await;
    let applied = upstream
        .set_connection_charset("utf8mb3", "utf8mb3_tolower_ci")
        .await
        .unwrap();
    match (supported, applied) {
        (Some(_), None) => {}
        (Some(name), Some(applied)) => assert_eq!(applied.collation_name, name),
        (None, Some(applied)) => assert_eq!(applied.collation_name, charset_default),
        (None, None) => panic!("upstream lacks the collation but reported applying it verbatim"),
    }
}

/// A charset the upstream rejects falls back to the upstream's server default charset and
/// collation.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn unknown_charset_falls_back_to_server_default() {
    let mut upstream = connect().await;
    let applied = upstream
        .set_connection_charset("utf9", "utf9_general_ci")
        .await
        .unwrap()
        .expect("fallback should report the applied collation");

    let mut conn = mysql_async::Conn::new(mysql_helpers::upstream_config())
        .await
        .unwrap();
    let expected: String = conn
        .query_first("SELECT @@collation_server")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(applied.collation_name, expected);
}

/// With connection settings loaded at startup, an upstream connect runs no SELECT to read them.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql)]
async fn connect_reuses_startup_connection_settings() {
    let mut upstream = connect().await;
    init_system_props(&UpstreamSystemProperties {
        max_allowed_packet: upstream.max_allowed_packet().await.unwrap(),
        wait_timeout: upstream.wait_timeout().await.unwrap(),
        interactive_timeout: upstream.interactive_timeout().await.unwrap(),
        ..Default::default()
    });
    assert!(system_props().max_allowed_packet.is_some());

    let mut upstream = connect().await;
    let QueryResult::ReadResult {
        stream: ReadResultStream::Text(mut rows),
        ..
    } = upstream
        .query("SHOW SESSION STATUS LIKE 'Com_select'")
        .await
        .unwrap()
    else {
        panic!("expected a text result set");
    };
    let com_select: Vec<(String, String)> = rows.collect().await.unwrap();
    assert_eq!(com_select, [("Com_select".to_string(), "0".to_string())]);
}

/// Where `query`, run on `upstream`, puts the write it commits.
async fn committed_write(upstream: &mut MySqlUpstream, query: &str) -> CommittedWrite {
    let result = upstream.query(query).await.unwrap();
    MySqlUpstream::committed_write(Some(&result))
}

/// A commit reports its transaction's GTID once the session tracks its writes, also after the
/// session is reset and tracks them again, and a statement that commits nothing reports none.
/// A session that starts to track inside a transaction does so once the transaction has ended.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial, slow)]
#[upstream(mysql, modern, gtid)]
async fn committed_write_reports_the_transaction_gtid() {
    let mut upstream = connect().await;
    for setup in [
        "DROP SCHEMA IF EXISTS committed_write_gtid",
        "CREATE SCHEMA committed_write_gtid",
        "CREATE TABLE committed_write_gtid.t (id INT PRIMARY KEY)",
    ] {
        upstream.query(setup).await.unwrap();
    }

    let insert = "INSERT INTO committed_write_gtid.t VALUES (1)";
    assert_eq!(
        committed_write(&mut upstream, insert).await,
        CommittedWrite::NotTracked
    );
    upstream.track_committed_writes().await;
    let insert = "INSERT INTO committed_write_gtid.t VALUES (3)";
    let CommittedWrite::At(WritePosition::Gtids(first)) =
        committed_write(&mut upstream, insert).await
    else {
        panic!("the insert reports its GTID");
    };
    assert_eq!(
        committed_write(&mut upstream, "DO 1").await,
        CommittedWrite::NotTracked
    );

    upstream.reset().await.unwrap();
    upstream.track_committed_writes().await;
    upstream.query("BEGIN").await.unwrap();
    let insert = "INSERT INTO committed_write_gtid.t VALUES (2)";
    assert_eq!(
        committed_write(&mut upstream, insert).await,
        CommittedWrite::NotTracked
    );
    let commit = upstream
        .commit(&CommitStatement { chain: false })
        .await
        .unwrap();
    let CommittedWrite::At(WritePosition::Gtids(second)) =
        MySqlUpstream::committed_write(Some(&commit))
    else {
        panic!("the commit after a reset reports its GTID");
    };
    assert!(!first.is_empty());
    assert_ne!(first, second);

    upstream.reset().await.unwrap();
    upstream.query("BEGIN").await.unwrap();
    upstream.track_committed_writes().await;
    let insert = "INSERT INTO committed_write_gtid.t VALUES (4)";
    upstream.query(insert).await.unwrap();
    let commit = upstream
        .commit(&CommitStatement { chain: false })
        .await
        .unwrap();
    assert_eq!(
        MySqlUpstream::committed_write(Some(&commit)),
        CommittedWrite::NotTracked
    );
    upstream.track_committed_writes().await;
    let insert = "INSERT INTO committed_write_gtid.t VALUES (5)";
    let tracked = committed_write(&mut upstream, insert).await;
    assert!(matches!(tracked, CommittedWrite::At(_)), "{tracked:?}");

    upstream
        .query("DROP SCHEMA committed_write_gtid")
        .await
        .unwrap();
}
