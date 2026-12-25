//! Runs the `readyset` binary, and restarts it, to check that its caches follow the upstream's
//! version.

use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::process::{Child, Command};

use readyset_data::DfValue;
use readyset_util::eventually;
use test_utils::{tags, upstream};
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use crate::http::{adapter_args, upstream_db_url};

/// Kills the process when dropped.
struct Readyset {
    child: Child,
    address: SocketAddr,
}

impl Drop for Readyset {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start_readyset(dir: &Path) -> Readyset {
    // A fixed port can already be taken, for instance as the local port of a client connection.
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_readyset"))
        .args(adapter_args("upstream_version", dir))
        .args([
            "--address",
            &address.to_string(),
            "--metrics-address",
            "127.0.0.1:6037",
        ])
        .args(["--admin-address", "disabled", "--cache-mode", "deep"])
        .spawn()
        .unwrap();
    Readyset { child, address }
}

async fn connect(url: &str) -> Option<Client> {
    let (client, conn) = tokio_postgres::connect(url, NoTls).await.ok()?;
    tokio::spawn(conn);
    Some(client)
}

async fn connect_readyset(readyset: &Readyset) -> Client {
    let mut rs = None;
    eventually!(attempts: 120, {
        rs = connect(&format!("postgresql://postgres@{}/noria", readyset.address)).await;
        rs.is_some()
    });
    rs.unwrap()
}

/// Reads `query` for id 1, and returns the type and value of its column.
async fn read(client: &Client, query: &str) -> Result<(Type, Option<DfValue>), String> {
    let row = client
        .query_one(query, &[&1])
        .await
        .map_err(|e| e.to_string())?;
    let value = row.try_get(0).map_err(|e| e.to_string())?;
    Ok((row.columns()[0].type_().clone(), value))
}

async fn destination(rs: &Client) -> String {
    let messages = rs.simple_query("EXPLAIN LAST STATEMENT").await.unwrap();
    let Some(SimpleQueryMessage::Row(row)) = messages.first() else {
        panic!("EXPLAIN LAST STATEMENT returned no row");
    };
    row.get("Query_destination").unwrap().to_owned()
}

async fn assert_served_like_upstream(rs: &Client, upstream: &Client, query: &str) {
    let want = read(upstream, query).await;
    eventually!(attempts: 120, run_test: {
        (read(rs, query).await, destination(rs).await)
    }, then_assert: |(got, destination)| {
        assert!(destination.starts_with("readyset("), "{destination}");
        assert_eq!(got, want);
    });
}

// Only PostgreSQL 13 gives a different result than PostgreSQL 15, the version a dialect without
// one assumes.
#[tokio::test(flavor = "multi_thread")]
#[tags(serial)]
#[upstream(postgres, 13)]
async fn caches_use_the_upstream_version_before_and_after_a_restart() {
    let upstream = connect(&upstream_db_url()).await.unwrap();
    upstream
        .batch_execute(
            "DROP TABLE IF EXISTS upstream_version; \
             CREATE TABLE upstream_version (id INT PRIMARY KEY, d DATE); \
             INSERT INTO upstream_version VALUES (1, '2024-05-06')",
        )
        .await
        .unwrap();
    let query = "SELECT EXTRACT(YEAR FROM d) FROM upstream_version WHERE id = $1";

    let dir = temp_dir::TempDir::new().unwrap();
    let readyset = start_readyset(dir.path());
    let rs = connect_readyset(&readyset).await;
    eventually!(attempts: 120, {
        rs.simple_query(&format!("CREATE CACHE FROM {query}")).await.is_ok()
    });
    assert_served_like_upstream(&rs, &upstream, query).await;

    drop(rs);
    drop(readyset);
    let readyset = start_readyset(dir.path());
    let rs = connect_readyset(&readyset).await;
    assert_served_like_upstream(&rs, &upstream, query).await;
}
