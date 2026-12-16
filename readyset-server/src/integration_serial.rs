//! Integration tests for ReadySet that create an in-process instance of the controller and
//! readyset-server component. Tests in this file should all use rusty_fork_test! to ensure that
//! they are run in isolation, to allow them to modify process-level global objects, such as the
//! metrics recorder.

use std::collections::HashMap;
use std::slice;
use std::time::Duration;

use common::Index;
use dataflow::node::special::Base;
use dataflow::ops::union::{self, Union};
use dataflow::utils::make_columns;
use readyset_client::consensus::StandaloneAuthority;
use readyset_client::recipe::changelist::ChangeList;
use readyset_data::{DfValue, Dialect};
use readyset_sql::Dialect as SqlDialect;
use readyset_util::eventually;
use rusty_fork::rusty_fork_test;

use crate::integration_utils::*;
use crate::{get_col, sleep, Builder};

fn builder_for_tests() -> Builder {
    let mut builder = Builder::for_tests();
    builder.set_dialect(SqlDialect::MySQL);
    builder
}

rusty_fork_test! {
    #[test]
    fn it_works_basic() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(it_works_basic_impl());
    }

    #[test]
    fn it_works_basic_standalone(){
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(it_works_basic_standalone_impl());
    }

    #[test]
    fn eviction_worker_reports_full_state_separately() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(eviction_worker_reports_full_state_separately_impl());
    }
}

async fn it_works_basic_impl() {
    register_metric_recorder();
    let (mut g, shutdown_tx) = {
        let mut builder = builder_for_tests();
        builder.set_persistence(get_persistence_params("it_works_basic"));
        builder.set_topk(true);
        builder.enable_packet_filters();
        builder.set_verbose_domain_metrics(true);
        builder.start_local()
    }
    .await
    .unwrap();

    let (a, b) = g
        .migrate(|mig| {
            let a = mig.add_base(
                "a",
                make_columns(&["a", "b"]),
                Base::new().with_primary_key([0]),
            );
            let b = mig.add_base(
                "b",
                make_columns(&["a", "b"]),
                Base::new().with_primary_key([0]),
            );

            let mut emits = HashMap::new();
            emits.insert(a, vec![0, 1]);
            emits.insert(b, vec![0, 1]);
            let u = Union::new(emits, union::DuplicateMode::UnionAll).unwrap();
            let c = mig.add_ingredient("c", make_columns(&["a", "b"]), u);
            mig.maintain_anonymous(c, &Index::hash_map(vec![0]));
            (a, b)
        })
        .await;

    let mut cq = g.view("c").await.unwrap().into_reader_handle().unwrap();
    let mut muta = g.table_by_index(a).await.unwrap();
    let mut mutb = g.table_by_index(b).await.unwrap();
    let id: DfValue = 1.into();

    assert_eq!(*muta.table_name(), "a".into());
    assert_eq!(muta.columns(), &["a", "b"]);

    // send a value on a
    muta.insert(vec![id.clone(), DfValue::from(2i32)])
        .await
        .unwrap();

    // send a value on a that won't be used.
    // We expect the egress node to drop it.
    muta.insert(vec![DfValue::from(2i32), DfValue::from(2i32)])
        .await
        .unwrap();

    // Force the table to flush so we get a non zero table size metric
    muta.set_snapshot_mode(false).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // send a query to c
    assert_eq!(
        cq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), 2.into()]]
    );

    // update value again
    mutb.insert(vec![id.clone(), DfValue::from(4i32)])
        .await
        .unwrap();

    // give it some time to propagate
    sleep().await;

    // check that value was updated again
    let res = cq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert!(res.iter().any(|r| *r == vec![id.clone(), 2.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 4.into()]));

    // check that looking up columns by name works
    assert!(res.iter().all(|r| get_col!(cq, r, "a", i32) == 1));
    assert!(res.iter().any(|r| get_col!(cq, r, "b", i32) == 2));
    assert!(res.iter().any(|r| get_col!(cq, r, "b", i32) == 4));
    // same with index
    assert!(res.iter().all(|r| get_col!(cq, r, "a", DfValue) == id));
    assert!(res
        .iter()
        .any(|r| get_col!(cq, r, "b", DfValue) == 2.into()));
    assert!(res
        .iter()
        .any(|r| get_col!(cq, r, "b", DfValue) == 4.into()));

    // Delete first record
    muta.delete(vec![id.clone()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // send a query to c
    assert_eq!(
        cq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), 4.into()]]
    );

    // Update second record
    // TODO(malte): disabled until we have update support on bases; the current way of doing this
    // is incompatible with bases' enforcement of the primary key uniqueness constraint.
    //mutb.update(vec![id.clone(), 6.into()]).await.unwrap();

    // give it some time to propagate
    //sleep().await;

    // send a query to c
    //assert_eq!(cq.lookup(slice::from_ref(&id)).await, Ok(vec![vec![1.into(), 6.into()]]));

    shutdown_tx.shutdown().await;
}

async fn it_works_basic_standalone_impl() {
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path().to_str().unwrap();

    let start_standalone = || {
        let mut builder = builder_for_tests();
        builder.set_persistence(get_persistence_params_in_tmp_dir(
            "it_works_basic_standalone",
            dir_path,
        ));
        builder.enable_packet_filters();
        builder.start_local_custom(std::sync::Arc::new(
            readyset_client::consensus::Authority::from(
                StandaloneAuthority::new(dir_path, "it_works_basic_standalone").unwrap(),
            ),
        ))
    };

    let (mut g, shutdown_tx) = start_standalone().await.unwrap();

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE a (a int PRIMARY KEY, b int)"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE b (a int PRIMARY KEY, b int)"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE VIEW c AS SELECT a,b FROM a WHERE a = ? UNION ALL (SELECT a,b FROM b WHERE a = ? ORDER BY b);",
                    "CREATE CACHE q FROM SELECT a,b FROM c WHERE a = ?;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut cq = g.view("q").await.unwrap().into_reader_handle().unwrap();
    let mut muta = g.table("a").await.unwrap();
    let mut mutb = g.table("b").await.unwrap();
    let id: DfValue = 1.into();

    assert_eq!(*muta.table_name(), "a".into());
    assert_eq!(muta.columns(), &["a", "b"]);

    // send a value on a
    muta.insert(vec![id.clone(), DfValue::from(2i32)])
        .await
        .unwrap();

    // Force the table to flush so we get a non zero table size metric
    muta.set_snapshot_mode(false).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // send a query to c
    assert_eq!(
        cq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), 2.into()]]
    );

    // update value again
    mutb.insert(vec![id.clone(), DfValue::from(4i32)])
        .await
        .unwrap();

    // Stop the server and start a new one
    shutdown_tx.shutdown().await;
    drop(g);

    let (mut g, shutdown_tx) = start_standalone().await.unwrap();

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE VIEW c AS SELECT a,b FROM a WHERE a = ? UNION ALL (SELECT a,b FROM b WHERE a = ? ORDER BY b);",
                    "CREATE CACHE q FROM SELECT a,b FROM c WHERE a = ?;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    // Check that everything was restored properly
    let mut cq = g.view("q").await.unwrap().into_reader_handle().unwrap();

    let res = cq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(
        res,
        vec![vec![id.clone(), 2.into()], vec![id.clone(), 4.into()]]
    );

    shutdown_tx.shutdown().await;
}

async fn eviction_worker_reports_full_state_separately_impl() {
    register_metric_recorder();
    let (mut g, shutdown_tx) = {
        let mut builder = builder_for_tests();
        builder.set_persistence(get_persistence_params("full_state_sizes"));
        builder.disable_partial();
        builder.set_memory_limit(usize::MAX, Duration::from_millis(10));
        builder.start_local()
    }
    .await
    .unwrap();

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (x int, y int);",
                    "CREATE CACHE q FROM SELECT x FROM t1 WHERE y = ?;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }
    let mut t = g.table("t1").await.unwrap();
    t.insert(vec![1.into(), 2.into()]).await.unwrap();

    let metrics = readyset_metrics::metrics_handle().expect("recorder installed");
    eventually!({
        let [partial, full] = metrics.gauges(
            [
                metric::EVICTION_WORKER_PARTIAL_STATE_BYTES,
                metric::EVICTION_WORKER_FULL_STATE_BYTES,
            ],
            [],
        );
        partial.get() == 0.0 && full.get() > 0.0
    });

    shutdown_tx.shutdown().await;
}

#[cfg(feature = "failure_injection")]
mod domain_recovery {
    use readyset_client::{ReadySetHandle, Table};
    use readyset_errors::ReadySetResult;
    use readyset_util::failpoints;
    use readyset_util::shutdown::ShutdownSender;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::Handle;

    rusty_fork_test! {
        #[test]
        fn ddl_waits_for_domain_recovery() {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(ddl_waits_for_domain_recovery_impl());
        }

        #[test]
        fn ddl_between_recovery_attempts() {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(ddl_between_recovery_attempts_impl());
        }
    }

    /// Starts a server with caches `q` and `r` over table `t`, which holds one row.
    async fn start_with_two_caches(prefix: &str) -> (Handle, ShutdownSender, Table) {
        let (mut g, shutdown_tx) = start_simple_unsharded(prefix).await;
        let sql = vec![
            "CREATE TABLE t (a int, b int);",
            "CREATE CACHE q FROM SELECT t.b FROM t WHERE t.a = ?;",
            "CREATE CACHE r FROM SELECT t.a FROM t WHERE t.b = ?;",
        ];
        g.extend_recipe(ChangeList::from_strings(sql, Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .unwrap();
        let mut t = g.table("t").await.unwrap();
        t.insert(vec![1.into(), 10.into()]).await.unwrap();
        sleep().await;
        (g, shutdown_tx, t)
    }

    /// Fails domain 0, which holds the base of `t`, and runs DDL that drops `q` and creates `s`
    /// while its recovery holds the dataflow state lock. Returns the task running the DDL.
    async fn run_ddl_during_recovery(g: &Handle, t: &mut Table) -> JoinHandle<ReadySetResult<()>> {
        let (held_tx, held_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let hold = std::sync::Mutex::new(Some((held_tx, release_rx)));
        fail::cfg_callback(failpoints::DOMAIN_RECOVERY_PLAN, move || {
            let Some((held_tx, release_rx)) = hold.lock().unwrap().take() else {
                return;
            };
            fail::cfg(failpoints::HANDLE_PACKET, "off").unwrap();
            held_tx.send(()).unwrap();
            // block_in_place moves this runtime worker's other tasks to another thread while it
            // waits.
            let _ = tokio::task::block_in_place(|| release_rx.recv());
        })
        .unwrap();

        fail::cfg(failpoints::HANDLE_PACKET, "return(0)").unwrap();
        let _ =
            tokio::time::timeout(Duration::from_secs(2), t.insert(vec![2.into(), 20.into()])).await;
        tokio::time::timeout(Duration::from_secs(10), held_rx)
            .await
            .expect("recovery did not start")
            .unwrap();

        let mut c = ReadySetHandle::clone(g);
        let ddl = vec![
            "DROP CACHE q;",
            "CREATE CACHE s FROM SELECT t.a, t.b FROM t WHERE t.a = ?;",
        ];
        let changes = ChangeList::from_strings(ddl, Dialect::DEFAULT_MYSQL).unwrap();
        let ddl = tokio::spawn(async move { c.extend_recipe(changes).await });
        // Give the DDL time to queue on the lock before recovery continues.
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(release_tx);
        ddl
    }

    /// Writes (3, 30) to `t` once the table takes writes again, and waits for `r` and `s` to
    /// return it.
    async fn assert_caches_serve_new_writes(g: &mut Handle) {
        eventually!(attempts: 60, sleep: Duration::from_millis(500), {
            let Ok(Ok(mut t)) = tokio::time::timeout(Duration::from_secs(2), g.table("t")).await
            else {
                return false;
            };
            let insert = t.insert(vec![3.into(), 30.into()]);
            matches!(tokio::time::timeout(Duration::from_secs(2), insert).await, Ok(Ok(())))
        });
        assert_lookup(g, "r", 30, vec![vec![3.into()]]).await;
        assert_lookup(g, "s", 3, vec![vec![3.into(), 30.into()]]).await;
    }

    /// Waits for `cache` to return `expected` for `key`.
    async fn assert_lookup(g: &mut Handle, cache: &str, key: i32, expected: Vec<Vec<DfValue>>) {
        eventually!(attempts: 40, sleep: Duration::from_millis(500), {
            let Ok(Ok(view)) = tokio::time::timeout(Duration::from_secs(2), g.view(cache)).await
            else {
                return false;
            };
            let Some(mut reader) = view.into_reader_handle() else { return false };
            let key = [DfValue::from(key)];
            let lookup = reader.lookup(&key, Dialect::DEFAULT_MYSQL);
            let Ok(Ok(rows)) = tokio::time::timeout(Duration::from_secs(2), lookup).await else {
                return false;
            };
            rows.into_vec() == expected
        });
    }

    async fn ddl_waits_for_domain_recovery_impl() {
        let (mut g, shutdown_tx, mut t) =
            start_with_two_caches("ddl_waits_for_domain_recovery").await;
        run_ddl_during_recovery(&g, &mut t)
            .await
            .await
            .unwrap()
            .unwrap();
        assert_caches_serve_new_writes(&mut g).await;
        shutdown_tx.shutdown().await;
    }

    async fn ddl_between_recovery_attempts_impl() {
        let (mut g, shutdown_tx, mut t) =
            start_with_two_caches("ddl_between_recovery_attempts").await;
        // Fail the first attempt, so that the DDL runs before the second one.
        fail::cfg(failpoints::RECOVERY_PLAN_APPLY, "1*return").unwrap();
        run_ddl_during_recovery(&g, &mut t)
            .await
            .await
            .unwrap()
            .unwrap();
        assert_caches_serve_new_writes(&mut g).await;
        shutdown_tx.shutdown().await;
    }
}

#[cfg(feature = "failure_injection")]
mod busy_domain {
    use std::assert_matches;
    use std::sync::mpsc;

    use readyset_client::debug::info::KeyCount;
    use readyset_client::{ReadySetHandle, Table};
    use readyset_errors::ReadySetError;
    use readyset_util::failpoints;
    use readyset_util::shutdown::ShutdownSender;
    use replication_offset::ReplicationOffset;
    use tokio::time::timeout;

    use super::*;
    use crate::Handle;

    const TIMEOUT: Duration = Duration::from_secs(10);

    rusty_fork_test! {
        #[test]
        fn published_state_is_readable_from_a_busy_domain() {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(published_state_is_readable_from_a_busy_domain_impl());
        }

        #[test]
        fn replication_offsets_includes_a_running_write() {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(replication_offsets_includes_a_running_write_impl());
        }

        #[test]
        fn status_fails_if_a_domain_exited() {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(status_fails_if_a_domain_exited_impl());
        }
    }

    /// Start a server with table `t` in domain 0 and table `u` in domain 1. Both tables have offset
    /// 1, and `u` has one row. Then block domain 1 on a write with offset 2 until the returned
    /// sender is dropped.
    async fn start_with_busy_domain(
        prefix: &str,
    ) -> (Handle, ShutdownSender, Table, mpsc::Sender<()>) {
        let (mut g, shutdown_tx) = start_simple_unsharded(prefix).await;
        let sql = vec!["CREATE TABLE t (a int);", "CREATE TABLE u (a int);"];
        g.extend_recipe(ChangeList::from_strings(sql, Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .unwrap();
        let mut t = g.table("t").await.unwrap();
        let mut u = g.table("u").await.unwrap();
        g.set_schema_replication_offset(None, Some(&offset(1)))
            .await
            .unwrap();
        t.set_replication_offset(offset(1)).await.unwrap();
        u.set_replication_offset(offset(1)).await.unwrap();
        u.insert(vec![1.into()]).await.unwrap();

        let (blocked_tx, blocked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let channels = std::sync::Mutex::new(Some((blocked_tx, release_rx)));
        fail::cfg_callback(failpoints::HANDLE_PACKET, move || {
            if std::thread::current().name() != Some("Domain 1") {
                return;
            }
            let Some((blocked_tx, release_rx)) = channels.lock().unwrap().take() else {
                return;
            };
            blocked_tx.send(()).unwrap();
            let _ = release_rx.recv();
        })
        .unwrap();
        tokio::spawn(async move { u.set_replication_offset(offset(2)).await });
        timeout(TIMEOUT, blocked_rx)
            .await
            .expect("the write did not reach the domain")
            .unwrap();
        (g, shutdown_tx, t, release_tx)
    }

    fn offset(position: u64) -> ReplicationOffset {
        format!("binlog.00001:{position}").parse().unwrap()
    }

    async fn published_state_is_readable_from_a_busy_domain_impl() {
        let (mut g, shutdown_tx, _t, release_tx) = start_with_busy_domain("busy_domain").await;

        let status = timeout(TIMEOUT, g.status())
            .await
            .expect("status waited for the busy domain")
            .unwrap();
        assert_eq!(status.min_replication_offset, Some(offset(1)));
        assert_eq!(status.max_replication_offset, Some(offset(1)));

        let tables = g.tables().await.unwrap();
        let node_sizes = timeout(TIMEOUT, g.node_sizes())
            .await
            .expect("node sizes waited for the busy domain")
            .unwrap();
        let row_count = |table: &str| node_sizes[&tables[&table.into()]].key_count;
        assert_eq!(row_count("t"), KeyCount::EstimatedRowCount(0));
        assert_eq!(row_count("u"), KeyCount::EstimatedRowCount(1));

        drop(release_tx);
        shutdown_tx.shutdown().await;
    }

    /// If the offset of the write were missing, the replicator would send the write again.
    async fn replication_offsets_includes_a_running_write_impl() {
        let (g, shutdown_tx, _t, release_tx) = start_with_busy_domain("running_write").await;

        let mut controller = ReadySetHandle::clone(&g);
        let offsets = tokio::spawn(async move { controller.replication_offsets(None).await });
        sleep().await;
        drop(release_tx);
        let offsets = offsets.await.unwrap().unwrap();
        assert_eq!(offsets.tables[&"u".into()], Some(offset(2)));

        shutdown_tx.shutdown().await;
    }

    /// The worker is waiting for domain 1, so it can't rebuild domain 0.
    async fn status_fails_if_a_domain_exited_impl() {
        let (mut g, shutdown_tx, mut t, release_tx) = start_with_busy_domain("exited_domain").await;
        let mut controller = ReadySetHandle::clone(&g);
        tokio::spawn(async move { controller.min_persisted_replication_offset(None).await });
        sleep().await;

        fail::cfg(failpoints::HANDLE_PACKET, "return(0)").unwrap();
        t.insert(vec![1.into()]).await.unwrap_err();
        let error = timeout(TIMEOUT, g.status())
            .await
            .expect("status waited for the busy domain")
            .unwrap_err();
        assert_matches!(
            error,
            ReadySetError::RpcFailed { source, .. }
                if *source == ReadySetError::DomainNotFound { domain_index: 0 }
        );

        drop(release_tx);
        shutdown_tx.shutdown().await;
    }
}
