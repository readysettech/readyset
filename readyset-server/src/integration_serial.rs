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
