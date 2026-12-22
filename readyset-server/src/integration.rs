//! Integration tests for ReadySet that create an in-process instance
//! of the controller and readyset-server component. These tests may be
//! run in parallel. For tests that modify process-level global objects
//! consider using integration_serial and having the tests run serially
//! to prevent flaky behavior.
#![allow(clippy::many_single_char_names)]

use std::collections::{BTreeMap, HashMap};
use std::convert::TryFrom;
use std::slice;
use std::sync::Arc;
use std::time::Duration;
use std::{iter, thread};

use chrono::NaiveDate;
use futures::{join, StreamExt};
use itertools::Itertools;
use rusty_fork::rusty_fork_test;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use vec1::vec1;

use common::Index;
use dataflow::node::special::Base;
use dataflow::ops::grouped::aggregate::Aggregation;
use dataflow::ops::identity::Identity;
use dataflow::ops::join::{Join, JoinType};
use dataflow::ops::project::Project;
use dataflow::ops::union::{self, Union};
use dataflow::ops::Side;
use dataflow::utils::{dataflow_column, make_columns};
use dataflow::{
    BinaryOperator, DurabilityMode, Expr as DfExpr, PersistenceParameters, ReaderProcessing,
};
use petgraph::graph::NodeIndex;
use readyset_client::consensus::{Authority, LocalAuthority, LocalAuthorityStore};
use readyset_client::internal::DomainIndex;
use readyset_client::recipe::changelist::{Change, ChangeList, CreateCache};
use readyset_client::{
    KeyComparison, Modification, SchemaType, SingleKeyEviction, ViewCreateRequest, ViewPlaceholder,
    ViewQuery,
};
use readyset_data::{Bound, Collation, DfType, DfValue, Dialect, IntoBoundedRange, TinyText};
use readyset_decimal::Decimal;
use readyset_errors::ReadySetError::{self, RpcFailed, SelectQueryCreationFailed};
use readyset_sql::ast;
use readyset_sql::ast::{NonReplicatedRelation, NullOrder, OrderType, Relation, SqlQuery};
use readyset_sql::Dialect as SqlDialect;
use readyset_sql_parsing::{
    parse_create_table, parse_create_view, parse_query, parse_select, ParsingPreset,
};
use readyset_util::eventually;
use readyset_util::shutdown::ShutdownSender;
use test_utils::skip_with_flaky_finder;

use crate::controller::sql::SqlIncorporator;
use crate::integration_utils::*;
use crate::{get_col, get_settle_time, sleep, Builder};

fn builder_for_tests() -> Builder {
    let mut builder = Builder::for_tests();
    builder.set_dialect(SqlDialect::MySQL);
    builder
}

#[tokio::test(flavor = "multi_thread")]
async fn it_completes() {
    readyset_tracing::init_test_logging();

    let mut builder = builder_for_tests();
    builder.set_persistence(get_persistence_params("it_completes"));
    let (mut g, shutdown_tx) = builder.start_local().await.unwrap();

    // do some stuff (== it_works_basic)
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

    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();
    eventually!(
        run_test: {
            cq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |results| {
            assert_eq!(results, vec![vec![1.into(), 2.into()]])
        }
    );
    mutb.insert(vec![id.clone(), 4.into()]).await.unwrap();
    eventually!(
        run_test: {
            cq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |res| {
            assert!(res.iter().any(|r| *r == vec![id.clone(), 2.into()]));
            assert!(res.iter().any(|r| *r == vec![id.clone(), 4.into()]));
        }
    );
    muta.delete(vec![id.clone()]).await.unwrap();
    eventually!(
        run_test: {
            cq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |results| {
            assert_eq!(results, vec![vec![1.into(), 4.into()]])
        }
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn base_mutation() {
    use readyset_client::{Modification, Operation};

    let (mut g, shutdown_tx) = start_simple_unsharded("base_mutation").await;
    let a = g
        .migrate(|mig| {
            let a = mig.add_base(
                "a",
                make_columns(&["a", "b"]),
                Base::new().with_primary_key([0]),
            );
            mig.maintain_anonymous(a, &Index::hash_map(vec![0]));
            a
        })
        .await;

    let mut read = g.view("a").await.unwrap().into_reader_handle().unwrap();
    let mut write = g.table_by_index(a).await.unwrap();

    // insert a new record
    write.insert(vec![1.into(), 2.into()]).await.unwrap();
    eventually!(
        run_test: {
            read.lookup(&[1.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |results| {
            assert_eq!(results, vec![vec![1.into(), 2.into()]])
        }
    );

    // update that record in place (set)
    write
        .update(vec![1.into()], vec![(1, Modification::Set(3.into()))])
        .await
        .unwrap();
    eventually!(
        run_test: {
            read.lookup(&[1.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |results| {
            assert_eq!(results, vec![vec![1.into(), 3.into()]])
        }
    );

    // update that record in place (add)
    write
        .update(
            vec![1.into()],
            vec![(1, Modification::Apply(Operation::Add, 1.into()))],
        )
        .await
        .unwrap();
    eventually!(
        run_test: {
            read.lookup(&[1.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |results| {
            assert_eq!(results, vec![vec![1.into(), 4.into()]])
        }
    );

    // insert or update should update
    write
        .insert_or_update(
            vec![1.into(), 2.into()],
            vec![(1, Modification::Apply(Operation::Add, 1.into()))],
        )
        .await
        .unwrap();
    eventually!(
        run_test: {
            read.lookup(&[1.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |results| {
            assert_eq!(results, vec![vec![1.into(), 5.into()]])
        }
    );

    // delete should, well, delete
    write.delete(vec![1.into()]).await.unwrap();
    eventually!(read
        .lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .is_empty());

    // insert or update should insert
    write
        .insert_or_update(
            vec![1.into(), 2.into()],
            vec![(1, Modification::Apply(Operation::Add, 1.into()))],
        )
        .await
        .unwrap();
    eventually!(
        run_test: {
            read.lookup(&[1.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |results| {
            assert_eq!(results, vec![vec![1.into(), 2.into()]])
        }
    );

    // truncate deletes everything
    write.truncate().await.unwrap();
    eventually!(read
        .lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .is_empty());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_interdomain_ancestor() {
    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("shared_interdomain_ancestor").await;
    let a = g
        .migrate(|mig| {
            let a = mig.add_base("a", make_columns(&["a", "b"]), Base::default());

            let mut emits = HashMap::new();
            emits.insert(a, vec![0, 1]);

            let u = Union::new(emits.clone(), union::DuplicateMode::UnionAll).unwrap();
            let b = mig.add_ingredient("b", make_columns(&["a", "b"]), u);
            mig.maintain_anonymous(b, &Index::hash_map(vec![0]));

            let u = Union::new(emits, union::DuplicateMode::UnionAll).unwrap();
            let c = mig.add_ingredient("c", make_columns(&["a", "b"]), u);
            mig.maintain_anonymous(c, &Index::hash_map(vec![0]));

            a
        })
        .await;

    let mut bq = g.view("b").await.unwrap().into_reader_handle().unwrap();
    let mut cq = g.view("c").await.unwrap().into_reader_handle().unwrap();
    let mut muta = g.table_by_index(a).await.unwrap();
    let id: DfValue = 1.into();

    // send a value on a
    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();
    sleep().await;
    assert_eq!(
        bq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![id.clone(), 2.into()]]
    );
    assert_eq!(
        cq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![id.clone(), 2.into()]]
    );

    // update value again
    let id: DfValue = 2.into();
    muta.insert(vec![id.clone(), 4.into()]).await.unwrap();
    sleep().await;
    assert_eq!(
        bq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![id.clone(), 4.into()]]
    );
    assert_eq!(
        cq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![id.clone(), 4.into()]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_w_mat() {
    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_w_mat").await;
    let (a, b) = g
        .migrate(|mig| {
            let a = mig.add_base("a", make_columns(&["a", "b"]), Base::default());
            let b = mig.add_base("b", make_columns(&["a", "b"]), Base::default());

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

    // send a few values on a
    muta.insert(vec![id.clone(), 1.into()]).await.unwrap();
    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();
    muta.insert(vec![id.clone(), 3.into()]).await.unwrap();

    // give them some time to propagate
    sleep().await;

    // send a query to c
    // we should see all the a values
    let res = cq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 3);
    assert!(res.iter().any(|r| *r == vec![id.clone(), 1.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 2.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 3.into()]));

    // update value again (and again send some secondary updates)
    mutb.insert(vec![id.clone(), 4.into()]).await.unwrap();
    mutb.insert(vec![id.clone(), 5.into()]).await.unwrap();
    mutb.insert(vec![id.clone(), 6.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // check that value was updated again
    let res = cq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 6);
    assert!(res.iter().any(|r| *r == vec![id.clone(), 1.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 2.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 3.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 4.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 5.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 6.into()]));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_w_partial_mat() {
    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_w_partial_mat").await;
    let (a, b) = g
        .migrate(|mig| {
            let a = mig.add_base("a", make_columns(&["a", "b"]), Base::default());
            let b = mig.add_base("b", make_columns(&["a", "b"]), Base::default());
            (a, b)
        })
        .await;

    let mut muta = g.table_by_index(a).await.unwrap();
    let id: DfValue = 1.into();

    // send a few values on a
    muta.insert(vec![id.clone(), 1.into()]).await.unwrap();
    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();
    muta.insert(vec![id.clone(), 3.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    let _ = g
        .migrate(move |mig| {
            let mut emits = HashMap::new();
            emits.insert(a, vec![0, 1]);
            emits.insert(b, vec![0, 1]);
            let u = Union::new(emits, union::DuplicateMode::UnionAll).unwrap();
            let c = mig.add_ingredient("c", make_columns(&["a", "b"]), u);
            mig.maintain_anonymous(c, &Index::hash_map(vec![0]));
            c
        })
        .await;

    // give it some time to propagate
    sleep().await;

    let mut cq = g.view("c").await.unwrap().into_reader_handle().unwrap();

    // because the reader is partial, we should have no key until we read
    assert_eq!(cq.len().await.unwrap(), 0);

    // now do some reads
    let res = cq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 3);
    assert!(res.iter().any(|r| *r == vec![id.clone(), 1.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 2.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 3.into()]));

    // should have one key in the reader now
    assert_eq!(cq.len().await.unwrap(), 1);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_w_partial_mat_below_empty() {
    // set up graph with all nodes added in a single migration. The base tables are therefore empty
    // for now.
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_w_partial_mat_below_empty").await;
    let (a, _b) = g
        .migrate(|mig| {
            let a = mig.add_base("a", make_columns(&["a", "b"]), Base::default());
            let b = mig.add_base("b", make_columns(&["a", "b"]), Base::default());
            let mut emits = HashMap::new();
            emits.insert(a, vec![0, 1]);
            emits.insert(b, vec![0, 1]);
            let u = Union::new(emits, union::DuplicateMode::UnionAll).unwrap();
            let c = mig.add_ingredient("c", make_columns(&["a", "b"]), u);
            mig.maintain_anonymous(c, &Index::hash_map(vec![0]));
            (a, b)
        })
        .await;

    let mut muta = g.table_by_index(a).await.unwrap();
    let id: DfValue = 1.into();

    // send a few values on a
    muta.insert(vec![id.clone(), 1.into()]).await.unwrap();
    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();
    muta.insert(vec![id.clone(), 3.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    let mut cq = g.view("c").await.unwrap().into_reader_handle().unwrap();

    // despite the empty base tables, we'll make the reader partial and therefore we should have no
    // key until we read
    assert_eq!(cq.len().await.unwrap(), 0);

    // now do some reads
    let res = cq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 3);
    assert!(res.iter().any(|r| *r == vec![id.clone(), 1.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 2.into()]));
    assert!(res.iter().any(|r| *r == vec![id.clone(), 3.into()]));

    // should have one key in the reader now
    assert_eq!(cq.len().await.unwrap(), 1);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_deletion() {
    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_deletion").await;
    let (a, b) = g
        .migrate(|mig| {
            let a = mig.add_base(
                "a",
                make_columns(&["x", "y"]),
                Base::new().with_primary_key([1]),
            );
            let b = mig.add_base(
                "b",
                make_columns(&["_", "x", "y"]),
                Base::new().with_primary_key([2]),
            );

            let mut emits = HashMap::new();
            emits.insert(a, vec![0, 1]);
            emits.insert(b, vec![1, 2]);
            let u = Union::new(emits, union::DuplicateMode::UnionAll).unwrap();
            let c = mig.add_ingredient("c", make_columns(&["x", "y"]), u);
            mig.maintain_anonymous(c, &Index::hash_map(vec![0]));
            (a, b)
        })
        .await;

    let mut cq = g.view("c").await.unwrap().into_reader_handle().unwrap();
    let mut muta = g.table_by_index(a).await.unwrap();
    let mut mutb = g.table_by_index(b).await.unwrap();

    // send a value on a
    muta.insert(vec![1.into(), 2.into()]).await.unwrap();
    sleep().await;
    assert_eq!(
        cq.lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), 2.into()]]
    );

    // send a value on b
    mutb.insert(vec![0.into(), 1.into(), 4.into()])
        .await
        .unwrap();
    sleep().await;

    let res = cq
        .lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 2);
    assert!(res.contains(&vec![1.into(), 2.into()]));
    assert!(res.contains(&vec![1.into(), 4.into()]));

    // delete first value
    muta.delete(vec![2.into()]).await.unwrap();
    sleep().await;
    assert_eq!(
        cq.lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), 4.into()]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_row() {
    let (mut g, shutdown_tx) = start_simple_unsharded("delete_row").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (x int, y int, z int)",
                    "CREATE CACHE all_rows FROM SELECT * FROM t1;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };
    let mut t = g.table("t1").await.unwrap();
    let mut all_rows = g
        .view("all_rows")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(2), DfValue::from(3)],
        vec![DfValue::from(1), DfValue::from(2), DfValue::from(3)],
        vec![DfValue::from(4), DfValue::from(5), DfValue::from(6)],
    ])
    .await
    .unwrap();

    t.delete_row(vec![DfValue::from(1), DfValue::from(2), DfValue::from(3)])
        .await
        .unwrap();

    // Let the delete propagate
    sleep().await;

    assert_eq!(
        all_rows
            .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![
            vec![DfValue::from(1), DfValue::from(2), DfValue::from(3)],
            vec![DfValue::from(4), DfValue::from(5), DfValue::from(6)],
        ]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_sql_recipe() {
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_with_sql_recipe").await;
    let sql = vec![
        "CREATE TABLE Car (id int, brand varchar(255), PRIMARY KEY(id))",
        "CREATE CACHE CountCars FROM SELECT COUNT(*) FROM Car WHERE brand = ?",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut mutator = g.table("Car").await.unwrap();
    let mut getter = g
        .view("CountCars")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    assert_eq!(*mutator.table_name(), "Car".into());
    assert_eq!(mutator.columns(), &["id", "brand"]);

    let brands = ["Volvo", "Volvo", "Volkswagen"];
    for (i, &brand) in brands.iter().enumerate() {
        mutator.insert(vec![i.into(), brand.into()]).await.unwrap();
    }

    // Let writes propagate:
    sleep().await;

    // Retrieve the result of the count query:
    let result = getter
        .lookup(
            &[TinyText::try_new("Volvo", Collation::Utf8AiCi)
                .unwrap()
                .into()],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap()
        .into_vec();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][0], 2.into());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_vote() {
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_with_vote").await;
    let sql = vec![
        "CREATE TABLE Article (id int, title varchar(255), PRIMARY KEY(id))",
        "CREATE TABLE Vote (article_id int, user int)",
        "CREATE CACHE ArticleWithVoteCount FROM SELECT Article.id, title, VoteCount.votes AS votes
                    FROM Article
                    LEFT JOIN (SELECT Vote.article_id, COUNT(user) AS votes
                               FROM Vote GROUP BY Vote.article_id) AS VoteCount
                    ON (Article.id = VoteCount.article_id) WHERE Article.id = ?",
    ];

    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    let mut article = g.table("Article").await.unwrap();
    let mut vote = g.table("Vote").await.unwrap();
    let mut awvc = g
        .view("ArticleWithVoteCount")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    article
        .insert(vec![0i64.into(), "Article".into()])
        .await
        .unwrap();
    article
        .insert(vec![1i64.into(), "Article".into()])
        .await
        .unwrap();
    vote.insert(vec![0i64.into(), 0.into()]).await.unwrap();

    sleep().await;

    let rs = awvc
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(rs.len(), 1);
    assert_eq!(rs[0], vec![0i64.into(), "Article".into(), 1.into()]);

    let empty = awvc
        .lookup(&[1i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(empty.len(), 1);
    assert_eq!(empty[0], vec![1i64.into(), "Article".into(), DfValue::None]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_identical_queries() {
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_with_identical_queries").await;
    let sql = vec![
        "CREATE TABLE Article (aid int, PRIMARY KEY(aid));",
        "CREATE CACHE aq1 FROM SELECT Article.* FROM Article WHERE Article.aid = ?;",
        "CREATE CACHE aq2 FROM SELECT Article.* FROM Article WHERE Article.aid = ?;",
    ];

    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    let mut article = g.table("Article").await.unwrap();
    let mut aq1 = g.view("aq1").await.unwrap().into_reader_handle().unwrap();
    let mut aq2 = g.view("aq2").await.unwrap().into_reader_handle().unwrap();

    let aid = 1u64;

    assert!(aq1
        .lookup(&[aid.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .is_empty());
    assert!(aq2
        .lookup(&[aid.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .is_empty());
    article.insert(vec![aid.into()]).await.unwrap();
    sleep().await;

    let result = aq2
        .lookup(&[aid.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0], vec![aid.into()]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_double_query_through() {
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_with_double_query_through").await;
    let sql = vec![
        "CREATE TABLE A (aid int, other int, PRIMARY KEY(aid));",
        "CREATE TABLE B (bid int, PRIMARY KEY(bid));",
        "CREATE CACHE ReadJoin FROM SELECT J.aid, J.other
            FROM B
            LEFT JOIN (SELECT A.aid, A.other FROM A
                WHERE A.other = 5) AS J
            ON (J.aid = B.bid)
            WHERE J.aid = ?;",
    ];

    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    let mut a = g.table("A").await.unwrap();
    let mut b = g.table("B").await.unwrap();
    let mut getter = g
        .view("ReadJoin")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    a.insert(vec![1i64.into(), 5.into()]).await.unwrap();
    a.insert(vec![2i64.into(), 10.into()]).await.unwrap();
    b.insert(vec![1i64.into()]).await.unwrap();

    sleep().await;

    let rs = getter
        .lookup(&[1i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(rs.len(), 1);
    assert_eq!(rs[0], vec![1i64.into(), 5.into()]);

    let empty = getter
        .lookup(&[2i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(empty.len(), 0);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_duplicate_subquery() {
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_with_double_query_through").await;
    let sql = vec![
        "CREATE TABLE A (aid int, other int, PRIMARY KEY(aid));",
        "CREATE TABLE B (bid int, PRIMARY KEY(bid));",
        "CREATE CACHE ReadJoin FROM SELECT J.aid, J.other
            FROM B
            LEFT JOIN (SELECT A.aid, A.other FROM A
                WHERE A.other = 5) AS J
            ON (J.aid = B.bid)
            WHERE J.aid = ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    // Another query, with a subquery identical to the one above but named differently.
    let sql = vec![
        "CREATE CACHE ReadJoin2 FROM SELECT J2.aid, J2.other
            FROM B
            LEFT JOIN (SELECT A.aid, A.other FROM A
                WHERE A.other = 5) AS J2
            ON (J2.aid = B.bid)
            WHERE J2.aid = ?;",
    ];

    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    let mut a = g.table("A").await.unwrap();
    let mut b = g.table("B").await.unwrap();
    let mut getter = g
        .view("ReadJoin2")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    a.insert(vec![1i64.into(), 5.into()]).await.unwrap();
    a.insert(vec![2i64.into(), 10.into()]).await.unwrap();
    b.insert(vec![1i64.into()]).await.unwrap();

    sleep().await;

    let rs = getter
        .lookup(&[1i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(rs.len(), 1);
    assert_eq!(rs[0], vec![1i64.into(), 5.into()]);

    let empty = getter
        .lookup(&[2i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(empty.len(), 0);

    shutdown_tx.shutdown().await;
}

/// REA-6339: LEFT JOIN + subquery with CROSS JOIN + COUNT(*) + parameterized WHERE on right-side
/// column. The initial replay correctness is covered by logictests; this test exercises the
/// incremental dataflow update path after the cache is filled.
#[tokio::test(flavor = "multi_thread")]
async fn left_join_subquery_count_parameterized() {
    let (mut g, shutdown_tx) =
        start_simple_unsharded("left_join_subquery_count_parameterized").await;
    let sql = vec![
        "CREATE TABLE s (sn int, PRIMARY KEY(sn));",
        "CREATE TABLE spj (sn int, qty int);",
        "CREATE TABLE dt (test_int int);",
        "CREATE CACHE CountByTestInt FROM \
            SELECT COUNT(*) FROM s \
            LEFT OUTER JOIN (SELECT sn, qty, test_int FROM spj CROSS JOIN dt) sub \
            ON s.sn = sub.sn \
            WHERE sub.test_int = ?;",
    ];

    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut s = g.table("s").await.unwrap();
    let mut spj = g.table("spj").await.unwrap();
    let mut dt = g.table("dt").await.unwrap();
    let mut getter = g
        .view("CountByTestInt")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    // s has 3 rows; spj has 2 matching (sn=1,2); dt has 2 rows (0,1).
    // CROSS JOIN produces 4 rows; LEFT JOIN matches sn=1,2; WHERE filters by test_int.
    s.insert(vec![1i64.into()]).await.unwrap();
    s.insert(vec![2i64.into()]).await.unwrap();
    s.insert(vec![3i64.into()]).await.unwrap();
    spj.insert(vec![1i64.into(), 10.into()]).await.unwrap();
    spj.insert(vec![2i64.into(), 20.into()]).await.unwrap();
    dt.insert(vec![0i64.into()]).await.unwrap();
    dt.insert(vec![1i64.into()]).await.unwrap();

    sleep().await;

    // Warm the cache with an initial lookup (correctness covered by logictests).
    let rs = getter
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(rs[0][0], readyset_data::DfValue::Int(2));

    // Incremental update: insert spj row (sn=3, qty=30) so s.sn=3 now matches.
    // CROSS JOIN with dt produces (sn=3,test_int=0) and (sn=3,test_int=1),
    // so both counts should increase from 2 to 3.
    spj.insert(vec![3i64.into(), 30.into()]).await.unwrap();

    sleep().await;

    let rs = getter
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(
        rs[0][0],
        readyset_data::DfValue::Int(3),
        "expected count=3 for test_int=0 after insert, got {:?}",
        rs[0]
    );

    let rs = getter
        .lookup(&[1i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(
        rs[0][0],
        readyset_data::DfValue::Int(3),
        "expected count=3 for test_int=1 after insert, got {:?}",
        rs[0]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_reads_before_writes() {
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_with_reads_before_writes").await;
    let sql = vec![
        "CREATE TABLE Article (aid int, PRIMARY KEY(aid));",
        "CREATE TABLE Vote (aid int, uid int, PRIMARY KEY(aid, uid));",
        "CREATE CACHE ArticleVote FROM SELECT Article.aid, Vote.uid
            FROM Article, Vote
            WHERE Article.aid = Vote.aid AND Article.aid = ?;",
    ];

    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    let mut article = g.table("Article").await.unwrap();
    let mut vote = g.table("Vote").await.unwrap();
    let mut awvc = g
        .view("ArticleVote")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    let aid = 1;
    let uid = 10;

    assert!(awvc
        .lookup(&[aid.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .is_empty());
    article.insert(vec![aid.into()]).await.unwrap();
    sleep().await;

    vote.insert(vec![aid.into(), uid.into()]).await.unwrap();
    sleep().await;

    let result = awvc
        .lookup(&[aid.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0], vec![aid.into(), uid.into()]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn forced_shuffle_despite_same_shard() {
    // XXX: this test doesn't currently *fail* despite
    // multiple trailing replay responses that are simply ignored...

    let (mut g, shutdown_tx) = start_simple_unsharded("forced_shuffle_despite_same_shard").await;
    let sql = vec![
        "CREATE TABLE Car (cid int, pid int, PRIMARY KEY(pid));",
        "CREATE TABLE Price (pid int, price int, PRIMARY KEY(pid));",
        "CREATE CACHE CarPrice FROM SELECT cid, price FROM Car
            JOIN Price ON Car.pid = Price.pid WHERE cid = ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut car_mutator = g.table("Car").await.unwrap();
    let mut price_mutator = g.table("Price").await.unwrap();
    let mut getter = g
        .view("CarPrice")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let cid = 1;
    let pid = 1;
    let price = 100;

    price_mutator
        .insert(vec![pid.into(), price.into()])
        .await
        .unwrap();
    car_mutator
        .insert(vec![cid.into(), pid.into()])
        .await
        .unwrap();

    // Let writes propagate:
    sleep().await;

    // Retrieve the result of the count query:
    let result = getter
        .lookup(&[cid.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][1], price.into());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn double_shuffle() {
    let (mut g, shutdown_tx) = start_simple_unsharded("double_shuffle").await;
    let sql = vec![
        "CREATE TABLE Car (cid int, pid int, PRIMARY KEY(cid));",
        "CREATE TABLE Price (pid int, price int, PRIMARY KEY(pid));",
        "CREATE CACHE CarPrice FROM SELECT cid, price FROM Car
            JOIN Price ON Car.pid = Price.pid WHERE cid = ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut car_mutator = g.table("Car").await.unwrap();
    let mut price_mutator = g.table("Price").await.unwrap();
    let mut getter = g
        .view("CarPrice")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let cid = 1;
    let pid = 1;
    let price = 100;

    price_mutator
        .insert(vec![pid.into(), price.into()])
        .await
        .unwrap();
    car_mutator
        .insert(vec![cid.into(), pid.into()])
        .await
        .unwrap();

    // Let writes propagate:
    sleep().await;

    // Retrieve the result of the count query:
    let result = getter
        .lookup(&[cid.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][1], price.into());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_arithmetic_aliases() {
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_with_arithmetic_aliases").await;
    let sql = vec![
        "CREATE TABLE Price (pid int, cent_price int, PRIMARY KEY(pid));",
        "CREATE VIEW ModPrice AS SELECT pid, cent_price / 100 AS price FROM Price;",
        "CREATE CACHE AltPrice FROM SELECT pid, price FROM ModPrice WHERE pid = ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut price_mutator = g.table("Price").await.unwrap();
    let mut getter = g
        .view("AltPrice")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let pid = 1;
    let price = 10000;
    price_mutator
        .insert(vec![pid.into(), price.into()])
        .await
        .unwrap();

    // Let writes propagate:
    sleep().await;

    // Retrieve the result of the count query:
    let result = getter
        .lookup(&[pid.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][1], (price / 100).into());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_recovers_persisted_bases() {
    let authority_store = Arc::new(LocalAuthorityStore::new());
    let authority = Arc::new(Authority::from(LocalAuthority::new_with_store(
        authority_store.clone(),
    )));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("it_recovers_persisted_bases");
    let persistence_params = PersistenceParameters::new(
        DurabilityMode::Permanent,
        Some(path.to_string_lossy().into()),
        None,
        None,
        0,
    );

    {
        let mut g = builder_for_tests();
        g.set_persistence(persistence_params.clone());
        let (mut g, shutdown_tx) = g.start(authority.clone()).await.unwrap();
        g.backend_ready().await;

        {
            let sql = vec![
                "CREATE TABLE Car (id int, price int, PRIMARY KEY(id));",
                "CREATE CACHE CarPrice FROM SELECT price FROM Car WHERE id = ?;",
            ];
            eventually! {
                g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
                    .await
                    .is_ok()
            };

            let mut mutator = g.table("Car").await.unwrap();

            for i in 1..10 {
                let price = i * 10;
                mutator.insert(vec![i.into(), price.into()]).await.unwrap();
            }
        }

        // Let writes propagate:
        sleep().await;
        shutdown_tx.shutdown().await;
        if let Authority::LocalAuthority(l) = authority.as_ref() {
            l.delete_ephemeral();
        }
    }

    sleep().await;

    let authority = Arc::new(Authority::from(LocalAuthority::new_with_store(
        authority_store.clone(),
    )));

    let mut g = builder_for_tests();
    g.set_persistence(persistence_params);
    let (mut g, shutdown_tx) = g.start(authority.clone()).await.unwrap();
    g.backend_ready().await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE CACHE CarPrice FROM SELECT price FROM Car WHERE id = ?;"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };
    {
        let mut getter = g
            .view("CarPrice")
            .await
            .unwrap()
            .into_reader_handle()
            .unwrap();

        // Make sure that the recovered base still contains the old writes
        for i in 1..10 {
            let price = i * 10;
            let result = getter
                .lookup(&[i.into()], Dialect::DEFAULT_MYSQL)
                .await
                .unwrap()
                .into_vec();
            assert_eq!(result.len(), 1);
            assert_eq!(result[0][0], price.into());
        }
    }

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_view_keeps_search_path() {
    readyset_tracing::init_test_logging();
    let authority_store = Arc::new(LocalAuthorityStore::new());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replayed_view_keeps_search_path");
    let persistence_params = PersistenceParameters::new(
        DurabilityMode::Permanent,
        Some(path.to_string_lossy().into()),
        None,
        None,
        0,
    );
    let mut builder = Builder::for_tests();
    builder.set_dialect(SqlDialect::PostgreSQL);
    builder.set_persistence(persistence_params);

    let authority = Arc::new(Authority::from(LocalAuthority::new_with_store(
        authority_store.clone(),
    )));
    let (mut g, shutdown_tx) = builder.clone().start(authority.clone()).await.unwrap();
    g.backend_ready().await;
    let ddl = vec![
        "CREATE TABLE public.t (id int PRIMARY KEY);",
        "CREATE VIEW v AS SELECT id FROM t;",
    ];
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(ddl.clone(), Dialect::DEFAULT_POSTGRESQL)
                .unwrap()
                .with_schema_search_path(vec!["public".into()]),
        )
        .await
        .is_ok()
    };
    shutdown_tx.shutdown().await;
    if let Authority::LocalAuthority(l) = authority.as_ref() {
        l.delete_ephemeral();
    }

    let authority = Arc::new(Authority::from(LocalAuthority::new_with_store(
        authority_store,
    )));
    let (mut g, shutdown_tx) = builder.start(authority).await.unwrap();
    g.backend_ready().await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE CACHE FROM SELECT id FROM v;"],
                Dialect::DEFAULT_POSTGRESQL,
            )
            .unwrap()
            .with_schema_search_path(vec!["public".into()]),
        )
        .await
        .is_ok()
    };

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mutator_churn() {
    let (mut g, shutdown_tx) = start_simple_unsharded("mutator_churn").await;
    let vote = g
        .migrate(|mig| {
            // migrate

            // add vote base table
            let vote = mig.add_base("vote", make_columns(&["user", "id"]), Base::default());

            // add vote count
            let vc = mig.add_ingredient(
                "votecount",
                make_columns(&["id", "votes"]),
                Aggregation::Count
                    .over(vote, 0, &[1], &DfType::Unknown, &Dialect::DEFAULT_MYSQL)
                    .unwrap(),
            );

            mig.maintain_anonymous_with_reader_processing(
                vc,
                &Index::hash_map(vec![0]),
                ReaderProcessing::new(None, None, Some(vec![0, 1]), None, None, Default::default())
                    .unwrap(),
            );
            vote
        })
        .await;

    let mut vc_state = g
        .view("votecount")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    let ids = 10;
    let votes = 7;

    // continuously write to vote with new mutators
    let user: DfValue = 0.into();
    for _ in 0..votes {
        for i in 0..ids {
            g.table_by_index(vote)
                .await
                .unwrap()
                .insert(vec![user.clone(), i.into()])
                .await
                .unwrap();
        }
    }

    // allow the system to catch up with the last writes
    sleep().await;

    // check that all writes happened the right number of times
    for i in 0..ids {
        assert_eq!(
            vc_state
                .lookup(&[i.into()], Dialect::DEFAULT_MYSQL)
                .await
                .unwrap()
                .into_vec(),
            vec![vec![i.into(), votes.into()]]
        );
    }

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_recovers_persisted_bases_w_multiple_nodes() {
    let authority_store = Arc::new(LocalAuthorityStore::new());
    let authority = Arc::new(Authority::from(LocalAuthority::new_with_store(
        authority_store.clone(),
    )));

    let dir = tempfile::tempdir().unwrap();
    let path = dir
        .path()
        .join("it_recovers_persisted_bases_w_multiple_nodes");
    let tables = ["A", "B", "C"];
    let persistence_parameters = PersistenceParameters::new(
        DurabilityMode::Permanent,
        Some(path.to_string_lossy().into()),
        None,
        None,
        0,
    );

    {
        let mut g = builder_for_tests();
        g.set_persistence(persistence_parameters.clone());
        let (mut g, shutdown_tx) = g.start(authority.clone()).await.unwrap();
        g.backend_ready().await;

        {
            let sql = vec![
                "CREATE TABLE A (id int, PRIMARY KEY(id));",
                "CREATE TABLE B (id int, PRIMARY KEY(id));",
                "CREATE TABLE C (id int, PRIMARY KEY(id));",
                "CREATE CACHE AID FROM SELECT id FROM A WHERE id = ?;",
                "CREATE CACHE BID FROM SELECT id FROM B WHERE id = ?;",
                "CREATE CACHE CID FROM SELECT id FROM C WHERE id = ?;",
            ];
            eventually! {
                g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
                    .await
                    .is_ok()
            };
            for (i, table) in tables.iter().enumerate() {
                let mut mutator = g.table(*table).await.unwrap();
                mutator.insert(vec![i.into()]).await.unwrap();
            }
        }
        sleep().await;
        shutdown_tx.shutdown().await;
        if let Authority::LocalAuthority(l) = authority.as_ref() {
            l.delete_ephemeral();
        }
    }

    sleep().await;

    // Create a new controller with the same authority store, and make sure that it recovers to the
    // same state that the other one had.
    let authority = Arc::new(Authority::from(LocalAuthority::new_with_store(
        authority_store,
    )));
    let mut g = builder_for_tests();
    g.set_persistence(persistence_parameters);
    let (mut g, shutdown_tx) = g.start(authority.clone()).await.unwrap();
    g.backend_ready().await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE CACHE AID FROM SELECT id FROM A WHERE id = ?;",
                    "CREATE CACHE BID FROM SELECT id FROM B WHERE id = ?;",
                    "CREATE CACHE CID FROM SELECT id FROM C WHERE id = ?;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };
    for (i, table) in tables.iter().enumerate() {
        let mut getter = g
            .view(&format!("{table}ID"))
            .await
            .unwrap()
            .into_reader_handle()
            .unwrap();
        let result = getter
            .lookup(&[i.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0][0], i.into());
    }
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_simple_arithmetic() {
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_with_simple_arithmetic").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE Car (id int, price int, PRIMARY KEY(id));",
                    "CREATE CACHE CarPrice FROM SELECT 2 * price FROM Car WHERE id = ?;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut mutator = g.table("Car").await.unwrap();
    let mut getter = g
        .view("CarPrice")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let id: DfValue = 1.into();
    let price: DfValue = 123.into();
    mutator.insert(vec![id.clone(), price]).await.unwrap();

    // Let writes propagate:
    sleep().await;

    // Retrieve the result of the count query:
    let result = getter
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][0], 246.into());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_multiple_arithmetic_expressions() {
    let (mut g, shutdown_tx) =
        start_simple_unsharded("it_works_with_multiple_arithmetic_expressions").await;
    let sql = vec![
        "CREATE TABLE Car (id int, price int, PRIMARY KEY(id));",
        "CREATE CACHE CarPrice FROM SELECT 10 * 10, 2 * price, 10 * price FROM Car WHERE id = ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut mutator = g.table("Car").await.unwrap();
    let mut getter = g
        .view("CarPrice")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let id: DfValue = 1.into();
    let price: DfValue = 123.into();
    mutator.insert(vec![id.clone(), price]).await.unwrap();

    // Let writes propagate:
    sleep().await;

    // Retrieve the result of the count query:
    let result = getter
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][0], 100.into());
    assert_eq!(result[0][1], 246.into());
    assert_eq!(result[0][2], 1230.into());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_join_arithmetic() {
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_with_join_arithmetic").await;
    let sql = vec![
        "CREATE TABLE Car (car_id int, price_id int, PRIMARY KEY(car_id));",
        "CREATE TABLE Price (price_id int, price int, PRIMARY KEY(price_id));",
        "CREATE TABLE Sales (sales_id int, price_id int, fraction float, PRIMARY KEY(sales_id));",
        "CREATE CACHE CarPrice FROM SELECT price * fraction FROM Car
                  JOIN Price ON Car.price_id = Price.price_id
                  JOIN Sales ON Price.price_id = Sales.price_id
                  WHERE car_id = ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut car_mutator = g.table("Car").await.unwrap();
    let mut price_mutator = g.table("Price").await.unwrap();
    let mut sales_mutator = g.table("Sales").await.unwrap();
    let mut getter = g
        .view("CarPrice")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let id: i32 = 1;
    let price: i32 = 123;
    let fraction = 0.7;
    car_mutator
        .insert(vec![id.into(), id.into()])
        .await
        .unwrap();
    price_mutator
        .insert(vec![id.into(), price.into()])
        .await
        .unwrap();
    sales_mutator
        .insert(vec![
            id.into(),
            id.into(),
            DfValue::try_from(fraction).unwrap(),
        ])
        .await
        .unwrap();

    // Let writes propagate:
    sleep().await;

    // Retrieve the result of the count query:
    let result = getter
        .lookup(&[id.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(result.len(), 1);
    assert_eq!(
        result[0][0],
        DfValue::try_from(f64::from(price) * fraction).unwrap()
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn it_works_with_function_arithmetic() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("it_works_with_function_arithmetic").await;
    let sql = vec![
        "CREATE TABLE Bread (id int, price int, PRIMARY KEY(id));",
        "CREATE CACHE Price FROM SELECT 2 * MAX(price) FROM Bread;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut mutator = g.table("Bread").await.unwrap();
    let mut getter = g.view("Price").await.unwrap().into_reader_handle().unwrap();
    let max_price = 20;
    for (i, price) in (10..=max_price).enumerate() {
        let id = i + 1;
        mutator.insert(vec![id.into(), price.into()]).await.unwrap();
    }

    // Let writes propagate:
    sleep().await;

    let result = getter
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][0], DfValue::from(max_price * 2));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn votes() {
    // set up graph
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("votes").await;
    let (article1, article2, vote) = g
        .migrate(|mig| {
            // add article base nodes (we use two so we can exercise unions too)
            let article1 =
                mig.add_base("article1", make_columns(&["id", "title"]), Base::default());
            let article2 =
                mig.add_base("article2", make_columns(&["id", "title"]), Base::default());

            // add a (stupid) union of article1 + article2
            let mut emits = HashMap::new();
            emits.insert(article1, vec![0, 1]);
            emits.insert(article2, vec![0, 1]);
            let u = Union::new(emits, union::DuplicateMode::UnionAll).unwrap();
            let article = mig.add_ingredient("article", make_columns(&["id", "title"]), u);
            mig.maintain_anonymous(article, &Index::hash_map(vec![0]));

            // add vote base table
            let vote = mig.add_base("vote", make_columns(&["user", "id"]), Base::default());

            // add vote count
            let vc = mig.add_ingredient(
                "vc",
                make_columns(&["id", "votes"]),
                Aggregation::Count
                    .over(vote, 0, &[1], &DfType::Unknown, &Dialect::DEFAULT_MYSQL)
                    .unwrap(),
            );
            mig.maintain_anonymous(vc, &Index::hash_map(vec![0]));

            // add final join using first field from article and first from vc
            let j = Join::new(
                article,
                vc,
                JoinType::Inner,
                vec![(0, 0)],
                vec![(Side::Left, 0), (Side::Left, 1), (Side::Right, 1)],
                true,
                None,
            );
            let end = mig.add_ingredient("end", make_columns(&["id", "title", "votes"]), j);
            mig.maintain_anonymous(end, &Index::hash_map(vec![0]));

            (article1, article2, vote)
        })
        .await;

    let mut articleq = g
        .view("article")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let mut vcq = g.view("vc").await.unwrap().into_reader_handle().unwrap();
    let mut endq = g.view("end").await.unwrap().into_reader_handle().unwrap();

    let mut mut1 = g.table_by_index(article1).await.unwrap();
    let mut mut2 = g.table_by_index(article2).await.unwrap();
    let mut mutv = g.table_by_index(vote).await.unwrap();

    let a1: DfValue = 1.into();
    let a2: DfValue = 2.into();

    // make one article
    mut1.insert(vec![a1.clone(), 2.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // query articles to see that it was updated
    assert_eq!(
        articleq
            .lookup(slice::from_ref(&a1), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![a1.clone(), 2.into()]]
    );

    // make another article
    mut2.insert(vec![a2.clone(), 4.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // query articles again to see that the new article was absorbed
    // and that the old one is still present
    assert_eq!(
        articleq
            .lookup(slice::from_ref(&a1), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![a1.clone(), 2.into()]]
    );
    assert_eq!(
        articleq
            .lookup(slice::from_ref(&a2), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![a2.clone(), 4.into()]]
    );

    // create a vote (user 1 votes for article 1)
    mutv.insert(vec![1.into(), a1.clone()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // query vote count to see that the count was updated
    let res = vcq
        .lookup(slice::from_ref(&a1), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert!(res.iter().all(|r| r[0] == a1.clone() && r[1] == 1.into()));
    assert_eq!(res.len(), 1);

    // check that article 1 appears in the join view with a vote count of one
    let res = endq
        .lookup(slice::from_ref(&a1), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert!(
        res.iter()
            .any(|r| r[0] == a1.clone() && r[1] == 2.into() && r[2] == 1.into()),
        "no entry for [1,2,1|2] in {res:?}"
    );
    assert_eq!(res.len(), 1);

    // check that article 2 doesn't have any votes
    let res = endq
        .lookup(slice::from_ref(&a2), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert!(res.len() <= 1); // could be 1 if we had zero-rows

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_migration() {
    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("empty_migration").await;
    g.migrate(|_| {}).await;

    let (a, b) = g
        .migrate(|mig| {
            let a = mig.add_base("a", make_columns(&["a", "b"]), Base::default());
            let b = mig.add_base("b", make_columns(&["a", "b"]), Base::default());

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

    // send a value on a
    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();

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
    mutb.insert(vec![id.clone(), 4.into()]).await.unwrap();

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

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_migration() {
    let id: DfValue = 1.into();

    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("simple_migration").await;
    let a = g
        .migrate(|mig| {
            let a = mig.add_base("a", make_columns(&["a", "b"]), Base::default());
            mig.maintain_anonymous(a, &Index::hash_map(vec![0]));
            a
        })
        .await;

    let mut aq = g.view("a").await.unwrap().into_reader_handle().unwrap();
    let mut muta = g.table_by_index(a).await.unwrap();

    // send a value on a
    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // check that a got it
    assert_eq!(
        aq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), 2.into()]]
    );

    // add unrelated node b in a migration
    let b = g
        .migrate(|mig| {
            let b = mig.add_base("b", make_columns(&["a", "b"]), Base::default());
            mig.maintain_anonymous(b, &Index::hash_map(vec![0]));
            b
        })
        .await;

    let mut bq = g.view("b").await.unwrap().into_reader_handle().unwrap();
    let mut mutb = g.table_by_index(b).await.unwrap();

    // send a value on b
    mutb.insert(vec![id.clone(), 4.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // check that b got it
    assert_eq!(
        bq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), 4.into()]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn add_columns() {
    let id: DfValue = "x".into();

    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("add_columns").await;
    let a = g
        .migrate(|mig| {
            let a = mig.add_base(
                "a",
                make_columns(&["a", "b"]),
                Base::new().with_default_values(vec![1.into(), 2.into()]),
            );
            mig.maintain_anonymous(a, &Index::hash_map(vec![0]));
            a
        })
        .await;
    let mut aq = g.view("a").await.unwrap().into_reader_handle().unwrap();
    let mut muta = g.table_by_index(a).await.unwrap();

    // send a value on a
    muta.insert(vec![id.clone(), "y".into()]).await.unwrap();
    sleep().await;

    // check that a got it
    assert_eq!(
        aq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![id.clone(), "y".into()]]
    );

    // add a third column to a
    g.migrate(move |mig| {
        mig.add_column(a, dataflow_column("c"), 3.into()).unwrap();
    })
    .await;
    sleep().await;

    // send another (old) value on a
    muta.insert(vec![id.clone(), "z".into()]).await.unwrap();
    sleep().await;

    // check that a got it, and added the new, third column's default
    let res = aq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 2);
    assert!(res.contains(&vec![id.clone(), "y".into()]));
    assert!(res.contains(&vec![id.clone(), "z".into(), 3.into()]));

    // get a new muta and send a new value on it
    let mut muta = g.table_by_index(a).await.unwrap();
    muta.insert(vec![id.clone(), "a".into(), 10.into()])
        .await
        .unwrap();
    sleep().await;

    // check that a got it, and included the third column
    let res = aq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 3);
    assert!(res.contains(&vec![id.clone(), "y".into()]));
    assert!(res.contains(&vec![id.clone(), "z".into(), 3.into()]));
    assert!(res.contains(&vec![id.clone(), "a".into(), 10.into()]));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_added_columns() {
    let id: DfValue = "x".into();

    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("migrate_added_columns").await;
    let a = g
        .migrate(|mig| {
            mig.add_base(
                "a",
                make_columns(&["a", "b"]),
                Base::new().with_default_values(vec![1.into(), 2.into()]),
            )
        })
        .await;
    let mut muta = g.table_by_index(a).await.unwrap();

    // send a value on a
    muta.insert(vec![id.clone(), "y".into()]).await.unwrap();
    sleep().await;

    // add a third column to a, and a view that uses it
    let _ = g
        .migrate(move |mig| {
            mig.add_column(a, dataflow_column("c"), 3.into()).unwrap();
            let b = mig.add_ingredient(
                "x",
                make_columns(&["c", "b"]),
                Project::new(
                    a,
                    vec![
                        DfExpr::Column {
                            index: 2,
                            ty: DfType::Unknown,
                        },
                        DfExpr::Column {
                            index: 0,
                            ty: DfType::Unknown,
                        },
                    ],
                ),
            );
            mig.maintain_anonymous(b, &Index::hash_map(vec![1]));
            b
        })
        .await;

    let mut bq = g.view("x").await.unwrap().into_reader_handle().unwrap();

    // send another (old) value on a
    muta.insert(vec![id.clone(), "z".into()]).await.unwrap();
    // and an entirely new value
    let mut muta = g.table_by_index(a).await.unwrap();
    muta.insert(vec![id.clone(), "a".into(), 10.into()])
        .await
        .unwrap();

    // give it some time to propagate
    sleep().await;

    // we should now see the pre-migration write and the old post-migration write with the default
    // value, and the new post-migration write with the value it contained.
    let res = bq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 3);
    assert_eq!(
        res.iter()
            .filter(|r| *r == &vec![3.into(), id.clone()])
            .count(),
        2
    );
    assert!(res.iter().any(|r| *r == vec![10.into(), id.clone()]));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn migrate_drop_columns() {
    let id: DfValue = "x".into();

    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("migrate_drop_columns").await;
    let a = g
        .migrate(|mig| {
            let a = mig.add_base(
                "a",
                make_columns(&["a", "b"]),
                Base::new().with_default_values(vec!["a".into(), "b".into()]),
            );
            mig.maintain_anonymous(a, &Index::hash_map(vec![0]));
            a
        })
        .await;
    let mut aq = g.view("a").await.unwrap().into_reader_handle().unwrap();
    let mut muta1 = g.table("a").await.unwrap();

    // send a value on a
    muta1.insert(vec![id.clone(), "bx".into()]).await.unwrap();

    // check that it's there
    sleep().await;
    let res = aq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 1);
    assert!(res.contains(&vec![id.clone(), "bx".into()]));

    // drop a column
    g.migrate(move |mig| {
        mig.drop_column(a, 1).unwrap();
        mig.maintain_anonymous(a, &Index::hash_map(vec![0]));
    })
    .await;

    // new mutator should only require one column
    // and should inject default for a.b
    let mut muta2 = g.table("a").await.unwrap();
    muta2.insert(vec![id.clone()]).await.unwrap();

    // so two rows now!
    sleep().await;
    let res = aq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 2);
    assert!(res.contains(&vec![id.clone(), "bx".into()]));
    assert!(res.contains(&vec![id.clone(), "b".into()]));

    // add a new column
    g.migrate(move |mig| {
        mig.add_column(a, dataflow_column("c"), "c".into()).unwrap();
    })
    .await;

    // new mutator allows putting two values, and injects default for a.b
    let mut muta3 = g.table("a").await.unwrap();
    muta3.insert(vec![id.clone(), "cy".into()]).await.unwrap();

    // using an old putter now should add default for c
    muta1.insert(vec![id.clone(), "bz".into()]).await.unwrap();

    // using putter that knows of neither b nor c should result in defaults for both
    muta2.insert(vec![id.clone()]).await.unwrap();
    sleep().await;

    let res = aq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 5);
    // NOTE: if we *hadn't* read bx and b above, they would have also have c because it would have
    // been added when the lookups caused partial backfills.
    assert!(res.contains(&vec![id.clone(), "bx".into()]));
    assert!(res.contains(&vec![id.clone(), "b".into()]));
    assert!(res.contains(&vec![id.clone(), "b".into(), "cy".into()]));
    assert!(res.contains(&vec![id.clone(), "bz".into(), "c".into()]));
    assert!(res.contains(&vec![id.clone(), "b".into(), "c".into()]));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn key_on_added() {
    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("key_on_added").await;
    let a = g
        .migrate(|mig| {
            mig.add_base(
                "a",
                make_columns(&["a", "b"]),
                Base::new().with_default_values(vec![1.into(), 2.into()]),
            )
        })
        .await;

    // add a maintained view keyed on newly added column
    let _ = g
        .migrate(move |mig| {
            mig.add_column(a, dataflow_column("c"), 3.into()).unwrap();
            let b = mig.add_ingredient(
                "x",
                make_columns(&["c", "b"]),
                Project::new(
                    a,
                    vec![
                        DfExpr::Column {
                            index: 2,
                            ty: DfType::Unknown,
                        },
                        DfExpr::Column {
                            index: 1,
                            ty: DfType::Unknown,
                        },
                    ],
                ),
            );
            mig.maintain_anonymous(b, &Index::hash_map(vec![0]));
            b
        })
        .await;

    // make sure we can read (may trigger a replay)
    let mut bq = g.view("x").await.unwrap().into_reader_handle().unwrap();
    assert!(bq
        .lookup(&[3.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .is_empty());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn replay_during_replay() {
    // what we're trying to set up here is a case where a join receives a record with a value for
    // the join key that does not exist in the view the record was sent from. since joins only do
    // lookups into the origin view during forward processing when it receives things from the
    // right in a left join, that's what we have to construct.
    let mut g = builder_for_tests();
    g.disable_partial();
    g.set_persistence(get_persistence_params("replay_during_replay"));
    let (mut g, shutdown_tx) = g.start_local().await.unwrap();
    let (a, u1, u2) = g
        .migrate(|mig| {
            // we need three bases:
            //
            //  - a will be the left side of the left join
            //  - u1 and u2 will be joined together with a regular one-to-one join to produce a
            //    partial view (remember, we need to miss in the source of the replay, so it must be
            //    partial).
            let a = mig.add_base(
                "a",
                make_columns(&["a"]),
                Base::new().with_default_values(vec![1.into()]),
            );
            let u1 = mig.add_base(
                "u1",
                make_columns(&["u"]),
                Base::new().with_default_values(vec![1.into()]),
            );
            let u2 = mig.add_base(
                "u2",
                make_columns(&["u", "a"]),
                Base::new().with_default_values(vec![1.into(), 2.into()]),
            );
            (a, u1, u2)
        })
        .await;

    // add our joins
    let (u, _) = g
        .migrate(move |mig| {
            // u = u1 * u2
            let j = Join::new(
                u1,
                u2,
                JoinType::Inner,
                vec![(0, 0)],
                vec![(Side::Left, 0), (Side::Right, 1)],
                true,
                None,
            );
            let u = mig.add_ingredient("u", make_columns(&["u", "a"]), j);
            let j = Join::new(
                a,
                u,
                JoinType::Left,
                vec![(0, 1)],
                vec![(Side::Left, 0), (Side::Right, 0)],
                true,
                None,
            );
            let end = mig.add_ingredient("end", make_columns(&["a", "u"]), j);
            mig.maintain_anonymous(end, &Index::hash_map(vec![0]));
            (u, end)
        })
        .await;

    // at this point, there's no secondary index on `u`, so any records that are forwarded from `u`
    // must already be present in the one index that `u` has. let's do some writes and check that
    // nothing crashes.

    let mut muta = g.table_by_index(a).await.unwrap();
    let mut mutu1 = g.table_by_index(u1).await.unwrap();
    let mut mutu2 = g.table_by_index(u2).await.unwrap();

    // as are numbers
    muta.insert(vec![1.into()]).await.unwrap();
    muta.insert(vec![2.into()]).await.unwrap();
    muta.insert(vec![3.into()]).await.unwrap();

    // us are strings
    mutu1.insert(vec!["a".into()]).await.unwrap();
    mutu1.insert(vec!["b".into()]).await.unwrap();
    mutu1.insert(vec!["c".into()]).await.unwrap();

    // we want there to be data for all keys
    mutu2.insert(vec!["a".into(), 1.into()]).await.unwrap();
    mutu2.insert(vec!["b".into(), 2.into()]).await.unwrap();
    mutu2.insert(vec!["c".into(), 3.into()]).await.unwrap();

    sleep().await;

    // since u and target are both partial, the writes should not actually have propagated through
    // yet. do a read to see that one makes it through correctly:
    let mut r = g.view("end").await.unwrap().into_reader_handle().unwrap();

    assert_eq!(
        r.lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), "a".into()]]
    );

    // we now know that u has key a=1 in its index
    // now we add a secondary index on u.u
    g.migrate(move |mig| {
        mig.maintain_anonymous(u, &Index::hash_map(vec![0]));
    })
    .await;

    let mut second = g.view("u").await.unwrap().into_reader_handle().unwrap();

    // second is partial and empty, so any read should trigger a replay.
    // though that shouldn't interact with target in any way.
    assert_eq!(
        second
            .lookup(&["a".into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec!["a".into(), 1.into()]]
    );

    // now we get to the funky part.
    // we're going to request a second key from the secondary index on `u`, which causes that hole
    // to disappear. then we're going to do a write to `u2` that has that second key, but has an
    // "a" value for which u has a hole. that record is then going to be forwarded to *both*
    // children, and it'll be interesting to see what the join then does.
    assert_eq!(
        second
            .lookup(&["b".into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec!["b".into(), 2.into()]]
    );

    // u has a hole for a=2, but not for u=b, and so should forward this to both children
    mutu2.insert(vec!["b".into(), 2.into()]).await.unwrap();

    sleep().await;

    // what happens if we now query for 2?
    assert_eq!(
        r.lookup(&[2.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![2.into(), "b".into()], vec![2.into(), "b".into()]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn replay_multiple_keys_then_write() {
    let (mut g, shutdown_tx) = start_simple_unsharded("replay_multiple_keys_then_write").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, value INTEGER);",
                    "CREATE CACHE q FROM SELECT id, value FROM t WHERE id = ?;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };
    let mut t = g.table("t").await.unwrap();
    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(1)],
        vec![DfValue::from(2), DfValue::from(2)],
    ])
    .await
    .unwrap();

    q.lookup(&[1.into()], Dialect::DEFAULT_MYSQL).await.unwrap();
    q.lookup(&[2.into()], Dialect::DEFAULT_MYSQL).await.unwrap();

    t.update(
        vec![DfValue::from(1)],
        vec![(1, Modification::Set(2.into()))],
    )
    .await
    .unwrap();

    sleep().await;

    let res = &q
        .lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()[0];

    assert_eq!(*res, vec![DfValue::from(1), DfValue::from(2)]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn full_aggregation_with_bogokey() {
    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("full_aggregation_with_bogokey").await;
    let base = g
        .migrate(|mig| {
            mig.add_base(
                "base",
                make_columns(&["x"]),
                Base::new().with_default_values(vec![1.into()]),
            )
        })
        .await;

    // add an aggregation over the base with a bogo key.
    // in other words, the aggregation is across all rows.
    let _ = g
        .migrate(move |mig| {
            let bogo = mig.add_ingredient(
                "bogo",
                make_columns(&["x", "bogo"]),
                Project::new(
                    base,
                    vec![
                        DfExpr::Column {
                            index: 0,
                            ty: DfType::Unknown,
                        },
                        DfExpr::Literal {
                            val: 0.into(),
                            ty: DfType::Int,
                        },
                    ],
                ),
            );
            let agg = mig.add_ingredient(
                "agg",
                make_columns(&["bogo", "count"]),
                Aggregation::Count
                    .over(bogo, 0, &[1], &DfType::Unknown, &Dialect::DEFAULT_MYSQL)
                    .unwrap(),
            );
            mig.maintain_anonymous_with_reader_processing(
                agg,
                &Index::hash_map(vec![0]),
                ReaderProcessing::new(None, None, Some(vec![0, 1]), None, None, Default::default())
                    .unwrap(),
            );
            agg
        })
        .await;

    let mut aggq = g.view("agg").await.unwrap().into_reader_handle().unwrap();
    let mut base = g.table_by_index(base).await.unwrap();

    // insert some values
    base.insert(vec![1.into()]).await.unwrap();
    base.insert(vec![2.into()]).await.unwrap();
    base.insert(vec![3.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // send a query to aggregation materialization
    assert_eq!(
        aggq.lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![0.into(), 3.into()]]
    );

    // update value again
    base.insert(vec![4.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // check that value was updated again
    assert_eq!(
        aggq.lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![0.into(), 4.into()]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pkey_then_full_table_with_bogokey() {
    let (mut g, shutdown_tx) = start_simple_unsharded("pkey_then_full_table_with_bogokey").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE posts (id int, title text)"],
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
                vec!["CREATE CACHE by_id FROM SELECT id, title FROM posts WHERE id = ?"],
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
                vec!["CREATE CACHE all_posts FROM SELECT id, title FROM posts"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut posts = g.table("posts").await.unwrap();
    let mut by_id = g.view("by_id").await.unwrap().into_reader_handle().unwrap();
    let mut all_posts = g
        .view("all_posts")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    let rows: Vec<Vec<DfValue>> = (0..10)
        .map(|n| vec![n.into(), format!("post {n}").into()])
        .collect();
    posts.insert_many(rows.clone()).await.unwrap();

    sleep().await;

    // Looking up post with id 1 should return the correct post.
    assert_eq!(
        by_id
            .lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![DfValue::from(1), DfValue::from("post 1")]]
    );

    // Looking up all posts using a 0 bogokey should return all posts.
    let rows_with_bogokey: Vec<Vec<DfValue>> = (0..10)
        .map(|n| vec![n.into(), format!("post {n}").into()])
        .collect();
    assert_eq!(
        all_posts
            .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        rows_with_bogokey
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn materialization_frontier() {
    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("materialization_frontier").await;
    let (article, vote) = g
        .migrate(|mig| {
            // migrate

            // add article base node
            let article = mig.add_base("article", make_columns(&["id", "title"]), Base::default());

            // add vote base table
            let vote = mig.add_base(
                "vote",
                make_columns(&["user", "id"]),
                Base::new().with_primary_key([0, 1]),
            );

            // add vote count
            let vc = mig.add_ingredient(
                "votecount",
                make_columns(&["id", "votes"]),
                Aggregation::Count
                    .over(vote, 0, &[1], &DfType::Unknown, &Dialect::DEFAULT_MYSQL)
                    .unwrap(),
            );
            mig.mark_shallow(vc);

            // add final join using first field from article and first from vc
            let j = Join::new(
                article,
                vc,
                JoinType::Left,
                vec![(0, 0)],
                vec![(Side::Left, 0), (Side::Left, 1), (Side::Right, 1)],
                true,
                None,
            );
            let end = mig.add_ingredient("awvc", make_columns(&["id", "title", "votes"]), j);

            let ri = mig.maintain_anonymous(end, &Index::hash_map(vec![0]));
            mig.mark_shallow(ri);
            (article, vote)
        })
        .await;

    let mut a = g.table_by_index(article).await.unwrap();
    let mut v = g.table_by_index(vote).await.unwrap();
    let mut r = g.view("awvc").await.unwrap().into_reader_handle().unwrap();

    // seed votes
    v.insert(vec!["a".into(), 1.into()]).await.unwrap();
    v.insert(vec!["a".into(), 2.into()]).await.unwrap();
    v.insert(vec!["b".into(), 1.into()]).await.unwrap();
    v.insert(vec!["c".into(), 2.into()]).await.unwrap();
    v.insert(vec!["d".into(), 2.into()]).await.unwrap();

    // seed articles
    a.insert(vec![1.into(), "Hello world #1".into()])
        .await
        .unwrap();
    a.insert(vec![2.into(), "Hello world #2".into()])
        .await
        .unwrap();
    sleep().await;

    // we want to alternately read article 1 and 2, knowing that reading one will purge the other.
    // we first "warm up" by reading both to ensure all other necessary state is present.
    let one = 1.into();
    let two = 2.into();
    assert_eq!(
        r.lookup(&[one], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), "Hello world #1".into(), 2.into()]]
    );
    assert_eq!(
        r.lookup(&[two], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![2.into(), "Hello world #2".into(), 3.into()]]
    );

    for _ in 0..1_000 {
        for &id in &[1, 2] {
            let r = r
                .lookup(&[id.into()], Dialect::DEFAULT_MYSQL)
                .await
                .unwrap()
                .into_vec();
            match id {
                1 => {
                    assert_eq!(r, vec![vec![1.into(), "Hello world #1".into(), 2.into()]]);
                }
                2 => {
                    assert_eq!(r, vec![vec![2.into(), "Hello world #2".into(), 3.into()]]);
                }
                _ => unreachable!(),
            }
        }
    }

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn crossing_migration() {
    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("crossing_migration").await;
    let (a, b) = g
        .migrate(|mig| {
            let a = mig.add_base("a", make_columns(&["a", "b"]), Base::default());
            let b = mig.add_base("b", make_columns(&["a", "b"]), Base::default());
            (a, b)
        })
        .await;
    let mut muta = g.table_by_index(a).await.unwrap();
    let mut mutb = g.table_by_index(b).await.unwrap();

    let _ = g
        .migrate(move |mig| {
            let mut emits = HashMap::new();
            emits.insert(a, vec![0, 1]);
            emits.insert(b, vec![0, 1]);
            let u = Union::new(emits, union::DuplicateMode::UnionAll).unwrap();
            let c = mig.add_ingredient("c", make_columns(&["a", "b"]), u);
            mig.maintain_anonymous(c, &Index::hash_map(vec![0]));
            c
        })
        .await;

    let mut cq = g.view("c").await.unwrap().into_reader_handle().unwrap();

    let id: DfValue = 1.into();

    // send a value on a
    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();
    sleep().await;

    assert_eq!(
        cq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![id.clone(), 2.into()]]
    );

    // update value again
    mutb.insert(vec![id.clone(), 4.into()]).await.unwrap();
    sleep().await;

    let res = cq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 2);
    assert!(res.contains(&vec![id.clone(), 2.into()]));
    assert!(res.contains(&vec![id.clone(), 4.into()]));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn independent_domain_migration() {
    let id: DfValue = 1.into();

    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("independent_domain_migration").await;
    let a = g
        .migrate(|mig| {
            let a = mig.add_base("a", make_columns(&["a", "b"]), Base::default());
            mig.maintain_anonymous(a, &Index::hash_map(vec![0]));
            a
        })
        .await;

    let mut aq = g.view("a").await.unwrap().into_reader_handle().unwrap();
    let mut muta = g.table_by_index(a).await.unwrap();

    // send a value on a
    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // check that a got it
    assert_eq!(
        aq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), 2.into()]]
    );

    // add unrelated node b in a migration
    let b = g
        .migrate(|mig| {
            let b = mig.add_base("b", make_columns(&["a", "b"]), Base::default());
            mig.maintain_anonymous(b, &Index::hash_map(vec![0]));
            b
        })
        .await;

    let mut bq = g.view("b").await.unwrap().into_reader_handle().unwrap();
    let mut mutb = g.table_by_index(b).await.unwrap();

    // send a value on b
    mutb.insert(vec![id.clone(), 4.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // check that a got it
    assert_eq!(
        bq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![1.into(), 4.into()]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn domain_amend_migration() {
    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("domain_amend_migration").await;
    let (a, b) = g
        .migrate(|mig| {
            let a = mig.add_base("a", make_columns(&["a", "b"]), Base::default());
            let b = mig.add_base("b", make_columns(&["a", "b"]), Base::default());
            (a, b)
        })
        .await;
    let mut muta = g.table_by_index(a).await.unwrap();
    let mut mutb = g.table_by_index(b).await.unwrap();

    let _ = g
        .migrate(move |mig| {
            let mut emits = HashMap::new();
            emits.insert(a, vec![0, 1]);
            emits.insert(b, vec![0, 1]);
            let u = Union::new(emits, union::DuplicateMode::UnionAll).unwrap();
            let c = mig.add_ingredient("c", make_columns(&["a", "b"]), u);
            mig.maintain_anonymous(c, &Index::hash_map(vec![0]));
            c
        })
        .await;
    let mut cq = g.view("c").await.unwrap().into_reader_handle().unwrap();

    let id: DfValue = 1.into();

    // send a value on a
    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();
    sleep().await;

    assert_eq!(
        cq.lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![id.clone(), 2.into()]]
    );

    // update value again
    mutb.insert(vec![id.clone(), 4.into()]).await.unwrap();
    sleep().await;

    let res = cq
        .lookup(slice::from_ref(&id), Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res.len(), 2);
    assert!(res.contains(&vec![id.clone(), 2.into()]));
    assert!(res.contains(&vec![id.clone(), 4.into()]));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migration_depends_on_unchanged_domain() {
    // here's the case we want to test: before the migration, we have some domain that contains
    // some materialized node n, as well as an egress node. after the migration, we add a domain
    // that depends on n being materialized. the tricky part here is that n's domain hasn't changed
    // as far as the system is aware (in particular, because it didn't need to add an egress node).
    // this is tricky, because the system must realize that n is materialized, even though it
    // normally wouldn't even look at that part of the data flow graph!

    let (mut g, shutdown_tx) =
        start_simple_unsharded("migration_depends_on_unchanged_domain").await;
    let left = g
        .migrate(|mig| {
            // base node, so will be materialized
            let left = mig.add_base("foo", make_columns(&["a", "b"]), Base::default());

            // node in different domain that depends on foo causes egress to be added
            mig.add_ingredient("bar", make_columns(&["a", "b"]), Identity::new(left));
            left
        })
        .await;

    g.migrate(move |mig| {
        // joins require their inputs to be materialized
        // we need a new base as well so we can actually make a join
        let tmp = mig.add_base("tmp", make_columns(&["a", "b"]), Base::default());
        let j = Join::new(
            left,
            tmp,
            JoinType::Inner,
            vec![(0, 0)],
            vec![(Side::Left, 0), (Side::Right, 1)],
            true,
            None,
        );
        mig.add_ingredient("join", make_columns(&["a", "b"]), j);
    })
    .await;

    shutdown_tx.shutdown().await;
}

async fn do_full_vote_migration(old_puts_after: bool) {
    let name = format!("do_full_vote_migration_{old_puts_after}");
    let (mut g, shutdown_tx) = start_simple_unsharded(&name).await;
    let (article, vote, vc, _end) = g
        .migrate(|mig| {
            // migrate

            // add article base node
            let article = mig.add_base("article", make_columns(&["id", "title"]), Base::default());

            // add vote base table
            // NOTE: the double-column key here means that we can't shard vote
            let vote = mig.add_base(
                "vote",
                make_columns(&["user", "id"]),
                Base::new().with_primary_key([0, 1]),
            );

            // add vote count
            let vc = mig.add_ingredient(
                "votecount",
                make_columns(&["id", "votes"]),
                Aggregation::Count
                    .over(vote, 0, &[1], &DfType::Unknown, &Dialect::DEFAULT_MYSQL)
                    .unwrap(),
            );

            // add final join using first field from article and first from vc
            let j = Join::new(
                article,
                vc,
                JoinType::Left,
                vec![(0, 0)],
                vec![(Side::Left, 0), (Side::Left, 1), (Side::Right, 1)],
                true,
                None,
            );
            let end = mig.add_ingredient("awvc", make_columns(&["id", "title", "votes"]), j);

            mig.maintain_anonymous(end, &Index::hash_map(vec![0]));
            (article, vote, vc, end)
        })
        .await;
    let mut muta = g.table_by_index(article).await.unwrap();
    let mut mutv = g.table_by_index(vote).await.unwrap();

    let n = 250i64;
    let title: DfValue = "foo".into();
    let raten: DfValue = 5.into();

    for i in 0..n {
        muta.insert(vec![i.into(), title.clone()]).await.unwrap();
    }
    for i in 0..n {
        mutv.insert(vec![1.into(), i.into()]).await.unwrap();
    }

    let mut last = g.view("awvc").await.unwrap().into_reader_handle().unwrap();
    thread::sleep(get_settle_time().checked_mul(3).unwrap());
    for i in 0..n {
        let rows = last
            .lookup(&[i.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec();
        assert!(!rows.is_empty(), "every article should be voted for");
        assert_eq!(rows.len(), 1, "every article should have only one entry");
        let row = rows.into_iter().next().unwrap();
        assert_eq!(
            row[0],
            i.into(),
            "each article result should have the right id"
        );
        assert_eq!(row[1], title, "all articles should have title 'foo'");
        assert_eq!(row[2], 1.into(), "all articles should have one vote");
    }

    // migrate
    let rating = g
        .migrate(move |mig| {
            // add new "ratings" base table
            let rating = mig.add_base(
                "rating",
                make_columns(&["user", "id", "stars"]),
                Base::default(),
            );

            // add sum of ratings
            let rs = mig.add_ingredient(
                "rsum",
                make_columns(&["id", "total"]),
                Aggregation::Sum
                    .over(rating, 2, &[1], &DfType::Unknown, &Dialect::DEFAULT_MYSQL)
                    .unwrap(),
            );

            // join vote count and rsum (and in theory, sum them)
            let j = Join::new(
                rs,
                vc,
                JoinType::Left,
                vec![(0, 0)],
                vec![(Side::Left, 0), (Side::Left, 1), (Side::Right, 1)],
                true,
                None,
            );
            let total = mig.add_ingredient("total", make_columns(&["id", "ratings", "votes"]), j);

            // finally, produce end result
            let j = Join::new(
                article,
                total,
                JoinType::Inner,
                vec![(0, 0)],
                vec![
                    (Side::Left, 0),
                    (Side::Left, 1),
                    (Side::Right, 1),
                    (Side::Right, 2),
                ],
                true,
                None,
            );
            let newend =
                mig.add_ingredient("awr", make_columns(&["id", "title", "ratings", "votes"]), j);
            mig.maintain_anonymous(newend, &Index::hash_map(vec![0]));

            rating
        })
        .await;

    let mut last = g.view("awr").await.unwrap().into_reader_handle().unwrap();
    let mut mutr = g.table_by_index(rating).await.unwrap();
    for i in 0..n {
        if old_puts_after {
            mutv.insert(vec![2.into(), i.into()]).await.unwrap();
        }
        mutr.insert(vec![2.into(), i.into(), raten.clone()])
            .await
            .unwrap();
    }

    thread::sleep(get_settle_time().checked_mul(3).unwrap());
    for i in 0..n {
        let rows = last
            .lookup(&[i.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec();
        assert!(!rows.is_empty(), "every article should be voted for");
        assert_eq!(rows.len(), 1, "every article should have only one entry");
        let row = rows.into_iter().next().unwrap();
        assert_eq!(
            row[0],
            i.into(),
            "each article result should have the right id"
        );
        assert_eq!(row[1], title, "all articles should have title 'foo'");
        assert_eq!(
            row[2],
            Decimal::from(5).into(),
            "all articles should have one 5-star rating"
        );
        if old_puts_after {
            assert_eq!(row[3], 2.into(), "all articles should have two votes");
        } else {
            assert_eq!(row[3], 1.into(), "all articles should have one vote");
        }
    }

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn full_vote_migration_new_and_old_unsharded() {
    do_full_vote_migration(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn live_writes() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("live_writes").await;
    let (vote, vc) = g
        .migrate(|mig| {
            // migrate

            // add vote base table
            let vote = mig.add_base("vote", make_columns(&["user", "id"]), Base::default());

            // add vote count
            let vc = mig.add_ingredient(
                "votecount",
                make_columns(&["id", "votes"]),
                Aggregation::Count
                    .over(vote, 0, &[1], &DfType::Unknown, &Dialect::DEFAULT_MYSQL)
                    .unwrap(),
            );

            mig.maintain_anonymous_with_reader_processing(
                vc,
                &Index::hash_map(vec![0]),
                ReaderProcessing::new(None, None, Some(vec![0, 1]), None, None, Default::default())
                    .unwrap(),
            );
            (vote, vc)
        })
        .await;

    let mut vc_state = g
        .view("votecount")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let mut add = g.table_by_index(vote).await.unwrap();

    let ids = 1000;
    let votes = 7;

    // continuously write to vote
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        // we need to use a batch putter because otherwise we'd wait for 7000 batch intervals
        let fut =
            add.perform_all((0..votes).flat_map(|_| (0..ids).map(|i| vec![0.into(), i.into()])));
        fut.await.unwrap();
        tx.send(()).unwrap();
    });

    // let a few writes through to make migration take a while
    sleep().await;

    // now do a migration that's going to have to copy state
    let _ = g
        .migrate(move |mig| {
            let vc2 = mig.add_ingredient(
                "votecount2",
                make_columns(&["id", "votes"]),
                Aggregation::Sum
                    .over(vc, 1, &[0], &DfType::Unknown, &Dialect::DEFAULT_MYSQL)
                    .unwrap(),
            );
            mig.maintain_anonymous_with_reader_processing(
                vc2,
                &Index::hash_map(vec![0]),
                ReaderProcessing::new(None, None, Some(vec![0, 1]), None, None, Default::default())
                    .unwrap(),
            );
            vc2
        })
        .await;

    let mut vc2_state = g
        .view("votecount2")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    // TODO: check that the writer did indeed complete writes during the migration

    // wait for writer to finish
    rx.await.unwrap();

    // allow the system to catch up with the last writes
    sleep().await;

    // check that all writes happened the right number of times
    for i in 0..ids {
        assert_eq!(
            vc_state
                .lookup(&[i.into()], Dialect::DEFAULT_MYSQL)
                .await
                .unwrap()
                .into_vec(),
            vec![vec![i.into(), votes.into()]]
        );
        assert_eq!(
            vc2_state
                .lookup(&[i.into()], Dialect::DEFAULT_MYSQL)
                .await
                .unwrap()
                .into_vec(),
            vec![vec![i.into(), Decimal::from(votes).into()]]
        );
    }

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_replay_migration_query() {
    // similar to test above, except we will have a materialized Reader node that we're going to
    // read from rather than relying on forwarding. to further stress the graph, *both* base nodes
    // are created and populated before the migration, meaning we have to replay through a join.

    let (mut g, shutdown_tx) = start_simple_unsharded("state_replay_migration_query").await;
    let (a, b) = g
        .migrate(|mig| {
            let a = mig.add_base("a", make_columns(&["x", "y"]), Base::default());
            let b = mig.add_base("b", make_columns(&["x", "z"]), Base::default());

            (a, b)
        })
        .await;
    let mut muta = g.table_by_index(a).await.unwrap();
    let mut mutb = g.table_by_index(b).await.unwrap();

    // make a couple of records
    muta.insert(vec![1.into(), "a".into()]).await.unwrap();
    muta.insert(vec![1.into(), "b".into()]).await.unwrap();
    muta.insert(vec![2.into(), "c".into()]).await.unwrap();
    mutb.insert(vec![1.into(), "n".into()]).await.unwrap();
    mutb.insert(vec![2.into(), "o".into()]).await.unwrap();

    let _ = g
        .migrate(move |mig| {
            // add join and a reader node
            let j = Join::new(
                a,
                b,
                JoinType::Inner,
                vec![(0, 0)],
                vec![(Side::Left, 0), (Side::Left, 1), (Side::Right, 1)],
                true,
                None,
            );
            let j = mig.add_ingredient("j", make_columns(&["x", "y", "z"]), j);

            // we want to observe what comes out of the join
            mig.maintain_anonymous(j, &Index::hash_map(vec![0]));
            j
        })
        .await;
    let mut out = g.view("j").await.unwrap().into_reader_handle().unwrap();
    sleep().await;

    // if all went according to plan, the join should now be fully populated!
    // there are (/should be) two records in a with x == 1
    // they may appear in any order
    let res = out
        .lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert!(res.contains(&vec![1.into(), "a".into(), "n".into()]));
    assert!(res.contains(&vec![1.into(), "b".into(), "n".into()]));

    // there are (/should be) one record in a with x == 2
    assert_eq!(
        out.lookup(&[2.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        vec![vec![2.into(), "c".into(), "o".into()]]
    );

    // there are (/should be) no records with x == 3
    assert!(out
        .lookup(&[3.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .is_empty());

    shutdown_tx.shutdown().await;
}

/// REA-6688: a row committed while a base is migrating a reader must not be dropped from the
/// reader. The barrier flips the reader to `Replaying` before the racing write arrives, so the
/// write buffers and is applied when the replay drains. A failpoint holds the chunker open to pin
/// the write inside the snapshot/flip window, and we sync on the `replay_buffered_writes` gauge so
/// the release races nothing. The reader replays through an `Identity`, exercising the barrier
/// crossing an intermediate operator.
#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
async fn write_during_reader_migration_is_not_dropped() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use readyset_util::failpoints::FULL_REPLAY_POST_SNAPSHOT;

    static SNAPSHOT_REACHED: AtomicBool = AtomicBool::new(false);
    static RELEASE: AtomicBool = AtomicBool::new(false);

    // Release the held chunker and disarm the failpoint even on panic, so a failure neither wedges
    // the chunker thread nor leaves the failpoint armed.
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            RELEASE.store(true, Ordering::SeqCst);
            let _ = fail::cfg(FULL_REPLAY_POST_SNAPSHOT, "off");
        }
    }

    SNAPSHOT_REACHED.store(false, Ordering::SeqCst);
    RELEASE.store(false, Ordering::SeqCst);
    // Install the recorder before the server starts so the buffered-writes gauge is recorded; the
    // writer task below reads it back to know the racing write was buffered.
    register_metric_recorder();
    let _guard = Guard;

    let (mut g, shutdown_tx) = start_simple_unsharded("write_during_reader_migration").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["CREATE TABLE t (id int)"], Dialect::DEFAULT_MYSQL)
                .unwrap(),
        )
        .await
        .is_ok()
    };
    let mut mutt = g.table("t").await.unwrap();
    mutt.insert_many((0..10i32).map(|id| vec![DfValue::from(id)]))
        .await
        .unwrap();
    // Let the seed settle into the base materialization so it lands in the replay snapshot.
    sleep().await;

    fail::cfg_callback(FULL_REPLAY_POST_SNAPSHOT, || {
        SNAPSHOT_REACHED.store(true, Ordering::SeqCst);
        // Hold the chunker until released, bounded so a panic before release degrades to "replay
        // proceeds" rather than a hung thread.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while !RELEASE.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
    })
    .unwrap();

    // Race a write against the migration: once the snapshot is pinned (chunker held), commit id 10,
    // wait for it to be buffered behind the barrier (the gauge ticks up), then release.
    let writer = tokio::spawn(async move {
        eventually!(attempts: 6000, sleep: Duration::from_millis(5), {
            SNAPSHOT_REACHED.load(Ordering::SeqCst)
        });
        mutt.insert(vec![DfValue::from(10)]).await.unwrap();
        let handle = readyset_metrics::metrics_handle().expect("recorder installed");
        eventually!(attempts: 6000, sleep: Duration::from_millis(5), {
            let [buffered] = handle.gauges([metric::DOMAIN_REPLAY_BUFFERED_WRITES], []);
            buffered.get() >= 1.0
        });
        RELEASE.store(true, Ordering::SeqCst);
    });

    // The keyless full-table cache fills by full replay, which holds at the chunker until the writer
    // above releases it.
    g.extend_recipe(
        ChangeList::from_strings(
            vec!["CREATE CACHE q FROM SELECT id FROM t"],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();

    writer.await.unwrap();

    let mut view = g.view("q").await.unwrap().into_reader_handle().unwrap();
    // The migrated cache must contain the racing write, not just the snapshot rows.
    eventually!(attempts: 200, sleep: Duration::from_millis(25), {
        view.lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec()
            .contains(&vec![DfValue::from(10)])
    });

    shutdown_tx.shutdown().await;
}

/// Starts a server with caches `qa` and `qc`, then holds a migration creating `qb` at its start
/// for three times `request_timeout`, with the controller's write lock taken. Returns once the
/// migration is held, with a handle that times out requests after `request_timeout` and puts no
/// bound on migrations, as an adapter's does by default. The caller turns the failpoint off.
#[cfg(feature = "failure_injection")]
async fn hold_a_migration_past(
    name: &str,
    request_timeout: Duration,
) -> (
    crate::Handle,
    readyset_client::ReadySetHandle,
    tokio::task::JoinHandle<readyset_errors::ReadySetResult<()>>,
    ShutdownSender,
) {
    use std::sync::atomic::{AtomicBool, Ordering};

    use readyset_util::failpoints::EXTEND_RECIPE;

    let (mut g, shutdown_tx) = start_simple_unsharded(name).await;
    let changes = ChangeList::from_strings(
        vec![
            "CREATE TABLE a (x int, y int)",
            "CREATE CACHE qa FROM SELECT a.y FROM a WHERE a.x = ?",
            "CREATE CACHE qc FROM SELECT a.y FROM a WHERE a.x = ? AND a.y = ?",
        ],
        Dialect::DEFAULT_MYSQL,
    )
    .unwrap();
    eventually! { g.extend_recipe(changes.clone()).await.is_ok() };
    let adapter = readyset_client::ReadySetHandle::make(
        Arc::clone(g.authority()),
        Some(request_timeout),
        None,
    );

    let reached = Arc::new(AtomicBool::new(false));
    let reached_cb = Arc::clone(&reached);
    fail::cfg_callback(EXTEND_RECIPE, move || {
        if !reached_cb.swap(true, Ordering::SeqCst) {
            thread::sleep(request_timeout * 3);
        }
    })
    .unwrap();
    let mut g_create = g.clone();
    let creating = tokio::spawn(async move {
        g_create
            .extend_recipe(
                ChangeList::from_strings(
                    vec!["CREATE CACHE qb FROM SELECT a.x FROM a WHERE a.y = ?"],
                    Dialect::DEFAULT_MYSQL,
                )
                .unwrap(),
            )
            .await
    });
    eventually!(attempts: 6000, sleep: Duration::from_millis(5), {
        reached.load(Ordering::SeqCst)
    });
    (g, adapter, creating, shutdown_tx)
}

/// The caches the server knows, by name, sorted.
#[cfg(feature = "failure_injection")]
async fn view_names(g: &mut crate::Handle) -> Vec<String> {
    g.views()
        .await
        .unwrap()
        .into_keys()
        .map(|name| name.display_unquoted().to_string())
        .sorted()
        .collect()
}

/// A `DROP CACHE` queued behind a migration for longer than the handle's request timeout reports
/// the drop, since it applies once the migration finishes.
#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_queued_behind_a_migration_past_the_request_timeout_reports_it() {
    let (mut g, mut adapter, creating, shutdown_tx) = hold_a_migration_past(
        "a_drop_queued_behind_a_migration_past_the_request_timeout_reports_it",
        Duration::from_secs(1),
    )
    .await;

    let dropped = adapter.remove_query(&"qa".into()).await;
    fail::cfg(readyset_util::failpoints::EXTEND_RECIPE, "off").unwrap();
    assert_eq!(dropped.unwrap(), 1);
    creating.await.unwrap().unwrap();
    assert_eq!(view_names(&mut g).await, ["qb", "qc"]);

    shutdown_tx.shutdown().await;
}

/// A `DROP ALL CACHES` queued behind a migration for longer than the handle's request timeout
/// reports success, since it applies once the migration finishes.
#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_all_queued_behind_a_migration_past_the_request_timeout_reports_it() {
    let (mut g, mut adapter, creating, shutdown_tx) = hold_a_migration_past(
        "a_drop_all_queued_behind_a_migration_past_the_request_timeout_reports_it",
        Duration::from_secs(1),
    )
    .await;

    let dropped = adapter.remove_all_queries().await;
    fail::cfg(readyset_util::failpoints::EXTEND_RECIPE, "off").unwrap();
    dropped.unwrap();
    creating.await.unwrap().unwrap();
    assert!(view_names(&mut g).await.is_empty());

    shutdown_tx.shutdown().await;
}

#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
async fn domain_recovery_rebuilds_replay_index() {
    use readyset_util::failpoints::HANDLE_PACKET;

    // Recovery reopens the base, which keeps its rows only when persisted
    let dir = tempfile::tempdir().unwrap();
    let mut builder = builder_for_tests();
    builder.set_persistence(get_persistence_params_in_tmp_dir(
        "domain_recovery_rebuilds_index",
        dir.path().to_str().unwrap(),
    ));
    let (mut g, shutdown_tx) = builder.start_local().await.unwrap();
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["CREATE TABLE t (a int, b int)"], Dialect::DEFAULT_MYSQL)
                .unwrap(),
        )
        .await
        .is_ok()
    };
    // The aggregate is indexed on (a, b) for itself and on a for the reader's replays
    g.extend_recipe(
        ChangeList::from_strings(
            vec!["CREATE CACHE q FROM SELECT a, b, count(*) FROM t WHERE a = ? GROUP BY a, b"],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let mut t = g.table("t").await.unwrap();
    t.insert_many(vec![
        vec![DfValue::from(1), 1.into()],
        vec![1.into(), 2.into()],
    ])
    .await
    .unwrap();
    sleep().await;

    // Fail domain 0, which holds the base and the aggregate, on the next write. Nothing has read
    // from the cache yet, so the lookup below has to replay from the recovered aggregate.
    fail::cfg(HANDLE_PACKET, "return(0)").unwrap();
    t.insert(vec![DfValue::from(2), 1.into()])
        .await
        .unwrap_err();
    fail::cfg(HANDLE_PACKET, "off").unwrap();

    let expected = vec![
        vec![DfValue::from(1), 1.into(), 1.into()],
        vec![1.into(), 2.into(), 1.into()],
    ];
    eventually! {
        let Ok(view) = g.view("q").await else { return false };
        let mut q = view.into_reader_handle().unwrap();
        let key = [DfValue::from(1)];
        let lookup = q.lookup(&key, Dialect::DEFAULT_MYSQL);
        match tokio::time::timeout(Duration::from_secs(5), lookup).await {
            Ok(Ok(rows)) => rows.into_vec().into_iter().sorted().collect::<Vec<_>>() == expected,
            _ => false,
        }
    };

    shutdown_tx.shutdown().await;
}

/// REA-6688 follow-up: the replay-start barrier must not disable a union's deduplication. `a OR a`
/// lowers to a deduplicating (bag) union across two branches that match the same rows, so each row
/// must appear once. When the cache fills by a full-replay reader migration, one barrier crosses
/// the union per branch; if a barrier is folded into the union's dedup accounting it consumes the
/// shared state before any data arrives, and every overlapping row is then emitted twice.
#[tokio::test(flavor = "multi_thread")]
async fn overlapping_or_not_doubled_after_reader_migration() {
    let (mut g, shutdown_tx) = start_simple_unsharded("overlapping_or_not_doubled").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["CREATE TABLE t (id int)"], Dialect::DEFAULT_MYSQL)
                .unwrap(),
        )
        .await
        .is_ok()
    };
    let mut mutt = g.table("t").await.unwrap();
    mutt.insert_many((0..10i32).map(|id| vec![DfValue::from(id)]))
        .await
        .unwrap();
    // Let the rows settle into the base materialization so the cache fills by full replay.
    sleep().await;

    // Both branches of the OR match every non-null row; a deduplicating union must still yield each
    // row once. Filling by full replay routes a per-branch barrier through that union.
    g.extend_recipe(
        ChangeList::from_strings(
            vec!["CREATE CACHE q FROM SELECT id FROM t WHERE (id IS NOT NULL) OR (id IS NOT NULL)"],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let mut view = g.view("q").await.unwrap().into_reader_handle().unwrap();
    eventually!(attempts: 200, sleep: Duration::from_millis(25), {
        view.lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec()
            .len()
            >= 10
    });
    let rows = view
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(
        rows.len(),
        10,
        "overlapping-OR cache doubled rows through the full-replay reader migration (REA-6688)"
    );

    shutdown_tx.shutdown().await;
}

/// REA-6757: a replicated DROP DATABASE removes every relation in that schema and nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn drop_schema_removes_every_relation_in_the_schema() {
    fn rel(schema: &str, name: &str) -> Relation {
        Relation::new(Some(schema.into()), name.into())
    }
    fn drop_schema(schema: &str) -> ChangeList {
        ChangeList::from_change(Change::DropSchema(schema.into()), Dialect::DEFAULT_MYSQL)
    }

    let (mut g, shutdown_tx) =
        start_simple_unsharded("drop_schema_removes_every_relation_in_the_schema").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE gone.t (g int, x int);",
                    "CREATE VIEW gone.v AS SELECT g FROM gone.t;",
                    "CREATE TABLE kept.k (z int);",
                    "CREATE VIEW kept.over_gone AS SELECT x FROM gone.t;",
                    "CREATE CACHE gone_q FROM SELECT g FROM gone.v;",
                    "CREATE CACHE kept_q FROM SELECT z FROM kept.k;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };
    // A base can also be recorded as non-replicated; the schema drop removes both.
    let non_replicated = NonReplicatedRelation::new(rel("gone", "t"));
    g.extend_recipe(ChangeList::from_change(
        Change::AddNonReplicatedRelation(non_replicated.clone()),
        Dialect::DEFAULT_MYSQL,
    ))
    .await
    .unwrap();

    g.extend_recipe(drop_schema("gone")).await.unwrap();

    assert!(
        g.table(rel("gone", "t")).await.is_err(),
        "gone.t outlived its schema"
    );
    assert!(
        g.view("gone_q").await.is_err(),
        "a cache over the dropped schema outlived it"
    );
    assert!(!g
        .non_replicated_relations()
        .await
        .unwrap()
        .contains(&non_replicated));
    g.table(rel("kept", "k"))
        .await
        .expect("another schema's table was dropped");
    g.view("kept_q")
        .await
        .expect("another schema's cache was dropped");
    g.extend_recipe(drop_schema("gone"))
        .await
        .expect("an empty schema drops as a no-op");

    // Recreating the table brings back the surviving schema's view, not the dropped schema's.
    g.extend_recipe(
        ChangeList::from_strings(
            vec![
                "CREATE TABLE gone.t (g int, x int);",
                "CREATE CACHE over_gone_q FROM SELECT x FROM kept.over_gone;",
            ],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .expect("a view in a surviving schema lost its definition");
    let gone_view = ChangeList::from_strings(
        vec!["CREATE CACHE gone_v_q FROM SELECT g FROM gone.v;"],
        Dialect::DEFAULT_MYSQL,
    )
    .unwrap();
    assert!(
        g.extend_recipe(gone_view).await.is_err(),
        "the dropped schema's view came back"
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn recipe_activates_and_migrates() {
    let r_txt = vec!["CREATE TABLE b (a text, c text, x text);\n"];
    let r1_txt = vec![
        "CREATE CACHE qa FROM SELECT a FROM b;\n",
        "CREATE CACHE qb FROM SELECT a, c FROM b WHERE a = 42;",
    ];

    let (mut g, shutdown_tx) = start_simple_unsharded("recipe_activates_and_migrates").await;
    eventually! {
        g.extend_recipe(ChangeList::from_strings(r_txt.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    // one base node
    assert_eq!(g.tables().await.unwrap().len(), 1);

    eventually! {
        g.extend_recipe(ChangeList::from_strings(r1_txt.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    // still one base node
    assert_eq!(g.tables().await.unwrap().len(), 1);
    // two leaf nodes
    assert_eq!(g.views().await.unwrap().len(), 2);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn recipe_activates_and_migrates_with_join() {
    let r_txt = vec![
        "CREATE TABLE a (x int, y int, z int);\n",
        "CREATE TABLE b (r int, s int);\n",
    ];
    let r1_txt = vec!["CREATE CACHE q FROM SELECT y, s FROM a, b WHERE a.x = b.r;"];

    let (mut g, shutdown_tx) =
        start_simple_unsharded("recipe_activates_and_migrates_with_join").await;
    eventually! {
        g.extend_recipe(ChangeList::from_strings(r_txt.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    // two base nodes
    assert_eq!(g.tables().await.unwrap().len(), 2);

    eventually! {
        g.extend_recipe(ChangeList::from_strings(r1_txt.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    // still two base nodes
    assert_eq!(g.tables().await.unwrap().len(), 2);
    // one leaf node
    assert_eq!(g.views().await.unwrap().len(), 1);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn finkelstein1982_queries() {
    use std::fs::File;
    use std::io::Read;

    // set up graph
    let (mut g, shutdown_tx) = start_simple_unsharded("finkelstein1982_queries").await;
    g.migrate(|mig| {
        let mut inc = SqlIncorporator::new(Dialect::DEFAULT_MYSQL);
        let mut f = File::open("tests/finkelstein82.txt").unwrap();
        let mut s = String::new();

        // Load queries
        f.read_to_string(&mut s).unwrap();
        let lines: Vec<String> = s
            .lines()
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(|l| {
                if !(l.ends_with('\n') || l.ends_with(';')) {
                    String::from(l) + "\n"
                } else {
                    String::from(l)
                }
            })
            .collect();

        // Add them one by one
        for q in lines.iter() {
            let q = parse_query(readyset_sql::Dialect::MySQL, q).unwrap();
            match q {
                SqlQuery::CreateTable(stmt) => {
                    let stmt = inc
                        .rewrite(stmt, None, None, &[], Dialect::DEFAULT_MYSQL, None, None)
                        .unwrap();
                    inc.add_table(stmt.table, stmt.body.unwrap(), None, mig)
                        .unwrap();
                }
                SqlQuery::Select(stmt) => {
                    inc.add_query(
                        None,
                        stmt,
                        readyset_sql::ast::TrxCachePolicy::Never,
                        None,
                        &[],
                        None,
                        mig,
                    )
                    .unwrap();
                }
                _ => panic!("unexpected query type"),
            }
        }
    })
    .await;

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn node_removal() {
    let (mut g, shutdown_tx) = start_simple_unsharded("domain_removal").await;
    let (a, b, cid) = g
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
            let cid = mig.maintain_anonymous(c, &Index::hash_map(vec![0]));
            (a, b, cid)
        })
        .await;

    let mut cq = g.view("c").await.unwrap().into_reader_handle().unwrap();
    let mut muta = g.table_by_index(a).await.unwrap();
    let mut mutb = g.table_by_index(b).await.unwrap();
    let id: DfValue = 1.into();

    assert_eq!(*muta.table_name(), "a".into());
    assert_eq!(muta.columns(), &["a", "b"]);

    // send a value on a
    muta.insert(vec![id.clone(), 2.into()]).await.unwrap();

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

    g.remove_node(cid).await.unwrap();

    // update value again
    mutb.insert(vec![id.clone(), 4.into()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // // check that value was updated again
    // let res = cq.lookup(slice::from_ref(&id)).await.unwrap();
    // assert!(res.iter().any(|r| r == &vec![id.clone(), 2.into()]));
    // assert!(res.iter().any(|r| r == &vec![id.clone(), 4.into()]));

    // Delete first record
    muta.delete(vec![id.clone()]).await.unwrap();

    // give it some time to propagate
    sleep().await;

    // // send a query to c
    // assert_eq!(
    //     cq.lookup(slice::from_ref(&id)).await,
    //     Ok(vec![vec![1.into(), 4.into()]])
    // );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn remove_query() {
    readyset_tracing::init_test_logging();
    let r_txt = vec![
        "CREATE TABLE b (a int, c text, x text);",
        "CREATE CACHE qa FROM SELECT a FROM b;",
        "CREATE CACHE qb FROM SELECT a, c FROM b WHERE a = 42;",
    ];

    let r2_txt = vec![
        "DROP CACHE qb;",
        "CREATE TABLE b (a int, c text, x text);",
        "CREATE CACHE qa FROM SELECT a FROM b;",
    ];

    let (mut g, shutdown_tx) = start_simple_unsharded("remove_query").await;
    eventually! {
        g.extend_recipe(ChangeList::from_strings(r_txt.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    assert_eq!(g.tables().await.unwrap().len(), 1);
    assert_eq!(g.views().await.unwrap().len(), 2);

    let mut mutb = g.table("b").await.unwrap();
    let mut qa = g.view("qa").await.unwrap().into_reader_handle().unwrap();
    let mut qb = g.view("qb").await.unwrap().into_reader_handle().unwrap();

    mutb.insert(vec![42.into(), "2".into(), "3".into()])
        .await
        .unwrap();
    mutb.insert(vec![1.into(), "4".into(), "5".into()])
        .await
        .unwrap();
    sleep().await;

    assert_eq!(
        qa.lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec()
            .len(),
        2
    );
    assert_eq!(
        qb.lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec()
            .len(),
        1
    );

    // Remove qb and check that the graph still functions as expected.
    eventually! {
        g.extend_recipe(ChangeList::from_strings(r2_txt.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    assert_eq!(g.tables().await.unwrap().len(), 1);
    assert_eq!(g.views().await.unwrap().len(), 1);
    g.view("qb").await.unwrap_err();

    mutb.insert(vec![42.into(), "6".into(), "7".into()])
        .await
        .unwrap();
    sleep().await;

    match qb
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap_err()
    {
        // FIXME(eta): this sucks and should be looking for ViewNotYetAvailable.
        readyset_errors::ReadySetError::ViewError { .. } => {}
        e => unreachable!("{:?}", e),
    }

    shutdown_tx.shutdown().await;
}

macro_rules! get {
    ($private:ident, $public:ident, $uid:expr, $aid:expr) => {{
        // combine private and public results
        // also, there's currently a bug where MIR doesn't guarantee the order of parameters, so we
        // try both O:)
        let aid: DfValue = TinyText::try_new($aid, Collation::Utf8AiCi).unwrap().into();
        let mut v = $private
            .lookup(&[$uid.into(), aid.clone()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec();
        v.append(
            &mut $private
                .lookup(&[aid.clone(), $uid.into()], Dialect::DEFAULT_MYSQL)
                .await
                .unwrap()
                .into_vec(),
        );
        v.append(
            &mut $public
                .lookup(&[aid], Dialect::DEFAULT_MYSQL)
                .await
                .unwrap()
                .into_vec(),
        );
        eprintln!("check {} as {}: {:?}", $aid, $uid, v);
        v
    }};
}

#[tokio::test(flavor = "multi_thread")]
async fn albums() {
    let (mut g, shutdown_tx) = start_simple_unsharded("albums").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE friend (usera int, userb int);",
                    "CREATE TABLE album (a_id text, u_id int, public tinyint(1));",
                    "CREATE TABLE photo (p_id text, album text);",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let sql = vec![
        "CREATE VIEW album_friends AS
            (SELECT album.a_id AS aid, friend.userb AS uid FROM album JOIN friend ON (album.u_id = friend.usera) WHERE album.public = 0)
            UNION ALL
            (SELECT album.a_id AS aid, friend.usera AS uid FROM album JOIN friend ON (album.u_id = friend.userb) WHERE album.public = 0)
            UNION ALL
            (SELECT album.a_id AS aid, album.u_id AS uid FROM album WHERE album.public = 0);",
        "CREATE CACHE private_photos FROM
            SELECT photo.p_id FROM photo JOIN album_friends ON (photo.album = album_friends.aid) WHERE album_friends.uid = ? AND photo.album = ?;",
        "CREATE CACHE public_photos FROM
            SELECT photo.p_id FROM photo JOIN album ON (photo.album = album.a_id) WHERE album.public = 1 AND album.a_id = ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut friends = g.table("friend").await.unwrap();
    let mut albums = g.table("album").await.unwrap();
    let mut photos = g.table("photo").await.unwrap();

    // four users: 1, 2, 3, and 4
    // 1 and 2 are friends, 3 is a friend of 1 but not 2
    // 4 isn't friends with anyone
    //
    // four albums: x, y, z, and q; one authored by each user
    // z is public.
    //
    // there's one photo in each album
    //
    // what should each user be able to see?
    //
    //  - 1 should be able to see albums x, y, and z
    //  - 2 should be able to see albums x, y, and z
    //  - 3 should be able to see albums x and z
    //  - 4 should be able to see albums z and q
    friends
        .perform_all(vec![vec![1.into(), 2.into()], vec![3.into(), 1.into()]])
        .await
        .unwrap();
    albums
        .perform_all(vec![
            vec!["x".into(), 1.into(), 0.into()],
            vec!["y".into(), 2.into(), 0.into()],
            vec!["z".into(), 3.into(), 1.into()],
            vec!["q".into(), 4.into(), 0.into()],
        ])
        .await
        .unwrap();
    photos
        .perform_all(vec![
            vec!["a".into(), "x".into()],
            vec!["b".into(), "y".into()],
            vec!["c".into(), "z".into()],
            vec!["d".into(), "q".into()],
        ])
        .await
        .unwrap();

    let mut private = g
        .view("private_photos")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let mut public = g
        .view("public_photos")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    sleep().await;

    assert_eq!(get!(private, public, 1, "x").len(), 1);
    assert_eq!(get!(private, public, 1, "y").len(), 1);
    assert_eq!(get!(private, public, 1, "z").len(), 1);
    assert_eq!(get!(private, public, 1, "q").len(), 0);

    assert_eq!(get!(private, public, 2, "x").len(), 1);
    assert_eq!(get!(private, public, 2, "y").len(), 1);
    assert_eq!(get!(private, public, 2, "z").len(), 1);
    assert_eq!(get!(private, public, 2, "q").len(), 0);

    assert_eq!(get!(private, public, 3, "x").len(), 1);
    assert_eq!(get!(private, public, 3, "y").len(), 0);
    assert_eq!(get!(private, public, 3, "z").len(), 1);
    assert_eq!(get!(private, public, 3, "q").len(), 0);

    assert_eq!(get!(private, public, 4, "x").len(), 0);
    assert_eq!(get!(private, public, 4, "y").len(), 0);
    assert_eq!(get!(private, public, 4, "z").len(), 1);
    assert_eq!(get!(private, public, 4, "q").len(), 1);

    shutdown_tx.shutdown().await;
}

// FIXME: The test is disabled because UNION views do not deduplicate results as they should.
#[ignore]
#[tokio::test(flavor = "multi_thread")]
async fn union_basic() {
    use itertools::sorted;

    // Add multiples of 2 to 'twos' and multiples of 3 to 'threes'.

    let (mut g, shutdown_tx) = start_simple_unsharded("union_basic").await;
    let sql = vec![
        "CREATE TABLE twos (id INTEGER PRIMARY KEY);",
        "CREATE TABLE threes (id INTEGER PRIMARY KEY);",
        "CREATE VIEW twos_union_threes AS (SELECT id FROM twos) UNION ALL (SELECT id FROM threes);",
        "CREATE CACHE `query` FROM SELECT id FROM twos_union_threes;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut twos = g.table("twos").await.unwrap();
    twos.insert_many((0..10).filter(|i: &i32| i % 2 == 0).map(|i| vec![i.into()]))
        .await
        .unwrap();

    let mut threes = g.table("threes").await.unwrap();
    threes
        .insert_many((0..10).filter(|i: &i32| i % 3 == 0).map(|i| vec![i.into()]))
        .await
        .unwrap();

    sleep().await;

    // Check that a UNION query returns deduplicated results. (Each number appearing in either
    // 'twos' or 'threes' appears just once.)
    let mut query = g.view("query").await.unwrap().into_reader_handle().unwrap();
    let result_ids: Vec<i32> = sorted(
        query
            .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec()
            .iter()
            .map(|r| get_col!(query, r, "id", i32)),
    )
    .collect();
    let expected_ids: Vec<i32> = (0..10).filter(|i: &i32| i % 2 == 0 || i % 3 == 0).collect();
    assert_eq!(result_ids, expected_ids);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn union_all_basic() {
    use itertools::sorted;

    // Add multiples of 2 to 'twos' and multiples of 3 to 'threes'.

    let (mut g, shutdown_tx) = start_simple_unsharded("union_all_basic").await;
    let sql = vec![
        "CREATE TABLE twos (id INTEGER PRIMARY KEY);",
        "CREATE TABLE threes (id INTEGER PRIMARY KEY);",
        "CREATE VIEW twos_union_threes AS (SELECT id FROM twos) UNION ALL (SELECT id FROM threes);",
        "CREATE CACHE `query` FROM SELECT id FROM twos_union_threes;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut twos = g.table("twos").await.unwrap();
    twos.insert_many((0..10).filter(|i: &i32| i % 2 == 0).map(|i| vec![i.into()]))
        .await
        .unwrap();

    let mut threes = g.table("threes").await.unwrap();
    threes
        .insert_many((0..10).filter(|i: &i32| i % 3 == 0).map(|i| vec![i.into()]))
        .await
        .unwrap();

    sleep().await;

    // Check that a UNION ALL query includes duplicate results. (Every entry from 'twos' and
    // 'threes' appear once.)
    let mut query = g.view("query").await.unwrap().into_reader_handle().unwrap();
    let result_ids: Vec<i32> = sorted(
        query
            .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec()
            .iter()
            .map(|r| get_col!(query, r, "id", i32)),
    )
    .collect();
    let expected_ids: Vec<i32> = sorted(
        (0..10)
            .filter(|i| i % 2 == 0)
            .chain((0..10).filter(|i| i % 3 == 0)),
    )
    .collect();
    assert_eq!(result_ids, expected_ids);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn between() {
    let (mut g, shutdown_tx) = start_simple_unsharded("between_query").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE things (bigness INT);"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["CREATE CACHE `between` FROM SELECT bigness FROM things WHERE bigness BETWEEN 3 and 5;"], Dialect::DEFAULT_MYSQL)
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut things = g.table("things").await.unwrap();

    for i in 1..10 {
        things.insert(vec![i.into()]).await.unwrap();
    }

    let mut between_query = g
        .view("between")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    sleep().await;

    let expected: Vec<Vec<DfValue>> = (3..6).map(|i| vec![DfValue::from(i)]).collect();
    let res = between_query
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let rows: Vec<Vec<DfValue>> = res.into();
    assert_eq!(rows, expected);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn between_parameterized() {
    let (mut g, shutdown_tx) = start_simple_unsharded("between_parameterized").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE things (bigness INT);"],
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
                vec!["CREATE CACHE q FROM SELECT bigness FROM things WHERE bigness BETWEEN $1 and $2;"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut things = g.table("things").await.unwrap();

    for i in 1..10 {
        things.insert(vec![i.into()]).await.unwrap();
    }

    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());

    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();
    assert_eq!(q.key_map(), &[(ViewPlaceholder::Between(1, 2), 0)]);

    let expected: Vec<Vec<DfValue>> = (3..6).map(|i| vec![DfValue::from(i)]).collect();
    let rows = q
        .multi_lookup(
            vec![KeyComparison::from_range(
                &(vec1![DfValue::from(3)]..=vec1![DfValue::from(5)]),
            )],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap()
        .into_vec();
    assert_eq!(rows, expected);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn topk_updates() {
    let (mut g, shutdown_tx) = start_simple_unsharded("things").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE posts (id INTEGER PRIMARY KEY, number INTEGER);",
                    "CREATE CACHE top_posts FROM
                     SELECT * FROM posts ORDER BY number LIMIT 3;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut posts = g.table("posts").await.unwrap();
    let mut top_posts = g
        .view("top_posts")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    posts
        .insert_many((1..10).map(|i| vec![i.into(), i.into()]))
        .await
        .unwrap();

    sleep().await;

    let res = top_posts
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let mut rows: Vec<Vec<DfValue>> = res.into();
    rows.sort();
    assert_eq!(
        rows,
        (1..=3)
            .map(|i| vec![i.into(), i.into()])
            .collect::<Vec<_>>()
    );

    posts.delete(vec![1.into()]).await.unwrap();

    sleep().await;

    let res = top_posts
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let mut rows: Vec<Vec<DfValue>> = res.into();
    rows.sort();
    assert_eq!(
        rows,
        (2..=4)
            .map(|i| vec![i.into(), i.into()])
            .collect::<Vec<_>>()
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn topk_with_join_aggregate_order_by() {
    let (mut g, shutdown_tx) = start_simple_unsharded("topk_with_join_aggregate_order_by").await;
    g.extend_recipe(
        ChangeList::from_strings(
            vec![
                "CREATE TABLE dept_emp (dept_no INTEGER, emp_id INTEGER);",
                "CREATE TABLE departments (dept_no INTEGER, dept_name TEXT);",
                "CREATE CACHE top_depts FROM
                 SELECT departments.dept_name, count(*) AS employee_count
                 FROM dept_emp
                 JOIN departments ON (dept_emp.dept_no = departments.dept_no)
                 GROUP BY dept_emp.dept_no
                 ORDER BY employee_count DESC
                 LIMIT 3;",
            ],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let mut dept_emp = g.table("dept_emp").await.unwrap();
    let mut departments = g.table("departments").await.unwrap();
    let mut top_depts = g
        .view("top_depts")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    // Create 5 departments
    departments
        .insert_many((1..=5).map(|i| vec![i.into(), format!("Dept{}", i).into()]))
        .await
        .unwrap();

    // dept 1 has 5 employees, dept 2 has 3, dept 3 has 2,
    // dept 4 has 4, dept 5 has 1
    dept_emp
        .insert_many(
            [
                (1, 1),
                (1, 2),
                (1, 3),
                (1, 4),
                (1, 5),
                (2, 1),
                (2, 2),
                (2, 3),
                (3, 1),
                (3, 2),
                (4, 1),
                (4, 2),
                (4, 3),
                (4, 4),
                (5, 1),
            ]
            .map(|(d, e)| vec![d.into(), e.into()]),
        )
        .await
        .unwrap();

    sleep().await;

    eventually!(
        run_test: {
            top_depts.lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |rows| {
            assert_eq!(
                rows.len(),
                3,
                "Expected 3 rows due to LIMIT 3, but got {}: {:?}",
                rows.len(),
                rows
            );
            // Verify the correct top-3 departments by employee count: 5, 4, 3
            let counts: Vec<i64> = rows
                .iter()
                .map(|r| f64::try_from(&r[1]).unwrap() as i64)
                .collect();
            assert_eq!(counts, vec![5, 4, 3]);
        }
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn topk_non_grouped_select_column() {
    // Tests that TopK correctly limits results when a non-GROUP-BY column
    // appears in SELECT (MySQL non-strict GROUP BY behavior).
    // Without the add_column fix, pull_all_required_columns pushes
    // the non-grouped column into TopK's group_by, fracturing the
    // single global group and preventing proper LIMIT filtering.
    let (mut g, shutdown_tx) = start_simple_unsharded("topk_non_grouped_select_column").await;
    g.extend_recipe(
        ChangeList::from_strings(
            vec![
                "CREATE TABLE products (category INT, name TEXT, price INT);",
                "CREATE CACHE top_categories FROM
                 SELECT name, SUM(price) AS total
                 FROM products
                 GROUP BY category
                 ORDER BY total DESC
                 LIMIT 3;",
            ],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let mut products = g.table("products").await.unwrap();
    let mut top_categories = g
        .view("top_categories")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    // 5 categories with different totals:
    //   category 1: 10+20 = 30
    //   category 2: 5+15  = 20
    //   category 3: 30+25 = 55
    //   category 4: 1+2   = 3
    //   category 5: 100   = 100
    products
        .insert_many(
            [
                (1, "a", 10),
                (1, "b", 20),
                (2, "c", 5),
                (2, "d", 15),
                (3, "e", 30),
                (3, "f", 25),
                (4, "g", 1),
                (4, "h", 2),
                (5, "i", 100),
            ]
            .map(|(cat, name, price)| vec![cat.into(), DfValue::from(name), price.into()]),
        )
        .await
        .unwrap();

    sleep().await;

    eventually!(
        run_test: {
            top_categories.lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |rows| {
            assert_eq!(
                rows.len(),
                3,
                "Expected 3 rows due to LIMIT 3, but got {}: {:?}",
                rows.len(),
                rows
            );
            // The non-GROUP-BY column "name" gets added to the Aggregate's
            // group_by by pull_all_required_columns, so the aggregate groups
            // by (category, name) producing per-row sums. TopK correctly
            // limits to 3 from 9 groups.
            let totals: Vec<i64> = rows
                .iter()
                .map(|r| f64::try_from(&r[1]).unwrap() as i64)
                .collect();
            assert_eq!(totals, vec![100, 30, 25]);
        }
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_pagination() {
    let (mut g, shutdown_tx) = start_simple_unsharded("simple_pagination").await;
    let sql = vec![
        "CREATE TABLE t (x int, y text);",
        "CREATE CACHE q FROM SELECT x, y FROM t WHERE y = $1 ORDER BY x ASC LIMIT 3 OFFSET $2;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());

    let mut t = g.table("t").await.unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1), DfValue::from("a")],
        vec![DfValue::from(2), DfValue::from("a")],
        vec![DfValue::from(3), DfValue::from("a")],
        vec![DfValue::from(4), DfValue::from("a")],
        vec![DfValue::from(5), DfValue::from("a")],
        vec![DfValue::from(6), DfValue::from("a")],
        vec![DfValue::from(1), DfValue::from("b")],
        vec![DfValue::from(2), DfValue::from("b")],
        vec![DfValue::from(3), DfValue::from("b")],
    ])
    .await
    .unwrap();

    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();
    assert_eq!(
        q.key_map(),
        &[
            (ViewPlaceholder::OneToOne(1, ast::BinaryOperator::Equal), 1),
            (
                ViewPlaceholder::PageNumber {
                    offset_placeholder: 2,
                    limit: 3
                },
                2
            )
        ]
    );

    let mut a_page1: Vec<Vec<DfValue>> = q
        .lookup(
            &[
                TinyText::try_new("a", Collation::Utf8AiCi).unwrap().into(),
                0.into(),
            ],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap()
        .into();
    a_page1.sort();
    assert_eq!(
        a_page1,
        vec![
            vec![DfValue::from(1), DfValue::from("a")],
            vec![DfValue::from(2), DfValue::from("a")],
            vec![DfValue::from(3), DfValue::from("a")],
        ]
    );

    let mut a_page2: Vec<Vec<DfValue>> = q
        .lookup(
            &[
                TinyText::try_new("a", Collation::Utf8AiCi).unwrap().into(),
                1.into(),
            ],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap()
        .into();
    a_page2.sort();
    assert_eq!(
        a_page2,
        vec![
            vec![DfValue::from(4), DfValue::from("a")],
            vec![DfValue::from(5), DfValue::from("a")],
            vec![DfValue::from(6), DfValue::from("a")],
        ]
    );

    let mut b_page1: Vec<Vec<DfValue>> = q
        .lookup(
            &[
                TinyText::try_new("b", Collation::Utf8AiCi).unwrap().into(),
                0.into(),
            ],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap()
        .into();
    b_page1.sort();
    assert_eq!(
        b_page1,
        vec![
            vec![DfValue::from(1), DfValue::from("b")],
            vec![DfValue::from(2), DfValue::from("b")],
            vec![DfValue::from(3), DfValue::from("b")],
        ]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn correct_nested_view_schema() {
    let r_txt = vec![
        "CREATE TABLE votes (story int, user int)",
        "CREATE TABLE stories (id int, content text)",
        "CREATE CACHE swvc FROM
            SELECT stories.id, stories.content, COUNT(votes.user) AS vc
                FROM stories
                JOIN votes ON (stories.id = votes.story)
                WHERE stories.id = ? GROUP BY votes.story;",
    ];

    let mut b = builder_for_tests();
    // need to disable partial due to lack of support for key subsumption (#99)
    b.disable_partial();
    let (mut g, shutdown_tx) = b.start_local().await.unwrap();
    eventually! {
        g.extend_recipe(ChangeList::from_strings(r_txt.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let q = g.view("swvc").await.unwrap().into_reader_handle().unwrap();

    let expected_schema = vec![
        ("swvc.id".into(), DfType::Int),
        ("swvc.content".into(), DfType::Text(Collation::Utf8AiCi)),
        ("swvc.vc".into(), DfType::BigInt),
    ];
    assert_eq!(
        q.schema()
            .unwrap()
            .schema(SchemaType::ProjectedSchema)
            .iter()
            .map(|cs| (cs.column.clone(), cs.column_type.clone()))
            .collect::<Vec<_>>(),
        expected_schema
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn join_column_projection() {
    let (mut g, shutdown_tx) = start_simple_unsharded("join_column_projection").await;

    // NOTE u_id causes panic in stories_authors_explicit; stories_authors_tables_star also paics
    let sql = vec![
        "CREATE TABLE stories (s_id int, author_id int, s_name text, content text);",
        "CREATE TABLE users (u_id int, u_name text, email text);",
        "CREATE CACHE stories_authors_explicit FROM SELECT s_id, author_id, s_name, content, u_id, u_name, email FROM stories JOIN users ON (stories.author_id = users.u_id);",
        "CREATE CACHE stories_authors_tables_star FROM SELECT stories.*, users.* FROM stories JOIN users ON (stories.author_id = users.u_id);",
        "CREATE CACHE stories_authors_star FROM SELECT * FROM stories JOIN users ON (stories.author_id = users.u_id);"
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let query = g
        .view("stories_authors_explicit")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    assert_eq!(
        query.columns(),
        vec![
            "s_id",
            "author_id",
            "s_name",
            "content",
            "u_id",
            "u_name",
            "email",
        ]
    );

    let query = g
        .view("stories_authors_tables_star")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    assert_eq!(
        query.columns(),
        vec![
            "s_id",
            "author_id",
            "s_name",
            "content",
            "u_id",
            "u_name",
            "email",
        ]
    );

    let query = g
        .view("stories_authors_star")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    assert_eq!(
        query.columns(),
        vec![
            "s_id",
            "author_id",
            "s_name",
            "content",
            "u_id",
            "u_name",
            "email",
        ]
    );

    shutdown_tx.shutdown().await;
}

// FIXME: The test is disabled because aliasing the result columns with names reused from other
// columns causes incorrect results to be returned. (See above 'join_param_results' test for
// correct behavior in the no-param case, when column names are not reused.)
#[tokio::test(flavor = "multi_thread")]
async fn test_join_with_reused_column_name() {
    let (mut g, shutdown_tx) = start_simple_unsharded("test_join_with_reused_column_name").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE votes (story int, user int);",
                    "CREATE TABLE recs (story int, other int);",
                    "CREATE CACHE all_user_recs FROM SELECT votes.user as user, recs.other as story
                         FROM votes
                         JOIN recs ON (votes.story = recs.story);",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut votes = g.table("votes").await.unwrap();
    votes.insert(vec![1i32.into(), 1i32.into()]).await.unwrap();
    votes.insert(vec![2i32.into(), 1i32.into()]).await.unwrap();
    votes.insert(vec![3i32.into(), 1i32.into()]).await.unwrap();
    votes.insert(vec![2i32.into(), 2i32.into()]).await.unwrap();
    votes.insert(vec![3i32.into(), 3i32.into()]).await.unwrap();
    let mut recs = g.table("recs").await.unwrap();
    recs.insert(vec![1i32.into(), 1i32.into()]).await.unwrap();
    recs.insert(vec![2i32.into(), 1i32.into()]).await.unwrap();
    recs.insert(vec![3i32.into(), 1i32.into()]).await.unwrap();
    recs.insert(vec![2i32.into(), 2i32.into()]).await.unwrap();
    recs.insert(vec![3i32.into(), 3i32.into()]).await.unwrap();

    // Check 'all_user_recs' results.
    let mut query = g
        .view("all_user_recs")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let results: Vec<(i32, i32)> = query
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .iter()
        .map(|r| {
            (
                get_col!(query, r, "user", i32),
                get_col!(query, r, "story", i32),
            )
        })
        .sorted()
        .collect();
    let expected = vec![
        (1, 1),
        (1, 1),
        (1, 1),
        (1, 2),
        (1, 3),
        (2, 1),
        (2, 2),
        (3, 1),
        (3, 3),
    ];
    assert_eq!(results, expected);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_join_with_reused_column_name_with_param() {
    let (mut g, shutdown_tx) = start_simple_unsharded("test_join_with_reused_column_name").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE votes (story int, user int);",
                    "CREATE TABLE recs (story int, other int);",
                    "CREATE CACHE user_recs FROM SELECT votes.user as user, recs.other as story
                         FROM votes
                         JOIN recs ON (votes.story = recs.story) WHERE votes.user = ?;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut votes = g.table("votes").await.unwrap();
    votes.insert(vec![1i32.into(), 1i32.into()]).await.unwrap();
    votes.insert(vec![2i32.into(), 1i32.into()]).await.unwrap();
    votes.insert(vec![3i32.into(), 1i32.into()]).await.unwrap();
    votes.insert(vec![2i32.into(), 2i32.into()]).await.unwrap();
    votes.insert(vec![3i32.into(), 3i32.into()]).await.unwrap();
    let mut recs = g.table("recs").await.unwrap();
    recs.insert(vec![1i32.into(), 1i32.into()]).await.unwrap();
    recs.insert(vec![2i32.into(), 1i32.into()]).await.unwrap();
    recs.insert(vec![3i32.into(), 1i32.into()]).await.unwrap();
    recs.insert(vec![2i32.into(), 2i32.into()]).await.unwrap();
    recs.insert(vec![3i32.into(), 3i32.into()]).await.unwrap();

    // Check 'user_recs' results.
    let mut query = g
        .view("user_recs")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let results: Vec<(i32, i32)> = query
        .lookup(&[1i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .iter()
        .map(|r| {
            (
                get_col!(query, r, "user", i32),
                get_col!(query, r, "story", i32),
            )
        })
        .sorted()
        .collect();
    let expected = vec![(1, 1), (1, 1), (1, 1), (1, 2), (1, 3)];
    assert_eq!(results, expected);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore] // ENG-411
async fn self_join_basic() {
    let (mut g, shutdown_tx) = start_simple_unsharded("self_join_basic").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE votes (story int, user int);",
                    "CREATE VIEW like_minded AS SELECT v1.user, v2.user AS agreer
                         FROM votes v1
                         JOIN votes v2 ON (v1.story = v2.story);",
                    "CREATE CACHE follow_on FROM SELECT user, agreer FROM like_minded;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut votes = g.table("votes").await.unwrap();
    votes.insert(vec![1i32.into(), 1i32.into()]).await.unwrap();
    votes.insert(vec![2i32.into(), 1i32.into()]).await.unwrap();
    votes.insert(vec![3i32.into(), 1i32.into()]).await.unwrap();
    votes.insert(vec![2i32.into(), 2i32.into()]).await.unwrap();
    votes.insert(vec![3i32.into(), 3i32.into()]).await.unwrap();

    let expected = vec![
        (1, 1),
        (1, 1),
        (1, 1),
        (1, 2),
        (1, 3),
        (2, 1),
        (2, 2),
        (3, 1),
        (3, 3),
    ];

    // Check follow_on

    let mut query = g
        .view("follow_on")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    assert_eq!(query.columns(), vec!["user", "agreer"]);
    let results: Vec<(i32, i32)> = query
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .iter()
        .map(|r| {
            (
                get_col!(query, r, "user", i32),
                get_col!(query, r, "agreer", i32),
            )
        })
        .sorted()
        .collect();
    assert_eq!(results, expected);

    shutdown_tx.shutdown().await;
}

/// A write to a test table whose first column is its primary key.
#[derive(Clone, Debug)]
enum TableWrite {
    Insert(&'static str, Vec<i32>),
    /// Replaces the row with the new row's key.
    Update(&'static str, Vec<i32>),
    Delete(&'static str, i32),
}

/// Each test table's rows by primary key.
type TableRows = BTreeMap<&'static str, BTreeMap<i32, Vec<i32>>>;

fn table_rows<'a>(tables: &'a TableRows, table: &str) -> Vec<&'a [i32]> {
    tables
        .get(table)
        .into_iter()
        .flat_map(|rows| rows.values().map(Vec::as_slice))
        .collect()
}

fn int_row(values: &[i32]) -> Vec<DfValue> {
    values.iter().map(|&v| DfValue::from(v)).collect()
}

/// A cache read at one key and compared on the named columns.
struct CacheRead {
    cache: &'static str,
    key: Vec<DfValue>,
    columns: &'static [&'static str],
}

impl CacheRead {
    fn at(cache: &'static str, key: i32, columns: &'static [&'static str]) -> Self {
        Self {
            cache,
            key: vec![key.into()],
            columns,
        }
    }
}

async fn cache_rows(g: &mut crate::Handle, read: &CacheRead) -> Vec<Vec<DfValue>> {
    let mut view = g
        .view(read.cache)
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let positions = read
        .columns
        .iter()
        .map(|c| view.columns().iter().position(|f| f == *c).unwrap())
        .collect::<Vec<_>>();
    let mut rows = view
        .lookup(&read.key, Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .into_iter()
        .map(|row| positions.iter().map(|&i| row[i].clone()).collect())
        .collect::<Vec<Vec<DfValue>>>();
    rows.sort();
    rows
}

/// The one partially materialized node of `cache` whose description starts with `prefix`.
async fn partial_node(g: &mut crate::Handle, cache: &str, prefix: &str) -> NodeIndex {
    let nodes = g
        .materialization_info_for_cache(cache.into())
        .await
        .unwrap();
    nodes
        .iter()
        .filter(|m| m.partial && m.node_description.starts_with(prefix))
        .exactly_one()
        .unwrap_or_else(|_| panic!("expected one partial {prefix} node in {nodes:#?}"))
        .node_index
}

/// Applies `writes` in order and, after each, requires every read to hold exactly the rows
/// `recompute` derives from the tables' rows at that point. The reads repeat once the dataflow
/// settles after the last write, so a late duplicate or retraction fails them too.
async fn assert_reads_match_recomputation(
    g: &mut crate::Handle,
    reads: &[CacheRead],
    writes: &[TableWrite],
    recompute: impl Fn(&CacheRead, &TableRows) -> Vec<Vec<DfValue>>,
) {
    let mut tables = TableRows::new();
    let mut handles = HashMap::new();
    let expected = |tables: &TableRows, read: &CacheRead| {
        let mut rows = recompute(read, tables);
        rows.sort();
        rows
    };
    for write in writes {
        let (TableWrite::Insert(name, _)
        | TableWrite::Update(name, _)
        | TableWrite::Delete(name, _)) = write;
        if !handles.contains_key(name) {
            handles.insert(*name, g.table(*name).await.unwrap());
        }
        let table = handles.get_mut(name).unwrap();
        let rows = tables.entry(*name).or_default();
        match write {
            TableWrite::Insert(_, row) => {
                table.insert(int_row(row)).await.unwrap();
                rows.insert(row[0], row.clone());
            }
            TableWrite::Update(_, row) => {
                let set = row
                    .iter()
                    .enumerate()
                    .skip(1)
                    .map(|(i, &v)| (i, Modification::Set(v.into())));
                table.update(vec![row[0].into()], set).await.unwrap();
                rows.insert(row[0], row.clone());
            }
            TableWrite::Delete(_, id) => {
                table.delete(vec![(*id).into()]).await.unwrap();
                rows.remove(id);
            }
        }
        for read in reads {
            let want = expected(&tables, read);
            eventually!(
                attempts: 100,
                sleep: Duration::from_millis(50),
                run_test: { cache_rows(g, read).await },
                then_assert: |rows| assert_eq!(
                    rows, want,
                    "{} at {:?} after {write:?}", read.cache, read.key
                )
            );
        }
    }
    sleep().await;
    for read in reads {
        assert_eq!(
            cache_rows(g, read).await,
            expected(&tables, read),
            "{} at {:?} once settled",
            read.cache,
            read.key
        );
    }
}

/// A LEFT join keyed on its left input, whose right input is a partially materialized COUNT: a
/// right arrival that empties a key swaps the left rows' match for their NULL extension, and one
/// that fills it again swaps it back.
#[tokio::test(flavor = "multi_thread")]
async fn left_join_over_a_partial_right_input_extends_rows_whose_key_empties() {
    let (mut g, shutdown_tx) = start_simple_unsharded(
        "left_join_over_a_partial_right_input_extends_rows_whose_key_empties",
    )
    .await;
    g.extend_recipe(
        ChangeList::from_strings(
            vec![
                "CREATE TABLE a (id int PRIMARY KEY, g int, x int)",
                "CREATE TABLE b (id int PRIMARY KEY, y int)",
                "CREATE CACHE qg FROM SELECT a.id AS aid, bc.c AS c FROM a LEFT JOIN \
                 (SELECT y, count(*) AS c FROM b GROUP BY y) bc ON a.x = bc.y WHERE a.g = ?",
            ],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let reads = [CacheRead::at("qg", 1, &["aid", "c"])];
    let writes = [
        TableWrite::Insert("a", vec![1, 1, 2]),
        TableWrite::Insert("b", vec![3, 2]),
        TableWrite::Insert("b", vec![4, 2]),
        TableWrite::Delete("b", 3),
        TableWrite::Delete("b", 4),
        TableWrite::Insert("b", vec![5, 2]),
        TableWrite::Insert("a", vec![2, 1, 3]),
        TableWrite::Update("b", vec![5, 3]),
    ];
    assert_reads_match_recomputation(&mut g, &reads, &writes, |_, tables| {
        let b = table_rows(tables, "b");
        table_rows(tables, "a")
            .iter()
            .filter(|a| a[1] == 1)
            .map(|a| match b.iter().filter(|b| b[1] == a[2]).count() {
                0 => vec![DfValue::from(a[0]), DfValue::None],
                c => vec![DfValue::from(a[0]), DfValue::from(c as i64)],
            })
            .collect()
    })
    .await;
    shutdown_tx.shutdown().await;
}

/// Caches `query`, which joins `a` with a COUNT over `c`, then evicts a cached row's join key from
/// the COUNT, as memory pressure can, while the cache keeps the row. A later write under that key
/// must change the row's count in the cache, read on `columns` at `a.g = 1`.
async fn write_under_a_key_a_join_input_evicted_reaches_the_cache_of(
    name: &str,
    query: &str,
    columns: &'static [&'static str],
) {
    let (mut g, shutdown_tx) = start_simple_unsharded(name).await;
    g.extend_recipe(
        ChangeList::from_strings(
            vec![
                "CREATE TABLE a (id int PRIMARY KEY, g int, x int)".to_owned(),
                "CREATE TABLE c (id int PRIMARY KEY, y int)".to_owned(),
                format!("CREATE CACHE q FROM {query}"),
            ],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let (mut a, mut c) = (g.table("a").await.unwrap(), g.table("c").await.unwrap());
    a.insert(int_row(&[1, 1, 5])).await.unwrap();
    c.insert(int_row(&[1, 5])).await.unwrap();
    let read = CacheRead::at("q", 1, columns);
    eventually!(
        run_test: { cache_rows(&mut g, &read).await },
        then_assert: |rows| assert_eq!(rows, vec![int_row(&[1, 1])])
    );

    let count = partial_node(&mut g, "q", "|*|").await;
    assert!(g.evict_key(count, vec![5.into()]).await.unwrap());
    c.insert(int_row(&[2, 5])).await.unwrap();
    eventually!(
        run_test: { cache_rows(&mut g, &read).await },
        then_assert: |rows| assert_eq!(rows, vec![int_row(&[1, 2])])
    );
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn write_under_a_key_a_join_input_evicted_reaches_the_cache() {
    write_under_a_key_a_join_input_evicted_reaches_the_cache_of(
        "write_under_a_key_a_join_input_evicted_reaches_the_cache",
        "SELECT a.id AS aid, cc.n AS n FROM a \
         JOIN (SELECT y, count(*) AS n FROM c GROUP BY y) cc ON a.x = cc.y WHERE a.g = ?",
        &["aid", "n"],
    )
    .await;
}

/// The join reads the COUNT through the HAVING clause's filter.
#[tokio::test(flavor = "multi_thread")]
async fn write_under_a_key_a_join_input_evicted_reaches_the_cache_through_having() {
    write_under_a_key_a_join_input_evicted_reaches_the_cache_of(
        "write_under_a_key_a_join_input_evicted_reaches_the_cache_through_having",
        "SELECT a.id AS aid, cc.n AS n FROM a \
         JOIN (SELECT y, count(*) AS n FROM c GROUP BY y HAVING count(*) > 0) cc \
         ON a.x = cc.y WHERE a.g = ?",
        &["aid", "n"],
    )
    .await;
}

/// The join reads the COUNT through a projection that copies the join column twice, and joins on
/// the second copy.
#[tokio::test(flavor = "multi_thread")]
async fn write_under_a_key_a_join_input_evicted_reaches_the_cache_through_a_copied_column() {
    write_under_a_key_a_join_input_evicted_reaches_the_cache_of(
        "write_under_a_key_a_join_input_evicted_reaches_the_cache_through_a_copied_column",
        "SELECT a.id AS aid, cc.n AS n FROM a \
         JOIN (SELECT y AS z, count(*) AS n, y FROM c GROUP BY y) cc ON a.x = cc.y WHERE a.g = ?",
        &["aid", "n"],
    )
    .await;
}

/// The join's output is a partial state in the join's domain, which an aggregate reads.
#[tokio::test(flavor = "multi_thread")]
async fn write_under_a_key_a_join_input_evicted_reaches_the_cache_through_an_aggregate() {
    write_under_a_key_a_join_input_evicted_reaches_the_cache_of(
        "write_under_a_key_a_join_input_evicted_reaches_the_cache_through_an_aggregate",
        "SELECT a.g AS g, max(cc.n) AS s FROM a \
         JOIN (SELECT y, count(*) AS n FROM c GROUP BY y) cc ON a.x = cc.y \
         WHERE a.g = ? GROUP BY a.g",
        &["g", "s"],
    )
    .await;
}

/// A write that a join pairs with the other input's rows under a key that is a hole in that
/// input's join-key index reaches every entry keyed by its own columns with all of the key's
/// rows. `a JOIN b ON a.x = b.y` is cached on `b.id` and on `a.z`, and reads `a` through a partial
/// copy indexed on `z` and on `x`. Filling `z = 1` keeps `a`'s row 1, under `x = 1`, while its
/// row 2, under `x = 1` too, is dropped at both holes; `b`'s row 2 then arrives under the filled
/// `b.id = 2` and is paired with `a`'s rows under `x = 1`.
#[tokio::test(flavor = "multi_thread")]
async fn join_write_into_a_join_key_hole_pairs_every_row_of_the_key() {
    let (mut g, shutdown_tx) =
        start_simple_unsharded("join_write_into_a_join_key_hole_pairs_every_row_of_the_key").await;
    g.extend_recipe(
        ChangeList::from_strings(
            vec![
                "CREATE TABLE a (id int PRIMARY KEY, x int, z int)",
                "CREATE TABLE b (id int PRIMARY KEY, y int)",
                "CREATE VIEW v AS SELECT a.id AS aid, b.id AS bid, a.z AS az FROM a JOIN b \
                 ON a.x = b.y",
                "CREATE CACHE qb FROM SELECT aid, bid FROM v WHERE bid = ?",
                "CREATE CACHE qz FROM SELECT aid, bid FROM v WHERE az = ?",
            ],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let by_b = CacheRead::at("qb", 2, &["aid", "bid"]);
    let by_z = CacheRead::at("qz", 1, &["aid", "bid"]);
    for read in [&by_b, &by_z] {
        assert_eq!(cache_rows(&mut g, read).await, Vec::<Vec<DfValue>>::new());
    }

    let mut a = g.table("a").await.unwrap();
    for row in [[1, 1, 1], [2, 1, 2]] {
        a.insert(int_row(&row)).await.unwrap();
    }
    sleep().await;
    g.table("b")
        .await
        .unwrap()
        .insert(int_row(&[2, 1]))
        .await
        .unwrap();
    let want = vec![int_row(&[1, 2]), int_row(&[2, 2])];
    eventually!(
        run_test: { cache_rows(&mut g, &by_b).await },
        then_assert: |rows| assert_eq!(rows, want)
    );
    assert_eq!(cache_rows(&mut g, &by_z).await, vec![int_row(&[1, 2])]);
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn non_sql_materialized_range_query() {
    let (mut g, shutdown_tx) = {
        let mut builder = builder_for_tests();
        builder.disable_partial();
        builder.set_persistence(get_persistence_params("non_sql_materialized_range_query"));
        builder.start_local()
    }
    .await
    .unwrap();

    let a = g
        .migrate(|mig| {
            let a = mig.add_base(
                "a",
                make_columns(&["a", "b"]),
                Base::new().with_primary_key([0]),
            );
            mig.maintain_anonymous(a, &Index::btree_map(vec![0]));
            a
        })
        .await;

    let mut a = g.table_by_index(a).await.unwrap();
    let mut reader = g.view("a").await.unwrap().into_reader_handle().unwrap();
    a.insert_many((0i32..10).map(|n| vec![DfValue::from(n), DfValue::from(n)]))
        .await
        .unwrap();

    sleep().await;

    let res = reader
        .multi_lookup(
            vec![(vec1![DfValue::from(2)]..vec1![DfValue::from(5)]).into()],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap()
        .into_vec();

    assert_eq!(
        res,
        (2..5).map(|n| vec![n.into(), n.into()]).collect::<Vec<_>>()
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn non_sql_range_upquery() {
    let (mut g, shutdown_tx) = {
        let mut builder = builder_for_tests();
        builder.set_persistence(get_persistence_params("non_sql_range_upquery"));
        builder.start_local()
    }
    .await
    .unwrap();

    let a = g
        .migrate(|mig| {
            let a = mig.add_base(
                "a",
                make_columns(&["a", "b"]),
                Base::new().with_primary_key([0]),
            );
            mig.maintain_anonymous(a, &Index::btree_map(vec![0]));
            a
        })
        .await;

    let mut a = g.table_by_index(a).await.unwrap();
    let mut reader = g.view("a").await.unwrap().into_reader_handle().unwrap();
    a.insert_many((0i32..10).map(|n| vec![DfValue::from(n), DfValue::from(n)]))
        .await
        .unwrap();

    sleep().await;

    let res = reader
        .multi_lookup(
            vec![(vec1![DfValue::from(2)]..vec1![DfValue::from(5)]).into()],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap()
        .into_vec();

    assert_eq!(
        res,
        (2..5).map(|n| vec![n.into(), n.into()]).collect::<Vec<_>>()
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn range_upquery_after_point_queries() {
    let (mut g, shutdown_tx) = {
        let mut builder = builder_for_tests();
        builder.set_persistence(get_persistence_params("non_sql_range_upquery"));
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
                make_columns(&["a", "c"]),
                Base::new().with_primary_key([0]),
            );
            let join = mig.add_ingredient(
                "join",
                make_columns(&["a", "a_b", "b_c"]),
                Join::new(
                    a,
                    b,
                    JoinType::Inner,
                    vec![(0, 0)],
                    vec![(Side::Left, 0), (Side::Left, 1), (Side::Right, 1)],
                    true,
                    None,
                ),
            );

            mig.maintain(
                "btree_reader".into(),
                join,
                &Index::btree_map(vec![0]),
                Default::default(),
                Default::default(),
            );

            // each node can only have one reader, so add an identity node above the join for the
            // hash reader

            let hash_id = mig.add_ingredient(
                "hash_id",
                make_columns(&["a", "a_b", "a_c"]),
                Identity::new(join),
            );

            mig.maintain(
                "hash_reader".into(),
                hash_id,
                &Index::hash_map(vec![0]),
                Default::default(),
                Default::default(),
            );

            (a, b)
        })
        .await;

    let mut a = g.table_by_index(a).await.unwrap();
    let mut b = g.table_by_index(b).await.unwrap();
    let mut btree_reader = g
        .view("btree_reader")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let mut hash_reader = g
        .view("hash_reader")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    a.insert_many((0i32..10).map(|n| vec![DfValue::from(n), DfValue::from(n)]))
        .await
        .unwrap();
    b.insert_many((0i32..10).map(|n| vec![DfValue::from(n), DfValue::from(n * 10)]))
        .await
        .unwrap();

    sleep().await;

    // Do some point queries so we get keys covered by our range
    assert_eq!(
        &*hash_reader
            .lookup(&[3.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        &[vec![DfValue::from(3), DfValue::from(3), DfValue::from(30)]]
    );
    assert_eq!(
        &*hash_reader
            .lookup(&[3.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec(),
        &[vec![DfValue::from(3), DfValue::from(3), DfValue::from(30)]]
    );

    let res = btree_reader
        .multi_lookup(
            vec![(vec1![DfValue::from(2)]..vec1![DfValue::from(5)]).into()],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap()
        .into_vec();

    assert_eq!(
        res,
        (2..5)
            .map(|n| vec![n.into(), n.into(), (n * 10).into()])
            .collect::<Vec<_>>()
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn query_reuse_aliases() {
    let (mut g, shutdown_tx) = start_simple_unsharded("query_reuse_aliases").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (a INT, b INT);",
                    "CREATE CACHE q1 FROM SELECT * FROM t1 WHERE a != 1;",
                    "CREATE CACHE q2 FROM SELECT * FROM t1 WHERE a != 1;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    g.view("q1").await.unwrap();
    g.view("q2").await.unwrap();

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE CACHE q3 FROM SELECT * FROM t1 WHERE a != 1"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    g.view("q1").await.unwrap();
    g.view("q2").await.unwrap();
    g.view("q3").await.unwrap();

    // query rewriting means this ends up being identical to the above query, even though the source
    // is different - let's make sure that still aliases successfully.
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE CACHE q4 FROM SELECT * FROM t1 WHERE NOT (a = 1)"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    g.view("q1").await.unwrap();
    g.view("q2").await.unwrap();
    g.view("q3").await.unwrap();
    g.view("q4").await.unwrap();

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn same_table_columns_inequal() {
    let (mut g, shutdown_tx) = start_simple_unsharded("same_table_columns_inequal").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (a INT, b INT);",
                    "CREATE CACHE q FROM SELECT * FROM t1 WHERE t1.a != t1.b;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut t1 = g.table("t1").await.unwrap();
    t1.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(1i32)],
        vec![DfValue::from(2i32), DfValue::from(2i32)],
        vec![DfValue::from(1i32), DfValue::from(2i32)],
        vec![DfValue::from(2i32), DfValue::from(3i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();
    let res = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(
        res,
        vec![
            vec![DfValue::from(1i32), DfValue::from(2i32)],
            vec![DfValue::from(2i32), DfValue::from(3i32)],
        ]
    );

    shutdown_tx.shutdown().await;
}

// FIXME: The test is disabled due to panic when querying an aliased view.
#[ignore]
#[tokio::test(flavor = "multi_thread")]
async fn view_reuse_aliases() {
    let (mut g, shutdown_tx) = start_simple_unsharded("view_reuse_aliases").await;

    // NOTE q1 causes panic
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (a INT, b INT);",
                    "CREATE VIEW v1 AS SELECT * FROM t1 WHERE a != 1;",
                    "CREATE VIEW v2 AS SELECT * FROM t1 WHERE a != 1;",
                    "CREATE CACHE q1 FROM SELECT * FROM v1;",
                    "CREATE CACHE q2 FROM SELECT * FROM v2;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    g.view("v1").await.unwrap();
    g.view("v2").await.unwrap();
    g.view("q1").await.unwrap();
    g.view("q2").await.unwrap();

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn post_read_ilike() {
    readyset_tracing::init_test_logging();

    let (mut g, shutdown_tx) = {
        let mut builder = builder_for_tests();
        builder.disable_partial();
        builder.set_persistence(get_persistence_params("post_read_ilike"));
        builder.start_local()
    }
    .await
    .unwrap();

    let a = g
        .migrate(|mig| {
            let a = mig.add_base(
                "a",
                make_columns(&["a", "b"]),
                Base::new().with_primary_key([0]),
            );
            mig.maintain_anonymous_with_reader_processing(
                a,
                &Index::btree_map(vec![0]),
                ReaderProcessing::new(
                    Some(vec![(1, OrderType::OrderAscending, NullOrder::NullsFirst)]),
                    None,
                    None,
                    None,
                    None,
                    Default::default(),
                )
                .unwrap(),
            );
            a
        })
        .await;

    let mut a = g.table_by_index(a).await.unwrap();
    let mut reader = g.view("a").await.unwrap().into_reader_handle().unwrap();
    a.insert_many(vec![
        vec![DfValue::from("foo"), DfValue::from(1i32)],
        vec![DfValue::from("bar"), DfValue::from(2i32)],
        vec![DfValue::from("baz"), DfValue::from(3i32)],
        vec![DfValue::from("BAZ"), DfValue::from(4i32)],
        vec![
            DfValue::from("something else entirely"),
            DfValue::from(5i32),
        ],
    ])
    .await
    .unwrap();

    sleep().await;

    let res = reader
        .raw_lookup(ViewQuery {
            key_comparisons: vec![KeyComparison::Range((
                Bound::Excluded(vec1![DfValue::MIN]),
                Bound::Excluded(vec1![DfValue::MAX]),
            ))],
            filter: Some(DfExpr::Op {
                left: Box::new(DfExpr::Column {
                    index: 0,
                    ty: DfType::DEFAULT_TEXT,
                }),
                op: BinaryOperator::ILike,
                right: Box::new(DfExpr::Literal {
                    val: "%a%".into(),
                    ty: DfType::DEFAULT_TEXT,
                }),
                ty: DfType::Bool,
            }),
            limit: None,
            offset: None,
            post_lookup_plan: None,
            result_schema: None,
            dialect: Dialect::DEFAULT_MYSQL,
        })
        .await
        .unwrap()
        .into_vec();

    assert_eq!(
        res,
        vec![
            vec![DfValue::from("bar"), DfValue::from(2)],
            vec![DfValue::from("baz"), DfValue::from(3)],
            vec![DfValue::from("BAZ"), DfValue::from(4)],
        ]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cast_projection() {
    let (mut g, shutdown_tx) = start_simple_unsharded("cast").await;

    let sql = vec![
        "CREATE TABLE users (id int, created_at timestamp);",
        "CREATE CACHE user FROM SELECT id, CAST(created_at AS date) AS created_day FROM users WHERE id = ?;"
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut table = g.table("users").await.unwrap();
    table
        .insert(vec![
            1i32.into(),
            NaiveDate::from_ymd_opt(2020, 3, 16)
                .unwrap()
                .and_hms_opt(16, 40, 30)
                .into(),
        ])
        .await
        .unwrap();

    sleep().await;

    let mut view = g.view("user").await.unwrap().into_reader_handle().unwrap();

    let result = view
        .lookup(&[1i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .remove(0);

    assert_eq!(
        result,
        vec![
            DfValue::from(1),
            NaiveDate::from_ymd_opt(2020, 3, 16).into()
        ]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregate_expression() {
    let (mut g, shutdown_tx) = start_simple_unsharded("aggregate_expression").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t (string_num text);",
                    "CREATE CACHE q FROM SELECT max(cast(t.string_num as signed)) as max_num from t;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut t = g.table("t").await.unwrap();
    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();

    t.insert_many(vec![vec![DfValue::from("100")], vec![DfValue::from("5")]])
        .await
        .unwrap();

    sleep().await;

    let res = &q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .remove(0);

    assert_eq!(get_col!(q, res, "max_num"), &DfValue::from(100));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregate_missing_columns() {
    let (mut g, shutdown_tx) = start_simple_unsharded("aggregate_missing_columns").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["CREATE TABLE t (id INT);"], Dialect::DEFAULT_MYSQL).unwrap(),
        )
        .await
        .is_ok()
    };

    eventually! {
        let res = g
            .extend_recipe(
                ChangeList::from_strings(
                    vec!["CREATE CACHE q FROM SELECT max(idd) FROM t"],
                    Dialect::DEFAULT_MYSQL,
                )
                .unwrap(),
            )
            .await;
        res.is_err_and(|e| e.to_string().contains("idd"))
    };

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn post_join_filter() {
    let (mut g, shutdown_tx) = start_simple_unsharded("post_join_filter").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (id int, val_1 int);",
                    "CREATE TABLE t2 (id int, val_2 int);",
                    "CREATE CACHE q FROM
                         SELECT t1.id AS id_1, t1.val_1 AS val_1, t2.val_2 AS val_2
                         FROM t1
                         JOIN t2 ON t1.id = t2.id
                         WHERE t1.val_1 >= t2.val_2",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut t1 = g.table("t1").await.unwrap();
    let mut t2 = g.table("t2").await.unwrap();
    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();

    t1.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(1)],
        vec![DfValue::from(2), DfValue::from(2)],
        vec![DfValue::from(3), DfValue::from(3)],
        vec![DfValue::from(4), DfValue::from(4)],
    ])
    .await
    .unwrap();

    t2.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(1)],
        vec![DfValue::from(2), DfValue::from(1)],
        vec![DfValue::from(2), DfValue::from(5)],
        vec![DfValue::from(3), DfValue::from(5)],
    ])
    .await
    .unwrap();

    sleep().await;

    let mut res: Vec<_> = q
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into();
    res.sort();

    assert_eq!(
        res,
        vec![
            vec![1.into(), 1.into(), 1.into()],
            vec![2.into(), 2.into(), 1.into()],
        ]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
/// Tests the case where two tables have the same column name and those columns are
/// used in a post-join filter.
async fn duplicate_column_names() {
    let (mut g, shutdown_tx) = start_simple_unsharded("duplicate_column_names").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (id int, val int);",
                    "CREATE TABLE t2 (id int, val int);",
                    "CREATE CACHE q FROM
                         SELECT t1.id AS id_1, t1.val AS val_1, t2.val AS val_2
                         FROM t1
                         JOIN t2 ON t1.id = t2.id
                         WHERE t1.val >= t2.val",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut t1 = g.table("t1").await.unwrap();
    let mut t2 = g.table("t2").await.unwrap();
    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();

    t1.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(1)],
        vec![DfValue::from(2), DfValue::from(2)],
        vec![DfValue::from(3), DfValue::from(3)],
        vec![DfValue::from(4), DfValue::from(4)],
    ])
    .await
    .unwrap();

    t2.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(1)],
        vec![DfValue::from(2), DfValue::from(1)],
        vec![DfValue::from(2), DfValue::from(5)],
        vec![DfValue::from(3), DfValue::from(5)],
    ])
    .await
    .unwrap();

    sleep().await;

    let mut res: Vec<_> = q
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into();
    res.sort();

    assert_eq!(
        res,
        vec![
            vec![1.into(), 1.into(), 1.into()],
            vec![2.into(), 2.into(), 1.into()]
        ]
    );

    shutdown_tx.shutdown().await;
}
#[tokio::test(flavor = "multi_thread")]
async fn filter_on_expression() {
    let (mut g, shutdown_tx) = start_simple_unsharded("filter_on_expression").await;

    let sql = vec![
        "CREATE TABLE users (id int, birthday date);",
        "CREATE CACHE friday_babies FROM SELECT id FROM users WHERE dayofweek(birthday) = 6;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("users").await.unwrap();
    let mut q = g
        .view("friday_babies")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![
            DfValue::from(1),
            DfValue::from(NaiveDate::from_ymd_opt(1995, 6, 2).unwrap()),
        ],
        vec![
            DfValue::from(2),
            DfValue::from(NaiveDate::from_ymd_opt(2015, 5, 15).unwrap()),
        ],
    ])
    .await
    .unwrap();

    sleep().await;

    let res = &q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    assert_eq!(get_col!(q, res[0], "id"), &DfValue::from(1));

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn compound_join_key() {
    let (mut g, shutdown_tx) = start_simple_unsharded("compound_join_key").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (id_1 int, id_2 int, val_1 int);",
                    "CREATE TABLE t2 (id_1 int, id_2 int, val_2 int);",
                    "CREATE CACHE q FROM
                         SELECT t1.val_1, t2.val_2
                         FROM t1
                         JOIN t2
                             ON t1.id_1 = t2.id_1 AND t1.id_2 = t2.id_2;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut t1 = g.table("t1").await.unwrap();
    let mut t2 = g.table("t2").await.unwrap();
    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();

    t1.insert_many(vec![
        vec![
            DfValue::from(1i32),
            DfValue::from(2i32),
            DfValue::from(3i32),
        ],
        vec![
            DfValue::from(1i32),
            DfValue::from(3i32),
            DfValue::from(4i32),
        ],
        vec![
            DfValue::from(2i32),
            DfValue::from(3i32),
            DfValue::from(4i32),
        ],
        vec![
            DfValue::from(2i32),
            DfValue::from(4i32),
            DfValue::from(5i32),
        ],
    ])
    .await
    .unwrap();

    t2.insert_many(vec![
        vec![
            DfValue::from(1i32),
            DfValue::from(2i32),
            DfValue::from(33i32),
        ],
        vec![
            DfValue::from(1i32),
            DfValue::from(3i32),
            DfValue::from(44i32),
        ],
        vec![
            DfValue::from(1i32),
            DfValue::from(4i32),
            DfValue::from(123i32),
        ],
        vec![
            DfValue::from(2i32),
            DfValue::from(3i32),
            DfValue::from(44i32),
        ],
        vec![
            DfValue::from(2i32),
            DfValue::from(5i32),
            DfValue::from(123i32),
        ],
    ])
    .await
    .unwrap();

    sleep().await;

    let res = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_iter()
        .map(|r| (get_col!(q, r, "val_1", i32), get_col!(q, r, "val_2", i32)))
        .sorted()
        .collect::<Vec<(i32, i32)>>();

    assert_eq!(res, vec![(3, 33), (4, 44), (4, 44)]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn left_join_null() {
    let (mut g, shutdown_tx) = start_simple_unsharded("left_join_null").await;

    let sql = vec![
        "CREATE TABLE jim (id int, a int);",
        "CREATE TABLE bob (id int);",
        "CREATE CACHE funky FROM SELECT * FROM jim LEFT JOIN bob ON jim.id = bob.id WHERE bob.id IS NULL;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("jim").await.unwrap();
    let mut t2 = g.table("bob").await.unwrap();
    let mut q = g.view("funky").await.unwrap().into_reader_handle().unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(2)],
        vec![DfValue::from(3), DfValue::from(6)],
        vec![DfValue::from(4), DfValue::from(6)],
    ])
    .await
    .unwrap();
    t2.insert_many(vec![vec![DfValue::from(3)]]).await.unwrap();

    sleep().await;

    let num_res = q
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_iter()
        .count();
    assert_eq!(num_res, 2);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn overlapping_indices() {
    let (mut g, shutdown_tx) = start_simple_unsharded("overlapping_indices").await;

    // this creates an aggregation operator indexing on [0, 1], and then a TopK child on [1]
    let sql = vec![
        "CREATE TABLE test (id int, a int, b int);",
        "CREATE CACHE overlapping FROM SELECT SUM(a) as s, id FROM test WHERE b = ? GROUP BY id ORDER BY id LIMIT 2;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("overlapping")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(1), DfValue::from(1)],
        vec![DfValue::from(2), DfValue::from(2), DfValue::from(1)],
        vec![DfValue::from(3), DfValue::from(3), DfValue::from(1)],
        vec![DfValue::from(4), DfValue::from(4), DfValue::from(2)],
        vec![DfValue::from(5), DfValue::from(5), DfValue::from(2)],
        vec![DfValue::from(6), DfValue::from(6), DfValue::from(3)],
        vec![DfValue::from(6), DfValue::from(14), DfValue::from(3)],
        vec![DfValue::from(7), DfValue::from(7), DfValue::from(3)],
        vec![DfValue::from(8), DfValue::from(8), DfValue::from(3)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[3i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| {
            (
                get_col!(q, r, "s", Decimal).try_into().unwrap(),
                get_col!(q, r, "id", i32),
            )
        })
        .sorted()
        .collect::<Vec<(i32, i32)>>();

    assert_eq!(res, vec![(7, 7), (20, 6)]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregate_after_filter_non_equality() {
    let (mut g, shutdown_tx) = start_simple_unsharded("aggregate_after_filter_non_equality").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE test (number int, value int);",
                    "CREATE CACHE filteragg FROM SELECT sum(value) AS s FROM test WHERE number > 2;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("filteragg")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(1i32)],
        vec![DfValue::from(2i32), DfValue::from(4i32)],
        vec![DfValue::from(3i32), DfValue::from(5i32)],
        vec![DfValue::from(4i32), DfValue::from(7i32)],
        vec![DfValue::from(5i32), DfValue::from(1i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let res = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec()
        .iter()
        .map(|r| get_col!(q, r, "s", Decimal).try_into().unwrap())
        .collect::<Vec<i32>>();

    assert_eq!(res, vec![13]);

    shutdown_tx.shutdown().await;
}

/// A row committed between the full-replay snapshot pin and the replay barrier must reach the
/// aggregate exactly once: buffered as a forward delta, absent from the snapshot.
#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
async fn group_concat_write_during_migration_counted_once() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use readyset_util::failpoints::FULL_REPLAY_POST_SNAPSHOT;

    static SNAPSHOT_REACHED: AtomicBool = AtomicBool::new(false);
    static RELEASE: AtomicBool = AtomicBool::new(false);

    // Release the chunker and disarm the failpoint even on panic.
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            RELEASE.store(true, Ordering::SeqCst);
            let _ = fail::cfg(FULL_REPLAY_POST_SNAPSHOT, "off");
        }
    }

    SNAPSHOT_REACHED.store(false, Ordering::SeqCst);
    RELEASE.store(false, Ordering::SeqCst);
    register_metric_recorder();
    let _guard = Guard;

    let (mut g, shutdown_tx) =
        start_simple_unsharded("group_concat_write_during_migration_counted_once").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE t0 (c0 int, c1 int);"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut t0 = g.table("t0").await.unwrap();
    t0.insert_many((0..10i32).map(|i| vec![DfValue::from(i), DfValue::from((i + 1) * 10)]))
        .await
        .unwrap();
    // Let the seed settle into the base materialization so it lands in the replay snapshot.
    sleep().await;

    fail::cfg_callback(FULL_REPLAY_POST_SNAPSHOT, || {
        SNAPSHOT_REACHED.store(true, Ordering::SeqCst);
        // Bounded so a panic before release degrades to a proceeding replay, not a hung thread.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while !RELEASE.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
    })
    .unwrap();

    // The gauge confirms the racing row buffered behind the barrier before release.
    let writer = tokio::spawn(async move {
        eventually!(attempts: 6000, sleep: Duration::from_millis(5), {
            SNAPSHOT_REACHED.load(Ordering::SeqCst)
        });
        t0.insert(vec![DfValue::from(10), DfValue::from(110)])
            .await
            .unwrap();
        let handle = readyset_metrics::metrics_handle().expect("recorder installed");
        eventually!(attempts: 6000, sleep: Duration::from_millis(5), {
            let [buffered] = handle.gauges([metric::DOMAIN_REPLAY_BUFFERED_WRITES], []);
            buffered.get() >= 1.0
        });
        RELEASE.store(true, Ordering::SeqCst);
    });

    // The fully-materialized aggregate fills via full replay, blocking at the held chunker.
    g.extend_recipe(
        ChangeList::from_strings(
            vec!["CREATE CACHE gc_race FROM SELECT GROUP_CONCAT(c1) AS gc FROM t0;"],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();

    writer.await.unwrap();

    let mut q = g
        .view("gc_race")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let expected: Vec<i32> = (1..=11).map(|n| n * 10).collect();
    eventually!(attempts: 200, sleep: Duration::from_millis(25), {
        let rows = q
            .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec();
        let mut values: Vec<i32> = rows
            .first()
            .and_then(|row| <&str>::try_from(row.first().unwrap()).ok())
            .map(|s| s.split(',').map(|v| v.trim().parse().unwrap()).collect())
            .unwrap_or_default();
        values.sort();
        values == expected
    });

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn join_simple_cte() {
    let (mut g, shutdown_tx) = start_simple_unsharded("join_simple_cte").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (id int, value int);",
                    "CREATE TABLE t2 (value int, name text);",
                    "CREATE CACHE join_simple_cte FROM
                     WITH max_val AS (SELECT max(value) as value FROM t1)
                     SELECT name FROM t2 JOIN max_val ON max_val.value = t2.value;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    let mut t1 = g.table("t1").await.unwrap();
    let mut t2 = g.table("t2").await.unwrap();
    let mut view = g
        .view("join_simple_cte")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t1.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(2i32)],
        vec![DfValue::from(1i32), DfValue::from(4i32)],
    ])
    .await
    .unwrap();

    t2.insert_many(vec![
        vec![DfValue::from(2i32), DfValue::from("two")],
        vec![DfValue::from(4i32), DfValue::from("four")],
    ])
    .await
    .unwrap();

    sleep().await;

    let res = view
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(get_col!(view, res[0], "name"), &DfValue::from("four"));

    shutdown_tx.shutdown().await;
}

// multiple_aggregate_sum tests multiple aggregators of the same type, in this case sum(),
// operating over different columns from the same table.
#[tokio::test(flavor = "multi_thread")]
async fn multiple_aggregate_sum() {
    let (mut g, shutdown_tx) = start_simple_unsharded("multiple_aggregate").await;

    let sql = vec![
        "CREATE TABLE test (number int, value1 int, value2 int);",
        "CREATE CACHE multiagg FROM SELECT sum(value1) AS s1, sum(value2) as s2 FROM test GROUP BY number;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("multiagg")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![
            DfValue::from(1i32),
            DfValue::from(1i32),
            DfValue::from(5i32),
        ],
        vec![
            DfValue::from(1i32),
            DfValue::from(4i32),
            DfValue::from(2i32),
        ],
        vec![
            DfValue::from(2i32),
            DfValue::from(5i32),
            DfValue::from(7i32),
        ],
        vec![
            DfValue::from(2i32),
            DfValue::from(7i32),
            DfValue::from(1i32),
        ],
        vec![
            DfValue::from(3i32),
            DfValue::from(1i32),
            DfValue::from(3i32),
        ],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| {
            (
                get_col!(q, r, "s1", Decimal).try_into().unwrap(),
                get_col!(q, r, "s2", Decimal).try_into().unwrap(),
            )
        })
        .sorted()
        .collect::<Vec<(i32, i32)>>();

    assert_eq!(res, vec![(1, 3), (5, 7), (12, 8)]);

    shutdown_tx.shutdown().await;
}

// multiple_aggregate_same_col tests multiple aggregators of different types operating on the same
// column.
#[tokio::test(flavor = "multi_thread")]
async fn multiple_aggregate_same_col() {
    let (mut g, shutdown_tx) = start_simple_unsharded("multiple_aggregate_same_col").await;

    let sql = vec![
        "CREATE TABLE test (number int, value int);",
        "CREATE CACHE multiaggsamecol FROM SELECT sum(value) AS s, avg(value) AS a FROM test GROUP BY number;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("multiaggsamecol")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(1i32)],
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(2i32), DfValue::from(5i32)],
        vec![DfValue::from(2i32), DfValue::from(7i32)],
        vec![DfValue::from(3i32), DfValue::from(1i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| {
            (
                get_col!(q, r, "s", Decimal).try_into().unwrap(),
                get_col!(q, r, "a", f64),
            )
        })
        .sorted_by(|a, b| Ord::cmp(&a.0, &b.0))
        .collect::<Vec<(i32, f64)>>();

    assert_eq!(res, vec![(1, 1.), (5, 2.5), (12, 6.0)]);

    shutdown_tx.shutdown().await;
}

// multiple_aggregate_over_two tests the case of more than two aggregate functions being used in
// the same select query. This effectively tests our ability to appropriately generate multiple
// MirNodeInner::JoinAggregates nodes and join them all together correctly.
#[tokio::test(flavor = "multi_thread")]
async fn multiple_aggregate_over_two() {
    let (mut g, shutdown_tx) = start_simple_unsharded("multiple_aggregate_over_two").await;

    let sql = vec![
        "CREATE TABLE test (number int, value int);",
        "CREATE CACHE multiaggovertwo FROM SELECT sum(value) AS s, avg(value) AS a, count(value) AS c, max(value) as m FROM test GROUP BY number;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("multiaggovertwo")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(1i32)],
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(2i32), DfValue::from(5i32)],
        vec![DfValue::from(2i32), DfValue::from(7i32)],
        vec![DfValue::from(3i32), DfValue::from(1i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| {
            (
                get_col!(q, r, "s", Decimal).try_into().unwrap(),
                get_col!(q, r, "a", f64),
                get_col!(q, r, "c", i32),
                get_col!(q, r, "m", i32),
            )
        })
        .sorted_by(|a, b| Ord::cmp(&a.0, &b.0))
        .collect::<Vec<(i32, f64, i32, i32)>>();

    assert_eq!(res, vec![(1, 1., 1, 1), (5, 2.5, 2, 4), (12, 6.0, 2, 7)]);

    shutdown_tx.shutdown().await;
}

// multiple_aggregate_with_expressions tests multiple aggregates involving arithmetic expressions
// that would modify the output of the resulting columns. This tests that when we join aggregates
// that we are ignoring projection nodes appropriately.
#[tokio::test(flavor = "multi_thread")]
async fn multiple_aggregate_with_expressions() {
    let (mut g, shutdown_tx) = start_simple_unsharded("multiple_aggregate_with_expressions").await;

    let sql = vec![
        "CREATE TABLE test (number int, value int);",
        "CREATE CACHE multiaggwexpressions FROM SELECT sum(value) AS s, 5 * avg(value) AS a FROM test GROUP BY number;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("multiaggwexpressions")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(1i32)],
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(2i32), DfValue::from(5i32)],
        vec![DfValue::from(2i32), DfValue::from(7i32)],
        vec![DfValue::from(3i32), DfValue::from(1i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| {
            (
                get_col!(q, r, "s", Decimal).try_into().unwrap(),
                get_col!(q, r, "a", f64),
            )
        })
        .sorted_by(|a, b| Ord::cmp(&a.0, &b.0))
        .collect::<Vec<(i32, f64)>>();

    assert_eq!(res, vec![(1, 5.), (5, 12.5), (12, 30.0)]);

    shutdown_tx.shutdown().await;
}

// multiple_aggregate_reuse tests a scenario that would trigger reuse. It tests this by generating
// an initial select query with multiple aggregates, and then generates another one involving
// shared nodes. This tests that reuse is being used appropriately in the case of aggregate joins.
#[tokio::test(flavor = "multi_thread")]
async fn multiple_aggregate_reuse() {
    let (mut g, shutdown_tx) = start_simple_unsharded("multiple_aggregate_reuse").await;

    let sql = vec![
        "CREATE TABLE test (number int, value int);",
        "CREATE CACHE multiaggfirstquery FROM SELECT sum(value) AS s, 5 * avg(value) AS a FROM test GROUP BY number;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("multiaggfirstquery")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(1i32)],
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(2i32), DfValue::from(5i32)],
        vec![DfValue::from(2i32), DfValue::from(7i32)],
        vec![DfValue::from(3i32), DfValue::from(1i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| {
            (
                get_col!(q, r, "s", Decimal).try_into().unwrap(),
                get_col!(q, r, "a", f64),
            )
        })
        .sorted_by(|a, b| Ord::cmp(&a.0, &b.0))
        .collect::<Vec<(i32, f64)>>();

    assert_eq!(res, vec![(1, 5.), (5, 12.5), (12, 30.0)]);

    // Now we install a new recipe with a different aggregate query that should force aggregate
    // children to update and not be re-used. We're intentionally re-using the same name for the
    // second aggregate so as much is as similar as possible, to rule out names being different
    // forcing a false re-use.
    let sql = vec!["CREATE CACHE multiaggsecondquery FROM SELECT sum(value) AS s, max(value) AS a FROM test GROUP BY number;"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    q = g
        .view("multiaggsecondquery")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| {
            (
                get_col!(q, r, "s", Decimal).try_into().unwrap(),
                get_col!(q, r, "a", i32),
            )
        })
        .sorted_by(|a, b| Ord::cmp(&a.0, &b.0))
        .collect::<Vec<(i32, i32)>>();

    assert_eq!(res, vec![(1, 1), (5, 4), (12, 7)]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
// Test is ignored due subquery alias name reuse issue
// https://readysettech.atlassian.net/browse/ENG-167.
#[ignore]
async fn reuse_subquery_alias_name() {
    let (mut g, shutdown_tx) = start_simple_unsharded("reuse_subquery_alias_name").await;

    // Install two views, 'q1' and 'q2', each using the same subquery alias name 't2_data'.
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (id int, value int);",
                    "CREATE TABLE t2 (value int, name text, bio text);",
                    "CREATE VIEW q1 AS
                         SELECT name
                         FROM t1
                         JOIN (SELECT value, name FROM t2) AS t2_data ON t1.value = t2_data.value;",
                    "CREATE VIEW q2 AS
                         SELECT bio
                         FROM t1
                         JOIN (SELECT value, name, bio FROM t2) AS t2_data ON t1.value = t2_data.value;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    // TODO Verify that q1 and q2 return correct values.

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
// Test is ignored due column parsing bug https://readysettech.atlassian.net/browse/ENG-170.
#[ignore]
async fn col_beginning_with_literal() {
    let (mut g, shutdown_tx) = start_simple_unsharded("col_beginning_with_literal").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (id INT, null_hypothesis INT);",
                    "CREATE VIEW q1 AS SELECT null_hypothesis FROM t1;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    // TODO Verify that q1 returns correct values.

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_enum() {
    let (mut g, shutdown_tx) = start_simple_unsharded("simple_enum").await;

    let sql = vec![
        "
        CREATE TABLE t1 (id INT, color ENUM('red', 'yellow', 'green'));",
        "CREATE CACHE c1 FROM SELECT color FROM t1 WHERE id = ? ORDER BY color;
    ",
    ];

    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut mutator = g.table("t1").await.unwrap();
    let mut getter = g.view("c1").await.unwrap().into_reader_handle().unwrap();

    let color_idxs = HashMap::from([("red", 1), ("yellow", 2), ("green", 3)]);
    let rows = ["green", "red", "purple"];
    for (i, &color) in rows.iter().enumerate() {
        mutator
            .insert(vec![
                i.into(),
                DfValue::UnsignedInt(*color_idxs.get(color).unwrap_or(&0)),
            ])
            .await
            .unwrap();
    }

    let lookup_keys = (0..3)
        .map(|k| KeyComparison::Equal(vec1![k.into()]))
        .collect();
    let result = getter
        .multi_lookup(lookup_keys, Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    let result_type = getter
        .schema()
        .unwrap()
        .col_types([0], SchemaType::ReturnedSchema)
        .unwrap()[0];

    assert_eq!(result.len(), 3);

    assert_eq!(
        result[0][0],
        DfValue::from("purple")
            .coerce_to(result_type, &DfType::Unknown)
            .unwrap()
    );
    assert_eq!(
        result[1][0],
        DfValue::from("red")
            .coerce_to(result_type, &DfType::Unknown)
            .unwrap()
    );
    assert_eq!(
        result[2][0],
        DfValue::from("green")
            .coerce_to(result_type, &DfType::Unknown)
            .unwrap()
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn round_int_to_int() {
    let (mut g, shutdown_tx) = start_simple_unsharded("round_int_to_int").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE test (value int);",
                    "CREATE CACHE roundinttoint FROM SELECT round(value, -3) as r FROM test;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("roundinttoint")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert(vec![DfValue::from(888i32)]).await.unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| get_col!(q, r, "r", i32))
        .collect::<Vec<i32>>();

    assert_eq!(res, vec![1000]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn round_float_to_float() {
    let (mut g, shutdown_tx) = start_simple_unsharded("round_float_to_float").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE test (value double);",
                    "CREATE CACHE roundfloattofloat FROM SELECT round(value, 2) as r FROM test;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("roundfloattofloat")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert(vec![DfValue::try_from(2.2222_f64).unwrap()])
        .await
        .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| get_col!(q, r, "r", f64))
        .collect::<Vec<f64>>();

    assert_eq!(res, vec![2.22_f64]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn round_float() {
    let (mut g, shutdown_tx) = start_simple_unsharded("round_float").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE test (value double);",
                    "CREATE CACHE roundfloat FROM SELECT round(value, 0) as r FROM test;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("roundfloat")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert(vec![DfValue::try_from(2.2222_f64).unwrap()])
        .await
        .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| get_col!(q, r, "r", f64))
        .collect::<Vec<f64>>();

    assert_eq!(res, vec![2.]);

    shutdown_tx.shutdown().await;
}

// This test checks a behavior that MySQL has of coercing floats into ints if the expected field
// type should be int. This means we should be able to pass in a float as the precision and have it
// rounded to an int for us.
#[tokio::test(flavor = "multi_thread")]
async fn round_with_precision_float() {
    let (mut g, shutdown_tx) = start_simple_unsharded("round_with_precision_float").await;

    let sql = vec![
        "CREATE TABLE test (value double);",
        "CREATE CACHE roundwithprecisionfloat FROM SELECT round(value, -1.0) as r FROM test;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("roundwithprecisionfloat")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert(vec![DfValue::try_from(123.0_f64).unwrap()])
        .await
        .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| get_col!(q, r, "r", f64))
        .collect::<Vec<f64>>();

    assert_eq!(res, vec![120.]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn round_bigint_to_bigint() {
    let (mut g, shutdown_tx) = start_simple_unsharded("round_bigint_to_bigint").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE test (value bigint);",
                    "CREATE CACHE roundbiginttobigint FROM SELECT round(value, -3) as r FROM test;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("roundbiginttobigint")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert(vec![DfValue::from(888i32)]).await.unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| get_col!(q, r, "r", i64))
        .collect::<Vec<i64>>();

    assert_eq!(res, vec![1000]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn round_unsignedint_to_unsignedint() {
    let (mut g, shutdown_tx) = start_simple_unsharded("round_unsignedint_to_unsignedint").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE test (value int unsigned);",
                    "CREATE CACHE roundunsignedtounsigned FROM SELECT round(value, -3) as r FROM test;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("roundunsignedtounsigned")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert(vec![DfValue::from(888i32)]).await.unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| get_col!(q, r, "r", u32))
        .collect::<Vec<u32>>();

    assert_eq!(res, vec![1000]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn round_unsignedbigint_to_unsignedbitint() {
    let (mut g, shutdown_tx) =
        start_simple_unsharded("round_unsignedbigint_to_unsignedbitint").await;

    let sql = vec![
        "CREATE TABLE test (value bigint unsigned);",
        "CREATE CACHE roundunsignedbiginttounsignedbigint FROM SELECT round(value, -3) as r FROM test;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("roundunsignedbiginttounsignedbigint")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert(vec![DfValue::from(888i32)]).await.unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| get_col!(q, r, "r", u64))
        .collect::<Vec<u64>>();

    assert_eq!(res, vec![1000]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn round_with_no_precision() {
    let (mut g, shutdown_tx) = start_simple_unsharded("round_with_no_precision").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE test (value bigint unsigned);",
                    "CREATE CACHE roundwithnoprecision FROM SELECT round(value) as r FROM test;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("roundwithnoprecision")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert(vec![DfValue::try_from(56.2578_f64).unwrap()])
        .await
        .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| get_col!(q, r, "r", f64))
        .collect::<Vec<f64>>();

    assert_eq!(res, vec![56.]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn distinct_select_works() {
    let (mut g, shutdown_tx) = start_simple_unsharded("distinct_select_works").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE test (value int);",
                    "CREATE CACHE distinctselect FROM SELECT DISTINCT value as v FROM test;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("distinctselect")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1i32)],
        vec![DfValue::from(1i32)],
        vec![DfValue::from(2i32)],
        vec![DfValue::from(2i32)],
        vec![DfValue::from(3i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| get_col!(q, r, "v", i32))
        .sorted()
        .collect::<Vec<i32>>();

    assert_eq!(res, vec![1, 2, 3]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partial_distinct() {
    let (mut g, shutdown_tx) = start_simple_unsharded("partial_distinct").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE test (value int, k int);",
                    "CREATE CACHE distinctselect FROM SELECT DISTINCT value FROM test WHERE k = ?;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("distinctselect")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    macro_rules! do_lookup {
        ($q: expr, $k: expr) => {{
            let rows = $q
                .lookup(&[($k as i32).into()], Dialect::DEFAULT_MYSQL)
                .await
                .unwrap();
            rows.into_iter()
                .map(|r| get_col!(q, r, "value", i32))
                .sorted()
                .collect::<Vec<i32>>()
        }};
    }

    t.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(0)],
        vec![DfValue::from(1i32), DfValue::from(0)],
        vec![DfValue::from(2i32), DfValue::from(0)],
        vec![DfValue::from(2i32), DfValue::from(1)],
        vec![DfValue::from(3i32), DfValue::from(1)],
    ])
    .await
    .unwrap();

    sleep().await;

    assert_eq!(do_lookup!(q, 0), vec![1, 2]);

    t.delete_row(vec![DfValue::from(1), DfValue::from(0)])
        .await
        .unwrap();
    sleep().await;
    assert_eq!(do_lookup!(q, 0), vec![1, 2]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partial_distinct_multi() {
    let (mut g, shutdown_tx) = start_simple_unsharded("partial_distinct_multi").await;

    let sql = vec![
        "CREATE TABLE test (value int, number int, k int);",
        "CREATE CACHE distinctselectmulti FROM SELECT DISTINCT value, SUM(number) as s FROM test WHERE k = ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("distinctselectmulti")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(2i32), DfValue::from(0)],
        vec![DfValue::from(1i32), DfValue::from(4i32), DfValue::from(0)],
        vec![DfValue::from(2i32), DfValue::from(2i32), DfValue::from(0)],
        vec![DfValue::from(2i32), DfValue::from(6i32), DfValue::from(1)],
        vec![DfValue::from(3i32), DfValue::from(2i32), DfValue::from(1)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[(0_i32).into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows
        .into_iter()
        .map(|r| {
            (
                get_col!(q, r, "value", i32),
                get_col!(q, r, "s", Decimal).try_into().unwrap(),
            )
        })
        .sorted()
        .collect::<Vec<(i32, i32)>>();

    assert_eq!(res, vec![(1, 6), (2, 2)]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn distinct_select_multi_col() {
    let (mut g, shutdown_tx) = start_simple_unsharded("distinct_select_multi_col").await;

    let sql = vec![
        "CREATE TABLE test (value int, number int);",
        "CREATE CACHE distinctselectmulticol FROM SELECT DISTINCT value as v, number as n FROM test;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("distinctselectmulticol")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(2i32), DfValue::from(5i32)],
        vec![DfValue::from(2i32), DfValue::from(5i32)],
        vec![DfValue::from(3i32), DfValue::from(6i32)],
        vec![DfValue::from(3i32), DfValue::from(7i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| (get_col!(q, r, "v", i32), get_col!(q, r, "n", i32)))
        .sorted()
        .collect::<Vec<(i32, i32)>>();

    assert_eq!(res, vec![(1, 4), (2, 5), (3, 6), (3, 7)]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn join_straddled_columns() {
    let (mut g, shutdown_tx) = start_simple_unsharded("join_straddled_columns").await;

    let sql = vec![
        "CREATE TABLE a (a1 int, a2 int);",
        "CREATE TABLE b (b1 int, b2 int);",
        "CREATE CACHE straddle FROM SELECT * FROM a INNER JOIN b ON a.a2 = b.b1 WHERE a.a1 = ? AND b.b2 = ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut a = g.table("a").await.unwrap();
    let mut b = g.table("b").await.unwrap();
    let mut q = g
        .view("straddle")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());

    a.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(2i32)],
        vec![DfValue::from(1i32), DfValue::from(4i32)],
    ])
    .await
    .unwrap();

    b.insert_many(vec![
        vec![DfValue::from(2i32), DfValue::from(1i32)],
        vec![DfValue::from(2i32), DfValue::from(2i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[1i32.into(), 1i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| (get_col!(q, r, "a1", i32), get_col!(q, r, "a2", i32)))
        .sorted()
        .collect::<Vec<(i32, i32)>>();

    assert_eq!(res, vec![(1, 2)]);

    shutdown_tx.shutdown().await;
}

/// Reads from a cache whose plan is a straddled join with another straddled join as its right
/// input, both in one domain. The cache joins `t`, `u` and `v` and has a parameter on a column of
/// each table, so the key of the outer join has columns from all three tables.
///
/// When a lookup misses on that key, the domain asks the outer join to split it into one part for
/// each input, then looks for a replay path that targets each input. The inner join must therefore
/// hold an index on its part of the key and fill that index from its own inputs. If no replay path
/// targets the inner join, the domain fails on the first lookup with
/// `no tag found ... (targeting L n) (from destination index ..)`.
#[tokio::test(flavor = "multi_thread")]
async fn straddled_join_over_a_straddled_join() {
    let (mut g, shutdown_tx) = start_simple_unsharded("straddled_join_over_a_straddled_join").await;
    let sql = vec![
        "CREATE TABLE t (c0 int PRIMARY KEY, c1 int, c2 int);",
        "CREATE TABLE u (c0 int PRIMARY KEY, c1 int, c2 int);",
        "CREATE TABLE v (c0 int PRIMARY KEY, c1 int, c2 int);",
        "CREATE CACHE by_eq FROM SELECT a.c0 AS a, b.c0 AS b, c.c0 AS c FROM t AS a \
         JOIN u AS b ON a.c0 = b.c0 JOIN v AS c ON b.c1 = c.c1 \
         WHERE a.c2 = $1 AND b.c2 = $2 AND c.c2 = $3;",
    ];
    g.extend_recipe(ChangeList::from_strings(sql, Dialect::DEFAULT_POSTGRESQL).unwrap())
        .await
        .unwrap();
    let ints = |rows: &[[i32; 3]]| -> Vec<Vec<DfValue>> {
        rows.iter()
            .map(|r| r.iter().map(|&v| v.into()).collect())
            .collect()
    };
    let mut t = g.table("t").await.unwrap();
    t.insert_many(ints(&[[1, 0, 10], [2, 0, 10], [3, 0, 20]]))
        .await
        .unwrap();
    let mut u = g.table("u").await.unwrap();
    u.insert_many(ints(&[[1, 7, 30], [2, 7, 30], [3, 8, 31]]))
        .await
        .unwrap();
    let mut v = g.table("v").await.unwrap();
    v.insert_many(ints(&[[1, 7, 40], [2, 8, 40], [3, 7, 41]]))
        .await
        .unwrap();
    sleep().await;

    let mut q = g.view("by_eq").await.unwrap().into_reader_handle().unwrap();
    let lookups: [([i32; 3], &[(i32, i32, i32)]); 2] = [
        ([10, 30, 40], &[(1, 1, 1), (2, 2, 1)]),
        ([20, 31, 40], &[(3, 3, 2)]),
    ];
    for (params, expected) in lookups {
        // The order of the reader key columns varies, so take each value from its placeholder.
        let key = q
            .key_map()
            .iter()
            .map(|(p, _)| match p {
                ViewPlaceholder::OneToOne(i, _) => DfValue::from(params[i - 1]),
                p => panic!("unexpected reader key column {p:?}"),
            })
            .collect::<Vec<_>>();
        let rows = q
            .lookup(&key, Dialect::DEFAULT_POSTGRESQL)
            .await
            .unwrap()
            .into_vec();
        let got = rows
            .iter()
            .map(|r| {
                let col = |c| get_col!(q, r, c, i32);
                (col("a"), col("b"), col("c"))
            })
            .sorted()
            .collect::<Vec<_>>();
        assert_eq!(got, expected, "{params:?}");
    }

    shutdown_tx.shutdown().await;
}

/// A flush evicts the keys of the reader of a cache whose plan is a straddled join with another
/// straddled join as its right input, and the reader asks the domain of the joins to evict them.
/// The outer join splits each key into one part for each input, and the inner join holds its part
/// in an index that replay paths fill from the inner join's own inputs. The reads must give the
/// rows of a model before and after the flush.
///
/// A flush evicts the domains in an order that differs from server to server. The reader's request
/// reaches the joins only if the reader's domain is flushed first, so each trial runs a new server.
#[tokio::test(flavor = "multi_thread")]
async fn straddled_join_over_a_straddled_join_reads_its_rows_after_a_flush() {
    // Each of `t`, `u` and `v` holds the rows (c0, c0 % 2, c0 % 2) for c0 in 0..3.
    let rows = || (0..3).map(|c0: i32| [c0, c0 % 2, c0 % 2]);
    // The (a, b, c) of each row of the cache, with its key (a.c2, b.c2, c.c2).
    let model = rows()
        .cartesian_product(rows())
        .cartesian_product(rows())
        .filter(|((a, b), c)| a[0] == b[0] && b[1] == c[1])
        .map(|((a, b), c)| ([a[0], b[0], c[0]], [a[2], b[2], c[2]]))
        .collect::<Vec<_>>();
    for trial in 0..8 {
        let (mut g, shutdown_tx) = start_simple_unsharded(&format!(
            "straddled_join_over_a_straddled_join_flush_{trial}"
        ))
        .await;
        let sql = vec![
            "CREATE TABLE t (c0 int PRIMARY KEY, c1 int, c2 int);",
            "CREATE TABLE u (c0 int PRIMARY KEY, c1 int, c2 int);",
            "CREATE TABLE v (c0 int PRIMARY KEY, c1 int, c2 int);",
            "CREATE CACHE by_eq FROM SELECT a.c0 AS a, b.c0 AS b, c.c0 AS c FROM t AS a \
             JOIN u AS b ON a.c0 = b.c0 JOIN v AS c ON b.c1 = c.c1 \
             WHERE a.c2 = $1 AND b.c2 = $2 AND c.c2 = $3;",
        ];
        g.extend_recipe(ChangeList::from_strings(sql, Dialect::DEFAULT_POSTGRESQL).unwrap())
            .await
            .unwrap();
        for table in ["t", "u", "v"] {
            let rows = rows().map(|r| r.map(DfValue::from).to_vec());
            g.table(table)
                .await
                .unwrap()
                .perform_all(rows)
                .await
                .unwrap();
        }
        for phase in ["before the flush", "after the flush"] {
            for key in iter::repeat_n(0..2, 3).multi_cartesian_product() {
                let expected = model.iter().filter(|(_, k)| k[..] == key[..]);
                let expected = expected
                    .map(|(r, _)| r.to_vec())
                    .sorted()
                    .collect::<Vec<_>>();
                eventually!(
                    run_test: { read_sorted(&mut g, "by_eq", &key, &["a", "b", "c"]).await },
                    then_assert: |got| assert_eq!(got, expected, "trial {trial} {phase} {key:?}")
                );
            }
            g.flush_partial().await.unwrap();
        }
        shutdown_tx.shutdown().await;
    }
}

/// The `(c0, c1)` pairs of each of `caches`, given with its number of key columns, read at every
/// key. Every column's values lie in `0..3`, so these reads return all of a cache's pairs.
async fn pairs_of(g: &mut crate::Handle, caches: &[(&str, usize)]) -> Vec<Vec<(i32, i32)>> {
    let mut all = vec![];
    for &(cache, key_len) in caches {
        let mut view = g.view(cache).await.unwrap().into_reader_handle().unwrap();
        let mut pairs = vec![];
        for key in iter::repeat_n(0..3, key_len).multi_cartesian_product() {
            let key = key.into_iter().map(DfValue::from).collect::<Vec<_>>();
            let rows = view.lookup(&key, Dialect::DEFAULT_MYSQL).await.unwrap();
            for row in rows.into_vec() {
                let col = |c| i32::try_from(&row[c]).unwrap();
                pairs.push((col(0), col(1)));
            }
        }
        pairs.sort();
        all.push(pairs);
    }
    all
}

/// `v` keeps `a.c0` and `b.p` of each pair of `a JOIN b ON a.p = b.c0`, and two joins read `v`:
/// `vc` on `v.p = c.c0` and `vd` on `v.p = d.p`. Each join has a cache keyed on `k` and, in a later
/// migration, a straddled cache keyed on both inputs' columns, which for `vc` and `vd` spans both
/// joins. Reading the empty caches and then again after a write to each table, every cache must
/// hold exactly the pairs the tables' rows make.
#[tokio::test(flavor = "multi_thread")]
async fn nested_straddled_caches_of_two_joins_over_one_join_read_their_pairs() {
    let (mut g, shutdown_tx) =
        start_simple_unsharded("nested_straddled_caches_of_two_joins_over_one_join").await;
    let migrations: [&[&str]; 2] = [
        &[
            "CREATE TABLE a (c0 int PRIMARY KEY, g int, p int)",
            "CREATE TABLE b (c0 int, g int, p int)",
            "CREATE TABLE c (c0 int, g int, p int)",
            "CREATE TABLE d (c0 int PRIMARY KEY, g int, p int)",
            "CREATE VIEW ab AS SELECT l.c0 AS c0, r.c0 AS c1, r.p AS k FROM a AS l \
             INNER JOIN b AS r ON l.p = r.c0",
            "CREATE VIEW v AS SELECT c0, k AS p FROM ab",
            "CREATE VIEW vc AS SELECT l.c0 AS c0, r.c0 AS c1, l.p AS k FROM v AS l \
             INNER JOIN c AS r ON l.p = r.c0",
            "CREATE VIEW vd AS SELECT l.c0 AS c0, r.c0 AS c1, l.p AS k FROM v AS l \
             INNER JOIN d AS r ON l.p = r.p",
            "CREATE CACHE ab_cache FROM SELECT c0, c1 FROM ab WHERE k = ?",
            "CREATE CACHE vc_cache FROM SELECT c0, c1 FROM vc WHERE k = ?",
            "CREATE CACHE vd_cache FROM SELECT c0, c1 FROM vd WHERE k = ?",
        ],
        &[
            "CREATE CACHE ab_straddled FROM SELECT c0, c1 FROM ab WHERE c0 = ? AND c1 = ?",
            "CREATE CACHE vc_straddled FROM SELECT c0, c1 FROM vc \
             WHERE c0 = ? AND c1 = ? AND k = ?",
            "CREATE CACHE vd_straddled FROM SELECT c0, c1 FROM vd \
             WHERE c0 = ? AND c1 = ? AND k = ?",
        ],
    ];
    for migration in migrations {
        let changes = ChangeList::from_strings(migration.to_vec(), Dialect::DEFAULT_MYSQL).unwrap();
        g.extend_recipe(changes).await.unwrap();
    }
    const CACHES: [(&str, usize); 6] = [
        ("ab_cache", 1),
        ("ab_straddled", 2),
        ("vc_cache", 1),
        ("vc_straddled", 3),
        ("vd_cache", 1),
        ("vd_straddled", 3),
    ];
    assert_eq!(pairs_of(&mut g, &CACHES).await, vec![vec![]; 6]);

    // Every table holds the rows `(c0, g, p)` below.
    let rows = [[0, 1, 0], [1, 0, 0], [2, 1, 2]];
    for table in ["a", "b", "c", "d"] {
        let mut table = g.table(table).await.unwrap();
        table
            .insert_many(rows.iter().map(|r| int_row(r)))
            .await
            .unwrap();
    }
    let ab = rows
        .iter()
        .cartesian_product(&rows)
        .filter(|(l, r)| l[2] == r[0])
        .map(|(l, r)| (l[0], r[0], r[2]))
        .collect::<Vec<_>>();
    let pairs = |on: usize| {
        ab.iter()
            .cartesian_product(&rows)
            .filter(|((_, _, p), r)| *p == r[on])
            .map(|((c0, _, _), r)| (*c0, r[0]))
            .sorted()
            .collect::<Vec<_>>()
    };
    let ab = ab
        .iter()
        .map(|&(c0, c1, _)| (c0, c1))
        .sorted()
        .collect::<Vec<_>>();
    let want = [ab.clone(), ab, pairs(0), pairs(0), pairs(2), pairs(2)];
    eventually!(
        attempts: 100,
        sleep: Duration::from_millis(50),
        run_test: { pairs_of(&mut g, &CACHES).await },
        then_assert: |got| assert_eq!(got, want, "{CACHES:?}")
    );
    shutdown_tx.shutdown().await;
}

/// `x` pairs the rows of `a` and `b` on `a.p = b.c0`, with a cache keyed on `b.p` and a straddled
/// cache keyed on `(a.c0, b.c0)`. A read of the first fills `p = 1` in the join's left input before
/// the straddled cache reads `(0, 1)`. The left input then evicts `p = 1`, and a second copy of
/// row 0 of `a` arrives: both caches must read both copies.
#[tokio::test(flavor = "multi_thread")]
async fn straddled_cache_reads_a_write_after_its_left_input_evicts_the_join_key() {
    let (mut g, shutdown_tx) =
        start_simple_unsharded("straddled_cache_reads_a_write_after_an_eviction").await;
    let sql = vec![
        "CREATE TABLE a (c0 int, g int, p int)",
        "CREATE TABLE b (c0 int PRIMARY KEY, g int, p int)",
        "CREATE VIEW x AS SELECT l.c0 AS c0, r.c0 AS c1, r.p AS k FROM a AS l \
         INNER JOIN b AS r ON l.p = r.c0",
        "CREATE CACHE x_cache FROM SELECT c0, c1 FROM x WHERE k = ?",
        "CREATE CACHE x_straddled FROM SELECT c0, c1 FROM x WHERE c0 = ? AND c1 = ?",
    ];
    g.extend_recipe(ChangeList::from_strings(sql, Dialect::DEFAULT_MYSQL).unwrap())
        .await
        .unwrap();
    const CACHES: [(&str, usize); 2] = [("x_cache", 1), ("x_straddled", 2)];
    let mut a = g.table("a").await.unwrap();
    let mut b = g.table("b").await.unwrap();
    b.insert(int_row(&[1, 1, 0])).await.unwrap();
    eventually!(run_test: { pairs_of(&mut g, &CACHES).await }, then_assert: |got| {
        assert_eq!(got, vec![vec![]; 2])
    });
    a.insert(int_row(&[0, 1, 1])).await.unwrap();
    eventually!(run_test: { pairs_of(&mut g, &CACHES).await }, then_assert: |got| {
        assert_eq!(got, vec![vec![(0, 1)]; 2])
    });

    let left_join_key = g
        .replay_paths()
        .await
        .unwrap()
        .into_iter()
        .find(|p| {
            p.trigger_type.starts_with("End")
                && p.destination_index.as_deref() == Some("HashMap[2]")
        })
        .expect("a replay path fills the join's left input on p");
    let evicted = g
        .evict_single(Some(SingleKeyEviction {
            domain_idx: DomainIndex::from(left_join_key.domain as usize),
            tag: left_join_key.tag,
            key: vec![DfValue::from(1)],
        }))
        .await
        .unwrap();
    assert!(evicted.is_some(), "the left input held p = 1");

    a.insert(int_row(&[0, 1, 1])).await.unwrap();
    eventually!(run_test: { pairs_of(&mut g, &CACHES).await }, then_assert: |got| {
        assert_eq!(got, vec![vec![(0, 1), (0, 1)]; 2])
    });
    shutdown_tx.shutdown().await;
}

/// Caches a join whose right input holds partial state of its own, a join, a union or a DISTINCT
/// view, keyed on a column of each input. A flush of every partial state, which is what memory
/// pressure evicts, makes the reader ask the join's domain to evict each part of its keys from the
/// join's inputs.
/// Each read must give the rows of a model before and after the flush.
///
/// The flush visits the domains in an order that differs from server to server, so each shape runs
/// on several servers.
#[tokio::test(flavor = "multi_thread")]
async fn straddled_join_over_a_partial_input_reads_its_rows_after_a_flush() {
    let recipe =
        |sql: &[&str]| ChangeList::from_strings(sql.to_vec(), Dialect::DEFAULT_POSTGRESQL).unwrap();
    // Each of `t`, `u` and `w` holds the rows (c0, c0 % 2) for c0 in 0..3.
    let rows = || (0..3).map(|c0: i32| [c0, c0 % 2]);
    let chain = rows()
        .cartesian_product(rows())
        .cartesian_product(rows())
        .filter(|((t, u), w)| t[1] == u[0] && u[1] == w[1])
        .map(|((t, _), w)| (t[0], w[0]));
    let union = rows()
        .cartesian_product(rows().chain(rows()))
        .filter(|(t, r)| t[1] == r[1])
        .map(|(t, r)| (t[0], r[0]));
    let distinct = rows()
        .cartesian_product(rows())
        .filter(|(t, d)| t[1] == d[1])
        .map(|(t, d)| (t[0], d[0]));
    let shapes = [
        (
            "SELECT t.c0 AS a, w.c0 AS b FROM t JOIN u ON t.g = u.c0 JOIN w ON u.g = w.g \
             WHERE t.c0 = $1 AND w.c0 = $2",
            chain.collect::<Vec<_>>(),
        ),
        (
            "SELECT t.c0 AS a, r.c0 AS b FROM t JOIN r ON t.g = r.g \
             WHERE t.c0 = $1 AND r.c0 = $2",
            union.collect(),
        ),
        (
            "SELECT t.c0 AS a, d.c0 AS b FROM t JOIN d ON t.g = d.g \
             WHERE t.c0 = $1 AND d.c0 = $2",
            distinct.collect(),
        ),
    ];
    for (query, pairs) in shapes {
        for trial in 0..4 {
            let (mut g, shutdown_tx) =
                start_simple_unsharded(&format!("straddled_join_over_a_partial_input_{trial}"))
                    .await;
            g.extend_recipe(recipe(&[
                "CREATE TABLE t (c0 int PRIMARY KEY, g int);",
                "CREATE TABLE u (c0 int PRIMARY KEY, g int);",
                "CREATE TABLE w (c0 int PRIMARY KEY, g int);",
                "CREATE VIEW r AS (SELECT c0, g FROM u WHERE c0 >= 0) \
                 UNION ALL (SELECT c0, g FROM w WHERE c0 >= 0);",
                "CREATE VIEW d AS SELECT DISTINCT c0, g FROM u;",
                &format!("CREATE CACHE q FROM {query};"),
            ]))
            .await
            .unwrap();
            for table in ["t", "u", "w"] {
                let rows = rows().map(|r| r.map(DfValue::from).to_vec());
                g.table(table)
                    .await
                    .unwrap()
                    .perform_all(rows)
                    .await
                    .unwrap();
            }
            for phase in ["before the flush", "after the flush"] {
                for (a, b) in (0..3).cartesian_product(0..3) {
                    let expected = pairs.iter().filter(|p| **p == (a, b)).map(|_| vec![a, b]);
                    let expected = expected.collect::<Vec<_>>();
                    eventually!(
                        run_test: { read_sorted(&mut g, "q", &[a, b], &["a", "b"]).await },
                        then_assert: |rows| assert_eq!(rows, expected, "{query} {phase} {a} {b}")
                    );
                }
                g.flush_partial().await.unwrap();
            }
            shutdown_tx.shutdown().await;
        }
    }
}

/// A straddled join keyed on a column of each input and on the join column `k`, over inputs that
/// are projections with a computed column, so a miss upqueries both. The right replay carries the
/// key's `k` as well as its `y`, so the right input holds the one row of `b` at that key rather
/// than its rows at every `k`: no more than the left input, which holds the one row of `a`.
#[tokio::test(flavor = "multi_thread")]
async fn straddled_split_narrows_the_right_replay() {
    let (mut g, shutdown_tx) =
        start_simple_unsharded("straddled_split_narrows_the_right_replay").await;
    g.extend_recipe(
        ChangeList::from_strings(
            vec![
                "CREATE TABLE a (k int, x int);",
                "CREATE TABLE b (k int, y int);",
                "CREATE CACHE q FROM SELECT l.x, r.y \
                 FROM (SELECT a.k, a.x, a.k + 0 AS lpad FROM a) AS l \
                 JOIN (SELECT b.k, b.y, b.k + 0 AS rpad FROM b) AS r ON l.k = r.k \
                 WHERE l.x = $1 AND r.y = $2 AND l.k = $3;",
            ],
            Dialect::DEFAULT_POSTGRESQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let rows = (1..=20)
        .cartesian_product(1..=2)
        .map(|(k, v)| int_row(&[k, v]));
    for table in ["a", "b"] {
        let mut t = g.table(table).await.unwrap();
        t.insert_many(rows.clone()).await.unwrap();
    }
    sleep().await;

    assert_eq!(
        read_sorted(&mut g, "q", &[1, 1, 7], &["x", "y"]).await,
        vec![vec![1, 1]]
    );
    let states = g.materialization_info_for_cache("q".into()).await.unwrap();
    let partial = |pred: &dyn Fn(&str) -> bool| {
        let state = states
            .iter()
            .find(|m| m.partial && pred(&m.node_description));
        state.expect("a partial input of the join").size.bytes.0
    };
    let left = partial(&|d| d == "\u{2192}|");
    let right = partial(&|d| d.starts_with('\u{3c0}'));
    assert!(
        right <= left * 2,
        "the right input holds more than the row at the key: {right} > 2 * {left}"
    );
    shutdown_tx.shutdown().await;
}

/// The recipe of a straddled join `c1` over two reads of `c0`, and a straddled join `c2` over two
/// reads of `c1`. `c2` keys its left read of `c1` on one column more than its right read, so `c1`'s
/// join holds two straddled indexes whose left halves upquery the same key of the same input.
const STRADDLED_CHAIN: [&str; 4] = [
    "CREATE TABLE t (id int, a int, x int);",
    "CREATE CACHE c0 FROM SELECT t.id, t.x, t.a AS k1 FROM t WHERE t.a = $1;",
    "CREATE CACHE c1 FROM SELECT l.id, r.x, l.lx AS k1, l.k1 AS k2, r.k1 AS k3 \
     FROM (SELECT p.id, p.x AS lx, p.k1, p.id + 0 AS lpad1 FROM c0 AS p) AS l \
     JOIN (SELECT q.id, q.x, q.k1, q.id + 0 AS rpad1 FROM c0 AS q) AS r ON l.id = r.id \
     WHERE l.lx = $1 AND l.k1 = $2 AND r.k1 = $3;",
    "CREATE CACHE c2 FROM SELECT l.id, r.x, l.lx AS k1, l.k1 AS k2, l.k2 AS k3, l.k3 AS k4, \
     r.k1 AS k5, r.k2 AS k6, r.k3 AS k7 \
     FROM (SELECT p.id, p.x AS lx, p.k1, p.k2, p.k3, p.id + 0 AS lpad2 FROM c1 AS p) AS l \
     JOIN (SELECT q.id, q.x, q.k1, q.k2, q.k3, q.id + 0 AS rpad2 FROM c1 AS q) AS r \
     ON l.id = r.id \
     WHERE l.lx = $1 AND l.k1 = $2 AND l.k2 = $3 AND l.k3 = $4 \
     AND r.k1 = $5 AND r.k2 = $6 AND r.k3 = $7;",
];

/// A read of `c2` makes both straddled indexes of `c1`'s join miss at once, and their left halves
/// upquery one key of one input. Each index must be filled from its own replay of that key.
#[tokio::test(flavor = "multi_thread")]
async fn straddled_indexes_sharing_a_half_fill_both_keys() {
    let (mut g, shutdown_tx) =
        start_simple_unsharded("straddled_indexes_sharing_a_half_fill_both_keys").await;
    g.extend_recipe(
        ChangeList::from_strings(STRADDLED_CHAIN.to_vec(), Dialect::DEFAULT_POSTGRESQL).unwrap(),
    )
    .await
    .unwrap();
    let rows = [
        [1, 1, 1],
        [1, 2, 2],
        [2, 1, 2],
        [2, 2, 1],
        [3, 1, 1],
        [3, 2, 1],
        [4, 1, 2],
        [4, 2, 2],
    ];
    let mut t = g.table("t").await.unwrap();
    t.insert_many(rows.iter().map(|r| int_row(r)))
        .await
        .unwrap();
    sleep().await;

    let expected = vec![vec![1, 1], vec![3, 1]];
    for read in ["first", "second"] {
        let got = read_sorted(&mut g, "c2", &[1; 7], &["id", "x"]).await;
        assert_eq!(got, expected, "{read} read of c2");
    }
    let got = read_sorted(&mut g, "c1", &[1; 3], &["id", "x"]).await;
    assert_eq!(got, expected, "read of c1");
    shutdown_tx.shutdown().await;
}

/// Reads `columns` of the rows of `cache` for `params`, sorted. `params[0]` is the value of `$1`.
/// The key map of the reader gives the order of the key. A cache without parameters has the
/// generated key 0.
async fn read_sorted(
    g: &mut crate::Handle,
    cache: &str,
    params: &[i32],
    columns: &[&str],
) -> Vec<Vec<i32>> {
    let mut q = g.view(cache).await.unwrap().into_reader_handle().unwrap();
    let key = q
        .key_map()
        .iter()
        .map(|(placeholder, _)| match placeholder {
            ViewPlaceholder::OneToOne(idx, _) => DfValue::from(params[idx - 1]),
            ViewPlaceholder::Generated => DfValue::from(0),
            other => panic!("unexpected reader key column {other:?}"),
        })
        .collect::<Vec<_>>();
    let rows = q
        .lookup(&key, Dialect::DEFAULT_POSTGRESQL)
        .await
        .unwrap()
        .into_vec();
    let mut rows = rows
        .iter()
        .map(|r| columns.iter().map(|&c| get_col!(q, r, c, i32)).collect())
        .collect::<Vec<Vec<i32>>>();
    rows.sort();
    rows
}

/// Creates `sql`, writes `rows` to their tables, and checks each read of `reads` against its rows
/// before and after a flush of every partial state, which is what memory pressure evicts. The
/// reads after the flush replay into the holes the flush left.
async fn reads_match_before_and_after_a_flush(
    name: &str,
    sql: &[&str],
    rows: Vec<(&str, Vec<Vec<DfValue>>)>,
    reads: &[(CacheRead, Vec<Vec<DfValue>>)],
) {
    let (mut g, shutdown_tx) = start_simple_unsharded(name).await;
    g.extend_recipe(ChangeList::from_strings(sql.to_vec(), Dialect::DEFAULT_MYSQL).unwrap())
        .await
        .unwrap();
    for (table, rows) in rows {
        g.table(table)
            .await
            .unwrap()
            .insert_many(rows)
            .await
            .unwrap();
    }
    for phase in ["before the flush", "after the flush"] {
        if phase == "after the flush" {
            g.flush_partial().await.unwrap();
        }
        for (read, expected) in reads {
            eventually!(
                run_test: { cache_rows(&mut g, read).await },
                then_assert: |got| assert_eq!(&got, expected, "{phase} {:?}", read.key)
            );
        }
    }
    shutdown_tx.shutdown().await;
}

/// `t1` holds the rows (c0, c0 % 3, c0 % 2) for c0 in 0..6, and `t0` the rows (100 + c10, c10)
/// for c10 in 0..3.
const FLUSH_T1_T0: [&str; 2] = [
    "CREATE TABLE t1 (c0 int, c2 int, c3 int)",
    "CREATE TABLE t0 (c6 int, c10 int)",
];

fn flush_t1_t0_rows() -> Vec<(&'static str, Vec<Vec<DfValue>>)> {
    let t1 = (0..6).map(|c0| int_row(&[c0, c0 % 3, c0 % 2])).collect();
    let t0 = (0..3).map(|c10| int_row(&[100 + c10, c10])).collect();
    vec![("t1", t1), ("t0", t0)]
}

/// The reader of a plain filter on `t1` replays from the base table. This checks the harness: it
/// passes whether or not an eviction can reach a fully materialized replay source.
#[tokio::test(flavor = "multi_thread")]
async fn filter_reads_its_rows_after_a_flush() {
    let mut sql = FLUSH_T1_T0.to_vec();
    sql.push("CREATE CACHE q FROM SELECT c0 AS a, c3 AS k FROM t1 WHERE c3 = ?");
    let reads = (0..3)
        .map(|k| {
            let rows = (0..6).filter(|c0| c0 % 2 == k).map(|c0| int_row(&[c0, k]));
            (CacheRead::at("q", k, &["a", "k"]), rows.collect())
        })
        .collect::<Vec<_>>();
    reads_match_before_and_after_a_flush("filter_flush", &sql, flush_t1_t0_rows(), &reads).await;
}

/// The cross join fully materializes the bogokey projection of its keyed side, `t1`, so the
/// replay path of the reader starts at that projection rather than at a base table. The join of
/// `cte1` with `t0` follows the shape of the query that first showed the crash.
#[tokio::test(flavor = "multi_thread")]
async fn cross_join_with_a_full_input_reads_its_rows_after_a_flush() {
    let mut sql = FLUSH_T1_T0.to_vec();
    sql.push(
        "CREATE CACHE q FROM SELECT t1.c0 AS a, cte1.c2 AS b, t0.c6 AS c \
         FROM (SELECT t1.c2 FROM t1) AS cte1 INNER JOIN t0 ON cte1.c2 = t0.c10 \
         CROSS JOIN t1 WHERE t1.c3 = ?",
    );
    // Each row of `t1` meets one row of `t0` in `cte1 JOIN t0`, which gives (c0 % 3, 100 + c0 % 3).
    let joined = (0..6).map(|c0| (c0 % 3, 100 + c0 % 3));
    let reads = (0..3)
        .map(|k| {
            let rows = (0..6)
                .filter(|c0| c0 % 2 == k)
                .cartesian_product(joined.clone())
                .map(|(c0, (c2, c6))| int_row(&[c0, c2, c6]))
                .sorted();
            (CacheRead::at("q", k, &["a", "b", "c"]), rows.collect())
        })
        .collect::<Vec<_>>();
    reads_match_before_and_after_a_flush("cross_join_flush", &sql, flush_t1_t0_rows(), &reads)
        .await;
}

/// A partial DISTINCT and a straddled join sit between the reader and the fully materialized
/// bogokey projection that a replay path in the same domain starts at. A write after the flush
/// must reach the next read.
///
/// The flush visits the domains in an order that differs from server to server, so the shape runs
/// on several servers.
#[tokio::test(flavor = "multi_thread")]
async fn distinct_over_a_cross_join_reads_a_write_after_a_flush() {
    let mut sql = FLUSH_T1_T0.to_vec();
    sql.push(
        "CREATE CACHE q FROM SELECT DISTINCT t1.c0 AS a, t0.c6 AS b FROM t0 CROSS JOIN t1 \
         WHERE t1.c3 = ?",
    );
    // The cross product of the `c0` of `t1` with `c0 % 2 = k` and the `c6` of `t0`.
    let expected = |t1_rows: i32, t0_rows: i32, k: i32| {
        (0..t1_rows)
            .filter(|c0| c0 % 2 == k)
            .cartesian_product(0..t0_rows)
            .map(|(c0, c10)| int_row(&[c0, 100 + c10]))
            .collect::<Vec<_>>()
    };
    for trial in 0..4 {
        let (mut g, shutdown_tx) =
            start_simple_unsharded(&format!("distinct_over_a_cross_join_flush_{trial}")).await;
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .unwrap();
        for (table, rows) in flush_t1_t0_rows() {
            g.table(table)
                .await
                .unwrap()
                .insert_many(rows)
                .await
                .unwrap();
        }
        for k in 0..3 {
            eventually!(
                run_test: { cache_rows(&mut g, &CacheRead::at("q", k, &["a", "b"])).await },
                then_assert: |got| assert_eq!(got, expected(6, 3, k), "trial {trial} before {k}")
            );
        }
        g.flush_partial().await.unwrap();
        g.table("t1")
            .await
            .unwrap()
            .insert(int_row(&[6, 0, 0]))
            .await
            .unwrap();
        g.table("t0")
            .await
            .unwrap()
            .insert(int_row(&[103, 3]))
            .await
            .unwrap();
        for k in 0..3 {
            eventually!(
                run_test: { cache_rows(&mut g, &CacheRead::at("q", k, &["a", "b"])).await },
                then_assert: |got| assert_eq!(got, expected(7, 4, k), "trial {trial} after {k}")
            );
        }
        shutdown_tx.shutdown().await;
    }
}

/// Two placeholders compare one column, so the reader's key repeats that column.
#[tokio::test(flavor = "multi_thread")]
async fn cross_join_keyed_on_a_repeated_column_reads_its_rows_after_a_flush() {
    let sql = [
        "CREATE TABLE t2 (c0 int, c1 int)",
        "CREATE CACHE q FROM SELECT a13.c0 AS a, a14.c0 AS b FROM t2 AS a14 CROSS JOIN t2 AS a13 \
         WHERE a13.c1 = ? AND a13.c1 = ?",
    ];
    // `t2` holds the rows (c0, c0 % 2) for c0 in 0..4.
    let rows = vec![("t2", (0..4).map(|c0| int_row(&[c0, c0 % 2])).collect())];
    let reads = [(0, 0), (1, 1), (0, 1)]
        .into_iter()
        .map(|(k1, k2)| {
            let rows = (0..4)
                .filter(|a| a % 2 == k1 && k1 == k2)
                .cartesian_product(0..4)
                .map(|(a, b)| int_row(&[a, b]));
            let read = CacheRead {
                cache: "q",
                key: vec![k1.into(), k2.into()],
                columns: &["a", "b"],
            };
            (read, rows.collect())
        })
        .collect::<Vec<_>>();
    reads_match_before_and_after_a_flush("repeated_column_flush", &sql, rows, &reads).await;
}

/// Builds a graph in which the join `q` has the base table `a` as its right input but runs in
/// another domain, so `q` reads `a` through an ingress, and that ingress is partial:
///
/// - `ab` joins `a` with `b` on `id` and emits the columns of `b`. It runs in the domain of `b`
///   and reads `a` through an ingress there. A partial reader on `ab`, keyed on `c1`, makes the
///   ingress partial.
/// - A second migration adds `q`, which joins `ab` with `a` on `k`. Its reader key is
///   `(ab.c1, a.c2)`, with one column from each input. Because `ab` already reads `a`, `q` runs in
///   the domain of `ab` and reads `a` through the same ingress.
async fn straddled_join_beside_an_ingress(
    name: &str,
) -> (crate::Handle, ShutdownSender, [readyset_client::Table; 2]) {
    let (mut g, shutdown_tx) = start_simple_unsharded(name).await;
    let columns = || make_columns(&["id", "k", "c1", "c2"]);
    let (a, b, ab) = g
        .migrate(move |mig| {
            let a = mig.add_base("a", columns(), Base::new().with_primary_key([0]));
            let b = mig.add_base("b", columns(), Base::new().with_primary_key([0]));
            let emit = (0..4).map(|c| (Side::Right, c)).collect();
            let ab = Join::new(a, b, JoinType::Inner, vec![(0, 0)], emit, true, None);
            let ab = mig.add_ingredient("ab", columns(), ab);
            mig.maintain_anonymous(ab, &Index::hash_map(vec![2]));
            (a, b, ab)
        })
        .await;
    g.migrate(move |mig| {
        let emit = vec![
            (Side::Left, 0),
            (Side::Right, 0),
            (Side::Left, 2),
            (Side::Right, 3),
        ];
        let q = Join::new(ab, a, JoinType::Inner, vec![(1, 1)], emit, true, None);
        let q = mig.add_ingredient("q", make_columns(&["abid", "aid", "c1", "c2"]), q);
        mig.maintain_anonymous(q, &Index::hash_map(vec![2, 3]));
    })
    .await;
    let states = g.materialization_info().await.unwrap();
    let ingress = states
        .iter()
        .find(|m| m.node_name.name == "a" && m.node_description != "B")
        .expect("an ingress of a");
    assert!(ingress.partial, "{ingress:?}");
    let q = states
        .iter()
        .find(|m| m.node_name.name == "q" && m.node_description != "R")
        .expect("the state of q");
    // Check that the right input of `q` is the partial ingress. The description of a join gives
    // the node index of its right input after the join symbol U+22C8.
    let dot = g.graphviz(Default::default()).await.unwrap();
    let q_right = dot.lines().find_map(|line| {
        let (head, right) = line.split_once('\u{22c8}')?;
        let join = head.trim().split(' ').next()?.trim_start_matches('n');
        let right = right.trim_start().split(':').next()?;
        (join.parse::<usize>().ok()? == q.node_index.index())
            .then(|| right.parse::<usize>().ok())?
    });
    assert_eq!(q_right, Some(ingress.node_index.index()), "{dot}");
    let tables = [
        g.table_by_index(a).await.unwrap(),
        g.table_by_index(b).await.unwrap(),
    ];
    (g, shutdown_tx, tables)
}

/// Reads the key `(c1, c2)` from the reader on `q` that [`straddled_join_beside_an_ingress`]
/// builds. Returns the sorted rows, or `None` if the read fails or gets no reply in 5 seconds.
async fn read_straddled_join(g: &mut crate::Handle, c1: i32, c2: i32) -> Option<Vec<Vec<DfValue>>> {
    let mut q = g.view("q").await.ok()?.into_reader_handle()?;
    let key = [c1.into(), c2.into()];
    let lookup = q.lookup(&key, Dialect::DEFAULT_MYSQL);
    let rows = tokio::time::timeout(Duration::from_secs(5), lookup)
        .await
        .ok()?
        .ok()?;
    Some(rows.into_vec().into_iter().sorted().collect())
}

async fn insert_into_both(tables: &mut [readyset_client::Table; 2], row: [i32; 4]) {
    for table in tables {
        table.insert(row.map(DfValue::from).to_vec()).await.unwrap();
    }
}

/// Reads a key while both tables are empty, so the reader holds the key with no rows, then inserts
/// a matching row into each table. The join key of the new rows is a hole in the right input of
/// `q`, but the reader holds their key and must return the joined row.
#[tokio::test(flavor = "multi_thread")]
async fn straddled_join_beside_a_partial_ingress_takes_a_write_at_a_filled_key() {
    let (mut g, shutdown_tx, mut tables) =
        straddled_join_beside_an_ingress("sj_partial_ingress_write").await;
    eventually!(
        attempts: 10,
        run_test: { read_straddled_join(&mut g, 1, 1).await },
        then_assert: |rows| assert_eq!(rows, Some(vec![]))
    );
    insert_into_both(&mut tables, [1, 1, 1, 1]).await;
    eventually!(
        attempts: 10,
        run_test: { read_straddled_join(&mut g, 1, 1).await },
        then_assert: |rows| assert_eq!(rows, Some(vec![vec![DfValue::from(1); 4]]))
    );
    shutdown_tx.shutdown().await;
}

/// The first migration adds `u`, the UNION ALL of two projections of `t`, and a partial reader on
/// `u` keyed on `c0`. The replay paths of that reader start at `t` and go through `u`. The second
/// migration joins `s` with `u` on `g` and adds a full reader below the join. The join looks up
/// rows of `u` by `g`, so it needs a full state of `u`.
///
/// A full state on `u` would be on the replay paths of the first reader. A replay for that reader
/// would then write rows of `t` into that state, which already holds them, and the join would find
/// a second copy. So the planner gives the join a copy of `u` with a full state, and `u` stays
/// without state.
#[tokio::test(flavor = "multi_thread")]
async fn refill_through_a_union_that_a_later_join_reads_keeps_the_join_exact() {
    use crate::controller::migrate::Migration;

    let (mut g, shutdown_tx) = start_simple_unsharded("refill_through_later_full_union").await;
    let col = |index| DfExpr::Column {
        index,
        ty: DfType::Unknown,
    };
    let (t, u, s) = g
        .migrate(move |mig: &mut Migration<'_>| {
            let columns = make_columns(&["c0", "g", "p"]);
            let t = mig.add_base("t", columns, Base::new().with_primary_key([0]));
            let arm = |mig: &mut Migration<'_>, name| {
                let project = Project::new(t, vec![col(0), col(1)]);
                mig.add_ingredient(name, make_columns(&["c0", "g"]), project)
            };
            let (a1, a2) = (arm(mig, "a1"), arm(mig, "a2"));
            let emits = HashMap::from([(a1, vec![0, 1]), (a2, vec![0, 1])]);
            let u = Union::new(emits, union::DuplicateMode::UnionAll).unwrap();
            let u = mig.add_ingredient("u", make_columns(&["c0", "g"]), u);
            mig.maintain_anonymous(u, &Index::hash_map(vec![0]));
            let s = mig.add_base(
                "s",
                make_columns(&["c0", "g"]),
                Base::new().with_primary_key([0]),
            );
            (t, u, s)
        })
        .await;
    g.migrate(move |mig| {
        // With `s` as the left input, the join runs in the domain of `u`, and the nearest node
        // where it can look up rows of `u` is `u` itself. In another domain it would look them up
        // in the state of a new ingress, which is off the replay paths of the reader on `u`.
        let emit = vec![(Side::Right, 0), (Side::Left, 0), (Side::Right, 1)];
        let j = Join::new(s, u, JoinType::Inner, vec![(1, 1)], emit, true, None);
        let j = mig.add_ingredient("j", make_columns(&["c0", "c1", "g"]), j);
        let bogokey = DfExpr::Literal {
            val: 0.into(),
            ty: DfType::Int,
        };
        let jb = Project::new(j, vec![col(0), col(1), bogokey]);
        let jb = mig.add_ingredient("jb", make_columns(&["c0", "c1", "bogokey"]), jb);
        mig.maintain_anonymous(jb, &Index::hash_map(vec![2]));
    })
    .await;
    let states = g.materialization_info().await.unwrap();
    assert!(states.iter().all(|m| m.node_index != u), "{states:?}");
    let copy = states
        .iter()
        .find(|m| m.node_name.name == "u" && m.node_description != "R")
        .expect("the join reads a copy of the union");
    assert!(!copy.partial, "{copy:?}");

    let mut t = g.table_by_index(t).await.unwrap();
    let mut s = g.table_by_index(s).await.unwrap();
    let mut union_reader = g.view("u").await.unwrap().into_reader_handle().unwrap();
    let mut join_reader = g.view("jb").await.unwrap().into_reader_handle().unwrap();
    let key = [DfValue::from(0)];
    let read_union = async |r: &mut readyset_client::ReaderHandle| {
        let rows = r
            .lookup(&key, Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec();
        rows.into_iter().sorted().collect::<Vec<_>>()
    };
    let read_join = async |r: &mut readyset_client::ReaderHandle| {
        let rows = r
            .lookup(&key, Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec();
        rows.into_iter()
            .map(|r| (i32::try_from(&r[0]).unwrap(), i32::try_from(&r[1]).unwrap()))
            .sorted()
            .collect::<Vec<_>>()
    };
    // Read key 0 from the reader on `u` while `t` is empty. The replay for this read carries no
    // rows. The inserts below then reach the full state of `u` and key 0 of the reader as writes.
    assert!(read_union(&mut union_reader).await.is_empty());
    for c0 in 0..2 {
        t.insert(vec![c0.into(), 0.into(), 0.into()]).await.unwrap();
    }
    s.insert(vec![10.into(), 0.into()]).await.unwrap();
    // `u` emits each row of `t` twice, once from each projection, so the join emits each pair of a
    // `t` row and an `s` row twice.
    let pairs = |s_rows: std::ops::Range<i32>| {
        (0..2)
            .cartesian_product(s_rows)
            .flat_map(|p| [p; 2])
            .collect::<Vec<_>>()
    };
    eventually!(
        run_test: { read_join(&mut join_reader).await },
        then_assert: |rows| assert_eq!(rows, pairs(10..11))
    );

    let eviction = g
        .evict_single(None)
        .await
        .unwrap()
        .expect("the union's reader holds key 0");
    assert_eq!(eviction.key, key);
    let union_row = vec![DfValue::from(0), DfValue::from(0)];
    eventually!(
        run_test: { read_union(&mut union_reader).await },
        then_assert: |rows| assert_eq!(rows, vec![union_row.clone(); 2])
    );
    // This write makes the join look up `g = 0` in its full state of `u`. That state must still
    // hold each row of `t` twice. A copy from the replay would add extra pairs for the new row.
    s.insert(vec![11.into(), 0.into()]).await.unwrap();
    eventually!(
        run_test: { read_join(&mut join_reader).await },
        then_assert: |rows| assert_eq!(rows, pairs(10..12))
    );

    shutdown_tx.shutdown().await;
}

/// `w` is a view of `u JOIN t` with rows 1 to 3, read through `caches`. A cache over `w` reads the
/// join's output through the view, which holds no state, so its replays run through the join.
async fn start_caches_over_a_view_of_a_join(
    prefix: &str,
    caches: &[&str],
) -> (crate::Handle, ShutdownSender) {
    let (mut g, shutdown_tx) = start_simple_unsharded(prefix).await;
    let mut sql = vec![
        "CREATE TABLE t (id int PRIMARY KEY, k int, c1 int);",
        "CREATE TABLE u (id int PRIMARY KEY);",
        "CREATE TABLE x (id int PRIMARY KEY, k int, c int);",
        "CREATE VIEW w AS SELECT t.id AS id, t.k AS k, t.c1 AS c1 FROM u JOIN t ON t.id = u.id;",
    ];
    sql.extend_from_slice(caches);
    extend_view_of_a_join(&mut g, &sql).await;
    let mut t = g.table("t").await.unwrap();
    let mut u = g.table("u").await.unwrap();
    for (id, k, c1) in [(1, 1, 1), (2, 1, 2), (3, 2, 1)] {
        t.insert(int_row(&[id, k, c1])).await.unwrap();
        u.insert(int_row(&[id])).await.unwrap();
    }
    let mut x = g.table("x").await.unwrap();
    x.insert(int_row(&[10, 1, 1])).await.unwrap();
    sleep().await;
    (g, shutdown_tx)
}

async fn extend_view_of_a_join(g: &mut crate::Handle, sql: &[&str]) {
    g.extend_recipe(ChangeList::from_strings(sql.to_vec(), Dialect::DEFAULT_MYSQL).unwrap())
        .await
        .unwrap();
}

/// A later cache that looks `w` up on `k`, which it can do only at a materialization of the join.
const LOOKS_UP_THE_VIEW_ON_K: &str =
    "CREATE CACHE q2 FROM SELECT x.id AS xid, w.id AS wid FROM x JOIN w ON x.k = w.k WHERE x.c = ?;";

/// Deletes row 3 of `w`, moves row 2 from `c1 = 2` to 1 and adds row 4 under `k = 1, c1 = 1`.
async fn write_the_view_of_a_join(g: &mut crate::Handle) {
    let mut t = g.table("t").await.unwrap();
    let mut u = g.table("u").await.unwrap();
    t.delete(int_row(&[3])).await.unwrap();
    u.delete(int_row(&[3])).await.unwrap();
    t.update(int_row(&[2]), vec![(2, Modification::Set(1.into()))])
        .await
        .unwrap();
    t.insert(int_row(&[4, 1, 1])).await.unwrap();
    u.insert(int_row(&[4])).await.unwrap();
    sleep().await;
}

/// q1 holds keys of `c1` that q2, which looks the view's join up on `k`, has not read. q1 still
/// sees every write under them.
#[tokio::test(flavor = "multi_thread")]
async fn earlier_cache_below_a_join_a_later_cache_looks_up() {
    let q1 = "CREATE CACHE q1 FROM SELECT id FROM w WHERE c1 = ?;";
    let (mut g, shutdown_tx) =
        start_caches_over_a_view_of_a_join("earlier_cache_below_a_join_a_later_cache", &[q1]).await;
    let q1_at = |key| CacheRead::at("q1", key, &["id"]);
    assert_eq!(
        cache_rows(&mut g, &q1_at(1)).await,
        [int_row(&[1]), int_row(&[3])]
    );
    assert_eq!(cache_rows(&mut g, &q1_at(2)).await, [int_row(&[2])]);

    extend_view_of_a_join(&mut g, &[LOOKS_UP_THE_VIEW_ON_K]).await;
    write_the_view_of_a_join(&mut g).await;
    assert_eq!(
        cache_rows(&mut g, &q1_at(1)).await,
        [int_row(&[1]), int_row(&[2]), int_row(&[4])]
    );
    assert_eq!(
        cache_rows(&mut g, &q1_at(2)).await,
        Vec::<Vec<DfValue>>::new()
    );
    assert_eq!(
        cache_rows(&mut g, &CacheRead::at("q2", 1, &["xid", "wid"])).await,
        [int_row(&[10, 1]), int_row(&[10, 2]), int_row(&[10, 4])]
    );

    shutdown_tx.shutdown().await;
}

/// An earlier count over the view holds state below the view's join, and q4, created with q2,
/// reads the view on `k` with no node of its own between them. Every cache reads every write.
#[tokio::test(flavor = "multi_thread")]
async fn earlier_count_below_a_join_and_a_cache_beside_the_one_that_looks_it_up() {
    let n1 = "CREATE CACHE n1 FROM SELECT c1, count(*) AS n FROM w WHERE c1 = ? GROUP BY c1;";
    let (mut g, shutdown_tx) =
        start_caches_over_a_view_of_a_join("earlier_count_below_a_join_and_a_cache_beside", &[n1])
            .await;
    let n1_at = |key| CacheRead::at("n1", key, &["c1", "n"]);
    assert_eq!(cache_rows(&mut g, &n1_at(1)).await, [int_row(&[1, 2])]);
    assert_eq!(cache_rows(&mut g, &n1_at(2)).await, [int_row(&[2, 1])]);

    let q4 = "CREATE CACHE q4 FROM SELECT * FROM w WHERE k = ?;";
    extend_view_of_a_join(&mut g, &[LOOKS_UP_THE_VIEW_ON_K, q4]).await;
    write_the_view_of_a_join(&mut g).await;
    assert_eq!(cache_rows(&mut g, &n1_at(1)).await, [int_row(&[1, 3])]);
    assert_eq!(
        cache_rows(&mut g, &n1_at(2)).await,
        Vec::<Vec<DfValue>>::new()
    );
    assert_eq!(
        cache_rows(&mut g, &CacheRead::at("q4", 1, &["id", "k", "c1"])).await,
        [
            int_row(&[1, 1, 1]),
            int_row(&[2, 1, 1]),
            int_row(&[4, 1, 1])
        ]
    );
    assert_eq!(
        cache_rows(&mut g, &CacheRead::at("q2", 1, &["xid", "wid"])).await,
        [int_row(&[10, 1]), int_row(&[10, 2]), int_row(&[10, 4])]
    );

    shutdown_tx.shutdown().await;
}

/// q2 reads `w2`, a join of `w` with `x`, as it is, so it adds only a reader. Its key takes a
/// column from each side of `w`'s join, so it needs an index on that join, which q1's replays run
/// through. Both caches read every write.
#[tokio::test(flavor = "multi_thread")]
async fn later_reader_keyed_across_a_join_below_another_join() {
    let (mut g, shutdown_tx) = start_simple_unsharded("later_reader_keyed_across_a_join").await;
    extend_view_of_a_join(
        &mut g,
        &[
            "CREATE TABLE t (id int PRIMARY KEY, c1 int);",
            "CREATE TABLE u (id int PRIMARY KEY, c2 int);",
            "CREATE TABLE x (id int PRIMARY KEY);",
            "CREATE VIEW w AS SELECT t.id AS id, t.c1 AS c1, u.c2 AS c2 FROM u JOIN t ON t.id = u.id;",
            "CREATE VIEW w2 AS SELECT w.id AS id, w.c1 AS c1, w.c2 AS c2 FROM w JOIN x ON x.id = w.id;",
            "CREATE CACHE q1 FROM SELECT id, c1, c2 FROM w2 WHERE c1 = ?;",
        ],
    )
    .await;
    let mut t = g.table("t").await.unwrap();
    let mut u = g.table("u").await.unwrap();
    let mut x = g.table("x").await.unwrap();
    for (id, c1, c2) in [(1, 1, 1), (2, 1, 2), (3, 2, 1)] {
        t.insert(int_row(&[id, c1])).await.unwrap();
        u.insert(int_row(&[id, c2])).await.unwrap();
        x.insert(int_row(&[id])).await.unwrap();
    }
    sleep().await;
    let columns = &["id", "c1", "c2"];
    let q1 = CacheRead::at("q1", 1, columns);
    let q2 = CacheRead {
        cache: "q2",
        key: int_row(&[1, 1]),
        columns,
    };
    assert_eq!(
        cache_rows(&mut g, &q1).await,
        [int_row(&[1, 1, 1]), int_row(&[2, 1, 2])]
    );

    let q2_sql = "CREATE CACHE q2 FROM SELECT id, c1, c2 FROM w2 WHERE c1 = ? AND c2 = ?;";
    extend_view_of_a_join(&mut g, &[q2_sql]).await;
    assert_eq!(cache_rows(&mut g, &q2).await, [int_row(&[1, 1, 1])]);

    u.update(int_row(&[2]), vec![(1, Modification::Set(1.into()))])
        .await
        .unwrap();
    sleep().await;
    let both = [int_row(&[1, 1, 1]), int_row(&[2, 1, 1])];
    assert_eq!(cache_rows(&mut g, &q1).await, both);
    assert_eq!(cache_rows(&mut g, &q2).await, both);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn straddled_join_beside_a_partial_ingress_reads_a_cold_key() {
    let (mut g, shutdown_tx, [mut a, mut b]) =
        straddled_join_beside_an_ingress("sj_partial_ingress_read").await;
    // The left input joins on id 1. The right row has a separate id and matches on k.
    a.insert(vec![1.into(), 8.into(), 0.into(), 0.into()])
        .await
        .unwrap();
    a.insert(vec![2.into(), 7.into(), 0.into(), 4.into()])
        .await
        .unwrap();
    b.insert(vec![1.into(), 7.into(), 3.into(), 0.into()])
        .await
        .unwrap();
    let expected = Some(vec![vec![1.into(), 2.into(), 3.into(), 4.into()]]);
    eventually!(
        attempts: 10,
        run_test: { read_straddled_join(&mut g, 3, 4).await },
        then_assert: |rows| assert_eq!(rows, expected)
    );
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore] // with full materialization, needs post-lookup filters or it returns too many rows
async fn straddled_join_range_query() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("straddled_join_range_query").await;

    let sql = vec![
        "CREATE TABLE a (a1 int, a2 int);",
        "CREATE TABLE b (b1 int, b2 int);",
        "CREATE CACHE straddle FROM SELECT * FROM a INNER JOIN b ON a.a2 = b.b1 WHERE a.a1 > ? AND b.b2 > ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut a = g.table("a").await.unwrap();
    let mut b = g.table("b").await.unwrap();
    let mut q = g
        .view("straddle")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    a.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(2i32)],
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(2i32), DfValue::from(2i32)],
        vec![DfValue::from(2i32), DfValue::from(4i32)],
    ])
    .await
    .unwrap();

    b.insert_many(vec![
        vec![DfValue::from(2i32), DfValue::from(1i32)],
        vec![DfValue::from(2i32), DfValue::from(2i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());

    let rows = q
        .multi_lookup(
            vec![KeyComparison::Range(
                vec1![1i32.into(), 1i32.into()].range_from(),
            )],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| (get_col!(q, r, "a1", i32), get_col!(q, r, "a2", i32)))
        .sorted()
        .collect::<Vec<(i32, i32)>>();

    assert_eq!(res, vec![(2, 2)]);

    shutdown_tx.shutdown().await;
}

// TODO(ENG-927): Flaky test.
#[tokio::test(flavor = "multi_thread", worker_threads = 20)]
#[ignore]
async fn overlapping_range_queries() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("straddled_join_range_query").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t (x int);",
                    "CREATE CACHE q FROM SELECT x FROM t WHERE x >= ?",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("t").await.unwrap();

    let n = 1000i32;
    t.insert_many((0..n).map(|n| vec![DfValue::from(n)]))
        .await
        .unwrap();

    let (tx, rx) = mpsc::channel(n as _);

    let readers = (0..(n / 10)).map(|m| {
        let tx = tx.clone();
        let mut g = g.clone();
        tokio::spawn(async move {
            let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();
            let results = q
                .multi_lookup(
                    vec![KeyComparison::Range(
                        vec1![DfValue::from(m * 10)].range_from_inclusive(),
                    )],
                    Dialect::DEFAULT_MYSQL,
                )
                .await
                .unwrap();

            let ns = results
                .into_iter()
                .map(|r| i32::try_from(r[0].clone()).unwrap())
                .collect::<Vec<i32>>();
            tx.send(ns).await.unwrap();
        })
    });

    futures::future::join_all(readers)
        .await
        .into_iter()
        .for_each(|r| r.unwrap());

    let mut results = ReceiverStream::new(rx)
        .take((n / 10) as _)
        .collect::<Vec<_>>()
        .await;

    results.sort();
    assert_eq!(
        results,
        (0..(n / 10))
            .map(|m| ((m * 10)..n).collect::<Vec<_>>())
            .collect::<Vec<_>>()
    );

    shutdown_tx.shutdown().await;
}

// TODO(ENG-927): Flaky test.
#[tokio::test(flavor = "multi_thread", worker_threads = 20)]
#[ignore]
async fn overlapping_remapped_range_queries() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("overlapping_remapped_range_queries").await;

    let sql = vec![
        "CREATE TABLE a (a1 int, a2 int);",
        "CREATE TABLE b (b1 int, b2 int);",
        "CREATE CACHE q FROM SELECT * FROM a INNER JOIN b ON a.a2 = b.b1 WHERE a.a1 > ? AND b.b2 > ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut a = g.table("a").await.unwrap();
    let mut b = g.table("b").await.unwrap();

    let n = 1000i32;
    a.insert_many((0..n).map(|n| vec![DfValue::from(n), DfValue::from(n)]))
        .await
        .unwrap();
    b.insert_many((0..n).map(|n| vec![DfValue::from(n), DfValue::from(n)]))
        .await
        .unwrap();

    let (tx, rx) = mpsc::channel(n as _);

    let readers = (0..(n / 10)).map(|m| {
        let tx = tx.clone();
        let mut g = g.clone();
        tokio::spawn(async move {
            let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();
            let results = q
                .multi_lookup(
                    vec![KeyComparison::Range(
                        vec1![DfValue::from(m * 10), DfValue::from(m * 10)].range_from_inclusive(),
                    )],
                    Dialect::DEFAULT_MYSQL,
                )
                .await
                .unwrap();

            let ns = results
                .into_iter()
                .map(|r| {
                    (
                        i32::try_from(r[0].clone()).unwrap(),
                        i32::try_from(r[0].clone()).unwrap(),
                    )
                })
                .collect::<Vec<(i32, i32)>>();
            tx.send(ns).await.unwrap();
        })
    });

    futures::future::join_all(readers)
        .await
        .into_iter()
        .for_each(|r| r.unwrap());

    let mut results = ReceiverStream::new(rx)
        .take((n / 10) as _)
        .collect::<Vec<_>>()
        .await;

    results.sort();
    assert_eq!(
        results,
        (0..(n / 10))
            .map(|m| ((m * 10)..n).map(|p| (p, p)).collect::<Vec<_>>())
            .collect::<Vec<_>>()
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn range_query_through_union() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("range_query_through_union").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t (a int, b int);",
                    "CREATE CACHE q FROM SELECT a, b FROM t WHERE (a = 1 OR a = 2) AND b > ?",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("t").await.unwrap();
    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(1)],
        vec![DfValue::from(2), DfValue::from(1)],
        vec![DfValue::from(1), DfValue::from(2)],
        vec![DfValue::from(2), DfValue::from(2)],
        vec![DfValue::from(3), DfValue::from(2)],
    ])
    .await
    .unwrap();

    let rows = q
        .multi_lookup(
            vec![KeyComparison::Range(vec1![1.into()].range_from())],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| (get_col!(q, r, "a", i32), get_col!(q, r, "b", i32)))
        .sorted()
        .collect::<Vec<(i32, i32)>>();

    assert_eq!(res, vec![(1, 2), (2, 2)]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mixed_inclusive_range_and_equality() {
    readyset_tracing::init_test_logging();

    let (mut g, shutdown_tx) = {
        let mut builder = builder_for_tests();
        builder.set_persistence(get_persistence_params("mixed_inclusive_range_and_equality"));
        builder.set_mixed_comparisons(true);
        builder
            .start_local_custom(Arc::new(Authority::from(LocalAuthority::new_with_store(
                Arc::new(LocalAuthorityStore::new()),
            ))))
            .await
            .unwrap()
    };

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t (x INT, y INT, z INT, w INT);",
                    "CREATE CACHE q FROM
                     SELECT x, y, z, w FROM t
                     WHERE x >= $1 AND y = $2 AND z >= $3 AND w = $4;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("t").await.unwrap();

    t.insert_many::<_, Vec<DfValue>>(vec![
        // matches
        vec![1.into(), 2.into(), 3.into(), 4.into()],
        vec![2.into(), 2.into(), 3.into(), 4.into()],
        vec![1.into(), 2.into(), 4.into(), 4.into()],
        vec![2.into(), 2.into(), 4.into(), 4.into()],
        // non-matches
        vec![2.into(), 3.into(), 4.into(), 5.into()],
        vec![2.into(), 2.into(), 4.into(), 5.into()],
        vec![0.into(), 2.into(), 4.into(), 4.into()],
        vec![2.into(), 1.into(), 2.into(), 4.into()],
    ])
    .await
    .unwrap();

    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();

    // Columns should be (y, w, x, z)
    //
    // where x = 0
    //       y = 1
    //       z = 2
    //       w = 3
    //
    // Then we can do a lookup of [{yᵥ, wᵥ, xᵥ, zᵥ}, {yᵥ, wᵥ, ⁺∞, ⁺∞})
    // to get y = yᵥ AND w = wᵥ AND x >= xᵥ AND z >= zᵥ
    assert_eq!(
        q.key_map(),
        &[
            (ViewPlaceholder::OneToOne(4, ast::BinaryOperator::Equal), 3),
            (ViewPlaceholder::OneToOne(2, ast::BinaryOperator::Equal), 1),
            (
                ViewPlaceholder::OneToOne(1, ast::BinaryOperator::GreaterOrEqual),
                0
            ),
            (
                ViewPlaceholder::OneToOne(3, ast::BinaryOperator::GreaterOrEqual),
                2
            )
        ]
    );

    let rows = q
        .multi_lookup(
            vec![KeyComparison::from_range(
                &(vec1![
                    DfValue::from(4i32),
                    DfValue::from(2i32),
                    DfValue::from(1i32),
                    DfValue::from(3i32)
                ]
                    ..=vec1![
                        DfValue::from(4i32),
                        DfValue::from(2i32),
                        DfValue::from(i32::MAX),
                        DfValue::from(i32::MAX)
                    ]),
            )],
            Dialect::DEFAULT_MYSQL,
        )
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| {
            (
                get_col!(q, r, "x", i32),
                get_col!(q, r, "y", i32),
                get_col!(q, r, "z", i32),
                get_col!(q, r, "w", i32),
            )
        })
        .sorted()
        .collect::<Vec<_>>();

    assert_eq!(
        res,
        vec![(1, 2, 3, 4), (1, 2, 4, 4), (2, 2, 3, 4), (2, 2, 4, 4)]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn group_by_agg_col_count() {
    let (mut g, shutdown_tx) = start_simple_unsharded("group_by_agg_col_count").await;

    let sql = vec![
        "CREATE TABLE test (value int, number int);",
        "CREATE CACHE groupbyaggcolcount FROM SELECT count(value) as c FROM test GROUP BY value;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("groupbyaggcolcount")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(2i32), DfValue::from(6i32)],
        vec![DfValue::from(2i32), DfValue::from(3i32)],
        vec![DfValue::from(2i32), DfValue::from(3i32)],
        vec![DfValue::from(3i32), DfValue::from(2i32)],
        vec![DfValue::from(3i32), DfValue::from(7i32)],
        vec![DfValue::from(3i32), DfValue::from(7i32)],
        vec![DfValue::from(3i32), DfValue::from(7i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| get_col!(q, r, "c", i32))
        .sorted()
        .collect::<Vec<i32>>();

    assert_eq!(res, vec![2, 3, 4]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn group_by_agg_col_multi() {
    let (mut g, shutdown_tx) = start_simple_unsharded("group_by_agg_col_multi").await;

    let sql = vec![
        "CREATE TABLE test (value int, number int);",
        "CREATE CACHE groupbyaggcolmulti FROM SELECT count(value) as c, avg(number) as a FROM test GROUP BY value;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t = g.table("test").await.unwrap();
    let mut q = g
        .view("groupbyaggcolmulti")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(1i32), DfValue::from(4i32)],
        vec![DfValue::from(2i32), DfValue::from(6i32)],
        vec![DfValue::from(2i32), DfValue::from(3i32)],
        vec![DfValue::from(2i32), DfValue::from(3i32)],
        vec![DfValue::from(3i32), DfValue::from(2i32)],
        vec![DfValue::from(3i32), DfValue::from(7i32)],
        vec![DfValue::from(3i32), DfValue::from(7i32)],
        vec![DfValue::from(3i32), DfValue::from(8i32)],
    ])
    .await
    .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| (get_col!(q, r, "c", i32), get_col!(q, r, "a", f64)))
        .sorted_by(|a, b| a.0.cmp(&b.0))
        .collect::<Vec<(i32, f64)>>();

    assert_eq!(res, vec![(2, 4.), (3, 4.), (4, 6.)]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn group_by_agg_col_with_join() {
    let (mut g, shutdown_tx) = start_simple_unsharded("group_by_agg_col_with_join").await;
    let sql = vec![
        "
        CREATE TABLE test (id int, number int, PRIMARY KEY(id));",
        "CREATE TABLE test2 (test_id int, value int);",
        "CREATE CACHE groupbyaggcolwithjoin FROM SELECT count(number) as c, avg(test2.value) AS a
                    FROM test
                    INNER JOIN test2
                    ON (test.id = test2.test_id)
                    GROUP BY number;
    ",
    ];

    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    let mut test = g.table("test").await.unwrap();
    let mut test2 = g.table("test2").await.unwrap();
    let mut q = g
        .view("groupbyaggcolwithjoin")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();

    test.insert_many(vec![
        vec![0i64.into(), 10i64.into()],
        vec![1i64.into(), 10i64.into()],
        vec![2i64.into(), 10i64.into()],
    ])
    .await
    .unwrap();
    test2
        .insert_many(vec![
            vec![0i64.into(), 20i64.into()],
            vec![1i64.into(), 20i64.into()],
            vec![2i64.into(), 20i64.into()],
        ])
        .await
        .unwrap();

    sleep().await;

    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let res = rows
        .into_iter()
        .map(|r| (get_col!(q, r, "c", i32), get_col!(q, r, "a", f64)))
        .sorted_by(|a, b| a.0.cmp(&b.0))
        .collect::<Vec<(i32, f64)>>();

    assert_eq!(res, vec![(3, 20.)]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn count_emit_zero() {
    let (mut g, shutdown_tx) = start_simple_unsharded("count_emit_zero").await;
    let sql = vec!["
        CREATE TABLE test (id int);", "CREATE CACHE countemitzero FROM SELECT count(id) as c FROM test GROUP BY id;", "CREATE CACHE countemitzeronogroup FROM SELECT count(*) as c FROM test;", "CREATE CACHE countemitzeromultiple FROM SELECT COUNT(id) AS c, COUNT(*) AS c2 FROM test;", "CREATE CACHE countemitzerowithcolumn FROM SELECT id, COUNT(*) AS c FROM test;", "CREATE CACHE countemitzerowithotheraggregations FROM SELECT COUNT(*) AS c, SUM(id) AS s, MIN(id) AS m FROM test;
    "];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    // With no data in the table, we should get no results with a GROUP BY
    let mut q = g
        .view("countemitzero")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows
        .into_iter()
        .map(|r| i32::try_from(&r[0]).unwrap())
        .sorted()
        .collect::<Vec<i32>>();
    assert_eq!(res, Vec::<i32>::new());

    // With no data in the table, we should get results _without_ a GROUP BY
    let mut q = g
        .view("countemitzeronogroup")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows
        .into_iter()
        .map(|r| i32::try_from(&r[0]).unwrap())
        .sorted()
        .collect::<Vec<i32>>();
    assert_eq!(res, vec![0]);

    // With no data in the table, we should get results with two COUNT()s and no GROUP BY
    let mut q = g
        .view("countemitzeromultiple")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows
        .into_iter()
        .map(|r| r.into_iter().map(|v| i32::try_from(v).unwrap()).collect())
        .sorted()
        .collect::<Vec<Vec<i32>>>();
    assert_eq!(res, vec![vec![0, 0]]);

    // With no data in the table, we should get a NULL for any columns, and a 0 for COUNT()
    let mut q = g
        .view("countemitzerowithcolumn")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows.into_iter().collect::<Vec<Vec<DfValue>>>();
    assert_eq!(res, vec![vec![DfValue::None, DfValue::Int(0)]]);

    // With no data in the table, we should get a 0 for COUNT(), and a NULL for other aggregations
    let mut q = g
        .view("countemitzerowithotheraggregations")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows.into_iter().collect::<Vec<Vec<DfValue>>>();
    assert_eq!(
        res,
        vec![vec![DfValue::Int(0), DfValue::None, DfValue::None]]
    );

    // Now let's add some data to ensure count is still correct.
    let mut test = g.table("test").await.unwrap();
    test.insert_many(vec![
        vec![0i64.into()],
        vec![0i64.into()],
        vec![0i64.into()],
    ])
    .await
    .unwrap();
    sleep().await;

    let mut q = g
        .view("countemitzero")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows
        .into_iter()
        .map(|r| i32::try_from(&r[0]).unwrap())
        .sorted()
        .collect::<Vec<i32>>();
    assert_eq!(res, vec![3]);

    let mut q = g
        .view("countemitzeronogroup")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows
        .into_iter()
        .map(|r| i32::try_from(&r[0]).unwrap())
        .sorted()
        .collect::<Vec<i32>>();
    assert_eq!(res, vec![3]);

    let mut q = g
        .view("countemitzeromultiple")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows
        .into_iter()
        .map(|r| r.into_iter().map(|v| i32::try_from(v).unwrap()).collect())
        .sorted()
        .collect::<Vec<Vec<i32>>>();
    assert_eq!(res, vec![vec![3, 3]]);

    let mut q = g
        .view("countemitzerowithcolumn")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows.into_iter().collect::<Vec<Vec<DfValue>>>();
    assert_eq!(res, vec![vec![DfValue::Int(0), DfValue::Int(3)]]);

    let mut q = g
        .view("countemitzerowithotheraggregations")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let rows = q
        .lookup(&[0i32.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let res = rows.into_iter().collect::<Vec<Vec<DfValue>>>();
    assert_eq!(
        res,
        vec![vec![
            DfValue::Int(3),
            Decimal::from(0).into(),
            DfValue::Int(0)
        ]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partial_join_on_one_parent() {
    let (mut g, shutdown_tx) = start_simple_unsharded("partial_join_on_one_parent").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (jk INT, val INT);",
                    "CREATE TABLE t2 (jk INT, pk INT PRIMARY KEY);",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t1 = g.table("t1").await.unwrap();
    let mut t2 = g.table("t2").await.unwrap();

    t1.insert_many(
        iter::once(vec![DfValue::from(1i32), DfValue::from(1i32)])
            .cycle()
            .take(5),
    )
    .await
    .unwrap();

    t2.insert_many((1i32..=5).map(|pk| vec![DfValue::from(1i32), DfValue::from(pk)]))
        .await
        .unwrap();

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["CREATE CACHE q FROM SELECT t1.val FROM t2 JOIN t1 ON t2.jk = t1.jk WHERE t1.val = ?"], Dialect::DEFAULT_MYSQL)
                .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();

    let res1 = q
        .lookup(&[DfValue::from(1i32)], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res1.len(), 25);

    t2.delete(vec![DfValue::from(1i32)]).await.unwrap();

    sleep().await;

    let res2 = q
        .lookup(&[DfValue::from(1i32)], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res2.len(), 20);

    shutdown_tx.shutdown().await;
}

const LIMIT: usize = 10;

async fn aggressive_eviction_setup() -> (crate::Handle, ShutdownSender) {
    let (mut g, shutdown_tx) = build(
        "aggressive_eviction",
        Some((15000, Duration::from_millis(100))),
    )
    .await;

    let cache_one = format!("CREATE CACHE w FROM SELECT A.id, A.title, A.keywords, A.creation_time, A.short_text, A.url FROM articles AS A, recommendations AS R WHERE ((A.id = R.article_id) AND (R.user_id = ?)) LIMIT {LIMIT};");
    let cache_two = format!("CREATE CACHE v FROM SELECT A.id, A.title, A.keywords, A.creation_time, A.short_text, A.url FROM articles AS A, recommendations AS R WHERE ((A.id = R.article_id) AND (R.user_id > ?)) LIMIT {LIMIT};");
    let sql = vec![
        "
        CREATE TABLE `articles` (
            `id` int(11) NOT NULL AUTO_INCREMENT PRIMARY KEY,
            `creation_time` timestamp NOT NULL DEFAULT current_timestamp(),
            `keywords` varchar(40) NOT NULL,
            `title` varchar(128) NOT NULL,
            `short_text` varchar(512) NOT NULL,
            `url` varchar(128) NOT NULL
        );",
        "CREATE TABLE `users` (
            `id` int(11) NOT NULL AUTO_INCREMENT PRIMARY KEY
        );",
        "CREATE TABLE `recommendations` (
            `user_id` int(11) NOT NULL,
            `article_id` int(11) NOT NULL
        );",
        cache_one.as_str(),
        cache_two.as_str(),
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut users = g.table("users").await.unwrap();
    let mut articles = g.table("articles").await.unwrap();
    let mut recommendations = g.table("recommendations").await.unwrap();

    users
        .insert_many((0i32..30).map(|id| vec![DfValue::from(id)]))
        .await
        .unwrap();

    articles
        .insert_many((0i32..20).map(|id| {
            vec![
                DfValue::from(id),
                DfValue::from("2020-01-01 12:30:45"),
                DfValue::from("asdasdasd"),
                DfValue::from("asdasdsadsadas"),
                DfValue::from("asdasdasdasd"),
                DfValue::from("asdjashdkjsahd"),
            ]
        }))
        .await
        .unwrap();

    recommendations
        .insert_many((0i32..30).flat_map(|id| {
            (0i32..20).map(move |article| vec![DfValue::from(id), DfValue::from(article)])
        }))
        .await
        .unwrap();

    (g, shutdown_tx)
}

async fn aggressive_eviction_impl() {
    let (mut g, shutdown_tx) = aggressive_eviction_setup().await;
    let mut view = g.view("w").await.unwrap().into_reader_handle().unwrap();

    for i in 0..500 {
        let offset = i % 10;
        let keys: Vec<_> = (offset..offset + 20)
            .map(|k| KeyComparison::Equal(vec1::Vec1::new(DfValue::Int(k))))
            .collect();

        let vq = ViewQuery::from((keys.clone(), Dialect::DEFAULT_MYSQL));

        let r = view.raw_lookup(vq).await.unwrap().into_vec();
        assert_eq!(r.len(), LIMIT);
    }

    shutdown_tx.shutdown().await;
}

async fn aggressive_eviction_range_impl() {
    let (mut g, shutdown_tx) = aggressive_eviction_setup().await;

    let mut view = g.view("v").await.unwrap().into_reader_handle().unwrap();

    for i in (0..500).rev() {
        let offset = i % 10;
        let vq = ViewQuery::from((
            vec![KeyComparison::Range((
                Bound::Included(vec1![DfValue::Int(offset)]),
                Bound::Excluded(vec1![DfValue::Int(offset + 20)]),
            ))],
            Dialect::DEFAULT_MYSQL,
        ));

        let r = view.raw_lookup(vq).await.unwrap().into_vec();
        assert_eq!(r.len(), LIMIT);
    }

    shutdown_tx.shutdown().await;
}

rusty_fork_test! {
    #[test]
    #[ignore = "flaky, rpc timeouts"]
    fn aggressive_eviction() {
        if skip_with_flaky_finder() {
            return;
        }

        // #[tokio::test] doesn't play well with rusty_fork_test, so have to do this manually
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(aggressive_eviction_impl());
    }

    #[test]
    #[ignore = "Flaky (REA-3101)"]
    fn aggressive_eviction_range() {
        if skip_with_flaky_finder() {
            return;
        }

        // #[tokio::test] doesn't play well with rusty_fork_test, so have to do this manually
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(aggressive_eviction_range_impl());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn partial_ingress_above_full_reader() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("partial_ingress_above_full_reader").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE t1 (a INT, b INT);"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE t2 (c int, d int);"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }
    eventually! {
        g.extend_recipe(ChangeList::from_strings(vec!["CREATE CACHE q1 FROM select t1.a, t1.b, t2.c, t2.d from t1 inner join t2 on t1.a = t2.c where t1.b = ?;"], Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    eventually! {
        g.extend_recipe(ChangeList::from_strings(vec!["CREATE CACHE q2 FROM select t1.a, t1.b, t2.c, t2.d from t1 inner join t2 on t1.a = t2.c;"], Dialect::DEFAULT_MYSQL)
            .unwrap(),
        )
            .await
            .is_ok()
    }

    let mut m1 = g.table("t1").await.unwrap();
    let mut m2 = g.table("t2").await.unwrap();

    m1.insert(vec![1.into(), 2.into()]).await.unwrap();
    m2.insert(vec![1.into(), 1.into()]).await.unwrap();
    m2.insert(vec![3.into(), 3.into()]).await.unwrap();

    let mut g1 = g.view("q1").await.unwrap().into_reader_handle().unwrap();
    let r1 = g1
        .lookup(&[2i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    let mut g2 = g.view("q2").await.unwrap().into_reader_handle().unwrap();
    let r2 = g2
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    assert_eq!(
        r1,
        vec![vec![
            DfValue::Int(1),
            DfValue::Int(2),
            DfValue::Int(1),
            DfValue::Int(1)
        ]]
    );
    assert_eq!(
        r2,
        vec![vec![
            DfValue::Int(1),
            DfValue::Int(2),
            DfValue::Int(1),
            DfValue::Int(1)
        ]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reroutes_recursively() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("reroutes_twice").await;

    let sql = vec![
        "
        create table t1 (a int, b int);",
        "create table t2 (c int, d int);",
        "create table t3 (e int, f int);",
        "create table t4 (g int, h int);
        ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let sql = vec!["
        CREATE CACHE q1 FROM SELECT t2.c, t2.d, t3.e, t3.f FROM t2 INNER JOIN t3 ON t2.c = t3.e WHERE t2.c = ?;", "CREATE CACHE q2 FROM SELECT t1.a, t1.b, q1.c, q1.d FROM t1 INNER JOIN q1 on t1.a = q1.c WHERE t1.b = ?;", "CREATE CACHE q3 FROM SELECT t4.g, t4.h, q2.a, q2.b FROM t4 INNER JOIN q2 on t4.g = q2.a WHERE t4.g = ?;
        "];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let sql2 = vec![
        "
        CREATE CACHE q4 FROM SELECT t4.g, t4.h, q2.a, q2.b FROM t4 INNER JOIN q2 on t4.g = q2.a;
       ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql2.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());
    let mut m1 = g.table("t1").await.unwrap();
    m1.insert(vec![1.into(), 2.into()]).await.unwrap();
    let mut m2 = g.table("t2").await.unwrap();
    m2.insert(vec![1.into(), 1.into()]).await.unwrap();
    let mut m3 = g.table("t3").await.unwrap();
    m3.insert(vec![1.into(), 1.into()]).await.unwrap();
    let mut m4 = g.table("t4").await.unwrap();
    m4.insert(vec![1.into(), 1.into()]).await.unwrap();

    sleep().await;

    let mut getter = g.view("q4").await.unwrap().into_reader_handle().unwrap();
    let res = getter
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res[0][0], 1.into());
    assert_eq!(res[0][1], 1.into());
    assert_eq!(res[0][2], 1.into());
    assert_eq!(res[0][3], 2.into());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reroutes_two_children_at_once() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("reroutes_two_children_at_once").await;
    let sql = vec![
        "
        create table t1 (a int, b int);",
        "create table t2 (c int, d int);
        ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    let sql1 = vec!["
        CREATE CACHE q1 FROM SELECT t1.a, t1.b, t2.c, t2.d FROM t1 INNER JOIN t2 ON t1.a = t2.c WHERE t1.b = ?;
        "];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql1.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());

    let sql2 = vec![
        "
        CREATE CACHE q2 FROM SELECT t1.a, t1.b, t2.c, t2.d FROM t1 INNER JOIN t2 ON t1.a = t2.c;",
        "CREATE CACHE q3 FROM SELECT t1.a, t1.b, t2.d FROM t1 INNER JOIN t2 ON t1.a = t2.c;
        ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql2.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());

    let mut m1 = g.table("t1").await.unwrap();
    let mut m2 = g.table("t2").await.unwrap();

    m1.insert(vec![1.into(), 2.into()]).await.unwrap();
    m2.insert(vec![1.into(), 1.into()]).await.unwrap();
    m2.insert(vec![3.into(), 3.into()]).await.unwrap();

    let mut g1 = g.view("q1").await.unwrap().into_reader_handle().unwrap();
    let r1 = g1
        .lookup(&[2i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    let mut g2 = g.view("q2").await.unwrap().into_reader_handle().unwrap();
    let r2 = g2
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    let mut g3 = g.view("q3").await.unwrap().into_reader_handle().unwrap();
    let r3 = g3
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    assert_eq!(
        r1,
        vec![vec![
            DfValue::Int(1),
            DfValue::Int(2),
            DfValue::Int(1),
            DfValue::Int(1)
        ]]
    );
    assert_eq!(
        r2,
        vec![vec![
            DfValue::Int(1),
            DfValue::Int(2),
            DfValue::Int(1),
            DfValue::Int(1)
        ]]
    );
    assert_eq!(
        r3,
        vec![vec![DfValue::Int(1), DfValue::Int(2), DfValue::Int(1)]]
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reroutes_same_migration() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_reuse_unsharded("reroutes_same_migration").await;
    let sql = vec!["
        create table t1 (a int, b int);", "create table t2 (c int, d int);", "CREATE CACHE q1 FROM SELECT t1.a, t1.b, t2.c, t2.d FROM t1 INNER JOIN t2 ON t1.a = t2.c WHERE t1.b = ?;", "CREATE CACHE q2 FROM SELECT t1.a, t1.b, t2.c, t2.d FROM t1 INNER JOIN t2 ON t1.a = t2.c;", "CREATE CACHE q3 FROM SELECT t1.b, t2.d FROM t1 INNER JOIN t2 ON t1.a = t2.c;
        "];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());

    let mut m1 = g.table("t1").await.unwrap();
    let mut m2 = g.table("t2").await.unwrap();

    m1.insert(vec![1.into(), 2.into()]).await.unwrap();
    m2.insert(vec![1.into(), 1.into()]).await.unwrap();
    m2.insert(vec![3.into(), 3.into()]).await.unwrap();

    let mut g1 = g.view("q1").await.unwrap().into_reader_handle().unwrap();
    let r1 = g1
        .lookup(&[2i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let mut g2 = g.view("q2").await.unwrap().into_reader_handle().unwrap();
    let r2 = g2
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let mut g3 = g.view("q3").await.unwrap().into_reader_handle().unwrap();
    let r3 = g3
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    assert_eq!(
        r1.into_vec(),
        vec![vec![
            DfValue::Int(1),
            DfValue::Int(2),
            DfValue::Int(1),
            DfValue::Int(1)
        ]]
    );
    assert_eq!(
        r2.into_vec(),
        vec![vec![
            DfValue::Int(1),
            DfValue::Int(2),
            DfValue::Int(1),
            DfValue::Int(1)
        ]]
    );
    assert_eq!(r3.into_vec(), vec![vec![DfValue::Int(2), DfValue::Int(1)]]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reroutes_dependent_children() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("reroutes_dependent_children").await;
    let sql = vec![
        "
        create table t1 (a int, b int);",
        "create table t2 (c int, d int);
        ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    let sql1 = vec!["
        CREATE CACHE q1 FROM SELECT t1.a, t1.b, t2.c, t2.d FROM t1 INNER JOIN t2 ON t1.a = t2.c WHERE t1.b = ?;
        "];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql1.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    let sql2 = vec![
        "
        CREATE CACHE q2 FROM SELECT t1.a, t1.b, t2.c, t2.d FROM t1 INNER JOIN t2 ON t1.a = t2.c;",
        "CREATE CACHE q3 FROM SELECT q2.a, q2.c FROM q2;
        ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql2.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());

    let mut m1 = g.table("t1").await.unwrap();
    let mut m2 = g.table("t2").await.unwrap();

    m1.insert(vec![1.into(), 2.into()]).await.unwrap();
    m2.insert(vec![1.into(), 1.into()]).await.unwrap();
    m2.insert(vec![3.into(), 3.into()]).await.unwrap();

    let mut g1 = g.view("q1").await.unwrap().into_reader_handle().unwrap();
    let r1 = g1
        .lookup(&[2i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    let mut g2 = g.view("q2").await.unwrap().into_reader_handle().unwrap();
    let r2 = g2
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    let mut g3 = g.view("q3").await.unwrap().into_reader_handle().unwrap();
    let r3 = g3
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    assert_eq!(
        r1,
        vec![vec![
            DfValue::Int(1),
            DfValue::Int(2),
            DfValue::Int(1),
            DfValue::Int(1)
        ]]
    );
    assert_eq!(
        r2,
        vec![vec![
            DfValue::Int(1),
            DfValue::Int(2),
            DfValue::Int(1),
            DfValue::Int(1)
        ]]
    );
    assert_eq!(r3, vec![vec![DfValue::Int(1), DfValue::Int(1)]]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reroutes_count() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_reuse_unsharded("reroutes_count").await;
    let sql = vec![
        "
            create table votes (user INT, id INT);",
        "CREATE CACHE q1 FROM select count(user) from votes where id = ? group by id;
            ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    let sql2 = vec![
        "
            CREATE CACHE q2 FROM select count(user) from votes group by id;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql2.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut m = g.table("votes").await.unwrap();
    let mut g1 = g.view("q1").await.unwrap().into_reader_handle().unwrap();
    let mut g2 = g.view("q2").await.unwrap().into_reader_handle().unwrap();

    m.insert(vec![1.into(), 1.into()]).await.unwrap();
    m.insert(vec![1.into(), 2.into()]).await.unwrap();
    m.insert(vec![1.into(), 3.into()]).await.unwrap();
    m.insert(vec![2.into(), 1.into()]).await.unwrap();

    sleep().await;

    let r1 = g1
        .lookup(&[1i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    let r2 = g2
        .lookup(&[0i64.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    assert_eq!(r1.into_vec(), vec![vec![DfValue::Int(2)]]);
    assert_eq!(
        r2.into_vec(),
        vec![
            vec![DfValue::Int(1)],
            vec![DfValue::Int(1)],
            vec![DfValue::Int(2)]
        ]
    );

    shutdown_tx.shutdown().await;
}

// This test replicates the `extend_recipe` path used when we need to resnapshot. The
// snapshotted DDL may vary slightly from the DDL propagated through the replicator but
// should not cause the extend_recipe to fail.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn overwrite_with_changed_recipe() {
    let (mut g, shutdown_tx) = {
        let builder = builder_for_tests();
        builder
            .start_local_custom(Arc::new(Authority::from(LocalAuthority::new_with_store(
                Arc::new(LocalAuthorityStore::new()),
            ))))
            .await
            .unwrap()
    };
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["CREATE TABLE t (col INT)"], Dialect::DEFAULT_MYSQL).unwrap(),
        )
        .await
        .is_ok()
    }
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE CACHE q FROM SELECT * FROM t"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE t (col INT COMMENT 'hi')"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    shutdown_tx.shutdown().await;
}

/// Tests that whenever we have at least two workers (including the leader), and the leader dies,
/// then the recovery is successful and all the nodes are correctly materialized.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "Flaky (ENG-2009)"]
async fn it_recovers_fully_materialized() {
    let authority_store = Arc::new(LocalAuthorityStore::new());

    let dir = tempfile::tempdir().unwrap();
    let persistence_params = PersistenceParameters::new(
        DurabilityMode::Permanent,
        Some("it_recovers_fully_materialized".to_string()),
        Some(dir.path().into()),
        None,
        0,
    );

    let start = || {
        let authority = Arc::new(Authority::from(LocalAuthority::new_with_store(
            authority_store.clone(),
        )));

        let mut g = builder_for_tests();
        g.set_persistence(persistence_params.clone());
        g.start(authority)
    };
    {
        let (mut g, shutdown_tx) = start().await.unwrap();
        g.backend_ready().await;

        {
            let sql = vec![
                "
                CREATE TABLE t (x INT);",
                "CREATE VIEW tv AS SELECT x, COUNT(*) FROM t GROUP BY x ORDER BY x;
            ",
            ];
            eventually! {
                g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
                    .await
                    .is_ok()
            };

            let mut mutator = g.table("t").await.unwrap();

            for i in 1..10 {
                mutator.insert(vec![(i % 3).into()]).await.unwrap();
            }
        }

        // Let writes propagate:
        sleep().await;
        shutdown_tx.shutdown().await;
    }

    let (mut g, shutdown_tx) = start().await.unwrap();
    g.backend_ready().await;

    {
        let mut getter = g.view("tv").await.unwrap().into_reader_handle().unwrap();

        // Make sure that the new graph contains the old writes
        let result = getter
            .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec();
        assert_eq!(result.len(), 3);
        assert_eq!(
            result,
            vec![
                vec![0.into(), 3.into()],
                vec![1.into(), 3.into()],
                vec![2.into(), 3.into()],
            ]
        );
    }
    // We add more stuff, to be sure everything is still working
    {
        let mut mutator = g.table("t").await.unwrap();

        for i in 1..10 {
            mutator.insert(vec![(i % 3).into()]).await.unwrap();
        }
    }
    {
        let mut getter = g.view("tv").await.unwrap().into_reader_handle().unwrap();
        // Make sure that the new graph contains the old writes
        let result = getter
            .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec();
        assert_eq!(
            result,
            vec![
                vec![0.into(), 6.into()],
                vec![1.into(), 6.into()],
                vec![2.into(), 6.into()],
            ]
        );
    }

    shutdown_tx.shutdown().await;
}

/// A drop must remove the base of a relation that is also recorded as non-replicated.
#[tokio::test(flavor = "multi_thread")]
async fn drop_removes_base_recorded_as_non_replicated() {
    fn rel(schema: &str, name: &str) -> Relation {
        Relation::new(Some(schema.into()), name.into())
    }

    let (mut g, shutdown_tx) =
        start_simple_unsharded("drop_removes_base_recorded_as_non_replicated").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE db.t (id int);"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };
    // The replicator records a relation as non-replicated without dropping it when it
    // rejects its CREATE TABLE, so the record can sit on top of a live base.
    let record = NonReplicatedRelation::new(rel("db", "t"));
    g.extend_recipe(ChangeList::from_change(
        Change::AddNonReplicatedRelation(record.clone()),
        Dialect::DEFAULT_MYSQL,
    ))
    .await
    .unwrap();

    g.extend_recipe(ChangeList::from_change(
        Change::Drop {
            name: rel("db", "t"),
            if_exists: false,
        },
        Dialect::DEFAULT_MYSQL,
    ))
    .await
    .unwrap();

    assert!(
        g.table(rel("db", "t")).await.is_err(),
        "the base outlived the drop"
    );
    assert!(
        !g.non_replicated_relations()
            .await
            .unwrap()
            .contains(&record),
        "the record outlived the drop"
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_drop_tables() {
    let (mut g, shutdown_tx) = start_simple_unsharded("simple_drop_tables").await;

    let create_table = vec![
        "
        CREATE TABLE table_1 (column_1 INT);",
        "CREATE TABLE table_2 (column_2 INT);",
        "CREATE CACHE t1 FROM SELECT * FROM table_1;
    ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(create_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    g.table("table_1").await.unwrap();
    g.table("table_2").await.unwrap();
    g.view("t1").await.unwrap();

    let drop_table = vec!["DROP TABLE table_1, table_2;"];
    // let drop_table = "CREATE TABLE table_4 (column_4 INT);";
    eventually! {
        g.extend_recipe(ChangeList::from_strings(drop_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    sleep().await;

    assert_table_not_found(g.table("table_1").await, "table_1");
    assert_table_not_found(g.table("table_2").await, "table_2");
    assert_view_not_found(g.view("t1").await, "t1");

    let create_new_table = vec!["CREATE TABLE table_3 (column_3 INT);"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(create_new_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    g.table("table_3").await.unwrap();

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn join_drop_tables() {
    let (mut g, shutdown_tx) = start_simple_unsharded("simple_drop_tables").await;

    let create_table = vec!["
        CREATE TABLE table_1 (column_1 INT, column_2 INT);", "CREATE TABLE table_2 (column_1 INT, column_2 INT);", "CREATE TABLE table_3 (column_1 INT, column_2 INT);", "CREATE CACHE t1 FROM SELECT table_1.column_1, table_3.column_1 FROM table_1 JOIN table_3 ON table_1.column_2 = table_3.column_2;
    "];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(create_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    g.table("table_1").await.unwrap();
    g.table("table_2").await.unwrap();
    g.table("table_3").await.unwrap();
    g.view("t1").await.unwrap();

    let drop_table = vec!["DROP TABLE table_1, table_2;"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(drop_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    sleep().await;

    assert_table_not_found(g.table("table_1").await, "table_1");
    assert_table_not_found(g.table("table_2").await, "table_2");
    g.table("table_3").await.unwrap();
    assert_view_not_found(g.view("t1").await, "t1");

    let create_new_table = vec!["CREATE TABLE table_1 (column_1 INT);"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(create_new_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    g.table("table_1").await.unwrap();

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_drop_tables_with_data() {
    let (mut g, shutdown_tx) = start_simple_unsharded("simple_drop_tables_with_data").await;

    let create_table = vec![
        "
        CREATE TABLE table_1 (column_1 INT);",
        "CREATE TABLE table_2 (column_2 INT);",
        "CREATE CACHE t1 FROM SELECT * FROM table_1;
    ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(create_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut table_1 = g.table("table_1").await.unwrap();
    table_1.insert(vec![11.into()]).await.unwrap();
    table_1.insert(vec![12.into()]).await.unwrap();

    let mut view = g.view("t1").await.unwrap().into_reader_handle().unwrap();
    eventually!(run_test: {
        view.lookup(&[0.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
    }, then_assert: |results| {
        assert!(!results.is_empty());
        assert_eq!(results[0][0], 11.into());
        assert_eq!(results[1][0], 12.into());
    });

    let drop_table = vec!["DROP TABLE table_1, table_2;"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(drop_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    assert_table_not_found(g.table("table_1").await, "table_1");
    assert_table_not_found(g.table("table_2").await, "table_2");
    assert_view_not_found(g.view("t1").await, "t1");

    let recreate_table = vec!["CREATE TABLE table_1 (column_1 INT);"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(recreate_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    g.table("table_1").await.unwrap();
    assert_view_not_found(g.view("t1").await, "t1");

    let recreate_query = vec!["CREATE CACHE t2 FROM SELECT * FROM table_1"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(recreate_query.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    sleep().await;

    let mut view = g.view("t2").await.unwrap().into_reader_handle().unwrap();
    let results = view
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert!(results.is_empty());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_drop_tables_with_persisted_data() {
    let mut builder = builder_for_tests();
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_path_buf();
    builder.set_persistence(PersistenceParameters::new(
        DurabilityMode::Permanent,
        Some("simple_drop_tables_with_persisted_data".to_string()),
        Some(path.clone()),
        None,
        0,
    ));
    let (mut g, shutdown_tx) = builder.start_local().await.unwrap();

    let create_table = vec![
        "
        CREATE TABLE table_1 (column_1 INT);",
        "CREATE TABLE table_2 (column_2 INT);",
        "CREATE CACHE t1 FROM SELECT * FROM table_1;
    ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(create_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    assert!(path.exists());

    let mut table_1_path = path.clone();
    table_1_path.push("simple_drop_tables_with_persisted_data-table_1-0.db");
    let mut table_2_path = path.clone();
    table_2_path.push("simple_drop_tables_with_persisted_data-table_2-0.db");
    eventually!(table_1_path.exists());
    eventually!(table_2_path.exists());

    let mut table_1 = g.table("table_1").await.unwrap();
    table_1.insert(vec![11.into()]).await.unwrap();
    table_1.insert(vec![12.into()]).await.unwrap();

    let mut view = g.view("t1").await.unwrap().into_reader_handle().unwrap();
    let results = view
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert!(!results.is_empty());
    assert_eq!(results[0][0], 11.into());
    assert_eq!(results[1][0], 12.into());

    let drop_table = vec!["DROP TABLE table_1, table_2;"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(drop_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    assert_table_not_found(g.table("table_1").await, "table_1");
    assert_table_not_found(g.table("table_2").await, "table_2");
    assert_view_not_found(g.view("t1").await, "t1");

    eventually!(!table_1_path.exists());
    eventually!(!table_2_path.exists());

    let recreate_table = vec!["CREATE TABLE table_1 (column_1 INT);"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(recreate_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };
    g.table("table_1").await.unwrap();
    assert_view_not_found(g.view("t1").await, "t1");

    let recreate_query = vec!["CREATE CACHE t2 FROM SELECT * FROM table_1"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(recreate_query.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    sleep().await;

    let mut view = g.view("t2").await.unwrap().into_reader_handle().unwrap();
    let results = view
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();
    assert!(results.into_vec().is_empty());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn create_and_drop_table() {
    let (mut g, shutdown_tx) = start_simple_unsharded("create_and_drop_table").await;
    let create_table = vec![
        "
        CREATE TABLE table_1 (column_1 INT);",
        "CREATE TABLE table_2 (column_2 INT);",
        "CREATE TABLE table_3 (column_3 INT);",
        "DROP TABLE table_1, table_2;",
        "CREATE TABLE table_1 (column_1 INT);",
        "CREATE TABLE table_4 (column_4 INT);
    ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(create_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    g.table("table_1").await.unwrap();
    assert_table_not_found(g.table("table_2").await, "table_2");
    g.table("table_3").await.unwrap();
    g.table("table_4").await.unwrap();

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_and_recreate_different_columns() {
    let (mut g, shutdown_tx) = start_simple_unsharded("create_and_drop_table").await;
    let create_table = vec![
        "
        CREATE TABLE table_1 (column_1 INT);",
        "DROP TABLE table_1;",
        "CREATE TABLE table_1 (column_1 INT, column_2 INT);",
        "CREATE CACHE t1 FROM SELECT * FROM table_1;
    ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(create_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut table = g.table("table_1").await.unwrap();
    table.insert(vec![11.into(), 12.into()]).await.unwrap();

    let mut view = g.view("t1").await.unwrap().into_reader_handle().unwrap();
    eventually!(
        run_test: {
            view.lookup(&[0.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |results| {
            assert!(!results.is_empty());
            assert_eq!(results[0][0], 11.into());
            assert_eq!(results[0][1], 12.into());
        }
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_dry_run() {
    let (mut g, shutdown_tx) = start_simple_unsharded("simple_dry_run").await;
    let query = vec![
        "CREATE TABLE table_1 (column_1 INT);",
        "CREATE CACHE t1 FROM SELECT * FROM table_1;",
    ];
    let res = g
        .dry_run(ChangeList::from_strings(query, Dialect::DEFAULT_MYSQL).unwrap())
        .await;
    res.unwrap();
    g.table("table_1").await.unwrap_err();
    g.view("t1").await.unwrap_err();

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_dry_run_unsupported() {
    let (mut g, shutdown_tx) = start_simple_unsharded("simple_dry_run").await;
    let query = vec![
        "CREATE TABLE table_1 (column_1 INT);",
        "CREATE CACHE t1 FROM SELECT * FROM table_1;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(query.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    }

    g.table("table_1").await.unwrap();
    g.view("t1").await.unwrap();

    let unsupported_query = vec!["CREATE CACHE FROM SELECT 1"];
    let res = g
        .dry_run(ChangeList::from_strings(unsupported_query, Dialect::DEFAULT_MYSQL).unwrap())
        .await;
    assert!(match res {
        Err(RpcFailed { source, .. }) => match source.as_ref() {
            SelectQueryCreationFailed { source, .. } =>
                matches!(source.as_ref(), ReadySetError::Unsupported(_)),
            _ => false,
        },
        _ => false,
    });

    shutdown_tx.shutdown().await;
}

/// A cache keyed on a view's aggregate output needs that aggregate in full, which an aggregate
/// already partial for another cache cannot be. The migration is refused as unsupported, so the
/// adapter records the query as unsupported, and the existing cache keeps serving.
#[tokio::test(flavor = "multi_thread")]
async fn lookup_on_a_partial_aggregates_output_is_unsupported() {
    let (mut g, shutdown_tx) =
        start_simple_unsharded("lookup_on_a_partial_aggregates_output_is_unsupported").await;
    let sql = vec![
        "CREATE TABLE a (x int, y int);",
        "CREATE VIEW v AS SELECT a.x, count(*) AS n FROM a GROUP BY a.x;",
        "CREATE CACHE q1 FROM SELECT v.n FROM v WHERE v.x = ?;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut a = g.table("a").await.unwrap();
    a.insert_many(vec![
        vec![1.into(), 10.into()],
        vec![1.into(), 11.into()],
        vec![2.into(), 12.into()],
    ])
    .await
    .unwrap();
    sleep().await;

    let mut q1 = g.view("q1").await.unwrap().into_reader_handle().unwrap();
    let n_for = |rows: Vec<Vec<DfValue>>| rows.into_iter().map(|r| r[0].clone()).collect_vec();
    let rows = q1
        .lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(n_for(rows), vec![DfValue::from(2)]);

    let err = g
        .extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE CACHE q4 FROM SELECT v.x, v.n FROM v WHERE v.n = ?;"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .expect_err("a lookup on the partial aggregate's output should be refused");
    assert!(err.caused_by_unsupported(), "got: {err}");
    assert!(
        !err.any_cause(|e| matches!(e, ReadySetError::Internal(_))),
        "got: {err}"
    );

    a.insert(vec![1.into(), 13.into()]).await.unwrap();
    sleep().await;
    let rows = q1
        .lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(n_for(rows), vec![DfValue::from(3)]);
    let rows = q1
        .lookup(&[2.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(n_for(rows), vec![DfValue::from(1)]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multiple_simultaneous_migrations() {
    let (mut g, shutdown_tx) = start_simple_unsharded("multiple_simultaneous_migrations").await;
    let mut g2 = g.clone();

    eventually! {
        g.extend_recipe(ChangeList::from_change(
            Change::CreateTable {
                statement: parse_create_table(
                    readyset_sql::Dialect::MySQL,
                    "CREATE TABLE t (x int, y int)",
                )
                .unwrap(),
                pg_meta: None,
            },
            Dialect::DEFAULT_MYSQL,
        ))
        .await
        .is_ok()
    }

    let mut t = g.table("t").await.unwrap();

    t.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(2)],
        vec![DfValue::from(3), DfValue::from(4)],
    ])
    .await
    .unwrap();

    eventually! {
        let (r1, r2) = join!(
            g.extend_recipe(ChangeList::from_change(
                Change::CreateCache(CreateCache {
                    name: Some("q1".into()),
                    statement: Box::new(
                        parse_select(readyset_sql::Dialect::MySQL, "SELECT * FROM t WHERE x = ?")
                            .unwrap()
                    ),
                    trx_cache_policy: readyset_sql::ast::TrxCachePolicy::Never,
                    schema_generation_used: None,
                    topk_buffer_multiplier: None,
                }),
                Dialect::DEFAULT_MYSQL
            )),
            g2.extend_recipe(ChangeList::from_change(
                Change::CreateCache(CreateCache {
                    name: Some("q2".into()),
                    statement: Box::new(
                        parse_select(readyset_sql::Dialect::MySQL, "SELECT * FROM t WHERE y = ?")
                            .unwrap()
                    ),
                    trx_cache_policy: readyset_sql::ast::TrxCachePolicy::Never,
                    schema_generation_used: None,
                    topk_buffer_multiplier: None,
                }),
                Dialect::DEFAULT_MYSQL
            ))
        );
        r1.is_ok() && r2.is_ok()
    }

    let mut q1 = g.view("q1").await.unwrap().into_reader_handle().unwrap();
    let mut q2 = g.view("q1").await.unwrap().into_reader_handle().unwrap();

    let res1 = q1
        .lookup(&[1.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    let res2 = q2
        .lookup(&[3.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();

    assert_eq!(res1, vec![vec![1.into(), 2.into()]]);
    assert_eq!(res2, vec![vec![3.into(), 4.into()]]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_view() {
    let (mut g, shutdown_tx) = start_simple_unsharded("drop_view").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (id int);",
                    "CREATE CACHE t1_view FROM SELECT * FROM t1;",
                ],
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
                vec!["CREATE CACHE t1_select FROM SELECT * FROM t1_view"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    };

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["DROP CACHE t1_select;"], Dialect::DEFAULT_MYSQL).unwrap(),
        )
        .await
        .is_ok()
    };

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["DROP VIEW t1_view;"], Dialect::DEFAULT_MYSQL).unwrap(),
        )
        .await
        .is_ok()
    };

    eventually! {
        let res = g
            .extend_recipe(
                ChangeList::from_strings(
                    vec!["CREATE CACHE t1_select FROM SELECT * FROM t1_view"],
                    Dialect::DEFAULT_MYSQL,
                )
                .unwrap(),
            )
            .await;
        res.is_err_and(|e| e.to_string().contains("t1_view"))
    };

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_view_schema_qualified() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("drop_view_schema_qualified").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE public.t1 (id int);",
                    "CREATE VIEW public.t1_view AS SELECT * FROM public.t1;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE CACHE t1_select FROM SELECT * FROM t1_view"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap()
            .with_schema_search_path(vec!["public".into()]),
        )
        .await
        .is_ok()
    }

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["DROP VIEW public.t1_view;"], Dialect::DEFAULT_MYSQL)
                .unwrap(),
        )
        .await
        .is_ok()
    }

    g.view("t1_select").await.unwrap_err();

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn read_from_dropped_query() {
    let (mut g, shutdown_tx) = start_simple_unsharded("read_from_dropped_query").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (id int);",
                    "CREATE CACHE q FROM SELECT id FROM t1;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut view = g.view("q").await.unwrap().into_reader_handle().unwrap();

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["DROP TABLE t1;"], Dialect::DEFAULT_MYSQL).unwrap(),
        )
            .await
            .is_ok()
    }

    let view_res = view.lookup(&[0.into()], Dialect::DEFAULT_MYSQL).await;
    assert!(view_res.is_err());
    assert!(view_res.err().unwrap().caused_by_view_destroyed());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn double_create_table_with_multiple_modifications() {
    let (mut g, shutdown_tx) = start_simple_unsharded("double_create_table_add_column").await;

    let create_table = vec![
        "CREATE TABLE table_1 (column_1 INT, column_2 TEXT, column_3 TEXT, column_4 TEXT);",
        "CREATE CACHE t1 FROM SELECT * FROM table_1;",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(create_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut table = g.table("table_1").await.unwrap();
    table
        .insert(vec![11.into(), "12".into(), "13".into(), "14".into()])
        .await
        .unwrap();
    table
        .insert(vec![21.into(), "22".into(), "23".into(), "24".into()])
        .await
        .unwrap();

    let new_table = vec!["CREATE TABLE table_1 (alternative_col_1 TEXT);"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(new_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    // Altering a table currently means we delete and recreate the whole thing.
    g.view("t1").await.unwrap_err();

    let recreate_view = vec!["CREATE CACHE t1 FROM SELECT * FROM table_1;"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(recreate_view.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut view = g.view("t1").await.unwrap().into_reader_handle().unwrap();
    let results = view
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert!(results.is_empty());

    let mut table = g.table("table_1").await.unwrap();
    // This should fail as we currently have different columns than before
    table
        .insert(vec![11.into(), "12".into(), "13".into(), "14".into()])
        .await
        .unwrap_err();

    table
        .insert_many(vec![vec!["11".into()], vec!["21".into()]])
        .await
        .unwrap();

    sleep().await;
    let results = view
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert!(!results.is_empty());
    assert_eq!(results[0][0], "11".into());
    assert_eq!(results[1][0], "21".into());

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn double_identical_create_table() {
    let (mut g, shutdown_tx) = start_simple_unsharded("double_create_table_add_column").await;

    let create_table = vec![
        "
        CREATE TABLE table_1 (column_1 INT);",
        "CREATE CACHE t1 FROM SELECT * FROM table_1;
    ",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(create_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut table = g.table("table_1").await.unwrap();
    table
        .insert_many(vec![vec![1.into()], vec![2.into()], vec![3.into()]])
        .await
        .unwrap();

    let new_table = vec!["CREATE TABLE table_1 (column_1 INT);"];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(new_table.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    // Although `extend_recipe` shouldn't return until the migration is finished and the point is to
    // make sure it didn't affect the existing cache, let's be a bit more sure everything is
    // settled. The other possibility we've seen is the inserts above taking a while to propagate;
    // hence both this preliminary sleep *and* retrying with `eventually!` below.
    sleep().await;

    let mut view = g.view("t1").await.unwrap().into_reader_handle().unwrap();

    eventually!(
        run_test: {
            view.lookup(&[0.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |results| {
            assert!(!results.is_empty());
            assert_eq!(results[0][0], 1.into());
            assert_eq!(results[1][0], 2.into());
            assert_eq!(results[2][0], 3.into());
        }
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multiple_schemas_explicit() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("multiple_schemas_explicit").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE schema_1.t (id int, val int);",
                    "CREATE TABLE schema_2.t (id int, val int);",
                    "CREATE CACHE q FROM
                     SELECT schema_1.t.val AS val1, schema_2.t.val as val2
                     FROM schema_1.t JOIN schema_2.t
                     ON schema_1.t.id = schema_2.t.id",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut schema_1_t = g
        .table(Relation::new(Some("schema_1".into()), "t".into()))
        .await
        .unwrap();
    let mut schema_2_t = g
        .table(Relation::new(Some("schema_2".into()), "t".into()))
        .await
        .unwrap();
    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();

    schema_1_t
        .insert(vec![DfValue::from(1), DfValue::from("schema_1")])
        .await
        .unwrap();
    schema_2_t
        .insert(vec![DfValue::from(1), DfValue::from("schema_2")])
        .await
        .unwrap();

    eprintln!("{}", g.graphviz(Default::default()).await.unwrap());

    eventually!(
        run_test: {
            q.lookup(&[0.into()], Dialect::DEFAULT_MYSQL).await.unwrap().into_vec()
        },
        then_assert: |res| {
            assert_eq!(
                res,
                vec![vec![DfValue::from("schema_1"), DfValue::from("schema_2")]]
            );
        }
    );

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multiple_aggregates_and_predicates() {
    let (mut g, shutdown_tx) = start_simple_unsharded("multiple_aggregates_and_predicates").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t (a int, b int, c int);",
                    "CREATE CACHE q FROM
                     SELECT count(t.a), min(t.b) FROM t WHERE (t.a) = (t.c) AND (t.b) = (t.c)",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    let mut t = g.table("t").await.unwrap();
    t.insert_many(vec![
        vec![DfValue::None, DfValue::from(5), DfValue::from(5)],
        vec![DfValue::from(4), DfValue::from(4), DfValue::from(4)],
        vec![DfValue::from(1), DfValue::from(3), DfValue::from(3)],
        vec![DfValue::from(2), DfValue::from(1), DfValue::from(2)],
    ])
    .await
    .unwrap();

    let mut q = g.view("q").await.unwrap().into_reader_handle().unwrap();
    let res = q
        .lookup(&[0.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res, vec![vec![DfValue::from(1), DfValue::from(4)]]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cascade_drop_view() {
    let (mut g, shutdown_tx) = start_simple_unsharded("cascade_drop_view").await;
    let sql = vec![
        "CREATE TABLE t1 (a int, b int);",
        "CREATE TABLE t2 (c int, d int);",
        "CREATE TABLE t3 (e int, f int);",
        "CREATE VIEW v1 AS SELECT a, b FROM t1;",
        "CREATE VIEW v2 AS SELECT a, c FROM v1 JOIN t2 ON v1.b = t2.d;",
        "CREATE VIEW v3 AS SELECT a, e FROM v2 JOIN t3 ON v2.c = t3.f;",
        // Reads `v3` alone, which still reaches `v2`, so dropping `v2` cascades here as before.
        // Joining `v1` to `v2` instead would be refused: `v1` is a bare projection the self-join
        // rule walks through, so both inputs appear to resolve at `t1`.  That refusal is wider
        // than the hazard -- the shape measures correct -- and narrowing the rule is its own
        // change; see `known_core_limitations.md`.
        "CREATE CACHE q FROM SELECT a, e FROM v3",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut t1 = g.table("t1").await.unwrap();
    g.table("t2").await.unwrap();
    g.table("t3").await.unwrap();
    g.view("q").await.unwrap();

    t1.insert_many(vec![
        vec![DfValue::from(1), DfValue::from(2)],
        vec![DfValue::from(3), DfValue::from(4)],
    ])
    .await
    .unwrap();

    eventually! {
        g.extend_recipe(ChangeList::from_change(
            Change::Drop {
                name: "v2".into(),
                if_exists: false,
            },
            Dialect::DEFAULT_MYSQL,
        ))
        .await
        .is_ok()
    };

    g.table("t1").await.unwrap();
    g.table("t2").await.unwrap();
    g.table("t3").await.unwrap();
    g.view("q").await.unwrap_err();

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn views_out_of_order() {
    let (mut g, shutdown_tx) = start_simple_unsharded("cascade_drop_view").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(vec!["CREATE TABLE t1 (x int);"], Dialect::DEFAULT_MYSQL).unwrap(),
        )
            .await
            .is_ok()
    }

    // two views, one of which references the other, migrated out of order (with the referencing
    // view added before the referenced view)
    eventually! {
        g.extend_recipe(ChangeList::from_change(
            Change::CreateView(
                parse_create_view(
                    readyset_sql::Dialect::MySQL,
                    "CREATE VIEW v2 AS SELECT x FROM v1",
                )
                .unwrap(),
            ),
            Dialect::DEFAULT_MYSQL,
        ))
        .await
        .is_ok()
    }

    eventually! {
        g.extend_recipe(ChangeList::from_change(
            Change::CreateView(
                parse_create_view(
                    readyset_sql::Dialect::MySQL,
                    "CREATE VIEW v1 AS SELECT x FROM t1",
                )
                    .unwrap(),
            ),
            Dialect::DEFAULT_MYSQL,
        ))
        .await
        .is_ok()
    }

    eventually! {
        g.extend_recipe(ChangeList::from_change(
            Change::create_cache(
                "q",
                parse_select(readyset_sql::Dialect::MySQL, "SELECT x FROM v2").unwrap(),
                readyset_sql::ast::TrxCachePolicy::Never,
                None,
                None,
            ),
            Dialect::DEFAULT_MYSQL,
        ))
        .await
        .is_ok()
    }

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn view_resolves_in_its_catalog() {
    let (mut g, shutdown_tx) = start_simple_unsharded("view_resolves_in_its_catalog").await;
    let db2 = Some(ast::SqlIdentifier::from("db2"));
    let table = Relation::new(Some("public".into()), "t".into());

    let url_t =
        parse_create_table(SqlDialect::PostgreSQL, "CREATE TABLE public.t (x int)").unwrap();
    let mut db2_t = url_t.clone();
    db2_t.table.catalog = db2.clone();
    // `v2` reads `v1`, so compiling `v2` also compiles `v1` in db2.
    let mut v1 = parse_create_view(
        SqlDialect::PostgreSQL,
        "CREATE VIEW public.v1 AS SELECT x FROM t",
    )
    .unwrap();
    v1.name.catalog = db2.clone();
    let mut v2 = parse_create_view(
        SqlDialect::PostgreSQL,
        "CREATE VIEW public.v2 AS SELECT x FROM v1",
    )
    .unwrap();
    v2.name.catalog = db2.clone();
    let search_path: Vec<ast::SqlIdentifier> = vec!["public".into()];
    let changes = vec![
        Change::CreateTable {
            statement: url_t,
            pg_meta: None,
        },
        Change::CreateTable {
            statement: db2_t,
            pg_meta: None,
        },
        Change::CreateView(v1),
        Change::CreateView(v2),
    ];
    g.extend_recipe(
        ChangeList::from_changes(changes, Dialect::DEFAULT_POSTGRESQL)
            .with_schema_search_path(search_path.clone()),
    )
    .await
    .unwrap();

    let q = Relation::from("q").with_catalog(db2.clone());
    let cache = Change::create_cache(
        q.clone(),
        parse_select(SqlDialect::PostgreSQL, "SELECT x FROM v2").unwrap(),
        ast::TrxCachePolicy::Never,
        None,
        None,
    );
    g.extend_recipe(
        ChangeList::from_change(cache, Dialect::DEFAULT_POSTGRESQL)
            .with_schema_search_path(search_path)
            .with_catalog(db2.clone()),
    )
    .await
    .unwrap();

    let mut url_t = g.table(table.clone()).await.unwrap();
    url_t.insert(vec![DfValue::from(1)]).await.unwrap();
    let mut db2_t = g.table(table.with_catalog(db2)).await.unwrap();
    db2_t.insert(vec![DfValue::from(2)]).await.unwrap();

    let mut q = g.view(q).await.unwrap().into_reader_handle().unwrap();
    let res = q
        .lookup(&[0.into()], Dialect::DEFAULT_POSTGRESQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res, vec![vec![DfValue::from(2)]]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cache_resolves_in_changelist_catalog() {
    let (mut g, shutdown_tx) = start_simple_unsharded("cache_resolves_in_changelist_catalog").await;
    let db2 = Some(ast::SqlIdentifier::from("db2"));
    let table = Relation::new(Some("public".into()), "t".into());
    let search_path: Vec<ast::SqlIdentifier> = vec!["public".into()];

    let url_t =
        parse_create_table(SqlDialect::PostgreSQL, "CREATE TABLE public.t (x int)").unwrap();
    let mut db2_t = url_t.clone();
    db2_t.table.catalog = db2.clone();
    let tables = vec![
        Change::CreateTable {
            statement: url_t,
            pg_meta: None,
        },
        Change::CreateTable {
            statement: db2_t,
            pg_meta: None,
        },
    ];
    g.extend_recipe(ChangeList::from_changes(
        tables,
        Dialect::DEFAULT_POSTGRESQL,
    ))
    .await
    .unwrap();

    // The same statement in two catalogs gives two caches.
    for (name, catalog) in [("q", None), ("q_db2", db2.clone())] {
        let cache = Change::create_cache(
            name,
            parse_select(SqlDialect::PostgreSQL, "SELECT x FROM t").unwrap(),
            ast::TrxCachePolicy::Never,
            None,
            None,
        );
        g.extend_recipe(
            ChangeList::from_change(cache, Dialect::DEFAULT_POSTGRESQL)
                .with_schema_search_path(search_path.clone())
                .with_catalog(catalog),
        )
        .await
        .unwrap();
    }

    let mut url_t = g.table(table.clone()).await.unwrap();
    url_t.insert(vec![DfValue::from(1)]).await.unwrap();
    let mut db2_t = g.table(table.with_catalog(db2.clone())).await.unwrap();
    db2_t.insert(vec![DfValue::from(2)]).await.unwrap();

    for (name, catalog, expected) in [("q", None, 1), ("q_db2", db2, 2)] {
        let name = Relation::from(name);
        let request = ViewCreateRequest::new(
            parse_select(SqlDialect::PostgreSQL, "SELECT x FROM t").unwrap(),
            search_path.clone(),
        )
        .with_catalog(catalog);
        let info = g
            .views_info(vec![request], Dialect::DEFAULT_POSTGRESQL)
            .await
            .unwrap();
        assert_eq!(info[0].as_ref().map(|info| info.name()), Some(&name));

        let mut q = g.view(name).await.unwrap().into_reader_handle().unwrap();
        eventually!(run_test: {
            q.lookup(&[0.into()], Dialect::DEFAULT_POSTGRESQL)
                .await
                .unwrap()
                .into_vec()
        }, then_assert: |res| {
            assert_eq!(res, vec![vec![DfValue::from(expected)]]);
        });
    }

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn evict_single() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("evict_single").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE t1 (x int, y int);"],
                Dialect::DEFAULT_MYSQL,
            )
                .unwrap(),
        )
        .await
        .is_ok()
    }

    eventually! {
        g.extend_recipe(ChangeList::from_change(
            Change::create_cache(
                "q",
                parse_select(readyset_sql::Dialect::MySQL, "SELECT x FROM t1 where y = ?").unwrap(),
                readyset_sql::ast::TrxCachePolicy::Never,
                None,
                None,
            ),
            Dialect::DEFAULT_MYSQL,
        ))
        .await
        .is_ok()
    }

    // insert and query to get an item in state
    let mut t = g.table("t1").await.unwrap();
    let mut rh = g.view("q").await.unwrap().into_reader_handle().unwrap();
    t.insert(vec![1.into(), 2.into()]).await.unwrap();
    let res = rh
        .lookup(&[2.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res, vec![vec![DfValue::from(1)]]);

    // Call /evict_random and ensure we get the key we just looked up. Ignores the Tag and
    // DomainIndex since those are not deterministic.
    let eviction = g.evict_single(None).await.unwrap().unwrap();
    assert_eq!(eviction.key, vec![2.into()]);

    // The next call should return None, because the eviction will hit a hole
    assert!(g
        .evict_single(Some(eviction.clone()))
        .await
        .unwrap()
        .is_none());

    // Lookup again to fill the hole
    let res = rh
        .lookup(&[2.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res, vec![vec![DfValue::from(1)]]);

    // Evicting by key should now succeed
    let eviction = g.evict_single(Some(eviction)).await.unwrap().unwrap();
    assert_eq!(eviction.key, vec![2.into()]);

    // Make sure nothing went so wrong that we can't lookup again
    let res = rh
        .lookup(&[2.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res, vec![vec![DfValue::from(1)]]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reader_size_metric_follows_fills_and_evictions() {
    register_metric_recorder();
    let (mut g, shutdown_tx) = start_simple_unsharded("reader_size_metric").await;
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE t1 (x int, y int);",
                    "CREATE CACHE reader_size_metric FROM SELECT x FROM t1 WHERE y = ?;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }
    let mut t = g.table("t1").await.unwrap();
    let mut rh = g
        .view("reader_size_metric")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    t.insert(vec![1.into(), 2.into()]).await.unwrap();
    rh.lookup(&[2.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap();

    let metrics = readyset_metrics::metrics_handle().expect("recorder installed");
    let size = || {
        let [size] = metrics.gauges(
            [metric::READER_STATE_SIZE_BYTES],
            [("name", "reader_size_metric")],
        );
        size.get()
    };
    eventually!({ size() > 0.0 });
    let filled = size();

    g.evict_single(None).await.unwrap().unwrap();
    eventually!({ size() < filled });

    shutdown_tx.shutdown().await;
}

/// `evict_key` takes one key out of one node and leaves the node's other keys. The evicted key is
/// a hole there until a read fills it again. `evict_key` refuses a fully materialized node and a
/// key that does not fit the node's index.
#[tokio::test(flavor = "multi_thread")]
async fn evict_key() {
    let (mut g, shutdown_tx) = start_simple_unsharded("evict_key").await;
    g.extend_recipe(
        ChangeList::from_strings(
            vec![
                "CREATE TABLE t (id int PRIMARY KEY, y int)",
                "CREATE CACHE q FROM SELECT count(*) AS n FROM t WHERE y = ?",
                "CREATE TABLE u (id int PRIMARY KEY, y int)",
                "CREATE CACHE f FROM SELECT y, count(*) AS n FROM u GROUP BY y",
            ],
            Dialect::DEFAULT_MYSQL,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let mut t = g.table("t").await.unwrap();
    t.insert(int_row(&[1, 2])).await.unwrap();
    t.insert(int_row(&[2, 3])).await.unwrap();
    let (read, other) = (CacheRead::at("q", 2, &["n"]), CacheRead::at("q", 3, &["n"]));
    eventually!(
        run_test: { (cache_rows(&mut g, &read).await, cache_rows(&mut g, &other).await) },
        then_assert: |rows| assert_eq!(rows, (vec![int_row(&[1])], vec![int_row(&[1])]))
    );

    let full = g.materialization_info_for_cache("f".into()).await.unwrap();
    let full = full
        .iter()
        .find(|m| !m.partial && m.node_description.starts_with("|*|"))
        .unwrap_or_else(|| panic!("expected a fully materialized |*| node in {full:#?}"))
        .node_index;
    g.evict_key(full, vec![2.into()]).await.unwrap_err();

    let count = partial_node(&mut g, "q", "|*|").await;
    g.evict_key(count, vec![]).await.unwrap_err();
    g.evict_key(count, vec![2.into(), 3.into()])
        .await
        .unwrap_err();
    assert!(g.evict_key(count, vec![2.into()]).await.unwrap());
    assert!(!g.evict_key(count, vec![2.into()]).await.unwrap());
    assert!(g.evict_key(count, vec![3.into()]).await.unwrap());
    // A read fills the hole only once the reader has dropped the key, after the call returns.
    eventually!(
        run_test: {
            assert_eq!(cache_rows(&mut g, &read).await, vec![int_row(&[1])]);
            g.evict_key(count, vec![2.into()]).await.unwrap()
        },
        then_assert: |evicted| assert!(evicted)
    );
    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn evict_single_intermediate_state() {
    readyset_tracing::init_test_logging();
    let (mut g, shutdown_tx) = start_simple_unsharded("evict_single_intermediate_state").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE t1 (x int, y int);"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    // A partially stateful intermediary node will be generated to satisfy the aggregate
    // Note: if an update to dataflow causes this migration to generate other than exactly two
    // partially stateful nodes, the test will break.
    eventually! {
        g.extend_recipe(ChangeList::from_change(
            Change::create_cache(
                "q",
                parse_select(
                    readyset_sql::Dialect::MySQL,
                    "SELECT sum(x) FROM t1 WHERE y = ?",
                )
                    .unwrap(),
                readyset_sql::ast::TrxCachePolicy::Never,
                None,
                None,
            ),
            Dialect::DEFAULT_MYSQL,
        ))
        .await
        .is_ok()
    }

    // insert and query to get an item in state
    let mut t = g.table("t1").await.unwrap();
    let mut rh = g.view("q").await.unwrap().into_reader_handle().unwrap();
    t.insert(vec![1.into(), 2.into()]).await.unwrap();
    let res = rh
        .lookup(&[2.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res, vec![vec![DfValue::from(Decimal::new(10, 1))]]);

    // Call /evict_random and ensure we get the key we just looked up. Ignores the Tag and
    // DomainIndex since those are not deterministic.
    let eviction1 = g.evict_single(None).await.unwrap().unwrap();
    assert_eq!(eviction1.key, vec![2.into()]);

    // Call /evict_random again. The rpc will return None if we previously evicted from intermediate
    // state. Otherwise, the result will reflect an eviction from intermediate state.
    //
    // We sleep to allow the eviction to propagate to the reader if we triggered the eviction at the
    // intermediate state.
    sleep().await;
    let eviction2 = g.evict_single(None).await.unwrap();
    let intermediate_eviction = match eviction2 {
        // We evicted from reader and then the intermediate state
        Some(eviction) => eviction,
        // We evicted from intermediate state first, then found a hole in the reader
        None => eviction1,
    };

    // The next call to evict from intermediate state should return None, because the eviction will
    // hit a hole
    assert!(g
        .evict_single(Some(intermediate_eviction.clone()))
        .await
        .unwrap()
        .is_none());

    // Lookup again to fill the hole
    let res = rh
        .lookup(&[2.into()], Dialect::DEFAULT_MYSQL)
        .await
        .unwrap()
        .into_vec();
    assert_eq!(res, vec![vec![DfValue::from(Decimal::new(10, 1))]]);

    // Evicting by key should now succeed
    let eviction = g
        .evict_single(Some(intermediate_eviction))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(eviction.key, vec![2.into()]);

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn check_supported_mysql_storage_engines() {
    let (mut g, shutdown_tx) = start_simple_unsharded("unsupported_engine").await;

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE test (value double) ENGINE=MEMORY;"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_err_and(|e| !matches!(e, ReadySetError::SchemaGenerationMismatch { .. }))
    };

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec!["CREATE TABLE test (value double) ENGINE=innodb;"],
                Dialect::DEFAULT_MYSQL,
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    shutdown_tx.shutdown().await;
}

/// Test window function queries that filter on the generated output column.
/// These patterns previously caused "partially overlapping partial indices" errors
/// during migration (REA-6092, REA-5942). The bug occurred because:
/// 1. Range filters (<=) on the output column create BTreeMap indices
/// 2. Window's suggest_indexes returned HashMap indices
/// 3. The index type mismatch caused the partial overlap validation to fail
#[tokio::test(flavor = "multi_thread")]
async fn window_output_column_filter_patterns() {
    let authority_store = Arc::new(LocalAuthorityStore::new());
    let authority = Arc::new(Authority::from(LocalAuthority::new_with_store(
        authority_store,
    )));
    let mut builder = Builder::for_tests();
    builder.set_dialect(SqlDialect::MySQL);
    builder.set_persistence(get_persistence_params(
        "window_output_column_filter_patterns",
    ));
    builder.set_parsing_preset(ParsingPreset::OnlySqlparser);
    builder.set_mixed_comparisons(true);
    let (mut g, shutdown_tx) = builder.start_local_custom(authority.clone()).await.unwrap();

    // Test 1: Simple count with ROW_NUMBER filter (REA-6092)
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings_with_config(
                vec![
                    "CREATE TABLE t1 (id int PRIMARY KEY)",
                    "CREATE CACHE q1 FROM SELECT count(*) FROM (
                         SELECT ROW_NUMBER() OVER() AS rn FROM t1
                     ) AS inner_q WHERE inner_q.rn <= ?",
                ],
                Dialect::DEFAULT_MYSQL,
                ParsingPreset::OnlySqlparser.into_config(),
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    // Test 2: Filter on BOTH partition column AND output column (REA-6092)
    // Combining = and <= creates a BTreeMap index that triggers the bug.
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings_with_config(
                vec![
                    "CREATE TABLE products (id int PRIMARY KEY, category varchar(255), qty int)",
                    "CREATE CACHE q2 FROM SELECT * FROM (
SELECT *, ROW_NUMBER() OVER (PARTITION BY category ORDER BY qty) AS rn
FROM products
) ranked WHERE category = ? AND rn <= ?",
                ],
                Dialect::DEFAULT_MYSQL,
                ParsingPreset::OnlySqlparser.into_config(),
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    // Test 3: DISTINCT with DENSE_RANK and range filter (REA-5942)
    eventually! {
        g.extend_recipe(
            ChangeList::from_strings_with_config(
                vec![
                    "CREATE TABLE t3 (id int PRIMARY KEY, val int)",
                    "CREATE CACHE q3 FROM SELECT DISTINCT val FROM (
SELECT val, DENSE_RANK() OVER (ORDER BY val DESC) AS rnk
FROM t3
) AS Olap WHERE rnk <= ?",
                ],
                Dialect::DEFAULT_MYSQL,
                ParsingPreset::OnlySqlparser.into_config(),
            )
            .unwrap(),
        )
        .await
        .is_ok()
    }

    // Verify all views were created
    g.view("q1").await.expect("q1 should be accessible");
    g.view("q2").await.expect("q2 should be accessible");
    g.view("q3").await.expect("q3 should be accessible");

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn create_type_requires_schema() {
    let (mut g, shutdown_tx) = start_simple_unsharded("create_type_requires_schema").await;

    eventually! {
        let res = g
            .extend_recipe(ChangeList::from_change(
                Change::CreateType {
                    name: Relation::new(None, "missing_schema".into()),
                    ty: DfType::from_enum_variants(vec!["a".to_string(), "b".to_string()], None),
                },
                Dialect::DEFAULT_POSTGRESQL,
            ))
            .await;
        res.is_err_and(|e| e.to_string().contains("must be schema-qualified"))
    };

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_catalog() {
    let (mut g, shutdown_tx) = start_simple_unsharded("schema_catalog").await;

    let initial_catalog = g
        .schema_catalog()
        .await
        .expect("Should be able to get initial empty schema catalog");
    assert_eq!(initial_catalog.base_schemas.len(), 0);
    assert_eq!(initial_catalog.uncompiled_views.len(), 0);
    assert_eq!(initial_catalog.custom_types.len(), 0);

    eventually! {
        g.extend_recipe(
            ChangeList::from_strings(
                vec![
                    "CREATE TABLE users (id int PRIMARY KEY, name varchar(255));",
                    "CREATE TABLE posts (id int PRIMARY KEY, user_id int, title varchar(255));",
                    "CREATE CACHE FROM SELECT * FROM users;",
                ],
                Dialect::DEFAULT_MYSQL,
            )
                .unwrap()
                .with_schema_search_path(vec!["public".into()]),
        )
        .await
        .is_ok()
    }

    // Check the schema catalog now contains the tables
    let catalog = g
        .schema_catalog()
        .await
        .expect("Should be able to get updated schema catalog");
    assert_eq!(catalog.base_schemas.len(), 2);
    assert!(catalog
        .base_schemas
        .contains_key(&Relation::new(Some("public".into()), "users".into())));
    assert!(catalog
        .base_schemas
        .contains_key(&Relation::new(Some("public".into()), "posts".into())));

    shutdown_tx.shutdown().await;
}

#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
async fn write_barrier_waits_for_caches() {
    use readyset_util::failpoints::READER_HANDLE_PACKET;

    let (mut g, shutdown_tx) = start_simple_unsharded("write_barrier_waits_for_caches").await;
    let sql = vec![
        "CREATE TABLE Car (id int, brand varchar(255), PRIMARY KEY(id))",
        "CREATE CACHE CountCars FROM SELECT COUNT(*) FROM Car WHERE brand = ?",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    let mut cars = g.table("Car").await.unwrap();
    let mut counts = g
        .view("CountCars")
        .await
        .unwrap()
        .into_reader_handle()
        .unwrap();
    let brand: DfValue = TinyText::try_new("Volvo", Collation::Utf8AiCi)
        .unwrap()
        .into();

    // Each write reaches the cache well after the table has acknowledged it. The first read
    // fills the cache entry, so every later write has to arrive through dataflow.
    fail::cfg(READER_HANDLE_PACKET, "sleep(20)").unwrap();
    for id in 1..=20 {
        cars.insert(vec![id.into(), brand.clone()]).await.unwrap();
        g.write_barrier(vec!["Car".into()]).await.unwrap();
        let count = counts
            .lookup(slice::from_ref(&brand), Dialect::DEFAULT_MYSQL)
            .await
            .unwrap()
            .into_vec();
        assert_eq!(count, vec![vec![DfValue::from(id)]]);
    }
    fail::cfg(READER_HANDLE_PACKET, "off").unwrap();

    // Nothing reads a table that is unknown, so there is nothing to wait for.
    g.write_barrier(vec!["Boat".into()]).await.unwrap();

    shutdown_tx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn write_barrier_completes_after_dropping_a_cache() {
    let (mut g, shutdown_tx) = start_simple_unsharded("write_barrier_after_drop").await;
    // These caches have no operators, so the table sends writes directly to their readers.
    let by_id = "CREATE CACHE cars_by_id FROM SELECT * FROM cars WHERE id = $1";
    let by_brand = "CREATE CACHE cars_by_brand FROM SELECT * FROM cars WHERE brand = $1";
    let sql = vec![
        "CREATE TABLE cars (id int, brand int, PRIMARY KEY(id))",
        by_id,
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_POSTGRESQL).unwrap())
            .await
            .is_ok()
    };
    g.extend_recipe(ChangeList::from_strings(vec![by_brand], Dialect::DEFAULT_POSTGRESQL).unwrap())
        .await
        .unwrap();

    let mut cars = g.table("cars").await.unwrap();
    let mut written = 0;
    let mut write = async |g: &mut crate::Handle| {
        written += 1;
        cars.insert(vec![written.into(), 7.into()]).await.unwrap();
        g.write_barrier(vec!["cars".into()]).await.unwrap();
        written
    };
    write(&mut g).await;

    // The first read fills the cache entry, so only the last write arrives through dataflow.
    g.remove_query(&"cars_by_id".into()).await.unwrap();
    for _ in 0..2 {
        let ids: Vec<_> = (1..=write(&mut g).await).map(|id| vec![id]).collect();
        assert_eq!(
            read_sorted(&mut g, "cars_by_brand", &[7], &["id"]).await,
            ids
        );
    }

    g.remove_query(&"cars_by_brand".into()).await.unwrap();
    write(&mut g).await;
    g.extend_recipe(ChangeList::from_strings(vec![by_id], Dialect::DEFAULT_POSTGRESQL).unwrap())
        .await
        .unwrap();
    let last = write(&mut g).await;
    let rows = read_sorted(&mut g, "cars_by_id", &[last], &["id"]).await;
    assert_eq!(rows, [[last]]);

    shutdown_tx.shutdown().await;
}

#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
async fn drop_cache_does_not_wait_for_a_busy_table() {
    use readyset_util::failpoints::HANDLE_PACKET;

    let (mut g, shutdown_tx) = start_simple_unsharded("drop_cache_busy_table").await;
    let sql = vec![
        "CREATE TABLE cars (id int, PRIMARY KEY(id))",
        "CREATE CACHE cars_by_id FROM SELECT * FROM cars WHERE id = $1",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_POSTGRESQL).unwrap())
            .await
            .is_ok()
    };

    let mut cars = g.table("cars").await.unwrap();
    fail::cfg(HANDLE_PACKET, "1*sleep(3000)->off").unwrap();
    let write = tokio::spawn(async move { cars.insert(vec![1.into()]).await });
    // Give the write time to reach the table first.
    tokio::time::sleep(Duration::from_millis(100)).await;

    g.remove_query(&"cars_by_id".into()).await.unwrap();
    assert!(!write.is_finished());

    write.await.unwrap().unwrap();
    g.write_barrier(vec!["cars".into()]).await.unwrap();
    shutdown_tx.shutdown().await;
}

/// A write barrier waits without holding the Leader, so a request that needs the Leader to itself
/// runs while one waits.
#[cfg(feature = "failure_injection")]
#[tokio::test(flavor = "multi_thread")]
async fn leader_is_free_while_a_write_barrier_waits() {
    use readyset_util::failpoints::READER_HANDLE_PACKET;

    let (mut g, shutdown_tx) = start_simple_unsharded("leader_free_during_barrier").await;
    let sql = vec![
        "CREATE TABLE Car (id int, brand varchar(255), PRIMARY KEY(id))",
        "CREATE CACHE CarsById FROM SELECT brand FROM Car WHERE id = ?",
    ];
    eventually! {
        g.extend_recipe(ChangeList::from_strings(sql.clone(), Dialect::DEFAULT_MYSQL).unwrap())
            .await
            .is_ok()
    };

    // The cache takes seconds to apply the writes the barrier follows.
    let mut cars = g.table("Car").await.unwrap();
    fail::cfg(READER_HANDLE_PACKET, "sleep(200)").unwrap();
    for id in 1..=20 {
        cars.insert(vec![id.into(), "Volvo".into()]).await.unwrap();
    }
    let mut barrier_handle = (*g).clone();
    let barrier =
        tokio::spawn(async move { barrier_handle.write_barrier(vec!["Car".into()]).await });
    // Gives the barrier time to reach the controller first.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // A migration through the handle takes the Leader write lock. The barrier lasts seconds
    // longer.
    tokio::time::timeout(Duration::from_secs(2), g.migrate(|_| {}))
        .await
        .expect("the migration waited for the barrier");

    fail::cfg(READER_HANDLE_PACKET, "off").unwrap();
    barrier.await.unwrap().unwrap();
    shutdown_tx.shutdown().await;
}
