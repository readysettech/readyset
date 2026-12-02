//! Compares Readyset with Postgres for EXTRACT, which returns a double precision on Postgres 13
//! and a numeric on later versions.

use test_utils::{tags, upstream};

use crate::oracle;

#[tokio::test]
#[tags(serial)]
#[upstream(postgres)]
async fn extract_matches_postgres() {
    oracle::postgres::compare(
        &[("d", "date"), ("ts", "timestamp")],
        &["'2024-01-02', '2024-01-02 03:04:05'", "NULL, NULL"],
        "m",
        vec![vec![
            "extract(year from d)".into(),
            "extract(month from ts)".into(),
            "extract(hour from ts)".into(),
        ]],
    )
    .await;
}
