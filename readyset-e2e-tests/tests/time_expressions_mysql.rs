//! Compares Readyset with MySQL for time expressions whose results depend on the MySQL version.

use test_utils::{tags, upstream};

use crate::oracle;

/// Readyset folds a constant ADDTIME before it reaches the cache, so this checks that the fold
/// follows the upstream's MySQL version.
#[tokio::test]
#[tags(serial)]
#[upstream(mysql)]
async fn addtime_past_the_time_range_matches_mysql() {
    oracle::mysql::compare(
        &[("t", "time")],
        &["'838:00:00'", "'-838:00:00'", "'838:59:59'"],
        "m",
        vec![vec![
            "t = ADDTIME(CAST('838:00:00' AS TIME), '01:00:00')".into(),
        ]],
    )
    .await;
}
