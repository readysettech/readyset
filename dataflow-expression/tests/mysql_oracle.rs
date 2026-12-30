use std::env;

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts, OptsBuilder, Row};
use pretty_assertions::assert_eq;
use readyset_data::{DfType, DfValue};
use readyset_sql_parsing::parse_sql_type;
use readyset_util::retry_with_exponential_backoff;
use test_utils::{tags, upstream};

use crate::common::{parse_lower, parse_lower_eval, try_parse_lower};

fn opts() -> Opts {
    OptsBuilder::default()
        .ip_or_hostname(env::var("MYSQL_HOST").unwrap_or_else(|_| "127.0.0.1".into()))
        .tcp_port(
            env::var("MYSQL_TCP_PORT")
                .unwrap_or_else(|_| "3306".into())
                .parse()
                .unwrap(),
        )
        .user(Some(
            env::var("MYSQL_USER").unwrap_or_else(|_| "root".into()),
        ))
        .pass(Some(
            env::var("MYSQL_PASSWORD").unwrap_or_else(|_| "noria".into()),
        ))
        .db_name(Some(
            env::var("MYSQL_DATABASE").unwrap_or_else(|_| "noria".into()),
        ))
        .prefer_socket(false)
        .into()
}

async fn connect() -> Conn {
    retry_with_exponential_backoff!(
        { Conn::new(opts()).await },
        retries: 10,
        delay: 100,
        backoff: 2,
    )
    .unwrap()
}

async fn mysql_eval(expr: &str, conn: &mut Conn) -> DfValue {
    // Because mysql is much more weakly typed than postgres, it returns results for queries using
    // values of different types than the actual results of expressions; eg, `1 = 1` returns
    // `Value::Bytes("1")` instead of `Value::Int(1)`. To work around comparison issues, we first
    // determine the type mysql has inferred for the expression (for which the seemingly simplest
    // way is to create a temporary table with that expression as its only column, then look at the
    // type of that column) and then use that to coerce the result value from actually evaluating
    // the expression
    let target_type = mysql_type(expr, conn).await;
    let res: DfValue = conn
        .query_first::<mysql_async::Value, _>(format!("SELECT {expr}"))
        .await
        .unwrap()
        .unwrap()
        .try_into()
        .unwrap();

    res.coerce_to(&target_type, &DfType::Unknown).unwrap()
}

/// The type MySQL gives a column holding `expr`.
async fn mysql_type(expr: &str, conn: &mut Conn) -> DfType {
    // Normalize the connection charset across server versions. The server default collation
    // for utf8mb4 applies, matching the case- and accent-insensitive default our MySQL
    // dialect uses.
    conn.query_drop("SET NAMES 'utf8mb4'").await.unwrap();

    conn.query_drop("DROP TABLE IF EXISTS t").await.unwrap();
    // Strict mode fails this statement on a warning, such as the one for ADDTIME past the TIME
    // range. With IGNORE, the table gets the value the SELECT returns.
    conn.query_drop(format!(
        "CREATE TEMPORARY TABLE t IGNORE AS SELECT {expr} AS r"
    ))
    .await
    .unwrap();
    let col: Row = conn
        .query_first("SHOW COLUMNS FROM t;")
        .await
        .unwrap()
        .unwrap();
    let raw_type: String = col.get("Type").unwrap();
    let sql_type = parse_sql_type(readyset_sql::Dialect::MySQL, raw_type).unwrap();
    DfType::from_sql_type(
        &sql_type,
        dataflow_expression::Dialect::DEFAULT_MYSQL,
        |_| None,
        None,
    )
    .unwrap()
}

/// Returns the dialect of the server that `conn` is connected to.
fn dialect(conn: &Conn) -> dataflow_expression::Dialect {
    let (major, minor, patch) = conn.server_version();
    dataflow_expression::Dialect::DEFAULT_MYSQL.with_version(&format!("{major}.{minor}.{patch}"))
}

async fn compare_eval(expr: &str, conn: &mut Conn) {
    let mysql_result = mysql_eval(expr, conn).await;
    let our_result = parse_lower_eval(expr, readyset_sql::Dialect::MySQL, dialect(conn))
        .unwrap_or_else(|e| panic!("Error evaluating `{expr}`: {e}"));
    assert_eq!(
        our_result, mysql_result,
        "mismatched results for {expr} (left: us, right: mysql)"
    );
}

async fn compare_type(expr: &str, conn: &mut Conn) {
    let mysql_type = mysql_type(expr, conn).await;
    let ours = parse_lower(expr, readyset_sql::Dialect::MySQL, dialect(conn));
    assert_eq!(
        ours.ty(),
        &mysql_type,
        "mismatched types for {expr} (left: us, right: mysql)"
    );
}

#[tokio::test]
#[tags(serial)]
#[upstream(mysql)]
async fn example_exprs_type_same_as_mysql() {
    let mut conn = connect().await;
    for expr in [
        "convert_tz(cast('2020-06-07' as date), '+00:00', '+05:30')",
        "convert_tz(cast('2020-06-07 10:00:00' as datetime), '+00:00', '+05:30')",
        "convert_tz(cast('2020-06-07 10:00:00.5' as datetime(3)), '+00:00', '+05:30')",
        "convert_tz('2004-01-01 12:00:00', '+00:00', '+10:00')",
        "convert_tz('2004-01-01 12:00:00.123', '+00:00', '+10:00')",
        "convert_tz('2004-01-01', '+00:00', '+10:00')",
        "convert_tz('2004-01-01 12:00:00.1234567', '+00:00', '+10:00')",
        "convert_tz('2004-01-01T12:00:00.5', '+00:00', '+10:00')",
        "convert_tz('20040101120000.25', '+00:00', '+10:00')",
        "convert_tz('2004.01.01 12:00:00', '+00:00', '+10:00')",
        "convert_tz('  2004-01-01 12:00:00.12  ', '+00:00', '+10:00')",
        "convert_tz(null, '+00:00', '+10:00')",
        // MySQL sizes the result of arithmetic on decimals from both sides.
        "CAST(1.5 AS DECIMAL(2,1)) + CAST(1.25 AS DECIMAL(3,2))",
        "CAST(1.5 AS DECIMAL(2,1)) - CAST(1.25 AS DECIMAL(3,2))",
        "CAST(1.5 AS DECIMAL(2,1)) * CAST(1.25 AS DECIMAL(3,2))",
        "CAST(1.5 AS DECIMAL(2,1)) / CAST(1.25 AS DECIMAL(3,2))",
        "CAST(1.5 AS DECIMAL(2,1)) + '2'",
        // CASE, COALESCE and GREATEST over decimals return a type big enough for all of them.
        "CASE WHEN 1 = 1 THEN CAST(2.25 AS DECIMAL(3,2)) ELSE CAST(1.5 AS DECIMAL(2,1)) END",
        "COALESCE(CAST(NULL AS DECIMAL(2,1)), CAST(2.25 AS DECIMAL(3,2)))",
        "GREATEST(CAST(1.5 AS DECIMAL(2,1)), CAST(2.25 AS DECIMAL(3,2)))",
        // ROUND keeps as many digits after the point as it's asked for, up to the argument's.
        "ROUND(CAST(1.55 AS DECIMAL(3,2)))",
        "ROUND(CAST(1.555 AS DECIMAL(4,3)), 2)",
        "ROUND(CAST(15.5 AS DECIMAL(3,1)), -1)",
        // A decimal literal has as many digits as it's written with, and arithmetic on decimals
        // is sized from both sides.
        "0.5",
        ".5",
        "012.5",
        "5.",
        "1.000",
        "-1.5",
        "0.1 + 0.2",
        "1.5 - 1.25",
        "1.5 * 1.5 * 1.5",
        "1.5 / 1.25",
        "1.5 + CAST(1 AS DECIMAL(10,2))",
        "1.5 + '2'",
        "CASE WHEN 1 = 1 THEN 2 ELSE 2.5 END",
        "COALESCE(1.5, 2)",
        "GREATEST(1, 2.5)",
        "ROUND(2.55, 1)",
    ] {
        compare_type(expr, &mut conn).await;
    }
}

#[tokio::test]
#[tags(serial)]
#[upstream(mysql)]
async fn example_exprs_eval_same_as_mysql() {
    let mut conn = connect().await;

    for expr in [
        "1 != 2",
        "1 != 1",
        "-1 = -1",
        "-1.0 = -1.0",
        "-1 = -1.0",
        "1 = --1",
        "1 != -1",
        "1.0 = --1.0",
        "1.0 != -1.0",
        "4 + 5",
        "4 + '5'",
        "5 > 4",
        "'5' > 4",
        "5 > '4'",
        "'a' like 'A'",
        "'a' not like 'a'",
        "1 like 2",
        "1 = '1'",
        "'1' = 1",
        "'5.0' = 5",
        "5 + '5.0'",
        "'5.0' + 5",
        "'7' + 5",
        "5 < '5.0'",
        "'5.0' > 5",
        "(1 / 3) = 0.3333",
        "(1 / 3) = 0.333333333",
        "(1 / 3) * 1000000000",
        "(1.12345678 / 3) * 1000000000000000000",
        "(1 / 3.00) * 1000000000000000000",
        "'2004-01-01 12:00:00' = convert_tz('2004-01-01 12:00:00','GMT','MET')",
        "'asdfadsf' = 'asdfadsf'",
        "'12345' > '00012345'",
        "timediff('2004-01-01 12:30:00', '2004-01-01 12:00:00') = '00:30:00'",
        "timediff(cast('2024-01-02' as date), cast('2024-01-01 12:00:00' as datetime))",
        "timediff(cast('2024-01-02 00:00:00' as datetime), cast('2024-01-01' as date))",
        "addtime(cast('838:00:00' as time), '00:59:59')",
        "addtime(cast('838:00:00' as time), '01:00:00')",
        "addtime(cast('-838:00:00' as time), '-01:00:00')",
        "convert_tz('2004-01-01 12:00:00','GMT','MET')",
        "convert_tz('asdfadsf','asdf','MET')",
        "convert_tz('asdfadsf','asdf',null)",
        "convert_tz('2004-01-01 12:00:00','+00:00','+10:00')",
        "convert_tz('2004-01-01 12:00:00.123','+00:00','+10:00')",
        "convert_tz('2004-01-01','+00:00','+10:00')",
        "convert_tz('1960-01-01 00:00:00','+00:00','+01:00')",
        "convert_tz('1970-01-01 00:00:00','+00:00','+01:00')",
        "convert_tz('1970-01-01 01:00:01','+01:00','+00:00')",
        "convert_tz('2038-01-19 03:14:07','+00:00','+01:00')",
        "convert_tz('2038-01-19 03:14:08','+00:00','+01:00')",
        "convert_tz('3001-01-18 23:59:59','+00:00','+01:00')",
        "convert_tz('3001-01-19 00:00:00','+00:00','+01:00')",
        "dayofweek('2022-03-24')",
        "dayofweek('2022-03-24 12:00:00')",
        "dayofweek(null)",
        "month('2022-03-24')",
        "month(null)",
        "not -(1)",
        "null = null",
        "null != null",
        "1 = null",
        "null != 1",
        "substring('abcdef', 3)",
        "substring('abcdef', 3, 2)",
        "substring('abcdef', 1, 3)",
        "substring('abcdef', '1', '3')",
        "concat(1,2)",
        "concat('one',2)",
        "concat('one',2)",
        "concat('one',2,'three')",
        "concat('a','b')",
        "concat('a')",
        "concat_ws(',', 'First name', 'Second name', 'Last Name')",
        "concat_ws(',', '', 'b', 'c')",
        "concat_ws(',', 'First name', null, 'Last Name')",
        "concat_ws(',', null, 'First name', 'Last Name')",
        r"'foo\bar'",
        r"'foo\%bar'",
        r"'foo\_bar'",
        r"'a_b' like 'a\_b'",
        r"'a_b' like 'a\%b'",
        r"'a%b' like 'a\_b'",
        r"'a%b' like 'a\%b'",
        r"'a%b' like 'a\\_b'",
        r"'a%b' like 'a\\%b'",
        r"'a\b' like 'a\\b'",
        "CAST(-1.0 AS SIGNED)",
        "CAST(CAST(-1 AS DECIMAL) AS SIGNED)",
        "CAST(-1 AS SIGNED)",
        "CAST(2 AS SIGNED)",
        "CAST(2.5 AS SIGNED)",
        "CAST(3.5 AS SIGNED)",
        "CAST(-2.5 AS SIGNED)",
        "CAST(-3.5 AS SIGNED)",
        "CAST(2.4 AS SIGNED)",
        "CAST(3.4 AS SIGNED)",
        "CAST(-2.4 AS SIGNED)",
        "CAST(-3.4 AS SIGNED)",
        "CAST(2.6 AS SIGNED)",
        "CAST(3.6 AS SIGNED)",
        "CAST(-2.6 AS SIGNED)",
        "CAST(-3.6 AS SIGNED)",
        "CAST(2 AS UNSIGNED)",
        "CAST(2.5 AS UNSIGNED)",
        "CAST(3.5 AS UNSIGNED)",
        "CAST(2.4 AS UNSIGNED)",
        "CAST(3.4 AS UNSIGNED)",
        "CAST(2.6 AS UNSIGNED)",
        "CAST(3.6 AS UNSIGNED)",
        // GREATEST and LEAST compare numbers as decimals when one is a DECIMAL.
        "LEAST(10, CAST(9.5 AS DECIMAL(2,1)))",
        "GREATEST(0, CAST(0.5 AS DECIMAL(2,1)))",
        // MySQL reads a number with a decimal point and no exponent as an exact DECIMAL.
        "0.1 + 0.2",
        "1.10",
        ".5",
        "02.5",
        "CAST(.5 AS SIGNED)",
        "CAST(5. AS SIGNED)",
        "ROUND(2.5)",
        "ROUND(-2.5)",
        "ROUND(.5)",
    ] {
        compare_eval(expr, &mut conn).await;
    }

    for offset in [
        "+5:00", "+05:3", "+005:30", "+05:030", "+:30", "+:5", "+0530", "+05:30 ", "+05:",
        "-12:59", "+13:00", "-13:00", "+13:01", "-13:59", "+14:00", "-14:00", "+14:01", "+00:60",
        "-00:00",
    ] {
        for expr in [
            format!("convert_tz('2004-01-01 12:00:00','+00:00','{offset}')"),
            format!("convert_tz('2004-01-01 12:00:00','{offset}','+00:00')"),
        ] {
            compare_eval(&expr, &mut conn).await;
        }
    }
    // MySQL reads the hours and minutes of an offset into counters that wrap around, so Readyset
    // sends a zone with a long run of digits to the upstream.
    for offset in [
        "+14:18446744073709551616",
        "+18446744073709551616:30",
        "+00:18446744073709551646",
    ] {
        for expr in [
            format!("convert_tz('2004-01-01 12:00:00','+00:00','{offset}')"),
            format!("convert_tz('2004-01-01 12:00:00','{offset}','+00:00')"),
        ] {
            let error = try_parse_lower(
                &expr,
                readyset_sql::Dialect::MySQL,
                dataflow_expression::Dialect::DEFAULT_MYSQL,
            )
            .unwrap_err();
            assert!(error.is_unsupported(), "{expr}: {error}");
        }
    }
}

#[tokio::test]
#[tags(serial)]
#[upstream(mysql)]
async fn decimal_quotients_eval_same_as_mysql() {
    let mut conn = connect().await;
    for expr in [
        // MySQL cuts a quotient to whole words of 9 digits before it rounds, which leaves these
        // with no digit to round.
        "2.00000 / 3",
        "-2.00000 / 3",
        "(2.00000 / 3) * 1000000000",
        "2.00000000000000 / 3",
        // MySQL counts the digits after the point that an operand's type has. It returns only the
        // digits after the point that its type has, so the quotient is multiplied to show them all.
        "(CAST(1 AS DECIMAL(20,6)) / 3) * 1000000000000000000",
        // MySQL 9.3 and later round a quotient to the scale of its type before it is divided
        // again, and earlier versions keep its digits.
        "((1 / 3) / 3) * 1000000000000000000",
    ] {
        compare_eval(expr, &mut conn).await;
    }
}

#[tokio::test]
#[tags(serial)]
#[upstream(mysql, modern)]
async fn example_exprs_eval_same_as_mysql8() {
    let mut conn = connect().await;

    for expr in [
        "json_overlaps(null, null)",
        "json_overlaps(null, '[]')",
        "json_overlaps('[]', null)",
        "json_overlaps('[]', '[]')",
        "json_overlaps('true', 'true')",
        "json_overlaps('[42]', '[0, 42, 0]')",
    ] {
        compare_eval(expr, &mut conn).await;
    }
}

#[test]
fn lower_and_upper_invalid_types_return_errors_instead_of_panicking() {
    for expr in [
        "lower('C')",
        "upper('C')",
        "lower(NULL)",
        "upper(NULL)",
        "lower('hello'::bytea)",
        "upper('hello'::bytea)",
    ] {
        let result = try_parse_lower(
            expr,
            readyset_sql::Dialect::PostgreSQL,
            dataflow_expression::Dialect::DEFAULT_POSTGRESQL,
        );
        assert!(result.is_err(), "{expr} unexpectedly lowered successfully");
    }
}
