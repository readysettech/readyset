//! Parse tests for `ALTER READYSET DROP DATABASES`.

use readyset_sql::ast::{AlterReadysetStatement, DropDatabasesStatement, SqlQuery};
use readyset_sql::{Dialect, DialectDisplay};
use readyset_sql_parsing::{ParsingPreset, parse_query_with_config};

fn parse(sql: &str) -> AlterReadysetStatement {
    let config = ParsingPreset::OnlySqlparser.into_config();
    match parse_query_with_config(config, Dialect::PostgreSQL, sql) {
        Ok(SqlQuery::AlterReadySet(stmt)) => stmt,
        other => panic!("{sql:?} parsed as {other:?}"),
    }
}

fn rejects(sql: &str) -> bool {
    let config = ParsingPreset::OnlySqlparser.into_config();
    parse_query_with_config(config, Dialect::PostgreSQL, sql).is_err()
}

fn drop_databases(databases: &[&str]) -> AlterReadysetStatement {
    AlterReadysetStatement::DropDatabases(DropDatabasesStatement {
        databases: databases.iter().map(|&database| database.into()).collect(),
    })
}

#[test]
fn parses_database_lists() {
    assert_eq!(
        parse("ALTER READYSET DROP DATABASES db1"),
        drop_databases(&["db1"])
    );
    assert_eq!(
        parse("alter readyset drop databases db1, \"Db 2\";"),
        drop_databases(&["db1", "Db 2"])
    );
}

#[test]
fn folds_unquoted_names_to_lower_case() {
    assert_eq!(
        parse("ALTER READYSET DROP DATABASES Db1, \"Db1\""),
        drop_databases(&["db1", "Db1"])
    );
}

#[test]
fn roundtrips_through_display() {
    let parsed = drop_databases(&["db1", "Db 2"]);
    let rendered = parsed.display(Dialect::PostgreSQL).to_string();
    assert_eq!(parse(&format!("ALTER READYSET {rendered}")), parsed);
}

#[test]
fn rejects_malformed_lists() {
    assert!(rejects("ALTER READYSET DROP DATABASES"));
    assert!(rejects("ALTER READYSET DROP DATABASES db1,"));
    assert!(rejects("ALTER READYSET DROP DATABASES db1 db2"));
    assert!(rejects("ALTER READYSET DROP DATABASE db1"));
}
