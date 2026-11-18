//! Parse tests for `ALTER READYSET ADD DATABASES`.

use readyset_sql::ast::{AddDatabasesStatement, AlterReadysetStatement, SqlQuery};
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

fn add_databases(databases: &[&str]) -> AlterReadysetStatement {
    AlterReadysetStatement::AddDatabases(AddDatabasesStatement {
        databases: databases.iter().map(|&database| database.into()).collect(),
    })
}

#[test]
fn parses_database_lists() {
    assert_eq!(
        parse("ALTER READYSET ADD DATABASES db1"),
        add_databases(&["db1"])
    );
    assert_eq!(
        parse("alter readyset add databases db1, \"Db 2\";"),
        add_databases(&["db1", "Db 2"])
    );
}

#[test]
fn folds_unquoted_names_to_lower_case() {
    assert_eq!(
        parse("ALTER READYSET ADD DATABASES Db1, \"Db1\""),
        add_databases(&["db1", "Db1"])
    );
}

#[test]
fn roundtrips_through_display() {
    let parsed = add_databases(&["db1", "Db 2"]);
    let rendered = parsed.display(Dialect::PostgreSQL).to_string();
    assert_eq!(parse(&format!("ALTER READYSET {rendered}")), parsed);
}

#[test]
fn rejects_malformed_lists() {
    assert!(rejects("ALTER READYSET ADD DATABASES"));
    assert!(rejects("ALTER READYSET ADD DATABASES db1,"));
    assert!(rejects("ALTER READYSET ADD DATABASES db1 db2"));
    assert!(rejects("ALTER READYSET ADD DATABASE db1"));
}
