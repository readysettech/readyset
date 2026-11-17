//! Parse tests for names with a database part on PostgreSQL.

use readyset_sql::Dialect;
use readyset_sql::ast::{Expr, FieldDefinitionExpr, Relation, SqlQuery};
use readyset_sql_parsing::{ParsingPreset, parse_query_with_config};

fn parse(sql: &str) -> SqlQuery {
    let config = ParsingPreset::OnlySqlparser.into_config();
    match parse_query_with_config(config, Dialect::PostgreSQL, sql) {
        Ok(query) => query,
        Err(error) => panic!("{sql:?} failed to parse: {error}"),
    }
}

fn a_b_c() -> Relation {
    Relation::new(Some("b".into()), "c".into()).with_catalog(Some("a".into()))
}

#[test]
fn select_from_three_part_name() {
    let SqlQuery::Select(select) = parse("SELECT a.b.c.x, a.b.c.* FROM a.b.c") else {
        panic!("expected a select");
    };
    assert_eq!(select.tables[0].inner.as_table(), Some(&a_b_c()));
    let FieldDefinitionExpr::Expr {
        expr: Expr::Column(column),
        ..
    } = &select.fields[0]
    else {
        panic!("expected a column, got {:?}", select.fields[0]);
    };
    assert_eq!(column.table, Some(a_b_c()));
    assert_eq!(select.fields[1], FieldDefinitionExpr::AllInTable(a_b_c()));
}

#[test]
fn insert_into_three_part_name() {
    let SqlQuery::Insert(insert) = parse("INSERT INTO a.b.c VALUES (1)") else {
        panic!("expected an insert");
    };
    assert_eq!(insert.table, a_b_c());
}

#[test]
fn create_table_with_three_part_name() {
    let SqlQuery::CreateTable(create) = parse("CREATE TABLE a.b.c (x INT)") else {
        panic!("expected a create table");
    };
    assert_eq!(create.table, a_b_c());
}

#[test]
fn four_part_relation_name_is_rejected() {
    let config = ParsingPreset::OnlySqlparser.into_config();
    let error = parse_query_with_config(config, Dialect::PostgreSQL, "SELECT * FROM a.b.c.d")
        .expect_err("four-part name should be rejected");
    assert!(
        error.to_string().contains("more than three parts"),
        "{error}"
    );
}
