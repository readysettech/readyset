//! Parse tests for names with a database part on PostgreSQL.

use readyset_sql::Dialect;
use readyset_sql::ast::{AlterReadysetStatement, Expr, FieldDefinitionExpr, Relation, SqlQuery};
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
fn alter_readyset_with_three_part_names() {
    let SqlQuery::AlterReadySet(AlterReadysetStatement::AddTables(add)) =
        parse("ALTER READYSET ADD TABLES a.b.c, b.c")
    else {
        panic!("expected add tables");
    };
    let b_c = Relation::new(Some("b".into()), "c".into());
    assert_eq!(add.tables, vec![a_b_c(), b_c]);

    let SqlQuery::AlterReadySet(AlterReadysetStatement::ResnapshotTable(resnapshot)) =
        parse("ALTER READYSET RESNAPSHOT TABLE a.b.c")
    else {
        panic!("expected resnapshot table");
    };
    assert_eq!(resnapshot.table, a_b_c());
}

/// Assert that `sql` fails to parse in `dialect` with an error that has `message`.
fn assert_rejected(dialect: Dialect, sql: &str, message: &str) {
    let config = ParsingPreset::OnlySqlparser.into_config();
    let error = parse_query_with_config(config, dialect, sql)
        .expect_err("name with too many parts should be rejected");
    assert!(error.to_string().contains(message), "{sql:?}: {error}");
}

#[test]
fn four_part_relation_name_is_rejected() {
    let sql = "SELECT * FROM a.b.c.d";
    assert_rejected(Dialect::PostgreSQL, sql, "more than three parts");
}

#[test]
fn column_name_with_too_many_parts_is_rejected() {
    let sql = "SELECT a.b.c.d.e FROM t";
    assert_rejected(Dialect::PostgreSQL, sql, "more than four parts");
    let sql = "SELECT a.b.c.d FROM t";
    assert_rejected(Dialect::MySQL, sql, "more than three parts");
}
