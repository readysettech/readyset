use std::fmt;
use std::hash::{Hash, Hasher};

use proptest::prelude::Just;
use readyset_util::fmt::fmt_with;
use serde::{Deserialize, Serialize};
use test_strategy::Arbitrary;

use crate::dialect_display::CommaSeparatedList;
use crate::{
    AstConversionError, Dialect, DialectDisplay, IntoDialect, TryFromDialect, TryIntoDialect,
    ast::*,
};

/// A (potentially schema-qualified) name for a relation
///
/// This type is (perhaps surprisingly) quite pervasive - it's used as not only the names for tables
/// and views, but also all nodes in the graph (both MIR and dataflow).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, Arbitrary)]
#[non_exhaustive]
pub struct Relation {
    /// The Postgres database of the relation, or `None` for the database in the upstream URL.
    /// Always `None` for MySQL, whose databases are schemas.
    #[serde(default)]
    #[strategy(Just(None))]
    pub catalog: Option<SqlIdentifier>,

    /// The optional schema for the relation.
    ///
    /// Note that this name is maximally general - what MySQL calls a "database" is actually much
    /// closer to a schema (and in fact you can call it a `SCHEMA` in mysql commands!).
    pub schema: Option<SqlIdentifier>,

    /// The name of the relation itself
    pub name: SqlIdentifier,
}

/// Hash the catalog only when it is set, so a relation in the upstream URL's database hashes as it
/// did before relations had a catalog, and query IDs derived from it stay the same.
impl Hash for Relation {
    fn hash<H>(&self, state: &mut H)
    where
        H: Hasher,
    {
        if self.catalog.is_some() {
            self.catalog.hash(state);
        }
        self.schema.hash(state);
        self.name.hash(state);
    }
}

impl From<SqlIdentifier> for Relation {
    fn from(name: SqlIdentifier) -> Self {
        Relation::new(None, name)
    }
}

impl From<&SqlIdentifier> for Relation {
    fn from(name: &SqlIdentifier) -> Self {
        Relation::new(None, name.clone())
    }
}

impl From<&'_ str> for Relation {
    fn from(t: &str) -> Relation {
        Relation::new(None, t.into())
    }
}

impl From<String> for Relation {
    fn from(t: String) -> Self {
        Relation::new(None, t.into())
    }
}

impl<'a> From<&'a String> for Relation {
    fn from(s: &'a String) -> Self {
        Self::from(s.as_str())
    }
}

impl TryFromDialect<sqlparser::ast::ObjectName> for Relation {
    fn try_from_dialect(
        value: sqlparser::ast::ObjectName,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        use sqlparser::ast::ObjectNamePart;
        match (dialect, value.0.len()) {
            (Dialect::PostgreSQL, 4..) => {
                unsupported!("relation name with more than three parts: {value}")?
            }
            (Dialect::MySQL, 3..) => {
                unsupported!("relation name with more than two parts: {value}")?
            }
            _ => {}
        }
        let mut identifiers = value.0.into_iter().rev().map(|part| match part {
            ObjectNamePart::Identifier(ident) => Ok(ident.into_dialect(dialect)),
            ObjectNamePart::Function(_) => unsupported!("identifier constructor in relation name"),
        });
        let name = identifiers
            .next()
            .ok_or_else(|| failed_err!("Expected at least one identifier in relation name"))??;
        let schema = identifiers.next().transpose()?;
        let catalog = identifiers.next().transpose()?;
        Ok(Self::new(schema, name).with_catalog(catalog))
    }
}

impl TryFromDialect<sqlparser::ast::FromTable> for Relation {
    fn try_from_dialect(
        value: sqlparser::ast::FromTable,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        use sqlparser::ast::FromTable::*;
        match value {
            WithFromKeyword(tables) | WithoutKeyword(tables) => tables
                .into_iter()
                .map(|table| table.try_into_dialect(dialect))
                .next()
                .expect("empty list of tables"),
        }
    }
}

impl TryFromDialect<sqlparser::ast::TableWithJoins> for Relation {
    fn try_from_dialect(
        value: sqlparser::ast::TableWithJoins,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        match value.relation {
            sqlparser::ast::TableFactor::Table { name, .. } => name.try_into_dialect(dialect),
            _ => unsupported!("Joined Tables in this context"),
        }
    }
}

impl DialectDisplay for Relation {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| {
            if let Some(schema) = &self.schema {
                write!(f, "{}.", dialect.quote_identifier(schema))?;
            }
            write!(f, "{}", dialect.quote_identifier(&self.name))
        })
    }
}

impl Relation {
    /// Return a relation with the given schema and name.
    pub fn new(schema: Option<SqlIdentifier>, name: SqlIdentifier) -> Self {
        Self {
            catalog: None,
            schema,
            name,
        }
    }

    /// Return this relation in `catalog`.
    pub fn with_catalog(mut self, catalog: Option<SqlIdentifier>) -> Self {
        self.catalog = catalog;
        self
    }

    /// Like [`display()`](Self::display) except the schema and table name will not be quoted.
    ///
    /// This should not be used to emit SQL code and instead should mostly be for error messages.
    pub fn display_unquoted(&self) -> impl fmt::Display + Copy + '_ {
        fmt_with(move |f| {
            if let Some(schema) = &self.schema {
                write!(f, "{schema}.")?;
            }
            write!(f, "{}", self.name)
        })
    }

    /// set the schema of the relation
    pub fn set_schema(&mut self, schema: Option<SqlIdentifier>) {
        self.schema = schema;
    }
}

/// An expression for a table in a query
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Arbitrary)]
pub enum TableExprInner {
    Table(Relation),
    // TODO: re-enable after SelectStatement round-trips
    #[weight(0)]
    Subquery(Box<SelectStatement>),
    /// A VALUES clause used as a table source (e.g., `VALUES ('a'), ('b')`)
    /// https://www.postgresql.org/docs/current/queries-values.html
    #[weight(0)]
    Values {
        /// The rows of the VALUES clause, each row is a list of expressions
        rows: Vec<Vec<Expr>>,
    },
}

impl TableExprInner {
    pub fn as_table(&self) -> Option<&Relation> {
        if let Self::Table(v) = self {
            Some(v)
        } else {
            None
        }
    }

    pub fn try_into_table(self) -> Result<Relation, Self> {
        if let Self::Table(v) = self {
            Ok(v)
        } else {
            Err(self)
        }
    }
}

impl DialectDisplay for TableExprInner {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| match self {
            TableExprInner::Table(t) => write!(f, "{}", t.display(dialect)),
            TableExprInner::Subquery(sq) => write!(
                f,
                "{}({})",
                if sq.lateral { "LATERAL " } else { "" },
                sq.display(dialect)
            ),
            TableExprInner::Values { rows } => {
                write!(f, "(VALUES ")?;
                let row_prefix = if dialect == Dialect::MySQL { "ROW" } else { "" };
                for (i, row) in rows.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(
                        f,
                        "{}({})",
                        row_prefix,
                        CommaSeparatedList::from(row).display(dialect)
                    )?;
                }
                write!(f, ")")
            }
        })
    }
}

/// An expression for a table in the `FROM` clause of a query, with optional alias
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Arbitrary)]
pub struct TableExpr {
    pub inner: TableExprInner,
    pub alias: Option<SqlIdentifier>,
    /// Optional column aliases for the table expression
    /// (used with VALUES clauses, or subqueries)
    /// e.g., `(VALUES ('a')) AS t(col1)` where `col1` is a column alias
    #[weight(0)]
    pub column_aliases: Vec<SqlIdentifier>,
}

/// Constructs a [`TableExpr`] with no alias
impl From<Relation> for TableExpr {
    fn from(table: Relation) -> Self {
        Self {
            inner: TableExprInner::Table(table),
            alias: None,
            column_aliases: Vec::new(),
        }
    }
}

impl TryFromDialect<sqlparser::ast::TableFactor> for TableExpr {
    fn try_from_dialect(
        value: sqlparser::ast::TableFactor,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        use sqlparser::ast::{SetExpr, TableAlias, TableFactor};
        match value {
            TableFactor::Table {
                name,
                alias,
                sample,
                with_ordinality,
                partitions,
                ..
            } => {
                if sample.is_some() {
                    unsupported!("TABLESAMPLE clause")?;
                }
                if with_ordinality {
                    unsupported!("WITH ORDINALITY clause")?;
                }
                if !partitions.is_empty() {
                    unsupported!("PARTITION clause")?;
                }
                let (table_alias, column_aliases) = match alias {
                    Some(TableAlias { name, columns, .. }) => (
                        Some(name.into_dialect(dialect)),
                        columns
                            .into_iter()
                            .map(|c| c.name.into_dialect(dialect))
                            .collect(),
                    ),
                    None => (None, Vec::new()),
                };
                Ok(Self {
                    inner: TableExprInner::Table(name.try_into_dialect(dialect)?),
                    alias: table_alias,
                    column_aliases,
                })
            }
            // VALUES clause: (VALUES ('a'), ('b')) AS t(col1)
            TableFactor::Derived {
                subquery,
                alias,
                lateral: false,
                sample: None,
            } if matches!(*subquery.body, SetExpr::Values(_)) => {
                let SetExpr::Values(values) = *subquery.body else {
                    unreachable!()
                };
                let rows: Vec<Vec<Expr>> = values
                    .rows
                    .into_iter()
                    .map(|row| row.content)
                    .collect::<Vec<_>>()
                    .try_into_dialect(dialect)?;
                let (table_alias, column_aliases) = match alias {
                    Some(TableAlias { name, columns, .. }) => (
                        Some(name.into_dialect(dialect)),
                        columns
                            .into_iter()
                            .map(|c| c.name.into_dialect(dialect))
                            .collect(),
                    ),
                    None => (None, Vec::new()),
                };
                Ok(Self {
                    inner: TableExprInner::Values { rows },
                    alias: table_alias,
                    column_aliases,
                })
            }
            // Regular derived table (subquery)
            TableFactor::Derived {
                subquery,
                alias,
                lateral,
                sample: None,
            } => match subquery.try_into_dialect(dialect)? {
                crate::ast::SqlQuery::Select(mut subselect) => {
                    subselect.lateral = lateral;
                    let (table_alias, column_aliases) = match alias {
                        Some(TableAlias { name, columns, .. }) => (
                            Some(name.into_dialect(dialect)),
                            columns
                                .into_iter()
                                .map(|c| c.name.into_dialect(dialect))
                                .collect(),
                        ),
                        None => (None, Vec::new()),
                    };
                    Ok(Self {
                        inner: TableExprInner::Subquery(Box::new(subselect)),
                        alias: table_alias,
                        column_aliases,
                    })
                }
                _ => {
                    failed!("unexpected non-SELECT subquery in table expression")
                }
            },
            sqlparser::ast::TableFactor::NestedJoin { .. } => unsupported!("Nested join"),
            _ => unsupported!("table expression {value:?}"),
        }
    }
}

impl DialectDisplay for TableExpr {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| {
            write!(f, "{}", self.inner.display(dialect))?;

            if let Some(alias) = &self.alias {
                write!(f, " AS {}", dialect.quote_identifier(alias))?;
            }

            // Write column aliases if present: AS t(col1, col2)
            if !self.column_aliases.is_empty() {
                write!(
                    f,
                    "({})",
                    CommaSeparatedList::from(&self.column_aliases).display(dialect)
                )?;
            }

            Ok(())
        })
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum NotReplicatedReason {
    /// Configuration indicates that a table is not being replicated because
    /// it was excluded by configuration.
    Configuration,
    /// TableDropped indicates that the table that was snapshotted has been dropped
    /// and because of this it is no longer being replicated.
    TableDropped,
    /// Partitioned indicates that the table is a partitioned table which are not
    /// supported by ReadySet.
    Partitioned,
    /// UnsupportedType indicates that a column type in the table is not supported.
    /// This will only reference the first unsupported type. If there are more than
    /// one in a single table they will not be mentioned.
    UnsupportedType(String),
    /// OtherError indicates that an error was observed that caused the replication to fail but
    /// was not one of the previous type and was unexpected.
    OtherError(String),
    /// Default is a generic and is used when one of the above enums are not need.
    Default,
    /// GeneratedColumn indicates the table has at least one generated column. Postgres logical
    /// replication sends generated columns only for publications that set
    /// `publish_generated_columns`, which Postgres 18 added and ReadySet's publications leave
    /// unset, so the replicated tuple is narrower than the table's column list.
    GeneratedColumn,
}

impl NotReplicatedReason {
    pub fn description(&self) -> String {
        match self {
            NotReplicatedReason::Configuration => "The table was either excluded from \
                --replication-tables or included in --replication-tables-ignore."
                .to_string(),
            NotReplicatedReason::TableDropped => "Table has been dropped.".to_string(),
            NotReplicatedReason::Partitioned => "Partitioned tables are not supported.".to_string(),
            NotReplicatedReason::UnsupportedType(reason) => {
                let prefix = "Unsupported type:";
                if let Some(start) = reason.find(prefix) {
                    let start_offset = start + prefix.len();
                    let type_name_raw = &reason[start_offset..];
                    let type_name = type_name_raw.trim(); // Trim whitespace
                    format!("Column type {type_name} is not supported.")
                } else {
                    "Column type unknown is not supported.".to_string()
                }
            }
            NotReplicatedReason::OtherError(error) => {
                format!("An unexpected replication error occurred: {error}")
            }
            NotReplicatedReason::Default => "No specific reason provided.".to_string(),
            NotReplicatedReason::GeneratedColumn => {
                "Tables with generated columns are not supported.".to_string()
            }
        }
    }

    pub fn from_string(reason: &String) -> Self {
        if reason.contains("Unsupported type:") {
            NotReplicatedReason::UnsupportedType(reason.to_string())
        } else {
            NotReplicatedReason::OtherError(reason.to_string())
        }
    }
}

impl fmt::Debug for NotReplicatedReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Configuration => write!(f, "Configuration"),
            Self::TableDropped => write!(f, "TableDropped"),
            Self::Partitioned => write!(f, "Partitioned"),
            Self::UnsupportedType(s) => write!(f, "UnsupportedType({s})"),
            Self::OtherError(s) => write!(f, "OtherError({s})"),
            Self::Default => write!(f, ""),
            Self::GeneratedColumn => write!(f, "GeneratedColumn"),
        }
    }
}

/// NonReplicatedRelations is a struct that wraps Relations with a reason why
/// it is not a replicated relation.
#[derive(Clone, Serialize, Deserialize)]
pub struct NonReplicatedRelation {
    pub name: Relation,
    pub reason: NotReplicatedReason,
}

impl NonReplicatedRelation {
    pub fn new(name: Relation) -> Self {
        NonReplicatedRelation {
            name,
            reason: NotReplicatedReason::Default,
        }
    }
}

impl Hash for NonReplicatedRelation {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl fmt::Debug for NonReplicatedRelation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "NonReplicatedRelation {{ name: {:?}, reason: {:?} }}",
            self.name, self.reason
        )
    }
}

impl PartialEq for NonReplicatedRelation {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for NonReplicatedRelation {}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::hash::DefaultHasher;

    use sqlparser::ast::{Ident, ObjectName};

    use super::*;

    fn object_name(parts: &[&str]) -> ObjectName {
        let idents: Vec<_> = parts.iter().map(|part| Ident::new(*part)).collect();
        ObjectName::from(idents)
    }

    fn hash(relation: &Relation) -> u64 {
        let mut hasher = DefaultHasher::new();
        relation.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn a_recorded_relation_without_a_catalog_loads() {
        let relation = Relation::new(Some("s".into()), "t".into());
        let mut recorded = serde_json::to_value(&relation).expect("relation should serialize");
        recorded
            .as_object_mut()
            .expect("relation serializes as an object")
            .remove("catalog")
            .expect("catalog should have been there to remove");

        let loaded: Relation =
            serde_json::from_value(recorded).expect("relation without catalog should load");
        assert_eq!(loaded, relation);
    }

    #[test]
    fn relation_hash_includes_catalog() {
        let relation = Relation::new(Some("s".into()), "t".into());
        let mut in_catalog = relation.clone();
        in_catalog.catalog = Some("d".into());
        assert_ne!(hash(&in_catalog), hash(&relation));
    }

    #[test]
    fn relation_from_object_name() {
        let relation = Relation::try_from_dialect(object_name(&["t"]), Dialect::PostgreSQL);
        assert_eq!(relation.unwrap(), Relation::from("t"));

        let relation = Relation::try_from_dialect(object_name(&["s", "t"]), Dialect::PostgreSQL);
        let relation = relation.unwrap();
        assert_eq!(relation.schema, Some("s".into()));
        assert_eq!(relation.name, "t");
    }

    #[test]
    fn relation_from_three_part_object_name() {
        let relation =
            Relation::try_from_dialect(object_name(&["d", "s", "t"]), Dialect::PostgreSQL);
        assert_eq!(
            relation.unwrap(),
            Relation::new(Some("s".into()), "t".into()).with_catalog(Some("d".into()))
        );

        let result = Relation::try_from_dialect(object_name(&["d", "s", "t"]), Dialect::MySQL);
        assert_matches!(
            result,
            Err(AstConversionError::Unsupported(msg)) if msg.contains("more than two parts")
        );
    }

    #[test]
    fn relation_from_four_part_object_name_is_unsupported() {
        let result =
            Relation::try_from_dialect(object_name(&["a", "d", "s", "t"]), Dialect::PostgreSQL);
        assert_matches!(
            result,
            Err(AstConversionError::Unsupported(msg)) if msg.contains("more than three parts")
        );
    }

    #[test]
    fn column_from_four_part_name() {
        let idents = ["d", "s", "t", "c"].map(Ident::new).to_vec();
        let column = Column::try_from_dialect(idents.clone(), Dialect::PostgreSQL).unwrap();
        assert_eq!(column.name, "c");
        assert_eq!(
            column.table,
            Some(Relation::new(Some("s".into()), "t".into()).with_catalog(Some("d".into())))
        );

        let result = Column::try_from_dialect(idents, Dialect::MySQL);
        assert_matches!(
            result,
            Err(AstConversionError::Unsupported(msg)) if msg.contains("more than three parts")
        );
    }

    #[test]
    fn column_from_five_part_name_is_unsupported() {
        let idents = ["a", "d", "s", "t", "c"].map(Ident::new).to_vec();
        let result = Column::try_from_dialect(idents, Dialect::PostgreSQL);
        assert_matches!(
            result,
            Err(AstConversionError::Unsupported(msg)) if msg.contains("more than four parts")
        );
    }
}
