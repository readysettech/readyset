use std::{cmp::Ordering, fmt};

use itertools::Itertools;
use readyset_util::fmt::fmt_with;
use serde::{Deserialize, Serialize};
use sqlparser::ast::GeneratedAs;
use test_strategy::Arbitrary;

use crate::{
    AstConversionError, Dialect, DialectDisplay, FromDialect, IntoDialect, TryFromDialect,
    TryIntoDialect, ast::*,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct Column {
    pub name: SqlIdentifier,
    pub table: Option<Relation>,
}

impl From<SqlIdentifier> for Column {
    fn from(name: SqlIdentifier) -> Self {
        Column { name, table: None }
    }
}

impl From<&'_ str> for Column {
    fn from(c: &str) -> Column {
        match c.split_once('.') {
            None => Column {
                name: c.into(),
                table: None,
            },
            Some((table_name, col_name)) => Column {
                name: col_name.into(),
                table: Some(table_name.into()),
            },
        }
    }
}

impl FromDialect<sqlparser::ast::Ident> for Column {
    fn from_dialect(value: sqlparser::ast::Ident, dialect: Dialect) -> Self {
        Self {
            name: value.into_dialect(dialect),
            table: None,
        }
    }
}

impl TryFromDialect<Vec<sqlparser::ast::Ident>> for Column {
    fn try_from_dialect(
        value: Vec<sqlparser::ast::Ident>,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        match (dialect, value.len()) {
            (Dialect::PostgreSQL, 5..) => unsupported!(
                "column name with more than four parts: {}",
                value.iter().join(".")
            )?,
            (Dialect::MySQL, 4..) => unsupported!(
                "column name with more than three parts: {}",
                value.iter().join(".")
            )?,
            _ => {}
        }
        let mut parts = value.into_iter().rev();
        let mut next = || parts.next().map(|part| part.into_dialect(dialect));
        let name =
            next().ok_or_else(|| failed_err!("Expected at least one identifier in column name"))?;
        let table = next().map(|table| {
            let schema = next();
            Relation::new(schema, table).with_catalog(next())
        });
        Ok(Self { name, table })
    }
}

impl TryFromDialect<sqlparser::ast::ObjectName> for Column {
    fn try_from_dialect(
        value: sqlparser::ast::ObjectName,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        use sqlparser::ast::ObjectNamePart;
        let idents: Vec<_> = value
            .0
            .into_iter()
            .map(|part| match part {
                ObjectNamePart::Identifier(ident) => Ok(ident),
                ObjectNamePart::Function(_) => {
                    failed!("Unexpected identifier constructor in column")
                }
            })
            .try_collect()?;
        idents.try_into_dialect(dialect)
    }
}

impl FromDialect<sqlparser::ast::ViewColumnDef> for Column {
    fn from_dialect(value: sqlparser::ast::ViewColumnDef, dialect: Dialect) -> Self {
        Self {
            name: value.name.into_dialect(dialect),
            table: None,
        }
    }
}

impl TryFromDialect<sqlparser::ast::IndexColumn> for Column {
    /// Convert an arbitrary key part expression into a simple column reference.
    ///
    /// - `column` => `column`
    /// - `table.column` => `table.column`
    /// - `column(10)` => `column`
    /// - `(expr)` => unsupported
    ///
    /// This is used for ForeignKey columns which don't support functional expressions.
    fn try_from_dialect(
        value: sqlparser::ast::IndexColumn,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        let sqlparser::ast::IndexColumn {
            column: sqlparser::ast::OrderByExpr { expr, .. },
            ..
        } = value;
        match expr {
            sqlparser::ast::Expr::Identifier(ident) => Ok(ident.into_dialect(dialect)),
            sqlparser::ast::Expr::CompoundIdentifier(idents) => idents.try_into_dialect(dialect),
            sqlparser::ast::Expr::Function(sqlparser::ast::Function {
                name,
                args:
                    ref arglist @ sqlparser::ast::FunctionArguments::List(
                        sqlparser::ast::FunctionArgumentList { ref args, .. },
                    ),
                ..
            }) => {
                if args.len() == 1
                    && matches!(
                        args[0],
                        sqlparser::ast::FunctionArg::Unnamed(
                            sqlparser::ast::FunctionArgExpr::Expr(sqlparser::ast::Expr::Value(
                                sqlparser::ast::ValueWithSpan {
                                    value: sqlparser::ast::Value::Number(..),
                                    ..
                                }
                            ))
                        )
                    )
                {
                    name.try_into_dialect(dialect)
                } else {
                    unsupported!(
                        "function expression used as index column wasn't column prefix: {name}({arglist})"
                    )
                }
            }
            _ => unsupported!("non-column expression used as index column: {expr}"),
        }
    }
}

impl TryFromDialect<sqlparser::ast::IndexColumn> for IndexKeyPart {
    /// Convert an index column to either a simple column reference or a functional expression.
    ///
    /// - `column` => `IndexKeyPart::Column(column)`
    /// - `table.column` => `IndexKeyPart::Column(table.column)`
    /// - `column(10)` => `IndexKeyPart::Column(column)` (prefix syntax)
    /// - `(CAST(col AS UNSIGNED ARRAY))` => `IndexKeyPart::Expr(...)`
    fn try_from_dialect(
        value: sqlparser::ast::IndexColumn,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        let sqlparser::ast::IndexColumn {
            column: sqlparser::ast::OrderByExpr { expr, .. },
            ..
        } = value;
        match expr {
            // Simple column reference
            sqlparser::ast::Expr::Identifier(ident) => {
                Ok(IndexKeyPart::Column(ident.into_dialect(dialect)))
            }
            // Qualified column reference (table.column)
            sqlparser::ast::Expr::CompoundIdentifier(idents) => {
                Ok(IndexKeyPart::Column(idents.try_into_dialect(dialect)?))
            }
            // Function call - might be column prefix or functional expression
            sqlparser::ast::Expr::Function(sqlparser::ast::Function {
                name,
                args:
                    sqlparser::ast::FunctionArguments::List(sqlparser::ast::FunctionArgumentList {
                        ref args,
                        ..
                    }),
                ..
            }) => {
                // Check if this is a column prefix like `column(10)`
                if args.len() == 1
                    && matches!(
                        args[0],
                        sqlparser::ast::FunctionArg::Unnamed(
                            sqlparser::ast::FunctionArgExpr::Expr(sqlparser::ast::Expr::Value(
                                sqlparser::ast::ValueWithSpan {
                                    value: sqlparser::ast::Value::Number(..),
                                    ..
                                }
                            ))
                        )
                    )
                {
                    // Column prefix - extract as Column
                    Ok(IndexKeyPart::Column(name.try_into_dialect(dialect)?))
                } else {
                    // Functional expression - store as Expr
                    Ok(IndexKeyPart::Expr(Box::new(
                        sqlparser::ast::Expr::Function(sqlparser::ast::Function {
                            name,
                            args: sqlparser::ast::FunctionArguments::List(
                                sqlparser::ast::FunctionArgumentList {
                                    args: args.clone(),
                                    duplicate_treatment: None,
                                    clauses: vec![],
                                },
                            ),
                            filter: None,
                            null_treatment: None,
                            over: None,
                            within_group: vec![],
                            parameters: sqlparser::ast::FunctionArguments::None,
                            uses_odbc_syntax: false,
                        })
                        .try_into_dialect(dialect)?,
                    )))
                }
            }
            // Any other expression (CAST, nested parentheses, etc.) - store as Expr
            other => Ok(IndexKeyPart::Expr(Box::new(
                other.try_into_dialect(dialect)?,
            ))),
        }
    }
}

impl TryFromDialect<Vec<sqlparser::ast::Assignment>> for Vec<(Column, Expr)> {
    fn try_from_dialect(
        assignments: Vec<sqlparser::ast::Assignment>,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        let mut result = Vec::with_capacity(assignments.len());

        for assignment in assignments {
            match assignment.target {
                sqlparser::ast::AssignmentTarget::ColumnName(object_name) => {
                    let column = object_name.try_into_dialect(dialect)?;
                    let value = assignment.value.try_into_dialect(dialect)?;
                    result.push((column, value));
                }
                sqlparser::ast::AssignmentTarget::Tuple(v1) => match assignment.value {
                    sqlparser::ast::Expr::Tuple(v2) => {
                        if v1.len() != v2.len() {
                            unsupported!(
                                "Tuple assignment with mismatched element counts ({} elements with {} values)",
                                v1.len(),
                                v2.len()
                            )?;
                        }

                        for (target, value) in v1.into_iter().zip(v2) {
                            let column = target.try_into_dialect(dialect)?;
                            let expr = value.try_into_dialect(dialect)?;
                            result.push((column, expr));
                        }
                    }
                    _ => unsupported!("Tuple assignment with non-tuple value")?,
                },
            }
        }

        Ok(result)
    }
}

impl Ord for Column {
    fn cmp(&self, other: &Column) -> Ordering {
        match (self.table.as_ref(), other.table.as_ref()) {
            (Some(s), Some(o)) => (s, &self.name).cmp(&(o, &other.name)),
            _ => self.name.cmp(&other.name),
        }
    }
}

impl PartialOrd for Column {
    fn partial_cmp(&self, other: &Column) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl DialectDisplay for Column {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| {
            if let Some(ref table) = self.table {
                write!(f, "{}.", table.display(dialect))?;
            }
            write!(f, "{}", dialect.quote_identifier(&self.name))
        })
    }
}

impl Column {
    /// Like [`display()`](Self::display) except the schema, table, and column name will not be
    /// quoted.
    ///
    /// This should not be used to emit SQL code and instead should mostly be for error messages.
    pub fn display_unquoted(&self) -> impl fmt::Display + Copy + '_ {
        fmt_with(move |f| {
            if let Some(ref table) = self.table {
                write!(f, "{}.", table.display_unquoted())?;
            }
            write!(f, "{}", self.name)
        })
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum ColumnConstraint {
    Null,
    NotNull,
    CharacterSet(CollationName),
    Collation(CollationName),
    DefaultValue(Expr),
    AutoIncrement,
    PrimaryKey,
    Unique,
    /// NOTE(aspen): Yes, this really is its own special thing, not just an expression - see
    /// <https://dev.mysql.com/doc/refman/8.0/en/timestamp-initialization.html>
    OnUpdateCurrentTimestamp(Option<Literal>),
    /// MySQL `ZEROFILL`. Not generated, since the column type depends on it.
    #[weight(0)]
    ZeroFill,
}

impl DialectDisplay for ColumnConstraint {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| match self {
            Self::Null => write!(f, "NULL"),
            Self::NotNull => write!(f, "NOT NULL"),
            Self::CharacterSet(charset) => write!(f, "CHARACTER SET {charset}"),
            Self::Collation(collation) => write!(f, "COLLATE {collation}"),
            Self::DefaultValue(expr) => write!(f, "DEFAULT {}", expr.display(dialect)),
            Self::AutoIncrement => write!(f, "AUTO_INCREMENT"),
            Self::PrimaryKey => write!(f, "PRIMARY KEY"),
            Self::Unique => write!(f, "UNIQUE"),
            Self::OnUpdateCurrentTimestamp(opt) => {
                write!(f, "ON UPDATE CURRENT_TIMESTAMP")?;
                if let Some(lit) = opt {
                    write!(f, "({})", lit.display(dialect))?;
                }
                Ok(())
            }
            Self::ZeroFill => write!(f, "ZEROFILL"),
        })
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct ColumnSpecification {
    pub column: Column,
    pub sql_type: SqlType,
    pub generated: Option<GeneratedColumn>,
    pub constraints: Vec<ColumnConstraint>,
    pub comment: Option<String>,
    /// Whether this column is INVISIBLE (MySQL 8.0.23+). Invisible columns are excluded from
    /// `SELECT *` but can still be referenced explicitly.
    #[serde(default)]
    pub invisible: bool,
}

/// The type of a MySQL `ZEROFILL` column: unsigned, with the display width as in MySQL.
fn zerofill_sql_type(
    data_type: sqlparser::ast::DataType,
    dialect: Dialect,
) -> Result<SqlType, AstConversionError> {
    use sqlparser::ast::{DataType, ExactNumberInfo};

    let width = |w: Option<u64>| w.map(|w| w as u16);
    let sql_type = match data_type {
        // The default precision in MySQL
        DataType::Decimal(ExactNumberInfo::None)
        | DataType::DecimalUnsigned(ExactNumberInfo::None)
        | DataType::Dec(ExactNumberInfo::None)
        | DataType::DecUnsigned(ExactNumberInfo::None)
        | DataType::Numeric(ExactNumberInfo::None) => SqlType::Decimal(10, 0),
        // FLOAT(p) with p > 24 is a DOUBLE column in MySQL
        DataType::Float(ExactNumberInfo::Precision(p))
        | DataType::FloatUnsigned(ExactNumberInfo::Precision(p))
            if p > 24 =>
        {
            SqlType::Double
        }
        // There is no display width on SqlType::Float and SqlType::Double
        DataType::Float(ExactNumberInfo::PrecisionAndScale(..))
        | DataType::FloatUnsigned(ExactNumberInfo::PrecisionAndScale(..))
        | DataType::Double(ExactNumberInfo::PrecisionAndScale(..))
        | DataType::DoubleUnsigned(ExactNumberInfo::PrecisionAndScale(..)) => {
            unsupported!("ZEROFILL on FLOAT(M,D) or DOUBLE(M,D)")?
        }
        // MySQL synonyms for SMALLINT, INT, BIGINT, DECIMAL and DOUBLE
        DataType::Int2(w) => SqlType::SmallIntUnsigned(width(w)),
        DataType::Int4(w) => SqlType::IntUnsigned(width(w)),
        DataType::Int8(w) => SqlType::BigIntUnsigned(width(w)),
        DataType::Numeric(info) => SqlType::try_from_dialect(DataType::Decimal(info), dialect)?,
        DataType::Real | DataType::RealUnsigned => SqlType::Double,
        data_type => SqlType::try_from_dialect(data_type, dialect)?.into_unsigned(),
    };
    // The default display widths in MySQL
    Ok(match sql_type {
        SqlType::TinyIntUnsigned(None) => SqlType::TinyIntUnsigned(Some(3)),
        SqlType::SmallIntUnsigned(None) => SqlType::SmallIntUnsigned(Some(5)),
        SqlType::MediumIntUnsigned(None) => SqlType::MediumIntUnsigned(Some(8)),
        SqlType::IntUnsigned(None) => SqlType::IntUnsigned(Some(10)),
        SqlType::BigIntUnsigned(None) => SqlType::BigIntUnsigned(Some(20)),
        sql_type => sql_type,
    })
}

impl TryFromDialect<sqlparser::ast::ColumnDef> for ColumnSpecification {
    fn try_from_dialect(
        value: sqlparser::ast::ColumnDef,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        use sqlparser::{
            keywords::Keyword,
            tokenizer::{Token, Word},
        };

        let mut comment = None;
        let mut constraints = vec![];
        let mut generated = None;
        let mut invisible = false;
        let sql_type = match value.data_type {
            sqlparser::ast::DataType::Zerofill(data_type) => {
                constraints.push(ColumnConstraint::ZeroFill);
                zerofill_sql_type(*data_type, dialect)?
            }
            data_type => data_type.try_into_dialect(dialect)?,
        };
        for option in value.options {
            match option.option {
                sqlparser::ast::ColumnOption::Null => constraints.push(ColumnConstraint::Null),
                sqlparser::ast::ColumnOption::NotNull => {
                    constraints.push(ColumnConstraint::NotNull)
                }
                sqlparser::ast::ColumnOption::Default(expr) => constraints.push(
                    ColumnConstraint::DefaultValue(expr.try_into_dialect(dialect)?),
                ),
                sqlparser::ast::ColumnOption::Unique(_) => {
                    constraints.push(ColumnConstraint::Unique)
                }
                sqlparser::ast::ColumnOption::PrimaryKey(_) => {
                    constraints.push(ColumnConstraint::PrimaryKey)
                }
                sqlparser::ast::ColumnOption::ForeignKey(_) => {
                    return not_yet_implemented!("foreign key");
                }
                sqlparser::ast::ColumnOption::DialectSpecific(vec) => {
                    if vec.iter().any(|token| {
                        matches!(
                            token,
                            Token::Word(Word {
                                keyword: Keyword::AUTO_INCREMENT,
                                ..
                            })
                        )
                    }) {
                        constraints.push(ColumnConstraint::AutoIncrement)
                    }
                }
                sqlparser::ast::ColumnOption::CharacterSet(name) => {
                    constraints.push(ColumnConstraint::CharacterSet(name.try_into()?))
                }
                sqlparser::ast::ColumnOption::Collation(name) => {
                    constraints.push(ColumnConstraint::Collation(name.try_into()?))
                }
                sqlparser::ast::ColumnOption::Comment(s) => {
                    comment = Some(s);
                }
                sqlparser::ast::ColumnOption::OnUpdate(expr) => {
                    use sqlparser::ast::{
                        Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
                        FunctionArguments,
                    };
                    if let sqlparser::ast::Expr::Function(Function { name, args, .. }) = expr
                        && name.to_string().eq_ignore_ascii_case("CURRENT_TIMESTAMP")
                    {
                        let arg = match args {
                            FunctionArguments::None => None,
                            FunctionArguments::Subquery(_query) => {
                                return failed!("subquery argument to CURRENT_TIMESTAMP");
                            }
                            FunctionArguments::List(FunctionArgumentList { args, .. }) => {
                                match args.into_iter().exactly_one().map_err(|_| {
                                    failed_err!(
                                        "Expected exactly one argument to CURRENT_TIMESTAMP()"
                                    )
                                })? {
                                    FunctionArg::Named { arg, .. }
                                    | FunctionArg::ExprNamed { arg, .. }
                                    | FunctionArg::Unnamed(arg) => Some(arg),
                                }
                            }
                        };
                        let value: Option<Expr> = arg
                            .map(|arg| match arg {
                                FunctionArgExpr::Expr(expr) => expr.try_into_dialect(dialect),
                                FunctionArgExpr::QualifiedWildcard(_)
                                | FunctionArgExpr::Wildcard
                                | FunctionArgExpr::WildcardWithOptions(_) => {
                                    failed!("Unexpected wildcard arg to CURRENT_TIMESTAMP()")
                                }
                            })
                            .transpose()?;
                        let literal = value
                            .map(|expr| match expr {
                                Expr::Literal(literal) => Ok(literal),
                                _ => failed!("Unexpected expression in CURRENT_TIMESTAMP()"),
                            })
                            .transpose()?;
                        constraints.push(ColumnConstraint::OnUpdateCurrentTimestamp(literal));
                    }
                }
                sqlparser::ast::ColumnOption::Generated {
                    generated_as,
                    sequence_options: _,
                    generation_expr,
                    generation_expr_mode,
                    generated_keyword: _,
                } => {
                    let kind = match generated_as {
                        GeneratedAs::Always | GeneratedAs::ExpStored => GeneratedKind::Always,
                        GeneratedAs::ByDefault => GeneratedKind::ByDefault,
                    };
                    generated = Some(GeneratedColumn {
                        expr: generation_expr
                            .map(|e| e.try_into_dialect(dialect))
                            .transpose()?,
                        kind,
                        stored: generation_expr_mode
                            == Some(sqlparser::ast::GeneratedExpressionMode::Stored),
                    })
                }
                sqlparser::ast::ColumnOption::Materialized(_)
                | sqlparser::ast::ColumnOption::Ephemeral(_)
                | sqlparser::ast::ColumnOption::Alias(_)
                | sqlparser::ast::ColumnOption::Check(_)
                | sqlparser::ast::ColumnOption::Options(_)
                | sqlparser::ast::ColumnOption::Identity(_)
                | sqlparser::ast::ColumnOption::OnConflict(_)
                | sqlparser::ast::ColumnOption::Policy(_)
                | sqlparser::ast::ColumnOption::Srid(_)
                | sqlparser::ast::ColumnOption::Tags(_) => {
                    // Don't care about these options
                }
                sqlparser::ast::ColumnOption::Invisible => {
                    invisible = true;
                }
            }
        }
        Ok(Self {
            column: value.name.into_dialect(dialect),
            sql_type,
            constraints,
            comment,
            generated,
            invisible,
        })
    }
}

impl ColumnSpecification {
    pub fn new(column: Column, sql_type: SqlType) -> ColumnSpecification {
        ColumnSpecification {
            column,
            sql_type,
            generated: None,
            constraints: vec![],
            comment: None,
            invisible: false,
        }
    }

    pub fn with_constraints(
        column: Column,
        sql_type: SqlType,
        constraints: Vec<ColumnConstraint>,
    ) -> ColumnSpecification {
        ColumnSpecification {
            column,
            sql_type,
            generated: None,
            constraints,
            comment: None,
            invisible: false,
        }
    }

    pub fn has_default(&self) -> Option<&Literal> {
        self.constraints.iter().find_map(|c| match c {
            ColumnConstraint::DefaultValue(Expr::Literal(l)) => Some(l),
            _ => None,
        })
    }

    /// Returns true if the column is not nullable
    pub fn is_not_null(&self) -> bool {
        self.constraints
            .iter()
            .any(|c| matches!(c, ColumnConstraint::NotNull))
    }

    /// Returns the character set for the column, if one is set.
    pub fn get_charset(&self) -> Option<&str> {
        // Character set is a constraint in Text fields only
        if !self.sql_type.is_any_text() {
            return None;
        }
        self.constraints.iter().find_map(|c| match c {
            ColumnConstraint::CharacterSet(charset) => Some(charset.name.as_str()),
            _ => None,
        })
    }

    /// Returns the collation for the column, if one is set.
    pub fn get_collation(&self) -> Option<&str> {
        // Collation is a constraint in Text fields only
        if !self.sql_type.is_any_text() {
            return None;
        }
        self.constraints.iter().find_map(|c| match c {
            ColumnConstraint::Collation(collation) => Some(collation.name.as_str()),
            _ => None,
        })
    }

    pub fn get_default_value(&self) -> Option<&Literal> {
        self.constraints.iter().find_map(|c| match c {
            ColumnConstraint::DefaultValue(Expr::Literal(l)) => Some(l),
            _ => None,
        })
    }
}

impl DialectDisplay for ColumnSpecification {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| {
            write!(
                f,
                "{} {}",
                dialect.quote_identifier(&self.column.name),
                self.sql_type.display(dialect)
            )?;

            for constraint in &self.constraints {
                write!(f, " {}", constraint.display(dialect))?;
            }

            if let Some(ref comment) = self.comment {
                write!(f, " COMMENT '{comment}'")?;
            }

            if self.invisible {
                write!(f, " INVISIBLE")?;
            }

            Ok(())
        })
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum GeneratedKind {
    /// `GENERATED ALWAYS AS ...`
    Always,
    /// `GENERATED BY DEFAULT AS IDENTITY`
    ByDefault,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct GeneratedColumn {
    /// The generation expression, or `None` for identity columns.
    pub expr: Option<Expr>,
    /// `ALWAYS` vs `BY DEFAULT` (for identity columns).
    pub kind: GeneratedKind,
    /// Whether the column is `STORED` (vs `VIRTUAL`). Only meaningful when `expr` is `Some`.
    pub stored: bool,
}

impl Arbitrary for GeneratedColumn {
    type Parameters = ();
    type Strategy = proptest::strategy::BoxedStrategy<Self>;

    fn arbitrary_with(_: Self::Parameters) -> Self::Strategy {
        use proptest::prelude::*;

        prop_oneof![
            // Computed column: GENERATED ALWAYS AS (expr) [STORED | VIRTUAL]
            (any::<Expr>(), any::<bool>()).prop_map(|(expr, stored)| GeneratedColumn {
                expr: Some(expr),
                kind: GeneratedKind::Always,
                stored,
            }),
            // Identity column: GENERATED ALWAYS AS IDENTITY
            Just(GeneratedColumn {
                expr: None,
                kind: GeneratedKind::Always,
                stored: false,
            }),
            // Identity column: GENERATED BY DEFAULT AS IDENTITY
            Just(GeneratedColumn {
                expr: None,
                kind: GeneratedKind::ByDefault,
                stored: false,
            }),
        ]
        .boxed()
    }
}

impl fmt::Display for GeneratedColumn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match &self.expr {
            Some(expr) => write!(
                f,
                "GENERATED ALWAYS AS ({}) {} ",
                expr.display(Dialect::MySQL),
                if self.stored { "STORED" } else { "VIRTUAL" }
            ),
            None => {
                let kind = match self.kind {
                    GeneratedKind::Always => "ALWAYS",
                    GeneratedKind::ByDefault => "BY DEFAULT",
                };
                write!(f, "GENERATED {kind} AS IDENTITY")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Dialect, TryIntoDialect};

    fn parse_columns(dialect: Dialect, sql: &str) -> Vec<ColumnSpecification> {
        let sqlparser_dialect: Box<dyn sqlparser::dialect::Dialect> = match dialect {
            Dialect::PostgreSQL => Box::new(sqlparser::dialect::PostgreSqlDialect {}),
            Dialect::MySQL => Box::new(sqlparser::dialect::MySqlDialect {}),
        };
        let stmts = sqlparser::parser::Parser::parse_sql(sqlparser_dialect.as_ref(), sql)
            .expect("failed to parse SQL");
        let stmt = stmts.into_iter().next().expect("no statements parsed");
        match stmt {
            sqlparser::ast::Statement::CreateTable(ct) => ct
                .columns
                .into_iter()
                .map(|col| {
                    col.try_into_dialect(dialect)
                        .expect("column conversion failed")
                })
                .collect(),
            other => panic!("expected CreateTable, got {:?}", other),
        }
    }

    #[test]
    fn postgres_generated_always_as_identity() {
        let cols = parse_columns(
            Dialect::PostgreSQL,
            "CREATE TABLE t (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY)",
        );
        assert_eq!(cols.len(), 1);
        let col = &cols[0];
        assert_eq!(col.column.name.as_str(), "id");
        let gc = col.generated.as_ref().expect("should have generated info");
        assert_eq!(gc.expr, None);
        assert_eq!(gc.kind, GeneratedKind::Always);
    }

    #[test]
    fn postgres_generated_by_default_as_identity() {
        let cols = parse_columns(
            Dialect::PostgreSQL,
            "CREATE TABLE t (id BIGINT GENERATED BY DEFAULT AS IDENTITY)",
        );
        assert_eq!(cols.len(), 1);
        let gc = cols[0]
            .generated
            .as_ref()
            .expect("should have generated info");
        assert_eq!(gc.expr, None);
        assert_eq!(gc.kind, GeneratedKind::ByDefault);
    }

    #[test]
    fn postgres_generated_always_as_expr_stored() {
        let cols = parse_columns(
            Dialect::PostgreSQL,
            "CREATE TABLE t (a INT, b INT, c INT GENERATED ALWAYS AS (a + b) STORED)",
        );
        assert_eq!(cols.len(), 3);
        let gc = cols[2]
            .generated
            .as_ref()
            .expect("should have generated info");
        assert!(gc.expr.is_some(), "computed column should have an expr");
        assert_eq!(gc.kind, GeneratedKind::Always);
        assert!(gc.stored);
    }

    #[test]
    fn mysql_generated_column() {
        let cols = parse_columns(
            Dialect::MySQL,
            "CREATE TABLE t (a INT, b INT GENERATED ALWAYS AS (a + 1) VIRTUAL)",
        );
        assert_eq!(cols.len(), 2);
        let gc = cols[1]
            .generated
            .as_ref()
            .expect("should have generated info");
        assert!(gc.expr.is_some());
        assert_eq!(gc.kind, GeneratedKind::Always);
        assert!(!gc.stored);
    }

    #[test]
    fn mysql_invisible_column() {
        let cols = parse_columns(Dialect::MySQL, "CREATE TABLE foo (a INT, b INT INVISIBLE)");
        assert_eq!(cols.len(), 2);
        assert!(!cols[0].invisible, "column 'a' should be visible");
        assert!(cols[1].invisible, "column 'b' should be invisible");
    }

    #[test]
    fn mysql_invisible_column_round_trip() {
        let cols = parse_columns(Dialect::MySQL, "CREATE TABLE foo (a INT, b INT INVISIBLE)");
        let displayed = cols[1].display(Dialect::MySQL).to_string();
        assert!(
            displayed.contains("INVISIBLE"),
            "DialectDisplay should emit INVISIBLE, got: {displayed}"
        );
    }
}
