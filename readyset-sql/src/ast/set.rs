use std::fmt;
use std::str::FromStr;

use itertools::Itertools;
use proptest::option;
use proptest::prelude::{any, any_with};
use proptest::{collection::vec, prelude::Strategy as _};
use readyset_util::fmt::fmt_with;
use serde::{Deserialize, Serialize};
use test_strategy::Arbitrary;

use crate::{
    AstConversionError, Dialect, DialectDisplay, IntoDialect, TryFromDialect, TryIntoDialect,
    ast::*,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum SetStatement {
    Variable(SetVariables),
    Names(SetNames),
    PostgresParameter(SetPostgresParameter),
    // `SET SESSION AUTHORIZATION` is Postgres-only and not round-trippable through both dialects,
    // so it is excluded from proptest generation, mirroring the `#[weight(0)]` variants on
    // `SqlQuery`.
    #[weight(0)]
    SessionAuthorization(SetSessionAuthorization),
}

impl TryFromDialect<sqlparser::ast::Set> for SetStatement {
    fn try_from_dialect(
        value: sqlparser::ast::Set,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        use sqlparser::ast::Set;
        match value {
            Set::SingleAssignment {
                scope,
                hivevar: _,
                variable,
                values,
            } => match dialect {
                Dialect::PostgreSQL => {
                    let scope = scope.map(TryInto::try_into).transpose()?;
                    // Postgres GUC names can be namespaced (`request.jwt.claims`,
                    // `app.tenant_id`). sqlparser yields one ObjectName part per
                    // dotted segment; rejoin them into a single identifier so the
                    // session mirror keys on the same `schema.name` string the
                    // `set_config` path records.
                    let parts = variable
                        .0
                        .into_iter()
                        .map(|part| part.try_into_dialect(dialect))
                        .collect::<Result<Vec<SqlIdentifier>, _>>()?;
                    let name: SqlIdentifier =
                        parts.iter().map(SqlIdentifier::as_str).join(".").into();
                    let value = values.try_into_dialect(dialect)?;
                    Ok(Self::PostgresParameter(SetPostgresParameter {
                        scope,
                        name,
                        value,
                    }))
                }
                Dialect::MySQL => {
                    let mut variable: Variable = variable.try_into_dialect(dialect)?;
                    if let Some(scope) = scope {
                        variable.scope = scope.into();
                    }
                    let value = values
                        .into_iter()
                        .exactly_one()
                        .map_err(|_| {
                            not_yet_implemented_err!("SET with single variable and multiple values")
                        })?
                        .try_into_dialect(dialect)?;
                    Ok(Self::Variable(SetVariables {
                        variables: vec![(variable, value)],
                    }))
                }
            },
            Set::MultipleAssignments { assignments } => {
                let variables = assignments
                    .into_iter()
                    .map(|sqlparser::ast::SetAssignment { scope, name, value }| {
                        let mut variable: Variable = name.try_into_dialect(dialect)?;
                        if let Some(scope) = scope {
                            variable.scope = scope.into();
                        }
                        let value = value.try_into_dialect(dialect)?;
                        Ok((variable, value))
                    })
                    .try_collect()?;
                Ok(Self::Variable(SetVariables { variables }))
            }
            Set::SetNames {
                charset_name,
                collation_name,
            } => Ok(Self::Names(SetNames {
                charset: charset_name.value.to_string(),
                collation: collation_name,
            })),
            Set::SetNamesDefault {} => Ok(Self::Names(SetNames {
                charset: "default".to_string(),
                collation: None,
            })),
            Set::SetSessionAuthorization(param) => {
                Ok(Self::SessionAuthorization(param.try_into_dialect(dialect)?))
            }
            // `SET [SESSION|LOCAL] ROLE <name>` is Postgres's keyword form for
            // the `role` GUC. Model it as the equivalent `SET role = <name>`
            // parameter so it flows through the same session mirror
            // (`apply_set_statement` resolves `role` + bypass) and proxies
            // upstream verbatim. `SET ROLE NONE` (no name) resets to the
            // session's startup role, i.e. `role = DEFAULT`.
            Set::SetRole {
                context_modifier,
                role_name,
            } => {
                let scope = context_modifier.map(TryInto::try_into).transpose()?;
                let value = match role_name {
                    Some(role) => SetPostgresParameterValue::Value(PostgresParameterValue::Single(
                        PostgresParameterValueInner::Identifier(role.value.into()),
                    )),
                    None => SetPostgresParameterValue::Default,
                };
                Ok(Self::PostgresParameter(SetPostgresParameter {
                    scope,
                    name: "role".into(),
                    value,
                }))
            }
            set => unsupported!("SET statement kind: {set}"),
        }
    }
}

impl DialectDisplay for SetStatement {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| {
            write!(f, "SET ")?;
            match self {
                Self::Variable(set) => write!(f, "{}", set.display(dialect)),
                Self::Names(set) => write!(f, "{set}"),
                Self::PostgresParameter(set) => write!(f, "{}", set.display(dialect)),
                Self::SessionAuthorization(set) => write!(f, "{set}"),
            }
        })
    }
}

impl SetStatement {
    pub fn variables(&self) -> Option<&[(Variable, Expr)]> {
        match self {
            SetStatement::Names(_)
            | SetStatement::PostgresParameter { .. }
            | SetStatement::SessionAuthorization(_) => None,
            SetStatement::Variable(set) => Some(&set.variables),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum PostgresParameterScope {
    Session,
    Local,
}

impl TryFrom<sqlparser::ast::ContextModifier> for PostgresParameterScope {
    type Error = AstConversionError;

    fn try_from(scope: sqlparser::ast::ContextModifier) -> Result<Self, Self::Error> {
        match scope {
            sqlparser::ast::ContextModifier::Session => Ok(PostgresParameterScope::Session),
            sqlparser::ast::ContextModifier::Local => Ok(PostgresParameterScope::Local),
            _ => unsupported!("Postgres only has LOCAL and SESSION scope, found {scope}"),
        }
    }
}

impl fmt::Display for PostgresParameterScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PostgresParameterScope::Session => write!(f, "SESSION"),
            PostgresParameterScope::Local => write!(f, "LOCAL"),
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum SetPostgresParameterValue {
    Default,
    Value(PostgresParameterValue),
}

impl TryFromDialect<Vec<sqlparser::ast::Expr>> for SetPostgresParameterValue {
    fn try_from_dialect(
        value: Vec<sqlparser::ast::Expr>,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        if value.len() == 1
            && let sqlparser::ast::Expr::Identifier(sqlparser::ast::Ident { value, .. }) = &value[0]
            && value.eq_ignore_ascii_case("DEFAULT")
        {
            return Ok(Self::Default);
        }
        let values = value.into_iter().map(|expr| expr.try_into_dialect(dialect));
        if values.len() == 1 {
            Ok(Self::Value(PostgresParameterValue::Single(
                values.exactly_one().unwrap()?,
            )))
        } else {
            Ok(Self::Value(PostgresParameterValue::List(
                values.try_collect()?,
            )))
        }
    }
}

impl DialectDisplay for SetPostgresParameterValue {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| match self {
            SetPostgresParameterValue::Default => write!(f, "DEFAULT"),
            SetPostgresParameterValue::Value(val) => write!(f, "{}", val.display(dialect)),
        })
    }
}

/// A *single* value which can be used as the value for a postgres parameter
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum PostgresParameterValueInner {
    Identifier(SqlIdentifier),
    Literal(Literal),
}

impl TryFromDialect<sqlparser::ast::Expr> for PostgresParameterValueInner {
    fn try_from_dialect(
        value: sqlparser::ast::Expr,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        match value {
            sqlparser::ast::Expr::Value(value) => Ok(Self::Literal(value.try_into()?)),
            sqlparser::ast::Expr::Identifier(ident) => {
                Ok(Self::Identifier(ident.into_dialect(dialect)))
            }
            sqlparser::ast::Expr::UnaryOp {
                op: sqlparser::ast::UnaryOperator::Minus,
                expr,
            } => match Literal::try_from(*expr)? {
                Literal::Integer(i) => Ok(Self::Literal(Literal::Integer(-i))),
                Literal::Number(n) => Ok(Self::Literal(Literal::Number(format!("-{n}")))),
                literal => {
                    unsupported!("unsupported negative Postgres parameter value {literal:?}")
                }
            },
            _ => unsupported!("unsupported Postgres parameter value {value:?}"),
        }
    }
}

impl DialectDisplay for PostgresParameterValueInner {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| match self {
            PostgresParameterValueInner::Identifier(ident) => write!(f, "{ident}"),
            PostgresParameterValueInner::Literal(lit) => write!(f, "{}", lit.display(dialect)),
        })
    }
}

/// The value for a postgres parameter, which can either be an identifier, a literal, or a list of
/// those
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum PostgresParameterValue {
    Single(PostgresParameterValueInner),
    List(Vec<PostgresParameterValueInner>),
}

impl PostgresParameterValue {
    /// Construct a [`PostgresParameterValue`] for a single literal
    pub fn literal<L>(literal: L) -> Self
    where
        Literal: From<L>,
    {
        Self::Single(PostgresParameterValueInner::Literal(literal.into()))
    }

    /// Construct a [`PostgresParameterValue`] for a single identifier
    pub fn identifier<I>(ident: I) -> Self
    where
        SqlIdentifier: From<I>,
    {
        Self::Single(PostgresParameterValueInner::Identifier(ident.into()))
    }

    /// Construct a [`PostgresParameterValue`] from a list of literal values
    pub fn list<L, I>(vals: L) -> Self
    where
        L: IntoIterator<Item = I>,
        Literal: From<I>,
    {
        Self::List(
            vals.into_iter()
                .map(|v| PostgresParameterValueInner::Literal(v.into()))
                .collect(),
        )
    }
}

impl DialectDisplay for PostgresParameterValue {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| match self {
            PostgresParameterValue::Single(v) => write!(f, "{}", v.display(dialect)),
            PostgresParameterValue::List(l) => {
                for (i, v) in l.iter().enumerate() {
                    if i != 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{}", v.display(dialect))?;
                }
                Ok(())
            }
        })
    }
}

/// Scope for a [`Variable`]
#[derive(
    Clone, Copy, Debug, Eq, Hash, PartialEq, PartialOrd, Ord, Serialize, Deserialize, Arbitrary,
)]
pub enum VariableScope {
    User,
    Local,
    Global,
    Session,
}

impl FromStr for VariableScope {
    type Err = AstConversionError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(if value.eq_ignore_ascii_case("@@LOCAL") {
            Self::Local
        } else if value.eq_ignore_ascii_case("@@GLOBAL") {
            Self::Global
        } else if value.eq_ignore_ascii_case("@@SESSION") || value.eq_ignore_ascii_case("@@") {
            Self::Session
        } else if value.eq_ignore_ascii_case("@") {
            Self::User
        } else {
            unsupported!("unexpected variable scope {value}")?
        })
    }
}

impl TryFrom<sqlparser::ast::ObjectNamePart> for VariableScope {
    type Error = AstConversionError;

    fn try_from(value: sqlparser::ast::ObjectNamePart) -> Result<Self, Self::Error> {
        match value {
            sqlparser::ast::ObjectNamePart::Identifier(ident) => ident.value.parse(),
            sqlparser::ast::ObjectNamePart::Function(_) => {
                unsupported!("identifier constructor in variable scope")
            }
        }
    }
}
impl From<sqlparser::ast::ContextModifier> for VariableScope {
    fn from(value: sqlparser::ast::ContextModifier) -> Self {
        match value {
            sqlparser::ast::ContextModifier::Session => Self::Session,
            sqlparser::ast::ContextModifier::Global => Self::Global,
            sqlparser::ast::ContextModifier::Local => Self::Local,
        }
    }
}

impl fmt::Display for VariableScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            VariableScope::User => Ok(()),
            VariableScope::Local => write!(f, "LOCAL"),
            VariableScope::Global => write!(f, "GLOBAL"),
            VariableScope::Session => write!(f, "SESSION"),
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, PartialOrd, Ord, Serialize, Deserialize, Arbitrary)]
pub struct Variable {
    pub scope: VariableScope,
    pub name: SqlIdentifier,
}

/// The qualifier of Readyset's own MySQL variables.
const READYSET_QUALIFIER: &str = "readyset";

fn split_variable(value: String) -> (Option<VariableScope>, SqlIdentifier) {
    let lowered = value[..(10.min(value.len()))].to_lowercase();
    if lowered.starts_with("@@local.") {
        (Some(VariableScope::Local), value[8..].into())
    } else if lowered.starts_with("@@global.") {
        (Some(VariableScope::Global), value[9..].into())
    } else if lowered.starts_with("@@session.") {
        (Some(VariableScope::Session), value[10..].into())
    } else if lowered.starts_with("@@") {
        (Some(VariableScope::Session), value[2..].into())
    } else if lowered.starts_with("@") {
        (Some(VariableScope::User), value[1..].into())
    } else {
        (None, value.into())
    }
}

impl TryFromDialect<String> for Variable {
    fn try_from_dialect(value: String, dialect: Dialect) -> Result<Self, AstConversionError> {
        match dialect {
            Dialect::PostgreSQL => {
                failed!("Attempting to convert Postgres parameter to MySQL variable")
            }
            Dialect::MySQL => {
                let (scope, name) = split_variable(value);
                Ok(Variable {
                    scope: scope.unwrap_or(VariableScope::Local),
                    name,
                })
            }
        }
    }
}

impl TryFromDialect<sqlparser::ast::Ident> for Variable {
    fn try_from_dialect(
        value: sqlparser::ast::Ident,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        // XXX(mvzink): We lowercase across the board (even ignoring dialect) just to match nom-sql
        value.value.to_lowercase().try_into_dialect(dialect)
    }
}

impl TryFromDialect<Vec<sqlparser::ast::Ident>> for Variable {
    fn try_from_dialect(
        mut value: Vec<sqlparser::ast::Ident>,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        if dialect == Dialect::PostgreSQL {
            return failed!("Attempt to convert Postgres parameter to MySQL variable");
        }
        // XXX(mvzink): We lowercase across the board (even ignoring dialect) just to match nom-sql
        let name = value
            .pop()
            .ok_or_else(|| failed_err!("Empty variable name"))?
            .value
            .to_lowercase();
        // Readyset's own settings, such as `readyset.wait_on_write_ms`, are dotted names under
        // the `readyset` qualifier, which Readyset handles without the upstream.
        if value
            .last()
            .is_some_and(|qualifier| qualifier.value.eq_ignore_ascii_case(READYSET_QUALIFIER))
        {
            value.pop();
            let scope = match value.pop() {
                Some(scope) => scope.value.parse()?,
                None => VariableScope::Local,
            };
            return if value.is_empty() {
                Ok(Self {
                    scope,
                    name: format!("{READYSET_QUALIFIER}.{name}").into(),
                })
            } else {
                failed!("Invalid variable name remainder {value:?} (name: {name:?})")
            };
        }
        if value.is_empty() {
            Ok(name.try_into_dialect(dialect)?)
        } else if value.len() == 1 {
            let scope = value.pop().unwrap().value.parse()?;
            Ok(Self {
                scope,
                name: name.into(),
            })
        } else {
            failed!("Invalid variable name remainder {value:?} (name: {name:?})")
        }
    }
}

impl TryFromDialect<sqlparser::ast::ObjectName> for Variable {
    fn try_from_dialect(
        value: sqlparser::ast::ObjectName,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        let idents: Vec<_> = value
            .0
            .into_iter()
            .map(|part| match part {
                sqlparser::ast::ObjectNamePart::Identifier(ident) => Ok(ident),
                sqlparser::ast::ObjectNamePart::Function(_) => {
                    unsupported!("identifier constructor in variable name")
                }
            })
            .try_collect()?;
        idents.try_into_dialect(dialect)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct SetVariables {
    /// A list of variables and their assigned values
    #[strategy(vec(any::<(Variable, Literal)>().prop_map(|(var, lit)| (var, Expr::Literal(lit))), 1..=10))]
    pub variables: Vec<(Variable, Expr)>,
}

impl Variable {
    /// If the variable is one of Local, Global or Session, returns the variable name
    pub fn as_non_user_var(&self) -> Option<&str> {
        if self.scope == VariableScope::User {
            None
        } else {
            Some(&self.name)
        }
    }

    pub fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| {
            match dialect {
                Dialect::PostgreSQL => {
                    // Postgres doesn't have variable scope
                }
                Dialect::MySQL => {
                    if self.scope == VariableScope::User {
                        write!(f, "@")?;
                    } else {
                        write!(f, "@@{}.", self.scope)?;
                    }
                }
            }
            write!(f, "{}", self.name)
        })
    }
}

impl DialectDisplay for SetVariables {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| {
            write!(
                f,
                "{}",
                self.variables
                    .iter()
                    .map(|(var, value)| format!(
                        "{} = {}",
                        var.display(dialect),
                        value.display(dialect)
                    ))
                    .join(", ")
            )
        })
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct SetNames {
    #[any(r#"\w{1,16}"#.into())]
    pub charset: String,
    #[strategy(option::of(any_with::<String>(r#"\w{1,16}"#.into())))]
    pub collation: Option<String>,
}

impl fmt::Display for SetNames {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "NAMES '{}'", self.charset)?;
        if let Some(collation) = self.collation.as_ref() {
            write!(f, " COLLATE '{collation}'")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct SetPostgresParameter {
    pub scope: Option<PostgresParameterScope>,
    pub name: SqlIdentifier,
    pub value: SetPostgresParameterValue,
}

impl DialectDisplay for SetPostgresParameter {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| {
            if let Some(scope) = self.scope {
                write!(f, "{scope} ")?;
            }
            write!(f, "{} = {}", self.name, self.value.display(dialect))
        })
    }
}

/// The target authorization of a `SET [LOCAL] SESSION AUTHORIZATION` statement. `RESET SESSION
/// AUTHORIZATION` is modeled as the [`SessionAuthorizationValue::Default`] case.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum SessionAuthorizationValue {
    Default,
    User(SqlIdentifier),
}

impl fmt::Display for SessionAuthorizationValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SessionAuthorizationValue::Default => write!(f, "DEFAULT"),
            SessionAuthorizationValue::User(user) => write!(f, "{user}"),
        }
    }
}

/// A Postgres `SET [LOCAL] SESSION AUTHORIZATION { user | DEFAULT }` statement.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct SetSessionAuthorization {
    pub local: bool,
    pub value: SessionAuthorizationValue,
}

impl TryFromDialect<sqlparser::ast::SetSessionAuthorizationParam> for SetSessionAuthorization {
    fn try_from_dialect(
        value: sqlparser::ast::SetSessionAuthorizationParam,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        use sqlparser::ast::{ContextModifier, SetSessionAuthorizationParamKind};
        let local = match value.scope {
            ContextModifier::Local => true,
            ContextModifier::Session => false,
            ContextModifier::Global => {
                unsupported!("SET GLOBAL SESSION AUTHORIZATION is not supported")?
            }
        };
        let auth = match value.kind {
            SetSessionAuthorizationParamKind::Default => SessionAuthorizationValue::Default,
            SetSessionAuthorizationParamKind::User(ident) => {
                SessionAuthorizationValue::User(ident.into_dialect(dialect))
            }
        };
        Ok(Self { local, value: auth })
    }
}

impl fmt::Display for SetSessionAuthorization {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.local {
            write!(f, "LOCAL ")?;
        }
        write!(f, "SESSION AUTHORIZATION {}", self.value)
    }
}
