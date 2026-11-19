use std::fmt;

use itertools::Itertools;
use proptest::{
    prelude::{Strategy as _, any_with},
    sample::size_range,
};
use readyset_util::fmt::fmt_with;
use readyset_util::redacted::{RedactedString, Sensitive};
use serde::{Deserialize, Serialize};
use sqlparser::ast::RenameTableNameKind;
use test_strategy::Arbitrary;

use crate::{
    AstConversionError, Dialect, DialectDisplay, IntoDialect, TryFromDialect, TryIntoDialect,
    ast::*,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum AlterColumnOperation {
    SetColumnDefault(Literal),
    DropColumnDefault,
}

impl TryFrom<sqlparser::ast::AlterColumnOperation> for AlterColumnOperation {
    type Error = AstConversionError;

    fn try_from(value: sqlparser::ast::AlterColumnOperation) -> Result<Self, Self::Error> {
        match value {
            sqlparser::ast::AlterColumnOperation::SetDefault {
                value: sqlparser::ast::Expr::Value(value),
            } => Ok(Self::SetColumnDefault(value.try_into()?)),
            sqlparser::ast::AlterColumnOperation::DropDefault => Ok(Self::DropColumnDefault),
            _ => unsupported!("ALTER COLUMN operation {value}"),
        }
    }
}

impl DialectDisplay for AlterColumnOperation {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| match self {
            AlterColumnOperation::SetColumnDefault(val) => {
                write!(f, "SET DEFAULT {}", val.display(dialect))
            }
            AlterColumnOperation::DropColumnDefault => write!(f, "DROP DEFAULT"),
        })
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum DropBehavior {
    Cascade,
    Restrict,
}

impl From<sqlparser::ast::DropBehavior> for DropBehavior {
    fn from(value: sqlparser::ast::DropBehavior) -> Self {
        match value {
            sqlparser::ast::DropBehavior::Cascade => Self::Cascade,
            sqlparser::ast::DropBehavior::Restrict => Self::Restrict,
        }
    }
}

impl fmt::Display for DropBehavior {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DropBehavior::Cascade => write!(f, "CASCADE"),
            DropBehavior::Restrict => write!(f, "RESTRICT"),
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum ReplicaIdentity {
    Default,
    UsingIndex { index_name: SqlIdentifier },
    Full,
    Nothing,
}

impl fmt::Display for ReplicaIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReplicaIdentity::Default => write!(f, "DEFAULT"),
            ReplicaIdentity::UsingIndex { index_name } => write!(f, "USING INDEX {index_name}"),
            ReplicaIdentity::Full => write!(f, "FULL"),
            ReplicaIdentity::Nothing => write!(f, "NOTHING"),
        }
    }
}

/// MySQL column position specifier for ALTER TABLE ADD COLUMN and CHANGE COLUMN.
///
/// MySQL allows specifying where a new column should be placed in the table's column order.
/// This affects the physical storage order and the order columns appear in SELECT *.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum MySQLColumnPosition {
    /// Place the column first in the table
    First,
    /// Place the column after the specified column
    After(SqlIdentifier),
}

impl From<sqlparser::ast::MySQLColumnPosition> for MySQLColumnPosition {
    fn from(value: sqlparser::ast::MySQLColumnPosition) -> Self {
        match value {
            sqlparser::ast::MySQLColumnPosition::First => Self::First,
            sqlparser::ast::MySQLColumnPosition::After(ident) => Self::After(ident.value.into()),
        }
    }
}

impl DialectDisplay for MySQLColumnPosition {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| match self {
            MySQLColumnPosition::First => write!(f, "FIRST"),
            MySQLColumnPosition::After(col) => write!(f, "AFTER {}", dialect.quote_identifier(col)),
        })
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum AlterTableLock {
    Default,
    None,
    Shared,
    Exclusive,
}

impl fmt::Display for AlterTableLock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AlterTableLock::Default => write!(f, "DEFAULT"),
            AlterTableLock::None => write!(f, "NONE"),
            AlterTableLock::Shared => write!(f, "SHARED"),
            AlterTableLock::Exclusive => write!(f, "EXCLUSIVE"),
        }
    }
}

impl From<sqlparser::ast::AlterTableLock> for AlterTableLock {
    fn from(lock: sqlparser::ast::AlterTableLock) -> Self {
        match lock {
            sqlparser::ast::AlterTableLock::Default => AlterTableLock::Default,
            sqlparser::ast::AlterTableLock::None => AlterTableLock::None,
            sqlparser::ast::AlterTableLock::Shared => AlterTableLock::Shared,
            sqlparser::ast::AlterTableLock::Exclusive => AlterTableLock::Exclusive,
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum AlterTableAlgorithm {
    Default,
    Instant,
    Inplace,
    Copy,
}

impl fmt::Display for AlterTableAlgorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AlterTableAlgorithm::Default => write!(f, "DEFAULT"),
            AlterTableAlgorithm::Instant => write!(f, "INSTANT"),
            AlterTableAlgorithm::Inplace => write!(f, "INPLACE"),
            AlterTableAlgorithm::Copy => write!(f, "COPY"),
        }
    }
}

impl From<sqlparser::ast::AlterTableAlgorithm> for AlterTableAlgorithm {
    fn from(algorithm: sqlparser::ast::AlterTableAlgorithm) -> Self {
        match algorithm {
            sqlparser::ast::AlterTableAlgorithm::Default => AlterTableAlgorithm::Default,
            sqlparser::ast::AlterTableAlgorithm::Instant => AlterTableAlgorithm::Instant,
            sqlparser::ast::AlterTableAlgorithm::Inplace => AlterTableAlgorithm::Inplace,
            sqlparser::ast::AlterTableAlgorithm::Copy => AlterTableAlgorithm::Copy,
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum AlterTableDefinition {
    AddColumn {
        spec: ColumnSpecification,
        /// MySQL column position (FIRST or AFTER column_name)
        position: Option<MySQLColumnPosition>,
    },
    AddKey(TableKey),
    AlterColumn {
        name: SqlIdentifier,
        operation: AlterColumnOperation,
    },
    DropColumn {
        name: SqlIdentifier,
        behavior: Option<DropBehavior>,
    },
    ChangeColumn {
        name: SqlIdentifier,
        spec: ColumnSpecification,
        /// MySQL column position (FIRST or AFTER column_name)
        position: Option<MySQLColumnPosition>,
    },
    RenameColumn {
        name: SqlIdentifier,
        new_name: SqlIdentifier,
    },
    RenameTable {
        new_name: Relation,
    },
    DropConstraint {
        name: SqlIdentifier,
        drop_behavior: Option<DropBehavior>,
    },
    ReplicaIdentity(ReplicaIdentity),
    DropForeignKey {
        name: SqlIdentifier,
    },
    // Though the following aren't really definitions/operations, from a parsing perspective it makes it
    // easier to treat them the same way.
    /// [DEFAULT | INPLACE | COPY | INSTANT]
    Lock {
        equals: bool,
        lock: AlterTableLock,
    },
    /// [DEFAULT | NONE | SHARED | EXCLUSIVE]
    Algorithm {
        equals: bool,
        algorithm: AlterTableAlgorithm,
    },
}

impl TryFromDialect<sqlparser::ast::AlterTableOperation> for AlterTableDefinition {
    fn try_from_dialect(
        value: sqlparser::ast::AlterTableOperation,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        use sqlparser::ast::AlterTableOperation::*;
        match value {
            AddColumn {
                column_keyword: _,
                if_not_exists: _,
                column_def,
                column_position,
            } => Ok(Self::AddColumn {
                spec: column_def.try_into_dialect(dialect)?,
                position: column_position.map(Into::into),
            }),
            AddConstraint {
                constraint,
                not_valid: _,
            } => Ok(Self::AddKey(constraint.try_into_dialect(dialect)?)),
            DropConstraint {
                if_exists: _,
                name,
                drop_behavior,
            } => Ok(Self::DropConstraint {
                name: name.into_dialect(dialect),
                drop_behavior: drop_behavior.map(Into::into),
            }),
            DropColumn {
                column_names,
                if_exists: _,
                drop_behavior,
                has_column_keyword: _,
            } => Ok(Self::DropColumn {
                name: column_names
                    .into_iter()
                    .exactly_one()
                    .map_err(|_| failed_err!("Exactly one column name expected in DROP COLUMN"))?
                    .into_dialect(dialect),
                behavior: drop_behavior.map(Into::into),
            }),
            RenameColumn {
                old_column_name,
                new_column_name,
            } => Ok(Self::RenameColumn {
                name: old_column_name.into_dialect(dialect),
                new_name: new_column_name.into_dialect(dialect),
            }),
            sqlparser::ast::AlterTableOperation::RenameTable {
                table_name:
                    RenameTableNameKind::As(object_name) | RenameTableNameKind::To(object_name),
            } => Ok(Self::RenameTable {
                new_name: object_name.try_into_dialect(dialect)?,
            }),
            ChangeColumn {
                old_name,
                new_name,
                data_type,
                options,
                column_position,
            } => Ok(Self::ChangeColumn {
                name: old_name.into_dialect(dialect),
                spec: sqlparser::ast::ColumnDef {
                    name: new_name,
                    data_type,
                    options: options
                        .into_iter()
                        .map(|option| sqlparser::ast::ColumnOptionDef { name: None, option })
                        .collect(),
                }
                .try_into_dialect(dialect)?,
                position: column_position.map(Into::into),
            }),
            ModifyColumn {
                col_name,
                data_type,
                options,
                column_position,
            } => Ok(Self::ChangeColumn {
                name: col_name.clone().into_dialect(dialect),
                spec: sqlparser::ast::ColumnDef {
                    name: col_name,
                    data_type,
                    options: options
                        .into_iter()
                        .map(|option| sqlparser::ast::ColumnOptionDef { name: None, option })
                        .collect(),
                }
                .try_into_dialect(dialect)?,
                position: column_position.map(Into::into),
            }),
            AlterColumn { column_name, op } => Ok(Self::AlterColumn {
                name: column_name.into_dialect(dialect),
                operation: op.try_into()?,
            }),
            Lock { equals, lock } => Ok(Self::Lock {
                equals,
                lock: lock.into(),
            }),
            Algorithm { equals, algorithm } => Ok(Self::Algorithm {
                equals,
                algorithm: algorithm.into(),
            }),
            DropForeignKey { name, .. } => Ok(Self::DropForeignKey {
                name: name.into_dialect(dialect),
            }),
            ReplicaIdentity { identity, .. } => Ok(Self::ReplicaIdentity(match identity {
                sqlparser::ast::ReplicaIdentity::Default => super::ReplicaIdentity::Default,
                sqlparser::ast::ReplicaIdentity::Full => super::ReplicaIdentity::Full,
                sqlparser::ast::ReplicaIdentity::Nothing => super::ReplicaIdentity::Nothing,
                sqlparser::ast::ReplicaIdentity::Index(index_name) => {
                    super::ReplicaIdentity::UsingIndex {
                        index_name: index_name.into_dialect(dialect),
                    }
                }
            })),
            _ => unsupported!("ALTER TABLE definition {value}"),
        }
    }
}

impl DialectDisplay for AlterTableDefinition {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| match self {
            Self::AddColumn { spec, position } => {
                write!(f, "ADD COLUMN {}", spec.display(dialect))?;
                if let Some(pos) = position {
                    write!(f, " {}", pos.display(dialect))?;
                }
                Ok(())
            }
            Self::AddKey(index) => {
                write!(f, "ADD {}", index.display(dialect))
            }
            Self::AlterColumn { name, operation } => {
                write!(
                    f,
                    "ALTER COLUMN {} {}",
                    dialect.quote_identifier(name),
                    operation.display(dialect)
                )
            }
            Self::DropColumn { name, behavior } => {
                write!(f, "DROP COLUMN {}", dialect.quote_identifier(name))?;
                if let Some(behavior) = behavior {
                    write!(f, " {behavior}")?;
                }
                Ok(())
            }
            Self::ChangeColumn {
                name,
                spec,
                position,
            } => {
                write!(
                    f,
                    "CHANGE COLUMN {} {}",
                    dialect.quote_identifier(name),
                    spec.display(dialect)
                )?;
                if let Some(pos) = position {
                    write!(f, " {}", pos.display(dialect))?;
                }
                Ok(())
            }
            Self::RenameColumn { name, new_name } => {
                write!(
                    f,
                    "RENAME COLUMN {} TO {}",
                    dialect.quote_identifier(name),
                    dialect.quote_identifier(new_name)
                )
            }
            Self::RenameTable { new_name } => {
                write!(f, "RENAME TO {}", new_name.display(dialect))
            }
            Self::DropConstraint {
                name,
                drop_behavior,
            } => match drop_behavior {
                None => write!(f, "DROP CONSTRAINT {name}"),
                Some(d) => write!(f, "DROP CONSTRAINT {name} {d}"),
            },
            Self::ReplicaIdentity(replica_identity) => {
                write!(f, "REPLICA IDENTITY {replica_identity}")
            }
            Self::DropForeignKey { name } => write!(f, "DROP FOREIGN KEY {name}"),
            Self::Lock { equals, lock } => {
                write!(f, "LOCK")?;
                if *equals {
                    write!(f, " =")?;
                }
                write!(f, " {lock}")
            }
            Self::Algorithm { equals, algorithm } => {
                write!(f, "ALGORITHM")?;
                if *equals {
                    write!(f, " =")?;
                }
                write!(f, " {algorithm}")
            }
        })
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct AlterTableStatement {
    pub table: Relation,
    pub only: bool,
    /// The result of parsing the alter table definitions.
    ///
    /// If the parsing succeeded, then this will be an `Ok` result with the list of
    /// [`AlterTableDefinition`]s.  If it failed to parse, this will be an `Err` with the remainder
    /// [`String`] that could not be parsed.
    #[strategy(any_with::<Vec<AlterTableDefinition>>(size_range(1..16).lift()).prop_map(Ok))]
    pub definitions: Result<Vec<AlterTableDefinition>, String>,
}

impl TryFromDialect<sqlparser::ast::Statement> for AlterTableStatement {
    fn try_from_dialect(
        value: sqlparser::ast::Statement,
        dialect: Dialect,
    ) -> Result<Self, AstConversionError> {
        if let sqlparser::ast::Statement::AlterTable(sqlparser::ast::AlterTable {
            name,
            if_exists: _,
            only,
            operations,
            location: _,
            on_cluster: _,
            table_type: _,
            end_token: _,
        }) = value
        {
            Ok(Self {
                table: name.try_into_dialect(dialect)?,
                only,
                definitions: Ok(operations.try_into_dialect(dialect)?),
            })
        } else {
            failed!("Expected ALTER TABLE statement")
        }
    }
}

impl DialectDisplay for AlterTableStatement {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| {
            write!(f, "ALTER TABLE {} ", self.table.display(dialect))?;

            match &self.definitions {
                Ok(definitions) => {
                    write!(
                        f,
                        "{}",
                        definitions
                            .iter()
                            .map(|def| def.display(dialect))
                            .join(", ")
                    )?;
                }
                Err(unparsed) => {
                    write!(f, "{unparsed}")?;
                }
            }
            Ok(())
        })
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct ResnapshotTableStatement {
    pub table: Relation,
}

/// `ALTER READYSET SHUTDOWN [RESET]`; with `reset`, the next start empties the storage directory.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct ShutdownStatement {
    pub reset: bool,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct AddTablesStatement {
    pub tables: Vec<Relation>,
}

/// `ALTER READYSET ADD DATABASES <database>[, <database>...]`. Start replicating the databases.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct AddDatabasesStatement {
    #[strategy(any_with::<Vec<SqlIdentifier>>(size_range(1..8).lift()))]
    pub databases: Vec<SqlIdentifier>,
}

/// `ALTER READYSET DROP DATABASES <database>[, <database>...]`. Stop replicating the databases.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct DropDatabasesStatement {
    #[strategy(any_with::<Vec<SqlIdentifier>>(size_range(1..8).lift()))]
    pub databases: Vec<SqlIdentifier>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct SetEviction {
    /// The memory limit in bytes
    pub limit: Option<u64>,
    /// The eviction check period in milliseconds
    pub period: Option<u64>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct ChangeUpstreamStatement {
    /// The new upstream URL.
    pub url: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct SetReplicationPositionStatement {
    /// The replication position string (e.g. "mysql-bin.000003:154" or "0/16B3748").
    pub position: String,
    /// The replication channel the statement applies to.
    pub channel: Option<String>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct ChangeCdcStatement {
    /// The new CDC URL.
    pub url: String,
}

/// Which shallow-cache auto-creation allowlist an `ALTER`/`SHOW READYSET`
/// statement targets. Each kind is a dedicated, independently persisted set:
/// [`Function`](Self::Function) names bypass the builtin function deny-lists,
/// [`Variable`](Self::Variable) names bypass the session/user-variable guard,
/// and [`Schema`](Self::Schema) names bypass the system-schema guard.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum ShallowCacheAllowlistKind {
    Function,
    Variable,
    Schema,
}

impl ShallowCacheAllowlistKind {
    /// The singular keyword used in `ALTER READYSET ... SHALLOW CACHE ALLOWED <KW>`.
    pub fn singular_keyword(self) -> &'static str {
        match self {
            Self::Function => "FUNCTION",
            Self::Variable => "VARIABLE",
            Self::Schema => "SCHEMA",
        }
    }

    /// The plural keyword used in `SHOW SHALLOW CACHE ALLOWED <KW>`.
    pub fn plural_keyword(self) -> &'static str {
        match self {
            Self::Function => "FUNCTIONS",
            Self::Variable => "VARIABLES",
            Self::Schema => "SCHEMAS",
        }
    }
}

/// `ALTER READYSET {ADD | DROP} SHALLOW CACHE ALLOWED {FUNCTION | VARIABLE | SCHEMA} <name>[, <name>...]`.
///
/// Adds or removes names from one of the shallow-cache auto-creation allowlists
/// (selected by [`kind`](Self::kind)): a name on an allowlist is treated as
/// eligible for auto-caching even when it would otherwise be denied (a builtin
/// on a deny-list, a session/user variable, or a system schema).
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct ShallowCacheAllowlistChange {
    /// Which allowlist this change targets.
    pub kind: ShallowCacheAllowlistKind,
    /// `true` for `ADD`, `false` for `DROP`.
    pub add: bool,
    /// The names being allowed (`ADD`) or removed from the allowlist (`DROP`).
    #[strategy(any_with::<Vec<SqlIdentifier>>(size_range(1..8).lift()))]
    pub names: Vec<SqlIdentifier>,
}

/// `ALTER READYSET ADD USER <user> PASSWORD '<password>'`. Adds an entry to the adapter's
/// allowed-users set.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct AddUserStatement {
    pub user: SqlIdentifier,
    pub password: RedactedString,
}

/// A mutation requested by an `ALTER READYSET MODIFY USER` statement.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum ModifyUserAction {
    /// `PASSWORD '<password>' [RETAIN CURRENT PASSWORD]`. Set a new password, optionally
    /// retaining the current one as a secondary that remains valid for authentication.
    SetPassword {
        password: RedactedString,
        retain_current: bool,
    },
    /// `DISCARD OLD PASSWORD`. Retire the retained secondary password.
    DiscardOldPassword,
}

/// `ALTER READYSET MODIFY USER <user> ...`. Change the password for an existing allowed user.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct ModifyUserStatement {
    pub user: SqlIdentifier,
    pub action: ModifyUserAction,
}

/// `ALTER READYSET DROP USER <user>`. Removes an entry from the adapter's allowed-users set.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct DropUserStatement {
    pub user: SqlIdentifier,
}

/// Display a ` FOR CHANNEL '<name>'` clause, or nothing when `channel` is `None`.
fn for_channel(channel: &Option<String>) -> impl fmt::Display + '_ {
    fmt_with(move |f| match channel {
        Some(channel) => write!(f, " FOR CHANNEL '{}'", channel.replace('\'', "''")),
        None => Ok(()),
    })
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Arbitrary)]
pub enum AlterReadysetStatement {
    ResnapshotTable(ResnapshotTableStatement),
    AddTables(AddTablesStatement),
    AddDatabases(AddDatabasesStatement),
    DropDatabases(DropDatabasesStatement),
    EnterMaintenanceMode,
    ExitMaintenanceMode,
    Shutdown(ShutdownStatement),
    SetLogLevel(String),
    SetEviction(SetEviction),
    ChangeUpstream(ChangeUpstreamStatement),
    StopReplication {
        /// The replication channel the statement applies to.
        channel: Option<String>,
    },
    StartReplication {
        /// The replication channel the statement applies to.
        channel: Option<String>,
    },
    SetReplicationPosition(SetReplicationPositionStatement),
    ChangeCdc(ChangeCdcStatement),
    ShallowCacheAllowlistChange(ShallowCacheAllowlistChange),
    AddUser(AddUserStatement),
    ModifyUser(ModifyUserStatement),
    DropUser(DropUserStatement),
    FlushPrivileges,
}

impl DialectDisplay for AlterReadysetStatement {
    fn display(&self, dialect: Dialect) -> impl fmt::Display + '_ {
        fmt_with(move |f| match self {
            Self::ResnapshotTable(stmt) => {
                write!(f, "RESNAPSHOT TABLE {}", stmt.table.display(dialect))
            }
            Self::AddTables(stmt) => {
                write!(
                    f,
                    "ADD TABLES {}",
                    stmt.tables.iter().map(|t| t.display(dialect)).join(", ")
                )
            }
            Self::AddDatabases(stmt) => {
                let databases = stmt.databases.iter();
                let mut databases = databases.map(|database| dialect.quote_identifier(database));
                write!(f, "ADD DATABASES {}", databases.join(", "))
            }
            Self::DropDatabases(stmt) => {
                let databases = stmt.databases.iter();
                let mut databases = databases.map(|database| dialect.quote_identifier(database));
                write!(f, "DROP DATABASES {}", databases.join(", "))
            }
            Self::EnterMaintenanceMode => {
                write!(f, "ENTER MAINTENANCE MODE")
            }
            Self::ExitMaintenanceMode => {
                write!(f, "EXIT MAINTENANCE MODE")
            }
            Self::Shutdown(stmt) => {
                write!(f, "SHUTDOWN")?;
                if stmt.reset {
                    write!(f, " RESET")?;
                }
                Ok(())
            }
            Self::SetLogLevel(level) => {
                write!(f, "SET LOG LEVEL '{}'", level)
            }
            Self::SetEviction(stmt) => {
                write!(f, "SET EVICTION")?;
                if let Some(limit) = stmt.limit {
                    write!(f, " MEMORY LIMIT {}", limit)?;
                }
                if let Some(period) = stmt.period {
                    write!(f, " PERIOD {}", period)?;
                }
                Ok(())
            }
            Self::ChangeUpstream(stmt) => {
                write!(f, "CHANGE UPSTREAM TO '{}'", stmt.url)
            }
            Self::StopReplication { channel } => {
                write!(f, "STOP REPLICATION{}", for_channel(channel))
            }
            Self::StartReplication { channel } => {
                write!(f, "START REPLICATION{}", for_channel(channel))
            }
            Self::SetReplicationPosition(stmt) => {
                write!(
                    f,
                    "SET REPLICATION POSITION '{}'{}",
                    stmt.position,
                    for_channel(&stmt.channel)
                )
            }
            Self::ChangeCdc(stmt) => {
                write!(f, "CHANGE CDC TO '{}'", stmt.url)
            }
            Self::ShallowCacheAllowlistChange(stmt) => {
                write!(
                    f,
                    "{} SHALLOW CACHE ALLOWED {} {}",
                    if stmt.add { "ADD" } else { "DROP" },
                    stmt.kind.singular_keyword(),
                    stmt.names
                        .iter()
                        .map(|name| dialect.quote_identifier(name))
                        .join(", ")
                )
            }
            Self::AddUser(stmt) => {
                let user = stmt.user.as_str().replace('\'', "''");
                let password = stmt.password.replace('\'', "''");
                write!(f, "ADD USER '{}' PASSWORD '{}'", user, Sensitive(&password))
            }
            Self::ModifyUser(stmt) => {
                let user = stmt.user.as_str().replace('\'', "''");
                write!(f, "MODIFY USER '{}'", user)?;
                match &stmt.action {
                    ModifyUserAction::SetPassword {
                        password,
                        retain_current,
                    } => {
                        let password = password.replace('\'', "''");
                        write!(f, " PASSWORD '{}'", Sensitive(&password))?;
                        if *retain_current {
                            write!(f, " RETAIN CURRENT PASSWORD")?;
                        }
                        Ok(())
                    }
                    ModifyUserAction::DiscardOldPassword => write!(f, " DISCARD OLD PASSWORD"),
                }
            }
            Self::DropUser(stmt) => {
                let user = stmt.user.as_str().replace('\'', "''");
                write!(f, "DROP USER '{}'", user)
            }
            Self::FlushPrivileges => {
                write!(f, "FLUSH PRIVILEGES")
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without the `redact_sensitive` feature (the default, incl. tests) the password renders
    /// faithfully with single quotes escaped, so the statement round-trips through the parser.
    #[test]
    fn user_statements_display() {
        let add = AlterReadysetStatement::AddUser(AddUserStatement {
            user: "alice".into(),
            password: RedactedString("se'cret".to_string()),
        });
        assert_eq!(
            add.display(Dialect::MySQL).to_string(),
            "ADD USER 'alice' PASSWORD 'se''cret'"
        );

        let modify = AlterReadysetStatement::ModifyUser(ModifyUserStatement {
            user: "alice".into(),
            action: ModifyUserAction::SetPassword {
                password: RedactedString("newsecret".to_string()),
                retain_current: false,
            },
        });
        assert_eq!(
            modify.display(Dialect::MySQL).to_string(),
            "MODIFY USER 'alice' PASSWORD 'newsecret'"
        );

        let retain = AlterReadysetStatement::ModifyUser(ModifyUserStatement {
            user: "alice".into(),
            action: ModifyUserAction::SetPassword {
                password: RedactedString("newsecret".to_string()),
                retain_current: true,
            },
        });
        assert_eq!(
            retain.display(Dialect::MySQL).to_string(),
            "MODIFY USER 'alice' PASSWORD 'newsecret' RETAIN CURRENT PASSWORD"
        );

        let discard = AlterReadysetStatement::ModifyUser(ModifyUserStatement {
            user: "alice".into(),
            action: ModifyUserAction::DiscardOldPassword,
        });
        assert_eq!(
            discard.display(Dialect::MySQL).to_string(),
            "MODIFY USER 'alice' DISCARD OLD PASSWORD"
        );

        let drop = AlterReadysetStatement::DropUser(DropUserStatement {
            user: "alice".into(),
        });
        assert_eq!(
            drop.display(Dialect::MySQL).to_string(),
            "DROP USER 'alice'"
        );
    }
}
