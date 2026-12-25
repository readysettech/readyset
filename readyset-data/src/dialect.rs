use std::fmt;

use serde::{Deserialize, Serialize};

use crate::DfType;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SqlEngine {
    PostgreSQL,
    MySQL,
}

impl fmt::Display for SqlEngine {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        // Explicit strings in case `SQL` suffix is changed to `Sql`.
        f.write_str(match self {
            Self::MySQL => "MySQL",
            Self::PostgreSQL => "PostgreSQL",
        })
    }
}

/// Information for how the semantics of a query should be evaluated, in places where those
/// semantics differ between database implementations, or are configurable at runtime in any way.
///
/// As a rule, [`readyset_sql::Dialect`] is for configuring *parsing*, whereas this type is for
/// configuring *semantics of evaluation*. Besides the engine, this type has the upstream's version,
/// since some expressions give different results on different versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Dialect {
    engine: SqlEngine,
    /// The upstream's version as (major, minor, patch), if known.
    // Cache DDL persisted before this field existed has no version.
    #[serde(default)]
    version: Option<(u16, u16, u16)>,
}

impl Dialect {
    /// The [`Dialect`] corresponding to the expression evaluation semantics of a
    /// default-configured PostgreSQL database.
    pub const DEFAULT_POSTGRESQL: Dialect = Dialect {
        engine: SqlEngine::PostgreSQL,
        version: None,
    };

    /// The [`Dialect`] corresponding to the expression evaluation semantics of a
    /// default-configured MySQL database.
    pub const DEFAULT_MYSQL: Dialect = Dialect {
        engine: SqlEngine::MySQL,
        version: None,
    };

    /// The MySQL version a dialect without one is taken to have.
    pub const DEFAULT_MYSQL_VERSION: (u16, u16, u16) = (8, 4, 0);

    /// The PostgreSQL version a dialect without one is taken to have.
    pub const DEFAULT_POSTGRESQL_VERSION: (u16, u16, u16) = (15, 0, 0);

    /// Return an enum corresponding to the underlying SQL engine for this dialect.
    ///
    /// This function should ideally be used quite sparingly, instead opting to encode
    /// engine-specific behavior via methods on this type.
    pub fn engine(&self) -> SqlEngine {
        self.engine
    }

    /// Returns this dialect with the version parsed from `version`, a string such as
    /// `8.0.36-readyset` or `15.4 (Debian 15.4-1.pgdg120+1)`. Returns the dialect unchanged if the
    /// string doesn't start with a number.
    pub fn with_version(self, version: &str) -> Self {
        let mut numbers = version
            .split(|c: char| !c.is_ascii_digit())
            .map(|n| n.parse().ok());
        let Some(Some(major)) = numbers.next() else {
            return self;
        };
        let mut next = || numbers.next().flatten().unwrap_or(0);
        Self {
            version: Some((major, next(), next())),
            ..self
        }
    }

    /// Returns the upstream's version as (major, minor, patch), or the engine's default version if
    /// the upstream's is unknown.
    pub fn version(self) -> (u16, u16, u16) {
        self.version.unwrap_or(match self.engine {
            SqlEngine::MySQL => Self::DEFAULT_MYSQL_VERSION,
            SqlEngine::PostgreSQL => Self::DEFAULT_POSTGRESQL_VERSION,
        })
    }

    /// Returns true if a DECIMAL quotient is rounded to the scale of its type before it's used, as
    /// on MySQL 9.3 and later.
    pub fn rounds_decimal_quotient(self) -> bool {
        self.engine == SqlEngine::MySQL && self.version() >= (9, 3, 0)
    }

    /// Returns true if ADDTIME on a TIME returns NULL when the result is past the TIME range, as on
    /// MySQL 9.5 and later. Earlier versions return the end of the range.
    pub fn addtime_past_range_is_null(self) -> bool {
        self.engine == SqlEngine::MySQL && self.version() >= (9, 5, 0)
    }

    /// Returns true if TIMEDIFF of a date and a datetime reads the date as midnight of that day, as
    /// on MySQL 9.7 and later. Earlier versions return NULL.
    pub fn timediff_reads_date_as_midnight(self) -> bool {
        self.engine == SqlEngine::MySQL && self.version() >= (9, 7, 0)
    }

    /// Returns true if the TIMESTAMP range ends on 3001-01-18, as on MySQL 8.0.28 and later.
    /// Earlier versions end it on 2038-01-19.
    pub fn timestamp_reaches_3001(self) -> bool {
        self.engine == SqlEngine::MySQL && self.version() >= (8, 0, 28)
    }

    /// Returns true if UTC offsets range from -13:59 to +14:00, as on MySQL 8.0.19 and later.
    /// Earlier versions accept offsets from -12:59 to +13:00.
    pub fn utc_offsets_reach_14_hours(self) -> bool {
        self.engine == SqlEngine::MySQL && self.version() >= (8, 0, 19)
    }

    /// Returns true if EXTRACT returns a double precision and reads a date as midnight for a time
    /// field such as hour, as on PostgreSQL before 14. Later versions return a numeric and reject a
    /// time field of a date.
    pub fn extract_gives_double(self) -> bool {
        self.engine == SqlEngine::PostgreSQL && self.version() < (14, 0, 0)
    }

    /// Returns the default subsecond digit count for time types.
    ///
    /// This value is also known as fractional second precision (FSP), and can be queried via
    /// `datetime_precision` in [`information_schema.columns`](https://dev.mysql.com/doc/refman/8.0/en/information-schema-columns-table.html).
    #[inline]
    pub fn default_subsecond_digits(self) -> u16 {
        match self.engine {
            // https://dev.mysql.com/doc/refman/8.0/en/date-and-time-type-syntax.html
            // "If omitted, the default precision is 0. (This differs from the standard SQL default
            // of 6, for compatibility with previous MySQL versions.)"
            SqlEngine::MySQL => 0,

            // https://www.postgresql.org/docs/current/datatype-datetime.html
            // "By default, there is no explicit bound on precision", so the max value is used.
            SqlEngine::PostgreSQL => 6,
        }
    }

    /// Returns whether to treat the `||` operator as a concatenation operator.
    ///
    /// This returns true for Postgres, and also should return true for MySQL if `PIPES_AS_CONCAT`
    /// is set in the SQL mode, but currently that is not yet implemented. (The default for MySQL
    /// is to treat `||` as a boolean OR, so it should be okay that we just return `false` for
    /// MySQL right now.)
    pub fn double_pipe_is_concat(self) -> bool {
        match self.engine {
            SqlEngine::MySQL => false,
            SqlEngine::PostgreSQL => true,
        }
    }

    /// Return the [`DfType`] corresponding to the SQL `FLOAT` type for this dialect
    pub(crate) fn float_type(&self) -> DfType {
        match self.engine {
            SqlEngine::MySQL => DfType::Float,
            SqlEngine::PostgreSQL => DfType::Double,
        }
    }

    /// Return the [`DfType`] corresponding to the SQL `REAL` type for this dialect
    pub(crate) fn real_type(&self) -> DfType {
        // TODO: Handle `real_as_float` mode.
        match self.engine {
            SqlEngine::PostgreSQL => DfType::Float,
            SqlEngine::MySQL => DfType::Double,
        }
    }

    /// Return the [`DfType`] corresponding to the SQL `Serial` type for this dialect
    pub(crate) fn serial_type(&self) -> DfType {
        match self.engine {
            SqlEngine::MySQL => DfType::UnsignedBigInt,
            SqlEngine::PostgreSQL => DfType::Int,
        }
    }

    /// Return whether the specified storage engine type is supported by Readyset. Only applicable
    /// to MySQL. Currently, only InnoDB and MyRocks are supported.
    pub fn storage_engine_is_supported<S: AsRef<str>>(&self, storage_engine: S) -> bool {
        match self.engine {
            SqlEngine::MySQL => {
                storage_engine.as_ref().eq_ignore_ascii_case("InnoDB")
                    || storage_engine.as_ref().eq_ignore_ascii_case("RocksDB")
            }
            SqlEngine::PostgreSQL => true,
        }
    }
}

impl From<Dialect> for readyset_sql::Dialect {
    fn from(d: Dialect) -> Self {
        match d.engine {
            SqlEngine::PostgreSQL => readyset_sql::Dialect::PostgreSQL,
            SqlEngine::MySQL => readyset_sql::Dialect::MySQL,
        }
    }
}

impl From<readyset_sql::Dialect> for Dialect {
    fn from(d: readyset_sql::Dialect) -> Self {
        match d {
            readyset_sql::Dialect::PostgreSQL => Self::DEFAULT_POSTGRESQL,
            readyset_sql::Dialect::MySQL => Self::DEFAULT_MYSQL,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_from_upstream_version_string() {
        let mysql = Dialect::DEFAULT_MYSQL;
        assert_eq!(
            mysql.with_version("8.0.36-readyset\0").version(),
            (8, 0, 36)
        );
        assert_eq!(mysql.with_version("9.7").version(), (9, 7, 0));
        assert_eq!(
            mysql.with_version("").version(),
            Dialect::DEFAULT_MYSQL_VERSION
        );
        let postgres = Dialect::DEFAULT_POSTGRESQL;
        let version = "13.23 (Debian 13.23-1.pgdg13+1) Readyset";
        assert_eq!(postgres.with_version(version).version(), (13, 23, 0));
        assert_eq!(postgres.version(), Dialect::DEFAULT_POSTGRESQL_VERSION);
    }

    #[test]
    fn rounds_decimal_quotient_from_mysql_9_3() {
        let mysql = Dialect::DEFAULT_MYSQL;
        assert!(!mysql.rounds_decimal_quotient());
        assert!(!mysql.with_version("9.2.0").rounds_decimal_quotient());
        assert!(mysql.with_version("9.3.0").rounds_decimal_quotient());
        let postgres = Dialect::DEFAULT_POSTGRESQL.with_version("17.0");
        assert!(!postgres.rounds_decimal_quotient());
    }
}
