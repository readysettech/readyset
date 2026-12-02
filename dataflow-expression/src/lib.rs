mod binary_operator;
pub mod eval;
pub mod grouped;
pub mod like;
mod lower;
mod promotion;
pub mod utils;

use std::fmt::{self, Display, Formatter};

use chrono_tz::Tz;
pub use eval::builtins::DateTruncPrecision;
use itertools::Itertools;
pub use readyset_data::{dialect::SqlEngine, Dialect};
use readyset_data::{Collation, DfType, DfValue};
use readyset_sql::ast::{TimeInterval, TimestampField};
use serde::{Deserialize, Serialize};
use strum::{EnumDiscriminants, EnumIter};
use vec1::Vec1;

pub use crate::binary_operator::*;
pub use crate::lower::{literal_type, values_column_type, LowerContext};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, EnumDiscriminants)]
#[strum_discriminants(derive(Serialize, Deserialize, EnumIter))]
pub enum BuiltinFunction {
    /// [`convert_tz`](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_convert-tz)
    ConvertTZ {
        args: [Expr; 3],
        /// True if the TIMESTAMP range reaches 3001, as on MySQL 8.0.28 and later.
        timestamp_reaches_3001: bool,
        /// True if UTC offsets range from -13:59 to +14:00, as on MySQL 8.0.19 and later.
        utc_offsets_reach_14_hours: bool,
    },
    /// [`dayofweek`](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_dayofweek)
    DayOfWeek(Expr),
    /// [`ifnull`](https://dev.mysql.com/doc/refman/8.0/en/flow-control-functions.html#function_ifnull)
    IfNull(Expr, Expr),
    /// [`month`](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_month)
    Month(Expr),
    /// [`timediff`](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_timediff)
    ///
    /// The bool is true if a date beside a datetime reads as midnight of that day, as on MySQL 9.7
    /// and later.
    Timediff(Expr, Expr, bool),
    /// [`addtime`](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_addtime)
    ///
    /// The bool is true if the first argument is a TIME and a result past the TIME range is NULL,
    /// as on MySQL 9.5 and later.
    Addtime(Expr, Expr, bool),
    /// [`date_format`](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_date-format)
    DateFormat(Expr, Expr),
    /// [`round`](https://dev.mysql.com/doc/refman/8.0/en/mathematical-functions.html#function_round)
    Round(Expr, Expr),
    /// [`json_depth`](https://dev.mysql.com/doc/refman/8.0/en/json-attribute-functions.html#function_json-depth)
    JsonDepth(Expr),
    /// [`json_valid`](https://dev.mysql.com/doc/refman/8.0/en/json-attribute-functions.html#function_json-valid)
    JsonValid(Expr),
    /// [`json_quote`](https://dev.mysql.com/doc/refman/8.0/en/json-creation-functions.html#function_json-quote)
    JsonQuote(Expr),
    /// [`json_overlaps`](https://dev.mysql.com/doc/refman/8.0/en/json-search-functions.html#function_json-overlaps)
    JsonOverlaps(Expr, Expr),
    /// [`json[b]_typeof`](https://www.postgresql.org/docs/current/functions-json.html)
    JsonTypeof(Expr),
    /// [`json[b]_object`](https://www.postgresql.org/docs/current/functions-json.html)
    JsonObject {
        arg1: Expr,
        arg2: Option<Expr>,

        /// `json_object` allows for duplicate keys whereas `jsonb_object` does not.
        allow_duplicate_keys: bool,
    },
    /// [`json[b]_build_object`](https://www.postgresql.org/docs/current/functions-json.html)
    /// [`json_object`](https://dev.mysql.com/doc/refman/8.4/en/json-creation-functions.html#function_json-object)
    JsonBuildObject {
        args: Vec<Expr>,

        /// `json_build_object` allows for duplicate keys whereas `jsonb_build_object` does not.
        allow_duplicate_keys: bool,
        dialect: Dialect,
    },
    /// [`json[b]_array_length`](https://www.postgresql.org/docs/current/functions-json.html)
    JsonArrayLength(Expr),
    /// [`json[b]_build_array`](https://www.postgresql.org/docs/current/functions-json.html)
    JsonBuildArray {
        args: Vec<Expr>,
        dialect: Dialect,
    },
    /// [`json[b]_strip_nulls`](https://www.postgresql.org/docs/current/functions-json.html)
    JsonStripNulls(Expr),
    /// [`json[b]_extract_path[_text]`](https://www.postgresql.org/docs/current/functions-json.html)
    ///
    /// `text` selects the `_text` form, which renders the extracted value as text rather than as
    /// JSON.
    JsonExtractPath {
        json: Expr,
        keys: Vec1<Expr>,
        text: bool,
    },
    /// [`jsonb_insert`](https://www.postgresql.org/docs/current/functions-json.html)
    JsonbInsert(Expr, Expr, Expr, Option<Expr>),
    /// [`jsonb_set[_lax]`](https://www.postgresql.org/docs/current/functions-json.html)
    JsonbSet(Expr, Expr, Expr, Option<Expr>, NullValueTreatmentArg),
    /// [`jsonb_pretty`](https://www.postgresql.org/docs/current/functions-json.html)
    JsonbPretty(Expr),
    /// [`coalesce`](https://www.postgresql.org/docs/current/functions-conditional.html#FUNCTIONS-COALESCE-NVL-IFNULL)
    Coalesce(Expr, Vec<Expr>),
    /// [`concat`](https://dev.mysql.com/doc/refman/8.0/en/string-functions.html#function_concat)
    Concat(Expr, Vec<Expr>),
    /// [`concat_ws`](https://dev.mysql.com/doc/refman/8.0/en/string-functions.html#function_concat_ws)
    ConcatWs(Expr, Expr, Vec<Expr>),

    /// `substring`:
    ///
    /// * [MySQL](https://dev.mysql.com/doc/refman/8.0/en/string-functions.html#function_substring)
    /// * [Postgres](https://www.postgresql.org/docs/9.1/functions-string.html)
    Substring(Expr, Option<Expr>, Option<Expr>),

    /// [`split_part`](https://www.postgresql.org/docs/current/functions-string.html)
    SplitPart(Expr, Expr, Expr),

    /// `greatest`:
    ///
    /// * [MySQL](https://dev.mysql.com/doc/refman/8.0/en/comparison-operators.html#function_greatest)
    /// * [PostgreSQL](https://www.postgresql.org/docs/current/functions-conditional.html#FUNCTIONS-GREATEST-LEAST)
    Greatest {
        args: Vec1<Expr>,
        /// Which type to coerce the arguments to *for comparison*. This might be distinct from the
        /// actual return type of the function call.
        compare_as: DfType,
        dialect: Dialect,
    },

    /// `least`:
    ///
    /// * [MySQL](https://dev.mysql.com/doc/refman/8.0/en/comparison-operators.html#function_least)
    /// * [PostgreSQL](https://www.postgresql.org/docs/current/functions-conditional.html#FUNCTIONS-GREATEST-LEAST)
    Least {
        args: Vec1<Expr>,
        /// Which type to coerce the arguments to *for comparison*. This might be distinct from the
        /// actual return type of the function call.
        compare_as: DfType,
        dialect: Dialect,
    },

    /// [`array_to_string`](https://www.postgresql.org/docs/current/functions-array.html)
    ArrayToString(Expr, Expr, Option<Expr>),

    /// [`date_trunc`](https://www.postgresql.org/docs/current/functions-datetime.html#FUNCTIONS-DATETIME-TRUNC)
    DateTrunc(Expr, Expr),

    /// [`date_trunc`](https://www.postgresql.org/docs/current/functions-datetime.html#FUNCTIONS-DATETIME-TRUNC)
    Extract(TimestampField, Expr),

    /// `length` | `char_length` | `character_length`:
    /// * [MySQL](https://dev.mysql.com/doc/refman/8.4/en/string-functions.html#function_length)
    /// * [Postgres](https://www.postgresql.org/docs/current/functions-string.html#FUNCTIONS-LENGTH)
    ///
    Length {
        expr: Expr,
        in_bytes: bool, // if true, return the length in bytes, otherwise in characters
        dialect: Dialect,
    },

    Ascii {
        expr: Expr,
        dialect: Dialect,
    },

    Lower {
        expr: Expr,
        collation: Collation,
        dialect: Dialect,
    },

    Upper {
        expr: Expr,
        collation: Collation,
        dialect: Dialect,
    },

    Hex(Expr),

    /// Implementation of the `ST_AsText` spatial function.  Returns the OGC Well-Known Text (WKT) representation of the geometry value.
    ///
    /// In MySQL, `ST_AsWKT()` is an alias for this function.
    /// We currently do not support the (seemingly rarely used) second parameter of this function, `options`.
    ///
    /// * [MySQL](https://dev.mysql.com/doc/refman/8.0/en/spatial-convenience-functions.html#function_st-astext)
    /// * [PostGIS](https://postgis.net/docs/manual-3.5/ST_AsText.html)
    SpatialAsText {
        expr: Expr,
        dialect: Dialect,
    },

    /// Implementation of the `ST_AsEWKT` spatial function.  Returns postgis's extended variant of the OGC Well-Known Text (WKT)
    /// representation of the geometry value. The only difference is the SRID prepended to the output.
    ///
    /// This function is not supported in MySQL, nor in the built-ins for the standeard postgres
    /// spatial data types
    /// We currently do not support the (seemingly rarely used) second parameter of this function, `options`.
    ///
    /// * [PostGIS](https://postgis.net/docs/manual-3.5/ST_AsEWKT.html)
    SpatialAsEWKT {
        expr: Expr,
    },

    /// Bucket function that floors datetime values to the specified interval
    /// Used mainly in GROUP BY clauses to provide timeseries-like functionality
    Bucket {
        expr: Expr,
        interval: TimeInterval,
    },
}

impl BuiltinFunction {
    fn name(&self) -> &'static str {
        use BuiltinFunction::*;
        match self {
            ConvertTZ { .. } => "convert_tz",
            DayOfWeek { .. } => "dayofweek",
            IfNull { .. } => "ifnull",
            Month { .. } => "month",
            Timediff { .. } => "timediff",
            Addtime { .. } => "addtime",
            DateFormat { .. } => "date_format",
            Round { .. } => "round",
            JsonDepth { .. } => "json_depth",
            JsonValid { .. } => "json_valid",
            JsonQuote { .. } => "json_quote",
            JsonOverlaps { .. } => "json_overlaps",
            JsonTypeof { .. } => "json_typeof",
            JsonObject { .. } => "json_object",
            JsonArrayLength { .. } => "json_array_length",
            JsonBuildArray { .. } => "json_build_array",
            JsonStripNulls { .. } => "json_strip_nulls",
            JsonExtractPath { text: false, .. } => "json_extract_path",
            JsonExtractPath { text: true, .. } => "json_extract_path_text",
            JsonbInsert { .. } => "jsonb_insert",
            JsonbSet { .. } => "jsonb_set",
            JsonbPretty { .. } => "jsonb_pretty",
            Coalesce { .. } => "coalesce",
            Concat { .. } => "concat",
            ConcatWs { .. } => "concat_ws",
            Substring { .. } => "substring",
            SplitPart { .. } => "split_part",
            Greatest { .. } => "greatest",
            Least { .. } => "least",
            ArrayToString { .. } => "array_to_string",
            DateTrunc { .. } => "date_trunc",
            Extract { .. } => "extract",
            Length { .. } => "length",
            Ascii { .. } => "ascii",
            Lower { .. } => "lower",
            Upper { .. } => "upper",
            Hex { .. } => "hex",
            // TODO: name differs based on dialect
            JsonBuildObject { .. } => "json_build_object",
            SpatialAsText { .. } => "st_astext",
            SpatialAsEWKT { .. } => "st_asewkt",
            Bucket { .. } => "bucket",
        }
    }
}

impl Display for BuiltinFunction {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        use BuiltinFunction::*;

        write!(f, "{}", self.name())?;

        match self {
            ConvertTZ {
                args: [arg1, arg2, arg3],
                ..
            } => {
                write!(f, "({arg1}, {arg2}, {arg3})")
            }
            DayOfWeek(arg) => {
                write!(f, "({arg})")
            }
            IfNull(arg1, arg2) => {
                write!(f, "({arg1}, {arg2})")
            }
            Month(arg) => {
                write!(f, "({arg})")
            }
            Timediff(arg1, arg2, _) => {
                write!(f, "({arg1}, {arg2})")
            }
            Addtime(arg1, arg2, _) => {
                write!(f, "({arg1}, {arg2})")
            }
            DateFormat(arg1, arg2) => {
                write!(f, "({arg1}, {arg2})")
            }
            Round(arg1, precision) => {
                write!(f, "({arg1}, {precision})")
            }
            JsonDepth(arg) | JsonValid(arg) | JsonQuote(arg) | JsonTypeof(arg)
            | JsonArrayLength(arg) | JsonStripNulls(arg) | JsonbPretty(arg) => {
                write!(f, "({arg})")
            }
            JsonOverlaps(arg1, arg2) => {
                write!(f, "({arg1}, {arg2})")
            }
            JsonObject { arg1, arg2, .. } => {
                write!(f, "({arg1}")?;
                if let Some(arg2) = arg2 {
                    write!(f, ", {arg2}")?;
                }
                write!(f, ")")
            }
            JsonExtractPath { json, keys, .. } => {
                write!(f, "({}, {})", json, keys.iter().join(", "))
            }
            JsonbInsert(arg1, arg2, arg3, arg4) => {
                write!(f, "({arg1}, {arg2}, {arg3}")?;
                if let Some(arg4) = arg4 {
                    write!(f, ", {arg4}")?;
                }
                write!(f, ")")
            }
            JsonbSet(arg1, arg2, arg3, arg4, arg5) => {
                write!(f, "({arg1}, {arg2}, {arg3}")?;

                for arg in [arg4.as_ref(), arg5.expr()].into_iter().flatten() {
                    write!(f, ", {arg}")?;
                }

                write!(f, ")")
            }
            Coalesce(arg1, args) => {
                write!(f, "({}, {})", arg1, args.iter().join(", "))
            }
            Concat(arg1, args) => {
                write!(f, "({}, {})", arg1, args.iter().join(", "))
            }
            ConcatWs(arg1, arg2, args) => {
                write!(f, "({arg1}, {arg2}, {})", args.iter().join(", "))
            }
            Substring(string, from, len) => {
                write!(f, "({string}")?;
                if let Some(from) = from {
                    write!(f, " from {from}")?;
                }
                if let Some(len) = len {
                    write!(f, " for {len}")?;
                }
                write!(f, ")")
            }
            SplitPart(string, delimiter, field) => write!(f, "({string}, {delimiter}, {field})"),
            Greatest { args, .. } | Least { args, .. } => {
                write!(f, "({})", args.iter().join(", "))
            }
            ArrayToString(array, delimiter, null_string) => {
                write!(f, "({array}, {delimiter}")?;
                if let Some(null_string) = null_string {
                    write!(f, ", {null_string}")?;
                }
                write!(f, ")")
            }
            DateTrunc(field, source) => {
                write!(f, "({field}, {source})")
            }
            Extract(field, expr) => {
                write!(f, "({field} FROM {expr})")
            }
            Length { expr, .. } => {
                write!(f, "({expr})")
            }
            Ascii { expr, .. } => {
                write!(f, "({expr})")
            }
            Lower {
                expr,
                collation,
                dialect,
            } => {
                write!(f, "({expr}")?;
                if dialect.engine() == SqlEngine::PostgreSQL {
                    write!(f, " COLLATE \"{collation}\"")?;
                }
                write!(f, ")")
            }
            Upper {
                expr,
                collation,
                dialect,
            } => {
                write!(f, "({expr}")?;
                if dialect.engine() == SqlEngine::PostgreSQL {
                    write!(f, " COLLATE \"{collation}\"")?;
                }
                write!(f, ")")
            }
            Hex(expr) => {
                write!(f, "({expr})")
            }
            JsonBuildObject { args, .. } => write!(f, "({})", args.iter().join(", ")),
            JsonBuildArray { args, .. } => write!(f, "({})", args.iter().join(", ")),
            SpatialAsText { .. } => write!(f, "st_astext"),
            SpatialAsEWKT { .. } => write!(f, "st_asewkt"),
            Bucket { expr, interval } => {
                write!(f, "({}, {})", expr, interval)
            }
        }
    }
}

/// Argument for [`BuiltinFunction::JsonbSet`] that differentiates between `jsonb_set` and
/// `jsonb_set_lax` behavior.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NullValueTreatmentArg {
    /// `jsonb_set` behavior.
    ReturnNull,
    /// `jsonb_set_lax` behavior.
    Expr(Option<Expr>),
}

impl NullValueTreatmentArg {
    pub fn expr(&self) -> Option<&Expr> {
        match self {
            Self::ReturnNull => None,
            Self::Expr(expr) => expr.as_ref(),
        }
    }
}

/// A single `WHEN expr THEN expr` branch of a `CASE WHEN` expr
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CaseWhenBranch {
    condition: Expr,
    body: Expr,
}

impl Display for CaseWhenBranch {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "WHEN {} THEN {} ", self.condition, self.body)
    }
}

/// Expressions that can be evaluated during execution of a query
///
/// This type, which is the final lowered version of the original Expression AST, essentially
/// represents a desugared version of [`nom_sql::Expr`], with the following transformations
/// applied during lowering:
///
/// - Literals replaced with their corresponding [`DfValue`]
/// - [Column references](readyset_sql::ast::Column) resolved into column indices in the parent node.
/// - Function calls resolved, and arities checked
/// - Desugaring x IN (y, z, ...) to `x = y OR x = z OR ...` and x NOT IN (y, z, ...) to `x != y AND
///   x = z AND ...`
///
/// During forward processing of dataflow, instances of these expressions are
/// [evaluated](Expr::eval) by both projection nodes and filter nodes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum Expr {
    /// A reference to a column, by index, in the parent node
    Column {
        index: usize,
        ty: DfType,
    },

    /// A literal DfValue value
    Literal {
        val: DfValue,
        ty: DfType,
    },

    /// A binary operation
    Op {
        op: BinaryOperator,
        left: Box<Expr>,
        right: Box<Expr>,
        ty: DfType,
    },

    /// Boolean negation
    Not {
        expr: Box<Expr>,
        ty: DfType,
    },

    /// Test if the LHS satisfies OP for any element in the RHS, which must evaluate to some kind
    /// of array.
    ///
    /// The OP must return a boolean
    OpAny {
        op: BinaryOperator,
        left: Box<Expr>,
        right: Box<Expr>,
        ty: DfType,
    },

    /// Test if the LHS satisfies OP for every element in the RHS, which must evaluate to some kind
    /// of array
    ///
    /// The OP must return a boolean
    OpAll {
        op: BinaryOperator,
        left: Box<Expr>,
        right: Box<Expr>,
        ty: DfType,
    },

    /// CAST(expr AS type)
    Cast {
        /// The `Expr` to cast
        expr: Box<Expr>,
        /// The `DfType` to cast to
        ty: DfType,
        /// If `true`, this expression will evaluate to `NULL` if the cast fails. If `false`, cast
        /// failure will return an error
        null_on_failure: bool,
        /// The dialect whose semantics to apply where the upstreams disagree on how a value
        /// converts, such as parsing text as a float
        dialect: Dialect,
    },

    /// expr `AT TIME ZONE`
    AtTimeZone {
        expr: Box<Expr>,
        at_time_zone: Tz,
        default_time_zone: Tz,
        ty: DfType,
    },

    Call {
        func: Box<BuiltinFunction>,
        ty: DfType,
    },

    CaseWhen {
        branches: Vec<CaseWhenBranch>,
        else_expr: Box<Expr>,
        ty: DfType,
    },

    Array {
        elements: Vec<Expr>,
        shape: Vec<usize>,
        ty: DfType,
    },

    Row {
        elements: Vec<Expr>,
        ty: DfType,
    },
}

impl Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use Expr::*;

        match self {
            Row { elements, .. } => write!(f, "({})", elements.iter().join(", ")),
            Column { index, .. } => write!(f, "{index}"),
            Literal { val, .. } => write!(f, "(lit: {val})"),
            Op {
                op, left, right, ..
            } => write!(f, "({left} {op} {right})"),
            Not { expr, .. } => write!(f, "NOT {expr}"),
            OpAny {
                op, left, right, ..
            } => {
                write!(f, "({left} {op} ANY ({right}))")
            }
            OpAll {
                op, left, right, ..
            } => {
                write!(f, "({left} {op} ALL ({right}))")
            }
            Cast {
                expr,
                ty,
                null_on_failure,
                dialect: _,
            } => {
                if *null_on_failure {
                    write!(f, "try_")?;
                }
                write!(f, "cast({expr} as {ty})",)
            }
            Call { func, .. } => write!(f, "{func}"),
            CaseWhen {
                branches,
                else_expr,
                ..
            } => {
                write!(f, "CASE ")?;
                for branch in branches {
                    write!(f, "{branch} ")?;
                }
                write!(f, "ELSE {else_expr} END")
            }
            Array { elements, .. } => {
                write!(f, "ARRAY[{}]", elements.iter().join(","))
            }
            AtTimeZone {
                expr, at_time_zone, ..
            } => {
                write!(f, "{} AT TIME ZONE '{}'", expr, at_time_zone.name())
            }
        }
    }
}

impl Expr {
    pub fn ty(&self) -> &DfType {
        match self {
            Expr::Column { ty, .. }
            | Expr::Literal { ty, .. }
            | Expr::Op { ty, .. }
            | Expr::Not { ty, .. }
            | Expr::OpAny { ty, .. }
            | Expr::OpAll { ty, .. }
            | Expr::Call { ty, .. }
            | Expr::CaseWhen { ty, .. }
            | Expr::Cast { ty, .. }
            | Expr::Array { ty, .. }
            | Expr::Row { ty, .. }
            | Expr::AtTimeZone { ty, .. } => ty,
        }
    }
}
