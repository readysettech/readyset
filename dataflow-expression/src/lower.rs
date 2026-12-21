use std::{cmp, iter};

use chrono_tz::Tz;
use readyset_data::dialect::SqlEngine;
use readyset_data::upstream_system_props::system_props;
use readyset_data::{
    Array, ArrayD, CharsetFamily, Collation, DfType, DfValue, IxDyn, PgTypeCategory,
};
use readyset_errors::{
    internal, internal_err, invalid_query, invalid_query_err, unsupported, unsupported_err,
    ReadySetError, ReadySetResult,
};
use readyset_sql::ast::{
    ArrayArguments, BinaryOperator as SqlBinaryOperator, CollationName, Column, Expr as AstExpr,
    FunctionExpr, InValue, Literal, Relation, SqlType, UnaryOperator,
};
use readyset_sql::{DialectDisplay, TryIntoDialect as _};
use readyset_util::redacted::Sensitive;
use vec1::Vec1;

use crate::eval::builtins::{convert_tz_zone_wraps, round_digits};
use crate::{
    BinaryOperator, BuiltinFunction, CaseWhenBranch, Dialect, Expr, NullValueTreatmentArg,
};

/// Context supplied to expression lowering to allow resolving references to objects within the
/// schema
pub trait LowerContext: Clone {
    /// Look up a column in the parent node of the node containing this expression, returning its
    /// column index and type
    fn resolve_column(&self, col: Column) -> ReadySetResult<(usize, DfType)>;

    /// Look up a named custom type in the schema.
    fn resolve_type(&self, ty: Relation) -> Option<DfType>;
}

/// Read a column as `dialect` reads it. MySQL reads a CHAR value without its trailing blanks, and
/// types an expression over it as a variable-length string.
fn read_column(index: usize, ty: DfType, dialect: Dialect) -> Expr {
    if let (SqlEngine::MySQL, DfType::Char(len, collation)) = (dialect.engine(), &ty) {
        let unpadded = DfType::VarChar(*len, *collation);
        return Expr::Cast {
            expr: Box::new(Expr::Column { index, ty }),
            ty: unpadded,
            null_on_failure: false,
            dialect,
        };
    }
    Expr::Column { index, ty }
}

/// Whether `expr` is a column read as [`read_column`] reads it.
fn reads_column(expr: &Expr) -> bool {
    match expr {
        Expr::Column { .. } => true,
        Expr::Cast {
            expr: inner,
            dialect,
            ..
        } => matches!(
            &**inner,
            Expr::Column { index, ty } if read_column(*index, ty.clone(), *dialect) == *expr
        ),
        _ => false,
    }
}

/// Resolve a single common collation across a set of expressions.
///
/// Column references have stronger affinity than literals or function results, so a column's
/// collation wins over a literal's. When two args share the same affinity but differ in character
/// set, UTF-8 wins as a superset. Non-text args are ignored; if no arg is text the dialect default
/// is returned.
///
/// Used both for the result collation of string-producing functions (CONCAT, etc.) and to pick a
/// target collation when coercing operands of a comparison or other binary op so they share a
/// single collation at evaluation time.
fn resolve_collation(args: &[&Expr], dialect: Dialect) -> Collation {
    // Lower = stronger affinity. Columns beat everything else.
    const COLUMN: u8 = 0;
    const OTHER: u8 = 1;

    let mut best_collation: Option<Collation> = None;
    let mut best_affinity: u8 = u8::MAX;

    for arg in args {
        let collation = match arg.ty() {
            DfType::Text(c) | DfType::Char(_, c) | DfType::VarChar(_, c) => *c,
            DfType::Blob | DfType::Binary(_) | DfType::VarBinary(_) => Collation::Binary,
            _ => continue,
        };

        let affinity = if reads_column(arg) { COLUMN } else { OTHER };

        if affinity < best_affinity {
            best_affinity = affinity;
            best_collation = Some(collation);
        } else if affinity == best_affinity {
            if let Some(current) = best_collation {
                // Same affinity, different charset → prefer UTF-8 as superset of Latin-1.
                if current.charset_family() != collation.charset_family()
                    && collation.charset_family() == CharsetFamily::Utf8
                {
                    best_collation = Some(collation);
                }
            }
        }
    }

    Collation::unwrap_or_default(best_collation, dialect)
}

/// Overlay a single resolved collation onto the type-coercion targets returned by
/// [`BinaryOperator::argument_type_coercions`] when both sides of a binary op are or become
/// text. Returns updated coercion targets that force a cast on either side whose collation
/// differs from the resolved target.
///
/// This is what keeps the hash short-circuit in `DfValue`'s `PartialEq` for `Text` sound: both
/// operands are guaranteed to share a single collation at evaluation time, so their
/// `collation_hash` values agree on every pair that compares equal under that collation.
fn apply_collation_coercion(
    (left, left_coerce): (&Expr, Option<&DfType>),
    (right, right_coerce): (&Expr, Option<&DfType>),
    dialect: Dialect,
) -> (Option<DfType>, Option<DfType>) {
    let post_left = left_coerce.unwrap_or_else(|| left.ty());
    let post_right = right_coerce.unwrap_or_else(|| right.ty());

    if !post_left.is_any_text() || !post_right.is_any_text() {
        return (left_coerce.cloned(), right_coerce.cloned());
    }

    let target = resolve_collation(&[left, right], dialect);

    let adjust = |orig: Option<&DfType>, post: &DfType| -> Option<DfType> {
        if post.collation() == Some(target) {
            orig.cloned()
        } else {
            Some(post.with_collation(target))
        }
    };

    (
        adjust(left_coerce, post_left),
        adjust(right_coerce, post_right),
    )
}

/// Refuses branches that mix a `tsvector` with anything but a NULL or, for a plain `tsvector`,
/// `''`, the text of an empty one: the other values would be labeled `tsvector` without being
/// parsed as one.
fn check_tsvector_branches<'a>(branches: impl IntoIterator<Item = &'a Expr>) -> ReadySetResult<()> {
    let branches: Vec<&Expr> = branches.into_iter().collect();
    let Some(ty) = branches
        .iter()
        .map(|b| b.ty())
        .find(|ty| ty.contains_tsvector())
    else {
        return Ok(());
    };
    let passes = |b: &Expr| match b {
        Expr::Literal { val, .. } => {
            val.is_none()
                || (*ty == DfType::Tsvector && <&str>::try_from(val).is_ok_and(str::is_empty))
        }
        _ => b.ty() == ty,
    };
    if !branches.into_iter().all(passes) {
        unsupported!("tsvector values mix only with NULL or ''");
    }
    Ok(())
}

/// The type of a comparison or a logical operator's result: a boolean in Postgres, and in MySQL a
/// BIGINT 0 or 1, as MySQL sends it to the client.
fn truth_type(dialect: Dialect) -> DfType {
    match dialect.engine() {
        SqlEngine::MySQL => DfType::BigInt,
        SqlEngine::PostgreSQL => DfType::Bool,
    }
}

/// Unify the given list of types according to PostgreSQL's [type unification rules][pg-docs]
///
/// [pg-docs]: https://www.postgresql.org/docs/current/typeconv-union-case.html
fn unify_postgres_types(types: Vec<&DfType>) -> ReadySetResult<DfType> {
    // The empty-input branch follows PG's rule #3 (all-unknown -> text)
    // vacuously: with no types to inspect, "all" inputs are unknown.  This is
    // the correct contract for type unification.  PG's *array constructor*
    // rule is different ("cannot determine type of empty array") and the bare
    // `ARRAY[]` lowering rejects in the caller before it reaches this helper.
    // Do not move the empty-array reject in here -- it would corrupt CASE /
    // COALESCE / UNION callers that legitimately rely on the text fallback.
    let Some(first_ty) = types.first() else {
        return Ok(DfType::DEFAULT_TEXT);
    };

    // > 1. If all inputs are of the same type, and it is not unknown, resolve as that type.
    if types.iter().skip(1).all(|t| t == first_ty) && first_ty.is_known() {
        return Ok((*first_ty).clone());
    }

    // > 2. If any input is of a domain type, treat it as being of the domain's base type for all
    // > subsequent steps.
    //
    // We don't support domain types, so we can skip this step

    // > 3. If all inputs are of type unknown, resolve as type text (the preferred type of the
    // > string category). Otherwise, unknown inputs are ignored for the purposes of the remaining
    // > rules.
    let Some(first_known_type) = types.iter().find(|t| t.is_known()) else {
        return Ok(DfType::DEFAULT_TEXT);
    };

    // > 4. If the non-unknown inputs are not all of the same type category, fail.
    if let Some(mismatched) = types
        .iter()
        .skip(1)
        .filter(|t| t.is_known())
        .find(|t| t.pg_category() != first_known_type.pg_category())
    {
        return Err(invalid_query_err!(
            "Cannot coerce type {} to type {}",
            first_known_type,
            mismatched
        ));
    }

    // > 5. Select the first non-unknown input type as the candidate type, then consider each other
    // > non-unknown input type, left to right. [13] If the candidate type can be implicitly
    // > converted to the other type, but not vice-versa, select the other type as the new candidate
    // > type. Then continue considering the remaining inputs. If, at any stage of this process, a
    // > preferred type is selected, stop considering additional inputs.
    //
    // TODO(ENG-1909): This bit is not completely correct, because we haven't yet implemented the
    // notion of "preferred" types, or whether or not types can be implicitly converted. For now, we
    // just take the first non-unknown type, except among numbers: each converts implicitly to the
    // ones after it in smallint, integer, bigint, numeric, real, double precision.
    if first_known_type.pg_category() == PgTypeCategory::Numeric {
        let rank = |ty: &DfType| match ty {
            DfType::SmallInt => 1,
            DfType::Int => 2,
            DfType::BigInt => 3,
            DfType::Numeric { .. } => 4,
            DfType::Float => 5,
            DfType::Double => 6,
            _ => 0,
        };
        let mut widest = *first_known_type;
        for ty in types.iter().filter(|ty| ty.is_known()) {
            if rank(ty) > rank(widest) {
                widest = ty;
            }
        }
        return Ok(widest.clone());
    }
    Ok((*first_known_type).clone())
}

/// The type of `lit`, whose value is `val`.
pub fn literal_type(lit: &Literal, val: &DfValue, dialect: Dialect) -> DfType {
    // TODO: Infer type from SQL
    match (val, dialect.engine()) {
        (_, SqlEngine::PostgreSQL) if lit.is_string() => DfType::Unknown,
        (_, SqlEngine::MySQL) if matches!(lit, Literal::Boolean(_)) => DfType::BigInt,
        // PostgreSQL treats unqualified integer literals as `integer` (INT4)
        // when the value fits in 32 bits, otherwise `bigint`. Without this,
        // all literals get BigInt (since DfValue::Int is i64), which causes
        // type promotion mismatches -- e.g. array_agg(int4_col + 5) produces
        // BigInt elements inside an Int4 array, breaking wire protocol
        // deserialization (REA-6243).
        (DfValue::Int(i), SqlEngine::PostgreSQL)
            if *i >= i64::from(i32::MIN) && *i <= i64::from(i32::MAX) =>
        {
            DfType::Int
        }
        (DfValue::Numeric(_), SqlEngine::MySQL) => match lit {
            Literal::Number(digits) => mysql_decimal_literal_type(digits),
            _ => val.infer_dataflow_type(),
        },
        _ => val.infer_dataflow_type(),
    }
}

/// The type of a VALUES column holding `values`, whose own types are `types`. Postgres unifies the
/// types as it does for UNION. MySQL takes a VARBINARY with a binary string, and a VARCHAR with a
/// string, as long as the longest value, or a BLOB or TEXT past 512; and for numbers, the type it
/// gives a CASE over them.
pub fn values_column_type(
    values: &[&DfValue],
    types: &[DfType],
    dialect: Dialect,
) -> ReadySetResult<DfType> {
    if dialect.engine() == SqlEngine::PostgreSQL {
        return unify_postgres_types(types.iter().collect());
    }
    let column: Vec<(&DfValue, &DfType)> = values
        .iter()
        .copied()
        .zip(types)
        .filter(|(_, ty)| ty.is_known())
        .collect();
    let any_value = |f: fn(&DfValue) -> bool| column.iter().any(|(val, _)| f(val));
    let any_type = |f: fn(&DfType) -> bool| column.iter().any(|(_, ty)| f(ty));
    let past_bigint =
        |val: &DfValue| matches!(val, DfValue::UnsignedInt(u) if *u > i64::MAX as u64);
    let digits = |val: &DfValue| val.to_string().trim_start_matches('-').len();

    // MySQL reads a bit literal as a binary string, and Readyset reads it as bits, which it can't
    // send to a MySQL client.
    if any_value(|val| matches!(val, DfValue::BitVector(_))) {
        unsupported!("bit literal in a VALUES list");
    }
    let binary = any_value(|val| matches!(val, DfValue::ByteArray(_)));
    let collation = column.iter().find_map(|(_, ty)| ty.collation());
    if binary || collation.is_some() {
        // Beside a string MySQL writes a float in its own form, and beside a binary string as it
        // was written.
        if any_type(DfType::is_any_float) {
            unsupported!("float beside a string in a VALUES list");
        }
        let len = column
            .iter()
            .map(|(val, ty)| match val {
                DfValue::ByteArray(bytes) => bytes.len(),
                // A binary column counts 4 bytes for each character of a string.
                _ if ty.is_any_text() => {
                    let chars = <&str>::try_from(*val).map_or(0, |s| s.chars().count());
                    chars * if binary { 4 } else { 1 }
                }
                // A number counts a place for its sign.
                _ if past_bigint(val) => 20,
                _ => digits(val) + 1,
            })
            .max()
            .unwrap_or(0);
        // A binary column has no collation.
        return Ok(match (collation.filter(|_| !binary), u16::try_from(len)) {
            (None, Ok(len)) if len <= 512 => DfType::VarBinary(len),
            (None, _) => DfType::Blob,
            (Some(collation), Ok(len)) if len <= 512 => DfType::VarChar(len, collation),
            (Some(collation), _) => DfType::Text(collation),
        });
    }
    let literals: Vec<Expr> = column
        .iter()
        .map(|(val, ty)| Expr::Literal {
            val: (*val).clone(),
            ty: (*ty).clone(),
        })
        .collect();
    Ok(mysql_arg_choice_type(&literals).unwrap_or(DfType::Unknown))
}

/// Returns the type MySQL gives a result that can come from any of `types`, as in COALESCE, IFNULL,
/// CASE, GREATEST, LEAST and a VALUES column, when all of them are numbers, or `None` otherwise.
fn mysql_number_choice_type<'a>(types: impl IntoIterator<Item = &'a DfType>) -> Option<DfType> {
    let known: Vec<&DfType> = types.into_iter().filter(|ty| ty.is_known()).collect();
    let is_number = |ty: &&DfType| ty.is_any_int() || ty.is_numeric() || ty.is_any_float();
    if !known.iter().all(is_number) {
        return None;
    }
    let (first, rest) = known.split_first()?;
    Some(
        rest.iter()
            .fold((*first).clone(), |ty, next| mysql_merge_numbers(&ty, next)),
    )
}

/// As [`mysql_number_choice_type`], for the types of `args`. Beside a DECIMAL, MySQL sizes an
/// integer literal by its own digits, so `COALESCE(1.5, 2)` is DECIMAL(2,1).
fn mysql_arg_choice_type<'a>(args: impl IntoIterator<Item = &'a Expr>) -> Option<DfType> {
    let args: Vec<&Expr> = args.into_iter().collect();
    let has_decimal = args.iter().any(|arg| arg.ty().is_numeric());
    let types: Vec<DfType> = args
        .iter()
        .map(|arg| match (arg, has_decimal) {
            (Expr::Literal { val, .. }, true) if val.is_integer() => DfType::Numeric {
                prec: val.to_string().trim_start_matches('-').len() as u16,
                scale: 0,
            },
            _ => arg.ty().clone(),
        })
        .collect();
    mysql_number_choice_type(&types)
}

/// The type MySQL gives a result that can be either of two numbers: a DOUBLE with a DOUBLE; a FLOAT
/// with a FLOAT, except that a FLOAT with an INT or a DECIMAL is a DOUBLE; a DECIMAL big enough for
/// both with a DECIMAL; and otherwise the smallest integer that holds the values of both.
fn mysql_merge_numbers(a: &DfType, b: &DfType) -> DfType {
    use DfType::*;
    match (a, b) {
        (Double, _) | (_, Double) => Double,
        (Float, other) | (other, Float) => match other {
            Int | UnsignedInt | Numeric { .. } => Double,
            _ => Float,
        },
        (Numeric { .. }, _) | (_, Numeric { .. }) => {
            mysql_numerical_type_cvt(a, b).unwrap_or(DfType::DEFAULT_NUMERIC)
        }
        _ => {
            // The width in bits of each integer type, and whether it's unsigned.
            let width = |ty: &DfType| match ty {
                TinyInt | UnsignedTinyInt => 8,
                SmallInt | UnsignedSmallInt => 16,
                MediumInt | UnsignedMediumInt => 24,
                Int | UnsignedInt => 32,
                _ => 64,
            };
            let signed = |width| match width {
                8 => TinyInt,
                16 => SmallInt,
                24 => MediumInt,
                32 => Int,
                _ => BigInt,
            };
            match (a.is_any_unsigned_int(), b.is_any_unsigned_int()) {
                (true, true) => {
                    let wider = if width(a) >= width(b) { a } else { b };
                    wider.clone()
                }
                (false, false) => signed(width(a).max(width(b))),
                // A signed type holds an unsigned one's values only if it's wider.
                (a_unsigned, _) => {
                    let (unsigned, other) = if a_unsigned { (a, b) } else { (b, a) };
                    let needed = match width(unsigned) {
                        8 => 16,
                        16 | 24 => width(unsigned) + 8,
                        32 => 64,
                        _ => return Numeric { prec: 20, scale: 0 },
                    };
                    signed(needed.max(width(other)))
                }
            }
        }
    }
}

/// Returns the type MySQL gives COALESCE, GREATEST and similar functions over numbers when one of
/// them is a DECIMAL: a DOUBLE if any is a float, and otherwise a DECIMAL big enough for all of
/// them. Returns `None` unless one is a DECIMAL and all are numbers.
fn mysql_decimal_choice_type<'a>(types: impl IntoIterator<Item = &'a DfType>) -> Option<DfType> {
    let known: Vec<&DfType> = types.into_iter().filter(|ty| ty.is_known()).collect();
    let is_number = |ty: &&DfType| ty.is_any_int() || ty.is_numeric() || ty.is_any_float();
    if !known.iter().any(|ty| ty.is_numeric()) || !known.iter().all(is_number) {
        return None;
    }
    let (first, rest) = known.split_first()?;
    rest.iter().try_fold((*first).clone(), |ty, next| {
        mysql_numerical_type_cvt(&ty, next)
    })
}

/// Returns a tuple of the inferred type to convert arguments to for comparison within a call to
/// `GREATEST` or `LEAST` using MySQL's [inference rules for those functions][mysql-docs]
///
/// [mysql-docs]: https://dev.mysql.com/doc/refman/8.0/en/comparison-operators.html#function_least
fn mysql_least_greatest_compare_as(arg_types: Vec<&DfType>) -> DfType {
    // > * If any argument is NULL, the result is NULL. No comparison is needed.
    if arg_types.is_empty() || arg_types.iter().any(|t| t.is_unknown()) {
        return DfType::Unknown;
    }

    // > * If all arguments are integer-valued, they are compared as integers.
    if arg_types.iter().all(|t| t.is_any_int()) {
        return DfType::BigInt;
    }

    // > * If at least one argument is double precision, they are compared as double-precision
    // > values
    if arg_types.iter().any(|t| t.is_any_float()) {
        return DfType::Double;
    }

    // > Otherwise, if at least one argument is a DECIMAL value, they are compared as DECIMAL
    // > values.
    //
    // A DECIMAL and a string are compared as strings, so this is for numbers only.
    if let Some(ty) = mysql_decimal_choice_type(arg_types.iter().copied()) {
        return ty;
    }

    // > * If the arguments comprise a mix of numbers and strings, they are compared as strings.
    // > * If any argument is a nonbinary (character) string, the arguments are compared as
    // > nonbinary
    // > strings.
    //
    // As far as I can tell, these two bullet points mean the same thing...
    let mut has_strings = false;
    let mut has_numbers = false;
    for arg_ty in &arg_types {
        if arg_ty.is_any_text() {
            has_strings = true;
        } else if arg_ty.is_any_int() {
            has_numbers = true;
        }

        if has_strings && has_numbers {
            return DfType::DEFAULT_TEXT;
        }
    }

    // > * In all other cases, the arguments are compared as binary strings.
    DfType::VarBinary(u16::MAX)
}

impl BuiltinFunction {
    pub(crate) fn from_name_and_args<A>(
        name: &str,
        args: A,
        dialect: Dialect,
    ) -> Result<(Self, DfType), ReadySetError>
    where
        A: IntoIterator<Item = Expr>,
    {
        fn type_for_round(expr: &Expr, precision: &Expr, dialect: Dialect) -> DfType {
            use DfType::*;
            match *expr.ty() {
                Unknown => Unknown,

                // When the first argument is a DECIMAL value, the return type is also DECIMAL.
                // MySQL keeps as many digits after the point as a literal precision asks for, up
                // to the argument's own (MySQL 5.7 keeps up to 30). When that drops digits, it
                // adds one before the point, since rounding can carry into it, as 9.95 rounds to
                // 10.0.
                Numeric { prec, scale } => match precision {
                    Expr::Literal { val, .. }
                        if dialect.engine() == SqlEngine::MySQL && !val.is_none() =>
                    {
                        let kept = round_digits(val.clone())
                            .map_or(scale, |digits| digits.clamp(0, i32::from(scale)) as u8);
                        Numeric {
                            prec: prec.saturating_sub(u16::from(scale))
                                + u16::from(kept)
                                + u16::from(kept < scale),
                            scale: kept,
                        }
                    }
                    _ => Numeric { prec, scale },
                },

                // When the first argument is of any integer type, the return type is always BIGINT.
                ref ty if ty.is_any_int() => BigInt,

                // When the first argument is of any floating-point or non-numeric type, the return
                // type is always DOUBLE.
                _ => Double,
            }
        }

        let arity_error = || ReadySetError::ArityError(name.to_owned());

        // TODO: Type-check arguments.
        let mut args = args.into_iter();
        let mut next_arg = || args.next().ok_or_else(arity_error);
        let cast = |expr: Expr, ty| {
            if *expr.ty() == ty {
                // optimization: don't cast if the expr already has the target type
                expr
            } else {
                Expr::Cast {
                    expr: Box::new(expr),
                    ty,
                    null_on_failure: false,
                    dialect,
                }
            }
        };
        let try_cast = |expr, ty| Expr::Cast {
            expr: Box::new(expr),
            ty,
            null_on_failure: true,
            dialect,
        };
        // Postgres renders a concat argument with its type's output function, which keeps a char's
        // padding where a cast to text drops it.
        let concat_arg = |expr: Expr, ty: &DfType| {
            if dialect.engine() == SqlEngine::PostgreSQL && expr.ty().is_char() {
                expr
            } else {
                cast(expr, ty.clone())
            }
        };

        let result = match name {
            "convert_tz" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"convert_tz","tags":["exclude-nightly"]}"#
                );
                if dialect.engine() != SqlEngine::MySQL {
                    unsupported!("Function {name} does not exist in {}", dialect.engine());
                }
                let input = next_arg()?;
                let (src, target) = (next_arg()?, next_arg()?);
                // MySQL reads the hours and minutes of an offset into counters that wrap around, so
                // a zone with a long run of digits goes to the upstream. So does a zone that isn't
                // a literal, since it can't be checked here.
                for zone in [&src, &target] {
                    let readable = match zone {
                        Expr::Literal {
                            val: DfValue::None, ..
                        } => true,
                        Expr::Literal { val, .. } => {
                            <&str>::try_from(val).is_ok_and(|zone| !convert_tz_zone_wraps(zone))
                        }
                        _ => false,
                    };
                    if !readable {
                        unsupported!("CONVERT_TZ with a time zone that may have long digit runs");
                    }
                }
                // MySQL returns a `datetime` whatever the type of the argument. It keeps the
                // subsecond digits of a temporal argument or of a string literal, and gives any
                // other string 6.
                let subsecond_digits = match &input {
                    Expr::Literal { val, ty } if ty.is_any_text() => {
                        <&str>::try_from(val).map_or(0, literal_subsecond_digits)
                    }
                    _ if input.ty().is_any_text() => 6,
                    _ => input
                        .ty()
                        .subsecond_digits()
                        .unwrap_or_else(|| dialect.default_subsecond_digits()),
                };
                (
                    Self::ConvertTZ {
                        args: [
                            try_cast(input, DfType::Timestamp { subsecond_digits }),
                            cast(src, DfType::DEFAULT_TEXT),
                            cast(target, DfType::DEFAULT_TEXT),
                        ],
                        timestamp_reaches_3001: dialect.timestamp_reaches_3001(),
                        utc_offsets_reach_14_hours: dialect.utc_offsets_reach_14_hours(),
                    },
                    DfType::DateTime { subsecond_digits },
                )
            }
            "dayofweek" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"dayofweek","tags":["exclude-nightly"]}"#
                );
                (
                    Self::DayOfWeek(try_cast(next_arg()?, DfType::Date)),
                    DfType::Int, // Day of week is always an int
                )
            }
            "ifnull" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"ifnull","tags":["exclude-nightly"]}"#
                );
                let expr = next_arg()?;
                let val = next_arg()?;
                let unified = match dialect.engine() {
                    SqlEngine::MySQL => mysql_decimal_choice_type([expr.ty(), val.ty()]),
                    SqlEngine::PostgreSQL => None,
                };
                match unified {
                    // MySQL converts both arguments to a type big enough for either, as for
                    // COALESCE.
                    Some(ty) => (
                        Self::IfNull(cast(expr, ty.clone()), cast(val, ty.clone())),
                        ty,
                    ),
                    // Type is inferred from the value provided
                    None => {
                        let ty = val.ty().clone();
                        (Self::IfNull(expr, val), ty)
                    }
                }
            }
            "month" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"month","tags":["exclude-nightly"]}"#
                );
                (
                    Self::Month(try_cast(next_arg()?, DfType::Date)),
                    DfType::Int, // Month is always an int
                )
            }
            "timediff" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"timediff","tags":["exclude-nightly"]}"#
                );
                (
                    Self::Timediff(
                        next_arg()?,
                        next_arg()?,
                        dialect.timediff_reads_date_as_midnight(),
                    ),
                    // type is always time
                    DfType::Time {
                        subsecond_digits: dialect.default_subsecond_digits(),
                    },
                )
            }
            "addtime" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"addtime","tags":["exclude-nightly"]}"#
                );
                let base_time = next_arg()?;
                let mut ty = base_time.ty().clone();

                // promote the return type of mysql `date` to `datetime`. The mysql docs
                // do not state this explicitly, but this is what happens in practice
                // (it also makes sense, when you add "time" to a "date").
                if matches!(ty, DfType::Date) {
                    ty = DfType::DateTime {
                        subsecond_digits: dialect.default_subsecond_digits(),
                    }
                }

                let null_past_range =
                    matches!(ty, DfType::Time { .. }) && dialect.addtime_past_range_is_null();
                (Self::Addtime(base_time, next_arg()?, null_past_range), ty)
            }
            "date_format" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"date_format","tags":["exclude-nightly"]}"#
                );
                (
                    Self::DateFormat(next_arg()?, next_arg()?),
                    DfType::DEFAULT_TEXT,
                )
            }
            "round" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"round","tags":["exclude-nightly"]}"#
                );
                let mut expr = next_arg()?;
                // MySQL reads a string as a double, by its leading digits.
                if expr.ty().is_any_text() {
                    expr = cast(expr, DfType::Double);
                }
                let prec = args.next().unwrap_or(Expr::Literal {
                    val: DfValue::Int(0),
                    ty: DfType::Int,
                });
                let ty = type_for_round(&expr, &prec, dialect);
                (Self::Round(expr, prec), ty)
            }
            "json_depth" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_depth","tags":["exclude-nightly"]}"#
                );
                (Self::JsonDepth(next_arg()?), DfType::Int)
            }
            "json_valid" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_valid","tags":["exclude-nightly"]}"#
                );
                (Self::JsonValid(next_arg()?), DfType::BigInt)
            }
            "json_overlaps" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_overlaps","tags":["exclude-nightly"]}"#
                );
                (Self::JsonOverlaps(next_arg()?, next_arg()?), DfType::BigInt)
            }
            "json_quote" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_quote","tags":["exclude-nightly"]}"#
                );
                (Self::JsonQuote(next_arg()?), DfType::DEFAULT_TEXT)
            }
            "json_typeof" | "jsonb_typeof" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_typeof","tags":["exclude-nightly"]}"#
                );
                (
                    Self::JsonTypeof(next_arg()?),
                    // Always returns text containing the JSON type.
                    DfType::DEFAULT_TEXT,
                )
            }
            "json_object" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_object","tags":["exclude-nightly"]}"#
                );
                match dialect.engine() {
                    // TODO(ENG-1536): https://dev.mysql.com/doc/refman/8.0/en/json-creation-functions.html#function_json-object
                    SqlEngine::MySQL => {
                        let exprs: Vec<_> = args.by_ref().collect();

                        if exprs.is_empty() || exprs.len() % 2 != 0 {
                            return Err(arity_error());
                        }

                        (
                            Self::JsonBuildObject {
                                args: exprs,
                                allow_duplicate_keys: false,
                                dialect,
                            },
                            DfType::Json,
                        )
                    }
                    SqlEngine::PostgreSQL => (
                        Self::JsonObject {
                            arg1: next_arg()?,
                            arg2: args.next(),
                            allow_duplicate_keys: true,
                        },
                        DfType::Json,
                    ),
                }
            }
            "json_build_object" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_build_object","tags":["exclude-nightly"]}"#
                );
                let exprs: Vec<_> = args.by_ref().collect();

                if exprs.is_empty() || exprs.len() % 2 != 0 {
                    return Err(arity_error());
                }

                (
                    Self::JsonBuildObject {
                        args: exprs,
                        allow_duplicate_keys: true,
                        dialect,
                    },
                    DfType::Json,
                )
            }
            "jsonb_build_object" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"jsonb_build_object","tags":["exclude-nightly"]}"#
                );
                let exprs: Vec<_> = args.by_ref().collect();

                if exprs.is_empty() || exprs.len() % 2 != 0 {
                    return Err(arity_error());
                }

                (
                    Self::JsonBuildObject {
                        args: exprs,
                        allow_duplicate_keys: false,
                        dialect,
                    },
                    DfType::Json,
                )
            }
            "json_build_array" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_build_array","tags":["exclude-nightly"]}"#
                );
                (
                    Self::JsonBuildArray {
                        args: args.by_ref().collect(),
                        dialect,
                    },
                    DfType::Json,
                )
            }
            "jsonb_build_array" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"jsonb_build_array","tags":["exclude-nightly"]}"#
                );
                (
                    Self::JsonBuildArray {
                        args: args.by_ref().collect(),
                        dialect,
                    },
                    DfType::Jsonb,
                )
            }
            "jsonb_object" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"jsonb_object","tags":["exclude-nightly"]}"#
                );
                (
                    Self::JsonObject {
                        arg1: next_arg()?,
                        arg2: args.next(),
                        allow_duplicate_keys: false,
                    },
                    DfType::Jsonb,
                )
            }
            "json_array_length" | "jsonb_array_length" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_array_length","tags":["exclude-nightly"]}"#
                );
                (Self::JsonArrayLength(next_arg()?), DfType::Int)
            }
            "json_strip_nulls" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_strip_nulls","tags":["exclude-nightly"]}"#
                );
                (Self::JsonStripNulls(next_arg()?), DfType::Json)
            }
            "jsonb_strip_nulls" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"jsonb_strip_nulls","tags":["exclude-nightly"]}"#
                );
                (Self::JsonStripNulls(next_arg()?), DfType::Jsonb)
            }
            "json_extract_path" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_extract_path","tags":["exclude-nightly"]}"#
                );
                (
                    Self::JsonExtractPath {
                        json: next_arg()?,
                        keys: Vec1::try_from_vec(args.by_ref().collect())
                            .map_err(|_| arity_error())?,
                        text: false,
                    },
                    DfType::Json,
                )
            }
            "jsonb_extract_path" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"jsonb_extract_path","tags":["exclude-nightly"]}"#
                );
                (
                    Self::JsonExtractPath {
                        json: next_arg()?,
                        keys: Vec1::try_from_vec(args.by_ref().collect())
                            .map_err(|_| arity_error())?,
                        text: false,
                    },
                    DfType::Jsonb,
                )
            }
            "json_extract_path_text" | "jsonb_extract_path_text" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"json_extract_path_text","tags":["exclude-nightly"]}"#
                );
                (
                    Self::JsonExtractPath {
                        json: next_arg()?,
                        keys: Vec1::try_from_vec(args.by_ref().collect())
                            .map_err(|_| arity_error())?,
                        text: true,
                    },
                    DfType::DEFAULT_TEXT,
                )
            }
            "jsonb_insert" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"jsonb_insert","tags":["exclude-nightly"]}"#
                );
                (
                    Self::JsonbInsert(next_arg()?, next_arg()?, next_arg()?, args.next()),
                    DfType::Jsonb,
                )
            }
            "jsonb_set" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"jsonb_set","tags":["exclude-nightly"]}"#
                );
                (
                    Self::JsonbSet(
                        next_arg()?,
                        next_arg()?,
                        next_arg()?,
                        args.next(),
                        NullValueTreatmentArg::ReturnNull,
                    ),
                    DfType::Jsonb,
                )
            }
            "jsonb_set_lax" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"jsonb_set_lax","tags":["exclude-nightly"]}"#
                );
                (
                    Self::JsonbSet(
                        next_arg()?,
                        next_arg()?,
                        next_arg()?,
                        args.next(),
                        NullValueTreatmentArg::Expr(args.next()),
                    ),
                    DfType::Jsonb,
                )
            }
            "jsonb_pretty" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"jsonb_pretty","tags":["exclude-nightly"]}"#
                );
                (Self::JsonbPretty(next_arg()?), DfType::DEFAULT_TEXT)
            }
            "coalesce" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"coalesce","tags":["exclude-nightly"]}"#
                );
                let arg1 = next_arg()?;
                let rest: Vec<Expr> = args.by_ref().collect();
                let arg_tys = iter::once(arg1.ty()).chain(rest.iter().map(|arg| arg.ty()));
                let unified = match dialect.engine() {
                    SqlEngine::MySQL => mysql_decimal_choice_type(arg_tys),
                    SqlEngine::PostgreSQL => None,
                };
                match unified {
                    // MySQL converts each argument to a type big enough for all of them.
                    Some(ty) => (
                        Self::Coalesce(
                            cast(arg1, ty.clone()),
                            rest.into_iter().map(|arg| cast(arg, ty.clone())).collect(),
                        ),
                        ty,
                    ),
                    None => {
                        let ty = arg1.ty().clone();
                        (Self::Coalesce(arg1, rest), ty)
                    }
                }
            }
            "concat" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"concat","tags":["exclude-nightly"]}"#
                );
                let arg1 = next_arg()?;
                let rest_args = args.by_ref().collect::<Vec<_>>();
                let all_args: Vec<&Expr> = iter::once(&arg1).chain(&rest_args).collect();
                let collation = resolve_collation(&all_args, dialect);
                let ty = DfType::Text(collation);
                (
                    Self::Concat(
                        concat_arg(arg1, &ty),
                        rest_args
                            .into_iter()
                            .map(|arg| concat_arg(arg, &ty))
                            .collect(),
                    ),
                    ty,
                )
            }
            "concat_ws" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"concat_ws","tags":["exclude-nightly"]}"#
                );
                let arg1 = next_arg()?;
                let arg2 = next_arg()?;
                let rest_args = args.by_ref().collect::<Vec<_>>();
                let all_args: Vec<&Expr> = iter::once(&arg1)
                    .chain(iter::once(&arg2))
                    .chain(&rest_args)
                    .collect();
                let collation = resolve_collation(&all_args, dialect);
                let ty = DfType::Text(collation);
                (
                    Self::ConcatWs(
                        cast(arg1, ty.clone()),
                        concat_arg(arg2, &ty),
                        rest_args
                            .into_iter()
                            .map(|arg| concat_arg(arg, &ty))
                            .collect(),
                    ),
                    ty,
                )
            }
            "substring" | "substr" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"substring","tags":["exclude-nightly"]}"#
                );
                let string = next_arg()?;
                let ty = if string.ty().is_any_text() {
                    string.ty().clone()
                } else {
                    DfType::DEFAULT_TEXT
                };

                (
                    Self::Substring(
                        cast(string, ty.clone()),
                        next_arg().ok().map(|arg| cast(arg, DfType::BigInt)),
                        next_arg().ok().map(|arg| cast(arg, DfType::BigInt)),
                    ),
                    ty,
                )
            }
            "split_part" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"split_part","tags":["exclude-nightly"]}"#
                );
                let string = next_arg()?;
                let delimiter = next_arg()?;
                let field = next_arg()?;
                let collation = resolve_collation(&[&string, &delimiter], dialect);
                let ty = DfType::Text(collation);
                (
                    Self::SplitPart(
                        cast(string, ty.clone()),
                        cast(delimiter, ty.clone()),
                        cast(field, DfType::Int),
                    ),
                    ty,
                )
            }
            "greatest" | "least" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"greatest_least","tags":["exclude-nightly"]}"#
                );
                // The type inference rules for GREATEST and LEAST are the same, so this block
                // covers both then dispatches for the actual function construction at the end
                let arg1 = next_arg()?;
                let rest_args = args.by_ref().collect::<Vec<_>>();
                let arg_tys = iter::once(arg1.ty())
                    .chain(rest_args.iter().map(|arg| arg.ty()))
                    .collect::<Vec<_>>();
                let (compare_as, ty) = match dialect.engine() {
                    SqlEngine::PostgreSQL => {
                        let ty = unify_postgres_types(arg_tys)?;
                        (ty.clone(), ty)
                    }
                    SqlEngine::MySQL => {
                        // TODO(ENG-1911): What are the rules for MySQL's return type inference?
                        // The documentation just says "The return type of LEAST() is the aggregated
                        // type of the comparison argument types."
                        let return_ty = mysql_decimal_choice_type(arg_tys.iter().copied())
                            .or_else(|| arg_tys.iter().find(|t| t.is_known()).copied().cloned())
                            .unwrap_or(DfType::Binary(0));
                        let compare_as = mysql_least_greatest_compare_as(arg_tys);
                        (compare_as, return_ty)
                    }
                };

                let arg_refs: Vec<&Expr> = iter::once(&arg1).chain(rest_args.iter()).collect();
                let target_collation = resolve_collation(&arg_refs, dialect);
                let compare_as = compare_as.with_collation(target_collation);
                let ty = ty.with_collation(target_collation);

                let mut args = Vec1::with_capacity(arg1, rest_args.len() + 1);
                args.extend(rest_args);

                (
                    if name == "greatest" {
                        Self::Greatest {
                            args,
                            compare_as,
                            dialect,
                        }
                    } else {
                        Self::Least {
                            args,
                            compare_as,
                            dialect,
                        }
                    },
                    ty,
                )
            }
            "array_to_string" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"array_to_string","tags":["exclude-nightly"]}"#
                );
                let array_arg = next_arg()?;
                let delimiter = next_arg()?;
                let null_string = next_arg().ok();
                let elem_ty = match array_arg.ty() {
                    DfType::Array(t) => (**t).clone(),
                    _ => DfType::Unknown,
                };
                let mut collation_args: Vec<&Expr> = vec![&delimiter];
                if let Some(ref n) = null_string {
                    collation_args.push(n);
                }
                let collation = resolve_collation(&collation_args, dialect);
                let ty = DfType::Text(collation);
                (
                    Self::ArrayToString(
                        cast(array_arg, DfType::Array(Box::new(elem_ty))),
                        cast(delimiter, ty.clone()),
                        null_string.map(|n| cast(n, ty.clone())),
                    ),
                    ty,
                )
            }
            "date_trunc" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"date_trunc","tags":["exclude-nightly"]}"#
                );
                // this is the time unit (precision) to truncate by ('hour', 'minute', and so on).
                // called 'field' in the postgres docs.
                let precision = next_arg()?;

                // next is an Expr that evaluates to either timestamp or timestamptz.
                // the postgres date_trunc() function also accepts INTERVAL, but that's
                // not a supported type in DfType as of March-2024.
                let source = next_arg()?;
                let ret_type = source.ty().clone();

                // last is an optional time zone argument to the function.
                // We do not yet support the optional time zone.
                if args.next().is_some() {
                    unsupported!("The time zone parameter is not yet supported.");
                }

                (Self::DateTrunc(precision, source), ret_type)
            }
            "length" | "octet_length" | "char_length" | "character_length" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"length","tags":["exclude-nightly"]}"#
                );
                // MySQL - `LENGTH()`, `OCTET_LENGTH()` = in bytes | `CHAR_LENGTH()`, `CHARACTER_LENGTH()` = in characters
                // PostgreSQL - `OCTET_LENGTH()` = in bytes | `LENGTH()`, `CHAR_LENGTH()`, `CHARACTER_LENGTH()` = in characters
                let expr = next_arg()?;
                let ty = if expr.ty().is_any_text() {
                    DfType::BigInt
                } else {
                    DfType::Int
                };
                let in_bytes = (matches!(dialect.engine(), SqlEngine::MySQL) && name == "length")
                    || name == "octet_length";
                (
                    Self::Length {
                        expr,
                        in_bytes,
                        dialect,
                    },
                    ty,
                )
            }
            "ascii" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"ascii","tags":["exclude-nightly"]}"#
                );
                let expr = next_arg()?;
                (Self::Ascii { expr, dialect }, DfType::UnsignedInt)
            }
            "hex" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"hex","tags":["exclude-nightly"]}"#
                );
                if dialect.engine() != SqlEngine::MySQL {
                    unsupported!("Function {name} does not exist in {}", dialect.engine());
                }
                let expr = next_arg()?;
                (Self::Hex(expr), DfType::Text(Collation::Utf8))
            }
            "st_astext" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"st_astext","tags":["exclude-nightly"]}"#
                );
                // Note: `ST_AsText` is supported by both MySQL and PostGIS,
                let expr = next_arg()?;
                (
                    Self::SpatialAsText { expr, dialect },
                    DfType::Text(Collation::Utf8),
                )
            }
            "st_aswkt" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"st_aswkt","tags":["exclude-nightly"]}"#
                );
                // `ST_AsWKT` is only supported by MySQL.
                match dialect.engine() {
                    SqlEngine::MySQL => {
                        let expr = next_arg()?;
                        (
                            Self::SpatialAsText { expr, dialect },
                            DfType::Text(Collation::Utf8),
                        )
                    }
                    SqlEngine::PostgreSQL => {
                        unsupported!("Function {name} does not exist in {}", dialect.engine());
                    }
                }
            }
            "st_asewkt" => {
                antithesis_sdk::assert_reachable!(
                    r#"{"id":"Built-in function","sub":"st_asewkt","tags":["exclude-nightly"]}"#
                );
                // `ST_AsEWKT` is only supported by postgis.
                match dialect.engine() {
                    SqlEngine::PostgreSQL => {
                        let expr = next_arg()?;
                        (Self::SpatialAsEWKT { expr }, DfType::Text(Collation::Utf8))
                    }
                    SqlEngine::MySQL => {
                        unsupported!("Function {name} does not exist in {}", dialect.engine());
                    }
                }
            }
            _ => {
                unsupported!("Function {name} does not exist")
            }
        };

        if args.next().is_some() {
            return Err(arity_error());
        }

        Ok(result)
    }
}

/// The subsecond digits MySQL reads in a datetime string literal: the digits after its last `.`,
/// at most 6, if a time of day comes before that `.`.
fn literal_subsecond_digits(literal: &str) -> u16 {
    let Some((whole, fraction)) = literal.trim().rsplit_once('.') else {
        return 0;
    };
    let has_time = whole.contains(':') || whole.bytes().all(|b| b.is_ascii_digit());
    if !has_time || fraction.is_empty() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return 0;
    }
    fraction.len().min(6) as u16
}

fn max_subsecond_digits(left: &DfType, right: &DfType) -> Option<u16> {
    match (left, right) {
        (
            DfType::Time {
                subsecond_digits: left,
            },
            DfType::Time {
                subsecond_digits: right,
            },
        ) => Some(cmp::max(*left, *right)),
        (_, _) => None,
    }
}

fn mysql_temporal_types_cvt(left: &DfType, right: &DfType) -> Option<DfType> {
    let left_is_date_and_time = left.is_date_and_time();
    let right_is_date_and_time = right.is_date_and_time();

    let left_is_temporal = left_is_date_and_time || left.is_any_temporal();
    let right_is_temporal = right_is_date_and_time || right.is_any_temporal();

    if left_is_temporal && right_is_temporal {
        if left_is_date_and_time && right_is_date_and_time {
            match (left, right) {
                (DfType::DateTime { subsecond_digits }, _) => Some(DfType::DateTime {
                    subsecond_digits: cmp::max(*subsecond_digits, right.subsecond_digits()?),
                }),
                (_, DfType::DateTime { subsecond_digits }) => Some(DfType::DateTime {
                    subsecond_digits: cmp::max(*subsecond_digits, left.subsecond_digits()?),
                }),
                (DfType::TimestampTz { .. }, DfType::TimestampTz { .. }) => {
                    Some(DfType::TimestampTz {
                        subsecond_digits: cmp::max(
                            left.subsecond_digits()?,
                            right.subsecond_digits()?,
                        ),
                    })
                }
                (left, right) => Some(DfType::Timestamp {
                    subsecond_digits: cmp::max(left.subsecond_digits()?, right.subsecond_digits()?),
                }),
            }
        } else if let Some(max) = max_subsecond_digits(left, right) {
            Some(DfType::Time {
                subsecond_digits: max,
            })
        } else if (matches!(left, DfType::Time { .. }) && right.is_any_int())
            || (matches!(right, DfType::Time { .. }) && left.is_any_int())
        {
            Some(DfType::BigInt)
        } else if left_is_date_and_time {
            Some(left.clone())
        } else if right_is_date_and_time {
            Some(right.clone())
        } else {
            Some(DfType::Date)
        }
    } else if (left_is_date_and_time && right.is_any_int())
        || (right_is_date_and_time && left.is_any_int())
    {
        Some(DfType::BigInt)
    } else if left_is_temporal && right.is_any_text() {
        Some(left.clone())
    } else if right_is_temporal && left.is_any_text() {
        Some(right.clone())
    } else {
        None
    }
}

fn get_text_type_max_length(ty: &DfType) -> Option<u16> {
    match ty {
        DfType::Text(..) => Some(65535),
        DfType::VarChar(ln, _) => Some(*ln),
        DfType::Char(ln, _) => Some(*ln),
        _ => None,
    }
}

fn mysql_text_type_cvt(left: &DfType, right: &DfType) -> Option<DfType> {
    if (left.is_any_text() || left.is_binary()) && (right.is_any_text() || right.is_binary()) {
        match (left, right) {
            (DfType::Text(collation), _) | (_, DfType::Text(collation)) => {
                return Some(DfType::Text(*collation));
            }
            _ => (),
        }

        let left_len = get_text_type_max_length(left)?;
        let right_len = get_text_type_max_length(right)?;
        match (left, right) {
            (DfType::Char(_, collation), DfType::Char(..)) => {
                Some(DfType::Char(cmp::max(left_len, right_len), *collation))
            }
            (DfType::VarChar(_, collation), _) | (_, DfType::VarChar(_, collation)) => {
                Some(DfType::VarChar(cmp::max(left_len, right_len), *collation))
            }
            (_, _) => Some(DfType::VarChar(
                cmp::max(left_len, right_len),
                Collation::Utf8,
            )),
        }
    } else {
        None
    }
}

fn mysql_numerical_type_cvt(left: &DfType, right: &DfType) -> Option<DfType> {
    if left.is_any_float() || right.is_any_float() {
        Some(DfType::Double)
    } else if left.is_any_int() && right.is_any_int() {
        if left.is_any_unsigned_int() || right.is_any_unsigned_int() {
            Some(DfType::UnsignedBigInt)
        } else {
            Some(DfType::BigInt)
        }
    } else {
        let left_is_decimal = left.is_numeric();
        let right_is_decimal = right.is_numeric();
        if let (
            DfType::Numeric {
                prec: left_prec,
                scale: left_scale,
            },
            DfType::Numeric {
                prec: right_prec,
                scale: right_scale,
            },
        ) = (left, right)
        {
            // A DECIMAL big enough for both: the most digits before the point and the most after it.
            let scale = *left_scale.max(right_scale);
            let int_digits = left_prec
                .saturating_sub(u16::from(*left_scale))
                .max(right_prec.saturating_sub(u16::from(*right_scale)));
            Some(DfType::Numeric {
                prec: int_digits + u16::from(scale),
                scale,
            })
        } else if left_is_decimal && right.is_any_exact_number() {
            Some(left.clone())
        } else if left.is_any_exact_number() && right_is_decimal {
            Some(right.clone())
        } else {
            None
        }
    }
}

/// Returns the type Postgres gives arithmetic on a numeric: double precision when the other side
/// is a float, and numeric otherwise.
fn psql_numeric_output_type(left: &DfType, op: &BinaryOperator, right: &DfType) -> Option<DfType> {
    use BinaryOperator::*;
    let (numeric, other) = match (left, right) {
        (DfType::Numeric { .. }, _) => (left, right),
        (_, DfType::Numeric { .. }) => (right, left),
        _ => return None,
    };
    if !matches!(op, Add | Subtract | Multiply | Divide | Modulo) {
        return None;
    }
    if other.is_any_float() {
        Some(DfType::Double)
    } else if other.is_any_int() || other.is_numeric() {
        Some(numeric.clone())
    } else {
        None
    }
}

/// The type MySQL gives a decimal literal. MySQL counts every digit written, except that a run of
/// leading zeros counts as one, so `0.5` is DECIMAL(2,1) and `.5` is DECIMAL(1,1). It keeps at most
/// 30 digits after the point.
fn mysql_decimal_literal_type(literal: &str) -> DfType {
    let literal = literal.trim_start_matches(['-', '+']);
    let (int, frac) = literal.split_once('.').unwrap_or((literal, ""));
    let int_digits = int.trim_start_matches('0').len() + usize::from(int.starts_with('0'));
    let scale = frac.len().min(30);
    DfType::Numeric {
        prec: u16::try_from(int_digits + scale).unwrap_or(u16::MAX),
        scale: scale as u8,
    }
}

/// Returns the digits of a MySQL DECIMAL or integer type, and how many of them are after the point,
/// or `None` for other types. MySQL treats an integer as a DECIMAL of its type's precision, such as
/// 10 digits for an INT.
fn mysql_decimal_digits(ty: &DfType) -> Option<(u16, u16)> {
    match *ty {
        DfType::Numeric { prec, scale } => Some((prec, u16::from(scale))),
        _ => ty.mysql_decimal_precision().map(|prec| (prec, 0)),
    }
}

/// Returns the type MySQL gives arithmetic that isn't in the promotion table. On a float or a
/// string, the result is a DOUBLE. On a DECIMAL, MySQL sizes the result from the digits of both
/// sides, up to 65 digits with at most 30 after the point.
fn mysql_arithmetic_output_type(
    left: &DfType,
    op: &BinaryOperator,
    right: &DfType,
) -> Option<DfType> {
    use BinaryOperator::*;
    let is_arithmetic = matches!(op, Add | Subtract | Multiply | Divide | Modulo);
    let is_double = |ty: &DfType| ty.is_any_float() || ty.is_any_text();
    if is_arithmetic && (is_double(left) || is_double(right)) {
        return Some(DfType::Double);
    }
    if !left.is_numeric() && !right.is_numeric() {
        return None;
    }
    let (Some((left_prec, left_scale)), Some((right_prec, right_scale))) =
        (mysql_decimal_digits(left), mysql_decimal_digits(right))
    else {
        return None;
    };
    let (prec, scale) = match op {
        Add | Subtract => {
            let scale = left_scale.max(right_scale);
            let int_digits = left_prec
                .saturating_sub(left_scale)
                .max(right_prec.saturating_sub(right_scale));
            (int_digits + 1 + scale, scale)
        }
        Multiply => (left_prec + right_prec, left_scale + right_scale),
        // MySQL keeps div_precision_increment more digits after the point, 4 by default.
        Divide => (left_prec + right_scale + 4, left_scale + 4),
        Modulo => (left_prec.max(right_prec), left_scale.max(right_scale)),
        _ => return None,
    };
    Some(DfType::Numeric {
        prec: prec.min(65),
        scale: scale.min(30) as u8,
    })
}

/// Handle the case where one or the other type is unknown, which occurs when one is a null literal.
/// In those cases, assuming no other type conversion rules apply, we should use the type of the
/// non-null operand.
fn mysql_null_type_cvt(left: &DfType, right: &DfType) -> Option<DfType> {
    if left.is_unknown() && !right.is_unknown() {
        Some(right.clone())
    } else if !left.is_unknown() && right.is_unknown() {
        Some(left.clone())
    } else {
        None
    }
}

fn mysql_type_conversion_body(left_ty: &DfType, right_ty: &DfType) -> DfType {
    if left_ty.is_bool() && right_ty.is_bool() {
        DfType::Bool
    } else if let Some(ty) = mysql_text_type_cvt(left_ty, right_ty) {
        ty
    } else if let Some(ty) = mysql_temporal_types_cvt(left_ty, right_ty) {
        ty
    } else if let Some(ty) = mysql_numerical_type_cvt(left_ty, right_ty) {
        ty
    } else if let Some(ty) = mysql_null_type_cvt(left_ty, right_ty) {
        ty
    } else {
        DfType::Unknown
    }
}

/// Our best effort at implementing MySQL's implicit [type conversion] rules. Several scenarios are
/// not covered correctly or at all, so we will often see erroneous conversions to Double.
///
/// [type conversion]: https://dev.mysql.com/doc/refman/8.4/en/type-conversion.html
/// `None` is no conversion at all. An array is compared element by element, so it matches none of
/// the rules, and the `Double` fallback would cast it to a number, which fails when the expression
/// is evaluated.
///
/// A row is compared one position at a time, each position by the ordinary rules, so the conversion
/// recurses into the fields rather than resolving one type for the whole row. A field left
/// unconverted is typed [`DfType::Unknown`], naming no conversion for that position.
fn mysql_type_conversion(left_ty: &DfType, right_ty: &DfType) -> Option<DfType> {
    if left_ty.is_array() || right_ty.is_array() {
        return None;
    }

    if let (DfType::Row(left_fields), DfType::Row(right_fields)) = (left_ty, right_ty) {
        return Some(DfType::Row(
            left_fields
                .iter()
                .zip(right_fields)
                .map(|(left_ty, right_ty)| {
                    mysql_type_conversion(left_ty, right_ty).unwrap_or(DfType::Unknown)
                })
                .collect(),
        ));
    }

    let ty = mysql_type_conversion_body(left_ty, right_ty);
    Some(if let DfType::Unknown = ty {
        DfType::Double
    } else {
        ty
    })
}

impl BinaryOperator {
    /// Convert a [`nom_sql::BinaryOperator`] to a pair of `BinaryOperator` and a boolean indicating
    /// whether the result should be negated, within the context of a SQL [`Dialect`].
    pub fn from_sql_op(
        op: SqlBinaryOperator,
        dialect: Dialect,
        left_type: &DfType,
        right_type: &DfType,
    ) -> ReadySetResult<(Self, bool)> {
        use SqlBinaryOperator::*;
        match op {
            And => Ok((Self::And, false)),
            Or => Ok((Self::Or, false)),
            Greater => Ok((Self::Greater, false)),
            GreaterOrEqual => Ok((Self::GreaterOrEqual, false)),
            Less => Ok((Self::Less, false)),
            LessOrEqual => Ok((Self::LessOrEqual, false)),
            Add => Ok((Self::Add, false)),
            Subtract => {
                if left_type.is_jsonb() {
                    Ok((Self::JsonSubtract, false))
                } else {
                    Ok((Self::Subtract, false))
                }
            }
            HashSubtract => Ok((Self::JsonSubtractPath, false)),
            Multiply => Ok((Self::Multiply, false)),
            Divide => Ok((Self::Divide, false)),
            Modulo => Ok((Self::Modulo, false)),
            Like => Ok((Self::Like, false)),
            NotLike => Ok((Self::Like, true)),
            ILike => Ok((Self::ILike, false)),
            NotILike => Ok((Self::ILike, true)),
            AtTimeZone => Ok((Self::AtTimeZone, false)),
            Equal => Ok((Self::Equal, false)),
            NotEqual => Ok((Self::Equal, true)),
            Is => Ok((Self::Is, false)),
            IsNot => Ok((Self::Is, true)),
            QuestionMark => Ok((Self::JsonExists, false)),
            QuestionMarkPipe => Ok((Self::JsonAnyExists, false)),
            QuestionMarkAnd => Ok((Self::JsonAllExists, false)),
            DoublePipe => {
                if dialect.engine() == SqlEngine::PostgreSQL
                    && (left_type.is_array() || right_type.is_array())
                    && !left_type.is_any_json()
                    && !right_type.is_any_json()
                {
                    Ok((Self::ArrayConcat, false))
                } else if dialect.double_pipe_is_concat() {
                    if left_type.is_any_json() || right_type.is_any_json() {
                        Ok((Self::JsonConcat, false))
                    } else {
                        Ok((Self::StringConcat, false))
                    }
                } else {
                    Ok((Self::Or, false))
                }
            }
            Arrow1 => match dialect.engine() {
                SqlEngine::MySQL => Ok((Self::JsonPathExtract, false)),
                SqlEngine::PostgreSQL => Ok((Self::JsonKeyExtract, false)),
            },
            Arrow2 => match dialect.engine() {
                SqlEngine::MySQL => Ok((Self::JsonPathExtractUnquote, false)),
                SqlEngine::PostgreSQL => Ok((Self::JsonKeyExtractText, false)),
            },
            HashArrow1 | HashArrow2 if dialect.engine() != SqlEngine::PostgreSQL => {
                unsupported!("''{op}' not available in {}'", dialect.engine())
            }
            HashArrow1 => Ok((Self::JsonKeyPathExtract, false)),
            HashArrow2 => Ok((Self::JsonKeyPathExtractText, false)),
            AtArrowRight => {
                if (left_type.is_array() || right_type.is_array())
                    && !left_type.is_any_json()
                    && !right_type.is_any_json()
                {
                    Ok((Self::ArrayContains, false))
                } else {
                    Ok((Self::JsonContains, false))
                }
            }
            AtArrowLeft => {
                if (left_type.is_array() || right_type.is_array())
                    && !left_type.is_any_json()
                    && !right_type.is_any_json()
                {
                    Ok((Self::ArrayContainedIn, false))
                } else {
                    Ok((Self::JsonContainedIn, false))
                }
            }
            DoubleAmpersand if dialect.engine() != SqlEngine::PostgreSQL => {
                unsupported!("'&&' array overlap not available in {}", dialect.engine())
            }
            DoubleAmpersand => Ok((Self::ArrayOverlap, false)),
        }
    }

    /// Given the lhs and rhs expressions for this binary operator, if either side needs to be
    /// coerced before evaluation, returns the type that it should be coerced to.
    pub(crate) fn argument_type_coercions(
        &self,
        left: &Expr,
        right: &Expr,
        dialect: Dialect,
    ) -> ReadySetResult<(Option<DfType>, Option<DfType>)> {
        let left_type = left.ty();
        let right_type = right.ty();

        enum Side {
            Left,
            Right,
        }
        use Side::*;

        let error = |side: Side, expected_type: &str| {
            let (side_name, offending_type) = match side {
                Left => ("left", left_type),
                Right => ("right", right_type),
            };

            Err(invalid_query_err!(
                "cannot invoke '{self}' on {side_name}-side operand type {offending_type}; \
                expected {expected_type}"
            ))
        };

        let coerce_to_text_type = |ty: &DfType| {
            if ty.is_any_text() {
                None
            } else {
                Some(DfType::DEFAULT_TEXT)
            }
        };

        // For PostgreSQL, when one side of a comparison is an array and the other
        // is not (e.g., a constant-folded text literal), coerce the non-array side
        // to the array type.
        let pg_array_coercion =
            |left: &DfType, right: &DfType| -> (Option<DfType>, Option<DfType>) {
                if left.is_array() && !right.is_array() {
                    (None, Some(left.clone()))
                } else if right.is_array() && !left.is_array() {
                    (Some(right.clone()), None)
                } else {
                    (None, None)
                }
            };

        // The casts that make two PostgreSQL numbers compare by value. An integer or a NUMERIC is
        // cast to a DOUBLE when the other side is a float, as PostgreSQL does. Every other pair of
        // number types needs no cast. `None` unless both sides are numbers.
        let pg_number_coercion = |left: &DfType, right: &DfType| {
            let as_double = |ty: &DfType, other: &DfType| {
                ((ty.is_any_int() || ty.is_numeric()) && other.is_any_float())
                    .then_some(DfType::Double)
            };
            (left.is_any_number() && right.is_any_number())
                .then(|| (as_double(left, right), as_double(right, left)))
        };

        use BinaryOperator::*;
        let (left_coerce, right_coerce) = match self {
            // Lowering turns a `Divide` into a `DecimalDivide` after computing its coercions.
            DecimalDivide(..) => (None, None),
            Add | Subtract | Multiply | Divide | Modulo | And | Or => match dialect.engine() {
                // Postgres computes a numeric with an integer as two numerics, and with a float as
                // two doubles. It computes a real with an integer as two doubles too.
                SqlEngine::PostgreSQL => psql_numeric_output_type(left_type, self, right_type)
                    .or_else(|| {
                        crate::promotion::psql::output_type(left_type, self, right_type)
                            .filter(DfType::is_any_float)
                    })
                    .map_or((None, None), |ty| (Some(ty.clone()), Some(ty))),
                // MySQL computes arithmetic on a string as doubles.
                SqlEngine::MySQL
                    if !matches!(self, And | Or)
                        && (left_type.is_any_text() || right_type.is_any_text()) =>
                {
                    (Some(DfType::Double), Some(DfType::Double))
                }
                // MySQL divides two integers as decimals.
                SqlEngine::MySQL
                    if matches!(self, Divide)
                        && left_type.is_any_int()
                        && right_type.is_any_int() =>
                {
                    let decimal = DfType::Numeric { prec: 65, scale: 0 };
                    (Some(decimal.clone()), Some(decimal))
                }
                SqlEngine::MySQL => mysql_type_conversion(left_type, right_type)
                    .map_or((None, None), |ty| (Some(ty.clone()), Some(ty))),
            },

            // PostgreSQL resolves a row comparison one position at a time whichever comparison
            // it is, so every operator that takes two rows shares the field-wise resolution.
            Equal | Is | Greater | GreaterOrEqual | Less | LessOrEqual
                if let (SqlEngine::PostgreSQL, DfType::Row(left), DfType::Row(right)) =
                    (dialect.engine(), left_type, right_type) =>
            {
                // Rows of unequal arity resolve to nothing: pairing their positions up would
                // truncate the longer row, and the comparison refuses them anyway.
                if left.len() != right.len() {
                    (None, None)
                } else {
                    // A number position takes the casts that make its two numbers compare by
                    // value, as a scalar comparison does. Any other position takes the type
                    // standing opposite an unknown-typed literal.
                    let mut left_types = Vec::with_capacity(left.len());
                    let mut right_types = Vec::with_capacity(left.len());
                    for (left, right) in left.iter().zip(right.iter()) {
                        match pg_number_coercion(left, right) {
                            Some((left_ty, right_ty)) => {
                                left_types.push(left_ty.unwrap_or_else(|| left.clone()));
                                right_types.push(right_ty.unwrap_or_else(|| right.clone()));
                            }
                            None => {
                                let resolved = if left.is_known() { left } else { right };
                                left_types.push(resolved.clone());
                                right_types.push(resolved.clone());
                            }
                        }
                    }
                    let cast_to = |fields: &[DfType], types: Vec<DfType>| {
                        (fields != types.as_slice()).then(|| DfType::Row(types.into()))
                    };

                    (cast_to(left, left_types), cast_to(right, right_types))
                }
            }

            Greater | GreaterOrEqual | Less | LessOrEqual => match dialect.engine() {
                SqlEngine::PostgreSQL => pg_number_coercion(left_type, right_type)
                    .unwrap_or_else(|| pg_array_coercion(left_type, right_type)),
                SqlEngine::MySQL => mysql_type_conversion(left_type, right_type)
                    .map_or((None, None), |ty| (Some(ty.clone()), Some(ty))),
            },

            Like | ILike => (
                coerce_to_text_type(left_type),
                coerce_to_text_type(right_type),
            ),

            AtTimeZone => (
                if left_type.is_date_and_time() {
                    None
                } else if matches!(left_type, DfType::Unknown) || left_type.is_any_text() {
                    // This is kinda a hack against lowering string literals to DfType::Unknown type for the PG dialect.
                    // PG assumes the string literals w/o explicit cast are `TIMESTAMP WITH TIME ZONE`
                    Some(DfType::TimestampTz {
                        subsecond_digits: 0,
                    })
                } else {
                    return error(Left, "String literal, timestamp or timestamptz");
                },
                None,
            ),

            // `Is` shares `Equal`'s coercions because it is null-safe equality: `IS [NOT]
            // DISTINCT FROM` lowers onto it, so its operands need the same type reconciliation
            // that `=` performs. A NULL right operand coerces to itself, leaving `IS [NOT]
            // NULL` unaffected.
            Equal | Is => match dialect.engine() {
                SqlEngine::PostgreSQL => {
                    let (l, r) = pg_array_coercion(left_type, right_type);
                    if l.is_some() || r.is_some() {
                        (l, r)
                    } else if let Some(coercions) = pg_number_coercion(left_type, right_type) {
                        coercions
                    } else {
                        // Non-array Equal: coerce right to left's type to handle
                        // cases like Unknown vs concrete type. Not needed for
                        // ordering comparisons which return (None, None) here.
                        (None, Some(left_type.clone()))
                    }
                }
                SqlEngine::MySQL => mysql_type_conversion(left_type, right_type)
                    .map_or((None, None), |ty| (Some(ty.clone()), Some(ty))),
            },

            JsonExists => {
                if left_type.is_known() && !left_type.is_jsonb() {
                    return error(Left, "JSONB");
                }
                (None, Some(DfType::DEFAULT_TEXT))
            }
            JsonAnyExists
            | JsonAllExists
            | JsonKeyPathExtract
            | JsonKeyPathExtractText
            | JsonSubtractPath => {
                if left_type.is_known() && !left_type.is_any_json() {
                    return error(Left, "JSONB");
                }

                if right_type.innermost_array_type().is_known()
                    && !(right_type.is_array() && right_type.innermost_array_type().is_any_text())
                {
                    return error(Right, "TEXT[]");
                }
                (
                    Some(DfType::DEFAULT_TEXT),
                    Some(DfType::Array(Box::new(DfType::DEFAULT_TEXT))),
                )
            }
            ArrayContains | ArrayContainedIn | ArrayConcat | ArrayOverlap => {
                pg_array_coercion(left_type, right_type)
            }
            StringConcat => (Some(DfType::DEFAULT_TEXT), Some(DfType::DEFAULT_TEXT)),
            JsonConcat | JsonContains | JsonContainedIn => {
                if left_type.is_known() && !left_type.is_jsonb() {
                    return error(Left, "JSONB");
                }

                if right_type.is_known() && !right_type.is_jsonb() {
                    return error(Right, "JSONB");
                }

                (Some(DfType::DEFAULT_TEXT), Some(DfType::DEFAULT_TEXT))
            }
            JsonKeyExtract | JsonKeyExtractText => (Some(DfType::DEFAULT_TEXT), None),

            JsonSubtract => {
                if left_type.is_known() && !left_type.is_jsonb() {
                    return error(Left, "JSONB");
                }

                (None, None)
            }

            JsonPathExtract | JsonPathExtractUnquote => {
                unsupported!("'{self}' operator not implemented yet for MySQL")
            }
        };

        Ok(apply_collation_coercion(
            (left, left_coerce.as_ref()),
            (right, right_coerce.as_ref()),
            dialect,
        ))
    }

    /// Refuses a row operand, leaving it to the upstream rather than answering it: a row's only
    /// operand is another row holding the same number of positions, and only under a comparison.
    ///
    /// MySQL rejects anything else outright, and so does PostgreSQL, bar a NULL operand, which it
    /// answers position by position.
    fn check_row_operands(&self, left_type: &DfType, right_type: &DfType) -> ReadySetResult<()> {
        let (left, right) = match (left_type, right_type) {
            (DfType::Row(left), DfType::Row(right)) => (left, right),
            (DfType::Row(_), _) | (_, DfType::Row(_)) => {
                unsupported!("a row compares only with another row")
            }
            _ => return Ok(()),
        };
        if !matches!(
            self,
            Self::Equal
                | Self::Is
                | Self::Greater
                | Self::GreaterOrEqual
                | Self::Less
                | Self::LessOrEqual
        ) {
            unsupported!("'{self}' does not take a row operand");
        }
        if left.len() != right.len() {
            unsupported!("row comparison operands hold different numbers of positions");
        }
        Ok(())
    }

    /// Refuses a `tsvector` operand outside a NULL test: Readyset holds a `tsvector` as its
    /// canonical text, which neither compares nor combines the way PostgreSQL's `tsvector` does.
    fn check_tsvector_operands(&self, left: &Expr, right: &Expr) -> ReadySetResult<()> {
        let is_null = |e: &Expr| {
            matches!(
                e,
                Expr::Literal {
                    val: DfValue::None,
                    ..
                }
            )
        };
        if (left.ty().contains_tsvector() || right.ty().contains_tsvector())
            && !(*self == Self::Is && (is_null(left) || is_null(right)))
        {
            unsupported!("'{self}' on tsvector is not supported");
        }
        Ok(())
    }

    /// Returns this operator's output type given its input types, or
    /// [`ReadySetError::InvalidQuery`](readyset_errors::ReadySetError::InvalidQuery) if it could
    /// not be inferred.
    fn output_type(
        &self,
        dialect: Dialect,
        left_type: &DfType,
        right_type: &DfType,
    ) -> ReadySetResult<DfType> {
        if let Some(ty) = match dialect.engine() {
            SqlEngine::MySQL => crate::promotion::mysql::output_type(left_type, self, right_type)
                .or_else(|| mysql_arithmetic_output_type(left_type, self, right_type)),
            SqlEngine::PostgreSQL => {
                crate::promotion::psql::output_type(left_type, self, right_type)
                    .or_else(|| psql_numeric_output_type(left_type, self, right_type))
            }
        } {
            // DfType::Unknown is the sentinel value used by the promotion maps to indicate
            // that a particular operator/type combination is not supported by the database
            // (e.g., PostgreSQL does not support `%` with floating-point operands).  These
            // entries are generated automatically by the output-type binaries when the
            // database rejects the operation.
            if matches!(ty, DfType::Unknown) {
                return Err(invalid_query_err!(
                    "operator does not exist: {} {} {}",
                    left_type,
                    self,
                    right_type
                ));
            }
            return Ok(ty);
        }

        // TODO: Maybe consider `right_type` in some cases too.
        match self {
            Self::Like
            | Self::ILike
            | Self::Equal
            | Self::Greater
            | Self::GreaterOrEqual
            | Self::Less
            | Self::LessOrEqual
            | Self::Is
            | Self::And
            | Self::Or => Ok(truth_type(dialect)),
            Self::JsonExists
            | Self::JsonAnyExists
            | Self::JsonAllExists
            | Self::JsonContains
            | Self::JsonContainedIn
            | Self::ArrayContains
            | Self::ArrayContainedIn
            | Self::ArrayOverlap => Ok(DfType::Bool),

            Self::AtTimeZone => {
                if dialect.engine() == SqlEngine::PostgreSQL {
                    match left_type {
                        // This is kinda a hack against lowering string literals to DfType::Unknown type for the PG dialect.
                        DfType::Unknown
                        // For string w/o explicit cast, PG assumes they are WITH TIME ZONE, hence the output
                        // should be WITHOUT TIME ZONE
                        | DfType::Text(..)
                        | DfType::Char(..)
                        | DfType::VarChar(..) => Ok(DfType::Timestamp {
                            subsecond_digits: 0,
                        }),
                        DfType::Timestamp { subsecond_digits } => Ok(DfType::TimestampTz {
                            subsecond_digits: *subsecond_digits,
                        }),
                        DfType::TimestampTz { subsecond_digits } => Ok(DfType::Timestamp {
                            subsecond_digits: *subsecond_digits,
                        }),
                        _ => Err(invalid_query_err!(
                            "'AT TIME ZONE' is not defined for {left_type}"
                        )),
                    }
                } else {
                    Err(unsupported_err!(
                        "'AT TIME ZONE' is only supported in PostgreSQL"
                    ))
                }
            }

            Self::JsonPathExtractUnquote
            | Self::JsonKeyExtractText
            | Self::JsonKeyPathExtractText => Ok(DfType::DEFAULT_TEXT),

            Self::ArrayConcat => Ok(left_type.clone()),

            Self::StringConcat => Ok(DfType::DEFAULT_TEXT),

            _ => Ok(left_type.clone()),
        }
    }
}

fn infer_collation(name_opt: Option<CollationName>, ty: &DfType) -> ReadySetResult<Collation> {
    let collation = match name_opt {
        Some(c) => {
            let s_name = c.to_string().to_lowercase();
            if s_name.starts_with("utf8") || s_name.ends_with("utf8") {
                Collation::Utf8
            } else {
                unsupported!("Only Utf-8 collation supported for string operations");
            }
        }
        None => match ty {
            DfType::Text(c) | DfType::Char(.., c) | DfType::VarChar(.., c) => *c,
            _ => unreachable!("Cannot infer collation for type {ty}"),
        },
    };
    Ok(collation)
}

impl Expr {
    fn infer_case_result_type<'a>(
        then_types_it: impl Iterator<Item = &'a DfType>,
        else_type: &DfType,
    ) -> DfType {
        //  Create a new iterator for THEN expressions, which ignores NULL ones
        let mut then_types_it = then_types_it.filter(|ty| !matches!(ty, DfType::Unknown));

        //  Set result_type to either ELSE or THEN expression which is not null, or
        //  return from here if we don't have it.
        let mut result_type = if let DfType::Unknown = else_type {
            if let Some(ty) = then_types_it.next() {
                ty
            } else {
                // All THEN and ELSE expressions are unknown (e.g. PostgreSQL string literals).
                // Per PostgreSQL type resolution rule 3: "If all inputs are of type unknown,
                // resolve as type text."
                return DfType::DEFAULT_TEXT;
            }
        } else {
            else_type
        }
        .clone();

        //  At this point result_type can only be not null, so iterate over not null THEN
        //  expressions, and figure out common type between result_type and each THEN one.
        for ty in then_types_it {
            result_type = mysql_type_conversion_body(&result_type, ty);
            if let DfType::Unknown = result_type {
                //  At this point we found incompatible data types.
                //  Let's be compliant with MySQL, and coerce all to TEXT
                return DfType::DEFAULT_TEXT;
            }
        }

        result_type
    }

    /// If `expr` is a bare `ARRAY[]` and `ty` is an array type, build the empty
    /// array directly using the cast's element type as a constant `Expr::Literal`.
    /// Returns `None` for non-array `ty` or non-empty inner; the caller handles
    /// the rejection so the error message can name the cast target.
    ///
    /// PG treats all empty arrays as the same dimensionless `<elem>[]` value
    /// regardless of how many bracket pairs the cast carries —
    /// `pg_typeof(ARRAY[]::int[][])` is `integer[]` and `array_ndims` is NULL.
    /// Match that: collapse to a single-layer `DfType::Array(elem)` and
    /// `shape: [0]` no matter how deep `ty` nests.  Folding to `Literal` at
    /// lower time also avoids per-row `ArrayD::from_shape_vec` reconstruction
    /// on the eval hot path.
    fn try_lower_empty_array_cast(expr: &AstExpr, ty: &DfType) -> Option<Self> {
        let AstExpr::Array(ArrayArguments::List(exprs)) = expr else {
            return None;
        };
        if !exprs.is_empty() {
            return None;
        }
        let DfType::Array(_) = ty else {
            return None;
        };
        let mut elem = ty;
        while let DfType::Array(next) = elem {
            elem = next;
        }
        let collapsed_ty = DfType::Array(Box::new(elem.clone()));
        let empty =
            ArrayD::<DfValue>::from_shape_vec(IxDyn(&[0]), vec![]).expect("0-shape always valid");
        Some(Self::Literal {
            val: DfValue::from(Array::from(empty)),
            ty: collapsed_ty,
        })
    }

    /// Lower the given [`nom_sql`] AST expression to a dataflow expression
    ///
    /// Currently, this involves:
    ///
    /// - Literals being replaced with their corresponding [`DfValue`]
    /// - [Column references](readyset_sql::ast::Column) being resolved into column indices in the parent
    ///   node.
    /// - Function calls being resolved to built-in functions, and arities checked
    /// - Desugaring x IN (y, z, ...) to `x = y OR x = z OR ...` and x NOT IN (y, z, ...) to `x != y
    ///   AND x != z AND ...`
    /// - Replacing unary negation with `(expr * -1)`
    /// - Replacing unary NOT with `(expr != 1)`
    /// - Inferring the type of each node in the expression AST.
    pub fn lower<C>(expr: AstExpr, dialect: Dialect, context: &C) -> ReadySetResult<Self>
    where
        C: LowerContext,
    {
        match expr {
            // Typed built-in variants: lower arguments then delegate to BuiltinFunction::from_name_and_args
            AstExpr::Call(
                func_expr @ (FunctionExpr::ConvertTz(..)
                | FunctionExpr::DayOfWeek(..)
                | FunctionExpr::Month(..)
                | FunctionExpr::Timediff(..)
                | FunctionExpr::Addtime(..)
                | FunctionExpr::DateFormat(..)
                | FunctionExpr::DateTrunc(..)
                | FunctionExpr::IfNull(..)
                | FunctionExpr::Coalesce(..)
                | FunctionExpr::Round(..)
                | FunctionExpr::Greatest(..)
                | FunctionExpr::Least(..)
                | FunctionExpr::Concat(..)
                | FunctionExpr::ConcatWs(..)
                | FunctionExpr::SplitPart(..)
                | FunctionExpr::Length(..)
                | FunctionExpr::OctetLength(..)
                | FunctionExpr::CharLength(..)
                | FunctionExpr::Ascii(..)
                | FunctionExpr::Hex(..)
                | FunctionExpr::JsonDepth(..)
                | FunctionExpr::JsonValid(..)
                | FunctionExpr::JsonOverlaps(..)
                | FunctionExpr::JsonQuote(..)
                | FunctionExpr::JsonTypeof(..)
                | FunctionExpr::JsonArrayLength(..)
                | FunctionExpr::JsonExtractPathText(..)
                | FunctionExpr::JsonObject(..)
                | FunctionExpr::JsonbObject(..)
                | FunctionExpr::JsonBuildObject(..)
                | FunctionExpr::JsonbBuildObject(..)
                | FunctionExpr::JsonBuildArray(..)
                | FunctionExpr::JsonbBuildArray(..)
                | FunctionExpr::JsonStripNulls(..)
                | FunctionExpr::JsonbStripNulls(..)
                | FunctionExpr::JsonExtractPath(..)
                | FunctionExpr::JsonbExtractPath(..)
                | FunctionExpr::JsonbInsert(..)
                | FunctionExpr::JsonbSet(..)
                | FunctionExpr::JsonbSetLax(..)
                | FunctionExpr::JsonbPretty(..)
                | FunctionExpr::ArrayToString(..)
                | FunctionExpr::StAsText(..)
                | FunctionExpr::StAsWkt(..)
                | FunctionExpr::StAsEwkt(..)),
            ) => {
                let fname = func_expr.builtin_name().ok_or_else(|| {
                    internal_err!("FunctionExpr variant in builtin arm has no builtin_name")
                })?;
                let args: Vec<Expr> = func_expr
                    .into_arguments()
                    .into_iter()
                    .map(|arg| Self::lower(arg, dialect, context))
                    .collect::<Result<Vec<_>, _>>()?;
                if args.iter().any(|arg| arg.ty().contains_tsvector()) {
                    if fname != "coalesce" {
                        unsupported!("{fname} on tsvector is not supported");
                    }
                    check_tsvector_branches(&args)?;
                }
                let (func, ty) = BuiltinFunction::from_name_and_args(fname, args, dialect)?;
                Ok(Self::Call {
                    func: Box::new(func),
                    ty,
                })
            }
            // No-paren functions are not lowerable (they're kept for AST completeness)
            AstExpr::Call(
                FunctionExpr::CurrentDate
                | FunctionExpr::CurrentTimestamp(_)
                | FunctionExpr::CurrentTime
                | FunctionExpr::LocalTimestamp
                | FunctionExpr::LocalTime
                | FunctionExpr::CurrentUser
                | FunctionExpr::SessionUser
                | FunctionExpr::CurrentCatalog
                | FunctionExpr::SqlUser,
            ) => {
                unsupported!("No-parentheses functions are not supported in dataflow expressions")
            }
            AstExpr::Call(FunctionExpr::Udf { schema, name, .. }) => {
                if let Some(schema) = schema {
                    unsupported!("User-defined function call: {}.{}", schema, name)
                } else {
                    unsupported!("User-defined function call: {}", name)
                }
            }
            AstExpr::Call(FunctionExpr::Substring { string, pos, len }) => {
                let string = Self::lower(*string, dialect, context)?;
                let ty = if string.ty().is_any_text() {
                    string.ty().clone()
                } else {
                    DfType::DEFAULT_TEXT
                };
                let cast_to_bigint = |expr: Expr| {
                    if *expr.ty() == DfType::BigInt {
                        expr
                    } else {
                        Expr::Cast {
                            expr: Box::new(expr),
                            ty: DfType::BigInt,
                            null_on_failure: false,
                            dialect,
                        }
                    }
                };
                let func = Box::new(BuiltinFunction::Substring(
                    string,
                    pos.map(|expr| Self::lower(*expr, dialect, context).map(cast_to_bigint))
                        .transpose()?,
                    len.map(|expr| Self::lower(*expr, dialect, context).map(cast_to_bigint))
                        .transpose()?,
                ));

                Ok(Self::Call { func, ty })
            }
            AstExpr::Call(FunctionExpr::Extract { field, expr }) => {
                let mut expr = Self::lower(*expr, dialect, context)?;
                let double = dialect.extract_gives_double();
                let time_field = {
                    use readyset_sql::ast::TimestampField::*;
                    matches!(field, Hour | Minute | Second | Microseconds | Milliseconds)
                };
                // PostgreSQL 13 reads a date as midnight for a time field such as hour.
                if double && time_field && *expr.ty() == DfType::Date {
                    expr = Self::Cast {
                        expr: Box::new(expr),
                        ty: DfType::Timestamp {
                            subsecond_digits: 6,
                        },
                        null_on_failure: false,
                        dialect,
                    };
                }
                let ty = if double {
                    DfType::Double
                } else {
                    DfType::Numeric { prec: 20, scale: 6 }
                };
                let func = Box::new(BuiltinFunction::Extract(field, expr));

                Ok(Self::Call { func, ty })
            }
            AstExpr::Call(FunctionExpr::Lower { expr, collation }) => {
                let expr = Self::lower(*expr, dialect, context)?;
                let collation = infer_collation(collation, expr.ty())?;
                let ty = expr.ty().clone();
                let func = Box::new(BuiltinFunction::Lower {
                    expr,
                    collation,
                    dialect,
                });

                Ok(Self::Call { func, ty })
            }
            AstExpr::Call(FunctionExpr::Upper { expr, collation }) => {
                let expr = Self::lower(*expr, dialect, context)?;
                let collation = infer_collation(collation, expr.ty())?;
                let ty = expr.ty().clone();
                let func = Box::new(BuiltinFunction::Upper {
                    expr,
                    collation,
                    dialect,
                });

                Ok(Self::Call { func, ty })
            }
            AstExpr::Call(FunctionExpr::Bucket { expr, interval }) => {
                let expr = Self::lower(*expr, dialect, context)?;
                // Return type should be the same as the input timestamp/datetime type
                let ty = expr.ty().clone();
                let func = Box::new(BuiltinFunction::Bucket {
                    expr,
                    interval: interval.try_into()?,
                });

                Ok(Self::Call { func, ty })
            }
            AstExpr::Call(call) => internal!(
                "Unexpected (aggregate?) call node in project expression: {:?}",
                Sensitive(&call)
            ),
            AstExpr::Literal(lit) => {
                let val: DfValue = (&lit).try_into_dialect(dialect.into())?;
                let ty = literal_type(&lit, &val, dialect);
                Ok(Self::Literal { val, ty })
            }
            AstExpr::Column(col) => {
                let (index, ty) = context.resolve_column(col)?;
                let read = read_column(index, ty, dialect);
                if matches!(read, Self::Cast { .. }) {
                    antithesis_sdk::assert_reachable!(
                        "lowering read a MySQL CHAR column without its padding"
                    );
                }
                Ok(read)
            }
            AstExpr::BinaryOp { lhs, op, rhs } => {
                let mut left = Box::new(Self::lower(*lhs, dialect, context)?);
                let mut right = Box::new(Self::lower(*rhs, dialect, context)?);
                let (op, negated) =
                    BinaryOperator::from_sql_op(op, dialect, left.ty(), right.ty())?;

                if matches!(
                    op,
                    BinaryOperator::JsonPathExtract | BinaryOperator::JsonPathExtractUnquote
                ) {
                    unsupported!("'{op}' operator not implemented yet for MySQL");
                }

                op.check_row_operands(left.ty(), right.ty())?;
                op.check_tsvector_operands(&left, &right)?;
                let out = op.output_type(dialect, left.ty(), right.ty())?;
                let (left_coerce_target, right_coerce_target) =
                    op.argument_type_coercions(&left, &right, dialect)?;
                // MySQL versions keep different digits after the point in a decimal quotient,
                // counting the digits after the point in each operand's own type.
                let op = match op {
                    BinaryOperator::Divide
                        if dialect.engine() == SqlEngine::MySQL
                            && matches!(out, DfType::Numeric { .. }) =>
                    {
                        let scale = |ty: &DfType| match ty {
                            DfType::Numeric { scale, .. } => *scale,
                            _ => 0,
                        };
                        BinaryOperator::DecimalDivide(
                            dialect.rounds_decimal_quotient(),
                            [scale(left.ty()), scale(right.ty())],
                        )
                    }
                    op => op,
                };

                // Cast each operand to the type the operator works in, unless both it and the result
                // already have that type. An integer is never cast to another integer type: the
                // operators handle a mix of signed and unsigned values, and a negative value
                // doesn't fit an unsigned type.
                let needs_cast = |ty: &DfType, operand: &DfType| {
                    (*ty != out || ty != operand) && !(ty.is_any_int() && operand.is_any_int())
                };
                if let Some(ty) = left_coerce_target {
                    if needs_cast(&ty, left.ty()) {
                        left = Box::new(Self::Cast {
                            expr: left,
                            ty,
                            null_on_failure: false,
                            dialect,
                        });
                    }
                }
                if let Some(ty) = right_coerce_target {
                    if needs_cast(&ty, right.ty()) {
                        right = Box::new(Self::Cast {
                            expr: right,
                            ty,
                            null_on_failure: false,
                            dialect,
                        });
                    }
                }

                if matches!(op, BinaryOperator::AtTimeZone) {
                    let at_time_zone = match *right {
                        Expr::Literal { val, .. } if val.is_string() => {
                            val.as_str().unwrap().parse::<Tz>().map_err(|_| {
                                internal_err!("Could not parse time zone name '{}'", val)
                            })?
                        }
                        _ => {
                            return Err(invalid_query_err!("time zone name should be text literal"))
                        }
                    };

                    let default_time_zone = system_props().timezone;

                    return Ok(Self::AtTimeZone {
                        expr: left,
                        at_time_zone,
                        default_time_zone,
                        ty: out,
                    });
                }

                let op_node = Self::Op {
                    op,
                    left,
                    right,
                    ty: out,
                };
                if negated {
                    Ok(Self::Not {
                        expr: Box::new(op_node),
                        ty: truth_type(dialect),
                    })
                } else {
                    Ok(op_node)
                }
            }
            AstExpr::OpAny { lhs, op, rhs } | AstExpr::OpSome { lhs, op, rhs } => {
                Self::lower_op_any_or_all(*lhs, op, *rhs, dialect, context, false)
            }
            AstExpr::OpAll { lhs, op, rhs } => {
                Self::lower_op_any_or_all(*lhs, op, *rhs, dialect, context, true)
            }
            AstExpr::UnaryOp {
                op: UnaryOperator::Neg,
                rhs,
            } => {
                let left = Box::new(Self::lower(*rhs, dialect, context)?);
                // TODO: Negation may change type to signed
                let ty = left.ty().clone();
                Ok(Self::Op {
                    op: BinaryOperator::Multiply,
                    left,
                    right: Box::new(Self::Literal {
                        val: DfValue::Int(-1),
                        ty: DfType::Int,
                    }),
                    ty,
                })
            }
            AstExpr::UnaryOp {
                op: UnaryOperator::Not,
                rhs,
            } => Ok(Self::Not {
                expr: Box::new(Self::lower(*rhs, dialect, context)?),
                ty: truth_type(dialect),
            }),
            AstExpr::Cast { array: true, .. } => {
                unsupported!("CAST with ARRAY syntax is not supported")
            }
            AstExpr::Cast {
                expr, ty: to_type, ..
            } => {
                let ty = match (&to_type, dialect.engine()) {
                    // A MySQL cast to CHAR gives a variable-length string, cut to the length only
                    // when one is given.
                    (SqlType::Char(len), SqlEngine::MySQL) => {
                        let collation = Collation::default_for(dialect);
                        len.map_or(DfType::Text(collation), |len| {
                            DfType::VarChar(len, collation)
                        })
                    }
                    (SqlType::Char(Some(0)), SqlEngine::PostgreSQL) => {
                        invalid_query!("length for type char must be at least 1")
                    }
                    (SqlType::VarChar(Some(0)), SqlEngine::PostgreSQL) => {
                        invalid_query!("length for type varchar must be at least 1")
                    }
                    _ => {
                        DfType::from_sql_type(&to_type, dialect, |t| context.resolve_type(t), None)?
                    }
                };
                if let Some(arr) = Self::try_lower_empty_array_cast(&expr, &ty) {
                    return Ok(arr);
                }
                // A bare `ARRAY[]` with a non-array cast target falls through:
                // the inner `Array([])` lowering will reject it with the same
                // "cannot determine type of empty array" message PG emits,
                // since PG does not differentiate the scalar-cast case.
                Ok(Self::Cast {
                    expr: Box::new(Self::lower(*expr, dialect, context)?),
                    ty,
                    null_on_failure: false,
                    dialect,
                })
            }
            AstExpr::CaseWhen {
                branches,
                else_expr,
            } => {
                let branches = branches
                    .into_iter()
                    .map(|branch| {
                        let condition = Self::lower(branch.condition, dialect, context)?;
                        let body = Self::lower(branch.body, dialect, context)?;
                        Ok(CaseWhenBranch { condition, body })
                    })
                    .collect::<ReadySetResult<Vec<_>>>()?;
                let else_expr = match else_expr {
                    Some(else_expr) => Self::lower(*else_expr, dialect, context)?,
                    None => Self::Literal {
                        val: DfValue::None,
                        ty: DfType::Unknown,
                    },
                };
                let ty = Self::infer_case_result_type(
                    branches.iter().map(|branch| branch.body.ty()),
                    else_expr.ty(),
                );
                let mut arg_refs: Vec<&Expr> = branches.iter().map(|b| &b.body).collect();
                arg_refs.push(&else_expr);
                check_tsvector_branches(arg_refs.iter().copied())?;
                let ty = ty.with_collation(resolve_collation(&arg_refs, dialect));
                if let DfType::Unknown = ty {
                    Err(unsupported_err!(
                        "Can not infer result type for CASE expression"
                    ))
                } else {
                    // A branch of a CASE over numbers returns its value as the CASE's type, as an INT
                    // branch of a CASE that's a DECIMAL returns a DECIMAL.
                    let is_number = ty.is_any_exact_number() || ty.is_any_float();
                    let cast = |expr: Expr| {
                        if is_number && *expr.ty() != ty {
                            Self::Cast {
                                expr: Box::new(expr),
                                ty: ty.clone(),
                                null_on_failure: false,
                                dialect,
                            }
                        } else {
                            expr
                        }
                    };
                    let branches = branches
                        .into_iter()
                        .map(|CaseWhenBranch { condition, body }| CaseWhenBranch {
                            condition,
                            body: cast(body),
                        })
                        .collect();
                    Ok(Self::CaseWhen {
                        branches,
                        else_expr: Box::new(cast(else_expr)),
                        ty,
                    })
                }
            }
            AstExpr::In {
                lhs,
                rhs: InValue::List(exprs),
                negated,
            } => {
                let mut exprs = exprs.into_iter();
                if let Some(fst) = exprs.next() {
                    let logical_op = if negated {
                        BinaryOperator::And
                    } else {
                        BinaryOperator::Or
                    };

                    let lhs = Self::lower(*lhs, dialect, context)?;
                    let make_comparison = |rhs| -> ReadySetResult<_> {
                        let mut left = Box::new(lhs.clone());
                        let mut right = Box::new(Self::lower(rhs, dialect, context)?);
                        BinaryOperator::Equal.check_row_operands(left.ty(), right.ty())?;
                        BinaryOperator::Equal.check_tsvector_operands(&left, &right)?;

                        // Apply the same type coercions that BinaryOp uses for
                        // Equal, so that e.g. Int vs Numeric gets a Cast node
                        // inserted rather than comparing mismatched types at
                        // eval time.
                        let (left_coerce, right_coerce) = BinaryOperator::Equal
                            .argument_type_coercions(&left, &right, dialect)?;
                        if let Some(ty) = left_coerce {
                            left = Box::new(Self::Cast {
                                expr: left,
                                ty,
                                null_on_failure: false,
                                dialect,
                            });
                        }
                        if let Some(ty) = right_coerce {
                            right = Box::new(Self::Cast {
                                expr: right,
                                ty,
                                null_on_failure: false,
                                dialect,
                            });
                        }

                        let equal = Self::Op {
                            left,
                            op: BinaryOperator::Equal,
                            right,
                            ty: truth_type(dialect),
                        };
                        if negated {
                            Ok(Self::Not {
                                expr: Box::new(equal),
                                ty: truth_type(dialect),
                            })
                        } else {
                            Ok(equal)
                        }
                    };

                    exprs.try_fold(make_comparison(fst)?, |acc, rhs| {
                        Ok(Self::Op {
                            left: Box::new(acc),
                            op: logical_op,
                            right: Box::new(make_comparison(rhs)?),
                            ty: truth_type(dialect),
                        })
                    })
                } else if negated {
                    // x IN () is always false
                    Ok(Self::Literal {
                        val: DfValue::None,
                        ty: truth_type(dialect),
                    })
                } else {
                    // x NOT IN () is always false
                    Ok(Self::Literal {
                        val: DfValue::from(1),
                        ty: truth_type(dialect),
                    })
                }
            }
            expr @ AstExpr::Array(_) => {
                fn find_shape(expr: &AstExpr, out: &mut Vec<usize>) -> ReadySetResult<()> {
                    if let AstExpr::Array(args) = expr {
                        match args {
                            ArrayArguments::List(elems) => {
                                out.push(elems.len());
                                let mut expected_sub: Option<Vec<usize>> = None;
                                for elem in elems {
                                    let mut sub = vec![];
                                    find_shape(elem, &mut sub)?;
                                    match &expected_sub {
                                        None => expected_sub = Some(sub),
                                        Some(exp) if *exp != sub => {
                                            return Err(invalid_query_err!(
                                                "Multidimensional arrays must have sub-arrays \
                                                 with matching dimensions"
                                            ));
                                        }
                                        _ => {}
                                    }
                                }
                                if let Some(sub) = expected_sub {
                                    out.extend(sub);
                                }
                            }
                            ArrayArguments::Subquery(..) => {
                                internal!(
                                    "Array subquery constructor should have been desugared earlier",
                                )
                            }
                        }
                    }
                    Ok(())
                }

                fn flatten<C>(
                    expr: AstExpr,
                    out: &mut Vec<Expr>,
                    dialect: Dialect,
                    context: &C,
                ) -> ReadySetResult<()>
                where
                    C: LowerContext,
                {
                    match expr {
                        AstExpr::Array(args) => match args {
                            ArrayArguments::List(exprs) => {
                                for expr in exprs {
                                    flatten(expr, out, dialect, context)?;
                                }
                            }
                            ArrayArguments::Subquery(..) => {
                                internal!(
                                    "Array subquery constructor should have been desugared earlier",
                                )
                            }
                        },
                        _ => out.push(Expr::lower(expr, dialect, context)?),
                    }
                    Ok(())
                }

                let mut shape = vec![];
                let mut elements = vec![];
                find_shape(&expr, &mut shape)?;
                flatten(expr, &mut elements, dialect, context)?;

                if elements.is_empty() {
                    return Err(invalid_query_err!("cannot determine type of empty array"));
                }

                let mut ty =
                    // Array exprs are only supported for postgresql
                    unify_postgres_types(elements.iter().map(|expr| expr.ty()).collect())?;

                let elem_refs: Vec<&Expr> = elements.iter().collect();
                ty = ty.with_collation(resolve_collation(&elem_refs, dialect));

                for _ in &shape {
                    ty = DfType::Array(Box::new(ty));
                }

                Ok(Self::Array {
                    elements,
                    shape,
                    ty,
                })
            }
            AstExpr::Row { exprs, .. } => {
                let elements = exprs
                    .into_iter()
                    .map(|e| Self::lower(e, dialect, context))
                    .collect::<ReadySetResult<Vec<_>>>()?;
                let ty = DfType::Row(elements.iter().map(|e| e.ty().clone()).collect());
                Ok(Self::Row { elements, ty })
            }
            AstExpr::Exists(_) => unsupported!("EXISTS not currently supported"),
            AstExpr::Variable(_) => unsupported!("Variables not currently supported"),
            AstExpr::ConvertUsing { .. } => {
                unsupported!("CONVERT(x USING charset) not currently supported")
            }
            AstExpr::Between { .. }
            | AstExpr::NestedSelect(_)
            | AstExpr::In { .. }
            | AstExpr::Collate { .. }
            | AstExpr::WindowFunction { .. } => {
                internal!(
                    "Expression should have been desugared earlier: {}",
                    expr.display(dialect.into())
                )
            }
        }
    }

    fn lower_op_any_or_all<C>(
        lhs: AstExpr,
        op: SqlBinaryOperator,
        rhs: AstExpr,
        dialect: Dialect,
        context: &C,
        mut is_all: bool,
    ) -> ReadySetResult<Expr>
    where
        C: LowerContext,
    {
        let mut left = Box::new(Self::lower(lhs, dialect, context)?);
        let mut right = Box::new(Self::lower(rhs, dialect, context)?);
        let (op, negated) = BinaryOperator::from_sql_op(op, dialect, left.ty(), right.ty())?;
        if negated {
            is_all = !is_all
        }

        let right_member_ty = if right.ty().is_array() {
            right.ty().innermost_array_type()
        } else if right.ty().is_unknown() {
            &DfType::Unknown
        } else {
            // localhost/postgres=# select 1 = any(1);
            // ERROR:  42809: op ANY/ALL (array) requires array on right side
            // LINE 1: select 1 = any(1);
            //                  ^
            // LOCATION:  make_scalar_array_op, parse_oper.c:814
            // Time: 0.396 ms
            invalid_query!("op ANY/ALL (array) requires an array on the right-hand side")
        };

        op.check_row_operands(left.ty(), right_member_ty)?;
        op.check_tsvector_operands(&left, &right)?;
        let ty = op.output_type(dialect, left.ty(), right_member_ty)?;
        if !ty.is_bool() {
            // localhost/noria=# select 1 + any('{1,2}');
            // ERROR:  42809: op ANY/ALL (array) requires operator to yield boolean
            // LINE 1: select 1 + any('{1,2}');
            //                  ^
            // LOCATION:  make_scalar_array_op, parse_oper.c:856
            // Time: 0.330 ms
            invalid_query!("op ANY/ALL (array) requires the operator to yield a boolean")
        }

        // ANY/ALL applies the operator between lhs and each array member, so feed a synthetic
        // expr of the member type as the rhs for coercion purposes. A Literal makes it count as
        // a non-column reference in collation-affinity resolution.
        let right_member_expr = Expr::Literal {
            val: DfValue::None,
            ty: right_member_ty.clone(),
        };
        let (left_coerce_target, right_coerce_target) =
            op.argument_type_coercions(&left, &right_member_expr, dialect)?;

        if let Some(ty) = left_coerce_target {
            left = Box::new(Self::Cast {
                expr: left,
                ty,
                null_on_failure: false,
                dialect,
            })
        }
        if let Some(ty) = right_coerce_target {
            right = Box::new(Self::Cast {
                expr: right,
                ty: DfType::Array(Box::new(ty)),

                null_on_failure: false,
                dialect,
            })
        } else if !right.ty().is_array() {
            // Even if we don't need to cast the right member type to a target type, we still need
            // to cast the rhs to an array (but we can make it an array of UNKNOWN,
            // since we can leave the values alone)
            right = Box::new(Self::Cast {
                expr: right,
                ty: DfType::Array(Box::new(
                    right_coerce_target.unwrap_or_else(|| left.ty().clone()),
                )),
                null_on_failure: false,
                dialect,
            });
        }

        let op_node = if is_all {
            Self::OpAll {
                op,
                left,
                right,
                ty,
            }
        } else {
            Self::OpAny {
                op,
                left,
                right,
                ty,
            }
        };

        if negated {
            Ok(Self::Not {
                expr: Box::new(op_node),
                ty: DfType::Bool,
            })
        } else {
            Ok(op_node)
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use pretty_assertions::assert_eq;
    use readyset_data::{Collation, PgEnumMetadata};
    use readyset_sql::ast::{BinaryOperator as AstBinaryOperator, Literal};
    use readyset_sql::Dialect as ParserDialect;
    use readyset_sql_parsing::parse_expr;

    use super::*;

    /// MySQL default text type uses case-insensitive collation.
    const MYSQL_TEXT: DfType = DfType::Text(Collation::Utf8AiCi);

    /// Create a DfValue string with MySQL's default (case-insensitive) collation.
    fn mysql_str(s: &str) -> DfValue {
        DfValue::from_str_and_collation(s, Collation::Utf8AiCi)
    }

    #[derive(Clone)]
    pub(crate) struct TestLowerContext<RC, RT> {
        resolve_column: RC,
        resolve_type: RT,
    }

    impl<RC, RT> LowerContext for TestLowerContext<RC, RT>
    where
        RC: Fn(Column) -> ReadySetResult<(usize, DfType)> + Clone,
        RT: Fn(Relation) -> Option<DfType> + Clone,
    {
        fn resolve_column(&self, col: Column) -> ReadySetResult<(usize, DfType)> {
            (self.resolve_column)(col)
        }

        fn resolve_type(&self, ty: Relation) -> Option<DfType> {
            (self.resolve_type)(ty)
        }
    }

    pub(crate) fn no_op_lower_context() -> impl LowerContext {
        TestLowerContext {
            resolve_column: |_| internal!(),
            resolve_type: |_| None,
        }
    }

    pub(crate) fn resolve_columns<F>(resolve_column: F) -> impl LowerContext
    where
        F: Fn(Column) -> ReadySetResult<(usize, DfType)> + Clone,
    {
        TestLowerContext {
            resolve_column,
            resolve_type: |_| None,
        }
    }

    pub(crate) fn resolve_types<F>(resolve_type: F) -> impl LowerContext
    where
        F: Fn(Relation) -> Option<DfType> + Clone,
    {
        TestLowerContext {
            resolve_column: |_| internal!(),
            resolve_type,
        }
    }

    #[test]
    fn postgresql_text_literaal() {
        // localhost/postgres=# select pg_typeof('abc');
        //  pg_typeof
        // -----------
        //  unknown

        let input = AstExpr::Literal("abc".into());
        let result =
            Expr::lower(input, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context()).unwrap();
        assert_eq!(result.ty(), &DfType::Unknown);
    }

    #[test]
    fn simple_column_reference() {
        let input = AstExpr::Column("t.x".into());
        let result = Expr::lower(
            input,
            Dialect::DEFAULT_MYSQL,
            &resolve_columns(|c| {
                if c == "t.x".into() {
                    Ok((0, DfType::Int))
                } else {
                    internal!("what's this column!?")
                }
            }),
        )
        .unwrap();
        assert_eq!(
            result,
            Expr::Column {
                index: 0,
                ty: DfType::Int
            }
        );
    }

    #[test]
    fn cast_to_custom_type() {
        let input =
            parse_expr(ParserDialect::PostgreSQL, "cast('foo' as something.custom)").unwrap();
        let enum_ty = DfType::from_enum_variants(
            ["foo".into(), "bar".into()],
            Some(PgEnumMetadata {
                name: "custom".into(),
                schema: "something".into(),
                oid: 12345,
                array_oid: 12344,
            }),
        );
        let result = Expr::lower(
            input,
            Dialect::DEFAULT_POSTGRESQL,
            &resolve_types(|ty| {
                if ty.schema == Some("something".into()) && ty.name == "custom" {
                    Some(enum_ty.clone())
                } else {
                    None
                }
            }),
        )
        .unwrap();
        assert_eq!(
            result,
            Expr::Cast {
                expr: Box::new(Expr::Literal {
                    val: "foo".into(),
                    ty: DfType::Unknown
                }),
                ty: enum_ty,
                null_on_failure: false,
                dialect: Dialect::DEFAULT_POSTGRESQL,
            }
        );
    }

    #[test]
    fn cast_with_array_unsupported() {
        use readyset_sql::ast::{CastStyle, SqlType};

        let expr = AstExpr::Cast {
            expr: Box::new(AstExpr::Column("x".into())),
            ty: SqlType::Int(None),
            style: CastStyle::As,
            array: true,
        };

        let result = Expr::lower(expr, Dialect::DEFAULT_MYSQL, &no_op_lower_context());

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("ARRAY"),
            "Error should mention ARRAY: {}",
            err
        );
    }

    #[test]
    fn mysql_cast_to_char_is_variable_length() {
        for (cast, input, expected, ty) in [
            (
                "CAST(t.a AS CHAR(7))",
                " ",
                " ",
                DfType::VarChar(7, Collation::Utf8AiCi),
            ),
            ("CAST(t.a AS CHAR)", "a ", "a ", MYSQL_TEXT),
            (
                "CAST(t.a AS CHAR(3))",
                "abcdef",
                "abc",
                DfType::VarChar(3, Collation::Utf8AiCi),
            ),
        ] {
            let expr = Expr::lower(
                parse_expr(ParserDialect::MySQL, cast).unwrap(),
                Dialect::DEFAULT_MYSQL,
                &resolve_columns(|_| Ok((0, MYSQL_TEXT))),
            )
            .unwrap();
            let result = expr.eval::<DfValue>(&[mysql_str(input)]).unwrap();
            assert_eq!(<&str>::try_from(&result).unwrap(), expected, "{cast}");
            assert_eq!(expr.ty(), &ty, "{cast}");
        }
    }

    #[test]
    fn postgresql_cast_to_zero_length_char_rejected() {
        let lower = |parser, dialect, cast| {
            Expr::lower(
                parse_expr(parser, cast).unwrap(),
                dialect,
                &resolve_columns(|_| Ok((0, DfType::DEFAULT_TEXT))),
            )
        };
        for (cast, message) in [
            (
                "CAST(t.a AS CHAR(0))",
                "length for type char must be at least 1",
            ),
            (
                "CAST(t.a AS VARCHAR(0))",
                "length for type varchar must be at least 1",
            ),
        ] {
            let result = lower(ParserDialect::PostgreSQL, Dialect::DEFAULT_POSTGRESQL, cast);
            assert!(
                matches!(&result, Err(ReadySetError::InvalidQuery(m)) if m.ends_with(message)),
                "{cast}: {result:?}"
            );
        }
        lower(
            ParserDialect::MySQL,
            Dialect::DEFAULT_MYSQL,
            "CAST(t.a AS CHAR(0))",
        )
        .unwrap();
    }

    #[test]
    fn call_coalesce() {
        let input = AstExpr::Call(FunctionExpr::Coalesce(vec![
            AstExpr::Column("t.x".into()),
            AstExpr::Literal(2.into()),
        ]));

        let result = Expr::lower(
            input,
            Dialect::DEFAULT_MYSQL,
            &resolve_columns(|c| {
                if c == "t.x".into() {
                    Ok((0, DfType::Int))
                } else {
                    internal!("what's this column!?")
                }
            }),
        )
        .unwrap();

        assert_eq!(
            result,
            Expr::Call {
                func: Box::new(BuiltinFunction::Coalesce(
                    Expr::Column {
                        index: 0,
                        ty: DfType::Int
                    },
                    vec![Expr::Literal {
                        val: 2.into(),
                        ty: DfType::BigInt
                    }]
                )),
                ty: DfType::Int
            }
        );
    }

    /// MySQL's CONVERT_TZ returns a DATETIME whatever the type of its argument, with the
    /// argument's subsecond digits, or 6 for a string column.
    #[test]
    fn call_convert_tz_is_a_datetime() {
        let datetime = |subsecond_digits| DfType::DateTime { subsecond_digits };
        let timestamp = |subsecond_digits| DfType::Timestamp { subsecond_digits };
        let time = |subsecond_digits| DfType::Time { subsecond_digits };
        for (column, subsecond_digits) in [
            (DfType::Date, 0),
            (datetime(3), 3),
            (timestamp(2), 2),
            (time(0), 0),
            (DfType::DEFAULT_TEXT, 6),
            (DfType::Int, 0),
        ] {
            let input =
                parse_expr(ParserDialect::MySQL, "convert_tz(t.x, '+00:00', '+05:30')").unwrap();
            let expr = Expr::lower(
                input,
                Dialect::DEFAULT_MYSQL,
                &resolve_columns(|_| Ok((0, column.clone()))),
            )
            .unwrap();
            assert_eq!(expr.ty(), &datetime(subsecond_digits), "{column:?}");
        }
        // A string literal keeps the subsecond digits it spells out, at most 6, as in MySQL.
        for (literal, subsecond_digits) in [
            ("'2004-01-01 12:00:00'", 0),
            ("'2004-01-01 12:00:00.123'", 3),
            ("'2004-01-01 12:00:00.100'", 3),
            ("'2004-01-01 12:00:00.1234567'", 6),
            ("'2004-01-01T12:00:00.5'", 1),
            ("'20040101120000.25'", 2),
            ("'  2004-01-01 12:00:00.12  '", 2),
            ("'2004.01.01 12:00:00'", 0),
            ("'2004-01-01'", 0),
            ("null", 0),
        ] {
            let input = parse_expr(
                ParserDialect::MySQL,
                format!("convert_tz({literal}, '+00:00', '+05:30')"),
            )
            .unwrap();
            let expr = Expr::lower(input, Dialect::DEFAULT_MYSQL, &no_op_lower_context()).unwrap();
            assert_eq!(expr.ty(), &datetime(subsecond_digits), "{literal}");
        }
    }

    #[test]
    fn mysql_expression_reads_a_char_without_its_padding() {
        let context = resolve_columns(|_| Ok((0, DfType::Char(10, Collation::Utf8AiCi))));
        for (sql, expected) in [
            ("length(t.x)", DfValue::from(3)),
            ("char_length(t.x)", DfValue::from(3)),
            ("json_quote(t.x)", DfValue::from("\"abc\"")),
            ("t.x = 'abc'", DfValue::from(true)),
        ] {
            let input = parse_expr(ParserDialect::MySQL, sql).unwrap();
            let expr = Expr::lower(input, Dialect::DEFAULT_MYSQL, &context).unwrap();
            assert_eq!(
                expr.eval::<DfValue>(&["abc       ".into()]).unwrap(),
                expected,
                "{sql}"
            );
        }
    }

    #[test]
    fn mysql_unpadded_char_column_keeps_its_collation_against_a_literal() {
        let context = resolve_columns(|_| Ok((0, DfType::Char(3, Collation::Latin1SwedishCi))));
        let input = parse_expr(ParserDialect::MySQL, "concat(t.x, 'a')").unwrap();
        let expr = Expr::lower(input, Dialect::DEFAULT_MYSQL, &context).unwrap();
        assert_eq!(*expr.ty(), DfType::Text(Collation::Latin1SwedishCi));
    }

    #[test]
    fn call_concat_with_texts() {
        let input = parse_expr(ParserDialect::MySQL, "concat('My', 'SQ', 'L')").unwrap();
        let res = Expr::lower(input, Dialect::DEFAULT_MYSQL, &no_op_lower_context()).unwrap();
        assert_eq!(
            res,
            Expr::Call {
                func: Box::new(BuiltinFunction::Concat(
                    Expr::Literal {
                        val: mysql_str("My"),
                        ty: MYSQL_TEXT,
                    },
                    vec![
                        Expr::Literal {
                            val: mysql_str("SQ"),
                            ty: MYSQL_TEXT,
                        },
                        Expr::Literal {
                            val: mysql_str("L"),
                            ty: MYSQL_TEXT,
                        },
                    ],
                )),
                ty: MYSQL_TEXT,
            }
        );
    }

    #[test]
    fn postgres_concat_keeps_a_char_arguments_padding() {
        let context = resolve_columns(|_| Ok((0, DfType::Char(3, Collation::Utf8))));
        for (sql, expected) in [
            ("concat(t.x, '|')", "ch |"),
            ("concat_ws(',', t.x, '|')", "ch ,|"),
            ("concat(t.x::text, '|')", "ch|"),
            // The separator is text, so a char separator loses its padding.
            ("concat_ws(t.x, 'a', 'b')", "achb"),
        ] {
            let input = parse_expr(ParserDialect::PostgreSQL, sql).unwrap();
            let expr = Expr::lower(input, Dialect::DEFAULT_POSTGRESQL, &context).unwrap();
            assert_eq!(
                expr.eval::<DfValue>(&["ch ".into()]).unwrap(),
                DfValue::from(expected),
                "{sql}"
            );
        }
    }

    #[test]
    fn substring_from_for() {
        let input = parse_expr(ParserDialect::MySQL, "substr(col from 1 for 7)").unwrap();
        let res = Expr::lower(
            input,
            Dialect::DEFAULT_MYSQL,
            &resolve_columns(|c| {
                if c == "col".into() {
                    Ok((0, DfType::Text(Collation::Utf8Ci)))
                } else {
                    internal!()
                }
            }),
        )
        .unwrap();
        assert_eq!(
            res,
            Expr::Call {
                func: Box::new(BuiltinFunction::Substring(
                    Expr::Column {
                        index: 0,
                        ty: DfType::Text(Collation::Utf8Ci)
                    },
                    Some(Expr::Literal {
                        val: 1.into(),
                        ty: DfType::BigInt
                    }),
                    Some(Expr::Literal {
                        val: 7.into(),
                        ty: DfType::BigInt
                    })
                )),
                ty: DfType::Text(Collation::Utf8Ci)
            }
        )
    }

    #[test]
    fn substr_regular() {
        let input = parse_expr(ParserDialect::MySQL, "substr('abcdefghi', 1, 7)").unwrap();
        let res = Expr::lower(input, Dialect::DEFAULT_MYSQL, &no_op_lower_context()).unwrap();
        assert_eq!(
            res,
            Expr::Call {
                func: Box::new(BuiltinFunction::Substring(
                    Expr::Literal {
                        val: mysql_str("abcdefghi"),
                        ty: MYSQL_TEXT
                    },
                    Some(Expr::Literal {
                        val: 1.into(),
                        ty: DfType::BigInt
                    }),
                    Some(Expr::Literal {
                        val: 7.into(),
                        ty: DfType::BigInt
                    }),
                )),
                ty: MYSQL_TEXT
            }
        )
    }

    #[test]
    fn substring_regular() {
        let input = parse_expr(ParserDialect::MySQL, "substring('abcdefghi', 1, 7)").unwrap();
        let res = Expr::lower(input, Dialect::DEFAULT_MYSQL, &no_op_lower_context()).unwrap();
        assert_eq!(
            res,
            Expr::Call {
                func: Box::new(BuiltinFunction::Substring(
                    Expr::Literal {
                        val: mysql_str("abcdefghi"),
                        ty: MYSQL_TEXT
                    },
                    Some(Expr::Literal {
                        val: 1.into(),
                        ty: DfType::BigInt
                    }),
                    Some(Expr::Literal {
                        val: 7.into(),
                        ty: DfType::BigInt
                    }),
                )),
                ty: MYSQL_TEXT
            }
        )
    }

    #[test]
    fn substring_without_string_arg() {
        let input = parse_expr(ParserDialect::MySQL, "substring(123 from 2)").unwrap();
        let res = Expr::lower(input, Dialect::DEFAULT_MYSQL, &no_op_lower_context()).unwrap();
        assert_eq!(res.ty(), &DfType::DEFAULT_TEXT);
    }

    #[test]
    fn mysql_decimal_arithmetic_sizes_an_integer_by_its_type() {
        // The types MySQL 8.4 gives a DECIMAL(2,1) with a column of each integer type.
        let decimal = DfType::Numeric { prec: 2, scale: 1 };
        for (left, op, right, prec, scale) in [
            (&decimal, BinaryOperator::Add, &DfType::TinyInt, 5, 1),
            (&decimal, BinaryOperator::Add, &DfType::Int, 12, 1),
            (&decimal, BinaryOperator::Subtract, &DfType::BigInt, 21, 1),
            (&decimal, BinaryOperator::Multiply, &DfType::Int, 12, 1),
            (&DfType::Int, BinaryOperator::Divide, &decimal, 15, 4),
            (&decimal, BinaryOperator::Divide, &DfType::Int, 6, 5),
            (&DfType::Int, BinaryOperator::Modulo, &decimal, 10, 1),
        ] {
            assert_eq!(
                op.output_type(Dialect::DEFAULT_MYSQL, left, right).unwrap(),
                DfType::Numeric { prec, scale },
                "{left} {op:?} {right}"
            );
        }
    }

    #[test]
    fn case_when_then() {
        fn get_case_result_type(stmt: &str) -> ReadySetResult<Expr> {
            let input = parse_expr(ParserDialect::MySQL, stmt).unwrap();
            Expr::lower(input, Dialect::DEFAULT_MYSQL, &no_op_lower_context())
        }

        // 1st THEN is NULL and ELSE is missing
        assert_eq!(
            get_case_result_type("case when 1=1 then NULL when 2=2 then 'BCD' end")
                .unwrap()
                .ty(),
            &MYSQL_TEXT
        );
        // 1st THEN is NULL and ELSE is NULL
        assert_eq!(
            get_case_result_type("case when 1=1 then NULL when 2=2 then 'BCD' else NULL end")
                .unwrap()
                .ty(),
            &MYSQL_TEXT
        );
        // The THEN(s) are not NULL and ELSE is missing
        // MySQL types this as a DECIMAL.
        assert!(matches!(
            get_case_result_type("case when 1=1 then 2 else 2.5 end")
                .unwrap()
                .ty(),
            DfType::Numeric { .. }
        ));
        // The THEN(s) are not NULL and ELSE is explicit NULL
        assert_eq!(
            get_case_result_type(
                "case when 1=1 then '01:01:01'::time  when 2=2 then '2024-01-01 12:30:30'::timestamp else NULL end"
            )
                .unwrap()
                .ty(),
            &DfType::Timestamp {
                subsecond_digits: 0
            }
        );
        // A middle THEN is NULL and ELSE is not NULL
        assert_eq!(
            get_case_result_type("case when 1=1 then 2 when 2=2 then NULL else 5 end")
                .unwrap()
                .ty(),
            &DfType::BigInt
        );
        // All-unknown branches resolve to text in the dialect's default collation.
        assert_eq!(
            get_case_result_type("case when 1=1 then NULL end")
                .unwrap()
                .ty(),
            &MYSQL_TEXT
        );
        // Incompatible THEN expressions — falls back to text in the dialect default.
        assert_eq!(
            get_case_result_type("case when 1=1 then 2 when 2=2 then 'ABC' end")
                .unwrap()
                .ty(),
            &MYSQL_TEXT
        );
        // Incompatible THEN and ELSE expressions — same fallback.
        assert_eq!(
            get_case_result_type("case when 1=1 then 2 else 'ABC' end")
                .unwrap()
                .ty(),
            &MYSQL_TEXT
        );

        // PostgreSQL: all-string-literal CASE branches resolve to text without
        // requiring explicit ::text casts
        fn get_case_result_type_pg(stmt: &str) -> ReadySetResult<Expr> {
            let input = parse_expr(ParserDialect::PostgreSQL, stmt).unwrap();
            Expr::lower(input, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context())
        }
        assert_eq!(
            get_case_result_type_pg(
                "case when 1=1 then '$0 - $15' when 2=2 then '$15 - $25' else '$50+' end"
            )
            .unwrap()
            .ty(),
            &DfType::DEFAULT_TEXT
        );
    }

    #[test]
    fn greatest_inferred_type() {
        use Literal::Null;

        #[track_caller]
        fn infers_type(args: Vec<Literal>, dialect: Dialect, expected_ty: DfType) {
            let input = AstExpr::Call(FunctionExpr::Greatest(
                args.into_iter().map(AstExpr::Literal).collect(),
            ));
            let result = Expr::lower(input, dialect, &no_op_lower_context()).unwrap();
            assert_eq!(result.ty(), &expected_ty);
        }

        infers_type(
            vec![Null, Null],
            Dialect::DEFAULT_POSTGRESQL,
            DfType::DEFAULT_TEXT,
        );

        infers_type(
            vec!["123".into(), 23.into()],
            Dialect::DEFAULT_POSTGRESQL,
            DfType::Int,
        );

        infers_type(
            vec!["123".into(), "456".into()],
            Dialect::DEFAULT_POSTGRESQL,
            DfType::DEFAULT_TEXT,
        );

        infers_type(
            vec!["123".into(), "456".into()],
            Dialect::DEFAULT_POSTGRESQL,
            DfType::DEFAULT_TEXT,
        );

        infers_type(
            vec!["123".into(), Literal::Number("1.23".into())],
            Dialect::DEFAULT_POSTGRESQL,
            DfType::DEFAULT_NUMERIC,
        );

        infers_type(
            vec![Null, 23.into()],
            Dialect::DEFAULT_MYSQL,
            DfType::BigInt,
        );
        infers_type(vec![Null, Null], Dialect::DEFAULT_MYSQL, DfType::Binary(0));

        infers_type(
            vec!["123".into(), Literal::Number("1.23".into())],
            Dialect::DEFAULT_MYSQL,
            MYSQL_TEXT,
        );

        // TODO(ENG-1911)
        // infers_type(
        //     vec![
        //         123.into(),
        //         Literal::Float(Float {
        //             value: 1.23,
        //             precision: 2,
        //         }),
        //     ],
        //     MySQL,
        //     DfType::Numeric { prec: 5, scale: 2 },
        // );
    }

    /// PostgreSQL integer literal type narrowing at i32 boundaries.
    #[test]
    fn pg_integer_literal_boundary_types() {
        fn literal_type(val: i64) -> DfType {
            let lit = AstExpr::Literal(Literal::Integer(val));
            let expr =
                Expr::lower(lit, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context()).unwrap();
            expr.ty().clone()
        }

        assert_eq!(literal_type(0), DfType::Int);
        assert_eq!(literal_type(i64::from(i32::MAX)), DfType::Int);
        assert_eq!(literal_type(i64::from(i32::MAX) + 1), DfType::BigInt);
        assert_eq!(literal_type(i64::from(i32::MIN)), DfType::Int);
        assert_eq!(literal_type(i64::from(i32::MIN) - 1), DfType::BigInt);
    }

    #[test]
    fn greatest_compare_as() {
        use Literal::Null;

        #[track_caller]
        fn compares_as(args: Vec<Literal>, dialect: Dialect, expected_ty: DfType) {
            let input = AstExpr::Call(FunctionExpr::Greatest(
                args.into_iter().map(AstExpr::Literal).collect(),
            ));
            let result = Expr::lower(input, dialect, &no_op_lower_context()).unwrap();
            let compare_as = match result {
                Expr::Call { func, .. } => match *func {
                    BuiltinFunction::Greatest { compare_as, .. } => compare_as,
                    _ => panic!("Wrong function"),
                },
                _ => panic!("Not a function call"),
            };
            assert_eq!(compare_as, expected_ty);
        }

        compares_as(
            vec![Null, Null],
            Dialect::DEFAULT_POSTGRESQL,
            DfType::DEFAULT_TEXT,
        );
        compares_as(vec![Null, Null], Dialect::DEFAULT_MYSQL, DfType::Unknown);
        compares_as(
            vec![Null, "a".into(), "b".into()],
            Dialect::DEFAULT_MYSQL,
            DfType::Unknown,
        );
        compares_as(
            vec![Null, "a".into(), "b".into()],
            Dialect::DEFAULT_POSTGRESQL,
            DfType::DEFAULT_TEXT,
        );
        compares_as(
            vec![12u64.into(), (-123).into()],
            Dialect::DEFAULT_MYSQL,
            DfType::BigInt,
        );
        // TODO(ENG-1909)
        // compares_as(vec![12u64.into(), (-123).into()], Dialect::DEFAULT_POSTGRESQL,
        // DfType::Int);
        compares_as(
            vec![12u64.into(), "123".into()],
            Dialect::DEFAULT_MYSQL,
            MYSQL_TEXT,
        );
        compares_as(
            vec!["A".into(), "b".into(), 1.into()],
            Dialect::DEFAULT_MYSQL,
            MYSQL_TEXT,
        );
    }

    #[test]
    fn values_column_type_follows_the_database() {
        use readyset_sql_parsing::{parse_expr_with_config, ParsingPreset};
        let column_type = |parser: ParserDialect, dialect: Dialect, sql: &[&str]| {
            let lits: Vec<Literal> = sql
                .iter()
                .map(|sql| {
                    match parse_expr_with_config(ParsingPreset::OnlySqlparser, parser, sql) {
                        Ok(AstExpr::Literal(lit)) => lit,
                        expr => panic!("{sql} is not a literal: {expr:?}"),
                    }
                })
                .collect();
            let values: Vec<DfValue> = lits
                .iter()
                .map(|lit| lit.try_into_dialect(dialect.into()).unwrap())
                .collect();
            let types: Vec<DfType> = lits
                .iter()
                .zip(&values)
                .map(|(lit, val)| literal_type(lit, val, dialect))
                .collect();
            values_column_type(&values.iter().collect::<Vec<_>>(), &types, dialect)
        };
        let mysql = |sql: &[&str]| column_type(ParserDialect::MySQL, Dialect::DEFAULT_MYSQL, sql);
        let decimal = |prec, scale| DfType::Numeric { prec, scale };
        let varchar = |len| DfType::VarChar(len, Collation::Utf8AiCi);
        let long = format!("'{}'", "a".repeat(513));
        // What MySQL 8.0, 8.4 and 9.7 give each column of `CREATE TABLE t AS SELECT * FROM
        // (VALUES ...)`.
        for (sql, ty) in [
            (["30", "2.5"], decimal(3, 1)),
            (["-30", "2.5"], decimal(3, 1)),
            (["18446744073709551615", "1.5"], decimal(21, 1)),
            (["18446744073709551615", "30"], decimal(20, 0)),
            (["18446744073709551615", "NULL"], DfType::UnsignedBigInt),
            (["TRUE", "30"], DfType::BigInt),
            (["30", "1e0"], DfType::Double),
            (["1", "'2'"], varchar(2)),
            (["2.5", "'x'"], varchar(4)),
            (["'x'", "'éé'"], varchar(2)),
            ([long.as_str(), "'x'"], DfType::Text(Collation::Utf8AiCi)),
            (["X'61'", "1"], DfType::VarBinary(2)),
            (["X'61'", "'x'"], DfType::VarBinary(4)),
            (["NULL", "NULL"], DfType::Unknown),
        ] {
            assert_eq!(mysql(&sql).unwrap(), ty, "{sql:?}");
        }
        mysql(&["b'1'", "NULL"]).unwrap_err();
        mysql(&["X'61'", "1e0"]).unwrap_err();
        mysql(&["1e0", "'y'"]).unwrap_err();
        let postgres = |sql: &[&str]| {
            column_type(ParserDialect::PostgreSQL, Dialect::DEFAULT_POSTGRESQL, sql).unwrap()
        };
        assert_eq!(postgres(&["30", "2.5"]), DfType::DEFAULT_NUMERIC);
        assert_eq!(postgres(&["'2'", "30"]), DfType::Int);
        assert_eq!(postgres(&["'a'", "'b'"]), DfType::DEFAULT_TEXT);
    }

    #[test]
    fn eq_returns_a_bigint_in_mysql_and_a_bool_in_postgres() {
        for (parser_dialect, dialect, ty) in [
            (ParserDialect::MySQL, Dialect::DEFAULT_MYSQL, DfType::BigInt),
            (
                ParserDialect::PostgreSQL,
                Dialect::DEFAULT_POSTGRESQL,
                DfType::Bool,
            ),
        ] {
            let input = parse_expr(parser_dialect, "x = 1").unwrap();
            let result = Expr::lower(
                input,
                dialect,
                &resolve_columns(|c| {
                    if c.name == "x" {
                        Ok((0, DfType::DEFAULT_TEXT))
                    } else {
                        internal!("what's this column?")
                    }
                }),
            )
            .unwrap();
            assert_eq!(*result.ty(), ty);
        }
    }

    #[test]
    fn lowered_json_op_expr_types() {
        for op in [
            AstBinaryOperator::QuestionMark,
            AstBinaryOperator::QuestionMarkPipe,
            AstBinaryOperator::QuestionMarkAnd,
        ] {
            let input = AstExpr::BinaryOp {
                lhs: Box::new(AstExpr::Literal("{\"abc\": 42}".into())),
                op,
                rhs: Box::new(AstExpr::Literal("abc".into())),
            };
            let result =
                Expr::lower(input, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context()).unwrap();
            assert_eq!(*result.ty(), DfType::Bool);
        }
    }

    #[test]
    fn array_expr() {
        let expr = parse_expr(
            ParserDialect::PostgreSQL,
            "ARRAY[[1, '2'::int], array[3, 4]]",
        )
        .unwrap();
        let result =
            Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context()).unwrap();
        assert_eq!(
            result,
            Expr::Array {
                elements: vec![
                    Expr::Literal {
                        val: 1u32.into(),
                        ty: DfType::Int
                    },
                    Expr::Cast {
                        expr: Box::new(Expr::Literal {
                            val: "2".into(),
                            ty: DfType::Unknown
                        }),
                        ty: DfType::Int,
                        null_on_failure: false,
                        dialect: Dialect::DEFAULT_POSTGRESQL,
                    },
                    Expr::Literal {
                        val: 3u32.into(),
                        ty: DfType::Int
                    },
                    Expr::Literal {
                        val: 4u32.into(),
                        ty: DfType::Int
                    }
                ],
                shape: vec![2, 2],
                ty: DfType::Array(Box::new(DfType::Array(Box::new(DfType::Int))))
            }
        )
    }

    #[test]
    fn op_some_to_any() {
        let expr = parse_expr(ParserDialect::PostgreSQL, "1 = ANY ('{1,2}')").unwrap();
        let result =
            Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context()).unwrap();
        assert_eq!(
            result,
            Expr::OpAny {
                op: BinaryOperator::Equal,
                left: Box::new(Expr::Literal {
                    val: 1u64.into(),
                    ty: DfType::Int
                }),
                right: Box::new(Expr::Cast {
                    expr: Box::new(Expr::Literal {
                        val: "{1,2}".into(),
                        ty: DfType::Unknown
                    }),
                    ty: DfType::Array(Box::new(DfType::Int)),
                    null_on_failure: false,
                    dialect: Dialect::DEFAULT_POSTGRESQL,
                }),
                ty: DfType::Bool
            }
        );
    }

    #[test]
    fn op_all() {
        let expr = parse_expr(ParserDialect::PostgreSQL, "1 = ALL ('{1,1}')").unwrap();
        let result =
            Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context()).unwrap();
        assert_eq!(
            result,
            Expr::OpAll {
                op: BinaryOperator::Equal,
                left: Box::new(Expr::Literal {
                    val: 1u64.into(),
                    ty: DfType::Int
                }),
                right: Box::new(Expr::Cast {
                    expr: Box::new(Expr::Literal {
                        val: "{1,1}".into(),
                        ty: DfType::Unknown
                    }),
                    ty: DfType::Array(Box::new(DfType::Int)),
                    null_on_failure: false,
                    dialect: Dialect::DEFAULT_POSTGRESQL,
                }),
                ty: DfType::Bool
            }
        );
    }

    #[test]
    fn array_to_string() {
        let expr = parse_expr(
            ParserDialect::PostgreSQL,
            "array_to_string(ARRAY[1], ',', '*')",
        )
        .unwrap();
        let result =
            Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context()).unwrap();
        assert_eq!(
            result,
            Expr::Call {
                func: Box::new(BuiltinFunction::ArrayToString(
                    Expr::Array {
                        elements: vec![Expr::Literal {
                            val: 1u64.into(),
                            ty: DfType::Int,
                        }],
                        shape: vec![1],
                        ty: DfType::Array(Box::new(DfType::Int))
                    },
                    Expr::Cast {
                        expr: Box::new(Expr::Literal {
                            val: ",".into(),
                            ty: DfType::Unknown,
                        }),
                        ty: DfType::DEFAULT_TEXT,
                        null_on_failure: false,
                        dialect: Dialect::DEFAULT_POSTGRESQL,
                    },
                    Some(Expr::Cast {
                        expr: Box::new(Expr::Literal {
                            val: "*".into(),
                            ty: DfType::Unknown,
                        }),
                        ty: DfType::DEFAULT_TEXT,
                        null_on_failure: false,
                        dialect: Dialect::DEFAULT_POSTGRESQL,
                    }),
                )),
                ty: DfType::DEFAULT_TEXT
            }
        );
    }

    #[test]
    fn udf_schema_qualified_unsupported() {
        let input = AstExpr::Call(FunctionExpr::Udf {
            schema: Some("myschema".into()),
            name: "myfunc".into(),
            arguments: vec![AstExpr::Literal(1.into()), AstExpr::Literal(2.into())],
        });
        let result = Expr::lower(input, Dialect::DEFAULT_MYSQL, &no_op_lower_context());
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("User-defined function call"),
            "Expected unsupported UDF error, got: {err}"
        );
        assert!(
            err.to_string().contains("myschema.myfunc"),
            "Expected error to contain function name, got: {err}"
        );
    }

    #[test]
    fn udf_unqualified_unsupported() {
        let input = AstExpr::Call(FunctionExpr::Udf {
            schema: None,
            name: "my_custom_function".into(),
            arguments: vec![AstExpr::Literal(1.into())],
        });
        let result = Expr::lower(input, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context());
        assert!(result.is_err(), "Expected UDF to be rejected");
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("User-defined function call"),
            "Expected unsupported UDF error, got: {err}"
        );
        assert!(
            err.to_string().contains("my_custom_function"),
            "Expected error to contain function name, got: {err}"
        );
    }

    mod binary_operator {
        use pretty_assertions::assert_eq;

        use super::*;

        #[test]
        fn json_subtract_lowering() {
            assert_eq!(
                BinaryOperator::from_sql_op(
                    SqlBinaryOperator::Subtract,
                    Dialect::DEFAULT_POSTGRESQL,
                    &DfType::Jsonb,
                    &DfType::Int
                )
                .unwrap(),
                (BinaryOperator::JsonSubtract, false)
            );
        }

        mod output_type {
            use pretty_assertions::assert_eq;

            use super::*;

            #[track_caller]
            fn test_json_extract(op: BinaryOperator, left_type: DfType, output_type: DfType) {
                assert_eq!(
                    op.output_type(
                        Dialect::DEFAULT_POSTGRESQL,
                        &left_type,
                        &DfType::DEFAULT_TEXT
                    )
                    .unwrap(),
                    output_type
                );
            }

            #[track_caller]
            fn test_json_key_path_extract(
                op: BinaryOperator,
                left_type: DfType,
                output_type: DfType,
            ) {
                assert_eq!(
                    op.output_type(
                        Dialect::DEFAULT_POSTGRESQL,
                        &left_type,
                        &DfType::Array(Box::new(DfType::DEFAULT_TEXT))
                    )
                    .unwrap(),
                    output_type
                );
            }

            #[test]
            fn json_path_extract() {
                test_json_extract(BinaryOperator::JsonPathExtract, DfType::Json, DfType::Json);
            }

            #[test]
            fn json_path_extract_unquote() {
                test_json_extract(
                    BinaryOperator::JsonPathExtractUnquote,
                    DfType::Json,
                    DfType::DEFAULT_TEXT,
                );
            }

            #[test]
            fn json_key_extract() {
                test_json_extract(BinaryOperator::JsonKeyExtract, DfType::Json, DfType::Json);
                test_json_extract(BinaryOperator::JsonKeyExtract, DfType::Jsonb, DfType::Jsonb);
            }

            #[test]
            fn json_key_extract_text() {
                test_json_extract(
                    BinaryOperator::JsonKeyExtractText,
                    DfType::Json,
                    DfType::DEFAULT_TEXT,
                );
                test_json_extract(
                    BinaryOperator::JsonKeyExtractText,
                    DfType::Jsonb,
                    DfType::DEFAULT_TEXT,
                );
            }

            #[test]
            fn json_key_path_extract() {
                test_json_key_path_extract(
                    BinaryOperator::JsonKeyPathExtract,
                    DfType::Json,
                    DfType::Json,
                );
                test_json_key_path_extract(
                    BinaryOperator::JsonKeyPathExtract,
                    DfType::Jsonb,
                    DfType::Jsonb,
                );
            }

            #[test]
            fn json_key_path_extract_text() {
                test_json_key_path_extract(
                    BinaryOperator::JsonKeyPathExtractText,
                    DfType::Json,
                    DfType::DEFAULT_TEXT,
                );
                test_json_key_path_extract(
                    BinaryOperator::JsonKeyPathExtractText,
                    DfType::Jsonb,
                    DfType::DEFAULT_TEXT,
                );
            }
        }
    }

    mod array_comparison_coercions {
        use pretty_assertions::assert_eq;

        use super::*;

        fn int_array_type() -> DfType {
            DfType::Array(Box::new(DfType::Int))
        }

        fn lit_expr(ty: DfType) -> Expr {
            Expr::Literal {
                val: DfValue::None,
                ty,
            }
        }

        #[test]
        fn equal_coerces_right_text_to_array() {
            let (left, right) = BinaryOperator::Equal
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(DfType::DEFAULT_TEXT),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(int_array_type()));
        }

        #[test]
        fn equal_coerces_left_text_to_array() {
            let (left, right) = BinaryOperator::Equal
                .argument_type_coercions(
                    &lit_expr(DfType::DEFAULT_TEXT),
                    &lit_expr(int_array_type()),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, Some(int_array_type()));
            assert_eq!(right, None);
        }

        #[test]
        fn greater_coerces_right_text_to_array() {
            let (left, right) = BinaryOperator::Greater
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(DfType::DEFAULT_TEXT),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(int_array_type()));
        }

        #[test]
        fn less_coerces_left_text_to_array() {
            let (left, right) = BinaryOperator::Less
                .argument_type_coercions(
                    &lit_expr(DfType::DEFAULT_TEXT),
                    &lit_expr(int_array_type()),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, Some(int_array_type()));
            assert_eq!(right, None);
        }

        #[test]
        fn no_coercion_when_both_arrays() {
            let (left, right) = BinaryOperator::Greater
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(int_array_type()),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, None);
        }

        #[test]
        fn greater_coerces_right_unknown_to_array() {
            let (left, right) = BinaryOperator::Greater
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(DfType::Unknown),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(int_array_type()));
        }

        #[test]
        fn equal_coerces_right_unknown_to_array() {
            let (left, right) = BinaryOperator::Equal
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(DfType::Unknown),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(int_array_type()));
        }

        #[test]
        fn less_coerces_right_unknown_to_array() {
            let (left, right) = BinaryOperator::Less
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(DfType::Unknown),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(int_array_type()));
        }

        #[test]
        fn greater_or_equal_coerces_left_text_to_array() {
            let (left, right) = BinaryOperator::GreaterOrEqual
                .argument_type_coercions(
                    &lit_expr(DfType::DEFAULT_TEXT),
                    &lit_expr(int_array_type()),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, Some(int_array_type()));
            assert_eq!(right, None);
        }

        #[test]
        fn less_or_equal_coerces_right_text_to_array() {
            let (left, right) = BinaryOperator::LessOrEqual
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(DfType::DEFAULT_TEXT),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(int_array_type()));
        }

        #[test]
        fn is_coerces_arrays_like_equal() {
            // `IS [NOT] DISTINCT FROM` lowers onto `Is`, and PostgreSQL reconciles an array
            // against a bare literal there just as it does for `=`:
            // `'{1,2}'::int[] IS DISTINCT FROM '{1,2}'` is false. A NULL right operand coerces to
            // itself, so `IS NULL` is unaffected by this.
            let (left, right) = BinaryOperator::Is
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(DfType::DEFAULT_TEXT),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(int_array_type()));
        }

        #[test]
        fn equal_non_array_falls_through_to_coerce_right() {
            // For non-array Equal on PostgreSQL, right is coerced to left's type
            let (left, right) = BinaryOperator::Equal
                .argument_type_coercions(
                    &lit_expr(DfType::Int),
                    &lit_expr(DfType::Unknown),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(DfType::Int));
        }

        #[test]
        fn greater_non_array_returns_no_coercion() {
            // For non-array Greater on PostgreSQL, no coercion
            let (left, right) = BinaryOperator::Greater
                .argument_type_coercions(
                    &lit_expr(DfType::Int),
                    &lit_expr(DfType::Unknown),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, None);
        }

        #[test]
        fn array_contains_coerces_right_text_to_array() {
            let (left, right) = BinaryOperator::ArrayContains
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(DfType::DEFAULT_TEXT),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(int_array_type()));
        }

        #[test]
        fn array_contained_in_coerces_left_text_to_array() {
            let (left, right) = BinaryOperator::ArrayContainedIn
                .argument_type_coercions(
                    &lit_expr(DfType::DEFAULT_TEXT),
                    &lit_expr(int_array_type()),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, Some(int_array_type()));
            assert_eq!(right, None);
        }

        #[test]
        fn array_concat_coerces_right_text_to_array() {
            let (left, right) = BinaryOperator::ArrayConcat
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(DfType::DEFAULT_TEXT),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(int_array_type()));
        }

        #[test]
        fn array_contains_no_coercion_when_both_arrays() {
            let (left, right) = BinaryOperator::ArrayContains
                .argument_type_coercions(
                    &lit_expr(int_array_type()),
                    &lit_expr(int_array_type()),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, None);
        }
    }

    /// A row compares only with another row of the same arity, and only under a comparison,
    /// whichever construct carries the comparison.
    #[test]
    fn row_operands_upstream_rejects_are_refused() {
        let lower = |dialect: Dialect, sql: &str| {
            let parser = match dialect.engine() {
                SqlEngine::MySQL => ParserDialect::MySQL,
                SqlEngine::PostgreSQL => ParserDialect::PostgreSQL,
            };
            Expr::lower(
                parse_expr(parser, sql).unwrap(),
                dialect,
                &no_op_lower_context(),
            )
        };
        for (dialect, sql) in [
            (Dialect::DEFAULT_MYSQL, "(1, 2) + (3, 4)"),
            (Dialect::DEFAULT_MYSQL, "(1, 2) < (3, 4, 5)"),
            (Dialect::DEFAULT_MYSQL, "(1, 2) = 1"),
            (Dialect::DEFAULT_MYSQL, "1 = (1, 2)"),
            (Dialect::DEFAULT_MYSQL, "(1, 2) IN ((1, 2), (3, 4, 5))"),
            (Dialect::DEFAULT_MYSQL, "(1, 2) IN (1, 2)"),
            (Dialect::DEFAULT_POSTGRESQL, "(1, 2) = ANY ('{1,2}')"),
        ] {
            let error = lower(dialect, sql).unwrap_err();
            assert!(error.is_unsupported(), "{sql}: {error}");
        }
        for sql in ["(1, 2) = (3, 4)", "(1, 2) IN ((1, 2), (3, 4))"] {
            lower(Dialect::DEFAULT_MYSQL, sql).unwrap();
        }
    }

    /// CONVERT_TZ is a MySQL function, so PostgreSQL has no built-in by that name.
    #[test]
    fn call_convert_tz_lowers_only_in_mysql() {
        let sql = "convert_tz('2020-01-01 10:00:00', '+00:00', '+05:30')";
        let lower = |parser, dialect| {
            Expr::lower(
                parse_expr(parser, sql).unwrap(),
                dialect,
                &no_op_lower_context(),
            )
        };
        let error = lower(ParserDialect::PostgreSQL, Dialect::DEFAULT_POSTGRESQL).unwrap_err();
        assert!(error.is_unsupported(), "{error}");
        lower(ParserDialect::MySQL, Dialect::DEFAULT_MYSQL).unwrap();
    }

    /// CONVERT_TZ goes to the upstream when either zone is an offset with a long run of digits, or
    /// isn't a literal.
    #[test]
    fn call_convert_tz_declines_zones_with_long_digit_runs() {
        let lower = |sql: &str| {
            Expr::lower(
                parse_expr(ParserDialect::MySQL, sql).unwrap(),
                Dialect::DEFAULT_MYSQL,
                &resolve_columns(|_| Ok((0, DfType::DEFAULT_TEXT))),
            )
        };
        let calls = |zone: &str| {
            [
                format!("convert_tz('2020-01-01 10:00:00', '+00:00', {zone})"),
                format!("convert_tz('2020-01-01 10:00:00', {zone}, '+00:00')"),
            ]
        };
        for zone in [
            "'+100:00'",
            "'+00000000000000000000123:00'",
            "'+14:18446744073709551616'",
            "'+18446744073709551616:30'",
            "'+00:18446744073709551646'",
            "'+00:100'",
            "t.zone",
        ] {
            for sql in calls(zone) {
                let error = lower(&sql).unwrap_err();
                assert!(error.is_unsupported(), "{sql}: {error}");
            }
        }
        for zone in [
            "'-13:59'",
            "'-13:00'",
            "'+13:01'",
            "'+14:00'",
            "'-12:59'",
            "'+13:00'",
            "'-14:00'",
            "'+14:01'",
            "'+5:30'",
            "'+005:30'",
            "'+05:030'",
            "'UTC'",
            "NULL",
        ] {
            for sql in calls(zone) {
                lower(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            }
        }
    }

    mod row_comparison_coercions {
        use pretty_assertions::assert_eq;

        use super::*;

        /// A row whose positions carry `field_types`. Only the row's type is read here, so each
        /// position holds a literal standing in for whatever produced that type.
        fn row_expr(field_types: &[DfType]) -> Expr {
            Expr::Row {
                elements: field_types
                    .iter()
                    .map(|ty| Expr::Literal {
                        val: DfValue::None,
                        ty: ty.clone(),
                    })
                    .collect(),
                ty: row_ty(field_types),
            }
        }

        fn row_ty(field_types: &[DfType]) -> DfType {
            DfType::Row(field_types.into())
        }

        /// The types a row of columns carries.
        const COLUMNS: [DfType; 2] = [DfType::DEFAULT_TEXT, DfType::Int];

        /// PostgreSQL types an unadorned literal `Unknown`, leaving the comparison to resolve it
        /// against the type standing opposite it.
        const LITERALS: [DfType; 2] = [DfType::Unknown, DfType::Unknown];

        #[test]
        fn ordering_resolves_literal_row_on_right() {
            let (left, right) = BinaryOperator::Less
                .argument_type_coercions(
                    &row_expr(&COLUMNS),
                    &row_expr(&LITERALS),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, Some(row_ty(&COLUMNS)));
        }

        #[test]
        fn ordering_resolves_literal_row_on_left() {
            let (left, right) = BinaryOperator::Greater
                .argument_type_coercions(
                    &row_expr(&LITERALS),
                    &row_expr(&COLUMNS),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, Some(row_ty(&COLUMNS)));
            assert_eq!(right, None);
        }

        #[test]
        fn ordering_resolves_each_position_against_the_side_holding_a_type() {
            // `(a, 'x') < ('y', b)`: the type a position needs sits on the left at one position
            // and on the right at the other.
            let left_fields = [DfType::DEFAULT_TEXT, DfType::Unknown];
            let right_fields = [DfType::Unknown, DfType::Int];
            let (left, right) = BinaryOperator::Less
                .argument_type_coercions(
                    &row_expr(&left_fields),
                    &row_expr(&right_fields),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, Some(row_ty(&COLUMNS)));
            assert_eq!(right, Some(row_ty(&COLUMNS)));
        }

        #[test]
        fn equality_resolves_literal_row_on_left() {
            let (left, right) = BinaryOperator::Equal
                .argument_type_coercions(
                    &row_expr(&LITERALS),
                    &row_expr(&COLUMNS),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, Some(row_ty(&COLUMNS)));
            assert_eq!(right, None);
        }

        #[test]
        fn numeric_positions_need_no_cast_to_compare_by_value() {
            // `(a, 1) = (b, 1)` with a INT and b NUMERIC: DfValue compares the two by value.
            let (left, right) = BinaryOperator::Equal
                .argument_type_coercions(
                    &row_expr(&[DfType::Int, DfType::Int]),
                    &row_expr(&[DfType::DEFAULT_NUMERIC, DfType::Int]),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, None);
        }

        #[test]
        fn a_float_position_casts_the_other_side_to_double() {
            // `(a, 1) = (b, 1)` with a INT and b REAL: the integer position casts to DOUBLE and
            // compares with the REAL widened, as in PostgreSQL.
            let (left, right) = BinaryOperator::Equal
                .argument_type_coercions(
                    &row_expr(&[DfType::Int, DfType::Int]),
                    &row_expr(&[DfType::Float, DfType::Int]),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, Some(row_ty(&[DfType::Double, DfType::Int])));
            assert_eq!(right, None);
        }

        #[test]
        fn each_side_casts_to_its_own_position_types() {
            // `(1, 2.5) = (3.5, 4)`: each position casts the side that is not the float, so the
            // two rows resolve to different types.
            let (left, right) = BinaryOperator::Equal
                .argument_type_coercions(
                    &row_expr(&[DfType::Int, DfType::Float]),
                    &row_expr(&[DfType::Float, DfType::Int]),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, Some(row_ty(&[DfType::Double, DfType::Float])));
            assert_eq!(right, Some(row_ty(&[DfType::Float, DfType::Double])));
        }

        #[test]
        fn rows_of_unequal_arity_resolve_to_nothing() {
            // Pairing the positions up would truncate the longer row, hiding the arity the
            // comparison itself refuses.
            let (left, right) = BinaryOperator::Less
                .argument_type_coercions(
                    &row_expr(&COLUMNS),
                    &row_expr(&[DfType::Unknown]),
                    Dialect::DEFAULT_POSTGRESQL,
                )
                .unwrap();
            assert_eq!(left, None);
            assert_eq!(right, None);
        }

        #[test]
        fn mysql_resolves_a_row_the_same_way_round() {
            let columns = row_expr(&COLUMNS);
            let literals = row_expr(&LITERALS);
            assert_eq!(
                BinaryOperator::Less
                    .argument_type_coercions(&columns, &literals, Dialect::DEFAULT_MYSQL)
                    .unwrap(),
                BinaryOperator::Greater
                    .argument_type_coercions(&literals, &columns, Dialect::DEFAULT_MYSQL)
                    .unwrap(),
            );
        }
    }

    mod collation_coercions {
        use pretty_assertions::assert_eq;
        use readyset_data::Collation;

        use super::*;

        fn column_expr(ty: DfType) -> Expr {
            Expr::Column { index: 0, ty }
        }

        fn text_lit_expr(collation: Collation) -> Expr {
            Expr::Literal {
                val: DfValue::None,
                ty: DfType::Text(collation),
            }
        }

        #[test]
        fn equal_column_beats_literal_on_either_side() {
            // MySQL: 'literal' (Utf8AiCi, OTHER) = col_binary (Binary, COLUMN).
            // The column's collation wins regardless of which side it's on.
            let lit = text_lit_expr(Collation::Utf8AiCi);
            let col = column_expr(DfType::Text(Collation::Binary));
            let expected = (
                Some(DfType::Text(Collation::Binary)),
                Some(DfType::Text(Collation::Binary)),
            );
            assert_eq!(
                BinaryOperator::Equal
                    .argument_type_coercions(&lit, &col, Dialect::DEFAULT_MYSQL)
                    .unwrap(),
                expected
            );
            assert_eq!(
                BinaryOperator::Equal
                    .argument_type_coercions(&col, &lit, Dialect::DEFAULT_MYSQL)
                    .unwrap(),
                expected
            );
        }

        #[test]
        fn like_preserves_column_collation() {
            // MySQL: col (Utf8AiCi) LIKE 'pattern' (Utf8). Without the overlay both
            // sides would land in DEFAULT_TEXT (Utf8); with it the pattern picks up
            // the column's collation and the column itself needs no further cast.
            let left = column_expr(DfType::Text(Collation::Utf8AiCi));
            let right = text_lit_expr(Collation::Utf8);
            let (l, r) = BinaryOperator::Like
                .argument_type_coercions(&left, &right, Dialect::DEFAULT_MYSQL)
                .unwrap();
            assert_eq!(l, None);
            assert_eq!(r, Some(DfType::Text(Collation::Utf8AiCi)));
        }

        #[test]
        fn like_on_binary_column_compares_binary() {
            let left = column_expr(DfType::VarBinary(32));
            let right = text_lit_expr(Collation::Utf8AiCi);
            let (l, r) = BinaryOperator::Like
                .argument_type_coercions(&left, &right, Dialect::DEFAULT_MYSQL)
                .unwrap();
            assert_eq!(l, Some(DfType::Text(Collation::Binary)));
            assert_eq!(r, Some(DfType::Text(Collation::Binary)));
        }

        #[test]
        fn greater_two_text_columns_picks_utf8() {
            // Two columns of equal affinity but different charsets: UTF-8 wins as
            // superset.
            let left = column_expr(DfType::Text(Collation::Latin1SwedishCi));
            let right = column_expr(DfType::Text(Collation::Utf8AiCi));
            let (l, r) = BinaryOperator::Greater
                .argument_type_coercions(&left, &right, Dialect::DEFAULT_MYSQL)
                .unwrap();
            assert_eq!(l, Some(DfType::Text(Collation::Utf8AiCi)));
            assert_eq!(r, Some(DfType::Text(Collation::Utf8AiCi)));
        }
    }

    #[test]
    fn array_mismatched_dimensions_rejected() {
        let expr = parse_expr(ParserDialect::PostgreSQL, "ARRAY[[1, 2, 3], [4, 5, 6, 7]]").unwrap();
        let result = Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context());
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("Multidimensional arrays must have sub-arrays with matching dimensions"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn array_consistent_dimensions_accepted() {
        let expr = parse_expr(ParserDialect::PostgreSQL, "ARRAY[[1, 2], [3, 4]]").unwrap();
        let result =
            Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context()).unwrap();
        assert_eq!(
            result,
            Expr::Array {
                elements: vec![
                    Expr::Literal {
                        val: 1u32.into(),
                        ty: DfType::Int,
                    },
                    Expr::Literal {
                        val: 2u32.into(),
                        ty: DfType::Int,
                    },
                    Expr::Literal {
                        val: 3u32.into(),
                        ty: DfType::Int,
                    },
                    Expr::Literal {
                        val: 4u32.into(),
                        ty: DfType::Int,
                    },
                ],
                shape: vec![2, 2],
                ty: DfType::Array(Box::new(DfType::Array(Box::new(DfType::Int)))),
            }
        );
    }

    #[test]
    fn array_incompatible_element_types_rejected() {
        // Integer and date are in different type categories and cannot be coerced
        let expr = parse_expr(ParserDialect::PostgreSQL, "ARRAY[1, DATE('1999-12-31')]").unwrap();
        let result = Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("Cannot coerce type Int to type Date"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn nested_array_incompatible_element_types_rejected() {
        // The exact case from the ticket: nested arrays with mixed integer and date.
        // The category mismatch is at index 3 of the inner array, so the error must
        // name `Date`, not `types[1]` (REA-6624).
        let expr = parse_expr(
            ParserDialect::PostgreSQL,
            "ARRAY[[1, 2, 3, 4], [1, 2, 3, DATE('1999-12-31')]]",
        )
        .unwrap();
        let result = Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("Cannot coerce type Int to type Date"),
            "unexpected error message: {err}"
        );
    }

    /// REA-6624: when a `LEAST`/`GREATEST` call mixes type categories past
    /// position 1, the error must name the actual offending type -- not blindly
    /// echo `types[0]` and `types[1]`, which would produce "Int to Int" here.
    #[test]
    fn least_reports_actual_mismatched_type() {
        let expr =
            parse_expr(ParserDialect::PostgreSQL, "LEAST(1, 2, DATE('1999-12-31'))").unwrap();
        let result = Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("Cannot coerce type Int to type Date"),
            "unexpected error message: {err}"
        );
    }

    // ---------------------------------------------------------------
    // REA-5955: IN expression lowering must apply type coercions
    // ---------------------------------------------------------------

    /// `IN` compares an Int column with a Numeric column by value, as a plain `=` does.
    #[test]
    fn in_list_applies_type_coercions_pg() {
        // `col_int IN (col_num)` where col_int is Int and col_num is Numeric
        let input = parse_expr(ParserDialect::PostgreSQL, "col_int IN (col_num)").unwrap();
        let ctx = resolve_columns(|c| match c.name.as_str() {
            "col_int" => Ok((0, DfType::Int)),
            "col_num" => Ok((
                1,
                DfType::Numeric {
                    prec: 65,
                    scale: 30,
                },
            )),
            _ => internal!("unexpected column"),
        });
        let lowered = Expr::lower(input, Dialect::DEFAULT_POSTGRESQL, &ctx).unwrap();

        let decimal = |m, s| DfValue::from(readyset_decimal::Decimal::new(m, s));
        assert_eq!(
            lowered
                .eval::<DfValue>(&[2.into(), decimal(15, 1)])
                .unwrap(),
            DfValue::from(false),
            "2 IN (1.5)"
        );
        assert_eq!(
            lowered
                .eval::<DfValue>(&[2.into(), decimal(200, 2)])
                .unwrap(),
            DfValue::from(true),
            "2 IN (2.00)"
        );
    }

    /// End-to-end eval: `col_int IN (col_num)` where both hold value 1
    /// but with different types (Int vs Numeric). Should return true.
    #[test]
    fn in_list_int_vs_numeric_eval_pg() {
        use readyset_decimal::Decimal;

        let input = parse_expr(ParserDialect::PostgreSQL, "col_int IN (col_num)").unwrap();
        let ctx = resolve_columns(|c| match c.name.as_str() {
            "col_int" => Ok((0, DfType::Int)),
            "col_num" => Ok((
                1,
                DfType::Numeric {
                    prec: 65,
                    scale: 30,
                },
            )),
            _ => internal!("unexpected column"),
        });
        let expr = Expr::lower(input, Dialect::DEFAULT_POSTGRESQL, &ctx).unwrap();

        let row: Vec<DfValue> = vec![DfValue::Int(1), DfValue::from(Decimal::from(1))];
        let result = expr.eval::<DfValue>(&row).unwrap();
        assert_eq!(result, DfValue::from(true), "1 IN (1.0) should be true");
    }

    /// NOT IN variant: `col_int NOT IN (col_num)` where both hold value 1
    /// should return false.
    #[test]
    fn not_in_list_int_vs_numeric_eval_pg() {
        use readyset_decimal::Decimal;

        let input = parse_expr(ParserDialect::PostgreSQL, "col_int NOT IN (col_num)").unwrap();
        let ctx = resolve_columns(|c| match c.name.as_str() {
            "col_int" => Ok((0, DfType::Int)),
            "col_num" => Ok((
                1,
                DfType::Numeric {
                    prec: 65,
                    scale: 30,
                },
            )),
            _ => internal!("unexpected column"),
        });
        let expr = Expr::lower(input, Dialect::DEFAULT_POSTGRESQL, &ctx).unwrap();

        let row: Vec<DfValue> = vec![DfValue::Int(1), DfValue::from(Decimal::from(1))];
        let result = expr.eval::<DfValue>(&row).unwrap();
        assert_eq!(
            result,
            DfValue::from(false),
            "1 NOT IN (1.0) should be false"
        );
    }

    /// Multi-element IN list with mixed types.
    #[test]
    fn in_list_multi_element_mixed_types_pg() {
        use readyset_decimal::Decimal;

        let input =
            parse_expr(ParserDialect::PostgreSQL, "col_int IN (col_num, col_num2)").unwrap();
        let ctx = resolve_columns(|c| match c.name.as_str() {
            "col_int" => Ok((0, DfType::Int)),
            "col_num" => Ok((
                1,
                DfType::Numeric {
                    prec: 65,
                    scale: 30,
                },
            )),
            "col_num2" => Ok((
                2,
                DfType::Numeric {
                    prec: 65,
                    scale: 30,
                },
            )),
            _ => internal!("unexpected column"),
        });
        let expr = Expr::lower(input, Dialect::DEFAULT_POSTGRESQL, &ctx).unwrap();

        // Match on second element: col_int=5, col_num=99, col_num2=5
        let row: Vec<DfValue> = vec![
            DfValue::Int(5),
            DfValue::from(Decimal::from(99)),
            DfValue::from(Decimal::from(5)),
        ];
        let result = expr.eval::<DfValue>(&row).unwrap();
        assert_eq!(result, DfValue::from(true), "5 IN (99, 5) should be true");

        // No match
        let row2: Vec<DfValue> = vec![
            DfValue::Int(5),
            DfValue::from(Decimal::from(99)),
            DfValue::from(Decimal::from(100)),
        ];
        let result2 = expr.eval::<DfValue>(&row2).unwrap();
        assert_eq!(
            result2,
            DfValue::from(false),
            "5 IN (99, 100) should be false"
        );
    }

    #[test]
    fn array_same_type_accepted() {
        // Sanity check: all same type should work fine
        let expr = parse_expr(ParserDialect::PostgreSQL, "ARRAY[1, 2, 3]").unwrap();
        let result = Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context());
        assert!(result.is_ok(), "expected Ok, got: {:?}", result);
    }

    #[test]
    fn array_compatible_numeric_types_accepted() {
        // Integer and float are both in the Numeric category and should coerce
        let expr = parse_expr(ParserDialect::PostgreSQL, "ARRAY[1, 1.5]").unwrap();
        let result = Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context());
        assert!(result.is_ok(), "expected Ok, got: {:?}", result);
    }

    #[test]
    fn empty_array_no_cast_rejected() {
        let expr = parse_expr(ParserDialect::PostgreSQL, "ARRAY[]").unwrap();
        let err = Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("cannot determine type of empty array"),
            "expected 'cannot determine type of empty array', got: {err}"
        );
    }

    /// Lowers `expr_str` and asserts it produces a constant empty array literal
    /// of `DfType::Array(<elem>)` with `num_dimensions() == 1`, regardless of
    /// how many bracket pairs the cast target carries.  This mirrors PG's
    /// behavior: empty arrays are dimensionless (`array_ndims = NULL`) and
    /// `pg_typeof(ARRAY[]::int[][])` returns `integer[]`.
    #[track_caller]
    fn assert_lowered_to_empty_array(expr_str: &str, expected_elem_ty: DfType) {
        let expr = parse_expr(ParserDialect::PostgreSQL, expr_str).unwrap();
        let lowered = Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context())
            .unwrap_or_else(|e| panic!("{expr_str} should be accepted, got: {e}"));
        assert_eq!(
            lowered.ty(),
            &DfType::Array(Box::new(expected_elem_ty)),
            "{expr_str}: expected collapsed 1-D array type"
        );
        // Eval round-trip: the lowered Literal carries a pre-built ArrayD.
        // Confirm it surfaces as an empty 1-D `DfValue::Array` regardless of
        // cast nesting.
        let value = lowered
            .eval::<DfValue>(&[])
            .unwrap_or_else(|e| panic!("eval of {expr_str} failed: {e}"));
        let array = match value {
            DfValue::Array(a) => a,
            other => panic!("expected DfValue::Array, got {other:?}"),
        };
        assert!(array.is_empty(), "{expr_str}: expected empty, got {array}");
        assert_eq!(
            array.num_dimensions(),
            1,
            "{expr_str}: empty arrays should always be 1-D to match PG's dimensionless empty"
        );
    }

    #[test]
    fn empty_array_with_1d_array_cast_accepted() {
        assert_lowered_to_empty_array("ARRAY[]::TEXT[]", DfType::DEFAULT_TEXT);
    }

    #[test]
    fn empty_array_with_multidim_array_cast_accepted() {
        // PG: pg_typeof(ARRAY[]::TEXT[][]) is `text[]` (single layer); the
        // value collapses to a dimensionless empty array.  Match that — the
        // lowered type is 1-D, not 2-D.
        assert_lowered_to_empty_array("ARRAY[]::TEXT[][]", DfType::DEFAULT_TEXT);
    }

    #[test]
    fn empty_array_with_cast_as_array_form_accepted() {
        // The intercept must be cast-style-agnostic: `CAST(x AS T[])` has the
        // same semantics as `x::T[]` and must hit the same empty-array path.
        assert_lowered_to_empty_array("CAST(ARRAY[] AS INT[])", DfType::Int);
    }

    #[test]
    fn empty_array_with_nested_cast_accepted() {
        // `(ARRAY[]::INT[])::TEXT[]` -- inner intercept fires (INT[]); outer
        // wraps the resulting Literal in a Cast(TEXT[]).  The outer Cast does
        // not short-circuit because its inner expression is no longer a bare
        // Array AST node.  Parens are required: PG's parser does not accept
        // chained `::` casts without grouping.
        let expr = parse_expr(ParserDialect::PostgreSQL, "(ARRAY[]::INT[])::TEXT[]").unwrap();
        let lowered = Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context())
            .unwrap_or_else(|e| panic!("nested cast should be accepted, got: {e}"));
        // Outer Cast: TEXT[] target; inner Literal: INT[].
        match &lowered {
            Expr::Cast { ty, expr, .. } => {
                assert_eq!(ty, &DfType::Array(Box::new(DfType::DEFAULT_TEXT)));
                assert!(matches!(expr.as_ref(), Expr::Literal { .. }));
            }
            other => panic!("expected Expr::Cast wrapping a Literal, got {other:?}"),
        }
    }

    #[test]
    fn empty_array_with_scalar_cast_rejected() {
        // ARRAY[]::TEXT (scalar target) falls through to the regular cast
        // path; the inner empty Array lowers and rejects with PG's standard
        // empty-array message.  PG itself does not differentiate the
        // scalar-cast case -- it emits the same error -- so matching that
        // message keeps wire-protocol fallback behavior consistent.
        let expr = parse_expr(ParserDialect::PostgreSQL, "ARRAY[]::TEXT").unwrap();
        let err = Expr::lower(expr, Dialect::DEFAULT_POSTGRESQL, &no_op_lower_context())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("cannot determine type of empty array"),
            "expected empty-array rejection, got: {err}"
        );
    }

    /// REA-6500: CONCAT(int_col, utf8mb4_literal, latin1_col) should resolve to the latin1
    /// column's collation (IMPLICIT beats COERCIBLE and NUMERIC).
    #[test]
    fn concat_mixed_collation_int_utf8_literal_latin1_col() {
        let input = parse_expr(ParserDialect::MySQL, "concat(t1.id, 'sep', t1.name)").unwrap();
        let res = Expr::lower(
            input,
            Dialect::DEFAULT_MYSQL,
            &resolve_columns(|c| {
                if c.name == "id" {
                    Ok((0, DfType::Int))
                } else if c.name == "name" {
                    Ok((1, DfType::VarChar(50, Collation::Latin1SwedishCi)))
                } else {
                    internal!("unexpected column: {c:?}")
                }
            }),
        )
        .unwrap();
        // The column's collation (Latin1SwedishCi, IMPLICIT) should win over the literal's
        // collation (Utf8AiCi, COERCIBLE).
        assert_eq!(
            *res.ty(),
            DfType::Text(Collation::Latin1SwedishCi),
            "CONCAT result collation should be latin1_swedish_ci from the column, not utf8"
        );
    }

    /// CONCAT(utf8_literal, latin1_col) should resolve to latin1 column's collation.
    #[test]
    fn concat_utf8_literal_latin1_col() {
        let input = parse_expr(ParserDialect::MySQL, "concat('hello', t1.name)").unwrap();
        let res = Expr::lower(
            input,
            Dialect::DEFAULT_MYSQL,
            &resolve_columns(|c| {
                if c.name == "name" {
                    Ok((0, DfType::VarChar(50, Collation::Latin1SwedishCi)))
                } else {
                    internal!("unexpected column: {c:?}")
                }
            }),
        )
        .unwrap();
        assert_eq!(
            *res.ty(),
            DfType::Text(Collation::Latin1SwedishCi),
            "column collation (IMPLICIT) should beat literal collation (COERCIBLE)"
        );
    }

    /// CONCAT(latin1_col, utf8_col) — both IMPLICIT, different charsets — should promote to UTF8.
    #[test]
    fn concat_latin1_col_utf8_col_promotes_to_utf8() {
        let input = parse_expr(ParserDialect::MySQL, "concat(t1.a, t1.b)").unwrap();
        let res = Expr::lower(
            input,
            Dialect::DEFAULT_MYSQL,
            &resolve_columns(|c| {
                if c.name == "a" {
                    Ok((0, DfType::VarChar(50, Collation::Latin1SwedishCi)))
                } else if c.name == "b" {
                    Ok((1, DfType::VarChar(50, Collation::Utf8AiCi)))
                } else {
                    internal!("unexpected column: {c:?}")
                }
            }),
        )
        .unwrap();
        // UTF8 is a superset of Latin1, so it should win when both are IMPLICIT.
        // The result should be some UTF8 collation, not Latin1.
        assert!(
            !matches!(res.ty(), DfType::Text(Collation::Latin1SwedishCi)),
            "when both columns are IMPLICIT but different charsets, UTF8 should win; got {:?}",
            res.ty()
        );
    }

    /// CONCAT(int_col) with no text args should use dialect default collation.
    #[test]
    fn concat_int_only_uses_dialect_default() {
        let input = parse_expr(ParserDialect::MySQL, "concat(t1.id)").unwrap();
        let res = Expr::lower(
            input,
            Dialect::DEFAULT_MYSQL,
            &resolve_columns(|c| {
                if c.name == "id" {
                    Ok((0, DfType::Int))
                } else {
                    internal!("unexpected column: {c:?}")
                }
            }),
        )
        .unwrap();
        assert_eq!(
            *res.ty(),
            MYSQL_TEXT,
            "no text args should fall back to dialect default"
        );
    }

    #[test]
    fn postgres_13_extracts_a_double() {
        let lower = |expr, version| {
            let ast = parse_expr(ParserDialect::PostgreSQL, expr).unwrap();
            let dialect = Dialect::DEFAULT_POSTGRESQL.with_version(version);
            Expr::lower(ast, dialect, &no_op_lower_context()).unwrap()
        };
        let year = "extract(year from cast('2024-01-02' as date))";
        assert_eq!(lower(year, "13.0").ty(), &DfType::Double);
        assert_eq!(
            lower(year, "14.0").ty(),
            &DfType::Numeric { prec: 20, scale: 6 }
        );
        let hour = "extract(hour from cast('2024-01-02' as date))";
        assert_eq!(
            lower(hour, "13.0").eval::<DfValue>(&[]).unwrap(),
            DfValue::Double(0.0)
        );
        assert!(lower(hour, "14.0").eval::<DfValue>(&[]).is_err());
    }
}
