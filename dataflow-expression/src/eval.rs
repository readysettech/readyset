use std::borrow::{Borrow, Cow};
use std::sync::Arc;

use cached::cached;
use postgres_types::Timestamp;
use readyset_data::{Array, ArrayD, Collation, DfType, DfValue, IxDyn, TimestampTz};
use readyset_decimal::RoundingMode;
use readyset_errors::{
    internal_err, invalid_query_err, unsupported, ReadySetError, ReadySetResult,
};
use serde_json::Value as JsonValue;

use crate::like::LikePattern;
use crate::{utils, BinaryOperator, CaseWhenBranch, Expr};

macro_rules! non_null {
    ($df_value:expr) => {
        match $df_value {
            DfValue::None => return Ok(DfValue::None),
            df_value => df_value,
        }
    };
}

pub(crate) mod builtins;
pub mod json;

#[cached(max_size = 1000)]
fn like_pattern(pattern: String, collation: Collation) -> Arc<LikePattern> {
    Arc::new(LikePattern::new(&pattern, collation))
}

/// Compare two rows one position at a time. The first position whose operands differ decides an
/// ordering comparison, and a NULL reached before it leaves the comparison undecided; an equality
/// is decided by any differing position, so a NULL leaves it undecided only once the rest match.
/// `IS [NOT] DISTINCT FROM` compares a NULL position as a value, as it does for two values.
///
/// Every other operator compares the rows as whole values, the way an array does.
fn eval_row_comparison(
    op: BinaryOperator,
    left: &DfValue,
    right: &DfValue,
) -> ReadySetResult<DfValue> {
    use BinaryOperator::*;

    if !matches!(
        op,
        Equal | Is | Greater | GreaterOrEqual | Less | LessOrEqual
    ) {
        return eval_binary_op(op, left, right);
    }

    let left_row = non_null!(left).as_array()?;
    let right_row = non_null!(right).as_array()?;
    if left_row.values().count() != right_row.values().count() {
        return Err(invalid_query_err!(
            "row comparison operands hold different numbers of positions"
        ));
    }

    let mut undecided = false;
    let positions = left_row.values().zip(right_row.values());

    for (left, right) in positions {
        if op == Is {
            // `IS NOT DISTINCT FROM` treats a NULL position as a value.
            if left.is_none() != right.is_none() {
                return Ok(false.into());
            }
            if left.is_none() {
                continue;
            }
        } else if left.is_none() || right.is_none() {
            if op == Equal {
                undecided = true;
                continue;
            }
            return Ok(DfValue::None);
        }

        let (left, right) = (sql_float(left), sql_float(right));
        if left != right {
            return Ok(match op {
                Greater | GreaterOrEqual => left > right,
                Less | LessOrEqual => left < right,
                _ => false,
            }
            .into());
        }
    }

    if undecided {
        return Ok(DfValue::None);
    }
    Ok(matches!(op, Equal | Is | GreaterOrEqual | LessOrEqual).into())
}

/// `value` with -0.0 as 0.0 and every NaN as one positive NaN. As in SQL, the zeros are then
/// equal, and NaN is equal to NaN and greater than every other float.
fn sql_float(value: &DfValue) -> Cow<'_, DfValue> {
    // A `0.0` pattern matches `-0.0` too.
    match *value {
        DfValue::Float(f) if f.is_nan() => Cow::Owned(DfValue::Float(f32::NAN)),
        DfValue::Float(0.0) => Cow::Owned(DfValue::Float(0.0)),
        DfValue::Double(f) if f.is_nan() => Cow::Owned(DfValue::Double(f64::NAN)),
        DfValue::Double(0.0) => Cow::Owned(DfValue::Double(0.0)),
        _ => Cow::Borrowed(value),
    }
}

/// Returns how many digits after the point MySQL keeps in a DECIMAL quotient before it rounds it.
/// `left` and `right` are the digits after the point in the dividend and the divisor, and `integer`
/// is the digits before the point in the quotient.
///
/// MySQL stores a decimal in words of 9 digits, so it rounds each side's digits up to whole words.
/// It then adds the 4 digits of `div_precision_increment`, less the digits that rounding added, and
/// rounds the sum up to whole words again. The quotient has at most 81 digits, counting the digits
/// before the point in whole words.
fn mysql_quotient_digits(left: u64, right: u64, integer: u64) -> u64 {
    let round_up_to_words = |digits: u64| digits.div_ceil(9) * 9;
    let (left_rounded, right_rounded) = (round_up_to_words(left), round_up_to_words(right));
    let increment = 4u64.saturating_sub(left_rounded - left + right_rounded - right);
    let digits = round_up_to_words(left_rounded + right_rounded + increment);
    digits.min(81u64.saturating_sub(round_up_to_words(integer)))
}

/// Divides two MySQL decimals, keeping the digits after the point that MySQL keeps. MySQL cuts the
/// quotient to a multiple of 9 digits, and if `round` is true, as on 9.3 and later, rounds it to
/// the scale of its type, `ty`. `scales` are the scales of the operands' own types, since MySQL
/// counts the digits after the point that the type has.
fn eval_decimal_divide(
    round: bool,
    scales: [u8; 2],
    left: &DfValue,
    right: &DfValue,
    ty: &DfType,
) -> ReadySetResult<DfValue> {
    let quotient = (non_null!(left) / non_null!(right))?;
    let (DfValue::Numeric(q), DfType::Numeric { scale, .. }) = (&quotient, ty) else {
        return Ok(quotient);
    };
    // An operand has the digits after the point of its type, or more if its value has more, as a
    // quotient can.
    let digits_after_point = |value: &DfValue, declared: u8| {
        let declared = u64::from(declared);
        match value {
            DfValue::Numeric(d) => d
                .digits_around_point()
                .map(|(_, digits)| digits.max(declared)),
            _ => Some(declared),
        }
    };
    let (Some(left_digits), Some(right_digits), Some((integer, _))) = (
        digits_after_point(left, scales[0]),
        digits_after_point(right, scales[1]),
        q.digits_around_point(),
    ) else {
        return Ok(quotient);
    };
    let digits = mysql_quotient_digits(left_digits, right_digits, integer) as i64;
    let q = q.round_dp_with_strategy(digits, RoundingMode::Down);
    let q = if round {
        q.round_half_up(i64::from(*scale)).unwrap_or(q)
    } else {
        q
    };
    Ok(DfValue::Numeric(q.into()))
}

fn eval_binary_op(op: BinaryOperator, left: &DfValue, right: &DfValue) -> ReadySetResult<DfValue> {
    use BinaryOperator::*;

    // Lowering coerces both operands of a LIKE to a single shared collation, so the left
    // operand's collation governs the match.
    let like = |to_collation: fn(Collation) -> Collation| -> ReadySetResult<DfValue> {
        let (Some((left, collation)), Some(right)) = (
            non_null!(left).as_str_and_collation(),
            non_null!(right).as_str(),
        ) else {
            return Ok(false.into());
        };

        let pat = like_pattern(right.to_string(), to_collation(collation));

        Ok(pat.matches(left).into())
    };

    match op {
        Add => Ok((non_null!(left) + non_null!(right))?),
        Subtract => Ok((non_null!(left) - non_null!(right))?),
        Multiply => Ok((non_null!(left) * non_null!(right))?),
        Divide => Ok((non_null!(left) / non_null!(right))?),
        DecimalDivide(..) => Err(internal_err!("DecimalDivide is evaluated with its type")),
        Modulo => Ok((non_null!(left) % non_null!(right))?),
        // Three-valued logic: a known operand that decides the result decides it even when the
        // other operand is NULL.
        And => {
            let is_false = |v: &DfValue| !v.is_none() && !v.is_truthy();
            if is_false(left) || is_false(right) {
                return Ok(false.into());
            }
            non_null!(left);
            non_null!(right);
            Ok(true.into())
        }
        Or => {
            if left.is_truthy() || right.is_truthy() {
                return Ok(true.into());
            }
            non_null!(left);
            non_null!(right);
            Ok(false.into())
        }
        Equal | Greater | GreaterOrEqual | Less | LessOrEqual => {
            let (left, right) = (sql_float(non_null!(left)), sql_float(non_null!(right)));
            Ok(match op {
                Equal => left == right,
                Greater => left > right,
                GreaterOrEqual => left >= right,
                Less => left < right,
                _ => left <= right,
            }
            .into())
        }
        Is => Ok((sql_float(left) == sql_float(right)).into()),
        Like => like(std::convert::identity),
        ILike => like(Collation::to_insensitive),

        AtTimeZone => Err(internal_err!(
            "AT TIME ZONE has not been lowered to expression"
        )),

        // JSON operators are strict: a NULL operand yields NULL, as in PostgreSQL.
        JsonExists
        | JsonAnyExists
        | JsonAllExists
        | JsonConcat
        | JsonPathExtract
        | JsonPathExtractUnquote
        | JsonKeyExtract
        | JsonKeyExtractText
        | JsonKeyPathExtract
        | JsonKeyPathExtractText
        | JsonContains
        | JsonContainedIn
        | JsonSubtract
        | JsonSubtractPath
            if left.is_none() || right.is_none() =>
        {
            Ok(DfValue::None)
        }
        JsonExists => {
            let json_value = left.to_json()?;
            let key = <&str>::try_from(right)?;

            let result = match json_value {
                JsonValue::Object(map) => map.contains_key(key),
                JsonValue::Array(vec) => vec.iter().any(|v| v.as_str() == Some(key)),
                _ => false,
            };
            Ok(result.into())
        }
        json_op @ (JsonAnyExists | JsonAllExists) => {
            let json_value = left.to_json()?;
            let keys = right.as_array().and_then(Array::to_str_vec)?;

            let result = match (json_op, json_value) {
                (JsonAnyExists, JsonValue::Object(map)) => {
                    keys.into_iter().any(|k| map.contains_key(k))
                }
                (JsonAnyExists, JsonValue::Array(vec)) => keys
                    .into_iter()
                    .any(|k| vec.iter().any(|v| v.as_str() == Some(k))),
                (JsonAllExists, JsonValue::Object(map)) => {
                    keys.into_iter().all(|k| map.contains_key(k))
                }
                (JsonAllExists, JsonValue::Array(vec)) => keys
                    .into_iter()
                    .all(|k| vec.iter().any(|v| v.as_str() == Some(k))),
                _ => false,
            };
            Ok(result.into())
        }
        // TODO(ENG-1517)
        // TODO(ENG-1518)
        JsonPathExtract | JsonPathExtractUnquote => {
            // TODO: Perform `JSON_EXTRACT` conditionally followed by `JSON_UNQUOTE` for
            // `->>`.
            unsupported!("'{op}' operator not implemented yet for MySQL")
        }

        JsonKeyExtract | JsonKeyExtractText => {
            // The two operators locate the same value; they differ in how it is rendered, which
            // `json::json_to_text` handles for the `->>` form.

            let json = left.to_json()?;

            let json_inner: Option<&JsonValue> = match &json {
                JsonValue::Array(array) => isize::try_from(right)
                    .ok()
                    .and_then(|index| utils::index_bidirectional(array, index)),
                JsonValue::Object(object) => right.as_str().and_then(|key| object.get(key)),
                // Operator type errors are handled during expression lowering.
                _ => None,
            };

            Ok(json_inner
                .map(|inner| {
                    if matches!(op, JsonKeyExtractText) {
                        json::json_to_text(inner)
                    } else {
                        inner.to_string().into()
                    }
                })
                .unwrap_or_default())
        }

        JsonKeyPathExtract | JsonKeyPathExtractText => {
            // Type errors are handled during expression lowering.
            json::json_extract_key_path(
                &left.to_json()?,
                // PostgreSQL docs state `text[]` but in practice it allows using
                // multi-dimensional arrays here.
                right.as_array()?.values(),
                matches!(op, JsonKeyPathExtractText),
            )
        }

        JsonContains => Ok(json::json_contains(&left.to_json()?, &right.to_json()?).into()),
        JsonContainedIn => {
            // Evaluate `left` first for consistency.
            let child = left.to_json()?;
            Ok(json::json_contains(&right.to_json()?, &child).into())
        }
        JsonConcat => {
            let mut left_json = left.to_json()?;
            let mut right_json = right.to_json()?;

            if let (Some(left_obj), Some(right_obj)) =
                (left_json.as_object_mut(), right_json.as_object_mut())
            {
                // When both the left and the right side are JSON objects, merge them:
                left_obj.append(right_obj);

                Ok((&*left_obj).into())
            } else {
                // If both sides aren't JSON objects, concatenate arrays (after turning
                // non-array JSON values into single-element arrays):
                let mut res = match left_json {
                    JsonValue::Array(v) => v,
                    _ => vec![left_json],
                };
                match right_json {
                    JsonValue::Array(mut v) => res.append(&mut v),
                    _ => res.push(right_json),
                };

                Ok(res.into())
            }
        }
        JsonSubtract => {
            let mut json = left.to_json()?;

            fn remove_str(s: &str, vec: &mut Vec<JsonValue>) {
                vec.retain(|v| v.as_str() != Some(s));
            }

            if let Ok(key_array) = right.as_array() {
                let keys = key_array.to_str_vec()?;
                if let Some(vec) = json.as_array_mut() {
                    // TODO maybe optimize this to perform better with many keys:
                    for k in keys {
                        remove_str(k, vec);
                    }
                } else if let Some(obj) = json.as_object_mut() {
                    for k in keys {
                        obj.remove(k);
                    }
                } else {
                    return Err(invalid_query_err!(
                        "Can't subtract array from non-object, non-array JSON value"
                    ));
                }
            } else if let Some(str) = right.as_str() {
                if let Some(vec) = json.as_array_mut() {
                    remove_str(str, vec);
                } else if let Some(map) = json.as_object_mut() {
                    map.remove(str);
                } else {
                    return Err(invalid_query_err!(
                        "Can't subtract string from non-object, non-array JSON value"
                    ));
                }
            } else if let Some(index) = right.as_int() {
                if let Some(vec) = json.as_array_mut() {
                    if let Ok(index) = isize::try_from(index) {
                        utils::remove_bidirectional(vec, index);
                    }
                } else {
                    return Err(invalid_query_err!(
                        "Can't subtract integer value from non-array JSON value"
                    ));
                }
            } else {
                return Err(invalid_query_err!(
                    "Invalid type {} on right-hand side of JSONB subtract operator",
                    right.infer_dataflow_type()
                ));
            }
            Ok(json.into())
        }
        ArrayContains => {
            let left_arr = non_null!(left).as_array()?;
            let right_arr = non_null!(right).as_array()?;
            Ok(DfValue::from(left_arr.contains(right_arr)))
        }
        ArrayContainedIn => {
            let left_arr = non_null!(left).as_array()?;
            let right_arr = non_null!(right).as_array()?;
            Ok(DfValue::from(right_arr.contains(left_arr)))
        }
        ArrayConcat => {
            let left_arr = non_null!(left).as_array()?;
            let right_arr = non_null!(right).as_array()?;
            Ok(DfValue::from(left_arr.concat(right_arr)))
        }
        ArrayOverlap => {
            let left_arr = non_null!(left).as_array()?;
            let right_arr = non_null!(right).as_array()?;
            Ok(DfValue::from(left_arr.overlaps(right_arr)))
        }
        StringConcat => {
            let left_str = <&str>::try_from(non_null!(left))?;
            let right_str = <&str>::try_from(non_null!(right))?;
            Ok(DfValue::from(format!("{left_str}{right_str}")))
        }
        JsonSubtractPath => {
            // Type errors are handled during expression lowering, unless the type is
            // unknown.
            let keys = right.as_array()?;
            let mut json = left.to_json()?;

            // PostgreSQL docs state `text[]` but in practice it allows using
            // multi-dimensional arrays here.
            json::json_remove_path(&mut json, keys.values())?;

            Ok(serde_json::to_string(&json)?.into())
        }
    }
}

impl Expr {
    /// Evaluate this expression, given a source record to pull columns from
    pub fn eval<D>(&self, record: &[D]) -> ReadySetResult<DfValue>
    where
        D: Borrow<DfValue>,
    {
        match self {
            // At this point, `Array`s are no longer homogenous and therefore there is no difference
            Expr::Row { elements, .. } => Ok(DfValue::from(Array::from(
                elements
                    .iter()
                    .map(|expr| expr.eval(record))
                    .collect::<Result<Vec<_>, _>>()?,
            ))),
            Expr::Column { index, .. } => record
                .get(*index)
                .map(|dt| dt.borrow().clone())
                .ok_or(ReadySetError::ProjectExprInvalidColumnIndex(*index)),
            Expr::Literal { val, .. } => Ok(val.clone()),
            Expr::Op {
                op,
                left,
                right,
                ty,
            } => {
                let left_val = left.eval(record)?;
                let right_val = right.eval(record)?;
                match (op, left.ty(), right.ty()) {
                    (BinaryOperator::DecimalDivide(round, scales), ..) => {
                        eval_decimal_divide(*round, *scales, &left_val, &right_val, ty)
                    }
                    (_, DfType::Row(_), DfType::Row(_)) => {
                        eval_row_comparison(*op, &left_val, &right_val)
                    }
                    _ => eval_binary_op(*op, &left_val, &right_val),
                }
            }
            Expr::Not { expr, .. } => Ok((!non_null!(expr.eval(record)?).is_truthy()).into()),
            Expr::OpAny {
                op, left, right, ..
            } => {
                let left_val = left.eval(record)?;
                let right_val = non_null!(right.eval(record)?);
                let mut res = DfValue::from(false);
                for member in right_val.as_array()?.values() {
                    if eval_binary_op(*op, &left_val, member)?.is_truthy() {
                        res = true.into();
                        break;
                    }
                }
                Ok(res)
            }
            Expr::OpAll {
                op, left, right, ..
            } => {
                let left_val = left.eval(record)?;
                let right_val = non_null!(right.eval(record)?);
                let mut res = DfValue::from(true);
                for member in right_val.as_array()?.values() {
                    if !eval_binary_op(*op, &left_val, member)?.is_truthy() {
                        res = false.into();
                        break;
                    }
                }
                Ok(res)
            }
            Expr::Cast {
                expr,
                ty,
                null_on_failure,
                dialect,
            } => {
                let res = expr
                    .eval(record)?
                    .coerce_to_with_dialect(ty, expr.ty(), *dialect);
                if *null_on_failure {
                    Ok(res.unwrap_or(DfValue::None))
                } else {
                    res
                }
            }
            Expr::Call { func, ty } => func.eval(ty, record),
            Expr::CaseWhen {
                branches,
                else_expr,
                ..
            } => {
                let mut res = None;
                for CaseWhenBranch { condition, body } in branches {
                    if condition.eval(record)?.is_truthy() {
                        res = Some(body.eval(record)?);
                        break;
                    }
                }
                res.map(Ok).unwrap_or_else(|| else_expr.eval(record))
            }
            Expr::Array {
                elements, shape, ..
            } => {
                let elements = elements
                    .iter()
                    .map(|expr| expr.eval(record))
                    .collect::<Result<Vec<_>, _>>()?;

                Ok(DfValue::from(Array::from(
                    ArrayD::from_shape_vec(IxDyn(shape.as_slice()), elements).map_err(|e| {
                        invalid_query_err!("Mismatched array lengths in array expression: {e}")
                    })?,
                )))
            }
            Expr::AtTimeZone {
                expr,
                at_time_zone,
                default_time_zone,
                ..
            } => {
                let val = expr.eval(record)?;
                match val {
                    DfValue::TimestampTz(tmz) => {
                        if tmz.has_timezone() {
                            // Shift the existing timezone to `at_time_zone`, and drop it.
                            match tmz.to_chrono_or_infinity() {
                                Timestamp::Value(dt) => {
                                    let dt = dt.with_timezone(at_time_zone).naive_local();
                                    // Return TimestampTz w/o timezone
                                    Ok(DfValue::TimestampTz(TimestampTz::from(dt)))
                                }
                                Timestamp::PosInfinity => {
                                    Ok(DfValue::TimestampTz(TimestampTz::pos_infinity()))
                                }
                                Timestamp::NegInfinity => {
                                    Ok(DfValue::TimestampTz(TimestampTz::neg_infinity()))
                                }
                            }
                        } else {
                            // Take the DateTime content and combine it with `at_time_zone`.
                            match tmz.to_chrono_or_infinity() {
                                Timestamp::PosInfinity => {
                                    Ok(DfValue::TimestampTz(TimestampTz::pos_infinity()))
                                }
                                Timestamp::NegInfinity => {
                                    Ok(DfValue::TimestampTz(TimestampTz::neg_infinity()))
                                }
                                Timestamp::Value(dt) => {
                                    let dt_at_timezone = dt
                                        .naive_local()
                                        .and_local_timezone(*at_time_zone)
                                        .single()
                                        .ok_or(invalid_query_err!(
                                            "Timestamp value '{}' is not valid for time zone '{}'",
                                            dt,
                                            at_time_zone.name()
                                        ))?;
                                    // Shift the timestamp with `at_time_zone` to
                                    // `default_time_zone`.
                                    let dt_local = dt_at_timezone
                                        .with_timezone(default_time_zone)
                                        .fixed_offset();
                                    // Return TimestampTz with timezone
                                    Ok(DfValue::TimestampTz(TimestampTz::from(dt_local)))
                                }
                            }
                        }
                    }
                    _ => Err(internal_err!(
                        "Expected timestamp or timestamp with timezone, got {}",
                        val
                    )),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
    use pretty_assertions::assert_eq;
    use readyset_data::{ArrayD, Collation, DfType, Dialect, IxDyn, PgEnumMetadata};
    use readyset_errors::internal;
    use readyset_sql::Dialect::*;
    use readyset_sql_parsing::{parse_expr, parse_expr_with_config, ParsingPreset};
    use serde_json::json;
    use Expr::*;

    use super::*;
    use crate::lower::tests::{no_op_lower_context, resolve_columns};
    use crate::utils::{column_with_type, make_column, make_literal, normalize_json};

    /// Returns the value from evaluating an expression, or `ReadySetError` if lowering or
    /// evaluation fails.
    ///
    /// Note that parsing is expected to succeed, since this is strictly meant to test evaluation.
    #[track_caller]
    pub(crate) fn try_eval_expr(
        expr: &str,
        dialect: readyset_sql::Dialect,
    ) -> ReadySetResult<DfValue> {
        try_eval_expr_with_preset(expr, dialect, ParsingPreset::for_tests())
    }

    /// Evaluate under an explicit parsing preset, for syntax only one parser understands.
    pub(crate) fn try_eval_expr_with_preset(
        expr: &str,
        dialect: readyset_sql::Dialect,
        preset: ParsingPreset,
    ) -> ReadySetResult<DfValue> {
        let ast = expr_unwrap(parse_expr_with_config(preset, dialect, expr), expr);

        let expr_dialect = match dialect {
            PostgreSQL => crate::Dialect::DEFAULT_POSTGRESQL,
            MySQL => crate::Dialect::DEFAULT_MYSQL,
        };

        Expr::lower(ast, expr_dialect, &no_op_lower_context())?.eval::<DfValue>(&[])
    }

    /// Returns the value from evaluating an expression, panicking if parsing or evaluation fails.
    #[track_caller]
    pub(crate) fn eval_expr(expr: &str, dialect: readyset_sql::Dialect) -> DfValue {
        expr_unwrap(try_eval_expr(expr, dialect), expr)
    }

    #[track_caller]
    fn expr_unwrap<T>(result: Result<T, impl std::fmt::Display>, expr: &str) -> T {
        match result {
            Ok(value) => value,
            Err(error) => panic!("Failed to evaluate `{expr}`: {error}"),
        }
    }

    #[test]
    fn float_zeros_are_equal_and_nans_are_equal_and_greatest() {
        use BinaryOperator::*;
        let other_nan = f64::from_bits(f64::NAN.to_bits() | 1);
        // Results for =, >, >=, < and <=.
        let same = [true, false, true, false, true];
        let above = [false, true, true, false, false];
        let cases = [
            (DfValue::Double(0.0), DfValue::Double(-0.0), same),
            (DfValue::Float(-0.0), DfValue::Float(0.0), same),
            (DfValue::Float(-0.0), DfValue::Double(0.0), same),
            (DfValue::Double(f64::NAN), DfValue::Double(other_nan), same),
            (DfValue::Double(-f64::NAN), DfValue::Double(f64::NAN), same),
            (
                DfValue::Double(-f64::NAN),
                DfValue::Double(f64::INFINITY),
                above,
            ),
            (
                DfValue::Float(-f32::NAN),
                DfValue::Float(f32::INFINITY),
                above,
            ),
        ];
        for (left, right, expected) in cases {
            for (op, expected) in [Equal, Greater, GreaterOrEqual, Less, LessOrEqual]
                .into_iter()
                .zip(expected)
            {
                assert_eq!(
                    eval_binary_op(op, &left, &right).unwrap(),
                    DfValue::from(expected),
                    "{left:?} {op} {right:?}"
                );
                let row = |v: &DfValue| DfValue::from(vec![v.clone()]);
                assert_eq!(
                    eval_row_comparison(op, &row(&left), &row(&right)).unwrap(),
                    DfValue::from(expected),
                    "ROW({left:?}) {op} ROW({right:?})"
                );
            }
        }
    }

    #[test]
    fn float_zeros_and_nans_are_one_value_under_is_not_distinct_from() {
        use BinaryOperator::*;
        let other_nan = f64::from_bits(f64::NAN.to_bits() | 1);
        let cases = [
            (DfValue::Double(0.0), DfValue::Double(-0.0), true),
            (DfValue::Float(-0.0), DfValue::Float(0.0), true),
            (DfValue::Float(-0.0), DfValue::Double(0.0), true),
            (DfValue::Double(f64::NAN), DfValue::Double(other_nan), true),
            (DfValue::Double(-f64::NAN), DfValue::Double(f64::NAN), true),
            (DfValue::None, DfValue::None, true),
            (DfValue::None, DfValue::Double(0.0), false),
            (DfValue::Double(0.0), DfValue::None, false),
        ];
        for (left, right, expected) in cases {
            assert_eq!(
                eval_binary_op(Is, &left, &right).unwrap(),
                DfValue::from(expected),
                "{left:?} IS NOT DISTINCT FROM {right:?}"
            );
            let row = |v: &DfValue| DfValue::from(vec![v.clone()]);
            assert_eq!(
                eval_row_comparison(Is, &row(&left), &row(&right)).unwrap(),
                DfValue::from(expected),
                "ROW({left:?}) IS NOT DISTINCT FROM ROW({right:?})"
            );
        }
    }

    #[test]
    fn eval_column() {
        let expr = make_column(1);
        assert_eq!(
            expr.eval(&[DfValue::from(1), "two".into()]).unwrap(),
            "two".into()
        )
    }

    #[test]
    fn eval_literal() {
        let expr = make_literal(1.into());
        assert_eq!(
            expr.eval(&[DfValue::from(1), "two".into()]).unwrap(),
            1.into()
        )
    }

    #[test]
    fn eval_cast_with_null_on_failure() {
        let expr = Expr::Cast {
            expr: Box::new(Expr::Literal {
                val: DfValue::from("asdfasdf"),
                ty: DfType::Unknown,
            }),
            ty: DfType::Timestamp {
                subsecond_digits: Dialect::DEFAULT_MYSQL.default_subsecond_digits(),
            },
            null_on_failure: true,
            dialect: Dialect::DEFAULT_MYSQL,
        };
        assert_eq!(expr.eval::<DfValue>(&[]).unwrap(), DfValue::None);
    }

    #[test]
    fn eval_add() {
        let expr = Op {
            left: Box::new(make_column(0)),
            right: Box::new(Op {
                left: Box::new(make_column(1)),
                right: Box::new(make_literal(3.into())),
                op: BinaryOperator::Add,
                ty: DfType::Unknown,
            }),
            op: BinaryOperator::Add,
            ty: DfType::Unknown,
        };
        assert_eq!(
            expr.eval(&[DfValue::from(1), DfValue::from(2)]).unwrap(),
            6.into()
        );
    }

    #[test]
    fn eval_mod() {
        // (10 % 7) * 3 = 9
        let expr = Op {
            left: Box::new(Op {
                left: Box::new(make_column(0)),
                right: Box::new(make_column(1)),
                op: BinaryOperator::Modulo,
                ty: DfType::Unknown,
            }),
            right: Box::new(make_literal(3.into())),
            op: BinaryOperator::Multiply,
            ty: DfType::Unknown,
        };
        assert_eq!(
            expr.eval(&[DfValue::from(10), DfValue::from(7)]).unwrap(),
            9.into()
        );
    }

    #[test]
    fn eval_mod_by_zero() {
        let expr = Op {
            left: Box::new(make_column(0)),
            right: Box::new(make_column(1)),
            op: BinaryOperator::Modulo,
            ty: DfType::Unknown,
        };
        // Integer modulo by zero returns NULL (via checked_rem returning None).
        assert_eq!(
            expr.eval(&[DfValue::from(10), DfValue::from(0)]).unwrap(),
            DfValue::None
        );
        // Unsigned integer modulo by zero also returns NULL.
        assert_eq!(
            expr.eval(&[DfValue::from(10u64), DfValue::from(0u64)])
                .unwrap(),
            DfValue::None
        );
    }

    #[test]
    fn eval_mod_negative_operands() {
        let expr = Op {
            left: Box::new(make_column(0)),
            right: Box::new(make_column(1)),
            op: BinaryOperator::Modulo,
            ty: DfType::Unknown,
        };
        // Rust (and MySQL/PostgreSQL) remainder preserves the sign of the dividend.
        assert_eq!(
            expr.eval(&[DfValue::from(-10), DfValue::from(3)]).unwrap(),
            DfValue::from(-1)
        );
        assert_eq!(
            expr.eval(&[DfValue::from(10), DfValue::from(-3)]).unwrap(),
            DfValue::from(1)
        );
        assert_eq!(
            expr.eval(&[DfValue::from(-10), DfValue::from(-3)]).unwrap(),
            DfValue::from(-1)
        );
    }

    #[test]
    fn eval_mod_unsigned() {
        let expr = Op {
            left: Box::new(make_column(0)),
            right: Box::new(make_column(1)),
            op: BinaryOperator::Modulo,
            ty: DfType::Unknown,
        };
        assert_eq!(
            expr.eval(&[DfValue::from(10u64), DfValue::from(3u64)])
                .unwrap(),
            DfValue::from(1u64)
        );
    }

    #[test]
    fn eval_mod_null_operand() {
        let expr = Op {
            left: Box::new(make_column(0)),
            right: Box::new(make_column(1)),
            op: BinaryOperator::Modulo,
            ty: DfType::Unknown,
        };
        assert_eq!(
            expr.eval(&[DfValue::None, DfValue::from(3)]).unwrap(),
            DfValue::None
        );
        assert_eq!(
            expr.eval(&[DfValue::from(10), DfValue::None]).unwrap(),
            DfValue::None
        );
    }

    #[test]
    fn eval_json_exists() {
        let expr = Op {
            left: Box::new(column_with_type(0, DfType::Jsonb)),
            right: Box::new(column_with_type(1, DfType::Text(Collation::Utf8))),
            op: BinaryOperator::JsonExists,
            ty: DfType::Bool,
        };
        assert_eq!(
            expr.eval(&[DfValue::from("{\"abc\": 42}"), DfValue::from("xyz")])
                .unwrap(),
            false.into()
        );
        assert_eq!(
            expr.eval(&[DfValue::from("{\"abc\": 42}"), DfValue::from("abc")])
                .unwrap(),
            true.into()
        );
        assert_eq!(
            expr.eval(&[DfValue::from("[\"abc\"]"), DfValue::from("abc")])
                .unwrap(),
            true.into()
        );
        assert_eq!(
            expr.eval(&[DfValue::from("[\"abc\"]"), DfValue::from("xyz")])
                .unwrap(),
            false.into()
        );
    }

    #[test]
    fn eval_json_exists_bad_types() {
        let expr = Op {
            left: Box::new(column_with_type(0, DfType::Jsonb)),
            right: Box::new(column_with_type(1, DfType::Text(Collation::Utf8))),
            op: BinaryOperator::JsonExists,
            ty: DfType::Bool,
        };
        expr.eval(&[DfValue::from("bad_json"), DfValue::from("abc")])
            .unwrap_err();
        expr.eval(&[DfValue::from("{\"abc\": 42}"), DfValue::from(67)])
            .unwrap_err();
    }

    #[test]
    fn eval_json_any_exists() {
        let expr = Op {
            left: Box::new(column_with_type(0, DfType::Jsonb)),
            right: Box::new(column_with_type(
                1,
                DfType::Array(Box::new(DfType::Text(Collation::Utf8))),
            )),
            op: BinaryOperator::JsonAnyExists,
            ty: DfType::Bool,
        };
        assert_eq!(
            expr.eval(&[
                DfValue::from("{\"abc\": 42}"),
                DfValue::from(vec![DfValue::from("uvw"), DfValue::from("xyz")])
            ])
            .unwrap(),
            false.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("{\"abc\": 42}"),
                DfValue::from(vec![DfValue::from("abc"), DfValue::from("def")])
            ])
            .unwrap(),
            true.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("[\"abc\"]"),
                DfValue::from(vec![DfValue::from("uvw"), DfValue::from("xyz")])
            ])
            .unwrap(),
            false.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("[\"abc\"]"),
                DfValue::from(vec![DfValue::from("abc"), DfValue::from("def")])
            ])
            .unwrap(),
            true.into()
        );
    }

    #[test]
    fn eval_json_any_exists_bad_types() {
        let expr = Op {
            left: Box::new(column_with_type(0, DfType::Jsonb)),
            right: Box::new(column_with_type(
                1,
                DfType::Array(Box::new(DfType::Text(Collation::Utf8))),
            )),
            op: BinaryOperator::JsonAnyExists,
            ty: DfType::Bool,
        };
        expr.eval(&[DfValue::from("bad_json"), DfValue::from("abc")])
            .unwrap_err();
        expr.eval(&[DfValue::from("{\"abc\": 42}"), DfValue::from(67)])
            .unwrap_err();
    }

    #[test]
    fn eval_json_all_exists() {
        let expr = Op {
            left: Box::new(column_with_type(0, DfType::Jsonb)),
            right: Box::new(column_with_type(
                1,
                DfType::Array(Box::new(DfType::Text(Collation::Utf8))),
            )),
            op: BinaryOperator::JsonAllExists,
            ty: DfType::Bool,
        };
        assert_eq!(
            expr.eval(&[
                DfValue::from("{\"abc\": 42, \"def\": 53}"),
                DfValue::from(vec![DfValue::from("uvw"), DfValue::from("xyz")])
            ])
            .unwrap(),
            false.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("{\"abc\": 42, \"def\": 53}"),
                DfValue::from(vec![DfValue::from("abc")])
            ])
            .unwrap(),
            true.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("{\"abc\": 42, \"def\": 53}"),
                DfValue::from(vec![DfValue::from("abc"), DfValue::from("def")])
            ])
            .unwrap(),
            true.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("{\"abc\": 42}"),
                DfValue::from(vec![DfValue::from("abc"), DfValue::from("def")])
            ])
            .unwrap(),
            false.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("{\"abc\": 42, \"def\": 53}"),
                DfValue::from(vec![
                    DfValue::from("abc"),
                    DfValue::from("def"),
                    DfValue::from("ghi")
                ])
            ])
            .unwrap(),
            false.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("[\"abc\", \"def\"]"),
                DfValue::from(vec![DfValue::from("uvw"), DfValue::from("xyz")])
            ])
            .unwrap(),
            false.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("[\"abc\", \"def\"]"),
                DfValue::from(vec![DfValue::from("abc")])
            ])
            .unwrap(),
            true.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("[\"abc\", \"def\"]"),
                DfValue::from(vec![DfValue::from("abc"), DfValue::from("def")])
            ])
            .unwrap(),
            true.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("[\"abc\"]"),
                DfValue::from(vec![DfValue::from("abc"), DfValue::from("def")])
            ])
            .unwrap(),
            false.into()
        );
        assert_eq!(
            expr.eval(&[
                DfValue::from("[\"abc\", \"def\"]"),
                DfValue::from(vec![
                    DfValue::from("abc"),
                    DfValue::from("def"),
                    DfValue::from("ghi")
                ])
            ])
            .unwrap(),
            false.into()
        );
    }

    #[test]
    fn eval_json_all_exists_bad_types() {
        let expr = Op {
            left: Box::new(column_with_type(0, DfType::Jsonb)),
            right: Box::new(column_with_type(
                1,
                DfType::Array(Box::new(DfType::Text(Collation::Utf8))),
            )),
            op: BinaryOperator::JsonAllExists,
            ty: DfType::Bool,
        };
        expr.eval(&[DfValue::from("bad_json"), DfValue::from("abc")])
            .unwrap_err();
        expr.eval(&[DfValue::from("{\"abc\": 42}"), DfValue::from(67)])
            .unwrap_err();
    }

    #[test]
    fn eval_json_concat() {
        let expr = Op {
            left: Box::new(column_with_type(0, DfType::Jsonb)),
            right: Box::new(column_with_type(1, DfType::Jsonb)),
            op: BinaryOperator::JsonConcat,
            ty: DfType::Jsonb,
        };

        let test_eval = |left, right| {
            expr.eval::<DfValue>(&[From::from(left), From::from(right)])
                .unwrap()
                .to_json()
                .unwrap()
        };

        // Test various valid cases

        let json_obj1 = json!({"abc": 1, "def": 2});
        let json_obj2 = json!({"xyz": 3, "def": 4});
        let expected = json!({"abc": 1, "def": 4, "xyz": 3});
        assert_eq!(test_eval(&json_obj1, &json_obj2), expected);

        let json_arr1 = json!([1, 2, 3]);
        let json_arr2 = json!([4, 5, 6]);
        let expected = json!([1, 2, 3, 4, 5, 6]);
        assert_eq!(test_eval(&json_arr1, &json_arr2), expected);

        let expected = json!([1, 2, 3, json_obj1]);
        assert_eq!(test_eval(&json_arr1, &json_obj1), expected);

        let expected = json!([99, 100]);
        assert_eq!(test_eval(&json!([99]), &json!([100])), expected);

        // Test error conditions

        expr.eval(&[DfValue::from("bad_json"), DfValue::from("42")])
            .unwrap_err();

        // A NULL operand yields NULL rather than an error.
        assert_eq!(
            expr.eval(&[DfValue::None, DfValue::from("\"valid_json\"")])
                .unwrap(),
            DfValue::None
        );
    }

    #[test]
    fn eval_json_subtract() {
        let expr = Op {
            left: Box::new(column_with_type(0, DfType::Jsonb)),
            right: Box::new(column_with_type(1, DfType::Unknown)),
            op: BinaryOperator::JsonSubtract,
            ty: DfType::Jsonb,
        };

        assert_eq!(
            expr.eval(&[DfValue::from(r#"["a","b","c"]"#), DfValue::from(1)])
                .unwrap(), // Subtracting index 1 should remove the second element of the array
            DfValue::from(r#"["a","c"]"#)
        );

        assert_eq!(
            expr.eval(&[DfValue::from(r#"["a","b","c"]"#), DfValue::from(-1)])
                .unwrap(), // Subtracting index -1 should remove the last element
            DfValue::from(r#"["a","b"]"#)
        );

        assert_eq!(
            expr.eval(&[DfValue::from(r#"["a","b","c"]"#), DfValue::from(3)])
                .unwrap(), // Out of bounds indexes should return same JSON as-is
            DfValue::from(r#"["a","b","c"]"#)
        );

        assert_eq!(
            expr.eval(&[DfValue::from(r#"["a","b","c"]"#), DfValue::from("b")])
                .unwrap(), // Subtracting a string should remove it from the array
            DfValue::from(r#"["a","c"]"#)
        );

        assert_eq!(
            expr.eval(&[DfValue::from(r#"["a","b","b"]"#), DfValue::from("b")])
                .unwrap(), // Subtracting a string should remove multiple copies if present
            DfValue::from(r#"["a"]"#)
        );

        assert_eq!(
            expr.eval(&[DfValue::from(r#"["a","b","c"]"#), DfValue::from("d")])
                .unwrap(), // Subtracting a string that's not present should be a no-op
            DfValue::from(r#"["a","b","c"]"#)
        );

        assert_eq!(
            expr.eval(&[DfValue::from(r#"{"a": 1, "b": 2}"#), DfValue::from("b")])
                .unwrap(), // Subtracting a string should remove that key from the object
            DfValue::from(r#"{"a":1}"#)
        );

        assert_eq!(
            expr.eval(&[DfValue::from(r#"{"a": 1, "b": 2}"#), DfValue::from("c")])
                .unwrap(), // Subtracting a string that's not a key should be a no-op
            DfValue::from(r#"{"a":1,"b":2}"#)
        );

        assert_eq!(
            expr.eval(&[
                DfValue::from(r#"["a","b","c"]"#),
                DfValue::from(vec![DfValue::from("a"), DfValue::from("c")])
            ])
            .unwrap(), // Subtracting str array from JSON array should remove all array elems
            DfValue::from(r#"["b"]"#)
        );

        assert_eq!(
            expr.eval(&[
                DfValue::from(r#"["a","a","b","c","c"]"#),
                DfValue::from(vec![DfValue::from("a"), DfValue::from("c")])
            ])
            .unwrap(), // Subtracting str array from JSON array should remove duplicate array elems
            DfValue::from(r#"["b"]"#)
        );

        assert_eq!(
            expr.eval(&[
                DfValue::from(r#"["a","b","c"]"#),
                DfValue::from(vec![DfValue::from("c"), DfValue::from("d")])
            ])
            .unwrap(), // Subtracting str array from JSON array should ignore non-present elems
            DfValue::from(r#"["a","b"]"#)
        );

        assert_eq!(
            expr.eval(&[
                DfValue::from(r#"{"a": 1, "b": 2, "c": 3}"#),
                DfValue::from(vec![DfValue::from("a"), DfValue::from("c")])
            ])
            .unwrap(), // Subtracting str array from JSON object should remove all keys
            DfValue::from(r#"{"b":2}"#)
        );

        assert_eq!(
            expr.eval(&[
                DfValue::from(r#"{"a": 1, "b": 2, "c": 3}"#),
                DfValue::from(vec![DfValue::from("c"), DfValue::from("d")])
            ])
            .unwrap(), // Subtracting str array from JSON obj should ignore non-present keys
            DfValue::from(r#"{"a":1,"b":2}"#)
        );

        expr.eval(&[DfValue::from("bad_json"), DfValue::from("abc")])
            .unwrap_err(); // Passing in bad JSON should error out

        expr.eval(&[DfValue::from(r#"["a","b","c"]"#), DfValue::Float(123.456)])
            .unwrap_err(); // Passing in a RHS that's not an int, string, or array should error out

        expr.eval(&[DfValue::from("42"), DfValue::from("abc")])
            .unwrap_err(); // Subtracting a string from a non-array, non-object JSON value is an error

        expr.eval(&[
            DfValue::from("42"),
            DfValue::from(vec![DfValue::from("c"), DfValue::from("d")]),
        ])
        .unwrap_err(); // Subtracting an array from a non-array, non-object JSON value is an error
    }

    #[test]
    fn eval_comparisons() {
        let dt = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2009, 10, 17).unwrap(),
            NaiveTime::from_hms_opt(12, 0, 0).unwrap(),
        );
        let text_dt: DfValue = "2009-10-17 12:00:00".into();
        let text_less_dt: DfValue = "2009-10-16 12:00:00".into();

        macro_rules! assert_op {
            ($binary_op:expr, $value:expr, $expected:expr) => {
                let expr = Op {
                    left: Box::new(column_with_type(0, DfType::DEFAULT_TEXT)),
                    right: Box::new(make_literal($value)),
                    op: $binary_op,
                    ty: DfType::Unknown,
                };
                assert_eq!(
                    expr.eval::<DfValue>(&[dt.into()]).unwrap(),
                    $expected.into()
                );
            };
        }
        assert_op!(BinaryOperator::Less, text_less_dt.clone(), 0u8);
        assert_op!(BinaryOperator::Less, text_dt.clone(), 0u8);
        assert_op!(BinaryOperator::LessOrEqual, text_less_dt.clone(), 0u8);
        assert_op!(BinaryOperator::LessOrEqual, text_dt.clone(), 1u8);
        assert_op!(BinaryOperator::Greater, text_less_dt.clone(), 1u8);
        assert_op!(BinaryOperator::Greater, text_dt.clone(), 0u8);
        assert_op!(BinaryOperator::GreaterOrEqual, text_less_dt.clone(), 1u8);
        assert_op!(BinaryOperator::GreaterOrEqual, text_dt.clone(), 1u8);
        assert_op!(BinaryOperator::Equal, text_less_dt, 0u8);
        assert_op!(BinaryOperator::Equal, text_dt, 1u8);
    }

    #[test]
    fn eval_op_any() {
        assert_eq!(
            eval_expr("1 = any('{1,2,3}')", readyset_sql::Dialect::PostgreSQL),
            true.into()
        );
        assert_eq!(
            eval_expr(
                "1 = any('{1,2,3}'::int[])",
                readyset_sql::Dialect::PostgreSQL
            ),
            true.into()
        );
        assert_eq!(
            eval_expr("4 = any('{1,2,3}')", readyset_sql::Dialect::PostgreSQL),
            false.into()
        );
        assert_eq!(
            eval_expr(
                "1 = any('{{1,2},{3,4}}')",
                readyset_sql::Dialect::PostgreSQL
            ),
            true.into()
        );
        assert_eq!(
            eval_expr(
                "7 > any('{{1,2},{3,4}}')",
                readyset_sql::Dialect::PostgreSQL
            ),
            true.into()
        );
        assert_eq!(
            eval_expr(
                r#"'abc' ILIKE any('{"aBC","def"}')"#,
                readyset_sql::Dialect::PostgreSQL
            ),
            true.into()
        );
        assert_eq!(
            eval_expr("1 = any(null)", readyset_sql::Dialect::PostgreSQL),
            DfValue::None
        );
    }

    #[test]
    fn eval_op_all() {
        assert_eq!(
            eval_expr(
                "1 = all('{1,2,3}'::int[])",
                readyset_sql::Dialect::PostgreSQL
            ),
            false.into()
        );
        assert_eq!(
            eval_expr("4 = all('{4,4}'::int[])", readyset_sql::Dialect::PostgreSQL),
            true.into()
        );
        assert_eq!(
            eval_expr(
                "1 = all('{{1,1},{1,1}}'::int[])",
                readyset_sql::Dialect::PostgreSQL
            ),
            true.into()
        );
        assert_eq!(
            eval_expr(
                "7 > all('{{1,2},{3,4}}'::int[])",
                readyset_sql::Dialect::PostgreSQL
            ),
            true.into()
        );
        assert_eq!(
            eval_expr(
                r#"'abc' ILIKE all('{"aBC"}')"#,
                readyset_sql::Dialect::PostgreSQL
            ),
            true.into()
        );
        assert_eq!(
            eval_expr("1 = all(null)", readyset_sql::Dialect::PostgreSQL),
            DfValue::None
        );
    }

    #[test]
    fn eval_cast() {
        let expr = Cast {
            expr: Box::new(make_column(0)),
            ty: DfType::Int,
            null_on_failure: false,
            dialect: Dialect::DEFAULT_MYSQL,
        };
        assert_eq!(
            expr.eval::<DfValue>(&["1".into(), "2".into()]).unwrap(),
            1i32.into()
        );
    }

    #[test]
    fn cast_to_char_with_multibyte_truncation() {
        assert_eq!(
            eval_expr("CAST('é' AS CHAR(1))", readyset_sql::Dialect::MySQL),
            DfValue::from("é")
        );
    }

    #[test]
    fn value_truthiness() {
        assert_eq!(
            Expr::Op {
                left: Box::new(make_literal(1.into())),
                op: BinaryOperator::And,
                right: Box::new(make_literal(3.into())),
                ty: DfType::Unknown,
            }
            .eval::<DfValue>(&[])
            .unwrap(),
            1.into()
        );

        assert_eq!(
            Expr::Op {
                left: Box::new(make_literal(1.into())),
                op: BinaryOperator::And,
                right: Box::new(make_literal(0.into())),
                ty: DfType::Unknown,
            }
            .eval::<DfValue>(&[])
            .unwrap(),
            0.into()
        );
    }

    #[test]
    fn and_or_three_valued_logic() {
        for dialect in [MySQL, PostgreSQL] {
            for (expr, expected) in [
                ("NULL AND FALSE", DfValue::from(false)),
                ("FALSE AND NULL", DfValue::from(false)),
                ("NULL AND TRUE", DfValue::None),
                ("TRUE AND NULL", DfValue::None),
                ("NULL AND NULL", DfValue::None),
                ("NULL OR TRUE", DfValue::from(true)),
                ("TRUE OR NULL", DfValue::from(true)),
                ("NULL OR FALSE", DfValue::None),
                ("FALSE OR NULL", DfValue::None),
                ("NULL OR NULL", DfValue::None),
                ("NOT (NULL AND FALSE)", DfValue::from(true)),
                ("(NULL AND FALSE) IS NULL", DfValue::from(false)),
            ] {
                assert_eq!(eval_expr(expr, dialect), expected, "{expr} ({dialect:?})");
            }
        }
    }

    #[test]
    fn eval_case_when_single_branch() {
        let expr = Expr::CaseWhen {
            branches: vec![CaseWhenBranch {
                condition: Op {
                    left: Box::new(column_with_type(0, DfType::Int)),
                    op: BinaryOperator::Equal,
                    right: Box::new(make_literal(1.into())),
                    ty: DfType::Bool,
                },
                body: make_literal("yes".into()),
            }],
            else_expr: Box::new(make_literal("no".into())),
            ty: DfType::Unknown,
        };

        assert_eq!(expr.eval::<DfValue>(&[1.into()]), Ok(DfValue::from("yes")));

        assert_eq!(
            expr.eval::<DfValue>(&[DfValue::from(8)]),
            Ok(DfValue::from("no"))
        );
    }

    #[test]
    fn eval_case_when_multiple_branches() {
        let expr = Expr::CaseWhen {
            branches: vec![
                CaseWhenBranch {
                    condition: Op {
                        left: Box::new(column_with_type(0, DfType::Int)),
                        op: BinaryOperator::Equal,
                        right: Box::new(make_literal(1.into())),
                        ty: DfType::Bool,
                    },
                    body: make_literal("one".into()),
                },
                CaseWhenBranch {
                    condition: Op {
                        left: Box::new(column_with_type(0, DfType::Int)),
                        op: BinaryOperator::Equal,
                        right: Box::new(make_literal(2.into())),
                        ty: DfType::Bool,
                    },
                    body: make_literal("two".into()),
                },
            ],
            else_expr: Box::new(make_literal("other".into())),
            ty: DfType::Unknown,
        };

        assert_eq!(expr.eval::<DfValue>(&[1.into()]), Ok(DfValue::from("one")));
        assert_eq!(expr.eval::<DfValue>(&[2.into()]), Ok(DfValue::from("two")));

        assert_eq!(
            expr.eval::<DfValue>(&[DfValue::from(8)]),
            Ok(DfValue::from("other"))
        );
    }

    #[test]
    fn like_expr() {
        let expr = Expr::Op {
            left: Box::new(make_literal("foo".into())),
            op: BinaryOperator::Like,
            right: Box::new(make_literal("f%".into())),
            ty: DfType::Unknown,
        };
        let res = expr.eval::<DfValue>(&[]).unwrap();
        assert!(res.is_truthy());
    }

    #[test]
    fn like_null() {
        let expr = Expr::lower(
            parse_expr(readyset_sql::Dialect::PostgreSQL, "a LIKE 'abc'").unwrap(),
            Dialect::DEFAULT_POSTGRESQL,
            &resolve_columns(|c| {
                if c == "a".into() {
                    Ok((0, DfType::DEFAULT_TEXT))
                } else {
                    internal!()
                }
            }),
        )
        .unwrap();
        let res = expr.eval(&[DfValue::None]).unwrap();
        assert_eq!(res, DfValue::None)
    }

    #[test]
    fn string_is_null() {
        let expr = Expr::lower(
            parse_expr(readyset_sql::Dialect::MySQL, "'foobar' is null").unwrap(),
            Dialect::DEFAULT_MYSQL,
            &no_op_lower_context(),
        )
        .unwrap();
        let res = expr.eval::<&DfValue>(&[]).unwrap();
        assert_eq!(res, DfValue::Int(0))
    }

    #[test]
    fn string_is_not_null() {
        let expr = Expr::lower(
            parse_expr(readyset_sql::Dialect::MySQL, "'foobar' is not null").unwrap(),
            Dialect::DEFAULT_MYSQL,
            &no_op_lower_context(),
        )
        .unwrap();
        let res = expr.eval::<&DfValue>(&[]).unwrap();
        assert_eq!(res, DfValue::Int(1))
    }

    #[test]
    fn null_is_null() {
        let expr = Expr::lower(
            parse_expr(readyset_sql::Dialect::MySQL, "null is null").unwrap(),
            Dialect::DEFAULT_MYSQL,
            &no_op_lower_context(),
        )
        .unwrap();
        let res = expr.eval::<&DfValue>(&[]).unwrap();
        assert_eq!(res, DfValue::Int(1))
    }

    #[test]
    fn null_is_not_null() {
        let expr = Expr::lower(
            parse_expr(readyset_sql::Dialect::MySQL, "null is not null").unwrap(),
            Dialect::DEFAULT_MYSQL,
            &no_op_lower_context(),
        )
        .unwrap();
        let res = expr.eval::<&DfValue>(&[]).unwrap();
        assert_eq!(res, DfValue::Int(0))
    }

    #[test]
    fn enum_eq_string_postgres() {
        let expr = Expr::lower(
            parse_expr(readyset_sql::Dialect::PostgreSQL, "a = 'a'").unwrap(),
            Dialect::DEFAULT_POSTGRESQL,
            &resolve_columns(|c| {
                if c == "a".into() {
                    Ok((
                        0,
                        DfType::from_enum_variants(
                            ["a".into(), "b".into(), "c".into()],
                            Some(PgEnumMetadata {
                                name: "abc".into(),
                                schema: "public".into(),
                                oid: 12345,
                                array_oid: 12344,
                            }),
                        ),
                    ))
                } else {
                    internal!()
                }
            }),
        )
        .unwrap();

        let true_res = expr.eval(&[DfValue::from(1)]).unwrap();
        assert_eq!(true_res, true.into());

        let false_res = expr.eval(&[DfValue::from(2)]).unwrap();
        assert_eq!(false_res, false.into());
    }

    #[test]
    fn array_expression() {
        let res = eval_expr(
            "ARRAY[[1, '2'::int], array[3, 4]]",
            readyset_sql::Dialect::PostgreSQL,
        );

        assert_eq!(
            res,
            DfValue::from(
                readyset_data::Array::from_lower_bounds_and_contents(
                    [1, 1],
                    ArrayD::from_shape_vec(
                        IxDyn(&[2, 2]),
                        vec![
                            DfValue::from(1),
                            DfValue::from(2),
                            DfValue::from(3),
                            DfValue::from(4),
                        ]
                    )
                    .unwrap()
                )
                .unwrap()
            )
        )
    }

    /// Only sqlparser parses `DISTINCT FROM`, so these evaluate under `OnlySqlparser` rather
    /// than the default both-parser preset.
    #[test]
    fn eval_is_distinct_from() {
        #[track_caller]
        fn eval(expr: &str) -> DfValue {
            expr_unwrap(
                try_eval_expr_with_preset(expr, PostgreSQL, ParsingPreset::OnlySqlparser),
                expr,
            )
        }

        #[track_caller]
        fn test(lhs: &str, rhs: &str, distinct: bool) {
            let expr = format!("{lhs} IS DISTINCT FROM {rhs}");
            assert_eq!(
                eval(&expr),
                distinct.into(),
                "incorrect result for `{expr}`"
            );

            let expr = format!("{lhs} IS NOT DISTINCT FROM {rhs}");
            assert_eq!(
                eval(&expr),
                (!distinct).into(),
                "incorrect result for `{expr}`"
            );
        }

        #[track_caller]
        fn test_stmt(unbracketed: &str, bracketed: &str, expected: bool) {
            assert_eq!(
                eval(unbracketed),
                expected.into(),
                "incorrect result for `{unbracketed}`"
            );
            assert_eq!(
                eval(unbracketed),
                eval(bracketed),
                "`{unbracketed}` should read as `{bracketed}`"
            );
        }

        test("1", "1", false);
        test("1", "2", true);
        test("'a'", "'a'", false);
        test("'a'", "'b'", true);

        // Unlike `=`, the comparison is null-safe on both sides.
        test("null", "null", false);
        test("null", "1", true);
        test("1", "null", true);

        // Operands are reconciled the way `=` reconciles them, so values that compare equal across
        // types are not distinct. Verified against PostgreSQL 15.
        test("1.0::double precision", "1", false);
        test("1::int", "'1'", false);
        test("2.5::numeric", "2.5::double precision", false);
        test("1::bigint", "1::smallint", false);
        test("true::boolean", "'true'", false);

        // `IS [NOT] DISTINCT FROM` binds tighter than `AND` and `OR`, so a following conjunct stays
        // outside the right operand and keeps filtering.
        //
        // Each case is chosen so that grouping the conjunct into the operand instead would yield the
        // opposite value, making the assertion sensitive to the precedence rather than to the
        // operands alone. Every unbracketed form is checked against its explicitly bracketed
        // counterpart, which is how PostgreSQL reads it.
        test_stmt(
            "true IS DISTINCT FROM false AND false",
            "(true IS DISTINCT FROM false) AND false",
            false,
        );
        test_stmt(
            "true IS DISTINCT FROM false AND false",
            "true IS DISTINCT FROM (false) AND false",
            false,
        );
        test_stmt(
            "true IS DISTINCT FROM false OR true",
            "(true IS DISTINCT FROM false) OR true",
            true,
        );
        test_stmt(
            "false IS NOT DISTINCT FROM true AND false",
            "(false IS NOT DISTINCT FROM true) AND false",
            false,
        );
        test_stmt(
            "false IS NOT DISTINCT FROM true OR true",
            "(false IS NOT DISTINCT FROM true) OR true",
            true,
        );
    }

    /// The predicate that motivates unquoting `->>`, parsing PostgreSQL booleans
    /// and supporting `IS DISTINCT FROM`: a row carrying an explicit `false` must survive.
    #[test]
    fn eval_json_bool_is_distinct_from() {
        #[track_caller]
        fn test(props: &str, expected: bool) {
            let expr = format!("('{props}'::json ->> 'is_break')::boolean IS DISTINCT FROM true");
            assert_eq!(
                expr_unwrap(
                    try_eval_expr_with_preset(&expr, PostgreSQL, ParsingPreset::OnlySqlparser),
                    &expr
                ),
                expected.into(),
                "incorrect result for `{expr}`"
            );
        }

        test(r#"{"is_break": false}"#, true);
        test(r#"{"is_break": true}"#, false);
        test(r#"{"other": 1}"#, true);

        // A NULL column extracts as NULL, and NULL IS DISTINCT FROM true.
        let expr = "(NULL::json ->> 'is_break')::boolean IS DISTINCT FROM true";
        assert_eq!(
            expr_unwrap(
                try_eval_expr_with_preset(expr, PostgreSQL, ParsingPreset::OnlySqlparser),
                expr
            ),
            true.into(),
            "incorrect result for `{expr}`"
        );
    }

    /// Every JSON operator is strict: a NULL on either side yields NULL rather than an error.
    #[test]
    fn eval_json_operators_with_null_operand() {
        for expr in [
            "NULL::json -> 'k'",
            "NULL::json ->> 'k'",
            "NULL::json -> 0",
            "NULL::json #> '{k}'",
            "NULL::json #>> '{k}'",
            "NULL::jsonb ? 'k'",
            "NULL::jsonb ?| '{k}'",
            "NULL::jsonb ?& '{k}'",
            "NULL::jsonb @> '{}'",
            "NULL::jsonb <@ '{}'",
            "NULL::jsonb || '{}'",
            "NULL::jsonb - 'k'",
            "NULL::jsonb #- '{k}'",
            r#"'{"k": 1}'::json -> NULL::text"#,
            r#"'{"k": 1}'::json ->> NULL::text"#,
            r#"'{"k": 1}'::jsonb ? NULL::text"#,
            r#"'{"k": 1}'::jsonb @> NULL::jsonb"#,
            r#"'{"k": 1}'::jsonb - NULL::text"#,
        ] {
            assert_eq!(
                eval_expr(expr, PostgreSQL),
                DfValue::None,
                "incorrect result for `{expr}`"
            );
        }
    }

    /// Tests evaluation of `JsonKeyExtract` and `JsonKeyExtractText` binary ops.
    #[test]
    fn eval_json_key_extract() {
        #[track_caller]
        fn test(json: &str, key: &str, expected_json: &str, expected_text: &str) {
            // The ops locate the same value; `->>` renders strings unquoted.
            for (op, expected) in [("->", expected_json), ("->>", expected_text)] {
                for json_type in ["json", "jsonb"] {
                    let expr = format!("'{json}'::{json_type} {op} {key}");
                    assert_eq!(
                        eval_expr(&expr, PostgreSQL),
                        expected.into(),
                        "incorrect result for `{expr}`"
                    );
                }
            }
        }

        let array = "[\"world\", 123]";
        test(array, "0", "\"world\"", "world");
        test(array, "1", "123", "123");

        let object = r#"{ "hello": "world", "abc": 123 }"#;
        test(object, "'hello'::text", "\"world\"", "world");
        test(object, "'abc'::char(3)", "123", "123");

        // Strings are unescaped rather than merely unwrapped.
        test(
            r#"{ "k": "a\"b\nc" }"#,
            "'k'::text",
            r#""a\"b\nc""#,
            "a\"b\nc",
        );

        // Nested containers keep their JSON text under both operators, re-rendered compactly.
        // PostgreSQL instead echoes `json` byte for byte, so it agrees only when the input is
        // already compact, and re-renders `jsonb` as `{"a": 1}`, which it always disagrees with.
        // Container rendering is a separate concern from the text extraction under test here.
        test(r#"{"k":{"a":1}}"#, "'k'::text", r#"{"a":1}"#, r#"{"a":1}"#);

        // A JSON null extracts as JSON `null` but as SQL NULL in the text form.
        for json_type in ["json", "jsonb"] {
            assert_eq!(
                eval_expr(
                    &format!(r#"'{{"k": null}}'::{json_type} -> 'k'::text"#),
                    PostgreSQL
                ),
                "null".into()
            );
            assert_eq!(
                eval_expr(
                    &format!(r#"'{{"k": null}}'::{json_type} ->> 'k'::text"#),
                    PostgreSQL
                ),
                DfValue::None
            );
        }
    }

    /// Tests evaluation of `JsonKeyPathExtract` and `JsonKeyPathExtractText` binary ops.
    #[test]
    fn eval_json_key_path_extract() {
        #[track_caller]
        fn test(json: &str, key: &str, expected_json: Option<&str>, expected_text: Option<&str>) {
            // The ops locate the same value; `#>>` renders strings unquoted.
            for (op, expected) in [("#>", expected_json), ("#>>", expected_text)] {
                for json_type in ["json", "jsonb"] {
                    let expr = format!("'{json}'::{json_type} {op} {key}");
                    assert_eq!(
                        eval_expr(&expr, PostgreSQL),
                        expected.into(),
                        "incorrect result for `{expr}`"
                    );
                }
            }
        }

        let array = "[[\"world\", 123]]";

        test(array, "array['1']", None, None);
        test(array, "array[null::text]", None, None);

        test(array, "array['0', '0']", Some("\"world\""), Some("world"));
        test(array, "array['0', '1']", Some("123"), Some("123"));
        test(array, "array['0', '   1']", Some("123"), Some("123"));
        test(array, "array['0', '2']", None, None);
        test(array, "array['0', null::text]", None, None);

        let object = r#"{ "hello": ["world"], "abc": [123] }"#;

        test(object, "array[null::text]", None, None);
        test(object, "array['world']", None, None);

        test(
            object,
            "array['hello', '0']",
            Some("\"world\""),
            Some("world"),
        );
        test(object, "array['hello', '1']", None, None);
        test(object, "array['hello', null::text]", None, None);

        test(
            object,
            "array['abc'::char(3), '0']",
            Some("123"),
            Some("123"),
        );
        test(object, "array['abc'::char(3), null::text]", None, None);
    }

    /// Tests evaluation of `JsonSubtractPath` binary ops.
    #[test]
    fn eval_json_subtract_path() {
        #[track_caller]
        fn test(json: &str, key: &str, expected: &str) {
            // Normalize formatting.
            let expected = normalize_json(expected);

            let expr = format!("'{json}'::jsonb #- {key}");
            assert_eq!(
                eval_expr(&expr, PostgreSQL),
                expected.into(),
                "incorrect result for `{expr}`"
            );
        }

        let array = "[[\"world\", 123]]";
        test(array, "array['0']", "[]");
        test(array, "array['0', '0']", "[[123]]");
        test(array, "array['0', '1']", "[[\"world\"]]");
        test(array, "array['1']", array);
        test(array, "array['0', '2']", array);

        let object = r#"{ "hello": ["world"], "abc": [123] }"#;
        test(object, "array['hello']", r#"{ "abc": [123] }"#);
        test(
            object,
            "array['hello', '0']",
            r#"{ "hello": [], "abc": [123] }"#,
        );
        test(object, "array['abc'::char(3)]", r#"{ "hello": ["world"] }"#);
        test(
            object,
            "array['abc'::char(3), '0']",
            r#"{ "hello": ["world"], "abc": [] }"#,
        );
        test(object, "array['world']", object);
        test(object, "array['hello', '1']", object);

        // Remove leaf nodes:
        test("[[1]]", "array['0', '0']", "[[]]");
        test("[{ \"abc\": 1 }]", "array['0', 'abc']", "[{}]");
        test("{ \"abc\": [1] }", "array['abc', '0']", "{ \"abc\": [] }");
    }

    #[test]
    fn eval_jsonb_pretty() {
        let input = r#"[{"f1": 1, "f2": null}, 2]"#;
        let expected = r#"[
    {
        "f1": 1,
        "f2": null
    },
    2
]"#;

        let result = eval_expr(&format!("jsonb_pretty('{input}')"), PostgreSQL);
        assert_eq!(result, expected.into())
    }

    /// Tests evaluation of `JsonContains` and `JsonContainedIn` binary ops.
    mod json_contains {
        use pretty_assertions::assert_eq;

        use super::*;

        #[track_caller]
        fn test(parent: &str, child: &str, expected: bool) {
            for expr in [
                format!("'{parent}'::jsonb @> '{child}'::jsonb"),
                format!("'{child}'::jsonb <@ '{parent}'::jsonb"),
            ] {
                assert_eq!(
                    eval_expr(&expr, PostgreSQL),
                    expected.into(),
                    "incorrect result for `{expr}`"
                );
            }
        }

        #[test]
        fn postgresql_docs_examples() {
            // Examples in https://www.postgresql.org/docs/current/datatype-json.html#JSON-CONTAINMENT
            test("\"foo\"", "\"foo\"", true);

            test("[1, 2, 3]", "[1, 3]", true);
            test("[1, 2, 3]", "[3, 1]", true);
            test("[1, 2, 3]", "[1, 2, 2]", true);

            test(
                r#"{"product": "PostgreSQL", "version": 9.4, "jsonb": true}"#,
                r#"{"version": 9.4}"#,
                true,
            );

            test("[1, 2, [1, 3]]", "[1, 3]", false);
            test("[1, 2, [1, 3]]", "[[1, 3]]", true);

            test(r#"{"foo": {"bar": "baz"}}"#, r#"{"bar": "baz"}"#, false);
            test(r#"{"foo": {"bar": "baz"}}"#, r#"{"foo": {}}"#, true);

            test(r#"["foo", "bar"]"#, "\"bar\"", true);
            test("\"bar\"", "[\"bar\"]", false);
        }

        #[test]
        fn edge_cases() {
            test("[]", "[]", true);
            test("{}", "{}", true);

            test("[[]]", "[]", true);
            test("[]", "[[]]", false);

            test("[{}]", "[]", true);
            test("[]", "[{}]", false);
        }

        #[test]
        fn float_semantics() {
            // `JsonNumber` does not handle -0.0 when `arbitrary_precision` is enabled.
            test("0.0", "-0.0", true);
            test("-0.0", "0.0", true);
            test("[0.0]", "-0.0", true);
            test("[-0.0]", "0.0", true);
            test("[0.0]", "[-0.0]", true);
            test("[-0.0]", "[0.0]", true);

            // FIXME(ENG-2080): `serde_json::Number` does not compare exponents and decimals
            // correctly when `arbitrary_precision` is enabled.
            // test("0.1", "1.0e-1", true);
        }
    }

    mod array_operators {
        use pretty_assertions::assert_eq;
        use readyset_data::Array;

        use super::*;

        #[test]
        fn eval_array_contains() {
            assert_eq!(
                eval_expr(
                    "ARRAY[0,10,20] @> ARRAY[10,20]",
                    readyset_sql::Dialect::PostgreSQL
                ),
                true.into()
            );
            assert_eq!(
                eval_expr("ARRAY[1,2] @> ARRAY[3]", readyset_sql::Dialect::PostgreSQL),
                false.into()
            );
            // Empty array is contained by anything
            assert_eq!(
                eval_expr(
                    "ARRAY[1,2,3] @> '{}'::int[]",
                    readyset_sql::Dialect::PostgreSQL
                ),
                true.into()
            );
            // Order doesn't matter
            assert_eq!(
                eval_expr(
                    "ARRAY[1,4,3] @> ARRAY[3,1]",
                    readyset_sql::Dialect::PostgreSQL
                ),
                true.into()
            );
        }

        #[test]
        fn eval_array_contained_in() {
            assert_eq!(
                eval_expr(
                    "ARRAY[10,20] <@ ARRAY[0,10,20]",
                    readyset_sql::Dialect::PostgreSQL
                ),
                true.into()
            );
            assert_eq!(
                eval_expr("ARRAY[3] <@ ARRAY[1,2]", readyset_sql::Dialect::PostgreSQL),
                false.into()
            );
        }

        #[test]
        fn eval_array_concat() {
            assert_eq!(
                eval_expr(
                    "ARRAY[1,2] || ARRAY[3,4]",
                    readyset_sql::Dialect::PostgreSQL
                ),
                DfValue::from(Array::from(vec![
                    DfValue::from(1),
                    DfValue::from(2),
                    DfValue::from(3),
                    DfValue::from(4),
                ]))
            );
        }

        #[test]
        fn eval_array_contains_null_propagation() {
            assert_eq!(
                eval_expr("null @> ARRAY[1]", readyset_sql::Dialect::PostgreSQL),
                DfValue::None
            );
            assert_eq!(
                eval_expr("ARRAY[1] @> null", readyset_sql::Dialect::PostgreSQL),
                DfValue::None
            );
        }

        #[test]
        fn eval_array_contained_in_null_propagation() {
            assert_eq!(
                eval_expr("null <@ ARRAY[1]", readyset_sql::Dialect::PostgreSQL),
                DfValue::None
            );
            assert_eq!(
                eval_expr("ARRAY[1] <@ null", readyset_sql::Dialect::PostgreSQL),
                DfValue::None
            );
        }

        #[test]
        fn eval_array_concat_null_propagation() {
            assert_eq!(
                eval_expr("null || ARRAY[1]", readyset_sql::Dialect::PostgreSQL),
                DfValue::None
            );
            assert_eq!(
                eval_expr("ARRAY[1] || null", readyset_sql::Dialect::PostgreSQL),
                DfValue::None
            );
        }

        #[test]
        fn eval_string_concat() {
            assert_eq!(
                eval_expr("'hello' || ' world'", readyset_sql::Dialect::PostgreSQL),
                DfValue::from("hello world")
            );
        }

        #[test]
        fn eval_string_concat_null_propagation() {
            assert_eq!(
                eval_expr("null || 'world'", readyset_sql::Dialect::PostgreSQL),
                DfValue::None
            );
            assert_eq!(
                eval_expr("'hello' || null", readyset_sql::Dialect::PostgreSQL),
                DfValue::None
            );
        }

        /// `ARRAY[1,2,3] IN (ARRAY[1,2,3], ARRAY[4,5,6])` should evaluate to true via
        /// element-wise equality, not string comparison (REA-6335).
        #[test]
        fn eval_array_in_list() {
            assert_eq!(
                eval_expr(
                    "ARRAY[1,2,3] IN (ARRAY[1,2,3], ARRAY[4,5,6])",
                    readyset_sql::Dialect::PostgreSQL
                ),
                true.into()
            );
            assert_eq!(
                eval_expr(
                    "ARRAY[1,2,3] IN (ARRAY[4,5,6], ARRAY[7,8,9])",
                    readyset_sql::Dialect::PostgreSQL
                ),
                false.into()
            );
        }
    }

    #[test]
    fn mysql_quotient_digits_round_up_to_whole_words() {
        // 1 / 3, 1.0 / 3, 1.00 / 3.00, and 1.12345678 / 3. The last adds only 3 digits, since
        // rounding its 8 digits up to 9 already added one.
        assert_eq!(mysql_quotient_digits(0, 0, 0), 9);
        assert_eq!(mysql_quotient_digits(1, 0, 0), 9);
        assert_eq!(mysql_quotient_digits(2, 2, 0), 18);
        assert_eq!(mysql_quotient_digits(8, 0, 0), 18);
        // A quotient has at most 81 digits, so 9 digits before the point leave 72 after it, and 37
        // leave 36.
        assert_eq!(mysql_quotient_digits(36, 36, 9), 72);
        assert_eq!(mysql_quotient_digits(36, 36, 37), 36);
    }
}
