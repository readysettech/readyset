use std::borrow::Borrow;
use std::cmp::Ordering;
use std::fmt::{self, Write};
use std::ops::{Add, Sub};
use std::str::FromStr;

use chrono::{
    Datelike, Duration, FixedOffset, Month, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone,
    Timelike, Weekday,
};
use chrono_tz::Tz;
use itertools::Either;
use mysql_time::MySqlTime;
use num_traits::cast::FromPrimitive;
use postgres_types::Timestamp;
use readyset_data::dialect::SqlEngine;
use readyset_data::{Array, Collation, DfType, DfValue, TimestampTz};
use readyset_decimal::{Decimal, RoundingMode};
use readyset_errors::{internal, invalid_query_err, unsupported, ReadySetError, ReadySetResult};
use readyset_sql::ast::{TimeInterval, TimestampField};
use readyset_util::math::integer_rnd;
use serde_json::Value as JsonValue;
use test_strategy::Arbitrary;
use vec1::Vec1;

use crate::{BuiltinFunction, Dialect, Expr};
use readyset_spatial::{try_get_mysql_spatial_text, try_get_postgis_spatial_text};

const MICROS_IN_SECOND: u32 = 1_000_000;
const MILLIS_IN_SECOND: u32 = 1_000;
const NANOS_IN_MICRO: u32 = 1_000;
const NANOS_IN_SECOND: u32 = 1_000_000_000;
const NANOS_IN_MILLI: u32 = 1_000_000;
const SECONDS_IN_HOUR: u64 = 60 * 60;
const SECONDS_IN_MINUTE: u64 = 60;
const SECONDS_IN_DAY: u64 = SECONDS_IN_HOUR * 24;
const MINUTES_IN_HOUR: u64 = 60;

macro_rules! try_cast_or_none {
    ($df_value:expr, $to_ty:expr, $from_ty:expr) => {{
        match $df_value.coerce_to($to_ty, $from_ty) {
            Ok(v) => v,
            Err(_) => return Ok(DfValue::None),
        }
    }};
}

/// Build a text [`DfValue`] using the collation from a result type. The eval side of a
/// string-producing builtin must honor the collation that lowering already picked via
/// [`crate::lower::resolve_collation`] so that downstream `PartialEq` short-circuits on
/// `collation_hash` agree across operands.
fn text_with_collation(s: &str, ty: &DfType) -> ReadySetResult<DfValue> {
    let Some(collation) = ty.collation() else {
        internal!("text-producing builtin given non-text result type {ty:?}");
    };
    Ok(DfValue::from_str_and_collation(s, collation))
}

/// Coerces a text-literal path like `'{k}'` to `text[]`, as Postgres does implicitly.
pub(crate) fn coerce_json_path_to_array(key_path: &DfValue) -> ReadySetResult<DfValue> {
    if matches!(key_path, DfValue::Array(_)) {
        return Ok(key_path.clone());
    }
    antithesis_sdk::assert_sometimes!(
        true,
        "JSON key path coerced from a non-array literal to text[]",
        &serde_json::json!({})
    );
    let text_array = DfType::Array(Box::new(DfType::DEFAULT_TEXT));
    key_path.coerce_to(&text_array, &key_path.infer_dataflow_type())
}

/// Returns the type of data stored in a JSON value as a string.
fn get_json_value_type(json: &serde_json::Value) -> &'static str {
    match json {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

/// True if `v` is the invalid MySQL zero date/datetime (`0000-00-00`[` 00:00:00`]).
fn is_zero_date(v: &DfValue) -> bool {
    matches!(v, DfValue::TimestampTz(ts) if ts.is_zero())
}

/// The instant `v` holds, for arithmetic that computes through the zero date rather than
/// rejecting it (TIMEDIFF: MySQL subtracts through it and lets the result saturate to the TIME
/// type's bound, the same as for any other out-of-range difference). Returns
/// `NaiveDateTime::MIN` for the zero date instead of erroring. Verified against MySQL:
/// `TIMEDIFF('0000-00-00 00:00:00', '2020-01-01 00:00:00')` -> -838:59:59.
fn naive_datetime_for_arithmetic(v: &DfValue) -> ReadySetResult<NaiveDateTime> {
    if is_zero_date(v) {
        return Ok(NaiveDateTime::MIN);
    }
    NaiveDateTime::try_from(v)
}

/// Attempts to coerce the value to `Timestamp` or `Time`, otherwise defaults to null on failure.
fn get_time_or_default(value: &DfValue, from_ty: &DfType) -> DfValue {
    // Default to 0 for consistency rather than rely on type dialect.
    // TODO: Use the database's real default.
    let subsecond_digits = from_ty.subsecond_digits().unwrap_or_default();

    value
        .coerce_to(&DfType::Timestamp { subsecond_digits }, from_ty)
        .or_else(|_| value.coerce_to(&DfType::Time { subsecond_digits }, from_ty))
        .unwrap_or(DfValue::None)
}

/// A time zone named in a `CONVERT_TZ` call: an IANA name or a UTC offset such as `+05:30`.
enum ConvertTzZone {
    Named(Tz),
    Offset(FixedOffset),
}

/// The UTC offsets MySQL 8.0.19 and later accept, in seconds: -13:59 to +14:00.
const CONVERT_TZ_OFFSETS: std::ops::RangeInclusive<i32> = -(13 * 3600 + 59 * 60)..=14 * 3600;

/// The UTC offsets MySQL 5.7 accepts, in seconds: -12:59 to +13:00.
const CONVERT_TZ_OFFSETS_5_7: std::ops::RangeInclusive<i32> = -(12 * 3600 + 59 * 60)..=13 * 3600;

/// The hour and minute digits of a zone in MySQL's offset syntax: at least four characters of
/// `[+-]<hours>:<minutes>`, where the hours may be empty and the minutes may not. `None` for any
/// other string.
fn offset_digits(s: &str) -> Option<(&str, &str)> {
    let (hours, minutes) = s.strip_prefix(['+', '-'])?.split_once(':')?;
    let digits = |d: &str| d.bytes().all(|b| b.is_ascii_digit());
    (s.len() >= 4 && !minutes.is_empty() && digits(hours) && digits(minutes))
        .then_some((hours, minutes))
}

/// The offset in seconds of a zone in MySQL's offset syntax whose minutes are at most 59, whatever
/// its range. `None` for any other string.
fn utc_offset_seconds(s: &str) -> Option<i32> {
    let (hours, minutes) = offset_digits(s)?;
    let number = |digits: &str| {
        digits.bytes().fold(0i32, |n, b| {
            n.saturating_mul(10).saturating_add(i32::from(b - b'0'))
        })
    };
    let (hours, minutes) = (number(hours), number(minutes));
    if minutes > 59 {
        return None;
    }
    let seconds = hours
        .saturating_mul(60)
        .saturating_add(minutes)
        .saturating_mul(60);
    Some(if s.starts_with('-') {
        -seconds
    } else {
        seconds
    })
}

/// Returns true if `zone` is an offset with more than two significant digits in its hours or
/// minutes. MySQL reads those digits into a counter that wraps around, but this parser saturates.
pub(crate) fn convert_tz_zone_wraps(zone: &str) -> bool {
    offset_digits(zone).is_some_and(|(hours, minutes)| {
        [hours, minutes]
            .iter()
            .any(|digits| digits.trim_start_matches('0').len() > 2)
    })
}

impl ConvertTzZone {
    /// Parses `zone` the way MySQL does, with offsets up to +14:00 if `utc_offsets_reach_14_hours`
    /// or up to +13:00 otherwise, or returns `None` if MySQL rejects it.
    fn parse(zone: &str, utc_offsets_reach_14_hours: bool) -> Option<Self> {
        if !zone.starts_with(['+', '-']) {
            return zone.parse().ok().map(Self::Named);
        }
        let offsets = if utc_offsets_reach_14_hours {
            CONVERT_TZ_OFFSETS
        } else {
            CONVERT_TZ_OFFSETS_5_7
        };
        let seconds = utc_offset_seconds(zone).filter(|seconds| offsets.contains(seconds))?;
        FixedOffset::east_opt(seconds).map(Self::Offset)
    }

    /// Interprets `datetime` as local time in this zone and returns the same instant as a UTC
    /// datetime, or `None` if the local time does not exist or is ambiguous in this zone.
    fn local_to_utc(&self, datetime: &NaiveDateTime) -> Option<NaiveDateTime> {
        match self {
            Self::Named(tz) => tz
                .from_local_datetime(datetime)
                .single()
                .map(|dt| dt.naive_utc()),
            Self::Offset(offset) => offset
                .from_local_datetime(datetime)
                .single()
                .map(|dt| dt.naive_utc()),
        }
    }

    /// Returns the local datetime in this zone at the instant `utc`.
    fn utc_to_local(&self, utc: &NaiveDateTime) -> NaiveDateTime {
        match self {
            Self::Named(tz) => tz.from_utc_datetime(utc).naive_local(),
            Self::Offset(offset) => offset.from_utc_datetime(utc).naive_local(),
        }
    }
}

/// Transforms a `[NaiveDateTime]` into a new one with a different timezone.
/// The `[NaiveDateTime]` is interpreted as having the timezone specified by the
/// `src` parameter, and then it's transformed to timezone specified by the `target` parameter.
/// Each timezone is an IANA name or a UTC offset such as `+05:30`.
fn convert_tz(
    datetime: &NaiveDateTime,
    src: &str,
    target: &str,
    timestamp_reaches_3001: bool,
    utc_offsets_reach_14_hours: bool,
) -> ReadySetResult<NaiveDateTime> {
    let mk_err = |message: &str| ReadySetError::ProjectExprBuiltInFunctionError {
        function: "convert_tz".to_owned(),
        message: message.to_owned(),
    };

    let src_tz = ConvertTzZone::parse(src, utc_offsets_reach_14_hours)
        .ok_or_else(|| mk_err("Failed to parse the source timezone"))?;
    let target_tz = ConvertTzZone::parse(target, utc_offsets_reach_14_hours)
        .ok_or_else(|| mk_err("Failed to parse the target timezone"))?;

    let utc = src_tz
        .local_to_utc(datetime)
        .ok_or_else(|| mk_err("Failed to transform the datetime to a different timezone"))?;
    // MySQL returns the value unchanged when its UTC time is outside the TIMESTAMP range.
    let last = if timestamp_reaches_3001 {
        NaiveDate::from_ymd_opt(3001, 1, 18).and_then(|d| d.and_hms_micro_opt(23, 59, 59, 999_999))
    } else {
        NaiveDate::from_ymd_opt(2038, 1, 19).and_then(|d| d.and_hms_micro_opt(3, 14, 7, 999_999))
    };
    let in_timestamp_range = NaiveDate::from_ymd_opt(1970, 1, 1)
        .and_then(|d| d.and_hms_opt(0, 0, 1))
        .zip(last)
        .is_some_and(|(first, last)| (first..=last).contains(&utc));
    if !in_timestamp_range {
        return Ok(*datetime);
    }
    Ok(target_tz.utc_to_local(&utc))
}

fn day_of_week(date: &NaiveDate) -> u8 {
    date.weekday().number_from_sunday() as u8
}

fn month(date: &NaiveDate) -> u8 {
    date.month() as u8
}

fn timediff_datetimes(time1: &NaiveDateTime, time2: &NaiveDateTime) -> MySqlTime {
    let duration = time1.sub(*time2);
    MySqlTime::new(duration)
}

fn timediff_times(time1: &MySqlTime, time2: &MySqlTime) -> MySqlTime {
    time1.sub(*time2)
}

/// The kinds of value MySQL's TIMEDIFF subtracts. Two values of different kinds give NULL.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TimediffKind {
    Date,
    DateTime,
    Time,
}

/// Reads a TIMEDIFF argument as MySQL does: its kind, and its value as a timestamp or a time, or
/// `None` for NULL. A string takes its kind from its content. Beside a DATE, DATETIME or TIMESTAMP
/// it must be a date or a datetime. Otherwise it is a datetime, or a TIME up to the first
/// character a TIME cannot hold, so a date-only string reads as a TIME from its leading digits.
fn timediff_arg(
    value: &DfValue,
    ty: &DfType,
    beside_a_date: bool,
) -> Option<(TimediffKind, DfValue)> {
    let text = match <&str>::try_from(value) {
        Ok(text) if !ty.is_any_temporal() => text.trim(),
        _ => {
            let time = get_time_or_default(value, ty);
            let kind = match ty {
                DfType::Date => TimediffKind::Date,
                _ if time.is_datetime() => TimediffKind::DateTime,
                _ => TimediffKind::Time,
            };
            return (!time.is_none()).then_some((kind, time));
        }
    };
    let is_date = NaiveDate::from_str(text).is_ok();
    if is_date && beside_a_date {
        Some((TimediffKind::Date, get_time_or_default(value, ty)))
    } else if !is_date && TimestampTz::from_str(text).is_ok_and(|ts| !ts.is_infinite()) {
        Some((TimediffKind::DateTime, get_time_or_default(value, ty)))
    } else if beside_a_date {
        None
    } else {
        let sign = usize::from(text.starts_with('-'));
        let end = text[sign..]
            .find(|c: char| !(c.is_ascii_digit() || c == ':' || c == '.'))
            .map_or(text.len(), |end| sign + end);
        let time = MySqlTime::from_str(&text[..end]).ok()?;
        Some((TimediffKind::Time, DfValue::Time(time)))
    }
}

fn addtime_datetime(time1: &NaiveDateTime, time2: &MySqlTime) -> NaiveDateTime {
    time2.add(*time1)
}

fn addtime_times(time1: &MySqlTime, time2: &MySqlTime) -> MySqlTime {
    time1.add(*time2)
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Ord, PartialOrd, Arbitrary)]
pub enum DateTruncPrecision {
    Microseconds,
    Milliseconds,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
    Decade,
    Century,
    Millennium,
}

impl fmt::Display for DateTruncPrecision {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DateTruncPrecision::Microseconds => write!(f, "microseconds"),
            DateTruncPrecision::Milliseconds => write!(f, "milliseconds"),
            DateTruncPrecision::Second => write!(f, "second"),
            DateTruncPrecision::Minute => write!(f, "minute"),
            DateTruncPrecision::Hour => write!(f, "hour"),
            DateTruncPrecision::Day => write!(f, "day"),
            DateTruncPrecision::Week => write!(f, "week"),
            DateTruncPrecision::Month => write!(f, "month"),
            DateTruncPrecision::Quarter => write!(f, "quarter"),
            DateTruncPrecision::Year => write!(f, "year"),
            DateTruncPrecision::Decade => write!(f, "decade"),
            DateTruncPrecision::Century => write!(f, "century"),
            DateTruncPrecision::Millennium => write!(f, "millennium"),
        }
    }
}

impl FromStr for DateTruncPrecision {
    type Err = ReadySetError;

    fn from_str(s: &str) -> ReadySetResult<DateTruncPrecision> {
        match s.to_lowercase().as_str() {
            "microseconds" => Ok(DateTruncPrecision::Microseconds),
            "milliseconds" => Ok(DateTruncPrecision::Milliseconds),
            "second" => Ok(DateTruncPrecision::Second),
            "minute" => Ok(DateTruncPrecision::Minute),
            "hour" => Ok(DateTruncPrecision::Hour),
            "day" => Ok(DateTruncPrecision::Day),
            "week" => Ok(DateTruncPrecision::Week),
            "month" => Ok(DateTruncPrecision::Month),
            "quarter" => Ok(DateTruncPrecision::Quarter),
            "year" => Ok(DateTruncPrecision::Year),
            "decade" => Ok(DateTruncPrecision::Decade),
            "century" => Ok(DateTruncPrecision::Century),
            "millennium" => Ok(DateTruncPrecision::Millennium),
            _ => unsupported!("Unknown precision value: {}", s),
        }
    }
}

impl TryFrom<&DfValue> for DateTruncPrecision {
    type Error = ReadySetError;

    fn try_from(v: &DfValue) -> ReadySetResult<DateTruncPrecision> {
        match v.as_str() {
            Some(s) => s.parse(),
            None => unsupported!("Unsupported precision: {:?}", v),
        }
    }
}

fn date_trunc(precision: DateTruncPrecision, dt: NaiveDateTime) -> ReadySetResult<NaiveDateTime> {
    // note: cannot use the `DurationRound::duration_trunc()` fn as it calls
    // `NaiveDateTime::timestamp_nanos_opt()`, and that can only represent dates between 1677 AD
    // and 2262 AD (see chrono docs). Thus, we do the time truncations ourselves.
    match precision {
        DateTruncPrecision::Microseconds => {
            let nanos = dt.nanosecond().saturating_div(NANOS_IN_MICRO);
            Ok(dt
                .date()
                .and_hms_nano_opt(dt.hour(), dt.minute(), dt.second(), nanos)
                .unwrap())
        }
        DateTruncPrecision::Milliseconds => {
            let nanos = dt.nanosecond().saturating_div(NANOS_IN_MILLI);
            Ok(dt
                .date()
                .and_hms_nano_opt(dt.hour(), dt.minute(), dt.second(), nanos)
                .unwrap())
        }
        DateTruncPrecision::Second => Ok(dt
            .date()
            .and_hms_opt(dt.hour(), dt.minute(), dt.second())
            .unwrap()),
        DateTruncPrecision::Minute => Ok(dt.date().and_hms_opt(dt.hour(), dt.minute(), 0).unwrap()),
        DateTruncPrecision::Hour => Ok(dt.date().and_hms_opt(dt.hour(), 0, 0).unwrap()),
        DateTruncPrecision::Day => Ok(NaiveDateTime::new(dt.date(), NaiveTime::MIN)),
        // 'week' truncates to the previous Monday (unless the date is already Monday).
        // That is part of the ISO-8601 standard.
        DateTruncPrecision::Week => Ok(NaiveDateTime::new(
            dt.date() - chrono::Duration::days(dt.weekday().num_days_from_monday() as i64),
            NaiveTime::MIN,
        )),
        DateTruncPrecision::Month => Ok(NaiveDateTime::new(
            NaiveDate::from_ymd_opt(dt.year(), dt.month(), 1).unwrap(),
            NaiveTime::MIN,
        )),
        // 'quarter', also part of the ISO-8601 standard, resolves to the first date
        // of every three months (Jan/Apr/July/Oct).
        DateTruncPrecision::Quarter => {
            let quarter_month = ((dt.month0() / 3) * 3) + 1;
            Ok(NaiveDateTime::new(
                NaiveDate::from_ymd_opt(dt.year(), quarter_month, 1).unwrap(),
                NaiveTime::MIN,
            ))
        }
        DateTruncPrecision::Year => Ok(NaiveDateTime::new(
            NaiveDate::from_ymd_opt(dt.year(), 1, 1).unwrap(),
            NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
        )),
        DateTruncPrecision::Decade => {
            let year = dt.year();
            let decade = year - (year % 10);
            Ok(NaiveDateTime::new(
                NaiveDate::from_ymd_opt(decade, 1, 1).unwrap(),
                NaiveTime::MIN,
            ))
        }
        // 'century' truncation does not reduce to '2000', but '2001'.
        DateTruncPrecision::Century => {
            let year = dt.year();
            let century = if year > 0 {
                ((year + 99) / 100) * 100 - 99
            } else {
                -((99 - (year - 1)) / 100) * 100 + 1
            };
            Ok(NaiveDateTime::new(
                NaiveDate::from_ymd_opt(century, 1, 1).unwrap(),
                NaiveTime::MIN,
            ))
        }
        // // 'millennium' truncation does not reduce to '2000', but '2001'.
        DateTruncPrecision::Millennium => {
            let year = dt.year();
            let millennium = if year > 0 {
                ((year + 999) / 1000) * 1000 - 999
            } else {
                -((999 - (year - 1)) / 1000) * 1000 + 1
            };
            Ok(NaiveDateTime::new(
                NaiveDate::from_ymd_opt(millennium, 1, 1).unwrap(),
                NaiveTime::MIN,
            ))
        }
    }
}

// Source:
// https://github.com/postgres/postgres/blob/c6cf6d353c2865d82356ac86358622a101fde8ca/src/interfaces/ecpg/pgtypeslib/dt_common.c#L581-L582
fn ymd_to_julian_date(y: i32, m: i32, d: i32) -> i32 {
    let month: i32;
    let year: i32;

    if m > 2 {
        month = m + 1;
        year = y + 4800;
    } else {
        month = m + 13;
        year = y + 4799;
    }

    let century = year / 100;
    let mut julian_date = year * 365 - 32167;
    julian_date += year / 4 - century + century / 4;
    julian_date += 7834 * month / 256 + d;

    julian_date
}

#[inline(always)]
fn years_term(year: i32, term: i32) -> i32 {
    if year > 0 {
        (year + (term - 1)) / term
    } else {
        -(((term - 1) - (year - 1)) / term)
    }
}

#[inline(always)]
fn years_decade(year: i32) -> i32 {
    if year >= 0 {
        year / 10
    } else {
        -((8 - (year - 1)) / 10)
    }
}

#[inline(always)]
fn seconds_term(secs: u32, nanos: u32, units_per_sec: u32) -> Decimal {
    Decimal::from(secs * units_per_sec)
        + (Decimal::from(nanos) / Decimal::from(NANOS_IN_SECOND / units_per_sec))
}

#[inline(always)]
fn hms_to_seconds(h: u32, m: u32, s: u32) -> u32 {
    ((h * MINUTES_IN_HOUR as u32) + m) * SECONDS_IN_MINUTE as u32 + s
}

#[inline(always)]
fn hms_with_nanos_to_days(h: u32, m: u32, s: u32, nanos: u32) -> Decimal {
    seconds_term(hms_to_seconds(h, m, s), nanos, 1) / Decimal::from(SECONDS_IN_DAY).round()
}

#[inline(always)]
fn tz_to_seconds(dt: &NaiveDateTime) -> i32 {
    dt.and_utc().timezone().fix().local_minus_utc()
}

/* The error message we compose here, is compatible with Postgres 15, but not with 13/14
 */
fn invalid_extract_call_error_message(cal_type: &str, field: TimestampField) -> String {
    let mut msg = format!(
        "ERROR: unit \"{}\" not supported for type {}",
        format!("{field}").to_lowercase(),
        cal_type
    );
    if cal_type.eq_ignore_ascii_case("time") || cal_type.eq_ignore_ascii_case("timestamp") {
        msg.push_str(" without time zone");
    }
    msg
}

fn invalid_extract_call_error(calendar_type: &str, field: TimestampField) -> ReadySetError {
    invalid_query_err!(
        "{}",
        invalid_extract_call_error_message(calendar_type, field)
    )
}

/// Extracts `field` from an infinite date or timestamp, as Postgres does: fields that grow with
/// time are infinite, the others are NULL, and a date still rejects the fields it doesn't have.
fn extract_from_infinity(
    field: TimestampField,
    date_only: bool,
    negative: bool,
) -> ReadySetResult<DfValue> {
    use TimestampField::*;

    match field {
        Millennium | Century | Decade | Year | Isoyear | Julian | Epoch => Ok(if negative {
            Decimal::NegativeInfinity
        } else {
            Decimal::Infinity
        }
        .into()),
        Quarter | Month | Week | Day | Dow | Isodow | Doy => Ok(DfValue::None),
        Hour | Minute | Second | Milliseconds | Microseconds | Timezone | TimezoneHour
        | TimezoneMinute => {
            if date_only {
                Err(invalid_extract_call_error("date", field))
            } else {
                Ok(DfValue::None)
            }
        }
    }
}

fn extract_from_time(field: TimestampField, tm: &MySqlTime) -> ReadySetResult<DfValue> {
    macro_rules! seconds_term {
        ($tm:expr, $units_in_second:expr) => {
            seconds_term(
                $tm.seconds() as u32,
                ($tm.microseconds() * NANOS_IN_MICRO),
                $units_in_second,
            )
        };
    }

    let result: DfValue = match field {
        TimestampField::Hour => tm.hour().into(),
        TimestampField::Minute => tm.minutes().into(),
        TimestampField::Second => seconds_term!(tm, 1).into(),
        TimestampField::Milliseconds => seconds_term!(tm, MILLIS_IN_SECOND).into(),
        TimestampField::Microseconds => seconds_term!(tm, MICROS_IN_SECOND).round().into(),
        TimestampField::Epoch => Duration::from(*tm).num_seconds().into(),
        _ => return Err(invalid_extract_call_error("time", field)),
    };

    Ok(result)
}

fn extract_from_timestamptz(field: TimestampField, tz: &TimestampTz) -> ReadySetResult<DfValue> {
    macro_rules! has_time_else_error {
        ($tz:expr, $field:expr) => {
            if $tz.has_date_only() {
                return Err(invalid_extract_call_error("date", $field));
            }
        };
    }

    macro_rules! has_timezone_else_error {
        ($tz:expr, $field:expr) => {
            if !$tz.has_timezone() {
                return Err(invalid_extract_call_error(
                    if $tz.has_date_only() {
                        "date"
                    } else {
                        "timestamp"
                    },
                    $field,
                ));
            }
        };
    }

    macro_rules! seconds_term {
        ($dt_utc:expr, $units_in_second:expr) => {
            seconds_term($dt_utc.second(), $dt_utc.nanosecond(), $units_in_second)
        };
    }

    if tz.is_zero() {
        return Ok((0_i32).into());
    }

    let dt_utc = match tz.to_chrono_or_infinity() {
        Timestamp::Value(dt) => dt.naive_utc(),
        Timestamp::PosInfinity => return extract_from_infinity(field, tz.has_date_only(), false),
        Timestamp::NegInfinity => return extract_from_infinity(field, tz.has_date_only(), true),
    };

    let result: DfValue = match field {
        TimestampField::Millennium => years_term(dt_utc.year(), 1000).into(),
        TimestampField::Century => years_term(dt_utc.year(), 100).into(),
        TimestampField::Decade => years_decade(dt_utc.year()).into(),
        TimestampField::Year => {
            let year = dt_utc.year();
            if year < 0 { year - 1 } else { year }.into()
        }
        TimestampField::Isoyear => {
            let year = dt_utc.iso_week().year();
            if year <= 0 { year - 1 } else { year }.into()
        }
        TimestampField::Quarter => (dt_utc.month0() / 3 + 1).into(),
        TimestampField::Month => dt_utc.month().into(),
        TimestampField::Week => dt_utc.iso_week().week().into(),
        TimestampField::Day => dt_utc.day().into(),
        TimestampField::Dow => dt_utc.weekday().num_days_from_sunday().into(),
        TimestampField::Isodow => dt_utc.weekday().number_from_monday().into(),
        TimestampField::Doy => dt_utc.ordinal().into(),
        TimestampField::Hour => {
            has_time_else_error!(tz, field);
            dt_utc.hour().into()
        }
        TimestampField::Minute => {
            has_time_else_error!(tz, field);
            dt_utc.minute().into()
        }
        TimestampField::Second => {
            has_time_else_error!(tz, field);
            seconds_term!(dt_utc, 1).into()
        }
        TimestampField::Milliseconds => {
            has_time_else_error!(tz, field);
            seconds_term!(dt_utc, MILLIS_IN_SECOND).into()
        }
        TimestampField::Microseconds => {
            has_time_else_error!(tz, field);
            seconds_term!(dt_utc, MICROS_IN_SECOND).round().into()
        }
        TimestampField::Epoch => (Decimal::from(dt_utc.and_utc().timestamp_micros())
            / Decimal::from(MICROS_IN_SECOND))
        .round_dp(6)
        .into(),
        TimestampField::Julian => {
            let julian_date: Decimal =
                ymd_to_julian_date(dt_utc.year(), dt_utc.month() as i32, dt_utc.day() as i32)
                    .into();
            if tz.has_date_only() {
                julian_date
            } else {
                julian_date
                    + hms_with_nanos_to_days(
                        dt_utc.hour(),
                        dt_utc.minute(),
                        dt_utc.second(),
                        dt_utc.nanosecond(),
                    )
            }
            .into()
        }
        TimestampField::Timezone => {
            has_timezone_else_error!(tz, field);
            tz_to_seconds(&dt_utc).into()
        }
        TimestampField::TimezoneHour => {
            has_timezone_else_error!(tz, field);
            (tz_to_seconds(&dt_utc) / SECONDS_IN_HOUR as i32).into()
        }
        TimestampField::TimezoneMinute => {
            has_timezone_else_error!(tz, field);
            ((tz_to_seconds(&dt_utc) % SECONDS_IN_HOUR as i32) / SECONDS_IN_MINUTE as i32).into()
        }
    };

    Ok(result)
}

/// Format the given time value according to the given `format_string`, using the [MySQL date
/// formatting rules][mysql-docs]. Since these rules don't match up well with anything available in
/// the Rust crate ecosystem, this is done manually.
///
/// [mysql-docs]: https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_date-format
fn mysql_date_format<T>(time: T, format_string: &str) -> ReadySetResult<String>
where
    T: Timelike + Datelike,
{
    /// Calculate the week (and year!) number of a date-like value according to the ...algorithm...
    /// that MySQL uses. Returns a tuple of (week number, year), since in some operating modes a day
    /// may be part of the first week of the next year, or last week of the previous year.
    ///
    /// The actual algorithm here, and the arguments passed, are pretty close to a line-for-line
    /// translation of what MySQL uses, hence being quite impressively unidiomatic Rust: basically,
    /// I'd recommend thinking of this function and all of its callers as a black-box, at least for
    /// the time being (until we can dedicate the energy to actually understand what's going on
    /// here)
    fn week_and_year<T>(
        time: &T,
        monday_first: bool,
        mut week_year: bool,
        first_weekday: bool,
    ) -> (u32, i32)
    where
        T: Datelike,
    {
        fn days_in_year(year: i32) -> i32 {
            if (year & 3) == 0 && ((year % 100 != 0) || (year % 400 == 0 && year != 0)) {
                366
            } else {
                365
            }
        }

        let mut days;
        let daynr = time.num_days_from_ce();
        let mut first_daynr = time
            .with_day(1)
            .unwrap()
            .with_month(1)
            .unwrap()
            .num_days_from_ce();
        let mut weekday = if monday_first {
            time.weekday().num_days_from_monday()
        } else {
            time.weekday().num_days_from_sunday()
        } as i32;
        let mut year = time.year();

        if time.month() == 1 && time.day() <= (7 - weekday) as u32 {
            if !week_year && ((first_weekday && weekday != 0) || (!first_weekday && weekday >= 4)) {
                return (0, year);
            }
            week_year = true;
            year -= 1;
            days = days_in_year(year);
            first_daynr -= days;
            weekday = (weekday + 53 * 7 - days) % 7;
        }

        if (first_weekday && weekday != 0) || (!first_weekday && weekday >= 4) {
            days = daynr - (first_daynr + (7 - weekday))
        } else {
            days = daynr - (first_daynr - weekday)
        }

        if week_year && days >= 52 * 7 {
            weekday = (weekday + days_in_year(year)) % 7;
            if (!first_weekday && weekday < 4) || (first_weekday && weekday == 0) {
                year += 1;
                return (1, year);
            }
        }

        ((days / 7 + 1) as u32, year)
    }

    // | %a   | Abbreviated weekday name (Sun..Sat)
    // | %b   | Abbreviated month name (Jan..Dec)
    // | %c   | Month, numeric (0..12)
    // | %D   | Day of the month with English suffix (0th, 1st, 2nd, 3rd, …)
    // | %d   | Day of the month, numeric (00..31)
    // | %e   | Day of the month, numeric (0..31)
    // | %f   | Microseconds (000000..999999)
    // | %H   | Hour (00..23)
    // | %h   | Hour (01..12)
    // | %I   | Hour (01..12)
    // | %i   | Minutes, numeric (00..59)
    // | %j   | Day of year (001..366)
    // | %k   | Hour (0..23)
    // | %l   | Hour (1..12)
    // | %M   | Month name (January..December)
    // | %m   | Month, numeric (00..12)
    // | %p   | AM or PM
    // | %r   | Time, 12-hour (hh:mm:ss followed by AM or PM)
    // | %S   | Seconds (00..59)
    // | %s   | Seconds (00..59)
    // | %T   | Time, 24-hour (hh:mm:ss)
    // | %U   | Week (00..53), where Sunday is the first day of the week; WEEK() mode 0
    // | %u   | Week (00..53), where Monday is the first day of the week; WEEK() mode 1
    // | %V   | Week (01..53), where Sunday is the first day of the week; WEEK() mode 2;used with %X
    // | %v   | Week (01..53), where Monday is the first day of the week; WEEK() mode 3;used with %x
    // | %W   | Weekday name (Sunday..Saturday)
    // | %w   | Day of the week (0=Sunday..6=Saturday)
    // | %X   | Year for the week where Sunday is the first day of the week, numeric, four digits
    // | %x   | Year for the week, where Monday is the first day of the week, numeric, four digits
    // | %Y   | Year, numeric, four digits
    // | %y   | Year, numeric (two digits)
    // | %%   | A literal % character
    // | %x   | x, for any “x” not listed above
    let mut res = String::with_capacity(format_string.len().next_power_of_two());
    let mut chars = format_string.chars();
    while let Some(c) = chars.next() {
        if c == '%' {
            let Some(format_spec) = chars.next() else {
                res.push(c);
                break;
            };

            match format_spec {
                'a' => write!(res, "{}", time.weekday()).unwrap(),
                'b' => write!(
                    res,
                    "{}",
                    &Month::from_u32(time.month()).unwrap().name()[..3]
                )
                .unwrap(),
                'c' => write!(res, "{}", time.month()).unwrap(),
                'D' => {
                    let dom = time.day();
                    write!(res, "{dom}").unwrap();
                    write!(
                        res,
                        "{}",
                        match res.as_str() {
                            "11" | "12" | "13" => "th",
                            _ => match res.chars().last().unwrap() {
                                '1' => "st",
                                '2' => "nd",
                                '3' => "rd",
                                _ => "th",
                            },
                        }
                    )
                    .unwrap()
                }
                'd' => write!(res, "{:02}", time.day()).unwrap(),
                'e' => write!(res, "{}", time.day()).unwrap(),
                'f' => {
                    write!(res, "{:06.0}", time.nanosecond() / 1000).unwrap();
                }
                'H' => write!(res, "{:02}", time.hour()).unwrap(),
                'h' => write!(res, "{:02}", time.hour12().1).unwrap(),
                'I' => write!(res, "{:02}", time.hour12().1).unwrap(),
                'i' => write!(res, "{:02}", time.minute()).unwrap(),
                'j' => write!(res, "{:03}", time.ordinal()).unwrap(),
                'k' => write!(res, "{}", time.hour()).unwrap(),
                'l' => write!(res, "{}", time.hour12().1).unwrap(),
                'M' => write!(res, "{}", Month::from_u32(time.month()).unwrap().name()).unwrap(),
                'm' => write!(res, "{:02}", time.month()).unwrap(),
                'p' => {
                    if time.hour() >= 12 {
                        res.push_str("PM");
                    } else {
                        res.push_str("AM");
                    }
                }
                'r' => write!(
                    res,
                    "{:02}:{:02}:{:02} {}",
                    time.hour12().1,
                    time.minute(),
                    time.second(),
                    if time.hour12().0 { "PM" } else { "AM" }
                )
                .unwrap(),
                'S' | 's' => write!(res, "{:02}", time.second()).unwrap(),
                'T' => write!(
                    res,
                    "{:02}:{:02}:{:02}",
                    time.hour(),
                    time.minute(),
                    time.second()
                )
                .unwrap(),
                'U' => write!(res, "{:02}", week_and_year(&time, false, false, false).0).unwrap(),
                'u' => write!(res, "{:02}", week_and_year(&time, true, false, false).0).unwrap(),
                'V' => write!(res, "{:02}", week_and_year(&time, false, true, true).0).unwrap(),
                'v' => write!(res, "{:02}", week_and_year(&time, true, true, false).0).unwrap(),
                'W' => res.push_str(match time.weekday() {
                    Weekday::Mon => "Monday",
                    Weekday::Tue => "Tuesday",
                    Weekday::Wed => "Wednesday",
                    Weekday::Thu => "Thursday",
                    Weekday::Fri => "Friday",
                    Weekday::Sat => "Saturday",
                    Weekday::Sun => "Sunday",
                }),
                'w' => write!(res, "{}", time.weekday().num_days_from_sunday()).unwrap(),
                'X' => write!(res, "{:02}", week_and_year(&time, false, true, true).1).unwrap(),
                'x' => write!(res, "{:02}", week_and_year(&time, true, true, false).1).unwrap(),
                'Y' => write!(res, "{:04}", time.year()).unwrap(),
                'y' => write!(res, "{:02}", time.year() % 100).unwrap(),
                '%' => res.push('%'),
                c => res.push(c),
            }
        } else {
            res.push(c);
        }
    }

    Ok(res)
}

/// Formats the zero date (`0000-00-00 00:00:00`) as MySQL's DATE_FORMAT does: every numeric field
/// is zero, and a name or weekday field makes the whole result NULL. Verified against MySQL 8.0.
///
/// The zero date has no week either, so a week field also makes the result NULL. MySQL instead
/// prints the output of an unsigned overflow in its week calculation (`%U` gives 613566757).
fn mysql_zero_date_format(format_string: &str) -> Option<String> {
    let mut res = String::with_capacity(format_string.len().next_power_of_two());
    let mut chars = format_string.chars();
    while let Some(c) = chars.next() {
        if c != '%' {
            res.push(c);
            continue;
        }
        let Some(format_spec) = chars.next() else {
            res.push(c);
            break;
        };
        match format_spec {
            'a' | 'b' | 'M' | 'W' | 'w' | 'U' | 'u' | 'V' | 'v' | 'X' | 'x' => return None,
            'c' | 'e' | 'k' => res.push('0'),
            'd' | 'H' | 'i' | 'm' | 'S' | 's' | 'y' => res.push_str("00"),
            'D' => res.push_str("0th"),
            'f' => res.push_str("000000"),
            'h' | 'I' | 'l' => res.push_str("12"),
            'j' => res.push_str("000"),
            'p' => res.push_str("AM"),
            'r' => res.push_str("12:00:00 AM"),
            'T' => res.push_str("00:00:00"),
            'Y' => res.push_str("0000"),
            c => res.push(c),
        }
    }
    Some(res)
}

fn greatest_or_least<F, D>(
    args: &Vec1<Expr>,
    record: &[D],
    compare_as: &DfType,
    ty: &DfType,
    dialect: &Dialect,
    mut compare: F,
) -> ReadySetResult<DfValue>
where
    F: FnMut(&DfValue, &DfValue) -> bool,
    D: Borrow<DfValue>,
{
    // MySQL returns NULL if any argument is NULL, and Postgres skips NULL arguments.
    let skip_nulls = dialect.engine() == SqlEngine::PostgreSQL;
    let mut best: Option<(DfValue, &DfType, DfValue)> = None;
    for arg in args.iter() {
        let val = arg.eval(record)?;
        if val.is_none() {
            if skip_nulls {
                continue;
            }
            return Ok(DfValue::None);
        }
        let val_compare = try_cast_or_none!(val, compare_as, arg.ty());
        if best
            .as_ref()
            .is_none_or(|(_, _, best_compare)| compare(&val_compare, best_compare))
        {
            best = Some((val, arg.ty(), val_compare));
        }
    }
    let Some((res, res_ty, _)) = best else {
        return Ok(DfValue::None);
    };
    Ok(try_cast_or_none!(res, ty, res_ty))
}

/// Implementation of the `ascii()` function.
fn ascii(val: &DfValue, dialect: &Dialect, _ty: &DfType) -> ReadySetResult<DfValue> {
    match dialect.engine() {
        SqlEngine::PostgreSQL => match val {
            DfValue::Text(_) | DfValue::TinyText(_) => {
                let s = val.to_string();
                match s.chars().next() {
                    Some(c) => Ok(DfValue::UnsignedInt(c as u64)),
                    None => Ok(DfValue::UnsignedInt(0)),
                }
            }
            DfValue::None => Ok(DfValue::None),
            _ => Err(invalid_query_err!("ASCII() requires a string argument")),
        },
        SqlEngine::MySQL => {
            match val {
                DfValue::None
                | DfValue::Default
                | DfValue::Max
                | DfValue::BitVector(_)
                | DfValue::ByteArray(_)
                | DfValue::PassThrough(_) => Ok(DfValue::None),

                // note: mysql returns the first byte of the string, not the first code point.
                // thus, for a multi-byte first char, we get the first byte.
                // for numbers, mysql will return ascii code point of the first digit.
                // however, if the value is negative, it returns the code point
                // for '-'. mysql will treat arrays expressed as '["one", "two"]' as a string,
                // and return the ascii code point for '['.
                DfValue::Double(_)
                | DfValue::Float(_)
                | DfValue::Int(_)
                | DfValue::Numeric(_)
                | DfValue::Time(_)
                | DfValue::TimestampTz(_)
                | DfValue::Text(_)
                | DfValue::TinyText(_)
                | DfValue::UnsignedInt(_)
                | DfValue::Array(_) => {
                    let s = val.to_string();
                    match s.as_bytes().first() {
                        Some(c) => Ok(DfValue::UnsignedInt(*c as u64)),
                        None => Ok(DfValue::UnsignedInt(0)),
                    }
                }
            }
        }
    }
}

/// The number of digits ROUND keeps for a precision of `value`, read as MySQL reads it: a decimal
/// rounds half away from zero, and a string takes its leading integer digits.
pub(crate) fn round_digits(value: DfValue) -> ReadySetResult<i32> {
    let saturate = |digits: i128| digits.clamp(i32::MIN.into(), i32::MAX.into()) as i32;
    Ok(match value {
        DfValue::Int(digits) => saturate(digits.into()),
        DfValue::UnsignedInt(digits) => saturate(digits.into()),
        DfValue::Float(f) => f.round_ties_even() as i32,
        DfValue::Double(f) => f.round_ties_even() as i32,
        // XXX(mvzink): Yes, MySQL does round the second argument (up) if it's a decimal
        // before using that to round the first argument. However, Postgres throws an
        // error, so we are not matching that.
        DfValue::Numeric(d) => d
            .round_dp_with_strategy(0, RoundingMode::HalfUp)
            .try_into()?,
        value => {
            let s = value.as_str().unwrap_or_default().trim_start();
            let sign = usize::from(s.starts_with(['-', '+']));
            let end = sign + s[sign..].bytes().take_while(u8::is_ascii_digit).count();
            s[..end].parse::<i128>().map_or(0, saturate)
        }
    })
}

impl BuiltinFunction {
    pub(crate) fn eval<D>(&self, ty: &DfType, record: &[D]) -> ReadySetResult<DfValue>
    where
        D: Borrow<DfValue>,
    {
        match self {
            BuiltinFunction::ConvertTZ {
                args: [arg1, arg2, arg3],
                timestamp_reaches_3001,
                utc_offsets_reach_14_hours,
            } => {
                let dt_val = non_null!(arg1.eval(record)?);
                if is_zero_date(&dt_val) {
                    return Ok(DfValue::None);
                }
                match convert_tz(
                    &(&dt_val).try_into()?,
                    (&non_null!(arg2.eval(record)?)).try_into()?,
                    (&non_null!(arg3.eval(record)?)).try_into()?,
                    *timestamp_reaches_3001,
                    *utc_offsets_reach_14_hours,
                ) {
                    Ok(v) => Ok(DfValue::TimestampTz(v.into())),
                    Err(_) => Ok(DfValue::None),
                }
            }
            BuiltinFunction::DayOfWeek(arg) => {
                let v = non_null!(arg.eval(record)?);
                if is_zero_date(&v) {
                    return Ok(DfValue::None);
                }
                Ok(DfValue::Int(day_of_week(&(NaiveDate::try_from(&v)?)) as i64))
            }
            BuiltinFunction::IfNull(arg1, arg2) => {
                let param1 = arg1.eval(record)?;
                let param2 = arg2.eval(record)?;
                if param1.is_none() {
                    Ok(param2)
                } else {
                    Ok(param1)
                }
            }
            BuiltinFunction::Month(arg) => {
                let v = non_null!(arg.eval(record)?);
                if is_zero_date(&v) {
                    return Ok(DfValue::UnsignedInt(0));
                }
                Ok(DfValue::UnsignedInt(
                    month(&(NaiveDate::try_from(&v)?)) as u64
                ))
            }
            BuiltinFunction::Timediff(arg1, arg2, date_as_midnight) => {
                let beside_a_date = [arg1.ty(), arg2.ty()]
                    .into_iter()
                    .any(|ty| *ty == DfType::Date || ty.is_date_and_time());
                let (Some((kind1, time_param1)), Some((kind2, time_param2))) = (
                    timediff_arg(&arg1.eval(record)?, arg1.ty(), beside_a_date),
                    timediff_arg(&arg2.eval(record)?, arg2.ty(), beside_a_date),
                ) else {
                    return Ok(DfValue::None);
                };
                let date_and_datetime =
                    *date_as_midnight && kind1 != TimediffKind::Time && kind2 != TimediffKind::Time;
                if kind1 != kind2 && !date_and_datetime {
                    return Ok(DfValue::None);
                }
                let time = if kind1 != TimediffKind::Time {
                    timediff_datetimes(
                        &naive_datetime_for_arithmetic(&time_param1)?,
                        &naive_datetime_for_arithmetic(&time_param2)?,
                    )
                } else {
                    timediff_times(
                        &(MySqlTime::try_from(&time_param1)?),
                        &(MySqlTime::try_from(&time_param2)?),
                    )
                };
                Ok(DfValue::Time(time))
            }
            BuiltinFunction::Addtime(arg1, arg2, null_past_range) => {
                let param1 = arg1.eval(record)?;
                let param2 = arg2.eval(record)?;
                if is_zero_date(&param1) || is_zero_date(&param2) {
                    return Ok(DfValue::None);
                }
                if param1.is_none() || param2.is_none() {
                    return Ok(DfValue::None);
                }

                let time_param2 = get_time_or_default(&param2, arg2.ty());
                if time_param2.is_datetime() {
                    return Ok(DfValue::None);
                }
                let time_param1 = get_time_or_default(&param1, arg1.ty());
                if time_param1.is_datetime() {
                    Ok(DfValue::TimestampTz(
                        addtime_datetime(
                            &(NaiveDateTime::try_from(&time_param1)?),
                            &(MySqlTime::try_from(&time_param2)?),
                        )
                        .into(),
                    ))
                } else {
                    let time1 = MySqlTime::try_from(&time_param1)?;
                    let time2 = MySqlTime::try_from(&time_param2)?;
                    let sum = Duration::from(time1) + Duration::from(time2);
                    if *null_past_range && sum.abs() > Duration::from(MySqlTime::MAX) {
                        return Ok(DfValue::None);
                    }
                    Ok(DfValue::Time(addtime_times(&time1, &time2)))
                }
            }
            BuiltinFunction::DateFormat(arg1, arg2) => {
                let date = get_time_or_default(&arg1.eval(record)?, arg1.ty());
                let format_string_v =
                    try_cast_or_none!(arg2.eval(record)?, &DfType::DEFAULT_TEXT, arg2.ty());
                let format_str: &str = (&format_string_v).try_into()?;
                if is_zero_date(&date) {
                    Ok(mysql_zero_date_format(format_str).map_or(DfValue::None, DfValue::from))
                } else if let Ok(t) = NaiveDateTime::try_from(&date) {
                    Ok(mysql_date_format(t, format_str)?.into())
                } else {
                    Ok(DfValue::None)
                }
            }
            BuiltinFunction::Round(arg1, arg2) => {
                let expr = arg1.eval(record)?;
                let rnd_prec = round_digits(non_null!(arg2.eval(record)?))?;
                let value = match non_null!(expr) {
                    DfValue::Int(val) => {
                        return Ok(DfValue::Int(integer_rnd(val.into(), rnd_prec) as _));
                    }
                    DfValue::UnsignedInt(val) => {
                        return Ok(DfValue::Int(integer_rnd(val.into(), rnd_prec) as _));
                    }
                    // Postgres keeps at most 2000 digits on either side of the point, and so
                    // does Readyset, so a huge precision doesn't pad a value with as many zeros.
                    DfValue::Numeric(d) => {
                        let digits = rnd_prec.clamp(-2000, 2000).into();
                        return Ok(DfValue::Numeric(
                            d.round_dp_with_strategy(digits, RoundingMode::HalfUp)
                                .into(),
                        ));
                    }
                    DfValue::Float(f) => f.into(),
                    DfValue::Double(f) => f,
                    dt => {
                        let dt_str = dt.to_string();
                        // MySQL will parse as many characters as it possibly can from a string
                        // as double
                        let mut double = 0f64;
                        let mut chars = 1;
                        if dt_str.starts_with('-') {
                            chars += 1;
                        }
                        while chars <= dt_str.len() {
                            // This is very sad that Rust doesn't tell us how many characters of
                            // a string it was able to parse, but for now we just try to parse
                            // incrementally more characters until we fail
                            match dt_str[..chars].parse() {
                                Ok(v) => {
                                    double = v;
                                    chars += 1;
                                }
                                Err(_) => break,
                            }
                        }
                        double
                    }
                };
                // MySQL and Postgres round anything else as a double. Like MySQL, rounding to more
                // digits than a double holds leaves it as it is, and rounding off more leaves zero.
                let factor = 10f64.powf(f64::from(rnd_prec).abs());
                let rounded = if rnd_prec > 0 {
                    let scaled = value * factor;
                    if scaled.is_infinite() {
                        value
                    } else {
                        scaled.round_ties_even() / factor
                    }
                } else if factor.is_infinite() {
                    0.0
                } else {
                    (value / factor).round_ties_even() * factor
                };
                Ok(DfValue::Double(rounded))
            }
            BuiltinFunction::JsonValid(expr) => {
                let value = expr.eval(record)?;

                let valid = if expr.ty().is_known() && !expr.ty().is_any_json_like() {
                    // Known non-json-like types return `false` and don't null-propagate.
                    false
                } else {
                    // Non-text unknown-type values return `false`.
                    <&str>::try_from(non_null!(&value))
                        .map(|json| serde_json::from_str::<serde::de::IgnoredAny>(json).is_ok())
                        .unwrap_or_default()
                };

                Ok(valid.into())
            }
            BuiltinFunction::JsonQuote(expr) => {
                // MySQL does not validate the JSON text.
                let json = non_null!(expr.eval(record)?);
                Ok(crate::eval::json::json_quote(<&str>::try_from(&json)?).into())
            }
            BuiltinFunction::JsonOverlaps(expr1, expr2) => Ok(crate::eval::json::json_overlaps(
                &non_null!(expr1.eval(record)?).to_json()?,
                &non_null!(expr2.eval(record)?).to_json()?,
            )
            .into()),
            BuiltinFunction::JsonObject {
                arg1: kv_pairs,
                arg2: None,
                allow_duplicate_keys,
            } => crate::eval::json::json_object_from_pairs(
                non_null!(kv_pairs.eval(record)?).as_array()?,
                *allow_duplicate_keys,
            ),
            BuiltinFunction::JsonObject {
                arg1: keys,
                arg2: Some(values),
                allow_duplicate_keys,
            } => crate::eval::json::json_object_from_keys_and_values(
                non_null!(keys.eval(record)?).as_array()?,
                non_null!(values.eval(record)?).as_array()?,
                *allow_duplicate_keys,
            ),
            BuiltinFunction::JsonBuildObject {
                args,
                allow_duplicate_keys,
                dialect,
            } => {
                let mut keys = Vec::with_capacity(args.len() / 2);
                let mut values = Vec::with_capacity(args.len() / 2);
                let mut value_types = Vec::with_capacity(args.len() / 2);

                for (i, arg) in args.iter().enumerate() {
                    if i % 2 == 0 {
                        keys.push(
                            arg.eval(record)?
                                .coerce_to(&DfType::Text(Collation::Utf8), &DfType::Unknown)?,
                        );
                    } else {
                        values.push(arg.eval(record)?);
                        value_types.push(arg.ty().clone());
                    }
                }

                crate::eval::json::json_object_from_keys_and_values_typed(
                    &Array::from(keys),
                    &Array::from(values),
                    &value_types,
                    dialect.engine(),
                    *allow_duplicate_keys,
                )
            }
            BuiltinFunction::JsonBuildArray { args, dialect } => {
                let pairs = args
                    .iter()
                    .map(|arg| Ok((arg.eval(record)?, arg.ty().clone())))
                    .collect::<ReadySetResult<Vec<_>>>()?;
                crate::eval::json::json_build_array(&pairs, dialect.engine())
            }
            BuiltinFunction::JsonTypeof(expr) => {
                let json = non_null!(expr.eval(record)?).to_json()?;
                Ok(get_json_value_type(&json).into())
            }
            BuiltinFunction::JsonStripNulls(expr) => {
                let mut json = non_null!(expr.eval(record)?).to_json()?;
                crate::eval::json::json_strip_nulls(&mut json);
                Ok(json.into())
            }
            BuiltinFunction::JsonArrayLength(expr) => non_null!(expr.eval(record)?)
                .to_json()?
                .as_array()
                .map(|array| DfValue::from(array.len()))
                .ok_or_else(|| invalid_query_err!("cannot get array length of a non-array")),
            BuiltinFunction::JsonDepth(expr) => non_null!(expr.eval(record)?)
                .to_json()
                .map(|json| crate::eval::json::json_depth(&json).into()),
            BuiltinFunction::JsonExtractPath { json, keys, text } => {
                let json = json.eval(record)?.to_json()?;

                let keys = keys
                    .iter()
                    .map(|key| key.eval(record))
                    .collect::<ReadySetResult<Vec<_>>>()?;

                crate::eval::json::json_extract_key_path(&json, &keys, *text)
            }
            BuiltinFunction::JsonbInsert(target_json, key_path, inserted_json, insert_after) => {
                let mut target_json = non_null!(target_json.eval(record)?).to_json()?;

                let key_path = non_null!(key_path.eval(record)?);
                let key_path = coerce_json_path_to_array(&key_path)?;
                let key_path = key_path.as_array()?.values();

                let inserted_json = non_null!(inserted_json.eval(record)?).to_json()?;

                let insert_after = match insert_after {
                    Some(insert_after) => bool::try_from(non_null!(insert_after.eval(record)?))?,
                    None => false,
                };

                crate::eval::json::json_insert(
                    &mut target_json,
                    key_path,
                    inserted_json,
                    insert_after,
                )?;

                Ok(target_json.into())
            }
            BuiltinFunction::JsonbSet(
                target_json,
                key_path,
                new_json,
                create_if_missing,
                null_value_treatment,
            ) => {
                use crate::eval::json::NullValueTreatment;
                use crate::NullValueTreatmentArg;

                let mut target_json = non_null!(target_json.eval(record)?).to_json()?;

                let key_path = non_null!(key_path.eval(record)?);
                let key_path = coerce_json_path_to_array(&key_path)?;
                let key_path = key_path.as_array()?.values();

                let new_json = new_json.eval(record)?;

                let create_if_missing = match create_if_missing {
                    Some(create_if_missing) => {
                        bool::try_from(non_null!(create_if_missing.eval(record)?))?
                    }
                    None => true,
                };

                // PostgreSQL's behavior is to always evaluate `null_value_treatment` regardless if
                // `new_json` is null, so we replicate the behavior.
                let null_value_treatment = match null_value_treatment {
                    NullValueTreatmentArg::ReturnNull => None,
                    NullValueTreatmentArg::Expr(arg) => {
                        let nvt = arg
                            .as_ref()
                            .map(|expr| {
                                <&str>::try_from(&expr.eval(record)?)?.parse::<NullValueTreatment>()
                            })
                            .transpose()?
                            .unwrap_or_default();

                        Some(nvt)
                    }
                };

                let new_json = if new_json.is_none() {
                    match null_value_treatment {
                        None => return Ok(DfValue::None),
                        Some(NullValueTreatment::UseJsonNull) => JsonValue::Null,
                        Some(NullValueTreatment::DeleteKey) => {
                            crate::eval::json::json_remove_path(&mut target_json, key_path)?;
                            return Ok(target_json.into());
                        }
                        Some(NullValueTreatment::ReturnTarget) => return Ok(target_json.into()),
                        Some(NullValueTreatment::RaiseException) => {
                            return Err(invalid_query_err!("JSON value must not be null"))
                        }
                    }
                } else {
                    new_json.to_json()?
                };

                crate::eval::json::json_set(
                    &mut target_json,
                    key_path,
                    new_json,
                    create_if_missing,
                )?;

                Ok(target_json.into())
            }
            BuiltinFunction::JsonbPretty(json) => {
                let json = json.eval(record)?.to_json()?;
                Ok(crate::eval::json::json_to_pretty(&json).into())
            }
            BuiltinFunction::Coalesce(arg1, rest_args) => {
                let val1 = arg1.eval(record)?;
                if !val1.is_none() {
                    return Ok(val1);
                }
                for arg in rest_args {
                    let val = arg.eval(record)?;
                    if !val.is_none() {
                        return Ok(val);
                    }
                }
                Ok(DfValue::None)
            }
            BuiltinFunction::Concat(arg1, rest_args) => {
                let mut s = <&str>::try_from(&non_null!(arg1.eval(record)?))?.to_owned();

                for arg in rest_args {
                    let val = non_null!(arg.eval(record)?);
                    s.push_str((&val).try_into()?)
                }

                text_with_collation(&s, ty)
            }
            BuiltinFunction::ConcatWs(separator, first_arg, rest_args) => {
                let separator = <&str>::try_from(&non_null!(separator.eval(record)?))?.to_owned();
                let mut result = String::new();
                let mut first = true;

                // Add the first argument if it's not NULL
                if let Ok(val) = first_arg.eval(record) {
                    if !val.is_none() {
                        result.push_str((&val).try_into()?);
                        first = false;
                    }
                }

                // Add the rest of the arguments, separated by the separator
                for arg in rest_args {
                    if let Ok(val) = arg.eval(record) {
                        if !val.is_none() {
                            if !first {
                                result.push_str(&separator);
                            }
                            result.push_str((&val).try_into()?);
                            first = false;
                        }
                    }
                }

                text_with_collation(&result, ty)
            }
            BuiltinFunction::Substring(string, from, len) => {
                let string = non_null!(string.eval(record)?);
                // MySQL implicitly casts non-string types to their string
                // representation for SUBSTRING. Fall back to Display when
                // the value isn't directly convertible to &str.
                let fallback;
                let s = match <&str>::try_from(&string) {
                    Ok(s) => s,
                    Err(_) => {
                        fallback = string.to_string();
                        &fallback
                    }
                };

                let from = match from {
                    Some(from) => non_null!(from.eval(record)?).try_into()?,
                    None => 1i64,
                };

                let len = match len {
                    Some(len) => non_null!(len.eval(record)?).try_into()?,
                    None => s.len() as i64 + 1,
                };

                if len <= 0 {
                    return Ok("".into());
                }

                let start = match from.cmp(&0) {
                    Ordering::Equal => return Ok("".into()),
                    Ordering::Less => {
                        let reverse_from = -from as usize;
                        if reverse_from > s.len() {
                            return Ok("".into());
                        }
                        s.len() - reverse_from
                    }
                    Ordering::Greater => (from - 1) as usize,
                };

                Ok(s.chars()
                    .skip(start)
                    .take(len as _)
                    .collect::<String>()
                    .into())
            }
            BuiltinFunction::SplitPart(string, delimiter, field) => {
                let string = non_null!(string.eval(record)?);
                let delimiter = non_null!(delimiter.eval(record)?);
                let field = <i64>::try_from(non_null!(field.eval(record)?))?;

                let string = <&str>::try_from(&string)?;
                let delimiter = <&str>::try_from(&delimiter)?;
                // Postgres never matches an empty delimiter, so the whole string is the only
                // field, where `str::split("")` would also split around every character.
                let mut parts = if delimiter.is_empty() {
                    Either::Left(std::iter::once(string))
                } else {
                    Either::Right(string.split(delimiter))
                };
                match field.cmp(&0) {
                    Ordering::Less => {
                        let parts = parts.collect::<Vec<_>>();
                        let rfield = -field as usize;
                        if rfield > parts.len() {
                            return text_with_collation("", ty);
                        }
                        text_with_collation(
                            parts.get(parts.len() - rfield).copied().unwrap_or(""),
                            ty,
                        )
                    }
                    Ordering::Equal => Err(invalid_query_err!("field position must not be zero")),
                    Ordering::Greater => text_with_collation(
                        parts
                            .nth((field - 1/* 1-indexed */).try_into().unwrap())
                            .unwrap_or(""),
                        ty,
                    ),
                }
            }
            BuiltinFunction::Greatest {
                args,
                compare_as,
                dialect,
            } => greatest_or_least(args, record, compare_as, ty, dialect, |v1, v2| v1 > v2),
            BuiltinFunction::Least {
                args,
                compare_as,
                dialect,
            } => greatest_or_least(args, record, compare_as, ty, dialect, |v1, v2| v1 < v2),
            BuiltinFunction::ArrayToString(array, delimiter, null_string) => {
                let elem_type = match array.ty() {
                    DfType::Array(t) => t.as_ref(),
                    _ => &DfType::Unknown,
                };
                let array = non_null!(array.eval(record)?);
                let array = array.as_array()?;
                let delimiter: String = delimiter.eval(record)?.try_into()?;
                let null_string = null_string
                    .as_ref()
                    .map(|ns| ns.eval(record))
                    .transpose()?
                    .filter(|ns| !ns.is_none())
                    .map(String::try_from)
                    .transpose()?;
                let mut res = String::new();
                let values = array.values();
                let filtered_values = if null_string.is_none() {
                    Either::Left(values.filter(|v| !v.is_none()))
                } else {
                    Either::Right(values)
                };
                for (i, val) in filtered_values.enumerate() {
                    if i != 0 {
                        res.push_str(&delimiter);
                    }

                    if val.is_none() {
                        if let Some(null_string) = &null_string {
                            res.push_str(null_string);
                        }
                    } else {
                        res.push_str(
                            (&val.coerce_to(&DfType::DEFAULT_TEXT, elem_type)?).try_into()?,
                        );
                    }
                }

                text_with_collation(&res, ty)
            }
            BuiltinFunction::DateTrunc(precision, source) => {
                let precision =
                    DateTruncPrecision::try_from(&non_null!(precision.eval(record)?)).unwrap();

                // When we eval on the `source`, we'll get a TimestampTz, regardless if the user
                // passed a timestamp or timestamptz, or if they wanted to cast to
                // timestamp or timestamptz. Thus, we'll need to coerce to the return type
                // (hopefully we figured that out correctly in the lowering).
                let ts = non_null!(source.eval(record)?);
                let coerced = ts.coerce_to(ty, &DfType::Unknown)?;
                let timestamptz = match coerced {
                    DfValue::TimestampTz(t) => t,
                    _ => {
                        // when PG can't figure out what date_trunc() to invoke, it errors like:
                        // ERROR:  function date_trunc(unknown, unknown) is not unique.
                        // HINT:  Could not choose a best candidate function. You might need to add
                        // explicit type casts.
                        // typically this is due to a literal timestamp string with not casting:
                        // date_trunc('day', '2038-01-01 03:08:00 -05:00')
                        return Err(invalid_query_err!(
                            "You might need to add explicit type casts to date_trunc() arguments."
                        ));
                    }
                };

                if timestamptz.is_infinite() {
                    // Postgres returns the same infinite value for date_trunc() on an infinite
                    // timestamp.
                    return Ok(DfValue::TimestampTz(timestamptz));
                }
                let datetime = timestamptz.to_chrono()?;
                Ok(DfValue::from(
                    date_trunc(precision, datetime.naive_utc()).unwrap(),
                ))
            }
            BuiltinFunction::Extract(field, expr) => {
                let ts = non_null!(expr.eval(record)?);
                // PostgreSQL 13 computes the second fields in double precision from the whole
                // seconds and the microseconds, so its last digit can differ from the exact value.
                let units_in_second = match field {
                    TimestampField::Second => Some(1.0),
                    TimestampField::Milliseconds => Some(1000.0),
                    _ => None,
                };
                if let (DfType::Double, Some(units)) = (ty, units_in_second) {
                    let (seconds, micros) = match &ts {
                        // The second fields of an infinite timestamp are NULL.
                        DfValue::TimestampTz(tz) if tz.is_infinite() => return Ok(DfValue::None),
                        DfValue::TimestampTz(tz) => {
                            let dt = tz.to_chrono()?.naive_utc();
                            (dt.second(), dt.nanosecond() / NANOS_IN_MICRO)
                        }
                        DfValue::Time(tm) => (u32::from(tm.seconds()), tm.microseconds()),
                        _ => internal!("EXTRACT function input expected to be DfValue::TimestampTz or DfValue::Time. Found {}", ts),
                    };
                    return Ok(DfValue::Double(
                        f64::from(seconds) * units + f64::from(micros) / (1_000_000.0 / units),
                    ));
                }
                if let DfValue::TimestampTz(tz) = ts {
                    extract_from_timestamptz(*field, &tz)
                } else if let DfValue::Time(tm) = ts {
                    extract_from_time(*field, &tm)
                } else {
                    internal!("EXTRACT function input expected to be DfValue::TimestampTz or DfValue::Time. Found {}", ts);
                }
                .and_then(|value| value.coerce_to(ty, &DfType::Unknown))
            }
            BuiltinFunction::Lower {
                expr, collation, ..
            } => {
                let df_val = non_null!(expr.eval(record)?);
                let txt = <&str>::try_from(&df_val)?.to_lowercase();
                Ok(DfValue::from_str_and_collation(txt.as_str(), *collation))
            }
            BuiltinFunction::Upper {
                expr, collation, ..
            } => {
                let df_val = non_null!(expr.eval(record)?);
                let txt = <&str>::try_from(&df_val)?.to_uppercase();
                Ok(DfValue::from_str_and_collation(txt.as_str(), *collation))
            }
            BuiltinFunction::Length {
                expr,
                in_bytes,
                dialect,
            } => {
                let s = non_null!(expr.eval(record)?);
                match dialect.engine() {
                    SqlEngine::PostgreSQL => {
                        if !matches!(s, DfValue::Text(_) | DfValue::TinyText(_)) {
                            return Err(invalid_query_err!("LENGTH() requires a string argument"));
                        };
                        let s = s.to_string();
                        let len = if *in_bytes {
                            s.len() as i64
                        } else {
                            s.chars().count() as i64
                        };
                        Ok(DfValue::Int(len))
                    }
                    SqlEngine::MySQL => match s {
                        DfValue::None
                        | DfValue::Default
                        | DfValue::Max
                        | DfValue::PassThrough(_)
                        | DfValue::BitVector(_)
                        | DfValue::Array(_)
                        | DfValue::ByteArray(_) => Ok(DfValue::None),
                        DfValue::Double(_)
                        | DfValue::Float(_)
                        | DfValue::Int(_)
                        | DfValue::Numeric(_)
                        | DfValue::Text(_)
                        | DfValue::Time(_)
                        | DfValue::TimestampTz(_)
                        | DfValue::TinyText(_)
                        | DfValue::UnsignedInt(_) => {
                            let s = s.to_string();
                            let len = if *in_bytes {
                                s.len() as i64
                            } else {
                                s.chars().count() as i64
                            };
                            Ok(DfValue::Int(len))
                        }
                    },
                }
            }
            BuiltinFunction::Ascii { expr, dialect } => {
                let val = non_null!(expr.eval(record)?);
                ascii(&val, dialect, ty)
            }
            BuiltinFunction::Hex(expr) => {
                let input = non_null!(expr.eval(record)?);
                match input {
                    DfValue::Int(n) => Ok(format!("{n:X}").into()),
                    DfValue::UnsignedInt(n) => Ok(format!("{n:X}").into()),
                    DfValue::Text(_) | DfValue::TinyText(_) => {
                        let bytes = input.as_bytes()?;
                        let hex = bytes.iter().fold(String::new(), |mut output, b| {
                            // Discard `Result` because the `impl fmt::Write for String` can't fail,
                            // so let's not bother converting an error that will never occur.
                            let _ = write!(output, "{b:02X}");
                            output
                        });
                        Ok(hex.into())
                    }
                    _ => Err(invalid_query_err!(
                        "HEX function requires a numeric or string argument"
                    )),
                }
            }
            BuiltinFunction::SpatialAsText { expr, dialect } => {
                let df_val = non_null!(expr.eval(record)?);
                match df_val {
                    DfValue::ByteArray(bytes) => {
                        let text = match dialect.engine() {
                            SqlEngine::MySQL => try_get_mysql_spatial_text(&bytes),
                            SqlEngine::PostgreSQL => try_get_postgis_spatial_text(&bytes, false),
                        }
                        .map_err(|e| invalid_query_err!("{}", e))?;
                        Ok(DfValue::Text(text.as_str().into()))
                    }
                    _ => Err(invalid_query_err!(
                        "SpatialAsText requires a geometric argument (in the form of a byte array)"
                    )),
                }
            }
            BuiltinFunction::SpatialAsEWKT { expr } => {
                let df_val = non_null!(expr.eval(record)?);
                match df_val {
                    DfValue::ByteArray(bytes) => {
                        let text = try_get_postgis_spatial_text(&bytes, true)
                            .map_err(|e| invalid_query_err!("{}", e))?;
                        Ok(DfValue::Text(text.as_str().into()))
                    }
                    _ => Err(invalid_query_err!(
                        "SpatialAsEWKT requires a geometric argument (in the form of a byte array)"
                    )),
                }
            }
            BuiltinFunction::Bucket { expr, interval } => {
                let datetime_val = non_null!(expr.eval(record)?);

                let (datetime, tz) = match datetime_val {
                    DfValue::TimestampTz(ts) if ts.is_infinite() => {
                        return Ok(DfValue::TimestampTz(ts))
                    }
                    DfValue::TimestampTz(ts) if ts.has_timezone() => {
                        (ts.to_chrono()?, Some(ts.to_chrono()?.timezone()))
                    }
                    DfValue::TimestampTz(ts) => (ts.to_chrono()?, None),
                    _ => {
                        return Err(invalid_query_err!(
                            "Bucket function requires a timestamp or timestamptz argument"
                        ))
                    }
                };

                let bucket = match interval {
                    TimeInterval::Year(n) => {
                        let year = datetime.year();
                        let floored_year = (year / (n.get() as i32)) * (n.get() as i32);
                        NaiveDate::from_ymd_opt(floored_year, 1, 1)
                            .and_then(|d| d.and_hms_opt(0, 0, 0))
                            .ok_or_else(|| {
                                invalid_query_err!("Invalid year calculation in bucket function")
                            })?
                    }
                    TimeInterval::Month(n) => {
                        let month = datetime.year() as usize * 12 + datetime.month0() as usize;

                        let floored_month = (month / n.get()) * n.get();
                        let year = floored_month / 12;
                        let month = floored_month % 12;

                        NaiveDate::from_ymd_opt(year as i32, (month as u32) + 1, 1)
                            .and_then(|d| d.and_hms_opt(0, 0, 0))
                            .ok_or_else(|| {
                                invalid_query_err!("Invalid month calculation in bucket function")
                            })?
                    }
                    TimeInterval::Day(n) => {
                        let unix_days = datetime.date_naive().num_days_from_ce();
                        let floored_days = (unix_days / (n.get() as i32)) * (n.get() as i32);
                        NaiveDate::from_num_days_from_ce_opt(floored_days)
                            .and_then(|d| d.and_hms_opt(0, 0, 0))
                            .ok_or_else(|| {
                                invalid_query_err!("Invalid day calculation in bucket function")
                            })?
                    }
                    TimeInterval::Hour(n) => {
                        let total_hours =
                            datetime.num_days_from_ce() as i64 * 24 + datetime.hour() as i64;
                        let floored_hours = (total_hours / (n.get() as i64)) * (n.get() as i64);
                        let days = floored_hours / 24;
                        let hours = floored_hours % 24;
                        NaiveDate::from_num_days_from_ce_opt(days as i32)
                            .and_then(|d| d.and_hms_opt(hours as u32, 0, 0))
                            .ok_or_else(|| {
                                invalid_query_err!("Invalid hour calculation in bucket function")
                            })?
                    }
                    TimeInterval::Minute(n) => {
                        let total_minutes = datetime.num_days_from_ce() as i64 * 24 * 60
                            + datetime.hour() as i64 * 60
                            + datetime.minute() as i64;
                        let floored_minutes = (total_minutes / (n.get() as i64)) * (n.get() as i64);
                        let days = floored_minutes / (24 * 60);
                        let remaining_minutes = floored_minutes % (24 * 60);
                        let hours = remaining_minutes / 60;
                        let minutes = remaining_minutes % 60;
                        NaiveDate::from_num_days_from_ce_opt(days as i32)
                            .and_then(|d| d.and_hms_opt(hours as u32, minutes as u32, 0))
                            .ok_or_else(|| {
                                invalid_query_err!("Invalid minute calculation in bucket function")
                            })?
                    }
                    TimeInterval::Second(n) => {
                        let total_seconds = datetime.timestamp();
                        let floored_seconds = (total_seconds / (n.get() as i64)) * (n.get() as i64);
                        chrono::DateTime::from_timestamp(floored_seconds, 0)
                            .map(|dt| dt.naive_utc())
                            .ok_or_else(|| {
                                invalid_query_err!("Invalid second calculation in bucket function")
                            })?
                    }
                };

                if let Some(tz) = tz {
                    let bucket_tz = bucket.and_local_timezone(tz).single().ok_or_else(|| {
                        invalid_query_err!("Ambiguous timezone in bucket function")
                    })?;

                    Ok(DfValue::TimestampTz(bucket_tz.into()))
                } else {
                    Ok(DfValue::TimestampTz(bucket.into()))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDate, NaiveTime};
    use chrono_tz::{Asia, Atlantic};
    use lazy_static::lazy_static;
    use pretty_assertions::assert_eq;
    use readyset_errors::{internal, internal_err};
    use readyset_sql::Dialect::*;
    use readyset_sql_parsing::parse_expr;
    use readyset_util::arbitrary::{
        arbitrary_timestamp_naive_date_time, arbitrary_timestamp_naive_date_time_for_timezone,
    };
    use test_strategy::proptest;
    use test_utils::tags;

    use super::*;
    use crate::eval::tests::{eval_expr, try_eval_expr};
    use crate::lower::tests::resolve_columns;
    use crate::utils::strings_to_array_expr;
    use crate::{Dialect, LowerContext};

    /// Resolves columns with names like `c0`, `c1`, `c2` to the corresponding number, with type
    /// Unknown
    fn numbered_columns() -> impl LowerContext {
        resolve_columns(|c| {
            if c.table.is_some() {
                internal!("Qualified columns not allowed")
            }
            let Some(number_s) = c.name.strip_prefix('c') else {
                internal!("Column name must start with 'c'")
            };

            let column_idx = number_s
                .parse()
                .map_err(|e| internal_err!("Could not parse column index: {e}"))?;

            Ok((column_idx, DfType::Unknown))
        })
    }

    fn parse_and_lower(expr: &str, dialect: readyset_sql::Dialect) -> Expr {
        let ast = parse_expr(dialect, expr).unwrap();
        let expr_dialect = match dialect {
            PostgreSQL => crate::Dialect::DEFAULT_POSTGRESQL,
            MySQL => crate::Dialect::DEFAULT_MYSQL,
        };
        Expr::lower(ast, expr_dialect, &numbered_columns()).unwrap()
    }

    fn lower_for_mysql(expr: &str, version: &str) -> Expr {
        let ast = parse_expr(MySQL, expr).unwrap();
        let dialect = crate::Dialect::DEFAULT_MYSQL.with_version(version);
        Expr::lower(ast, dialect, &numbered_columns()).unwrap()
    }

    /// `convert_tz(c0, c1, c2)` as lowering builds it for literal zones. Lowering leaves a zone
    /// that is not a literal to the upstream, but evaluation must handle every zone a literal names.
    fn convert_tz_over_columns() -> Expr {
        let Expr::Call { func, ty } = parse_and_lower("convert_tz(c0, '+00:00', '+00:00')", MySQL)
        else {
            panic!("CONVERT_TZ lowers to a call");
        };
        let BuiltinFunction::ConvertTZ {
            args: [input, _, _],
            timestamp_reaches_3001,
            utc_offsets_reach_14_hours,
        } = *func
        else {
            panic!("CONVERT_TZ lowers to ConvertTZ");
        };
        let zone = |index| Expr::Column {
            index,
            ty: DfType::DEFAULT_TEXT,
        };
        Expr::Call {
            func: Box::new(BuiltinFunction::ConvertTZ {
                args: [input, zone(1), zone(2)],
                timestamp_reaches_3001,
                utc_offsets_reach_14_hours,
            }),
            ty,
        }
    }

    /// Postgres passes non-finite values through `round` unchanged.
    #[test]
    fn eval_call_round_non_finite() {
        let round = parse_and_lower("round(c0)", PostgreSQL);
        for val in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            assert_eq!(
                round.eval(&[DfValue::Double(val)]).unwrap(),
                DfValue::Double(val),
                "round({val})"
            );
            assert_eq!(
                round.eval(&[DfValue::Float(val as f32)]).unwrap(),
                DfValue::Float(val as f32),
                "round({val} as f32)"
            );
        }

        let round_to_2 = parse_and_lower("round(c0, 2)", PostgreSQL);
        for decimal in [
            readyset_decimal::Decimal::Infinity,
            readyset_decimal::Decimal::NegativeInfinity,
            readyset_decimal::Decimal::NaN,
        ] {
            let value = DfValue::Numeric(std::sync::Arc::new(decimal));
            assert_eq!(
                round_to_2.eval(std::slice::from_ref(&value)).unwrap(),
                value
            );
        }
    }

    #[test]
    fn eval_call_convert_tz_with_utc_offsets() {
        // Expected values come from MySQL 8.4.
        let expr = convert_tz_over_columns();
        let datetime = NaiveDate::from_ymd_opt(2020, 1, 1)
            .unwrap()
            .and_hms_opt(10, 0, 0)
            .unwrap();
        let eval = |src: &str, target: &str| {
            expr.eval::<DfValue>(&[datetime.into(), src.into(), target.into()])
                .unwrap()
        };
        let at = |d: u32, h: u32, m: u32| {
            DfValue::from(
                NaiveDate::from_ymd_opt(2020, 1, d)
                    .unwrap()
                    .and_hms_opt(h, m, 0)
                    .unwrap(),
            )
        };
        assert_eq!(eval("+00:00", "+05:30"), at(1, 15, 30));
        assert_eq!(eval("+0:00", "+1:00"), at(1, 11, 0));
        assert_eq!(eval("+00:00", "-00:00"), at(1, 10, 0));
        assert_eq!(eval("+05:30", "+00:00"), at(1, 4, 30));
        assert_eq!(eval("UTC", "+05:30"), at(1, 15, 30));
        assert_eq!(eval("+00:00", "Asia/Tokyo"), at(1, 19, 0));
        assert_eq!(
            eval("+00:00", "-13:59"),
            DfValue::from(
                NaiveDate::from_ymd_opt(2019, 12, 31)
                    .unwrap()
                    .and_hms_opt(20, 1, 0)
                    .unwrap()
            )
        );
        assert_eq!(eval("+00:00", "+14:00"), at(2, 0, 0));
        assert_eq!(eval("+00:00", "+05:3"), at(1, 15, 3));
        assert_eq!(eval("+00:00", "+005:30"), at(1, 15, 30));
        assert_eq!(eval("+00:00", "+:30"), at(1, 10, 30));
        for bad in [
            "+14:01", "-14:00", "+00:60", "05:30", "+5", "+05:30 ", "+0530", "+05:", "+:5",
        ] {
            assert_eq!(eval("+00:00", bad), DfValue::None, "target {bad:?}");
        }
    }

    #[test]
    fn eval_call_convert_tz_offset_range_by_version() {
        let convert = |zone: &str, version| {
            let expr = format!("convert_tz('2020-01-01 10:00:00', '+00:00', '{zone}')");
            let result = lower_for_mysql(&expr, version).eval::<DfValue>(&[]);
            result.unwrap().to_string()
        };
        assert_eq!(convert("+13:00", "8.0.18"), "2020-01-01 23:00:00");
        assert_eq!(convert("-12:59", "8.0.18"), "2019-12-31 21:01:00");
        assert_eq!(convert("+13:01", "8.0.18"), "NULL");
        assert_eq!(convert("-13:00", "8.0.18"), "NULL");
        assert_eq!(convert("+14:00", "8.0.19"), "2020-01-02 00:00:00");
        assert_eq!(convert("-13:59", "8.0.19"), "2019-12-31 20:01:00");
        assert_eq!(convert("+14:01", "8.0.19"), "NULL");
        assert_eq!(convert("-14:00", "8.0.19"), "NULL");
    }

    #[test]
    fn eval_call_convert_tz_outside_the_timestamp_range() {
        let convert = |datetime: &str, version| {
            let expr = format!("convert_tz('{datetime}', '+00:00', '+01:00')");
            let result = lower_for_mysql(&expr, version).eval::<DfValue>(&[]);
            result.unwrap().to_string()
        };
        assert_eq!(
            convert("2038-01-19 03:14:07", "8.0.27"),
            "2038-01-19 04:14:07"
        );
        assert_eq!(
            convert("2038-01-19 03:14:08", "8.0.27"),
            "2038-01-19 03:14:08"
        );
        assert_eq!(
            convert("2038-01-19 03:14:08", "8.0.28"),
            "2038-01-19 04:14:08"
        );
        assert_eq!(
            convert("3001-01-18 23:59:59", "8.0.28"),
            "3001-01-19 00:59:59"
        );
        assert_eq!(
            convert("3001-01-19 00:00:00", "8.0.28"),
            "3001-01-19 00:00:00"
        );
    }

    #[test]
    fn eval_call_convert_tz() {
        let expr = convert_tz_over_columns();
        let datetime = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2003, 10, 12).unwrap(),
            NaiveTime::from_hms_opt(5, 13, 33).unwrap(),
        );
        let expected = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2003, 10, 12).unwrap(),
            NaiveTime::from_hms_opt(11, 58, 33).unwrap(),
        );
        let src = "Atlantic/Cape_Verde";
        let target = "Asia/Kathmandu";
        assert_eq!(
            expr.eval::<DfValue>(&[datetime.into(), src.into(), target.into()])
                .unwrap(),
            expected.into()
        );
        assert_eq!(
            expr.eval::<DfValue>(&[datetime.into(), "invalid timezone".into(), target.into()])
                .unwrap(),
            DfValue::None
        );
        assert_eq!(
            expr.eval::<DfValue>(&[datetime.into(), src.into(), "invalid timezone".into()])
                .unwrap(),
            DfValue::None
        );

        let string_datetime = datetime.to_string();
        assert_eq!(
            expr.eval::<DfValue>(&[string_datetime.clone().into(), src.into(), target.into()])
                .unwrap(),
            expected.into()
        );

        assert_eq!(
            expr.eval::<DfValue>(&[
                string_datetime.clone().into(),
                "invalid timezone".into(),
                target.into()
            ])
            .unwrap(),
            DfValue::None
        );
        assert_eq!(
            expr.eval::<DfValue>(&[
                string_datetime.into(),
                src.into(),
                "invalid timezone".into()
            ])
            .unwrap(),
            DfValue::None
        );
    }

    #[test]
    fn eval_call_day_of_week() {
        let expr = parse_and_lower("dayofweek(c0)", MySQL);
        let expected = DfValue::Int(2);

        let date = NaiveDate::from_ymd_opt(2021, 3, 22).unwrap(); // Monday

        assert_eq!(expr.eval::<DfValue>(&[date.into()]).unwrap(), expected);
        assert_eq!(
            expr.eval::<DfValue>(&[date.to_string().into()]).unwrap(),
            expected
        );

        let datetime = NaiveDateTime::new(
            date, // Monday
            NaiveTime::from_hms_opt(18, 8, 00).unwrap(),
        );
        assert_eq!(expr.eval::<DfValue>(&[datetime.into()]).unwrap(), expected);
        assert_eq!(
            expr.eval::<DfValue>(&[datetime.to_string().into()])
                .unwrap(),
            expected
        );

        assert_eq!(expr.eval(&[DfValue::None]), Ok(DfValue::None));
    }

    #[test]
    fn eval_call_if_null() {
        let expr = parse_and_lower("ifnull(c0, c1)", MySQL);
        let value = DfValue::Int(2);

        assert_eq!(
            expr.eval(&[DfValue::None, DfValue::from(2)]).unwrap(),
            value
        );
        assert_eq!(
            expr.eval(&[DfValue::from(2), DfValue::from(3)]).unwrap(),
            value
        );

        let expr2 = parse_and_lower("ifnull(null, c0)", MySQL);
        assert_eq!(expr2.eval::<DfValue>(&[2.into()]).unwrap(), value);

        let expr3 = parse_and_lower("ifnull(c0, 2)", MySQL);
        assert_eq!(expr3.eval(&[DfValue::None]).unwrap(), value);
    }

    #[test]
    fn eval_call_month() {
        let expr = parse_and_lower("month(c0)", MySQL);
        let datetime = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2003, 10, 12).unwrap(),
            NaiveTime::from_hms_opt(5, 13, 33).unwrap(),
        );
        let expected = 10_u32;
        assert_eq!(
            expr.eval(&[DfValue::from(datetime)]).unwrap(),
            expected.into()
        );
        assert_eq!(
            expr.eval::<DfValue>(&[datetime.to_string().into()])
                .unwrap(),
            expected.into()
        );
        assert_eq!(
            expr.eval::<DfValue>(&[datetime.date().into()]).unwrap(),
            expected.into()
        );
        assert_eq!(
            expr.eval::<DfValue>(&[datetime.date().to_string().into()])
                .unwrap(),
            expected.into()
        );
        assert_eq!(
            expr.eval::<DfValue>(&["invalid date".into()]).unwrap(),
            DfValue::None
        );
    }

    #[test]
    fn eval_call_timediff_of_a_date_and_a_datetime() {
        let date = NaiveDate::from_ymd_opt(2020, 1, 1).unwrap();
        let dt = date.and_hms_opt(12, 30, 45).unwrap();
        for (expr, args, positive) in [
            (
                "timediff(cast(c0 as datetime), cast(c1 as date))",
                [dt.into(), date.into()],
                true,
            ),
            (
                "timediff(cast(c0 as date), cast(c1 as datetime))",
                [date.into(), dt.into()],
                false,
            ),
        ] {
            let eval = |version| {
                lower_for_mysql(expr, version)
                    .eval::<DfValue>(&args)
                    .unwrap()
            };
            assert_eq!(eval("9.6.0"), DfValue::None);
            assert_eq!(
                eval("9.7.0"),
                DfValue::Time(MySqlTime::from_hmsus(positive, 12, 30, 45, 0))
            );
        }
        assert_eq!(
            parse_and_lower("timediff(cast(c0 as date), cast(c1 as date))", MySQL)
                .eval::<DfValue>(&[date.into(), date.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 0, 0, 0, 0))
        );
    }

    /// Expected values are MySQL 8.0's.
    #[test]
    fn eval_call_timediff_reads_a_string_by_its_content() {
        let date: DfValue = NaiveDate::from_ymd_opt(2020, 1, 1).unwrap().into();
        let dt: DfValue = NaiveDate::from_ymd_opt(2020, 2, 1)
            .unwrap()
            .and_hms_opt(12, 30, 45)
            .unwrap()
            .into();
        let tm = DfValue::Time(MySqlTime::from_hmsus(true, 12, 30, 45, 0));
        let eval = |expr, arg: &DfValue| {
            parse_and_lower(expr, MySQL)
                .eval::<DfValue>(std::slice::from_ref(arg))
                .unwrap()
        };
        for (expr, arg) in [
            ("timediff(cast(c0 as date), '2020-02-01 12:30:45')", &date),
            ("timediff('2020-02-01 12:30:45', cast(c0 as date))", &date),
            ("timediff(cast(c0 as datetime), '2020-01-01')", &dt),
            ("timediff(cast(c0 as date), '12:30:45')", &date),
            ("timediff(cast(c0 as time), 'abc')", &tm),
            ("timediff(cast(c0 as time), '')", &tm),
            ("timediff('2020-02-01 12:30:45', '2020-01-01')", &tm),
            ("timediff('1999-01-01', '12:30:45')", &tm),
            ("timediff('abc', 'abc')", &tm),
            ("timediff('infinity', 'infinity')", &tm),
            ("timediff(cast(c0 as datetime), 'infinity')", &dt),
        ] {
            assert_eq!(eval(expr, arg), DfValue::None, "{expr}");
        }
        for (expr, arg, expected) in [
            (
                "timediff(cast(c0 as date), '2020-01-02')",
                &date,
                "-24:00:00",
            ),
            ("timediff(cast(c0 as time), '2020-01-01')", &tm, "12:10:25"),
            ("timediff('2020-01-02', '2020-01-01')", &tm, "00:00:00"),
            ("timediff('2020-01-01', '-12:30:45')", &tm, "12:51:05"),
        ] {
            assert_eq!(eval(expr, arg).to_string(), expected, "{expr}");
        }
    }

    /// Date and time builtins on `infinity` and `-infinity`, as Postgres evaluates them.
    #[test]
    fn eval_infinity_date_builtins() {
        for (text, negative) in [("infinity", false), ("-infinity", true)] {
            let ts = format!("cast('{text}' as timestamp)");
            let tstz = format!("cast('{text}' as timestamptz)");
            let date = format!("cast('{text}' as date)");
            let infinite = DfValue::TimestampTz(if negative {
                TimestampTz::neg_infinity()
            } else {
                TimestampTz::pos_infinity()
            });
            let unbounded = DfValue::from(if negative {
                Decimal::NegativeInfinity
            } else {
                Decimal::Infinity
            });

            // Fields that grow with time are infinite, the others are NULL.
            for field in [
                "year",
                "century",
                "decade",
                "millennium",
                "isoyear",
                "julian",
                "epoch",
            ] {
                for value in [&ts, &date] {
                    let expr = format!("extract({field} from {value})");
                    assert_eq!(eval_expr(&expr, PostgreSQL), unbounded, "{expr}");
                }
            }
            for field in ["quarter", "month", "week", "day", "dow", "isodow", "doy"] {
                for value in [&ts, &date] {
                    let expr = format!("extract({field} from {value})");
                    assert_eq!(eval_expr(&expr, PostgreSQL), DfValue::None, "{expr}");
                }
            }

            // A time field is NULL for a timestamp, and still an error for a date.
            for field in ["hour", "minute", "second"] {
                let expr = format!("extract({field} from {ts})");
                assert_eq!(eval_expr(&expr, PostgreSQL), DfValue::None, "{expr}");
                let expr = format!("extract({field} from {date})");
                assert!(try_eval_expr(&expr, PostgreSQL).is_err(), "{expr}");
            }

            // date_trunc and AT TIME ZONE keep the infinite value.
            for expr in [
                format!("date_trunc('day', {ts})"),
                format!("date_trunc('day', {tstz})"),
                format!("{ts} at time zone 'UTC'"),
                format!("{tstz} at time zone 'UTC'"),
            ] {
                assert_eq!(eval_expr(&expr, PostgreSQL), infinite, "{expr}");
            }

            // bucket keeps the infinite value.
            let bucket = Expr::Call {
                func: Box::new(BuiltinFunction::Bucket {
                    expr: Expr::Column {
                        index: 0,
                        ty: DfType::TimestampTz {
                            subsecond_digits: 6,
                        },
                    },
                    interval: TimeInterval::Hour(1.try_into().unwrap()),
                }),
                ty: DfType::TimestampTz {
                    subsecond_digits: 6,
                },
            };
            assert_eq!(
                bucket.eval(std::slice::from_ref(&infinite)).unwrap(),
                infinite,
                "{text}"
            );
        }
    }

    /// PostgreSQL 13 returns EXTRACT as a double precision, and reads a date as midnight for a
    /// time field.
    #[test]
    fn eval_infinity_extract_postgres_13() {
        let eval = |expr: &str| {
            let ast = parse_expr(PostgreSQL, expr).unwrap();
            let dialect = crate::Dialect::DEFAULT_POSTGRESQL.with_version("13.0");
            Expr::lower(ast, dialect, &numbered_columns())
                .unwrap()
                .eval::<DfValue>(&[])
                .unwrap()
        };
        for (text, unbounded) in [
            ("infinity", f64::INFINITY),
            ("-infinity", f64::NEG_INFINITY),
        ] {
            for ty in ["timestamp", "timestamptz", "date"] {
                let value = format!("cast('{text}' as {ty})");
                for field in ["year", "epoch"] {
                    let expr = format!("extract({field} from {value})");
                    assert_eq!(eval(&expr), DfValue::Double(unbounded), "{expr}");
                }
                for field in ["day", "hour", "second", "milliseconds"] {
                    let expr = format!("extract({field} from {value})");
                    assert_eq!(eval(&expr), DfValue::None, "{expr}");
                }
            }
        }
    }

    #[test]
    fn eval_zero_date_builtins_return_null_or_the_stored_component() {
        let eval = |expr: &str| parse_and_lower(expr, MySQL).eval::<DfValue>(&[]).unwrap();

        // Functions that need a real instant return NULL on the zero date, matching MySQL.
        for expr in [
            "convert_tz('0000-00-00 00:00:00', '+00:00', '+05:00')",
            "dayofweek('0000-00-00')",
        ] {
            assert_eq!(eval(expr), DfValue::None, "{expr}");
        }

        // TIMEDIFF doesn't special-case the zero date at all: it treats it as an extremely
        // early point in time, computes a huge duration, and that saturates to the TIME type's
        // bound the same way it would for any other out-of-range difference. Verified against
        // MySQL: `SELECT timediff('0000-00-00 00:00:00', '2020-01-01 00:00:00')` -> -838:59:59.
        assert_eq!(
            eval("timediff('0000-00-00 00:00:00', '2020-01-01 00:00:00')").to_string(),
            "-838:59:59"
        );
        assert_eq!(
            eval("timediff('2020-01-01 00:00:00', '0000-00-00 00:00:00')").to_string(),
            "838:59:59"
        );

        // Functions that read a stored component directly return it as-is (0), like
        // YEAR()/MONTH()/DAY() and EXTRACT() do in MySQL.
        assert_eq!(eval("month('0000-00-00')"), DfValue::UnsignedInt(0));
        for field in ["year", "month", "day", "hour", "minute", "second"] {
            assert_eq!(
                eval(&format!(
                    "extract({field} from cast('0000-00-00 00:00:00' as datetime))"
                )),
                DfValue::Int(0),
                "{field}"
            );
        }

        // DATE_FORMAT prints zeros for numeric fields, and NULL for a name, weekday or week field.
        // Verified against MySQL, except the week fields, where MySQL prints an overflowed value.
        let zero = "cast('0000-00-00 00:00:00' as datetime)";
        for (fmt, expected) in [
            ("%Y-%m-%d %H:%i:%s", "0000-00-00 00:00:00"),
            ("%y %c %e %j %D %f %k", "00 0 0 000 0th 000000 0"),
            ("%r %T %p %h %I %l", "12:00:00 AM 00:00:00 AM 12 12 12"),
            ("abc %q %%", "abc q %"),
        ] {
            let expr = format!("date_format({zero}, '{fmt}')");
            assert_eq!(eval(&expr), DfValue::from(expected), "{fmt}");
        }
        for fmt in [
            "%a", "%b", "%M", "%W", "%w", "%Y %W", "%U", "%u", "%V", "%v", "%X", "%x",
        ] {
            let expr = format!("date_format({zero}, '{fmt}')");
            assert_eq!(eval(&expr), DfValue::None, "{fmt}");
        }

        // Unlike a non-zero DATE, EXTRACT of a time field from a DATE-only zero value doesn't
        // error: MySQL returns 0 for it too. Verified against MySQL:
        // `SELECT extract(hour from d) FROM zero_date_test WHERE id = <a zero date>` -> 0.
        assert_eq!(
            eval("extract(hour from cast('0000-00-00' as date))"),
            DfValue::Int(0)
        );
    }

    #[test]
    fn eval_call_timediff() {
        let expr = parse_and_lower("timediff(c0, c1)", MySQL);
        let param1 = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2003, 10, 12).unwrap(),
            NaiveTime::from_hms_opt(5, 13, 33).unwrap(),
        );
        let param2 = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2003, 10, 14).unwrap(),
            NaiveTime::from_hms_opt(4, 13, 33).unwrap(),
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(false, 47, 0, 0, 0))
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.to_string().into(), param2.to_string().into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(false, 47, 0, 0, 0))
        );
        let param1 = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2003, 10, 12).unwrap(),
            NaiveTime::from_hms_opt(5, 13, 33).unwrap(),
        );
        let param2 = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2003, 10, 10).unwrap(),
            NaiveTime::from_hms_opt(4, 13, 33).unwrap(),
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 49, 0, 0, 0))
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.to_string().into(), param2.to_string().into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 49, 0, 0, 0))
        );
        let param2 = NaiveTime::from_hms_opt(4, 13, 33).unwrap();
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::None
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.to_string().into(), param2.to_string().into()])
                .unwrap(),
            DfValue::None
        );
        let param1 = NaiveTime::from_hms_opt(5, 13, 33).unwrap();
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 1, 0, 0, 0))
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.to_string().into(), param2.to_string().into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 1, 0, 0, 0))
        );
        let param1 = "not a date nor time";
        let param2 = "01:00:00.4";
        for args in [[param1, param2], [param2, param1]] {
            assert_eq!(
                expr.eval::<DfValue>(&args.map(DfValue::from)).unwrap(),
                DfValue::None
            );
        }
        let param1 = "00:00:00";
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(false, 1, 0, 0, 400_000))
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param2.into(), param1.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 1, 0, 0, 400_000))
        );

        let param2 = "10000.4";
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(false, 1, 0, 0, 400_000))
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param2.into(), param1.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 1, 0, 0, 400_000))
        );

        let param2: f32 = 3.57;
        assert_eq!(
            expr.eval::<DfValue>(&[From::from(param1), DfValue::try_from(param2).unwrap()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_microseconds(
                (-param2 * 1_000_000_f32) as i64
            ))
        );

        let param2: f64 = 3.57;
        assert_eq!(
            expr.eval::<DfValue>(&[From::from(param1), DfValue::try_from(param2).unwrap()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_microseconds(
                (-param2 * 1_000_000_f64) as i64
            ))
        );
    }

    #[test]
    fn eval_call_addtime_past_the_time_range() {
        let addtime = |version| lower_for_mysql("addtime(cast(c0 as time), c1)", version);
        let limit = DfValue::Time(MySqlTime::MAX);
        for (args, before_9_5, from_9_5) in [
            (["838:00:00", "00:59:59"], &limit, &limit),
            (["838:00:00", "01:00:00"], &limit, &DfValue::None),
            (
                ["-838:00:00", "-01:00:00"],
                &DfValue::Time(MySqlTime::MIN),
                &DfValue::None,
            ),
        ] {
            let args = args.map(DfValue::from);
            assert_eq!(
                &addtime("9.4.0").eval::<DfValue>(&args).unwrap(),
                before_9_5
            );
            assert_eq!(&addtime("9.5.0").eval::<DfValue>(&args).unwrap(), from_9_5);
        }
    }

    #[test]
    fn eval_call_addtime() {
        let expr = parse_and_lower("addtime(c0, c1)", MySQL);
        let param1 = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2003, 10, 12).unwrap(),
            NaiveTime::from_hms_opt(5, 13, 33).unwrap(),
        );
        let param2 = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2003, 10, 14).unwrap(),
            NaiveTime::from_hms_opt(4, 13, 33).unwrap(),
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::None
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.to_string().into(), param2.to_string().into()])
                .unwrap(),
            DfValue::None
        );
        let param2 = NaiveTime::from_hms_opt(4, 13, 33).unwrap();
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::TimestampTz(
                NaiveDateTime::new(
                    NaiveDate::from_ymd_opt(2003, 10, 12).unwrap(),
                    NaiveTime::from_hms_opt(9, 27, 6).unwrap(),
                )
                .into()
            )
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.to_string().into(), param2.to_string().into()])
                .unwrap(),
            DfValue::TimestampTz(
                NaiveDateTime::new(
                    NaiveDate::from_ymd_opt(2003, 10, 12).unwrap(),
                    NaiveTime::from_hms_opt(9, 27, 6).unwrap(),
                )
                .into()
            )
        );
        let param2 = MySqlTime::from_hmsus(false, 3, 11, 35, 0);
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::TimestampTz(
                NaiveDateTime::new(
                    NaiveDate::from_ymd_opt(2003, 10, 12).unwrap(),
                    NaiveTime::from_hms_opt(2, 1, 58).unwrap(),
                )
                .into()
            )
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.to_string().into(), param2.to_string().into()])
                .unwrap(),
            DfValue::TimestampTz(
                NaiveDateTime::new(
                    NaiveDate::from_ymd_opt(2003, 10, 12).unwrap(),
                    NaiveTime::from_hms_opt(2, 1, 58).unwrap(),
                )
                .into()
            )
        );
        let param1 = MySqlTime::from_hmsus(true, 10, 12, 44, 123_000);
        assert_eq!(
            expr.eval::<DfValue>(&[param2.into(), param1.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 7, 1, 9, 123_000))
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param2.to_string().into(), param1.to_string().into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 7, 1, 9, 123_000))
        );
        let param1 = "not a date nor time";
        let param2 = "01:00:00.4";
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 1, 0, 0, 400_000))
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param2.into(), param1.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 1, 0, 0, 400_000))
        );

        let param2 = "10000.4";
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 1, 0, 0, 400_000))
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param2.into(), param1.into()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_hmsus(true, 1, 0, 0, 400_000))
        );

        let param2: f32 = 3.57;
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), DfValue::try_from(param2).unwrap()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_microseconds(
                (param2 * 1_000_000_f32) as i64
            ))
        );

        let param2: f64 = 3.57;
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), DfValue::try_from(param2).unwrap()])
                .unwrap(),
            DfValue::Time(MySqlTime::from_microseconds(
                (param2 * 1_000_000_f64) as i64
            ))
        );

        // param1 as `date` - should be promoted to `datetime`
        let param1 = NaiveDate::from_ymd_opt(2025, 9, 9).unwrap();
        let param2 = NaiveTime::from_hms_opt(4, 13, 33).unwrap();
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), param2.into()])
                .unwrap(),
            DfValue::TimestampTz(
                NaiveDateTime::new(
                    NaiveDate::from_ymd_opt(2025, 9, 9).unwrap(),
                    NaiveTime::from_hms_opt(4, 13, 33).unwrap(),
                )
                .into()
            )
        );

        // NULL checks
        assert_eq!(
            expr.eval::<DfValue>(&[DfValue::None, DfValue::from(param2)])
                .unwrap(),
            DfValue::None
        );
        assert_eq!(
            expr.eval::<DfValue>(&[param1.into(), DfValue::None])
                .unwrap(),
            DfValue::None
        );
        assert_eq!(
            expr.eval::<DfValue>(&[DfValue::None, DfValue::None])
                .unwrap(),
            DfValue::None
        );
    }

    #[test]
    fn eval_call_round() {
        let expr = parse_and_lower("round(c0, c1)", MySQL);
        let number: f64 = 4.12345;
        let precision = 3;
        let param1 = DfValue::try_from(number).unwrap();
        let param2 = DfValue::Int(precision);
        let want = DfValue::Double(4.123);
        assert_eq!(
            expr.eval::<DfValue>(&[param1, param2.clone()]).unwrap(),
            want
        );

        // MySQL rounds a FLOAT as a DOUBLE.
        let number: f32 = 4.12345;
        let param1 = DfValue::try_from(number).unwrap();
        assert_eq!(expr.eval::<DfValue>(&[param1, param2]).unwrap(), want);
    }

    // The expected values come from MySQL 8.0.46 and PostgreSQL 15.
    #[test]
    fn eval_call_round_float_half_to_even() {
        let round = parse_and_lower("round(c0)", PostgreSQL);
        for (val, want) in [(0.5, 0.0), (2.5, 2.0), (3.5, 4.0), (-2.5, -2.0)] {
            assert_eq!(
                round.eval(&[DfValue::Double(val)]).unwrap(),
                DfValue::Double(want),
                "round({val})"
            );
        }
        let round = parse_and_lower("round(c0, c1)", MySQL);
        for (val, precision, want) in [(0.125, 2.0, 0.12), (25.0, -1.0, 20.0), (1.23456, 2.5, 1.23)]
        {
            assert_eq!(
                round
                    .eval(&[DfValue::Double(val), DfValue::Double(precision)])
                    .unwrap(),
                DfValue::Double(want),
                "round({val}, {precision})"
            );
        }
    }

    #[test]
    fn eval_call_round_with_negative_precision() {
        let expr = parse_and_lower("round(c0, c1)", MySQL);
        let number: f64 = 52.12345;
        let precision = -1;
        let param1 = DfValue::try_from(number).unwrap();
        let param2 = DfValue::Int(precision);
        let want = DfValue::try_from(50.0).unwrap();
        assert_eq!(
            expr.eval::<DfValue>(&[param1, param2.clone()]).unwrap(),
            want
        );

        let number: f32 = 52.12345;
        let param1 = DfValue::try_from(number).unwrap();
        assert_eq!(expr.eval::<DfValue>(&[param1, param2]).unwrap(), want);
    }

    #[test]
    fn eval_call_round_with_float_precision() {
        let expr = parse_and_lower("round(c0, c1)", MySQL);
        let number: f32 = 52.12345;
        let precision = -1.0_f64;
        let param1 = DfValue::try_from(number).unwrap();
        let param2 = DfValue::try_from(precision).unwrap();
        let want = DfValue::try_from(50.0).unwrap();
        assert_eq!(
            expr.eval::<DfValue>(&[param1, param2.clone()]).unwrap(),
            want,
        );

        let number: f64 = 52.12345;
        let param1 = DfValue::try_from(number).unwrap();
        assert_eq!(expr.eval::<DfValue>(&[param1, param2]).unwrap(), want);
    }

    // This is actually straight from MySQL:
    // mysql> SELECT ROUND(123.3, "banana");
    // +------------------------+
    // | ROUND(123.3, "banana") |
    // +------------------------+
    // |                    123 |
    // +------------------------+
    // 1 row in set, 2 warnings (0.00 sec)
    #[test]
    fn eval_call_round_with_banana() {
        let expr = parse_and_lower("round(c0, c1)", MySQL);
        let number: f32 = 52.12345;
        let precision = "banana";
        let param1 = DfValue::try_from(number).unwrap();
        let param2: DfValue = From::from(precision);
        let want = DfValue::try_from(52.).unwrap();
        assert_eq!(
            expr.eval::<DfValue>(&[param1, param2.clone()]).unwrap(),
            want,
        );

        let number: f64 = 52.12345;
        let param1 = DfValue::try_from(number).unwrap();
        assert_eq!(expr.eval::<DfValue>(&[param1, param2]).unwrap(), want,);
    }

    #[test]
    fn eval_call_round_with_decimal() {
        let expr = parse_and_lower("round(c0, c1)", MySQL);
        assert_eq!(
            expr.eval::<DfValue>(&[
                DfValue::from(Decimal::try_from(52.123).unwrap()),
                DfValue::from(1)
            ])
            .unwrap(),
            DfValue::from(Decimal::from_str("52.1").unwrap()),
        );

        assert_eq!(
            expr.eval::<DfValue>(&[
                DfValue::from(Decimal::try_from(-52.666).unwrap()),
                DfValue::from(2)
            ])
            .unwrap(),
            DfValue::from(Decimal::from_str("-52.67").unwrap()),
        );

        assert_eq!(
            expr.eval::<DfValue>(&[
                DfValue::from(Decimal::try_from(-52.666).unwrap()),
                DfValue::from(-1)
            ])
            .unwrap(),
            DfValue::from(Decimal::try_from(-50.).unwrap()),
        );
        assert_eq!(
            expr.eval::<DfValue>(&[
                DfValue::from(Decimal::try_from(-5266.666).unwrap()),
                DfValue::from(-2)
            ])
            .unwrap(),
            DfValue::from(Decimal::try_from(-5300.).unwrap()),
        );
    }

    #[test]
    fn eval_call_round_with_strings() {
        let expr = parse_and_lower("round(c0, c1)", MySQL);
        assert_eq!(
            expr.eval::<DfValue>(&[DfValue::from("52.123"), DfValue::from(1)])
                .unwrap(),
            DfValue::try_from(52.1).unwrap(),
        );

        assert_eq!(
            expr.eval::<DfValue>(&[DfValue::from("-52.666banana"), DfValue::from(2)])
                .unwrap(),
            DfValue::try_from(-52.67).unwrap(),
        );

        assert_eq!(
            expr.eval::<DfValue>(&[DfValue::from("-52.666banana"), DfValue::from(-1)])
                .unwrap(),
            DfValue::try_from(-50.).unwrap(),
        );
    }

    #[test]
    fn eval_call_json_typeof() {
        let examples = [
            ("null", "null"),
            ("true", "boolean"),
            ("false", "boolean"),
            ("123", "number"),
            (r#""hello""#, "string"),
            (r#"["hello", 123]"#, "array"),
            (r#"{ "hello": "world", "abc": 123 }"#, "object"),
        ];

        let expr = parse_and_lower("json_typeof(c0)", PostgreSQL);

        for (json, expected_type) in examples {
            let json_type = expr.eval::<DfValue>(&[json.into()]).unwrap();
            assert_eq!(json_type, DfValue::from(expected_type));
        }

        assert_eq!(expr.eval(&[DfValue::None]), Ok(DfValue::None));
    }

    #[test]
    fn month_null() {
        let expr = parse_and_lower("month(c0)", MySQL);
        assert_eq!(
            expr.eval::<DfValue>(&[DfValue::None]).unwrap(),
            DfValue::None
        );
    }

    #[test]
    /// Tests that if the given [`NaiveDateTime`] does not represent a valid time in the src
    /// timezone, [`super::convert_tz`] fails with an error.
    fn convert_tz_invalid_datetime_for_timezone() {
        let datetime = NaiveDate::from_ymd_opt(1975, 11, 25)
            .unwrap()
            .and_hms_opt(2, 0, 0)
            .unwrap();

        super::convert_tz(
            &datetime,
            &Atlantic::Cape_Verde.to_string(),
            &Asia::Kathmandu.to_string(),
            true,
            true,
        )
        .unwrap_err();
    }

    // NOTE(Fran): We have to be careful when testing timezones, as the time difference
    //   between two timezones might differ depending on the date (due to daylight savings
    //   or by historical changes).
    #[tags(no_retry)]
    #[proptest]
    fn convert_tz(
        #[strategy(arbitrary_timestamp_naive_date_time_for_timezone(Atlantic::Cape_Verde))]
        datetime: NaiveDateTime,
    ) {
        let src_tz = Atlantic::Cape_Verde;
        let target_tz = Asia::Kathmandu;
        let expected = src_tz
            .from_local_datetime(&datetime)
            .unwrap()
            .with_timezone(&target_tz)
            .naive_local();
        let convert_tz =
            |src: &str, target: &str| super::convert_tz(&datetime, src, target, true, true);
        assert_eq!(
            convert_tz(&src_tz.to_string(), &target_tz.to_string()).unwrap(),
            expected
        );
        convert_tz("invalid timezone", &target_tz.to_string()).unwrap_err();
        convert_tz(&src_tz.to_string(), "invalid timezone").unwrap_err();
    }

    #[tags(no_retry)]
    #[proptest]
    fn day_of_week(#[strategy(arbitrary_timestamp_naive_date_time())] datetime: NaiveDateTime) {
        let expected = datetime.weekday().number_from_sunday() as u8;
        assert_eq!(super::day_of_week(&datetime.date()), expected);
    }

    #[tags(no_retry)]
    #[proptest]
    fn month(#[strategy(arbitrary_timestamp_naive_date_time())] datetime: NaiveDateTime) {
        let expected = datetime.month() as u8;
        assert_eq!(super::month(&datetime.date()), expected);
    }

    #[test]
    fn coalesce() {
        let expr = parse_and_lower("coalesce(c0, 1)", PostgreSQL);
        let call_with = |val: DfValue| expr.eval(&[val]);

        assert_eq!(call_with(DfValue::None).unwrap(), 1.into());
        assert_eq!(call_with(123.into()).unwrap(), 123.into());
    }

    #[test]
    fn coalesce_more_args() {
        let expr = parse_and_lower("coalesce(c0, c1, 1)", PostgreSQL);
        let call_with = |val1: DfValue, val2: DfValue| expr.eval(&[val1, val2]);

        assert_eq!(call_with(DfValue::None, DfValue::None).unwrap(), 1.into());
        assert_eq!(
            call_with(DfValue::None, "abc".into()).unwrap(),
            "abc".into()
        );
        assert_eq!(call_with(123.into(), DfValue::None).unwrap(), 123.into());
        assert_eq!(call_with(123.into(), 456.into()).unwrap(), 123.into());
    }

    #[test]
    fn concat() {
        let expr = parse_and_lower("concat('My', 'S', 'QL')", MySQL);

        let res = expr.eval::<DfValue>(&[]).unwrap();
        assert_eq!(res, "MySQL".into());
    }

    #[test]
    fn concat_with_nulls() {
        let expr = parse_and_lower("concat('My', null, 'QL')", MySQL);

        let res = expr.eval::<DfValue>(&[]).unwrap();
        assert_eq!(res, DfValue::None);
    }

    #[test]
    fn concat_ws() {
        let expr = parse_and_lower(
            "concat_ws(',', 'First name', 'Second name', 'Last Name')",
            MySQL,
        );
        let res = expr.eval::<DfValue>(&[]).unwrap();
        assert_eq!(
            res,
            DfValue::from_str_and_collation(
                "First name,Second name,Last Name",
                Collation::Utf8AiCi,
            ),
        );

        let expr = parse_and_lower("concat_ws(',', '', 'b', 'c')", MySQL);
        let res = expr.eval::<DfValue>(&[]).unwrap();
        assert_eq!(res, ",b,c".into());
    }

    #[test]
    fn concat_ws_with_nulls() {
        let expected = DfValue::from_str_and_collation("First name,Last Name", Collation::Utf8AiCi);

        let expr = parse_and_lower("concat_ws(',', 'First name', null, 'Last Name')", MySQL);
        let res = expr.eval::<DfValue>(&[]).unwrap();
        assert_eq!(res, expected);

        let expr = parse_and_lower("concat_ws(',', null, 'First name', 'Last Name')", MySQL);
        let res = expr.eval::<DfValue>(&[]).unwrap();
        assert_eq!(res, expected);
    }

    #[test]
    fn substring_with_from_and_for() {
        let expr = parse_and_lower("substring('abcdef', c0, c1)", MySQL);
        let call_with =
            |from: i64, len: i64| expr.eval::<DfValue>(&[from.into(), len.into()]).unwrap();

        assert_eq!(call_with(2, 3), "bcd".into());
        assert_eq!(call_with(3, 3), "cde".into());
        assert_eq!(call_with(6, 3), "f".into());
        assert_eq!(call_with(7, 12), "".into());
        assert_eq!(call_with(-3, 3), "def".into());
        assert_eq!(call_with(-3, -3), "".into());
        assert_eq!(call_with(0, 3), "".into());
        assert_eq!(call_with(0, 0), "".into());
        assert_eq!(call_with(-7, 2), "".into());
    }

    #[test]
    fn substring_multibyte() {
        let expr = parse_and_lower("substring('é' from 1 for 1)", PostgreSQL);
        let res = expr.eval::<DfValue>(&[]).unwrap();
        assert_eq!(res, "é".into());
    }

    #[test]
    fn substring_with_from() {
        let expr = parse_and_lower("substring('abcdef' from c0)", PostgreSQL);
        let res = expr.eval::<DfValue>(&[2.into()]).unwrap();
        assert_eq!(res, "bcdef".into());
    }

    #[test]
    fn substring_with_for() {
        let expr = parse_and_lower("substring('abcdef' for c0)", PostgreSQL);
        let res = expr.eval::<DfValue>(&[3.into()]).unwrap();
        assert_eq!(res, "abc".into());
    }

    #[test]
    fn greatest_mysql() {
        assert_eq!(eval_expr("greatest(1, 2, 3)", MySQL), 3.into());
        assert_eq!(
            eval_expr("greatest(123, '23')", MySQL),
            23.into() // TODO(ENG-1911) this should be a string!
        );
        assert_eq!(
            eval_expr("greatest(1.23, '23')", MySQL),
            (23.0).try_into().unwrap()
        );
    }

    #[test]
    fn least_mysql() {
        assert_eq!(eval_expr("least(1, 2, 3)", MySQL), 1u64.into());
        assert_eq!(
            eval_expr("least(123, '23')", MySQL),
            123.into() // TODO(ENG-1911) this should be a string!
        );
        assert_eq!(
            eval_expr("least(1.23, '23')", MySQL),
            (1.23_f64).try_into().unwrap() // TODO(ENG-1911) this should be a string!
        );
    }

    #[test]
    #[ignore = "ENG-1909"]
    fn greatest_mysql_ints_and_floats() {
        assert_eq!(
            eval_expr("greatest(1, 2.5, 3)", MySQL),
            (3.0f64).try_into().unwrap()
        );
    }

    #[test]
    fn greatest_postgresql() {
        assert_eq!(eval_expr("greatest(1,2,3)", PostgreSQL), 3.into());
        assert_eq!(eval_expr("greatest(123, '23')", PostgreSQL), 123.into());
        assert_eq!(eval_expr("greatest(23, '123')", PostgreSQL), 123.into());
    }

    #[test]
    fn least_postgresql() {
        assert_eq!(eval_expr("least(1,2,3)", PostgreSQL), 1.into());
        assert_eq!(eval_expr("least(123, '23')", PostgreSQL), 23.into());
    }

    #[test]
    fn split_part() {
        assert_eq!(
            eval_expr("split_part('abc~@~def~@~ghi', '~@~', 2)", PostgreSQL),
            "def".into()
        );
        assert_eq!(
            eval_expr("split_part('a.b.c', '.', 4)", PostgreSQL),
            "".into()
        );
        assert_eq!(
            eval_expr("split_part('a.b.c', '.', -1)", PostgreSQL),
            "c".into()
        );
        assert_eq!(
            eval_expr("split_part('a.b.c', '.', -4)", PostgreSQL),
            "".into()
        );
    }

    #[test]
    fn split_part_first_field_from_the_end_and_empty_delimiter() {
        // -n with n fields is the first field, as in Postgres
        assert_eq!(
            eval_expr("split_part('a.b.c', '.', -3)", PostgreSQL),
            "a".into()
        );
        assert_eq!(
            eval_expr("split_part('README', '.', -1)", PostgreSQL),
            "README".into()
        );
        // an empty delimiter never matches: the whole string is the one field
        assert_eq!(
            eval_expr("split_part('abc', '', 1)", PostgreSQL),
            "abc".into()
        );
        assert_eq!(
            eval_expr("split_part('abc', '', -1)", PostgreSQL),
            "abc".into()
        );
        assert_eq!(eval_expr("split_part('abc', '', 2)", PostgreSQL), "".into());
    }

    #[track_caller]
    fn date_format(time: &str, fmt: &str) -> DfValue {
        lazy_static! {
            static ref EXPR: Expr = {
                let ast = parse_expr(MySQL, "date_format(t, f)").unwrap();
                Expr::lower(
                    ast,
                    Dialect::DEFAULT_MYSQL,
                    &resolve_columns(|c| match c.name.as_str() {
                        "t" => Ok((0, DfType::DEFAULT_TEXT)),
                        "f" => Ok((1, DfType::DEFAULT_TEXT)),
                        _ => internal!(),
                    }),
                )
                .unwrap()
            };
        }
        EXPR.eval(&[DfValue::from(time), DfValue::from(fmt)])
            .unwrap()
    }

    #[test]
    fn date_format_with_datetimes() {
        assert_eq!(
            date_format("2003-01-02 10:11:12.000000", "%y-%m-%d %h:%i:%s"),
            "03-01-02 10:11:12".into()
        );
        assert_eq!(
            date_format("2003-01-02 08:11:02.123456", "%y-%m-%d %h:%i:%s.%f"),
            "03-01-02 08:11:02.123456".into()
        );
        assert_eq!(
            date_format("2003-01-02 08:11:02.000006", "%y-%m-%d %h:%i:%s.%f"),
            "03-01-02 08:11:02.000006".into()
        );
        assert_eq!(
            date_format("0003-01-02 08:11:02.000000", "%Y-%m-%d %h:%i:%s.%f"),
            "0003-01-02 08:11:02.000000".into()
        );
        assert_eq!(
            date_format("2003-01-02 08:11:02.000000", "%y-%m-%d %h:%i:%s.%f"),
            "03-01-02 08:11:02.000000".into()
        );
        assert_eq!(
            date_format("2003-01-02 01:11:12.123450", "%Y-%m-%d %h:%i:%s.%f%p"),
            "2003-01-02 01:11:12.123450AM".into()
        );
        assert_eq!(
            date_format("2003-01-02 00:11:12.123450", "%Y-%m-%d %h:%i:%s.%f%p"),
            "2003-01-02 12:11:12.123450AM".into()
        );
        assert_eq!(
            date_format("2003-01-02 10:11:12.000000", "%f"),
            "000000".into()
        );
        assert_eq!(
            date_format("2003-01-02 23:11:12.000000", "%Y-%m-%d %h:%i:%s%p"),
            "2003-01-02 11:11:12PM".into()
        );
        assert_eq!(
            date_format("2001-01-15 12:59:58.000000", "%d-%m-%Y %h:%i:%s"),
            "15-01-2001 12:59:58".into()
        );
        assert_eq!(
            date_format("2001-09-15 00:00:00.000000", "%d %M %Y"),
            "15 September 2001".into()
        );
        assert_eq!(
            date_format("2001-09-15 00:00:00.000000", "%d %b %Y"),
            "15 Sep 2001".into()
        );
        assert_eq!(
            date_format("2001-05-15 00:00:00.000000", "%d %b %Y"),
            "15 May 2001".into()
        );
        assert_eq!(
            date_format("2001-05-15 00:00:00.000000", "%w %d %b %y"),
            "2 15 May 01".into()
        );
        assert_eq!(
            date_format("2002-01-01 00:00:00.000000", "%W %u %Y"),
            "Tuesday 01 2002".into()
        );
        assert_eq!(
            date_format("1998-12-31 00:00:00.000000", "%W %u %y"),
            "Thursday 53 98".into()
        );
        assert_eq!(
            date_format("2001-01-07 00:00:00.000000", "%w %v %x"),
            "0 01 2001".into()
        );
        assert_eq!(
            date_format("2002-01-01 00:00:00.000000", "%w %v %x"),
            "2 01 2002".into()
        );
        assert_eq!(
            date_format("2004-02-29 00:00:00.000000", "%j %y"),
            "060 04".into()
        );
        assert_eq!(
            date_format("1998-12-31 00:00:00.000000", "%w %u %y"),
            "4 53 98".into()
        );
        assert_eq!(
            date_format("2001-01-15 00:00:00.000000", "%d-%m-%y %h:%i:%s"),
            "15-01-01 12:00:00".into()
        );
        assert_eq!(
            date_format("2020-01-15 00:00:00.000000", "%d-%m-%y"),
            "15-01-20".into()
        );
        assert_eq!(
            date_format("2001-01-15 00:00:00.000000", "%d-%y-%c"),
            "15-01-1".into()
        );
        assert_eq!(date_format("2002-01-01", "%D"), "1st".into());
        assert_eq!(date_format("2002-01-31", "%D"), "31st".into());
        assert_eq!(date_format("2002-01-22", "%D"), "22nd".into());
        assert_eq!(date_format("2002-01-11", "%D"), "11th".into());
        assert_eq!(date_format("2002-01-12", "%D"), "12th".into());
        assert_eq!(date_format("2002-01-13", "%D"), "13th".into());
        assert_eq!(date_format("2002-01-13", "%e"), "13".into());
        assert_eq!(date_format("2002-01-01", "%e"), "1".into());
        assert_eq!(date_format("2002-01-01 01:15:45.123456", "%I"), "01".into());
        assert_eq!(
            date_format("2002-01-01 12:15:45.123456", "%D %H %I %k %l %r %S %T %X"),
            "1st 12 12 12 12 12:15:45 PM 45 12:15:45 2001".into()
        );
    }

    mod json {
        use super::*;
        use crate::utils::normalize_json;
        use pretty_assertions::assert_eq;

        #[test]
        fn json_valid() {
            #[track_caller]
            fn test(json_expr: &str, expected: Option<bool>) {
                let expr = format!("json_valid({json_expr})");

                assert_eq!(
                    eval_expr(&expr, MySQL),
                    expected.into(),
                    "incorrect result for for `{expr}`"
                );
            }

            test("null", None);

            test("'null'", Some(true));
            test("'1'", Some(true));
            test("'1.5'", Some(true));
            test(r#"'"hi"'"#, Some(true));
            test("'[]'", Some(true));
            test("'[42]'", Some(true));
            test("'{}'", Some(true));
            test(r#"'{ "a": 42 }'"#, Some(true));

            test("''", Some(false));
            test("'hello'", Some(false));
            test("'['", Some(false));
            test("'{'", Some(false));
            test("'+'", Some(false));
            test("'-'", Some(false));

            // Non-text types are allowed and return false.
            test("1", Some(false));
            test("1.5", Some(false));
            test("dayofweek(null)", Some(false));
        }

        // This is more thoroughly tested in `eval::json::tests::json_quote`.
        #[test]
        fn json_quote() {
            #[track_caller]
            fn test(json: &str, expected: &str) {
                let expr = format!("json_quote('{json}')");

                assert_eq!(
                    eval_expr(&expr, MySQL),
                    expected.into(),
                    "incorrect result for `{expr}`"
                );
            }

            test("hello", "\"hello\"");
            test("straße", "\"straße\"");
            test("\0\u{1f}", r#""\u0000\u001f""#);

            // Parsed expr backslash must be escaped.
            test(r#"wo"r\\ld"#, r#""wo\"r\\ld""#);
        }

        #[test]
        fn json_array_length() {
            #[track_caller]
            fn test(json_expr: &str, expected: Option<usize>) {
                for expr in [
                    format!("json_array_length({json_expr})"),
                    format!("jsonb_array_length({json_expr})"),
                ] {
                    assert_eq!(
                        eval_expr(&expr, PostgreSQL),
                        expected.into(),
                        "incorrect result for for `{expr}`"
                    );
                }
            }

            test("null", None);
            test("'[]'", Some(0));
            test("'[1]'", Some(1));
            test("'[1, 2, 3]'", Some(3));
        }

        #[test]
        fn json_build_array() {
            #[track_caller]
            fn test(args: &str, expected: &str) {
                for f in ["json_build_array", "jsonb_build_array"] {
                    let expr = format!("{f}({args})");
                    assert_eq!(
                        eval_expr(&expr, PostgreSQL),
                        expected.into(),
                        "incorrect result for `{expr}`"
                    );
                }
            }

            test("", "[]");
            test("1, 2, 3", "[1,2,3]");
            // Mixed argument types are each rendered to their JSON form, and NULL
            // arguments become JSON nulls rather than propagating the NULL.
            test("'a', 2, null", r#"["a",2,null]"#);
            test("null", "[null]");
        }

        mod json_depth {
            use super::*;
            use pretty_assertions::assert_eq;

            #[track_caller]
            fn test(json: &str, expected: usize) {
                let expr = format!("json_depth('{json}')");

                assert_eq!(
                    eval_expr(&expr, MySQL),
                    expected.into(),
                    "incorrect result for `{expr}`"
                )
            }

            #[test]
            fn scalar() {
                test("1", 1);
                test("1.5", 1);
                test("true", 1);
                test("\"hi\"", 1);
                test("null", 1);
            }

            #[test]
            fn empty_array() {
                test("[]", 1);
            }

            #[test]
            fn empty_object() {
                test("{}", 1);
            }

            #[test]
            fn simple_array() {
                test("[42]", 2);
            }

            #[test]
            fn simple_object() {
                test("{ \"a\": 42 }", 2);
            }

            #[test]
            fn nested_array() {
                test("[[42]]", 3);
                test("[1, [42]]", 3);
                test("[[42], 1]", 3);

                test(r#"{ "a": [42] }"#, 3);
            }

            #[test]
            fn nested_object() {
                test(r#"{ "a": { "b": 42 } }"#, 3);
                test(r#"{ "a": { "b": 42 }, "z": 42 }"#, 3);
                test(r#"{ "z": 42, "a": { "b": 42 } }"#, 3);

                test(r#"[{ "a": 42 }]"#, 3);
                test(r#"[{ "a": 42 }, 42]"#, 3);
                test(r#"[42, { "a": 42 }]"#, 3);
            }

            #[test]
            fn deeply_nested_array() {
                // Recursion limit for parsing.
                let depth = 127;

                let json: String = std::iter::repeat_n('[', depth)
                    .chain(std::iter::repeat_n(']', depth))
                    .collect();

                test(&json, depth);
            }

            #[test]
            fn deeply_nested_object() {
                // Recursion limit for parsing.
                let depth = 127;

                let json: String = std::iter::repeat_n("{\"a\": ", depth - 1)
                    .chain(Some("{")) // innermost
                    .chain(std::iter::repeat_n("}", depth))
                    .collect();

                test(&json, depth);
            }
        }

        #[test]
        fn json_strip_nulls() {
            #[track_caller]
            fn test(json_expr: &str, expected: Option<&str>) {
                // Normalize formatting and convert.
                let expected = expected
                    .map(normalize_json)
                    .map(DfValue::from)
                    .unwrap_or_default();

                for expr in [
                    format!("json_strip_nulls({json_expr})"),
                    format!("jsonb_strip_nulls({json_expr})"),
                ] {
                    assert_eq!(
                        eval_expr(&expr, PostgreSQL),
                        expected,
                        "incorrect result for `{expr}`"
                    );
                }
            }

            test(r#"'{ "abc" : 1, "xyz": null }'"#, Some(r#"{ "abc": 1 }"#));
            test(
                r#"'[{ "abc" : 1, "xyz": null }]'"#,
                Some(r#"[{ "abc": 1 }]"#),
            );
            test(
                r#"'[{ "abc" : 1, "xyz": [{ "123": null }] }]'"#,
                Some(r#"[{ "abc" : 1, "xyz": [{}] }]"#),
            );
            test("null", None);

            #[track_caller]
            fn test_identity(json: &str) {
                test(&format!("'{json}'"), Some(json));
            }

            test_identity("{}");
            test_identity("[]");
            test_identity("[null]");
        }

        #[test]
        fn json_extract_path() {
            #[track_caller]
            fn test(
                object: &str,
                keys: &str,
                expected_json: Option<&str>,
                expected_text: Option<&str>,
            ) {
                // The `_text` forms locate the same value but render strings unquoted.
                for (f, expected) in [
                    ("json_extract_path", expected_json),
                    ("jsonb_extract_path", expected_json),
                    ("json_extract_path_text", expected_text),
                    ("jsonb_extract_path_text", expected_text),
                ] {
                    let expr = format!("{f}('{object}', {keys})");
                    assert_eq!(
                        eval_expr(&expr, PostgreSQL),
                        expected.into(),
                        "incorrect result for for `{expr}`"
                    );
                }
            }

            let array = "[[\"world\", 123]]";

            test(array, "'1'", None, None);
            test(array, "null::text", None, None);

            test(array, "'0', '0'", Some("\"world\""), Some("world"));
            test(array, "'0', '1'", Some("123"), Some("123"));
            test(array, "'0', '2'", None, None);
            test(array, "'0', null::text", None, None);

            let object = r#"{ "hello": ["world"], "abc": [123] }"#;

            test(object, "null::text", None, None);
            test(object, "'world'", None, None);

            test(object, "'hello', '0'", Some("\"world\""), Some("world"));
            test(object, "'hello', '1'", None, None);
            test(object, "'hello', null::text", None, None);

            test(object, "'abc'::char(3), '0'", Some("123"), Some("123"));
            test(object, "'abc'::char(3), null::text", None, None);
        }

        mod json_overlaps {
            use super::*;
            use pretty_assertions::assert_eq;

            #[track_caller]
            fn test_nullable(json1_expr: &str, json2_expr: &str, expected: Option<bool>) {
                let expr = format!("json_overlaps({json1_expr}, {json2_expr})");
                assert_eq!(
                    eval_expr(&expr, PostgreSQL),
                    expected.into(),
                    "incorrect result for `{expr}`"
                );
            }

            #[track_caller]
            fn test_non_null(json1: &str, json2: &str, expected: bool) {
                test_nullable(&format!("'{json1}'"), &format!("'{json2}'"), Some(expected));
            }

            #[test]
            fn null_propagation() {
                test_nullable("null", "null", None);
                test_nullable("null", "'[]'", None);
                test_nullable("'[]'", "null", None);
            }

            #[test]
            fn scalar() {
                test_non_null("true", "true", true);
                test_non_null("true", "false", false);

                test_non_null("1", "1", true);
                test_non_null("1", "0", false);

                test_non_null("1.5", "1.5", true);
                test_non_null("1.5", "0.5", false);

                test_non_null("\"hello\"", "\"hello\"", true);
                test_non_null("\"hello\"", "\"world\"", false);
            }

            #[test]
            fn array() {
                test_non_null("[]", "[]", false);
                test_non_null("[42]", "[]", false);
                test_non_null("[]", "[42]", false);

                test_non_null("[42]", "[42]", true);
                test_non_null("[42]", "[0, 42]", true);
                test_non_null("[42]", "[0, 0, 42]", true);
                test_non_null("[42]", "[0, 42, 0]", true);
                test_non_null("[0]", "[0, 42, 0]", true);

                test_non_null("[[]]", "[[]]", true);
                test_non_null("[[1]]", "[[1]]", true);
                test_non_null("[[1]]", "[[1, 2]]", false);

                test_non_null("[{}]", "[{}]", true);
                test_non_null("[{ \"hello\": 42 }]", "[{ \"hello\": 42 }]", true);
                test_non_null(
                    "[{ \"hello\": 42 }]",
                    "[{ \"hello\": 42, \"world\": 123 }]",
                    false,
                );
            }

            #[test]
            fn object() {
                let obj1 = r#"{ "hello": 42 }"#;
                let obj2 = r#"{ "hello": 42, "world": 123 }"#;
                let obj3 = r#"{ "abc": { "hello": 42 } }"#;
                let obj4 = r#"{ "abc": { "hello": 42, "world": 123 } }"#;

                test_non_null("{}", "{}", false);
                test_non_null(obj1, "{}", false);
                test_non_null("{}", obj1, false);

                test_non_null(obj1, obj1, true);
                test_non_null(obj1, obj2, true);
                test_non_null(obj2, obj1, true);
                test_non_null(obj2, obj2, true);

                test_non_null(obj3, obj3, true);
                test_non_null(obj4, obj4, true);
                test_non_null(obj3, obj4, false);
                test_non_null(obj4, obj3, false);
            }
        }

        mod json_object {
            use super::*;
            use crate::utils::{empty_array_expr_with_cast, iter_to_array_expr};
            use pretty_assertions::assert_eq;

            #[track_caller]
            fn test_nullable(
                arg1_expr: &str,
                arg2_expr: Option<&str>,
                expected_json: Option<&str>,
            ) {
                // Normalize formatting and convert.
                let expected_json = expected_json
                    .map(normalize_json)
                    .map(DfValue::from)
                    .unwrap_or_default();

                for f in ["json_object", "jsonb_object"] {
                    let expr = match arg2_expr {
                        None => format!("{f}({arg1_expr})"),
                        Some(arg2_expr) => format!("{f}({arg1_expr}, {arg2_expr})"),
                    };

                    assert_eq!(
                        eval_expr(&expr, PostgreSQL),
                        expected_json,
                        "incorrect result for `{expr}`"
                    );
                }
            }

            #[track_caller]
            fn test_non_null(arg1_expr: &str, arg2_expr: Option<&str>, expected_json: &str) {
                test_nullable(arg1_expr, arg2_expr, Some(expected_json))
            }

            #[track_caller]
            fn test_error(arg1_expr: &str, arg2_expr: Option<&str>) {
                for f in ["json_object", "jsonb_object"] {
                    let expr = match arg2_expr {
                        None => format!("{f}({arg1_expr})"),
                        Some(arg2_expr) => format!("{f}({arg1_expr}, {arg2_expr})"),
                    };

                    if let Ok(value) = try_eval_expr(&expr, PostgreSQL) {
                        panic!("Expected error for `{expr}`, got {value:?}");
                    };
                }
            }

            #[test]
            fn null_propagation() {
                test_nullable("null", None, None);
                test_nullable("null", Some("array[]::text[]"), None);
                test_nullable("array[]::text[]", Some("null"), None);
            }

            #[test]
            fn pairs_1d() {
                #[track_caller]
                fn test(pairs: &[&str], expected_json: &str) {
                    let pairs = strings_to_array_expr(pairs);
                    test_non_null(&pairs, None, expected_json);
                }

                test(&[], "{}");
                test(&["abc", "123"], r#"{ "abc": "123" }"#);
                test(
                    &["abc", "123", "hello", "world"],
                    r#"{ "abc": "123", "hello": "world" }"#,
                );
            }

            #[test]
            fn pairs_1d_error() {
                #[track_caller]
                fn test(pairs: &[&str]) {
                    let pairs = strings_to_array_expr(pairs);
                    test_error(&pairs, None);
                }

                // Missing pair value:
                test(&["abc"]);

                // Missing value in second pair:
                test(&["abc", "123", "hello"]);
            }

            #[test]
            fn pairs_2d() {
                #[track_caller]
                fn test(pairs: &[[&str; 2]], expected_json: &str) {
                    // Empty arrays collapse to 1-D under PG's dimensionless
                    // empty-array semantics, so the cast's bracket count is
                    // immaterial for the empty branch -- a 2-D cast is used
                    // here only for syntactic parity with the non-empty
                    // branch.  The non-empty branch is the actual 2-D test.
                    let pairs = if pairs.is_empty() {
                        empty_array_expr_with_cast(2, "text")
                    } else {
                        iter_to_array_expr(pairs.iter().map(strings_to_array_expr))
                    };
                    test_non_null(&pairs, None, expected_json);
                }

                test(&[], "{}");
                test(&[["abc", "123"]], r#"{ "abc": "123" }"#);
                test(
                    &[["abc", "123"], ["hello", "world"]],
                    r#"{ "abc": "123", "hello": "world" }"#,
                );
            }

            #[test]
            fn pairs_2d_error() {
                #[track_caller]
                fn test(pairs: &[&[&str]]) {
                    let pairs =
                        iter_to_array_expr(pairs.iter().map(|&pair| strings_to_array_expr(pair)));

                    test_error(&pairs, None);
                }

                // Missing pair value:
                test(&[&["abc"]]);

                // Extra pair elements:
                test(&[&["abc", "123", "hello"]]);
                test(&[&["abc", "123", "hello", "world"]]);

                // Missing value in second pair:
                test(&[&["abc", "123"], &["hello"]]);
            }

            #[test]
            fn keys_and_values() {
                #[track_caller]
                fn test(keys: &[&str], values: &[&str], expected_json: &str) {
                    let keys = strings_to_array_expr(keys);
                    let values = strings_to_array_expr(values);
                    test_non_null(&keys, Some(&values), expected_json);
                }

                test(&[], &[], "{}");
                test(&["abc"], &["123"], r#"{ "abc": "123" }"#);
                test(
                    &["abc", "hello"],
                    &["123", "world"],
                    r#"{ "abc": "123", "hello": "world" }"#,
                );
            }

            #[test]
            fn keys_and_values_error() {
                #[track_caller]
                fn test(keys: &[&str], values: &[&str]) {
                    let keys = strings_to_array_expr(keys);
                    let values = strings_to_array_expr(values);
                    test_error(&keys, Some(&values));
                }

                // Missing pair key:
                test(&[], &["123"]);
                test(&["abc"], &["123", "world"]);

                // Missing pair value:
                test(&["abc"], &[]);
                test(&["abc", "hello"], &["123"]);
            }

            #[test]
            fn empty() {
                // All empty arrays collapse to 1-D regardless of cast bracket
                // count (PG's dimensionless-empty semantics, mirrored at
                // lowering), so each arg's eval result is the same 1-D empty
                // array.  The dimension loop here exercises *cast bracket
                // parsing* and *cast intercept handling* across 1-D / 2-D /
                // 3-D targets, plus the single-arg vs two-arg dispatch
                // through json_object -- not multi-D array values, since
                // those aren't reachable from empty inputs.  1..=3 is enough;
                // higher counts would only re-exercise the same cast-parse
                // path with no new behavior.
                for arg1_dimensions in 1..=3 {
                    let arg1 = empty_array_expr_with_cast(arg1_dimensions, "text");
                    test_non_null(&arg1, None, "{}");

                    for arg2_dimensions in 1..=3 {
                        let arg2 = empty_array_expr_with_cast(arg2_dimensions, "text");
                        test_non_null(&arg1, Some(&arg2), "{}");
                    }
                }
            }
        }

        mod jsonb_insert {
            use super::*;
            use pretty_assertions::assert_eq;

            #[track_caller]
            fn test_nullable(
                json: &str,
                keys: &str,
                inserted_json: &str,
                insert_after: Option<bool>,
                expected_json: Option<&str>,
            ) {
                // Normalize formatting and convert.
                let expected_json = expected_json
                    .map(normalize_json)
                    .map(DfValue::from)
                    .unwrap_or_default();

                let insert_after_args: &[&str] = match insert_after {
                    // Test calling with explicit and implicit false `insert_after` argument.
                    Some(false) => &[", false", ""],
                    Some(true) => &[", true"],

                    // Test null result.
                    None => &[", null"],
                };

                for insert_after_arg in insert_after_args {
                    let expr =
                        format!("jsonb_insert({json}, {keys}, {inserted_json}{insert_after_arg})");
                    assert_eq!(
                        eval_expr(&expr, PostgreSQL),
                        expected_json,
                        "incorrect result for `{expr}`"
                    );
                }
            }

            #[track_caller]
            fn test_non_null(
                json: &str,
                keys: &[&str],
                inserted_json: &str,
                insert_after: bool,
                expected_json: &str,
            ) {
                test_nullable(
                    &format!("'{json}'"),
                    &strings_to_array_expr(keys),
                    &format!("'{inserted_json}'"),
                    Some(insert_after),
                    Some(expected_json),
                )
            }

            #[track_caller]
            fn test_error(json: &str, keys: &[&str], inserted_json: &str, insert_after: bool) {
                let keys = strings_to_array_expr(keys);
                let expr =
                    format!("jsonb_insert('{json}', {keys}, '{inserted_json}', {insert_after})");

                if let Ok(value) = try_eval_expr(&expr, PostgreSQL) {
                    panic!("Expected error for `{expr}`, got {value:?}");
                }
            }

            #[test]
            fn null_propagation() {
                test_nullable("null", "array[]::text[]", "'42'", Some(false), None);
                test_nullable("'{}'", "null", "'42'", Some(false), None);
                test_nullable("'{}'", "array[]::text[]", "null", Some(false), None);
                test_nullable("'{}'", "array[]::text[]", "'42'", None, None);
            }

            #[test]
            fn scalar() {
                test_error("1", &["0"], "42", false);
                test_error("1", &["0"], "42", true);

                test_error("1.5", &["0"], "42", false);
                test_error("1.5", &["0"], "42", true);

                test_error("true", &["0"], "42", false);
                test_error("true", &["0"], "42", true);

                test_error("\"hi\"", &["0"], "42", false);
                test_error("\"hi\"", &["0"], "42", true);

                test_error("null", &["0"], "42", false);
                test_error("null", &["0"], "42", true);
            }

            // NOTE: Tests for one-dimension array cases are done directly on the
            // `insert_bidirectional` utility function.

            #[test]
            fn object() {
                // Insertable:
                test_non_null("{}", &["a"], "42", false, r#"{"a": 42}"#);
                test_non_null("{}", &["a"], "42", true, r#"{"a": 42}"#);

                // Not insertable:
                test_non_null("{\"a\": 0}", &["a"], "42", false, "{\"a\": 0}");
                test_non_null("{\"a\": 0}", &["a"], "42", true, "{\"a\": 0}");

                // Not found:
                test_non_null("{}", &["a", "b"], "42", false, "{}");
                test_non_null("{}", &["a", "b"], "42", true, "{}");
            }

            #[test]
            fn array_nested() {
                let array = "[[[0, 1, 2]]]";
                let keys = ["0", "0", "0"];

                test_non_null(array, &keys, "42", false, "[[[42, 0, 1, 2]]]");
                test_non_null(array, &keys, "42", true, "[[[0, 42, 1, 2]]]");
            }

            #[test]
            fn object_nested() {
                let object = r#"{ "a": { "b": {} } }"#;
                let expected = r#"{ "a": { "b": { "c": 42 } } }"#;
                let keys = ["a", "b", "c"];

                test_non_null(object, &keys, "42", false, expected);
                test_non_null(object, &keys, "42", true, expected);
            }

            #[test]
            fn text_literal_path() {
                test_nullable("'{}'", "'{k}'", "'42'", Some(false), Some(r#"{"k": 42}"#));
            }
        }

        mod jsonb_set {
            use super::*;
            use pretty_assertions::assert_eq;

            #[track_caller]
            fn test_nullable(
                json: &str,
                keys: &str,
                new_json: &str,
                create_if_missing: Option<bool>,
                expected_json: Option<&str>,
            ) {
                // Normalize formatting and convert.
                let expected_json = expected_json
                    .map(normalize_json)
                    .map(DfValue::from)
                    .unwrap_or_default();

                let create_if_missing_args: &[&str] = match create_if_missing {
                    // Test calling with explicit and implicit true `create_if_missing` argument.
                    Some(true) => &[", true", ""],
                    Some(false) => &[", false"],

                    // Test null result.
                    None => &[", null"],
                };

                for create_if_missing_arg in create_if_missing_args {
                    let expr =
                        format!("jsonb_set({json}, {keys}, {new_json}{create_if_missing_arg})");
                    assert_eq!(
                        eval_expr(&expr, PostgreSQL),
                        expected_json,
                        "incorrect result for for `{expr}`"
                    );
                }
            }

            #[track_caller]
            fn test_non_null(
                json: &str,
                keys: &[&str],
                new_json: &str,
                create_if_missing: bool,
                expected_json: &str,
            ) {
                test_nullable(
                    &format!("'{json}'"),
                    &strings_to_array_expr(keys),
                    &format!("'{new_json}'"),
                    Some(create_if_missing),
                    Some(expected_json),
                )
            }

            #[track_caller]
            fn test_error(json: &str, keys: &[&str], new_json: &str, create_if_missing: bool) {
                let keys = strings_to_array_expr(keys);
                let expr =
                    format!("jsonb_set('{json}', {keys}, '{new_json}', {create_if_missing})");

                if let Ok(value) = try_eval_expr(&expr, PostgreSQL) {
                    panic!("Expected error for `{expr}`, got {value:?}");
                }
            }

            #[test]
            fn null_propagation() {
                test_nullable("null", "array[]::text[]", "'42'", Some(false), None);
                test_nullable("'{}'", "null", "'42'", Some(false), None);
                test_nullable("'{}'", "array[]::text[]", "null", Some(false), None);
                test_nullable("'{}'", "array[]::text[]", "'42'", None, None);
            }

            #[test]
            fn scalar() {
                test_error("1", &["0"], "42", false);
                test_error("1", &["0"], "42", true);

                test_error("1.5", &["0"], "42", false);
                test_error("1.5", &["0"], "42", true);

                test_error("true", &["0"], "42", false);
                test_error("true", &["0"], "42", true);

                test_error("\"hi\"", &["0"], "42", false);
                test_error("\"hi\"", &["0"], "42", true);

                test_error("null", &["0"], "42", false);
                test_error("null", &["0"], "42", true);
            }

            #[test]
            fn array_empty() {
                test_non_null("[]", &["0"], "42", false, "[]");
                test_non_null("[]", &["0"], "42", true, "[42]");

                test_non_null("[]", &["1"], "42", false, "[]");
                test_non_null("[]", &["1"], "42", true, "[42]");

                test_non_null("[]", &["-1"], "42", false, "[]");
                test_non_null("[]", &["-1"], "42", true, "[42]");
            }

            #[test]
            fn array_positive() {
                let array = "[0, 1, 2]";

                // Positive start:
                test_non_null(array, &["0"], "42", false, "[42, 1, 2]");
                test_non_null(array, &["0"], "42", true, "[42, 1, 2]");

                // Positive middle:
                test_non_null(array, &["1"], "42", false, "[0, 42, 2]");
                test_non_null(array, &["1"], "42", true, "[0, 42, 2]");

                // Positive end:
                test_non_null(array, &["2"], "42", false, "[0, 1, 42]");
                test_non_null(array, &["2"], "42", true, "[0, 1, 42]");

                // Positive end, out-of-bounds:
                test_non_null(array, &["3"], "42", false, "[0, 1, 2]");
                test_non_null(array, &["3"], "42", true, "[0, 1, 2, 42]");
                test_non_null(array, &["4"], "42", false, "[0, 1, 2]");
                test_non_null(array, &["4"], "42", true, "[0, 1, 2, 42]");
            }

            #[test]
            fn array_negative() {
                let array = "[0, 1, 2]";

                // Negative start, out-of-bounds:
                test_non_null(array, &["-4"], "42", false, "[0, 1, 2]");
                test_non_null(array, &["-4"], "42", true, "[42, 0, 1, 2]");
                test_non_null(array, &["-5"], "42", false, "[0, 1, 2]");
                test_non_null(array, &["-5"], "42", true, "[42, 0, 1, 2]");

                // Negative start:
                test_non_null(array, &["-3"], "42", false, "[42, 1, 2]");
                test_non_null(array, &["-3"], "42", true, "[42, 1, 2]");

                // Negative middle:
                test_non_null(array, &["-2"], "42", false, "[0, 42, 2]");
                test_non_null(array, &["-2"], "42", true, "[0, 42, 2]");

                // Negative end:
                test_non_null(array, &["-1"], "42", false, "[0, 1, 42]");
                test_non_null(array, &["-1"], "42", true, "[0, 1, 42]");
            }

            #[test]
            fn object() {
                // Empty:
                test_non_null("{}", &["a"], "42", false, "{}");
                test_non_null("{}", &["a"], "42", true, r#"{"a": 42}"#);

                // Override:
                test_non_null("{\"a\": 0}", &["a"], "42", false, "{\"a\": 42}");
                test_non_null("{\"a\": 0}", &["a"], "42", true, "{\"a\": 42}");

                // Not found:
                test_non_null("{}", &["a", "b"], "42", false, "{}");
                test_non_null("{}", &["a", "b"], "42", true, "{}");
            }

            #[test]
            fn array_nested() {
                let array = "[[[0, 1, 2]]]";
                let keys = ["0", "0", "0"];

                test_non_null(array, &keys, "42", false, "[[[42, 1, 2]]]");
                test_non_null(array, &keys, "42", true, "[[[42, 1, 2]]]");
            }

            #[test]
            fn object_nested() {
                let object = r#"{ "a": { "b": { "c": 0 } } }"#;
                let expected = r#"{ "a": { "b": { "c": 42 } } }"#;
                let keys = ["a", "b", "c"];

                test_non_null(object, &keys, "42", false, expected);
                test_non_null(object, &keys, "42", true, expected);
            }

            #[test]
            fn text_literal_path() {
                test_nullable(
                    r#"'{"k": 0}'"#,
                    "'{k}'",
                    "'42'",
                    Some(true),
                    Some(r#"{"k": 42}"#),
                );
            }
        }

        mod jsonb_set_lax {
            use super::*;
            use crate::eval::json::NullValueTreatment;
            use pretty_assertions::assert_eq;

            #[track_caller]
            fn test_nullable(
                json: &str,
                keys: &str,
                new_json: &str,
                create_if_missing: Option<bool>,
                null_value_treatment: Option<&str>,
                expected_json: Option<&str>,
            ) {
                // Normalize formatting and convert.
                let expected_json = expected_json
                    .map(normalize_json)
                    .map(DfValue::from)
                    .unwrap_or_default();

                let create_if_missing_args: &[&str] = match create_if_missing {
                    // Test calling with explicit and implicit default argument.
                    Some(true) => &[", true", ""],
                    Some(false) => &[", false"],

                    // Test null result.
                    None => &[", null"],
                };

                for create_if_missing_arg in create_if_missing_args {
                    let null_value_treatment_args: Vec<String> = match null_value_treatment {
                        // Test calling with explicit and implicit default argument.
                        Some(arg @ "use_json_null") => {
                            vec![format!(", '{arg}'"), "".to_owned()]
                        }
                        Some(arg) => vec![format!(", '{arg}'")],

                        // Test null result.
                        None => vec![", null".to_owned()],
                    };

                    for null_value_treatment_arg in null_value_treatment_args {
                        // Skip explicit last arg if previous is implicit.
                        if create_if_missing_arg.is_empty() && !null_value_treatment_arg.is_empty()
                        {
                            continue;
                        }

                        let expr = format!("jsonb_set_lax({json}, {keys}, {new_json}{create_if_missing_arg}{null_value_treatment_arg})");
                        assert_eq!(
                            eval_expr(&expr, PostgreSQL),
                            expected_json,
                            "incorrect result for for `{expr}`"
                        );
                    }
                }
            }

            #[track_caller]
            fn test_non_null(
                json: &str,
                keys: &[&str],
                new_json: Option<&str>,
                create_if_missing: bool,
                null_value_treatment: &str,
                expected_json: &str,
            ) {
                let new_json = new_json
                    .map(|j| format!("'{j}'"))
                    .unwrap_or_else(|| "null".to_owned());

                test_nullable(
                    &format!("'{json}'"),
                    &strings_to_array_expr(keys),
                    &new_json,
                    Some(create_if_missing),
                    Some(null_value_treatment),
                    Some(expected_json),
                );
            }

            #[track_caller]
            fn test_error(
                json: &str,
                keys: &[&str],
                new_json: Option<&str>,
                create_if_missing: bool,
                null_value_treatment: &str,
            ) {
                let keys = strings_to_array_expr(keys);

                let new_json = new_json
                    .map(|j| format!("'{j}'"))
                    .unwrap_or_else(|| "null".to_owned());

                let expr =
                    format!("jsonb_set_lax('{json}', {keys}, {new_json}, {create_if_missing}, '{null_value_treatment}')");

                if let Ok(value) = try_eval_expr(&expr, PostgreSQL) {
                    panic!("Expected error for `{expr}`, got {value:?}");
                }
            }

            #[test]
            fn null_propagation() {
                for null_value_treatment in NullValueTreatment::all() {
                    let null_value_treatment = null_value_treatment.to_string();
                    test_nullable(
                        "null",
                        "array[]::text[]",
                        "'42'",
                        Some(false),
                        Some(&null_value_treatment),
                        None,
                    );
                    test_nullable(
                        "'{}'",
                        "null",
                        "'42'",
                        Some(false),
                        Some(&null_value_treatment),
                        None,
                    );
                    test_nullable(
                        "'{}'",
                        "array[]::text[]",
                        "'42'",
                        None,
                        Some(&null_value_treatment),
                        None,
                    );
                }
                test_nullable("'{}'", "null", "'42'", Some(false), None, None);
            }

            // NOTE: All subsequent tests are for behavior specific to how `jsonb_set_lax` uses
            // `null_value_treatment`. Because `jsonb_set_lax` reuses the same logic as `jsonb_set`,
            // much of the behavior is already covered by `jsonb_set` tests.

            #[test]
            fn unknown_null_value_treatment() {
                test_error("[42]", &["0"], None, false, "unknown");
                test_error("[42]", &["0"], None, true, "unknown");
            }

            #[test]
            fn array_delete_key() {
                let array = "[[42]]";

                // Empty:
                test_non_null("[]", &["0"], None, false, "delete_key", "[]");
                test_non_null("[]", &["0"], None, true, "delete_key", "[]");

                // Positive found:
                test_non_null(array, &["0"], None, false, "delete_key", "[]");
                test_non_null(array, &["0"], None, true, "delete_key", "[]");
                test_non_null(array, &["0", "0"], None, false, "delete_key", "[[]]");
                test_non_null(array, &["0", "0"], None, true, "delete_key", "[[]]");

                // Negative found:
                test_non_null(array, &["-1"], None, false, "delete_key", "[]");
                test_non_null(array, &["-1"], None, true, "delete_key", "[]");
                test_non_null(array, &["0", "-1"], None, false, "delete_key", "[[]]");
                test_non_null(array, &["0", "-1"], None, true, "delete_key", "[[]]");
                test_non_null(array, &["-1", "-1"], None, false, "delete_key", "[[]]");
                test_non_null(array, &["-1", "-1"], None, true, "delete_key", "[[]]");

                // Positive out-of-bounds:
                test_non_null(array, &["0", "1"], None, false, "delete_key", array);
                test_non_null(array, &["0", "1"], None, true, "delete_key", array);
                test_non_null(array, &["1"], None, false, "delete_key", array);
                test_non_null(array, &["1"], None, true, "delete_key", array);
                test_non_null(array, &["1", "0"], None, false, "delete_key", array);
                test_non_null(array, &["1", "0"], None, true, "delete_key", array);

                // Negative out-of-bounds:
                test_non_null(array, &["0", "-2"], None, false, "delete_key", array);
                test_non_null(array, &["0", "-2"], None, true, "delete_key", array);
                test_non_null(array, &["-2"], None, false, "delete_key", array);
                test_non_null(array, &["-2"], None, true, "delete_key", array);
                test_non_null(array, &["-2", "0"], None, false, "delete_key", array);
                test_non_null(array, &["-2", "0"], None, true, "delete_key", array);
            }

            #[test]
            fn object_delete_key() {
                let object = r#"{ "a": { "b": 42 } }"#;
                let del_object = r#"{ "a": {} }"#;

                // Empty:
                test_non_null("{}", &["x"], None, false, "delete_key", "{}");
                test_non_null("{}", &["x"], None, true, "delete_key", "{}");

                // Found:
                test_non_null(object, &["a"], None, false, "delete_key", "{}");
                test_non_null(object, &["a"], None, true, "delete_key", "{}");
                test_non_null(object, &["a", "b"], None, false, "delete_key", del_object);
                test_non_null(object, &["a", "b"], None, true, "delete_key", del_object);

                // Missing:
                test_non_null(object, &["x"], None, false, "delete_key", object);
                test_non_null(object, &["x"], None, true, "delete_key", object);
                test_non_null(object, &["a", "x"], None, false, "delete_key", object);
                test_non_null(object, &["a", "x"], None, true, "delete_key", object);
            }

            #[test]
            fn array_return_target() {
                test_non_null("[]", &["0"], None, false, "return_target", "[]");
                test_non_null("[]", &["0"], None, true, "return_target", "[]");

                test_non_null("[42]", &["0"], None, false, "return_target", "[42]");
                test_non_null("[42]", &["0"], None, true, "return_target", "[42]");
            }

            #[test]
            fn object_return_target() {
                let object = r#"{ "a": { "b": 42 } }"#;

                test_non_null("{}", &["a"], None, false, "return_target", "{}");
                test_non_null("{}", &["a"], None, true, "return_target", "{}");

                test_non_null(object, &["a"], None, false, "return_target", object);
                test_non_null(object, &["a"], None, true, "return_target", object);
            }

            #[test]
            fn array_use_json_null() {
                test_non_null("[]", &["0"], None, false, "use_json_null", "[]");
                test_non_null("[]", &["0"], None, true, "use_json_null", "[null]");

                test_non_null("[42]", &["0"], None, false, "use_json_null", "[null]");
                test_non_null("[42]", &["0"], None, true, "use_json_null", "[null]");
            }

            #[test]
            fn object_use_json_null() {
                let object = r#"{ "a": 42 }"#;
                let object_with_null = r#"{ "a": null }"#;

                test_non_null("{}", &["a"], None, false, "use_json_null", "{}");
                test_non_null("{}", &["a"], None, true, "use_json_null", object_with_null);

                test_non_null(
                    object,
                    &["a"],
                    None,
                    false,
                    "use_json_null",
                    object_with_null,
                );
                test_non_null(
                    object,
                    &["a"],
                    None,
                    true,
                    "use_json_null",
                    object_with_null,
                );
            }

            #[test]
            fn array_raise_exception() {
                test_error("[42]", &["0"], None, false, "raise_exception");
                test_error("[42]", &["0"], None, true, "raise_exception");
            }

            #[test]
            fn object_raise_exception() {
                let object = r#"{ "a": 42 }"#;

                test_error(object, &["a"], None, false, "raise_exception");
                test_error(object, &["a"], None, true, "raise_exception");
            }
        }
    }

    #[test]
    fn array_to_string() {
        #[track_caller]
        fn test(array: &str, expected: &str) {
            let expr = format!("array_to_string('{array}', ',')");

            assert_eq!(
                eval_expr(&expr, PostgreSQL),
                expected.into(),
                "incorrect result for for `{expr}`"
            );

            let null_expr = format!("array_to_string('{array}', ',', null)");

            assert_eq!(
                eval_expr(&null_expr, PostgreSQL),
                expected.into(),
                "incorrect result for for `{null_expr}`"
            );
        }

        test("{}", "");
        test("{1,2,3,null,5}", "1,2,3,5");
        test("{null,1,2,3,null,5}", "1,2,3,5");
        test("{{1,2},{3,4}}", "1,2,3,4");

        #[track_caller]
        fn test_with_null_string(array: &str, expected: &str) {
            let expr = format!("array_to_string('{array}', ',', '*')");

            assert_eq!(
                eval_expr(&expr, PostgreSQL),
                expected.into(),
                "incorrect result for for `{expr}`"
            );
        }

        test_with_null_string("{}", "");
        test_with_null_string("{1,2,3,null,5}", "1,2,3,*,5");
        test_with_null_string("{null,1,2,3,null,5}", "*,1,2,3,*,5");
        test_with_null_string("{{1,2},{3,4},{null,5}}", "1,2,3,4,*,5");
    }

    #[test]
    fn length() {
        // MySQL
        let expr = "octet_length('ザ')";
        assert_eq!(eval_expr(expr, MySQL), 3.into());

        let expr = "length('hello')";
        assert_eq!(eval_expr(expr, MySQL), 5.into());

        let expr = "length('')";
        assert_eq!(eval_expr(expr, MySQL), 0.into());

        let expr = "length(null)";
        assert_eq!(eval_expr(expr, MySQL), DfValue::None);

        let expr = "length('ザ')";
        assert_eq!(eval_expr(expr, MySQL), 3.into());

        let expr = "char_length('ザ')";
        assert_eq!(eval_expr(expr, MySQL), 1.into());

        let expr = "character_length('ザ')";
        assert_eq!(eval_expr(expr, MySQL), 1.into());

        let expr = "length(1)";
        assert_eq!(eval_expr(expr, MySQL), 1.into());

        let expr = "char_length(1)";
        assert_eq!(eval_expr(expr, MySQL), 1.into());

        // PostgreSQL
        let expr = "length('ザ')";
        assert_eq!(eval_expr(expr, PostgreSQL), 1.into());

        let expr = "char_length('ザ')";
        assert_eq!(eval_expr(expr, PostgreSQL), 1.into());

        let expr = "octet_length('ザ')";
        assert_eq!(eval_expr(expr, PostgreSQL), 3.into());

        let expr = "length(1)";
        if let Ok(value) = try_eval_expr(expr, PostgreSQL) {
            panic!("Expected error for `{expr}`, got {value:?}");
        }
    }

    #[test]
    fn ascii() {
        macro_rules! digit_to_code_point {
            ($digit:expr) => {
                $digit as char as u64
            };
        }

        macro_rules! char_to_code_point {
            ($char:expr) => {
                $char as u64
            };
        }

        // MySQL
        let expr = "ascii(NULL)";
        assert_eq!(eval_expr(expr, MySQL), DfValue::None);

        let expr = "ascii('')";
        assert_eq!(eval_expr(expr, MySQL), digit_to_code_point!(0).into());

        let expr = "ascii(2)";
        assert_eq!(eval_expr(expr, MySQL), char_to_code_point!('2').into());

        let expr = "ascii('2')";
        assert_eq!(eval_expr(expr, MySQL), char_to_code_point!('2').into());

        let expr = "ascii(2.5)";
        assert_eq!(eval_expr(expr, MySQL), char_to_code_point!('2').into());

        let expr = "ascii(-2)";
        assert_eq!(eval_expr(expr, MySQL), char_to_code_point!('-').into());

        let expr = "ascii('asdf')";
        assert_eq!(eval_expr(expr, MySQL), char_to_code_point!('a').into());

        let expr = "ascii('[\"hot\", \"cold\"]')";
        assert_eq!(eval_expr(expr, MySQL), char_to_code_point!('[').into());

        // note: mysql returns the first byte of the string, not the first code point.
        // thus, for a multi-byte first char, we get the first byte.
        let expr = "ascii('こんにちは')";
        let first_byte = "こんにちは"
            .to_string()
            .as_bytes()
            .first()
            .copied()
            .unwrap();
        assert_eq!(eval_expr(expr, MySQL), first_byte.into());

        // Postgres
        let expr = "ascii(NULL)";
        assert_eq!(eval_expr(expr, PostgreSQL), DfValue::None);

        let expr = "ascii('')";
        assert_eq!(eval_expr(expr, PostgreSQL), digit_to_code_point!(0).into());

        let expr = "ascii(1)";
        if let Ok(value) = try_eval_expr(expr, PostgreSQL) {
            panic!("Expected error for `{expr}`, got {value:?}");
        }

        let expr = "ascii('asdf')";
        assert_eq!(eval_expr(expr, PostgreSQL), char_to_code_point!('a').into());

        let expr = "ascii('こんにちは')";
        assert_eq!(
            eval_expr(expr, PostgreSQL),
            char_to_code_point!('こ').into()
        );
    }

    #[test]
    fn eval_bucket_function_preserves_timezone() {
        use chrono::{FixedOffset, TimeZone};

        // Create bucket expression directly without SQL parsing
        let column_expr = Expr::Column {
            index: 0,
            ty: DfType::TimestampTz {
                subsecond_digits: 6,
            },
        };
        let bucket_expr = Expr::Call {
            func: Box::new(BuiltinFunction::Bucket {
                expr: column_expr,
                interval: TimeInterval::Hour(1.try_into().unwrap()),
            }),
            ty: DfType::TimestampTz {
                subsecond_digits: 6,
            },
        };

        // Test with Eastern Time (UTC-4)
        let eastern_tz = FixedOffset::west_opt(4 * 3600).unwrap();
        let eastern_time = eastern_tz
            .with_ymd_and_hms(2023, 7, 15, 14, 32, 15)
            .unwrap();
        let expected_eastern = eastern_tz.with_ymd_and_hms(2023, 7, 15, 14, 0, 0).unwrap();

        let result = bucket_expr
            .eval(&[DfValue::TimestampTz(eastern_time.into())])
            .unwrap();
        assert_eq!(result, DfValue::TimestampTz(expected_eastern.into()));

        // Test with Pacific Time (UTC-7)
        let pacific_tz = FixedOffset::west_opt(7 * 3600).unwrap();
        let pacific_time = pacific_tz
            .with_ymd_and_hms(2023, 7, 15, 14, 32, 15)
            .unwrap();
        let expected_pacific = pacific_tz.with_ymd_and_hms(2023, 7, 15, 14, 0, 0).unwrap();

        let result = bucket_expr
            .eval(&[DfValue::TimestampTz(pacific_time.into())])
            .unwrap();
        assert_eq!(result, DfValue::TimestampTz(expected_pacific.into()));

        let utc_tz = FixedOffset::east_opt(0).unwrap();
        let utc_time = utc_tz.with_ymd_and_hms(2023, 7, 15, 14, 32, 15).unwrap();
        let expected_utc = utc_tz.with_ymd_and_hms(2023, 7, 15, 14, 0, 0).unwrap();

        let result = bucket_expr
            .eval(&[DfValue::TimestampTz(utc_time.into())])
            .unwrap();
        assert_eq!(result, DfValue::TimestampTz(expected_utc.into()));
    }

    /// MySQL implicitly casts non-string types to string for SUBSTRING.
    /// SUBSTRING(12345, 1, 3) should return '123'.
    #[test]
    fn substring_implicit_cast_int() {
        let expr = parse_and_lower("substring(c0, 1, 3)", MySQL);
        let res = expr.eval::<DfValue>(&[DfValue::Int(12345)]).unwrap();
        assert_eq!(res, "123".into());
    }

    #[test]
    fn substring_implicit_cast_double() {
        let expr = parse_and_lower("substring(c0, 1, 4)", MySQL);
        let res = expr.eval::<DfValue>(&[DfValue::Double(3.125)]).unwrap();
        assert_eq!(res, "3.12".into());
    }

    /// SUBSTRING(NULL, ...) should return NULL.
    #[test]
    fn substring_null_returns_null() {
        let expr = parse_and_lower("substring(c0, 1, 3)", MySQL);
        let res = expr.eval::<DfValue>(&[DfValue::None]).unwrap();
        assert_eq!(res, DfValue::None);
    }

    /// SUBSTRING on unsigned int.
    #[test]
    fn substring_implicit_cast_unsigned_int() {
        let expr = parse_and_lower("substring(c0, 1, 3)", MySQL);
        let res = expr
            .eval::<DfValue>(&[DfValue::UnsignedInt(99999)])
            .unwrap();
        assert_eq!(res, "999".into());
    }

    /// SUBSTRING on a DATE value.
    /// MySQL: SUBSTRING('2025-03-15', 1, 4) → '2025'
    #[test]
    fn substring_implicit_cast_date() {
        let expr = parse_and_lower("substring(c0, 1, 4)", MySQL);
        let date = NaiveDate::from_ymd_opt(2025, 3, 15).unwrap();
        let res = expr.eval::<DfValue>(&[DfValue::from(date)]).unwrap();
        assert_eq!(res, "2025".into());
    }
    #[test]
    fn round_digits_reads_a_precision_as_mysql_does() {
        for (precision, digits) in [
            (DfValue::from("1.5"), 1),
            (DfValue::from("-0.5"), 0),
            (DfValue::from(" 2abc"), 2),
            (DfValue::from("abc"), 0),
            (DfValue::Int(4294967296), i32::MAX),
            (DfValue::Int(-4294967296), i32::MIN),
            (
                DfValue::Numeric(Decimal::from_str("1.5").unwrap().into()),
                2,
            ),
            (
                DfValue::Numeric(Decimal::from_str("-0.5").unwrap().into()),
                -1,
            ),
        ] {
            assert_eq!(
                round_digits(precision.clone()).unwrap(),
                digits,
                "{precision:?}"
            );
        }
    }

    #[test]
    fn greatest_skips_nulls_in_postgres_only() {
        let eval = |dialect| {
            parse_and_lower("greatest(NULL, 1)", dialect)
                .eval::<DfValue>(&[])
                .unwrap()
        };
        assert_eq!(eval(PostgreSQL), DfValue::from(1));
        assert_eq!(eval(MySQL), DfValue::None);
    }
}
