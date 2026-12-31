use std::borrow::Cow;
use std::cmp::Ordering;
use std::convert::{TryFrom, TryInto};
use std::error::Error;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::mem::{size_of, size_of_val};
use std::ops::{Add, Div, Mul, Rem, Sub};
use std::str::FromStr;
use std::sync::Arc;
use std::{fmt, io, str};

use ::serde::{Deserialize, Serialize};
use bit_vec::BitVec;
use bytes::BytesMut;
use chrono::{self, DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use cidr::{IpCidr, IpInet};
use enum_kinds::EnumKind;
use eui48::{MacAddress, MacAddressFormat};
use geo_types::{Point, Rect};
use itertools::Itertools;
use mysql_time::MySqlTime;
use pg_interval::Interval;
use postgres_types::{Date, Format, Timestamp};
use readyset_decimal::Decimal;
use readyset_errors::{internal, invalid_query_err, unsupported, ReadySetError, ReadySetResult};
use readyset_sql::ast::{Literal, SqlType};
use readyset_sql::{DialectDisplay as _, TryFromDialect, TryIntoDialect as _};
use readyset_util::{
    arbitrary::{arbitrary_decimal, arbitrary_duration},
    redacted::Sensitive,
    SizeOf,
};
use serde_json::Value as JsonValue;
use test_strategy::Arbitrary;
use tokio_postgres::types::{to_sql_checked, FromSql, IsNull, Kind, ToSql, Type};
use uuid::Uuid;

mod array;
mod average;
mod r#box;
mod collation;
pub mod dialect;
pub mod encoding;
mod r#enum;
mod float;
mod integer;
mod interval;
mod path;
mod point;
mod ranges;
mod serde;
mod text;
mod timestamp;
mod tsvector;
mod r#type;
pub mod upstream_system_props;

pub use ndarray::{ArrayD, IxDyn};
use proptest::arbitrary::Arbitrary;

pub use crate::array::Array;
pub use crate::average::{AverageAccumulator, AvgScaleMode};
pub use crate::collation::{CharsetFamily, Collation};
pub use crate::dialect::{Dialect, SqlEngine};
pub use crate::interval::{format_interval, parse_interval};
pub use crate::path::{format_path, parse_path, PostgresPath};
pub use crate::point::{format_point, parse_point};
pub use crate::r#box::{format_box, parse_box};
pub use crate::r#type::{DfType, PgEnumMetadata, PgTypeCategory};
pub use crate::ranges::{Bound, BoundedRange, IntoBoundedRange, RangeBounds};
pub use crate::text::{parse_uuid, Text, TinyText};
pub use crate::timestamp::{
    map_timestamp, map_timestamp_to_date, parse_infinity, TimestampTz, TimestampTzInner,
    DATE_FORMAT, ISO_TIMESTAMP_PARSE_FORMAT, TIMESTAMP_FORMAT, TIMESTAMP_PARSE_FORMAT,
};
pub use crate::tsvector::{tsvector_from_wire_bytes, tsvector_to_wire_bytes};

type JsonObject = serde_json::Map<String, JsonValue>;

/// Used to wrap arbitrary Postgres types which aren't natively supported, enabling more extensive
/// proxying support
#[derive(Clone, Debug, Eq)]
pub struct PassThrough {
    pub ty: Type,
    pub format: PassThroughFormat,
    pub data: Box<[u8]>,
}

impl PartialEq for PassThrough {
    fn eq(&self, other: &Self) -> bool {
        self.ty.oid() == other.ty.oid() && self.format == other.format && self.data == other.data
    }
}

impl Hash for PassThrough {
    fn hash<H>(&self, state: &mut H)
    where
        H: Hasher,
    {
        self.ty.oid().hash(state);
        self.format.hash(state);
        self.data.hash(state);
    }
}

impl PartialOrd for PassThrough {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PassThrough {
    fn cmp(&self, other: &Self) -> Ordering {
        self.ty
            .oid()
            .cmp(&other.ty.oid())
            .then_with(|| self.format.cmp(&other.format))
            .then_with(|| self.data.cmp(&other.data))
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PassThroughFormat {
    Binary,
    Text,
}

/// Returns a 64-bit hash of a row. Rows that compare equal have the same hash.
pub fn hash_row(row: &[DfValue]) -> u64 {
    let mut hasher = DefaultHasher::new();
    for value in row {
        value.hash_exact(&mut hasher);
    }
    hasher.finish()
}

/// The main type used for user data throughout the codebase.
///
/// Having this be an enum allows for our code to be agnostic about the types of user data except
/// when type information is specifically necessary.
///
/// Note that cloning a `DfValue` using the `Clone` trait is possible, but may result in cache
/// contention on the reference counts for de-duplicated strings. Use `DfValue::deep_clone` to
/// clone the *value* of a `DfValue` without danger of contention.
#[warn(variant_size_differences)]
#[derive(Clone, Debug, EnumKind)]
#[enum_kind(DfValueKind, derive(Ord, PartialOrd, Hash, Arbitrary))]
#[derive(Default)]
pub enum DfValue {
    /// An empty value.
    #[default]
    None,
    /// A signed integer used to store every SQL integer type up to 64 bits.
    Int(i64),
    /// An unsigned integer used to store every unsigned SQL integer type up to 64 bits.
    UnsignedInt(u64),
    /// A floating point 32-bit real value.
    Float(f32),
    /// A floating point 64-bit real value.
    Double(f64),
    /// A reference-counted string-like value.
    Text(Text),
    /// A tiny string that fits in a pointer
    TinyText(TinyText),
    /// A timestamp with an optional time zone.
    TimestampTz(TimestampTz),
    /// A time duration
    /// NOTE: [`MySqlTime`] is from -838:59:59 to 838:59:59 whereas Postgres time is from 00:00:00
    /// to 24:00:00
    Time(MySqlTime),
    //NOTE(Fran): Using an `Arc` to keep the `DfValue` type 16 bytes long
    /// A byte array
    ByteArray(Arc<Vec<u8>>),
    /// A fixed-point fractional representation.
    Numeric(Arc<Decimal>),
    /// A bit or varbit value.
    BitVector(Arc<BitVec>),
    /// An array of [`DfValue`]s.
    Array(Arc<Array>),
    /// Container type for arbitrary unserialized, unsupported types
    PassThrough(Arc<PassThrough>),
    /// A placeholder default value for a column. This should not be inserted into persistent storage.
    /// This placeholder is an intermediate value used in places like replicators (where we don't have
    /// table context to retrieve the default value) and will be coerced to the appropriate value when
    /// the table context is available at Base::process_ops->apply_table_op_coercions
    Default,
    /// A sentinel maximal value.
    ///
    /// This value is always greater than all other [`DfValue`]s, except itself.
    ///
    /// This is a special value, as it cannot ever be constructed by user supplied values, and
    /// always returns an error when encountered during expression evaluation. Its only use is as
    /// the upper bound in a range query
    Max,
    // NOTE: when adding new DfValue variants:
    //
    // - make sure to always keep Max last - we use the order of the variants to compare
    // - remember to add that variant to:
    //   - The `proptest::Arbitrary` impl for `DfValue`,
    //   - `example_serialized_keys()` in `dataflow-state/src/persistent_state/format_version.rs`
    //   - Bump `PERSISTENT_STATE_VERSION` in `dataflow-state/src/persistent_state/format_version.rs`
}

/// Returns true if two rows hold identical values ([`DfValue::is_identical`]) in every column.
pub fn rows_identical(a: &[DfValue], b: &[DfValue]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.is_identical(y))
}

impl SizeOf for DfValue {
    fn deep_size_of(&self) -> usize {
        let inner = match self {
            DfValue::Text(t) => size_of_val(t) + t.as_bytes().len(),
            DfValue::BitVector(t) => size_of_val(t) + t.len().div_ceil(8),
            DfValue::ByteArray(t) => size_of_val(t) + t.len(),
            _ => 0,
        };

        size_of::<Self>() + inner
    }

    fn size_is_empty(&self) -> bool {
        false
    }
}

impl TryFrom<DfValue> for JsonValue {
    type Error = ReadySetError;

    fn try_from(value: DfValue) -> Result<Self, ReadySetError> {
        // serde_json cannot represent non-finite floats: `Number::from_f64`
        // returns None for NaN/Infinity. Surface an error so callers don't panic.
        fn finite_number(f: f64) -> ReadySetResult<JsonValue> {
            serde_json::Number::from_f64(f)
                .map(JsonValue::Number)
                .ok_or_else(|| invalid_query_err!("cannot encode non-finite float as JSON"))
        }
        Ok(match value {
            // FIXME: serde_json doesn't support f32, this causes precision errors when using
            // floats
            DfValue::Float(f) => finite_number(f as f64)?,
            DfValue::Double(f) => finite_number(f)?,
            DfValue::Int(i) => JsonValue::Number(i.into()),
            DfValue::UnsignedInt(i) => JsonValue::Number(i.into()),
            DfValue::Text(text) => JsonValue::String(text.as_str().to_string()),
            DfValue::TinyText(tiny_text) => JsonValue::String(tiny_text.as_str().to_string()),
            DfValue::TimestampTz(timestamp_tz) => JsonValue::String(timestamp_tz.to_string()),
            DfValue::Time(my_sql_time) => JsonValue::String(my_sql_time.to_string()),
            // MySQL and Postgres write a decimal as a JSON number, with the digits it has.
            DfValue::Numeric(decimal) => {
                let digits = decimal.to_string();
                match digits.parse() {
                    Ok(number) => JsonValue::Number(number),
                    Err(_) => JsonValue::String(digits),
                }
            }
            DfValue::BitVector(_) | DfValue::Array(_) | DfValue::ByteArray(_) => {
                unsupported!("Arrays can't be used as json values yet")
            }
            DfValue::PassThrough(_) | DfValue::Default | DfValue::Max | DfValue::None => {
                JsonValue::Null
            }
        })
    }
}

impl Eq for DfValue {}

impl fmt::Display for DfValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            DfValue::None => write!(f, "NULL"),
            DfValue::Text(..) | DfValue::TinyText(..) => {
                let text: &str = <&str>::try_from(self).map_err(|_| fmt::Error)?;
                write!(f, "{text}")
            }
            DfValue::Int(n) => write!(f, "{n}"),
            DfValue::UnsignedInt(n) => write!(f, "{n}"),
            DfValue::Float(n) => {
                if let Some(prec) = f.precision() {
                    write!(f, "{n:.prec$}")
                } else {
                    write!(f, "{n}")
                }
            }
            DfValue::Double(n) => {
                if let Some(prec) = f.precision() {
                    write!(f, "{n:.prec$}")
                } else {
                    write!(f, "{n}")
                }
            }
            DfValue::TimestampTz(ref ts) => write!(f, "{ts}"),
            DfValue::Time(ref t) => write!(f, "{t}"),
            DfValue::ByteArray(ref array) => {
                // E'\x...' can produce invalid UTF-8 sequences.
                write!(
                    f,
                    "X'{}'",
                    array.iter().map(|byte| format!("{byte:02X}")).join("")
                )
            }
            DfValue::Numeric(ref d) => write!(f, "{d}"),
            DfValue::BitVector(ref b) => {
                write!(
                    f,
                    "{}",
                    b.iter().map(|bit| if bit { "1" } else { "0" }).join("")
                )
            }
            DfValue::Array(ref arr) => write!(f, "{arr}"),
            DfValue::PassThrough(ref p) => {
                write!(f, "[{}:{:x?}]", p.ty.name(), p.data)
            }
            DfValue::Default => f.write_str("DEFAULT"),
            DfValue::Max => f.write_str("MAX"),
        }
    }
}

/// The format for times when parsed as text
pub const TIME_FORMAT: &str = "%H:%M:%S";

impl DfValue {
    /// The minimum possible DfValue.
    pub const MIN: Self = DfValue::None;

    /// The maximum possible DfValue.
    pub const MAX: Self = DfValue::Max;

    /// Construct a new [`DfValue::Array`] containing an empty array
    pub fn empty_array() -> Self {
        // TODO: static singleton empty array?
        DfValue::from(Vec::<DfValue>::new())
    }

    /// Construct a new `DfValue` from the given string value and [`Collation`]
    #[inline]
    pub fn from_str_and_collation(s: &str, collation: Collation) -> Self {
        if let Ok(tt) = TinyText::try_new(s, collation) {
            Self::TinyText(tt)
        } else {
            Self::Text(Text::from_str_with_collation(s, collation))
        }
    }

    /// If this [`DfValue`] represents a string value, return the collation of that string value,
    /// otherwise return None
    #[inline]
    pub fn collation(&self) -> Option<Collation> {
        match self {
            DfValue::Text(t) => Some(t.collation()),
            DfValue::TinyText(tt) => Some(tt.collation()),
            _ => None,
        }
    }

    /// Compute a collation sort key for textual variants, returning `None` for everything else.
    /// Bytewise comparison of two keys yields the same ordering as `Ord` between the underlying
    /// `Text`/`TinyText` values. Useful for amortizing collation work across repeated
    /// comparisons (decorate-sort-undecorate).
    pub fn collation_key(&self) -> Option<Box<[u8]>> {
        match self {
            DfValue::Text(t) => Some(t.collation_key()),
            DfValue::TinyText(t) => Some(t.collation_key()),
            _ => None,
        }
    }

    /// Returns true if `self` and `other` are the same value in the same representation.
    ///
    /// Unlike `==`, values of different kinds ([`DfValue::identity_kind`]) are never identical, so
    /// the integer `1` and the numeric `1` are not; text compares by bytes and collation rather
    /// than by collation order, so `'abc'` and `'ABC'` under a case-insensitive collation are not
    /// identical; and numerics compare with their scale, so `1.0` and `1.00` are not identical.
    /// Arrays compare elementwise the same way.
    pub fn is_identical(&self, other: &DfValue) -> bool {
        if self.identity_kind() != other.identity_kind() {
            return false;
        }
        match (self, other) {
            (Self::Array(a), Self::Array(b)) => {
                a == b && a.values().zip(b.values()).all(|(x, y)| x.is_identical(y))
            }
            (Self::Numeric(a), Self::Numeric(b)) => match (a.as_ref(), b.as_ref()) {
                (Decimal::Number(x), Decimal::Number(y)) => {
                    x == y && x.fractional_digit_count() == y.fractional_digit_count()
                }
                (x, y) => x == y,
            },
            _ => match (self.collation(), other.collation()) {
                (Some(ca), Some(cb)) => {
                    ca == cb && <&str>::try_from(self).ok() == <&str>::try_from(other).ok()
                }
                _ => self == other,
            },
        }
    }

    /// The kind of value that identity tells apart: values of two kinds are never identical. The
    /// variants of one kind (text inline or on the heap, a float of either width, a signed or an
    /// unsigned integer) can hold one value.
    fn identity_kind(&self) -> u8 {
        match self {
            Self::Float(_) | Self::Double(_) => 1,
            Self::Numeric(_) => 2,
            Self::Text(_) | Self::TinyText(_) => 3,
            Self::Array(_) => 4,
            Self::None => 5,
            Self::Default => 6,
            Self::Max => 7,
            Self::TimestampTz(_) => 8,
            Self::Time(_) => 9,
            Self::ByteArray(_) => 10,
            Self::BitVector(_) => 11,
            Self::PassThrough(_) => 12,
            Self::Int(_) | Self::UnsignedInt(_) => 0,
        }
    }

    /// Hashes a value so that equal values of the same kind have the same hash. For example, 'abc'
    /// and 'ABC' hash alike under a case-insensitive collation, and so do 1.0 and 1.00.
    ///
    /// Unlike [`Hash`], this hashes the kind of the value first, so the rows (1, NULL) and
    /// (NULL, 1) hash differently. It also hashes integers and numerics exactly, so -1 and
    /// `u64::MAX` hash differently, and so do two numerics that round to the same float.
    pub fn hash_exact<H: Hasher>(&self, state: &mut H) {
        self.identity_kind().hash(state);
        match self {
            Self::Int(n) => i128::from(*n).hash(state),
            Self::UnsignedInt(n) => i128::from(*n).hash(state),
            Self::Array(a) => a.hash_exact(state),
            Self::Numeric(d) => {
                std::mem::discriminant(d.as_ref()).hash(state);
                if let Decimal::Number(x) = d.as_ref() {
                    let (digits, scale) = x.normalized().into_bigint_and_scale();
                    digits.hash(state);
                    scale.hash(state);
                }
            }
            _ => self.hash(state),
        }
    }

    /// Checks if this value is `DfValue::None`.
    pub fn is_none(&self) -> bool {
        matches!(*self, DfValue::None)
    }

    /// Checks if this value is `DfValue::Default`.
    pub fn is_default(&self) -> bool {
        matches!(*self, DfValue::Default)
    }

    /// Checks if this value is of an integral data type (i.e., can be converted into integral
    /// types).
    pub fn is_integer(&self) -> bool {
        matches!(*self, DfValue::Int(_) | DfValue::UnsignedInt(_))
    }

    /// Checks if this value is of a real data type (i.e., can be converted into `f32` or `f64`).
    pub fn is_real(&self) -> bool {
        matches!(*self, DfValue::Float(_) | DfValue::Double(_))
    }

    /// Checks if this value is of a string data type (i.e., can be converted into `String` and
    /// `&str`).
    pub fn is_string(&self) -> bool {
        matches!(*self, DfValue::Text(_) | DfValue::TinyText(_))
    }

    /// Checks if this value is of a timestamp data type.
    pub fn is_datetime(&self) -> bool {
        matches!(*self, DfValue::TimestampTz(_))
    }

    /// Checks if this value is of a time data type.
    pub fn is_time(&self) -> bool {
        matches!(*self, DfValue::Time(_))
    }

    /// Checks if this value is of a byte array data type.
    pub fn is_byte_array(&self) -> bool {
        matches!(*self, DfValue::ByteArray(_))
    }

    /// Checks if this value is of a PostgreSQL array.
    pub fn is_array(&self) -> bool {
        matches!(*self, DfValue::Array(_))
    }

    /// Returns `true` if this value is truthy (is not 0, 0.0, '', or NULL).
    ///
    /// # Examples
    ///
    /// ```rust
    /// use readyset_data::DfValue;
    ///
    /// assert!(!DfValue::None.is_truthy());
    /// assert!(!DfValue::Int(0).is_truthy());
    /// assert!(DfValue::Int(1).is_truthy());
    /// assert!(!DfValue::TimestampTz(readyset_data::TimestampTz::zero()).is_truthy());
    /// ```
    pub fn is_truthy(&self) -> bool {
        match *self {
            DfValue::None | DfValue::Default | DfValue::Max => false,
            DfValue::Int(x) => x != 0,
            DfValue::UnsignedInt(x) => x != 0,
            DfValue::Float(f) => f != 0.0,
            DfValue::Double(f) => f != 0.0,
            DfValue::Text(ref t) => !t.as_str().is_empty(),
            DfValue::TinyText(ref tt) => !tt.as_bytes().is_empty(),
            DfValue::TimestampTz(ref dt) => !dt.is_zero(),
            DfValue::Time(ref t) => *t != MySqlTime::from_microseconds(0),
            DfValue::ByteArray(ref array) => !array.is_empty(),
            DfValue::Numeric(ref d) => !d.is_zero(),
            DfValue::BitVector(ref bits) => !bits.is_empty(),
            // Truthiness only matters for mysql, and mysql doesn't have arrays, so we can kind of
            // pick whatever we want here - but it makes the most sense to try to limit falsiness to
            // only the things that mysql considers falsey
            DfValue::Array(_) | DfValue::PassThrough(_) => true,
        }
    }

    /// Checks if the given DfValue::Double or DfValue::Float is equal to another DfValue::Double
    /// or DfValue::Float (respectively) under an acceptable error margin. If None is supplied,
    /// we use f32::EPSILON or f64::EPSILON, accordingly.
    pub fn equal_under_error_margin(&self, other: &DfValue, error_margin: Option<f64>) -> bool {
        macro_rules! numeric_comparison {
            ($self_num:expr, $other_num:expr, $error_margin:expr, $epsilon:expr) => {
                // Handle NaN and infinite case.
                if $self_num.is_nan()
                    || $other_num.is_nan()
                    || $self_num.is_infinite()
                    || $other_num.is_infinite()
                {
                    // If either self or other is either NaN or some version of infinite,
                    // compare bitwise instead.
                    $self_num.to_bits() == $other_num.to_bits()
                } else {
                    // Now that we've validated that both floats are valid numbers, and
                    // finite, we can compare within a margin of error.
                    ($self_num - $other_num).abs() < $error_margin.unwrap_or($epsilon)
                }
            };
        }
        match self {
            DfValue::Float(self_float) => match other {
                DfValue::Float(other_float) => {
                    let other_epsilon = error_margin.map(|f| f as f32);
                    numeric_comparison!(self_float, other_float, other_epsilon, f32::EPSILON)
                }
                _ => false,
            },
            DfValue::Double(self_double) => match other {
                DfValue::Double(other_double) => {
                    numeric_comparison!(self_double, other_double, error_margin, f64::EPSILON)
                }
                _ => false,
            },
            _ => false,
        }
    }

    /// Returns the SqlType for this DfValue, or None if [`DfValue::None`] (which is valid for any
    /// type)
    pub fn sql_type(&self) -> Option<SqlType> {
        use SqlType::*;
        match self {
            Self::None | Self::PassThrough(_) | Self::Default | Self::Max => None,
            Self::Int(_) => Some(BigInt(None)),
            Self::UnsignedInt(_) => Some(BigIntUnsigned(None)),
            // FIXME: `SqlType::Float` precision can be either single (MySQL) or
            // double (PostgreSQL).
            Self::Float(_) => Some(Float),
            Self::Double(_) => Some(Double),
            Self::Text(_) => Some(Text),
            Self::TinyText(_) => Some(TinyText),
            Self::TimestampTz(_) => Some(TimestampTz), // TODO: Timestamp if no tz
            Self::Time(_) => Some(Time),
            Self::ByteArray(_) => Some(ByteArray),
            Self::Numeric(_) => Some(Numeric(None)),
            Self::BitVector(_) => Some(VarBit(None)),
            // TODO: Once this returns DfType instead of SqlType, an empty array and an array of
            // null should be Array(Unknown) not Unknown.
            Self::Array(vs) => Some(SqlType::Array(Box::new(
                vs.values().find_map(|v| v.sql_type())?,
            ))),
        }
    }

    /// Returns a guess for the [`DfType`] that can represent this [`DfValue`].
    pub fn infer_dataflow_type(&self) -> DfType {
        use DfType::*;

        match self {
            Self::None | Self::PassThrough(_) | Self::Default | Self::Max => Unknown,
            Self::Int(_) => BigInt,
            Self::UnsignedInt(_) => UnsignedBigInt,
            Self::Float(_) => Float,
            Self::Double(_) => Double,
            Self::Text(t) => DfType::Text(t.collation()),
            Self::TinyText(t) => DfType::Text(t.collation()),
            Self::TimestampTz(ts) => {
                let subsecond_digits = u16::from(ts.subsecond_digits());
                if ts.has_timezone() {
                    TimestampTz { subsecond_digits }
                } else {
                    Timestamp { subsecond_digits }
                }
            }
            Self::Time(_) => Time {
                // TODO(ENG-1833): Make this based off of the time value.
                subsecond_digits: 0,
            },
            Self::ByteArray(_) => Blob,
            Self::Numeric(_) => DfType::DEFAULT_NUMERIC,
            Self::BitVector(_) => VarBit(None),
            Self::Array(array) => Array(Box::new(
                array
                    .values()
                    .map(Self::infer_dataflow_type)
                    .find(DfType::is_known)
                    .unwrap_or_default(),
            )),
        }
    }

    /// Returns `true` if the value does not contain a mix of inferred types.
    pub fn is_homogeneous(&self) -> bool {
        match self {
            Self::Array(array) => array.is_homogeneous(),
            _ => true,
        }
    }

    /// Attempt to coerce the given [`DfValue`] to a value of the given [`DfType`].
    ///
    /// Currently, this entails:
    ///
    /// * Coercing values to the type they already are
    /// * Parsing strings
    /// * Changing numeric type sizes (bigint -> int, int -> bigint, etc)
    /// * Converting [`Real`]s with a zero fractional part to an integer
    /// * Removing information from date/time data types (timestamps to dates or times)
    ///
    /// # Examples
    ///
    /// Reals can be converted to integers
    ///
    /// ```rust
    /// use readyset_data::{DfType, DfValue};
    ///
    /// let real = DfValue::Double(123.0);
    /// let int = real.coerce_to(&DfType::Int, &DfType::Unknown).unwrap();
    /// assert_eq!(int, DfValue::Int(123));
    /// ```
    ///
    /// Text can be parsed as a timestamp using the SQL `%Y-%m-%d %H:%M:%S` format:
    ///
    /// ```rust
    /// use std::borrow::Borrow;
    /// use std::convert::TryFrom;
    ///
    /// use chrono::NaiveDate;
    /// use readyset_data::{DfType, DfValue, Dialect};
    ///
    /// let subsecond_digits = Dialect::DEFAULT_MYSQL.default_subsecond_digits();
    /// let text = DfValue::from("2021-01-26 10:20:37");
    /// let timestamp = text
    ///     .coerce_to(&DfType::Timestamp { subsecond_digits }, &DfType::Unknown)
    ///     .unwrap();
    /// assert_eq!(
    ///     timestamp,
    ///     DfValue::TimestampTz(NaiveDate::from_ymd(2021, 01, 26).and_hms(10, 20, 37).into())
    /// );
    /// ```
    pub fn coerce_to(&self, to_ty: &DfType, from_ty: &DfType) -> ReadySetResult<DfValue> {
        self.coerce_to_inner(to_ty, from_ty, None)
    }

    /// Like [`DfValue::coerce_to`], but resolving coercions whose semantics differ between the
    /// upstreams according to `dialect`.
    pub fn coerce_to_with_dialect(
        &self,
        to_ty: &DfType,
        from_ty: &DfType,
        dialect: Dialect,
    ) -> ReadySetResult<DfValue> {
        self.coerce_to_inner(to_ty, from_ty, Some(dialect))
    }

    fn coerce_to_inner(
        &self,
        to_ty: &DfType,
        from_ty: &DfType,
        dialect: Option<Dialect>,
    ) -> ReadySetResult<DfValue> {
        use crate::text::TextCoerce;

        let mk_err = || ReadySetError::DfValueConversionError {
            src_type: from_ty.to_string(),
            target_type: to_ty.to_string(),
            details: format!("unsupported for {}", self.infer_dataflow_type()),
        };

        // Returns whether `self` can simply use `Clone` for coercion.
        let is_clone_coercible = || -> bool {
            // This check could produce invalid results for heterogenous arrays, but arrays are
            // never coerced with `Clone`.
            debug_assert!(self.is_homogeneous());

            // A char's padding is dropped on the way to a variable-length string.
            to_ty.is_unknown()
                || (self.infer_dataflow_type().try_into_known().as_ref() == Some(to_ty)
                    && !from_ty.is_char())
        };

        // This lets us avoid repeating this logic in multiple match arms for different int types.
        // Maybe there's a nicer way to do this with a closure instead of a macro, but I haven't
        // been able to find any way to define a closure that takes generic parameters, which is
        // necessary if we want to support both u64 and i64 for both UnsignedInt and Int.
        macro_rules! handle_enum_or_coerce_int {
            ($v:expr, $to_ty:expr, $from_ty:expr) => {
                if let DfType::Enum { variants, .. } = $from_ty {
                    // This will either be u64 or i64, and if it's i64 then negative values will be
                    // converted to 0 anyway, so unwrap_or_default gets us what we want here:
                    let enum_val = u64::try_from(*$v).unwrap_or_default();
                    r#enum::coerce_enum(enum_val, variants, $to_ty, $from_ty)
                } else {
                    integer::coerce_integer(*$v, $to_ty, $from_ty)
                }
            };
        }

        if to_ty.is_unknown() && from_ty.is_unknown() {
            return Ok(self.clone());
        }

        match self {
            DfValue::None => Ok(DfValue::None),
            DfValue::Array(arr) => match to_ty {
                // Each field names the conversion for the element at its position, carrying the
                // field the element came from as its source type.
                DfType::Row(fields) => {
                    let from_fields = match from_ty {
                        DfType::Row(fields) => fields.as_ref(),
                        _ => [].as_slice(),
                    };
                    let unchanged = arr.values().zip(fields).all(|(value, field)| match value {
                        DfValue::Array(_) => false,
                        DfValue::None => true,
                        _ => {
                            field.is_unknown()
                                || value.infer_dataflow_type().try_into_known().as_ref()
                                    == Some(field)
                        }
                    });
                    if unchanged {
                        return Ok(self.clone());
                    }

                    let mut row = (**arr).clone();
                    for (i, (value, field)) in row.values_mut().zip(fields).enumerate() {
                        *value = value
                            .coerce_to(field, from_fields.get(i).unwrap_or(&DfType::Unknown))?;
                    }
                    Ok(DfValue::from(row))
                }
                DfType::Array(t) => Ok(DfValue::from(arr.coerce_to(t, from_ty)?)),
                DfType::Text(collation) => Ok(DfValue::from_str_and_collation(
                    &arr.to_string(),
                    *collation,
                )),
                _ => Err(mk_err()),
            },
            _ if is_clone_coercible() => Ok(self.clone()),
            DfValue::Text(t) => t.coerce_to(to_ty, from_ty, dialect),
            DfValue::TinyText(tt) => tt.coerce_to(to_ty, from_ty, dialect),
            DfValue::TimestampTz(tz) => tz.coerce_to(to_ty),
            // Postgres casts a boolean to the text 'true' or 'false'. MySQL booleans are plain
            // integers, so on MySQL this falls through to the integer arm and gives '1' or '0'.
            DfValue::Int(_) | DfValue::UnsignedInt(_)
                if from_ty.is_bool()
                    && to_ty.is_any_text()
                    && dialect.map(|d| d.engine()) == Some(SqlEngine::PostgreSQL) =>
            {
                let text = if self.is_truthy() { "true" } else { "false" };
                DfValue::from(text).coerce_to_inner(to_ty, &DfType::DEFAULT_TEXT, dialect)
            }
            DfValue::Int(v) => handle_enum_or_coerce_int!(v, to_ty, from_ty),
            DfValue::UnsignedInt(v) => handle_enum_or_coerce_int!(v, to_ty, from_ty),
            DfValue::Float(f) => float::coerce_f64(f64::from(*f), to_ty, from_ty),
            DfValue::Double(f) => float::coerce_f64(*f, to_ty, from_ty),
            DfValue::Numeric(d) => float::coerce_decimal(d.as_ref(), to_ty, from_ty),
            DfValue::Time(ts) => {
                if let DfType::Text(collation) = to_ty {
                    Ok(DfValue::from_str_and_collation(&ts.to_string(), *collation))
                } else {
                    Err(mk_err())
                }
            }
            DfValue::BitVector(vec) => match to_ty {
                DfType::VarBit(None) => Ok(self.clone()),
                DfType::VarBit(max_size_opt) => match max_size_opt {
                    Some(max_size) if vec.len() > *max_size as usize => Err(mk_err()),
                    _ => Ok(self.clone()),
                },
                DfType::Bit(/* TODO */ _len) => Ok(self.clone()),
                _ => Err(mk_err()),
            },
            DfValue::ByteArray(bytes) => match to_ty {
                DfType::Blob => Ok(self.clone()),
                DfType::VarBinary(max_size) if bytes.len() <= *max_size as usize => {
                    Ok(self.clone())
                }
                DfType::Binary(len) if bytes.len() <= *len as usize => {
                    let mut b = bytes.as_ref().to_vec();
                    b.resize(*len as usize, 0);
                    Ok(DfValue::ByteArray(Arc::new(b)))
                }
                DfType::Bool
                | DfType::Date
                | DfType::Int
                | DfType::UnsignedInt
                | DfType::BigInt
                | DfType::UnsignedBigInt
                | DfType::TinyInt
                | DfType::UnsignedTinyInt
                | DfType::SmallInt
                | DfType::UnsignedSmallInt
                | DfType::MediumInt
                | DfType::UnsignedMediumInt
                | DfType::Float
                | DfType::Double
                | DfType::Json
                | DfType::Jsonb
                | DfType::MacAddr
                | DfType::Inet
                | DfType::Uuid
                | DfType::Numeric { .. }
                | DfType::DateTime { .. }
                | DfType::Time { .. }
                | DfType::Timestamp { .. }
                | DfType::TimestampTz { .. }
                | DfType::Enum { .. }
                | DfType::Array(..) => {
                    let s = std::str::from_utf8(bytes.as_ref())?;
                    DfValue::from_str_and_collation(s, Collation::Utf8).coerce_to(to_ty, from_ty)
                }
                DfType::Text(collation)
                | DfType::Char(_, collation)
                | DfType::VarChar(_, collation) => {
                    let s = std::str::from_utf8(bytes.as_ref())?;
                    DfValue::from_str_and_collation(s, *collation).coerce_to(to_ty, from_ty)
                }
                DfType::Point | DfType::PostgisPoint | DfType::PostgisPolygon => Ok(self.clone()),
                _ => Err(mk_err()),
            },
            DfValue::Default | DfValue::Max => Err(mk_err()),
            // A text-format value is its type's text representation, so it coerces as text does.
            DfValue::PassThrough(ref p) if p.format == PassThroughFormat::Text => {
                let s = std::str::from_utf8(&p.data)?;
                DfValue::from_str_and_collation(s, Collation::Utf8)
                    .coerce_to_inner(to_ty, from_ty, dialect)
            }
            DfValue::PassThrough(ref p) => Err(ReadySetError::DfValueConversionError {
                src_type: format!("PassThrough[{}]", p.ty),
                target_type: to_ty.to_string(),
                details: "binary-format PassThrough items cannot be coerced".into(),
            }),
        }
    }

    /// Like [`coerce_to`], but returns an error if the destination type cannot accurately hold the
    /// original value.
    pub fn coerce_for_comparison(&self, to_ty: &DfType) -> ReadySetResult<DfValue> {
        let err = || {
            let src = format!("{:?}", DfValueKind::from(self));
            let dest = format!("{to_ty:?}");
            Err(ReadySetError::DfValueConversionError {
                src_type: src,
                target_type: dest,
                details: format!("cannot accurately hold value: {self}"),
            })
        };
        macro_rules! return_error_if_disallowed_float {
            ($v:expr) => {
                if $v.fract() != 0.0 {
                    return err();
                }
            };
        }
        macro_rules! int_types {
            () => {
                DfType::TinyInt
                    | DfType::SmallInt
                    | DfType::MediumInt
                    | DfType::Int
                    | DfType::BigInt
                    | DfType::UnsignedTinyInt
                    | DfType::UnsignedSmallInt
                    | DfType::UnsignedMediumInt
                    | DfType::UnsignedInt
                    | DfType::UnsignedBigInt
            };
        }
        match (self, to_ty) {
            (DfValue::Float(v), int_types!()) => {
                return_error_if_disallowed_float!(v);
            }
            (DfValue::Double(v), int_types!()) => {
                return_error_if_disallowed_float!(v);
            }
            (v @ DfValue::Numeric(_), int_types!()) => {
                if let DfValue::Double(v) = v.coerce_to(&DfType::Double, &DfType::Unknown)? {
                    return_error_if_disallowed_float!(v);
                }
            }
            // An integer string converts exactly, and any other number by its value, so `3e1` is 30
            // and `3.5` matches nothing. A string that isn't a number is refused.
            (DfValue::Text(_) | DfValue::TinyText(_) | DfValue::ByteArray(_), int_types!()) => {
                let s = match self {
                    DfValue::ByteArray(b) => str::from_utf8(b)?,
                    _ => <&str>::try_from(self)?,
                }
                .trim();
                if s.parse::<i128>().is_ok() {
                    return self.coerce_to(to_ty, &DfType::Unknown);
                }
                let Ok(v) = s.parse::<f64>() else {
                    return err();
                };
                return_error_if_disallowed_float!(v);
                return DfValue::Double(v).coerce_to(to_ty, &DfType::Unknown);
            }
            // All bytes are significant for MySQL binary columns, and they should not be padded to
            // the column's length for comparisons; we pad them in `coerce_to` for use in e.g.
            // `apply_table_op_coercions`
            (DfValue::ByteArray(_), DfType::Binary(_) | DfType::VarBinary(_)) => {
                return Ok(self.clone())
            }
            (DfValue::Text(t), DfType::Binary(_) | DfType::VarBinary(_)) => {
                return Ok(DfValue::ByteArray(t.as_bytes().to_vec().into()))
            }
            (DfValue::TinyText(t), DfType::Binary(_) | DfType::VarBinary(_)) => {
                return Ok(DfValue::ByteArray(t.as_bytes().to_vec().into()))
            }
            // Keep an integer that doesn't fit the column's type as it is. It can't equal any value
            // of that type, and it sorts past all of them.
            (DfValue::Int(_) | DfValue::UnsignedInt(_), int_types!()) => {
                return Ok(self
                    .coerce_to(to_ty, &DfType::Unknown)
                    .unwrap_or_else(|_| self.clone()));
            }
            // MySQL and Postgres compare a string that's longer than the column's type without
            // truncating it, so 'abcd' doesn't match the varchar(3) value 'abc'. Do the same here.
            // Trailing spaces don't count toward a CHAR's length. A MySQL client binds a string
            // parameter as bytes, which are handled the same way.
            (
                DfValue::Text(_) | DfValue::TinyText(_) | DfValue::ByteArray(_),
                DfType::VarChar(len, collation) | DfType::Char(len, collation),
            ) => {
                let s = match self {
                    DfValue::ByteArray(bytes) => std::str::from_utf8(bytes).ok(),
                    _ => self.as_str(),
                };
                if let Some(s) = s {
                    let counted = match to_ty {
                        DfType::Char(..) => s.trim_end_matches(' '),
                        _ => s,
                    };
                    if counted.chars().count() > *len as usize {
                        return Ok(DfValue::from_str_and_collation(s, *collation));
                    }
                }
            }
            _ => {}
        }
        self.coerce_to(to_ty, &DfType::Unknown)
    }

    /// Mutates the given DfType value to match its underlying database representation for the
    /// given column schema.
    pub fn maybe_coerce_for_table_op(&mut self, col_ty: &DfType) -> ReadySetResult<()> {
        if col_ty.is_enum() {
            *self = self
                .coerce_to(col_ty, &DfType::Unknown)
                // There shouldn't be any cases where this coerce_to call returns an error, but if
                // it does then a value of 0 is generally a safe bet for enum values that don't
                // trigger the happy path:
                .unwrap_or(DfValue::Int(0));
        } else if (col_ty.is_array() && col_ty.innermost_array_type().is_enum())
            // The WAL delivers arrays of extension text types (e.g. `citext[]`) as raw text
            || (col_ty.is_array()
                && self.is_byte_array()
                && col_ty.innermost_array_type().is_any_text())
            || (col_ty.is_any_text() && col_ty.collation() != self.collation())
        {
            *self = self.coerce_to(col_ty, &DfType::Unknown)?;
        }

        Ok(())
    }
    /// Applies the given default value if the DfValue is Default
    pub fn maybe_apply_default(&mut self, defaults: &[DfValue], idx: usize) {
        if self.is_default() && idx < defaults.len() {
            *self = defaults[idx].clone();
        }
    }

    /// If `self` represents any integer value, returns the integer.
    ///
    /// The returned integer is in the range of [`i64::MIN`] through [`u64::MAX`].
    #[inline]
    pub fn as_int(&self) -> Option<i128> {
        match *self {
            Self::Int(i) => Some(i.into()),
            Self::UnsignedInt(i) => Some(i.into()),
            _ => None,
        }
    }

    /// If `self` represents a string value, returns a reference to that string, otherwise returns
    /// `None`.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            DfValue::Text(t) => Some(t.as_str()),
            DfValue::TinyText(t) => Some(t.as_str()),
            _ => None,
        }
    }

    /// If `self` represents a string value, returns a tuple of a reference to that string value and
    /// the [`Collation`], otherwise returns `None`
    pub fn as_str_and_collation(&self) -> Option<(&str, Collation)> {
        match self {
            DfValue::Text(t) => Some((t.as_str(), t.collation())),
            DfValue::TinyText(t) => Some((t.as_str(), t.collation())),
            _ => None,
        }
    }

    /// If `self` is [`DfValue::Array`], return a reference to the underlying [`Array`], otherwise
    /// return a [`ReadySetError::DfValueConversionError`] for all other [`DfValue`] variants.
    pub fn as_array(&self) -> ReadySetResult<&Array> {
        match self {
            DfValue::Array(array) => Ok(array),
            _ => Err(ReadySetError::DfValueConversionError {
                src_type: match self.sql_type() {
                    Some(ty) => ty.display(readyset_sql::Dialect::MySQL).to_string(),
                    None => "Null".to_string(),
                },
                target_type: "Array".to_string(),
                details: "".to_string(),
            }),
        }
    }

    /// If `self` is [`DfValue::Text`], [`DfValue::TinyText`] or [`DfValue::ByteArray`], return a
    /// reference to the underlying [`Array`], otherwise return a
    /// [`ReadySetError::DfValueConversionError`] for all other [`DfValue`] variants.
    pub fn as_bytes(&self) -> ReadySetResult<&[u8]> {
        match self {
            DfValue::Text(text) => Ok(text.as_bytes()),
            DfValue::TinyText(text) => Ok(text.as_bytes()),
            DfValue::ByteArray(bytes) => Ok(bytes.as_ref()),
            _ => Err(ReadySetError::DfValueConversionError {
                src_type: match self.sql_type() {
                    Some(ty) => ty.display(readyset_sql::Dialect::MySQL).to_string(),
                    None => "Null".to_string(),
                },
                target_type: "ByteArray".to_string(),
                details: "".to_string(),
            }),
        }
    }

    /// Transform this [`DfValue`] in preparation for being serialized to disk as part of an index.
    ///
    /// This function has the property that if `d1 == d2`, then
    /// `serialize(d1.transform_for_serialized_key()) ==
    /// serialize(d2.transform_for_serialized_key())`, which is not necessarily the case for eg
    /// `serialize(d1) == serialize(d2)`.
    #[inline]
    pub fn transform_for_serialized_key(&self) -> Cow<'_, Self> {
        match self {
            DfValue::Text(t) => Cow::Owned(t.collation().key(t.as_str()).into_vec().into()),
            DfValue::TinyText(t) => Cow::Owned(t.collation().key(t.as_str()).into_vec().into()),
            DfValue::Float(f) => Cow::Owned((*f as f64).try_into().unwrap()),
            DfValue::TimestampTz(ts) => Cow::Owned(DfValue::TimestampTz(ts.normalize_for_key())),
            _ => Cow::Borrowed(self),
        }
    }

    /// Returns Some(&self) if self is not [`DfValue::None`]
    ///
    /// # Examples
    ///
    /// ```
    /// use readyset_data::DfValue;
    ///
    /// assert_eq!(DfValue::Int(12).non_null(), Some(&DfValue::Int(12)));
    /// assert_eq!(DfValue::None.non_null(), None);
    /// ```
    pub fn non_null(&self) -> Option<&Self> {
        if self.is_none() {
            None
        } else {
            Some(self)
        }
    }

    /// Returns Some(self) if self is not [`DfValue::None`]
    ///
    /// # Examples
    ///
    /// ```
    /// use readyset_data::DfValue;
    ///
    /// assert_eq!(DfValue::Int(12).into_non_null(), Some(DfValue::Int(12)));
    /// assert_eq!(DfValue::None.into_non_null(), None);
    /// ```
    pub fn into_non_null(self) -> Option<Self> {
        if self.is_none() {
            None
        } else {
            Some(self)
        }
    }

    /// Attempts to convert self to a str and parse as JSON, returning a [`serde_json::Value`]
    /// wrapped in [`ReadySetResult`].
    ///
    /// # Examples
    ///
    /// ```
    /// use readyset_data::DfValue;
    ///
    /// assert_eq!(
    ///     DfValue::from("[1, 2, 3]").to_json(),
    ///     Ok(vec![1, 2, 3].into())
    /// );
    /// assert!(DfValue::from("🤯").to_json().is_err()); // Not a valid JSON string
    /// ```
    pub fn to_json(&self) -> ReadySetResult<JsonValue> {
        let json_str = <&str>::try_from(self)?;
        serde_json::from_str(json_str).map_err(|e| {
            invalid_query_err!(
                "Could not convert value to JSON: {}. JSON error: {}",
                Sensitive(self),
                Sensitive(&e)
            )
        })
    }

    /// Return a "normalized" version of `self`, for use in serializing lookup keys to rocksdb.
    ///
    /// Normalization may lose data, but it will always be the case that `(x == y) ==
    /// (serialize(x.normalize()) == serialize(y.normalize()))`.
    #[inline]
    pub fn normalize(self) -> Self {
        match self {
            DfValue::Numeric(d) => DfValue::from(d.normalize()),
            _ => self,
        }
    }

    /// Returns an implicit default value for a column that is not null and has no default.
    /// MySQL has [implicit defaults], and in case you disable sql_mode STRICT_TRANS_TABLES
    /// it will let you either omit the columns that has no default and is defined as NOT NULL,
    /// or allow you to set it to DEFAULT.
    ///
    /// [implicit defaults]: https://dev.mysql.com/doc/refman/8.4/en/data-type-defaults.html
    ///
    /// # Parameters
    ///
    /// * `collation`: The collation of the column.
    /// * `dftype`: The type of the column.
    /// * `dialect`: The dialect of the database.
    ///
    /// # Returns
    ///
    /// The implicit default value for the column.
    pub fn implicit_default(collation: Collation, dftype: DfType, dialect: Dialect) -> Self {
        match dialect.engine() {
            SqlEngine::MySQL => {
                // Yay, MySQL has implicit defaults if you omit a column that is not null and has no default
                if matches!(dftype, DfType::Blob) {
                    return DfValue::ByteArray(vec![].into());
                } else if dftype.is_any_text() {
                    return match dftype {
                        // For char columns, we return a space repeated to the length of the column
                        DfType::Char(len, _) => {
                            DfValue::from_str_and_collation(&" ".repeat(len.into()), collation)
                        }
                        _ => DfValue::from_str_and_collation("", collation),
                    };
                } else if dftype.is_any_int() || dftype.is_bool() {
                    return DfValue::Int(0);
                } else if dftype.is_any_float() {
                    return DfValue::Float(0.0);
                } else if matches!(dftype, DfType::Numeric { .. }) {
                    return DfValue::Numeric(Arc::new(Decimal::new(0, 2)));
                } else if matches!(dftype, DfType::Bit { .. }) {
                    return DfValue::from_str_and_collation("\0", Collation::Utf8);
                } else if dftype.is_any_temporal() {
                    match dftype {
                        DfType::Timestamp { subsecond_digits }
                        | DfType::DateTime { subsecond_digits } => {
                            let mut dt = TimestampTz::zero();
                            dt.set_subsecond_digits(subsecond_digits as u8);
                            return DfValue::TimestampTz(dt);
                        }
                        DfType::Time { .. } => {
                            return DfValue::Time(MySqlTime::default());
                        }
                        DfType::Date => {
                            let mut dt = TimestampTz::zero();
                            dt.set_date_only();
                            return DfValue::TimestampTz(dt);
                        }
                        _ => {}
                    }
                } else if matches!(dftype, DfType::Enum { .. }) {
                    if let DfType::Enum { variants, .. } = dftype {
                        // Safety, I don't think this can happen
                        if variants.is_empty() {
                            return DfValue::from_str_and_collation("", collation);
                        }
                        return DfValue::from_str_and_collation(
                            variants[0].as_str(),
                            Collation::Utf8,
                        );
                    }
                } else if matches!(dftype, DfType::Json) {
                    return DfValue::from_str_and_collation("null", Collation::Utf8);
                } else if dftype.is_binary() {
                    match dftype {
                        DfType::Binary(len) => {
                            return DfValue::ByteArray(vec![0; len as usize].into());
                        }
                        _ => {
                            return DfValue::ByteArray(vec![0; 0].into());
                        }
                    }
                }
                DfValue::None
            }
            SqlEngine::PostgreSQL => DfValue::None,
        }
    }
}

impl PartialEq for DfValue {
    fn eq(&self, other: &DfValue) -> bool {
        match (self, other) {
            (&DfValue::Text(..), &DfValue::Text(..))
            | (&DfValue::TinyText(..), &DfValue::TinyText(..))
            | (&DfValue::Text(..), &DfValue::TinyText(..))
            | (&DfValue::TinyText(..), &DfValue::Text(..)) => self.cmp(other) == Ordering::Equal,
            (&DfValue::Text(..) | &DfValue::TinyText(..), DfValue::TimestampTz(dt)) => {
                // this unwrap should be safe because no error path in try_from for &str on Text or
                // TinyText
                #[allow(clippy::unwrap_used)]
                let a = <&str>::try_from(self).unwrap();
                let other_dt: Result<TimestampTz, _> = a.parse();
                other_dt.map(|other_dt| other_dt.eq(dt)).unwrap_or(false)
            }
            (&DfValue::Text(..) | &DfValue::TinyText(..), DfValue::Time(t)) => {
                // this unwrap should be safe because no error path in try_from for &str on Text or
                // TinyText
                #[allow(clippy::unwrap_used)]
                let a = <&str>::try_from(self).unwrap();
                a.parse()
                    .map(|other_t: MySqlTime| t.eq(&other_t))
                    .unwrap_or(false)
            }
            (&DfValue::Int(a), &DfValue::Int(b)) => a == b,
            (&DfValue::UnsignedInt(a), &DfValue::UnsignedInt(b)) => a == b,
            (&DfValue::UnsignedInt(..), &DfValue::Int(..))
            | (&DfValue::Int(..), &DfValue::UnsignedInt(..)) => {
                // this unwrap should be safe because no error path in try_from for i128 (&i128) on
                // Int and UnsignedInt
                #[allow(clippy::unwrap_used)]
                let a: i128 = <i128>::try_from(self).unwrap();
                // this unwrap should be safe because no error path in try_from for i128 (&i128) on
                // Int and UnsignedInt
                #[allow(clippy::unwrap_used)]
                let b: i128 = <i128>::try_from(other).unwrap();
                a == b
            }
            (&DfValue::Int(..), DfValue::Numeric(ref b))
            | (&DfValue::UnsignedInt(..), DfValue::Numeric(ref b)) => {
                // this unwrap should be safe because no error path in try_from for i128 (&i128) on
                // Int and UnsignedInt
                #[allow(clippy::unwrap_used)]
                let a: i128 = <i128>::try_from(self).unwrap();
                Decimal::from(a) == **b
            }
            (DfValue::Numeric(_), &DfValue::Int(..) | &DfValue::UnsignedInt(..)) => other == self,
            (&DfValue::Float(fa), &DfValue::Float(fb)) => {
                // We need to compare the *bit patterns* of the floats so that our Hash matches our
                // Eq
                fa.to_bits() == fb.to_bits()
            }
            (&DfValue::Float(fa), DfValue::Numeric(d)) => {
                // We need to compare the *bit patterns* of the floats so that our Hash matches our
                // Eq
                f32::try_from(d.as_ref())
                    .map(|df| fa.to_bits() == df.to_bits())
                    .unwrap_or(false)
            }
            (&DfValue::Double(fa), &DfValue::Double(fb)) => {
                // We need to compare the *bit patterns* of the floats so that our Hash matches our
                // Eq
                fa.to_bits() == fb.to_bits()
            }
            (&DfValue::Double(fa), &DfValue::Float(fb))
            | (&DfValue::Float(fb), &DfValue::Double(fa)) => {
                // We need to compare the *bit patterns* of the floats so that our Hash matches our
                // Eq
                fa.to_bits() == (fb as f64).to_bits()
            }
            (&DfValue::Double(fa), DfValue::Numeric(d)) => {
                // We need to compare the *bit patterns* of the floats so that our Hash matches our
                // Eq
                f64::try_from(d.as_ref())
                    .map(|df| fa.to_bits() == df.to_bits())
                    .unwrap_or(false)
            }
            (DfValue::Numeric(da), DfValue::Numeric(db)) => da == db,
            (&DfValue::Numeric(_), &DfValue::Float(_) | &DfValue::Double(_)) => other == self,
            (
                &DfValue::Time(_) | &DfValue::TimestampTz(_),
                &DfValue::Text(..) | &DfValue::TinyText(..),
            ) => other == self,
            (&DfValue::TimestampTz(tsa), &DfValue::TimestampTz(tsb)) => tsa == tsb,
            (DfValue::Time(ta), DfValue::Time(tb)) => ta == tb,
            (DfValue::ByteArray(array_a), DfValue::ByteArray(array_b)) => {
                array_a.as_ref() == array_b.as_ref()
            }
            (DfValue::BitVector(bits_a), DfValue::BitVector(bits_b)) => {
                bits_a.as_ref() == bits_b.as_ref()
            }
            (DfValue::Array(vs_a), DfValue::Array(vs_b)) => vs_a == vs_b,
            (DfValue::PassThrough(a), DfValue::PassThrough(b)) => a == b,
            (&DfValue::None, &DfValue::None) => true,
            (&DfValue::Default, &DfValue::Default) => true,
            (&DfValue::Max, &DfValue::Max) => true,
            _ => false,
        }
    }
}

impl PartialOrd for DfValue {
    fn partial_cmp(&self, other: &DfValue) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DfValue {
    fn cmp(&self, other: &DfValue) -> Ordering {
        match (self, other) {
            (&DfValue::Text(..), &DfValue::Text(..))
            | (&DfValue::TinyText(..), &DfValue::TinyText(..))
            | (&DfValue::Text(..), &DfValue::TinyText(..))
            | (&DfValue::TinyText(..), &DfValue::Text(..)) => {
                let collation = self.collation().unwrap();
                let a = <&str>::try_from(self).unwrap();
                let b = <&str>::try_from(other).unwrap();
                collation.compare(a, b)
            }
            (&DfValue::Text(..) | &DfValue::TinyText(..), DfValue::TimestampTz(other_dt)) => {
                // this unwrap should be safe because no error path in try_from for &str on Text or
                // TinyText
                #[allow(clippy::unwrap_used)]
                let a: &str = <&str>::try_from(self).unwrap();
                let dt: Result<TimestampTz, _> = a.parse();
                dt.map(|dt| dt.cmp(other_dt)).unwrap_or(Ordering::Greater)
            }
            (&DfValue::Text(..) | &DfValue::TinyText(..), DfValue::Time(other_t)) => {
                // this unwrap should be safe because no error path in try_from for &str on Text or
                // TinyText
                #[allow(clippy::unwrap_used)]
                let a = <&str>::try_from(self).unwrap().parse();
                a.map(|t: MySqlTime| t.cmp(other_t))
                    .unwrap_or(Ordering::Greater)
            }
            (
                &DfValue::Time(_) | &DfValue::TimestampTz(_),
                &DfValue::Text(..) | &DfValue::TinyText(..),
            ) => other.cmp(self).reverse(),
            (&DfValue::Int(a), &DfValue::Int(b)) => a.cmp(&b),
            (&DfValue::UnsignedInt(a), &DfValue::UnsignedInt(b)) => a.cmp(&b),
            (&DfValue::UnsignedInt(..), &DfValue::Int(..))
            | (&DfValue::Int(..), &DfValue::UnsignedInt(..)) => {
                // this unwrap should be safe because no error path in try_from for i128 (&i128) on
                // Int and UnsignedInt
                #[allow(clippy::unwrap_used)]
                let a: i128 = <i128>::try_from(self).unwrap();
                // this unwrap should be safe because no error path in try_from for i128 (&i128 on
                // Int and UnsignedInt
                #[allow(clippy::unwrap_used)]
                let b: i128 = <i128>::try_from(other).unwrap();
                a.cmp(&b)
            }
            (&DfValue::Float(fa), &DfValue::Float(fb)) => fa.total_cmp(&fb),
            (&DfValue::Double(fa), &DfValue::Double(fb)) => fa.total_cmp(&fb),
            (DfValue::Numeric(da), DfValue::Numeric(db)) => da.cmp(db),
            (&DfValue::Float(fa), &DfValue::Double(fb)) => (fa as f64).total_cmp(&fb),
            (&DfValue::Double(fa), &DfValue::Float(fb)) => fa.total_cmp(&(fb as f64)),
            (&DfValue::Float(fa), DfValue::Numeric(d)) => f32::try_from(d.as_ref())
                .as_ref()
                .map(|fb| fa.total_cmp(fb))
                .unwrap_or(Ordering::Greater),
            (&DfValue::Double(fa), DfValue::Numeric(d)) => f64::try_from(d.as_ref())
                .as_ref()
                .map(|fb| fa.total_cmp(fb))
                .unwrap_or(Ordering::Greater),
            (&DfValue::Numeric(_), &DfValue::Float(_) | &DfValue::Double(_)) => {
                other.cmp(self).reverse()
            }
            (DfValue::TimestampTz(tsa), DfValue::TimestampTz(tsb)) => tsa.cmp(tsb),
            (DfValue::Time(ta), DfValue::Time(tb)) => ta.cmp(tb),

            // Convert ints to f32 and cmp against Float.
            (&DfValue::Int(..), &DfValue::Float(b, ..))
            | (&DfValue::UnsignedInt(..), &DfValue::Float(b, ..)) => {
                // this unwrap should be safe because no error path in try_from for i128 (&i128) on
                // Int and UnsignedInt
                #[allow(clippy::unwrap_used)]
                let a = <i128>::try_from(self).unwrap();

                (a as f32).total_cmp(&b)
            }
            // Convert ints to double and cmp against Real.
            (&DfValue::Int(..), &DfValue::Double(b, ..))
            | (&DfValue::UnsignedInt(..), &DfValue::Double(b, ..)) => {
                // this unwrap should be safe because no error path in try_from for i128 (&i128) on
                // Int and UnsignedInt
                #[allow(clippy::unwrap_used)]
                let a: i128 = <i128>::try_from(self).unwrap();

                (a as f64).total_cmp(&b)
            }
            // Convert ints to f32 and cmp against Float.
            (&DfValue::Int(..), &DfValue::Numeric(ref b))
            | (&DfValue::UnsignedInt(..), &DfValue::Numeric(ref b)) => {
                // this unwrap should be safe because no error path in try_from for i128 (&i128) on
                // Int and UnsignedInt
                #[allow(clippy::unwrap_used)]
                let a: i128 = <i128>::try_from(self).unwrap();

                Decimal::from(a).cmp(b)
            }
            (&DfValue::Float(a, ..), &DfValue::Int(..))
            | (&DfValue::Float(a, ..), &DfValue::UnsignedInt(..)) => {
                // this unwrap should be safe because no error path in try_from for i128 (&i128)  on
                // Int and UnsignedInt
                #[allow(clippy::unwrap_used)]
                let b: i128 = <i128>::try_from(other).unwrap();

                a.total_cmp(&(b as f32))
            }
            (&DfValue::Double(a, ..), &DfValue::Int(..))
            | (&DfValue::Double(a, ..), &DfValue::UnsignedInt(..)) => {
                // this unwrap should be safe because no error path in try_from for i128 (&i128) on
                // Int and UnsignedInt
                #[allow(clippy::unwrap_used)]
                let b: i128 = <i128>::try_from(other).unwrap();

                a.total_cmp(&(b as f64))
            }
            (&DfValue::Numeric(_), &DfValue::Int(..))
            | (&DfValue::Numeric(_), &DfValue::UnsignedInt(..)) => other.cmp(self).reverse(),
            (DfValue::ByteArray(array_a), DfValue::ByteArray(array_b)) => array_a.cmp(array_b),
            (DfValue::BitVector(bits_a), DfValue::BitVector(bits_b)) => bits_a.cmp(bits_b),
            (DfValue::Array(vs_a), DfValue::Array(vs_b)) => vs_a.cmp(vs_b),
            (DfValue::PassThrough(a), DfValue::PassThrough(b)) => a.cmp(b),

            // for all other kinds of data types, just compare the variants in order
            (_, _) => DfValueKind::from(self).cmp(&DfValueKind::from(other)),
        }
    }
}

impl Hash for DfValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // The default derived hash function also hashes the variant tag, which turns out to be
        // rather expensive. This version could (but probably won't) have a higher rate of
        // collisions, but the decreased overhead is worth it.
        match *self {
            DfValue::None | DfValue::Default => {}
            DfValue::Max => 1i64.hash(state),
            DfValue::Int(n) => n.hash(state),
            DfValue::UnsignedInt(n) => n.hash(state),
            DfValue::Float(f) => (f as f64).to_bits().hash(state),
            DfValue::Double(f) => f.to_bits().hash(state),
            DfValue::Text(ref t) => t.collation_hash().hash(state),
            DfValue::TinyText(ref t) => t.collation_hash().hash(state),
            DfValue::TimestampTz(ts) => ts.hash(state),
            DfValue::Time(ref t) => t.hash(state),
            DfValue::ByteArray(ref array) => array.hash(state),
            DfValue::Numeric(ref d) => f64::try_from(d.as_ref())
                .unwrap_or(f64::NAN)
                .to_bits()
                .hash(state),
            DfValue::BitVector(ref bits) => bits.hash(state),
            DfValue::Array(ref vs) => vs.hash(state),
            DfValue::PassThrough(ref p) => p.hash(state),
        }
    }
}

impl<T> From<Option<T>> for DfValue
where
    DfValue: From<T>,
{
    fn from(opt: Option<T>) -> Self {
        match opt {
            Some(t) => DfValue::from(t),
            None => DfValue::None,
        }
    }
}

impl TryFrom<i128> for DfValue {
    type Error = ReadySetError;

    fn try_from(i: i128) -> Result<Self, Self::Error> {
        if let Ok(i) = i64::try_from(i) {
            Ok(i.into())
        } else if let Ok(i) = u64::try_from(i) {
            Ok(i.into())
        } else {
            Err(ReadySetError::DfValueConversionError {
                src_type: "i128".to_string(),
                target_type: "DfValue".to_string(),
                details: "unsupported".to_string(),
            })
        }
    }
}

macro_rules! signed_integer_into_value {
    ($int:ty) => {
        impl From<$int> for DfValue {
            #[inline]
            fn from(i: $int) -> Self {
                Self::Int(i as i64)
            }
        }
    };
    ($($int:ty),+) => {
        $(signed_integer_into_value!($int);)+
    };
}

macro_rules! unsigned_integer_into_value {
    ($int:ty) => {
        impl From<$int> for DfValue {
            #[inline]
            fn from(i: $int) -> Self {
                Self::UnsignedInt(i as u64)
            }
        }
    };
    ($($int:ty),+) => {
        $(unsigned_integer_into_value!($int);)+
    };
}

signed_integer_into_value!(isize, i64, i32, i16, i8);
unsigned_integer_into_value!(usize, u64, u32, u16, u8);

/// Normalizes NaN to a single bit pattern. PostgreSQL treats all NaNs as one value which compares
/// equal to itself, whereas [`DfValue`]'s `Eq` and `Hash` compare float bit patterns, so NaNs
/// originating from different operations would otherwise be unequal to each other.
#[inline]
pub(crate) fn canonicalize_nan_f32(f: f32) -> f32 {
    if f.is_nan() {
        f32::NAN
    } else {
        f
    }
}

/// See [`canonicalize_nan_f32`].
#[inline]
pub(crate) fn canonicalize_nan_f64(f: f64) -> f64 {
    if f.is_nan() {
        f64::NAN
    } else {
        f
    }
}

impl TryFrom<f32> for DfValue {
    type Error = ReadySetError;

    fn try_from(f: f32) -> Result<Self, Self::Error> {
        Ok(DfValue::Float(canonicalize_nan_f32(f)))
    }
}

impl TryFrom<f64> for DfValue {
    type Error = ReadySetError;

    fn try_from(f: f64) -> Result<Self, Self::Error> {
        Ok(DfValue::Double(canonicalize_nan_f64(f)))
    }
}

impl From<Decimal> for DfValue {
    fn from(d: Decimal) -> Self {
        DfValue::Numeric(Arc::new(d))
    }
}

impl<'a> TryFrom<&'a DfValue> for Decimal {
    type Error = ReadySetError;

    fn try_from(dt: &'a DfValue) -> Result<Self, Self::Error> {
        match dt {
            DfValue::Int(i) => Ok(Decimal::from(*i)),
            DfValue::UnsignedInt(i) => Ok(Decimal::from(*i)),
            DfValue::Float(value) => Ok(Decimal::try_from(*value)?),
            DfValue::Double(value) => Ok(Decimal::try_from(*value)?),
            DfValue::Numeric(d) => Ok(d.as_ref().clone()),
            _ => Err(Self::Error::DfValueConversionError {
                src_type: "DfValue".to_string(),
                target_type: "Decimal".to_string(),
                details: "".to_string(),
            }),
        }
    }
}

/// Bit vectors are represented as [`BitVec`].
impl From<BitVec> for DfValue {
    fn from(b: BitVec) -> Self {
        DfValue::BitVector(Arc::new(b))
    }
}

impl<'a> TryFrom<&'a DfValue> for BitVec {
    type Error = ReadySetError;

    fn try_from(dt: &'a DfValue) -> Result<Self, Self::Error> {
        match dt {
            DfValue::BitVector(ref bits) => Ok(bits.as_ref().clone()),
            _ => Err(Self::Error::DfValueConversionError {
                src_type: "DfValue".to_string(),
                target_type: "Decimal".to_string(),
                details: "".to_string(),
            }),
        }
    }
}

/// Booleans are represented as `u32`s which are equal to either 0 or 1
impl From<bool> for DfValue {
    fn from(b: bool) -> Self {
        DfValue::from(b as u32)
    }
}

impl<'a> From<&'a DfValue> for DfValue {
    fn from(dt: &'a DfValue) -> Self {
        dt.clone()
    }
}

impl TryFromDialect<&Literal> for DfValue {
    fn try_from_dialect(
        value: &Literal,
        dialect: readyset_sql::Dialect,
    ) -> Result<Self, readyset_sql::AstConversionError> {
        match value {
            Literal::Null => Ok(DfValue::None),
            Literal::Boolean(b) => Ok(DfValue::from(*b)),
            Literal::Integer(i) => Ok((*i).into()),
            Literal::UnsignedInteger(i) => Ok((*i).into()),
            Literal::String(s) => Ok(DfValue::from_str_and_collation(
                s,
                Collation::default_for(dialect.into()),
            )),
            Literal::Number(s) => match dialect {
                readyset_sql::Dialect::PostgreSQL => Ok(DfValue::Numeric(Arc::new(
                    Decimal::from_str(s).map_err(|e| {
                        readyset_sql::failed_err!("Could not parse number literal as decimal: {e}")
                    })?,
                ))),
                // MySQL reads a number written with an exponent, like 2.5e0, as a DOUBLE, and any
                // other, like 2.5 or an integer too big for 64 bits, as an exact DECIMAL.
                readyset_sql::Dialect::MySQL if s.contains(['e', 'E']) => {
                    Ok(DfValue::Double(s.parse().map_err(|e| {
                        readyset_sql::failed_err!("Could not parse number literal as double: {e}")
                    })?))
                }
                readyset_sql::Dialect::MySQL => Ok(DfValue::Numeric(Arc::new(
                    Decimal::from_str(s).map_err(|e| {
                        readyset_sql::failed_err!("Could not parse number literal as decimal: {e}")
                    })?,
                ))),
            },
            Literal::Blob(b) => Ok(DfValue::from(b.to_vec())),
            Literal::ByteArray(b) => Ok(DfValue::ByteArray(Arc::new(b.clone()))),
            Literal::BitVector(b) => Ok(DfValue::from(b)),
            Literal::Placeholder(_) => {
                readyset_sql::failed!("Tried to convert a Placeholder literal to a DfValue")
            }
            // `Preserved` is a transient autoparam-exclusion marker that must be unwrapped inside
            // `auto_parameterize_query`. Reaching dataflow lowering means it leaked; fail loudly.
            Literal::Preserved(_) => {
                readyset_sql::failed!("Preserved literal escaped the rewrite pipeline")
            }
        }
    }
}

impl TryFromDialect<Literal> for DfValue {
    fn try_from_dialect(
        value: Literal,
        dialect: readyset_sql::Dialect,
    ) -> Result<Self, readyset_sql::AstConversionError> {
        (&value).try_into_dialect(dialect)
    }
}

impl TryFrom<DfValue> for Literal {
    type Error = ReadySetError;

    fn try_from(value: DfValue) -> Result<Self, Self::Error> {
        match value {
            DfValue::None => Ok(Literal::Null),
            DfValue::Int(i) => Ok(Literal::Integer(i)),
            DfValue::UnsignedInt(i) => Ok(Literal::Integer(i as _)),
            DfValue::Float(value) => Ok(Literal::Number(value.to_string())),
            DfValue::Double(value) => Ok(Literal::Number(value.to_string())),
            DfValue::Numeric(ref d) => Ok(Literal::Number(d.to_plain_string())),
            DfValue::Text(_) => Ok(Literal::String(String::try_from(value)?)),
            DfValue::TinyText(_) => Ok(Literal::String(String::try_from(value)?)),
            DfValue::TimestampTz(_) => Ok(Literal::String(String::try_from(
                value.coerce_to(&DfType::DEFAULT_TEXT, &DfType::Unknown)?,
            )?)),
            DfValue::Time(_) => Ok(Literal::String(String::try_from(
                value.coerce_to(&DfType::DEFAULT_TEXT, &DfType::Unknown)?,
            )?)),
            DfValue::ByteArray(ref array) => Ok(Literal::ByteArray(array.as_ref().clone())),
            DfValue::BitVector(ref bits) => Ok(Literal::BitVector(bits.as_ref().clone())),
            DfValue::Array(_) => internal!("Array has no representation as a literal"),
            DfValue::PassThrough(_) => internal!("PassThrough has no representation as a literal"),
            DfValue::Default => internal!("Default has no representation as a literal"),
            DfValue::Max => internal!("MAX has no representation as a literal"),
        }
    }
}

impl From<NaiveTime> for DfValue {
    fn from(t: NaiveTime) -> Self {
        DfValue::Time(t.into())
    }
}

impl From<MySqlTime> for DfValue {
    fn from(t: MySqlTime) -> Self {
        DfValue::Time(t)
    }
}

impl From<Vec<u8>> for DfValue {
    fn from(t: Vec<u8>) -> Self {
        DfValue::ByteArray(Arc::new(t))
    }
}

impl From<Date<NaiveDate>> for DfValue {
    fn from(dt: Date<NaiveDate>) -> Self {
        let mut ts = match dt {
            Date::Value(v) => return DfValue::TimestampTz(v.into()),
            Date::PosInfinity => TimestampTz::pos_infinity(),
            Date::NegInfinity => TimestampTz::neg_infinity(),
        };
        ts.set_date_only();
        DfValue::TimestampTz(ts)
    }
}

impl From<NaiveDate> for DfValue {
    fn from(dt: NaiveDate) -> Self {
        DfValue::TimestampTz(dt.into())
    }
}

impl From<Timestamp<NaiveDateTime>> for DfValue {
    fn from(dt: Timestamp<NaiveDateTime>) -> Self {
        match dt {
            Timestamp::Value(v) => DfValue::TimestampTz(v.into()),
            Timestamp::PosInfinity => DfValue::TimestampTz(TimestampTz::pos_infinity()),
            Timestamp::NegInfinity => DfValue::TimestampTz(TimestampTz::neg_infinity()),
        }
    }
}

impl From<Timestamp<DateTime<FixedOffset>>> for DfValue {
    fn from(dt: Timestamp<DateTime<FixedOffset>>) -> Self {
        match dt {
            Timestamp::Value(v) => DfValue::TimestampTz(v.into()),
            Timestamp::PosInfinity => DfValue::TimestampTz(TimestampTz::pos_infinity()),
            Timestamp::NegInfinity => DfValue::TimestampTz(TimestampTz::neg_infinity()),
        }
    }
}

impl From<NaiveDateTime> for DfValue {
    fn from(dt: NaiveDateTime) -> Self {
        DfValue::TimestampTz(dt.into())
    }
}

impl From<DateTime<FixedOffset>> for DfValue {
    fn from(dt: DateTime<FixedOffset>) -> Self {
        DfValue::TimestampTz(dt.into())
    }
}

impl From<&BitVec> for DfValue {
    fn from(value: &BitVec) -> Self {
        DfValue::BitVector(Arc::new(value.clone()))
    }
}

impl<'a> TryFrom<&'a DfValue> for NaiveDateTime {
    type Error = ReadySetError;

    fn try_from(data: &'a DfValue) -> Result<Self, Self::Error> {
        match *data {
            DfValue::TimestampTz(ref dt) => Ok(dt.to_chrono()?.naive_utc()),
            _ => Err(Self::Error::DfValueConversionError {
                src_type: "DfValue".to_string(),
                target_type: "NaiveDateTime".to_string(),
                details: "".to_string(),
            }),
        }
    }
}
impl<'a> TryFrom<&'a DfValue> for DateTime<FixedOffset> {
    type Error = ReadySetError;

    fn try_from(data: &'a DfValue) -> Result<Self, Self::Error> {
        match *data {
            DfValue::TimestampTz(dt) => dt.to_chrono(),
            _ => Err(Self::Error::DfValueConversionError {
                src_type: "DfValue".to_string(),
                target_type: "DateTime<FixedOffset>".to_string(),
                details: "".to_string(),
            }),
        }
    }
}

impl<'a> TryFrom<&'a DfValue> for NaiveDate {
    type Error = ReadySetError;

    fn try_from(data: &'a DfValue) -> Result<Self, Self::Error> {
        match *data {
            DfValue::TimestampTz(ref dt) => Ok(dt.to_chrono()?.naive_local().date()),
            _ => Err(Self::Error::DfValueConversionError {
                src_type: "DfValue".to_string(),
                target_type: "NaiveDate".to_string(),
                details: "".to_string(),
            }),
        }
    }
}

impl<'a> TryFrom<&'a DfValue> for MySqlTime {
    type Error = ReadySetError;

    fn try_from(data: &'a DfValue) -> Result<Self, Self::Error> {
        match *data {
            DfValue::Time(ref mysql_time) => Ok(*mysql_time),
            _ => Err(Self::Error::DfValueConversionError {
                src_type: "DfValue".to_string(),
                target_type: "MySqlTime".to_string(),
                details: "".to_string(),
            }),
        }
    }
}

impl<'a> TryFrom<&'a DfValue> for Vec<u8> {
    type Error = ReadySetError;

    fn try_from(data: &'a DfValue) -> Result<Self, Self::Error> {
        match *data {
            DfValue::Text(ref t) => Ok(t.as_bytes().to_vec()),
            DfValue::TinyText(ref tt) => Ok(tt.as_str().as_bytes().to_vec()),
            DfValue::ByteArray(ref array) => Ok(array.as_ref().clone()),
            _ => Err(Self::Error::DfValueConversionError {
                src_type: "DfValue".to_string(),
                target_type: "Vec<u8>".to_string(),
                details: "".to_string(),
            }),
        }
    }
}

impl<'a> TryFrom<&'a DfValue> for &'a str {
    type Error = ReadySetError;

    fn try_from(data: &'a DfValue) -> Result<Self, Self::Error> {
        data.as_str()
            .ok_or_else(|| ReadySetError::DfValueConversionError {
                src_type: match data.sql_type() {
                    Some(ty) => ty.display(readyset_sql::Dialect::MySQL).to_string(),
                    None => "Null".to_string(),
                },
                target_type: "&str".to_string(),
                details: "".to_string(),
            })
    }
}

impl TryFrom<DfValue> for Vec<u8> {
    type Error = ReadySetError;

    fn try_from(data: DfValue) -> Result<Self, Self::Error> {
        match data {
            DfValue::Text(t) => Ok(t.as_bytes().to_vec()),
            DfValue::TinyText(tt) => Ok(tt.as_str().as_bytes().to_vec()),
            DfValue::ByteArray(bytes) => Ok(bytes.as_ref().clone()),
            _ => Err(Self::Error::DfValueConversionError {
                src_type: match data.sql_type() {
                    Some(ty) => ty.display(readyset_sql::Dialect::MySQL).to_string(),
                    None => "Null".to_string(),
                },
                target_type: "&str".to_string(),
                details: "".to_string(),
            }),
        }
    }
}

/// Implements `TryFrom<&DfValue>` and `TryFrom<DfValue>` for an integer type using its
/// `TryFrom<i128>` implementation.
macro_rules! integer_try_from {
    ($int:ty) => {
        impl TryFrom<&DfValue> for $int {
            type Error = ReadySetError;

            fn try_from(data: &DfValue) -> Result<Self, Self::Error> {
                let error = |details: String| ReadySetError::DfValueConversionError {
                    src_type: "DfValue".to_owned(),
                    target_type: stringify!($int).to_owned(),
                    details,
                };

                data.as_int()
                    .ok_or_else(|| error("unsupported".to_owned()))
                    .and_then(|i| {
                        Self::try_from(i)
                            .map_err(|_| error(format!("out of bounds {}", Sensitive(&i))))
                    })
            }
        }

        impl TryFrom<DfValue> for $int {
            type Error = ReadySetError;

            #[inline]
            fn try_from(data: DfValue) -> Result<Self, Self::Error> {
                Self::try_from(&data)
            }
        }
    };
    ($($int:ty),+) => {
        $(integer_try_from!($int);)+
    };
}

integer_try_from!(usize, isize, u128, i128, u64, i64, u32, i32, u16, i16, u8, i8);

impl TryFrom<DfValue> for bool {
    type Error = ReadySetError;

    fn try_from(data: DfValue) -> Result<Self, Self::Error> {
        (&data).try_into()
    }
}

impl TryFrom<&DfValue> for bool {
    type Error = ReadySetError;

    fn try_from(data: &DfValue) -> Result<Self, Self::Error> {
        data.as_int()
            .map(|i| i != 0)
            .ok_or_else(|| ReadySetError::DfValueConversionError {
                src_type: "DfValue".to_owned(),
                target_type: "bool".to_owned(),
                details: "".to_owned(),
            })
    }
}

impl TryFrom<DfValue> for f32 {
    type Error = ReadySetError;

    fn try_from(data: DfValue) -> Result<Self, Self::Error> {
        <f32>::try_from(&data)
    }
}

impl TryFrom<&'_ DfValue> for f32 {
    type Error = ReadySetError;

    fn try_from(data: &'_ DfValue) -> Result<Self, Self::Error> {
        match *data {
            DfValue::Float(f) => Ok(f),
            DfValue::Double(f) => Ok(f as f32),
            DfValue::Numeric(ref d) => Ok(f32::try_from(d.as_ref())?),
            DfValue::UnsignedInt(i) => Ok(i as f32),
            DfValue::Int(i) => Ok(i as f32),
            _ => Err(Self::Error::DfValueConversionError {
                src_type: "DfValue".to_string(),
                target_type: "f32".to_string(),
                details: "".to_string(),
            }),
        }
    }
}

impl TryFrom<DfValue> for f64 {
    type Error = ReadySetError;

    fn try_from(data: DfValue) -> Result<Self, Self::Error> {
        <f64>::try_from(&data)
    }
}

impl TryFrom<&'_ DfValue> for f64 {
    type Error = ReadySetError;

    fn try_from(data: &'_ DfValue) -> Result<Self, Self::Error> {
        match *data {
            DfValue::Float(f) => Ok(f as f64),
            DfValue::Double(f) => Ok(f),
            DfValue::Numeric(ref d) => Ok(f64::try_from(d.as_ref())?),
            DfValue::UnsignedInt(i) => Ok(i as f64),
            DfValue::Int(i) => Ok(i as f64),
            _ => Err(Self::Error::DfValueConversionError {
                src_type: "DfValue".to_string(),
                target_type: "f64".to_string(),
                details: "".to_string(),
            }),
        }
    }
}

impl From<String> for DfValue {
    fn from(s: String) -> Self {
        DfValue::from(s.as_str())
    }
}

impl TryFrom<&'_ DfValue> for String {
    type Error = ReadySetError;

    fn try_from(dt: &DfValue) -> Result<Self, Self::Error> {
        let s: &str = <&str>::try_from(dt)?;
        Ok(s.into())
    }
}

impl TryFrom<DfValue> for String {
    type Error = ReadySetError;

    fn try_from(dt: DfValue) -> Result<Self, Self::Error> {
        String::try_from(&dt)
    }
}

impl<'a> From<&'a str> for DfValue {
    fn from(s: &'a str) -> Self {
        Self::from_str_and_collation(s, Collation::Utf8)
    }
}

impl From<Array> for DfValue {
    fn from(arr: Array) -> Self {
        Self::Array(Arc::new(arr))
    }
}

impl From<Vec<DfValue>> for DfValue {
    fn from(vs: Vec<DfValue>) -> Self {
        Self::from(Array::from(vs))
    }
}

impl From<JsonValue> for DfValue {
    fn from(value: JsonValue) -> Self {
        (&value).into()
    }
}

impl From<&JsonValue> for DfValue {
    fn from(value: &JsonValue) -> Self {
        match value {
            JsonValue::String(s) => s.clone().into(),
            JsonValue::Null => DfValue::None,
            JsonValue::Bool(true) => DfValue::UnsignedInt(1),
            JsonValue::Bool(false) => DfValue::UnsignedInt(0),
            JsonValue::Number(number) if number.is_i64() => DfValue::Int(number.as_i64().unwrap()),
            JsonValue::Number(number) if number.is_u64() => {
                DfValue::UnsignedInt(number.as_u64().unwrap())
            }
            JsonValue::Number(number) if number.is_f64() => {
                DfValue::Double(number.as_f64().unwrap())
            }
            JsonValue::Number(number) => DfValue::from(number.to_string()),
            // TODO: add DfValue::JSON
            JsonValue::Object(_) | JsonValue::Array(_) => DfValue::from(value.to_string()),
        }
    }
}

impl From<JsonObject> for DfValue {
    fn from(value: JsonObject) -> Self {
        (&value).into()
    }
}

impl From<&JsonObject> for DfValue {
    fn from(value: &JsonObject) -> Self {
        // This should not fail because `JsonValue` (of which `JsonObject` is a variant) should also
        // not fail conversion to `String`.
        #[allow(clippy::unwrap_used)]
        serde_json::to_string(value).unwrap().into()
    }
}

impl From<Vec<JsonValue>> for DfValue {
    fn from(value: Vec<JsonValue>) -> Self {
        value.as_slice().into()
    }
}

impl From<&[JsonValue]> for DfValue {
    fn from(value: &[JsonValue]) -> Self {
        // This should not fail because `JsonValue` (of which `Vec<JsonValue>` is a variant) should
        // also not fail conversion to `String`.
        #[allow(clippy::unwrap_used)]
        serde_json::to_string(value).unwrap().into()
    }
}

impl TryFrom<(Type, String)> for DfValue {
    type Error = ReadySetError;

    fn try_from((pgtype, s): (Type, String)) -> Result<Self, Self::Error> {
        DfValue::from_sql(&pgtype, s.as_bytes()).map_err(|e| {
            ReadySetError::DfValueConversionError {
                src_type: "(tokio_postgres::types::Type, String)".into(),
                target_type: "DfValue".into(),
                details: e.to_string(),
            }
        })
    }
}

impl TryFrom<mysql_common::value::Value> for DfValue {
    type Error = ReadySetError;

    fn try_from(v: mysql_common::value::Value) -> Result<Self, Self::Error> {
        DfValue::try_from(&v)
    }
}

impl TryFrom<&mysql_common::value::Value> for DfValue {
    type Error = ReadySetError;

    fn try_from(v: &mysql_common::value::Value) -> Result<Self, Self::Error> {
        use mysql_common::value::Value;

        match v {
            Value::NULL => Ok(DfValue::None),
            Value::Bytes(v) => Ok(DfValue::from(v.to_vec())),
            Value::Int(v) => Ok(DfValue::from(*v)),
            Value::UInt(v) => Ok(DfValue::from(*v)),
            Value::Float(v) => DfValue::try_from(*v),
            Value::Double(v) => DfValue::try_from(*v),
            Value::Date(year, month, day, hour, minutes, seconds, micros) => {
                Ok(DfValue::TimestampTz(TimestampTz::from_components(
                    *year, *month, *day, *hour, *minutes, *seconds, *micros,
                )))
            }
            Value::Time(neg, days, hours, minutes, seconds, microseconds) => {
                Ok(DfValue::Time(MySqlTime::from_hmsus(
                    !neg,
                    <u16>::try_from(*hours as u32 + days * 24u32).unwrap_or(u16::MAX),
                    *minutes,
                    *seconds,
                    (*microseconds).into(),
                )))
            }
        }
    }
}

impl ToSql for DfValue {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + 'static + Sync + Send>> {
        match (self, ty) {
            (Self::None | Self::Default | Self::Max, _) => None::<i8>.to_sql(ty, out),
            (Self::Int(x), &Type::CHAR) => i8::try_from(*x)?.to_sql(ty, out),
            (Self::UnsignedInt(x), &Type::CHAR) => i8::try_from(*x)?.to_sql(ty, out),
            (Self::Int(x), &Type::INT2) => (*x as i16).to_sql(ty, out),
            (Self::Int(x), &Type::INT4) => (*x as i32).to_sql(ty, out),
            (Self::Int(x), _) => x.to_sql(ty, out),
            (Self::UnsignedInt(x), &Type::BOOL) => (*x != 0).to_sql(ty, out),
            (
                Self::UnsignedInt(x),
                &Type::OID
                | &Type::REGCLASS
                | &Type::REGCOLLATION
                | &Type::REGCONFIG
                | &Type::REGDICTIONARY
                | &Type::REGNAMESPACE
                | &Type::REGOPER
                | &Type::REGOPERATOR
                | &Type::REGPROC
                | &Type::REGPROCEDURE
                | &Type::REGROLE
                | &Type::REGTYPE,
            ) => u32::try_from(*x)?.to_sql(ty, out),
            (Self::UnsignedInt(x), &Type::INT2) => (*x as i16).to_sql(ty, out),
            (Self::UnsignedInt(x), &Type::INT4) => (*x as i32).to_sql(ty, out),
            (Self::UnsignedInt(x), _) => (*x as i64).to_sql(ty, out),
            (Self::Float(x), _) => x.to_sql(ty, out),
            (Self::Double(x), _) => x.to_sql(ty, out),
            (Self::Numeric(d), _) => d.to_sql(ty, out),
            (Self::Text(_) | Self::TinyText(_), &Type::MACADDR) => {
                MacAddress::parse_str(<&str>::try_from(self).unwrap())
                    .map_err(|e| {
                        Box::<dyn Error + Send + Sync>::from(format!(
                            "Could not convert Text into a Mac Address: {e}"
                        ))
                    })
                    .and_then(|m| m.to_sql(ty, out))
            }
            (Self::Text(_) | Self::TinyText(_), &Type::INET) => <&str>::try_from(self)
                .unwrap()
                .parse::<IpInet>()
                .map_err(|e| {
                    Box::<dyn Error + Send + Sync>::from(format!(
                        "Could not convert Text into an IP Address: {e}"
                    ))
                })
                .and_then(|ip| ip.to_sql(ty, out)),
            (Self::Text(_) | Self::TinyText(_), &Type::CIDR) => <&str>::try_from(self)
                .unwrap()
                .parse::<IpCidr>()
                .map_err(|e| {
                    Box::<dyn Error + Send + Sync>::from(format!(
                        "Could not convert Text into a CIDR: {e}"
                    ))
                })
                .and_then(|cidr| cidr.to_sql(ty, out)),
            (Self::Text(_) | Self::TinyText(_), &Type::UUID) => {
                Uuid::parse_str(<&str>::try_from(self).unwrap())
                    .map_err(|e| {
                        Box::<dyn Error + Send + Sync>::from(format!(
                            "Could not convert Text into a UUID: {e}"
                        ))
                    })
                    .and_then(|m| m.to_sql(ty, out))
            }
            (Self::Text(_) | Self::TinyText(_), &Type::JSON | &Type::JSONB) => {
                serde_json::from_str::<serde_json::Value>(<&str>::try_from(self).unwrap())
                    .map_err(|e| {
                        Box::<dyn Error + Send + Sync>::from(format!(
                            "Could not convert Text into a JSON: {e}"
                        ))
                    })
                    .and_then(|v| v.to_sql(ty, out))
            }
            (Self::Text(_) | Self::TinyText(_), &Type::POINT) => {
                parse_point(<&str>::try_from(self)?)?.to_sql(ty, out)
            }
            (Self::Text(_) | Self::TinyText(_), &Type::BOX) => {
                parse_box(<&str>::try_from(self)?)?.to_sql(ty, out)
            }
            (Self::Text(_) | Self::TinyText(_), &Type::PATH) => {
                parse_path(<&str>::try_from(self)?)?.to_sql(ty, out)
            }
            (Self::Text(_) | Self::TinyText(_), &Type::INTERVAL) => {
                ToSql::to_sql(&parse_interval(<&str>::try_from(self)?)?, ty, out)
            }
            (Self::Text(_) | Self::TinyText(_), &Type::TS_VECTOR) => {
                tsvector_to_wire_bytes(<&str>::try_from(self)?, out)?;
                Ok(IsNull::No)
            }
            (Self::Text(_) | Self::TinyText(_), _) => {
                <&str>::try_from(self).unwrap().to_sql(ty, out)
            }
            (Self::TimestampTz(x), _) if x.is_zero() => Err(TimestampTz::zero_date_error().into()),
            (Self::TimestampTz(x), &Type::DATE) => {
                map_timestamp_to_date(x.to_chrono_or_infinity(), |dt| dt.naive_local().date())
                    .to_sql(ty, out)
            }
            (Self::TimestampTz(x), &Type::TIMESTAMP) => {
                map_timestamp(x.to_chrono_or_infinity(), |dt| dt.naive_local()).to_sql(ty, out)
            }
            (Self::TimestampTz(ref ts), _) => ts.to_chrono_or_infinity().to_sql(ty, out),
            (Self::Time(x), _) => NaiveTime::from(*x).to_sql(ty, out),
            (Self::ByteArray(ref array), _) => array.as_ref().to_sql(ty, out),
            (Self::BitVector(ref bits), _) => bits.as_ref().to_sql(ty, out),
            (Self::Array(ref array), _) => array.as_ref().to_sql(ty, out),
            (Self::PassThrough(p), _) => p.data.as_ref().to_sql(&p.ty, out),
        }
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    fn encode_format(&self, _ty: &Type) -> Format {
        match self {
            Self::PassThrough(p) if p.format == PassThroughFormat::Text => Format::Text,
            _ => Format::Binary,
        }
    }

    to_sql_checked!();
}

impl<'a> FromSql<'a> for DfValue {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        macro_rules! mk_from_sql {
            ($target:ty) => {
                DfValue::try_from(<$target>::from_sql(ty, raw)?).map_err(|e| {
                    format!(
                        "Could not convert Postgres type {} into a DfValue. Error: {}",
                        ty, e
                    )
                    .into()
                })
            };
        }
        match ty.kind() {
            Kind::Array(_) => mk_from_sql!(Array),
            Kind::Enum(_) => mk_from_sql!(&str),
            _ => match *ty {
                Type::BOOL => mk_from_sql!(bool),
                Type::CHAR => mk_from_sql!(i8),
                Type::INT2 => mk_from_sql!(i16),
                Type::INT4 => mk_from_sql!(i32),
                Type::INT8 => mk_from_sql!(i64),
                Type::OID
                | Type::REGCLASS
                | Type::REGCOLLATION
                | Type::REGCONFIG
                | Type::REGDICTIONARY
                | Type::REGNAMESPACE
                | Type::REGOPER
                | Type::REGOPERATOR
                | Type::REGPROC
                | Type::REGPROCEDURE
                | Type::REGROLE
                | Type::REGTYPE => mk_from_sql!(u32),
                Type::BPCHAR | Type::TEXT | Type::VARCHAR | Type::NAME => mk_from_sql!(&str),
                Type::FLOAT4 => mk_from_sql!(f32),
                Type::FLOAT8 => mk_from_sql!(f64),
                Type::DATE => mk_from_sql!(Date<NaiveDate>),
                Type::TIME => mk_from_sql!(NaiveTime),
                Type::BYTEA => mk_from_sql!(Vec<u8>),
                Type::NUMERIC => mk_from_sql!(Decimal),
                Type::TIMESTAMP => mk_from_sql!(Timestamp<NaiveDateTime>),
                Type::TIMESTAMPTZ => mk_from_sql!(Timestamp<DateTime<FixedOffset>>),
                Type::MACADDR => Ok(DfValue::from(
                    MacAddress::from_sql(ty, raw)?.to_string(MacAddressFormat::HexString),
                )),
                Type::INET => Ok(DfValue::from(IpInet::from_sql(ty, raw)?.to_string())),
                Type::CIDR => Ok(DfValue::from(format!("{:#}", IpCidr::from_sql(ty, raw)?))),
                Type::UUID => Ok(DfValue::from(Uuid::from_sql(ty, raw)?.to_string())),
                Type::JSON | Type::JSONB => {
                    let raw = match (ty, raw) {
                        (&Type::JSONB, []) => {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "Missing JSONB encoding version",
                            )
                            .into())
                        }
                        (&Type::JSONB, [1, ..]) => &raw[1..],
                        (&Type::JSONB, [..]) => {
                            return Err("Unsupported JSONB encoding version".into())
                        }
                        _ => raw,
                    };

                    // Deserializing/serializing deeply nested JSON data can hit serde_json's
                    // recursion limit, to protect against stack overflows. To circumvent this,
                    // serde_stacker is used instead of the recursion limit, to dynamically grow
                    // the stack as the limit is approached.
                    let value = {
                        let mut deserializer = serde_json::Deserializer::from_slice(raw);
                        deserializer.disable_recursion_limit();
                        let deserializer = serde_stacker::Deserializer::new(&mut deserializer);
                        serde_json::Value::deserialize(deserializer)?
                    };

                    let out = {
                        let mut out = Vec::new();
                        let mut serializer = serde_json::Serializer::new(&mut out);
                        let serializer = serde_stacker::Serializer::new(&mut serializer);
                        value.serialize(serializer)?;
                        String::from_utf8(out).unwrap()
                    };

                    // Iteratively drop the serde_json::Value's contents, to avoid stack
                    // overflows from recursion.
                    {
                        let mut stack = vec![value];
                        while let Some(value) = stack.pop() {
                            match value {
                                serde_json::Value::Array(array) => stack.extend(array),
                                serde_json::Value::Object(obj) => {
                                    stack.extend(obj.into_iter().map(|(_, value)| value))
                                }
                                _ => {}
                            };
                        }
                    }
                    Ok(DfValue::from(out))
                }
                Type::BIT | Type::VARBIT => mk_from_sql!(BitVec),
                Type::POINT => Ok(DfValue::from(format_point(Point::from_sql(ty, raw)?))),
                Type::BOX => Ok(DfValue::from(format_box(Rect::from_sql(ty, raw)?))),
                Type::PATH => Ok(DfValue::from(format_path(&PostgresPath::from_sql(
                    ty, raw,
                )?))),
                Type::INTERVAL => Ok(DfValue::from(format_interval(
                    &<Interval as FromSql>::from_sql(ty, raw)?,
                ))),
                Type::TS_VECTOR => Ok(DfValue::from_str_and_collation(
                    &tsvector_from_wire_bytes(raw)?,
                    Collation::Binary,
                )),
                ref ty if ty.name() == "citext" => Ok(DfValue::from_str_and_collation(
                    <&str>::from_sql(ty, raw)?,
                    Collation::Utf8Ci,
                )),
                // catch the postgis geometry types, and just pass through
                ref ty if ty.name() == "geometry" => mk_from_sql!(Vec<u8>),
                ref ty => Ok(DfValue::PassThrough(Arc::new(PassThrough {
                    ty: ty.clone(),
                    format: PassThroughFormat::Binary,
                    data: Box::from(raw),
                }))),
            },
        }
    }

    fn from_sql_null(_: &Type) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(DfValue::None)
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

impl TryFrom<DfValue> for mysql_common::value::Value {
    type Error = ReadySetError;

    fn try_from(dt: DfValue) -> Result<Self, Self::Error> {
        Self::try_from(&dt)
    }
}

impl TryFrom<&DfValue> for mysql_common::value::Value {
    type Error = ReadySetError;
    fn try_from(dt: &DfValue) -> Result<Self, Self::Error> {
        use mysql_common::value::Value;

        match dt {
            DfValue::None | DfValue::Default | DfValue::Max => Ok(Value::NULL),
            DfValue::Int(val) => Ok(Value::Int(*val)),
            DfValue::UnsignedInt(val) => Ok(Value::UInt(*val)),
            DfValue::Float(val) => Ok(Value::Float(*val)),
            DfValue::Double(val) => Ok(Value::Double(*val)),
            DfValue::Numeric(d) => Ok(Value::from(d.as_ref())),
            DfValue::Text(_) | DfValue::TinyText(_) => Ok(Value::Bytes(Vec::<u8>::try_from(dt)?)),
            DfValue::TimestampTz(val) if val.is_zero() => Ok(Value::Date(0, 0, 0, 0, 0, 0, 0)),
            DfValue::TimestampTz(val) => Ok(val.to_chrono()?.naive_utc().into()),
            DfValue::Time(val) => Ok(Value::Time(
                !val.is_positive(),
                (val.hour() / 24).into(),
                (val.hour() % 24) as _,
                val.minutes(),
                val.seconds(),
                val.microseconds(),
            )),
            DfValue::ByteArray(array) => Ok(Value::Bytes(array.as_ref().clone())),
            DfValue::PassThrough(_) => {
                internal!("DfValue::PassThrough to MySQL Value type is not implemented")
            }
            DfValue::BitVector(_) => internal!("MySQL does not support bit vector types"),
            DfValue::Array(_) => internal!("MySQL does not support array types"),
        }
    }
}

/// Rejects a non-finite result computed from finite operands, which both upstreams raise an
/// out-of-range error for. Operands that are already non-finite propagate, per IEEE 754.
///
/// Division by zero is not dialect-aware yet: Postgres errors, MySQL evaluates to NULL, and the
/// integer path already yields NULL through `checked_div`.
fn float_arithmetic_result_f32(a: f32, b: f32, result: f32) -> Result<DfValue, ReadySetError> {
    if a.is_finite() && b.is_finite() && !result.is_finite() {
        return Err(ReadySetError::DfValueConversionError {
            src_type: "f32".to_string(),
            target_type: "DfValue".to_string(),
            details: "arithmetic overflow".to_string(),
        });
    }
    DfValue::try_from(result)
}

/// See [`float_arithmetic_result_f32`].
fn float_arithmetic_result_f64(a: f64, b: f64, result: f64) -> Result<DfValue, ReadySetError> {
    if a.is_finite() && b.is_finite() && !result.is_finite() {
        return Err(ReadySetError::DfValueConversionError {
            src_type: "f64".to_string(),
            target_type: "DfValue".to_string(),
            details: "arithmetic overflow".to_string(),
        });
    }
    DfValue::try_from(result)
}

// Performs an arithmetic operation on two numeric DfValues,
// returning a new DfValue as the result.
//
// Note that Rust's builtin floating-point types do not panic on overflow or division by zero, so
// there are no checked_add/sub/mul/div methods for f32/f64, hence the need to pass in both $op and
// $checked_op to this macro.
macro_rules! arithmetic_operation (
    ($op:tt, $checked_op:ident, $first:ident, $second:ident) => (
        match ($first, $second) {
            (&DfValue::None, _) | (_, &DfValue::None) => DfValue::None,
            (&DfValue::Int(a), &DfValue::Int(b)) => a.$checked_op(b).into(),
            (&DfValue::UnsignedInt(a), &DfValue::UnsignedInt(b)) => a.$checked_op(b).into(),

            (&DfValue::UnsignedInt(a), &DfValue::Int(b)) => i128::from(a).$checked_op(i128::from(b)).map_or(Ok(DfValue::None), DfValue::try_from)?,
            (&DfValue::Int(a), &DfValue::UnsignedInt(b)) => i128::from(a).$checked_op(i128::from(b)).map_or(Ok(DfValue::None), DfValue::try_from)?,

            (first @ &DfValue::Int(..), second @ &DfValue::Float(..)) |
            (first @ &DfValue::UnsignedInt(..), second @ &DfValue::Float(..)) |
            (first @ &DfValue::Float(..), second @ &DfValue::Int(..)) |
            (first @ &DfValue::Float(..), second @ &DfValue::UnsignedInt(..)) |
            (first @ &DfValue::Float(..), second @ &DfValue::Float(..)) |
            (first @ &DfValue::Float(..), second @ &DfValue::Numeric(..)) => {
                let a: f32 = f32::try_from(first)?;
                let b: f32 = f32::try_from(second)?;
                float_arithmetic_result_f32(a, b, a $op b)?
            }

            (first @ &DfValue::Int(..), second @ &DfValue::Double(..)) |
            (first @ &DfValue::UnsignedInt(..), second @ &DfValue::Double(..)) |
            (first @ &DfValue::Double(..), second @ &DfValue::Int(..)) |
            (first @ &DfValue::Double(..), second @ &DfValue::UnsignedInt(..)) |
            (first @ &DfValue::Double(..), second @ &DfValue::Double(..)) |
            (first @ &DfValue::Double(..), second @ &DfValue::Float(..)) |
            (first @ &DfValue::Float(..), second @ &DfValue::Double(..)) |
            (first @ &DfValue::Double(..), second @ &DfValue::Numeric(..)) => {
                let a: f64 = f64::try_from(first)?;
                let b: f64 = f64::try_from(second)?;
                float_arithmetic_result_f64(a, b, a $op b)?
            }

            (first @ &DfValue::Int(..), second @ &DfValue::Numeric(..)) |
            (first @ &DfValue::UnsignedInt(..), second @ &DfValue::Numeric(..)) |
            (first @ &DfValue::Numeric(..), second @ &DfValue::Int(..)) |
            (first @ &DfValue::Numeric(..), second @ &DfValue::UnsignedInt(..)) |
            (first @ &DfValue::Numeric(..), second @ &DfValue::Numeric(..)) => {
                let a: Decimal = Decimal::try_from(first)
                    .map_err(|e| ReadySetError::DfValueConversionError {
                        src_type: "DfValue".to_string(),
                        target_type: "Decimal".to_string(),
                        details: e.to_string(),
                    })?;
                let b: Decimal = Decimal::try_from(second)
                    .map_err(|e| ReadySetError::DfValueConversionError {
                        src_type: "DfValue".to_string(),
                        target_type: "Decimal".to_string(),
                        details: e.to_string(),
                    })?;
                DfValue::from(a.$checked_op(&b))
            }
            (first @ &DfValue::Numeric(..), second @ &DfValue::Float(..)) => {
                let a: Decimal = Decimal::try_from(first)
                    .map_err(|e| ReadySetError::DfValueConversionError {
                        src_type: "DfValue".to_string(),
                        target_type: "Decimal".to_string(),
                        details: e.to_string(),
                    })?;
                let b: Decimal = f32::try_from(second)
                    .and_then(|f| Decimal::try_from(f).map_err(Into::into))?;
                DfValue::from(a.$checked_op(&b))
            }
            (first @ &DfValue::Numeric(..), second @ &DfValue::Double(..)) => {
                let a: Decimal = Decimal::try_from(first)
                    .map_err(|e| ReadySetError::DfValueConversionError {
                        src_type: "DfValue".to_string(),
                        target_type: "Decimal".to_string(),
                        details: e.to_string(),
                    })?;

                let b: Decimal = f64::try_from(second)
                    .and_then(|f| Decimal::try_from(f).map_err(Into::into))?;
                DfValue::from(a.$checked_op(&b))
            }


            (first, second) => return Err(invalid_query_err!(
                "can't {} a {:?} and {:?}",
                stringify!($op),
                DfValueKind::from(first),
                DfValueKind::from(second),
            )),
        }
    );
);

impl<'a> Add<&'a DfValue> for &'_ DfValue {
    type Output = ReadySetResult<DfValue>;

    fn add(self, other: &'a DfValue) -> Self::Output {
        Ok(arithmetic_operation!(+, checked_add, self, other))
    }
}

impl<'a> Sub<&'a DfValue> for &'_ DfValue {
    type Output = ReadySetResult<DfValue>;

    fn sub(self, other: &'a DfValue) -> Self::Output {
        Ok(arithmetic_operation!(-, checked_sub, self, other))
    }
}

impl<'a> Mul<&'a DfValue> for &'_ DfValue {
    type Output = ReadySetResult<DfValue>;

    fn mul(self, other: &'a DfValue) -> Self::Output {
        Ok(arithmetic_operation!(*, checked_mul, self, other))
    }
}

impl<'a> Div<&'a DfValue> for &'_ DfValue {
    type Output = ReadySetResult<DfValue>;

    fn div(self, other: &'a DfValue) -> Self::Output {
        Ok(arithmetic_operation!(/, checked_div, self, other))
    }
}

impl<'a> Rem<&'a DfValue> for &'_ DfValue {
    type Output = ReadySetResult<DfValue>;

    fn rem(self, other: &'a DfValue) -> Self::Output {
        Ok(arithmetic_operation!(%, checked_rem, self, other))
    }
}

impl Arbitrary for DfValue {
    type Parameters = Option<DfValueKind>;
    type Strategy = proptest::strategy::BoxedStrategy<DfValue>;

    fn arbitrary_with(opt_kind: Self::Parameters) -> Self::Strategy {
        use proptest::prelude::*;
        match opt_kind {
            Some(DfValueKind::None) => Just(DfValue::None).boxed(),
            Some(DfValueKind::Default) => Just(DfValue::Default).boxed(),
            Some(DfValueKind::Max) => Just(DfValue::Max).boxed(),
            Some(DfValueKind::Int) => any::<i64>().prop_map(DfValue::Int).boxed(),
            Some(DfValueKind::UnsignedInt) => any::<u64>().prop_map(DfValue::UnsignedInt).boxed(),
            Some(DfValueKind::Float) => any::<f32>().prop_map(DfValue::Float).boxed(),
            Some(DfValueKind::Double) => any::<f64>().prop_map(DfValue::Double).boxed(),
            Some(DfValueKind::Text | DfValueKind::TinyText) => any::<String>()
                .prop_map(|s| DfValue::from(s.replace('\0', "")))
                .boxed(),
            Some(DfValueKind::TimestampTz) => any::<crate::TimestampTz>()
                .prop_map(DfValue::TimestampTz)
                .boxed(),
            Some(DfValueKind::Time) => arbitrary_duration()
                .prop_map(MySqlTime::new)
                .prop_map(DfValue::Time)
                .boxed(),
            Some(DfValueKind::ByteArray) => any::<Vec<u8>>()
                .prop_map(|b| DfValue::ByteArray(Arc::new(b)))
                .boxed(),
            Some(DfValueKind::Numeric) => arbitrary_decimal(65, 30).prop_map(DfValue::from).boxed(),
            Some(DfValueKind::BitVector) => any::<Vec<u8>>()
                .prop_map(|bs| DfValue::BitVector(Arc::new(BitVec::from_bytes(&bs))))
                .boxed(),
            Some(DfValueKind::Array) => any::<Array>().prop_map(DfValue::from).boxed(),
            Some(DfValueKind::PassThrough) => any::<(u32, Vec<u8>)>()
                .prop_map(|(oid, data)| {
                    DfValue::PassThrough(Arc::new(PassThrough {
                        ty: Type::new(
                            "Test Type".to_string(),
                            oid,
                            Kind::Simple,
                            "Test Schema".to_string(),
                        ),
                        format: PassThroughFormat::Binary,
                        data: data.into_boxed_slice(),
                    }))
                })
                .boxed(),
            None => prop_oneof![
                Just(DfValue::None),
                Just(DfValue::Default),
                Just(DfValue::Max),
                any::<i64>().prop_map(DfValue::Int),
                any::<u64>().prop_map(DfValue::UnsignedInt),
                any::<f32>().prop_map(DfValue::Float),
                any::<f64>().prop_map(DfValue::Double),
                any::<String>().prop_map(|s| DfValue::from(s.replace('\0', ""))),
                any::<crate::TimestampTz>().prop_map(DfValue::TimestampTz),
                arbitrary_duration()
                    .prop_map(MySqlTime::new)
                    .prop_map(DfValue::Time),
                any::<Vec<u8>>().prop_map(|b| DfValue::ByteArray(Arc::new(b))),
                arbitrary_decimal(65, 30).prop_map(DfValue::from),
                any::<Array>().prop_map(DfValue::from)
            ]
            .boxed(),
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use proptest::prelude::*;
    use readyset_util::{eq_laws, hash_laws, ord_laws};
    use test_strategy::proptest;
    use test_utils::tags;

    use super::*;

    #[test]
    fn is_identical_distinguishes_collation_equal_text() {
        let ci = |s| DfValue::from_str_and_collation(s, Collation::Utf8Ci);
        assert_eq!(ci("abc"), ci("ABC"));
        assert!(!ci("abc").is_identical(&ci("ABC")));
        assert!(ci("abc").is_identical(&ci("abc")));
        let long = "x".repeat(64);
        assert!(!DfValue::from_str_and_collation(&long, Collation::Utf8Ci)
            .is_identical(&DfValue::from_str_and_collation(&long, Collation::Utf8)));
        let arr = |s| DfValue::from(vec![ci(s)]);
        assert!(!arr("abc").is_identical(&arr("ABC")));
        assert!(arr("abc").is_identical(&arr("abc")));
        assert!(DfValue::Int(1).is_identical(&DfValue::Int(1)));
        assert!(!DfValue::Int(1).is_identical(&DfValue::Int(2)));
    }

    /// Values of different kinds are never identical, even where SQL compares them equal, while
    /// one kind's variants can hold the same value.
    #[test]
    fn is_identical_requires_the_same_kind() {
        let one = DfValue::from(Decimal::new(1, 0));
        for (a, b) in [(DfValue::Int(1), one.clone()), (DfValue::Double(1.0), one)] {
            assert_eq!(a, b);
            assert!(!a.is_identical(&b), "{a:?} {b:?}");
            assert!(!b.is_identical(&a), "{b:?} {a:?}");
        }
        assert!(!DfValue::None.is_identical(&DfValue::Default));
        for (a, b) in [
            (DfValue::Int(1), DfValue::UnsignedInt(1)),
            (DfValue::Float(1.5), DfValue::Double(1.5)),
            (DfValue::None, DfValue::None),
        ] {
            assert!(a.is_identical(&b), "{a:?} {b:?}");
        }
    }

    #[test]
    fn hash_row_tells_null_positions_apart() {
        let one = || DfValue::Int(1);
        for (a, b) in [
            (vec![one(), DfValue::None], vec![DfValue::None, one()]),
            (vec![DfValue::None], vec![DfValue::Default]),
            (vec![DfValue::None, one()], vec![one()]),
        ] {
            assert_ne!(a, b);
            assert_ne!(hash_row(&a), hash_row(&b), "{a:?} {b:?}");
        }
    }

    #[test]
    fn hash_exact_follows_eq() {
        let h = |v: &DfValue| {
            let mut hasher = DefaultHasher::new();
            v.hash_exact(&mut hasher);
            hasher.finish()
        };
        let ci = |s| DfValue::from_str_and_collation(s, Collation::Utf8AiCi);
        let cs = |s| DfValue::from_str_and_collation(s, Collation::Utf8);
        let dec = |mantissa, scale| DfValue::from(Decimal::new(mantissa, scale));
        let arr = |s| DfValue::from(vec![ci(s)]);
        for (a, b) in [
            (ci("abc"), ci("ABC")),
            (dec(10, 1), dec(100, 2)),
            (dec(0, 0), dec(0, 3)),
            (dec(10, -1), dec(1, -2)),
            (arr("abc"), arr("ABC")),
        ] {
            assert_eq!(a, b);
            assert_eq!(h(&a), h(&b), "{a:?} {b:?}");
        }
        for (a, b) in [(cs("abc"), cs("ABC")), (dec(10, 1), dec(11, 1))] {
            assert_ne!(a, b);
            assert_ne!(h(&a), h(&b), "{a:?} {b:?}");
        }
    }

    #[test]
    fn hash_exact_distinguishes_integer_sign_and_max() {
        let h = |v: DfValue| {
            let mut hasher = DefaultHasher::new();
            v.hash_exact(&mut hasher);
            hasher.finish()
        };
        assert_ne!(h(DfValue::Int(-1)), h(DfValue::UnsignedInt(u64::MAX)));
        assert_ne!(h(DfValue::Int(1)), h(DfValue::Max));
        assert_eq!(h(DfValue::Int(1)), h(DfValue::UnsignedInt(1)));
    }

    #[test]
    fn hash_exact_distinguishes_numeric_arrays_beyond_float_range() {
        let h = |v: &DfValue| {
            let mut hasher = DefaultHasher::new();
            v.hash_exact(&mut hasher);
            hasher.finish()
        };
        let array = |mantissa| DfValue::from(vec![DfValue::from(Decimal::new(mantissa, -400))]);
        let (a, b) = (array(1), array(2));
        assert_ne!(a, b);
        assert_ne!(h(&a), h(&b));
    }

    #[test]
    fn hash_row_distinguishes_large_decimals() {
        let [a, b] = [9_007_199_254_740_992, 9_007_199_254_740_993]
            .map(|value| [DfValue::from(Decimal::new(value, 0))]);
        assert_ne!(a, b);
        assert_ne!(hash_row(&a), hash_row(&b));
    }

    #[test]
    fn is_identical_distinguishes_numeric_scale() {
        let dec = |mantissa, scale| DfValue::from(Decimal::new(mantissa, scale));
        assert_eq!(dec(10, 1), dec(100, 2));
        assert!(!dec(10, 1).is_identical(&dec(100, 2)));
        assert!(dec(10, 1).is_identical(&dec(10, 1)));
        assert!(!dec(10, 1).is_identical(&dec(20, 1)));
    }

    #[test]
    fn test_size_and_alignment() {
        assert_eq!(std::mem::size_of::<DfValue>(), 24);

        let timestamp_tz = DfValue::from(
            FixedOffset::west_opt(18_000)
                .unwrap()
                .from_utc_datetime(&DateTime::from_timestamp(0, 42_000_000).unwrap().naive_utc()),
        );

        match &timestamp_tz {
            DfValue::TimestampTz(ts) => {
                // Make sure datetime is properly aligned to 4 bytes within embedded timestamptz
                assert!(std::mem::align_of::<chrono::NaiveDateTime>() <= 4);
                let ts_ptr = std::ptr::addr_of!(ts.inner) as usize;
                assert_eq!(ts_ptr & 0x3, 0);
            }
            _ => panic!(),
        }
    }

    fn non_numeric() -> impl Strategy<Value = DfValue> {
        any::<DfValue>().prop_filter("Numeric DfValue", |dt| match dt {
            DfValue::Numeric(_) => false,
            DfValue::Array(arr) => !arr.values().any(|v| matches!(v, DfValue::Numeric(_))),
            _ => true,
        })
    }

    #[test]
    fn is_truthy_nonzero_values() {
        let cases = vec![
            DfValue::Int(1),
            DfValue::UnsignedInt(1),
            DfValue::Float(1.0),
            DfValue::Double(1.0),
            DfValue::from("hello"),
            DfValue::TinyText(TinyText::from_arr(b"hi")),
            DfValue::TimestampTz("2024-01-01 00:00:01".parse().unwrap()),
            DfValue::Time(MySqlTime::from_microseconds(1_000_000)),
            DfValue::ByteArray(Arc::new(vec![1])),
            DfValue::Numeric(Arc::new(Decimal::new(1, 0))),
            DfValue::BitVector(Arc::new(BitVec::from_elem(1, true))),
            DfValue::from(vec![DfValue::Int(1)]),
            DfValue::PassThrough(Arc::new(PassThrough {
                ty: Type::BOOL,
                format: PassThroughFormat::Binary,
                data: vec![1].into(),
            })),
        ];
        for val in &cases {
            assert!(val.is_truthy(), "{val:?} should be truthy");
        }
    }

    #[test]
    fn is_truthy_falsy_values() {
        let cases = vec![
            DfValue::None,
            DfValue::Default,
            DfValue::Max,
            DfValue::Int(0),
            DfValue::UnsignedInt(0),
            DfValue::Float(0.0),
            DfValue::Double(0.0),
            DfValue::from(""),
            DfValue::TinyText(TinyText::from_arr(b"")),
            DfValue::TimestampTz(TimestampTz::zero()),
            DfValue::Time(MySqlTime::from_microseconds(0)),
            DfValue::ByteArray(Arc::new(vec![])),
            DfValue::Numeric(Arc::new(Decimal::new(0, 0))),
            DfValue::BitVector(Arc::new(BitVec::new())),
        ];
        for val in &cases {
            assert!(!val.is_truthy(), "{val:?} should be falsy");
        }
    }

    eq_laws!(DfValue);
    hash_laws!(DfValue);
    ord_laws!(
        // [note: mixed-type-comparisons]
        // The comparison semantics between Numeric and the other numeric types (floats, integers)
        // isn't well-defined, so we skip that in our ord tests.
        //
        // This would be a problem, except that in the main place where having a proper ordering
        // relation actually matters (persisted base table state) we only store homogeneously-typed
        // values. If that becomes *not* the case for whatever reason, we need to figure out how to
        // fix this.
        #[strategy(non_numeric())]
        DfValue
    );

    // ---------------------------------------------------------------
    // REA-6355: Float-vs-Double eq/cmp consistency
    // ---------------------------------------------------------------

    /// Proptest specifically targeting mixed Float/Double pairs, which are the
    /// combination that triggered the original inconsistency between PartialEq
    /// (widening f32→f64) and Ord (formerly narrowing f64→f32).
    #[tags(no_retry)]
    #[proptest]
    fn float_double_eq_consistent_with_cmp(a: f32, b: f64) {
        let va = DfValue::Float(a);
        let vb = DfValue::Double(b);
        assert_eq!(
            va == vb,
            va.cmp(&vb) == std::cmp::Ordering::Equal,
            "eq/cmp inconsistency: Float({a:?}) vs Double({b:?})"
        );
    }

    /// The reverse direction: Double first, Float second.
    #[tags(no_retry)]
    #[proptest]
    fn double_float_eq_consistent_with_cmp(a: f64, b: f32) {
        let va = DfValue::Double(a);
        let vb = DfValue::Float(b);
        assert_eq!(
            va == vb,
            va.cmp(&vb) == std::cmp::Ordering::Equal,
            "eq/cmp inconsistency: Double({a:?}) vs Float({b:?})"
        );
    }

    /// Targeted unit tests for Float/Double edge cases that are easy to get
    /// wrong with lossy conversions.
    #[test]
    fn float_double_cmp_eq_edge_cases() {
        use std::cmp::Ordering;

        // --- Values outside f32 range collapse under narrowing ---
        // A tiny f64 that underflows to f32 -0.0; must NOT equal Float(-0.0).
        let tiny = DfValue::Double(-4.0642577861281973e-234);
        let neg_zero_f = DfValue::Float(-0.0);
        assert_ne!(tiny, neg_zero_f);
        assert_ne!(tiny.cmp(&neg_zero_f), Ordering::Equal);

        // Large f64 beyond f32 MAX; must NOT equal Float(f32::INFINITY).
        let big = DfValue::Double(1.0e300);
        let inf_f = DfValue::Float(f32::INFINITY);
        assert_ne!(big, inf_f);
        assert_ne!(big.cmp(&inf_f), Ordering::Equal);

        // --- Positive vs negative zero ---
        // f64(+0.0) and f32(-0.0): bit patterns differ, so not equal.
        let pos_zero_d = DfValue::Double(0.0);
        let neg_zero_f2 = DfValue::Float(-0.0_f32);
        assert_ne!(pos_zero_d, neg_zero_f2);
        assert_ne!(pos_zero_d.cmp(&neg_zero_f2), Ordering::Equal);

        // Same sign zeros: should be equal.
        let pos_zero_f = DfValue::Float(0.0);
        assert_eq!(pos_zero_d, DfValue::Double(0.0));
        assert_eq!(pos_zero_f, DfValue::Float(0.0));
        assert_eq!(
            DfValue::Float(0.0).cmp(&DfValue::Double(0.0)),
            Ordering::Equal
        );

        // --- NaN handling ---
        let nan_f = DfValue::Float(f32::NAN);
        let nan_d = DfValue::Double(f64::NAN);
        // NaN bit patterns should be consistent between eq and cmp.
        assert_eq!(nan_f == nan_d, nan_f.cmp(&nan_d) == Ordering::Equal);

        // --- Exact round-trip values ---
        // 1.0 has the same representation in f32 and f64.
        assert_eq!(DfValue::Float(1.0), DfValue::Double(1.0));
        assert_eq!(
            DfValue::Float(1.0).cmp(&DfValue::Double(1.0)),
            Ordering::Equal
        );

        // --- f64 value close to but not exactly representable as the f32 ---
        // 1.0000001 as f64 is NOT the same as 1.0000001_f32 widened to f64.
        let close_d = DfValue::Double(1.0000001_f64);
        let close_f = DfValue::Float(1.0000001_f32);
        // They should agree on whether they're equal.
        assert_eq!(close_d == close_f, close_d.cmp(&close_f) == Ordering::Equal,);

        // --- Subnormals ---
        // f64 subnormals that are zero in f32.
        let subnormal_d = DfValue::Double(f64::MIN_POSITIVE / 2.0);
        let zero_f = DfValue::Float(0.0);
        assert_ne!(subnormal_d, zero_f);
        assert_ne!(subnormal_d.cmp(&zero_f), Ordering::Equal);

        // --- Infinities ---
        let inf_d = DfValue::Double(f64::INFINITY);
        let inf_f2 = DfValue::Float(f32::INFINITY);
        assert_eq!(inf_d, inf_f2);
        assert_eq!(inf_d.cmp(&inf_f2), Ordering::Equal);

        let neg_inf_d = DfValue::Double(f64::NEG_INFINITY);
        let neg_inf_f = DfValue::Float(f32::NEG_INFINITY);
        assert_eq!(neg_inf_d, neg_inf_f);
        assert_eq!(neg_inf_d.cmp(&neg_inf_f), Ordering::Equal);
    }

    // ---------------------------------------------------------------
    // REA-6365: Int/UnsignedInt vs Numeric eq/cmp consistency
    // ---------------------------------------------------------------

    #[test]
    fn int_numeric_eq_consistent_with_cmp() {
        use std::cmp::Ordering;

        // --- Int vs Numeric: equal values ---
        let int_1 = DfValue::Int(1);
        let num_1 = DfValue::from(Decimal::from(1));
        assert_eq!(int_1, num_1, "Int(1) should equal Numeric(1)");
        assert_eq!(int_1.cmp(&num_1), Ordering::Equal);

        // --- Symmetry: Numeric vs Int ---
        assert_eq!(num_1, int_1, "Numeric(1) should equal Int(1)");
        assert_eq!(num_1.cmp(&int_1), Ordering::Equal);

        // --- Zero ---
        let int_0 = DfValue::Int(0);
        let num_0 = DfValue::from(Decimal::from(0));
        assert_eq!(int_0, num_0);
        assert_eq!(num_0, int_0);

        // --- Negative ---
        let int_neg = DfValue::Int(-42);
        let num_neg = DfValue::from(Decimal::from(-42));
        assert_eq!(int_neg, num_neg);
        assert_eq!(num_neg, int_neg);

        // --- Not equal ---
        let int_2 = DfValue::Int(2);
        assert_ne!(int_1, DfValue::from(Decimal::from(2)));
        assert_ne!(int_2, num_1);

        // --- Fractional Numeric should NOT equal Int ---
        let num_1_5 = DfValue::from(Decimal::new(15, 1)); // 1.5
        assert_ne!(int_1, num_1_5);
        assert_ne!(int_2, num_1_5);

        // --- UnsignedInt vs Numeric ---
        let uint_1 = DfValue::UnsignedInt(1);
        assert_eq!(uint_1, num_1, "UnsignedInt(1) should equal Numeric(1)");
        assert_eq!(num_1, uint_1, "Numeric(1) should equal UnsignedInt(1)");
        assert_eq!(uint_1.cmp(&num_1), Ordering::Equal);
        assert_eq!(num_1.cmp(&uint_1), Ordering::Equal);

        // --- Large UnsignedInt ---
        let big_val = u64::MAX;
        let uint_big = DfValue::UnsignedInt(big_val);
        let num_big = DfValue::from(Decimal::from(big_val));
        assert_eq!(uint_big, num_big);
        assert_eq!(num_big, uint_big);
        assert_eq!(uint_big.cmp(&num_big), Ordering::Equal);

        // --- Ordering (not just equality) ---
        let int_5 = DfValue::Int(5);
        let num_10 = DfValue::from(Decimal::from(10));
        assert_ne!(int_5, num_10);
        assert_eq!(int_5.cmp(&num_10), Ordering::Less);
        assert_eq!(num_10.cmp(&int_5), Ordering::Greater);
    }

    /// Proptest for Int vs Numeric eq/cmp consistency.
    #[tags(no_retry)]
    #[proptest]
    fn int_numeric_eq_consistent_with_cmp_proptest(a: i64) {
        let int_val = DfValue::Int(a);
        let num_val = DfValue::from(Decimal::from(a));
        prop_assert_eq!(
            int_val == num_val,
            int_val.cmp(&num_val) == std::cmp::Ordering::Equal,
            "eq/cmp inconsistency: Int({}) vs Numeric({})",
            a,
            a
        );
        // Symmetry
        prop_assert_eq!(
            num_val == int_val,
            num_val.cmp(&int_val) == std::cmp::Ordering::Equal,
            "eq/cmp inconsistency (reversed): Numeric({}) vs Int({})",
            a,
            a
        );
    }

    /// Proptest for UnsignedInt vs Numeric eq/cmp consistency.
    #[tags(no_retry)]
    #[proptest]
    fn unsigned_int_numeric_eq_consistent_with_cmp_proptest(a: u64) {
        let uint_val = DfValue::UnsignedInt(a);
        let num_val = DfValue::from(Decimal::from(a));
        prop_assert_eq!(
            uint_val == num_val,
            uint_val.cmp(&num_val) == std::cmp::Ordering::Equal,
            "eq/cmp inconsistency: UnsignedInt({}) vs Numeric({})",
            a,
            a
        );
        // Symmetry
        prop_assert_eq!(
            num_val == uint_val,
            num_val.cmp(&uint_val) == std::cmp::Ordering::Equal,
            "eq/cmp inconsistency (reversed): Numeric({}) vs UnsignedInt({})",
            a,
            a
        );
    }

    #[derive(Debug, derive_more::From, derive_more::Into)]
    struct MySqlValue(mysql_common::value::Value);

    impl Arbitrary for MySqlValue {
        type Parameters = ();
        type Strategy = proptest::strategy::BoxedStrategy<MySqlValue>;

        fn arbitrary_with(_args: Self::Parameters) -> Self::Strategy {
            use mysql_common::value::Value;
            use proptest::prelude::*;

            //TODO(DAN): cleaner way of avoiding invalid dates/times
            prop_oneof![
                Just(Value::NULL),
                any::<i64>().prop_map(Value::Int),
                any::<u64>().prop_map(Value::UInt),
                any::<f32>().prop_map(Value::Float),
                any::<f64>().prop_map(Value::Double),
                (
                    1001u16..9999,
                    1u8..13,
                    1u8..29, //TODO(DAN): Allow up to 31 and check for invalid dates in the test
                    0u8..24,
                    0u8..60,
                    0u8..60,
                    0u32..100
                )
                    .prop_map(|(y, m, d, h, min, s, ms)| Value::Date(y, m, d, h, min, s, ms)),
                (
                    any::<bool>(),
                    0u32..34, // DfValue cannot accept time hihger than 838:59:59
                    0u8..24,
                    0u8..60,
                    0u8..60,
                    0u32..100
                )
                    .prop_map(|(neg, d, h, m, s, ms)| Value::Time(neg, d, h, m, s, ms)),
            ]
            .prop_map(MySqlValue)
            .boxed()
        }
    }

    #[tags(no_retry)]
    #[proptest]
    fn max_greater_than_all(dt: DfValue) {
        prop_assume!(dt != DfValue::Max, "MAX");
        assert!(DfValue::Max > dt);
    }

    #[tags(no_retry)]
    #[proptest]
    #[allow(clippy::float_cmp)]
    fn dt_to_mysql_value_roundtrip_prop(v: MySqlValue) {
        use mysql_common::value::Value;
        let MySqlValue(v) = v;
        match (
            Value::try_from(DfValue::try_from(v.clone()).unwrap()).unwrap(),
            v,
        ) {
            (Value::Float(f1), Value::Float(f2)) => assert_eq!(f1, f2),
            (Value::Double(d1), Value::Double(d2)) => assert_eq!(d1, d2),
            (v1, v2) => assert_eq!(v1, v2),
        }
    }

    #[tags(no_retry)]
    #[proptest]
    #[allow(clippy::float_cmp)]
    fn mysql_value_to_dt_roundtrip_prop(dt: DfValue) {
        use chrono::Datelike;
        use mysql_common::value::Value;

        prop_assume!(match dt {
            DfValue::TimestampTz(t)
                if t.is_zero()
                    || t.is_infinite()
                    || t.to_chrono().unwrap().naive_local().date().year() < 1000
                    || t.to_chrono().unwrap().naive_local().date().year() > 9999 =>
                false,
            DfValue::ByteArray(_)
            | DfValue::BitVector(_)
            | DfValue::Array(_)
            | DfValue::Default
            | DfValue::Max => false,
            _ => true,
        });

        match (
            DfValue::try_from(Value::try_from(dt.clone()).unwrap()).unwrap(),
            dt,
        ) {
            (DfValue::Float(f1), DfValue::Float(f2)) => assert_eq!(f1, f2),
            (DfValue::Double(f1), DfValue::Double(f2)) => assert_eq!(f1, f2),
            (DfValue::ByteArray(b), t @ (DfValue::Text(_) | DfValue::TinyText(_))) => {
                assert_eq!(b.as_ref(), t.as_bytes().unwrap());
            }
            // Mysql returns Numeric values as Text :(
            (v @ (DfValue::Text(_) | DfValue::TinyText(_)), DfValue::Numeric(n)) => {
                assert_eq!(<&str>::try_from(&v).unwrap(), n.to_string())
            }
            (DfValue::ByteArray(b), DfValue::Numeric(n)) => {
                assert_eq!(b.as_ref(), n.to_string().as_bytes());
            }
            (dt1, dt2) => assert_eq!(dt1, dt2),
        }
    }

    #[test]
    fn mysql_value_to_dataflow_value_roundtrip() {
        use mysql_common::value::Value;

        assert_eq!(
            Value::Bytes(vec![1, 2, 3]),
            Value::try_from(DfValue::try_from(Value::Bytes(vec![1, 2, 3])).unwrap()).unwrap()
        );

        assert_eq!(
            Value::Int(1),
            Value::try_from(DfValue::try_from(Value::Int(1)).unwrap()).unwrap()
        );
        assert_eq!(
            Value::UInt(1),
            Value::try_from(DfValue::try_from(Value::UInt(1)).unwrap()).unwrap()
        );
        // round trip results in conversion from float to double
        assert_eq!(
            Value::Float(8.99),
            Value::try_from(DfValue::try_from(Value::Float(8.99)).unwrap()).unwrap()
        );
        assert_eq!(
            Value::Double(8.99),
            Value::try_from(DfValue::try_from(Value::Double(8.99)).unwrap()).unwrap()
        );
        assert_eq!(
            Value::Date(2021, 1, 1, 1, 1, 1, 1),
            Value::try_from(DfValue::try_from(Value::Date(2021, 1, 1, 1, 1, 1, 1)).unwrap())
                .unwrap()
        );
        assert_eq!(
            Value::Time(false, 1, 1, 1, 1, 1),
            Value::try_from(DfValue::try_from(Value::Time(false, 1, 1, 1, 1, 1)).unwrap()).unwrap()
        );
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn mysql_value_to_dataflow_value() {
        use mysql_common::value::Value;

        // Test Value::NULL.
        let a = Value::NULL;
        let a_dt = DfValue::try_from(a);
        assert!(a_dt.is_ok());
        assert_eq!(a_dt.unwrap(), DfValue::None);

        // Test Value::Bytes.

        // Can't build a String from non-utf8 chars, but now it can be mapped
        // to a ByteArray.
        let a = Value::Bytes(vec![0xff; 30]);
        let a_dt = DfValue::try_from(a);
        assert!(a_dt.is_ok());
        assert_eq!(a_dt.unwrap(), DfValue::ByteArray(Arc::new(vec![0xff; 30])));

        let s = "abcdef";
        let a = Value::Bytes(s.as_bytes().to_vec());
        let a_dt = DfValue::try_from(a);
        assert!(a_dt.is_ok());
        assert_eq!(
            a_dt.unwrap(),
            DfValue::ByteArray(Arc::new(s.as_bytes().to_vec()))
        );

        // Test Value::Int.
        let a = Value::Int(-5);
        let a_dt = DfValue::try_from(a);
        assert!(a_dt.is_ok());
        assert_eq!(a_dt.unwrap(), DfValue::Int(-5));

        // Test Value::Float.
        let a = Value::UInt(5);
        let a_dt = DfValue::try_from(a);
        assert!(a_dt.is_ok());
        assert_eq!(a_dt.unwrap(), DfValue::UnsignedInt(5));

        // Test Value::Float.
        let initial_float: f32 = 8.99;
        let a = Value::Float(initial_float);
        let a_dt = DfValue::try_from(a);
        assert!(a_dt.is_ok());
        let converted_float: f32 = <f32>::try_from(a_dt.unwrap()).unwrap();
        assert_eq!(converted_float, initial_float);

        // Test Value::Double.
        let initial_float: f64 = 8.99;
        let a = Value::Double(initial_float);
        let a_dt = DfValue::try_from(a);
        assert!(a_dt.is_ok());
        let converted_float: f64 = <f64>::try_from(a_dt.unwrap()).unwrap();
        assert_eq!(converted_float, initial_float);

        // Test Value::Date.
        let ts = NaiveDate::from_ymd_opt(1111, 1, 11)
            .unwrap()
            .and_hms_micro_opt(2, 3, 4, 5)
            .unwrap();
        let a = Value::from(ts);
        let a_dt = DfValue::try_from(a);
        assert!(a_dt.is_ok());
        assert_eq!(a_dt.unwrap(), DfValue::TimestampTz(ts.into()));

        // Test Value::Time.
        // noria_data::DfValue has no `Time` representation.
        let a = Value::Time(true, 0, 0, 0, 0, 0);
        let a_dt = DfValue::try_from(a);
        assert!(a_dt.is_ok());
        assert_eq!(
            a_dt.unwrap(),
            DfValue::Time(MySqlTime::from_microseconds(0))
        )
    }

    #[test]
    fn real_to_string() {
        let a_float: DfValue = DfValue::try_from(8.99_f32).unwrap();
        let b_float: DfValue = DfValue::try_from(-8.099_f32).unwrap();
        let c_float: DfValue = DfValue::try_from(-0.012_345_678_f32).unwrap();

        assert_eq!(a_float.to_string(), "8.99");
        assert_eq!(b_float.to_string(), "-8.099");
        assert_eq!(c_float.to_string(), "-0.012345678");

        let a_double: DfValue = DfValue::try_from(8.99_f64).unwrap();
        let b_double: DfValue = DfValue::try_from(-8.099_f64).unwrap();
        let c_double: DfValue = DfValue::try_from(-0.012_345_678_f64).unwrap();
        assert_eq!(a_double.to_string(), "8.99");
        assert_eq!(b_double.to_string(), "-8.099");
        assert_eq!(c_double.to_string(), "-0.012345678");

        let d_float: DfValue = DfValue::from(Decimal::new(3141, 3));
        assert_eq!(d_float.to_string(), "3.141");
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn real_to_float() {
        let original: f32 = 8.99;
        let data_type: DfValue = DfValue::try_from(original).unwrap();
        let converted: f32 = <f32>::try_from(&data_type).unwrap();
        assert_eq!(DfValue::Float(8.99), data_type);
        assert_eq!(original, converted);
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn real_to_double() {
        let original: f64 = 8.99;
        let data_type: DfValue = DfValue::try_from(original).unwrap();
        let converted: f64 = <f64>::try_from(&data_type).unwrap();
        assert_eq!(DfValue::Double(8.99), data_type);
        assert_eq!(original, converted);
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn real_to_numeric() {
        let original: Decimal = Decimal::new(3141, 3);
        let data_type: DfValue = From::from(original.clone());
        let converted: Decimal = Decimal::try_from(&data_type).unwrap();
        assert_eq!(DfValue::Numeric(Arc::new(Decimal::new(3141, 3))), data_type);
        assert_eq!(original, converted);
    }

    macro_rules! assert_arithmetic {
        ($op:tt, $left:expr, $right:expr, $expected:expr) => {
            assert_eq!(
                (&DfValue::try_from($left).unwrap() $op &DfValue::try_from($right).unwrap()).unwrap(),
                DfValue::try_from($expected).unwrap()
            );
        }
    }

    #[test]
    fn add_data_types() {
        assert_arithmetic!(+, 1, 2, 3);
        assert_arithmetic!(+, 1.5_f32, 2, 3.5_f32);
        assert_arithmetic!(+, 1.5_f64, 2, 3.5_f64);
        assert_arithmetic!(+, Decimal::new(15, 1), 2, Decimal::new(35, 1));
        assert_arithmetic!(+, 2, 1.5_f32, 3.5_f32);
        assert_arithmetic!(+, 2, 1.5_f64, 3.5_f64);
        assert_arithmetic!(+, 2, Decimal::new(15, 1), Decimal::new(35, 1));
        assert_arithmetic!(+, 1.5_f32, 2.5_f32, 4.0_f32);
        assert_arithmetic!(+, 1.5_f32, 2.5_f64, 4.0_f64);
        assert_arithmetic!(+, 1.5_f32, Decimal::new(25, 1), Decimal::new(40, 1));
        assert_arithmetic!(+, 1.5_f64, 2.5_f32, 4.0_f64);
        assert_arithmetic!(+, 1.5_f64, 2.5_f64, 4.0_f64);
        assert_arithmetic!(+, 1.5_f64, Decimal::new(25, 1), Decimal::new(40, 1));
        assert_arithmetic!(+, Decimal::new(15, 1), Decimal::new(25, 1), Decimal::new(40, 1));
        assert_arithmetic!(+, Decimal::new(15, 1), 2.5_f32, Decimal::new(40, 1));
        assert_arithmetic!(+, Decimal::new(15, 1), 2.5_f64, Decimal::new(40, 1));
        assert_arithmetic!(+, i64::MAX, 1, None::<i64>);
        assert_arithmetic!(+, Decimal::MAX, Decimal::MAX, Decimal::MAX);
        assert_eq!((&DfValue::Int(1) + &DfValue::Int(2)).unwrap(), 3.into());
        assert_eq!((&DfValue::from(1) + &DfValue::Int(2)).unwrap(), 3.into());
        assert_eq!((&DfValue::Int(2) + &DfValue::from(1)).unwrap(), 3.into());
    }

    #[test]
    fn float_double_arithmetic_yields_double() {
        // DfValue equality compares Float and Double numerically, so assert on the variant.
        let float = DfValue::try_from(1.5_f32).unwrap();
        let double = DfValue::try_from(2.5_f64).unwrap();
        assert!(matches!((&float + &double).unwrap(), DfValue::Double(_)));
        assert!(matches!((&double + &float).unwrap(), DfValue::Double(_)));
    }

    #[test]
    fn subtract_data_types() {
        assert_arithmetic!(-, 2, 1, 1);
        assert_arithmetic!(-, 3.5_f32, 2, 1.5_f32);
        assert_arithmetic!(-, 3.5_f64, 2, 1.5_f64);
        assert_arithmetic!(-, Decimal::new(35, 1), 2, Decimal::new(15, 1));
        assert_arithmetic!(-, 2, 1.5_f32, 0.5_f32);
        assert_arithmetic!(-, 2, 1.5_f64, 0.5_f64);
        assert_arithmetic!(-, 2, Decimal::new(15, 1), Decimal::new(5, 1));
        assert_arithmetic!(-, 3.5_f32, 2.0_f32, 1.5_f32);
        assert_arithmetic!(-, 3.5_f32, 2.0_f64, 1.5_f64);
        assert_arithmetic!(-, 3.5_f32, Decimal::new(20, 1), Decimal::new(15, 1));
        assert_arithmetic!(-, 3.5_f64, 2.0_f32, 1.5_f64);
        assert_arithmetic!(-, 3.5_f64, 2.0_f64, 1.5_f64);
        assert_arithmetic!(-, 3.5_f64, Decimal::new(20, 1), Decimal::new(15, 1));
        assert_arithmetic!(-, Decimal::new(35, 1), 2.0_f32, Decimal::new(15, 1));
        assert_arithmetic!(-, Decimal::new(35, 1), 2.0_f64, Decimal::new(15, 1));
        assert_arithmetic!(-, Decimal::new(35, 1), Decimal::new(20, 1), Decimal::new(15, 1));
        assert_arithmetic!(-, 1_u64, 2_u64, None::<u64>);
        assert_arithmetic!(-, Decimal::MIN, Decimal::MAX, Decimal::NegativeInfinity);
        assert_eq!((&DfValue::Int(1) - &DfValue::Int(2)).unwrap(), (-1).into());
        assert_eq!((&DfValue::from(1) - &DfValue::Int(2)).unwrap(), (-1).into());
        assert_eq!((&DfValue::Int(2) - &DfValue::from(1)).unwrap(), 1.into());
    }

    #[test]
    fn multiply_data_types() {
        assert_arithmetic!(*, 2, 1, 2);
        assert_arithmetic!(*, 3.5_f32, 2, 7.0_f32);
        assert_arithmetic!(*, 3.5_f64, 2, 7.0_f64);
        assert_arithmetic!(*, Decimal::new(35, 1), 2, Decimal::new(70, 1));
        assert_arithmetic!(*, 2, 1.5_f32, 3.0_f32);
        assert_arithmetic!(*, 2, 1.5_f64, 3.0_f64);
        assert_arithmetic!(*, 2, Decimal::new(15, 1), Decimal::new(30, 1));
        assert_arithmetic!(*, 3.5_f32, 2.0_f32, 7.0_f32);
        assert_arithmetic!(*, 3.5_f32, 2.0_f64, 7.0_f64);
        assert_arithmetic!(*, 3.5_f32, Decimal::new(20, 1), Decimal::new(70, 1));
        assert_arithmetic!(*, 3.5_f64, 2.0_f32, 7.0_f64);
        assert_arithmetic!(*, 3.5_f64, 2.0_f64, 7.0_f64);
        assert_arithmetic!(*, 3.5_f64, Decimal::new(20, 1), Decimal::new(70, 1));
        assert_arithmetic!(*, i64::MAX, 2, None::<i64>);
        assert_arithmetic!(*, Decimal::MAX, Decimal::MAX, Decimal::MAX);
        assert_eq!((&DfValue::Int(1) * &DfValue::Int(2)).unwrap(), 2.into());
        assert_eq!((&DfValue::from(1) * &DfValue::Int(2)).unwrap(), 2.into());
        assert_eq!((&DfValue::Int(2) * &DfValue::from(1)).unwrap(), 2.into());
    }

    #[test]
    fn divide_data_types() {
        assert_arithmetic!(/, 2, 1, 2);
        assert_arithmetic!(/, 7.5_f32, 2, 3.75_f32);
        assert_arithmetic!(/, 7.5_f64, 2, 3.75_f64);
        assert_arithmetic!(/, Decimal::new(75, 1), 2, Decimal::new(375, 2));
        assert_arithmetic!(/, 7, 2.5_f32, 2.8_f32);
        assert_arithmetic!(/, 7, 2.5_f64, 2.8_f64);
        assert_arithmetic!(/, 7, Decimal::new(25, 1), Decimal::new(28, 1));
        assert_arithmetic!(/, 3.5_f32, 2.0_f32, 1.75_f32);
        assert_arithmetic!(/, 3.5_f32, 2.0_f64, 1.75_f64);
        assert_arithmetic!(/, 3.5_f32, Decimal::new(20, 1), Decimal::new(175, 2));
        assert_arithmetic!(/, 3.5_f64, 2.0_f32, 1.75_f64);
        assert_arithmetic!(/, 3.5_f64, 2.0_f64, 1.75_f64);
        assert_arithmetic!(/, 3.5_f64, Decimal::new(20, 1), Decimal::new(175, 2));
        assert_arithmetic!(/, 1, 0, None::<i64>);
        assert_arithmetic!(/, Decimal::from(1), Decimal::zero(), None::<Decimal>);
        assert_eq!((&DfValue::Int(4) / &DfValue::Int(2)).unwrap(), 2.into());
        assert_eq!((&DfValue::from(4) / &DfValue::Int(2)).unwrap(), 2.into());
        assert_eq!((&DfValue::Int(4) / &DfValue::from(2)).unwrap(), 2.into());
    }

    #[test]
    fn invalid_arithmetic_returns_error() {
        (&DfValue::from(0) + &DfValue::from("abc")).unwrap_err();
    }

    #[test]
    fn data_type_display() {
        let tiny_text: DfValue = "hi".into();
        let text: DfValue = "this is a very long text indeed".into();
        let float_from_real: DfValue = DfValue::try_from(-8.99_f32).unwrap();
        let float = DfValue::Float(-8.99);
        let double_from_real: DfValue = DfValue::try_from(-8.99_f64).unwrap();
        let double = DfValue::Double(-8.99);
        let numeric = DfValue::from(Decimal::new(-899, 2)); // -8.99
        let timestamp = DfValue::TimestampTz(
            DateTime::from_timestamp(0, 42_000_000)
                .unwrap()
                .naive_utc()
                .into(),
        );
        let timestamp_tz = DfValue::from(
            FixedOffset::west_opt(19_800)
                .unwrap()
                .from_utc_datetime(&DateTime::from_timestamp(0, 42_000_000).unwrap().naive_utc()),
        );
        let int = DfValue::Int(5);
        let bytes = DfValue::ByteArray(Arc::new(vec![0, 8, 39, 92, 100, 128]));
        // bits = 000000000000100000100111010111000110010010000000
        let bits = DfValue::BitVector(Arc::new(BitVec::from_bytes(&[0, 8, 39, 92, 100, 128])));
        assert_eq!(tiny_text.to_string(), "hi");
        assert_eq!(text.to_string(), "this is a very long text indeed");
        assert_eq!(float_from_real.to_string(), "-8.99");
        assert_eq!(float.to_string(), "-8.99");
        assert_eq!(double_from_real.to_string(), "-8.99");
        assert_eq!(double.to_string(), "-8.99");
        assert_eq!(numeric.to_string(), "-8.99");
        assert_eq!(timestamp.to_string(), "1970-01-01 00:00:00");
        assert_eq!(timestamp_tz.to_string(), "1969-12-31 18:30:00-05:30");
        assert_eq!(int.to_string(), "5");
        assert_eq!(bytes.to_string(), "X'0008275C6480'");
        assert_eq!(
            bits.to_string(),
            "000000000000100000100111010111000110010010000000"
        );
    }

    fn _data_type_fungibility_test_eq<T>(f: &dyn for<'a> Fn(&'a DfValue) -> T)
    where
        T: PartialEq + fmt::Debug,
    {
        let txt1: DfValue = "hi".into();
        let txt12: DfValue = "no".into();
        let txt2: DfValue = DfValue::Text("hi".into());
        let text: DfValue = "this is a very long text indeed".into();
        let text2: DfValue = "this is another long text".into();
        let float = DfValue::Float(-8.99);
        let float2 = DfValue::Float(-8.98);
        let float_from_real: DfValue = DfValue::try_from(-8.99_f32).unwrap();
        let float_from_real2: DfValue = DfValue::try_from(-8.98_f32).unwrap();
        let double = DfValue::Double(-8.99);
        let double2 = DfValue::Double(-8.98);
        let double_from_real: DfValue = DfValue::try_from(-8.99_f64).unwrap();
        let double_from_real2: DfValue = DfValue::try_from(-8.98_f64).unwrap();
        let numeric = DfValue::from(Decimal::new(-899, 2)); // -8.99
        let numeric2 = DfValue::from(Decimal::new(-898, 2)); // -8.99
        let time = DfValue::TimestampTz(
            DateTime::from_timestamp(0, 42_000_000)
                .unwrap()
                .naive_utc()
                .into(),
        );
        let time2 = DfValue::TimestampTz(
            DateTime::from_timestamp(1, 42_000_000)
                .unwrap()
                .naive_utc()
                .into(),
        );
        let timestamp_tz = DfValue::from(
            FixedOffset::west_opt(18_000)
                .unwrap()
                .from_utc_datetime(&DateTime::from_timestamp(0, 42_000_000).unwrap().naive_utc()),
        );
        let timestamp_tz2 = DfValue::from(
            FixedOffset::west_opt(18_000)
                .unwrap()
                .from_utc_datetime(&DateTime::from_timestamp(1, 42_000_000).unwrap().naive_utc()),
        );
        let shrt = DfValue::Int(5);
        let shrt6 = DfValue::Int(6);
        let ushrt = DfValue::UnsignedInt(5);
        let ushrt6 = DfValue::UnsignedInt(6);
        let bytes = DfValue::ByteArray(Arc::new("hi".as_bytes().to_vec()));
        let bytes2 = DfValue::ByteArray(Arc::new(vec![0, 8, 39, 92, 101, 128]));
        let bits = DfValue::BitVector(Arc::new(BitVec::from_bytes("hi".as_bytes())));
        let bits2 = DfValue::BitVector(Arc::new(BitVec::from_bytes(&[0, 8, 39, 92, 100, 128])));

        assert_eq!(f(&txt1), f(&txt1));
        assert_eq!(f(&txt2), f(&txt2));
        assert_eq!(f(&text), f(&text));
        assert_eq!(f(&shrt), f(&shrt));
        assert_eq!(f(&ushrt), f(&ushrt));
        assert_eq!(f(&float), f(&float));
        assert_eq!(f(&float_from_real), f(&float_from_real));
        assert_eq!(f(&double), f(&double));
        assert_eq!(f(&numeric), f(&numeric));
        assert_eq!(f(&double_from_real), f(&double_from_real));
        assert_eq!(f(&time), f(&time));
        assert_eq!(f(&timestamp_tz), f(&timestamp_tz));
        assert_eq!(f(&bytes), f(&bytes));
        assert_eq!(f(&bits), f(&bits));

        // coercion
        assert_eq!(f(&txt1), f(&txt2));
        assert_eq!(f(&txt2), f(&txt1));
        assert_eq!(f(&ushrt), f(&shrt));
        assert_eq!(f(&shrt), f(&ushrt));
        assert_eq!(f(&time), f(&timestamp_tz));
        assert_eq!(f(&timestamp_tz), f(&time));

        // negation
        assert_ne!(f(&txt1), f(&txt12));
        assert_ne!(f(&txt1), f(&text));
        assert_ne!(f(&txt1), f(&float));
        assert_ne!(f(&txt1), f(&float_from_real));
        assert_ne!(f(&txt1), f(&double));
        assert_ne!(f(&txt1), f(&double_from_real));
        assert_ne!(f(&txt1), f(&numeric));
        assert_ne!(f(&txt1), f(&time));
        assert_ne!(f(&txt1), f(&shrt));
        assert_ne!(f(&txt1), f(&ushrt));
        assert_ne!(f(&txt1), f(&bytes));
        assert_ne!(f(&txt1), f(&bits));
        assert_ne!(f(&txt1), f(&timestamp_tz));

        assert_ne!(f(&txt2), f(&txt12));
        assert_ne!(f(&txt2), f(&text));
        assert_ne!(f(&txt2), f(&float));
        assert_ne!(f(&txt2), f(&float_from_real));
        assert_ne!(f(&txt2), f(&double));
        assert_ne!(f(&txt2), f(&double_from_real));
        assert_ne!(f(&txt2), f(&numeric));
        assert_ne!(f(&txt2), f(&time));
        assert_ne!(f(&txt2), f(&shrt));
        assert_ne!(f(&txt2), f(&ushrt));
        assert_ne!(f(&txt2), f(&bytes));
        assert_ne!(f(&txt2), f(&bits));
        assert_ne!(f(&txt2), f(&timestamp_tz));

        assert_ne!(f(&text), f(&text2));
        assert_ne!(f(&text), f(&txt1));
        assert_ne!(f(&text), f(&txt2));
        assert_ne!(f(&text), f(&float));
        assert_ne!(f(&text), f(&float_from_real));
        assert_ne!(f(&text), f(&double));
        assert_ne!(f(&text), f(&double_from_real));
        assert_ne!(f(&text), f(&numeric));
        assert_ne!(f(&text), f(&time));
        assert_ne!(f(&text), f(&shrt));
        assert_ne!(f(&text), f(&ushrt));
        assert_ne!(f(&text), f(&bytes));
        assert_ne!(f(&text), f(&bits));
        assert_ne!(f(&text), f(&timestamp_tz));

        assert_ne!(f(&float), f(&float2));
        assert_ne!(f(&float_from_real), f(&float_from_real2));
        assert_ne!(f(&double), f(&double2));
        assert_ne!(f(&double_from_real), f(&double_from_real2));
        assert_ne!(f(&numeric), f(&numeric2));
        assert_ne!(f(&float), f(&txt1));
        assert_ne!(f(&float_from_real), f(&txt1));
        assert_ne!(f(&double), f(&txt1));
        assert_ne!(f(&double_from_real), f(&txt1));
        assert_ne!(f(&numeric), f(&txt1));
        assert_ne!(f(&float), f(&txt2));
        assert_ne!(f(&float_from_real), f(&txt2));
        assert_ne!(f(&double), f(&txt2));
        assert_ne!(f(&double_from_real), f(&txt2));
        assert_ne!(f(&numeric), f(&txt2));
        assert_ne!(f(&float), f(&text));
        assert_ne!(f(&float_from_real), f(&text));
        assert_ne!(f(&double), f(&text));
        assert_ne!(f(&double_from_real), f(&text));
        assert_ne!(f(&numeric), f(&text));
        assert_ne!(f(&float), f(&time));
        assert_ne!(f(&float_from_real), f(&time));
        assert_ne!(f(&double), f(&time));
        assert_ne!(f(&double_from_real), f(&time));
        assert_ne!(f(&numeric), f(&time));
        assert_ne!(f(&float), f(&shrt));
        assert_ne!(f(&float_from_real), f(&shrt));
        assert_ne!(f(&double), f(&shrt));
        assert_ne!(f(&double_from_real), f(&shrt));
        assert_ne!(f(&numeric), f(&shrt));
        assert_ne!(f(&float), f(&ushrt));
        assert_ne!(f(&float_from_real), f(&ushrt));
        assert_ne!(f(&double), f(&ushrt));
        assert_ne!(f(&double_from_real), f(&ushrt));
        assert_ne!(f(&numeric), f(&ushrt));

        assert_ne!(f(&time), f(&time2));
        assert_ne!(f(&time), f(&txt1));
        assert_ne!(f(&time), f(&txt2));
        assert_ne!(f(&time), f(&text));
        assert_ne!(f(&time), f(&float_from_real));
        assert_ne!(f(&time), f(&shrt));
        assert_ne!(f(&time), f(&ushrt));
        assert_ne!(f(&time), f(&bytes));
        assert_ne!(f(&time), f(&bits));

        assert_ne!(f(&shrt), f(&shrt6));
        assert_ne!(f(&shrt), f(&txt1));
        assert_ne!(f(&shrt), f(&txt2));
        assert_ne!(f(&shrt), f(&text));
        assert_ne!(f(&shrt), f(&float_from_real));
        assert_ne!(f(&shrt), f(&time));
        assert_ne!(f(&shrt), f(&bytes));
        assert_ne!(f(&shrt), f(&bits));

        assert_ne!(f(&ushrt), f(&ushrt6));
        assert_ne!(f(&ushrt), f(&txt1));
        assert_ne!(f(&ushrt), f(&txt2));
        assert_ne!(f(&ushrt), f(&text));
        assert_ne!(f(&ushrt), f(&float_from_real));
        assert_ne!(f(&ushrt), f(&time));
        assert_ne!(f(&ushrt), f(&shrt6));
        assert_ne!(f(&ushrt), f(&bytes));
        assert_ne!(f(&ushrt), f(&bits));
        assert_ne!(f(&ushrt), f(&timestamp_tz));

        assert_ne!(f(&bytes), f(&txt1));
        assert_ne!(f(&bytes), f(&txt2));
        assert_ne!(f(&bytes), f(&text));
        assert_ne!(f(&bytes), f(&float_from_real));
        assert_ne!(f(&bytes), f(&time));
        assert_ne!(f(&bytes), f(&ushrt6));
        assert_ne!(f(&bytes), f(&shrt6));
        assert_ne!(f(&bytes), f(&bits));
        assert_ne!(f(&bytes), f(&timestamp_tz));
        assert_ne!(f(&bytes), f(&bytes2));

        assert_ne!(f(&bits), f(&txt1));
        assert_ne!(f(&bits), f(&txt2));
        assert_ne!(f(&bits), f(&text));
        assert_ne!(f(&bits), f(&float_from_real));
        assert_ne!(f(&bits), f(&time));
        assert_ne!(f(&bits), f(&ushrt6));
        assert_ne!(f(&bits), f(&shrt6));
        assert_ne!(f(&bits), f(&timestamp_tz));
        assert_ne!(f(&bits), f(&bits2));

        assert_ne!(f(&timestamp_tz), f(&txt1));
        assert_ne!(f(&timestamp_tz), f(&txt2));
        assert_ne!(f(&timestamp_tz), f(&text));
        assert_ne!(f(&timestamp_tz), f(&float_from_real));
        assert_ne!(f(&timestamp_tz), f(&ushrt6));
        assert_ne!(f(&timestamp_tz), f(&shrt6));
        assert_ne!(f(&timestamp_tz), f(&bits));
        assert_ne!(f(&timestamp_tz), f(&bytes));
        assert_ne!(f(&timestamp_tz), f(&timestamp_tz2));
    }

    #[test]
    fn data_type_conversion() {
        let bigint_i64_min = DfValue::Int(i64::MIN);
        let bigint_i32_min = DfValue::Int(i32::MIN as i64);
        let bigint_u32_min = DfValue::Int(u32::MIN as i64);
        let bigint_i32_max = DfValue::Int(i32::MAX as i64);
        let bigint_u32_max = DfValue::Int(u32::MAX as i64);
        let bigint_i64_max = DfValue::Int(i64::MAX);
        let ubigint_u32_min = DfValue::UnsignedInt(u32::MIN as u64);
        let ubigint_i32_max = DfValue::UnsignedInt(i32::MAX as u64);
        let ubigint_u32_max = DfValue::UnsignedInt(u32::MAX as u64);
        let ubigint_i64_max = DfValue::UnsignedInt(i64::MAX as u64);
        let ubigint_u64_max = DfValue::UnsignedInt(u64::MAX);

        fn _data_type_conversion_test_eq_i32(d: &DfValue) {
            assert_eq!(
                i32::try_from(d).unwrap() as i128,
                i128::try_from(d).unwrap()
            )
        }
        fn _data_type_conversion_test_eq_i32_panic(d: &DfValue) {
            i32::try_from(d).unwrap_err();
        }
        fn _data_type_conversion_test_eq_i64(d: &DfValue) {
            assert_eq!(
                i64::try_from(d).unwrap() as i128,
                i128::try_from(d).unwrap()
            )
        }
        fn _data_type_conversion_test_eq_i64_panic(d: &DfValue) {
            i64::try_from(d).unwrap_err();
        }
        fn _data_type_conversion_test_eq_u32(d: &DfValue) {
            assert_eq!(
                u32::try_from(d).unwrap() as i128,
                i128::try_from(d).unwrap()
            )
        }
        fn _data_type_conversion_test_eq_u32_panic(d: &DfValue) {
            u32::try_from(d).unwrap_err();
        }
        fn _data_type_conversion_test_eq_u64(d: &DfValue) {
            assert_eq!(
                u64::try_from(d).unwrap() as i128,
                i128::try_from(d).unwrap()
            )
        }
        fn _data_type_conversion_test_eq_u64_panic(d: &DfValue) {
            u64::try_from(d).unwrap_err();
        }
        fn _data_type_conversion_test_eq_i128(d: &DfValue) {
            assert_eq!({ i128::try_from(d).unwrap() }, i128::try_from(d).unwrap())
        }
        fn _data_type_conversion_test_eq_i128_panic(d: &DfValue) {
            i128::try_from(d).unwrap_err();
        }

        _data_type_conversion_test_eq_i32_panic(&bigint_i64_min);
        _data_type_conversion_test_eq_u32_panic(&bigint_i64_min);
        _data_type_conversion_test_eq_u64_panic(&bigint_i64_min);
        _data_type_conversion_test_eq_i64(&bigint_i64_min);
        _data_type_conversion_test_eq_i128(&bigint_i64_min);

        _data_type_conversion_test_eq_u32_panic(&bigint_i32_min);
        _data_type_conversion_test_eq_u64_panic(&bigint_i32_min);
        _data_type_conversion_test_eq_i32(&bigint_i32_min);
        _data_type_conversion_test_eq_i64(&bigint_i32_min);
        _data_type_conversion_test_eq_i128(&bigint_i32_min);

        _data_type_conversion_test_eq_i32(&bigint_u32_min);
        _data_type_conversion_test_eq_i64(&bigint_u32_min);
        _data_type_conversion_test_eq_u32(&bigint_u32_min);
        _data_type_conversion_test_eq_u64(&bigint_u32_min);
        _data_type_conversion_test_eq_i128(&bigint_u32_min);
        _data_type_conversion_test_eq_i32(&ubigint_u32_min);
        _data_type_conversion_test_eq_i64(&ubigint_u32_min);
        _data_type_conversion_test_eq_u32(&ubigint_u32_min);
        _data_type_conversion_test_eq_u64(&ubigint_u32_min);
        _data_type_conversion_test_eq_i128(&ubigint_u32_min);

        _data_type_conversion_test_eq_i32(&bigint_i32_max);
        _data_type_conversion_test_eq_i64(&bigint_i32_max);
        _data_type_conversion_test_eq_u32(&bigint_i32_max);
        _data_type_conversion_test_eq_u64(&bigint_i32_max);
        _data_type_conversion_test_eq_i128(&bigint_i32_max);
        _data_type_conversion_test_eq_i32(&ubigint_i32_max);
        _data_type_conversion_test_eq_i64(&ubigint_i32_max);
        _data_type_conversion_test_eq_u32(&ubigint_i32_max);
        _data_type_conversion_test_eq_u64(&ubigint_i32_max);
        _data_type_conversion_test_eq_i128(&ubigint_i32_max);

        _data_type_conversion_test_eq_i32_panic(&bigint_u32_max);
        _data_type_conversion_test_eq_i64(&bigint_u32_max);
        _data_type_conversion_test_eq_u32(&bigint_u32_max);
        _data_type_conversion_test_eq_u64(&bigint_u32_max);
        _data_type_conversion_test_eq_i128(&bigint_u32_max);
        _data_type_conversion_test_eq_i32_panic(&ubigint_u32_max);
        _data_type_conversion_test_eq_i64(&ubigint_u32_max);
        _data_type_conversion_test_eq_u32(&ubigint_u32_max);
        _data_type_conversion_test_eq_u64(&ubigint_u32_max);
        _data_type_conversion_test_eq_i128(&ubigint_u32_max);

        _data_type_conversion_test_eq_i32_panic(&bigint_i64_max);
        _data_type_conversion_test_eq_u32_panic(&bigint_i64_max);
        _data_type_conversion_test_eq_i64(&bigint_i64_max);
        _data_type_conversion_test_eq_u64(&bigint_i64_max);
        _data_type_conversion_test_eq_i128(&bigint_i64_max);
        _data_type_conversion_test_eq_i32_panic(&ubigint_i64_max);
        _data_type_conversion_test_eq_u32_panic(&ubigint_i64_max);
        _data_type_conversion_test_eq_i64(&ubigint_i64_max);
        _data_type_conversion_test_eq_u64(&ubigint_i64_max);
        _data_type_conversion_test_eq_i128(&ubigint_i64_max);

        _data_type_conversion_test_eq_i32_panic(&ubigint_u64_max);
        _data_type_conversion_test_eq_u32_panic(&ubigint_u64_max);
        _data_type_conversion_test_eq_i64_panic(&ubigint_u64_max);
        _data_type_conversion_test_eq_u64(&ubigint_u64_max);
        _data_type_conversion_test_eq_i128(&ubigint_u64_max);
    }

    #[tags(no_retry)]
    #[proptest]
    #[allow(clippy::unnecessary_fallible_conversions)]
    fn data_type_string_conversion_roundtrip(s: String) {
        assert_eq!(
            String::try_from(&DfValue::try_from(s.clone()).unwrap()).unwrap(),
            s
        )
    }

    fn passthrough(ty: Type, format: PassThroughFormat, data: &[u8]) -> DfValue {
        DfValue::PassThrough(Arc::new(PassThrough {
            ty,
            format,
            data: data.into(),
        }))
    }

    fn hash_of(value: &DfValue) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn passthrough_eq_hash_and_cmp_compare_contents() {
        let a = passthrough(Type::CIDR, PassThroughFormat::Text, b"192.168.1.0/24");
        let same = passthrough(Type::CIDR, PassThroughFormat::Text, b"192.168.1.0/24");
        let other_data = passthrough(Type::CIDR, PassThroughFormat::Text, b"10.0.0.0/8");
        let other_format = passthrough(Type::CIDR, PassThroughFormat::Binary, b"192.168.1.0/24");
        let other_type = passthrough(Type::MACADDR8, PassThroughFormat::Text, b"192.168.1.0/24");
        let same_oid = passthrough(
            Type::new(
                "custom".into(),
                Type::CIDR.oid(),
                Kind::Simple,
                "app".into(),
            ),
            PassThroughFormat::Text,
            b"192.168.1.0/24",
        );

        assert_eq!(a, same);
        assert_eq!(hash_of(&a), hash_of(&same));
        assert_eq!(a.cmp(&same), Ordering::Equal);
        assert_eq!(a, same_oid);
        assert_eq!(hash_of(&a), hash_of(&same_oid));
        assert_eq!(a.cmp(&same_oid), Ordering::Equal);
        for other in [other_data, other_format, other_type] {
            assert_ne!(a, other);
            assert_ne!(a.cmp(&other), Ordering::Equal);
        }
    }

    #[test]
    fn text_passthrough_coerces_as_text() {
        let enum_ty = DfType::from_enum_variants(["red", "yellow", "green"].map(Into::into), None);
        let text = passthrough(Type::TEXT, PassThroughFormat::Text, b"yellow");
        assert_eq!(
            text.coerce_to(&enum_ty, &DfType::Unknown).unwrap(),
            DfValue::UnsignedInt(2)
        );
        let binary = passthrough(Type::TEXT, PassThroughFormat::Binary, b"yellow");
        assert!(binary.coerce_to(&enum_ty, &DfType::Unknown).is_err());
    }

    #[test]
    fn data_type_passthrough_same_type_roundtrip() -> Result<(), Box<dyn Error + Sync + Send>> {
        let original_type = Type::new(
            "type".into(),
            100,
            tokio_postgres::types::Kind::Pseudo,
            "schema".into(),
        );
        let original_data = vec![0u8, 1, 2, 3, 4, 5];

        let data_type = DfValue::from_sql(&original_type, &original_data)?;
        assert!(matches!(data_type, DfValue::PassThrough(_)));
        let decode_type = original_type;
        let mut received_data = BytesMut::new();
        data_type.to_sql(&decode_type, &mut received_data)?;
        assert_eq!(
            original_data, received_data,
            "Failed to round-trip when supplying same type to to_sql"
        );
        Ok(())
    }

    #[test]
    fn data_type_passthrough_different_type_roundtrip() -> Result<(), Box<dyn Error + Sync + Send>>
    {
        let original_type = Type::new(
            "type".into(),
            100,
            tokio_postgres::types::Kind::Pseudo,
            "schema".into(),
        );
        let original_data = vec![0u8, 1, 2, 3, 4, 5];

        let data_type = DfValue::from_sql(&original_type, &original_data)?;
        assert!(matches!(data_type, DfValue::PassThrough(_)));
        let decode_type = Type::ANY;
        let mut received_data = BytesMut::new();
        data_type.to_sql(&decode_type, &mut received_data)?;
        assert_eq!(
            original_data, received_data,
            "Failed to round-trip when supplying different type to to_sql"
        );
        Ok(())
    }

    /// Postgres encodes `infinity` and `-infinity` as the extreme values of the wire integer.
    #[test]
    fn infinite_date_and_timestamp_wire_round_trip() -> Result<(), Box<dyn Error + Sync + Send>> {
        for ty in [Type::DATE, Type::TIMESTAMP, Type::TIMESTAMPTZ] {
            let (pos, neg) = if ty == Type::DATE {
                (
                    i32::MAX.to_be_bytes().to_vec(),
                    i32::MIN.to_be_bytes().to_vec(),
                )
            } else {
                (
                    i64::MAX.to_be_bytes().to_vec(),
                    i64::MIN.to_be_bytes().to_vec(),
                )
            };
            for (raw, expected) in [(pos, "infinity"), (neg, "-infinity")] {
                let value = DfValue::from_sql(&ty, &raw)?;
                let DfValue::TimestampTz(ts) = value else {
                    panic!("{ty}: unexpected {value:?}");
                };
                assert!(ts.is_infinite(), "{ty}");
                assert_eq!(ts.has_date_only(), ty == Type::DATE, "{ty}");
                assert_eq!(value.to_string(), expected, "{ty}");

                let mut encoded = BytesMut::new();
                value.to_sql(&ty, &mut encoded)?;
                assert_eq!(encoded.as_ref(), raw.as_slice(), "{ty}");
            }
        }
        Ok(())
    }

    /// Postgres sorts NaN above every number, including Infinity.
    #[test]
    fn non_finite_float_ordering_matches_postgres() {
        assert!(DfValue::Double(f64::NEG_INFINITY) < DfValue::Double(42.0));
        assert!(DfValue::Double(42.0) < DfValue::Double(f64::INFINITY));
        assert!(DfValue::Double(f64::INFINITY) < DfValue::Double(f64::NAN));

        assert!(DfValue::Float(f32::NEG_INFINITY) < DfValue::Float(42.0));
        assert!(DfValue::Float(42.0) < DfValue::Float(f32::INFINITY));
        assert!(DfValue::Float(f32::INFINITY) < DfValue::Float(f32::NAN));
    }

    /// Postgres treats all NaNs as one value equal to itself, and `Eq`/`Hash` compare bit patterns.
    #[test]
    fn nan_is_canonicalized_on_construction() {
        fn hash_of(value: &DfValue) -> u64 {
            use std::hash::{DefaultHasher, Hash, Hasher};
            let mut hasher = DefaultHasher::new();
            value.hash(&mut hasher);
            hasher.finish()
        }

        // A negative NaN and a NaN with a non-default payload are the same value as f64::NAN.
        let nans = [
            f64::NAN,
            -f64::NAN,
            f64::from_bits(0x7FF8_0000_0000_0001),
            f64::from_bits(0xFFF8_0000_0000_0001),
        ]
        .map(|f| DfValue::try_from(f).unwrap());

        for nan in &nans {
            assert_eq!(*nan, nans[0]);
            assert_eq!(hash_of(nan), hash_of(&nans[0]));
        }

        let float_nans = [f32::NAN, -f32::NAN].map(|f| DfValue::try_from(f).unwrap());
        assert_eq!(float_nans[0], float_nans[1]);
        assert_eq!(hash_of(&float_nans[0]), hash_of(&float_nans[1]));
    }

    #[test]
    fn non_finite_float_serde_round_trip() {
        use bincode::Options;

        let test_cases = vec![
            DfValue::Float(f32::NAN),
            DfValue::Float(f32::INFINITY),
            DfValue::Float(f32::NEG_INFINITY),
            DfValue::Double(f64::NAN),
            DfValue::Double(f64::INFINITY),
            DfValue::Double(f64::NEG_INFINITY),
        ];
        for value in test_cases {
            let serialized = bincode::options().serialize(&value).unwrap();
            let deserialized: DfValue = bincode::options().deserialize(&serialized).unwrap();
            assert_eq!(value, deserialized);
        }
    }

    #[test]
    fn non_finite_float_and_numeric_compare_equal() {
        for (float, decimal) in [
            (f64::INFINITY, Decimal::Infinity),
            (f64::NEG_INFINITY, Decimal::NegativeInfinity),
            (f64::NAN, Decimal::NaN),
        ] {
            assert_eq!(
                DfValue::try_from(float).unwrap(),
                DfValue::Numeric(Arc::new(decimal))
            );
        }
    }

    /// Postgres raises "value out of range: overflow" and "division by zero" for these.
    #[test]
    fn float_arithmetic_rejects_overflow_and_division_by_zero() {
        let max = DfValue::Double(f64::MAX);
        assert!((&max + &max).is_err());
        assert!((&max * &DfValue::Double(2.0)).is_err());
        assert!((&DfValue::Double(-f64::MAX) - &max).is_err());
        assert!((&DfValue::Double(1.0) / &DfValue::Double(0.0)).is_err());
    }

    #[test]
    fn float_arithmetic_propagates_non_finite() {
        let inf = DfValue::Double(f64::INFINITY);
        let neg_inf = DfValue::Double(f64::NEG_INFINITY);
        let nan = DfValue::Double(f64::NAN);
        let one = DfValue::Double(1.0);
        let zero = DfValue::Double(0.0);

        assert_eq!((&inf + &one).unwrap(), inf);
        assert_eq!((&inf - &one).unwrap(), inf);
        assert_eq!((&nan + &one).unwrap(), nan);

        // Postgres: inf - inf, inf / inf and inf * 0 are all NaN.
        assert_eq!((&inf - &inf).unwrap(), nan);
        assert_eq!((&inf / &inf).unwrap(), nan);
        assert_eq!((&inf * &zero).unwrap(), nan);
        assert_eq!((&inf + &neg_inf).unwrap(), nan);
    }

    #[test]
    fn deeply_nested_json_roundtrip() -> Result<(), Box<dyn Error + Sync + Send>> {
        let nesting_level = 1_000_000;
        let original_value: String = (0..nesting_level)
            .map(|_| "[")
            .chain(["5"])
            .chain((0..nesting_level).map(|_| "]"))
            .collect();
        let value = DfValue::from_sql(&Type::JSON, original_value.as_bytes())?;
        assert_eq!(
            original_value,
            value.to_string(),
            "JSON data malformed during roundtrip"
        );
        Ok(())
    }

    #[test]
    fn try_from_dfvalue_for_jsonvalue_rejects_non_finite_floats() {
        // serde_json::Number::from_f64 returns None for NaN/Infinity. The
        // conversion surfaces an error rather than unwrap-panicking, so any
        // caller handing it a non-finite float gets a recoverable error.
        for f in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            JsonValue::try_from(DfValue::Double(f)).unwrap_err();
            JsonValue::try_from(DfValue::Float(f as f32)).unwrap_err();
        }
        // A finite float still converts to a JSON number.
        assert_eq!(
            JsonValue::try_from(DfValue::Double(1.5)).unwrap(),
            JsonValue::Number(serde_json::Number::from_f64(1.5).unwrap()),
        );
    }

    #[test]
    fn a_decimal_is_a_json_number_with_its_digits() {
        for digits in ["1.50", "-0.001", "12345678901234567890.5"] {
            let value = DfValue::from(Decimal::from_str(digits).unwrap());
            assert_eq!(
                JsonValue::try_from(value).unwrap().to_string(),
                digits,
                "{digits}"
            );
        }
    }

    #[test]
    #[allow(clippy::cognitive_complexity)]
    fn data_type_fungibility() {
        let hash = |dt: &DfValue| {
            use std::collections::hash_map::DefaultHasher;
            use std::hash::{Hash, Hasher};
            let mut s = DefaultHasher::new();
            dt.hash(&mut s);
            s.finish()
        };
        let json_serialize = |dt: &DfValue| -> DfValue {
            serde_json::from_str(&serde_json::to_string(dt).unwrap()).unwrap()
        };
        let bincode_serialize = |dt: &DfValue| -> DfValue {
            bincode::deserialize(&bincode::serialize(dt).unwrap()).unwrap()
        };

        _data_type_fungibility_test_eq(&|x: &DfValue| x.clone());
        _data_type_fungibility_test_eq(&hash);
        _data_type_fungibility_test_eq(&json_serialize);
        _data_type_fungibility_test_eq(&bincode_serialize);

        use std::convert::TryFrom;

        let txt1: DfValue = "hi".into();
        let txt12: DfValue = "no".into();
        let txt2: DfValue = DfValue::Text("hi".into());
        let text: DfValue = "this is a very long text indeed".into();
        let text2: DfValue = "this is another long text".into();
        let float = DfValue::Float(-8.99);
        let float2 = DfValue::Float(-8.98);
        let float_from_real: DfValue = DfValue::try_from(-8.99_f32).unwrap();
        let float_from_real2: DfValue = DfValue::try_from(-8.98_f32).unwrap();
        let double = DfValue::Double(-8.99);
        let double2 = DfValue::Double(-8.98);
        let double_from_real: DfValue = DfValue::try_from(-8.99_f64).unwrap();
        let double_from_real2: DfValue = DfValue::try_from(-8.98_f64).unwrap();
        let numeric = DfValue::from(Decimal::new(-899, 2)); // -8.99
        let numeric2 = DfValue::from(Decimal::new(-898, 2)); // -8.99
        let time = DfValue::TimestampTz(
            DateTime::from_timestamp(0, 42_000_000)
                .unwrap()
                .naive_utc()
                .into(),
        );
        let time2 = DfValue::TimestampTz(
            DateTime::from_timestamp(1, 42_000_000)
                .unwrap()
                .naive_utc()
                .into(),
        );
        let timestamp_tz = DfValue::from(
            FixedOffset::west_opt(18_000)
                .unwrap()
                .from_utc_datetime(&DateTime::from_timestamp(0, 42_000_000).unwrap().naive_utc()),
        );
        let timestamp_tz2 = DfValue::from(
            FixedOffset::west_opt(18_000)
                .unwrap()
                .from_utc_datetime(&DateTime::from_timestamp(1, 42_000_000).unwrap().naive_utc()),
        );
        let shrt = DfValue::Int(5);
        let shrt6 = DfValue::Int(6);
        let ushrt = DfValue::UnsignedInt(5);
        let ushrt6 = DfValue::UnsignedInt(6);
        let bytes = DfValue::ByteArray(Arc::new("hi".as_bytes().to_vec()));
        let bytes2 = DfValue::ByteArray(Arc::new(vec![0, 8, 39, 92, 101, 128]));
        let bits = DfValue::BitVector(Arc::new(BitVec::from_bytes("hi".as_bytes())));
        let bits2 = DfValue::BitVector(Arc::new(BitVec::from_bytes(&[0, 8, 39, 92, 100, 128])));

        use std::cmp::Ordering;
        assert_eq!(txt1.cmp(&txt1), Ordering::Equal);
        assert_eq!(txt2.cmp(&txt2), Ordering::Equal);
        assert_eq!(text.cmp(&text), Ordering::Equal);
        assert_eq!(shrt.cmp(&shrt), Ordering::Equal);
        assert_eq!(ushrt.cmp(&ushrt), Ordering::Equal);
        assert_eq!(float.cmp(&float), Ordering::Equal);
        assert_eq!(float_from_real.cmp(&float_from_real), Ordering::Equal);
        assert_eq!(double.cmp(&double), Ordering::Equal);
        assert_eq!(double_from_real.cmp(&double_from_real), Ordering::Equal);
        assert_eq!(numeric.cmp(&numeric), Ordering::Equal);
        assert_eq!(time.cmp(&time), Ordering::Equal);
        assert_eq!(bytes.cmp(&bytes), Ordering::Equal);
        assert_eq!(bits.cmp(&bits), Ordering::Equal);
        assert_eq!(timestamp_tz.cmp(&timestamp_tz), Ordering::Equal);

        // coercion
        assert_eq!(txt1.cmp(&txt2), Ordering::Equal);
        assert_eq!(txt2.cmp(&txt1), Ordering::Equal);
        // SELECT TIMESTAMP WITH TIME ZONE '2004-10-19 10:23:54+00' = TIMESTAMP '2004-10-19
        // 10:23:54';
        // ?column?
        // ----------
        // t
        assert_eq!(time.cmp(&timestamp_tz), Ordering::Equal);
        assert_eq!(timestamp_tz.cmp(&time), Ordering::Equal);

        // negation
        assert_ne!(txt1.cmp(&txt12), Ordering::Equal);
        assert_ne!(txt1.cmp(&text), Ordering::Equal);
        assert_ne!(txt1.cmp(&float), Ordering::Equal);
        assert_ne!(txt1.cmp(&float_from_real), Ordering::Equal);
        assert_ne!(txt1.cmp(&double), Ordering::Equal);
        assert_ne!(txt1.cmp(&double_from_real), Ordering::Equal);
        assert_ne!(txt1.cmp(&numeric), Ordering::Equal);
        assert_ne!(txt1.cmp(&time), Ordering::Equal);
        assert_ne!(txt1.cmp(&shrt), Ordering::Equal);
        assert_ne!(txt1.cmp(&ushrt), Ordering::Equal);
        assert_ne!(txt1.cmp(&bytes), Ordering::Equal);
        assert_ne!(txt1.cmp(&bits), Ordering::Equal);
        assert_ne!(txt1.cmp(&timestamp_tz), Ordering::Equal);

        assert_ne!(txt2.cmp(&txt12), Ordering::Equal);
        assert_ne!(txt2.cmp(&text), Ordering::Equal);
        assert_ne!(txt2.cmp(&float), Ordering::Equal);
        assert_ne!(txt2.cmp(&float_from_real), Ordering::Equal);
        assert_ne!(txt2.cmp(&double), Ordering::Equal);
        assert_ne!(txt2.cmp(&double_from_real), Ordering::Equal);
        assert_ne!(txt2.cmp(&numeric), Ordering::Equal);
        assert_ne!(txt2.cmp(&time), Ordering::Equal);
        assert_ne!(txt2.cmp(&shrt), Ordering::Equal);
        assert_ne!(txt2.cmp(&ushrt), Ordering::Equal);
        assert_ne!(txt2.cmp(&bytes), Ordering::Equal);
        assert_ne!(txt2.cmp(&bits), Ordering::Equal);
        assert_ne!(txt2.cmp(&timestamp_tz), Ordering::Equal);

        assert_ne!(text.cmp(&text2), Ordering::Equal);
        assert_ne!(text.cmp(&txt1), Ordering::Equal);
        assert_ne!(text.cmp(&txt2), Ordering::Equal);
        assert_ne!(text.cmp(&float), Ordering::Equal);
        assert_ne!(text.cmp(&float_from_real), Ordering::Equal);
        assert_ne!(text.cmp(&double), Ordering::Equal);
        assert_ne!(text.cmp(&double_from_real), Ordering::Equal);
        assert_ne!(text.cmp(&numeric), Ordering::Equal);
        assert_ne!(text.cmp(&time), Ordering::Equal);
        assert_ne!(text.cmp(&shrt), Ordering::Equal);
        assert_ne!(text.cmp(&ushrt), Ordering::Equal);
        assert_ne!(text.cmp(&bytes), Ordering::Equal);
        assert_ne!(text.cmp(&bits), Ordering::Equal);
        assert_ne!(text.cmp(&timestamp_tz), Ordering::Equal);

        assert_ne!(float.cmp(&float2), Ordering::Equal);
        assert_ne!(float_from_real.cmp(&float_from_real2), Ordering::Equal);
        assert_ne!(double.cmp(&double2), Ordering::Equal);
        assert_ne!(double_from_real.cmp(&double_from_real2), Ordering::Equal);
        assert_ne!(numeric.cmp(&numeric2), Ordering::Equal);
        assert_ne!(float.cmp(&txt1), Ordering::Equal);
        assert_ne!(float_from_real.cmp(&txt1), Ordering::Equal);
        assert_ne!(double.cmp(&txt1), Ordering::Equal);
        assert_ne!(double_from_real.cmp(&txt1), Ordering::Equal);
        assert_ne!(numeric.cmp(&txt1), Ordering::Equal);
        assert_ne!(float.cmp(&txt2), Ordering::Equal);
        assert_ne!(float_from_real.cmp(&txt2), Ordering::Equal);
        assert_ne!(double.cmp(&txt2), Ordering::Equal);
        assert_ne!(double_from_real.cmp(&txt2), Ordering::Equal);
        assert_ne!(numeric.cmp(&txt2), Ordering::Equal);
        assert_ne!(float.cmp(&text), Ordering::Equal);
        assert_ne!(float_from_real.cmp(&text), Ordering::Equal);
        assert_ne!(double.cmp(&text), Ordering::Equal);
        assert_ne!(double_from_real.cmp(&text), Ordering::Equal);
        assert_ne!(numeric.cmp(&text), Ordering::Equal);
        assert_ne!(float.cmp(&time), Ordering::Equal);
        assert_ne!(float_from_real.cmp(&time), Ordering::Equal);
        assert_ne!(double.cmp(&time), Ordering::Equal);
        assert_ne!(double_from_real.cmp(&time), Ordering::Equal);
        assert_ne!(numeric.cmp(&time), Ordering::Equal);
        assert_ne!(float.cmp(&shrt), Ordering::Equal);
        assert_ne!(float_from_real.cmp(&shrt), Ordering::Equal);
        assert_ne!(double.cmp(&shrt), Ordering::Equal);
        assert_ne!(double_from_real.cmp(&shrt), Ordering::Equal);
        assert_ne!(numeric.cmp(&shrt), Ordering::Equal);
        assert_ne!(float.cmp(&shrt), Ordering::Equal);
        assert_ne!(float_from_real.cmp(&shrt), Ordering::Equal);
        assert_ne!(double.cmp(&shrt), Ordering::Equal);
        assert_ne!(double_from_real.cmp(&shrt), Ordering::Equal);
        assert_ne!(float.cmp(&ushrt), Ordering::Equal);
        assert_ne!(float_from_real.cmp(&ushrt), Ordering::Equal);
        assert_ne!(double.cmp(&ushrt), Ordering::Equal);
        assert_ne!(double_from_real.cmp(&ushrt), Ordering::Equal);
        assert_ne!(numeric.cmp(&ushrt), Ordering::Equal);
        assert_ne!(float.cmp(&bytes), Ordering::Equal);
        assert_ne!(float_from_real.cmp(&bytes), Ordering::Equal);
        assert_ne!(double.cmp(&bytes), Ordering::Equal);
        assert_ne!(double_from_real.cmp(&bytes), Ordering::Equal);

        assert_ne!(time.cmp(&time2), Ordering::Equal);
        assert_ne!(time.cmp(&txt1), Ordering::Equal);
        assert_ne!(time.cmp(&txt2), Ordering::Equal);
        assert_ne!(time.cmp(&text), Ordering::Equal);
        assert_ne!(time.cmp(&float), Ordering::Equal);
        assert_ne!(time.cmp(&float_from_real), Ordering::Equal);
        assert_ne!(time.cmp(&double), Ordering::Equal);
        assert_ne!(time.cmp(&double_from_real), Ordering::Equal);
        assert_ne!(time.cmp(&numeric), Ordering::Equal);
        assert_ne!(time.cmp(&shrt), Ordering::Equal);
        assert_ne!(time.cmp(&ushrt), Ordering::Equal);
        assert_ne!(time.cmp(&bytes), Ordering::Equal);
        assert_ne!(time.cmp(&bits), Ordering::Equal);

        assert_ne!(shrt.cmp(&shrt6), Ordering::Equal);
        assert_ne!(shrt.cmp(&ushrt6), Ordering::Equal);
        assert_ne!(shrt.cmp(&txt1), Ordering::Equal);
        assert_ne!(shrt.cmp(&txt2), Ordering::Equal);
        assert_ne!(shrt.cmp(&text), Ordering::Equal);
        assert_ne!(shrt.cmp(&float), Ordering::Equal);
        assert_ne!(shrt.cmp(&float_from_real), Ordering::Equal);
        assert_ne!(shrt.cmp(&double), Ordering::Equal);
        assert_ne!(shrt.cmp(&double_from_real), Ordering::Equal);
        assert_ne!(shrt.cmp(&numeric), Ordering::Equal);
        assert_ne!(shrt.cmp(&time), Ordering::Equal);
        assert_ne!(shrt.cmp(&bytes), Ordering::Equal);
        assert_ne!(shrt.cmp(&bits), Ordering::Equal);
        assert_ne!(shrt.cmp(&timestamp_tz), Ordering::Equal);

        assert_ne!(ushrt.cmp(&shrt6), Ordering::Equal);
        assert_ne!(ushrt.cmp(&ushrt6), Ordering::Equal);
        assert_ne!(ushrt.cmp(&txt1), Ordering::Equal);
        assert_ne!(ushrt.cmp(&txt2), Ordering::Equal);
        assert_ne!(ushrt.cmp(&text), Ordering::Equal);
        assert_ne!(ushrt.cmp(&float), Ordering::Equal);
        assert_ne!(ushrt.cmp(&float_from_real), Ordering::Equal);
        assert_ne!(ushrt.cmp(&double), Ordering::Equal);
        assert_ne!(ushrt.cmp(&double_from_real), Ordering::Equal);
        assert_ne!(ushrt.cmp(&numeric), Ordering::Equal);
        assert_ne!(ushrt.cmp(&time), Ordering::Equal);
        assert_ne!(ushrt.cmp(&bytes), Ordering::Equal);
        assert_ne!(ushrt.cmp(&bits), Ordering::Equal);
        assert_ne!(ushrt.cmp(&timestamp_tz), Ordering::Equal);

        assert_ne!(bytes.cmp(&txt1), Ordering::Equal);
        assert_ne!(bytes.cmp(&txt2), Ordering::Equal);
        assert_ne!(bytes.cmp(&text), Ordering::Equal);
        assert_ne!(bytes.cmp(&float), Ordering::Equal);
        assert_ne!(bytes.cmp(&float_from_real), Ordering::Equal);
        assert_ne!(bytes.cmp(&double), Ordering::Equal);
        assert_ne!(bytes.cmp(&double_from_real), Ordering::Equal);
        assert_ne!(bytes.cmp(&time), Ordering::Equal);
        assert_ne!(bytes.cmp(&shrt6), Ordering::Equal);
        assert_ne!(bytes.cmp(&ushrt6), Ordering::Equal);
        assert_ne!(bytes.cmp(&bytes2), Ordering::Equal);
        assert_ne!(bytes.cmp(&bits), Ordering::Equal);
        assert_ne!(bytes.cmp(&timestamp_tz), Ordering::Equal);

        assert_ne!(bits.cmp(&txt1), Ordering::Equal);
        assert_ne!(bits.cmp(&txt2), Ordering::Equal);
        assert_ne!(bits.cmp(&text), Ordering::Equal);
        assert_ne!(bits.cmp(&float), Ordering::Equal);
        assert_ne!(bits.cmp(&float_from_real), Ordering::Equal);
        assert_ne!(bits.cmp(&double), Ordering::Equal);
        assert_ne!(bits.cmp(&double_from_real), Ordering::Equal);
        assert_ne!(bits.cmp(&time), Ordering::Equal);
        assert_ne!(bits.cmp(&shrt6), Ordering::Equal);
        assert_ne!(bits.cmp(&ushrt6), Ordering::Equal);
        assert_ne!(bits.cmp(&bytes), Ordering::Equal);
        assert_ne!(bits.cmp(&timestamp_tz), Ordering::Equal);
        assert_ne!(bits.cmp(&bits2), Ordering::Equal);

        assert_ne!(timestamp_tz.cmp(&txt1), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&txt2), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&text), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&float), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&float_from_real), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&double), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&double_from_real), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&shrt6), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&ushrt6), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&bytes), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&bits), Ordering::Equal);
        assert_ne!(timestamp_tz.cmp(&timestamp_tz2), Ordering::Equal);

        // Test invariants
        // 1. Text types always > everything else
        // 2. Double & float comparable directly with int
        let int1 = DfValue::Int(1);
        let float1 = DfValue::Float(1.2);
        let float2 = DfValue::Float(0.8);
        let double1 = DfValue::Double(1.2);
        let double2 = DfValue::Double(0.8);
        let numeric1 = DfValue::from(Decimal::new(12, 1));
        let numeric2 = DfValue::from(Decimal::new(8, 1));
        assert_eq!(txt1.cmp(&int1), Ordering::Greater);
        assert_eq!(int1.cmp(&txt1), Ordering::Less);
        assert_eq!(txt1.cmp(&double1), Ordering::Greater);
        assert_eq!(float1.cmp(&txt1), Ordering::Less);
        assert_eq!(float1.cmp(&int1), Ordering::Greater);
        assert_eq!(float2.cmp(&int1), Ordering::Less);
        assert_eq!(double1.cmp(&txt1), Ordering::Less);
        assert_eq!(double1.cmp(&int1), Ordering::Greater);
        assert_eq!(double2.cmp(&int1), Ordering::Less);
        assert_eq!(numeric.cmp(&txt1), Ordering::Greater);
        assert_eq!(numeric1.cmp(&int1), Ordering::Greater);
        assert_eq!(numeric2.cmp(&int1), Ordering::Less);
    }

    #[test]
    fn array_sql_type() {
        let arr = DfValue::from(vec![DfValue::None, DfValue::from(1)]);
        assert_eq!(
            arr.sql_type(),
            Some(SqlType::Array(Box::new(SqlType::BigInt(None))))
        );
    }

    #[test]
    fn mysql_number_literals() {
        let value = |s: &str| {
            DfValue::try_from_dialect(&Literal::Number(s.into()), readyset_sql::Dialect::MySQL)
                .unwrap()
        };
        for s in [
            "2.5",
            "2.50",
            "02.5",
            ".5",
            "5.",
            "18446744073709551616",
            "1234567890123456789012345678901234567890123456789012345678901234567890.5",
            "0.1234567890123456789012345678901234567890",
        ] {
            assert_eq!(
                value(s),
                DfValue::from(Decimal::from_str(s).unwrap()),
                "{s}"
            );
        }
        for s in ["2.5e0", "2.5E0", "25e-1", ".25e1", "1.e5", "2.5e+0", "1e3"] {
            assert_eq!(value(s), DfValue::Double(s.parse().unwrap()), "{s}");
        }
    }

    mod coerce_to {
        use readyset_util::arbitrary::{
            arbitrary_naive_date, arbitrary_naive_date_time, arbitrary_naive_time,
        };
        use test_strategy::proptest;

        use super::*;

        #[tags(no_retry)]
        #[proptest]
        fn same_type_is_identity(dt: DfValue) {
            prop_assume!(dt.is_homogeneous());

            let ty = dt.infer_dataflow_type();
            prop_assume!(ty.is_strictly_known());

            assert_eq!(
                dt.coerce_to(&ty, &DfType::Unknown),
                Ok(dt),
                "coerce to {ty:?}"
            );
        }

        #[tags(no_retry)]
        #[proptest]
        fn unknown_to_unknown(value: DfValue) {
            assert_eq!(
                value.coerce_to(&DfType::Unknown, &DfType::Unknown),
                Ok(value)
            );
        }

        #[tags(no_retry)]
        #[proptest]
        fn parse_timestamps(#[strategy(arbitrary_naive_date_time())] ndt: NaiveDateTime) {
            let subsecond_digits = Dialect::DEFAULT_MYSQL.default_subsecond_digits();
            let expected = DfValue::from(ndt);
            let input = DfValue::from(ndt.format(crate::timestamp::TIMESTAMP_FORMAT).to_string());

            let result = input
                .coerce_to(&DfType::Timestamp { subsecond_digits }, &DfType::Unknown)
                .unwrap();

            assert_eq!(result, expected);
        }

        #[tags(no_retry)]
        #[proptest]
        fn parse_times(#[strategy(arbitrary_naive_time())] nt: NaiveTime) {
            let subsecond_digits = Dialect::DEFAULT_MYSQL.default_subsecond_digits();
            let expected = DfValue::from(nt);
            let input = DfValue::from(nt.format(TIME_FORMAT).to_string());
            let result = input
                .coerce_to(&DfType::Time { subsecond_digits }, &DfType::Unknown)
                .unwrap();
            assert_eq!(result, expected);
        }

        #[tags(no_retry)]
        #[proptest]
        fn parse_datetimes(#[strategy(arbitrary_naive_date())] nd: NaiveDate) {
            let subsecond_digits = Dialect::DEFAULT_MYSQL.default_subsecond_digits();
            let dt = NaiveDateTime::new(nd, NaiveTime::from_hms_opt(12, 0, 0).unwrap());
            let expected = DfValue::from(dt);
            let input = DfValue::from(dt.format(crate::timestamp::TIMESTAMP_FORMAT).to_string());

            let result = input
                .coerce_to(&DfType::DateTime { subsecond_digits }, &DfType::Unknown)
                .unwrap();

            assert_eq!(result, expected);
        }

        #[tags(no_retry)]
        #[proptest]
        fn parse_dates(#[strategy(arbitrary_naive_date())] nd: NaiveDate) {
            let expected = DfValue::from(NaiveDateTime::new(
                nd,
                NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
            ));
            let input = DfValue::from(nd.format(crate::timestamp::DATE_FORMAT).to_string());
            let result = input.coerce_to(&DfType::Date, &DfType::Unknown).unwrap();
            assert_eq!(result, expected);
        }

        #[test]
        fn timestamp_surjections() {
            let subsecond_digits = Dialect::DEFAULT_MYSQL.default_subsecond_digits();
            let input = DfValue::from(
                NaiveDate::from_ymd_opt(2021, 3, 17)
                    .unwrap()
                    .and_hms_opt(11, 34, 56)
                    .unwrap(),
            );
            assert_eq!(
                input.coerce_to(&DfType::Date, &DfType::Unknown).unwrap(),
                NaiveDate::from_ymd_opt(2021, 3, 17).unwrap().into()
            );
            assert_eq!(
                input
                    .coerce_to(&DfType::Time { subsecond_digits }, &DfType::Unknown)
                    .unwrap(),
                NaiveTime::from_hms_opt(11, 34, 56).unwrap().into()
            );
        }

        #[tags(no_retry)]
        #[proptest]
        fn timestamp_to_datetime(
            #[strategy(arbitrary_naive_date_time())] ndt: NaiveDateTime,
            subsecond_digits: Option<u16>,
        ) {
            let subsecond_digits = subsecond_digits
                .unwrap_or_else(|| Dialect::DEFAULT_MYSQL.default_subsecond_digits());
            let input = DfValue::from(ndt);
            assert_eq!(
                input
                    .clone()
                    .coerce_to(&DfType::DateTime { subsecond_digits }, &DfType::Unknown)
                    .unwrap(),
                input
            );
        }

        macro_rules! int_conversion {
            ($name: ident, $from: ty, $to: ty, $df_type: expr) => {
                #[tags(no_retry)]
                #[proptest]
                fn $name(source: $to) {
                    let input = <$from>::try_from(source);
                    prop_assume!(input.is_ok());
                    assert_eq!(
                        DfValue::from(input.unwrap())
                            .coerce_to(&$df_type, &DfType::Unknown)
                            .unwrap(),
                        DfValue::from(source)
                    );
                }
            };
        }

        int_conversion!(int_to_tinyint, i32, i8, DfType::TinyInt);
        int_conversion!(int_to_unsigned_tinyint, i32, u8, DfType::UnsignedTinyInt);
        int_conversion!(int_to_smallint, i32, i16, DfType::SmallInt);
        int_conversion!(int_to_unsigned_smallint, i32, u16, DfType::UnsignedSmallInt);
        int_conversion!(bigint_to_tinyint, i64, i8, DfType::TinyInt);
        int_conversion!(bigint_to_unsigned_tinyint, i64, u8, DfType::UnsignedTinyInt);
        int_conversion!(bigint_to_smallint, i64, i16, DfType::SmallInt);
        int_conversion!(
            bigint_to_unsigned_smallint,
            i64,
            u16,
            DfType::UnsignedSmallInt
        );
        int_conversion!(bigint_to_int, i64, i32, DfType::Int);
        int_conversion!(bigint_to_unsigned_bigint, i64, u64, DfType::UnsignedBigInt);

        macro_rules! real_conversion {
            ($name: ident, $from: ty, $to: ty, $df_type: expr) => {
                #[tags(no_retry)]
                #[proptest]
                fn $name(source: $from) {
                    if (source as $to).is_finite() {
                        assert_eq!(
                            DfValue::try_from(source)
                                .unwrap()
                                .coerce_to(&$df_type, &DfType::Unknown)
                                .unwrap(),
                            DfValue::try_from(source as $to).unwrap()
                        );
                    } else if source.is_finite() {
                        // Narrowing a finite value into a non-finite one is an overflow.
                        assert!(DfValue::try_from(source)
                            .unwrap()
                            .coerce_to(&$df_type, &DfType::Unknown)
                            .is_err());
                    } else {
                        // A source that is already non-finite converts to the same value.
                        assert_eq!(
                            DfValue::try_from(source)
                                .unwrap()
                                .coerce_to(&$df_type, &DfType::Unknown)
                                .unwrap(),
                            DfValue::try_from(source as $to).unwrap()
                        );
                    }
                }
            };
        }

        real_conversion!(float_to_double, f32, f64, DfType::Double);

        real_conversion!(double_to_float, f64, f32, DfType::Float);

        #[tags(no_retry)]
        #[proptest]
        fn char_equal_length(#[strategy("a{1,30}")] text: String) {
            let input = DfValue::from(text.as_str());
            let intermediate = DfType::Char(u16::try_from(text.len()).unwrap(), Collation::Utf8);
            let result = input.coerce_to(&intermediate, &DfType::Unknown).unwrap();
            assert_eq!(String::try_from(&result).unwrap().as_str(), text.as_str());
        }

        #[test]
        fn text_to_json() {
            let input = DfValue::from("{\"name\": \"John Doe\", \"age\": 43, \"phones\": [\"+44 1234567\", \"+44 2345678\"] }");
            let result = input.coerce_to(&DfType::Json, &DfType::Unknown).unwrap();
            assert_eq!(input, result);

            let result = input.coerce_to(&DfType::Jsonb, &DfType::Unknown).unwrap();
            assert_eq!(input, result);

            let input = DfValue::from("not a json");
            let result = input.coerce_to(&DfType::Json, &DfType::Unknown);
            result.unwrap_err();

            let result = input.coerce_to(&DfType::Jsonb, &DfType::Unknown);
            result.unwrap_err();
        }

        #[test]
        fn text_to_macaddr() {
            let input = DfValue::from("12:34:56:ab:cd:ef");
            let result = input.coerce_to(&DfType::MacAddr, &DfType::Unknown).unwrap();
            assert_eq!(input, result);
        }

        #[test]
        fn int_to_text() {
            assert_eq!(
                DfValue::from(20070523i64)
                    .coerce_to(&DfType::DEFAULT_TEXT, &DfType::Unknown)
                    .unwrap(),
                DfValue::from("20070523"),
            );
            assert_eq!(
                DfValue::from(20070523i64)
                    .coerce_to(&DfType::VarChar(2, Collation::Utf8), &DfType::Unknown)
                    .unwrap(),
                DfValue::from("20"),
            );
            assert_eq!(
                DfValue::from(20070523i64)
                    .coerce_to(&DfType::Char(10, Collation::Utf8), &DfType::Unknown)
                    .unwrap(),
                DfValue::from("20070523  "),
            );
        }

        #[test]
        fn bool_to_text() {
            let cast = |b: bool, to_ty: &DfType, dialect: Dialect| {
                DfValue::from(b)
                    .coerce_to_with_dialect(to_ty, &DfType::Bool, dialect)
                    .unwrap()
            };
            let postgres = Dialect::DEFAULT_POSTGRESQL;
            assert_eq!(
                cast(true, &DfType::DEFAULT_TEXT, postgres),
                DfValue::from("true")
            );
            assert_eq!(
                cast(false, &DfType::DEFAULT_TEXT, postgres),
                DfValue::from("false")
            );
            let varchar = DfType::VarChar(2, Collation::Utf8);
            assert_eq!(cast(false, &varchar, postgres), DfValue::from("fa"));
            let mysql = Dialect::DEFAULT_MYSQL;
            assert_eq!(cast(true, &DfType::DEFAULT_TEXT, mysql), DfValue::from("1"));
            assert_eq!(cast(false, &varchar, mysql), DfValue::from("0"));
        }

        #[test]
        fn int_to_date_time() {
            let subsecond_digits = Dialect::DEFAULT_MYSQL.default_subsecond_digits();

            assert_eq!(
                DfValue::from(20070523i64)
                    .coerce_to(&DfType::Date, &DfType::Unknown)
                    .unwrap(),
                DfValue::from(NaiveDate::from_ymd_opt(2007, 5, 23).unwrap())
            );

            assert_eq!(
                DfValue::from(70523u64)
                    .coerce_to(&DfType::Date, &DfType::Unknown)
                    .unwrap(),
                DfValue::from(NaiveDate::from_ymd_opt(2007, 5, 23).unwrap())
            );

            assert_eq!(
                DfValue::from(19830905132800i64)
                    .coerce_to(&DfType::Timestamp { subsecond_digits }, &DfType::Unknown)
                    .unwrap(),
                DfValue::from(
                    NaiveDate::from_ymd_opt(1983, 9, 5)
                        .unwrap()
                        .and_hms_opt(13, 28, 00)
                        .unwrap()
                )
            );

            assert_eq!(
                DfValue::from(830905132800u64)
                    .coerce_to(&DfType::DateTime { subsecond_digits }, &DfType::Unknown)
                    .unwrap(),
                DfValue::from(
                    NaiveDate::from_ymd_opt(1983, 9, 5)
                        .unwrap()
                        .and_hms_opt(13, 28, 00)
                        .unwrap()
                )
            );

            assert_eq!(
                DfValue::from(101112i64)
                    .coerce_to(&DfType::Time { subsecond_digits }, &DfType::Unknown)
                    .unwrap(),
                DfValue::from(MySqlTime::from_hmsus(true, 10, 11, 12, 0))
            );

            // Negative integer: MySQL CAST(-101112 AS TIME) → -10:11:12
            assert_eq!(
                DfValue::from(-101112i64)
                    .coerce_to(&DfType::Time { subsecond_digits }, &DfType::Unknown)
                    .unwrap(),
                DfValue::from(MySqlTime::from_hmsus(false, 10, 11, 12, 0))
            );

            // Negative small values: CAST(-1 AS TIME) → -00:00:01
            assert_eq!(
                DfValue::from(-1i64)
                    .coerce_to(&DfType::Time { subsecond_digits }, &DfType::Unknown)
                    .unwrap(),
                DfValue::from(MySqlTime::from_hmsus(false, 0, 0, 1, 0))
            );

            // CAST(-100 AS TIME) → -00:01:00
            assert_eq!(
                DfValue::from(-100i64)
                    .coerce_to(&DfType::Time { subsecond_digits }, &DfType::Unknown)
                    .unwrap(),
                DfValue::from(MySqlTime::from_hmsus(false, 0, 1, 0, 0))
            );

            // Negative zero: CAST(-0 AS TIME) → 00:00:00 (positive)
            assert_eq!(
                DfValue::from(0i64)
                    .coerce_to(&DfType::Time { subsecond_digits }, &DfType::Unknown)
                    .unwrap(),
                DfValue::from(MySqlTime::from_hmsus(true, 0, 0, 0, 0))
            );

            // Negative with invalid seconds: CAST(-101161 AS TIME) → NULL
            DfValue::from(-101161i64)
                .coerce_to(&DfType::Time { subsecond_digits }, &DfType::Unknown)
                .unwrap_err();

            // Negative with invalid minutes: CAST(-106100 AS TIME) → NULL
            DfValue::from(-106100i64)
                .coerce_to(&DfType::Time { subsecond_digits }, &DfType::Unknown)
                .unwrap_err();
        }

        #[test]
        fn text_to_uuid() {
            let input = DfValue::from(uuid::Uuid::new_v4().to_string());
            let result = input.coerce_to(&DfType::Uuid, &DfType::Unknown).unwrap();
            assert_eq!(input, result);
        }

        macro_rules! bool_conversion {
            ($name: ident, $ty: ty) => {
                #[tags(no_retry)]
                #[proptest]
                fn $name(input: $ty) {
                    let input_dt = DfValue::from(input);
                    let result = input_dt.coerce_to(&DfType::Bool, &DfType::Unknown).unwrap();
                    let expected = DfValue::from(input != 0);
                    assert_eq!(result, expected);
                }
            };
        }

        bool_conversion!(i8_to_bool, i8);
        bool_conversion!(u8_to_bool, u8);
        bool_conversion!(i16_to_bool, i16);
        bool_conversion!(u16_to_bool, u16);
        bool_conversion!(i32_to_bool, i32);
        bool_conversion!(u32_to_bool, u32);
        bool_conversion!(i64_to_bool, i64);
        bool_conversion!(u64_to_bool, u64);

        #[test]
        fn string_to_array() {
            let input = DfValue::from(r#"{"a", "b", "c"}"#);
            let res = input
                .coerce_to(
                    &DfType::Array(Box::new(DfType::DEFAULT_TEXT)),
                    &DfType::Unknown,
                )
                .unwrap();
            assert_eq!(
                res,
                DfValue::from(vec![
                    DfValue::from("a"),
                    DfValue::from("b"),
                    DfValue::from("c"),
                ])
            )
        }

        #[test]
        fn string_array_to_string() {
            let input = DfValue::from(vec![
                DfValue::from("a"),
                DfValue::from("b"),
                DfValue::from("c"),
                DfValue::from("d"),
                DfValue::from("e"),
                DfValue::from("f"),
            ]);
            let res = input
                .coerce_to(&DfType::DEFAULT_TEXT, &DfType::Unknown)
                .unwrap();
            assert_eq!(res, DfValue::from("{a,b,c,d,e,f}"))
        }

        #[test]
        fn int_array_to_string() {
            let input = DfValue::from(vec![
                DfValue::from(1),
                DfValue::from(2),
                DfValue::from(3),
                DfValue::from(4),
                DfValue::from(5),
                DfValue::from(6),
            ]);
            let res = input
                .coerce_to(&DfType::DEFAULT_TEXT, &DfType::Unknown)
                .unwrap();
            assert_eq!(res, DfValue::from(r#"{1,2,3,4,5,6}"#),)
        }

        #[test]
        fn array_coercing_values() {
            let input = DfValue::from(r#"{1, 2, 3}"#);
            let res = input
                .coerce_to(
                    &DfType::Array(Box::new(DfType::DEFAULT_TEXT)),
                    &DfType::Unknown,
                )
                .unwrap();
            assert_eq!(
                res,
                DfValue::from(vec![
                    DfValue::from("1"),
                    DfValue::from("2"),
                    DfValue::from("3"),
                ])
            )
        }

        #[test]
        fn two_d_array_coercing_values() {
            let input = DfValue::from(r#"[0:1][0:1]={{1, 2}, {3, 4}}"#);
            let res = input
                .coerce_to(
                    &DfType::Array(Box::new(DfType::DEFAULT_TEXT)),
                    &DfType::Unknown,
                )
                .unwrap();
            assert_eq!(
                res,
                DfValue::from(
                    crate::Array::from_lower_bounds_and_contents(
                        vec![0, 0],
                        ArrayD::from_shape_vec(
                            IxDyn(&[2, 2]),
                            vec![
                                DfValue::from("1"),
                                DfValue::from("2"),
                                DfValue::from("3"),
                                DfValue::from("4"),
                            ]
                        )
                        .unwrap()
                    )
                    .unwrap()
                )
            )
        }

        #[test]
        fn enum_coercions() {
            let variants = ["red", "yellow", "green"];
            let enum_ty = DfType::from_enum_variants(variants.into_iter().map(Into::into), None);

            // Test conversions from enums to strings
            for dv in [DfValue::Int(2), DfValue::UnsignedInt(2)] {
                assert_eq!(
                    "yellow",
                    dv.coerce_to(&DfType::DEFAULT_TEXT, &enum_ty)
                        .unwrap()
                        .to_string()
                )
            }

            // Test conversion of invalid enum indices to the empty string
            for i in [-1, 0, 4] {
                assert_eq!(
                    "",
                    DfValue::Int(i)
                        .coerce_to(&DfType::DEFAULT_TEXT, &enum_ty)
                        .unwrap()
                        .to_string()
                );
            }

            // Test coercion of out-of-range integers to enum
            for i in [-1, 0, 4] {
                let dv = DfValue::Int(i)
                    .coerce_to(&enum_ty, &DfType::Unknown)
                    .unwrap();
                assert_eq!(0, <u32>::try_from(dv).unwrap());
            }

            // Test valid coercions from other number types to enums
            let from_vals = [
                DfValue::Int(3),
                DfValue::UnsignedInt(3),
                DfValue::Float(3.0),
                DfValue::Float(3.1),
                DfValue::Float(3.9),
                DfValue::Double(3.0),
                DfValue::Double(3.1),
                DfValue::Double(3.9),
                DfValue::Numeric(Arc::new(Decimal::new(3, 0))),
                DfValue::Numeric(Arc::new(Decimal::new(31, 1))),
                DfValue::Numeric(Arc::new(Decimal::new(39, 1))),
            ];
            for dv in from_vals {
                assert_eq!(
                    DfValue::Int(3),
                    dv.coerce_to(&enum_ty, &DfType::Unknown).unwrap()
                );
            }

            // Test out-of-range coercion for non-integer types
            let from_vals = [
                DfValue::Float(4.0),
                DfValue::Float(4.1),
                DfValue::Float(0.0),
                DfValue::Float(0.1),
                DfValue::Float(0.9),
                DfValue::Float(-0.1),
                DfValue::Float(-1.0),
                DfValue::Float(f32::MAX),
                DfValue::Double(4.0),
                DfValue::Double(4.1),
                DfValue::Double(0.0),
                DfValue::Double(0.1),
                DfValue::Double(0.9),
                DfValue::Double(-0.1),
                DfValue::Double(-1.0),
                DfValue::Double(f64::MAX),
                DfValue::Numeric(Arc::new(Decimal::new(4, 0))),
                DfValue::Numeric(Arc::new(Decimal::new(41, 1))),
                DfValue::Numeric(Arc::new(Decimal::new(0, 0))),
                DfValue::Numeric(Arc::new(Decimal::new(1, 1))),
                DfValue::Numeric(Arc::new(Decimal::new(9, 1))),
                DfValue::Numeric(Arc::new(Decimal::new(-1, 1))),
                DfValue::Numeric(Arc::new(Decimal::new(-1, 0))),
                DfValue::Numeric(Arc::new(Decimal::MAX)),
            ];
            for dv in from_vals {
                let result = dv.coerce_to(&enum_ty, &DfType::Unknown).unwrap();
                assert_eq!(0, <u32>::try_from(result).unwrap());
            }

            // Test coercion from enum to text types with length limits

            let result = DfValue::Int(2)
                .coerce_to(&DfType::Char(3, Collation::Utf8), &enum_ty)
                .unwrap();
            assert_eq!("yel", result.to_string());

            let result = DfValue::Int(2)
                .coerce_to(&DfType::VarChar(3, Collation::Utf8), &enum_ty)
                .unwrap();
            assert_eq!("yel", result.to_string());

            let result = DfValue::Int(2)
                .coerce_to(&DfType::Char(10, Collation::Utf8), &enum_ty)
                .unwrap();
            assert_eq!("yellow    ", result.to_string());

            let no_change_tys = [
                DfType::VarChar(10, Collation::Utf8),
                // FIXME(ENG-1839)
                // DfType::Char(None, Collation::Utf8, Dialect::DEFAULT_MYSQL),
                DfType::DEFAULT_TEXT,
            ];

            for to_ty in no_change_tys {
                let result = DfValue::Int(2).coerce_to(&to_ty, &enum_ty).unwrap();
                assert_eq!("yellow", result.to_string());
            }
        }

        #[test]
        fn byte_array_to_mysql_point() {
            let bytes = DfValue::ByteArray(Arc::new(vec![0u8; 25]));
            let result = bytes.coerce_to(&DfType::Point, &DfType::Unknown).unwrap();
            assert_eq!(result, bytes);
        }

        #[test]
        fn byte_array_to_postgis_point() {
            let bytes = DfValue::ByteArray(Arc::new(vec![0u8; 21]));
            let result = bytes
                .coerce_to(&DfType::PostgisPoint, &DfType::Unknown)
                .unwrap();
            assert_eq!(result, bytes);
        }

        #[test]
        fn byte_array_to_postgis_polygon() {
            let bytes = DfValue::ByteArray(Arc::new(vec![0u8; 50]));
            let result = bytes
                .coerce_to(&DfType::PostgisPolygon, &DfType::Unknown)
                .unwrap();
            assert_eq!(result, bytes);
        }

        #[test]
        fn int_to_unknown() {
            assert_eq!(
                DfValue::from(1u64)
                    .coerce_to(&DfType::Unknown, &DfType::UnsignedBigInt)
                    .unwrap(),
                DfValue::from(1u64)
            );
            assert_eq!(
                DfValue::from(vec![DfValue::from(1u64)])
                    .coerce_to(
                        &DfType::Array(Box::new(DfType::Unknown)),
                        &DfType::Array(Box::new(DfType::UnsignedBigInt))
                    )
                    .unwrap(),
                DfValue::from(vec![DfValue::from(1u64)])
            );
        }

        #[test]
        fn bitvector_coerce_to_varbit_unlimited() {
            let bv = DfValue::BitVector(Arc::new(BitVec::from_elem(100, true)));
            assert_eq!(
                bv.coerce_to(&DfType::VarBit(None), &DfType::Unknown)
                    .unwrap(),
                DfValue::BitVector(Arc::new(BitVec::from_elem(100, true)))
            );
        }

        #[test]
        fn bitvector_coerce_to_varbit_within_limit() {
            let bv = DfValue::BitVector(Arc::new(BitVec::from_elem(8, true)));
            assert_eq!(
                bv.coerce_to(&DfType::VarBit(Some(10)), &DfType::Unknown)
                    .unwrap(),
                DfValue::BitVector(Arc::new(BitVec::from_elem(8, true)))
            );
        }

        #[test]
        fn bitvector_coerce_to_varbit_exceeds_limit() {
            let bv = DfValue::BitVector(Arc::new(BitVec::from_elem(16, true)));
            bv.coerce_to(&DfType::VarBit(Some(8)), &DfType::Unknown)
                .unwrap_err();
        }

        #[test]
        fn bitvector_coerce_to_varbit_exact_limit() {
            // Exactly at the limit should succeed
            let bv = DfValue::BitVector(Arc::new(BitVec::from_elem(8, true)));
            assert_eq!(
                bv.coerce_to(&DfType::VarBit(Some(8)), &DfType::Unknown)
                    .unwrap(),
                DfValue::BitVector(Arc::new(BitVec::from_elem(8, true)))
            );
        }

        #[test]
        fn bitvector_coerce_to_bit() {
            let bv = DfValue::BitVector(Arc::new(BitVec::from_elem(8, true)));
            assert_eq!(
                bv.coerce_to(&DfType::Bit(8), &DfType::Unknown).unwrap(),
                DfValue::BitVector(Arc::new(BitVec::from_elem(8, true)))
            );
        }

        #[test]
        fn bitvector_coerce_to_bit_length_mismatch_currently_allowed() {
            // TODO: Bit(n) should reject vectors of length != n (see TODO in coerce_to)
            let bv = DfValue::BitVector(Arc::new(BitVec::from_elem(4, true)));
            bv.coerce_to(&DfType::Bit(8), &DfType::Unknown).unwrap();
        }

        macro_rules! check_comparison {
            ($a:expr, $ty:expr, invalid $(,)?) => {
                match $a.coerce_for_comparison(&$ty) {
                    Ok(v) => panic!("Expected error, got {v:?}"),
                    Err(err) => assert!(
                        matches!(err, ReadySetError::DfValueConversionError { .. }),
                        "Unexpected error: {err}"
                    ),
                }
            };
            ($a:expr, $ty:expr, $($b:expr $(,)?)+) => {
                let a = $a
                    .coerce_for_comparison(&$ty)
                    .expect("Failed to coerce value");
                $(
                    assert_eq!(a, $b);
                )+
            };
        }

        #[test]
        fn numeric_coerce_for_comparison_rejects_fractional() {
            check_comparison!(
                DfValue::Numeric(Decimal::try_from(42.1).unwrap().into()),
                DfType::BigInt,
                invalid,
            );
        }

        #[test]
        fn float_coerce_for_comparison_rejects_fractional() {
            // Fractional floats must be rejected when comparing to int types,
            // not silently rounded via coerce_to
            check_comparison!(DfValue::Float(42.1), DfType::BigInt, invalid);
            check_comparison!(DfValue::Double(42.1), DfType::BigInt, invalid);
            check_comparison!(DfValue::Float(42.1), DfType::Int, invalid);
            check_comparison!(DfValue::Double(42.1), DfType::TinyInt, invalid);
            check_comparison!(DfValue::Float(42.1), DfType::UnsignedBigInt, invalid);
            check_comparison!(DfValue::Double(42.1), DfType::UnsignedInt, invalid);
        }

        #[test]
        fn float_coerce_for_comparison_allows_whole() {
            check_comparison!(DfValue::Float(42.0), DfType::BigInt, DfValue::Int(42),);
            check_comparison!(DfValue::Double(42.0), DfType::BigInt, DfValue::Int(42),);
            check_comparison!(
                DfValue::Float(42.0),
                DfType::UnsignedBigInt,
                DfValue::UnsignedInt(42),
            );
            check_comparison!(
                DfValue::Double(42.0),
                DfType::UnsignedInt,
                DfValue::UnsignedInt(42),
            );
        }

        #[test]
        fn numeric_coerce_for_comparison_allows_whole() {
            check_comparison!(
                DfValue::Numeric(Decimal::try_from(42.0).unwrap().into()),
                DfType::BigInt,
                DfValue::Int(42),
            );
            check_comparison!(
                DfValue::Numeric(Decimal::try_from(42.0).unwrap().into()),
                DfType::UnsignedBigInt,
                DfValue::UnsignedInt(42),
            );
        }

        #[test]
        fn text_coerce_for_comparison_rejects_fractional() {
            check_comparison!(DfValue::from("3.14"), DfType::BigInt, invalid);
            check_comparison!(
                DfValue::TinyText(TinyText::from_arr(b"3.14")),
                DfType::BigInt,
                invalid,
            );
        }

        #[test]
        fn text_coerce_for_comparison_allows_whole() {
            check_comparison!(DfValue::from("42"), DfType::BigInt, DfValue::Int(42));
            check_comparison!(
                DfValue::TinyText(TinyText::from_arr(b"42")),
                DfType::BigInt,
                DfValue::Int(42),
            );
        }

        #[test]
        fn string_coerce_for_comparison_uses_its_numeric_value() {
            for (s, ty, number) in [
                ("3e1", DfType::Int, Some(30)),
                ("3.0", DfType::Int, Some(3)),
                ("3.1", DfType::Int, None),
                ("3.5", DfType::Int, None),
                ("3.5", DfType::SmallInt, None),
                ("300e-2", DfType::TinyInt, Some(3)),
                ("abc", DfType::Int, None),
                ("9007199254740993", DfType::BigInt, Some(9007199254740993)),
            ] {
                for value in [
                    DfValue::from(s),
                    DfValue::ByteArray(Arc::new(s.as_bytes().to_vec())),
                ] {
                    match number {
                        Some(number) => {
                            check_comparison!(value, ty, DfValue::Int(number));
                        }
                        None => {
                            check_comparison!(value, ty, invalid);
                        }
                    }
                }
            }
        }

        #[test]
        fn byte_array_coerce_for_comparison_binary() {
            // ByteArray → Binary should return as-is without padding
            let bytes = DfValue::ByteArray(Arc::new(vec![1, 2, 3]));
            check_comparison!(bytes.clone(), DfType::Binary(10), bytes.clone());
            check_comparison!(bytes.clone(), DfType::VarBinary(10), bytes);
        }

        #[test]
        fn text_coerce_for_comparison_binary() {
            // Text → Binary should convert to raw bytes
            check_comparison!(
                DfValue::from("abc"),
                DfType::Binary(10),
                DfValue::ByteArray(Arc::new(b"abc".to_vec())),
            );
            check_comparison!(
                DfValue::TinyText(TinyText::from_arr(b"abc")),
                DfType::VarBinary(10),
                DfValue::ByteArray(Arc::new(b"abc".to_vec())),
            );
        }

        #[test]
        fn integer_out_of_range_for_its_type_is_compared_as_is() {
            check_comparison!(
                DfValue::Int(5_000_000_000),
                DfType::Int,
                DfValue::Int(5_000_000_000)
            );
            check_comparison!(DfValue::Int(40_000), DfType::SmallInt, DfValue::Int(40_000));
            check_comparison!(DfValue::Int(-1), DfType::UnsignedInt, DfValue::Int(-1));
            check_comparison!(DfValue::Int(3), DfType::SmallInt, DfValue::Int(3));
        }

        #[test]
        fn text_longer_than_its_type_is_compared_without_truncating() {
            let utf8 = Collation::Utf8;
            check_comparison!(
                DfValue::from("abcd"),
                DfType::VarChar(3, utf8),
                DfValue::from("abcd")
            );
            check_comparison!(
                DfValue::from(b"abcd".to_vec()),
                DfType::VarChar(3, utf8),
                DfValue::from("abcd")
            );
            check_comparison!(
                DfValue::from("abc"),
                DfType::VarChar(3, utf8),
                DfValue::from("abc")
            );
            check_comparison!(
                DfValue::from("abcd"),
                DfType::Char(3, utf8),
                DfValue::from("abcd")
            );
            check_comparison!(
                DfValue::from("abc  "),
                DfType::Char(3, utf8),
                DfValue::from("abc")
            );
            check_comparison!(
                DfValue::from("ab"),
                DfType::Char(3, utf8),
                DfValue::from("ab ")
            );
        }

        #[test]
        fn byte_array_coerce_for_comparison_spatial_types() {
            let point_bytes = DfValue::ByteArray(Arc::new(vec![0u8; 25]));
            check_comparison!(point_bytes.clone(), DfType::Point, point_bytes.clone());
            check_comparison!(
                point_bytes.clone(),
                DfType::PostgisPoint,
                point_bytes.clone()
            );
            check_comparison!(point_bytes.clone(), DfType::PostgisPolygon, point_bytes);
        }

        // Regression test for #1662.
        #[test]
        fn number_to_char_types_preserves_collation() {
            let collation = Collation::Utf8Ci;
            let char_tys = [DfType::VarChar(255, collation), DfType::Char(255, collation)];

            let numeric_keys = [
                DfValue::Int(20000000000),
                DfValue::UnsignedInt(20000000000),
                DfValue::Double(20000000000.0),
                DfValue::Numeric(Decimal::try_from(20000000000.0).unwrap().into()),
            ];
            for ty in &char_tys {
                for key in &numeric_keys {
                    let coerced = key.coerce_for_comparison(ty).expect("coerce failed");
                    assert_eq!(
                        coerced.collation(),
                        Some(collation),
                        "coercing {key:?} to {ty:?} dropped the column collation"
                    );
                }
            }

            let enum_ty = DfType::from_enum_variants(
                ["red", "yellow", "green"].into_iter().map(Into::into),
                None,
            );
            for ty in &char_tys {
                let coerced = DfValue::Int(2).coerce_to(ty, &enum_ty).expect("coerce failed");
                assert_eq!(
                    coerced.collation(),
                    Some(collation),
                    "coercing enum label to {ty:?} dropped the column collation"
                );
            }

            fn hash_of(value: &DfValue) -> u64 {
                use std::hash::{DefaultHasher, Hash, Hasher};
                let mut hasher = DefaultHasher::new();
                value.hash(&mut hasher);
                hasher.finish()
            }
            let stored = DfValue::from_str_and_collation("20000000000", collation);
            let coerced = DfValue::Int(20000000000)
                .coerce_for_comparison(&DfType::VarChar(255, collation))
                .unwrap();
            assert_eq!(hash_of(&coerced), hash_of(&stored));
        }
    }

    #[test]
    fn display_double_with_precision() {
        let v = DfValue::Double(35634.28571428572);
        assert_eq!(format!("{v:.4}"), "35634.2857");
        assert_eq!(format!("{v:.0}"), "35634");
        // Without precision, full f64 representation
        assert_eq!(format!("{v}"), "35634.28571428572");
    }

    #[test]
    fn display_float_with_precision() {
        let v = DfValue::Float(1.23456);
        assert_eq!(format!("{v:.2}"), "1.23");
        assert_eq!(format!("{v}"), "1.23456");
    }
}
